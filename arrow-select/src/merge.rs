// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`merge`] and [`merge_n`]: Combine values from two or more arrays

use crate::filter::{SlicesIterator, prep_null_mask_filter};
use crate::nullability::{
    data_type_can_represent_null, ensure_can_represent_null, field_can_represent_null,
    try_new_null_array,
};
use crate::zip::zip;
use arrow_array::{Array, ArrayRef, BooleanArray, Datum, make_array, new_empty_array};
use arrow_data::ArrayData;
use arrow_data::transform::MutableArrayData;
use arrow_schema::{ArrowError, DataType, UnionMode};

/// An index for the [merge_n] function.
///
/// This trait allows the indices argument for [merge_n] to be stored using a more
/// compact representation than `usize` when the input arrays are small.
/// If the number of input arrays is less than 256 for instance, the indices can be stored as `u8`.
///
/// Implementation must ensure that all values which return `None` from [MergeIndex::index] are
/// considered equal by the [PartialEq] and [Eq] implementations.
pub trait MergeIndex: PartialEq + Eq + Copy {
    /// Returns the index value as an `Option<usize>`.
    ///
    /// `None` values returned by this function indicate holes in the index array and will result
    /// in null values in the array created by [merge].
    fn index(&self) -> Option<usize>;
}

impl MergeIndex for usize {
    fn index(&self) -> Option<usize> {
        Some(*self)
    }
}

impl MergeIndex for Option<usize> {
    fn index(&self) -> Option<usize> {
        *self
    }
}

/// Merges elements by index from a list of [`Array`], creating a new [`Array`] from
/// those values.
///
/// Each element in `indices` is the index of an array in `values`. The `indices` array is processed
/// sequentially. The first occurrence of index value `n` will be mapped to the first
/// value of the array at index `n`. The second occurrence to the second value, and so on.
/// An index value where `MergeIndex::index` returns `None` is interpreted as a null value.
///
/// # Implementation notes
///
/// This algorithm is similar in nature to both [zip] and
/// [interleave](crate::interleave::interleave), but there are some important differences.
///
/// In contrast to [zip], this function supports multiple input arrays. Instead of
/// a boolean selection vector, an index array is to take values from the input arrays, and a special
/// marker values can be used to indicate null values.
///
/// In contrast to [interleave](crate::interleave::interleave), this function does not use pairs of
/// indices. The values in `indices` serve the same purpose as the first value in the pairs passed
/// to `interleave`.
/// The index in the array is implicit and is derived from the number of times a particular array
/// index occurs.
/// The more constrained indexing mechanism used by this algorithm makes it easier to copy values
/// in contiguous slices. In the example below, the two subsequent elements from array `2` can be
/// copied in a single operation from the source array instead of copying them one by one.
/// Long spans of null values are also especially cheap because they do not need to be represented
/// in an input array.
///
/// # Panics
///
/// This function does not check that the number of occurrences of any particular array index matches
/// the length of the corresponding input array. If an array contains more values than required, the
/// spurious values will be ignored. If an array contains fewer values than necessary, this function
/// will panic.
///
/// # Example
///
/// ```text
/// ┌───────────┐  ┌─────────┐                             ┌─────────┐
/// │┌─────────┐│  │   None  │                             │   NULL  │
/// ││    A    ││  ├─────────┤                             ├─────────┤
/// │└─────────┘│  │    1    │                             │    B    │
/// │┌─────────┐│  ├─────────┤                             ├─────────┤
/// ││    B    ││  │    0    │    merge(values, indices)   │    A    │
/// │└─────────┘│  ├─────────┤  ─────────────────────────▶ ├─────────┤
/// │┌─────────┐│  │   None  │                             │   NULL  │
/// ││    C    ││  ├─────────┤                             ├─────────┤
/// │├─────────┤│  │    2    │                             │    C    │
/// ││    D    ││  ├─────────┤                             ├─────────┤
/// │└─────────┘│  │    2    │                             │    D    │
/// └───────────┘  └─────────┘                             └─────────┘
///    values        indices                                  result
///
/// ```
pub fn merge_n(values: &[&dyn Array], indices: &[impl MergeIndex]) -> Result<ArrayRef, ArrowError> {
    if values.is_empty() {
        return Err(ArrowError::InvalidArgumentError(
            "merge_n requires at least one value array".to_string(),
        ));
    }

    let data_type = values[0].data_type();

    for array in values.iter().skip(1) {
        if array.data_type() != data_type {
            return Err(ArrowError::InvalidArgumentError(format!(
                "It is not possible to merge arrays of different data types ({} and {})",
                data_type,
                array.data_type()
            )));
        }
    }

    if indices.is_empty() {
        return Ok(new_empty_array(data_type));
    }

    let has_nulls = indices.iter().any(|ix| ix.index().is_none());
    if has_nulls {
        if indices.iter().all(|ix| ix.index().is_none()) {
            // The sources may be empty, which leaves `MutableArrayData` no value to copy
            // into the non-nullable fields of a sparse union
            return try_new_null_array(data_type, indices.len());
        }
        if !data_type_can_represent_null(data_type) {
            ensure_can_represent_null(data_type)?;
        }
    }

    #[cfg(debug_assertions)]
    for ix in indices {
        if let Some(index) = ix.index() {
            assert!(
                index < values.len(),
                "Index out of bounds: {} >= {}",
                index,
                values.len()
            );
        }
    }

    let data: Vec<ArrayData> = values.iter().map(|a| a.to_data()).collect();
    let data_refs: Vec<&ArrayData> = data.iter().collect();

    if has_nulls && needs_interleave_for_nulls(&data_refs) {
        return merge_n_with_interleave(values, indices);
    }

    let mut mutable = match MutableArrayData::try_new(data_refs, true, indices.len()) {
        Ok(mutable) => mutable,
        // `MutableArrayData` concatenates the dictionaries, which can overflow
        // the key type even when their merged values fit, so let `interleave`
        // merge them instead
        Err(ArrowError::DictionaryKeyOverflowError) => {
            return merge_n_with_interleave(values, indices);
        }
        Err(e) => return Err(e),
    };

    // This loop extends the mutable array by taking slices from the partial results.
    //
    // take_offsets keeps track of how many values have been taken from each array.
    let mut take_offsets = vec![0; values.len() + 1];
    let mut start_row_ix = 0;
    loop {
        let array_ix = indices[start_row_ix];

        // Determine the length of the slice to take.
        let mut end_row_ix = start_row_ix + 1;
        while end_row_ix < indices.len() && indices[end_row_ix] == array_ix {
            end_row_ix += 1;
        }
        let slice_length = end_row_ix - start_row_ix;

        // Extend mutable with either nulls or with values from the array.
        match array_ix.index() {
            None => mutable.try_extend_nulls(slice_length)?,
            Some(index) => {
                let start_offset = take_offsets[index];
                let end_offset = start_offset + slice_length;
                mutable.try_extend(index, start_offset, end_offset)?;
                take_offsets[index] = end_offset;
            }
        }

        if end_row_ix == indices.len() {
            break;
        }
        // Set the start_row_ix for the next slice.
        start_row_ix = end_row_ix;
    }

    Ok(make_array(mutable.freeze()))
}

/// Returns `true` if `MutableArrayData::try_extend_nulls` would reach a sparse
/// union whose non-nullable sibling has no source element to copy as a placeholder.
fn needs_interleave_for_nulls(arrays: &[&ArrayData]) -> bool {
    match arrays[0].data_type() {
        DataType::RunEndEncoded(_, _) => {
            let values: Vec<_> = arrays.iter().map(|a| &a.child_data()[1]).collect();
            needs_interleave_for_nulls(&values)
        }
        DataType::Union(fields, UnionMode::Dense) => fields
            .iter()
            .position(|(_, field)| field_can_represent_null(field))
            .is_some_and(|idx| {
                let children: Vec<_> = arrays.iter().map(|a| &a.child_data()[idx]).collect();
                needs_interleave_for_nulls(&children)
            }),
        DataType::Union(fields, UnionMode::Sparse) => {
            fields.iter().enumerate().any(|(idx, (_, field))| {
                let children: Vec<_> = arrays.iter().map(|a| &a.child_data()[idx]).collect();
                if field_can_represent_null(field) {
                    needs_interleave_for_nulls(&children)
                } else {
                    children.iter().all(|c| c.is_empty())
                }
            })
        }
        _ => false,
    }
}

/// [merge_n] through [interleave](crate::interleave::interleave), which merges
/// dictionaries instead of concatenating them
fn merge_n_with_interleave(
    values: &[&dyn Array],
    indices: &[impl MergeIndex],
) -> Result<ArrayRef, ArrowError> {
    let mut arrays = values.to_vec();
    let nulls = indices
        .iter()
        .any(|ix| ix.index().is_none())
        .then(|| try_new_null_array(values[0].data_type(), 1))
        .transpose()?;
    if let Some(nulls) = nulls.as_ref() {
        arrays.push(nulls.as_ref());
    }

    let mut take_offsets = vec![0; values.len()];
    let interleave_indices: Vec<_> = indices
        .iter()
        .map(|ix| match ix.index() {
            None => (values.len(), 0),
            Some(index) => {
                let offset = take_offsets[index];
                take_offsets[index] += 1;
                (index, offset)
            }
        })
        .collect();
    crate::interleave::interleave(&arrays, &interleave_indices)
}

/// [merge] through [interleave](crate::interleave::interleave), which merges
/// dictionaries instead of concatenating them
fn merge_with_interleave(
    mask: &BooleanArray,
    truthy: &dyn Array,
    truthy_is_scalar: bool,
    falsy: &dyn Array,
    falsy_is_scalar: bool,
) -> Result<ArrayRef, ArrowError> {
    let mut truthy_offset = 0;
    let mut falsy_offset = 0;
    let indices: Vec<_> = (0..mask.len())
        .map(|idx| {
            // Nulls in the mask are treated as false
            if mask.is_valid(idx) && mask.value(idx) {
                let offset = if truthy_is_scalar { 0 } else { truthy_offset };
                truthy_offset += 1;
                (0, offset)
            } else {
                let offset = if falsy_is_scalar { 0 } else { falsy_offset };
                falsy_offset += 1;
                (1, offset)
            }
        })
        .collect();
    crate::interleave::interleave(&[truthy, falsy], &indices)
}

/// Merges two arrays in the order specified by a boolean mask.
///
/// This algorithm is a variant of [zip] that does not require the truthy and
/// falsy arrays to have the same length.
///
/// When truthy of falsy are [Scalar](arrow_array::Scalar), the single
/// scalar value is repeated whenever the mask array contains true or false respectively.
///
/// # Example
///
/// ```text
///  truthy
/// ┌─────────┐  mask
/// │    A    │  ┌─────────┐                             ┌─────────┐
/// ├─────────┤  │  true   │                             │    A    │
/// │    C    │  ├─────────┤                             ├─────────┤
/// ├─────────┤  │  true   │                             │    C    │
/// │   NULL  │  ├─────────┤                             ├─────────┤
/// ├─────────┤  │  false  │  merge(mask, truthy, falsy) │    B    │
/// │    D    │  ├─────────┤  ─────────────────────────▶ ├─────────┤
/// └─────────┘  │  true   │                             │   NULL  │
///  falsy       ├─────────┤                             ├─────────┤
/// ┌─────────┐  │  false  │                             │    E    │
/// │    B    │  ├─────────┤                             ├─────────┤
/// ├─────────┤  │  true   │                             │    D    │
/// │    E    │  └─────────┘                             └─────────┘
/// └─────────┘
/// ```
pub fn merge(
    mask: &BooleanArray,
    truthy: &dyn Datum,
    falsy: &dyn Datum,
) -> Result<ArrayRef, ArrowError> {
    let (truthy_array, truthy_is_scalar) = truthy.get();
    let (falsy_array, falsy_is_scalar) = falsy.get();

    if truthy_is_scalar && falsy_is_scalar {
        // When both truthy and falsy are scalars, we can use `zip` since the result is the same
        // and zip has optimized code for scalars.
        return zip(mask, truthy, falsy);
    }

    if truthy_array.data_type() != falsy_array.data_type() {
        return Err(ArrowError::InvalidArgumentError(
            "arguments need to have the same data type".into(),
        ));
    }

    if truthy_is_scalar && truthy_array.len() != 1 {
        return Err(ArrowError::InvalidArgumentError(
            "scalar arrays must have 1 element".into(),
        ));
    }
    if falsy_is_scalar && falsy_array.len() != 1 {
        return Err(ArrowError::InvalidArgumentError(
            "scalar arrays must have 1 element".into(),
        ));
    }

    let falsy = falsy_array.to_data();
    let truthy = truthy_array.to_data();

    let mut mutable = match MutableArrayData::try_new(vec![&truthy, &falsy], false, mask.len()) {
        Ok(mutable) => mutable,
        // See `merge_n`: let `interleave` merge the dictionaries
        Err(ArrowError::DictionaryKeyOverflowError) => {
            return merge_with_interleave(
                mask,
                truthy_array,
                truthy_is_scalar,
                falsy_array,
                falsy_is_scalar,
            );
        }
        Err(e) => return Err(e),
    };

    // the SlicesIterator slices only the true values. So the gaps left by this iterator we need to
    // fill with falsy values

    // keep track of how much is filled
    let mut filled = 0;
    let mut falsy_offset = 0;
    let mut truthy_offset = 0;

    // Ensure nulls are treated as false
    let mask_buffer = match mask.null_count() {
        0 => mask.values().clone(),
        _ => prep_null_mask_filter(mask).into_parts().0,
    };

    for (start, end) in SlicesIterator::from(&mask_buffer) {
        // the gap needs to be filled with falsy values
        if start > filled {
            if falsy_is_scalar {
                for _ in filled..start {
                    // Copy the first item from the 'falsy' array into the output buffer.
                    mutable.try_extend(1, 0, 1)?;
                }
            } else {
                let falsy_length = start - filled;
                let falsy_end = falsy_offset + falsy_length;
                mutable.try_extend(1, falsy_offset, falsy_end)?;
                falsy_offset = falsy_end;
            }
        }
        // fill with truthy values
        if truthy_is_scalar {
            for _ in start..end {
                // Copy the first item from the 'truthy' array into the output buffer.
                mutable.try_extend(0, 0, 1)?;
            }
        } else {
            let truthy_length = end - start;
            let truthy_end = truthy_offset + truthy_length;
            mutable.try_extend(0, truthy_offset, truthy_end)?;
            truthy_offset = truthy_end;
        }
        filled = end;
    }
    // the remaining part is falsy
    if filled < mask.len() {
        if falsy_is_scalar {
            for _ in filled..mask.len() {
                // Copy the first item from the 'falsy' array into the output buffer.
                mutable.try_extend(1, 0, 1)?;
            }
        } else {
            let falsy_length = mask.len() - filled;
            let falsy_end = falsy_offset + falsy_length;
            mutable.try_extend(1, falsy_offset, falsy_end)?;
        }
    }

    let data = mutable.freeze();
    Ok(make_array(data))
}

#[cfg(test)]
mod tests {
    use crate::merge::{MergeIndex, merge, merge_n, merge_n_with_interleave};
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int8Type, Int32Type};
    use arrow_array::{
        Array, ArrayRef, BooleanArray, Datum, DictionaryArray, Int8Array, Int32Array, RunArray,
        Scalar, StringArray, StructArray, UInt64Array, UnionArray, make_array,
    };
    use arrow_schema::ArrowError::InvalidArgumentError;
    use arrow_schema::{DataType, Field, UnionFields, UnionMode};
    use std::sync::Arc;

    #[derive(PartialEq, Eq, Copy, Clone)]
    struct CompactMergeIndex {
        index: u8,
    }

    impl MergeIndex for CompactMergeIndex {
        fn index(&self) -> Option<usize> {
            if self.index == u8::MAX {
                None
            } else {
                Some(self.index as usize)
            }
        }
    }

    #[test]
    fn test_merge() {
        let a1 = StringArray::from(vec![Some("A"), Some("B"), Some("E"), None]);
        let a2 = StringArray::from(vec![Some("C"), Some("D")]);

        let indices = BooleanArray::from(vec![true, false, true, false, true, true]);

        let merged = merge(&indices, &a1, &a2).unwrap();
        let merged = merged.as_string::<i32>();

        assert_eq!(merged.len(), indices.len());
        assert!(merged.is_valid(0));
        assert_eq!(merged.value(0), "A");
        assert!(merged.is_valid(1));
        assert_eq!(merged.value(1), "C");
        assert!(merged.is_valid(2));
        assert_eq!(merged.value(2), "B");
        assert!(merged.is_valid(3));
        assert_eq!(merged.value(3), "D");
        assert!(merged.is_valid(4));
        assert_eq!(merged.value(4), "E");
        assert!(!merged.is_valid(5));
    }

    #[test]
    fn test_merge_null_is_false() {
        let a1 = StringArray::from(vec![Some("A"), Some("B"), Some("E"), None]);
        let a2 = StringArray::from(vec![Some("C"), Some("D")]);

        let indices = BooleanArray::from(vec![
            Some(true),
            None,
            Some(true),
            None,
            Some(true),
            Some(true),
        ]);

        let merged = merge(&indices, &a1, &a2).unwrap();
        let merged = merged.as_string::<i32>();

        assert_eq!(merged.len(), indices.len());
        assert!(merged.is_valid(0));
        assert_eq!(merged.value(0), "A");
        assert!(merged.is_valid(1));
        assert_eq!(merged.value(1), "C");
        assert!(merged.is_valid(2));
        assert_eq!(merged.value(2), "B");
        assert!(merged.is_valid(3));
        assert_eq!(merged.value(3), "D");
        assert!(merged.is_valid(4));
        assert_eq!(merged.value(4), "E");
        assert!(!merged.is_valid(5));
    }

    #[test]
    fn test_merge_false_tail() {
        let a1 = StringArray::from(vec![Some("A"), Some("B"), Some("E"), None]);
        let a2 = StringArray::from(vec![Some("C"), Some("D"), None, Some("F")]);

        let indices = BooleanArray::from(vec![true, false, true, false, true, true, false, false]);

        let merged = merge(&indices, &a1, &a2).unwrap();
        let merged = merged.as_string::<i32>();

        assert_eq!(merged.len(), indices.len());
        assert!(merged.is_valid(0));
        assert_eq!(merged.value(0), "A");
        assert!(merged.is_valid(1));
        assert_eq!(merged.value(1), "C");
        assert!(merged.is_valid(2));
        assert_eq!(merged.value(2), "B");
        assert!(merged.is_valid(3));
        assert_eq!(merged.value(3), "D");
        assert!(merged.is_valid(4));
        assert_eq!(merged.value(4), "E");
        assert!(!merged.is_valid(5));
        assert!(!merged.is_valid(6));
        assert!(merged.is_valid(7));
        assert_eq!(merged.value(7), "F");
    }

    #[test]
    fn test_merge_scalars() {
        let truthy = Scalar::new(StringArray::from(vec![Some("A")]));
        let falsy = Scalar::new(StringArray::from(vec![Some("B")]));

        let mask = BooleanArray::from(vec![true, false, false, true]);

        let merged = merge(&mask, &truthy, &falsy).unwrap();
        let merged = merged.as_string::<i32>();

        assert_eq!(merged.len(), mask.len());
        assert!(merged.is_valid(0));
        assert_eq!(merged.value(0), "A");
        assert!(merged.is_valid(1));
        assert_eq!(merged.value(1), "B");
        assert!(merged.is_valid(2));
        assert_eq!(merged.value(2), "B");
        assert!(merged.is_valid(3));
        assert_eq!(merged.value(3), "A");
    }

    #[test]
    fn test_merge_scalar_and_array() {
        let truthy = Scalar::new(StringArray::from(vec![Some("A")]));
        let falsy = StringArray::from(vec![Some("B"), Some("C")]);

        let mask = BooleanArray::from(vec![true, false, false, true]);

        let merged = merge(&mask, &truthy, &falsy).unwrap();
        let merged = merged.as_string::<i32>();

        assert_eq!(merged.len(), mask.len());
        assert!(merged.is_valid(0));
        assert_eq!(merged.value(0), "A");
        assert!(merged.is_valid(1));
        assert_eq!(merged.value(1), "B");
        assert!(merged.is_valid(2));
        assert_eq!(merged.value(2), "C");
        assert!(merged.is_valid(3));
        assert_eq!(merged.value(3), "A");
    }

    #[test]
    fn test_merge_array_and_scalar() {
        let truthy = StringArray::from(vec![Some("B"), Some("C")]);
        let falsy = Scalar::new(StringArray::from(vec![Some("A")]));

        let mask = BooleanArray::from(vec![true, false, false, true, false, false]);

        let merged = merge(&mask, &truthy, &falsy).unwrap();
        let merged = merged.as_string::<i32>();

        assert_eq!(merged.len(), mask.len());
        assert!(merged.is_valid(0));
        assert_eq!(merged.value(0), "B");
        assert!(merged.is_valid(1));
        assert_eq!(merged.value(1), "A");
        assert!(merged.is_valid(2));
        assert_eq!(merged.value(2), "A");
        assert!(merged.is_valid(3));
        assert_eq!(merged.value(3), "C");
        assert!(merged.is_valid(4));
        assert_eq!(merged.value(4), "A");
        assert!(merged.is_valid(5));
        assert_eq!(merged.value(5), "A");
    }

    #[test]
    fn test_merge_empty_mask() {
        let a1 = StringArray::from(vec![Some("A")]);
        let a2 = StringArray::from(vec![Some("B")]);
        let mask: Vec<bool> = vec![];
        let mask = BooleanArray::from(mask);
        let result = merge(&mask, &a1, &a2).unwrap();
        assert_eq!(result.len(), 0);
    }

    #[derive(Debug, Copy, Clone)]
    pub struct UnsafeScalar<T: Array>(T);

    impl<T: Array> Datum for UnsafeScalar<T> {
        fn get(&self) -> (&dyn Array, bool) {
            (&self.0, true)
        }
    }

    #[test]
    fn test_merge_invalid_truthy_scalar() {
        let truthy = UnsafeScalar(StringArray::from(vec![Some("A"), Some("C")]));
        let falsy = StringArray::from(vec![Some("B"), Some("D")]);
        let mask = BooleanArray::from(vec![true, false, true, false]);
        let merged = merge(&mask, &truthy, &falsy);
        assert!(matches!(merged, Err(InvalidArgumentError { .. })));
    }

    #[test]
    fn test_merge_invalid_falsy_scalar() {
        let truthy = StringArray::from(vec![Some("A"), Some("C")]);
        let falsy = UnsafeScalar(StringArray::from(vec![Some("B"), Some("D")]));
        let mask = vec![true, false, true, false];
        let mask = BooleanArray::from(mask);
        let merged = merge(&mask, &truthy, &falsy);
        assert!(matches!(merged, Err(InvalidArgumentError { .. })));
    }

    #[test]
    fn test_merge_incompatible_arrays() {
        let truthy = StringArray::from(vec![Some("A"), Some("B")]);
        let falsy = Int32Array::from(vec![1, 2]);
        let mask = BooleanArray::from(vec![true, false, true, false]);
        let merged = merge(&mask, &truthy, &falsy);
        assert!(matches!(merged, Err(InvalidArgumentError { .. })));
    }

    #[test]
    fn test_merge_n() {
        let a1 = StringArray::from(vec![Some("A")]);
        let a2 = StringArray::from(vec![Some("B"), None, None]);
        let a3 = StringArray::from(vec![Some("C"), Some("D")]);

        let indices = vec![
            CompactMergeIndex { index: u8::MAX },
            CompactMergeIndex { index: 1 },
            CompactMergeIndex { index: 0 },
            CompactMergeIndex { index: u8::MAX },
            CompactMergeIndex { index: 2 },
            CompactMergeIndex { index: 2 },
            CompactMergeIndex { index: 1 },
            CompactMergeIndex { index: 1 },
        ];

        let arrays = [a1, a2, a3];
        let array_refs = arrays.iter().map(|a| a as &dyn Array).collect::<Vec<_>>();
        let merged = merge_n(&array_refs, &indices).unwrap();
        let merged = merged.as_string::<i32>();

        assert_eq!(merged.len(), indices.len());
        assert!(!merged.is_valid(0));
        assert!(merged.is_valid(1));
        assert_eq!(merged.value(1), "B");
        assert!(merged.is_valid(2));
        assert_eq!(merged.value(2), "A");
        assert!(!merged.is_valid(3));
        assert!(merged.is_valid(4));
        assert_eq!(merged.value(4), "C");
        assert!(merged.is_valid(5));
        assert_eq!(merged.value(5), "D");
        assert!(!merged.is_valid(6));
        assert!(!merged.is_valid(7));
    }

    #[test]
    // The message differs between debug and release: in release the
    // `cfg(debug_assertions)` bounds check in `merge_n` is compiled out and the
    // slice index panics instead.
    #[should_panic(expected = "out of bounds")]
    fn test_merge_n_invalid_indices() {
        let a1 = StringArray::from(vec![Some("A")]);

        let indices = vec![CompactMergeIndex { index: 99 }];

        let arrays = [a1];
        let array_refs = arrays.iter().map(|a| a as &dyn Array).collect::<Vec<_>>();
        let _ = merge_n(&array_refs, &indices);
    }

    #[test]
    fn test_merge_n_empty_indices() {
        let a1 = StringArray::from(vec![Some("A")]);
        let a2 = StringArray::from(vec![Some("B"), None, None]);
        let a3 = StringArray::from(vec![Some("C"), Some("D")]);

        let indices: Vec<CompactMergeIndex> = vec![];

        let arrays = [a1, a2, a3];
        let array_refs = arrays.iter().map(|a| a as &dyn Array).collect::<Vec<_>>();
        let merged = merge_n(&array_refs, &indices).unwrap();

        assert_eq!(merged.len(), indices.len());
    }

    #[test]
    fn test_merge_n_empty_values() {
        let indices: Vec<CompactMergeIndex> = vec![];

        let arrays: Vec<&dyn Array> = vec![];
        let merged = merge_n(&arrays, &indices);

        assert!(matches!(merged, Err(InvalidArgumentError { .. })));
    }

    #[test]
    fn test_merge_n_incompatible_arrays() {
        let a1: Box<dyn Array> = Box::new(StringArray::from(vec![Some("A")]));
        let a2: Box<dyn Array> = Box::new(Int32Array::from(vec![1, 2, 3]));
        let a3: Box<dyn Array> = Box::new(UInt64Array::from(vec![42, 314]));

        let indices: Vec<CompactMergeIndex> = vec![];

        let arrays = [a1.as_ref(), a2.as_ref(), a3.as_ref()];
        let merged = merge_n(&arrays, &indices);

        assert!(matches!(merged, Err(InvalidArgumentError { .. })));
    }

    /// Two dictionaries of 100 values, the same in both. Concatenating them
    /// overflows Int8 keys, but the merged dictionary fits
    fn overflowing_dictionary(keys: Vec<Option<i8>>) -> ArrayRef {
        let values: Vec<String> = (0..100).map(|i| format!("v{i}")).collect();
        Arc::new(
            DictionaryArray::<Int8Type>::try_new(
                Int8Array::from(keys),
                Arc::new(StringArray::from(values)),
            )
            .unwrap(),
        )
    }

    fn dictionary_strings(array: &dyn Array) -> Vec<Option<&str>> {
        array
            .as_dictionary::<Int8Type>()
            .downcast_dict::<StringArray>()
            .unwrap()
            .into_iter()
            .collect()
    }

    #[test]
    fn test_merge_dictionaries_whose_combined_values_overflow_the_key_type() {
        let mask = BooleanArray::from(vec![Some(true), Some(false), None, Some(true), Some(false)]);
        let truthy = overflowing_dictionary(vec![Some(0), None, Some(2)]);
        let falsy = overflowing_dictionary(vec![Some(10), Some(20), Some(30)]);
        let truthy_scalar = Scalar::new(overflowing_dictionary(vec![Some(7)]));
        let falsy_scalar = Scalar::new(overflowing_dictionary(vec![Some(5)]));

        let check =
            |truthy_datum: &dyn Datum, falsy_datum: &dyn Datum, expected: [Option<&str>; 5]| {
                let merged = merge(&mask, truthy_datum, falsy_datum).unwrap();
                assert_eq!(merged.data_type(), truthy.data_type());
                assert_eq!(dictionary_strings(merged.as_ref()), expected);
            };
        check(
            &truthy,
            &falsy,
            [Some("v0"), Some("v10"), Some("v20"), None, Some("v30")],
        );
        check(
            &truthy,
            &falsy_scalar,
            [Some("v0"), Some("v5"), Some("v5"), None, Some("v5")],
        );
        check(
            &truthy_scalar,
            &falsy,
            [
                Some("v7"),
                Some("v10"),
                Some("v20"),
                Some("v7"),
                Some("v30"),
            ],
        );
    }

    #[test]
    fn test_merge_n_dictionaries_whose_combined_values_overflow_the_key_type() {
        let a = overflowing_dictionary(vec![Some(0), Some(1)]);
        let b = overflowing_dictionary(vec![Some(50), None]);
        let indices = vec![Some(1), None, Some(0), Some(0), Some(1), None];

        let merged = merge_n(&[a.as_ref(), b.as_ref()], &indices).unwrap();

        assert_eq!(merged.data_type(), a.data_type());
        assert_eq!(
            dictionary_strings(merged.as_ref()),
            [Some("v50"), None, Some("v0"), Some("v1"), None, None]
        );
    }

    /// A run-end encoded array of `len` sevens.
    fn ree(len: i32, values_nullable: bool) -> ArrayRef {
        let run = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![len]),
            &Int32Array::from(vec![7]),
        )
        .unwrap();
        let data_type = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Int32, values_nullable)),
        );
        make_array(
            run.into_data()
                .into_builder()
                .data_type(data_type)
                .build()
                .unwrap(),
        )
    }

    fn logical_run_values(array: &dyn Array) -> Vec<Option<i32>> {
        let run = array.as_run::<Int32Type>();
        let values = run.values().as_primitive::<Int32Type>();
        (0..run.len())
            .map(|row| {
                let physical = run.get_physical_index(row);
                values.is_valid(physical).then(|| values.value(physical))
            })
            .collect()
    }

    #[test]
    fn test_merge_n_run_end_encoded_non_nullable_values_errors() {
        let input = ree(2, false);
        // A kernel returns an error when it would put a null in a run-end encoded
        // array whose values field is not nullable.
        let err = merge_n(&[input.as_ref()], &[Some(0_usize), None]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Compute error: Cannot introduce nulls into a RunEndEncoded array with a non-nullable values field"
        );
    }

    #[test]
    fn test_merge_n_run_end_encoded_nullable_values() {
        let input = ree(2, true);
        // A nullable values field can hold the null: row 0 is the first 7, row 1 is null.
        let merged = merge_n(&[input.as_ref()], &[Some(0_usize), None]).unwrap();
        merged.to_data().validate_full().unwrap();
        assert_eq!(logical_run_values(merged.as_ref()), vec![Some(7), None]);
    }

    #[test]
    fn test_merge_n_run_end_encoded_non_nullable_values_without_nulls() {
        let input = ree(2, false);
        // No `None` index introduces no null: both rows are taken from [7, 7].
        let merged = merge_n(&[input.as_ref()], &[Some(0_usize), Some(0)]).unwrap();
        merged.to_data().validate_full().unwrap();
        assert_eq!(logical_run_values(merged.as_ref()), vec![Some(7), Some(7)]);
    }

    #[test]
    fn test_merge_n_nested_non_nullable_ree_and_union_errors() {
        let non_nullable_ree = ree(2, false);

        // REE whose nullable values field is itself an REE with non-nullable values.
        let nested_ree: ArrayRef = Arc::new(
            RunArray::<Int32Type>::try_new(
                &Int32Array::from(vec![1, 2]),
                non_nullable_ree.as_ref(),
            )
            .unwrap(),
        );
        let err = merge_n(&[nested_ree.as_ref()], &[Some(0_usize), None]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Compute error: Cannot introduce nulls into a RunEndEncoded array with a non-nullable values field"
        );

        // REE whose nullable values field is a Union with no nullable field.
        let non_nullable_union_fields =
            UnionFields::try_new([0], [Field::new("a", DataType::Int32, false)]).unwrap();
        let non_nullable_union: ArrayRef = Arc::new(
            UnionArray::try_new(
                non_nullable_union_fields.clone(),
                vec![0].into(),
                None,
                vec![Arc::new(Int32Array::from(vec![1])) as ArrayRef],
            )
            .unwrap(),
        );
        let ree_of_union: ArrayRef = Arc::new(
            RunArray::<Int32Type>::try_new(&Int32Array::from(vec![2]), non_nullable_union.as_ref())
                .unwrap(),
        );
        let err = merge_n(&[ree_of_union.as_ref()], &[Some(0_usize), None]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Compute error: Cannot introduce nulls into a Union array with no field that can represent nulls"
        );

        // Union (sparse and dense) whose only child marked nullable is a non-nullable REE.
        let union_fields = UnionFields::try_new(
            [0],
            [Field::new("r", non_nullable_ree.data_type().clone(), true)],
        )
        .unwrap();
        for mode in [UnionMode::Sparse, UnionMode::Dense] {
            let union = match mode {
                UnionMode::Sparse => UnionArray::try_new(
                    union_fields.clone(),
                    vec![0, 0].into(),
                    None,
                    vec![Arc::clone(&non_nullable_ree)],
                )
                .unwrap(),
                UnionMode::Dense => UnionArray::try_new(
                    union_fields.clone(),
                    vec![0, 0].into(),
                    Some(vec![0, 1].into()),
                    vec![Arc::clone(&non_nullable_ree)],
                )
                .unwrap(),
            };
            let err = merge_n(&[&union as &dyn Array], &[Some(0_usize), None]).unwrap_err();
            assert_eq!(
                err.to_string(),
                "Compute error: Cannot introduce nulls into a Union array with no field that can represent nulls",
                "{mode:?}"
            );
        }

        // Union whose only child marked nullable is a Union with no nullable field.
        let outer_union_fields = UnionFields::try_new(
            [0],
            [Field::new(
                "inner",
                DataType::Union(non_nullable_union_fields, UnionMode::Sparse),
                true,
            )],
        )
        .unwrap();
        let outer_union = UnionArray::try_new(
            outer_union_fields,
            vec![0].into(),
            None,
            vec![non_nullable_union],
        )
        .unwrap();
        let err = merge_n(&[&outer_union as &dyn Array], &[Some(0_usize), None]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Compute error: Cannot introduce nulls into a Union array with no field that can represent nulls"
        );
    }

    #[test]
    fn test_merge_n_union_skips_nested_non_nullable_child() {
        let non_nullable_ree = ree(1, false);
        let non_nullable_union_fields =
            UnionFields::try_new([0], [Field::new("x", DataType::Int32, false)]).unwrap();
        let non_nullable_union: ArrayRef = Arc::new(
            UnionArray::try_new(
                non_nullable_union_fields,
                vec![0].into(),
                Some(vec![0].into()),
                vec![Arc::new(Int32Array::from(vec![5])) as ArrayRef],
            )
            .unwrap(),
        );
        let fields = UnionFields::try_new(
            [0, 1, 2],
            [
                Field::new("r", non_nullable_ree.data_type().clone(), true),
                Field::new("u", non_nullable_union.data_type().clone(), true),
                Field::new("b", DataType::Int32, true),
            ],
        )
        .unwrap();

        // Fields "r" and "u" are marked nullable, but their nested types cannot store nulls,
        // so the null row selects "b" (type id 2) in both dense and sparse modes without
        // introducing nulls into "r" or "u".
        for mode in [UnionMode::Dense, UnionMode::Sparse] {
            let union = match mode {
                UnionMode::Dense => UnionArray::try_new(
                    fields.clone(),
                    vec![0].into(),
                    Some(vec![0].into()),
                    vec![
                        Arc::clone(&non_nullable_ree),
                        Arc::clone(&non_nullable_union),
                        Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
                    ],
                )
                .unwrap(),
                UnionMode::Sparse => UnionArray::try_new(
                    fields.clone(),
                    vec![0].into(),
                    None,
                    vec![
                        Arc::clone(&non_nullable_ree),
                        Arc::clone(&non_nullable_union),
                        Arc::new(Int32Array::from(vec![9])) as ArrayRef,
                    ],
                )
                .unwrap(),
            };

            let merged = merge_n(&[&union as &dyn Array], &[Some(0_usize), None]).unwrap();
            let merged = merged.as_union();
            assert_eq!(merged.type_ids(), &[0, 2], "{mode:?}");
            assert_eq!(merged.child(0).logical_null_count(), 0, "{mode:?}");
            assert_eq!(merged.child(1).logical_null_count(), 0, "{mode:?}");
            if mode == UnionMode::Dense {
                assert!(merged.child(1).is_empty());
            } else {
                assert_eq!(merged.child(1).len(), 2);
            }
            assert_eq!(merged.child(2).null_count(), 1, "{mode:?}");
            assert_eq!(merged.logical_null_count(), 1, "{mode:?}");
            merged.to_data().validate_full().unwrap();
        }
    }

    #[test]
    fn test_merge_n_ree_with_union_values_skips_nested_non_nullable_child() {
        let non_nullable_ree = ree(1, false);
        let union_fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("r", non_nullable_ree.data_type().clone(), true),
                Field::new("b", DataType::Int32, true),
            ],
        )
        .unwrap();

        // The REE null run delegates to its union values child, which must skip "r"
        // (marked nullable, but wrapping a non-nullable REE) and select "b" (type id 1).
        for mode in [UnionMode::Dense, UnionMode::Sparse] {
            let values_union: ArrayRef = match mode {
                UnionMode::Dense => Arc::new(
                    UnionArray::try_new(
                        union_fields.clone(),
                        vec![0].into(),
                        Some(vec![0].into()),
                        vec![
                            Arc::clone(&non_nullable_ree),
                            Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
                        ],
                    )
                    .unwrap(),
                ),
                UnionMode::Sparse => Arc::new(
                    UnionArray::try_new(
                        union_fields.clone(),
                        vec![0].into(),
                        None,
                        vec![
                            Arc::clone(&non_nullable_ree),
                            Arc::new(Int32Array::from(vec![9])) as ArrayRef,
                        ],
                    )
                    .unwrap(),
                ),
            };
            let run =
                RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1]), values_union.as_ref())
                    .unwrap();

            let merged = merge_n(&[&run as &dyn Array], &[Some(0_usize), None]).unwrap();
            merged.to_data().validate_full().unwrap();
            let merged = merged.as_run::<Int32Type>();
            let values = merged.values().as_union();
            assert_eq!(values.type_ids(), &[0, 1], "{mode:?}");
            assert_eq!(values.child(0).logical_null_count(), 0, "{mode:?}");
            assert_eq!(values.child(1).null_count(), 1, "{mode:?}");
            assert_eq!(merged.logical_null_count(), 1, "{mode:?}");
        }
    }

    #[test]
    fn test_merge_n_struct_with_non_nullable_run_end_encoded_child() {
        let child = ree(1, false);
        let s = StructArray::from(vec![(
            Arc::new(Field::new("r", child.data_type().clone(), false)),
            child,
        )]);

        let merged = merge_n(&[&s as &dyn Array], &[Some(0_usize), None]).unwrap();
        let merged = merged.as_struct();
        // The struct's own validity bitmap masks row 1, so the merge succeeds.
        assert!(merged.is_valid(0));
        assert!(merged.is_null(1));
        merged.to_data().validate_full().unwrap();
    }

    #[test]
    fn test_merge_n_union_with_non_nullable_run_end_encoded_child() {
        // Sparse union {a: nullable Int32, b: non-nullable REE}; the only row selects a = 1
        let child = ree(1, false);
        let fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("a", DataType::Int32, true),
                Field::new("b", child.data_type().clone(), false),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            fields,
            vec![0].into(),
            None,
            vec![Arc::new(Int32Array::from(vec![1])), child],
        )
        .unwrap();

        let merged = merge_n(&[&union as &dyn Array], &[Some(0), None]).unwrap();
        let merged = merged.as_union();
        // The union stores the new null in "a", its only nullable field,
        // and copies a placeholder into unselected non-nullable "b" without introducing nulls.
        assert_eq!(merged.type_ids(), &[0, 0]);
        assert_eq!(merged.value(0).as_primitive::<Int32Type>().value(0), 1);
        assert!(merged.child(0).is_null(1));
        assert_eq!(merged.child(1).logical_null_count(), 0);
        merged.to_data().validate_full().unwrap();
    }

    fn overflowing_ree_dictionary(keys: Vec<Option<i8>>, values_nullable: bool) -> ArrayRef {
        let dict = overflowing_dictionary(keys);
        let run = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![dict.len() as i32]),
            dict.as_ref(),
        )
        .unwrap();
        let data_type = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new(
                "values",
                dict.data_type().clone(),
                values_nullable,
            )),
        );
        make_array(
            run.into_data()
                .into_builder()
                .data_type(data_type)
                .build()
                .unwrap(),
        )
    }

    fn logical_run_dictionary_strings(array: &dyn Array) -> Vec<Option<&str>> {
        let run = array.as_run::<Int32Type>();
        let values = dictionary_strings(run.values().as_ref());
        (0..run.len())
            .map(|row| values[run.get_physical_index(row)])
            .collect()
    }

    #[test]
    fn test_merge_n_non_nullable_ree_overflowing_dictionary_without_nulls() {
        let a = overflowing_ree_dictionary(vec![Some(0)], false);
        let b = overflowing_ree_dictionary(vec![Some(50)], false);

        // Two 100-entry Int8 dictionaries overflow MutableArrayData and fall back to
        // `merge_n_with_interleave`; with no `None` index, no null array should be built.
        let merged = merge_n(&[a.as_ref(), b.as_ref()], &[Some(0_usize), Some(1)]).unwrap();
        merged.to_data().validate_full().unwrap();
        assert_eq!(
            logical_run_dictionary_strings(merged.as_ref()),
            vec![Some("v0"), Some("v50")]
        );
    }

    #[test]
    fn test_merge_n_nullable_ree_overflowing_dictionary_with_nulls() {
        let a = overflowing_ree_dictionary(vec![Some(0)], true);
        let b = overflowing_ree_dictionary(vec![Some(50)], true);

        // Same DictionaryKeyOverflowError fallback with a `None` index produces a null run.
        let merged = merge_n(&[a.as_ref(), b.as_ref()], &[Some(0_usize), None, Some(1)]).unwrap();
        merged.to_data().validate_full().unwrap();
        assert_eq!(
            logical_run_dictionary_strings(merged.as_ref()),
            vec![Some("v0"), None, Some("v50")]
        );
    }

    #[test]
    fn test_merge_n_with_interleave_non_nullable_ree_errors() {
        let input = ree(1, false);
        // `merge_n_with_interleave` uses `try_new_null_array`, so a `None` index for a
        // non-nullable REE returns an error instead of inserting a null via `new_null_array`.
        let err = merge_n_with_interleave(&[input.as_ref()], &[Some(0_usize), None]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Compute error: Cannot introduce nulls into a RunEndEncoded array with a non-nullable values field"
        );
    }

    #[test]
    fn test_merge_n_with_interleave_union_puts_null_in_nullable_field() {
        let fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Int32, true),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            fields,
            vec![0].into(),
            None,
            vec![
                Arc::new(Int32Array::from(vec![1])) as ArrayRef,
                Arc::new(Int32Array::from(vec![2])) as ArrayRef,
            ],
        )
        .unwrap();

        // `merge_n_with_interleave` builds the null row via `try_new_null_array`,
        // placing it in nullable field "b" (type id 1) while leaving non-nullable "a" null-free.
        let merged =
            merge_n_with_interleave(&[&union as &dyn Array], &[Some(0_usize), None]).unwrap();
        let merged = merged.as_union();
        assert_eq!(merged.type_ids(), &[0, 1]);
        assert_eq!(merged.child(0).null_count(), 0);
        assert!(merged.child(1).is_null(1));
        merged.to_data().validate_full().unwrap();
    }

    #[test]
    fn test_merge_n_all_null_indices_empty_sparse_union() {
        let fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Int32, true),
            ],
        )
        .unwrap();
        let empty = UnionArray::try_new(
            fields,
            Vec::<i8>::new().into(),
            None,
            vec![
                Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
                Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
            ],
        )
        .unwrap();

        // The source has no row to copy into the non-nullable field "a"
        let merged = merge_n(&[&empty as &dyn Array], &[None::<usize>, None]).unwrap();
        let merged = merged.as_union();
        assert_eq!(merged.type_ids(), &[1, 1]);
        assert_eq!(merged.child(0).null_count(), 0);
        assert_eq!(merged.logical_null_count(), 2);
        merged.to_data().validate_full().unwrap();
    }

    #[test]
    fn test_merge_n_nested_empty_sparse_union_child() {
        let non_nullable_ree = ree(1, false).slice(0, 0);
        let non_nullable_union_fields =
            UnionFields::try_new([0], [Field::new("z", DataType::Int32, false)]).unwrap();
        let empty_non_nullable_union: ArrayRef = Arc::new(
            UnionArray::try_new(
                non_nullable_union_fields,
                Vec::<i8>::new().into(),
                Some(Vec::<i32>::new().into()),
                vec![Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef],
            )
            .unwrap(),
        );
        let inner_sparse_fields = UnionFields::try_new(
            [0, 1, 2, 3],
            [
                Field::new("a", DataType::Int32, false),
                Field::new("r", non_nullable_ree.data_type().clone(), false),
                Field::new("u", empty_non_nullable_union.data_type().clone(), false),
                Field::new("b", DataType::Int32, true),
            ],
        )
        .unwrap();
        let empty_sparse: ArrayRef = Arc::new(
            UnionArray::try_new(
                inner_sparse_fields,
                Vec::<i8>::new().into(),
                None,
                vec![
                    Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
                    non_nullable_ree,
                    empty_non_nullable_union,
                    Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
                ],
            )
            .unwrap(),
        );

        let outer_dense_fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("s", empty_sparse.data_type().clone(), true),
                Field::new("x", DataType::Int32, false),
            ],
        )
        .unwrap();
        let outer_dense: ArrayRef = Arc::new(
            UnionArray::try_new(
                outer_dense_fields,
                vec![1].into(),
                Some(vec![0].into()),
                vec![
                    empty_sparse,
                    Arc::new(Int32Array::from(vec![42])) as ArrayRef,
                ],
            )
            .unwrap(),
        );

        // DenseUnion whose only row selects "x", leaving nullable sparse child "s" empty.
        let merged = merge_n(&[outer_dense.as_ref()], &[Some(0_usize), None]).unwrap();
        merged.to_data().validate_full().unwrap();
        let dense = merged.as_union();
        assert_eq!(dense.type_ids(), &[1, 0]);
        assert_eq!(dense.logical_null_count(), 1);
        let sparse = dense.child(0).as_union();
        assert_eq!(sparse.type_ids(), &[3]);
        assert_eq!(sparse.child(0).null_count(), 0);
        assert_eq!(sparse.child(1).logical_null_count(), 0);
        assert_eq!(sparse.child(2).logical_null_count(), 0);
        assert_eq!(sparse.child(3).null_count(), 1);

        // REE wrapping the same DenseUnion with an empty nested SparseUnion child.
        let outer_ree =
            RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1]), outer_dense.as_ref())
                .unwrap();
        let merged = merge_n(&[&outer_ree as &dyn Array], &[Some(0_usize), None]).unwrap();
        merged.to_data().validate_full().unwrap();
        let merged_ree = merged.as_run::<Int32Type>();
        assert_eq!(merged_ree.logical_null_count(), 1);
        let sparse = merged_ree.values().as_union().child(0).as_union();
        assert_eq!(sparse.type_ids(), &[3]);
        assert_eq!(sparse.child(0).null_count(), 0);
        assert_eq!(sparse.child(1).logical_null_count(), 0);
        assert_eq!(sparse.child(2).logical_null_count(), 0);
        assert_eq!(sparse.child(3).null_count(), 1);

        // Non-empty outer SparseUnion with a nullable DenseUnion child whose sparse child is empty.
        let outer_sparse_fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("d", outer_dense.data_type().clone(), true),
                Field::new("k", DataType::Int32, false),
            ],
        )
        .unwrap();
        let outer_sparse = UnionArray::try_new(
            outer_sparse_fields,
            vec![1].into(),
            None,
            vec![
                Arc::clone(&outer_dense),
                Arc::new(Int32Array::from(vec![7])) as ArrayRef,
            ],
        )
        .unwrap();
        let merged = merge_n(&[&outer_sparse as &dyn Array], &[Some(0_usize), None]).unwrap();
        merged.to_data().validate_full().unwrap();
        let outer = merged.as_union();
        assert_eq!(outer.type_ids(), &[1, 0]);
        assert_eq!(outer.child(1).null_count(), 0);
        let sparse = outer.child(0).as_union().child(0).as_union();
        assert_eq!(sparse.type_ids(), &[3]);
        assert_eq!(sparse.child(0).null_count(), 0);
        assert_eq!(sparse.child(1).logical_null_count(), 0);
        assert_eq!(sparse.child(2).logical_null_count(), 0);
        assert_eq!(sparse.child(3).null_count(), 1);
    }
}
