// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Defines take kernel for [Array]

use std::fmt::Display;
use std::mem::ManuallyDrop;
use std::sync::Arc;

use arrow_array::builder::UInt32Builder;
use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::*;
use arrow_buffer::{
    ArrowNativeType, BooleanBuffer, BooleanBufferBuilder, Buffer, MutableBuffer, NullBuffer,
    NullBufferBuilder, OffsetBuffer, RunEndBuffer, ScalarBuffer, bit_util,
};
use arrow_cmp::make_comparator;
use arrow_data::{ArrayData, transform::MutableArrayData};
use arrow_schema::{ArrowError, DataType, FieldRef, SortOptions, UnionFields, UnionMode};

use num_traits::{CheckedAdd, Zero};

/// Take elements by index from [Array], creating a new [Array] from those indexes.
///
/// ```text
/// ┌─────────────────┐      ┌─────────┐                              ┌─────────────────┐
/// │        A        │      │    0    │                              │        A        │
/// ├─────────────────┤      ├─────────┤                              ├─────────────────┤
/// │        D        │      │    2    │                              │        B        │
/// ├─────────────────┤      ├─────────┤   take(values, indices)      ├─────────────────┤
/// │        B        │      │    3    │ ─────────────────────────▶   │        C        │
/// ├─────────────────┤      ├─────────┤                              ├─────────────────┤
/// │        C        │      │    1    │                              │        D        │
/// ├─────────────────┤      └─────────┘                              └─────────────────┘
/// │        E        │
/// └─────────────────┘
///    values array          indices array                              result
/// ```
///
/// For selecting values by index from multiple arrays see [`crate::interleave`]
///
/// Note that this kernel, similar to other kernels in this crate,
/// will avoid allocating where not necessary. Consequently
/// the returned array may share buffers with the inputs
///
/// # Errors
/// This function errors whenever:
/// * An index cannot be casted to `usize` (typically 32 bit architectures)
/// * An index is out of bounds and `options` is set to check bounds.
/// * Taking from a run-end encoded array produces a length that does not fit its run-end type.
///
/// # Panics
///
/// When `options` is not set to check bounds, taking indexes after `len` will panic.
///
/// # See also
/// * [`BatchCoalescer`]: to filter multiple [`RecordBatch`] and coalesce
///   the results into a single array.
///
/// [`BatchCoalescer`]: crate::coalesce::BatchCoalescer
///
/// # Examples
/// ```
/// # use arrow_array::{StringArray, UInt32Array, cast::AsArray};
/// # use arrow_select::take::take;
/// let values = StringArray::from(vec!["zero", "one", "two"]);
///
/// // Take items at index 2, and 1:
/// let indices = UInt32Array::from(vec![2, 1]);
/// let taken = take(&values, &indices, None).unwrap();
/// let taken = taken.as_string::<i32>();
///
/// assert_eq!(*taken, StringArray::from(vec!["two", "one"]));
/// ```
pub fn take(
    values: &dyn Array,
    indices: &dyn Array,
    options: Option<TakeOptions>,
) -> Result<ArrayRef, ArrowError> {
    let options = options.unwrap_or_default();
    downcast_integer_array!(
        indices => {
            let indices = indices.to_indices();
            if options.check_bounds {
                check_bounds(values.len(), &indices)?;
            }
            take_impl::<_, true>(values, &indices)
        },
        d => Err(ArrowError::InvalidArgumentError(format!("Take only supported for integers, got {d:?}")))
    )
}

/// For each [ArrayRef] in the [`Vec<ArrayRef>`], take elements by index and create a new
/// [`Vec<ArrayRef>`] from those indices.
///
/// ```text
/// ┌────────┬────────┐
/// │        │        │           ┌────────┐                                ┌────────┬────────┐
/// │   A    │   1    │           │        │                                │        │        │
/// ├────────┼────────┤           │   0    │                                │   A    │   1    │
/// │        │        │           ├────────┤                                ├────────┼────────┤
/// │   D    │   4    │           │        │                                │        │        │
/// ├────────┼────────┤           │   2    │  take_arrays(values,indices)   │   B    │   2    │
/// │        │        │           ├────────┤                                ├────────┼────────┤
/// │   B    │   2    │           │        │  ───────────────────────────►  │        │        │
/// ├────────┼────────┤           │   3    │                                │   C    │   3    │
/// │        │        │           ├────────┤                                ├────────┼────────┤
/// │   C    │   3    │           │        │                                │        │        │
/// ├────────┼────────┤           │   1    │                                │   D    │   4    │
/// │        │        │           └────────┘                                └────────┼────────┘
/// │   E    │   5    │
/// └────────┴────────┘
///    values arrays             indices array                                      result
/// ```
///
/// # Errors
/// This function errors whenever:
/// * An index cannot be casted to `usize` (typically 32 bit architectures)
/// * An index is out of bounds and `options` is set to check bounds.
///
/// # Panics
///
/// When `options` is not set to check bounds, taking indexes after `len` will panic.
///
/// # Examples
/// ```
/// # use std::sync::Arc;
/// # use arrow_array::{StringArray, UInt32Array, cast::AsArray};
/// # use arrow_select::take::{take, take_arrays};
/// let string_values = Arc::new(StringArray::from(vec!["zero", "one", "two"]));
/// let values = Arc::new(UInt32Array::from(vec![0, 1, 2]));
///
/// // Take items at index 2, and 1:
/// let indices = UInt32Array::from(vec![2, 1]);
/// let taken_arrays = take_arrays(&[string_values, values], &indices, None).unwrap();
/// let taken_string = taken_arrays[0].as_string::<i32>();
/// assert_eq!(*taken_string, StringArray::from(vec!["two", "one"]));
/// let taken_values = taken_arrays[1].as_primitive();
/// assert_eq!(*taken_values, UInt32Array::from(vec![2, 1]));
/// ```
pub fn take_arrays(
    arrays: &[ArrayRef],
    indices: &dyn Array,
    options: Option<TakeOptions>,
) -> Result<Vec<ArrayRef>, ArrowError> {
    arrays
        .iter()
        .map(|array| take(array.as_ref(), indices, options.clone()))
        .collect()
}

/// For each [ArrayRef] in the [`Vec<ArrayRef>`], take elements by index and create a new
/// [`Vec<ArrayRef>`] from those indices, without bounds checking.
///
/// # Safety
///
/// Caller must ensure all values in `indices` are valid indices into each array
/// (i.e. `< array.len()`). Out-of-bounds indices will cause undefined behavior.
///
/// # Errors
///
/// Returns an error if an index value cannot be cast to `usize`.
pub unsafe fn take_arrays_unchecked(
    arrays: &[ArrayRef],
    indices: &dyn Array,
) -> Result<Vec<ArrayRef>, ArrowError> {
    downcast_integer_array!(
        indices => {
            let indices = indices.to_indices();
            arrays
                .iter()
                .map(|array| take_impl::<_, false>(array.as_ref(), &indices))
                .collect()
        },
        d => Err(ArrowError::InvalidArgumentError(format!("Take only supported for integers, got {d:?}")))
    )
}

/// Verifies that the non-null values of `indices` are all `< len`
pub(crate) fn check_bounds<T: ArrowPrimitiveType>(
    len: usize,
    indices: &PrimitiveArray<T>,
) -> Result<(), ArrowError>
where
    T::Native: Display,
{
    let Some(len) = T::Native::from_usize(len) else {
        return if T::DATA_TYPE.is_integer() {
            // the biggest representable value for T::Native is lower than len, e.g: u8::MAX < 512, no need to check bounds
            Ok(())
        } else {
            Err(ArrowError::ComputeError("Cast to usize failed".to_string()))
        };
    };

    // Null slots usually hold in-bounds values, so first check every value with a loop that
    // vectorizes, and look at validity only if that finds one out of bounds
    let in_bounds = indices.values().iter().fold(true, |in_bounds, &i| {
        in_bounds & (i >= T::Native::ZERO) & (i < len)
    });
    if in_bounds {
        Ok(())
    } else if indices.null_count() > 0 {
        indices.iter().flatten().try_for_each(|index| {
            if index >= len {
                return Err(ArrowError::ComputeError(format!(
                    "Array index out of bounds, cannot get item at index {index} from {len} entries"
                )));
            }
            Ok(())
        })
    } else {
        for &index in indices.values() {
            if index < T::Native::ZERO || index >= len {
                return Err(ArrowError::ComputeError(format!(
                    "Array index out of bounds, cannot get item at index {index} from {len} entries"
                )));
            }
        }
        Ok(())
    }
}

#[inline(never)]
fn take_impl<IndexType: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    values: &dyn Array,
    indices: &PrimitiveArray<IndexType>,
) -> Result<ArrayRef, ArrowError> {
    if indices.is_empty() {
        if let DataType::Union(fields, _) = values.data_type()
            && fields.is_empty()
        {
            // `new_empty_array` cannot construct a union with no fields, but an existing empty
            // union can be sliced without materializing a child array.
            return Ok(values.slice(0, 0));
        }
        return Ok(new_empty_array(values.data_type()));
    }
    downcast_primitive_array! {
        values => Ok(Arc::new(take_primitive::<_, _, VALIDATE_INDICES>(values, indices)?)),
        DataType::Boolean => {
            let values = values.as_any().downcast_ref::<BooleanArray>().unwrap();
            Ok(Arc::new(take_boolean::<_, VALIDATE_INDICES>(values, indices)))
        }
        DataType::Utf8 => {
            Ok(Arc::new(take_bytes::<_, _, VALIDATE_INDICES>(values.as_string::<i32>(), indices)?))
        }
        DataType::LargeUtf8 => {
            Ok(Arc::new(take_bytes::<_, _, VALIDATE_INDICES>(values.as_string::<i64>(), indices)?))
        }
        DataType::Utf8View => {
            Ok(Arc::new(take_byte_view::<_, _, VALIDATE_INDICES>(values.as_string_view(), indices)?))
        }
        DataType::List(_) => {
            Ok(Arc::new(take_list::<_, Int32Type, VALIDATE_INDICES>(values.as_list(), indices)?))
        }
        DataType::LargeList(_) => {
            Ok(Arc::new(take_list::<_, Int64Type, VALIDATE_INDICES>(values.as_list(), indices)?))
        }
        DataType::ListView(_) => {
            Ok(Arc::new(take_list_view::<_, Int32Type, VALIDATE_INDICES>(values.as_list_view(), indices)?))
        }
        DataType::LargeListView(_) => {
            Ok(Arc::new(take_list_view::<_, Int64Type, VALIDATE_INDICES>(values.as_list_view(), indices)?))
        }
        DataType::FixedSizeList(_, length) => {
            let values = values
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .unwrap();
            Ok(Arc::new(take_fixed_size_list::<_, VALIDATE_INDICES>(
                values,
                indices,
                *length as u32,
            )?))
        }
        DataType::Map(field, ordered) => {
            let list_arr = ListArray::from(values.as_map().clone());
            let list_data = take_list::<_, Int32Type, VALIDATE_INDICES>(&list_arr, indices)?;
            let (_, offsets, entries, nulls) = list_data.into_parts();
            let entries = entries.as_struct().clone();
            Ok(Arc::new(MapArray::try_new(
                field.clone(),
                offsets,
                entries,
                nulls,
                *ordered,
            )?))
        }
        DataType::Struct(fields) => {
            let array: &StructArray = values.as_struct();
            let arrays  = array
                .columns()
                .iter()
                .map(|a| take_masked_child::<_, VALIDATE_INDICES>(a.as_ref(), indices))
                .collect::<Result<Vec<ArrayRef>, _>>()?;
            let fields: Vec<(FieldRef, ArrayRef)> =
                fields.iter().cloned().zip(arrays).collect();

            // Create the null bit buffer.
            let is_valid: Buffer = indices
                .iter()
                .map(|index| {
                    if let Some(index) = index {
                        array.is_valid(index.to_usize().unwrap())
                    } else {
                        false
                    }
                })
                .collect();

            if fields.is_empty() {
                let nulls = NullBuffer::new(BooleanBuffer::new(is_valid, 0, indices.len()));
                Ok(Arc::new(StructArray::new_empty_fields(indices.len(), Some(nulls))))
            } else {
                Ok(Arc::new(StructArray::from((fields, is_valid))) as ArrayRef)
            }
        }
        DataType::Dictionary(_, _) => downcast_dictionary_array! {
            values => Ok(Arc::new(take_dict::<_, _, VALIDATE_INDICES>(values, indices)?)),
            t => unimplemented!("Take not supported for dictionary type {:?}", t)
        }
        DataType::RunEndEncoded(_, _) => downcast_run_array! {
            values => Ok(Arc::new(take_run(values, indices)?)),
            t => unimplemented!("Take not supported for run type {:?}", t)
        }
        DataType::Binary => {
            Ok(Arc::new(take_bytes::<_, _, VALIDATE_INDICES>(values.as_binary::<i32>(), indices)?))
        }
        DataType::LargeBinary => {
            Ok(Arc::new(take_bytes::<_, _, VALIDATE_INDICES>(values.as_binary::<i64>(), indices)?))
        }
        DataType::BinaryView => {
            Ok(Arc::new(take_byte_view::<_, _, VALIDATE_INDICES>(values.as_binary_view(), indices)?))
        }
        DataType::FixedSizeBinary(size) => {
            let values = values
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap();
            Ok(Arc::new(take_fixed_size_binary::<_, VALIDATE_INDICES>(values, indices, *size)?))
        }
        DataType::Null => {
            // Take applied to a null array produces a null array.
            if values.len() >= indices.len() {
                // If the existing null array is as big as the indices, we can use a slice of it
                // to avoid allocating a new null array.
                Ok(values.slice(0, indices.len()))
            } else {
                // If the existing null array isn't big enough, create a new one.
                Ok(new_null_array(&DataType::Null, indices.len()))
            }
        }
        DataType::Union(fields, UnionMode::Sparse) => {
            let values = values.as_any().downcast_ref::<UnionArray>().unwrap();
            let (type_ids, null_type_id) =
                take_union_type_ids(fields, values.type_ids(), indices)?;
            let children = fields
                .iter()
                .map(|(type_id, _)| {
                    take_sparse_union_child::<_, VALIDATE_INDICES>(
                        values.child(type_id),
                        null_type_id == Some(type_id),
                        indices,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            let array = UnionArray::try_new(fields.clone(), type_ids, None, children)?;
            Ok(Arc::new(array))
        }
        DataType::Union(fields, UnionMode::Dense) => {
            let values = values.as_any().downcast_ref::<UnionArray>().unwrap();

            let (type_ids, _) = take_union_type_ids(fields, values.type_ids(), indices)?;
            let type_ids = PrimitiveArray::<Int8Type>::try_new(type_ids, None)?;
            // Keep index nulls so `take` of each child writes a null instead of
            // reading child offset 0 (the default `take_native` fills in).
            let offsets = <PrimitiveArray<Int32Type>>::try_new(
                take_native::<_, _, VALIDATE_INDICES>(values.offsets().unwrap(), indices),
                indices.nulls().cloned(),
            )?;

            let children = fields.iter()
                .map(|(field_type_id, _)| {
                    let mask = BooleanArray::from_unary(&type_ids, |value_type_id| value_type_id == field_type_id);

                    let indices = crate::filter::filter(&offsets, &mask)?;

                    let values = values.child(field_type_id);

                    take_impl::<_, VALIDATE_INDICES>(values, indices.as_primitive::<Int32Type>())
                })
                .collect::<Result<_, _>>()?;

            let mut child_offsets = [0; 128];

            let offsets = type_ids.values()
                .iter()
                .map(|&i| {
                    let offset = child_offsets[i as usize];

                    child_offsets[i as usize] += 1;

                    offset
                })
                .collect();

            let (_, type_ids, _) = type_ids.into_parts();

            let array = UnionArray::try_new(fields.clone(), type_ids, Some(offsets), children)?;

            Ok(Arc::new(array))
        }
        t => unimplemented!("Take not supported for data type {:?}", t)
    }
}

/// Takes union type ids, substituting a child that can represent a null for
/// null take indices.
///
/// Union arrays do not have a top-level null bitmap. A null is represented by
/// selecting a child that can store a null value. In particular, a null index
/// cannot fall back to type id `0`, as unions are not required to have such a
/// child.
///
/// Returns the taken type ids and, when `indices` contains nulls, the type id
/// used to represent those nulls.
fn take_union_type_ids<IndexType: ArrowPrimitiveType>(
    fields: &UnionFields,
    type_ids: &ScalarBuffer<i8>,
    indices: &PrimitiveArray<IndexType>,
) -> Result<(ScalarBuffer<i8>, Option<i8>), ArrowError> {
    if indices.null_count() == 0 {
        return Ok((take_native::<_, _, true>(type_ids, indices), None));
    }

    let null_type_id = union_null_type_id(fields)?;
    let taken_type_ids = take_native::<_, _, true>(type_ids, indices);
    let type_ids = indices
        .iter()
        .zip(&taken_type_ids)
        .map(|(index, &type_id)| {
            if index.is_some() {
                type_id
            } else {
                null_type_id
            }
        })
        .collect::<ScalarBuffer<_>>();
    Ok((type_ids, Some(null_type_id)))
}

/// Type id of a union child that can represent a newly introduced null.
fn union_null_type_id(fields: &UnionFields) -> Result<i8, ArrowError> {
    fields
        .iter()
        .find_map(|(type_id, field)| field_can_represent_take_null(field).then_some(type_id))
        .ok_or_else(|| {
            ArrowError::ComputeError(
                "Cannot take null indices from a union with no field that can represent nulls"
                    .into(),
            )
        })
}

/// Whether `field` can physically store a newly introduced null.
///
/// Union and RunEndEncoded have no top-level validity bitmap, so a null must
/// be represented by a descendant that is marked nullable. A field marked
/// nullable is not sufficient if its nested type cannot store a null.
fn field_can_represent_take_null(field: &FieldRef) -> bool {
    field.is_nullable() && data_type_can_represent_take_null(field.data_type())
}

/// Whether an array of `data_type` can physically store a newly introduced
/// null, whatever the nullability of the field that holds it.
fn data_type_can_represent_take_null(data_type: &DataType) -> bool {
    match data_type {
        DataType::RunEndEncoded(_, values) => field_can_represent_take_null(values),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, child)| field_can_represent_take_null(child)),
        _ => true,
    }
}

/// Takes a sparse union child for `indices`.
///
/// Null take indices select one child that can represent a null
/// ([`take_union_type_ids`]). Values in the other children at those positions
/// are unspecified, so they are taken with dummy indices instead of introducing
/// nulls that would contradict field metadata.
fn take_sparse_union_child<IndexType: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    values: &dyn Array,
    represent_nulls: bool,
    indices: &PrimitiveArray<IndexType>,
) -> Result<ArrayRef, ArrowError> {
    if represent_nulls || indices.null_count() == 0 {
        return take_impl::<_, VALIDATE_INDICES>(values, indices);
    }

    if values.is_empty() {
        // Dummy index 0 is OOB on an empty child. Sparse children have the same
        // length as the union, so a non-null index is also OOB and already
        // panics in `take_native` via [`take_union_type_ids`].
        return Ok(make_array(
            new_null_array(values.data_type(), indices.len())
                .to_data()
                .into_builder()
                .nulls(None)
                .build()?,
        ));
    }

    take_impl::<_, VALIDATE_INDICES>(values, &indices_without_nulls(indices))
}

/// Whether [`ArrayData::new_null`] can materialize a non-empty placeholder for `data_type`.
///
/// A union with zero fields has no type id for any slot, so constructing a
/// non-empty array of that type (directly or as a child) is impossible.
fn can_construct_take_placeholder(data_type: &DataType) -> bool {
    match data_type {
        DataType::Union(fields, UnionMode::Sparse) => {
            !fields.is_empty()
                && fields
                    .iter()
                    .all(|(_, f)| can_construct_take_placeholder(f.data_type()))
        }
        DataType::Union(fields, UnionMode::Dense) => fields
            .iter()
            .next()
            .is_some_and(|(_, f)| can_construct_take_placeholder(f.data_type())),
        DataType::RunEndEncoded(_, values) => can_construct_take_placeholder(values.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .all(|f| can_construct_take_placeholder(f.data_type())),
        DataType::FixedSizeList(field, list_len) => {
            *list_len == 0 || can_construct_take_placeholder(field.data_type())
        }
        DataType::Dictionary(_, value_type) => can_construct_take_placeholder(value_type),
        _ => true,
    }
}

/// Recursively removes null bitmaps from `data` and its children.
fn strip_non_null_datatype_nulls(data: ArrayData) -> Result<ArrayData, ArrowError> {
    if let DataType::Dictionary(_, value_type) = data.data_type()
        && !data.is_empty()
        && data.child_data()[0].is_empty()
    {
        let dict_value = strip_non_null_datatype_nulls(ArrayData::new_null(value_type, 1))?;
        return data
            .into_builder()
            .nulls(None)
            .child_data(vec![dict_value])
            .build();
    }
    let children = data
        .child_data()
        .iter()
        .cloned()
        .map(strip_non_null_datatype_nulls)
        .collect::<Result<Vec<_>, _>>()?;
    data.into_builder().nulls(None).child_data(children).build()
}

/// Takes a child of a struct or fixed-size list for `indices`.
///
/// The parent marks the rows of null take indices null in its own validity, so
/// the child's values at those rows are unspecified. A child that cannot store
/// a null is taken with dummy indices there instead, or materialized as an
/// unmasked placeholder when the child is empty and every index is null.
fn take_masked_child<IndexType: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    values: &dyn Array,
    indices: &PrimitiveArray<IndexType>,
) -> Result<ArrayRef, ArrowError> {
    if indices.null_count() == 0 || data_type_can_represent_take_null(values.data_type()) {
        return take_impl::<_, VALIDATE_INDICES>(values, indices);
    }

    if values.is_empty() {
        if indices.null_count() == indices.len()
            && can_construct_take_placeholder(values.data_type())
        {
            return Ok(make_array(strip_non_null_datatype_nulls(
                ArrayData::new_null(values.data_type(), indices.len()),
            )?));
        }
        return take_impl::<_, VALIDATE_INDICES>(values, indices);
    }

    take_impl::<_, VALIDATE_INDICES>(values, &indices_without_nulls(indices))
}

/// Replaces null take indices with `0` and drops the null bitmap.
fn indices_without_nulls<IndexType: ArrowPrimitiveType>(
    indices: &PrimitiveArray<IndexType>,
) -> PrimitiveArray<IndexType> {
    let dummy = IndexType::Native::ZERO;
    let normalized = indices.iter().map(|idx| idx.unwrap_or(dummy));
    PrimitiveArray::from_iter_values(normalized)
}

/// Options that define how `take` should behave
#[derive(Clone, Debug, Default)]
pub struct TakeOptions {
    /// Perform bounds check before taking indices from values.
    /// If enabled, an `ArrowError` is returned if the indices are out of bounds.
    /// If not enabled, and indices exceed bounds, the kernel will panic.
    pub check_bounds: bool,
}

/// `take` implementation for all primitive arrays
///
/// This checks if an `indices` slot is populated, and gets the value from `values`
///  as the populated index.
/// If the `indices` slot is null, a null value is returned.
/// For example, given:
///     values:  [1, 2, 3, null, 5]
///     indices: [0, null, 4, 3]
/// The result is: [1 (slot 0), null (null slot), 5 (slot 4), null (slot 3)]
fn take_primitive<T, I, const VALIDATE_INDICES: bool>(
    values: &PrimitiveArray<T>,
    indices: &PrimitiveArray<I>,
) -> Result<PrimitiveArray<T>, ArrowError>
where
    T: ArrowPrimitiveType,
    I: ArrowPrimitiveType,
{
    let values_buf = take_native::<_, _, VALIDATE_INDICES>(values.values(), indices);
    let nulls = take_nulls::<_, VALIDATE_INDICES>(values.nulls(), indices);
    Ok(PrimitiveArray::try_new(values_buf, nulls)?.with_data_type(values.data_type().clone()))
}

#[inline(never)]
fn take_nulls<I: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    values: Option<&NullBuffer>,
    indices: &PrimitiveArray<I>,
) -> Option<NullBuffer> {
    match values.filter(|n| n.null_count() > 0) {
        Some(n) => NullBuffer::from_unsliced_buffer(
            take_bits::<_, VALIDATE_INDICES>(n.inner(), indices).into_inner(),
            indices.len(),
        ),
        None => indices.nulls().cloned(),
    }
}

/// Panics for a valid index that is out of bounds.
///
/// A `panic!` that formats the index inside a loop keeps the index in memory, which costs a
/// stack store for every element. Taking the index by value keeps that in the cold path.
#[cold]
#[inline(never)]
#[track_caller]
fn out_of_bounds_index<I: std::fmt::Debug>(index: I) -> ! {
    panic!("Out-of-bounds index {index:?}")
}

#[inline(never)]
fn take_native<T: ArrowNativeType, I: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    values: &[T],
    indices: &PrimitiveArray<I>,
) -> ScalarBuffer<T> {
    match indices.nulls().filter(|n| n.null_count() > 0) {
        Some(n) => indices
            .values()
            .iter()
            .enumerate()
            .map(|(idx, &index)| match values.get(index.as_usize()) {
                Some(v) => *v,
                // SAFETY: idx<indices.len()
                None => match unsafe { n.inner().value_unchecked(idx) } {
                    false => T::default(),
                    true => out_of_bounds_index(index),
                },
            })
            .collect(),
        None => {
            if VALIDATE_INDICES {
                indices
                    .values()
                    .iter()
                    .map(|index| values[index.as_usize()])
                    .collect()
            } else {
                indices
                    .values()
                    .iter()
                    .map(|index| {
                        // SAFETY: caller guarantees all indices are in-bounds.
                        unsafe { *values.get_unchecked(index.as_usize()) }
                    })
                    .collect()
            }
        }
    }
}

/// Read the bit at `src_bit_idx` from `src` and, if it is set, write a `1` to `dst_bit_idx`
/// in `dst`. Leaves `dst_bit_idx` unchanged (zero) when the source bit is unset.
///
/// ```text
/// src = 0b00100000  (bit 5 is set)
/// copy_bit_if_set(src, 5, dst, 2)  →  dst bit 2 becomes 1
/// ```
///
/// # Safety
/// - `src` must be valid for reads up to byte `src_bit_idx / 8`.
/// - `dst` must be valid for writes up to byte `dst_bit_idx / 8`.
#[inline(always)]
unsafe fn copy_bit_if_set(src: *const u8, src_bit_idx: usize, dst: *mut u8, dst_bit_idx: usize) {
    unsafe {
        if bit_util::get_bit_raw(src, src_bit_idx) {
            bit_util::set_bit_raw(dst, dst_bit_idx);
        }
    }
}

/// Read the bit at `bit_idx` from `src` and return it shifted to `out_pos`, ready to be
/// OR'd into an output byte accumulator.
///
/// ```text
/// src = 0b10100000  (bit 5 is set)
/// pack_bit(src, 5, 2)  →  0b00000100   (bit from position 5, placed at position 2)
/// ```
///
/// # Safety
/// `src` must be valid for reads up to byte `bit_idx / 8`.
#[inline(always)]
unsafe fn pack_bit(src: *const u8, bit_idx: usize, out_pos: usize) -> u8 {
    let byte = unsafe { *src.add(bit_idx >> 3) }; // byte containing bit `bit_idx`
    ((byte >> (bit_idx & 7)) & 1) << out_pos // extract the bit, shift to output position
}

/// Packs 8 selected bits from `src_ptr` (offset by `src_offset` bits) into a byte at bits `0..8`.
///
/// # Safety
/// For every `index` in `indices`, `index.as_usize() + src_offset` must not overflow `usize`, and
/// `src_ptr` must be valid for reads up to byte `(index.as_usize() + src_offset) / 8`.
#[inline(always)]
unsafe fn pack_bits_8<I: ArrowPrimitiveType>(
    src_ptr: *const u8,
    src_offset: usize,
    indices: &[I::Native; 8],
) -> u8 {
    let mut byte = 0u8;
    for (bit, index) in indices.iter().enumerate() {
        let index_val = index.as_usize();
        // SAFETY: caller guarantees `src_ptr` is valid up to `(index_val + src_offset) / 8`.
        byte |= unsafe { pack_bit(src_ptr, index_val + src_offset, bit) };
    }
    byte
}

/// Packs up to `8 - out_bit_offset` selected bits from `src_ptr` into a byte starting at `out_bit_offset`.
///
/// Callers must ensure `out_bit_offset + indices.len() <= 8`.
///
/// # Safety
/// For every `index` in `indices`, `index.as_usize() + src_offset` must not overflow `usize`, and
/// `src_ptr` must be valid for reads up to byte `(index.as_usize() + src_offset) / 8`.
#[inline(always)]
unsafe fn pack_bits_partial<I: ArrowPrimitiveType>(
    src_ptr: *const u8,
    src_offset: usize,
    indices: &[I::Native],
    out_bit_offset: usize,
) -> u8 {
    debug_assert!(out_bit_offset + indices.len() <= 8);
    let mut byte = 0u8;
    for (bit, index) in indices.iter().enumerate() {
        let index_val = index.as_usize();
        // SAFETY: caller guarantees `src_ptr` is valid up to `(index_val + src_offset) / 8`.
        byte |= unsafe { pack_bit(src_ptr, index_val + src_offset, out_bit_offset + bit) };
    }
    byte
}

/// Gathers bits of `values` at `indices` into byte-aligned `out`, starting at bit 0 of `out[0]`.
///
/// Callers must ensure `out.len() >= indices.len().div_ceil(8)`.
///
/// # Safety
/// Every `idx` in `indices` must satisfy `idx.as_usize() < values.len()`.
#[inline(always)]
unsafe fn gather_bits_aligned<I: ArrowPrimitiveType>(
    out: &mut [u8],
    values: &BooleanBuffer,
    indices: &[I::Native],
) {
    debug_assert!(out.len() >= indices.len().div_ceil(8));
    debug_assert!(
        indices.iter().all(|idx| idx.as_usize() < values.len()),
        "gather_bits_aligned requires in-bounds indices",
    );
    let src_offset = values.offset();
    let src_ptr = values.values().as_ptr();
    let (chunks, remainder) = indices.as_chunks::<8>();
    for (out_byte, chunk) in out.iter_mut().zip(chunks) {
        // SAFETY: every `idx` has `idx.as_usize() < values.len()`, so `idx.as_usize() + src_offset`
        // cannot overflow and `src_ptr` is valid up to `(idx.as_usize() + src_offset) / 8`.
        *out_byte = unsafe { pack_bits_8::<I>(src_ptr, src_offset, chunk) };
    }
    if !remainder.is_empty() {
        // SAFETY: `remainder.len() < 8`, and every `idx` has `idx.as_usize() < values.len()`.
        out[chunks.len()] = unsafe { pack_bits_partial::<I>(src_ptr, src_offset, remainder, 0) };
    }
}

/// Appends bits of `values` at `index_values` into `out_slice` starting at bit `start_len`.
///
/// Preserves bits before `start_len`, clears any dirty padding bits in a partial trailing byte
/// at `start_len` before writing, and requires `out_slice.len() >= (start_len + index_values.len()).div_ceil(8)`.
///
/// # Safety
/// Every `idx` in `index_values` must satisfy `idx.as_usize() < values.len()`.
#[inline(always)]
unsafe fn append_taken_bits_into_slice<I: ArrowPrimitiveType>(
    out_slice: &mut [u8],
    start_len: usize,
    values: &BooleanBuffer,
    index_values: &[I::Native],
) {
    if index_values.is_empty() {
        return;
    }
    debug_assert!(out_slice.len() >= (start_len + index_values.len()).div_ceil(8));

    let bit_offset = start_len & 7;
    let (rest_indices, aligned_byte) = if bit_offset != 0 {
        let head = (8 - bit_offset).min(index_values.len());
        let (head_indices, rest_indices) = index_values.split_at(head);
        let src_offset = values.offset();
        let src_ptr = values.values().as_ptr();
        // SAFETY: every `idx` has `idx.as_usize() < values.len()`, so `idx.as_usize() + src_offset`
        // cannot overflow and `src_ptr` is valid up to `(idx.as_usize() + src_offset) / 8`.
        let byte = unsafe { pack_bits_partial::<I>(src_ptr, src_offset, head_indices, bit_offset) };
        let start_byte = start_len >> 3;
        let keep_mask = (1u8 << bit_offset) - 1;
        out_slice[start_byte] = (out_slice[start_byte] & keep_mask) | byte;
        if rest_indices.is_empty() {
            return;
        }
        (rest_indices, start_byte + 1)
    } else {
        (index_values, start_len >> 3)
    };

    // SAFETY: caller guarantees every `idx` in `rest_indices` satisfies `idx.as_usize() < values.len()`.
    unsafe {
        gather_bits_aligned::<I>(&mut out_slice[aligned_byte..], values, rest_indices);
    }
}

/// Gathers the bits of `values` at `indices` and appends them directly into `builder`.
///
/// Preserves existing bits in `builder` and clears any dirty padding bits in a partial
/// trailing byte so zero-padding invariants hold.
///
/// # Safety
/// `indices` must not contain nulls, and every `idx` in `indices.values()` must satisfy
/// `idx.as_usize() < values.len()`.
#[inline(never)]
pub(crate) unsafe fn append_taken_bits<I: ArrowPrimitiveType>(
    builder: &mut BooleanBufferBuilder,
    values: &BooleanBuffer,
    indices: &PrimitiveArray<I>,
) {
    if indices.is_empty() {
        return;
    }

    let index_values = indices.values();
    debug_assert!(
        indices.null_count() == 0 && index_values.iter().all(|idx| idx.as_usize() < values.len()),
        "append_taken_bits requires non-null, in-bounds indices",
    );

    let start_len = builder.len();
    builder.advance(index_values.len());
    // SAFETY: caller guarantees every `idx` in `index_values` satisfies `idx.as_usize() < values.len()`.
    unsafe {
        append_taken_bits_into_slice::<I>(builder.as_slice_mut(), start_len, values, index_values);
    }
}

/// Packs up to 64 selected bits from `src_ptr` into an LSB-first `u64` word.
///
/// Callers must ensure `indices.len() <= 64`.
///
/// # Safety
/// For every `index` in `indices`, `index.as_usize() + src_offset` must not overflow `usize`, and
/// `src_ptr` must be valid for reads up to byte `(index.as_usize() + src_offset) / 8`.
#[inline(always)]
unsafe fn pack_bits_word<I: ArrowPrimitiveType>(
    src_ptr: *const u8,
    src_offset: usize,
    indices: &[I::Native],
) -> u64 {
    debug_assert!(indices.len() <= 64);
    let mut bytes = [0u8; 8];
    let (byte_chunks, tail) = indices.as_chunks::<8>();
    for (out_byte, chunk) in bytes.iter_mut().zip(byte_chunks) {
        // SAFETY: caller guarantees `src_ptr` is valid up to `(index.as_usize() + src_offset) / 8`.
        *out_byte = unsafe { pack_bits_8::<I>(src_ptr, src_offset, chunk) };
    }
    if !tail.is_empty() {
        // SAFETY: caller guarantees `src_ptr` is valid up to `(index.as_usize() + src_offset) / 8`.
        bytes[byte_chunks.len()] = unsafe { pack_bits_partial::<I>(src_ptr, src_offset, tail, 0) };
    }
    u64::from_le_bytes(bytes)
}

/// Appends gathered validity bits directly into an already-materialized [`NullBufferBuilder`].
///
/// Callers must ensure `builder.as_slice().is_some()`.
///
/// # Safety
/// Every `idx` in `index_values` must satisfy `idx.as_usize() < values.len()`.
#[inline(always)]
unsafe fn append_taken_bits_to_materialized_nulls<I: ArrowPrimitiveType>(
    builder: &mut NullBufferBuilder,
    values: &BooleanBuffer,
    index_values: &[I::Native],
) {
    debug_assert!(builder.as_slice().is_some());
    let start_len = builder.len();
    builder.append_n_nulls(index_values.len());
    let out_slice = builder
        .as_slice_mut()
        .expect("materialized NullBufferBuilder has a bitmap slice");
    // SAFETY: caller guarantees every `idx` in `index_values` satisfies `idx.as_usize() < values.len()`.
    unsafe { append_taken_bits_into_slice::<I>(out_slice, start_len, values, index_values) };
}

/// Gathers validity bits from `values` at `indices` and appends them directly to `builder`.
///
/// # Safety
///
/// `indices` must not contain nulls, and every `idx` in `indices.values()` must satisfy
/// `idx.as_usize() < values.len()`.
#[inline(never)]
pub(crate) unsafe fn append_taken_bits_to_nulls<I: ArrowPrimitiveType>(
    builder: &mut NullBufferBuilder,
    values: &BooleanBuffer,
    indices: &PrimitiveArray<I>,
) {
    if indices.is_empty() {
        return;
    }

    let index_values = indices.values();
    debug_assert!(
        indices.null_count() == 0 && index_values.iter().all(|idx| idx.as_usize() < values.len()),
        "append_taken_bits_to_nulls requires non-null, in-bounds indices",
    );

    if builder.as_slice().is_some() {
        // SAFETY: caller guarantees every `idx` in `index_values` satisfies `idx.as_usize() < values.len()`.
        unsafe { append_taken_bits_to_materialized_nulls::<I>(builder, values, index_values) };
        return;
    }

    let src_offset = values.offset();
    let src_ptr = values.values().as_ptr();
    let (word_chunks, remainder) = index_values.as_chunks::<64>();
    let mut valid_prefix = 0usize;
    for (chunk_idx, word_indices) in word_chunks.iter().enumerate() {
        // SAFETY: every `idx` has `idx.as_usize() < values.len()`, so `idx.as_usize() + src_offset`
        // cannot overflow and `src_ptr` is valid up to `(idx.as_usize() + src_offset) / 8`.
        let word = unsafe { pack_bits_word::<I>(src_ptr, src_offset, word_indices) };
        if word == u64::MAX {
            valid_prefix += 64;
        } else {
            if valid_prefix > 0 {
                builder.append_n_non_nulls(valid_prefix);
            }
            // `word != u64::MAX`, so this materializes `builder`.
            builder.append_word(word, 64);
            let rest = &index_values[(chunk_idx + 1) * 64..];
            if !rest.is_empty() {
                // SAFETY: caller guarantees every `idx` in `rest` satisfies `idx.as_usize() < values.len()`.
                unsafe { append_taken_bits_to_materialized_nulls::<I>(builder, values, rest) };
            }
            return;
        }
    }
    if valid_prefix > 0 {
        builder.append_n_non_nulls(valid_prefix);
    }
    if !remainder.is_empty() {
        // SAFETY: every `idx` has `idx.as_usize() < values.len()`, so `idx.as_usize() + src_offset`
        // cannot overflow and `src_ptr` is valid up to `(idx.as_usize() + src_offset) / 8`.
        let word = unsafe { pack_bits_word::<I>(src_ptr, src_offset, remainder) };
        builder.append_word(word, remainder.len());
    }
}

#[inline(never)]
fn take_bits<I: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    values: &BooleanBuffer,
    indices: &PrimitiveArray<I>,
) -> BooleanBuffer {
    let len = indices.len();
    let out_bytes = len.div_ceil(8);

    match indices.nulls().filter(|nulls| nulls.null_count() > 0) {
        Some(index_nulls) => {
            let src_offset = values.offset();
            let src_ptr = values.values().as_ptr();
            let mut output = vec![0u8; out_bytes];
            let out_ptr = output.as_mut_ptr();
            index_nulls.valid_indices().for_each(|valid_idx| {
                // SAFETY: valid_idx < indices.len(), guaranteed by valid_indices().
                let index_val = unsafe { indices.value_unchecked(valid_idx) }.as_usize();
                if VALIDATE_INDICES {
                    if values.value(index_val) {
                        // SAFETY: valid_idx < indices.len() = len, output buffer holds len bits.
                        unsafe { bit_util::set_bit_raw(out_ptr, valid_idx) };
                    }
                } else {
                    // SAFETY: caller guarantees index_val < values.len().
                    unsafe { copy_bit_if_set(src_ptr, index_val + src_offset, out_ptr, valid_idx) };
                }
            });
            BooleanBuffer::new(Buffer::from(output), 0, len)
        }
        None if !VALIDATE_INDICES => {
            let mut output = vec![0u8; out_bytes];
            // SAFETY: when `VALIDATE_INDICES` is false, the caller guarantees every index is `< values.len()`.
            unsafe { gather_bits_aligned::<I>(&mut output, values, indices.values()) };
            BooleanBuffer::new(Buffer::from(output), 0, len)
        }
        None => {
            // Build the output byte-by-byte with an 8-element inner loop so the
            // compiler can fully unroll it and issue the 8 source loads in parallel.
            let mut output = vec![0u8; out_bytes];
            let out_slice = output.as_mut_slice();
            let full_bytes = len / 8;

            for (byte_idx, out_byte) in out_slice.iter_mut().enumerate().take(full_bytes) {
                let base = byte_idx * 8;
                let mut byte = 0u8;
                for bit in 0..8usize {
                    // SAFETY: base + bit < full_bytes * 8 <= len, so base + bit is a valid
                    // position in the indices array.
                    let index_val = unsafe { indices.value_unchecked(base + bit) }.as_usize();
                    byte |= (values.value(index_val) as u8) << bit;
                }
                *out_byte = byte;
            }
            // Handle remaining bits when len is not a multiple of 8.
            if full_bytes < out_bytes {
                let base = full_bytes * 8;
                let mut byte = 0u8;
                for bit in 0..(len - base) {
                    // SAFETY: base + bit < len (remainder loop bound), so base + bit is a
                    // valid position in the indices array.
                    let index_val = unsafe { indices.value_unchecked(base + bit) }.as_usize();
                    byte |= (values.value(index_val) as u8) << bit;
                }
                out_slice[full_bytes] = byte;
            }
            BooleanBuffer::new(Buffer::from(output), 0, len)
        }
    }
}

/// Gather value bits and validity bits from two boolean buffers in a single pass.
/// Used when the values array itself has nulls, avoiding two separate `take_bits` calls.
#[inline(never)]
fn take_bits_with_validity<I: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    values: &BooleanBuffer,
    validity: &BooleanBuffer,
    indices: &PrimitiveArray<I>,
) -> (BooleanBuffer, Option<NullBuffer>) {
    let len = indices.len();
    let value_bit_offset = values.offset();
    let validity_bit_offset = validity.offset();
    let value_data_ptr = values.values().as_ptr();
    let validity_data_ptr = validity.values().as_ptr();
    let out_bytes = len.div_ceil(8);

    let mut value_out = vec![0u8; out_bytes];
    let mut validity_out = vec![0u8; out_bytes];

    match indices.nulls().filter(|nulls| nulls.null_count() > 0) {
        Some(index_nulls) => {
            let value_out_ptr = value_out.as_mut_ptr();
            let validity_out_ptr = validity_out.as_mut_ptr();
            for out_pos in index_nulls.valid_indices() {
                // SAFETY: out_pos < indices.len(), guaranteed by valid_indices().
                let src_idx = unsafe { indices.value_unchecked(out_pos) }.as_usize();
                if VALIDATE_INDICES {
                    if values.value(src_idx) {
                        // SAFETY: out_pos < indices.len() = len, output buffer holds len bits.
                        unsafe { bit_util::set_bit_raw(value_out_ptr, out_pos) };
                    }
                    if validity.value(src_idx) {
                        // SAFETY: out_pos < indices.len() = len, output buffer holds len bits.
                        unsafe { bit_util::set_bit_raw(validity_out_ptr, out_pos) };
                    }
                } else {
                    // SAFETY: caller guarantees src_idx < values.len().
                    unsafe {
                        copy_bit_if_set(
                            value_data_ptr,
                            src_idx + value_bit_offset,
                            value_out_ptr,
                            out_pos,
                        );
                        copy_bit_if_set(
                            validity_data_ptr,
                            src_idx + validity_bit_offset,
                            validity_out_ptr,
                            out_pos,
                        );
                    }
                }
            }
        }
        None => {
            let value_out_slice = value_out.as_mut_slice();
            let validity_out_slice = validity_out.as_mut_slice();
            let full_bytes = len / 8;

            for (byte_idx, (value_out_byte, validity_out_byte)) in value_out_slice
                .iter_mut()
                .zip(validity_out_slice.iter_mut())
                .enumerate()
                .take(full_bytes)
            {
                let bit_base = byte_idx * 8;
                let mut packed_values = 0u8;
                let mut packed_validity = 0u8;
                for bit_pos in 0..8usize {
                    // SAFETY: bit_base + bit_pos < full_bytes * 8 <= len.
                    let src_idx = unsafe { indices.value_unchecked(bit_base + bit_pos) }.as_usize();
                    if VALIDATE_INDICES {
                        packed_values |= (values.value(src_idx) as u8) << bit_pos;
                        packed_validity |= (validity.value(src_idx) as u8) << bit_pos;
                    } else {
                        // SAFETY: caller guarantees src_idx < values.len().
                        packed_values |= unsafe {
                            pack_bit(value_data_ptr, src_idx + value_bit_offset, bit_pos)
                        };
                        packed_validity |= unsafe {
                            pack_bit(validity_data_ptr, src_idx + validity_bit_offset, bit_pos)
                        };
                    }
                }
                *value_out_byte = packed_values;
                *validity_out_byte = packed_validity;
            }
            // Handle remaining bits when len is not a multiple of 8.
            if full_bytes < out_bytes {
                let bit_base = full_bytes * 8;
                let mut packed_values = 0u8;
                let mut packed_validity = 0u8;
                for bit_pos in 0..(len - bit_base) {
                    // SAFETY: bit_base + bit_pos < len (remainder loop bound).
                    let src_idx = unsafe { indices.value_unchecked(bit_base + bit_pos) }.as_usize();
                    if VALIDATE_INDICES {
                        packed_values |= (values.value(src_idx) as u8) << bit_pos;
                        packed_validity |= (validity.value(src_idx) as u8) << bit_pos;
                    } else {
                        // SAFETY: caller guarantees src_idx < values.len().
                        packed_values |= unsafe {
                            pack_bit(value_data_ptr, src_idx + value_bit_offset, bit_pos)
                        };
                        packed_validity |= unsafe {
                            pack_bit(validity_data_ptr, src_idx + validity_bit_offset, bit_pos)
                        };
                    }
                }
                value_out_slice[full_bytes] = packed_values;
                validity_out_slice[full_bytes] = packed_validity;
            }
        }
    }

    let value_buf_out = BooleanBuffer::new(Buffer::from(value_out), 0, len);
    let validity_buf_out = NullBuffer::from_unsliced_buffer(validity_out, len);
    (value_buf_out, validity_buf_out)
}

/// `take` implementation for boolean arrays
fn take_boolean<IndexType: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    array: &BooleanArray,
    indices: &PrimitiveArray<IndexType>,
) -> BooleanArray {
    let bits = array.values();
    match array.nulls().filter(|n| n.null_count() > 0) {
        Some(array_nulls) => {
            let (val_buf, null_buf) =
                take_bits_with_validity::<_, VALIDATE_INDICES>(bits, array_nulls.inner(), indices);
            BooleanArray::new(val_buf, null_buf)
        }
        None => {
            let val_buf = take_bits::<_, VALIDATE_INDICES>(bits, indices);
            let null_buf = take_nulls::<_, VALIDATE_INDICES>(None, indices);
            BooleanArray::new(val_buf, null_buf)
        }
    }
}

/// `take` implementation for string arrays
fn take_bytes<T: ByteArrayType, IndexType: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    array: &GenericByteArray<T>,
    indices: &PrimitiveArray<IndexType>,
) -> Result<GenericByteArray<T>, ArrowError> {
    let mut values: Vec<u8> = Vec::new();
    let mut offsets = Vec::with_capacity(indices.len() + 1);
    offsets.push(T::Offset::default());

    let input_offsets = array.value_offsets();
    let mut capacity = 0;
    let nulls = take_nulls::<_, VALIDATE_INDICES>(array.nulls(), indices);

    // Branch on output nulls — `None` means every output slot is valid.
    match nulls.as_ref().filter(|n| n.null_count() > 0) {
        // Fast path: no nulls in output, every index is valid.
        None => {
            for index in indices.values() {
                let index = index.as_usize();
                let start = input_offsets[index].as_usize();
                let end = input_offsets[index + 1].as_usize();
                capacity += end - start;
                offsets.push(
                    T::Offset::from_usize(capacity)
                        .ok_or_else(|| ArrowError::OffsetOverflowError(capacity))?,
                );
            }

            values.reserve(capacity);

            let dst = values.spare_capacity_mut();
            debug_assert!(dst.len() >= capacity);
            let mut offset = 0;

            for index in indices.values() {
                // SAFETY: in-bounds proven by the first loop's bounds-checked offset access.
                // dst asserted above to include the required capacity.
                unsafe {
                    let data: &[u8] = array.value_unchecked(index.as_usize()).as_ref();
                    std::ptr::copy_nonoverlapping(
                        data.as_ptr(),
                        dst.get_unchecked_mut(offset..).as_mut_ptr().cast::<u8>(),
                        data.len(),
                    );
                    offset += data.len();
                }
            }

            // SAFETY: wrote exactly `capacity` bytes above; reserved on line above.
            unsafe {
                values.set_len(capacity);
            }
        }
        // Nullable path: only process valid (non-null) output positions.
        Some(output_nulls) => {
            let mut source_ranges = Vec::with_capacity(indices.len() - output_nulls.null_count());
            let mut last_filled = 0;

            // Pre-fill offsets; we overwrite valid positions below.
            offsets.resize(indices.len() + 1, T::Offset::default());

            // Pass 1: find all valid ranges that need to be copied.
            for i in output_nulls.valid_indices() {
                let current_offset = T::Offset::from_usize(capacity)
                    .ok_or_else(|| ArrowError::OffsetOverflowError(capacity))?;
                // Fill offsets for skipped null slots so they get zero-length ranges.
                if last_filled < i {
                    offsets[last_filled + 1..=i].fill(current_offset);
                }

                // SAFETY: `i` comes from a validity bitmap over `indices`, so it is in-bounds.
                let index = unsafe { indices.value_unchecked(i) }.as_usize();
                let start = input_offsets[index].as_usize();
                let end = input_offsets[index + 1].as_usize();
                capacity += end - start;
                offsets[i + 1] = T::Offset::from_usize(capacity)
                    .ok_or_else(|| ArrowError::OffsetOverflowError(capacity))?;

                source_ranges.push((start, end));
                last_filled = i + 1;
            }

            // Fill trailing null offsets after the last valid position.
            let final_offset = T::Offset::from_usize(capacity)
                .ok_or_else(|| ArrowError::OffsetOverflowError(capacity))?;
            offsets[last_filled + 1..].fill(final_offset);
            // Pass 2: copy byte data for all collected ranges.
            values.reserve(capacity);
            debug_assert_eq!(
                source_ranges.iter().map(|(s, e)| e - s).sum::<usize>(),
                capacity,
                "capacity must equal total bytes across all ranges"
            );

            let src = array.value_data();
            let src = src.as_ptr();
            let dst = values.spare_capacity_mut();
            debug_assert!(dst.len() >= capacity);

            let mut offset = 0;

            for (start, end) in source_ranges {
                let value_len = end - start;
                // SAFETY: caller guarantees each (start, end) is in-bounds of `src`.
                // `dst` asserted above to include the required capacity.
                // The regions don't overlap (src is input, dst is a fresh allocation).
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        src.add(start),
                        dst.get_unchecked_mut(offset..).as_mut_ptr().cast::<u8>(),
                        value_len,
                    );
                    offset += value_len;
                }
            }
            // SAFETY: caller guarantees `capacity` == total bytes across all ranges,
            // so the loop above wrote exactly `capacity` bytes.
            unsafe { values.set_len(capacity) };
        }
    }

    // SAFETY: offsets are monotonically increasing and in-bounds of `values`,
    // and `nulls` (if present) has length == `indices.len()`.
    let array = unsafe {
        let offsets = OffsetBuffer::new_unchecked(offsets.into());
        GenericByteArray::<T>::new_unchecked(offsets, values.into(), nulls)
    };

    Ok(array)
}

/// `take` implementation for byte view arrays
fn take_byte_view<T: ByteViewType, IndexType: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    array: &GenericByteViewArray<T>,
    indices: &PrimitiveArray<IndexType>,
) -> Result<GenericByteViewArray<T>, ArrowError> {
    let new_views = take_native::<_, _, VALIDATE_INDICES>(array.views(), indices);
    let new_nulls = take_nulls::<_, VALIDATE_INDICES>(array.nulls(), indices);
    let buffers = Arc::clone(array.data_buffers());
    // Safety:  array.views was valid, and take_native copies only valid values, and verifies bounds
    Ok(unsafe { GenericByteViewArray::new_unchecked(new_views, buffers, new_nulls) })
}

/// `take` implementation for list arrays
///
/// Copies the selected list entries' child slices into a new child array
/// via `MutableArrayData`, then reconstructs a list array with new offsets
fn take_list<IndexType, OffsetType, const VALIDATE_INDICES: bool>(
    values: &GenericListArray<OffsetType::Native>,
    indices: &PrimitiveArray<IndexType>,
) -> Result<GenericListArray<OffsetType::Native>, ArrowError>
where
    IndexType: ArrowPrimitiveType,
    OffsetType: ArrowPrimitiveType,
    OffsetType::Native: OffsetSizeTrait,
    PrimitiveArray<OffsetType>: From<Vec<OffsetType::Native>>,
{
    let src_offsets = values.value_offsets();
    let child_data = values.values().to_data();
    // The number of child values that the rows use, excluding values outside a slice
    let visible_child_len = (values.offsets().last() - values.offsets().first()).as_usize();
    // An estimate of the output's child length, from the average length of the rows
    let estimated_child_len = visible_child_len
        .checked_div(values.len())
        .map_or(0, |avg| avg.saturating_mul(indices.len()));
    let nulls = take_nulls::<_, VALIDATE_INDICES>(values.nulls(), indices);

    let mut dst_offsets = Vec::with_capacity(indices.len() + 1);
    dst_offsets.push(OffsetType::Native::zero());

    let field = values.value_field().clone();

    if child_data.null_count() == 0
        && let Some(bytes_per_value) = child_data.data_type().primitive_width()
    {
        let values_buf = &child_data.buffers()[0];
        let child_buf_offset = child_data.offset() * bytes_per_value;

        let capacity = estimated_child_len.saturating_mul(bytes_per_value);
        let mut dst_buf = MutableBuffer::try_with_capacity(capacity)
            .map_err(|e| ArrowError::MemoryError(e.to_string()))?;

        let mut child_len = OffsetType::Native::zero();

        match nulls.as_ref().filter(|n| n.null_count() > 0) {
            None => {
                for &idx in indices.values() {
                    let row = idx.as_usize();
                    let start = child_buf_offset + src_offsets[row].as_usize() * bytes_per_value;
                    let end = child_buf_offset + src_offsets[row + 1].as_usize() * bytes_per_value;
                    dst_buf
                        .try_extend_from_slice(&values_buf[start..end])
                        .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
                    child_len = child_len
                        .checked_add(&(src_offsets[row + 1] - src_offsets[row]))
                        .ok_or_else(|| ArrowError::OffsetOverflowError(child_len.as_usize()))?;
                    dst_offsets.push(child_len);
                }
            }
            Some(valid) => {
                let mut prev = 0;
                for vidx in valid.valid_indices() {
                    // Fill offsets for null values between the two valid indices.
                    if prev < vidx {
                        dst_offsets.extend(std::iter::repeat_n(child_len, vidx - prev));
                    }
                    // SAFETY: vidx < indices.len(), guaranteed by valid_indices().
                    let row = unsafe { indices.value_unchecked(vidx) }.as_usize();
                    let (start, end) = if VALIDATE_INDICES {
                        (
                            child_buf_offset + src_offsets[row].as_usize() * bytes_per_value,
                            child_buf_offset + src_offsets[row + 1].as_usize() * bytes_per_value,
                        )
                    } else {
                        // SAFETY: caller guarantees row < values.len(), so row+1 is also in bounds.
                        unsafe {
                            (
                                child_buf_offset
                                    + src_offsets.get_unchecked(row).as_usize() * bytes_per_value,
                                child_buf_offset
                                    + src_offsets.get_unchecked(row + 1).as_usize()
                                        * bytes_per_value,
                            )
                        }
                    };
                    dst_buf
                        .try_extend_from_slice(&values_buf[start..end])
                        .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
                    child_len = child_len
                        .checked_add(&(src_offsets[row + 1] - src_offsets[row]))
                        .ok_or_else(|| ArrowError::OffsetOverflowError(child_len.as_usize()))?;
                    dst_offsets.push(child_len);
                    prev = vidx + 1;
                }
                dst_offsets.extend(std::iter::repeat_n(child_len, indices.len() - prev));
            }
        }

        debug_assert_eq!(
            dst_offsets.len(),
            indices.len() + 1,
            "New offsets was filled under/over the expected capacity"
        );

        // Safety: data_type, len, and buffer are all derived from the already-validated
        // source child_data, so re-validation is unnecessary.
        let child = make_array(unsafe {
            ArrayData::builder(child_data.data_type().clone())
                .len(child_len.as_usize())
                .add_buffer(dst_buf.into())
                .build_unchecked()
        });
        // SAFETY: `dst_offsets` is constructed to be monotonically increasing above.
        let offsets = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(dst_offsets)) };
        return GenericListArray::<OffsetType::Native>::try_new(field, offsets, child, nulls);
    }

    let mut mutable = MutableArrayData::try_new(
        vec![&child_data],
        child_data.null_count() > 0,
        estimated_child_len,
    )?;

    match nulls.as_ref().filter(|n| n.null_count() > 0) {
        None => {
            for idx in indices.values() {
                let row = idx.as_usize();
                mutable.try_extend(
                    0,
                    src_offsets[row].as_usize(),
                    src_offsets[row + 1].as_usize(),
                )?;
                dst_offsets.push(
                    OffsetType::Native::from_usize(mutable.len())
                        .ok_or_else(|| ArrowError::OffsetOverflowError(mutable.len()))?,
                );
            }
        }
        Some(valid) => {
            let mut last = 0;
            for i in valid.valid_indices() {
                let current = OffsetType::Native::from_usize(mutable.len())
                    .ok_or_else(|| ArrowError::OffsetOverflowError(mutable.len()))?;
                if last < i {
                    dst_offsets.extend(std::iter::repeat_n(current, i - last));
                }
                // SAFETY: i < indices.len(), guaranteed by valid_indices().
                let row = unsafe { indices.value_unchecked(i) }.as_usize();
                let (start, end) = if VALIDATE_INDICES {
                    (src_offsets[row].as_usize(), src_offsets[row + 1].as_usize())
                } else {
                    // SAFETY: caller guarantees row < values.len(), so row+1 is also in bounds.
                    unsafe {
                        (
                            src_offsets.get_unchecked(row).as_usize(),
                            src_offsets.get_unchecked(row + 1).as_usize(),
                        )
                    }
                };
                mutable.try_extend(0, start, end)?;
                dst_offsets.push(
                    OffsetType::Native::from_usize(mutable.len())
                        .ok_or_else(|| ArrowError::OffsetOverflowError(mutable.len()))?,
                );
                last = i + 1;
            }
            // Filling offsets for null values at the end
            let final_offset = OffsetType::Native::from_usize(mutable.len())
                .ok_or_else(|| ArrowError::OffsetOverflowError(mutable.len()))?;
            dst_offsets.extend(std::iter::repeat_n(final_offset, indices.len() - last));
        }
    }

    debug_assert_eq!(dst_offsets.len(), indices.len() + 1);

    // SAFETY: `dst_offsets` is constructed to be monotonically increasing above
    let offsets = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(dst_offsets)) };
    let child = make_array(mutable.freeze());
    GenericListArray::<OffsetType::Native>::try_new(field, offsets, child, nulls)
}

fn take_list_view<IndexType, OffsetType, const VALIDATE_INDICES: bool>(
    values: &GenericListViewArray<OffsetType::Native>,
    indices: &PrimitiveArray<IndexType>,
) -> Result<GenericListViewArray<OffsetType::Native>, ArrowError>
where
    IndexType: ArrowPrimitiveType,
    OffsetType: ArrowPrimitiveType,
    OffsetType::Native: OffsetSizeTrait,
{
    let taken_offsets = take_native::<_, _, VALIDATE_INDICES>(values.offsets(), indices);
    let taken_sizes = take_native::<_, _, VALIDATE_INDICES>(values.sizes(), indices);
    let nulls = take_nulls::<_, VALIDATE_INDICES>(values.nulls(), indices);

    let field = match values.data_type() {
        DataType::ListView(field) | DataType::LargeListView(field) => field.clone(),
        d => unreachable!("take_list_view called with non-list-view data type {d}"),
    };

    // SAFETY: the taken offsets/sizes are a permutation of the (valid) input
    // offsets/sizes, so they remain within the bounds of the child array.
    Ok(unsafe {
        GenericListViewArray::<OffsetType::Native>::new_unchecked(
            field,
            taken_offsets,
            taken_sizes,
            Arc::clone(values.values()),
            nulls,
        )
    })
}

/// `take` implementation for `FixedSizeListArray`
///
/// Calculates the index and indexed offset for the inner array,
/// applying `take` on the inner array, then reconstructing a list array
/// with the indexed offsets
fn take_fixed_size_list<IndexType: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    values: &FixedSizeListArray,
    indices: &PrimitiveArray<IndexType>,
    length: <UInt32Type as ArrowPrimitiveType>::Native,
) -> Result<FixedSizeListArray, ArrowError> {
    let field = values.value_field();
    let child = values.values();
    let nulls = take_nulls::<_, VALIDATE_INDICES>(values.nulls(), indices);

    // Fast path: primitive child with no nulls  copy row-sized byte blocks directly,
    let taken_child = if child.null_count() == 0
        && let Some(element_size) = child.data_type().primitive_width()
    {
        take_fixed_size_list_primitive(
            child,
            indices,
            length as usize,
            element_size,
            nulls.as_ref(),
        )?
    } else {
        let list_indices = take_value_indices_from_fixed_size_list(values, indices, length)?;
        take_masked_child::<UInt32Type, VALIDATE_INDICES>(child.as_ref(), &list_indices)?
    };

    FixedSizeListArray::try_new_with_length(
        field.clone(),
        length as i32,
        taken_child,
        nulls,
        indices.len(),
    )
}

/// Copies `src` into `dst`, which has the same length.
///
/// `copy_from_slice` of a length known only at run time calls `memcpy`, which costs more
/// than copying a short row. Rows of 4 to 32 bytes are copied as two integers, which may
/// overlap. Unlike fixed-size `copy_from_slice` calls, LLVM does not merge integer copies
/// across the branches back into one `memcpy` of the run-time length.
#[inline(always)]
fn copy_row(dst: &mut [u8], src: &[u8]) {
    let n = src.len();
    if (16..=32).contains(&n) {
        let head = u128::from_ne_bytes(src[..16].try_into().unwrap());
        let tail = u128::from_ne_bytes(src[n - 16..].try_into().unwrap());
        dst[..16].copy_from_slice(&head.to_ne_bytes());
        dst[n - 16..].copy_from_slice(&tail.to_ne_bytes());
    } else if (8..16).contains(&n) {
        let head = u64::from_ne_bytes(src[..8].try_into().unwrap());
        let tail = u64::from_ne_bytes(src[n - 8..].try_into().unwrap());
        dst[..8].copy_from_slice(&head.to_ne_bytes());
        dst[n - 8..].copy_from_slice(&tail.to_ne_bytes());
    } else if (4..8).contains(&n) {
        let head = u32::from_ne_bytes(src[..4].try_into().unwrap());
        let tail = u32::from_ne_bytes(src[n - 4..].try_into().unwrap());
        dst[..4].copy_from_slice(&head.to_ne_bytes());
        dst[n - 4..].copy_from_slice(&tail.to_ne_bytes());
    } else {
        dst.copy_from_slice(src);
    }
}

/// Copies the `row_bytes` long row of `src` at each valid index into the same position of
/// `out`. Rows start `src_offset` bytes into `src`. The rows of null indices are left as they
/// are, because a null index can be out of bounds.
///
/// The width checks in [`copy_row`] are the same for every row, so LLVM moves them out of the
/// loop, and each width class gets its own loop.
#[inline(always)]
fn copy_rows<I: ArrowPrimitiveType>(
    out: &mut [u8],
    src: &[u8],
    src_offset: usize,
    row_bytes: usize,
    indices: &PrimitiveArray<I>,
) {
    if indices.null_count() == 0 {
        for (out_row, index) in indices.values().iter().enumerate() {
            let start = src_offset + index.as_usize() * row_bytes;
            copy_row(
                &mut out[out_row * row_bytes..(out_row + 1) * row_bytes],
                &src[start..start + row_bytes],
            );
        }
    } else {
        // Not `copy_row`: after the branch on validity, which is hard to predict, it measured
        // slower than `copy_from_slice` on Linux aarch64
        for (out_row, index) in indices.values().iter().enumerate() {
            if indices.is_valid(out_row) {
                let start = src_offset + index.as_usize() * row_bytes;
                out[out_row * row_bytes..(out_row + 1) * row_bytes]
                    .copy_from_slice(&src[start..start + row_bytes]);
            }
        }
    }
}

#[inline(never)]
fn take_fixed_size_list_primitive<IndexType: ArrowPrimitiveType>(
    child: &ArrayRef,
    indices: &PrimitiveArray<IndexType>,
    list_size: usize,
    element_size: usize,
    taken_row_nulls: Option<&NullBuffer>,
) -> Result<ArrayRef, ArrowError> {
    let row_bytes = list_size
        .checked_mul(element_size)
        .ok_or_else(|| ArrowError::MemoryError("take output size overflow".into()))?;
    let child_data = child.to_data();
    let src = child_data.buffers()[0].as_slice();
    let child_byte_offset = child_data.offset() * element_size;

    let out_len = indices
        .len()
        .checked_mul(list_size)
        .ok_or_else(|| ArrowError::MemoryError("take output size overflow".into()))?;
    let out_byte_len = indices
        .len()
        .checked_mul(row_bytes)
        .ok_or_else(|| ArrowError::MemoryError("take output size overflow".into()))?;

    let mut out = MutableBuffer::try_from_len_zeroed(out_byte_len)
        .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
    let out_slice = out.as_slice_mut();

    copy_rows(out_slice, src, child_byte_offset, row_bytes, indices);
    // Expand the per-row null bitmap to per-element: each null row produces `list_size` null elements.
    let child_null_buf = taken_row_nulls
        .map(|n| {
            n.try_expand(list_size)
                .map(|n| n.buffer().clone())
                .map_err(|e| ArrowError::MemoryError(e.to_string()))
        })
        .transpose()?;

    // SAFETY:
    // - The data buffer has `indices.len() * row_bytes` bytes = `out_len` elements of a
    //   primitive type, matching `.len(out_len)`.
    // - The null buffer (when present) is `ceil(out_len, 8)` bytes via
    //   `try_expand(list_size).buffer()`.
    // - Primitive types have exactly one value buffer.
    let array_data = unsafe {
        ArrayData::builder(child.data_type().clone())
            .len(out_len)
            .add_buffer(out.into())
            .null_bit_buffer(child_null_buf)
            .build_unchecked()
    };
    Ok(make_array(array_data))
}

/// The take kernel implementation for `FixedSizeBinaryArray`.
///
/// The computation is done in two steps:
/// - Compute the values buffer
/// - Compute the null buffer
fn take_fixed_size_binary<IndexType: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    values: &FixedSizeBinaryArray,
    indices: &PrimitiveArray<IndexType>,
    size: i32,
) -> Result<FixedSizeBinaryArray, ArrowError> {
    let size_usize = usize::try_from(size).map_err(|_| {
        ArrowError::InvalidArgumentError(format!("Cannot convert size '{size}' to usize"))
    })?;

    let result_buffer = match size_usize {
        1 => take_fixed_size::<IndexType, 1>(values.values(), indices),
        2 => take_fixed_size::<IndexType, 2>(values.values(), indices),
        4 => take_fixed_size::<IndexType, 4>(values.values(), indices),
        8 => take_fixed_size::<IndexType, 8>(values.values(), indices),
        16 => take_fixed_size::<IndexType, 16>(values.values(), indices),
        _ => take_fixed_size_binary_buffer_dynamic_length(values, indices, size_usize),
    };

    let value_nulls = take_nulls::<_, VALIDATE_INDICES>(values.nulls(), indices);
    let final_nulls = NullBuffer::union(value_nulls.as_ref(), indices.nulls());

    return FixedSizeBinaryArray::try_new_with_len(size, result_buffer, final_nulls, indices.len());

    /// Implementation of the take kernel for fixed size binary arrays.
    #[inline(never)]
    fn take_fixed_size_binary_buffer_dynamic_length<IndexType: ArrowPrimitiveType>(
        values: &FixedSizeBinaryArray,
        indices: &PrimitiveArray<IndexType>,
        size_usize: usize,
    ) -> Buffer {
        let values_buffer = values.values().as_slice();
        if size_usize <= 32 {
            let mut output = vec![0; indices.len() * size_usize];
            copy_rows(&mut output, values_buffer, 0, size_usize, indices);
            return output.into();
        }
        let mut output = Vec::with_capacity(indices.len() * size_usize);

        if indices.null_count() == 0 {
            let array_iter = indices.values().iter().map(|idx| {
                let offset = idx.as_usize() * size_usize;
                &values_buffer[offset..offset + size_usize]
            });
            for slice in array_iter {
                output.extend_from_slice(slice);
            }
        } else {
            // The indices nullability cannot be ignored here because the values buffer may contain
            // nulls which should not cause a panic.
            let array_iter = indices.iter().map(|idx| {
                idx.map(|idx| {
                    let offset = idx.as_usize() * size_usize;
                    &values_buffer[offset..offset + size_usize]
                })
            });
            for slice in array_iter {
                match slice {
                    None => output.resize(output.len() + size_usize, 0),
                    Some(slice) => output.extend_from_slice(slice),
                }
            }
        }

        output.into()
    }
}

/// Implements the take kernel semantics over a flat [`Buffer`], interpreting it as a slice of
/// `&[[u8; N]]`, where `N` is a compile-time constant. The usage of a flat [`Buffer`] allows using
/// this kernel without an available [`ArrowPrimitiveType`] (e.g., for `[u8; 5]`).
///
/// # Using This Function in the Primitive Take Kernel
///
/// This function is basically the same as [`take_native`] but just on a flat [`Buffer`] instead of
/// the primitive [`ScalarBuffer`]. Ideally, the [`take_primitive`] kernel should just use this
/// more general function. However, the "idiomatic code" requires the
/// [feature(generic_const_exprs)](https://github.com/rust-lang/rust/issues/76560) for calling
/// `take_fixed_size<I, { size_of::<T::Native> () } >(...)`. Once this feature has been stabilized,
/// we can use this function also in the primitive kernels.
fn take_fixed_size<IndexType: ArrowPrimitiveType, const N: usize>(
    buffer: &Buffer,
    indices: &PrimitiveArray<IndexType>,
) -> Buffer {
    assert_eq!(
        buffer.len() % N,
        0,
        "Invalid array length in take_fixed_size"
    );

    let ptr = buffer.as_ptr();
    let chunk_ptr = ptr.cast::<[u8; N]>();
    let chunk_len = buffer.len() / N;
    let buffer: &[[u8; N]] = unsafe {
        // SAFETY: interpret an already valid slice as a slice of N-byte chunks. N divides buffer
        // length without remainder.
        std::slice::from_raw_parts(chunk_ptr, chunk_len)
    };

    let result_buffer = match indices.nulls().filter(|n| n.null_count() > 0) {
        Some(n) => indices
            .values()
            .iter()
            .enumerate()
            .map(|(idx, &index)| {
                // Select a reference, not a value: merging two `[u8; 16]` values goes
                // through a stack slot for every element.
                *buffer.get(index.as_usize()).unwrap_or_else(|| {
                    // SAFETY: idx<indices.len()
                    if unsafe { n.inner().value_unchecked(idx) } {
                        out_of_bounds_index(index)
                    }
                    &[0u8; N]
                })
            })
            .collect::<Vec<_>>(),
        None => indices
            .values()
            .iter()
            .map(|index| buffer[index.as_usize()])
            .collect::<Vec<_>>(),
    };

    let mut vec = ManuallyDrop::new(result_buffer); // Prevent de-allocation
    let ptr = vec.as_mut_ptr();
    let len = vec.len();
    let cap = vec.capacity();
    let result_buffer = unsafe {
        // SAFETY: flattening an already valid Vec.
        Vec::from_raw_parts(ptr.cast::<u8>(), len * N, cap * N)
    };

    Buffer::from_vec(result_buffer)
}

/// `take` implementation for dictionary arrays
///
/// applies `take` to the keys of the dictionary array and returns a new dictionary array
/// with the same dictionary values and reordered keys
fn take_dict<T: ArrowDictionaryKeyType, I: ArrowPrimitiveType, const VALIDATE_INDICES: bool>(
    values: &DictionaryArray<T>,
    indices: &PrimitiveArray<I>,
) -> Result<DictionaryArray<T>, ArrowError> {
    let new_keys = take_primitive::<_, _, VALIDATE_INDICES>(values.keys(), indices)?;
    Ok(unsafe { DictionaryArray::new_unchecked(new_keys, values.values().clone()) })
}

/// `take` implementation for run arrays
///
/// Finds physical indices for the given logical indices and builds output run array
/// by taking values in the input run_array.values at the physical indices.
/// The output run array will be run encoded on the physical indices and not on output values.
/// For e.g. an input `RunArray{ run_ends = [2,4,6,8], values=[1,2,1,2] }` and `logical_indices=[2,3,6,7]`
/// would be converted to `physical_indices=[1,1,3,3]` which will be used to build
/// output `RunArray{ run_ends=[2,4], values=[2,2] }`.
///
/// A null logical index becomes a null run. Consecutive nulls are merged.
fn take_run<T: RunEndIndexType, I: ArrowPrimitiveType>(
    run_array: &RunArray<T>,
    logical_indices: &PrimitiveArray<I>,
) -> Result<RunArray<T>, ArrowError> {
    if logical_indices.null_count() > 0 && !run_array.values_field().is_nullable() {
        return Err(ArrowError::ComputeError(
            "Cannot take null indices from a RunEndEncoded array with a non-nullable values field"
                .into(),
        ));
    }

    let physical_indices = physical_indices_for_take(run_array, logical_indices)?;

    // New run ends count indices, not input rows. Reject a length that does
    // not fit the run-end type before building them, as `concat` does.
    let output_len = physical_indices.len();
    if T::Native::from_usize(output_len).is_none() {
        return Err(ArrowError::RunEndIndexOverflowError);
    }

    // Run encode the physical indices into new_run_ends
    // Keep track of the physical indices to take in take_value_indices.
    // Physical-index unwraps are safe: each index came from a valid run array
    // and fits in `I::Native`. `ix` is less than `output_len`.
    let mut new_run_ends = Vec::with_capacity(1);
    let mut take_value_indices = Vec::with_capacity(1);
    let mut take_value_is_valid = NullBufferBuilder::new(1);

    let values_cmp = make_comparator(
        run_array.values().as_ref(),
        run_array.values().as_ref(),
        SortOptions::default(),
    )?;

    for ix in 1..physical_indices.len() {
        let prev_idx = physical_indices[ix - 1];
        let cur_idx = physical_indices[ix];
        if is_new_run_take(run_array.values().as_ref(), prev_idx, cur_idx, &values_cmp) {
            // Safe unwrap since physical indices came from a valid run array.
            let index = I::Native::from_usize(prev_idx.unwrap_or_default()).unwrap();
            take_value_indices.push(index);
            take_value_is_valid
                .append(prev_idx.is_some_and(|idx| run_array.values().is_valid(idx)));
            new_run_ends
                .push(T::Native::from_usize(ix).ok_or(ArrowError::RunEndIndexOverflowError)?);
        }
    }
    let last = physical_indices[output_len - 1];
    // Safe unwrap since physical indices came from a valid run array.
    let index = I::Native::from_usize(last.unwrap_or_default()).unwrap();
    take_value_indices.push(index);
    take_value_is_valid.append(last.is_some_and(|idx| run_array.values().is_valid(idx)));
    new_run_ends
        .push(T::Native::from_usize(output_len).ok_or(ArrowError::RunEndIndexOverflowError)?);

    // SAFETY: run-ends are strictly increasing with last value == logical length.
    let run_ends = unsafe {
        RunEndBuffer::new_unchecked(ScalarBuffer::from(new_run_ends), 0, physical_indices.len())
    };

    let nulls = take_value_is_valid.finish();
    let take_value_indices =
        PrimitiveArray::<I>::new(ScalarBuffer::from(take_value_indices), nulls);

    let new_values = take(run_array.values(), &take_value_indices, None)?;

    // SAFETY: `new_values` has one entry per run.
    Ok(
        unsafe {
            RunArray::<T>::new_unchecked(run_array.data_type().clone(), run_ends, new_values)
        },
    )
}

/// Physical run index for each logical take slot.
///
/// `None` means the logical index is null. Only valid indices are passed to
/// [`RunArray::get_physical_indices`]; a null slot's backing integer is ignored
/// and may be out of range.
fn physical_indices_for_take<T: RunEndIndexType, I: ArrowPrimitiveType>(
    run_array: &RunArray<T>,
    logical_indices: &PrimitiveArray<I>,
) -> Result<Vec<Option<usize>>, ArrowError> {
    if logical_indices.null_count() == 0 {
        return Ok(run_array
            .get_physical_indices(logical_indices.values())?
            .into_iter()
            .map(Some)
            .collect());
    }

    let valid_logical: Vec<_> = logical_indices.iter().flatten().collect();

    let valid_physical = if valid_logical.is_empty() {
        Vec::new()
    } else {
        run_array.get_physical_indices(&valid_logical)?
    };

    let mut valid_physical = valid_physical.into_iter();
    Ok(logical_indices
        .iter()
        .map(|index| index.map(|_| valid_physical.next().unwrap()))
        .collect())
}

fn is_new_run_take(
    values: &dyn Array,
    prev_idx: Option<usize>,
    cur_idx: Option<usize>,
    values_cmp: &arrow_cmp::DynComparator,
) -> bool {
    let prev_valid = prev_idx.is_some_and(|idx| values.is_valid(idx));
    let cur_valid = cur_idx.is_some_and(|idx| values.is_valid(idx));
    match (prev_valid, cur_valid) {
        (false, false) => false,
        (true, true) => {
            let prev = prev_idx.unwrap();
            let cur = cur_idx.unwrap();
            prev != cur && values_cmp(cur, prev).is_ne()
        }
        _ => true,
    }
}

/// Takes/filters a fixed size list array's inner data using the offsets of the list array.
fn take_value_indices_from_fixed_size_list<IndexType>(
    list: &FixedSizeListArray,
    indices: &PrimitiveArray<IndexType>,
    length: <UInt32Type as ArrowPrimitiveType>::Native,
) -> Result<PrimitiveArray<UInt32Type>, ArrowError>
where
    IndexType: ArrowPrimitiveType,
{
    let mut values = UInt32Builder::with_capacity(length as usize * indices.len());

    for i in 0..indices.len() {
        if indices.is_valid(i) {
            let index = indices
                .value(i)
                .to_usize()
                .ok_or_else(|| ArrowError::ComputeError("Cast to usize failed".to_string()))?;
            let start = u32::try_from(list.value_offset_at(index)).map_err(|_| {
                ArrowError::ComputeError("FixedSizeList offset overflows u32".to_string())
            })?;

            // Safety: Range always has known length.
            unsafe {
                values.append_trusted_len_iter(start..start + length);
            }
        } else {
            values.append_nulls(length as usize);
        }
    }

    Ok(values.finish())
}

/// To avoid generating take implementations for every index type, instead we
/// only generate for UInt32 and UInt64 and coerce inputs to these types
trait ToIndices {
    type T: ArrowPrimitiveType;

    fn to_indices(&self) -> PrimitiveArray<Self::T>;
}

macro_rules! to_indices_reinterpret {
    ($t:ty, $o:ty) => {
        impl ToIndices for PrimitiveArray<$t> {
            type T = $o;

            fn to_indices(&self) -> PrimitiveArray<$o> {
                let cast = ScalarBuffer::new(self.values().inner().clone(), 0, self.len());
                PrimitiveArray::new(cast, self.nulls().cloned())
            }
        }
    };
}

macro_rules! to_indices_identity {
    ($t:ty) => {
        impl ToIndices for PrimitiveArray<$t> {
            type T = $t;

            fn to_indices(&self) -> PrimitiveArray<$t> {
                self.clone()
            }
        }
    };
}

macro_rules! to_indices_widening {
    ($t:ty, $o:ty) => {
        impl ToIndices for PrimitiveArray<$t> {
            type T = UInt32Type;

            fn to_indices(&self) -> PrimitiveArray<$o> {
                let cast = self.values().iter().copied().map(|x| x as _).collect();
                PrimitiveArray::new(cast, self.nulls().cloned())
            }
        }
    };
}

to_indices_widening!(UInt8Type, UInt32Type);
to_indices_widening!(Int8Type, UInt32Type);

to_indices_widening!(UInt16Type, UInt32Type);
to_indices_widening!(Int16Type, UInt32Type);

to_indices_identity!(UInt32Type);
to_indices_reinterpret!(Int32Type, UInt32Type);

to_indices_identity!(UInt64Type);
to_indices_reinterpret!(Int64Type, UInt64Type);

/// Take rows by index from [`RecordBatch`] and returns a new [`RecordBatch`] from those indexes.
///
/// This function will call [`take`] on each array of the [`RecordBatch`] and assemble a new [`RecordBatch`].
///
/// # Errors
/// This function errors whenever:
/// * `indices` is not an integer array
/// * A non-null index is not less than the number of rows
/// * A taken column's offsets overflow, e.g. more than `i32::MAX` bytes of `Utf8` data
///
/// # Example
/// ```
/// # use std::sync::Arc;
/// # use arrow_array::{StringArray, Int32Array, UInt32Array, RecordBatch};
/// # use arrow_schema::{DataType, Field, Schema};
/// # use arrow_select::take::take_record_batch;
/// let schema = Arc::new(Schema::new(vec![
///     Field::new("a", DataType::Int32, true),
///     Field::new("b", DataType::Utf8, true),
/// ]));
/// let batch = RecordBatch::try_new(
///     schema.clone(),
///     vec![
///         Arc::new(Int32Array::from_iter_values(0..20)),
///         Arc::new(StringArray::from_iter_values(
///             (0..20).map(|i| format!("str-{}", i)),
///         )),
///     ],
/// )
/// .unwrap();
///
/// let indices = UInt32Array::from(vec![1, 5, 10]);
/// let taken = take_record_batch(&batch, &indices).unwrap();
///
/// let expected = RecordBatch::try_new(
///     schema,
///     vec![
///         Arc::new(Int32Array::from(vec![1, 5, 10])),
///         Arc::new(StringArray::from(vec!["str-1", "str-5", "str-10"])),
///     ],
/// )
/// .unwrap();
/// assert_eq!(taken, expected);
/// ```
pub fn take_record_batch(
    record_batch: &RecordBatch,
    indices: &dyn Array,
) -> Result<RecordBatch, ArrowError> {
    downcast_integer_array!(
        indices => {
            let indices = indices.to_indices();
            // Check once against the row count, which every column shares. A checked take of
            // one column would not do: some types (e.g. `Null`) read no index.
            check_bounds(record_batch.num_rows(), &indices)?;
            let columns = record_batch
                .columns()
                .iter()
                .map(|c| take_impl::<_, false>(c.as_ref(), &indices))
                .collect::<Result<Vec<_>, _>>()?;
            // Null indices can put nulls in non-nullable columns, which this rejects. The
            // row count is needed for a batch with no columns.
            let options = RecordBatchOptions::new().with_row_count(Some(indices.len()));
            RecordBatch::try_new_with_options(record_batch.schema(), columns, &options)
        },
        d => Err(ArrowError::InvalidArgumentError(format!("Take only supported for integers, got {d:?}")))
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::builder::*;
    use arrow_buffer::{IntervalDayTime, IntervalMonthDayNano};
    use arrow_schema::{Field, Fields, Schema, TimeUnit, UnionFields};
    use num_traits::ToPrimitive;

    fn test_take_decimal_arrays(
        data: Vec<Option<i128>>,
        index: &UInt32Array,
        options: Option<TakeOptions>,
        expected_data: Vec<Option<i128>>,
        precision: &u8,
        scale: &i8,
    ) -> Result<(), ArrowError> {
        let output = data
            .into_iter()
            .collect::<Decimal128Array>()
            .with_precision_and_scale(*precision, *scale)
            .unwrap();

        let expected = expected_data
            .into_iter()
            .collect::<Decimal128Array>()
            .with_precision_and_scale(*precision, *scale)
            .unwrap();

        let expected = Arc::new(expected) as ArrayRef;
        let output = take(&output, index, options).unwrap();
        assert_eq!(&output, &expected);
        Ok(())
    }

    fn test_take_boolean_arrays(
        data: Vec<Option<bool>>,
        index: &UInt32Array,
        options: Option<TakeOptions>,
        expected_data: Vec<Option<bool>>,
    ) {
        let output = BooleanArray::from(data);
        let expected = Arc::new(BooleanArray::from(expected_data)) as ArrayRef;
        let output = take(&output, index, options).unwrap();
        assert_eq!(&output, &expected)
    }

    fn test_take_primitive_arrays<T>(
        data: Vec<Option<T::Native>>,
        index: &UInt32Array,
        options: Option<TakeOptions>,
        expected_data: Vec<Option<T::Native>>,
    ) -> Result<(), ArrowError>
    where
        T: ArrowPrimitiveType,
        PrimitiveArray<T>: From<Vec<Option<T::Native>>>,
    {
        let output = PrimitiveArray::<T>::from(data);
        let expected = Arc::new(PrimitiveArray::<T>::from(expected_data)) as ArrayRef;
        let output = take(&output, index, options)?;
        assert_eq!(&output, &expected);
        Ok(())
    }

    fn test_take_primitive_arrays_non_null<T>(
        data: Vec<T::Native>,
        index: &UInt32Array,
        options: Option<TakeOptions>,
        expected_data: Vec<Option<T::Native>>,
    ) -> Result<(), ArrowError>
    where
        T: ArrowPrimitiveType,
        PrimitiveArray<T>: From<Vec<T::Native>>,
        PrimitiveArray<T>: From<Vec<Option<T::Native>>>,
    {
        let output = PrimitiveArray::<T>::from(data);
        let expected = Arc::new(PrimitiveArray::<T>::from(expected_data)) as ArrayRef;
        let output = take(&output, index, options)?;
        assert_eq!(&output, &expected);
        Ok(())
    }

    fn test_take_impl_primitive_arrays<T, I>(
        data: Vec<Option<T::Native>>,
        index: &PrimitiveArray<I>,
        options: Option<TakeOptions>,
        expected_data: Vec<Option<T::Native>>,
    ) where
        T: ArrowPrimitiveType,
        PrimitiveArray<T>: From<Vec<Option<T::Native>>>,
        I: ArrowPrimitiveType,
    {
        let output = PrimitiveArray::<T>::from(data);
        let expected = PrimitiveArray::<T>::from(expected_data);
        let output = take(&output, index, options).unwrap();
        let output = output.as_any().downcast_ref::<PrimitiveArray<T>>().unwrap();
        assert_eq!(output, &expected)
    }

    // create a simple struct for testing purposes
    fn create_test_struct(values: Vec<Option<(Option<bool>, Option<i32>)>>) -> StructArray {
        let mut struct_builder = StructBuilder::new(
            Fields::from(vec![
                Field::new("a", DataType::Boolean, true),
                Field::new("b", DataType::Int32, true),
            ]),
            vec![
                Box::new(BooleanBuilder::with_capacity(values.len())),
                Box::new(Int32Builder::with_capacity(values.len())),
            ],
        );

        for value in values {
            struct_builder
                .field_builder::<BooleanBuilder>(0)
                .unwrap()
                .append_option(value.and_then(|v| v.0));
            struct_builder
                .field_builder::<Int32Builder>(1)
                .unwrap()
                .append_option(value.and_then(|v| v.1));
            struct_builder.append(value.is_some());
        }
        struct_builder.finish()
    }

    #[test]
    fn test_take_decimal128_non_null_indices() {
        let index = UInt32Array::from(vec![0, 5, 3, 1, 4, 2]);
        let precision: u8 = 10;
        let scale: i8 = 5;
        test_take_decimal_arrays(
            vec![None, Some(3), Some(5), Some(2), Some(3), None],
            &index,
            None,
            vec![None, None, Some(2), Some(3), Some(3), Some(5)],
            &precision,
            &scale,
        )
        .unwrap();
    }

    #[test]
    fn test_take_decimal128() {
        let index = UInt32Array::from(vec![Some(3), None, Some(1), Some(3), Some(2)]);
        let precision: u8 = 10;
        let scale: i8 = 5;
        test_take_decimal_arrays(
            vec![Some(0), Some(1), Some(2), Some(3), Some(4)],
            &index,
            None,
            vec![Some(3), None, Some(1), Some(3), Some(2)],
            &precision,
            &scale,
        )
        .unwrap();
    }

    #[test]
    fn test_take_primitive_non_null_indices() {
        let index = UInt32Array::from(vec![0, 5, 3, 1, 4, 2]);
        test_take_primitive_arrays::<Int8Type>(
            vec![None, Some(3), Some(5), Some(2), Some(3), None],
            &index,
            None,
            vec![None, None, Some(2), Some(3), Some(3), Some(5)],
        )
        .unwrap();
    }

    #[test]
    fn test_take_primitive_non_null_values() {
        let index = UInt32Array::from(vec![Some(3), None, Some(1), Some(3), Some(2)]);
        test_take_primitive_arrays::<Int8Type>(
            vec![Some(0), Some(1), Some(2), Some(3), Some(4)],
            &index,
            None,
            vec![Some(3), None, Some(1), Some(3), Some(2)],
        )
        .unwrap();
    }

    #[test]
    fn test_take_primitive_non_null() {
        let index = UInt32Array::from(vec![0, 5, 3, 1, 4, 2]);
        test_take_primitive_arrays::<Int8Type>(
            vec![Some(0), Some(3), Some(5), Some(2), Some(3), Some(1)],
            &index,
            None,
            vec![Some(0), Some(1), Some(2), Some(3), Some(3), Some(5)],
        )
        .unwrap();
    }

    #[test]
    fn test_take_primitive_nullable_indices_non_null_values_with_offset() {
        let index = UInt32Array::from(vec![Some(0), Some(1), Some(2), Some(3), None, None]);
        let index = index.slice(2, 4);
        let index = index.as_any().downcast_ref::<UInt32Array>().unwrap();

        assert_eq!(
            index,
            &UInt32Array::from(vec![Some(2), Some(3), None, None])
        );

        test_take_primitive_arrays_non_null::<Int64Type>(
            vec![0, 10, 20, 30, 40, 50],
            index,
            None,
            vec![Some(20), Some(30), None, None],
        )
        .unwrap();
    }

    #[test]
    fn test_take_primitive_nullable_indices_nullable_values_with_offset() {
        let index = UInt32Array::from(vec![Some(0), Some(1), Some(2), Some(3), None, None]);
        let index = index.slice(2, 4);
        let index = index.as_any().downcast_ref::<UInt32Array>().unwrap();

        assert_eq!(
            index,
            &UInt32Array::from(vec![Some(2), Some(3), None, None])
        );

        test_take_primitive_arrays::<Int64Type>(
            vec![None, None, Some(20), Some(30), Some(40), Some(50)],
            index,
            None,
            vec![Some(20), Some(30), None, None],
        )
        .unwrap();
    }

    #[test]
    fn test_take_primitive() {
        let index = UInt32Array::from(vec![Some(3), None, Some(1), Some(3), Some(2)]);

        // int8
        test_take_primitive_arrays::<Int8Type>(
            vec![Some(0), None, Some(2), Some(3), None],
            &index,
            None,
            vec![Some(3), None, None, Some(3), Some(2)],
        )
        .unwrap();

        // int16
        test_take_primitive_arrays::<Int16Type>(
            vec![Some(0), None, Some(2), Some(3), None],
            &index,
            None,
            vec![Some(3), None, None, Some(3), Some(2)],
        )
        .unwrap();

        // int32
        test_take_primitive_arrays::<Int32Type>(
            vec![Some(0), None, Some(2), Some(3), None],
            &index,
            None,
            vec![Some(3), None, None, Some(3), Some(2)],
        )
        .unwrap();

        // int64
        test_take_primitive_arrays::<Int64Type>(
            vec![Some(0), None, Some(2), Some(3), None],
            &index,
            None,
            vec![Some(3), None, None, Some(3), Some(2)],
        )
        .unwrap();

        // uint8
        test_take_primitive_arrays::<UInt8Type>(
            vec![Some(0), None, Some(2), Some(3), None],
            &index,
            None,
            vec![Some(3), None, None, Some(3), Some(2)],
        )
        .unwrap();

        // uint16
        test_take_primitive_arrays::<UInt16Type>(
            vec![Some(0), None, Some(2), Some(3), None],
            &index,
            None,
            vec![Some(3), None, None, Some(3), Some(2)],
        )
        .unwrap();

        // uint32
        test_take_primitive_arrays::<UInt32Type>(
            vec![Some(0), None, Some(2), Some(3), None],
            &index,
            None,
            vec![Some(3), None, None, Some(3), Some(2)],
        )
        .unwrap();

        // int64
        test_take_primitive_arrays::<Int64Type>(
            vec![Some(0), None, Some(2), Some(-15), None],
            &index,
            None,
            vec![Some(-15), None, None, Some(-15), Some(2)],
        )
        .unwrap();

        // interval_year_month
        test_take_primitive_arrays::<IntervalYearMonthType>(
            vec![Some(0), None, Some(2), Some(-15), None],
            &index,
            None,
            vec![Some(-15), None, None, Some(-15), Some(2)],
        )
        .unwrap();

        // interval_day_time
        let v1 = IntervalDayTime::new(0, 0);
        let v2 = IntervalDayTime::new(2, 0);
        let v3 = IntervalDayTime::new(-15, 0);
        test_take_primitive_arrays::<IntervalDayTimeType>(
            vec![Some(v1), None, Some(v2), Some(v3), None],
            &index,
            None,
            vec![Some(v3), None, None, Some(v3), Some(v2)],
        )
        .unwrap();

        // interval_month_day_nano
        let v1 = IntervalMonthDayNano::new(0, 0, 0);
        let v2 = IntervalMonthDayNano::new(2, 0, 0);
        let v3 = IntervalMonthDayNano::new(-15, 0, 0);
        test_take_primitive_arrays::<IntervalMonthDayNanoType>(
            vec![Some(v1), None, Some(v2), Some(v3), None],
            &index,
            None,
            vec![Some(v3), None, None, Some(v3), Some(v2)],
        )
        .unwrap();

        // duration_second
        test_take_primitive_arrays::<DurationSecondType>(
            vec![Some(0), None, Some(2), Some(-15), None],
            &index,
            None,
            vec![Some(-15), None, None, Some(-15), Some(2)],
        )
        .unwrap();

        // duration_millisecond
        test_take_primitive_arrays::<DurationMillisecondType>(
            vec![Some(0), None, Some(2), Some(-15), None],
            &index,
            None,
            vec![Some(-15), None, None, Some(-15), Some(2)],
        )
        .unwrap();

        // duration_microsecond
        test_take_primitive_arrays::<DurationMicrosecondType>(
            vec![Some(0), None, Some(2), Some(-15), None],
            &index,
            None,
            vec![Some(-15), None, None, Some(-15), Some(2)],
        )
        .unwrap();

        // duration_nanosecond
        test_take_primitive_arrays::<DurationNanosecondType>(
            vec![Some(0), None, Some(2), Some(-15), None],
            &index,
            None,
            vec![Some(-15), None, None, Some(-15), Some(2)],
        )
        .unwrap();

        // float32
        test_take_primitive_arrays::<Float32Type>(
            vec![Some(0.0), None, Some(2.21), Some(-3.1), None],
            &index,
            None,
            vec![Some(-3.1), None, None, Some(-3.1), Some(2.21)],
        )
        .unwrap();

        // float64
        test_take_primitive_arrays::<Float64Type>(
            vec![Some(0.0), None, Some(2.21), Some(-3.1), None],
            &index,
            None,
            vec![Some(-3.1), None, None, Some(-3.1), Some(2.21)],
        )
        .unwrap();
    }

    #[test]
    fn test_take_preserve_timezone() {
        let index = Int64Array::from(vec![Some(0), None]);

        let input = TimestampNanosecondArray::from(vec![
            1_639_715_368_000_000_000,
            1_639_715_368_000_000_000,
        ])
        .with_timezone("UTC".to_string());
        let result = take(&input, &index, None).unwrap();
        match result.data_type() {
            DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
                assert_eq!(tz.clone(), Some("UTC".into()))
            }
            _ => panic!(),
        }
    }

    #[test]
    fn test_take_impl_primitive_with_int64_indices() {
        let index = Int64Array::from(vec![Some(3), None, Some(1), Some(3), Some(2)]);

        // int16
        test_take_impl_primitive_arrays::<Int16Type, Int64Type>(
            vec![Some(0), None, Some(2), Some(3), None],
            &index,
            None,
            vec![Some(3), None, None, Some(3), Some(2)],
        );

        // int64
        test_take_impl_primitive_arrays::<Int64Type, Int64Type>(
            vec![Some(0), None, Some(2), Some(-15), None],
            &index,
            None,
            vec![Some(-15), None, None, Some(-15), Some(2)],
        );

        // uint64
        test_take_impl_primitive_arrays::<UInt64Type, Int64Type>(
            vec![Some(0), None, Some(2), Some(3), None],
            &index,
            None,
            vec![Some(3), None, None, Some(3), Some(2)],
        );

        // duration_millisecond
        test_take_impl_primitive_arrays::<DurationMillisecondType, Int64Type>(
            vec![Some(0), None, Some(2), Some(-15), None],
            &index,
            None,
            vec![Some(-15), None, None, Some(-15), Some(2)],
        );

        // float32
        test_take_impl_primitive_arrays::<Float32Type, Int64Type>(
            vec![Some(0.0), None, Some(2.21), Some(-3.1), None],
            &index,
            None,
            vec![Some(-3.1), None, None, Some(-3.1), Some(2.21)],
        );
    }

    #[test]
    fn test_take_impl_primitive_with_uint8_indices() {
        let index = UInt8Array::from(vec![Some(3), None, Some(1), Some(3), Some(2)]);

        // int16
        test_take_impl_primitive_arrays::<Int16Type, UInt8Type>(
            vec![Some(0), None, Some(2), Some(3), None],
            &index,
            None,
            vec![Some(3), None, None, Some(3), Some(2)],
        );

        // duration_millisecond
        test_take_impl_primitive_arrays::<DurationMillisecondType, UInt8Type>(
            vec![Some(0), None, Some(2), Some(-15), None],
            &index,
            None,
            vec![Some(-15), None, None, Some(-15), Some(2)],
        );

        // float32
        test_take_impl_primitive_arrays::<Float32Type, UInt8Type>(
            vec![Some(0.0), None, Some(2.21), Some(-3.1), None],
            &index,
            None,
            vec![Some(-3.1), None, None, Some(-3.1), Some(2.21)],
        );
    }

    #[test]
    fn test_take_bool() {
        let index = UInt32Array::from(vec![Some(3), None, Some(1), Some(3), Some(2)]);
        // boolean
        test_take_boolean_arrays(
            vec![Some(false), None, Some(true), Some(false), None],
            &index,
            None,
            vec![Some(false), None, None, Some(false), Some(true)],
        );
    }

    #[test]
    fn test_take_bool_nullable_index() {
        // indices where the masked invalid elements would be out of bounds
        let index = UInt32Array::new(
            ScalarBuffer::from(vec![99, 0, 999, 1, 9999, 2]),
            Some(NullBuffer::from(vec![
                false, true, false, true, false, true,
            ])),
        );
        test_take_boolean_arrays(
            vec![Some(true), None, Some(false)],
            &index,
            None,
            vec![None, Some(true), None, None, None, Some(false)],
        );
    }

    #[test]
    fn test_take_bool_nullable_index_nonnull_values() {
        // indices where the masked invalid elements would be out of bounds
        let index = UInt32Array::new(
            ScalarBuffer::from(vec![99, 0, 999, 1, 9999, 2]),
            Some(NullBuffer::from(vec![
                false, true, false, true, false, true,
            ])),
        );
        test_take_boolean_arrays(
            vec![Some(true), Some(true), Some(false)],
            &index,
            None,
            vec![None, Some(true), None, Some(true), None, Some(false)],
        );
    }

    #[test]
    fn test_take_bool_with_offset() {
        let index = UInt32Array::from(vec![Some(3), None, Some(1), Some(3), Some(2), None]);
        let index = index.slice(2, 4);
        let index = index
            .as_any()
            .downcast_ref::<PrimitiveArray<UInt32Type>>()
            .unwrap();

        // boolean
        test_take_boolean_arrays(
            vec![Some(false), None, Some(true), Some(false), None],
            index,
            None,
            vec![None, Some(false), Some(true), None],
        );
    }

    #[test]
    // Null indices + sliced source boolean array — exercises src_offset in the sparse take_bits path.
    fn test_take_bool_nullable_index_sliced_source() {
        let source = BooleanArray::from(vec![Some(true), Some(false), Some(true), Some(false)]);
        let source = source.slice(1, 3); // logical: [false, true, false], offset=1
        let source = source;

        let indices = UInt32Array::from(vec![Some(2), None, Some(0)]);
        let result = take(&source, &indices, None).unwrap();
        let result = result.as_any().downcast_ref::<BooleanArray>().unwrap();

        let expected = BooleanArray::from(vec![Some(false), None, Some(false)]);
        assert_eq!(result, &expected);
    }

    #[test]
    // >8 elements: exercises the 8-at-a-time unrolled byte packing in take_bits.
    fn test_take_bool_no_nulls_multi_byte() {
        let source = BooleanArray::from(vec![
            true, false, true, true, false, false, true, false, true, true,
        ]);
        let indices = UInt32Array::from(vec![0, 2, 4, 6, 8, 1, 3, 5, 7, 9]);
        let result = take(&source, &indices, None).unwrap();
        let result = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        let expected = BooleanArray::from(vec![
            true, true, false, true, true, false, true, false, false, true,
        ]);
        assert_eq!(result, &expected);
    }

    #[test]
    // Sliced source: verifies src_offset is applied when no null indices.
    fn test_take_bool_no_nulls_sliced_source() {
        let source = BooleanArray::from(vec![true, false, true, false, true]);
        let source = source.slice(2, 3); // [true, false, true], offset=2
        let source = source.as_any().downcast_ref::<BooleanArray>().unwrap();
        let indices = UInt32Array::from(vec![2, 0, 1]);
        let result = take(source, &indices, None).unwrap();
        let result = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        let expected = BooleanArray::from(vec![true, true, false]);
        assert_eq!(result, &expected);
    }

    #[test]
    // Nullable source, >8 elements: exercises the 8-at-a-time unrolled byte packing in take_bits_with_validity.
    fn test_take_bool_nullable_values_multi_byte() {
        let source = BooleanArray::from(vec![
            Some(true),
            None,
            Some(false),
            Some(true),
            None,
            Some(false),
            Some(true),
            Some(false),
            Some(true),
            None,
        ]);
        let indices = UInt32Array::from(vec![0, 2, 4, 6, 8, 1, 3, 5, 7, 9]);
        let result = take(&source, &indices, None).unwrap();
        let result = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        let expected = BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(true),
            Some(true),
            None,
            Some(true),
            Some(false),
            Some(false),
            None,
        ]);
        assert_eq!(result, &expected);
    }

    #[test]
    // Nullable source, null indices, sliced source: verifies src_offset with both null paths.
    fn test_take_bool_nullable_values_sliced_source_null_indices() {
        let source =
            BooleanArray::from(vec![Some(true), Some(false), None, Some(true), Some(false)]);
        let source = source.slice(1, 4); // [false, null, true, false], offset=1
        let source = source.as_any().downcast_ref::<BooleanArray>().unwrap();
        let indices = UInt32Array::from(vec![Some(3), None, Some(1), Some(0)]);
        let result = take(source, &indices, None).unwrap();
        let result = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        let expected = BooleanArray::from(vec![Some(false), None, None, Some(false)]);
        assert_eq!(result, &expected);
    }

    #[test]
    #[should_panic(expected = "assertion failed: idx < self.bit_len")]
    fn test_take_bool_oob_no_check_bounds_panics() {
        let array = BooleanArray::from(vec![true, false, true]);
        let indices = Int32Array::from(vec![0, 1, 10]);
        take(&array, &indices, None).unwrap();
    }

    #[test]
    fn test_append_taken_bits_alignment_and_lengths() {
        let raw_values: Vec<bool> = (0..80).map(|i| i % 5 == 0 || i % 7 == 1).collect();
        let values = BooleanBuffer::from_iter(raw_values).slice(5, 67);
        let lengths = [0usize, 1, 2, 5, 7, 8, 9, 15, 16, 17, 63, 64, 65];

        for prefix_len in 0..=8usize {
            let prefix: Vec<bool> = (0..prefix_len).map(|i| i % 2 == 0).collect();
            for &append_len in &lengths {
                let raw_idx: Vec<u32> = (0..append_len + 3)
                    .map(|i| ((i * 11 + prefix_len) % values.len()) as u32)
                    .collect();
                let indices = UInt32Array::from(raw_idx).slice(3, append_len);

                let expected_bits: Vec<bool> = prefix
                    .iter()
                    .copied()
                    .chain((0..append_len).map(|i| values.value(indices.value(i) as usize)))
                    .collect();

                let mut builder = BooleanBufferBuilder::new(prefix_len + append_len);
                builder.append_slice(&prefix);
                // SAFETY: all indices are non-null and `< values.len()`.
                unsafe { append_taken_bits(&mut builder, &values, &indices) };
                let actual = builder.build();
                let actual_bits: Vec<bool> = actual.iter().collect();
                assert_eq!(
                    actual_bits, expected_bits,
                    "mismatch for prefix_len={prefix_len}, append_len={append_len}",
                );
            }
        }

        // Empty values and empty indices should leave existing builder state untouched.
        let empty_values = BooleanBuffer::new_unset(0);
        let empty_indices = UInt32Array::from(Vec::<u32>::new());
        let mut empty_builder = BooleanBufferBuilder::new(4);
        empty_builder.append(true);
        // SAFETY: `empty_indices` is empty.
        unsafe { append_taken_bits(&mut empty_builder, &empty_values, &empty_indices) };
        assert_eq!(empty_builder.build().iter().collect::<Vec<_>>(), vec![true]);

        // Generic index types (e.g. Int32 and UInt64).
        let int32_indices = Int32Array::from(vec![0, 5, 10, 15, 20, 25, 30, 35, 40]).slice(1, 7);
        let uint64_indices = UInt64Array::from(vec![2, 4, 6, 8, 10, 12, 14, 16, 18]).slice(2, 6);
        let mut i32_builder = BooleanBufferBuilder::new(16);
        i32_builder.append(false);
        // SAFETY: all indices are non-negative, non-null, and `< values.len()`.
        unsafe { append_taken_bits(&mut i32_builder, &values, &int32_indices) };
        let expected_i32: Vec<bool> = std::iter::once(false)
            .chain((0..int32_indices.len()).map(|i| values.value(int32_indices.value(i) as usize)))
            .collect();
        assert_eq!(i32_builder.build().iter().collect::<Vec<_>>(), expected_i32);

        let mut u64_builder = BooleanBufferBuilder::new(16);
        u64_builder.append(true);
        // SAFETY: all indices are non-null and `< values.len()`.
        unsafe { append_taken_bits(&mut u64_builder, &values, &uint64_indices) };
        let expected_u64: Vec<bool> = std::iter::once(true)
            .chain(
                (0..uint64_indices.len()).map(|i| values.value(uint64_indices.value(i) as usize)),
            )
            .collect();
        assert_eq!(u64_builder.build().iter().collect::<Vec<_>>(), expected_u64);
    }

    #[test]
    fn test_append_taken_bits_clears_dirty_padding() {
        let values = BooleanBuffer::from(vec![false; 16]);
        let short = UInt32Array::from(vec![0u32, 1, 2]);
        let exact_byte = UInt32Array::from(vec![0u32; 5]);
        let multi_byte = UInt32Array::from(vec![0u32; 11]);

        for (case, indices, expected_bytes) in [
            ("short", &short, &[0b0000_0101][..]),
            ("exact_byte", &exact_byte, &[0b0000_0101][..]),
            ("multi_byte", &multi_byte, &[0b0000_0101, 0b0000_0000][..]),
        ] {
            let mut builder = BooleanBufferBuilder::new(16);
            builder.append(true);
            builder.append(false);
            builder.append(true);
            // Corrupt unused padding bits in the trailing byte.
            *builder.as_slice_mut().last_mut().unwrap() |= 0b1111_1000;

            // SAFETY: all indices are non-null and `< values.len()`.
            unsafe { append_taken_bits(&mut builder, &values, indices) };
            assert_eq!(
                builder.as_slice(),
                expected_bytes,
                "dirty padding bits were not cleared in {case}"
            );
            let actual: Vec<bool> = builder.build().iter().collect();
            let mut expected = vec![true, false, true];
            expected.extend(std::iter::repeat_n(false, indices.len()));
            assert_eq!(actual, expected, "dirty padding leaked in {case}");
        }
    }

    #[test]
    fn test_append_taken_bits_to_nulls() {
        let raw: Vec<bool> = (0..160).map(|i| i % 5 != 0).collect();
        let values = BooleanBuffer::from_iter(raw).slice(3, 150);
        let lengths = [0usize, 1, 7, 8, 9, 63, 64, 65, 128, 131];

        for prefix_nulls in [false, true] {
            for prefix_len in [0usize, 3, 7, 8] {
                for &append_len in &lengths {
                    let prefix: Vec<bool> = (0..prefix_len)
                        .map(|i| if prefix_nulls { i % 2 == 0 } else { true })
                        .collect();
                    let mut builder = NullBufferBuilder::new(prefix_len + append_len);
                    for &v in &prefix {
                        builder.append(v);
                    }

                    let raw_idx: Vec<u32> = (0..append_len + 2)
                        .map(|i| ((i * 7 + prefix_len) % values.len()) as u32)
                        .collect();
                    let indices = UInt32Array::from(raw_idx).slice(2, append_len);

                    // SAFETY: all indices are non-null and `< values.len()`.
                    unsafe { append_taken_bits_to_nulls(&mut builder, &values, &indices) };

                    let mut expected: Vec<bool> = prefix;
                    expected
                        .extend((0..append_len).map(|i| values.value(indices.value(i) as usize)));
                    let actual = builder.build();
                    let has_false = expected.iter().any(|&v| !v);
                    if has_false {
                        let actual_bits: Vec<bool> = actual.unwrap().iter().collect();
                        assert_eq!(actual_bits, expected);
                    } else {
                        assert!(actual.is_none());
                    }
                }
            }
        }

        // Selecting only valid slots from a buffer that has nulls must preserve lazy validity.
        assert!(values.count_set_bits() < values.len());
        for len in [7usize, 70, 135] {
            let mut builder = NullBufferBuilder::new(len);
            let valid_only = UInt32Array::from(vec![1u32; len]);
            // SAFETY: all indices are non-null and `1 < values.len()`.
            unsafe { append_taken_bits_to_nulls(&mut builder, &values, &valid_only) };
            assert_eq!(builder.allocated_size(), 0);
            assert!(builder.build().is_none());
        }

        // Mid-call materialization: chunk 0 is all valid, chunk 1 introduces nulls, then chunk 2+
        // continues directly on the materialized buffer.
        for prefix_len in [0usize, 3, 7] {
            let mut builder = NullBufferBuilder::new(prefix_len + 200);
            builder.append_n_non_nulls(prefix_len);
            let idx_vec: Vec<u32> = (0..200)
                .map(|i| if i < 70 { 1 } else { (i % values.len()) as u32 })
                .collect();
            let indices = UInt32Array::from(idx_vec);
            // SAFETY: all indices are non-null and `< values.len()`.
            unsafe { append_taken_bits_to_nulls(&mut builder, &values, &indices) };
            let mut expected = vec![true; prefix_len];
            expected.extend((0..200).map(|i| values.value(indices.value(i) as usize)));
            let actual: Vec<bool> = builder.build().unwrap().iter().collect();
            assert_eq!(actual, expected);
        }

        // Remainder-only materialization: first 128 indices are valid, only the 7-element tail
        // introduces a null.
        for prefix_len in [0usize, 3, 7] {
            let mut builder = NullBufferBuilder::new(prefix_len + 135);
            builder.append_n_non_nulls(prefix_len);
            let mut idx_vec = vec![1u32; 135];
            idx_vec[131] = 2; // raw index 5 is divisible by 5 -> false in `values`
            let indices = UInt32Array::from(idx_vec);
            // SAFETY: all indices are non-null and `< values.len()`.
            unsafe { append_taken_bits_to_nulls(&mut builder, &values, &indices) };
            let mut expected = vec![true; prefix_len];
            expected.extend((0..135).map(|i| values.value(indices.value(i) as usize)));
            let actual: Vec<bool> = builder.build().unwrap().iter().collect();
            assert_eq!(actual, expected);
        }

        // Already-materialized empty builder (e.g. after `truncate(0)`) and dirty trailing padding.
        let mut materialized_empty = NullBufferBuilder::new(32);
        materialized_empty.append_null();
        materialized_empty.truncate(0);
        let indices = UInt32Array::from(vec![1u32, 2, 1, 3, 2, 1]);
        // SAFETY: all indices are non-null and `< values.len()`.
        unsafe { append_taken_bits_to_nulls(&mut materialized_empty, &values, &indices) };
        let expected_empty: Vec<bool> = (0..indices.len())
            .map(|i| values.value(indices.value(i) as usize))
            .collect();
        let actual_empty: Vec<bool> = materialized_empty.build().unwrap().iter().collect();
        assert_eq!(actual_empty, expected_empty);

        let short_indices = UInt32Array::from(vec![0u32, 1, 2]);
        let mut dirty_nulls = NullBufferBuilder::new(16);
        dirty_nulls.append_non_null();
        dirty_nulls.append_null();
        dirty_nulls.append_non_null();
        *dirty_nulls.as_slice_mut().unwrap().last_mut().unwrap() |= 0b1111_1000;
        let zero_src = BooleanBuffer::from(vec![false; 16]);
        // SAFETY: all indices are non-null and `< zero_src.len()`.
        unsafe { append_taken_bits_to_nulls(&mut dirty_nulls, &zero_src, &short_indices) };
        assert_eq!(dirty_nulls.as_slice(), Some(&[0b0000_0101][..]));
        assert_eq!(
            dirty_nulls.build().unwrap().iter().collect::<Vec<_>>(),
            vec![true, false, true, false, false, false]
        );

        // Empty values and empty indices should leave existing builder state untouched.
        let empty_values = BooleanBuffer::new_unset(0);
        let empty_indices = UInt32Array::from(Vec::<u32>::new());
        let mut empty_nulls = NullBufferBuilder::new(4);
        empty_nulls.append_non_null();
        // SAFETY: `empty_indices` is empty.
        unsafe { append_taken_bits_to_nulls(&mut empty_nulls, &empty_values, &empty_indices) };
        assert_eq!(empty_nulls.len(), 1);
        assert!(empty_nulls.build().is_none());

        // Generic index types (Int32 and UInt64).
        let int32_indices = Int32Array::from(vec![0, 5, 10, 15, 20, 25]).slice(1, 4);
        let mut i32_nulls = NullBufferBuilder::new(8);
        i32_nulls.append_null();
        // SAFETY: all indices are non-negative, non-null, and `< values.len()`.
        unsafe { append_taken_bits_to_nulls(&mut i32_nulls, &values, &int32_indices) };
        let expected_i32: Vec<bool> = std::iter::once(false)
            .chain((0..int32_indices.len()).map(|i| values.value(int32_indices.value(i) as usize)))
            .collect();
        assert_eq!(
            i32_nulls.build().unwrap().iter().collect::<Vec<_>>(),
            expected_i32
        );
    }

    #[test]
    fn test_take_arrays_unchecked_boolean_and_nulls() {
        let bool_col =
            BooleanArray::from_iter((0..40).map(|i| Some(i % 3 == 0 || i % 5 == 1))).slice(5, 31);
        let int_col =
            Int32Array::from_iter((0..40).map(|i| (i % 4 != 0).then_some(i))).slice(3, 31);
        let columns: Vec<ArrayRef> = vec![Arc::new(bool_col), Arc::new(int_col)];

        for len in [0usize, 1, 7, 8, 9, 15, 16, 17] {
            let raw_idx: Vec<u32> = (0..len + 2).map(|i| ((i * 7 + 3) % 31) as u32).collect();
            let indices = UInt32Array::from(raw_idx).slice(2, len);
            // SAFETY: all indices are non-null and `< 31` (`columns[i].len()`).
            let unchecked = unsafe { take_arrays_unchecked(&columns, &indices).unwrap() };
            for (col, actual) in columns.iter().zip(unchecked.iter()) {
                let expected = take(col.as_ref(), &indices, None).unwrap();
                assert_eq!(actual.as_ref(), expected.as_ref(), "mismatch for len={len}");
            }
        }
    }

    fn _test_take_string<'a, K>()
    where
        K: Array + PartialEq + From<Vec<Option<&'a str>>> + 'static,
    {
        let index = UInt32Array::from(vec![Some(3), None, Some(1), Some(3), Some(4)]);

        let array = K::from(vec![
            Some("one"),
            None,
            Some("three"),
            Some("four"),
            Some("five"),
        ]);
        let actual = take(&array, &index, None).unwrap();
        assert_eq!(actual.len(), index.len());

        let actual = actual.as_any().downcast_ref::<K>().unwrap();

        let expected = K::from(vec![Some("four"), None, None, Some("four"), Some("five")]);

        assert_eq!(actual, &expected);
    }

    #[test]
    fn test_take_string() {
        _test_take_string::<StringArray>()
    }

    #[test]
    fn test_take_large_string() {
        _test_take_string::<LargeStringArray>()
    }

    #[test]
    fn test_take_slice_string() {
        let strings = StringArray::from(vec![Some("hello"), None, Some("world"), None, Some("hi")]);
        let indices = Int32Array::from(vec![Some(0), Some(1), None, Some(0), Some(2)]);
        let indices_slice = indices.slice(1, 4);
        let expected = StringArray::from(vec![None, None, Some("hello"), Some("world")]);
        let result = take(&strings, &indices_slice, None).unwrap();
        assert_eq!(result.as_ref(), &expected);
    }

    /// Take from a *sliced* byte array, i.e. one whose value offsets do not
    /// start at zero. This exercises copying byte data out of an array with a
    /// non-zero base offset for both the no-null fast path and the nullable
    /// path (null indices and selected null values).
    #[test]
    fn test_take_bytes_sliced_values() {
        let values = StringArray::from(vec![
            Some("aaa"),
            Some("bbb"),
            None,
            Some("ccccc"),
            Some("dd"),
            None,
            Some("eeee"),
        ]);
        // Slice so the underlying value offsets no longer start at 0:
        // sliced == [None, "ccccc", "dd", None, "eeee"]
        let sliced = values.slice(2, 5);

        // Fast path: every output slot is valid (no null indices, no null
        // values selected).
        let indices = Int32Array::from(vec![1, 2, 4, 1]);
        let result = take(&sliced, &indices, None).unwrap();
        let expected =
            StringArray::from(vec![Some("ccccc"), Some("dd"), Some("eeee"), Some("ccccc")]);
        assert_eq!(result.as_string::<i32>(), &expected);

        // Nullable path: a null index (position 1) and selected null values
        // (sliced indices 0 and 3 are null).
        let indices = Int32Array::from(vec![Some(1), None, Some(0), Some(4), Some(3)]);
        let result = take(&sliced, &indices, None).unwrap();
        let expected = StringArray::from(vec![Some("ccccc"), None, None, Some("eeee"), None]);
        assert_eq!(result.as_string::<i32>(), &expected);
    }

    fn _test_byte_view<T>()
    where
        T: ByteViewType,
        str: AsRef<T::Native>,
        T::Native: PartialEq,
    {
        let index = UInt32Array::from(vec![Some(3), None, Some(1), Some(3), Some(4), Some(2)]);
        let array = {
            // ["hello", "world", null, "large payload over 12 bytes", "lulu"]
            let mut builder = GenericByteViewBuilder::<T>::new();
            builder.append_value("hello");
            builder.append_value("world");
            builder.append_null();
            builder.append_value("large payload over 12 bytes");
            builder.append_value("lulu");
            builder.finish()
        };

        let actual = take(&array, &index, None).unwrap();

        assert_eq!(actual.len(), index.len());
        let actual_buffers = actual.as_byte_view::<T>().data_buffers();
        let input_buffers = array.data_buffers();
        assert!(Arc::ptr_eq(actual_buffers, input_buffers));

        let expected = {
            // ["large payload over 12 bytes", null, "world", "large payload over 12 bytes", "lulu", null]
            let mut builder = GenericByteViewBuilder::<T>::new();
            builder.append_value("large payload over 12 bytes");
            builder.append_null();
            builder.append_value("world");
            builder.append_value("large payload over 12 bytes");
            builder.append_value("lulu");
            builder.append_null();
            builder.finish()
        };

        assert_eq!(actual.as_ref(), &expected);
    }

    #[test]
    fn test_take_string_view() {
        _test_byte_view::<StringViewType>()
    }

    #[test]
    fn test_take_binary_view() {
        _test_byte_view::<BinaryViewType>()
    }

    macro_rules! test_take_list {
        ($offset_type:ty, $list_data_type:ident, $list_array_type:ident) => {{
            // Construct a value array, [[0,0,0], [-1,-2,-1], [], [2,3]]
            let values = Arc::new(Int32Array::from(vec![0, 0, 0, -1, -2, -1, 2, 3]));
            let value_offsets =
                OffsetBuffer::<$offset_type>::new(ScalarBuffer::from(vec![0, 3, 6, 6, 8]));
            let field = Arc::new(Field::new_list_field(DataType::Int32, false));
            let list_array = $list_array_type::new(Arc::clone(&field), value_offsets, values, None);

            // index returns: [[2,3], null, [-1,-2,-1], [], [0,0,0]]
            let index = UInt32Array::from(vec![Some(3), None, Some(1), Some(2), Some(0)]);

            let a = take(&list_array, &index, None).unwrap();
            let a: &$list_array_type = a.as_any().downcast_ref::<$list_array_type>().unwrap();

            // construct a value array with expected results:
            // [[2,3], null, [-1,-2,-1], [], [0,0,0]]
            let expected_values = Arc::new(Int32Array::from(vec![
                Some(2),
                Some(3),
                Some(-1),
                Some(-2),
                Some(-1),
                Some(0),
                Some(0),
                Some(0),
            ]));
            let expected_offsets =
                OffsetBuffer::<$offset_type>::new(ScalarBuffer::from(vec![0, 2, 2, 5, 5, 8]));
            let expected_list_array = $list_array_type::new(
                field,
                expected_offsets,
                expected_values,
                // null buffer remains the same as only the indices have nulls
                index.nulls().cloned(),
            );

            assert_eq!(a, &expected_list_array);
        }};
    }

    macro_rules! test_take_list_with_value_nulls {
        ($offset_type:ty, $list_data_type:ident, $list_array_type:ident) => {{
            // Construct a value array, [[0,null,0], [-1,-2,3], [null], [5,null]]
            let values = Arc::new(Int32Array::from(vec![
                Some(0),
                None,
                Some(0),
                Some(-1),
                Some(-2),
                Some(3),
                None,
                Some(5),
                None,
            ]));
            let value_offsets =
                OffsetBuffer::<$offset_type>::new(ScalarBuffer::from(vec![0, 3, 6, 7, 9]));
            let field = Arc::new(Field::new_list_field(DataType::Int32, true));
            let list_array = $list_array_type::new(Arc::clone(&field), value_offsets, values, None);

            // index returns: [[null], null, [-1,-2,3], [2,null], [0,null,0]]
            let index = UInt32Array::from(vec![Some(2), None, Some(1), Some(3), Some(0)]);

            let a = take(&list_array, &index, None).unwrap();
            let a: &$list_array_type = a.as_any().downcast_ref::<$list_array_type>().unwrap();

            // construct a value array with expected results:
            // [[null], null, [-1,-2,3], [5,null], [0,null,0]]
            let expected_values = Arc::new(Int32Array::from(vec![
                None,
                Some(-1),
                Some(-2),
                Some(3),
                Some(5),
                None,
                Some(0),
                None,
                Some(0),
            ]));
            let expected_offsets =
                OffsetBuffer::<$offset_type>::new(ScalarBuffer::from(vec![0, 1, 1, 4, 6, 9]));
            let expected_list_array = $list_array_type::new(
                field,
                expected_offsets,
                expected_values,
                // null buffer remains the same as only the indices have nulls
                index.nulls().cloned(),
            );

            assert_eq!(a, &expected_list_array);
        }};
    }

    macro_rules! test_take_list_with_nulls {
        ($offset_type:ty, $list_data_type:ident, $list_array_type:ident) => {{
            // Construct a value array, [[0,null,0], [-1,-2,3], null, [5,null]]
            let values = Arc::new(Int32Array::from(vec![
                Some(0),
                None,
                Some(0),
                Some(-1),
                Some(-2),
                Some(3),
                Some(5),
                None,
            ]));
            let value_offsets =
                OffsetBuffer::<$offset_type>::new(ScalarBuffer::from(vec![0, 3, 6, 6, 8]));
            let field = Arc::new(Field::new_list_field(DataType::Int32, true));
            // the entry at index 2 is null
            let list_nulls = NullBuffer::from(vec![true, true, false, true]);
            let list_array =
                $list_array_type::new(Arc::clone(&field), value_offsets, values, Some(list_nulls));

            // index returns: [null, null, [-1,-2,3], [5,null], [0,null,0]]
            let index = UInt32Array::from(vec![Some(2), None, Some(1), Some(3), Some(0)]);

            let a = take(&list_array, &index, None).unwrap();
            let a: &$list_array_type = a.as_any().downcast_ref::<$list_array_type>().unwrap();

            // construct a value array with expected results:
            // [null, null, [-1,-2,3], [5,null], [0,null,0]]
            let expected_values = Arc::new(Int32Array::from(vec![
                Some(-1),
                Some(-2),
                Some(3),
                Some(5),
                None,
                Some(0),
                None,
                Some(0),
            ]));
            let expected_offsets =
                OffsetBuffer::<$offset_type>::new(ScalarBuffer::from(vec![0, 0, 0, 3, 5, 8]));
            // null buffer must be recalculated as both values and indices have nulls
            let expected_nulls = NullBuffer::from(vec![false, false, true, true, true]);
            let expected_list_array = $list_array_type::new(
                field,
                expected_offsets,
                expected_values,
                Some(expected_nulls),
            );

            assert_eq!(a, &expected_list_array);
        }};
    }

    fn test_take_list_view_generic<OffsetType: OffsetSizeTrait, ValuesType: ArrowPrimitiveType, F>(
        values: Vec<Option<Vec<Option<ValuesType::Native>>>>,
        take_indices: Vec<Option<usize>>,
        expected: Vec<Option<Vec<Option<ValuesType::Native>>>>,
        mapper: F,
    ) where
        F: Fn(GenericListViewArray<OffsetType>) -> GenericListViewArray<OffsetType>,
    {
        let mut list_view_array =
            GenericListViewBuilder::<OffsetType, _>::new(PrimitiveBuilder::<ValuesType>::new());

        for value in values {
            list_view_array.append_option(value);
        }
        let list_view_array = list_view_array.finish();
        let list_view_array = mapper(list_view_array);

        let mut indices = UInt64Builder::new();
        for idx in take_indices {
            indices.append_option(idx.map(|i| i.to_u64().unwrap()));
        }
        let indices = indices.finish();

        let taken = take(&list_view_array, &indices, None)
            .unwrap()
            .as_list_view()
            .clone();

        let mut expected_array =
            GenericListViewBuilder::<OffsetType, _>::new(PrimitiveBuilder::<ValuesType>::new());
        for value in expected {
            expected_array.append_option(value);
        }
        let expected_array = expected_array.finish();

        assert_eq!(taken, expected_array);
    }

    macro_rules! list_view_test_case {
        (values: $values:expr, indices: $indices:expr, expected: $expected: expr) => {{
            test_take_list_view_generic::<i32, Int8Type, _>($values, $indices, $expected, |x| x);
            test_take_list_view_generic::<i64, Int8Type, _>($values, $indices, $expected, |x| x);
        }};
        (values: $values:expr, transform: $fn:expr, indices: $indices:expr, expected: $expected: expr) => {{
            test_take_list_view_generic::<i32, Int8Type, _>($values, $indices, $expected, $fn);
            test_take_list_view_generic::<i64, Int8Type, _>($values, $indices, $expected, $fn);
        }};
    }

    fn do_take_fixed_size_list_test<T>(
        length: <Int32Type as ArrowPrimitiveType>::Native,
        input_data: Vec<Option<Vec<Option<T::Native>>>>,
        indices: Vec<<UInt32Type as ArrowPrimitiveType>::Native>,
        expected_data: Vec<Option<Vec<Option<T::Native>>>>,
    ) where
        T: ArrowPrimitiveType,
        PrimitiveArray<T>: From<Vec<Option<T::Native>>>,
    {
        let indices = UInt32Array::from(indices);

        let input_array = FixedSizeListArray::from_iter_primitive::<T, _, _>(input_data, length);

        let output =
            take_fixed_size_list::<_, true>(&input_array, &indices, length as u32).unwrap();

        let expected = FixedSizeListArray::from_iter_primitive::<T, _, _>(expected_data, length);

        assert_eq!(&output, &expected)
    }

    #[test]
    // Fast path (primitive child, no child nulls) with null indices — verifies offset backfill for null slots.
    fn test_take_list_primitive_child_null_indices() {
        // Row sizes deliberately vary (1, 3, 2) so the test exercises
        // non-uniform offset arithmetic, not just uniform stride.
        let list = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1)]),
            Some(vec![Some(2), Some(3), Some(4)]),
            Some(vec![Some(5), Some(6)]),
        ]);
        let indices = Int32Array::from(vec![Some(2), None, Some(0), Some(1)]);
        let result = take(&list, &indices, None).unwrap();
        let result = result.as_any().downcast_ref::<ListArray>().unwrap();

        let expected = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(5), Some(6)]),
            None,
            Some(vec![Some(1)]),
            Some(vec![Some(2), Some(3), Some(4)]),
        ]);
        assert_eq!(result, &expected);
    }

    #[test]
    fn test_take_list() {
        test_take_list!(i32, List, ListArray);
    }

    #[test]
    fn test_take_list_dictionary_with_more_values_than_keys_can_index() {
        let values: ArrayRef = Arc::new(Int32Array::from_iter_values(0..129));
        let list = |keys: Vec<i8>| {
            let dictionary = DictionaryArray::new(Int8Array::from(keys), Arc::clone(&values));
            let field = Arc::new(Field::new_list_field(dictionary.data_type().clone(), true));
            ListArray::new(
                field,
                OffsetBuffer::from_lengths([2, 2]),
                Arc::new(dictionary),
                None,
            )
        };
        let taken = take(
            &list(vec![0, 1, 2, 127]),
            &UInt32Array::from(vec![1, 0]),
            None,
        )
        .unwrap();
        assert_eq!(taken.as_ref(), &list(vec![2, 127, 0, 1]) as &dyn Array);
    }

    #[test]
    fn test_take_large_list() {
        test_take_list!(i64, LargeList, LargeListArray);
    }

    #[test]
    fn test_take_list_with_value_nulls() {
        test_take_list_with_value_nulls!(i32, List, ListArray);
    }

    #[test]
    fn test_take_large_list_with_value_nulls() {
        test_take_list_with_value_nulls!(i64, LargeList, LargeListArray);
    }

    #[test]
    fn test_test_take_list_with_nulls() {
        test_take_list_with_nulls!(i32, List, ListArray);
    }

    #[test]
    fn test_test_take_large_list_with_nulls() {
        test_take_list_with_nulls!(i64, LargeList, LargeListArray);
    }

    #[test]
    fn test_test_take_list_view_reversed() {
        // Take reversed indices
        list_view_test_case! {
            values: vec![
                Some(vec![Some(1), None, Some(3)]),
                None,
                Some(vec![Some(7), Some(8), None]),
            ],
            indices: vec![Some(2), Some(1), Some(0)],
            expected: vec![
                Some(vec![Some(7), Some(8), None]),
                None,
                Some(vec![Some(1), None, Some(3)]),
            ]
        }
    }

    #[test]
    fn test_take_list_view_null_indices() {
        // Take with null indices
        list_view_test_case! {
            values: vec![
                Some(vec![Some(1), None, Some(3)]),
                None,
                Some(vec![Some(7), Some(8), None]),
            ],
            indices: vec![None, Some(0), None],
            expected: vec![None, Some(vec![Some(1), None, Some(3)]), None]
        }
    }

    #[test]
    fn test_take_list_view_null_values() {
        // Take at null values
        list_view_test_case! {
            values: vec![
                Some(vec![Some(1), None, Some(3)]),
                None,
                Some(vec![Some(7), Some(8), None]),
            ],
            indices: vec![Some(1), Some(1), Some(1), None, None],
            expected: vec![None; 5]
        }
    }

    #[test]
    fn test_take_list_view_sliced() {
        // Take null indices/values, with slicing.
        list_view_test_case! {
            values: vec![
                Some(vec![Some(1)]),
                None,
                None,
                Some(vec![Some(2), Some(3)]),
                Some(vec![Some(4), Some(5)]),
                None,
            ],
            transform: |l| l.slice(2, 4),
            indices: vec![Some(0), Some(3), None, Some(1), Some(2)],
            expected: vec![
                None, None, None, Some(vec![Some(2), Some(3)]), Some(vec![Some(4), Some(5)])
            ]
        }
    }

    #[test]
    fn test_take_fixed_size_list() {
        do_take_fixed_size_list_test::<Int32Type>(
            3,
            vec![
                Some(vec![None, Some(1), Some(2)]),
                Some(vec![Some(3), Some(4), None]),
                Some(vec![Some(6), Some(7), Some(8)]),
            ],
            vec![2, 1, 0],
            vec![
                Some(vec![Some(6), Some(7), Some(8)]),
                Some(vec![Some(3), Some(4), None]),
                Some(vec![None, Some(1), Some(2)]),
            ],
        );

        do_take_fixed_size_list_test::<UInt8Type>(
            1,
            vec![
                Some(vec![Some(1)]),
                Some(vec![Some(2)]),
                Some(vec![Some(3)]),
                Some(vec![Some(4)]),
                Some(vec![Some(5)]),
                Some(vec![Some(6)]),
                Some(vec![Some(7)]),
                Some(vec![Some(8)]),
            ],
            vec![2, 7, 0],
            vec![
                Some(vec![Some(3)]),
                Some(vec![Some(8)]),
                Some(vec![Some(1)]),
            ],
        );

        do_take_fixed_size_list_test::<UInt64Type>(
            3,
            vec![
                Some(vec![Some(10), Some(11), Some(12)]),
                Some(vec![Some(13), Some(14), Some(15)]),
                None,
                Some(vec![Some(16), Some(17), Some(18)]),
            ],
            vec![3, 2, 1, 2, 0],
            vec![
                Some(vec![Some(16), Some(17), Some(18)]),
                None,
                Some(vec![Some(13), Some(14), Some(15)]),
                None,
                Some(vec![Some(10), Some(11), Some(12)]),
            ],
        );
    }

    #[test]
    fn test_take_fixed_size_binary_with_nulls_indices() {
        let fsb = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [
                Some(vec![0x01, 0x01, 0x01, 0x01]),
                Some(vec![0x02, 0x02, 0x02, 0x02]),
                Some(vec![0x03, 0x03, 0x03, 0x03]),
                Some(vec![0x04, 0x04, 0x04, 0x04]),
            ]
            .into_iter(),
            4,
        )
        .unwrap();

        // The two middle indices are null -> Should be null in the output.
        let indices = UInt32Array::from(vec![Some(0), None, None, Some(3)]);

        let result = take_fixed_size_binary::<_, true>(&fsb, &indices, 4).unwrap();
        assert_eq!(result.len(), 4);
        assert_eq!(result.null_count(), 2);
        assert_eq!(
            result.nulls().unwrap().iter().collect::<Vec<_>>(),
            vec![true, false, false, true]
        );
    }

    /// The [`take_fixed_size_binary`] kernel contains optimizations that provide a faster
    /// implementation for commonly-used value lengths. This test uses a value length that is not
    /// optimized to test both code paths.
    #[test]
    fn test_take_fixed_size_binary_with_nulls_indices_not_optimized_length() {
        let fsb = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [
                Some(vec![0x01, 0x01, 0x01, 0x01, 0x01]),
                Some(vec![0x02, 0x02, 0x02, 0x02, 0x01]),
                Some(vec![0x03, 0x03, 0x03, 0x03, 0x01]),
                Some(vec![0x04, 0x04, 0x04, 0x04, 0x01]),
            ]
            .into_iter(),
            5,
        )
        .unwrap();

        // The two middle indices are null -> Should be null in the output.
        let indices = UInt32Array::from(vec![Some(0), None, None, Some(3)]);

        let result = take_fixed_size_binary::<_, true>(&fsb, &indices, 5).unwrap();
        assert_eq!(result.len(), 4);
        assert_eq!(result.null_count(), 2);
        assert_eq!(
            result.nulls().unwrap().iter().collect::<Vec<_>>(),
            vec![true, false, false, true]
        );
    }

    #[test]
    fn test_take_fixed_size_widths() {
        // Widths up to 40 reach each copy of `copy_row` and the `copy_from_slice` fallback.
        // The null indices hold values out of bounds, which must not be read.
        let null_indices = UInt32Array::new(
            vec![6, u32::MAX, 0, 3, 100, 6].into(),
            Some(NullBuffer::from(vec![true, false, true, true, false, true])),
        );
        let valid_indices = UInt32Array::from(vec![6, 2, 0, 3, 5, 6]);
        let rows = 7;
        for width in 0..=40 {
            let bytes: Vec<u8> = (0..rows * width).map(|i| i as u8).collect();
            let fsb = FixedSizeBinaryArray::try_new_with_len(
                width as i32,
                bytes.clone().into(),
                None,
                rows,
            )
            .unwrap();
            let field = Arc::new(Field::new_list_field(DataType::UInt8, false));
            let child = Arc::new(UInt8Array::from(bytes));
            let fsl =
                FixedSizeListArray::try_new_with_length(field, width as i32, child, None, rows)
                    .unwrap();
            for indices in [&null_indices, &valid_indices] {
                let taken_fsb = take(&fsb, indices, None).unwrap();
                let taken_fsb = taken_fsb.as_fixed_size_binary();
                let taken_fsl = take(&fsl, indices, None).unwrap();
                let taken_fsl = taken_fsl.as_fixed_size_list();
                for (i, index) in indices.iter().enumerate() {
                    match index {
                        Some(index) => {
                            let index = index as usize;
                            assert_eq!(taken_fsb.value(i), fsb.value(index), "width {width}");
                            assert_eq!(
                                taken_fsl.value(i).to_data(),
                                fsl.value(index).to_data(),
                                "width {width}"
                            );
                        }
                        None => {
                            assert!(taken_fsb.is_null(i), "width {width}");
                            assert!(taken_fsl.is_null(i), "width {width}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    #[should_panic(expected = "index out of bounds: the len is 4 but the index is 1000")]
    fn test_take_list_out_of_bounds() {
        // Construct a value array, [[0,0,0], [-1,-2,-1], [2,3]]
        let values = Arc::new(Int32Array::from(vec![0, 0, 0, -1, -2, -1, 2, 3]));
        // Construct offsets
        let value_offsets = OffsetBuffer::<i32>::new(ScalarBuffer::from(vec![0, 3, 6, 8]));
        // Construct a list array from the above two
        let field = Arc::new(Field::new_list_field(DataType::Int32, false));
        let list_array = ListArray::new(field, value_offsets, values, None);

        let index = UInt32Array::from(vec![1000]);

        // A panic is expected here since we have not supplied the check_bounds
        // option.
        take(&list_array, &index, None).unwrap();
    }

    #[test]
    fn test_take_map() {
        let values = Int32Array::from(vec![1, 2, 3, 4]);
        let array =
            MapArray::new_from_strings(vec!["a", "b", "c", "a"].into_iter(), &values, &[0, 3, 4])
                .unwrap();

        let index = UInt32Array::from(vec![0]);

        let result = take(&array, &index, None).unwrap();
        let expected: ArrayRef = Arc::new(
            MapArray::new_from_strings(
                vec!["a", "b", "c"].into_iter(),
                &values.slice(0, 3),
                &[0, 3],
            )
            .unwrap(),
        );
        assert_eq!(&expected, &result);
    }

    #[test]
    fn test_take_struct() {
        let array = create_test_struct(vec![
            Some((Some(true), Some(42))),
            Some((Some(false), Some(28))),
            Some((Some(false), Some(19))),
            Some((Some(true), Some(31))),
            None,
        ]);

        let index = UInt32Array::from(vec![0, 3, 1, 0, 2, 4]);
        let actual = take(&array, &index, None).unwrap();
        let actual: &StructArray = actual.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(index.len(), actual.len());
        assert_eq!(1, actual.null_count());

        let expected = create_test_struct(vec![
            Some((Some(true), Some(42))),
            Some((Some(true), Some(31))),
            Some((Some(false), Some(28))),
            Some((Some(true), Some(42))),
            Some((Some(false), Some(19))),
            None,
        ]);

        assert_eq!(&expected, actual);

        let nulls = NullBuffer::from(&[false, true, false, true, false, true]);
        let empty_struct_arr = StructArray::new_empty_fields(6, Some(nulls));
        let index = UInt32Array::from(vec![0, 2, 1, 4]);
        let actual = take(&empty_struct_arr, &index, None).unwrap();

        let expected_nulls = NullBuffer::from(&[false, false, true, false]);
        let expected_struct_arr = StructArray::new_empty_fields(4, Some(expected_nulls));
        assert_eq!(&expected_struct_arr, actual.as_struct());
    }

    #[test]
    fn test_take_struct_with_null_indices() {
        let array = create_test_struct(vec![
            Some((Some(true), Some(42))),
            Some((Some(false), Some(28))),
            Some((Some(false), Some(19))),
            Some((Some(true), Some(31))),
            None,
        ]);

        let index = UInt32Array::from(vec![None, Some(3), Some(1), None, Some(0), Some(4)]);
        let actual = take(&array, &index, None).unwrap();
        let actual: &StructArray = actual.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(index.len(), actual.len());
        assert_eq!(3, actual.null_count()); // 2 because of indices, 1 because of struct array

        let expected = create_test_struct(vec![
            None,
            Some((Some(true), Some(31))),
            Some((Some(false), Some(28))),
            None,
            Some((Some(true), Some(42))),
            None,
        ]);

        assert_eq!(&expected, actual);
    }

    #[test]
    fn test_take_out_of_bounds() {
        let index = UInt32Array::from(vec![Some(3), None, Some(1), Some(3), Some(6)]);
        let take_opt = TakeOptions { check_bounds: true };

        // int64
        let result = test_take_primitive_arrays::<Int64Type>(
            vec![Some(0), None, Some(2), Some(3), None],
            &index,
            Some(take_opt),
            vec![None],
        );
        assert!(result.is_err());
    }

    #[test]
    #[should_panic(expected = "Out-of-bounds index 10")]
    fn test_take_null_indices_out_of_bounds_panic() {
        let values = Int32Array::from(vec![1, 2, 3]);
        let indices = UInt32Array::from(vec![Some(0), None, Some(10)]);
        take(&values, &indices, None).unwrap();
    }

    #[test]
    #[should_panic(expected = "Out-of-bounds index 10")]
    fn test_take_fixed_size_null_indices_out_of_bounds_panic() {
        let values =
            FixedSizeBinaryArray::try_from_iter([[0u8; 16], [1u8; 16]].into_iter()).unwrap();
        let indices = UInt32Array::from(vec![Some(0), None, Some(10)]);
        take(&values, &indices, None).unwrap();
    }

    #[test]
    #[should_panic(expected = "index out of bounds: the len is 4 but the index is 1000")]
    fn test_take_out_of_bounds_panic() {
        let index = UInt32Array::from(vec![Some(1000)]);

        test_take_primitive_arrays::<Int64Type>(
            vec![Some(0), Some(1), Some(2), Some(3)],
            &index,
            None,
            vec![None],
        )
        .unwrap();
    }

    #[test]
    fn test_null_array_smaller_than_indices() {
        let values = NullArray::new(2);
        let indices = UInt32Array::from(vec![Some(0), None, Some(15)]);

        let result = take(&values, &indices, None).unwrap();
        let expected: ArrayRef = Arc::new(NullArray::new(3));
        assert_eq!(&result, &expected);
    }

    #[test]
    fn test_null_array_larger_than_indices() {
        let values = NullArray::new(5);
        let indices = UInt32Array::from(vec![Some(0), None, Some(15)]);

        let result = take(&values, &indices, None).unwrap();
        let expected: ArrayRef = Arc::new(NullArray::new(3));
        assert_eq!(&result, &expected);
    }

    #[test]
    fn test_null_array_indices_out_of_bounds() {
        let values = NullArray::new(5);
        let indices = UInt32Array::from(vec![Some(0), None, Some(15)]);

        let result = take(&values, &indices, Some(TakeOptions { check_bounds: true }));
        assert_eq!(
            result.unwrap_err().to_string(),
            "Compute error: Array index out of bounds, cannot get item at index 15 from 5 entries"
        );
    }

    #[test]
    fn test_take_dict() {
        let mut dict_builder = StringDictionaryBuilder::<Int16Type>::new();

        dict_builder.append("foo").unwrap();
        dict_builder.append("bar").unwrap();
        dict_builder.append("").unwrap();
        dict_builder.append_null();
        dict_builder.append("foo").unwrap();
        dict_builder.append("bar").unwrap();
        dict_builder.append("bar").unwrap();
        dict_builder.append("foo").unwrap();

        let array = dict_builder.finish();
        let dict_values = array.values().clone();
        let dict_values = dict_values.as_any().downcast_ref::<StringArray>().unwrap();

        let indices = UInt32Array::from(vec![
            Some(0), // first "foo"
            Some(7), // last "foo"
            None,    // null index should return null
            Some(5), // second "bar"
            Some(6), // another "bar"
            Some(2), // empty string
            Some(3), // input is null at this index
        ]);

        let result = take(&array, &indices, None).unwrap();
        let result = result
            .as_any()
            .downcast_ref::<DictionaryArray<Int16Type>>()
            .unwrap();

        let result_values: StringArray = result.values().to_data().into();

        // dictionary values should stay the same
        let expected_values = StringArray::from(vec!["foo", "bar", ""]);
        assert_eq!(&expected_values, dict_values);
        assert_eq!(&expected_values, &result_values);

        let expected_keys = Int16Array::from(vec![
            Some(0),
            Some(0),
            None,
            Some(1),
            Some(1),
            Some(2),
            None,
        ]);
        assert_eq!(result.keys(), &expected_keys);
    }

    fn build_generic_list<S, T>(data: Vec<Option<Vec<T::Native>>>) -> GenericListArray<S>
    where
        S: OffsetSizeTrait + 'static,
        T: ArrowPrimitiveType,
        PrimitiveArray<T>: From<Vec<Option<T::Native>>>,
    {
        GenericListArray::from_iter_primitive::<T, _, _>(
            data.iter()
                .map(|x| x.as_ref().map(|x| x.iter().map(|x| Some(*x)))),
        )
    }

    fn test_take_sliced_list_generic<S: OffsetSizeTrait + 'static>() {
        let list = build_generic_list::<S, Int32Type>(vec![
            Some(vec![0, 1]),
            Some(vec![2, 3, 4]),
            None,
            Some(vec![]),
            Some(vec![5, 6]),
            Some(vec![7]),
        ]);
        let sliced = list.slice(1, 4);
        let indices = UInt32Array::from(vec![Some(3), Some(0), None, Some(2), Some(1)]);

        let taken = take(&sliced, &indices, None).unwrap();
        let taken = taken.as_list::<S>();

        let expected = build_generic_list::<S, Int32Type>(vec![
            Some(vec![5, 6]),
            Some(vec![2, 3, 4]),
            None,
            Some(vec![]),
            None,
        ]);

        assert_eq!(taken, &expected);
    }

    fn test_take_sliced_list_with_value_nulls_generic<S: OffsetSizeTrait + 'static>() {
        let list = GenericListArray::<S>::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(10)]),
            Some(vec![None, Some(1)]),
            None,
            Some(vec![Some(2), None]),
            Some(vec![]),
            Some(vec![Some(3)]),
        ]);
        let sliced = list.slice(1, 4);
        let indices = UInt32Array::from(vec![Some(2), Some(0), None, Some(3), Some(1)]);

        let taken = take(&sliced, &indices, None).unwrap();
        let taken = taken.as_list::<S>();

        let expected = GenericListArray::<S>::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(2), None]),
            Some(vec![None, Some(1)]),
            None,
            Some(vec![]),
            None,
        ]);

        assert_eq!(taken, &expected);
    }

    #[test]
    fn test_take_sliced_list() {
        test_take_sliced_list_generic::<i32>();
    }

    #[test]
    fn test_take_sliced_large_list() {
        test_take_sliced_list_generic::<i64>();
    }

    #[test]
    fn test_take_sliced_list_with_value_nulls() {
        test_take_sliced_list_with_value_nulls_generic::<i32>();
    }

    #[test]
    fn test_take_sliced_large_list_with_value_nulls() {
        test_take_sliced_list_with_value_nulls_generic::<i64>();
    }

    #[test]
    fn test_take_sliced_list_memory_size() {
        // Takes the same rows from a two-row slice of a large array and from an unsliced
        // copy of those two rows. The results should be equal and use the same memory.
        fn check(parent: ArrayRef, unsliced: ArrayRef) {
            let sliced = parent.slice(500, 2);
            let indices = UInt32Array::from_iter_values((0..100).map(|i| i % 2));
            let actual = take(&sliced, &indices, None).unwrap();
            let expected = take(&unsliced, &indices, None).unwrap();
            assert_eq!(&actual, &expected);
            assert_eq!(
                actual.get_array_memory_size(),
                expected.get_array_memory_size()
            );
        }

        // Lists of 10 values per row
        let list = |rows: usize, values: ArrayRef| -> ArrayRef {
            let field = Arc::new(Field::new_list_field(values.data_type().clone(), false));
            let offsets = OffsetBuffer::from_repeated_length(10, rows);
            Arc::new(ListArray::new(field, offsets, values, None))
        };
        check(
            list(1000, Arc::new(Int64Array::from(vec![1; 10_000]))),
            list(2, Arc::new(Int64Array::from(vec![1; 20]))),
        );
        check(
            list(1000, Arc::new(StringArray::from(vec!["a"; 10_000]))),
            list(2, Arc::new(StringArray::from(vec!["a"; 20]))),
        );
    }

    #[test]
    fn test_take_runs() {
        let logical_array: Vec<i32> = vec![1_i32, 1, 2, 2, 1, 1, 1, 2, 2, 1, 1, 2, 2];

        let mut builder = PrimitiveRunBuilder::<Int32Type, Int32Type>::new();
        builder.extend(logical_array.into_iter().map(Some));
        let run_array = builder.finish();

        let take_indices: PrimitiveArray<Int32Type> =
            vec![7, 2, 3, 7, 11, 4, 6].into_iter().collect();

        let take_out = take_run(&run_array, &take_indices).unwrap();

        assert_eq!(take_out.len(), 7);
        // adjacent identical values are merged: [2,2,2,2,2,1,1] -> 2 runs
        assert_eq!(
            take_out.run_ends().values().len(),
            2,
            "expected two physical runs"
        );
        assert_eq!(take_out.run_ends().values(), &[5_i32, 7]);

        let take_out_values = take_out.values().as_primitive::<Int32Type>();
        assert_eq!(take_out_values.values(), &[2, 1]);
    }

    #[test]
    fn test_take_runs_null_indices() {
        // A null index must not become logical index 0, and null indices must merge with
        // consecutive runs whose values are already null.
        let mut builder = PrimitiveRunBuilder::<Int32Type, Int32Type>::new();
        builder.extend([Some(10), Some(10), None, None, Some(99)]);
        let run_array = builder.finish();

        let indices = Int32Array::from(vec![Some(0), None, Some(2), Some(3), Some(4)]);
        let taken = take(&run_array, &indices, None).unwrap();
        let run = taken.as_run::<Int32Type>();
        let logical: Vec<Option<i32>> = run.downcast::<Int32Array>().unwrap().into_iter().collect();
        assert_eq!(logical, vec![Some(10), None, None, None, Some(99)]);
        assert_eq!(run.run_ends().values(), &[1_i32, 4, 5]);
    }

    #[test]
    fn test_take_runs_null_indices_non_nullable_values() {
        let run_array = unsafe {
            RunArray::<Int32Type>::new_unchecked(
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    Arc::new(Field::new("values", DataType::Int32, false)),
                ),
                RunEndBuffer::new(vec![1_i32, 2].into(), 0, 2),
                Arc::new(Int32Array::from(vec![10, 20])),
            )
        };
        let indices = Int32Array::from(vec![Some(0), None]);

        let error = take(&run_array, &indices, None).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Compute error: Cannot take null indices from a RunEndEncoded array with a non-nullable values field"
        );
    }

    #[test]
    fn test_take_run_end_index_overflow() {
        // https://github.com/apache/arrow-rs/issues/12601
        // 40_000 indices do not fit in an Int16 run end.
        let ree =
            RunArray::<Int16Type>::try_new(&Int16Array::from(vec![1]), &Int32Array::from(vec![7]))
                .unwrap();
        let indices = Int32Array::from(vec![0; 40_000]);
        let err = take(&ree, &indices, None).unwrap_err();
        assert!(matches!(err, ArrowError::RunEndIndexOverflowError));

        // A struct child reaches the same overflow when an index is null.
        let child = Arc::new(ree) as ArrayRef;
        let strukt = StructArray::from(vec![(
            Arc::new(Field::new("c", child.data_type().clone(), true)),
            child,
        )]);
        let mut with_null = vec![Some(0); 40_000];
        with_null[0] = None;
        let err = take(&strukt, &Int32Array::from(with_null), None).unwrap_err();
        assert!(matches!(err, ArrowError::RunEndIndexOverflowError));
    }

    #[test]
    fn test_take_null_indices_masked_by_parent() {
        // Neither child can store a null, but a struct or fixed-size list masks
        // the rows of null indices with its own validity.
        let ree: ArrayRef = Arc::new(unsafe {
            RunArray::<Int32Type>::new_unchecked(
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    Arc::new(Field::new("values", DataType::Int32, false)),
                ),
                RunEndBuffer::new(vec![1_i32, 2].into(), 0, 2),
                Arc::new(Int32Array::from(vec![10, 20])),
            )
        });
        let union_fields =
            UnionFields::try_new(vec![0], vec![Field::new("a", DataType::Int32, false)]).unwrap();
        let union: ArrayRef = Arc::new(
            UnionArray::try_new(
                union_fields,
                ScalarBuffer::from(vec![0_i8, 0]),
                None,
                vec![Arc::new(Int32Array::from(vec![30, 40]))],
            )
            .unwrap(),
        );
        let parents = |child: &ArrayRef| -> [ArrayRef; 2] {
            let field = Arc::new(Field::new("c", child.data_type().clone(), false));
            [
                Arc::new(StructArray::new(
                    Fields::from(vec![field.clone()]),
                    vec![child.clone()],
                    None,
                )),
                Arc::new(FixedSizeListArray::new(field, 1, child.clone(), None)),
            ]
        };

        let indices = Int32Array::from(vec![Some(1), None]);
        for child in [&ree, &union] {
            for parent in parents(child) {
                let taken = take(&parent, &indices, None).unwrap();
                taken.to_data().validate_full().unwrap();
                assert_eq!(taken.nulls(), Some(&NullBuffer::from(vec![true, false])));
                assert_eq!(&taken.slice(0, 1), &parent.slice(1, 1));
            }
        }

        // A 0-field union has no type id to place in any non-empty slot
        let no_fields = UnionFields::try_new(vec![], Vec::<Field>::new()).unwrap();
        let no_field_union: ArrayRef = Arc::new(
            UnionArray::try_new(no_fields, ScalarBuffer::<i8>::from(vec![]), None, vec![]).unwrap(),
        );
        let union_error = "Compute error: Cannot take null indices from a union with no field that can represent nulls";
        for parent in parents(&no_field_union) {
            let error = take(&parent, &Int32Array::from(vec![None]), None).unwrap_err();
            assert_eq!(error.to_string(), union_error);
        }

        // A RunEndEncoded wrapper around a 0-field union keeps its error instead of panicking
        let ree_no_field_union: ArrayRef = Arc::new(unsafe {
            RunArray::<Int32Type>::new_unchecked(
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    Arc::new(Field::new(
                        "values",
                        no_field_union.data_type().clone(),
                        false,
                    )),
                ),
                RunEndBuffer::new(ScalarBuffer::from(Vec::<i32>::new()), 0, 0),
                no_field_union,
            )
        });
        let ree_error = "Compute error: Cannot take null indices from a RunEndEncoded array with a non-nullable values field";
        for parent in parents(&ree_no_field_union) {
            let error = take(&parent, &Int32Array::from(vec![None]), None).unwrap_err();
            assert_eq!(error.to_string(), ree_error);
        }
    }

    #[test]
    fn test_take_null_indices_masked_by_empty_parent() {
        let ree_type = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Int32, false)),
        );
        let ree_empty: ArrayRef = Arc::new(unsafe {
            RunArray::<Int32Type>::new_unchecked(
                ree_type.clone(),
                RunEndBuffer::new(ScalarBuffer::from(Vec::<i32>::new()), 0, 0),
                Arc::new(Int32Array::from(Vec::<i32>::new())),
            )
        });
        let ree_nonempty: ArrayRef = Arc::new(unsafe {
            RunArray::<Int32Type>::new_unchecked(
                ree_type,
                RunEndBuffer::new(vec![1_i32, 2].into(), 0, 2),
                Arc::new(Int32Array::from(vec![10, 20])),
            )
        });

        let sparse_fields =
            UnionFields::try_new(vec![0], vec![Field::new("a", DataType::Int32, false)]).unwrap();
        let sparse_empty: ArrayRef = Arc::new(
            UnionArray::try_new(
                sparse_fields,
                ScalarBuffer::<i8>::from(vec![]),
                None,
                vec![Arc::new(Int32Array::from(Vec::<i32>::new()))],
            )
            .unwrap(),
        );
        let dense_fields =
            UnionFields::try_new(vec![0], vec![Field::new("a", DataType::Int32, false)]).unwrap();
        let dense_empty: ArrayRef = Arc::new(
            UnionArray::try_new(
                dense_fields,
                ScalarBuffer::<i8>::from(vec![]),
                Some(ScalarBuffer::<i32>::from(vec![])),
                vec![Arc::new(Int32Array::from(Vec::<i32>::new()))],
            )
            .unwrap(),
        );

        let make_parents =
            |child: &ArrayRef, with_null_buf: bool, child_nullable: bool| -> Vec<ArrayRef> {
                let field = Arc::new(Field::new("c", child.data_type().clone(), child_nullable));
                let nulls = with_null_buf.then(|| NullBuffer::new_valid(child.len()));
                vec![
                    Arc::new(StructArray::new(
                        Fields::from(vec![field.clone()]),
                        vec![child.clone()],
                        nulls.clone(),
                    )),
                    Arc::new(FixedSizeListArray::new(field, 1, child.clone(), nulls)),
                ]
            };

        let null_indices = Int32Array::from(vec![None, None]);

        let ree_zero_slice_struct: ArrayRef = Arc::new(
            StructArray::new(
                Fields::from(vec![Field::new(
                    "c",
                    ree_nonempty.data_type().clone(),
                    true,
                )]),
                vec![ree_nonempty.clone()],
                None,
            )
            .slice(1, 0),
        );
        let ree_zero_slice_fsl: ArrayRef = Arc::new(
            FixedSizeListArray::new(
                Arc::new(Field::new("c", ree_nonempty.data_type().clone(), true)),
                1,
                ree_nonempty.clone(),
                None,
            )
            .slice(1, 0),
        );

        for parent in [ree_zero_slice_struct, ree_zero_slice_fsl] {
            let taken = take(&parent, &null_indices, None).unwrap();
            taken.to_data().validate_full().unwrap();
            assert_eq!(taken.len(), 2);
            assert_eq!(taken.null_count(), 2);
        }

        for child in [&ree_empty, &sparse_empty, &dense_empty] {
            for with_null_buf in [false, true] {
                for child_nullable in [false, true] {
                    for parent in make_parents(child, with_null_buf, child_nullable) {
                        for candidate in [&parent, &parent.slice(0, 0)] {
                            let taken = take(candidate.as_ref(), &null_indices, None).unwrap();
                            taken.to_data().validate_full().unwrap();
                            assert_eq!(taken.len(), 2);
                            assert_eq!(taken.null_count(), 2);
                            assert_eq!(taken.nulls(), Some(&NullBuffer::from(vec![false, false])));
                            if let Some(s) = taken.as_struct_opt() {
                                assert_eq!(s.column(0).logical_null_count(), 0);
                            } else {
                                let fsl = taken.as_fixed_size_list();
                                assert_eq!(fsl.values().logical_null_count(), 0);
                            }
                        }
                    }
                }
            }
        }

        // Multi-element and zero-length FixedSizeListArray over empty REE child
        let fsl_len2 = FixedSizeListArray::new(
            Arc::new(Field::new("item", ree_empty.data_type().clone(), false)),
            2,
            ree_empty.clone(),
            None,
        );
        let taken_fsl_len2 = take(&fsl_len2, &Int32Array::from(vec![None]), None).unwrap();
        taken_fsl_len2.to_data().validate_full().unwrap();
        assert_eq!(taken_fsl_len2.len(), 1);
        assert_eq!(taken_fsl_len2.null_count(), 1);
        assert_eq!(taken_fsl_len2.as_fixed_size_list().values().len(), 2);

        let fsl_len0 = FixedSizeListArray::new(
            Arc::new(Field::new("item", ree_empty.data_type().clone(), false)),
            0,
            ree_empty.clone(),
            None,
        );
        let taken_fsl_len0 = take(&fsl_len0, &Int32Array::from(vec![None]), None).unwrap();
        taken_fsl_len0.to_data().validate_full().unwrap();
        assert_eq!(taken_fsl_len0.len(), 1);
        assert_eq!(taken_fsl_len0.null_count(), 1);

        // Nested Struct -> Struct -> empty REE
        let inner_struct: ArrayRef = Arc::new(StructArray::new(
            Fields::from(vec![Field::new("c", ree_empty.data_type().clone(), false)]),
            vec![ree_empty.clone()],
            None,
        ));
        let outer_struct = StructArray::new(
            Fields::from(vec![Field::new(
                "inner",
                inner_struct.data_type().clone(),
                false,
            )]),
            vec![inner_struct],
            None,
        );
        let taken_nested = take(&outer_struct, &Int32Array::from(vec![None]), None).unwrap();
        taken_nested.to_data().validate_full().unwrap();
        assert_eq!(taken_nested.len(), 1);
        assert_eq!(taken_nested.null_count(), 1);

        // Empty REE with non-nullable Dictionary values inside Struct
        let ree_dict_empty: ArrayRef = Arc::new(unsafe {
            RunArray::<Int32Type>::new_unchecked(
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    Arc::new(Field::new(
                        "values",
                        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                        false,
                    )),
                ),
                RunEndBuffer::new(ScalarBuffer::from(Vec::<i32>::new()), 0, 0),
                new_empty_array(&DataType::Dictionary(
                    Box::new(DataType::Int32),
                    Box::new(DataType::Utf8),
                )),
            )
        });
        for parent in make_parents(&ree_dict_empty, false, false) {
            let taken = take(parent.as_ref(), &null_indices, None).unwrap();
            taken.to_data().validate_full().unwrap();
            assert_eq!(taken.len(), 2);
            assert_eq!(taken.null_count(), 2);
        }

        // Empty indices array must stay empty
        let empty_indices = Int32Array::from(Vec::<Option<i32>>::new());
        for parent in make_parents(&ree_empty, false, false) {
            let taken = take(parent.as_ref(), &empty_indices, None).unwrap();
            taken.to_data().validate_full().unwrap();
            assert!(taken.is_empty());
        }

        // Mixed and non-null OOB indices on empty parents must still error with check_bounds
        let opts = Some(TakeOptions { check_bounds: true });
        for child in [&ree_empty, &sparse_empty] {
            for parent in make_parents(child, false, true) {
                for oob in [
                    Int32Array::from(vec![Some(0)]),
                    Int32Array::from(vec![Some(0), None]),
                ] {
                    let err = take(parent.as_ref(), &oob, opts.clone()).unwrap_err();
                    assert!(
                        err.to_string().contains("Array index out of bounds"),
                        "{err}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_take_mixed_oob_indices_empty_parent_not_masked() {
        let ree_type = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Int32, false)),
        );
        let ree_empty: ArrayRef = Arc::new(unsafe {
            RunArray::<Int32Type>::new_unchecked(
                ree_type.clone(),
                RunEndBuffer::new(ScalarBuffer::from(Vec::<i32>::new()), 0, 0),
                Arc::new(Int32Array::from(Vec::<i32>::new())),
            )
        });
        let sparse_fields =
            UnionFields::try_new(vec![0], vec![Field::new("a", DataType::Int32, false)]).unwrap();
        let sparse_empty: ArrayRef = Arc::new(
            UnionArray::try_new(
                sparse_fields,
                ScalarBuffer::<i8>::from(vec![]),
                None,
                vec![Arc::new(Int32Array::from(Vec::<i32>::new()))],
            )
            .unwrap(),
        );
        for child in [ree_empty, sparse_empty] {
            let field = Arc::new(Field::new("c", child.data_type().clone(), true));
            let struct_parent: ArrayRef = Arc::new(StructArray::new(
                Fields::from(vec![field.clone()]),
                vec![child.clone()],
                None,
            ));
            let fsl_parent: ArrayRef = Arc::new(FixedSizeListArray::new(field, 1, child, None));
            for parent in [struct_parent, fsl_parent] {
                let mixed = Int32Array::from(vec![Some(0), None]);
                assert!(take(parent.as_ref(), &mixed, None).is_err());
                let opts = Some(TakeOptions { check_bounds: true });
                let err = take(parent.as_ref(), &mixed, opts).unwrap_err();
                assert!(
                    err.to_string().contains("Array index out of bounds"),
                    "{err}"
                );
            }
        }
    }

    #[test]
    fn test_take_runs_sliced() {
        let logical_array: Vec<i32> = vec![1, 1, 2, 2, 3, 3, 3, 4, 4, 5, 5, 6, 6];

        let mut builder = PrimitiveRunBuilder::<Int32Type, Int32Type>::new();
        builder.extend(logical_array.into_iter().map(Some));
        let run_array = builder.finish();

        let run_array = run_array.slice(4, 6); // [3, 3, 3, 4, 4, 5]

        let take_indices: PrimitiveArray<Int32Type> = vec![0, 5, 5, 1, 4].into_iter().collect();

        let result = take_run(&run_array, &take_indices).unwrap();
        let result = result.downcast::<Int32Array>().unwrap();

        // [3, 5, 5, 3, 4] -> 4 physical runs (no adjacent duplicates to merge)
        assert_eq!(
            result.run_ends().values().len(),
            4,
            "expected four physical runs"
        );
        assert_eq!(result.run_ends().values(), &[1_i32, 3, 4, 5]);

        let expected = vec![3, 5, 5, 3, 4];
        let actual = result.into_iter().flatten().collect::<Vec<_>>();

        assert_eq!(expected, actual);
    }

    #[test]
    fn test_take_value_index_from_fixed_list() {
        let list = FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
            vec![
                Some(vec![Some(1), Some(2), None]),
                Some(vec![Some(4), None, Some(6)]),
                None,
                Some(vec![None, Some(8), Some(9)]),
            ],
            3,
        );

        let indices = UInt32Array::from(vec![2, 1, 0]);
        let indexed = take_value_indices_from_fixed_size_list(&list, &indices, 3).unwrap();

        assert_eq!(indexed, UInt32Array::from(vec![6, 7, 8, 3, 4, 5, 0, 1, 2]));

        let indices = UInt32Array::from(vec![3, 2, 1, 2, 0]);
        let indexed = take_value_indices_from_fixed_size_list(&list, &indices, 3).unwrap();

        assert_eq!(
            indexed,
            UInt32Array::from(vec![9, 10, 11, 6, 7, 8, 3, 4, 5, 6, 7, 8, 0, 1, 2])
        );
    }

    #[test]
    fn test_take_null_indices() {
        // Build indices with values that are out of bounds, but masked by null mask
        let indices = Int32Array::new(
            vec![1, 2, 400, 400].into(),
            Some(NullBuffer::from(vec![true, true, false, false])),
        );
        let values = Int32Array::from(vec![1, 23, 4, 5]);
        let r = take(&values, &indices, None).unwrap();
        let values = r
            .as_primitive::<Int32Type>()
            .into_iter()
            .collect::<Vec<_>>();
        assert_eq!(&values, &[Some(23), Some(4), None, None])
    }

    #[test]
    fn test_take_fixed_size_list_null_indices() {
        let indices = Int32Array::from_iter([Some(0), None]);
        let values = Arc::new(Int32Array::from(vec![0, 1, 2, 3]));
        let arr_field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
        let values = FixedSizeListArray::try_new(arr_field, 2, values, None).unwrap();

        let r = take(&values, &indices, None).unwrap();
        let values = r
            .as_fixed_size_list()
            .values()
            .as_primitive::<Int32Type>()
            .into_iter()
            .collect::<Vec<_>>();
        assert_eq!(values, &[Some(0), Some(1), None, None])
    }

    #[test]
    fn test_take_bytes_null_indices() {
        let indices = Int32Array::new(
            vec![0, 1, 400, 400].into(),
            Some(NullBuffer::from_iter(vec![true, true, false, false])),
        );
        let values = StringArray::from(vec![Some("foo"), None]);
        let r = take(&values, &indices, None).unwrap();
        let values = r.as_string::<i32>().iter().collect::<Vec<_>>();
        assert_eq!(&values, &[Some("foo"), None, None, None])
    }

    #[test]
    fn test_take_union_sparse() {
        let structs = create_test_struct(vec![
            Some((Some(true), Some(42))),
            Some((Some(false), Some(28))),
            Some((Some(false), Some(19))),
            Some((Some(true), Some(31))),
            None,
        ]);
        let strings = StringArray::from(vec![Some("a"), None, Some("c"), None, Some("d")]);
        let type_ids = [1; 5].into_iter().collect::<ScalarBuffer<i8>>();

        let union_fields = [
            (
                0,
                Arc::new(Field::new("f1", structs.data_type().clone(), true)),
            ),
            (
                1,
                Arc::new(Field::new("f2", strings.data_type().clone(), true)),
            ),
        ]
        .into_iter()
        .collect();
        let children = vec![Arc::new(structs) as Arc<dyn Array>, Arc::new(strings)];
        let array = UnionArray::try_new(union_fields, type_ids, None, children).unwrap();

        let indices = vec![0, 3, 1, 0, 2, 4];
        let index = UInt32Array::from(indices.clone());
        let actual = take(&array, &index, None).unwrap();
        let actual = actual.as_any().downcast_ref::<UnionArray>().unwrap();
        let strings = actual.child(1);
        let strings = strings.as_any().downcast_ref::<StringArray>().unwrap();

        let actual = strings.iter().collect::<Vec<_>>();
        let expected = vec![Some("a"), None, None, Some("a"), Some("c"), Some("d")];
        assert_eq!(expected, actual);
    }

    #[test]
    fn test_take_union_dense() {
        let type_ids = vec![0, 1, 1, 0, 0, 1, 0];
        let offsets = vec![0, 0, 1, 1, 2, 2, 3];
        let ints = vec![10, 20, 30, 40];
        let strings = vec![Some("a"), None, Some("c"), Some("d")];

        let indices = vec![0, 3, 1, 0, 2, 4];

        let taken_type_ids = vec![0, 0, 1, 0, 1, 0];
        let taken_offsets = vec![0, 1, 0, 2, 1, 3];
        let taken_ints = vec![10, 20, 10, 30];
        let taken_strings = vec![Some("a"), None];

        let type_ids = <ScalarBuffer<i8>>::from(type_ids);
        let offsets = <ScalarBuffer<i32>>::from(offsets);
        let ints = UInt32Array::from(ints);
        let strings = StringArray::from(strings);

        let union_fields = [
            (
                0,
                Arc::new(Field::new("f1", ints.data_type().clone(), true)),
            ),
            (
                1,
                Arc::new(Field::new("f2", strings.data_type().clone(), true)),
            ),
        ]
        .into_iter()
        .collect();

        let array = UnionArray::try_new(
            union_fields,
            type_ids,
            Some(offsets),
            vec![Arc::new(ints), Arc::new(strings)],
        )
        .unwrap();

        let index = UInt32Array::from(indices);

        let actual = take(&array, &index, None).unwrap();
        let actual = actual.as_any().downcast_ref::<UnionArray>().unwrap();

        assert_eq!(actual.offsets(), Some(&ScalarBuffer::from(taken_offsets)));
        assert_eq!(actual.type_ids(), &ScalarBuffer::from(taken_type_ids));
        assert_eq!(
            UInt32Array::from(actual.child(0).to_data()),
            UInt32Array::from(taken_ints)
        );
        assert_eq!(
            StringArray::from(actual.child(1).to_data()),
            StringArray::from(taken_strings)
        );
    }

    fn union_i32_logical(array: &UnionArray) -> Vec<Option<i32>> {
        (0..array.len())
            .map(|i| {
                let child = array.child(array.type_id(i)).as_primitive::<Int32Type>();
                let offset = array.value_offset(i);
                if child.is_null(offset) {
                    None
                } else {
                    Some(child.value(offset))
                }
            })
            .collect()
    }

    #[test]
    fn test_take_union_dense_null_indices() {
        // Dense [1, 2, 3]; a null index must not become child offset 0. Use a non-zero
        // type id to verify null indices don't use the invalid default type id 0.
        let fields =
            UnionFields::try_new(vec![5], vec![Field::new("i", DataType::Int32, true)]).unwrap();
        let dense = UnionArray::try_new(
            fields.clone(),
            ScalarBuffer::from(vec![5_i8, 5, 5]),
            Some(ScalarBuffer::from(vec![0_i32, 1, 2])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let sparse = UnionArray::try_new(
            fields,
            ScalarBuffer::from(vec![5_i8, 5, 5]),
            None,
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        // Use an out-of-bounds backing value for the null index to exercise `take_native`'s
        // default type id path. A union need not have a child with type id 0.
        let indices = UInt32Array::new(
            ScalarBuffer::from(vec![0_u32, 99, 2]),
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let dense_taken = take(&dense, &indices, None).unwrap();
        let sparse_taken = take(&sparse, &indices, None).unwrap();
        let dense_logical = union_i32_logical(dense_taken.as_any().downcast_ref().unwrap());
        let sparse_logical = union_i32_logical(sparse_taken.as_any().downcast_ref().unwrap());

        assert_eq!(dense_logical, vec![Some(1), None, Some(3)]);
        assert_eq!(dense_logical, sparse_logical);
    }

    #[test]
    fn test_take_dense_union_null_indices_uses_nullable_field() {
        let fields = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("non_nullable", DataType::Int32, false),
                Field::new("nullable", DataType::Int32, true),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            fields,
            ScalarBuffer::from(vec![0_i8]),
            Some(ScalarBuffer::from(vec![0_i32])),
            vec![
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(Int32Array::from(vec![20])),
            ],
        )
        .unwrap();

        let taken = take(&union, &UInt32Array::from(vec![None]), None).unwrap();
        let taken = taken.as_union();
        assert_eq!(taken.type_id(0), 1);
        assert!(taken.child(1).is_null(0));
    }

    #[test]
    fn test_take_sparse_union_null_indices_uses_nullable_field() {
        let fields = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("non_nullable", DataType::Int32, false),
                Field::new("nullable", DataType::Int32, true),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            fields,
            ScalarBuffer::from(vec![0_i8]),
            None,
            vec![
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(Int32Array::from(vec![20])),
            ],
        )
        .unwrap();

        let taken = take(&union, &UInt32Array::from(vec![Some(0), None]), None).unwrap();
        let taken = taken.as_union();
        assert_eq!(taken.type_ids(), &ScalarBuffer::from(vec![0_i8, 1]));
        assert_eq!(taken.logical_null_count(), 1);
        assert_eq!(
            taken
                .child(0)
                .as_primitive::<Int32Type>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(10), Some(10)]
        );
        assert_eq!(
            taken
                .child(1)
                .as_primitive::<Int32Type>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(20), None]
        );
    }

    #[test]
    fn test_take_sparse_union_null_indices_no_nullable_fields() {
        let fields = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Int32, false),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            fields,
            ScalarBuffer::from(vec![0_i8]),
            None,
            vec![
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(Int32Array::from(vec![20])),
            ],
        )
        .unwrap();

        let error = take(&union, &UInt32Array::from(vec![None]), None).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Compute error: Cannot take null indices from a union with no field that can represent nulls"
        );
    }

    #[test]
    fn test_take_empty_sparse_union_null_indices_mixed_nullability() {
        let fields = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("non_nullable", DataType::Int32, false),
                Field::new("nullable", DataType::Int32, true),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            fields,
            ScalarBuffer::<i8>::from(vec![]),
            None,
            vec![
                Arc::new(Int32Array::from(Vec::<i32>::new())),
                Arc::new(Int32Array::from(Vec::<i32>::new())),
            ],
        )
        .unwrap();

        let taken = take(&union, &UInt32Array::from(vec![None]), None).unwrap();
        let taken = taken.as_union();
        assert_eq!(taken.len(), 1);
        assert_eq!(taken.type_id(0), 1);
        assert_eq!(taken.logical_null_count(), 1);
        assert!(!taken.child(0).is_null(0));
        assert!(taken.child(1).is_null(0));
    }

    #[test]
    fn test_take_empty_union_without_null_indices() {
        let fields = UnionFields::try_new(vec![], Vec::<Field>::new()).unwrap();
        let indices = UInt32Array::from(Vec::<u32>::new());

        let sparse = UnionArray::try_new(
            fields.clone(),
            ScalarBuffer::<i8>::from(vec![]),
            None,
            vec![],
        )
        .unwrap();
        let dense = UnionArray::try_new(
            fields,
            ScalarBuffer::<i8>::from(vec![]),
            Some(ScalarBuffer::<i32>::from(vec![])),
            vec![],
        )
        .unwrap();

        for values in [&sparse, &dense] {
            let taken = take(values, &indices, None).unwrap();
            assert_eq!(taken.len(), 0);
            assert_eq!(taken.data_type(), values.data_type());
        }
    }

    #[test]
    fn test_take_empty_union_with_null_indices() {
        let fields = UnionFields::try_new(vec![], Vec::<Field>::new()).unwrap();
        let indices = UInt32Array::from(vec![None]);

        let sparse = UnionArray::try_new(
            fields.clone(),
            ScalarBuffer::<i8>::from(vec![]),
            None,
            vec![],
        )
        .unwrap();
        let dense = UnionArray::try_new(
            fields,
            ScalarBuffer::<i8>::from(vec![]),
            Some(ScalarBuffer::<i32>::from(vec![])),
            vec![],
        )
        .unwrap();

        for values in [&sparse, &dense] {
            let error = take(values, &indices, None).unwrap_err();
            assert_eq!(
                error.to_string(),
                "Compute error: Cannot take null indices from a union with no field that can represent nulls"
            );
        }
    }

    fn inner_union_no_nullable_children(mode: UnionMode) -> (UnionFields, UnionArray) {
        let fields = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Int32, false),
            ],
        )
        .unwrap();
        let children: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![10])),
            Arc::new(Int32Array::from(vec![20])),
        ];
        let array = match mode {
            UnionMode::Sparse => UnionArray::try_new(
                fields.clone(),
                ScalarBuffer::from(vec![0_i8]),
                None,
                children,
            )
            .unwrap(),
            UnionMode::Dense => UnionArray::try_new(
                fields.clone(),
                ScalarBuffer::from(vec![0_i8]),
                Some(ScalarBuffer::from(vec![0_i32])),
                children,
            )
            .unwrap(),
        };
        (fields, array)
    }

    #[test]
    fn test_take_union_null_indices_skips_nested_union_without_nullable_children() {
        // The inner union field is marked nullable, but it has no nullable
        // children, so it cannot represent a take-null. The sibling Int32 field
        // can, and must be selected instead of erroring.
        for mode in [UnionMode::Sparse, UnionMode::Dense] {
            let (inner_fields, inner) = inner_union_no_nullable_children(mode);
            let outer_fields = UnionFields::try_new(
                vec![0, 1],
                vec![
                    Field::new("inner", DataType::Union(inner_fields, mode), true),
                    Field::new("i", DataType::Int32, true),
                ],
            )
            .unwrap();
            let children: Vec<ArrayRef> =
                vec![Arc::new(inner), Arc::new(Int32Array::from(vec![30]))];
            let outer = match mode {
                UnionMode::Sparse => UnionArray::try_new(
                    outer_fields,
                    ScalarBuffer::from(vec![1_i8]),
                    None,
                    children,
                )
                .unwrap(),
                UnionMode::Dense => UnionArray::try_new(
                    outer_fields,
                    ScalarBuffer::from(vec![1_i8]),
                    Some(ScalarBuffer::from(vec![0_i32])),
                    children,
                )
                .unwrap(),
            };

            let taken = take(&outer, &UInt32Array::from(vec![None]), None).unwrap();
            let taken = taken.as_union();
            assert_eq!(taken.type_id(0), 1, "{mode:?}");
            assert!(taken.child(1).is_null(0), "{mode:?}");
            assert_eq!(taken.logical_null_count(), 1, "{mode:?}");
        }
    }

    #[test]
    fn test_take_union_null_indices_nested_union_cannot_represent_null() {
        // A nullable-marked nested union is not a valid null child when none of
        // its own children can store a null.
        for mode in [UnionMode::Sparse, UnionMode::Dense] {
            let (inner_fields, inner) = inner_union_no_nullable_children(mode);
            let outer_fields = UnionFields::try_new(
                vec![0],
                vec![Field::new(
                    "inner",
                    DataType::Union(inner_fields, mode),
                    true,
                )],
            )
            .unwrap();
            let children: Vec<ArrayRef> = vec![Arc::new(inner)];
            let outer = match mode {
                UnionMode::Sparse => UnionArray::try_new(
                    outer_fields,
                    ScalarBuffer::from(vec![0_i8]),
                    None,
                    children,
                )
                .unwrap(),
                UnionMode::Dense => UnionArray::try_new(
                    outer_fields,
                    ScalarBuffer::from(vec![0_i8]),
                    Some(ScalarBuffer::from(vec![0_i32])),
                    children,
                )
                .unwrap(),
            };

            let error = take(&outer, &UInt32Array::from(vec![None]), None).unwrap_err();
            assert_eq!(
                error.to_string(),
                "Compute error: Cannot take null indices from a union with no field that can represent nulls"
            );
        }
    }

    #[test]
    fn test_take_union_null_indices_skips_ree_with_non_nullable_values() {
        // A nullable-marked REE child cannot represent a take-null when its
        // values field is non-nullable. The sibling Int32 field must be used.
        let run_array = unsafe {
            RunArray::<Int32Type>::new_unchecked(
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    Arc::new(Field::new("values", DataType::Int32, false)),
                ),
                RunEndBuffer::new(vec![1_i32].into(), 0, 1),
                Arc::new(Int32Array::from(vec![10])),
            )
        };
        let fields = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("ree", run_array.data_type().clone(), true),
                Field::new("i", DataType::Int32, true),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            fields,
            ScalarBuffer::from(vec![1_i8]),
            None,
            vec![
                Arc::new(run_array) as ArrayRef,
                Arc::new(Int32Array::from(vec![30])),
            ],
        )
        .unwrap();

        let taken = take(&union, &UInt32Array::from(vec![None]), None).unwrap();
        let taken = taken.as_union();
        assert_eq!(taken.type_id(0), 1);
        assert!(taken.child(1).is_null(0));
        assert_eq!(taken.logical_null_count(), 1);
    }

    #[test]
    fn test_take_union_dense_using_builder() {
        let mut builder = UnionBuilder::new_dense();

        builder.append::<Int32Type>("a", 1).unwrap();
        builder.append::<Float64Type>("b", 3.0).unwrap();
        builder.append::<Int32Type>("a", 4).unwrap();
        builder.append::<Int32Type>("a", 5).unwrap();
        builder.append::<Float64Type>("b", 2.0).unwrap();

        let union = builder.build().unwrap();

        let indices = UInt32Array::from(vec![2, 0, 1, 2]);

        let mut builder = UnionBuilder::new_dense();

        builder.append::<Int32Type>("a", 4).unwrap();
        builder.append::<Int32Type>("a", 1).unwrap();
        builder.append::<Float64Type>("b", 3.0).unwrap();
        builder.append::<Int32Type>("a", 4).unwrap();

        let taken = builder.build().unwrap();

        assert_eq!(
            taken.to_data(),
            take(&union, &indices, None).unwrap().to_data()
        );
    }

    #[test]
    fn test_take_union_dense_all_match_issue_6206() {
        let fields = UnionFields::from_fields(vec![Field::new("a", DataType::Int64, false)]);
        let ints = Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5]));

        let array = UnionArray::try_new(
            fields,
            ScalarBuffer::from(vec![0_i8, 0, 0, 0, 0]),
            Some(ScalarBuffer::from_iter(0_i32..5)),
            vec![ints],
        )
        .unwrap();

        let indices = Int64Array::from(vec![0, 2, 4]);
        let array = take(&array, &indices, None).unwrap();
        assert_eq!(array.len(), 3);
    }

    /// Fixture for the offset-overflow tests: a single large value plus the
    /// number of times it must be selected so the cumulative offset exceeds
    /// `i32::MAX`. Using a large value keeps the index count (and the test
    /// runtime) small.
    fn offset_overflow_fixture() -> (StringArray, usize) {
        let value_len = 1_000_000;
        let values = StringArray::from(vec![Some("a".repeat(value_len))]);
        let n = i32::MAX as usize / value_len + 1;
        (values, n)
    }

    #[test]
    fn test_take_bytes_offset_overflow() {
        let (values, n) = offset_overflow_fixture();
        let indices = Int32Array::from(vec![0; n]);
        assert!(matches!(
            take(&values, &indices, None),
            Err(ArrowError::OffsetOverflowError(_))
        ));
    }

    /// The offset-overflow error must also be produced on the nullable code
    /// path (when the output contains nulls), not only on the no-null fast path.
    #[test]
    fn test_take_bytes_offset_overflow_nullable() {
        let (values, n) = offset_overflow_fixture();
        // A null index forces the output to contain nulls, exercising the
        // nullable code path.
        let validity =
            NullBuffer::from_iter(std::iter::once(false).chain(std::iter::repeat_n(true, n)));
        let indices = Int32Array::new(vec![0i32; n + 1].into(), Some(validity));

        assert!(matches!(
            take(&values, &indices, None),
            Err(ArrowError::OffsetOverflowError(_))
        ));
    }

    #[test]
    fn test_take_run_empty_indices() {
        let mut builder = PrimitiveRunBuilder::<Int32Type, Int32Type>::new();
        builder.extend([Some(1), Some(1), Some(2), Some(2)]);
        let run_array = builder.finish();

        let logical_indices: PrimitiveArray<Int32Type> = PrimitiveArray::from(Vec::<i32>::new());

        let result = take_impl::<_, true>(&run_array, &logical_indices)
            .expect("take_run with empty indices");

        // Verify the result is a valid empty RunArray
        assert_eq!(result.len(), 0);
        assert_eq!(result.null_count(), 0);

        // Verify that the result can be downcast and used without validation errors
        // This specifically tests that "The values in run_ends array should be strictly positive" is not triggered
        let run_result = result
            .as_any()
            .downcast_ref::<RunArray<Int32Type>>()
            .expect("result should be a RunArray");
        assert_eq!(run_result.run_ends().len(), 0);
        assert_eq!(run_result.values().len(), 0);
    }

    #[test]
    fn test_take_run_end_encoded_merges_identical_runs() {
        // https://github.com/apache/arrow-rs/issues/7710
        // Indices [0,1,4,5] select from [1,1,0,0,1,1] — the 0s are skipped,
        // so the output should be a single run of 1s, not two.
        let mut builder = PrimitiveRunBuilder::<Int32Type, Int32Type>::new();
        builder.extend([1, 1, 0, 0, 1, 1].into_iter().map(Some));
        let ree = builder.finish();

        let indexes = Int32Array::from_iter_values(vec![0, 1, 4, 5]);
        let result = take(&ree, &indexes, None).unwrap();
        let result = result
            .as_run::<Int32Type>()
            .downcast::<Int32Array>()
            .unwrap();

        // Verify physical layout: all four logical values collapse into one run.
        assert_eq!(
            result.run_ends().values().len(),
            1,
            "expected a single physical run"
        );
        assert_eq!(result.run_ends().values(), &[4_i32]);

        let actual = result.into_iter().flatten().collect::<Vec<_>>();
        assert_eq!(actual, vec![1, 1, 1, 1]);
    }

    #[test]
    fn test_take_run_end_encoded_merges_identical_string_runs() {
        let mut builder = StringRunBuilder::<Int32Type>::new();
        builder.extend(
            ["bob", "bob", "alice", "alice", "bob", "bob"]
                .into_iter()
                .map(Some),
        );
        let ree = builder.finish();

        let indexes = Int32Array::from_iter_values(vec![0, 1, 4, 5]);
        let result = take(&ree, &indexes, None).unwrap();
        let result = result
            .as_run::<Int32Type>()
            .downcast::<StringArray>()
            .unwrap();

        // Verify physical layout: all four logical values collapse into one run.
        assert_eq!(
            result.run_ends().values().len(),
            1,
            "expected a single physical run"
        );
        assert_eq!(result.run_ends().values(), &[4_i32]);

        let actual = result.into_iter().flatten().collect::<Vec<_>>();
        assert_eq!(actual, vec!["bob", "bob", "bob", "bob"]);
    }

    #[test]
    fn test_take_run_end_encoded_mixed_runs() {
        // Validates that runs are merged whether the same logical value comes
        // from the same physical index (repeated indices) or distinct physical indices.
        let mut builder = StringRunBuilder::<Int32Type>::new();
        builder.extend(
            ["bob", "bob", "alice", "alice", "bob", "bob", "eve", "eve"]
                .into_iter()
                .map(Some),
        );
        let ree = builder.finish();

        // [bob,bob,bob,bob,bob,alice,alice,alice,eve,eve,eve]
        let indexes = Int32Array::from_iter_values(vec![0, 0, 1, 4, 5, 2, 3, 2, 6, 7, 6]);
        let result = take(&ree, &indexes, None).unwrap();
        let result = result
            .as_run::<Int32Type>()
            .downcast::<StringArray>()
            .unwrap();

        // Verify physical layout: 11 logical values across exactly 3 physical runs.

        println!("run_ends_raw: {:?}", result.run_ends());
        println!("run_ends: {:?}", result.run_ends().values());
        println!("values : {:?}", result.values());
        assert_eq!(
            result.run_ends().values().len(),
            3,
            "expected three physical runs"
        );
        assert_eq!(result.run_ends().values(), &[5_i32, 8, 11]);

        let actual = result.into_iter().flatten().collect::<Vec<_>>();
        assert_eq!(
            actual,
            vec![
                "bob", "bob", "bob", "bob", "bob", "alice", "alice", "alice", "eve", "eve", "eve"
            ]
        );
    }

    // parent null rows on FixedSizeList must propagate to child elements.
    #[test]
    fn test_take_fixed_size_list_parent_nulls() {
        let list = FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
            vec![
                Some(vec![Some(1), Some(2)]),
                None,
                Some(vec![Some(5), Some(6)]),
            ],
            2,
        );

        let indices = UInt32Array::from(vec![2, 1, 0]);
        let result = take(&list, &indices, None).unwrap();
        let result = result.as_fixed_size_list();

        assert_eq!(result.len(), 3);
        assert!(result.is_valid(0));
        assert!(result.is_null(1));
        assert!(result.is_valid(2));

        let child = result.values().as_primitive::<Int32Type>();
        assert_eq!(child.value(0), 5);
        assert_eq!(child.value(1), 6);
        assert!(child.is_null(2));
        assert!(child.is_null(3));
        assert_eq!(child.value(4), 1);
        assert_eq!(child.value(5), 2);
    }

    #[test]
    fn test_take_zero_sized_fixed_size_list() {
        let input = FixedSizeListArray::try_new_with_length(
            Field::new_list_field(DataType::Int32, true).into(),
            0,
            Arc::new(Int32Array::new_null(0)),
            None,
            3,
        )
        .unwrap();

        let indices = UInt32Array::from(vec![2, 0]);
        let result = take(&input, &indices, None).unwrap();

        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_take_zero_sized_fixed_size_binary() {
        let input =
            FixedSizeBinaryArray::try_new_with_len(0, Buffer::from(Vec::<u8>::new()), None, 3)
                .unwrap();

        let indices = UInt32Array::from(vec![2, 0]);
        let result = take(&input, &indices, None).unwrap();

        assert_eq!(result.len(), 2);
    }

    /// Non-nullable columns of 3 rows, one per layout that represents a null differently
    fn non_nullable_columns() -> Vec<ArrayRef> {
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "bb", "ccc"])),
            Arc::new(DictionaryArray::<Int8Type>::from_iter(["x", "y", "x"])),
            Arc::new(StructArray::from(vec![(
                Arc::new(Field::new("c", DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
            )])),
            Arc::new(FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
                vec![
                    Some(vec![Some(1)]),
                    Some(vec![Some(2)]),
                    Some(vec![Some(3)]),
                ],
                1,
            )),
        ]
    }

    /// A batch with a nullable column followed by `column` in the non-nullable field "a"
    fn batch_with_non_nullable(column: ArrayRef) -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("n", DataType::Int32, true),
            Field::new("a", column.data_type().clone(), false),
        ]);
        let n = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        RecordBatch::try_new(Arc::new(schema), vec![n, column]).unwrap()
    }

    #[test]
    fn test_take_record_batch_null_index_non_nullable_column() {
        let indices = UInt32Array::from(vec![Some(2), None]);
        for column in non_nullable_columns() {
            let batch = batch_with_non_nullable(column);
            let err = take_record_batch(&batch, &indices).unwrap_err();
            assert_eq!(
                err.to_string(),
                "Invalid argument error: Column 'a' is declared as non-nullable but contains null values",
                "{}",
                batch.column(1).data_type()
            );
        }
    }

    #[test]
    fn test_take_record_batch_non_nullable_column() {
        let indices = [
            UInt32Array::from(vec![2, 0, 2]),
            // A validity buffer with no nulls
            UInt32Array::new(vec![2, 0].into(), Some(NullBuffer::new_valid(2))),
        ];
        for column in non_nullable_columns() {
            let batch = batch_with_non_nullable(column);
            for indices in &indices {
                let taken = take_record_batch(&batch, indices).unwrap();

                assert_eq!(taken.schema(), batch.schema());
                for (taken, column) in taken.columns().iter().zip(batch.columns()) {
                    assert_eq!(taken, &take(column, indices, None).unwrap());
                }
            }
        }
    }

    #[test]
    fn test_take_record_batch_no_columns_row_count() {
        let options = RecordBatchOptions::new().with_row_count(Some(3));
        let batch =
            RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap();

        let indices = UInt32Array::from(vec![Some(2), None, Some(0), Some(2)]);
        let taken = take_record_batch(&batch, &indices).unwrap();
        assert_eq!(taken.num_rows(), 4);
    }

    /// Columns whose `take` reads no index, so taking them alone does not check bounds
    fn zero_width_columns(len: usize) -> Vec<ArrayRef> {
        vec![
            Arc::new(NullArray::new(len)),
            Arc::new(StructArray::new_empty_fields(len, None)),
            Arc::new(
                FixedSizeListArray::try_new_with_length(
                    Field::new_list_field(DataType::Int32, true).into(),
                    0,
                    Arc::new(Int32Array::new_null(0)),
                    None,
                    len,
                )
                .unwrap(),
            ),
            Arc::new(
                FixedSizeBinaryArray::try_new_with_len(
                    0,
                    Buffer::from(Vec::<u8>::new()),
                    None,
                    len,
                )
                .unwrap(),
            ),
        ]
    }

    /// A batch of 3 rows with `first` followed by columns whose `take` reads every index
    fn batch_with_first_column(first: ArrayRef) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable([
            ("first", first, true),
            (
                "i",
                Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])) as ArrayRef,
                true,
            ),
            (
                "s",
                Arc::new(StringArray::from(vec!["a", "bb", "ccc"])),
                true,
            ),
            (
                "l",
                Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                    Some(vec![Some(1)]),
                    None,
                    Some(vec![Some(3), None]),
                ])),
                true,
            ),
        ])
        .unwrap()
    }

    #[test]
    fn test_take_record_batch() {
        let first: ArrayRef = Arc::new(BooleanArray::from(vec![true, false, true]));
        let mut columns = vec![first];
        columns.extend(zero_width_columns(3));
        for first in columns {
            let batch = batch_with_first_column(first);
            let indices = UInt32Array::from(vec![Some(2), None, Some(0), Some(2)]);
            let taken = take_record_batch(&batch, &indices).unwrap();

            assert_eq!(taken.schema(), batch.schema());
            assert_eq!(taken.num_rows(), 4);
            for (taken, column) in taken.columns().iter().zip(batch.columns()) {
                assert_eq!(taken, &take(column, &indices, None).unwrap());
            }
        }
    }

    #[test]
    fn test_take_record_batch_out_of_bounds() {
        let indices: [ArrayRef; 5] = [
            // One past the end
            Arc::new(UInt32Array::from(vec![0, 3])),
            Arc::new(UInt32Array::from(vec![None, Some(3)])),
            Arc::new(Int32Array::from(vec![-1])),
            Arc::new(Int8Array::from(vec![i8::MAX])),
            Arc::new(UInt64Array::from(vec![u64::MAX])),
        ];
        let first: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let mut columns = vec![first];
        columns.extend(zero_width_columns(3));
        for first in columns {
            let batch = batch_with_first_column(first);
            for indices in &indices {
                let err = take_record_batch(&batch, indices).unwrap_err();
                assert!(
                    err.to_string().contains("Array index out of bounds"),
                    "{}: {err}",
                    batch.column(0).data_type()
                );
            }
        }
    }

    #[test]
    fn test_take_record_batch_null_index_out_of_bounds_value() {
        // The value in a null index slot is never read, so it need not be in bounds
        let indices = UInt32Array::new(
            vec![2, u32::MAX, 0].into(),
            Some(NullBuffer::from(vec![true, false, true])),
        );
        for first in zero_width_columns(3) {
            let batch = batch_with_first_column(first);
            let taken = take_record_batch(&batch, &indices).unwrap();

            assert_eq!(taken.num_rows(), 3);
            assert_eq!(
                taken.column(1).as_primitive::<Int32Type>(),
                &Int32Array::from(vec![Some(3), None, Some(1)])
            );
            assert_eq!(
                taken.column(2).as_string::<i32>(),
                &StringArray::from(vec![Some("ccc"), None, Some("a")])
            );
        }
    }

    #[test]
    fn test_take_record_batch_empty() {
        let batch = batch_with_first_column(Arc::new(NullArray::new(3))).slice(0, 0);

        let taken = take_record_batch(&batch, &UInt32Array::from(Vec::<u32>::new())).unwrap();
        assert_eq!(taken.num_rows(), 0);
        assert_eq!(taken.schema(), batch.schema());

        let taken = take_record_batch(&batch, &UInt32Array::from(vec![None, None])).unwrap();
        assert_eq!(taken.num_rows(), 2);
        assert_eq!(taken.column(1).null_count(), 2);

        assert!(take_record_batch(&batch, &UInt32Array::from(vec![0])).is_err());
    }

    #[test]
    fn test_take_record_batch_no_columns() {
        let options = RecordBatchOptions::new().with_row_count(Some(3));
        let batch =
            RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap();

        let taken = take_record_batch(&batch, &UInt32Array::from(vec![2, 0, 2, 1])).unwrap();
        assert_eq!(taken.num_rows(), 4);

        assert!(take_record_batch(&batch, &UInt32Array::from(vec![3])).is_err());
    }
}
