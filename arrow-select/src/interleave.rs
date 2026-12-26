// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Interleave elements from multiple arrays

use crate::concat::concat;
use crate::dictionary::{
    child_values_ptr_eq, merge_dictionary_values, should_merge_dictionary_values,
};
use arrow_array::ListLikeArray;
use arrow_array::builder::{BooleanBufferBuilder, PrimitiveBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::*;
use arrow_buffer::bit_mask::set_bits;
use arrow_buffer::bit_util;
use arrow_buffer::{
    ArrowNativeType, BooleanBuffer, Buffer, MutableBuffer, NullBuffer, OffsetBuffer,
};
use arrow_data::ByteView;
use arrow_data::transform::{Capacities, MutableArrayData};
use arrow_schema::{ArrowError, DataType, FieldRef, Fields};
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

macro_rules! primitive_helper {
    ($t:ty, $values:ident, $indices:ident, $data_type:ident) => {
        interleave_primitive::<$t>($values, $indices, $data_type)
    };
}

macro_rules! dict_helper {
    ($t:ty, $values:expr, $indices:expr) => {
        interleave_dictionaries::<$t>($values, $indices)
    };
}

macro_rules! dict_ranges_helper {
    ($t:ty, $values:expr, $ranges:expr, $len:expr) => {
        interleave_dictionary_ranges::<$t>($values, $ranges, $len)
    };
}

macro_rules! primitive_ranges_helper {
    ($t:ty, $values:expr, $ranges:expr, $len:expr) => {
        Ok(Arc::new(copy_primitive_ranges::<$t>(
            $values, $ranges, $len,
        )))
    };
}

///
/// Takes elements by index from a list of [`Array`], creating a new [`Array`] from those values.
///
/// Each element in `indices` is a pair of `usize` with the first identifying the index
/// of the [`Array`] in `values`, and the second the index of the value within that [`Array`]
///
/// ```text
/// ┌─────────────────┐      ┌─────────┐                                  ┌─────────────────┐
/// │        A        │      │ (0, 0)  │        interleave(               │        A        │
/// ├─────────────────┤      ├─────────┤          [values0, values1],     ├─────────────────┤
/// │        D        │      │ (1, 0)  │          indices                 │        B        │
/// └─────────────────┘      ├─────────┤        )                         ├─────────────────┤
///   values array 0         │ (1, 1)  │      ─────────────────────────▶  │        C        │
///                          ├─────────┤                                  ├─────────────────┤
///                          │ (0, 1)  │                                  │        D        │
///                          └─────────┘                                  └─────────────────┘
/// ┌─────────────────┐       indices
/// │        B        │        array
/// ├─────────────────┤                                                    result
/// │        C        │
/// ├─────────────────┤
/// │        E        │
/// └─────────────────┘
///   values array 1
/// ```
///
/// For selecting values by index from a single array see [`crate::take`]
pub fn interleave(
    values: &[&dyn Array],
    indices: &[(usize, usize)],
) -> Result<ArrayRef, ArrowError> {
    if values.is_empty() {
        return Err(ArrowError::InvalidArgumentError(
            "interleave requires input of at least one array".to_string(),
        ));
    }
    let data_type = values[0].data_type();

    for array in values.iter().skip(1) {
        if array.data_type() != data_type {
            return Err(ArrowError::InvalidArgumentError(format!(
                "It is not possible to interleave arrays of different data types ({} and {})",
                data_type,
                array.data_type()
            )));
        }
    }

    if indices.is_empty() {
        return Ok(new_empty_array(data_type));
    }

    downcast_primitive! {
        data_type => (primitive_helper, values, indices, data_type),
        DataType::Boolean => interleave_boolean(values, indices),
        DataType::Utf8 => interleave_bytes::<Utf8Type>(values, indices),
        DataType::LargeUtf8 => interleave_bytes::<LargeUtf8Type>(values, indices),
        DataType::Binary => interleave_bytes::<BinaryType>(values, indices),
        DataType::LargeBinary => interleave_bytes::<LargeBinaryType>(values, indices),
        DataType::BinaryView => interleave_views::<BinaryViewType>(values, indices),
        DataType::Utf8View => interleave_views::<StringViewType>(values, indices),
        DataType::Dictionary(k, _) => downcast_integer! {
            k.as_ref() => (dict_helper, values, indices),
            _ => unreachable!("illegal dictionary key type {k}")
        },
        DataType::Struct(fields) => interleave_struct(fields, values, indices),
        DataType::List(field) => interleave_list::<i32>(values, indices, field),
        DataType::LargeList(field) => interleave_list::<i64>(values, indices, field),
        DataType::FixedSizeList(field, size) => interleave_fixed_size_list(values, indices, field, *size),
        DataType::Map(field, ordered) => interleave_map(values, indices, field, *ordered),
        DataType::RunEndEncoded(r, _) => match r.data_type() {
            DataType::Int16 => interleave_run_end::<Int16Type>(values, indices),
            DataType::Int32 => interleave_run_end::<Int32Type>(values, indices),
            DataType::Int64 => interleave_run_end::<Int64Type>(values, indices),
            t => unreachable!("illegal run-end type {t}"),
        },
        DataType::ListView(field) => interleave_list_view::<i32>(values, indices, field),
        DataType::LargeListView(field) => interleave_list_view::<i64>(values, indices, field),
        _ => interleave_fallback(values, indices)
    }
}

/// Common functionality for interleaving arrays
///
/// T is the concrete Array type
struct Interleave<'a, T> {
    /// The input arrays downcast to T
    arrays: Vec<&'a T>,
    /// The null buffer of the interleaved output
    nulls: Option<NullBuffer>,
}

impl<'a, T: Array + 'static> Interleave<'a, T> {
    fn new(values: &[&'a dyn Array], indices: &'a [(usize, usize)]) -> Self {
        let mut has_nulls = false;
        let arrays: Vec<&T> = values
            .iter()
            .map(|x| {
                has_nulls = has_nulls || x.null_count() != 0;
                x.as_any().downcast_ref().unwrap()
            })
            .collect();

        let nulls = has_nulls.then(|| interleave_nulls(values, indices));

        Self { arrays, nulls }
    }
}

/// The validity of the rows at `indices` of `values`, at least one of which has nulls.
///
/// Each array's validity bytes and bit offset are looked up once, so a row costs one bit
/// read rather than a walk from the array to its null buffer.
fn interleave_nulls(values: &[&dyn Array], indices: &[(usize, usize)]) -> NullBuffer {
    let validity: Vec<Option<(&[u8], usize)>> = values
        .iter()
        .map(|a| a.nulls().map(|n| (n.validity(), n.offset())))
        .collect();
    let nulls = BooleanBuffer::collect_bool(indices.len(), |i| {
        let (a, b) = indices[i];
        match validity[a] {
            Some((bytes, offset)) => bit_util::get_bit(bytes, offset + b),
            None => true,
        }
    });
    nulls.into()
}

fn interleave_primitive<T: ArrowPrimitiveType>(
    values: &[&dyn Array],
    indices: &[(usize, usize)],
    data_type: &DataType,
) -> Result<ArrayRef, ArrowError> {
    let interleaved = Interleave::<'_, PrimitiveArray<T>>::new(values, indices);
    let arrays = &interleaved.arrays;
    let len = indices.len();

    let mut output = Vec::with_capacity(len);
    let dst: *mut T::Native = output.as_mut_ptr();
    let mut base = 0;

    // Process 8 elements at a time to issue multiple independent loads
    // and increase memory-level parallelism for random access patterns.
    let (chunks, remainder) = indices.as_chunks::<8>();
    for chunk in chunks {
        let v0 = arrays[chunk[0].0].value(chunk[0].1);
        let v1 = arrays[chunk[1].0].value(chunk[1].1);
        let v2 = arrays[chunk[2].0].value(chunk[2].1);
        let v3 = arrays[chunk[3].0].value(chunk[3].1);
        let v4 = arrays[chunk[4].0].value(chunk[4].1);
        let v5 = arrays[chunk[5].0].value(chunk[5].1);
        let v6 = arrays[chunk[6].0].value(chunk[6].1);
        let v7 = arrays[chunk[7].0].value(chunk[7].1);

        // SAFETY: base+7 < len == output capacity
        debug_assert!(base + 7 < len);
        unsafe {
            dst.add(base).write(v0);
            dst.add(base + 1).write(v1);
            dst.add(base + 2).write(v2);
            dst.add(base + 3).write(v3);
            dst.add(base + 4).write(v4);
            dst.add(base + 5).write(v5);
            dst.add(base + 6).write(v6);
            dst.add(base + 7).write(v7);
        }
        base += 8;
    }

    for idx in remainder {
        // SAFETY: base < len == output capacity
        debug_assert!(base < len);
        unsafe { dst.add(base).write(arrays[idx.0].value(idx.1)) };
        base += 1;
    }

    // SAFETY: all `len` elements have been initialized
    debug_assert_eq!(base, len);
    unsafe { output.set_len(len) };

    let array = PrimitiveArray::<T>::try_new(output.into(), interleaved.nulls)?;
    Ok(Arc::new(array.with_data_type(data_type.clone())))
}

fn interleave_boolean(
    values: &[&dyn Array],
    indices: &[(usize, usize)],
) -> Result<ArrayRef, ArrowError> {
    let interleaved = Interleave::<'_, BooleanArray>::new(values, indices);
    let arrays = &interleaved.arrays;

    let mut values_builder = BooleanBufferBuilder::new(indices.len());

    for &(array_idx, row_idx) in indices {
        values_builder.append(arrays[array_idx].value(row_idx));
    }

    let array = BooleanArray::new(values_builder.build(), interleaved.nulls);
    Ok(Arc::new(array))
}

fn interleave_bytes<T: ByteArrayType>(
    values: &[&dyn Array],
    indices: &[(usize, usize)],
) -> Result<ArrayRef, ArrowError> {
    let interleaved = Interleave::<'_, GenericByteArray<T>>::new(values, indices);

    let mut capacity = 0;
    let mut offsets = Vec::with_capacity(indices.len() + 1);
    offsets.push(T::Offset::from_usize(0).unwrap());
    for (a, b) in indices {
        let o = interleaved.arrays[*a].value_offsets();
        let element_len = o[*b + 1].as_usize() - o[*b].as_usize();
        capacity += element_len;
        offsets.push(
            T::Offset::from_usize(capacity)
                .ok_or_else(|| ArrowError::OffsetOverflowError(capacity))?,
        );
    }

    let mut values = Vec::with_capacity(capacity);
    for (a, b) in indices {
        values.extend_from_slice(interleaved.arrays[*a].value(*b).as_ref());
    }

    // Safety: safe by construction
    let array = unsafe {
        let offsets = OffsetBuffer::new_unchecked(offsets.into());
        GenericByteArray::<T>::new_unchecked(offsets, values.into(), interleaved.nulls)
    };
    Ok(Arc::new(array))
}

fn interleave_dictionaries<K: ArrowDictionaryKeyType>(
    arrays: &[&dyn Array],
    indices: &[(usize, usize)],
) -> Result<ArrayRef, ArrowError> {
    let dictionaries: Vec<_> = arrays.iter().map(|x| x.as_dictionary::<K>()).collect();
    match DictionaryInterleaveStrategy::new(&dictionaries, indices.len()) {
        DictionaryInterleaveStrategy::SharedDictionary => {
            // SAFETY: `should_merge_dictionary_values` verified that every dictionary's values
            // array has the same length and buffers as `dictionaries[0].values()`.
            unsafe {
                interleave_shared_dictionary(&dictionaries, indices, dictionaries[0].values())
            }
        }
        DictionaryInterleaveStrategy::MergeDictionaries => {
            interleave_merged_dictionaries(&dictionaries, indices)
        }
        DictionaryInterleaveStrategy::Fallback => interleave_fallback(arrays, indices),
        DictionaryInterleaveStrategy::FallbackDictionary => {
            interleave_fallback_dictionary::<K>(&dictionaries, indices)
        }
    }
}

enum DictionaryInterleaveStrategy {
    SharedDictionary,
    MergeDictionaries,
    Fallback,
    FallbackDictionary,
}

impl DictionaryInterleaveStrategy {
    /// The strategy for interleaving `len` rows of `dictionaries`
    fn new<K: ArrowDictionaryKeyType>(dictionaries: &[&DictionaryArray<K>], len: usize) -> Self {
        let (should_merge, has_overflow, shared_values) =
            should_merge_dictionary_values::<K>(dictionaries, len);
        if shared_values {
            Self::SharedDictionary
        } else if should_merge {
            Self::MergeDictionaries
        } else if has_overflow {
            Self::Fallback
        } else {
            Self::FallbackDictionary
        }
    }
}

// Keep merge-path code generation independent of shared-mapping detection.
#[inline(never)]
fn interleave_merged_dictionaries<K: ArrowDictionaryKeyType>(
    dictionaries: &[&DictionaryArray<K>],
    indices: &[(usize, usize)],
) -> Result<ArrayRef, ArrowError> {
    let masks_and_lookups: Result<Vec<_>, ArrowError> = dictionaries
        .iter()
        .map(|dictionary| {
            let buffer = MutableBuffer::try_from_len_zeroed(bit_util::ceil(dictionary.len(), 8))
                .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
            Ok((
                BooleanBufferBuilder::new_from_buffer(buffer, dictionary.len()),
                0,
            ))
        })
        .collect();
    let mut masks_and_lookups = masks_and_lookups?;
    for &(array_idx, key_idx) in indices {
        masks_and_lookups[array_idx].0.set_bit(key_idx, true);
        masks_and_lookups[array_idx].1 += 1;
    }
    let (masks, key_lookups): (Vec<_>, Vec<_>) = masks_and_lookups
        .into_iter()
        .map(|(mut mask, lookups)| (mask.finish(), lookups))
        .unzip();

    let merged = merge_dictionary_values(dictionaries, Some(&masks), Some(&key_lookups))?;

    // Recompute keys
    let mut keys = PrimitiveBuilder::<K>::with_capacity(indices.len());
    for (a, b) in indices {
        let old_keys: &PrimitiveArray<K> = dictionaries[*a].keys();
        match old_keys.is_valid(*b) {
            true => {
                let old_key = old_keys.values()[*b];
                keys.append_value(
                    merged.key_mappings[*a]
                        .get(old_key.as_usize())
                        .expect("referenced dictionary key should be mapped"),
                )
            }
            false => keys.append_null(),
        }
    }
    let array = unsafe { DictionaryArray::new_unchecked(keys.finish(), merged.values) };
    Ok(Arc::new(array))
}

/// Interleaves dictionary keys without copying their shared values array.
///
/// # Safety
///
/// Every dictionary's values array must have the same length and buffers as `shared_values`.
unsafe fn interleave_shared_dictionary<K: ArrowDictionaryKeyType>(
    dictionaries: &[&DictionaryArray<K>],
    indices: &[(usize, usize)],
    shared_values: &ArrayRef,
) -> Result<ArrayRef, ArrowError> {
    debug_assert!(
        dictionaries
            .iter()
            .all(|dictionary| child_values_ptr_eq(dictionary.values(), shared_values))
    );
    let key_arrays: Vec<&dyn Array> = dictionaries
        .iter()
        .map(|dictionary| dictionary.keys() as &dyn Array)
        .collect();
    let keys = interleave_primitive::<K>(&key_arrays, indices, dictionaries[0].keys().data_type())?;
    // SAFETY: every non-null key is in bounds for its own values array, which has the same length
    // as `shared_values`.
    let array = unsafe {
        DictionaryArray::new_unchecked(keys.as_primitive::<K>().clone(), Arc::clone(shared_values))
    };
    Ok(Arc::new(array))
}

fn interleave_views<T: ByteViewType>(
    values: &[&dyn Array],
    indices: &[(usize, usize)],
) -> Result<ArrayRef, ArrowError> {
    let interleaved = Interleave::<'_, GenericByteViewArray<T>>::new(values, indices);
    let mut buffers = Vec::new();

    // Contains the offsets of start buffer in `buffer_to_new_index`
    let mut offsets = Vec::with_capacity(interleaved.arrays.len() + 1);
    offsets.push(0);
    let mut total_buffers = 0;
    for a in &interleaved.arrays {
        total_buffers += a.data_buffers().len();
        offsets.push(total_buffers);
    }

    // Marks a buffer in `buffer_to_new_index` that has not yet been referenced.
    //
    // The view's buffer index is a signed 32-bit integer in the Arrow specification,
    // so `u32::MAX` can never be a valid buffer index
    const UNASSIGNED: u32 = u32::MAX;

    // contains the mapping from old buffer index to new buffer index
    let mut buffer_to_new_index = vec![UNASSIGNED; total_buffers];

    // Contains the index in `buffers` of each buffer already emitted, keyed by identity
    let mut seen_buffers = BTreeMap::new();

    let views: Vec<u128> = indices
        .iter()
        .map(|(array_idx, value_idx)| {
            let array = interleaved.arrays[*array_idx];
            let view = array.views().get(*value_idx).unwrap();
            let view_len = *view as u32;
            if view_len <= 12 {
                return *view;
            }
            // value is big enough to be in a variadic buffer
            let view = ByteView::from(*view);
            let buffer_to_new_idx = offsets[*array_idx] + view.buffer_index as usize;
            let new_buffer_idx = &mut buffer_to_new_index[buffer_to_new_idx];
            if *new_buffer_idx == UNASSIGNED {
                *new_buffer_idx = push_buffer(
                    &mut seen_buffers,
                    &mut buffers,
                    &array.data_buffers()[view.buffer_index as usize],
                );
            }
            view.with_buffer_index(*new_buffer_idx).as_u128()
        })
        .collect();

    let array = unsafe {
        GenericByteViewArray::<T>::new_unchecked(views.into(), buffers.into(), interleaved.nulls)
    };
    Ok(Arc::new(array))
}

/// Returns the index of `buffer` in `buffers`, adding it if not already present.
///
/// Multiple input arrays, e.g. slices of the same array, may reference the same
/// buffer, so this checks by identity to ensure it is only emitted once
#[inline(never)]
fn push_buffer(
    seen: &mut BTreeMap<(*const u8, usize), u32>,
    buffers: &mut Vec<Buffer>,
    buffer: &Buffer,
) -> u32 {
    *seen
        .entry((buffer.as_ptr(), buffer.len()))
        .or_insert_with(|| {
            buffers.push(buffer.clone());
            (buffers.len() - 1) as u32
        })
}

fn interleave_struct(
    fields: &Fields,
    values: &[&dyn Array],
    indices: &[(usize, usize)],
) -> Result<ArrayRef, ArrowError> {
    let interleaved = Interleave::<'_, StructArray>::new(values, indices);

    if fields.is_empty() {
        let array = StructArray::try_new_with_length(
            fields.clone(),
            vec![],
            interleaved.nulls,
            indices.len(),
        )?;
        return Ok(Arc::new(array));
    }

    let struct_fields_array: Result<Vec<_>, _> = (0..fields.len())
        .map(|i| {
            let field_values: Vec<&dyn Array> = interleaved
                .arrays
                .iter()
                .map(|x| x.column(i).as_ref())
                .collect();
            interleave(&field_values, indices)
        })
        .collect();

    let struct_array =
        StructArray::try_new(fields.clone(), struct_fields_array?, interleaved.nulls)?;
    Ok(Arc::new(struct_array))
}

fn interleave_list_like_primitive_child<L: ListLikeArray, T: ArrowPrimitiveType>(
    interleaved: &Interleave<'_, L>,
    indices: &[(usize, usize)],
    capacity: usize,
    data_type: &DataType,
) -> Result<ArrayRef, ArrowError> {
    let child_arrays: Vec<&PrimitiveArray<T>> = interleaved
        .arrays
        .iter()
        .map(|list| list.values().as_primitive::<T>())
        .collect();

    let has_child_nulls = child_arrays.iter().any(|a| a.null_count() > 0);

    // Build values buffer by copying contiguous slices
    let mut values: Vec<T::Native> = Vec::with_capacity(capacity);
    for &(array, row) in indices {
        let range = interleaved.arrays[array].element_range(row);
        if !range.is_empty() {
            values.extend_from_slice(&child_arrays[array].values()[range]);
        }
    }

    // Build null buffer. Pre-allocate with 0x00 (all null), then:
    // - Sources with nulls: set_bits copies the source validity bits into the destination range.
    // - Sources without nulls: set the bit range to all 1s directly.
    let nulls = if has_child_nulls {
        let null_byte_len = bit_util::ceil(capacity, 8);
        let mut output_null_buf = MutableBuffer::try_from_len_zeroed(null_byte_len)
            .map_err(|e| ArrowError::MemoryError(e.to_string()))?;

        let mut offset_write = 0;
        let mut output_null_count = 0usize;
        for &(array, row) in indices {
            let range = interleaved.arrays[array].element_range(row);
            let len = range.len();
            if len > 0 {
                match child_arrays[array].nulls() {
                    Some(null_buffer) => {
                        output_null_count += set_bits(
                            output_null_buf.as_slice_mut(),
                            null_buffer.validity(),
                            offset_write,
                            null_buffer.offset() + range.start,
                            len,
                        );
                    }
                    None => {
                        // For a non-nullable source, set the bit range to all 1s directly.
                        let buf = output_null_buf.as_slice_mut();
                        (offset_write..offset_write + len).for_each(|i| bit_util::set_bit(buf, i));
                    }
                }
            }
            offset_write += len;
        }

        if output_null_count > 0 {
            let bool_buf = BooleanBuffer::new(output_null_buf.into(), 0, capacity);
            // SAFETY: null_count is accumulated from set_bits which correctly counts unset bits
            Some(unsafe { NullBuffer::new_unchecked(bool_buf, output_null_count) })
        } else {
            None
        }
    } else {
        None
    };

    Ok(Arc::new(
        PrimitiveArray::<T>::new(values.into(), nulls).with_data_type(data_type.clone()),
    ))
}

/// Interleave child values for non-primitive child types, shared by List and FixedSizeList.
fn interleave_list_like_child<L: ListLikeArray>(
    interleaved: &Interleave<'_, L>,
    indices: &[(usize, usize)],
    capacity: usize,
) -> Result<ArrayRef, ArrowError> {
    let child_arrays: Vec<&dyn Array> = interleaved
        .arrays
        .iter()
        .map(|list| list.values().as_ref())
        .collect();
    interleave_list_values(&child_arrays, indices, capacity, |array, row| {
        interleaved.arrays[array].element_range(row)
    })
}

/// Below this many values per row on average, a nested child that holds no lists is gathered
/// by index, which costs less than a copy per row.
pub(crate) const MIN_VALUES_PER_ROW: usize = 4;

/// Whether values of `data_type` hold lists, fixed-size lists or maps, whose gather by index
/// keeps the indices of every level of nesting at once
pub(crate) fn nests_lists(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::FixedSizeList(_, _)
        | DataType::Map(_, _) => true,
        DataType::Struct(fields) => fields.iter().any(|field| nests_lists(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| nests_lists(field.data_type())),
        _ => false,
    }
}

/// Interleaves the values of the rows `indices` of lists, `capacity` in all, where the values
/// of `row` of the list at `array` are the range `values_of(array, row)` of `children[array]`.
fn interleave_list_values(
    children: &[&dyn Array],
    indices: &[(usize, usize)],
    capacity: usize,
    values_of: impl Fn(usize, usize) -> Range<usize>,
) -> Result<ArrayRef, ArrowError> {
    if capacity < MIN_VALUES_PER_ROW * indices.len() && !nests_lists(children[0].data_type()) {
        let mut child_indices = Vec::with_capacity(capacity);
        for &(array, row) in indices {
            child_indices.extend(values_of(array, row).map(|i| (array, i)));
        }
        return interleave(children, &child_indices);
    }
    let mut child_ranges = Vec::with_capacity(indices.len());
    for &(array, row) in indices {
        push_range(&mut child_ranges, array, values_of(array, row));
    }
    interleave_ranges(children, &child_ranges, capacity)
}

fn interleave_list<O: OffsetSizeTrait>(
    values: &[&dyn Array],
    indices: &[(usize, usize)],
    field: &FieldRef,
) -> Result<ArrayRef, ArrowError> {
    let interleaved = Interleave::<'_, GenericListArray<O>>::new(values, indices);

    // Step 1: compute output offsets and total child capacity
    let mut capacity = 0usize;
    let mut offsets = Vec::with_capacity(indices.len() + 1);
    offsets.push(O::from_usize(0).unwrap());
    for (array, row) in indices {
        let o = interleaved.arrays[*array].value_offsets();
        let element_len = o[*row + 1].as_usize() - o[*row].as_usize();
        capacity += element_len;
        offsets.push(
            O::from_usize(capacity).ok_or_else(|| ArrowError::OffsetOverflowError(capacity))?,
        );
    }

    // Step 2: build child values.
    macro_rules! list_primitive_helper {
        ($t:ty) => {
            interleave_list_like_primitive_child::<GenericListArray<O>, $t>(
                &interleaved,
                indices,
                capacity,
                field.data_type(),
            )?
        };
    }

    let child_values = downcast_primitive! {
        // For primitive child types, directly copy typed value slices and null bit
        // ranges, avoiding both the intermediate child_indices Vec allocation and
        // MutableArrayData's function pointer indirection.
        field.data_type() => (list_primitive_helper),
        _ => {
            interleave_list_like_child(&interleaved, indices, capacity)?
        }
    };

    let offsets = OffsetBuffer::new(offsets.into());
    let list_array =
        GenericListArray::<O>::new(field.clone(), offsets, child_values, interleaved.nulls);

    Ok(Arc::new(list_array))
}

fn interleave_fixed_size_list(
    values: &[&dyn Array],
    indices: &[(usize, usize)],
    field: &FieldRef,
    size: i32,
) -> Result<ArrayRef, ArrowError> {
    let interleaved = Interleave::<'_, FixedSizeListArray>::new(values, indices);
    let capacity = indices
        .len()
        .checked_mul(size as usize)
        .ok_or_else(|| ArrowError::MemoryError("interleave output size overflow".into()))?;

    macro_rules! fsl_primitive_helper {
        ($t:ty) => {
            interleave_list_like_primitive_child::<FixedSizeListArray, $t>(
                &interleaved,
                indices,
                capacity,
                field.data_type(),
            )?
        };
    }

    let interleaved_values = downcast_primitive! {
        field.data_type() => (fsl_primitive_helper),
        _ => {
            interleave_list_like_child(&interleaved, indices, capacity)?
        }
    };

    let array = FixedSizeListArray::try_new_with_length(
        field.clone(),
        size,
        interleaved_values,
        interleaved.nulls,
        indices.len(),
    )?;
    Ok(Arc::new(array))
}

fn interleave_map(
    values: &[&dyn Array],
    indices: &[(usize, usize)],
    field: &FieldRef,
    ordered: bool,
) -> Result<ArrayRef, ArrowError> {
    let interleaved = Interleave::<'_, MapArray>::new(values, indices);

    let mut capacity = 0usize;
    let mut offsets = Vec::with_capacity(indices.len() + 1);
    offsets.push(0i32);
    for &(array, row) in indices {
        let o = interleaved.arrays[array].value_offsets();
        let element_len = (o[row + 1] - o[row]) as usize;
        capacity += element_len;
        offsets
            .push(i32::try_from(capacity).map_err(|_| ArrowError::OffsetOverflowError(capacity))?);
    }

    let entries_arrays: Vec<&dyn Array> = interleaved
        .arrays
        .iter()
        .map(|m| m.entries() as &dyn Array)
        .collect();
    let interleaved_entries =
        interleave_list_values(&entries_arrays, indices, capacity, |array, row| {
            let o = interleaved.arrays[array].value_offsets();
            o[row] as usize..o[row + 1] as usize
        })?;

    let offsets = OffsetBuffer::new(offsets.into());
    let entries = interleaved_entries.as_struct().clone();
    let array = MapArray::new(field.clone(), offsets, entries, interleaved.nulls, ordered);
    Ok(Arc::new(array))
}

/// Specialized [`interleave`] for [`RunArray`].
fn interleave_run_end<R: RunEndIndexType>(
    values: &[&dyn Array],
    indices: &[(usize, usize)],
) -> Result<ArrayRef, ArrowError> {
    if indices.is_empty() {
        return Ok(new_empty_array(values[0].data_type()));
    }

    let n = indices.len();
    let final_run_end = R::Native::from_usize(n).ok_or(ArrowError::RunEndIndexOverflowError)?;

    let runs: Vec<&RunArray<R>> = values.iter().map(|a| a.as_run::<R>()).collect();
    let value_arrays: Vec<&dyn Array> = runs.iter().map(|r| r.values().as_ref()).collect();

    // Resolve each (array, logical_row) to (array, physical_row), so we can
    // lookup physical indices by batch.
    let mut phys_pairs: Vec<(usize, usize)> = vec![(0, 0); n];
    let mut grouped: Vec<(Vec<R::Native>, Vec<usize>)> =
        (0..runs.len()).map(|_| (Vec::new(), Vec::new())).collect();
    for (out_pos, &(arr, row)) in indices.iter().enumerate() {
        let row = R::Native::from_usize(row).ok_or_else(|| {
            ArrowError::InvalidArgumentError(format!(
                "interleave_run_end: row index {row} not representable as run-end type {}",
                R::DATA_TYPE
            ))
        })?;
        grouped[arr].0.push(row);
        grouped[arr].1.push(out_pos);
    }
    for (arr_idx, (logical_rows, out_positions)) in grouped.into_iter().enumerate() {
        let phys = runs[arr_idx].get_physical_indices(&logical_rows)?;
        for (p, out_pos) in phys.iter().zip(out_positions.iter()) {
            phys_pairs[*out_pos] = (arr_idx, *p);
        }
    }

    // Coalesce by physical-pair equality only: emit a new run when the
    // (array_idx, physical_idx) pair changes between adjacent output rows.
    // TODO: We could perform an equality check across sources to extend the
    // output run, but we can't call make_comparator from this crate.
    let mut run_ends_buf: Vec<R::Native> = Vec::with_capacity(n);
    let mut dedup_pairs: Vec<(usize, usize)> = Vec::with_capacity(n);
    dedup_pairs.push(phys_pairs[0]);
    for i in 1..n {
        if phys_pairs[i] != phys_pairs[i - 1] {
            run_ends_buf.push(R::Native::from_usize(i).unwrap());
            dedup_pairs.push(phys_pairs[i]);
        }
    }
    run_ends_buf.push(final_run_end);

    let taken_values = interleave(&value_arrays, &dedup_pairs)?;
    let run_ends = PrimitiveArray::<R>::from_iter_values(run_ends_buf);

    Ok(Arc::new(RunArray::<R>::try_new(
        &run_ends,
        taken_values.as_ref(),
    )?))
}

fn interleave_list_view<O: OffsetSizeTrait>(
    values: &[&dyn Array],
    indices: &[(usize, usize)],
    field: &FieldRef,
) -> Result<ArrayRef, ArrowError> {
    let interleaved = Interleave::<'_, GenericListViewArray<O>>::new(values, indices);

    // Pick whichever strategy produces fewer child elements:
    // - Per-row copy: total = sum of selected sizes. Better for sparse selections.
    // - Concat + offset adjustment: total = sum of source backing array lengths.
    //   Better when rows share backing elements via overlapping offset/size ranges.
    let concat_cost: usize = interleaved.arrays.iter().map(|lv| lv.values().len()).sum();
    let per_row_cost: usize = indices
        .iter()
        .map(|&(a, r)| interleaved.arrays[a].sizes()[r].as_usize())
        .sum();

    if per_row_cost <= concat_cost {
        interleave_list_view_copy::<O>(&interleaved, indices, field)
    } else {
        interleave_list_view_concat::<O>(&interleaved, indices, field)
    }
}

/// Per-row copy: copies each selected row's child elements into a new flat array.
fn interleave_list_view_copy<O: OffsetSizeTrait>(
    interleaved: &Interleave<'_, GenericListViewArray<O>>,
    indices: &[(usize, usize)],
    field: &FieldRef,
) -> Result<ArrayRef, ArrowError> {
    let mut capacity = 0usize;
    let mut offsets = Vec::with_capacity(indices.len());
    let mut sizes = Vec::with_capacity(indices.len());
    for &(array_idx, row_idx) in indices {
        let list = interleaved.arrays[array_idx];
        let size = list.sizes()[row_idx].as_usize();
        offsets.push(
            O::from_usize(capacity).ok_or_else(|| ArrowError::OffsetOverflowError(capacity))?,
        );
        sizes.push(O::from_usize(size).ok_or_else(|| ArrowError::OffsetOverflowError(size))?);
        capacity += size;
    }

    let child_arrays: Vec<&dyn Array> = interleaved
        .arrays
        .iter()
        .map(|list| list.values().as_ref())
        .collect();
    let values = interleave_list_values(&child_arrays, indices, capacity, |array, row| {
        let list = interleaved.arrays[array];
        let start = list.offsets()[row].as_usize();
        start..start + list.sizes()[row].as_usize()
    })?;

    Ok(Arc::new(GenericListViewArray::<O>::new(
        field.clone(),
        offsets.into(),
        sizes.into(),
        values,
        interleaved.nulls.clone(),
    )))
}

/// Concat backing arrays: concatenates all source value arrays and adjusts offsets.
/// Preserves within-source element sharing.
fn interleave_list_view_concat<O: OffsetSizeTrait>(
    interleaved: &Interleave<'_, GenericListViewArray<O>>,
    indices: &[(usize, usize)],
    field: &FieldRef,
) -> Result<ArrayRef, ArrowError> {
    let child_arrays: Vec<&dyn Array> = interleaved
        .arrays
        .iter()
        .map(|lv| lv.values().as_ref())
        .collect();
    let mut base_offsets = Vec::with_capacity(interleaved.arrays.len());
    let mut running = 0usize;
    for lv in &interleaved.arrays {
        base_offsets.push(running);
        running += lv.values().len();
    }
    let combined_values = concat(&child_arrays)?;

    let mut new_offsets = Vec::with_capacity(indices.len());
    let mut new_sizes = Vec::with_capacity(indices.len());
    for &(array_idx, row_idx) in indices {
        let lv = interleaved.arrays[array_idx];
        let adjusted = lv.offsets()[row_idx].as_usize() + base_offsets[array_idx];
        new_offsets.push(
            O::from_usize(adjusted).ok_or_else(|| ArrowError::OffsetOverflowError(adjusted))?,
        );
        new_sizes.push(lv.sizes()[row_idx]);
    }

    Ok(Arc::new(GenericListViewArray::<O>::new(
        field.clone(),
        new_offsets.into(),
        new_sizes.into(),
        combined_values,
        interleaved.nulls.clone(),
    )))
}

/// Appends the rows `range` of the array at `array` to `ranges`, extending the last range
/// when it ends where `range` starts in the same array.
pub(crate) fn push_range(
    ranges: &mut Vec<(usize, Range<usize>)>,
    array: usize,
    range: Range<usize>,
) {
    match ranges.last_mut() {
        Some((last_array, last)) if *last_array == array && last.end == range.start => {
            last.end = range.end
        }
        _ if range.is_empty() => {}
        _ => ranges.push((array, range)),
    }
}

/// Interleaves the row ranges `ranges` of `values`, `len` rows in all.
///
/// Unlike [`interleave`], which takes an index for every row, this copies each range whole,
/// the values of nested lists included, so it allocates for the rows it copies rather than
/// for an index per nested value. Dictionaries are shared, merged or concatenated as
/// [`interleave`] would.
pub(crate) fn interleave_ranges(
    values: &[&dyn Array],
    ranges: &[(usize, Range<usize>)],
    len: usize,
) -> Result<ArrayRef, ArrowError> {
    let data_type = values[0].data_type();
    if len == 0 {
        return Ok(new_empty_array(data_type));
    }
    downcast_primitive! {
        data_type => (primitive_ranges_helper, values, ranges, len),
        DataType::Utf8 => copy_byte_ranges::<Utf8Type>(values, ranges, len),
        DataType::LargeUtf8 => copy_byte_ranges::<LargeUtf8Type>(values, ranges, len),
        DataType::Binary => copy_byte_ranges::<BinaryType>(values, ranges, len),
        DataType::LargeBinary => copy_byte_ranges::<LargeBinaryType>(values, ranges, len),
        DataType::Dictionary(k, _) => downcast_integer! {
            k.as_ref() => (dict_ranges_helper, values, ranges, len),
            _ => unreachable!("illegal dictionary key type {k}")
        },
        DataType::Struct(fields) => {
            let structs: Vec<&StructArray> = values.iter().map(|array| array.as_struct()).collect();
            let columns = (0..fields.len())
                .map(|i| {
                    let columns: Vec<&dyn Array> =
                        structs.iter().map(|array| array.column(i).as_ref()).collect();
                    interleave_ranges(&columns, ranges, len)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let nulls = range_nulls(values, ranges, len);
            Ok(Arc::new(StructArray::try_new_with_length(fields.clone(), columns, nulls, len)?))
        }
        DataType::List(field) => {
            let lists: Vec<&ListArray> = values.iter().map(|array| array.as_list()).collect();
            Ok(Arc::new(interleave_list_ranges(&lists, ranges, len, field)?))
        }
        DataType::LargeList(field) => {
            let lists: Vec<&LargeListArray> = values.iter().map(|array| array.as_list()).collect();
            Ok(Arc::new(interleave_list_ranges(&lists, ranges, len, field)?))
        }
        DataType::FixedSizeList(field, size) => {
            let size = *size as usize;
            let children: Vec<&dyn Array> = values
                .iter()
                .map(|array| array.as_fixed_size_list().values().as_ref())
                .collect();
            let child_ranges: Vec<_> = ranges
                .iter()
                .map(|(array, range)| (*array, range.start * size..range.end * size))
                .collect();
            let child = interleave_ranges(&children, &child_ranges, len * size)?;
            let nulls = range_nulls(values, ranges, len);
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                field.clone(),
                size as i32,
                child,
                nulls,
                len,
            )?))
        }
        DataType::Map(field, ordered) => {
            let lists: Vec<ListArray> = values
                .iter()
                .map(|array| ListArray::from(array.as_map().clone()))
                .collect();
            let lists: Vec<&ListArray> = lists.iter().collect();
            let (_, offsets, entries, nulls) =
                interleave_list_ranges(&lists, ranges, len, field)?.into_parts();
            Ok(Arc::new(MapArray::try_new(
                field.clone(),
                offsets,
                entries.as_struct().clone(),
                nulls,
                *ordered,
            )?))
        }
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => interleave_run_ranges::<Int16Type>(values, ranges, len),
            DataType::Int32 => interleave_run_ranges::<Int32Type>(values, ranges, len),
            DataType::Int64 => interleave_run_ranges::<Int64Type>(values, ranges, len),
            t => unreachable!("illegal run-end type {t}"),
        },
        // Taken by row, these keep only the buffers and shared values their rows reference,
        // which `MutableArrayData` would keep or copy whole
        DataType::Utf8View | DataType::BinaryView | DataType::ListView(_) | DataType::LargeListView(_) => {
            let indices: Vec<_> = ranges
                .iter()
                .flat_map(|(array, range)| range.clone().map(move |row| (*array, row)))
                .collect();
            interleave(values, &indices)
        }
        _ => copy_ranges(values, ranges, Capacities::Array(len))
    }
}

fn interleave_list_ranges<O: OffsetSizeTrait>(
    lists: &[&GenericListArray<O>],
    ranges: &[(usize, Range<usize>)],
    len: usize,
    field: &FieldRef,
) -> Result<GenericListArray<O>, ArrowError> {
    let mut offsets = Vec::with_capacity(len + 1);
    offsets.push(O::usize_as(0));
    let mut child_ranges = Vec::with_capacity(ranges.len());
    let mut child_len = 0;
    for (array, range) in ranges {
        let list_offsets = lists[*array].value_offsets();
        let start = list_offsets[range.start].as_usize();
        for offset in &list_offsets[range.start + 1..=range.end] {
            let end = child_len + offset.as_usize() - start;
            offsets.push(O::from_usize(end).ok_or(ArrowError::OffsetOverflowError(end))?);
        }
        let end = list_offsets[range.end].as_usize();
        push_range(&mut child_ranges, *array, start..end);
        child_len += end - start;
    }
    let children: Vec<&dyn Array> = lists.iter().map(|list| list.values().as_ref()).collect();
    let child = interleave_ranges(&children, &child_ranges, child_len)?;
    GenericListArray::try_new(
        field.clone(),
        OffsetBuffer::new(offsets.into()),
        child,
        range_nulls(lists, ranges, len),
    )
}

fn interleave_dictionary_ranges<K: ArrowDictionaryKeyType>(
    values: &[&dyn Array],
    ranges: &[(usize, Range<usize>)],
    len: usize,
) -> Result<ArrayRef, ArrowError> {
    let dictionaries: Vec<_> = values.iter().map(|x| x.as_dictionary::<K>()).collect();
    match DictionaryInterleaveStrategy::new(&dictionaries, len) {
        DictionaryInterleaveStrategy::SharedDictionary => {
            let keys: Vec<&dyn Array> = dictionaries
                .iter()
                .map(|dictionary| dictionary.keys() as &dyn Array)
                .collect();
            let keys = copy_primitive_ranges::<K>(&keys, ranges, len);
            let array = DictionaryArray::try_new(keys, Arc::clone(dictionaries[0].values()))?;
            Ok(Arc::new(array))
        }
        DictionaryInterleaveStrategy::MergeDictionaries => {
            let mut masks = dictionaries
                .iter()
                .map(|dictionary| {
                    let buffer =
                        MutableBuffer::try_from_len_zeroed(bit_util::ceil(dictionary.len(), 8))
                            .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
                    Ok(BooleanBufferBuilder::new_from_buffer(
                        buffer,
                        dictionary.len(),
                    ))
                })
                .collect::<Result<Vec<_>, ArrowError>>()?;
            let mut key_lookups = vec![0; dictionaries.len()];
            for (array, range) in ranges {
                range
                    .clone()
                    .for_each(|row| masks[*array].set_bit(row, true));
                key_lookups[*array] += range.len();
            }
            let masks: Vec<_> = masks.iter_mut().map(|mask| mask.finish()).collect();
            let merged = merge_dictionary_values(&dictionaries, Some(&masks), Some(&key_lookups))?;
            let keys = remap_key_ranges(&dictionaries, ranges, len, |array, key| {
                merged.key_mappings[array]
                    .get(key.as_usize())
                    .expect("referenced dictionary key should be mapped")
            });
            let array = DictionaryArray::try_new(keys, merged.values)?;
            Ok(Arc::new(array))
        }
        DictionaryInterleaveStrategy::Fallback => {
            copy_ranges(values, ranges, Capacities::Array(len))
        }
        DictionaryInterleaveStrategy::FallbackDictionary => {
            let mut bases = Vec::with_capacity(dictionaries.len());
            let mut base = 0;
            for dictionary in &dictionaries {
                bases.push(base);
                base += dictionary.values().len();
            }
            let keys = remap_key_ranges(&dictionaries, ranges, len, |array, key| {
                K::Native::from_usize(bases[array] + key.as_usize())
                    .expect("key overflow should be checked by caller")
            });
            let all_values: Vec<&dyn Array> = dictionaries
                .iter()
                .map(|dictionary| dictionary.values().as_ref())
                .collect();
            let array = DictionaryArray::try_new(keys, concat(&all_values)?)?;
            Ok(Arc::new(array))
        }
    }
}

/// Copies the keys of the row ranges `ranges` of `dictionaries`, replacing each non-null key
/// with `remap` of its array and key
fn remap_key_ranges<K: ArrowDictionaryKeyType>(
    dictionaries: &[&DictionaryArray<K>],
    ranges: &[(usize, Range<usize>)],
    len: usize,
    remap: impl Fn(usize, K::Native) -> K::Native,
) -> PrimitiveArray<K> {
    let mut remapped = Vec::with_capacity(len);
    for (array, range) in ranges {
        let keys = dictionaries[*array].keys();
        let values = &keys.values()[range.clone()];
        match keys.nulls() {
            // A null key can hold any value, including one out of bounds
            Some(nulls) => remapped.extend(range.clone().zip(values).map(|(row, &key)| {
                if nulls.is_valid(row) {
                    remap(*array, key)
                } else {
                    K::Native::ZERO
                }
            })),
            None => remapped.extend(values.iter().map(|&key| remap(*array, key))),
        }
    }
    let keys: Vec<_> = dictionaries
        .iter()
        .map(|dictionary| dictionary.keys())
        .collect();
    PrimitiveArray::new(remapped.into(), range_nulls(&keys, ranges, len))
}

/// Interleaves the row ranges `ranges` of the run-end encoded arrays `values` as the parts
/// of the runs each range crosses, in one run where consecutive parts are of the same run.
fn interleave_run_ranges<R: RunEndIndexType>(
    values: &[&dyn Array],
    ranges: &[(usize, Range<usize>)],
    len: usize,
) -> Result<ArrayRef, ArrowError> {
    let runs: Vec<&RunArray<R>> = values.iter().map(|array| array.as_run::<R>()).collect();
    let mut starts = vec![Vec::new(); runs.len()];
    for (array, range) in ranges {
        starts[*array].push(R::Native::usize_as(range.start));
    }
    let mut physical_starts = runs
        .iter()
        .zip(&starts)
        .map(|(run, starts)| Ok(run.get_physical_indices(starts)?.into_iter()))
        .collect::<Result<Vec<_>, ArrowError>>()?;
    let mut run_ends = Vec::new();
    let mut run_ranges = Vec::with_capacity(ranges.len());
    let mut output_len = 0;
    let mut last_run = None;
    for (array, range) in ranges {
        let ends = runs[*array].run_ends();
        let mut physical = physical_starts[*array]
            .next()
            .expect("a physical index for each range");
        let mut start = range.start;
        while start < range.end {
            let end = (ends.values()[physical].as_usize() - ends.offset()).min(range.end);
            output_len += end - start;
            let run_end =
                R::Native::from_usize(output_len).ok_or(ArrowError::RunEndIndexOverflowError)?;
            match run_ends.last_mut() {
                Some(last) if last_run == Some((*array, physical)) => *last = run_end,
                _ => {
                    run_ends.push(run_end);
                    push_range(&mut run_ranges, *array, physical..physical + 1);
                    last_run = Some((*array, physical));
                }
            }
            start = end;
            physical += 1;
        }
    }
    debug_assert_eq!(output_len, len);
    let run_values: Vec<&dyn Array> = runs.iter().map(|run| run.values().as_ref()).collect();
    let run_values = interleave_ranges(&run_values, &run_ranges, run_ends.len())?;
    let run_ends = PrimitiveArray::<R>::from_iter_values(run_ends);
    Ok(Arc::new(RunArray::<R>::try_new(
        &run_ends,
        run_values.as_ref(),
    )?))
}

/// Copies the row ranges `ranges` of the primitive arrays `values`, `len` rows in all.
fn copy_primitive_ranges<T: ArrowPrimitiveType>(
    values: &[&dyn Array],
    ranges: &[(usize, Range<usize>)],
    len: usize,
) -> PrimitiveArray<T> {
    let arrays: Vec<&PrimitiveArray<T>> = values.iter().map(|array| array.as_primitive()).collect();
    let mut copied = Vec::with_capacity(len);
    for (array, range) in ranges {
        let source = arrays[*array].values();
        if range.len() == 1 {
            copied.push(source[range.start]);
        } else {
            copied.extend_from_slice(&source[range.clone()]);
        }
    }
    PrimitiveArray::<T>::new(copied.into(), range_nulls(values, ranges, len))
        .with_data_type(values[0].data_type().clone())
}

/// Copies the row ranges `ranges` of the byte arrays `values`, `len` rows in all, after
/// checking that their bytes fit the offset type.
fn copy_byte_ranges<T: ByteArrayType>(
    values: &[&dyn Array],
    ranges: &[(usize, Range<usize>)],
    len: usize,
) -> Result<ArrayRef, ArrowError> {
    let arrays: Vec<&GenericByteArray<T>> = values.iter().map(|array| array.as_bytes()).collect();
    let bytes = ranges
        .iter()
        .map(|(array, range)| {
            let offsets = arrays[*array].value_offsets();
            offsets[range.end].as_usize() - offsets[range.start].as_usize()
        })
        .sum();
    if T::Offset::from_usize(bytes).is_none() {
        return Err(ArrowError::OffsetOverflowError(bytes));
    }

    let mut offsets = Vec::with_capacity(len + 1);
    offsets.push(T::Offset::usize_as(0));
    let mut data = Vec::with_capacity(bytes);
    for (array, range) in ranges {
        let source = arrays[*array].value_offsets();
        let start = source[range.start].as_usize();
        let shift = data.len();
        offsets.extend(
            source[range.start + 1..=range.end]
                .iter()
                .map(|end| T::Offset::usize_as(shift + end.as_usize() - start)),
        );
        data.extend_from_slice(&arrays[*array].value_data()[start..source[range.end].as_usize()]);
    }

    let data = Buffer::from(data);
    let nulls = range_nulls(values, ranges, len);
    debug_assert!(offsets.windows(2).all(|pair| pair[0] <= pair[1]));
    debug_assert_eq!(data.len(), bytes);
    debug_assert!(nulls.as_ref().is_none_or(|n| n.len() + 1 == offsets.len()));
    // SAFETY: the offsets increase from 0 to `bytes`, which fits `T::Offset`, and delimit
    // values copied whole from valid arrays of the same type, one per row of `nulls`
    let offsets = unsafe { OffsetBuffer::new_unchecked(offsets.into()) };
    debug_assert!(T::validate(&offsets, &data).is_ok());
    // SAFETY: as above
    let array = unsafe { GenericByteArray::<T>::new_unchecked(offsets, data, nulls) };
    Ok(Arc::new(array))
}

/// Copies the row ranges `ranges` of `values` with [`MutableArrayData`].
fn copy_ranges(
    values: &[&dyn Array],
    ranges: &[(usize, Range<usize>)],
    capacities: Capacities,
) -> Result<ArrayRef, ArrowError> {
    let data: Vec<_> = values.iter().map(|array| array.to_data()).collect();
    let mut copied =
        MutableArrayData::try_with_capacities(data.iter().collect(), false, capacities)?;
    for (array, range) in ranges {
        copied.try_extend(*array, range.start, range.end)?;
    }
    Ok(make_array(copied.freeze()))
}

/// The validity of the row ranges `ranges` of `values`, `len` rows in all.
fn range_nulls<A: Array + ?Sized>(
    values: &[&A],
    ranges: &[(usize, Range<usize>)],
    len: usize,
) -> Option<NullBuffer> {
    if values.iter().all(|array| array.null_count() == 0) {
        return None;
    }
    let sources: Vec<Option<(&[u8], usize)>> = values
        .iter()
        .map(|array| array.nulls().map(|n| (n.validity(), n.offset())))
        .collect();
    let mut validity = BooleanBufferBuilder::new(len);
    for (array, range) in ranges {
        match sources[*array] {
            Some((bytes, offset)) => {
                validity.append_packed_range(offset + range.start..offset + range.end, bytes)
            }
            None => validity.append_n(range.len(), true),
        }
    }
    Some(NullBuffer::new(validity.finish()))
}

/// Fallback implementation of interleave using [`MutableArrayData`]
fn interleave_fallback(
    values: &[&dyn Array],
    indices: &[(usize, usize)],
) -> Result<ArrayRef, ArrowError> {
    let arrays: Vec<_> = values.iter().map(|x| x.to_data()).collect();
    let arrays: Vec<_> = arrays.iter().collect();
    let mut array_data = MutableArrayData::try_new(arrays, false, indices.len())?;

    let mut cur_array = indices[0].0;
    let mut start_row_idx = indices[0].1;
    let mut end_row_idx = start_row_idx + 1;

    for (array, row) in indices.iter().skip(1).copied() {
        if array == cur_array && row == end_row_idx {
            // subsequent row in same batch
            end_row_idx += 1;
            continue;
        }

        // emit current batch of rows for current buffer
        array_data.try_extend(cur_array, start_row_idx, end_row_idx)?;

        // start new batch of rows
        cur_array = array;
        start_row_idx = row;
        end_row_idx = start_row_idx + 1;
    }

    // emit final batch of rows
    array_data.try_extend(cur_array, start_row_idx, end_row_idx)?;
    Ok(make_array(array_data.freeze()))
}

/// Fallback implementation for interleaving dictionaries when it was determined
/// that the dictionary values should not be merged. This implementation concatenates
/// the value slices and recomputes the resulting dictionary keys.
///
/// # Panics
///
/// This function assumes that the combined dictionary values will not overflow the
/// key type. Callers must verify this condition [`should_merge_dictionary_values`]
/// before calling this function.
fn interleave_fallback_dictionary<K: ArrowDictionaryKeyType>(
    dictionaries: &[&DictionaryArray<K>],
    indices: &[(usize, usize)],
) -> Result<ArrayRef, ArrowError> {
    let relative_offsets: Vec<usize> = dictionaries
        .iter()
        .scan(0usize, |offset, dict| {
            let current = *offset;
            *offset += dict.values().len();
            Some(current)
        })
        .collect();
    let all_values: Vec<&dyn Array> = dictionaries.iter().map(|d| d.values().as_ref()).collect();
    let concatenated_values = concat(&all_values)?;

    let any_nulls = dictionaries.iter().any(|d| d.keys().nulls().is_some());
    let (new_keys, nulls) = if any_nulls {
        let mut has_nulls = false;
        let new_keys: Vec<K::Native> = indices
            .iter()
            .map(|(array, row)| {
                let old_keys = dictionaries[*array].keys();
                if old_keys.is_valid(*row) {
                    let old_key = old_keys.values()[*row].as_usize();
                    K::Native::from_usize(relative_offsets[*array] + old_key)
                        .expect("key overflow should be checked by caller")
                } else {
                    has_nulls = true;
                    K::Native::ZERO
                }
            })
            .collect();

        let nulls = if has_nulls {
            let null_buffer = BooleanBuffer::collect_bool(indices.len(), |i| {
                let (array, row) = indices[i];
                dictionaries[array].keys().is_valid(row)
            });
            Some(NullBuffer::new(null_buffer))
        } else {
            None
        };
        (new_keys, nulls)
    } else {
        let new_keys: Vec<K::Native> = indices
            .iter()
            .map(|(array, row)| {
                let old_key = dictionaries[*array].keys().values()[*row].as_usize();
                K::Native::from_usize(relative_offsets[*array] + old_key)
                    .expect("key overflow should be checked by caller")
            })
            .collect();
        (new_keys, None)
    };

    let keys_array = PrimitiveArray::<K>::new(new_keys.into(), nulls);
    // SAFETY: keys_array is constructed from a valid set of keys.
    let array = unsafe { DictionaryArray::new_unchecked(keys_array, concatenated_values) };
    Ok(Arc::new(array))
}

/// Interleave rows by index from multiple [`RecordBatch`] instances and return a new [`RecordBatch`].
///
/// This function will call [`interleave`] on each array of the [`RecordBatch`] instances and assemble a new [`RecordBatch`].
///
/// # Example
/// ```
/// # use std::sync::Arc;
/// # use arrow_array::{StringArray, Int32Array, RecordBatch, UInt32Array};
/// # use arrow_schema::{DataType, Field, Schema};
/// # use arrow_select::interleave::interleave_record_batch;
///
/// let schema = Arc::new(Schema::new(vec![
///     Field::new("a", DataType::Int32, true),
///     Field::new("b", DataType::Utf8, true),
/// ]));
///
/// let batch1 = RecordBatch::try_new(
///     schema.clone(),
///     vec![
///         Arc::new(Int32Array::from(vec![0, 1, 2])),
///         Arc::new(StringArray::from(vec!["a", "b", "c"])),
///     ],
/// ).unwrap();
///
/// let batch2 = RecordBatch::try_new(
///     schema.clone(),
///     vec![
///         Arc::new(Int32Array::from(vec![3, 4, 5])),
///         Arc::new(StringArray::from(vec!["d", "e", "f"])),
///     ],
/// ).unwrap();
///
/// let indices = vec![(0, 1), (1, 2), (0, 0), (1, 1)];
/// let interleaved = interleave_record_batch(&[&batch1, &batch2], &indices).unwrap();
///
/// let expected = RecordBatch::try_new(
///     schema,
///     vec![
///         Arc::new(Int32Array::from(vec![1, 5, 0, 4])),
///         Arc::new(StringArray::from(vec!["b", "f", "a", "e"])),
///     ],
/// ).unwrap();
/// assert_eq!(interleaved, expected);
/// ```
pub fn interleave_record_batch(
    record_batches: &[&RecordBatch],
    indices: &[(usize, usize)],
) -> Result<RecordBatch, ArrowError> {
    let Some(first) = record_batches.first() else {
        return Err(ArrowError::InvalidArgumentError(
            "interleave_record_batch requires input of at least one record batch".to_string(),
        ));
    };
    let schema = first.schema();
    let columns = (0..schema.fields().len())
        .map(|i| {
            let column_values: Vec<&dyn Array> = record_batches
                .iter()
                .map(|batch| batch.column(i).as_ref())
                .collect();
            interleave(&column_values, indices)
        })
        .collect::<Result<Vec<_>, _>>()?;
    // The row count is set explicitly so that a batch with no columns still
    // produces a batch with `indices.len()` rows, like `take_record_batch`.
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::new().with_row_count(Some(indices.len())),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int32RunArray;
    use arrow_array::builder::MapBuilder;
    use arrow_array::builder::StringBuilder;
    use arrow_array::builder::{
        BooleanBuilder, GenericListBuilder, Int32Builder, PrimitiveBuilder, PrimitiveRunBuilder,
        StringViewBuilder,
    };
    use arrow_array::types::{Decimal128Type, Int8Type, TimestampMicrosecondType};
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{Field, Schema, TimeUnit};

    #[test]
    fn test_primitive() {
        let a = Int32Array::from_iter_values([1, 2, 3, 4]);
        let b = Int32Array::from_iter_values([5, 6, 7]);
        let c = Int32Array::from_iter_values([8, 9, 10]);
        let values = interleave(&[&a, &b, &c], &[(0, 3), (0, 3), (2, 2), (2, 0), (1, 1)]).unwrap();
        let v = values.as_primitive::<Int32Type>();
        assert_eq!(v.values(), &[4, 4, 10, 8, 6]);
    }

    #[test]
    fn test_primitive_nulls() {
        let a = Int32Array::from_iter_values([1, 2, 3, 4]);
        let b = Int32Array::from_iter([Some(1), Some(4), None]);
        let values = interleave(&[&a, &b], &[(0, 1), (1, 2), (1, 2), (0, 3), (0, 2)]).unwrap();
        let v: Vec<_> = values.as_primitive::<Int32Type>().into_iter().collect();
        assert_eq!(&v, &[Some(2), None, None, Some(4), Some(3)])
    }

    #[test]
    fn test_primitive_nulls_sliced() {
        // Offset 1 is not byte aligned; reading `a`'s validity without it would flip every bit.
        let a = Int32Array::from(vec![Some(0), None, Some(2), None, Some(4)]).slice(1, 4);
        let b = Int32Array::from_iter_values([5, 6]);
        let values =
            interleave(&[&a, &b], &[(0, 0), (1, 0), (0, 1), (0, 2), (1, 1), (0, 3)]).unwrap();
        let v: Vec<_> = values.as_primitive::<Int32Type>().into_iter().collect();
        assert_eq!(&v, &[None, Some(5), Some(2), None, Some(6), Some(4)]);
    }

    #[test]
    fn test_interleave_boolean() {
        let a = BooleanArray::from(vec![Some(true), Some(false), None, Some(true)]);
        let b = BooleanArray::from(vec![Some(false), Some(true), Some(true), None]);

        let values = interleave(&[&a, &b], &[(0, 0), (1, 1), (0, 2), (1, 3), (1, 2)]).unwrap();

        let result = values.as_boolean();

        assert_eq!(
            result.iter().collect::<Vec<_>>(),
            vec![Some(true), Some(true), None, None, Some(true),]
        );
    }

    #[test]
    fn test_interleave_boolean_sliced() {
        let original = BooleanArray::from(vec![
            Some(false),
            Some(true),
            Some(false),
            Some(true),
            None,
            Some(false),
            Some(true),
        ]);

        let sliced_array = original.slice(1, 5);
        let sliced = sliced_array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        let other = BooleanArray::from(vec![Some(false), Some(false), Some(true)]);

        let values =
            interleave(&[sliced, &other], &[(0, 0), (1, 2), (0, 3), (0, 4), (1, 0)]).unwrap();

        let result = values.as_boolean();

        assert_eq!(
            result.iter().collect::<Vec<_>>(),
            vec![Some(true), Some(true), None, Some(false), Some(false),]
        );
    }

    #[test]
    fn test_interleave_boolean_fallback_matches_specialized() {
        let a = BooleanArray::from_iter(
            (0..1024).map(|i| if i % 10 == 0 { None } else { Some(i % 2 == 0) }),
        );
        let b = BooleanArray::from_iter((0..1024).map(|i| Some(i % 3 == 0)));

        let indices: Vec<_> = (0..1024).map(|i| (i % 2, (i * 37) % 1024)).collect();

        let values: [&dyn Array; 2] = [&a, &b];

        let specialized = interleave_boolean(&values, &indices).unwrap();
        let fallback = interleave_fallback(&values, &indices).unwrap();

        assert_eq!(specialized.as_ref(), fallback.as_ref());
    }

    #[test]
    fn test_primitive_empty() {
        let a = Int32Array::from_iter_values([1, 2, 3, 4]);
        let v = interleave(&[&a], &[]).unwrap();
        assert!(v.is_empty());
        assert_eq!(v.data_type(), &DataType::Int32);
    }

    #[test]
    fn test_strings() {
        let a = StringArray::from_iter_values(["a", "b", "c"]);
        let b = StringArray::from_iter_values(["hello", "world", "foo"]);
        let values = interleave(&[&a, &b], &[(0, 2), (0, 2), (1, 0), (1, 1), (0, 1)]).unwrap();
        let v = values.as_string::<i32>();
        let values: Vec<_> = v.into_iter().collect();
        assert_eq!(
            &values,
            &[
                Some("c"),
                Some("c"),
                Some("hello"),
                Some("world"),
                Some("b")
            ]
        )
    }

    #[test]
    fn test_interleave_dictionary() {
        let a = DictionaryArray::<Int32Type>::from_iter(["a", "b", "c", "a", "b"]);
        let b = DictionaryArray::<Int32Type>::from_iter(["a", "c", "a", "c", "a"]);

        // Should not recompute dictionary
        let values =
            interleave(&[&a, &b], &[(0, 2), (0, 2), (0, 2), (1, 0), (1, 1), (0, 1)]).unwrap();
        let v = values.as_dictionary::<Int32Type>();
        assert_eq!(v.values().len(), 5);

        let vc = v.downcast_dict::<StringArray>().unwrap();
        let collected: Vec<_> = vc.into_iter().map(Option::unwrap).collect();
        assert_eq!(&collected, &["c", "c", "c", "a", "c", "b"]);

        // Should recompute dictionary
        let values = interleave(&[&a, &b], &[(0, 2), (0, 2), (1, 1)]).unwrap();
        let v = values.as_dictionary::<Int32Type>();
        assert_eq!(v.values().len(), 1);

        let vc = v.downcast_dict::<StringArray>().unwrap();
        let collected: Vec<_> = vc.into_iter().map(Option::unwrap).collect();
        assert_eq!(&collected, &["c", "c", "c"]);
    }

    #[test]
    fn test_interleave_sparse_primitive_dictionaries_with_nulls() {
        let values_len = 2 * crate::dictionary::MAX_DENSE_MAPPING_VALUES_PER_ROW + 1;
        let last = values_len as i32 - 1;
        let make_dictionary = |offset, null_value, keys| {
            let values = Int32Array::from_iter(
                (0..values_len).map(|idx| (idx != null_value).then_some(offset + idx as i32)),
            );
            DictionaryArray::<Int32Type>::new(Int32Array::from(keys), Arc::new(values))
        };
        let a = make_dictionary(0, 1, vec![Some(last), None, Some(1)]);
        let b = make_dictionary(10_000, 2, vec![Some(2), Some(last - 1), None]);
        let indices = [(0, 2), (1, 0), (0, 0), (1, 2)];
        let masks = [
            BooleanBuffer::from_iter([true, false, true]),
            BooleanBuffer::from_iter([true, false, true]),
        ];

        let merged = merge_dictionary_values(&[&a, &b], Some(&masks), Some(&[2, 2])).unwrap();
        assert!(
            merged
                .key_mappings
                .iter()
                .all(|mapping| matches!(mapping, crate::dictionary::KeyMapping::Sparse(_)))
        );

        let result = interleave(&[&a, &b], &indices).unwrap();
        let actual = result
            .as_dictionary::<Int32Type>()
            .downcast_dict::<Int32Array>()
            .unwrap()
            .into_iter()
            .collect::<Vec<_>>();

        assert_eq!(actual, [None, None, Some(last), None]);
    }

    #[test]
    fn test_interleave_dictionary_nulls() {
        let input_1_keys = Int32Array::from_iter_values([0, 2, 1, 3]);
        let input_1_values = StringArray::from(vec![Some("foo"), None, Some("bar"), Some("fiz")]);
        let input_1 = DictionaryArray::new(input_1_keys, Arc::new(input_1_values));
        let input_2: DictionaryArray<Int32Type> = vec![None].into_iter().collect();

        let expected = vec![Some("fiz"), None, None, Some("foo")];

        let values = interleave(
            &[&input_1 as _, &input_2 as _],
            &[(0, 3), (0, 2), (1, 0), (0, 0)],
        )
        .unwrap();
        let dictionary = values.as_dictionary::<Int32Type>();
        let actual: Vec<Option<&str>> = dictionary
            .downcast_dict::<StringArray>()
            .unwrap()
            .into_iter()
            .collect();

        assert_eq!(actual, expected);
    }

    #[test]
    fn test_interleave_dictionary_reuses_shared_values() {
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(["a", "b", "c"]));
        let dict_a = DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![Some(0), None, Some(2)]),
            Arc::clone(&values),
        );
        let dict_b = DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![Some(1), Some(0)]),
            Arc::clone(&values),
        );

        let result = interleave(
            &[&dict_a, &dict_b],
            &[(0, 2), (1, 0), (0, 1), (1, 1), (0, 0)],
        )
        .unwrap();
        let result = result.as_dictionary::<Int32Type>();

        assert!(Arc::ptr_eq(result.values(), &values));
        assert_eq!(
            result.keys(),
            &Int32Array::from(vec![Some(2), Some(1), None, Some(0), Some(0)])
        );
    }

    #[test]
    fn test_interleave_dictionary_reuses_values_with_shared_buffers() {
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(["a", "b", "c"]));
        let dictionary = DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![Some(0), None, Some(2), Some(1)]),
            values,
        );
        // An `ArrayData` round trip wraps the same values buffers in a new `Arc`.
        let dict_a = make_array(dictionary.slice(0, 2).to_data());
        let dict_b = make_array(dictionary.slice(2, 2).to_data());

        let result = interleave(&[&dict_a, &dict_b], &[(0, 0), (1, 1), (0, 1), (1, 0)]).unwrap();
        let result = result.as_dictionary::<Int32Type>();

        assert!(Arc::ptr_eq(
            result.values(),
            dict_a.as_dictionary::<Int32Type>().values()
        ));
        assert_eq!(
            result.keys(),
            &Int32Array::from(vec![Some(0), Some(1), None, Some(2)])
        );
    }

    #[test]
    fn test_interleave_dictionary_values_with_different_nulls_are_not_shared() {
        let values = StringArray::from_iter_values(["a", "b", "c"]);
        // Same offsets and data buffers as `values`, but "b" is null.
        let values_with_null: ArrayRef = Arc::new(StringArray::new(
            values.offsets().clone(),
            values.values().clone(),
            Some(NullBuffer::from(&[true, false, true])),
        ));
        let dict_a = DictionaryArray::<Int32Type>::new(Int32Array::from(vec![1]), values_with_null);
        let dict_b = DictionaryArray::<Int32Type>::new(Int32Array::from(vec![1]), Arc::new(values));

        let result = interleave(&[&dict_a, &dict_b], &[(0, 0), (1, 0)]).unwrap();
        let result = result.as_dictionary::<Int32Type>();
        let strings: Vec<_> = result
            .downcast_dict::<StringArray>()
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(strings, vec![None, Some("b")]);
    }

    #[test]
    fn test_interleave_dictionary_reuses_primitive_values_with_shared_buffers() {
        let dictionary = DictionaryArray::<Int32Type>::new(
            Int32Array::from(vec![0, 2, 1]),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
        );
        let dict_a = make_array(dictionary.to_data());
        let dict_b = make_array(dictionary.to_data());

        let result = interleave(&[&dict_a, &dict_b], &[(1, 1), (0, 2)]).unwrap();
        let result = result.as_dictionary::<Int32Type>();

        assert!(Arc::ptr_eq(
            result.values(),
            dict_a.as_dictionary::<Int32Type>().values()
        ));
        assert_eq!(result.keys(), &Int32Array::from(vec![2, 1]));
    }

    #[test]
    fn test_interleave_dictionary_reuses_shared_view_values() {
        let values: ArrayRef = Arc::new(StringViewArray::from_iter_values(["a", "b", "c"]));
        let dictionary =
            DictionaryArray::<Int32Type>::new(Int32Array::from(vec![0, 2, 1]), Arc::clone(&values));

        let result = interleave(
            &[&dictionary.slice(0, 2), &dictionary.slice(1, 2)],
            &[(1, 1), (0, 0)],
        )
        .unwrap();
        let result = result.as_dictionary::<Int32Type>();

        assert!(Arc::ptr_eq(result.values(), &values));
        assert_eq!(result.keys(), &Int32Array::from(vec![1, 0]));
    }

    #[test]
    fn test_interleave_dictionary_empty_values() {
        let values: ArrayRef = Arc::new(StringArray::new_null(0));
        let dictionary =
            DictionaryArray::<Int8Type>::new(Int8Array::new_null(2), Arc::clone(&values));

        let result = interleave(&[&dictionary], &[(0, 1), (0, 0)]).unwrap();
        let result = result.as_dictionary::<Int8Type>();

        assert!(Arc::ptr_eq(result.values(), &values));
        assert_eq!(result.keys(), &Int8Array::new_null(2));
    }

    #[test]
    fn test_interleave_dictionary_shared_values_avoid_key_overflow() {
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..50).map(|i| format!("v{i}")),
        ));

        // Concatenating the three mappings would overflow Int8, but the shared
        // values mapping lets interleave keep the original keys.
        let dict1 = DictionaryArray::<Int8Type>::new(
            Int8Array::from_iter_values([0, 1, 2]),
            values.clone(),
        );
        let dict2 = DictionaryArray::<Int8Type>::new(
            Int8Array::from_iter_values([0, 1, 2]),
            values.clone(),
        );
        let dict3 =
            DictionaryArray::<Int8Type>::new(Int8Array::from_iter_values([49]), values.clone());

        let indices = &[(0, 0), (1, 0), (2, 0)];
        let result = interleave(&[&dict1, &dict2, &dict3], indices).unwrap();

        let dict_result = result.as_dictionary::<Int8Type>();
        let string_result: Vec<_> = dict_result
            .downcast_dict::<StringArray>()
            .unwrap()
            .into_iter()
            .map(|x| x.unwrap())
            .collect();
        assert_eq!(string_result, vec!["v0", "v0", "v49"]);
        assert!(Arc::ptr_eq(dict_result.values(), &values));
    }

    #[test]
    fn test_interleave_dictionary_distinct_values_overflow_returns_err() {
        let values_a: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..200).map(|i| format!("a{i}")),
        ));
        let values_b: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..200).map(|i| format!("b{i}")),
        ));
        let dict_a =
            DictionaryArray::<UInt8Type>::new(UInt8Array::from_iter_values(0..200), values_a);
        let dict_b =
            DictionaryArray::<UInt8Type>::new(UInt8Array::from_iter_values(0..200), values_b);
        let indices: Vec<_> = (0..200).flat_map(|i| [(0, i), (1, i)]).collect();

        let err = interleave(&[&dict_a, &dict_b], &indices).unwrap_err();
        assert!(matches!(err, ArrowError::DictionaryKeyOverflowError));
    }

    fn test_interleave_lists<O: OffsetSizeTrait>() {
        // [[1, 2], null, [3]]
        let mut a = GenericListBuilder::<O, _>::new(Int32Builder::new());
        a.values().append_value(1);
        a.values().append_value(2);
        a.append(true);
        a.append(false);
        a.values().append_value(3);
        a.append(true);
        let a = a.finish();

        // [[4], null, [5, 6, null]]
        let mut b = GenericListBuilder::<O, _>::new(Int32Builder::new());
        b.values().append_value(4);
        b.append(true);
        b.append(false);
        b.values().append_value(5);
        b.values().append_value(6);
        b.values().append_null();
        b.append(true);
        let b = b.finish();

        let values = interleave(&[&a, &b], &[(0, 2), (0, 1), (1, 0), (1, 2), (1, 1)]).unwrap();
        let v = values
            .as_any()
            .downcast_ref::<GenericListArray<O>>()
            .unwrap();

        // [[3], null, [4], [5, 6, null], null]
        let mut expected = GenericListBuilder::<O, _>::new(Int32Builder::new());
        expected.values().append_value(3);
        expected.append(true);
        expected.append(false);
        expected.values().append_value(4);
        expected.append(true);
        expected.values().append_value(5);
        expected.values().append_value(6);
        expected.values().append_null();
        expected.append(true);
        expected.append(false);
        let expected = expected.finish();

        assert_eq!(v, &expected);
    }

    #[test]
    fn test_lists() {
        test_interleave_lists::<i32>();
    }

    #[test]
    fn test_large_lists() {
        test_interleave_lists::<i64>();
    }

    /// One list slot in a `List<Primitive>` fixture: `None` is a null slot,
    /// `Some(items)` is a list whose items may individually be null.
    type ListRow<T> = Option<Vec<Option<<T as ArrowPrimitiveType>::Native>>>;

    /// Build a `List<Primitive>` from row fixtures. The primitive child carries
    /// `data_type` (e.g. its Decimal scale or timezone).
    fn list_of_primitive<O: OffsetSizeTrait, T: ArrowPrimitiveType>(
        data_type: &DataType,
        rows: &[ListRow<T>],
    ) -> GenericListArray<O> {
        let mut builder = GenericListBuilder::<O, _>::new(
            PrimitiveBuilder::<T>::new().with_data_type(data_type.clone()),
        );
        for row in rows {
            match row {
                Some(items) => {
                    items
                        .iter()
                        .for_each(|v| builder.values().append_option(*v));
                    builder.append(true);
                }
                None => builder.append(false),
            }
        }
        builder.finish()
    }

    /// Interleave list fixtures and assert both the result and that the
    /// interleaved primitive child preserves the parameterized `data_type`.
    fn check_interleave_list_primitive<O: OffsetSizeTrait, T: ArrowPrimitiveType>(
        data_type: &DataType,
        inputs: &[&[ListRow<T>]],
        indices: &[(usize, usize)],
        expected: &[ListRow<T>],
    ) {
        let arrays: Vec<_> = inputs
            .iter()
            .map(|rows| list_of_primitive::<O, T>(data_type, rows))
            .collect();
        let refs: Vec<&dyn Array> = arrays.iter().map(|a| a as &dyn Array).collect();

        let values = interleave(&refs, indices).unwrap();
        let v = values
            .as_any()
            .downcast_ref::<GenericListArray<O>>()
            .unwrap();

        assert_eq!(v, &list_of_primitive::<O, T>(data_type, expected));
        // The child's logical type (Decimal precision/scale, Timestamp timezone)
        // must be preserved, not reset to the primitive's default.
        assert_eq!(v.values().data_type(), data_type);
    }

    fn test_interleave_lists_decimal<O: OffsetSizeTrait>() {
        // List<Decimal128(20, 3)>, exercising child-element nulls and null slots.
        check_interleave_list_primitive::<O, Decimal128Type>(
            &DataType::Decimal128(20, 3),
            &[
                &[
                    Some(vec![Some(1), Some(2)]),
                    None,
                    Some(vec![Some(3), None]),
                ], // a
                &[Some(vec![Some(4)]), Some(vec![Some(5), Some(6)])], // b
            ],
            &[(0, 2), (0, 1), (1, 0), (1, 1)],
            &[
                Some(vec![Some(3), None]),
                None,
                Some(vec![Some(4)]),
                Some(vec![Some(5), Some(6)]),
            ],
        );
    }

    #[test]
    fn test_lists_decimal() {
        test_interleave_lists_decimal::<i32>();
        test_interleave_lists_decimal::<i64>();
    }

    fn test_interleave_lists_timestamp_tz<O: OffsetSizeTrait>() {
        // List<Timestamp(Microsecond, "+08:00")>, checking the timezone survives.
        check_interleave_list_primitive::<O, TimestampMicrosecondType>(
            &DataType::Timestamp(TimeUnit::Microsecond, Some("+08:00".into())),
            &[&[Some(vec![Some(1), Some(2)]), Some(vec![Some(3)])]],
            &[(0, 1), (0, 0)],
            &[Some(vec![Some(3)]), Some(vec![Some(1), Some(2)])],
        );
    }

    #[test]
    fn test_lists_timestamp_tz() {
        test_interleave_lists_timestamp_tz::<i32>();
        test_interleave_lists_timestamp_tz::<i64>();
    }

    fn test_interleave_list_views<O: OffsetSizeTrait>() {
        // [[1, 2], null, [3]]
        let mut a = GenericListBuilder::<O, _>::new(Int32Builder::new());
        a.values().append_value(1);
        a.values().append_value(2);
        a.append(true);
        a.append(false);
        a.values().append_value(3);
        a.append(true);
        let a: GenericListViewArray<O> = a.finish().into();

        // [[4], null, [5, 6, null]]
        let mut b = GenericListBuilder::<O, _>::new(Int32Builder::new());
        b.values().append_value(4);
        b.append(true);
        b.append(false);
        b.values().append_value(5);
        b.values().append_value(6);
        b.values().append_null();
        b.append(true);
        let b: GenericListViewArray<O> = b.finish().into();

        let values = interleave(&[&a, &b], &[(0, 2), (0, 1), (1, 0), (1, 2), (1, 1)]).unwrap();
        let v = values
            .as_any()
            .downcast_ref::<GenericListViewArray<O>>()
            .unwrap();

        // [[3], null, [4], [5, 6, null], null]
        let mut expected = GenericListBuilder::<O, _>::new(Int32Builder::new());
        expected.values().append_value(3);
        expected.append(true);
        expected.append(false);
        expected.values().append_value(4);
        expected.append(true);
        expected.values().append_value(5);
        expected.values().append_value(6);
        expected.values().append_null();
        expected.append(true);
        expected.append(false);
        let expected: GenericListViewArray<O> = expected.finish().into();

        assert_eq!(v, &expected);
    }

    #[test]
    fn test_list_views() {
        test_interleave_list_views::<i32>();
    }

    #[test]
    fn test_large_list_views() {
        test_interleave_list_views::<i64>();
    }

    #[test]
    fn test_interleave_list_view_overlapping() {
        let field = Arc::new(Field::new_list_field(DataType::Int64, false));

        // lv_a: 10 rows, two groups of 5 sharing the same backing elements.
        //   rows 0-4 → offset 0, size 5 → [0,1,2,3,4]
        //   rows 5-9 → offset 5, size 5 → [5,6,7,8,9]
        let lv_a = ListViewArray::new(
            Arc::clone(&field),
            ScalarBuffer::from(vec![0i32, 0, 0, 0, 0, 5, 5, 5, 5, 5]),
            ScalarBuffer::from(vec![5i32; 10]),
            Arc::new(Int64Array::from_iter_values(0..10)),
            None,
        );

        // lv_b: 8 rows, two groups of 4 sharing the same backing elements.
        //   rows 0-3 → offset 0, size 3 → [100,101,102]
        //   rows 4-7 → offset 3, size 3 → [103,104,105]
        let lv_b = ListViewArray::new(
            Arc::clone(&field),
            ScalarBuffer::from(vec![0i32, 0, 0, 0, 3, 3, 3, 3]),
            ScalarBuffer::from(vec![3i32; 8]),
            Arc::new(Int64Array::from_iter_values(100..106)),
            None,
        );

        let indices: Vec<(usize, usize)> = vec![
            (0, 0),
            (1, 0),
            (0, 5),
            (1, 4),
            (0, 1),
            (1, 1),
            (0, 6),
            (1, 5),
        ];
        let result = interleave(&[&lv_a as &dyn Array, &lv_b as &dyn Array], &indices).unwrap();
        result
            .to_data()
            .validate_full()
            .expect("result must be valid");

        let result_lv = result.as_list_view::<i32>();
        assert_eq!(result_lv.len(), 8);
        assert_eq!(
            result_lv.value(0).as_primitive::<Int64Type>().values(),
            &[0, 1, 2, 3, 4]
        );
        assert_eq!(
            result_lv.value(1).as_primitive::<Int64Type>().values(),
            &[100, 101, 102]
        );
        assert_eq!(
            result_lv.value(2).as_primitive::<Int64Type>().values(),
            &[5, 6, 7, 8, 9]
        );
        assert_eq!(
            result_lv.value(3).as_primitive::<Int64Type>().values(),
            &[103, 104, 105]
        );

        // Backing elements = sum of source arrays (10 + 6 = 16), not per-row
        // expansion (8 rows × avg ~4 = 32). Overlapping sharing is preserved.
        let total_input_elements = lv_a.values().len() + lv_b.values().len();
        assert_eq!(result_lv.values().len(), total_input_elements);
    }

    #[test]
    fn test_struct_without_nulls() {
        let fields = Fields::from(vec![
            Field::new("number_col", DataType::Int32, false),
            Field::new("string_col", DataType::Utf8, false),
        ]);
        let a = {
            let number_col = Int32Array::from_iter_values([1, 2, 3, 4]);
            let string_col = StringArray::from_iter_values(["a", "b", "c", "d"]);

            StructArray::try_new(
                fields.clone(),
                vec![Arc::new(number_col), Arc::new(string_col)],
                None,
            )
            .unwrap()
        };

        let b = {
            let number_col = Int32Array::from_iter_values([5, 6, 7]);
            let string_col = StringArray::from_iter_values(["hello", "world", "foo"]);

            StructArray::try_new(
                fields.clone(),
                vec![Arc::new(number_col), Arc::new(string_col)],
                None,
            )
            .unwrap()
        };

        let c = {
            let number_col = Int32Array::from_iter_values([8, 9, 10]);
            let string_col = StringArray::from_iter_values(["x", "y", "z"]);

            StructArray::try_new(
                fields.clone(),
                vec![Arc::new(number_col), Arc::new(string_col)],
                None,
            )
            .unwrap()
        };

        let values = interleave(&[&a, &b, &c], &[(0, 3), (0, 3), (2, 2), (2, 0), (1, 1)]).unwrap();
        let values_struct = values.as_struct();
        assert_eq!(values_struct.data_type(), &DataType::Struct(fields));
        assert_eq!(values_struct.null_count(), 0);

        let values_number = values_struct.column(0).as_primitive::<Int32Type>();
        assert_eq!(values_number.values(), &[4, 4, 10, 8, 6]);
        let values_string = values_struct.column(1).as_string::<i32>();
        let values_string: Vec<_> = values_string.into_iter().collect();
        assert_eq!(
            &values_string,
            &[Some("d"), Some("d"), Some("z"), Some("x"), Some("world")]
        );
    }

    #[test]
    fn test_struct_with_nulls_in_values() {
        let fields = Fields::from(vec![
            Field::new("number_col", DataType::Int32, true),
            Field::new("string_col", DataType::Utf8, true),
        ]);
        let a = {
            let number_col = Int32Array::from_iter_values([1, 2, 3, 4]);
            let string_col = StringArray::from_iter_values(["a", "b", "c", "d"]);

            StructArray::try_new(
                fields.clone(),
                vec![Arc::new(number_col), Arc::new(string_col)],
                None,
            )
            .unwrap()
        };

        let b = {
            let number_col = Int32Array::from_iter([Some(1), Some(4), None]);
            let string_col = StringArray::from(vec![Some("hello"), None, Some("foo")]);

            StructArray::try_new(
                fields.clone(),
                vec![Arc::new(number_col), Arc::new(string_col)],
                None,
            )
            .unwrap()
        };

        let values = interleave(&[&a, &b], &[(0, 1), (1, 2), (1, 2), (0, 3), (1, 1)]).unwrap();
        let values_struct = values.as_struct();
        assert_eq!(values_struct.data_type(), &DataType::Struct(fields));

        // The struct itself has no nulls, but the values do
        assert_eq!(values_struct.null_count(), 0);

        let values_number: Vec<_> = values_struct
            .column(0)
            .as_primitive::<Int32Type>()
            .into_iter()
            .collect();
        assert_eq!(values_number, &[Some(2), None, None, Some(4), Some(4)]);

        let values_string = values_struct.column(1).as_string::<i32>();
        let values_string: Vec<_> = values_string.into_iter().collect();
        assert_eq!(
            &values_string,
            &[Some("b"), Some("foo"), Some("foo"), Some("d"), None]
        );
    }

    #[test]
    fn test_struct_with_nulls() {
        let fields = Fields::from(vec![
            Field::new("number_col", DataType::Int32, false),
            Field::new("string_col", DataType::Utf8, false),
        ]);
        let a = {
            let number_col = Int32Array::from_iter_values([1, 2, 3, 4]);
            let string_col = StringArray::from_iter_values(["a", "b", "c", "d"]);

            StructArray::try_new(
                fields.clone(),
                vec![Arc::new(number_col), Arc::new(string_col)],
                None,
            )
            .unwrap()
        };

        let b = {
            let number_col = Int32Array::from_iter_values([5, 6, 7]);
            let string_col = StringArray::from_iter_values(["hello", "world", "foo"]);

            StructArray::try_new(
                fields.clone(),
                vec![Arc::new(number_col), Arc::new(string_col)],
                Some(NullBuffer::from(&[true, false, true])),
            )
            .unwrap()
        };

        let c = {
            let number_col = Int32Array::from_iter_values([8, 9, 10]);
            let string_col = StringArray::from_iter_values(["x", "y", "z"]);

            StructArray::try_new(
                fields.clone(),
                vec![Arc::new(number_col), Arc::new(string_col)],
                None,
            )
            .unwrap()
        };

        let values = interleave(&[&a, &b, &c], &[(0, 3), (0, 3), (2, 2), (1, 1), (2, 0)]).unwrap();
        let values_struct = values.as_struct();
        assert_eq!(values_struct.data_type(), &DataType::Struct(fields));

        let validity: Vec<bool> = {
            let null_buffer = values_struct.nulls().expect("should_have_nulls");

            null_buffer.iter().collect()
        };
        assert_eq!(validity, &[true, true, true, false, true]);
        let values_number = values_struct.column(0).as_primitive::<Int32Type>();
        assert_eq!(values_number.values(), &[4, 4, 10, 6, 8]);
        let values_string = values_struct.column(1).as_string::<i32>();
        let values_string: Vec<_> = values_string.into_iter().collect();
        assert_eq!(
            &values_string,
            &[Some("d"), Some("d"), Some("z"), Some("world"), Some("x"),]
        );
    }

    #[test]
    fn test_struct_empty() {
        let fields = Fields::from(vec![
            Field::new("number_col", DataType::Int32, false),
            Field::new("string_col", DataType::Utf8, false),
        ]);
        let a = {
            let number_col = Int32Array::from_iter_values([1, 2, 3, 4]);
            let string_col = StringArray::from_iter_values(["a", "b", "c", "d"]);

            StructArray::try_new(
                fields.clone(),
                vec![Arc::new(number_col), Arc::new(string_col)],
                None,
            )
            .unwrap()
        };
        let v = interleave(&[&a], &[]).unwrap();
        assert!(v.is_empty());
        assert_eq!(v.data_type(), &DataType::Struct(fields));
    }

    #[test]
    fn interleave_sparse_nulls() {
        let values = StringArray::from_iter_values((0..100).map(|x| x.to_string()));
        let keys = Int32Array::from_iter_values(0..10);
        let dict_a = DictionaryArray::new(keys, Arc::new(values));
        let values = StringArray::new_null(0);
        let keys = Int32Array::new_null(10);
        let dict_b = DictionaryArray::new(keys, Arc::new(values));

        let indices = &[(0, 0), (0, 1), (0, 2), (1, 0)];
        let array = interleave(&[&dict_a, &dict_b], indices).unwrap();

        let expected =
            DictionaryArray::<Int32Type>::from_iter(vec![Some("0"), Some("1"), Some("2"), None]);
        assert_eq!(array.as_ref(), &expected)
    }

    #[test]
    fn test_interleave_views() {
        let values = StringArray::from_iter_values([
            "hello",
            "world_long_string_not_inlined",
            "foo",
            "bar",
            "baz",
        ]);
        let view_a = StringViewArray::from(&values);

        let values = StringArray::from_iter_values([
            "test",
            "data",
            "more_long_string_not_inlined",
            "views",
            "here",
        ]);
        let view_b = StringViewArray::from(&values);

        let indices = &[
            (0, 2), // "foo"
            (1, 0), // "test"
            (0, 4), // "baz"
            (1, 3), // "views"
            (0, 1), // "world_long_string_not_inlined"
        ];

        // Test specialized implementation
        let values = interleave(&[&view_a, &view_b], indices).unwrap();
        let result = values.as_string_view();
        assert_eq!(result.data_buffers().len(), 1);

        let fallback = interleave_fallback(&[&view_a, &view_b], indices).unwrap();
        let fallback_result = fallback.as_string_view();
        // note that fallback_result has 2 buffers, but only one long enough string to warrant a buffer
        assert_eq!(fallback_result.data_buffers().len(), 2);

        // Convert to strings for easier assertion
        let collected: Vec<_> = result.iter().map(|x| x.map(|s| s.to_string())).collect();

        let fallback_collected: Vec<_> = fallback_result
            .iter()
            .map(|x| x.map(|s| s.to_string()))
            .collect();

        assert_eq!(&collected, &fallback_collected);

        assert_eq!(
            &collected,
            &[
                Some("foo".to_string()),
                Some("test".to_string()),
                Some("baz".to_string()),
                Some("views".to_string()),
                Some("world_long_string_not_inlined".to_string()),
            ]
        );
    }

    #[test]
    fn test_interleave_views_with_nulls() {
        let values = StringArray::from_iter([
            Some("hello"),
            None,
            Some("foo_long_string_not_inlined"),
            Some("bar"),
            None,
        ]);
        let view_a = StringViewArray::from(&values);

        let values = StringArray::from_iter([
            Some("test"),
            Some("data_long_string_not_inlined"),
            None,
            None,
            Some("here"),
        ]);
        let view_b = StringViewArray::from(&values);

        let indices = &[
            (0, 1), // null
            (1, 2), // null
            (0, 2), // "foo_long_string_not_inlined"
            (1, 3), // null
            (0, 4), // null
        ];

        // Test specialized implementation
        let values = interleave(&[&view_a, &view_b], indices).unwrap();
        let result = values.as_string_view();
        assert_eq!(result.data_buffers().len(), 1);

        let fallback = interleave_fallback(&[&view_a, &view_b], indices).unwrap();
        let fallback_result = fallback.as_string_view();

        // Convert to strings for easier assertion
        let collected: Vec<_> = result.iter().map(|x| x.map(|s| s.to_string())).collect();

        let fallback_collected: Vec<_> = fallback_result
            .iter()
            .map(|x| x.map(|s| s.to_string()))
            .collect();

        assert_eq!(&collected, &fallback_collected);

        assert_eq!(
            &collected,
            &[
                None,
                None,
                Some("foo_long_string_not_inlined".to_string()),
                None,
                None,
            ]
        );
    }

    #[test]
    fn test_interleave_views_shared_buffers() {
        let long = |i: usize| format!("long_string_not_inlined_{i}");
        let base = StringViewArray::from_iter_values((0..10).map(long));
        assert_eq!(base.data_buffers().len(), 1);

        // Slices share the same buffers
        let a = base.slice(0, 5);
        let b = base.slice(5, 5);
        // A distinct buffer list containing the same underlying buffer
        let c = StringViewArray::try_new(base.views().clone(), base.data_buffers().to_vec(), None)
            .unwrap();

        let indices = &[(0, 1), (1, 2), (2, 3), (0, 4), (1, 0), (2, 9)];
        let values = interleave(&[&a, &b, &c], indices).unwrap();
        let result = values.as_string_view();
        assert_eq!(result.data_buffers().len(), 1);

        let expected: Vec<_> = [1, 7, 3, 4, 5, 9].into_iter().map(long).collect();
        let actual: Vec<_> = result.iter().map(|x| x.unwrap().to_string()).collect();
        assert_eq!(actual, expected);

        // Many slices, exceeding the linear scan threshold
        let slices: Vec<_> = (0..40).map(|i| base.slice(i % 10, 1)).collect();
        let arrays: Vec<&dyn Array> = slices.iter().map(|x| x as &dyn Array).collect();
        let indices: Vec<_> = (0..40).rev().map(|i| (i, 0)).collect();
        let values = interleave(&arrays, &indices).unwrap();
        let result = values.as_string_view();
        assert_eq!(result.data_buffers().len(), 1);

        let expected: Vec<_> = (0..40).rev().map(|i| long(i % 10)).collect();
        let actual: Vec<_> = result.iter().map(|x| x.unwrap().to_string()).collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_interleave_views_multiple_buffers() {
        let str1 = "very_long_string_from_first_buffer".as_bytes();
        let str2 = "very_long_string_from_second_buffer".as_bytes();
        let buffer1 = str1.to_vec().into();
        let buffer2 = str2.to_vec().into();

        let view1 = ByteView::new(str1.len() as u32, &str1[..4])
            .with_buffer_index(0)
            .with_offset(0)
            .as_u128();
        let view2 = ByteView::new(str2.len() as u32, &str2[..4])
            .with_buffer_index(1)
            .with_offset(0)
            .as_u128();
        let view_a =
            StringViewArray::try_new(vec![view1, view2].into(), vec![buffer1, buffer2], None)
                .unwrap();

        let str3 = "another_very_long_string_buffer_three".as_bytes();
        let str4 = "different_long_string_in_buffer_four".as_bytes();
        let buffer3 = str3.to_vec().into();
        let buffer4 = str4.to_vec().into();

        let view3 = ByteView::new(str3.len() as u32, &str3[..4])
            .with_buffer_index(0)
            .with_offset(0)
            .as_u128();
        let view4 = ByteView::new(str4.len() as u32, &str4[..4])
            .with_buffer_index(1)
            .with_offset(0)
            .as_u128();
        let view_b =
            StringViewArray::try_new(vec![view3, view4].into(), vec![buffer3, buffer4], None)
                .unwrap();

        let indices = &[
            (0, 0), // String from first buffer of array A
            (1, 0), // String from first buffer of array B
            (0, 1), // String from second buffer of array A
            (1, 1), // String from second buffer of array B
            (0, 0), // String from first buffer of array A again
            (1, 1), // String from second buffer of array B again
        ];

        // Test interleave
        let values = interleave(&[&view_a, &view_b], indices).unwrap();
        let result = values.as_string_view();

        assert_eq!(
            result.data_buffers().len(),
            4,
            "Expected four buffers (two from each input array)"
        );

        let result_strings: Vec<_> = result.iter().map(|x| x.map(|s| s.to_string())).collect();
        assert_eq!(
            result_strings,
            vec![
                Some("very_long_string_from_first_buffer".to_string()),
                Some("another_very_long_string_buffer_three".to_string()),
                Some("very_long_string_from_second_buffer".to_string()),
                Some("different_long_string_in_buffer_four".to_string()),
                Some("very_long_string_from_first_buffer".to_string()),
                Some("different_long_string_in_buffer_four".to_string()),
            ]
        );

        let views = result.views();
        let buffer_indices: Vec<_> = views
            .iter()
            .map(|raw_view| ByteView::from(*raw_view).buffer_index)
            .collect();

        assert_eq!(
            buffer_indices,
            vec![
                0, // First buffer from array A
                1, // First buffer from array B
                2, // Second buffer from array A
                3, // Second buffer from array B
                0, // First buffer from array A (reused)
                3, // Second buffer from array B (reused)
            ]
        );
    }

    #[test]
    fn test_interleave_run_end_encoded_primitive() {
        let mut builder = PrimitiveRunBuilder::<Int32Type, Int32Type>::new();
        builder.extend([1, 1, 2, 2, 2, 3].into_iter().map(Some));
        let a = builder.finish();

        let mut builder = PrimitiveRunBuilder::<Int32Type, Int32Type>::new();
        builder.extend([4, 5, 5, 6, 6, 6].into_iter().map(Some));
        let b = builder.finish();

        let indices = &[(0, 1), (1, 0), (0, 4), (1, 2), (0, 5)];
        let result = interleave(&[&a, &b], indices).unwrap();

        // The result should be a RunEndEncoded array
        assert!(matches!(result.data_type(), DataType::RunEndEncoded(_, _)));

        // Cast to RunArray to access values
        let result_run_array: &Int32RunArray = result.as_any().downcast_ref().unwrap();

        // Verify the logical values by accessing the logical array directly
        let expected = vec![1, 4, 2, 5, 3];
        let mut actual = Vec::new();
        for i in 0..result_run_array.len() {
            let physical_idx = result_run_array.get_physical_index(i);
            let value = result_run_array
                .values()
                .as_primitive::<Int32Type>()
                .value(physical_idx);
            actual.push(value);
        }
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_interleave_run_end_index_overflow() {
        let array = RunArray::<Int16Type>::try_new(
            &Int16Array::from(vec![20_000]),
            &Int32Array::from(vec![7]),
        )
        .unwrap();
        let indices = vec![(0, 0); 40_000];

        let err = interleave(&[&array], &indices).unwrap_err();
        assert!(
            matches!(err, ArrowError::RunEndIndexOverflowError),
            "{err:?}"
        );
    }

    #[test]
    fn test_interleave_run_end_encoded_sliced() {
        let mut builder = PrimitiveRunBuilder::<Int32Type, Int32Type>::new();
        builder.extend([1, 1, 2, 2, 2, 3].into_iter().map(Some));
        let a = builder.finish();
        let a = a.slice(2, 3); // [2, 2, 2]

        let mut builder = PrimitiveRunBuilder::<Int32Type, Int32Type>::new();
        builder.extend([4, 5, 5, 6, 6, 6].into_iter().map(Some));
        let b = builder.finish();
        let b = b.slice(1, 3); // [5, 5, 6]

        let indices = &[(0, 1), (1, 0), (0, 2), (1, 1), (1, 2)];
        let result = interleave(&[&a, &b], indices).unwrap();

        let result = result.as_run::<Int32Type>();
        let result = result.downcast::<Int32Array>().unwrap();

        let expected = vec![2, 5, 2, 5, 6];
        let actual = result.into_iter().flatten().collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_interleave_run_end_encoded_string() {
        let a: Int32RunArray = vec!["hello", "hello", "world", "world", "foo"]
            .into_iter()
            .collect();
        let b: Int32RunArray = vec!["bar", "baz", "baz", "qux"].into_iter().collect();

        let indices = &[(0, 0), (1, 1), (0, 3), (1, 3), (0, 4)];
        let result = interleave(&[&a, &b], indices).unwrap();

        // The result should be a RunEndEncoded array
        assert!(matches!(result.data_type(), DataType::RunEndEncoded(_, _)));

        // Cast to RunArray to access values
        let result_run_array: &Int32RunArray = result.as_any().downcast_ref().unwrap();

        // Verify the logical values by accessing the logical array directly
        let expected = vec!["hello", "baz", "world", "qux", "foo"];
        let mut actual = Vec::new();
        for i in 0..result_run_array.len() {
            let physical_idx = result_run_array.get_physical_index(i);
            let value = result_run_array
                .values()
                .as_string::<i32>()
                .value(physical_idx);
            actual.push(value);
        }
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_interleave_run_end_encoded_with_nulls() {
        let a: Int32RunArray = vec![Some("a"), Some("a"), None, None, Some("b")]
            .into_iter()
            .collect();
        let b: Int32RunArray = vec![None, Some("c"), Some("c"), Some("d")]
            .into_iter()
            .collect();

        let indices = &[(0, 1), (1, 0), (0, 2), (1, 3), (0, 4)];
        let result = interleave(&[&a, &b], indices).unwrap();

        // The result should be a RunEndEncoded array
        assert!(matches!(result.data_type(), DataType::RunEndEncoded(_, _)));

        // Cast to RunArray to access values
        let result_run_array: &Int32RunArray = result.as_any().downcast_ref().unwrap();

        // Verify the logical values by accessing the logical array directly
        let expected = vec![Some("a"), None, None, Some("d"), Some("b")];
        let mut actual = Vec::new();
        for i in 0..result_run_array.len() {
            let physical_idx = result_run_array.get_physical_index(i);
            if result_run_array.values().is_null(physical_idx) {
                actual.push(None);
            } else {
                let value = result_run_array
                    .values()
                    .as_string::<i32>()
                    .value(physical_idx);
                actual.push(Some(value));
            }
        }
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_interleave_run_end_encoded_different_run_types() {
        let mut builder = PrimitiveRunBuilder::<Int16Type, Int32Type>::new();
        builder.extend([1, 1, 2, 3, 3].into_iter().map(Some));
        let a = builder.finish();

        let mut builder = PrimitiveRunBuilder::<Int16Type, Int32Type>::new();
        builder.extend([4, 5, 5, 6].into_iter().map(Some));
        let b = builder.finish();

        let indices = &[(0, 0), (1, 1), (0, 3), (1, 3)];
        let result = interleave(&[&a, &b], indices).unwrap();

        // The result should be a RunEndEncoded array
        assert!(matches!(result.data_type(), DataType::RunEndEncoded(_, _)));

        // Cast to RunArray to access values
        let result_run_array: &RunArray<Int16Type> = result.as_any().downcast_ref().unwrap();

        // Verify the logical values by accessing the logical array directly
        let expected = vec![1, 5, 3, 6];
        let mut actual = Vec::new();
        for i in 0..result_run_array.len() {
            let physical_idx = result_run_array.get_physical_index(i);
            let value = result_run_array
                .values()
                .as_primitive::<Int32Type>()
                .value(physical_idx);
            actual.push(value);
        }
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_interleave_run_end_encoded_mixed_run_lengths() {
        let mut builder = PrimitiveRunBuilder::<Int64Type, Int32Type>::new();
        builder.extend([1, 2, 2, 2, 2, 3, 3, 4].into_iter().map(Some));
        let a = builder.finish();

        let mut builder = PrimitiveRunBuilder::<Int64Type, Int32Type>::new();
        builder.extend([5, 5, 5, 6, 7, 7, 8, 8].into_iter().map(Some));
        let b = builder.finish();

        let indices = &[
            (0, 0), // 1
            (1, 2), // 5
            (0, 3), // 2
            (1, 3), // 6
            (0, 6), // 3
            (1, 6), // 8
            (0, 7), // 4
            (1, 4), // 7
        ];
        let result = interleave(&[&a, &b], indices).unwrap();

        // The result should be a RunEndEncoded array
        assert!(matches!(result.data_type(), DataType::RunEndEncoded(_, _)));

        // Cast to RunArray to access values
        let result_run_array: &RunArray<Int64Type> = result.as_any().downcast_ref().unwrap();

        // Verify the logical values by accessing the logical array directly
        let expected = vec![1, 5, 2, 6, 3, 8, 4, 7];
        let mut actual = Vec::new();
        for i in 0..result_run_array.len() {
            let physical_idx = result_run_array.get_physical_index(i);
            let value = result_run_array
                .values()
                .as_primitive::<Int32Type>()
                .value(physical_idx);
            actual.push(value);
        }
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_interleave_run_end_encoded_empty_runs() {
        let mut builder = PrimitiveRunBuilder::<Int32Type, Int32Type>::new();
        builder.extend(std::iter::once(Some(1)));
        let a = builder.finish();

        let mut builder = PrimitiveRunBuilder::<Int32Type, Int32Type>::new();
        builder.extend([2, 2, 2].into_iter().map(Some));
        let b = builder.finish();

        let indices = &[(0, 0), (1, 1), (1, 2)];
        let result = interleave(&[&a, &b], indices).unwrap();

        // The result should be a RunEndEncoded array
        assert!(matches!(result.data_type(), DataType::RunEndEncoded(_, _)));

        // Cast to RunArray to access values
        let result_run_array: &Int32RunArray = result.as_any().downcast_ref().unwrap();

        // Verify the logical values by accessing the logical array directly
        let expected = vec![1, 2, 2];
        let mut actual = Vec::new();
        for i in 0..result_run_array.len() {
            let physical_idx = result_run_array.get_physical_index(i);
            let value = result_run_array
                .values()
                .as_primitive::<Int32Type>()
                .value(physical_idx);
            actual.push(value);
        }
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_struct_no_fields() {
        let fields = Fields::empty();
        let a = StructArray::try_new_with_length(fields.clone(), vec![], None, 10).unwrap();
        let v = interleave(&[&a], &[(0, 0)]).unwrap();
        assert_eq!(v.len(), 1);
        assert_eq!(v.data_type(), &DataType::Struct(fields));
    }

    #[test]
    fn test_interleave_fallback_dictionary_with_nulls() {
        let input_1_keys = Int32Array::from_iter([Some(0), None, Some(1)]);
        let input_1_values = StringArray::from_iter_values(["foo", "bar"]);
        let dict_a = DictionaryArray::new(input_1_keys, Arc::new(input_1_values));

        let input_2_keys = Int32Array::from_iter([Some(0), Some(1), None]);
        let input_2_values = StringArray::from_iter_values(["baz", "qux"]);
        let dict_b = DictionaryArray::new(input_2_keys, Arc::new(input_2_values));

        let indices = vec![
            (0, 0), // "foo"
            (0, 1), // null
            (1, 0), // "baz"
            (1, 2), // null
            (0, 2), // "bar"
            (1, 1), // "qux"
        ];

        let result =
            interleave_fallback_dictionary::<Int32Type>(&[&dict_a, &dict_b], &indices).unwrap();
        let dict_result = result.as_dictionary::<Int32Type>();

        let string_result = dict_result.downcast_dict::<StringArray>().unwrap();
        let collected: Vec<_> = string_result.into_iter().collect();
        assert_eq!(
            collected,
            vec![
                Some("foo"),
                None,
                Some("baz"),
                None,
                Some("bar"),
                Some("qux")
            ]
        );
    }

    #[test]
    fn test_interleave_string_view_dictionary_overflow_returns_err() {
        // interleaving dictionaries which results in overflowing the key type should
        // surface an error not a panic
        let values_a: StringViewArray = (0..200).map(|i| Some(format!("a{i}"))).collect();
        let keys_a = UInt8Array::from_iter_values(0..200);
        let dict_a = DictionaryArray::<UInt8Type>::new(keys_a, Arc::new(values_a));

        let values_b: StringViewArray = (0..200).map(|i| Some(format!("b{i}"))).collect();
        let keys_b = UInt8Array::from_iter_values(0..200);
        let dict_b = DictionaryArray::<UInt8Type>::new(keys_b, Arc::new(values_b));

        let indices: Vec<_> = (0..200).flat_map(|i| [(0, i), (1, i)]).collect();

        let err = interleave(&[&dict_a, &dict_b], &indices).unwrap_err();
        assert!(matches!(err, ArrowError::DictionaryKeyOverflowError));
    }

    #[test]
    fn test_interleave_nested_dictionary_overflow_returns_err() {
        // same as above, but with the dictionary nested inside a FixedSizeList
        let field = Arc::new(arrow_schema::Field::new(
            "item",
            DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8View)),
            false,
        ));

        let values_a: StringViewArray = (0..200).map(|i| Some(format!("a{i}"))).collect();
        let keys_a = UInt8Array::from_iter_values(0..200);
        let dict_a = DictionaryArray::<UInt8Type>::new(keys_a, Arc::new(values_a));
        let list_a = FixedSizeListArray::new(field.clone(), 1, Arc::new(dict_a), None);

        let values_b: StringViewArray = (0..200).map(|i| Some(format!("b{i}"))).collect();
        let keys_b = UInt8Array::from_iter_values(0..200);
        let dict_b = DictionaryArray::<UInt8Type>::new(keys_b, Arc::new(values_b));
        let list_b = FixedSizeListArray::new(field, 1, Arc::new(dict_b), None);

        let indices: Vec<_> = (0..200).flat_map(|i| [(0, i), (1, i)]).collect();

        let err = interleave(&[&list_a, &list_b], &indices).unwrap_err();
        assert!(matches!(err, ArrowError::DictionaryKeyOverflowError));
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_interleave_bytes_offset_overflow() {
        let indices: Vec<(usize, usize)> = vec![(0, 0); (i32::MAX >> 4) as usize];
        let text = ('a'..='z').collect::<String>();
        let values = StringArray::from(vec![Some(text)]);
        assert!(matches!(
            interleave(&[&values], &indices),
            Err(ArrowError::OffsetOverflowError(_))
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_interleave_list_offset_overflow() {
        // Build a ListArray<i32> with a single row containing many elements
        let mut builder = GenericListBuilder::<i32, _>::new(Int32Builder::new());
        for i in 0..32 {
            builder.values().append_value(i);
        }
        builder.append(true);
        let list = builder.finish();

        // Interleave enough copies to overflow i32 offsets
        let indices: Vec<(usize, usize)> = vec![(0, 0); (i32::MAX as usize / 32) + 1];
        assert!(matches!(
            interleave(&[&list], &indices),
            Err(ArrowError::OffsetOverflowError(_))
        ));
    }

    #[test]
    fn test_interleave_list_view() {
        // `interleave` for ListView falls through to `interleave_fallback`, which uses
        // `MutableArrayData`. `list_view::build_extend` copies offsets/sizes but never
        // extends the child array, so the result contains offsets/sizes that reference
        // positions in the now-absent original child arrays while the child is empty.
        //
        // lv_a: [[1, 2], [3]]   (values=[1,2,3], offsets=[0,2], sizes=[2,1])
        // lv_b: [[4, 5, 6]]     (values=[4,5,6], offsets=[0],   sizes=[3])
        // interleave at [(0,0), (1,0), (0,1)] should produce [[1, 2], [4, 5, 6], [3]]
        let field = Arc::new(Field::new_list_field(DataType::Int64, false));

        let lv_a = ListViewArray::new(
            Arc::clone(&field),
            ScalarBuffer::from(vec![0i32, 2]),
            ScalarBuffer::from(vec![2i32, 1]),
            Arc::new(Int64Array::from(vec![1_i64, 2, 3])),
            None,
        );
        let lv_b = ListViewArray::new(
            field,
            ScalarBuffer::from(vec![0i32]),
            ScalarBuffer::from(vec![3i32]),
            Arc::new(Int64Array::from(vec![4_i64, 5, 6])),
            None,
        );

        let result = interleave(
            &[&lv_a as &dyn Array, &lv_b as &dyn Array],
            &[(0, 0), (1, 0), (0, 1)],
        )
        .unwrap();

        result
            .to_data()
            .validate_full()
            .expect("interleaved ListViewArray must be internally consistent");

        let result_lv = result.as_list_view::<i32>();
        assert_eq!(result_lv.len(), 3);
        assert_eq!(
            result_lv.value(0).as_primitive::<Int64Type>().values(),
            &[1, 2]
        );
        assert_eq!(
            result_lv.value(1).as_primitive::<Int64Type>().values(),
            &[4, 5, 6]
        );
        assert_eq!(
            result_lv.value(2).as_primitive::<Int64Type>().values(),
            &[3]
        );
    }

    #[test]
    fn test_interleave_fixed_size_list() {
        // a: [[1, 2], [3, 4], [5, 6]]
        let field = Arc::new(Field::new("item", DataType::Int32, false));
        let a = FixedSizeListArray::new(
            field.clone(),
            2,
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6])),
            None,
        );
        // b: [[7, 8], [9, 10]]
        let b = FixedSizeListArray::new(
            field.clone(),
            2,
            Arc::new(Int32Array::from(vec![7, 8, 9, 10])),
            None,
        );

        let result = interleave(&[&a, &b], &[(0, 2), (1, 0), (0, 0), (1, 1), (0, 1)]).unwrap();
        let result = result.as_fixed_size_list();
        assert_eq!(result.len(), 5);
        assert_eq!(result.value_length(), 2);

        let values = result.values().as_primitive::<Int32Type>();
        // [[5,6], [7,8], [1,2], [9,10], [3,4]]
        assert_eq!(values.values(), &[5, 6, 7, 8, 1, 2, 9, 10, 3, 4]);
    }

    #[test]
    fn test_interleave_zero_sized_fixed_size_list() {
        let input = FixedSizeListArray::try_new_with_length(
            Field::new_list_field(DataType::Int32, true).into(),
            0,
            Arc::new(Int32Array::new_null(0)),
            None,
            3,
        )
        .unwrap();

        let indices = [(0, 2), (0, 0)];
        let result = interleave(&[&input], &indices).unwrap();

        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_interleave_fixed_size_list_with_nulls() {
        let field = Arc::new(Field::new("item", DataType::Int32, true));
        // a: [[1, 2], null, [5, 6]]
        let a = FixedSizeListArray::new(
            field.clone(),
            2,
            Arc::new(Int32Array::from(vec![1, 2, 0, 0, 5, 6])),
            Some(NullBuffer::from(&[true, false, true])),
        );
        // b: [null, [9, 10]]
        let b = FixedSizeListArray::new(
            field.clone(),
            2,
            Arc::new(Int32Array::from(vec![0, 0, 9, 10])),
            Some(NullBuffer::from(&[false, true])),
        );

        let result = interleave(&[&a, &b], &[(0, 0), (0, 1), (1, 0), (1, 1), (0, 2)]).unwrap();
        let result = result.as_fixed_size_list();
        assert_eq!(result.len(), 5);

        let validity: Vec<bool> = result.nulls().unwrap().iter().collect();
        assert_eq!(validity, &[true, false, false, true, true]);
    }

    fn run_fsl_string_child_test(
        child_data_type: DataType,
        create_child: impl Fn(Vec<&str>) -> ArrayRef,
        extract_values: impl Fn(&ArrayRef) -> Vec<String>,
    ) {
        let field = Arc::new(Field::new("item", child_data_type, false));

        // a: [["a", "b"], ["c", "d"]]
        let a = FixedSizeListArray::new(
            field.clone(),
            2,
            create_child(vec!["a", "b", "c", "d"]),
            None,
        );
        // b: [["x", "y"], ["z", "w"]]
        let b = FixedSizeListArray::new(
            field.clone(),
            2,
            create_child(vec!["x", "y", "z", "w"]),
            None,
        );

        let result = interleave(&[&a, &b], &[(0, 1), (1, 0), (0, 0)]).unwrap();
        let result = result.as_fixed_size_list();
        assert_eq!(result.len(), 3);
        assert_eq!(result.value_length(), 2);

        // Expected: [[c,d], [x,y], [a,b]]
        let values = extract_values(result.values());
        assert_eq!(values, vec!["c", "d", "x", "y", "a", "b"]);
    }

    #[test]
    fn test_interleave_fixed_size_list_string_child() {
        // FixedSizeList<Utf8> — exercises the non-primitive child path
        run_fsl_string_child_test(
            DataType::Utf8,
            |v| Arc::new(StringArray::from(v)),
            |a| {
                a.as_string::<i32>()
                    .iter()
                    .map(|s| s.unwrap().to_owned())
                    .collect()
            },
        );
    }

    #[test]
    fn test_interleave_fixed_size_list_string_view_child() {
        // FixedSizeList<Utf8View> — exercises the non-primitive child path
        run_fsl_string_child_test(
            DataType::Utf8View,
            |v| Arc::new(StringViewArray::from(v)),
            |a| {
                a.as_string_view()
                    .iter()
                    .map(|s| s.unwrap().to_owned())
                    .collect()
            },
        );
    }

    #[test]
    fn test_interleave_map() {
        // a: [{k1: 1, k2: 2}, {k3: 3}]
        let mut a_builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        a_builder.keys().append_value("k1");
        a_builder.values().append_value(1);
        a_builder.keys().append_value("k2");
        a_builder.values().append_value(2);
        a_builder.append(true).unwrap();
        a_builder.keys().append_value("k3");
        a_builder.values().append_value(3);
        a_builder.append(true).unwrap();
        let a = a_builder.finish();

        // b: [{k4: 4}, {k5: 5, k6: 6, k7: 7}]
        let mut b_builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        b_builder.keys().append_value("k4");
        b_builder.values().append_value(4);
        b_builder.append(true).unwrap();
        b_builder.keys().append_value("k5");
        b_builder.values().append_value(5);
        b_builder.keys().append_value("k6");
        b_builder.values().append_value(6);
        b_builder.keys().append_value("k7");
        b_builder.values().append_value(7);
        b_builder.append(true).unwrap();
        let b = b_builder.finish();

        let result = interleave(&[&a, &b], &[(1, 0), (0, 0), (0, 1), (1, 1)]).unwrap();
        let result = result.as_map();
        assert_eq!(result.len(), 4);

        // Row 0: {k4: 4}
        let row0 = result.value(0);
        assert_eq!(row0.len(), 1);
        assert_eq!(row0.column(0).as_string::<i32>().value(0), "k4");
        assert_eq!(row0.column(1).as_primitive::<Int32Type>().value(0), 4);

        // Row 1: {k1: 1, k2: 2}
        let row1 = result.value(1);
        assert_eq!(row1.len(), 2);

        // Row 2: {k3: 3}
        let row2 = result.value(2);
        assert_eq!(row2.len(), 1);
        assert_eq!(row2.column(0).as_string::<i32>().value(0), "k3");

        // Row 3: {k5: 5, k6: 6, k7: 7}
        let row3 = result.value(3);
        assert_eq!(row3.len(), 3);
    }

    #[test]
    fn test_interleave_map_with_nulls() {
        // a: [{k1: 1}, null]
        let mut a_builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        a_builder.keys().append_value("k1");
        a_builder.values().append_value(1);
        a_builder.append(true).unwrap();
        a_builder.append(false).unwrap();
        let a = a_builder.finish();

        // b: [null, {k2: 2}]
        let mut b_builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        b_builder.append(false).unwrap();
        b_builder.keys().append_value("k2");
        b_builder.values().append_value(2);
        b_builder.append(true).unwrap();
        let b = b_builder.finish();

        let result = interleave(&[&a, &b], &[(0, 0), (1, 0), (0, 1), (1, 1)]).unwrap();
        let result = result.as_map();
        assert_eq!(result.len(), 4);

        let validity: Vec<bool> = result.nulls().unwrap().iter().collect();
        assert_eq!(validity, &[true, false, false, true]);

        assert_eq!(result.value(0).len(), 1);
        assert_eq!(result.value(3).len(), 1);
    }

    #[test]
    fn test_interleave_record_batch_empty_input() {
        let err = interleave_record_batch(&[], &[]).unwrap_err();
        assert!(matches!(err, ArrowError::InvalidArgumentError(_)));
    }

    #[test]
    fn test_interleave_record_batch_no_columns() {
        // A batch with no columns but a known row count interleaves to a
        // batch with `indices.len()` rows, matching `take_record_batch`.
        let options = RecordBatchOptions::new().with_row_count(Some(3));
        let batch =
            RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap();

        let result = interleave_record_batch(&[&batch], &[(0, 0), (0, 2)]).unwrap();
        assert_eq!(result.num_columns(), 0);
        assert_eq!(result.num_rows(), 2);
    }

    /// Returns a list array of the rows of booleans `rows`.
    fn boolean_lists(rows: &[Option<&[Option<bool>]>]) -> ListArray {
        let mut builder = GenericListBuilder::<i32, _>::new(BooleanBuilder::new());
        for row in rows {
            match row {
                Some(values) => {
                    builder.values().extend(values.iter().copied());
                    builder.append(true)
                }
                None => builder.append(false),
            }
        }
        builder.finish()
    }

    /// Returns a list array of 10 rows of 10 labels, in a dictionary of the 100 labels
    /// `{prefix}0` to `{prefix}99`.
    fn label_lists(prefix: &str) -> ListArray {
        let labels: Vec<String> = (0..100).map(|i| format!("{prefix}{i}")).collect();
        let labels: DictionaryArray<Int8Type> = labels.iter().map(String::as_str).collect();
        list_of(Arc::new(labels), &[10; 10])
    }

    /// Returns the labels of an Int8 dictionary array.
    fn decode_labels(array: &dyn Array) -> Vec<Option<String>> {
        let dictionary = array.as_dictionary::<Int8Type>();
        let values = dictionary.values().as_string::<i32>();
        dictionary
            .keys()
            .iter()
            .map(|key| key.map(|key| values.value(key as usize).to_string()))
            .collect()
    }

    /// Returns a list array of `values` in rows of `lengths`.
    fn list_of(values: ArrayRef, lengths: &[usize]) -> ListArray {
        ListArray::new(
            Arc::new(Field::new_list_field(values.data_type().clone(), true)),
            OffsetBuffer::from_lengths(lengths.iter().copied()),
            values,
            None,
        )
    }

    #[test]
    fn test_interleave_list_of_booleans_copies_ranges_of_values() {
        let a = boolean_lists(&[
            Some(&[Some(true), None, Some(false), Some(true), None]),
            None,
            Some(&[]),
            Some(&[
                Some(false),
                Some(true),
                None,
                Some(true),
                Some(false),
                Some(false),
            ]),
        ]);
        let b = boolean_lists(&[
            Some(&[Some(true)]),
            Some(&[Some(false), Some(true), Some(true), None, Some(false)]),
            Some(&[None, Some(true), Some(true), Some(false), None, Some(true)]),
        ]);
        let b = b.slice(1, 2);
        let indices = [
            (0, 0),
            (0, 1),
            (1, 0),
            (0, 2),
            (0, 3),
            (1, 1),
            (0, 3),
            (0, 0),
        ];

        let result = interleave(&[&a, &b], &indices).unwrap();

        let expected = interleave_fallback(&[&a, &b], &indices).unwrap();
        assert_eq!(result.as_ref(), expected.as_ref());
    }

    #[test]
    fn test_interleave_list_of_structs_of_lists_copies_ranges_of_values() {
        let inner = boolean_lists(
            &[
                Some(&[Some(true)][..]),
                None,
                Some(&[Some(false), Some(true)]),
                Some(&[]),
                Some(&[None, Some(true)]),
                Some(&[Some(true), Some(true), Some(false)]),
            ]
            .repeat(2),
        );
        let names = StringArray::from_iter((0..12).map(|i| (i % 5 != 2).then(|| format!("n{i}"))));
        let structs = StructArray::new(
            Fields::from(vec![
                Field::new("inner", inner.data_type().clone(), true),
                Field::new("name", DataType::Utf8, true),
            ]),
            vec![Arc::new(inner), Arc::new(names)],
            Some(NullBuffer::from_iter((0..12).map(|i| i % 7 != 2))),
        );
        let lists = ListArray::new(
            Arc::new(Field::new_list_field(structs.data_type().clone(), true)),
            OffsetBuffer::from_lengths([5, 0, 7]),
            Arc::new(structs),
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let other = lists.slice(2, 1);
        let indices = [(0, 2), (1, 0), (0, 0), (0, 1), (0, 2)];

        let result = interleave(&[&lists, &other], &indices).unwrap();

        let expected = interleave_fallback(&[&lists, &other], &indices).unwrap();
        assert_eq!(result.as_ref(), expected.as_ref());
    }

    #[test]
    fn test_interleave_maps_copies_ranges_of_entries() {
        let entries = StructArray::new(
            Fields::from(vec![
                Field::new("keys", DataType::Utf8, false),
                Field::new("values", DataType::Boolean, true),
            ]),
            vec![
                Arc::new(StringArray::from_iter_values(
                    (0..24).map(|i| format!("k{i}")),
                )),
                Arc::new(BooleanArray::from_iter(
                    (0..24).map(|i| (i % 3 != 1).then_some(i % 2 == 0)),
                )),
            ],
            None,
        );
        let field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
        let a = MapArray::new(
            field,
            OffsetBuffer::from_lengths([5, 0, 7, 4, 8]),
            entries,
            Some(NullBuffer::from(vec![true, false, true, true, true])),
            false,
        );
        let b = a.slice(1, 4);
        let indices = [(1, 1), (0, 0), (0, 2), (1, 3), (0, 4), (0, 0)];

        let result = interleave(&[&a, &b], &indices).unwrap();

        let expected = interleave_fallback(&[&a, &b], &indices).unwrap();
        assert_eq!(result.as_ref(), expected.as_ref());
    }

    #[test]
    fn test_interleave_lists_of_maps_copies_ranges_of_entries() {
        let entries = StructArray::new(
            Fields::from(vec![
                Field::new("keys", DataType::Utf8, false),
                Field::new("values", DataType::new_list(DataType::Boolean, true), true),
            ]),
            vec![
                Arc::new(StringArray::from_iter_values(
                    (0..12).map(|i| format!("k{i}")),
                )),
                Arc::new(boolean_lists(
                    &[
                        Some(&[Some(true)][..]),
                        None,
                        Some(&[Some(false), None]),
                        Some(&[]),
                    ]
                    .repeat(3),
                )),
            ],
            None,
        );
        let field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
        let maps = MapArray::new(
            field,
            OffsetBuffer::from_lengths([1, 2, 0, 1].repeat(3)),
            entries,
            Some(NullBuffer::from_iter((0..12).map(|i| i % 5 != 2))),
            false,
        );
        let a = list_of(Arc::new(maps.clone()), &[5, 0, 7]);
        let b = list_of(Arc::new(maps.slice(1, 11)), &[4, 7]);
        let indices = [(1, 1), (0, 0), (0, 2), (1, 0), (0, 1), (0, 0)];

        let result = interleave(&[&a, &b], &indices).unwrap();

        let expected = interleave_fallback(&[&a, &b], &indices).unwrap();
        assert_eq!(result.as_ref(), expected.as_ref());
    }

    #[test]
    fn test_interleave_lists_of_dictionaries_merges_their_values() {
        // 200 labels in all, of which the rows taken reference the 60 that Int8 keys fit
        let a = label_lists("a");
        let b = label_lists("b");
        let indices = [(0, 1), (1, 0), (1, 1), (0, 3), (1, 4), (0, 5)];

        let result = interleave(&[&a, &b], &indices).unwrap();

        let result = result.as_list::<i32>();
        let expected: Vec<_> = indices
            .iter()
            .flat_map(|&(array, row)| decode_labels([&a, &b][array].value(row).as_ref()))
            .collect();
        assert_eq!(decode_labels(result.values().as_ref()), expected);
    }

    #[test]
    fn test_interleave_lists_of_a_shared_dictionary_keeps_it() {
        // Two lists of the same 100 labels, which count twice towards Int8 keys
        let a = label_lists("a");
        let b = a.slice(2, 8);
        let indices = [(0, 9), (1, 0), (0, 0), (1, 7)];

        let result = interleave(&[&a, &b], &indices).unwrap();

        let result = result.as_list::<i32>();
        let labels = result.values().as_dictionary::<Int8Type>();
        let shared = a.values().as_dictionary::<Int8Type>().values();
        assert!(labels.values().to_data().ptr_eq(&shared.to_data()));
        let expected: Vec<_> = indices
            .iter()
            .flat_map(|&(array, row)| decode_labels([&a, &b][array].value(row).as_ref()))
            .collect();
        assert_eq!(decode_labels(result.values().as_ref()), expected);
    }

    #[test]
    fn test_interleave_list_views_of_dictionaries_merges_their_values() {
        let view = |prefix: &str| {
            let list = label_lists(prefix);
            ListViewArray::new(
                Arc::new(Field::new_list_field(
                    list.values().data_type().clone(),
                    true,
                )),
                ScalarBuffer::from(vec![90, 0, 40]),
                ScalarBuffer::from(vec![10, 10, 10]),
                Arc::clone(list.values()),
                None,
            )
        };
        let a = view("a");
        let b = view("b");
        let indices = [(0, 1), (1, 0), (1, 2), (0, 0), (0, 2)];

        let result = interleave(&[&a, &b], &indices).unwrap();

        let result = result.as_list_view::<i32>();
        let decoded: Vec<_> = (0..result.len())
            .flat_map(|row| decode_labels(result.value(row).as_ref()))
            .collect();
        let expected: Vec<_> = indices
            .iter()
            .flat_map(|&(array, row)| decode_labels([&a, &b][array].value(row).as_ref()))
            .collect();
        assert_eq!(decoded, expected);
    }

    #[test]
    fn test_interleave_lists_of_views_keeps_only_the_buffers_of_their_rows() {
        let views = |letter: u8| {
            let mut builder = StringViewBuilder::new();
            let used = builder.append_block(Buffer::from_vec(vec![letter; 16]));
            let unused = builder.append_block(Buffer::from_vec(vec![letter; 1024 * 1024]));
            for _ in 0..4 {
                builder.try_append_view(used, 0, 16).unwrap();
            }
            builder.try_append_view(unused, 0, 16).unwrap();
            list_of(Arc::new(builder.finish()), &[4, 1])
        };
        let (a, b) = (views(b'a'), views(b'b'));

        let result = interleave(&[&a, &b], &[(0, 0), (1, 0)]).unwrap();

        let views = result.as_list::<i32>().values().as_string_view();
        assert_eq!(views.value(0), "a".repeat(16));
        assert_eq!(views.value(4), "b".repeat(16));
        let held: usize = views.data_buffers().iter().map(|buffer| buffer.len()).sum();
        assert_eq!(held, 32);
    }

    #[test]
    fn test_interleave_lists_of_list_views_keeps_their_shared_elements() {
        let views = ListViewArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, false)),
            vec![0; 64].into(),
            vec![4096; 64].into(),
            Arc::new(Int32Array::from_iter_values(0..4096)),
            None,
        );
        let lists = list_of(Arc::new(views), &[64]);

        let result = interleave(&[&lists], &[(0, 0)]).unwrap();

        let views = result.as_list::<i32>().values().as_list_view::<i32>();
        assert_eq!(views.len(), 64);
        assert_eq!(
            views.value(63).as_primitive::<Int32Type>().value(4095),
            4095
        );
        assert_eq!(views.values().len(), 4096);
    }

    #[test]
    fn test_interleave_lists_of_run_end_encoded_values_gathers_their_runs() {
        let runs = |ends: Vec<i32>, labels: Vec<&str>| -> ArrayRef {
            Arc::new(
                RunArray::<Int32Type>::try_new(&Int32Array::from(ends), &StringArray::from(labels))
                    .unwrap(),
            )
        };
        // a a b b b c c c c, and x x x x x y y from a slice of x x x x x x y y
        let a = list_of(runs(vec![2, 5, 9], vec!["a", "b", "c"]), &[4, 5]);
        let b = list_of(runs(vec![6, 8], vec!["x", "y"]).slice(1, 7), &[3, 4]);

        let result = interleave(&[&a, &b], &[(1, 1), (0, 0), (1, 0), (0, 1)]).unwrap();

        let result = result.as_list::<i32>();
        assert_eq!(result.value_offsets(), &[0, 4, 8, 11, 16]);
        let runs = result.values().as_run::<Int32Type>();
        let labels = runs.values().as_string::<i32>();
        let decoded: String = (0..runs.len())
            .map(|i| labels.value(runs.get_physical_index(i)))
            .collect();
        assert_eq!(decoded, "xxyyaabbxxxbcccc");
        assert_eq!(runs.run_ends().values(), &[2, 4, 6, 8, 11, 12, 16]);
    }

    #[test]
    fn test_interleave_rows_sharing_a_run_one_after_another_share_its_value() {
        let runs = |len: i32, label: &str| -> FixedSizeListArray {
            let runs = RunArray::<Int32Type>::try_new(
                &Int32Array::from(vec![len]),
                &StringArray::from(vec![label]),
            )
            .unwrap();
            let field = Arc::new(Field::new_list_field(runs.data_type().clone(), true));
            FixedSizeListArray::new(field, 4, Arc::new(runs), None)
        };
        let (p, q) = (runs(8, "p"), runs(4, "q"));

        let result = interleave(&[&p, &q], &[(0, 1), (0, 0), (1, 0), (0, 0)]).unwrap();

        let runs = result.as_fixed_size_list().values().as_run::<Int32Type>();
        assert_eq!(runs.run_ends().values(), &[8, 12, 16]);
        let labels: Vec<_> = runs.values().as_string::<i32>().iter().flatten().collect();
        assert_eq!(labels, ["p", "q", "p"]);
    }

    #[test]
    fn test_interleave_lists_of_empty_lists_of_dictionaries() {
        // Boolean values, which are not merged, too many for Int8 keys side by side
        let lists = || {
            let flags = DictionaryArray::<Int8Type>::try_new(
                Int8Array::from_iter_values(0..100),
                Arc::new(BooleanArray::from_iter((0..100).map(|i| Some(i % 2 == 0)))),
            )
            .unwrap();
            list_of(
                Arc::new(list_of(Arc::new(flags), &[0, 0, 0, 0, 100])),
                &[4, 1],
            )
        };
        let (a, b) = (lists(), lists());

        let result = interleave(&[&a, &b], &[(0, 0), (1, 0)]).unwrap();

        let empty = result.as_list::<i32>().values().as_list::<i32>();
        assert_eq!(empty.len(), 8);
        assert_eq!(empty.values().len(), 0);
    }

    #[test]
    fn test_interleave_lists_of_dictionaries_with_arbitrary_null_keys() {
        let lists = |value: bool| {
            let keys = Int8Array::new(
                vec![0, -1, 0, 0, 5, 0, 0, 0].into(),
                Some(NullBuffer::from(vec![
                    true, false, true, true, false, true, true, true,
                ])),
            );
            let flags = DictionaryArray::<Int8Type>::try_new(
                keys,
                Arc::new(BooleanArray::from(vec![value])),
            )
            .unwrap();
            list_of(Arc::new(flags), &[4, 4])
        };
        let (a, b) = (lists(false), lists(true));

        let result = interleave(&[&a, &b], &[(0, 0), (1, 1)]).unwrap();

        let flags = result.as_list::<i32>().values().as_dictionary::<Int8Type>();
        let decoded: Vec<_> = flags
            .keys()
            .iter()
            .map(|key| key.map(|key| flags.values().as_boolean().value(key as usize)))
            .collect();
        let (f, t) = (Some(false), Some(true));
        assert_eq!(decoded, [f, None, f, f, None, t, t, t]);
    }

    #[test]
    fn test_interleave_list_views_of_zero_width_fixed_size_lists() {
        let lists = FixedSizeListArray::try_new_with_length(
            Arc::new(Field::new_list_field(DataType::Int32, false)),
            0,
            Arc::new(Int32Array::from(Vec::<i32>::new())),
            None,
            8,
        )
        .unwrap();
        let views = ListViewArray::try_new(
            Arc::new(Field::new_list_field(lists.data_type().clone(), true)),
            vec![0, 1].into(),
            vec![1, 6].into(),
            Arc::new(lists),
            None,
        )
        .unwrap();

        let result = interleave(&[&views], &[(0, 1)]).unwrap();

        let result = result.as_list_view::<i32>();
        assert_eq!(result.value(0).len(), 6);
        assert_eq!(result.value(0).as_fixed_size_list().value_length(), 0);
    }
}
