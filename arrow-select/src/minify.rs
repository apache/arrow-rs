// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`minify`]: Copy an array into buffers that hold only the data its rows reference
//!
//! Arrays often keep memory alive that their visible rows do not use:
//!
//! * A sliced array shares the buffers of the original, unsliced array.
//! * A sliced list, map or byte array shares the full child array or value buffer.
//! * A view array can reference a small part of large data buffers.
//! * A dictionary can hold values that no key references, or duplicate values.
//! * A run-end encoded array can hold adjacent runs with equal values.
//! * A dense union can hold child rows that no row references.
//!
//! [`minify`] returns a logically equal array without this unused memory.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::hash::{BuildHasher, Hash, Hasher};
use std::ops::Range;
use std::sync::Arc;

use ahash::RandomState;
use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::*;
use arrow_buffer::{
    ArrowNativeType, BooleanBuffer, BooleanBufferBuilder, Buffer, NullBuffer, OffsetBuffer,
    RunEndBuffer, ScalarBuffer, ToByteSlice, bit_util,
};
use arrow_cmp::make_comparator;
use arrow_data::transform::{Capacities, MutableArrayData};
use arrow_data::{ArrayData, ByteView, MAX_INLINE_VIEW_LEN};
use arrow_schema::{ArrowError, DataType, FieldRef, SortOptions, UnionFields, UnionMode};

use crate::dictionary::used_values;
use crate::take::take;

/// Returns an array that is logically equal to `array` and whose buffers hold
/// only the data that its rows reference.
///
/// The result has an offset of zero. `minify` applies itself recursively to
/// child arrays, dictionary values and run-end encoded values.
///
/// # Example
///
/// ```
/// # use arrow_array::{Array, Int32Array};
/// # use arrow_select::minify::minify;
/// let array = Int32Array::from_iter_values(0..1024);
/// let sliced = array.slice(10, 4);
/// // The slice keeps the whole 4 KiB buffer alive
/// assert_eq!(sliced.get_buffer_memory_size(), 4096);
///
/// let minified = minify(&sliced).unwrap();
/// assert_eq!(minified.as_ref(), &sliced as &dyn Array);
/// assert_eq!(minified.get_buffer_memory_size(), 64);
/// ```
///
/// # Errors
///
/// `minify` returns `InvalidArgumentError` for an array with an invalid data
/// type, for example `Time32(Microsecond)` or a dictionary with `Float32`
/// keys.
///
/// # Reuse policy
///
/// `minify` copies a buffer only when its allocation is larger than the
/// visible data needs (rounded up to 64 bytes). Otherwise it reuses the buffer
/// without a copy. This makes `minify` cheap on an array that is already
/// minimal, and calling it twice copies nothing the second time.
///
/// `minify` also copies the data buffers of a view array that are smaller
/// than 8 KiB into one buffer if there are two or more of them. Many small
/// buffers cost an allocation each, and some code is quadratic in their
/// number.
///
/// A buffer that other arrays share counts as too large when its allocation
/// is larger than the visible data. `minify` copies it, so the total memory in
/// use can grow until the other arrays drop the shared buffer.
///
/// A buffer can also appear more than once inside `array`, for example in
/// two struct columns over the same array, or in two dictionaries over the
/// same values. Struct columns over the same rows of the same buffers share
/// one minified column. In other cases `minify` can copy the buffer once per
/// reference, so the result can use more memory than `array`. This is the
/// same trade-off as for a buffer that other arrays share.
///
/// # Null rows
///
/// `minify` gives every null row of a byte, list, map or list view array an
/// empty value range, and every null row of a byte view array an empty view.
/// The child array or value buffers then hold only the data of valid rows.
///
/// An O(rows) check over the offsets and the null bitmap finds out if any null
/// row has a non-empty range. If none has, `minify` copies or slices the
/// referenced range in one piece. Otherwise it copies the ranges of each run of
/// valid rows.
///
/// # Hidden rows
///
/// The child rows under a null struct or fixed size list row, and the rows
/// of a sparse union child that the type ids do not select, are not visible
/// through the parent. Their values in the result are unspecified. `minify`
/// keeps their data today, and can replace them with empty values in a later
/// release.
///
/// # Dictionaries and run-end encoded arrays
///
/// `minify` drops unreferenced dictionary values, deduplicates equal
/// dictionary values (preserving the order of first occurrence), and remaps
/// keys accordingly. In run-end encoded arrays, `minify` merges adjacent runs
/// with equal values.
pub fn minify(array: &dyn Array) -> Result<ArrayRef, ArrowError> {
    let minified = minify_inner(array)?;
    // The `unsafe` constructors below skip validation. This check covers
    // their preconditions in debug builds.
    debug_assert!(minified.to_data().validate_full().is_ok());
    Ok(minified)
}

fn minify_inner(array: &dyn Array) -> Result<ArrayRef, ArrowError> {
    downcast_primitive_array! {
        array => Ok(Arc::new(minify_primitive(array))),
        DataType::Null => Ok(Arc::new(NullArray::new(array.len()))),
        DataType::Boolean => {
            let array = array.as_boolean();
            let values = minify_bool_buffer(array.values());
            Ok(Arc::new(BooleanArray::new(
                values,
                minify_nulls(array.nulls()),
            )))
        }
        DataType::Utf8 => Ok(Arc::new(minify_bytes(array.as_bytes::<Utf8Type>()))),
        DataType::LargeUtf8 => Ok(Arc::new(minify_bytes(array.as_bytes::<LargeUtf8Type>()))),
        DataType::Binary => Ok(Arc::new(minify_bytes(array.as_bytes::<BinaryType>()))),
        DataType::LargeBinary => Ok(Arc::new(minify_bytes(array.as_bytes::<LargeBinaryType>()))),
        DataType::Utf8View => Ok(Arc::new(minify_byte_view(
            array.as_byte_view::<StringViewType>(),
        ))),
        DataType::BinaryView => Ok(Arc::new(minify_byte_view(
            array.as_byte_view::<BinaryViewType>(),
        ))),
        DataType::FixedSizeBinary(size) => {
            let array = array.as_fixed_size_binary();
            let values = minify_buffer(array.values());
            Ok(Arc::new(FixedSizeBinaryArray::try_new_with_len(
                *size,
                values,
                minify_nulls(array.nulls()),
                array.len(),
            )?))
        }
        DataType::List(field) => minify_list(array.as_list::<i32>(), field),
        DataType::LargeList(field) => minify_list(array.as_list::<i64>(), field),
        DataType::ListView(field) => minify_list_view(array.as_list_view::<i32>(), field),
        DataType::LargeListView(field) => minify_list_view(array.as_list_view::<i64>(), field),
        DataType::FixedSizeList(field, size) => {
            let array = array.as_fixed_size_list();
            // `FixedSizeListArray::slice` already slices the child array
            let values = minify_inner(array.values().as_ref())?;
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(field),
                *size,
                values,
                minify_nulls(array.nulls()),
                array.len(),
            )?))
        }
        DataType::Map(field, ordered) => {
            let array = array.as_map();
            let (offsets, entries) =
                minify_list_child(array.offsets(), array.entries(), array.nulls())?;
            Ok(Arc::new(MapArray::try_new(
                Arc::clone(field),
                offsets,
                entries.as_struct().clone(),
                minify_nulls(array.nulls()),
                *ordered,
            )?))
        }
        DataType::Struct(fields) => {
            let array = array.as_struct();
            // `StructArray::slice` already slices the child arrays
            let columns = map_distinct_columns(array.columns(), minify_inner)?;
            Ok(Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                columns,
                minify_nulls(array.nulls()),
                array.len(),
            )?))
        }
        DataType::Union(fields, mode) => minify_union(array.as_union(), fields, *mode),
        DataType::Dictionary(key, _) => match key.as_ref() {
            DataType::Int8 => minify_dictionary(array.as_dictionary::<Int8Type>()),
            DataType::Int16 => minify_dictionary(array.as_dictionary::<Int16Type>()),
            DataType::Int32 => minify_dictionary(array.as_dictionary::<Int32Type>()),
            DataType::Int64 => minify_dictionary(array.as_dictionary::<Int64Type>()),
            DataType::UInt8 => minify_dictionary(array.as_dictionary::<UInt8Type>()),
            DataType::UInt16 => minify_dictionary(array.as_dictionary::<UInt16Type>()),
            DataType::UInt32 => minify_dictionary(array.as_dictionary::<UInt32Type>()),
            DataType::UInt64 => minify_dictionary(array.as_dictionary::<UInt64Type>()),
            t => Err(ArrowError::InvalidArgumentError(format!(
                "invalid dictionary key type {t}"
            ))),
        },
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => minify_run(array.as_run::<Int16Type>()),
            DataType::Int32 => minify_run(array.as_run::<Int32Type>()),
            DataType::Int64 => minify_run(array.as_run::<Int64Type>()),
            t => Err(ArrowError::InvalidArgumentError(format!(
                "invalid run end type {t}"
            ))),
        },
        // The arms above cover every valid data type. The macro nests its
        // matches, so the compiler cannot check that without this arm.
        t => Err(ArrowError::InvalidArgumentError(format!(
            "invalid data type {t}"
        ))),
    }
}

/// Applies `f` to each column of a struct. Columns over the same rows of the
/// same buffers share one result.
fn map_distinct_columns(
    columns: &[ArrayRef],
    mut f: impl FnMut(&dyn Array) -> Result<ArrayRef, ArrowError>,
) -> Result<Vec<ArrayRef>, ArrowError> {
    let mut done: Vec<(ArrayData, ArrayRef)> = Vec::with_capacity(columns.len());
    columns
        .iter()
        .map(|c| {
            let data = c.to_data();
            if let Some((_, m)) = done.iter().find(|(d, _)| d.ptr_eq(&data)) {
                return Ok(Arc::clone(m));
            }
            let m = f(c.as_ref())?;
            done.push((data, Arc::clone(&m)));
            Ok(m)
        })
        .collect()
}

/// Returns `true` if `buffer` owns an allocation that is larger than its
/// length (rounded up to 64 bytes).
fn is_oversized(buffer: &Buffer) -> bool {
    buffer.capacity() > bit_util::round_upto_multiple_of_64(buffer.len())
}

/// Returns `buffer`, or a copy of `buffer` if its allocation is oversized.
fn minify_buffer(buffer: &Buffer) -> Buffer {
    if is_oversized(buffer) {
        Buffer::from_slice_ref(buffer.as_slice())
    } else {
        buffer.clone()
    }
}

fn minify_scalar_buffer<T: ArrowNativeType>(buffer: &ScalarBuffer<T>) -> ScalarBuffer<T> {
    ScalarBuffer::new(minify_buffer(buffer.inner()), 0, buffer.len())
}

fn minify_bool_buffer(buffer: &BooleanBuffer) -> BooleanBuffer {
    // `sliced` copies the bits when the offset is not a multiple of 8.
    // Otherwise it returns a zero-copy slice, which `minify_buffer` checks.
    BooleanBuffer::new(minify_buffer(&buffer.sliced()), 0, buffer.len())
}

/// Copies the null buffer if needed, and drops it if it has no nulls.
fn minify_nulls(nulls: Option<&NullBuffer>) -> Option<NullBuffer> {
    let nulls = nulls.filter(|n| n.null_count() > 0)?;
    let buffer = minify_bool_buffer(nulls.inner());
    Some(NullBuffer::new(buffer))
}

/// Returns offsets that start at zero, plus the child range that the
/// original offsets reference.
fn rebase_offsets<O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
) -> (OffsetBuffer<O>, Range<usize>) {
    let start = offsets[0];
    let end = offsets[offsets.len() - 1];
    let offsets = if start == O::zero() {
        // SAFETY: `offsets` is a valid `OffsetBuffer`, and
        // `minify_scalar_buffer` keeps its values
        unsafe { OffsetBuffer::new_unchecked(minify_scalar_buffer(offsets.inner())) }
    } else {
        offsets.clone().subtract(start)
    };
    (offsets, start.as_usize()..end.as_usize())
}

/// Returns the null buffer if a null row has a non-empty range in `offsets`.
///
/// Offsets never decrease, so a run of null rows has only empty ranges if
/// the offsets at its start and end are equal. The check costs O(runs).
fn nulls_with_ranges<'a, O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
    nulls: Option<&'a NullBuffer>,
) -> Option<&'a NullBuffer> {
    let nulls = nulls.filter(|n| n.null_count() > 0)?;
    let mut null_start = 0;
    for (start, end) in nulls.valid_slices().chain([(nulls.len(), nulls.len())]) {
        if offsets[null_start] != offsets[start] {
            return Some(nulls);
        }
        null_start = end;
    }
    None
}

/// Returns `true` if [`gather_ranges`] gathers `data_type` by its parts
/// instead of with `MutableArrayData`.
///
/// `MutableArrayData` copies a child row that several rows share once per
/// row. Dense union rows can share child rows, and list views can overlap.
/// `MutableArrayData` also splits the runs of a run-end encoded array in
/// its own way, so the result of `minify` would depend on the gather path.
/// It also copies each struct column on its own, so struct columns over the
/// same data stop sharing it.
fn gathers_parts(data_type: &DataType) -> bool {
    match data_type {
        DataType::Union(_, UnionMode::Dense)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::RunEndEncoded(_, _) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => gathers_parts(f.data_type()),
        DataType::Struct(_) => true,
        DataType::Union(fields, UnionMode::Sparse) => {
            fields.iter().any(|(_, f)| gathers_parts(f.data_type()))
        }
        DataType::Dictionary(_, values) => gathers_parts(values),
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::Utf8View
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => false,
    }
}

/// Appends `range` to `ranges`, and merges it with the last range if they
/// are adjacent. Skips an empty range.
fn push_range(ranges: &mut Vec<Range<usize>>, range: Range<usize>) {
    match ranges.last_mut() {
        Some(r) if r.end == range.start => r.end = range.end,
        _ if range.start < range.end => ranges.push(range),
        _ => {}
    }
}

/// Copies `ranges` of `values` back to back into a new minified array.
///
/// See [`gathers_parts`] for the types that `gather_ranges` gathers without
/// `MutableArrayData`. It selects their rows without a copy of the children,
/// and `minify` then keeps shared child rows shared.
pub(crate) fn gather_ranges(
    values: &dyn Array,
    ranges: &[Range<usize>],
) -> Result<ArrayRef, ArrowError> {
    let len = ranges.iter().map(|r| r.len()).sum();
    if !gathers_parts(values.data_type()) {
        return minify_inner(gather_ranges_copy(values, ranges, len)?.as_ref());
    }
    let gathered: ArrayRef = match values.data_type() {
        DataType::Union(fields, UnionMode::Dense) => {
            Arc::new(select_dense_union(values.as_union(), fields, ranges, len)?)
        }
        // `take` keeps the child of a list view
        DataType::ListView(_) | DataType::LargeListView(_) => {
            let indices = ranges.iter().flat_map(|r| r.start as u64..r.end as u64);
            take(values, &UInt64Array::from_iter_values(indices), None)?
        }
        DataType::List(field) => gather_list(values.as_list::<i32>(), field, ranges)?,
        DataType::LargeList(field) => gather_list(values.as_list::<i64>(), field, ranges)?,
        DataType::Map(field, ordered) => {
            let array = values.as_map();
            let (offsets, child_ranges) = gather_offsets(array.offsets(), array.nulls(), ranges);
            let entries = gather_ranges(array.entries(), &child_ranges)?;
            Arc::new(MapArray::try_new(
                Arc::clone(field),
                offsets,
                entries.as_struct().clone(),
                gather_nulls(array.nulls(), ranges, len),
                *ordered,
            )?)
        }
        DataType::FixedSizeList(field, size) => {
            let array = values.as_fixed_size_list();
            let size = *size as usize;
            // The child array holds `array.len() * size` rows, so this
            // product cannot overflow
            let child_ranges: Vec<_> = ranges
                .iter()
                .map(|r| r.start * size..r.end * size)
                .collect();
            Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(field),
                size as i32,
                gather_ranges(array.values().as_ref(), &child_ranges)?,
                gather_nulls(array.nulls(), ranges, len),
                len,
            )?)
        }
        DataType::Struct(fields) => {
            let array = values.as_struct();
            let columns = map_distinct_columns(array.columns(), |c| gather_ranges(c, ranges))?;
            Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                columns,
                gather_nulls(array.nulls(), ranges, len),
                len,
            )?)
        }
        DataType::Union(fields, UnionMode::Sparse) => {
            let array = values.as_union();
            let type_ids = ranges
                .iter()
                .flat_map(|r| array.type_ids()[r.clone()].iter().copied())
                .collect();
            let children = fields
                .iter()
                .map(|(type_id, _)| gather_ranges(array.child(type_id).as_ref(), ranges))
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(UnionArray::try_new(
                fields.clone(),
                type_ids,
                None,
                children,
            )?)
        }
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => gather_run(values.as_run::<Int16Type>(), ranges)?,
            DataType::Int32 => gather_run(values.as_run::<Int32Type>(), ranges)?,
            DataType::Int64 => gather_run(values.as_run::<Int64Type>(), ranges)?,
            t => {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "invalid run end type {t}"
                )));
            }
        },
        // `MutableArrayData` keeps the values of a dictionary, and `minify`
        // prunes them afterwards.
        DataType::Dictionary(_, _) => gather_ranges_copy(values, ranges, len)?,
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::Utf8View
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => {
            unreachable!("gathers_parts returns false for {}", values.data_type())
        }
    };
    minify_inner(gathered.as_ref())
}

/// Copies `ranges` of `values` with `MutableArrayData`.
fn gather_ranges_copy(
    values: &dyn Array,
    ranges: &[Range<usize>],
    len: usize,
) -> Result<ArrayRef, ArrowError> {
    let data = values.to_data();
    // Exact byte capacities let `minify` reuse the gathered buffers
    fn bytes<O: OffsetSizeTrait>(data: &ArrayData, ranges: &[Range<usize>]) -> usize {
        let o = data.buffer::<O>(0);
        ranges
            .iter()
            .map(|r| (o[r.end] - o[r.start]).as_usize())
            .sum()
    }
    let capacities = match values.data_type() {
        DataType::Utf8 | DataType::Binary => {
            Capacities::Binary(len, Some(bytes::<i32>(&data, ranges)))
        }
        DataType::LargeUtf8 | DataType::LargeBinary => {
            Capacities::Binary(len, Some(bytes::<i64>(&data, ranges)))
        }
        _ => Capacities::Array(len),
    };
    let mut mutable = MutableArrayData::with_capacities(vec![&data], false, capacities);
    for r in ranges {
        mutable.try_extend(0, r.start, r.end)?;
    }
    Ok(make_array(mutable.freeze()))
}

/// Returns the offsets of `ranges` of rows back to back, plus the child
/// ranges that the valid rows reference. Null rows get an empty range so that
/// `minify` of the result gathers nothing again.
fn gather_offsets<O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
    nulls: Option<&NullBuffer>,
    ranges: &[Range<usize>],
) -> (OffsetBuffer<O>, Vec<Range<usize>>) {
    let mut gathered = Vec::with_capacity(ranges.iter().map(|r| r.len()).sum::<usize>() + 1);
    gathered.push(O::zero());
    let mut child_ranges = vec![];
    let mut extend = |start: usize, end: usize, valid: bool| {
        let last = gathered[gathered.len() - 1];
        if valid {
            let base = offsets[start];
            gathered.extend(offsets[start + 1..=end].iter().map(|o| last + (*o - base)));
            push_range(&mut child_ranges, base.as_usize()..offsets[end].as_usize());
        } else {
            gathered.extend(std::iter::repeat_n(last, end - start));
        }
    };
    let nulls = nulls.filter(|n| n.null_count() > 0);
    for r in ranges {
        match nulls {
            None => extend(r.start, r.end, true),
            Some(nulls) => {
                let mut null_start = r.start;
                for (s, e) in nulls.inner().slice(r.start, r.len()).set_slices() {
                    extend(null_start, r.start + s, false);
                    extend(r.start + s, r.start + e, true);
                    null_start = r.start + e;
                }
                extend(null_start, r.end, false);
            }
        }
    }
    let offsets = OffsetBuffer::new(gathered.into());
    (offsets, child_ranges)
}

fn gather_list<O: OffsetSizeTrait>(
    array: &GenericListArray<O>,
    field: &FieldRef,
    ranges: &[Range<usize>],
) -> Result<ArrayRef, ArrowError> {
    let len = ranges.iter().map(|r| r.len()).sum();
    let (offsets, child_ranges) = gather_offsets(array.offsets(), array.nulls(), ranges);
    let values = gather_ranges(array.values().as_ref(), &child_ranges)?;
    let nulls = gather_nulls(array.nulls(), ranges, len);
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(field),
        offsets,
        values,
        nulls,
    )?))
}

fn gather_run<R: RunEndIndexType>(
    array: &RunArray<R>,
    ranges: &[Range<usize>],
) -> Result<ArrayRef, ArrowError> {
    let mut run_ends = vec![];
    let mut value_ranges = vec![];
    let mut len = 0;
    for r in ranges.iter().filter(|r| !r.is_empty()) {
        let slice = array.slice(r.start, r.len());
        let ends = slice.run_ends();
        let (start, end) = (
            ends.get_start_physical_index(),
            ends.get_end_physical_index(),
        );
        let mut sliced = ends.sliced_values().map(|e| len + e.as_usize());
        // A range that starts in the run where the previous range ended
        // extends that run. Otherwise every range that hits a long run would
        // copy the run value again.
        if continues_run(&value_ranges, start) {
            let first = sliced.next().expect("non-empty range");
            *run_ends.last_mut().expect("previous run") = R::Native::usize_as(first);
            push_range(&mut value_ranges, start + 1..end + 1);
        } else {
            push_range(&mut value_ranges, start..end + 1);
        }
        run_ends.extend(sliced.map(R::Native::usize_as));
        len += r.len();
    }
    let values = gather_ranges(array.values().as_ref(), &value_ranges)?;
    Ok(new_run_array::<R>(
        array.data_type(),
        run_ends.into(),
        len,
        values,
    ))
}

/// Returns a run array of type `data_type`. `RunArray::try_new` would use
/// default field names instead of the names of `data_type`.
fn new_run_array<R: RunEndIndexType>(
    data_type: &DataType,
    run_ends: ScalarBuffer<R::Native>,
    len: usize,
    values: ArrayRef,
) -> ArrayRef {
    assert_eq!(run_ends.len(), values.len(), "one value per run");
    // `RunEndBuffer::new` checks the run ends
    let run_ends = RunEndBuffer::new(run_ends, 0, len);
    // SAFETY: `data_type` is the type of a valid input whose values `minify`
    // copied without changing their type, and there is one value per run
    Arc::new(unsafe { RunArray::<R>::new_unchecked(data_type.clone(), run_ends, values) })
}

/// Returns `true` if the last gathered value range ends with run `start`.
fn continues_run(value_ranges: &[Range<usize>], start: usize) -> bool {
    value_ranges.last().is_some_and(|v| v.end == start + 1)
}

fn gather_nulls(
    nulls: Option<&NullBuffer>,
    ranges: &[Range<usize>],
    len: usize,
) -> Option<NullBuffer> {
    let nulls = nulls.filter(|n| n.null_count() > 0)?.inner();
    let offset = nulls.offset();
    let values = nulls.values();
    let mut builder = BooleanBufferBuilder::new(len);
    for r in ranges {
        builder.append_packed_range(r.start + offset..r.end + offset, values);
    }
    let nulls = NullBuffer::new(builder.build());
    (nulls.null_count() > 0).then_some(nulls)
}

/// Returns the dense union of `ranges` of `array`. The result shares the
/// children of `array`.
fn select_dense_union(
    array: &UnionArray,
    fields: &UnionFields,
    ranges: &[Range<usize>],
    len: usize,
) -> Result<UnionArray, ArrowError> {
    let old_type_ids = array.type_ids();
    let old_offsets = array.offsets().expect("dense union has offsets");
    let mut type_ids = Vec::with_capacity(len);
    let mut offsets = Vec::with_capacity(len);
    for r in ranges {
        type_ids.extend_from_slice(&old_type_ids[r.clone()]);
        offsets.extend_from_slice(&old_offsets[r.clone()]);
    }
    let children = fields
        .iter()
        .map(|(type_id, _)| Arc::clone(array.child(type_id)))
        .collect();
    UnionArray::try_new(
        fields.clone(),
        type_ids.into(),
        Some(offsets.into()),
        children,
    )
}

/// Returns minified offsets and child for a list or map array.
fn minify_list_child<O: OffsetSizeTrait>(
    offsets: &OffsetBuffer<O>,
    values: &dyn Array,
    nulls: Option<&NullBuffer>,
) -> Result<(OffsetBuffer<O>, ArrayRef), ArrowError> {
    match nulls_with_ranges(offsets, nulls) {
        None => {
            let (offsets, range) = rebase_offsets(offsets);
            Ok((
                offsets,
                minify_inner(&values.slice(range.start, range.len()))?,
            ))
        }
        Some(nulls) => {
            let (offsets, ranges) = gather_offsets(
                offsets,
                Some(nulls),
                std::slice::from_ref(&(0..offsets.len() - 1)),
            );
            Ok((offsets, gather_ranges(values, &ranges)?))
        }
    }
}

fn minify_primitive<T: ArrowPrimitiveType>(array: &PrimitiveArray<T>) -> PrimitiveArray<T> {
    PrimitiveArray::<T>::new(
        minify_scalar_buffer(array.values()),
        minify_nulls(array.nulls()),
    )
    .with_data_type(array.data_type().clone())
}

fn minify_bytes<T: ByteArrayType>(array: &GenericByteArray<T>) -> GenericByteArray<T> {
    let (offsets, values) = match nulls_with_ranges(array.offsets(), array.nulls()) {
        None => {
            let (offsets, range) = rebase_offsets(array.offsets());
            let values = minify_buffer(&array.values().slice_with_length(range.start, range.len()));
            (offsets, values)
        }
        Some(nulls) => {
            let (offsets, ranges) = gather_offsets(
                array.offsets(),
                Some(nulls),
                std::slice::from_ref(&(0..array.len())),
            );
            let bytes = array.values().as_slice();
            let mut values = Vec::with_capacity(offsets[offsets.len() - 1].as_usize());
            for r in ranges {
                values.extend_from_slice(&bytes[r]);
            }
            (offsets, Buffer::from_vec(values))
        }
    };
    // SAFETY: the offsets start at zero, never decrease and end at
    // `values.len()`. Each valid row keeps its byte string from the valid
    // input, and each null row has an empty range.
    unsafe { GenericByteArray::new_unchecked(offsets, values, minify_nulls(array.nulls())) }
}

/// A byte range `start..end` within a byte-view data buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ViewRange {
    buffer: u32,
    start: usize,
    end: usize,
}

/// The destination of a copied [`ViewRange`] in the minified buffers.
#[derive(Clone, Copy)]
struct MovedRange {
    buffer: u32,
    offset: u32,
}

/// The out-of-line bytes that the valid rows of a view array reference.
struct ViewData {
    /// The disjoint, sorted ranges. Bytes that several views share appear once.
    merged: Vec<ViewRange>,
    /// The bytes in `merged` per data buffer
    referenced: Vec<usize>,
    /// `true` if a null row has a non-empty view, inline or out of line
    null_views: bool,
}

/// Merges the out-of-line ranges of the valid views of `array`.
///
/// Null rows reference nothing. `minify` gives them an empty view, as it
/// gives null rows of a byte array an empty range.
fn view_data<T: ByteViewType + ?Sized>(
    array: &GenericByteViewArray<T>,
    nulls: Option<&NullBuffer>,
) -> ViewData {
    let mut merged: Vec<ViewRange> = vec![];
    let mut needs_sort = false;
    // This pass visits only the null rows. The loop below then reads the null
    // bit only for an out-of-line view.
    let mut null_views =
        nulls.is_some_and(|n| (!n.inner()).set_indices().any(|i| array.views()[i] != 0));
    for (i, v) in array.views().iter().enumerate() {
        let len = *v as u32;
        if len <= MAX_INLINE_VIEW_LEN {
            continue;
        }
        if nulls.is_some_and(|n| n.is_null(i)) {
            null_views = true;
            continue;
        }
        let view = ByteView::from(*v);
        // A data buffer can be longer than `u32::MAX`, so the end can overflow `u32`
        let start = view.offset as usize;
        let range = ViewRange {
            buffer: view.buffer_index,
            start,
            end: start + len as usize,
        };
        // Builders and `gc` write views in order, so merging on the fly avoids
        // allocating a per-row vector and sorting on the common path.
        match merged.last_mut() {
            Some(last) if last.buffer == range.buffer && range.start >= last.start => {
                if range.start <= last.end {
                    last.end = last.end.max(range.end);
                } else {
                    merged.push(range);
                }
            }
            Some(last) => {
                if range.buffer <= last.buffer {
                    needs_sort = true;
                }
                merged.push(range);
            }
            None => merged.push(range),
        }
    }
    if needs_sort {
        merged.sort_unstable();
        let mut write = 0;
        for read in 1..merged.len() {
            let range = merged[read];
            let last = &mut merged[write];
            if last.buffer == range.buffer && range.start <= last.end {
                last.end = last.end.max(range.end);
            } else {
                write += 1;
                merged[write] = range;
            }
        }
        merged.truncate(write + 1);
    }
    let mut referenced = vec![0; array.data_buffers().len()];
    for r in &merged {
        referenced[r.buffer as usize] += r.end - r.start;
    }
    ViewData {
        merged,
        referenced,
        null_views,
    }
}

/// Returns `true` if `minify` keeps `buffer`, a data buffer whose valid
/// views reference `referenced` distinct bytes. The views must reference
/// every byte, and the allocation must not be oversized.
fn keeps_view_buffer(buffer: &Buffer, referenced: usize) -> bool {
    referenced > 0 && referenced == buffer.len() && !is_oversized(buffer)
}

/// A data buffer smaller than this is small. This is the first block size of
/// `GenericByteViewBuilder`.
const SMALL_VIEW_BUFFER: usize = 8 * 1024;

/// Clears `kept` for the small kept buffers if the result would otherwise
/// hold two or more small buffers, counting the new buffer of the copied
/// ranges. `minify` then copies them into one buffer.
///
/// Each buffer has its own allocation and reference count, and code that
/// clones the buffer list per row is quadratic in the number of buffers, see
/// <https://github.com/apache/datafusion/issues/27390>. The result has at most
/// one small buffer, so a second call keeps all buffers.
fn merge_small_view_buffers(buffers: &[Buffer], merged: &[ViewRange], kept: &mut [bool]) {
    let is_small = |i: usize| kept[i] && buffers[i].len() < SMALL_VIEW_BUFFER;
    let small = (0..buffers.len()).filter(|i| is_small(*i)).count();
    let copies = merged.iter().any(|r| !kept[r.buffer as usize]);
    if small + usize::from(copies) < 2 {
        return;
    }
    for (i, b) in buffers.iter().enumerate() {
        if b.len() < SMALL_VIEW_BUFFER {
            kept[i] = false;
        }
    }
}

/// Byte views can share bytes, appear out of order and leave gaps in the
/// data buffers.
///
/// `minify` keeps each data buffer whose bytes the valid views all reference,
/// except small buffers that [`merge_small_view_buffers`] merges. It copies the referenced ranges of the other buffers back to back into new
/// buffers, and moves each view to the copy of its range. Views that share
/// bytes keep sharing them. Unreferenced buffers go away.
fn minify_byte_view<T: ByteViewType + ?Sized>(
    array: &GenericByteViewArray<T>,
) -> GenericByteViewArray<T> {
    let nulls = minify_nulls(array.nulls());
    let ViewData {
        merged,
        referenced,
        null_views,
    } = view_data(array, nulls.as_ref());
    let old_buffers = array.data_buffers();
    let mut kept: Vec<bool> = old_buffers
        .iter()
        .zip(&referenced)
        .map(|(b, r)| keeps_view_buffer(b, *r))
        .collect();
    merge_small_view_buffers(old_buffers, &merged, &mut kept);
    if !null_views && kept.iter().all(|k| *k) {
        let views = minify_scalar_buffer(array.views());
        // SAFETY: the views, data buffers and null bits are those of the
        // valid input
        return unsafe { GenericByteViewArray::new_unchecked(views, old_buffers.clone(), nulls) };
    }

    // The new buffer index and offset of each copied range in `merged`
    let copied: Vec<usize> = (0..merged.len())
        .filter(|i| !kept[merged[*i].buffer as usize])
        .collect();
    let kept_count = kept.iter().filter(|k| **k).count();
    // The new index of each kept buffer
    let mut new_index = vec![0u32; old_buffers.len()];
    let mut buffers = Vec::with_capacity(kept_count + usize::from(!copied.is_empty()));
    for (i, b) in old_buffers.iter().enumerate().filter(|(i, _)| kept[*i]) {
        new_index[i] = buffers.len() as u32;
        buffers.push(b.clone());
    }
    let mut moved = vec![
        MovedRange {
            buffer: 0,
            offset: 0
        };
        merged.len()
    ];
    let mut start = 0;
    while start < copied.len() {
        // A view offset is a `u32`. `gc` limits a buffer to `i32::MAX` bytes.
        let mut end = start;
        let mut len = 0usize;
        while end < copied.len() {
            let range = merged[copied[end]];
            let range_len = range.end - range.start;
            if end > start && len + range_len > i32::MAX as usize {
                break;
            }
            len += range_len;
            end += 1;
        }
        let mut bytes = Vec::with_capacity(len);
        for i in &copied[start..end] {
            let range = merged[*i];
            moved[*i] = MovedRange {
                buffer: buffers.len() as u32,
                offset: bytes.len() as u32,
            };
            bytes.extend_from_slice(&old_buffers[range.buffer as usize][range.start..range.end]);
        }
        buffers.push(Buffer::from_vec(bytes));
        start = end;
    }

    let mut views: Vec<u128> = array
        .views()
        .iter()
        .enumerate()
        .map(|(i, v)| {
            let len = *v as u32;
            if len <= MAX_INLINE_VIEW_LEN {
                return *v;
            }
            if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
                return 0;
            }
            let view = ByteView::from(*v);
            let (b, o) = (view.buffer_index, view.offset);
            if kept[b as usize] {
                return view.with_buffer_index(new_index[b as usize]).as_u128();
            }
            let r = merged.partition_point(|m| (m.buffer, m.start) <= (b, o as usize)) - 1;
            let dst = moved[r];
            view.with_buffer_index(dst.buffer)
                .with_offset(dst.offset + (o as usize - merged[r].start) as u32)
                .as_u128()
        })
        .collect();
    // The inline views of null rows
    if let Some(nulls) = &nulls {
        for i in (!nulls.inner()).set_indices() {
            views[i] = 0;
        }
    }
    // SAFETY: every view of a valid row points at a copy of its bytes or at
    // its kept buffer, and null rows have an empty view
    unsafe { GenericByteViewArray::new_unchecked(views.into(), buffers.into(), nulls) }
}

fn minify_list<O: OffsetSizeTrait>(
    array: &GenericListArray<O>,
    field: &FieldRef,
) -> Result<ArrayRef, ArrowError> {
    let (offsets, values) = minify_list_child(array.offsets(), array.values(), array.nulls())?;
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(field),
        offsets,
        values,
        minify_nulls(array.nulls()),
    )?))
}

/// The child rows that a set of list views references.
struct ListViewChild {
    /// The disjoint, sorted child ranges of the valid non-empty views
    merged: Vec<Range<usize>>,
    /// `true` if a null view has a non-zero offset or size
    null_views: bool,
    /// The largest offset of an empty valid view. Validation requires it to
    /// lie inside the child, so the child slice must not cut it off.
    empty_end: usize,
}

/// Returns `(valid, offset, size)` for each row of `array`.
fn list_views<O: OffsetSizeTrait>(
    array: &GenericListViewArray<O>,
) -> impl Iterator<Item = (bool, usize, usize)> + '_ {
    let offsets = array.offsets().iter().zip(array.sizes());
    offsets
        .enumerate()
        .map(|(i, (o, s))| (array.is_valid(i), o.as_usize(), s.as_usize()))
}

/// Merges the child ranges of the views of `array`.
fn list_view_child<O: OffsetSizeTrait>(array: &GenericListViewArray<O>) -> ListViewChild {
    let mut merged: Vec<Range<usize>> = vec![];
    let mut needs_sort = false;
    let mut null_views = false;
    let mut empty_end = 0;
    let mut push = |offset: usize, size: usize| {
        if size == 0 {
            empty_end = empty_end.max(offset);
            return;
        }
        let range = offset..offset + size;
        match merged.last_mut() {
            Some(last) if range.start >= last.start => {
                if range.start <= last.end {
                    last.end = last.end.max(range.end);
                } else {
                    merged.push(range);
                }
            }
            Some(_) => {
                needs_sort = true;
                merged.push(range);
            }
            None => merged.push(range),
        }
    };
    let offsets = array.offsets().iter().zip(array.sizes());
    match array.nulls().filter(|n| n.null_count() > 0) {
        None => {
            for (o, s) in offsets {
                push(o.as_usize(), s.as_usize());
            }
        }
        Some(nulls) => {
            for (i, (o, s)) in offsets.enumerate() {
                let (offset, size) = (o.as_usize(), s.as_usize());
                if nulls.is_null(i) {
                    null_views |= offset != 0 || size != 0;
                } else {
                    push(offset, size);
                }
            }
        }
    }
    if needs_sort {
        merged.sort_unstable_by_key(|r| r.start);
        let mut write = 0;
        for read in 1..merged.len() {
            let range = merged[read].clone();
            let last = &mut merged[write];
            if range.start <= last.end {
                last.end = last.end.max(range.end);
            } else {
                write += 1;
                merged[write] = range;
            }
        }
        merged.truncate(write + 1);
    }
    ListViewChild {
        merged,
        null_views,
        empty_end,
    }
}

/// List views can overlap, appear out of order and leave gaps in the child.
///
/// `minify` merges the child ranges of the valid views into disjoint ranges.
/// It copies these ranges back to back into a new child, and moves each view
/// by the size of the gaps before it. Overlapping views stay shared, and the
/// gaps go away. If the valid views cover one range, `minify` slices the
/// child to it instead of a copy.
///
/// Null rows get an offset and a size of zero. Valid empty views also get an
/// offset of zero, unless `minify` reuses the offsets buffer unchanged.
fn minify_list_view<O: OffsetSizeTrait>(
    array: &GenericListViewArray<O>,
    field: &FieldRef,
) -> Result<ArrayRef, ArrowError> {
    let nulls = minify_nulls(array.nulls());

    let ListViewChild {
        merged,
        null_views,
        empty_end,
    } = list_view_child(array);

    // The offset in the new child of the first row of each merged range
    let mut bases = Vec::with_capacity(merged.len());
    let mut len = 0;
    for r in &merged {
        bases.push(len);
        len += r.len();
    }
    let moved = |offset: usize| {
        let i = merged.partition_point(|r| r.start <= offset) - 1;
        bases[i] + offset - merged[i].start
    };

    let remap = |map_offset: &dyn Fn(usize) -> usize| -> (ScalarBuffer<O>, ScalarBuffer<O>) {
        let (offsets, sizes) = list_views(array)
            .map(|(valid, offset, size)| match valid && size > 0 {
                true => (O::usize_as(map_offset(offset)), O::usize_as(size)),
                false => (O::zero(), O::zero()),
            })
            .unzip::<_, _, Vec<_>, Vec<_>>();
        (offsets.into(), sizes.into())
    };

    let (offsets, sizes, values) = match merged.as_slice() {
        [] | [_] => {
            let range = merged.first().cloned().unwrap_or(0..0);
            let values = minify_inner(&array.values().slice(range.start, range.len()))?;
            if range.start == 0 && !null_views && empty_end <= range.end {
                let offsets = minify_scalar_buffer(array.offsets());
                let sizes = minify_scalar_buffer(array.sizes());
                (offsets, sizes, values)
            } else {
                let (offsets, sizes) = remap(&|offset| offset - range.start);
                (offsets, sizes, values)
            }
        }
        _ => {
            let values = gather_ranges(array.values().as_ref(), &merged)?;
            let (offsets, sizes) = remap(&moved);
            (offsets, sizes, values)
        }
    };
    Ok(Arc::new(GenericListViewArray::<O>::try_new(
        Arc::clone(field),
        offsets,
        sizes,
        values,
        nulls,
    )?))
}

/// Dense unions keep only the child rows that a row references, in ascending
/// order. Rows that reference the same child row keep sharing it. Sparse
/// unions slice every child to the union's rows.
fn minify_union(
    array: &UnionArray,
    fields: &UnionFields,
    mode: UnionMode,
) -> Result<ArrayRef, ArrowError> {
    let type_ids = minify_scalar_buffer(array.type_ids());
    match mode {
        // `UnionArray::slice` already slices the children of a sparse union
        UnionMode::Sparse => {
            let children = fields
                .iter()
                .map(|(type_id, _)| minify_inner(array.child(type_id).as_ref()))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Arc::new(UnionArray::try_new(
                fields.clone(),
                type_ids,
                None,
                children,
            )?))
        }
        UnionMode::Dense => {
            let old_offsets = array.offsets().expect("dense union has offsets");
            let mut next = [0i32; 128];
            let monotonic =
                array
                    .type_ids()
                    .iter()
                    .zip(old_offsets.iter())
                    .all(|(&id, &offset)| {
                        let expected = &mut next[id as usize];
                        let ok = offset == *expected;
                        *expected += 1;
                        ok
                    });
            if monotonic
                && fields
                    .iter()
                    .all(|(id, _)| next[id as usize] as usize == array.child(id).len())
            {
                let children = fields
                    .iter()
                    .map(|(type_id, _)| minify_inner(array.child(type_id).as_ref()))
                    .collect::<Result<Vec<_>, _>>()?;
                let offsets = Some(minify_scalar_buffer(old_offsets));
                return Ok(Arc::new(UnionArray::try_new(
                    fields.clone(),
                    type_ids,
                    offsets,
                    children,
                )?));
            }
            let DenseUnionRows {
                offsets,
                mut indices,
                in_order,
            } = dense_union_rows(array, fields);
            if in_order
                && fields
                    .iter()
                    .all(|(id, _)| indices[id as usize].len() == array.child(id).len())
            {
                let children = fields
                    .iter()
                    .map(|(type_id, _)| minify_inner(array.child(type_id).as_ref()))
                    .collect::<Result<Vec<_>, _>>()?;
                let offsets = Some(minify_scalar_buffer(old_offsets));
                return Ok(Arc::new(UnionArray::try_new(
                    fields.clone(),
                    type_ids,
                    offsets,
                    children,
                )?));
            }
            let children = fields
                .iter()
                .map(|(type_id, _)| {
                    let child = array.child(type_id).as_ref();
                    // `take` copies shared rows of a nested dense union once
                    // per row. `gather_ranges` keeps shared child rows shared.
                    let mut ranges = vec![];
                    for i in std::mem::take(&mut indices[type_id as usize]) {
                        push_range(&mut ranges, i as usize..i as usize + 1);
                    }
                    gather_ranges(child, &ranges)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let offsets = Some(ScalarBuffer::from(offsets));
            // SAFETY: each row keeps its type id, and its new offset indexes
            // the child row that `gather_ranges` copied for it
            Ok(Arc::new(unsafe {
                UnionArray::new_unchecked(fields.clone(), type_ids, offsets, children)
            }))
        }
    }
}

/// The child rows that a set of dense union rows references.
struct DenseUnionRows {
    /// The new offset of each row
    offsets: Vec<i32>,
    /// The referenced child rows of each type id, in ascending order
    indices: [Vec<u32>; 128],
    /// `true` if every new offset equals the old offset
    in_order: bool,
}

/// Numbers the child rows that the rows of `array` reference in ascending
/// order. Rows that share a child row keep sharing it.
fn dense_union_rows(array: &UnionArray, fields: &UnionFields) -> DenseUnionRows {
    let rows = 0..array.len();
    let type_ids = array.type_ids();
    let old_offsets = array.offsets().expect("dense union has offsets");
    // Type ids are in `0..128`, so fixed-size stack arrays can index them
    let mut indices: [Vec<u32>; 128] = [const { Vec::new() }; 128];
    // The smallest and largest offset per type id. The lookup tables span
    // only these offsets, so the cost depends on the rows and not on the
    // child length.
    let mut bounds = [(i32::MAX, -1); 128];
    for i in rows.clone() {
        let (min, max) = &mut bounds[type_ids[i] as usize];
        *min = (*min).min(old_offsets[i]);
        *max = (*max).max(old_offsets[i]);
    }
    // Maps each child row in the bounds to its new offset, or -1 if no row
    // uses it yet
    let mut new_offsets: [Vec<i32>; 128] = [const { Vec::new() }; 128];
    for (type_id, _) in fields.iter() {
        let (min, max) = bounds[type_id as usize];
        if max >= min {
            new_offsets[type_id as usize] = vec![-1; (max - min) as usize + 1];
        }
    }
    let mut used = [0usize; 128];
    for i in rows.clone() {
        let (type_id, offset) = (type_ids[i] as usize, old_offsets[i]);
        let slot = &mut new_offsets[type_id][(offset - bounds[type_id].0) as usize];
        if *slot == -1 {
            *slot = 0;
            used[type_id] += 1;
        }
    }
    // Numbers the used child rows in ascending order. Gathered ranges then
    // never go back, so a run-end encoded child copies each run value once.
    for (type_id, _) in fields.iter() {
        let (t, min) = (type_id as usize, bounds[type_id as usize].0);
        if used[t] == 0 {
            continue;
        }
        indices[t] = Vec::with_capacity(used[t]);
        for (j, new_offset) in new_offsets[t].iter_mut().enumerate() {
            if *new_offset == 0 {
                *new_offset = indices[t].len() as i32;
                indices[t].push((min as usize + j) as u32);
            }
        }
    }
    let mut in_order = true;
    let offsets = rows
        .map(|i| {
            let (type_id, offset) = (type_ids[i] as usize, old_offsets[i]);
            let new_offset = new_offsets[type_id][(offset - bounds[type_id].0) as usize];
            in_order &= new_offset == offset;
            new_offset
        })
        .collect();
    DenseUnionRows {
        offsets,
        indices,
        in_order,
    }
}

fn minify_dictionary<K: ArrowDictionaryKeyType>(
    array: &DictionaryArray<K>,
) -> Result<ArrayRef, ArrowError> {
    let (min, mask) = used_values(array.keys());
    let used_count = mask.count_set_bits();
    let all_used = min == 0 && mask.len() == array.values().len() && used_count == mask.len();
    if all_used && used_count <= 1 {
        let keys = minify_primitive(array.keys());
        let values = minify_inner(array.values().as_ref())?;
        return Ok(Arc::new(DictionaryArray::<K>::try_new(keys, values)?));
    }
    let DedupPlan {
        new_keys,
        ranges,
        has_duplicates,
    } = dedup_values(array.values().as_ref(), min, &mask, used_count)?;
    if all_used && !has_duplicates {
        let keys = minify_primitive(array.keys());
        let values = minify_inner(array.values().as_ref())?;
        return Ok(Arc::new(DictionaryArray::<K>::try_new(keys, values)?));
    }
    // The span of used keys bounds the cost, not the length of the values
    let mut remapped = vec![K::Native::ZERO; mask.len()];
    for old_idx in mask.set_indices() {
        remapped[old_idx] = K::Native::from_usize(new_keys[old_idx])
            .ok_or(ArrowError::DictionaryKeyOverflowError)?;
    }
    // Null keys can hold any value
    let keys = array.keys().unary(|k| {
        remapped
            .get(k.as_usize().wrapping_sub(min))
            .copied()
            .unwrap_or(K::Native::ZERO)
    });
    let keys = minify_primitive(&keys);
    let values = gather_ranges(array.values().as_ref(), &ranges)?;
    Ok(Arc::new(DictionaryArray::<K>::try_new(keys, values)?))
}

/// The key mapping and kept value ranges for deduplicating dictionary values.
struct DedupPlan {
    /// For each set bit `i` in `mask`, `new_keys[i]` is the deduplicated key.
    new_keys: Vec<usize>,
    /// Contiguous ranges of `values` indices to keep, in order of first
    /// occurrence.
    ranges: Vec<Range<usize>>,
    /// `true` if at least two referenced values are equal.
    has_duplicates: bool,
}

/// Returns a [`DedupPlan`] over the values selected by `mask` (starting at
/// `min`), preserving the order of first occurrence.
fn dedup_values(
    values: &dyn Array,
    min: usize,
    mask: &BooleanBuffer,
    used_count: usize,
) -> Result<DedupPlan, ArrowError> {
    if used_count == 0 {
        return Ok(DedupPlan {
            new_keys: vec![],
            ranges: vec![],
            has_duplicates: false,
        });
    }
    if used_count == 1 {
        let old_idx = mask.set_indices().next().expect("one set bit");
        return Ok(DedupPlan {
            new_keys: vec![0; mask.len()],
            ranges: std::iter::once(min + old_idx..min + old_idx + 1).collect(),
            has_duplicates: false,
        });
    }

    downcast_primitive_array! {
        values => Ok(dedup_byte_slices(min, mask, used_count, |i| {
            values.is_valid(i).then(|| values.values()[i].to_byte_slice())
        })),
        DataType::Null => {
            let first = mask.set_indices().next().expect("at least two set bits");
            Ok(DedupPlan {
                new_keys: vec![0; mask.len()],
                ranges: std::iter::once(min + first..min + first + 1).collect(),
                has_duplicates: true,
            })
        }
        DataType::Boolean => {
            let array = values.as_boolean();
            let mut seen = [None; 3];
            let mut new_keys = vec![0usize; mask.len()];
            let mut ranges = vec![];
            let mut kept = 0usize;
            let mut has_duplicates = false;
            for old_idx in mask.set_indices() {
                let old_key = old_idx + min;
                let slot = if array.is_null(old_key) {
                    0
                } else if array.value(old_key) {
                    2
                } else {
                    1
                };
                match seen[slot] {
                    Some(k) => {
                        new_keys[old_idx] = k;
                        has_duplicates = true;
                    }
                    None => {
                        seen[slot] = Some(kept);
                        new_keys[old_idx] = kept;
                        push_range(&mut ranges, old_key..old_key + 1);
                        kept += 1;
                    }
                }
            }
            Ok(DedupPlan {
                new_keys,
                ranges,
                has_duplicates,
            })
        }
        DataType::Utf8 => {
            let array = values.as_string::<i32>();
            Ok(dedup_byte_slices(min, mask, used_count, |i| {
                array.is_valid(i).then(|| array.value(i).as_bytes())
            }))
        }
        DataType::LargeUtf8 => {
            let array = values.as_string::<i64>();
            Ok(dedup_byte_slices(min, mask, used_count, |i| {
                array.is_valid(i).then(|| array.value(i).as_bytes())
            }))
        }
        DataType::Binary => {
            let array = values.as_binary::<i32>();
            Ok(dedup_byte_slices(min, mask, used_count, |i| {
                array.is_valid(i).then(|| array.value(i))
            }))
        }
        DataType::LargeBinary => {
            let array = values.as_binary::<i64>();
            Ok(dedup_byte_slices(min, mask, used_count, |i| {
                array.is_valid(i).then(|| array.value(i))
            }))
        }
        DataType::Utf8View => {
            let array = values.as_string_view();
            Ok(dedup_byte_slices(min, mask, used_count, |i| {
                array.is_valid(i).then(|| array.value(i).as_bytes())
            }))
        }
        DataType::BinaryView => {
            let array = values.as_binary_view();
            Ok(dedup_byte_slices(min, mask, used_count, |i| {
                array.is_valid(i).then(|| array.value(i))
            }))
        }
        DataType::FixedSizeBinary(_) => {
            let array = values.as_fixed_size_binary();
            Ok(dedup_byte_slices(min, mask, used_count, |i| {
                array.is_valid(i).then(|| array.value(i))
            }))
        }
        _ => dedup_nested(values, min, mask, used_count),
    }
}

fn dedup_byte_slices<'a>(
    min: usize,
    mask: &BooleanBuffer,
    used_count: usize,
    get: impl Fn(usize) -> Option<&'a [u8]>,
) -> DedupPlan {
    let mut table: HashMap<Option<&'a [u8]>, usize, RandomState> =
        HashMap::with_capacity_and_hasher(used_count, RandomState::with_seeds(0, 0, 0, 0));
    let mut new_keys = vec![0usize; mask.len()];
    let mut ranges = vec![];
    let mut kept = 0usize;
    let mut has_duplicates = false;
    for old_idx in mask.set_indices() {
        let old_key = old_idx + min;
        match table.entry(get(old_key)) {
            Entry::Vacant(e) => {
                e.insert(kept);
                new_keys[old_idx] = kept;
                push_range(&mut ranges, old_key..old_key + 1);
                kept += 1;
            }
            Entry::Occupied(e) => {
                new_keys[old_idx] = *e.get();
                has_duplicates = true;
            }
        }
    }
    DedupPlan {
        new_keys,
        ranges,
        has_duplicates,
    }
}

enum DedupBucket {
    One(usize, usize),
    Many(Vec<(usize, usize)>),
}

fn dedup_nested(
    values: &dyn Array,
    min: usize,
    mask: &BooleanBuffer,
    used_count: usize,
) -> Result<DedupPlan, ArrowError> {
    let eq = make_slot_eq(values)?;
    let hash_state = RandomState::with_seeds(0, 0, 0, 0);
    let mut table: HashMap<u64, DedupBucket, RandomState> =
        HashMap::with_capacity_and_hasher(used_count, RandomState::with_seeds(0, 0, 0, 0));
    let mut new_keys = vec![0usize; mask.len()];
    let mut ranges = vec![];
    let mut kept = 0usize;
    let mut has_duplicates = false;

    for old_idx in mask.set_indices() {
        let old_key = old_idx + min;
        let mut hasher = hash_state.build_hasher();
        hash_row(values, old_key, &mut hasher);
        let hash = hasher.finish();

        match table.entry(hash) {
            Entry::Vacant(e) => {
                e.insert(DedupBucket::One(old_key, kept));
                new_keys[old_idx] = kept;
                push_range(&mut ranges, old_key..old_key + 1);
                kept += 1;
            }
            Entry::Occupied(mut e) => match e.get_mut() {
                DedupBucket::One(prev_old, prev_new) => {
                    if eq(*prev_old, old_key) {
                        new_keys[old_idx] = *prev_new;
                        has_duplicates = true;
                    } else {
                        let prev = (*prev_old, *prev_new);
                        *e.get_mut() = DedupBucket::Many(vec![prev, (old_key, kept)]);
                        new_keys[old_idx] = kept;
                        push_range(&mut ranges, old_key..old_key + 1);
                        kept += 1;
                    }
                }
                DedupBucket::Many(entries) => {
                    if let Some(&(_, prev_new)) =
                        entries.iter().find(|&&(prev_old, _)| eq(prev_old, old_key))
                    {
                        new_keys[old_idx] = prev_new;
                        has_duplicates = true;
                    } else {
                        entries.push((old_key, kept));
                        new_keys[old_idx] = kept;
                        push_range(&mut ranges, old_key..old_key + 1);
                        kept += 1;
                    }
                }
            },
        }
    }

    Ok(DedupPlan {
        new_keys,
        ranges,
        has_duplicates,
    })
}

/// Hashes row `index` of `array` consistently with [`ArrayData::eq`].
fn hash_row(array: &dyn Array, index: usize, h: &mut impl Hasher) {
    downcast_primitive_array! {
        array => {
            if array.is_null(index) {
                0u8.hash(h);
            } else {
                1u8.hash(h);
                array.values()[index].to_byte_slice().hash(h);
            }
        }
        DataType::Null => 0u8.hash(h),
        DataType::Boolean => {
            let a = array.as_boolean();
            if a.is_null(index) {
                0u8.hash(h);
            } else {
                1u8.hash(h);
                a.value(index).hash(h);
            }
        }
        DataType::Utf8 => hash_bytes(array.as_bytes::<Utf8Type>(), index, h),
        DataType::LargeUtf8 => hash_bytes(array.as_bytes::<LargeUtf8Type>(), index, h),
        DataType::Binary => hash_bytes(array.as_bytes::<BinaryType>(), index, h),
        DataType::LargeBinary => hash_bytes(array.as_bytes::<LargeBinaryType>(), index, h),
        DataType::Utf8View => hash_byte_view(array.as_byte_view::<StringViewType>(), index, h),
        DataType::BinaryView => hash_byte_view(array.as_byte_view::<BinaryViewType>(), index, h),
        DataType::FixedSizeBinary(_) => {
            let a = array.as_fixed_size_binary();
            if a.is_null(index) {
                0u8.hash(h);
            } else {
                1u8.hash(h);
                a.value(index).hash(h);
            }
        }
        DataType::List(_) => hash_list(array.as_list::<i32>(), index, h),
        DataType::LargeList(_) => hash_list(array.as_list::<i64>(), index, h),
        DataType::ListView(_) => hash_list_view(array.as_list_view::<i32>(), index, h),
        DataType::LargeListView(_) => hash_list_view(array.as_list_view::<i64>(), index, h),
        DataType::FixedSizeList(_, size) => {
            let a = array.as_fixed_size_list();
            if a.is_null(index) {
                0u8.hash(h);
            } else {
                1u8.hash(h);
                let size = *size as usize;
                let start = index * size;
                let values = a.values().as_ref();
                for i in start..start + size {
                    hash_row(values, i, h);
                }
            }
        }
        DataType::Map(_, _) => {
            let a = array.as_map();
            if a.is_null(index) {
                0u8.hash(h);
            } else {
                1u8.hash(h);
                let start = a.offsets()[index].as_usize();
                let end = a.offsets()[index + 1].as_usize();
                (end - start).hash(h);
                let entries = a.entries();
                for i in start..end {
                    hash_row(entries, i, h);
                }
            }
        }
        DataType::Struct(_) => {
            let a = array.as_struct();
            if a.is_null(index) {
                0u8.hash(h);
            } else {
                1u8.hash(h);
                for col in a.columns() {
                    hash_row(col.as_ref(), index, h);
                }
            }
        }
        DataType::Union(_, _) => {
            let a = array.as_union();
            let type_id = a.type_id(index);
            type_id.hash(h);
            let offset = a.offsets().map(|o| o[index] as usize).unwrap_or(index);
            hash_row(a.child(type_id).as_ref(), offset, h);
        }
        DataType::Dictionary(key, _) => match key.as_ref() {
            DataType::Int8 => hash_dictionary(array.as_dictionary::<Int8Type>(), index, h),
            DataType::Int16 => hash_dictionary(array.as_dictionary::<Int16Type>(), index, h),
            DataType::Int32 => hash_dictionary(array.as_dictionary::<Int32Type>(), index, h),
            DataType::Int64 => hash_dictionary(array.as_dictionary::<Int64Type>(), index, h),
            DataType::UInt8 => hash_dictionary(array.as_dictionary::<UInt8Type>(), index, h),
            DataType::UInt16 => hash_dictionary(array.as_dictionary::<UInt16Type>(), index, h),
            DataType::UInt32 => hash_dictionary(array.as_dictionary::<UInt32Type>(), index, h),
            DataType::UInt64 => hash_dictionary(array.as_dictionary::<UInt64Type>(), index, h),
            _ => unreachable!("invalid dictionary key type"),
        },
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => hash_run(array.as_run::<Int16Type>(), index, h),
            DataType::Int32 => hash_run(array.as_run::<Int32Type>(), index, h),
            DataType::Int64 => hash_run(array.as_run::<Int64Type>(), index, h),
            _ => unreachable!("invalid run end type"),
        },
        _ => unreachable!("invalid data type"),
    }
}

fn hash_bytes<T: ByteArrayType>(array: &GenericByteArray<T>, index: usize, h: &mut impl Hasher) {
    if array.is_null(index) {
        0u8.hash(h);
    } else {
        1u8.hash(h);
        let bytes: &[u8] = array.value(index).as_ref();
        bytes.hash(h);
    }
}

fn hash_byte_view<T: ByteViewType + ?Sized>(
    array: &GenericByteViewArray<T>,
    index: usize,
    h: &mut impl Hasher,
) {
    if array.is_null(index) {
        0u8.hash(h);
    } else {
        1u8.hash(h);
        let bytes: &[u8] = array.value(index).as_ref();
        bytes.hash(h);
    }
}

fn hash_list<O: OffsetSizeTrait>(array: &GenericListArray<O>, index: usize, h: &mut impl Hasher) {
    if array.is_null(index) {
        0u8.hash(h);
    } else {
        1u8.hash(h);
        let start = array.offsets()[index].as_usize();
        let end = array.offsets()[index + 1].as_usize();
        (end - start).hash(h);
        let values = array.values().as_ref();
        for i in start..end {
            hash_row(values, i, h);
        }
    }
}

fn hash_list_view<O: OffsetSizeTrait>(
    array: &GenericListViewArray<O>,
    index: usize,
    h: &mut impl Hasher,
) {
    if array.is_null(index) {
        0u8.hash(h);
    } else {
        1u8.hash(h);
        let start = array.offsets()[index].as_usize();
        let size = array.sizes()[index].as_usize();
        size.hash(h);
        let values = array.values().as_ref();
        for i in start..start + size {
            hash_row(values, i, h);
        }
    }
}

fn hash_dictionary<K: ArrowDictionaryKeyType>(
    array: &DictionaryArray<K>,
    index: usize,
    h: &mut impl Hasher,
) {
    if array.keys().is_null(index) {
        0u8.hash(h);
    } else {
        1u8.hash(h);
        let key = array.keys().value(index).as_usize();
        hash_row(array.values().as_ref(), key, h);
    }
}

fn hash_run<R: RunEndIndexType>(array: &RunArray<R>, index: usize, h: &mut impl Hasher) {
    let physical = array.get_physical_index(index);
    hash_row(array.values().as_ref(), physical, h);
}

/// Returns `true` if [`ArrayData::eq`] differs from [`make_comparator`] on
/// `data_type`. `Dictionary` distinguishes a null key from a valid key to a
/// null value, and `Union` distinguishes nulls of different type ids.
fn uses_exact_data_eq(data_type: &DataType) -> bool {
    match data_type {
        DataType::Union(_, _) | DataType::Dictionary(_, _) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => uses_exact_data_eq(f.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| uses_exact_data_eq(f.data_type())),
        DataType::RunEndEncoded(_, values) => uses_exact_data_eq(values.data_type()),
        _ => false,
    }
}

/// Returns a predicate that reports whether slots `i` and `j` of `values` are
/// logically equal according to [`ArrayData::eq`].
fn make_slot_eq<'a>(
    values: &'a dyn Array,
) -> Result<Box<dyn Fn(usize, usize) -> bool + 'a>, ArrowError> {
    if uses_exact_data_eq(values.data_type()) {
        Ok(Box::new(move |i, j| {
            values.slice(i, 1).to_data() == values.slice(j, 1).to_data()
        }))
    } else {
        let cmp = make_comparator(values, values, SortOptions::default())?;
        Ok(Box::new(move |i, j| cmp(i, j) == Ordering::Equal))
    }
}

/// The merged run ends and kept value ranges for a run-end encoded array.
struct MergedRuns<T> {
    run_ends: Vec<T>,
    value_ranges: Vec<Range<usize>>,
}

/// Scans `len` runs for adjacent equal values using `eq`. Returns `None` if no
/// two adjacent runs are equal; otherwise returns the merged run ends and the
/// kept value ranges.
fn merge_adjacent_runs<R: RunEndIndexType>(
    run_ends: &RunEndBuffer<R::Native>,
    len: usize,
    eq: impl Fn(usize, usize) -> bool,
) -> Option<MergedRuns<R::Native>> {
    let first_dup = (1..len).find(|&i| eq(i - 1, i))?;
    let mut merged_ends = Vec::with_capacity(len);
    let mut value_ranges = vec![];
    let mut ends = run_ends.sliced_values();
    for _ in 0..first_dup {
        merged_ends.push(ends.next().expect("run end"));
    }
    push_range(&mut value_ranges, 0..first_dup);
    for (i, end) in (first_dup..len).zip(ends) {
        if eq(i - 1, i) {
            *merged_ends.last_mut().expect("previous run") = end;
        } else {
            merged_ends.push(end);
            push_range(&mut value_ranges, i..i + 1);
        }
    }
    Some(MergedRuns {
        run_ends: merged_ends,
        value_ranges,
    })
}

/// Dispatches [`merge_adjacent_runs`] with the null check hoisted out of the
/// loop when `nulls` has no null bits.
fn merge_runs_with_nulls<R: RunEndIndexType>(
    run_ends: &RunEndBuffer<R::Native>,
    len: usize,
    nulls: Option<&NullBuffer>,
    eq_valid: impl Fn(usize, usize) -> bool,
) -> Option<MergedRuns<R::Native>> {
    match nulls.filter(|n| n.null_count() > 0) {
        None => merge_adjacent_runs::<R>(run_ends, len, eq_valid),
        Some(nulls) => merge_adjacent_runs::<R>(run_ends, len, |i, j| {
            match (nulls.is_valid(i), nulls.is_valid(j)) {
                (false, false) => true,
                (true, true) => eq_valid(i, j),
                _ => false,
            }
        }),
    }
}

fn merge_bytes_runs<R: RunEndIndexType, T: ByteArrayType>(
    run_ends: &RunEndBuffer<R::Native>,
    array: &GenericByteArray<T>,
) -> Option<MergedRuns<R::Native>> {
    merge_runs_with_nulls::<R>(run_ends, array.len(), array.nulls(), |i, j| {
        let a: &[u8] = array.value(i).as_ref();
        let b: &[u8] = array.value(j).as_ref();
        a == b
    })
}

fn merge_byte_view_runs<R: RunEndIndexType, T: ByteViewType + ?Sized>(
    run_ends: &RunEndBuffer<R::Native>,
    array: &GenericByteViewArray<T>,
) -> Option<MergedRuns<R::Native>> {
    let views = array.views();
    let buffers = array.data_buffers();
    merge_runs_with_nulls::<R>(run_ends, array.len(), array.nulls(), |i, j| {
        let v1 = views[i];
        let v2 = views[j];
        if v1 == v2 {
            return true;
        }
        let len = v1 as u32;
        if len <= MAX_INLINE_VIEW_LEN || (v1 as u64) != (v2 as u64) {
            return false;
        }
        let a = ByteView::from(v1);
        let b = ByteView::from(v2);
        let len = len as usize;
        let sa = &buffers[a.buffer_index as usize][a.offset as usize..a.offset as usize + len];
        let sb = &buffers[b.buffer_index as usize][b.offset as usize..b.offset as usize + len];
        sa == sb
    })
}

/// Merges adjacent runs with equal values according to [`ArrayData::eq`].
/// Returns `None` if no adjacent runs are equal.
fn merge_equal_runs<R: RunEndIndexType>(
    run_ends: &RunEndBuffer<R::Native>,
    values: &dyn Array,
) -> Result<Option<MergedRuns<R::Native>>, ArrowError> {
    let len = values.len();
    if len <= 1 {
        return Ok(None);
    }
    downcast_primitive_array! {
        values => {
            let slice = values.values().as_ref();
            Ok(merge_runs_with_nulls::<R>(run_ends, len, values.nulls(), |i, j| {
                slice[i].to_byte_slice() == slice[j].to_byte_slice()
            }))
        }
        DataType::Null => Ok(Some(MergedRuns {
            run_ends: vec![R::Native::usize_as(run_ends.len())],
            value_ranges: std::iter::once(0..1).collect(),
        })),
        DataType::Boolean => {
            let array = values.as_boolean();
            let bits = array.values();
            Ok(merge_runs_with_nulls::<R>(run_ends, len, array.nulls(), |i, j| {
                bits.value(i) == bits.value(j)
            }))
        }
        DataType::Utf8 => Ok(merge_bytes_runs::<R, Utf8Type>(run_ends, values.as_bytes())),
        DataType::LargeUtf8 => Ok(merge_bytes_runs::<R, LargeUtf8Type>(run_ends, values.as_bytes())),
        DataType::Binary => Ok(merge_bytes_runs::<R, BinaryType>(run_ends, values.as_bytes())),
        DataType::LargeBinary => Ok(merge_bytes_runs::<R, LargeBinaryType>(run_ends, values.as_bytes())),
        DataType::Utf8View => Ok(merge_byte_view_runs::<R, StringViewType>(run_ends, values.as_byte_view())),
        DataType::BinaryView => Ok(merge_byte_view_runs::<R, BinaryViewType>(run_ends, values.as_byte_view())),
        DataType::FixedSizeBinary(_) => {
            let array = values.as_fixed_size_binary();
            Ok(merge_runs_with_nulls::<R>(run_ends, len, array.nulls(), |i, j| {
                array.value(i) == array.value(j)
            }))
        }
        _ => {
            let eq = make_slot_eq(values)?;
            Ok(merge_adjacent_runs::<R>(run_ends, len, eq))
        }
    }
}

fn minify_run<R: RunEndIndexType>(array: &RunArray<R>) -> Result<ArrayRef, ArrowError> {
    let run_ends = array.run_ends();
    let values = array.values_slice();
    if let Some(MergedRuns {
        run_ends,
        value_ranges,
    }) = merge_equal_runs::<R>(run_ends, values.as_ref())?
    {
        let run_ends = minify_scalar_buffer(&ScalarBuffer::from(run_ends));
        let values = gather_ranges(values.as_ref(), &value_ranges)?;
        return Ok(new_run_array::<R>(
            array.data_type(),
            run_ends,
            array.len(),
            values,
        ));
    }
    // The run ends are already minimal if the array uses all of them unchanged
    let run_ends = if run_ends.offset() == 0 && run_ends.len() == run_ends.max_value() {
        minify_scalar_buffer(run_ends.inner())
    } else {
        minify_scalar_buffer(&ScalarBuffer::from_iter(run_ends.sliced_values()))
    };
    let values = minify_inner(values.as_ref())?;
    Ok(new_run_array::<R>(
        array.data_type(),
        run_ends,
        array.len(),
        values,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::builder::{
        BinaryViewBuilder, Int32Builder, ListBuilder, MapBuilder, StringBuilder,
        StringDictionaryBuilder, StringViewBuilder, make_view,
    };
    use arrow_array::types::{Int8Type, IntervalMonthDayNanoType};
    use arrow_buffer::IntervalMonthDayNano;
    use arrow_data::ArrayData;
    use arrow_schema::{Field, Fields, IntervalUnit, TimeUnit, UnionFields};
    use std::collections::HashSet;

    const N: usize = 200;

    /// Returns the capacity and the number of all distinct allocations that
    /// `data` and its children reference.
    fn allocated_memory(data: &ArrayData) -> (usize, usize) {
        fn visit(data: &ArrayData, seen: &mut HashSet<*const u8>, total: &mut usize) {
            let buffers = data
                .buffers()
                .iter()
                .chain(data.nulls().map(|n| n.buffer()));
            for b in buffers {
                if seen.insert(b.data_ptr().as_ptr()) {
                    *total += b.capacity();
                }
            }
            data.child_data().iter().for_each(|c| visit(c, seen, total));
        }
        let mut total = 0;
        let mut seen = HashSet::new();
        visit(data, &mut seen, &mut total);
        (total, seen.len())
    }

    /// Sums the capacity of all distinct allocations, including children.
    fn allocated(data: &ArrayData) -> usize {
        allocated_memory(data).0
    }

    /// Collects the start pointer of every buffer, including children.
    fn pointers(data: &ArrayData, out: &mut Vec<*const u8>) {
        out.extend(data.buffers().iter().map(|b| b.as_ptr()));
        out.extend(data.nulls().map(|n| n.buffer().as_ptr()));
        data.child_data().iter().for_each(|c| pointers(c, out));
    }

    fn nulls_every(k: usize) -> NullBuffer {
        NullBuffer::from_iter((0..N).map(|i| i % k != 0))
    }

    /// Checks `minify` on several slices of `array`.
    fn check(array: ArrayRef) {
        let len = array.len();
        for (offset, slice_len) in [
            (0, len),
            (1, len - 2),
            (3, 4),
            (7, 1),
            (len / 2, len / 4),
            (len, 0),
        ] {
            let sliced = array.slice(offset, slice_len);
            let minified = minify(sliced.as_ref()).unwrap();
            let data = minified.to_data();
            data.validate_full().unwrap();
            assert_eq!(data, sliced.to_data(), "{offset} {slice_len}");
            assert_eq!(data.offset(), 0);
            assert_eq!(minified.data_type(), sliced.data_type());

            let before = allocated(&sliced.to_data());
            let after = allocated(&data);
            assert!(after <= before, "{after} > {before}");
            if slice_len <= len / 4 && before > 0 {
                assert!(after < before, "{offset} {slice_len}: {after} >= {before}");
            }

            // A second call copies nothing
            let again = minify(minified.as_ref()).unwrap();
            let (mut a, mut b) = (vec![], vec![]);
            pointers(&data, &mut a);
            pointers(&again.to_data(), &mut b);
            assert_eq!(a, b, "{offset} {slice_len}");
        }
    }

    fn int32s() -> ArrayRef {
        Arc::new(Int32Array::new(
            (0..N as i32).collect(),
            Some(nulls_every(3)),
        ))
    }

    fn strings() -> ArrayRef {
        Arc::new(StringArray::from_iter(
            (0..N).map(|i| (i % 4 != 0).then(|| format!("value-{i}"))),
        ))
    }

    fn string_views() -> ArrayRef {
        let mut b = StringViewBuilder::new().with_fixed_block_size(1024);
        for i in 0..N {
            match i % 3 {
                0 => b.append_null(),
                1 => b.append_value(format!("s{i}")),
                _ => b.append_value(format!("a string longer than twelve bytes {i}")),
            }
        }
        Arc::new(b.finish())
    }

    fn list_of_int32() -> ArrayRef {
        let mut b = ListBuilder::new(Int32Builder::new());
        for i in 0..N {
            if i % 5 == 0 {
                b.append_null();
            } else {
                b.append_value((0..(i % 4) as i32).map(Some));
            }
        }
        Arc::new(b.finish())
    }

    fn string_dictionary() -> ArrayRef {
        let mut b = StringDictionaryBuilder::<Int16Type>::new();
        for i in 0..N {
            if i % 7 == 0 {
                b.append_null();
            } else {
                b.append_value(format!("dict-{}", i % 50));
            }
        }
        Arc::new(b.finish())
    }

    #[test]
    fn test_primitive_and_null() {
        check(int32s());
        check(Arc::new(Int8Array::from_iter_values(
            (0..N).map(|i| i as i8),
        )));
        check(Arc::new(NullArray::new(N)));
    }

    #[test]
    fn test_decimal_temporal_interval() {
        check(Arc::new(
            Decimal128Array::from_iter_values((0..N).map(|i| i as i128))
                .with_precision_and_scale(20, 3)
                .unwrap(),
        ));
        check(Arc::new(
            TimestampNanosecondArray::from_iter_values((0..N).map(|i| i as i64))
                .with_timezone("+02:00"),
        ));
        check(Arc::new(Date32Array::from_iter_values(0..N as i32)));
        check(Arc::new(
            PrimitiveArray::<IntervalMonthDayNanoType>::from_iter_values(
                (0..N).map(|i| IntervalMonthDayNano::new(i as i32, 1, 2)),
            ),
        ));
        let array = minify(&TimestampNanosecondArray::from(vec![1]).with_timezone("UTC")).unwrap();
        assert_eq!(
            array.data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
        );
        assert_eq!(
            minify(&IntervalDayTimeArray::from(vec![None]))
                .unwrap()
                .data_type(),
            &DataType::Interval(IntervalUnit::DayTime)
        );
    }

    #[test]
    fn test_boolean() {
        let array = BooleanArray::new(
            BooleanBuffer::from_iter((0..N).map(|i| i % 3 == 0)),
            Some(nulls_every(5)),
        );
        check(Arc::new(array.clone()));
        // A bit offset that is not a multiple of 8
        let minified = minify(&array.slice(3, 10)).unwrap();
        assert_eq!(minified.as_boolean().values().offset(), 0);
        assert_eq!(minified.as_boolean().nulls().unwrap().offset(), 0);
    }

    #[test]
    fn test_nulls_without_nulls_are_dropped() {
        let array = Int32Array::new((0..N as i32).collect(), Some(nulls_every(100)));
        let minified = minify(&array.slice(1, 50)).unwrap();
        assert!(minified.nulls().is_none());
    }

    #[test]
    fn test_bytes() {
        check(strings());
        check(Arc::new(LargeStringArray::from_iter_values(
            (0..N).map(|i| format!("v{i}")),
        )));
        check(Arc::new(BinaryArray::from_iter_values(
            (0..N).map(|i| vec![i as u8; i % 5]),
        )));
        check(Arc::new(LargeBinaryArray::from_iter(
            (0..N).map(|i| (i % 2 == 0).then(|| vec![i as u8; 3])),
        )));
        check(Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                (0..N).map(|i| (i % 3 != 0).then_some([i as u8; 5])),
                5,
            )
            .unwrap(),
        ));

        let minified = minify(&strings().slice(10, 3)).unwrap();
        let minified = minified.as_string::<i32>();
        assert_eq!(minified.value_offsets()[0], 0);
        assert_eq!(minified.values().len(), "value-10value-11".len());
    }

    #[test]
    fn test_slice_at_zero_copies_offsets() {
        let sliced = strings().slice(0, N / 4);
        let minified = minify(sliced.as_ref()).unwrap();
        assert_eq!(minified.to_data(), sliced.to_data());
        assert!(!is_oversized(
            minified.as_string::<i32>().offsets().inner().inner()
        ));
    }

    #[test]
    fn test_byte_views() {
        check(string_views());
        let inline_only = BinaryViewArray::from_iter_values((0..N).map(|i| vec![i as u8; i % 12]));
        check(Arc::new(inline_only));

        // A slice with only inline values keeps no data buffers
        let minified = minify(&string_views().slice(1, 1)).unwrap();
        assert!(minified.as_string_view().data_buffers().is_empty());

        let mut b = BinaryViewBuilder::new();
        b.append_value([7u8; 100]);
        b.append_value([8u8; 2]);
        let minified = minify(&b.finish().slice(1, 1)).unwrap();
        assert!(minified.as_binary_view().data_buffers().is_empty());
    }

    /// Builds byte views over `buffers` from `(buffer, offset, len)` triples.
    fn byte_views(buffers: Vec<Buffer>, views: &[(u32, u32, u32)]) -> BinaryViewArray {
        let views = views
            .iter()
            .map(|(b, o, l)| {
                let bytes = &buffers[*b as usize][*o as usize..(*o + *l) as usize];
                make_view(bytes, *b, *o)
            })
            .collect();
        BinaryViewArray::new(views, Arc::from(buffers), None)
    }

    #[test]
    fn test_byte_views_inline_values_drop_data_buffers() {
        // Values of exactly 12 bytes are inline, so the data buffer is unused
        let buffer = Buffer::from_vec(vec![b'x'; 100]);
        let array = byte_views(vec![buffer], &vec![(0, 0, 12); N]);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        assert!(minified.as_binary_view().data_buffers().is_empty());
    }

    #[test]
    fn test_byte_views_copy_mostly_unused_buffer() {
        // One view references 13 of 500 bytes
        let array = byte_views(vec![Buffer::from_vec(vec![b'x'; 500])], &[(0, 7, 13)]);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        let buffers = minified.as_binary_view().data_buffers();
        assert_eq!(buffers.iter().map(|b| b.len()).sum::<usize>(), 13);
    }

    #[test]
    fn test_byte_views_copy_partly_used_buffers() {
        // Each buffer holds 50 unreferenced bytes. The referenced bytes of
        // both buffers move into one new buffer.
        let buffers = vec![
            Buffer::from_vec(vec![b'x'; 63]),
            Buffer::from_vec(vec![b'y'; 63]),
        ];
        let array = byte_views(buffers, &[(0, 0, 13), (1, 50, 13)]);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        let buffers = minified.as_binary_view().data_buffers();
        assert_eq!(buffers.len(), 1);
        assert_eq!(buffers[0].as_slice(), [[b'x'; 13], [b'y'; 13]].concat());
    }

    #[test]
    fn test_byte_views_reuse_fully_used_buffers() {
        let n = SMALL_VIEW_BUFFER as u32;
        let buffers = vec![
            Buffer::from_vec(vec![b'x'; n as usize]),
            Buffer::from_vec(vec![b'y'; 2 * n as usize]),
        ];
        let array = byte_views(buffers, &[(0, 0, n), (1, n, n), (1, 0, n)]);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        let (mut a, mut b) = (vec![], vec![]);
        pointers(&array.to_data(), &mut a);
        pointers(&minified.to_data(), &mut b);
        assert_eq!(a, b);
    }

    fn buffer_lens(array: &ArrayRef) -> Vec<usize> {
        let views = array.as_binary_view();
        views.data_buffers().iter().map(|b| b.len()).collect()
    }

    #[test]
    fn test_byte_views_merge_small_buffers() {
        // 50 fully used buffers of 13 bytes, as `concat` of one-row arrays gives
        let buffers = (0..50).map(|_| Buffer::from_vec(vec![b'x'; 13])).collect();
        let views: Vec<_> = (0..50).map(|b| (b, 0, 13)).collect();
        let array = byte_views(buffers, &views);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        assert_eq!(buffer_lens(&minified), [50 * 13]);
        // A second call keeps the merged buffer
        let (mut a, mut b) = (vec![], vec![]);
        pointers(&minified.to_data(), &mut a);
        pointers(&minify(&minified).unwrap().to_data(), &mut b);
        assert_eq!(a, b);
    }

    #[test]
    fn test_byte_views_merge_small_buffer_with_copied_ranges() {
        let n = SMALL_VIEW_BUFFER as u32;
        let buffers = vec![
            Buffer::from_vec(vec![b'x'; 13]),
            // Half used, so `minify` copies the used half
            Buffer::from_vec(vec![b'y'; 2 * n as usize]),
            Buffer::from_vec(vec![b'z'; n as usize]),
        ];
        let array = byte_views(buffers, &[(0, 0, 13), (1, 0, 20), (2, 0, n)]);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        // The large buffer stays, the small one joins the copied range
        assert_eq!(buffer_lens(&minified), [n as usize, 33]);
        let large = &minified.as_binary_view().data_buffers()[0];
        assert_eq!(large.as_ptr(), array.data_buffers()[2].as_ptr());
    }

    #[test]
    fn test_byte_views_keep_one_small_buffer() {
        let n = SMALL_VIEW_BUFFER as u32;
        let buffers = vec![
            Buffer::from_vec(vec![b'x'; 13]),
            Buffer::from_vec(vec![b'z'; n as usize]),
        ];
        let array = byte_views(buffers, &[(0, 0, 13), (1, 0, n)]);
        let minified = minify(&array).unwrap();
        let (mut a, mut b) = (vec![], vec![]);
        pointers(&array.to_data(), &mut a);
        pointers(&minified.to_data(), &mut b);
        assert_eq!(a, b);
    }

    #[test]
    fn test_byte_views_repeated_views_copy_bytes_once() {
        // `take` with repeated indices repeats views over a 1 MB buffer
        let mut builder = StringViewBuilder::new();
        for i in 0..10_000 {
            builder.append_value(format!("{i:0100}"));
        }
        let array = builder.finish();
        for (indices, distinct) in [
            (vec![0u32; 10_000], 1),
            ((0..10_000).map(|i| i % 2).collect(), 2),
            (vec![0u32; 5_000], 1),
        ] {
            let taken = take(&array, &UInt32Array::from(indices.clone()), None).unwrap();
            let minified = minify(&taken).unwrap();
            assert_eq!(minified.to_data(), taken.to_data());
            let minified = minified.as_string_view();
            let buffers: Vec<usize> = minified.data_buffers().iter().map(|b| b.len()).collect();
            assert_eq!(buffers, [100 * distinct]);
            assert_eq!(minified.views().inner().capacity(), 16 * indices.len());
        }
    }

    #[test]
    fn test_byte_views_null_rows_reference_nothing() {
        let mut builder = StringViewBuilder::new();
        for i in 0..10_000 {
            builder.append_value(format!("{i:0100}"));
        }
        let array = builder.finish();
        let mask = BooleanArray::from_iter((0..10_000).map(|i| Some(i != 0)));
        let array = crate::nullif::nullif(&array, &mask).unwrap();
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        let minified = minified.as_string_view();
        let buffers: Vec<usize> = minified.data_buffers().iter().map(|b| b.len()).collect();
        assert_eq!(buffers, [100]);
        assert_eq!(minified.value(0), format!("{:0100}", 0));
        assert!(minified.views()[1..].iter().all(|v| *v == 0));
    }

    #[test]
    fn test_byte_views_drop_unreferenced_small_buffers() {
        // 10000 buffers of 60 bytes, and the slice references 13 bytes of one
        let buffers: Vec<Buffer> = (0..10_000)
            .map(|_| Buffer::from_vec(vec![b'x'; 60]))
            .collect();
        let views: Vec<(u32, u32, u32)> = (0..10_000).map(|b| (b, 0, 13)).collect();
        let array = byte_views(buffers, &views);
        let minified = minify(&array.slice(0, 1)).unwrap();
        let buffers: Vec<usize> = minified
            .as_binary_view()
            .data_buffers()
            .iter()
            .map(|b| b.len())
            .collect();
        assert_eq!(buffers, [13]);
    }

    #[test]
    fn test_byte_views_copy_oversized_buffer() {
        let mut bytes = Vec::with_capacity(4096);
        bytes.extend_from_slice(&[b'x'; 100]);
        let array = byte_views(vec![Buffer::from_vec(bytes)], &[(0, 0, 100)]);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        assert_eq!(minified.as_binary_view().data_buffers()[0].capacity(), 100);
    }

    #[test]
    fn test_byte_views_null_rows_drop_inline_views() {
        let view = BinaryViewArray::from(vec![Some(&b"x"[..])]).views()[0];
        let nulls = NullBuffer::from(vec![true, false]);
        let array = BinaryViewArray::new(vec![view, view].into(), vec![], Some(nulls));
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        assert_eq!(minified.as_binary_view().views().as_ref(), &[view, 0]);
    }

    #[test]
    fn test_byte_views_drop_empty_buffer() {
        let n = SMALL_VIEW_BUFFER as u32;
        let buffers = vec![
            Buffer::from_vec(vec![b'x'; n as usize]),
            Buffer::from_vec(Vec::<u8>::new()),
        ];
        let array: ArrayRef = Arc::new(byte_views(buffers, &[(0, 0, n)]));
        let minified = minify(array.as_ref()).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        assert_eq!(buffer_lens(&minified), [n as usize]);
    }

    #[test]
    fn test_aliased_struct_columns() {
        let s: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..10_000).map(|i| format!("{i:0100}")),
        ));
        let field = |name| Arc::new(Field::new(name, DataType::Utf8, false));

        // Equal columns share one minified column
        let array = StructArray::from(vec![(field("x"), s.clone()), (field("y"), s.clone())])
            .slice(1, 9_999);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        let columns = minified.as_struct().columns();
        assert!(Arc::ptr_eq(&columns[0], &columns[1]));
        // 999900 value bytes rounded up to 64, and 10000 offsets
        assert_eq!(allocated(&minified.to_data()), 999_936 + 40_000);

        // Different slices of the same buffer are copied once per column.
        // Each column copies 900000 value bytes, rounded up to 64. Column `x`
        // starts at offset zero and copies its 9001 offsets with the same
        // rounding. Column `y` rebases its offsets into an exact-size buffer.
        let array = StructArray::from(vec![
            (field("x"), s.slice(0, 9_000)),
            (field("y"), s.slice(1_000, 9_000)),
        ]);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        assert_eq!(
            allocated(&minified.to_data()),
            2 * 900_032 + 36_032 + 36_004
        );
    }

    #[test]
    fn test_aliased_columns_empty_null_ranges() {
        // Exact-size buffers, with a null row every 50 rows
        let valid = StringArray::from_iter_values((0..N).map(|i| format!("{i:0100}")));
        let (offsets, values, _) = valid.into_parts();
        let offsets = OffsetBuffer::new(offsets.iter().copied().collect::<Vec<_>>().into());
        let values = Buffer::from_vec(values.to_vec());
        let s: ArrayRef = Arc::new(StringArray::new(offsets, values, Some(nulls_every(50))));
        let field = |name| Arc::new(Field::new(name, DataType::Utf8, true));
        let array = StructArray::from(vec![
            (field("x"), s.slice(0, N - 1)),
            (field("y"), s.slice(1, N - 1)),
        ]);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        for c in minified.as_struct().columns() {
            let c = c.as_string::<i32>();
            assert!(
                (0..c.len())
                    .filter(|i| c.is_null(*i))
                    .all(|i| c.value_length(i) == 0)
            );
        }
    }

    #[test]
    fn test_aliased_struct_columns_in_list() {
        let values: ArrayRef = Arc::new(Int32Array::from_iter_values(0..1024));
        let fields = Fields::from(vec![
            Field::new("x", DataType::Int32, false),
            Field::new("y", DataType::Int32, false),
        ]);
        let structs = StructArray::new(fields.clone(), vec![values.clone(), values], None);
        let list = ListArray::new(
            Arc::new(Field::new_list_field(DataType::Struct(fields), false)),
            OffsetBuffer::new(vec![0, 512, 513, 1024].into()),
            Arc::new(structs),
            Some(NullBuffer::from(vec![true, false, true])),
        );
        // The null middle row makes `minify` gather the child ranges
        let minified = minify(&list).unwrap();
        assert_eq!(minified.to_data(), list.to_data());
        let child = minified.as_list::<i32>().values().as_struct();
        assert_eq!(child.len(), 1023);
        assert!(Arc::ptr_eq(child.column(0), child.column(1)));
    }

    #[test]
    fn test_aliased_dictionary_values() {
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..10_000).map(|i| format!("{i:0100}")),
        ));
        let keys =
            |skip: i32| Int32Array::from_iter_values((0..10_000).filter(move |k| *k != skip));
        let field = |name| {
            Arc::new(Field::new_dictionary(
                name,
                DataType::Int32,
                DataType::Utf8,
                false,
            ))
        };
        let array = StructArray::from(vec![
            (
                field("x"),
                Arc::new(DictionaryArray::new(keys(0), values.clone())) as ArrayRef,
            ),
            (
                field("y"),
                Arc::new(DictionaryArray::new(keys(1), values.clone())) as ArrayRef,
            ),
        ]);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        // Each dictionary copies its 9999 used values: 9999 rebased keys,
        // 10000 offsets, and 999900 value bytes rounded up to 64
        let dictionary = 39_996 + 40_000 + 999_936;
        assert_eq!(allocated(&minified.to_data()), 2 * dictionary);
    }

    #[test]
    fn test_dense_union_table_spans_visible_offsets() {
        let n = 1_000_000;
        let child: ArrayRef = Arc::new(Int8Array::from(vec![7i8; n]));
        let fields = UnionFields::try_new([0], [Field::new("a", DataType::Int8, false)]).unwrap();
        let union = |type_ids: Vec<i8>, offsets: Vec<i32>| {
            let (type_ids, offsets) = (type_ids.into(), Some(offsets.into()));
            UnionArray::try_new(fields.clone(), type_ids, offsets, vec![child.clone()]).unwrap()
        };
        let rows = dense_union_rows(&union(vec![0; 3], vec![6, 5, 6]), &fields);
        assert_eq!(rows.offsets, [1, 0, 1]);
        assert_eq!(rows.indices[0], [5, 6]);
        let array = union(vec![0; n], (0..n as i32).collect());
        let minified = minify(&array.slice(5, 1)).unwrap();
        let minified = minified.as_union();
        assert_eq!(minified.child(0).as_primitive::<Int8Type>().values(), &[7]);
    }

    #[test]
    fn test_lists() {
        check(list_of_int32());
        let large = ListBuilder::new(StringBuilder::new());
        let mut large = large;
        for i in 0..N {
            large.append_value([Some(format!("x{i}")), None]);
        }
        let large = large.finish();
        let (field, offsets, values, nulls) = large.into_parts();
        let offsets = OffsetBuffer::new(offsets.iter().map(|o| *o as i64).collect());
        check(Arc::new(LargeListArray::new(field, offsets, values, nulls)));

        let minified = minify(&list_of_int32().slice(1, 2)).unwrap();
        // Rows 1 and 2 have 1 and 2 values
        assert_eq!(minified.as_list::<i32>().values().len(), 3);
    }

    #[test]
    fn test_map() {
        let mut b = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        for i in 0..N {
            if i % 6 == 0 {
                b.append(false).unwrap();
                continue;
            }
            for j in 0..i % 3 {
                b.keys().append_value(format!("k{j}"));
                b.values().append_value(j as i32);
            }
            b.append(true).unwrap();
        }
        check(Arc::new(b.finish()));
    }

    /// Builds list views in reverse order that overlap and leave gaps.
    fn list_view<O: OffsetSizeTrait>() -> GenericListViewArray<O> {
        let field = Arc::new(Field::new_list_field(DataType::Utf8, true));
        let values = strings();
        let offsets = (0..N).rev().map(|i| O::usize_as(i % (N - 5))).collect();
        let sizes = (0..N).map(|i| O::usize_as(i % 4)).collect();
        GenericListViewArray::new(field, offsets, sizes, values, Some(nulls_every(4)))
    }

    #[test]
    fn test_list_views() {
        check(Arc::new(list_view::<i32>()));
        check(Arc::new(list_view::<i64>()));

        let array = list_view::<i32>();
        let minified = minify(&array.slice(5, 3)).unwrap();
        let minified = minified.as_list_view::<i32>();
        // Rows 5, 6 and 7 overlap within child rows 192 to 194
        assert_eq!(minified.values().len(), 3);
        assert_eq!(minified.offsets().as_ref(), &[2, 1, 0]);
        assert_eq!(minified.sizes().as_ref(), &[1, 2, 3]);

        // The child ranges of views with a gap between them are copied back
        // to back, in child order
        let field = Arc::new(Field::new_list_field(DataType::Utf8, true));
        let gaps = ListViewArray::new(
            field,
            vec![150, 0].into(),
            vec![2, 2].into(),
            strings(),
            None,
        );
        let minified = minify(&gaps).unwrap();
        let minified = minified.as_list_view::<i32>();
        assert_eq!(minified.values().len(), 4);
        assert_eq!(minified.offsets().as_ref(), &[2, 0]);
        assert_eq!(minified.to_data(), gaps.to_data());
    }

    #[test]
    fn test_list_view_null_rows_get_empty_views() {
        let field = Arc::new(Field::new_list_field(DataType::Int32, true));
        let values = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let nulls = NullBuffer::from(vec![true, false]);
        let array = ListViewArray::new(
            field,
            vec![0, 1].into(),
            vec![3, 2].into(),
            values,
            Some(nulls),
        );
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        let minified = minified.as_list_view::<i32>();
        assert_eq!(minified.offsets().as_ref(), &[0, 0]);
        assert_eq!(minified.sizes().as_ref(), &[3, 0]);
    }

    #[test]
    fn test_fixed_size_list_of_struct() {
        let fields = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ]);
        let n = N * 2;
        let a: ArrayRef = Arc::new(Int32Array::from_iter_values(0..n as i32));
        let b: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..n).map(|i| format!("{i}")),
        ));
        let structs = StructArray::new(fields.clone(), vec![a, b], None);
        let field = Arc::new(Field::new_struct("item", fields, true));
        let array = FixedSizeListArray::new(field, 2, Arc::new(structs), Some(nulls_every(3)));
        check(Arc::new(array));
    }

    #[test]
    fn test_struct() {
        let fields = Fields::from(vec![
            Field::new("dict", string_dictionary().data_type().clone(), true),
            Field::new("list", list_of_int32().data_type().clone(), true),
            Field::new("view", DataType::Utf8View, true),
        ]);
        let array = StructArray::new(
            fields,
            vec![string_dictionary(), list_of_int32(), string_views()],
            Some(nulls_every(9)),
        );
        check(Arc::new(array));
        check(Arc::new(StructArray::new_empty_fields(N, None)));
    }

    fn union_fields() -> UnionFields {
        UnionFields::try_new(
            [0, 3],
            [
                Field::new("int", DataType::Int32, true),
                Field::new("list", list_of_int32().data_type().clone(), true),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_sparse_union() {
        let type_ids = (0..N).map(|i| if i % 3 == 0 { 3 } else { 0 }).collect();
        let array = UnionArray::try_new(
            union_fields(),
            type_ids,
            None,
            vec![int32s(), list_of_int32()],
        )
        .unwrap();
        check(Arc::new(array));
    }

    #[test]
    fn test_dense_union() {
        let type_ids: ScalarBuffer<i8> = (0..N).map(|i| if i % 3 == 0 { 3 } else { 0 }).collect();
        // Reference the children out of order and more than once
        let offsets = (0..N).map(|i| ((N - 1 - i) / 2) as i32).collect();
        let array = UnionArray::try_new(
            union_fields(),
            type_ids,
            Some(offsets),
            vec![int32s(), list_of_int32()],
        )
        .unwrap();
        check(Arc::new(array.clone()));

        let minified = minify(&array.slice(0, 4)).unwrap();
        let minified = minified.as_union();
        assert_eq!(minified.child(0).len(), 2);
        assert_eq!(minified.child(3).len(), 2);
        assert_eq!(minified.offsets().unwrap().as_ref(), &[1, 1, 0, 0]);
    }

    #[test]
    fn test_dense_union_child_order() {
        let fields = UnionFields::try_new([0], [Field::new("int", DataType::Int32, true)]).unwrap();
        let child = || Arc::new(Int32Array::from(vec![10, 20, 30])) as ArrayRef;

        // Every child row is used, out of order. The child keeps its order,
        // so `minify` reuses the array.
        let array = UnionArray::try_new(
            fields.clone(),
            vec![0i8; 3].into(),
            Some(vec![2, 0, 1].into()),
            vec![child()],
        )
        .unwrap();
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        let minified = minified.as_union();
        assert_eq!(
            minified.child(0).as_primitive::<Int32Type>().values(),
            &[10, 20, 30]
        );
        assert_eq!(minified.offsets().unwrap().as_ref(), &[2, 0, 1]);

        // The rows use a prefix of the child in order. The unused row goes away.
        let array = UnionArray::try_new(
            fields,
            vec![0i8; 2].into(),
            Some(vec![0, 1].into()),
            vec![child()],
        )
        .unwrap();
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        let minified = minified.as_union();
        assert_eq!(
            minified.child(0).as_primitive::<Int32Type>().values(),
            &[10, 20]
        );
    }

    #[test]
    fn test_run_end_encoded() {
        let run_ends = Int32Array::from_iter_values((1..=N as i32 / 4).map(|i| i * 4));
        let values = strings().slice(0, N / 4);
        let array = RunArray::try_new(&run_ends, values.as_ref()).unwrap();
        check(Arc::new(array.clone()));

        let minified = minify(&array.slice(6, 5)).unwrap();
        let minified = minified.as_run::<Int32Type>();
        // Rows 6 to 10 cover runs 1 and 2
        assert_eq!(minified.values().len(), 2);
        assert_eq!(minified.run_ends().values(), &[2, 5]);

        let run_ends = Int16Array::from_iter_values((1..=N as i16 / 2).map(|i| i * 2));
        let values = string_dictionary().slice(0, N / 2);
        check(Arc::new(
            RunArray::try_new(&run_ends, values.as_ref()).unwrap(),
        ));
        let run_ends = Int64Array::from_iter_values(1..=N as i64);
        check(Arc::new(
            RunArray::try_new(&run_ends, int32s().as_ref()).unwrap(),
        ));
    }

    #[test]
    fn test_dictionary() {
        check(string_dictionary());

        let minified = minify(&string_dictionary().slice(1, 3)).unwrap();
        assert_eq!(minified.as_dictionary::<Int16Type>().values().len(), 3);

        // Dictionary of string views and of lists
        let views = string_views();
        let keys = Int8Array::from_iter((0..N).map(|i| (i % 11 != 0).then_some((i % 60) as i8)));
        check(Arc::new(
            DictionaryArray::<Int8Type>::try_new(keys, views).unwrap(),
        ));
        let keys = Int32Array::from_iter_values((0..N as i32).rev());
        check(Arc::new(
            DictionaryArray::<Int32Type>::try_new(keys, list_of_int32()).unwrap(),
        ));
    }

    #[test]
    fn test_list_of_dictionary() {
        let dict = string_dictionary();
        let field = Arc::new(Field::new_list_field(dict.data_type().clone(), true));
        let offsets = OffsetBuffer::from_lengths((0..N / 4).map(|i| i % 5));
        let len = offsets[offsets.len() - 1] as usize;
        let list = ListArray::new(field, offsets, dict.slice(0, len), None);
        check(Arc::new(list));
    }

    #[test]
    fn test_sliced_children() {
        // Children that are themselves slices of larger arrays
        let child = list_of_int32().slice(20, N - 40);
        let field = Arc::new(Field::new_list_field(child.data_type().clone(), true));
        let offsets = OffsetBuffer::from_lengths((0..(N - 40) / 2).map(|_| 2));
        check(Arc::new(ListArray::new(field, offsets, child, None)));
    }

    /// Returns the bytes `minified` keeps for the values of a byte array.
    fn byte_values_len(minified: &ArrayRef) -> usize {
        minified.as_string::<i32>().values().len()
    }

    /// Builds strings where null rows keep the non-empty range `"hidden"`.
    fn strings_with_null_ranges() -> StringArray {
        let valid = StringArray::from_iter_values((0..N).map(|_| "hidden"));
        let nulls = nulls_every(3);
        let (offsets, values, _) = valid.into_parts();
        StringArray::new(offsets, values, Some(nulls))
    }

    #[test]
    fn test_null_ranges_are_emptied() {
        let array = strings_with_null_ranges();
        assert_eq!(array.values().len(), 6 * N);
        let minified = minify(&array).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        // Rows 0, 3, 6, ... are null and keep no bytes
        let valid = N - N.div_ceil(3);
        assert_eq!(byte_values_len(&minified), 6 * valid);
        let s = minified.as_string::<i32>();
        assert!(
            (0..N)
                .filter(|i| s.is_null(*i))
                .all(|i| s.value_length(i) == 0)
        );
        check(Arc::new(array));

        let (offsets, values, nulls) = strings_with_null_ranges().into_parts();
        let large = LargeBinaryArray::new(
            OffsetBuffer::new(offsets.iter().map(|o| *o as i64).collect()),
            values,
            nulls,
        );
        let minified = minify(&large).unwrap();
        assert_eq!(minified.as_binary::<i64>().values().len(), 6 * valid);
        check(Arc::new(large));
    }

    #[test]
    fn test_no_nulls_stays_on_fast_path() {
        // Exact-size buffers, so the fast path has nothing to copy
        let offsets = OffsetBuffer::from_lengths((0..N).map(|_| 3));
        let array = StringArray::new(offsets, Buffer::from_vec(vec![b'a'; 3 * N]), None);
        let minified = minify(&array).unwrap();
        // The fast path reuses the minimal value and offset buffers
        let s = minified.as_string::<i32>();
        assert_eq!(s.values().as_ptr(), array.values().as_ptr());
        assert_eq!(
            s.offsets().inner().inner().as_ptr(),
            array.offsets().inner().inner().as_ptr()
        );

        // Null rows that already have empty ranges also stay on the fast path
        let with_nulls = minify(&strings()).unwrap();
        let minified = minify(&with_nulls).unwrap();
        let s = minified.as_string::<i32>();
        assert_eq!(
            s.values().as_ptr(),
            with_nulls.as_string::<i32>().values().as_ptr()
        );
    }

    /// Builds a list of strings with nulls at both levels. Null list rows and
    /// null strings keep non-empty ranges.
    fn nested_list_with_null_ranges() -> ListArray {
        let field = Arc::new(Field::new_list_field(DataType::Utf8, true));
        let offsets = OffsetBuffer::from_lengths((0..N / 2).map(|_| 2));
        ListArray::new(
            field,
            offsets,
            Arc::new(strings_with_null_ranges()),
            Some(NullBuffer::from_iter((0..N / 2).map(|i| i % 4 != 1))),
        )
    }

    #[test]
    fn test_nested_null_ranges() {
        let list = nested_list_with_null_ranges();
        let minified = minify(&list).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), list.to_data());
        let m = minified.as_list::<i32>();
        // One in four list rows is null, so the child keeps 3 of 4 pairs
        assert_eq!(m.values().len(), 2 * (N / 2 - N / 8));
        assert!(
            (0..m.len())
                .filter(|i| m.is_null(*i))
                .all(|i| m.value_length(i) == 0)
        );
        let child = m.values().as_string::<i32>();
        assert!(
            (0..child.len())
                .filter(|i| child.is_null(*i))
                .all(|i| child.value_length(i) == 0)
        );
        check(Arc::new(list.clone()));

        // Dictionary of list
        let keys = Int32Array::from_iter_values((0..N as i32 / 2).rev());
        check(Arc::new(
            DictionaryArray::<Int32Type>::try_new(keys, Arc::new(list.clone())).unwrap(),
        ));

        // Struct of list
        let field = Arc::new(Field::new("l", list.data_type().clone(), true));
        let structs = StructArray::new(
            Fields::from(vec![field]),
            vec![Arc::new(list) as ArrayRef],
            Some(NullBuffer::from_iter((0..N / 2).map(|i| i % 5 != 0))),
        );
        check(Arc::new(structs));
    }

    #[test]
    fn test_map_null_ranges() {
        let mut b = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        for i in 0..N {
            b.keys().append_value(format!("k{i}"));
            b.values().append_value(i as i32);
            b.append(true).unwrap();
        }
        let (field, offsets, entries, _, ordered) = b.finish().into_parts();
        let nulls = NullBuffer::from_iter((0..N).map(|i| i % 2 == 0));
        let map = MapArray::new(field, offsets, entries, Some(nulls), ordered);
        let minified = minify(&map).unwrap();
        assert_eq!(minified.as_map().entries().len(), N / 2);
        check(Arc::new(map));
    }

    #[test]
    fn test_list_view_empty_view_past_child() {
        // Validation requires an empty valid view to point inside the child
        let field = Arc::new(Field::new_list_field(DataType::Int32, true));
        let values = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let array = ListViewArray::new(field, vec![0, 3].into(), vec![1, 0].into(), values, None);
        let minified = minify(&array).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        let minified = minified.as_list_view::<i32>();
        assert_eq!(minified.values().len(), 1);
        assert_eq!(minified.offsets().as_ref(), &[0, 0]);
    }

    #[test]
    fn test_byte_views_shared_bytes() {
        // Every view references the same bytes of one data buffer
        let long = b"a string longer than twelve bytes";
        let view = make_view(long, 0, 0);
        let array = BinaryViewArray::new(
            std::iter::repeat_n(view, N).collect(),
            Arc::from([Buffer::from_slice_ref(long)]),
            None,
        );
        let sliced = array.slice(0, N / 2);
        let before = sliced.get_buffer_memory_size();
        // Only the views buffer is oversized. `gc` would copy the bytes N / 2 times.
        let minified = minify(&sliced).unwrap();
        assert_eq!(minified.to_data(), sliced.to_data());
        let minified = minified.as_binary_view();
        assert_eq!(minified.views().inner().capacity(), 16 * N / 2);
        assert_eq!(
            minified.data_buffers()[0].as_ptr(),
            array.data_buffers()[0].as_ptr()
        );
        assert!(minified.get_buffer_memory_size() < before);
    }

    #[test]
    fn test_dense_union_shared_child_rows() {
        let array = shared_dense_union(N);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        let minified = minified.as_union();
        assert_eq!(minified.child(0).as_primitive::<Int32Type>().values(), &[2]);
        assert!(minified.offsets().unwrap().iter().all(|o| *o == 0));
    }

    #[test]
    fn test_list_view_overlap_and_gap() {
        // Three views share a long string, and a gap separates them from the
        // fourth view
        let long = "x".repeat(1000);
        let values = Arc::new(StringArray::from(vec![long.as_str(), "a", "b", "c", "d"]));
        let field = Arc::new(Field::new_list_field(DataType::Utf8, true));
        let array = ListViewArray::new(
            field,
            vec![0, 0, 0, 4].into(),
            vec![1, 1, 1, 1].into(),
            values,
            None,
        );
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        // The long string is not copied once per view
        assert!(minified.get_buffer_memory_size() <= array.get_buffer_memory_size());
        let minified = minified.as_list_view::<i32>();
        assert_eq!(minified.values().len(), 2);
        assert_eq!(minified.offsets().as_ref(), &[0, 0, 0, 1]);
    }

    /// Builds a dense union whose rows all reference child row 1.
    fn shared_dense_union(len: usize) -> UnionArray {
        let fields = UnionFields::try_new([0], [Field::new("int", DataType::Int32, true)]).unwrap();
        let child: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        UnionArray::try_new(
            fields,
            vec![0i8; len].into(),
            Some(vec![1; len].into()),
            vec![child],
        )
        .unwrap()
    }

    #[test]
    fn test_copied_rows_keep_shared_child_rows() {
        // Copies of dense union rows keep sharing child rows: in a list with
        // null ranges, in list views with gaps, in a dense union child, and
        // in dictionary values with unused values
        let union = Arc::new(shared_dense_union(N));
        let field = Arc::new(Field::new_list_field(union.data_type().clone(), true));
        let list = ListArray::new(
            Arc::clone(&field),
            OffsetBuffer::from_lengths(std::iter::repeat_n(2, N / 2)),
            union.clone(),
            Some(nulls_every(2).slice(0, N / 2)),
        );
        let list_view = ListViewArray::new(
            field,
            (0..N as i32 / 2).map(|i| i * 2).collect(),
            vec![1; N / 2].into(),
            union.clone(),
            None,
        );
        let fields =
            UnionFields::try_new([0], [Field::new("u", union.data_type().clone(), true)]).unwrap();
        let nested = UnionArray::try_new(
            fields,
            vec![0i8; N / 2].into(),
            Some((0..N as i32 / 2).map(|i| i * 2).collect()),
            vec![union.clone()],
        )
        .unwrap();
        let dictionary = DictionaryArray::<Int16Type>::try_new(
            Int16Array::from_iter_values((0..N as i16 / 2).map(|i| i * 2)),
            union,
        )
        .unwrap();
        for array in [
            Arc::new(list) as ArrayRef,
            Arc::new(list_view),
            Arc::new(nested),
            Arc::new(dictionary),
        ] {
            let minified = minify(array.as_ref()).unwrap();
            minified.to_data().validate_full().unwrap();
            assert_eq!(minified.to_data(), array.to_data());
            let mut data = minified.to_data();
            while data.data_type() != &DataType::Int32 {
                data = data.child_data()[0].clone();
            }
            assert_eq!(data.len(), 1, "{}", array.data_type());
        }
    }

    /// Sums the rows of all `Int32` arrays in `data`.
    fn int32_rows(data: &ArrayData) -> usize {
        let own = match data.data_type() {
            DataType::Int32 => data.len(),
            _ => 0,
        };
        own + data.child_data().iter().map(int32_rows).sum::<usize>()
    }

    #[test]
    fn test_gathered_types_keep_shared_child_rows() {
        // Each array wraps a dense union whose rows share one child row, and
        // has null rows. A list with null ranges over each array makes
        // `minify` gather rows of the array.
        let n = 12;
        let union: ArrayRef = Arc::new(shared_dense_union(2 * n));
        let nulls = || Some(NullBuffer::from_iter((0..n).map(|i| i % 3 != 0)));
        let item = |a: &ArrayRef| Arc::new(Field::new_list_field(a.data_type().clone(), true));
        let one_each = || OffsetBuffer::from_lengths(std::iter::repeat_n(1, n));
        let entries = StructArray::new(
            Fields::from(vec![
                Field::new("keys", DataType::Int8, false),
                Field::new("values", union.data_type().clone(), true),
            ]),
            vec![
                Arc::new(Int8Array::from_iter_values(0..n as i8)),
                union.slice(0, n),
            ],
            None,
        );
        let map_field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
        let sparse_fields =
            UnionFields::try_new([3], [Field::new("u", union.data_type().clone(), true)]).unwrap();
        let wrapped: Vec<ArrayRef> = vec![
            Arc::new(ListArray::new(
                item(&union),
                one_each(),
                union.slice(0, n),
                nulls(),
            )),
            Arc::new(LargeListArray::new(
                item(&union),
                OffsetBuffer::from_lengths(std::iter::repeat_n(1, n)),
                union.slice(0, n),
                nulls(),
            )),
            Arc::new(MapArray::new(
                map_field,
                one_each(),
                entries,
                nulls(),
                false,
            )),
            Arc::new(FixedSizeListArray::new(
                item(&union),
                2,
                union.clone(),
                nulls(),
            )),
            Arc::new(StructArray::new(
                Fields::from(vec![Field::new("u", union.data_type().clone(), true)]),
                vec![union.slice(0, n)],
                nulls(),
            )),
            Arc::new(
                UnionArray::try_new(
                    sparse_fields,
                    vec![3i8; n].into(),
                    None,
                    vec![union.slice(0, n)],
                )
                .unwrap(),
            ),
            Arc::new(ListViewArray::new(
                item(&union),
                (0..n as i32).collect(),
                vec![1; n].into(),
                union.clone(),
                nulls(),
            )),
            Arc::new(
                RunArray::<Int16Type>::try_new(
                    &Int16Array::from_iter_values(1..=n as i16),
                    union.slice(0, n).as_ref(),
                )
                .unwrap(),
            ),
            Arc::new(
                DictionaryArray::<Int16Type>::try_new(
                    Int16Array::new((0..n as i16).collect(), nulls()),
                    union.clone(),
                )
                .unwrap(),
            ),
        ];
        for array in wrapped {
            let field = item(&array);
            // Every other row is null and keeps a non-empty range
            let list_nulls = NullBuffer::from_iter((0..n / 2).map(|i| i % 2 == 0));
            let lengths = OffsetBuffer::from_lengths(std::iter::repeat_n(2, n / 2));
            let list = ListArray::new(field, lengths, array, Some(list_nulls));
            let minified = minify(&list).unwrap();
            minified.to_data().validate_full().unwrap();
            assert_eq!(minified.to_data(), list.to_data(), "{}", list.data_type());
            assert_eq!(int32_rows(&minified.to_data()), 1, "{}", list.data_type());
        }
    }

    /// Rows of a dense union with `child` as its only child, one per index.
    fn dense_union_of(child: ArrayRef, indices: &[i32]) -> UnionArray {
        let fields =
            UnionFields::try_new([0], [Field::new("a", child.data_type().clone(), true)]).unwrap();
        let type_ids = vec![0_i8; indices.len()].into();
        UnionArray::try_new(fields, type_ids, Some(indices.to_vec().into()), vec![child]).unwrap()
    }

    #[test]
    fn test_run_end_encoded_keeps_field_names() {
        let data_type = DataType::RunEndEncoded(
            Arc::new(Field::new("ends", DataType::Int32, false)),
            Arc::new(Field::new("vals", DataType::Int32, true)),
        );
        let run_ends = RunEndBuffer::new(vec![2, 4, 6].into(), 0, 6);
        let values = Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef;
        // SAFETY: three runs with three values of the field type
        let runs =
            unsafe { RunArray::<Int32Type>::new_unchecked(data_type.clone(), run_ends, values) };

        // `minify_run`
        let minified = minify(&runs.slice(1, 4)).unwrap();
        assert_eq!(minified.data_type(), &data_type);
        minified.to_data().validate_full().unwrap();

        // `gather_run`, through a dense union child
        let union = dense_union_of(Arc::new(runs), &[5, 0]);
        let minified = minify(&union).unwrap();
        assert_eq!(minified.as_union().child(0).data_type(), &data_type);
        assert_eq!(minified.to_data(), union.to_data());
    }

    /// Returns the run ends of the run-end encoded array in `data`.
    fn run_count(data: &ArrayData) -> usize {
        match data.data_type() {
            DataType::RunEndEncoded(_, _) => data.child_data()[0].len(),
            _ => run_count(&data.child_data()[0]),
        }
    }

    #[test]
    fn test_gathered_runs_are_merged() {
        // Runs 0 and 1 hold equal values, so `minify` merges them.
        let runs = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1, 2, 3]),
            &Int32Array::from(vec![5, 5, 6]),
        )
        .unwrap();
        let direct = minify(&runs.slice(0, 2)).unwrap();
        assert_eq!(run_count(&direct.to_data()), 1);

        let union = dense_union_of(Arc::new(runs.clone()), &[0, 1]);
        let minified = minify(&union).unwrap();
        assert_eq!(minified.to_data(), union.to_data());
        assert_eq!(run_count(&minified.to_data()), 1);

        let keys = Int8Array::from(vec![0, 1]);
        let dict = DictionaryArray::<Int8Type>::try_new(keys, Arc::new(runs)).unwrap();
        let minified = minify(&dict).unwrap();
        assert_eq!(minified.to_data(), dict.to_data());
        assert_eq!(run_count(&minified.to_data()), 1);
    }

    #[test]
    fn test_gathered_list_drops_bytes_of_null_rows() {
        let strings = StringViewArray::from_iter_values(["a long string, not inline", "b"]);
        let inner = dense_union_of(Arc::new(strings), &[0, 1]);
        // Row 0 is null and keeps the range of the long string
        let list = ListArray::new(
            Arc::new(Field::new_list_field(inner.data_type().clone(), true)),
            OffsetBuffer::from_lengths([1, 1]),
            Arc::new(inner),
            Some(NullBuffer::from(vec![false, true])),
        );
        // `minify` gathers row 0 of the list, then empties its range
        let union = dense_union_of(Arc::new(list), &[0]);
        let minified = minify(&union).unwrap();
        assert_eq!(minified.to_data(), union.to_data());
        let data = minified.to_data();
        let views = &data.child_data()[0].child_data()[0].child_data()[0];
        assert_eq!(views.len(), 0);
        assert_eq!(views.buffers().iter().map(|b| b.len()).sum::<usize>(), 0);
    }

    #[test]
    fn test_gathered_list_keeps_runs() {
        let runs =
            RunArray::<Int32Type>::try_new(&Int32Array::from(vec![2]), &Int32Array::from(vec![7]))
                .unwrap();
        // Rows 0 and 2 hold one value each of the same run. Their child
        // ranges are adjacent, but the rows are not.
        let list = ListArray::new(
            Arc::new(Field::new_list_field(runs.data_type().clone(), true)),
            OffsetBuffer::from_lengths([1, 0, 1]),
            Arc::new(runs),
            None,
        );
        // `minify` gathers dictionary values 0 and 2, and their child rows
        // stay one run
        let keys = Int8Array::from(vec![0, 2]);
        let dict = DictionaryArray::<Int8Type>::try_new(keys, Arc::new(list)).unwrap();
        let minified = minify(&dict).unwrap();
        assert_eq!(minified.to_data(), dict.to_data());
        assert_eq!(run_count(&minified.to_data()), 1);
    }

    #[test]
    fn test_gathered_ranges_in_one_run_copy_its_value_once() {
        // One run of 1000 rows. Every other list row is null and keeps its
        // range, so `minify` gathers 500 ranges of the same run.
        let runs = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1000]),
            &StringArray::from(vec!["x".repeat(1000)]),
        )
        .unwrap();
        let list = ListArray::new(
            Arc::new(Field::new_list_field(runs.data_type().clone(), true)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(1, 1000)),
            Arc::new(runs.clone()),
            Some(NullBuffer::from_iter((0..1000).map(|i| i % 2 == 0))),
        );
        let minified = minify(&list).unwrap();
        assert_eq!(minified.as_ref(), &list as &dyn Array);
        let data = minified.to_data();
        assert_eq!(run_count(&data), 1);
        // The child holds only the rows of the 500 valid list rows
        assert_eq!(data.child_data()[0].len(), 500);

        // Dense union rows that reference every other row of the run, out of order
        let offsets: Vec<i32> = (0..500).rev().map(|i| 2 * i).collect();
        let union = dense_union_of(Arc::new(runs), &offsets);
        let minified = minify(&union).unwrap();
        assert_eq!(minified.to_data(), union.to_data());
        let data = minified.to_data();
        assert_eq!(run_count(&data), 1);
        assert_eq!(data.child_data()[0].len(), 500);
    }

    #[test]
    fn test_byte_view_offset_past_u32_end() {
        // `view_data` adds offsets and lengths as `usize`
        let view = ByteView::new(20, b"xxxx")
            .with_offset(u32::MAX - 10)
            .as_u128();
        // A valid array needs a buffer longer than `u32::MAX`. `view_data`
        // reads only the views, so a short buffer suffices here.
        let buffers: Arc<[Buffer]> = Arc::from([Buffer::from_vec(vec![b'x'; 20])]);
        // SAFETY: the test reads only the views, never the bytes they point to
        let array = unsafe { BinaryViewArray::new_unchecked(vec![view].into(), buffers, None) };
        let data = view_data(&array, None);
        assert_eq!(
            data.merged,
            [ViewRange {
                buffer: 0,
                start: u32::MAX as usize - 10,
                end: u32::MAX as usize + 10,
            }]
        );
        assert_eq!(data.referenced, [20]);
    }

    #[test]
    fn test_struct_columns_with_different_nulls() {
        let values = ScalarBuffer::<i32>::from(vec![1, 2, 3, 4]);
        let nulls = NullBuffer::from(vec![true, false, true, true, false]);
        let a = Int32Array::new(values.clone(), Some(nulls.slice(0, 4))).to_data();
        let shifted = Int32Array::new(values.clone(), Some(nulls.slice(1, 4))).to_data();

        // Columns that differ only in their nulls are not shared
        let field = |n| Arc::new(Field::new(n, DataType::Int32, true));
        let array = StructArray::from(vec![
            (field("x"), make_array(a) as ArrayRef),
            (field("y"), make_array(shifted) as ArrayRef),
        ]);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
        let columns = minified.as_struct().columns();
        assert!(!Arc::ptr_eq(&columns[0], &columns[1]));
    }

    #[test]
    fn test_all_valid_nulls_are_dropped_without_copies() {
        // A null buffer without nulls takes the paths for arrays without nulls
        let all_valid = |n| Some(NullBuffer::new_valid(n));
        let strings = StringArray::new(
            OffsetBuffer::from_lengths([1, 2, 3, 4]),
            b"abcdefghij".to_vec().into(),
            all_valid(4),
        );
        let minified = minify(&strings.slice(1, 2)).unwrap();
        assert!(minified.nulls().is_none());
        // The rebased offsets and the reused value bytes
        assert_eq!(allocated_memory(&minified.to_data()).1, 2);

        // A list with a null range gathers a list view child with all-valid nulls
        let child = ListViewArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            vec![0, 1, 2].into(),
            vec![1, 1, 1].into(),
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            all_valid(3),
        );
        let list = ListArray::new(
            Arc::new(Field::new_list_field(child.data_type().clone(), true)),
            OffsetBuffer::from_lengths([1, 1, 1]),
            Arc::new(child),
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let minified = minify(&list).unwrap();
        assert_eq!(minified.to_data(), list.to_data());
        let child = minified.as_list::<i32>().values();
        assert_eq!(child.len(), 2);
        assert!(child.nulls().is_none());
        assert!(child.as_list_view::<i32>().values().nulls().is_none());
    }

    #[test]
    fn test_push_range() {
        let mut ranges = vec![];
        push_range(&mut ranges, 0..0);
        assert!(ranges.is_empty());
        push_range(&mut ranges, 2..4);
        push_range(&mut ranges, 4..6);
        push_range(&mut ranges, 6..6);
        push_range(&mut ranges, 7..8);
        assert_eq!(ranges, [2..6, 7..8]);
    }

    #[test]
    fn test_gathers_parts() {
        let list = |t| DataType::List(Arc::new(Field::new_list_field(t, true)));
        let list_view = DataType::ListView(Arc::new(Field::new_list_field(DataType::Int32, true)));
        assert!(!gathers_parts(&DataType::Utf8));
        assert!(!gathers_parts(&list(DataType::Utf8)));
        assert!(gathers_parts(&list_view));
        assert!(gathers_parts(&list(list_view)));
        assert!(gathers_parts(&list(DataType::Struct(Fields::empty()))));
    }

    #[test]
    fn test_gather_ranges_copy_exact_byte_capacity() {
        // Without the exact capacity, the third range doubles the buffer
        // from 128 to 256 bytes for 129 bytes of values
        let strings = StringArray::from_iter_values(["a".repeat(64), "b".repeat(64), "c".into()]);
        let gathered = gather_ranges_copy(&strings, &[0..1, 1..2, 2..3], 3).unwrap();
        let values = gathered.as_string::<i32>().values();
        assert_eq!(values.len(), 129);
        assert!(!is_oversized(values));
    }

    #[test]
    fn test_view_data_out_of_order_and_overlapping_buffers() {
        let buf0 = Buffer::from_vec(vec![b'a'; 64]);
        let buf1 = Buffer::from_vec(vec![b'b'; 64]);
        // Buffer 1 precedes buffer 0, and buffer 0 has out-of-order overlapping ranges
        let views = vec![
            ByteView::new(20, b"bbbb")
                .with_buffer_index(1)
                .with_offset(10)
                .as_u128(),
            ByteView::new(20, b"aaaa")
                .with_buffer_index(0)
                .with_offset(20)
                .as_u128(),
            ByteView::new(20, b"aaaa")
                .with_buffer_index(0)
                .with_offset(10)
                .as_u128(),
            ByteView::new(20, b"bbbb")
                .with_buffer_index(1)
                .with_offset(0)
                .as_u128(),
        ];
        let array = BinaryViewArray::try_new(views.into(), vec![buf0, buf1], None).unwrap();
        let data = view_data(&array, None);
        assert_eq!(
            data.merged,
            [
                ViewRange {
                    buffer: 0,
                    start: 10,
                    end: 40,
                },
                ViewRange {
                    buffer: 1,
                    start: 0,
                    end: 30,
                },
            ]
        );
        assert_eq!(data.referenced, [30, 30]);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());
    }

    #[test]
    fn test_list_view_child_out_of_order_sort_fallback() {
        let values = Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9]));
        // Out-of-order overlapping ranges with and without nulls
        let array = ListViewArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            vec![5, 3, 0, 8].into(),
            vec![3, 3, 2, 2].into(),
            Arc::clone(&values) as ArrayRef,
            None,
        );
        let child = list_view_child(&array);
        assert_eq!(child.merged, [0..2, 3..10]);
        assert!(!child.null_views);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());

        let with_nulls = ListViewArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            vec![5, 3, 0, 8].into(),
            vec![3, 3, 2, 2].into(),
            values,
            Some(NullBuffer::from(vec![true, false, true, true])),
        );
        let child = list_view_child(&with_nulls);
        assert_eq!(child.merged, [0..2, 5..10]);
        assert!(child.null_views);
        let minified = minify(&with_nulls).unwrap();
        assert_eq!(minified.to_data(), with_nulls.to_data());
    }

    #[test]
    fn test_dense_union_monotonic_and_fallback() {
        let fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Int32, true),
            ],
        )
        .unwrap();

        // Strictly monotonic, all child rows used -> takes fast path without copying offsets
        let mono = UnionArray::try_new(
            fields.clone(),
            vec![0_i8, 1, 0, 1].into(),
            Some(vec![0, 0, 1, 1].into()),
            vec![
                Arc::new(Int32Array::from(vec![10, 20])),
                Arc::new(Int32Array::from(vec![30, 40])),
            ],
        )
        .unwrap();
        let minified = minify(&mono).unwrap();
        assert_eq!(minified.to_data(), mono.to_data());
        assert_eq!(
            minified.as_union().offsets().unwrap().inner().as_ptr(),
            mono.offsets().unwrap().inner().as_ptr()
        );

        // Monotonic prefix, but trailing unused child row -> must prune child
        let trailing_unused = UnionArray::try_new(
            fields.clone(),
            vec![0_i8, 1].into(),
            Some(vec![0, 0].into()),
            vec![
                Arc::new(Int32Array::from(vec![10, 20])),
                Arc::new(Int32Array::from(vec![30])),
            ],
        )
        .unwrap();
        let minified = minify(&trailing_unused).unwrap();
        assert_eq!(minified.to_data(), trailing_unused.to_data());
        assert_eq!(minified.as_union().child(0).len(), 1);
        assert_eq!(minified.as_union().child(1).len(), 1);

        // Non-monotonic with shared child row -> preserves sharing and prunes unused rows
        let shared = UnionArray::try_new(
            fields,
            vec![0_i8, 1, 0, 0].into(),
            Some(vec![2, 0, 0, 2].into()),
            vec![
                Arc::new(Int32Array::from(vec![10, 20, 30])),
                Arc::new(Int32Array::from(vec![40, 50])),
            ],
        )
        .unwrap();
        let minified = minify(&shared).unwrap();
        assert_eq!(minified.to_data(), shared.to_data());
        assert_eq!(minified.as_union().child(0).len(), 2);
        assert_eq!(minified.as_union().child(1).len(), 1);
        assert_eq!(
            minified.as_union().offsets().unwrap().as_ref(),
            &[1, 0, 0, 1]
        );
    }

    fn assert_idempotent(array: &ArrayRef) {
        let again = minify(array.as_ref()).unwrap();
        let (mut a, mut b) = (vec![], vec![]);
        pointers(&array.to_data(), &mut a);
        pointers(&again.to_data(), &mut b);
        assert_eq!(a, b);
    }

    #[test]
    fn test_dictionary_dedup_primitives_and_floats() {
        // Duplicate int32 values with null keys and null dictionary values
        let values = Arc::new(Int32Array::from(vec![
            Some(20),
            Some(10),
            Some(20),
            None,
            Some(10),
            None,
            Some(99), // unreferenced
        ]));
        let keys = Int16Array::from(vec![
            Some(0),
            None,
            Some(2),
            Some(1),
            Some(3),
            Some(4),
            Some(5),
        ]);
        let dict = DictionaryArray::<Int16Type>::try_new(keys, values).unwrap();
        let minified = minify(&dict).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), dict.to_data());

        let m = minified.as_dictionary::<Int16Type>();
        // Order of first occurrence: [20, 10, null]
        assert_eq!(
            m.values().as_primitive::<Int32Type>(),
            &Int32Array::from(vec![Some(20), Some(10), None])
        );
        assert_eq!(
            m.keys(),
            &Int16Array::from(vec![
                Some(0),
                None,
                Some(0),
                Some(1),
                Some(2),
                Some(1),
                Some(2),
            ])
        );
        assert_idempotent(&minified);

        // Floats: -0.0 and +0.0 stay distinct; identical NaN bits deduplicate;
        // different NaN payloads stay distinct (matching `ArrayData::eq`).
        let nan1 = f64::from_bits(0x7ff8_0000_0000_0001);
        let nan2 = f64::from_bits(0x7ff8_0000_0000_0002);
        let fvalues = Arc::new(Float64Array::from(vec![
            Some(-0.0),
            Some(0.0),
            Some(nan1),
            Some(nan1),
            Some(nan2),
            Some(-0.0),
            None,
            None,
        ]));
        let fkeys = Int8Array::from_iter_values(0..8i8);
        let fdict = DictionaryArray::<Int8Type>::try_new(fkeys, fvalues).unwrap();
        let minified = minify(&fdict).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), fdict.to_data());
        let fm = minified.as_dictionary::<Int8Type>();
        // Unique: [-0.0, +0.0, nan1, nan2, null]
        assert_eq!(fm.values().len(), 5);
        assert_eq!(fm.keys().values(), &[0, 1, 2, 2, 3, 0, 4, 4]);
        assert_idempotent(&minified);
    }

    #[test]
    fn test_dictionary_dedup_strings_and_byte_views() {
        // Large duplicate strings shrink memory noticeably
        let long_a = "a".repeat(200);
        let long_b = "b".repeat(200);
        let values = Arc::new(StringArray::from(vec![
            Some(long_a.as_str()),
            Some(long_b.as_str()),
            Some(long_a.as_str()),
            Some(long_b.as_str()),
            None,
            None,
        ]));
        let keys = Int16Array::from(vec![Some(0), Some(2), None, Some(1), Some(3), Some(5)]);
        let dict = DictionaryArray::<Int16Type>::try_new(keys, values).unwrap();
        let minified = minify(&dict).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), dict.to_data());
        assert!(allocated(&minified.to_data()) < allocated(&dict.to_data()));
        let m = minified.as_dictionary::<Int16Type>();
        assert_eq!(m.values().len(), 3);
        assert_eq!(
            m.keys(),
            &Int16Array::from(vec![Some(0), Some(0), None, Some(1), Some(1), Some(2)])
        );
        assert_idempotent(&minified);

        // StringView dictionary with inline, out-of-line, and null duplicates
        let mut vb = StringViewBuilder::new();
        for v in [
            Some("short"),
            Some(long_a.as_str()),
            Some("short"),
            None,
            Some(long_a.as_str()),
            None,
        ] {
            vb.append_option(v);
        }
        let vdict = DictionaryArray::<Int16Type>::try_new(
            Int16Array::from(vec![
                Some(0),
                Some(1),
                Some(2),
                Some(3),
                Some(4),
                Some(5),
                None,
            ]),
            Arc::new(vb.finish()),
        )
        .unwrap();
        let minified = minify(&vdict).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), vdict.to_data());
        assert!(allocated(&minified.to_data()) < allocated(&vdict.to_data()));
        let vm = minified.as_dictionary::<Int16Type>();
        assert_eq!(vm.values().len(), 3);
        assert_eq!(
            vm.keys(),
            &Int16Array::from(vec![
                Some(0),
                Some(1),
                Some(0),
                Some(2),
                Some(1),
                Some(2),
                None,
            ])
        );
        assert_idempotent(&minified);
    }

    #[test]
    fn test_dictionary_dedup_struct_list_and_null() {
        // Struct values with duplicates and two null struct rows whose hidden
        // child values differ
        let fields = Fields::from(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
        ]);
        let ids: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 1, 99, 100]));
        let names: ArrayRef = Arc::new(StringArray::from(vec!["x", "y", "x", "h1", "h2"]));
        let structs = StructArray::new(
            fields,
            vec![ids, names],
            Some(NullBuffer::from(vec![true, true, true, false, false])),
        );
        let dict = DictionaryArray::<Int16Type>::try_new(
            Int16Array::from(vec![Some(0), Some(1), Some(2), Some(3), Some(4), None]),
            Arc::new(structs),
        )
        .unwrap();
        let minified = minify(&dict).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), dict.to_data());
        let m = minified.as_dictionary::<Int16Type>();
        // Unique: [(1,"x"), (2,"y"), null]
        assert_eq!(m.values().len(), 3);
        assert_eq!(
            m.keys(),
            &Int16Array::from(vec![Some(0), Some(1), Some(0), Some(2), Some(2), None])
        );
        assert_idempotent(&minified);

        // List values with duplicate non-empty, empty, and null lists
        let mut lb = ListBuilder::new(Int32Builder::new());
        lb.append_value([Some(1), Some(2)]);
        lb.append_value([]);
        lb.append_null();
        lb.append_value([Some(1), Some(2)]);
        lb.append_value([]);
        lb.append_null();
        let list_dict = DictionaryArray::<Int16Type>::try_new(
            Int16Array::from_iter_values(0..6i16),
            Arc::new(lb.finish()),
        )
        .unwrap();
        let minified = minify(&list_dict).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), list_dict.to_data());
        let lm = minified.as_dictionary::<Int16Type>();
        assert_eq!(lm.values().len(), 3);
        assert_eq!(lm.keys().values(), &[0, 1, 2, 0, 1, 2]);
        assert_idempotent(&minified);

        // NullArray values deduplicate to 1 value
        let null_dict = DictionaryArray::<Int16Type>::try_new(
            Int16Array::from(vec![Some(0), Some(3), None, Some(1)]),
            Arc::new(NullArray::new(5)),
        )
        .unwrap();
        let minified = minify(&null_dict).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), null_dict.to_data());
        let nm = minified.as_dictionary::<Int16Type>();
        assert_eq!(nm.values().len(), 1);
        assert_eq!(
            nm.keys(),
            &Int16Array::from(vec![Some(0), Some(0), None, Some(0)])
        );
        assert_idempotent(&minified);

        // Boolean values with duplicates and nulls
        let bool_dict = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from_iter_values(0..6i8),
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
                Some(true),
                None,
                Some(false),
            ])),
        )
        .unwrap();
        let minified = minify(&bool_dict).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), bool_dict.to_data());
        let bm = minified.as_dictionary::<Int8Type>();
        assert_eq!(bm.values().len(), 3);
        assert_eq!(bm.keys().values(), &[0, 1, 2, 0, 2, 1]);
        assert_idempotent(&minified);
    }

    #[test]
    fn test_dictionary_already_unique_zero_copies() {
        let values = Arc::new(StringArray::from_iter_values(["a", "b", "c"]));
        let keys = Int32Array::from_iter_values([2, 0, 1, 0]);
        let dict = DictionaryArray::<Int32Type>::try_new(keys, values).unwrap();
        let first = minify(&dict).unwrap();
        first.to_data().validate_full().unwrap();
        assert_eq!(first.to_data(), dict.to_data());
        assert_eq!(
            first.as_dictionary::<Int32Type>().keys().values(),
            &[2, 0, 1, 0]
        );
        assert_idempotent(&first);
    }

    #[test]
    fn test_run_end_encoded_merges_adjacent_equal_runs() {
        // Direct merge of primitives, preserving custom field names
        let data_type = DataType::RunEndEncoded(
            Arc::new(Field::new("ends", DataType::Int32, false)),
            Arc::new(Field::new("vals", DataType::Int32, true)),
        );
        let run_ends = RunEndBuffer::new(vec![2, 5, 6, 9, 10, 12].into(), 0, 12);
        let values: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(1),
            Some(1),
            None,
            None,
            Some(2),
            Some(2),
        ]));
        // SAFETY: 6 runs with 6 values of the field type
        let runs =
            unsafe { RunArray::<Int32Type>::new_unchecked(data_type.clone(), run_ends, values) };
        let minified = minify(&runs).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), runs.to_data());
        assert_eq!(minified.data_type(), &data_type);
        let m = minified.as_run::<Int32Type>();
        assert_eq!(m.run_ends().values(), &[5, 9, 12]);
        assert_eq!(
            m.values().as_primitive::<Int32Type>(),
            &Int32Array::from(vec![Some(1), None, Some(2)])
        );
        assert_idempotent(&minified);

        // Slicing + merging rebases run ends and preserves custom field names
        let sliced = runs.slice(1, 9); // logical [1, 1, 1, 1, null, null, null, null, 2]
        let minified = minify(&sliced).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), sliced.to_data());
        assert_eq!(minified.data_type(), &data_type);
        let m = minified.as_run::<Int32Type>();
        assert_eq!(m.run_ends().values(), &[4, 8, 9]);
        assert_eq!(
            m.values().as_primitive::<Int32Type>(),
            &Int32Array::from(vec![Some(1), None, Some(2)])
        );
        assert_idempotent(&minified);

        // Strings with adjacent equal runs and runs that become adjacent after gathering
        let sruns = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![2, 4, 6, 8]),
            &StringArray::from(vec![Some("a"), Some("b"), Some("a"), Some("a")]),
        )
        .unwrap();
        // Gather indices 0, 1 (value "a") and 4, 5, 6 (value "a"), skipping "b":
        // all gathered rows become one run of length 5.
        let union = dense_union_of(Arc::new(sruns), &[0, 1, 4, 5, 6]);
        let minified = minify(&union).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), union.to_data());
        let child = minified.as_union().child(0).as_run::<Int32Type>();
        assert_eq!(child.run_ends().values(), &[5]);
        assert_eq!(child.values().as_string::<i32>().value(0), "a");
        assert_idempotent(&minified);
    }

    #[test]
    fn test_run_end_encoded_merge_nested_and_edge_cases() {
        // Nested struct values
        let fields = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ]);
        let structs = StructArray::new(
            fields,
            vec![
                Arc::new(Int32Array::from(vec![1, 1, 2, 3, 4])) as ArrayRef,
                Arc::new(StringArray::from(vec!["x", "x", "y", "h1", "h2"])) as ArrayRef,
            ],
            Some(NullBuffer::from(vec![true, true, true, false, false])),
        );
        let runs =
            RunArray::<Int32Type>::try_new(&Int32Array::from(vec![2, 4, 5, 7, 10]), &structs)
                .unwrap();
        let minified = minify(&runs).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), runs.to_data());
        let m = minified.as_run::<Int32Type>();
        assert_eq!(m.run_ends().values(), &[4, 5, 10]);
        assert_eq!(m.values().len(), 3);
        assert_idempotent(&minified);

        // Dictionary values: null key and valid key to null value stay distinct
        // (matching `ArrayData::eq`), while two null keys or two equal valid keys merge.
        let dict_vals = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![None, None, Some(0), Some(1), Some(2)]),
            Arc::new(StringArray::from(vec![None, Some("a"), Some("a")])),
        )
        .unwrap();
        let druns =
            RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1, 2, 3, 4, 5]), &dict_vals)
                .unwrap();
        let minified = minify(&druns).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), druns.to_data());
        let dm = minified.as_run::<Int32Type>();
        // Runs: [null-key (len 2), key->null (len 1), key->"a" (len 2)]
        assert_eq!(dm.run_ends().values(), &[2, 3, 5]);
        assert_idempotent(&minified);

        // Union values: nulls of different type ids stay distinct, while nulls
        // of the same type id merge.
        let ufields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("i", DataType::Int32, true),
                Field::new("s", DataType::Utf8, true),
            ],
        )
        .unwrap();
        let union_vals = UnionArray::try_new(
            ufields,
            vec![0i8, 0, 1, 1].into(),
            Some(vec![0, 1, 0, 1].into()),
            vec![
                Arc::new(Int32Array::from(vec![None, None])) as ArrayRef,
                Arc::new(StringArray::from(vec![None::<&str>, None])) as ArrayRef,
            ],
        )
        .unwrap();
        let uruns =
            RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1, 2, 3, 4]), &union_vals)
                .unwrap();
        let minified = minify(&uruns).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), uruns.to_data());
        let um = minified.as_run::<Int32Type>();
        assert_eq!(um.run_ends().values(), &[2, 4]);
        assert_idempotent(&minified);

        // Floats: -0.0 and +0.0 stay distinct; identical NaN bits merge;
        // different NaN payloads stay distinct (matching `ArrayData::eq`).
        let nan1 = f64::from_bits(0x7ff8_0000_0000_0001);
        let nan2 = f64::from_bits(0x7ff8_0000_0000_0002);
        let fruns = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1, 2, 3, 4, 5]),
            &Float64Array::from(vec![-0.0, 0.0, nan1, nan1, nan2]),
        )
        .unwrap();
        let minified = minify(&fruns).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), fruns.to_data());
        let fm = minified.as_run::<Int32Type>();
        assert_eq!(fm.run_ends().values(), &[1, 2, 4, 5]);
        assert_idempotent(&minified);

        // ByteView: inline equal/unequal, out-of-line equal across distinct
        // offsets, out-of-line same prefix with different tail, and nulls
        let mut vb = StringViewBuilder::new();
        for v in [
            Some("short"),
            Some("short"),
            Some("other"),
            Some("shared_prefix_aaaa"),
            Some("shared_prefix_aaaa"),
            Some("shared_prefix_bbbb"),
            None,
            None,
        ] {
            vb.append_option(v);
        }
        let vruns = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1, 2, 3, 4, 5, 6, 7, 8]),
            &vb.finish(),
        )
        .unwrap();
        let minified = minify(&vruns).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), vruns.to_data());
        let vm = minified.as_run::<Int32Type>();
        assert_eq!(vm.run_ends().values(), &[2, 3, 5, 6, 8]);
        assert_idempotent(&minified);

        // Boolean, FixedSizeBinary, and Null
        let bruns = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1, 3, 4, 6, 7]),
            &BooleanArray::from(vec![Some(true), Some(true), Some(false), None, None]),
        )
        .unwrap();
        let minified = minify(&bruns).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), bruns.to_data());
        assert_eq!(
            minified.as_run::<Int32Type>().run_ends().values(),
            &[3, 4, 7]
        );
        assert_idempotent(&minified);

        let fsb = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [Some(*b"abcd"), Some(*b"abcd"), None, None, Some(*b"efgh")].into_iter(),
            4,
        )
        .unwrap();
        let fsb_runs =
            RunArray::<Int32Type>::try_new(&Int32Array::from(vec![2, 5, 6, 9, 10]), &fsb).unwrap();
        let minified = minify(&fsb_runs).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), fsb_runs.to_data());
        assert_eq!(
            minified.as_run::<Int32Type>().run_ends().values(),
            &[5, 9, 10]
        );
        assert_idempotent(&minified);

        let nruns =
            RunArray::<Int32Type>::try_new(&Int32Array::from(vec![2, 5, 9]), &NullArray::new(3))
                .unwrap();
        let minified = minify(&nruns).unwrap();
        minified.to_data().validate_full().unwrap();
        assert_eq!(minified.to_data(), nruns.to_data());
        assert_eq!(minified.as_run::<Int32Type>().run_ends().values(), &[9]);
        assert_idempotent(&minified);
    }

    #[test]
    fn test_run_end_encoded_already_minimal_zero_copies() {
        let runs = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![2, 5, 9]),
            &Int32Array::from(vec![10, 20, 30]),
        )
        .unwrap();
        let first = minify(&runs).unwrap();
        first.to_data().validate_full().unwrap();
        assert_eq!(first.to_data(), runs.to_data());
        assert_idempotent(&first);
    }
}
