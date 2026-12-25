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
//! * A dictionary can hold values that no key references.
//! * A dense union can hold child rows that no row references.
//!
//! [`minify`] returns a logically equal array without this unused memory.

use std::borrow::Cow;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::*;
use arrow_buffer::{
    ArrowNativeType, BooleanBuffer, BooleanBufferBuilder, Buffer, NullBuffer, OffsetBuffer,
    RunEndBuffer, ScalarBuffer, bit_util,
};
use arrow_data::transform::{Capacities, MutableArrayData};
use arrow_data::{ArrayData, ByteView, MAX_INLINE_VIEW_LEN};
use arrow_schema::{ArrowError, DataType, FieldRef, UnionFields, UnionMode};

use crate::dictionary::garbage_collect_dictionary;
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
/// through the parent. `minify` drops their variable-length data without
/// changing the null bitmap of any child:
///
/// * Hidden rows of a byte, list, map or list view child get an empty value
///   range, and hidden rows of a byte view child get an empty view.
/// * A dictionary child keeps only the values that visible rows reference, or
///   one emptied value if a hidden row holds a non-null key.
/// * A dense union child keeps only the child rows that visible rows
///   reference, or one emptied row if all rows are hidden. Hidden rows may
///   have their type ids rewritten.
/// * A run-end encoded child applies the same rule to runs with no visible
///   rows.
/// * Struct, fixed size list and sparse union children propagate hidden rows
///   to their own children.
///
/// # Limitations
///
/// `minify` does not deduplicate dictionary values or merge equal runs.
pub fn minify(array: &dyn Array) -> Result<ArrayRef, ArrowError> {
    let minified = minify_inner(array, None)?;
    // The `unsafe` constructors below skip validation. This check covers
    // their preconditions in debug builds.
    debug_assert!(minified.to_data().validate_full().is_ok());
    Ok(minified)
}

/// Mask of rows visible through enclosing parents (valid bit = visible).
///
/// Wrapped in a newtype so callers cannot swap a child's null bitmap with its
/// parent visibility mask.
#[derive(Clone, Copy)]
struct Visible<'a>(&'a NullBuffer);

fn minify_inner(array: &dyn Array, visible: Option<Visible<'_>>) -> Result<ArrayRef, ArrowError> {
    let visible = visible.filter(|v| v.0.null_count() > 0);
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
        DataType::Utf8 => Ok(Arc::new(minify_bytes(array.as_bytes::<Utf8Type>(), visible))),
        DataType::LargeUtf8 => Ok(Arc::new(minify_bytes(
            array.as_bytes::<LargeUtf8Type>(),
            visible,
        ))),
        DataType::Binary => Ok(Arc::new(minify_bytes(
            array.as_bytes::<BinaryType>(),
            visible,
        ))),
        DataType::LargeBinary => Ok(Arc::new(minify_bytes(
            array.as_bytes::<LargeBinaryType>(),
            visible,
        ))),
        DataType::Utf8View => Ok(Arc::new(minify_byte_view(
            array.as_byte_view::<StringViewType>(),
            visible,
        ))),
        DataType::BinaryView => Ok(Arc::new(minify_byte_view(
            array.as_byte_view::<BinaryViewType>(),
            visible,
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
        DataType::List(field) => minify_list(array.as_list::<i32>(), field, visible),
        DataType::LargeList(field) => minify_list(array.as_list::<i64>(), field, visible),
        DataType::ListView(field) => minify_list_view(array.as_list_view::<i32>(), field, visible),
        DataType::LargeListView(field) => {
            minify_list_view(array.as_list_view::<i64>(), field, visible)
        }
        DataType::FixedSizeList(field, size) => {
            let array = array.as_fixed_size_list();
            let child_visible = if *size > 0 && uses_visible(field.data_type()) {
                combine_visible(array.nulls(), visible)
                    .map(|v| expand_visible(&v, *size as usize))
            } else {
                None
            };
            // `FixedSizeListArray::slice` already slices the child array
            let values =
                minify_inner(array.values().as_ref(), child_visible.as_ref().map(Visible))?;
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
            let active = combine_visible(array.nulls(), visible);
            let (offsets, entries) =
                minify_list_child(array.offsets(), array.entries(), active.as_deref())?;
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
            let child_visible = combine_visible(array.nulls(), visible);
            // `StructArray::slice` already slices the child arrays
            let columns = map_distinct_columns(array.columns(), |c| {
                minify_inner(c, child_visible.as_deref().map(Visible))
            })?;
            Ok(Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                columns,
                minify_nulls(array.nulls()),
                array.len(),
            )?))
        }
        DataType::Union(fields, mode) => minify_union(array.as_union(), fields, *mode, visible),
        DataType::Dictionary(key, _) => match key.as_ref() {
            DataType::Int8 => minify_dictionary(array.as_dictionary::<Int8Type>(), visible),
            DataType::Int16 => minify_dictionary(array.as_dictionary::<Int16Type>(), visible),
            DataType::Int32 => minify_dictionary(array.as_dictionary::<Int32Type>(), visible),
            DataType::Int64 => minify_dictionary(array.as_dictionary::<Int64Type>(), visible),
            DataType::UInt8 => minify_dictionary(array.as_dictionary::<UInt8Type>(), visible),
            DataType::UInt16 => minify_dictionary(array.as_dictionary::<UInt16Type>(), visible),
            DataType::UInt32 => minify_dictionary(array.as_dictionary::<UInt32Type>(), visible),
            DataType::UInt64 => minify_dictionary(array.as_dictionary::<UInt64Type>(), visible),
            t => Err(ArrowError::InvalidArgumentError(format!(
                "invalid dictionary key type {t}"
            ))),
        },
        DataType::RunEndEncoded(run_ends, _) => match run_ends.data_type() {
            DataType::Int16 => minify_run(array.as_run::<Int16Type>(), visible),
            DataType::Int32 => minify_run(array.as_run::<Int32Type>(), visible),
            DataType::Int64 => minify_run(array.as_run::<Int64Type>(), visible),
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

/// Intersects `nulls` and `visible` into a mask of rows that are both valid
/// and visible, or `None` if every row is both.
fn combine_visible<'a>(
    nulls: Option<&'a NullBuffer>,
    visible: Option<Visible<'a>>,
) -> Option<Cow<'a, NullBuffer>> {
    let nulls = nulls.filter(|n| n.null_count() > 0);
    let visible = visible.map(|v| v.0).filter(|v| v.null_count() > 0);
    match (nulls, visible) {
        (None, None) => None,
        (Some(n), None) | (None, Some(n)) => Some(Cow::Borrowed(n)),
        (Some(n), Some(v)) => NullBuffer::union(Some(n), Some(v))
            .filter(|n| n.null_count() > 0)
            .map(Cow::Owned),
    }
}

/// Calls `f(start, end)` for each contiguous range of active rows.
#[inline]
fn for_each_active_range(len: usize, active: Option<&NullBuffer>, mut f: impl FnMut(usize, usize)) {
    match active {
        None => {
            if len > 0 {
                f(0, len);
            }
        }
        Some(active) => {
            for (start, end) in active.valid_slices() {
                f(start, end);
            }
        }
    }
}

/// Returns `true` if `minify` can drop data of hidden rows for `data_type`.
fn uses_visible(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::Utf8View
        | DataType::BinaryView
        | DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::Map(_, _)
        | DataType::Union(_, UnionMode::Dense)
        | DataType::Dictionary(_, _) => true,
        DataType::Struct(fields) => fields.iter().any(|f| uses_visible(f.data_type())),
        DataType::FixedSizeList(field, size) => *size > 0 && uses_visible(field.data_type()),
        DataType::Union(fields, UnionMode::Sparse) => {
            fields.iter().any(|(_, f)| uses_visible(f.data_type()))
        }
        DataType::RunEndEncoded(_, values) => uses_visible(values.data_type()),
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
        | DataType::FixedSizeBinary(_) => false,
    }
}

/// Repeats each bit of `visible` `size` times for a fixed size list child.
fn expand_visible(visible: &NullBuffer, size: usize) -> NullBuffer {
    if size == 1 {
        return visible.clone();
    }
    let mut builder = BooleanBufferBuilder::new(visible.len() * size);
    let mut pos = 0;
    for (start, end) in visible.valid_slices() {
        if start > pos {
            builder.append_n((start - pos) * size, false);
        }
        builder.append_n((end - start) * size, true);
        pos = end;
    }
    if pos < visible.len() {
        builder.append_n((visible.len() - pos) * size, false);
    }
    NullBuffer::new(builder.build())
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
        return minify_inner(gather_ranges_copy(values, ranges, len)?.as_ref(), None);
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
    minify_inner(gathered.as_ref(), None)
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
    active: Option<&NullBuffer>,
) -> Result<(OffsetBuffer<O>, ArrayRef), ArrowError> {
    match nulls_with_ranges(offsets, active) {
        None => {
            let (offsets, range) = rebase_offsets(offsets);
            Ok((
                offsets,
                minify_inner(&values.slice(range.start, range.len()), None)?,
            ))
        }
        Some(active) => {
            let (offsets, ranges) = gather_offsets(
                offsets,
                Some(active),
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

fn minify_bytes<T: ByteArrayType>(
    array: &GenericByteArray<T>,
    visible: Option<Visible<'_>>,
) -> GenericByteArray<T> {
    let active = combine_visible(array.nulls(), visible);
    let (offsets, values) = match nulls_with_ranges(array.offsets(), active.as_deref()) {
        None => {
            let (offsets, range) = rebase_offsets(array.offsets());
            let values = minify_buffer(&array.values().slice_with_length(range.start, range.len()));
            (offsets, values)
        }
        Some(active) => {
            let (offsets, ranges) = gather_offsets(
                array.offsets(),
                Some(active),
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
    // `values.len()`. Each active row keeps its byte string from the valid
    // input, and each null or hidden row has an empty range.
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

/// The out-of-line bytes that the active (visible, non-null) rows of a view
/// array reference.
struct ViewData {
    /// The disjoint, sorted ranges. Bytes that several views share appear once.
    merged: Vec<ViewRange>,
    /// The bytes in `merged` per data buffer
    referenced: Vec<usize>,
    /// `true` if an inactive (null or hidden) row has a non-empty view, inline
    /// or out of line
    clear_views: bool,
}

/// Merges the out-of-line ranges of the active (visible, non-null) views of
/// `array`.
///
/// Inactive (null or hidden) rows reference nothing. `minify` gives them an
/// empty view, as it gives inactive rows of a byte array an empty range.
fn view_data<T: ByteViewType + ?Sized>(
    array: &GenericByteViewArray<T>,
    active: Option<&NullBuffer>,
) -> ViewData {
    let mut merged: Vec<ViewRange> = vec![];
    let mut needs_sort = false;
    // This pass visits only the inactive rows, so any inactive row with a
    // non-empty view (inline or out of line) sets `clear_views`.
    let clear_views =
        active.is_some_and(|a| (!a.inner()).set_indices().any(|i| array.views()[i] != 0));
    for_each_active_range(array.len(), active, |start, end| {
        for &v in &array.views()[start..end] {
            let len = v as u32;
            if len <= MAX_INLINE_VIEW_LEN {
                continue;
            }
            let view = ByteView::from(v);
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
    });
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
        clear_views,
    }
}

/// Returns `true` if `minify` keeps `buffer`, a data buffer whose active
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
/// `minify` keeps each data buffer whose bytes the active views all reference,
/// except small buffers that [`merge_small_view_buffers`] merges. It copies the referenced ranges of the other buffers back to back into new
/// buffers, and moves each view to the copy of its range. Views that share
/// bytes keep sharing them. Unreferenced buffers go away.
fn minify_byte_view<T: ByteViewType + ?Sized>(
    array: &GenericByteViewArray<T>,
    visible: Option<Visible<'_>>,
) -> GenericByteViewArray<T> {
    let nulls = minify_nulls(array.nulls());
    let active = combine_visible(nulls.as_ref(), visible);
    let ViewData {
        merged,
        referenced,
        clear_views,
    } = view_data(array, active.as_deref());
    let old_buffers = array.data_buffers();
    let mut kept: Vec<bool> = old_buffers
        .iter()
        .zip(&referenced)
        .map(|(b, r)| keeps_view_buffer(b, *r))
        .collect();
    merge_small_view_buffers(old_buffers, &merged, &mut kept);
    if !clear_views && kept.iter().all(|k| *k) {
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

    let remap_view = |v: u128| {
        let len = v as u32;
        if len <= MAX_INLINE_VIEW_LEN {
            return v;
        }
        let view = ByteView::from(v);
        let (b, o) = (view.buffer_index, view.offset);
        if kept[b as usize] {
            return view.with_buffer_index(new_index[b as usize]).as_u128();
        }
        let r = merged.partition_point(|m| (m.buffer, m.start) <= (b, o as usize)) - 1;
        let dst = moved[r];
        view.with_buffer_index(dst.buffer)
            .with_offset(dst.offset + (o as usize - merged[r].start) as u32)
            .as_u128()
    };
    let views: Vec<u128> = match active.as_deref() {
        None => array.views().iter().map(|&v| remap_view(v)).collect(),
        Some(active) => {
            let mut views = vec![0u128; array.len()];
            for (start, end) in active.valid_slices() {
                for (dst, &v) in views[start..end].iter_mut().zip(&array.views()[start..end]) {
                    *dst = remap_view(v);
                }
            }
            views
        }
    };
    // SAFETY: every view of an active row points at a copy of its bytes or at
    // its kept buffer, and null or hidden rows have an empty view
    unsafe { GenericByteViewArray::new_unchecked(views.into(), buffers.into(), nulls) }
}

fn minify_list<O: OffsetSizeTrait>(
    array: &GenericListArray<O>,
    field: &FieldRef,
    visible: Option<Visible<'_>>,
) -> Result<ArrayRef, ArrowError> {
    let active = combine_visible(array.nulls(), visible);
    let (offsets, values) = minify_list_child(array.offsets(), array.values(), active.as_deref())?;
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(field),
        offsets,
        values,
        minify_nulls(array.nulls()),
    )?))
}

/// The child rows that a set of list views references.
struct ListViewChild {
    /// The disjoint, sorted child ranges of the active non-empty views
    merged: Vec<Range<usize>>,
    /// `true` if an inactive (null or hidden) view has a non-zero offset or size
    clear_views: bool,
    /// The largest offset of an empty active view. Validation requires it to
    /// lie inside the child, so the child slice must not cut it off.
    empty_end: usize,
}

/// Merges the child ranges of the views of `array`.
fn list_view_child<O: OffsetSizeTrait>(
    array: &GenericListViewArray<O>,
    active: Option<&NullBuffer>,
) -> ListViewChild {
    let offsets = array.offsets();
    let sizes = array.sizes();
    let clear_views = active.is_some_and(|a| {
        (!a.inner())
            .set_indices()
            .any(|i| offsets[i] != O::zero() || sizes[i] != O::zero())
    });
    let mut merged: Vec<Range<usize>> = vec![];
    let mut needs_sort = false;
    let mut empty_end = 0;
    for_each_active_range(array.len(), active, |start, end| {
        for (&o, &s) in offsets[start..end].iter().zip(&sizes[start..end]) {
            let (offset, size) = (o.as_usize(), s.as_usize());
            if size == 0 {
                empty_end = empty_end.max(offset);
                continue;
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
        }
    });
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
        clear_views,
        empty_end,
    }
}

/// List views can overlap, appear out of order and leave gaps in the child.
///
/// `minify` merges the child ranges of the active views into disjoint ranges.
/// It copies these ranges back to back into a new child, and moves each view
/// by the size of the gaps before it. Overlapping views stay shared, and the
/// gaps go away. If the active views cover one range, `minify` slices the
/// child to it instead of a copy.
///
/// Null and hidden rows get an offset and a size of zero. Active empty views
/// also get an offset of zero, unless `minify` reuses the offsets buffer
/// unchanged.
fn minify_list_view<O: OffsetSizeTrait>(
    array: &GenericListViewArray<O>,
    field: &FieldRef,
    visible: Option<Visible<'_>>,
) -> Result<ArrayRef, ArrowError> {
    let nulls = minify_nulls(array.nulls());
    let active = combine_visible(nulls.as_ref(), visible);

    let ListViewChild {
        merged,
        clear_views,
        empty_end,
    } = list_view_child(array, active.as_deref());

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
        let mut offsets = vec![O::zero(); array.len()];
        let mut sizes = vec![O::zero(); array.len()];
        for_each_active_range(array.len(), active.as_deref(), |start, end| {
            for i in start..end {
                let s = array.sizes()[i];
                if s > O::zero() {
                    offsets[i] = O::usize_as(map_offset(array.offsets()[i].as_usize()));
                    sizes[i] = s;
                }
            }
        });
        (offsets.into(), sizes.into())
    };

    let (offsets, sizes, values) = match merged.as_slice() {
        [] | [_] => {
            let range = merged.first().cloned().unwrap_or(0..0);
            let values = minify_inner(&array.values().slice(range.start, range.len()), None)?;
            if range.start == 0 && !clear_views && empty_end <= range.end {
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

/// Returns a visibility mask for a child of a sparse union, marking rows
/// where `type_ids` selects `type_id` and `visible` is set.
fn sparse_union_visible(
    type_ids: &[i8],
    type_id: i8,
    visible: Option<Visible<'_>>,
) -> Option<NullBuffer> {
    let buf = match visible {
        None => BooleanBuffer::collect_bool(type_ids.len(), |i| type_ids[i] == type_id),
        Some(v) => BooleanBuffer::collect_bool(type_ids.len(), |i| {
            type_ids[i] == type_id && v.0.is_valid(i)
        }),
    };
    let nulls = NullBuffer::new(buf);
    (nulls.null_count() > 0).then_some(nulls)
}

/// Dense unions keep only the child rows that a visible row references, in
/// ascending order. Rows that reference the same child row keep sharing it.
/// Sparse unions propagate unselected rows as hidden to each child.
fn minify_union(
    array: &UnionArray,
    fields: &UnionFields,
    mode: UnionMode,
    visible: Option<Visible<'_>>,
) -> Result<ArrayRef, ArrowError> {
    match mode {
        // `UnionArray::slice` already slices the children of a sparse union
        UnionMode::Sparse => {
            let type_ids = minify_scalar_buffer(array.type_ids());
            let children = fields
                .iter()
                .map(|(type_id, field)| {
                    let child = array.child(type_id).as_ref();
                    let child_visible = uses_visible(field.data_type())
                        .then(|| sparse_union_visible(array.type_ids(), type_id, visible))
                        .flatten();
                    minify_inner(child, child_visible.as_ref().map(Visible))
                })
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
            if let Some(v) = visible {
                if v.0.null_count() == array.len() {
                    return minify_all_hidden_dense_union(array, fields, old_offsets);
                }
            } else {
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
                        .map(|(type_id, _)| minify_inner(array.child(type_id).as_ref(), None))
                        .collect::<Result<Vec<_>, _>>()?;
                    let type_ids = minify_scalar_buffer(array.type_ids());
                    let offsets = Some(minify_scalar_buffer(old_offsets));
                    return Ok(Arc::new(UnionArray::try_new(
                        fields.clone(),
                        type_ids,
                        offsets,
                        children,
                    )?));
                }
            }
            let DenseUnionRows {
                type_ids,
                offsets,
                mut indices,
                in_order,
            } = dense_union_rows(array, fields, visible);
            if in_order
                && fields
                    .iter()
                    .all(|(id, _)| indices[id as usize].len() == array.child(id).len())
            {
                let children = fields
                    .iter()
                    .map(|(type_id, _)| minify_inner(array.child(type_id).as_ref(), None))
                    .collect::<Result<Vec<_>, _>>()?;
                let type_ids = minify_scalar_buffer(array.type_ids());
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
                    // per row, and merges equal runs of a run-end encoded
                    // array. `gather_ranges` does neither, so the result does
                    // not depend on the values.
                    let mut ranges = vec![];
                    for i in std::mem::take(&mut indices[type_id as usize]) {
                        push_range(&mut ranges, i as usize..i as usize + 1);
                    }
                    gather_ranges(child, &ranges)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let type_ids = match type_ids {
                Some(t) => ScalarBuffer::from(t),
                None => minify_scalar_buffer(array.type_ids()),
            };
            let offsets = Some(ScalarBuffer::from(offsets));
            // SAFETY: each visible row keeps its type id, and its new offset
            // indexes the child row that `gather_ranges` copied for it; each
            // hidden row points to a valid `(type_id, offset)` of a visible row
            Ok(Arc::new(unsafe {
                UnionArray::new_unchecked(fields.clone(), type_ids, offsets, children)
            }))
        }
    }
}

/// Minifies a non-empty dense union whose rows are all hidden. Keeps one
/// emptied row from the first logically non-null row (falling back to row 0)
/// so every offset stays in bounds without introducing unmasked nulls, and
/// empties all other children.
fn minify_all_hidden_dense_union(
    array: &UnionArray,
    fields: &UnionFields,
    old_offsets: &ScalarBuffer<i32>,
) -> Result<ArrayRef, ArrowError> {
    let mut child_nulls: [Option<Option<NullBuffer>>; 128] = [const { None }; 128];
    let keep_row = (0..array.len())
        .find(|&i| {
            let t = array.type_ids()[i];
            let nulls =
                child_nulls[t as usize].get_or_insert_with(|| array.child(t).logical_nulls());
            nulls
                .as_ref()
                .is_none_or(|n| n.is_valid(old_offsets[i] as usize))
        })
        .unwrap_or(0);
    let keep_type_id = array.type_ids()[keep_row];
    let keep_offset = old_offsets[keep_row] as usize;
    let already_minimal = array.type_ids().iter().all(|&t| t == keep_type_id)
        && old_offsets.iter().all(|&o| o == 0)
        && fields
            .iter()
            .all(|(id, _)| array.child(id).len() == usize::from(id == keep_type_id));
    let hidden = NullBuffer::new_null(1);
    let children = fields
        .iter()
        .map(|(type_id, _)| {
            let child = array.child(type_id);
            let (slice, vis) = if type_id == keep_type_id {
                (
                    (!already_minimal).then(|| child.slice(keep_offset, 1)),
                    Some(Visible(&hidden)),
                )
            } else {
                ((!already_minimal).then(|| child.slice(0, 0)), None)
            };
            minify_inner(slice.as_deref().unwrap_or_else(|| child.as_ref()), vis)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let (type_ids, offsets) = if already_minimal {
        (
            minify_scalar_buffer(array.type_ids()),
            minify_scalar_buffer(old_offsets),
        )
    } else {
        (
            ScalarBuffer::from(vec![keep_type_id; array.len()]),
            ScalarBuffer::from(vec![0i32; array.len()]),
        )
    };
    Ok(Arc::new(UnionArray::try_new(
        fields.clone(),
        type_ids,
        Some(offsets),
        children,
    )?))
}

/// The child rows that a set of dense union rows references.
struct DenseUnionRows {
    /// The new type id of each row, if hidden rows may have changed type ids
    type_ids: Option<Vec<i8>>,
    /// The new offset of each row
    offsets: Vec<i32>,
    /// The referenced child rows of each type id, in ascending order
    indices: [Vec<u32>; 128],
    /// `true` if every new type id and offset equals the old one
    in_order: bool,
}

/// Numbers the child rows that the visible rows of `array` reference in
/// ascending order. Rows that share a child row keep sharing it.
///
/// Precondition: if `visible` is `Some`, at least one row is visible.
fn dense_union_rows(
    array: &UnionArray,
    fields: &UnionFields,
    visible: Option<Visible<'_>>,
) -> DenseUnionRows {
    let rows = 0..array.len();
    let old_type_ids = array.type_ids();
    let old_offsets = array.offsets().expect("dense union has offsets");
    let vis_mask = visible.map(|v| v.0);
    // Type ids are in `0..128`, so fixed-size stack arrays can index them
    let mut indices: [Vec<u32>; 128] = [const { Vec::new() }; 128];
    // The smallest and largest offset per type id. The lookup tables span
    // only these offsets, so the cost depends on the rows and not on the
    // child length.
    let mut bounds = [(i32::MAX, -1); 128];
    for_each_active_range(array.len(), vis_mask, |start, end| {
        for i in start..end {
            let (min, max) = &mut bounds[old_type_ids[i] as usize];
            *min = (*min).min(old_offsets[i]);
            *max = (*max).max(old_offsets[i]);
        }
    });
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
    for_each_active_range(array.len(), vis_mask, |start, end| {
        for i in start..end {
            let (type_id, offset) = (old_type_ids[i] as usize, old_offsets[i]);
            let slot = &mut new_offsets[type_id][(offset - bounds[type_id].0) as usize];
            if *slot == -1 {
                *slot = 0;
                used[type_id] += 1;
            }
        }
    });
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
    let lookup = |type_id: i8, offset: i32| {
        let t = type_id as usize;
        new_offsets[t][(offset - bounds[t].0) as usize]
    };
    let mut in_order = true;
    let (type_ids, offsets) = match visible {
        None => {
            let offsets = rows
                .map(|i| {
                    let new_offset = lookup(old_type_ids[i], old_offsets[i]);
                    in_order &= new_offset == old_offsets[i];
                    new_offset
                })
                .collect();
            (None, offsets)
        }
        Some(v) => {
            let first =
                v.0.valid_slices()
                    .next()
                    .expect("at least one visible row")
                    .0;
            let fallback_type_id = old_type_ids[first];
            let fallback_offset = lookup(fallback_type_id, old_offsets[first]);
            let mut type_ids = Vec::with_capacity(array.len());
            let mut offsets = Vec::with_capacity(array.len());
            for i in rows {
                let (new_type_id, new_offset) = if v.0.is_valid(i) {
                    let t = old_type_ids[i];
                    (t, lookup(t, old_offsets[i]))
                } else {
                    (fallback_type_id, fallback_offset)
                };
                in_order &= new_type_id == old_type_ids[i] && new_offset == old_offsets[i];
                type_ids.push(new_type_id);
                offsets.push(new_offset);
            }
            (Some(type_ids), offsets)
        }
    };
    DenseUnionRows {
        type_ids,
        offsets,
        indices,
        in_order,
    }
}

fn minify_dictionary<K: ArrowDictionaryKeyType>(
    array: &DictionaryArray<K>,
    visible: Option<Visible<'_>>,
) -> Result<ArrayRef, ArrowError> {
    let array = if visible.is_none() {
        garbage_collect_dictionary(array)?
    } else {
        let active = combine_visible(array.keys().nulls(), visible);
        let (min, mask) = used_values(array.keys(), active.as_deref());
        if mask.is_empty() && array.keys().null_count() < array.keys().len() {
            // No active rows, but at least one hidden row holds a non-null key,
            // so `values` must keep one row for key `0` to stay in bounds. Pick
            // the value of the first logically non-null row so a non-nullable
            // parent struct does not gain unmasked nulls.
            let value_nulls = array.values().logical_nulls();
            let keep = (0..array.len())
                .filter(|&i| array.keys().is_valid(i))
                .map(|i| array.keys().value(i).as_usize())
                .find(|&k| value_nulls.as_ref().is_none_or(|n| n.is_valid(k)))
                .unwrap_or(0);
            let keys = if array.values().len() == 1 {
                minify_primitive(array.keys())
            } else {
                PrimitiveArray::<K>::new(
                    vec![K::Native::ZERO; array.len()].into(),
                    minify_nulls(array.keys().nulls()),
                )
            };
            let hidden = NullBuffer::new_null(1);
            let values = minify_inner(&array.values().slice(keep, 1), Some(Visible(&hidden)))?;
            return Ok(Arc::new(DictionaryArray::<K>::try_new(keys, values)?));
        }
        garbage_collect_values(array, min, &mask)?
    };
    let keys = minify_primitive(array.keys());
    let values = minify_inner(array.values().as_ref(), None)?;
    Ok(Arc::new(DictionaryArray::<K>::try_new(keys, values)?))
}

/// Like [`garbage_collect_dictionary`], but copies the values with
/// [`gather_ranges`] and not with `filter`. `filter` copies a child row that
/// several values share once per value, and splits a run that two kept
/// values share. `gather_ranges` does neither.
///
/// [`garbage_collect_dictionary`]: crate::dictionary::garbage_collect_dictionary
fn garbage_collect_values<K: ArrowDictionaryKeyType>(
    array: &DictionaryArray<K>,
    min: usize,
    mask: &BooleanBuffer,
) -> Result<DictionaryArray<K>, ArrowError> {
    if min == 0 && mask.len() == array.values().len() && mask.count_set_bits() == mask.len() {
        return Ok(array.clone());
    }
    // The span of used keys bounds the cost, not the length of the values
    let mut new_keys = vec![K::Native::ZERO; mask.len()];
    for (new_key, old_key) in mask.set_indices().enumerate() {
        new_keys[old_key] =
            K::Native::from_usize(new_key).ok_or(ArrowError::DictionaryKeyOverflowError)?;
    }
    // Null and hidden keys map to `0` (or another valid new key), which stays
    // in bounds whenever `mask` is non-empty
    let keys = array.keys().unary(|k| {
        new_keys
            .get(k.as_usize().wrapping_sub(min))
            .copied()
            .unwrap_or(K::Native::ZERO)
    });
    let ranges: Vec<_> = mask.set_slices().map(|(s, e)| s + min..e + min).collect();
    let values = gather_ranges(array.values().as_ref(), &ranges)?;
    DictionaryArray::try_new(keys, values)
}

/// Returns the smallest active key, and a mask over the keys from the
/// smallest to the largest active key with a bit for each used key.
fn used_values<K: ArrowDictionaryKeyType>(
    keys: &PrimitiveArray<K>,
    active: Option<&NullBuffer>,
) -> (usize, BooleanBuffer) {
    let values = keys.values();
    let (mut min, mut max) = (usize::MAX, 0);
    let mut any = false;
    for_each_active_range(values.len(), active, |start, end| {
        any = true;
        for &k in &values[start..end] {
            let k = k.as_usize();
            min = min.min(k);
            max = max.max(k);
        }
    });
    if !any {
        return (0, BooleanBuffer::new_unset(0));
    }
    let mut used = BooleanBufferBuilder::new(max - min + 1);
    used.append_n(max - min + 1, false);
    for_each_active_range(values.len(), active, |start, end| {
        for &k in &values[start..end] {
            used.set_bit(k.as_usize() - min, true);
        }
    });
    (min, used.finish())
}
/// Returns a visibility mask over the runs of `run_ends` where a run is
/// visible if `visible` marks any of its logical rows visible.
fn run_visible<R: RunEndIndexType>(
    run_ends: &RunEndBuffer<R::Native>,
    num_runs: usize,
    visible: Visible<'_>,
) -> Option<NullBuffer> {
    let mut valid_slices = visible.0.valid_slices().peekable();
    let mut builder = BooleanBufferBuilder::new(num_runs);
    let mut run_start = 0;
    for run_end in run_ends.sliced_values() {
        let run_end = run_end.as_usize();
        while valid_slices.peek().is_some_and(|&(_, ve)| ve <= run_start) {
            valid_slices.next();
        }
        let is_vis = valid_slices.peek().is_some_and(|&(vs, _)| vs < run_end);
        builder.append(is_vis);
        run_start = run_end;
    }
    let nulls = NullBuffer::new(builder.build());
    (nulls.null_count() > 0).then_some(nulls)
}
fn minify_run<R: RunEndIndexType>(
    array: &RunArray<R>,
    visible: Option<Visible<'_>>,
) -> Result<ArrayRef, ArrowError> {
    let run_ends = array.run_ends();
    let values = array.values_slice();
    let values_visible = visible
        .filter(|_| uses_visible(values.data_type()))
        .and_then(|v| run_visible::<R>(run_ends, values.len(), v));
    // The run ends are already minimal if the array uses all of them unchanged
    let run_ends = if run_ends.offset() == 0 && run_ends.len() == run_ends.max_value() {
        PrimitiveArray::<R>::new(minify_scalar_buffer(run_ends.inner()), None)
    } else {
        PrimitiveArray::<R>::from_iter_values(run_ends.sliced_values())
    };
    let values = minify_inner(values.as_ref(), values_visible.as_ref().map(Visible))?;
    Ok(new_run_array::<R>(
        array.data_type(),
        run_ends.into_parts().1,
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

    /// Asserts that `a` and `b` reference the same buffer start pointers.
    fn assert_same_buffers(a: &ArrayData, b: &ArrayData) {
        let (mut pa, mut pb) = (vec![], vec![]);
        pointers(a, &mut pa);
        pointers(b, &mut pb);
        assert_eq!(pa, pb);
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
            assert_same_buffers(&data, &again.to_data());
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
        assert_same_buffers(&array.to_data(), &minified.to_data());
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
        assert_same_buffers(&minified.to_data(), &minify(&minified).unwrap().to_data());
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
        assert_same_buffers(&array.to_data(), &minified.to_data());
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
        let rows = dense_union_rows(&union(vec![0; 3], vec![6, 5, 6]), &fields, None);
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
    fn test_gathered_runs_are_not_merged() {
        // Runs 0 and 1 hold equal values. `minify` does not merge them.
        let runs = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![1, 2, 3]),
            &Int32Array::from(vec![5, 5, 6]),
        )
        .unwrap();
        let direct = minify(&runs.slice(0, 2)).unwrap();
        assert_eq!(run_count(&direct.to_data()), 2);

        let union = dense_union_of(Arc::new(runs.clone()), &[0, 1]);
        let minified = minify(&union).unwrap();
        assert_eq!(minified.to_data(), union.to_data());
        assert_eq!(run_count(&minified.to_data()), 2);

        let keys = Int8Array::from(vec![0, 1]);
        let dict = DictionaryArray::<Int8Type>::try_new(keys, Arc::new(runs)).unwrap();
        let minified = minify(&dict).unwrap();
        assert_eq!(minified.to_data(), dict.to_data());
        assert_eq!(run_count(&minified.to_data()), 2);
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
        let child = list_view_child(&array, array.nulls());
        assert_eq!(child.merged, [0..2, 3..10]);
        assert!(!child.clear_views);
        let minified = minify(&array).unwrap();
        assert_eq!(minified.to_data(), array.to_data());

        let with_nulls = ListViewArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            vec![5, 3, 0, 8].into(),
            vec![3, 3, 2, 2].into(),
            values,
            Some(NullBuffer::from(vec![true, false, true, true])),
        );
        let child = list_view_child(&with_nulls, with_nulls.nulls());
        assert_eq!(child.merged, [0..2, 5..10]);
        assert!(child.clear_views);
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

    /// Asserts that `minify(array)` validates, stays logically equal with
    /// offset 0, and is idempotent (a second call reuses every buffer).
    fn assert_hidden_minify_roundtrip(array: &dyn Array) -> ArrayRef {
        let minified = minify(array).unwrap();
        let data = minified.to_data();
        data.validate_full().unwrap();
        assert_eq!(data, array.to_data());
        assert_eq!(data.offset(), 0);
        assert_same_buffers(&data, &minify(minified.as_ref()).unwrap().to_data());
        minified
    }

    fn padded_strings(len: usize, width: usize) -> ArrayRef {
        Arc::new(StringArray::from_iter_values(
            (0..len).map(|i| format!("{i:0width$}")),
        ))
    }

    fn padded_string_views(len: usize, width: usize) -> ArrayRef {
        let mut b = StringViewBuilder::new();
        for i in 0..len {
            b.append_value(format!("{i:0width$}"));
        }
        Arc::new(b.finish())
    }

    fn fixed_len_list(len: usize, elems: usize) -> ArrayRef {
        Arc::new(ListArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, false)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(elems, len)),
            Arc::new(Int32Array::from_iter_values(0..(len * elems) as i32)),
            None,
        ))
    }

    fn wrap_struct(child: ArrayRef, nullable: bool, nulls: Option<NullBuffer>) -> StructArray {
        let fields = Fields::from(vec![Field::new("c", child.data_type().clone(), nullable)]);
        StructArray::new(fields, vec![child], nulls)
    }

    fn sparse_union_hiding_second(second: ArrayRef) -> UnionArray {
        let len = second.len();
        let fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("i", DataType::Int32, false),
                Field::new("s", second.data_type().clone(), false),
            ],
        )
        .unwrap();
        let ints: ArrayRef = Arc::new(Int32Array::from_iter_values(0..len as i32));
        UnionArray::try_new(fields, vec![0i8; len].into(), None, vec![ints, second]).unwrap()
    }

    #[test]
    fn test_hidden_struct_rows_drop_non_nullable_child_data() {
        let nulls = NullBuffer::from_iter((0..N).map(|i| i == 42));
        let utf8 = padded_strings(N, 100);
        let view = padded_string_views(N, 100);
        let list = fixed_len_list(N, 3);

        let mut mb = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        for i in 0..N {
            mb.keys().append_value(format!("k{i:020}"));
            mb.values().append_value(i as i32);
            mb.append(true).unwrap();
        }
        let map: ArrayRef = Arc::new(mb.finish());

        let list_view: ArrayRef = Arc::new(ListViewArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, false)),
            (0..N as i32).map(|i| i * 2).collect(),
            vec![2; N].into(),
            Arc::new(Int32Array::from_iter_values(0..(2 * N) as i32)),
            None,
        ));
        let nested_struct: ArrayRef = Arc::new(wrap_struct(utf8.clone(), false, None));
        let fsl: ArrayRef = Arc::new(FixedSizeListArray::new(
            Arc::new(Field::new_list_field(DataType::Utf8, false)),
            2,
            padded_strings(2 * N, 50),
            None,
        ));

        let cols = vec![utf8, view, list, map, list_view, nested_struct, fsl];
        let fields = Fields::from(
            cols.iter()
                .enumerate()
                .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), false))
                .collect::<Vec<_>>(),
        );
        let minified = assert_hidden_minify_roundtrip(&StructArray::new(fields, cols, Some(nulls)));
        let s = minified.as_struct();
        assert!(s.columns().iter().all(|c| c.nulls().is_none()));
        assert_eq!(s.column(0).as_string::<i32>().values().len(), 100);
        let v = s.column(1).as_string_view();
        assert_eq!(v.data_buffers().iter().map(|b| b.len()).sum::<usize>(), 100);
        assert!((0..N).filter(|&i| i != 42).all(|i| v.views()[i] == 0));
        assert_eq!(s.column(2).as_list::<i32>().values().len(), 3);
        assert_eq!(s.column(3).as_map().entries().len(), 1);
        let lv = s.column(4).as_list_view::<i32>();
        assert_eq!(lv.values().len(), 2);
        assert!(
            (0..N)
                .filter(|&i| i != 42)
                .all(|i| lv.offsets()[i] == 0 && lv.sizes()[i] == 0)
        );
        let inner = s.column(5).as_struct().column(0).as_string::<i32>();
        assert!(inner.nulls().is_none() && inner.values().len() == 100);
        let fsl_child = s.column(6).as_fixed_size_list().values().as_string::<i32>();
        assert!(fsl_child.nulls().is_none() && fsl_child.values().len() == 100);
    }

    #[test]
    fn test_hidden_fixed_size_list_rows() {
        let nulls = NullBuffer::from_iter((0..N).map(|i| i == 5));
        let fsl = |size: i32, values: ArrayRef| {
            FixedSizeListArray::new(
                Arc::new(Field::new_list_field(values.data_type().clone(), false)),
                size,
                values,
                Some(nulls.clone()),
            )
        };

        let m = assert_hidden_minify_roundtrip(&fsl(3, padded_strings(3 * N, 40)));
        let child = m.as_fixed_size_list().values().as_string::<i32>();
        assert!(child.nulls().is_none() && child.values().len() == 3 * 40);

        let m = assert_hidden_minify_roundtrip(&fsl(2, fixed_len_list(2 * N, 4)));
        let child = m.as_fixed_size_list().values().as_list::<i32>();
        assert!(child.nulls().is_none() && child.values().len() == 2 * 4);

        assert_hidden_minify_roundtrip(&fsl(0, padded_strings(0, 0)));
    }

    #[test]
    fn test_hidden_sparse_union_rows() {
        let (utf8, view, list) = (
            padded_strings(N, 100),
            padded_string_views(N, 100),
            fixed_len_list(N, 5),
        );
        let ints: ArrayRef = Arc::new(Int32Array::from_iter_values(0..N as i32));
        let fields_4 = UnionFields::try_new(
            [0, 1, 2, 3],
            [
                Field::new("utf8", DataType::Utf8, false),
                Field::new("view", DataType::Utf8View, false),
                Field::new("list", list.data_type().clone(), false),
                Field::new("int", DataType::Int32, false),
            ],
        )
        .unwrap();
        let type_ids = (0..N)
            .map(|i| match i {
                0 => 0,
                1 => 1,
                _ => 3,
            })
            .collect();
        let union = UnionArray::try_new(
            fields_4,
            type_ids,
            None,
            vec![utf8.clone(), view.clone(), list.clone(), ints],
        )
        .unwrap();
        let m = assert_hidden_minify_roundtrip(&union);
        let u = m.as_union();
        assert!(u.child(0).nulls().is_none());
        assert_eq!(u.child(0).as_string::<i32>().values().len(), 100);
        assert!(u.child(1).nulls().is_none());
        let view_bytes: usize = u
            .child(1)
            .as_string_view()
            .data_buffers()
            .iter()
            .map(|b| b.len())
            .sum();
        assert_eq!(view_bytes, 100);
        // No row selects type id 2
        assert!(u.child(2).nulls().is_none());
        assert_eq!(u.child(2).as_list::<i32>().values().len(), 0);

        // SparseUnion nested inside a Struct with nulls intersects both masks
        let fields_3 = UnionFields::try_new(
            [0, 1, 2],
            [
                Field::new("utf8", DataType::Utf8, false),
                Field::new("view", DataType::Utf8View, false),
                Field::new("list", list.data_type().clone(), false),
            ],
        )
        .unwrap();
        let nested_union = UnionArray::try_new(
            fields_3,
            (0..N).map(|i| i8::from(i % 2 != 0)).collect(),
            None,
            vec![utf8, view, list],
        )
        .unwrap();
        let s = wrap_struct(
            Arc::new(nested_union),
            false,
            Some(NullBuffer::from_iter((0..N).map(|i| i == 0))),
        );
        let m = assert_hidden_minify_roundtrip(&s);
        let u = m.as_struct().column(0).as_union();
        assert_eq!(u.child(0).as_string::<i32>().values().len(), 100);
        assert!(u.child(1).as_string_view().data_buffers().is_empty());
        assert_eq!(u.child(2).as_list::<i32>().values().len(), 0);
    }

    #[test]
    fn test_hidden_dictionary_dense_union_and_ree_rows() {
        let one_valid = NullBuffer::from_iter((0..N).map(|i| i == 10));
        let all_null = NullBuffer::new_null(N);

        // Non-nullable dictionary: 1 valid row and all-hidden
        let dict: ArrayRef = Arc::new(
            DictionaryArray::<Int16Type>::try_new(
                Int16Array::from_iter_values(0..N as i16),
                padded_strings(N, 100),
            )
            .unwrap(),
        );
        let m = assert_hidden_minify_roundtrip(&wrap_struct(
            dict.clone(),
            false,
            Some(one_valid.clone()),
        ));
        let d = m.as_struct().column(0).as_dictionary::<Int16Type>();
        assert!(d.nulls().is_none() && d.values().len() == 1);
        assert_eq!(d.values().as_string::<i32>().values().len(), 100);

        let m = assert_hidden_minify_roundtrip(&wrap_struct(dict, false, Some(all_null.clone())));
        let d = m.as_struct().column(0).as_dictionary::<Int16Type>();
        assert!(d.nulls().is_none() && d.values().len() == 1);
        assert_eq!(d.values().as_string::<i32>().values().len(), 0);

        // Nullable dictionary with all-null keys drops all values
        let null_dict: ArrayRef = Arc::new(
            DictionaryArray::<Int16Type>::try_new(
                Int16Array::new(vec![0; N].into(), Some(all_null.clone())),
                padded_strings(N, 100),
            )
            .unwrap(),
        );
        let m =
            assert_hidden_minify_roundtrip(&wrap_struct(null_dict, true, Some(all_null.clone())));
        assert_eq!(
            m.as_struct()
                .column(0)
                .as_dictionary::<Int16Type>()
                .values()
                .len(),
            0
        );

        // DenseUnion: 1 valid row and all-hidden
        let dense_fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("a", DataType::Utf8, false),
                Field::new("b", DataType::Utf8, false),
            ],
        )
        .unwrap();
        let dense: ArrayRef = Arc::new(
            UnionArray::try_new(
                dense_fields,
                (0..N).map(|i| (i % 2) as i8).collect(),
                Some((0..N).map(|i| (i / 2) as i32).collect()),
                vec![padded_strings(N / 2, 100), padded_strings(N / 2, 100)],
            )
            .unwrap(),
        );
        let m = assert_hidden_minify_roundtrip(&wrap_struct(
            dense.clone(),
            false,
            Some(one_valid.clone()),
        ));
        let u = m.as_struct().column(0).as_union();
        assert_eq!(u.child(0).len(), 1);
        assert_eq!(u.child(0).as_string::<i32>().values().len(), 100);
        assert_eq!(u.child(1).len(), 0);

        let m = assert_hidden_minify_roundtrip(&wrap_struct(dense, false, Some(all_null)));
        let u = m.as_struct().column(0).as_union();
        assert_eq!(u.child(0).len(), 1);
        assert_eq!(u.child(0).as_string::<i32>().values().len(), 0);
        assert_eq!(u.child(1).len(), 0);

        // RunEndEncoded of Utf8 under struct with 1 valid row
        let run_ends = Int32Array::from_iter_values((1..=N as i32 / 10).map(|i| i * 10));
        let ree: ArrayRef =
            Arc::new(RunArray::try_new(&run_ends, padded_strings(N / 10, 100).as_ref()).unwrap());
        let m = assert_hidden_minify_roundtrip(&wrap_struct(ree, false, Some(one_valid)));
        let r = m.as_struct().column(0).as_run::<Int32Type>();
        assert_eq!(r.values().len(), N / 10);
        assert_eq!(r.values().as_string::<i32>().values().len(), 100);
    }

    #[test]
    fn test_all_hidden_non_null_fallbacks() {
        let long = "a".repeat(100);

        // SparseUnion (hides child 1) -> Struct (no nulls) -> non-nullable
        // Dictionary(keys [1, 1], values [null, "a"...])
        let dict: ArrayRef = Arc::new(
            DictionaryArray::<Int16Type>::try_new(
                Int16Array::from(vec![1, 1]),
                Arc::new(StringArray::from(vec![None, Some(long.as_str())])),
            )
            .unwrap(),
        );
        let union = sparse_union_hiding_second(Arc::new(wrap_struct(dict, false, None)));
        let m = assert_hidden_minify_roundtrip(&union);
        let d = m
            .as_union()
            .child(1)
            .as_struct()
            .column(0)
            .as_dictionary::<Int16Type>();
        assert_eq!(d.values().len(), 1);
        assert!(d.values().is_valid(0));
        assert_eq!(d.values().as_string::<i32>().values().len(), 0);

        // SparseUnion (hides child 1) -> Struct (row 0 null, row 1 valid) ->
        // non-nullable DenseUnion where row 0 points to null and row 1 is valid
        let dense_fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("a", DataType::Utf8, true),
                Field::new("b", DataType::Utf8, true),
            ],
        )
        .unwrap();
        let dense: ArrayRef = Arc::new(
            UnionArray::try_new(
                dense_fields,
                vec![0i8, 1].into(),
                Some(vec![0, 0].into()),
                vec![
                    Arc::new(StringArray::from(vec![None::<&str>])),
                    Arc::new(StringArray::from(vec![Some(long.as_str())])),
                ],
            )
            .unwrap(),
        );
        let s = wrap_struct(dense, false, Some(NullBuffer::from(vec![false, true])));
        let m = assert_hidden_minify_roundtrip(&sparse_union_hiding_second(Arc::new(s)));
        let u = m.as_union().child(1).as_struct().column(0).as_union();
        assert_eq!(u.child(0).len(), 0);
        assert_eq!(u.child(1).len(), 1);
        assert!(u.child(1).is_valid(0));
        assert_eq!(u.child(1).as_string::<i32>().values().len(), 0);
    }

    #[test]
    fn test_no_hidden_rows_fast_path() {
        let strings: ArrayRef = Arc::new(StringArray::new(
            OffsetBuffer::from_lengths(std::iter::repeat_n(4, N)),
            Buffer::from_vec(vec![b'a'; 4 * N]),
            None,
        ));
        let s = wrap_struct(strings.clone(), false, None);
        assert_same_buffers(&s.to_data(), &minify(&s).unwrap().to_data());

        let fsl = FixedSizeListArray::new(
            Arc::new(Field::new_list_field(DataType::Utf8, false)),
            2,
            strings.clone(),
            None,
        );
        assert_same_buffers(&fsl.to_data(), &minify(&fsl).unwrap().to_data());

        let fields = UnionFields::try_new([0], [Field::new("s", DataType::Utf8, false)]).unwrap();
        let u = UnionArray::try_new(fields, vec![0i8; N].into(), None, vec![strings]).unwrap();
        assert_same_buffers(&u.to_data(), &minify(&u).unwrap().to_data());
    }
}
