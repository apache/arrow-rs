// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::null_sentinel;
use arrow_array::types::{ByteArrayType, ByteViewType};
use arrow_array::*;
use arrow_buffer::bit_util::ceil;
use arrow_buffer::{
    ArrowNativeType, BooleanBuffer, MutableBuffer, NullBuffer, OffsetBuffer, ScalarBuffer,
};
use arrow_data::{ByteView, MAX_INLINE_VIEW_LEN};
use arrow_schema::{ArrowError, SortOptions};
use builder::make_view;

/// The block size of the variable length encoding
pub const BLOCK_SIZE: usize = 32;

/// The first block is split into `MINI_BLOCK_COUNT` mini-blocks
///
/// This helps to reduce the space amplification for small strings
pub const MINI_BLOCK_COUNT: usize = 4;

/// The mini block size
pub const MINI_BLOCK_SIZE: usize = BLOCK_SIZE / MINI_BLOCK_COUNT;

/// The continuation token
pub const BLOCK_CONTINUATION: u8 = 0xFF;

/// Indicates an empty string
pub const EMPTY_SENTINEL: u8 = 1;

/// Indicates a non-empty string
pub const NON_EMPTY_SENTINEL: u8 = 2;

/// Indicates a Null value (for DataType::Null)
pub const NULL_VALUE_SENTINEL: u8 = 3;

/// Returns the padded length of the encoded length of the given length
#[inline]
pub fn padded_length(a: Option<usize>) -> usize {
    match a {
        Some(a) => non_null_padded_length(a),
        None => 1,
    }
}

/// Returns the padded length of the encoded length of the given length
#[inline]
pub(crate) fn non_null_padded_length(len: usize) -> usize {
    if len <= BLOCK_SIZE {
        1 + ceil(len, MINI_BLOCK_SIZE) * (MINI_BLOCK_SIZE + 1)
    } else {
        // Each miniblock ends with a 1 byte continuation, therefore add
        // `(MINI_BLOCK_COUNT - 1)` additional bytes over non-miniblock size
        MINI_BLOCK_COUNT + ceil(len, BLOCK_SIZE) * (BLOCK_SIZE + 1)
    }
}

/// Decodes a single byte from each row, where a valid value is determined via
/// a configurable sentinel. Optionally returns `None` if there are no null values.
pub(crate) fn decode_nulls_sentinel(
    rows: &[&[u8]],
    options: SortOptions,
) -> Result<Option<NullBuffer>, ArrowError> {
    let null_sentinel = null_sentinel(options);
    let nulls = MutableBuffer::try_collect_bool(rows.len(), |x| rows[x][0] != null_sentinel)
        .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
    let nulls = BooleanBuffer::new(nulls.into(), 0, rows.len());
    let nulls = NullBuffer::new(nulls);
    Ok((nulls.null_count() > 0).then_some(nulls))
}

/// Encodes each value of `input_array` into its row in `data`, and advances that
/// row's offset past the bytes written
pub(crate) fn encode_generic_byte_array<T: ByteArrayType>(
    data: &mut [u8],
    offsets: &mut [usize],
    input_array: &GenericByteArray<T>,
    opts: SortOptions,
) {
    let bytes = input_array.values().as_slice();
    let encode_value = |out: &mut [u8], start_end: &[T::Offset]| {
        let item_range = start_end[0].as_usize()..start_end[1].as_usize();
        // SAFETY: the offsets of the input are valid by construction
        // so it is ok to use unsafe here
        let item = unsafe { bytes.get_unchecked(item_range) };
        encode_one(out, Some(item), opts)
    };
    let input_offsets = input_array.value_offsets().windows(2);
    let rows = offsets.iter_mut().skip(1).zip(input_offsets);
    match input_array.nulls().filter(|n| n.null_count() > 0) {
        Some(nulls) => {
            for ((offset, start_end), is_valid) in rows.zip(nulls.iter()) {
                let out = &mut data[*offset..];
                *offset += match is_valid {
                    true => encode_value(out, start_end),
                    false => encode_null(out, opts),
                };
            }
        }
        None => {
            for (offset, start_end) in rows {
                *offset += encode_value(&mut data[*offset..], start_end);
            }
        }
    }
}

/// Encodes each value of `array` into its row in `data`, and advances that row's
/// offset past the bytes written
pub(crate) fn encode_byte_view_array<T: ByteViewType>(
    data: &mut [u8],
    offsets: &mut [usize],
    array: &GenericByteViewArray<T>,
    opts: SortOptions,
) {
    let buffers = array.data_buffers();
    // `view_as_bytes` is `view` borrowed from the views buffer, so that an inline
    // value can be sliced without copying the view first
    let encode_view = |out: &mut [u8], view: u128, view_as_bytes: &[u8; 16]| {
        let len = view as u32 as usize;
        if len <= MAX_INLINE_VIEW_LEN as usize {
            encode_one(out, Some(&view_as_bytes[4..4 + len]), opts)
        } else {
            let view = ByteView::from(view);
            let buffer = &buffers[view.buffer_index as usize];
            encode_one(out, Some(&buffer[view.offset as usize..][..len]), opts)
        }
    };
    let views = array.views();
    let (view_bytes, _) = views.inner().as_slice().as_chunks::<16>();
    let rows = offsets.iter_mut().skip(1).zip(views.iter().zip(view_bytes));
    match array.nulls().filter(|n| n.null_count() > 0) {
        Some(nulls) => {
            for ((offset, (&view, view_as_bytes)), is_valid) in rows.zip(nulls.iter()) {
                let out = &mut data[*offset..];
                *offset += match is_valid {
                    true => encode_view(out, view, view_as_bytes),
                    false => encode_null(out, opts),
                };
            }
        }
        None => {
            for (offset, (&view, view_as_bytes)) in rows {
                *offset += encode_view(&mut data[*offset..], view, view_as_bytes);
            }
        }
    }
}

pub fn encode_null(out: &mut [u8], opts: SortOptions) -> usize {
    out[0] = null_sentinel(opts);
    1
}

pub fn encode_empty(out: &mut [u8], opts: SortOptions) -> usize {
    out[0] = match opts.descending {
        true => !EMPTY_SENTINEL,
        false => EMPTY_SENTINEL,
    };
    1
}

/// Ensure `NullArray`s don't get encoded as empty lists which can lose their length
pub fn encode_null_value(out: &mut [u8], opts: SortOptions) -> usize {
    out[0] = match opts.descending {
        true => !NON_EMPTY_SENTINEL,
        false => NON_EMPTY_SENTINEL,
    };
    out[1] = match opts.descending {
        true => !NULL_VALUE_SENTINEL,
        false => NULL_VALUE_SENTINEL,
    };
    2
}

/// Variable length values are encoded as
///
/// - single `0_u8` if null
/// - single `1_u8` if empty array
/// - `2_u8` if not empty, followed by one or more blocks
///
/// where a block is encoded as
///
/// - [`BLOCK_SIZE`] bytes of string data, padded with 0s
/// - `0xFF_u8` if this is not the last block for this string
/// - otherwise the length of the block as a `u8`
#[inline]
pub fn encode_one(out: &mut [u8], val: Option<&[u8]>, opts: SortOptions) -> usize {
    match val {
        None => encode_null(out, opts),
        Some([]) => encode_empty(out, opts),
        Some(val) => {
            // Write `2_u8` to demarcate as non-empty, non-null string
            out[0] = NON_EMPTY_SENTINEL;

            let len = if val.len() <= BLOCK_SIZE {
                1 + encode_blocks::<MINI_BLOCK_SIZE>(&mut out[1..], val)
            } else {
                let (initial, rem) = val.split_at(BLOCK_SIZE);
                let offset = encode_blocks::<MINI_BLOCK_SIZE>(&mut out[1..], initial);
                out[offset] = BLOCK_CONTINUATION;
                1 + offset + encode_blocks::<BLOCK_SIZE>(&mut out[1 + offset..], rem)
            };

            if opts.descending {
                // Invert bits
                out[..len].iter_mut().for_each(|v| *v = !*v)
            }
            len
        }
    }
}

/// Writes `val` in `SIZE` blocks with the appropriate continuation tokens
#[inline]
fn encode_blocks<const SIZE: usize>(out: &mut [u8], val: &[u8]) -> usize {
    let block_count = ceil(val.len(), SIZE);
    let end_offset = block_count * (SIZE + 1);
    let to_write = &mut out[..end_offset];

    let (chunks, remainder) = val.as_chunks::<SIZE>();
    let to_write_chunks = to_write.chunks_exact_mut(SIZE + 1);
    for (input, output) in chunks.iter().zip(to_write_chunks) {
        let out_block: &mut [u8; SIZE] = (&mut output[..SIZE]).try_into().unwrap();

        *out_block = *input;

        // Indicate that there are further blocks to follow
        output[SIZE] = BLOCK_CONTINUATION;
    }

    if !remainder.is_empty() {
        let start_offset = (block_count - 1) * (SIZE + 1);
        copy_short(&mut to_write[start_offset..start_offset + SIZE], remainder);
        *to_write.last_mut().unwrap() = remainder.len() as u8;
    } else {
        // We must overwrite the continuation marker written by the loop above
        *to_write.last_mut().unwrap() = SIZE as u8;
    }
    end_offset
}

/// Copies `src`, which must be at most 32 bytes, to the start of `dst`, which
/// must be at least as long as `src`
#[inline]
fn copy_short(dst: &mut [u8], src: &[u8]) {
    let n = src.len();
    debug_assert!(n <= 32);
    // `copy_from_slice` compiles to a `memcpy` call if the length isn't known at
    // compile time. Two fixed-size copies that may overlap avoid the call: 5 bytes
    // are copied as 0..4 and 1..5.
    if n >= 16 {
        dst[..16].copy_from_slice(&src[..16]);
        dst[n - 16..n].copy_from_slice(&src[n - 16..]);
    } else if n >= 8 {
        dst[..8].copy_from_slice(&src[..8]);
        dst[n - 8..n].copy_from_slice(&src[n - 8..]);
    } else if n >= 4 {
        dst[..4].copy_from_slice(&src[..4]);
        dst[n - 4..n].copy_from_slice(&src[n - 4..]);
    } else if n >= 2 {
        dst[..2].copy_from_slice(&src[..2]);
        dst[n - 2..n].copy_from_slice(&src[n - 2..]);
    } else if n == 1 {
        dst[0] = src[0];
    }
}

/// Decodes a single block of data
/// The `f` function accepts a slice of the decoded data, it may be called multiple times
pub fn decode_blocks(row: &[u8], options: SortOptions, mut f: impl FnMut(&[u8])) -> usize {
    let (non_empty_sentinel, continuation) = match options.descending {
        true => (!NON_EMPTY_SENTINEL, !BLOCK_CONTINUATION),
        false => (NON_EMPTY_SENTINEL, BLOCK_CONTINUATION),
    };

    if row[0] != non_empty_sentinel {
        // Empty or null string
        return 1;
    }

    // Extracts the block length from the sentinel
    let block_len = |sentinel: u8| match options.descending {
        true => !sentinel as usize,
        false => sentinel as usize,
    };

    let mut idx = 1;
    for _ in 0..MINI_BLOCK_COUNT {
        let sentinel = row[idx + MINI_BLOCK_SIZE];
        if sentinel != continuation {
            f(&row[idx..idx + block_len(sentinel)]);
            return idx + MINI_BLOCK_SIZE + 1;
        }
        f(&row[idx..idx + MINI_BLOCK_SIZE]);
        idx += MINI_BLOCK_SIZE + 1;
    }

    loop {
        let sentinel = row[idx + BLOCK_SIZE];
        if sentinel != continuation {
            f(&row[idx..idx + block_len(sentinel)]);
            return idx + BLOCK_SIZE + 1;
        }
        f(&row[idx..idx + BLOCK_SIZE]);
        idx += BLOCK_SIZE + 1;
    }
}

/// Returns the number of bytes of encoded data
#[inline]
fn decoded_len(row: &[u8], options: SortOptions) -> usize {
    let (non_empty_sentinel, continuation) = match options.descending {
        true => (!NON_EMPTY_SENTINEL, !BLOCK_CONTINUATION),
        false => (NON_EMPTY_SENTINEL, BLOCK_CONTINUATION),
    };

    if row[0] != non_empty_sentinel {
        return 0;
    }

    let block_len = |sentinel: u8| match options.descending {
        true => !sentinel as usize,
        false => sentinel as usize,
    };

    let mut idx = 1;
    let mut len = 0;
    for _ in 0..MINI_BLOCK_COUNT {
        let sentinel = row[idx + MINI_BLOCK_SIZE];
        if sentinel != continuation {
            return len + block_len(sentinel);
        }
        len += MINI_BLOCK_SIZE;
        idx += MINI_BLOCK_SIZE + 1;
    }

    loop {
        let sentinel = row[idx + BLOCK_SIZE];
        if sentinel != continuation {
            return len + block_len(sentinel);
        }
        len += BLOCK_SIZE;
        idx += BLOCK_SIZE + 1;
    }
}

/// Decodes a binary array from `rows` with the provided `options`
pub fn decode_binary<I: OffsetSizeTrait>(
    rows: &mut [&[u8]],
    options: SortOptions,
) -> Result<GenericBinaryArray<I>, ArrowError> {
    let len = rows.len();
    let nulls = decode_nulls_sentinel(rows, options)?;

    let values_capacity = rows.iter().map(|row| decoded_len(row, options)).sum();
    I::from_usize(values_capacity).ok_or(ArrowError::OffsetOverflowError(values_capacity))?;
    let mut offsets = Vec::<I>::with_capacity(len + 1);
    offsets.push(I::zero());
    let mut values = MutableBuffer::try_with_capacity(values_capacity)
        .map_err(|e| ArrowError::MemoryError(e.to_string()))?;

    for row in rows {
        let offset = decode_blocks(row, options, |b| values.extend_from_slice(b));
        *row = &row[offset..];
        offsets.push(I::usize_as(values.len()))
    }

    if options.descending {
        values.as_slice_mut().iter_mut().for_each(|o| *o = !*o)
    }

    // SAFETY:
    // Valid by construction above
    Ok(unsafe {
        GenericBinaryArray::new_unchecked(
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            values.into(),
            nulls,
        )
    })
}

// Keep specializations out-of-line so the dispatcher does not merge ascending
// and descending loops into a single oversized stack frame.
#[inline(never)]
fn decode_binary_view_inner<const VALIDATE_UTF8: bool, const DESCENDING: bool>(
    rows: &mut [&[u8]],
    options: SortOptions,
) -> Result<BinaryViewArray, ArrowError> {
    let options = SortOptions {
        descending: DESCENDING,
        ..options
    };
    let len = rows.len();
    let inline_str_max_len = MAX_INLINE_VIEW_LEN as usize;

    let nulls = decode_nulls_sentinel(rows, options)?;

    // Capacity for all long strings plus room for one short string
    let mut values_capacity = inline_str_max_len;
    let mut inline_capacity = 0;
    for row in rows.iter() {
        let len = decoded_len(row, options);
        if len > inline_str_max_len {
            values_capacity += len;
        } else if VALIDATE_UTF8 {
            inline_capacity += len;
        }
    }
    // Every view offset is at most the total length of the non-inlined values,
    // so checking it once here keeps the offsets below within the `i32` range
    // the Arrow spec requires
    let long_values_len = values_capacity - inline_str_max_len;
    if long_values_len > i32::MAX as usize {
        return Err(ArrowError::InvalidArgumentError(format!(
            "{long_values_len} bytes of non-inlined values too long to decode into a view array with a single data buffer"
        )));
    }
    let mut values = MutableBuffer::try_with_capacity(values_capacity)
        .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
    let mut view_utf8_validation_buffer = if VALIDATE_UTF8 {
        Vec::with_capacity(inline_capacity)
    } else {
        Vec::new()
    };

    let non_empty_sentinel = match DESCENDING {
        true => !NON_EMPTY_SENTINEL,
        false => NON_EMPTY_SENTINEL,
    };
    let mut views = vec![0_u128; len];
    for (view, row) in views.iter_mut().zip(rows.iter_mut()) {
        // Both null and empty string views are represented as `0_u128`.
        if row[0] != non_empty_sentinel {
            *row = &row[1..];
            continue;
        }
        let start_offset = values.len();
        let offset = decode_blocks(row, options, |b| values.extend_from_slice(b));
        let decoded_len = values.len() - start_offset;

        let val = &mut values[start_offset..];
        if DESCENDING {
            val.iter_mut().for_each(|o| *o = !*o);
        }

        if decoded_len <= inline_str_max_len {
            *view = make_view(val, 0, 0);
            if VALIDATE_UTF8 {
                view_utf8_validation_buffer.extend_from_slice(val);
            }
            values.truncate(start_offset);
        } else {
            *view = ByteView::new(decoded_len as u32, &val[..4])
                .with_offset(start_offset as u32)
                .as_u128();
        }
        *row = &row[offset..];
    }

    if VALIDATE_UTF8 {
        std::str::from_utf8(&values).unwrap();
        std::str::from_utf8(&view_utf8_validation_buffer).unwrap();
    }

    // SAFETY:
    // Valid by construction above
    Ok(unsafe { BinaryViewArray::new_unchecked(views.into(), [values.into()].into(), nulls) })
}

/// Decodes a binary view array from `rows` with the provided `options`
///
/// Returns an error if the non-inlined values are longer than `i32::MAX` bytes,
/// the most a single data buffer can address
pub fn decode_binary_view(
    rows: &mut [&[u8]],
    options: SortOptions,
) -> Result<BinaryViewArray, ArrowError> {
    if options.descending {
        decode_binary_view_inner::<false, true>(rows, options)
    } else {
        decode_binary_view_inner::<false, false>(rows, options)
    }
}

/// Decodes a string array from `rows` with the provided `options`
///
/// # Safety
///
/// The row must contain valid UTF-8 data
pub unsafe fn decode_string<I: OffsetSizeTrait>(
    rows: &mut [&[u8]],
    options: SortOptions,
    validate_utf8: bool,
) -> Result<GenericStringArray<I>, ArrowError> {
    let decoded = decode_binary::<I>(rows, options)?;

    if validate_utf8 {
        return Ok(GenericStringArray::from(decoded));
    }

    let (offsets, values, nulls) = decoded.into_parts();

    // SAFETY:
    // Row data must have come from a valid UTF-8 array
    Ok(unsafe { GenericStringArray::new_unchecked(offsets, values, nulls) })
}

/// Decodes a string view array from `rows` with the provided `options`
///
/// # Safety
///
/// The row must contain valid UTF-8 data
///
/// Returns an error if the non-inlined values are longer than `i32::MAX` bytes,
/// the most a single data buffer can address
pub unsafe fn decode_string_view(
    rows: &mut [&[u8]],
    options: SortOptions,
    validate_utf8: bool,
) -> Result<StringViewArray, ArrowError> {
    let view = match (validate_utf8, options.descending) {
        (false, false) => decode_binary_view_inner::<false, false>(rows, options)?,
        (false, true) => decode_binary_view_inner::<false, true>(rows, options)?,
        (true, false) => decode_binary_view_inner::<true, false>(rows, options)?,
        (true, true) => decode_binary_view_inner::<true, true>(rows, options)?,
    };
    Ok(unsafe { view.to_string_view_unchecked() })
}

pub fn decode_null_value(rows: &mut [&[u8]], options: SortOptions) {
    for row in rows.iter_mut() {
        let (sentinel1, sentinel2) = match options.descending {
            true => (!NON_EMPTY_SENTINEL, !NULL_VALUE_SENTINEL),
            false => (NON_EMPTY_SENTINEL, NULL_VALUE_SENTINEL),
        };
        debug_assert_eq!(row[0], sentinel1, "Expected NULL_VALUE_SENTINEL at byte 0");
        debug_assert_eq!(row[1], sentinel2, "Expected NULL_VALUE_SENTINEL at byte 1");
        *row = &row[2..];
    }
}
