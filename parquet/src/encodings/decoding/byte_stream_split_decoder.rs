// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::marker::PhantomData;
use std::mem::MaybeUninit;

use bytes::Bytes;

use crate::basic::{Encoding, Type};
use crate::data_type::private::ParquetValueType;
use crate::data_type::{DataType, SliceAsBytes};
use crate::errors::{ParquetError, Result};

use super::Decoder;

pub struct ByteStreamSplitDecoder<T: DataType> {
    _phantom: PhantomData<T>,
    encoded_bytes: Bytes,
    total_num_values: usize,
    values_decoded: usize,
}

impl<T: DataType> Default for ByteStreamSplitDecoder<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: DataType> ByteStreamSplitDecoder<T> {
    pub fn new() -> Self {
        Self {
            _phantom: PhantomData,
            encoded_bytes: Bytes::new(),
            total_num_values: 0,
            values_decoded: 0,
        }
    }
}

#[inline]
fn write_bytes(dst: &mut [MaybeUninit<u8>], src: &[u8]) {
    assert_eq!(dst.len(), src.len());
    for (out, &b) in dst.iter_mut().zip(src) {
        out.write(b);
    }
}

// Here we assume src contains the full data (which it must, since we're
// can only know where to split the streams once all data is collected),
// but dst can be just a slice starting from the given index.
// We iterate over the output bytes and fill them in from their strided
// input byte locations.
fn join_streams_const<const TYPE_SIZE: usize>(
    src: &[u8],
    dst: &mut [MaybeUninit<u8>],
    stride: usize,
    values_decoded: usize,
) {
    let num_values = dst.len() / TYPE_SIZE;
    if num_values == 0 {
        return;
    }

    let (dst_values, dst_tail) = dst.as_chunks_mut::<TYPE_SIZE>();
    debug_assert!(dst_tail.is_empty());

    let src_streams: [&[u8]; TYPE_SIZE] = std::array::from_fn(|j| {
        let start = j * stride + values_decoded;
        &src[start..start + num_values]
    });

    for (i, dst_val) in dst_values.iter_mut().enumerate() {
        for (dst_byte, stream) in dst_val.iter_mut().zip(&src_streams) {
            dst_byte.write(stream[i]);
        }
    }
}

fn join_streams_2(s0: &[u8], s1: &[u8], dst: &mut [[MaybeUninit<u8>; 2]]) {
    let n = dst.len();
    let s0 = &s0[..n];
    let s1 = &s1[..n];
    for (dst_val, (&b0, &b1)) in dst.iter_mut().zip(s0.iter().zip(s1.iter())) {
        *dst_val = [MaybeUninit::new(b0), MaybeUninit::new(b1)];
    }
}

fn join_streams_4(s0: &[u8], s1: &[u8], s2: &[u8], s3: &[u8], dst: &mut [[u8; 4]]) {
    let n = dst.len();
    let s0 = &s0[..n];
    let s1 = &s1[..n];
    let s2 = &s2[..n];
    let s3 = &s3[..n];
    for i in 0..n {
        dst[i] = [s0[i], s1[i], s2[i], s3[i]];
    }
}

fn join_streams_4_uninit(
    s0: &[u8],
    s1: &[u8],
    s2: &[u8],
    s3: &[u8],
    dst: &mut [[MaybeUninit<u8>; 4]],
) {
    let n = dst.len();
    let s0 = &s0[..n];
    let s1 = &s1[..n];
    let s2 = &s2[..n];
    let s3 = &s3[..n];
    for i in 0..n {
        dst[i] = [
            MaybeUninit::new(s0[i]),
            MaybeUninit::new(s1[i]),
            MaybeUninit::new(s2[i]),
            MaybeUninit::new(s3[i]),
        ];
    }
}

fn join_streams_2_full(
    src: &[u8],
    dst: &mut [MaybeUninit<u8>],
    stride: usize,
    values_decoded: usize,
) {
    let num_values = dst.len() / 2;
    if num_values == 0 {
        return;
    }
    let (dst_values, dst_tail) = dst.as_chunks_mut::<2>();
    debug_assert!(dst_tail.is_empty());
    let s0 = &src[values_decoded..values_decoded + num_values];
    let s1 = &src[stride + values_decoded..stride + values_decoded + num_values];
    join_streams_2(s0, s1, dst_values);
}

fn join_streams_4_full(
    src: &[u8],
    dst: &mut [MaybeUninit<u8>],
    stride: usize,
    values_decoded: usize,
) {
    let num_values = dst.len() / 4;
    if num_values == 0 {
        return;
    }
    let (dst_values, dst_tail) = dst.as_chunks_mut::<4>();
    debug_assert!(dst_tail.is_empty());
    let s0 = &src[values_decoded..values_decoded + num_values];
    let s1 = &src[stride + values_decoded..stride + values_decoded + num_values];
    let s2 = &src[2 * stride + values_decoded..2 * stride + values_decoded + num_values];
    let s3 = &src[3 * stride + values_decoded..3 * stride + values_decoded + num_values];
    join_streams_4_uninit(s0, s1, s2, s3, dst_values);
}

fn join_streams_8(src: &[u8], dst: &mut [MaybeUninit<u8>], stride: usize, values_decoded: usize) {
    let num_values = dst.len() / 8;
    if num_values == 0 {
        return;
    }
    let (dst_values, dst_tail) = dst.as_chunks_mut::<8>();
    debug_assert!(dst_tail.is_empty());

    let s0 = &src[values_decoded..values_decoded + num_values];
    let s1 = &src[stride + values_decoded..stride + values_decoded + num_values];
    let s2 = &src[2 * stride + values_decoded..2 * stride + values_decoded + num_values];
    let s3 = &src[3 * stride + values_decoded..3 * stride + values_decoded + num_values];
    let s4 = &src[4 * stride + values_decoded..4 * stride + values_decoded + num_values];
    let s5 = &src[5 * stride + values_decoded..5 * stride + values_decoded + num_values];
    let s6 = &src[6 * stride + values_decoded..6 * stride + values_decoded + num_values];
    let s7 = &src[7 * stride + values_decoded..7 * stride + values_decoded + num_values];
    for i in 0..num_values {
        dst_values[i] = [
            MaybeUninit::new(s0[i]),
            MaybeUninit::new(s1[i]),
            MaybeUninit::new(s2[i]),
            MaybeUninit::new(s3[i]),
            MaybeUninit::new(s4[i]),
            MaybeUninit::new(s5[i]),
            MaybeUninit::new(s6[i]),
            MaybeUninit::new(s7[i]),
        ];
    }
}

fn join_streams_16_lanes(
    s: &[&[u8]],
    offset: usize,
    q0: &mut [[u8; 4]],
    q1: &mut [[u8; 4]],
    q2: &mut [[u8; 4]],
    q3: &mut [[u8; 4]],
) {
    let end = offset + q0.len();
    join_streams_4(
        &s[0][offset..end],
        &s[1][offset..end],
        &s[2][offset..end],
        &s[3][offset..end],
        q0,
    );
    join_streams_4(
        &s[4][offset..end],
        &s[5][offset..end],
        &s[6][offset..end],
        &s[7][offset..end],
        q1,
    );
    join_streams_4(
        &s[8][offset..end],
        &s[9][offset..end],
        &s[10][offset..end],
        &s[11][offset..end],
        q2,
    );
    join_streams_4(
        &s[12][offset..end],
        &s[13][offset..end],
        &s[14][offset..end],
        &s[15][offset..end],
        q3,
    );
}

fn join_streams_16(src: &[u8], dst: &mut [MaybeUninit<u8>], stride: usize, values_decoded: usize) {
    const CHUNK: usize = 256;
    let num_values = dst.len() / 16;
    if num_values == 0 {
        return;
    }
    let (dst_values, dst_tail) = dst.as_chunks_mut::<16>();
    debug_assert!(dst_tail.is_empty());

    let s: [&[u8]; 16] = std::array::from_fn(|j| {
        let start = j * stride + values_decoded;
        &src[start..start + num_values]
    });

    let mut q0 = [[0u8; 4]; CHUNK];
    let mut q1 = [[0u8; 4]; CHUNK];
    let mut q2 = [[0u8; 4]; CHUNK];
    let mut q3 = [[0u8; 4]; CHUNK];

    let mut offset = 0;
    for chunk in dst_values.chunks_mut(CHUNK) {
        let len = chunk.len();
        let q0_slc = &mut q0[..len];
        let q1_slc = &mut q1[..len];
        let q2_slc = &mut q2[..len];
        let q3_slc = &mut q3[..len];
        join_streams_16_lanes(&s, offset, q0_slc, q1_slc, q2_slc, q3_slc);
        for (dst_val, (((a, b), c), d)) in chunk.iter_mut().zip(
            q0_slc
                .iter()
                .zip(q1_slc.iter())
                .zip(q2_slc.iter())
                .zip(q3_slc.iter()),
        ) {
            write_bytes(&mut dst_val[0..4], a);
            write_bytes(&mut dst_val[4..8], b);
            write_bytes(&mut dst_val[8..12], c);
            write_bytes(&mut dst_val[12..16], d);
        }
        offset += len;
    }
}

fn join_streams_32(src: &[u8], dst: &mut [MaybeUninit<u8>], stride: usize, values_decoded: usize) {
    const CHUNK: usize = 256;
    let num_values = dst.len() / 32;
    if num_values == 0 {
        return;
    }
    let (dst_values, dst_tail) = dst.as_chunks_mut::<32>();
    debug_assert!(dst_tail.is_empty());

    let s: [&[u8]; 32] = std::array::from_fn(|j| {
        let start = j * stride + values_decoded;
        &src[start..start + num_values]
    });

    let mut q0 = [[0u8; 4]; CHUNK];
    let mut q1 = [[0u8; 4]; CHUNK];
    let mut q2 = [[0u8; 4]; CHUNK];
    let mut q3 = [[0u8; 4]; CHUNK];

    let mut offset = 0;
    for chunk in dst_values.chunks_mut(CHUNK) {
        let len = chunk.len();
        let q0_slc = &mut q0[..len];
        let q1_slc = &mut q1[..len];
        let q2_slc = &mut q2[..len];
        let q3_slc = &mut q3[..len];
        join_streams_16_lanes(&s[..16], offset, q0_slc, q1_slc, q2_slc, q3_slc);
        for (dst_val, (((a, b), c), d)) in chunk.iter_mut().zip(
            q0_slc
                .iter()
                .zip(q1_slc.iter())
                .zip(q2_slc.iter())
                .zip(q3_slc.iter()),
        ) {
            write_bytes(&mut dst_val[0..4], a);
            write_bytes(&mut dst_val[4..8], b);
            write_bytes(&mut dst_val[8..12], c);
            write_bytes(&mut dst_val[12..16], d);
        }

        join_streams_16_lanes(&s[16..], offset, q0_slc, q1_slc, q2_slc, q3_slc);
        for (dst_val, (((a, b), c), d)) in chunk.iter_mut().zip(
            q0_slc
                .iter()
                .zip(q1_slc.iter())
                .zip(q2_slc.iter())
                .zip(q3_slc.iter()),
        ) {
            write_bytes(&mut dst_val[16..20], a);
            write_bytes(&mut dst_val[20..24], b);
            write_bytes(&mut dst_val[24..28], c);
            write_bytes(&mut dst_val[28..32], d);
        }
        offset += len;
    }
}

// Like the above, but type_size is not known at compile time.
fn join_streams_variable(
    src: &[u8],
    dst: &mut [MaybeUninit<u8>],
    stride: usize,
    type_size: usize,
    values_decoded: usize,
) {
    const VALUE_BLOCK: usize = 16;
    const BYTE_BLOCK: usize = 8;

    let num_values = dst.len() / type_size;
    if num_values == 0 {
        return;
    }

    let mut val_offset = 0;
    while val_offset + VALUE_BLOCK <= num_values {
        let dst_block = &mut dst[val_offset * type_size..(val_offset + VALUE_BLOCK) * type_size];
        let mut j = 0;
        while j + BYTE_BLOCK <= type_size {
            let mut tile = [[0u8; VALUE_BLOCK]; BYTE_BLOCK];
            for (jj, lane) in tile.iter_mut().enumerate() {
                let src_start = (j + jj) * stride + values_decoded + val_offset;
                lane.copy_from_slice(&src[src_start..src_start + VALUE_BLOCK]);
            }
            for i in 0..VALUE_BLOCK {
                let row = &mut dst_block[i * type_size + j..i * type_size + j + BYTE_BLOCK];
                for (out, lane) in row.iter_mut().zip(&tile) {
                    out.write(lane[i]);
                }
            }
            j += BYTE_BLOCK;
        }
        while j < type_size {
            let src_start = j * stride + values_decoded + val_offset;
            let lane = &src[src_start..src_start + VALUE_BLOCK];
            for (i, &b) in lane.iter().enumerate() {
                dst_block[i * type_size + j].write(b);
            }
            j += 1;
        }
        val_offset += VALUE_BLOCK;
    }

    let sub_src = &src[values_decoded..];
    for i in val_offset..num_values {
        let row = &mut dst[i * type_size..(i + 1) * type_size];
        for (j, out) in row.iter_mut().enumerate() {
            out.write(sub_src[i + j * stride]);
        }
    }
}

/// Joins `BYTE_STREAM_SPLIT` streams from `src` into `dst`, starting at `values_decoded`.
///
/// Caller must ensure `type_size > 0`, `dst.len()` is a multiple of `type_size`,
/// `src.len() >= stride * type_size`, and `values_decoded + dst.len() / type_size <= stride`.
/// Initializes every byte in `dst`.
pub(crate) fn join_streams_uninit(
    src: &[u8],
    dst: &mut [MaybeUninit<u8>],
    stride: usize,
    type_size: usize,
    values_decoded: usize,
) {
    if dst.is_empty() {
        return;
    }
    assert!(type_size > 0 && dst.len().is_multiple_of(type_size));
    match type_size {
        1 => {
            let num_values = dst.len();
            write_bytes(dst, &src[values_decoded..values_decoded + num_values]);
        }
        2 => join_streams_2_full(src, dst, stride, values_decoded),
        3 => join_streams_const::<3>(src, dst, stride, values_decoded),
        4 => join_streams_4_full(src, dst, stride, values_decoded),
        5 => join_streams_const::<5>(src, dst, stride, values_decoded),
        6 => join_streams_const::<6>(src, dst, stride, values_decoded),
        7 => join_streams_const::<7>(src, dst, stride, values_decoded),
        8 => join_streams_8(src, dst, stride, values_decoded),
        16 => join_streams_16(src, dst, stride, values_decoded),
        32 => join_streams_32(src, dst, stride, values_decoded),
        _ => join_streams_variable(src, dst, stride, type_size, values_decoded),
    }
}

/// Returns the number of values physically present in a BYTE_STREAM_SPLIT page.
///
/// `num_values` is an upper bound rather than an exact count: for a V1 data page it is
/// the number of levels, which includes nulls (and repetition levels), while only
/// non-null values are encoded. The byte streams therefore must not hold more values
/// than `num_values`, but they may legitimately hold fewer. The stride between the
/// streams, and so the number of values that can be decoded, comes from the encoded
/// length. If the page declares more values than are present, the column reader reports
/// that it could not read enough values instead of indexing past the end of the buffer.
fn check_encoded_value_count(encoded_values: usize, num_values: usize) -> Result<usize> {
    if encoded_values > num_values {
        return Err(general_err!(
            "Invalid BYTE_STREAM_SPLIT data: {encoded_values} encoded values exceeds the {num_values} values expected"
        ));
    }
    Ok(encoded_values)
}

impl<T: DataType> Decoder<T> for ByteStreamSplitDecoder<T> {
    fn set_data(&mut self, data: Bytes, num_values: usize) -> Result<()> {
        let type_size = T::get_type_size();
        if !data.len().is_multiple_of(type_size) {
            return Err(general_err!(
                "Invalid BYTE_STREAM_SPLIT data length {} for values of size {type_size}",
                data.len()
            ));
        }

        self.total_num_values = check_encoded_value_count(data.len() / type_size, num_values)?;
        self.encoded_bytes = data;
        self.values_decoded = 0;

        Ok(())
    }

    fn get(&mut self, buffer: &mut [<T as DataType>::T]) -> Result<usize> {
        let type_size = T::get_type_size();
        if !matches!(type_size, 4 | 8) {
            return Err(general_err!(
                "byte stream split unsupported for data types of size {} bytes",
                type_size
            ));
        }

        let total_remaining_values = self.values_left();
        let num_values = buffer.len().min(total_remaining_values);
        let buffer = &mut buffer[..num_values];

        // SAFETY: i/f32 and i/f64 have no constraints on their internal representation,
        // and `join_streams_*` only writes initialized bytes into `out_uninit`.
        let out_uninit = unsafe {
            let raw_out_bytes = <T as DataType>::T::slice_as_bytes_mut(buffer);
            std::slice::from_raw_parts_mut(
                raw_out_bytes.as_mut_ptr().cast::<MaybeUninit<u8>>(),
                raw_out_bytes.len(),
            )
        };
        let stride = self.encoded_bytes.len() / type_size;
        match type_size {
            4 => join_streams_4_full(&self.encoded_bytes, out_uninit, stride, self.values_decoded),
            8 => join_streams_8(&self.encoded_bytes, out_uninit, stride, self.values_decoded),
            _ => unreachable!(),
        }
        self.values_decoded += num_values;

        Ok(num_values)
    }

    fn values_left(&self) -> usize {
        self.total_num_values - self.values_decoded
    }

    fn encoding(&self) -> Encoding {
        Encoding::BYTE_STREAM_SPLIT
    }

    fn skip(&mut self, num_values: usize) -> Result<usize> {
        let to_skip = usize::min(self.values_left(), num_values);
        self.values_decoded += to_skip;
        Ok(to_skip)
    }
}

pub struct VariableWidthByteStreamSplitDecoder<T: DataType> {
    _phantom: PhantomData<T>,
    encoded_bytes: Bytes,
    total_num_values: usize,
    values_decoded: usize,
    type_width: usize,
}

impl<T: DataType> VariableWidthByteStreamSplitDecoder<T> {
    pub fn new(type_length: i32) -> Self {
        Self {
            _phantom: PhantomData,
            encoded_bytes: Bytes::new(),
            total_num_values: 0,
            values_decoded: 0,
            type_width: type_length as usize,
        }
    }
}

impl<T: DataType> Decoder<T> for VariableWidthByteStreamSplitDecoder<T> {
    fn set_data(&mut self, data: Bytes, num_values: usize) -> Result<()> {
        // Rough check that all data elements are the same length
        if !data.len().is_multiple_of(self.type_width) {
            return Err(general_err!(
                "Input data length is not a multiple of type width {}",
                self.type_width
            ));
        }

        match T::get_physical_type() {
            Type::FIXED_LEN_BYTE_ARRAY => {
                self.total_num_values =
                    check_encoded_value_count(data.len() / self.type_width, num_values)?;
                self.encoded_bytes = data;
                self.values_decoded = 0;
                Ok(())
            }
            _ => Err(general_err!(
                "VariableWidthByteStreamSplitDecoder only supports FixedLenByteArrayType"
            )),
        }
    }

    fn get(&mut self, buffer: &mut [<T as DataType>::T]) -> Result<usize> {
        let total_remaining_values = self.values_left();
        let num_values = buffer.len().min(total_remaining_values);
        let buffer = &mut buffer[..num_values];
        let type_size = self.type_width;

        // Since this is FIXED_LEN_BYTE_ARRAY data, we can't use slice_as_bytes_mut. Instead we'll
        // have to do some data copies.
        let byte_len = num_values * type_size;
        let mut tmp_vec = Vec::with_capacity(byte_len);
        let raw_out_bytes = &mut tmp_vec.spare_capacity_mut()[..byte_len];

        let stride = self.encoded_bytes.len() / type_size;
        join_streams_uninit(
            &self.encoded_bytes,
            raw_out_bytes,
            stride,
            type_size,
            self.values_decoded,
        );
        // SAFETY: `byte_len == num_values * type_size` and `join_streams_uninit`
        // initializes all `byte_len` bytes of `raw_out_bytes`.
        unsafe {
            tmp_vec.set_len(byte_len);
        }
        self.values_decoded += num_values;

        // convert Vec to Bytes (which is a ref counted wrapper)
        let bytes_with_data = Bytes::from(tmp_vec);
        for (i, bi) in buffer.iter_mut().enumerate().take(num_values) {
            // Get a view into the data, without also copying the bytes
            let data = bytes_with_data.slice(i * type_size..(i + 1) * type_size);
            bi.set_from_bytes(data);
        }

        Ok(num_values)
    }

    fn values_left(&self) -> usize {
        self.total_num_values - self.values_decoded
    }

    fn encoding(&self) -> Encoding {
        Encoding::BYTE_STREAM_SPLIT
    }

    fn skip(&mut self, num_values: usize) -> Result<usize> {
        let to_skip = usize::min(self.values_left(), num_values);
        self.values_decoded += to_skip;
        Ok(to_skip)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_type::{
        AsBytes, FixedLenByteArray, FixedLenByteArrayType, Int32Type, Int64Type,
    };

    const TEST_COUNTS: &[usize] = &[
        0, 1, 3, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 129, 255, 256, 257, 513, 1000,
    ];
    const TEST_WIDTHS: &[usize] = &[1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 16, 20, 32, 48];

    fn reference_split(src: &[u8], type_size: usize) -> Vec<u8> {
        let stride = src.len() / type_size;
        let mut dst = vec![0u8; src.len()];
        for i in 0..stride {
            for j in 0..type_size {
                dst[j * stride + i] = src[i * type_size + j];
            }
        }
        dst
    }

    fn pattern_bytes(len: usize, seed: usize) -> Vec<u8> {
        (0..len)
            .map(|i| {
                let mixed =
                    i.wrapping_mul(37) ^ (i >> 8).wrapping_mul(19) ^ (i >> 16).wrapping_mul(11);
                mixed.wrapping_add(seed.wrapping_mul(13)) as u8
            })
            .collect()
    }

    #[test]
    fn test_byte_stream_split_decoder_incremental_and_skip() {
        for &count in TEST_COUNTS {
            let raw32 = pattern_bytes(count * 4, count);
            let vals32: Vec<i32> = raw32
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| i32::from_ne_bytes(*c))
                .collect();
            let encoded32 = Bytes::from(reference_split(&raw32, 4));

            let mut dec32 = ByteStreamSplitDecoder::<Int32Type>::new();
            dec32.set_data(encoded32.clone(), count).unwrap();
            let mut out32 = vec![0i32; count];
            assert_eq!(dec32.get(&mut out32).unwrap(), count);
            assert_eq!(out32, vals32, "full i32 count={count}");

            // Incremental get + skip across non-aligned boundaries
            dec32.set_data(encoded32, count).unwrap();
            let mut pos = 0;
            for step in [1, 7, 16, 33, 257, 500] {
                if pos >= count {
                    break;
                }
                let mut chunk = vec![0i32; step];
                let n = dec32.get(&mut chunk).unwrap();
                assert_eq!(&chunk[..n], &vals32[pos..pos + n]);
                pos += n;
                let skipped = dec32.skip(3).unwrap();
                pos += skipped;
            }
            if pos < count {
                let mut rest = vec![0i32; count - pos];
                let n = dec32.get(&mut rest).unwrap();
                assert_eq!(&rest[..n], &vals32[pos..pos + n]);
            }

            let raw64 = pattern_bytes(count * 8, count + 1);
            let vals64: Vec<i64> = raw64
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| i64::from_ne_bytes(*c))
                .collect();
            let encoded64 = Bytes::from(reference_split(&raw64, 8));

            let mut dec64 = ByteStreamSplitDecoder::<Int64Type>::new();
            dec64.set_data(encoded64.clone(), count).unwrap();
            let mut out64 = vec![0i64; count];
            assert_eq!(dec64.get(&mut out64).unwrap(), count);
            assert_eq!(out64, vals64, "full i64 count={count}");

            dec64.set_data(encoded64, count).unwrap();
            let mut pos64 = 0;
            for step in [3, 15, 65, 255, 513] {
                if pos64 >= count {
                    break;
                }
                let mut chunk = vec![0i64; step];
                let n = dec64.get(&mut chunk).unwrap();
                assert_eq!(&chunk[..n], &vals64[pos64..pos64 + n]);
                pos64 += n;
                pos64 += dec64.skip(5).unwrap();
            }
            if pos64 < count {
                let mut rest = vec![0i64; count - pos64];
                let n = dec64.get(&mut rest).unwrap();
                assert_eq!(&rest[..n], &vals64[pos64..pos64 + n]);
            }
        }
    }

    #[test]
    fn test_variable_width_decoder_all_widths_and_counts() {
        for &width in TEST_WIDTHS {
            let mut dec =
                VariableWidthByteStreamSplitDecoder::<FixedLenByteArrayType>::new(width as i32);
            for &count in TEST_COUNTS {
                let raw = pattern_bytes(count * width, width * 1000 + count);
                let encoded = Bytes::from(reference_split(&raw, width));

                dec.set_data(encoded.clone(), count).unwrap();
                let mut out = vec![FixedLenByteArray::default(); count];
                assert_eq!(dec.get(&mut out).unwrap(), count);
                let flat: Vec<u8> = out
                    .iter()
                    .flat_map(|v| v.as_bytes().iter().copied())
                    .collect();
                assert_eq!(flat, raw, "full width={width}, count={count}");

                // Partial read with skip + non-zero offset
                dec.set_data(encoded.clone(), count).unwrap();
                let skip_n = dec.skip(count / 3).unwrap();
                assert_eq!(skip_n, count / 3);
                let rem = count - skip_n;
                let mut partial = vec![FixedLenByteArray::default(); rem];
                assert_eq!(dec.get(&mut partial).unwrap(), rem);
                let flat_partial: Vec<u8> = partial
                    .iter()
                    .flat_map(|v| v.as_bytes().iter().copied())
                    .collect();
                assert_eq!(
                    flat_partial.as_slice(),
                    &raw[skip_n * width..],
                    "partial width={width}, count={count}"
                );

                // Multi-step get -> skip -> get to verify cursor advancement across chunks
                if count >= 261 {
                    dec.set_data(encoded, count).unwrap();
                    let mut first = vec![FixedLenByteArray::default(); 1];
                    assert_eq!(dec.get(&mut first).unwrap(), 1);
                    assert_eq!(first[0].as_bytes(), &raw[..width]);
                    assert_eq!(dec.skip(3).unwrap(), 3);
                    let mut mid = vec![FixedLenByteArray::default(); 257];
                    assert_eq!(dec.get(&mut mid).unwrap(), 257);
                    let flat_mid: Vec<u8> = mid
                        .iter()
                        .flat_map(|v| v.as_bytes().iter().copied())
                        .collect();
                    assert_eq!(
                        flat_mid.as_slice(),
                        &raw[4 * width..261 * width],
                        "multi-step width={width}, count={count}"
                    );
                }
            }
        }
    }
}
