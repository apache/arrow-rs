// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::basic::{Encoding, Type};
use crate::data_type::{AsBytes, DataType, SliceAsBytes};

use crate::errors::{ParquetError, Result};

use super::Encoder;

use bytes::Bytes;
use std::marker::PhantomData;
use std::mem::MaybeUninit;

pub struct ByteStreamSplitEncoder<T> {
    buffer: Vec<u8>,
    _p: PhantomData<T>,
}

impl<T: DataType> Default for ByteStreamSplitEncoder<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: DataType> ByteStreamSplitEncoder<T> {
    pub fn new() -> Self {
        Self {
            buffer: Vec::new(),
            _p: PhantomData,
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

// Here we assume src contains the full data (which it must, since we
// can only know where to split the streams once all data is collected).
// Split `src` into `TYPE_SIZE` disjoint byte streams, initializing every byte of `dst`.
fn split_streams_const<const TYPE_SIZE: usize>(src: &[u8], dst: &mut [MaybeUninit<u8>]) {
    let stride = src.len() / TYPE_SIZE;
    assert_eq!(dst.len(), stride * TYPE_SIZE);
    let (src_values, src_tail) = src.as_chunks::<TYPE_SIZE>();
    debug_assert!(src_tail.is_empty());

    let mut dst_chunks = dst.chunks_exact_mut(stride);
    let mut dst_streams: [&mut [MaybeUninit<u8>]; TYPE_SIZE] =
        std::array::from_fn(|_| dst_chunks.next().unwrap());

    for (i, value) in src_values.iter().enumerate() {
        for (stream, &b) in dst_streams.iter_mut().zip(value) {
            stream[i].write(b);
        }
    }
}

fn split_streams_2(src: &[[u8; 2]], s0: &mut [MaybeUninit<u8>], s1: &mut [MaybeUninit<u8>]) {
    let n = src.len();
    assert!(s0.len() >= n && s1.len() >= n);
    for (v, (b0, b1)) in src.iter().zip(s0[..n].iter_mut().zip(&mut s1[..n])) {
        b0.write(v[0]);
        b1.write(v[1]);
    }
}

fn split_streams_4(
    src: &[[u8; 4]],
    s0: &mut [MaybeUninit<u8>],
    s1: &mut [MaybeUninit<u8>],
    s2: &mut [MaybeUninit<u8>],
    s3: &mut [MaybeUninit<u8>],
) {
    let n = src.len();
    assert!(s0.len() >= n && s1.len() >= n && s2.len() >= n && s3.len() >= n);
    for (v, (((b0, b1), b2), b3)) in src.iter().zip(
        s0[..n]
            .iter_mut()
            .zip(&mut s1[..n])
            .zip(&mut s2[..n])
            .zip(&mut s3[..n]),
    ) {
        b0.write(v[0]);
        b1.write(v[1]);
        b2.write(v[2]);
        b3.write(v[3]);
    }
}

fn split_streams_4_u32(
    src: &[u32],
    s0: &mut [MaybeUninit<u8>],
    s1: &mut [MaybeUninit<u8>],
    s2: &mut [MaybeUninit<u8>],
    s3: &mut [MaybeUninit<u8>],
) {
    let n = src.len();
    assert!(s0.len() >= n && s1.len() >= n && s2.len() >= n && s3.len() >= n);
    for (&v, (((b0, b1), b2), b3)) in src.iter().zip(
        s0[..n]
            .iter_mut()
            .zip(&mut s1[..n])
            .zip(&mut s2[..n])
            .zip(&mut s3[..n]),
    ) {
        let b = v.to_ne_bytes();
        b0.write(b[0]);
        b1.write(b[1]);
        b2.write(b[2]);
        b3.write(b[3]);
    }
}

fn split_streams_2_full(src: &[u8], dst: &mut [MaybeUninit<u8>]) {
    let stride = src.len() / 2;
    assert_eq!(dst.len(), stride * 2);
    let (src_values, src_tail) = src.as_chunks::<2>();
    debug_assert!(src_tail.is_empty());
    let (s0, s1) = dst.split_at_mut(stride);
    split_streams_2(src_values, s0, s1);
}

fn split_streams_4_full(src: &[u8], dst: &mut [MaybeUninit<u8>]) {
    let stride = src.len() / 4;
    if stride == 0 {
        return;
    }
    assert_eq!(dst.len(), stride * 4);
    let (src_values, src_tail) = src.as_chunks::<4>();
    debug_assert!(src_tail.is_empty());
    let (s0, rest) = dst.split_at_mut(stride);
    let (s1, rest) = rest.split_at_mut(stride);
    let (s2, s3) = rest.split_at_mut(stride);
    split_streams_4(src_values, s0, s1, s2, s3);
}

// Two-stage cache-resident split for 8-byte values:
// 1. Deinterleave each L1-resident chunk of [u8; 8] into two [u32; CHUNK] buffers (compiles to ld2.4s).
// 2. Split each [u32; CHUNK] buffer into 4 byte streams (compiles to uzp1/uzp2 + contiguous 16B stores,
//    touching only 4 active output streams at a time to avoid L1D cache-set thrashing).
fn split_streams_8(src: &[u8], dst: &mut [MaybeUninit<u8>]) {
    const CHUNK: usize = 256;
    let stride = src.len() / 8;
    if stride == 0 {
        return;
    }
    assert_eq!(dst.len(), stride * 8);
    let (src_values, src_tail) = src.as_chunks::<8>();
    debug_assert!(src_tail.is_empty());

    let (s0, rest) = dst.split_at_mut(stride);
    let (s1, rest) = rest.split_at_mut(stride);
    let (s2, rest) = rest.split_at_mut(stride);
    let (s3, rest) = rest.split_at_mut(stride);
    let (s4, rest) = rest.split_at_mut(stride);
    let (s5, rest) = rest.split_at_mut(stride);
    let (s6, s7) = rest.split_at_mut(stride);

    let mut lo = [0u32; CHUNK];
    let mut hi = [0u32; CHUNK];

    let mut offset = 0;
    for chunk in src_values.chunks(CHUNK) {
        let len = chunk.len();
        let lo_slc = &mut lo[..len];
        let hi_slc = &mut hi[..len];
        for (v, (l, h)) in chunk.iter().zip(lo_slc.iter_mut().zip(hi_slc.iter_mut())) {
            *l = u32::from_ne_bytes([v[0], v[1], v[2], v[3]]);
            *h = u32::from_ne_bytes([v[4], v[5], v[6], v[7]]);
        }
        let end = offset + len;
        split_streams_4_u32(
            lo_slc,
            &mut s0[offset..end],
            &mut s1[offset..end],
            &mut s2[offset..end],
            &mut s3[offset..end],
        );
        split_streams_4_u32(
            hi_slc,
            &mut s4[offset..end],
            &mut s5[offset..end],
            &mut s6[offset..end],
            &mut s7[offset..end],
        );
        offset = end;
    }
}

fn split_streams_16_lanes(
    q0: &[u32],
    q1: &[u32],
    q2: &[u32],
    q3: &[u32],
    streams: &mut [&mut [MaybeUninit<u8>]],
    offset: usize,
) {
    let end = offset + q0.len();
    let [
        s0,
        s1,
        s2,
        s3,
        s4,
        s5,
        s6,
        s7,
        s8,
        s9,
        s10,
        s11,
        s12,
        s13,
        s14,
        s15,
    ]: &mut [&mut [MaybeUninit<u8>]; 16] = streams.try_into().unwrap();
    split_streams_4_u32(
        q0,
        &mut s0[offset..end],
        &mut s1[offset..end],
        &mut s2[offset..end],
        &mut s3[offset..end],
    );
    split_streams_4_u32(
        q1,
        &mut s4[offset..end],
        &mut s5[offset..end],
        &mut s6[offset..end],
        &mut s7[offset..end],
    );
    split_streams_4_u32(
        q2,
        &mut s8[offset..end],
        &mut s9[offset..end],
        &mut s10[offset..end],
        &mut s11[offset..end],
    );
    split_streams_4_u32(
        q3,
        &mut s12[offset..end],
        &mut s13[offset..end],
        &mut s14[offset..end],
        &mut s15[offset..end],
    );
}

fn split_streams_16(src: &[u8], dst: &mut [MaybeUninit<u8>]) {
    const CHUNK: usize = 256;
    let stride = src.len() / 16;
    assert_eq!(dst.len(), stride * 16);
    let (src_values, src_tail) = src.as_chunks::<16>();
    debug_assert!(src_tail.is_empty());

    let mut dst_chunks = dst.chunks_exact_mut(stride);
    let mut streams: [&mut [MaybeUninit<u8>]; 16] =
        std::array::from_fn(|_| dst_chunks.next().unwrap());

    let mut q0 = [0u32; CHUNK];
    let mut q1 = [0u32; CHUNK];
    let mut q2 = [0u32; CHUNK];
    let mut q3 = [0u32; CHUNK];

    let mut offset = 0;
    for chunk in src_values.chunks(CHUNK) {
        let len = chunk.len();
        let q0_slc = &mut q0[..len];
        let q1_slc = &mut q1[..len];
        let q2_slc = &mut q2[..len];
        let q3_slc = &mut q3[..len];
        for (v, (((a, b), c), d)) in chunk.iter().zip(
            q0_slc
                .iter_mut()
                .zip(q1_slc.iter_mut())
                .zip(q2_slc.iter_mut())
                .zip(q3_slc.iter_mut()),
        ) {
            *a = u32::from_ne_bytes([v[0], v[1], v[2], v[3]]);
            *b = u32::from_ne_bytes([v[4], v[5], v[6], v[7]]);
            *c = u32::from_ne_bytes([v[8], v[9], v[10], v[11]]);
            *d = u32::from_ne_bytes([v[12], v[13], v[14], v[15]]);
        }
        split_streams_16_lanes(q0_slc, q1_slc, q2_slc, q3_slc, &mut streams, offset);
        offset += len;
    }
}

fn split_streams_32(src: &[u8], dst: &mut [MaybeUninit<u8>]) {
    const CHUNK: usize = 256;
    let stride = src.len() / 32;
    assert_eq!(dst.len(), stride * 32);
    let (src_values, src_tail) = src.as_chunks::<32>();
    debug_assert!(src_tail.is_empty());

    let mut dst_chunks = dst.chunks_exact_mut(stride);
    let mut streams: [&mut [MaybeUninit<u8>]; 32] =
        std::array::from_fn(|_| dst_chunks.next().unwrap());

    let mut q0 = [0u32; CHUNK];
    let mut q1 = [0u32; CHUNK];
    let mut q2 = [0u32; CHUNK];
    let mut q3 = [0u32; CHUNK];

    let mut offset = 0;
    for chunk in src_values.chunks(CHUNK) {
        let len = chunk.len();
        let q0_slc = &mut q0[..len];
        let q1_slc = &mut q1[..len];
        let q2_slc = &mut q2[..len];
        let q3_slc = &mut q3[..len];
        for (v, (((a, b), c), d)) in chunk.iter().zip(
            q0_slc
                .iter_mut()
                .zip(q1_slc.iter_mut())
                .zip(q2_slc.iter_mut())
                .zip(q3_slc.iter_mut()),
        ) {
            *a = u32::from_ne_bytes([v[0], v[1], v[2], v[3]]);
            *b = u32::from_ne_bytes([v[4], v[5], v[6], v[7]]);
            *c = u32::from_ne_bytes([v[8], v[9], v[10], v[11]]);
            *d = u32::from_ne_bytes([v[12], v[13], v[14], v[15]]);
        }
        split_streams_16_lanes(q0_slc, q1_slc, q2_slc, q3_slc, &mut streams[..16], offset);

        for (v, (((a, b), c), d)) in chunk.iter().zip(
            q0_slc
                .iter_mut()
                .zip(q1_slc.iter_mut())
                .zip(q2_slc.iter_mut())
                .zip(q3_slc.iter_mut()),
        ) {
            *a = u32::from_ne_bytes([v[16], v[17], v[18], v[19]]);
            *b = u32::from_ne_bytes([v[20], v[21], v[22], v[23]]);
            *c = u32::from_ne_bytes([v[24], v[25], v[26], v[27]]);
            *d = u32::from_ne_bytes([v[28], v[29], v[30], v[31]]);
        }
        split_streams_16_lanes(q0_slc, q1_slc, q2_slc, q3_slc, &mut streams[16..], offset);
        offset += len;
    }
}

// Like above, but type_size is not known at compile time.
fn split_streams_variable(src: &[u8], dst: &mut [MaybeUninit<u8>], type_size: usize) {
    const VALUE_BLOCK: usize = 16;
    const BYTE_BLOCK: usize = 8;

    let stride = src.len() / type_size;
    assert_eq!(dst.len(), stride * type_size);

    let mut val_offset = 0;
    while val_offset + VALUE_BLOCK <= stride {
        let src_block = &src[val_offset * type_size..(val_offset + VALUE_BLOCK) * type_size];
        let mut j = 0;
        while j + BYTE_BLOCK <= type_size {
            let mut tile = [[0u8; VALUE_BLOCK]; BYTE_BLOCK];
            for i in 0..VALUE_BLOCK {
                let row = &src_block[i * type_size + j..i * type_size + j + BYTE_BLOCK];
                for (lane, &b) in tile.iter_mut().zip(row) {
                    lane[i] = b;
                }
            }
            for (jj, lane) in tile.iter().enumerate() {
                let dst_start = (j + jj) * stride + val_offset;
                write_bytes(&mut dst[dst_start..dst_start + VALUE_BLOCK], lane);
            }
            j += BYTE_BLOCK;
        }
        while j < type_size {
            let mut lane = [0u8; VALUE_BLOCK];
            for (i, out) in lane.iter_mut().enumerate() {
                *out = src_block[i * type_size + j];
            }
            let dst_start = j * stride + val_offset;
            write_bytes(&mut dst[dst_start..dst_start + VALUE_BLOCK], &lane);
            j += 1;
        }
        val_offset += VALUE_BLOCK;
    }

    for i in val_offset..stride {
        let row = &src[i * type_size..(i + 1) * type_size];
        for (j, &b) in row.iter().enumerate() {
            dst[j * stride + i].write(b);
        }
    }
}

impl<T: DataType> Encoder<T> for ByteStreamSplitEncoder<T> {
    fn put(&mut self, values: &[T::T]) -> Result<()> {
        self.buffer
            .extend_from_slice(<T as DataType>::T::slice_as_bytes(values));

        ensure_phys_ty!(
            Type::FLOAT | Type::DOUBLE | Type::INT32 | Type::INT64,
            "ByteStreamSplitEncoder does not support Int96, Boolean, or ByteArray types"
        );

        Ok(())
    }

    fn encoding(&self) -> Encoding {
        Encoding::BYTE_STREAM_SPLIT
    }

    fn estimated_data_encoded_size(&self) -> usize {
        self.buffer.len()
    }

    fn flush_buffer(&mut self) -> Result<Bytes> {
        let type_size = T::get_type_size();
        if !matches!(type_size, 4 | 8) {
            return Err(general_err!(
                "byte stream split unsupported for data types of size {} bytes",
                type_size
            ));
        }

        let len = self.buffer.len();
        assert!(len.is_multiple_of(type_size));
        let mut encoded = Vec::with_capacity(len);
        let dst = &mut encoded.spare_capacity_mut()[..len];
        match type_size {
            4 => split_streams_4_full(&self.buffer, dst),
            8 => split_streams_8(&self.buffer, dst),
            _ => unreachable!(),
        }
        // SAFETY: `len` is a multiple of `type_size` (asserted above), and
        // `split_streams_{4_full,8}` initializes all `len` bytes of `dst`.
        unsafe {
            encoded.set_len(len);
        }

        self.buffer.clear();
        Ok(encoded.into())
    }

    /// return the estimated memory size of this encoder.
    fn estimated_memory_size(&self) -> usize {
        self.buffer.capacity() * std::mem::size_of::<u8>()
    }
}

pub struct VariableWidthByteStreamSplitEncoder<T> {
    buffer: Vec<u8>,
    type_width: usize,
    _p: PhantomData<T>,
}

impl<T: DataType> VariableWidthByteStreamSplitEncoder<T> {
    pub fn new(type_length: i32) -> Self {
        Self {
            buffer: Vec::new(),
            type_width: type_length as usize,
            _p: PhantomData,
        }
    }
}

fn put_fixed<T: DataType, const TYPE_SIZE: usize>(dst: &mut [MaybeUninit<u8>], values: &[T::T]) {
    let (dst_chunks, dst_tail) = dst.as_chunks_mut::<TYPE_SIZE>();
    assert!(dst_tail.is_empty() && dst_chunks.len() == values.len());
    for (out, x) in dst_chunks.iter_mut().zip(values) {
        let bytes = x.as_bytes();
        let chunk: &[u8; TYPE_SIZE] = bytes.try_into().unwrap_or_else(|_| {
            panic!(
                "Mismatched FixedLenByteArray sizes: {} != {}",
                bytes.len(),
                TYPE_SIZE
            )
        });
        *out = chunk.map(MaybeUninit::new);
    }
}

fn put_variable<T: DataType>(dst: &mut [MaybeUninit<u8>], values: &[T::T], type_width: usize) {
    assert_eq!(dst.len(), values.len() * type_width);
    let mut offset = 0;
    for x in values {
        let bytes = x.as_bytes();
        if bytes.len() != type_width {
            panic!(
                "Mismatched FixedLenByteArray sizes: {} != {}",
                bytes.len(),
                type_width
            );
        }
        write_bytes(&mut dst[offset..offset + type_width], bytes);
        offset += type_width;
    }
}

impl<T: DataType> Encoder<T> for VariableWidthByteStreamSplitEncoder<T> {
    fn put(&mut self, values: &[T::T]) -> Result<()> {
        ensure_phys_ty!(
            Type::FIXED_LEN_BYTE_ARRAY,
            "VariableWidthByteStreamSplitEncoder only supports FixedLenByteArray types"
        );

        // FixedLenByteArray is implemented as ByteArray, so there may be gaps making
        // slice_as_bytes untenable
        let old_len = self.buffer.len();
        let data_len = values
            .len()
            .checked_mul(self.type_width)
            .expect("buffer size overflow");
        self.buffer.reserve(data_len);
        let out_buf = &mut self.buffer.spare_capacity_mut()[..data_len];

        // Copy `values` into the buffer using fixed-size chunks for common widths.
        match self.type_width {
            1 => put_fixed::<T, 1>(out_buf, values),
            2 => put_fixed::<T, 2>(out_buf, values),
            3 => put_fixed::<T, 3>(out_buf, values),
            4 => put_fixed::<T, 4>(out_buf, values),
            5 => put_fixed::<T, 5>(out_buf, values),
            6 => put_fixed::<T, 6>(out_buf, values),
            7 => put_fixed::<T, 7>(out_buf, values),
            8 => put_fixed::<T, 8>(out_buf, values),
            16 => put_fixed::<T, 16>(out_buf, values),
            32 => put_fixed::<T, 32>(out_buf, values),
            _ => put_variable::<T>(out_buf, values, self.type_width),
        }

        // SAFETY: `put_fixed`/`put_variable` initializes all `data_len` bytes of `out_buf`
        // (or panics before reaching this line, leaving `self.buffer.len()` unchanged).
        unsafe {
            self.buffer.set_len(old_len + data_len);
        }

        Ok(())
    }

    fn encoding(&self) -> Encoding {
        Encoding::BYTE_STREAM_SPLIT
    }

    fn estimated_data_encoded_size(&self) -> usize {
        self.buffer.len()
    }

    fn flush_buffer(&mut self) -> Result<Bytes> {
        let type_size = match T::get_physical_type() {
            Type::FIXED_LEN_BYTE_ARRAY => self.type_width,
            _ => T::get_type_size(),
        };
        assert!(
            type_size > 0,
            "BYTE_STREAM_SPLIT requires a positive type width"
        );
        if type_size == 1 {
            let encoded = Bytes::copy_from_slice(&self.buffer);
            self.buffer.clear();
            return Ok(encoded);
        }

        let len = self.buffer.len();
        if len == 0 {
            return Ok(Bytes::new());
        }
        assert!(len.is_multiple_of(type_size));
        let mut encoded = Vec::with_capacity(len);
        let dst = &mut encoded.spare_capacity_mut()[..len];
        match type_size {
            2 => split_streams_2_full(&self.buffer, dst),
            3 => split_streams_const::<3>(&self.buffer, dst),
            4 => split_streams_4_full(&self.buffer, dst),
            5 => split_streams_const::<5>(&self.buffer, dst),
            6 => split_streams_const::<6>(&self.buffer, dst),
            7 => split_streams_const::<7>(&self.buffer, dst),
            8 => split_streams_8(&self.buffer, dst),
            16 => split_streams_16(&self.buffer, dst),
            32 => split_streams_32(&self.buffer, dst),
            _ => split_streams_variable(&self.buffer, dst, type_size),
        }
        // SAFETY: `len` is a multiple of `type_size` (asserted above) and every `split_streams_*`
        // function initializes all `len` bytes of `dst`.
        unsafe {
            encoded.set_len(len);
        }

        self.buffer.clear();
        Ok(encoded.into())
    }

    /// return the estimated memory size of this encoder.
    fn estimated_memory_size(&self) -> usize {
        self.buffer.capacity() * std::mem::size_of::<u8>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_type::{FixedLenByteArray, FixedLenByteArrayType, Int32Type, Int64Type};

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
                    i.wrapping_mul(31) ^ (i >> 8).wrapping_mul(17) ^ (i >> 16).wrapping_mul(7);
                mixed.wrapping_add(seed.wrapping_mul(13)) as u8
            })
            .collect()
    }

    #[test]
    fn test_byte_stream_split_encoder_matches_reference() {
        let mut enc32 = ByteStreamSplitEncoder::<Int32Type>::new();
        let mut enc64 = ByteStreamSplitEncoder::<Int64Type>::new();

        for &count in TEST_COUNTS {
            let raw32 = pattern_bytes(count * 4, count);
            let vals32: Vec<i32> = raw32
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| i32::from_ne_bytes(*c))
                .collect();
            // Exercise multi-put splitting as well as single-put
            let mid = vals32.len() / 2;
            enc32.put(&vals32[..mid]).unwrap();
            enc32.put(&vals32[mid..]).unwrap();
            let encoded32 = enc32.flush_buffer().unwrap();
            assert_eq!(
                encoded32.as_ref(),
                reference_split(&raw32, 4).as_slice(),
                "i32 count={count}"
            );

            let raw64 = pattern_bytes(count * 8, count + 1);
            let vals64: Vec<i64> = raw64
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| i64::from_ne_bytes(*c))
                .collect();
            let mid64 = vals64.len() / 2;
            enc64.put(&vals64[..mid64]).unwrap();
            enc64.put(&vals64[mid64..]).unwrap();
            let encoded64 = enc64.flush_buffer().unwrap();
            assert_eq!(
                encoded64.as_ref(),
                reference_split(&raw64, 8).as_slice(),
                "i64 count={count}"
            );
        }
    }

    #[test]
    fn test_variable_width_encoder_matches_reference() {
        for &width in TEST_WIDTHS {
            let mut enc =
                VariableWidthByteStreamSplitEncoder::<FixedLenByteArrayType>::new(width as i32);
            for &count in TEST_COUNTS {
                let raw = pattern_bytes(count * width, width * 1000 + count);
                let values: Vec<FixedLenByteArray> = raw
                    .chunks_exact(width)
                    .map(|c| FixedLenByteArray::from(c.to_vec()))
                    .collect();
                let mid = values.len() / 3;
                enc.put(&values[..mid]).unwrap();
                enc.put(&values[mid..]).unwrap();
                let encoded = enc.flush_buffer().unwrap();
                assert_eq!(
                    encoded.as_ref(),
                    reference_split(&raw, width).as_slice(),
                    "width={width}, count={count}"
                );
            }
        }
    }

    #[test]
    fn test_variable_width_encoder_mismatch_preserves_buffer() {
        for width in [16usize, 12usize] {
            let mut enc =
                VariableWidthByteStreamSplitEncoder::<FixedLenByteArrayType>::new(width as i32);
            let initial = vec![
                FixedLenByteArray::from(vec![0x11; width]),
                FixedLenByteArray::from(vec![0x22; width]),
            ];
            enc.put(&initial).unwrap();

            let bad_batch = vec![
                FixedLenByteArray::from(vec![0x33; width]),
                FixedLenByteArray::from(vec![0x44; width - 1]),
            ];
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = enc.put(&bad_batch);
            }));
            assert!(result.is_err());

            // The failed put must not have corrupted or extended `self.buffer`.
            assert_eq!(enc.estimated_data_encoded_size(), 2 * width);
            let raw_expected: Vec<u8> = initial
                .iter()
                .flat_map(|v| v.as_bytes().iter().copied())
                .collect();
            let encoded = enc.flush_buffer().unwrap();
            assert_eq!(
                encoded.as_ref(),
                reference_split(&raw_expected, width).as_slice()
            );
        }
    }
}
