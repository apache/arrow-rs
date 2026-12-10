// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! The FastLanes bit-packing container (Afroozeh and Boncz, VLDB 2023) for one block of 1024
//! 32-bit values. The block is 32 rows of 32 lanes, and position `row * 32 + lane` holds the value
//! of that row and lane. A block packed at `w` bits takes `w` words per lane. The value in row `r`
//! of lane `l` starts at bit `r * w` of that lane's bit stream, whose words are
//! `packed[j * 32 + l]` for `j` in `0..w`, read least significant bit first. A value that runs
//! past the end of a word continues in the low bits of the next. The shifts depend on the row and
//! not on the lane, so every lane does the same work. The payload is `128 * w` bytes, the size of
//! sequential bit-packing, and its words are little-endian. The container packs the values in the
//! order it is given, and unpacks them to the same order.

#![cfg_attr(
    not(test),
    expect(dead_code, reason = "the PFOR codec does not use the container yet")
)]

use crate::encodings::pfor::low_mask;

pub(crate) const BLOCK_SIZE: usize = 1024;

pub(crate) const LANES: usize = 32;

/// Rows of the container. Every row holds one value of each lane.
const ROWS: usize = 32;

/// Pack 1024 values, each below `2^BIT_WIDTH`, into the `BIT_WIDTH` words of every lane.
#[inline(always)]
fn pack<const BIT_WIDTH: u32>(input: &[u32; BLOCK_SIZE], out: &mut [u32]) {
    let mask = low_mask(BIT_WIDTH as u8) as u32;
    let out = &mut out[..BIT_WIDTH as usize * LANES];
    out.fill(0);
    for row in 0..ROWS as u32 {
        let start = row * BIT_WIDTH;
        let word = (start / 32) as usize;
        let shift = start % 32;
        let end_word = ((start + BIT_WIDTH - 1) / 32) as usize;
        let src = &input[row as usize * LANES..][..LANES];
        if word == end_word {
            let dst = &mut out[word * LANES..][..LANES];
            for (d, &v) in dst.iter_mut().zip(src) {
                *d |= (v & mask) << shift;
            }
        } else {
            // A value that straddles two words starts partway into the first, so `shift` is never
            // zero here and the shift below is never by the full word.
            let low_bits = 32 - shift;
            for (lane, &v) in src.iter().enumerate() {
                let v = v & mask;
                out[word * LANES + lane] |= v << shift;
                out[end_word * LANES + lane] |= v >> low_bits;
            }
        }
    }
}

/// Unpack the `BIT_WIDTH` words of every lane into 1024 values, adding `frame` to each.
///
/// The words are read little-endian straight out of `packed`, which the page gives no alignment.
#[inline(always)]
fn unpack<const BIT_WIDTH: u32>(packed: &[u8], grid: &mut [u32; BLOCK_SIZE], frame: u32) {
    const ROW_BYTES: usize = LANES * 4;
    let mask = low_mask(BIT_WIDTH as u8) as u32;
    let packed = &packed[..BIT_WIDTH as usize * ROW_BYTES];
    for row in 0..ROWS as u32 {
        let start = row * BIT_WIDTH;
        let first = (start / 32) as usize;
        let shift = start % 32;
        let last = ((start + BIT_WIDTH - 1) / 32) as usize;
        let dst = &mut grid[row as usize * LANES..][..LANES];
        let lo = packed[first * ROW_BYTES..][..ROW_BYTES].as_chunks::<4>().0;
        if first == last {
            for (d, s) in dst.iter_mut().zip(lo) {
                *d = ((u32::from_le_bytes(*s) >> shift) & mask).wrapping_add(frame);
            }
        } else {
            let hi = packed[last * ROW_BYTES..][..ROW_BYTES].as_chunks::<4>().0;
            let low_bits = 32 - shift;
            for ((d, s), h) in dst.iter_mut().zip(lo).zip(hi) {
                let v = (u32::from_le_bytes(*s) >> shift) | (u32::from_le_bytes(*h) << low_bits);
                *d = (v & mask).wrapping_add(frame);
            }
        }
    }
}

/// Call `$f::<bit_width>` for a runtime `bit_width`, so that every shift and mask is a constant.
macro_rules! dispatch {
    ($bit_width:expr, $f:ident, $args:tt, [$($n:literal)*]) => {
        match $bit_width {
            $($n => $f::<$n> $args,)*
            _ => unreachable!("bit width {} outside the container", $bit_width),
        }
    };
}

/// Pack 1024 values of `bit_width` bits, `1 <= bit_width <= 32`, appending the `128 * bit_width`
/// payload bytes to `out`.
pub(crate) fn pack_block(bit_width: u8, input: &[u32; BLOCK_SIZE], out: &mut Vec<u8>) {
    let mut words = [0u32; BLOCK_SIZE];
    dispatch!(bit_width, pack, (input, &mut words),
        [1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32]);
    for word in &words[..bit_width as usize * LANES] {
        out.extend_from_slice(&word.to_le_bytes());
    }
}

/// Unpack 1024 values of `bit_width` bits, `1 <= bit_width <= 32`, from `packed`, which holds at
/// least `128 * bit_width` bytes, adding `frame` to each.
pub(crate) fn unpack_block(bit_width: u8, packed: &[u8], grid: &mut [u32; BLOCK_SIZE], frame: u32) {
    dispatch!(bit_width, unpack, (packed, grid, frame),
        [1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32]);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encodings::pfor::test_util::Rng;

    /// A block of random values below `2^bit_width`.
    fn random_block(rng: &mut Rng, bit_width: u8) -> [u32; BLOCK_SIZE] {
        std::array::from_fn(|_| (rng.next() & low_mask(bit_width)) as u32)
    }

    /// Every bit of every value against the container's definition: bit `b` of the value in row
    /// `r` of lane `l` is bit `r * w + b` of that lane's stream, and stream bit `n` is bit `n % 32`
    /// of word `packed[(n / 32) * 32 + l]`.
    #[test]
    fn test_pack_matches_the_layout_definition() {
        let mut rng = Rng(0x1234_5678);
        for bit_width in 1..=32u8 {
            let input = random_block(&mut rng, bit_width);
            let mut packed = Vec::new();
            pack_block(bit_width, &input, &mut packed);
            assert_eq!(packed.len(), 128 * bit_width as usize);
            let word = |j: usize, lane: usize| -> u32 {
                let at = (j * LANES + lane) * 4;
                u32::from_le_bytes(packed[at..at + 4].try_into().unwrap())
            };
            let w = bit_width as usize;
            for lane in 0..LANES {
                for row in 0..ROWS {
                    for bit in 0..w {
                        let n = row * w + bit;
                        let stored = (word(n / 32, lane) >> (n % 32)) & 1;
                        let wanted = (input[row * LANES + lane] >> bit) & 1;
                        assert_eq!(stored, wanted, "width {bit_width}");
                    }
                }
            }
        }
    }

    #[test]
    fn test_unpack_inverts_pack_and_adds_the_frame() {
        let mut rng = Rng(0x9E37_79B9);
        for bit_width in 1..=32u8 {
            let input = random_block(&mut rng, bit_width);
            let mut packed = Vec::new();
            pack_block(bit_width, &input, &mut packed);
            let mut grid = [0u32; BLOCK_SIZE];
            unpack_block(bit_width, &packed, &mut grid, 7);
            assert_eq!(grid, input.map(|v| v.wrapping_add(7)), "width {bit_width}");
        }
    }
}
