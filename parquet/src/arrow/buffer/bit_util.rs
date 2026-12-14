// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow_buffer::bit_chunk_iterator::UnalignedBitChunk;
use arrow_buffer::{BooleanBuffer, MutableBuffer, bit_util};
use std::ops::Range;

/// Counts the number of set bits in the provided range
pub fn count_set_bits(bytes: &[u8], range: Range<usize>) -> usize {
    let unaligned = UnalignedBitChunk::new(bytes, range.start, range.end - range.start);
    unaligned.count_ones()
}

/// Iterates through the set bit positions in `bytes` in reverse order
pub fn iter_set_bits_rev(bytes: &[u8]) -> impl Iterator<Item = usize> + '_ {
    let bit_length = bytes.len() * 8;
    let unaligned = UnalignedBitChunk::new(bytes, 0, bit_length);
    let mut chunk_end_idx = bit_length + unaligned.lead_padding() + unaligned.trailing_padding();

    let iter = unaligned
        .prefix()
        .into_iter()
        .chain(unaligned.chunks().iter().copied())
        .chain(unaligned.suffix());

    iter.rev().flat_map(move |chunk| {
        let chunk_idx = chunk_end_idx - 64;
        chunk_end_idx = chunk_idx;
        let mut rev_chunk = chunk.reverse_bits();
        std::iter::from_fn(move || {
            if rev_chunk != 0 {
                let bit_pos = rev_chunk.trailing_zeros();
                rev_chunk &= rev_chunk - 1;
                return Some(chunk_idx + (63 - bit_pos as usize));
            }
            None
        })
    })
}

/// Scatters the next `mask_word.count_ones()` bits of `other` into each mask word.
/// Requires `other.len() == mask.count_set_bits()`.
#[inline(never)]
pub fn and_then_dense_masks(mask: &BooleanBuffer, other: &BooleanBuffer) -> BooleanBuffer {
    debug_assert_eq!(other.len(), mask.count_set_bits());

    let other_bits = BitReader::new(other);
    let mut output = MutableBuffer::from_len_zeroed(mask.len().div_ceil(64) * 8);
    let mut words = output
        .typed_data_mut::<u64>()
        .iter_mut()
        .zip(mask.bit_chunks().iter_padded());
    let mut position = 0;

    // A word's read depends only on `position`, not on the previous word's result, so
    // consecutive words overlap. Bits of `source` past the taken ones are ignored by `deposit`.
    // Reads that would run past the backing bytes go to the loop below.
    while let Some(source) = other_bits.read(position) {
        let Some((slot, mask_word)) = words.next() else {
            break;
        };
        let (word, count) = deposit(source, mask_word);
        *slot = word;
        position += count;
    }
    for (slot, mask_word) in words {
        let (word, count) = deposit(other_bits.read_padded(position), mask_word);
        *slot = word;
        position += count;
    }

    debug_assert_eq!(position, other.len());
    output.truncate(mask.len().div_ceil(8));
    BooleanBuffer::new(output.into(), 0, mask.len())
}

/// `expand` and the number of bits it takes from `source`.
#[inline]
fn deposit(source: u64, mask_word: u64) -> (u64, usize) {
    // Without `popcnt` (the default x86-64 target) `count_ones` is a SWAR sequence. Filters on
    // row groups and pages leave long runs of full words, for which this skips it and the call
    // into `expand`. With `pdep` the branch costs more than it saves.
    #[cfg(not(all(target_arch = "x86_64", target_feature = "bmi2")))]
    if mask_word == u64::MAX {
        return (source, 64);
    }
    (
        bit_util::expand(source, mask_word),
        mask_word.count_ones() as usize,
    )
}

/// Reads 64 bits of a [`BooleanBuffer`] from any bit position.
struct BitReader<'a> {
    bytes: &'a [u8],
    offset: usize,
    /// The last 16 backing bytes followed by zeros, for the reads that run past the end. These
    /// can be many: once a mask runs out of set bits, every remaining word reads at the end.
    tail: [u8; 32],
    tail_start: usize,
}

impl<'a> BitReader<'a> {
    fn new(buffer: &'a BooleanBuffer) -> Self {
        let bytes = buffer.values();
        let tail_start = bytes.len().saturating_sub(16);
        let mut tail = [0; 32];
        tail[..bytes.len() - tail_start].copy_from_slice(&bytes[tail_start..]);
        Self {
            bytes,
            offset: buffer.offset(),
            tail,
            tail_start,
        }
    }

    /// The 64 bits from `position` on, or `None` if the 16 bytes holding them run past the
    /// backing bytes. Bits past the buffer's length are whatever the backing bytes hold.
    #[inline]
    fn read(&self, position: usize) -> Option<u64> {
        let position = self.offset + position;
        let byte = position / 8;
        // 16 bytes from the byte holding `position` cover 64 bits past any shift of up to 7.
        // One compare per word, after which the slice below needs no check. `get(byte..)?`
        // followed by `first_chunk()?` compiles to two.
        let len = self.bytes.len();
        if len < 16 || byte > len - 16 {
            return None;
        }
        let window: [u8; 16] = self.bytes[byte..byte + 16].try_into().unwrap();
        Some((u128::from_le_bytes(window) >> (position % 8)) as u64)
    }

    /// Same as [`Self::read`] for the positions it refuses, with bits past the backing bytes
    /// read as zero.
    #[inline]
    fn read_padded(&self, position: usize) -> u64 {
        let position = self.offset + position;
        let window = self
            .tail
            .get(position / 8 - self.tail_start..)
            .and_then(<[u8]>::first_chunk::<16>)
            .unwrap_or(&[0; 16]);
        (u128::from_le_bytes(*window) >> (position % 8)) as u64
    }
}

/// Performs big endian sign extension
pub fn sign_extend_be<const N: usize>(b: &[u8]) -> [u8; N] {
    assert!(b.len() <= N, "Array too large, expected less than {N}");
    let is_negative = (b[0] & 128u8) == 128u8;
    let mut result = if is_negative { [255u8; N] } else { [0u8; N] };
    for (d, s) in result.iter_mut().skip(N - b.len()).zip(b) {
        *d = *s;
    }
    result
}

/// Sign extends `b`, a big-endian two's complement value of `W` bytes, to `N` bytes.
///
/// Equivalent to [`sign_extend_be`] for a width known at compile time, which keeps the
/// copy a constant-size move.
#[inline]
pub fn sign_extend_be_fixed<const W: usize, const N: usize>(b: &[u8; W]) -> [u8; N] {
    const { assert!(W > 0 && W <= N, "invalid width for sign extension") };
    let mut result = if b[0] & 0x80 != 0 {
        [u8::MAX; N]
    } else {
        [0; N]
    };
    result[N - W..].copy_from_slice(b);
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::builder::BooleanBufferBuilder;
    use rand::{prelude::*, rng};

    #[test]
    fn test_bit_fns() {
        let mut rng = rng();
        let mask_length = rng.random_range(1..1024);
        let bools: Vec<_> = std::iter::from_fn(|| Some(rng.next_u32() & 1 == 0))
            .take(mask_length)
            .collect();

        let mut nulls = BooleanBufferBuilder::new(mask_length);
        bools.iter().for_each(|b| nulls.append(*b));

        let actual: Vec<_> = iter_set_bits_rev(nulls.as_slice()).collect();
        let expected: Vec<_> = bools
            .iter()
            .enumerate()
            .rev()
            .filter_map(|(x, y)| y.then_some(x))
            .collect();
        assert_eq!(actual, expected);

        assert_eq!(iter_set_bits_rev(&[]).count(), 0);
        assert_eq!(count_set_bits(&[], 0..0), 0);
        assert_eq!(count_set_bits(&[0xFF], 1..1), 0);

        for _ in 0..20 {
            let start = rng.random_range(0..bools.len());
            let end = rng.random_range(start..bools.len());

            let actual = count_set_bits(nulls.as_slice(), start..end);
            let expected = bools[start..end].iter().filter(|x| **x).count();

            assert_eq!(actual, expected);
        }
    }
}
