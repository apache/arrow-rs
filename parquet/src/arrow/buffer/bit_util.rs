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

/// Returns the `len <= 64` bits of `mask` starting at bit `offset`, which must not
/// cross a 64-bit boundary. Bits past the end of `mask` read as zero.
#[inline]
pub fn mask_bits(mask: &[u8], offset: usize, len: usize) -> u64 {
    let aligned = offset & !63;
    let byte = aligned / 8;
    let word = match mask.get(byte..byte + 8) {
        Some(bytes) => u64::from_le_bytes(bytes.try_into().unwrap()),
        None => {
            let mut bytes = [0u8; 8];
            let available = &mask[byte.min(mask.len())..];
            bytes[..available.len()].copy_from_slice(available);
            u64::from_le_bytes(bytes)
        }
    };
    let word = word >> (offset - aligned);
    if len == 64 {
        word
    } else {
        word & ((1 << len) - 1)
    }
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

    let mut other_chunks = other.bit_chunks().iter_padded();
    let mut other_remaining = other.len();
    let mut pending = 0_u128;
    let mut pending_len = 0;
    let mut output = MutableBuffer::with_capacity(mask.len().div_ceil(8));

    for mask_word in mask
        .bit_chunks()
        .iter_padded()
        .take(mask.len().div_ceil(64))
    {
        let selected = mask_word.count_ones() as usize;
        while pending_len < selected {
            let chunk = other_chunks
                .next()
                .expect("validated other length matches selected row count");
            let chunk_len = other_remaining.min(64);
            pending |= (chunk as u128) << pending_len;
            pending_len += chunk_len;
            other_remaining -= chunk_len;
        }

        let values = pending as u64;
        output.extend_from_slice(&bit_util::expand(values, mask_word).to_le_bytes());
        pending >>= selected;
        pending_len -= selected;
    }

    debug_assert_eq!(other_remaining, 0);
    debug_assert_eq!(pending_len, 0);
    output.truncate(mask.len().div_ceil(8));
    BooleanBuffer::new(output.into(), 0, mask.len())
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
