// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::arrow::buffer::bit_util::{count_set_bits, mask_bits};
use crate::errors::{ParquetError, Result};

/// A buffer that supports padding with nulls
pub trait ValuesBuffer {
    /// Create a new buffer with capacity for at least `capacity` logical values
    fn with_capacity(capacity: usize) -> Self;

    /// Reserve capacity for `additional` more logical values.
    ///
    /// Callers should use this once the level decoders have determined how
    /// many output slots are actually needed for the next read.
    fn reserve_exact(&mut self, additional: usize);

    /// If a column contains nulls, more level data may be read than value data, as null
    /// values are not encoded. Therefore, first the levels data is read, the null count
    /// determined, and then the corresponding number of values read to a [`ValuesBuffer`].
    ///
    /// It is then necessary to move this values data into positions that correspond to
    /// the non-null level positions. This is what this method does.
    ///
    /// It is provided with:
    ///
    /// - `read_offset` - the offset in [`ValuesBuffer`] to start null padding from
    /// - `values_read` - the number of values read
    /// - `levels_read` - the number of levels read
    /// - `valid_mask` - a packed mask of valid levels, where bit `i` describes slot `i`
    ///   of the buffer, so the levels of this read are bits
    ///   `read_offset..read_offset + levels_read`
    ///
    /// Returns an error if the inputs are inconsistent, for example because the
    /// decoded data was corrupt. This must not panic on such input.
    fn pad_nulls(
        &mut self,
        read_offset: usize,
        values_read: usize,
        levels_read: usize,
        valid_mask: &[u8],
    ) -> Result<()>;
}

impl<T: Copy + Default> ValuesBuffer for Vec<T> {
    fn with_capacity(capacity: usize) -> Self {
        Vec::with_capacity(capacity)
    }

    fn reserve_exact(&mut self, additional: usize) {
        Vec::reserve_exact(self, additional)
    }

    fn pad_nulls(
        &mut self,
        read_offset: usize,
        values_read: usize,
        levels_read: usize,
        valid_mask: &[u8],
    ) -> Result<()> {
        check_valid_mask(valid_mask, read_offset, values_read, levels_read)?;
        self.resize(read_offset + levels_read, T::default());
        spread_values(self, read_offset, read_offset + values_read, valid_mask);
        Ok(())
    }
}

/// Returns an error unless `valid_mask` covers `read_offset + levels_read` levels, of
/// which exactly `values_read` from `read_offset` on are valid
pub(crate) fn check_valid_mask(
    valid_mask: &[u8],
    read_offset: usize,
    values_read: usize,
    levels_read: usize,
) -> Result<()> {
    let levels_end = read_offset + levels_read;
    if valid_mask.len() * 8 < levels_end
        || count_set_bits(valid_mask, read_offset..levels_end) != values_read
    {
        return Err(general_err!("found corrupt level data while padding nulls"));
    }
    Ok(())
}

/// Words with at most this many valid levels out of 64 are spread value by value,
/// denser ones 8 levels at a time. Values wider than 8 bytes always move one by one,
/// as writing all 8 levels of a byte then costs more than the moves it saves.
const SPARSE_VALID_PER_WORD: usize = 24;

/// For each mask byte, the rank among that byte's values of the value each of its 8
/// levels takes. Null levels take a neighbour's, as their slots may hold anything.
static SPREAD_RANKS: [[u8; 8]; 256] = {
    let mut ranks = [[0u8; 8]; 256];
    let mut mask = 0;
    while mask < 256 {
        let count = (mask as u8).count_ones() as u8;
        let mut below = 0u8;
        let mut level = 0;
        while level < 8 {
            ranks[mask][level] = if below < count {
                below
            } else {
                count.saturating_sub(1)
            };
            below += (mask >> level) as u8 & 1;
            level += 1;
        }
        mask += 1;
    }
    ranks
};

/// Moves the values in `buffer[start..value_end]` up to the levels in
/// `start..buffer.len()` whose bits are set in `valid_mask`, keeping their order, where
/// `valid_mask` has one set bit per value in that range. Null levels are left holding
/// arbitrary values.
///
/// Works down from the last level, a 64-bit mask word at a time: a word of valid levels
/// is one block move, a sparse word moves value by value, and any other word is
/// rearranged 8 levels at a time with [`SPREAD_RANKS`].
fn spread_values<T: Copy>(buffer: &mut [T], start: usize, mut value_end: usize, valid_mask: &[u8]) {
    let mut level_end = buffer.len();
    // Once as many values as levels remain, they are all in place
    while level_end > value_end && value_end > start {
        let word_start = ((level_end - 1) & !63).max(start);
        let len = level_end - word_start;
        let word = mask_bits(valid_mask, word_start, len);
        let valid = word.count_ones() as usize;
        if valid == len {
            buffer.copy_within(value_end - len..value_end, word_start);
            value_end -= len;
        } else if size_of::<T>() > 8
            || valid * 64 <= SPARSE_VALID_PER_WORD * len
            || !len.is_multiple_of(8)
            || !word_start.is_multiple_of(8)
        {
            // Walking the reversed word clears its lowest set bit at each step
            let mut reversed = word.reverse_bits();
            while reversed != 0 {
                let level = word_start + 63 - reversed.trailing_zeros() as usize;
                value_end -= 1;
                buffer[level] = buffer[value_end];
                reversed &= reversed - 1;
            }
        } else {
            let mut byte_end = level_end;
            while byte_end > word_start {
                let byte_start = byte_end - 8;
                let mask = valid_mask[byte_start / 8];
                if mask != 0 {
                    // At most `byte_start - start` values precede this byte, so
                    // `src + 8 <= byte_end`
                    let src = value_end - mask.count_ones() as usize;
                    let values: [T; 8] = buffer[src..src + 8].try_into().unwrap();
                    let dst: &mut [T; 8] = (&mut buffer[byte_start..byte_end]).try_into().unwrap();
                    for (slot, &rank) in dst.iter_mut().zip(&SPREAD_RANKS[mask as usize]) {
                        *slot = values[rank as usize & 7];
                    }
                    value_end = src;
                }
                byte_end = byte_start;
            }
        }
        level_end = word_start;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_buffer::Buffer;
    use rand::prelude::*;

    fn check_places_values_at_valid_levels<T>()
    where
        T: Copy + Default + PartialEq + std::fmt::Debug + From<u16>,
    {
        let mut rng = StdRng::seed_from_u64(42);
        for _ in 0..2000 {
            let read_offset = rng.random_range(0..150);
            let levels_read = rng.random_range(0..300);
            let density = [0.0, 0.02, 0.5, 0.8, 0.98, 1.0][rng.random_range(0..6)];
            let prior: Vec<bool> = (0..read_offset).map(|_| rng.random_bool(0.5)).collect();
            let valid: Vec<bool> = (0..levels_read).map(|_| rng.random_bool(density)).collect();
            let mask = Buffer::from_iter(prior.iter().chain(&valid).copied());

            let prefix: Vec<T> = (0..read_offset as u16)
                .map(|i| T::from(60000 - i))
                .collect();
            let values_read = valid.iter().filter(|v| **v).count();
            let mut buffer = prefix.clone();
            buffer.extend((0..values_read as u16).map(|i| T::from(i * 10)));
            buffer
                .pad_nulls(read_offset, values_read, levels_read, mask.as_slice())
                .unwrap();

            assert_eq!(buffer.len(), read_offset + levels_read);
            assert_eq!(&buffer[..read_offset], prefix.as_slice());
            let mut next = 0;
            for (i, is_valid) in valid.iter().enumerate() {
                if *is_valid {
                    assert_eq!(buffer[read_offset + i], T::from(next * 10), "level {i}");
                    next += 1;
                }
            }
        }
    }

    #[test]
    fn test_pad_nulls_places_values_at_valid_levels() {
        check_places_values_at_valid_levels::<i64>();
        // Values wider than 8 bytes take a different path
        check_places_values_at_valid_levels::<u128>();
    }

    #[test]
    fn test_pad_nulls_rejects_inconsistent_input() {
        let mut rng = StdRng::seed_from_u64(7);
        for _ in 0..2000 {
            let read_offset = rng.random_range(0..100);
            let levels_read = rng.random_range(0..200);
            let values_read = rng.random_range(0..=levels_read);
            let bits: Vec<bool> = (0..read_offset + levels_read + rng.random_range(0..70))
                .map(|_| rng.random_bool(0.5))
                .collect();
            let mask = Buffer::from_iter(bits.iter().copied());
            let consistent = bits[read_offset..read_offset + levels_read]
                .iter()
                .filter(|b| **b)
                .count()
                == values_read;
            let mut buffer = vec![1u32; read_offset + values_read];
            let result = buffer.pad_nulls(read_offset, values_read, levels_read, mask.as_slice());
            assert_eq!(result.is_ok(), consistent);
        }

        let mut buffer = vec![1u32; 3];
        assert!(buffer.pad_nulls(0, 3, 8, &[]).is_err());
        assert!(buffer.pad_nulls(0, 3, 8, &[0b11]).is_err());
    }
}
