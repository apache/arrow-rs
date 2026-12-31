// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Types for iterating over packed bitmasks

use crate::bit_chunk_iterator::{
    BitChunkIterator, BitChunks, UnalignedBitChunk, UnalignedBitChunkIterator,
};
use crate::bit_util::{ceil, get_bit_raw};
use std::ops::Range;

/// Iterator over the bits within a packed bitmask
///
/// To efficiently iterate over just the set bits see [`BitIndexIterator`] and [`BitSliceIterator`]
#[derive(Clone)]
pub struct BitIterator<'a> {
    buffer: &'a [u8],
    current_offset: usize,
    end_offset: usize,
}

impl<'a> BitIterator<'a> {
    /// Create a new [`BitIterator`] from the provided `buffer`,
    /// and `offset` and `len` in bits
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is too short for the provided offset and length
    pub fn new(buffer: &'a [u8], offset: usize, len: usize) -> Self {
        let end_offset = offset.checked_add(len).unwrap();
        let required_len = ceil(end_offset, 8);
        assert!(
            buffer.len() >= required_len,
            "BitIterator buffer too small, expected {required_len} got {}",
            buffer.len()
        );

        Self {
            buffer,
            current_offset: offset,
            end_offset,
        }
    }
}

impl Iterator for BitIterator<'_> {
    type Item = bool;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.current_offset == self.end_offset {
            return None;
        }
        // Safety:
        // offsets in bounds
        let v = unsafe { get_bit_raw(self.buffer.as_ptr(), self.current_offset) };
        self.current_offset += 1;
        Some(v)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining_bits = self.end_offset - self.current_offset;
        (remaining_bits, Some(remaining_bits))
    }

    fn count(self) -> usize
    where
        Self: Sized,
    {
        self.len()
    }

    #[inline]
    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        // Check if we can advance to the desired offset.
        // When n is 0 it means we want the next() value
        // and when n is 1 we want the next().next() value
        // so adding n to the current offset and not n - 1
        match self.current_offset.checked_add(n) {
            // Yes, and still within bounds
            Some(new_offset) if new_offset < self.end_offset => {
                self.current_offset = new_offset;
            }

            // Either overflow or would exceed end_offset
            _ => {
                self.current_offset = self.end_offset;
                return None;
            }
        }

        self.next()
    }

    fn last(mut self) -> Option<Self::Item> {
        // If already at the end, return None
        if self.current_offset == self.end_offset {
            return None;
        }

        // Go to the one before the last bit
        self.current_offset = self.end_offset - 1;

        // Return the last bit
        self.next()
    }

    fn max(self) -> Option<Self::Item>
    where
        Self: Sized,
        Self::Item: Ord,
    {
        if self.current_offset == self.end_offset {
            return None;
        }

        // true is greater than false so we only need to check if there's any true bit
        let mut bit_index_iter = BitIndexIterator::new(
            self.buffer,
            self.current_offset,
            self.end_offset - self.current_offset,
        );

        if bit_index_iter.next().is_some() {
            return Some(true);
        }

        // We know the iterator is not empty and there are no set bits so false is the max
        Some(false)
    }
}

impl ExactSizeIterator for BitIterator<'_> {}

impl DoubleEndedIterator for BitIterator<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.current_offset == self.end_offset {
            return None;
        }
        self.end_offset -= 1;
        // Safety:
        // offsets in bounds
        let v = unsafe { get_bit_raw(self.buffer.as_ptr(), self.end_offset) };
        Some(v)
    }

    fn nth_back(&mut self, n: usize) -> Option<Self::Item> {
        // Check if we can advance to the desired offset.
        // When n is 0 it means we want the next_back() value
        // and when n is 1 we want the next_back().next_back() value
        // so subtracting n to the current offset and not n - 1
        match self.end_offset.checked_sub(n) {
            // Yes, and still within bounds
            Some(new_offset) if self.current_offset < new_offset => {
                self.end_offset = new_offset;
            }

            // Either underflow or would exceed current_offset
            _ => {
                self.current_offset = self.end_offset;
                return None;
            }
        }

        self.next_back()
    }
}

/// Iterator of contiguous ranges of set bits within a provided packed bitmask
///
/// Returns `(usize, usize)` each representing an interval where the corresponding
/// bits in the provides mask are set
///
/// the first value is the start of the range (inclusive) and the second value is the end of the range (exclusive)
///
#[derive(Debug)]
pub struct BitSliceIterator<'a> {
    iter: UnalignedBitChunkIterator<'a>,
    len: usize,
    current_offset: i64,
    current_chunk: u64,
}

impl<'a> BitSliceIterator<'a> {
    /// Create a new [`BitSliceIterator`] from the provided `buffer`,
    /// and `offset` and `len` in bits
    #[inline]
    pub fn new(buffer: &'a [u8], offset: usize, len: usize) -> Self {
        let chunk = UnalignedBitChunk::new(buffer, offset, len);
        let mut iter = chunk.iter();

        let current_offset = -(chunk.lead_padding() as i64);
        let current_chunk = iter.next().unwrap_or(0);

        Self {
            iter,
            len,
            current_offset,
            current_chunk,
        }
    }

    /// Returns `Some((chunk_offset, bit_offset))` for the next chunk that has at
    /// least one bit set, or None if there is no such chunk.
    ///
    /// Where `chunk_offset` is the bit offset to the current `u64` chunk
    /// and `bit_offset` is the offset of the first `1` bit in that chunk
    #[inline]
    fn advance_to_set_bit(&mut self) -> Option<(i64, u32)> {
        loop {
            if self.current_chunk != 0 {
                // Find the index of the first 1
                let bit_pos = self.current_chunk.trailing_zeros();
                return Some((self.current_offset, bit_pos));
            }

            self.current_chunk = self.iter.next()?;
            self.current_offset += 64;
        }
    }
}

impl Iterator for BitSliceIterator<'_> {
    type Item = (usize, usize);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        // Used as termination condition
        if self.len == 0 {
            return None;
        }

        let (start_chunk, start_bit) = self.advance_to_set_bit()?;

        // Set bits up to start
        self.current_chunk |= (1 << start_bit) - 1;

        loop {
            if self.current_chunk != u64::MAX {
                // Find the index of the first 0
                let end_bit = self.current_chunk.trailing_ones();

                // Zero out up to end_bit
                self.current_chunk &= !((1 << end_bit) - 1);

                return Some((
                    (start_chunk + start_bit as i64) as usize,
                    (self.current_offset + end_bit as i64) as usize,
                ));
            }

            match self.iter.next() {
                Some(next) => {
                    self.current_chunk = next;
                    self.current_offset += 64;
                }
                None => {
                    return Some((
                        (start_chunk + start_bit as i64) as usize,
                        std::mem::replace(&mut self.len, 0),
                    ));
                }
            }
        }
    }
}

/// An iterator of `usize` whose index in a provided bitmask is true
///
/// This provides the best performance on most masks, apart from those which contain
/// large runs and therefore favour [`BitSliceIterator`]
#[derive(Debug)]
pub struct BitIndexIterator<'a> {
    current_chunk: u64,
    chunk_offset: i64,
    iter: UnalignedBitChunkIterator<'a>,
}

impl<'a> BitIndexIterator<'a> {
    /// Create a new [`BitIndexIterator`] from the provide `buffer`,
    /// and `offset` and `len` in bits
    pub fn new(buffer: &'a [u8], offset: usize, len: usize) -> Self {
        let chunks = UnalignedBitChunk::new(buffer, offset, len);
        let mut iter = chunks.iter();

        let current_chunk = iter.next().unwrap_or(0);
        let chunk_offset = -(chunks.lead_padding() as i64);

        Self {
            current_chunk,
            chunk_offset,
            iter,
        }
    }
}

/// Returns the bit position (`0..64`) of the `k`-th (0-indexed) set bit in `x`.
///
/// Uses a branchless SWAR popcount tree followed by a 6-step binary search.
///
/// Caller must ensure `k < x.count_ones()`.
#[inline(always)]
const fn select64(x: u64, mut k: u32) -> u32 {
    debug_assert!(k < x.count_ones());

    let s2 = x - ((x >> 1) & 0x5555_5555_5555_5555);
    let s4 = (s2 & 0x3333_3333_3333_3333) + ((s2 >> 2) & 0x3333_3333_3333_3333);
    let s8 = (s4 + (s4 >> 4)) & 0x0F0F_0F0F_0F0F_0F0F;
    let s16 = (s8 + (s8 >> 8)) & 0x00FF_00FF_00FF_00FF;
    let s32 = (s16 + (s16 >> 16)) & 0x0000_FFFF_0000_FFFF;

    let mut pos = 0u32;

    let c32 = (s32 & 0xFFFF) as u32;
    let g32 = k >= c32;
    k = k.wrapping_sub(if g32 { c32 } else { 0 });
    pos += if g32 { 32 } else { 0 };

    let c16 = ((s16 >> pos) & 0xFF) as u32;
    let g16 = k >= c16;
    k = k.wrapping_sub(if g16 { c16 } else { 0 });
    pos += if g16 { 16 } else { 0 };

    let c8 = ((s8 >> pos) & 0x0F) as u32;
    let g8 = k >= c8;
    k = k.wrapping_sub(if g8 { c8 } else { 0 });
    pos += if g8 { 8 } else { 0 };

    let c4 = ((s4 >> pos) & 0x0F) as u32;
    let g4 = k >= c4;
    k = k.wrapping_sub(if g4 { c4 } else { 0 });
    pos += if g4 { 4 } else { 0 };

    let c2 = ((s2 >> pos) & 0x03) as u32;
    let g2 = k >= c2;
    k = k.wrapping_sub(if g2 { c2 } else { 0 });
    pos += if g2 { 2 } else { 0 };

    let c1 = ((x >> pos) & 0x01) as u32;
    pos + (k >= c1) as u32
}

impl BitIndexIterator<'_> {
    #[inline]
    fn nth_skip(&mut self, mut n: usize) -> Option<usize> {
        loop {
            let ones = self.current_chunk.count_ones() as usize;
            if n < ones {
                let bit_pos = select64(self.current_chunk, n as u32);
                self.current_chunk &= 0xFFFF_FFFF_FFFF_FFFEu64 << bit_pos;
                return Some((self.chunk_offset + bit_pos as i64) as usize);
            }
            n -= ones;
            match self.iter.next() {
                Some(chunk) => {
                    self.current_chunk = chunk;
                    self.chunk_offset += 64;
                }
                None => {
                    self.current_chunk = 0;
                    return None;
                }
            }
        }
    }
}

impl Iterator for BitIndexIterator<'_> {
    type Item = usize;

    #[inline(always)]
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.current_chunk != 0 {
                let bit_pos = self.current_chunk.trailing_zeros();
                self.current_chunk &= self.current_chunk - 1;
                return Some((self.chunk_offset + bit_pos as i64) as usize);
            }

            self.current_chunk = self.iter.next()?;
            self.chunk_offset += 64;
        }
    }

    #[inline]
    fn nth(&mut self, n: usize) -> Option<Self::Item> {
        if n == 0 {
            self.next()
        } else {
            self.nth_skip(n)
        }
    }

    #[inline]
    fn count(self) -> usize {
        self.current_chunk.count_ones() as usize
            + self
                .iter
                .map(|chunk| chunk.count_ones() as usize)
                .sum::<usize>()
    }
}

/// An iterator of u32 whose index in a provided bitmask is true
/// Respects arbitrary offsets and slice lead/trail padding exactly like BitIndexIterator
#[derive(Debug)]
pub struct BitIndexU32Iterator<'a> {
    curr: u64,
    chunk_offset: i64,
    iter: UnalignedBitChunkIterator<'a>,
}

impl<'a> BitIndexU32Iterator<'a> {
    /// Create a new [BitIndexU32Iterator] from the provided buffer,
    /// offset and len in bits.
    pub fn new(buffer: &'a [u8], offset: usize, len: usize) -> Self {
        // Build the aligned chunks (including prefix/suffix masked)
        let chunks = UnalignedBitChunk::new(buffer, offset, len);
        let mut iter = chunks.iter();

        // First 64-bit word (masked for lead padding), or 0 if empty
        let curr = iter.next().unwrap_or(0);
        // Negative lead padding ensures the first bit in curr maps to index 0
        let chunk_offset = -(chunks.lead_padding() as i64);

        Self {
            curr,
            chunk_offset,
            iter,
        }
    }
}

impl BitIndexU32Iterator<'_> {
    #[inline]
    fn nth_skip(&mut self, mut n: usize) -> Option<u32> {
        loop {
            let ones = self.curr.count_ones() as usize;
            if n < ones {
                let bit_pos = select64(self.curr, n as u32);
                self.curr &= 0xFFFF_FFFF_FFFF_FFFEu64 << bit_pos;
                return Some((self.chunk_offset + bit_pos as i64) as u32);
            }
            n -= ones;
            match self.iter.next() {
                Some(chunk) => {
                    self.curr = chunk;
                    self.chunk_offset += 64;
                }
                None => {
                    self.curr = 0;
                    return None;
                }
            }
        }
    }
}

impl Iterator for BitIndexU32Iterator<'_> {
    type Item = u32;

    #[inline(always)]
    fn next(&mut self) -> Option<u32> {
        loop {
            if self.curr != 0 {
                // Position of least-significant set bit
                let tz = self.curr.trailing_zeros();
                // Clear that bit
                self.curr &= self.curr - 1;
                // Return global index = chunk_offset + tz
                return Some((self.chunk_offset + tz as i64) as u32);
            }
            // Advance to next 64-bit chunk
            let next_chunk = self.iter.next()?;
            // Move offset forward by 64 bits
            self.chunk_offset += 64;
            self.curr = next_chunk;
        }
    }

    #[inline]
    fn nth(&mut self, n: usize) -> Option<u32> {
        if n == 0 {
            self.next()
        } else {
            self.nth_skip(n)
        }
    }

    #[inline]
    fn count(self) -> usize {
        self.curr.count_ones() as usize
            + self
                .iter
                .map(|chunk| chunk.count_ones() as usize)
                .sum::<usize>()
    }
}

/// Counts the set bits in ranges of a packed bitmask
///
/// [`Self::count_range`] returns the number of set bits in a range, and
/// [`Self::count_before`] the number before a position. A result depends only
/// on the arguments, so calls can come in any order and repeat.
///
/// # Example
/// ```
/// # use arrow_buffer::BooleanBuffer;
/// let bits = BooleanBuffer::from(vec![true, false, true, true, false, true]);
/// let mut counter = bits.set_bit_counter();
/// assert_eq!(counter.count_range(0..2), 1);
/// assert_eq!(counter.count_range(2..4), 2);
/// assert_eq!(counter.count_before(6), 4);
/// // Calls can go back, and a repeated call returns the same count
/// assert_eq!(counter.count_range(0..2), 1);
/// ```
///
/// # Performance
///
/// The counter keeps the 64-bit word that holds the last position, and a call
/// reads the words between that position and the new one. When positions do
/// not decrease, as in a pass over the rows of a list, each word is read once,
/// and a call within the current word costs a mask and a popcount. Calling
/// [`Buffer::count_set_bits_offset`] for each range instead pays a setup cost on
/// every call, which dominates for short ranges.
///
/// When positions jump across the bitmask, such as the rows of a list view in
/// random order, a call reads every word it jumps over. Calling
/// [`Buffer::count_set_bits_offset`] for each range is faster there.
///
/// # Example: Count the valid elements of each row of a list
/// ```
/// # use arrow_buffer::{BooleanBuffer, OffsetBuffer};
/// // A list with rows of 3, 0, and 3 elements, and the validity of its elements
/// let offsets = OffsetBuffer::<i32>::from_lengths([3, 0, 3]);
/// let valid = BooleanBuffer::from(vec![true, false, true, true, false, true]);
///
/// // One counter for all rows. The rows are visited in order, so each word of
/// // `valid` is read once.
/// let mut counter = valid.set_bit_counter();
/// // Each pair of adjacent offsets is the start and end of a row
/// let valid_per_row: Vec<usize> = offsets
///     .windows(2)
///     .map(|w| counter.count_range(w[0] as usize..w[1] as usize))
///     .collect();
/// assert_eq!(valid_per_row, [2, 0, 2]);
/// ```
///
/// [`Buffer::count_set_bits_offset`]: crate::Buffer::count_set_bits_offset
#[derive(Debug)]
pub struct SetBitCounter<'a> {
    chunks: BitChunks<'a>,
    /// Yields the words after `word`
    iter: BitChunkIterator<'a>,
    /// The bitmask's final partial word, zero padded
    remainder: u64,
    /// The word containing the most recent position
    word: u64,
    /// Position of the first bit of `word`
    word_start: usize,
    /// Set bits before `word_start`
    count_before_word: usize,
    len: usize,
}

impl<'a> SetBitCounter<'a> {
    /// Create a new [`SetBitCounter`] from the provided `buffer`,
    /// and `offset` and `len` in bits
    ///
    /// ```
    /// # use arrow_buffer::bit_iterator::SetBitCounter;
    /// // Bits 3..9 of the buffer are 1, 0, 1, 1, 0, 1
    /// let mut counter = SetBitCounter::new(&[0b0110_1000, 0b0000_0001], 3, 6);
    /// assert_eq!(counter.count_range(2..4), 2);
    /// assert_eq!(counter.count_before(6), 4);
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if `buffer` is too short for the provided offset and length
    pub fn new(buffer: &'a [u8], offset: usize, len: usize) -> Self {
        let chunks = BitChunks::new(buffer, offset, len);
        let mut counter = Self {
            iter: chunks.iter(),
            remainder: chunks.remainder_bits(),
            chunks,
            word: 0,
            word_start: 0,
            count_before_word: 0,
            len,
        };
        counter.word = counter.next_word();
        counter
    }

    #[inline]
    fn next_word(&mut self) -> u64 {
        self.iter.next().unwrap_or(self.remainder)
    }

    // Cold and out of line because callers that pass positions in order never
    // call it, and inlining would copy it into every caller of the inlined
    // `count_before`.
    #[cold]
    fn step_back(&mut self, end: usize) {
        while end < self.word_start {
            self.word_start -= 64;
            // A word before the current one is never the remainder
            self.word = self.chunks.chunk(self.word_start / 64);
            self.count_before_word -= self.word.count_ones() as usize;
        }
        // Leave `iter` after `word`
        self.iter = self.chunks.iter();
        self.iter.nth(self.word_start / 64);
    }

    /// Returns the number of set bits before position `end`
    ///
    /// ```
    /// # use arrow_buffer::BooleanBuffer;
    /// let bits = BooleanBuffer::from(vec![true, false, true, true, false, true]);
    /// let mut counter = bits.set_bit_counter();
    /// assert_eq!(counter.count_before(0), 0);
    /// assert_eq!(counter.count_before(3), 2);
    /// assert_eq!(counter.count_before(6), 4);
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if `end` is greater than the length of the bitmask
    #[inline]
    pub fn count_before(&mut self, end: usize) -> usize {
        assert!(
            end <= self.len,
            "position {end} out of bounds for length {}",
            self.len
        );
        if end < self.word_start {
            self.step_back(end);
        }
        while end - self.word_start >= 64 {
            self.count_before_word += self.word.count_ones() as usize;
            self.word = self.next_word();
            self.word_start += 64;
        }
        let mask = (1u64 << (end - self.word_start)) - 1;
        self.count_before_word + (self.word & mask).count_ones() as usize
    }

    /// Returns the number of set bits in `range`
    ///
    /// ```
    /// # use arrow_buffer::BooleanBuffer;
    /// let bits = BooleanBuffer::from(vec![true, false, true, true, false, true]);
    /// let mut counter = bits.set_bit_counter();
    /// assert_eq!(counter.count_range(0..2), 1);
    /// assert_eq!(counter.count_range(2..2), 0);
    /// assert_eq!(counter.count_range(2..4), 2);
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if `range.start` is greater than `range.end`, or if `range.end`
    /// is greater than the length of the bitmask
    #[inline]
    pub fn count_range(&mut self, range: Range<usize>) -> usize {
        assert!(
            range.start <= range.end,
            "range start {} is greater than end {}",
            range.start,
            range.end
        );
        let before = self.count_before(range.start);
        self.count_before(range.end) - before
    }
}

/// Calls the provided closure for each index in the provided null mask that is set,
/// using an adaptive strategy based on the null count
///
/// Ideally this would be encapsulated in an [`Iterator`] that would determine the optimal
/// strategy up front, and then yield indexes based on this.
///
/// Unfortunately, external iteration based on the resulting [`Iterator`] would match the strategy
/// variant on each call to [`Iterator::next`], and LLVM generally cannot eliminate this.
///
/// One solution to this might be internal iteration, e.g. [`Iterator::try_fold`], however,
/// it is currently [not possible] to override this for custom iterators in stable Rust.
///
/// As such this is the next best option
///
/// [not possible]: https://github.com/rust-lang/rust/issues/69595
#[inline]
pub fn try_for_each_valid_idx<E, F: FnMut(usize) -> Result<(), E>>(
    len: usize,
    offset: usize,
    null_count: usize,
    nulls: Option<&[u8]>,
    f: F,
) -> Result<(), E> {
    let valid_count = len - null_count;

    if valid_count == len {
        (0..len).try_for_each(f)
    } else if null_count != len {
        BitIndexIterator::new(nulls.unwrap(), offset, len).try_for_each(f)
    } else {
        Ok(())
    }
}

// Note: further tests located in arrow_select::filter module

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BooleanBuffer;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::fmt::Debug;
    use std::iter::Copied;
    use std::slice::Iter;

    #[test]
    fn test_bit_iterator_size_hint() {
        let mut b = BitIterator::new(&[0b00000011], 0, 2);
        assert_eq!(
            b.size_hint(),
            (2, Some(2)),
            "Expected size_hint to be (2, Some(2))"
        );

        b.next();
        assert_eq!(
            b.size_hint(),
            (1, Some(1)),
            "Expected size_hint to be (1, Some(1)) after one bit consumed"
        );

        b.next();
        assert_eq!(
            b.size_hint(),
            (0, Some(0)),
            "Expected size_hint to be (0, Some(0)) after all bits consumed"
        );
    }

    #[test]
    fn test_bit_iterator() {
        let mask = &[0b00010010, 0b00100011, 0b00000101, 0b00010001, 0b10010011];
        let actual: Vec<_> = BitIterator::new(mask, 0, 5).collect();
        assert_eq!(actual, &[false, true, false, false, true]);

        let actual: Vec<_> = BitIterator::new(mask, 4, 5).collect();
        assert_eq!(actual, &[true, false, false, false, true]);

        let actual: Vec<_> = BitIterator::new(mask, 12, 14).collect();
        assert_eq!(
            actual,
            &[
                false, true, false, false, true, false, true, false, false, false, false, false,
                true, false
            ]
        );

        assert_eq!(BitIterator::new(mask, 0, 0).count(), 0);
        assert_eq!(BitIterator::new(mask, 40, 0).count(), 0);
    }

    #[test]
    #[should_panic(expected = "BitIterator buffer too small, expected 3 got 2")]
    fn test_bit_iterator_bounds() {
        let mask = &[223, 23];
        BitIterator::new(mask, 17, 0);
    }

    #[test]
    fn test_bit_index_u32_iterator_basic() {
        let mask = &[0b00010010, 0b00100011];

        let result: Vec<u32> = BitIndexU32Iterator::new(mask, 0, 16).collect();
        let expected: Vec<u32> = BitIndexIterator::new(mask, 0, 16)
            .map(|i| i as u32)
            .collect();
        assert_eq!(result, expected);

        let result: Vec<u32> = BitIndexU32Iterator::new(mask, 4, 8).collect();
        let expected: Vec<u32> = BitIndexIterator::new(mask, 4, 8)
            .map(|i| i as u32)
            .collect();
        assert_eq!(result, expected);

        let result: Vec<u32> = BitIndexU32Iterator::new(mask, 10, 4).collect();
        let expected: Vec<u32> = BitIndexIterator::new(mask, 10, 4)
            .map(|i| i as u32)
            .collect();
        assert_eq!(result, expected);

        let result: Vec<u32> = BitIndexU32Iterator::new(mask, 0, 0).collect();
        let expected: Vec<u32> = BitIndexIterator::new(mask, 0, 0)
            .map(|i| i as u32)
            .collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn test_bit_index_u32_iterator_all_set() {
        let mask = &[0xFF, 0xFF];
        let result: Vec<u32> = BitIndexU32Iterator::new(mask, 0, 16).collect();
        let expected: Vec<u32> = BitIndexIterator::new(mask, 0, 16)
            .map(|i| i as u32)
            .collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn test_bit_index_u32_iterator_none_set() {
        let mask = &[0x00, 0x00];
        let result: Vec<u32> = BitIndexU32Iterator::new(mask, 0, 16).collect();
        let expected: Vec<u32> = BitIndexIterator::new(mask, 0, 16)
            .map(|i| i as u32)
            .collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn test_bit_index_u32_cross_chunk() {
        let mut buf = vec![0u8; 16];
        for bit in 60..68 {
            let byte = (bit / 8) as usize;
            let bit_in_byte = bit % 8;
            buf[byte] |= 1 << bit_in_byte;
        }
        let offset = 58;
        let len = 10;

        let result: Vec<u32> = BitIndexU32Iterator::new(&buf, offset, len).collect();
        let expected: Vec<u32> = BitIndexIterator::new(&buf, offset, len)
            .map(|i| i as u32)
            .collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn test_bit_index_u32_unaligned_offset() {
        let mask = &[0b0110_1100, 0b1010_0000];
        let offset = 2;
        let len = 12;

        let result: Vec<u32> = BitIndexU32Iterator::new(mask, offset, len).collect();
        let expected: Vec<u32> = BitIndexIterator::new(mask, offset, len)
            .map(|i| i as u32)
            .collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn test_bit_index_u32_long_all_set() {
        let len = 200;
        let num_bytes = len / 8 + usize::from(len % 8 != 0);
        let bytes = vec![0xFFu8; num_bytes];

        let result: Vec<u32> = BitIndexU32Iterator::new(&bytes, 0, len).collect();
        let expected: Vec<u32> = BitIndexIterator::new(&bytes, 0, len)
            .map(|i| i as u32)
            .collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn test_bit_index_u32_none_set() {
        let len = 50;
        let num_bytes = len / 8 + usize::from(len % 8 != 0);
        let bytes = vec![0u8; num_bytes];

        let result: Vec<u32> = BitIndexU32Iterator::new(&bytes, 0, len).collect();
        let expected: Vec<u32> = BitIndexIterator::new(&bytes, 0, len)
            .map(|i| i as u32)
            .collect();
        assert_eq!(result, expected);
    }

    #[test]
    fn test_select64() {
        let check_word = |word: u64| {
            let mut set_bits = Vec::new();
            for bit in 0..64u32 {
                if (word >> bit) & 1 != 0 {
                    set_bits.push(bit);
                }
            }
            for (k, &expected) in set_bits.iter().enumerate() {
                assert_eq!(
                    select64(word, k as u32),
                    expected,
                    "word={word:#018x}, k={k}"
                );
            }
        };

        let edge_words = [
            1u64,
            1u64 << 63,
            (1u64 << 63) | 1,
            u64::MAX,
            0x5555_5555_5555_5555,
            0xAAAA_AAAA_AAAA_AAAA,
            0x0F0F_0F0F_0F0F_0F0F,
            0xF0F0_F0F0_F0F0_F0F0,
            0x0000_0000_FFFF_FFFF,
            0xFFFF_FFFF_0000_0000,
            0x0000_FFFF_FFFF_0000,
            0x8000_0000_8000_0000,
        ];
        for word in edge_words {
            check_word(word);
        }
        for bit in 0..64 {
            check_word(1u64 << bit);
            check_word(!(1u64 << bit));
        }

        let mut rng = StdRng::seed_from_u64(0xDEAD_BEEF);
        for _ in 0..1024 {
            let word: u64 = rng.random();
            if word != 0 {
                check_word(word);
            }
        }
    }

    #[test]
    #[expect(clippy::iter_nth_zero)]
    fn test_bit_index_iterator_nth_and_count() {
        let mut rng = StdRng::seed_from_u64(12345);
        let mut buf = vec![0u8; 48];
        for byte in &mut buf {
            *byte = rng.random();
        }

        let offsets = [0, 1, 7, 8, 15, 31, 32, 63, 64, 65];
        let lengths = [0, 1, 2, 7, 8, 63, 64, 65, 127, 128, 129, 256, 257];

        for &offset in &offsets {
            for &len in &lengths {
                let expected: Vec<usize> = BitIndexIterator::new(&buf, offset, len).collect();

                // Full count matches collected length
                assert_eq!(
                    BitIndexIterator::new(&buf, offset, len).count(),
                    expected.len()
                );
                assert_eq!(
                    BitIndexU32Iterator::new(&buf, offset, len).count(),
                    expected.len()
                );

                // Single nth(k) for every valid index and past-the-end
                for k in 0..=expected.len() + 2 {
                    let mut it = BitIndexIterator::new(&buf, offset, len);
                    let mut it32 = BitIndexU32Iterator::new(&buf, offset, len);
                    let got = it.nth(k);
                    let got32 = it32.nth(k);
                    assert_eq!(got, expected.get(k).copied());
                    assert_eq!(got32, expected.get(k).map(|&v| v as u32));

                    if k >= expected.len() {
                        // Once exhausted, subsequent next(), nth(), and count() stay exhausted
                        assert_eq!(it.next(), None);
                        assert_eq!(it.nth(0), None);
                        assert_eq!(it.nth(1), None);
                        assert_eq!(it.count(), 0);

                        assert_eq!(it32.next(), None);
                        assert_eq!(it32.nth(0), None);
                        assert_eq!(it32.nth(1), None);
                        assert_eq!(it32.count(), 0);
                    } else {
                        // Remaining elements after nth(k) match tail
                        assert_eq!(it.next(), expected.get(k + 1).copied());
                        assert_eq!(it.count(), expected.len().saturating_sub(k + 2));
                        assert_eq!(it32.next(), expected.get(k + 1).map(|&v| v as u32));
                        assert_eq!(it32.count(), expected.len().saturating_sub(k + 2));
                    }
                }
            }
        }
    }

    #[test]
    #[expect(clippy::iter_nth_zero)]
    fn test_bit_index_iterator_nth_interleaved_and_bit63() {
        // Explicit bit-63 boundary test: bits 0, 62, 63, 64, 127 set
        let mut buf = vec![0u8; 16];
        for bit in [0usize, 62, 63, 64, 127] {
            buf[bit / 8] |= 1 << (bit % 8);
        }

        // BitIndexIterator hitting bit 63 directly and continuing
        let mut it = BitIndexIterator::new(&buf, 0, 128);
        assert_eq!(it.nth(2), Some(63));
        assert_eq!(it.next(), Some(64));
        assert_eq!(it.nth(0), Some(127));
        assert_eq!(it.next(), None);

        // Large n (usize::MAX) exhausts cleanly without overflow
        let mut it_max = BitIndexIterator::new(&buf, 0, 128);
        assert_eq!(it_max.nth(usize::MAX), None);
        assert_eq!(it_max.next(), None);

        // BitIndexU32Iterator hitting bit 63 directly and continuing
        let mut it32 = BitIndexU32Iterator::new(&buf, 0, 128);
        assert_eq!(it32.nth(2), Some(63));
        assert_eq!(it32.next(), Some(64));
        assert_eq!(it32.nth(0), Some(127));
        assert_eq!(it32.next(), None);

        let mut it32_max = BitIndexU32Iterator::new(&buf, 0, 128);
        assert_eq!(it32_max.nth(usize::MAX), None);
        assert_eq!(it32_max.next(), None);

        // Consecutive nth calls with varying strides interleaved with next()
        let mut rng = StdRng::seed_from_u64(999);
        let bytes: Vec<u8> = (0..64).map(|_| rng.random()).collect();
        for offset in [0, 3, 63, 64] {
            let len = 400;
            let expected: Vec<usize> = BitIndexIterator::new(&bytes, offset, len).collect();

            let mut it = BitIndexIterator::new(&bytes, offset, len);
            let mut it32 = BitIndexU32Iterator::new(&bytes, offset, len);
            let mut idx = 0usize;
            for step in [0, 1, 0, 3, 17, 0, 64, 2, 100] {
                let target = idx + step;
                assert_eq!(it.nth(step), expected.get(target).copied());
                assert_eq!(it32.nth(step), expected.get(target).map(|&v| v as u32));
                if target < expected.len() {
                    idx = target + 1;
                    assert_eq!(it.next(), expected.get(idx).copied());
                    assert_eq!(it32.next(), expected.get(idx).map(|&v| v as u32));
                    idx += 1;
                } else {
                    assert_eq!(it.next(), None);
                    assert_eq!(it32.next(), None);
                    break;
                }
            }
        }
    }

    trait SharedBetweenBitIteratorAndSliceIter:
        ExactSizeIterator<Item = bool> + DoubleEndedIterator<Item = bool>
    {
    }
    impl<T: ?Sized + ExactSizeIterator<Item = bool> + DoubleEndedIterator<Item = bool>>
        SharedBetweenBitIteratorAndSliceIter for T
    {
    }

    fn get_bit_iterator_cases() -> impl Iterator<Item = (BooleanBuffer, Vec<bool>)> {
        let mut rng = StdRng::seed_from_u64(42);

        [0, 1, 6, 8, 100, 164]
            .map(|len| {
                let source = (0..len).map(|_| rng.random_bool(0.5)).collect::<Vec<_>>();

                (BooleanBuffer::from(source.as_slice()), source)
            })
            .into_iter()
    }

    fn setup_and_assert(
        setup_iters: impl Fn(&mut dyn SharedBetweenBitIteratorAndSliceIter),
        assert_fn: impl Fn(BitIterator, Copied<Iter<bool>>),
    ) {
        for (boolean_buffer, source) in get_bit_iterator_cases() {
            // Not using `boolean_buffer.iter()` in case the implementation change to not call BitIterator internally
            // in which case the test would not test what it intends to test
            let mut actual = BitIterator::new(boolean_buffer.values(), 0, boolean_buffer.len());
            let mut expected = source.iter().copied();

            setup_iters(&mut actual);
            setup_iters(&mut expected);

            assert_fn(actual, expected);
        }
    }

    /// Trait representing an operation on a BitIterator
    /// that can be compared against a slice iterator
    trait BitIteratorOp {
        /// What the operation returns (e.g. Option<bool> for last/max, usize for count, etc)
        type Output: PartialEq + Debug;

        /// The name of the operation, used for error messages
        const NAME: &'static str;

        /// Get the value of the operation for the provided iterator
        /// This will be either a BitIterator or a slice iterator to make sure they produce the same result
        fn get_value<T: SharedBetweenBitIteratorAndSliceIter>(iter: T) -> Self::Output;
    }

    /// Helper function that will assert that the provided operation
    /// produces the same result for both BitIterator and slice iterator
    /// under various consumption patterns (e.g. some calls to next/next_back/consume_all/etc)
    fn assert_bit_iterator_cases<O: BitIteratorOp>() {
        setup_and_assert(
            |_iter: &mut dyn SharedBetweenBitIteratorAndSliceIter| {},
            |actual, expected| {
                let current_iterator_values: Vec<bool> = expected.clone().collect();
                assert_eq!(
                    O::get_value(actual),
                    O::get_value(expected),
                    "Failed on op {} for new iter (left actual, right expected) ({current_iterator_values:?})",
                    O::NAME
                );
            },
        );

        setup_and_assert(
            |iter: &mut dyn SharedBetweenBitIteratorAndSliceIter| {
                iter.next();
            },
            |actual, expected| {
                let current_iterator_values: Vec<bool> = expected.clone().collect();

                assert_eq!(
                    O::get_value(actual),
                    O::get_value(expected),
                    "Failed on op {} for new iter after consuming 1 element from the start (left actual, right expected) ({current_iterator_values:?})",
                    O::NAME
                );
            },
        );

        setup_and_assert(
            |iter: &mut dyn SharedBetweenBitIteratorAndSliceIter| {
                iter.next_back();
            },
            |actual, expected| {
                let current_iterator_values: Vec<bool> = expected.clone().collect();

                assert_eq!(
                    O::get_value(actual),
                    O::get_value(expected),
                    "Failed on op {} for new iter after consuming 1 element from the end (left actual, right expected) ({current_iterator_values:?})",
                    O::NAME
                );
            },
        );

        setup_and_assert(
            |iter: &mut dyn SharedBetweenBitIteratorAndSliceIter| {
                iter.next();
                iter.next_back();
            },
            |actual, expected| {
                let current_iterator_values: Vec<bool> = expected.clone().collect();

                assert_eq!(
                    O::get_value(actual),
                    O::get_value(expected),
                    "Failed on op {} for new iter after consuming 1 element from start and end (left actual, right expected) ({current_iterator_values:?})",
                    O::NAME
                );
            },
        );

        setup_and_assert(
            |iter: &mut dyn SharedBetweenBitIteratorAndSliceIter| {
                while iter.len() > 1 {
                    iter.next();
                }
            },
            |actual, expected| {
                let current_iterator_values: Vec<bool> = expected.clone().collect();

                assert_eq!(
                    O::get_value(actual),
                    O::get_value(expected),
                    "Failed on op {} for new iter after consuming all from the start but 1 (left actual, right expected) ({current_iterator_values:?})",
                    O::NAME
                );
            },
        );

        setup_and_assert(
            |iter: &mut dyn SharedBetweenBitIteratorAndSliceIter| {
                while iter.len() > 1 {
                    iter.next_back();
                }
            },
            |actual, expected| {
                let current_iterator_values: Vec<bool> = expected.clone().collect();

                assert_eq!(
                    O::get_value(actual),
                    O::get_value(expected),
                    "Failed on op {} for new iter after consuming all from the end but 1 (left actual, right expected) ({current_iterator_values:?})",
                    O::NAME
                );
            },
        );

        setup_and_assert(
            |iter: &mut dyn SharedBetweenBitIteratorAndSliceIter| {
                while iter.next().is_some() {}
            },
            |actual, expected| {
                let current_iterator_values: Vec<bool> = expected.clone().collect();

                assert_eq!(
                    O::get_value(actual),
                    O::get_value(expected),
                    "Failed on op {} for new iter after consuming all from the start (left actual, right expected) ({current_iterator_values:?})",
                    O::NAME
                );
            },
        );

        setup_and_assert(
            |iter: &mut dyn SharedBetweenBitIteratorAndSliceIter| {
                while iter.next_back().is_some() {}
            },
            |actual, expected| {
                let current_iterator_values: Vec<bool> = expected.clone().collect();

                assert_eq!(
                    O::get_value(actual),
                    O::get_value(expected),
                    "Failed on op {} for new iter after consuming all from the end (left actual, right expected) ({current_iterator_values:?})",
                    O::NAME
                );
            },
        );
    }

    #[test]
    fn assert_bit_iterator_count() {
        struct CountOp;

        impl BitIteratorOp for CountOp {
            type Output = usize;
            const NAME: &'static str = "count";

            fn get_value<T: SharedBetweenBitIteratorAndSliceIter>(iter: T) -> Self::Output {
                iter.count()
            }
        }

        assert_bit_iterator_cases::<CountOp>()
    }

    #[test]
    fn assert_bit_iterator_last() {
        struct LastOp;

        impl BitIteratorOp for LastOp {
            type Output = Option<bool>;
            const NAME: &'static str = "last";

            fn get_value<T: SharedBetweenBitIteratorAndSliceIter>(iter: T) -> Self::Output {
                iter.last()
            }
        }

        assert_bit_iterator_cases::<LastOp>()
    }

    #[test]
    fn assert_bit_iterator_max() {
        struct MaxOp;

        impl BitIteratorOp for MaxOp {
            type Output = Option<bool>;
            const NAME: &'static str = "max";

            fn get_value<T: SharedBetweenBitIteratorAndSliceIter>(iter: T) -> Self::Output {
                iter.max()
            }
        }

        assert_bit_iterator_cases::<MaxOp>()
    }

    #[test]
    fn assert_bit_iterator_nth_0() {
        struct NthOp<const BACK: bool>;

        impl<const BACK: bool> BitIteratorOp for NthOp<BACK> {
            type Output = Option<bool>;
            const NAME: &'static str = if BACK { "nth_back(0)" } else { "nth(0)" };

            fn get_value<T: SharedBetweenBitIteratorAndSliceIter>(mut iter: T) -> Self::Output {
                if BACK { iter.nth_back(0) } else { iter.nth(0) }
            }
        }

        assert_bit_iterator_cases::<NthOp<false>>();
        assert_bit_iterator_cases::<NthOp<true>>();
    }

    #[test]
    fn assert_bit_iterator_nth_1() {
        struct NthOp<const BACK: bool>;

        impl<const BACK: bool> BitIteratorOp for NthOp<BACK> {
            type Output = Option<bool>;
            const NAME: &'static str = if BACK { "nth_back(1)" } else { "nth(1)" };

            fn get_value<T: SharedBetweenBitIteratorAndSliceIter>(mut iter: T) -> Self::Output {
                if BACK { iter.nth_back(1) } else { iter.nth(1) }
            }
        }

        assert_bit_iterator_cases::<NthOp<false>>();
        assert_bit_iterator_cases::<NthOp<true>>();
    }

    #[test]
    fn assert_bit_iterator_nth_after_end() {
        struct NthOp<const BACK: bool>;

        impl<const BACK: bool> BitIteratorOp for NthOp<BACK> {
            type Output = Option<bool>;
            const NAME: &'static str = if BACK {
                "nth_back(iter.len() + 1)"
            } else {
                "nth(iter.len() + 1)"
            };

            fn get_value<T: SharedBetweenBitIteratorAndSliceIter>(mut iter: T) -> Self::Output {
                if BACK {
                    iter.nth_back(iter.len() + 1)
                } else {
                    iter.nth(iter.len() + 1)
                }
            }
        }

        assert_bit_iterator_cases::<NthOp<false>>();
        assert_bit_iterator_cases::<NthOp<true>>();
    }

    #[test]
    fn assert_bit_iterator_nth_len() {
        struct NthOp<const BACK: bool>;

        impl<const BACK: bool> BitIteratorOp for NthOp<BACK> {
            type Output = Option<bool>;
            const NAME: &'static str = if BACK {
                "nth_back(iter.len())"
            } else {
                "nth(iter.len())"
            };

            fn get_value<T: SharedBetweenBitIteratorAndSliceIter>(mut iter: T) -> Self::Output {
                if BACK {
                    iter.nth_back(iter.len())
                } else {
                    iter.nth(iter.len())
                }
            }
        }

        assert_bit_iterator_cases::<NthOp<false>>();
        assert_bit_iterator_cases::<NthOp<true>>();
    }

    #[test]
    fn assert_bit_iterator_nth_last() {
        struct NthOp<const BACK: bool>;

        impl<const BACK: bool> BitIteratorOp for NthOp<BACK> {
            type Output = Option<bool>;
            const NAME: &'static str = if BACK {
                "nth_back(iter.len().saturating_sub(1))"
            } else {
                "nth(iter.len().saturating_sub(1))"
            };

            fn get_value<T: SharedBetweenBitIteratorAndSliceIter>(mut iter: T) -> Self::Output {
                if BACK {
                    iter.nth_back(iter.len().saturating_sub(1))
                } else {
                    iter.nth(iter.len().saturating_sub(1))
                }
            }
        }

        assert_bit_iterator_cases::<NthOp<false>>();
        assert_bit_iterator_cases::<NthOp<true>>();
    }

    #[test]
    fn assert_bit_iterator_nth_and_reuse() {
        setup_and_assert(
            |_| {},
            |actual, expected| {
                {
                    let mut actual = actual.clone();
                    let mut expected = expected.clone();
                    for _ in 0..expected.len() {
                        #[expect(clippy::iter_nth_zero)]
                        let actual_val = actual.nth(0);
                        #[expect(clippy::iter_nth_zero)]
                        let expected_val = expected.nth(0);
                        assert_eq!(actual_val, expected_val, "Failed on nth(0)");
                    }
                }

                {
                    let mut actual = actual.clone();
                    let mut expected = expected.clone();
                    for _ in 0..expected.len() {
                        let actual_val = actual.nth(1);
                        let expected_val = expected.nth(1);
                        assert_eq!(actual_val, expected_val, "Failed on nth(1)");
                    }
                }

                {
                    let mut actual = actual.clone();
                    let mut expected = expected.clone();
                    for _ in 0..expected.len() {
                        let actual_val = actual.nth(2);
                        let expected_val = expected.nth(2);
                        assert_eq!(actual_val, expected_val, "Failed on nth(2)");
                    }
                }
            },
        );
    }

    #[test]
    fn assert_bit_iterator_nth_back_and_reuse() {
        setup_and_assert(
            |_| {},
            |actual, expected| {
                {
                    let mut actual = actual.clone();
                    let mut expected = expected.clone();
                    for _ in 0..expected.len() {
                        let actual_val = actual.nth_back(0);
                        let expected_val = expected.nth_back(0);
                        assert_eq!(actual_val, expected_val, "Failed on nth_back(0)");
                    }
                }

                {
                    let mut actual = actual.clone();
                    let mut expected = expected.clone();
                    for _ in 0..expected.len() {
                        let actual_val = actual.nth_back(1);
                        let expected_val = expected.nth_back(1);
                        assert_eq!(actual_val, expected_val, "Failed on nth_back(1)");
                    }
                }

                {
                    let mut actual = actual.clone();
                    let mut expected = expected.clone();
                    for _ in 0..expected.len() {
                        let actual_val = actual.nth_back(2);
                        let expected_val = expected.nth_back(2);
                        assert_eq!(actual_val, expected_val, "Failed on nth_back(2)");
                    }
                }
            },
        );
    }

    /// Sliced buffers covering empty, sub-word, exact-word, and multi-word
    /// lengths at byte-aligned and unaligned offsets, with their bits.
    fn set_bit_counter_cases() -> Vec<(BooleanBuffer, Vec<bool>)> {
        let mut rng = StdRng::seed_from_u64(42);
        let mut cases = vec![];
        for len in [0, 1, 63, 64, 65, 127, 128, 129, 300] {
            for offset in [0, 1, 7, 8, 63, 64, 67] {
                for density in [0.0, 0.5, 1.0] {
                    let bits = (0..offset + len)
                        .map(|_| rng.random_bool(density))
                        .collect::<Vec<_>>();
                    let buffer = BooleanBuffer::from(bits.as_slice()).slice(offset, len);
                    cases.push((buffer, bits[offset..].to_vec()));
                }
            }
        }
        cases
    }

    fn count_set(bits: &[bool]) -> usize {
        bits.iter().filter(|&&b| b).count()
    }

    #[test]
    fn test_set_bit_counter_every_position() {
        for (buffer, bits) in set_bit_counter_cases() {
            let mut counter = buffer.set_bit_counter();
            for end in 0..=bits.len() {
                assert_eq!(
                    counter.count_before(end),
                    count_set(&bits[..end]),
                    "offset {} len {} end {end}",
                    buffer.offset(),
                    buffer.len()
                );
            }
        }
    }

    #[test]
    fn test_set_bit_counter_every_position_reversed() {
        for (buffer, bits) in set_bit_counter_cases() {
            let mut counter = buffer.set_bit_counter();
            for end in (0..=bits.len()).rev() {
                assert_eq!(
                    counter.count_before(end),
                    count_set(&bits[..end]),
                    "offset {} len {} end {end}",
                    buffer.offset(),
                    buffer.len()
                );
            }
        }
    }

    #[test]
    fn test_set_bit_counter_shuffled_ranges() {
        let mut rng = StdRng::seed_from_u64(42);
        for (buffer, bits) in set_bit_counter_cases() {
            let len = bits.len();
            let mut counter = buffer.set_bit_counter();
            for _ in 0..100 {
                let start = rng.random_range(0..=len);
                let end = rng.random_range(start..=len);
                assert_eq!(
                    counter.count_range(start..end),
                    count_set(&bits[start..end]),
                    "offset {} len {len} range {start}..{end}",
                    buffer.offset()
                );
            }
        }
    }

    #[test]
    fn test_set_bit_counter_ranges() {
        for (buffer, bits) in set_bit_counter_cases() {
            let len = bits.len();
            // Empty, contiguous, and gapped ranges, some spanning several words.
            let ranges = [
                (0, 0),
                (0, len / 3),
                (len / 3, len / 3),
                (len / 3, len / 2),
                (len / 2 + 1, len - len / 4),
                (len, len),
            ];
            let mut counter = buffer.set_bit_counter();
            for (start, end) in ranges {
                let (start, end) = (start.min(len), end.min(len));
                assert_eq!(
                    counter.count_range(start..end),
                    count_set(&bits[start..end]),
                    "offset {} len {len} range {start}..{end}",
                    buffer.offset()
                );
            }
        }
    }

    #[test]
    fn test_set_bit_counter_decreasing_positions() {
        let bits = (0..300).map(|i| i % 3 != 0).collect::<Vec<_>>();
        let buffer = BooleanBuffer::from(bits.as_slice()).slice(5, 290);
        let bits = &bits[5..];
        let mut counter = buffer.set_bit_counter();
        // Back to an earlier word, back within the current word, then forward.
        for end in [290, 130, 10, 129, 128, 70, 64, 0, 200, 290] {
            assert_eq!(
                counter.count_before(end),
                count_set(&bits[..end]),
                "end {end}"
            );
        }
        assert_eq!(counter.count_range(10..20), count_set(&bits[10..20]));
    }

    #[test]
    fn test_set_bit_counter_new() {
        // Bits 3..9 of 0b1011_0101, 0b0000_0001 are 0, 1, 1, 0, 1, 1.
        let mut counter = SetBitCounter::new(&[0b1011_0101, 0b0000_0001], 3, 6);
        assert_eq!(counter.count_before(0), 0);
        assert_eq!(counter.count_before(3), 2);
        assert_eq!(counter.count_before(6), 4);
    }

    #[test]
    #[should_panic(expected = "position 4 out of bounds for length 3")]
    fn test_set_bit_counter_out_of_bounds() {
        let buffer = BooleanBuffer::from(&[true, false, true][..]);
        buffer.set_bit_counter().count_before(4);
    }

    #[test]
    #[should_panic(expected = "position 1 out of bounds for length 0")]
    fn test_set_bit_counter_empty_out_of_bounds() {
        BooleanBuffer::new_unset(0)
            .set_bit_counter()
            .count_before(1);
    }

    #[test]
    #[should_panic(expected = "range start 3 is greater than end 2")]
    #[expect(clippy::reversed_empty_ranges)]
    fn test_set_bit_counter_reversed_range() {
        let buffer = BooleanBuffer::new_set(10);
        buffer.set_bit_counter().count_range(3..2);
    }

    #[test]
    #[should_panic(expected = "offset + len out of bounds")]
    fn test_set_bit_counter_new_buffer_too_short() {
        SetBitCounter::new(&[0xFF], 3, 6);
    }
}
