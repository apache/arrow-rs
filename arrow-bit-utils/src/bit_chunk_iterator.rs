// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Types for iterating over bitmasks in 64-bit chunks

use std::fmt::Debug;

/// Iterates over an arbitrarily aligned byte buffer
///
/// Yields an iterator of aligned u64, along with the leading and trailing
/// u64 necessary to align the buffer to a 8-byte boundary
///
/// This is unlike [`BitChunkIterator`] which only exposes a trailing u64,
/// and consequently has to perform more work for each read
#[derive(Debug)]
pub struct UnalignedBitChunk<'a> {
    lead_padding: usize,
    trailing_padding: usize,

    prefix: Option<u64>,
    chunks: &'a [u64],
    suffix: Option<u64>,
}

impl<'a> UnalignedBitChunk<'a> {
    /// Create from a byte array, offset and length in bits
    pub fn new(buffer: &'a [u8], offset: usize, len: usize) -> Self {
        if len == 0 {
            return Self {
                lead_padding: 0,
                trailing_padding: 0,
                prefix: None,
                chunks: &[],
                suffix: None,
            };
        }

        let byte_offset = offset / 8;
        let offset_padding = offset % 8;

        let bytes_len = (len + offset_padding).div_ceil(8);
        let buffer = &buffer[byte_offset..byte_offset + bytes_len];

        let prefix_mask = compute_prefix_mask(offset_padding);

        // If less than 8 bytes, read into prefix
        if buffer.len() <= 8 {
            let (suffix_mask, trailing_padding) = compute_suffix_mask(len, offset_padding);
            let prefix = read_u64(buffer) & suffix_mask & prefix_mask;

            return Self {
                lead_padding: offset_padding,
                trailing_padding,
                prefix: Some(prefix),
                chunks: &[],
                suffix: None,
            };
        }

        // If less than 16 bytes, read into prefix and suffix
        if buffer.len() <= 16 {
            let (suffix_mask, trailing_padding) = compute_suffix_mask(len, offset_padding);
            let prefix = read_u64(&buffer[..8]) & prefix_mask;
            let suffix = read_u64(&buffer[8..]) & suffix_mask;

            return Self {
                lead_padding: offset_padding,
                trailing_padding,
                prefix: Some(prefix),
                chunks: &[],
                suffix: Some(suffix),
            };
        }

        // Read into prefix and suffix as needed
        // Safety: u64 has no invalid bit patterns so reinterpreting initialized u8 bytes as u64 is sound.
        let (prefix, mut chunks, suffix) = unsafe { buffer.align_to::<u64>() };
        assert!(
            prefix.len() < 8 && suffix.len() < 8,
            "align_to did not return largest possible aligned slice"
        );

        let (alignment_padding, prefix) = match (offset_padding, prefix.is_empty()) {
            (0, true) => (0, None),
            (_, true) => {
                // The masks assume the first byte is the least significant, as `read_u64` does
                let prefix = chunks[0].to_le() & prefix_mask;
                chunks = &chunks[1..];
                (0, Some(prefix))
            }
            (_, false) => {
                let alignment_padding = (8 - prefix.len()) * 8;

                let prefix = (read_u64(prefix) & prefix_mask) << alignment_padding;
                (alignment_padding, Some(prefix))
            }
        };

        let lead_padding = offset_padding + alignment_padding;
        let (suffix_mask, trailing_padding) = compute_suffix_mask(len, lead_padding);

        let suffix = match (trailing_padding, suffix.is_empty()) {
            (0, _) => None,
            (_, true) => {
                let suffix = chunks[chunks.len() - 1].to_le() & suffix_mask;
                chunks = &chunks[..chunks.len() - 1];
                Some(suffix)
            }
            (_, false) => Some(read_u64(suffix) & suffix_mask),
        };

        Self {
            lead_padding,
            trailing_padding,
            prefix,
            chunks,
            suffix,
        }
    }

    /// Returns the number of leading padding bits
    pub fn lead_padding(&self) -> usize {
        self.lead_padding
    }

    /// Returns the number of trailing padding bits
    pub fn trailing_padding(&self) -> usize {
        self.trailing_padding
    }

    /// Returns the prefix, if any
    pub fn prefix(&self) -> Option<u64> {
        self.prefix
    }

    /// Returns the suffix, if any
    pub fn suffix(&self) -> Option<u64> {
        self.suffix
    }

    /// Returns reference to the chunks
    pub fn chunks(&self) -> &'a [u64] {
        self.chunks
    }

    /// Returns an iterator over the chunks
    #[inline]
    pub fn iter(&self) -> UnalignedBitChunkIterator<'a> {
        self.prefix
            .into_iter()
            .chain(self.chunks.iter().copied())
            .chain(self.suffix)
    }

    /// Counts the number of ones
    pub fn count_ones(&self) -> usize {
        let edges = self.prefix.into_iter().chain(self.suffix);
        edges.map(|x| x.count_ones() as usize).sum::<usize>() + count_ones_words(self.chunks)
    }
}

#[cfg(not(target_arch = "aarch64"))]
fn count_ones_words(words: &[u64]) -> usize {
    words.iter().map(|x| x.count_ones() as usize).sum()
}

/// Summing four byte popcounts in `u8` lanes before widening lets LLVM emit one
/// widening per 64-byte block. A `u64::count_ones` sum widens every 16 bytes. On x86
/// the `u64` sum measured faster (#11776), so this is only used on aarch64.
#[cfg(target_arch = "aarch64")]
fn count_ones_words(words: &[u64]) -> usize {
    // A block is 8 words (64 bytes), the unit that is widened once.
    let (blocks, tail) = words.as_chunks::<8>();
    let mut total = 0;
    // `lane_counts` counts in u16 lanes so that one widening per block suffices. Each
    // lane gains at most 32 (four bytes of eight bits) per block, so flush the lanes
    // (add them into `total` and reset them) before they can overflow.
    const BLOCKS_PER_FLUSH: usize = (u16::MAX / 32) as usize;
    for flush_group in blocks.chunks(BLOCKS_PER_FLUSH) {
        let mut lane_counts = [0u16; 16];
        for block in flush_group {
            let bytes = block.map(u64::to_ne_bytes);
            let bytes = bytes.as_flattened();
            // Lane `lane` sums byte `lane` of each of the block's four 16-byte vectors.
            for lane in 0..16 {
                let count = bytes[lane].count_ones() as u8
                    + bytes[16 + lane].count_ones() as u8
                    + bytes[32 + lane].count_ones() as u8
                    + bytes[48 + lane].count_ones() as u8;
                lane_counts[lane] += count as u16;
            }
        }
        total += lane_counts.iter().copied().map(usize::from).sum::<usize>();
    }
    // Counting the tail in words avoids widening each byte popcount to u64.
    total + tail.iter().map(|w| w.count_ones() as usize).sum::<usize>()
}

impl<'a> IntoIterator for &UnalignedBitChunk<'a> {
    type Item = u64;
    type IntoIter = UnalignedBitChunkIterator<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Iterator over an [`UnalignedBitChunk`]
pub type UnalignedBitChunkIterator<'a> = std::iter::Chain<
    std::iter::Chain<std::option::IntoIter<u64>, std::iter::Copied<std::slice::Iter<'a, u64>>>,
    std::option::IntoIter<u64>,
>;

/// Reads up to 8 bytes as a little-endian `u64`, padded with zeros
#[inline]
fn read_u64(input: &[u8]) -> u64 {
    let len = input.len().min(8);
    let mut buf = [0_u8; 8];
    buf[..len].copy_from_slice(input);
    u64::from_le_bytes(buf)
}

#[inline]
fn compute_prefix_mask(lead_padding: usize) -> u64 {
    !((1 << lead_padding) - 1)
}

#[inline]
fn compute_suffix_mask(len: usize, lead_padding: usize) -> (u64, usize) {
    let trailing_bits = (len + lead_padding) % 64;

    if trailing_bits == 0 {
        return (u64::MAX, 0);
    }

    let trailing_padding = 64 - trailing_bits;
    let suffix_mask = (1 << trailing_bits) - 1;
    (suffix_mask, trailing_padding)
}

/// Iterates over an arbitrarily aligned byte buffer 64 bits at a time
///
/// [`Self::iter`] yields complete words in either direction, with the first
/// bit of each word in its least significant position. [`Self::remainder_bits`]
/// returns the final partial word, or zero if there is none.
///
/// # Example
///
/// Find the last set bit in a slice by checking the remainder first, then
/// scanning complete words from the back.
///
/// ```
/// # use arrow_bit_utils::bit_chunk_iterator::BitChunks;
/// let mut buffer = [0_u8; 17];
/// buffer[9] = 0b0010_0000;
/// let chunks = BitChunks::new(&buffer, 3, 130);
/// let last = chunks.iter().enumerate()
///     .chain([(chunks.chunk_len(), chunks.remainder_bits())])
///     .rev()
///     .find(|&(_, word)| word != 0)
///     .map(|(i, word)| i * 64 + (63 - word.leading_zeros() as usize));
/// assert_eq!(last, Some(74));
/// ```
#[derive(Debug)]
pub struct BitChunks<'a> {
    buffer: &'a [u8],
    /// offset inside a byte, guaranteed to be between 0 and 7 (inclusive)
    bit_offset: usize,
    /// number of complete u64 chunks
    chunk_len: usize,
    /// number of remaining bits, guaranteed to be between 0 and 63 (inclusive)
    remainder_len: usize,
}

impl<'a> BitChunks<'a> {
    /// Create a new [`BitChunks`] from a byte array, and an offset and length in bits
    #[inline]
    pub fn new(buffer: &'a [u8], offset: usize, len: usize) -> Self {
        let end = offset.checked_add(len).expect("offset + len out of bounds");
        assert!(
            end.div_ceil(8) <= buffer.len(),
            "offset + len out of bounds"
        );

        let byte_offset = offset / 8;
        let bit_offset = offset % 8;

        // number of complete u64 chunks
        let chunk_len = len / 64;
        // number of remaining bits
        let remainder_len = len % 64;

        BitChunks::<'a> {
            buffer: &buffer[byte_offset..],
            bit_offset,
            chunk_len,
            remainder_len,
        }
    }
}

/// Iterator over chunks of 64 bits represented as an u64
#[derive(Debug)]
pub struct BitChunkIterator<'a> {
    buffer: &'a [u8],
    bit_offset: usize,
    // The remaining complete chunks are index..chunk_len.
    chunk_len: usize,
    index: usize,
}

impl<'a> BitChunks<'a> {
    /// Returns the number of remaining bits, guaranteed to be between 0 and 63 (inclusive)
    #[inline]
    pub const fn remainder_len(&self) -> usize {
        self.remainder_len
    }

    /// Returns the number of `u64` chunks
    #[inline]
    pub const fn chunk_len(&self) -> usize {
        self.chunk_len
    }

    /// Returns the bitmask of remaining bits
    #[inline]
    pub fn remainder_bits(&self) -> u64 {
        let bit_len = self.remainder_len;
        if bit_len == 0 {
            0
        } else {
            let bit_offset = self.bit_offset;
            // number of bytes to read
            // might be one more than sizeof(u64) if the offset is in the middle of a byte
            let byte_len = (bit_len + bit_offset).div_ceil(8);
            // pointer to remainder bytes after all complete chunks
            // Safety: the buffer contains `chunk_len * 8 + (remainder_len + bit_offset).div_ceil(8)`
            // bytes, so offsetting by `chunk_len * 8` and reading `byte_len` bytes is in-bounds.
            let base = unsafe {
                self.buffer
                    .as_ptr()
                    .add(self.chunk_len * std::mem::size_of::<u64>())
            };

            let mut bits = unsafe { std::ptr::read(base) } as u64 >> bit_offset;
            for i in 1..byte_len {
                let byte = unsafe { std::ptr::read(base.add(i)) };
                bits |= (byte as u64) << (i * 8 - bit_offset);
            }

            bits & ((1 << bit_len) - 1)
        }
    }

    /// Return the number of `u64` that are needed to represent all bits
    /// (including remainder).
    ///
    /// This is equal to `chunk_len + 1` if there is a remainder,
    /// otherwise it is equal to `chunk_len`.
    #[inline]
    pub fn num_u64s(&self) -> usize {
        if self.remainder_len == 0 {
            self.chunk_len
        } else {
            self.chunk_len + 1
        }
    }

    /// Return the number of *bytes* that are needed to represent all bits
    /// (including remainder).
    #[inline]
    pub fn num_bytes(&self) -> usize {
        (self.chunk_len * 64 + self.remainder_len).div_ceil(8)
    }

    /// Returns the `index`th complete chunk of 64 bits, the value
    /// [`Self::iter`] yields at that position
    ///
    /// # Panics
    ///
    /// Panics if `index >= self.chunk_len()`
    ///
    /// # Example
    ///
    /// ```
    /// # use arrow_bit_utils::bit_chunk_iterator::BitChunks;
    /// let buffer: Vec<u8> = (0..17).collect();
    /// // Start at bit 8, so chunk 1 holds bytes 9 through 16
    /// let chunks = BitChunks::new(&buffer, 8, 128);
    /// assert_eq!(chunks.chunk_len(), 2);
    /// assert_eq!(chunks.chunk(1), 0x100f0e0d0c0b0a09);
    /// assert_eq!(chunks.iter().nth(1), Some(chunks.chunk(1)));
    /// ```
    #[inline]
    pub fn chunk(&self, index: usize) -> u64 {
        assert!(index < self.chunk_len, "chunk index out of bounds");
        // Safety: `index < chunk_len`, and the constructor checked the buffer
        // covers every complete chunk plus the remainder byte
        unsafe { read_chunk(self.buffer, self.bit_offset, index) }
    }

    /// Returns an iterator over chunks of 64 bits represented as an `u64`
    #[inline]
    pub const fn iter(&self) -> BitChunkIterator<'a> {
        BitChunkIterator::<'a> {
            buffer: self.buffer,
            bit_offset: self.bit_offset,
            chunk_len: self.chunk_len,
            index: 0,
        }
    }

    /// Returns an iterator over chunks of 64 bits, with the remaining bits zero padded to 64-bits
    #[inline]
    pub fn iter_padded(&self) -> impl Iterator<Item = u64> + 'a {
        self.iter().chain(std::iter::once(self.remainder_bits()))
    }
}

impl<'a> IntoIterator for BitChunks<'a> {
    type Item = u64;
    type IntoIter = BitChunkIterator<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a> IntoIterator for &BitChunks<'a> {
    type Item = u64;
    type IntoIter = BitChunkIterator<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Reads the `index`th complete 64-bit chunk of `buffer`, whose bits start
/// at `bit_offset` (in `0..8`)
///
/// # Safety
///
/// `index` must be less than the number of complete chunks, so that the
/// buffer holds at least `index * 8 + 8` bytes, plus one more byte when
/// `bit_offset != 0` (the remainder byte the constructor guarantees)
#[inline]
unsafe fn read_chunk(buffer: &[u8], bit_offset: usize, index: usize) -> u64 {
    debug_assert!(bit_offset < 8);
    debug_assert!(buffer.len() >= index * 8 + 8 + usize::from(bit_offset != 0));
    // cast to *const u64 should be fine since we are using read_unaligned below
    #[expect(clippy::cast_ptr_alignment)]
    let raw_data = buffer.as_ptr().cast::<u64>();

    // bit-packed buffers are stored starting with the least-significant byte first
    // so when reading as u64 on a big-endian machine, the bytes need to be swapped
    // Safety: the caller guarantees `raw_data.add(index)` is in bounds;
    // `read_unaligned` handles any pointer alignment.
    let current = unsafe { std::ptr::read_unaligned(raw_data.add(index)).to_le() };

    if bit_offset == 0 {
        current
    } else {
        // the constructor ensures that bit_offset is in 0..8
        // that means we need to read at most one additional byte to fill in the high bits
        // Safety: the caller guarantees the byte at `index + 1` is in bounds
        let next = unsafe { std::ptr::read_unaligned(raw_data.add(index + 1).cast::<u8>()) as u64 };

        (current >> bit_offset) | (next << (64 - bit_offset))
    }
}

impl Iterator for BitChunkIterator<'_> {
    type Item = u64;

    #[inline]
    fn next(&mut self) -> Option<u64> {
        let index = self.index;
        if index >= self.chunk_len {
            return None;
        }

        // Safety: `index < self.chunk_len`, and the constructor checked the
        // buffer covers every complete chunk plus the remainder byte
        let combined = unsafe { read_chunk(self.buffer, self.bit_offset, index) };

        self.index = index + 1;

        Some(combined)
    }

    #[inline]
    fn nth(&mut self, n: usize) -> Option<u64> {
        self.index = self.index.saturating_add(n).min(self.chunk_len);
        self.next()
    }

    #[inline]
    fn fold<B, F>(mut self, mut acc: B, mut f: F) -> B
    where
        F: FnMut(B, u64) -> B,
    {
        let shift = self.bit_offset;
        if shift == 0 || self.index == self.chunk_len {
            for word in self {
                acc = f(acc, word);
            }
            return acc;
        }
        // A shifted final word needs only one more byte. Carry each full
        // word into the next iteration instead of loading that byte twice.
        let tail = self.buffer[self.chunk_len * 8] as u64;
        self.bit_offset = 0;
        let mut low = self.next().unwrap();
        for high in self {
            acc = f(acc, (low >> shift) | (high << (64 - shift)));
            low = high;
        }
        f(acc, (low >> shift) | (tail << (64 - shift)))
    }

    #[inline]
    fn last(mut self) -> Option<u64> {
        self.next_back()
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        (
            self.chunk_len - self.index,
            Some(self.chunk_len - self.index),
        )
    }
}

impl DoubleEndedIterator for BitChunkIterator<'_> {
    #[inline]
    fn next_back(&mut self) -> Option<u64> {
        if self.index >= self.chunk_len {
            return None;
        }

        self.chunk_len -= 1;
        // Safety: the new end is below the original chunk count, so the
        // constructor guaranteed all eight bytes and any extra offset byte.
        Some(unsafe { read_chunk(self.buffer, self.bit_offset, self.chunk_len) })
    }

    #[inline]
    fn nth_back(&mut self, n: usize) -> Option<u64> {
        self.chunk_len = self.chunk_len.saturating_sub(n).max(self.index);
        self.next_back()
    }
    #[inline]
    fn rfold<B, F>(mut self, init: B, mut f: F) -> B
    where
        F: FnMut(B, u64) -> B,
    {
        let shift = self.bit_offset;
        if shift == 0 || self.index == self.chunk_len {
            let mut acc = init;
            while let Some(word) = self.next_back() {
                acc = f(acc, word);
            }
            return acc;
        }

        // Only the low byte of the following word contributes. The constructor
        // guarantees this extra byte for every nonempty shifted range.
        let mut high = self.buffer[self.chunk_len * 8] as u64;
        self.bit_offset = 0;
        let mut acc = init;
        while let Some(low) = self.next_back() {
            acc = f(acc, (low >> shift) | (high << (64 - shift)));
            high = low;
        }
        acc
    }
}

impl std::iter::FusedIterator for BitChunkIterator<'_> {}

impl ExactSizeIterator for BitChunkIterator<'_> {
    #[inline]
    fn len(&self) -> usize {
        self.chunk_len - self.index
    }
}

#[cfg(test)]
mod tests {
    use rand::distr::uniform::UniformSampler;
    use rand::distr::uniform::UniformUsize;
    use rand::prelude::*;
    use rand::rng;

    use super::*;

    /// Copies `bytes` to a `u64`-aligned address and returns the storage and the
    /// index of the copy's first byte. `UnalignedBitChunk::new` splits its input
    /// at `u64` boundaries, so the address decides its prefix, chunks, and suffix.
    fn aligned_copy(bytes: &[u8]) -> (Vec<u8>, usize) {
        const ALIGN: usize = align_of::<u64>();
        let mut storage: Vec<u8> = Vec::with_capacity(bytes.len() + ALIGN - 1);
        let start = storage.as_ptr().addr().wrapping_neg() % ALIGN;
        storage.resize(start, 0);
        // Within capacity, so the storage is not reallocated away from `start`
        storage.extend_from_slice(bytes);
        (storage, start)
    }

    fn get_bit(bytes: &[u8], i: usize) -> bool {
        bytes[i / 8] & (1 << (i % 8)) != 0
    }

    fn pack_bits(bools: &[bool]) -> Vec<u8> {
        let mut bytes = vec![0; bools.len().div_ceil(8)];
        for (i, &b) in bools.iter().enumerate() {
            bytes[i / 8] |= u8::from(b) << (i % 8);
        }
        bytes
    }

    #[test]
    fn test_iter_aligned() {
        let input: &[u8] = &[0, 1, 2, 3, 4, 5, 6, 7];

        let bitchunks = BitChunks::new(input, 0, 64);
        let result = bitchunks.into_iter().collect::<Vec<_>>();

        assert_eq!(vec![0x0706050403020100], result);
    }

    #[test]
    fn test_iter_unaligned() {
        let input: &[u8] = &[
            0b00000000, 0b00000001, 0b00000010, 0b00000100, 0b00001000, 0b00010000, 0b00100000,
            0b01000000, 0b11111111,
        ];

        let bitchunks = BitChunks::new(input, 4, 64);

        assert_eq!(0, bitchunks.remainder_len());
        assert_eq!(0, bitchunks.remainder_bits());

        let result = bitchunks.into_iter().collect::<Vec<_>>();

        assert_eq!(
            vec![0b1111010000000010000000010000000010000000010000000010000000010000],
            result
        );
    }

    #[test]
    fn test_iter_unaligned_remainder_1_byte() {
        let input: &[u8] = &[
            0b00000000, 0b00000001, 0b00000010, 0b00000100, 0b00001000, 0b00010000, 0b00100000,
            0b01000000, 0b11111111,
        ];

        let bitchunks = BitChunks::new(input, 4, 66);

        assert_eq!(2, bitchunks.remainder_len());
        assert_eq!(0b00000011, bitchunks.remainder_bits());

        let result = bitchunks.into_iter().collect::<Vec<_>>();

        assert_eq!(
            vec![0b1111010000000010000000010000000010000000010000000010000000010000],
            result
        );
    }

    #[test]
    fn test_iter_unaligned_remainder_bits_across_bytes() {
        let input: &[u8] = &[0b00111111, 0b11111100];

        // remainder contains bits from both bytes
        // result should be the highest 2 bits from first byte followed by lowest 5 bits of second bytes
        let bitchunks = BitChunks::new(input, 6, 7);

        assert_eq!(7, bitchunks.remainder_len());
        assert_eq!(0b1110000, bitchunks.remainder_bits());
    }

    #[test]
    fn test_iter_unaligned_remainder_bits_large() {
        let input: &[u8] = &[
            0b11111111, 0b00000000, 0b11111111, 0b00000000, 0b11111111, 0b00000000, 0b11111111,
            0b00000000, 0b11111111,
        ];

        let bitchunks = BitChunks::new(input, 2, 63);

        assert_eq!(63, bitchunks.remainder_len());
        assert_eq!(
            0b100_0000_0011_1111_1100_0000_0011_1111_1100_0000_0011_1111_1100_0000_0011_1111,
            bitchunks.remainder_bits()
        );
    }

    #[test]
    fn test_chunk_aligned() {
        let input: Vec<u8> = (0..24).collect();

        let bitchunks = BitChunks::new(&input, 0, 24 * 8);
        assert_eq!(3, bitchunks.chunk_len());
        assert_eq!(0x0706050403020100, bitchunks.chunk(0));
        assert_eq!(0x0f0e0d0c0b0a0908, bitchunks.chunk(1));
        assert_eq!(0x1716151413121110, bitchunks.chunk(2));
    }

    #[test]
    fn test_chunk_matches_iter() {
        // 26 bytes cover three complete chunks at every offset below, with
        // the last one needing the byte after its eight when the bit offset
        // is not zero
        let input: Vec<u8> = (0..26_u8).map(|i| i.wrapping_mul(13)).collect();

        // Bit offsets within a byte and across one, lengths ending on and
        // off a word boundary
        for offset in (0..8).chain([8, 13]) {
            for len in [64, 65, 128, 130, 191, 192] {
                let bitchunks = BitChunks::new(&input, offset, len);
                assert_eq!(len / 64, bitchunks.chunk_len());
                for index in 0..bitchunks.chunk_len() {
                    assert_eq!(
                        bitchunks.iter().nth(index),
                        Some(bitchunks.chunk(index)),
                        "offset {offset} len {len} chunk {index}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_bit_chunk_iterator_reverse() {
        #[cfg(not(miri))]
        let cases = (0..128, 0..=260_usize);
        #[cfg(miri)]
        let cases = (
            0..16,
            [
                0_usize, 1, 7, 8, 63, 64, 65, 127, 128, 129, 191, 192, 255, 256, 260,
            ],
        );
        for offset in cases.0 {
            for len in cases.1.clone() {
                // Allocate exactly enough bytes, including any shared boundary byte.
                let input: Vec<_> = (0..(offset + len).div_ceil(8))
                    .map(|i| (i as u8).wrapping_mul(37))
                    .collect();
                let chunks = BitChunks::new(&input, offset, len);
                let words: Vec<_> = chunks.iter().collect();
                assert_eq!(words.len(), len / 64);
                assert!(chunks.iter().rev().eq(words.iter().rev().copied()));

                let mut iter = chunks.iter();
                let mut expected = words.iter().copied();
                assert_eq!(iter.next(), expected.next());
                assert_eq!(iter.nth_back(1), expected.nth_back(1));
                assert_eq!(iter.last(), expected.next_back());
                let mut iter = chunks.iter();
                iter.next_back();
                assert_eq!(
                    iter.nth(1),
                    words[..words.len().saturating_sub(1)].get(1).copied()
                );
                let mix = |a: u64, w| a.rotate_left(7) ^ w;
                assert_eq!(
                    chunks.iter().fold(0, mix),
                    words.iter().copied().fold(0, mix)
                );
                assert_eq!(
                    chunks.iter().rfold(0, mix),
                    words.iter().copied().rfold(0, mix)
                );

                // Each bit chooses which end to consume at that step.
                #[cfg(not(miri))]
                let schedules = 0..1 << words.len();
                #[cfg(miri)]
                let schedules = [0b0101, 0b1010];
                for schedule in schedules {
                    let mut iter = (&chunks).into_iter();
                    let mut expected = words.iter().copied();
                    for step in 0..words.len() {
                        assert_eq!(iter.len(), expected.len());
                        assert_eq!(iter.size_hint(), expected.size_hint());
                        if schedule & (1 << step) == 0 {
                            assert_eq!(iter.next(), expected.next());
                        } else {
                            assert_eq!(iter.next_back(), expected.next_back());
                        }
                    }
                    assert_eq!(iter.len(), 0);
                    assert_eq!(iter.size_hint(), (0, Some(0)));
                    assert_eq!(iter.next_back(), None);
                    assert_eq!(iter.next(), None);
                    assert_eq!(iter.next_back(), None);
                }

                let last = chunks
                    .iter()
                    .enumerate()
                    .chain([(chunks.chunk_len(), chunks.remainder_bits())])
                    .rev()
                    .find(|&(_, word)| word != 0)
                    .map(|(i, word)| i * 64 + (63 - word.leading_zeros() as usize));
                assert_eq!(last, (0..len).rfind(|&i| get_bit(&input, offset + i)));
            }
        }
    }

    #[test]
    fn test_bit_chunk_iterator_skip_from_both_ends() {
        let input: Vec<_> = (0..33).collect();
        let chunks = BitChunks::new(&input, 7, 256);
        let expected = chunks.chunk(2);
        let mut iter = chunks.into_iter();
        assert_eq!(iter.nth_back(1), Some(expected));
        assert_eq!(iter.len(), 2);
        assert_eq!(iter.nth(usize::MAX), None);
        assert_eq!(iter.next_back(), None);
        assert_eq!(iter.len(), 0);

        let mut iter = BitChunks::new(&input, 7, 256).into_iter();
        iter.next();
        assert_eq!(iter.nth_back(usize::MAX), None);
        assert_eq!(iter.next(), None);
        assert_eq!(iter.len(), 0);
    }

    #[test]
    fn test_bit_chunk_iterator_nth() {
        let input: Vec<u8> = (0..26_u8).map(|i| i.wrapping_mul(13)).collect();
        for offset in [0, 3] {
            let chunks = BitChunks::new(&input, offset, 192);
            let all: Vec<u64> = chunks.iter().collect();
            // From every position, skip to every chunk and one past the end
            for start in 0..=all.len() {
                for n in 0..=all.len() + 1 {
                    let mut iter = chunks.iter();
                    iter.by_ref().take(start).for_each(drop);
                    assert_eq!(iter.nth(n), all.get(start + n).copied());
                    assert_eq!(iter.len(), all.len().saturating_sub(start + n + 1));
                    assert_eq!(iter.next(), all.get(start + n + 1).copied());
                }
            }
            let mut iter = chunks.iter();
            iter.next();
            assert_eq!(iter.nth(usize::MAX), None);
            assert_eq!(iter.len(), 0);
        }
    }

    #[test]
    #[should_panic(expected = "chunk index out of bounds")]
    fn test_chunk_out_of_bounds() {
        let input = vec![0xFF_u8; 16];
        let bitchunks = BitChunks::new(&input, 0, 128);
        assert_eq!(2, bitchunks.chunk_len());
        bitchunks.chunk(2);
    }

    #[test]
    #[should_panic(expected = "chunk index out of bounds")]
    fn test_chunk_out_of_bounds_no_complete_chunk() {
        let input = vec![0xFF_u8; 8];
        let bitchunks = BitChunks::new(&input, 1, 63);
        assert_eq!(0, bitchunks.chunk_len());
        bitchunks.chunk(0);
    }

    #[test]
    fn test_iter_remainder_out_of_bounds() {
        // allocating a full page should trigger a fault when reading out of bounds
        const ALLOC_SIZE: usize = 4 * 1024;
        let input = vec![0xFF_u8; ALLOC_SIZE];

        let bitchunks = BitChunks::new(&input, 57, ALLOC_SIZE * 8 - 57);

        assert_eq!(u64::MAX, bitchunks.iter().last().unwrap());
        assert!(bitchunks.iter().all(|word| word == u64::MAX));
        assert_eq!(bitchunks.iter().next_back(), Some(u64::MAX));
        assert_eq!(0x7F, bitchunks.remainder_bits());
    }

    #[test]
    #[should_panic(expected = "offset + len out of bounds")]
    fn test_out_of_bound_should_panic_length_is_more_than_buffer_length() {
        const ALLOC_SIZE: usize = 4 * 1024;
        let input = vec![0xFF_u8; ALLOC_SIZE];

        // We are reading more than exists in the buffer
        BitChunks::new(&input, 0, (ALLOC_SIZE + 1) * 8);
    }

    #[test]
    #[should_panic(expected = "offset + len out of bounds")]
    fn test_out_of_bound_should_panic_length_is_more_than_buffer_length_but_not_when_not_using_ceil()
     {
        const ALLOC_SIZE: usize = 4 * 1024;
        let input = vec![0xFF_u8; ALLOC_SIZE];

        // We are reading more than exists in the buffer
        BitChunks::new(&input, 0, (ALLOC_SIZE * 8) + 1);
    }

    #[test]
    #[should_panic(expected = "offset + len out of bounds")]
    fn test_out_of_bound_should_panic_when_offset_is_not_zero_and_length_is_the_entire_buffer_length()
     {
        const ALLOC_SIZE: usize = 4 * 1024;
        let input = vec![0xFF_u8; ALLOC_SIZE];

        // We are reading more than exists in the buffer
        BitChunks::new(&input, 8, ALLOC_SIZE * 8);
    }

    #[test]
    #[should_panic(expected = "offset + len out of bounds")]
    fn test_out_of_bound_should_panic_when_offset_is_not_zero_and_length_is_the_entire_buffer_length_with_ceil()
     {
        const ALLOC_SIZE: usize = 4 * 1024;
        let input = vec![0xFF_u8; ALLOC_SIZE];

        // We are reading more than exists in the buffer
        BitChunks::new(&input, 1, ALLOC_SIZE * 8);
    }

    #[test]
    #[should_panic(expected = "offset + len out of bounds")]
    fn test_out_of_bound_should_panic_when_offset_and_length_overflow() {
        let input = vec![0xFF_u8; 8];
        BitChunks::new(&input, 1, usize::MAX);
    }

    #[test]
    fn test_unaligned_bit_chunk_iterator() {
        let buffer = [0xFF; 5];
        let unaligned = UnalignedBitChunk::new(&buffer, 0, 40);

        assert!(unaligned.chunks().is_empty()); // Less than 128 elements
        assert_eq!(unaligned.lead_padding(), 0);
        assert_eq!(unaligned.trailing_padding(), 24);
        // 24x 1 bit then 40x 0 bits
        assert_eq!(
            unaligned.prefix(),
            Some(0b0000000000000000000000001111111111111111111111111111111111111111)
        );
        assert_eq!(unaligned.suffix(), None);

        let buffer = &buffer[1..];
        let unaligned = UnalignedBitChunk::new(buffer, 0, 32);

        assert!(unaligned.chunks().is_empty()); // Less than 128 elements
        assert_eq!(unaligned.lead_padding(), 0);
        assert_eq!(unaligned.trailing_padding(), 32);
        // 32x 1 bit then 32x 0 bits
        assert_eq!(
            unaligned.prefix(),
            Some(0b0000000000000000000000000000000011111111111111111111111111111111)
        );
        assert_eq!(unaligned.suffix(), None);

        let unaligned = UnalignedBitChunk::new(buffer, 5, 27);

        assert!(unaligned.chunks().is_empty()); // Less than 128 elements
        assert_eq!(unaligned.lead_padding(), 5); // 5 % 8 == 5
        assert_eq!(unaligned.trailing_padding(), 32);
        // 5x 0 bit, 27x 1 bit then 32x 0 bits
        assert_eq!(
            unaligned.prefix(),
            Some(0b0000000000000000000000000000000011111111111111111111111111100000)
        );
        assert_eq!(unaligned.suffix(), None);

        let unaligned = UnalignedBitChunk::new(buffer, 12, 20);

        assert!(unaligned.chunks().is_empty()); // Less than 128 elements
        assert_eq!(unaligned.lead_padding(), 4); // 12 % 8 == 4
        assert_eq!(unaligned.trailing_padding(), 40);
        // 4x 0 bit, 20x 1 bit then 40x 0 bits
        assert_eq!(
            unaligned.prefix(),
            Some(0b0000000000000000000000000000000000000000111111111111111111110000)
        );
        assert_eq!(unaligned.suffix(), None);

        let (storage, start) = aligned_copy(&[0xFF; 14]);
        let buffer = &storage[start..];

        // Verify buffer alignment
        let (prefix, aligned, suffix) = unsafe { buffer.align_to::<u64>() };
        assert_eq!(prefix.len(), 0);
        assert_eq!(aligned.len(), 1);
        assert_eq!(suffix.len(), 6);

        let unaligned = UnalignedBitChunk::new(buffer, 0, 112);

        assert!(unaligned.chunks().is_empty()); // Less than 128 elements
        assert_eq!(unaligned.lead_padding(), 0); // No offset and buffer aligned on 64-bit boundary
        assert_eq!(unaligned.trailing_padding(), 16);
        assert_eq!(unaligned.prefix(), Some(u64::MAX));
        assert_eq!(unaligned.suffix(), Some((1 << 48) - 1));

        let (storage, start) = aligned_copy(&[0xFF; 16]);
        let buffer = &storage[start..];

        // Verify buffer alignment
        let (prefix, aligned, suffix) = unsafe { buffer.align_to::<u64>() };
        assert_eq!(prefix.len(), 0);
        assert_eq!(aligned.len(), 2);
        assert_eq!(suffix.len(), 0);

        let unaligned = UnalignedBitChunk::new(buffer, 0, 128);

        assert_eq!(unaligned.prefix(), Some(u64::MAX));
        assert_eq!(unaligned.suffix(), Some(u64::MAX));
        assert!(unaligned.chunks().is_empty()); // Exactly 128 elements

        let (storage, start) = aligned_copy(&[0xFF; 64]);
        let buffer = &storage[start..];

        // Verify buffer alignment
        let (prefix, aligned, suffix) = unsafe { buffer.align_to::<u64>() };
        assert_eq!(prefix.len(), 0);
        assert_eq!(aligned.len(), 8);
        assert_eq!(suffix.len(), 0);

        let unaligned = UnalignedBitChunk::new(buffer, 0, 512);

        // Buffer is completely aligned and larger than 128 elements -> all in chunks array
        assert_eq!(unaligned.suffix(), None);
        assert_eq!(unaligned.prefix(), None);
        assert_eq!(unaligned.chunks(), [u64::MAX; 8].as_slice());
        assert_eq!(unaligned.lead_padding(), 0);
        assert_eq!(unaligned.trailing_padding(), 0);

        let buffer = &buffer[1..]; // Offset buffer 1 byte off 64-bit alignment

        // Verify buffer alignment
        let (prefix, aligned, suffix) = unsafe { buffer.align_to::<u64>() };
        assert_eq!(prefix.len(), 7);
        assert_eq!(aligned.len(), 7);
        assert_eq!(suffix.len(), 0);

        let unaligned = UnalignedBitChunk::new(buffer, 0, 504);

        // Need a prefix with 1 byte of lead padding to bring the buffer into alignment
        assert_eq!(unaligned.prefix(), Some(u64::MAX - 0xFF));
        assert_eq!(unaligned.suffix(), None);
        assert_eq!(unaligned.chunks(), [u64::MAX; 7].as_slice());
        assert_eq!(unaligned.lead_padding(), 8);
        assert_eq!(unaligned.trailing_padding(), 0);

        let unaligned = UnalignedBitChunk::new(buffer, 17, 300);

        // Out of 64-bit alignment by 8 bits from buffer, and 17 bits from provided offset
        //   => need 8 + 17 = 25 bits of lead padding + 39 bits in prefix
        //
        // This leaves 300 - 17 = 261 bits remaining
        //   => 4x 64-bit aligned 64-bit chunks + 5 remaining bits
        //   => trailing padding of 59 bits
        assert_eq!(unaligned.lead_padding(), 25);
        assert_eq!(unaligned.trailing_padding(), 59);
        assert_eq!(unaligned.prefix(), Some(u64::MAX - (1 << 25) + 1));
        assert_eq!(unaligned.suffix(), Some(0b11111));
        assert_eq!(unaligned.chunks(), [u64::MAX; 4].as_slice());

        let unaligned = UnalignedBitChunk::new(buffer, 17, 0);

        assert_eq!(unaligned.prefix(), None);
        assert_eq!(unaligned.suffix(), None);
        assert!(unaligned.chunks().is_empty());
        assert_eq!(unaligned.lead_padding(), 0);
        assert_eq!(unaligned.trailing_padding(), 0);

        let unaligned = UnalignedBitChunk::new(buffer, 17, 1);

        assert_eq!(unaligned.prefix(), Some(2));
        assert_eq!(unaligned.suffix(), None);
        assert!(unaligned.chunks().is_empty());
        assert_eq!(unaligned.lead_padding(), 1);
        assert_eq!(unaligned.trailing_padding(), 62);
    }

    #[test]
    fn test_unaligned_bit_chunk_count_ones() {
        // Sizes in bytes around the 64-byte block and the 2047-block flush in
        // `count_ones_words`. With all-ones input, this fails if the flush comes too
        // late and a u16 lane counter overflows. Random input (`None`) fails if a
        // lane counts the wrong bytes, which uniform input hides.
        // Keep the large counter flush cases in the native suite.
        #[cfg(miri)]
        let sizes = [0, 7, 8, 65];
        #[cfg(not(miri))]
        let sizes = [
            0, 1, 7, 8, 63, 64, 65, 72, 136, 131_008, 131_072, 131_136, 131_207,
        ];
        let mut rng = StdRng::seed_from_u64(42);
        for size in sizes {
            for byte in [Some(0xFF_u8), Some(0xA5), Some(0x00), None] {
                let bytes = match byte {
                    Some(byte) => vec![byte; size],
                    None => (0..size).map(|_| rng.random()).collect(),
                };
                let (storage, start) = aligned_copy(&bytes);
                let buffer = &storage[start..];
                let bits = size * 8;
                for offset in [0, 3.min(bits), 64.min(bits)] {
                    let len = bits - offset;
                    let unaligned = UnalignedBitChunk::new(buffer, offset, len);
                    let expected = (offset..bits).filter(|i| get_bit(buffer, *i)).count();
                    assert_eq!(
                        unaligned.count_ones(),
                        expected,
                        "{size} {byte:#x?} {offset}"
                    );
                }
            }
        }
    }

    #[test]
    fn fuzz_unaligned_bit_chunk_iterator() {
        let mut rng = rng();

        let uusize = UniformUsize::new(usize::MIN, usize::MAX).unwrap();
        for _ in 0..if cfg!(miri) { 4 } else { 100 } {
            let mask_len = rng.random_range(0..1024);
            let bools: Vec<_> = std::iter::from_fn(|| Some(rng.random()))
                .take(mask_len)
                .collect();

            let (storage, start) = aligned_copy(&pack_bits(&bools));
            let buffer = &storage[start..];

            let max_offset = 64.min(mask_len);
            let offset = uusize.sample(&mut rng).checked_rem(max_offset).unwrap_or(0);

            let max_truncate = 128.min(mask_len - offset);
            let truncate = uusize
                .sample(&mut rng)
                .checked_rem(max_truncate)
                .unwrap_or(0);

            let unaligned = UnalignedBitChunk::new(buffer, offset, mask_len - offset - truncate);

            let bool_slice = &bools[offset..mask_len - truncate];

            let count = unaligned.count_ones();
            let expected_count = bool_slice.iter().filter(|x| **x).count();

            assert_eq!(count, expected_count);

            let collected: Vec<u64> = unaligned.iter().collect();

            let get_bit = |idx: usize| -> bool {
                let padded_index = idx + unaligned.lead_padding();
                let byte_idx = padded_index / 64;
                let bit_idx = padded_index % 64;
                (collected[byte_idx] & (1 << bit_idx)) != 0
            };

            for (idx, b) in bool_slice.iter().enumerate() {
                assert_eq!(*b, get_bit(idx))
            }
        }
    }
}
