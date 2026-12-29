// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Split block bloom filters, as described in the [Parquet specification][parquet-bf-spec].
//!
//! [`Sbbf`] works on hashes and on the bytes of values. It does not depend on the
//! [`parquet`] crate, so it can be used outside of Parquet files. To read and write
//! the bloom filters of Parquet files, use [`parquet::bloom_filter`], which wraps
//! this crate and adds the file header, I/O, and the conversion of values to bytes.
//!
//! ```
//! # use parquet_bloom_filter::{Sbbf, SbbfError};
//! # fn main() -> Result<(), SbbfError> {
//! // Size the filter for 1000 distinct values and 1% false positives
//! let mut filter = Sbbf::new_with_ndv_fpp(1000, 0.01)?;
//!
//! // Insert the bytes of a value, which are hashed with xxHash64
//! filter.insert_bytes(b"hello");
//! assert!(filter.check_bytes(b"hello"));
//! assert!(!filter.check_bytes(b"world"));
//!
//! // Or insert a hash computed with any other hash function
//! let mut filter = Sbbf::new_with_ndv_fpp(1000, 0.01)?;
//! filter.insert_hash(0x0123_4567_89ab_cdef);
//! assert!(filter.check_hash(0x0123_4567_89ab_cdef));
//! # Ok(())
//! # }
//! ```
//!
//! # Feature Flags
//!
//! - `arrow`: adds `Sbbf::check_hashes`, which checks many hashes at once and
//!   returns an Arrow `BooleanBuffer`
//!
//! # Bloom Filter Size
//!
//! Parquet uses the [Split Block Bloom Filter][sbbf-paper] (SBBF) as its bloom filter
//! implementation. For each column upon which bloom filters are enabled, the offset and length of an SBBF
//! is stored in  the metadata for each row group in the parquet file. The size of each filter is
//! initialized using a calculation based on the desired number of distinct values (NDV) and false
//! positive probability (FPP). The FPP for a SBBF can be approximated as<sup>[1][bf-formulae]</sup>:
//!
//! ```text
//! f = (1 - e^(-k * n / m))^k
//! ```
//!
//! Where, `f` is the FPP, `k` the number of hash functions, `n` the NDV, and `m` the total number
//! of bits in the bloom filter. This can be re-arranged to determine the total number of bits
//! required to achieve a given FPP and NDV:
//!
//! ```text
//! m = -k * n / ln(1 - f^(1/k))
//! ```
//!
//! SBBFs use eight hash functions to cleanly fit in SIMD lanes<sup>[2][sbbf-paper]</sup>, therefore
//! `k` is set to 8. The SBBF will spread those `m` bits across a set of `b` blocks that
//! are each 256 bits, i.e., 32 bytes, in size. The number of blocks is chosen as:
//!
//! ```text
//! b = NP2(m/8) / 32
//! ```
//!
//! Where, `NP2` denotes *the next power of two*, and `m` is divided by 8 to be represented as bytes.
//!
//! Here is a table of calculated sizes for various FPP and NDV:
//!
//! | NDV       | FPP       | b       | Size (KB) |
//! |-----------|-----------|---------|-----------|
//! | 10,000    | 0.1       | 256     | 8         |
//! | 10,000    | 0.01      | 512     | 16        |
//! | 10,000    | 0.001     | 1,024   | 32        |
//! | 10,000    | 0.0001    | 1,024   | 32        |
//! | 100,000   | 0.1       | 4,096   | 128       |
//! | 100,000   | 0.01      | 4,096   | 128       |
//! | 100,000   | 0.001     | 8,192   | 256       |
//! | 100,000   | 0.0001    | 16,384  | 512       |
//! | 100,000   | 0.00001   | 16,384  | 512       |
//! | 1,000,000 | 0.1       | 32,768  | 1,024     |
//! | 1,000,000 | 0.01      | 65,536  | 2,048     |
//! | 1,000,000 | 0.001     | 65,536  | 2,048     |
//! | 1,000,000 | 0.0001    | 131,072 | 4,096     |
//! | 1,000,000 | 0.00001   | 131,072 | 4,096     |
//! | 1,000,000 | 0.000001  | 262,144 | 8,192     |
//!
//! # Structure: Filter → Blocks → Words → Bits
//!
//! An SBBF is an array of **blocks**. Each block is 256 bits (32 bytes),
//! divided into eight 32-bit **words**. A word is just a `u32` — an array of
//! 32 individual bits that can each be "set" (1) or "not set" (0).
//!
//! ```text
//!   Sbbf (the whole filter)
//!   ┌──────────┬──────────┬──────────┬─── ─── ──┬──────────┐
//!   │ Block 0  │ Block 1  │ Block 2  │   ...    │ Block N-1│
//!   └──────────┴──────────┴──────────┴─── ─── ──┴──────────┘
//!        │
//!        ▼
//!   One Block = 256 bits = 8 words
//!   ┌────────┬────────┬────────┬────────┬────────┬────────┬────────┬────────┐
//!   │ word 0 │ word 1 │ word 2 │ word 3 │ word 4 │ word 5 │ word 6 │ word 7 │
//!   │ (u32)  │ (u32)  │ (u32)  │ (u32)  │ (u32)  │ (u32)  │ (u32)  │ (u32)  │
//!   └────────┴────────┴────────┴────────┴────────┴────────┴────────┴────────┘
//!        │
//!        ▼
//!   One Word = 32 individual bits
//!   ┌─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┬─┐
//!   │0│0│1│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│0│  ← bit 29 is set
//!   └─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┴─┘
//! ```
//!
//! **Inserting** a value hashes it to a 64-bit number, then:
//!  1. The upper 32 bits pick which **block** (via `Sbbf::hash_to_block_index`).
//!  2. The lower 32 bits pick one bit position in each of the 8 **words** (via `Block::mask`).
//!     So each insert sets exactly **8 bits** (one per word) in a single block.
//!
//! **Checking** does the same two steps and returns `true` only if all 8 bits
//! are already set — meaning the value was *probably* inserted (or is a false
//! positive).
//!
//! # Bloom Filter Folding
//!
//! After inserting all values into a bloom filter it can be "folded" to minimize it's size.
//! See [`Sbbf::fold_to_target_fpp`] for details  on the algorithm and its mathematical basis.
//!
//! [`parquet`]: https://docs.rs/parquet/latest/parquet/
//! [`parquet::bloom_filter`]: https://docs.rs/parquet/latest/parquet/bloom_filter/
//! [parquet-bf-spec]: https://github.com/apache/parquet-format/blob/master/BloomFilter.md
//! [sbbf-paper]: https://arxiv.org/pdf/2101.01719
//! [bf-formulae]: http://tfk.mit.edu/pdf/bloom.pdf

#[cfg(feature = "arrow")]
use arrow_buffer::BooleanBuffer;
use std::fmt;
use std::io::{self, Write};
use twox_hash::XxHash64;

/// Salt as defined in the [spec](https://github.com/apache/parquet-format/blob/master/BloomFilter.md#technical-approach).
const SALT: [u32; 8] = [
    0x47b6137b_u32,
    0x44974d91_u32,
    0x8824ad5b_u32,
    0xa2b7289d_u32,
    0x705495c7_u32,
    0x2df1424b_u32,
    0x9efc4947_u32,
    0x5c6bfb31_u32,
];

/// A single 256-bit block, the basic unit of the Split Block Bloom Filter.
///
/// A block is eight contiguous 32-bit **words** (`[u32; 8]`).
/// Each word is an independent bit-array of 32 positions:
///
/// ```text
///   Block (256 bits total)
///   ┌────────┬────────┬────────┬────────┬────────┬────────┬────────┬────────┐
///   │ word 0 │ word 1 │ word 2 │ word 3 │ word 4 │ word 5 │ word 6 │ word 7 │
///   │ 32 bits│ 32 bits│ 32 bits│ 32 bits│ 32 bits│ 32 bits│ 32 bits│ 32 bits│
///   └────────┴────────┴────────┴────────┴────────┴────────┴────────┴────────┘
/// ```
///
/// When a value is inserted, [`Block::mask`] picks one bit in each word
/// (8 bits total), and those bits are OR'd in. When checking, we verify
/// all 8 bits are set.
#[derive(Debug, Copy, Clone)]
#[repr(transparent)]
struct Block([u32; 8]);
impl Block {
    const ZERO: Block = Block([0; 8]);

    /// Produce a block where each of the 8 words has exactly one bit set.
    ///
    /// For each word `i` the bit position is derived from `x`:
    ///
    /// ```text
    ///   y = (x wrapping* SALT[i]) >> 27   // top 5 bits → value in 0..31
    ///   word[i] = 1 << y                  // exactly one bit set per word
    /// ```
    ///
    /// Because only the top 5 bits survive the shift, each word picks one of
    /// 32 possible bit positions. The eight SALT constants spread the choices
    /// so different words usually light up different positions.
    ///
    /// Key property: the mask depends *only* on `x` (a u32) and the fixed
    /// SALT constants — it is independent of the filter size. This is why
    /// folding preserves bit patterns (see Lemma 2 in tests).
    fn mask(x: u32) -> Self {
        let mut result = [0_u32; 8];
        for i in 0..8 {
            let y = x.wrapping_mul(SALT[i]); // spread bits via multiply
            let y = y >> 27; // keep top 5 bits → 0..31
            result[i] = 1 << y; // set exactly that one bit
        }
        Self(result)
    }

    #[inline]
    #[cfg(not(target_endian = "little"))]
    fn to_ne_bytes(self) -> [u8; 32] {
        // SAFETY: [u32; 8] and [u8; 32] have the same size and neither has invalid bit patterns.
        unsafe { std::mem::transmute(self.0) }
    }

    #[inline]
    #[cfg(not(target_endian = "little"))]
    fn to_le_bytes(self) -> [u8; 32] {
        self.swap_bytes().to_ne_bytes()
    }

    #[inline]
    #[cfg(not(target_endian = "little"))]
    fn swap_bytes(mut self) -> Self {
        self.0.iter_mut().for_each(|x| *x = x.swap_bytes());
        self
    }

    /// OR the mask bits into this block (`block[i] |= mask[i]`).
    ///
    /// After insertion the 8 bits chosen by `mask(hash)` are guaranteed set;
    /// bits previously set by other hashes are preserved.
    fn insert(&mut self, hash: u32) {
        let mask = Self::mask(hash);
        for i in 0..8 {
            self[i] |= mask[i];
        }
    }

    /// Check membership: returns `true` when *every* bit from `mask(hash)` is
    /// already set in this block (`block[i] & mask[i] != 0` for all 8 words).
    ///
    /// A `true` result means "probably present" (other inserts may have set
    /// the same bits). A `false` is definitive — the value was never inserted.
    fn check(&self, hash: u32) -> bool {
        let mask = Self::mask(hash);
        for i in 0..8 {
            if self[i] & mask[i] == 0 {
                return false;
            }
        }
        true
    }
}

impl Block {
    /// Same result as [`Block::check`], but tests all 8 words without an early
    /// exit. This avoids a mispredicted branch when hits and misses are mixed
    /// or the filter is well filled. The early exit is faster when nearly
    /// every hash misses a sparse filter.
    #[cfg_attr(not(any(feature = "arrow", test)), expect(dead_code))]
    #[inline(always)]
    fn check_branch_free(&self, hash: u32) -> bool {
        let mut missing = 0u32;
        for (word, salt) in self.0.iter().zip(SALT) {
            let bit = 1u32 << (hash.wrapping_mul(salt) >> 27);
            missing |= !word & bit;
        }
        missing == 0
    }
}

impl std::ops::Index<usize> for Block {
    type Output = u32;

    #[inline]
    fn index(&self, index: usize) -> &Self::Output {
        self.0.index(index)
    }
}

impl std::ops::IndexMut<usize> for Block {
    #[inline]
    fn index_mut(&mut self, index: usize) -> &mut Self::Output {
        self.0.index_mut(index)
    }
}

impl std::ops::BitOr for Block {
    type Output = Self;

    #[inline]
    fn bitor(self, rhs: Self) -> Self {
        let mut result = [0u32; 8];
        for (i, item) in result.iter_mut().enumerate() {
            *item = self.0[i] | rhs.0[i];
        }
        Self(result)
    }
}

impl std::ops::BitOrAssign for Block {
    #[inline]
    fn bitor_assign(&mut self, rhs: Self) {
        for i in 0..8 {
            self.0[i] |= rhs.0[i];
        }
    }
}

impl Block {
    /// Count the total number of set bits across all 8 words.
    ///
    /// Computes popcount on each word separately and sums. Keeping the popcount
    /// separate from the OR allows the compiler to batch SIMD popcount instructions
    /// (e.g., `cnt.16b` on ARM NEON) instead of interleaving them with OR operations.
    #[inline]
    fn count_ones(self) -> u32 {
        // Written as a fold over the array so the compiler sees 8 independent
        // popcount operations it can vectorize into cnt.16b + horizontal sum.
        self.0.iter().map(|w| w.count_ones()).sum()
    }
}

/// A split block Bloom filter (SBBF).
///
/// An SBBF partitions its bit space into fixed-size 256-bit (32-byte) blocks, each fitting in a
/// single CPU cache line. Each block contains eight 32-bit words, aligned with SIMD lanes for
/// parallel bit manipulation. When checking membership, only one block is accessed per query,
/// eliminating the cache-miss penalty of standard Bloom filters.
///
/// ## Sizing and folding
///
/// Filters are initially sized for a maximum expected number of distinct values (NDV) via
/// [`Sbbf::new_with_ndv_fpp`]. After all values are inserted, the filter is compacted by
/// calling [`Sbbf::fold_to_target_fpp`], which folds the filter down to the smallest size
/// that still meets the target false positive probability.
#[derive(Debug, Clone)]
pub struct Sbbf(Vec<Block>);

/// The minimum number of bytes for a bloom filter bitset.
pub const BITSET_MIN_LENGTH: usize = 32;
/// The maximum number of bytes for a bloom filter bitset.
pub const BITSET_MAX_LENGTH: usize = 128 * 1024 * 1024;

#[inline]
fn optimal_num_of_bytes(num_bytes: usize) -> usize {
    let num_bytes = num_bytes.min(BITSET_MAX_LENGTH);
    let num_bytes = num_bytes.max(BITSET_MIN_LENGTH);
    num_bytes.next_power_of_two()
}

// see http://algo2.iti.kit.edu/documents/cacheefficientbloomfilters-jea.pdf
// given fpp = (1 - e^(-k * n / m)) ^ k
// we have m = - k * n / ln(1 - fpp ^ (1 / k))
// where k = number of hash functions, m = number of bits, n = number of distinct values
#[inline]
fn num_of_bits_from_ndv_fpp(ndv: u64, fpp: f64) -> usize {
    let num_bits = -8.0 * ndv as f64 / (1.0 - fpp.powf(1.0 / 8.0)).ln();
    num_bits as usize
}

impl Sbbf {
    /// Create a new [Sbbf] with given number of distinct values and false positive probability.
    /// Will return an error if `fpp` is greater than or equal to 1.0 or less than 0.0.
    pub fn new_with_ndv_fpp(ndv: u64, fpp: f64) -> Result<Self, SbbfError> {
        if !(0.0..1.0).contains(&fpp) {
            return Err(SbbfError::InvalidFpp(fpp));
        }
        let num_bits = num_of_bits_from_ndv_fpp(ndv, fpp);
        Ok(Self::new_with_num_of_bytes(num_bits / 8))
    }

    /// Create a new [Sbbf] with given number of bytes, the exact number of bytes will be adjusted
    /// to the next power of two bounded by [BITSET_MIN_LENGTH] and [BITSET_MAX_LENGTH].
    pub fn new_with_num_of_bytes(num_bytes: usize) -> Self {
        let num_bytes = optimal_num_of_bytes(num_bytes);
        assert_eq!(num_bytes % size_of::<Block>(), 0);
        let num_blocks = num_bytes / size_of::<Block>();
        let bitset = vec![Block::ZERO; num_blocks];
        Self(bitset)
    }

    /// Creates a new [Sbbf] from a raw bitset, as written by [`Self::write_bitset`].
    ///
    /// Trailing bytes that do not fill a 32-byte block are ignored, so fewer
    /// than 32 bytes create a filter with no blocks.
    pub fn new(bitset: &[u8]) -> Self {
        let data = bitset
            .as_chunks::<32>()
            .0
            .iter()
            .map(|chunk| {
                let mut block = Block::ZERO;
                let (words, _remainder) = chunk.as_chunks::<4>();
                for (i, word) in words.iter().enumerate() {
                    block[i] = u32::from_le_bytes(*word);
                }
                block
            })
            .collect::<Vec<Block>>();
        Self(data)
    }

    /// Write the raw bitset, without a header, to the writer in little-endian order.
    #[cfg(not(target_endian = "little"))]
    pub fn write_bitset<W: Write>(&self, mut writer: W) -> io::Result<()> {
        for block in &self.0 {
            writer.write_all(block.to_le_bytes().as_slice())?;
        }
        Ok(())
    }

    /// Write the raw bitset, without a header, to the writer in little-endian order.
    #[cfg(target_endian = "little")]
    pub fn write_bitset<W: Write>(&self, mut writer: W) -> io::Result<()> {
        // Safety: Block is repr(transparent) and [u32; 8] can be reinterpreted as [u8; 32].
        let slice = unsafe {
            std::slice::from_raw_parts(
                self.0.as_ptr().cast::<u8>(),
                self.0.len() * size_of::<Block>(),
            )
        };
        writer.write_all(slice)
    }

    /// Map a 64-bit hash to a block index in `[0, num_blocks)`.
    ///
    /// Uses the "multiply-and-shift" trick (a fast alternative to modulo):
    ///
    /// ```text
    ///   upper32 = hash >> 32           // take the top 32 bits of the hash
    ///   index   = (upper32 * N) >> 32  // ∈ [0, N)  where N = num_blocks
    /// ```
    ///
    /// Why this matters for folding (Lemma 1): when N is a power of two and
    /// you halve it to N/2, the index also halves:
    ///
    /// ```text
    ///   index_N   = (upper32 * N)   >> 32
    ///   index_N/2 = (upper32 * N/2) >> 32 = index_N / 2  (integer division)
    /// ```
    ///
    /// So the block that held hash `h` in the big filter is at `index / 2` in
    /// the half-sized filter — exactly where `fold` ORs it.
    #[inline]
    fn hash_to_block_index(&self, hash: u64) -> usize {
        (((hash >> 32).saturating_mul(self.0.len() as u64)) >> 32) as usize
    }

    /// Insert a value into the filter, given its bytes
    ///
    /// The value is hashed with [`hash_bytes`].
    ///
    /// # Panics
    ///
    /// Panics if the filter has no blocks, see [`Self::new`].
    #[inline]
    pub fn insert_bytes(&mut self, value: &[u8]) {
        self.insert_hash(hash_bytes(value));
    }

    /// Inserts a precomputed 64-bit hash.
    ///
    /// The filter can hold hashes from any well-mixed 64-bit hash function,
    /// so values can be hashed in bulk with the caller's own hash function
    /// (for example, a columnar hash of a multi-column key). Check such a
    /// filter with [`Self::check_hash`] or `Self::check_hashes` and the same
    /// hash function. [`Self::check_bytes`] only finds values that were hashed
    /// with [`hash_bytes`].
    ///
    /// # Panics
    ///
    /// Panics if the filter has no blocks, see [`Self::new`].
    #[inline]
    pub fn insert_hash(&mut self, hash: u64) {
        let block_index = self.hash_to_block_index(hash);
        self.0[block_index].insert(hash as u32)
    }

    /// Check if a value is probably present or definitely absent in the filter, given its bytes
    ///
    /// The value is hashed with [`hash_bytes`].
    ///
    /// # Panics
    ///
    /// Panics if the filter has no blocks, see [`Self::new`].
    #[inline]
    pub fn check_bytes(&self, value: &[u8]) -> bool {
        self.check_hash(hash_bytes(value))
    }

    /// Check if a precomputed 64-bit hash (see [`Self::insert_hash`]) is
    /// probably present or definitely absent in the filter.
    ///
    /// # Panics
    ///
    /// Panics if the filter has no blocks, see [`Self::new`].
    #[inline]
    pub fn check_hash(&self, hash: u64) -> bool {
        let block_index = self.hash_to_block_index(hash);
        self.0[block_index].check(hash as u32)
    }

    /// Same result as [`Self::check_hash`], without data-dependent branches.
    #[cfg_attr(not(any(feature = "arrow", test)), expect(dead_code))]
    #[inline(always)]
    fn check_hash_branch_free(&self, hash: u64) -> bool {
        let block_index = self.hash_to_block_index(hash);
        self.0[block_index].check_branch_free(hash as u32)
    }

    /// Checks precomputed 64-bit hashes (see [`Self::insert_hash`]).
    ///
    /// Bit `i` of the result is set if `hashes[i]` may be in the filter.
    /// A filter with no blocks contains nothing, so every bit is unset.
    ///
    /// Each check tests all 8 bits of its block without an early exit, so
    /// it has no data-dependent branches. This is typically faster than
    /// checking one hash at a time when hits and misses are mixed (and the
    /// branch predictor cannot learn the pattern), and slightly slower when
    /// nearly every hash misses, where the early exit pays off.
    #[cfg(feature = "arrow")]
    pub fn check_hashes(&self, hashes: &[u64]) -> BooleanBuffer {
        if self.0.is_empty() {
            return BooleanBuffer::new_unset(hashes.len());
        }
        BooleanBuffer::collect_bool(hashes.len(), |i| self.check_hash_branch_free(hashes[i]))
    }

    /// Adds the values of `other` to this filter, so that afterwards it
    /// contains every value that either filter contained.
    ///
    /// `other` must have at least as many blocks as this filter, and a
    /// multiple of them. When it has more, it is folded to the size of this
    /// filter on the fly (see [`Self::fold_to_target_fpp`]), without changing
    /// `other`. Folding and union commute: the result is the same as
    /// inserting the values of both filters into one filter and folding it
    /// to this size. This lets independent filters (for example, one per
    /// thread) be built and then merged.
    ///
    /// Both filters must have been populated with the same hash function
    /// ([`hash_bytes`] used by [`Self::insert_bytes`], or the same function
    /// used for [`Self::insert_hash`]); otherwise the result is
    /// meaningless. This cannot be checked.
    ///
    /// Returns an error if the sizes are incompatible, including if this
    /// filter has no blocks.
    ///
    /// # Example
    ///
    /// ```
    /// # use parquet_bloom_filter::Sbbf;
    /// // One filter per partition, filled with precomputed hashes
    /// let mut a = Sbbf::new_with_num_of_bytes(1024);
    /// a.insert_hash(0x0123_4567_89ab_cdef);
    /// let mut b = Sbbf::new_with_num_of_bytes(4096);
    /// b.insert_hash(0xfedc_ba98_7654_3210);
    ///
    /// // `b` has 4 times as many blocks as `a`, so it is folded on the fly
    /// a.union(&b).unwrap();
    /// # #[cfg(feature = "arrow")]
    /// # {
    /// let found = a.check_hashes(&[0x0123_4567_89ab_cdef, 0xfedc_ba98_7654_3210]);
    /// assert!(found.value(0) && found.value(1));
    /// # }
    ///
    /// // A smaller filter cannot be unioned into a larger one
    /// assert!(b.union(&a).is_err());
    /// ```
    pub fn union(&mut self, other: &Sbbf) -> Result<(), SbbfError> {
        let (len, other_len) = (self.0.len(), other.0.len());
        // `checked_rem` also rejects an empty `self` (`len == 0`).
        if other_len < len || other_len.checked_rem(len) != Some(0) {
            return Err(SbbfError::IncompatibleUnion {
                num_blocks: len,
                other_num_blocks: other_len,
            });
        }
        let group_size = other_len / len;
        for (block, group) in self.0.iter_mut().zip(other.0.chunks_exact(group_size)) {
            for other_block in group {
                *block |= *other_block;
            }
        }
        Ok(())
    }

    /// Return the size of the heap allocation of this filter in bytes
    pub fn estimated_memory_size(&self) -> usize {
        self.0.capacity() * size_of::<Block>()
    }

    /// Returns the number of blocks in this bloom filter.
    pub fn num_blocks(&self) -> usize {
        self.0.len()
    }

    /// Estimate the false positive probability (FPP) of this filter at its current size.
    ///
    /// This is the same estimate [`Self::fold_to_target_fpp`] uses to choose how far to fold.
    ///
    /// This lets a caller inspect a filter before folding or writing it, for example to
    /// discard a filter that already exceeds its target FPP. Returns `1.0` for a filter
    /// with no blocks.
    pub fn estimated_fpp(&self) -> f64 {
        if self.0.is_empty() {
            return 1.0;
        }
        self.average_fill().powi(8)
    }

    /// Average fraction of bits set per block. The filter must have at least one block.
    fn average_fill(&self) -> f64 {
        let total_set_bits: u64 = self.0.iter().map(|b| u64::from(b.count_ones())).sum();
        total_set_bits as f64 / (self.0.len() as f64 * 256.0)
    }

    /// Fold the bloom filter down to the smallest size that still meets the target FPP
    /// (False Positive Percentage).
    ///
    /// Folds the filter by merging groups of adjacent blocks via bitwise OR, where each
    /// fold level halves the number of blocks. The fold count is chosen as the maximum
    /// number of folds whose estimated FPP stays within `target_fpp`. The filter stops
    /// at a minimum size of 1 block (32 bytes).
    ///
    /// ## How it works
    ///
    /// SBBFs use multiplicative hashing for block selection:
    ///
    /// ```text
    /// block_index = ((hash >> 32) * num_blocks) >> 32
    /// ```
    ///
    /// A single fold halves the block count: when `num_blocks` is halved, the new index
    /// becomes `floor(original_index / 2)`, so blocks `2i` and `2i+1` map to the same
    /// position. More generally, `k` folds reduce the block count by `2^k`, merging
    /// groups of `2^k` adjacent blocks in a single pass:
    ///
    /// ```text
    /// folded[i] = blocks[i*2^k] | blocks[i*2^k + 1] | ... | blocks[i*2^k + 2^k - 1]
    /// ```
    ///
    /// This differs from standard Bloom filter folding, which merges the two halves
    /// (`B[i] | B[i + m/2]`) because standard filters use modular hashing where
    /// `h(x) mod (m/2)` maps indices `i` and `i + m/2` to the same position.
    ///
    /// ## Correctness
    ///
    /// Folding **never introduces false negatives**. Every bit that was set in the original
    /// filter remains set in the folded filter (via bitwise OR). The only effect is a controlled
    /// increase in FPP as set bits from different blocks are merged together.
    /// This is was originally proven in [Sailhan & Stehr 2012] for standard bloom filters and is empirically
    /// demonstrated for SBBFs in Lemma 1 and Lemma 2 of the tests.
    ///
    /// ## References
    ///
    /// [Sailhan & Stehr 2012]: https://doi.org/10.1109/GreenCom.2012.16
    pub fn fold_to_target_fpp(&mut self, target_fpp: f64) {
        let num_folds = self.num_folds_for_target_fpp(target_fpp);
        if num_folds > 0 {
            self.fold_n(num_folds);
        }
    }

    /// Determine how many folds can be applied without exceeding `target_fpp`.
    ///
    /// Computes the average per-block fill rate in a single pass (no allocation),
    /// then analytically estimates the FPP at each fold level.
    ///
    /// When two blocks with independent fill rate `f` are OR'd, the expected fill
    /// of the merged block is `1 - (1-f)^2`. After `k` folds (merging `2^k` blocks):
    ///
    /// ```text
    /// f_k = 1 - (1 - f)^(2^k)
    /// ```
    ///
    /// SBBF membership checks perform `k=8` bit checks within one 256-bit block,
    /// so the estimated FPP at fold level k is `f_k^8`.
    fn num_folds_for_target_fpp(&self, target_fpp: f64) -> u32 {
        let len = self.0.len();
        if len < 2 {
            return 0;
        }

        // Single pass: compute average per-block fill rate.
        let avg_fill = self.average_fill();

        // Empty filter: can fold all the way down.
        if avg_fill == 0.0 {
            return len.trailing_zeros();
        }

        // Find max folds where estimated FPP stays within target.
        // f_k = 1 - (1 - avg_fill)^(2^k), FPP_k = f_k^8
        assert!(
            len.is_power_of_two(),
            "Number of blocks must be a power of 2 for folding"
        );
        let max_folds = len.trailing_zeros(); // log2(len) since len is power of 2
        let one_minus_f = 1.0 - avg_fill;
        let mut num_folds = 0u32;
        let mut one_minus_fk = one_minus_f; // (1-f)^1 initially

        for _ in 0..max_folds {
            // After one more fold: (1-f)^(2^(k+1)) = ((1-f)^(2^k))^2
            one_minus_fk = one_minus_fk * one_minus_fk;
            let fk = 1.0 - one_minus_fk;
            let estimated_fpp = fk.powi(8);
            if estimated_fpp > target_fpp {
                break;
            }
            num_folds += 1;
        }

        num_folds
    }

    /// Fold the filter `num_folds` times in a single pass.
    ///
    /// Merges groups of `2^num_folds` adjacent blocks via bitwise OR, producing
    /// `len / 2^num_folds` output blocks. The original allocation is reused.
    ///
    /// # Panics
    ///
    /// Panics if `num_folds` is 0 or would reduce the filter below 1 block.
    fn fold_n(&mut self, num_folds: u32) {
        assert!(num_folds > 0, "num_folds must be at least 1");
        let len = self.0.len();
        let group_size = 1usize << num_folds;
        assert!(
            group_size <= len,
            "Cannot fold {num_folds} times: need at least {group_size} blocks, have {len}"
        );
        let new_len = len / group_size;
        for i in 0..new_len {
            let start = i * group_size;
            let mut merged = self.0[start];
            for j in 1..group_size {
                merged |= self.0[start + j];
            }
            self.0[i] = merged;
        }
        self.0.truncate(new_len);
        // `truncate` keeps the capacity; release it so filters retained until the file is closed
        // (e.g. `BloomFilterPosition::End`) only hold their folded size.
        self.0.shrink_to_fit();
    }
}

/// Hashes a value as the Parquet specification requires: xxHash64 with seed 0
///
/// For a filter that is compatible with Parquet, `value` must be the plain
/// encoding of the Parquet physical value, without the length prefix of a
/// `BYTE_ARRAY`.
#[inline]
pub fn hash_bytes(value: &[u8]) -> u64 {
    // per spec we use xxHash with seed=0
    XxHash64::oneshot(0, value)
}

/// Errors returned by [`Sbbf`] operations
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum SbbfError {
    /// The false positive probability is not in `[0.0, 1.0)`
    InvalidFpp(f64),
    /// The filters passed to [`Sbbf::union`] have incompatible sizes
    IncompatibleUnion {
        /// The number of blocks of the filter that is updated
        num_blocks: usize,
        /// The number of blocks of the filter that is added to it
        other_num_blocks: usize,
    },
}

impl fmt::Display for SbbfError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFpp(fpp) => write!(
                f,
                "False positive probability must be between 0.0 and 1.0, got {fpp}"
            ),
            Self::IncompatibleUnion {
                num_blocks,
                other_num_blocks,
            } => write!(
                f,
                "Cannot union a bloom filter of {other_num_blocks} blocks into one of {num_blocks} blocks"
            ),
        }
    }
}

impl std::error::Error for SbbfError {}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    fn insert_all(f: &mut Sbbf, hashes: &[u64]) {
        for &h in hashes {
            f.insert_hash(h);
        }
    }

    #[test]
    fn test_insert_hash_matches_insert_bytes() {
        let mut by_value = Sbbf::new_with_num_of_bytes(256);
        let mut by_hash = Sbbf::new_with_num_of_bytes(256);
        for i in 0..200u64 {
            by_value.insert_bytes(&i.to_le_bytes());
            by_hash.insert_hash(hash_bytes(&i.to_le_bytes()));
        }
        assert_eq!(bitset(&by_value), bitset(&by_hash));
    }

    fn bitset(f: &Sbbf) -> Vec<u8> {
        let mut out = vec![];
        f.write_bitset(&mut out).unwrap();
        out
    }

    #[test]
    fn test_branch_free_check_matches_check() {
        let mut filter = Sbbf::new_with_num_of_bytes(256);
        for i in 0..200u64 {
            filter.insert_bytes(&(i * 7).to_le_bytes());
        }
        for i in 0..5000u64 {
            let h = hash_bytes(&i.to_le_bytes());
            assert_eq!(filter.check_hash(h), filter.check_hash_branch_free(h));
        }
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn test_check_hashes_matches_check_hash() {
        let hashes: Vec<u64> = (0..5000u64).map(|i| hash_bytes(&i.to_le_bytes())).collect();
        let mut filter = Sbbf::new_with_num_of_bytes(256);
        insert_all(&mut filter, &hashes[..200]);
        let result = filter.check_hashes(&hashes);
        for (i, &h) in hashes.iter().enumerate() {
            assert_eq!(result.value(i), filter.check_hash(h));
        }
        assert!((0..200).all(|i| result.value(i)));
    }

    #[test]
    fn test_union_of_parts_matches_one_filter() {
        let hashes: Vec<u64> = (0..100_000u64)
            .map(|i| hash_bytes(&i.to_le_bytes()))
            .collect();
        let mut whole = Sbbf::new_with_num_of_bytes(1 << 20);
        insert_all(&mut whole, &hashes);
        let mut merged = Sbbf::new_with_num_of_bytes(1 << 20);
        for chunk in hashes.chunks(7_000) {
            let mut part = Sbbf::new_with_num_of_bytes(1 << 20);
            insert_all(&mut part, chunk);
            merged.union(&part).unwrap();
        }
        assert_eq!(bitset(&whole), bitset(&merged));
        // union then fold == fold then union
        let mut folded = whole.clone();
        folded.fold_to_target_fpp(0.01);
        let num_folds = (whole.num_blocks() / folded.num_blocks()).trailing_zeros();
        assert!(num_folds > 0);
        let mut merged_folded = Sbbf::new_with_num_of_bytes(folded.num_blocks() * 32);
        for chunk in hashes.chunks(7_000) {
            let mut part = Sbbf::new_with_num_of_bytes(1 << 20);
            insert_all(&mut part, chunk);
            part.fold_n(num_folds);
            merged_folded.union(&part).unwrap();
        }
        assert_eq!(bitset(&folded), bitset(&merged_folded));
        // a larger filter is folded on the fly
        let mut small = Sbbf::new_with_num_of_bytes(1 << 16);
        insert_all(&mut small, &hashes[..10]);
        small.union(&whole).unwrap();
        let mut expected = Sbbf::new_with_num_of_bytes(1 << 16);
        insert_all(&mut expected, &hashes);
        assert_eq!(bitset(&small), bitset(&expected));
        // a smaller filter cannot be unioned into a larger one
        assert!(whole.clone().union(&small).is_err());
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn test_check_hashes_empty_filter() {
        let empty = Sbbf::new(&[0; 31]);
        assert_eq!(empty.num_blocks(), 0);
        let result = empty.check_hashes(&[0, 1, u64::MAX]);
        assert_eq!(result.len(), 3);
        assert_eq!(result.count_set_bits(), 0);
    }

    #[test]
    fn test_union_empty_filter_is_error() {
        let mut empty = Sbbf::new(&[]);
        assert_eq!(empty.num_blocks(), 0);
        let other = Sbbf::new_with_num_of_bytes(1024);
        assert!(empty.union(&other).is_err());
        assert!(empty.union(&Sbbf::new(&[])).is_err());
        assert!(other.clone().union(&empty).is_err());
    }

    #[test]
    fn test_hash_bytes() {
        assert_eq!(hash_bytes(b""), 17241709254077376921);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_mask_set_quick_check() {
        for i in 0..1_000_000 {
            let result = Block::mask(i);
            assert!(result.0.iter().all(|&x| x.is_power_of_two()));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_block_insert_and_check() {
        for i in 0..1_000_000 {
            let mut block = Block::ZERO;
            block.insert(i);
            assert!(block.check(i));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_sbbf_insert_and_check() {
        let mut sbbf = Sbbf(vec![Block::ZERO; 1_000]);
        for i in 0..1_000_000i32 {
            sbbf.insert_bytes(&i.to_le_bytes());
            assert!(sbbf.check_bytes(&i.to_le_bytes()));
        }
    }

    #[test]
    fn test_with_fixture() {
        // bloom filter produced by parquet-mr/spark for a column of i64 f"a{i}" for i in 0..10
        let bitset: &[u8] = &[
            200, 1, 80, 20, 64, 68, 8, 109, 6, 37, 4, 67, 144, 80, 96, 32, 8, 132, 43, 33, 0, 5,
            99, 65, 2, 0, 224, 44, 64, 78, 96, 4,
        ];
        let sbbf = Sbbf::new(bitset);
        for a in 0..10i64 {
            let value = format!("a{a}");
            assert!(sbbf.check_bytes(value.as_bytes()));
        }
    }

    #[test]
    fn test_optimal_num_of_bytes() {
        for (input, expected) in &[
            (0, 32),
            (9, 32),
            (31, 32),
            (32, 32),
            (33, 64),
            (99, 128),
            (1024, 1024),
            (999_000_000, 128 * 1024 * 1024),
        ] {
            assert_eq!(*expected, optimal_num_of_bytes(*input));
        }
    }

    #[test]
    fn test_num_of_bits_from_ndv_fpp() {
        for (fpp, ndv, num_bits) in &[
            (0.1, 10, 57),
            (0.01, 10, 96),
            (0.001, 10, 146),
            (0.1, 100, 577),
            (0.01, 100, 968),
            (0.001, 100, 1460),
            (0.1, 1000, 5772),
            (0.01, 1000, 9681),
            (0.001, 1000, 14607),
            (0.1, 10000, 57725),
            (0.01, 10000, 96815),
            (0.001, 10000, 146076),
            (0.1, 100000, 577254),
            (0.01, 100000, 968152),
            (0.001, 100000, 1460769),
            (0.1, 1000000, 5772541),
            (0.01, 1000000, 9681526),
            (0.001, 1000000, 14607697),
            (1e-50, 1_000_000_000_000, 14226231280773240832),
        ] {
            assert_eq!(*num_bits, num_of_bits_from_ndv_fpp(*ndv, *fpp) as u64);
        }
    }

    #[test]
    fn test_fold_n_halves_block_count() {
        let mut sbbf = Sbbf::new_with_num_of_bytes(1024); // 32 blocks
        assert_eq!(sbbf.num_blocks(), 32);
        sbbf.fold_n(1);
        assert_eq!(sbbf.num_blocks(), 16);
        assert_eq!(sbbf.0.capacity(), 16);
        sbbf.fold_n(1);
        assert_eq!(sbbf.num_blocks(), 8);
        assert_eq!(sbbf.0.capacity(), 8);
    }

    #[test]
    fn test_fold_preserves_inserted_values() {
        // Create a large filter, insert values, fold, verify no false negatives
        let mut sbbf = Sbbf::new_with_num_of_bytes(32 * 1024); // 32KB = 1024 blocks
        let values: Vec<String> = (0..1000).map(|i| format!("value_{i}")).collect();
        for v in &values {
            sbbf.insert_bytes(v.as_bytes());
        }

        // Fold several times
        let original_blocks = sbbf.num_blocks();
        sbbf.fold_to_target_fpp(0.05);
        assert!(
            sbbf.num_blocks() < original_blocks,
            "should have folded at least once"
        );

        // All inserted values must still be found (no false negatives)
        for v in &values {
            assert!(
                sbbf.check_bytes(v.as_bytes()),
                "Value '{v}' missing after folding (false negative!)"
            );
        }
    }

    #[test]
    fn test_fold_to_target_fpp_stops_before_exceeding_target() {
        let mut sbbf = Sbbf::new_with_num_of_bytes(64 * 1024); // 64KB
        // Insert enough values to set some bits
        for i in 0..5000i32 {
            sbbf.insert_bytes(&i.to_le_bytes());
        }

        let target_fpp = 0.01;
        sbbf.fold_to_target_fpp(target_fpp);

        // After folding, the estimated FPP should be at or below target
        // (the current state should not exceed target — we stopped before that would happen)
        let total_bits = (sbbf.num_blocks() * 256) as f64;
        let set_bits: u64 = sbbf
            .0
            .iter()
            .flat_map(|b| b.0.iter())
            .map(|w| w.count_ones() as u64)
            .sum();
        let fill = set_bits as f64 / total_bits;
        let current_fpp = fill.powi(8);
        assert!(
            current_fpp <= target_fpp,
            "FPP {current_fpp} exceeds target {target_fpp}"
        );
    }

    #[test]
    fn test_fold_empty_filter_folds_to_minimum() {
        // An empty filter has fill=0, so estimated FPP is always 0 — should fold all the way down
        let mut sbbf = Sbbf::new_with_num_of_bytes(1024); // 32 blocks
        sbbf.fold_to_target_fpp(0.01);
        assert_eq!(sbbf.num_blocks(), 1);
    }

    #[rstest]
    fn test_estimated_fpp_matches_serialized_bitset(
        #[values(BITSET_MIN_LENGTH, 1024, 64 * 1024)] num_bytes: usize,
        #[values(0, 1, 10, 100, 1_000, 10_000, 100_000)] ndv: u64,
    ) {
        let mut sbbf = Sbbf::new_with_num_of_bytes(num_bytes);
        for i in 0..ndv {
            sbbf.insert_bytes(&i.to_le_bytes());
        }

        let mut bitset = Vec::new();
        sbbf.write_bitset(&mut bitset).unwrap();
        let set_bits: u64 = bitset.iter().map(|b| u64::from(b.count_ones())).sum();
        let expected = (set_bits as f64 / (bitset.len() as f64 * 8.0)).powi(8);

        assert_eq!(
            sbbf.estimated_fpp().to_bits(),
            expected.to_bits(),
            "{num_bytes} bytes, {ndv} values"
        );
    }

    #[test]
    fn test_estimated_fpp_bounds() {
        assert_eq!(Sbbf::new_with_num_of_bytes(1024).estimated_fpp(), 0.0);
        assert_eq!(Sbbf::new(&[0xFF; 1024]).estimated_fpp(), 1.0);
        assert_eq!(Sbbf::new(&[]).estimated_fpp(), 1.0);
    }

    #[test]
    fn test_estimated_fpp_increases_when_folded() {
        let mut sbbf = Sbbf::new_with_num_of_bytes(64 * 1024);
        for i in 0..1_000i32 {
            sbbf.insert_bytes(&i.to_le_bytes());
        }
        let before = sbbf.estimated_fpp();
        sbbf.fold_n(3);
        assert!(
            sbbf.estimated_fpp() > before,
            "folding must not lower the estimate: {before} -> {}",
            sbbf.estimated_fpp()
        );
    }

    #[test]
    #[should_panic(expected = "Cannot fold 1 times: need at least 2 blocks, have 1")]
    fn test_fold_n_panics_at_minimum_size() {
        let mut sbbf = Sbbf::new_with_num_of_bytes(32); // 1 block (minimum)
        sbbf.fold_n(1);
    }

    /// Prove that folding an SBBF by one level produces the exact same bits
    /// as building a fresh filter at the smaller size from scratch.
    ///
    /// # What is folding?
    ///
    /// ```text
    ///   Original (N = 8 blocks):
    ///   ┌───┬───┬───┬───┬───┬───┬───┬───┐
    ///   │ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ 6 │ 7 │
    ///   └─┬─┴─┬─┴─┬─┴─┬─┴─┬─┴─┬─┴─┬─┴─┬─┘
    ///     │   │   │   │   │   │   │   │
    ///     └─OR┘   └─OR┘   └─OR┘   └─OR┘    pair-wise OR
    ///       │       │       │       │
    ///   ┌───┴──┬────┴──┬────┴──┬────┴──┐
    ///   │ 0|1  │ 2|3   │ 4|5   │ 6|7   │   Folded (N/2 = 4 blocks)
    ///   └──────┴───────┴───────┴───────┘
    /// ```
    ///
    /// # Why folded == fresh (the two lemmas)
    ///
    /// An SBBF insertion does two things with a 64-bit hash `h`:
    ///
    ///   1. **Pick a block** — uses the upper 32 bits via `hash_to_block_index`
    ///   2. **Set 8 bits in that block** — uses the lower 32 bits via `Block::mask`
    ///
    /// **Lemma 1 (block index halves):** `hash_to_block_index` uses
    /// `(upper32 * N) >> 32`. When N halves, the index halves too:
    /// `index_in(N/2) == index_in(N) / 2`. So the hash lands in the same
    /// destination block whether you fold or build fresh.
    ///
    /// **Lemma 2 (mask is size-independent):** `Block::mask(h as u32)` depends
    /// only on the lower 32 bits and the fixed SALT constants — the filter
    /// size N is not involved. So the same 8 bits get set regardless.
    ///
    /// Combined: every hash sets the *same bits* in the *same destination
    /// block* whether you fold or build fresh → filters are bit-identical.
    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_sbbf_folded_equals_fresh() {
        let values = (0..5000).map(|i| format!("elem_{i}")).collect::<Vec<_>>();
        let hashes = values
            .iter()
            .map(|v| hash_bytes(v.as_bytes()))
            .collect::<Vec<_>>();

        for num_blocks in [64, 256, 1024] {
            let half = num_blocks / 2;

            // Build a filter with N blocks and insert all values.
            let mut original = Sbbf::new_with_num_of_bytes(num_blocks * 32);
            assert_eq!(original.num_blocks(), num_blocks);
            for &h in &hashes {
                original.insert_hash(h);
            }

            // --- Per-hash verification of the two lemmas ---
            for &h in &hashes {
                // mask(h as u32) gives the 8-bit pattern that this hash sets
                // inside whichever block it lands in. It uses only the lower
                // 32 bits of h, so it's the same regardless of filter size.
                let mask = Block::mask(h as u32);

                // Lemma 1 check: the block index in the original N-block
                // filter, divided by 2, should equal the block index in a
                // fresh N/2-block filter.
                let orig_idx = original.hash_to_block_index(h);
                assert!(orig_idx < num_blocks);

                let fresh_idx = {
                    let tmp = Sbbf(vec![Block::ZERO; half]);
                    tmp.hash_to_block_index(h)
                };
                let folded_idx = orig_idx / 2;
                assert_eq!(
                    fresh_idx, folded_idx,
                    "Lemma 1 failed: fresh index {fresh_idx} != folded index {folded_idx}"
                );

                // Lemma 2 check: every bit that mask wants to set is actually
                // present in the original block.
                //
                // mask.0[w] has exactly ONE bit set (see Block::mask: `1 << y`).
                // The block at orig_idx has many bits set from many inserts, so
                // we can't test equality — we test that the specific mask bit is
                // *present*:
                //
                //   block_word & mask_word != 0
                //     ⟺  "the one bit in the mask is set in the block"
                //
                // (Since mask_word has exactly 1 bit, `& mask != 0` is the same
                //  as `& mask == mask` — but `!= 0` reads more naturally.)
                for w in 0..8 {
                    assert_ne!(
                        original.0[orig_idx].0[w] & mask.0[w],
                        0,
                        "Lemma 2 failed: mask bit not set in word {w} of block {orig_idx}"
                    );
                }
            }

            // --- Final bit-identical comparison ---
            // Fold the original N-block filter down to N/2 blocks.
            let mut folded = original.clone();
            folded.fold_n(1);
            assert_eq!(folded.num_blocks(), half);

            // Build a fresh N/2-block filter with the same values.
            let mut fresh = Sbbf::new_with_num_of_bytes(half * 32);
            for &h in &hashes {
                fresh.insert_hash(h);
            }

            // By lemmas 1 + 2, every block should be bit-identical.
            for j in 0..half {
                assert_eq!(
                    folded.0[j].0, fresh.0[j].0,
                    "Block {j} differs after fold (N={num_blocks} → {half})"
                );
            }
        }
    }

    /// Inductive multi-step folding: folding k times from N blocks produces
    /// a filter bit-identical to a fresh N/2^k-block filter.
    ///
    /// `test_sbbf_folded_equals_fresh` proves the base case (one fold).
    /// This test applies folds *repeatedly*, checking after each step:
    ///
    /// ```text
    ///   512 ─fold→ 256 ─fold→ 128 ─…→ 1  (9 folds total)
    /// ```
    ///
    /// At each intermediate size we build a fresh filter and assert
    /// bit-equality, confirming the lemma composes across folds.
    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_multi_step_fold() {
        let values = (0..3000).map(|i| format!("x_{i}")).collect::<Vec<_>>();

        // Start with a 512-block filter.
        let mut filter = Sbbf::new_with_num_of_bytes(512 * 32);
        for v in &values {
            filter.insert_bytes(v.as_bytes());
        }

        // Fold one level at a time, comparing against a fresh filter each step.
        for expected_blocks in [256, 128, 64, 32, 16, 8, 4, 2, 1] {
            filter.fold_n(1);
            assert_eq!(filter.num_blocks(), expected_blocks);

            let mut fresh = Sbbf::new_with_num_of_bytes(expected_blocks * 32);
            for v in &values {
                fresh.insert_bytes(v.as_bytes());
            }
            for (fb, rb) in filter.0.iter().zip(fresh.0.iter()) {
                assert_eq!(fb.0, rb.0);
            }
        }
    }

    /// test that the fpp estimator's overestimation doesn't cause fold_to_target_fpp
    /// to produce significantly oversized filters
    ///
    /// compare the final size after folding against the theoretical optimal size
    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_fold_size_vs_optimal_fixed_size() {
        for (ndv, target_fpp) in [
            (1000, 0.05),
            (1000, 0.01),
            (5000, 0.05),
            (5000, 0.01),
            (10000, 0.05),
        ] {
            let values = (0..ndv).map(|i| format!("d_{i}")).collect::<Vec<_>>();

            let mut folded = Sbbf::new_with_num_of_bytes(128 * 1024); // 128KB
            for v in &values {
                folded.insert_bytes(v.as_bytes());
            }
            folded.fold_to_target_fpp(target_fpp);

            let folded_bytes = folded.num_blocks() * 32;

            let optimal = Sbbf::new_with_ndv_fpp(ndv as u64, target_fpp).unwrap();
            let optimal_bytes = optimal.num_blocks() * 32;

            let ratio = folded_bytes as f64 / optimal_bytes as f64;

            assert_eq!(ratio, 1.0);
        }
    }

    /// verify that a folded sbbf has the same empirical fpp as a fresh filter of the same size
    /// this bridges the bit-identity proof above with the FPP guarantee from the folding paper
    ///     since the bits are identical, the false-positive rate must be too
    ///
    /// we measure fpp empirically by probing with values that were never inserted
    /// and counting how many are incorrectly marked as present
    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_folded_fpp_matches_fresh_fpp() {
        let ndv = 2000;
        let num_probes = 50_000;
        let inserted = (0..ndv)
            .map(|i| format!("ins_{i}"))
            .collect::<Vec<String>>();

        // probe values that were NOT inserted (different prefix guarantees no overlap)
        let probes = (0..num_probes)
            .map(|i| format!("probe_{i}"))
            .collect::<Vec<String>>();

        // build a large filter and fold it down several times
        let mut folded = Sbbf::new_with_num_of_bytes(512 * 32); // 512 blocks
        for v in &inserted {
            folded.insert_bytes(v.as_bytes());
        }

        // check FPP at each fold level
        for expected_blocks in [256, 128, 64, 32, 16, 8, 4, 2, 1] {
            folded.fold_n(1);
            assert_eq!(folded.num_blocks(), expected_blocks);

            // build a fresh filter of the same size with the same values
            let mut fresh = Sbbf::new_with_num_of_bytes(expected_blocks * 32);
            for v in &inserted {
                fresh.insert_bytes(v.as_bytes());
            }

            // measure empirical FPP on both
            let mut folded_fp = 0u64;
            let mut fresh_fp = 0u64;
            for p in &probes {
                if folded.check_bytes(p.as_bytes()) {
                    folded_fp += 1;
                }
                if fresh.check_bytes(p.as_bytes()) {
                    fresh_fp += 1;
                }
            }

            // bit-identity means these must be exactly equal
            assert_eq!(folded_fp, fresh_fp);
        }
    }
}
