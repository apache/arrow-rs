// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow_array::{Array, ArrayAccessor, BooleanArray, StringViewArray};
use arrow_buffer::BooleanBuffer;
use arrow_schema::ArrowError;
use memchr::memchr3;
use memchr::memmem::Finder;
use regex::{Regex, RegexBuilder};
use std::iter::zip;

/// A string based predicate
#[cfg_attr(target_arch = "x86_64", expect(clippy::large_enum_variant))]
pub(crate) enum Predicate<'a> {
    Eq(&'a str),
    Contains(Finder<'a>),
    StartsWith(&'a str),
    EndsWith(&'a str),

    /// Case-sensitive LIKE with only `%` wildcards and multiple literal segments.
    ///
    /// Patterns such as `%foo%bar%` can be evaluated with sequential substring
    /// searches for `foo` followed by `bar`, avoiding regex matching.
    OrderedLiterals {
        segments: Vec<Finder<'a>>,
        anchored_start: bool,
        anchored_end: bool,
    },

    /// Equality ignoring ASCII case
    IEqAscii(&'a str),
    /// Starts with ignoring ASCII case
    IStartsWithAscii(&'a str),
    /// Ends with ignoring ASCII case
    IEndsWithAscii(&'a str),
    /// Substring match ignoring ASCII case
    IContainsAscii(AsciiCaseInsensitiveFinder),
    /// Case-insensitive LIKE with only `%` wildcards and multiple ASCII literal segments
    IOrderedLiteralsAscii {
        segments: Vec<AsciiCaseInsensitiveFinder>,
        anchored_start: bool,
        anchored_end: bool,
    },

    Regex(Regex),
}

impl<'a> Predicate<'a> {
    /// Create a predicate for the given like pattern
    pub(crate) fn like(pattern: &'a str) -> Result<Self, ArrowError> {
        if !contains_like_pattern(pattern) {
            Ok(Self::Eq(pattern))
        } else if pattern.ends_with('%') && !contains_like_pattern(&pattern[..pattern.len() - 1]) {
            Ok(Self::StartsWith(&pattern[..pattern.len() - 1]))
        } else if pattern.starts_with('%') && !contains_like_pattern(&pattern[1..]) {
            Ok(Self::EndsWith(&pattern[1..]))
        } else if pattern.starts_with('%')
            && pattern.ends_with('%')
            && !contains_like_pattern(&pattern[1..pattern.len() - 1])
        {
            Ok(Self::contains(&pattern[1..pattern.len() - 1]))
        } else if !pattern.as_bytes().contains(&b'_') && !pattern.as_bytes().contains(&b'\\') {
            let segments = pattern
                .split('%')
                .filter(|segment| !segment.is_empty())
                .map(|segment| Finder::new(segment.as_bytes()))
                .collect::<Vec<_>>();
            if segments.len() >= 2 {
                Ok(Self::OrderedLiterals {
                    segments,
                    anchored_start: !pattern.starts_with('%'),
                    anchored_end: !pattern.ends_with('%'),
                })
            } else {
                Ok(Self::Regex(regex_like(pattern, false)?))
            }
        } else {
            Ok(Self::Regex(regex_like(pattern, false)?))
        }
    }

    pub(crate) fn contains(needle: &'a str) -> Self {
        Self::Contains(Finder::new(needle.as_bytes()))
    }

    /// Create a predicate for the given ilike pattern.
    ///
    /// `is_ascii` is evaluated lazily and only when `pattern` contains ASCII
    /// characters whose Unicode simple case folding includes non-ASCII code
    /// points (`k`/`K` -> `K`, `s`/`S` -> `ſ`).
    pub(crate) fn ilike(
        pattern: &'a str,
        is_ascii: impl FnOnce() -> bool,
    ) -> Result<Self, ArrowError> {
        if pattern.is_ascii()
            && !pattern.as_bytes().contains(&b'_')
            && !pattern.as_bytes().contains(&b'\\')
            && (!has_non_ascii_case_fold(pattern) || is_ascii())
        {
            let anchored_start = !pattern.starts_with('%');
            let anchored_end = !pattern.ends_with('%');
            let mut segments = pattern.split('%').filter(|segment| !segment.is_empty());
            match (segments.next(), segments.next()) {
                (None, _) => {
                    // Empty pattern matches only empty strings; pure `%` wildcards match everything.
                    return Ok(if pattern.is_empty() {
                        Self::IEqAscii("")
                    } else {
                        Self::IStartsWithAscii("")
                    });
                }
                (Some(segment), None) => {
                    return Ok(match (anchored_start, anchored_end) {
                        (true, true) => Self::IEqAscii(segment),
                        (true, false) => Self::IStartsWithAscii(segment),
                        (false, true) => Self::IEndsWithAscii(segment),
                        (false, false) => {
                            Self::IContainsAscii(AsciiCaseInsensitiveFinder::new(segment))
                        }
                    });
                }
                (Some(first), Some(second)) => {
                    let mut finders = vec![
                        AsciiCaseInsensitiveFinder::new(first),
                        AsciiCaseInsensitiveFinder::new(second),
                    ];
                    finders.extend(segments.map(AsciiCaseInsensitiveFinder::new));
                    return Ok(Self::IOrderedLiteralsAscii {
                        segments: finders,
                        anchored_start,
                        anchored_end,
                    });
                }
            }
        }
        Ok(Self::Regex(regex_like(pattern, true)?))
    }

    /// Evaluate this predicate against the given haystack
    pub(crate) fn evaluate(&self, haystack: &str) -> bool {
        match self {
            Predicate::Eq(v) => *v == haystack,
            Predicate::IEqAscii(v) => haystack.eq_ignore_ascii_case(v),
            Predicate::Contains(finder) => finder.find(haystack.as_bytes()).is_some(),
            Predicate::OrderedLiterals {
                segments,
                anchored_start,
                anchored_end,
            } => ordered_literals_match(
                haystack.as_bytes(),
                segments,
                *anchored_start,
                *anchored_end,
            ),
            Predicate::StartsWith(v) => starts_with(haystack, v, equals_kernel),
            Predicate::IStartsWithAscii(v) => {
                starts_with(haystack, v, equals_ignore_ascii_case_kernel)
            }
            Predicate::EndsWith(v) => ends_with(haystack, v, equals_kernel),
            Predicate::IEndsWithAscii(v) => ends_with(haystack, v, equals_ignore_ascii_case_kernel),
            Predicate::IContainsAscii(finder) => finder.find(haystack.as_bytes()).is_some(),
            Predicate::IOrderedLiteralsAscii {
                segments,
                anchored_start,
                anchored_end,
            } => ordered_literals_match_ascii_ci(
                haystack.as_bytes(),
                segments,
                *anchored_start,
                *anchored_end,
            ),
            Predicate::Regex(v) => v.is_match(haystack),
        }
    }

    /// Evaluate this predicate against the elements of `array`
    ///
    /// If `negate` is true the result of the predicate will be negated
    #[inline(never)]
    pub(crate) fn evaluate_array<'i, T>(&self, array: T, negate: bool) -> BooleanArray
    where
        T: ArrayAccessor<Item = &'i str>,
    {
        match self {
            Predicate::Eq(v) => BooleanArray::from_unary(array, |haystack| {
                (haystack.len() == v.len() && haystack == *v) != negate
            }),
            Predicate::IEqAscii(v) => BooleanArray::from_unary(array, |haystack| {
                haystack.eq_ignore_ascii_case(v) != negate
            }),
            Predicate::Contains(finder) => BooleanArray::from_unary(array, |haystack| {
                finder.find(haystack.as_bytes()).is_some() != negate
            }),
            Predicate::StartsWith(v) => {
                if let Some(string_view_array) = array.as_any().downcast_ref::<StringViewArray>() {
                    let nulls = string_view_array.logical_nulls();
                    let values = BooleanBuffer::from(
                        string_view_array
                            .prefix_bytes_iter(v.len())
                            .map(|haystack| {
                                equals_bytes(haystack, v.as_bytes(), equals_kernel) != negate
                            })
                            .collect::<Vec<_>>(),
                    );
                    BooleanArray::new(values, nulls)
                } else {
                    BooleanArray::from_unary(array, |haystack| {
                        starts_with(haystack, v, equals_kernel) != negate
                    })
                }
            }
            Predicate::IStartsWithAscii(v) => {
                if let Some(string_view_array) = array.as_any().downcast_ref::<StringViewArray>() {
                    let nulls = string_view_array.logical_nulls();
                    let mut iter = string_view_array.prefix_bytes_iter(v.len());
                    let values = BooleanBuffer::collect_bool(string_view_array.len(), |_| {
                        let haystack = iter.next().unwrap();
                        equals_bytes(haystack, v.as_bytes(), equals_ignore_ascii_case_kernel)
                            != negate
                    });
                    BooleanArray::new(values, nulls)
                } else {
                    BooleanArray::from_unary(array, |haystack| {
                        starts_with(haystack, v, equals_ignore_ascii_case_kernel) != negate
                    })
                }
            }
            Predicate::EndsWith(v) => {
                if let Some(string_view_array) = array.as_any().downcast_ref::<StringViewArray>() {
                    let nulls = string_view_array.logical_nulls();
                    let values = BooleanBuffer::from(
                        string_view_array
                            .suffix_bytes_iter(v.len())
                            .map(|haystack| {
                                equals_bytes(haystack, v.as_bytes(), equals_kernel) != negate
                            })
                            .collect::<Vec<_>>(),
                    );
                    BooleanArray::new(values, nulls)
                } else {
                    BooleanArray::from_unary(array, |haystack| {
                        ends_with(haystack, v, equals_kernel) != negate
                    })
                }
            }
            Predicate::IEndsWithAscii(v) => {
                if let Some(string_view_array) = array.as_any().downcast_ref::<StringViewArray>() {
                    let nulls = string_view_array.logical_nulls();
                    let mut iter = string_view_array.suffix_bytes_iter(v.len());
                    let values = BooleanBuffer::collect_bool(string_view_array.len(), |_| {
                        let haystack = iter.next().unwrap();
                        equals_bytes(haystack, v.as_bytes(), equals_ignore_ascii_case_kernel)
                            != negate
                    });
                    BooleanArray::new(values, nulls)
                } else {
                    BooleanArray::from_unary(array, |haystack| {
                        ends_with(haystack, v, equals_ignore_ascii_case_kernel) != negate
                    })
                }
            }
            Predicate::Regex(v) => {
                BooleanArray::from_unary(array, |haystack| v.is_match(haystack) != negate)
            }
            Predicate::OrderedLiterals {
                segments,
                anchored_start,
                anchored_end,
            } => BooleanArray::from_unary(array, |haystack| {
                ordered_literals_match(
                    haystack.as_bytes(),
                    segments,
                    *anchored_start,
                    *anchored_end,
                ) != negate
            }),
            Predicate::IContainsAscii(finder) => BooleanArray::from_unary(array, |haystack| {
                finder.find(haystack.as_bytes()).is_some() != negate
            }),
            Predicate::IOrderedLiteralsAscii {
                segments,
                anchored_start,
                anchored_end,
            } => BooleanArray::from_unary(array, |haystack| {
                ordered_literals_match_ascii_ci(
                    haystack.as_bytes(),
                    segments,
                    *anchored_start,
                    *anchored_end,
                ) != negate
            }),
        }
    }
}

/// Returns `true` if `pattern` contains an ASCII character that folds to a
/// non-ASCII Unicode code point under Unicode simple case folding (`k`/`K` <->
/// U+212A Kelvin sign, `s`/`S` <-> U+017F Latin small letter long s).
fn has_non_ascii_case_fold(pattern: &str) -> bool {
    pattern
        .bytes()
        .any(|b| matches!(b, b'k' | b'K' | b's' | b'S'))
}

#[derive(Debug, Copy, Clone)]
struct PrefilterByte {
    idx: usize,
    lo: u8,
    mask: u8,
}

#[derive(Debug)]
struct LongAsciiNeedle {
    lower: Box<[u8]>,
    mask: Box<[u8]>,
}

/// SIMD-prefiltered ASCII case-insensitive substring matcher.
///
/// Uses a two- or three-byte bitmask prefilter over 16/32-byte chunks
/// (auto-vectorized to NEON/SSE2/AVX2 without `unsafe`), then verifies
/// candidate windows with precomputed lowercase+bitmask words: for any ASCII
/// byte `n`, `h.eq_ignore_ascii_case(&n)` is equivalent to `(h | mask) == lower`
/// where `mask = 0x20` for ASCII letters and `0x00` otherwise.
#[derive(Debug)]
pub(crate) struct AsciiCaseInsensitiveFinder {
    len: usize,
    rare: [PrefilterByte; 3],
    head_lo: u64,
    head_mask: u64,
    tail_lo: u64,
    tail_mask: u64,
    long: Option<Box<LongAsciiNeedle>>,
}

impl AsciiCaseInsensitiveFinder {
    fn new(needle: &str) -> Self {
        debug_assert!(needle.is_ascii());
        let bytes = needle.as_bytes();
        let len = bytes.len();
        let zero_byte = PrefilterByte {
            idx: 0,
            lo: 0,
            mask: 0,
        };
        if len == 0 {
            return Self {
                len: 0,
                rare: [zero_byte; 3],
                head_lo: 0,
                head_mask: 0,
                tail_lo: 0,
                tail_mask: 0,
                long: None,
            };
        }

        let mut lower = Vec::with_capacity(len);
        let mut mask = Vec::with_capacity(len);
        let mut rare0_idx = 0;
        let mut rare0_rank = u8::MAX;

        for (i, &b) in bytes.iter().enumerate() {
            let m = if b.is_ascii_alphabetic() { 0x20 } else { 0x00 };
            let lo = b | m;
            lower.push(lo);
            mask.push(m);
            let rank = ascii_byte_frequency_rank(lo, m != 0);
            if rank < rare0_rank {
                rare0_rank = rank;
                rare0_idx = i;
            }
        }

        let rare0 = PrefilterByte {
            idx: rare0_idx,
            lo: lower[rare0_idx],
            mask: mask[rare0_idx],
        };

        let rare1 = if len >= 2 {
            let mut best_idx = if rare0.idx == 0 { len - 1 } else { 0 };
            let mut best_rank = u16::MAX;
            for (i, (&lo, &m)) in lower.iter().zip(mask.iter()).enumerate() {
                if i == rare0.idx {
                    continue;
                }
                let penalty = if lo == rare0.lo { 256 } else { 0 };
                let rank = ascii_byte_frequency_rank(lo, m != 0) as u16 + penalty;
                if rank < best_rank {
                    best_rank = rank;
                    best_idx = i;
                }
            }
            PrefilterByte {
                idx: best_idx,
                lo: lower[best_idx],
                mask: mask[best_idx],
            }
        } else {
            rare0
        };

        let rare2 = if len >= 3 {
            let mut best_idx = (0..len)
                .find(|&i| i != rare0.idx && i != rare1.idx)
                .unwrap();
            let mut best_rank = u16::MAX;
            for (i, (&lo, &m)) in lower.iter().zip(mask.iter()).enumerate() {
                if i == rare0.idx || i == rare1.idx {
                    continue;
                }
                let penalty = if lo == rare0.lo || lo == rare1.lo {
                    256
                } else {
                    0
                };
                let rank = ascii_byte_frequency_rank(lo, m != 0) as u16 + penalty;
                if rank < best_rank {
                    best_rank = rank;
                    best_idx = i;
                }
            }
            PrefilterByte {
                idx: best_idx,
                lo: lower[best_idx],
                mask: mask[best_idx],
            }
        } else {
            rare1
        };

        let (head_lo, head_mask, tail_lo, tail_mask) = match len {
            1 => (0, 0, 0, 0),
            2 => (
                u16::from_ne_bytes([lower[0], lower[1]]) as u64,
                u16::from_ne_bytes([mask[0], mask[1]]) as u64,
                0,
                0,
            ),
            3 => (
                u16::from_ne_bytes([lower[0], lower[1]]) as u64,
                u16::from_ne_bytes([mask[0], mask[1]]) as u64,
                u16::from_ne_bytes([lower[1], lower[2]]) as u64,
                u16::from_ne_bytes([mask[1], mask[2]]) as u64,
            ),
            4..=7 => (
                u32::from_ne_bytes(lower[..4].try_into().unwrap()) as u64,
                u32::from_ne_bytes(mask[..4].try_into().unwrap()) as u64,
                u32::from_ne_bytes(lower[len - 4..].try_into().unwrap()) as u64,
                u32::from_ne_bytes(mask[len - 4..].try_into().unwrap()) as u64,
            ),
            _ => (
                u64::from_ne_bytes(lower[..8].try_into().unwrap()),
                u64::from_ne_bytes(mask[..8].try_into().unwrap()),
                u64::from_ne_bytes(lower[len - 8..].try_into().unwrap()),
                u64::from_ne_bytes(mask[len - 8..].try_into().unwrap()),
            ),
        };

        let long = if len > 16 {
            Some(Box::new(LongAsciiNeedle {
                lower: lower.into_boxed_slice(),
                mask: mask.into_boxed_slice(),
            }))
        } else {
            None
        };

        Self {
            len,
            rare: [rare0, rare1, rare2],
            head_lo,
            head_mask,
            tail_lo,
            tail_mask,
            long,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.len
    }

    #[inline]
    fn matches_window(&self, window: &[u8]) -> bool {
        debug_assert_eq!(window.len(), self.len);
        match self.len {
            0 => true,
            1 => (window[0] | self.rare[0].mask) == self.rare[0].lo,
            2 => {
                (u16::from_ne_bytes([window[0], window[1]]) | self.head_mask as u16)
                    == self.head_lo as u16
            }
            3 => {
                (u16::from_ne_bytes([window[0], window[1]]) | self.head_mask as u16)
                    == self.head_lo as u16
                    && (u16::from_ne_bytes([window[1], window[2]]) | self.tail_mask as u16)
                        == self.tail_lo as u16
            }
            4 => {
                (u32::from_ne_bytes([window[0], window[1], window[2], window[3]])
                    | self.head_mask as u32)
                    == self.head_lo as u32
            }
            5..=7 => {
                let head = u32::from_ne_bytes(window[..4].try_into().unwrap());
                let tail = u32::from_ne_bytes(window[self.len - 4..].try_into().unwrap());
                (head | self.head_mask as u32) == self.head_lo as u32
                    && (tail | self.tail_mask as u32) == self.tail_lo as u32
            }
            8 => {
                let head = u64::from_ne_bytes(window[..8].try_into().unwrap());
                (head | self.head_mask) == self.head_lo
            }
            9..=16 => {
                let head = u64::from_ne_bytes(window[..8].try_into().unwrap());
                let tail = u64::from_ne_bytes(window[self.len - 8..].try_into().unwrap());
                (head | self.head_mask) == self.head_lo && (tail | self.tail_mask) == self.tail_lo
            }
            _ => {
                let long = self.long.as_ref().unwrap();
                let head = u64::from_ne_bytes(window[..8].try_into().unwrap());
                if (head | self.head_mask) != self.head_lo {
                    return false;
                }
                let tail = u64::from_ne_bytes(window[self.len - 8..].try_into().unwrap());
                if (tail | self.tail_mask) != self.tail_lo {
                    return false;
                }
                let mid_end = self.len - 8;
                window[8..mid_end]
                    .iter()
                    .zip(&long.mask[8..mid_end])
                    .zip(&long.lower[8..mid_end])
                    .all(|((&h, &m), &lo)| (h | m) == lo)
            }
        }
    }

    #[inline]
    fn find(&self, haystack: &[u8]) -> Option<usize> {
        let n = self.len;
        if n == 0 {
            return Some(0);
        }
        if haystack.len() < n {
            return None;
        }
        let p0 = self.rare[0];
        if n == 1 {
            return if p0.mask != 0 {
                memchr::memchr2(p0.lo, p0.lo ^ 0x20, haystack)
            } else {
                memchr::memchr(p0.lo, haystack)
            };
        }

        let p1 = self.rare[1];
        let search_len = haystack.len() - n + 1;
        let s0 = &haystack[p0.idx..p0.idx + search_len];
        let s1 = &haystack[p1.idx..p1.idx + search_len];

        if search_len >= 32 {
            if n == 2 {
                return self.find_simd_2byte_32(s0, s1);
            }
            let p2 = self.rare[2];
            let s2 = &haystack[p2.idx..p2.idx + search_len];
            return self.find_simd_3byte_32(haystack, s0, s1, s2);
        }

        if search_len >= 16 {
            if n == 2 {
                let c0: &[u8; 16] = s0[..16].try_into().unwrap();
                let c1: &[u8; 16] = s1[..16].try_into().unwrap();
                let mask = chunk_hit_mask_2byte_16(c0, c1, p0, p1);
                if mask != 0 {
                    return Some((mask.trailing_zeros() / 8) as usize);
                }
                if search_len > 16 {
                    let tail_start = search_len - 16;
                    let c0: &[u8; 16] = s0[tail_start..].try_into().unwrap();
                    let c1: &[u8; 16] = s1[tail_start..].try_into().unwrap();
                    let mask = chunk_hit_mask_2byte_16(c0, c1, p0, p1);
                    if mask != 0 {
                        return Some(tail_start + (mask.trailing_zeros() / 8) as usize);
                    }
                }
                return None;
            }
            let p2 = self.rare[2];
            let s2 = &haystack[p2.idx..p2.idx + search_len];
            let c0: &[u8; 16] = s0[..16].try_into().unwrap();
            let c1: &[u8; 16] = s1[..16].try_into().unwrap();
            let c2: &[u8; 16] = s2[..16].try_into().unwrap();
            let mask = chunk_hit_mask_3byte_16(c0, c1, c2, p0, p1, p2);
            if mask != 0
                && let Some(pos) = self.verify_mask16(haystack, 0, mask)
            {
                return Some(pos);
            }
            if search_len > 16 {
                let tail_start = search_len - 16;
                let c0: &[u8; 16] = s0[tail_start..].try_into().unwrap();
                let c1: &[u8; 16] = s1[tail_start..].try_into().unwrap();
                let c2: &[u8; 16] = s2[tail_start..].try_into().unwrap();
                let mask = chunk_hit_mask_3byte_16(c0, c1, c2, p0, p1, p2);
                if mask != 0 {
                    return self.verify_mask16(haystack, tail_start, mask);
                }
            }
            return None;
        }

        for (pos, (&b0, &b1)) in s0.iter().zip(s1.iter()).enumerate() {
            if ((b0 | p0.mask) == p0.lo) & ((b1 | p1.mask) == p1.lo)
                && (n == 2 || self.matches_window(&haystack[pos..pos + n]))
            {
                return Some(pos);
            }
        }
        None
    }

    fn find_simd_2byte_32(&self, s0: &[u8], s1: &[u8]) -> Option<usize> {
        let p0 = self.rare[0];
        let p1 = self.rare[1];
        let search_len = s0.len();
        let (chunks0, remainder0) = s0.as_chunks::<32>();
        let (chunks1, _) = s1.as_chunks::<32>();

        for (chunk_idx, (c0, c1)) in chunks0.iter().zip(chunks1.iter()).enumerate() {
            let (a, b) = chunk_hit_mask_2byte_32(c0, c1, p0, p1);
            if (a | b) != 0 {
                let base = chunk_idx * 32;
                if a != 0 {
                    return Some(base + (a.trailing_zeros() / 8) as usize);
                }
                return Some(base + 16 + (b.trailing_zeros() / 8) as usize);
            }
        }

        if !remainder0.is_empty() {
            let tail_start = search_len - 32;
            let c0: &[u8; 32] = s0[tail_start..].try_into().unwrap();
            let c1: &[u8; 32] = s1[tail_start..].try_into().unwrap();
            let (a, b) = chunk_hit_mask_2byte_32(c0, c1, p0, p1);
            if a != 0 {
                return Some(tail_start + (a.trailing_zeros() / 8) as usize);
            }
            if b != 0 {
                return Some(tail_start + 16 + (b.trailing_zeros() / 8) as usize);
            }
        }
        None
    }

    fn find_simd_3byte_32(
        &self,
        haystack: &[u8],
        s0: &[u8],
        s1: &[u8],
        s2: &[u8],
    ) -> Option<usize> {
        let p0 = self.rare[0];
        let p1 = self.rare[1];
        let p2 = self.rare[2];
        let search_len = s0.len();
        let (chunks0, remainder0) = s0.as_chunks::<32>();
        let (chunks1, _) = s1.as_chunks::<32>();
        let (chunks2, _) = s2.as_chunks::<32>();
        let mut mismatches = 0usize;

        for (chunk_idx, ((c0, c1), c2)) in chunks0
            .iter()
            .zip(chunks1.iter())
            .zip(chunks2.iter())
            .enumerate()
        {
            let (a, b) = chunk_hit_mask_3byte_32(c0, c1, c2, p0, p1, p2);
            if (a | b) != 0 {
                let base = chunk_idx * 32;
                if a != 0 {
                    match self.verify_mask16_or_kmp(haystack, base, a, &mut mismatches) {
                        VerifyOutcome::Found(pos) => return Some(pos),
                        VerifyOutcome::NotFound => return None,
                        VerifyOutcome::Continue => {}
                    }
                }
                if b != 0 {
                    match self.verify_mask16_or_kmp(haystack, base + 16, b, &mut mismatches) {
                        VerifyOutcome::Found(pos) => return Some(pos),
                        VerifyOutcome::NotFound => return None,
                        VerifyOutcome::Continue => {}
                    }
                }
            }
        }

        if !remainder0.is_empty() {
            let tail_start = search_len - 32;
            let c0: &[u8; 32] = s0[tail_start..].try_into().unwrap();
            let c1: &[u8; 32] = s1[tail_start..].try_into().unwrap();
            let c2: &[u8; 32] = s2[tail_start..].try_into().unwrap();
            let (a, b) = chunk_hit_mask_3byte_32(c0, c1, c2, p0, p1, p2);
            if a != 0
                && let Some(pos) = self.verify_mask16(haystack, tail_start, a)
            {
                return Some(pos);
            }
            if b != 0 {
                return self.verify_mask16(haystack, tail_start + 16, b);
            }
        }
        None
    }

    #[cold]
    #[inline(never)]
    fn verify_mask16(&self, haystack: &[u8], base: usize, mut mask: u128) -> Option<usize> {
        let n = self.len;
        if n == 3 {
            return Some(base + (mask.trailing_zeros() / 8) as usize);
        }
        while mask != 0 {
            let j = (mask.trailing_zeros() / 8) as usize;
            mask &= !(0xff_u128 << (j * 8));
            let candidate = base + j;
            if self.matches_window(&haystack[candidate..candidate + n]) {
                return Some(candidate);
            }
        }
        None
    }

    #[cold]
    #[inline(never)]
    fn verify_mask16_or_kmp(
        &self,
        haystack: &[u8],
        base: usize,
        mut mask: u128,
        mismatches: &mut usize,
    ) -> VerifyOutcome {
        let n = self.len;
        if n == 3 {
            return VerifyOutcome::Found(base + (mask.trailing_zeros() / 8) as usize);
        }
        while mask != 0 {
            let j = (mask.trailing_zeros() / 8) as usize;
            mask &= !(0xff_u128 << (j * 8));
            let candidate = base + j;
            if self.matches_window(&haystack[candidate..candidate + n]) {
                return VerifyOutcome::Found(candidate);
            }
            if let Some(long) = &self.long {
                *mismatches += 1;
                if *mismatches >= 32 && candidate < *mismatches * 4 {
                    return match find_kmp_ascii_ci(&haystack[candidate + 1..], &long.lower) {
                        Some(offset) => VerifyOutcome::Found(candidate + 1 + offset),
                        None => VerifyOutcome::NotFound,
                    };
                }
            }
        }
        VerifyOutcome::Continue
    }
}

enum VerifyOutcome {
    Found(usize),
    NotFound,
    Continue,
}

#[inline(always)]
fn chunk_hit_mask_2byte_16(
    c0: &[u8; 16],
    c1: &[u8; 16],
    p0: PrefilterByte,
    p1: PrefilterByte,
) -> u128 {
    let mut hit = [0u8; 16];
    for j in 0..16 {
        hit[j] = u8::from(((c0[j] | p0.mask) == p0.lo) & ((c1[j] | p1.mask) == p1.lo));
    }
    u128::from_le_bytes(hit)
}

#[inline(always)]
fn chunk_hit_mask_2byte_32(
    c0: &[u8; 32],
    c1: &[u8; 32],
    p0: PrefilterByte,
    p1: PrefilterByte,
) -> (u128, u128) {
    let mut hit = [0u8; 32];
    for j in 0..32 {
        hit[j] = u8::from(((c0[j] | p0.mask) == p0.lo) & ((c1[j] | p1.mask) == p1.lo));
    }
    (
        u128::from_le_bytes(hit[..16].try_into().unwrap()),
        u128::from_le_bytes(hit[16..].try_into().unwrap()),
    )
}

#[inline(always)]
fn chunk_hit_mask_3byte_16(
    c0: &[u8; 16],
    c1: &[u8; 16],
    c2: &[u8; 16],
    p0: PrefilterByte,
    p1: PrefilterByte,
    p2: PrefilterByte,
) -> u128 {
    let mut hit = [0u8; 16];
    for j in 0..16 {
        hit[j] = u8::from(
            ((c0[j] | p0.mask) == p0.lo)
                & ((c1[j] | p1.mask) == p1.lo)
                & ((c2[j] | p2.mask) == p2.lo),
        );
    }
    u128::from_le_bytes(hit)
}

#[inline(always)]
fn chunk_hit_mask_3byte_32(
    c0: &[u8; 32],
    c1: &[u8; 32],
    c2: &[u8; 32],
    p0: PrefilterByte,
    p1: PrefilterByte,
    p2: PrefilterByte,
) -> (u128, u128) {
    let mut hit = [0u8; 32];
    for j in 0..32 {
        hit[j] = u8::from(
            ((c0[j] | p0.mask) == p0.lo)
                & ((c1[j] | p1.mask) == p1.lo)
                & ((c2[j] | p2.mask) == p2.lo),
        );
    }
    (
        u128::from_le_bytes(hit[..16].try_into().unwrap()),
        u128::from_le_bytes(hit[16..].try_into().unwrap()),
    )
}

/// Linear-time KMP fallback for long ASCII needles when the prefilter sees
/// excessive false positives on adversarial inputs.
fn find_kmp_ascii_ci(haystack: &[u8], lower: &[u8]) -> Option<usize> {
    let n = lower.len();
    let mut lps = vec![0usize; n];
    let mut prefix_len = 0;
    let mut i = 1;
    while i < n {
        if lower[i] == lower[prefix_len] {
            prefix_len += 1;
            lps[i] = prefix_len;
            i += 1;
        } else if prefix_len != 0 {
            prefix_len = lps[prefix_len - 1];
        } else {
            lps[i] = 0;
            i += 1;
        }
    }

    let mut j = 0;
    for (idx, &b) in haystack.iter().enumerate() {
        let lb = b.to_ascii_lowercase();
        while j > 0 && lb != lower[j] {
            j = lps[j - 1];
        }
        if lb == lower[j] {
            j += 1;
            if j == n {
                return Some(idx + 1 - n);
            }
        }
    }
    None
}

/// Lower rank means rarer in typical text and better as a SIMD prefilter byte.
fn ascii_byte_frequency_rank(lower: u8, is_alpha: bool) -> u8 {
    if !is_alpha {
        return match lower {
            b' ' => 120,
            b'0'..=b'9' => 35,
            b'-' | b'_' | b'.' | b'/' | b':' => 20,
            _ => 10,
        };
    }
    match lower {
        b'z' => 50,
        b'q' => 52,
        b'j' => 54,
        b'x' => 56,
        b'k' => 60,
        b'v' => 65,
        b'b' => 72,
        b'p' => 78,
        b'y' => 82,
        b'g' => 86,
        b'w' => 90,
        b'f' => 94,
        b'm' => 100,
        b'u' => 106,
        b'c' => 112,
        b'd' => 122,
        b'l' => 128,
        b'h' => 136,
        b'r' => 144,
        b's' => 152,
        b'n' => 160,
        b'i' => 168,
        b'o' => 176,
        b'a' => 184,
        b't' => 192,
        b'e' => 205,
        _ => 10,
    }
}

fn ordered_literals_match_ascii_ci(
    haystack: &[u8],
    segments: &[AsciiCaseInsensitiveFinder],
    anchored_start: bool,
    anchored_end: bool,
) -> bool {
    let mut cursor = 0;
    let next = if anchored_start {
        let first = &segments[0];
        if haystack.len() < first.len() || !first.matches_window(&haystack[..first.len()]) {
            return false;
        }
        cursor = first.len();
        1
    } else {
        0
    };

    let searchable_end = segments.len() - usize::from(anchored_end);
    for finder in &segments[next..searchable_end] {
        let Some(position) = finder.find(&haystack[cursor..]) else {
            return false;
        };
        cursor += position + finder.len();
    }

    if !anchored_end {
        return true;
    }
    let last = segments.last().unwrap();
    let rem = &haystack[cursor..];
    rem.len() >= last.len() && last.matches_window(&rem[rem.len() - last.len()..])
}

fn ordered_literals_match(
    haystack: &[u8],
    segments: &[Finder<'_>],
    anchored_start: bool,
    anchored_end: bool,
) -> bool {
    let mut cursor = 0;
    let next = if anchored_start {
        let first = segments[0].needle();
        if !haystack.starts_with(first) {
            return false;
        }
        cursor = first.len();
        1
    } else {
        0
    };

    let searchable_end = segments.len() - usize::from(anchored_end);
    for finder in &segments[next..searchable_end] {
        let Some(position) = finder.find(&haystack[cursor..]) else {
            return false;
        };
        cursor += position + finder.needle().len();
    }

    !anchored_end || haystack[cursor..].ends_with(segments.last().unwrap().needle())
}

fn equals_bytes(lhs: &[u8], rhs: &[u8], byte_eq_kernel: impl Fn((&u8, &u8)) -> bool) -> bool {
    lhs.len() == rhs.len() && zip(lhs, rhs).all(byte_eq_kernel)
}

/// This is faster than `str::starts_with` for small strings.
/// See <https://github.com/apache/arrow-rs/issues/6107> for more details.
fn starts_with(haystack: &str, needle: &str, byte_eq_kernel: impl Fn((&u8, &u8)) -> bool) -> bool {
    if needle.len() > haystack.len() {
        false
    } else {
        zip(haystack.as_bytes(), needle.as_bytes()).all(byte_eq_kernel)
    }
}
/// This is faster than `str::ends_with` for small strings.
/// See <https://github.com/apache/arrow-rs/issues/6107> for more details.
fn ends_with(haystack: &str, needle: &str, byte_eq_kernel: impl Fn((&u8, &u8)) -> bool) -> bool {
    if needle.len() > haystack.len() {
        false
    } else {
        zip(
            haystack.as_bytes().iter().rev(),
            needle.as_bytes().iter().rev(),
        )
        .all(byte_eq_kernel)
    }
}

fn equals_kernel((n, h): (&u8, &u8)) -> bool {
    n == h
}

fn equals_ignore_ascii_case_kernel((n, h): (&u8, &u8)) -> bool {
    n.eq_ignore_ascii_case(h)
}

/// Transforms a like `pattern` to a regex compatible pattern. To achieve that, it does:
///
/// 1. Replace `LIKE` multi-character wildcards `%` => `.*` (unless they're at the start or end of the pattern,
///    where the regex is just truncated - e.g. `%foo%` => `foo` rather than `^.*foo.*$`)
/// 2. Replace `LIKE` single-character wildcards `_` => `.`
/// 3. Escape regex meta characters to match them and not be evaluated as regex special chars. e.g. `.` => `\\.`
/// 4. Replace escaped `LIKE` wildcards removing the escape characters to be able to match it as a regex. e.g. `\\%` => `%`
fn regex_like(pattern: &str, case_insensitive: bool) -> Result<Regex, ArrowError> {
    let mut result = String::with_capacity(pattern.len() * 2);
    let mut chars_iter = pattern.chars().peekable();
    match chars_iter.peek() {
        // if the pattern starts with `%`, we avoid starting the regex with a slow but meaningless `^.*`
        Some('%') => {
            chars_iter.next();
        }
        _ => result.push('^'),
    }

    while let Some(c) = chars_iter.next() {
        match c {
            '\\' => {
                match chars_iter.peek() {
                    Some(&next) => {
                        if regex_syntax::is_meta_character(next) {
                            result.push('\\');
                        }
                        result.push(next);
                        // Skipping the next char as it is already appended
                        chars_iter.next();
                    }
                    None => {
                        // Trailing backslash in the pattern. E.g. PostgreSQL and Trino treat it as an error, but e.g. Snowflake treats it as a literal backslash
                        result.push('\\');
                        result.push('\\');
                    }
                }
            }
            '%' => result.push_str(".*"),
            '_' => result.push('.'),
            c => {
                if regex_syntax::is_meta_character(c) {
                    result.push('\\');
                }
                result.push(c);
            }
        }
    }
    // instead of ending the regex with `.*$` and making it needlessly slow, we just end the regex
    if result.ends_with(".*") {
        result.pop();
        result.pop();
    } else {
        result.push('$');
    }
    RegexBuilder::new(&result)
        .case_insensitive(case_insensitive)
        .dot_matches_new_line(true)
        .build()
        .map_err(|e| {
            ArrowError::InvalidArgumentError(format!(
                "Unable to build regex from LIKE pattern: {e}"
            ))
        })
}

fn contains_like_pattern(pattern: &str) -> bool {
    memchr3(b'%', b'_', b'\\', pattern.as_bytes()).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::StringArray;

    fn ordered_literal_haystacks() -> Vec<String> {
        let mut haystacks = vec![
            "ababaaba".to_owned(),
            "a---b---c---d".to_owned(),
            "éa\nbé".to_owned(),
            "abxxb".to_owned(),
            "ababa".to_owned(),
            "abaaba".to_owned(),
            "a\nb".to_owned(),
            "éa".to_owned(),
            "ééa".to_owned(),
            "special customer requests".to_owned(),
        ];
        let mut frontier = vec![String::new()];
        for _ in 0..5 {
            haystacks.extend(frontier.iter().cloned());
            frontier = frontier
                .iter()
                .flat_map(|s| ["a", "b", "é", "\n"].map(|c| format!("{s}{c}")))
                .collect();
        }
        haystacks.extend(frontier);

        haystacks
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_ordered_literals_matches_existing_regex() {
        let patterns = [
            "%a%b%",
            "%aba%aba%",
            "%a%b",
            "a%b%",
            "a%b",
            "%%a%%%b%%",
            "%é%a%",
            "a%\nb",
            "special%requests",
            "%special%requests%",
        ];
        let haystacks = ordered_literal_haystacks();

        for pattern in patterns {
            let fast = Predicate::like(pattern).unwrap();
            assert!(matches!(fast, Predicate::OrderedLiterals { .. }));
            let regex = regex_like(pattern, false).unwrap();
            for haystack in &haystacks {
                assert_eq!(
                    fast.evaluate(haystack),
                    regex.is_match(haystack),
                    "pattern={pattern:?}, haystack={haystack:?}"
                );
            }
        }

        assert!(!Predicate::like("%aba%aba%").unwrap().evaluate("ababa"));
        assert!(Predicate::like("%a%b").unwrap().evaluate("abxxb"));
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_ordered_literals_generated_patterns_match_regex() {
        let haystacks = ordered_literal_haystacks();

        let mut patterns = Vec::new();
        for first in ["a", "b", "aba", "é"] {
            for second in ["a", "b", "aba", "é"] {
                for third in ["a", "b", "aba"] {
                    for separator in ["%", "%%"] {
                        for prefix in ["", "%"] {
                            for suffix in ["", "%"] {
                                patterns.push(format!(
                                    "{prefix}{first}{separator}{second}{separator}{third}{suffix}"
                                ));
                            }
                        }
                    }
                }
            }
        }
        for literals in [
            ["a", "b", "c", "d"],
            ["aba", "a", "aba", "b"],
            ["é", "a", "b", "é"],
        ] {
            for separator in ["%", "%%"] {
                for prefix in ["", "%"] {
                    for suffix in ["", "%"] {
                        patterns.push(format!(
                            "{prefix}{}{separator}{}{separator}{}{separator}{}{suffix}",
                            literals[0], literals[1], literals[2], literals[3]
                        ));
                    }
                }
            }
        }

        for pattern in &patterns {
            let fast = Predicate::like(pattern).unwrap();
            assert!(matches!(fast, Predicate::OrderedLiterals { .. }));
            let regex = regex_like(pattern, false).unwrap();
            for haystack in &haystacks {
                assert_eq!(
                    fast.evaluate(haystack),
                    regex.is_match(haystack),
                    "pattern={pattern:?}, haystack={haystack:?}"
                );
            }
        }
    }

    #[test]
    fn test_ordered_literals_array_nulls_and_negation() {
        let pattern = "%a%b";
        let fast = Predicate::like(pattern).unwrap();
        let regex = Predicate::Regex(regex_like(pattern, false).unwrap());
        let utf8 = StringArray::from(vec![Some("abxxb"), None, Some("ababa"), Some("b")]);
        let view = StringViewArray::from(vec![Some("abxxb"), None, Some("ababa"), Some("b")]);
        for negate in [false, true] {
            assert_eq!(
                fast.evaluate_array(&utf8, negate),
                regex.evaluate_array(&utf8, negate)
            );
            assert_eq!(
                fast.evaluate_array(&view, negate),
                regex.evaluate_array(&view, negate)
            );
        }
    }

    #[test]
    fn test_ordered_literals_unsupported_patterns_use_regex() {
        for pattern in [r"%a\%b%", r"%a\_b%", r"%a\\b%", "%a_b%"] {
            assert!(matches!(
                Predicate::like(pattern).unwrap(),
                Predicate::Regex(_)
            ));
        }
    }

    #[test]
    fn test_regex_like() {
        let test_cases = [
            // %..%
            (r"%foobar%", r"foobar"),
            // ..%..
            (r"foo%bar", r"^foo.*bar$"),
            // .._..
            (r"foo_bar", r"^foo.bar$"),
            // escaped wildcards
            (r"\%\_", r"^%_$"),
            // escaped non-wildcard
            (r"\a", r"^a$"),
            // escaped escape and wildcard
            (r"\\%", r"^\\"),
            // escaped escape and non-wildcard
            (r"\\a", r"^\\a$"),
            // regex meta character
            (r".", r"^\.$"),
            (r"$", r"^\$$"),
            (r"\\", r"^\\$"),
        ];

        for (like_pattern, expected_regexp) in test_cases {
            let r = regex_like(like_pattern, false).unwrap();
            assert_eq!(r.to_string(), expected_regexp);
        }
    }

    #[test]
    fn test_contains() {
        assert!(Predicate::contains("hay").evaluate("haystack"));
        assert!(Predicate::contains("haystack").evaluate("haystack"));
        assert!(Predicate::contains("h").evaluate("haystack"));
        assert!(Predicate::contains("k").evaluate("haystack"));
        assert!(Predicate::contains("stack").evaluate("haystack"));
        assert!(Predicate::contains("sta").evaluate("haystack"));
        assert!(Predicate::contains("stack").evaluate("hay£stack"));
        assert!(Predicate::contains("y£s").evaluate("hay£stack"));
        assert!(Predicate::contains("£").evaluate("hay£stack"));
        assert!(Predicate::contains("a").evaluate("a"));
        // not matching
        assert!(!Predicate::contains("hy").evaluate("haystack"));
        assert!(!Predicate::contains("stackx").evaluate("haystack"));
        assert!(!Predicate::contains("x").evaluate("haystack"));
        assert!(!Predicate::contains("haystack haystack").evaluate("haystack"));
    }

    #[test]
    fn test_starts_with() {
        assert!(Predicate::StartsWith("hay").evaluate("haystack"));
        assert!(Predicate::StartsWith("h£ay").evaluate("h£aystack"));
        assert!(Predicate::StartsWith("haystack").evaluate("haystack"));
        assert!(Predicate::StartsWith("ha").evaluate("haystack"));
        assert!(Predicate::StartsWith("h").evaluate("haystack"));
        assert!(Predicate::StartsWith("").evaluate("haystack"));

        assert!(!Predicate::StartsWith("stack").evaluate("haystack"));
        assert!(!Predicate::StartsWith("haystacks").evaluate("haystack"));
        assert!(!Predicate::StartsWith("HAY").evaluate("haystack"));
        assert!(!Predicate::StartsWith("h£ay").evaluate("haystack"));
        assert!(!Predicate::StartsWith("hay").evaluate("h£aystack"));
    }

    #[test]
    fn test_ends_with() {
        assert!(Predicate::EndsWith("stack").evaluate("haystack"));
        assert!(Predicate::EndsWith("st£ack").evaluate("hayst£ack"));
        assert!(Predicate::EndsWith("haystack").evaluate("haystack"));
        assert!(Predicate::EndsWith("ck").evaluate("haystack"));
        assert!(Predicate::EndsWith("k").evaluate("haystack"));
        assert!(Predicate::EndsWith("").evaluate("haystack"));

        assert!(!Predicate::EndsWith("hay").evaluate("haystack"));
        assert!(!Predicate::EndsWith("STACK").evaluate("haystack"));
        assert!(!Predicate::EndsWith("haystacks").evaluate("haystack"));
        assert!(!Predicate::EndsWith("xhaystack").evaluate("haystack"));
        assert!(!Predicate::EndsWith("st£ack").evaluate("haystack"));
        assert!(!Predicate::EndsWith("stack").evaluate("hayst£ack"));
    }

    #[test]
    fn test_istarts_with() {
        assert!(Predicate::IStartsWithAscii("hay").evaluate("haystack"));
        assert!(Predicate::IStartsWithAscii("hay").evaluate("HAYSTACK"));
        assert!(Predicate::IStartsWithAscii("HAY").evaluate("haystack"));
        assert!(Predicate::IStartsWithAscii("HaY").evaluate("haystack"));
        assert!(Predicate::IStartsWithAscii("hay").evaluate("HaYsTaCk"));
        assert!(Predicate::IStartsWithAscii("HAY").evaluate("HaYsTaCk"));
        assert!(Predicate::IStartsWithAscii("haystack").evaluate("HaYsTaCk"));
        assert!(Predicate::IStartsWithAscii("HaYsTaCk").evaluate("HaYsTaCk"));
        assert!(Predicate::IStartsWithAscii("").evaluate("HaYsTaCk"));

        assert!(!Predicate::IStartsWithAscii("stack").evaluate("haystack"));
        assert!(!Predicate::IStartsWithAscii("haystacks").evaluate("haystack"));
        assert!(!Predicate::IStartsWithAscii("h.ay").evaluate("haystack"));
        assert!(!Predicate::IStartsWithAscii("hay").evaluate("h£aystack"));
    }

    #[test]
    fn test_iends_with() {
        assert!(Predicate::IEndsWithAscii("stack").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("STACK").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("StAcK").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("stack").evaluate("HAYSTACK"));
        assert!(Predicate::IEndsWithAscii("STACK").evaluate("HAYSTACK"));
        assert!(Predicate::IEndsWithAscii("StAcK").evaluate("HAYSTACK"));
        assert!(Predicate::IEndsWithAscii("stack").evaluate("HAYsTaCk"));
        assert!(Predicate::IEndsWithAscii("STACK").evaluate("HAYsTaCk"));
        assert!(Predicate::IEndsWithAscii("StAcK").evaluate("HAYsTaCk"));
        assert!(Predicate::IEndsWithAscii("haystack").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("HAYSTACK").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("haystack").evaluate("HAYSTACK"));
        assert!(Predicate::IEndsWithAscii("ck").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("cK").evaluate("haystack"));
        assert!(Predicate::IEndsWithAscii("ck").evaluate("haystacK"));
        assert!(Predicate::IEndsWithAscii("").evaluate("haystack"));

        assert!(!Predicate::IEndsWithAscii("hay").evaluate("haystack"));
        assert!(!Predicate::IEndsWithAscii("stac").evaluate("HAYSTACK"));
        assert!(!Predicate::IEndsWithAscii("haystacks").evaluate("haystack"));
        assert!(!Predicate::IEndsWithAscii("stack").evaluate("haystac£k"));
        assert!(!Predicate::IEndsWithAscii("xhaystack").evaluate("haystack"));
    }

    #[test]
    fn test_ilike_non_ascii_case_fold_matches_regex_syntax() {
        for byte in 0u8..=127u8 {
            let ch = byte as char;
            let mut class =
                regex_syntax::hir::ClassUnicode::new([regex_syntax::hir::ClassUnicodeRange::new(
                    ch, ch,
                )]);
            class.case_fold_simple();
            let folds_outside_ascii = class.iter().any(|range| !range.end().is_ascii());
            let mut buf = [0u8; 4];
            let s = ch.encode_utf8(&mut buf);
            assert_eq!(
                has_non_ascii_case_fold(s),
                folds_outside_ascii,
                "case-fold mismatch for ASCII byte 0x{byte:02x} ({ch:?})"
            );
        }
    }

    #[test]
    fn test_ilike_ascii_fast_path_selection_and_lazy_is_ascii() {
        // Patterns without k/K/s/S never need to scan the haystack for ASCII.
        type PredicateCheck = fn(&Predicate<'_>) -> bool;
        let no_ascii_scan_cases: [(&str, PredicateCheck); 13] = [
            ("", |p| matches!(p, Predicate::IEqAscii(""))),
            ("%", |p| matches!(p, Predicate::IStartsWithAscii(""))),
            ("%%%", |p| matches!(p, Predicate::IStartsWithAscii(""))),
            ("xxXX", |p| matches!(p, Predicate::IEqAscii("xxXX"))),
            ("XXXx%", |p| {
                matches!(p, Predicate::IStartsWithAscii("XXXx"))
            }),
            ("%xXXx", |p| matches!(p, Predicate::IEndsWithAscii("xXXx"))),
            ("%xxXX%", |p| matches!(p, Predicate::IContainsAscii(_))),
            ("%%xxXX%%", |p| matches!(p, Predicate::IContainsAscii(_))),
            ("%foo%bar%", |p| {
                matches!(
                    p,
                    Predicate::IOrderedLiteralsAscii {
                        anchored_start: false,
                        anchored_end: false,
                        ..
                    }
                )
            }),
            ("foo%bar", |p| {
                matches!(
                    p,
                    Predicate::IOrderedLiteralsAscii {
                        anchored_start: true,
                        anchored_end: true,
                        ..
                    }
                )
            }),
            // Unsupported wildcards/escapes/non-ASCII must also skip is_ascii().
            ("%xx_xX%", |p| matches!(p, Predicate::Regex(_))),
            (r"%a\%b%", |p| matches!(p, Predicate::Regex(_))),
            ("%café%", |p| matches!(p, Predicate::Regex(_))),
        ];
        for (pattern, check) in no_ascii_scan_cases {
            let mut called = false;
            let pred = Predicate::ilike(pattern, || {
                called = true;
                true
            })
            .unwrap();
            assert!(!called, "is_ascii() should not be called for {pattern:?}");
            assert!(check(&pred), "unexpected predicate variant for {pattern:?}");
        }

        // Patterns containing k/K/s/S consult is_ascii() lazily and fall back to Regex on non-ASCII.
        for pattern in [
            "stock",
            "Start%",
            "%stack",
            "%special%",
            "%special%requests%",
        ] {
            let mut calls_ascii = 0;
            let fast = Predicate::ilike(pattern, || {
                calls_ascii += 1;
                true
            })
            .unwrap();
            assert_eq!(calls_ascii, 1);
            assert!(!matches!(fast, Predicate::Regex(_)));

            let mut calls_utf8 = 0;
            let fallback = Predicate::ilike(pattern, || {
                calls_utf8 += 1;
                false
            })
            .unwrap();
            assert_eq!(calls_utf8, 1);
            assert!(matches!(fallback, Predicate::Regex(_)));
        }

        // Verify Kelvin sign (U+212A) and long s (U+017F) still match via Regex fallback.
        assert!(
            Predicate::ilike("%k%", || false)
                .unwrap()
                .evaluate("temp \u{212a} value")
        );
        assert!(
            Predicate::ilike("%special%requests%", || false)
                .unwrap()
                .evaluate("\u{017f}pecial reque\u{017f}ts")
        );
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Exhaustive oracle over many patterns
    fn test_ilike_ascii_contains_and_ordered_literals_match_regex() {
        // Needle lengths covering 1, 2, 3, 4, 5..7, 8, 9..16, and >16 (long path).
        let needles = [
            "a",
            "1",
            "^",
            "@",
            "[",
            "aB",
            "x^",
            "AbC",
            "xxXX",
            "aB^1@",
            "pReFiX",
            "Special",
            "ReQuEsTs",
            "NineChars",
            "TwelveChar12",
            "SixteenBytes1234",
            "SeventeenBytes123",
            "TwentyFourByteNeedle1234",
            "ThirtyTwoByteNeedleForSimd32Test",
        ];

        // Non-alphabetic characters whose XOR-0x20 counterparts could falsely match
        // if the alpha bitmask were misapplied (`@` <-> `` ` ``, `[` <-> `{`, `^` <-> `~`).
        let mut haystacks = vec![
            String::new(),
            "a".to_owned(),
            "`".to_owned(),
            "{".to_owned(),
            "~".to_owned(),
            "ab`{~\n\0".to_owned(),
            "éA\nbé".to_owned(),
            "🚀xXxX🦀".to_owned(),
            "Ab~1@".to_owned(),
            "aB~1`".to_owned(),
        ];

        // Generate haystacks placing each needle at boundary positions around 0, 15, 16, 31, 32, 33, 64.
        for &needle in &needles {
            let flipped: String = needle
                .chars()
                .map(|c| {
                    if c.is_ascii_lowercase() {
                        c.to_ascii_uppercase()
                    } else {
                        c.to_ascii_lowercase()
                    }
                })
                .collect();
            for prefix_len in [0, 1, 14, 15, 16, 17, 30, 31, 32, 33, 63, 64] {
                for suffix_len in [0, 1, 15, 16, 32] {
                    let prefix = "z".repeat(prefix_len);
                    let suffix = "y".repeat(suffix_len);
                    haystacks.push(format!("{prefix}{flipped}{suffix}"));
                }
            }
            // Near-miss: differ only in last byte (or non-alpha bit-5 flip)
            if needle.len() >= 2 {
                let mut near = flipped.clone();
                near.pop();
                near.push('!');
                haystacks.push(format!("{}{near}{}", "q".repeat(33), "w".repeat(33)));
            }
        }

        // Adversarial repeating input for long needle (>16) exercising KMP fallback.
        let adv_needle = format!("{}B", "a".repeat(24));
        let adv_prefix = format!("{}c", "a".repeat(24)).repeat(40);
        haystacks.push(format!("{adv_prefix}{}b", "A".repeat(24)));
        haystacks.push(adv_prefix);

        for needle in needles.iter().copied().chain([adv_needle.as_str()]) {
            let pattern = format!("%{needle}%");
            let fast = Predicate::ilike(&pattern, || true).unwrap();
            assert!(matches!(fast, Predicate::IContainsAscii(_)));
            let regex = regex_like(&pattern, true).unwrap();
            for haystack in &haystacks {
                if has_non_ascii_case_fold(&pattern) && !haystack.is_ascii() {
                    continue;
                }
                assert_eq!(
                    fast.evaluate(haystack),
                    regex.is_match(haystack),
                    "pattern={pattern:?}, haystack={haystack:?}"
                );
            }
        }

        // Multi-literal ordered patterns (anchored & unanchored, repeated `%`, newlines).
        let multi_patterns = [
            "%a%b%",
            "%AbA%aBa%",
            "%a%b",
            "a%b%",
            "a%b",
            "%%a%%%b%%",
            "a%\nb",
            "special%requests",
            "%special%requests%",
            "%SPECIAL%PENDING%REQUESTS%",
            "prefix-%1234%END",
        ];
        let mut multi_haystacks = ordered_literal_haystacks();
        multi_haystacks.extend([
            "SPECIAL customer REQUESTS".to_owned(),
            "special PENDING requests".to_owned(),
            "SPECIAL requests PENDING".to_owned(),
            "ABABA".to_owned(),
            "ABAABA".to_owned(),
            "A\nB".to_owned(),
            "PREFIX-middle-1234-tail-end".to_owned(),
            "PREFIX-middle-1234-tail-en".to_owned(),
            "éA\nBé".to_owned(),
        ]);

        for pattern in multi_patterns {
            let fast = Predicate::ilike(pattern, || true).unwrap();
            assert!(matches!(fast, Predicate::IOrderedLiteralsAscii { .. }));
            let regex = regex_like(pattern, true).unwrap();
            for haystack in &multi_haystacks {
                if has_non_ascii_case_fold(pattern) && !haystack.is_ascii() {
                    continue;
                }
                assert_eq!(
                    fast.evaluate(haystack),
                    regex.is_match(haystack),
                    "pattern={pattern:?}, haystack={haystack:?}"
                );
            }
        }
    }

    #[test]
    fn test_ilike_ascii_arrays_nulls_negation_and_views() {
        let values = vec![
            Some("abXXb"),
            None,
            Some("PREFIX-long-string-exceeding-12-bytes-END"),
            Some("short"),
            Some("é-xxXX-é"),
            Some("prefix-long-string-without-tail"),
            Some("SPECIAL pending REQUESTS"),
            Some(""),
        ];
        let utf8 = StringArray::from(values.clone());
        let view = StringViewArray::from(values);

        for pattern in [
            "%xxXX%",
            "XXXx%",
            "%xXXx",
            "PREFIX-%",
            "%-END",
            "%prefix-%end",
            "%special%requests%",
            "%%",
        ] {
            let regex = Predicate::Regex(regex_like(pattern, true).unwrap());
            let fast_utf8 = Predicate::ilike(pattern, || utf8.is_ascii()).unwrap();
            let fast_view = Predicate::ilike(pattern, || view.is_ascii()).unwrap();
            for negate in [false, true] {
                assert_eq!(
                    fast_utf8.evaluate_array(&utf8, negate),
                    regex.evaluate_array(&utf8, negate),
                    "utf8 pattern={pattern:?}, negate={negate}"
                );
                assert_eq!(
                    fast_view.evaluate_array(&view, negate),
                    regex.evaluate_array(&view, negate),
                    "view pattern={pattern:?}, negate={negate}"
                );
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Seeded differential oracle over random haystacks and patterns
    fn test_ilike_seeded_differential_oracle_matches_regex() {
        let mut state: u64 = 0x5eed_cafe_1234_5678;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        let ascii_alphabet: &[char] = &[
            'a', 'A', 'b', 'B', 'c', 'C', 'k', 'K', 's', 'S', 'x', 'X', '0', '_', '@', '`', '[',
            '{', ' ', '\n',
        ];
        let utf8_alphabet: &[char] = &[
            'a', 'A', 'b', 'B', 'k', 'K', 's', 'S', 'x', 'X', '_', '\u{212a}', '\u{017f}', 'é',
            'É', '\n',
        ];

        let mut make_strings = |alphabet: &[char], count: usize| -> Vec<String> {
            (0..count)
                .map(|_| {
                    let len = (next() % 80) as usize;
                    (0..len)
                        .map(|_| alphabet[(next() as usize) % alphabet.len()])
                        .collect()
                })
                .collect()
        };

        let ascii_haystacks = make_strings(ascii_alphabet, 128);
        let utf8_haystacks = make_strings(utf8_alphabet, 128);
        let pat_chars: &[char] = &['a', 'A', 'b', 'B', 'k', 's', 'x', 'X', '0', '@', ' '];

        let mut patterns = Vec::with_capacity(96);
        for _ in 0..96 {
            let num_segs = 1 + (next() as usize % 4);
            let mut pat = String::new();
            if next() % 2 == 0 {
                pat.push('%');
            }
            for seg_idx in 0..num_segs {
                if seg_idx > 0 {
                    pat.push('%');
                    if next() % 4 == 0 {
                        pat.push('%');
                    }
                }
                let seg_len = 1 + (next() as usize % 20);
                for _ in 0..seg_len {
                    pat.push(pat_chars[(next() as usize) % pat_chars.len()]);
                }
            }
            if next() % 2 == 0 {
                pat.push('%');
            }
            patterns.push(pat);
        }

        for (is_ascii, haystacks) in [(true, &ascii_haystacks), (false, &utf8_haystacks)] {
            for pattern in &patterns {
                let fast = Predicate::ilike(pattern, || is_ascii).unwrap();
                let regex = regex_like(pattern, true).unwrap();
                for haystack in haystacks {
                    assert_eq!(
                        fast.evaluate(haystack),
                        regex.is_match(haystack),
                        "is_ascii={is_ascii}, pattern={pattern:?}, haystack={haystack:?}"
                    );
                }
            }
        }
    }
}
