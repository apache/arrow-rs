// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::mem;

use super::rle::RleEncoder;

use crate::data_type::AsBytes;
use crate::util::bit_util::num_required_bits;

/// Encoder for definition/repetition levels.
/// Currently only supports Rle and BitPacked (dev/null) encoding, including v2.
pub enum LevelEncoder {
    Rle(RleEncoder),
    RleV2(RleEncoder),
}

impl LevelEncoder {
    /// Creates a new streaming level encoder for Data Page v1.
    ///
    /// This does not require knowing the number of values
    /// upfront, making it suitable for incremental encoding where levels are fed in
    /// as they arrive via [`put_with_observer`](Self::put_with_observer).
    pub fn v1_streaming(max_level: i16) -> Self {
        let bit_width = num_required_bits(max_level as u64);
        // Reserve space for length header
        let buffer = vec![0u8; 4];
        LevelEncoder::Rle(RleEncoder::new_from_buf(bit_width, buffer))
    }

    /// Creates a new streaming RLE level encoder for Data Page v2.
    ///
    /// This does not require knowing the number of values
    /// upfront, making it suitable for incremental encoding where levels are fed in
    /// as they arrive via [`put_with_observer`](Self::put_with_observer).
    pub fn v2_streaming(max_level: i16) -> Self {
        let bit_width = num_required_bits(max_level as u64);
        LevelEncoder::RleV2(RleEncoder::new_from_buf(bit_width, Vec::new()))
    }

    /// Put/encode levels vector into this level encoder and call
    /// `observer(value, count)` for every `count` consecutive copies of `value`
    /// encountered during encoding. The counts sum to `buffer.len()`.
    ///
    /// Returns number of encoded values that are less than or equal to length
    /// of the input buffer.
    ///
    /// This method does **not** flush the underlying encoder, so it can be called
    /// incrementally across multiple batches without forcing run boundaries.
    /// The encoder is flushed automatically when [`consume`](Self::consume) is called.
    #[inline]
    pub fn put_with_observer<F>(&mut self, buffer: &[i16], observer: F) -> usize
    where
        F: FnMut(i16, usize),
    {
        match *self {
            LevelEncoder::Rle(ref mut encoder) | LevelEncoder::RleV2(ref mut encoder) => {
                encoder.put_batch_with_observer(buffer, observer);
                buffer.len()
            }
        }
    }

    /// Encode `count` repetitions of a single level value, calling
    /// `observer(value, count)` exactly once.
    ///
    /// This can be used to encode uniform runs without allocating a level
    /// buffer. Like [`Self::put_with_observer`], but specialized for a single
    /// repeated level value.
    ///
    /// This is O(1) amortized for RLE-based encoders (after a small warmup).
    #[inline]
    pub fn put_n_with_observer<F>(&mut self, value: i16, count: usize, mut observer: F)
    where
        F: FnMut(i16, usize),
    {
        let encoder = match *self {
            LevelEncoder::Rle(ref mut encoder) | LevelEncoder::RleV2(ref mut encoder) => encoder,
        };

        // Feed values individually until the encoder enters RLE accumulation
        // mode for this value, or until we've encoded everything.
        let mut remaining = count;
        while remaining > 0 && !encoder.is_accumulating_rle(value as u64) {
            encoder.put(value as u64);
            remaining -= 1;
        }
        // If we're now in accumulation mode, bulk-extend the rest.
        if remaining > 0 {
            encoder.extend_run(remaining);
        }
        observer(value, count);
    }

    /// Finalizes level encoder, flush all intermediate buffers and return resulting
    /// encoded buffer. Returned buffer is already truncated to encoded bytes only.
    #[inline]
    #[cfg_attr(all(not(feature = "experimental"), not(test)), expect(unused))]
    pub fn consume(self) -> Vec<u8> {
        match self {
            LevelEncoder::Rle(encoder) => {
                let mut encoded_data = encoder.consume();
                // Account for the buffer offset
                let encoded_len = encoded_data.len() - mem::size_of::<i32>();
                let len = (encoded_len as i32).to_le();
                let len_bytes = len.as_bytes();
                encoded_data[0..len_bytes.len()].copy_from_slice(len_bytes);
                encoded_data
            }
            LevelEncoder::RleV2(encoder) => encoder.consume(),
        }
    }

    /// Flushes all intermediate buffers, passes the encoded data to `f`, then
    /// resets the encoder for reuse while retaining the buffer allocation.
    #[inline]
    pub fn flush_to<F, R>(&mut self, f: F) -> R
    where
        F: FnOnce(&[u8]) -> R,
    {
        let result = match self {
            LevelEncoder::Rle(encoder) => {
                let data = encoder.flush_buffer_mut();
                // Patch the 4-byte length header reserved at the start of the buffer
                let encoded_len = (data.len() - mem::size_of::<i32>()) as i32;
                data[..4].copy_from_slice(&encoded_len.to_le_bytes());
                f(data)
            }
            LevelEncoder::RleV2(encoder) => f(encoder.flush_buffer()),
        };
        match self {
            LevelEncoder::Rle(encoder) => {
                encoder.clear();
                // Re-reserve the 4-byte length header for the next page
                encoder.skip(mem::size_of::<i32>());
            }
            LevelEncoder::RleV2(encoder) => encoder.clear(),
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    /// Encode `count` repetitions of `value` using `put_with_observer` and
    /// return the raw encoded bytes.
    fn reference_encode(max_level: i16, values: &[i16]) -> Vec<u8> {
        let mut enc = LevelEncoder::v2_streaming(max_level);
        enc.put_with_observer(values, |_, _| {});
        enc.consume()
    }

    #[test]
    fn test_put_n_with_observer_large_run() {
        // Large count exercises the bulk extend_run path (past the 8-value warmup).
        let max_level = 3;
        let count = 10_000;
        let mut enc = LevelEncoder::v2_streaming(max_level);
        enc.put_n_with_observer(2, count, |_, _| {});
        assert_eq!(enc.consume(), reference_encode(max_level, &vec![2; count]));
    }

    #[test]
    fn test_put_n_with_observer_small_count() {
        // Count smaller than the RLE warmup threshold — only the per-element loop runs.
        let max_level = 3;
        let mut enc = LevelEncoder::v2_streaming(max_level);
        enc.put_n_with_observer(1, 5, |_, _| {});
        assert_eq!(enc.consume(), reference_encode(max_level, &[1; 5]));
    }

    #[test]
    fn test_put_n_with_observer_exact_threshold() {
        // Exactly 8 values: the warmup loop completes and extend_run gets 0.
        let max_level = 3;
        let mut enc = LevelEncoder::v2_streaming(max_level);
        enc.put_n_with_observer(3, 8, |_, _| {});
        assert_eq!(enc.consume(), reference_encode(max_level, &[3; 8]));
    }

    #[test]
    fn test_put_n_with_observer_single_value() {
        let max_level = 1;
        let mut enc = LevelEncoder::v2_streaming(max_level);
        enc.put_n_with_observer(1, 1, |_, _| {});
        assert_eq!(enc.consume(), reference_encode(max_level, &[1]));
    }

    #[test]
    fn test_put_n_with_observer_zero_count() {
        let max_level = 3;
        let mut enc = LevelEncoder::v2_streaming(max_level);
        enc.put_n_with_observer(2, 0, |_, _| {});
        assert_eq!(enc.consume(), reference_encode(max_level, &[]));
    }

    #[test]
    fn test_put_n_with_observer_calls_observer_exactly_once() {
        let mut enc = LevelEncoder::v2_streaming(3);
        let mut calls: Vec<(i16, usize)> = Vec::new();
        enc.put_n_with_observer(2, 500, |val, cnt| calls.push((val, cnt)));
        assert_eq!(calls, vec![(2, 500)]);
    }

    #[test]
    fn test_put_n_with_observer_zero_count_calls_observer() {
        let mut enc = LevelEncoder::v2_streaming(3);
        let mut calls: Vec<(i16, usize)> = Vec::new();
        enc.put_n_with_observer(1, 0, |val, cnt| calls.push((val, cnt)));
        assert_eq!(calls, vec![(1, 0)]);
    }

    #[test]
    fn test_put_n_with_observer_followed_by_different_value() {
        // Two consecutive put_n calls with different values — verifies that
        // the encoder correctly transitions between runs.
        let max_level = 3;
        let mut enc = LevelEncoder::v2_streaming(max_level);
        let mut calls: Vec<(i16, usize)> = Vec::new();
        enc.put_n_with_observer(1, 100, |v, c| calls.push((v, c)));
        enc.put_n_with_observer(3, 200, |v, c| calls.push((v, c)));
        assert_eq!(calls, vec![(1, 100), (3, 200)]);

        let reference = reference_encode(max_level, &[&[1i16; 100][..], &[3i16; 200]].concat());
        assert_eq!(enc.consume(), reference);
    }

    #[test]
    fn test_put_n_with_observer_interleaved_with_put_with_observer() {
        // Mix put_n_with_observer and put_with_observer to verify they compose.
        let max_level = 3;
        let mut enc = LevelEncoder::v2_streaming(max_level);
        enc.put_n_with_observer(2, 50, |_, _| {});
        enc.put_with_observer(&[0, 0, 1, 1, 3], |_, _| {});
        enc.put_n_with_observer(2, 50, |_, _| {});

        let input = [&[2i16; 50][..], &[0, 0, 1, 1, 3], &[2i16; 50]].concat();
        assert_eq!(enc.consume(), reference_encode(max_level, &input));
    }

    #[test]
    fn test_put_n_with_observer_v1_roundtrip() {
        // Also verify V1 (Rle variant with length header) works correctly.
        let max_level = 3;
        let mut enc = LevelEncoder::v1_streaming(max_level);
        enc.put_n_with_observer(2, 1000, |_, _| {});

        let mut ref_enc = LevelEncoder::v1_streaming(max_level);
        ref_enc.put_with_observer(&[2; 1000], |_, _| {});
        assert_eq!(enc.consume(), ref_enc.consume());
    }

    /// Encodes `levels` one at a time through `RleEncoder::put`, the reference
    /// `put_with_observer` must match byte for byte.
    fn per_value_encode(max_level: i16, levels: &[i16], v1: bool) -> Vec<u8> {
        let bit_width = num_required_bits(max_level as u64);
        let mut encoder = RleEncoder::new_from_buf(bit_width, Vec::new());
        for &level in levels {
            encoder.put(level as u64);
        }
        let data = encoder.consume();
        match v1 {
            true => [&(data.len() as i32).to_le_bytes()[..], &data].concat(),
            false => data,
        }
    }

    fn level_shapes(rng: &mut StdRng, max_level: i16) -> Vec<(&'static str, Vec<i16>)> {
        let n = 5000;
        let runs = |rng: &mut StdRng, min: usize, max: usize| {
            let mut out = Vec::new();
            while out.len() < n {
                let v = rng.random_range(0..=max_level);
                out.extend(std::iter::repeat_n(v, rng.random_range(min..=max)));
            }
            out
        };
        let mixed = {
            let mut out = Vec::new();
            while out.len() < n {
                let len = rng.random_range(1..40);
                if rng.random_bool(0.5) {
                    let v = rng.random_range(0..=max_level);
                    out.extend(std::iter::repeat_n(v, len));
                } else {
                    out.extend((0..len).map(|_| rng.random_range(0..=max_level)));
                }
            }
            out
        };
        // Repetition-like levels: a record start, then up to 9 continuations
        let lists = {
            let mut out = Vec::new();
            while out.len() < n {
                out.push(0);
                let len = rng.random_range(0..10);
                out.extend((0..len).map(|_| rng.random_range(1..=max_level)));
            }
            out
        };
        vec![
            (
                "random",
                (0..n).map(|_| rng.random_range(0..=max_level)).collect(),
            ),
            (
                "alternating",
                (0..n).map(|i| (i % 2) as i16 * max_level).collect(),
            ),
            ("mixed", mixed),
            ("short_runs", runs(rng, 1, 12)),
            ("runs_7_to_9", runs(rng, 7, 9)),
            ("long_runs", runs(rng, 500, 3000)),
            ("uniform", vec![max_level; n]),
            ("lists", lists),
            (
                "sparse",
                (0..n)
                    .map(|_| max_level * (rng.random_range(0..100) == 0) as i16)
                    .collect(),
            ),
        ]
    }

    #[test]
    fn test_put_with_observer_matches_per_value() {
        let mut rng = StdRng::seed_from_u64(7);
        for max_level in [1, 2, 3, 4, 7, 12, 1000, i16::MAX] {
            for (shape, levels) in level_shapes(&mut rng, max_level) {
                for v1 in [false, true] {
                    let mut encoder = match v1 {
                        true => LevelEncoder::v1_streaming(max_level),
                        false => LevelEncoder::v2_streaming(max_level),
                    };
                    let mut remaining = &levels[..];
                    while !remaining.is_empty() {
                        // Batches below, at and across the 8-value group and 1024 mini-batch sizes
                        let n = match rng.random_range(0..5) {
                            0 => rng.random_range(0..=9),
                            1 => 1024,
                            _ => rng.random_range(1..=1100),
                        }
                        .min(remaining.len());
                        let (batch, rest) = remaining.split_at(n);
                        // The observer must report the batch itself, in order
                        let mut observed = Vec::with_capacity(n);
                        let put = encoder.put_with_observer(batch, |level, count| {
                            observed.extend(std::iter::repeat_n(level, count));
                        });
                        assert_eq!(put, n);
                        assert_eq!(observed, batch, "{shape} max_level={max_level}");
                        remaining = rest;
                    }
                    assert_eq!(
                        encoder.consume(),
                        per_value_encode(max_level, &levels, v1),
                        "{shape} max_level={max_level} v1={v1}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_put_with_observer_page_boundaries() {
        // Pages are flushed with `flush_to` at arbitrary points, which ends any run and
        // resets the encoder: every page must match a fresh per-value encoding of it
        let mut rng = StdRng::seed_from_u64(11);
        for max_level in [1, 3, 7] {
            for (shape, levels) in level_shapes(&mut rng, max_level) {
                for v1 in [false, true] {
                    let mut encoder = match v1 {
                        true => LevelEncoder::v1_streaming(max_level),
                        false => LevelEncoder::v2_streaming(max_level),
                    };
                    let mut page_start = 0;
                    let mut pos = 0;
                    while pos < levels.len() {
                        let n = rng.random_range(1..=300).min(levels.len() - pos);
                        encoder.put_with_observer(&levels[pos..pos + n], |_, _| {});
                        pos += n;
                        if rng.random_bool(0.3) || pos == levels.len() {
                            let page = encoder.flush_to(|data| data.to_vec());
                            assert_eq!(
                                page,
                                per_value_encode(max_level, &levels[page_start..pos], v1),
                                "{shape} max_level={max_level} v1={v1} page {page_start}..{pos}"
                            );
                            page_start = pos;
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn test_put_with_observer_mixed_with_put_n() {
        let mut rng = StdRng::seed_from_u64(13);
        let max_level = 3;
        let mut encoder = LevelEncoder::v2_streaming(max_level);
        let mut all = Vec::new();
        for _ in 0..200 {
            if rng.random_bool(0.3) {
                let value = rng.random_range(0..=max_level);
                let count = rng.random_range(0..30);
                encoder.put_n_with_observer(value, count, |_, _| {});
                all.extend(std::iter::repeat_n(value, count));
            } else {
                let batch: Vec<i16> = (0..rng.random_range(1..40))
                    .map(|_| rng.random_range(0..=max_level))
                    .collect();
                encoder.put_with_observer(&batch, |_, _| {});
                all.extend(batch);
            }
        }
        assert_eq!(encoder.consume(), per_value_encode(max_level, &all, false));
    }

    #[test]
    fn test_put_with_observer_group_offsets_and_run_cap() {
        // Every alignment of the pending group, bit-packed runs ending just below, at
        // and above the 63-group cap, and every split point around them
        for lead in 0..=17 {
            for mixed in [496, 503, 504, 505, 512, 520] {
                let mut levels = vec![1i16; lead];
                levels.extend((0..mixed).map(|i| (i % 2) as i16));
                levels.extend([1; 9]);
                let expected = per_value_encode(1, &levels, false);
                for split in (0..=24).chain(levels.len() - 24..levels.len()) {
                    let mut encoder = LevelEncoder::v2_streaming(1);
                    encoder.put_with_observer(&levels[..split], |_, _| {});
                    encoder.put_with_observer(&levels[split..], |_, _| {});
                    assert_eq!(
                        encoder.consume(),
                        expected,
                        "lead={lead} mixed={mixed} split={split}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_put_with_observer_panicking_observer() {
        // A panicking observer must not leave the encoder in a state that loses or
        // corrupts values encoded afterwards
        use std::panic::{AssertUnwindSafe, catch_unwind};
        for (prefix, batch) in [
            (vec![1i16], vec![1i16; 7]),
            (vec![], vec![0, 1, 0, 1, 0, 1, 0, 1]),
        ] {
            let mut levels = prefix.clone();
            let mut encoder = LevelEncoder::v2_streaming(1);
            encoder.put_with_observer(&prefix, |_, _| {});
            // Bring the alternating case to the bit-packed run cap
            if prefix.is_empty() {
                let lead: Vec<i16> = (0..496).map(|i| (i % 2) as i16).collect();
                encoder.put_with_observer(&lead, |_, _| {});
                levels.extend(lead);
            }
            let mut calls = 0;
            let result = catch_unwind(AssertUnwindSafe(|| {
                encoder.put_with_observer(&batch, |_, _| {
                    calls += 1;
                    assert!(calls < batch.len(), "observer");
                })
            }));
            assert!(result.is_err());
            levels.extend(&batch);
            let tail: Vec<i16> = (0..9).map(|i| (i % 2) as i16).chain([1; 9]).collect();
            encoder.put_with_observer(&tail, |_, _| {});
            levels.extend(tail);
            assert_eq!(encoder.consume(), per_value_encode(1, &levels, false));
        }
    }
}
