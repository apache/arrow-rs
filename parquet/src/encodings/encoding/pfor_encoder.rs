// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! PFOR encoder. See [`crate::encodings::pfor`] for the wire format, and [`super::pfor_plan`]
//! for how each vector's mode, frame of reference and bit width are chosen.

use std::marker::PhantomData;

use bytes::Bytes;

use super::Encoder;
use super::pfor_plan::choose_vector_plan;
use crate::basic::Encoding;
use crate::data_type::DataType;
use crate::encodings::pfor::{
    DEFAULT_VECTOR_SIZE, HEADER_SIZE, OFFSET_SIZE, PACKING_MODE_FOR_BIT_PACK, POSITION_SIZE,
    PforHeader, PforInt, PforVectorInfo, low_mask, validate_vector_size,
};
use crate::errors::{ParquetError, Result};
use crate::util::bit_util::BitWriter;

/// Scratch space for encoding one vector, kept across vectors so that a page allocates once.
struct VectorScratch<V> {
    /// One vector's differences, when the planner takes them.
    deltas: Vec<V>,
    residuals: Vec<u64>,
    exception_positions: Vec<u16>,
    exception_values: Vec<V>,
}

/// Encoder for [`Encoding::PFOR`].
///
/// Each vector is encoded as soon as it is full, so the encoder holds at most one vector of raw
/// values. [`Encoder::estimated_data_encoded_size`] is exact for full vectors and counts the
/// pending tail at its unpacked size. The page itself is assembled at [`Encoder::flush_buffer`],
/// because its offset array is sized by the number of vectors and so cannot be written before the
/// last value has arrived.
/// Delta mode for [`PforEncoder`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum PforDeltaMode {
    /// Always pack raw values without delta encoding.
    Disabled,
    /// Choose per vector between raw values and sequential differences (packing mode 0).
    #[default]
    Sequential,
}

/// Configuration options for [`PforEncoder`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PforEncoderOptions {
    delta_mode: PforDeltaMode,
}

impl PforEncoderOptions {
    /// Creates options with the default settings ([`PforDeltaMode::Sequential`]).
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the delta mode used by [`PforEncoder`].
    pub fn with_delta_mode(mut self, delta_mode: PforDeltaMode) -> Self {
        self.delta_mode = delta_mode;
        self
    }

    /// Returns the configured [`PforDeltaMode`].
    pub fn delta_mode(&self) -> PforDeltaMode {
        self.delta_mode
    }
}

/// Encoder for [`Encoding::PFOR`].
pub struct PforEncoder<T: DataType> {
    /// Values put since the last full vector.
    pending: Vec<T::T>,
    /// The full vectors encoded so far, back to back.
    encoded: Vec<u8>,
    /// Where each vector starts in [`Self::encoded`].
    vector_starts: Vec<usize>,
    scratch: VectorScratch<T::T>,
    /// Elements per vector.
    vector_size: usize,
    /// Whether the planner may difference a vector.
    delta_enabled: bool,
    /// Whether every vector is differenced, whatever the cost model says.
    force_delta: bool,
    _phantom: PhantomData<T>,
}

impl<T: DataType> Default for PforEncoder<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: DataType> PforEncoder<T> {
    /// Creates an encoder at the default vector size.
    pub fn new() -> Self {
        Self::new_with_options(PforEncoderOptions::default())
    }

    /// Creates an encoder with the given [`PforEncoderOptions`].
    pub fn new_with_options(options: PforEncoderOptions) -> Self {
        Self {
            pending: Vec::new(),
            encoded: Vec::new(),
            vector_starts: Vec::new(),
            scratch: VectorScratch {
                deltas: Vec::new(),
                residuals: Vec::new(),
                exception_positions: Vec::new(),
                exception_values: Vec::new(),
            },
            vector_size: DEFAULT_VECTOR_SIZE,
            delta_enabled: options.delta_mode() != PforDeltaMode::Disabled,
            force_delta: false,
            _phantom: PhantomData,
        }
    }

    /// Sets the number of elements per vector, which must be a power of two the page header can
    /// describe. Vectors are encoded as they fill, so the size cannot change once values have been
    /// put.
    #[cfg(test)]
    pub(crate) fn with_vector_size(mut self, vector_size: usize) -> Result<Self> {
        validate_vector_size(vector_size)?;
        self.check_nothing_buffered("vector size")?;
        self.vector_size = vector_size;
        Ok(self)
    }

    /// Sets the [`PforDeltaMode`] used by this encoder. Every vector of a page is planned with
    /// the same setting, so it cannot change once values have been put.
    pub fn with_delta_mode(mut self, delta_mode: PforDeltaMode) -> Result<Self> {
        self.check_nothing_buffered("delta mode")?;
        self.delta_enabled = delta_mode != PforDeltaMode::Disabled;
        Ok(self)
    }

    /// Sets whether every vector is differenced even where the non-delta form is cheaper.
    ///
    /// Off by default. It lets a test write the differenced payload of an input the planner would
    /// leave non-delta. The vector it writes is an ordinary delta vector that any reader decodes.
    /// It has no effect while differencing is disabled.
    #[cfg(test)]
    pub(crate) fn with_force_delta(mut self, force_delta: bool) -> Self {
        self.force_delta = force_delta;
        self
    }

    fn num_values(&self) -> usize {
        self.vector_starts.len() * self.vector_size + self.pending.len()
    }

    fn check_nothing_buffered(&self, setting: &str) -> Result<()> {
        if self.num_values() > 0 {
            return Err(general_err!(
                "PFOR {} cannot change while {} values are buffered",
                setting,
                self.num_values()
            ));
        }
        Ok(())
    }
}

impl<T: DataType> PforEncoder<T>
where
    T::T: PforInt,
{
    fn encode_pending(&mut self) {
        self.vector_starts.push(self.encoded.len());
        let values = std::mem::take(&mut self.pending);
        let mut out = std::mem::take(&mut self.encoded);
        self.encode_vector(&values, &mut out);
        self.encoded = out;
        self.pending = values;
        self.pending.clear();
    }

    fn encode_vector(&mut self, values: &[T::T], out: &mut Vec<u8>) {
        debug_assert!(!values.is_empty());
        let VectorScratch {
            deltas,
            residuals,
            exception_positions,
            exception_values,
        } = &mut self.scratch;
        let plan = choose_vector_plan(values, deltas, self.delta_enabled, self.force_delta);
        let source: &[T::T] = if plan.delta { &deltas[..] } else { values };

        // Unsigned modular residuals put values on either side of the packed window in the same
        // exception path.
        let frame_bits = plan.frame_of_reference.to_bits();
        let mask = low_mask(plan.bit_width);
        residuals.clear();
        exception_positions.clear();
        exception_values.clear();

        for (i, &value) in source.iter().enumerate() {
            let mut residual = value.residual_from(frame_bits);
            if residual > mask {
                exception_positions.push(i as u16);
                // Delta vectors store exception deltas; the decoder patches them before summing.
                exception_values.push(value);
                residual = 0;
            }
            residuals.push(residual);
        }

        let info = PforVectorInfo::<T::T> {
            frame_of_reference: plan.frame_of_reference,
            bit_width: plan.bit_width,
            num_exceptions: exception_positions.len() as u16,
            is_delta: plan.delta,
        };
        info.write(out);

        if plan.delta {
            plan.start_value.write_le(out);
        }

        if plan.bit_width > 0 {
            // `consume` flushes to a byte boundary, which is where the packed section ends.
            let mut writer = BitWriter::new_from_buf(std::mem::take(out));
            for &residual in residuals.iter() {
                writer.put_value(residual, plan.bit_width as usize);
            }
            *out = writer.consume();
        }

        for position in exception_positions.iter() {
            out.extend_from_slice(&position.to_le_bytes());
        }
        for value in exception_values.iter() {
            value.write_le(out);
        }
    }
}

impl<T: DataType> Encoder<T> for PforEncoder<T>
where
    T::T: PforInt,
{
    fn put(&mut self, mut values: &[T::T]) -> Result<()> {
        while !values.is_empty() {
            let take = std::cmp::min(self.vector_size - self.pending.len(), values.len());
            self.pending.extend_from_slice(&values[..take]);
            values = &values[take..];
            if self.pending.len() == self.vector_size {
                self.encode_pending();
            }
        }
        Ok(())
    }

    fn encoding(&self) -> Encoding {
        Encoding::PFOR
    }

    fn estimated_data_encoded_size(&self) -> usize {
        if self.num_values() == 0 {
            return 0;
        }
        // Full vectors are already encoded; the pending tail is counted at its unpacked size.
        let num_vectors = self.vector_starts.len() + usize::from(!self.pending.is_empty());
        HEADER_SIZE
            + num_vectors * OFFSET_SIZE
            + self.encoded.len()
            + self.pending.len() * T::T::BYTE_WIDTH
    }

    fn estimated_memory_size(&self) -> usize {
        self.pending.capacity() * std::mem::size_of::<T::T>()
            + self.encoded.capacity()
            + self.vector_starts.capacity() * std::mem::size_of::<usize>()
            + self.scratch.deltas.capacity() * std::mem::size_of::<T::T>()
            + self.scratch.residuals.capacity() * std::mem::size_of::<u64>()
            + self.scratch.exception_positions.capacity() * POSITION_SIZE
            + self.scratch.exception_values.capacity() * std::mem::size_of::<T::T>()
    }

    fn flush_buffer(&mut self) -> Result<Bytes> {
        let num_values = self.num_values();
        if num_values > i32::MAX as usize {
            return Err(general_err!(
                "PFOR page holds {} values, more than the {} its header can describe",
                num_values,
                i32::MAX
            ));
        }
        let log_vector_size = validate_vector_size(self.vector_size)?;

        let saved_encoded_len = self.encoded.len();
        let saved_starts_len = self.vector_starts.len();
        if !self.pending.is_empty() {
            self.vector_starts.push(self.encoded.len());
            let values = std::mem::take(&mut self.pending);
            let mut out = std::mem::take(&mut self.encoded);
            self.encode_vector(&values, &mut out);
            self.encoded = out;
            self.pending = values;
        }

        let header = PforHeader {
            packing_mode: PACKING_MODE_FOR_BIT_PACK,
            log_vector_size,
            value_byte_width: T::T::BYTE_WIDTH as u8,
            num_elements: num_values as i32,
        };
        let num_vectors = header.num_vectors();
        debug_assert_eq!(num_vectors, self.vector_starts.len());

        // Offsets count from the start of the offset array, which the vectors follow, and are
        // stored in 32 bits.
        let offset_array_size = num_vectors * OFFSET_SIZE;
        if offset_array_size + self.encoded.len() > u32::MAX as usize {
            let page_size = HEADER_SIZE + offset_array_size + self.encoded.len();
            self.encoded.truncate(saved_encoded_len);
            self.vector_starts.truncate(saved_starts_len);
            return Err(general_err!(
                "PFOR page of {} bytes is too large for its 32-bit vector offsets",
                page_size
            ));
        }

        let mut out = Vec::with_capacity(HEADER_SIZE + offset_array_size + self.encoded.len());
        header.write(&mut out);
        for &start in &self.vector_starts {
            out.extend_from_slice(&((offset_array_size + start) as u32).to_le_bytes());
        }
        out.extend_from_slice(&self.encoded);

        self.pending.clear();
        self.encoded.clear();
        self.vector_starts.clear();
        Ok(out.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_type::{Int32Type, Int64Type};
    use crate::encodings::decoding::{Decoder, PforDecoder};
    use crate::encodings::pfor::test_util::{Rng, decode_page, encode_page};
    use crate::encodings::pfor::{
        MAX_LOG_VECTOR_SIZE, MIN_LOG_VECTOR_SIZE, max_compressed_size, read_offset,
    };

    fn round_trip_named<T: DataType>(values: &[T::T], vector_size: usize, name: &str) -> Bytes
    where
        T::T: PforInt,
    {
        let page = encode_page::<T>(values, vector_size);
        let bound = max_compressed_size::<T::T>(values.len(), vector_size).unwrap();
        assert!(
            page.len() <= bound,
            "shape {name} (vector_size {vector_size}): page of {} bytes exceeds the bound of {bound}",
            page.len()
        );
        assert_eq!(
            decode_page::<T>(&page, values.len()).unwrap(),
            values,
            "shape {name} (vector_size {vector_size})"
        );
        page
    }

    fn round_trip<T: DataType>(values: &[T::T], vector_size: usize) -> Bytes
    where
        T::T: PforInt,
    {
        let page = encode_page::<T>(values, vector_size);
        assert!(
            page.len() <= max_compressed_size::<T::T>(values.len(), vector_size).unwrap(),
            "page of {} bytes exceeds the bound of {}",
            page.len(),
            max_compressed_size::<T::T>(values.len(), vector_size).unwrap()
        );
        assert_eq!(decode_page::<T>(&page, values.len()).unwrap(), values);
        page
    }

    fn vector_info<T: PforInt>(page: &[u8], v: usize) -> PforVectorInfo<T> {
        let offsets = &page[HEADER_SIZE..];
        let at = HEADER_SIZE + read_offset(offsets, v);
        PforVectorInfo::<T>::read(&page[at..]).unwrap()
    }

    /// The planner's cost for each plan kind is the size of the vector the encoder writes. The
    /// offset-table entry is not part of the vector and is left out.
    #[test]
    fn test_planned_size_matches_encoded_size() {
        let uniform: Vec<i32> = (0..1024u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) & 0xFFF) as i32)
            .collect();
        let full_width: Vec<i32> = (0..1024)
            .map(|i| if i % 2 == 0 { i32::MIN } else { i32::MAX })
            .collect();
        let ramp: Vec<i32> = (0..1024).map(|i| i * 3).collect();
        for (name, values) in [
            ("frame", uniform),
            ("width 0", vec![42; 1024]),
            ("width 32", full_width),
            ("delta", ramp),
        ] {
            let plan = choose_vector_plan(&values, &mut Vec::new(), true, false);
            let mut encoder = PforEncoder::<Int32Type>::new();
            encoder.put(&values).unwrap();
            let page = encoder.flush_buffer().unwrap();
            let vector_bytes = page.len() - HEADER_SIZE - OFFSET_SIZE;
            assert_eq!(
                vector_bytes as i64,
                (plan.cost_bits + 7) / 8,
                "{name}: planned {} bits",
                plan.cost_bits
            );
        }
    }

    #[test]
    fn test_round_trip_shapes_i32() {
        let mut rng = Rng(0x2545F491_4F6CDD1D);
        let shapes: Vec<(&str, Vec<i32>)> = vec![
            ("empty", vec![]),
            ("single", vec![42]),
            ("constant", vec![7; 100]),
            ("constant zero", vec![0; 100]),
            ("ramp", (0..1000).collect()),
            ("descending ramp", (0..1000).rev().collect()),
            ("negative ramp", (-1000..0).collect()),
            // A cluster with outliers on both sides of it, which is what a searched frame is for.
            (
                "two sided outliers",
                (0..1000)
                    .map(|i| match i % 100 {
                        0 => -1_000_000,
                        50 => 1_000_000,
                        _ => 500 + (i % 7),
                    })
                    .collect(),
            ),
            ("random", (0..1000).map(|_| rng.next() as i32).collect()),
            (
                "small random",
                (0..1000).map(|_| (rng.next() % 256) as i32).collect(),
            ),
            (
                "extremes",
                vec![i32::MIN, i32::MAX, 0, -1, 1, i32::MIN, i32::MAX],
            ),
            // A vector whose span covers the whole type, so the residuals need every bit.
            (
                "full span",
                (0..64)
                    .map(|i| {
                        if i % 2 == 0 {
                            i32::MIN + i
                        } else {
                            i32::MAX - i
                        }
                    })
                    .collect(),
            ),
            ("sawtooth", (0..1000).map(|i| (i % 37) * 3).collect()),
            // Steps: long runs of one value, which differencing turns into runs of zero.
            ("steps", (0..1000).map(|i| (i / 50) * 1_000_000).collect()),
        ];

        for (name, values) in shapes {
            for vector_size in [8usize, 64, 1024] {
                round_trip_named::<Int32Type>(&values, vector_size, name);
            }
        }
    }

    #[test]
    fn test_round_trip_shapes_i64() {
        let mut rng = Rng(0x9E3779B9_7F4A7C15);
        let shapes: Vec<(&str, Vec<i64>)> = vec![
            ("empty", vec![]),
            ("constant", vec![-9; 100]),
            ("ramp", (0..1000).collect()),
            ("wide ramp", (0..1000).map(|i| i * 1_000_000_007).collect()),
            ("random", (0..1000).map(|_| rng.next() as i64).collect()),
            (
                "random needing every bit",
                (0..1000).map(|_| rng.next() as i64 | i64::MIN).collect(),
            ),
            ("extremes", vec![i64::MIN, i64::MAX, 0, -1, 1]),
            (
                "full span",
                (0..64)
                    .map(|i| {
                        if i % 2 == 0 {
                            i64::MIN + i
                        } else {
                            i64::MAX - i
                        }
                    })
                    .collect(),
            ),
        ];

        for (name, values) in shapes {
            for vector_size in [8usize, 1024] {
                round_trip_named::<Int64Type>(&values, vector_size, name);
            }
        }
    }

    #[test]
    fn test_round_trip_every_vector_size() {
        let values: Vec<i32> = (0..5000).map(|i| (i * 31) % 9973).collect();
        for log_vector_size in MIN_LOG_VECTOR_SIZE..=MAX_LOG_VECTOR_SIZE {
            round_trip::<Int32Type>(&values, 1 << log_vector_size);
        }
    }

    #[test]
    fn test_round_trip_inputs_across_bit_ranges() {
        // Exercise inputs whose spans range from one bit through the full integer width.
        for w in 1..=32u32 {
            let span: u64 = if w == 32 {
                u32::MAX as u64
            } else {
                (1u64 << w) - 1
            };
            let values: Vec<i32> = (0..64)
                .map(|i| ((i as u64 * 2_654_435_761) % (span + 1)) as u32 as i32)
                .collect();
            let page = round_trip::<Int32Type>(&values, 64);
            let info = vector_info::<i32>(&page, 0);
            assert!(
                u32::from(info.bit_width) <= w,
                "width {} exceeds the {w}-bit span of the input",
                info.bit_width
            );
        }
        for w in 33..=64u32 {
            let span: u64 = if w == 64 { u64::MAX } else { (1u64 << w) - 1 };
            let values: Vec<i64> = (0..64)
                .map(|i| ((i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) % span) as i64)
                .collect();
            let page = round_trip::<Int64Type>(&values, 64);
            let info = vector_info::<i64>(&page, 0);
            assert!(
                u32::from(info.bit_width) <= w,
                "width {} exceeds the {w}-bit span of the input",
                info.bit_width
            );
        }
    }

    #[test]
    fn test_constant_vector_packs_at_width_zero() {
        let page = round_trip::<Int32Type>(&vec![777; 64], 64);
        let info = vector_info::<i32>(&page, 0);
        assert_eq!(info.bit_width, 0);
        assert_eq!(info.num_exceptions, 0);
        assert_eq!(info.frame_of_reference, 777);
        assert!(!info.is_delta);
        assert_eq!(
            page.len(),
            HEADER_SIZE + OFFSET_SIZE + <i32 as PforInt>::INFO_SIZE
        );
    }

    #[test]
    fn test_frame_is_searched_not_taken_as_the_minimum() {
        // A tight cluster with one value far below it. With the frame pinned to the minimum every
        // packed value would have to span the gap; with the frame searched, the outlier becomes an
        // exception and the width collapses to what the cluster needs.
        let mut values: Vec<i32> = (0..1024).map(|i| 1_000_000 + (i % 16)).collect();
        values[500] = -1_000_000;

        let page = round_trip::<Int32Type>(&values, 1024);
        let info = vector_info::<i32>(&page, 0);
        assert!(
            info.frame_of_reference > 0,
            "frame {} was not lifted above the outlier",
            info.frame_of_reference
        );
        assert!(
            info.bit_width <= 5,
            "width {} is wider than the cluster needs",
            info.bit_width
        );
        assert_eq!(info.num_exceptions, 1);

        // The page is smaller than with the minimum as the frame, which needs 21 bits for the gap.
        assert!(
            page.len() < 1024 * 21 / 8,
            "page of {} bytes did not beat a minimum frame",
            page.len()
        );
    }

    #[test]
    fn test_frame_search_covers_outliers_on_both_sides() {
        let mut values: Vec<i32> = (0..1024).map(|i| 500_000 + (i % 8)).collect();
        values[100] = -2_000_000;
        values[900] = 2_000_000;

        let page = round_trip::<Int32Type>(&values, 1024);
        let info = vector_info::<i32>(&page, 0);
        // One frame and two exceptions, one of them below the frame, where the residual wraps.
        assert_eq!(info.num_exceptions, 2);
        assert!(info.bit_width <= 4, "width {} is too wide", info.bit_width);
    }

    #[test]
    fn test_delta_is_chosen_on_a_ramp() {
        // A ramp spans its whole range, so packing it directly costs the span; differenced it is a
        // run of one step.
        let values: Vec<i64> = (0..1024).map(|i| i * 3).collect();
        let page = round_trip::<Int64Type>(&values, 1024);
        let info = vector_info::<i64>(&page, 0);
        assert!(info.is_delta, "differencing was not chosen for a ramp");
        assert!(info.bit_width <= 2, "width {} is too wide", info.bit_width);
    }

    #[test]
    fn test_delta_is_costed_when_the_plain_vector_packs_at_width_zero() {
        // Unchanged, each vector packs at width 0 over a frame of 0 and patches every large value
        // as an exception. Differenced, it holds a single jump: one exception.
        let values: Vec<i32> = (0..1024)
            .map(|i| if i < 600 { 0 } else { 1 << 30 })
            .collect();
        let page = round_trip::<Int32Type>(&values, 1024);
        let info = vector_info::<i32>(&page, 0);
        assert!(info.is_delta);
        assert_eq!((info.bit_width, info.num_exceptions), (0, 1));

        let values: Vec<i64> = (0..1024)
            .map(|i| if i < 400 { 0 } else { 1 << 60 })
            .collect();
        let page = round_trip::<Int64Type>(&values, 1024);
        let info = vector_info::<i64>(&page, 0);
        assert!(info.is_delta);
        assert_eq!((info.bit_width, info.num_exceptions), (0, 1));
    }

    #[test]
    fn test_delta_is_declined_on_unclustered_values() {
        // Differencing roughly doubles the range of independent draws, so it has to lose here. This
        // is the case the sampled prefilter exists to decline without paying for the mode.
        let mut rng = Rng(0xDEAD_BEEF_CAFE_F00D);
        let values: Vec<i32> = (0..1024).map(|_| (rng.next() % 4096) as i32).collect();
        let page = round_trip::<Int32Type>(&values, 1024);
        assert!(
            !vector_info::<i32>(&page, 0).is_delta,
            "differencing was chosen for unclustered values"
        );
    }

    #[test]
    fn test_delta_is_declined_for_wide_periodic_resets() {
        // Large steps within each period make differencing more expensive than direct packing.
        let values: Vec<i32> = (0..1024).map(|i| (i % 64) * 1_000_000).collect();
        let page = round_trip::<Int32Type>(&values, 1024);
        let info = vector_info::<i32>(&page, 0);
        assert!(
            !info.is_delta,
            "differencing was chosen despite its wider steps"
        );
    }

    #[test]
    fn test_delta_can_be_turned_off() {
        let values: Vec<i32> = (0..1024).map(|i| i * 7).collect();

        let mut encoder = PforEncoder::<Int32Type>::new();
        encoder.put(&values).unwrap();
        let with_delta = encoder.flush_buffer().unwrap();
        assert!(vector_info::<i32>(&with_delta, 0).is_delta);

        let mut encoder = PforEncoder::<Int32Type>::new()
            .with_delta_mode(PforDeltaMode::Disabled)
            .unwrap();
        encoder.put(&values).unwrap();
        let without_delta = encoder.flush_buffer().unwrap();
        assert!(!vector_info::<i32>(&without_delta, 0).is_delta);

        // Turning the mode off narrows what the encoder will choose and changes nothing about how a
        // page is read, because each vector says which mode it used.
        assert_eq!(
            decode_page::<Int32Type>(&without_delta, values.len()).unwrap(),
            values
        );
    }

    #[test]
    fn test_delta_start_value_makes_each_vector_self_contained() {
        // Two delta vectors, read starting from the second one, which decodes only because it
        // carries its own start value. The stride is wide enough that differencing wins.
        let values: Vec<i32> = (0..128).map(|i| 1000 + i * 100_000).collect();
        let page = round_trip::<Int32Type>(&values, 64);
        assert!(vector_info::<i32>(&page, 1).is_delta);

        let mut decoder = PforDecoder::<Int32Type>::new();
        decoder.set_data(page, values.len()).unwrap();
        assert_eq!(decoder.skip(64).unwrap(), 64);
        let mut out = vec![0i32; 64];
        decoder.get(&mut out).unwrap();
        assert_eq!(out, values[64..]);
    }

    #[test]
    fn test_mode_is_decided_per_vector() {
        // A ramp followed by unclustered draws. One page, and the two vectors have to disagree.
        let mut rng = Rng(0x0123_4567_89AB_CDEF);
        let mut values: Vec<i32> = (0..1024).map(|i| i * 1000).collect();
        values.extend((0..1024).map(|_| (rng.next() % 1_000_000) as i32));

        let page = round_trip::<Int32Type>(&values, 1024);
        assert!(vector_info::<i32>(&page, 0).is_delta);
        assert!(!vector_info::<i32>(&page, 1).is_delta);
    }

    #[test]
    fn test_exception_values_in_a_delta_vector_are_differences() {
        // A ramp with one jump in it. Differencing wins, and the jump has to travel as a difference
        // rather than as a value, because the decoder patches before it sums.
        let mut values: Vec<i32> = (0..1024).map(|i| i * 3).collect();
        values[512] += 10_000_000;
        for value in values.iter_mut().skip(513) {
            *value += 10_000_000;
        }

        let page = round_trip::<Int32Type>(&values, 1024);
        let info = vector_info::<i32>(&page, 0);
        assert!(info.is_delta);
        assert_eq!(info.num_exceptions, 1);
    }

    #[test]
    fn test_page_with_a_partial_final_vector() {
        // Not a multiple of the vector size, so the last vector is short. Its offset still has to
        // land where the header says, and its element count comes from the header.
        let values: Vec<i32> = (0..100).collect();
        let page = round_trip::<Int32Type>(&values, 64);
        let header = PforHeader::read::<i32>(&page).unwrap();
        assert_eq!(header.num_vectors(), 2);
        assert_eq!(header.num_elements, 100);
    }

    #[test]
    fn test_empty_page_is_a_bare_header() {
        let mut encoder = PforEncoder::<Int32Type>::new();
        let page = encoder.flush_buffer().unwrap();
        assert_eq!(page.len(), HEADER_SIZE);
        let header = PforHeader::read::<i32>(&page).unwrap();
        assert_eq!(header.num_elements, 0);
        assert_eq!(header.num_vectors(), 0);
    }

    #[test]
    fn test_encoder_is_reusable_after_a_flush() {
        let mut encoder = PforEncoder::<Int32Type>::new().with_vector_size(8).unwrap();

        let first: Vec<i32> = (0..20).collect();
        encoder.put(&first).unwrap();
        let page = encoder.flush_buffer().unwrap();
        assert_eq!(PforHeader::read::<i32>(&page).unwrap().num_elements, 20);

        // The buffer has to be empty again, not carrying the first page's values into the second.
        assert_eq!(encoder.estimated_data_encoded_size(), 0);
        let second: Vec<i32> = (100..105).collect();
        encoder.put(&second).unwrap();
        let page = encoder.flush_buffer().unwrap();
        assert_eq!(PforHeader::read::<i32>(&page).unwrap().num_elements, 5);

        assert_eq!(
            decode_page::<Int32Type>(&page, second.len()).unwrap(),
            second
        );
    }

    #[test]
    fn test_settings_are_fixed_once_values_are_buffered() {
        let buffered = || {
            let mut encoder = PforEncoder::<Int32Type>::new().with_vector_size(8).unwrap();
            encoder.put(&[1, 2, 3]).unwrap();
            encoder
        };
        assert!(buffered().with_vector_size(16).is_err());
        assert!(buffered().with_delta_mode(PforDeltaMode::Disabled).is_err());
    }

    #[test]
    fn test_put_accumulates_across_calls() {
        let mut encoder = PforEncoder::<Int32Type>::new().with_vector_size(8).unwrap();
        let values: Vec<i32> = (0..20).collect();
        for chunk in values.chunks(3) {
            encoder.put(chunk).unwrap();
        }
        let page = encoder.flush_buffer().unwrap();

        assert_eq!(
            decode_page::<Int32Type>(&page, values.len()).unwrap(),
            values
        );
    }

    #[test]
    fn test_estimated_sizes() {
        let mut encoder = PforEncoder::<Int64Type>::new();
        assert_eq!(encoder.encoding(), Encoding::PFOR);
        assert_eq!(encoder.estimated_data_encoded_size(), 0);
        // Below one vector the values are counted at their unpacked size.
        encoder.put(&(0..100).collect::<Vec<i64>>()).unwrap();
        assert_eq!(
            encoder.estimated_data_encoded_size(),
            HEADER_SIZE + OFFSET_SIZE + 800
        );
        assert!(encoder.estimated_memory_size() >= 800);

        // Once a vector is full it is encoded, and the estimate is its encoded size.
        encoder.put(&(100..1024).collect::<Vec<i64>>()).unwrap();
        let estimate = encoder.estimated_data_encoded_size();
        let page = encoder.flush_buffer().unwrap();
        assert_eq!(estimate, page.len());
        assert!(page.len() < 1024 * 8 / 4);
    }

    #[test]
    fn test_rejects_a_vector_size_the_header_cannot_describe() {
        assert!(
            PforEncoder::<Int32Type>::new()
                .with_vector_size(1000)
                .is_err()
        );
        assert!(PforEncoder::<Int32Type>::new().with_vector_size(4).is_err());
        assert!(
            PforEncoder::<Int32Type>::new()
                .with_vector_size(1 << 16)
                .is_err()
        );
        assert!(PforEncoder::<Int32Type>::new().with_vector_size(8).is_ok());
    }

    #[test]
    fn test_round_trip_a_page_of_many_vectors() {
        // Many vectors, so the offset array has many entries, over a shape whose vectors do not
        // all plan the same way.
        let values: Vec<i32> = (0..10_000i32)
            .map(|i| match i / 8 % 3 {
                0 => i,                                  // a ramp
                1 => 500,                                // a constant
                _ => (i.wrapping_mul(2_654_435)) % 1024, // scattered
            })
            .collect();
        let page = round_trip::<Int32Type>(&values, 8);
        let header = PforHeader::read::<i32>(&page).unwrap();
        assert_eq!(header.num_vectors(), 1250);
    }

    #[test]
    fn test_forced_delta_differences_every_vector() {
        // Unclustered draws, which the planner leaves non-delta.
        let mut rng = Rng(0xFEED_FACE_0BAD_F00D);
        let values: Vec<i32> = (0..2048).map(|_| (rng.next() % 4096) as i32).collect();

        let mut encoder = PforEncoder::<Int32Type>::new().with_force_delta(true);
        encoder.put(&values).unwrap();
        let page = encoder.flush_buffer().unwrap();
        assert!(vector_info::<i32>(&page, 0).is_delta);
        assert!(vector_info::<i32>(&page, 1).is_delta);

        assert_eq!(
            decode_page::<Int32Type>(&page, values.len()).unwrap(),
            values
        );

        // Differencing off wins over the force.
        let mut encoder = PforEncoder::<Int32Type>::new()
            .with_delta_mode(PforDeltaMode::Disabled)
            .unwrap()
            .with_force_delta(true);
        encoder.put(&values).unwrap();
        let page = encoder.flush_buffer().unwrap();
        assert!(!vector_info::<i32>(&page, 0).is_delta);
    }

    /// Check every `<name><suffix>` page in parquet-testing's `data/pfor` against its values,
    /// `<name>.values` for INT32 and `<name>.i64.values` for INT64, both little-endian columns of
    /// `T`. Each page has to decode to its values and, when `make_encoder` is given, an encoder it
    /// makes has to reproduce the page byte for byte.
    fn check_golden_pages<T: DataType>(suffix: &str, make_encoder: Option<fn() -> PforEncoder<T>>)
    where
        T::T: PforInt,
    {
        let dir = crate::util::test_common::file_util::get_test_path("pfor");
        let values_suffix = if T::T::BYTE_WIDTH == 4 {
            ".values"
        } else {
            ".i64.values"
        };
        let mut checked = 0;
        let entries = std::fs::read_dir(&dir).unwrap_or_else(|err| {
            panic!(
                "no PFOR golden pages at {}, did you do `git submodule update`?: {err}",
                dir.display()
            )
        });
        for entry in entries {
            let path = entry.unwrap().path();
            let Some(name) = path.to_str().and_then(|p| p.strip_suffix(values_suffix)) else {
                continue;
            };
            if T::T::BYTE_WIDTH == 4 && name.rsplit('.').next() == Some("i64") {
                continue;
            }
            let page_path = format!("{name}{suffix}");
            let golden = std::fs::read(&page_path)
                .unwrap_or_else(|err| panic!("golden page {page_path} could not be read: {err}"));
            let values: Vec<T::T> = std::fs::read(&path)
                .unwrap()
                .chunks_exact(T::T::BYTE_WIDTH)
                .map(T::T::read_le)
                .collect();

            assert_eq!(
                decode_page::<T>(&golden, values.len()).unwrap(),
                values,
                "{page_path} decode"
            );
            if let Some(make_encoder) = make_encoder {
                let mut encoder = make_encoder();
                encoder.put(&values).unwrap();
                let ours = encoder.flush_buffer().unwrap();
                assert_eq!(ours[..], golden[..], "{page_path} encode");
            }
            checked += 1;
        }
        assert!(checked > 0, "no {suffix} pages in {}", dir.display());
    }

    /// The golden pages this encoder writes, for INT32 and INT64: `.raw` with the delta mode off,
    /// `.auto` with the planner's choice and `.seq` with every vector differenced. Each decodes to
    /// its values, and the encoder configured the same way reproduces it byte for byte.
    #[test]
    fn test_golden_pages_round_trip_byte_for_byte() {
        check_golden_pages::<Int32Type>(
            ".raw.page",
            Some(|| {
                PforEncoder::new()
                    .with_delta_mode(PforDeltaMode::Disabled)
                    .unwrap()
            }),
        );
        check_golden_pages::<Int64Type>(
            ".i64.raw.page",
            Some(|| {
                PforEncoder::new()
                    .with_delta_mode(PforDeltaMode::Disabled)
                    .unwrap()
            }),
        );
        check_golden_pages::<Int32Type>(".auto.page", Some(PforEncoder::new));
        check_golden_pages::<Int64Type>(".i64.auto.page", Some(PforEncoder::new));
        check_golden_pages::<Int32Type>(
            ".seq.page",
            Some(|| PforEncoder::new().with_force_delta(true)),
        );
        check_golden_pages::<Int64Type>(
            ".i64.seq.page",
            Some(|| PforEncoder::new().with_force_delta(true)),
        );
    }

    /// The `.plain` pages, framed at the minimum. The frame search can pick another frame for the
    /// same values, so these pages only have to decode.
    #[test]
    fn test_minimum_frame_pages_decode() {
        check_golden_pages::<Int32Type>(".plain.page", None);
        check_golden_pages::<Int64Type>(".i64.plain.page", None);
    }
}
