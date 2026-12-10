// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! PFOR decoder. See [`crate::encodings::pfor`] for the wire format.

use std::marker::PhantomData;

use bytes::Bytes;

use super::Decoder;
use crate::basic::Encoding;
use crate::data_type::DataType;
use crate::encodings::fastlanes::{BLOCK_SIZE, LANES, prefix_sum_and_untranspose, unpack_block};
use crate::encodings::pfor::{
    DEFAULT_LOG_VECTOR_SIZE, HEADER_SIZE, OFFSET_SIZE, PACKING_MODE_FOR_BIT_PACK, POSITION_SIZE,
    PforHeader, PforInt, PforVectorInfo, STORED_LANE_BASES, fastlanes_applies, read_offset,
    validate_offsets,
};
use crate::errors::{ParquetError, Result};
use crate::util::bit_util::BitReader;

/// Decoder for [`Encoding::PFOR`].
///
/// Decodes one vector at a time into an internal buffer, allowing [`Decoder::get`] to stop and
/// resume within a vector.
pub struct PforDecoder<T: DataType> {
    /// The page, from its header on. `None` until [`Decoder::set_data`].
    data: Option<Bytes>,
    header: PforHeader,
    /// Current decoded vector.
    vector: Vec<T::T>,
    /// Next unread value in [`Self::vector`].
    vector_pos: usize,
    next_vector: usize,
    values_left: usize,
    /// Scratch for a vector in FL_ORDER, allocated at the first one and kept across vectors.
    fastlanes_grid: Option<Box<[u32; BLOCK_SIZE]>>,
    _phantom: PhantomData<T>,
}

impl<T: DataType> Default for PforDecoder<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: DataType> PforDecoder<T> {
    /// Creates a new [`PforDecoder`].
    pub fn new() -> Self {
        Self {
            data: None,
            header: PforHeader {
                packing_mode: PACKING_MODE_FOR_BIT_PACK,
                log_vector_size: DEFAULT_LOG_VECTOR_SIZE,
                value_byte_width: 0,
                num_elements: 0,
            },
            vector: Vec::new(),
            vector_pos: 0,
            next_vector: 0,
            values_left: 0,
            fastlanes_grid: None,
            _phantom: PhantomData,
        }
    }
}

impl<T: DataType> PforDecoder<T>
where
    T::T: PforInt,
{
    fn elements_in_vector(&self, index: usize) -> usize {
        let vector_size = self.header.vector_size();
        let start = index * vector_size;
        std::cmp::min(vector_size, self.header.num_elements as usize - start)
    }

    /// Decode vector `index` into [`Self::vector`], which is left empty if the vector is malformed.
    fn decode_vector(&mut self, index: usize) -> Result<()> {
        let mut vector = std::mem::take(&mut self.vector);
        vector.resize(self.elements_in_vector(index), T::T::default());
        let result = self.decode_vector_into(index, &mut vector);
        if result.is_err() {
            vector.clear();
        }
        self.vector = vector;
        result
    }

    /// Decode vector `index` into `out`, which holds exactly its elements.
    fn decode_vector_into(&mut self, index: usize, out: &mut [T::T]) -> Result<()> {
        let data = self
            .data
            .as_ref()
            .ok_or_else(|| general_err!("PFOR decoder has no data"))?;
        let num_elements = out.len();
        debug_assert_eq!(num_elements, self.elements_in_vector(index));

        // Offsets count from the start of the offset array, which follows the header.
        let payload = &data[HEADER_SIZE..];
        // Each vector is bounded by the next one's offset, so a vector whose sections run past its
        // own bytes is rejected instead of decoded out of the next vector.
        let vector_at = read_offset(payload, index);
        let vector_end = if index + 1 < self.header.num_vectors() {
            read_offset(payload, index + 1)
        } else {
            payload.len()
        };
        let src = &payload[vector_at..vector_end];

        let layout = VectorLayout::read(src, num_elements, self.header.packing_mode)?;
        let info = layout.info;
        let frame = info.frame_of_reference;

        if layout.use_fl_order {
            let grid = self
                .fastlanes_grid
                .get_or_insert_with(|| Box::new([0; BLOCK_SIZE]));
            return decode_fastlanes(out, grid, &layout, src);
        }

        if info.bit_width > 0 {
            // Slice out of the page rather than out of `src`: BitReader wants an owned `Bytes`.
            let packed_at = HEADER_SIZE + vector_at + layout.packed_at;
            let packed = data.slice(packed_at..packed_at + layout.packed_bytes);
            unpack_residuals(out, packed, info.bit_width, frame)?;
        } else {
            // Width zero: every slot not patched below is the frame itself.
            out.fill(frame);
        }

        if info.num_exceptions > 0 {
            patch_exceptions(
                out,
                &src[layout.positions_at..layout.values_at],
                &src[layout.values_at..layout.values_end],
            )?;
        }

        // Patch before accumulating because exceptions in delta vectors are deltas. An
        // unpatched zero would affect every following value.
        if info.is_delta {
            accumulate(out, layout.start_value);
        }

        Ok(())
    }

    /// Returns `false` once every vector of the page has been read and [`Self::vector`] is used
    /// up. Otherwise [`Self::vector`] has a value at `vector_pos`.
    fn ensure_vector(&mut self) -> Result<bool> {
        while self.vector_pos >= self.vector.len() {
            if self.next_vector >= self.header.num_vectors() {
                return Ok(false);
            }
            self.decode_vector(self.next_vector)?;
            self.next_vector += 1;
            self.vector_pos = 0;
        }
        Ok(true)
    }

    /// The body of [`Decoder::get`]. A vector's position moves past it only once it has decoded,
    /// so a call that fails on a malformed vector fails again if retried.
    fn get_into(&mut self, buffer: &mut [T::T], written: &mut usize) -> Result<()> {
        while *written < buffer.len() {
            // A whole vector that fits in what the caller asked for is decoded straight into the
            // caller's buffer, saving the copy out of the decoder's own.
            if self.vector_pos >= self.vector.len() && self.next_vector < self.header.num_vectors()
            {
                let whole = self.elements_in_vector(self.next_vector);
                if whole <= buffer.len() - *written {
                    let out = &mut buffer[*written..*written + whole];
                    self.decode_vector_into(self.next_vector, out)?;
                    self.next_vector += 1;
                    self.vector.clear();
                    self.vector_pos = 0;
                    *written += whole;
                    continue;
                }
            }
            if !self.ensure_vector()? {
                break;
            }
            let available = self.vector.len() - self.vector_pos;
            let take = std::cmp::min(available, buffer.len() - *written);
            buffer[*written..*written + take]
                .clone_from_slice(&self.vector[self.vector_pos..self.vector_pos + take]);
            self.vector_pos += take;
            *written += take;
        }
        Ok(())
    }

    /// The body of [`Decoder::skip`], with the same rule for a malformed vector as
    /// [`Self::get_into`].
    fn skip_into(&mut self, num_values: usize, skipped: &mut usize) -> Result<()> {
        while *skipped < num_values {
            // The offset table permits whole-vector skips without decoding.
            if self.vector_pos >= self.vector.len() {
                if self.next_vector >= self.header.num_vectors() {
                    break;
                }
                let whole = self.elements_in_vector(self.next_vector);
                if *skipped + whole <= num_values {
                    self.next_vector += 1;
                    self.vector.clear();
                    self.vector_pos = 0;
                    *skipped += whole;
                    continue;
                }
            }
            if !self.ensure_vector()? {
                break;
            }
            let available = self.vector.len() - self.vector_pos;
            let take = std::cmp::min(available, num_values - *skipped);
            self.vector_pos += take;
            *skipped += take;
        }
        Ok(())
    }
}

impl<T: DataType> Decoder<T> for PforDecoder<T>
where
    T::T: PforInt,
{
    fn set_data(&mut self, data: Bytes, num_values: usize) -> Result<()> {
        let header = PforHeader::read::<T::T>(&data)?;

        // `num_values` can include nulls for V1 pages, whereas the PFOR header counts encoded
        // values. The encoded count must not exceed the number implied by the levels.
        if header.num_elements as usize > num_values {
            return Err(general_err!(
                "PFOR header element count {} exceeds the {} values the page has room for",
                header.num_elements,
                num_values
            ));
        }

        let num_vectors = header.num_vectors();
        let offset_array_size = num_vectors * OFFSET_SIZE;
        if HEADER_SIZE + offset_array_size > data.len() {
            return Err(general_err!(
                "PFOR offset array for {} vectors does not fit in {} bytes",
                num_vectors,
                data.len()
            ));
        }
        let payload_size = data.len() - HEADER_SIZE;
        if num_vectors == 0 && payload_size > 0 {
            return Err(general_err!(
                "PFOR empty page has {} trailing bytes",
                payload_size
            ));
        }
        validate_offsets(&data[HEADER_SIZE..], num_vectors, payload_size)?;

        self.values_left = header.num_elements as usize;
        self.header = header;
        self.data = Some(data);
        self.vector.clear();
        self.vector_pos = 0;
        self.next_vector = 0;
        Ok(())
    }

    fn get(&mut self, buffer: &mut [T::T]) -> Result<usize> {
        let mut written = 0;
        let result = self.get_into(buffer, &mut written);
        // Values written before a malformed vector are consumed even though the call fails.
        self.values_left -= written;
        result.map(|()| written)
    }

    fn values_left(&self) -> usize {
        self.values_left
    }

    fn encoding(&self) -> Encoding {
        Encoding::PFOR
    }

    fn skip(&mut self, num_values: usize) -> Result<usize> {
        let mut skipped = 0;
        let result = self.skip_into(num_values, &mut skipped);
        self.values_left -= skipped;
        result.map(|()| skipped)
    }
}

/// Where the parts of one encoded vector sit, once their sizes have been checked.
///
/// Wire-derived sizes are checked against the vector length and remaining input before use. All
/// offsets are relative to the start of the vector.
#[derive(Debug, Clone, Copy)]
struct VectorLayout<V> {
    info: PforVectorInfo<V>,
    /// First value of a delta vector, zero otherwise.
    start_value: V,
    /// Whether the vector is stored in FL_ORDER, and so carries lane bases after the start value.
    use_fl_order: bool,
    /// Where the lane bases of an FL_ORDER vector start.
    lane_bases_at: usize,
    packed_at: usize,
    packed_bytes: usize,
    positions_at: usize,
    values_at: usize,
    values_end: usize,
}

impl<V: PforInt> VectorLayout<V> {
    fn read(src: &[u8], num_elements: usize, packing_mode: u8) -> Result<Self> {
        let info = PforVectorInfo::<V>::read(src)?;
        let use_fl_order =
            fastlanes_applies(packing_mode, info.is_delta, V::BYTE_WIDTH, num_elements);
        let info_bytes = info.stored_bytes()
            + if use_fl_order {
                STORED_LANE_BASES * V::BYTE_WIDTH
            } else {
                0
            };
        if info_bytes > src.len() {
            return Err(general_err!(
                "PFOR vector needs {} bytes of metadata but only {} remain",
                info_bytes,
                src.len()
            ));
        }

        // Each delta vector carries its first value so it can decode independently.
        let start_value = if info.is_delta {
            V::read_le(&src[V::INFO_SIZE..])
        } else {
            V::default()
        };

        if info.num_exceptions as usize > num_elements {
            return Err(general_err!(
                "PFOR vector has {} exceptions but only {} elements",
                info.num_exceptions,
                num_elements
            ));
        }

        let num_exceptions = info.num_exceptions as usize;
        let packed_bytes = (num_elements * info.bit_width as usize).div_ceil(8);
        let positions_at = info_bytes + packed_bytes;
        let values_at = positions_at + num_exceptions * POSITION_SIZE;
        let values_end = values_at + num_exceptions * V::BYTE_WIDTH;
        if values_end > src.len() {
            return Err(general_err!(
                "PFOR vector needs {} bytes but only {} remain",
                values_end,
                src.len()
            ));
        }
        if values_end < src.len() {
            return Err(general_err!(
                "PFOR vector has {} trailing bytes",
                src.len() - values_end
            ));
        }

        Ok(Self {
            info,
            start_value,
            use_fl_order,
            lane_bases_at: info.stored_bytes(),
            packed_at: info_bytes,
            packed_bytes,
            positions_at,
            values_at,
            values_end,
        })
    }
}

/// Unpack the residuals into `out` and add the frame back.
///
/// The frame is added with unsigned modular arithmetic, matching the encoder.
fn unpack_residuals<V: PforInt>(
    out: &mut [V],
    packed: Bytes,
    bit_width: u8,
    frame: V,
) -> Result<()> {
    let mut reader = BitReader::new(packed);
    let unpacked = reader.get_batch(out, bit_width as usize);
    if unpacked != out.len() {
        return Err(general_err!(
            "PFOR vector unpacked {} of {} values",
            unpacked,
            out.len()
        ));
    }
    let frame_bits = frame.to_bits();
    if frame_bits != 0 {
        for slot in out {
            *slot = V::from_bits(slot.to_bits().wrapping_add(frame_bits));
        }
    }
    Ok(())
}

/// Decode a delta vector stored in FL_ORDER: one full block of four-byte values, with the
/// differences summed per lane from the bases stored with it.
fn decode_fastlanes<V: PforInt>(
    out: &mut [V],
    grid: &mut [u32; BLOCK_SIZE],
    layout: &VectorLayout<V>,
    src: &[u8],
) -> Result<()> {
    let out = V::as_fastlanes_block(out)
        .ok_or_else(|| general_err!("PFOR FastLanes vector is not one block of 4-byte values"))?;
    let info = layout.info;
    let frame = info.frame_of_reference.to_bits() as u32;
    if info.bit_width > 0 {
        let packed = &src[layout.packed_at..layout.packed_at + layout.packed_bytes];
        unpack_block(info.bit_width, packed, grid, frame);
    } else {
        grid.fill(frame);
    }
    if info.num_exceptions > 0 {
        let positions = &src[layout.positions_at..layout.values_at];
        let values = &src[layout.values_at..layout.values_end];
        patch_with(grid, positions, values, V::BYTE_WIDTH, |b| {
            u32::from_le_bytes(b[..4].try_into().unwrap())
        })?;
    }
    let mut bases = [0u32; LANES];
    bases[0] = layout.start_value.to_bits() as u32;
    let lane_bases = &src[layout.lane_bases_at..][..STORED_LANE_BASES * V::BYTE_WIDTH];
    for (l, base) in bases[1..].iter_mut().enumerate() {
        *base = u32::from_le_bytes(lane_bases[l * 4..][..4].try_into().unwrap());
    }
    prefix_sum_and_untranspose(grid, &bases, out);
    Ok(())
}

/// Patch the exceptions over `out`, taking their positions and values from the two arrays that
/// close the vector.
///
/// An exception carries whatever the packed stream carries: a value in a non-delta vector, a
/// difference in a differenced one.
fn patch_exceptions<V: PforInt>(out: &mut [V], positions: &[u8], values: &[u8]) -> Result<()> {
    patch_with(out, positions, values, V::BYTE_WIDTH, V::read_le)
}

/// [`patch_exceptions`] for any slot type, given the byte width and reader of one value.
fn patch_with<S>(
    out: &mut [S],
    positions: &[u8],
    values: &[u8],
    byte_width: usize,
    read: impl Fn(&[u8]) -> S,
) -> Result<()> {
    let num_exceptions = positions.len() / POSITION_SIZE;

    // Check every position before patching, so a corrupt page returns an error instead of
    // panicking on the index.
    let mut max_position = 0u16;
    for i in 0..num_exceptions {
        let at = i * POSITION_SIZE;
        let position = u16::from_le_bytes([positions[at], positions[at + 1]]);
        max_position = max_position.max(position);
    }
    if max_position as usize >= out.len() {
        return Err(general_err!(
            "PFOR exception position {} is outside a vector of {} elements",
            max_position,
            out.len()
        ));
    }

    for i in 0..num_exceptions {
        let at = i * POSITION_SIZE;
        let position = u16::from_le_bytes([positions[at], positions[at + 1]]) as usize;
        out[position] = read(&values[i * byte_width..]);
    }
    Ok(())
}

/// Turn the differences in `out` into values, starting from `start`.
///
/// The sum runs in the unsigned domain for the same reason the frame add does.
fn accumulate<V: PforInt>(out: &mut [V], start: V) {
    let mut acc = start.to_bits();
    for slot in out {
        acc = acc.wrapping_add(slot.to_bits());
        *slot = V::from_bits(acc);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_type::{Int32Type, Int64Type};

    use crate::encodings::fastlanes::run_start;
    use crate::encodings::pfor::PACKING_MODE_FASTLANES_DELTA;
    use crate::encodings::pfor::test_util::{decode_page, encode_page};

    /// Assemble a page out of literal vector bodies, filling in the offset array.
    fn page(
        log_vector_size: u8,
        value_byte_width: u8,
        num_elements: i32,
        vectors: &[Vec<u8>],
    ) -> Vec<u8> {
        let mut out = vec![PACKING_MODE_FOR_BIT_PACK, log_vector_size, value_byte_width];
        out.extend_from_slice(&num_elements.to_le_bytes());
        let offset_array_at = out.len();
        out.resize(offset_array_at + vectors.len() * OFFSET_SIZE, 0);
        for (v, body) in vectors.iter().enumerate() {
            let offset = (out.len() - offset_array_at) as u32;
            let at = offset_array_at + v * OFFSET_SIZE;
            out[at..at + OFFSET_SIZE].copy_from_slice(&offset.to_le_bytes());
            out.extend_from_slice(body);
        }
        out
    }

    const WIDTH_ZERO_START: i32 = 5;
    const WIDTH_ZERO_FRAME: i32 = 3;

    fn width_zero_value(i: usize) -> i32 {
        WIDTH_ZERO_START + (i as i32 + 1) * WIDTH_ZERO_FRAME
    }

    /// A width-0 delta vector in FL_ORDER, with `num_lane_bases` of its 31 lane bases.
    ///
    /// Every difference is the frame, slot 0 included, so value `i` is `start + (i + 1) * frame`.
    /// Lane `l` starts from its base, the value before its run, so the bases are values of that
    /// sequence.
    fn width_zero_fastlanes_page(num_lane_bases: usize) -> Vec<u8> {
        let mut vector = Vec::new();
        vector.extend_from_slice(&WIDTH_ZERO_FRAME.to_le_bytes());
        vector.extend_from_slice(&[0x80, 0x00, 0x00]); // width 0 with the delta flag, no exceptions
        vector.extend_from_slice(&WIDTH_ZERO_START.to_le_bytes());
        for lane in 1..=num_lane_bases {
            vector.extend_from_slice(&width_zero_value(run_start(lane) - 1).to_le_bytes());
        }
        let mut page = page(10, 4, 1024, &[vector]);
        page[0] = PACKING_MODE_FASTLANES_DELTA;
        page
    }

    #[test]
    fn test_fastlanes_width_zero_with_a_nonzero_frame() {
        let expected: Vec<i32> = (0..1024).map(width_zero_value).collect();
        let page = width_zero_fastlanes_page(STORED_LANE_BASES);
        assert_eq!(decode_page::<Int32Type>(&page, 1024).unwrap(), expected);
    }

    #[test]
    fn test_fastlanes_rejects_truncated_lane_bases() {
        let page = width_zero_fastlanes_page(STORED_LANE_BASES - 1);
        assert!(decode_page::<Int32Type>(&page, 1024).is_err());
    }

    /// An empty page header in packing mode `packing_mode`.
    fn empty_page(packing_mode: u8, log_vector_size: u8, value_byte_width: u8) -> Bytes {
        let mut page = page(log_vector_size, value_byte_width, 0, &[]);
        page[0] = packing_mode;
        Bytes::from(page)
    }

    #[test]
    fn test_fastlanes_rejects_mode_one_with_eight_byte_values() {
        let mut decoder = PforDecoder::<Int64Type>::new();
        assert!(
            decoder
                .set_data(empty_page(PACKING_MODE_FOR_BIT_PACK, 10, 8), 0)
                .is_ok()
        );
        assert!(
            decoder
                .set_data(empty_page(PACKING_MODE_FASTLANES_DELTA, 10, 8), 0)
                .is_err()
        );
    }

    #[test]
    fn test_fastlanes_rejects_mode_one_with_another_vector_size() {
        let mut decoder = PforDecoder::<Int32Type>::new();
        assert!(
            decoder
                .set_data(empty_page(PACKING_MODE_FASTLANES_DELTA, 10, 4), 0)
                .is_ok()
        );
        for log_vector_size in [9, 11] {
            let page = empty_page(PACKING_MODE_FASTLANES_DELTA, log_vector_size, 4);
            assert!(decoder.set_data(page, 0).is_err(), "{log_vector_size}");
        }
    }

    #[test]
    fn test_patch_exceptions_writes_positions_and_values() {
        let mut out = vec![0i32; 4];
        let positions = [1u16, 3]
            .iter()
            .flat_map(|p| p.to_le_bytes())
            .collect::<Vec<_>>();
        let values = [-7i32, 9]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<_>>();
        patch_exceptions(&mut out, &positions, &values).unwrap();
        assert_eq!(out, vec![0, -7, 0, 9]);
    }

    #[test]
    fn test_patch_exceptions_rejects_a_position_one_past_the_end() {
        let mut out = vec![0i32; 4];
        let err = patch_exceptions(&mut out, &4u16.to_le_bytes(), &0i32.to_le_bytes()).unwrap_err();
        assert!(
            err.to_string().contains("outside a vector of 4 elements"),
            "{err}"
        );
    }

    #[test]
    fn test_accumulate_sums_differences_and_wraps_at_the_type_width() {
        let mut out = vec![0i32, 5, -2, 7];
        accumulate(&mut out, 10);
        assert_eq!(out, vec![10, 15, 13, 20]);

        // A sum past the type's range wraps, matching what the encoder differenced.
        let mut out = vec![0i32, 1];
        accumulate(&mut out, i32::MAX);
        assert_eq!(out, vec![i32::MAX, i32::MIN]);
    }

    #[test]
    fn test_unpack_residuals_adds_the_frame_back() {
        // Four 4-bit residuals 1, 2, 3, 4 over a frame of 1000.
        let packed = Bytes::from(vec![0x21u8, 0x43]);
        let mut out = vec![0i32; 4];
        unpack_residuals(&mut out, packed, 4, 1000).unwrap();
        assert_eq!(out, vec![1001, 1002, 1003, 1004]);
    }

    #[test]
    fn test_unpack_residuals_rejects_a_buffer_that_runs_short() {
        let mut out = vec![0i32; 8];
        let err = unpack_residuals(&mut out, Bytes::from(vec![0u8]), 4, 0).unwrap_err();
        assert!(err.to_string().contains("unpacked 2 of 8 values"), "{err}");
    }

    #[test]
    fn test_decode_hand_built_page() {
        // One page written out in full, so that a change to the layout has to change this test.
        // Two vectors of eight: the first packs 100..=107 at three bits over a frame of 100, the
        // second is a pair of sevens and so packs at width zero.
        #[rustfmt::skip]
        let golden = vec![
            // header: bit-packed mode, 2^3 values per vector, 4-byte values, 10 elements
            0x00, 0x03, 0x04, 0x0A, 0x00, 0x00, 0x00,
            // offsets: the first vector starts just past the 8-byte array, the second 10 bytes on
            0x08, 0x00, 0x00, 0x00,
            0x12, 0x00, 0x00, 0x00,
            // vector 0 info: frame 100, width 3, no exceptions
            0x64, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00,
            // vector 0 residuals 0..=7 at 3 bits, least significant bit first
            0x88, 0xC6, 0xFA,
            // vector 1 info: frame 7, width 0, no exceptions, so no residuals
            0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        assert_eq!(
            decode_page::<Int32Type>(&golden, 10).unwrap(),
            vec![100, 101, 102, 103, 104, 105, 106, 107, 7, 7]
        );
    }

    #[test]
    fn test_decode_rejects_more_exceptions_than_elements() {
        // Eight elements but nine exceptions, which the info block alone states.
        let vector = vec![0x00, 0x00, 0x00, 0x00, 0x03, 0x09, 0x00];
        let err = decode_page::<Int32Type>(&page(3, 4, 8, &[vector]), 8).unwrap_err();
        assert!(err.to_string().contains("exceptions but only 8"), "{err}");
    }

    #[test]
    fn test_decode_exceptions_are_applied_in_stored_order() {
        // Writers store increasing positions, but this reader accepts any order and patches in
        // stored order: a repeated position takes the later value, and a decreasing pair patches
        // each slot it names.
        let cases = [
            ([3u16, 3], [0, 0, 0, 2, 0, 0, 0, 0]),
            ([5, 2], [0, 0, 2, 0, 0, 1, 0, 0]),
        ];
        for (positions, expected) in cases {
            #[rustfmt::skip]
            let mut vector = vec![
                0x00, 0x00, 0x00, 0x00, 0x03, 0x02, 0x00, // frame 0, width 3, two exceptions
                0x00, 0x00, 0x00,                         // eight residuals at 3 bits
            ];
            vector.extend(positions.iter().flat_map(|p| p.to_le_bytes()));
            vector.extend_from_slice(&[1, 0, 0, 0, 2, 0, 0, 0]);
            assert_eq!(
                decode_page::<Int32Type>(&page(3, 4, 8, &[vector]), 8).unwrap(),
                expected.to_vec(),
                "{positions:?}"
            );
        }
    }

    #[test]
    fn test_decode_exceptions_are_patched() {
        // 10..=16 pack at three bits over a frame of 10; 1000 does not, so it travels as an
        // exception and its packed slot holds a zero.
        #[rustfmt::skip]
        let vector = vec![
            0x0A, 0x00, 0x00, 0x00, 0x03, 0x01, 0x00, // frame 10, width 3, one exception
            0x88, 0xC6, 0x1A,                         // residuals 0..=6 then the placeholder
            0x07, 0x00,                               // exception position 7
            0xE8, 0x03, 0x00, 0x00,                   // exception value 1000
        ];
        assert_eq!(
            decode_page::<Int32Type>(&page(3, 4, 8, &[vector]), 8).unwrap(),
            vec![10, 11, 12, 13, 14, 15, 16, 1000]
        );
    }

    #[test]
    fn test_decode_below_frame_values_are_patched() {
        // The frame does not have to be the minimum. Here it is 100 and one value sits below it,
        // where the residual wraps and fails the width test from the other side. This lets one
        // window cover a cluster with outliers on both sides of it.
        #[rustfmt::skip]
        let vector = vec![
            0x64, 0x00, 0x00, 0x00, 0x02, 0x02, 0x00, // frame 100, width 2, two exceptions
            0x24,                                     // residuals 0, 1, 2, and one placeholder
            0x00, 0x00,                               // position 0
            0x03, 0x00,                               // position 3
            0xC6, 0xFF, 0xFF, 0xFF,                   // -58
            0xE8, 0x03, 0x00, 0x00,                   // 1000
        ];
        assert_eq!(
            decode_page::<Int32Type>(&page(3, 4, 4, &[vector]), 4).unwrap(),
            vec![-58, 101, 102, 1000]
        );
    }

    #[test]
    fn test_decode_delta_vector() {
        // The differencing flag in bit 7 of the width byte, a start value between the info and the
        // residuals, and d[0] == 0.
        #[rustfmt::skip]
        let vector = vec![
            0x00, 0x00, 0x00, 0x00, 0x82, 0x00, 0x00, // frame 0, width 2 with the delta flag
            0xE8, 0x03, 0x00, 0x00,                   // start value 1000
            0xA8, 0xAA,                               // 0 then seven twos, at 2 bits each
        ];
        assert_eq!(
            decode_page::<Int32Type>(&page(3, 4, 8, &[vector]), 8).unwrap(),
            vec![1000, 1002, 1004, 1006, 1008, 1010, 1012, 1014]
        );
    }

    #[test]
    fn test_decode_delta_vector_patches_before_summing() {
        // An exception in a delta vector holds a difference, and the sum has to run after the
        // patch: summing first would carry the placeholder zero into every value after it.
        #[rustfmt::skip]
        let vector = vec![
            0x00, 0x00, 0x00, 0x00, 0x81, 0x01, 0x00, // frame 0, width 1 with the delta flag
            0x0A, 0x00, 0x00, 0x00,                   // start value 10
            0x0A,                                     // differences 0, 1, 0 (a placeholder), 1
            0x02, 0x00,                               // exception position 2
            0xF4, 0x01, 0x00, 0x00,                   // exception difference 500
        ];
        assert_eq!(
            decode_page::<Int32Type>(&page(3, 4, 4, &[vector]), 4).unwrap(),
            vec![10, 11, 511, 512]
        );
    }

    #[test]
    fn test_decode_delta_vector_at_width_zero() {
        // A width-0 delta vector stores no residuals: every difference is the frame, slot 0
        // included, and the running sum starts from the start value, so value i is
        // start + (i + 1) * frame. A writer never sets a nonzero frame on a width-0 vector
        // with no exceptions, because slot 0 always holds a difference of zero, but a reader
        // decodes it like any other vector.
        #[rustfmt::skip]
        let vector = vec![
            0x03, 0x00, 0x00, 0x00, 0x80, 0x00, 0x00, // frame 3, width 0 with the delta flag
            0x05, 0x00, 0x00, 0x00,                   // start value 5
        ];
        assert_eq!(
            decode_page::<Int32Type>(&page(3, 4, 4, &[vector]), 4).unwrap(),
            vec![8, 11, 14, 17]
        );

        // The frame a writer produces for a width-0 delta vector with no exceptions is zero,
        // which gives a constant run of the start value.
        #[rustfmt::skip]
        let vector = vec![
            0x00, 0x00, 0x00, 0x00, 0x80, 0x00, 0x00, // frame 0, width 0 with the delta flag
            0x05, 0x00, 0x00, 0x00,                   // start value 5
        ];
        assert_eq!(
            decode_page::<Int32Type>(&page(3, 4, 4, &[vector]), 4).unwrap(),
            vec![5, 5, 5, 5]
        );
    }

    #[test]
    fn test_decode_int64_at_full_width() {
        // Width 64 needs all seven bits of the width field. At that width the residuals are
        // just little-endian words, which is what makes the page writable by hand.
        let frame = i64::MIN;
        let values = vec![i64::MIN, i64::MAX, -1, 0, 1, 2, 3, 4];
        let mut vector = frame.to_le_bytes().to_vec();
        vector.push(64);
        vector.extend_from_slice(&0u16.to_le_bytes());
        for value in &values {
            vector.extend_from_slice(&(value.wrapping_sub(frame) as u64).to_le_bytes());
        }
        assert_eq!(
            decode_page::<Int64Type>(&page(3, 8, 8, &[vector]), 8).unwrap(),
            values
        );
    }

    #[test]
    fn test_decode_empty_page() {
        // No values still has to be a readable page: a reader loads the header before it knows how
        // many values the page holds.
        let empty = page(3, 4, 0, &[]);
        assert_eq!(empty.len(), HEADER_SIZE);
        assert!(decode_page::<Int32Type>(&empty, 0).unwrap().is_empty());
    }

    #[test]
    fn test_get_stops_and_resumes_mid_vector() {
        // Vectors of eight, read three at a time, so every read but the first starts part-way into
        // a buffered vector and one of them spans a vector boundary.
        let expected: Vec<i32> = (0..20).collect();
        let page = encode_page::<Int32Type>(&expected, 8);

        let mut decoder = PforDecoder::<Int32Type>::new();
        decoder.set_data(page, expected.len()).unwrap();

        let mut got = Vec::new();
        let mut buffer = [0i32; 3];
        loop {
            let read = decoder.get(&mut buffer).unwrap();
            if read == 0 {
                break;
            }
            got.extend_from_slice(&buffer[..read]);
            assert_eq!(decoder.values_left(), expected.len() - got.len());
        }
        assert_eq!(got, expected);
    }

    #[test]
    fn test_skip_whole_and_partial_vectors() {
        let expected: Vec<i32> = (0..40).collect();

        // A skip landing exactly on a vector boundary, which decodes nothing at all.
        let mut decoder = PforDecoder::<Int32Type>::new();
        decoder
            .set_data(encode_page::<Int32Type>(&expected, 8), 40)
            .unwrap();
        assert_eq!(decoder.skip(16).unwrap(), 16);
        assert_eq!(decoder.values_left(), 24);
        let mut out = vec![0i32; 24];
        assert_eq!(decoder.get(&mut out).unwrap(), 24);
        assert_eq!(out, expected[16..]);

        // A skip stopping part-way into a vector, then a read that continues from there.
        let mut decoder = PforDecoder::<Int32Type>::new();
        decoder
            .set_data(encode_page::<Int32Type>(&expected, 8), 40)
            .unwrap();
        assert_eq!(decoder.skip(19).unwrap(), 19);
        let mut out = vec![0i32; 5];
        assert_eq!(decoder.get(&mut out).unwrap(), 5);
        assert_eq!(out, expected[19..24]);

        // Alternating reads and skips.
        let mut decoder = PforDecoder::<Int32Type>::new();
        decoder
            .set_data(encode_page::<Int32Type>(&expected, 8), 40)
            .unwrap();
        let mut out = vec![0i32; 3];
        decoder.get(&mut out).unwrap();
        assert_eq!(out, expected[..3]);
        assert_eq!(decoder.skip(30).unwrap(), 30);
        let mut out = vec![0i32; 7];
        assert_eq!(decoder.get(&mut out).unwrap(), 7);
        assert_eq!(out, expected[33..]);

        // A skip past the end reports how many values it skipped.
        let mut decoder = PforDecoder::<Int32Type>::new();
        decoder
            .set_data(encode_page::<Int32Type>(&expected, 8), 40)
            .unwrap();
        assert_eq!(decoder.skip(100).unwrap(), 40);
        assert_eq!(decoder.values_left(), 0);
        assert_eq!(decoder.get(&mut out).unwrap(), 0);
    }

    #[test]
    fn test_set_data_rejects_a_header_it_cannot_read() {
        let mut decoder = PforDecoder::<Int32Type>::new();
        // Shorter than a header.
        assert!(decoder.set_data(Bytes::from(vec![0u8; 3]), 0).is_err());
        // An INT64 page handed to an INT32 column.
        let page = page(3, 8, 0, &[]);
        assert!(decoder.set_data(Bytes::from(page), 0).is_err());
    }

    #[test]
    fn test_set_data_rejects_more_elements_than_the_page_has_room_for() {
        // The header declares eight values where the page has room for four.
        let page = page(3, 4, 8, &[vec![0u8; 7]]);
        let mut decoder = PforDecoder::<Int32Type>::new();
        assert!(decoder.set_data(Bytes::from(page), 4).is_err());
    }

    #[test]
    fn test_set_data_rejects_a_truncated_offset_array() {
        // Two vectors' worth of header, and not enough page left to hold their offsets.
        let mut page = page(3, 4, 16, &[vec![0u8; 7], vec![0u8; 7]]);
        page.truncate(HEADER_SIZE + OFFSET_SIZE);
        let mut decoder = PforDecoder::<Int32Type>::new();
        assert!(decoder.set_data(Bytes::from(page), 16).is_err());
    }

    #[test]
    fn test_set_data_rejects_a_broken_offset_chain() {
        let good = page(3, 4, 16, &[vec![0u8; 7], vec![0u8; 7]]);

        // The second vector starting inside the first.
        let mut broken = good.clone();
        broken[HEADER_SIZE + OFFSET_SIZE..HEADER_SIZE + 2 * OFFSET_SIZE]
            .copy_from_slice(&4u32.to_le_bytes());
        let mut decoder = PforDecoder::<Int32Type>::new();
        assert!(decoder.set_data(Bytes::from(broken), 16).is_err());

        // The first vector not landing just past the offset array.
        let mut broken = good.clone();
        broken[HEADER_SIZE..HEADER_SIZE + OFFSET_SIZE].copy_from_slice(&99u32.to_le_bytes());
        let mut decoder = PforDecoder::<Int32Type>::new();
        assert!(decoder.set_data(Bytes::from(broken), 16).is_err());

        // An offset past the end of the payload.
        let mut broken = good;
        broken[HEADER_SIZE + OFFSET_SIZE..HEADER_SIZE + 2 * OFFSET_SIZE]
            .copy_from_slice(&10_000u32.to_le_bytes());
        let mut decoder = PforDecoder::<Int32Type>::new();
        assert!(decoder.set_data(Bytes::from(broken), 16).is_err());
    }

    #[test]
    fn test_decode_rejects_a_width_the_type_cannot_hold() {
        // Width 33 on an INT32 column. Nothing packs to it, and honoring it would read past the
        // vector.
        let mut vector = vec![0u8; 7];
        vector[4] = 33;
        vector.extend_from_slice(&[0u8; 64]);
        let err = decode_page::<Int32Type>(&page(3, 4, 8, &[vector]), 8).unwrap_err();
        assert!(err.to_string().contains("bit_width"), "{err}");
    }

    #[test]
    fn test_decode_rejects_an_exception_position_outside_the_vector() {
        // Position 8 in a vector of eight: one past the end, and so a write past the end of the
        // decoded buffer.
        #[rustfmt::skip]
        let vector = vec![
            0x00, 0x00, 0x00, 0x00, 0x03, 0x01, 0x00, // width 3, one exception
            0x00, 0x00, 0x00,                         // eight residuals at 3 bits
            0x08, 0x00,                               // position 8, which does not exist
            0x00, 0x00, 0x00, 0x00,
        ];
        let err = decode_page::<Int32Type>(&page(3, 4, 8, &[vector]), 8).unwrap_err();
        assert!(err.to_string().contains("outside a vector"), "{err}");
    }

    #[test]
    fn test_decode_rejects_a_vector_that_runs_off_the_page() {
        // The info block declares eight 32-bit residuals and the page ends after three bytes of
        // them. Every section a vector claims is bounded against what is left of the page.
        #[rustfmt::skip]
        let vector = vec![
            0x00, 0x00, 0x00, 0x00, 0x20, 0x00, 0x00, // width 32
            0x00, 0x00, 0x00,
        ];
        assert!(decode_page::<Int32Type>(&page(3, 4, 8, &[vector]), 8).is_err());

        // The same for the exception sections, which sit after the residuals.
        #[rustfmt::skip]
        let vector = vec![
            0x00, 0x00, 0x00, 0x00, 0x03, 0x02, 0x00, // width 3, two exceptions
            0x00, 0x00, 0x00,                         // the residuals, and then nothing
            0x00, 0x00,
        ];
        assert!(decode_page::<Int32Type>(&page(3, 4, 8, &[vector]), 8).is_err());
    }

    #[test]
    fn test_decode_rejects_a_truncated_info_block() {
        assert!(decode_page::<Int32Type>(&page(3, 4, 8, &[vec![0u8; 6]]), 8).is_err());
    }

    #[test]
    fn test_decode_rejects_a_vector_that_runs_into_the_next() {
        // Two vectors whose offsets are one byte apart: the first has one byte of its own, too few
        // for its 7-byte info block, although the page holds 8 bytes from its offset on.
        let mut page = vec![PACKING_MODE_FOR_BIT_PACK, 3, 4];
        page.extend_from_slice(&16i32.to_le_bytes());
        page.extend_from_slice(&8u32.to_le_bytes());
        page.extend_from_slice(&9u32.to_le_bytes());
        page.extend_from_slice(&[1, 0, 0, 0, 0, 0, 0, 0]);
        let err = decode_page::<Int32Type>(&page, 16).unwrap_err();
        assert!(err.to_string().contains("too small"), "{err}");
    }

    #[test]
    fn test_failed_vector_fails_again_when_retried() {
        // Frame 100 at width 0, with one exception at position 99 of an 8-element vector.
        #[rustfmt::skip]
        let bad = vec![
            0x64, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, // frame 100, width 0, one exception
            0x63, 0x00,                               // position 99
            0x01, 0x00, 0x00, 0x00,
        ];
        let one_vector = Bytes::from(page(3, 4, 8, std::slice::from_ref(&bad)));
        let mut decoder = PforDecoder::<Int32Type>::new();

        // Through the decoder's own buffer, after a failed get and after a failed skip.
        for skip_first in [false, true] {
            decoder.set_data(one_vector.clone(), 8).unwrap();
            if skip_first {
                assert!(decoder.skip(4).is_err());
            } else {
                assert!(decoder.get(&mut [0; 4]).is_err());
            }
            assert!(decoder.get(&mut [0; 4]).is_err());
            assert_eq!(decoder.values_left(), 8);
        }

        // Straight into the caller's buffer: the good first vector is consumed, the bad second one
        // fails every time.
        let good = vec![0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]; // frame 1, width 0
        decoder
            .set_data(Bytes::from(page(3, 4, 16, &[good, bad])), 16)
            .unwrap();
        let mut out = [0; 16];
        assert!(decoder.get(&mut out).is_err());
        assert_eq!(out[..8], [1; 8]);
        assert_eq!(decoder.values_left(), 8);
        assert!(decoder.get(&mut out[8..]).is_err());
        assert_eq!(decoder.values_left(), 8);
    }

    #[test]
    fn test_page_with_fewer_elements_than_values_fails_to_read() {
        use crate::column::page::Page;
        use crate::column::reader::ColumnReaderImpl;
        use crate::schema::types::{ColumnDescriptor, ColumnPath, Type as SchemaType};
        use crate::util::test_common::page_util::{
            DataPageBuilder, DataPageBuilderImpl, InMemoryPageReader,
        };
        use std::sync::Arc;

        // The levels declare eight values; the PFOR page holds four.
        for max_def_level in [0, 1] {
            let def_levels: Vec<i16> = if max_def_level == 0 {
                vec![]
            } else {
                vec![1, 1, 0, 1, 1, 1, 0, 1, 1, 1]
            };
            let num_levels = if max_def_level == 0 { 8 } else { 10 };
            for datapage_v2 in [false, true] {
                let descr = Arc::new(ColumnDescriptor::new(
                    Arc::new(
                        SchemaType::primitive_type_builder("v", crate::basic::Type::INT32)
                            .build()
                            .unwrap(),
                    ),
                    max_def_level,
                    0,
                    ColumnPath::from("v"),
                ));
                let page = || -> Page {
                    let mut builder =
                        DataPageBuilderImpl::new(descr.clone(), num_levels, datapage_v2);
                    if max_def_level > 0 {
                        builder.add_def_levels(max_def_level, &def_levels);
                    }
                    builder.add_values::<Int32Type>(Encoding::PFOR, &[1, 2, 3, 4]);
                    builder.consume()
                };
                let case = format!("max_def_level={max_def_level} v2={datapage_v2}");

                let mut reader = ColumnReaderImpl::<Int32Type>::new(
                    descr.clone(),
                    Box::new(InMemoryPageReader::new(vec![page()])),
                );
                let mut values = Vec::new();
                let mut levels = Vec::new();
                let def = (max_def_level > 0).then_some(&mut levels);
                let result = reader.read_records(num_levels as usize, def, None, &mut values);
                assert!(result.is_err(), "read {case}: {result:?}");

                let mut reader = ColumnReaderImpl::<Int32Type>::new(
                    descr.clone(),
                    Box::new(InMemoryPageReader::new(vec![page()])),
                );
                // Skipping the whole page needs no decoding, so stop one record short of it.
                let result = reader.skip_records(num_levels as usize - 1);
                assert!(result.is_err(), "skip {case}: {result:?}");
            }
        }
    }
}
