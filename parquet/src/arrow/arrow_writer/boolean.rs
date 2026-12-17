// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use crate::basic::{Encoding, Type};
use crate::bloom_filter::Sbbf;
use crate::column::writer::encoder::{
    ColumnValueEncoder, DataPageValues, DictionaryPage, create_bloom_filter,
};
use crate::column::writer::fallback_encoding;
use crate::data_type::BoolType;
use crate::encodings::encoding::get_encoder_with_properties;
use crate::encodings::rle::RleEncoder;
use crate::errors::Result;
use crate::file::properties::{EnabledStatistics, ResolvedColumnProperties, WriterProperties};
use crate::geospatial::statistics::GeospatialStatistics;
use crate::schema::types::ColumnDescPtr;
use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_buffer::bit_chunk_iterator::BitChunks;
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, bit_util};
use bytes::Bytes;

/// Encodes an Arrow `BooleanArray` from its bitmap, without unpacking each
/// value to a `bool`
pub(crate) struct BooleanEncoder {
    values: BooleanValues,
    num_values: usize,
    true_count: usize,
    statistics_enabled: EnabledStatistics,
    bloom_filter: Option<Sbbf>,
    bloom_filter_target_fpp: f64,
}

enum BooleanValues {
    /// PLAIN packs values LSB first, the layout of an Arrow bitmap
    Plain(BooleanBufferBuilder),
    /// Created on first write, as `RleValueEncoder` does, so size estimates match
    Rle(Option<RleEncoder>),
}

impl BooleanEncoder {
    fn append_range(&mut self, values: &BooleanBuffer, start: usize, len: usize) {
        let offset = values.offset() + start;
        let ones = values.inner().count_set_bits_offset(offset, len);
        self.record(ones, len);
        match &mut self.values {
            BooleanValues::Plain(bits) => {
                bits.append_packed_range(offset..offset + len, values.values())
            }
            BooleanValues::Rle(_) => {
                let chunks = BitChunks::new(values.values(), offset, len);
                for word in &chunks {
                    self.push_word(word, 64);
                }
                self.push_word(chunks.remainder_bits(), chunks.remainder_len());
            }
        }
    }

    /// Appends the values at `indices`, one 64-bit window of the bitmap at a time
    fn append_gather(&mut self, values: &BooleanBuffer, indices: &[usize]) {
        let bytes = values.values();
        let mut i = 0;
        while i < indices.len() {
            let window = (values.offset() + indices[i]) & !63;
            let mut mask = 0_u64;
            while let Some(&idx) = indices.get(i) {
                let bit = (values.offset() + idx).wrapping_sub(window);
                // Ends the window on an index outside it, or one not past the last
                if bit >= 64 || mask >> bit != 0 {
                    break;
                }
                mask |= 1 << bit;
                i += 1;
            }
            let word = bit_util::compress(read_word(bytes, window / 8), mask);
            let len = mask.count_ones() as usize;
            self.record(word.count_ones() as usize, len);
            self.push_word(word, len);
        }
    }

    fn record(&mut self, ones: usize, len: usize) {
        self.num_values += len;
        self.true_count += ones;
        if let Some(bloom_filter) = &mut self.bloom_filter {
            if ones != 0 {
                bloom_filter.insert(&true);
            }
            if ones != len {
                bloom_filter.insert(&false);
            }
        }
    }

    /// Appends the low `len` bits of `word`
    fn push_word(&mut self, word: u64, len: usize) {
        match &mut self.values {
            BooleanValues::Plain(bits) => bits.append_packed_range(0..len, &word.to_le_bytes()),
            BooleanValues::Rle(encoder) => {
                let encoder = encoder.get_or_insert_with(new_rle_encoder);
                let mut unpacked = [0_u64; 64];
                for (bit, value) in unpacked[..len].iter_mut().enumerate() {
                    *value = (word >> bit) & 1;
                }
                encoder.put_batch(&unpacked[..len]);
            }
        }
    }
}

fn new_rle_encoder() -> RleEncoder {
    let mut buffer = Vec::with_capacity(1024);
    // Space for the length prefix, written on flush
    buffer.extend_from_slice(&[0; 4]);
    RleEncoder::new_from_buf(1, buffer)
}

/// Reads the little-endian `u64` at `start`, zero padded past the end of `bytes`
fn read_word(bytes: &[u8], start: usize) -> u64 {
    match bytes.get(start..start + 8) {
        Some(word) => u64::from_le_bytes(word.try_into().unwrap()),
        None => {
            let mut word = [0; 8];
            let tail = &bytes[start..];
            word[..tail.len()].copy_from_slice(tail);
            u64::from_le_bytes(word)
        }
    }
}

impl ColumnValueEncoder for BooleanEncoder {
    type T = bool;
    type Values = dyn Array;

    fn try_new(
        descr: &ColumnDescPtr,
        props: &WriterProperties,
        column_props: &ResolvedColumnProperties,
    ) -> Result<Self> {
        let encoding = column_props
            .encoding
            .unwrap_or_else(|| fallback_encoding(Type::BOOLEAN, props));
        // Rejects encodings BOOLEAN does not support with the generic writer's errors
        let values = match get_encoder_with_properties::<BoolType>(encoding, descr, column_props)?
            .encoding()
        {
            Encoding::RLE => BooleanValues::Rle(None),
            _ => BooleanValues::Plain(BooleanBufferBuilder::new(0)),
        };
        let (bloom_filter, bloom_filter_target_fpp) = create_bloom_filter(column_props)?;
        Ok(Self {
            values,
            num_values: 0,
            true_count: 0,
            statistics_enabled: column_props.statistics_enabled,
            bloom_filter,
            bloom_filter_target_fpp,
        })
    }

    fn write(&mut self, values: &dyn Array, offset: usize, len: usize) -> Result<()> {
        self.append_range(values.as_boolean().values(), offset, len);
        Ok(())
    }

    fn write_gather(
        &mut self,
        values: &dyn Array,
        indices: &[usize],
        _num_values_in_batch: usize,
    ) -> Result<()> {
        let values = values.as_boolean().values();
        match indices {
            [first, .., last]
                if last - first + 1 == indices.len() && indices.is_sorted_by(|a, b| a < b) =>
            {
                self.append_range(values, *first, indices.len())
            }
            _ => self.append_gather(values, indices),
        }
        Ok(())
    }

    // Counts a value as one byte, as the generic writer does for `bool`
    fn count_values_within_byte_budget_gather(
        _values: &dyn Array,
        indices: &[usize],
        byte_budget: usize,
    ) -> Option<usize> {
        Some(byte_budget.max(1).min(indices.len()))
    }

    fn max_value_bytes(_values: &dyn Array) -> Option<usize> {
        Some(1)
    }

    fn num_values(&self) -> usize {
        self.num_values
    }

    fn has_dictionary(&self) -> bool {
        false
    }

    fn estimated_memory_size(&self) -> usize {
        let values = match &self.values {
            BooleanValues::Plain(bits) => bits.capacity() / 8,
            BooleanValues::Rle(encoder) => {
                encoder.as_ref().map_or(0, |e| e.estimated_memory_size())
            }
        };
        values
            + self
                .bloom_filter
                .as_ref()
                .map_or(0, |bf| bf.estimated_memory_size())
    }

    fn estimated_dict_page_size(&self) -> Option<usize> {
        None
    }

    fn estimated_data_page_size(&self) -> usize {
        match &self.values {
            BooleanValues::Plain(bits) => bits.len().div_ceil(8),
            BooleanValues::Rle(encoder) => encoder.as_ref().map_or(0, |e| e.len()),
        }
    }

    fn flush_dict_page(&mut self) -> Result<Option<DictionaryPage>> {
        Ok(None)
    }

    fn flush_data_page(&mut self) -> Result<DataPageValues<bool>> {
        let (buf, encoding) = match &mut self.values {
            BooleanValues::Plain(bits) => {
                (Bytes::from(bits.finish().into_inner()), Encoding::PLAIN)
            }
            BooleanValues::Rle(encoder) => {
                let mut buf = encoder.take().unwrap_or_else(new_rle_encoder).consume();
                let len = (buf.len() - 4) as i32;
                buf[..4].copy_from_slice(&len.to_le_bytes());
                (buf.into(), Encoding::RLE)
            }
        };
        let num_values = std::mem::take(&mut self.num_values);
        let true_count = std::mem::take(&mut self.true_count);
        let (min_value, max_value) =
            if self.statistics_enabled == EnabledStatistics::None || num_values == 0 {
                (None, None)
            } else {
                (Some(true_count == num_values), Some(true_count != 0))
            };
        Ok(DataPageValues {
            buf,
            num_values,
            encoding,
            min_value,
            max_value,
            nan_count: None,
            variable_length_bytes: None,
        })
    }

    fn flush_bloom_filter(&mut self) -> Option<Sbbf> {
        let mut sbbf = self.bloom_filter.take()?;
        sbbf.fold_to_target_fpp(self.bloom_filter_target_fpp);
        Some(sbbf)
    }

    fn flush_geospatial_statistics(&mut self) -> Option<Box<GeospatialStatistics>> {
        None
    }
}
