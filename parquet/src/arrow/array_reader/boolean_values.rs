// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Decodes BOOLEAN values directly into a packed Arrow bitmap.

use crate::arrow::array_reader::primitive_array::IntoBuffer;
use crate::arrow::buffer::bit_util::and_then_dense_masks;
use crate::arrow::decoder::PackedDecoder;
use crate::arrow::record_reader::buffer::ValuesBuffer;
use crate::basic::Encoding;
use crate::column::reader::decoder::{ColumnValueDecoder, ColumnValueDecoderImpl};
use crate::data_type::BoolType;
use crate::encodings::decoding::rle_value_data;
use crate::errors::{ParquetError, Result};
use crate::schema::types::ColumnDescPtr;
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, Buffer};
use arrow_schema::DataType as ArrowType;
use bytes::Bytes;
use std::ops::Range;

impl IntoBuffer for BooleanBufferBuilder {
    fn into_buffer(self, _target_type: &ArrowType) -> Buffer {
        self.build().into_inner()
    }
}

impl ValuesBuffer for BooleanBufferBuilder {
    fn with_capacity(capacity: usize) -> Self {
        Self::new(capacity)
    }

    fn reserve_exact(&mut self, additional: usize) {
        self.reserve(additional)
    }

    fn pad_nulls(
        &mut self,
        read_offset: usize,
        values_read: usize,
        levels_read: usize,
        valid_mask: &[u8],
    ) -> Result<()> {
        if self.len() != read_offset + values_read {
            return Err(general_err!(
                "found inconsistent buffer length while padding nulls: expected {} values, got {}",
                read_offset + values_read,
                self.len()
            ));
        }
        if valid_mask.len() * 8 < read_offset + levels_read {
            return Err(general_err!("found corrupt level data while padding nulls"));
        }
        let mask = BooleanBuffer::from_bits(valid_mask, read_offset, levels_read);
        if mask.count_set_bits() != values_read {
            return Err(general_err!("found corrupt level data while padding nulls"));
        }
        let values = BooleanBuffer::from_bits(self.as_slice(), read_offset, values_read);
        self.truncate(read_offset);
        self.append_buffer(&and_then_dense_masks(&mask, &values));
        Ok(())
    }
}

/// PLAIN BOOLEAN pages are bit-packed LSB-first, the same layout as an Arrow
/// bitmap, so they are appended without unpacking. RLE pages are decoded with
/// the bit-width-1 decoder used for definition levels, which fills repeated
/// runs and copies bit-packed runs. Other encodings go through the generic decoder.
pub struct BooleanValueDecoder {
    mode: Mode,
    fallback: ColumnValueDecoderImpl<BoolType>,
    scratch: Vec<bool>,
}

enum Mode {
    Plain(PlainBits),
    Rle(RleBits),
    Fallback,
    /// No page, or the current page failed to decode
    Unset,
}

struct PlainBits {
    data: Bytes,
    bit_offset: usize,
    values_left: usize,
}

impl PlainBits {
    fn take(&mut self, num_values: usize) -> Range<usize> {
        let available = self.data.len() * 8 - self.bit_offset;
        let n = num_values.min(self.values_left).min(available);
        let start = self.bit_offset;
        self.bit_offset += n;
        self.values_left -= n;
        start..start + n
    }
}

struct RleBits {
    decoder: PackedDecoder,
    values_left: usize,
}

impl RleBits {
    fn read(&mut self, out: &mut BooleanBufferBuilder, num_values: usize) -> Result<usize> {
        let read = self.decoder.read(out, num_values.min(self.values_left))?;
        self.values_left -= read;
        Ok(read)
    }

    fn skip(&mut self, num_values: usize) -> Result<usize> {
        let (_, skipped) = self
            .decoder
            .skip::<false>(num_values.min(self.values_left))?;
        self.values_left -= skipped;
        Ok(skipped)
    }
}

impl ColumnValueDecoder for BooleanValueDecoder {
    type Buffer = BooleanBufferBuilder;

    fn new(col: &ColumnDescPtr) -> Self {
        Self {
            mode: Mode::Unset,
            fallback: ColumnValueDecoderImpl::new(col),
            scratch: Vec::new(),
        }
    }

    fn set_dict(
        &mut self,
        buf: Bytes,
        num_values: u32,
        encoding: Encoding,
        is_sorted: bool,
    ) -> Result<()> {
        self.fallback.set_dict(buf, num_values, encoding, is_sorted)
    }

    fn set_data(
        &mut self,
        encoding: Encoding,
        data: Bytes,
        num_levels: usize,
        num_values: Option<usize>,
    ) -> Result<()> {
        let values = num_values.unwrap_or(num_levels);
        // A failed set_data must not leave the previous page readable
        self.mode = Mode::Unset;
        self.mode = match encoding {
            Encoding::PLAIN => Mode::Plain(PlainBits {
                data,
                bit_offset: 0,
                values_left: values,
            }),
            Encoding::RLE => {
                let mut decoder = PackedDecoder::new();
                decoder.set_data(Encoding::RLE, rle_value_data(data)?);
                Mode::Rle(RleBits {
                    decoder,
                    values_left: values,
                })
            }
            _ => {
                self.fallback
                    .set_data(encoding, data, num_levels, num_values)?;
                Mode::Fallback
            }
        };
        Ok(())
    }

    fn read(&mut self, out: &mut Self::Buffer, num_values: usize) -> Result<usize> {
        match &mut self.mode {
            Mode::Plain(plain) => {
                let range = plain.take(num_values);
                let read = range.len();
                out.append_packed_range(range, &plain.data);
                Ok(read)
            }
            Mode::Rle(rle) => rle.read(out, num_values),
            Mode::Fallback => {
                self.scratch.clear();
                let read = self.fallback.read(&mut self.scratch, num_values)?;
                out.append_slice(&self.scratch);
                Ok(read)
            }
            Mode::Unset => Err(general_err!("the current data page failed to decode")),
        }
    }

    fn skip_values(&mut self, num_values: usize) -> Result<usize> {
        match &mut self.mode {
            Mode::Plain(plain) => Ok(plain.take(num_values).len()),
            Mode::Rle(rle) => rle.skip(num_values),
            Mode::Fallback => self.fallback.skip_values(num_values),
            Mode::Unset => Err(general_err!("the current data page failed to decode")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::parser::parse_message_type;
    use crate::schema::types::SchemaDescriptor;
    use std::sync::Arc;

    /// Pads `levels` levels after `read_offset` slots that were padded by
    /// earlier reads, and checks every valid slot.
    fn check_pad_nulls(read_offset: usize, levels: usize, is_valid: fn(usize) -> bool) {
        let valid: Vec<bool> = (0..levels).map(is_valid).collect();
        let earlier_valid: Vec<bool> = (0..read_offset).map(|i| i % 2 == 0).collect();
        let earlier_values: Vec<bool> = (0..read_offset).map(|i| i % 3 == 0).collect();
        let values_read = valid.iter().filter(|v| **v).count();
        let values: Vec<bool> = (0..values_read).map(|i| i % 3 != 1).collect();

        let mut mask = BooleanBufferBuilder::new(0);
        mask.append_slice(&earlier_valid);
        mask.append_slice(&valid);
        let mut buffer = BooleanBufferBuilder::new(0);
        buffer.append_slice(&earlier_values);
        buffer.append_slice(&values);

        buffer
            .pad_nulls(read_offset, values_read, valid.len(), mask.as_slice())
            .unwrap();

        let padded = buffer.finish();
        assert_eq!(padded.len(), read_offset + valid.len());
        let mut values = values.iter();
        let expected = earlier_values
            .iter()
            .map(Some)
            .chain(valid.iter().map(|v| v.then(|| values.next().unwrap())));
        for (i, expected) in expected.enumerate() {
            if let Some(expected) = expected {
                assert_eq!(padded.value(i), *expected, "slot {i}");
            }
        }
    }

    #[test]
    fn test_pad_nulls() {
        // read_offset not a multiple of 8
        check_pad_nulls(13, 10, |i| i % 3 != 0);
        // levels cross 64-bit words
        check_pad_nulls(5, 200, |i| i % 7 != 2);
        check_pad_nulls(13, 70, |_| false);
        check_pad_nulls(13, 70, |_| true);
    }

    #[test]
    fn test_pad_nulls_inconsistent_input_returns_err() {
        let valid_mask = Buffer::from_iter([true, false, true, true]);
        let buffer_of = |len| {
            let mut buffer = BooleanBufferBuilder::new(0);
            buffer.append_n(len, true);
            buffer
        };

        // values_read does not match the buffer length
        let err = buffer_of(2)
            .pad_nulls(0, 3, 4, valid_mask.as_slice())
            .unwrap_err();
        assert!(
            err.to_string().contains("inconsistent buffer length"),
            "{err}"
        );

        // the mask is shorter than read_offset + levels_read
        let err = buffer_of(3)
            .pad_nulls(0, 3, 9, valid_mask.as_slice())
            .unwrap_err();
        assert!(err.to_string().contains("corrupt level data"), "{err}");

        // the mask has fewer valid levels than values_read
        let err = buffer_of(4)
            .pad_nulls(0, 4, 4, valid_mask.as_slice())
            .unwrap_err();
        assert!(err.to_string().contains("corrupt level data"), "{err}");
    }

    #[test]
    fn test_failed_page_does_not_read_previous_page() {
        let schema = parse_message_type("message m { REQUIRED BOOLEAN leaf; }").unwrap();
        let column_desc = SchemaDescriptor::new(Arc::new(schema)).column(0);

        // The dictionary page is held by the fallback decoder
        let previous_pages: [(Encoding, &[u8]); 2] = [
            (Encoding::PLAIN, &[0b1111]),
            (Encoding::RLE_DICTIONARY, &[1, 4 << 1, 0]),
        ];
        for (encoding, data) in previous_pages {
            let mut decoder = BooleanValueDecoder::new(&column_desc);
            let dict = Bytes::from_static(&[1]);
            decoder.set_dict(dict, 1, Encoding::PLAIN, false).unwrap();
            decoder
                .set_data(encoding, Bytes::from_static(data), 4, Some(4))
                .unwrap();
            let mut out = BooleanBufferBuilder::new(0);
            assert_eq!(decoder.read(&mut out, 1).unwrap(), 1);

            // Too short for the RLE length prefix
            decoder
                .set_data(Encoding::RLE, Bytes::from_static(&[0; 2]), 4, Some(4))
                .unwrap_err();

            for err in [
                decoder.read(&mut out, 1).unwrap_err(),
                decoder.skip_values(1).unwrap_err(),
            ] {
                assert!(
                    err.to_string()
                        .contains("the current data page failed to decode"),
                    "{encoding}: {err}"
                );
            }
        }
    }
}
