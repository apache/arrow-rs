// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Decodes BOOLEAN values directly into a packed Arrow bitmap.

use crate::arrow::array_reader::primitive_array::IntoBuffer;
use crate::arrow::arrow_reader::selection::and_then_dense_masks;
use crate::arrow::record_reader::buffer::ValuesBuffer;
use crate::basic::Encoding;
use crate::column::reader::decoder::{ColumnValueDecoder, ColumnValueDecoderImpl};
use crate::data_type::BoolType;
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
/// bitmap, so they are appended without unpacking. Other encodings go
/// through the generic decoder.
pub struct BooleanValueDecoder {
    plain: Option<PlainBits>,
    fallback: ColumnValueDecoderImpl<BoolType>,
    scratch: Vec<bool>,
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

impl ColumnValueDecoder for BooleanValueDecoder {
    type Buffer = BooleanBufferBuilder;

    fn new(col: &ColumnDescPtr) -> Self {
        Self {
            plain: None,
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
        if encoding == Encoding::PLAIN {
            self.plain = Some(PlainBits {
                data,
                bit_offset: 0,
                values_left: num_values.unwrap_or(num_levels),
            });
            Ok(())
        } else {
            self.plain = None;
            self.fallback
                .set_data(encoding, data, num_levels, num_values)
        }
    }

    fn read(&mut self, out: &mut Self::Buffer, num_values: usize) -> Result<usize> {
        match &mut self.plain {
            Some(plain) => {
                let range = plain.take(num_values);
                let read = range.len();
                out.append_packed_range(range, &plain.data);
                Ok(read)
            }
            None => {
                self.scratch.clear();
                let read = self.fallback.read(&mut self.scratch, num_values)?;
                out.append_slice(&self.scratch);
                Ok(read)
            }
        }
    }

    fn skip_values(&mut self, num_values: usize) -> Result<usize> {
        match &mut self.plain {
            Some(plain) => Ok(plain.take(num_values).len()),
            None => self.fallback.skip_values(num_values),
        }
    }
}
