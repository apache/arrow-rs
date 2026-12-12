// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::arrow::array_reader::{ArrayReader, read_records, skip_records};
use crate::arrow::buffer::bit_util::{iter_set_bits_rev, sign_extend_be, sign_extend_be_fixed};
use crate::arrow::buffer::offset_buffer::OffsetBuffer;
use crate::arrow::decoder::{DeltaByteArrayDecoder, DictIndexDecoder};
use crate::arrow::record_reader::GenericRecordReader;
use crate::arrow::record_reader::buffer::ValuesBuffer;
use crate::arrow::schema::parquet_to_arrow_field;
use crate::basic::{Encoding, Type};
use crate::column::page::PageIterator;
use crate::column::reader::decoder::{ColumnValueDecoder, normalize_fixed_len_byte_array_payload};
use crate::errors::{ParquetError, Result};
use crate::schema::types::ColumnDescPtr;
use arrow_array::types::{Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, FixedSizeBinaryArray, Float16Array, IntervalDayTimeArray,
    IntervalYearMonthArray, OffsetSizeTrait, PrimitiveArray,
};
use arrow_buffer::{Buffer, IntervalDayTime, i256};
use arrow_data::ArrayDataBuilder;
use arrow_schema::{DataType as ArrowType, IntervalUnit};
use bytes::Bytes;
use half::f16;
use std::any::Any;
use std::ops::Range;
use std::sync::Arc;

/// Returns an [`ArrayReader`] that decodes the provided fixed length byte array column
pub fn make_fixed_len_byte_array_reader(
    pages: Box<dyn PageIterator>,
    column_desc: ColumnDescPtr,
    arrow_type: Option<ArrowType>,
    batch_size: usize,
    padding_threshold: Option<i16>,
) -> Result<Box<dyn ArrayReader>> {
    // Check if Arrow type is specified, else create it from Parquet type
    let data_type = match arrow_type {
        Some(t) => t,
        None => parquet_to_arrow_field(column_desc.as_ref())?
            .data_type()
            .clone(),
    };

    let byte_length = match column_desc.physical_type() {
        Type::FIXED_LEN_BYTE_ARRAY => column_desc.type_length() as usize,
        t => {
            return Err(general_err!(
                "invalid physical type for fixed length byte array reader - {}",
                t
            ));
        }
    };
    match &data_type {
        ArrowType::FixedSizeBinary(_) => {}
        ArrowType::Decimal32(_, _) => {
            if byte_length > 4 {
                return Err(general_err!(
                    "decimal 32 type too large, must be less then 4 bytes, got {}",
                    byte_length
                ));
            }
        }
        ArrowType::Decimal64(_, _) => {
            if byte_length > 8 {
                return Err(general_err!(
                    "decimal 64 type too large, must be less then 8 bytes, got {}",
                    byte_length
                ));
            }
        }
        ArrowType::Decimal128(_, _) => {
            if byte_length > 16 {
                return Err(general_err!(
                    "decimal 128 type too large, must be less than 16 bytes, got {}",
                    byte_length
                ));
            }
        }
        ArrowType::Decimal256(_, _) => {
            if byte_length > 32 {
                return Err(general_err!(
                    "decimal 256 type too large, must be less than 32 bytes, got {}",
                    byte_length
                ));
            }
        }
        ArrowType::Interval(_) => {
            if byte_length != 12 {
                // https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#interval
                return Err(general_err!(
                    "interval type must consist of 12 bytes got {}",
                    byte_length
                ));
            }
        }
        ArrowType::Float16 => {
            if byte_length != 2 {
                return Err(general_err!(
                    "float 16 type must be 2 bytes, got {}",
                    byte_length
                ));
            }
        }
        _ => {
            return Err(general_err!(
                "invalid data type for fixed length byte array reader - {}",
                data_type
            ));
        }
    }

    Ok(Box::new(FixedLenByteArrayReader::new(
        pages,
        column_desc,
        data_type,
        byte_length,
        batch_size,
        padding_threshold,
    )))
}

struct FixedLenByteArrayReader {
    data_type: ArrowType,
    byte_length: usize,
    pages: Box<dyn PageIterator>,
    def_levels_buffer: Option<Vec<i16>>,
    rep_levels_buffer: Option<Vec<i16>>,
    record_reader: GenericRecordReader<FixedLenByteArrayBuffer, ValueDecoder>,
}

/// Converts the big-endian two's complement values of `binary`, each `W` bytes wide,
/// with `from_be`.
fn decimal_from_be<T: ArrowPrimitiveType, const W: usize, const N: usize>(
    binary: &FixedSizeBinaryArray,
    from_be: impl Fn([u8; N]) -> T::Native,
) -> PrimitiveArray<T> {
    let (values, _) = binary.value_data()[..binary.len() * W].as_chunks::<W>();
    let values: Vec<T::Native> = values
        .iter()
        .map(|b| from_be(sign_extend_be_fixed(b)))
        .collect();
    PrimitiveArray::new(values.into(), binary.nulls().cloned())
}

/// Converts the values of a [`FixedSizeBinaryArray`] to the decimal type `$t`, with a
/// loop specialized to the value width when it is at most `$size`, the size of `$native`.
macro_rules! decimal_array {
    ($binary:expr, $t:ty, $native:ty, $size:literal) => {{
        let binary = &$binary;
        seq_macro::seq!(W in 1..=$size {
            match binary.value_length() {
                #(W => decimal_from_be::<$t, W, $size>(binary, <$native>::from_be_bytes),)*
                _ => PrimitiveArray::<$t>::from_unary(binary, |b: &[u8]| {
                    <$native>::from_be_bytes(sign_extend_be(b))
                }),
            }
        })
    }};
}

impl FixedLenByteArrayReader {
    fn new(
        pages: Box<dyn PageIterator>,
        column_desc: ColumnDescPtr,
        data_type: ArrowType,
        byte_length: usize,
        batch_size: usize,
        padding_threshold: Option<i16>,
    ) -> Self {
        let mut record_reader = GenericRecordReader::new(column_desc, batch_size);
        if let Some(threshold) = padding_threshold {
            record_reader.set_padding_threshold(threshold);
        }
        Self {
            data_type,
            byte_length,
            pages,
            def_levels_buffer: None,
            rep_levels_buffer: None,
            record_reader,
        }
    }
}

impl ArrayReader for FixedLenByteArrayReader {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_data_type(&self) -> &ArrowType {
        &self.data_type
    }

    fn read_records(&mut self, batch_size: usize) -> Result<usize> {
        read_records(&mut self.record_reader, self.pages.as_mut(), batch_size)
    }

    fn consume_batch(&mut self) -> Result<ArrayRef> {
        let len = self.record_reader.values_written();

        let record_data = self.record_reader.consume_record_data();
        let expected_len = len.checked_mul(self.byte_length).ok_or_else(|| {
            general_err!(
                "fixed-len byte array buffer size overflow: {} elements of size {}",
                len,
                self.byte_length
            )
        })?;
        if record_data.buffer.len() != expected_len {
            return Err(general_err!(
                "fixed-len byte array buffer size mismatch: {} bytes for {} elements of size {}",
                record_data.buffer.len(),
                len,
                self.byte_length
            ));
        }
        let null_bit_buffer = self.record_reader.consume_compact_bitmap();

        let array_data = ArrayDataBuilder::new(ArrowType::FixedSizeBinary(self.byte_length as i32))
            .len(len)
            .add_buffer(Buffer::from_vec(record_data.buffer))
            .null_bit_buffer(null_bit_buffer);

        // SAFETY: the buffer is exactly `len * byte_length` bytes and the null bitmap has `len` bits
        let binary = FixedSizeBinaryArray::from(unsafe { array_data.build_unchecked() });

        // TODO: An improvement might be to do this conversion on read
        // Note the conversions below apply to all elements regardless of null slots as the
        // conversion lambdas are all infallible. This improves performance by avoiding a branch in
        // the inner loop (see docs for `PrimitiveArray::from_unary`).
        let array: ArrayRef = match &self.data_type {
            ArrowType::Decimal32(p, s) => {
                let array = decimal_array!(binary, Decimal32Type, i32, 4);
                Arc::new(array.with_precision_and_scale(*p, *s)?) as ArrayRef
            }
            ArrowType::Decimal64(p, s) => {
                let array = decimal_array!(binary, Decimal64Type, i64, 8);
                Arc::new(array.with_precision_and_scale(*p, *s)?) as ArrayRef
            }
            ArrowType::Decimal128(p, s) => {
                let array = decimal_array!(binary, Decimal128Type, i128, 16);
                Arc::new(array.with_precision_and_scale(*p, *s)?) as ArrayRef
            }
            ArrowType::Decimal256(p, s) => {
                let array = decimal_array!(binary, Decimal256Type, i256, 32);
                Arc::new(array.with_precision_and_scale(*p, *s)?) as ArrayRef
            }
            ArrowType::Interval(unit) => {
                // An interval is stored as 3x 32-bit unsigned integers storing months, days,
                // and milliseconds
                match unit {
                    IntervalUnit::YearMonth => {
                        let f = |b: &[u8]| i32::from_le_bytes(b[0..4].try_into().unwrap());
                        Arc::new(IntervalYearMonthArray::from_unary(&binary, f)) as ArrayRef
                    }
                    IntervalUnit::DayTime => {
                        let f = |b: &[u8]| {
                            IntervalDayTime::new(
                                i32::from_le_bytes(b[4..8].try_into().unwrap()),
                                i32::from_le_bytes(b[8..12].try_into().unwrap()),
                            )
                        };
                        Arc::new(IntervalDayTimeArray::from_unary(&binary, f)) as ArrayRef
                    }
                    IntervalUnit::MonthDayNano => {
                        return Err(nyi_err!("MonthDayNano intervals not supported"));
                    }
                }
            }
            ArrowType::Float16 => {
                let f = |b: &[u8]| f16::from_le_bytes(b[..2].try_into().unwrap());
                Arc::new(Float16Array::from_unary(&binary, f)) as ArrayRef
            }
            _ => Arc::new(binary) as ArrayRef,
        };

        self.def_levels_buffer = self.record_reader.consume_def_levels();
        self.rep_levels_buffer = self.record_reader.consume_rep_levels();
        self.record_reader.reset();

        Ok(array)
    }

    fn skip_records(&mut self, num_records: usize) -> Result<usize> {
        skip_records(&mut self.record_reader, self.pages.as_mut(), num_records)
    }

    fn get_def_levels(&self) -> Option<&[i16]> {
        self.def_levels_buffer.as_deref()
    }

    fn get_rep_levels(&self) -> Option<&[i16]> {
        self.rep_levels_buffer.as_deref()
    }

    fn max_def_level(&self) -> i16 {
        self.record_reader.max_def_level()
    }
}

#[derive(Default)]
pub(super) struct FixedLenByteArrayBuffer {
    buffer: Vec<u8>,
    /// The length of each element in bytes
    byte_length: Option<usize>,
    /// Preserved value-count hint used to allocate `buffer` once `byte_length`
    /// becomes known on the first decode.
    values_capacity: Option<usize>,
}

#[inline]
fn move_values<F>(
    buffer: &mut Vec<u8>,
    byte_length: usize,
    values_range: Range<usize>,
    valid_mask: &[u8],
    mut op: F,
) where
    F: FnMut(&mut Vec<u8>, usize, usize, usize),
{
    for (value_pos, level_pos) in values_range.rev().zip(iter_set_bits_rev(valid_mask)) {
        debug_assert!(level_pos >= value_pos);
        if level_pos <= value_pos {
            break;
        }

        let level_pos_bytes = level_pos * byte_length;
        let value_pos_bytes = value_pos * byte_length;

        op(buffer, level_pos_bytes, value_pos_bytes, byte_length)
    }
}

impl ValuesBuffer for FixedLenByteArrayBuffer {
    fn with_capacity(capacity: usize) -> Self {
        // `byte_length` is not known initially, so preserve the value-count
        // hint so the first decode can allocate the initial byte capacity.
        Self {
            buffer: Vec::new(),
            byte_length: None,
            values_capacity: Some(capacity),
        }
    }

    fn reserve_exact(&mut self, additional: usize) {
        match self.byte_length {
            Some(byte_length) => self
                .buffer
                .reserve_exact(additional.saturating_mul(byte_length)),
            None => {
                let capacity = self.values_capacity.get_or_insert(0);
                *capacity = (*capacity).max(additional);
            }
        }
    }

    fn pad_nulls(
        &mut self,
        read_offset: usize,
        values_read: usize,
        levels_read: usize,
        valid_mask: &[u8],
    ) -> Result<()> {
        let byte_length = self.byte_length.unwrap_or_default();

        if self.buffer.len() != (read_offset + values_read) * byte_length {
            return Err(general_err!(
                "found inconsistent buffer length while padding nulls: expected {} bytes, got {}",
                (read_offset + values_read) * byte_length,
                self.buffer.len()
            ));
        }
        self.buffer
            .resize((read_offset + levels_read) * byte_length, 0);

        let values_range = read_offset..read_offset + values_read;
        // Move the bytes from value_pos to level_pos. For values of `byte_length` <= 4,
        // the simple loop is preferred as the compiler can eliminate the loop via unrolling.
        // For `byte_length > 4`, we instead copy from non-overlapping slices. This allows
        // the loop to be vectorized, yielding much better performance.
        const VEC_CUTOFF: usize = 4;
        if byte_length > VEC_CUTOFF {
            let op = |buffer: &mut Vec<u8>, level_pos_bytes, value_pos_bytes, byte_length| {
                let split = buffer.split_at_mut(level_pos_bytes);
                let dst = &mut split.1[..byte_length];
                let src = &split.0[value_pos_bytes..value_pos_bytes + byte_length];
                dst.copy_from_slice(src);
            };
            move_values(&mut self.buffer, byte_length, values_range, valid_mask, op);
        } else {
            let op = |buffer: &mut Vec<u8>, level_pos_bytes, value_pos_bytes, byte_length| {
                for i in 0..byte_length {
                    buffer[level_pos_bytes + i] = buffer[value_pos_bytes + i]
                }
            };
            move_values(&mut self.buffer, byte_length, values_range, valid_mask, op);
        }
        Ok(())
    }
}

pub(super) struct ValueDecoder {
    byte_length: usize,
    dict_page: Option<Bytes>,
    decoder: Option<Decoder>,
}

impl ValueDecoder {
    pub(super) fn read_offsets<I: OffsetSizeTrait>(
        &mut self,
        out: &mut OffsetBuffer<I>,
        num_values: usize,
    ) -> Result<usize> {
        let start = out.values.len();
        let read = self.read_values(&mut out.values, num_values)?;
        out.offsets.reserve(read);
        for value in 1..=read {
            out.offsets.push(
                I::from_usize(start + value * self.byte_length)
                    .ok_or_else(|| general_err!("index overflow decoding fixed byte array"))?,
            );
        }
        Ok(read)
    }

    fn read_values(&mut self, out: &mut Vec<u8>, num_values: usize) -> Result<usize> {
        if self.byte_length == 0 {
            return Ok(num_values);
        }

        match self.decoder.as_mut().unwrap() {
            Decoder::Plain { offset, buf } => {
                let to_read =
                    (num_values * self.byte_length).min(buf.len() - *offset) / self.byte_length;
                let end_offset = *offset + to_read * self.byte_length;
                out.extend_from_slice(&buf.as_ref()[*offset..end_offset]);
                *offset = end_offset;
                Ok(to_read)
            }
            Decoder::Dict { decoder } => {
                let dict = self.dict_page.as_ref().unwrap();
                if dict.is_empty() {
                    return Ok(0);
                }

                let dict_len = dict.len() / self.byte_length;
                decoder.read(num_values, |keys| {
                    out.reserve(keys.len() * self.byte_length);
                    for key in keys {
                        let index = *key as usize;
                        if index >= dict_len {
                            return Err(general_err!(
                                "dictionary index out of bounds: the len is {} but the index is {}",
                                dict_len,
                                key
                            ));
                        }
                        let offset = index * self.byte_length;
                        out.extend_from_slice(&dict.as_ref()[offset..offset + self.byte_length]);
                    }
                    Ok(())
                })
            }
            Decoder::Delta { decoder } => {
                let to_read = num_values.min(decoder.remaining());
                out.reserve(to_read * self.byte_length);

                decoder.read(to_read, |slice| {
                    if slice.len() != self.byte_length {
                        return Err(general_err!(
                            "encountered array with incorrect length, got {} expected {}",
                            slice.len(),
                            self.byte_length
                        ));
                    }
                    out.extend_from_slice(slice);
                    Ok(())
                })
            }
            Decoder::ByteStreamSplit { buf, offset } => {
                let total_values = buf.len() / self.byte_length;
                let to_read = num_values.min(total_values - *offset);
                read_byte_stream_split(out, buf, *offset, to_read, self.byte_length);
                *offset += to_read;
                Ok(to_read)
            }
        }
    }
}

impl ColumnValueDecoder for ValueDecoder {
    type Buffer = FixedLenByteArrayBuffer;

    fn new(col: &ColumnDescPtr) -> Self {
        Self {
            byte_length: col.type_length() as usize,
            dict_page: None,
            decoder: None,
        }
    }

    fn set_dict(
        &mut self,
        buf: Bytes,
        num_values: u32,
        encoding: Encoding,
        _is_sorted: bool,
    ) -> Result<()> {
        if !matches!(
            encoding,
            Encoding::PLAIN | Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        ) {
            return Err(nyi_err!(
                "Invalid/Unsupported encoding type for dictionary: {}",
                encoding
            ));
        }
        let buf = normalize_fixed_len_byte_array_payload(
            buf,
            num_values as usize,
            self.byte_length,
            "dictionary page",
        )?;

        self.dict_page = Some(buf);
        Ok(())
    }

    fn set_data(
        &mut self,
        encoding: Encoding,
        data: Bytes,
        num_levels: usize,
        num_values: Option<usize>,
    ) -> Result<()> {
        self.decoder = Some(match encoding {
            Encoding::PLAIN => Decoder::Plain {
                buf: data,
                offset: 0,
            },
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => Decoder::Dict {
                decoder: DictIndexDecoder::new(data, num_levels, num_values)?,
            },
            Encoding::DELTA_BYTE_ARRAY => Decoder::Delta {
                decoder: DeltaByteArrayDecoder::new(data, num_values.unwrap_or(num_levels))?,
            },
            Encoding::BYTE_STREAM_SPLIT => Decoder::ByteStreamSplit {
                buf: data,
                offset: 0,
            },
            _ => {
                return Err(general_err!(
                    "unsupported encoding for fixed length byte array: {}",
                    encoding
                ));
            }
        });
        Ok(())
    }

    fn read(&mut self, out: &mut Self::Buffer, num_values: usize) -> Result<usize> {
        match out.byte_length {
            Some(x) => assert_eq!(x, self.byte_length),
            None => {
                out.byte_length = Some(self.byte_length);
                if out.buffer.is_empty()
                    && let Some(values_capacity) = out.values_capacity.take()
                {
                    // now that the byte length per output element is known,
                    // allocate the actual needed space.
                    let byte_capacity = values_capacity.saturating_mul(self.byte_length);
                    out.buffer = Vec::with_capacity(byte_capacity);
                }
            }
        }

        self.read_values(&mut out.buffer, num_values)
    }

    fn skip_values(&mut self, num_values: usize) -> Result<usize> {
        if self.byte_length == 0 {
            return Ok(num_values);
        }

        match self.decoder.as_mut().unwrap() {
            Decoder::Plain { offset, buf } => {
                let to_read = num_values.min((buf.len() - *offset) / self.byte_length);
                *offset += to_read * self.byte_length;
                Ok(to_read)
            }
            Decoder::Dict { decoder } => decoder.skip(num_values),
            Decoder::Delta { decoder } => decoder.skip(num_values),
            Decoder::ByteStreamSplit { offset, buf } => {
                let total_values = buf.len() / self.byte_length;
                let to_read = num_values.min(total_values - *offset);
                *offset += to_read;
                Ok(to_read)
            }
        }
    }
}

// `src` is an array laid out like a NxM matrix where N == `data_width` and
// M == total_values_in_src. Each "row" of the matrix is a stream of bytes, with stream `i`
// containing the `ith` byte for each value. Each "column" is a single value.
// This will reassemble `num_values` values by reading columns of the matrix starting at
// `offset`. Values will be appended to `dst`.
fn read_byte_stream_split(
    dst: &mut Vec<u8>,
    src: &Bytes,
    offset: usize,
    num_values: usize,
    data_width: usize,
) {
    let stride = src.len() / data_width;
    let idx = dst.len();
    dst.resize(idx + num_values * data_width, 0u8);
    let dst_slc = &mut dst[idx..idx + num_values * data_width];
    for j in 0..data_width {
        let src_slc = &src[offset + j * stride..offset + j * stride + num_values];
        for i in 0..num_values {
            dst_slc[i * data_width + j] = src_slc[i];
        }
    }
}

enum Decoder {
    Plain { buf: Bytes, offset: usize },
    Dict { decoder: DictIndexDecoder },
    Delta { decoder: DeltaByteArrayDecoder },
    ByteStreamSplit { buf: Bytes, offset: usize },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow::ArrowWriter;
    use crate::arrow::array_reader::test_util::{declared_count_error, delta_pages_declaring};
    use crate::arrow::arrow_reader::{
        ArrowReaderOptions, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder,
    };
    use crate::basic::Type as PhysicalType;
    use crate::data_type::{FixedLenByteArray, FixedLenByteArrayType};
    use crate::file::properties::{WriterProperties, WriterVersion};
    use crate::file::writer::SerializedFileWriter;
    use crate::schema::types::Type as SchemaType;
    use crate::schema::types::{ColumnDescriptor, ColumnPath};
    use arrow::datatypes::{Field, Schema};
    use arrow::error::Result as ArrowResult;
    use arrow_array::FixedSizeBinaryArray;
    use arrow_array::{Array, ListArray};
    use arrow_array::{Decimal256Array, RecordBatch};
    use bytes::Bytes;
    use std::sync::Arc;

    #[test]
    fn test_pending_reservation_tracks_max_capacity() {
        let mut buffer = FixedLenByteArrayBuffer::with_capacity(0);

        buffer.reserve_exact(8);
        buffer.reserve_exact(4);
        assert_eq!(buffer.values_capacity, Some(8));

        buffer.reserve_exact(12);
        assert_eq!(buffer.values_capacity, Some(12));
    }

    #[test]
    fn test_dictionary_index_out_of_bounds() {
        let t = crate::schema::types::Type::primitive_type_builder(
            "col",
            crate::basic::Type::FIXED_LEN_BYTE_ARRAY,
        )
        .with_length(4)
        .build()
        .unwrap();
        let column_desc = Arc::new(ColumnDescriptor::new(
            Arc::new(t),
            0,
            0,
            ColumnPath::new(vec![]),
        ));
        let mut decoder = ValueDecoder::new(&column_desc);
        decoder
            .set_dict(
                Bytes::from_static(b"aaaabbbb"),
                2,
                Encoding::PLAIN_DICTIONARY,
                false,
            )
            .unwrap();

        // Bit width 8, then an RLE run of one value with dictionary index 2
        let page = Bytes::from_static(&[8, 0b10, 2]);
        decoder
            .set_data(Encoding::RLE_DICTIONARY, page, 1, Some(1))
            .unwrap();

        let mut output = FixedLenByteArrayBuffer::with_capacity(4);
        let err = decoder.read(&mut output, 1).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Parquet error: dictionary index out of bounds: the len is 2 but the index is 2"
        );
    }

    #[test]
    fn test_delta_byte_array_counts() {
        let t = SchemaType::primitive_type_builder("col", PhysicalType::FIXED_LEN_BYTE_ARRAY)
            .with_length(2)
            .build()
            .unwrap();
        let column_desc: ColumnDescPtr = Arc::new(ColumnDescriptor::new(
            Arc::new(t),
            1,
            0,
            ColumnPath::new(vec![]),
        ));

        // Length streams declaring more values than the page holds
        for count in [1 << 31, 1 << 60, 5] {
            for (encoding, page) in delta_pages_declaring(count, 4) {
                if encoding != Encoding::DELTA_BYTE_ARRAY {
                    continue;
                }
                let mut decoder = ValueDecoder::new(&column_desc);
                let err = decoder.set_data(encoding, page, 4, Some(4)).unwrap_err();
                assert!(
                    err.to_string().contains(&declared_count_error(count, 4)),
                    "{err}"
                );
            }
        }

        // A length stream declaring more values than its bytes could encode
        for (encoding, page) in delta_pages_declaring(1000, 1000) {
            if encoding != Encoding::DELTA_BYTE_ARRAY {
                continue;
            }
            let mut decoder = ValueDecoder::new(&column_desc);
            let err = decoder.set_data(encoding, page, 1000, None).unwrap_err();
            assert!(err.to_string().contains("need at least"), "{err}");
        }
    }

    #[test]
    fn test_delta_byte_array_round_trip() {
        let values = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            (0..1000_u16).map(|i| (i % 7 != 0).then(|| (i / 3).to_be_bytes())),
            2,
        )
        .unwrap();
        let written = RecordBatch::try_from_iter([("col", Arc::new(values) as ArrayRef)]).unwrap();

        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            let props = WriterProperties::builder()
                .set_writer_version(version)
                .set_dictionary_enabled(false)
                .set_encoding(Encoding::DELTA_BYTE_ARRAY)
                .set_data_page_row_count_limit(100)
                .set_write_batch_size(10)
                .build();
            let mut buffer = Vec::with_capacity(1024);
            let mut writer =
                ArrowWriter::try_new(&mut buffer, written.schema(), Some(props)).unwrap();
            writer.write(&written).unwrap();
            writer.close().unwrap();

            let read = ParquetRecordBatchReader::try_new(Bytes::from(buffer), 1000)
                .unwrap()
                .collect::<ArrowResult<Vec<_>>>()
                .unwrap();
            assert_eq!(read, vec![written.clone()]);
        }
    }

    #[test]
    fn test_decimal_list() {
        let decimals = Decimal256Array::from_iter_values(
            [1, 2, 3, 4, 5, 6, 7, 8].into_iter().map(i256::from_i128),
        );

        // [[], [1], [2, 3], null, [4], null, [6, 7, 8]]
        let data = ArrayDataBuilder::new(ArrowType::List(Arc::new(Field::new_list_field(
            decimals.data_type().clone(),
            false,
        ))))
        .len(7)
        .add_buffer(Buffer::from_iter([0_i32, 0, 1, 3, 3, 4, 5, 8]))
        .null_bit_buffer(Some(Buffer::from(&[0b01010111])))
        .child_data(vec![decimals.into_data()])
        .build()
        .unwrap();

        let written =
            RecordBatch::try_from_iter([("list", Arc::new(ListArray::from(data)) as ArrayRef)])
                .unwrap();

        let mut buffer = Vec::with_capacity(1024);
        let mut writer = ArrowWriter::try_new(&mut buffer, written.schema(), None).unwrap();
        writer.write(&written).unwrap();
        writer.close().unwrap();

        let read = ParquetRecordBatchReader::try_new(Bytes::from(buffer), 3)
            .unwrap()
            .collect::<ArrowResult<Vec<_>>>()
            .unwrap();

        assert_eq!(&written.slice(0, 3), &read[0]);
        assert_eq!(&written.slice(3, 3), &read[1]);
        assert_eq!(&written.slice(6, 1), &read[2]);
    }

    /// Writes `values` as an optional `FIXED_LEN_BYTE_ARRAY` column of `DECIMAL(precision, scale)`
    /// with the minimal width for `precision`.
    fn write_decimal_column(precision: u8, scale: i8, values: &[Option<i256>]) -> Bytes {
        let width = crate::arrow::schema::decimal_length_from_precision(precision);
        let schema = crate::schema::parser::parse_message_type(&format!(
            "message test {{\
             OPTIONAL FIXED_LEN_BYTE_ARRAY ({width}) d (DECIMAL({precision}, {scale})); }}"
        ))
        .unwrap();
        let mut buffer = Vec::new();
        let mut writer =
            SerializedFileWriter::new(&mut buffer, Arc::new(schema), Default::default()).unwrap();
        let mut row_group = writer.next_row_group().unwrap();
        let mut column = row_group.next_column().unwrap().unwrap();
        let def_levels: Vec<i16> = values.iter().map(|v| v.is_some() as i16).collect();
        let data: Vec<FixedLenByteArray> = values
            .iter()
            .flatten()
            .map(|v| FixedLenByteArray::from(v.to_be_bytes()[32 - width..].to_vec()))
            .collect();
        column
            .typed::<FixedLenByteArrayType>()
            .write_batch(&data, Some(&def_levels), None)
            .unwrap();
        column.close().unwrap();
        row_group.close().unwrap();
        writer.close().unwrap();
        Bytes::from(buffer)
    }

    #[test]
    fn test_read_decimal_of_every_width() {
        let ten = i256::from_i128(10);
        for precision in 1..=76u8 {
            let scale = precision.div_ceil(2) as i8;
            let max = (0..precision)
                .fold(i256::ONE, |acc, _| acc.wrapping_mul(ten))
                .wrapping_sub(i256::ONE);
            let values = [
                Some(i256::ZERO),
                Some(i256::ONE),
                Some(i256::MINUS_ONE),
                None,
                Some(max),
                Some(max.wrapping_neg()),
                None,
                Some(i256::from_i128(-7)),
            ];
            let data_types = [
                (9, ArrowType::Decimal32(precision, scale)),
                (18, ArrowType::Decimal64(precision, scale)),
                (38, ArrowType::Decimal128(precision, scale)),
                (76, ArrowType::Decimal256(precision, scale)),
            ];
            let file = write_decimal_column(precision, scale, &values);
            for (_, data_type) in data_types
                .iter()
                .filter(|(max_precision, _)| precision <= *max_precision)
            {
                let schema = Arc::new(Schema::new(vec![Field::new("d", data_type.clone(), true)]));
                let options = ArrowReaderOptions::new().with_schema(schema);
                let batches =
                    ParquetRecordBatchReaderBuilder::try_new_with_options(file.clone(), options)
                        .unwrap()
                        .with_batch_size(4)
                        .build()
                        .unwrap()
                        .collect::<ArrowResult<Vec<_>>>()
                        .unwrap();
                let columns: Vec<&dyn Array> =
                    batches.iter().map(|b| b.column(0).as_ref()).collect();
                let read = arrow::compute::concat(&columns).unwrap();
                assert_eq!(read.data_type(), data_type);
                let read =
                    arrow::compute::cast(&read, &ArrowType::Decimal256(precision, scale)).unwrap();
                let expected = Decimal256Array::from_iter(values)
                    .with_precision_and_scale(precision, scale)
                    .unwrap();
                assert_eq!(
                    read.as_ref(),
                    &expected as &dyn Array,
                    "precision {precision}, {data_type}"
                );
            }
        }
    }
}
