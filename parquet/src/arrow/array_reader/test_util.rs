// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use bytes::Bytes;
use std::sync::Arc;

use crate::arrow::array_reader::ArrayReader;
use crate::basic::{ConvertedType, Encoding, Type as PhysicalType};
use crate::column::page::{PageIterator, PageReader};
use crate::data_type::{ByteArray, ByteArrayType, Int32Type};
use crate::encodings::encoding::{DictEncoder, Encoder, get_encoder};
use crate::errors::Result;
use crate::schema::types::{ColumnDescPtr, ColumnDescriptor, ColumnPath, Type};
use crate::util::bit_util::BitWriter;

/// Returns a descriptor for a UTF-8 column
pub fn utf8_column() -> ColumnDescPtr {
    let t = Type::primitive_type_builder("col", PhysicalType::BYTE_ARRAY)
        .with_converted_type(ConvertedType::UTF8)
        .build()
        .unwrap();

    Arc::new(ColumnDescriptor::new(
        Arc::new(t),
        1,
        0,
        ColumnPath::new(vec![]),
    ))
}

/// Encode `data` with the provided `encoding`
pub fn encode_byte_array(encoding: Encoding, data: &[ByteArray]) -> Bytes {
    let desc = utf8_column();
    let mut encoder = get_encoder::<ByteArrayType>(encoding, &desc).unwrap();

    encoder.put(data).unwrap();
    encoder.flush_buffer().unwrap()
}

/// Returns `DELTA_LENGTH_BYTE_ARRAY` and `DELTA_BYTE_ARRAY` data holding `num_values`
/// empty values, except that one length stream's header declares `count` values
///
/// The `DELTA_BYTE_ARRAY` data is returned twice, once with the prefix length stream
/// declaring `count` and once with the suffix length stream declaring it
pub fn delta_pages_declaring(count: u64, num_values: usize) -> Vec<(Encoding, Bytes)> {
    let declaring = delta_binary_packed_header(count);

    let mut lengths =
        get_encoder::<Int32Type>(Encoding::DELTA_BINARY_PACKED, &int32_column()).unwrap();
    lengths.put(&vec![0; num_values]).unwrap();
    let lengths = lengths.flush_buffer().unwrap();

    vec![
        (Encoding::DELTA_LENGTH_BYTE_ARRAY, declaring.clone()),
        (Encoding::DELTA_BYTE_ARRAY, declaring.clone()),
        (
            Encoding::DELTA_BYTE_ARRAY,
            [lengths, declaring].concat().into(),
        ),
    ]
}

/// Returns the error a `DELTA_BINARY_PACKED` header declaring `count` values gets on a
/// page holding at most `max_values` values; a count that does not fit a `usize`
/// (2^60 on 32-bit targets) is refused while parsing the header
pub fn declared_count_error(count: u64, max_values: usize) -> String {
    match usize::try_from(count) {
        Ok(_) => format!("but the page has at most {max_values}"),
        Err(_) => "invalid 'values_left'".to_string(),
    }
}

/// Returns a `DELTA_BINARY_PACKED` header declaring `count` values, with no blocks
fn delta_binary_packed_header(count: u64) -> Bytes {
    let mut writer = BitWriter::new(32);
    writer.put_vlq_int(128); // block size
    writer.put_vlq_int(4); // mini blocks per block
    writer.put_vlq_int(count);
    writer.put_zigzag_vlq_int(0); // first value
    writer.consume().into()
}

fn int32_column() -> ColumnDescPtr {
    let t = Type::primitive_type_builder("col", PhysicalType::INT32)
        .build()
        .unwrap();
    Arc::new(ColumnDescriptor::new(
        Arc::new(t),
        0,
        0,
        ColumnPath::new(vec![]),
    ))
}

/// Returns the encoded dictionary and value data
pub fn encode_dictionary(data: &[ByteArray]) -> (Bytes, Bytes) {
    let mut dict_encoder = DictEncoder::<ByteArrayType>::new(utf8_column());

    dict_encoder.put(data).unwrap();
    let encoded_rle = dict_encoder.flush_buffer().unwrap();
    let encoded_dictionary = dict_encoder.write_dict().unwrap();

    (encoded_dictionary, encoded_rle)
}

/// Encodes `data` in all the possible encodings
///
/// Returns an array of data with its associated encoding, along with an encoded dictionary
pub fn byte_array_all_encodings(
    data: Vec<impl Into<ByteArray>>,
) -> (Vec<(Encoding, Bytes)>, Bytes) {
    let data: Vec<_> = data.into_iter().map(Into::into).collect();
    let (encoded_dictionary, encoded_rle) = encode_dictionary(&data);

    // A column chunk with all the encodings!
    let pages = vec![
        (Encoding::PLAIN, encode_byte_array(Encoding::PLAIN, &data)),
        (
            Encoding::DELTA_BYTE_ARRAY,
            encode_byte_array(Encoding::DELTA_BYTE_ARRAY, &data),
        ),
        (
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
            encode_byte_array(Encoding::DELTA_LENGTH_BYTE_ARRAY, &data),
        ),
        (Encoding::PLAIN_DICTIONARY, encoded_rle.clone()),
        (Encoding::RLE_DICTIONARY, encoded_rle),
    ];

    (pages, encoded_dictionary)
}

/// Build a real `PrimitiveArrayReader<Int32Type>` from raw non-null values
/// and definition/repetition levels. This exercises the full production
/// `RecordReader` code path, including selective padding when
/// `padding_threshold` is set.
///
/// `values` must contain only the non-null values (entries where
/// `def_levels[i] == max_def_level`), in order, as Parquet encodes them.
///
/// `padding_threshold` controls null filtering: `None` for full padding
/// (top-level columns), `Some(threshold)` for selective padding (list
/// children — typically the parent list's def_level).
pub fn make_int32_page_reader(
    values: &[i32],
    def_levels: &[i16],
    rep_levels: &[i16],
    max_def_level: i16,
    max_rep_level: i16,
    padding_threshold: Option<i16>,
) -> Box<dyn ArrayReader> {
    use crate::arrow::array_reader::PrimitiveArrayReader;
    use crate::arrow::arrow_reader::DEFAULT_BATCH_SIZE;
    use crate::util::InMemoryPageIterator;
    use crate::util::test_common::page_util::{DataPageBuilder, DataPageBuilderImpl};

    let leaf_type = Type::primitive_type_builder("leaf", PhysicalType::INT32)
        .build()
        .unwrap();

    let desc = Arc::new(ColumnDescriptor::new(
        Arc::new(leaf_type),
        max_def_level,
        max_rep_level,
        ColumnPath::new(vec![]),
    ));

    let mut pb = DataPageBuilderImpl::new(desc.clone(), def_levels.len() as u32, true);
    if max_rep_level > 0 {
        pb.add_rep_levels(max_rep_level, rep_levels);
    }
    if max_def_level > 0 {
        pb.add_def_levels(max_def_level, def_levels);
    }
    pb.add_values::<Int32Type>(Encoding::PLAIN, values);

    let pages = vec![vec![pb.consume()]];
    let page_iter = InMemoryPageIterator::new(pages);
    Box::new(
        PrimitiveArrayReader::<Int32Type>::new(
            Box::new(page_iter),
            desc,
            None,
            DEFAULT_BATCH_SIZE,
            padding_threshold,
        )
        .unwrap(),
    )
}

/// Iterator for testing reading empty columns
#[derive(Default)]
pub struct EmptyPageIterator {}

impl Iterator for EmptyPageIterator {
    type Item = Result<Box<dyn PageReader>>;

    fn next(&mut self) -> Option<Self::Item> {
        None
    }
}

impl PageIterator for EmptyPageIterator {}
