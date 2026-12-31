// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

#![cfg(any(feature = "lz4", feature = "zstd"))]

use arrow_array::types::Int8Type;
use arrow_array::{ArrayRef, DictionaryArray, Int8Array, RecordBatch, StringArray};
use arrow_buffer::Buffer;
use arrow_ipc::CompressionType;
use arrow_ipc::reader::{FileReaderBuilder, StreamDecoder, StreamReader};
use arrow_ipc::writer::{FileWriter, IpcWriteOptions, StreamWriter};
use arrow_schema::ArrowError;
use std::io::Cursor;
use std::sync::Arc;

const LEN: usize = 8 * 1024;

type Read = fn(&RecordBatch, CompressionType, usize) -> Result<RecordBatch, ArrowError>;

fn codecs() -> Vec<CompressionType> {
    vec![
        #[cfg(feature = "lz4")]
        CompressionType::LZ4_FRAME,
        #[cfg(feature = "zstd")]
        CompressionType::ZSTD,
    ]
}

fn options(codec: CompressionType) -> IpcWriteOptions {
    IpcWriteOptions::default()
        .try_with_compression(Some(codec))
        .unwrap()
}

/// Two data buffers of `LEN` zeros in one message
fn zeros() -> RecordBatch {
    let column = || Arc::new(Int8Array::from(vec![0; LEN])) as ArrayRef;
    RecordBatch::try_from_iter([("a", column()), ("b", column())]).unwrap()
}

/// A dictionary message with one compressed buffer of `LEN` bytes. Its 8-byte offsets buffer and
/// the batch's key buffer are too small to compress, so they are stored uncompressed.
fn dictionary() -> RecordBatch {
    let values = Arc::new(StringArray::from(vec!["a".repeat(LEN)]));
    let keys = Int8Array::from(vec![0]);
    let dictionary = DictionaryArray::<Int8Type>::try_new(keys, values).unwrap();
    RecordBatch::try_from_iter([("d", Arc::new(dictionary) as ArrayRef)]).unwrap()
}

fn stream(batch: &RecordBatch, codec: CompressionType) -> Vec<u8> {
    let mut writer =
        StreamWriter::try_new_with_options(vec![], &batch.schema(), options(codec)).unwrap();
    writer.write(batch).unwrap();
    writer.into_inner().unwrap()
}

fn read_file(
    batch: &RecordBatch,
    codec: CompressionType,
    limit: usize,
) -> Result<RecordBatch, ArrowError> {
    let mut writer =
        FileWriter::try_new_with_options(vec![], &batch.schema(), options(codec)).unwrap();
    writer.write(batch).unwrap();
    let bytes = writer.into_inner().unwrap();
    FileReaderBuilder::new()
        .with_max_decompressed_bytes(Some(limit))
        .build(Cursor::new(bytes))?
        .next()
        .unwrap()
}

fn decode_stream(bytes: &[u8], limit: usize) -> Result<RecordBatch, ArrowError> {
    let mut decoder = StreamDecoder::new().with_max_decompressed_bytes(Some(limit));
    Ok(decoder.decode(&mut Buffer::from(bytes))?.unwrap())
}

fn read_stream_decoder(
    batch: &RecordBatch,
    codec: CompressionType,
    limit: usize,
) -> Result<RecordBatch, ArrowError> {
    decode_stream(&stream(batch, codec), limit)
}

fn read_stream_reader(
    batch: &RecordBatch,
    codec: CompressionType,
    limit: usize,
) -> Result<RecordBatch, ArrowError> {
    let bytes = stream(batch, codec);
    StreamReader::try_new(bytes.as_slice(), None)?
        .with_max_decompressed_bytes(Some(limit))
        .next()
        .unwrap()
}

fn assert_limit_error(result: Result<RecordBatch, ArrowError>) {
    let err = result.unwrap_err();
    assert!(
        err.to_string().contains("maximum decompressed size"),
        "{err}"
    );
}

#[test]
fn test_every_reader_limits_decompressed_bytes_of_a_message() {
    let readers: [Read; 3] = [read_file, read_stream_decoder, read_stream_reader];
    for (batch, decompressed) in [(zeros(), 2 * LEN), (dictionary(), LEN)] {
        for codec in codecs() {
            for read in readers {
                assert_limit_error(read(&batch, codec, decompressed - 1));
                assert_eq!(read(&batch, codec, decompressed).unwrap(), batch);
            }
        }
    }
}

#[test]
fn test_limit_refuses_an_advertised_length_beyond_it() {
    let batch = zeros();
    let honest = (LEN as i64).to_le_bytes();
    for codec in codecs() {
        let mut bytes = stream(&batch, codec);
        let prefix = bytes.windows(8).rposition(|w| w == honest).unwrap();
        bytes[prefix..prefix + 8].copy_from_slice(&(1_i64 << 40).to_le_bytes());
        assert_limit_error(decode_stream(&bytes, 2 * LEN));
    }
}
