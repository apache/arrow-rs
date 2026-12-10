// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! PFOR delta pages of INT32 decoded in both layouts: sequential, and FastLanes delta, which stores
//! each delta vector in FL_ORDER so that it decodes as 32 independent running sums.
//!
//! Each column holds 2^20 values whose steps are uniform below `2^w`, for `w` in 3, 7, 11, 16 and
//! 24, drawn from a 32-bit xorshift generator. The column is written through the Arrow writer with
//! PFOR in each layout, and its data pages are taken out of the file. Setup checks that every
//! vector is differenced and that the FastLanes pages declare packing mode 1. The timed loop
//! decodes the pages through one reused PFOR decoder. On aarch64, and on x86_64 built with
//! `-C target-feature=+avx2`, FastLanes delta decodes with the explicit SIMD forms.
//!
//! Run with `cargo bench -p parquet --features experimental --bench pfor_fastlanes_delta`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use parquet::arrow::ArrowWriter;
use parquet::basic::Encoding;
use parquet::column::page::Page;
use parquet::data_type::Int32Type;
use parquet::decoding::{Decoder, get_decoder};
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::schema::types::ColumnDescPtr;

/// Values per column.
const NUM_VALUES: usize = 1 << 20;

/// A running sum, wrapping at 32 bits, of steps uniform below `2^bit_width`. The steps come from
/// a deterministic 32-bit xorshift, so that every run times the same values.
fn ascending(bit_width: u32) -> Vec<i32> {
    let mut state = 2_463_534_242u32;
    let mut value = 0u32;
    (0..NUM_VALUES)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            value = value.wrapping_add(state & ((1 << bit_width) - 1));
            value as i32
        })
        .collect()
}

/// `values` written as one PFOR column of a Parquet file, with FastLanes delta or without.
fn write_file(values: &[i32], fastlanes_delta: bool) -> Bytes {
    let array: ArrayRef = Arc::new(Int32Array::from(values.to_vec()));
    let batch = RecordBatch::try_from_iter([("v", array)]).unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_encoding(Encoding::PFOR)
        .set_pfor_fastlanes_delta_enabled(fastlanes_delta)
        .build();
    let mut file = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    Bytes::from(file)
}

/// The column's descriptor and its data pages, each with its value count.
fn data_pages(file: Bytes) -> (ColumnDescPtr, Vec<(Bytes, usize)>) {
    let reader = SerializedFileReader::new(file).unwrap();
    let descr = reader.metadata().file_metadata().schema_descr().column(0);
    let mut pages = Vec::new();
    for row_group in 0..reader.num_row_groups() {
        let mut page_reader = reader
            .get_row_group(row_group)
            .unwrap()
            .get_column_page_reader(0)
            .unwrap();
        while let Some(page) = page_reader.get_next_page().unwrap() {
            if let Page::DataPage {
                buf, num_values, ..
            } = page
            {
                pages.push((buf, num_values as usize));
            }
        }
    }
    (descr, pages)
}

/// Whether every vector of a PFOR page of INT32 values is differenced, which bit 7 of its width
/// byte records. The page starts with a 7-byte header and the vector offsets, and each vector
/// starts with its 4-byte frame of reference and then the width byte.
fn every_vector_is_delta(page: &[u8]) -> bool {
    const HEADER_SIZE: usize = 7;
    let num_elements = i32::from_le_bytes(page[3..7].try_into().unwrap()) as usize;
    let num_vectors = num_elements.div_ceil(1 << page[1]);
    (0..num_vectors).all(|v| {
        let at = HEADER_SIZE + 4 * v;
        let offset = u32::from_le_bytes(page[at..at + 4].try_into().unwrap()) as usize;
        page[HEADER_SIZE + offset + 4] & 0x80 != 0
    })
}

/// Decode `pages` back to back into `out` with `decoder`.
fn decode_pages(decoder: &mut dyn Decoder<Int32Type>, pages: &[(Bytes, usize)], out: &mut [i32]) {
    let mut at = 0;
    for (buf, num_values) in pages {
        decoder.set_data(buf.clone(), *num_values).unwrap();
        at += decoder.get(&mut out[at..at + num_values]).unwrap();
    }
    assert_eq!(at, out.len());
}

fn bench_decode(c: &mut Criterion) {
    let mut group = c.benchmark_group("pfor_fastlanes_delta/decode");
    group.throughput(Throughput::Bytes((4 * NUM_VALUES) as u64));
    for bit_width in [3, 7, 11, 16, 24] {
        let values = ascending(bit_width);
        for (layout, fastlanes_delta) in [("sequential", false), ("fastlanes", true)] {
            let (descr, pages) = data_pages(write_file(&values, fastlanes_delta));
            // The first header byte is the packing mode: 1 for FastLanes, 0 for sequential.
            let mode = u8::from(fastlanes_delta);
            assert!(pages.iter().all(|(page, _)| page[0] == mode));
            assert!(pages.iter().all(|(page, _)| every_vector_is_delta(page)));
            let mut decoder = get_decoder::<Int32Type>(descr, Encoding::PFOR).unwrap();
            let mut out = vec![0i32; values.len()];
            decode_pages(decoder.as_mut(), &pages, &mut out);
            assert_eq!(out, values, "{layout} width={bit_width}");
            let id = BenchmarkId::new(layout, format!("width={bit_width}"));
            group.bench_function(id, |b| {
                b.iter(|| decode_pages(decoder.as_mut(), &pages, &mut out))
            });
        }
    }
    group.finish();
}

criterion_group!(benches, bench_decode);
criterion_main!(benches);
