// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! PFOR delta pages of INT32 decoded in both layouts: sequential, and FastLanes delta, which stores
//! each delta vector in FL_ORDER so that it decodes as 32 independent running sums.
//!
//! Each column holds 2^20 values whose steps are uniform below `2^w`, for `w` in 3, 7, 11, 16 and
//! 24, drawn from a `std::mt19937` seeded with 42, so that benchmarks in other languages can
//! decode the same pages. The column is written through the Arrow writer with PFOR in each layout,
//! and its data pages are taken out of the file. Setup checks that every vector is differenced and
//! that the FastLanes pages declare packing mode 1. The timed loop decodes the pages through one
//! reused PFOR decoder. On aarch64, and on x86_64 built with `-C target-feature=+avx2`, FastLanes
//! delta decodes with the explicit SIMD forms.
//!
//! The `compare` group decodes one page of 2^20 values from five encodings of the same column:
//!
//! - `plain_lz4` and `plain_zstd`: PLAIN, compressed as one block with LZ4_RAW or ZSTD level 1,
//!   decompressed into a reused buffer and then PLAIN-decoded
//! - `dbp`: DELTA_BINARY_PACKED with the encoder's default blocks
//! - `pfor_fastlanes`: PFOR with FastLanes delta
//! - `pfor_frame`: PFOR with differencing disabled, so that every vector is a frame of reference,
//!   bit-packed residuals and exceptions
//!
//! The columns are the same ones. Each iteration decodes from the encoded buffer in memory into a
//! reused output, through a decoder built before timing. The PFOR layouts are column properties,
//! so the two PFOR pages are written through the Arrow writer as a single page each and taken out
//! of the file before timing.
//!
//! Run with `cargo bench -p parquet --features experimental --bench pfor_fastlanes_delta`.

use std::{hint::black_box, sync::Arc};

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::column::page::Page;
use parquet::compression::{Codec, CodecOptionsBuilder, create_codec};
use parquet::data_type::Int32Type;
use parquet::decoding::{Decoder, get_decoder};
use parquet::encoding::get_encoder;
use parquet::file::properties::{
    PforDeltaMode, PforEncoderOptions, WriterProperties, WriterPropertiesBuilder,
};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::schema::types::ColumnDescPtr;

/// Values per column.
const NUM_VALUES: usize = 1 << 20;

/// The 32-bit Mersenne Twister of `std::mt19937`, seeded with 42.
struct Mt19937 {
    state: [u32; 624],
    index: usize,
}

impl Mt19937 {
    fn new() -> Self {
        let mut state = [0u32; 624];
        state[0] = 42;
        for i in 1..624 {
            let prev = state[i - 1];
            state[i] = 1_812_433_253u32
                .wrapping_mul(prev ^ (prev >> 30))
                .wrapping_add(i as u32);
        }
        Self { state, index: 624 }
    }

    fn next(&mut self) -> u32 {
        if self.index == 624 {
            for i in 0..624 {
                let y = (self.state[i] & 0x8000_0000) | (self.state[(i + 1) % 624] & 0x7fff_ffff);
                let mut next = self.state[(i + 397) % 624] ^ (y >> 1);
                if y & 1 != 0 {
                    next ^= 0x9908_b0df;
                }
                self.state[i] = next;
            }
            self.index = 0;
        }
        let mut y = self.state[self.index];
        self.index += 1;
        y ^= y >> 11;
        y ^= (y << 7) & 0x9d2c_5680;
        y ^= (y << 15) & 0xefc6_0000;
        y ^ (y >> 18)
    }
}

/// A running sum, wrapping at 32 bits, of steps uniform below `2^bit_width`, drawn from
/// [`Mt19937`] so that every run times the same values.
fn ascending(bit_width: u32) -> Vec<i32> {
    let mut rng = Mt19937::new();
    let mut value = 0u32;
    (0..NUM_VALUES)
        .map(|_| {
            value = value.wrapping_add(rng.next() & ((1 << bit_width) - 1));
            value as i32
        })
        .collect()
}

/// `values` written as one PFOR column of a Parquet file, with FastLanes delta or without.
fn write_file(values: &[i32], fastlanes_delta: bool) -> Bytes {
    let mode = if fastlanes_delta {
        PforDeltaMode::FastLanes
    } else {
        PforDeltaMode::Sequential
    };
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_encoding(Encoding::PFOR)
        .set_pfor_encoder_options(PforEncoderOptions::new().with_delta_mode(mode));
    write_file_with(values, props)
}

/// `values` written as one column of a Parquet file with `props`.
fn write_file_with(values: &[i32], props: WriterPropertiesBuilder) -> Bytes {
    let array: ArrayRef = Arc::new(Int32Array::from(values.to_vec()));
    let batch = RecordBatch::try_from_iter([("v", array)]).unwrap();
    let props = props.build();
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

/// For each vector of a PFOR page of INT32 values, whether it is differenced.
fn delta_vectors(page: &[u8]) -> impl Iterator<Item = bool> + '_ {
    const HEADER_SIZE: usize = 7;
    let num_elements = i32::from_le_bytes(page[3..7].try_into().unwrap()) as usize;
    let num_vectors = num_elements.div_ceil(1 << page[1]);
    (0..num_vectors).map(move |v| {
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

/// `values` as a single PFOR page written with `props`.
fn pfor_page(values: &[i32], props: WriterPropertiesBuilder) -> (ColumnDescPtr, Bytes) {
    let props = props
        .set_dictionary_enabled(false)
        .set_encoding(Encoding::PFOR)
        .set_data_page_row_count_limit(values.len())
        .set_data_page_size_limit(usize::MAX);
    let (descr, mut pages) = data_pages(write_file_with(values, props));
    assert_eq!(pages.len(), 1);
    let (page, num_values) = pages.pop().unwrap();
    assert_eq!(num_values, values.len());
    (descr, page)
}

/// `values` encoded with `encoding` by its encoder, at its default settings.
fn encode(descr: &ColumnDescPtr, encoding: Encoding, values: &[i32]) -> Bytes {
    let mut encoder = get_encoder::<Int32Type>(encoding, descr).unwrap();
    encoder.put(values).unwrap();
    encoder.flush_buffer().unwrap()
}

/// Decode `page` into `out` with `decoder`.
fn decode(decoder: &mut dyn Decoder<Int32Type>, page: &Bytes, out: &mut [i32]) {
    decoder.set_data(page.clone(), out.len()).unwrap();
    assert_eq!(decoder.get(out).unwrap(), out.len());
}

/// Decompress `compressed` into `buffer` and PLAIN-decode it into `out` with `plain_decoder`. The
/// decoder takes `Bytes`, so the buffer moves into it and back out, keeping its allocation; the
/// decoder is then given an empty page so that it no longer shares the buffer.
fn decompress_and_decode(
    codec: &mut dyn Codec,
    plain_decoder: &mut dyn Decoder<Int32Type>,
    compressed: &[u8],
    buffer: &mut Vec<u8>,
    out: &mut [i32],
) {
    let mut plain = std::mem::take(buffer);
    plain.clear();
    codec
        .decompress(compressed, &mut plain, Some(4 * out.len()))
        .unwrap();
    let plain = Bytes::from(plain);
    decode(plain_decoder, &plain, out);
    plain_decoder.set_data(Bytes::new(), 0).unwrap();
    *buffer = Vec::from(plain.try_into_mut().unwrap());
}

fn bench_decode(c: &mut Criterion) {
    let mut group = c.benchmark_group("pfor_fastlanes_delta/decode");
    group.throughput(Throughput::Elements(NUM_VALUES as u64));
    for bit_width in [3, 7, 11, 16, 24] {
        let values = ascending(bit_width);
        for (layout, fastlanes_delta) in [("sequential", false), ("fastlanes", true)] {
            let (descr, pages) = data_pages(write_file(&values, fastlanes_delta));
            // The first header byte is the packing mode: 1 for FastLanes, 0 for sequential.
            let mode = u8::from(fastlanes_delta);
            assert!(pages.iter().all(|(page, _)| page[0] == mode));
            assert!(
                pages
                    .iter()
                    .all(|(page, _)| delta_vectors(page).all(|delta| delta))
            );
            let mut decoder = get_decoder::<Int32Type>(descr, Encoding::PFOR).unwrap();
            let mut out = vec![0i32; values.len()];
            decode_pages(decoder.as_mut(), &pages, &mut out);
            assert_eq!(out, values, "{layout} width={bit_width}");
            let id = BenchmarkId::new(layout, format!("width={bit_width}"));
            group.bench_function(id, |b| {
                b.iter(|| {
                    decode_pages(decoder.as_mut(), black_box(&pages), &mut out);
                    black_box(out.as_slice());
                })
            });
        }
    }
    group.finish();
}

fn bench_compare(c: &mut Criterion) {
    let mut group = c.benchmark_group("pfor_fastlanes_delta/compare");
    group.throughput(Throughput::Elements(NUM_VALUES as u64));
    for bit_width in [3, 7, 11, 16, 24] {
        let values = ascending(bit_width);
        let name = format!("width={bit_width}");
        let mut out = vec![0i32; values.len()];

        let (fastlanes_descr, fastlanes) = pfor_page(
            &values,
            WriterProperties::builder().set_pfor_encoder_options(
                PforEncoderOptions::new().with_delta_mode(PforDeltaMode::FastLanes),
            ),
        );
        assert_eq!(fastlanes[0], 1);
        assert!(delta_vectors(&fastlanes).all(|delta| delta));
        let (descr, frame) = pfor_page(
            &values,
            WriterProperties::builder().set_pfor_encoder_options(
                PforEncoderOptions::new().with_delta_mode(PforDeltaMode::Disabled),
            ),
        );
        assert_eq!(frame[0], 0);
        assert!(delta_vectors(&frame).all(|delta| !delta));
        assert_eq!(fastlanes_descr, descr);

        let plain = encode(&descr, Encoding::PLAIN, &values);
        let codecs = [
            ("plain_lz4", Compression::LZ4_RAW),
            (
                "plain_zstd",
                Compression::ZSTD(ZstdLevel::try_new(1).unwrap()),
            ),
        ];
        for (scheme, compression) in codecs {
            let options = CodecOptionsBuilder::default().build();
            let mut codec = create_codec(compression, &options).unwrap().unwrap();
            let mut compressed = Vec::new();
            codec.compress(&plain, &mut compressed).unwrap();
            let mut plain_decoder =
                get_decoder::<Int32Type>(descr.clone(), Encoding::PLAIN).unwrap();
            let mut buffer = Vec::new();
            // Every scheme shares `out`, so it is overwritten before each check.
            out.fill(-1);
            decompress_and_decode(
                codec.as_mut(),
                plain_decoder.as_mut(),
                &compressed,
                &mut buffer,
                &mut out,
            );
            assert_eq!(out, values, "{scheme} {name}");
            let allocation = buffer.as_ptr();
            decompress_and_decode(
                codec.as_mut(),
                plain_decoder.as_mut(),
                &compressed,
                &mut buffer,
                &mut out,
            );
            assert_eq!(buffer.as_ptr(), allocation, "{scheme} {name} reallocates");
            println!("page_bytes {scheme} {name}: {}", compressed.len());
            group.bench_function(BenchmarkId::new(scheme, &name), |b| {
                b.iter(|| {
                    decompress_and_decode(
                        codec.as_mut(),
                        plain_decoder.as_mut(),
                        black_box(&compressed),
                        &mut buffer,
                        &mut out,
                    );
                    black_box(out.as_slice());
                })
            });
        }

        let dbp = encode(&descr, Encoding::DELTA_BINARY_PACKED, &values);
        let pages = [
            ("dbp", Encoding::DELTA_BINARY_PACKED, dbp),
            ("pfor_fastlanes", Encoding::PFOR, fastlanes),
            ("pfor_frame", Encoding::PFOR, frame),
        ];
        for (scheme, encoding, page) in pages {
            let mut decoder = get_decoder::<Int32Type>(descr.clone(), encoding).unwrap();
            out.fill(-1);
            decode(decoder.as_mut(), &page, &mut out);
            assert_eq!(out, values, "{scheme} {name}");
            println!("page_bytes {scheme} {name}: {}", page.len());
            group.bench_function(BenchmarkId::new(scheme, &name), |b| {
                b.iter(|| {
                    decode(decoder.as_mut(), black_box(&page), &mut out);
                    black_box(out.as_slice());
                })
            });
        }
    }
    group.finish();
}

criterion_group!(benches, bench_decode, bench_compare);
criterion_main!(benches);
