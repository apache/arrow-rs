// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::{hint::black_box, sync::Arc};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use parquet::basic::Encoding;
use parquet::data_type::{DataType, Int32Type, Int64Type};
use parquet::decoding::{Decoder, get_decoder};
use parquet::encoding::{Encoder, get_encoder};
use parquet::schema::types::{ColumnDescPtr, ColumnDescriptor, ColumnPath, Type};

/// 64 PFOR vectors of the default size.
const NUM_VALUES: usize = 64 * 1024;

fn column_descriptor<T: DataType>() -> ColumnDescPtr {
    Arc::new(ColumnDescriptor::new(
        Arc::new(
            Type::primitive_type_builder("value", T::get_physical_type())
                .build()
                .unwrap(),
        ),
        0,
        0,
        ColumnPath::new(vec!["value".to_string()]),
    ))
}

fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut value = *state;
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

/// The data shapes, as 64-bit values that every shape keeps within `i32`.
fn shapes() -> Vec<(&'static str, Vec<i64>)> {
    let mut state = 0x4d59_5df4_d0f3_3173_u64;
    let mut next = move || splitmix64(&mut state);
    // Values within 1024 of a large base: a frame of reference and 10-bit residuals.
    let narrow = (0..NUM_VALUES)
        .map(|_| 1_000_000 + (next() % 1024) as i64)
        .collect();
    // The same with one value in a hundred far above the rest, stored as an exception.
    let outliers = (0..NUM_VALUES)
        .map(|i| {
            let value = 1_000_000 + (next() % 1024) as i64;
            if i % 100 == 0 {
                value + (1 << 28)
            } else {
                value
            }
        })
        .collect();
    // Ascending timestamps 0 to 7 seconds apart.
    let mut time = 1_700_000_000i64;
    let ascending = (0..NUM_VALUES)
        .map(|_| {
            time += (next() % 8) as i64;
            time
        })
        .collect();
    // Uniform over the whole `i32` range, so nothing packs below full width.
    let random = (0..NUM_VALUES).map(|_| next() as i32 as i64).collect();
    vec![
        ("narrow", narrow),
        ("outliers", outliers),
        ("ascending", ascending),
        ("random", random),
    ]
}

fn encode<T: DataType>(encoder: &mut dyn Encoder<T>, values: &[T::T]) -> bytes::Bytes {
    encoder.put(values).unwrap();
    encoder.flush_buffer().unwrap()
}

fn bench_shape<T: DataType>(c: &mut Criterion, type_name: &str, shape: &str, values: &[T::T])
where
    T::T: PartialEq + std::fmt::Debug,
{
    let descr = column_descriptor::<T>();
    let name = format!("{type_name}/{shape}");

    let mut encoder = get_encoder::<T>(Encoding::PFOR, &descr).unwrap();
    let encoded = encode::<T>(encoder.as_mut(), values);
    // The timed loop reuses the encoder, which must produce the same page each time.
    assert_eq!(encode::<T>(encoder.as_mut(), values), encoded, "{name}");
    let bits_per_value = encoded.len() as f64 * 8.0 / values.len() as f64;
    println!(
        "{name} encoded as {} bytes ({bits_per_value:.2} bits/value)",
        encoded.len()
    );

    let mut group = c.benchmark_group("pfor/encode");
    group.throughput(Throughput::Elements(values.len() as u64));
    group.bench_function(&name, |b| {
        b.iter(|| black_box(encode::<T>(encoder.as_mut(), black_box(values))))
    });
    group.finish();

    let mut decoder: Box<dyn Decoder<T>> = get_decoder(descr.clone(), Encoding::PFOR).unwrap();
    let mut decoded = vec![T::T::default(); values.len()];
    decoder.set_data(encoded.clone(), values.len()).unwrap();
    assert_eq!(decoder.get(&mut decoded).unwrap(), values.len());
    assert_eq!(decoded, values, "{name}");

    let mut group = c.benchmark_group("pfor/decode");
    group.throughput(Throughput::Elements(values.len() as u64));
    group.bench_function(&name, |b| {
        b.iter(|| {
            decoder.set_data(encoded.clone(), values.len()).unwrap();
            black_box(decoder.get(&mut decoded).unwrap())
        })
    });
    group.finish();
}

fn criterion_benchmark(c: &mut Criterion) {
    for (shape, values) in shapes() {
        let int32: Vec<i32> = values.iter().map(|&v| v as i32).collect();
        bench_shape::<Int32Type>(c, "i32", shape, &int32);
        bench_shape::<Int64Type>(c, "i64", shape, &values);
    }
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
