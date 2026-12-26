// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::hint::black_box;

use arrow_array::BinaryArray;
use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer};
use arrow_cast::base64::{BASE64_STANDARD, b64_decode, b64_encode};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

const ROW_COUNT: usize = 16_384;
const PAYLOAD_LEN: usize = 1_024;

/// Builds a `BinaryArray` where every slot (including null slots) retains its
/// physical payload bytes, matching arrays produced by `filter` or FFI.
fn make_retained_binary_array(
    row_count: usize,
    payload_len: usize,
    null_percent: u8,
    random_lengths: bool,
) -> BinaryArray {
    let mut rng = StdRng::seed_from_u64(42);
    let mut values = Vec::with_capacity(row_count * payload_len);
    let mut lengths = Vec::with_capacity(row_count);
    for _ in 0..row_count {
        let len = if random_lengths {
            rng.random_range(0..=payload_len)
        } else {
            payload_len
        };
        lengths.push(len);
        values.extend((0..len).map(|_| rng.random::<u8>()));
    }
    let offsets = OffsetBuffer::<i32>::from_lengths(lengths);
    let nulls = (null_percent > 0).then(|| {
        NullBuffer::from_iter((0..row_count).map(|_| rng.random_range(0..100) >= null_percent))
    });
    BinaryArray::new(offsets, Buffer::from_vec(values), nulls)
}

/// Builds a base64-encoded `BinaryArray` whose null slots retain full encoded payloads.
fn make_retained_encoded_array(
    row_count: usize,
    payload_len: usize,
    null_percent: u8,
    random_lengths: bool,
) -> BinaryArray {
    let dense = make_retained_binary_array(row_count, payload_len, 0, random_lengths);
    let encoded: BinaryArray = b64_encode(&BASE64_STANDARD, &dense).into();
    let (offsets, values, _) = encoded.into_parts();
    let mut rng = StdRng::seed_from_u64(99);
    let nulls = (null_percent > 0).then(|| {
        NullBuffer::from_iter((0..row_count).map(|_| rng.random_range(0..100) >= null_percent))
    });
    BinaryArray::new(offsets, values, nulls)
}

fn bench_b64_encode(c: &mut Criterion) {
    let mut group = c.benchmark_group("b64_encode");
    group.throughput(Throughput::Elements(ROW_COUNT as u64));

    let cases = [
        ("no_nulls", PAYLOAD_LEN, 0, false),
        ("50pct_null_retained", PAYLOAD_LEN, 50, false),
        ("90pct_null_retained", PAYLOAD_LEN, 90, false),
        ("99pct_null_retained", PAYLOAD_LEN, 99, false),
        ("no_nulls_short_random", 32, 0, true),
        ("50pct_null_retained_short_random", 32, 50, true),
    ];

    for (name, len, null_pct, random_len) in cases {
        let array = make_retained_binary_array(ROW_COUNT, len, null_pct, random_len);
        group.bench_function(name, |b| {
            b.iter(|| black_box(b64_encode(&BASE64_STANDARD, black_box(&array))))
        });
    }

    group.finish();
}

fn bench_b64_decode(c: &mut Criterion) {
    let mut group = c.benchmark_group("b64_decode");
    group.throughput(Throughput::Elements(ROW_COUNT as u64));

    let cases = [
        ("no_nulls", PAYLOAD_LEN, 0, false),
        ("50pct_null_retained", PAYLOAD_LEN, 50, false),
        ("90pct_null_retained", PAYLOAD_LEN, 90, false),
        ("99pct_null_retained", PAYLOAD_LEN, 99, false),
        ("no_nulls_short_random", 32, 0, true),
        ("50pct_null_retained_short_random", 32, 50, true),
    ];

    for (name, len, null_pct, random_len) in cases {
        let array = make_retained_encoded_array(ROW_COUNT, len, null_pct, random_len);
        group.bench_function(name, |b| {
            b.iter(|| black_box(b64_decode(&BASE64_STANDARD, black_box(&array)).unwrap()))
        });
    }

    group.finish();
}

criterion_group!(benches, bench_b64_encode, bench_b64_decode);
criterion_main!(benches);
