// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use parquet::data_type::{ByteArray, Decimal};
use parquet::record::Field;

fn make_int32_fields() -> Vec<Field> {
    vec![
        Field::Decimal(Decimal::from_i32(0, 9, 2)),
        Field::Decimal(Decimal::from_i32(123_456_789, 9, 2)),
        Field::Decimal(Decimal::from_i32(-123_456_789, 9, 2)),
        Field::Decimal(Decimal::from_i32(i32::MAX, 10, 4)),
        Field::Decimal(Decimal::from_i32(i32::MIN, 10, 4)),
        Field::Decimal(Decimal::from_i32(42, 9, 0)),
        Field::Decimal(Decimal::from_i32(-9_876_543, 9, 6)),
        Field::Decimal(Decimal::from_i32(100_000_000, 9, 8)),
    ]
}

fn make_int64_fields() -> Vec<Field> {
    vec![
        Field::Decimal(Decimal::from_i64(0, 18, 6)),
        Field::Decimal(Decimal::from_i64(123_456_789_012_345_678, 18, 6)),
        Field::Decimal(Decimal::from_i64(-123_456_789_012_345_678, 18, 6)),
        Field::Decimal(Decimal::from_i64(i64::MAX, 19, 4)),
        Field::Decimal(Decimal::from_i64(i64::MIN, 19, 4)),
        Field::Decimal(Decimal::from_i64(9_007_199_254_740_993, 18, 0)),
        Field::Decimal(Decimal::from_i64(-30_000_012, 18, 2)),
        Field::Decimal(Decimal::from_i64(1_000_000_000_000_000_000, 19, 18)),
    ]
}

fn make_decimal128_fields() -> Vec<Field> {
    let values: [(i128, i32, i32); 8] = [
        (1_000_000_000_000_000_000, 38, 18),
        (-1_000_000_000_000_000_000, 38, 18),
        (123_456_789_012_345_678_901_234_567_890_123_456_789, 38, 10),
        (-123_456_789_012_345_678_901_234_567_890_123_456_789, 38, 10),
        (i128::MAX, 39, 18),
        (i128::MIN, 39, 18),
        (99_999_999_999_999_999_999_999_999_999_999_999_999, 38, 0),
        (-99_999_999_999_999_999_999_999_999_999_999_999_999, 38, 38),
    ];
    values
        .into_iter()
        .map(|(v, p, s)| {
            Field::Decimal(Decimal::from_bytes(
                ByteArray::from(v.to_be_bytes().to_vec()),
                p,
                s,
            ))
        })
        .collect()
}

fn make_decimal256_fields() -> Vec<Field> {
    let raw: [([u8; 32], i32, i32); 8] = [
        (
            [
                0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
                0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
                0xFF, 0xFF, 0xFF, 0xFF,
            ],
            77,
            18,
        ),
        (
            [
                0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x00,
            ],
            77,
            18,
        ),
        (
            [
                0x12, 0x34, 0x56, 0x78, 0x9A, 0xBC, 0xDE, 0xF0, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66,
                0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x01, 0x23, 0x45, 0x67, 0x89,
                0xAB, 0xCD, 0xEF, 0x12,
            ],
            76,
            36,
        ),
        (
            [
                0xED, 0xCB, 0xA9, 0x87, 0x65, 0x43, 0x21, 0x0F, 0xEE, 0xDD, 0xCC, 0xBB, 0xAA, 0x99,
                0x88, 0x77, 0x66, 0x55, 0x44, 0x33, 0x22, 0x11, 0x00, 0xFE, 0xDC, 0xBA, 0x98, 0x76,
                0x54, 0x32, 0x10, 0xEE,
            ],
            76,
            36,
        ),
        (
            [
                0x00, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xA0, 0xB0, 0xC0, 0xD0,
                0xE0, 0xF0, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C,
                0x0D, 0x0E, 0x0F, 0x10,
            ],
            76,
            4,
        ),
        (
            [
                0xFF, 0xEF, 0xDF, 0xCF, 0xBF, 0xAF, 0x9F, 0x8F, 0x7F, 0x6F, 0x5F, 0x4F, 0x3F, 0x2F,
                0x1F, 0x0F, 0xFE, 0xFD, 0xFC, 0xFB, 0xFA, 0xF9, 0xF8, 0xF7, 0xF6, 0xF5, 0xF4, 0xF3,
                0xF2, 0xF1, 0xF0, 0xEF,
            ],
            76,
            4,
        ),
        (
            [
                0x3A, 0x7B, 0xC4, 0x91, 0x08, 0x5F, 0xE2, 0x19, 0x6D, 0x42, 0x8B, 0xF3, 0x20, 0x9E,
                0x51, 0xC7, 0x44, 0x83, 0xA2, 0x1F, 0x90, 0x65, 0xD8, 0x3B, 0x77, 0x2C, 0xE5, 0x11,
                0x4A, 0x98, 0x63, 0xF0,
            ],
            76,
            76,
        ),
        (
            [
                0xC5, 0x84, 0x3B, 0x6E, 0xF7, 0xA0, 0x1D, 0xE6, 0x92, 0xBD, 0x74, 0x0C, 0xDF, 0x61,
                0xAE, 0x38, 0xBB, 0x7C, 0x5D, 0xE0, 0x6F, 0x9A, 0x27, 0xC4, 0x88, 0xD3, 0x1A, 0xEE,
                0xB5, 0x67, 0x9C, 0x10,
            ],
            76,
            0,
        ),
    ];
    raw.into_iter()
        .map(|(b, p, s)| Field::Decimal(Decimal::from_bytes(ByteArray::from(b.to_vec()), p, s)))
        .collect()
}

fn make_small_large_scale_fields() -> Vec<Field> {
    vec![
        Field::Decimal(Decimal::from_i32(45, 38, 28)),
        Field::Decimal(Decimal::from_i32(-45, 38, 28)),
        Field::Decimal(Decimal::from_i64(123_456, 38, 36)),
        Field::Decimal(Decimal::from_i64(-123_456, 38, 36)),
        Field::Decimal(Decimal::from_bytes(
            ByteArray::from(vec![0x00, 0x2D]),
            38,
            30,
        )),
        Field::Decimal(Decimal::from_bytes(
            ByteArray::from(vec![0xFF, 0xD3]),
            38,
            30,
        )),
        Field::Decimal(Decimal::from_i64(1, 76, 60)),
        Field::Decimal(Decimal::from_i64(-1, 76, 60)),
    ]
}

fn make_wide_40b_fields() -> Vec<Field> {
    let mut pos1 = [0u8; 40];
    let mut neg1 = [0u8; 40];
    let mut pos2 = [0u8; 40];
    let mut neg2 = [0u8; 40];
    for i in 0..40 {
        pos1[i] = ((i * 37 + 19) & 0xFF) as u8;
        neg1[i] = !pos1[i];
        pos2[i] = ((i * 73 + 5) & 0xFF) as u8;
        neg2[i] = !pos2[i];
    }
    pos1[0] &= 0x7F;
    pos1[0] |= 0x20;
    neg1[0] |= 0x80;
    pos2[0] &= 0x7F;
    pos2[0] |= 0x40;
    neg2[0] |= 0x80;

    let mut min_neg = [0u8; 40];
    min_neg[0] = 0x80;
    let mut max_pos = [0xFFu8; 40];
    max_pos[0] = 0x7F;

    vec![
        Field::Decimal(Decimal::from_bytes(ByteArray::from(pos1.to_vec()), 96, 18)),
        Field::Decimal(Decimal::from_bytes(ByteArray::from(neg1.to_vec()), 96, 18)),
        Field::Decimal(Decimal::from_bytes(ByteArray::from(pos2.to_vec()), 96, 50)),
        Field::Decimal(Decimal::from_bytes(ByteArray::from(neg2.to_vec()), 96, 50)),
        Field::Decimal(Decimal::from_bytes(
            ByteArray::from(max_pos.to_vec()),
            96,
            0,
        )),
        Field::Decimal(Decimal::from_bytes(
            ByteArray::from(min_neg.to_vec()),
            96,
            0,
        )),
        Field::Decimal(Decimal::from_bytes(ByteArray::from(pos1.to_vec()), 96, 96)),
        Field::Decimal(Decimal::from_bytes(ByteArray::from(neg1.to_vec()), 96, 96)),
    ]
}

fn bench_decimal_to_string(c: &mut Criterion) {
    let cases: [(&str, Vec<Field>); 6] = [
        ("int32", make_int32_fields()),
        ("int64", make_int64_fields()),
        ("decimal128", make_decimal128_fields()),
        ("decimal256", make_decimal256_fields()),
        ("small_large_scale", make_small_large_scale_fields()),
        ("wide_40b", make_wide_40b_fields()),
    ];

    let mut group = c.benchmark_group("decimal_to_string");
    for (name, fields) in &cases {
        group.throughput(Throughput::Elements(fields.len() as u64));
        group.bench_function(*name, |b| {
            b.iter(|| {
                let mut total_len = 0usize;
                for field in black_box(fields.as_slice()) {
                    total_len += black_box(field.to_string()).len();
                }
                total_len
            });
        });
    }
    group.finish();
}

criterion_group!(benches, bench_decimal_to_string);
criterion_main!(benches);
