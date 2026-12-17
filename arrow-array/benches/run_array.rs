// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::{hint::black_box, ops::Range, sync::Arc};

use arrow_array::{
    Array, DictionaryArray, Int32Array, RunArray, StringArray, UInt32Array,
    types::{Int32Type, UInt32Type},
};
use arrow_buffer::NullBuffer;
use criterion::{
    BatchSize, BenchmarkGroup, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main,
    measurement::WallTime,
};
use rand::{RngExt, SeedableRng, rngs::StdRng};

const ROWS: usize = 16_384;
const OFFSET: usize = 3;
const PADDED_ROWS: usize = ROWS + 2 * OFFSET;

fn bench_run_array(
    group: &mut BenchmarkGroup<'_, WallTime>,
    name: &str,
    values: &dyn Array,
    valid: &[bool],
    run_len: usize,
    logical_len: usize,
    slice: Range<usize>,
) {
    let ends = Int32Array::from_iter_values(
        (1..=values.len()).map(|i| (i * run_len).min(logical_len) as i32),
    );
    let array = RunArray::<Int32Type>::try_new(&ends, values)
        .unwrap()
        .slice(slice.start, slice.len());
    let expected: Vec<_> = slice.map(|i| valid[i / run_len]).collect();
    let nulls = array.logical_nulls().unwrap();
    assert!(nulls.iter().eq(expected.iter().copied()));
    assert_eq!(nulls.null_count(), expected.iter().filter(|v| !**v).count());
    group.throughput(Throughput::Elements(array.len() as u64));
    group.bench_function(name, |b| {
        b.iter(|| black_box(black_box(&array).logical_nulls()))
    });
}

fn criterion_benchmark(c: &mut Criterion) {
    let mut group = c.benchmark_group("run_array logical_nulls");
    group.throughput(Throughput::Elements(ROWS as u64));

    let dictionary_values = Arc::new(StringArray::from_iter((0..1024).map(|i| {
        (i % 10 == 0).then(|| {
            format!(
                "attribute-{:08}-abcdefghijklmnopqrstuvwxyz-0123456789-padding",
                i % 64
            )
        })
    })));
    for (name, run_len) in [("dictionary_short", 1), ("dictionary_long", 127)] {
        let physical = PADDED_ROWS.div_ceil(run_len);
        let keys = UInt32Array::from_iter_values((0..physical).map(|i| (i % 1024) as u32));
        let values = DictionaryArray::<UInt32Type>::new(keys, dictionary_values.clone());
        let valid: Vec<_> = (0..physical).map(|i| (i % 1024) % 10 == 0).collect();
        bench_run_array(
            &mut group,
            name,
            &values,
            &valid,
            run_len,
            PADDED_ROWS,
            OFFSET..OFFSET + ROWS,
        );
    }

    let mut rng = StdRng::seed_from_u64(42);
    let random: Vec<_> = (0..PADDED_ROWS).map(|_| rng.random_bool(0.5)).collect();
    let alternating: Vec<_> = (0..PADDED_ROWS).map(|i| i % 2 == 0).collect();
    let all_valid = vec![true; PADDED_ROWS];
    let word_boundaries: Vec<_> = (0..PADDED_ROWS)
        .map(|i| matches!(i % 256, 62..=66 | 126..=128 | 191..=194))
        .collect();
    for (name, valid, bitmap_offset) in [
        ("random_short", &random, 0),
        ("alternating_short", &alternating, 0),
        ("all_valid_short", &all_valid, 0),
        ("random_physical_offset_3", &random, 3),
        ("word_boundaries_offset_0", &word_boundaries, 0),
        ("word_boundaries_offset_3", &word_boundaries, 3),
        ("word_boundaries_offset_63", &word_boundaries, 63),
    ] {
        let backing = NullBuffer::from_iter(
            (0..bitmap_offset)
                .map(|i| i % 2 == 0)
                .chain(valid.iter().copied()),
        );
        let nulls = backing.slice(bitmap_offset, PADDED_ROWS);
        assert_eq!(nulls.offset(), bitmap_offset);
        let values = Int32Array::new(vec![1; PADDED_ROWS].into(), Some(nulls));
        bench_run_array(
            &mut group,
            name,
            &values,
            valid,
            1,
            PADDED_ROWS,
            OFFSET..OFFSET + ROWS,
        );
    }

    let plain = Int32Array::new(
        vec![1; ROWS].into(),
        Some(NullBuffer::from_iter(
            (OFFSET..OFFSET + ROWS).map(|i| (i % 1024) % 10 == 0),
        )),
    );
    group.bench_function("plain", |b| {
        b.iter(|| black_box(black_box(&plain).logical_nulls()))
    });

    let large_rows = 1 << 20;
    let valid: Vec<_> = (0..large_rows).map(|_| rng.random_bool(0.5)).collect();
    let values = Int32Array::new(
        vec![1; large_rows].into(),
        Some(NullBuffer::from(valid.as_slice())),
    );
    bench_run_array(
        &mut group,
        "random_late_slice",
        &values,
        &valid,
        1,
        large_rows,
        large_rows - 1027..large_rows - 3,
    );
    group.finish();
}

#[derive(Clone, Copy)]
enum Runs {
    OneRow,
    RandomLengths,
    DuplicateAt(usize),
    MixedFailures,
}

fn run_input(case: Runs, values: &Int32Array, rng: &mut StdRng) -> Int32Array {
    let len = values.len();
    let mut end = 0;
    let mut ends: Vec<_> = (0..len)
        .map(|_| {
            end += match case {
                Runs::RandomLengths => rng.random_range(1..=127),
                _ => 1,
            };
            end
        })
        .collect();
    let invalid = match case {
        Runs::DuplicateAt(index) => Some(index),
        Runs::MixedFailures if rng.random_bool(0.5) => Some(rng.random_range(1..len)),
        _ => None,
    };
    if let Some(index) = invalid {
        ends[index] = ends[index - 1];
    }
    let ends = Int32Array::from(ends);
    let result = RunArray::<Int32Type>::try_new(&ends, values);
    assert_eq!(result.is_err(), invalid.is_some());
    if let Ok(array) = result {
        assert_eq!(array.len(), end as usize);
    }
    ends
}

// Measure full scans of increasing run ends and the cost of finding the first
// duplicate when validation rejects a block.
fn bench_try_new(c: &mut Criterion) {
    let mut group = c.benchmark_group("run_array try_new");
    let mut rng = StdRng::seed_from_u64(42);
    for len in [8, ROWS] {
        let values = Int32Array::from_iter_values(0..len as i32);
        for (name, case) in [
            ("one_row", Runs::OneRow),
            ("random_runs", Runs::RandomLengths),
            ("invalid_early", Runs::DuplicateAt(1)),
            ("invalid_late", Runs::DuplicateAt(len - 1)),
            ("random_failure", Runs::MixedFailures),
        ] {
            let inputs: Vec<_> = (0..32)
                .map(|_| run_input(case, &values, &mut rng))
                .collect();
            let mut index = 0;
            group.bench_function(BenchmarkId::new(name, len), |b| {
                b.iter_batched(
                    || {
                        let ends = inputs[index].clone();
                        index = (index + 1) % inputs.len();
                        ends
                    },
                    |ends| RunArray::<Int32Type>::try_new(black_box(&ends), black_box(&values)),
                    BatchSize::SmallInput,
                );
            });
        }
    }
    group.finish();
}

criterion_group!(benches, criterion_benchmark, bench_try_new);
criterion_main!(benches);
