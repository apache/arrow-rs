// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

#[macro_use]
extern crate criterion;
use criterion::{BenchmarkId, Criterion, Throughput};

use arrow::array::*;
use arrow::compute::kernels::regexp::*;
use arrow::util::bench_util::*;
use std::hint;

fn bench_regexp(arr: &dyn Array, regex_array: &dyn Datum) {
    hint::black_box(
        regexp_match(hint::black_box(arr), hint::black_box(regex_array), None).unwrap(),
    );
}

fn bench_scalar_captures(c: &mut Criterion) {
    let size = 8192;
    let matches = StringArray::from_iter_values(
        (0..size).map(|i| format!("customer-{i:08}-region-{}-purchase", i % 8)),
    );
    let no_matches = StringArray::from_iter_values(
        (0..size).map(|i| format!("visitor-{i:08}-region-{}-purchase", i % 8)),
    );
    let mixed = StringArray::from_iter((0..size).map(|i| match i % 4 {
        0 => None,
        2 => Some(no_matches.value(i)),
        _ => Some(matches.value(i)),
    }));
    let pattern = r"customer-([0-9]+)-region-([0-7])";
    let utf8_pattern = Scalar::new(StringArray::from(vec![pattern]));
    let view_pattern = Scalar::new(StringViewArray::from(vec![pattern]));

    let mut group = c.benchmark_group("regexp_scalar_captures");
    group.throughput(Throughput::Elements(size as u64));
    for (name, array) in [
        ("matches", matches),
        ("mixed", mixed),
        ("no_matches", no_matches),
    ] {
        let view = StringViewArray::from(&array);
        group.bench_function(BenchmarkId::new("utf8", name), |b| {
            b.iter(|| bench_regexp(&array, &utf8_pattern))
        });
        group.bench_function(BenchmarkId::new("utf8view", name), |b| {
            b.iter(|| bench_regexp(&view, &view_pattern))
        });
    }
    group.finish();
}

fn bench_repeated_is_match(c: &mut Criterion) {
    let size = 65536;
    let pattern = StringArray::from(vec!["a"; size]);
    let flags = StringArray::from(vec!["i"; size]);
    let mut group = c.benchmark_group("regexp_is_match/repeated_pattern");
    group.throughput(Throughput::Elements(size as u64));
    for (name, values) in [
        ("constant", StringArray::from(vec!["a"; size])),
        (
            "random_nullable",
            create_string_array_with_len::<i32>(size, 0.25, 1),
        ),
    ] {
        for (mode, flags) in [("no_flags", None), ("flags", Some(&flags))] {
            group.bench_function(BenchmarkId::new(name, mode), |b| {
                b.iter(|| regexp_is_match(&values, &pattern, flags).unwrap())
            });
        }
    }
    group.finish();
}

fn bench_is_match_patterns(c: &mut Criterion) {
    let size = 65536;
    let haystacks = StringArray::from_iter_values(
        (0..size).map(|i| format!("customer-{i:08}-region-{}-purchase", i % 8)),
    );
    let complex_pat = StringArray::from(vec![r"customer-[0-9]+-region-[0-7]"; size]);
    let complex_flags = StringArray::from(vec!["i"; size]);
    let alt_simple_pat = StringArray::from_iter_values(
        (0..size).map(|i| if i % 2 == 0 { "^customer" } else { "purchase$" }),
    );

    let mut group = c.benchmark_group("regexp_is_match/patterns");
    group.throughput(Throughput::Elements(size as u64));
    group.bench_function("complex_repeated/no_flags", |b| {
        b.iter(|| regexp_is_match(&haystacks, &complex_pat, None::<&StringArray>).unwrap())
    });
    group.bench_function("complex_repeated/flags", |b| {
        b.iter(|| regexp_is_match(&haystacks, &complex_pat, Some(&complex_flags)).unwrap())
    });
    group.bench_function("alternating_simple/no_flags", |b| {
        b.iter(|| regexp_is_match(&haystacks, &alt_simple_pat, None::<&StringArray>).unwrap())
    });
    group.finish();

    let unique_size = 1024;
    let unique_haystacks =
        StringArray::from_iter_values((0..unique_size).map(|i| format!("p{i}-12345-suffix")));
    let unique_simple_pat =
        StringArray::from_iter_values((0..unique_size).map(|i| format!("^p{i}")));
    let unique_complex_pat =
        StringArray::from_iter_values((0..unique_size).map(|i| format!(r"p{i}-[0-9]+")));
    let unique_flags = StringArray::from(vec!["i"; unique_size]);

    let mut group = c.benchmark_group("regexp_is_match/unique");
    group.throughput(Throughput::Elements(unique_size as u64));
    group.bench_function("simple/no_flags", |b| {
        b.iter(|| {
            regexp_is_match(&unique_haystacks, &unique_simple_pat, None::<&StringArray>).unwrap()
        })
    });
    group.bench_function("complex/no_flags", |b| {
        b.iter(|| {
            regexp_is_match(&unique_haystacks, &unique_complex_pat, None::<&StringArray>).unwrap()
        })
    });
    group.bench_function("complex/flags", |b| {
        b.iter(|| {
            regexp_is_match(&unique_haystacks, &unique_complex_pat, Some(&unique_flags)).unwrap()
        })
    });
    group.finish();
}

fn add_benchmark(c: &mut Criterion) {
    let size = 65536;
    let val_len = 1000;

    let arr_string = create_string_array_with_len::<i32>(size, 0.0, val_len);
    let pattern_values = vec![r".*-(\d*)-.*"; size];
    let pattern = GenericStringArray::<i32>::from(pattern_values);

    c.bench_function("regexp", |b| b.iter(|| bench_regexp(&arr_string, &pattern)));

    let pattern_values = vec![r".*-(\d*)-.*"];
    let pattern = Scalar::new(GenericStringArray::<i32>::from(pattern_values));

    c.bench_function("regexp scalar", |b| {
        b.iter(|| bench_regexp(&arr_string, &pattern))
    });
}

criterion_group!(
    benches,
    add_benchmark,
    bench_scalar_captures,
    bench_repeated_is_match,
    bench_is_match_patterns
);
criterion_main!(benches);
