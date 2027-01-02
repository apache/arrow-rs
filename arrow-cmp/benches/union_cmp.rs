// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::hint::black_box;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, UnionArray};
use arrow_cmp::make_comparator;
use arrow_schema::{DataType, Field, SortOptions, UnionFields};
use criterion::{Criterion, criterion_group, criterion_main};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

/// Sparse union of `fields` Int64 children whose rows select only the first `used` fields
fn build_union(fields: i8, used: i8, rows: usize, seed: u64) -> UnionArray {
    let mut rng = StdRng::seed_from_u64(seed);
    let union_fields = UnionFields::try_new(
        0..fields,
        (0..fields).map(|i| Field::new(format!("f{i}"), DataType::Int64, true)),
    )
    .unwrap();
    let type_ids: Vec<i8> = (0..rows).map(|_| rng.random_range(0..used)).collect();
    let children = (0..fields)
        .map(|_| {
            let values = (0..rows).map(|_| rng.random_range(0..100i64));
            Arc::new(Int64Array::from_iter_values(values)) as ArrayRef
        })
        .collect();
    UnionArray::try_new(union_fields, type_ids.into(), None, children).unwrap()
}

fn bench_union_cmp(c: &mut Criterion) {
    // (fields, used fields, rows)
    let shapes = [
        (2, 2, 8),
        (4, 1, 8),
        (64, 1, 1),
        (64, 1, 8),
        (64, 8, 8),
        (64, 64, 8192),
        (2, 1, 8192),
        (2, 2, 8192),
        (2, 1, 1 << 20),
    ];

    for (fields, used, rows) in shapes {
        let left = build_union(fields, used, rows, 1);
        let right = build_union(fields, used, rows, 2);
        let name = format!("{fields}_fields_{used}_used_{rows}_rows");

        c.bench_function(&format!("union_cmp/one_call/{name}"), |b| {
            b.iter(|| {
                let cmp = make_comparator(&left, &right, SortOptions::default()).unwrap();
                black_box(cmp(0, 0))
            })
        });

        if rows == 8192 {
            c.bench_function(&format!("union_cmp/all_rows/{name}"), |b| {
                b.iter(|| {
                    let cmp = make_comparator(&left, &right, SortOptions::default()).unwrap();
                    (0..left.len()).map(|i| cmp(i, i) as i64).sum::<i64>()
                })
            });
        }
    }
}

criterion_group!(benches, bench_union_cmp);
criterion_main!(benches);
