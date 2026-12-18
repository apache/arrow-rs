// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow_array::{
    ArrayRef, DictionaryArray, StringArray, UInt16Array, UInt32Array, types::UInt32Type,
};
use arrow_buffer::NullBuffer;
use std::{hint::black_box, sync::Arc};

use criterion::*;
use rand::{RngExt, SeedableRng, rngs::StdRng};

fn criterion_benchmark(c: &mut Criterion) {
    let dict_vals = Arc::new(StringArray::from_iter_values(["a", "b", "c"]));
    for len in [128, 1536, 8092] {
        c.bench_function(&format!("null_dict/len={len}"), |b| {
            b.iter_batched(
                || dict_vals.clone(),
                |dict_vals| {
                    std::hint::black_box(DictionaryArray::new(
                        UInt16Array::new_null(len),
                        dict_vals.clone(),
                    ))
                },
                BatchSize::SmallInput,
            );
        });
    }
}

fn bench_try_new(c: &mut Criterion) {
    let mut group = c.benchmark_group("dictionary try_new");
    let values: ArrayRef = Arc::new(StringArray::from_iter_values(["west", "east", "north"]));
    let mut rng = StdRng::seed_from_u64(42);
    for len in [8, 16_384] {
        for name in [
            "constant",
            "random",
            "nullable",
            "all_null",
            "invalid_early",
            "invalid_late",
            "random_failure",
        ] {
            let mut inputs = Vec::new();
            for _ in 0..32 {
                let mut keys: Vec<u32> = (0..len)
                    .map(|_| {
                        if name == "constant" {
                            1
                        } else {
                            rng.random_range(0..3)
                        }
                    })
                    .collect();
                let invalid = match name {
                    "invalid_early" => Some(0),
                    "invalid_late" => Some(len - 1),
                    "random_failure" if rng.random_bool(0.5) => Some(rng.random_range(0..len)),
                    _ => None,
                };
                if let Some(index) = invalid {
                    keys[index] = 3;
                }
                let nulls = match name {
                    "nullable" => Some(NullBuffer::from_iter(
                        (0..len).map(|_| rng.random_bool(0.5)),
                    )),
                    "all_null" => Some(NullBuffer::new_null(len)),
                    _ => None,
                };
                let keys = UInt32Array::new(keys.into(), nulls);
                let result =
                    DictionaryArray::<UInt32Type>::try_new(keys.clone(), Arc::clone(&values));
                assert_eq!(result.is_err(), invalid.is_some());
                if let Ok(array) = result {
                    assert_eq!(array.keys(), &keys);
                }
                inputs.push(keys);
            }
            let mut index = 0;
            group.bench_function(BenchmarkId::new(name, len), |b| {
                b.iter_batched(
                    || {
                        let keys = inputs[index].clone();
                        index = (index + 1) % inputs.len();
                        (keys, Arc::clone(&values))
                    },
                    |(keys, values)| {
                        DictionaryArray::<UInt32Type>::try_new(black_box(keys), black_box(values))
                    },
                    BatchSize::SmallInput,
                );
            });
        }
    }
    group.finish();
}

criterion_group!(benches, criterion_benchmark, bench_try_new);
criterion_main!(benches);
