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

#[derive(Clone, Copy)]
enum Keys {
    Constant,
    Random,
    Nullable,
    AllNull,
    InvalidAt(usize),
    MixedFailures,
}

fn dictionary_input(case: Keys, len: usize, rng: &mut StdRng, values: &ArrayRef) -> UInt32Array {
    let mut keys: Vec<u32> = match case {
        Keys::Constant => vec![1; len],
        _ => (0..len).map(|_| rng.random_range(0..3)).collect(),
    };
    let invalid = match case {
        Keys::InvalidAt(index) => Some(index),
        Keys::MixedFailures if rng.random_bool(0.5) => Some(rng.random_range(0..len)),
        _ => None,
    };
    if let Some(index) = invalid {
        keys[index] = 3;
    }
    let nulls = match case {
        Keys::Nullable => Some(NullBuffer::from_iter(
            (0..len).map(|_| rng.random_bool(0.5)),
        )),
        Keys::AllNull => Some(NullBuffer::new_null(len)),
        _ => None,
    };
    let keys = UInt32Array::new(keys.into(), nulls);
    let result = DictionaryArray::<UInt32Type>::try_new(keys.clone(), Arc::clone(values));
    assert_eq!(result.is_err(), invalid.is_some());
    if let Ok(array) = result {
        assert_eq!(array.keys(), &keys);
    }
    keys
}

// Compare full key scans with the nullable and all-null paths, and measure the
// cost of locating the first bad key when validation rejects a block.
fn bench_try_new(c: &mut Criterion) {
    let mut group = c.benchmark_group("dictionary try_new");
    let values: ArrayRef = Arc::new(StringArray::from_iter_values(["west", "east", "north"]));
    let mut rng = StdRng::seed_from_u64(42);
    for len in [8, 16_384] {
        for (name, case) in [
            ("constant", Keys::Constant),
            ("random", Keys::Random),
            ("nullable", Keys::Nullable),
            ("all_null", Keys::AllNull),
            ("invalid_early", Keys::InvalidAt(0)),
            ("invalid_late", Keys::InvalidAt(len - 1)),
            ("random_failure", Keys::MixedFailures),
        ] {
            let inputs: Vec<_> = (0..32)
                .map(|_| dictionary_input(case, len, &mut rng, &values))
                .collect();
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
