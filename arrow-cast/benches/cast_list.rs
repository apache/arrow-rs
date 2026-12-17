// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::hint::black_box;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Int32Array, ListArray, ListViewArray, StructArray, UInt32Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_cast::cast;
use arrow_schema::{DataType, Field};
use arrow_select::take::take;
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};

fn list_array(size: usize, mixed: bool, nested: bool) -> ListArray {
    let mut rng = StdRng::seed_from_u64(42);
    let lengths = (0..8192).map(|_| {
        if mixed && rng.random_ratio(1, 4) {
            size - 1
        } else {
            size
        }
    });
    let offsets = OffsetBuffer::<i32>::from_lengths(lengths);
    let values = Arc::new(Int32Array::from_iter_values(0..offsets.last()));
    let values: ArrayRef = if nested {
        Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new("a", DataType::Int32, false)),
                values.clone() as ArrayRef,
            ),
            (
                Arc::new(Field::new("b", DataType::Int32, false)),
                values as ArrayRef,
            ),
        ]))
    } else {
        values
    };
    let nulls = mixed.then(|| NullBuffer::from_iter((0..8192).map(|_| rng.random_ratio(9, 10))));
    ListArray::new(
        Arc::new(Field::new_list_field(values.data_type().clone(), true)),
        offsets,
        values,
        nulls,
    )
}

fn bench_list_to_fixed_size_list(c: &mut Criterion) {
    let mut group = c.benchmark_group("cast_list_to_fixed_size_list");
    for size in [4, 64] {
        for nested in [false, true] {
            for mixed in [false, true] {
                let list = list_array(size, mixed, nested);
                let target = DataType::FixedSizeList(
                    Arc::new(Field::new_list_field(list.value_type(), true)),
                    size as i32,
                );
                let view = ListViewArray::from(list.clone());
                let mut indices: Vec<u32> = (0..view.len() as u32).collect();
                indices.shuffle(&mut StdRng::seed_from_u64(42));
                let shuffled = take(&view, &UInt32Array::from(indices), None).unwrap();
                let child = if nested { "struct" } else { "int32" };
                let pattern = if mixed { "mixed" } else { "all_valid" };
                for (layout, array) in [
                    ("list", &list as &dyn Array),
                    ("list_view", &view),
                    ("shuffled_list_view", shuffled.as_ref()),
                ] {
                    group.bench_with_input(
                        BenchmarkId::new(format!("{layout}/{child}/{pattern}"), size),
                        &array,
                        |b, array| b.iter(|| cast(black_box(*array), black_box(&target)).unwrap()),
                    );
                }
            }
        }
    }
    group.finish();
}

criterion_group!(benches, bench_list_to_fixed_size_list);
criterion_main!(benches);
