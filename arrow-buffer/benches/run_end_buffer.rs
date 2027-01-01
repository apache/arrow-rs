// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow_buffer::RunEndBuffer;
use criterion::{Criterion, criterion_group, criterion_main};
use std::hint::black_box;

fn criterion_benchmark(c: &mut Criterion) {
    for run_count in [1_024_u32, 1_048_576] {
        let run_ends = (1..=run_count).collect::<Vec<_>>();
        let buffer = RunEndBuffer::new(run_ends.into(), 0, run_count as usize);

        let prefix = [0_u32, 2];
        let sparse: Vec<u32> = (0..1_024).map(|i| i * (run_count / 1_024)).collect();

        let mut group = c.benchmark_group(format!("get_physical_indices/{run_count}"));
        group.bench_function("prefix", |b| {
            b.iter(|| buffer.get_physical_indices(black_box(&prefix)).unwrap());
        });
        group.bench_function("sparse_1024", |b| {
            b.iter(|| buffer.get_physical_indices(black_box(&sparse)).unwrap());
        });
        group.finish();
    }
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
