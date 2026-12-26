// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow_buffer::BooleanBuffer;
use criterion::{Criterion, criterion_group, criterion_main};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::hint;

const LEN: usize = 65_536;

fn make_buffer(density: f64, offset: usize) -> BooleanBuffer {
    if density >= 1.0 {
        BooleanBuffer::new_set(LEN + offset).slice(offset, LEN)
    } else {
        let mut rng = StdRng::seed_from_u64(42);
        (0..LEN + offset)
            .map(|_| rng.random_bool(density))
            .collect::<BooleanBuffer>()
            .slice(offset, LEN)
    }
}

fn criterion_benchmark(c: &mut Criterion) {
    let mut group = c.benchmark_group("bit_iterator");

    for (density_name, density) in [
        ("all_set", 1.0),
        ("random_50pct", 0.5),
        ("sparse_5pct", 0.05),
    ] {
        for offset in [0, 3] {
            let buf = make_buffer(density, offset);
            let half_ones = buf.count_set_bits() / 2;

            group.bench_function(
                format!("find_nth_set_bit_position/{density_name}/offset_{offset}"),
                |b| {
                    b.iter(|| {
                        hint::black_box(&buf).find_nth_set_bit_position(
                            hint::black_box(0),
                            hint::black_box(half_ones),
                        )
                    })
                },
            );
        }

        let buf = make_buffer(density, 0);
        let half_ones = buf.count_set_bits() / 2;

        group.bench_function(format!("bit_index_iter_nth/{density_name}/nth_0"), |b| {
            b.iter(|| hint::black_box(&buf).set_indices().nth(hint::black_box(0)))
        });

        group.bench_function(format!("bit_index_iter_nth/{density_name}/nth_3"), |b| {
            b.iter(|| hint::black_box(&buf).set_indices().nth(hint::black_box(3)))
        });

        group.bench_function(format!("bit_index_iter_nth/{density_name}/nth_half"), |b| {
            b.iter(|| {
                hint::black_box(&buf)
                    .set_indices()
                    .nth(hint::black_box(half_ones))
            })
        });

        group.bench_function(
            format!("bit_index_u32_iter_nth/{density_name}/nth_half"),
            |b| {
                b.iter(|| {
                    hint::black_box(&buf)
                        .set_indices_u32()
                        .nth(hint::black_box(half_ones))
                })
            },
        );

        group.bench_function(format!("bit_index_iter_count/{density_name}"), |b| {
            b.iter(|| hint::black_box(&buf).set_indices().count())
        });
    }

    group.finish();
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
