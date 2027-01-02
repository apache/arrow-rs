// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Counts the set bits in each row of a list's element bitmap, as a kernel
//! does to count the valid elements of each row.

use arrow_buffer::{BooleanBuffer, OffsetBuffer};
use criterion::*;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};
use std::hint;

/// DataFusion's default batch size
const ROWS: usize = 8192;

fn criterion_benchmark(c: &mut Criterion) {
    let mut group = c.benchmark_group("set_bit_counter");
    for width in [4, 32, 256] {
        // Constant row lengths, and random lengths with the same mean.
        for (lengths_name, random_lengths) in [("constant", false), ("random", true)] {
            // A byte-aligned bitmap, and one sliced to an unaligned offset.
            for offset in [0, 3] {
                // Rows in order, as in a list, and in reverse and random
                // order, as in a list view.
                for order in ["forward", "reverse", "shuffled"] {
                    let mut rng = StdRng::seed_from_u64(42);
                    let offsets = OffsetBuffer::<i32>::from_lengths((0..ROWS).map(|_| {
                        if random_lengths {
                            rng.random_range(0..=2 * width)
                        } else {
                            width
                        }
                    }));
                    let len = offsets.last() as usize;
                    let bits = (0..offset + len)
                        .map(|_| rng.random_bool(0.5))
                        .collect::<BooleanBuffer>()
                        .slice(offset, len);
                    let mut ranges: Vec<_> = offsets
                        .array_windows()
                        .map(|&[start, end]| start as usize..end as usize)
                        .collect();
                    match order {
                        "reverse" => ranges.reverse(),
                        "shuffled" => ranges.shuffle(&mut rng),
                        _ => {}
                    }
                    let name = format!("width_{width}/{lengths_name}/offset_{offset}/{order}");

                    group.bench_function(format!("count_set_bits_offset/{name}"), |b| {
                        b.iter(|| {
                            let buffer = hint::black_box(&bits);
                            ranges
                                .iter()
                                .map(|r| {
                                    buffer
                                        .inner()
                                        .count_set_bits_offset(buffer.offset() + r.start, r.len())
                                })
                                .sum::<usize>()
                        })
                    });

                    group.bench_function(format!("set_bit_counter/{name}"), |b| {
                        b.iter(|| {
                            let mut counter = hint::black_box(&bits).set_bit_counter();
                            ranges
                                .iter()
                                .map(|r| counter.count_range(r.clone()))
                                .sum::<usize>()
                        })
                    });
                }
            }
        }
    }
    group.finish();
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
