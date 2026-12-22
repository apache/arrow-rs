// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow_buffer::i256;
use criterion::*;
use num_traits::cast::ToPrimitive;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::{hint, str::FromStr};

const SIZE: usize = 1024;

fn criterion_benchmark(c: &mut Criterion) {
    let numbers = vec![
        i256::ZERO,
        i256::ONE,
        i256::MINUS_ONE,
        i256::from_i128(1233456789),
        i256::from_i128(-1233456789),
        i256::from_i128(i128::MAX),
        i256::from_i128(i128::MIN),
        i256::MIN,
        i256::MAX,
    ];

    for number in &numbers {
        let t = hint::black_box(number.to_string());
        c.bench_function(&format!("i256_parse({t})"), |b| {
            b.iter(|| i256::from_str(&t).unwrap());
        });
    }

    for number in &numbers {
        c.bench_function(&format!("i256_to_f64({number})"), |b| {
            b.iter(|| (*number).to_f64().unwrap())
        });
    }

    // 8192 values (DataFusion's default batch size) that fit in i128, once with random
    // signs and once non-negative. Their own generator keeps the division inputs below
    // unchanged.
    let mut sign_rng = StdRng::seed_from_u64(7);
    let mixed_sign: Vec<_> = (0..8192)
        .map(|_| i256::from_i128(sign_rng.random_range(-1_000_000_000..1_000_000_000)))
        .collect();
    let non_negative: Vec<_> = mixed_sign.iter().map(|v| v.wrapping_abs()).collect();
    for (name, values) in [("mixed sign", &mixed_sign), ("non-negative", &non_negative)] {
        c.bench_function(&format!("i256_to_i128 {name}"), |b| {
            b.iter(|| {
                for v in values {
                    // Call the inherent method: method syntax on `&i256` resolves to
                    // `ToPrimitive::to_i128`
                    hint::black_box(i256::to_i128(*v));
                }
            });
        });
    }

    let mut rng = StdRng::seed_from_u64(42);

    let numerators: Vec<_> = (0..SIZE)
        .map(|_| {
            let high = rng.random_range(1000..i128::MAX);
            let low = rng.random();
            i256::from_parts(low, high)
        })
        .collect();

    let divisors: Vec<_> = numerators
        .iter()
        .map(|n| {
            let quotient = rng.random_range(1..100_i32);
            n.wrapping_div(i256::from(quotient))
        })
        .collect();

    c.bench_function("i256_div_rem small quotient", |b| {
        b.iter(|| {
            for (n, d) in numerators.iter().zip(&divisors) {
                hint::black_box(n.wrapping_div(*d));
            }
        });
    });

    let divisors: Vec<_> = (0..SIZE)
        .map(|_| i256::from(rng.random_range(1..100_i32)))
        .collect();

    c.bench_function("i256_div_rem small divisor", |b| {
        b.iter(|| {
            for (n, d) in numerators.iter().zip(&divisors) {
                hint::black_box(n.wrapping_div(*d));
            }
        });
    });

    // Random signs against the same magnitudes non-negative, for a power of ten divisor and for
    // a divisor of random sign. The first three widths take different paths in `i256::div_rem`: a
    // u128 division, the long division by a u64, and the long division by a wider divisor. The
    // last also takes the u128 division, which is cheapest on small values, so the signs are a
    // larger share of its time. Their own generator keeps the inputs above unchanged.
    let mut rng = StdRng::seed_from_u64(11);
    for (width, digits, divisor_digits) in [
        ("38 by 10 digits", 38, 10),
        ("48 by 14 digits", 48, 14),
        ("60 by 30 digits", 60, 30),
        ("9 by 1 digits", 9, 1),
    ] {
        let mut signed = |digits: u32| -> Vec<i256> {
            let bound = i256::from_i128(10).wrapping_pow(digits);
            (0..8192)
                .map(|_| {
                    let v = i256::from_parts(rng.random(), rng.random());
                    v.wrapping_rem(bound)
                })
                .collect()
        };
        let numerators = signed(digits);
        let divisors: Vec<_> = signed(divisor_digits)
            .into_iter()
            .map(|d| if d == i256::ZERO { i256::ONE } else { d })
            .collect();
        let abs = |v: &[i256]| v.iter().map(|v| v.wrapping_abs()).collect::<Vec<_>>();
        let power = vec![i256::from_i128(10).wrapping_pow(divisor_digits); 8192];
        for (name, numerators, divisors) in [
            ("non-negative by power of ten", &abs(&numerators), &power),
            ("mixed sign by power of ten", &numerators, &power),
            ("non-negative", &abs(&numerators), &abs(&divisors)),
            ("mixed sign", &numerators, &divisors),
        ] {
            c.bench_function(&format!("i256_wrapping_div_rem {width} {name}"), |b| {
                b.iter(|| {
                    for (n, d) in numerators.iter().zip(divisors) {
                        hint::black_box(n.wrapping_div_rem(*d));
                    }
                });
            });
        }
    }
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
