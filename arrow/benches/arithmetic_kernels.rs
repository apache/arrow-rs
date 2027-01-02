// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use criterion::*;

use arrow::compute::kernels::numeric::*;
use arrow::datatypes::{
    ArrowPrimitiveType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, Float32Type,
    Int8Type, Int16Type, Int32Type, Int64Type, UInt32Type, UInt64Type,
};
use arrow::util::bench_util::*;
use arrow_array::{Array, ArrowNativeTypeOp, Decimal128Array, PrimitiveArray, Scalar};
use arrow_buffer::i256;
use rand::distr::uniform::SampleUniform;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::hint;
use std::ops::Range;

fn add_benchmark(c: &mut Criterion) {
    const BATCH_SIZE: usize = 64 * 1024;
    for null_density in [0., 0.1, 0.5, 0.9, 1.0] {
        let arr_a = create_primitive_array::<Float32Type>(BATCH_SIZE, null_density);
        let arr_b = create_primitive_array::<Float32Type>(BATCH_SIZE, null_density);
        let scalar_a = create_primitive_array::<Float32Type>(1, 0.);
        let scalar = Scalar::new(&scalar_a);

        c.bench_function(&format!("add({null_density})"), |b| {
            b.iter(|| hint::black_box(add_wrapping(&arr_a, &arr_b).unwrap()))
        });
        c.bench_function(&format!("add_checked({null_density})"), |b| {
            b.iter(|| hint::black_box(add(&arr_a, &arr_b).unwrap()))
        });
        c.bench_function(&format!("add_scalar({null_density})"), |b| {
            b.iter(|| hint::black_box(add_wrapping(&arr_a, &scalar).unwrap()))
        });
        c.bench_function(&format!("subtract({null_density})"), |b| {
            b.iter(|| hint::black_box(sub_wrapping(&arr_a, &arr_b).unwrap()))
        });
        c.bench_function(&format!("subtract_checked({null_density})"), |b| {
            b.iter(|| hint::black_box(sub(&arr_a, &arr_b).unwrap()))
        });
        c.bench_function(&format!("subtract_scalar({null_density})"), |b| {
            b.iter(|| hint::black_box(sub_wrapping(&arr_a, &scalar).unwrap()))
        });
        c.bench_function(&format!("multiply({null_density})"), |b| {
            b.iter(|| hint::black_box(mul_wrapping(&arr_a, &arr_b).unwrap()))
        });
        c.bench_function(&format!("multiply_checked({null_density})"), |b| {
            b.iter(|| hint::black_box(mul(&arr_a, &arr_b).unwrap()))
        });
        c.bench_function(&format!("multiply_scalar({null_density})"), |b| {
            b.iter(|| hint::black_box(mul_wrapping(&arr_a, &scalar).unwrap()))
        });
        c.bench_function(&format!("divide({null_density})"), |b| {
            b.iter(|| hint::black_box(div(&arr_a, &arr_b).unwrap()))
        });
        c.bench_function(&format!("divide_scalar({null_density})"), |b| {
            b.iter(|| hint::black_box(div(&arr_a, &scalar).unwrap()))
        });
        c.bench_function(&format!("modulo({null_density})"), |b| {
            b.iter(|| hint::black_box(rem(&arr_a, &arr_b).unwrap()))
        });
        c.bench_function(&format!("modulo_scalar({null_density})"), |b| {
            b.iter(|| hint::black_box(rem(&arr_a, &scalar).unwrap()))
        });
    }
}

/// Like `create_primitive_array_range`, but with its own `seed`, so that two
/// arrays hold different values and nulls.
fn seeded_array<T>(
    size: usize,
    null_density: f32,
    range: Range<T::Native>,
    seed: u64,
) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
    T::Native: SampleUniform,
{
    let mut rng = StdRng::seed_from_u64(seed);
    (0..size)
        .map(|_| (rng.random::<f32>() >= null_density).then(|| rng.random_range(range.clone())))
        .collect()
}

/// Checked and wrapping integer arithmetic at DataFusion's default batch size.
///
/// The left operands come from `a_range` and the right ones from `b_range`, so
/// the checked cases never overflow in a valid row unless the case name says
/// so. Null slots hold 0, as a builder writes them, so with unsigned types
/// `subtract_checked_scalar` overflows in null slots.
fn integer_benchmark<T>(
    c: &mut Criterion,
    name: &str,
    a_range: Range<T::Native>,
    b_range: Range<T::Native>,
) where
    T: ArrowPrimitiveType,
    T::Native: SampleUniform,
{
    const BATCH_SIZE: usize = 8192;
    let one = T::Native::ONE;
    let max = T::Native::MAX_TOTAL_ORDER;
    for null_density in [0., 0.1] {
        let a = seeded_array::<T>(BATCH_SIZE, null_density, a_range.clone(), 1);
        let b = seeded_array::<T>(BATCH_SIZE, null_density, b_range.clone(), 2);
        let scalar = Scalar::new(seeded_array::<T>(1, 0., one..b_range.end, 3));

        c.bench_function(&format!("{name}_add({null_density})"), |bench| {
            bench.iter(|| hint::black_box(add_wrapping(&a, &b).unwrap()))
        });
        c.bench_function(&format!("{name}_add_checked({null_density})"), |bench| {
            bench.iter(|| hint::black_box(add(&a, &b).unwrap()))
        });
        c.bench_function(
            &format!("{name}_add_checked_scalar({null_density})"),
            |bench| bench.iter(|| hint::black_box(add(&a, &scalar).unwrap())),
        );
        c.bench_function(&format!("{name}_subtract({null_density})"), |bench| {
            bench.iter(|| hint::black_box(sub_wrapping(&a, &b).unwrap()))
        });
        c.bench_function(
            &format!("{name}_subtract_checked({null_density})"),
            |bench| bench.iter(|| hint::black_box(sub(&a, &b).unwrap())),
        );
        c.bench_function(
            &format!("{name}_subtract_checked_scalar({null_density})"),
            |bench| bench.iter(|| hint::black_box(sub(&a, &scalar).unwrap())),
        );
        c.bench_function(&format!("{name}_multiply({null_density})"), |bench| {
            bench.iter(|| hint::black_box(mul_wrapping(&a, &b).unwrap()))
        });
        c.bench_function(
            &format!("{name}_multiply_checked({null_density})"),
            |bench| bench.iter(|| hint::black_box(mul(&a, &b).unwrap())),
        );
    }

    // Overflow in the last row, so the whole array is processed before the error.
    let mut values = seeded_array::<T>(BATCH_SIZE, 0., a_range.clone(), 4)
        .values()
        .to_vec();
    values[BATCH_SIZE - 1] = max;
    let overflow = PrimitiveArray::<T>::from_iter_values(values);
    let one = PrimitiveArray::<T>::new_scalar(one);
    c.bench_function(&format!("{name}_add_checked_overflow"), |bench| {
        bench.iter(|| hint::black_box(add(&overflow, &one).unwrap_err()))
    });

    // Null slots hold `max`, which overflows, but no valid row does.
    let a = seeded_array::<T>(BATCH_SIZE, 0.1, a_range, 5);
    let b = seeded_array::<T>(BATCH_SIZE, 0., T::Native::ONE..b_range.end, 6);
    let values = (0..BATCH_SIZE).map(|i| if a.is_null(i) { max } else { a.value(i) });
    let null_overflow = PrimitiveArray::<T>::new(values.collect(), a.nulls().cloned());
    c.bench_function(&format!("{name}_add_checked_null_slot_overflow"), |bench| {
        bench.iter(|| hint::black_box(add(&null_overflow, &b).unwrap()))
    });
    c.bench_function(
        &format!("{name}_add_checked_scalar_null_slot_overflow"),
        |bench| bench.iter(|| hint::black_box(add(&null_overflow, &one).unwrap())),
    );
}

/// Decimal arithmetic at DataFusion's default batch size.
///
/// Values stay within six digits, so the cases never overflow unless the case
/// name says so. `add` and `add_wrapping` run the same checked kernel for
/// decimals, so only `add` is measured.
fn decimal_benchmark(c: &mut Criterion) {
    const BATCH_SIZE: usize = 8192;
    let decimal128 = |null_density, scale, seed| {
        seeded_array::<Decimal128Type>(BATCH_SIZE, null_density, -999_999..1_000_000, seed)
            .with_precision_and_scale(18, scale)
            .unwrap()
    };
    let decimal256 = |array: &Decimal128Array| {
        let array: PrimitiveArray<Decimal256Type> =
            array.iter().map(|v| v.map(i256::from)).collect();
        array.with_precision_and_scale(38, 2).unwrap()
    };
    for null_density in [0., 0.1] {
        let a = decimal128(null_density, 2, 1);
        let b = decimal128(null_density, 2, 2);
        let b_scale4 = decimal128(null_density, 4, 3);
        // `1.5`, which has a smaller scale than `b_scale4`.
        let scalar = Scalar::new(
            Decimal128Array::from_iter_values([150])
                .with_precision_and_scale(18, 2)
                .unwrap(),
        );
        let decimal64 = |seed| {
            seeded_array::<Decimal64Type>(BATCH_SIZE, null_density, -999_999..1_000_000, seed)
                .with_precision_and_scale(18, 2)
                .unwrap()
        };
        let (a64, b64) = (decimal64(1), decimal64(2));
        // Four digits, so that products fit in `i32`.
        let decimal32 = |seed| {
            seeded_array::<Decimal32Type>(BATCH_SIZE, null_density, -9_999..10_000, seed)
                .with_precision_and_scale(9, 2)
                .unwrap()
        };
        let (a32, b32) = (decimal32(1), decimal32(2));
        let a256 = decimal256(&a);
        let b256 = decimal256(&b);
        // Each value fits in `i64` or not at random, which mispredicts the branch
        // to the `i64` multiplication in `i128` `mul_overflowing`.
        let mut rng = StdRng::seed_from_u64(4);
        let wide: Decimal128Array = (0..BATCH_SIZE)
            .map(|_| {
                (rng.random::<f32>() >= null_density).then(|| match rng.random_bool(0.5) {
                    true => rng.random_range(-999_999..1_000_000),
                    false => {
                        rng.random_range(1 << 63..1 << 80)
                            * if rng.random_bool(0.5) { 1 } else { -1 }
                    }
                })
            })
            .collect();
        let wide = wide.with_precision_and_scale(38, 2).unwrap();

        c.bench_function(&format!("decimal128_add({null_density})"), |bench| {
            bench.iter(|| hint::black_box(add(&a, &b).unwrap()))
        });
        c.bench_function(
            &format!("decimal128_add_rescale({null_density})"),
            |bench| bench.iter(|| hint::black_box(add(&a, &b_scale4).unwrap())),
        );
        c.bench_function(
            &format!("decimal128_add_rescale_scalar({null_density})"),
            |bench| bench.iter(|| hint::black_box(add(&b_scale4, &scalar).unwrap())),
        );
        c.bench_function(&format!("decimal128_subtract({null_density})"), |bench| {
            bench.iter(|| hint::black_box(sub(&a, &b).unwrap()))
        });
        c.bench_function(&format!("decimal128_multiply({null_density})"), |bench| {
            bench.iter(|| hint::black_box(mul(&a, &b).unwrap()))
        });
        c.bench_function(
            &format!("decimal128_multiply_wide({null_density})"),
            |bench| bench.iter(|| hint::black_box(mul(&wide, &b).unwrap())),
        );
        c.bench_function(&format!("decimal128_divide({null_density})"), |bench| {
            bench.iter(|| hint::black_box(div(&a, &b).unwrap()))
        });
        c.bench_function(&format!("decimal64_add({null_density})"), |bench| {
            bench.iter(|| hint::black_box(add(&a64, &b64).unwrap()))
        });
        c.bench_function(&format!("decimal64_subtract({null_density})"), |bench| {
            bench.iter(|| hint::black_box(sub(&a64, &b64).unwrap()))
        });
        c.bench_function(&format!("decimal32_add({null_density})"), |bench| {
            bench.iter(|| hint::black_box(add(&a32, &b32).unwrap()))
        });
        c.bench_function(&format!("decimal32_subtract({null_density})"), |bench| {
            bench.iter(|| hint::black_box(sub(&a32, &b32).unwrap()))
        });
        c.bench_function(&format!("decimal32_multiply({null_density})"), |bench| {
            bench.iter(|| hint::black_box(mul(&a32, &b32).unwrap()))
        });
        c.bench_function(&format!("decimal64_multiply({null_density})"), |bench| {
            bench.iter(|| hint::black_box(mul(&a64, &b64).unwrap()))
        });
        c.bench_function(&format!("decimal256_add({null_density})"), |bench| {
            bench.iter(|| hint::black_box(add(&a256, &b256).unwrap()))
        });
        c.bench_function(&format!("decimal256_multiply({null_density})"), |bench| {
            bench.iter(|| hint::black_box(mul(&a256, &b256).unwrap()))
        });
    }

    // Overflow in the last row, so the whole array is processed before the error.
    let mut values = decimal128(0., 2, 5).values().to_vec();
    values[BATCH_SIZE - 1] = i128::MAX;
    let overflow = PrimitiveArray::<Decimal128Type>::from_iter_values(values)
        .with_precision_and_scale(38, 2)
        .unwrap();
    let one = Scalar::new(
        PrimitiveArray::<Decimal128Type>::from_iter_values([1])
            .with_precision_and_scale(38, 2)
            .unwrap(),
    );
    c.bench_function("decimal128_add_overflow", |bench| {
        bench.iter(|| hint::black_box(add(&overflow, &one).unwrap_err()))
    });

    // Null slots hold `i128::MAX`, which overflows, but no valid row does.
    let a = decimal128(0.1, 2, 6);
    let values = (0..BATCH_SIZE).map(|i| if a.is_null(i) { i128::MAX } else { a.value(i) });
    let null_overflow = PrimitiveArray::<Decimal128Type>::new(values.collect(), a.nulls().cloned())
        .with_precision_and_scale(18, 2)
        .unwrap();
    let b = seeded_array::<Decimal128Type>(BATCH_SIZE, 0., 1..1_000_000, 7)
        .with_precision_and_scale(18, 2)
        .unwrap();
    c.bench_function("decimal128_add_null_slot_overflow", |bench| {
        bench.iter(|| hint::black_box(add(&null_overflow, &b).unwrap()))
    });
}

fn integer_benchmarks(c: &mut Criterion) {
    integer_benchmark::<Int8Type>(c, "int8", -10..10, -10..10);
    integer_benchmark::<Int16Type>(c, "int16", -100..100, -100..100);
    integer_benchmark::<Int32Type>(c, "int32", -1000..1000, -1000..1000);
    integer_benchmark::<Int64Type>(c, "int64", -1000..1000, -1000..1000);
    // The left operands are larger, so that subtraction doesn't overflow.
    integer_benchmark::<UInt32Type>(c, "uint32", 1000..2000, 0..1000);
    integer_benchmark::<UInt64Type>(c, "uint64", 1000..2000, 0..1000);
}

criterion_group!(
    benches,
    add_benchmark,
    integer_benchmarks,
    decimal_benchmark
);
criterion_main!(benches);
