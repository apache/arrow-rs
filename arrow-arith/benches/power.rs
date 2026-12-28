// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::hint::black_box;

use arrow_arith::arity::{binary, try_binary};
use arrow_arith::numeric::{pow, pow_wrapping};
use arrow_array::types::{Float16Type, Float32Type, Float64Type, Int32Type, Int64Type, UInt64Type};
use arrow_array::{ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, Datum, PrimitiveArray};
use arrow_buffer::{ArrowNativeType, NullBuffer};
use arrow_schema::ArrowError;
use criterion::measurement::WallTime;
use criterion::{BenchmarkGroup, Criterion, Throughput, criterion_group, criterion_main};
use num_traits::Float;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

const SIZE: usize = 8192;

type Kernel = fn(&dyn Datum, &dyn Datum) -> Result<ArrayRef, ArrowError>;

const KERNELS: [(&str, Kernel); 2] = [("pow", pow), ("pow_wrapping", pow_wrapping)];

fn with_half_nulls<T: ArrowPrimitiveType>(
    array: PrimitiveArray<T>,
    rng: &mut StdRng,
) -> [(&'static str, PrimitiveArray<T>); 2] {
    let nulls = NullBuffer::from_iter((0..SIZE).map(|_| rng.random_bool(0.5)));
    let with_nulls = PrimitiveArray::new(array.values().clone(), Some(nulls));
    [("no_nulls", array), ("half_nulls", with_nulls)]
}

fn bench_kernels(
    group: &mut BenchmarkGroup<'_, WallTime>,
    id: &str,
    base: &dyn Datum,
    exponent: &dyn Datum,
) {
    for (name, kernel) in KERNELS {
        group.bench_function(format!("{name}/{id}"), |b| {
            b.iter(|| kernel(black_box(base), black_box(exponent)).unwrap())
        });
    }
}

fn integer_benchmark<T: ArrowPrimitiveType>(c: &mut Criterion, name: &str) {
    let mut rng = StdRng::seed_from_u64(42);
    // 8^10 = 2^30, so no result overflows an `i32`
    let bases = PrimitiveArray::<T>::from_iter_values(
        (0..SIZE).map(|_| T::Native::usize_as(rng.random_range(1..=8))),
    );
    let exponents = PrimitiveArray::<T>::from_iter_values(
        (0..SIZE).map(|_| T::Native::usize_as(rng.random_range(0..=8))),
    );
    let mut group = c.benchmark_group(format!("power_{name}"));
    group.throughput(Throughput::Elements(SIZE as u64));
    for (nulls, bases) in with_half_nulls(bases, &mut rng) {
        for exp in [2_u32, 3, 10] {
            let id = format!("scalar_{exp}/{nulls}");
            let exponent = PrimitiveArray::<T>::new_scalar(T::Native::usize_as(exp as usize));
            bench_kernels(&mut group, &id, &bases, &exponent);
            group.bench_function(format!("baseline_try_unary/{id}"), |b| {
                b.iter(|| {
                    let exp = black_box(exp);
                    black_box(&bases)
                        .try_unary::<_, T, _>(|v| v.pow_checked(exp))
                        .unwrap()
                })
            });
            group.bench_function(format!("baseline_unary/{id}"), |b| {
                b.iter(|| {
                    let exp = black_box(exp);
                    black_box(&bases).unary::<_, T>(|v| v.pow_wrapping(exp))
                })
            });
        }

        let id = format!("array_0_to_8/{nulls}");
        bench_kernels(&mut group, &id, &bases, &exponents);
        group.bench_function(format!("baseline_try_binary/{id}"), |b| {
            b.iter(|| {
                try_binary::<_, _, _, T>(black_box(&bases), black_box(&exponents), |v, exp| {
                    v.pow_checked(exp.as_usize() as u32)
                })
                .unwrap()
            })
        });
        group.bench_function(format!("baseline_binary/{id}"), |b| {
            b.iter(|| {
                binary::<_, _, _, T>(black_box(&bases), black_box(&exponents), |v, exp| {
                    v.pow_wrapping(exp.as_usize() as u32)
                })
                .unwrap()
            })
        });
    }
    group.finish();
}

fn float_benchmark<T: ArrowPrimitiveType>(c: &mut Criterion, name: &str, scalars: &[f64])
where
    T::Native: Float,
{
    let native = |v: f64| num_traits::cast::<f64, T::Native>(v).unwrap();
    let mut rng = StdRng::seed_from_u64(42);
    // 2^10 = 1024, so no result overflows an `f16`
    let bases = PrimitiveArray::<T>::from_iter_values(
        (0..SIZE).map(|_| native(rng.random_range(0.5..2.0))),
    );
    let exponents = PrimitiveArray::<T>::from_iter_values(
        (0..SIZE).map(|_| native(f64::from(rng.random_range(0..=8)))),
    );
    let mut group = c.benchmark_group(format!("power_{name}"));
    group.throughput(Throughput::Elements(SIZE as u64));
    for (nulls, bases) in with_half_nulls(bases, &mut rng) {
        for &exp in scalars {
            let id = format!("scalar_{exp}/{nulls}");
            let exp = native(exp);
            bench_kernels(
                &mut group,
                &id,
                &bases,
                &PrimitiveArray::<T>::new_scalar(exp),
            );
            group.bench_function(format!("baseline_unary/{id}"), |b| {
                b.iter(|| {
                    let exp = black_box(exp);
                    black_box(&bases).unary::<_, T>(|v| v.powf(exp))
                })
            });
        }

        let id = format!("array_0_to_8/{nulls}");
        bench_kernels(&mut group, &id, &bases, &exponents);
        group.bench_function(format!("baseline_binary/{id}"), |b| {
            b.iter(|| {
                binary::<_, _, _, T>(black_box(&bases), black_box(&exponents), |v, exp| {
                    v.powf(exp)
                })
                .unwrap()
            })
        });
    }
    group.finish();
}

fn power(c: &mut Criterion) {
    integer_benchmark::<Int32Type>(c, "int32");
    integer_benchmark::<Int64Type>(c, "int64");
    integer_benchmark::<UInt64Type>(c, "uint64");
    float_benchmark::<Float16Type>(c, "float16", &[2.0, 3.0, 10.0]);
    float_benchmark::<Float32Type>(c, "float32", &[2.0, 3.0, 10.0]);
    float_benchmark::<Float64Type>(c, "float64", &[2.0, 3.0, 10.0, 0.5]);
}

criterion_group!(benches, power);
criterion_main!(benches);
