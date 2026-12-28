// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

#[macro_use]
extern crate criterion;
use criterion::Criterion;
use rand::RngExt;
use rand::distr::Uniform;
use std::hint;

use chrono::{DateTime, NaiveDate, NaiveDateTime};
use std::sync::Arc;

use arrow::array::*;
use arrow::buffer::NullBuffer;
use arrow::compute::{CastOptions, cast, cast_with_options};
use arrow::datatypes::*;
use arrow::util::bench_util::*;
use arrow::util::test_util::seedable_rng;

fn build_utf8_date_array(size: usize, with_nulls: bool) -> ArrayRef {
    use chrono::NaiveDate;

    // use random numbers to avoid spurious compiler optimizations wrt to branching
    let mut rng = seedable_rng();
    let mut builder = StringBuilder::new();
    let range = Uniform::new(0, 737776).unwrap();

    for _ in 0..size {
        if with_nulls && rng.random::<f32>() > 0.8 {
            builder.append_null();
        } else {
            let string = NaiveDate::from_num_days_from_ce_opt(rng.sample(range))
                .unwrap()
                .format("%Y-%m-%d")
                .to_string();
            builder.append_value(&string);
        }
    }
    Arc::new(builder.finish())
}

fn build_utf8_date_time_array(size: usize, with_nulls: bool) -> ArrayRef {
    // use random numbers to avoid spurious compiler optimizations wrt to branching
    let mut rng = seedable_rng();
    let mut builder = StringBuilder::new();
    let range = Uniform::new(0, 1608071414123).unwrap();

    for _ in 0..size {
        if with_nulls && rng.random::<f32>() > 0.8 {
            builder.append_null();
        } else {
            let string = DateTime::from_timestamp(rng.sample(range), 0)
                .unwrap()
                .format("%Y-%m-%dT%H:%M:%S")
                .to_string();
            builder.append_value(&string);
        }
    }
    Arc::new(builder.finish())
}

fn build_string_array(size: usize) -> ArrayRef {
    let mut builder = StringBuilder::new();
    for v in 0..size {
        match v % 3 {
            0 => builder.append_value("small"),
            1 => builder.append_value("larger string more than 12 bytes"),
            _ => builder.append_null(),
        }
    }
    Arc::new(builder.finish())
}

fn build_string_float_array(size: usize, null_density: f32) -> ArrayRef {
    let mut builder = StringBuilder::new();

    let mut rng = seedable_rng();

    for _ in 0..size {
        if rng.random::<f32>() < null_density {
            builder.append_null()
        } else {
            builder.append_value(
                rng.random_range(-1_000_000_000_f32..1_000_000_000_f32)
                    .to_string(),
            )
        }
    }
    Arc::new(builder.finish())
}

fn build_float64_array_for_cast_to_decimal(size: usize, null_density: f32) -> ArrayRef {
    Arc::new(create_primitive_array_range::<Float64Type>(
        size,
        null_density,
        -999_999_999f64..999_999_999f64,
    ))
}

// Float64 values in the Float16 range, of which `exact_share` are exact in Float32
fn build_float64_array_for_cast_to_float16(size: usize, exact_share: f64) -> ArrayRef {
    let mut rng = seedable_rng();
    let values = (0..size).map(|_| {
        let v = rng.random_range(-60_000f64..60_000f64);
        if rng.random::<f64>() < exact_share {
            v as f32 as f64
        } else {
            v
        }
    });
    Arc::new(Float64Array::from_iter_values(values))
}

macro_rules! build_array_with_samples {
    ($builder: ident, $size: ident, $null_density: expr, $samples: ident) => {{
        let mut rng = seedable_rng();
        for i in 0..$size {
            if rng.random::<f32>() < $null_density {
                $builder.append_null();
            } else {
                $builder.append_value($samples[i % $samples.len()])
            }
        }
        Arc::new($builder.finish())
    }};
}

/// `valid_overflow` is the share of valid values that `Int32` can't hold.
/// `null_overflow` puts such a value in every null slot.
fn build_int64_array_for_cast_to_int32(
    size: usize,
    null_density: f64,
    valid_overflow: f64,
    null_overflow: bool,
) -> ArrayRef {
    let mut rng = seedable_rng();
    let (values, valid): (Vec<i64>, Vec<bool>) = (0..size)
        .map(|_| {
            let valid = !rng.random_bool(null_density);
            let overflow = if valid {
                rng.random_bool(valid_overflow)
            } else {
                null_overflow
            };
            (
                if overflow {
                    i64::MAX
                } else {
                    rng.random_range(0..100)
                },
                valid,
            )
        })
        .unzip();
    let nulls = NullBuffer::from(valid);
    let nulls = (nulls.null_count() > 0).then_some(nulls);
    Arc::new(Int64Array::new(values.into(), nulls))
}

fn build_float64_array_invalid_items(size: usize, null_density: f32) -> ArrayRef {
    let mut builder = Float64Builder::with_capacity(size);
    let invalid_values = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY];

    build_array_with_samples!(builder, size, null_density, invalid_values)
}

// Builds a BinaryArray of `size` rows over `unique_count` distinct byte strings.
// `null_every` controls null density: Some(n) inserts a null every n rows, None means no nulls.
// Binary and Utf8 both route through pack_byte_to_dictionary, so binary covers both paths.
fn build_binary_array_for_dict_cast(
    size: usize,
    unique_count: usize,
    null_every: Option<usize>,
) -> ArrayRef {
    let values: Vec<Vec<u8>> = (0..unique_count)
        .map(|i| format!("value{i:08}").into_bytes())
        .collect();
    let mut builder = BinaryBuilder::with_capacity(size, size * 10);
    for i in 0..size {
        if null_every.is_some_and(|n| i % n == 0) {
            builder.append_null();
        } else {
            builder.append_value(&values[i % unique_count]);
        }
    }
    Arc::new(builder.finish())
}

fn build_dict_array(size: usize) -> ArrayRef {
    let values = StringArray::from_iter([
        Some("small"),
        Some("larger string more than 12 bytes"),
        None,
    ]);
    let keys = UInt64Array::from_iter((0..size as u64).map(|v| v % 3));

    Arc::new(DictionaryArray::new(keys, Arc::new(values)))
}

// Dictionary<UInt32, Dictionary<UInt32, Utf8>>: an inner dictionary of 4096
// entries over 64 moderately long distinct values, wrapped by `size` outer keys
// that index into it. Casting to Dictionary<UInt32, Utf8> flattens the two index
// layers; the old path unpacks (copies) the inner values, the fast path reuses
// them and only remaps indices.
fn build_nested_dict_array(size: usize) -> ArrayRef {
    let distinct: Vec<String> = (0..64)
        .map(|i| format!("a moderately long symbol name number {i:04}"))
        .collect();
    let inner_values = StringArray::from_iter(distinct.iter().map(|s| Some(s.as_str())));
    let inner_len = 4096u32;
    let distinct_len = inner_values.len() as u32;
    let inner_keys = UInt32Array::from_iter((0..inner_len).map(|v| v % distinct_len));
    let inner = DictionaryArray::new(inner_keys, Arc::new(inner_values));

    let outer_keys = UInt32Array::from_iter((0..size as u32).map(|v| v % inner_len));
    Arc::new(DictionaryArray::new(outer_keys, Arc::new(inner)))
}

// Keys for a `size` row dictionary, spread over `distinct` values so a cast has to touch
// the whole values buffer rather than a contiguous prefix of it.
fn dict_keys(size: usize, distinct: usize) -> UInt64Array {
    let mut rng = seedable_rng();
    let range = Uniform::new(0, distinct as u64).unwrap();
    UInt64Array::from_iter_values((0..size).map(|_| rng.sample(range)))
}

// `Dictionary<UInt64, Utf8>` of `size` rows over `distinct` values, alternating between
// values short enough to inline into a view and longer ones that reference the buffer.
//
// Different implementation paths may be taken based on the ratio of rows to distinct
// values.
fn build_string_dict_array(size: usize, distinct: usize) -> ArrayRef {
    let values = StringArray::from_iter_values((0..distinct).map(|i| {
        if i % 2 == 0 {
            format!("val {i}")
        } else {
            format!("dictionary value {i:07}")
        }
    }));

    Arc::new(DictionaryArray::new(
        dict_keys(size, distinct),
        Arc::new(values),
    ))
}

// cast array from specified primitive array type to desired data type
fn cast_array(array: &ArrayRef, to_type: DataType) {
    hint::black_box(cast(hint::black_box(array), hint::black_box(&to_type)).unwrap());
}

fn add_benchmark(c: &mut Criterion) {
    let i32_array: ArrayRef = Arc::new(create_primitive_array::<Int32Type>(512, 0.1));
    let i32_array_8192: ArrayRef = Arc::new(create_primitive_array::<Int32Type>(8192, 0.1));
    let bool_array: ArrayRef = Arc::new(create_boolean_array(8192, 0.1, 0.5));
    let bool_array_no_nulls: ArrayRef = Arc::new(create_boolean_array(8192, 0.0, 0.5));
    let i64_array: ArrayRef = Arc::new(create_primitive_array::<Int64Type>(512, 0.1));
    let i64_within_1e6 = create_primitive_array_range::<Int64Type>(512, 0.1, -1_000_000..1_000_000);
    let mut values: Vec<Option<i64>> = i64_within_1e6.iter().collect();
    *values.last_mut().unwrap() = Some(10_000_000_000_000_000);
    let i64_late_overflow = Arc::new(Int64Array::from(values)) as ArrayRef;
    let i64_within_1e6 = Arc::new(i64_within_1e6) as ArrayRef;
    let f32_array: ArrayRef = Arc::new(create_primitive_array::<Float32Type>(512, 0.1));
    let f32_utf8_array = cast(
        &create_primitive_array::<Float32Type>(512, 0.1),
        &DataType::Utf8,
    )
    .unwrap();
    let i32_utf8_array = cast(
        &create_primitive_array::<Int32Type>(512, 0.1),
        &DataType::Utf8,
    )
    .unwrap();

    let f64_array: ArrayRef = Arc::new(create_primitive_array::<Float64Type>(512, 0.1));
    let f64_exact_in_f32 = build_float64_array_for_cast_to_float16(8192, 1.0);
    let f64_inexact_in_f32 = build_float64_array_for_cast_to_float16(8192, 0.0);
    let f64_half_exact_in_f32 = build_float64_array_for_cast_to_float16(8192, 0.5);
    let date64_array: ArrayRef = Arc::new(create_primitive_array::<Date64Type>(512, 0.1));
    let date32_array: ArrayRef = Arc::new(create_primitive_array::<Date32Type>(512, 0.1));
    let time32s_array: ArrayRef = Arc::new(create_primitive_array::<Time32SecondType>(512, 0.1));
    let time64ns_array: ArrayRef =
        Arc::new(create_primitive_array::<Time64NanosecondType>(512, 0.1));
    let time_ns_array: ArrayRef =
        Arc::new(create_primitive_array::<TimestampNanosecondType>(512, 0.1));
    let time_ms_array: ArrayRef =
        Arc::new(create_primitive_array::<TimestampMillisecondType>(512, 0.1));
    let utf8_date_array = build_utf8_date_array(512, true);
    let utf8_date_time_array = build_utf8_date_time_array(512, true);

    let decimal128_array: ArrayRef = Arc::new(create_decimal128_array(8_000, 10, 3));
    // Values below 10^4, inside the Float16 range
    let decimal128_for_f16: ArrayRef = Arc::new(create_decimal128_array(8192, 10, 5));
    // Integers in [2048, 4096), where Float16 values are 2 apart, so the odd half are
    // Float16 midpoints
    let i64_f16_midpoints = create_primitive_array_range::<Int64Type>(8192, 0.0, 2048..4096);
    let decimal128_f16_midpoints = cast(&i64_f16_midpoints, &DataType::Decimal128(10, 0)).unwrap();
    let utf8_f16_midpoints = cast(&i64_f16_midpoints, &DataType::Utf8).unwrap();
    // Integers below 2048, which Float16 holds exactly: none is a midpoint, but
    // all have as few significant bits as one
    let i64_f16_exact = create_primitive_array_range::<Int64Type>(8192, 0.0, 0..2048);
    let decimal128_f16_exact = cast(&i64_f16_exact, &DataType::Decimal128(10, 0)).unwrap();
    let utf8_f16_exact = cast(&i64_f16_exact, &DataType::Utf8).unwrap();
    let decimal256_array: ArrayRef = Arc::new(create_decimal256_array(8_000, 50, 3));
    // Downscaling rounds on the sign of each value and on its remainder. These inputs
    // have random signs, or remainders that are always zero.
    let mixed_sign =
        create_primitive_array_range::<Int64Type>(8_000, 0.0, -1_000_000_000..1_000_000_000);
    let small = create_primitive_array_range::<Int64Type>(8_000, 0.0, 0..100_000);
    let decimal128 = |array: &Int64Array, mul: i64| -> ArrayRef {
        let array = array.unary::<_, Decimal128Type>(|v| (v * mul) as i128);
        Arc::new(array.with_precision_and_scale(10, 3).unwrap())
    };
    let decimal256 = |array: &Int64Array, mul: i64| -> ArrayRef {
        let array = array.unary::<_, Decimal256Type>(|v| i256::from_i128((v * mul) as i128));
        Arc::new(array.with_precision_and_scale(50, 3).unwrap())
    };
    let decimal128_mixed_sign = decimal128(&mixed_sign, 1);
    let decimal256_mixed_sign = decimal256(&mixed_sign, 1);
    // Multiples of 10^4 and 10, the divisors of the two downscales below
    let decimal128_zero_remainder = decimal128(&small, 10_000);
    let decimal256_zero_remainder = decimal256(&small, 10);
    // Unscaled values below 2^24, which cast to `Float32` by one division
    let below_2_24 = create_primitive_array_range::<Int64Type>(8_000, 0.0, -16_777_215..16_777_216);
    let decimal128_below_2_24 = decimal128(&below_2_24, 1);
    let decimal256_below_2_24 = decimal256(&below_2_24, 1);
    let string_array = build_string_array(512);
    let wide_string_array = cast(&string_array, &DataType::LargeUtf8).unwrap();

    let binary_low_card = build_binary_array_for_dict_cast(10_000, 25, Some(20));
    let binary_med_card = build_binary_array_for_dict_cast(10_000, 500, Some(20));
    let binary_high_card = build_binary_array_for_dict_cast(10_000, 2_500, Some(20));
    let binary_low_card_no_nulls = build_binary_array_for_dict_cast(10_000, 25, None);
    let binary_med_card_no_nulls = build_binary_array_for_dict_cast(10_000, 500, None);
    let binary_high_card_no_nulls = build_binary_array_for_dict_cast(10_000, 2_500, None);

    let dict_array = build_dict_array(10_000);
    let nested_dict_array = build_nested_dict_array(10_000);
    let string_view_array = cast(&dict_array, &DataType::Utf8View).unwrap();
    let binary_view_array = cast(&string_view_array, &DataType::BinaryView).unwrap();

    // the dictionary is far larger than the array is long, as after a selective filter.
    // `dict_array` above is the opposite shape, many rows over few dictionary values.
    let sparse_dict_array = build_string_dict_array(1_024, 32_768);
    let sparse_binary_dict_array = cast(
        &sparse_dict_array,
        &DataType::Dictionary(Box::new(DataType::UInt64), Box::new(DataType::Binary)),
    )
    .unwrap();

    let string_float_array_normal = build_string_float_array(5_000, 0.1);
    let float64_array_cast_to_decimal = build_float64_array_for_cast_to_decimal(8_000, 0.1);
    let invalid_float64_array_to_decimal = build_float64_array_invalid_items(8_000, 0.1);

    c.bench_function("cast int32 to int32 512", |b| {
        b.iter(|| cast_array(&i32_array, DataType::Int32))
    });
    c.bench_function("cast int32 to uint32 512", |b| {
        b.iter(|| cast_array(&i32_array, DataType::UInt32))
    });
    c.bench_function("cast int32 to float32 512", |b| {
        b.iter(|| cast_array(&i32_array, DataType::Float32))
    });
    c.bench_function("cast int32 to float64 512", |b| {
        b.iter(|| cast_array(&i32_array, DataType::Float64))
    });
    c.bench_function("cast int32 to int64 512", |b| {
        b.iter(|| cast_array(&i32_array, DataType::Int64))
    });
    c.bench_function("cast int32 to bool 8192", |b| {
        b.iter(|| cast_array(&i32_array_8192, DataType::Boolean))
    });
    c.bench_function("cast bool to int32 8192", |b| {
        b.iter(|| cast_array(&bool_array, DataType::Int32))
    });
    c.bench_function("cast bool to string 8192", |b| {
        b.iter(|| cast_array(&bool_array, DataType::Utf8))
    });
    c.bench_function("cast bool to string no nulls 8192", |b| {
        b.iter(|| cast_array(&bool_array_no_nulls, DataType::Utf8))
    });
    c.bench_function("cast bool to string view 8192", |b| {
        b.iter(|| cast_array(&bool_array, DataType::Utf8View))
    });
    c.bench_function("cast bool to string view no nulls 8192", |b| {
        b.iter(|| cast_array(&bool_array_no_nulls, DataType::Utf8View))
    });
    c.bench_function("cast float32 to int32 512", |b| {
        b.iter(|| cast_array(&f32_array, DataType::Int32))
    });
    c.bench_function("cast float64 to float32 512", |b| {
        b.iter(|| cast_array(&f64_array, DataType::Float32))
    });
    c.bench_function("cast float64 exact in float32 to float16 8192", |b| {
        b.iter(|| cast_array(&f64_exact_in_f32, DataType::Float16))
    });
    c.bench_function("cast float64 inexact in float32 to float16 8192", |b| {
        b.iter(|| cast_array(&f64_inexact_in_f32, DataType::Float16))
    });
    c.bench_function("cast float64 half exact in float32 to float16 8192", |b| {
        b.iter(|| cast_array(&f64_half_exact_in_f32, DataType::Float16))
    });
    c.bench_function("cast float64 to uint64 512", |b| {
        b.iter(|| cast_array(&f64_array, DataType::UInt64))
    });
    c.bench_function("cast int64 to int32 512", |b| {
        b.iter(|| cast_array(&i64_array, DataType::Int32))
    });
    c.bench_function("cast int64 to decimal32(9, 0) 512", |b| {
        b.iter(|| cast_array(&i64_array, DataType::Decimal32(9, 0)))
    });
    c.bench_function("cast int64 to decimal32(9, -1) 512", |b| {
        b.iter(|| cast_array(&i64_array, DataType::Decimal32(9, -1)))
    });
    c.bench_function("cast int64 to decimal128(38, 10) 512", |b| {
        b.iter(|| cast_array(&i64_array, DataType::Decimal128(38, 10)))
    });
    c.bench_function("cast int64 within 1e6 to decimal128(18, 2) 512", |b| {
        b.iter(|| cast_array(&i64_within_1e6, DataType::Decimal128(18, 2)))
    });
    c.bench_function(
        "cast int64 within 1e6 late overflow to decimal128(18, 2) 512",
        |b| b.iter(|| cast_array(&i64_late_overflow, DataType::Decimal128(18, 2))),
    );
    c.bench_function("cast date64 to date32 512", |b| {
        b.iter(|| cast_array(&date64_array, DataType::Date32))
    });
    c.bench_function("cast date32 to date64 512", |b| {
        b.iter(|| cast_array(&date32_array, DataType::Date64))
    });
    c.bench_function("cast time32s to time32ms 512", |b| {
        b.iter(|| cast_array(&time32s_array, DataType::Time32(TimeUnit::Millisecond)))
    });
    c.bench_function("cast time32s to time64us 512", |b| {
        b.iter(|| cast_array(&time32s_array, DataType::Time64(TimeUnit::Microsecond)))
    });
    c.bench_function("cast time64ns to time32s 512", |b| {
        b.iter(|| cast_array(&time64ns_array, DataType::Time32(TimeUnit::Second)))
    });
    c.bench_function("cast timestamp_ns to timestamp_s 512", |b| {
        b.iter(|| {
            cast_array(
                &time_ns_array,
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )
        })
    });
    c.bench_function("cast timestamp_ms to timestamp_ns 512", |b| {
        b.iter(|| {
            cast_array(
                &time_ms_array,
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )
        })
    });
    c.bench_function("cast utf8 to f32", |b| {
        b.iter(|| cast_array(&f32_utf8_array, DataType::Float32))
    });
    c.bench_function("cast utf8 to f16", |b| {
        b.iter(|| cast_array(&f32_utf8_array, DataType::Float16))
    });
    c.bench_function("cast utf8 integers in 2048..4096 to f16 8192", |b| {
        b.iter(|| cast_array(&utf8_f16_midpoints, DataType::Float16))
    });
    c.bench_function("cast utf8 integers in 0..2048 to f16 8192", |b| {
        b.iter(|| cast_array(&utf8_f16_exact, DataType::Float16))
    });
    c.bench_function("cast utf8 to i32", |b| {
        b.iter(|| cast_array(&i32_utf8_array, DataType::Int32))
    });
    c.bench_function("cast i64 to string 512", |b| {
        b.iter(|| cast_array(&i64_array, DataType::Utf8))
    });
    c.bench_function("cast f32 to string 512", |b| {
        b.iter(|| cast_array(&f32_array, DataType::Utf8))
    });
    c.bench_function("cast f64 to string 512", |b| {
        b.iter(|| cast_array(&f64_array, DataType::Utf8))
    });
    c.bench_function("cast timestamp_ms to i64 512", |b| {
        b.iter(|| cast_array(&time_ms_array, DataType::Int64))
    });
    c.bench_function("cast i64 to timestamp_ns 512", |b| {
        b.iter(|| cast_array(&i64_array, DataType::Timestamp(TimeUnit::Nanosecond, None)))
    });
    c.bench_function("cast i64 to duration_ns 512", |b| {
        b.iter(|| cast_array(&i64_array, DataType::Duration(TimeUnit::Nanosecond)))
    });
    c.bench_function("cast utf8 to date32 512", |b| {
        b.iter(|| cast_array(&utf8_date_array, DataType::Date32))
    });
    c.bench_function("cast utf8 to date64 512", |b| {
        b.iter(|| cast_array(&utf8_date_time_array, DataType::Date64))
    });

    c.bench_function("cast decimal128(10, 5) to float16 8192", |b| {
        b.iter(|| cast_array(&decimal128_for_f16, DataType::Float16))
    });
    c.bench_function(
        "cast decimal128(10, 0) in 2048..4096 to float16 8192",
        |b| b.iter(|| cast_array(&decimal128_f16_midpoints, DataType::Float16)),
    );
    c.bench_function("cast decimal128(10, 0) in 0..2048 to float16 8192", |b| {
        b.iter(|| cast_array(&decimal128_f16_exact, DataType::Float16))
    });
    c.bench_function("cast decimal128 to decimal128 512", |b| {
        b.iter(|| cast_array(&decimal128_array, DataType::Decimal128(30, 5)))
    });
    c.bench_function("cast decimal128 to decimal128 512 lower precision", |b| {
        b.iter(|| cast_array(&decimal128_array, DataType::Decimal128(6, 5)))
    });
    c.bench_function("cast decimal128 to decimal256 512", |b| {
        b.iter(|| cast_array(&decimal128_array, DataType::Decimal256(50, 5)))
    });
    c.bench_function("cast decimal256 to decimal128 512", |b| {
        b.iter(|| cast_array(&decimal256_array, DataType::Decimal128(38, 2)))
    });
    c.bench_function("cast decimal256 to decimal128 512 mixed sign", |b| {
        b.iter(|| cast_array(&decimal256_mixed_sign, DataType::Decimal128(38, 2)))
    });
    c.bench_function("cast decimal256 to decimal128 512 zero remainder", |b| {
        b.iter(|| cast_array(&decimal256_zero_remainder, DataType::Decimal128(38, 2)))
    });
    c.bench_function("cast decimal256 to decimal256 512", |b| {
        b.iter(|| cast_array(&decimal256_array, DataType::Decimal256(50, 5)))
    });

    c.bench_function("cast decimal128 to decimal128 512 with same scale", |b| {
        b.iter(|| cast_array(&decimal128_array, DataType::Decimal128(30, 3)))
    });

    c.bench_function(
        "cast decimal128 to decimal128 512 with lower scale (infallible)",
        |b| b.iter(|| cast_array(&decimal128_array, DataType::Decimal128(7, -1))),
    );
    c.bench_function(
        "cast decimal128 to decimal128 512 with lower scale (infallible) mixed sign",
        |b| b.iter(|| cast_array(&decimal128_mixed_sign, DataType::Decimal128(7, -1))),
    );
    c.bench_function(
        "cast decimal128 to decimal128 512 with lower scale (infallible) zero remainder",
        |b| b.iter(|| cast_array(&decimal128_zero_remainder, DataType::Decimal128(7, -1))),
    );

    c.bench_function("cast decimal256 to decimal256 512 with same scale", |b| {
        b.iter(|| cast_array(&decimal256_array, DataType::Decimal256(60, 3)))
    });
    c.bench_function("cast dict to string view", |b| {
        b.iter(|| cast_array(&dict_array, DataType::Utf8View))
    });
    c.bench_function("cast dict to string view (sparse)", |b| {
        b.iter(|| cast_array(&sparse_dict_array, DataType::Utf8View))
    });
    c.bench_function("cast binary dict to string view (sparse)", |b| {
        b.iter(|| cast_array(&sparse_binary_dict_array, DataType::Utf8View))
    });
    c.bench_function("cast nested dict to dict", |b| {
        b.iter(|| {
            cast_array(
                &nested_dict_array,
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
            )
        })
    });
    c.bench_function("cast binary to dict low cardinality", |b| {
        b.iter(|| {
            cast_array(
                &binary_low_card,
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary)),
            )
        })
    });
    c.bench_function("cast binary to dict medium cardinality", |b| {
        b.iter(|| {
            cast_array(
                &binary_med_card,
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary)),
            )
        })
    });
    c.bench_function("cast binary to dict high cardinality", |b| {
        b.iter(|| {
            cast_array(
                &binary_high_card,
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary)),
            )
        })
    });
    c.bench_function("cast binary to dict low cardinality no nulls", |b| {
        b.iter(|| {
            cast_array(
                &binary_low_card_no_nulls,
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary)),
            )
        })
    });
    c.bench_function("cast binary to dict medium cardinality no nulls", |b| {
        b.iter(|| {
            cast_array(
                &binary_med_card_no_nulls,
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary)),
            )
        })
    });
    c.bench_function("cast binary to dict high cardinality no nulls", |b| {
        b.iter(|| {
            cast_array(
                &binary_high_card_no_nulls,
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary)),
            )
        })
    });
    c.bench_function("cast string view to dict", |b| {
        b.iter(|| {
            cast_array(
                &string_view_array,
                DataType::Dictionary(Box::new(DataType::UInt64), Box::new(DataType::Utf8)),
            )
        })
    });
    c.bench_function("cast string view to string", |b| {
        b.iter(|| cast_array(&string_view_array, DataType::Utf8))
    });
    c.bench_function("cast string view to wide string", |b| {
        b.iter(|| cast_array(&string_view_array, DataType::LargeUtf8))
    });
    c.bench_function("cast binary view to string", |b| {
        b.iter(|| cast_array(&binary_view_array, DataType::Utf8))
    });
    c.bench_function("cast binary view to wide string", |b| {
        b.iter(|| cast_array(&binary_view_array, DataType::LargeUtf8))
    });
    c.bench_function("cast string to binary view 512", |b| {
        b.iter(|| cast_array(&string_array, DataType::BinaryView))
    });
    c.bench_function("cast wide string to binary view 512", |b| {
        b.iter(|| cast_array(&wide_string_array, DataType::BinaryView))
    });
    c.bench_function("cast string view to binary view", |b| {
        b.iter(|| cast_array(&string_view_array, DataType::BinaryView))
    });
    c.bench_function("cast binary view to string view", |b| {
        b.iter(|| cast_array(&binary_view_array, DataType::Utf8View))
    });

    macro_rules! benchmark_cast {
        ($name: expr, $input_array: ident, $target_type: expr) => {
            c.bench_function(stringify!($name), |b| {
                b.iter(|| cast_array(&$input_array, $target_type))
            });
        };
    }

    // cast string with normal items to decimals
    benchmark_cast!(
        "cast string to decimal128(38, 3)",
        string_float_array_normal,
        DataType::Decimal128(38, 3)
    );
    benchmark_cast!(
        "cast string to decimal256(76, 3)",
        string_float_array_normal,
        DataType::Decimal256(76, 3)
    );

    // cast float64 to decimals
    benchmark_cast!(
        "cast float64 to decimal128(32, 3)",
        float64_array_cast_to_decimal,
        DataType::Decimal128(32, 3)
    );

    // cast invalid float64 to decimals
    benchmark_cast!(
        "cast invalid float64 to to decimal128(32, 3)",
        invalid_float64_array_to_decimal,
        DataType::Decimal128(32, 3)
    );

    // cast decimals to float/integers
    benchmark_cast!(
        "cast decimal128 to float64",
        decimal128_array,
        DataType::Float64
    );
    benchmark_cast!(
        "cast decimal128 below 2^24 to float32",
        decimal128_below_2_24,
        DataType::Float32
    );
    benchmark_cast!("cast decimal128 to int8", decimal128_array, DataType::Int8);
    benchmark_cast!(
        "cast decimal128 to int64",
        decimal128_array,
        DataType::Int64
    );

    benchmark_cast!(
        "cast decimal256 to float64",
        decimal256_array,
        DataType::Float64
    );
    benchmark_cast!(
        "cast decimal256 below 2^24 to float32",
        decimal256_below_2_24,
        DataType::Float32
    );
    benchmark_cast!(
        "cast decimal256 to int64",
        decimal256_array,
        DataType::Int64
    );

    c.bench_function("cast string single run to ree<int32>", |b| {
        let source_array = StringArray::from(vec!["a"; 8192]);
        let array_ref = Arc::new(source_array) as ArrayRef;
        let target_type = DataType::RunEndEncoded(
            Arc::new(Field::new(
                Field::REE_RUN_ENDS_FIELD_DEFAULT_NAME,
                DataType::Int32,
                false,
            )),
            Arc::new(Field::new(
                Field::REE_VALUES_FIELD_DEFAULT_NAME,
                DataType::Utf8,
                true,
            )),
        );
        b.iter(|| cast(&array_ref, &target_type).unwrap());
    });

    c.bench_function("cast runs of 10 string to ree<int32>", |b| {
        let source_array: Int32Array = (0..8192).map(|i| i / 10).collect();
        let array_ref = Arc::new(source_array) as ArrayRef;
        let target_type = DataType::RunEndEncoded(
            Arc::new(Field::new(
                Field::REE_RUN_ENDS_FIELD_DEFAULT_NAME,
                DataType::Int32,
                false,
            )),
            Arc::new(Field::new(
                Field::REE_VALUES_FIELD_DEFAULT_NAME,
                DataType::Int32,
                true,
            )),
        );
        b.iter(|| cast(&array_ref, &target_type).unwrap());
    });

    c.bench_function("cast runs of 1000 int32s to ree<int32>", |b| {
        let source_array: Int32Array = (0..8192).map(|i| i / 1000).collect();
        let array_ref = Arc::new(source_array) as ArrayRef;
        let target_type = DataType::RunEndEncoded(
            Arc::new(Field::new(
                Field::REE_RUN_ENDS_FIELD_DEFAULT_NAME,
                DataType::Int32,
                false,
            )),
            Arc::new(Field::new(
                Field::REE_VALUES_FIELD_DEFAULT_NAME,
                DataType::Int32,
                true,
            )),
        );
        b.iter(|| cast(&array_ref, &target_type).unwrap());
    });

    c.bench_function("cast no runs of int32s to ree<int32>", |b| {
        let source_array: Int32Array = (0..8192).collect();
        let array_ref = Arc::new(source_array) as ArrayRef;
        let target_type = DataType::RunEndEncoded(
            Arc::new(Field::new(
                Field::REE_RUN_ENDS_FIELD_DEFAULT_NAME,
                DataType::Int32,
                false,
            )),
            Arc::new(Field::new(
                Field::REE_VALUES_FIELD_DEFAULT_NAME,
                DataType::Int32,
                true,
            )),
        );
        b.iter(|| cast(&array_ref, &target_type).unwrap());
    });

    c.bench_function("cast date to string", |b| {
        // the min and max of the date32 type
        let range = NaiveDate::MIN.to_epoch_days()..NaiveDate::MAX.to_epoch_days();
        let date32_array: PrimitiveArray<Date32Type> =
            create_primitive_array_range::<Date32Type>(8192, 0.1, range);
        let target_type = DataType::Utf8;
        b.iter(|| cast(&date32_array, &target_type).unwrap());
    });
    c.bench_function("cast time64 to string", |b| {
        let time64_array: PrimitiveArray<Time64MicrosecondType> =
            create_primitive_array_range::<Time64MicrosecondType>(8192, 0.1, 0..86400000000);
        let target_type = DataType::Utf8;
        b.iter(|| cast(&time64_array, &target_type).unwrap());
    });
    c.bench_function("cast micro timestamp to string", |b| {
        let range = NaiveDateTime::MIN.and_utc().timestamp_micros()
            ..NaiveDateTime::MAX.and_utc().timestamp_micros();
        let timestamp_micro_array: PrimitiveArray<TimestampMicrosecondType> =
            create_primitive_array_range::<TimestampMicrosecondType>(8192, 0.1, range);
        let target_type = DataType::Utf8;
        b.iter(|| cast(&timestamp_micro_array, &target_type).unwrap());
    });
    c.bench_function("cast micro timestamp with timezone to string", |b| {
        let range = NaiveDateTime::MIN.and_utc().timestamp_micros()
            ..NaiveDateTime::MAX.and_utc().timestamp_micros();
        let timestamp_micro_utc_array =
            create_primitive_array_range::<TimestampMicrosecondType>(8192, 0.1, range)
                .with_timezone("+08:00");
        let target_type = DataType::Utf8;
        b.iter(|| cast(&timestamp_micro_utc_array, &target_type).unwrap());
    });

    const ROWS: usize = 8192;
    let mut bench = |name: &str, input: ArrayRef, target: DataType, modes: &[bool]| {
        for &safe in modes {
            let options = CastOptions {
                safe,
                ..Default::default()
            };
            let mode = if safe { "safe" } else { "strict" };
            c.bench_function(&format!("{name} {mode}"), |b| {
                b.iter(|| {
                    cast_with_options(
                        hint::black_box(input.as_ref()),
                        hint::black_box(&target),
                        &options,
                    )
                    .unwrap()
                })
            });
        }
    };

    // Integer casts that can fail, from 8:1 to 1:8 in source to target width.
    macro_rules! small_integers {
        ($t:ty) => {
            Arc::new(create_primitive_array_range::<$t>(ROWS, 0.0, 0..100))
        };
    }
    let pairs: [(ArrayRef, DataType); 13] = [
        (small_integers!(Int64Type), DataType::Int8),
        (small_integers!(Int64Type), DataType::Int16),
        (small_integers!(Int64Type), DataType::Int32),
        (small_integers!(Int64Type), DataType::UInt64),
        (small_integers!(UInt64Type), DataType::Int32),
        (small_integers!(Int32Type), DataType::Int8),
        (small_integers!(Int32Type), DataType::Int16),
        (small_integers!(Int32Type), DataType::UInt32),
        (small_integers!(Int16Type), DataType::Int8),
        (small_integers!(Int8Type), DataType::UInt16),
        (small_integers!(Int8Type), DataType::UInt32),
        (small_integers!(Int8Type), DataType::UInt64),
        (small_integers!(UInt8Type), DataType::Int8),
    ];
    for (input, target) in pairs {
        let name = format!("cast {} to {target} 8192 fits", input.data_type()).to_lowercase();
        bench(&name, input, target, &[true, false]);
    }
    for (name, null_density, valid_overflow, null_overflow) in [
        ("fits 10% nulls", 0.1, 0.0, false),
        ("fits 99% nulls", 0.99, 0.0, false),
        ("null slot overflow", 0.1, 0.0, true),
        ("1% overflow", 0.0, 0.01, false),
        ("all null", 1.0, 0.0, false),
    ] {
        let input =
            build_int64_array_for_cast_to_int32(ROWS, null_density, valid_overflow, null_overflow);
        // A strict cast of a valid value that overflows fails.
        let modes: &[bool] = if valid_overflow > 0.0 {
            &[true]
        } else {
            &[true, false]
        };
        bench(
            &format!("cast int64 to int32 8192 {name}"),
            input,
            DataType::Int32,
            modes,
        );
    }
    // The cast switches to a kernel that visits only the valid slots at a null
    // density in this range. The break-even point depends on the types.
    for percent in [50, 60, 70, 80, 90] {
        let nulls = percent as f32 / 100.0;
        let int64 = |rows| create_primitive_array_range::<Int64Type>(rows, nulls, 0..100);
        let int32 = create_primitive_array_range::<Int32Type>(ROWS, nulls, 0..100);
        let casts: [(ArrayRef, DataType); 4] = [
            (Arc::new(int64(1024)), DataType::Int32),
            (Arc::new(int64(ROWS)), DataType::Int32),
            (Arc::new(int64(ROWS)), DataType::Int16),
            (Arc::new(int32), DataType::Int16),
        ];
        for (input, target) in casts {
            let (from, rows) = (input.data_type(), input.len());
            let name =
                format!("cast {from} to {target} {rows} fits {percent}% nulls").to_lowercase();
            bench(&name, input, target, &[true, false]);
        }
    }

    // Float to integer casts.
    let float64 = |nulls| create_primitive_array_range::<Float64Type>(ROWS, nulls, 0.0..100.0);
    let float32 = |nulls| create_primitive_array_range::<Float32Type>(ROWS, nulls, 0.0..100.0);
    let pairs: [(ArrayRef, DataType); 8] = [
        (Arc::new(float64(0.0)), DataType::Int8),
        (Arc::new(float64(0.0)), DataType::Int16),
        (Arc::new(float64(0.0)), DataType::Int32),
        (Arc::new(float64(0.0)), DataType::Int64),
        (Arc::new(float64(0.0)), DataType::UInt64),
        (Arc::new(float32(0.0)), DataType::UInt8),
        (Arc::new(float32(0.0)), DataType::Int32),
        (Arc::new(float32(0.0)), DataType::Int64),
    ];
    for (input, target) in pairs {
        let name = format!("cast {} to {target} 8192 fits", input.data_type()).to_lowercase();
        bench(&name, input, target, &[true, false]);
    }
    let with_nulls = float64(0.1);
    let nan_in_null_slots = Float64Array::new(
        with_nulls.iter().map(|v| v.unwrap_or(f64::NAN)).collect(),
        with_nulls.nulls().cloned(),
    );
    // From 2^52 up, a `Float64` holds no fraction.
    let integral = 2f64.powi(52)..2f64.powi(62);
    let integral = create_primitive_array_range::<Float64Type>(ROWS, 0.0, integral);
    // A strict cast of a valid NaN fails.
    let cases: [(&str, Float64Array, &[bool]); 6] = [
        ("fits 10% nulls", with_nulls, &[true, false]),
        ("fits 99% nulls", float64(0.99), &[true, false]),
        ("all null", float64(1.0), &[true, false]),
        ("null slot nan", nan_in_null_slots, &[true, false]),
        ("1% nan", create_f64_array(ROWS, 0.01), &[true]),
        ("fits from 2^52", integral, &[true, false]),
    ];
    for (name, input, modes) in cases {
        let name = format!("cast float64 to int64 8192 {name}");
        bench(&name, Arc::new(input), DataType::Int64, modes);
    }
    for percent in [50, 60, 70, 80, 90] {
        let nulls = percent as f32 / 100.0;
        let casts: [(ArrayRef, DataType); 3] = [
            (Arc::new(float64(nulls)), DataType::Int64),
            (Arc::new(float64(nulls)), DataType::Int32),
            (Arc::new(float32(nulls)), DataType::Int32),
        ];
        for (input, target) in casts {
            let from = input.data_type();
            let name = format!("cast {from} to {target} 8192 fits {percent}% nulls").to_lowercase();
            bench(&name, input, target, &[true, false]);
        }
    }

    // Choose fixtures for distinct conversion paths, rather than every type pair.
    let int32: ArrayRef = Arc::new(create_primitive_array_range::<Int32Type>(
        ROWS,
        0.1,
        -1_000_000..1_000_000,
    ));
    let int64: ArrayRef = Arc::new(create_primitive_array_range::<Int64Type>(
        ROWS,
        0.1,
        10..1_000_000,
    ));
    let uint64: ArrayRef = Arc::new(create_primitive_array_range::<UInt64Type>(
        ROWS,
        0.1,
        10..1_000_000,
    ));
    for (name, input, target) in [
        (
            "cast int32 to decimal32(9, 0) 8192 valid",
            int32,
            DataType::Decimal32(9, 0),
        ),
        (
            "cast int64 to decimal128(38, 2) 8192 valid",
            int64.clone(),
            DataType::Decimal128(38, 2),
        ),
    ] {
        bench(name, input, target, &[true, false]);
    }
    bench(
        "cast uint64 to decimal256(76, -1) 8192 scale down",
        uint64,
        DataType::Decimal256(76, -1),
        &[true],
    );
    bench(
        "cast int64 to decimal32(9, -20) 8192 all zero",
        int64,
        DataType::Decimal32(9, -20),
        &[true],
    );
    let overflow: ArrayRef = Arc::new(create_primitive_array_range::<Int32Type>(
        ROWS,
        0.1,
        100_000_000..1_000_000_000,
    ));
    bench(
        "cast int32 to decimal32(8, 0) 8192 precision overflow",
        overflow,
        DataType::Decimal32(8, 0),
        &[true],
    );
    let wide: ArrayRef = Arc::new(Int64Array::from_iter(
        (0..ROWS).map(|i| (i % 10 != 0).then_some(5_000_000_000 + i as i64)),
    ));
    bench(
        "cast int64 to decimal32(9, -1) 8192 scale before narrowing",
        wide,
        DataType::Decimal32(9, -1),
        &[true],
    );

    // Choose distinct conversion paths, not every source/destination pair.
    let float32: ArrayRef = Arc::new(create_primitive_array_range::<Float32Type>(
        ROWS,
        0.1,
        -9999.0..9999.0,
    ));
    bench(
        "cast float32 to decimal32(7, 2) 8192 valid",
        float32,
        DataType::Decimal32(7, 2),
        &[true, false],
    );
    let float64: ArrayRef = Arc::new(create_primitive_array_range::<Float64Type>(
        ROWS,
        0.1,
        -9999.0..9999.0,
    ));
    // Safe Float64 -> Decimal128 and non-finite inputs are already covered above.
    bench(
        "cast float64 to decimal128(20, 3) 8192 valid",
        float64.clone(),
        DataType::Decimal128(20, 3),
        &[false],
    );
    // Decimal256 uses a separate float-to-i256 conversion implementation.
    bench(
        "cast float64 to decimal256(40, -2) 8192 scale down",
        float64,
        DataType::Decimal256(40, -2),
        &[true],
    );
    // Direct and rounding-induced overflow share the precision-failure path.
    // The existing non-finite benchmark already covers native conversion failure.
    let samples = [1000.0, -1000.0, 999.75, -999.75];
    let mut builder = Float64Builder::with_capacity(ROWS);
    let overflow = build_array_with_samples!(builder, ROWS, 0.1, samples);
    bench(
        "cast float64 to decimal64(3, 0) 8192 precision overflow",
        overflow,
        DataType::Decimal64(3, 0),
        &[true],
    );
}

criterion_group!(benches, add_benchmark);
criterion_main!(benches);
