// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

#[macro_use]
extern crate criterion;

use arrow::compute::kernels::cmp::*;
use arrow::util::bench_util::*;
use arrow::util::test_util::seedable_rng;
use arrow::{array::*, datatypes::Float32Type, datatypes::Int32Type};
use arrow_buffer::IntervalMonthDayNano;
use arrow_string::like::*;
use arrow_string::regexp::regexp_is_match_scalar;
use criterion::{Criterion, Throughput};
use rand::RngExt;
use rand::rngs::StdRng;
use std::hint;
use std::sync::Arc;

const SIZE: usize = 65536;

fn bench_like_utf8_scalar(arr_a: &StringArray, value_b: &str) {
    like(arr_a, &StringArray::new_scalar(value_b)).unwrap();
}

fn bench_like_utf8view_scalar(arr_a: &StringViewArray, value_b: &str) {
    like(arr_a, &StringViewArray::new_scalar(value_b)).unwrap();
}

fn bench_nlike_utf8_scalar(arr_a: &StringArray, value_b: &str) {
    nlike(arr_a, &StringArray::new_scalar(value_b)).unwrap();
}

fn bench_ilike_utf8_scalar(arr_a: &StringArray, value_b: &str) {
    ilike(arr_a, &StringArray::new_scalar(value_b)).unwrap();
}

fn bench_nilike_utf8_scalar(arr_a: &StringArray, value_b: &str) {
    nilike(arr_a, &StringArray::new_scalar(value_b)).unwrap();
}

fn bench_stringview_regexp_is_match_scalar(arr_a: &StringViewArray, value_b: &str) {
    regexp_is_match_scalar(hint::black_box(arr_a), hint::black_box(value_b), None).unwrap();
}

fn bench_string_regexp_is_match_scalar(arr_a: &StringArray, value_b: &str) {
    regexp_is_match_scalar(hint::black_box(arr_a), hint::black_box(value_b), None).unwrap();
}

fn make_string_array(size: usize, rng: &mut StdRng) -> impl Iterator<Item = Option<String>> + '_ {
    (0..size).map(|_| {
        let len = rng.random_range(0..64);
        let bytes = (0..len).map(|_| rng.random_range(0..128)).collect();
        Some(String::from_utf8(bytes).unwrap())
    })
}

fn make_inlined_string_array(
    size: usize,
    rng: &mut StdRng,
) -> impl Iterator<Item = Option<String>> + '_ {
    (0..size).map(|_| {
        let len = rng.random_range(0..12);
        let bytes = (0..len).map(|_| rng.random_range(0..128)).collect();
        Some(String::from_utf8(bytes).unwrap())
    })
}

/// Vocabulary for [`make_comment_array`]
const COMMENT_WORDS: [&str; 16] = [
    "special",
    "requests",
    "pending",
    "deposits",
    "accounts",
    "packages",
    "carefully",
    "furiously",
    "quickly",
    "regular",
    "express",
    "final",
    "ironic",
    "bold",
    "above",
    "the",
];

/// Creates strings of 4 to 11 space separated words drawn from
/// [`COMMENT_WORDS`], similar to the TPC-H `o_comment` column
fn make_comment_array(size: usize, rng: &mut StdRng) -> StringArray {
    (0..size)
        .map(|_| {
            let num_words = rng.random_range(4..12);
            let words: Vec<_> = (0..num_words)
                .map(|_| COMMENT_WORDS[rng.random_range(0..COMMENT_WORDS.len())])
                .collect();
            Some(words.join(" "))
        })
        .collect()
}

fn add_benchmark(c: &mut Criterion) {
    let arr_a = create_primitive_array_with_seed::<Float32Type>(SIZE, 0.0, 42);
    let arr_b = create_primitive_array_with_seed::<Float32Type>(SIZE, 0.0, 43);

    let arr_month_day_nano_a = create_month_day_nano_array_with_seed(SIZE, 0.0, 43);
    let arr_month_day_nano_b = create_month_day_nano_array_with_seed(SIZE, 0.0, 43);

    let arr_string = create_string_array::<i32>(SIZE, 0.0);
    let arr_string_view = create_string_view_array(SIZE, 0.0);

    // create long string arrays with the same prefix
    let arr_long_string = create_longer_string_array_with_same_prefix::<i32>(SIZE, 0.0);
    let arr_long_string_view = create_longer_string_view_array_with_same_prefix(SIZE, 0.0);

    let left_arr_long_string = create_longer_string_array_with_same_prefix::<i32>(SIZE, 0.0);
    let right_arr_long_string = create_longer_string_array_with_same_prefix::<i32>(SIZE, 0.0);

    let left_arr_long_string_view = create_longer_string_view_array_with_same_prefix(SIZE, 0.0);
    let right_arr_long_string_view = create_longer_string_view_array_with_same_prefix(SIZE, 0.0);

    let scalar = Float32Array::from(vec![1.0]);

    // eq benchmarks

    c.bench_function("eq Float32", |b| b.iter(|| eq(&arr_a, &arr_b)));
    c.bench_function("eq scalar Float32", |b| {
        b.iter(|| eq(&arr_a, &Scalar::new(&scalar)).unwrap())
    });

    c.bench_function("neq Float32", |b| b.iter(|| neq(&arr_a, &arr_b)));
    c.bench_function("neq scalar Float32", |b| {
        b.iter(|| neq(&arr_a, &Scalar::new(&scalar)).unwrap())
    });

    c.bench_function("lt Float32", |b| b.iter(|| lt(&arr_a, &arr_b)));
    c.bench_function("lt scalar Float32", |b| {
        b.iter(|| lt(&arr_a, &Scalar::new(&scalar)).unwrap())
    });

    c.bench_function("lt_eq Float32", |b| b.iter(|| lt_eq(&arr_a, &arr_b)));
    c.bench_function("lt_eq scalar Float32", |b| {
        b.iter(|| lt_eq(&arr_a, &Scalar::new(&scalar)).unwrap())
    });

    c.bench_function("gt Float32", |b| b.iter(|| gt(&arr_a, &arr_b)));
    c.bench_function("gt scalar Float32", |b| {
        b.iter(|| gt(&arr_a, &Scalar::new(&scalar)).unwrap())
    });

    c.bench_function("gt_eq Float32", |b| b.iter(|| gt_eq(&arr_a, &arr_b)));
    c.bench_function("gt_eq scalar Float32", |b| {
        b.iter(|| gt_eq(&arr_a, &Scalar::new(&scalar)).unwrap())
    });

    let arr_a = create_primitive_array_with_seed::<Int32Type>(SIZE, 0.0, 42);
    let arr_b = create_primitive_array_with_seed::<Int32Type>(SIZE, 0.0, 43);
    let scalar = Int32Array::new_scalar(1);

    c.bench_function("eq Int32", |b| b.iter(|| eq(&arr_a, &arr_b)));
    c.bench_function("eq scalar Int32", |b| {
        b.iter(|| eq(&arr_a, &scalar).unwrap())
    });

    c.bench_function("neq Int32", |b| b.iter(|| neq(&arr_a, &arr_b)));
    c.bench_function("neq scalar Int32", |b| {
        b.iter(|| neq(&arr_a, &scalar).unwrap())
    });

    c.bench_function("lt Int32", |b| b.iter(|| lt(&arr_a, &arr_b)));
    c.bench_function("lt scalar Int32", |b| {
        b.iter(|| lt(&arr_a, &scalar).unwrap())
    });

    c.bench_function("lt_eq Int32", |b| b.iter(|| lt_eq(&arr_a, &arr_b)));
    c.bench_function("lt_eq scalar Int32", |b| {
        b.iter(|| lt_eq(&arr_a, &scalar).unwrap())
    });

    c.bench_function("gt Int32", |b| b.iter(|| gt(&arr_a, &arr_b)));
    c.bench_function("gt scalar Int32", |b| {
        b.iter(|| gt(&arr_a, &scalar).unwrap())
    });

    c.bench_function("gt_eq Int32", |b| b.iter(|| gt_eq(&arr_a, &arr_b)));
    c.bench_function("gt_eq scalar Int32", |b| {
        b.iter(|| gt_eq(&arr_a, &scalar).unwrap())
    });

    c.bench_function("eq MonthDayNano", |b| {
        b.iter(|| eq(&arr_month_day_nano_a, &arr_month_day_nano_b))
    });
    let scalar = IntervalMonthDayNanoArray::new_scalar(IntervalMonthDayNano::new(123, 0, 0));

    c.bench_function("eq scalar MonthDayNano", |b| {
        b.iter(|| eq(&arr_month_day_nano_b, &scalar).unwrap())
    });

    let mut rng = seedable_rng();
    let mut array_gen = make_string_array(1024 * 1024 * 8, &mut rng);
    let string_left = StringArray::from_iter(array_gen);
    let string_view_left = StringViewArray::from_iter(string_left.iter());

    // reference to the same rng to make sure we generate **different** array data,
    // ow. the left and right will be identical
    array_gen = make_string_array(1024 * 1024 * 8, &mut rng);
    let string_right = StringArray::from_iter(array_gen);
    let string_view_right = StringViewArray::from_iter(string_right.iter());

    let string_scalar = StringArray::new_scalar("xxxx");
    c.bench_function("eq scalar StringArray", |b| {
        b.iter(|| eq(&string_scalar, &string_left).unwrap())
    });

    c.bench_function("lt scalar StringViewArray", |b| {
        b.iter(|| {
            lt(
                &Scalar::new(StringViewArray::from_iter_values(["xxxx"])),
                &string_view_left,
            )
            .unwrap()
        })
    });

    c.bench_function("lt scalar StringArray", |b| {
        b.iter(|| {
            lt(
                &Scalar::new(StringArray::from_iter_values(["xxxx"])),
                &string_left,
            )
            .unwrap()
        })
    });

    // StringViewArray has special handling for strings with length <= 12 and length <= 4
    let string_view_scalar = StringViewArray::new_scalar("xxxx");
    c.bench_function("eq scalar StringViewArray 4 bytes", |b| {
        b.iter(|| eq(&string_view_scalar, &string_view_left).unwrap())
    });

    let string_view_scalar = StringViewArray::new_scalar("xxxxxx");
    c.bench_function("eq scalar StringViewArray 6 bytes", |b| {
        b.iter(|| eq(&string_view_scalar, &string_view_left).unwrap())
    });

    let string_view_scalar = StringViewArray::new_scalar("xxxxxxxxxxxxx");
    c.bench_function("eq scalar StringViewArray 13 bytes", |b| {
        b.iter(|| eq(&string_view_scalar, &string_view_left).unwrap())
    });

    c.bench_function("eq StringArray StringArray", |b| {
        b.iter(|| eq(&string_left, &string_right).unwrap())
    });

    c.bench_function("eq StringViewArray StringViewArray", |b| {
        b.iter(|| eq(&string_view_left, &string_view_right).unwrap())
    });

    let array_gen = make_inlined_string_array(1024 * 1024 * 8, &mut rng);
    let string_left = StringArray::from_iter(array_gen);
    let string_view_inlined_left = StringViewArray::from_iter(string_left.iter());

    let array_gen = make_inlined_string_array(1024 * 1024 * 8, &mut rng);
    let string_right = StringArray::from_iter(array_gen);
    let string_view_inlined_right = StringViewArray::from_iter(string_right.iter());

    // Add fast path benchmarks for StringViewArray, both side are inlined views < 12 bytes
    c.bench_function("eq StringViewArray StringViewArray inlined bytes", |b| {
        b.iter(|| eq(&string_view_inlined_left, &string_view_inlined_right).unwrap())
    });

    c.bench_function("lt StringViewArray StringViewArray inlined bytes", |b| {
        b.iter(|| lt(&string_view_inlined_left, &string_view_inlined_right).unwrap())
    });

    // eq benchmarks for long strings with the same prefix
    c.bench_function("eq long same prefix strings StringArray", |b| {
        b.iter(|| eq(&left_arr_long_string, &right_arr_long_string).unwrap())
    });

    c.bench_function("neq long same prefix strings StringArray", |b| {
        b.iter(|| neq(&left_arr_long_string, &right_arr_long_string).unwrap())
    });

    c.bench_function("lt long same prefix strings StringArray", |b| {
        b.iter(|| lt(&left_arr_long_string, &right_arr_long_string).unwrap())
    });

    c.bench_function("eq long same prefix strings StringViewArray", |b| {
        b.iter(|| eq(&left_arr_long_string_view, &right_arr_long_string_view).unwrap())
    });

    c.bench_function("neq long same prefix strings StringViewArray", |b| {
        b.iter(|| neq(&left_arr_long_string_view, &right_arr_long_string_view).unwrap())
    });

    c.bench_function("lt long same prefix strings StringViewArray", |b| {
        b.iter(|| lt(&left_arr_long_string_view, &right_arr_long_string_view).unwrap())
    });

    // StringArray: LIKE benchmarks

    c.bench_function("like_utf8 scalar equals", |b| {
        b.iter(|| bench_like_utf8_scalar(&arr_string, "xxxx"))
    });

    c.bench_function("like_utf8 scalar contains", |b| {
        b.iter(|| bench_like_utf8_scalar(&arr_string, "%xxxx%"))
    });

    c.bench_function("like_utf8 scalar ends with", |b| {
        b.iter(|| bench_like_utf8_scalar(&arr_string, "%xxxx"))
    });

    c.bench_function("like_utf8 scalar starts with", |b| {
        b.iter(|| bench_like_utf8_scalar(&arr_string, "xxxx%"))
    });

    c.bench_function("like_utf8 scalar complex", |b| {
        b.iter(|| bench_like_utf8_scalar(&arr_string, "%xx_xx%xxx"))
    });

    // StringArray: LIKE benchmarks with long strings 4 bytes prefix
    // Note:
    // long strings mean strings start with same 4 bytes prefix such as "test",
    // followed by a tail, ensuring the total length is greater than 12 bytes.
    c.bench_function("long same prefix strings like_utf8 scalar equals", |b| {
        b.iter(|| bench_like_utf8_scalar(&arr_long_string, "prefix_1234"))
    });

    c.bench_function("long same prefix strings like_utf8 scalar contains", |b| {
        b.iter(|| bench_like_utf8_scalar(&arr_long_string, "%prefix_1234%"))
    });

    c.bench_function("long same prefix strings like_utf8 scalar ends with", |b| {
        b.iter(|| bench_like_utf8_scalar(&arr_long_string, "%prefix_1234"))
    });

    c.bench_function(
        "long same prefix strings like_utf8 scalar starts with",
        |b| b.iter(|| bench_like_utf8_scalar(&arr_long_string, "prefix_1234%")),
    );

    c.bench_function("long same prefix strings like_utf8 scalar complex", |b| {
        b.iter(|| bench_like_utf8_scalar(&arr_long_string, "%prefix_1234%xxx"))
    });

    // StringViewArray: LIKE benchmarks with long strings 4 bytes prefix
    // Note:
    // long strings mean strings start with same 4 bytes prefix such as "test",
    // followed by a tail, ensuring the total length is greater than 12 bytes.
    c.bench_function(
        "long same prefix strings like_utf8view scalar equals",
        |b| b.iter(|| bench_like_utf8view_scalar(&arr_long_string_view, "prefix_1234")),
    );

    c.bench_function(
        "long same prefix strings like_utf8view scalar contains",
        |b| b.iter(|| bench_like_utf8view_scalar(&arr_long_string_view, "%prefix_1234%")),
    );

    c.bench_function(
        "long same prefix strings like_utf8view scalar ends with",
        |b| b.iter(|| bench_like_utf8view_scalar(&arr_long_string_view, "%prefix_1234")),
    );

    c.bench_function(
        "long same prefix strings like_utf8view scalar starts with",
        |b| b.iter(|| bench_like_utf8view_scalar(&arr_long_string_view, "prefix_1234%")),
    );

    c.bench_function(
        "long same prefix strings like_utf8view scalar complex",
        |b| b.iter(|| bench_like_utf8view_scalar(&arr_long_string_view, "%prefix_1234%xxx")),
    );

    // StringViewArray: LIKE benchmarks
    // Note: since like/nlike share the same implementation, we only benchmark one
    c.bench_function("like_utf8view scalar equals", |b| {
        b.iter(|| bench_like_utf8view_scalar(&string_view_left, "xxxx"))
    });

    c.bench_function("like_utf8view scalar contains", |b| {
        b.iter(|| bench_like_utf8view_scalar(&string_view_left, "%xxxx%"))
    });

    // StringView has special handling for strings with length <= 12 and length <= 4
    c.bench_function("like_utf8view scalar ends with 4 bytes", |b| {
        b.iter(|| bench_like_utf8view_scalar(&string_view_left, "%xxxx"))
    });

    c.bench_function("like_utf8view scalar ends with 6 bytes", |b| {
        b.iter(|| bench_like_utf8view_scalar(&string_view_left, "%xxxxxx"))
    });

    c.bench_function("like_utf8view scalar ends with 13 bytes", |b| {
        b.iter(|| bench_like_utf8view_scalar(&string_view_left, "%xxxxxxxxxxxxx"))
    });

    c.bench_function("like_utf8view scalar starts with 4 bytes", |b| {
        b.iter(|| bench_like_utf8view_scalar(&string_view_left, "xxxx%"))
    });

    c.bench_function("like_utf8view scalar starts with 6 bytes", |b| {
        b.iter(|| bench_like_utf8view_scalar(&string_view_left, "xxxxxx%"))
    });

    c.bench_function("like_utf8view scalar starts with 13 bytes", |b| {
        b.iter(|| bench_like_utf8view_scalar(&string_view_left, "xxxxxxxxxxxxx%"))
    });

    c.bench_function("like_utf8view scalar complex", |b| {
        b.iter(|| bench_like_utf8view_scalar(&string_view_left, "%xx_xx%xxx"))
    });

    // LIKE benchmarks for patterns with multiple literals separated by `%`,
    // such as `o_comment NOT LIKE '%special%requests%'` in TPC-H Q13
    //
    // About 38% of the rows contain `special`, so the search for the second
    // literal runs on a meaningful fraction of the rows. The percentage of
    // rows matching each pattern is noted below.
    //
    // Uses a separate rng so the data for the benchmarks below does not change
    let comments = make_comment_array(SIZE, &mut seedable_rng());
    let comments_view = StringViewArray::from_iter(comments.iter());
    for (name, pattern) in [
        // matches 7.9% of rows
        ("multi contains", "%special%requests%"),
        // matches 1.0% of rows
        ("multi contains 3 literals", "%special%pending%requests%"),
    ] {
        c.bench_function(&format!("like_utf8 scalar {name}"), |b| {
            b.iter(|| bench_like_utf8_scalar(&comments, pattern))
        });
        c.bench_function(&format!("like_utf8view scalar {name}"), |b| {
            b.iter(|| bench_like_utf8view_scalar(&comments_view, pattern))
        });
    }

    // StringArray: NOT LIKE benchmarks

    c.bench_function("nlike_utf8 scalar equals", |b| {
        b.iter(|| bench_nlike_utf8_scalar(&arr_string, "xxxx"))
    });

    c.bench_function("nlike_utf8 scalar contains", |b| {
        b.iter(|| bench_nlike_utf8_scalar(&arr_string, "%xxxx%"))
    });

    c.bench_function("nlike_utf8 scalar ends with", |b| {
        b.iter(|| bench_nlike_utf8_scalar(&arr_string, "%xxxx"))
    });

    c.bench_function("nlike_utf8 scalar starts with", |b| {
        b.iter(|| bench_nlike_utf8_scalar(&arr_string, "xxxx%"))
    });

    c.bench_function("nlike_utf8 scalar complex", |b| {
        b.iter(|| bench_nlike_utf8_scalar(&arr_string, "%xx_xx%xxx"))
    });

    // StringArray: ILIKE benchmarks

    c.bench_function("ilike_utf8 scalar equals", |b| {
        b.iter(|| bench_ilike_utf8_scalar(&arr_string, "xxXX"))
    });

    c.bench_function("ilike_utf8 scalar contains", |b| {
        b.iter(|| bench_ilike_utf8_scalar(&arr_string, "%xxXX%"))
    });

    c.bench_function("ilike_utf8 scalar ends with", |b| {
        b.iter(|| bench_ilike_utf8_scalar(&arr_string, "%xXXx"))
    });

    c.bench_function("ilike_utf8 scalar starts with", |b| {
        b.iter(|| bench_ilike_utf8_scalar(&arr_string, "XXXx%"))
    });

    c.bench_function("ilike_utf8 scalar complex", |b| {
        b.iter(|| bench_ilike_utf8_scalar(&arr_string, "%xx_xX%xXX"))
    });

    // StringArray: NOT ILIKE benchmarks

    c.bench_function("nilike_utf8 scalar equals", |b| {
        b.iter(|| bench_nilike_utf8_scalar(&arr_string, "xxXX"))
    });

    c.bench_function("nilike_utf8 scalar contains", |b| {
        b.iter(|| bench_nilike_utf8_scalar(&arr_string, "%xxXX%"))
    });

    c.bench_function("nilike_utf8 scalar ends with", |b| {
        b.iter(|| bench_nilike_utf8_scalar(&arr_string, "%xXXx"))
    });

    c.bench_function("nilike_utf8 scalar starts with", |b| {
        b.iter(|| bench_nilike_utf8_scalar(&arr_string, "XXXx%"))
    });

    c.bench_function("nilike_utf8 scalar complex", |b| {
        b.iter(|| bench_nilike_utf8_scalar(&arr_string, "%xx_xX%xXX"))
    });

    // Array/array LIKE: low-cardinality pattern reuse vs unique patterns.
    const LIKE_ARRAY_SIZE: usize = 1024;
    let like_haystack = StringArray::from(vec!["xxxxxxxx"; LIKE_ARRAY_SIZE]);
    let like_complex_consecutive = StringArray::from(vec!["%x_x%x"; LIKE_ARRAY_SIZE]);
    let like_complex_alternating = StringArray::from(
        (0..LIKE_ARRAY_SIZE)
            .map(|i| if i % 2 == 0 { "%x_x%x" } else { "x%_x%" })
            .collect::<Vec<_>>(),
    );
    let like_simple_alternating = StringArray::from(
        (0..LIKE_ARRAY_SIZE)
            .map(|i| if i % 2 == 0 { "x%" } else { "%x" })
            .collect::<Vec<_>>(),
    );
    let like_complex_unique = StringArray::from(
        (0..LIKE_ARRAY_SIZE)
            .map(|i| format!("%x_{i}x%"))
            .collect::<Vec<_>>(),
    );

    c.bench_function("like_utf8 array complex consecutive", |b| {
        b.iter(|| like(&like_haystack, &like_complex_consecutive).unwrap())
    });
    c.bench_function("like_utf8 array complex alternating", |b| {
        b.iter(|| like(&like_haystack, &like_complex_alternating).unwrap())
    });
    c.bench_function("ilike_utf8 array complex alternating", |b| {
        b.iter(|| ilike(&like_haystack, &like_complex_alternating).unwrap())
    });
    c.bench_function("like_utf8 array simple alternating", |b| {
        b.iter(|| like(&like_haystack, &like_simple_alternating).unwrap())
    });
    c.bench_function("like_utf8 array complex unique", |b| {
        b.iter(|| like(&like_haystack, &like_complex_unique).unwrap())
    });

    // StringArray: regexp_matches_utf8 scalar benchmarks
    let mut group =
        c.benchmark_group("StringArray: regexp_matches_utf8 scalar benchmarks".to_string());

    group
        .bench_function("regexp_matches_utf8 scalar starts with", |b| {
            b.iter(|| bench_string_regexp_is_match_scalar(&arr_string, "^xx"))
        })
        .bench_function("regexp_matches_utf8 scalar contains", |b| {
            b.iter(|| bench_string_regexp_is_match_scalar(&arr_string, ".*xxXX.*"))
        })
        .bench_function("regexp_matches_utf8 scalar ends with", |b| {
            b.iter(|| bench_string_regexp_is_match_scalar(&arr_string, "xx$"))
        })
        .bench_function("regexp_matches_utf8 scalar complex", |b| {
            b.iter(|| bench_string_regexp_is_match_scalar(&arr_string, ".*x{2}.xX.*xXX"))
        });

    group.finish();

    // StringViewArray: regexp_matches_utf8view scalar benchmarks
    group =
        c.benchmark_group("StringViewArray: regexp_matches_utf8view scalar benchmarks".to_string());

    group
        .bench_function("regexp_matches_utf8view scalar starts with", |b| {
            b.iter(|| bench_stringview_regexp_is_match_scalar(&arr_string_view, "^xx"))
        })
        .bench_function("regexp_matches_utf8view scalar contains", |b| {
            b.iter(|| bench_stringview_regexp_is_match_scalar(&arr_string_view, ".*xxXX.*"))
        })
        .bench_function("regexp_matches_utf8view scalar ends with", |b| {
            b.iter(|| bench_stringview_regexp_is_match_scalar(&arr_string_view, "xx$"))
        })
        .bench_function("regexp_matches_utf8view scalar complex", |b| {
            b.iter(|| bench_stringview_regexp_is_match_scalar(&arr_string_view, ".*x{2}.xX.*xXX"))
        });

    group.finish();

    // DictionaryArray benchmarks

    let strings = create_string_array::<i32>(20, 0.);
    let dict_arr_a = create_dict_from_values::<Int32Type>(SIZE, 0., &strings);
    let scalar = StringArray::from(vec!["test"]);

    c.bench_function("eq_dyn_utf8_scalar dictionary[10] string[4])", |b| {
        b.iter(|| eq(&dict_arr_a, &Scalar::new(&scalar)))
    });

    c.bench_function(
        "gt_eq_dyn_utf8_scalar scalar dictionary[10] string[4])",
        |b| b.iter(|| gt_eq(&dict_arr_a, &Scalar::new(&scalar))),
    );

    c.bench_function("like_utf8_scalar_dyn dictionary[10] string[4])", |b| {
        b.iter(|| like(&dict_arr_a, &StringArray::new_scalar("test")))
    });

    c.bench_function("ilike_utf8_scalar_dyn dictionary[10] string[4])", |b| {
        b.iter(|| ilike(&dict_arr_a, &StringArray::new_scalar("test")))
    });

    let strings = create_string_array::<i32>(20, 0.);
    let dict_arr_a = create_dict_from_values::<Int32Type>(SIZE, 0., &strings);
    let dict_arr_b = create_dict_from_values::<Int32Type>(SIZE, 0., &strings);

    c.bench_function("eq dictionary[10] string[4])", |b| {
        b.iter(|| eq(&dict_arr_a, &dict_arr_b).unwrap())
    });

    // eq scalar benchmarks across sizes: 16 bytes of view a row, so the largest is bandwidth-bound

    let mut group = c.benchmark_group("stringview_scalar_eq");

    for rows in [65_536usize, 1024 * 1024, 1024 * 1024 * 8] {
        let mut rng = seedable_rng();
        let values = StringViewArray::from_iter(make_string_array(rows, &mut rng));
        let scalar = StringViewArray::new_scalar("xxxx");

        group.throughput(Throughput::Elements(rows as u64));
        group.bench_function(format!("eq_scalar(rows={rows})"), |b| {
            b.iter(|| eq(&values, &scalar).unwrap())
        });
    }

    group.finish();

    // RunEndEncoded benchmarks

    let mut group = c.benchmark_group("ree_comparison");

    for (physical, logical) in [(64, SIZE), (1024, SIZE), (SIZE / 2, SIZE)] {
        let ree_a = create_primitive_run_array::<Int32Type, Int32Type>(logical, physical);
        let ree_b = create_primitive_run_array::<Int32Type, Int32Type>(logical, physical);
        let scalar = Int32Array::from(vec![1]);

        let tag = format!("phys={physical},log={logical}");

        group.bench_function(format!("eq_ree_scalar({tag})"), |b| {
            b.iter(|| eq(&ree_a, &Scalar::new(&scalar)).unwrap())
        });

        group.bench_function(format!("lt_ree_scalar({tag})"), |b| {
            b.iter(|| lt(&ree_a, &Scalar::new(&scalar)).unwrap())
        });

        group.bench_function(format!("eq_ree_ree({tag})"), |b| {
            b.iter(|| eq(&ree_a, &ree_b).unwrap())
        });

        group.bench_function(format!("lt_ree_ree({tag})"), |b| {
            b.iter(|| lt(&ree_a, &ree_b).unwrap())
        });

        let flat = create_primitive_array_with_seed::<Int32Type>(logical, 0., 42);

        group.bench_function(format!("eq_ree_flat({tag})"), |b| {
            b.iter(|| eq(&ree_a, &flat).unwrap())
        });
    }

    group.finish();

    // RunEndEncoded LIKE benchmarks

    let mut group = c.benchmark_group("ree_like");

    for (physical, logical) in [(64, SIZE), (1024, SIZE), (SIZE / 2, SIZE)] {
        let strings = create_string_array_for_runs(physical, logical, 16);
        let flat = StringArray::from_iter_values(&strings);
        let ree: RunArray<Int32Type> = strings.iter().map(String::as_str).collect();
        let dict_values: DictionaryArray<Int32Type> =
            ree.values().as_string::<i32>().iter().collect();
        let ree_dict = ree.with_values(Arc::new(dict_values));
        let pattern = StringArray::new_scalar("%ab%");

        let tag = format!("phys={physical},log={logical}");

        group.bench_function(format!("like_flat_scalar({tag})"), |b| {
            b.iter(|| like(&flat, &pattern).unwrap())
        });

        group.bench_function(format!("like_ree_scalar({tag})"), |b| {
            b.iter(|| like(&ree, &pattern).unwrap())
        });

        group.bench_function(format!("like_ree_dict_scalar({tag})"), |b| {
            b.iter(|| like(&ree_dict, &pattern).unwrap())
        });

        // Without native support, callers have to decode before matching.
        group.bench_function(format!("like_ree_decoded_scalar({tag})"), |b| {
            b.iter(|| {
                let decoded =
                    arrow::compute::cast(&ree, &arrow::datatypes::DataType::Utf8).unwrap();
                like(&decoded, &pattern).unwrap()
            })
        });

        group.bench_function(format!("like_ree_flat({tag})"), |b| {
            b.iter(|| like(&ree, &flat).unwrap())
        });
    }

    group.finish();

    // FixedSizeBinary comparison benchmarks (#9152).
    // Every array is built with an explicit value width and checked with
    // `value_size()`, so the width-16 cases really are 16-byte values.
    {
        use arrow_buffer::Buffer;
        use rand::SeedableRng;

        fn fsb_from_values(values: Vec<Option<Vec<u8>>>, width: usize) -> FixedSizeBinaryArray {
            let arr = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                values.into_iter(),
                width as i32,
            )
            .unwrap();
            assert_eq!(arr.value_size(), width);
            arr
        }

        // pattern: "random", "prefix" (all values share the first width-1 bytes), "equal"
        fn make_fsb(
            size: usize,
            width: usize,
            null_density: f32,
            pattern: &str,
            seed: u64,
        ) -> FixedSizeBinaryArray {
            let mut rng = StdRng::seed_from_u64(seed);
            let base: Vec<u8> = (0..width).map(|_| rng.random::<u8>()).collect();
            let values = (0..size)
                .map(|i| {
                    if rng.random::<f32>() < null_density {
                        return None;
                    }
                    Some(match pattern {
                        "random" => (0..width).map(|_| rng.random::<u8>()).collect::<Vec<u8>>(),
                        "prefix" => {
                            let mut v = base.clone();
                            v[width - 1] = (i % 251) as u8;
                            v
                        }
                        "equal" => base.clone(),
                        _ => unreachable!(),
                    })
                })
                .collect();
            fsb_from_values(values, width)
        }

        let mut group = c.benchmark_group("fixed_size_binary");

        // Width 16 (UUID-sized) is the specialization target; 4, 8 and 20 are controls.
        for width in [16usize, 4, 8, 20] {
            for pattern in ["random", "prefix", "equal"] {
                for null_density in [0.0f32, 0.5] {
                    if width != 16 && (pattern != "random" || null_density != 0.0) {
                        continue;
                    }
                    let a = make_fsb(SIZE, width, null_density, pattern, 42);
                    let b_arr = make_fsb(SIZE, width, null_density, pattern, 43);
                    let scalar_val: Vec<u8> = a.value(0).to_vec();
                    let scalar = Scalar::new(fsb_from_values(vec![Some(scalar_val)], width));
                    let nulls = (null_density * 100.0) as u32;
                    let tag = format!("w{width}/{pattern}/nulls{nulls}");

                    group.throughput(Throughput::Elements(SIZE as u64));
                    group.bench_function(format!("eq/array_array/{tag}"), |b| {
                        b.iter(|| eq(hint::black_box(&a), hint::black_box(&b_arr)).unwrap())
                    });
                    group.bench_function(format!("lt/array_array/{tag}"), |b| {
                        b.iter(|| lt(hint::black_box(&a), hint::black_box(&b_arr)).unwrap())
                    });
                    if width == 16 {
                        group.bench_function(format!("eq/array_scalar/{tag}"), |b| {
                            b.iter(|| eq(hint::black_box(&a), hint::black_box(&scalar)).unwrap())
                        });
                        group.bench_function(format!("lt/array_scalar/{tag}"), |b| {
                            b.iter(|| lt(hint::black_box(&a), hint::black_box(&scalar)).unwrap())
                        });
                    }
                }
            }
        }

        // Width-16 array whose value buffer starts at an odd address (alignment 1).
        {
            let a = make_fsb(SIZE, 16, 0.0, "random", 42);
            let b_arr = make_fsb(SIZE, 16, 0.0, "random", 43);
            let unaligned = |arr: &FixedSizeBinaryArray| {
                let mut bytes = vec![0u8];
                bytes.extend_from_slice(arr.values());
                let data = arr
                    .to_data()
                    .into_builder()
                    .buffers(vec![Buffer::from_slice_ref(&bytes).slice(1)])
                    .build()
                    .unwrap();
                let out = FixedSizeBinaryArray::from(data);
                assert_eq!(out.value_size(), 16);
                assert_eq!(out.values().as_ptr() as usize % 2, 1);
                out
            };
            let ua = unaligned(&a);
            let ub = unaligned(&b_arr);
            group.bench_function("eq/array_array/w16/random/nulls0/unaligned", |b| {
                b.iter(|| eq(hint::black_box(&ua), hint::black_box(&ub)).unwrap())
            });
            group.bench_function("lt/array_array/w16/random/nulls0/unaligned", |b| {
                b.iter(|| lt(hint::black_box(&ua), hint::black_box(&ub)).unwrap())
            });
        }

        group.finish();
    }
}

criterion_group!(benches, add_benchmark);
criterion_main!(benches);
