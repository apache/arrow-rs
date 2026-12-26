// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow_array::types::{
    Decimal32Type, Decimal64Type, DurationMicrosecondType, Float16Type, TimestampNanosecondType,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Date64Array, Float32Array, Float64Array, Int8Array,
    Int16Array, Int32Array, Int64Array, IntervalDayTimeArray, IntervalYearMonthArray, NullArray,
    PrimitiveArray, Time32SecondArray, Time64NanosecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_buffer::IntervalDayTime;
use arrow_ord::sort::{LexicographicalComparator, SortColumn, SortOptions, lexsort_to_indices};
use half::f16;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::cmp::Ordering;
use std::sync::Arc;

fn assert_lexsort_matches_comparator(columns: &[SortColumn], limit: Option<usize>) {
    let row_count = columns[0].values.len();
    let expected_len = limit.unwrap_or(row_count).min(row_count);
    let actual = lexsort_to_indices(columns, limit).unwrap();
    assert_eq!(actual.len(), expected_len);
    assert_eq!(actual.null_count(), 0);

    let cmp = LexicographicalComparator::try_new(columns).unwrap();
    let mut expected: Vec<usize> = (0..row_count).collect();
    expected.sort_unstable_by(|&a, &b| cmp.compare(a, b));
    expected.truncate(expected_len);

    let actual_vals = actual.values();
    let mut seen = vec![false; row_count];
    for (pos, (&act, &exp)) in actual_vals.iter().zip(&expected).enumerate() {
        let act_usize = act as usize;
        assert!(act_usize < row_count, "index out of bounds at {pos}");
        assert!(!seen[act_usize], "duplicate index {act_usize} at {pos}");
        seen[act_usize] = true;
        assert_eq!(
            cmp.compare(act_usize, exp),
            Ordering::Equal,
            "order mismatch at pos {pos}: got idx {act_usize}, expected idx {exp}"
        );
    }
    for w in actual_vals.windows(2) {
        assert_ne!(cmp.compare(w[0] as usize, w[1] as usize), Ordering::Greater);
    }
}

fn all_sort_options() -> [SortOptions; 4] {
    [
        SortOptions {
            descending: false,
            nulls_first: true,
        },
        SortOptions {
            descending: false,
            nulls_first: false,
        },
        SortOptions {
            descending: true,
            nulls_first: true,
        },
        SortOptions {
            descending: true,
            nulls_first: false,
        },
    ]
}

#[test]
fn test_lexsort_packed_u64_and_u128_options_and_limits() {
    let mut rng = StdRng::seed_from_u64(0x5EED_7532);
    let n = 135;

    let b1: ArrayRef =
        Arc::new(BooleanArray::from_iter((0..n).map(|_| {
            (rng.random_range(0..4) != 0).then(|| rng.random::<bool>())
        })));
    let b2: ArrayRef = Arc::new(BooleanArray::from_iter(
        (0..n).map(|_| rng.random::<bool>()),
    ));
    let i8_col: ArrayRef =
        Arc::new(Int8Array::from_iter((0..n).map(|_| {
            (rng.random_range(0..5) != 0).then(|| rng.random_range(-3..=3))
        })));
    let u16_col: ArrayRef =
        Arc::new(UInt16Array::from_iter((0..n).map(|_| {
            (rng.random_range(0..5) != 0).then(|| rng.random_range(0..8))
        })));
    let i32_col: ArrayRef =
        Arc::new(Int32Array::from_iter((0..n).map(|_| {
            (rng.random_range(0..4) != 0).then(|| rng.random_range(-4..=4))
        })));
    let i64_col: ArrayRef =
        Arc::new(Int64Array::from_iter((0..n).map(|_| {
            (rng.random_range(0..4) != 0).then(|| rng.random_range(-4..=4))
        })));

    for opt_a in all_sort_options() {
        for opt_b in all_sort_options() {
            // <= 32 bits (u64 path): bool_opt + bool + i8_opt + u16_opt = 2 + 1 + 9 + 17 = 29 bits
            let cols_u64 = vec![
                SortColumn {
                    values: b1.clone(),
                    options: Some(opt_a),
                },
                SortColumn {
                    values: b2.clone(),
                    options: Some(opt_b),
                },
                SortColumn {
                    values: i8_col.clone(),
                    options: Some(opt_a),
                },
                SortColumn {
                    values: u16_col.clone(),
                    options: Some(opt_b),
                },
            ];
            for limit in [
                None,
                Some(0),
                Some(1),
                Some(13),
                Some(70),
                Some(n),
                Some(n + 5),
            ] {
                assert_lexsort_matches_comparator(&cols_u64, limit);
            }

            // 33..=96 bits (u128 path): i64_opt (65) + i16/u16_opt (17) + bool_opt (2) = 84 bits
            // and i32_opt (33) + i32_opt (33) = 66 bits
            let cols_u128_a = vec![
                SortColumn {
                    values: i64_col.clone(),
                    options: Some(opt_a),
                },
                SortColumn {
                    values: u16_col.clone(),
                    options: Some(opt_b),
                },
                SortColumn {
                    values: b1.clone(),
                    options: Some(opt_a),
                },
            ];
            assert_lexsort_matches_comparator(&cols_u128_a, None);
            assert_lexsort_matches_comparator(&cols_u128_a, Some(67));

            let cols_u128_b = vec![
                SortColumn {
                    values: i32_col.clone(),
                    options: Some(opt_a),
                },
                SortColumn {
                    values: i32_col.slice(0, n),
                    options: Some(opt_b),
                },
            ];
            assert_lexsort_matches_comparator(&cols_u128_b, None);
        }
    }
}

#[test]
fn test_lexsort_packed_floats_total_order() {
    let f16_vals = vec![
        Some(f16::from_bits(0xFFFF)), // -NaN max payload
        Some(f16::from_bits(0xFE01)), // -NaN min payload
        Some(f16::NEG_INFINITY),
        Some(f16::from_f32(-1.0)),
        Some(f16::from_bits(0x8000)), // -0.0
        Some(f16::from_bits(0x0000)), // +0.0
        Some(f16::from_f32(1.0)),
        Some(f16::INFINITY),
        Some(f16::from_bits(0x7E01)), // +NaN
        Some(f16::from_bits(0x7FFF)), // +NaN max payload
        None,
    ];
    let f32_vals = vec![
        Some(f32::from_bits(0xFFFF_FFFF)),
        Some(f32::from_bits(0xFFC0_0001)),
        Some(f32::NEG_INFINITY),
        Some(-1.0_f32),
        Some(-0.0_f32),
        Some(0.0_f32),
        Some(1.0_f32),
        Some(f32::INFINITY),
        Some(f32::from_bits(0x7FC0_0001)),
        Some(f32::from_bits(0x7FFF_FFFF)),
        None,
    ];
    let f64_vals = vec![
        Some(f64::from_bits(0xFFFF_FFFF_FFFF_FFFF)),
        Some(f64::from_bits(0xFFF8_0000_0000_0001)),
        Some(f64::NEG_INFINITY),
        Some(-1.0_f64),
        Some(-0.0_f64),
        Some(0.0_f64),
        Some(1.0_f64),
        Some(f64::INFINITY),
        Some(f64::from_bits(0x7FF8_0000_0000_0001)),
        Some(f64::from_bits(0x7FFF_FFFF_FFFF_FFFF)),
        None,
    ];

    let f16_arr: ArrayRef = Arc::new(PrimitiveArray::<Float16Type>::from(
        f16_vals.iter().rev().copied().collect::<Vec<_>>(),
    ));
    let f32_arr: ArrayRef = Arc::new(Float32Array::from(
        f32_vals.iter().rev().copied().collect::<Vec<_>>(),
    ));
    let f64_arr: ArrayRef = Arc::new(Float64Array::from(
        f64_vals.iter().rev().copied().collect::<Vec<_>>(),
    ));
    let tie_f32: ArrayRef = Arc::new(Float32Array::from(vec![Some(-0.0); f32_vals.len()]));

    for opts in all_sort_options() {
        assert_lexsort_matches_comparator(
            &[
                SortColumn {
                    values: tie_f32.clone(),
                    options: Some(opts),
                },
                SortColumn {
                    values: f32_arr.clone(),
                    options: Some(opts),
                },
                SortColumn {
                    values: f16_arr.clone(),
                    options: Some(opts),
                },
            ],
            None,
        );
        assert_lexsort_matches_comparator(
            &[
                SortColumn {
                    values: f64_arr.clone(),
                    options: Some(opts),
                },
                SortColumn {
                    values: f16_arr.clone(),
                    options: Some(opts),
                },
            ],
            None,
        );
    }
}

#[test]
fn test_lexsort_packed_sliced_offsets_nulls_and_temporal_types() {
    let raw_len = 150;
    let raw_bool =
        BooleanArray::from_iter((0..raw_len).map(|i| (i % 4 != 0).then_some(i % 3 == 0)));
    let raw_i32 = Int32Array::from_iter((0..raw_len).map(|i| {
        (i % 5 != 0).then_some(match i % 7 {
            0 => i32::MIN,
            1 => i32::MAX,
            k => k - 3,
        })
    }));
    let raw_interval = IntervalDayTimeArray::from_iter(
        (0..raw_len)
            .map(|i| (i % 6 != 0).then_some(IntervalDayTime::new((i % 5) - 2, (i % 7) - 3))),
    );

    for (offset, len) in [(3, 130), (7, 64), (65, 65), (1, 1)] {
        let cols = vec![
            SortColumn {
                values: Arc::new(raw_interval.slice(offset, len)),
                options: Some(SortOptions {
                    descending: true,
                    nulls_first: false,
                }),
            },
            SortColumn {
                values: Arc::new(raw_bool.slice(offset, len)),
                options: Some(SortOptions {
                    descending: false,
                    nulls_first: true,
                }),
            },
        ];
        assert_lexsort_matches_comparator(&cols, None);

        let cols2 = vec![
            SortColumn {
                values: Arc::new(raw_i32.slice(offset, len)),
                options: None,
            },
            SortColumn {
                values: Arc::new(raw_bool.slice(offset, len)),
                options: Some(SortOptions {
                    descending: true,
                    nulls_first: false,
                }),
            },
        ];
        assert_lexsort_matches_comparator(&cols2, None);
    }

    // All-null and DataType::Null columns occupy 0 bits; verify 0-bit and mixed paths.
    let all_null_i64: ArrayRef = Arc::new(Int64Array::from(vec![None; 8]));
    let null_arr: ArrayRef = Arc::new(NullArray::new(8));
    let u8_arr: ArrayRef = Arc::new(UInt8Array::from(vec![3, 1, 2, 1, 0, 255, 128, 127]));
    let i16_arr: ArrayRef = Arc::new(Int16Array::from(vec![
        i16::MAX,
        i16::MIN,
        0,
        -1,
        1,
        0,
        -1,
        1,
    ]));
    let u32_arr: ArrayRef = Arc::new(UInt32Array::from(vec![8, 7, 6, 5, 4, 3, 2, 1]));
    let u64_arr: ArrayRef = Arc::new(UInt64Array::from(vec![1, 1, 2, 2, 0, 0, u64::MAX, 0]));
    let d32: ArrayRef = Arc::new(Date32Array::from(vec![10, -10, 0, 10, -10, 0, 5, -5]));
    let d64: ArrayRef = Arc::new(Date64Array::from(vec![1, 2, 1, 2, 1, 2, 1, 2]));
    let t32: ArrayRef = Arc::new(Time32SecondArray::from(vec![1, 2, 3, 4, 1, 2, 3, 4]));
    let t64: ArrayRef = Arc::new(Time64NanosecondArray::from(vec![8, 7, 6, 5, 4, 3, 2, 1]));
    let ts: ArrayRef = Arc::new(PrimitiveArray::<TimestampNanosecondType>::from(vec![
        5, 5, -1, -1, 0, 0, 9, 9,
    ]));
    let dur: ArrayRef = Arc::new(PrimitiveArray::<DurationMicrosecondType>::from(vec![
        1, -1, 2, -2, 3, -3, 0, 0,
    ]));
    let ym: ArrayRef = Arc::new(IntervalYearMonthArray::from(vec![2, 1, 2, 1, 0, -1, 0, -1]));
    let dec32: ArrayRef = Arc::new(
        PrimitiveArray::<Decimal32Type>::from(vec![100, -100, 0, 50, -50, 0, 100, -100])
            .with_precision_and_scale(9, 2)
            .unwrap(),
    );
    let dec64: ArrayRef = Arc::new(
        PrimitiveArray::<Decimal64Type>::from(vec![1, 2, 1, 2, 1, 2, 1, 2])
            .with_precision_and_scale(18, 4)
            .unwrap(),
    );

    assert_lexsort_matches_comparator(
        &[
            SortColumn {
                values: null_arr.clone(),
                options: None,
            },
            SortColumn {
                values: all_null_i64.clone(),
                options: None,
            },
        ],
        None,
    );
    for (a, b) in [
        (&all_null_i64, &u8_arr),
        (&null_arr, &i16_arr),
        (&d32, &t32),
        (&ts, &ym),
        (&d64, &dec32),
        (&dur, &u32_arr),
        (&dec64, &u8_arr),
        (&t64, &i16_arr),
        // > 96 bits fallback path
        (&u64_arr, &d64),
    ] {
        assert_lexsort_matches_comparator(
            &[
                SortColumn {
                    values: a.clone(),
                    options: None,
                },
                SortColumn {
                    values: b.clone(),
                    options: Some(SortOptions {
                        descending: true,
                        nulls_first: false,
                    }),
                },
            ],
            None,
        );
    }
}

#[test]
fn test_lexsort_packed_presorted_fast_path_and_edge_cases() {
    // 1. Already-sorted multi-column ascending & descending (with and without limit)
    let c0_sorted: ArrayRef = Arc::new(Int32Array::from(vec![1, 1, 2, 2, 3, 5, 5, 9]));
    let c1_sorted: ArrayRef = Arc::new(Int32Array::from(vec![10, 20, 5, 5, -1, 0, 4, 0]));
    for limit in [None, Some(1), Some(4), Some(8)] {
        assert_lexsort_matches_comparator(
            &[
                SortColumn {
                    values: c0_sorted.clone(),
                    options: None,
                },
                SortColumn {
                    values: c1_sorted.clone(),
                    options: None,
                },
            ],
            limit,
        );
    }

    // 2. Last-row inversion in secondary column while primary column is tied (must NOT false-positive)
    let c0_tied: ArrayRef = Arc::new(Int32Array::from(vec![1, 1, 2, 2, 3, 3]));
    let c1_last_inv: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 1, 2, 5, 4]));
    for limit in [None, Some(2), Some(5)] {
        assert_lexsort_matches_comparator(
            &[
                SortColumn {
                    values: c0_tied.clone(),
                    options: None,
                },
                SortColumn {
                    values: c1_last_inv.clone(),
                    options: None,
                },
            ],
            limit,
        );
    }

    // 3. Sorted descending + nulls_first / nulls_last + leading all-null column + Boolean tie-break
    let all_null: ArrayRef = Arc::new(Int32Array::from(vec![None; 6]));
    let desc_nulls_first: ArrayRef = Arc::new(Int32Array::from(vec![
        None,
        None,
        Some(10),
        Some(10),
        Some(5),
        Some(-3),
    ]));
    let desc_nulls_last: ArrayRef = Arc::new(Int32Array::from(vec![
        Some(10),
        Some(10),
        Some(5),
        Some(-3),
        None,
        None,
    ]));
    let bool_tie: ArrayRef = Arc::new(BooleanArray::from(vec![
        Some(false),
        Some(true),
        Some(false),
        Some(true),
        None,
        None,
    ]));
    for (primary, nf) in [(&desc_nulls_first, true), (&desc_nulls_last, false)] {
        for b_desc in [false, true] {
            for b_nf in [false, true] {
                assert_lexsort_matches_comparator(
                    &[
                        SortColumn {
                            values: all_null.clone(),
                            options: None,
                        },
                        SortColumn {
                            values: primary.clone(),
                            options: Some(SortOptions {
                                descending: true,
                                nulls_first: nf,
                            }),
                        },
                        SortColumn {
                            values: bool_tie.clone(),
                            options: Some(SortOptions {
                                descending: b_desc,
                                nulls_first: b_nf,
                            }),
                        },
                    ],
                    None,
                );
            }
        }
    }

    // 4. Signed zeros (-0.0 < +0.0) and NaN total ordering on sorted & inverted float pairs
    let f_sorted: ArrayRef = Arc::new(Float32Array::from(vec![
        -f32::NAN,
        f32::NEG_INFINITY,
        -0.0,
        0.0,
        f32::INFINITY,
        f32::NAN,
    ]));
    let f_inv_zero: ArrayRef = Arc::new(Float32Array::from(vec![0.0, -0.0]));
    let tie_u8: ArrayRef = Arc::new(UInt8Array::from(vec![0, 0, 0, 0, 0, 0]));
    let tie_u8_2: ArrayRef = Arc::new(UInt8Array::from(vec![0, 0]));
    assert_lexsort_matches_comparator(
        &[
            SortColumn {
                values: f_sorted,
                options: None,
            },
            SortColumn {
                values: tie_u8,
                options: None,
            },
        ],
        None,
    );
    assert_lexsort_matches_comparator(
        &[
            SortColumn {
                values: f_inv_zero,
                options: None,
            },
            SortColumn {
                values: tie_u8_2,
                options: None,
            },
        ],
        None,
    );
}
