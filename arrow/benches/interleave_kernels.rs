// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

#[macro_use]
extern crate criterion;

use criterion::Criterion;
use std::ops::Range;

use rand::RngExt;

use arrow::datatypes::*;
use arrow::util::test_util::seedable_rng;
use arrow::{array::*, util::bench_util::*};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_select::interleave::interleave;
use std::hint;
use std::sync::Arc;

fn do_bench(
    c: &mut Criterion,
    prefix: &str,
    len: usize,
    base: &dyn Array,
    slices: &[Range<usize>],
) {
    let arrays: Vec<_> = slices
        .iter()
        .map(|r| base.slice(r.start, r.end - r.start))
        .collect();
    let values: Vec<_> = arrays.iter().map(|x| x.as_ref()).collect();
    bench_values(
        c,
        &format!("interleave {prefix} {len} {slices:?}"),
        len,
        &values,
    );
}

fn bench_values(c: &mut Criterion, name: &str, len: usize, values: &[&dyn Array]) {
    let mut rng = seedable_rng();
    let indices: Vec<_> = (0..len)
        .map(|_| {
            let array_idx = rng.random_range(0..values.len());
            let value_idx = rng.random_range(0..values[array_idx].len());
            (array_idx, value_idx)
        })
        .collect();

    c.bench_function(name, |b| {
        b.iter(|| hint::black_box(interleave(values, &indices).unwrap()))
    });
}

/// Creates a list array of `size` rows of up to `max_list_size` values from `values_of`,
/// which is given the number of values to create
fn create_list_array(
    size: usize,
    null_density: f32,
    max_list_size: usize,
    values_of: impl Fn(usize) -> ArrayRef,
) -> ListArray {
    let mut rng = seedable_rng();
    let lengths: Vec<usize> = (0..size)
        .map(|_| rng.random_range(0..=max_list_size))
        .collect();
    let nulls = NullBuffer::from_iter((0..size).map(|_| rng.random::<f32>() >= null_density));
    let values = values_of(lengths.iter().sum());
    ListArray::new(
        Arc::new(Field::new_list_field(values.data_type().clone(), true)),
        OffsetBuffer::from_lengths(lengths),
        values,
        Some(nulls),
    )
}

fn add_benchmark(c: &mut Criterion) {
    let i32 = create_primitive_array::<Int32Type>(1024, 0.);
    let i32_opt = create_primitive_array::<Int32Type>(1024, 0.5);
    let boolean = create_boolean_array(1024, 0.0, 0.5);
    let boolean_opt = create_boolean_array(1024, 0.1, 0.5);
    let string = create_string_array_with_len::<i32>(1024, 0., 20);
    let string_opt = create_string_array_with_len::<i32>(1024, 0.5, 20);
    let values = create_string_array_with_len::<i32>(10, 0.0, 20);
    let dict = create_dict_from_values::<Int32Type>(1024, 0.0, &values);

    let struct_i32_no_nulls_i32_no_nulls = StructArray::new(
        Fields::from(vec![
            Field::new("a", Int32Type::DATA_TYPE, false),
            Field::new("b", Int32Type::DATA_TYPE, false),
        ]),
        vec![
            Arc::new(create_primitive_array::<Int32Type>(1024, 0.)),
            Arc::new(create_primitive_array::<Int32Type>(1024, 0.)),
        ],
        None,
    );

    let struct_string_no_nulls_string_no_nulls = StructArray::new(
        Fields::from(vec![
            Field::new("a", DataType::Utf8, false),
            Field::new("b", DataType::Utf8, false),
        ]),
        vec![
            Arc::new(create_string_array_with_len::<i32>(1024, 0., 20)),
            Arc::new(create_string_array_with_len::<i32>(1024, 0., 20)),
        ],
        None,
    );

    let struct_i32_no_nulls_string_no_nulls = StructArray::new(
        Fields::from(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, false),
        ]),
        vec![
            Arc::new(create_primitive_array::<Int32Type>(1024, 0.)),
            Arc::new(create_string_array_with_len::<i32>(1024, 0., 20)),
        ],
        None,
    );

    let values = create_string_array_with_len::<i32>(1024, 0.0, 20);
    let sparse_dict = create_sparse_dict_from_values::<Int32Type>(1024, 0.0, &values, 10..20);

    let string_view = create_string_view_array(1024, 0.0);

    // use 8192 as a standard list size for better coverage
    let list_i64 = create_primitive_list_array_with_seed::<i32, Int64Type>(8192, 0.1, 0.1, 20, 42);
    let list_i64_no_nulls =
        create_primitive_list_array_with_seed::<i32, Int64Type>(8192, 0.0, 0.0, 20, 42);

    let list_view_i64: ListViewArray =
        create_primitive_list_array_with_seed::<i32, Int64Type>(8192, 0.1, 0.1, 20, 42).into();
    let list_view_i64_no_nulls: ListViewArray =
        create_primitive_list_array_with_seed::<i32, Int64Type>(8192, 0.0, 0.0, 20, 42).into();

    // ListView with overlapping offset/size ranges: 100 unique element ranges of
    // 20 elements each, with 80 rows sharing each range (8000 rows, 2000 backing elements).
    let list_view_overlapping = {
        let num_unique = 100;
        let rows_per_unique = 80;
        let elems_per_row = 20;
        let total_rows = num_unique * rows_per_unique;
        let values = Arc::new(Int64Array::from_iter_values(
            0..((num_unique * elems_per_row) as i64),
        ));
        let offsets: Vec<i32> = (0..total_rows)
            .map(|i| ((i / rows_per_unique) * elems_per_row) as i32)
            .collect();
        let sizes = vec![elems_per_row as i32; total_rows];
        ListViewArray::new(
            Arc::new(Field::new_list_field(DataType::Int64, false)),
            ScalarBuffer::from(offsets),
            ScalarBuffer::from(sizes),
            values,
            None,
        )
    };

    let list_bool = create_list_array(8192, 0.1, 20, |n| {
        Arc::new(create_boolean_array(n, 0.1, 0.5))
    });
    let list_str = create_list_array(8192, 0.1, 20, |n| {
        Arc::new(create_string_array_with_len::<i32>(n, 0.1, 8))
    });

    let fsl_i64 = create_primitive_fixed_size_list_array::<Int64Type>(8192, 0.0, 0.0, 5);
    let fsl_i64_nulls = create_primitive_fixed_size_list_array::<Int64Type>(8192, 0.1, 0.1, 5);
    let fsl_bool = FixedSizeListArray::new(
        Arc::new(Field::new_list_field(DataType::Boolean, true)),
        64,
        Arc::new(create_boolean_array(8192 * 64, 0.0, 0.5)),
        None,
    );

    let map_str_i64 = create_string_map_array::<Int64Type>(8192, 0.0, 5, 8);
    let map_str_i64_nulls = create_string_map_array::<Int64Type>(8192, 0.1, 5, 8);

    let ree_run_ends = Int32Array::from_iter_values((1..=64).map(|i| i * 16));
    let ree_i64_values = create_primitive_array::<Int64Type>(64, 0.0);
    let ree_i64 = RunArray::<Int32Type>::try_new(&ree_run_ends, &ree_i64_values).unwrap();

    let dict_str_values = create_string_array_with_len::<i32>(20, 0.0, 12);
    let dict_for_ree = create_dict_from_values::<UInt32Type>(64, 0.0, &dict_str_values);
    let ree_dict = RunArray::<Int32Type>::try_new(&ree_run_ends, &dict_for_ree).unwrap();

    let cases: &[(&str, &dyn Array)] = &[
        ("bool(0.0)", &boolean),
        ("bool(0.1)", &boolean_opt),
        ("i32(0.0)", &i32),
        ("i32(0.5)", &i32_opt),
        ("str(20, 0.0)", &string),
        ("str(20, 0.5)", &string_opt),
        ("dict(20, 0.0)", &dict),
        ("dict_sparse(20, 0.0)", &sparse_dict),
        ("str_view(0.0)", &string_view),
        (
            "struct(i32(0.0), i32(0.0)",
            &struct_i32_no_nulls_i32_no_nulls,
        ),
        (
            "struct(str(20, 0.0), str(20, 0.0))",
            &struct_string_no_nulls_string_no_nulls,
        ),
        (
            "struct(i32(0.0), str(20, 0.0)",
            &struct_i32_no_nulls_string_no_nulls,
        ),
        ("list<i64>(0.1,0.1,20)", &list_i64),
        ("list<i64>(0.0,0.0,20)", &list_i64_no_nulls),
        ("list<bool>(0.1,0.1,20)", &list_bool),
        ("list<str(8)>(0.1,0.1,20)", &list_str),
        ("list_view<i64>(0.1,0.1,20)", &list_view_i64),
        ("list_view<i64>(0.0,0.0,20)", &list_view_i64_no_nulls),
        ("list_view_overlapping<i64>(80x,20)", &list_view_overlapping),
        ("fixed_size_list<i64,5>(0.0,0.0)", &fsl_i64),
        ("fixed_size_list<i64,5>(0.1,0.1)", &fsl_i64_nulls),
        ("fixed_size_list<bool,64>(0.0,0.0)", &fsl_bool),
        ("map<utf8,i64>(0.0,5,8)", &map_str_i64),
        ("map<utf8,i64>(0.1,5,8)", &map_str_i64_nulls),
        ("ree_i32<i64>(64 runs)", &ree_i64),
        ("ree_i32<dict<u32,utf8>>(64 runs)", &ree_dict),
    ];

    for (prefix, base) in cases {
        let slices: &[(usize, &[_])] = &[
            (100, &[0..100, 100..230, 450..1000]),
            (400, &[0..100, 100..230, 450..1000]),
            (1024, &[0..100, 100..230, 450..1000]),
            (1024, &[0..100, 100..230, 450..1000, 0..1000]),
        ];

        for (len, slice) in slices {
            do_bench(c, prefix, *len, *base, slice);
        }
    }

    for len in [100, 1024, 2048] {
        bench_values(
            c,
            &format!("interleave dict_distinct {len}"),
            len,
            &[&dict, &sparse_dict],
        );
    }

    let shared_values: ArrayRef = Arc::new(create_string_array_with_len::<i32>(10, 0.0, 20));
    let shared_dictionary = DictionaryArray::<Int32Type>::new(
        Int32Array::from_iter_values((0..1024).map(|i| i % 10)),
        shared_values,
    );
    let shared_a = shared_dictionary.slice(0, shared_dictionary.len());
    let shared_b = shared_dictionary.slice(0, shared_dictionary.len());
    let distinct_values: ArrayRef = Arc::new(create_string_array_with_len::<i32>(10, 0.0, 20));
    let distinct_dictionary = DictionaryArray::<Int32Type>::new(
        Int32Array::from_iter_values((0..1024).map(|i| i % 10)),
        distinct_values,
    );
    let values: [&dyn Array; 3] = [&shared_a, &shared_b, &distinct_dictionary];
    let indices: Vec<_> = (0..2040)
        .map(|i| (i % 2, i % 1024))
        .chain((0..8).map(|i| (2, i)))
        .collect();
    c.bench_function("interleave dict_shared_distinct_tail 2048", |b| {
        b.iter(|| hint::black_box(interleave(&values, &indices).unwrap()))
    });
}

// Alternate sources so parent rows cannot coalesce, while each selected list
// contributes a contiguous range of 15 children. Compare struct children with
// the existing primitive-copy path, with and without nulls.
// Both variants use sliced inputs.
fn bench_list_ranges(c: &mut Criterion) {
    const ROWS: usize = 4096;
    const SOURCES: usize = 6;
    let indices: Vec<_> = (0..ROWS).map(|i| (i % SOURCES, i / SOURCES)).collect();
    for nullable in [false, true] {
        for primitive in [false, true] {
            let arrays: Vec<ArrayRef> = (0..SOURCES)
                .map(|source| {
                    let rows = ROWS.div_ceil(SOURCES) + 3;
                    let offsets = OffsetBuffer::<i32>::from_lengths(std::iter::repeat_n(15, rows));
                    let len = *offsets.as_ref().last().unwrap() as usize;
                    let nulls = |len, period| {
                        (nullable && source % 3 != 0).then(|| {
                            NullBuffer::from_iter((0..len).map(|i| (i + source) % period != 0))
                        })
                    };
                    let ints = Int64Array::new(
                        (0..len + 6)
                            .map(|i| (i + source) as i64)
                            .collect::<Vec<_>>()
                            .into(),
                        nulls(len + 6, 5),
                    )
                    .slice(1, len + 5);
                    let values: ArrayRef = if primitive {
                        Arc::new(ints.slice(5, len))
                    } else {
                        let floats = Float64Array::new(
                            (0..len + 8)
                                .map(|i| (i + source) as f64 * 0.25)
                                .collect::<Vec<_>>()
                                .into(),
                            nulls(len + 8, 3),
                        )
                        .slice(3, len + 5);
                        Arc::new(
                            StructArray::new(
                                vec![
                                    Field::new("a", DataType::Int64, true),
                                    Field::new("b", DataType::Float64, true),
                                ]
                                .into(),
                                vec![Arc::new(ints), Arc::new(floats)],
                                nulls(len + 5, 7),
                            )
                            .slice(5, len),
                        )
                    };
                    Arc::new(
                        ListArray::new(
                            Arc::new(Field::new_list_field(values.data_type().clone(), true)),
                            offsets,
                            values,
                            nulls(rows, 11),
                        )
                        .slice(3, rows - 3),
                    ) as ArrayRef
                })
                .collect();
            let values: Vec<_> = arrays.iter().map(|a| a.as_ref()).collect();
            let child = if primitive { "primitive" } else { "struct" };
            let validity = if nullable { "nulls" } else { "no_nulls" };
            c.bench_function(&format!("list_ranges/{child}/15/{validity}"), |b| {
                b.iter(|| hint::black_box(interleave(&values, &indices).unwrap()))
            });
        }
    }
}

criterion_group!(benches, add_benchmark, bench_list_ranges);
criterion_main!(benches);
