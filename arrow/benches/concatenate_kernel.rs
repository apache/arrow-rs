// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

#[macro_use]
extern crate criterion;
use std::sync::Arc;

use criterion::Criterion;

use arrow::array::*;
use arrow::compute::concat;
use arrow::datatypes::*;
use arrow::util::bench_util::*;
use std::hint;

fn bench_concat(v1: &dyn Array, v2: &dyn Array) {
    hint::black_box(concat(&[v1, v2]).unwrap());
}

fn bench_concat_arrays(arrays: &[&dyn Array]) {
    hint::black_box(concat(arrays).unwrap());
}

fn add_benchmark(c: &mut Criterion) {
    let v1 = create_primitive_array::<Int32Type>(1024, 0.0);
    let v2 = create_primitive_array::<Int32Type>(1024, 0.0);
    c.bench_function("concat i32 1024", |b| b.iter(|| bench_concat(&v1, &v2)));

    let v1 = create_primitive_array::<Int32Type>(1024, 0.5);
    let v2 = create_primitive_array::<Int32Type>(1024, 0.5);
    c.bench_function("concat i32 nulls 1024", |b| {
        b.iter(|| bench_concat(&v1, &v2))
    });

    let small_array = create_primitive_array::<Int32Type>(4, 0.0);
    let arrays: Vec<_> = (0..1024).map(|_| &small_array as &dyn Array).collect();
    c.bench_function("concat 1024 arrays i32 4", |b| {
        b.iter(|| bench_concat_arrays(&arrays))
    });

    {
        let input = (0..100)
            .map(|_| create_primitive_array::<Int32Type>(8192, 0.0))
            .collect::<Vec<_>>();
        let arrays: Vec<_> = input.iter().map(|arr| arr as &dyn Array).collect();
        c.bench_function("concat i32 8192 over 100 arrays", |b| {
            b.iter(|| bench_concat_arrays(&arrays))
        });
    }

    {
        let input = (0..100)
            .map(|_| create_primitive_array::<Int32Type>(8192, 0.5))
            .collect::<Vec<_>>();
        let arrays: Vec<_> = input.iter().map(|arr| arr as &dyn Array).collect();
        c.bench_function("concat i32 nulls 8192 over 100 arrays", |b| {
            b.iter(|| bench_concat_arrays(&arrays))
        });
    }

    let v1 = create_boolean_array(1024, 0.0, 0.5);
    let v2 = create_boolean_array(1024, 0.0, 0.5);
    c.bench_function("concat boolean 1024", |b| b.iter(|| bench_concat(&v1, &v2)));

    let v1 = create_boolean_array(1024, 0.5, 0.5);
    let v2 = create_boolean_array(1024, 0.5, 0.5);
    c.bench_function("concat boolean nulls 1024", |b| {
        b.iter(|| bench_concat(&v1, &v2))
    });

    let small_array = create_boolean_array(4, 0.0, 0.5);
    let arrays: Vec<_> = (0..1024).map(|_| &small_array as &dyn Array).collect();
    c.bench_function("concat 1024 arrays boolean 4", |b| {
        b.iter(|| bench_concat_arrays(&arrays))
    });

    {
        let input = (0..100)
            .map(|_| create_boolean_array(8192, 0.0, 0.5))
            .collect::<Vec<_>>();
        let arrays: Vec<_> = input.iter().map(|arr| arr as &dyn Array).collect();
        c.bench_function("concat boolean 8192 over 100 arrays", |b| {
            b.iter(|| bench_concat_arrays(&arrays))
        });
    }

    {
        let input = (0..100)
            .map(|_| create_boolean_array(8192, 0.5, 0.5))
            .collect::<Vec<_>>();
        let arrays: Vec<_> = input.iter().map(|arr| arr as &dyn Array).collect();
        c.bench_function("concat boolean nulls 8192 over 100 arrays", |b| {
            b.iter(|| bench_concat_arrays(&arrays))
        });
    }

    let v1 = create_string_array::<i32>(1024, 0.0);
    let v2 = create_string_array::<i32>(1024, 0.0);
    c.bench_function("concat str 1024", |b| b.iter(|| bench_concat(&v1, &v2)));

    let v1 = create_string_array::<i32>(1024, 0.5);
    let v2 = create_string_array::<i32>(1024, 0.5);
    c.bench_function("concat str nulls 1024", |b| {
        b.iter(|| bench_concat(&v1, &v2))
    });

    let small_array = create_string_array::<i32>(4, 0.0);
    let arrays: Vec<_> = (0..1024).map(|_| &small_array as &dyn Array).collect();
    c.bench_function("concat 1024 arrays str 4", |b| {
        b.iter(|| bench_concat_arrays(&arrays))
    });

    {
        let input = (0..100)
            .map(|_| create_string_array::<i32>(8192, 0.0))
            .collect::<Vec<_>>();
        let arrays: Vec<_> = input.iter().map(|arr| arr as &dyn Array).collect();
        c.bench_function("concat str 8192 over 100 arrays", |b| {
            b.iter(|| bench_concat_arrays(&arrays))
        });
    }

    {
        let input = (0..100)
            .map(|_| create_string_array::<i32>(8192, 0.5))
            .collect::<Vec<_>>();
        let arrays: Vec<_> = input.iter().map(|arr| arr as &dyn Array).collect();
        c.bench_function("concat str nulls 8192 over 100 arrays", |b| {
            b.iter(|| bench_concat_arrays(&arrays))
        });
    }

    // String view arrays. Each iteration concatenates the next 10 of
    // `NUM_VIEW_INPUTS` arrays, so the CPU can't learn the order of inline and
    // out-of-line strings, or of nulls, in the input.
    const NUM_VIEW_INPUTS: usize = 32;
    for null_density in [0.0, 0.2] {
        // Strings of 12 bytes or fewer are stored inline in the view, so the
        // cases cover all inline, all out of line, and a mix of the two.
        for (name, lengths) in [
            ("all_inline str_len=12", 12..13),
            ("str_len=20", 20..21),
            ("str_len=128", 128..129),
            ("mixed str_len=3..20", 3..20),
        ] {
            let inputs = (0..NUM_VIEW_INPUTS as u64)
                .map(|seed| {
                    create_string_view_array_with_len_range_and_seed(
                        8192,
                        null_density,
                        lengths.clone(),
                        seed,
                    )
                })
                .collect::<Vec<_>>();
            let mut next = inputs.iter().cycle();
            let id = format!("concat utf8_view {name} null_density={null_density}");
            c.bench_function(&id, |b| {
                b.iter(|| {
                    let arrays = next
                        .by_ref()
                        .take(10)
                        .map(|a| a as &dyn Array)
                        .collect::<Vec<_>>();
                    bench_concat_arrays(&arrays)
                })
            });
        }
    }

    // String view arrays that list many buffers for few rows. A column assembled from one-row
    // slices, as ScalarValue::iter_to_array in DataFusion does, has this shape.
    {
        let one_row_slices = |array: &StringViewArray| {
            (0..array.len())
                .map(|i| array.slice(i, 1))
                .collect::<Vec<_>>()
        };
        let array = |rows, block_size, seed: u64| {
            let values =
                create_string_view_array_with_len_range_and_seed(rows, 0.0, 128..129, seed);
            let mut builder = StringViewBuilder::new().with_fixed_block_size(block_size);
            values.iter().for_each(|v| builder.append_option(v));
            builder.finish()
        };
        let large = (0..10)
            .map(|seed| array(8192, 128 * 1024, seed))
            .collect::<Vec<_>>();
        let mut large_and_small = large.clone();
        large_and_small.push(array(8192, 128 * 1024, 10).slice(0, 1));

        for (name, inputs) in [
            (
                "1024 slices of 1 row, 8 buffers",
                one_row_slices(&array(1024, 128 * 128, 0)),
            ),
            (
                "1024 slices of 1 row, 1024 buffers",
                one_row_slices(&array(1024, 128, 0)),
            ),
            (
                "1024 arrays of 1 row, 1 buffer each",
                (0..1024).map(|seed| array(1, 128, seed)).collect(),
            ),
            ("10 arrays of 8192 rows, 8 buffers each", large),
            (
                "10 arrays of 8192 rows and 1 slice of 1 row, 8 buffers each",
                large_and_small,
            ),
        ] {
            let arrays: Vec<_> = inputs.iter().map(|a| a as &dyn Array).collect();
            c.bench_function(&format!("concat utf8_view {name}"), |b| {
                b.iter(|| bench_concat_arrays(&arrays))
            });
        }
    }

    let v1 = create_string_array_with_len::<i32>(10, 0.0, 20);
    let v1 = create_dict_from_values::<Int32Type>(1024, 0.0, &v1);
    let v2 = create_string_array_with_len::<i32>(10, 0.0, 20);
    let v2 = create_dict_from_values::<Int32Type>(1024, 0.0, &v2);
    c.bench_function("concat str_dict 1024", |b| {
        b.iter(|| bench_concat(&v1, &v2))
    });

    let v1 = create_string_array_with_len::<i32>(1024, 0.0, 20);
    let v1 = create_sparse_dict_from_values::<Int32Type>(1024, 0.0, &v1, 10..20);
    let v2 = create_string_array_with_len::<i32>(1024, 0.0, 20);
    let v2 = create_sparse_dict_from_values::<Int32Type>(1024, 0.0, &v2, 30..40);
    c.bench_function("concat str_dict_sparse 1024", |b| {
        b.iter(|| bench_concat(&v1, &v2))
    });

    const DICTIONARY_SLICE_ROWS: usize = 682;
    const DICTIONARY_SLICE_COUNT: usize = 12;
    for values_per_key in [12, 16, 24, 128, 256, 400, 1024] {
        for (key_order, scattered) in [("contiguous", false), ("scattered", true)] {
            let values_len = DICTIONARY_SLICE_ROWS * values_per_key;
            let inputs = (0..DICTIONARY_SLICE_COUNT)
                .map(|dictionary_idx| {
                    let values = StringArray::from_iter_values(
                        (0..values_len)
                            .map(|value_idx| format!("{dictionary_idx:02}_{value_idx:017}")),
                    );
                    let mut keys = (0..values_len as i32).collect::<Vec<_>>();
                    if scattered {
                        for row_idx in 0..DICTIONARY_SLICE_ROWS {
                            keys[values_len - DICTIONARY_SLICE_ROWS + row_idx] =
                                (row_idx * values_per_key) as i32;
                        }
                    }
                    let dictionary =
                        DictionaryArray::<Int32Type>::new(Int32Array::from(keys), Arc::new(values));
                    dictionary.slice(values_len - DICTIONARY_SLICE_ROWS, DICTIONARY_SLICE_ROWS)
                })
                .collect::<Vec<_>>();
            let arrays = inputs
                .iter()
                .map(|array| array as &dyn Array)
                .collect::<Vec<_>>();
            c.bench_function(
                &format!(
                    "concat str_dict_slice rows={DICTIONARY_SLICE_ROWS} values_per_key={values_per_key} key_order={key_order} count={DICTIONARY_SLICE_COUNT}"
                ),
                |b| b.iter(|| bench_concat_arrays(&arrays)),
            );
        }
    }

    let v1 = FixedSizeListArray::try_new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        1024,
        Arc::new(create_primitive_array::<Int32Type>(1024 * 1024, 0.0)),
        None,
    )
    .unwrap();
    let v2 = FixedSizeListArray::try_new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        1024,
        Arc::new(create_primitive_array::<Int32Type>(1024 * 1024, 0.0)),
        None,
    )
    .unwrap();
    c.bench_function("concat fixed size lists", |b| {
        b.iter(|| bench_concat(&v1, &v2))
    });

    // A column assembled from one-row arrays, as ScalarValue::iter_to_array in DataFusion does
    {
        let input = (0..1024)
            .map(|_| create_primitive_fixed_size_list_array::<Float32Type>(1, 0.0, 0.0, 3))
            .collect::<Vec<_>>();
        let arrays: Vec<_> = input.iter().map(|arr| arr as &dyn Array).collect();
        c.bench_function("concat 1024 arrays fixed size list f32x3 1", |b| {
            b.iter(|| bench_concat_arrays(&arrays))
        });
    }

    {
        // Slices, as the generator's fixed seed would give every one-row array the same validity
        let input = create_primitive_fixed_size_list_array::<Float32Type>(1024, 0.2, 0.0, 3);
        let slices = (0..1024).map(|i| input.slice(i, 1)).collect::<Vec<_>>();
        let arrays: Vec<_> = slices.iter().map(|arr| arr as &dyn Array).collect();
        c.bench_function("concat 1024 arrays fixed size list f32x3 nulls 1", |b| {
            b.iter(|| bench_concat_arrays(&arrays))
        });
    }

    {
        let batch_size = 1024;
        let batch_count = 2;
        let struct_arrays = (0..batch_count)
            .map(|_| {
                let ints = create_primitive_array::<Int32Type>(batch_size, 0.0);
                let string_dict = create_sparse_dict_from_values::<Int32Type>(
                    batch_size,
                    0.0,
                    &create_string_array_with_len::<i32>(20, 0.0, 10),
                    0..10,
                );
                let int_dict = create_sparse_dict_from_values::<UInt16Type>(
                    batch_size,
                    0.0,
                    &create_primitive_array::<Int64Type>(20, 0.0),
                    0..10,
                );
                let fields = vec![
                    Field::new("int_field", ints.data_type().clone(), false),
                    Field::new("strings_dict_field", string_dict.data_type().clone(), false),
                    Field::new("int_dict_field", int_dict.data_type().clone(), false),
                ];

                StructArray::try_new(
                    fields.clone().into(),
                    vec![Arc::new(ints), Arc::new(string_dict), Arc::new(int_dict)],
                    None,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();

        let array_refs = struct_arrays
            .iter()
            .map(|a| a as &dyn Array)
            .collect::<Vec<_>>();

        c.bench_function(
            &format!("concat struct with int32 and dicts size={batch_size} count={batch_count}"),
            |b| b.iter(|| bench_concat_arrays(&array_refs)),
        );
    }

    // (name, logical_len, physical_len, num_arrays)
    for (name, logical, physical, n) in [
        ("small logical=32 physical=4 x4", 32usize, 4usize, 4usize),
        ("logical=1024 physical=128 x8", 1024, 128, 8),
        ("logical=8192 physical=1024 x10", 8192, 1024, 10),
    ] {
        let arrays: Vec<RunArray<Int32Type>> = (0..n)
            .map(|_| create_primitive_run_array::<Int32Type, Int32Type>(logical, physical))
            .collect();
        let array_refs: Vec<&dyn Array> = arrays.iter().map(|a| a as &dyn Array).collect();
        c.bench_function(&format!("concat run_end i32 {name}"), |b| {
            b.iter(|| bench_concat_arrays(&array_refs))
        });
    }
}

criterion_group!(benches, add_benchmark);
criterion_main!(benches);
