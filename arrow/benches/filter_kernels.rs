// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::compute::{FilterBuilder, FilterPredicate, filter_record_batch};
use arrow::util::bench_util::*;

use arrow::array::*;
use arrow::compute::filter;
use arrow::compute::{and, is_not_null};
use arrow::datatypes::{
    DataType, Field, Fields, Float32Type, Int32Type, Int64Type, Schema, UInt8Type,
};

use arrow_array::types::Decimal128Type;
use arrow_buffer::{NullBuffer, OffsetBuffer};
use criterion::{Criterion, criterion_group, criterion_main};
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::hint;

fn bench_filter(data_array: &dyn Array, filter_array: &BooleanArray) {
    hint::black_box(filter(data_array, filter_array).unwrap());
}

fn bench_built_filter(array: &dyn Array, filter: &FilterPredicate) {
    hint::black_box(filter.filter(array).unwrap());
}

/// Creates a `Struct<x: Int64, y: Utf8>` array of `len` rows
fn create_xy_struct_array(len: usize) -> StructArray {
    let fields = Fields::from(vec![
        Field::new("x", DataType::Int64, true),
        Field::new("y", DataType::Utf8, true),
    ]);
    let x = create_primitive_array::<Int64Type>(len, 0.1);
    let y = create_string_array_with_max_len::<i32>(len, 0.1, 16);
    StructArray::new(fields, vec![Arc::new(x), Arc::new(y)], None)
}

/// Creates a `List<Struct<x: Int64, y: Utf8>>` array of `size` rows, each
/// with a random number of elements in `0..=max_list_size`
fn create_struct_list_array(size: usize, null_density: f32, max_list_size: usize) -> ListArray {
    let mut rng = StdRng::seed_from_u64(42);
    let lengths: Vec<usize> = (0..size)
        .map(|_| rng.random_range(0..=max_list_size))
        .collect();
    let values = create_xy_struct_array(lengths.iter().sum());
    let offsets = OffsetBuffer::<i32>::from_lengths(lengths);
    let nulls = (null_density > 0.0)
        .then(|| NullBuffer::from_iter((0..size).map(|_| rng.random::<f32>() >= null_density)));
    let field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
    ListArray::new(field, offsets, Arc::new(values), nulls)
}

/// Creates a `List<Int32>` array with an empty row where `empty` is set, and
/// a random number of elements in `1..=max_list_size` in every other row
fn create_list_array_empty_at(empty: &BooleanArray, max_list_size: usize) -> ListArray {
    let mut rng = StdRng::seed_from_u64(42);
    let lengths: Vec<usize> = empty
        .values()
        .iter()
        .map(|empty| {
            if empty {
                0
            } else {
                rng.random_range(1..=max_list_size)
            }
        })
        .collect();
    let values = create_primitive_array::<Int32Type>(lengths.iter().sum(), 0.0);
    let offsets = OffsetBuffer::<i32>::from_lengths(lengths);
    let field = Arc::new(Field::new_list_field(DataType::Int32, true));
    ListArray::new(field, offsets, Arc::new(values), None)
}

/// Creates a `FixedSizeList<Struct<x: Int64, y: Utf8>>` array of `size` rows
fn create_struct_fixed_size_list_array(size: usize, list_size: i32) -> FixedSizeListArray {
    let values = create_xy_struct_array(size * list_size as usize);
    let field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
    FixedSizeListArray::new(field, list_size, Arc::new(values), None)
}

/// Creates a filter of `size` rows whose selected rows come in runs averaging
/// `run` rows, with the unselected runs sized to keep `true_density` of the
/// rows: a clustered or sorted column under a range predicate, rather than
/// independent rows
fn create_clustered_boolean_array(size: usize, true_density: f64, run: f64) -> BooleanArray {
    let mut rng = StdRng::seed_from_u64(42);
    let leave_set = 1.0 / run;
    let leave_unset = true_density / (run * (1.0 - true_density));
    let mut set = rng.random_bool(true_density);
    (0..size)
        .map(|_| {
            let bit = set;
            set = if set {
                !rng.random_bool(leave_set)
            } else {
                rng.random_bool(leave_unset)
            };
            Some(bit)
        })
        .collect()
}

fn add_benchmark(c: &mut Criterion) {
    let size = 65536;
    let filter_array = create_boolean_array(size, 0.0, 0.5);
    let dense_filter_array = create_boolean_array(size, 0.0, 1.0 - 1.0 / 1024.0);
    let sparse_filter_array = create_boolean_array(size, 0.0, 1.0 / 1024.0);

    let filter = FilterBuilder::new(&filter_array).optimize().build();
    let dense_filter = FilterBuilder::new(&dense_filter_array).optimize().build();
    let sparse_filter = FilterBuilder::new(&sparse_filter_array).optimize().build();

    let data_array = create_primitive_array::<UInt8Type>(size, 0.0);

    c.bench_function("filter optimize (kept 1/2)", |b| {
        b.iter(|| FilterBuilder::new(&filter_array).optimize().build())
    });

    c.bench_function("filter optimize high selectivity (kept 1023/1024)", |b| {
        b.iter(|| FilterBuilder::new(&dense_filter_array).optimize().build())
    });

    c.bench_function("filter optimize low selectivity (kept 1/1024)", |b| {
        b.iter(|| FilterBuilder::new(&sparse_filter_array).optimize().build())
    });

    c.bench_function("filter u8 (kept 1/2)", |b| {
        b.iter(|| bench_filter(&data_array, &filter_array))
    });
    c.bench_function("filter u8 high selectivity (kept 1023/1024)", |b| {
        b.iter(|| bench_filter(&data_array, &dense_filter_array))
    });
    c.bench_function("filter u8 low selectivity (kept 1/1024)", |b| {
        b.iter(|| bench_filter(&data_array, &sparse_filter_array))
    });

    c.bench_function("filter context u8 (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function("filter context u8 high selectivity (kept 1023/1024)", |b| {
        b.iter(|| bench_built_filter(&data_array, &dense_filter))
    });
    c.bench_function("filter context u8 low selectivity (kept 1/1024)", |b| {
        b.iter(|| bench_built_filter(&data_array, &sparse_filter))
    });

    let data_array = create_boolean_array(size, 0.0, 0.5);
    c.bench_function("filter context boolean (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function(
        "filter context boolean high selectivity (kept 1023/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &dense_filter)),
    );
    c.bench_function(
        "filter context boolean low selectivity (kept 1/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &sparse_filter)),
    );

    let data_array = create_primitive_array::<Int32Type>(size, 0.0);
    c.bench_function("filter i32 (kept 1/2)", |b| {
        b.iter(|| bench_filter(&data_array, &filter_array))
    });
    c.bench_function("filter i32 high selectivity (kept 1023/1024)", |b| {
        b.iter(|| bench_filter(&data_array, &dense_filter_array))
    });
    c.bench_function("filter i32 low selectivity (kept 1/1024)", |b| {
        b.iter(|| bench_filter(&data_array, &sparse_filter_array))
    });

    c.bench_function("filter context i32 (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function(
        "filter context i32 high selectivity (kept 1023/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &dense_filter)),
    );
    c.bench_function("filter context i32 low selectivity (kept 1/1024)", |b| {
        b.iter(|| bench_built_filter(&data_array, &sparse_filter))
    });

    let data_array = create_primitive_array::<Int32Type>(size, 0.5);
    c.bench_function("filter context i32 w NULLs (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function(
        "filter context i32 w NULLs high selectivity (kept 1023/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &dense_filter)),
    );
    c.bench_function(
        "filter context i32 w NULLs low selectivity (kept 1/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &sparse_filter)),
    );

    let valid = is_not_null(&data_array).unwrap();
    let valid_filter = FilterBuilder::new(&and(&filter_array, &valid).unwrap())
        .optimize()
        .build();
    let valid_dense_filter = FilterBuilder::new(&and(&dense_filter_array, &valid).unwrap())
        .optimize()
        .build();
    let valid_sparse_filter = FilterBuilder::new(&and(&sparse_filter_array, &valid).unwrap())
        .optimize()
        .build();
    c.bench_function("filter context i32 w NULLs, only valid (kept 1/4)", |b| {
        b.iter(|| bench_built_filter(&data_array, &valid_filter))
    });
    c.bench_function(
        "filter context i32 w NULLs, only valid high selectivity (kept 1023/2048)",
        |b| b.iter(|| bench_built_filter(&data_array, &valid_dense_filter)),
    );
    c.bench_function(
        "filter context i32 w NULLs, only valid low selectivity (kept 1/2048)",
        |b| b.iter(|| bench_built_filter(&data_array, &valid_sparse_filter)),
    );

    // Nulls only in the last word, so the filters below find a selected null late
    let data_array: Int32Array = (0..size)
        .map(|i| (i < size - 64).then_some(i as i32))
        .collect();
    c.bench_function("filter context i32 w NULLs at end (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function(
        "filter context i32 w NULLs at end high selectivity (kept 1023/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &dense_filter)),
    );

    let data_array = create_primitive_array::<UInt8Type>(size, 0.5);
    c.bench_function("filter context u8 w NULLs (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function(
        "filter context u8 w NULLs high selectivity (kept 1023/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &dense_filter)),
    );
    c.bench_function(
        "filter context u8 w NULLs low selectivity (kept 1/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &sparse_filter)),
    );

    let data_array = create_primitive_array::<Float32Type>(size, 0.5);
    c.bench_function("filter f32 w NULLs (kept 1/2)", |b| {
        b.iter(|| bench_filter(&data_array, &filter_array))
    });
    c.bench_function("filter context f32 w NULLs (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function(
        "filter context f32 w NULLs high selectivity (kept 1023/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &dense_filter)),
    );
    c.bench_function(
        "filter context f32 w NULLs low selectivity (kept 1/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &sparse_filter)),
    );

    let data_array = create_primitive_array::<Decimal128Type>(size, 0.0);
    c.bench_function("filter decimal128 (kept 1/2)", |b| {
        b.iter(|| bench_filter(&data_array, &filter_array))
    });
    c.bench_function("filter decimal128 high selectivity (kept 1023/1024)", |b| {
        b.iter(|| bench_filter(&data_array, &dense_filter_array))
    });
    c.bench_function("filter decimal128 low selectivity (kept 1/1024)", |b| {
        b.iter(|| bench_filter(&data_array, &sparse_filter_array))
    });

    c.bench_function("filter context decimal128 (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function(
        "filter context decimal128 high selectivity (kept 1023/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &dense_filter)),
    );
    c.bench_function(
        "filter context decimal128 low selectivity (kept 1/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &sparse_filter)),
    );

    let data_array = create_string_array::<i32>(size, 0.5);
    c.bench_function("filter context string w NULLs (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function(
        "filter context string w NULLs high selectivity (kept 1023/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &dense_filter)),
    );
    c.bench_function(
        "filter context string w NULLs low selectivity (kept 1/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &sparse_filter)),
    );

    let data_array = create_string_dict_array::<Int32Type>(size, 0.0, 4);
    c.bench_function("filter context string dictionary (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function(
        "filter context string dictionary high selectivity (kept 1023/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &dense_filter)),
    );
    c.bench_function(
        "filter context string dictionary low selectivity (kept 1/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &sparse_filter)),
    );

    let data_array = create_string_dict_array::<Int32Type>(size, 0.5, 4);
    c.bench_function("filter context string dictionary w NULLs (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function(
        "filter context string dictionary w NULLs high selectivity (kept 1023/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &dense_filter)),
    );
    c.bench_function(
        "filter context string dictionary w NULLs low selectivity (kept 1/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &sparse_filter)),
    );

    let mut add_benchmark_for_fsb_with_length = |value_length: usize, null_density: f32| {
        let data_array = create_fsb_array(size, null_density, value_length);
        let nulls = if null_density > 0.0 { " w NULLs" } else { "" };
        c.bench_function(
            format!("filter fsb with value length {value_length}{nulls} (kept 1/2)").as_str(),
            |b| b.iter(|| bench_filter(&data_array, &filter_array)),
        );
        c.bench_function(
            format!(
                "filter fsb with value length {value_length}{nulls} high selectivity (kept 1023/1024)"
            )
            .as_str(),
            |b| b.iter(|| bench_filter(&data_array, &dense_filter_array)),
        );
        c.bench_function(
            format!(
                "filter fsb with value length {value_length}{nulls} low selectivity (kept 1/1024)"
            )
            .as_str(),
            |b| b.iter(|| bench_filter(&data_array, &sparse_filter_array)),
        );

        c.bench_function(
            format!("filter context fsb with value length {value_length}{nulls} (kept 1/2)")
                .as_str(),
            |b| b.iter(|| bench_built_filter(&data_array, &filter)),
        );
        c.bench_function(
            format!(
                "filter context fsb with value length {value_length}{nulls} high selectivity (kept 1023/1024)"
            )
            .as_str(),
            |b| b.iter(|| bench_built_filter(&data_array, &dense_filter)),
        );
        c.bench_function(
            format!(
                "filter context fsb with value length {value_length}{nulls} low selectivity (kept 1/1024)"
            )
            .as_str(),
            |b| b.iter(|| bench_built_filter(&data_array, &sparse_filter)),
        );
    };

    for value_length in [5, 20, 50] {
        add_benchmark_for_fsb_with_length(value_length, 0.0);
        add_benchmark_for_fsb_with_length(value_length, 0.5);
    }

    let data_array = create_primitive_array::<Float32Type>(size, 0.0);

    let field = Field::new("c1", data_array.data_type().clone(), true);
    let schema = Schema::new(vec![field]);

    let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(data_array)]).unwrap();

    c.bench_function("filter single record batch", |b| {
        b.iter(|| filter_record_batch(&batch, &filter_array))
    });

    let data_array = create_string_view_array_with_len(size, 0.5, 4, false);
    c.bench_function("filter context short string view w NULLs (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function(
        "filter context short string view w NULLs high selectivity (kept 1023/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &dense_filter)),
    );
    c.bench_function(
        "filter context short string view w NULLs low selectivity (kept 1/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &sparse_filter)),
    );

    let data_array = create_string_view_array_with_len(size, 0.5, 4, true);
    c.bench_function("filter context mixed string view w NULLs (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function(
        "filter context mixed string view w NULLs high selectivity (kept 1023/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &dense_filter)),
    );
    c.bench_function(
        "filter context mixed string view w NULLs low selectivity (kept 1/1024)",
        |b| b.iter(|| bench_built_filter(&data_array, &sparse_filter)),
    );

    let data_array = create_primitive_run_array::<Int32Type, Int64Type>(size, size);
    c.bench_function("filter run array (kept 1/2)", |b| {
        b.iter(|| bench_built_filter(&data_array, &filter))
    });
    c.bench_function("filter run array high selectivity (kept 1023/1024)", |b| {
        b.iter(|| bench_built_filter(&data_array, &dense_filter))
    });
    c.bench_function("filter run array low selectivity (kept 1/1024)", |b| {
        b.iter(|| bench_built_filter(&data_array, &sparse_filter))
    });

    let mut add_benchmark_for_array = |name: &str, data_array: &dyn Array| {
        c.bench_function(&format!("filter {name} (kept 1/2)"), |b| {
            b.iter(|| bench_filter(data_array, &filter_array))
        });
        c.bench_function(
            &format!("filter {name} high selectivity (kept 1023/1024)"),
            |b| b.iter(|| bench_filter(data_array, &dense_filter_array)),
        );
        c.bench_function(
            &format!("filter {name} low selectivity (kept 1/1024)"),
            |b| b.iter(|| bench_filter(data_array, &sparse_filter_array)),
        );

        c.bench_function(&format!("filter context {name} (kept 1/2)"), |b| {
            b.iter(|| bench_built_filter(data_array, &filter))
        });
        c.bench_function(
            &format!("filter context {name} high selectivity (kept 1023/1024)"),
            |b| b.iter(|| bench_built_filter(data_array, &dense_filter)),
        );
        c.bench_function(
            &format!("filter context {name} low selectivity (kept 1/1024)"),
            |b| b.iter(|| bench_built_filter(data_array, &sparse_filter)),
        );
    };

    let data_array = create_boolean_array(size, 0.0, 0.5);
    add_benchmark_for_array("boolean", &data_array);

    let data_array = create_boolean_array(size, 0.1, 0.5);
    add_benchmark_for_array("boolean w NULLs", &data_array);

    let list_array = create_primitive_list_array::<i32, Int32Type>(size, 0.1, 0.1, 16);
    add_benchmark_for_array("list<i32> w NULLs", &list_array);

    // One item per row on average, where the per-row work dominates
    let short_list_array = create_primitive_list_array::<i32, Int32Type>(size, 0.1, 0.1, 2);
    add_benchmark_for_array("short list<i32> w NULLs", &short_list_array);

    let struct_list_array = create_struct_list_array(size, 0.1, 16);
    add_benchmark_for_array("list<struct<i64, utf8>> w NULLs", &struct_list_array);

    let data_array = create_primitive_fixed_size_list_array::<Int32Type>(size, 0.1, 0.1, 8);
    add_benchmark_for_array("fixed_size_list<i32> w NULLs", &data_array);

    let data_array = create_struct_fixed_size_list_array(size, 8);
    add_benchmark_for_array("fixed_size_list<struct<i64, utf8>>", &data_array);

    let data_array = create_string_map_array::<Int64Type>(size, 0.1, 16, 8);
    add_benchmark_for_array("map<utf8, i64> w NULLs", &data_array);

    // Contiguous selections, which the random filters above do not produce.
    // Below the slices selectivity threshold, so an optimized predicate uses
    // indices even though the selected rows form a few long runs
    let clustered_filters = [
        (
            "runs of 64, kept 1/2",
            create_clustered_boolean_array(size, 0.5, 64.0),
        ),
        (
            "prefix, kept 1/2",
            BooleanArray::from_iter((0..size).map(|i| Some(i < size / 2))),
        ),
        (
            "one run, kept 1/8",
            BooleanArray::from_iter(
                (0..size).map(|i| Some((size * 7 / 16..size * 9 / 16).contains(&i))),
            ),
        ),
    ]
    .map(|(label, filter_array)| {
        let filter = FilterBuilder::new(&filter_array).optimize().build();
        (label, filter_array, filter)
    });
    for (name, data_array) in [
        ("list<i32> w NULLs", &list_array as &dyn Array),
        ("short list<i32> w NULLs", &short_list_array),
        ("list<struct<i64, utf8>> w NULLs", &struct_list_array),
    ] {
        for (label, filter_array, filter) in &clustered_filters {
            c.bench_function(&format!("filter {name} ({label})"), |b| {
                b.iter(|| bench_filter(data_array, filter_array))
            });
            c.bench_function(&format!("filter context {name} ({label})"), |b| {
                b.iter(|| bench_built_filter(data_array, filter))
            });
        }
    }

    // Selecting the empty rows of a column of empty and non-empty lists, as
    // with a `cardinality(col) = 0` predicate, leaves only the offsets to be
    // filtered
    let (_, clustered_filter_array, clustered_filter) = &clustered_filters[0];
    for (label, filter_array, filter) in [
        ("kept 1/2", &filter_array, &filter),
        (
            "runs of 64, kept 1/2",
            clustered_filter_array,
            clustered_filter,
        ),
    ] {
        let data_array = create_list_array_empty_at(filter_array, 16);
        c.bench_function(&format!("filter empty rows of list<i32> ({label})"), |b| {
            b.iter(|| bench_filter(&data_array, filter_array))
        });
        c.bench_function(
            &format!("filter context empty rows of list<i32> ({label})"),
            |b| b.iter(|| bench_built_filter(&data_array, filter)),
        );
    }
}

criterion_group!(benches, add_benchmark);
criterion_main!(benches);
