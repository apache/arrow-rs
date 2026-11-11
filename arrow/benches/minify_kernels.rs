// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

#[macro_use]
extern crate criterion;
use criterion::Criterion;

use arrow::array::*;
use arrow::datatypes::*;
use arrow::util::bench_util::*;
use arrow::util::test_util::seedable_rng;
use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{Field, UnionFields};
use arrow_select::minify::{compacted_size, minify, row_sizes};
use rand::RngExt;
use rand::seq::SliceRandom;
use std::hint;
use std::sync::Arc;

/// Rows in the parent array of each slice.
const PARENT: usize = 100_000;
/// Rows in each slice.
const SLICE: usize = 8192;

/// Benchmarks `minify`, `compacted_size` and `row_sizes` on `array`.
fn bench(c: &mut Criterion, name: &str, array: &dyn Array) {
    c.bench_function(&format!("minify {name}"), |b| {
        b.iter(|| hint::black_box(minify(array).unwrap()))
    });
    c.bench_function(&format!("compacted_size {name}"), |b| {
        b.iter(|| hint::black_box(compacted_size(array).unwrap()))
    });
    let mut sizes = vec![0; array.len()];
    c.bench_function(&format!("row_sizes {name}"), |b| {
        b.iter(|| {
            sizes.fill(0);
            row_sizes(array, &mut sizes).unwrap();
            hint::black_box(&sizes);
        })
    });
}

/// Slices `SLICE` rows out of the middle of `array`.
fn mid(array: &dyn Array) -> ArrayRef {
    array.slice(array.len() / 2, SLICE)
}

/// Strings where every other row is null and keeps a non-empty range.
fn strings_with_null_ranges(len: usize) -> StringArray {
    let (offsets, values, _) = create_string_array::<i32>(len, 0.0).into_parts();
    let nulls = NullBuffer::from_iter((0..len).map(|i| i % 2 == 0));
    StringArray::new(offsets, values, Some(nulls))
}

fn dense_union(len: usize) -> UnionArray {
    let union_fields = UnionFields::try_new(
        [0, 1],
        [
            Field::new("i", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
        ],
    )
    .unwrap();
    let type_ids: ScalarBuffer<i8> = (0..len).map(|i| (i % 2) as i8).collect();
    let offsets: ScalarBuffer<i32> = (0..len as i32).map(|i| i / 2).collect();
    UnionArray::try_new(
        union_fields,
        type_ids,
        Some(offsets),
        vec![
            Arc::new(create_primitive_array::<Int32Type>(len / 2, 0.1)),
            Arc::new(create_string_array::<i32>(len / 2, 0.1)),
        ],
    )
    .unwrap()
}

fn random_dense_union(len: usize) -> UnionArray {
    let mut rng = seedable_rng();
    let union_fields = UnionFields::try_new(
        [0, 1],
        [
            Field::new("i", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
        ],
    )
    .unwrap();
    let child_len = (len / 2) as i32;
    let type_ids: ScalarBuffer<i8> = (0..len).map(|_| rng.random_range(0..2)).collect();
    let offsets: ScalarBuffer<i32> = (0..len).map(|_| rng.random_range(0..child_len)).collect();
    UnionArray::try_new(
        union_fields,
        type_ids,
        Some(offsets),
        vec![
            Arc::new(create_primitive_array::<Int32Type>(len / 2, 0.1)),
            Arc::new(create_string_array::<i32>(len / 2, 0.1)),
        ],
    )
    .unwrap()
}

fn add_benchmark(c: &mut Criterion) {
    let ints = create_primitive_array::<Int32Type>(PARENT, 0.1);
    bench(c, "i32 slice", mid(&ints).as_ref());

    let bools = create_boolean_array(PARENT, 0.1, 0.5);
    bench(c, "boolean slice", mid(&bools).as_ref());

    let fixed = create_fsb_array(PARENT, 0.1, 16);
    bench(c, "fixed size binary slice", mid(&fixed).as_ref());

    let fsl = FixedSizeListArray::new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        4,
        Arc::new(create_primitive_array::<Int32Type>(4 * PARENT, 0.1)),
        None,
    );
    bench(c, "fixed size list<i32> slice", mid(&fsl).as_ref());

    let strings = create_string_array::<i32>(PARENT, 0.0);
    bench(c, "utf8 slice no nulls", mid(&strings).as_ref());
    let null_ranges = strings_with_null_ranges(PARENT);
    bench(c, "utf8 slice null ranges", mid(&null_ranges).as_ref());

    let views = create_string_view_array_with_max_len(PARENT, 0.1, 64);
    bench(c, "utf8view slice", mid(&views).as_ref());
    let sparse = arrow_select::take::take(
        &views,
        &UInt32Array::from_iter_values((0..SLICE as u32).map(|i| i * 12)),
        None,
    )
    .unwrap();
    bench(c, "utf8view sparse", sparse.as_ref());

    let field = Arc::new(Field::new_list_field(DataType::Utf8, true));
    let lists = ListArray::new(
        field,
        OffsetBuffer::from_lengths((0..PARENT / 4).map(|_| 4)),
        Arc::new(create_string_array::<i32>(PARENT, 0.1)),
        Some(NullBuffer::from_iter((0..PARENT / 4).map(|i| i % 7 != 0))),
    );
    bench(c, "list<utf8> slice", mid(&lists).as_ref());

    let offsets: ScalarBuffer<i32> = (0..PARENT as i32)
        .rev()
        .map(|i| i % (PARENT as i32 - 8))
        .collect();
    let sizes: ScalarBuffer<i32> = (0..PARENT).map(|i| (i % 4) as i32).collect();
    let list_views = ListViewArray::new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        offsets,
        sizes,
        Arc::new(create_primitive_array::<Int32Type>(PARENT, 0.0)),
        None,
    );
    bench(c, "listview slice", mid(&list_views).as_ref());

    let union = dense_union(PARENT);
    bench(c, "dense union slice", mid(&union).as_ref());

    let dict_values = create_string_array::<i32>(PARENT, 0.0);
    let keys = Int32Array::from_iter_values((0..PARENT as i32).map(|i| i % 1000));
    let dict = DictionaryArray::<Int32Type>::try_new(keys, Arc::new(dict_values)).unwrap();
    bench(c, "dictionary<utf8> few referenced", mid(&dict).as_ref());

    let struct_array = StructArray::from(vec![
        (
            Arc::new(Field::new("i", DataType::Int64, true)),
            Arc::new(create_primitive_array::<Int64Type>(PARENT, 0.1)) as ArrayRef,
        ),
        (
            Arc::new(Field::new("s", DataType::Utf8, true)),
            Arc::new(create_string_array::<i32>(PARENT, 0.1)) as ArrayRef,
        ),
    ]);
    bench(c, "struct<i64, utf8> slice", mid(&struct_array).as_ref());

    let run_ends = Int32Array::from_iter_values((1..=PARENT as i32 / 4).map(|i| i * 4));
    let run_values = create_primitive_array::<Int64Type>(PARENT / 4, 0.1);
    let runs = RunArray::<Int32Type>::try_new(&run_ends, &run_values).unwrap();
    bench(c, "run end encoded slice", mid(&runs).as_ref());

    // Like `concat` of one-row arrays: 1000 fully used data buffers of 20 bytes
    let views = StringViewArray::new(
        (0..1000u32).map(|b| make_view(&[b'x'; 20], b, 0)).collect(),
        (0..1000)
            .map(|_| Buffer::from_vec(vec![b'x'; 20]))
            .collect::<Vec<_>>(),
        None,
    );
    bench(c, "utf8view 1000 small buffers", &views);

    let struct_fields = Fields::from(vec![
        Field::new("i", DataType::Int32, true),
        Field::new("s", DataType::Utf8, true),
    ]);
    let structs = StructArray::new(
        struct_fields.clone(),
        vec![
            Arc::new(create_primitive_array::<Int32Type>(PARENT, 0.1)),
            Arc::new(create_string_array::<i32>(PARENT, 0.1)),
        ],
        None,
    );
    let struct_lists = ListArray::new(
        Arc::new(Field::new_list_field(DataType::Struct(struct_fields), true)),
        OffsetBuffer::from_lengths((0..PARENT / 4).map(|_| 4)),
        Arc::new(structs),
        Some(NullBuffer::from_iter((0..PARENT / 4).map(|i| i % 7 != 0))),
    );
    bench(c, "list<struct> slice", mid(&struct_lists).as_ref());

    let minimal = minify(mid(&lists).as_ref()).unwrap();
    bench(c, "list<utf8> already minimal", minimal.as_ref());
    let minimal = minify(mid(&null_ranges).as_ref()).unwrap();
    bench(c, "utf8 already minimal", minimal.as_ref());

    let large = strings_with_null_ranges(4 * 1024 * 1024);
    bench(
        c,
        "utf8 4M rows null ranges",
        &large.slice(1, large.len() - 2),
    );
}

/// Benchmarks for already-compact arrays, small slices of large parents, many
/// view buffers, unsorted views and large dictionaries, alongside `gc` and
/// `take` baselines.
fn add_extra(c: &mut Criterion) {
    let take_all = |a: &dyn Array| {
        let idx = UInt32Array::from_iter_values(0..a.len() as u32);
        arrow_select::take::take(a, &idx, None).unwrap()
    };
    let ints = Int32Array::from_iter_values(0..1_000_000);
    bench(c, "i32 1M already minimal", &ints);

    let big = create_string_array::<i32>(10_000_000, 0.1);
    let small = big.slice(5_000_000, 100);
    bench(c, "utf8 slice 100 of 10M", &small);
    c.bench_function("take utf8 slice 100 of 10M", |b| {
        b.iter(|| hint::black_box(take_all(&small)))
    });

    let views = create_string_view_array_with_max_len(1_000_000, 0.1, 64);
    let slice = views.slice(500_000, 1000);
    bench(c, "utf8view slice 1000 of 1M", &slice);
    c.bench_function("gc utf8view slice 1000 of 1M", |b| {
        b.iter(|| hint::black_box(slice.gc()))
    });
    c.bench_function("take utf8view slice 1000 of 1M", |b| {
        b.iter(|| hint::black_box(take_all(&slice)))
    });

    let compact = minify(&views).unwrap();
    bench(c, "utf8view 1M already minimal", compact.as_ref());
    let compact = compact.as_string_view().clone();
    c.bench_function("gc utf8view 1M already minimal", |b| {
        b.iter(|| hint::black_box(compact.gc()))
    });

    // Reversed views: the range sort runs on every call
    let rev = arrow_select::take::take(
        &compact,
        &UInt32Array::from_iter_values((0..1_000_000u32).rev()),
        None,
    )
    .unwrap();
    bench(c, "utf8view 1M reversed", rev.as_ref());
    let revs = rev.as_string_view().clone();
    c.bench_function("gc utf8view 1M reversed", |b| {
        b.iter(|| hint::black_box(revs.gc()))
    });

    // Random views: poorly predicted out-of-order range fallback
    let mut rng = seedable_rng();
    let mut rand_indices: Vec<u32> = (0..1_000_000u32).collect();
    rand_indices.shuffle(&mut rng);
    let rand_views =
        arrow_select::take::take(&compact, &UInt32Array::from(rand_indices), None).unwrap();
    bench(c, "utf8view 1M random", rand_views.as_ref());

    // One data buffer per row
    let bufs: Vec<Buffer> = (0..10_000)
        .map(|i| Buffer::from_vec(format!("{i:040}").into_bytes()))
        .collect();
    let v: Vec<u128> = (0..10_000u32)
        .map(|i| builder::make_view(bufs[i as usize].as_slice(), i, 0))
        .collect();
    let many = StringViewArray::try_new(v.into(), bufs, None).unwrap();
    bench(c, "utf8view 10k buffers", &many);
    let many_slice = many.slice(5000, 100);
    bench(c, "utf8view 10k buffers slice 100", &many_slice);
    c.bench_function("gc utf8view 10k buffers slice 100", |b| {
        b.iter(|| hint::black_box(many_slice.gc()))
    });

    let keys = Int32Array::from_iter_values(0..1_000_000);
    let dict = DictionaryArray::<Int32Type>::try_new(
        keys,
        Arc::new(create_string_array::<i32>(1_000_000, 0.0)),
    )
    .unwrap();
    let dslice = dict.slice(500_000, 100);
    bench(c, "dictionary 1M values slice 100", &dslice);
    c.bench_function("garbage_collect_dictionary 1M values slice 100", |b| {
        b.iter(|| {
            hint::black_box(arrow_select::dictionary::garbage_collect_dictionary(&dslice).unwrap())
        })
    });

    let n = 1_000_000;
    let union = dense_union(n);
    bench(c, "dense union slice 100 of 1M", &union.slice(n / 2, 100));
}

/// Benchmarks covering follow-up optimization and feature work:
/// ordered vs. random ListView / dense Union, hidden rows in Struct /
/// FixedSizeList / sparse Union, dictionary deduplication, run-end merging,
/// and shared byte views.
fn add_followups(c: &mut Criterion) {
    let mut rng = seedable_rng();

    // Ordered (already minimal) and random ListView
    let ordered_offsets: ScalarBuffer<i32> = (0..PARENT as i32).map(|i| i * 4).collect();
    let ordered_sizes: ScalarBuffer<i32> = (0..PARENT).map(|_| 4).collect();
    let ordered_list_views = ListViewArray::new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        ordered_offsets,
        ordered_sizes,
        Arc::new(create_primitive_array::<Int32Type>(PARENT * 4, 0.0)),
        None,
    );
    let minimal_list_views = minify(&ordered_list_views).unwrap();
    bench(c, "listview already minimal", minimal_list_views.as_ref());

    let rand_offsets: ScalarBuffer<i32> = (0..PARENT)
        .map(|_| rng.random_range(0..PARENT as i32 - 8))
        .collect();
    let rand_sizes: ScalarBuffer<i32> = (0..PARENT).map(|_| rng.random_range(0..8)).collect();
    let rand_list_views = ListViewArray::new(
        Arc::new(Field::new_list_field(DataType::Int32, true)),
        rand_offsets,
        rand_sizes,
        Arc::new(create_primitive_array::<Int32Type>(PARENT, 0.0)),
        None,
    );
    bench(c, "listview random", mid(&rand_list_views).as_ref());

    // Ordered (already minimal) and random dense Union
    let minimal_union = minify(&dense_union(PARENT)).unwrap();
    bench(c, "dense union already minimal", minimal_union.as_ref());
    let rand_union = random_dense_union(PARENT);
    bench(c, "dense union random", mid(&rand_union).as_ref());

    // Hidden rows: Struct (no nulls vs. 50% nulls hiding non-empty strings)
    let struct_fields = Fields::from(vec![
        Field::new("i", DataType::Int32, false),
        Field::new("s", DataType::Utf8, false),
    ]);
    let struct_no_nulls = minify(&StructArray::new(
        struct_fields.clone(),
        vec![
            Arc::new(create_primitive_array::<Int32Type>(SLICE, 0.0)),
            Arc::new(create_string_array::<i32>(SLICE, 0.0)),
        ],
        None,
    ))
    .unwrap();
    bench(c, "struct no nulls", struct_no_nulls.as_ref());

    let struct_with_nulls = StructArray::new(
        struct_fields,
        vec![
            Arc::new(create_primitive_array::<Int32Type>(SLICE, 0.0)),
            Arc::new(create_string_array::<i32>(SLICE, 0.0)),
        ],
        Some(NullBuffer::from_iter((0..SLICE).map(|i| i % 2 == 0))),
    );
    bench(c, "struct with null rows", &struct_with_nulls);

    // Hidden rows: FixedSizeList with 50% null parent rows
    let fsl = FixedSizeListArray::new(
        Arc::new(Field::new_list_field(DataType::Utf8, false)),
        4,
        Arc::new(create_string_array::<i32>(SLICE * 4, 0.0)),
        Some(NullBuffer::from_iter((0..SLICE).map(|i| i % 2 == 0))),
    );
    bench(c, "fixed size list with null rows", &fsl);

    // Hidden rows: SparseUnion where half of the string child rows are unselected
    let sparse_fields = UnionFields::try_new(
        [0, 1],
        [
            Field::new("i", DataType::Int32, false),
            Field::new("s", DataType::Utf8, false),
        ],
    )
    .unwrap();
    let sparse_union = UnionArray::try_new(
        sparse_fields,
        (0..SLICE).map(|i| (i % 2) as i8).collect(),
        None,
        vec![
            Arc::new(create_primitive_array::<Int32Type>(SLICE, 0.0)),
            Arc::new(create_string_array::<i32>(SLICE, 0.0)),
        ],
    )
    .unwrap();
    bench(c, "sparse union", &sparse_union);

    // Dictionary: duplicate values vs. already-unique minimal values
    let dup_values =
        StringArray::from_iter_values((0..1000).map(|i| format!("value_{:04}", i % 64)));
    let dup_keys = Int32Array::from_iter_values((0..SLICE as i32).map(|i| i % 1000));
    let dup_dict = DictionaryArray::<Int32Type>::try_new(dup_keys, Arc::new(dup_values)).unwrap();
    bench(c, "dictionary<utf8> duplicate values", &dup_dict);

    let uniq_values = StringArray::from_iter_values((0..1000).map(|i| format!("value_{i:06}")));
    let uniq_keys = Int32Array::from_iter_values((0..SLICE as i32).map(|i| i % 1000));
    let uniq_dict =
        minify(&DictionaryArray::<Int32Type>::try_new(uniq_keys, Arc::new(uniq_values)).unwrap())
            .unwrap();
    bench(
        c,
        "dictionary<utf8> unique already minimal",
        uniq_dict.as_ref(),
    );

    // Run-end encoded: adjacent equal runs vs. already minimal distinct runs
    let ree_ends = Int32Array::from_iter_values((1..=SLICE as i32 / 4).map(|i| i * 4));
    let eq_run_vals = Int64Array::from_iter_values((0..SLICE / 4).map(|i| (i / 4) as i64));
    let eq_runs = RunArray::<Int32Type>::try_new(&ree_ends, &eq_run_vals).unwrap();
    bench(c, "run end encoded adjacent equal runs", &eq_runs);

    let distinct_run_vals = Int64Array::from_iter_values(0..(SLICE / 4) as i64);
    let minimal_runs =
        minify(&RunArray::<Int32Type>::try_new(&ree_ends, &distinct_run_vals).unwrap()).unwrap();
    bench(c, "run end encoded already minimal", minimal_runs.as_ref());

    // Shared byte views: 4,096 rows pointing at one 4 KiB slice (gc vs. minify)
    let shared_buf = Buffer::from_vec(vec![b'a'; 4096]);
    let shared_view = builder::make_view(shared_buf.as_slice(), 0, 0);
    let shared_views =
        StringViewArray::try_new(vec![shared_view; 4096].into(), vec![shared_buf], None).unwrap();
    bench(c, "utf8view shared views", &shared_views);
    c.bench_function("gc utf8view shared views", |b| {
        b.iter(|| hint::black_box(shared_views.gc()))
    });
}

criterion_group!(benches, add_benchmark, add_extra, add_followups);
criterion_main!(benches);
