// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Exports and re-imports chunks through the C Stream Interface, either directly or wrapped
//! in one-column record batches.

use std::hint::black_box;
use std::sync::Arc;

use arrow_array::ffi_stream::{ArrayStreamReader, FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::{
    Array, ArrayIterator, ArrayRef, Int32Array, RecordBatch, RecordBatchIterator, StringViewArray,
};
use arrow_schema::{Field, Schema};
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

const NUM_CHUNKS: usize = 100;

#[derive(Clone, Copy)]
enum Nulls {
    None,
    Present,
    /// Sliced within a byte, so that exporting has to copy the validity bitmap.
    Sliced,
}

fn slice_for(rows: usize, nulls: Nulls, build: impl Fn(usize) -> ArrayRef) -> ArrayRef {
    match nulls {
        Nulls::None | Nulls::Present => build(rows),
        Nulls::Sliced => build(rows + 3).slice(3, rows),
    }
}

/// Whether value `i` is valid: with nulls, every other one is.
fn is_valid(i: usize, nulls: Nulls) -> bool {
    matches!(nulls, Nulls::None) || i % 2 == 0
}

fn int32(rows: usize, nulls: Nulls) -> ArrayRef {
    slice_for(rows, nulls, |len| {
        let values = (0..len).map(|i| is_valid(i, nulls).then_some(i as i32));
        Arc::new(values.collect::<Int32Array>())
    })
}

fn utf8_view(rows: usize, nulls: Nulls) -> ArrayRef {
    slice_for(rows, nulls, |len| {
        let values =
            (0..len).map(|i| is_valid(i, nulls).then(|| format!("string number {i} out of line")));
        Arc::new(values.collect::<StringViewArray>())
    })
}

type BuildChunk = fn(usize, Nulls) -> ArrayRef;

fn bench_ffi_stream(c: &mut Criterion) {
    let types: [(&str, BuildChunk); 2] = [("Int32", int32), ("Utf8View", utf8_view)];
    let nulls = [
        ("no_nulls", Nulls::None),
        ("nulls", Nulls::Present),
        ("nulls_sliced", Nulls::Sliced),
    ];

    for (type_name, build) in types {
        for (nulls_name, nulls) in nulls {
            let mut group = c.benchmark_group(format!("ffi_stream/{type_name}/{nulls_name}"));
            group.throughput(Throughput::Elements(NUM_CHUNKS as u64));

            for rows in [1, 1024, 65536] {
                let chunks = (0..NUM_CHUNKS)
                    .map(|_| build(rows, nulls))
                    .collect::<Vec<_>>();
                let field = Arc::new(Field::new("a", chunks[0].data_type().clone(), true));

                group.bench_function(BenchmarkId::new("array_reader", rows), |b| {
                    b.iter_batched(
                        || ArrayIterator::new(chunks.clone().into_iter().map(Ok), field.clone()),
                        |reader| {
                            let stream = FFI_ArrowArrayStream::from_array_reader(Box::new(reader));
                            for array in ArrayStreamReader::try_new(stream).unwrap() {
                                black_box(array.unwrap());
                            }
                        },
                        BatchSize::SmallInput,
                    );
                });

                let schema = Arc::new(Schema::new(vec![field.clone()]));
                let batches = chunks
                    .iter()
                    .map(|chunk| RecordBatch::try_new(schema.clone(), vec![chunk.clone()]).unwrap())
                    .collect::<Vec<_>>();

                group.bench_function(BenchmarkId::new("record_batch_reader", rows), |b| {
                    b.iter_batched(
                        || {
                            RecordBatchIterator::new(
                                batches.clone().into_iter().map(Ok),
                                schema.clone(),
                            )
                        },
                        |reader| {
                            let stream = FFI_ArrowArrayStream::new(Box::new(reader));
                            for batch in RecordBatchStreamReader::try_new(stream).unwrap() {
                                black_box(batch.unwrap());
                            }
                        },
                        BatchSize::SmallInput,
                    );
                });
            }
        }
    }
}

criterion_group!(benches, bench_ffi_stream);
criterion_main!(benches);
