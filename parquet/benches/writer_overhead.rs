// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Benchmarks for writer per-column overhead at high column cardinality.
//!
//! These benchmarks measure the structural cost of creating, writing, and
//! closing a parquet file with many columns while keeping actual data
//! encoding negligible. This isolates overhead such as `WriterProperties`
//! per-column lookups, `GenericColumnWriter` allocation, metadata assembly,
//! and the per-column work repeated by every `write` call and every row group.

use criterion::{Criterion, criterion_group, criterion_main};
use std::hint::black_box;
use std::io::Empty;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow_array::{Float32Array, RecordBatch};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;

const COLUMN_COUNTS: &[usize] = &[1_000, 5_000, 10_000];

fn make_wide_schema(num_columns: usize) -> SchemaRef {
    let fields: Vec<Field> = (0..num_columns)
        .map(|i| Field::new(format!("c{i}"), DataType::Float32, false))
        .collect();
    Arc::new(Schema::new(fields))
}

fn make_single_row_batch(schema: &SchemaRef) -> RecordBatch {
    make_batch(schema, 1)
}

fn make_batch(schema: &SchemaRef, num_rows: usize) -> RecordBatch {
    let columns: Vec<Arc<dyn arrow_array::Array>> = (0..schema.fields().len())
        .map(|_| Arc::new(Float32Array::from(vec![0.0f32; num_rows])) as _)
        .collect();
    RecordBatch::try_new(schema.clone(), columns).unwrap()
}

/// Build WriterProperties with a per-column property set for every column,
/// populating the internal HashMap so that per-column lookups are exercised.
fn make_per_column_props(schema: &SchemaRef) -> WriterProperties {
    let mut builder = WriterProperties::builder().set_dictionary_enabled(false);
    for field in schema.fields() {
        builder = builder.set_column_compression(
            ColumnPath::from(field.name().as_str()),
            Compression::UNCOMPRESSED,
        );
    }
    builder.build()
}

/// Measures the per-column-writer overhead of a wide schema, by writing a
/// single one-row batch per file.
///
/// Writing one batch per file means this is dominated by column writer
/// construction and metadata assembly. [`bench_writer_repeated_batches`]
/// isolates the work that repeats on every batch instead.
fn bench_writer_overhead(c: &mut Criterion) {
    for &num_cols in COLUMN_COUNTS {
        let schema = make_wide_schema(num_cols);
        let batch = make_single_row_batch(&schema);
        let props = make_per_column_props(&schema);

        c.bench_function(&format!("writer_overhead/{num_cols}_cols"), |b| {
            b.iter(|| {
                let mut writer =
                    ArrowWriter::try_new(Empty::default(), schema.clone(), Some(props.clone()))
                        .unwrap();
                writer.write(black_box(&batch)).unwrap();
                black_box(writer.close()).unwrap();
            });
        });
    }
}

/// Measures the per-`write` (rather than per-column-writer) overhead of a wide
/// schema, by writing many small batches into a single row group.
///
/// This keeps the number of column writers fixed and increases the number of
/// `write` calls, isolating the work that repeats on every batch.
fn bench_writer_repeated_batches(c: &mut Criterion) {
    // Number of batches written per file, and the number of rows in each.
    const BATCH_COUNT: usize = 32;
    const BATCH_ROWS: usize = 32;

    // Kept below the widest case in `COLUMN_COUNTS` so that one iteration stays
    // well under a second.
    for &num_cols in &[1_000, 5_000] {
        let schema = make_wide_schema(num_cols);
        let batch = make_batch(&schema, BATCH_ROWS);
        let props = make_per_column_props(&schema);

        c.bench_function(
            &format!("writer_overhead/{num_cols}_cols/repeated_batches"),
            |b| {
                b.iter(|| {
                    let mut writer =
                        ArrowWriter::try_new(Empty::default(), schema.clone(), Some(props.clone()))
                            .unwrap();
                    for _ in 0..BATCH_COUNT {
                        writer.write(black_box(&batch)).unwrap();
                    }
                    black_box(writer.close()).unwrap();
                });
            },
        );
    }
}

/// Measures the per-row-group overhead of a wide schema, since column writers
/// are recreated for every row group.
fn bench_writer_many_row_groups(c: &mut Criterion) {
    const ROW_GROUP_COUNT: usize = 32;
    const ROW_GROUP_ROWS: usize = 32;

    // Skips 10,000 columns to keep each iteration well under a second.
    for &num_cols in &[1_000, 5_000] {
        let schema = make_wide_schema(num_cols);
        let batch = make_batch(&schema, ROW_GROUP_ROWS);
        let props = make_per_column_props(&schema);

        c.bench_function(
            &format!("writer_overhead/{num_cols}_cols/many_row_groups"),
            |b| {
                b.iter(|| {
                    let mut writer =
                        ArrowWriter::try_new(Empty::default(), schema.clone(), Some(props.clone()))
                            .unwrap();
                    for _ in 0..ROW_GROUP_COUNT {
                        writer.write(black_box(&batch)).unwrap();
                        writer.flush().unwrap();
                    }
                    black_box(writer.close()).unwrap();
                });
            },
        );
    }
}

criterion_group!(
    benches,
    bench_writer_overhead,
    bench_writer_repeated_batches,
    bench_writer_many_row_groups
);
criterion_main!(benches);
