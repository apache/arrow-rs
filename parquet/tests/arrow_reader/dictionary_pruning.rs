// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;
use arrow::compute::{cast, is_not_null, is_null, kernels::cmp::eq};
use arrow_array::cast::AsArray;
use arrow_schema::ArrowError;
use bytes::Bytes;
use parquet::arrow::{ProjectionMask, arrow_reader::*};
use parquet::basic::{Encoding, PageType};
use std::sync::Mutex;

fn write(values: ArrayRef, props: WriterProperties) -> Bytes {
    let ids = Int32Array::from_iter_values(0..values.len() as i32);
    let batch =
        RecordBatch::try_from_iter([("k", values), ("id", Arc::new(ids) as ArrayRef)]).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap().into()
}

fn check(
    data: Bytes,
    opts: ArrowReaderOptions,
    pred: fn(&dyn Array) -> Result<BooleanArray, ArrowError>,
    calls: &[usize],
    ids: &[i32],
) {
    let b = ParquetRecordBatchReaderBuilder::try_new_with_options(data, opts).unwrap();
    let field = b.schema().field(0).clone();
    let sizes = Arc::new(Mutex::new(vec![]));
    let seen = sizes.clone();
    let p = ArrowPredicateFn::new(
        ProjectionMask::leaves(b.parquet_schema(), [0]),
        move |batch| {
            assert_eq!(batch.schema().field(0), &field);
            seen.lock().unwrap().push(batch.num_rows());
            pred(batch.column(0).as_ref())
        },
    )
    .with_dictionary_pruning();
    let reader = b
        .with_row_filter(RowFilter::new(vec![Box::new(p)]))
        .with_batch_size(10000)
        .build()
        .unwrap();
    let mut output = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let ids = batch.column(1).as_primitive::<Int32Type>();
        output.extend_from_slice(ids.values());
    }
    assert_eq!(output, ids);
    assert_eq!(*sizes.lock().unwrap(), calls);
}

#[test]
fn exact_dictionary_types() {
    use DataType::*;
    let props = WriterProperties::builder();
    #[cfg(feature = "snap")]
    let props = props.set_compression(parquet::basic::Compression::SNAPPY);
    let props = props.build();
    let keys = Int32Array::from_iter_values((0..10000).map(|i| i % 5));
    let numbers = [Int32, Int64, Float32, Float64];
    let strings = [Utf8, LargeUtf8, Utf8View];
    let binaries = [Binary, LargeBinary, BinaryView, FixedSizeBinary(1)];
    let text = cast(&keys, &Utf8).unwrap();
    let bytes = cast(&text, &Binary).unwrap();
    for (types, source) in [
        (numbers.as_slice(), &keys as &dyn Array),
        (&strings, text.as_ref()),
        (&binaries, bytes.as_ref()),
    ] {
        for ty in types {
            let data = write(cast(source, ty).unwrap(), props.clone());
            // Works with default mask-only encoding stats and full stats alike.
            for mask in [true, false] {
                let opts = ArrowReaderOptions::new().with_encoding_stats_as_mask(mask);
                check(data.clone(), opts, is_null, &[5], &[]);
            }
        }
    }
}

#[test]
fn null_is_a_possible_value() {
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::None)
        .build();
    let data = write(
        Arc::new(StringArray::from(vec![Some("a"), None, Some("a")])),
        props.clone(),
    );
    check(
        data.clone(),
        ArrowReaderOptions::new(),
        is_null,
        &[2, 3],
        &[1],
    );
    check(
        data,
        ArrowReaderOptions::new(),
        is_not_null,
        &[2, 3],
        &[0, 2],
    );
    let data = write(Arc::new(StringArray::new_null(3)), props);
    check(
        data.clone(),
        ArrowReaderOptions::new(),
        is_null,
        &[1],
        &[0, 1, 2],
    );
    let foo = |a: &dyn Array| eq(&a, &StringArray::new_scalar("foo"));
    check(data, ArrowReaderOptions::new(), foo, &[1], &[]);
}

#[test]
fn plain_fallback_and_missing_stats() {
    let keys = Arc::new(Int32Array::from_iter_values(0..100));
    let props = WriterProperties::builder()
        .set_write_batch_size(10)
        .set_dictionary_page_size_limit(16)
        .build();
    let data = write(keys.clone(), props);
    let full = ArrowReaderOptions::new().with_encoding_stats_as_mask(false);
    let b =
        ParquetRecordBatchReaderBuilder::try_new_with_options(data.clone(), full.clone()).unwrap();
    let col = b.metadata().row_group(0).column(0);
    assert!(col.dictionary_page_offset().is_some());
    assert!(
        col.page_encoding_stats()
            .unwrap()
            .iter()
            .any(|s| s.page_type == PageType::DATA_PAGE && s.encoding == Encoding::PLAIN)
    );
    let last = |a: &dyn Array| eq(&a, &Int32Array::new_scalar(99));
    check(data.clone(), ArrowReaderOptions::new(), last, &[100], &[99]);
    check(data, full.clone(), last, &[100], &[99]);
    let opts =
        full.with_encoding_stats_policy(parquet::file::metadata::ParquetStatisticsPolicy::SkipAll);
    let data = write(keys, WriterProperties::default());
    check(data, opts, last, &[100], &[99]);
}

#[cfg(feature = "async")]
#[tokio::test]
async fn cached_output_after_all_true() {
    use futures::TryStreamExt;
    use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(100))
        .build();
    let keys = Int32Array::from_iter_values((0..200).map(|i| i / 100));
    let data = write(Arc::new(keys), props);
    for multi in [false, true] {
        let input = std::io::Cursor::new(data.clone());
        let b = ParquetRecordBatchStreamBuilder::new_with_options(input, ArrowReaderOptions::new())
            .await
            .unwrap();
        let first =
            ArrowPredicateFn::new(ProjectionMask::leaves(b.parquet_schema(), [0]), |batch| {
                assert_eq!(batch.num_rows(), 1);
                eq(batch.column(0), &Int32Array::new_scalar(1))
            })
            .with_dictionary_pruning();
        let mask = if multi {
            ProjectionMask::all()
        } else {
            ProjectionMask::leaves(b.parquet_schema(), [1])
        };
        let second = ArrowPredicateFn::new(mask, |batch| {
            assert_eq!(batch.num_rows(), 100);
            eq(
                batch.columns().last().unwrap(),
                &Int32Array::new_scalar(142),
            )
        });
        let second = if multi {
            second.with_dictionary_pruning()
        } else {
            second
        };
        let batches: Vec<_> = b
            .with_row_filter(RowFilter::new(vec![Box::new(first), Box::new(second)]))
            .with_max_predicate_cache_size(1024 * 1024)
            .build()
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].column(0).as_ref(), &Int32Array::from(vec![1]));
        assert_eq!(batches[0].column(1).as_ref(), &Int32Array::from(vec![142]));
    }
}

#[test]
fn prior_selection_across_row_groups() {
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(4))
        .build();
    // Mixed (followed by more groups), AllTrue, fully skipped, AllFalse.
    let keys = Int32Array::from(vec![1, 3, 1, 3, 1, 1, 1, 1, 2, 2, 2, 2, 0, 0, 0, 0]);
    let data = write(Arc::new(keys), props);
    let read = |prune| {
        let b = ParquetRecordBatchReaderBuilder::try_new_with_options(
            data.clone(),
            ArrowReaderOptions::new(),
        )
        .unwrap();
        let calls = Arc::new(Mutex::new(vec![]));
        let seen = calls.clone();
        let mut p = ArrowPredicateFn::new(
            ProjectionMask::leaves(b.parquet_schema(), [0]),
            move |batch| {
                let keys = batch.column(0).as_primitive::<Int32Type>();
                seen.lock().unwrap().push(keys.values().to_vec());
                eq(keys, &Int32Array::new_scalar(1))
            },
        );
        if prune {
            p = p.with_dictionary_pruning();
        }
        let selection = vec![
            RowSelector::skip(1),
            RowSelector::select(6),
            RowSelector::skip(5),
            RowSelector::select(4),
        ];
        let batches = b
            .with_row_selection(selection.into())
            .with_row_filter(RowFilter::new(vec![Box::new(p)]))
            .build()
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        if prune {
            assert_eq!(
                *calls.lock().unwrap(),
                [vec![1, 3], vec![3, 1, 3], vec![1], vec![0]]
            );
        }
        batches
    };
    let batches = read(true);
    assert_eq!(batches, read(false));
    let ids = batches[0].column(1).as_primitive::<Int32Type>();
    assert_eq!(ids.values(), &[2, 4, 5, 6]);
}
