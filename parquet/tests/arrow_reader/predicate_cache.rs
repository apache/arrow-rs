// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Test for predicate cache in Parquet Arrow reader

use super::io::TestReader;
use arrow::array::Array;
use arrow::array::ArrayRef;
use arrow::array::Int64Array;
use arrow::compute::and;
use arrow::compute::kernels::cmp::{gt, lt};
use arrow::util::test_util::parquet_test_data;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{RecordBatch, StringArray, StringViewArray, StructArray};
use arrow_schema::{DataType, Field};
use bytes::Bytes;
use futures::StreamExt;
use parquet::arrow::arrow_reader::metrics::ArrowReaderMetrics;
use parquet::arrow::arrow_reader::{
    ArrowPredicateFn, ArrowReaderOptions, RowFilter, RowSelection, RowSelectionPolicy, RowSelector,
};
use parquet::arrow::arrow_reader::{ArrowReaderBuilder, ParquetRecordBatchReaderBuilder};
use parquet::arrow::{ArrowWriter, ParquetRecordBatchStreamBuilder, ProjectionMask};
use parquet::file::properties::WriterProperties;
use std::sync::Arc;
use std::sync::LazyLock;

#[tokio::test]
async fn test_default_read() {
    // The cache is not used without predicates, so we expect 0 records read from cache
    let test = ParquetPredicateCacheTest::new().with_expected_records_read_from_cache(0);
    let sync_builder = test.sync_builder();
    test.run_sync(sync_builder);
    let async_builder = test.async_builder().await;
    test.run_async(async_builder).await;
}

#[tokio::test]
async fn test_async_cache_with_filters() {
    let test = ParquetPredicateCacheTest::new().with_expected_records_read_from_cache(49);
    let async_builder = test.async_builder().await.add_project_ab_and_filter_b();
    test.run_async(async_builder).await;
}

#[tokio::test]
async fn test_sync_cache_with_filters() {
    let test = ParquetPredicateCacheTest::new()
        // The sync reader does not use the cache. See https://github.com/apache/arrow-rs/issues/8000
        .with_expected_records_read_from_cache(0);

    let sync_builder = test.sync_builder().add_project_ab_and_filter_b();
    test.run_sync(sync_builder);
}

#[tokio::test]
async fn test_cache_disabled_with_filters() {
    // expect no records to be read from cache, because the cache is disabled
    let test = ParquetPredicateCacheTest::new().with_expected_records_read_from_cache(0);
    let sync_builder = test
        .sync_builder()
        .with_max_predicate_cache_size(0)
        .add_project_ab_and_filter_b();
    test.run_sync(sync_builder);

    let async_builder = test
        .async_builder()
        .await
        .with_max_predicate_cache_size(0)
        .add_project_ab_and_filter_b();
    test.run_async(async_builder).await;
}

#[tokio::test]
async fn test_cache_projection_excludes_nested_columns() {
    let test = ParquetPredicateCacheTest::new_nested().with_expected_records_read_from_cache(0);

    let sync_builder = test.sync_builder().add_nested_filter();
    test.run_sync(sync_builder);

    let async_builder = test.async_builder().await.add_nested_filter();
    test.run_async(async_builder).await;
}

/// With a sparse selection, the output reads the cached predicate column from
/// the cache only, and the result equals a read without the cache.
#[tokio::test]
async fn test_async_cache_with_sparse_selection_matches_uncached() {
    let read = |max_cache_size: usize| async move {
        let metrics = ArrowReaderMetrics::enabled();
        let builder = ParquetPredicateCacheTest::new().async_builder().await;
        let schema_descr = builder.metadata().file_metadata().schema_descr_ptr();
        // Rows 10..20, 150..160, 210..220 and 390..400
        let selection = RowSelection::from(vec![
            RowSelector::skip(10),
            RowSelector::select(10),
            RowSelector::skip(130),
            RowSelector::select(10),
            RowSelector::skip(50),
            RowSelector::select(10),
            RowSelector::skip(170),
            RowSelector::select(10),
        ]);
        let odd_b = ArrowPredicateFn::new(
            ProjectionMask::columns(&schema_descr, ["b"]),
            |batch: RecordBatch| {
                let b = batch.column(0).as_primitive::<Int64Type>();
                Ok(b.iter().map(|v| v.map(|v| v % 2 == 1)).collect())
            },
        );
        let stream = builder
            .with_batch_size(7)
            .with_projection(ProjectionMask::columns(&schema_descr, ["a", "b"]))
            .with_row_selection(selection)
            // A mask policy decodes unselected rows too. Selectors make
            // the inner read counts exact.
            .with_row_selection_policy(RowSelectionPolicy::Selectors)
            .with_row_filter(RowFilter::new(vec![Box::new(odd_b)]))
            .with_max_predicate_cache_size(max_cache_size)
            .with_metrics(metrics.clone())
            .build()
            .unwrap();
        let batches: Vec<RecordBatch> = stream.map(|b| b.unwrap()).collect().await;
        let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        (batch, metrics)
    };

    let (cached, metrics) = read(usize::MAX).await;
    let (uncached, _) = read(0).await;
    assert_eq!(cached, uncached);
    let b = cached.column(1).as_primitive::<Int64Type>();
    let expected: Vec<i64> = [10..20, 150..160, 210..220, 390..400]
        .into_iter()
        .flatten()
        .map(|row| row + 400)
        .filter(|b| b % 2 == 1)
        .collect();
    assert_eq!(b.values().to_vec(), expected);
    // The predicate decodes the 40 selected rows of `b` once. The output
    // reads the 20 rows that pass the filter from the cache.
    assert_eq!(metrics.records_read_from_inner(), Some(40));
    assert_eq!(metrics.records_read_from_cache(), Some(20));
}

/// Reads with the cache equal reads without it, for every selection policy,
/// cache size and batch size, with two predicates on the same column.
#[tokio::test]
async fn test_cache_matches_uncached_across_policies() {
    use rand::{RngExt, SeedableRng, rngs::StdRng};

    const ROWS: usize = 3000;
    let mut rng = StdRng::seed_from_u64(42);
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(
        (0..ROWS).map(|_| rng.random_range(0..100)),
    ));
    let s: ArrayRef =
        Arc::new(StringArray::from_iter((0..ROWS).map(|i| {
            (i % 7 != 0).then(|| format!("value {i} {}", "x".repeat(i % 13)))
        })));
    let batch = RecordBatch::try_from_iter([("x", x), ("s", s)]).unwrap();
    let mut output = Vec::new();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1000))
        .set_data_page_row_count_limit(64)
        .set_write_batch_size(64)
        .build();
    let mut writer = ArrowWriter::try_new(&mut output, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let bytes = Bytes::from(output);

    // Alternating runs of 1 to 150 rows, so that selectors skip whole pages
    let mut selectors = vec![];
    let mut total = 0;
    while total < ROWS {
        let len = rng.random_range(1..150).min(ROWS - total);
        selectors.push(if selectors.len() % 2 == 0 {
            RowSelector::skip(len)
        } else {
            RowSelector::select(len)
        });
        total += len;
    }
    let selection = RowSelection::from(selectors);

    let read = |policy: RowSelectionPolicy, max_cache_size: usize, batch_size: usize| {
        let bytes = bytes.clone();
        let selection = selection.clone();
        async move {
            let metrics = ArrowReaderMetrics::enabled();
            let options = ArrowReaderOptions::new()
                .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Required);
            let builder =
                ParquetRecordBatchStreamBuilder::new_with_options(TestReader::new(bytes), options)
                    .await
                    .unwrap();
            let schema_descr = builder.metadata().file_metadata().schema_descr_ptr();
            let x_mask = ProjectionMask::columns(&schema_descr, ["x"]);
            let first = ArrowPredicateFn::new(x_mask.clone(), |batch: RecordBatch| {
                let x = batch.column(0).as_primitive::<Int64Type>();
                Ok(x.iter().map(|v| v.map(|v| v % 3 != 0)).collect())
            });
            let second = ArrowPredicateFn::new(x_mask, |batch: RecordBatch| {
                let x = batch.column(0).as_primitive::<Int64Type>();
                Ok(x.iter().map(|v| v.map(|v| v < 60)).collect())
            });
            // A predicate on the string column, so that the output reads
            // string entries that hold skipped rows
            let s_mask = ProjectionMask::columns(&schema_descr, ["s"]);
            let third = ArrowPredicateFn::new(s_mask, |batch: RecordBatch| {
                let s = batch.column(0).as_string::<i32>();
                Ok(s.iter()
                    .map(|v| Some(v.is_none_or(|v| v.len() % 3 != 0)))
                    .collect())
            });
            let stream = builder
                .with_batch_size(batch_size)
                .with_row_selection(selection)
                .with_row_selection_policy(policy)
                .with_row_filter(RowFilter::new(vec![
                    Box::new(first),
                    Box::new(second),
                    Box::new(third),
                ]))
                .with_max_predicate_cache_size(max_cache_size)
                .with_metrics(metrics.clone())
                .build()
                .unwrap();
            let batches: Vec<RecordBatch> = stream.map(|b| b.unwrap()).collect().await;
            let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
            (batch, metrics.records_read_from_cache().unwrap())
        }
    };

    let policies = [
        RowSelectionPolicy::Selectors,
        RowSelectionPolicy::Mask,
        RowSelectionPolicy::Auto { threshold: 32 },
    ];
    for policy in policies {
        for batch_size in [7, 256] {
            let (expected, _) = read(policy, 0, batch_size).await;
            assert!(expected.num_rows() > 0);
            for max_cache_size in [5_000, usize::MAX] {
                let (actual, from_cache) = read(policy, max_cache_size, batch_size).await;
                let case = format!("{policy:?} batch {batch_size} cache {max_cache_size}");
                assert_eq!(actual, expected, "{case}");
                assert!(from_cache > 0, "{case}");
            }
        }
    }
}

/// Regression: cache must match no-cache for a nullable single-leaf struct.
#[tokio::test]
async fn test_async_predicate_on_single_leaf_nullable_struct() {
    // Rows: b = NULL, then b.aa = "hello".
    let aa: StringArray = StringArray::from(vec!["padding", "hello"]);
    let nulls = arrow_buffer::NullBuffer::from(vec![false, true]);
    let b = StructArray::new(
        vec![Arc::new(Field::new("aa", DataType::Utf8, false))].into(),
        vec![Arc::new(aa) as ArrayRef],
        Some(nulls),
    );
    let input_batch = RecordBatch::try_from_iter([("b", Arc::new(b) as ArrayRef)]).unwrap();

    let mut output = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut output, input_batch.schema(), None).unwrap();
    writer.write(&input_batch).unwrap();
    writer.close().unwrap();
    let bytes = Bytes::from(output);

    // Since `aa` is required, `b.aa IS NULL` means `b` is NULL.
    let build_is_null_filter = |schema_descr: &parquet::schema::types::SchemaDescPtr| -> RowFilter {
        let mask = ProjectionMask::leaves(schema_descr, vec![0]);
        let predicate = ArrowPredicateFn::new(mask.clone(), |batch: RecordBatch| {
            let struct_arr = batch.column(0).as_struct();
            let leaf = struct_arr.column(0);
            Ok((0..batch.num_rows())
                .map(|i| struct_arr.is_null(i) || leaf.is_null(i))
                .collect::<arrow_array::BooleanArray>())
        });
        RowFilter::new(vec![Box::new(predicate)])
    };

    // Default cache.
    let reader = TestReader::new(bytes.clone());
    let async_builder =
        ParquetRecordBatchStreamBuilder::new_with_options(reader, ArrowReaderOptions::default())
            .await
            .unwrap();
    let schema_descr = async_builder.metadata().file_metadata().schema_descr_ptr();
    let async_builder = async_builder
        .with_projection(ProjectionMask::leaves(&schema_descr, vec![0]))
        .with_row_filter(build_is_null_filter(&schema_descr));
    let mut stream = async_builder.build().unwrap();
    let mut row_count_cached = 0;
    while let Some(batch) = stream.next().await {
        row_count_cached += batch.unwrap().num_rows();
    }

    // Cache disabled.
    let reader = TestReader::new(bytes.clone());
    let async_builder =
        ParquetRecordBatchStreamBuilder::new_with_options(reader, ArrowReaderOptions::default())
            .await
            .unwrap();
    let schema_descr = async_builder.metadata().file_metadata().schema_descr_ptr();
    let async_builder = async_builder
        .with_projection(ProjectionMask::leaves(&schema_descr, vec![0]))
        .with_row_filter(build_is_null_filter(&schema_descr))
        .with_max_predicate_cache_size(0);
    let mut stream = async_builder.build().unwrap();
    let mut row_count_uncached = 0;
    while let Some(batch) = stream.next().await {
        row_count_uncached += batch.unwrap().num_rows();
    }

    assert_eq!(
        row_count_uncached, 1,
        "control: with cache disabled the predicate must match exactly one row (parent NULL)"
    );
    assert_eq!(
        row_count_cached, row_count_uncached,
        "cached reader must match uncached reader; \
         got {row_count_cached} cached vs {row_count_uncached} uncached. \
         single-leaf struct roots must stay out of the cache."
    );
}

/// Regression: cache must match no-cache for a repeated primitive root, which reads as a list.
#[tokio::test]
async fn test_async_predicate_on_repeated_primitive_root() {
    // `REPEATED INT32 Int32_list` with rows [0, 1, 2, 3], [], [4], [5, 6, 7, 8]
    let path = format!("{}/repeated_primitive_no_list.parquet", parquet_test_data());
    let bytes = Bytes::from(std::fs::read(path).unwrap());

    let count_non_empty_rows = |max_predicate_cache_size: Option<usize>| {
        let bytes = bytes.clone();
        async move {
            let builder = ParquetRecordBatchStreamBuilder::new_with_options(
                TestReader::new(bytes),
                ArrowReaderOptions::default(),
            )
            .await
            .unwrap();
            let schema_descr = builder.metadata().file_metadata().schema_descr_ptr();
            let mask = ProjectionMask::leaves(&schema_descr, vec![0]);
            let predicate = ArrowPredicateFn::new(mask.clone(), |batch: RecordBatch| {
                let values = batch.column(0).as_list::<i32>();
                Ok((0..batch.num_rows())
                    .map(|i| values.value_length(i) > 0)
                    .collect::<arrow_array::BooleanArray>())
            });
            let mut builder = builder
                .with_projection(mask)
                .with_row_filter(RowFilter::new(vec![Box::new(predicate)]));
            if let Some(size) = max_predicate_cache_size {
                builder = builder.with_max_predicate_cache_size(size);
            }
            let mut stream = builder.build().unwrap();
            let mut rows = 0;
            while let Some(batch) = stream.next().await {
                rows += batch.unwrap().num_rows();
            }
            rows
        }
    };

    assert_eq!(count_non_empty_rows(Some(0)).await, 3);
    assert_eq!(count_non_empty_rows(None).await, 3);
}

// --  Begin test infrastructure --

/// A test parquet file
struct ParquetPredicateCacheTest {
    bytes: Bytes,
    expected_records_read_from_cache: usize,
}
impl ParquetPredicateCacheTest {
    /// Create a new `TestParquetFile` with:
    /// 3 columns: "a", "b", "c"
    ///
    /// 2 row groups, each with 200 rows
    /// each data page has 100 rows
    ///
    /// Values of column "a" are 0..399
    /// Values of column "b" are 400..799
    /// Values of column "c" are alternating strings of length 12 and longer
    fn new() -> Self {
        Self {
            bytes: TEST_FILE_DATA.clone(),
            expected_records_read_from_cache: 0,
        }
    }

    /// Create a new `TestParquetFile` with
    /// 2 columns:
    ///
    /// * string column `a`
    /// * nested struct column `b { aa, bb }`
    fn new_nested() -> Self {
        Self {
            bytes: NESTED_TEST_FILE_DATA.clone(),
            expected_records_read_from_cache: 0,
        }
    }

    /// Set the expected number of records read from the cache
    fn with_expected_records_read_from_cache(
        mut self,
        expected_records_read_from_cache: usize,
    ) -> Self {
        self.expected_records_read_from_cache = expected_records_read_from_cache;
        self
    }

    /// Return a [`ParquetRecordBatchReaderBuilder`] for reading this file
    fn sync_builder(&self) -> ParquetRecordBatchReaderBuilder<Bytes> {
        let reader = self.bytes.clone();
        ParquetRecordBatchReaderBuilder::try_new_with_options(reader, ArrowReaderOptions::default())
            .expect("ParquetRecordBatchReaderBuilder")
    }

    /// Return a [`ParquetRecordBatchReaderBuilder`] for reading this file
    async fn async_builder(&self) -> ParquetRecordBatchStreamBuilder<TestReader> {
        let reader = TestReader::new(self.bytes.clone());
        ParquetRecordBatchStreamBuilder::new_with_options(reader, ArrowReaderOptions::default())
            .await
            .unwrap()
    }

    /// Build the reader from the specified builder, reading all batches from it,
    /// and asserts the
    fn run_sync(&self, builder: ParquetRecordBatchReaderBuilder<Bytes>) {
        let metrics = ArrowReaderMetrics::enabled();

        let reader = builder.with_metrics(metrics.clone()).build().unwrap();
        for batch in reader {
            match batch {
                Ok(_) => {}
                Err(e) => panic!("Error reading batch: {e}"),
            }
        }
        self.verify_metrics(metrics)
    }

    /// Build the reader from the specified builder, reading all batches from it,
    /// and asserts the
    async fn run_async(&self, builder: ParquetRecordBatchStreamBuilder<TestReader>) {
        let metrics = ArrowReaderMetrics::enabled();

        let mut stream = builder.with_metrics(metrics.clone()).build().unwrap();
        while let Some(batch) = stream.next().await {
            match batch {
                Ok(_) => {}
                Err(e) => panic!("Error reading batch: {e}"),
            }
        }
        self.verify_metrics(metrics)
    }

    fn verify_metrics(&self, metrics: ArrowReaderMetrics) {
        let Self {
            bytes: _,
            expected_records_read_from_cache,
        } = self;

        let read_from_cache = metrics
            .records_read_from_cache()
            .expect("Metrics enabled, so should have metrics");

        assert_eq!(
            &read_from_cache, expected_records_read_from_cache,
            "Expected {expected_records_read_from_cache} records read from cache, but got {read_from_cache}"
        );
    }
}

/// Create a parquet file in memory for testing. See [`test_file`] for details.
static TEST_FILE_DATA: LazyLock<Bytes> = LazyLock::new(|| {
    // Input batch has 400 rows, with 3 columns: "a", "b", "c"
    // Note c is a different types (so the data page sizes will be different)
    let a: ArrayRef = Arc::new(Int64Array::from_iter_values(0..400));
    let b: ArrayRef = Arc::new(Int64Array::from_iter_values(400..800));
    let c: ArrayRef = Arc::new(StringViewArray::from_iter_values((0..400).map(|i| {
        if i % 2 == 0 {
            format!("string_{i}")
        } else {
            format!("A string larger than 12 bytes and thus not inlined {i}")
        }
    })));

    let input_batch = RecordBatch::try_from_iter(vec![("a", a), ("b", b), ("c", c)]).unwrap();

    let mut output = Vec::new();

    let writer_options = WriterProperties::builder()
        .set_max_row_group_row_count(Some(200))
        .set_data_page_row_count_limit(100)
        .build();
    let mut writer =
        ArrowWriter::try_new(&mut output, input_batch.schema(), Some(writer_options)).unwrap();

    // since the limits are only enforced on batch boundaries, write the input
    // batch in chunks of 50
    let mut row_remain = input_batch.num_rows();
    while row_remain > 0 {
        let chunk_size = row_remain.min(50);
        let chunk = input_batch.slice(input_batch.num_rows() - row_remain, chunk_size);
        writer.write(&chunk).unwrap();
        row_remain -= chunk_size;
    }
    writer.close().unwrap();
    Bytes::from(output)
});

/// Build a ParquetFile with a
///
/// * string column `a`
/// * nested struct column `b { aa, bb }`
static NESTED_TEST_FILE_DATA: LazyLock<Bytes> = LazyLock::new(|| {
    const NUM_ROWS: usize = 100;
    let a: StringArray = (0..NUM_ROWS).map(|i| Some(format!("r{i}"))).collect();

    let aa: StringArray = (0..NUM_ROWS).map(|i| Some(format!("v{i}"))).collect();
    let bb: StringArray = (0..NUM_ROWS).map(|i| Some(format!("w{i}"))).collect();
    let b = StructArray::from(vec![
        (
            Arc::new(Field::new("aa", DataType::Utf8, true)),
            Arc::new(aa) as ArrayRef,
        ),
        (
            Arc::new(Field::new("bb", DataType::Utf8, true)),
            Arc::new(bb) as ArrayRef,
        ),
    ]);

    let input_batch = RecordBatch::try_from_iter([
        ("a", Arc::new(a) as ArrayRef),
        ("b", Arc::new(b) as ArrayRef),
    ])
    .unwrap();

    let mut output = Vec::new();
    let writer_options = None;
    let mut writer =
        ArrowWriter::try_new(&mut output, input_batch.schema(), writer_options).unwrap();
    writer.write(&input_batch).unwrap();
    writer.close().unwrap();
    Bytes::from(output)
});

trait ArrowReaderBuilderExt {
    /// Applies the following:
    /// 1. a projection selecting the "a" and "b" column
    /// 2. a row_filter applied to "b": 575 < "b" < 625 (select 1 data page from each row group)
    fn add_project_ab_and_filter_b(self) -> Self;

    /// Adds a row filter that projects the nested leaf column "b.aa" and
    /// returns true for all rows.
    fn add_nested_filter(self) -> Self;
}

impl<T> ArrowReaderBuilderExt for ArrowReaderBuilder<T> {
    fn add_project_ab_and_filter_b(self) -> Self {
        let schema_descr = self.metadata().file_metadata().schema_descr_ptr();

        // "b" > 575 and "b" < 625
        let row_filter = ArrowPredicateFn::new(
            ProjectionMask::columns(&schema_descr, ["b"]),
            |batch: RecordBatch| {
                let scalar_575 = Int64Array::new_scalar(575);
                let scalar_625 = Int64Array::new_scalar(625);
                let column = batch.column(0).as_primitive::<Int64Type>();
                and(&gt(column, &scalar_575)?, &lt(column, &scalar_625)?)
            },
        );

        self.with_projection(ProjectionMask::columns(&schema_descr, ["a", "b"]))
            .with_row_filter(RowFilter::new(vec![Box::new(row_filter)]))
    }

    fn add_nested_filter(self) -> Self {
        let schema_descr = self.metadata().file_metadata().schema_descr_ptr();

        // Build a RowFilter whose predicate projects a leaf under the nested root `b`
        // Leaf indices are depth-first; with schema [a, b.aa, b.bb] we pick index 1 (b.aa)
        let nested_leaf_mask = ProjectionMask::leaves(&schema_descr, vec![1]);

        let always_true = ArrowPredicateFn::new(nested_leaf_mask.clone(), |batch: RecordBatch| {
            Ok(arrow_array::BooleanArray::from(vec![
                true;
                batch.num_rows()
            ]))
        });
        let row_filter = RowFilter::new(vec![Box::new(always_true)]);

        self.with_projection(nested_leaf_mask)
            .with_row_filter(row_filter)
    }
}
