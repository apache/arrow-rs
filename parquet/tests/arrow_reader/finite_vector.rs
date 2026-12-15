// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::compute::concat_batches;
use arrow::util::display::FormatOptions;
use arrow::util::pretty::pretty_format_batches_with_options;
use arrow::util::test_util::parquet_test_data;
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, FixedSizeListArray, Float16Array, Float32Array,
    Float64Array, Int16Array, Int32Array, Int64Array, RecordBatch, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use half::f16;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection, RowSelector,
};
use parquet::data_type::Int32Type;
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use std::fs::File;
use std::sync::Arc;

#[test]
fn finite_vector_interoperability_and_page_boundaries() {
    let expected_scalars = expected_scalar_vectors();
    let expected_schema = expected_fixture_schema(&expected_scalars);
    // V1 vector_float pages contain 3, 4, and 23 elements. Both of the first
    // two page boundaries split a five-element vector. Read one row at a time
    // and across batch boundaries.
    // V2 is read to cover its different page encodings.
    for (file_name, batch_size, expected_batch_sizes) in [
        ("finite_vector_v1.parquet", 1, vec![1; 6]),
        ("finite_vector_v1.parquet", 4, vec![4, 2]),
        ("finite_vector_v2.parquet", 4, vec![4, 2]),
    ] {
        let file = File::open(format!("{}/{file_name}", parquet_test_data())).unwrap();
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Skip);
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options).unwrap();
        assert_eq!(
            builder.schema().fields(),
            expected_schema.fields(),
            "{file_name}"
        );
        let batches = builder
            .with_batch_size(batch_size)
            .build()
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            expected_batch_sizes,
            "{file_name}, batch_size={batch_size}"
        );
        let actual = concat_batches(&expected_schema, &batches).unwrap();
        // projected out the scalar columns and compare to the expected values
        assert_eq!(
            actual.project(&(0..11).collect::<Vec<_>>()).unwrap(),
            expected_scalars,
            "{file_name}, batch_size={batch_size}"
        );
        // project out the i32 column and the three nested columns. compare
        // pretty-printed batch output. The expected values are in
        // parquet-testing/data/finite_vector.md.
        insta::allow_duplicates! {
            insta::assert_snapshot!(nested_vector_table(&actual), @"
        +------------+---------------+-----------------+---------------------------+
        | vector_i32 | vector_nested | vector_nullable | vector_list               |
        +------------+---------------+-----------------+---------------------------+
        | [0]        | {vec: [7, 8]} | null            | []                        |
        | [1]        | null          | null            | [null]                    |
        | [2]        | {vec: [7, 8]} | [7, 8]          | [[1, 2]]                  |
        | [3]        | {vec: [7, 8]} | [7, 8]          | [[3, 4], [5, 6]]          |
        | [4]        | null          | [7, 8]          | [null, [7, 8]]            |
        | [5]        | {vec: [7, 8]} | [7, 8]          | [[9, 10], null, [11, 12]] |
        +------------+---------------+-----------------+---------------------------+
        ");
        }
    }
}

#[test]
fn finite_vector_can_be_read_with_an_explicit_list_hint() {
    let path = format!("{}/finite_vector_v1.parquet", parquet_test_data());
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap();
    let mut fields = builder.schema().fields().to_vec();
    // column 0 is "vector_float". get its field definition.
    let DataType::FixedSizeList(element, 5) = fields[0].data_type() else {
        panic!("expected inferred five-element vector");
    };
    // Override only vector_float: the caller's ordinary LIST hint must take
    // precedence over the annotation's inferred FixedSizeList(5).
    fields[0] = Arc::new(
        fields[0]
            .as_ref()
            .clone()
            .with_data_type(DataType::List(element.clone())),
    );
    let options = ArrowReaderOptions::new().with_schema(Arc::new(Schema::new(fields)));
    let builder =
        ParquetRecordBatchReaderBuilder::try_new_with_options(File::open(path).unwrap(), options)
            .unwrap();
    // project out the column we've overridden
    let projection = ProjectionMask::roots(builder.parquet_schema(), [0]);
    let mut reader = builder.with_projection(projection).build().unwrap();
    let batch = reader.next().unwrap().unwrap();
    let actual = batch.column(0).as_list::<i32>();
    // check lists are 5 elements as expected
    assert_eq!(actual.value_offsets(), &[0, 5, 10, 15, 20, 25, 30]);
    assert_eq!(
        actual.values(),
        expected_scalar_vectors()
            .column(0)
            .as_fixed_size_list()
            .values()
    );
    assert!(reader.next().is_none());
}

#[test]
fn finite_vector_rejects_wrong_row_lengths() {
    let schema = Arc::new(
        parse_message_type(
            "message schema {
                required group v (FINITE_VECTOR(2)) {
                    repeated group list { required int32 element; }
                }
            }",
        )
        .unwrap(),
    );
    // schema say FINITE_VECTOR(2), so 2 rows will be 4 values. write with incorrect
    // repetition levels so we get [[1], [2, 3, 4]]. On read, we should error on the
    // length mismatch for the first row.
    let mut buffer = Vec::new();
    let mut writer = SerializedFileWriter::new(&mut buffer, schema, Default::default()).unwrap();
    let mut row_group = writer.next_row_group().unwrap();
    let mut column = row_group.next_column().unwrap().unwrap();
    column
        .typed::<Int32Type>()
        .write_batch(&[1, 2, 3, 4], Some(&[1, 1, 1, 1]), Some(&[0, 0, 1, 1]))
        .unwrap();
    column.close().unwrap();
    row_group.close().unwrap();
    writer.close().unwrap();
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(buffer))
        .unwrap()
        .build()
        .unwrap();
    let error = reader.next().unwrap().unwrap_err();
    assert!(
        error.to_string().contains("length 1 (expected length 2)"),
        "{error}"
    );
}

#[test]
fn finite_vector_selection_skips_and_resumes_across_pages() {
    let expected_scalars = expected_scalar_vectors();
    let expected_schema = expected_fixture_schema(&expected_scalars);
    let file = File::open(format!("{}/finite_vector_v1.parquet", parquet_test_data())).unwrap();
    let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Skip);
    // Skip row 0, read rows 1-3, skip row 4, then resume at row 5. The V1 float
    // vectors span pages (row 0 spans pages 0 and 1, row 1 spans pages 1 and 2, remaining
    // rows are in page 2), so skipping must preserve their element boundaries.
    let selection = RowSelection::from(vec![
        RowSelector::skip(1),
        RowSelector::select(3),
        RowSelector::skip(1),
        RowSelector::select(1),
    ]);
    let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options).unwrap();
    assert_eq!(builder.schema().fields(), expected_schema.fields());
    let batches = builder
        .with_row_selection(selection)
        .with_batch_size(2)
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let actual = concat_batches(&expected_schema, &batches).unwrap();
    let selected_scalars = concat_batches(
        &expected_scalars.schema(),
        &[expected_scalars.slice(1, 3), expected_scalars.slice(5, 1)],
    )
    .unwrap();
    assert_eq!(
        actual.project(&(0..11).collect::<Vec<_>>()).unwrap(),
        selected_scalars
    );
    // Record actual batch boundaries as well as rows; concatenation alone
    // would hide a partial batch or incorrect skip/resume boundary.
    let transcript = batches
        .iter()
        .enumerate()
        .map(|(i, batch)| {
            format!(
                "Batch {i} ({} rows)\n{}",
                batch.num_rows(),
                nested_vector_table(batch)
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n");
    insta::assert_snapshot!(transcript, @"
    Batch 0 (2 rows)
    +------------+---------------+-----------------+-------------+
    | vector_i32 | vector_nested | vector_nullable | vector_list |
    +------------+---------------+-----------------+-------------+
    | [1]        | null          | null            | [null]      |
    | [2]        | {vec: [7, 8]} | [7, 8]          | [[1, 2]]    |
    +------------+---------------+-----------------+-------------+

    Batch 1 (2 rows)
    +------------+---------------+-----------------+---------------------------+
    | vector_i32 | vector_nested | vector_nullable | vector_list               |
    +------------+---------------+-----------------+---------------------------+
    | [3]        | {vec: [7, 8]} | [7, 8]          | [[3, 4], [5, 6]]          |
    | [5]        | {vec: [7, 8]} | [7, 8]          | [[9, 10], null, [11, 12]] |
    +------------+---------------+-----------------+---------------------------+
    ");
}

//////////////////////////////////////////////////////////////////////
/// helpers

fn vector(values: ArrayRef, size: i32) -> ArrayRef {
    Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new("element", values.data_type().clone(), false)),
        size,
        values,
        None,
    ))
}

// This recreates the non-nested columns of the test fixtures as described in
// parquet-testing/data/finite_vector.md. Returned as a `RecordBatch`.
fn expected_scalar_vectors() -> RecordBatch {
    let float = (0..6)
        .flat_map(|i| [i as f32 + 0.5, -0.0, f32::from_bits(1), -0.25, 100.0])
        .collect::<Vec<_>>();
    let double = (0..6)
        .flat_map(|i| [i as f64 + 0.25, -0.0, f64::from_bits(1)])
        .collect::<Vec<_>>();
    let columns: Vec<(&str, ArrayRef, bool)> = vec![
        (
            "vector_float",
            vector(Arc::new(Float32Array::from(float)), 5),
            false,
        ),
        (
            "vector_double",
            vector(Arc::new(Float64Array::from(double)), 3),
            false,
        ),
        (
            "vector_flba",
            vector(
                Arc::new(Float16Array::from(
                    [f16::NEG_ZERO, f16::from_bits(1)].repeat(6),
                )),
                2,
            ),
            false,
        ),
        (
            "vector_i64",
            vector(Arc::new(Int64Array::from([9, 10].repeat(6))), 2),
            false,
        ),
        (
            "vector_i32",
            vector(Arc::new(Int32Array::from_iter_values(0..6)), 1),
            false,
        ),
        (
            "vector_short",
            vector(Arc::new(Int16Array::from(vec![-7; 6])), 1),
            false,
        ),
        (
            "vector_unsigned_long",
            vector(Arc::new(UInt64Array::from(vec![u64::MAX; 6])), 1),
            false,
        ),
        (
            "vector_int_decimal",
            vector(
                Arc::new(
                    Decimal128Array::from(vec![125; 6])
                        .with_precision_and_scale(9, 2)
                        .unwrap(),
                ),
                1,
            ),
            false,
        ),
        (
            "vector_flba_decimal",
            vector(
                Arc::new(
                    Decimal128Array::from(vec![31744; 6])
                        .with_precision_and_scale(9, 2)
                        .unwrap(),
                ),
                1,
            ),
            false,
        ),
        (
            "vector_decimal64",
            vector(
                Arc::new(
                    Decimal128Array::from(vec![123456789012345678; 6])
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ),
                1,
            ),
            false,
        ),
        (
            "vector_boolean",
            vector(Arc::new(BooleanArray::from([true, false].repeat(6))), 2),
            false,
        ),
    ];
    RecordBatch::try_from_iter_with_nullable(columns).unwrap()
}

// append the expected nested column schema onto the scalar schema from
// `expected_scalar_vectors`
fn expected_fixture_schema(scalars: &RecordBatch) -> SchemaRef {
    // Value tables cannot distinguish LIST from FixedSizeList or show field
    // nullability. For the nested columns we'll pretty-print the record batch and
    // compare to a fixed snapshot.
    let int_vector =
        DataType::FixedSizeList(Arc::new(Field::new("element", DataType::Int32, false)), 2);
    let mut fields = scalars.schema().fields().to_vec();
    fields.extend([
        Arc::new(Field::new(
            "vector_nested",
            DataType::Struct(vec![Field::new("vec", int_vector.clone(), false)].into()),
            true,
        )),
        Arc::new(Field::new("vector_nullable", int_vector.clone(), true)),
        Arc::new(Field::new(
            "vector_list",
            DataType::List(Arc::new(Field::new("element", int_vector, true))),
            false,
        )),
    ]);
    Arc::new(Schema::new(fields))
}

// pretty-print the nested columns along with a scalar column consisting of row numbers
fn nested_vector_table(batch: &RecordBatch) -> String {
    // vector_i32 (column 4) contains the source row number. Display null explicitly so
    // null vectors, null parents, and empty outer lists are easy to distinguish.
    let nested = batch.project(&[4, 11, 12, 13]).unwrap();
    pretty_format_batches_with_options(&[nested], &FormatOptions::new().with_null("null"))
        .unwrap()
        .to_string()
}
