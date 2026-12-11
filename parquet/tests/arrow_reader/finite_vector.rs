// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::compute::concat_batches;
use arrow::util::test_util::parquet_test_data;
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, FixedSizeListArray, Float16Array, Float32Array,
    Float64Array, Int16Array, Int32Array, Int64Array, ListArray, RecordBatch, StructArray,
    UInt64Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema};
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

fn vector(values: ArrayRef, size: i32, validity: Option<Vec<bool>>) -> ArrayRef {
    Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new("element", values.data_type().clone(), false)),
        size,
        values,
        validity.map(NullBuffer::from),
    ))
}

fn expected_vectors() -> RecordBatch {
    let float = (0..6)
        .flat_map(|i| [i as f32 + 0.5, -0.0, f32::from_bits(1), -0.25, 100.0])
        .collect::<Vec<_>>();
    let double = (0..6)
        .flat_map(|i| [i as f64 + 0.25, -0.0, f64::from_bits(1)])
        .collect::<Vec<_>>();
    let nested_vector = vector(Arc::new(Int32Array::from([7, 8].repeat(6))), 2, None);
    let nested = StructArray::new(
        vec![Arc::new(Field::new(
            "vec",
            nested_vector.data_type().clone(),
            false,
        ))]
        .into(),
        vec![nested_vector],
        Some(NullBuffer::from(vec![true, false, true, true, false, true])),
    );
    // [], [null], [[1, 2]], [[3, 4], [5, 6]], [null, [7, 8]],
    // [[9, 10], null, [11, 12]]: nullable vectors inside an ordinary LIST.
    let list_vectors = vector(
        Arc::new(Int32Array::from(vec![
            0, 0, 1, 2, 3, 4, 5, 6, 0, 0, 7, 8, 9, 10, 0, 0, 11, 12,
        ])),
        2,
        Some(vec![
            false, true, true, true, false, true, true, false, true,
        ]),
    );
    let list = ListArray::new(
        Arc::new(Field::new(
            "element",
            list_vectors.data_type().clone(),
            true,
        )),
        OffsetBuffer::new(ScalarBuffer::from(vec![0, 0, 1, 2, 4, 6, 9])),
        list_vectors,
        None,
    );
    let columns: Vec<(&str, ArrayRef, bool)> = vec![
        (
            "vector_float",
            vector(Arc::new(Float32Array::from(float)), 5, None),
            false,
        ),
        (
            "vector_double",
            vector(Arc::new(Float64Array::from(double)), 3, None),
            false,
        ),
        (
            "vector_flba",
            vector(
                Arc::new(Float16Array::from(
                    [f16::NEG_ZERO, f16::from_bits(1)].repeat(6),
                )),
                2,
                None,
            ),
            false,
        ),
        (
            "vector_i64",
            vector(Arc::new(Int64Array::from([9, 10].repeat(6))), 2, None),
            false,
        ),
        (
            "vector_i32",
            vector(Arc::new(Int32Array::from_iter_values(0..6)), 1, None),
            false,
        ),
        (
            "vector_short",
            vector(Arc::new(Int16Array::from(vec![-7; 6])), 1, None),
            false,
        ),
        (
            "vector_unsigned_long",
            vector(Arc::new(UInt64Array::from(vec![u64::MAX; 6])), 1, None),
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
                None,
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
                None,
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
                None,
            ),
            false,
        ),
        (
            "vector_boolean",
            vector(
                Arc::new(BooleanArray::from([true, false].repeat(6))),
                2,
                None,
            ),
            false,
        ),
        ("vector_nested", Arc::new(nested), true),
        (
            "vector_nullable",
            vector(
                Arc::new(Int32Array::from([7, 8].repeat(6))),
                2,
                Some(vec![false, false, true, true, true, true]),
            ),
            true,
        ),
        ("vector_list", Arc::new(list), false),
    ];
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, array, nullable)| Field::new(*name, array.data_type().clone(), *nullable))
            .collect::<Vec<_>>(),
    ));
    RecordBatch::try_new(
        schema,
        columns.into_iter().map(|(_, array, _)| array).collect(),
    )
    .unwrap()
}

#[test]
fn finite_vector_interoperability_and_page_boundaries() {
    let expected = expected_vectors();
    for file_name in ["finite_vector_v1.parquet", "finite_vector_v2.parquet"] {
        // V1 vector_float pages contain 3, 4, and 23 elements: both of the
        // first two page boundaries split a five-element vector. Normal LIST
        // level processing must reassemble these vectors before batching.
        for batch_size in [1, 4, 6] {
            let file = File::open(format!("{}/{file_name}", parquet_test_data())).unwrap();
            let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Skip);
            let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options)
                .unwrap()
                .with_batch_size(batch_size)
                .build()
                .unwrap();
            let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
            for batch in &batches {
                assert_eq!(batch.schema(), expected.schema(), "{file_name}");
            }
            let expected_batch_sizes = match batch_size {
                1 => vec![1; 6],
                4 => vec![4, 2],
                6 => vec![6],
                _ => unreachable!(),
            };
            assert_eq!(
                batches
                    .iter()
                    .map(RecordBatch::num_rows)
                    .collect::<Vec<_>>(),
                expected_batch_sizes
            );
            let actual = concat_batches(&expected.schema(), &batches).unwrap();
            assert_eq!(actual, expected, "{file_name}, batch_size={batch_size}");
        }
    }
}

#[test]
fn finite_vector_can_be_read_with_an_explicit_list_hint() {
    let path = format!("{}/finite_vector_v1.parquet", parquet_test_data());
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap();
    let mut fields = builder.schema().fields().to_vec();
    let DataType::FixedSizeList(element, 5) = fields[0].data_type() else {
        panic!("expected inferred five-element vector");
    };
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
    let projection = ProjectionMask::roots(builder.parquet_schema(), [0]);
    let mut reader = builder.with_projection(projection).build().unwrap();
    let batch = reader.next().unwrap().unwrap();
    let actual = batch.column(0).as_list::<i32>();
    assert_eq!(actual.value_offsets(), &[0, 5, 10, 15, 20, 25, 30]);
    assert_eq!(
        actual.values(),
        expected_vectors().column(0).as_fixed_size_list().values()
    );
    assert!(reader.next().is_none());
}

#[test]
fn finite_vector_rejects_wrong_row_lengths() {
    let schema = Arc::new(
        parse_message_type(
            "message schema { required group v (FINITE_VECTOR(2)) {
            repeated group list { required int32 element; }
        } }",
        )
        .unwrap(),
    );
    // Both examples have four values for two rows, so aggregate child count
    // validation alone would incorrectly repartition them as [2, 2].
    for (values, def, rep, wrong_length) in [
        (vec![1, 2, 3, 4], vec![1, 1, 1, 1], vec![0, 0, 1, 1], 1),
        (
            vec![1, 2, 3, 4],
            vec![0, 1, 1, 1, 1],
            vec![0, 0, 1, 1, 1],
            0,
        ),
    ] {
        let mut buffer = Vec::new();
        let mut writer =
            SerializedFileWriter::new(&mut buffer, schema.clone(), Default::default()).unwrap();
        let mut row_group = writer.next_row_group().unwrap();
        let mut column = row_group.next_column().unwrap().unwrap();
        column
            .typed::<Int32Type>()
            .write_batch(&values, Some(&def), Some(&rep))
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
            error
                .to_string()
                .contains(&format!("length {wrong_length} (expected length 2)"))
        );
    }
}

#[test]
fn finite_vector_selection_skips_and_resumes_across_pages() {
    let expected = expected_vectors();
    for file_name in ["finite_vector_v1.parquet", "finite_vector_v2.parquet"] {
        let file = File::open(format!("{}/{file_name}", parquet_test_data())).unwrap();
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Skip);
        let selection = RowSelection::from(vec![
            RowSelector::skip(1),
            RowSelector::select(3),
            RowSelector::skip(1),
            RowSelector::select(1),
        ]);
        let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options)
            .unwrap()
            .with_row_selection(selection)
            .with_batch_size(2)
            .build()
            .unwrap();
        let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
        let actual = concat_batches(&expected.schema(), &batches).unwrap();
        let expected = concat_batches(
            &expected.schema(),
            &[expected.slice(1, 3), expected.slice(5, 1)],
        )
        .unwrap();
        assert_eq!(actual, expected, "{file_name}");
    }
}
