// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Float32Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, DictionaryArray, FixedSizeListArray,
    Float16Array, Float32Array, Float64Array, Int8Array, Int32Array, Int32RunArray, ListArray,
    MapArray, RecordBatch, StructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use half::f16;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_writer::{ArrowWriterOptions, compute_leaves};
use parquet::arrow::{ArrowSchemaConverter, ArrowWriter};
use parquet::basic::LogicalType;
use parquet::errors::Result;
use parquet::file::properties::WriterProperties;
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::SchemaDescriptor;

#[test]
fn finite_vector_opt_in_roundtrip() {
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![
            true, false, false, true, true, true,
        ])),
        Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6])),
        Arc::new(Float16Array::from(vec![f16::ONE; 6])),
        Arc::new(Float32Array::from(vec![1., 2., 3., 4., 5., 6.])),
        Arc::new(Float64Array::from(vec![1., 2., 3., 4., 5., 6.])),
        Arc::new(
            Decimal128Array::from(vec![1, 2, 3, 4, 5, 6])
                .with_precision_and_scale(20, 2)
                .unwrap(),
        ),
    ];
    for values in arrays {
        let batch = make_batch(vector(
            values,
            Some(NullBuffer::from(vec![true, false, true])),
            false,
        ));
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1))
            .build();
        // Skip Arrow metadata: the annotation alone must reconstruct the width.
        let options = ArrowWriterOptions::new()
            .with_properties(properties)
            .with_skip_arrow_metadata(true)
            .with_finite_vectors(true);
        let file = write(&batch, batch.schema(), options).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .with_batch_size(1);
        let logical = builder.parquet_schema().root_schema().get_fields()[0]
            .get_basic_info()
            .logical_type_ref()
            .unwrap();
        assert_eq!(logical, &LogicalType::finite_vector(2));
        assert_eq!(builder.schema().fields(), batch.schema().fields());
        let batches: Vec<_> = builder.build().unwrap().map(|b| b.unwrap()).collect();
        assert_eq!(batches.len(), 3);
        for (row, actual) in batches.iter().enumerate() {
            assert_eq!(actual, &batch.slice(row, 1));
        }
    }
}

#[test]
fn finite_vector_schema_rejects_ineligible_fixed_size_lists() {
    let cases = [
        // FINITE_VECTOR requires a positive, non-zero element count.
        (DataType::Float32, false, 0, "positive and non-zero"),
        // FINITE_VECTOR elements must be required (non-nullable).
        (DataType::Float32, true, 2, "required primitive element"),
        // UTF8 strings are not a supported FINITE_VECTOR element type.
        (
            DataType::Utf8,
            false,
            2,
            "Unsupported FINITE_VECTOR element type",
        ),
    ];
    for (element, nullable, size, expected) in cases {
        let schema = Schema::new(vec![Field::new(
            "v",
            DataType::FixedSizeList(Arc::new(Field::new("item", element, nullable)), size),
            true,
        )]);
        assert!(ArrowSchemaConverter::new().convert(&schema).is_ok());
        let error = ArrowSchemaConverter::new()
            .with_finite_vectors(true)
            .convert(&schema)
            .unwrap_err()
            .to_string();
        assert!(error.contains(expected), "{error}");
        let error = ArrowWriter::try_new_with_options(
            Vec::new(),
            Arc::new(schema),
            ArrowWriterOptions::new().with_finite_vectors(true),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn finite_vector_rejects_visible_non_finite_floats_but_default_list_accepts_them() {
    // Cover a range of non-finite values...
    for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        // and a range of floating point types
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Float16Array::from(vec![f16::ONE, f16::from_f64(invalid)])),
            Arc::new(Float32Array::from(vec![1., invalid as f32])),
            Arc::new(Float64Array::from(vec![1., invalid])),
        ];
        for values in arrays {
            // Roundtrip batch as regular list; should work
            let batch = make_batch(vector(values, None, false));
            let file = write(&batch, batch.schema(), ArrowWriterOptions::new()).unwrap();
            let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
            assert_eq!(
                builder.parquet_schema().root_schema().get_fields()[0]
                    .get_basic_info()
                    .logical_type_ref(),
                Some(&LogicalType::List)
            );
            // Both ordinary and content-defined page writes must validate values. These will fail.
            for content_defined_chunking in [false, true] {
                let properties = WriterProperties::builder()
                    .set_content_defined_chunking(content_defined_chunking.then(Default::default))
                    .build();
                let error = write(
                    &batch,
                    batch.schema(),
                    ArrowWriterOptions::new()
                        .with_properties(properties)
                        .with_finite_vectors(true),
                )
                .unwrap_err()
                .to_string();
                assert!(
                    error.contains("Non-finite FINITE_VECTOR element at index 1"),
                    "{}, {invalid}, content_defined_chunking={content_defined_chunking}: {error}",
                    batch.column(0).as_fixed_size_list().value_type()
                );
            }
        }
    }
}

#[test]
fn finite_vector_checks_the_first_non_finite_element_across_blocks_and_tail() {
    let options = ArrowWriterOptions::new().with_finite_vectors(true);
    // Each single-error case must trigger fallback on its own. In the last
    // case both a block and the tail contain an error; report the earlier one.
    for bad in [&[][..], &[31], &[32], &[64], &[69], &[32, 69]] {
        let mut values = [1.0_f64; 70];
        for &i in bad {
            values[i] = f64::INFINITY;
        }
        let arrays: [ArrayRef; 3] = [
            Arc::new(Float16Array::from_iter_values(values.map(f16::from_f64))),
            Arc::new(Float32Array::from_iter_values(values.map(|v| v as f32))),
            Arc::new(Float64Array::from_iter_values(values)),
        ];
        for array in arrays {
            let batch = make_batch(vector(array, None, false));
            let result = write(&batch, batch.schema(), options.clone());
            if let Some(first) = bad.first() {
                let error = result.unwrap_err().to_string();
                assert!(
                    error.contains(&format!(
                        "Non-finite FINITE_VECTOR element at index {first} in column"
                    )),
                    "{error}"
                );
            } else {
                assert_eq!(read_single_batch(result.unwrap()), batch);
            }
        }
    }
}

#[test]
fn finite_vector_validates_only_reachable_elements_and_slices() {
    // Source row | Vector       | Why its elements are/aren't validated
    // -----------|--------------|--------------------------------------
    // 0          | [inf, 0]     | Outside the slice
    // 1          | [null, NaN]  | Null vector
    // 2          | [null, -inf] | Null parent struct
    // 3          | [7, 8]       | The only visible vector
    let values: ArrayRef = Arc::new(Float32Array::from(vec![
        Some(f32::INFINITY),
        Some(0.),
        None,
        Some(f32::NAN),
        None,
        Some(f32::NEG_INFINITY),
        Some(7.),
        Some(8.),
    ]));
    let vectors = vector(
        values,
        Some(NullBuffer::from(vec![true, false, true, true])),
        true,
    );
    let source = Arc::new(Field::new("v", vectors.data_type().clone(), true));
    let array: ArrayRef = Arc::new(StructArray::new(
        vec![source].into(),
        vec![vectors],
        Some(NullBuffer::from(vec![true, true, false, true])),
    ));
    let batch = make_batch(array.slice(1, 3));
    let element = Arc::new(Field::new("item", DataType::Float32, false));
    let vector_field = Field::new("v", DataType::FixedSizeList(element, 2), true);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        DataType::Struct(vec![vector_field].into()),
        true,
    )]));
    let file = write(
        &batch,
        schema,
        ArrowWriterOptions::new().with_finite_vectors(true),
    )
    .unwrap();
    let actual = read_single_batch(file);
    assert_eq!(actual.num_rows(), 3);
    let structs = actual.column(0).as_struct();
    assert!(structs.column(0).is_null(0));
    assert!(structs.is_null(1));
    let vectors = structs.column(0).as_fixed_size_list();
    assert_eq!(
        vectors.value(2).as_primitive::<Float32Type>().values(),
        &[7., 8.]
    );
}

#[test]
fn finite_vector_rejects_visible_null_elements() {
    // The data permits nulls, but the writer's required-element schema must not.
    let invalid = make_batch(vector(
        Arc::new(Float32Array::from(vec![Some(1.), None])),
        None,
        true,
    ));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, false)), 2),
        true,
    )]));
    let error = write(
        &invalid,
        schema,
        ArrowWriterOptions::new().with_finite_vectors(true),
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("Found null") && error.contains("required field 'item'"),
        "{error}"
    );
}

#[test]
fn finite_vector_explicit_schema_overrides_automatic_conversion() {
    let batch = make_batch(vector(
        Arc::new(Float32Array::from(vec![1., f32::INFINITY])),
        None,
        false,
    ));
    // Explicit LIST is authoritative even when the automatic conversion option is on.
    let file = write(
        &batch,
        batch.schema(),
        ArrowWriterOptions::new()
            .with_finite_vectors(true)
            .with_parquet_schema(explicit_schema("LIST", "float")),
    )
    .unwrap();
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    assert_eq!(
        builder.parquet_schema().root_schema().get_fields()[0]
            .get_basic_info()
            .logical_type_ref(),
        Some(&LogicalType::List)
    );
    // Explicit FINITE_VECTOR is validated even when the automatic option is off.
    let error = write(
        &batch,
        batch.schema(),
        ArrowWriterOptions::new().with_parquet_schema(explicit_schema("FINITE_VECTOR(2)", "float")),
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("Non-finite FINITE_VECTOR element"),
        "{error}"
    );
}

#[test]
fn finite_vector_explicit_schema_rejects_incompatible_arrow_types() {
    let batch = make_batch(vector(
        Arc::new(Float32Array::from(vec![1., 2.])),
        None,
        false,
    ));
    for (schema, expected) in [
        (
            explicit_schema("FINITE_VECTOR(3)", "float"),
            "does not match Arrow fixed-size list length",
        ),
        (
            explicit_schema("FINITE_VECTOR(2)", "double"),
            "Incompatible element representation",
        ),
    ] {
        let error = ArrowWriter::try_new_with_options(
            Vec::new(),
            batch.schema(),
            ArrowWriterOptions::new().with_parquet_schema(schema),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains(expected), "{error}");
    }
    let variable = Arc::new(Schema::new(vec![Field::new(
        "v",
        DataType::List(Arc::new(Field::new("element", DataType::Float32, false))),
        true,
    )]));
    let error = ArrowWriter::try_new_with_options(
        Vec::new(),
        variable,
        ArrowWriterOptions::new().with_parquet_schema(explicit_schema("FINITE_VECTOR(2)", "float")),
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("requires an Arrow fixed-size list"),
        "{error}"
    );
}

#[test]
fn finite_vector_serialized_column_writer_rejects_non_finite_elements() {
    // Bypassing ArrowWriter::write must not bypass FINITE_VECTOR validation.
    let batch = make_batch(vector(
        Arc::new(Float32Array::from(vec![1., f32::INFINITY])),
        None,
        false,
    ));
    let writer = ArrowWriter::try_new_with_options(
        Vec::new(),
        batch.schema(),
        ArrowWriterOptions::new().with_finite_vectors(true),
    )
    .unwrap();
    let (_file, factory) = writer.into_serialized_writer().unwrap();
    let mut columns = factory.create_column_writers(0).unwrap();
    let leaves = compute_leaves(batch.schema().field(0), batch.column(0)).unwrap();
    let error = columns[0].write(&leaves[0]).unwrap_err().to_string();
    assert!(
        error.contains("Non-finite FINITE_VECTOR element"),
        "{error}"
    );
}

#[test]
fn finite_vector_dictionary_validates_only_referenced_values() {
    let values: ArrayRef = Arc::new(Float32Array::from(vec![1., f32::INFINITY, f32::NAN]));
    // Report the first invalid *key position*, not the key or the position
    // of the first non-finite entry in dictionary order.
    for (keys, error_position) in [
        (vec![0, 0], None),
        (vec![0, 2, 1, 2], Some(1)),
        (vec![0, 0, 0, 2, 1, 2], Some(3)),
    ] {
        let dictionary: ArrayRef =
            Arc::new(DictionaryArray::new(Int8Array::from(keys), values.clone()));
        let batch = make_batch(vector(dictionary, None, false));
        let result = write(
            &batch,
            batch.schema(),
            ArrowWriterOptions::new().with_finite_vectors(true),
        );
        if let Some(position) = error_position {
            let error = result.unwrap_err().to_string();
            assert!(
                error.contains(&format!(
                    "Non-finite FINITE_VECTOR element at index {position} in column"
                )),
                "{error}"
            );
        } else {
            assert_eq!(read_single_batch(result.unwrap()), batch);
        }
    }
}

#[test]
fn finite_vector_run_end_validates_only_selected_runs() {
    // Logical values are [inf, inf, 7, 7]; the slice selects the finite run.
    let runs: ArrayRef = Arc::new(
        Int32RunArray::try_new(
            &Int32Array::from(vec![2, 4]),
            &Float32Array::from(vec![f32::INFINITY, 7.]),
        )
        .unwrap(),
    );
    let batch = make_batch(vector(runs.slice(2, 2), None, false));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "v",
        DataType::FixedSizeList(Arc::new(Field::new("element", DataType::Float32, false)), 2),
        true,
    )]));
    let file = write(
        &batch,
        schema.clone(),
        ArrowWriterOptions::new().with_finite_vectors(true),
    )
    .unwrap();
    let expected = make_batch(vector(
        Arc::new(Float32Array::from(vec![7., 7.])),
        None,
        false,
    ));
    assert_eq!(read_single_batch(file), expected);

    // Selecting the infinite run instead must fail for the finite-value rule.
    let invalid = make_batch(vector(runs.slice(0, 2), None, false));
    let error = write(
        &invalid,
        schema,
        ArrowWriterOptions::new().with_finite_vectors(true),
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("Non-finite FINITE_VECTOR element") && error.contains("v.list.element"),
        "{error}"
    );
}

#[test]
fn finite_vector_in_non_canonical_lists_roundtrips() {
    // Exercise FINITE_VECTOR nesting in the legacy LIST types described in
    // parquet-format's LogicalTypes.md, "Backward-compatibility rules":
    // https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#backward-compatibility-rules
    //
    // Rules 1 and 3 cannot have a FINITE_VECTOR as the direct list element:
    // rule 1 requires a repeated primitive, but FINITE_VECTOR annotates a group;
    // rule 3's element group is repeated, but a FINITE_VECTOR group must be
    // required or optional.
    for (element_name, annotated_list, multiple_fields) in [
        // Legacy type 2: multiple fields preserve the repeated group as a struct.
        ("element", true, true),
        // Legacy type 4_1: `array` preserves a single-field struct.
        ("array", true, false),
        // Legacy type 4_2: `<list-name>_tuple` preserves a single-field struct.
        ("records_tuple", true, false),
        // Bare repeated group: non-null list of non-null structs, outside LIST
        // backward-compatibility rules.
        ("records", false, true),
    ] {
        let score = if multiple_fields {
            "required float score;"
        } else {
            ""
        };
        let repeated = format!(
            "repeated group {element_name} {{
                {score}
                optional group v (FINITE_VECTOR(2)) {{
                    repeated group list {{ required float element; }}
                }}
            }}"
        );
        let records = if annotated_list {
            format!("optional group records (LIST) {{ {repeated} }}")
        } else {
            repeated
        };
        let parquet_schema = SchemaDescriptor::new(Arc::new(
            parse_message_type(&format!("message schema {{ {records} }}")).unwrap(),
        ));
        let make_batch = |last_value| {
            let vectors = vector(
                Arc::new(Float32Array::from(vec![1., 2., 0., 0., 3., last_value])),
                Some(NullBuffer::from(vec![true, false, true])),
                false,
            );
            let mut fields = Vec::new();
            let mut arrays = Vec::new();
            if multiple_fields {
                fields.push(Field::new("score", DataType::Float32, false));
                // A preceding unannotated leaf must not get FINITE_VECTOR validation.
                arrays
                    .push(Arc::new(Float32Array::from(vec![f32::INFINITY, 10., 20.])) as ArrayRef);
            }
            fields.push(Field::new("v", vectors.data_type().clone(), true));
            arrays.push(vectors);
            let structs: ArrayRef = Arc::new(StructArray::new(fields.into(), arrays, None));
            // Rows: two structs (one null vector), empty list, one struct, null/empty list.
            let lists: ArrayRef = Arc::new(ListArray::new(
                Arc::new(Field::new(element_name, structs.data_type().clone(), false)),
                OffsetBuffer::new(vec![0_i32, 2, 2, 3, 3].into()),
                structs,
                annotated_list.then(|| NullBuffer::from(vec![true, true, true, false])),
            ));
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "records",
                    lists.data_type().clone(),
                    annotated_list,
                )])),
                vec![lists],
            )
            .unwrap()
        };
        let options = ArrowWriterOptions::new()
            .with_skip_arrow_metadata(true)
            .with_parquet_schema(parquet_schema);
        let batch = make_batch(4.);
        let file = write(&batch, batch.schema(), options.clone()).unwrap();
        assert_eq!(
            read_single_batch(file),
            batch,
            "{element_name}, annotated={annotated_list}"
        );

        // batch with invalid value should still fail
        let invalid = make_batch(f32::INFINITY);
        let error = write(&invalid, invalid.schema(), options)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("Non-finite FINITE_VECTOR element")
                && error.contains(&format!("{element_name}.v.list.element")),
            "{error}"
        );
    }
}

#[test]
fn finite_vector_nested_in_list_roundtrips() {
    let vectors = vector(
        Arc::new(Float32Array::from(vec![1., 2., 3., 4.])),
        None,
        false,
    );
    // LIST rule 5: the generated repeated `list` group is a wrapper, not a struct.
    // Its single child is the vector, named `item` rather than canonical `element`.
    let lists: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("item", vectors.data_type().clone(), false)),
        OffsetBuffer::new(vec![0_i32, 2].into()),
        vectors,
        None,
    ));
    let batch = make_batch(lists);
    let file = write(
        &batch,
        batch.schema(),
        ArrowWriterOptions::new()
            .with_skip_arrow_metadata(true)
            .with_finite_vectors(true),
    )
    .unwrap();
    // Compare the whole batch: outer LIST offsets and `item` naming must survive.
    assert_eq!(read_single_batch(file), batch);
}

#[test]
fn finite_vector_map_values_roundtrip_and_reject_non_finite_elements() {
    // MAP traversal must skip the ordinary key leaf and validate the vector value.
    // An infinite key is legal; an infinite element in a visible vector is not.
    // Legacy MAP names/annotation placements retain this same entry-group shape,
    // so one layout exercises the traversal without a legacy-form matrix.
    let make_maps = |last_value| {
        // Element 2 is under the null vector; only element 5 can cause an error.
        let vectors = vector(
            Arc::new(Float32Array::from(vec![
                1.,
                2.,
                f32::NAN,
                0.,
                3.,
                last_value,
            ])),
            Some(NullBuffer::from(vec![true, false, true])),
            false,
        );
        let entries = StructArray::new(
            vec![
                Field::new("key", DataType::Float32, false),
                Field::new("embedding", vectors.data_type().clone(), true),
            ]
            .into(),
            vec![
                Arc::new(Float32Array::from(vec![f32::INFINITY, 10., 20.])) as ArrayRef,
                vectors,
            ],
            None,
        );
        // Row | Map
        // ----|------------------------
        // 0   | {inf: [1, 2], 10: null}
        // 1   | {}
        // 2   | {20: [3, last_value]}
        // 3   | null
        let maps: ArrayRef = Arc::new(MapArray::new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::new(vec![0_i32, 2, 2, 3, 3].into()),
            entries,
            Some(NullBuffer::from(vec![true, true, true, false])),
            false,
        ));
        make_batch(maps)
    };
    let options = ArrowWriterOptions::new()
        .with_skip_arrow_metadata(true)
        .with_finite_vectors(true);
    let batch = make_maps(4.);
    let file = write(&batch, batch.schema(), options.clone()).unwrap();
    assert_eq!(read_single_batch(file), batch);

    let invalid = make_maps(f32::INFINITY);
    let error = write(&invalid, invalid.schema(), options)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("Non-finite FINITE_VECTOR element at index 5 in column")
            && error.contains("v.entries.embedding.list.element"),
        "{error}"
    );
}

// Create FixedSizeList(2) array from the given values and nulls
fn vector(values: ArrayRef, nulls: Option<NullBuffer>, nullable_elements: bool) -> ArrayRef {
    Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new(
            "element",
            values.data_type().clone(),
            nullable_elements,
        )),
        2,
        values,
        nulls,
    ))
}

// Create RecordBatch from the given array
fn make_batch(array: ArrayRef) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "v",
            array.data_type().clone(),
            true,
        )])),
        vec![array],
    )
    .unwrap()
}

// Write a RecordBatch with the given schema and options
fn write(batch: &RecordBatch, schema: SchemaRef, options: ArrowWriterOptions) -> Result<Bytes> {
    let mut writer = ArrowWriter::try_new_with_options(Vec::new(), schema, options)?;
    writer.write(batch)?;
    Ok(Bytes::from(writer.into_inner()?))
}

// Read a RecordBatch from the provided bytes
fn read_single_batch(file: Bytes) -> RecordBatch {
    let mut batches: Vec<_> = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap()
        .map(|batch| batch.unwrap())
        .collect();
    assert_eq!(batches.len(), 1);
    batches.pop().unwrap()
}

fn explicit_schema(annotation: &str, element: &str) -> SchemaDescriptor {
    let schema = format!(
        "message schema {{
            optional group v ({annotation}) {{
                repeated group list {{ required {element} element; }}
            }}
        }}"
    );
    SchemaDescriptor::new(Arc::new(parse_message_type(&schema).unwrap()))
}
