// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::array::{
    Array, ArrayRef, BinaryViewArray, BinaryViewBuilder, BooleanArray, Float64Array, Int32Array,
    Int64Array, ListArray, StringArray, StructArray, StructArrayAssembler, new_null_array,
};
use arrow::buffer::{Buffer, OffsetBuffer};
use arrow::compute::{CastOptions, cast};
use arrow_schema::{DataType, Field, FieldRef, Fields};
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime};
use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use parquet_variant::{
    EMPTY_VARIANT_METADATA_BYTES, Variant, VariantBuilder, VariantBuilderExt, VariantDecimal8,
    VariantPath, VariantPathElement,
};
use parquet_variant_compute::{
    GetOptions, VariantArray, VariantArrayBuilder, VariantType, cast_to_variant, json_to_variant,
    shred_variant, unshred_variant, variant_get, variant_to_json,
};
use parquet_variant_json::append_json;
use rand::RngExt;
use rand::SeedableRng;
use rand::distr::Alphanumeric;
use rand::rngs::StdRng;
use serde_json::Value;
use std::fmt::Write;
use std::sync::Arc;

const VARIANT_GET_UNSHREDDED_OBJECT_ROWS: usize = 262_144;
const VARIANT_ARRAY_BUILD_ROWS: usize = 262_144;
const VARIANT_BATCH_ROWS: usize = 8_192;

fn variant_array_builder_build_bench(c: &mut Criterion) {
    c.bench_function("variant_array_builder_build_262k_small_values", |b| {
        b.iter_batched(
            || {
                let mut builder = VariantArrayBuilder::new(VARIANT_ARRAY_BUILD_ROWS);
                for value in 0..VARIANT_ARRAY_BUILD_ROWS {
                    builder.append_variant(Variant::Int8((value % 128) as i8));
                }
                builder
            },
            |builder| std::hint::black_box(builder.build()),
            BatchSize::LargeInput,
        )
    });
}

fn benchmark_batch_json_string_to_variant(c: &mut Criterion) {
    let input_array = StringArray::from_iter_values(json_repeated_struct(8000));
    let array_ref: ArrayRef = Arc::new(input_array);
    c.bench_function(
        "batch_json_string_to_variant repeated_struct 8k string",
        |b| {
            b.iter(|| {
                let _ = json_to_variant(&array_ref).unwrap();
            });
        },
    );

    let input_array = StringArray::from_iter_values(json_repeated_list(8000));
    let array_ref: ArrayRef = Arc::new(input_array);
    c.bench_function("batch_json_string_to_variant json_list 8k string", |b| {
        b.iter(|| {
            let _ = json_to_variant(&array_ref).unwrap();
        });
    });

    let input_array = StringArray::from_iter_values(random_json_structure(8000));
    let total_input_bytes = input_array
        .iter()
        .flatten() // filter None
        .map(|v| v.len())
        .sum::<usize>();
    let id = format!(
        "batch_json_string_to_variant random_json({} bytes per document)",
        total_input_bytes / input_array.len()
    );
    let array_ref: ArrayRef = Arc::new(input_array);
    c.bench_function(&id, |b| {
        b.iter(|| {
            let _ = json_to_variant(&array_ref).unwrap();
        });
    });

    let input_array = StringArray::from_iter_values(random_structure(8000, 200));
    let total_input_bytes = input_array
        .iter()
        .flatten() // filter None
        .map(|v| v.len())
        .sum::<usize>();
    let id = format!(
        "batch_json_string_to_variant object - 1 depth(200 fields) random_json({} bytes per document)",
        total_input_bytes / input_array.len()
    );
    let array_ref: ArrayRef = Arc::new(input_array);
    let string_array = array_ref.as_any().downcast_ref::<StringArray>().unwrap();
    let mut json_array: Vec<Value> = Vec::with_capacity(string_array.len());
    for i in 0..string_array.len() {
        json_array.push(serde_json::from_str(string_array.value(i)).unwrap());
    }
    c.bench_function(&id, |b| {
        b.iter(|| {
            let mut variant_array_builder = VariantArrayBuilder::new(string_array.len());
            for json in &json_array {
                append_json(json, &mut variant_array_builder).unwrap();
            }
            let _ = variant_array_builder.build();
        });
    });

    let input_array = StringArray::from_iter_values(random_structure(8000, 100));
    let total_input_bytes = input_array
        .iter()
        .flatten() // filter None
        .map(|v| v.len())
        .sum::<usize>();
    let id = format!(
        "batch_json_string_to_variant object - 1 depth(100 fields) random_json({} bytes per document)",
        total_input_bytes / input_array.len()
    );
    let array_ref: ArrayRef = Arc::new(input_array);
    let string_array = array_ref.as_any().downcast_ref::<StringArray>().unwrap();
    let mut json_array: Vec<Value> = Vec::with_capacity(string_array.len());
    for i in 0..string_array.len() {
        json_array.push(serde_json::from_str(string_array.value(i)).unwrap());
    }
    c.bench_function(&id, |b| {
        b.iter(|| {
            let mut variant_array_builder = VariantArrayBuilder::new(string_array.len());
            for json in &json_array {
                append_json(json, &mut variant_array_builder).unwrap();
            }
            let _ = variant_array_builder.build();
        });
    });

    let input_array = StringArray::from_iter_values(random_json_structure(8000));
    let total_input_bytes = input_array
        .iter()
        .flatten() // filter None
        .map(|v| v.len())
        .sum::<usize>();
    let id = format!(
        "batch_json_string_to_variant random_json({} bytes per document)",
        total_input_bytes / input_array.len()
    );
    let array_ref: ArrayRef = Arc::new(input_array);
    c.bench_function(&id, |b| {
        b.iter(|| {
            let _ = json_to_variant(&array_ref).unwrap();
        });
    });

    let large_array = format!(
        "[{}]",
        (0..1024)
            .map(|number| number.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    let large_string = format!(r#"{{"payload":"{}","id":42}}"#, "x".repeat(8192));
    let duplicate_large = format!(r#"{{"a":"{}","a":0}}"#, "x".repeat(100_000));
    for (name, json) in [
        ("int32", r#"{"id":123456789}"#),
        (
            "fixed_point_decimals",
            r#"{"small":1.23,"medium":999999999.0,"large":0.9999999999999999999}"#,
        ),
        (
            "escaped_strings",
            r#"{"line":"one\ntwo","quote":"\"value\"","unicode":"\u2764"}"#,
        ),
        ("large_array_1024", large_array.as_str()),
        ("large_string_8k", large_string.as_str()),
        ("duplicate_key_100k", duplicate_large.as_str()),
    ] {
        let rows = (1_048_576 / json.len()).clamp(1, 8_000);
        let array_ref: ArrayRef = Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
            json, rows,
        )));
        let id = format!(
            "batch_json_string_to_variant {name} ({} bytes per document, {rows} rows)",
            json.len()
        );
        c.bench_function(&id, |b| {
            b.iter(|| std::hint::black_box(json_to_variant(&array_ref).unwrap()));
        });
    }
}

pub fn variant_to_json_primitive_bench(c: &mut Criterion) {
    let primitive = create_primitive_variant_array(VARIANT_BATCH_ROWS);
    let input = ArrayRef::from(primitive.clone());

    // Little JSON writing makes per-row binary column dispatch visible.
    c.bench_function("variant_to_json_primitive", |b| {
        b.iter(|| variant_to_json(&input).unwrap())
    });

    // Read the same integers from typed_value rather than binary Variant values.
    let shredded = shred_variant(&primitive, &DataType::Int64).unwrap();
    let input = ArrayRef::from(shredded);
    c.bench_function("variant_to_json_shredded_primitive", |b| {
        b.iter(|| variant_to_json(&input).unwrap())
    });
}

pub fn variant_to_json_bench(c: &mut Criterion) {
    // Object iteration resolves metadata field names and recursively writes scalar values.
    let objects = create_object_variant_array(VARIANT_BATCH_ROWS);
    let input = ArrayRef::from(objects.clone());
    c.bench_function("variant_to_json_object", |b| {
        b.iter(|| variant_to_json(&input).unwrap())
    });

    // Same documents and BinaryView values, with dictionary lookup or run-end lookup added.
    let (dictionary, ree) = create_encoded_metadata_variant_arrays(&objects);
    for (name, input) in [
        ("variant_to_json_dictionary_metadata", dictionary),
        ("variant_to_json_ree_metadata", ree),
    ] {
        c.bench_function(name, |b| b.iter(|| variant_to_json(&input).unwrap()));
    }

    // Wide objects exercise field-name lookup and JSON key serialization for every field.
    let json: ArrayRef = Arc::new(StringArray::from_iter_values(random_structure(
        VARIANT_BATCH_ROWS,
        200,
    )));
    let input = ArrayRef::from(json_to_variant(&json).unwrap());
    c.bench_function("variant_to_json_wide_object", |b| {
        b.iter(|| variant_to_json(&input).unwrap())
    });

    // Lists recurse through elements without metadata field-name lookups.
    let json: ArrayRef = Arc::new(StringArray::from_iter_values(json_repeated_list(
        VARIANT_BATCH_ROWS,
    )));
    let input = ArrayRef::from(json_to_variant(&json).unwrap());
    c.bench_function("variant_to_json_list", |b| {
        b.iter(|| variant_to_json(&input).unwrap())
    });
}

pub fn variant_get_bench(c: &mut Criterion) {
    let variant_array = create_primitive_variant_array(8192);
    let input = ArrayRef::from(variant_array);

    let options = GetOptions {
        path: vec![].into(),
        as_type: None,
        cast_options: Default::default(),
    };

    c.bench_function("variant_get_primitive", |b| {
        b.iter(|| variant_get(&input.clone(), options.clone()))
    });
}

pub fn variant_get_list_index_bench(c: &mut Criterion) {
    let mut builder = VariantArrayBuilder::new(8192);
    for i in 0..8192 {
        let mut list = builder.new_list();
        // Alternate empty lists with two-element lists to exercise missing and present indexes.
        if i % 2 != 0 {
            list.append_value(Variant::Int64(i));
            list.append_value(Variant::Int64(i + 1));
        }
        list.finish();
    }
    let variant_array = builder.build();
    let list_type = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
    let shredded = shred_variant(&variant_array, &list_type).unwrap();
    let options = GetOptions::new_with_path(VariantPath::from(0));

    let input = ArrayRef::from(variant_array);
    c.bench_function("variant_get_list_index_unshredded", |b| {
        b.iter(|| variant_get(&input, options.clone()).unwrap())
    });

    let input = ArrayRef::from(shredded);
    c.bench_function("variant_get_list_index_shredded", |b| {
        b.iter(|| variant_get(&input, options.clone()).unwrap())
    });

    let options =
        GetOptions::new().with_as_type(Some(Arc::new(Field::new("value", list_type, true))));
    assert_eq!(
        variant_get(&input, options.clone()).unwrap().null_count(),
        0
    );
    c.bench_function("variant_get_list_from_shredded_list", |b| {
        b.iter(|| variant_get(&input, options.clone()).unwrap())
    });
}

pub fn variant_get_list_index_all_oob_int64_bench(c: &mut Criterion) {
    let mut builder = VariantArrayBuilder::new(64);
    for _ in 0..64 {
        let mut list = builder.new_list();
        list.append_value(Variant::Int64(1));
        list.finish();
    }
    let variant_array = builder.build();
    let list_type = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
    let input = ArrayRef::from(shred_variant(&variant_array, &list_type).unwrap());
    let options = GetOptions::new_with_path(VariantPath::from(9))
        .with_as_type(Some(Arc::new(Field::new("value", DataType::Int64, true))));
    let result = variant_get(&input, options.clone()).unwrap();
    assert_eq!(result.data_type(), &DataType::Int64);
    assert_eq!(result.len(), 64);
    assert_eq!(result.null_count(), 64);

    c.bench_function("variant_get_list_index_all_oob_int64_64_rows", |b| {
        b.iter(|| variant_get(&input, options.clone()).unwrap())
    });
}

pub fn variant_get_shredded_utf8_bench(c: &mut Criterion) {
    let variant_array = create_shredded_utf8_variant_array(8192);
    let input = ArrayRef::from(variant_array);

    let field: FieldRef = Arc::new(Field::new("typed_value", DataType::Utf8, true));
    let options = GetOptions {
        path: vec![].into(),
        as_type: Some(field),
        cast_options: Default::default(),
    };

    c.bench_function("variant_get_shredded_utf8", |b| {
        b.iter(|| variant_get(&input.clone(), options.clone()))
    });
}

pub fn variant_get_unshredded_object_path_bench(c: &mut Criterion) {
    let variant_array = create_unshredded_object_variant_array(VARIANT_GET_UNSHREDDED_OBJECT_ROWS);
    let input = ArrayRef::from(variant_array);
    let field: FieldRef = Arc::new(Field::new("typed_value", DataType::Int32, true));
    // The dot is part of the field name, not a separator between nested fields.
    let path = VariantPath::from(vec![VariantPathElement::field("attr.140")]);
    let options = GetOptions::new_with_path(path).with_as_type(Some(field));

    let result = variant_get(&input, options.clone()).unwrap();
    let result = result.as_any().downcast_ref::<Int32Array>().unwrap();
    assert!(result.iter().all(|value| value == Some(140)));

    c.bench_function("variant_get_unshredded_object_path_262k_rows", |b| {
        b.iter(|| variant_get(&input, options.clone()).unwrap())
    });
}

pub fn variant_get_object_path_metadata_bench(c: &mut Criterion) {
    let size = VARIANT_BATCH_ROWS;
    let num_fields = 300;
    let field = Arc::new(Field::new("typed_value", DataType::Int32, true));
    let path = VariantPath::from(vec![VariantPathElement::field("attr.140")]);
    let options = GetOptions::new_with_path(path).with_as_type(Some(field));
    let mut group = c.benchmark_group("variant_get_object_path_metadata");

    // Alternate two overlapping key sets, always including the lookup target.
    let json_templates = [0, 1].map(|offset| {
        Value::Object(
            (0..num_fields)
                .map(|index| {
                    if index == num_fields / 2 {
                        ("attr.140".to_string(), Value::from(140))
                    } else {
                        (format!("attr.{index:03}.{offset}"), Value::from(index))
                    }
                })
                .collect(),
        )
    });
    for case in [
        "json_to_variant",
        "variant_array_builder",
        "per_row_metadata",
    ] {
        // Fixture construction is outside the timed loop. The producer cases follow their
        // output layouts, including any future dictionary sharing.
        let input = match case {
            "json_to_variant" => {
                let json_strings = json_templates.each_ref().map(Value::to_string);
                let json: ArrayRef = Arc::new(StringArray::from_iter_values(
                    json_strings.iter().cycle().take(size),
                ));
                ArrayRef::from(json_to_variant(&json).unwrap())
            }
            "variant_array_builder" => {
                let mut builder = VariantArrayBuilder::new(size);
                for json in json_templates.iter().cycle().take(size) {
                    let mut object = builder.new_object();
                    // Reverse insertion order produces an unsorted metadata dictionary.
                    for (name, value) in json.as_object().unwrap().iter().rev() {
                        object.insert(name, value.as_i64().unwrap());
                    }
                    object.finish();
                }
                ArrayRef::from(builder.build())
            }
            _ => ArrayRef::from(create_per_row_metadata_variant_array(&json_templates, size)),
        };
        let result = variant_get(&input, options.clone()).unwrap();
        let result = result.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(result.len(), size);
        assert!(result.iter().all(|value| value == Some(140)));

        group.bench_function(case, |b| {
            b.iter(|| variant_get(&input, options.clone()).unwrap())
        });
    }
    group.finish();
}

/// Gets a field that the shredding schema leaves in the leftover `value` column. Rows whose fields
/// are all shredded have a null leftover `value`, so it cannot be reused as unshredded storage.
pub fn variant_get_partial_object_bench(c: &mut Criterion) {
    // The canonical storage that SQL engines request to fix the output type.
    let variant_type: FieldRef = Arc::new(
        Field::new(
            "result",
            DataType::Struct(Fields::from(vec![
                Field::new("metadata", DataType::BinaryView, false),
                Field::new("value", DataType::BinaryView, false),
            ])),
            true,
        )
        .with_extension_type(VariantType),
    );
    let path = VariantPath::from(vec![VariantPathElement::field("attr.140")]);
    let unshredded = create_partially_covered_object_variant_array(VARIANT_BATCH_ROWS);
    let expected = unshredded
        .iter()
        .map(|row| row?.get_object_field("attr.140"))
        .collect::<Vec<_>>();
    let input = shred_variant(&unshredded, &partial_object_shredding_type()).unwrap();
    assert!(input.value_column().null_count() > 0);
    let input = ArrayRef::from(input);

    let mut group = c.benchmark_group("variant_get_partial_object");
    for (case, as_type) in [
        ("as_type_variant", Some(variant_type)),
        ("as_type_none", None),
    ] {
        let options = GetOptions::new_with_path(path.clone()).with_as_type(as_type);
        let result = VariantArray::try_new(&variant_get(&input, options.clone()).unwrap()).unwrap();
        assert!(result.iter().eq(expected.iter().cloned()));
        group.bench_function(case, |b| {
            b.iter(|| variant_get(&input, options.clone()).unwrap())
        });
    }
    group.finish();
}

/// Shreds objects whose fields only partially match the requested shredding schema.
///
/// Every field that is *not* covered by the schema is copied into the leftover `value` column,
/// which requires the builder to resolve that field's name back to its id in the row's metadata
/// dictionary. The source array's dictionary holds 300 field names, so the cost of that name
/// lookup is visible.
pub fn shred_variant_partial_object_bench(c: &mut Criterion) {
    let variant_array = create_unshredded_object_variant_array(VARIANT_BATCH_ROWS);
    let as_type = partial_object_shredding_type();

    c.bench_function("shred_variant_partial_object_8k_rows", |b| {
        b.iter(|| std::hint::black_box(shred_variant(&variant_array, &as_type).unwrap()))
    });
}

/// Same as [`shred_variant_partial_object_bench`], but no field of the source objects is covered
/// by the shredding schema, so all 15 fields per row take the leftover `value` column path.
pub fn shred_variant_unmatched_object_bench(c: &mut Criterion) {
    let variant_array = create_unshredded_object_variant_array(VARIANT_BATCH_ROWS);

    let shredded_fields = (0..5)
        .map(|index| {
            Arc::new(Field::new(
                format!("missing.{index}"),
                DataType::Int32,
                true,
            ))
        })
        .collect::<Vec<FieldRef>>();
    let as_type = DataType::Struct(Fields::from(shredded_fields));

    c.bench_function("shred_variant_unmatched_object_8k_rows", |b| {
        b.iter(|| std::hint::black_box(shred_variant(&variant_array, &as_type).unwrap()))
    });
}

pub fn unshred_variant_bench(c: &mut Criterion) {
    // Little work per row makes the row loop and metadata validation visible.
    bench_unshred_variant(
        c,
        "unshred_variant_primitive",
        create_primitive_variant_array(VARIANT_BATCH_ROWS),
        DataType::Int64,
    );

    // Every field comes from a typed column and is looked up in a small dictionary.
    bench_unshred_variant(
        c,
        "unshred_variant_object",
        create_variant_array_from_json(json_repeated_struct(VARIANT_BATCH_ROWS)),
        DataType::Struct(Fields::from(vec![
            Field::new("first", DataType::Utf8, true),
            Field::new("last", DataType::Utf8, true),
            Field::new("age", DataType::Int64, true),
        ])),
    );

    // Typed fields merge with leftover fields, and all rows share a 300-name dictionary.
    bench_unshred_variant(
        c,
        "unshred_variant_partial_object",
        create_unshredded_object_variant_array(VARIANT_BATCH_ROWS),
        partial_object_shredding_type(),
    );

    // Same documents, but an unsorted dictionary makes every field name lookup a linear scan.
    bench_unshred_variant(
        c,
        "unshred_variant_partial_object_unsorted_metadata",
        create_unshredded_object_variant_array_with_names(VARIANT_BATCH_ROWS, (0..300).rev()),
        partial_object_shredding_type(),
    );

    // `a` holds an object instead of its shredded Int64, and rebuilding it visits every level.
    let json = format!(r#"{{"a":{}}}"#, json_nested_object(5));
    bench_unshred_variant(
        c,
        "unshred_variant_nested_fallback",
        create_variant_array_from_json(std::iter::repeat_n(json, VARIANT_BATCH_ROWS)),
        DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int64, true)])),
    );

    // Lists recurse through elements without metadata field-name lookups.
    bench_unshred_variant(
        c,
        "unshred_variant_list",
        create_variant_array_from_json(json_repeated_list(VARIANT_BATCH_ROWS)),
        DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
    );

    // Field name lookups repeat for each of the 8 objects in a row.
    let json = format!("[{}]", [r#"{"id":1,"name":"n"}"#; 8].join(","));
    let element = DataType::Struct(Fields::from(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    bench_unshred_variant(
        c,
        "unshred_variant_list_of_objects",
        create_variant_array_from_json(std::iter::repeat_n(json, VARIANT_BATCH_ROWS)),
        DataType::List(Arc::new(Field::new("item", element, true))),
    );
}

fn bench_unshred_variant(
    c: &mut Criterion,
    name: &str,
    variant_array: VariantArray,
    as_type: DataType,
) {
    let input = shred_variant(&variant_array, &as_type).unwrap();
    c.bench_function(name, |b| b.iter(|| unshred_variant(&input).unwrap()));
}

pub fn variant_get_utf8_from_int_bench(c: &mut Criterion) {
    bench_variant_get_utf8(c, "variant_get_utf8_from_int", |rng, array_size| {
        let mut vab = VariantArrayBuilder::new(array_size);
        for _ in 0..array_size {
            vab.append_variant(Variant::Int64(rng.random()));
        }
        vab.build()
    });
}

pub fn variant_get_utf8_from_decimal_bench(c: &mut Criterion) {
    bench_variant_get_utf8(c, "variant_get_utf8_from_decimal", |rng, array_size| {
        let mut vab = VariantArrayBuilder::new(array_size);
        for _ in 0..array_size {
            vab.append_variant(Variant::Decimal8(
                VariantDecimal8::try_new(rng.random_range(0..10000000000), 2).unwrap(),
            ));
        }
        vab.build()
    });
}

pub fn variant_get_utf8_from_float_bench(c: &mut Criterion) {
    bench_variant_get_utf8(c, "variant_get_utf8_from_float", |rng, array_size| {
        let mut vab = VariantArrayBuilder::new(array_size);
        for _ in 0..array_size {
            vab.append_variant(Variant::Double(rng.random()))
        }
        vab.build()
    });
}

pub fn variant_get_utf8_from_timestamp_without_timezone_bench(c: &mut Criterion) {
    bench_variant_get_utf8(
        c,
        "variant_get_utf8_from_timestamp_without_timezone",
        |rng, array_size| {
            let mut vab = VariantArrayBuilder::new(array_size);
            for _ in 0..array_size {
                let timestamp = rng.random_range(
                    NaiveDateTime::MIN.and_utc().timestamp_micros()
                        ..=NaiveDateTime::MAX.and_utc().timestamp_micros(),
                );
                vab.append_variant(Variant::TimestampNtzMicros(
                    DateTime::from_timestamp_micros(timestamp)
                        .unwrap() // input always valid
                        .naive_utc(),
                ));
            }
            vab.build()
        },
    );
}

pub fn variant_get_utf8_from_timestamp_with_timezone_bench(c: &mut Criterion) {
    bench_variant_get_utf8(
        c,
        "variant_get_utf8_from_timestamp_with_timezone",
        |rng, array_size| {
            let mut vab = VariantArrayBuilder::new(array_size);
            for _ in 0..array_size {
                let timestamp = rng.random_range(
                    NaiveDateTime::MIN.and_utc().timestamp_micros()
                        ..=NaiveDateTime::MAX.and_utc().timestamp_micros(),
                );
                vab.append_variant(Variant::TimestampMicros(
                    DateTime::from_timestamp_micros(timestamp).unwrap(), // input always valid
                ));
            }
            vab.build()
        },
    );
}

pub fn variant_get_utf8_from_date_bench(c: &mut Criterion) {
    bench_variant_get_utf8(c, "variant_get_utf8_from_date", |rng, array_size| {
        let mut vab = VariantArrayBuilder::new(array_size);
        for _ in 0..array_size {
            let days_since_epoch =
                rng.random_range(NaiveDate::MIN.to_epoch_days()..=NaiveDate::MAX.to_epoch_days());
            vab.append_variant(Variant::Date(
                NaiveDate::from_epoch_days(days_since_epoch).unwrap(),
            ));
        }
        vab.build()
    });
}

pub fn variant_get_utf8_from_time_bench(c: &mut Criterion) {
    bench_variant_get_utf8(c, "variant_get_utf8_from_time", |rng, array_size| {
        let mut vab = VariantArrayBuilder::new(array_size);
        for _ in 0..array_size {
            let micros_since_midnight = rng.random_range(0..=86_400_000_000i64);
            let sec = (micros_since_midnight / 1_000_000) as u32;
            let nano = ((micros_since_midnight % 1_000_000) * 1000) as u32;
            vab.append_variant(Variant::Time(
                NaiveTime::from_num_seconds_from_midnight_opt(sec, nano).unwrap(),
            ));
        }
        vab.build()
    });
}

pub fn variant_get_utf8_from_list_bench(c: &mut Criterion) {
    bench_variant_get_utf8(c, "variant_get_utf8_from_list", |rng, array_size| {
        let mut vab = VariantArrayBuilder::new(array_size);
        for _ in 0..array_size {
            let mut list_builder = vab.new_list();
            list_builder.append_value(Variant::from(rng.random::<i64>()));
            list_builder.append_value(Variant::from(rng.random::<i64>()));
            list_builder.finish();
        }
        vab.build()
    });
}

pub fn variant_get_utf8_from_map_in_list_bench(c: &mut Criterion) {
    bench_variant_get_utf8(c, "variant_get_utf8_from_map_in_list", |rng, array_size| {
        let mut vab = VariantArrayBuilder::new(array_size);
        for _ in 0..array_size {
            let mut list_builder = vab.new_list();
            let mut inner_map_builder = list_builder.new_object();
            inner_map_builder.insert("key1", rng.random::<i64>());
            inner_map_builder.insert("key2", rng.random::<i64>());
            inner_map_builder.insert("key3", rng.random::<i64>());
            inner_map_builder.finish();
            list_builder.finish();
        }
        vab.build()
    })
}

pub fn variant_get_utf8_from_unshredded_string_bench(c: &mut Criterion) {
    bench_variant_get_utf8(
        c,
        "variant_get_utf8_from_unshredded_string",
        |_rng, array_size| {
            let mut vab = VariantArrayBuilder::new(array_size);
            for i in 0..array_size {
                vab.append_variant(Variant::String(format!("value_{i}").as_str()));
            }
            vab.build()
        },
    )
}

fn bench_variant_get_utf8(
    c: &mut Criterion,
    name: &str,
    variant_gen_fun: impl Fn(&mut StdRng, usize) -> VariantArray,
) {
    let field: FieldRef = Arc::new(Field::new("typed_value", DataType::Utf8, true));
    let options = GetOptions::new().with_as_type(Some(field));

    bench_variant_get(c, name, variant_gen_fun, options);
}

fn bench_variant_get(
    c: &mut Criterion,
    name: &str,
    variant_gen_fun: impl Fn(&mut StdRng, usize) -> VariantArray,
    options: GetOptions,
) {
    let array_size = 8192;
    let mut rng = StdRng::seed_from_u64(42);

    let array = variant_gen_fun(&mut rng, array_size);

    let input = ArrayRef::from(array);
    c.bench_function(name, |b| {
        b.iter(|| variant_get(&input, options.clone()).unwrap())
    });
}

pub fn variant_get_binary_from_unshredded_binary_bench(c: &mut Criterion) {
    let field: FieldRef = Arc::new(Field::new("typed_value", DataType::Binary, true));
    let options = GetOptions::new().with_as_type(Some(field));
    bench_variant_get(
        c,
        "variant_get_binary_from_unshredded_binary",
        |_rng, array_size| {
            let mut vab = VariantArrayBuilder::new(array_size);
            for i in 0..array_size {
                vab.append_variant(Variant::Binary(format!("value_{i}").as_bytes()));
            }
            vab.build()
        },
        options,
    )
}

pub fn variant_get_binary_from_string_bench(c: &mut Criterion) {
    let field: FieldRef = Arc::new(Field::new("typed_value", DataType::Binary, true));
    let options = GetOptions::new().with_as_type(Some(field));
    bench_variant_get(
        c,
        "variant_get_binary_from_string",
        |_rng, array_size| {
            let mut vab = VariantArrayBuilder::new(array_size);
            for i in 0..array_size {
                vab.append_variant(Variant::String(format!("value_{i}").as_str()));
            }
            vab.build()
        },
        options,
    );
}

pub fn variant_get_decimal_from_int_bench(c: &mut Criterion) {
    let int32 = |rng: &mut StdRng| Variant::Int32(rng.random_range(-1_000_000..1_000_000));
    let int64 = |rng: &mut StdRng| Variant::Int64(rng.random_range(-1_000_000..1_000_000));
    bench_variant_get_decimal(
        c,
        "int32_to_decimal32(9,0)_valid",
        int32,
        DataType::Decimal32(9, 0),
        &[true, false],
    );
    bench_variant_get_decimal(
        c,
        "int64_to_decimal128(38,2)_scale_up",
        int64,
        DataType::Decimal128(38, 2),
        &[true, false],
    );
    bench_variant_get_decimal(
        c,
        "int64_to_decimal256(76,-1)_scale_down",
        int64,
        DataType::Decimal256(76, -1),
        &[true],
    );
    bench_variant_get_decimal(
        c,
        "int64_to_decimal32(9,-20)_all_zero",
        int64,
        DataType::Decimal32(9, -20),
        &[true],
    );

    let wide = |rng: &mut StdRng| Variant::Int64(rng.random_range(5_000_000_000..5_000_100_000));
    bench_variant_get_decimal(
        c,
        "int64_to_decimal32(9,-1)_scale_before_narrowing",
        wide,
        DataType::Decimal32(9, -1),
        &[true],
    );
    let overflow = |rng: &mut StdRng| Variant::Int32(rng.random_range(100_000_000..1_000_000_000));
    bench_variant_get_decimal(
        c,
        "int32_to_decimal32(8,0)_precision_overflow",
        overflow,
        DataType::Decimal32(8, 0),
        &[true],
    );
}

pub fn variant_get_decimal_from_float_bench(c: &mut Criterion) {
    let float = |rng: &mut StdRng| Variant::Float(rng.random_range(-9999.0..9999.0));
    let double = |rng: &mut StdRng| Variant::Double(rng.random_range(-9999.0..9999.0));
    bench_variant_get_decimal(
        c,
        "float_to_decimal32(7,2)_valid",
        float,
        DataType::Decimal32(7, 2),
        &[true, false],
    );
    bench_variant_get_decimal(
        c,
        "double_to_decimal128(20,3)_valid",
        double,
        DataType::Decimal128(20, 3),
        &[true, false],
    );
    bench_variant_get_decimal(
        c,
        "double_to_decimal256(40,-2)_scale_down",
        double,
        DataType::Decimal256(40, -2),
        &[true],
    );

    // Include direct and rounding-induced precision overflow for both source types.
    // Before #11302 these return out-of-precision values instead of nulls. Keep
    // the fixture usable on both revisions so the cost of the fix can be measured.
    let samples = [1000.0, -1000.0, 999.75, -999.75];
    bench_variant_get_decimal(
        c,
        "float_to_decimal64(3,0)_precision_overflow",
        |rng| Variant::Float(samples[rng.random_range(0..samples.len())] as f32),
        DataType::Decimal64(3, 0),
        &[true],
    );
    bench_variant_get_decimal(
        c,
        "double_to_decimal64(3,0)_precision_overflow",
        |rng| Variant::Double(samples[rng.random_range(0..samples.len())]),
        DataType::Decimal64(3, 0),
        &[true],
    );

    let samples = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
    bench_variant_get_decimal(
        c,
        "double_to_decimal128(20,3)_non_finite",
        |rng| Variant::Double(samples[rng.random_range(0..samples.len())]),
        DataType::Decimal128(20, 3),
        &[true],
    );
}

pub fn variant_get_decimal_from_string_bench(c: &mut Criterion) {
    let samples = ["123.45", "-67.89", "0"];
    bench_variant_get_decimal(
        c,
        "short_string_to_decimal32(7,2)_valid",
        |rng| Variant::from(samples[rng.random_range(0..samples.len())]),
        DataType::Decimal32(7, 2),
        &[true, false],
    );

    // Exceed the 63-byte short-string limit while keeping the values in range.
    let samples = [
        "0000000000000000000000000000000000000000000000000000000000000000123.45",
        "-000000000000000000000000000000000000000000000000000000000000000067.89",
    ];
    bench_variant_get_decimal(
        c,
        "string_to_decimal128(38,3)_long",
        |rng| Variant::from(samples[rng.random_range(0..samples.len())]),
        DataType::Decimal128(38, 3),
        &[true, false],
    );
    let samples = [
        "1234567890123456789012345678901234567890.12",
        "-1234567890123456789012345678901234567890.12",
    ];
    bench_variant_get_decimal(
        c,
        "short_string_to_decimal256(76,2)_wide",
        |rng| Variant::from(samples[rng.random_range(0..samples.len())]),
        DataType::Decimal256(76, 2),
        &[true],
    );

    let samples = ["12345.67", "-6789.01", "0"];
    bench_variant_get_decimal(
        c,
        "short_string_to_decimal256(40,-2)_scale_down",
        |rng| Variant::from(samples[rng.random_range(0..samples.len())]),
        DataType::Decimal256(40, -2),
        &[true],
    );
}

fn bench_variant_get_decimal(
    c: &mut Criterion,
    name: &str,
    value: impl Fn(&mut StdRng) -> Variant<'static, 'static>,
    target: DataType,
    modes: &[bool],
) {
    for &safe in modes {
        let options = GetOptions::new()
            .with_as_type(Some(Arc::new(Field::new(
                "typed_value",
                target.clone(),
                true,
            ))))
            .with_cast_options(CastOptions {
                safe,
                ..Default::default()
            });
        let mode = if safe { "safe" } else { "strict" };
        bench_variant_get(
            c,
            &format!("variant_get_decimal_{name}_8192_{mode}"),
            |rng, array_size| {
                // Unshredded input exercises Variant's scalar conversion. Keep
                // the requested source type and make every tenth row null.
                let mut builder = VariantArrayBuilder::new(array_size);
                for i in 0..array_size {
                    if i % 10 == 0 {
                        builder.append_null();
                    } else {
                        builder.append_variant(value(rng));
                    }
                }
                builder.build()
            },
            options,
        );
    }
}

/// Benchmarks [`cast_to_variant`] over one input per cost class of
/// `ArrowToVariantRowBuilder`, which `cast_to_variant_with_options` selects once and then drives
/// per row:
///
/// * `primitive_int64`: a fixed-size append, the cheapest row.
/// * `string`: a variable-length byte copy.
/// * `list_int64`: a nested builder, entered once per row.
/// * `struct_4_fields`: a nested builder that also interns field names into the metadata
///   dictionary, so it is the only class whose per-row cost grows the metadata column.
/// * `all_null_int64`: the early return that appends nulls without running the row loop.
pub fn cast_to_variant_bench(c: &mut Criterion) {
    let rows = VARIANT_BATCH_ROWS;

    let primitive: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows as i64));

    let strings: ArrayRef = Arc::new(StringArray::from_iter_values(
        (0..rows).map(|i| format!("row-{i:08}")),
    ));

    // Four elements per row, so the nested builder is entered once and appends four values.
    const LIST_LEN: usize = 4;
    let list: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(DataType::Int64, true)),
        OffsetBuffer::from_lengths(std::iter::repeat_n(LIST_LEN, rows)),
        Arc::new(Int64Array::from_iter_values(0..(rows * LIST_LEN) as i64)),
        None,
    ));

    let structs: ArrayRef = Arc::new(
        StructArray::try_new(
            Fields::from(vec![
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Utf8, true),
                Field::new("c", DataType::Boolean, true),
                Field::new("d", DataType::Float64, true),
            ]),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows as i64)),
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|i| format!("v{i:06}")),
                )),
                Arc::new(BooleanArray::from_iter((0..rows).map(|i| Some(i % 2 == 0)))),
                Arc::new(Float64Array::from_iter_values(
                    (0..rows).map(|i| i as f64 + 0.5),
                )),
            ],
            None,
        )
        .expect("struct fields and arrays agree by construction"),
    );

    let all_null: ArrayRef = new_null_array(&DataType::Int64, rows);

    for (name, array) in [
        ("primitive_int64", &primitive),
        ("string", &strings),
        ("list_int64", &list),
        ("struct_4_fields", &structs),
        ("all_null_int64", &all_null),
    ] {
        let id = format!("cast_to_variant {name} ({rows} rows)");
        c.bench_function(&id, |b| {
            b.iter(|| std::hint::black_box(cast_to_variant(array.as_ref()).unwrap()));
        });
    }
}

criterion_group!(
    benches,
    variant_get_bench,
    variant_get_list_index_bench,
    variant_get_list_index_all_oob_int64_bench,
    variant_get_shredded_utf8_bench,
    variant_get_unshredded_object_path_bench,
    variant_get_object_path_metadata_bench,
    variant_get_partial_object_bench,
    shred_variant_partial_object_bench,
    shred_variant_unmatched_object_bench,
    unshred_variant_bench,
    variant_array_builder_build_bench,
    cast_to_variant_bench,
    benchmark_batch_json_string_to_variant,
    variant_to_json_bench,
    variant_to_json_primitive_bench,
    variant_get_utf8_from_unshredded_string_bench,
    variant_get_binary_from_unshredded_binary_bench,
    variant_get_utf8_from_int_bench,
    variant_get_utf8_from_decimal_bench,
    variant_get_utf8_from_float_bench,
    variant_get_utf8_from_timestamp_without_timezone_bench,
    variant_get_utf8_from_timestamp_with_timezone_bench,
    variant_get_utf8_from_date_bench,
    variant_get_utf8_from_time_bench,
    variant_get_utf8_from_list_bench,
    variant_get_utf8_from_map_in_list_bench,
    variant_get_binary_from_string_bench,
    variant_get_decimal_from_int_bench,
    variant_get_decimal_from_float_bench,
    variant_get_decimal_from_string_bench,
);

criterion_main!(benches);

/// Creates a `VariantArray` with a specified number of Variant::Int64 values each with random value.
fn create_primitive_variant_array(size: usize) -> VariantArray {
    let mut rng = StdRng::seed_from_u64(42);

    let mut variant_builder = VariantArrayBuilder::new(1);

    for _ in 0..size {
        let mut builder = VariantBuilder::new();
        builder.append_value(rng.random::<i64>());
        let (metadata, value) = builder.finish();
        variant_builder.append_variant(Variant::try_new(&metadata, &value).unwrap());
    }

    variant_builder.build()
}

/// Reuses the person generator, alternating schemas in runs of 64 rows for metadata encoding.
fn create_object_variant_array(size: usize) -> VariantArray {
    let json = json_repeated_struct(size).enumerate().map(|(i, json)| {
        if i / 64 % 2 == 0 {
            json
        } else {
            json.replace("\"age\":", "\"years\":")
        }
    });
    create_variant_array_from_json(json)
}

/// Encodes the two metadata dictionaries from `create_object_variant_array` while
/// preserving BinaryView storage and the value column. Run-end encoding uses 64-row runs.
fn create_encoded_metadata_variant_arrays(objects: &VariantArray) -> (ArrayRef, ArrayRef) {
    let metadata = objects.metadata_column();
    let dictionary_type =
        DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::BinaryView));
    let dictionary = cast(metadata, &dictionary_type).unwrap();

    let ree_type = DataType::RunEndEncoded(
        Arc::new(Field::new("run_ends", DataType::Int32, false)),
        Arc::new(Field::new("values", DataType::BinaryView, false)),
    );
    let ree = cast(metadata, &ree_type).unwrap();

    let with_metadata = |metadata: ArrayRef| -> ArrayRef {
        Arc::new(
            StructArrayAssembler::new()
                .with_field("metadata", metadata, false)
                .with_field("value", objects.value_column().clone(), false)
                .build()
                .unwrap(),
        )
    };
    (with_metadata(dictionary), with_metadata(ree))
}

/// Creates a `VariantArray` where the values are already shredded as UTF8.
fn create_shredded_utf8_variant_array(size: usize) -> VariantArray {
    let metadata =
        BinaryViewArray::from_iter_values(std::iter::repeat_n(EMPTY_VARIANT_METADATA_BYTES, size));
    let typed_value = StringArray::from_iter_values((0..size).map(|i| format!("value_{i}")));

    let metadata_ref: ArrayRef = Arc::new(metadata);
    let typed_value_ref: ArrayRef = Arc::new(typed_value);

    let fields = Fields::from(vec![
        Arc::new(Field::new(
            "metadata",
            metadata_ref.data_type().clone(),
            false,
        )),
        Arc::new(Field::new(
            "typed_value",
            typed_value_ref.data_type().clone(),
            true,
        )),
    ]);

    let struct_array = StructArray::new(fields, vec![metadata_ref, typed_value_ref], None);
    let struct_array_ref: ArrayRef = Arc::new(struct_array);

    VariantArray::try_new(struct_array_ref.as_ref())
        .expect("created struct should be a valid shredded variant")
}

/// Keeps metadata unshared even if `json_to_variant` or `VariantArrayBuilder` starts sharing it.
/// `BinaryViewArray::from_iter_values` copies each row's metadata into its own byte range.
fn create_per_row_metadata_variant_array(json_templates: &[Value], size: usize) -> VariantArray {
    let templates = json_templates
        .iter()
        .map(|json| {
            let mut builder = VariantBuilder::new();
            append_json(json, &mut builder).unwrap();
            builder.finish()
        })
        .collect::<Vec<_>>();
    let rows = templates.iter().cycle().take(size);
    let metadata = BinaryViewArray::from_iter_values(rows.clone().map(|(metadata, _)| metadata));
    let value = BinaryViewArray::from_iter_values(rows.map(|(_, value)| value));
    assert_ne!(
        metadata.value(0).as_ptr(),
        metadata.value(templates.len()).as_ptr()
    );
    let input = StructArrayAssembler::new()
        .with_field("metadata", Arc::new(metadata), false)
        .with_field("value", Arc::new(value), false)
        .build()
        .unwrap();
    VariantArray::try_new(&input).unwrap()
}

fn create_unshredded_object_variant_array(size: usize) -> VariantArray {
    create_unshredded_object_variant_array_with_names(size, 0..300)
}

fn create_unshredded_object_variant_array_with_names(
    size: usize,
    names: impl Iterator<Item = usize>,
) -> VariantArray {
    let field_names = names
        .map(|index| format!("attr.{index:03}"))
        .collect::<Vec<_>>();
    let mut builder =
        VariantBuilder::new().with_field_names(field_names.iter().map(String::as_str));
    let mut object = builder.new_object();
    for index in (0..300).step_by(20) {
        object.insert(&format!("attr.{index:03}"), index);
    }
    object.finish();
    let (metadata, value) = builder.finish();

    let repeated_view = |value: Vec<u8>| {
        let len = u32::try_from(value.len()).unwrap();
        let mut builder = BinaryViewBuilder::with_capacity(size);
        let block = builder.append_block(Buffer::from(value));
        for _ in 0..size {
            builder.try_append_view(block, 0, len).unwrap();
        }
        builder.finish()
    };
    let metadata: ArrayRef = Arc::new(repeated_view(metadata));
    let value: ArrayRef = Arc::new(repeated_view(value));
    let fields = Fields::from(vec![
        Arc::new(Field::new("metadata", DataType::BinaryView, false)),
        Arc::new(Field::new("value", DataType::BinaryView, false)),
    ]);
    let input: ArrayRef = Arc::new(StructArray::new(fields, vec![metadata, value], None));

    VariantArray::try_new(input.as_ref())
        .expect("created struct should be a valid unshredded variant")
}

/// Objects with the 15 fields of [`create_unshredded_object_variant_array`], except that a random
/// half of the rows hold only the 5 fields that [`partial_object_shredding_type`] shreds. Each row
/// has its own metadata with only its field names, as writers produce.
fn create_partially_covered_object_variant_array(size: usize) -> VariantArray {
    let mut rng = StdRng::seed_from_u64(42);
    let mut builder = VariantArrayBuilder::new(size);
    for _ in 0..size {
        let num_fields = if rng.random() { 15 } else { 5 };
        let mut object = builder.new_object();
        for index in (0..300).step_by(20).take(num_fields) {
            object.insert(&format!("attr.{index:03}"), index);
        }
        object.finish();
    }
    builder.build()
}

fn partial_object_shredding_type() -> DataType {
    // The source objects have 15 fields (`attr.000`, `attr.020`, ... `attr.280`). Shred the first
    // 5 of them, leaving the other 10 to be written to the leftover `value` column.
    let shredded_fields = (0..300)
        .step_by(20)
        .take(5)
        .map(|index| {
            Arc::new(Field::new(
                format!("attr.{index:03}"),
                DataType::Int32,
                true,
            ))
        })
        .collect::<Vec<FieldRef>>();
    DataType::Struct(Fields::from(shredded_fields))
}

fn create_variant_array_from_json(json: impl IntoIterator<Item = String>) -> VariantArray {
    let input: ArrayRef = Arc::new(StringArray::from_iter_values(json));
    json_to_variant(&input).unwrap()
}

/// Return a JSON object nested `depth` levels deep with two fields per object.
fn json_nested_object(depth: usize) -> String {
    if depth == 0 {
        return "1".to_string();
    }
    let child = json_nested_object(depth - 1);
    format!(r#"{{"l{depth}":{child},"r{depth}":{child}}}"#)
}

/// Return an iterator off JSON strings, each representing a person
/// with random first name, last name, and age.
///
/// Example:
/// ```json
/// {
///   "first" : random_string_of_1_to_20_characters,
///   "last" : random_string_of_1_to_20_characters,
///   "age": random_value_between_20_and_80,
/// }
/// ```
fn json_repeated_struct(count: usize) -> impl Iterator<Item = String> {
    let mut rng = StdRng::seed_from_u64(42);
    (0..count).map(move |_| {
        let first: String = (0..rng.random_range(1..=20))
            .map(|_| rng.sample(Alphanumeric) as char)
            .collect();
        let last: String = (0..rng.random_range(1..=20))
            .map(|_| rng.sample(Alphanumeric) as char)
            .collect();
        let age: u8 = rng.random_range(20..=80);
        format!("{{\"first\":\"{first}\",\"last\":\"{last}\",\"age\":{age}}}")
    })
}

/// Return a vector of JSON strings, each representing a list of numbers
///
/// Example:
/// ```json
/// [1.0, 2.0, 3.0, 4.0, 5.0],
/// [5.0],
/// [],
/// null,
/// [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0],
/// ```
fn json_repeated_list(count: usize) -> impl Iterator<Item = String> {
    let mut rng = StdRng::seed_from_u64(42);
    (0..count).map(move |_| {
        let length = rng.random_range(0..=100);
        let mut output = String::new();
        output.push('[');
        for i in 0..length {
            let value: f64 = rng.random_range(0.0..10000.0);
            write!(&mut output, "{value:.1}").unwrap();
            if i < length - 1 {
                output.push(',');
            }
        }

        output.push(']');
        output
    })
}

/// This function generates a vector of JSON strings which have many fields
/// and a random structure (including field names)
fn random_json_structure(count: usize) -> impl Iterator<Item = String> {
    let mut generator = RandomJsonGenerator {
        null_weight: 5,
        string_weight: 25,
        number_weight: 25,
        boolean_weight: 10,
        object_weight: 25,
        array_weight: 25,
        max_fields: 10,
        max_array_length: 10,
        max_depth: 5,
        ..Default::default()
    };
    (0..count).map(move |_| generator.next().to_string())
}

fn random_structure(count: usize, max_fields: usize) -> impl Iterator<Item = String> {
    let mut generator = RandomJsonGenerator {
        null_weight: 5,
        string_weight: 25,
        number_weight: 25,
        boolean_weight: 10,
        object_weight: 25,
        array_weight: 0,
        max_fields,
        max_array_length: 0,
        max_depth: 1,
        ..Default::default()
    };
    (0..count).map(move |_| generator.next_object().to_string())
}

/// Creates JSON with random structure and fields.
///
/// Each type is created in proportion controlled by the
/// weights
#[derive(Debug)]
struct RandomJsonGenerator {
    /// Random number generator
    rng: StdRng,
    /// the probability of generating a null value
    null_weight: usize,
    /// the probability of generating a string value
    string_weight: usize,
    /// the probability of generating a number value
    number_weight: usize,
    /// the probability of generating a boolean value
    boolean_weight: usize,
    /// the probability of generating an object value
    object_weight: usize,
    /// the probability of generating an array value
    array_weight: usize,

    /// The max number of fields in an object
    max_fields: usize,
    /// the max number of elements in an array
    max_array_length: usize,

    /// The maximum depth of the generated JSON structure
    max_depth: usize,
    /// output buffer
    output_buffer: String,
}

impl Default for RandomJsonGenerator {
    fn default() -> Self {
        let rng = StdRng::seed_from_u64(42);
        Self {
            rng,
            null_weight: 0,
            string_weight: 0,
            number_weight: 0,
            boolean_weight: 0,
            object_weight: 0,
            array_weight: 0,
            max_fields: 1,
            max_array_length: 1,
            max_depth: 1,
            output_buffer: String::new(),
        }
    }
}

impl RandomJsonGenerator {
    // Generate the next random JSON string.
    fn next(&mut self) -> &str {
        self.output_buffer.clear();
        self.append_random_json(0);
        &self.output_buffer
    }

    fn next_object(&mut self) -> &str {
        self.output_buffer.clear();
        self.append_random_json_for_object();
        &self.output_buffer
    }

    fn append_random_json_for_object(&mut self) {
        // use destructuring to ensure each field is used
        let Self {
            rng,
            null_weight,
            string_weight,
            number_weight,
            boolean_weight,
            max_fields,
            output_buffer,
            ..
        } = self;

        write!(output_buffer, "{{").unwrap();
        for i in 0..*max_fields {
            let key_length = rng.random_range(1..=20);
            let key: String = (0..key_length)
                .map(|_| rng.sample(Alphanumeric) as char)
                .collect();
            write!(output_buffer, "\"{key}\":").unwrap();

            let total_weight = *null_weight + *string_weight + *number_weight + *boolean_weight;

            // Generate a random number to determine the type
            let mut random_value: usize = rng.random_range(0..total_weight);

            if random_value <= *null_weight {
                write!(output_buffer, "null").unwrap();
            } else {
                random_value -= *null_weight;

                if random_value <= *string_weight {
                    // Generate a random string between 1 and 20 characters
                    let length = rng.random_range(1..=20);
                    let random_string: String = (0..length)
                        .map(|_| rng.sample(Alphanumeric) as char)
                        .collect();
                    write!(output_buffer, "\"{random_string}\"").unwrap();
                } else {
                    random_value -= *string_weight;

                    if random_value <= *number_weight {
                        // 50% chance of generating an integer or a float
                        if rng.random_bool(0.5) {
                            // Generate a random integer
                            let random_integer: i64 = rng.random_range(-1000..1000);
                            write!(output_buffer, "{random_integer}").unwrap();
                        } else {
                            // Generate a random float
                            let random_float: f64 = rng.random_range(-1000.0..1000.0);
                            write!(output_buffer, "{random_float}").unwrap();
                        }
                    } else {
                        random_value -= *number_weight;

                        if random_value <= *boolean_weight {
                            // Generate a random boolean
                            let random_boolean: bool = rng.random();
                            write!(output_buffer, "{random_boolean}").unwrap();
                        }
                    }
                }
            }
            if i < *max_fields - 1 {
                write!(output_buffer, ",").unwrap();
            }
        }
        write!(&mut self.output_buffer, "}}").unwrap();
    }

    /// Appends a random JSON value to the output buffer.
    fn append_random_json(&mut self, current_depth: usize) {
        // use destructuring to ensure each field is used
        let Self {
            rng,
            null_weight,
            string_weight,
            number_weight,
            boolean_weight,
            object_weight,
            array_weight,
            max_fields,
            max_array_length,
            max_depth,
            output_buffer,
        } = self;

        if current_depth >= *max_depth {
            write!(output_buffer, "\"max_depth reached\"").unwrap();
            return;
        }

        let total_weight = *null_weight
            + *string_weight
            + *number_weight
            + *boolean_weight
            + *object_weight
            + *array_weight;

        // Generate a random number to determine the type
        let mut random_value: usize = rng.random_range(0..total_weight);

        if random_value <= *null_weight {
            write!(output_buffer, "null").unwrap();
            return;
        }
        random_value -= *null_weight;

        if random_value <= *string_weight {
            // Generate a random string between 1 and 20 characters
            let length = rng.random_range(1..=20);
            let random_string: String = (0..length)
                .map(|_| rng.sample(Alphanumeric) as char)
                .collect();
            write!(output_buffer, "\"{random_string}\"").unwrap();
            return;
        }
        random_value -= *string_weight;

        if random_value <= *number_weight {
            // 50% chance of generating an integer or a float
            if rng.random_bool(0.5) {
                // Generate a random integer
                let random_integer: i64 = rng.random_range(-1000..1000);
                write!(output_buffer, "{random_integer}").unwrap();
            } else {
                // Generate a random float
                let random_float: f64 = rng.random_range(-1000.0..1000.0);
                write!(output_buffer, "{random_float}").unwrap();
            }
            return;
        }
        random_value -= *number_weight;

        if random_value <= *boolean_weight {
            // Generate a random boolean
            let random_boolean: bool = rng.random();
            write!(output_buffer, "{random_boolean}").unwrap();
            return;
        }
        random_value -= *boolean_weight;

        if random_value <= *object_weight {
            // Generate a random object
            let num_fields = rng.random_range(1..=*max_fields);

            write!(output_buffer, "{{").unwrap();
            for i in 0..num_fields {
                let key_length = self.rng.random_range(1..=20);
                let key: String = (0..key_length)
                    .map(|_| self.rng.sample(Alphanumeric) as char)
                    .collect();
                write!(&mut self.output_buffer, "\"{key}\":").unwrap();
                self.append_random_json(current_depth + 1);
                if i < num_fields - 1 {
                    write!(&mut self.output_buffer, ",").unwrap();
                }
            }
            write!(&mut self.output_buffer, "}}").unwrap();
            return;
        }
        random_value -= *object_weight;

        if random_value <= *array_weight {
            // Generate a random array
            let length = rng.random_range(1..=*max_array_length);
            write!(output_buffer, "[").unwrap();
            for i in 0..length {
                self.append_random_json(current_depth + 1);
                if i < length - 1 {
                    write!(&mut self.output_buffer, ",").unwrap();
                }
            }
            write!(&mut self.output_buffer, "]").unwrap();
            return;
        }

        panic!("Random value did not match any type");
    }
}
