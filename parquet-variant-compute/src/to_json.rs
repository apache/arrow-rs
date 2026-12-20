// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Module for transforming a batch of Variants into JSON strings.

use crate::VariantArray;
use crate::unshred_variant::unshred_if_nested;
use arrow::array::{ArrayRef, BooleanBufferBuilder, StringArray};
use arrow::buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::ArrowError;
use chrono::TimeZone;
use parquet_variant_json::VariantToJsonOptions;

/// Transform a [`VariantArray`] to a batch of JSON strings where nulls are preserved.
pub fn variant_to_json(input: &ArrayRef) -> Result<StringArray, ArrowError> {
    variant_to_json_with_options(input, &VariantToJsonOptions::default())
}

/// Transform a [`VariantArray`] to JSON strings with the provided options.
/// Nulls are preserved.
pub fn variant_to_json_with_options<Tz: TimeZone>(
    input: &ArrayRef,
    options: &VariantToJsonOptions<Tz>,
) -> Result<StringArray, ArrowError> {
    let array = unshred_if_nested(VariantArray::try_new(input)?)?;

    // Zero-copy builder
    // The size per JSON string is assumed to be 128 bytes. If this holds true, resizing could be
    // minimized for performance.
    let mut json_buffer: Vec<u8> = Vec::with_capacity(array.len() * 128);
    let mut offsets: Vec<i32> = Vec::with_capacity(array.len() + 1);
    let mut validity = BooleanBufferBuilder::new(array.len());
    let mut current_offset: i32 = 0;
    offsets.push(current_offset);

    for i in 0..array.len() {
        if array.is_null(i) {
            validity.append(false);
            offsets.push(current_offset);
        } else {
            let variant = array.try_value(i)?;
            let start_len = json_buffer.len();
            options.to_json(&variant, &mut json_buffer)?;
            let written = (json_buffer.len() - start_len) as i32;
            current_offset += written;
            offsets.push(current_offset);
            validity.append(true);
        }
    }

    let offsets_buffer = OffsetBuffer::new(ScalarBuffer::from(offsets));
    let value_buffer = Buffer::from_vec(json_buffer);
    let null_buffer = NullBuffer::new(validity.finish());

    StringArray::try_new(offsets_buffer, value_buffer, Some(null_buffer))
}

#[cfg(test)]
mod test {
    use crate::{
        VariantArrayBuilder, shred_variant, variant_to_json, variant_to_json_with_options,
    };
    use arrow::array::timezone::{Tz, tzdb_version};
    use arrow::array::{Array, ArrayRef, BinaryBuilder, BooleanBufferBuilder, StructArray};
    use arrow::buffer::NullBuffer;
    use arrow::datatypes::{DataType, Field, TimeUnit};
    use arrow_schema::Fields;
    use chrono::DateTime;
    use parquet_variant::{Variant, VariantBuilder};
    use parquet_variant_json::VariantToJsonOptions;
    use std::sync::Arc;

    #[test]
    fn test_variant_to_json_with_timezone_and_nested_shredding() {
        let ts = DateTime::from_timestamp_micros(123_456).unwrap();
        let mut row = VariantBuilder::new();
        row.new_object()
            .with_field("ts", Variant::TimestampMicros(ts))
            .with_field("literal", "1970-01-01T00:00:00+00:00")
            .finish();
        let (metadata, value) = row.finish();

        let mut input = VariantArrayBuilder::new(4);
        input.append_variant(Variant::try_new(&metadata, &value).unwrap());
        input.append_null();
        input.append_variant(Variant::Null);
        input.append_variant(Variant::TimestampMicros(DateTime::UNIX_EPOCH));
        let input = input.build();
        let schema = DataType::Struct(
            vec![Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            )]
            .into(),
        );
        let shredded = shred_variant(&input, &schema).unwrap();
        assert!(shredded.typed_value_column().is_some());

        let timezone: Tz = "-08:00".parse().unwrap();
        let options = VariantToJsonOptions::with_timezone(timezone);
        let expected = [
            Some(
                r#"{"literal":"1970-01-01T00:00:00+00:00","ts":"1969-12-31T16:00:00.123456-08:00"}"#,
            ),
            None,
            Some("null"),
            Some(r#""1969-12-31T16:00:00-08:00""#),
        ];
        let after_object = expected[0].unwrap().len() as i32;
        let after_json_null = after_object + expected[2].unwrap().len() as i32;
        let after_timestamp = after_json_null + expected[3].unwrap().len() as i32;
        for input in [input, shredded] {
            let input: ArrayRef = Arc::new(input.into_inner());
            let actual = variant_to_json_with_options(&input, &options).unwrap();
            assert!(actual.iter().eq(expected));
            assert_eq!(
                actual.value_offsets(),
                &[
                    0,
                    after_object,
                    after_object,
                    after_json_null,
                    after_timestamp
                ]
            );
            assert_eq!(actual.value_data().len(), after_timestamp as usize);

            let defaults = VariantToJsonOptions::default();
            let utc = variant_to_json_with_options(&input, &defaults).unwrap();
            assert_eq!(utc, variant_to_json(&input).unwrap());
            assert_eq!(utc.value(3), r#""1970-01-01T00:00:00+00:00""#);
        }
    }

    #[test]
    fn test_variant_to_json_evaluates_named_timezone_per_instant() {
        let timezone = "America/Los_Angeles".parse::<Tz>();
        if tzdb_version().is_none() {
            assert!(timezone.is_err());
            return;
        }
        let options = VariantToJsonOptions::with_timezone(timezone.unwrap());
        let cases = [
            ("2024-03-10T09:59:59Z", r#""2024-03-10T01:59:59-08:00""#),
            ("2024-03-10T10:00:00Z", r#""2024-03-10T03:00:00-07:00""#),
            (
                "2024-11-03T08:30:00.123456789Z",
                r#""2024-11-03T01:30:00.123456789-07:00""#,
            ),
            (
                "2024-11-03T09:30:00.123456789Z",
                r#""2024-11-03T01:30:00.123456789-08:00""#,
            ),
        ];
        let mut builder = VariantArrayBuilder::new(cases.len());
        for (timestamp, expected) in cases {
            let timestamp = DateTime::parse_from_rfc3339(timestamp).unwrap().to_utc();
            let variant = Variant::TimestampNanos(timestamp);
            assert_eq!(options.to_json_string(&variant).unwrap(), expected);
            assert_eq!(
                options.to_json_value(&variant).unwrap(),
                serde_json::from_str::<serde_json::Value>(expected).unwrap()
            );
            builder.append_variant(variant);
        }
        let input: ArrayRef = Arc::new(builder.build().into_inner());
        let actual = variant_to_json_with_options(&input, &options).unwrap();
        assert!(actual.iter().eq(cases.map(|(_, expected)| Some(expected))));
    }

    #[test]
    fn test_variant_to_json() {
        let mut metadata_builder = BinaryBuilder::new();
        let mut value_builder = BinaryBuilder::new();

        // Row 0: [1, 0, 0], [12, 0]
        metadata_builder.append_value([1, 0, 0]);
        value_builder.append_value([12, 0]);

        // Row 1: null
        metadata_builder.append_null();
        value_builder.append_null();

        // Row 2: [1, 1, 0, 1, 97], [2, 1, 0, 0, 1, 32]
        metadata_builder.append_value([1, 1, 0, 1, 97]);
        value_builder.append_value([2, 1, 0, 0, 2, 12, 32]);

        // Row 3: [1, 0, 0], [0]
        metadata_builder.append_value([1, 0, 0]);
        value_builder.append_value([0]);

        // Row 4: null
        metadata_builder.append_null();
        value_builder.append_null();

        let metadata_array = Arc::new(metadata_builder.finish()) as ArrayRef;
        let value_array = Arc::new(value_builder.finish()) as ArrayRef;

        let fields: Fields = vec![
            Field::new("metadata", DataType::Binary, true),
            Field::new("value", DataType::Binary, true),
        ]
        .into();

        let mut validity = BooleanBufferBuilder::new(value_array.len());
        for i in 0..value_array.len() {
            let is_valid = value_array.is_valid(i) && metadata_array.is_valid(i);
            validity.append(is_valid);
        }
        let null_buffer = NullBuffer::new(validity.finish());

        let struct_array = StructArray::new(
            fields,
            vec![metadata_array.clone(), value_array.clone()],
            Some(null_buffer), // Null bitmap (let Arrow infer from children)
        );

        let input = Arc::new(struct_array) as ArrayRef;

        let result = variant_to_json(&input).unwrap();

        // Expected output: ["0", null, "{\"a\":32}", "null", null]
        let expected = vec![Some("0"), None, Some("{\"a\":32}"), Some("null"), None];

        let result_vec: Vec<Option<&str>> = (0..result.len())
            .map(|i| {
                if result.is_null(i) {
                    None
                } else {
                    Some(result.value(i))
                }
            })
            .collect();

        assert_eq!(result_vec, expected);
    }
}
