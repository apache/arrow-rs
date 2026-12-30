// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::ArrowDictionaryKeyType;
use arrow_array::{
    Array, ArrayRef, BinaryArray, DictionaryArray, LargeBinaryArray, PrimitiveArray, UInt32Array,
};
use arrow_buffer::{ArrowNativeType, ScalarBuffer};
use arrow_schema::{ArrowError, DataType, Field, FieldRef};
use arrow_select::take::take;

use crate::reader::tape::Tape;
use crate::reader::{ArrayDecoder, DecoderContext};

pub struct DictionaryArrayDecoder<K> {
    decoder: Box<dyn ArrayDecoder>,
    phantom: PhantomData<K>,
}

impl<K: ArrowDictionaryKeyType> DictionaryArrayDecoder<K> {
    pub fn new(
        ctx: &DecoderContext,
        field: &FieldRef,
        is_nullable: bool,
    ) -> Result<Self, ArrowError> {
        let DataType::Dictionary(_, value_type) = field.data_type() else {
            unreachable!()
        };
        if !is_supported_value_type(value_type) {
            return Err(ArrowError::NotYetImplemented(format!(
                "Support for {} in JSON reader",
                field.data_type()
            )));
        }
        let values_field = Arc::new(Field::new("", value_type.as_ref().clone(), is_nullable));
        let decoder = ctx.make_decoder(&values_field, is_nullable)?;

        Ok(Self {
            decoder,
            phantom: Default::default(),
        })
    }
}

/// Value types that [`deduplicate`] can compare by their bytes.
fn is_supported_value_type(data_type: &DataType) -> bool {
    data_type.is_numeric()
        || data_type.is_string()
        || data_type.is_binary()
        || (data_type.is_temporal()
            && !matches!(data_type, DataType::Interval(_) | DataType::Duration(_)))
}

impl<K: ArrowDictionaryKeyType + Send> ArrayDecoder for DictionaryArrayDecoder<K> {
    fn decode(&mut self, tape: &Tape<'_>, pos: &[u32]) -> Result<ArrayRef, ArrowError> {
        let values = self.decoder.decode(tape, pos)?;
        let (keys, first_rows) = deduplicate(values.as_ref())?;

        // Keys are consecutive, so if the largest fits then they all do
        if let Some(max_key) = first_rows.len().checked_sub(1) {
            K::Native::from_usize(max_key).ok_or(ArrowError::DictionaryKeyOverflowError)?;
        }
        let keys: ScalarBuffer<K::Native> = keys
            .into_iter()
            .map(|key| K::Native::usize_as(key as usize))
            .collect();
        let keys = PrimitiveArray::<K>::try_new(keys, values.nulls().cloned())?;

        let values = take(values.as_ref(), &UInt32Array::from(first_rows), None)?;
        // `take` keeps the buffers of a view array, which still hold the duplicates
        let values: ArrayRef = match values.data_type() {
            DataType::Utf8View => Arc::new(values.as_string_view().gc()),
            DataType::BinaryView => Arc::new(values.as_binary_view().gc()),
            _ => values,
        };
        Ok(Arc::new(DictionaryArray::try_new(keys, values)?))
    }
}

/// Returns the key of each row, in order of first appearance, and the row where each key
/// first appears. The key of a null row is 0.
///
/// This is not generic over the key type, and `cast` is avoided, because either would compile
/// packing code for every combination of key and value type.
fn deduplicate(values: &dyn Array) -> Result<(Vec<u32>, Vec<u32>), ArrowError> {
    let data_type = values.data_type();
    Ok(match data_type {
        DataType::Utf8 => {
            let values = BinaryArray::from(values.as_string::<i32>().clone());
            deduplicate_bytes(&values, |i| values.value(i))
        }
        DataType::LargeUtf8 => {
            let values = LargeBinaryArray::from(values.as_string::<i64>().clone());
            deduplicate_bytes(&values, |i| values.value(i))
        }
        DataType::Utf8View => {
            let values = values.as_string_view().clone().to_binary_view();
            deduplicate_bytes(&values, |i| values.value(i))
        }
        DataType::Binary => {
            let values = values.as_binary::<i32>();
            deduplicate_bytes(values, |i| values.value(i))
        }
        DataType::LargeBinary => {
            let values = values.as_binary::<i64>();
            deduplicate_bytes(values, |i| values.value(i))
        }
        DataType::BinaryView => {
            let values = values.as_binary_view();
            deduplicate_bytes(values, |i| values.value(i))
        }
        _ => {
            let width = match data_type {
                DataType::FixedSizeBinary(width) => *width as usize,
                _ => data_type.primitive_width().ok_or_else(|| {
                    ArrowError::NotYetImplemented(format!(
                        "Support for dictionary of {data_type} in JSON reader"
                    ))
                })?,
            };
            let data = values.to_data();
            let bytes = &data.buffers()[0].as_slice()[data.offset() * width..];
            deduplicate_bytes(values, |i| &bytes[i * width..(i + 1) * width])
        }
    })
}

fn deduplicate_bytes<'a>(
    array: &dyn Array,
    value: impl Fn(usize) -> &'a [u8],
) -> (Vec<u32>, Vec<u32>) {
    let mut seen = HashMap::<&[u8], u32, _>::with_capacity_and_hasher(
        array.len(),
        ahash::RandomState::default(),
    );
    let mut first_rows = Vec::new();
    let keys = (0..array.len())
        .map(|row| {
            if array.is_null(row) {
                return 0;
            }
            *seen.entry(value(row)).or_insert_with(|| {
                // Rows come from `u32` tape positions, so they fit
                first_rows.push(row as u32);
                first_rows.len() as u32 - 1
            })
        })
        .collect();
    (keys, first_rows)
}

#[cfg(test)]
mod tests {
    use std::fmt::Write;

    use arrow_array::RecordBatch;
    use arrow_cast::cast;
    use arrow_schema::{Schema, TimeUnit};
    use rstest::rstest;

    use super::*;
    use crate::ReaderBuilder;

    fn read(json: &str, data_type: DataType) -> Result<ArrayRef, ArrowError> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", data_type, true)]));
        let mut decoder = ReaderBuilder::new(schema).build_decoder()?;
        assert_eq!(decoder.decode(json.as_bytes())?, json.len());
        let batch: RecordBatch = decoder.flush()?.unwrap();
        Ok(batch.column(0).clone())
    }

    fn dict_type(key: DataType, value: DataType) -> DataType {
        DataType::Dictionary(Box::new(key), Box::new(value))
    }

    /// Check that reading `values` as a dictionary gives the same keys and values, in the
    /// same order, as reading them plain and casting.
    fn assert_matches_cast(value_type: DataType, values: &[&str]) {
        let mut json = String::from("{}\n");
        for value in values.iter().chain(&["null"]).chain(values.iter().rev()) {
            writeln!(json, r#"{{"a": {value}}}"#).unwrap();
        }

        let plain = read(&json, value_type.clone()).unwrap();
        for key_type in [DataType::Int8, DataType::UInt64] {
            let data_type = dict_type(key_type, value_type.clone());
            let actual = read(&json, data_type.clone()).unwrap();
            let expected = cast(&plain, &data_type).unwrap();
            actual.to_data().validate_full().unwrap();
            assert_eq!(actual.data_type(), &data_type);

            // Dictionary equality is logical, so compare the physical parts
            let actual = actual.as_any_dictionary();
            let expected = expected.as_any_dictionary();
            assert_eq!(actual.keys().to_data(), expected.keys().to_data());
            assert_eq!(actual.values(), expected.values());
        }
    }

    #[rstest]
    fn test_integers_match_cast(
        #[values(
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64
        )]
        value_type: DataType,
    ) {
        assert_matches_cast(value_type, &["7", "0", "127", "7", "1"]);
    }

    #[rstest]
    fn test_floats_match_cast(
        #[values(DataType::Float16, DataType::Float32, DataType::Float64)] value_type: DataType,
    ) {
        assert_matches_cast(value_type, &["1.5", "0.0", "-0.0", "-2.5", "1.5"]);
    }

    #[rstest]
    fn test_decimals_match_cast(
        #[values(
            DataType::Decimal32(6, 2),
            DataType::Decimal64(6, 2),
            DataType::Decimal128(6, 2),
            DataType::Decimal256(6, 2)
        )]
        value_type: DataType,
    ) {
        assert_matches_cast(value_type, &["1.25", "-1.25", "0", "1.250", "2.5"]);
    }

    #[rstest]
    fn test_dates_match_cast(#[values(DataType::Date32, DataType::Date64)] value_type: DataType) {
        assert_matches_cast(
            value_type,
            &[r#""2024-01-02""#, r#""1969-12-31""#, r#""2024-01-02""#],
        );
    }

    #[rstest]
    fn test_times_match_cast(
        #[values(
            DataType::Time32(TimeUnit::Second),
            DataType::Time32(TimeUnit::Millisecond),
            DataType::Time64(TimeUnit::Microsecond),
            DataType::Time64(TimeUnit::Nanosecond)
        )]
        value_type: DataType,
    ) {
        assert_matches_cast(
            value_type,
            &[r#""12:00:00""#, r#""00:00:00""#, r#""12:00:00""#],
        );
    }

    #[rstest]
    fn test_timestamps_match_cast(
        #[values(
            TimeUnit::Second,
            TimeUnit::Millisecond,
            TimeUnit::Microsecond,
            TimeUnit::Nanosecond
        )]
        unit: TimeUnit,
        #[values(None, Some("+02:00"))] timezone: Option<&str>,
    ) {
        assert_matches_cast(
            DataType::Timestamp(unit, timezone.map(Into::into)),
            &[
                r#""2024-01-01T00:00:00Z""#,
                r#""1969-12-31T23:59:59Z""#,
                r#""2024-01-01T02:00:00+02:00""#,
            ],
        );
    }

    #[rstest]
    fn test_strings_match_cast(
        #[values(DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View)] value_type: DataType,
    ) {
        assert_matches_cast(
            value_type,
            &[
                r#""x""#,
                r#""""#,
                r#""longer than twelve bytes""#,
                r#""longer than twelve bytes!""#,
                r#""x""#,
                r#""é""#,
            ],
        );
    }

    #[rstest]
    fn test_binary_matches_cast(
        #[values(DataType::Binary, DataType::LargeBinary, DataType::BinaryView)]
        value_type: DataType,
    ) {
        assert_matches_cast(
            value_type,
            &[
                r#""ff00""#,
                r#""""#,
                r#""ff""#,
                r#""000102030405060708090a0b0c0d""#,
                r#""ff00""#,
            ],
        );
    }

    #[rstest]
    #[case::one_byte(1, &[r#""ff""#, r#""00""#, r#""ff""#])]
    #[case::odd_width(3, &[r#""ff0001""#, r#""ff0002""#, r#""ff0001""#])]
    #[case::zero_width(0, &[r#""""#, r#""""#])]
    fn test_fixed_size_binary_matches_cast(#[case] width: i32, #[case] values: &[&str]) {
        assert_matches_cast(DataType::FixedSizeBinary(width), values);
    }

    #[rstest]
    fn test_all_null(
        #[values(
            DataType::Int64,
            DataType::Utf8,
            DataType::Utf8View,
            DataType::FixedSizeBinary(2)
        )]
        value_type: DataType,
    ) {
        assert_matches_cast(value_type.clone(), &[]);

        let array = read(
            "{}\n{\"a\": null}\n",
            dict_type(DataType::Int32, value_type),
        )
        .unwrap();
        assert_eq!(array.null_count(), 2);
        assert!(array.as_any_dictionary().values().is_empty());
    }

    #[test]
    fn test_view_values_drop_duplicate_bytes() {
        let value = "longer than twelve bytes";
        let json = format!("{{\"a\": \"{value}\"}}\n").repeat(100);
        let array = read(&json, dict_type(DataType::Int32, DataType::Utf8View)).unwrap();

        let values = array.as_any_dictionary().values().as_string_view();
        let buffered: usize = values.data_buffers().iter().map(|b| b.len()).sum();
        assert_eq!(buffered, value.len());
    }

    #[rstest]
    #[case::int8(DataType::Int8, 128)]
    #[case::uint8(DataType::UInt8, 256)]
    #[case::int16(DataType::Int16, 1 << 15)]
    #[case::uint16(DataType::UInt16, 1 << 16)]
    fn test_key_limits(
        #[case] key_type: DataType,
        #[case] max_values: usize,
        #[values(DataType::Int64, DataType::Utf8)] value_type: DataType,
    ) {
        let json = |distinct: usize| {
            (0..distinct).fold(String::new(), |mut json, i| {
                match value_type {
                    DataType::Int64 => writeln!(json, r#"{{"a": {i}}}"#).unwrap(),
                    _ => writeln!(json, r#"{{"a": "{i}"}}"#).unwrap(),
                }
                json
            })
        };
        let data_type = dict_type(key_type, value_type.clone());
        let schema = Arc::new(Schema::new(vec![Field::new("a", data_type, true)]));
        let flush = |json: String| {
            let mut decoder = ReaderBuilder::new(schema.clone())
                .with_batch_size(max_values + 1)
                .build_decoder()
                .unwrap();
            assert_eq!(decoder.decode(json.as_bytes()).unwrap(), json.len());
            decoder.flush()
        };

        let batch = flush(json(max_values)).unwrap().unwrap();
        let dict = batch.column(0).as_any_dictionary();
        assert_eq!(dict.values().len(), max_values);
        assert_eq!(dict.normalized_keys(), (0..max_values).collect::<Vec<_>>());

        let err = flush(json(max_values + 1)).unwrap_err();
        assert!(
            matches!(err, ArrowError::DictionaryKeyOverflowError),
            "unexpected error: {err}"
        );
    }
}
