// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Module for transforming a batch of JSON strings into a batch of Variants represented as
//! STRUCT<metadata: BINARY, value: BINARY>

use crate::{VariantArray, VariantArrayBuilder};
use arrow::array::{Array, ArrayRef, LargeStringArray, StringArray, StringViewArray};
use arrow::compute::CastOptions;
use arrow_schema::ArrowError;
use parquet_variant_json::JsonToVariant;

/// Macro to convert string array to variant array
///
/// `$cast_options.safe` selects the error policy for a row that fails to parse:
/// `true` appends SQL NULL for that row, `false` returns the error.
///
/// Appending NULL after a failure is sound because [`JsonToVariant::append_json`]
/// parses the whole string with `serde_json` before it appends anything, so a
/// failed row leaves no partial value behind in the builder.
macro_rules! string_array_to_variant {
    ($input:expr, $array:expr, $builder:expr, $cast_options:expr) => {{
        for i in 0..$input.len() {
            if $input.is_null(i) {
                $builder.append_null();
            } else {
                match $builder.append_json($array.value(i)) {
                    Ok(()) => {}
                    Err(_) if $cast_options.safe => $builder.append_null(),
                    Err(e) => return Err(e),
                }
            }
        }
    }};
}

/// Parse a batch of JSON strings into a batch of Variants represented as
/// STRUCT<metadata: BINARY, value: BINARY> where nulls are preserved. The JSON strings in the input
/// must be valid.
///
/// A row that fails to parse returns an error. Use [`json_to_variant_with_options`] with
/// `safe: true` to return SQL NULL for those rows instead.
///
/// Supports the following string array types:
/// - [`StringArray`]
/// - [`LargeStringArray`]
/// - [`StringViewArray`]
pub fn json_to_variant(input: &ArrayRef) -> Result<VariantArray, ArrowError> {
    // `CastOptions::default()` is `safe: true`, which would silently turn the errors this
    // function has always returned into NULL rows, so the strict policy is spelled out here.
    json_to_variant_with_options(
        input,
        &CastOptions {
            safe: false,
            ..Default::default()
        },
    )
}

/// Parse a batch of JSON strings into a batch of Variants represented as
/// STRUCT<metadata: BINARY, value: BINARY> where nulls are preserved, using `cast_options` to
/// choose what happens to a row whose JSON fails to parse.
///
/// - `cast_options.safe == true`: the row becomes SQL NULL and the rest of the batch is kept.
/// - `cast_options.safe == false`: the first failing row returns an error.
///
/// SQL NULL input rows stay SQL NULL, and a JSON `null` stays a Variant null, under either
/// policy. An input array that is not one of the supported string types is always an error.
///
/// Supports the following string array types:
/// - [`StringArray`]
/// - [`LargeStringArray`]
/// - [`StringViewArray`]
///
/// # Arguments
/// * `input` - The array of JSON strings to convert to a [`VariantArray`]
/// * `cast_options` - Options controlling conversion behavior
///
/// # Example
/// ```
/// # use std::sync::Arc;
/// # use arrow::array::{Array, ArrayRef, StringArray};
/// # use arrow::compute::CastOptions;
/// # use parquet_variant_compute::json_to_variant_with_options;
/// let input: ArrayRef = Arc::new(StringArray::from(vec![Some("1"), Some("{bad"), Some("2")]));
/// let options = CastOptions {
///     safe: true,
///     ..Default::default()
/// };
/// let variants = json_to_variant_with_options(&input, &options).unwrap();
/// assert!(!variants.is_null(0));
/// assert!(variants.is_null(1)); // the unparsable row became SQL NULL
/// assert!(!variants.is_null(2));
/// ```
pub fn json_to_variant_with_options(
    input: &ArrayRef,
    cast_options: &CastOptions,
) -> Result<VariantArray, ArrowError> {
    let mut variant_array_builder = VariantArrayBuilder::new(input.len());

    // Try each string array type in sequence
    if let Some(string_array) = input.as_any().downcast_ref::<StringArray>() {
        string_array_to_variant!(input, string_array, variant_array_builder, cast_options);
    } else if let Some(large_string_array) = input.as_any().downcast_ref::<LargeStringArray>() {
        string_array_to_variant!(
            input,
            large_string_array,
            variant_array_builder,
            cast_options
        );
    } else if let Some(string_view_array) = input.as_any().downcast_ref::<StringViewArray>() {
        string_array_to_variant!(
            input,
            string_view_array,
            variant_array_builder,
            cast_options
        );
    } else {
        return Err(ArrowError::CastError(
            "Expected reference to StringArray, LargeStringArray, or StringViewArray as input"
                .into(),
        ));
    }

    Ok(variant_array_builder.build())
}

#[cfg(test)]
mod test {
    use crate::{json_to_variant, json_to_variant_with_options};
    use arrow::array::{
        Array, ArrayRef, Int32Array, LargeStringArray, StringArray, StringViewArray,
    };
    use arrow::compute::CastOptions;
    use arrow_schema::ArrowError;
    use parquet_variant::{Variant, VariantBuilder};
    use std::sync::Arc;

    #[test]
    fn test_json_to_variant() -> Result<(), ArrowError> {
        let input = StringArray::from(vec![
            Some("1"),
            None,
            Some("{\"a\": 32}"),
            Some("null"),
            None,
        ]);
        let array_ref: ArrayRef = Arc::new(input);
        let variant_array = json_to_variant(&array_ref).unwrap();

        let metadata_array = variant_array.metadata_column();
        let value_array = variant_array.value_column();

        // Compare row 0
        assert!(!variant_array.is_null(0));
        assert_eq!(variant_array.value(0), Variant::Int8(1));

        // Compare row 1
        assert!(variant_array.is_null(1));

        // Compare row 2
        assert!(!variant_array.is_null(2));
        {
            let mut vb = VariantBuilder::new();
            let mut ob = vb.new_object();
            ob.insert("a", Variant::Int8(32));
            ob.finish();
            let (object_metadata, object_value) = vb.finish();
            let expected = Variant::new(&object_metadata, &object_value);
            assert_eq!(variant_array.value(2), expected);
        }

        // Compare row 3 (Note this is a variant NULL, not a null row)
        assert!(!variant_array.is_null(3));
        assert_eq!(variant_array.value(3), Variant::Null);

        // Compare row 4
        assert!(variant_array.is_null(4));

        // Ensure that the subfields are not nullable
        assert!(!metadata_array.is_null(1));
        assert!(!value_array.is_null(1));
        assert!(!metadata_array.is_null(4));
        assert!(!value_array.is_null(4));
        Ok(())
    }

    #[test]
    fn test_json_to_variant_large_string() -> Result<(), ArrowError> {
        let input = LargeStringArray::from(vec![
            Some("1"),
            None,
            Some("{\"a\": 32}"),
            Some("null"),
            None,
        ]);
        let array_ref: ArrayRef = Arc::new(input);
        let variant_array = json_to_variant(&array_ref).unwrap();

        let metadata_array = variant_array.metadata_column();
        let value_array = variant_array.value_column();

        // Compare row 0
        assert!(!variant_array.is_null(0));
        assert_eq!(variant_array.value(0), Variant::Int8(1));

        // Compare row 1
        assert!(variant_array.is_null(1));

        // Compare row 2
        assert!(!variant_array.is_null(2));
        {
            let mut vb = VariantBuilder::new();
            let mut ob = vb.new_object();
            ob.insert("a", Variant::Int8(32));
            ob.finish();
            let (object_metadata, object_value) = vb.finish();
            let expected = Variant::new(&object_metadata, &object_value);
            assert_eq!(variant_array.value(2), expected);
        }

        // Compare row 3 (Note this is a variant NULL, not a null row)
        assert!(!variant_array.is_null(3));
        assert_eq!(variant_array.value(3), Variant::Null);

        // Compare row 4
        assert!(variant_array.is_null(4));

        // Ensure that the subfields are not nullable
        assert!(!metadata_array.is_null(1));
        assert!(!value_array.is_null(1));
        assert!(!metadata_array.is_null(4));
        assert!(!value_array.is_null(4));
        Ok(())
    }

    #[test]
    fn test_json_to_variant_string_view() -> Result<(), ArrowError> {
        let input = StringViewArray::from(vec![
            Some("1"),
            None,
            Some("{\"a\": 32}"),
            Some("null"),
            None,
        ]);
        let array_ref: ArrayRef = Arc::new(input);
        let variant_array = json_to_variant(&array_ref).unwrap();

        let metadata_array = variant_array.metadata_column();
        let value_array = variant_array.value_column();

        // Compare row 0
        assert!(!variant_array.is_null(0));
        assert_eq!(variant_array.value(0), Variant::Int8(1));

        // Compare row 1
        assert!(variant_array.is_null(1));

        // Compare row 2
        assert!(!variant_array.is_null(2));
        {
            let mut vb = VariantBuilder::new();
            let mut ob = vb.new_object();
            ob.insert("a", Variant::Int8(32));
            ob.finish();
            let (object_metadata, object_value) = vb.finish();
            let expected = Variant::new(&object_metadata, &object_value);
            assert_eq!(variant_array.value(2), expected);
        }

        // Compare row 3 (Note this is a variant NULL, not a null row)
        assert!(!variant_array.is_null(3));
        assert_eq!(variant_array.value(3), Variant::Null);

        // Compare row 4
        assert!(variant_array.is_null(4));

        // Ensure that the subfields are not nullable
        assert!(!metadata_array.is_null(1));
        assert!(!value_array.is_null(1));
        assert!(!metadata_array.is_null(4));
        assert!(!value_array.is_null(4));
        Ok(())
    }

    /// `safe: true` turns an unparsable row into SQL NULL and keeps the rest of the batch.
    #[test]
    fn test_safe_cast_nulls_invalid_rows() {
        let input: ArrayRef = Arc::new(StringArray::from(vec![
            Some("1"),
            Some("{not json"),
            Some("{\"a\": 32}"),
            None,
            Some("null"),
        ]));
        let variant_array = json_to_variant_with_options(&input, &safe_options()).unwrap();

        assert_eq!(variant_array.len(), 5);

        // Row 0 parsed normally.
        assert!(!variant_array.is_null(0));
        assert_eq!(variant_array.value(0), Variant::Int8(1));

        // Row 1 failed to parse, so it is SQL NULL instead of aborting the batch.
        assert!(variant_array.is_null(1));

        // Row 2 is after the failure and must still be intact.
        assert!(!variant_array.is_null(2));
        {
            let mut vb = VariantBuilder::new();
            let mut ob = vb.new_object();
            ob.insert("a", Variant::Int8(32));
            ob.finish();
            let (object_metadata, object_value) = vb.finish();
            let expected = Variant::new(&object_metadata, &object_value);
            assert_eq!(variant_array.value(2), expected);
        }

        // Row 3 was SQL NULL on input and stays SQL NULL.
        assert!(variant_array.is_null(3));

        // Row 4 is a JSON null, which is a Variant null and NOT a SQL NULL.
        assert!(!variant_array.is_null(4));
        assert_eq!(variant_array.value(4), Variant::Null);
    }

    /// `safe: false` reports the first unparsable row instead of nulling it.
    #[test]
    fn test_strict_cast_errors_on_invalid_row() {
        let input: ArrayRef = Arc::new(StringArray::from(vec![Some("1"), Some("{not json")]));
        let err = json_to_variant_with_options(&input, &strict_options()).unwrap_err();
        assert!(
            matches!(err, ArrowError::InvalidArgumentError(_)),
            "expected InvalidArgumentError, got {err:?}"
        );
    }

    /// `json_to_variant` must keep erroring on bad JSON. `CastOptions::default()` is
    /// `safe: true`, so delegating with the default would silently change this.
    #[test]
    fn test_json_to_variant_default_policy_is_strict() {
        let input: ArrayRef = Arc::new(StringArray::from(vec![Some("1"), Some("{not json")]));
        assert!(
            json_to_variant(&input).is_err(),
            "json_to_variant must return an error for invalid JSON"
        );
    }

    /// The safe policy applies to every supported string type, not just `StringArray`.
    #[test]
    fn test_safe_cast_covers_all_string_types() {
        let rows = vec![Some("1"), Some("{not json"), Some("2")];

        let arrays: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(rows.clone())),
            Arc::new(LargeStringArray::from(rows.clone())),
            Arc::new(StringViewArray::from(rows)),
        ];

        for input in arrays {
            let data_type = input.data_type().clone();
            let variant_array = json_to_variant_with_options(&input, &safe_options()).unwrap();
            assert!(!variant_array.is_null(0), "{data_type:?} row 0");
            assert!(variant_array.is_null(1), "{data_type:?} row 1");
            assert!(!variant_array.is_null(2), "{data_type:?} row 2");

            assert!(
                json_to_variant_with_options(&input, &strict_options()).is_err(),
                "{data_type:?} should error under the strict policy"
            );
        }
    }

    /// An unsupported input type is an error under either policy.
    #[test]
    fn test_unsupported_input_type_errors_under_both_policies() {
        let input: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));

        for options in [safe_options(), strict_options()] {
            let err = json_to_variant_with_options(&input, &options).unwrap_err();
            assert!(
                matches!(err, ArrowError::CastError(_)),
                "expected CastError, got {err:?}"
            );
        }
    }

    fn safe_options() -> CastOptions<'static> {
        CastOptions {
            safe: true,
            ..Default::default()
        }
    }

    fn strict_options() -> CastOptions<'static> {
        CastOptions {
            safe: false,
            ..Default::default()
        }
    }
}
