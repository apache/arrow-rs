// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Module for transforming a batch of JSON strings into a batch of Variants represented as
//! STRUCT<metadata: BINARY, value: BINARY>

use crate::{VariantArray, VariantArrayBuilder};
use arrow::array::{Array, ArrayRef, AsArray, StringArrayType};
use arrow::compute::CastOptions;
use arrow_schema::ArrowError;
use parquet_variant_json::JsonToVariant;

/// Appends every row of `array` to `builder`, applying the error policy in `cast_options`.
///
/// [`CastOptions::safe`] selects what happens to a row that fails to parse: `true` appends
/// SQL NULL for that row, `false` returns the error.
///
/// Appending NULL after a failure is sound because [`JsonToVariant::append_json`] parses the
/// whole string with `serde_json` before it appends anything, so a failed row leaves no
/// partial value behind in the builder.
fn append_json_rows<'a>(
    array: impl StringArrayType<'a>,
    builder: &mut VariantArrayBuilder,
    cast_options: &CastOptions,
) -> Result<(), ArrowError> {
    for row in array.iter() {
        let Some(json) = row else {
            builder.append_null();
            continue;
        };
        match builder.append_json(json) {
            Ok(()) => {}
            Err(_) if cast_options.safe => builder.append_null(),
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Parse a batch of JSON strings into a batch of Variants represented as
/// STRUCT<metadata: BINARY, value: BINARY> where nulls are preserved. The JSON strings in the input
/// must be valid.
///
/// A row that fails to parse returns an error. Use [`json_to_variant_with_options`] with
/// [`CastOptions::safe`] set to `true` to return SQL NULL for those rows instead.
pub fn json_to_variant(input: &ArrayRef) -> Result<VariantArray, ArrowError> {
    // `CastOptions::default()` is `safe: true`, which would silently turn the errors this
    // function has always returned into NULL rows, so the strict policy is spelled out here.
    json_to_variant_with_options(
        input.as_ref(),
        &CastOptions {
            safe: false,
            ..Default::default()
        },
    )
}

/// Like [`json_to_variant`], with configurable error handling.
///
/// When [`CastOptions::safe`] is true, a row whose JSON fails to parse becomes SQL NULL and the
/// rest of the batch is kept. Otherwise the first failing row returns the error. An input array
/// that is not a supported string type always errors, under either policy.
///
/// SQL NULL input rows stay SQL NULL, and a JSON `null` stays a Variant null, under either policy.
///
/// # Example
/// ```
/// # use arrow::array::{Array, StringArray};
/// # use arrow::compute::CastOptions;
/// # use parquet_variant_compute::json_to_variant_with_options;
/// let input = StringArray::from(vec![Some("1"), Some("{bad"), Some("2")]);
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
    input: &dyn Array,
    cast_options: &CastOptions,
) -> Result<VariantArray, ArrowError> {
    let mut builder = VariantArrayBuilder::new(input.len());

    // Try each string array type in sequence
    if let Some(array) = input.as_string_opt::<i32>() {
        append_json_rows(array, &mut builder, cast_options)?;
    } else if let Some(array) = input.as_string_opt::<i64>() {
        append_json_rows(array, &mut builder, cast_options)?;
    } else if let Some(array) = input.as_string_view_opt() {
        append_json_rows(array, &mut builder, cast_options)?;
    } else {
        return Err(ArrowError::CastError(
            "Expected reference to StringArray, LargeStringArray, or StringViewArray as input"
                .into(),
        ));
    }

    Ok(builder.build())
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

    /// The safe policy nulls an unparsable row, keeps the rows after it, and preserves the
    /// distinction between a SQL NULL input and a JSON `null`. Checked for every supported
    /// string type, and the strict policy still errors on the same input.
    #[test]
    fn test_safe_cast_nulls_invalid_rows() {
        let rows = vec![
            Some("1"),
            Some("{not json"),
            Some("{\"a\": 32}"),
            None,
            Some("null"),
        ];

        let expected_object = {
            let mut vb = VariantBuilder::new();
            let mut ob = vb.new_object();
            ob.insert("a", Variant::Int8(32));
            ob.finish();
            vb.finish()
        };
        let expected_object = Variant::new(&expected_object.0, &expected_object.1);

        let arrays: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(rows.clone())),
            Arc::new(LargeStringArray::from(rows.clone())),
            Arc::new(StringViewArray::from(rows)),
        ];

        for input in arrays {
            let dt = input.data_type().clone();
            let variant_array = json_to_variant_with_options(&input, &safe_options()).unwrap();
            assert_eq!(variant_array.len(), 5, "{dt:?}");

            // Row 0 parsed normally.
            assert!(!variant_array.is_null(0), "{dt:?} row 0");
            assert_eq!(variant_array.value(0), Variant::Int8(1), "{dt:?} row 0");

            // Row 1 failed to parse, so it is SQL NULL instead of aborting the batch.
            assert!(variant_array.is_null(1), "{dt:?} row 1");

            // Row 2 is after the failure and must still be intact.
            assert!(!variant_array.is_null(2), "{dt:?} row 2");
            assert_eq!(variant_array.value(2), expected_object, "{dt:?} row 2");

            // Row 3 was SQL NULL on input and stays SQL NULL.
            assert!(variant_array.is_null(3), "{dt:?} row 3");

            // Row 4 is a JSON null, which is a Variant null and NOT a SQL NULL.
            assert!(!variant_array.is_null(4), "{dt:?} row 4");
            assert_eq!(variant_array.value(4), Variant::Null, "{dt:?} row 4");

            // The same input is an error under the strict policy.
            assert!(
                json_to_variant_with_options(&input, &strict_options()).is_err(),
                "{dt:?} should error under the strict policy"
            );
        }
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
