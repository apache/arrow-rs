// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Module for rewriting a batch of Variants into their canonical encoding.

use crate::variant_array::BinaryColumn;
use crate::{VariantArray, unshred_variant};
use arrow::array::{ArrayRef, BinaryViewBuilder};
use arrow::error::{ArrowError, Result};
use parquet_variant::Variant;
use std::sync::Arc;

/// Rewrites every row of `input` in the canonical encoding of [`Variant::canonicalize`], so that
/// logically equal values have identical `metadata` and `value` bytes and can be hashed or
/// compared byte-wise, for example as `GROUP BY` or join keys.
///
/// The result is always unshredded and keeps the nulls of `input`. Rows that are already
/// canonical are copied, others are rebuilt with metadata holding only the field names they
/// reference.
///
/// # Errors
///
/// Returns an error if a row cannot be unshredded or does not pass [full validation].
///
/// # Example
/// ```
/// # use arrow::array::{Int64Array, Int8Array};
/// # use parquet_variant::Variant;
/// # use parquet_variant_compute::{canonicalize_variant, cast_to_variant};
/// let wide = cast_to_variant(&Int64Array::from(vec![1])).unwrap();
/// let narrow = cast_to_variant(&Int8Array::from(vec![1])).unwrap();
/// assert_eq!(wide.value(0), Variant::Int64(1));
///
/// let canonical = canonicalize_variant(&wide).unwrap();
/// assert_eq!(canonical.value(0), Variant::Int8(1));
/// assert_eq!(canonical.value(0), canonicalize_variant(&narrow).unwrap().value(0));
/// ```
///
/// [full validation]: parquet_variant::Variant#Validation
pub fn canonicalize_variant(input: &VariantArray) -> Result<VariantArray> {
    let input = unshred_variant(input)?;
    let input_metadata = BinaryColumn::new(input.metadata_column());
    let input_value = BinaryColumn::new(input.value_column());
    let mut metadata = BinaryViewBuilder::with_capacity(input.len());
    let mut value = BinaryViewBuilder::with_capacity(input.len());
    for i in 0..input.len() {
        if input.is_null(i) {
            metadata.append_null();
            value.append_null();
            continue;
        }
        let (Some(m), Some(v)) = (input_metadata.value(i), input_value.value(i)) else {
            return Err(ArrowError::InvalidArgumentError(format!(
                "Unshredded VariantArray row {i} has no metadata or value"
            )));
        };
        let canonical = Variant::canonicalize_encoded(m, v)?;
        let (m, v) = canonical
            .as_ref()
            .map_or((m, v), |(m, v)| (m.as_slice(), v.as_slice()));
        metadata.append_value(m);
        value.append_value(v);
    }
    Ok(VariantArray::from_parts_unshredded(
        Arc::new(metadata.finish()) as ArrayRef,
        Arc::new(value.finish()) as ArrayRef,
        input.nulls().cloned(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{cast_to_variant, json_to_variant, shred_variant};
    use arrow::array::{BinaryViewArray, Decimal32Array, Int8Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field};

    fn canonical_rows(input: &VariantArray) -> Vec<Option<(Vec<u8>, Vec<u8>)>> {
        let output = canonicalize_variant(input).unwrap();
        assert!(output.typed_value_column().is_none());
        let metadata = output.metadata_column().as_any();
        let metadata = metadata.downcast_ref::<BinaryViewArray>().unwrap();
        let value = output.value_column().as_any();
        let value = value.downcast_ref::<BinaryViewArray>().unwrap();
        (0..output.len())
            .map(|i| {
                output
                    .is_valid(i)
                    .then(|| (metadata.value(i).to_vec(), value.value(i).to_vec()))
            })
            .collect()
    }

    fn json(rows: Vec<Option<&str>>) -> VariantArray {
        json_to_variant(&(Arc::new(StringArray::from(rows)) as ArrayRef)).unwrap()
    }

    #[test]
    fn equal_values_get_equal_bytes() {
        let ints = cast_to_variant(&Int8Array::from(vec![Some(1), None, Some(3)])).unwrap();
        let wide_ints = cast_to_variant(&Int64Array::from(vec![Some(1), None, Some(3)])).unwrap();
        let decimals = cast_to_variant(
            &Decimal32Array::from(vec![Some(100), None, Some(300)])
                .with_data_type(DataType::Decimal32(9, 2)),
        )
        .unwrap();
        let expected = canonical_rows(&ints);
        assert_eq!(expected[1], None);
        assert_eq!(canonical_rows(&wide_ints), expected);
        assert_eq!(canonical_rows(&decimals), expected);
    }

    #[test]
    fn objects_drop_unused_names_and_sort_fields() {
        let input = json(vec![
            Some(r#"{"b": 2, "a": 1}"#),
            Some(r#"{"a": 1, "b": 2}"#),
            Some(r#"{"a": 1, "b": 2, "c": null}"#),
            None,
        ]);
        let rows = canonical_rows(&input);
        assert_eq!(rows[0], rows[1]);
        assert_ne!(rows[0], rows[2]);
        assert_eq!(rows[3], None);
    }

    #[test]
    fn shredded_and_unshredded_inputs_agree() {
        let input = json(vec![
            Some(r#"{"b": "x", "a": 1}"#),
            Some(r#"{"a": 300}"#),
            Some(r#""text""#),
            None,
        ]);
        let shred_type = DataType::Struct(vec![Field::new("a", DataType::Int64, true)].into());
        let shredded = shred_variant(&input, &shred_type).unwrap();
        assert!(shredded.typed_value_column().is_some());
        assert_eq!(canonical_rows(&shredded), canonical_rows(&input));
    }

    #[test]
    fn sliced_input() {
        let input = json(vec![Some("1"), Some(r#"{"b": 2, "a": 1}"#), None]);
        assert_eq!(
            canonical_rows(&input.slice(1, 2)),
            canonical_rows(&input)[1..]
        );
    }
}
