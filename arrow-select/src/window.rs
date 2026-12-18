// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Defines windowing functions, like `shift`ing

use crate::concat::concat;
use crate::nullability::try_new_null_array;
use arrow_array::{Array, ArrayRef};
use arrow_schema::ArrowError;
use num_traits::abs;

/// Shifts array by defined number of items (to left or right)
/// A positive value for `offset` shifts the array to the right
/// a negative value shifts the array to the left.
/// # Examples
/// ```
/// # use arrow_array::Int32Array;
/// # use arrow_select::window::shift;
/// let a: Int32Array = vec![Some(1), None, Some(4)].into();
///
/// // shift array 1 element to the right
/// let res = shift(&a, 1).unwrap();
/// let expected: Int32Array = vec![None, Some(1), None].into();
/// assert_eq!(res.as_ref(), &expected);
///
/// // shift array 1 element to the left
/// let res = shift(&a, -1).unwrap();
/// let expected: Int32Array = vec![None, Some(4), None].into();
/// assert_eq!(res.as_ref(), &expected);
///
/// // shift array 0 element, although not recommended
/// let res = shift(&a, 0).unwrap();
/// let expected: Int32Array = vec![Some(1), None, Some(4)].into();
/// assert_eq!(res.as_ref(), &expected);
///
/// // shift array 3 element to the right
/// let res = shift(&a, 3).unwrap();
/// let expected: Int32Array = vec![None, None, None].into();
/// assert_eq!(res.as_ref(), &expected);
/// ```
pub fn shift(array: &dyn Array, offset: i64) -> Result<ArrayRef, ArrowError> {
    let value_len = array.len() as i64;
    if offset == 0 {
        Ok(array.to_arc())
    } else if offset == i64::MIN || abs(offset) >= value_len {
        try_new_null_array(array.data_type(), array.len())
    } else {
        // Concatenate both arrays, add nulls after if shift > 0 else before
        if offset > 0 {
            let length = array.len() - offset as usize;
            let slice = array.slice(0, length);

            // Generate array with remaining `null` items
            let null_arr = try_new_null_array(array.data_type(), offset as usize)?;
            concat(&[null_arr.as_ref(), slice.as_ref()])
        } else {
            let offset = -offset as usize;
            let length = array.len() - offset;
            let slice = array.slice(offset, length);

            // Generate array with remaining `null` items
            let null_arr = try_new_null_array(array.data_type(), offset)?;
            concat(&[slice.as_ref(), null_arr.as_ref()])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nullability::assert_nulls_fit_fields;
    use arrow_array::types::Int32Type;
    use arrow_array::{
        Float64Array, Int32Array, Int32DictionaryArray, RunArray, UnionArray, make_array,
    };
    use arrow_schema::{DataType, Field, UnionFields};
    use std::sync::Arc;

    #[test]
    fn test_shift_neg() {
        let a: Int32Array = vec![Some(1), None, Some(4)].into();
        let res = shift(&a, -1).unwrap();
        let expected: Int32Array = vec![None, Some(4), None].into();
        assert_eq!(res.as_ref(), &expected);
    }

    #[test]
    fn test_shift_pos() {
        let a: Int32Array = vec![Some(1), None, Some(4)].into();
        let res = shift(&a, 1).unwrap();
        let expected: Int32Array = vec![None, Some(1), None].into();
        assert_eq!(res.as_ref(), &expected);
    }

    #[test]
    fn test_shift_neg_float64() {
        let a: Float64Array = vec![Some(1.), None, Some(4.)].into();
        let res = shift(&a, -1).unwrap();
        let expected: Float64Array = vec![None, Some(4.), None].into();
        assert_eq!(res.as_ref(), &expected);
    }

    #[test]
    fn test_shift_pos_float64() {
        let a: Float64Array = vec![Some(1.), None, Some(4.)].into();
        let res = shift(&a, 1).unwrap();
        let expected: Float64Array = vec![None, Some(1.), None].into();
        assert_eq!(res.as_ref(), &expected);
    }

    #[test]
    fn test_shift_neg_int32_dict() {
        let a: Int32DictionaryArray = [Some("alpha"), None, Some("beta"), Some("alpha")]
            .iter()
            .copied()
            .collect();
        let res = shift(&a, -1).unwrap();
        let expected: Int32DictionaryArray = [None, Some("beta"), Some("alpha"), None]
            .iter()
            .copied()
            .collect();
        assert_eq!(res.as_ref(), &expected);
    }

    #[test]
    fn test_shift_pos_int32_dict() {
        let a: Int32DictionaryArray = [Some("alpha"), None, Some("beta"), Some("alpha")]
            .iter()
            .copied()
            .collect();
        let res = shift(&a, 1).unwrap();
        let expected: Int32DictionaryArray = [None, Some("alpha"), None, Some("beta")]
            .iter()
            .copied()
            .collect();
        assert_eq!(res.as_ref(), &expected);
    }

    #[test]
    fn test_shift_nil() {
        let a: Int32Array = vec![Some(1), None, Some(4)].into();
        let res = shift(&a, 0).unwrap();
        let expected: Int32Array = vec![Some(1), None, Some(4)].into();
        assert_eq!(res.as_ref(), &expected);
    }

    #[test]
    fn test_shift_boundary_pos() {
        let a: Int32Array = vec![Some(1), None, Some(4)].into();
        let res = shift(&a, 3).unwrap();
        let expected: Int32Array = vec![None, None, None].into();
        assert_eq!(res.as_ref(), &expected);
    }

    #[test]
    fn test_shift_boundary_neg() {
        let a: Int32Array = vec![Some(1), None, Some(4)].into();
        let res = shift(&a, -3).unwrap();
        let expected: Int32Array = vec![None, None, None].into();
        assert_eq!(res.as_ref(), &expected);
    }

    #[test]
    fn test_shift_boundary_neg_min() {
        let a: Int32Array = vec![Some(1), None, Some(4)].into();
        let res = shift(&a, i64::MIN).unwrap();
        let expected: Int32Array = vec![None, None, None].into();
        assert_eq!(res.as_ref(), &expected);
    }

    #[test]
    fn test_shift_large_pos() {
        let a: Int32Array = vec![Some(1), None, Some(4)].into();
        let res = shift(&a, 1000).unwrap();
        let expected: Int32Array = vec![None, None, None].into();
        assert_eq!(res.as_ref(), &expected);
    }

    #[test]
    fn test_shift_large_neg() {
        let a: Int32Array = vec![Some(1), None, Some(4)].into();
        let res = shift(&a, -1000).unwrap();
        let expected: Int32Array = vec![None, None, None].into();
        assert_eq!(res.as_ref(), &expected);
    }

    #[test]
    fn test_shift_nulls_fit_fields() {
        let ree_error = "Compute error: Cannot introduce nulls into a RunEndEncoded array with a non-nullable values field";
        let union_error = "Compute error: Cannot introduce nulls into a Union array with no field that can represent nulls";
        let ints = |v: Vec<i32>| Arc::new(Int32Array::from(v)) as ArrayRef;
        let union = |fields: Vec<Field>, offsets: Option<Vec<i32>>, children| -> ArrayRef {
            let fields = UnionFields::try_new(0..fields.len() as i8, fields).unwrap();
            let offsets = offsets.map(Into::into);
            Arc::new(UnionArray::try_new(fields, vec![0, 0].into(), offsets, children).unwrap())
        };
        let run = |values_nullable| -> ArrayRef {
            let run = RunArray::<Int32Type>::try_new(&Int32Array::from(vec![2]), &ints(vec![7]));
            let data_type = DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                Arc::new(Field::new("values", DataType::Int32, values_nullable)),
            );
            let data = run.unwrap().into_data().into_builder().data_type(data_type);
            make_array(data.build().unwrap())
        };
        let a = Field::new("a", DataType::Int32, false);
        let b = Field::new("b", DataType::Int32, true);

        let cases: Vec<(ArrayRef, Result<(), &str>)> = vec![
            (
                union(vec![a.clone()], None, vec![ints(vec![1, 2])]),
                Err(union_error),
            ),
            (run(false), Err(ree_error)),
            (
                union(
                    vec![a.clone(), b.clone()],
                    None,
                    vec![ints(vec![1, 2]), ints(vec![3, 4])],
                ),
                Ok(()),
            ),
            (
                union(
                    vec![a, b],
                    Some(vec![0, 1]),
                    vec![ints(vec![1, 2]), ints(vec![])],
                ),
                Ok(()),
            ),
            (run(true), Ok(())),
        ];
        // Each offset reaches one of the three places `shift` builds nulls
        for (array, expected) in cases {
            for offset in [1, -1, 2] {
                let data_type = array.data_type();
                match (shift(array.as_ref(), offset), expected) {
                    (Ok(shifted), Ok(())) => {
                        shifted.to_data().validate_full().unwrap();
                        assert_nulls_fit_fields(shifted.as_ref());
                        let nulls = offset.unsigned_abs().min(2) as usize;
                        assert_eq!(shifted.logical_null_count(), nulls, "{data_type}");
                        if offset == 1 {
                            assert_eq!(&shifted.slice(1, 1), &array.slice(0, 1));
                        }
                    }
                    (Err(err), Err(message)) => assert_eq!(err.to_string(), message),
                    (result, expected) => {
                        panic!("{data_type}: got {result:?}, expected {expected:?}")
                    }
                }
            }
        }
    }
}
