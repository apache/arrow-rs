// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow_array::{
    ArrayRef, FixedSizeListArray, StructArray, UnionArray, make_array, new_empty_array,
    new_null_array,
};
use arrow_buffer::{ArrowNativeType, Buffer, MutableBuffer, NullBuffer, ScalarBuffer};
use arrow_data::ArrayData;
use arrow_schema::{ArrowError, DataType, FieldRef, UnionFields, UnionMode};
use std::sync::Arc;

const REE_NON_NULLABLE_ERROR: &str =
    "Cannot introduce nulls into a RunEndEncoded array with a non-nullable values field";
const UNION_NO_NULLABLE_FIELD_ERROR: &str =
    "Cannot introduce nulls into a Union array with no field that can represent nulls";

/// Whether `field` can physically store a newly introduced null.
///
/// Union and RunEndEncoded have no top-level validity bitmap, so a null must
/// be represented by a descendant that is marked nullable. A field marked
/// nullable is not sufficient if its nested type cannot store a null.
pub(crate) fn field_can_represent_null(field: &FieldRef) -> bool {
    field.is_nullable() && data_type_can_represent_null(field.data_type())
}

/// Whether an array of `data_type` can physically store a newly introduced
/// null, whatever the nullability of the field that holds it.
pub(crate) fn data_type_can_represent_null(data_type: &DataType) -> bool {
    match data_type {
        DataType::RunEndEncoded(_, values) => field_can_represent_null(values),
        DataType::Union(fields, _) => union_null_type_id(fields).is_some(),
        _ => true,
    }
}

/// Type id of a union child that can represent a newly introduced null.
pub(crate) fn union_null_type_id(fields: &UnionFields) -> Option<i8> {
    fields
        .iter()
        .find_map(|(type_id, field)| field_can_represent_null(field).then_some(type_id))
}

pub(crate) fn ensure_can_represent_null(data_type: &DataType) -> Result<(), ArrowError> {
    match data_type {
        DataType::RunEndEncoded(_, values) => {
            if !values.is_nullable() {
                return Err(ArrowError::ComputeError(REE_NON_NULLABLE_ERROR.into()));
            }
            ensure_can_represent_null(values.data_type())
        }
        DataType::Union(fields, _) => {
            if union_null_type_id(fields).is_some() {
                Ok(())
            } else {
                Err(ArrowError::ComputeError(
                    UNION_NO_NULLABLE_FIELD_ERROR.into(),
                ))
            }
        }
        _ => Ok(()),
    }
}

pub(crate) fn try_new_null_array(data_type: &DataType, len: usize) -> Result<ArrayRef, ArrowError> {
    if len == 0 {
        return Ok(new_empty_array(data_type));
    }

    match data_type {
        DataType::RunEndEncoded(run_ends_field, values_field) => {
            if !values_field.is_nullable() {
                return Err(ArrowError::ComputeError(REE_NON_NULLABLE_ERROR.into()));
            }
            let values = try_new_null_array(values_field.data_type(), 1)?;
            build_single_run_array(data_type, run_ends_field.data_type(), len, values)
        }
        DataType::Union(fields, mode) => {
            let null_type_id = union_null_type_id(fields)
                .ok_or_else(|| ArrowError::ComputeError(UNION_NO_NULLABLE_FIELD_ERROR.into()))?;
            let type_ids = ScalarBuffer::from(vec![null_type_id; len]);

            match mode {
                UnionMode::Dense => {
                    let end_offset =
                        i32::try_from(len).map_err(|_| ArrowError::OffsetOverflowError(len))?;
                    let offsets = ScalarBuffer::from_iter(0..end_offset);
                    let children = fields
                        .iter()
                        .map(|(type_id, field)| {
                            if type_id == null_type_id {
                                try_new_null_array(field.data_type(), len)
                            } else {
                                Ok(new_empty_array(field.data_type()))
                            }
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok(Arc::new(UnionArray::try_new(
                        fields.clone(),
                        type_ids,
                        Some(offsets),
                        children,
                    )?))
                }
                UnionMode::Sparse => {
                    let children = fields
                        .iter()
                        .map(|(_, field)| {
                            if field_can_represent_null(field) {
                                try_new_null_array(field.data_type(), len)
                            } else {
                                try_new_non_null_array(field.data_type(), len)
                            }
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok(Arc::new(UnionArray::try_new(
                        fields.clone(),
                        type_ids,
                        None,
                        children,
                    )?))
                }
            }
        }
        DataType::Struct(fields) => {
            let children = fields
                .iter()
                .map(|field| try_new_masked_null_child(field.data_type(), len))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                children,
                Some(NullBuffer::new_null(len)),
                len,
            )?))
        }
        DataType::FixedSizeList(field, size) => {
            let child_len = fixed_size_list_child_len(*size, len)?;
            let child = try_new_masked_null_child(field.data_type(), child_len)?;
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                field.clone(),
                *size,
                child,
                Some(NullBuffer::new_null(len)),
                len,
            )?))
        }
        _ => Ok(new_null_array(data_type, len)),
    }
}

fn try_new_masked_null_child(data_type: &DataType, len: usize) -> Result<ArrayRef, ArrowError> {
    if data_type_can_represent_null(data_type) {
        try_new_null_array(data_type, len)
    } else {
        try_new_non_null_array(data_type, len)
    }
}

fn fixed_size_list_child_len(size: i32, len: usize) -> Result<usize, ArrowError> {
    let size_usize = usize::try_from(size).map_err(|_| {
        ArrowError::InvalidArgumentError(format!(
            "FixedSizeList size must be non-negative, got {size}"
        ))
    })?;
    size_usize
        .checked_mul(len)
        .ok_or_else(|| ArrowError::MemoryError("fixed-size list length overflow".into()))
}

fn build_single_run_array(
    data_type: &DataType,
    run_end_type: &DataType,
    len: usize,
    values: ArrayRef,
) -> Result<ArrayRef, ArrowError> {
    let run_ends_buffer = match run_end_type {
        DataType::Int16 => {
            let end = i16::from_usize(len).ok_or(ArrowError::RunEndIndexOverflowError)?;
            Buffer::from_slice_ref([end])
        }
        DataType::Int32 => {
            let end = i32::from_usize(len).ok_or(ArrowError::RunEndIndexOverflowError)?;
            Buffer::from_slice_ref([end])
        }
        DataType::Int64 => {
            let end = i64::from_usize(len).ok_or(ArrowError::RunEndIndexOverflowError)?;
            Buffer::from_slice_ref([end])
        }
        dt => {
            return Err(ArrowError::InvalidArgumentError(format!(
                "Invalid run ends data type {dt}"
            )));
        }
    };

    let run_ends = ArrayData::builder(run_end_type.clone())
        .len(1)
        .add_buffer(run_ends_buffer)
        .build()?;
    let data = ArrayData::builder(data_type.clone())
        .len(len)
        .child_data(vec![run_ends, values.to_data()])
        .build()?;
    Ok(make_array(data))
}

fn try_new_non_null_array(data_type: &DataType, len: usize) -> Result<ArrayRef, ArrowError> {
    if len == 0 {
        return Ok(new_empty_array(data_type));
    }

    match data_type {
        DataType::Dictionary(key_type, value_type) => {
            let width = key_type.primitive_width().ok_or_else(|| {
                ArrowError::InvalidArgumentError(format!(
                    "Dictionary key type must be an integer, got {key_type}"
                ))
            })?;
            let keys_bytes = width
                .checked_mul(len)
                .ok_or_else(|| ArrowError::MemoryError("dictionary keys size overflow".into()))?;
            let keys_buffer = Buffer::from(
                MutableBuffer::try_from_len_zeroed(keys_bytes)
                    .map_err(|e| ArrowError::MemoryError(e.to_string()))?,
            );
            let values = try_new_non_null_array(value_type, 1)?;
            let data = ArrayData::try_new(
                data_type.clone(),
                len,
                None,
                0,
                vec![keys_buffer],
                vec![values.to_data()],
            )?;
            Ok(make_array(data))
        }
        DataType::Struct(fields) => {
            let children = fields
                .iter()
                .map(|field| try_new_non_null_child(field, len))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                children,
                None,
                len,
            )?))
        }
        DataType::FixedSizeList(field, size) => {
            let child_len = fixed_size_list_child_len(*size, len)?;
            let child = try_new_non_null_child(field, child_len)?;
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                field.clone(),
                *size,
                child,
                None,
                len,
            )?))
        }
        DataType::RunEndEncoded(run_ends_field, values_field) => {
            let values = try_new_non_null_array(values_field.data_type(), 1)?;
            build_single_run_array(data_type, run_ends_field.data_type(), len, values)
        }
        DataType::Union(fields, mode) => match mode {
            UnionMode::Dense => {
                let mut selected = None;
                let mut last_err = None;
                for (type_id, field) in fields.iter() {
                    match try_new_non_null_array(field.data_type(), 1) {
                        Ok(child) => {
                            let is_non_null = child.logical_null_count() == 0;
                            if selected.is_none() || is_non_null {
                                selected = Some((type_id, child));
                            }
                            if is_non_null {
                                break;
                            }
                        }
                        Err(err) => last_err = Some(err),
                    }
                }
                let (selected_type_id, selected_child) = selected.ok_or_else(|| {
                    last_err.unwrap_or_else(|| {
                        ArrowError::ComputeError(
                            "Cannot construct non-empty array for an empty Union".into(),
                        )
                    })
                })?;
                let type_ids = ScalarBuffer::from(vec![selected_type_id; len]);
                let offsets = ScalarBuffer::from(vec![0_i32; len]);
                let mut selected_child = Some(selected_child);
                let children = fields
                    .iter()
                    .map(|(type_id, field)| {
                        if type_id == selected_type_id {
                            selected_child.take().unwrap()
                        } else {
                            new_empty_array(field.data_type())
                        }
                    })
                    .collect();
                Ok(Arc::new(UnionArray::try_new(
                    fields.clone(),
                    type_ids,
                    Some(offsets),
                    children,
                )?))
            }
            UnionMode::Sparse => {
                let Some((first_type_id, _)) = fields.iter().next() else {
                    return Err(ArrowError::ComputeError(
                        "Cannot construct non-empty array for an empty Union".into(),
                    ));
                };
                let children = fields
                    .iter()
                    .map(|(_, field)| try_new_non_null_child(field, len))
                    .collect::<Result<Vec<_>, _>>()?;
                let selected_type_id = fields
                    .iter()
                    .zip(&children)
                    .find_map(|((type_id, _), child)| {
                        (child.logical_null_count() == 0).then_some(type_id)
                    })
                    .unwrap_or(first_type_id);
                let type_ids = ScalarBuffer::from(vec![selected_type_id; len]);
                Ok(Arc::new(UnionArray::try_new(
                    fields.clone(),
                    type_ids,
                    None,
                    children,
                )?))
            }
        },
        _ => {
            let data = ArrayData::new_null(data_type, len)
                .into_builder()
                .nulls(None)
                .build()?;
            Ok(make_array(data))
        }
    }
}

fn try_new_non_null_child(field: &FieldRef, len: usize) -> Result<ArrayRef, ArrowError> {
    try_new_non_null_array(field.data_type(), len).or_else(|err| {
        if field_can_represent_null(field) {
            try_new_null_array(field.data_type(), len)
        } else {
            Err(err)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int16Type, Int32Type, Int64Type};
    use arrow_schema::{Field, Fields};

    fn ree_type(values_field: Field) -> DataType {
        DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(values_field),
        )
    }

    #[test]
    fn test_try_new_null_array_zero_length_allows_non_nullable_types() {
        let non_nullable_ree = ree_type(Field::new("values", DataType::Int32, false));
        let empty_union = DataType::Union(UnionFields::empty(), UnionMode::Sparse);
        let non_nullable_union = DataType::Union(
            UnionFields::try_new([0], [Field::new("a", DataType::Int32, false)]).unwrap(),
            UnionMode::Dense,
        );

        // Length 0 introduces no nulls, so any valid schema succeeds.
        for data_type in [non_nullable_ree, empty_union, non_nullable_union] {
            let array = try_new_null_array(&data_type, 0).unwrap();
            assert_eq!(array.len(), 0);
            assert_eq!(array.data_type(), &data_type);
            array.to_data().validate_full().unwrap();
        }
    }

    #[test]
    fn test_try_new_null_array_errors_on_non_nullable_ree_and_union() {
        let non_nullable_ree = ree_type(Field::new("values", DataType::Int32, false));
        let nested_non_nullable_ree =
            ree_type(Field::new("values", non_nullable_ree.clone(), true));
        let non_nullable_union = DataType::Union(
            UnionFields::try_new([0], [Field::new("a", DataType::Int32, false)]).unwrap(),
            UnionMode::Sparse,
        );
        let ree_of_non_nullable_union =
            ree_type(Field::new("values", non_nullable_union.clone(), true));
        let union_of_non_nullable_ree = DataType::Union(
            UnionFields::try_new([0], [Field::new("r", non_nullable_ree.clone(), true)]).unwrap(),
            UnionMode::Dense,
        );
        let empty_union = DataType::Union(UnionFields::empty(), UnionMode::Dense);

        // Introducing nulls fails whenever no nullable descendant can hold them.
        for data_type in [non_nullable_ree, nested_non_nullable_ree] {
            let err = try_new_null_array(&data_type, 2).unwrap_err();
            assert_eq!(
                err.to_string(),
                "Compute error: Cannot introduce nulls into a RunEndEncoded array with a non-nullable values field"
            );
        }

        for data_type in [
            non_nullable_union,
            ree_of_non_nullable_union,
            union_of_non_nullable_ree,
            empty_union,
        ] {
            let err = try_new_null_array(&data_type, 2).unwrap_err();
            assert_eq!(
                err.to_string(),
                "Compute error: Cannot introduce nulls into a Union array with no field that can represent nulls"
            );
        }
    }

    #[test]
    fn test_try_new_null_array_sparse_union_non_nullable_complex_siblings() {
        let dict_type = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
        let struct_type =
            DataType::Struct(Fields::from(vec![Field::new("x", DataType::Int32, false)]));
        let fsl_type =
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int32, false)), 2);
        let non_nullable_ree = ree_type(Field::new("values", DataType::Int32, false));
        let nested_dense_union = DataType::Union(
            UnionFields::try_new([5], [Field::new("u", DataType::Int32, false)]).unwrap(),
            UnionMode::Dense,
        );
        let nested_sparse_union = DataType::Union(
            UnionFields::try_new([2], [Field::new("s", DataType::Int32, false)]).unwrap(),
            UnionMode::Sparse,
        );
        let empty_union = DataType::Union(UnionFields::empty(), UnionMode::Sparse);
        let dict_of_empty_union =
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(empty_union));
        let fields = UnionFields::try_new(
            [0, 1, 2, 3, 4, 5, 6, 7, 8],
            [
                Field::new("dict", dict_type, false),
                Field::new("st", struct_type, false),
                Field::new("fsl", fsl_type, false),
                Field::new("ree", non_nullable_ree, true),
                Field::new("du", nested_dense_union, true),
                Field::new("su", nested_sparse_union, true),
                Field::new("null", DataType::Null, false),
                Field::new("ok", DataType::Int32, true),
                Field::new("ok_dict", dict_of_empty_union, true),
            ],
        )
        .unwrap();
        let data_type = DataType::Union(fields, UnionMode::Sparse);

        let array = try_new_null_array(&data_type, 3).unwrap();
        array.to_data().validate_full().unwrap();

        // Null rows select "ok" (type id 7), additional nullable siblings receive nulls,
        // and unselected non-nullable siblings stay length 3 with valid non-null placeholders.
        let union = array.as_union();
        assert_eq!(union.type_ids(), &[7, 7, 7]);
        assert_eq!(union.logical_null_count(), 3);
        for id in 0..6 {
            assert_eq!(union.child(id).len(), 3, "child {id}");
            assert_eq!(union.child(id).logical_null_count(), 0, "child {id}");
        }
        assert_eq!(union.child(6).data_type(), &DataType::Null);
        assert_eq!(union.child(6).len(), 3);
        assert!(union.child(6).to_data().nulls().is_none());
        assert_eq!(union.child(7).null_count(), 3);
        assert_eq!(union.child(8).len(), 3);
        assert_eq!(union.child(8).null_count(), 3);
    }

    #[test]
    fn test_try_new_null_array_sparse_union_nested_dense_union_skips_empty_union_child() {
        let empty_union = DataType::Union(UnionFields::empty(), UnionMode::Dense);
        let nested_dense_union = DataType::Union(
            UnionFields::try_new(
                [0, 1],
                [
                    Field::new("empty", empty_union, false),
                    Field::new("val", DataType::Int32, false),
                ],
            )
            .unwrap(),
            UnionMode::Dense,
        );
        let fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("du", nested_dense_union, true),
                Field::new("ok", DataType::Int32, true),
            ],
        )
        .unwrap();
        let data_type = DataType::Union(fields, UnionMode::Sparse);

        // A nested dense union placeholder must pick a child that can hold a non-empty slot
        // ("val", type id 1) rather than failing on an empty-union sibling.
        let array = try_new_null_array(&data_type, 2).unwrap();
        array.to_data().validate_full().unwrap();

        let union = array.as_union();
        assert_eq!(union.type_ids(), &[1, 1]);
        assert_eq!(union.logical_null_count(), 2);
        let nested = union.child(0).as_union();
        assert_eq!(nested.type_ids(), &[1, 1]);
        assert!(nested.child(0).is_empty());
        assert_eq!(nested.child(1).len(), 1);
        assert_eq!(nested.logical_null_count(), 0);
    }

    #[test]
    fn test_try_new_null_array_sparse_union_nested_empty_union_errors() {
        let empty_union = DataType::Union(UnionFields::empty(), UnionMode::Dense);
        let nested_dense_only_empty = DataType::Union(
            UnionFields::try_new([0], [Field::new("empty", empty_union, false)]).unwrap(),
            UnionMode::Dense,
        );
        let fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("du", nested_dense_only_empty, true),
                Field::new("ok", DataType::Int32, true),
            ],
        )
        .unwrap();
        let data_type = DataType::Union(fields, UnionMode::Sparse);

        // An empty union cannot hold any non-empty slot, so return an error.
        let err = try_new_null_array(&data_type, 2).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Compute error: Cannot construct non-empty array for an empty Union"
        );
    }

    #[test]
    fn test_try_new_null_array_nested_ree_with_union_values() {
        let union_type = DataType::Union(
            UnionFields::try_new(
                [0, 1],
                [
                    Field::new("a", DataType::Int32, false),
                    Field::new("b", DataType::Int32, true),
                ],
            )
            .unwrap(),
            UnionMode::Dense,
        );
        let data_type = ree_type(Field::new("values", union_type, true));

        // The single null run value selects the union's nullable field "b".
        let array = try_new_null_array(&data_type, 4).unwrap();
        array.to_data().validate_full().unwrap();

        let run = array.as_run::<Int32Type>();
        assert_eq!(run.logical_null_count(), 4);
        let values = run.values().as_union();
        assert_eq!(values.type_ids(), &[1]);
        assert!(values.child(0).is_empty());
        assert_eq!(values.child(1).null_count(), 1);
    }

    #[test]
    fn test_try_new_null_array_ree_all_run_end_types() {
        // Int16 and Int64 run-end types each encode one run of `len`.
        let i16_type = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int16, false)),
            Arc::new(Field::new("values", DataType::Int32, true)),
        );
        let i16_arr = try_new_null_array(&i16_type, 3).unwrap();
        i16_arr.to_data().validate_full().unwrap();
        let i16_run = i16_arr.as_run::<Int16Type>();
        assert_eq!(i16_run.run_ends().values(), &[3_i16]);
        assert_eq!(i16_run.logical_null_count(), 3);

        let i64_type = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int64, false)),
            Arc::new(Field::new("values", DataType::Int32, true)),
        );
        let i64_arr = try_new_null_array(&i64_type, 5).unwrap();
        i64_arr.to_data().validate_full().unwrap();
        let i64_run = i64_arr.as_run::<Int64Type>();
        assert_eq!(i64_run.run_ends().values(), &[5_i64]);
        assert_eq!(i64_run.logical_null_count(), 5);
    }

    #[test]
    fn test_try_new_null_array_ree_run_end_overflow() {
        let data_type = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int16, false)),
            Arc::new(Field::new("values", DataType::Int32, true)),
        );
        // A run-end length exceeding Int16::MAX must return an overflow error.
        let err = try_new_null_array(&data_type, i16::MAX as usize + 1).unwrap_err();
        assert!(matches!(err, ArrowError::RunEndIndexOverflowError));
    }

    #[test]
    fn test_try_new_null_array_sparse_union_zero_size_list_of_empty_union() {
        let empty_union = DataType::Union(UnionFields::empty(), UnionMode::Sparse);
        let fsl = DataType::FixedSizeList(Arc::new(Field::new("item", empty_union, false)), 0);
        let fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("l", fsl, false),
                Field::new("ok", DataType::Int32, true),
            ],
        )
        .unwrap();
        let data_type = DataType::Union(fields, UnionMode::Sparse);

        // A size-0 list has no items, so its empty-union item type needs no slot
        let array = try_new_null_array(&data_type, 2).unwrap();
        array.to_data().validate_full().unwrap();
        let union = array.as_union();
        assert_eq!(union.type_ids(), &[1, 1]);
        assert_eq!(union.child(0).len(), 2);
    }

    #[test]
    fn test_try_new_null_array_struct_and_fixed_size_list_nested_errors() {
        let i16_ree = DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int16, false)),
            Arc::new(Field::new("values", DataType::Int32, true)),
        );
        let empty_union = DataType::Union(UnionFields::empty(), UnionMode::Sparse);

        let struct_ree =
            DataType::Struct(Fields::from(vec![Field::new("r", i16_ree.clone(), true)]));
        let err = try_new_null_array(&struct_ree, i16::MAX as usize + 1).unwrap_err();
        assert!(matches!(err, ArrowError::RunEndIndexOverflowError));

        let struct_empty_union = DataType::Struct(Fields::from(vec![Field::new(
            "u",
            empty_union.clone(),
            true,
        )]));
        let err = try_new_null_array(&struct_empty_union, 2).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Compute error: Cannot construct non-empty array for an empty Union"
        );

        let fsl_ree = DataType::FixedSizeList(Arc::new(Field::new("item", i16_ree, true)), 2);
        let err = try_new_null_array(&fsl_ree, (i16::MAX as usize / 2) + 1).unwrap_err();
        assert!(matches!(err, ArrowError::RunEndIndexOverflowError));

        let fsl_empty_union =
            DataType::FixedSizeList(Arc::new(Field::new("item", empty_union, true)), 2);
        let err = try_new_null_array(&fsl_empty_union, 1).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Compute error: Cannot construct non-empty array for an empty Union"
        );
    }

    #[test]
    fn test_try_new_null_array_struct_and_fixed_size_list_masked_children() {
        let non_nullable_ree = ree_type(Field::new("values", DataType::Int32, false));
        let non_nullable_union = DataType::Union(
            UnionFields::try_new([0], [Field::new("a", DataType::Int32, false)]).unwrap(),
            UnionMode::Sparse,
        );
        let empty_union = DataType::Union(UnionFields::empty(), UnionMode::Sparse);
        let dict_of_empty_union =
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(empty_union.clone()));

        let struct_type = DataType::Struct(Fields::from(vec![
            Field::new("r", non_nullable_ree.clone(), false),
            Field::new("u", non_nullable_union, false),
            Field::new("d", dict_of_empty_union, false),
        ]));
        let array = try_new_null_array(&struct_type, 2).unwrap();
        array.to_data().validate_full().unwrap();
        let s = array.as_struct();
        assert_eq!(s.null_count(), 2);
        assert_eq!(s.column(0).logical_null_count(), 0);
        assert_eq!(s.column(1).logical_null_count(), 0);
        assert_eq!(s.column(2).null_count(), 2);

        let fsl_ree =
            DataType::FixedSizeList(Arc::new(Field::new("item", non_nullable_ree, false)), 2);
        let array = try_new_null_array(&fsl_ree, 2).unwrap();
        array.to_data().validate_full().unwrap();
        let fsl = array.as_fixed_size_list();
        assert_eq!(fsl.null_count(), 2);
        assert_eq!(fsl.values().len(), 4);
        assert_eq!(fsl.values().logical_null_count(), 0);

        let fsl_zero_empty_union =
            DataType::FixedSizeList(Arc::new(Field::new("item", empty_union, false)), 0);
        let array = try_new_null_array(&fsl_zero_empty_union, 2).unwrap();
        array.to_data().validate_full().unwrap();
        let fsl = array.as_fixed_size_list();
        assert_eq!(fsl.null_count(), 2);
        assert!(fsl.values().is_empty());
    }

    #[test]
    fn test_try_new_null_array_sparse_union_nested_union_avoids_null_child() {
        let nested_fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("n", DataType::Null, false),
                Field::new("x", DataType::Int32, false),
            ],
        )
        .unwrap();

        for mode in [UnionMode::Dense, UnionMode::Sparse] {
            let nested_union = DataType::Union(nested_fields.clone(), mode);
            let wrapped_struct = DataType::Struct(Fields::from(vec![Field::new(
                "u",
                nested_union.clone(),
                false,
            )]));
            let fields = UnionFields::try_new(
                [0, 1, 2],
                [
                    Field::new("u", nested_union, false),
                    Field::new("s", wrapped_struct, false),
                    Field::new("ok", DataType::Int32, true),
                ],
            )
            .unwrap();
            let data_type = DataType::Union(fields, UnionMode::Sparse);

            // Non-nullable union placeholders select non-null child "x" over "n" (DataType::Null),
            // including when wrapped inside a non-nullable struct field.
            let array = try_new_null_array(&data_type, 2).unwrap();
            array.to_data().validate_full().unwrap();
            let union = array.as_union();
            assert_eq!(union.type_ids(), &[2, 2], "{mode:?}");
            assert_eq!(union.child(0).as_union().type_ids(), &[1, 1], "{mode:?}");
            assert_eq!(union.child(0).logical_null_count(), 0, "{mode:?}");
            assert_eq!(union.child(1).logical_null_count(), 0, "{mode:?}");
            assert_eq!(
                union.child(1).as_struct().column(0).logical_null_count(),
                0,
                "{mode:?}"
            );

            let shifted = crate::window::shift(array.as_ref(), 1).unwrap();
            shifted.to_data().validate_full().unwrap();
            assert_eq!(
                shifted.as_union().child(0).logical_null_count(),
                0,
                "{mode:?}"
            );
            assert_eq!(
                shifted.as_union().child(1).logical_null_count(),
                0,
                "{mode:?}"
            );
        }

        // When every constructible child is DataType::Null, fall back to the first child.
        let null_only_fields =
            UnionFields::try_new([0], [Field::new("n", DataType::Null, false)]).unwrap();
        for mode in [UnionMode::Dense, UnionMode::Sparse] {
            let null_only_union = DataType::Union(null_only_fields.clone(), mode);
            let fields = UnionFields::try_new(
                [0, 1],
                [
                    Field::new("u", null_only_union, false),
                    Field::new("ok", DataType::Int32, true),
                ],
            )
            .unwrap();
            let data_type = DataType::Union(fields, UnionMode::Sparse);
            let array = try_new_null_array(&data_type, 2).unwrap();
            array.to_data().validate_full().unwrap();
            assert_eq!(array.as_union().type_ids(), &[1, 1], "{mode:?}");
            assert_eq!(
                array.as_union().child(0).as_union().type_ids(),
                &[0, 0],
                "{mode:?}"
            );
        }
    }

    #[test]
    fn test_try_new_null_array_sparse_union_non_nullable_containers_with_nullable_empty_union_dict()
    {
        let empty_union = DataType::Union(UnionFields::empty(), UnionMode::Sparse);
        let dict_of_empty_union =
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(empty_union));
        let struct_type = DataType::Struct(Fields::from(vec![Field::new(
            "d",
            dict_of_empty_union.clone(),
            true,
        )]));
        let fsl_type = DataType::FixedSizeList(
            Arc::new(Field::new("item", dict_of_empty_union.clone(), true)),
            2,
        );
        let nested_sparse_union = DataType::Union(
            UnionFields::try_new(
                [0, 1],
                [
                    Field::new("d", dict_of_empty_union, true),
                    Field::new("x", DataType::Int32, false),
                ],
            )
            .unwrap(),
            UnionMode::Sparse,
        );
        let fields = UnionFields::try_new(
            [0, 1, 2, 3],
            [
                Field::new("s", struct_type, false),
                Field::new("l", fsl_type, false),
                Field::new("u", nested_sparse_union, false),
                Field::new("ok", DataType::Int32, true),
            ],
        )
        .unwrap();
        let data_type = DataType::Union(fields, UnionMode::Sparse);

        // Non-nullable Struct, FixedSizeList, and nested SparseUnion siblings can fall back
        // to null entries for their nullable Dictionary(Int8, EmptyUnion) children while
        // keeping the sibling containers themselves non-null.
        let array = try_new_null_array(&data_type, 2).unwrap();
        array.to_data().validate_full().unwrap();
        let union = array.as_union();
        assert_eq!(union.type_ids(), &[3, 3]);
        assert_eq!(union.child(0).logical_null_count(), 0);
        assert_eq!(union.child(0).as_struct().column(0).null_count(), 2);
        assert_eq!(union.child(1).logical_null_count(), 0);
        assert_eq!(union.child(1).as_fixed_size_list().values().null_count(), 4);
        assert_eq!(union.child(2).logical_null_count(), 0);
        assert_eq!(union.child(2).as_union().type_ids(), &[1, 1]);

        let shifted = crate::window::shift(array.as_ref(), 1).unwrap();
        shifted.to_data().validate_full().unwrap();
        for id in 0..3 {
            assert_eq!(shifted.as_union().child(id).logical_null_count(), 0);
        }
    }
}
