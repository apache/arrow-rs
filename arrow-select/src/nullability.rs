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

/// Panics if `array` holds a null in a non-nullable field that no parent
/// validity bitmap masks, looking through the struct, fixed-size list, union,
/// and run-end encoded layouts that [`try_new_null_array`] builds.
/// `ArrayData::validate_full` checks this for struct and fixed-size list
/// children, but not for union children or run-end encoded values.
#[cfg(test)]
pub(crate) fn assert_nulls_fit_fields(array: &dyn arrow_array::Array) {
    check_nulls_fit_field(array, true, &vec![false; array.len()], "array");
}

/// `masked[i]` is true when a parent's validity bitmap hides row `i`.
#[cfg(test)]
fn check_nulls_fit_field(
    array: &dyn arrow_array::Array,
    nullable: bool,
    masked: &[bool],
    path: &str,
) {
    use arrow_array::cast::AsArray;
    use arrow_array::{Array, RunArray, downcast_run_array};

    // A `Null` field marked non-nullable has no validity bitmap to check, as in
    // `RecordBatch::try_new`
    if !nullable
        && array.data_type() != &DataType::Null
        && let Some(nulls) = array.logical_nulls()
    {
        for (row, &hidden) in masked.iter().enumerate() {
            assert!(
                hidden || nulls.is_valid(row),
                "{path}: null in row {row} of a non-nullable field"
            );
        }
    }

    // A child row is hidden when the parent row is null or itself hidden
    let hidden: Vec<bool> = (0..array.len())
        .map(|row| masked[row] || array.is_null(row))
        .collect();
    // Rows that no parent row references are not part of the array
    fn gather(len: usize, refs: impl Iterator<Item = (usize, bool)>) -> Vec<bool> {
        let mut out = vec![None; len];
        for (row, hidden) in refs {
            out[row] = Some(out[row].unwrap_or(true) && hidden);
        }
        out.into_iter().map(|h| h.unwrap_or(true)).collect()
    }
    fn run_values_hidden<R: arrow_array::types::RunEndIndexType>(
        run: &RunArray<R>,
        masked: &[bool],
    ) -> Vec<bool> {
        let refs = masked
            .iter()
            .enumerate()
            .map(|(row, &hidden)| (run.get_physical_index(row), hidden));
        gather(run.values().len(), refs)
    }

    match array.data_type() {
        DataType::Struct(fields) => {
            for (field, column) in fields.iter().zip(array.as_struct().columns()) {
                let path = format!("{path}.{}", field.name());
                check_nulls_fit_field(column, field.is_nullable(), &hidden, &path);
            }
        }
        DataType::FixedSizeList(field, size) => {
            let size = usize::try_from(*size).unwrap();
            let values_hidden: Vec<bool> = hidden
                .iter()
                .flat_map(|&h| std::iter::repeat_n(h, size))
                .collect();
            let values = array.as_fixed_size_list().values();
            check_nulls_fit_field(values, field.is_nullable(), &values_hidden, path);
        }
        DataType::Union(fields, mode) => {
            let union = array.as_union();
            for (type_id, field) in fields.iter() {
                let child = union.child(type_id);
                // Unions have no validity bitmap, so only an outer parent hides
                // rows. A sparse child's unselected rows are checked too.
                let child_hidden = match mode {
                    UnionMode::Sparse => masked.to_vec(),
                    UnionMode::Dense => {
                        let offsets = union.offsets().unwrap();
                        let refs = union
                            .type_ids()
                            .iter()
                            .zip(offsets.iter())
                            .zip(masked)
                            .filter(|((t, _), _)| **t == type_id)
                            .map(|((_, &offset), &hidden)| {
                                (usize::try_from(offset).unwrap(), hidden)
                            });
                        gather(child.len(), refs)
                    }
                };
                let path = format!("{path}.{}", field.name());
                check_nulls_fit_field(child.as_ref(), field.is_nullable(), &child_hidden, &path);
            }
        }
        DataType::RunEndEncoded(_, values_field) => {
            downcast_run_array!(
                array => {
                    let values_hidden = run_values_hidden(array, masked);
                    check_nulls_fit_field(
                        array.values().as_ref(),
                        values_field.is_nullable(),
                        &values_hidden,
                        path,
                    );
                },
                _ => unreachable!()
            )
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Array;
    use arrow_schema::{Field, Fields};

    const REE_ERROR: &str = "Compute error: Cannot introduce nulls into a RunEndEncoded array with a non-nullable values field";
    const UNION_ERROR: &str = "Compute error: Cannot introduce nulls into a Union array with no field that can represent nulls";
    const EMPTY_UNION_ERROR: &str =
        "Compute error: Cannot construct non-empty array for an empty Union";
    const OVERFLOW_ERROR: &str = "Run end index bigger than the run-end type";

    fn nn(name: &str, data_type: DataType) -> Field {
        Field::new(name, data_type, false)
    }

    fn n(name: &str, data_type: DataType) -> Field {
        Field::new(name, data_type, true)
    }

    fn union(mode: UnionMode, fields: Vec<Field>) -> DataType {
        let type_ids = 0..fields.len() as i8;
        DataType::Union(UnionFields::try_new(type_ids, fields).unwrap(), mode)
    }

    fn sparse(fields: Vec<Field>) -> DataType {
        union(UnionMode::Sparse, fields)
    }

    fn dense(fields: Vec<Field>) -> DataType {
        union(UnionMode::Dense, fields)
    }

    fn ree_with(run_ends: DataType, values: Field) -> DataType {
        DataType::RunEndEncoded(Arc::new(nn("run_ends", run_ends)), Arc::new(values))
    }

    fn ree(values: Field) -> DataType {
        ree_with(DataType::Int32, values)
    }

    fn fsl(item: Field, size: i32) -> DataType {
        DataType::FixedSizeList(Arc::new(item), size)
    }

    fn strukt(fields: Vec<Field>) -> DataType {
        DataType::Struct(Fields::from(fields))
    }

    fn dict(values: DataType) -> DataType {
        DataType::Dictionary(Box::new(DataType::Int8), Box::new(values))
    }

    #[test]
    fn test_try_new_null_array() {
        use DataType::{Int16, Int32, Int64, Null};
        let empty = sparse(vec![]);
        let nn_ree = ree(nn("values", Int32));
        let nn_union = sparse(vec![nn("a", Int32)]);
        let i16_ree = ree_with(Int16, n("values", Int32));
        let max16 = i16::MAX as usize;

        let mut cases: Vec<(DataType, usize, Result<(), &str>)> = vec![
            // Zero rows introduce no nulls
            (nn_ree.clone(), 0, Ok(())),
            (empty.clone(), 0, Ok(())),
            (dense(vec![nn("a", Int32)]), 0, Ok(())),
            // No descendant can hold the null
            (nn_ree.clone(), 2, Err(REE_ERROR)),
            (ree(n("values", nn_ree.clone())), 2, Err(REE_ERROR)),
            (nn_union.clone(), 2, Err(UNION_ERROR)),
            (ree(n("values", nn_union.clone())), 2, Err(UNION_ERROR)),
            (dense(vec![n("r", nn_ree.clone())]), 2, Err(UNION_ERROR)),
            (dense(vec![]), 2, Err(UNION_ERROR)),
            // Run ends of each width, and one past the Int16 maximum
            (i16_ree.clone(), 3, Ok(())),
            (ree_with(Int64, n("values", Int32)), 5, Ok(())),
            (i16_ree.clone(), max16 + 1, Err(OVERFLOW_ERROR)),
            // Nested layouts that cannot hold `len` rows
            (
                strukt(vec![n("r", i16_ree.clone())]),
                max16 + 1,
                Err(OVERFLOW_ERROR),
            ),
            (
                fsl(n("item", i16_ree), 2),
                max16 / 2 + 1,
                Err(OVERFLOW_ERROR),
            ),
            (
                strukt(vec![n("u", empty.clone())]),
                2,
                Err(EMPTY_UNION_ERROR),
            ),
            (fsl(n("item", empty.clone()), 2), 1, Err(EMPTY_UNION_ERROR)),
            (
                sparse(vec![
                    n("du", dense(vec![nn("e", dense(vec![]))])),
                    n("ok", Int32),
                ]),
                2,
                Err(EMPTY_UNION_ERROR),
            ),
            // The null goes to a field whose nested type can hold it
            (
                ree(n("values", dense(vec![nn("a", Int32), n("b", Int32)]))),
                4,
                Ok(()),
            ),
            // Children masked by a null parent
            (
                strukt(vec![
                    nn("r", nn_ree.clone()),
                    nn("u", nn_union.clone()),
                    nn("d", dict(empty.clone())),
                ]),
                2,
                Ok(()),
            ),
            (fsl(nn("item", nn_ree.clone()), 2), 2, Ok(())),
            // Non-null placeholders for sparse siblings that cannot hold a null
            (
                sparse(vec![
                    nn("dict", dict(DataType::Utf8)),
                    nn("st", strukt(vec![nn("x", Int32)])),
                    nn("fsl", fsl(nn("item", Int32), 2)),
                    n("ree", nn_ree.clone()),
                    n("du", dense(vec![nn("u", Int32)])),
                    n("su", nn_union.clone()),
                    nn("null", Null),
                    n("ok", Int32),
                    n("ok_dict", dict(empty.clone())),
                ]),
                3,
                Ok(()),
            ),
            (
                sparse(vec![
                    n("du", dense(vec![nn("e", dense(vec![])), nn("val", Int32)])),
                    n("ok", Int32),
                ]),
                2,
                Ok(()),
            ),
            (
                sparse(vec![
                    nn("l", fsl(nn("item", empty.clone()), 0)),
                    n("ok", Int32),
                ]),
                2,
                Ok(()),
            ),
            (
                sparse(vec![
                    nn("s", strukt(vec![n("d", dict(empty.clone()))])),
                    nn("l", fsl(n("item", dict(empty.clone())), 2)),
                    nn(
                        "u",
                        sparse(vec![n("d", dict(empty.clone())), nn("x", Int32)]),
                    ),
                    n("ok", Int32),
                ]),
                2,
                Ok(()),
            ),
        ];
        // A placeholder union picks a child with no nulls over a `Null` child,
        // and falls back to the `Null` child when no non-null child exists
        for mode in [UnionMode::Sparse, UnionMode::Dense] {
            let inner = union(mode, vec![nn("n", Null), nn("x", Int32)]);
            let null_only = union(mode, vec![nn("n", Null)]);
            let outer = sparse(vec![
                nn("u", inner.clone()),
                nn("s", strukt(vec![nn("u", inner)])),
                n("null_only", null_only),
                n("ok", Int32),
            ]);
            cases.push((outer, 2, Ok(())));
        }

        for (data_type, len, expected) in cases {
            match (try_new_null_array(&data_type, len), expected) {
                (Ok(array), Ok(())) => {
                    array.to_data().validate_full().unwrap();
                    assert_eq!(array.data_type(), &data_type);
                    assert_eq!(array.len(), len);
                    assert_eq!(array.logical_null_count(), len, "{data_type}");
                    assert_nulls_fit_fields(array.as_ref());
                }
                (Err(err), Err(message)) => assert_eq!(err.to_string(), message, "{data_type}"),
                (result, expected) => {
                    panic!("{data_type} with {len} rows: got {result:?}, expected {expected:?}")
                }
            }
        }
    }
}
