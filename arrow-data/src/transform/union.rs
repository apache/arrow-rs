// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::{_MutableArrayData, Extend, MutableArrayData, structure};
use crate::ArrayData;
use arrow_schema::{ArrowError, DataType, UnionMode};

fn field_can_represent_null(field: &arrow_schema::FieldRef) -> bool {
    field.is_nullable()
        && match field.data_type() {
            DataType::RunEndEncoded(_, values) => field_can_represent_null(values),
            DataType::Union(fields, _) => fields
                .iter()
                .any(|(_, child)| field_can_represent_null(child)),
            _ => true,
        }
}

fn nullable_union_field(fields: &arrow_schema::UnionFields) -> Result<(usize, i8), ArrowError> {
    fields
        .iter()
        .enumerate()
        .find_map(|(index, (type_id, field))| {
            field_can_represent_null(field).then_some((index, type_id))
        })
        .ok_or_else(|| {
            ArrowError::InvalidArgumentError(if fields.is_empty() {
                "Cannot extend a union with no fields with nulls".to_owned()
            } else {
                "Cannot extend a union with no nullable fields with nulls".to_owned()
            })
        })
}

fn check_can_extend_nulls(mutable: &MutableArrayData) -> Result<(), ArrowError> {
    if mutable.data.null_buffer.is_none() {
        return Err(ArrowError::InvalidArgumentError(
            "MutableArrayData cannot be extended with nulls: it was created with `use_nulls` \
             set to false and no source array is nullable"
                .to_owned(),
        ));
    }

    match &mutable.data.data_type {
        DataType::Union(fields, UnionMode::Dense) => {
            let (child_index, _) = nullable_union_field(fields)?;
            check_can_extend_nulls(&mutable.data.child_data[child_index])
        }
        DataType::Union(fields, UnionMode::Sparse) => {
            let (null_child_index, _) = nullable_union_field(fields)?;
            for (index, ((_, field), child)) in
                fields.iter().zip(&mutable.data.child_data).enumerate()
            {
                if index == null_child_index
                    || field_can_represent_null(field)
                    || !child.arrays.iter().any(|a| !a.is_empty())
                {
                    check_can_extend_nulls(child)?;
                }
            }
            Ok(())
        }
        DataType::RunEndEncoded(_, _) => check_can_extend_nulls(&mutable.data.child_data[1]),
        DataType::Struct(_) => {
            for (col_idx, child) in mutable.data.child_data.iter().enumerate() {
                check_can_extend_nulls(child).map_err(|e| {
                    structure::wrap_column_error(e, col_idx, &mutable.data.data_type)
                })?;
            }
            Ok(())
        }
        DataType::FixedSizeList(_, size) if *size > 0 => {
            check_can_extend_nulls(&mutable.data.child_data[0])
        }
        _ => Ok(()),
    }
}

enum SparseChildNullAction {
    ExtendNulls,
    CopyFromSource(usize),
}

pub(super) fn build_extend_sparse(array: &ArrayData) -> Extend<'_> {
    // `buffer` already applies the parent offset to the type ids
    let type_ids = array.buffer::<i8>(0);
    // but a sparse union's children are not sliced by the parent offset
    let offset = array.offset();

    Box::new(
        move |mutable: &mut _MutableArrayData, index: usize, start: usize, len: usize| {
            // extends type_ids
            mutable
                .buffer1
                .extend_from_slice(&type_ids[start..start + len]);

            let child_start = start.checked_add(offset).ok_or_else(|| {
                ArrowError::InvalidArgumentError(format!(
                    "sparse union offset {offset} with start {start} overflows usize"
                ))
            })?;
            let child_end = child_start.checked_add(len).ok_or_else(|| {
                ArrowError::InvalidArgumentError(format!(
                    "sparse union start {child_start} with length {len} overflows usize"
                ))
            })?;
            for child in &mut mutable.child_data {
                child.try_extend(index, child_start, child_end)?;
            }
            Ok(())
        },
    )
}

pub(super) fn build_extend_dense(array: &ArrayData) -> Extend<'_> {
    let type_ids = array.buffer::<i8>(0);
    let offsets = array.buffer::<i32>(1);
    let arrow_schema::DataType::Union(src_fields, _) = array.data_type() else {
        unreachable!();
    };

    Box::new(
        move |mutable: &mut _MutableArrayData, index: usize, start: usize, len: usize| {
            // extends type_ids
            mutable
                .buffer1
                .extend_from_slice(&type_ids[start..start + len]);

            for i in start..start + len {
                let type_id = type_ids[i];
                let child_index = src_fields
                    .iter()
                    .position(|(r, _)| r == type_id)
                    .expect("invalid union type ID");
                let src_offset = offsets[i] as usize;
                let child_data = &mut mutable.child_data[child_index];
                let dst_offset = child_data.len();

                // Extend offsets
                mutable.buffer2.push(dst_offset as i32);
                mutable.child_data[child_index].try_extend(index, src_offset, src_offset + 1)?;
            }
            Ok(())
        },
    )
}

pub(super) fn extend_nulls_dense(
    mutable: &mut _MutableArrayData,
    len: usize,
) -> Result<(), ArrowError> {
    let DataType::Union(fields, _) = &mutable.data_type else {
        unreachable!()
    };
    let (child_index, null_type_id) = nullable_union_field(fields)?;
    check_can_extend_nulls(&mutable.child_data[child_index])?;

    let child_offset = mutable.child_data[child_index].len();
    let end_offset = child_offset
        .checked_add(len)
        .ok_or(ArrowError::OffsetOverflowError(usize::MAX))?;
    let start =
        i32::try_from(child_offset).map_err(|_| ArrowError::OffsetOverflowError(child_offset))?;
    let end = i32::try_from(end_offset).map_err(|_| ArrowError::OffsetOverflowError(end_offset))?;

    let offsets_bytes = len
        .checked_mul(std::mem::size_of::<i32>())
        .ok_or_else(|| ArrowError::MemoryError("dense union offsets size overflow".into()))?;
    mutable
        .buffer1
        .try_reserve(len)
        .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
    mutable
        .buffer2
        .try_reserve(offsets_bytes)
        .map_err(|e| ArrowError::MemoryError(e.to_string()))?;

    // Dense: point into a nullable child and extend its values with nulls.
    mutable.child_data[child_index].try_extend_nulls(len)?;
    mutable
        .buffer1
        .try_repeat_slice_n_times(&[null_type_id], len)
        .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
    mutable.buffer2.extend(start..end);
    Ok(())
}

pub(super) fn extend_nulls_sparse(
    mutable: &mut _MutableArrayData,
    len: usize,
) -> Result<(), ArrowError> {
    let DataType::Union(fields, _) = &mutable.data_type else {
        unreachable!()
    };
    let (null_child_index, null_type_id) = nullable_union_field(fields)?;

    let actions: Vec<SparseChildNullAction> = fields
        .iter()
        .zip(&mutable.child_data)
        .enumerate()
        .map(|(index, ((_, field), child))| {
            if index == null_child_index || field_can_represent_null(field) {
                SparseChildNullAction::ExtendNulls
            } else if let Some(src_idx) = child.arrays.iter().position(|a| !a.is_empty()) {
                SparseChildNullAction::CopyFromSource(src_idx)
            } else {
                SparseChildNullAction::ExtendNulls
            }
        })
        .collect();

    for (child, action) in mutable.child_data.iter().zip(&actions) {
        if matches!(action, SparseChildNullAction::ExtendNulls) {
            check_can_extend_nulls(child)?;
        }
    }

    mutable
        .buffer1
        .try_reserve(len)
        .map_err(|e| ArrowError::MemoryError(e.to_string()))?;

    for (child, action) in mutable.child_data.iter_mut().zip(actions) {
        match action {
            SparseChildNullAction::ExtendNulls => child.try_extend_nulls(len)?,
            SparseChildNullAction::CopyFromSource(src_idx) => {
                let src_len = child.arrays[src_idx].len();
                let mut remaining = len;
                while remaining > 0 {
                    let chunk = remaining.min(src_len);
                    child.try_extend(src_idx, 0, chunk)?;
                    remaining -= chunk;
                }
            }
        }
    }

    mutable
        .buffer1
        .try_repeat_slice_n_times(&[null_type_id], len)
        .map_err(|e| ArrowError::MemoryError(e.to_string()))?;
    Ok(())
}
