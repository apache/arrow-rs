// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::{
    ArrowPredicate, DictionaryPredicateResult, ReadPlanBuilder, RowGroups, RowSelector,
    filter::single_leaf,
};
use crate::arrow::{
    array_reader::{ByteArrayDecoderPlain, ByteViewArrayDecoderPlain},
    buffer::{offset_buffer::OffsetBuffer, view_buffer::ViewBuffer},
    schema::{ParquetField, ParquetFieldType},
};
use crate::basic::{Encoding, PageType, Type};
use crate::column::page::Page;
use crate::errors::{ParquetError, Result};
use crate::file::metadata::ColumnChunkMetaData;
use arrow_array::{
    ArrayRef, FixedSizeBinaryArray, PrimitiveArray, RecordBatch, new_null_array, types,
};
use arrow_schema::{DataType, FieldRef, Schema};
use arrow_select::concat::concat;
use bytes::Bytes;
use std::ops::ControlFlow::{self, Break, Continue};
use std::sync::Arc;

fn all_dict(col: &ColumnChunkMetaData) -> bool {
    use Encoding::{PLAIN_DICTIONARY as PD, RLE_DICTIONARY as RD};
    const DICT: i32 = (1 << PD as i32) | (1 << RD as i32);
    col.dictionary_page_offset().is_some()
        && match col.page_encoding_stats_mask() {
            Some(m) => m.as_i32() != 0 && (m.as_i32() & !DICT) == 0,
            None => col.page_encoding_stats().is_some_and(|s| {
                let is_data = |p| matches!(p, PageType::DATA_PAGE | PageType::DATA_PAGE_V2);
                s.iter()
                    .filter(|e| is_data(e.page_type))
                    .any(|e| e.count > 0)
                    && s.iter()
                        .filter(|e| is_data(e.page_type))
                        .all(|e| matches!(e.encoding, PD | RD))
            }),
        }
}

pub(super) fn target_field(
    pred: &dyn ArrowPredicate,
    fields: Option<&ParquetField>,
    group: &dyn RowGroups,
) -> Option<(usize, FieldRef)> {
    let schema = group.metadata().file_metadata().schema_descr();
    let col = pred
        .supports_dictionary_pruning()
        .then(|| single_leaf(pred.projection(), schema))??;
    let (DataType::Struct(fs), Some(cs)) = (&fields?.arrow_type, fields?.children()) else {
        return None;
    };
    if cs
        .iter()
        .any(|c| matches!(c.field_type, ParquetFieldType::Virtual(_)))
        || !group.row_groups().any(|rg| all_dict(rg.column(col)))
    {
        return None;
    }
    for (a, pq) in fs.iter().zip(cs) {
        if matches!(pq.field_type, ParquetFieldType::Primitive { col_idx, .. } if col_idx == col) {
            let f = a.as_ref().clone().with_data_type(pq.arrow_type.clone());
            return Some((col, Arc::new(f)));
        }
    }
    None
}

pub(crate) fn try_prune(
    plan: ReadPlanBuilder,
    group: &dyn RowGroups,
    fields: Option<&ParquetField>,
    pred: &mut dyn ArrowPredicate,
) -> Result<ControlFlow<ReadPlanBuilder, ReadPlanBuilder>> {
    if !plan.selects_any() {
        return Ok(Break(plan));
    }
    let mut rgs = group.row_groups();
    if let (Some(rg), None) = (rgs.next(), rgs.next())
        && let Some((col_idx, field)) = target_field(pred, fields, group)
        && let Some(mut reader) = group.column_chunks(col_idx)?.next().transpose()?
        && let Some(Page::DictionaryPage {
            buf,
            num_values,
            encoding: Encoding::PLAIN | Encoding::PLAIN_DICTIONARY,
            ..
        }) = reader.get_next_page()?
    {
        let col = rg.column(col_idx);
        // Dictionary keys omit nulls; test null once unless def level or stats exclude it.
        let append_null = col.column_descr().max_def_level() != 0
            && col.statistics().and_then(|s| s.null_count_opt()) != Some(0);
        let ty = field.data_type();
        if (!append_null || field.is_nullable())
            && (num_values != 0 || append_null)
            && let Some(mut values) = decode(col, ty, buf, num_values as usize)?
        {
            if append_null {
                values = concat(&[values.as_ref(), new_null_array(ty, 1).as_ref()])?;
            }
            let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![values])?;
            // Unused dictionary entries may fail a fallible predicate.
            return Ok(match pred.evaluate_dictionary(batch) {
                Ok(DictionaryPredicateResult::AllTrue) => Break(plan),
                Ok(DictionaryPredicateResult::AllFalse) => Break(
                    plan.with_selection(Some(vec![RowSelector::skip(group.num_rows())].into())),
                ),
                Ok(DictionaryPredicateResult::Mixed) | Err(_) => Continue(plan),
            });
        }
    }
    Ok(Continue(plan))
}

fn decode(
    col: &ColumnChunkMetaData,
    target: &DataType,
    buf: Bytes,
    n: usize,
) -> Result<Option<ArrayRef>> {
    use DataType::*;
    if col.column_type() != Type::FIXED_LEN_BYTE_ARRAY && n > buf.len() / 4 {
        return Ok(None);
    }
    let utf8 = matches!(target, Utf8 | LargeUtf8 | Utf8View);
    macro_rules! prim {
        ($t:ty, $n:ty) => {{
            let Some(raw) = n.checked_mul(size_of::<$n>()).and_then(|l| buf.get(..l)) else {
                return Ok(None);
            };
            Arc::new(PrimitiveArray::<$t>::from_iter_values(
                raw.chunks_exact(size_of::<$n>())
                    .map(|c| <$n>::from_le_bytes(c.try_into().unwrap())),
            ))
        }};
    }
    macro_rules! bytes {
        ($out:ty, $dec:ident, $ty:expr) => {{
            let mut out = <$out>::with_capacity(n);
            match $dec::new(buf, n, Some(n), utf8).read(&mut out, n) {
                Ok(r) if r == n => out.into_array(None, $ty),
                Ok(_) | Err(ParquetError::EOF(_)) => return Ok(None),
                Err(e) => return Err(e),
            }
        }};
    }
    Ok(Some(match (col.column_type(), target) {
        (Type::INT32, Int32) => prim!(types::Int32Type, i32),
        (Type::INT64, Int64) => prim!(types::Int64Type, i64),
        (Type::FLOAT, Float32) => prim!(types::Float32Type, f32),
        (Type::DOUBLE, Float64) => prim!(types::Float64Type, f64),
        (Type::FIXED_LEN_BYTE_ARRAY, FixedSizeBinary(w))
            if *w > 0
                && *w == col.column_descr().type_length()
                && n.checked_mul(*w as usize) == Some(buf.len()) =>
        {
            Arc::new(FixedSizeBinaryArray::try_new(*w, buf.into(), None)?)
        }
        (Type::BYTE_ARRAY, Binary | Utf8) => {
            bytes!(OffsetBuffer<i32>, ByteArrayDecoderPlain, target.clone())
        }
        (Type::BYTE_ARRAY, LargeBinary | LargeUtf8) => {
            bytes!(OffsetBuffer<i64>, ByteArrayDecoderPlain, target.clone())
        }
        (Type::BYTE_ARRAY, BinaryView | Utf8View) if u32::try_from(buf.len()).is_ok() => {
            bytes!(ViewBuffer, ByteViewArrayDecoderPlain, target)
        }
        _ => return Ok(None),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{parser::parse_message_type, types::SchemaDescriptor};

    #[test]
    fn truncated_dictionary_pages() {
        let s =
            parse_message_type("message r { REQUIRED BYTE_ARRAY k; REQUIRED INT64 i; }").unwrap();
        let d = SchemaDescriptor::new(Arc::new(s));
        let col = |i| ColumnChunkMetaData::builder(d.column(i)).build().unwrap();
        let (b, i) = (col(0), col(1));
        for t in [DataType::Utf8, DataType::Utf8View] {
            for (buf, n) in [
                (vec![4, 0, 0, 0, b'a', b'b', b'c', b'd'], 2),
                (vec![10, 0, 0, 0, b'a'], 1),
                (u32::MAX.to_le_bytes().to_vec(), 1),
            ] {
                assert!(decode(&b, &t, buf.into(), n).unwrap().is_none());
            }
        }
        let short_int = decode(&i, &DataType::Int64, vec![0; 4].into(), 1).unwrap();
        assert!(short_int.is_none());
    }
}
