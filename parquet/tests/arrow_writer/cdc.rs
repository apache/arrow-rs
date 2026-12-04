// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Content-defined chunking page boundaries for nested data.
//!
//! Regression tests for https://github.com/apache/arrow-rs/issues/12391:
//! page boundaries must depend only on the values written.

use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, DictionaryArray, FixedSizeListArray, Int32Array,
    LargeListViewArray, ListArray, ListViewArray, MapArray, RecordBatch, StringArray, StructArray,
    UInt32Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields};
use arrow_select::concat::concat;
use arrow_select::take::take;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use parquet::file::properties::{CdcOptions, WriterProperties};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::serialized_reader::ReadOptionsBuilder;

fn cdc_props(max_row_group_row_count: Option<usize>) -> WriterProperties {
    let cdc = CdcOptions {
        min_chunk_size: 256,
        max_chunk_size: 1024,
        norm_level: 0,
    };
    let mut builder = WriterProperties::builder().set_content_defined_chunking(Some(cdc));
    if let Some(limit) = max_row_group_row_count {
        builder = builder.set_max_row_group_row_count(Some(limit));
    }
    builder.build()
}

/// Writes `batches` with content-defined chunking and returns the written bytes.
fn write_cdc(batches: &[RecordBatch], max_row_group_row_count: Option<usize>) -> Bytes {
    let props = cdc_props(max_row_group_row_count);
    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, batches[0].schema(), Some(props)).unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
    }
    writer.close().unwrap();
    Bytes::from(buffer)
}

/// Returns the first row index of each page for `(row_group, column)`.
fn page_starts_for(bytes: &Bytes, row_group: usize, column: usize) -> Vec<i64> {
    let options = ReadOptionsBuilder::new().with_page_index().build();
    let reader = SerializedFileReader::new_with_options(bytes.clone(), options).unwrap();
    let pages = reader
        .metadata()
        .page_index()
        .unwrap()
        .page_locations(row_group, column)
        .unwrap();
    pages.iter().map(|page| page.first_row_index).collect()
}

/// Writes `array` with content-defined chunking and returns the first row of each page.
fn page_starts(array: ArrayRef) -> Vec<i64> {
    let batch = RecordBatch::try_from_iter([("c", array)]).unwrap();
    let bytes = write_cdc(&[batch], None);
    page_starts_for(&bytes, 0, 0)
}

/// Reads back the single column from `bytes` concatenated across all batches.
fn read_column(bytes: &Bytes) -> ArrayRef {
    let reader = ParquetRecordBatchReader::try_new(bytes.clone(), 4096).unwrap();
    let arrays: Vec<ArrayRef> = reader
        .map(|batch| batch.unwrap().column(0).clone())
        .collect();
    let refs: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
    concat(&refs).unwrap()
}

fn values(n: i32) -> impl Iterator<Item = Option<Vec<Option<i32>>>> {
    (0..n).map(|i| Some(vec![Some(i), (i % 7 != 0).then_some(i * 3)]))
}

#[test]
#[cfg_attr(miri, ignore)] // Takes too long
fn sliced_list() {
    let list = ListArray::from_iter_primitive::<Int32Type, _, _>(values(10_000));
    let sliced = list.slice(1000, 5000);
    // The same rows, with offsets that start at 0
    let copy = take(&sliced, &UInt32Array::from_iter_values(0..5000), None).unwrap();
    assert_eq!(sliced.to_data(), copy.to_data());
    let sliced_pages = page_starts(Arc::new(sliced));
    assert!(sliced_pages.len() > 1);
    assert_eq!(sliced_pages, page_starts(copy));
}

#[test]
#[cfg_attr(miri, ignore)] // Takes too long
fn fixed_size_list_with_null_rows() {
    let item = Arc::new(Field::new_list_field(DataType::Int32, true));
    let nulls = NullBuffer::from_iter((0..10_000).map(|row| row % 3 != 0));
    // The same valid rows, and different values in the slots of null rows
    let list = |null_slot: i32| {
        let values = (0..20_000).map(|v| match v / 2 % 3 {
            0 => Some(null_slot + v),
            _ => (v % 5 != 0).then_some(v),
        });
        let values = Arc::new(Int32Array::from_iter(values));
        FixedSizeListArray::new(item.clone(), 2, values, Some(nulls.clone()))
    };
    let (a, b) = (list(0), list(1_000_000));
    assert_eq!(a.to_data(), b.to_data());
    let a_pages = page_starts(Arc::new(a));
    assert!(a_pages.len() > 1);
    assert_eq!(a_pages, page_starts(Arc::new(b)));
}

#[test]
#[cfg_attr(miri, ignore)] // Takes too long
fn list_with_null_entries_owning_child_values() {
    let item = Arc::new(Field::new_list_field(DataType::Int32, true));
    let offsets = OffsetBuffer::new(ScalarBuffer::from_iter((0..=10_000_i32).map(|row| row * 2)));
    let nulls = NullBuffer::from_iter((0..10_000).map(|row| row % 3 != 0));
    // Null list rows still span 2 child slots each, with different unwritten values
    let list = |null_slot: i32| {
        let values = (0..20_000).map(|v| match v / 2 % 3 {
            0 => Some(null_slot + v),
            _ => (v % 5 != 0).then_some(v),
        });
        let values = Arc::new(Int32Array::from_iter(values));
        ListArray::new(item.clone(), offsets.clone(), values, Some(nulls.clone()))
    };
    let (a, b) = (list(0), list(1_000_000));
    assert_eq!(a.to_data(), b.to_data());
    let a_pages = page_starts(Arc::new(a));
    assert!(a_pages.len() > 1);
    assert_eq!(a_pages, page_starts(Arc::new(b)));
}

#[test]
#[cfg_attr(miri, ignore)] // Takes too long
fn list_view_in_reverse() {
    let list = ListArray::from_iter_primitive::<Int32Type, _, _>(values(10_000));
    let item = Arc::new(Field::new_list_field(DataType::Int32, true));
    let offsets = ScalarBuffer::from_iter((0..10_000).rev().map(|row| row * 2));
    let sizes = ScalarBuffer::from_iter((0..10_000).map(|_| 2));
    let view = Arc::new(ListViewArray::new(
        item,
        offsets,
        sizes,
        list.values().clone(),
        None,
    ));

    let view_batch = RecordBatch::try_from_iter([("c", view.clone() as ArrayRef)]).unwrap();
    let view_bytes = write_cdc(&[view_batch], None);
    let view_pages = page_starts_for(&view_bytes, 0, 0);
    assert!(view_pages.len() > 1);
    assert_eq!(read_column(&view_bytes).to_data(), view.to_data());

    // Equivalent ListArray with the same logical rows in reversed order
    let reversed = ListArray::from_iter_primitive::<Int32Type, _, _>(
        (0..10_000)
            .rev()
            .map(|i| Some(vec![Some(i), (i % 7 != 0).then_some(i * 3)])),
    );
    assert_eq!(view_pages, page_starts(Arc::new(reversed)));
}

#[test]
#[cfg_attr(miri, ignore)] // Takes too long
fn overlapping_list_views() {
    let item = Arc::new(Field::new_list_field(DataType::Int32, true));
    let offsets = ScalarBuffer::from_iter((0..10_000).map(|_| 0));
    let sizes = ScalarBuffer::from_iter((0..10_000).map(|_| 2));
    let values = Arc::new(Int32Array::from(vec![Some(1), None]));
    let view = Arc::new(ListViewArray::new(item, offsets, sizes, values, None));

    let view_batch = RecordBatch::try_from_iter([("c", view.clone() as ArrayRef)]).unwrap();
    let view_bytes = write_cdc(&[view_batch], None);
    let view_pages = page_starts_for(&view_bytes, 0, 0);
    assert!(view_pages.len() > 1);
    assert_eq!(read_column(&view_bytes).to_data(), view.to_data());

    // Equivalent ListArray with non-overlapping storage
    let repeated = ListArray::from_iter_primitive::<Int32Type, _, _>(
        (0..10_000).map(|_| Some(vec![Some(1), None])),
    );
    assert_eq!(view_pages, page_starts(Arc::new(repeated)));
}

#[test]
#[cfg_attr(miri, ignore)] // Takes too long
fn list_view_with_nulls_empty_and_out_of_order_offsets() {
    // Mix valid, null (owning unwritten child slots), empty (size == 0), and
    // non-monotonic jumping offsets where a chunk's min/max indices lie strictly
    // inside the chunk rather than at its first/last entry.
    let num_rows = 2_000_usize;
    let pool_len = 1_000_usize;
    let pool_values: Vec<Option<i32>> = (0..pool_len as i32)
        .map(|i| (i % 5 != 0).then_some(i * 11 - 7))
        .collect();
    let leaf_values = Arc::new(Int32Array::from(pool_values.clone()));
    let item = Arc::new(Field::new_list_field(DataType::Int32, true));

    let mut offsets_i32 = Vec::with_capacity(num_rows);
    let mut sizes_i32 = Vec::with_capacity(num_rows);
    let mut valid = Vec::with_capacity(num_rows);
    let mut logical_rows: Vec<Option<Vec<Option<i32>>>> = Vec::with_capacity(num_rows);

    for row in 0..num_rows {
        let off = ((row * 37 + (row % 3) * 311) % (pool_len - 3)) as i32;
        if row % 7 == 0 {
            // Null row still pointing at a non-empty child slice
            offsets_i32.push(off);
            sizes_i32.push(3);
            valid.push(false);
            logical_rows.push(None);
        } else if row % 5 == 0 {
            // Empty list
            offsets_i32.push(off);
            sizes_i32.push(0);
            valid.push(true);
            logical_rows.push(Some(vec![]));
        } else {
            let sz = (row % 3 + 1) as i32;
            offsets_i32.push(off);
            sizes_i32.push(sz);
            valid.push(true);
            let start = off as usize;
            let end = start + sz as usize;
            logical_rows.push(Some(pool_values[start..end].to_vec()));
        }
    }

    let nulls = NullBuffer::from(valid);
    let canonical = ListArray::from_iter_primitive::<Int32Type, _, _>(logical_rows);
    let canonical_pages = page_starts(Arc::new(canonical));
    assert!(canonical_pages.len() > 1);

    let list_view = Arc::new(ListViewArray::new(
        item.clone(),
        ScalarBuffer::from(offsets_i32.clone()),
        ScalarBuffer::from(sizes_i32.clone()),
        leaf_values.clone(),
        Some(nulls.clone()),
    ));
    let lv_bytes = write_cdc(
        &[RecordBatch::try_from_iter([("c", list_view.clone() as ArrayRef)]).unwrap()],
        None,
    );
    assert_eq!(page_starts_for(&lv_bytes, 0, 0), canonical_pages);
    assert_eq!(read_column(&lv_bytes).to_data(), list_view.to_data());

    let large_list_view = Arc::new(LargeListViewArray::new(
        item,
        ScalarBuffer::from_iter(offsets_i32.into_iter().map(i64::from)),
        ScalarBuffer::from_iter(sizes_i32.into_iter().map(i64::from)),
        leaf_values,
        Some(nulls),
    ));
    let llv_bytes = write_cdc(
        &[RecordBatch::try_from_iter([("c", large_list_view.clone() as ArrayRef)]).unwrap()],
        None,
    );
    assert_eq!(page_starts_for(&llv_bytes, 0, 0), canonical_pages);
    assert_eq!(read_column(&llv_bytes).to_data(), large_list_view.to_data());
}

#[test]
#[cfg_attr(miri, ignore)] // Takes too long
fn sliced_list_of_strings_booleans_and_dictionary() {
    let num_rows = 4_000_usize;
    let offsets = OffsetBuffer::new(ScalarBuffer::from_iter(
        (0..=num_rows as i32).map(|r| r * 2),
    ));

    // Utf8 leaf (binary_like!)
    let strings = Arc::new(StringArray::from_iter(
        (0..num_rows * 2).map(|i| (i % 6 != 0).then(|| format!("item-{i:05}"))),
    )) as ArrayRef;
    let string_list = ListArray::new(
        Arc::new(Field::new_list_field(DataType::Utf8, true)),
        offsets.clone(),
        strings,
        None,
    );

    // Boolean leaf
    let bools = Arc::new(BooleanArray::from_iter(
        (0..num_rows * 2).map(|i| (i % 5 != 0).then_some((i * 7 + 3) % 2 == 0)),
    )) as ArrayRef;
    let bool_list = ListArray::new(
        Arc::new(Field::new_list_field(DataType::Boolean, true)),
        offsets.clone(),
        bools,
        None,
    );

    // Dictionary leaf with both null keys and a null entry in dictionary values
    let dict_values = Arc::new(StringArray::from(vec![
        Some("alpha"),
        None,
        Some("beta"),
        Some("gamma"),
        Some("delta"),
    ]));
    let dict_keys =
        Int32Array::from_iter((0..num_rows * 2).map(|i| (i % 9 != 0).then_some((i % 5) as i32)));
    let dict = Arc::new(DictionaryArray::<Int32Type>::new(dict_keys, dict_values)) as ArrayRef;
    let dict_list = ListArray::new(
        Arc::new(Field::new_list_field(dict.data_type().clone(), true)),
        offsets,
        dict,
        None,
    );

    for list in [string_list, bool_list, dict_list] {
        let sliced = list.slice(500, 2_500);
        let copy = take(&sliced, &UInt32Array::from_iter_values(0..2_500), None).unwrap();
        assert_eq!(sliced.to_data(), copy.to_data());
        let sliced_pages = page_starts(Arc::new(sliced));
        assert!(sliced_pages.len() > 1);
        assert_eq!(sliced_pages, page_starts(copy));
    }
}

#[test]
#[cfg_attr(miri, ignore)] // Takes too long
fn sliced_nested_list() {
    let inner = ListArray::from_iter_primitive::<Int32Type, _, _>(values(8_000));
    let outer_offsets = OffsetBuffer::new(ScalarBuffer::from_iter((0..=4_000_i32).map(|r| r * 2)));
    let outer = ListArray::new(
        Arc::new(Field::new_list_field(inner.data_type().clone(), true)),
        outer_offsets,
        Arc::new(inner),
        None,
    );

    let sliced = outer.slice(500, 2_500);
    let copy = take(&sliced, &UInt32Array::from_iter_values(0..2_500), None).unwrap();
    assert_eq!(sliced.to_data(), copy.to_data());
    let sliced_pages = page_starts(Arc::new(sliced));
    assert!(sliced_pages.len() > 1);
    assert_eq!(sliced_pages, page_starts(copy));
}

#[test]
#[cfg_attr(miri, ignore)] // Takes too long
fn sliced_map() {
    let entries_fields = Fields::from(vec![
        Field::new("keys", DataType::Int32, false),
        Field::new("values", DataType::Int32, true),
    ]);
    let keys = Arc::new(Int32Array::from_iter_values(0..20_000));
    let vals = Arc::new(Int32Array::from_iter(
        (0..20_000).map(|i| (i % 7 != 0).then_some(i * 3)),
    ));
    let entries = StructArray::new(entries_fields.clone(), vec![keys, vals], None);
    let offsets = OffsetBuffer::new(ScalarBuffer::from_iter((0..=10_000_i32).map(|row| row * 2)));
    let map = MapArray::new(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(entries_fields),
            false,
        )),
        offsets,
        entries,
        None,
        false,
    );

    let sliced = map.slice(1000, 5000);
    let copy = take(&sliced, &UInt32Array::from_iter_values(0..5000), None).unwrap();
    assert_eq!(sliced.to_data(), copy.to_data());

    let sliced_bytes = write_cdc(
        &[RecordBatch::try_from_iter([("c", Arc::new(sliced) as ArrayRef)]).unwrap()],
        None,
    );
    let copy_bytes = write_cdc(&[RecordBatch::try_from_iter([("c", copy)]).unwrap()], None);

    for col in 0..2 {
        let sliced_pages = page_starts_for(&sliced_bytes, 0, col);
        assert!(sliced_pages.len() > 1);
        assert_eq!(sliced_pages, page_starts_for(&copy_bytes, 0, col));
    }
}

#[test]
#[cfg_attr(miri, ignore)] // Takes too long
fn list_split_across_row_groups() {
    let list = ListArray::from_iter_primitive::<Int32Type, _, _>(values(10_000));
    let full_batch =
        RecordBatch::try_from_iter([("c", Arc::new(list.clone()) as ArrayRef)]).unwrap();
    let split_bytes = write_cdc(&[full_batch], Some(2500));

    // Write the same 4 row groups from separate batches whose offsets each start at 0
    let zeroed_batches: Vec<RecordBatch> = (0..4)
        .map(|rg| {
            let slice = list.slice(rg * 2500, 2500);
            let copy = take(&slice, &UInt32Array::from_iter_values(0..2500), None).unwrap();
            RecordBatch::try_from_iter([("c", copy)]).unwrap()
        })
        .collect();
    let zeroed_bytes = write_cdc(&zeroed_batches, Some(2500));

    for rg in 0..4 {
        let split_pages = page_starts_for(&split_bytes, rg, 0);
        assert!(split_pages.len() > 1);
        assert_eq!(split_pages, page_starts_for(&zeroed_bytes, rg, 0));
    }
}
