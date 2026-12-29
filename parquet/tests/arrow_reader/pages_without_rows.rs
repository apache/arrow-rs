// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Tests for reading files in which some data pages have no rows

use arrow::compute::{concat_batches, filter_record_batch};
use arrow_array::{BooleanArray, RecordBatch};
use bytes::Bytes;
use parquet::DecodeResult;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelectionPolicy, RowSelector,
};
use parquet::arrow::push_decoder::ParquetPushDecoderBuilder;
use parquet::errors::Result;
use parquet::file::metadata::PageIndexPolicy;

/// Written by PyArrow 27.0.0:
///
/// ```python
/// rows = [[0], [], [2, 20], [3], [4], [5, 50], [6], [7]]
/// table = pa.table({"l": pa.array(rows, pa.list_(pa.int32()))})
/// pq.write_table(table, "pages-without-rows.parquet", row_group_size=7, data_page_size=1,
///                data_page_version="1.0", write_batch_size=3, write_page_index=True,
///                write_statistics=False, store_schema=False, compression="none")
/// ```
///
/// | Row group | First row of each data page | Without rows |
/// |-----------|-----------------------------|--------------|
/// | 0         | 0, 3, 6, 6                  | third page   |
/// | 1         | 0, 0                        | first page   |
const FILE: &[u8] = include_bytes!("pages-without-rows.parquet");

fn metadata(file: &Bytes) -> ArrowReaderMetadata {
    let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
    ArrowReaderMetadata::load(file, options).unwrap()
}

fn read(
    file: &Bytes,
    metadata: &ArrowReaderMetadata,
    selection: RowSelection,
    policy: RowSelectionPolicy,
    batch_size: usize,
) -> Result<Vec<RecordBatch>> {
    let mut decoder = ParquetPushDecoderBuilder::new_with_metadata(metadata.clone())
        .with_row_selection(selection)
        .with_row_selection_policy(policy)
        .with_batch_size(batch_size)
        .build()?;
    let mut batches = vec![];
    loop {
        match decoder.try_decode()? {
            DecodeResult::NeedsData(ranges) => {
                let data = ranges
                    .iter()
                    .map(|r| file.slice(r.start as usize..r.end as usize))
                    .collect();
                decoder.push_ranges(ranges, data)?;
            }
            DecodeResult::Data(batch) => batches.push(batch),
            DecodeResult::Finished => return Ok(batches),
        }
    }
}

#[test]
fn test_offset_index() {
    let metadata = metadata(&Bytes::from_static(FILE));
    let page_index = metadata.metadata().page_index().unwrap();
    let first_rows = |row_group| {
        let locations = page_index.page_locations(row_group, 0).unwrap();
        locations
            .iter()
            .map(|page| page.first_row_index)
            .collect::<Vec<_>>()
    };
    assert_eq!(first_rows(0), [0, 3, 6, 6]);
    assert_eq!(first_rows(1), [0, 0]);
}

#[test]
fn test_every_row_selection() {
    let file = Bytes::from_static(FILE);
    let metadata = metadata(&file);
    let batches = ParquetRecordBatchReaderBuilder::try_new(file.clone())
        .unwrap()
        .build()
        .unwrap()
        .collect::<std::result::Result<Vec<_>, _>>()
        .unwrap();
    let all_rows = concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(all_rows.num_rows(), 8);

    for bits in 0..1u32 << 8 {
        let mask = BooleanArray::from_iter((0..8).map(|row| Some(bits & (1 << row) != 0)));
        let expected = filter_record_batch(&all_rows, &mask).unwrap();
        let selectors: Vec<_> = mask
            .iter()
            .map(|selected| match selected {
                Some(true) => RowSelector::select(1),
                _ => RowSelector::skip(1),
            })
            .collect();
        let selections = [
            RowSelection::from(selectors),
            RowSelection::from_boolean_buffer(mask.values().clone()),
        ];
        for selection in selections {
            for policy in [RowSelectionPolicy::Selectors, RowSelectionPolicy::Mask] {
                for batch_size in [1, 3, 1024] {
                    let batches = read(&file, &metadata, selection.clone(), policy, batch_size)
                        .unwrap_or_else(|e| {
                            panic!("{selection:?}, {policy:?}, batch size {batch_size}: {e}")
                        });
                    let actual = concat_batches(&all_rows.schema(), &batches).unwrap();
                    assert_eq!(
                        actual, expected,
                        "{selection:?}, {policy:?}, batch size {batch_size}"
                    );
                }
            }
        }
    }
}
