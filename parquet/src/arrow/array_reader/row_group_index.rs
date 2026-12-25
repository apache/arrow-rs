// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::arrow::array_reader::ArrayReader;
use crate::errors::{ParquetError, Result};
use crate::file::metadata::{ParquetMetaData, RowGroupMetaData};
use arrow_array::{ArrayRef, Int64Array};
use arrow_schema::DataType;
use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

pub(crate) struct RowGroupIndexReader {
    buffered_indices: Vec<i64>,
    state: ReaderState,
}

enum ReaderState {
    // fast path: single row group with constant index value
    SingleRowGroup {
        index: i64,
        remaining_rows: usize,
    },
    // general path: multiple row groups stored as (row_group_index, remaining_rows) runs
    MultipleRowGroups {
        remaining_row_groups: VecDeque<(i64, usize)>,
    },
}

impl RowGroupIndexReader {
    pub(crate) fn try_new<'a>(
        parquet_metadata: &'a ParquetMetaData,
        row_groups: impl Iterator<Item = &'a RowGroupMetaData>,
    ) -> Result<Self> {
        let row_groups: Vec<_> = row_groups.collect();

        if row_groups.is_empty() {
            return Ok(Self {
                buffered_indices: Vec::new(),
                state: ReaderState::MultipleRowGroups {
                    remaining_row_groups: VecDeque::new(),
                },
            });
        }

        // optimize for single row group case
        if row_groups.len() == 1 {
            let rg = row_groups[0];
            let ordinal = rg.ordinal().ok_or_else(|| {
                ParquetError::General(
                    "Row group missing ordinal field, required to compute row group indices"
                        .to_string(),
                )
            })?;

            // find the row group index by a linear scan through metadata
            // this is O(n) but only done once, avoiding HashMap allocation
            let index = parquet_metadata
                .row_groups()
                .iter()
                .enumerate()
                .find_map(|(idx, metadata_rg)| {
                    if metadata_rg.ordinal() == Some(ordinal) {
                        Some(idx as i64)
                    } else {
                        None
                    }
                })
                .ok_or_else(|| {
                    ParquetError::General(format!(
                        "Row group with ordinal {ordinal} not found in metadata"
                    ))
                })?;

            return Ok(Self {
                buffered_indices: Vec::new(),
                state: ReaderState::SingleRowGroup {
                    index,
                    remaining_rows: rg.num_rows() as usize,
                },
            });
        }

        // general path: many row groups
        // builds a mapping from ordinal to row group index
        // this is O(n) where n is the total number of row groups in the file
        let ordinal_to_index: HashMap<i32, i64> =
            HashMap::from_iter(parquet_metadata.row_groups().iter().enumerate().filter_map(
                |(row_group_index, rg)| {
                    rg.ordinal()
                        .map(|ordinal| (ordinal, row_group_index as i64))
                },
            ));

        // build (row_group_index, num_rows) runs in the order specified by the row_groups iterator
        // this is O(m) where m is the number of selected row groups
        let mut remaining_row_groups = VecDeque::with_capacity(row_groups.len());
        for rg in &row_groups {
            let ordinal = rg.ordinal().ok_or_else(|| {
                ParquetError::General(
                    "Row group missing ordinal field, required to compute row group indices"
                        .to_string(),
                )
            })?;

            let row_group_index = *ordinal_to_index.get(&ordinal).ok_or_else(|| {
                ParquetError::General(format!(
                    "Row group with ordinal {ordinal} not found in metadata"
                ))
            })?;

            let num_rows = rg.num_rows() as usize;
            if num_rows > 0 {
                remaining_row_groups.push_back((row_group_index, num_rows));
            }
        }

        Ok(Self {
            buffered_indices: Vec::new(),
            state: ReaderState::MultipleRowGroups {
                remaining_row_groups,
            },
        })
    }
}

impl ArrayReader for RowGroupIndexReader {
    fn read_records(&mut self, batch_size: usize) -> Result<usize> {
        match &mut self.state {
            ReaderState::SingleRowGroup {
                index,
                remaining_rows,
            } => {
                let num_to_read = batch_size.min(*remaining_rows);
                self.buffered_indices
                    .resize(self.buffered_indices.len() + num_to_read, *index);
                *remaining_rows -= num_to_read;
                Ok(num_to_read)
            }
            ReaderState::MultipleRowGroups {
                remaining_row_groups,
            } => {
                if batch_size == 0 || remaining_row_groups.is_empty() {
                    return Ok(0);
                }

                let mut to_read = 0usize;
                for &(_, rg_remaining) in remaining_row_groups.iter() {
                    to_read = to_read.saturating_add(rg_remaining).min(batch_size);
                    if to_read == batch_size {
                        break;
                    }
                }
                self.buffered_indices.reserve(to_read);

                let mut remaining = to_read;
                while remaining > 0 {
                    let Some((index, rg_remaining)) = remaining_row_groups.front_mut() else {
                        break;
                    };
                    let take = remaining.min(*rg_remaining);
                    let index = *index;
                    if take == *rg_remaining {
                        remaining_row_groups.pop_front();
                    } else {
                        *rg_remaining -= take;
                    }
                    self.buffered_indices
                        .resize(self.buffered_indices.len() + take, index);
                    remaining -= take;
                }
                Ok(to_read - remaining)
            }
        }
    }

    fn skip_records(&mut self, num_records: usize) -> Result<usize> {
        match &mut self.state {
            ReaderState::SingleRowGroup { remaining_rows, .. } => {
                let num_to_skip = num_records.min(*remaining_rows);
                *remaining_rows -= num_to_skip;
                Ok(num_to_skip)
            }
            ReaderState::MultipleRowGroups {
                remaining_row_groups,
            } => {
                let mut remaining = num_records;
                while remaining > 0 {
                    let Some((_, rg_remaining)) = remaining_row_groups.front_mut() else {
                        break;
                    };
                    if *rg_remaining <= remaining {
                        remaining -= *rg_remaining;
                        remaining_row_groups.pop_front();
                    } else {
                        *rg_remaining -= remaining;
                        remaining = 0;
                    }
                }
                Ok(num_records - remaining)
            }
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_data_type(&self) -> &DataType {
        &DataType::Int64
    }

    fn consume_batch(&mut self) -> Result<ArrayRef> {
        Ok(Arc::new(Int64Array::from(std::mem::take(
            &mut self.buffered_indices,
        ))))
    }

    fn get_def_levels(&self) -> Option<&[i16]> {
        None
    }

    fn get_rep_levels(&self) -> Option<&[i16]> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::basic::Type as PhysicalType;
    use crate::file::metadata::{
        ColumnChunkMetaData, FileMetaData, ParquetMetaData, RowGroupMetaData,
    };
    use crate::schema::types::{SchemaDescriptor, Type as SchemaType};
    use std::sync::Arc;

    fn create_test_schema() -> Arc<SchemaDescriptor> {
        let schema = SchemaType::group_type_builder("schema")
            .with_fields(vec![Arc::new(
                SchemaType::primitive_type_builder("test_col", PhysicalType::INT32)
                    .build()
                    .unwrap(),
            )])
            .build()
            .unwrap();
        Arc::new(SchemaDescriptor::new(Arc::new(schema)))
    }

    fn create_test_parquet_metadata(row_groups: Vec<(i32, i64)>) -> ParquetMetaData {
        let schema_descr = create_test_schema();

        let mut row_group_metas = vec![];
        for (ordinal, num_rows) in row_groups {
            let columns: Vec<_> = schema_descr
                .columns()
                .iter()
                .map(|col| ColumnChunkMetaData::builder(col.clone()).build().unwrap())
                .collect();

            let row_group = RowGroupMetaData::builder(schema_descr.clone())
                .set_num_rows(num_rows)
                .set_ordinal(ordinal)
                .set_total_byte_size(100)
                .set_column_metadata(columns)
                .build()
                .unwrap();
            row_group_metas.push(row_group);
        }

        let total_rows: i64 = row_group_metas.iter().map(|rg| rg.num_rows()).sum();
        let file_metadata = FileMetaData::new(1, total_rows, None, None, schema_descr, None);

        ParquetMetaData::new(file_metadata, row_group_metas)
    }

    #[test]
    fn test_row_group_index_reader_basic() {
        // create metadata with 3 row groups, each with varying number of rows
        let metadata = create_test_parquet_metadata(vec![
            (0, 2), // rg: 0, ordinal: 0, 2 rows
            (1, 3), // rg: 1, ordinal: 1, 3 rows
            (2, 1), // rg: 2, ordinal: 2, 1 row
        ]);

        let selected_row_groups: Vec<_> = metadata.row_groups().iter().collect();

        let mut reader =
            RowGroupIndexReader::try_new(&metadata, selected_row_groups.into_iter()).unwrap();

        // 2 rows + 3 rows + 1 row
        let num_read = reader.read_records(6).unwrap();
        assert_eq!(num_read, 6);

        let array = reader.consume_batch().unwrap();
        let indices = array.as_any().downcast_ref::<Int64Array>().unwrap();

        let actual: Vec<i64> = indices.iter().map(|v| v.unwrap()).collect();
        assert_eq!(actual, [0, 0, 1, 1, 1, 2],);
    }

    #[test]
    fn test_row_group_index_reader_reverse_order() {
        // create metadata with 3 row groups, each rg has 2 rows
        let metadata = create_test_parquet_metadata(vec![(0, 2), (1, 2), (2, 2)]);

        // select only rgs with ordinals 2 and 0 (in that order)
        // means select row group 2 first, then row group 0, skipping row group 1
        let selected_row_groups: Vec<_> =
            vec![&metadata.row_groups()[2], &metadata.row_groups()[0]];

        let mut reader =
            RowGroupIndexReader::try_new(&metadata, selected_row_groups.into_iter()).unwrap();

        let num_read = reader.read_records(6).unwrap();
        // 2 rgs * 2 rows each
        assert_eq!(num_read, 4);

        let array = reader.consume_batch().unwrap();
        let indices = array.as_any().downcast_ref::<Int64Array>().unwrap();

        let actual: Vec<i64> = indices.iter().map(|v| v.unwrap()).collect();

        assert_eq!(actual, [2, 2, 0, 0],);
    }

    #[test]
    fn test_row_group_index_reader_skip_records() {
        // rg 0: 3 rows, rg 1: 4 rows, rg 2: 2 rows
        // [0, 0, 0, 1, 1, 1, 1, 2, 2]
        let metadata = create_test_parquet_metadata(vec![(0, 3), (1, 4), (2, 2)]);

        let selected_row_groups = metadata.row_groups().iter().collect::<Vec<_>>();

        let mut reader =
            RowGroupIndexReader::try_new(&metadata, selected_row_groups.into_iter()).unwrap();

        // skip first 5 rows
        // [0, 0, 0, 1, 1, 1, 1, 2, 2]
        // |---- skip ---|
        let num_skipped = reader.skip_records(5).unwrap();
        assert_eq!(num_skipped, 5);

        let num_read = reader.read_records(10).unwrap();
        assert_eq!(num_read, 4);

        let array = reader.consume_batch().unwrap();
        let indices = array.as_any().downcast_ref::<Int64Array>().unwrap();

        let actual = indices.iter().map(|v| v.unwrap()).collect::<Vec<i64>>();
        assert_eq!(actual, [1, 1, 2, 2]);
    }

    #[test]
    fn test_row_group_index_reader_single_row_group() {
        // 3 row groups
        let metadata = create_test_parquet_metadata(vec![(0, 2), (1, 3), (2, 5)]);

        // select last row group [2, 2, 2, 2, 2]
        let selected_row_groups = [&metadata.row_groups()[2]];

        let mut reader =
            RowGroupIndexReader::try_new(&metadata, selected_row_groups.into_iter()).unwrap();

        assert!(matches!(
            reader.state,
            ReaderState::SingleRowGroup { index: 2, .. }
        ));

        let num_read = reader.read_records(10).unwrap();
        assert_eq!(num_read, 5);

        let array = reader.consume_batch().unwrap();
        let indices = array.as_any().downcast_ref::<Int64Array>().unwrap();

        let actual: Vec<i64> = indices.iter().map(|v| v.unwrap()).collect();
        assert_eq!(actual, [2, 2, 2, 2, 2]);
    }

    #[test]
    fn test_row_group_index_reader_single_row_group_with_skip() {
        let metadata = create_test_parquet_metadata(vec![(0, 10), (1, 10), (2, 10)]);

        // second row group (index 1, ordinal 1 with 10 rows)
        let selected_row_groups = vec![&metadata.row_groups()[1]];

        let mut reader =
            RowGroupIndexReader::try_new(&metadata, selected_row_groups.into_iter()).unwrap();

        assert!(matches!(
            reader.state,
            ReaderState::SingleRowGroup { index: 1, .. }
        ));

        // skip first 3 rows
        let num_skipped = reader.skip_records(3).unwrap();
        assert_eq!(num_skipped, 3);

        // read next 5 rows
        let num_read = reader.read_records(5).unwrap();
        assert_eq!(num_read, 5);

        let array = reader.consume_batch().unwrap();
        let indices = array.as_any().downcast_ref::<Int64Array>().unwrap();

        let actual: Vec<i64> = indices.iter().map(|v| v.unwrap()).collect();
        assert_eq!(actual, [1, 1, 1, 1, 1]);

        if let ReaderState::SingleRowGroup { remaining_rows, .. } = reader.state {
            assert_eq!(remaining_rows, 2);
        } else {
            panic!("Expected SingleRowGroup state");
        }
    }

    fn consume_values(reader: &mut RowGroupIndexReader) -> Vec<i64> {
        let array = reader.consume_batch().unwrap();
        array
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    #[test]
    fn test_row_group_index_reader_empty_selection() {
        let metadata = create_test_parquet_metadata(vec![(0, 5), (1, 5)]);
        let mut reader = RowGroupIndexReader::try_new(&metadata, std::iter::empty()).unwrap();

        assert_eq!(reader.skip_records(0).unwrap(), 0);
        assert_eq!(reader.skip_records(10).unwrap(), 0);
        assert_eq!(reader.skip_records(usize::MAX).unwrap(), 0);
        assert_eq!(reader.read_records(0).unwrap(), 0);
        assert_eq!(reader.read_records(10).unwrap(), 0);
        assert_eq!(reader.read_records(usize::MAX).unwrap(), 0);
        assert!(consume_values(&mut reader).is_empty());
    }

    #[test]
    fn test_row_group_index_reader_zero_row_groups() {
        let metadata =
            create_test_parquet_metadata(vec![(0, 0), (1, 2), (2, 0), (3, 0), (4, 3), (5, 0)]);
        let selected: Vec<_> = metadata.row_groups().iter().collect();

        let mut reader = RowGroupIndexReader::try_new(&metadata, selected.iter().copied()).unwrap();
        assert_eq!(reader.skip_records(1).unwrap(), 1);
        assert_eq!(reader.read_records(10).unwrap(), 4);
        assert_eq!(consume_values(&mut reader), vec![1, 4, 4, 4]);
        assert_eq!(reader.skip_records(5).unwrap(), 0);
        assert_eq!(reader.read_records(5).unwrap(), 0);

        // All zero-row groups
        let empty_rgs = create_test_parquet_metadata(vec![(0, 0), (1, 0)]);
        let selected_empty: Vec<_> = empty_rgs.row_groups().iter().collect();
        let mut reader =
            RowGroupIndexReader::try_new(&empty_rgs, selected_empty.into_iter()).unwrap();
        assert_eq!(reader.skip_records(5).unwrap(), 0);
        assert_eq!(reader.read_records(5).unwrap(), 0);
        assert!(consume_values(&mut reader).is_empty());
    }

    #[test]
    fn test_row_group_index_reader_zero_row_group_missing_ordinal_errors() {
        let schema_descr = create_test_schema();
        let make_rg = |ordinal: Option<i32>, num_rows: i64| {
            let columns: Vec<_> = schema_descr
                .columns()
                .iter()
                .map(|col| ColumnChunkMetaData::builder(col.clone()).build().unwrap())
                .collect();
            let mut builder = RowGroupMetaData::builder(schema_descr.clone())
                .set_num_rows(num_rows)
                .set_total_byte_size(100)
                .set_column_metadata(columns);
            if let Some(ord) = ordinal {
                builder = builder.set_ordinal(ord);
            }
            builder.build().unwrap()
        };

        let row_groups = vec![make_rg(Some(0), 2), make_rg(None, 0)];
        let file_metadata = FileMetaData::new(1, 2, None, None, schema_descr, None);
        let metadata = ParquetMetaData::new(file_metadata, row_groups);

        let selected: Vec<_> = metadata.row_groups().iter().collect();
        assert!(RowGroupIndexReader::try_new(&metadata, selected.into_iter()).is_err());
    }

    #[test]
    fn test_row_group_index_reader_huge_skip() {
        let metadata = create_test_parquet_metadata(vec![(0, 10_000_000), (1, 10_000_000), (2, 5)]);
        let selected: Vec<_> = metadata.row_groups().iter().collect();

        // Exact boundary skip, partial skip into second row group, then read across boundary
        let mut reader = RowGroupIndexReader::try_new(&metadata, selected.iter().copied()).unwrap();
        assert_eq!(reader.skip_records(0).unwrap(), 0);
        assert_eq!(reader.read_records(0).unwrap(), 0);
        assert_eq!(reader.skip_records(10_000_000).unwrap(), 10_000_000);
        assert_eq!(reader.skip_records(9_999_998).unwrap(), 9_999_998);
        assert_eq!(reader.read_records(10).unwrap(), 7);
        assert_eq!(consume_values(&mut reader), vec![1, 1, 2, 2, 2, 2, 2]);
        assert_eq!(reader.skip_records(usize::MAX).unwrap(), 0);
        assert_eq!(reader.read_records(usize::MAX).unwrap(), 0);

        // Skipping usize::MAX skips all remaining rows without overflowing
        let mut reader = RowGroupIndexReader::try_new(&metadata, selected.into_iter()).unwrap();
        assert_eq!(reader.skip_records(usize::MAX).unwrap(), 20_000_005);
        assert_eq!(reader.read_records(1).unwrap(), 0);
    }

    #[test]
    fn test_row_group_index_reader_interleaved_read_skip_and_consume() {
        // [0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 3, 3]
        let metadata = create_test_parquet_metadata(vec![(0, 3), (1, 4), (2, 2), (3, 3)]);
        let selected: Vec<_> = metadata.row_groups().iter().collect();
        let mut reader = RowGroupIndexReader::try_new(&metadata, selected.into_iter()).unwrap();

        // Read 2 -> buffers [0, 0]
        assert_eq!(reader.read_records(2).unwrap(), 2);
        // Skip 2 while buffer is non-empty -> skips [0, 1], buffer still [0, 0]
        assert_eq!(reader.skip_records(2).unwrap(), 2);
        // Read 4 -> buffers [1, 1, 1, 2]
        assert_eq!(reader.read_records(4).unwrap(), 4);
        assert_eq!(consume_values(&mut reader), vec![0, 0, 1, 1, 1, 2]);

        // Skip 2 -> skips [2, 3]
        assert_eq!(reader.skip_records(2).unwrap(), 2);
        // Read usize::MAX -> reads remaining [3, 3] without over-allocating
        assert_eq!(reader.read_records(usize::MAX).unwrap(), 2);
        assert_eq!(consume_values(&mut reader), vec![3, 3]);
        // Subsequent consume_batch returns empty
        assert!(consume_values(&mut reader).is_empty());
    }

    #[test]
    fn test_row_group_index_reader_equivalence_with_flatten_repeat_n() {
        struct ReferenceReader {
            buffered: Vec<i64>,
            remaining: std::iter::Flatten<std::vec::IntoIter<std::iter::RepeatN<i64>>>,
        }

        impl ReferenceReader {
            fn new(runs: &[(i64, usize)]) -> Self {
                let iters: Vec<_> = runs
                    .iter()
                    .map(|&(idx, count)| std::iter::repeat_n(idx, count))
                    .collect();
                Self {
                    buffered: Vec::new(),
                    remaining: iters.into_iter().flatten(),
                }
            }

            fn read_records(&mut self, batch_size: usize) -> usize {
                let start = self.buffered.len();
                self.buffered
                    .extend(self.remaining.by_ref().take(batch_size));
                self.buffered.len() - start
            }

            fn skip_records(&mut self, num_records: usize) -> usize {
                self.remaining.by_ref().take(num_records).count()
            }

            fn consume_batch(&mut self) -> Vec<i64> {
                std::mem::take(&mut self.buffered)
            }
        }

        enum Op {
            Read(usize),
            Skip(usize),
            Consume,
        }

        let layouts = [
            (vec![(0, 3), (1, 4), (2, 2)], vec![]),
            (vec![(0, 5)], vec![0]),
            (vec![(0, 0)], vec![0]),
            (
                vec![(0, 0), (1, 3), (2, 0), (3, 5), (4, 0)],
                vec![0, 1, 2, 3, 4],
            ),
            (vec![(0, 4), (1, 2), (2, 6), (3, 1)], vec![3, 0, 2, 1]),
            (vec![(0, 2), (1, 3)], vec![1, 1, 0]),
        ];

        let op_sequences: Vec<Vec<Op>> = vec![
            vec![
                Op::Read(0),
                Op::Skip(0),
                Op::Read(1),
                Op::Skip(2),
                Op::Read(3),
                Op::Consume,
                Op::Skip(1),
                Op::Read(100),
                Op::Consume,
                Op::Skip(usize::MAX),
                Op::Read(usize::MAX),
                Op::Consume,
            ],
            vec![
                Op::Skip(4),
                Op::Read(2),
                Op::Read(2),
                Op::Skip(1),
                Op::Read(5),
                Op::Consume,
                Op::Consume,
            ],
            vec![Op::Skip(usize::MAX), Op::Read(5), Op::Consume],
            vec![Op::Read(usize::MAX), Op::Consume, Op::Skip(1)],
        ];

        for (rg_specs, selection) in layouts {
            let metadata = create_test_parquet_metadata(rg_specs);
            let selected: Vec<_> = selection
                .iter()
                .map(|&idx| &metadata.row_groups()[idx])
                .collect();
            let runs: Vec<(i64, usize)> = selection
                .iter()
                .map(|&idx| (idx as i64, metadata.row_groups()[idx].num_rows() as usize))
                .collect();

            for ops in &op_sequences {
                let mut reader =
                    RowGroupIndexReader::try_new(&metadata, selected.iter().copied()).unwrap();
                let mut reference = ReferenceReader::new(&runs);

                for op in ops {
                    match *op {
                        Op::Read(n) => {
                            assert_eq!(reader.read_records(n).unwrap(), reference.read_records(n));
                        }
                        Op::Skip(n) => {
                            assert_eq!(reader.skip_records(n).unwrap(), reference.skip_records(n));
                        }
                        Op::Consume => {
                            assert_eq!(consume_values(&mut reader), reference.consume_batch());
                        }
                    }
                }
            }
        }
    }
}
