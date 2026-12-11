// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use crate::arrow::array_reader::ArrayReader;
use crate::arrow::record_reader::definition_levels::build_filtered_validity_bitmap;
use crate::errors::ParquetError;
use crate::errors::Result;
use arrow_array::FixedSizeListArray;
use arrow_array::{Array, ArrayRef, builder::BooleanBufferBuilder, new_empty_array};
use arrow_data::{ArrayData, transform::MutableArrayData};
use arrow_schema::DataType as ArrowType;

/// Implementation of fixed-size list array reader.
pub struct FixedSizeListArrayReader {
    item_reader: Box<dyn ArrayReader>,
    /// The number of child items in each row of the list array
    fixed_size: usize,
    data_type: ArrowType,
    /// The definition level at which this list is not null
    def_level: i16,
    /// The repetition level that corresponds to a new value in this array
    rep_level: i16,
    /// If the list is nullable
    nullable: bool,
    /// When set, this reader is a child of another list and should
    /// exclude entries where def < threshold from its output.
    parent_threshold: Option<i16>,
}

impl FixedSizeListArrayReader {
    /// Construct fixed-size list array reader.
    ///
    /// The child reader must already be constructed with a padding
    /// threshold of `def_level`. `parent_threshold` is set when this
    /// reader is itself a child of another list.
    pub fn new(
        item_reader: Box<dyn ArrayReader>,
        fixed_size: usize,
        data_type: ArrowType,
        def_level: i16,
        rep_level: i16,
        nullable: bool,
        parent_threshold: Option<i16>,
    ) -> Self {
        Self {
            item_reader,
            fixed_size,
            data_type,
            def_level,
            rep_level,
            nullable,
            parent_threshold,
        }
    }
}

impl ArrayReader for FixedSizeListArrayReader {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn get_data_type(&self) -> &ArrowType {
        &self.data_type
    }

    fn read_records(&mut self, batch_size: usize) -> Result<usize> {
        let size = self.item_reader.read_records(batch_size)?;
        Ok(size)
    }

    /// Consume batch. The compact child array contains entries only for
    /// items within non-null fixed-size lists. Null lists get `fixed_size`
    /// null entries inserted via MutableArrayData. When all lists are
    /// non-null the compact child is used directly without any copying.
    fn consume_batch(&mut self) -> Result<ArrayRef> {
        let child_array = self.item_reader.consume_batch()?;

        let def_levels = self
            .get_def_levels()
            .ok_or_else(|| general_err!("item_reader def levels are None"))?;
        let rep_levels = self
            .get_rep_levels()
            .ok_or_else(|| general_err!("item_reader rep levels are None"))?;

        if def_levels.is_empty() {
            return Ok(new_empty_array(&self.data_type));
        }

        if rep_levels[0] != 0 {
            return Err(general_err!("first repetition level of batch must be 0"));
        }

        // Single pass: collect the def level at each list boundary and
        // validate that each non-null row contains exactly fixed_size items.
        let mut boundary_defs: Vec<i16> = Vec::with_capacity(def_levels.len());
        let mut current_row_len = None;
        for (&d, &r) in def_levels.iter().zip(rep_levels) {
            if let Some(threshold) = self.parent_threshold
                && d < threshold
            {
                continue;
            }
            if r < self.rep_level {
                if let Some(row_len) = current_row_len.take().filter(|&len| len != self.fixed_size)
                {
                    return Err(general_err!(
                        "Encountered misaligned row with length {} (expected length {})",
                        row_len,
                        self.fixed_size
                    ));
                }

                boundary_defs.push(d);
                // At d == self.def_level - 1 the list is empty, not null: validate
                // its zero length rather than silently padding it to fixed_size.
                // Lower levels represent null lists or absent ancestors.
                current_row_len =
                    (d + 1 >= self.def_level).then_some(usize::from(d >= self.def_level));
            } else if r == self.rep_level {
                if let Some(row_len) = current_row_len.as_mut() {
                    *row_len += 1;
                }
            } else if d < self.def_level {
                return Err(general_err!(
                    "Encountered repetition level too large for definition level"
                ));
            }
        }

        if let Some(row_len) = current_row_len.filter(|&len| len != self.fixed_size) {
            return Err(general_err!(
                "Encountered misaligned row with length {} (expected length {})",
                row_len,
                self.fixed_size
            ));
        }

        let list_len = boundary_defs.len();
        let items_count = boundary_defs
            .iter()
            .filter(|&&d| d >= self.def_level)
            .count();
        let expected_items = items_count
            .checked_mul(self.fixed_size)
            .ok_or_else(|| general_err!("Fixed-size list child length overflow"))?;
        let output_items = list_len
            .checked_mul(self.fixed_size)
            .ok_or_else(|| general_err!("Fixed-size list child length overflow"))?;

        if child_array.len() != expected_items {
            return Err(general_err!(
                "Fixed-size list child mismatch: expected {} entries but got {}",
                expected_items,
                child_array.len()
            ));
        }

        // Build child data. If all lists are non-null, reuse the compact
        // child directly. Otherwise insert fixed_size null blocks.
        let child_data = if items_count == list_len {
            child_array.to_data()
        } else {
            let data = child_array.to_data();
            let mut builder = MutableArrayData::try_new(vec![&data], true, output_items)
                .map_err(|e| general_err!("{}", e))?;
            let mut src_idx = 0;
            for &d in &boundary_defs {
                if d >= self.def_level {
                    builder
                        .try_extend(0, src_idx, src_idx + self.fixed_size)
                        .map_err(|e| general_err!("{}", e))?;
                    src_idx += self.fixed_size;
                } else {
                    builder
                        .try_extend_nulls(self.fixed_size)
                        .map_err(|e| general_err!("{}", e))?;
                }
            }
            builder.freeze()
        };

        debug_assert_eq!(child_data.len(), output_items);

        let mut list_builder = ArrayData::builder(self.get_data_type().clone())
            .len(list_len)
            .add_child_data(child_data);

        // A required list still needs a validity bitmap when an ancestor is null for
        // some rows: those rows hold `fixed_size` null items, which a required item field
        // allows only where the list itself is null. The ancestor masks the list's nulls.
        if self.nullable || items_count != list_len {
            let mut validity = BooleanBufferBuilder::new(list_len);
            build_filtered_validity_bitmap(
                &boundary_defs,
                None,
                None,
                self.def_level - 1,
                &mut validity,
            );
            list_builder = list_builder.null_bit_buffer(Some(validity.into()));
        }

        // SAFETY: the child holds `fixed_size` values for every list, including null lists,
        // and the null bitmap has one bit per list
        let list_data = unsafe { list_builder.build_unchecked() };
        Ok(Arc::new(FixedSizeListArray::from(list_data)))
    }

    fn skip_records(&mut self, num_records: usize) -> Result<usize> {
        self.item_reader.skip_records(num_records)
    }

    fn get_def_levels(&self) -> Option<&[i16]> {
        self.item_reader.get_def_levels()
    }

    fn get_rep_levels(&self) -> Option<&[i16]> {
        self.item_reader.get_rep_levels()
    }

    fn max_def_level(&self) -> i16 {
        self.def_level
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow::{
        ArrowWriter,
        array_reader::{ListArrayReader, test_util::make_int32_page_reader},
        arrow_reader::{ArrowReaderBuilder, ArrowReaderOptions, ParquetRecordBatchReader},
    };
    use arrow::datatypes::{Field, Fields, Int32Type, UInt32Type};
    use arrow_array::{
        FixedSizeListArray, Int32Array, ListArray, PrimitiveArray, RecordBatch, StructArray,
        UInt32Array,
        builder::{FixedSizeListBuilder, Int32Builder, ListBuilder},
        cast::AsArray,
    };
    use arrow_buffer::{Buffer, NullBuffer};
    use arrow_data::ArrayDataBuilder;
    use arrow_schema::Schema;
    use bytes::Bytes;

    #[test]
    fn test_nullable_list() {
        // [null, [1, null, 2], null, [3, 4, 5], [null, null, null]]
        let expected = FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
            vec![
                None,
                Some([Some(1), None, Some(2)]),
                None,
                Some([Some(3), Some(4), Some(5)]),
                Some([None, None, None]),
            ],
            3,
        );

        let item_array_reader = make_int32_page_reader(
            &[1, 2, 3, 4, 5],
            &[0, 3, 2, 3, 0, 3, 3, 3, 2, 2, 2],
            &[0, 0, 1, 1, 0, 0, 1, 1, 0, 1, 1],
            3,
            1,
            Some(2),
        );

        let mut list_array_reader = FixedSizeListArrayReader::new(
            item_array_reader,
            3,
            ArrowType::FixedSizeList(Arc::new(Field::new_list_field(ArrowType::Int32, true)), 3),
            2,
            1,
            true,
            None,
        );
        let actual = list_array_reader.next_batch(1024).unwrap();
        let actual = actual
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert_eq!(&expected, actual)
    }

    #[test]
    fn test_required_list() {
        // [[1, null], [2, 3], [null, null], [4, 5]]
        let expected = FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
            vec![
                Some([Some(1), None]),
                Some([Some(2), Some(3)]),
                Some([None, None]),
                Some([Some(4), Some(5)]),
            ],
            2,
        );

        let item_array_reader = make_int32_page_reader(
            &[1, 2, 3, 4, 5],
            &[2, 1, 2, 2, 1, 1, 2, 2],
            &[0, 1, 0, 1, 0, 1, 0, 1],
            2,
            1,
            Some(1),
        );

        let mut list_array_reader = FixedSizeListArrayReader::new(
            item_array_reader,
            2,
            ArrowType::FixedSizeList(Arc::new(Field::new_list_field(ArrowType::Int32, true)), 2),
            1,
            1,
            false,
            None,
        );
        let actual = list_array_reader.next_batch(1024).unwrap();
        let actual = actual
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert_eq!(&expected, actual)
    }

    #[test]
    fn test_misaligned_rows_error() {
        // Two rows with fixed_size == 2 are encoded with row lengths 1 and 3.
        // The total child count is still 4, so aggregate count validation alone
        // would silently repartition the values into two valid-looking rows.
        let item_array_reader =
            make_int32_page_reader(&[1, 2, 3, 4], &[2, 2, 2, 2], &[0, 0, 1, 1], 2, 1, Some(1));

        let mut list_array_reader = FixedSizeListArrayReader::new(
            item_array_reader,
            2,
            ArrowType::FixedSizeList(Arc::new(Field::new_list_field(ArrowType::Int32, true)), 2),
            1,
            1,
            false,
            None,
        );

        let err = list_array_reader.next_batch(1024).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Parquet error: Encountered misaligned row with length 1 (expected length 2)"
        );
    }

    #[test]
    fn required_list_under_null_parent_masks_padding() {
        // The required list is absent when its optional parent struct is null.
        let item_reader = make_int32_page_reader(
            &[7, 8, 9, 10],
            &[0, 2, 2, 0, 2, 2],
            &[0, 0, 1, 0, 0, 1],
            2,
            1,
            Some(1),
        );
        let field = Arc::new(Field::new("element", ArrowType::Int32, false));
        let mut reader = FixedSizeListArrayReader::new(
            item_reader,
            2,
            ArrowType::FixedSizeList(field.clone(), 2),
            2,
            1,
            false,
            None,
        );
        let actual = reader.next_batch(4).unwrap();
        let actual = actual.as_fixed_size_list();
        // Reconstruct through the validating constructor: unmasked null child
        // padding makes downstream kernels such as concat reject the array.
        let validated = FixedSizeListArray::try_new(
            field.clone(),
            2,
            actual.values().clone(),
            actual.nulls().cloned(),
        )
        .unwrap();
        let expected = FixedSizeListArray::new(
            field,
            2,
            Arc::new(Int32Array::from(vec![
                None,
                None,
                Some(7),
                Some(8),
                None,
                None,
                Some(9),
                Some(10),
            ])),
            Some(NullBuffer::from(vec![false, true, false, true])),
        );
        assert_eq!(validated, expected);
    }

    #[test]
    fn empty_non_null_list_rejects_positive_fixed_size() {
        let item_reader = make_int32_page_reader(&[], &[1], &[0], 2, 1, Some(1));
        let mut reader = FixedSizeListArrayReader::new(
            item_reader,
            2,
            ArrowType::FixedSizeList(Arc::new(Field::new("element", ArrowType::Int32, false)), 2),
            2,
            1,
            true,
            None,
        );
        let error = reader.next_batch(1).unwrap_err();
        assert!(error.to_string().contains("length 0 (expected length 2)"));
    }

    #[test]
    fn test_nested_list() {
        // [
        //   null,
        //   [[1, 2]],
        //   [[null, 3]],
        //   null,
        //   [[4, 5]],
        //   [[null, null]],
        // ]
        let l2_type =
            ArrowType::FixedSizeList(Arc::new(Field::new_list_field(ArrowType::Int32, true)), 2);
        let l1_type =
            ArrowType::FixedSizeList(Arc::new(Field::new_list_field(l2_type.clone(), false)), 1);

        let array = PrimitiveArray::<Int32Type>::from(vec![
            None,
            None,
            Some(1),
            Some(2),
            None,
            Some(3),
            None,
            None,
            Some(4),
            Some(5),
            None,
            None,
        ]);

        let l2 = ArrayDataBuilder::new(l2_type.clone())
            .len(6)
            .add_child_data(array.into_data())
            .build()
            .unwrap();

        let l1 = ArrayDataBuilder::new(l1_type.clone())
            .len(6)
            .add_child_data(l2)
            .null_bit_buffer(Some(Buffer::from([0b110110])))
            .build()
            .unwrap();

        let expected = FixedSizeListArray::from(l1);

        let item_array_reader = make_int32_page_reader(
            &[1, 2, 3, 4, 5],
            &[0, 5, 5, 4, 5, 0, 5, 5, 4, 4],
            &[0, 0, 2, 0, 2, 0, 0, 2, 0, 2],
            5,
            2,
            Some(4),
        );

        let l2 = FixedSizeListArrayReader::new(item_array_reader, 2, l2_type, 4, 2, false, Some(3));
        let mut l1 = FixedSizeListArrayReader::new(Box::new(l2), 1, l1_type, 3, 1, true, None);

        let expected_1 = expected.slice(0, 2);
        let expected_2 = expected.slice(2, 4);

        let actual = l1.next_batch(2).unwrap();
        assert_eq!(actual.as_ref(), &expected_1);

        let actual = l1.next_batch(1024).unwrap();
        assert_eq!(actual.as_ref(), &expected_2);
    }

    #[test]
    fn test_empty_list() {
        // [null, [], null, []]
        let expected = FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
            vec![None, Some([]), None, Some([])],
            0,
        );

        let item_array_reader =
            make_int32_page_reader(&[], &[0, 1, 0, 1], &[0, 0, 0, 0], 2, 1, Some(2));

        let mut list_array_reader = FixedSizeListArrayReader::new(
            item_array_reader,
            0,
            ArrowType::FixedSizeList(Arc::new(Field::new_list_field(ArrowType::Int32, true)), 0),
            2,
            1,
            true,
            None,
        );
        let actual = list_array_reader.next_batch(1024).unwrap();
        let actual = actual
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert_eq!(&expected, actual)
    }

    #[test]
    fn test_nested_var_list() {
        // [[[1, null, 3], null], [[4], []], [[5, 6], [null, null]], null]
        let mut builder = FixedSizeListBuilder::new(ListBuilder::new(Int32Builder::new()), 2);
        builder.values().append_value([Some(1), None, Some(3)]);
        builder.values().append_null();
        builder.append(true);
        builder.values().append_value([Some(4)]);
        builder.values().append_value([]);
        builder.append(true);
        builder.values().append_value([Some(5), Some(6)]);
        builder.values().append_value([None, None]);
        builder.append(true);
        builder.values().append_null();
        builder.values().append_null();
        builder.append(false);
        let expected = builder.finish();

        let inner_type = ArrowType::List(Arc::new(Field::new_list_field(ArrowType::Int32, true)));
        let list_type =
            ArrowType::FixedSizeList(Arc::new(Field::new_list_field(inner_type.clone(), true)), 2);

        let item_array_reader = make_int32_page_reader(
            &[1, 3, 4, 5, 6],
            &[5, 4, 5, 2, 5, 3, 5, 5, 4, 4, 0],
            &[0, 2, 2, 1, 0, 1, 0, 2, 1, 2, 0],
            5,
            2,
            Some(4),
        );

        let inner_array_reader =
            ListArrayReader::<i32>::new(item_array_reader, inner_type, 4, 2, true, Some(2));

        let mut list_array_reader = FixedSizeListArrayReader::new(
            Box::new(inner_array_reader),
            2,
            list_type,
            2,
            1,
            true,
            None,
        );
        let actual = list_array_reader.next_batch(1024).unwrap();
        let actual = actual
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert_eq!(&expected, actual)
    }

    #[test]
    fn test_read_list_column() {
        // This test writes a Parquet file containing a fixed-length array column and a primitive column,
        // then reads the columns back from the file.

        // [
        //   [1, 2, 3, null],
        //   [5, 6, 7, 8],
        //   null,
        //   [9, null, 11, 12],
        // ]
        let list = FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
            vec![
                Some(vec![Some(1), Some(2), Some(3), None]),
                Some(vec![Some(5), Some(6), Some(7), Some(8)]),
                None,
                Some(vec![Some(9), None, Some(11), Some(12)]),
                Some(vec![None, None, None, None]),
            ],
            4,
        );

        // [null, 2, 3, null, 5]
        let primitive =
            PrimitiveArray::<Int32Type>::from_iter(vec![None, Some(2), Some(3), None, Some(5)]);

        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "list",
                ArrowType::FixedSizeList(
                    Arc::new(Field::new_list_field(ArrowType::Int32, true)),
                    4,
                ),
                true,
            ),
            Field::new("primitive", ArrowType::Int32, true),
        ]));

        // Create record batch with a fixed-length array column and a primitive column
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(list.clone()), Arc::new(primitive.clone())],
        )
        .expect("unable to create record batch");

        // Write record batch to Parquet
        let mut buffer = Vec::with_capacity(1024);
        let mut writer = ArrowWriter::try_new(&mut buffer, schema.clone(), None)
            .expect("unable to create parquet writer");
        writer.write(&batch).expect("unable to write record batch");
        writer.close().expect("unable to close parquet writer");

        // Read record batch from Parquet
        let reader = Bytes::from(buffer);
        let mut batch_reader = ParquetRecordBatchReader::try_new(reader, 1024)
            .expect("unable to create parquet reader");
        let actual = batch_reader
            .next()
            .expect("missing record batch")
            .expect("unable to read record batch");

        // Verify values of both read columns match
        assert_eq!(schema, actual.schema());
        let actual_list = actual
            .column(0)
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .expect("unable to cast array to FixedSizeListArray");
        let actual_primitive = actual.column(1).as_primitive::<Int32Type>();
        assert_eq!(actual_list, &list);
        assert_eq!(actual_primitive, &primitive);
    }

    #[test]
    fn test_read_as_dyn_list() {
        // This test verifies that fixed-size list arrays can be read from Parquet
        // as variable-length list arrays.

        // [
        //   [1, 2, 3, null],
        //   [5, 6, 7, 8],
        //   null,
        //   [9, null, 11, 12],
        // ]
        let list = FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
            vec![
                Some(vec![Some(1), Some(2), Some(3), None]),
                Some(vec![Some(5), Some(6), Some(7), Some(8)]),
                None,
                Some(vec![Some(9), None, Some(11), Some(12)]),
                Some(vec![None, None, None, None]),
            ],
            4,
        );

        let schema = Arc::new(Schema::new(vec![Field::new(
            "list",
            ArrowType::FixedSizeList(Arc::new(Field::new_list_field(ArrowType::Int32, true)), 4),
            true,
        )]));

        // Create record batch with a single fixed-length array column
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(list)]).unwrap();

        // Write record batch to Parquet
        let mut buffer = Vec::with_capacity(1024);
        let mut writer = ArrowWriter::try_new(&mut buffer, schema, None)
            .expect("unable to create parquet writer");
        writer.write(&batch).expect("unable to write record batch");
        writer.close().expect("unable to close parquet writer");

        // Read record batch from Parquet - ignoring arrow metadata
        let reader = Bytes::from(buffer);
        let mut batch_reader = ArrowReaderBuilder::try_new_with_options(
            reader,
            ArrowReaderOptions::new().with_skip_arrow_metadata(true),
        )
        .expect("unable to create reader builder")
        .build()
        .expect("unable to create parquet reader");
        let actual = batch_reader
            .next()
            .expect("missing record batch")
            .expect("unable to read record batch");

        // Verify the read column is a variable length list with values that match the input
        let col = actual.column(0).as_list::<i32>();
        let expected = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), Some(2), Some(3), None]),
            Some(vec![Some(5), Some(6), Some(7), Some(8)]),
            None,
            Some(vec![Some(9), None, Some(11), Some(12)]),
            Some(vec![None, None, None, None]),
        ]);
        assert_eq!(col, &expected);
    }

    #[test]
    fn test_required_list_under_nullable_struct() {
        // A nullable struct holding a required fixed-size list of required items:
        // [{l: [1, 2]}, null, null]. The list has no null of its own, but under the
        // null structs the reader inserts null items, which the required item field
        // only allows when the list masks them.
        let item = Arc::new(Field::new("item", ArrowType::UInt32, false));
        let list_type = ArrowType::FixedSizeList(Arc::clone(&item), 2);
        let fields = Fields::from(vec![Field::new("l", list_type, false)]);
        let list = FixedSizeListArray::new(
            Arc::clone(&item),
            2,
            Arc::new(UInt32Array::from(vec![1, 2, 0, 0, 0, 0])),
            None,
        );
        let structs = StructArray::new(
            fields.clone(),
            vec![Arc::new(list)],
            Some(NullBuffer::from(vec![true, false, false])),
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            ArrowType::Struct(fields),
            true,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(structs)]).unwrap();

        let mut buffer = Vec::with_capacity(1024);
        let mut writer = ArrowWriter::try_new(&mut buffer, schema.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let mut reader = ParquetRecordBatchReader::try_new(Bytes::from(buffer), 1024).unwrap();
        let actual = reader.next().unwrap().unwrap();
        assert_eq!(actual.schema(), schema);

        // What the reader builds passes the checks its constructors make
        actual.column(0).to_data().validate_full().unwrap();
        let read = actual.column(0).as_struct();
        assert_eq!(
            read.logical_nulls(),
            Some(NullBuffer::from(vec![true, false, false]))
        );
        let read_list = read.column(0).as_fixed_size_list();
        // The list is null where the struct is, which masks its null items
        assert_eq!(
            read_list.nulls(),
            Some(&NullBuffer::from(vec![true, false, false]))
        );
        assert_eq!(read_list.values().as_primitive::<UInt32Type>().value(0), 1);
        assert_eq!(read_list.values().as_primitive::<UInt32Type>().value(1), 2);
        FixedSizeListArray::try_new(
            Arc::clone(&item),
            2,
            Arc::clone(read_list.values()),
            read_list.nulls().cloned(),
        )
        .unwrap();

        // and so do the kernels that rebuild it
        let column = actual.column(0).as_ref();
        let taken = arrow_select::take::take(column, &UInt32Array::from(vec![2, 0]), None).unwrap();
        assert_eq!(
            taken.logical_nulls(),
            Some(NullBuffer::from(vec![false, true]))
        );
        arrow_select::concat::concat(&[column, column]).unwrap();
        arrow_select::interleave::interleave(&[column], &[(0, 2), (0, 0)]).unwrap();
    }
}
