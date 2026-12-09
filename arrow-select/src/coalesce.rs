// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`BatchCoalescer`]  concatenates multiple [`RecordBatch`]es after
//! operations such as [`filter`] and [`take`].
//!
//! [`filter`]: crate::filter::filter
//! [`take`]: crate::take::take
use crate::filter::{FilterBuilder, FilterPredicate, FilterSelection};
use crate::interleave::interleave_record_batch;
use crate::take::{
    TakeOptions, check_bounds, take, take_arrays_unchecked, take_bits, take_record_batch,
};
use arrow_array::types::{
    BinaryViewType, GenericBinaryType, GenericStringType, StringViewType, UInt32Type,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array, downcast_primitive, make_array,
};
use arrow_buffer::{NullBuffer, NullBufferBuilder};
use arrow_data::ArrayData;
use arrow_data::transform::MutableArrayData;
use arrow_schema::{ArrowError, DataType, SchemaRef};
use std::collections::VecDeque;
use std::sync::Arc;
// Originally From DataFusion's coalesce module:
// https://github.com/apache/datafusion/blob/9d2f04996604e709ee440b65f41e7b882f50b788/datafusion/physical-plan/src/coalesce/mod.rs#L26-L25

mod boolean;
mod byte;
mod byte_view;
mod dictionary;
mod fixed_size_binary;
mod generic;
mod list;
mod primitive;

use boolean::InProgressBooleanArray;
use byte::InProgressByteArray;
use byte_view::InProgressByteViewArray;
use dictionary::create_in_progress_dictionary;
use fixed_size_binary::InProgressFixedSizeBinaryArray;
use generic::GenericInProgressArray;
use list::InProgressListArray;
use primitive::InProgressPrimitiveArray;

/// Appends the validity bits selected by `indices` to `nulls`.
///
/// # Safety
///
/// `indices` must not contain nulls, and every value must be less than
/// `source_nulls.len()`.
pub(crate) unsafe fn append_gathered_nulls(
    nulls: &mut NullBufferBuilder,
    source_nulls: &NullBuffer,
    indices: &UInt32Array,
) {
    debug_assert!(
        indices
            .values()
            .iter()
            .all(|&idx| (idx as usize) < source_nulls.len()),
        "append_gathered_nulls received out-of-bounds index",
    );
    if source_nulls.null_count() == 0 {
        nulls.append_n_non_nulls(indices.len());
        return;
    }
    let gathered = take_bits::<UInt32Type, false>(source_nulls.inner(), indices);
    nulls.append_buffer(&NullBuffer::new(gathered));
}

fn has_sparse_filter_copy(data_type: &DataType) -> bool {
    data_type.is_primitive()
        || matches!(
            data_type,
            DataType::Boolean
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Binary
                | DataType::LargeBinary
                // Unlike offset-based byte arrays, views can reuse their backing buffers.
                | DataType::Utf8View
                | DataType::BinaryView
                | DataType::List(_)
                | DataType::LargeList(_)
        )
}

/// Maximum selected row fraction for the fused sparse-filter copy path.
///
/// Shared benchmark results show this path helps low-selectivity filters, but
/// can regress once the filter becomes denser. Keep this as a cheap integer
/// threshold on the hot path: `selected_count <= filter_len / 16`.
const SPARSE_FILTER_COPY_MAX_SELECTIVITY_DENOMINATOR: usize = 16;

fn should_use_sparse_filter_copy(filter_len: usize, selected_count: usize) -> bool {
    selected_count <= filter_len / SPARSE_FILTER_COPY_MAX_SELECTIVITY_DENOMINATOR
}

// Variable-width byte arrays only outperform the materialized filter kernel at
// very low selection densities.
const BYTE_ARRAY_DIRECT_COPY_MAX_SELECTIVITY_DENOMINATOR: usize = 1024;

fn should_use_byte_array_direct_copy(filter_len: usize, selected_count: usize) -> bool {
    selected_count <= filter_len / BYTE_ARRAY_DIRECT_COPY_MAX_SELECTIVITY_DENOMINATOR
}

// Dense selections are faster through `take`.
const INDEXED_COPY_MAX_SELECTIVITY_DENOMINATOR: usize = 2;

// Byte-view indexed copying is only faster for sparse selections.
const BYTE_VIEW_INDEXED_COPY_MAX_SELECTIVITY_DENOMINATOR: usize = 16;

fn should_use_indexed_copy(input_rows: usize, selected_rows: usize) -> bool {
    selected_rows <= input_rows / INDEXED_COPY_MAX_SELECTIVITY_DENOMINATOR
}

fn should_use_byte_view_indexed_copy(input_rows: usize, selected_rows: usize) -> bool {
    selected_rows <= input_rows / BYTE_VIEW_INDEXED_COPY_MAX_SELECTIVITY_DENOMINATOR
}

/// Concatenate multiple [`RecordBatch`]es
///
/// Implements the common pattern of incrementally creating output
/// [`RecordBatch`]es of a specific size from an input stream of
/// [`RecordBatch`]es.
///
/// This is useful after operations such as [`filter`] and [`take`] that produce
/// smaller batches, and we want to coalesce them into larger batches for
/// further processing.
///
/// # Motivation
///
/// If we use [`concat_batches`] to implement the same functionality, there are 2 potential issues:
/// 1. At least 2x peak memory (holding the input and output of concat)
/// 2. 2 copies of the data (to create the output of filter and then create the output of concat)
///
/// See: <https://github.com/apache/arrow-rs/issues/6692> for more discussions
/// about the motivation.
///
/// [`filter`]: crate::filter::filter
/// [`take`]: crate::take::take
/// [`concat_batches`]: crate::concat::concat_batches
///
/// # Example
/// ```
/// use arrow_array::record_batch;
/// use arrow_select::coalesce::{BatchCoalescer};
/// let batch1 = record_batch!(("a", Int32, [1, 2, 3])).unwrap();
/// let batch2 = record_batch!(("a", Int32, [4, 5])).unwrap();
///
/// // Create a `BatchCoalescer` that will produce batches with at least 4 rows
/// let target_batch_size = 4;
/// let mut coalescer = BatchCoalescer::new(batch1.schema(), 4);
///
/// // push the batches
/// coalescer.push_batch(batch1).unwrap();
/// // only pushed 3 rows (not yet 4, enough to produce a batch)
/// assert!(coalescer.next_completed_batch().is_none());
/// coalescer.push_batch(batch2).unwrap();
/// // now we have 5 rows, so we can produce a batch
/// let finished = coalescer.next_completed_batch().unwrap();
/// // 4 rows came out (target batch size is 4)
/// let expected = record_batch!(("a", Int32, [1, 2, 3, 4])).unwrap();
/// assert_eq!(finished, expected);
///
/// // Have no more input, but still have an in-progress batch
/// assert!(coalescer.next_completed_batch().is_none());
/// // We can finish the batch, which will produce the remaining rows
/// coalescer.finish_buffered_batch().unwrap();
/// let expected = record_batch!(("a", Int32, [5])).unwrap();
/// assert_eq!(coalescer.next_completed_batch().unwrap(), expected);
///
/// // The coalescer is now empty
/// assert!(coalescer.next_completed_batch().is_none());
/// ```
///
/// # Background
///
/// Generally speaking, larger [`RecordBatch`]es are more efficient to process
/// than smaller [`RecordBatch`]es (until the CPU cache is exceeded) because
/// there is fixed processing overhead per batch. This coalescer builds up these
/// larger batches incrementally.
///
/// ```text
/// ┌────────────────────┐
/// │    RecordBatch     │
/// │   num_rows = 100   │
/// └────────────────────┘                 ┌────────────────────┐
///                                        │                    │
/// ┌────────────────────┐     Coalesce    │                    │
/// │                    │      Batches    │                    │
/// │    RecordBatch     │                 │                    │
/// │   num_rows = 200   │  ─ ─ ─ ─ ─ ─ ▶  │                    │
/// │                    │                 │    RecordBatch     │
/// │                    │                 │   num_rows = 400   │
/// └────────────────────┘                 │                    │
///                                        │                    │
/// ┌────────────────────┐                 │                    │
/// │                    │                 │                    │
/// │    RecordBatch     │                 │                    │
/// │   num_rows = 100   │                 └────────────────────┘
/// │                    │
/// └────────────────────┘
/// ```
///
/// # Notes:
///
/// 1. Output rows are produced in the same order as the input rows
///
/// 2. The output is a sequence of batches, with all but the last being at exactly
///    `target_batch_size` rows, unless a byte target completes them with fewer.
///    See [`BatchCoalescer::with_target_batch_bytes`].
#[derive(Debug)]
pub struct BatchCoalescer {
    /// The input schema
    schema: SchemaRef,
    /// The target batch size (and thus size for views allocation). This is a
    /// hard limit: the output batch will be exactly `target_batch_size`,
    /// rather than possibly being slightly above.
    target_batch_size: usize,
    /// In-progress arrays
    in_progress_arrays: Vec<Box<dyn InProgressArray>>,
    /// True if some column still needs the materialized filter path.
    has_non_specialized_filter_columns: bool,
    /// True if the schema contains a variable-width byte-array column.
    has_byte_array_columns: bool,
    /// True if every column supports efficient dense indexed copying.
    supports_dense_indexed_copy: bool,
    /// True if some column uses the byte-view indexed-copy path.
    has_byte_view_columns: bool,
    /// Buffered row count. Always less than `batch_size`
    buffered_rows: usize,
    /// Completed batches
    completed: VecDeque<RecordBatch>,
    /// Biggest coalesce batch size. See [`Self::with_biggest_coalesce_batch_size`]
    biggest_coalesce_batch_size: Option<usize>,
    /// Target bytes of each output batch. See [`Self::with_target_batch_bytes`]
    target_batch_bytes: Option<usize>,
    /// Bytes of the buffered rows, each counted as its share of the batch it came from
    buffered_bytes: usize,
}

/// What the rows of an input batch count as against the byte target
#[derive(Debug, Clone, Copy, Default)]
struct RowBytes {
    /// Bytes of the rows if one output batch takes them all
    whole_bytes: usize,
    /// Bytes of the rows if output batches take a part of them each, which is
    /// not less. Each row is an equal share of these
    split_bytes: usize,
    batch_rows: usize,
    /// Bytes that an output batch keeps once for any number of the rows, as it
    /// does the values of a dictionary
    shared_bytes: usize,
    /// `shared_bytes`, without those that the batch being built already keeps
    added_shared_bytes: usize,
}

impl RowBytes {
    /// Bytes that `rows` rows count as, rounded up
    fn of(self, rows: usize) -> usize {
        if rows == self.batch_rows {
            return self.whole_bytes;
        }
        let bytes = (rows as u128 * self.split_bytes as u128).div_ceil(self.batch_rows as u128);
        usize::try_from(bytes).unwrap_or(usize::MAX)
    }

    /// Rows that fit in `bytes`, when each counts as an equal share of `batch_bytes`
    fn rows_within(self, bytes: usize, batch_bytes: usize) -> usize {
        let rows = bytes as u128 * self.batch_rows as u128 / batch_bytes.max(1) as u128;
        usize::try_from(rows).unwrap_or(usize::MAX)
    }
}

impl BatchCoalescer {
    /// Create a new `BatchCoalescer`
    ///
    /// # Arguments
    /// - `schema` - the schema of the output batches
    /// - `target_batch_size` - the number of rows in each output batch.
    ///   Typical values are `4096` or `8192` rows.
    ///
    pub fn new(schema: SchemaRef, target_batch_size: usize) -> Self {
        let has_non_specialized_filter_columns = schema
            .fields()
            .iter()
            .any(|field| !has_sparse_filter_copy(field.data_type()));
        let has_byte_array_columns = schema.fields().iter().any(|field| {
            matches!(
                field.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
            )
        });
        let has_byte_view_columns = schema
            .fields()
            .iter()
            .any(|field| matches!(field.data_type(), DataType::Utf8View | DataType::BinaryView));
        let in_progress_arrays = schema
            .fields()
            .iter()
            .map(|field| create_in_progress_array(field.data_type(), target_batch_size))
            .collect::<Vec<_>>();
        let supports_dense_indexed_copy = in_progress_arrays
            .iter()
            .all(|array| array.supports_dense_indexed_copy());

        Self {
            schema,
            target_batch_size,
            in_progress_arrays,
            has_non_specialized_filter_columns,
            has_byte_array_columns,
            supports_dense_indexed_copy,
            has_byte_view_columns,
            // We will for sure store at least one completed batch
            completed: VecDeque::with_capacity(1),
            buffered_rows: 0,
            biggest_coalesce_batch_size: None,
            target_batch_bytes: None,
            buffered_bytes: 0,
        }
    }

    /// Set the coalesce batch size limit (default `None`)
    ///
    /// This limit determine when batches should bypass coalescing. Intuitively,
    /// batches that are already large are costly to coalesce and are efficient
    /// enough to process directly without coalescing.
    ///
    /// If `Some(limit)`, batches larger than this limit will bypass coalescing
    /// when there is no buffered data, or when the previously buffered data
    /// already exceeds this limit.
    ///
    /// If `None`, all batches will be coalesced according to the
    /// target_batch_size.
    pub fn with_biggest_coalesce_batch_size(mut self, limit: Option<usize>) -> Self {
        self.biggest_coalesce_batch_size = limit;
        self
    }

    /// Get the current biggest coalesce batch size limit
    ///
    /// See [`Self::with_biggest_coalesce_batch_size`] for details
    pub fn biggest_coalesce_batch_size(&self) -> Option<usize> {
        self.biggest_coalesce_batch_size
    }

    /// Set the biggest coalesce batch size limit
    ///
    /// See [`Self::with_biggest_coalesce_batch_size`] for details
    pub fn set_biggest_coalesce_batch_size(&mut self, limit: Option<usize>) {
        self.biggest_coalesce_batch_size = limit;
    }

    /// Set a target for the bytes of each output batch (default `None`)
    ///
    /// If `Some(target)`, an output batch is also completed once the rows buffered
    /// for it reach `target` bytes, so batches of wide rows hold fewer than
    /// `target_batch_size` rows. Their buffers are allocated for those rows and
    /// do not keep the buffers of an input batch alive for a part of its rows.
    /// An input taken whole keeps its buffers if they hold at most twice its
    /// bytes. The exceptions, which stay shared with the input, are the values of a
    /// dictionary, a column with a list view in it, and views and dictionaries
    /// nested in another type.
    ///
    /// A row counts as an equal share of the batch it is pushed in, measured with
    /// [`ArrayData::get_slice_memory_size`]. An output batch can therefore pass the
    /// target when the rows of a batch differ in size, or when it takes a part of
    /// a run of a run-end encoded column, whose value it keeps whole. A row that
    /// counts as more than the target is a batch of its own.
    ///
    /// A view column is measured by what an output batch keeps of it: its data
    /// buffers if the batch fits whole and they are shared, and otherwise the
    /// value of every view, as each is copied. The values of a dictionary of
    /// strings count once for each output batch. Rows selected by a filter or
    /// indices are materialized before they are measured.
    ///
    /// A batch whose buffers hold more than `target` bytes is copied even if it
    /// is over the limit of [`Self::with_biggest_coalesce_batch_size`].
    ///
    /// Rows buffered before a target is set were not measured, so they are
    /// completed as a batch before more rows are added.
    ///
    /// As without a target, completing a batch fails if a column cannot hold its
    /// rows together, for example when they have more distinct values than the
    /// keys of a dictionary can index. A target changes which rows are completed
    /// together, so it can cause such a failure, or avoid one.
    ///
    /// [`ArrayData::get_slice_memory_size`]: arrow_data::ArrayData::get_slice_memory_size
    pub fn with_target_batch_bytes(mut self, target: Option<usize>) -> Self {
        if self.target_batch_bytes.is_none() && target.is_some() && self.buffered_rows > 0 {
            self.buffered_bytes = usize::MAX;
        }
        self.target_batch_bytes = target;
        self
    }

    /// Get the current target for the bytes of each output batch
    ///
    /// See [`Self::with_target_batch_bytes`] for details
    pub fn target_batch_bytes(&self) -> Option<usize> {
        self.target_batch_bytes
    }

    /// Return the schema of the output batches
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// Push a batch into the Coalescer after applying a filter
    ///
    /// This is semantically equivalent of calling [`Self::push_batch`]
    /// with the results from [`crate::filter::filter_record_batch`]
    ///
    /// If the number of rows that `filter` selects is already known,
    /// [`Self::push_batch_with_filter_builder`] with
    /// [`FilterBuilder::with_count`] avoids counting them again.
    ///
    /// # Example
    /// ```
    /// # use arrow_array::{record_batch, BooleanArray};
    /// # use arrow_select::coalesce::BatchCoalescer;
    /// let batch1 = record_batch!(("a", Int32, [1, 2, 3])).unwrap();
    /// let batch2 = record_batch!(("a", Int32, [4, 5, 6])).unwrap();
    /// // Apply a filter to each batch to pick the first and last row
    /// let filter = BooleanArray::from(vec![true, false, true]);
    /// // create a new Coalescer that targets creating 1000 row batches
    /// let mut coalescer = BatchCoalescer::new(batch1.schema(), 1000);
    /// coalescer.push_batch_with_filter(batch1, &filter);
    /// coalescer.push_batch_with_filter(batch2, &filter);
    /// // finish and retrieve the created batch
    /// coalescer.finish_buffered_batch().unwrap();
    /// let completed_batch = coalescer.next_completed_batch().unwrap();
    /// // filtered out 2 and 5:
    /// let expected_batch = record_batch!(("a", Int32, [1, 3, 4, 6])).unwrap();
    /// assert_eq!(completed_batch, expected_batch);
    /// ```
    pub fn push_batch_with_filter(
        &mut self,
        batch: RecordBatch,
        filter: &BooleanArray,
    ) -> Result<(), ArrowError> {
        self.push_batch_with_filter_builder(batch, FilterBuilder::new(filter))
    }

    /// Push a batch into the Coalescer after applying the filter described by
    /// `filter_builder`.
    ///
    /// This is [`Self::push_batch_with_filter`] for a [`FilterBuilder`] the
    /// caller has already created. For example, callers that already know how
    /// many rows the filter selects can provide that number with
    /// [`FilterBuilder::with_count`] so that it is not counted again.
    ///
    /// Callers do not need to call [`FilterBuilder::optimize`]: like
    /// [`Self::push_batch_with_filter`], this optimizes the filter when `batch`
    /// has more than one column, or one column for which
    /// [`FilterBuilder::is_optimize_beneficial`] returns true. A filter the
    /// caller already optimized stays optimized.
    ///
    /// # Example
    /// ```
    /// # use arrow_array::{record_batch, BooleanArray};
    /// # use arrow_select::coalesce::BatchCoalescer;
    /// # use arrow_select::filter::FilterBuilder;
    /// let batch = record_batch!(("a", Int32, [1, 2, 3])).unwrap();
    /// let filter = BooleanArray::from(vec![true, false, true]);
    /// // SAFETY: the filter selects two rows
    /// let filter_builder = unsafe { FilterBuilder::new(&filter).with_count(2) };
    /// let mut coalescer = BatchCoalescer::new(batch.schema(), 1000);
    /// coalescer.push_batch_with_filter_builder(batch, filter_builder).unwrap();
    /// coalescer.finish_buffered_batch().unwrap();
    /// let expected_batch = record_batch!(("a", Int32, [1, 3])).unwrap();
    /// assert_eq!(coalescer.next_completed_batch().unwrap(), expected_batch);
    /// ```
    pub fn push_batch_with_filter_builder(
        &mut self,
        batch: RecordBatch,
        filter_builder: FilterBuilder,
    ) -> Result<(), ArrowError> {
        let predicate = Self::filter_predicate_for_batch(&batch, filter_builder);
        self.push_batch_with_filtered_columns(batch, &predicate)
    }

    /// Push a batch into the Coalescer after applying a set of indices
    /// This is semantically equivalent of calling [`Self::push_batch`]
    /// with the results from  [`take_record_batch`]
    ///
    /// Returns `Err(ArrowError::InvalidArgumentError)` if `indices` is a
    /// non-null `UInt32Array` with any out-of-bounds value.
    ///
    /// Non-null `UInt32Array` indices may use a direct-copy fast path; other
    /// supported index arrays use [`take_record_batch`] instead.
    ///
    /// # Example
    /// ```
    /// # use arrow_array::{record_batch, UInt32Array};
    /// # use arrow_select::coalesce::BatchCoalescer;
    /// let batch1 = record_batch!(("a", Int32, [0, 0, 0])).unwrap();
    /// let batch2 = record_batch!(("a", Int32, [1, 1, 4, 5, 1, 4])).unwrap();
    /// // Sorted indices to create a sorted output, this can be obtained with
    /// // `arrow-ord`'s sort_to_indices operation
    /// let indices = UInt32Array::from(vec![0, 1, 4, 2, 5, 3]);
    /// // create a new Coalescer that targets creating 1000 row batches
    /// let mut coalescer = BatchCoalescer::new(batch1.schema(), 1000);
    /// coalescer.push_batch(batch1);
    /// coalescer.push_batch_with_indices(batch2, &indices);
    /// // finish and retrieve the created batch
    /// coalescer.finish_buffered_batch().unwrap();
    /// let completed_batch = coalescer.next_completed_batch().unwrap();
    /// let expected_batch = record_batch!(("a", Int32, [0, 0, 0, 1, 1, 1, 4, 4, 5])).unwrap();
    /// assert_eq!(completed_batch, expected_batch);
    /// ```
    pub fn push_batch_with_indices(
        &mut self,
        batch: RecordBatch,
        indices: &dyn Array,
    ) -> Result<(), ArrowError> {
        let u32_indices = indices
            .as_any()
            .downcast_ref::<UInt32Array>()
            .filter(|array| array.null_count() == 0);
        if let Some(u32_arr) = u32_indices {
            check_bounds(batch.num_rows(), u32_arr)?;
        }

        // Direct indexed copying is a fast path for non-null UInt32 selections
        // that are sparse or supported by every column (with a stricter ByteView
        // threshold). It is only equivalent to `push_batch(take(...))` when the
        // materialized batch would not trigger the configured large-batch bypass.
        let exceeds_byte_view_threshold = self.has_byte_view_columns
            && !should_use_byte_view_indexed_copy(batch.num_rows(), indices.len());
        let indexed_copy_allowed = (self.supports_dense_indexed_copy
            || should_use_indexed_copy(batch.num_rows(), indices.len()))
            && !exceeds_byte_view_threshold;

        let fast_path_allowed = self
            .biggest_coalesce_batch_size
            .is_none_or(|limit| indices.len() <= limit);
        if indexed_copy_allowed
            && fast_path_allowed
            && let Some(u32_arr) = u32_indices
        {
            return self.push_batch_with_index(batch, u32_arr);
        }

        let taken_batch = if let Some(u32_arr) = u32_indices {
            // SAFETY: `u32_arr` was bounds-checked against `batch.num_rows()` above,
            // which is the length of every column in the record batch.
            let columns = unsafe { take_arrays_unchecked(batch.columns(), u32_arr)? };
            // SAFETY: `take_arrays_unchecked` returns one array of `u32_arr.len()` rows
            // for every field in `batch.schema()`.
            unsafe { RecordBatch::new_unchecked(batch.schema(), columns, u32_arr.len()) }
        } else {
            take_record_batch(&batch, indices)?
        };
        self.push_batch(taken_batch)
    }

    fn push_batch_with_index(
        &mut self,
        batch: RecordBatch,
        indices: &UInt32Array,
    ) -> Result<(), ArrowError> {
        if indices.is_empty() {
            return Ok(());
        }
        let columns = batch.columns();
        if columns.len() != self.in_progress_arrays.len() {
            return Err(ArrowError::InvalidArgumentError(format!(
                "Batch has {} columns but BatchCoalescer expects {}",
                columns.len(),
                self.in_progress_arrays.len()
            )));
        }
        debug_assert!(
            indices.null_count() == 0
                && indices
                    .values()
                    .iter()
                    .all(|&idx| (idx as usize) < batch.num_rows()),
            "push_batch_with_index requires caller-validated non-null, in-bounds indices",
        );

        if self.target_batch_bytes.is_some() {
            return self.push_gathered_batches(&batch, indices);
        }

        let mut offset = 0;
        while offset < indices.len() {
            let room = self.target_batch_size - self.buffered_rows;
            self.start_batch(room);
            let take_n = (indices.len() - offset).min(room);
            let sliced;
            let chunk: &UInt32Array = if offset == 0 && take_n == indices.len() {
                indices
            } else {
                sliced = indices.slice(offset, take_n);
                &sliced
            };
            for (in_progress, column) in self.in_progress_arrays.iter_mut().zip(columns) {
                // SAFETY: `push_batch_with_indices` validated every index against
                // `batch.num_rows()`, which equals `column.len()`, and slicing the
                // validated indices preserves both bounds and validity.
                unsafe { in_progress.copy_rows_by_indices(column, chunk)? };
            }
            self.buffered_rows += take_n;
            offset += take_n;
            if self.buffered_rows >= self.target_batch_size {
                self.finish_buffered_batch()?;
            }
        }
        Ok(())
    }

    /// Pushes the rows of `batch` at `indices` as batches gathered with `take`,
    /// which a byte target measures as what they hold.
    ///
    /// No more rows are gathered at once than a batch has room for by its row
    /// limit. If an array cannot hold the rows of a gather, each batch from there
    /// on is made of the most rows, doubling from one, that an array can hold.
    fn push_gathered_batches(
        &mut self,
        batch: &RecordBatch,
        indices: &UInt32Array,
    ) -> Result<(), ArrowError> {
        let gather = |offset: usize, rows: usize| {
            let chunk = indices.slice(offset, rows);
            // SAFETY: `push_batch_with_indices` validated every index against
            // `batch.num_rows()`, the length of every column.
            let columns = unsafe { take_arrays_unchecked(batch.columns(), &chunk)? };
            // SAFETY: `take_arrays_unchecked` returns one array of `rows` rows for
            // every field in `batch.schema()`.
            let gathered = unsafe { RecordBatch::new_unchecked(batch.schema(), columns, rows) };
            Ok::<_, ArrowError>(gathered)
        };
        let mut gather_failed = false;
        let mut offset = 0;
        while offset < indices.len() {
            let room = self.target_batch_size - self.buffered_rows;
            let max_rows = (indices.len() - offset).min(room);
            let gathered = gather(offset, if gather_failed { 1 } else { max_rows });
            if gathered.is_err() && max_rows > 1 && !gather_failed {
                // Nor could the batch being built hold these rows with its own
                self.finish_buffered_batch()?;
                gather_failed = true;
                continue;
            }
            let mut gathered = gathered?;
            while gather_failed && gathered.num_rows() < max_rows {
                let Ok(more) = gather(offset, (gathered.num_rows() * 2).min(max_rows)) else {
                    break;
                };
                gathered = more;
            }
            let rows = gathered.num_rows();
            self.push_batch(gathered)?;
            offset += rows;
            if gather_failed && offset < indices.len() {
                // Nor could a batch hold the rows of two gathers, whether a larger
                // gather failed or the byte target left some of these rows buffered
                self.finish_buffered_batch()?;
            }
        }
        Ok(())
    }

    /// Push rows gathered from multiple `batches` into the Coalescer.
    ///
    /// Semantically equivalent to
    /// [`interleave_record_batch`]`(batches, indices)` followed by
    /// [`Self::push_batch`].
    ///
    /// `indices` are `(batch_idx, row_idx)` pairs identifying the source of
    /// each output row.
    ///
    /// # Example
    /// ```
    /// # use arrow_array::record_batch;
    /// # use arrow_select::coalesce::BatchCoalescer;
    /// let batch1 = record_batch!(("a", Int32, [0, 1, 2])).unwrap();
    /// let batch2 = record_batch!(("a", Int32, [3, 4, 5])).unwrap();
    /// // (batch_idx, row_idx) pairs select rows across both batches
    /// let indices = vec![(0, 0), (1, 2), (0, 2), (1, 0)];
    /// // create a new Coalescer that targets creating 1000 row batches
    /// let mut coalescer = BatchCoalescer::new(batch1.schema(), 1000);
    /// coalescer.push_batch_interleaved(&[batch1, batch2], &indices).unwrap();
    /// // finish and retrieve the created batch
    /// coalescer.finish_buffered_batch().unwrap();
    /// let completed_batch = coalescer.next_completed_batch().unwrap();
    /// let expected_batch = record_batch!(("a", Int32, [0, 5, 2, 3])).unwrap();
    /// assert_eq!(completed_batch, expected_batch);
    /// ```
    pub fn push_batch_interleaved(
        &mut self,
        batches: &[RecordBatch],
        indices: &[(usize, usize)],
    ) -> Result<(), ArrowError> {
        if batches.is_empty() {
            return Err(ArrowError::InvalidArgumentError(
                "push_batch_interleaved requires at least one input batch".to_string(),
            ));
        }

        // todo: optimize this to avoid materializing the intermediate RecordBatch
        let refs: Vec<&RecordBatch> = batches.iter().collect();
        let interleaved = interleave_record_batch(&refs, indices)?;
        self.push_batch(interleaved)
    }

    /// Push all the rows from `batch` into the Coalescer
    ///
    /// When buffered data plus incoming rows reach `target_batch_size` ,
    /// completed batches are generated eagerly and can be retrieved via
    /// [`Self::next_completed_batch()`].
    /// Output batches contain exactly `target_batch_size` rows, so the tail of
    /// the input batch may remain buffered. With a byte target they can contain
    /// fewer: see [`Self::with_target_batch_bytes`].
    /// Remaining partial data either waits for future input batches or can be
    /// materialized immediately by calling [`Self::finish_buffered_batch()`].
    ///
    /// # Example
    /// ```
    /// # use arrow_array::record_batch;
    /// # use arrow_select::coalesce::BatchCoalescer;
    /// let batch1 = record_batch!(("a", Int32, [1, 2, 3])).unwrap();
    /// let batch2 = record_batch!(("a", Int32, [4, 5, 6])).unwrap();
    /// // create a new Coalescer that targets creating 1000 row batches
    /// let mut coalescer = BatchCoalescer::new(batch1.schema(), 1000);
    /// coalescer.push_batch(batch1);
    /// coalescer.push_batch(batch2);
    /// // finish and retrieve the created batch
    /// coalescer.finish_buffered_batch().unwrap();
    /// let completed_batch = coalescer.next_completed_batch().unwrap();
    /// let expected_batch = record_batch!(("a", Int32, [1, 2, 3, 4, 5, 6])).unwrap();
    /// assert_eq!(completed_batch, expected_batch);
    /// ```
    pub fn push_batch(&mut self, batch: RecordBatch) -> Result<(), ArrowError> {
        // Large batch bypass optimization:
        // When biggest_coalesce_batch_size is configured and a batch exceeds this limit,
        // we can avoid expensive split-and-merge operations by passing it through directly.
        //
        // IMPORTANT: This optimization is OPTIONAL and only active when biggest_coalesce_batch_size
        // is explicitly set via with_biggest_coalesce_batch_size(Some(limit)).
        // If not set (None), ALL batches follow normal coalescing behavior regardless of size.

        // =============================================================================
        // CASE 1: No buffer + large batch → Direct bypass
        // =============================================================================
        // Example scenario (target_batch_size=1000, biggest_coalesce_batch_size=Some(500)):
        // Input sequence: [600, 1200, 300]
        //
        // With biggest_coalesce_batch_size=Some(500) (optimization enabled):
        //   600 → large batch detected! buffered_rows=0 → Case 1: direct bypass
        //        → output: [600] (bypass, preserves large batch)
        //   1200 → large batch detected! buffered_rows=0 → Case 1: direct bypass
        //         → output: [1200] (bypass, preserves large batch)
        //   300 → normal batch, buffer: [300]
        //   Result: [600], [1200], [300] - large batches preserved, mixed sizes

        // =============================================================================
        // CASE 2: Buffer too large + large batch → Flush first, then bypass
        // =============================================================================
        // This case prevents creating extremely large merged batches that would
        // significantly exceed both target_batch_size and biggest_coalesce_batch_size.
        //
        // Example 1: Buffer exceeds limit before large batch arrives
        // target_batch_size=1000, biggest_coalesce_batch_size=Some(400)
        // Input: [350, 200, 800]
        //
        // Step 1: push_batch([350])
        //   → batch_size=350 <= 400, normal path
        //   → buffer: [350], buffered_rows=350
        //
        // Step 2: push_batch([200])
        //   → batch_size=200 <= 400, normal path
        //   → buffer: [350, 200], buffered_rows=550
        //
        // Step 3: push_batch([800])
        //   → batch_size=800 > 400, large batch path
        //   → buffered_rows=550 > 400 → Case 2: flush first
        //   → flush: output [550] (combined [350, 200])
        //   → then bypass: output [800]
        //   Result: [550], [800] - buffer flushed to prevent oversized merge
        //
        // Example 2: Multiple small batches accumulate before large batch
        // target_batch_size=1000, biggest_coalesce_batch_size=Some(300)
        // Input: [150, 100, 80, 900]
        //
        // Step 1-3: Accumulate small batches
        //   150 → buffer: [150], buffered_rows=150
        //   100 → buffer: [150, 100], buffered_rows=250
        //   80  → buffer: [150, 100, 80], buffered_rows=330
        //
        // Step 4: push_batch([900])
        //   → batch_size=900 > 300, large batch path
        //   → buffered_rows=330 > 300 → Case 2: flush first
        //   → flush: output [330] (combined [150, 100, 80])
        //   → then bypass: output [900]
        //   Result: [330], [900] - prevents merge into [1230] which would be too large

        // =============================================================================
        // CASE 3: Small buffer + large batch → Normal coalescing (no bypass)
        // =============================================================================
        // When buffer is small enough, we still merge to maintain efficiency
        // Example: target_batch_size=1000, biggest_coalesce_batch_size=Some(500)
        // Input: [300, 1200]
        //
        // Step 1: push_batch([300])
        //   → batch_size=300 <= 500, normal path
        //   → buffer: [300], buffered_rows=300
        //
        // Step 2: push_batch([1200])
        //   → batch_size=1200 > 500, large batch path
        //   → buffered_rows=300 <= 500 → Case 3: normal merge
        //   → buffer: [300, 1200] (1500 total)
        //   → 1500 > target_batch_size → split: output [1000], buffer [500]
        //   Result: [1000], [500] - normal split/merge behavior maintained

        // =============================================================================
        // Comparison: Default vs Optimized Behavior
        // =============================================================================
        // target_batch_size=1000, biggest_coalesce_batch_size=Some(500)
        // Input: [600, 1200, 300]
        //
        // DEFAULT BEHAVIOR (biggest_coalesce_batch_size=None):
        //   600 → buffer: [600]
        //   1200 → buffer: [600, 1200] (1800 rows total)
        //         → split: output [1000 rows], buffer [800 rows remaining]
        //   300 → buffer: [800, 300] (1100 rows total)
        //        → split: output [1000 rows], buffer [100 rows remaining]
        //   Result: [1000], [1000], [100] - all outputs respect target_batch_size
        //
        // OPTIMIZED BEHAVIOR (biggest_coalesce_batch_size=Some(500)):
        //   600 → Case 1: direct bypass → output: [600]
        //   1200 → Case 1: direct bypass → output: [1200]
        //   300 → normal path → buffer: [300]
        //   Result: [600], [1200], [300] - large batches preserved

        // =============================================================================
        // Benefits and Trade-offs
        // =============================================================================
        // Benefits of the optimization:
        // - Large batches stay intact (better for downstream vectorized processing)
        // - Fewer split/merge operations (better CPU performance)
        // - More predictable memory usage patterns
        // - Maintains streaming efficiency while preserving batch boundaries
        //
        // Trade-offs:
        // - Output batch sizes become variable (not always target_batch_size)
        // - May produce smaller partial batches when flushing before large batches
        // - Requires tuning biggest_coalesce_batch_size parameter for optimal performance

        // TODO, for unsorted batches, we may can filter all large batches, and coalesce all
        // small batches together?

        let batch_size = batch.num_rows();

        // Fast path: skip empty batches
        if batch_size == 0 {
            return Ok(());
        }

        // Large batch optimization: bypass coalescing for oversized batches,
        // unless their buffers hold more than the byte target
        if let Some(limit) = self.biggest_coalesce_batch_size
            && batch_size > limit
            && self.target_batch_bytes.is_none_or(|target| {
                let buffer_bytes = batch.columns().iter().map(|c| c.get_buffer_memory_size());
                buffer_bytes.sum::<usize>() <= target
            })
        {
            // Case 1: No buffered data - emit large batch directly
            // Example: [] + [1200] → output [1200], buffer []
            if self.buffered_rows == 0 {
                self.completed.push_back(batch);
                return Ok(());
            }

            // Case 2: Buffer too large - flush then emit to avoid oversized merge
            // Example: [850] + [1200] → output [850], then output [1200]
            // This prevents creating batches much larger than both target_batch_size
            // and biggest_coalesce_batch_size, which could cause memory issues
            if self.buffered_rows > limit {
                self.finish_buffered_batch()?;
                self.completed.push_back(batch);
                return Ok(());
            }

            // Case 3: Small buffer - proceed with normal coalescing
            // Example: [300] + [1200] → split and merge normally
            // This ensures small batches still get properly coalesced
            // while allowing some controlled growth beyond the limit
        }

        let (_schema, arrays, mut num_rows) = batch.into_parts();

        // Validate column count matches the expected schema
        if arrays.len() != self.in_progress_arrays.len() {
            return Err(ArrowError::InvalidArgumentError(format!(
                "Batch has {} columns but BatchCoalescer expects {}",
                arrays.len(),
                self.in_progress_arrays.len()
            )));
        }
        let row_bytes = self.row_bytes(&arrays, num_rows);
        self.in_progress_arrays
            .iter_mut()
            .zip(arrays)
            .for_each(|(in_progress, array)| {
                in_progress.set_source(Some(array));
            });

        // Copy the rows into the current batch, finishing it and starting a
        // new one each time it reaches the target batch size or bytes
        let mut offset = 0;
        let mut shared_bytes = row_bytes.added_shared_bytes;
        while num_rows > 0 {
            let remaining_rows = self.remaining_rows(row_bytes, num_rows, shared_bytes);
            if remaining_rows == 0 {
                self.finish_buffered_batch()?;
                shared_bytes = row_bytes.shared_bytes;
                continue;
            }
            self.start_batch(remaining_rows);

            let rows = remaining_rows.min(num_rows);
            for in_progress in &mut self.in_progress_arrays {
                in_progress.copy_rows(offset, rows)?;
            }

            self.buffered_rows += rows;
            self.buffered_bytes += row_bytes.of(rows) + shared_bytes;
            shared_bytes = 0;
            offset += rows;
            num_rows -= rows;

            if rows == remaining_rows {
                self.finish_buffered_batch()?;
                shared_bytes = row_bytes.shared_bytes;
            }
        }

        // clear in progress sources (to allow the memory to be freed)
        for in_progress in &mut self.in_progress_arrays {
            in_progress.set_source(None);
        }

        Ok(())
    }

    /// Returns the number of buffered rows
    pub fn get_buffered_rows(&self) -> usize {
        self.buffered_rows
    }

    /// Concatenates any buffered batches into a single `RecordBatch` and
    /// clears any output buffers
    ///
    /// Normally this is called when the input stream is exhausted, and
    /// we want to finalize the last batch of rows.
    ///
    /// See [`Self::next_completed_batch()`] for the completed batches.
    pub fn finish_buffered_batch(&mut self) -> Result<(), ArrowError> {
        if self.buffered_rows == 0 {
            return Ok(());
        }
        let mut new_arrays = self
            .in_progress_arrays
            .iter_mut()
            .zip(self.schema.fields())
            .map(|(array, field)| {
                array.finish().map_err(|e| {
                    ArrowError::ComputeError(format!(
                        "Failed to concatenate column '{}': {e}",
                        field.name()
                    ))
                })
            })
            .collect::<Result<Vec<_>, ArrowError>>()?;
        if self.target_batch_bytes.is_some() {
            // The batch can hold fewer rows than its buffers were allocated or grown for
            for array in new_arrays.iter_mut().filter_map(Arc::get_mut) {
                array.shrink_to_fit();
            }
        }

        for (array, field) in new_arrays.iter().zip(self.schema.fields().iter()) {
            debug_assert_eq!(array.data_type(), field.data_type());
            debug_assert_eq!(array.len(), self.buffered_rows);
        }

        // SAFETY: each array was created of the correct type and length.
        let batch = unsafe {
            RecordBatch::new_unchecked(Arc::clone(&self.schema), new_arrays, self.buffered_rows)
        };

        self.buffered_rows = 0;
        self.buffered_bytes = 0;
        self.completed.push_back(batch);
        Ok(())
    }

    /// Returns true if there are no buffered rows and no completed batches
    pub fn is_empty(&self) -> bool {
        self.buffered_rows == 0 && self.completed.is_empty()
    }

    /// Returns true if there are any completed batches
    pub fn has_completed_batch(&self) -> bool {
        !self.completed.is_empty()
    }

    /// Removes and returns the next completed batch, if any.
    pub fn next_completed_batch(&mut self) -> Option<RecordBatch> {
        self.completed.pop_front()
    }

    /// Returns the number of bytes used by this data structure.
    pub fn size(&self) -> usize {
        self.in_progress_arrays.capacity() * size_of::<Box<dyn InProgressArray>>()
            + self
                .in_progress_arrays
                .iter()
                .map(|array| array.size())
                .sum::<usize>()
            + self.completed.capacity() * size_of::<RecordBatch>()
            + self
                .completed
                .iter()
                .map(|batch| batch.get_array_memory_size())
                .sum::<usize>()
    }
}

impl BatchCoalescer {
    /// What the `rows` rows of a batch of `columns` count as against the byte target,
    /// nothing without one
    fn row_bytes(&self, columns: &[ArrayRef], rows: usize) -> RowBytes {
        let mut row_bytes = RowBytes {
            batch_rows: rows,
            ..Default::default()
        };
        if self.target_batch_bytes.is_some() {
            for (in_progress, column) in self.in_progress_arrays.iter().zip(columns) {
                let column_bytes = in_progress.source_bytes(column.as_ref());
                row_bytes.whole_bytes += column_bytes.whole_bytes;
                row_bytes.split_bytes += column_bytes.split_bytes;
                row_bytes.shared_bytes += column_bytes.shared_bytes;
                row_bytes.added_shared_bytes += column_bytes.added_shared_bytes;
            }
        }
        row_bytes
    }

    /// Rows that the current batch has room for, when the `source_rows` rows still to
    /// copy from a batch count as `row_bytes`, and as `shared_bytes` more if any is copied
    fn remaining_rows(
        &self,
        row_bytes: RowBytes,
        source_rows: usize,
        shared_bytes: usize,
    ) -> usize {
        let rows = self.target_batch_size - self.buffered_rows;
        let Some(target) = self.target_batch_bytes else {
            return rows;
        };
        let bytes = target.saturating_sub(self.buffered_bytes);
        let bytes = bytes.saturating_sub(shared_bytes);
        let mut fitting = row_bytes.rows_within(bytes, row_bytes.split_bytes);
        let fits_whole = |rows, bytes| {
            source_rows == row_bytes.batch_rows
                && source_rows <= rows
                && row_bytes.whole_bytes <= bytes
        };
        if fits_whole(rows, bytes) {
            // Taken whole, the batch can count as less than its rows do one by one
            fitting = fitting.max(row_bytes.rows_within(bytes, row_bytes.whole_bytes));
        } else if row_bytes.whole_bytes < row_bytes.split_bytes
            && self.buffered_rows > 0
            && fits_whole(
                self.target_batch_size,
                target.saturating_sub(row_bytes.shared_bytes),
            )
        {
            // It then waits for the next batch if this one has no room for all of it
            return 0;
        }
        // An empty batch takes a row whatever its size
        rows.min(fitting.max(usize::from(self.buffered_rows == 0)))
    }

    /// Before the first rows of a batch are copied, start its arrays for `rows` rows
    fn start_batch(&mut self, rows: usize) {
        if self.buffered_rows == 0 {
            let compact = self.target_batch_bytes.is_some();
            for in_progress in &mut self.in_progress_arrays {
                in_progress.start_array(rows, compact);
            }
        }
    }

    fn filter_predicate_for_batch(
        batch: &RecordBatch,
        mut filter_builder: FilterBuilder,
    ) -> FilterPredicate {
        if batch.num_columns() > 1
            || (batch.num_columns() > 0
                && FilterBuilder::is_optimize_beneficial(batch.schema_ref().field(0).data_type()))
        {
            filter_builder = filter_builder.optimize();
        }
        filter_builder.build()
    }

    fn push_batch_with_filtered_columns(
        &mut self,
        batch: RecordBatch,
        predicate: &FilterPredicate,
    ) -> Result<(), ArrowError> {
        let filter_len = predicate.filter_len();
        let selected_count = predicate.count();
        let batch_num_rows = batch.num_rows();
        let batch_num_columns = batch.num_columns();

        if filter_len > batch_num_rows {
            return Err(ArrowError::InvalidArgumentError(format!(
                "Filter predicate of length {filter_len} is larger than target array of length {batch_num_rows}"
            )));
        }

        if selected_count == 0 {
            return Ok(());
        }

        if selected_count == batch_num_rows && filter_len == batch_num_rows {
            return self.push_batch(batch);
        }

        if batch_num_columns != self.in_progress_arrays.len() {
            return Err(ArrowError::InvalidArgumentError(format!(
                "Batch has {} columns but BatchCoalescer expects {}",
                batch_num_columns,
                self.in_progress_arrays.len()
            )));
        }

        let exceeds_coalesce_limit = self
            .biggest_coalesce_batch_size
            .is_some_and(|limit| selected_count > limit);
        let does_not_fit_buffer = selected_count > self.target_batch_size - self.buffered_rows;
        let should_materialize_filter = exceeds_coalesce_limit
            || self.target_batch_bytes.is_some()
            || self.has_non_specialized_filter_columns
            || does_not_fit_buffer
            || (self.has_byte_array_columns
                && !should_use_byte_array_direct_copy(filter_len, selected_count))
            || !should_use_sparse_filter_copy(filter_len, selected_count);

        if should_materialize_filter {
            // Use materialized filtering when sparse per-column copying is unavailable.
            let filtered_batch = predicate.filter_record_batch(&batch)?;
            return self.push_batch(filtered_batch);
        }

        let (_schema, arrays, _num_rows) = batch.into_parts();

        self.start_batch(self.target_batch_size - self.buffered_rows);
        for (in_progress, array) in self.in_progress_arrays.iter_mut().zip(arrays) {
            in_progress.copy_rows_by_filter_from(array, predicate)?;
        }

        self.buffered_rows += selected_count;
        if self.buffered_rows >= self.target_batch_size {
            self.finish_buffered_batch()?;
        }

        Ok(())
    }
}

/// Return a new `InProgressArray` for the given data type
fn create_in_progress_array(data_type: &DataType, batch_size: usize) -> Box<dyn InProgressArray> {
    macro_rules! instantiate_primitive {
        ($t:ty) => {
            Box::new(InProgressPrimitiveArray::<$t>::new(
                batch_size,
                data_type.clone(),
            ))
        };
    }

    downcast_primitive! {
        // Instantiate InProgressPrimitiveArray for each primitive type
        data_type => (instantiate_primitive),
        DataType::Utf8View => Box::new(InProgressByteViewArray::<StringViewType>::new(batch_size)),
        DataType::BinaryView => {
            Box::new(InProgressByteViewArray::<BinaryViewType>::new(batch_size))
        }
        DataType::Boolean => Box::new(InProgressBooleanArray::new(batch_size)),
        DataType::Utf8 => Box::new(InProgressByteArray::<GenericStringType<i32>>::new(batch_size)),
        DataType::LargeUtf8 => {
            Box::new(InProgressByteArray::<GenericStringType<i64>>::new(batch_size))
        }
        DataType::Binary => Box::new(InProgressByteArray::<GenericBinaryType<i32>>::new(batch_size)),
        DataType::LargeBinary => {
            Box::new(InProgressByteArray::<GenericBinaryType<i64>>::new(batch_size))
        }
        DataType::Dictionary(key, value) => {
            create_in_progress_dictionary(key, value)
        }
        DataType::FixedSizeBinary(size) => {
            Box::new(InProgressFixedSizeBinaryArray::new(*size, batch_size))
        }
        DataType::List(_) | DataType::LargeList(_) => {
            Box::new(InProgressListArray::new(data_type.clone()))
        }
        _ => Box::new(GenericInProgressArray::new()),
    }
}

/// Bytes of the rows of `array`, without the rest of the buffers that hold them
fn array_bytes(array: &dyn Array) -> usize {
    let data = array.to_data();
    data.get_slice_memory_size()
        .unwrap_or_else(|_| array.get_array_memory_size())
}

/// True if `data` has a list view in it
fn has_list_view(data: &ArrayData) -> bool {
    matches!(
        data.data_type(),
        DataType::ListView(_) | DataType::LargeListView(_)
    ) || data.child_data().iter().any(has_list_view)
}

/// Copy `array` into buffers of its own. An array with a list view is returned as
/// it is: a copy holds the values of every list, even those that the lists share
fn compact_array(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    let data = array.to_data();
    if has_list_view(&data) {
        return Ok(Arc::clone(array));
    }
    // Without a capacity: every child would be given one for the rows of its parent
    let mut copy = MutableArrayData::new(vec![&data], false, 0);
    copy.try_extend(0, 0, data.len())?;
    Ok(make_array(copy.freeze()))
}

/// Return an error if `filter` is longer than the source array it is applied to.
///
/// A [`FilterPredicate`] yields positions less than its length, so once this
/// check passes, the filter is guaranteed to produce valid indices less than
/// `source_len`.
fn check_filter_len(filter: &FilterPredicate, source_len: usize) -> Result<(), ArrowError> {
    let filter_len = filter.filter_len();
    if filter_len > source_len {
        return Err(ArrowError::InvalidArgumentError(format!(
            "Filter predicate of length {filter_len} is larger than source array of length {source_len}"
        )));
    }
    Ok(())
}

/// Incrementally builds up arrays
///
/// [`GenericInProgressArray`] is the default implementation that buffers
/// arrays, uses other kernels, and concatenates them when finished.
///
/// Some types have specialized, faster implementations (e.g.,
/// [`StringViewArray`], etc.).
///
/// [`StringViewArray`]: arrow_array::StringViewArray
trait InProgressArray: std::fmt::Debug + Send + Sync {
    /// Returns true if this implementation supports dense indexed copying.
    fn supports_dense_indexed_copy(&self) -> bool {
        false
    }

    /// Set the source array.
    ///
    /// Calls to [`Self::copy_rows`] will copy rows from this array into the
    /// current in-progress array
    fn set_source(&mut self, source: Option<ArrayRef>);

    /// Copy rows from the current source array into the in-progress array
    ///
    /// Note: The source array is set by [`Self::set_source`].
    ///
    /// Return an error if the source array is not set
    fn copy_rows(&mut self, offset: usize, len: usize) -> Result<(), ArrowError>;

    /// Copy rows selected by `filter` from the current source array.
    ///
    /// The default implementation calls [`Self::copy_rows_by_selection`]
    fn copy_rows_by_filter(&mut self, filter: &FilterPredicate) -> Result<(), ArrowError> {
        self.copy_rows_by_selection(filter.selection())
    }

    /// Copy rows selected by a [`FilterPredicate`] from `source`.
    ///
    /// Unlike the other copy methods, the source array is passed in directly,
    /// which allows implementations more flexibility. The default
    /// implementation simply sets `source` via [`Self::set_source`] and then
    /// calls [`Self::copy_rows_by_filter`].
    fn copy_rows_by_filter_from(
        &mut self,
        source: ArrayRef,
        filter: &FilterPredicate,
    ) -> Result<(), ArrowError> {
        self.set_source(Some(source));
        let result = self.copy_rows_by_filter(filter);
        self.set_source(None);
        result
    }

    /// Copy rows described by a [`FilterSelection`] from the current source array.
    ///
    /// You typically get a [`FilterSelection`] from [`FilterPredicate::selection`].
    ///
    /// Note: The source array is set by [`Self::set_source`].
    fn copy_rows_by_selection(&mut self, selection: FilterSelection<'_>) -> Result<(), ArrowError> {
        match selection {
            FilterSelection::None => Ok(()),
            FilterSelection::All { len } => self.copy_rows(0, len),
            FilterSelection::Slices(slices) => {
                slices.try_for_each(|(start, end)| self.copy_rows(start, end - start))
            }
            FilterSelection::Indices(indices) => indices.try_for_each(|idx| self.copy_rows(idx, 1)),
        }
    }

    /// Copy rows at `indices` from `source` into the in-progress array.
    ///
    /// # Safety
    ///
    /// `indices` must not contain nulls, and every value must be less than
    /// `source.len()`. Specialized implementations may use unchecked indexing.
    unsafe fn copy_rows_by_indices(
        &mut self,
        source: &ArrayRef,
        indices: &UInt32Array,
    ) -> Result<(), ArrowError> {
        if indices.is_empty() {
            return Ok(());
        }
        let taken = take(
            source.as_ref(),
            indices,
            Some(TakeOptions { check_bounds: true }),
        )?;
        self.set_source(Some(taken));
        let result = self.copy_rows(0, indices.len());
        self.set_source(None);
        result
    }

    /// What the rows of `source` count as against a byte target
    fn source_bytes(&self, source: &dyn Array) -> RowBytes {
        let bytes = array_bytes(source);
        RowBytes {
            whole_bytes: bytes,
            split_bytes: bytes,
            batch_rows: source.len(),
            ..Default::default()
        }
    }

    /// Called before the first rows of each array are copied.
    ///
    /// The array is expected to hold `rows` rows. If `compact`, it also owns
    /// its buffers: it copies rows rather than keep the buffers of a source
    /// alive for a part of the source's rows.
    fn start_array(&mut self, _rows: usize, _compact: bool) {}

    /// Finish the currently in-progress array and return it as an `ArrayRef`
    fn finish(&mut self) -> Result<ArrayRef, ArrowError>;

    /// Get the number of bytes this array is using
    fn size(&self) -> usize;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::concat::concat_batches;
    use crate::filter::filter_record_batch;
    use crate::take::take_record_batch;
    use arrow_array::builder::StringViewBuilder;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, UInt8Type};
    use arrow_array::{
        BinaryViewArray, DictionaryArray, FixedSizeBinaryArray, Int16Array, Int32Array,
        Int32RunArray, Int64Array, ListArray, ListViewArray, RecordBatchOptions, RunArray,
        StringArray, StringViewArray, StructArray, TimestampNanosecondArray, UInt8Array,
        UInt16Array, UInt32Array, UInt64Array, make_array, new_empty_array, record_batch,
    };
    use arrow_buffer::{BooleanBufferBuilder, Buffer, OffsetBuffer};
    use arrow_schema::{DataType, Field, Schema};
    use rand::{RngExt, SeedableRng};
    use std::ops::Range;

    #[test]
    fn test_coalesce() {
        let batch = uint32_batch(0..8);
        Test::new("coalesce")
            .with_batches(std::iter::repeat_n(batch, 10))
            // expected output is exactly 21 rows (except for the final batch)
            .with_batch_size(21)
            .with_expected_output_sizes(vec![21, 21, 21, 17])
            .run();
    }

    #[test]
    fn test_coalesce_one_by_one() {
        let batch = uint32_batch(0..1); // single row input
        Test::new("coalesce_one_by_one")
            .with_batches(std::iter::repeat_n(batch, 97))
            // expected output is exactly 20 rows (except for the final batch)
            .with_batch_size(20)
            .with_expected_output_sizes(vec![20, 20, 20, 20, 17])
            .run();
    }

    #[test]
    fn test_coalesce_empty() {
        let schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::UInt32, false)]));

        Test::new("coalesce_empty")
            .with_batches(vec![])
            .with_schema(schema)
            .with_batch_size(21)
            .with_expected_output_sizes(vec![])
            .run();
    }

    #[test]
    fn test_coalesce_error_includes_column_name() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, false),
            Field::new(
                "b",
                DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8)),
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from_iter_values(std::iter::repeat_n("a", 256))),
                Arc::new(DictionaryArray::<UInt8Type>::new(
                    UInt8Array::from_iter_values(0..=u8::MAX),
                    Arc::new(StringArray::from_iter_values(
                        (0..=u8::MAX).map(|i| i.to_string()),
                    )),
                )),
            ],
        )
        .unwrap();
        let overflow = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["a"])),
                Arc::new(DictionaryArray::<UInt8Type>::new(
                    UInt8Array::from(vec![0]),
                    Arc::new(StringArray::from(vec!["overflow"])),
                )),
            ],
        )
        .unwrap();

        let mut coalescer = BatchCoalescer::new(schema, 258);
        coalescer.push_batch(batch).unwrap();
        coalescer.push_batch(overflow).unwrap();
        let err = coalescer.finish_buffered_batch().unwrap_err();

        assert_eq!(
            err.to_string(),
            "Compute error: Failed to concatenate column 'b': Dictionary key bigger than the key type"
        );
    }

    #[test]
    fn test_sparse_filter_copy_threshold() {
        assert!(should_use_sparse_filter_copy(8192, 8));
        assert!(should_use_sparse_filter_copy(8192, 81));
        assert!(!should_use_sparse_filter_copy(8192, 819));
        assert!(!should_use_sparse_filter_copy(8192, 6553));
    }

    #[test]
    fn test_indexed_copy_thresholds() {
        assert!(should_use_indexed_copy(8192, 4096));
        assert!(!should_use_indexed_copy(8192, 4097));
        assert!(should_use_byte_view_indexed_copy(8192, 512));
        assert!(!should_use_byte_view_indexed_copy(8192, 513));
        assert!(!should_use_byte_view_indexed_copy(8192, 819));
    }

    #[test]
    fn test_single_large_batch_greater_than_target() {
        // test a single large batch
        let batch = uint32_batch(0..4096);
        Test::new("coalesce_single_large_batch_greater_than_target")
            .with_batch(batch)
            .with_batch_size(1000)
            .with_expected_output_sizes(vec![1000, 1000, 1000, 1000, 96])
            .run();
    }

    #[test]
    fn test_single_large_batch_smaller_than_target() {
        // test a single large batch
        let batch = uint32_batch(0..4096);
        Test::new("coalesce_single_large_batch_smaller_than_target")
            .with_batch(batch)
            .with_batch_size(8192)
            .with_expected_output_sizes(vec![4096])
            .run();
    }

    #[test]
    fn test_single_large_batch_equal_to_target() {
        // test a single large batch
        let batch = uint32_batch(0..4096);
        Test::new("coalesce_single_large_batch_equal_to_target")
            .with_batch(batch)
            .with_batch_size(4096)
            .with_expected_output_sizes(vec![4096])
            .run();
    }

    #[test]
    fn test_single_large_batch_equally_divisible_in_target() {
        // test a single large batch
        let batch = uint32_batch(0..4096);
        Test::new("coalesce_single_large_batch_equally_divisible_in_target")
            .with_batch(batch)
            .with_batch_size(1024)
            .with_expected_output_sizes(vec![1024, 1024, 1024, 1024])
            .run();
    }

    #[test]
    fn test_empty_schema() {
        let schema = Schema::empty();
        let batch = RecordBatch::new_empty(schema.into());
        Test::new("coalesce_empty_schema")
            .with_batch(batch)
            .with_expected_output_sizes(vec![])
            .run();
    }

    /// Coalesce multiple batches, 80k rows, with a 0.1% selectivity filter
    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_coalesce_filtered_001() {
        let mut filter_builder = RandomFilterBuilder {
            num_rows: 8000,
            selectivity: 0.001,
            seed: 0,
        };

        // add 10 batches of 8000 rows each
        // 80k rows, selecting 0.1% means 80 rows
        // not exactly 80 as the rows are random;
        let mut test = Test::new("coalesce_filtered_001");
        for _ in 0..10 {
            test = test
                .with_batch(multi_column_batch(0..8000))
                .with_filter(filter_builder.next_filter())
        }
        test.with_batch_size(15)
            .with_expected_output_sizes(vec![15, 15, 15, 13])
            .run();
    }

    /// Coalesce multiple batches, 80k rows, with a 1% selectivity filter
    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_coalesce_filtered_01() {
        let mut filter_builder = RandomFilterBuilder {
            num_rows: 8000,
            selectivity: 0.01,
            seed: 0,
        };

        // add 10 batches of 8000 rows each
        // 80k rows, selecting 1% means 800 rows
        // not exactly 800 as the rows are random;
        let mut test = Test::new("coalesce_filtered_01");
        for _ in 0..10 {
            test = test
                .with_batch(multi_column_batch(0..8000))
                .with_filter(filter_builder.next_filter())
        }
        test.with_batch_size(128)
            .with_expected_output_sizes(vec![128, 128, 128, 128, 128, 128, 15])
            .run();
    }

    /// Coalesce multiple batches, 80k rows, with a 10% selectivity filter
    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_coalesce_filtered_10() {
        let mut filter_builder = RandomFilterBuilder {
            num_rows: 8000,
            selectivity: 0.1,
            seed: 0,
        };

        // add 10 batches of 8000 rows each
        // 80k rows, selecting 10% means 8000 rows
        // not exactly 800 as the rows are random;
        let mut test = Test::new("coalesce_filtered_10");
        for _ in 0..10 {
            test = test
                .with_batch(multi_column_batch(0..8000))
                .with_filter(filter_builder.next_filter())
        }
        test.with_batch_size(1024)
            .with_expected_output_sizes(vec![1024, 1024, 1024, 1024, 1024, 1024, 1024, 840])
            .run();
    }

    /// Coalesce multiple batches, 8k rows, with a 90% selectivity filter
    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_coalesce_filtered_90() {
        let mut filter_builder = RandomFilterBuilder {
            num_rows: 800,
            selectivity: 0.90,
            seed: 0,
        };

        // add 10 batches of 800 rows each
        // 8k rows, selecting 99% means 7200 rows
        // not exactly 7200 as the rows are random;
        let mut test = Test::new("coalesce_filtered_90");
        for _ in 0..10 {
            test = test
                .with_batch(multi_column_batch(0..800))
                .with_filter(filter_builder.next_filter())
        }
        test.with_batch_size(1024)
            .with_expected_output_sizes(vec![1024, 1024, 1024, 1024, 1024, 1024, 1024, 13])
            .run();
    }

    /// Coalesce multiple batches, 8k rows, with mixed filers, including 100%
    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_coalesce_filtered_mixed() {
        let mut filter_builder = RandomFilterBuilder {
            num_rows: 800,
            selectivity: 0.90,
            seed: 0,
        };

        let mut test = Test::new("coalesce_filtered_mixed");
        for _ in 0..3 {
            // also add in a batch that selects almost all rows and when
            // sliced will have some batches that are entirely used
            let mut all_filter_builder = BooleanBufferBuilder::new(1000);
            all_filter_builder.append_n(500, true);
            all_filter_builder.append_n(1, false);
            all_filter_builder.append_n(499, false);
            let all_filter = all_filter_builder.build();

            test = test
                .with_batch(multi_column_batch(0..1000))
                .with_filter(BooleanArray::from(all_filter))
                .with_batch(multi_column_batch(0..800))
                .with_filter(filter_builder.next_filter());
            // decrease selectivity
            filter_builder.selectivity *= 0.6;
        }

        // use a small batch size to ensure the filter is appended in slices
        // and some of those slides will select the entire thing.
        test.with_batch_size(250)
            .with_expected_output_sizes(vec![
                250, 250, 250, 250, 250, 250, 250, 250, 250, 250, 250, 179,
            ])
            .run();
    }

    #[test]
    fn test_push_batch_with_filter_builder() {
        let batch = record_batch!(("a", Int32, [1, 2, 3, 4])).unwrap();
        // The null is not selected, so the filter selects two rows.
        let filter = BooleanArray::from(vec![Some(true), None, Some(false), Some(true)]);
        let expected = record_batch!(("a", Int32, [1, 4])).unwrap();

        // SAFETY: the count matches the filter.
        let with_count = unsafe { FilterBuilder::new(&filter).with_count(2) };
        // The coalescer does not optimize a single primitive column itself, so
        // this covers a predicate that only the caller optimized.
        let optimized = FilterBuilder::new(&filter).optimize();
        for filter_builder in [with_count, optimized] {
            let mut coalescer = BatchCoalescer::new(batch.schema(), 10);
            coalescer
                .push_batch_with_filter_builder(batch.clone(), filter_builder)
                .unwrap();
            coalescer.finish_buffered_batch().unwrap();
            assert_eq!(coalescer.next_completed_batch().unwrap(), expected);
            assert!(coalescer.next_completed_batch().is_none());
        }
    }

    #[test]
    fn test_coalesce_non_null() {
        Test::new("coalesce_non_null")
            // 4040 rows of unit32
            .with_batch(uint32_batch_non_null(0..3000))
            .with_batch(uint32_batch_non_null(0..1040))
            .with_batch_size(1024)
            .with_expected_output_sizes(vec![1024, 1024, 1024, 968])
            .run();
    }
    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_utf8_split() {
        Test::new("coalesce_utf8")
            // 4040 rows of utf8 strings in total, split into batches of 1024
            .with_batch(utf8_batch(0..3000))
            .with_batch(utf8_batch(0..1040))
            .with_batch_size(1024)
            .with_expected_output_sizes(vec![1024, 1024, 1024, 968])
            .run();
    }

    #[test]
    fn test_string_view_no_views() {
        let output_batches = Test::new("coalesce_string_view_no_views")
            // both input batches have no views, so no need to compact
            .with_batch(stringview_batch([Some("foo"), Some("bar")]))
            .with_batch(stringview_batch([Some("baz"), Some("qux")]))
            .with_expected_output_sizes(vec![4])
            .run();

        expect_buffer_layout(
            col_as_string_view("c0", output_batches.first().unwrap()),
            vec![],
        );
    }

    #[test]
    fn test_string_view_batch_small_no_compact() {
        // view with only short strings (no buffers) --> no need to compact
        let batch = stringview_batch_repeated(1000, [Some("a"), Some("b"), Some("c")]);
        let output_batches = Test::new("coalesce_string_view_batch_small_no_compact")
            .with_batch(batch.clone())
            .with_expected_output_sizes(vec![1000])
            .run();

        let array = col_as_string_view("c0", &batch);
        let gc_array = col_as_string_view("c0", output_batches.first().unwrap());
        assert_eq!(array.data_buffers().len(), 0);
        assert_eq!(array.data_buffers().len(), gc_array.data_buffers().len()); // no compaction

        expect_buffer_layout(gc_array, vec![]);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_string_view_batch_large_no_compact() {
        // view with large strings (has buffers) but full --> no need to compact
        let batch = stringview_batch_repeated(1000, [Some("This string is longer than 12 bytes")]);
        let output_batches = Test::new("coalesce_string_view_batch_large_no_compact")
            .with_batch(batch.clone())
            .with_batch_size(1000)
            .with_expected_output_sizes(vec![1000])
            .run();

        let array = col_as_string_view("c0", &batch);
        let gc_array = col_as_string_view("c0", output_batches.first().unwrap());
        assert_eq!(array.data_buffers().len(), 5);
        assert_eq!(array.data_buffers().len(), gc_array.data_buffers().len()); // no compaction

        expect_buffer_layout(
            gc_array,
            vec![
                ExpectedLayout {
                    len: 8190,
                    capacity: 8192,
                },
                ExpectedLayout {
                    len: 8190,
                    capacity: 8192,
                },
                ExpectedLayout {
                    len: 8190,
                    capacity: 8192,
                },
                ExpectedLayout {
                    len: 8190,
                    capacity: 8192,
                },
                ExpectedLayout {
                    len: 2240,
                    capacity: 8192,
                },
            ],
        );
    }

    #[test]
    fn test_string_view_batch_small_with_buffers_no_compact() {
        // view with buffers but only short views
        let short_strings = std::iter::repeat(Some("SmallString"));
        let long_strings = std::iter::once(Some("This string is longer than 12 bytes"));
        // 20 short strings, then a long ones
        let values = short_strings.take(20).chain(long_strings);
        let batch = stringview_batch_repeated(1000, values)
            // take only 10 short strings (no long ones)
            .slice(5, 10);
        let output_batches = Test::new("coalesce_string_view_batch_small_with_buffers_no_compact")
            .with_batch(batch.clone())
            .with_batch_size(1000)
            .with_expected_output_sizes(vec![10])
            .run();

        let array = col_as_string_view("c0", &batch);
        let gc_array = col_as_string_view("c0", output_batches.first().unwrap());
        assert_eq!(array.data_buffers().len(), 1); // input has one buffer
        assert_eq!(gc_array.data_buffers().len(), 0); // output has no buffers as only short strings
    }

    #[test]
    fn test_string_view_batch_large_slice_compact() {
        // view with large strings (has buffers) and only partially used  --> no need to compact
        let batch = stringview_batch_repeated(1000, [Some("This string is longer than 12 bytes")])
            // slice only 22 rows, so most of the buffer is not used
            .slice(11, 22);

        let output_batches = Test::new("coalesce_string_view_batch_large_slice_compact")
            .with_batch(batch.clone())
            .with_batch_size(1000)
            .with_expected_output_sizes(vec![22])
            .run();

        let array = col_as_string_view("c0", &batch);
        let gc_array = col_as_string_view("c0", output_batches.first().unwrap());
        assert_eq!(array.data_buffers().len(), 5);

        expect_buffer_layout(
            gc_array,
            vec![ExpectedLayout {
                len: 770,
                capacity: 8192,
            }],
        );
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_string_view_mixed() {
        let large_view_batch =
            stringview_batch_repeated(1000, [Some("This string is longer than 12 bytes")]);
        let small_view_batch = stringview_batch_repeated(1000, [Some("SmallString")]);
        let mixed_batch = stringview_batch_repeated(
            1000,
            [Some("This string is longer than 12 bytes"), Some("Small")],
        );
        let mixed_batch_nulls = stringview_batch_repeated(
            1000,
            [
                Some("This string is longer than 12 bytes"),
                Some("Small"),
                None,
            ],
        );

        // Several batches with mixed inline / non inline
        // 4k rows in
        let output_batches = Test::new("coalesce_string_view_mixed")
            .with_batch(large_view_batch.clone())
            .with_batch(small_view_batch)
            // this batch needs to be compacted (less than 1/2 full)
            .with_batch(large_view_batch.slice(10, 20))
            .with_batch(mixed_batch_nulls)
            // this batch needs to be compacted (less than 1/2 full)
            .with_batch(large_view_batch.slice(10, 20))
            .with_batch(mixed_batch)
            .with_expected_output_sizes(vec![1024, 1024, 1024, 968])
            .run();

        expect_buffer_layout(
            col_as_string_view("c0", output_batches.first().unwrap()),
            vec![
                ExpectedLayout {
                    len: 8190,
                    capacity: 8192,
                },
                ExpectedLayout {
                    len: 8190,
                    capacity: 8192,
                },
                ExpectedLayout {
                    len: 8190,
                    capacity: 8192,
                },
                ExpectedLayout {
                    len: 8190,
                    capacity: 8192,
                },
                ExpectedLayout {
                    len: 2240,
                    capacity: 8192,
                },
            ],
        );
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_string_view_many_small_compact() {
        // 200 rows alternating long (28) and short (≤12) strings.
        // Only the 100 long strings go into data buffers: 100 × 28 = 2800.
        let batch = stringview_batch_repeated(
            200,
            [Some("This string is 28 bytes long"), Some("small string")],
        );
        let output_batches = Test::new("coalesce_string_view_many_small_compact")
            // First allocated buffer is 8kb.
            // Appending 10 batches of 2800 bytes will use 2800 * 10 = 14kb (8kb, an 16kb and 32kbkb)
            .with_batch(batch.clone())
            .with_batch(batch.clone())
            .with_batch(batch.clone())
            .with_batch(batch.clone())
            .with_batch(batch.clone())
            .with_batch(batch.clone())
            .with_batch(batch.clone())
            .with_batch(batch.clone())
            .with_batch(batch.clone())
            .with_batch(batch.clone())
            .with_batch_size(8000)
            .with_expected_output_sizes(vec![2000]) // only 1000 rows total
            .run();

        // expect a nice even distribution of buffers
        expect_buffer_layout(
            col_as_string_view("c0", output_batches.first().unwrap()),
            vec![
                ExpectedLayout {
                    len: 8176,
                    capacity: 8192,
                },
                ExpectedLayout {
                    len: 16380,
                    capacity: 16384,
                },
                ExpectedLayout {
                    len: 3444,
                    capacity: 32768,
                },
            ],
        );
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_string_view_many_small_boundary() {
        // The strings are designed to exactly fit into buffers that are powers of 2 long
        let batch = stringview_batch_repeated(100, [Some("This string is a power of two=32")]);
        let output_batches = Test::new("coalesce_string_view_many_small_boundary")
            .with_batches(std::iter::repeat_n(batch, 20))
            .with_batch_size(900)
            .with_expected_output_sizes(vec![900, 900, 200])
            .run();

        // expect each buffer to be entirely full except the last one
        expect_buffer_layout(
            col_as_string_view("c0", output_batches.first().unwrap()),
            vec![
                ExpectedLayout {
                    len: 8192,
                    capacity: 8192,
                },
                ExpectedLayout {
                    len: 16384,
                    capacity: 16384,
                },
                ExpectedLayout {
                    len: 4224,
                    capacity: 32768,
                },
            ],
        );
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_string_view_large_small() {
        // The strings are 37 bytes long, so each batch has 100 * 28 = 2800 bytes
        let mixed_batch = stringview_batch_repeated(
            200,
            [Some("This string is 28 bytes long"), Some("small string")],
        );
        // These strings aren't copied, this array has an 8k buffer
        let all_large = stringview_batch_repeated(
            50,
            [Some(
                "This buffer has only large strings in it so there are no buffer copies",
            )],
        );

        let output_batches = Test::new("coalesce_string_view_large_small")
            // First allocated buffer is 8kb.
            // Appending five batches of 2800 bytes will use 2800 * 10 = 28kb (8kb, an 16kb and 32kbkb)
            .with_batch(mixed_batch.clone())
            .with_batch(mixed_batch.clone())
            .with_batch(all_large.clone())
            .with_batch(mixed_batch.clone())
            .with_batch(all_large.clone())
            .with_batch(mixed_batch.clone())
            .with_batch(mixed_batch.clone())
            .with_batch(all_large.clone())
            .with_batch(mixed_batch.clone())
            .with_batch(all_large.clone())
            .with_batch_size(8000)
            .with_expected_output_sizes(vec![1400])
            .run();

        expect_buffer_layout(
            col_as_string_view("c0", output_batches.first().unwrap()),
            vec![
                ExpectedLayout {
                    len: 8190,
                    capacity: 8192,
                },
                ExpectedLayout {
                    len: 16366,
                    capacity: 16384,
                },
                ExpectedLayout {
                    len: 6244,
                    capacity: 32768,
                },
            ],
        );
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_binary_view() {
        let values: Vec<Option<&[u8]>> = vec![
            Some(b"foo"),
            None,
            Some(b"A longer string that is more than 12 bytes"),
        ];

        let binary_view =
            BinaryViewArray::from_iter(std::iter::repeat(values.iter()).flatten().take(1000));
        let batch =
            RecordBatch::try_from_iter(vec![("c0", Arc::new(binary_view) as ArrayRef)]).unwrap();

        Test::new("coalesce_binary_view")
            .with_batch(batch.clone())
            .with_batch(batch.clone())
            .with_batch_size(512)
            .with_expected_output_sizes(vec![512, 512, 512, 464])
            .run();
    }

    #[test]
    fn test_binary_view_filtered() {
        let values: Vec<Option<&[u8]>> = vec![
            Some(b"foo"),
            None,
            Some(b"A longer string that is more than 12 bytes"),
        ];

        let binary_view =
            BinaryViewArray::from_iter(std::iter::repeat(values.iter()).flatten().take(1000));
        let batch =
            RecordBatch::try_from_iter(vec![("c0", Arc::new(binary_view) as ArrayRef)]).unwrap();
        let filter = sparse_filter(1000);

        Test::new("coalesce_binary_view_filtered")
            .with_batch(batch.clone())
            .with_filter(filter.clone())
            .with_batch(batch)
            .with_filter(filter)
            .with_batch_size(256)
            .with_expected_output_sizes(vec![250])
            .run();
    }

    #[test]
    fn test_binary_view_filtered_inline() {
        let values: Vec<Option<&[u8]>> = vec![Some(b"foo"), None, Some(b"barbaz")];

        let binary_view =
            BinaryViewArray::from_iter(std::iter::repeat(values.iter()).flatten().take(1000));
        let batch =
            RecordBatch::try_from_iter(vec![("c0", Arc::new(binary_view) as ArrayRef)]).unwrap();
        let filter = sparse_filter(1000);

        Test::new("coalesce_binary_view_filtered_inline")
            .with_batch(batch.clone())
            .with_filter(filter.clone())
            .with_batch(batch)
            .with_filter(filter)
            .with_batch_size(300)
            .with_expected_output_sizes(vec![250])
            .run();
    }

    #[test]
    fn test_string_view_filtered_inline() {
        let values: Vec<Option<&str>> = vec![Some("foo"), None, Some("barbaz")];

        let string_view =
            StringViewArray::from_iter(std::iter::repeat(values.iter()).flatten().take(1000));
        let batch =
            RecordBatch::try_from_iter(vec![("c0", Arc::new(string_view) as ArrayRef)]).unwrap();
        let filter = sparse_filter(1000);

        Test::new("coalesce_string_view_filtered_inline")
            .with_batch(batch.clone())
            .with_filter(filter.clone())
            .with_batch(batch)
            .with_filter(filter)
            .with_batch_size(300)
            .with_expected_output_sizes(vec![250])
            .run();
    }

    #[test]
    fn test_mixed_inline_binary_view_filtered() {
        let int_values =
            Int32Array::from_iter((0..1000).map(|v| if v % 5 == 0 { None } else { Some(v) }));
        let float_values = arrow_array::Float64Array::from_iter((0..1000).map(|v| Some(v as f64)));
        let binary_values: Vec<Option<&[u8]>> = vec![Some(b"foo"), None, Some(b"barbaz")];
        let binary_view = BinaryViewArray::from_iter(
            std::iter::repeat(binary_values.iter()).flatten().take(1000),
        );

        let batch = RecordBatch::try_from_iter(vec![
            ("i", Arc::new(int_values) as ArrayRef),
            ("f", Arc::new(float_values) as ArrayRef),
            ("b", Arc::new(binary_view) as ArrayRef),
        ])
        .unwrap();

        let filter = sparse_filter(1000);

        Test::new("coalesce_mixed_inline_binary_view_filtered")
            .with_batch(batch.clone())
            .with_filter(filter.clone())
            .with_batch(batch)
            .with_filter(filter)
            .with_batch_size(300)
            .with_expected_output_sizes(vec![250])
            .run();
    }

    #[test]
    fn test_mixed_inline_string_view_filtered() {
        let int_values =
            Int32Array::from_iter((0..1000).map(|v| if v % 5 == 0 { None } else { Some(v) }));
        let float_values = arrow_array::Float64Array::from_iter((0..1000).map(|v| Some(v as f64)));
        let string_values: Vec<Option<&str>> = vec![Some("foo"), None, Some("barbaz")];
        let string_view = StringViewArray::from_iter(
            std::iter::repeat(string_values.iter()).flatten().take(1000),
        );

        let batch = RecordBatch::try_from_iter(vec![
            ("i", Arc::new(int_values) as ArrayRef),
            ("f", Arc::new(float_values) as ArrayRef),
            ("s", Arc::new(string_view) as ArrayRef),
        ])
        .unwrap();

        let filter = sparse_filter(1000);

        Test::new("coalesce_mixed_inline_string_view_filtered")
            .with_batch(batch.clone())
            .with_filter(filter.clone())
            .with_batch(batch)
            .with_filter(filter)
            .with_batch_size(300)
            .with_expected_output_sizes(vec![250])
            .run();
    }

    #[test]
    fn test_inline_binary_view_sparse() {
        // All-inline binary views (<=12 bytes) + 5% selectivity
        let values: Vec<Option<&[u8]>> = vec![Some(b"foo"), None, Some(b"barbaz")];
        let binary_view =
            BinaryViewArray::from_iter(std::iter::repeat(values.iter()).flatten().take(1000));
        let batch =
            RecordBatch::try_from_iter(vec![("c0", Arc::new(binary_view) as ArrayRef)]).unwrap();
        let filter = very_sparse_filter(1000);

        Test::new("inline_binary_view_sparse")
            .with_batch(batch.clone())
            .with_filter(filter.clone())
            .with_batch(batch)
            .with_filter(filter)
            .with_batch_size(1024)
            .with_expected_output_sizes(vec![100])
            .run();
    }

    #[test]
    fn test_inline_string_view_sparse() {
        let values: Vec<Option<&str>> = vec![Some("foo"), None, Some("barbaz")];
        let string_view =
            StringViewArray::from_iter(std::iter::repeat(values.iter()).flatten().take(1000));
        let batch =
            RecordBatch::try_from_iter(vec![("c0", Arc::new(string_view) as ArrayRef)]).unwrap();
        let filter = very_sparse_filter(1000);

        Test::new("inline_string_view_sparse")
            .with_batch(batch.clone())
            .with_filter(filter.clone())
            .with_batch(batch)
            .with_filter(filter)
            .with_batch_size(1024)
            .with_expected_output_sizes(vec![100])
            .run();
    }

    #[test]
    fn test_inline_mixed_sparse() {
        // Mixing primitives with inline views exercises materialized `Indices`
        // selection for both the primitive and the byte-view.
        let int_values =
            Int32Array::from_iter((0..1000).map(|v| if v % 5 == 0 { None } else { Some(v) }));
        let float_values = arrow_array::Float64Array::from_iter((0..1000).map(|v| Some(v as f64)));
        let string_values: Vec<Option<&str>> = vec![Some("foo"), None, Some("barbaz")];
        let string_view = StringViewArray::from_iter(
            std::iter::repeat(string_values.iter()).flatten().take(1000),
        );
        let binary_values: Vec<Option<&[u8]>> = vec![Some(b"x"), None, Some(b"abcdef")];
        let binary_view = BinaryViewArray::from_iter(
            std::iter::repeat(binary_values.iter()).flatten().take(1000),
        );

        let batch = RecordBatch::try_from_iter(vec![
            ("i", Arc::new(int_values) as ArrayRef),
            ("f", Arc::new(float_values) as ArrayRef),
            ("s", Arc::new(string_view) as ArrayRef),
            ("b", Arc::new(binary_view) as ArrayRef),
        ])
        .unwrap();
        let filter = very_sparse_filter(1000);

        Test::new("inline_mixed_sparse")
            .with_batch(batch.clone())
            .with_filter(filter.clone())
            .with_batch(batch)
            .with_filter(filter)
            .with_batch_size(1024)
            .with_expected_output_sizes(vec![100])
            .run();
    }

    #[test]
    fn test_inline_crosses_target_batch_size() {
        // Each 1000-row batch selects 50 rows; target_batch_size 100
        // exercises intermediate batch flushing batch (not just the final
        // flush).
        let values: Vec<Option<&[u8]>> = vec![Some(b"foo"), None, Some(b"barbaz")];
        let make_batch = || {
            let binary_view =
                BinaryViewArray::from_iter(std::iter::repeat(values.iter()).flatten().take(1000));
            RecordBatch::try_from_iter(vec![("c0", Arc::new(binary_view) as ArrayRef)]).unwrap()
        };
        let filter = very_sparse_filter(1000);

        Test::new("inline_crosses_target_batch_size")
            .with_batch(make_batch())
            .with_filter(filter.clone())
            .with_batch(make_batch())
            .with_filter(filter.clone())
            .with_batch(make_batch())
            .with_filter(filter)
            .with_batch_size(100)
            .with_expected_output_sizes(vec![100, 50])
            .run();
    }

    #[test]
    fn test_inline_filter_rejects_filter_longer_than_batch() {
        let values: Vec<Option<&[u8]>> = vec![Some(b"foo"), Some(b"bar")];
        let binary_view = BinaryViewArray::from_iter(values);
        let batch =
            RecordBatch::try_from_iter(vec![("c0", Arc::new(binary_view) as ArrayRef)]).unwrap();
        let filter = BooleanArray::from(vec![true, false, true]);

        let mut coalescer = BatchCoalescer::new(batch.schema(), 100);
        let result = coalescer.push_batch_with_filter(batch, &filter);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("Filter predicate of length 3 is larger than target array of length 2"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_mixed_boolean_inline_string_view_filtered() {
        let bool_values = BooleanArray::from_iter((0..1000).map(|v| Some(v % 3 == 0)));
        let string_values: Vec<Option<&str>> = vec![Some("foo"), None, Some("barbaz")];
        let string_view = StringViewArray::from_iter(
            std::iter::repeat(string_values.iter()).flatten().take(1000),
        );

        let batch = RecordBatch::try_from_iter(vec![
            ("b", Arc::new(bool_values) as ArrayRef),
            ("s", Arc::new(string_view) as ArrayRef),
        ])
        .unwrap();

        let filter = sparse_filter(1000);

        Test::new("coalesce_mixed_boolean_inline_string_view_filtered")
            .with_batch(batch.clone())
            .with_filter(filter.clone())
            .with_batch(batch)
            .with_filter(filter)
            .with_batch_size(300)
            .with_expected_output_sizes(vec![250])
            .run();
    }

    #[test]
    fn test_filter_fast_path_schema_capability() {
        let supported = Arc::new(Schema::new(vec![
            Field::new("primitive", DataType::UInt32, false),
            Field::new("utf8_view", DataType::Utf8View, true),
            Field::new("binary_view", DataType::BinaryView, true),
            Field::new("list", DataType::new_list(DataType::Int32, true), true),
            Field::new(
                "large_list",
                DataType::new_large_list(DataType::Utf8, true),
                true,
            ),
        ]));
        let coalescer = BatchCoalescer::new(supported, 100);
        assert!(!coalescer.has_non_specialized_filter_columns);
        assert!(!coalescer.has_byte_array_columns);

        let utf8 = Arc::new(Schema::new(vec![Field::new("utf8", DataType::Utf8, true)]));
        let coalescer = BatchCoalescer::new(utf8, 100);
        assert!(!coalescer.has_non_specialized_filter_columns);
        assert!(coalescer.has_byte_array_columns);

        let boolean = Arc::new(Schema::new(vec![Field::new(
            "boolean",
            DataType::Boolean,
            true,
        )]));
        let coalescer = BatchCoalescer::new(boolean, 100);
        assert!(!coalescer.has_non_specialized_filter_columns);
    }

    #[test]
    fn test_dense_indexed_copy_capability() {
        let cases = [
            (DataType::Int32, true),
            (DataType::Utf8View, true),
            (DataType::BinaryView, true),
            (
                DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8)),
                true,
            ),
            (DataType::Boolean, true),
            (DataType::Utf8, true),
            (DataType::FixedSizeBinary(4), false),
            (DataType::new_list(DataType::Int32, true), false),
            (DataType::Null, false),
        ];

        for (data_type, expected) in cases {
            let in_progress = create_in_progress_array(&data_type, 100);
            assert_eq!(
                in_progress.supports_dense_indexed_copy(),
                expected,
                "unexpected capability for {data_type}"
            );
        }
    }

    fn sparse_filter_byte_array_input() -> (RecordBatch, BooleanArray) {
        let mut strings = vec![Some("padding"); 4096];
        strings[..4].copy_from_slice(&[Some("zero"), None, Some("two"), Some("three")]);
        let batch = RecordBatch::try_from_iter([(
            "bytes",
            Arc::new(StringArray::from(strings)) as ArrayRef,
        )])
        .unwrap();
        let filter = BooleanArray::from_iter((0..batch.num_rows()).map(|idx| Some(idx < 4)));
        (batch, filter)
    }

    #[test]
    fn test_sparse_filter_byte_array_direct_copy() {
        let (batch, filter) = sparse_filter_byte_array_input();
        assert!(should_use_byte_array_direct_copy(batch.num_rows(), 4));

        let fallback_filter =
            BooleanArray::from_iter((0..batch.num_rows()).map(|idx| Some(idx < 5)));
        assert!(!should_use_byte_array_direct_copy(batch.num_rows(), 5));
        let mut coalescer = BatchCoalescer::new(batch.schema(), 6);
        coalescer
            .push_batch_with_filter(batch.clone(), &fallback_filter)
            .unwrap();
        coalescer.finish_buffered_batch().unwrap();
        let expected = filter_record_batch(&batch, &fallback_filter).unwrap();
        assert_eq!(coalescer.next_completed_batch().unwrap(), expected);

        Test::new("coalesce_sparse_filter_utf8_direct_copy")
            .with_batch(batch)
            .with_filter(filter)
            .with_batch_size(4)
            .with_expected_output_sizes([4])
            .run();
    }

    #[derive(Debug, Clone, PartialEq)]
    struct ExpectedLayout {
        len: usize,
        capacity: usize,
    }

    /// Asserts that the buffer layout of the specified StringViewArray matches the expected layout
    fn expect_buffer_layout(array: &StringViewArray, expected: Vec<ExpectedLayout>) {
        let actual = array
            .data_buffers()
            .iter()
            .map(|b| ExpectedLayout {
                len: b.len(),
                capacity: b.capacity(),
            })
            .collect::<Vec<_>>();

        assert_eq!(
            actual, expected,
            "Expected buffer layout {expected:#?} but got {actual:#?}"
        );
    }

    /// Test for [`BatchCoalescer`]
    ///
    /// Pushes the input batches to the coalescer and verifies that the resulting
    /// batches have the
    /// 1. expected number of rows
    /// 2. The same results when the batches are filtered using the filter kernel
    #[derive(Debug, Clone)]
    struct Test {
        /// A human readable name to assist in debugging
        name: String,
        /// Batches to feed to the coalescer.
        input_batches: Vec<RecordBatch>,
        /// Filters to apply to the corresponding input batches.
        ///
        /// If there are no filters for the input batches, the batch will be
        /// pushed as is.
        filters: Vec<BooleanArray>,
        /// The schema. If not provided, the first batch's schema is used.
        schema: Option<SchemaRef>,
        /// Expected output sizes of the resulting batches
        expected_output_sizes: Vec<usize>,
        /// target batch size (default to 1024)
        target_batch_size: usize,
    }

    impl Default for Test {
        fn default() -> Self {
            Self {
                name: String::new(),
                input_batches: vec![],
                filters: vec![],
                schema: None,
                expected_output_sizes: vec![],
                target_batch_size: 1024,
            }
        }
    }

    impl Test {
        fn new(name: impl Into<String>) -> Self {
            Self {
                name: name.into(),
                ..Self::default()
            }
        }

        /// Append the description to the test name
        fn with_description(mut self, description: &str) -> Self {
            self.name.push_str(": ");
            self.name.push_str(description);
            self
        }

        /// Set the target batch size
        fn with_batch_size(mut self, target_batch_size: usize) -> Self {
            self.target_batch_size = target_batch_size;
            self
        }

        /// Extend the input batches with `batch`
        fn with_batch(mut self, batch: RecordBatch) -> Self {
            self.input_batches.push(batch);
            self
        }

        /// Extend the filters with `filter`
        fn with_filter(mut self, filter: BooleanArray) -> Self {
            self.filters.push(filter);
            self
        }

        /// Replaces the input batches with `batches`
        fn with_batches(mut self, batches: impl IntoIterator<Item = RecordBatch>) -> Self {
            self.input_batches = batches.into_iter().collect();
            self
        }

        /// Specifies the schema for the test
        fn with_schema(mut self, schema: SchemaRef) -> Self {
            self.schema = Some(schema);
            self
        }

        /// Extends `sizes` to expected output sizes
        fn with_expected_output_sizes(mut self, sizes: impl IntoIterator<Item = usize>) -> Self {
            self.expected_output_sizes.extend(sizes);
            self
        }

        /// Runs the test -- see documentation on [`Test`] for details
        ///
        /// Returns the resulting output batches
        fn run(self) -> Vec<RecordBatch> {
            // Test several permutations of input batches:
            // 1. Removing nulls from some batches (test non-null fast paths)
            // 2. Empty batches
            // 3. One column (from the batch)
            let mut extra_tests = vec![];
            extra_tests.push(self.clone().make_half_non_nullable());
            extra_tests.push(self.clone().insert_empty_batches());
            let single_column_tests = self.make_single_column_tests();
            for test in single_column_tests {
                extra_tests.push(test.clone().make_half_non_nullable());
                extra_tests.push(test);
            }

            // Run original test case first, so any obvious errors are caught
            // by an easier to understand test case
            let results = self.run_inner();
            // Run the extra cases to expand coverage
            for extra in extra_tests {
                extra.run_inner();
            }

            results
        }

        /// Runs the current test instance
        fn run_inner(self) -> Vec<RecordBatch> {
            let expected_output = self.expected_output();
            let schema = self.schema();

            let Self {
                name,
                input_batches,
                filters,
                schema: _,
                target_batch_size,
                expected_output_sizes,
            } = self;

            println!("Running test '{name}'");

            let had_input = input_batches.iter().any(|b| b.num_rows() > 0);

            let mut coalescer = BatchCoalescer::new(Arc::clone(&schema), target_batch_size);

            // feed input batches and filters to the coalescer
            let mut filters = filters.into_iter();
            for batch in input_batches {
                if let Some(filter) = filters.next() {
                    coalescer.push_batch_with_filter(batch, &filter).unwrap();
                } else {
                    coalescer.push_batch(batch).unwrap();
                }
            }
            assert_eq!(schema, coalescer.schema());

            if had_input {
                assert!(!coalescer.is_empty(), "Coalescer should not be empty");
            } else {
                assert!(coalescer.is_empty(), "Coalescer should be empty");
            }

            coalescer.finish_buffered_batch().unwrap();
            if had_input {
                assert!(
                    coalescer.has_completed_batch(),
                    "Coalescer should have completed batches"
                );
            }

            let mut output_batches = vec![];
            while let Some(batch) = coalescer.next_completed_batch() {
                output_batches.push(batch);
            }

            // make sure we got the expected number of output batches and content
            let mut starting_idx = 0;
            let actual_output_sizes: Vec<usize> =
                output_batches.iter().map(|b| b.num_rows()).collect();
            assert_eq!(
                expected_output_sizes, actual_output_sizes,
                "Unexpected number of rows in output batches\n\
                Expected\n{expected_output_sizes:#?}\nActual:{actual_output_sizes:#?}"
            );
            let iter = expected_output_sizes
                .iter()
                .zip(output_batches.iter())
                .enumerate();

            // Verify that the actual contents of each output batch matches the expected output
            for (i, (expected_size, batch)) in iter {
                // compare the contents of the batch after normalization (using
                // `==` compares the underlying memory layout too)
                let expected_batch = expected_output.slice(starting_idx, *expected_size);
                let expected_batch = normalize_batch(expected_batch);
                let batch = normalize_batch(batch.clone());
                assert_eq!(
                    expected_batch, batch,
                    "Unexpected content in batch {i}:\
                    \n\nExpected:\n{expected_batch:#?}\n\nActual:\n{batch:#?}"
                );
                starting_idx += *expected_size;
            }
            output_batches
        }

        /// Return the expected output schema. If not overridden by `with_schema`, it
        /// returns the schema of the first input batch.
        fn schema(&self) -> SchemaRef {
            self.schema
                .clone()
                .unwrap_or_else(|| Arc::clone(&self.input_batches[0].schema()))
        }

        /// Returns the expected output as a single `RecordBatch`
        fn expected_output(&self) -> RecordBatch {
            let schema = self.schema();
            if self.filters.is_empty() {
                return concat_batches(&schema, &self.input_batches).unwrap();
            }

            let mut filters = self.filters.iter();
            let filtered_batches = self
                .input_batches
                .iter()
                .map(|batch| {
                    if let Some(filter) = filters.next() {
                        filter_record_batch(batch, filter).unwrap()
                    } else {
                        batch.clone()
                    }
                })
                .collect::<Vec<_>>();
            concat_batches(&schema, &filtered_batches).unwrap()
        }

        /// Return a copy of self where every other batch has had its nulls removed
        /// (there are often fast paths that are used when there are no nulls)
        fn make_half_non_nullable(mut self) -> Self {
            // remove the nulls from every other batch
            self.input_batches = self
                .input_batches
                .iter()
                .enumerate()
                .map(|(i, batch)| {
                    if i % 2 == 1 {
                        batch.clone()
                    } else {
                        Self::remove_nulls_from_batch(batch)
                    }
                })
                .collect();
            self.with_description("non-nullable")
        }

        /// Insert several empty batches into the input before each existing input
        fn insert_empty_batches(mut self) -> Self {
            let empty_batch = RecordBatch::new_empty(self.schema());
            self.input_batches = self
                .input_batches
                .into_iter()
                .flat_map(|batch| [empty_batch.clone(), batch])
                .collect();
            let empty_filters = BooleanArray::builder(0).finish();
            self.filters = self
                .filters
                .into_iter()
                .flat_map(|filter| [empty_filters.clone(), filter])
                .collect();
            self.with_description("empty batches inserted")
        }

        /// Sets one batch to be non-nullable by removing nulls from all columns
        fn remove_nulls_from_batch(batch: &RecordBatch) -> RecordBatch {
            let new_columns = batch
                .columns()
                .iter()
                .map(Self::remove_nulls_from_array)
                .collect::<Vec<_>>();
            let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
            RecordBatch::try_new_with_options(batch.schema(), new_columns, &options).unwrap()
        }

        fn remove_nulls_from_array(array: &ArrayRef) -> ArrayRef {
            make_array(array.to_data().into_builder().nulls(None).build().unwrap())
        }

        /// Returns a set of tests where each test that is the sae as self, but
        /// has a single column from the original input batch
        ///
        /// This can be useful to single column optimizations, specifically
        /// filter optimization.
        fn make_single_column_tests(&self) -> Vec<Self> {
            let original_schema = self.schema();
            let mut new_tests = vec![];
            for column in original_schema.fields() {
                let single_column_schema = Arc::new(Schema::new(vec![column.clone()]));

                let single_column_batches = self.input_batches.iter().map(|batch| {
                    let single_column = batch.column_by_name(column.name()).unwrap();
                    RecordBatch::try_new(
                        Arc::clone(&single_column_schema),
                        vec![single_column.clone()],
                    )
                    .unwrap()
                });

                let single_column_test = self
                    .clone()
                    .with_schema(Arc::clone(&single_column_schema))
                    .with_batches(single_column_batches)
                    .with_description("single column")
                    .with_description(column.name());

                new_tests.push(single_column_test);
            }
            new_tests
        }
    }

    /// Return a RecordBatch with a UInt32Array with the specified range and
    /// every third value is null.
    fn uint32_batch<T: std::iter::Iterator<Item = u32>>(range: T) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::UInt32, true)]));

        let array = UInt32Array::from_iter(range.map(|i| if i % 3 == 0 { None } else { Some(i) }));
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(array)]).unwrap()
    }

    /// Return a RecordBatch with a UInt32Array with no nulls specified range
    fn uint32_batch_non_null<T: std::iter::Iterator<Item = u32>>(range: T) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::UInt32, false)]));

        let array = UInt32Array::from_iter_values(range);
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(array)]).unwrap()
    }

    /// Return a RecordBatch with a UInt64Array with no nulls specified range
    fn uint64_batch_non_null<T: std::iter::Iterator<Item = u64>>(range: T) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::UInt64, false)]));

        let array = UInt64Array::from_iter_values(range);
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(array)]).unwrap()
    }

    /// Return a RecordBatch with a StringArray with values `value0`, `value1`, ...
    /// and every third value is `None`.
    fn utf8_batch(range: Range<u32>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::Utf8, true)]));

        let array = StringArray::from_iter(range.map(|i| {
            if i % 3 == 0 {
                None
            } else {
                Some(format!("value{i}"))
            }
        }));

        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(array)]).unwrap()
    }

    /// Return a RecordBatch with a StringViewArray with (only) the specified values
    fn stringview_batch<'a>(values: impl IntoIterator<Item = Option<&'a str>>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c0",
            DataType::Utf8View,
            false,
        )]));

        let array = StringViewArray::from_iter(values);
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(array)]).unwrap()
    }

    /// Return a RecordBatch with a StringViewArray with num_rows by repeating
    /// values over and over.
    fn stringview_batch_repeated<'a>(
        num_rows: usize,
        values: impl IntoIterator<Item = Option<&'a str>>,
    ) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c0",
            DataType::Utf8View,
            true,
        )]));

        // Repeat the values to a total of num_rows
        let values: Vec<_> = values.into_iter().collect();
        let values_iter = std::iter::repeat(values.iter())
            .flatten()
            .copied()
            .take(num_rows);

        let mut builder = StringViewBuilder::with_capacity(100).with_fixed_block_size(8192);
        for val in values_iter {
            builder.append_option(val);
        }

        let array = builder.finish();
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(array)]).unwrap()
    }

    /// Return a RecordBatch of 100 rows
    fn multi_column_batch(range: Range<i32>) -> RecordBatch {
        let int64_array = Int64Array::from_iter(
            range
                .clone()
                .map(|v| if v % 5 == 0 { None } else { Some(v as i64) }),
        );
        let string_view_array = StringViewArray::from_iter(range.clone().map(|v| {
            if v % 5 == 0 {
                None
            } else if v % 7 == 0 {
                Some(format!("This is a string longer than 12 bytes{v}"))
            } else {
                Some(format!("Short {v}"))
            }
        }));
        let string_array = StringArray::from_iter(range.clone().map(|v| {
            if v % 11 == 0 {
                None
            } else {
                Some(format!("Value {v}"))
            }
        }));
        let timestamp_array = TimestampNanosecondArray::from_iter(range.map(|v| {
            if v % 3 == 0 {
                None
            } else {
                Some(v as i64 * 1000) // simulate a timestamp in milliseconds
            }
        }))
        .with_timezone("America/New_York");

        RecordBatch::try_from_iter(vec![
            ("int64", Arc::new(int64_array) as ArrayRef),
            ("stringview", Arc::new(string_view_array) as ArrayRef),
            ("string", Arc::new(string_array) as ArrayRef),
            ("timestamp", Arc::new(timestamp_array) as ArrayRef),
        ])
        .unwrap()
    }

    /// Return a boolean array that filters out randomly selected rows
    /// from the input batch with a `selectivity`.
    ///
    /// For example a `selectivity` of 0.1 will filter out
    /// 90% of the rows.
    #[derive(Debug)]
    struct RandomFilterBuilder {
        /// Number of rows to add to each filter
        num_rows: usize,
        /// selectivity of the filter (between 0.0 and 1.0)
        /// 0 selects no rows, 1.0 selects all rows
        selectivity: f64,
        /// seed for random number generator, increases by one each time
        /// `next_filter` is called
        seed: u64,
    }
    impl RandomFilterBuilder {
        /// Build the next filter with the current seed and increment the seed
        /// by one.
        fn next_filter(&mut self) -> BooleanArray {
            assert!(self.selectivity >= 0.0 && self.selectivity <= 1.0);
            let mut rng = rand::rngs::StdRng::seed_from_u64(self.seed);
            self.seed += 1;
            BooleanArray::from_iter(
                (0..self.num_rows)
                    .map(|_| rng.random_bool(self.selectivity))
                    .map(Some),
            )
        }
    }

    /// Returns the named column as a StringViewArray
    fn col_as_string_view<'b>(name: &str, batch: &'b RecordBatch) -> &'b StringViewArray {
        batch
            .column_by_name(name)
            .expect("column not found")
            .as_string_view_opt()
            .expect("column is not a string view")
    }

    /// Filter that selects 12.5% of the rows (`idx % 8 == 0`)
    fn sparse_filter(len: usize) -> BooleanArray {
        BooleanArray::from_iter((0..len).map(|idx| Some(idx % 8 == 0)))
    }

    /// Filter that selects 5% of the rows (`idx % 20 == 0`)
    ///
    /// Different code paths are taken for very sparse filters
    fn very_sparse_filter(len: usize) -> BooleanArray {
        BooleanArray::from_iter((0..len).map(|idx| Some(idx % 20 == 0)))
    }

    /// Normalize the `RecordBatch` so that the memory layout is consistent
    /// (e.g. StringArray is compacted).
    fn normalize_batch(batch: RecordBatch) -> RecordBatch {
        // Only need to normalize StringViews (as == also tests for memory layout)
        let (schema, mut columns, row_count) = batch.into_parts();

        for column in &mut columns {
            if let Some(string_view) = column.as_string_view_opt() {
                // Re-create the StringViewArray to ensure memory layout is
                // consistent
                let mut builder = StringViewBuilder::new();
                for s in string_view {
                    builder.append_option(s);
                }
                *column = Arc::new(builder.finish());
                continue;
            }

            if let Some(binary_view) = column.as_binary_view_opt() {
                *column = Arc::new(BinaryViewArray::from_iter(binary_view.iter()));
            }
        }

        let options = RecordBatchOptions::new().with_row_count(Some(row_count));
        RecordBatch::try_new_with_options(schema, columns, &options).unwrap()
    }

    /// Helper function to create a test batch with specified number of rows
    fn create_test_batch(num_rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)]));
        let array = Int32Array::from_iter_values(0..num_rows as i32);
        RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap()
    }
    /// A batch of `num_rows` rows of `num_columns` Int64 columns: 8 bytes a value
    fn create_wide_batch(num_rows: usize, num_columns: usize) -> RecordBatch {
        let fields = (0..num_columns)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64, false))
            .collect::<Vec<_>>();
        let columns = (0..num_columns)
            .map(|i| {
                let values = (0..num_rows as i64).map(|row| row * num_columns as i64 + i as i64);
                Arc::new(Int64Array::from_iter_values(values)) as ArrayRef
            })
            .collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    }

    /// Finish `coalescer` and return every batch it completed
    fn finish_and_drain(coalescer: &mut BatchCoalescer) -> Vec<RecordBatch> {
        coalescer.finish_buffered_batch().unwrap();
        std::iter::from_fn(|| coalescer.next_completed_batch()).collect()
    }

    fn num_rows(batches: &[RecordBatch]) -> Vec<usize> {
        batches.iter().map(|batch| batch.num_rows()).collect()
    }

    #[test]
    fn test_target_batch_bytes_cuts_wide_rows() {
        // 16 columns of 8 bytes are 128 bytes a row, so 6400 bytes hold 50 rows
        let batch = create_wide_batch(1000, 16);
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 400).with_target_batch_bytes(Some(6400));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![50; 20]);
        for column in output.iter().flat_map(|batch| batch.columns()) {
            // allocated for the 50 rows, not for target_batch_size
            assert_eq!(column.get_buffer_memory_size(), 400);
        }
        assert_eq!(concat_batches(&batch.schema(), &output).unwrap(), batch);
    }

    #[test]
    fn test_target_batch_bytes_coalesces_across_batches() {
        let batch = create_wide_batch(30, 16);
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 400).with_target_batch_bytes(Some(6400));
        for _ in 0..5 {
            coalescer.push_batch(batch.clone()).unwrap();
        }

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![50, 50, 50]);
        let input = vec![batch.clone(); 5];
        assert_eq!(
            concat_batches(&batch.schema(), &output).unwrap(),
            concat_batches(&batch.schema(), &input).unwrap()
        );
    }

    #[test]
    fn test_target_batch_bytes_row_larger_than_target() {
        let batch = create_wide_batch(3, 16);
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 400).with_target_batch_bytes(Some(100));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![1, 1, 1]);
        assert_eq!(concat_batches(&batch.schema(), &output).unwrap(), batch);
    }

    #[test]
    fn test_target_batch_bytes_narrow_rows_reach_target_batch_size() {
        let batch = create_wide_batch(1000, 1);
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 400).with_target_batch_bytes(Some(6400));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![400, 400, 200]);
        assert_eq!(output[0].column(0).get_buffer_memory_size(), 3200);
    }

    #[test]
    fn test_target_batch_bytes_follows_row_width_of_each_batch() {
        let fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ];
        let schema = Arc::new(Schema::new(fields));
        let batch_of = |rows: usize, payload: &str| {
            let ids = Int64Array::from_iter_values(0..rows as i64);
            let payloads = StringArray::from_iter_values(std::iter::repeat_n(payload, rows));
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids), Arc::new(payloads)])
                .unwrap()
        };
        // 12 bytes of id and offsets a row, and 1000 more with the payload
        let narrow = batch_of(100, "");
        let wide = batch_of(100, &"x".repeat(1000));
        let mut coalescer =
            BatchCoalescer::new(Arc::clone(&schema), 400).with_target_batch_bytes(Some(10_000));
        coalescer.push_batch(narrow.clone()).unwrap();
        coalescer.push_batch(wide.clone()).unwrap();
        coalescer.push_batch(narrow.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        // the narrow rows and the 8 wide ones that fit with them, then 9 wide rows a batch
        assert_eq!(
            num_rows(&output),
            [vec![108], vec![9; 10], vec![102]].concat()
        );
        assert_eq!(
            concat_batches(&schema, &output).unwrap(),
            concat_batches(&schema, &[narrow.clone(), wide, narrow]).unwrap()
        );
    }

    #[test]
    fn test_target_batch_bytes_splits_batch_over_biggest_coalesce_batch_size() {
        let batch = create_wide_batch(1000, 16);
        let mut coalescer = BatchCoalescer::new(batch.schema(), 400)
            .with_biggest_coalesce_batch_size(Some(200))
            .with_target_batch_bytes(Some(6400));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![50; 20]);

        // within the byte target the batch still passes through
        let mut coalescer = BatchCoalescer::new(batch.schema(), 400)
            .with_biggest_coalesce_batch_size(Some(200))
            .with_target_batch_bytes(Some(128_000));
        coalescer.push_batch(batch).unwrap();
        assert_eq!(num_rows(&finish_and_drain(&mut coalescer)), vec![1000]);
    }

    #[test]
    fn test_target_batch_bytes_copies_slice_of_larger_buffers() {
        // 128 rows of 8 bytes, in a buffer of 8192 rows
        let batch = create_wide_batch(8192, 1).slice(0, 128);
        let mut coalescer = BatchCoalescer::new(batch.schema(), 8192)
            .with_biggest_coalesce_batch_size(Some(64))
            .with_target_batch_bytes(Some(1024));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(output[0].column(0).get_buffer_memory_size(), 1024);
        assert_eq!(output, vec![batch]);
    }

    #[test]
    fn test_target_batch_bytes_counts_bits_of_boolean_rows() {
        // 8192 bits are 1024 bytes
        let values = Arc::new(BooleanArray::from(vec![true; 8192])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("c0", values)]).unwrap();
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(1024));
        coalescer.push_batch(batch.clone()).unwrap();

        assert_eq!(finish_and_drain(&mut coalescer), vec![batch]);
    }

    #[test]
    fn test_target_batch_bytes_allocates_validity_for_cut_batch() {
        let ints = Int64Array::from_iter((0..1024).map(|row| (row % 2 == 0).then_some(row)));
        let bools = BooleanArray::from_iter((0..1024).map(|row| (row % 2 == 0).then_some(true)));
        let views = StringViewArray::from_iter((0..1024).map(|row| (row % 2 == 0).then_some("v")));
        // 24.5 bytes a row
        let batch = RecordBatch::try_from_iter([
            ("ints", Arc::new(ints) as ArrayRef),
            ("bools", Arc::new(bools) as ArrayRef),
            ("views", Arc::new(views) as ArrayRef),
        ])
        .unwrap();
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 65_536).with_target_batch_bytes(Some(2450));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), [vec![100; 10], vec![24]].concat());
        for column in output[..10].iter().flat_map(|batch| batch.columns()) {
            // 100 bits, not target_batch_size
            assert_eq!(column.nulls().unwrap().buffer().capacity(), 13);
        }
        assert_eq!(concat_batches(&batch.schema(), &output).unwrap(), batch);
    }

    #[test]
    fn test_target_batch_bytes_trims_buffers_of_a_batch_cut_early() {
        // a row of 128 bytes, for which the batch is started, then rows of 16 KiB more
        let batch_of = |rows: usize, text: &str| {
            let fixed = FixedSizeBinaryArray::try_from_iter(std::iter::repeat_n([7_u8; 128], rows));
            RecordBatch::try_from_iter([
                ("fixed", Arc::new(fixed.unwrap()) as ArrayRef),
                (
                    "text",
                    Arc::new(StringArray::from(vec![text; rows])) as ArrayRef,
                ),
            ])
            .unwrap()
        };
        let narrow = batch_of(1, "");
        let wide = batch_of(32, &"x".repeat(16 * 1024));
        let mut coalescer =
            BatchCoalescer::new(narrow.schema(), 8192).with_target_batch_bytes(Some(256 * 1024));
        coalescer.push_batch(narrow).unwrap();
        coalescer.push_batch(wide).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![16, 15, 2]);
        assert_eq!(output[0].column(0).get_buffer_memory_size(), 16 * 128);
        // 17 offsets and 15 strings
        assert_eq!(
            output[0].column(1).get_buffer_memory_size(),
            17 * 4 + 15 * 16 * 1024
        );
    }

    #[test]
    fn test_target_batch_bytes_counts_dictionary_values_once_a_batch() {
        // 1024 keys of 2 bytes, and values of 8196
        let values = StringArray::from_iter_values((0..1024).map(|value| format!("{value:04}")));
        let keys = UInt16Array::from_iter_values(0..1024);
        let dictionary = DictionaryArray::new(keys, Arc::new(values));
        let batch = RecordBatch::try_from_iter([("c0", Arc::new(dictionary) as ArrayRef)]).unwrap();
        // the values with all the keys, then with 510 of them
        for (target, expected_rows) in [(12_288, vec![1024]), (9216, vec![510, 510, 4])] {
            let mut coalescer =
                BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(target));
            for offset in (0..1024).step_by(16) {
                coalescer.push_batch(batch.slice(offset, 16)).unwrap();
            }

            let output = finish_and_drain(&mut coalescer);
            assert_eq!(num_rows(&output), expected_rows);
            assert_eq!(concat_batches(&batch.schema(), &output).unwrap(), batch);
        }
    }

    #[test]
    fn test_target_batch_bytes_allocates_pending_validity_for_expected_rows() {
        // a null in each column: 28 bytes a row, so 146 rows are expected
        let batch = RecordBatch::try_from_iter([
            ("ints", Arc::new(Int64Array::from(vec![None])) as ArrayRef),
            (
                "bools",
                Arc::new(BooleanArray::from(vec![None])) as ArrayRef,
            ),
            (
                "views",
                Arc::new(StringViewArray::from(vec![None::<&str>])) as ArrayRef,
            ),
        ])
        .unwrap();
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 1_048_576).with_target_batch_bytes(Some(4096));
        let empty_size = coalescer.size();
        coalescer.push_batch(batch.clone()).unwrap();

        // not three bitmaps of target_batch_size bits
        assert!(coalescer.size() - empty_size < 2 * 4096);
        assert_eq!(finish_and_drain(&mut coalescer), vec![batch]);
    }

    #[test]
    fn test_target_batch_bytes_rejects_batch_of_other_columns() {
        let batch = create_wide_batch(4, 2);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c0",
            DataType::Utf8View,
            false,
        )]));
        let mut coalescer = BatchCoalescer::new(schema, 8192).with_target_batch_bytes(Some(4096));

        let error = coalescer.push_batch(batch).unwrap_err();
        assert!(matches!(error, ArrowError::InvalidArgumentError(_)));
    }

    #[test]
    fn test_target_batch_bytes_set_with_buffered_rows() {
        let batch = create_wide_batch(192, 1);
        let mut coalescer = BatchCoalescer::new(batch.schema(), 1024);
        coalescer.push_batch(batch.slice(0, 64)).unwrap();
        let mut coalescer = coalescer.with_target_batch_bytes(Some(1024));
        coalescer.push_batch(batch.slice(64, 128)).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![64, 128]);
        assert_eq!(concat_batches(&batch.schema(), &output).unwrap(), batch);
    }

    #[test]
    fn test_target_batch_bytes_set_with_buffered_rows_of_no_columns() {
        let options = RecordBatchOptions::new().with_row_count(Some(4));
        let schema = Arc::new(Schema::empty());
        let batch = RecordBatch::try_new_with_options(schema, vec![], &options).unwrap();
        let mut coalescer = BatchCoalescer::new(batch.schema(), 128);
        coalescer.push_batch(batch.slice(0, 3)).unwrap();
        let mut coalescer = coalescer.with_target_batch_bytes(Some(1024));
        coalescer.push_batch(batch.slice(3, 1)).unwrap();
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![3, 5]);
    }

    #[test]
    fn test_target_batch_bytes_unset_allocates_for_target_batch_size() {
        let batch = create_wide_batch(60, 16);
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 300).with_target_batch_bytes(Some(6400));
        coalescer.push_batch(create_wide_batch(100, 16)).unwrap();
        let mut coalescer = coalescer.with_target_batch_bytes(None);
        for _ in 0..5 {
            coalescer.push_batch(batch.clone()).unwrap();
        }

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![50, 50, 300]);
        for column in output[2].columns() {
            assert_eq!(column.get_buffer_memory_size(), 2400);
        }
    }

    /// 256 strings of 128 bytes each, in one data buffer of `buffer_bytes`
    fn string_view_batch(buffer_bytes: usize) -> RecordBatch {
        let data = (0..buffer_bytes).map(|i| b'a' + (i / 128 % 26) as u8);
        let mut builder = StringViewBuilder::new();
        let block = builder.append_block(Buffer::from_vec(data.collect::<Vec<_>>()));
        for row in 0..256 {
            builder.try_append_view(block, row * 128, 128).unwrap();
        }
        RecordBatch::try_from_iter([("c0", Arc::new(builder.finish()) as ArrayRef)]).unwrap()
    }

    /// Capacity of each data buffer of the string view column of `batch`
    fn data_buffer_capacities(batch: &RecordBatch) -> Vec<usize> {
        let buffers = batch.column(0).as_string_view().data_buffers();
        buffers.iter().map(|buffer| buffer.capacity()).collect()
    }

    /// True if the string view columns of `output` and `input` share a data buffer
    fn shares_data_buffer(output: &RecordBatch, input: &RecordBatch) -> bool {
        let input = input.column(0).as_string_view().data_buffers();
        let output = output.column(0).as_string_view().data_buffers();
        output.iter().any(|buffer| {
            input
                .iter()
                .any(|shared| buffer.as_ptr() == shared.as_ptr())
        })
    }

    #[test]
    fn test_target_batch_bytes_splits_views_into_owned_buffers() {
        // the strings fill their buffer, then a quarter of it: 144 bytes a row either way
        for buffer_bytes in [32_768, 131_072] {
            let batch = string_view_batch(buffer_bytes);
            let mut coalescer =
                BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(8192));
            coalescer.push_batch(batch.clone()).unwrap();

            let output = finish_and_drain(&mut coalescer);
            assert_eq!(num_rows(&output), vec![56, 56, 56, 56, 32]);
            for cut in &output {
                assert_eq!(data_buffer_capacities(cut), vec![128 * cut.num_rows()]);
                assert!(!shares_data_buffer(cut, &batch));
            }
            assert_eq!(concat_batches(&batch.schema(), &output).unwrap(), batch);
        }
    }

    /// A batch of `rows` lists of 4 Int32 and structs of one Int64, each column's values
    /// in a buffer with room for `capacity` rows
    fn nested_batch(rows: usize, capacity: usize) -> RecordBatch {
        let mut list_values = Vec::with_capacity(4 * capacity);
        list_values.extend(0..4 * rows as i32);
        let lists = ListArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, false)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(4, rows)),
            Arc::new(Int32Array::new(list_values.into(), None)),
            None,
        );
        let mut struct_values = Vec::with_capacity(capacity);
        struct_values.extend(0..rows as i64);
        let structs = StructArray::new(
            vec![Field::new("a", DataType::Int64, false)].into(),
            vec![Arc::new(Int64Array::new(struct_values.into(), None)) as ArrayRef],
            None,
        );
        RecordBatch::try_from_iter([
            ("lists", Arc::new(lists) as ArrayRef),
            ("structs", Arc::new(structs) as ArrayRef),
        ])
        .unwrap()
    }

    /// For each column of `output`, true if it shares the values buffer of the column of `input`
    fn shares_values(output: &RecordBatch, input: &RecordBatch) -> Vec<bool> {
        let values = |column: &ArrayRef| column.to_data().child_data()[0].buffers()[0].as_ptr();
        let columns = output.columns().iter().zip(input.columns());
        columns
            .map(|(output, input)| values(output) == values(input))
            .collect()
    }

    #[test]
    fn test_target_batch_bytes_shares_nested_columns_of_whole_batch() {
        // room for half again as many rows, as a builder leaves
        let batch = nested_batch(256, 384);
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(100_000));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(output, vec![batch.clone()]);
        assert_eq!(shares_values(&output[0], &batch), vec![true, true]);
    }

    #[test]
    fn test_target_batch_bytes_copies_whole_batch_of_larger_nested_buffers() {
        let batch = nested_batch(256, 1024);
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(100_000));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(output, vec![batch.clone()]);
        assert_eq!(shares_values(&output[0], &batch), vec![false, false]);
    }

    #[test]
    fn test_target_batch_bytes_copies_nested_columns_of_a_cut_batch() {
        // 28 bytes a row: the first batch takes 199 of the 256 rows
        let batch = nested_batch(256, 256);
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(5600));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![199, 57]);
        for cut in &output {
            assert_eq!(shares_values(cut, &batch), vec![false, false]);
        }
        assert_eq!(concat_batches(&batch.schema(), &output).unwrap(), batch);
    }

    #[test]
    fn test_target_batch_bytes_shares_views_of_whole_batch() {
        let batch = string_view_batch(32_768);
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(100_000));
        coalescer.push_batch(batch.clone()).unwrap();
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![512]);
        assert!(shares_data_buffer(&output[0], &batch));
    }

    #[test]
    fn test_target_batch_bytes_copies_selected_views() {
        let batch = string_view_batch(32_768);
        let filter = BooleanArray::from_iter((0..256).map(|row| Some(row % 32 == 0)));
        let indices = UInt32Array::from_iter_values((0..256).step_by(32));
        let new_coalescer =
            || BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(8192));
        let mut filtered = new_coalescer();
        filtered
            .push_batch_with_filter(batch.clone(), &filter)
            .unwrap();
        let mut indexed = new_coalescer();
        indexed
            .push_batch_with_indices(batch.clone(), &indices)
            .unwrap();

        for coalescer in [&mut filtered, &mut indexed] {
            let output = finish_and_drain(coalescer);
            // one buffer, of the 8 strings
            assert_eq!(data_buffer_capacities(&output[0]), vec![1024]);
            assert_eq!(output, vec![take_record_batch(&batch, &indices).unwrap()]);
        }
    }

    #[test]
    fn test_target_batch_bytes_counts_each_view_of_a_value() {
        // 100 views of one string of 1024 bytes, which a part of the batch copies once a view
        let mut builder = StringViewBuilder::new();
        let block = builder.append_block(Buffer::from_vec(vec![b'x'; 1024]));
        for _ in 0..100 {
            builder.try_append_view(block, 0, 1024).unwrap();
        }
        let views = Arc::new(builder.finish()) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("c0", views)]).unwrap();
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(2048));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![1; 100]);
        for cut in &output {
            assert!(cut.column(0).get_buffer_memory_size() <= 2048);
        }
        assert_eq!(concat_batches(&batch.schema(), &output).unwrap(), batch);

        // taken whole the batch shares the string: 2624 bytes
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(8192));
        for _ in 0..4 {
            coalescer.push_batch(batch.clone()).unwrap();
        }
        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![300, 100]);
        for whole in &output {
            assert!(shares_data_buffer(whole, &batch));
            assert!(whole.column(0).get_buffer_memory_size() <= 8192);
        }
    }

    #[test]
    fn test_target_batch_bytes_keeps_views_of_a_value_whole_after_other_rows() {
        // 512 inlined strings, then 512 views of one string that do not fit after them
        let mut builder = StringViewBuilder::new();
        builder.extend(std::iter::repeat_n(Some("inlined"), 512));
        let inlined = Arc::new(builder.finish()) as ArrayRef;
        let inlined = RecordBatch::try_from_iter([("c0", inlined)]).unwrap();
        let block = builder.append_block(Buffer::from_vec(vec![b'x'; 1024]));
        for _ in 0..512 {
            builder.try_append_view(block, 0, 1024).unwrap();
        }
        let views = Arc::new(builder.finish()) as ArrayRef;
        let views = RecordBatch::try_from_iter([("c0", views)]).unwrap();
        let mut coalescer =
            BatchCoalescer::new(views.schema(), 1024).with_target_batch_bytes(Some(16_384));
        coalescer.push_batch(inlined.clone()).unwrap();
        coalescer.push_batch(views.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(output[0], inlined);
        assert_eq!(output[1], views);
        assert!(shares_data_buffer(&output[1], &views));
    }

    #[test]
    fn test_target_batch_bytes_counts_selected_views() {
        // 16 strings of 128 bytes, then 240 inlined strings
        let mut builder = StringViewBuilder::new();
        let block = builder.append_block(Buffer::from_vec(vec![b'x'; 2048]));
        for row in 0..16 {
            builder.try_append_view(block, row * 128, 128).unwrap();
        }
        builder.extend(std::iter::repeat_n(Some("inlined"), 240));
        let views = Arc::new(builder.finish()) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("c0", views)]).unwrap();
        let filter = BooleanArray::from_iter((0..256).map(|row| Some(row < 16)));
        let indices = UInt32Array::from_iter_values(0..16);
        let new_coalescer =
            || BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(1152));
        let mut filtered = new_coalescer();
        filtered
            .push_batch_with_filter(batch.clone(), &filter)
            .unwrap();
        let mut indexed = new_coalescer();
        indexed
            .push_batch_with_indices(batch.clone(), &indices)
            .unwrap();

        for coalescer in [&mut filtered, &mut indexed] {
            let output = finish_and_drain(coalescer);
            // 144 bytes a selected row, not the 24 of a row of the batch
            assert_eq!(num_rows(&output), vec![8, 8]);
            let expected = batch.slice(0, 16);
            assert_eq!(concat_batches(&batch.schema(), &output).unwrap(), expected);
        }
    }

    #[test]
    fn test_target_batch_bytes_counts_selected_strings() {
        // 16 strings of 1024 bytes, then empty ones
        let long = "x".repeat(1024);
        let strings = (0..16_384).map(|row| if row < 16 { long.as_str() } else { "" });
        let strings = Arc::new(StringArray::from_iter_values(strings)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("c0", strings)]).unwrap();
        let filter = BooleanArray::from_iter((0..16_384).map(|row| Some(row < 16)));
        let indices = UInt32Array::from_iter_values(0..16);
        let new_coalescer =
            || BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(2048));
        let mut filtered = new_coalescer();
        filtered
            .push_batch_with_filter(batch.clone(), &filter)
            .unwrap();
        let mut indexed = new_coalescer();
        indexed
            .push_batch_with_indices(batch.clone(), &indices)
            .unwrap();

        for coalescer in [&mut filtered, &mut indexed] {
            let output = finish_and_drain(coalescer);
            // 1028 bytes a selected row, not the 5 of a row of the batch
            assert_eq!(num_rows(&output), vec![1; 16]);
            let expected = batch.slice(0, 16);
            assert_eq!(concat_batches(&batch.schema(), &output).unwrap(), expected);
        }
    }

    #[test]
    fn test_target_batch_bytes_shares_list_views() {
        // 256 lists of the same 256 values, which a copy would hold once a list
        let lists = ListViewArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, false)),
            vec![0; 256].into(),
            vec![256; 256].into(),
            Arc::new(Int32Array::from_iter_values(0..256)),
            None,
        );
        let batch = RecordBatch::try_from_iter([("c0", Arc::new(lists) as ArrayRef)]).unwrap();
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(2048));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![170, 86]);
        for cut in &output {
            assert_eq!(
                cut.column(0).get_buffer_memory_size(),
                batch.column(0).get_buffer_memory_size()
            );
        }
        assert_eq!(output[0], batch.slice(0, 170));
        assert_eq!(output[1], batch.slice(170, 86));
    }

    #[test]
    fn test_target_batch_bytes_allocates_no_values_for_empty_lists() {
        let value_type = DataType::FixedSizeBinary(512);
        let lists = ListArray::new(
            Arc::new(Field::new_list_field(value_type.clone(), false)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(0, 1024)),
            new_empty_array(&value_type),
            None,
        );
        let batch = RecordBatch::try_from_iter([("c0", Arc::new(lists) as ArrayRef)]).unwrap();
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(4096));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![1023, 1]);
        // the 1024 offsets
        assert_eq!(output[0].column(0).get_buffer_memory_size(), 4096);
        assert_eq!(output[0], batch.slice(0, 1023));
    }

    #[test]
    fn test_target_batch_bytes_allocates_for_runs_of_run_array() {
        // 1000 runs of 8 rows: 12 bytes a run
        let run_ends = Int32Array::from_iter_values((1..=1000).map(|run| run * 8));
        let values = Int64Array::from_iter_values(0..1000);
        let runs = Int32RunArray::try_new(&run_ends, &values).unwrap();
        let batch = RecordBatch::try_from_iter([("c0", Arc::new(runs) as ArrayRef)]).unwrap();
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(6000));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![4000, 4000]);
        for (cut, offset) in output.iter().zip([0, 4000]) {
            assert_eq!(cut.column(0).get_buffer_memory_size(), 6000);
            assert_eq!(cut, &batch.slice(offset, 4000));
        }
    }

    #[test]
    fn test_target_batch_bytes_splits_nested_columns_into_owned_buffers() {
        // lists of 64 Int32 and structs of two Int64: 276 bytes a row
        let nulls = NullBuffer::from_iter((0..1024).map(|row| row % 3 != 0));
        let lists = ListArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, false)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(64, 1024)),
            Arc::new(Int32Array::from_iter_values(0..65_536)),
            Some(nulls.clone()),
        );
        let struct_fields = ["a", "b"].map(|name| Field::new(name, DataType::Int64, false));
        let struct_values = Arc::new(Int64Array::from_iter_values(0..1024)) as ArrayRef;
        let structs = StructArray::new(
            struct_fields.to_vec().into(),
            vec![Arc::clone(&struct_values), struct_values],
            Some(nulls),
        );
        let batch = RecordBatch::try_from_iter([
            ("lists", Arc::new(lists) as ArrayRef),
            ("structs", Arc::new(structs) as ArrayRef),
        ])
        .unwrap();
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 8192).with_target_batch_bytes(Some(8192));
        coalescer.push_batch(batch.clone()).unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), [vec![29; 35], vec![9]].concat());
        for column in output.iter().flat_map(|batch| batch.columns()) {
            // the buffers of the input columns are 266,244 and 16,384 bytes
            assert!(column.get_buffer_memory_size() < 8192);
        }
        assert_eq!(concat_batches(&batch.schema(), &output).unwrap(), batch);
    }

    #[test]
    fn test_target_batch_bytes_with_filter() {
        let batch = create_wide_batch(1000, 16);
        let sparse = BooleanArray::from_iter((0..1000).map(|row| Some(row % 40 == 0)));
        let dense = BooleanArray::from_iter((0..1000).map(|row| Some(row % 2 == 0)));
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 400).with_target_batch_bytes(Some(6400));
        coalescer
            .push_batch_with_filter(batch.clone(), &sparse)
            .unwrap();
        coalescer
            .push_batch_with_filter(batch.clone(), &sparse)
            .unwrap();
        coalescer
            .push_batch_with_filter(batch.clone(), &dense)
            .unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![50; 11]);
        for column in output.iter().flat_map(|batch| batch.columns()) {
            assert!(column.get_buffer_memory_size() <= 800);
        }
        let expected =
            [&sparse, &sparse, &dense].map(|filter| filter_record_batch(&batch, filter).unwrap());
        assert_eq!(
            concat_batches(&batch.schema(), &output).unwrap(),
            concat_batches(&batch.schema(), &expected).unwrap()
        );
    }

    #[test]
    fn test_target_batch_bytes_gathers_indices_for_a_batch_at_a_time() {
        // a list of one run of 4096 values, whose run ends cannot count 16 of them
        let run_ends = Int16Array::from(vec![4096]);
        let runs = RunArray::try_new(&run_ends, &Int32Array::from(vec![7])).unwrap();
        let lists = ListArray::new(
            Arc::new(Field::new_list_field(runs.data_type().clone(), false)),
            OffsetBuffer::from_lengths(std::iter::once(4096).chain(std::iter::repeat_n(0, 63))),
            Arc::new(runs),
            None,
        );
        let batch = RecordBatch::try_from_iter([("c0", Arc::new(lists) as ArrayRef)]).unwrap();
        let indices = UInt32Array::from(vec![0; 16]);
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 2).with_target_batch_bytes(Some(65_536));
        coalescer
            .push_batch_with_indices(batch.clone(), &indices)
            .unwrap();

        let output = finish_and_drain(&mut coalescer);
        let two_lists = take_record_batch(&batch, &UInt32Array::from(vec![0, 0])).unwrap();
        assert_eq!(output, vec![two_lists; 8]);
    }

    #[test]
    fn test_target_batch_bytes_gathers_fewer_indices_if_an_array_cannot_hold_them() {
        // a list of one run of 20,000 values, whose run ends cannot count two of them,
        // then empty lists
        let run_ends = Int16Array::from(vec![20_000]);
        let runs = RunArray::try_new(&run_ends, &Int32Array::from(vec![7])).unwrap();
        let lists = ListArray::new(
            Arc::new(Field::new_list_field(runs.data_type().clone(), false)),
            OffsetBuffer::from_lengths(std::iter::once(20_000).chain(std::iter::repeat_n(0, 63))),
            Arc::new(runs),
            None,
        );
        let batch = RecordBatch::try_from_iter([("c0", Arc::new(lists) as ArrayRef)]).unwrap();
        // the list twice, and once more after an empty one
        let mut indices = vec![1; 32];
        indices[..2].fill(0);
        indices[3] = 0;
        let indices = UInt32Array::from(indices);
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 1024).with_target_batch_bytes(Some(65_536));
        coalescer.push_batch(batch.slice(0, 1)).unwrap();
        coalescer
            .push_batch_with_indices(batch.clone(), &indices)
            .unwrap();

        // no batch has two of the list: the buffered one, then gathers of 1, 2 and 29 rows
        let output = finish_and_drain(&mut coalescer);
        let gathered = |offset, rows| take_record_batch(&batch, &indices.slice(offset, rows));
        assert_eq!(output.len(), 4);
        assert_eq!(output[0], batch.slice(0, 1));
        assert_eq!(output[1], gathered(0, 1).unwrap());
        assert_eq!(output[2], gathered(1, 2).unwrap());
        assert_eq!(output[3], gathered(3, 29).unwrap());
    }

    #[test]
    fn test_target_batch_bytes_completes_a_batch_cut_inside_a_gather_after_a_failed_one() {
        // a list of one run of 12,000 values, whose run ends can count two of them,
        // and an empty list beside 240 bytes of text
        let run_ends = Int16Array::from(vec![12_000]);
        let runs = RunArray::try_new(&run_ends, &Int32Array::from(vec![7])).unwrap();
        let lists = ListArray::new(
            Arc::new(Field::new_list_field(runs.data_type().clone(), false)),
            OffsetBuffer::from_lengths(std::iter::once(12_000).chain(std::iter::repeat_n(0, 15))),
            Arc::new(runs),
            None,
        );
        let wide = "x".repeat(240);
        let text = (0..16).map(|row| if row == 1 { wide.as_str() } else { "" });
        let batch = RecordBatch::try_from_iter([
            ("lists", Arc::new(lists) as ArrayRef),
            (
                "text",
                Arc::new(StringArray::from_iter_values(text)) as ArrayRef,
            ),
        ])
        .unwrap();
        let indices = UInt32Array::from(vec![0, 0, 0, 1, 0, 0, 0]);
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 3).with_target_batch_bytes(Some(256));
        coalescer
            .push_batch_with_indices(batch.clone(), &indices)
            .unwrap();

        // the third gather is of three rows, of which the byte target leaves the last
        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![2, 2, 1, 2]);
        for (cut, offset) in output.iter().zip([0, 2, 4, 5]) {
            let gathered = indices.slice(offset, cut.num_rows());
            assert_eq!(cut, &take_record_batch(&batch, &gathered).unwrap());
        }
    }

    #[test]
    fn test_target_batch_bytes_with_indices() {
        let batch = create_wide_batch(1000, 16);
        let indices = UInt32Array::from_iter_values((0..1000).step_by(8));
        let mut coalescer =
            BatchCoalescer::new(batch.schema(), 400).with_target_batch_bytes(Some(6400));
        coalescer
            .push_batch_with_indices(batch.clone(), &indices)
            .unwrap();

        let output = finish_and_drain(&mut coalescer);
        assert_eq!(num_rows(&output), vec![50, 50, 25]);
        assert_eq!(
            concat_batches(&batch.schema(), &output).unwrap(),
            take_record_batch(&batch, &indices).unwrap()
        );
    }

    #[test]
    fn test_biggest_coalesce_batch_size_none_default() {
        // Test that default behavior (None) coalesces all batches
        let mut coalescer = BatchCoalescer::new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)])),
            100,
        );

        // Push a large batch (1000 rows) - should be coalesced normally
        let large_batch = create_test_batch(1000);
        coalescer.push_batch(large_batch).unwrap();

        // Should produce multiple batches of target size (100)
        let mut output_batches = vec![];
        while let Some(batch) = coalescer.next_completed_batch() {
            output_batches.push(batch);
        }

        coalescer.finish_buffered_batch().unwrap();
        while let Some(batch) = coalescer.next_completed_batch() {
            output_batches.push(batch);
        }

        // Should have 10 batches of 100 rows each
        assert_eq!(output_batches.len(), 10);
        for batch in output_batches {
            assert_eq!(batch.num_rows(), 100);
        }
    }

    #[test]
    fn test_biggest_coalesce_batch_size_bypass_large_batch() {
        // Test that batches larger than biggest_coalesce_batch_size bypass coalescing
        let mut coalescer = BatchCoalescer::new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)])),
            100,
        );
        coalescer.set_biggest_coalesce_batch_size(Some(500));

        // Push a large batch (1000 rows) - should bypass coalescing
        let large_batch = create_test_batch(1000);
        coalescer.push_batch(large_batch.clone()).unwrap();

        // Should have one completed batch immediately (the original large batch)
        assert!(coalescer.has_completed_batch());
        let output_batch = coalescer.next_completed_batch().unwrap();
        assert_eq!(output_batch.num_rows(), 1000);

        // Should be no more completed batches
        assert!(!coalescer.has_completed_batch());
        assert_eq!(coalescer.get_buffered_rows(), 0);
    }

    #[test]
    fn test_biggest_coalesce_batch_size_coalesce_small_batch() {
        // Test that batches smaller than biggest_coalesce_batch_size are coalesced normally
        let mut coalescer = BatchCoalescer::new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)])),
            100,
        )
        .with_biggest_coalesce_batch_size(Some(500));

        // Push small batches that should be coalesced
        let small_batch = create_test_batch(50);
        coalescer.push_batch(small_batch.clone()).unwrap();

        // Should not have completed batch yet (only 50 rows, target is 100)
        assert!(!coalescer.has_completed_batch());
        assert_eq!(coalescer.get_buffered_rows(), 50);

        // Push another small batch
        coalescer.push_batch(small_batch).unwrap();

        // Now should have a completed batch (100 rows total)
        assert!(coalescer.has_completed_batch());
        let output_batch = coalescer.next_completed_batch().unwrap();
        let size = output_batch
            .column(0)
            .as_primitive::<Int32Type>()
            .get_buffer_memory_size();
        assert_eq!(size, 400); // 100 rows * 4 bytes each
        assert_eq!(output_batch.num_rows(), 100);

        assert_eq!(coalescer.get_buffered_rows(), 0);
    }

    #[test]
    fn test_biggest_coalesce_batch_size_equal_boundary() {
        // Test behavior when batch size equals biggest_coalesce_batch_size
        let mut coalescer = BatchCoalescer::new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)])),
            100,
        );
        coalescer.set_biggest_coalesce_batch_size(Some(500));

        // Push a batch exactly equal to the limit
        let boundary_batch = create_test_batch(500);
        coalescer.push_batch(boundary_batch).unwrap();

        // Should be coalesced (not bypass) since it's equal, not greater
        let mut output_count = 0;
        while coalescer.next_completed_batch().is_some() {
            output_count += 1;
        }

        coalescer.finish_buffered_batch().unwrap();
        while coalescer.next_completed_batch().is_some() {
            output_count += 1;
        }

        // Should have 5 batches of 100 rows each
        assert_eq!(output_count, 5);
    }

    #[test]
    fn test_biggest_coalesce_batch_size_first_large_then_consecutive_bypass() {
        // Test the new consecutive large batch bypass behavior
        // Pattern: small batches -> first large batch (coalesced) -> consecutive large batches (bypass)
        let mut coalescer = BatchCoalescer::new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)])),
            100,
        );
        coalescer.set_biggest_coalesce_batch_size(Some(200));

        let small_batch = create_test_batch(50);

        // Push small batch first to create buffered data
        coalescer.push_batch(small_batch).unwrap();
        assert_eq!(coalescer.get_buffered_rows(), 50);
        assert!(!coalescer.has_completed_batch());

        // Push first large batch - should go through normal coalescing due to buffered data
        let large_batch1 = create_test_batch(250);
        coalescer.push_batch(large_batch1).unwrap();

        // 50 + 250 = 300 -> 3 complete batches of 100, 0 rows buffered
        let mut completed_batches = vec![];
        while let Some(batch) = coalescer.next_completed_batch() {
            completed_batches.push(batch);
        }
        assert_eq!(completed_batches.len(), 3);
        assert_eq!(coalescer.get_buffered_rows(), 0);

        // Now push consecutive large batches - they should bypass
        let large_batch2 = create_test_batch(300);
        let large_batch3 = create_test_batch(400);

        // Push second large batch - should bypass since it's consecutive and buffer is empty
        coalescer.push_batch(large_batch2).unwrap();
        assert!(coalescer.has_completed_batch());
        let output = coalescer.next_completed_batch().unwrap();
        assert_eq!(output.num_rows(), 300); // bypassed with original size
        assert_eq!(coalescer.get_buffered_rows(), 0);

        // Push third large batch - should also bypass
        coalescer.push_batch(large_batch3).unwrap();
        assert!(coalescer.has_completed_batch());
        let output = coalescer.next_completed_batch().unwrap();
        assert_eq!(output.num_rows(), 400); // bypassed with original size
        assert_eq!(coalescer.get_buffered_rows(), 0);
    }

    #[test]
    fn test_biggest_coalesce_batch_size_empty_batch() {
        // Test that empty batches don't trigger the bypass logic
        let mut coalescer = BatchCoalescer::new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)])),
            100,
        );
        coalescer.set_biggest_coalesce_batch_size(Some(50));

        let empty_batch = create_test_batch(0);
        coalescer.push_batch(empty_batch).unwrap();

        // Empty batch should be handled normally (no effect)
        assert!(!coalescer.has_completed_batch());
        assert_eq!(coalescer.get_buffered_rows(), 0);
    }

    #[test]
    fn test_biggest_coalesce_batch_size_with_buffered_data_no_bypass() {
        // Test that when there is buffered data, large batches do NOT bypass (unless consecutive)
        let mut coalescer = BatchCoalescer::new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)])),
            100,
        );
        coalescer.set_biggest_coalesce_batch_size(Some(200));

        // Add some buffered data first
        let small_batch = create_test_batch(30);
        coalescer.push_batch(small_batch.clone()).unwrap();
        coalescer.push_batch(small_batch).unwrap();
        assert_eq!(coalescer.get_buffered_rows(), 60);

        // Push large batch that would normally bypass, but shouldn't because buffered_rows > 0
        let large_batch = create_test_batch(250);
        coalescer.push_batch(large_batch).unwrap();

        // The large batch should be processed through normal coalescing logic
        // Total: 60 (buffered) + 250 (new) = 310 rows
        // Output: 3 complete batches of 100 rows each, 10 rows remain buffered

        let mut completed_batches = vec![];
        while let Some(batch) = coalescer.next_completed_batch() {
            completed_batches.push(batch);
        }

        assert_eq!(completed_batches.len(), 3);
        for batch in &completed_batches {
            assert_eq!(batch.num_rows(), 100);
        }
        assert_eq!(coalescer.get_buffered_rows(), 10);
    }

    #[test]
    fn test_biggest_coalesce_batch_size_zero_limit() {
        // Test edge case where limit is 0 (all batches bypass when no buffered data)
        let mut coalescer = BatchCoalescer::new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)])),
            100,
        );
        coalescer.set_biggest_coalesce_batch_size(Some(0));

        // Even a 1-row batch should bypass when there's no buffered data
        let tiny_batch = create_test_batch(1);
        coalescer.push_batch(tiny_batch).unwrap();

        assert!(coalescer.has_completed_batch());
        let output = coalescer.next_completed_batch().unwrap();
        assert_eq!(output.num_rows(), 1);
    }

    #[test]
    fn test_biggest_coalesce_batch_size_bypass_only_when_no_buffer() {
        // Test that bypass only occurs when buffered_rows == 0
        let mut coalescer = BatchCoalescer::new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)])),
            100,
        );
        coalescer.set_biggest_coalesce_batch_size(Some(200));

        // First, push a large batch with no buffered data - should bypass
        let large_batch = create_test_batch(300);
        coalescer.push_batch(large_batch.clone()).unwrap();

        assert!(coalescer.has_completed_batch());
        let output = coalescer.next_completed_batch().unwrap();
        assert_eq!(output.num_rows(), 300); // bypassed
        assert_eq!(coalescer.get_buffered_rows(), 0);

        // Now add some buffered data
        let small_batch = create_test_batch(50);
        coalescer.push_batch(small_batch).unwrap();
        assert_eq!(coalescer.get_buffered_rows(), 50);

        // Push the same large batch again - should NOT bypass this time (not consecutive)
        coalescer.push_batch(large_batch).unwrap();

        // Should process through normal coalescing: 50 + 300 = 350 rows
        // Output: 3 complete batches of 100 rows, 50 rows buffered
        let mut completed_batches = vec![];
        while let Some(batch) = coalescer.next_completed_batch() {
            completed_batches.push(batch);
        }

        assert_eq!(completed_batches.len(), 3);
        for batch in &completed_batches {
            assert_eq!(batch.num_rows(), 100);
        }
        assert_eq!(coalescer.get_buffered_rows(), 50);
    }

    #[test]
    fn test_biggest_coalesce_batch_size_consecutive_large_batches_scenario() {
        // Test your exact scenario: 20, 20, 30, 700, 600, 700, 900, 700, 600
        let mut coalescer = BatchCoalescer::new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)])),
            1000,
        );
        coalescer.set_biggest_coalesce_batch_size(Some(500));

        // Push small batches first
        coalescer.push_batch(create_test_batch(20)).unwrap();
        coalescer.push_batch(create_test_batch(20)).unwrap();
        coalescer.push_batch(create_test_batch(30)).unwrap();

        assert_eq!(coalescer.get_buffered_rows(), 70);
        assert!(!coalescer.has_completed_batch());

        // Push first large batch (700) - should coalesce due to buffered data
        coalescer.push_batch(create_test_batch(700)).unwrap();

        // 70 + 700 = 770 rows, not enough for 1000, so all stay buffered
        assert_eq!(coalescer.get_buffered_rows(), 770);
        assert!(!coalescer.has_completed_batch());

        // Push second large batch (600) - should bypass since previous was large
        coalescer.push_batch(create_test_batch(600)).unwrap();

        // Should flush buffer (770 rows) and bypass the 600
        let mut outputs = vec![];
        while let Some(batch) = coalescer.next_completed_batch() {
            outputs.push(batch);
        }
        assert_eq!(outputs.len(), 2); // one flushed buffer batch (770) + one bypassed (600)
        assert_eq!(outputs[0].num_rows(), 770);
        assert_eq!(outputs[1].num_rows(), 600);
        assert_eq!(coalescer.get_buffered_rows(), 0);

        // Push remaining large batches - should all bypass
        let remaining_batches = [700, 900, 700, 600];
        for &size in &remaining_batches {
            coalescer.push_batch(create_test_batch(size)).unwrap();

            assert!(coalescer.has_completed_batch());
            let output = coalescer.next_completed_batch().unwrap();
            assert_eq!(output.num_rows(), size);
            assert_eq!(coalescer.get_buffered_rows(), 0);
        }
    }

    #[test]
    fn test_biggest_coalesce_batch_size_truly_consecutive_large_bypass() {
        // Test truly consecutive large batches that should all bypass
        // This test ensures buffer is completely empty between large batches
        let mut coalescer = BatchCoalescer::new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)])),
            100,
        );
        coalescer.set_biggest_coalesce_batch_size(Some(200));

        // Push consecutive large batches with no prior buffered data
        let large_batches = vec![
            create_test_batch(300),
            create_test_batch(400),
            create_test_batch(350),
            create_test_batch(500),
        ];

        let mut all_outputs = vec![];

        for (i, large_batch) in large_batches.into_iter().enumerate() {
            let expected_size = large_batch.num_rows();

            // Buffer should be empty before each large batch
            assert_eq!(
                coalescer.get_buffered_rows(),
                0,
                "Buffer should be empty before batch {i}"
            );

            coalescer.push_batch(large_batch).unwrap();

            // Each large batch should bypass and produce exactly one output batch
            assert!(
                coalescer.has_completed_batch(),
                "Should have completed batch after pushing batch {i}"
            );

            let output = coalescer.next_completed_batch().unwrap();
            assert_eq!(
                output.num_rows(),
                expected_size,
                "Batch {i} should have bypassed with original size"
            );

            // Should be no more batches and buffer should be empty
            assert!(
                !coalescer.has_completed_batch(),
                "Should have no more completed batches after batch {i}"
            );
            assert_eq!(
                coalescer.get_buffered_rows(),
                0,
                "Buffer should be empty after batch {i}"
            );

            all_outputs.push(output);
        }

        // Verify we got exactly 4 output batches with original sizes
        assert_eq!(all_outputs.len(), 4);
        assert_eq!(all_outputs[0].num_rows(), 300);
        assert_eq!(all_outputs[1].num_rows(), 400);
        assert_eq!(all_outputs[2].num_rows(), 350);
        assert_eq!(all_outputs[3].num_rows(), 500);
    }

    #[test]
    fn test_biggest_coalesce_batch_size_reset_consecutive_on_small_batch() {
        // Test that small batches reset the consecutive large batch tracking
        let mut coalescer = BatchCoalescer::new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)])),
            100,
        );
        coalescer.set_biggest_coalesce_batch_size(Some(200));

        // Push first large batch - should bypass (no buffered data)
        coalescer.push_batch(create_test_batch(300)).unwrap();
        let output = coalescer.next_completed_batch().unwrap();
        assert_eq!(output.num_rows(), 300);

        // Push second large batch - should bypass (consecutive)
        coalescer.push_batch(create_test_batch(400)).unwrap();
        let output = coalescer.next_completed_batch().unwrap();
        assert_eq!(output.num_rows(), 400);

        // Push small batch - resets consecutive tracking
        coalescer.push_batch(create_test_batch(50)).unwrap();
        assert_eq!(coalescer.get_buffered_rows(), 50);

        // Push large batch again - should NOT bypass due to buffered data
        coalescer.push_batch(create_test_batch(350)).unwrap();

        // Should coalesce: 50 + 350 = 400 -> 4 complete batches of 100
        let mut outputs = vec![];
        while let Some(batch) = coalescer.next_completed_batch() {
            outputs.push(batch);
        }
        assert_eq!(outputs.len(), 4);
        for batch in outputs {
            assert_eq!(batch.num_rows(), 100);
        }
        assert_eq!(coalescer.get_buffered_rows(), 0);
    }

    #[test]
    fn test_coalasce_push_batch_with_indices() {
        const MID_POINT: u32 = 2333;
        const TOTAL_ROWS: u32 = 23333;
        let batch1 = uint32_batch_non_null(0..MID_POINT);
        let batch2 = uint32_batch_non_null((MID_POINT..TOTAL_ROWS).rev());

        let mut coalescer = BatchCoalescer::new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::UInt32, false)])),
            TOTAL_ROWS as usize,
        );
        coalescer.push_batch(batch1).unwrap();

        let rev_indices = (0..((TOTAL_ROWS - MID_POINT) as u64)).rev();
        let reversed_indices_batch = uint64_batch_non_null(rev_indices);

        let reverse_indices = UInt64Array::from(reversed_indices_batch.column(0).to_data());
        coalescer
            .push_batch_with_indices(batch2, &reverse_indices)
            .unwrap();

        coalescer.finish_buffered_batch().unwrap();
        let actual = coalescer.next_completed_batch().unwrap();

        let expected = uint32_batch_non_null(0..TOTAL_ROWS);

        assert_eq!(expected, actual);
    }

    #[test]
    fn test_push_batch_interleaved() {
        let batch1 = record_batch!(("a", Int32, [10, 11, 12])).unwrap();
        let batch2 = record_batch!(("a", Int32, [20, 21, 22])).unwrap();
        let indices = [(0, 0), (1, 2), (0, 2), (1, 0)];

        let mut coalescer = BatchCoalescer::new(batch1.schema(), 1000);
        coalescer
            .push_batch_interleaved(&[batch1, batch2], &indices)
            .unwrap();
        coalescer.finish_buffered_batch().unwrap();

        let expected = record_batch!(("a", Int32, [10, 22, 12, 20])).unwrap();
        assert_eq!(coalescer.next_completed_batch().unwrap(), expected);
    }

    #[test]
    fn test_push_batch_interleaved_matches_interleave_then_push() {
        let batch1 = record_batch!(("a", Int32, [1, 2, 3, 4])).unwrap();
        let batch2 = record_batch!(("a", Int32, [5, 6, 7])).unwrap();
        let indices = [(1, 2), (0, 0), (1, 0), (0, 3), (1, 1)];

        let mut via_method = BatchCoalescer::new(batch1.schema(), 1000);
        via_method
            .push_batch_interleaved(&[batch1.clone(), batch2.clone()], &indices)
            .unwrap();
        via_method.finish_buffered_batch().unwrap();

        let mut via_manual = BatchCoalescer::new(batch1.schema(), 1000);
        let interleaved = interleave_record_batch(&[&batch1, &batch2], &indices).unwrap();
        via_manual.push_batch(interleaved).unwrap();
        via_manual.finish_buffered_batch().unwrap();

        assert_eq!(
            via_method.next_completed_batch().unwrap(),
            via_manual.next_completed_batch().unwrap()
        );
    }

    #[test]
    fn test_push_batch_interleaved_rejects_empty_batches() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let mut coalescer = BatchCoalescer::new(schema, 1000);

        let err = coalescer.push_batch_interleaved(&[], &[]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid argument error: push_batch_interleaved requires at least one input batch"
        );
    }

    #[test]
    fn test_push_batch_schema_mismatch_fewer_columns() {
        // Coalescer expects 0 columns, batch has 1
        let empty_schema = Arc::new(Schema::empty());
        let mut coalescer = BatchCoalescer::new(empty_schema, 100);
        let batch = uint32_batch(0..5);
        let result = coalescer.push_batch(batch);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("Batch has 1 columns but BatchCoalescer expects 0"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_push_batch_schema_mismatch_more_columns() {
        // Coalescer expects 2 columns, batch has 1
        let schema = Arc::new(Schema::new(vec![
            Field::new("c0", DataType::UInt32, false),
            Field::new("c1", DataType::UInt32, false),
        ]));
        let mut coalescer = BatchCoalescer::new(schema, 100);
        let batch = uint32_batch(0..5);
        let result = coalescer.push_batch(batch);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("Batch has 1 columns but BatchCoalescer expects 2"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_push_batch_schema_mismatch_two_vs_zero() {
        // Coalescer expects 0 columns, batch has 2
        let empty_schema = Arc::new(Schema::empty());
        let mut coalescer = BatchCoalescer::new(empty_schema, 100);
        let schema = Arc::new(Schema::new(vec![
            Field::new("c0", DataType::UInt32, false),
            Field::new("c1", DataType::UInt32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt32Array::from(vec![1, 2, 3])),
                Arc::new(UInt32Array::from(vec![4, 5, 6])),
            ],
        )
        .unwrap();
        let result = coalescer.push_batch(batch);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("Batch has 2 columns but BatchCoalescer expects 0"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_size_grows_with_buffering_and_shrinks_when_draining() {
        let batch = uint32_batch(0..8);
        let mut coalescer = BatchCoalescer::new(batch.schema(), 21);
        let baseline = coalescer.size();
        assert!(baseline > 0, "size includes container capacities");

        // Buffer rows without completing a batch
        coalescer.push_batch(batch.clone()).unwrap();
        assert!(coalescer.next_completed_batch().is_none());
        let buffered = coalescer.size();
        assert!(
            buffered > baseline,
            "buffering rows should grow size ({buffered} > {baseline})"
        );

        // Push enough to complete several batches
        for _ in 0..10 {
            coalescer.push_batch(batch.clone()).unwrap();
        }
        let peak = coalescer.size();
        assert!(peak > buffered);

        // Draining completed batches must never grow the reported size
        let mut prev = peak;
        let mut drained_any = false;
        while coalescer.next_completed_batch().is_some() {
            drained_any = true;
            let now = coalescer.size();
            assert!(now <= prev, "size grew while draining: {now} > {prev}");
            prev = now;
        }
        assert!(drained_any);
        assert!(
            prev < peak,
            "draining completed batches should release memory"
        );
    }

    #[test]
    fn test_size_string_view_buffers_released_after_drain() {
        // Long strings spill into external data buffers, exercising the byte-view
        // size accounting through the real coalescer path (including compaction).
        let batch = stringview_batch_repeated(
            1000,
            [Some("this string is definitely longer than 12 bytes")],
        );
        let mut coalescer = BatchCoalescer::new(batch.schema(), 4096);
        let baseline = coalescer.size();

        for _ in 0..20 {
            coalescer.push_batch(batch.clone()).unwrap();
        }
        let peak = coalescer.size();
        assert!(
            peak > baseline,
            "buffered string view data should grow size ({peak} > {baseline})"
        );

        coalescer.finish_buffered_batch().unwrap();
        while coalescer.next_completed_batch().is_some() {}

        // Once fully drained the in-progress byte-view buffers are released.
        let drained = coalescer.size();
        assert!(
            drained < peak,
            "draining should release buffered data ({drained} < {peak})"
        );
    }

    /// Every byte added to the accounting must eventually be removed: running the
    /// exact same push/finish/drain sequence twice must report identical sizes.
    /// This catches accounting leaks and drift without hard-coding magic numbers.
    #[test]
    fn test_size_accounting_conserved_across_cycles() {
        // Primitive column: internal capacities stabilize after the first cycle
        // (unlike byte-view, whose buffer sizer keeps growing), so the readings
        // are deterministic across cycles.
        let batch = uint32_batch(0..8);
        let mut coalescer = BatchCoalescer::new(batch.schema(), 4096);

        let run_cycle = |coalescer: &mut BatchCoalescer| {
            for _ in 0..20 {
                coalescer.push_batch(batch.clone()).unwrap();
            }
            coalescer.finish_buffered_batch().unwrap();
            let peak = coalescer.size();
            while coalescer.next_completed_batch().is_some() {}
            (peak, coalescer.size())
        };

        let (peak1, drained1) = run_cycle(&mut coalescer);
        let (peak2, drained2) = run_cycle(&mut coalescer);

        assert_eq!(
            peak1, peak2,
            "identical work must report identical peak size"
        );
        assert_eq!(
            drained1, drained2,
            "fully-drained size must be stable across cycles (no accounting leak)"
        );
        assert!(
            drained1 < peak1,
            "draining must release the accounted memory"
        );
    }

    #[test]
    fn test_push_batch_with_indices_splits_at_target_batch_size() {
        let schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)]));
        let array = Int32Array::from_iter_values(0..1000i32);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(array)]).unwrap();
        let indices = UInt32Array::from_iter_values((0..1000u32).step_by(3));
        let target_batch_size = 100;

        let mut coalescer = BatchCoalescer::new(Arc::clone(&schema), target_batch_size);
        coalescer
            .push_batch_with_indices(batch.clone(), &indices)
            .unwrap();
        coalescer.finish_buffered_batch().unwrap();
        let mut completed = vec![];
        while let Some(batch) = coalescer.next_completed_batch() {
            completed.push(batch);
        }
        for batch in &completed[..completed.len() - 1] {
            assert_eq!(batch.num_rows(), target_batch_size);
        }

        let actual = concat_batches(&schema, completed.iter()).unwrap();
        let expected = take_record_batch(&batch, &indices).unwrap();
        assert_eq!(expected, actual);
    }

    #[test]
    fn test_push_batch_with_indices_mixed_schema_with_nulls_splits_matches_take() {
        let fsb_size: i32 = 4;
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int32, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("b", DataType::Boolean, true),
            Field::new("f", DataType::FixedSizeBinary(fsb_size), true),
        ]));

        let num_rows = 300usize;
        let int_col = Int32Array::from_iter(
            (0..num_rows as i32).map(|v| if v % 7 == 0 { None } else { Some(v) }),
        );
        let str_col = StringArray::from_iter((0..num_rows).map(|v| {
            if v % 5 == 0 {
                None
            } else {
                Some(format!("row-{v}"))
            }
        }));
        let bool_col = BooleanArray::from_iter(
            (0..num_rows).map(|v| if v % 11 == 0 { None } else { Some(v % 2 == 0) }),
        );
        let fsb_col = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            (0..num_rows).map(|v| {
                if v % 9 == 0 {
                    None
                } else {
                    let mut bytes = [0u8; 4];
                    bytes.copy_from_slice(&(v as u32).to_le_bytes());
                    Some(bytes)
                }
            }),
            fsb_size,
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(int_col),
                Arc::new(str_col),
                Arc::new(bool_col),
                Arc::new(fsb_col),
            ],
        )
        .unwrap();

        let indices = UInt32Array::from_iter_values((0..num_rows as u32).step_by(2));
        // Prime < indices.len() (150) so the chunking loop in push_batch_with_index
        // runs multiple times and the final chunk is a partial batch (150 % 37 = 2).
        let target_batch_size = 37;

        let mut coalescer = BatchCoalescer::new(Arc::clone(&schema), target_batch_size);
        coalescer
            .push_batch_with_indices(batch.clone(), &indices)
            .unwrap();
        coalescer.finish_buffered_batch().unwrap();

        let mut completed = vec![];
        while let Some(b) = coalescer.next_completed_batch() {
            completed.push(b);
        }
        assert!(
            completed.len() > 1,
            "expected the output to span multiple batches"
        );
        for b in &completed[..completed.len() - 1] {
            assert_eq!(b.num_rows(), target_batch_size);
        }

        let actual = concat_batches(&schema, completed.iter()).unwrap();
        let expected = take_record_batch(&batch, &indices).unwrap();
        assert_eq!(expected, actual);
    }

    #[test]
    fn test_push_batch_with_indices_empty_is_noop() {
        let schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)]));
        let array = Int32Array::from_iter_values(0..4i32);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(array)]).unwrap();
        let indices = UInt32Array::from(Vec::<u32>::new());

        let mut coalescer = BatchCoalescer::new(schema, 4096);
        coalescer.push_batch_with_indices(batch, &indices).unwrap();
        coalescer.finish_buffered_batch().unwrap();
        assert!(coalescer.next_completed_batch().is_none());
    }

    #[test]
    fn test_push_batch_with_indices_sparse_byte_schema_matches_take() {
        let strings = StringArray::from_iter_values((0..2048).map(|v| v.to_string()));
        let batch = RecordBatch::try_from_iter([("s", Arc::new(strings) as ArrayRef)]).unwrap();
        let indices = UInt32Array::from(vec![2047, 0]);
        let expected = take_record_batch(&batch, &indices).unwrap();
        let mut coalescer = BatchCoalescer::new(batch.schema(), 257);
        coalescer.push_batch_with_indices(batch, &indices).unwrap();
        coalescer.finish_buffered_batch().unwrap();
        assert_eq!(expected, coalescer.next_completed_batch().unwrap());
    }

    #[test]
    fn test_push_batch_with_indices_sparse_nullable_byte_schema_matches_take() {
        let strings = StringArray::from_iter((0..2048).map(|v| (v != 0).then(|| v.to_string())));
        let batch = RecordBatch::try_from_iter([("s", Arc::new(strings) as ArrayRef)]).unwrap();
        let indices = UInt32Array::from(vec![2047, 0]);
        let expected = take_record_batch(&batch, &indices).unwrap();
        let mut coalescer = BatchCoalescer::new(batch.schema(), 257);
        coalescer.push_batch_with_indices(batch, &indices).unwrap();
        coalescer.finish_buffered_batch().unwrap();
        assert_eq!(expected, coalescer.next_completed_batch().unwrap());
    }

    #[test]
    fn test_push_batch_with_indices_rejects_schema_mismatch() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("c0", DataType::Int32, false),
            Field::new("c1", DataType::Int32, false),
        ]));
        let mut coalescer = BatchCoalescer::new(schema, 100);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from_iter_values(0..5i32))],
        )
        .unwrap();
        let indices = UInt32Array::from(vec![0u32, 1]);
        let err = coalescer
            .push_batch_with_indices(batch, &indices)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Batch has 1 columns but BatchCoalescer expects 2"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_push_batch_with_indices_oob_is_atomic_and_uniform() {
        let int_only_schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)]));
        let int_batch = RecordBatch::try_new(
            Arc::clone(&int_only_schema),
            vec![Arc::new(Int32Array::from_iter_values(0..64i32))],
        )
        .unwrap();

        let view_schema = Arc::new(Schema::new(vec![Field::new(
            "c0",
            DataType::Utf8View,
            false,
        )]));
        let view_batch = RecordBatch::try_new(
            Arc::clone(&view_schema),
            vec![Arc::new(StringViewArray::from(vec!["a"; 64]))],
        )
        .unwrap();
        let mixed_schema = Arc::new(Schema::new(vec![
            Field::new("c0", DataType::Int32, false),
            Field::new("c1", DataType::Utf8View, false),
        ]));
        let mixed_batch = RecordBatch::try_new(
            Arc::clone(&mixed_schema),
            vec![
                Arc::new(Int32Array::from_iter_values(0..16i32)),
                Arc::new(StringViewArray::from(vec!["a"; 16])),
            ],
        )
        .unwrap();

        let short_indices = UInt32Array::from(vec![0u32, 1, 99]);
        let long_indices = {
            let mut values: Vec<u32> = (0..39).collect();
            values.push(99);
            UInt32Array::from(values)
        };
        let mixed_indices = UInt32Array::from(vec![0u32, 1, 2, 3, 0, 1, 2, 99]);

        for (schema, batch, indices, target_batch_size, source_len) in [
            (
                int_only_schema.clone(),
                int_batch.clone(),
                &short_indices,
                2,
                64,
            ),
            (int_only_schema, int_batch, &long_indices, 100, 64),
            (
                view_schema.clone(),
                view_batch.clone(),
                &short_indices,
                2,
                64,
            ),
            (view_schema, view_batch, &long_indices, 100, 64),
            (mixed_schema, mixed_batch, &mixed_indices, 4, 16),
        ] {
            let mut coalescer = BatchCoalescer::new(schema, target_batch_size);
            let err = coalescer
                .push_batch_with_indices(batch, indices)
                .unwrap_err()
                .to_string();
            let expected_err = format!(
                "Array index out of bounds, cannot get item at index 99 from {source_len} entries"
            );
            assert!(err.contains(&expected_err), "unexpected error: {err}");
            assert_eq!(coalescer.get_buffered_rows(), 0);
            assert!(!coalescer.has_completed_batch());
        }
    }

    #[test]
    fn test_push_batch_with_indices_sparse_byte_view_bounded_size() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "v",
            DataType::BinaryView,
            false,
        )]));
        let rows_per_batch = 2048;
        let num_batches = 64;
        let target_batch_size = 4 * num_batches;
        let mut coalescer = BatchCoalescer::new(Arc::clone(&schema), target_batch_size);

        for batch_idx in 0..num_batches {
            let values: Vec<Vec<u8>> = (0..rows_per_batch)
                .map(|row| {
                    format!("batch={batch_idx:04} row={row:04} padding padding padding")
                        .into_bytes()
                })
                .collect();
            let array = BinaryViewArray::from_iter(values.iter().map(|v| Some(v.as_slice())));
            assert!(
                !array.data_buffers().is_empty(),
                "need non-inline views to exercise the sparse path"
            );
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(array)]).unwrap();
            let indices = UInt32Array::from(vec![0u32]);
            coalescer.push_batch_with_indices(batch, &indices).unwrap();
        }

        let max_expected_size = 256 * 1024;
        let retained_size = coalescer.size();
        assert!(
            retained_size < max_expected_size,
            "retained {retained_size} bytes; expected under {max_expected_size}",
        );
    }

    #[test]
    fn test_push_batch_with_indices_preserves_biggest_bypass() {
        let schema = Arc::new(Schema::new(vec![Field::new("c0", DataType::Int32, false)]));
        let array = Int32Array::from_iter_values(0..1000i32);
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(array)]).unwrap();

        let mut coalescer = BatchCoalescer::new(Arc::clone(&schema), 100)
            .with_biggest_coalesce_batch_size(Some(50));

        let indices = UInt32Array::from_iter_values(0..500u32);
        coalescer.push_batch_with_indices(batch, &indices).unwrap();

        let output = coalescer.next_completed_batch().expect("one batch");
        assert_eq!(output.num_rows(), 500);
        assert!(coalescer.next_completed_batch().is_none());
    }
}
