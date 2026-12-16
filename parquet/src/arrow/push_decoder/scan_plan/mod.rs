// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`ScanPlan`]: the byte ranges that a push decoder may still read.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::iter::FusedIterator;
use std::ops::Range;
use std::sync::Arc;

use super::reader_builder::StageSchedule;
use crate::arrow::arrow_reader::{ReadPlanBuilder, RowSelection};
use crate::arrow::in_memory_row_group::{
    ColumnFetch, column_selection, columns_to_fetch, dictionary_range, page_range,
};
use crate::errors::ParquetError;
use crate::file::metadata::ParquetMetaData;
use crate::file::metadata::page_index::PageIndexProvider;
use crate::file::page_index::offset_index::PageLocation;

mod budget;
mod frontier;

pub(crate) use budget::{BudgetedReadPlan, RowBudget};
pub(crate) use frontier::{NextRowGroup, RowGroupFrontier};

/// One item of a [`ScanPlan`].
///
/// Two items are equal if their public fields are equal.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct PlannedRange {
    /// Byte range in the file.
    pub range: Range<u64>,
    /// Row group index in the file.
    pub row_group: usize,
    /// Leaf column index in the file.
    pub column: usize,
    /// What the range contains.
    pub kind: PageKind,
    /// First planned row that this range serves, counted from the start of
    /// the plan. The tests use it to check the order of the plan.
    #[cfg_attr(not(test), expect(dead_code))]
    pub(crate) first_row: u64,
    /// One past the last planned row that this range serves.
    #[cfg_attr(not(test), expect(dead_code))]
    pub(crate) last_row: u64,
    /// The decoding stage that reads this range.
    #[cfg_attr(not(test), expect(dead_code))]
    pub(crate) stage: ScanStage,
}

/// Compares the public fields only. `first_row` and `last_row` count from
/// the start of a plan, so they differ between two plans of the same decoder.
/// `stage` follows from the column and the decoder.
impl PartialEq for PlannedRange {
    fn eq(&self, other: &Self) -> bool {
        let Self {
            range,
            row_group,
            column,
            kind,
            first_row: _,
            last_row: _,
            stage: _,
        } = self;
        *range == other.range
            && *row_group == other.row_group
            && *column == other.column
            && *kind == other.kind
    }
}

impl Eq for PlannedRange {}

impl PlannedRange {
    /// Number of bytes in this range.
    pub fn len(&self) -> u64 {
        self.range.end - self.range.start
    }

    /// Returns `true` if this range contains no bytes.
    pub fn is_empty(&self) -> bool {
        self.range.is_empty()
    }
}

/// What a [`PlannedRange`] contains.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PageKind {
    /// The dictionary page of a column chunk.
    Dictionary,
    /// One data page.
    Data,
    /// A complete column chunk. The plan uses this when the column has no
    /// offset index, so page locations are unknown.
    ColumnChunk,
}

/// A decoding stage of a row group.
///
/// The decoder reads a column once per row group. A column that a predicate
/// reads is not read again for the output.
pub(crate) use super::reader_builder::Stage as ScanStage;

/// The byte ranges that a push decoder may still read, in the order that
/// decoding needs them.
///
/// Created by [`ParquetPushDecoder::scan_plan`]. Use it to fetch data before
/// the decoder asks for it.
///
/// A `ScanPlan` is an estimate of the ranges that the decoder may need. The
/// ranges in [`DecodeResult::NeedsData`] from
/// [`ParquetPushDecoder::try_decode`] are the ranges that it actually needs.
///
/// * The plan covers every byte that the decoder can request after the
///   plan is made. It can cover more, for example ranges that a
///   [`RowFilter`] makes unnecessary. One request can span more than one
///   planned range: without a row selection, the decoder requests a complete
///   column chunk, and the plan lists the pages of the column chunk.
/// * The ranges are generated on demand, as you iterate. The plan does not
///   calculate a range until you ask for it.
/// * The plan comes from the current state of the decoder. To plan the
///   whole scan, call [`ParquetPushDecoder::scan_plan`] once after
///   [`ParquetPushDecoderBuilder::build`] and keep the iterator. If you
///   rebuild the decoder with [`ParquetPushDecoder::into_builder`], the old
///   plan is not valid for the new decoder. Call `scan_plan` again on the new
///   decoder.
/// * Row groups are in read order. The order in a row group depends on the
///   [`RequestGranularity`]:
///   * With [`RequestGranularity::RowGroup`], the columns of the
///     [`RowFilter`] predicates come first, then the other output columns.
///   * With [`RequestGranularity::Batch`], the decoder evaluates the
///     predicates and decodes the output one window of `batch_size` rows at
///     a time. The plan lists the ranges of each window in the same order:
///     the predicate columns of the window, then its output columns. A range
///     is in the first window that reads it. A row group that
///     [`ParquetPushDecoder::try_next_reader`] reads has the order of
///     [`RequestGranularity::RowGroup`].
///
///     The decoder can request the ranges in another order. If the
///     predicates remove all rows of a window, the decoder does not request
///     the output ranges of that window. If a later window also reads one of
///     these ranges, the decoder requests it there, after the predicate
///     ranges of that later window.
///
///   In each stage, the ranges are ordered by the first row that they serve.
///   The ranges of one column chunk stay in file order.
/// * There is one range for each page if the column has an offset index,
///   and one range for the entire column chunk if not.
/// * The plan does not change decoding, does no I/O and does not depend
///   on pushed data.
/// * Without a row selection, the state of the plan does not grow with the
///   number of pages. With a row selection, the plan keeps the indexes of
///   the selected pages of each read column chunk of the current row group.
/// * If the decoder will return an error for a row group, the plan ends
///   before that row group. An example is a row selection with more rows
///   than the row group.
///
/// You can push the fetched ranges before the decoder requests them, or
/// keep them in your own cache and answer each `NeedsData` from it. See
/// [`ParquetPushDecoder::push_ranges`].
///
/// # Example
///
/// ```
/// # use std::collections::BTreeMap;
/// # use std::ops::Range;
/// # use bytes::Bytes;
/// # use arrow_array::record_batch;
/// # use parquet::DecodeResult;
/// # use parquet::arrow::ArrowWriter;
/// # use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
/// # use parquet::arrow::push_decoder::ParquetPushDecoderBuilder;
/// # use parquet::file::metadata::PageIndexPolicy;
/// # use parquet::file::properties::WriterProperties;
/// # let file = {
/// #   let mut buffer = vec![];
/// #   let batch = record_batch!(("a", Int32, [1, 2, 3, 4])).unwrap();
/// #   let props = WriterProperties::builder().set_max_row_group_row_count(Some(2)).build();
/// #   let mut writer = ArrowWriter::try_new(&mut buffer, batch.schema(), Some(props)).unwrap();
/// #   writer.write(&batch).unwrap();
/// #   writer.close().unwrap();
/// #   Bytes::from(buffer)
/// # };
/// # let fetch = |range: &Range<u64>| file.slice(range.start as usize..range.end as usize);
/// # // Join cached ranges that cover `range`, or fetch it.
/// # let read = |cache: &BTreeMap<u64, Bytes>, range: &Range<u64>| {
/// #     let mut data = Vec::new();
/// #     let mut position = range.start;
/// #     while position < range.end {
/// #         let Some((start, bytes)) = cache.range(..=position).next_back() else {
/// #             return fetch(range);
/// #         };
/// #         let end = (start + bytes.len() as u64).min(range.end);
/// #         if end <= position {
/// #             return fetch(range);
/// #         }
/// #         data.extend_from_slice(&bytes[(position - start) as usize..(end - start) as usize]);
/// #         position = end;
/// #     }
/// #     Bytes::from(data)
/// # };
/// # let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
/// # let metadata = ArrowReaderMetadata::load(&file, options).unwrap();
/// let mut decoder = ParquetPushDecoderBuilder::new_with_metadata(metadata)
///     .build()
///     .unwrap();
///
/// // Read ahead up to 1 MB into a cache
/// let mut cache = BTreeMap::new();
/// let mut cached = 0;
/// for planned in decoder.scan_plan() {
///     if cached + planned.len() > 1024 * 1024 {
///         break;
///     }
///     cached += planned.len();
///     cache.insert(planned.range.start, fetch(&planned.range));
/// }
///
/// // Answer each request from the cache
/// loop {
///     match decoder.try_decode().unwrap() {
///         DecodeResult::NeedsData(ranges) => {
///             // `read` takes the data from the cache. If a range is not in
///             // the cache, it fetches it here.
///             let data = ranges.iter().map(|range| read(&cache, range)).collect();
///             decoder.push_ranges(ranges, data).unwrap();
///         }
///         DecodeResult::Data(batch) => println!("{} rows", batch.num_rows()),
///         DecodeResult::Finished => break,
///     }
/// }
/// ```
///
/// [`RowFilter`]: crate::arrow::arrow_reader::RowFilter
/// [`RequestGranularity`]: super::RequestGranularity
/// [`RequestGranularity::RowGroup`]: super::RequestGranularity::RowGroup
/// [`RequestGranularity::Batch`]: super::RequestGranularity::Batch
/// [`ParquetPushDecoder::try_next_reader`]: super::ParquetPushDecoder::try_next_reader
/// [`DecodeResult::NeedsData`]: crate::DecodeResult::NeedsData
/// [`ParquetPushDecoder::scan_plan`]: super::ParquetPushDecoder::scan_plan
/// [`ParquetPushDecoder::into_builder`]: super::ParquetPushDecoder::into_builder
/// [`ParquetPushDecoder::try_decode`]: super::ParquetPushDecoder::try_decode
/// [`ParquetPushDecoder::push_ranges`]: super::ParquetPushDecoder::push_ranges
/// [`ParquetPushDecoderBuilder::build`]: super::ParquetPushDecoderBuilder::build
#[derive(Debug, Clone)]
pub struct ScanPlan {
    /// `None` for an empty plan, for example of a finished decoder.
    planner: Option<Box<Planner>>,
}

impl ScanPlan {
    /// A plan with no ranges.
    pub(crate) fn empty() -> Self {
        Self { planner: None }
    }
}

/// The state of a [`ScanPlan`] that is not empty.
#[derive(Debug, Clone)]
struct Planner {
    /// The decoder's row-group queue, selections and offset/limit budget, as
    /// they were when the plan was made.
    frontier: RowGroupFrontier,
    /// The row group that the decoder was fetching when the plan was made.
    /// It is planned first.
    active_row_group: Option<NextRowGroup>,
    /// The decoder reads `active_row_group` one window at a time.
    active_windowed: bool,
    /// The decoder's projection, predicates and batch size.
    columns: Arc<StageColumns>,
    /// Planned rows before the next row group.
    next_row: u64,
    /// The row group being planned, if any.
    current: Option<RowGroupRanges>,
    /// Whether planning has ended.
    done: bool,
}

/// The decoder's batch size and decoding stages.
#[derive(Debug)]
struct StageColumns {
    /// The output batch size, which aligns cached predicate reads.
    batch_size: usize,
    /// What each decoding stage fetches, shared with the decoder.
    stages: Arc<StageSchedule>,
    /// The decoder reads the row groups that it has not started one window
    /// of `batch_size` rows at a time.
    windowed: bool,
}

/// Builds a [`ScanPlan`] from a decoder's row-group frontier and the columns
/// each decoding stage reads.
#[derive(Debug)]
pub(crate) struct ScanPlanBuilder {
    frontier: RowGroupFrontier,
    active_row_group: Option<NextRowGroup>,
    active_windowed: bool,
    columns: StageColumns,
}

impl ScanPlanBuilder {
    /// Plan the row groups in `frontier`, decoding in batches of
    /// `batch_size` rows with the decoding stages `stages`. `windowed`: the
    /// decoder reads these row groups one window of `batch_size` rows at a
    /// time.
    pub(crate) fn new(
        frontier: RowGroupFrontier,
        batch_size: usize,
        stages: Arc<StageSchedule>,
        windowed: bool,
    ) -> Self {
        Self {
            frontier,
            active_row_group: None,
            active_windowed: false,
            columns: StageColumns {
                batch_size,
                stages,
                windowed,
            },
        }
    }

    /// Plan `active_row_group` first: the row group that the decoder is
    /// fetching, which the frontier has already handed over. `windowed`: the
    /// decoder reads it one window at a time.
    pub(crate) fn with_active_row_group(
        mut self,
        active_row_group: Option<NextRowGroup>,
        windowed: bool,
    ) -> Self {
        self.active_row_group = active_row_group;
        self.active_windowed = windowed;
        self
    }

    pub(crate) fn build(self) -> ScanPlan {
        let Self {
            frontier,
            active_row_group,
            active_windowed,
            columns,
        } = self;
        let planner = Planner {
            frontier,
            active_row_group,
            active_windowed,
            columns: Arc::new(columns),
            next_row: 0,
            current: None,
            done: false,
        };
        ScanPlan {
            planner: Some(Box::new(planner)),
        }
    }
}

impl Planner {
    /// Start planning the next row group the decoder will read.
    ///
    /// Returns `Ok(false)` when no row group remains. A row group that the
    /// offset/limit budget removes is planned with no ranges.
    fn plan_next_row_group(&mut self) -> Result<bool, ParquetError> {
        // Use the decoder's own row-group walk, so row groups that the
        // selection or the budget removes are skipped here too.
        let (next_row_group, windowed) = match self.active_row_group.take() {
            Some(active) => (Some(active), self.active_windowed),
            None => (
                self.frontier.next_readable_row_group()?,
                self.columns.windowed,
            ),
        };
        let Some(NextRowGroup {
            row_group_idx,
            row_count,
            selection,
            budget,
        }) = next_row_group
        else {
            return Ok(false);
        };

        let filtered = self.frontier.has_predicates;
        let selection = if filtered {
            // Predicates see every selected row. Offset and limit apply to
            // their output, so they cannot be applied before decoding.
            selection
        } else {
            // Apply offset and limit as the decoder does before it requests
            // the output columns.
            let plan_builder =
                ReadPlanBuilder::new(self.columns.batch_size).with_selection(selection);
            let BudgetedReadPlan {
                plan_builder,
                rows_after_budget,
                remaining_budget,
                ..
            } = budget.apply_to_plan(plan_builder, row_count);
            self.frontier
                .update_budget_after_row_group(remaining_budget);
            if rows_after_budget == 0 {
                self.current = None;
                return Ok(true);
            }
            plan_builder.selection().cloned()
        };

        let rows = SelectedRows::new(selection.as_ref(), row_count);
        let first_row = self.next_row;
        self.next_row += rows.selected_before(row_count);

        let metadata = &self.frontier.parquet_metadata;
        let page_index = metadata
            .page_index()
            .filter(|page_index| page_index.has_offset_indexes())
            .cloned();
        let row_group = metadata.row_group(row_group_idx);

        // Predicate columns that are cached for the output are fetched with the
        // selection expanded to batch boundaries. See `fetch_ranges`.
        let stages = &self.columns.stages;
        let expanded_selection = match (&selection, stages.cache_projection()) {
            (Some(selection), Some(_)) => {
                Some(selection.expand_to_batch_boundaries(self.columns.batch_size, row_count))
            }
            _ => None,
        };

        let num_columns = row_group.columns().len();
        let mut planned_columns = vec![false; num_columns];
        // `columns_to_fetch` filters, so it gives no size hint. Reserve for
        // every column to avoid growing the vector one column at a time.
        let mut cursors = Vec::with_capacity(num_columns);
        for (stage, fetch) in stages.stages() {
            // The decoder reuses a column that an earlier stage read.
            let columns =
                columns_to_fetch(fetch.projection, num_columns, |idx| planned_columns[idx]);
            let stage_start = cursors.len();
            cursors.extend(columns.map(|column_idx| (column_idx, stage)));
            for &(column_idx, _) in &cursors[stage_start..] {
                planned_columns[column_idx] = true;
            }
        }
        // The plan keeps `cursors` until the end of the row group. Release
        // the capacity that a narrow projection does not use.
        cursors.shrink_to_fit();

        let row_group = RowGroupContext {
            row_group_idx,
            row_count,
            first_row,
            rows,
            selection,
            expanded_selection,
            window_rows: windowed.then_some(self.columns.batch_size as u64),
            stages: Arc::clone(&self.columns.stages),
            metadata: Arc::clone(metadata),
            page_index,
        };
        self.current = Some(RowGroupRanges::new(row_group, cursors));
        Ok(true)
    }
}

impl Iterator for ScanPlan {
    type Item = PlannedRange;

    fn next(&mut self) -> Option<PlannedRange> {
        self.planner.as_mut()?.next()
    }
}

impl Planner {
    fn next(&mut self) -> Option<PlannedRange> {
        loop {
            if let Some(range) = self.current.as_mut().and_then(RowGroupRanges::next) {
                return Some(range);
            }
            if self.done {
                return None;
            }
            match self.plan_next_row_group() {
                Ok(true) => {}
                // The decoder reports the same error when it reaches this row
                // group. The plan is advisory, so it ends here.
                Ok(false) | Err(_) => {
                    self.current = None;
                    self.done = true;
                }
            }
        }
    }
}

/// Once [`ScanPlan::next`] returns `None`, it always returns `None`.
impl FusedIterator for ScanPlan {}

/// The planned ranges of one row group, in decode order.
///
/// The ranges are a merge of one cursor per read column chunk. A cursor
/// returns the ranges of its column chunk in file order, and their first
/// rows do not decrease. A heap picks the cursor whose next range has the
/// smallest [`RangeKey`], so the ranges are in decode order without
/// collecting and sorting all of them.
///
/// A cursor is one heap entry: the sort key of its next range, the cursor
/// position and the position of that range. The other parts of the range
/// are computed again when the entry is popped. Thus a cursor stores no
/// state other than its heap entry, unless the selection removes pages.
#[derive(Debug, Clone)]
struct RowGroupRanges {
    row_group: RowGroupContext,
    /// The leaf column index and the reading stage of each cursor. A
    /// [`HeapEntry`] refers to a cursor by its position in this list.
    cursors: Vec<(usize, ScanStage)>,
    /// For each cursor, the indexes of the data pages that the decoder
    /// reads, if the selection removes pages. `None` if no cursor has such
    /// a list.
    selected: Option<Vec<Option<Vec<usize>>>>,
    /// The next range of each cursor that has one, smallest first.
    heap: BinaryHeap<Reverse<HeapEntry>>,
}

/// What the ranges of one row group are computed from.
#[derive(Debug, Clone)]
struct RowGroupContext {
    row_group_idx: usize,
    row_count: usize,
    /// Planned rows before this row group.
    first_row: u64,
    rows: SelectedRows,
    /// The selection the decoder uses to choose pages.
    selection: Option<RowSelection>,
    /// The selection expanded to batch boundaries, for cached predicate
    /// columns.
    expanded_selection: Option<RowSelection>,
    /// The planned rows of one window, if the decoder reads the row group
    /// one window at a time. See [`RangeKey`].
    window_rows: Option<u64>,
    /// What each decoding stage fetches.
    stages: Arc<StageSchedule>,
    /// The file metadata, for the byte ranges of the column chunks.
    metadata: Arc<ParquetMetaData>,
    /// The file's page index, if it has offset indexes.
    page_index: Option<Arc<dyn PageIndexProvider>>,
}

/// How the heap orders the next ranges of different column chunks: by first
/// row, then more rows first (a dictionary page), then by file offset. The
/// ranges of one column chunk keep file order, also a page with no planned
/// rows that the predicate cache reads.
///
/// The key is `(first row, Reverse(last row), range start)`.
type RangeOrder = (u64, Reverse<u64>, u64);

/// The decode order of a range: `(window, stage, order)`.
///
/// The decoder reads the stages of a row group in order. Without windows,
/// the window is 0, so all ranges of a stage come before the next stage.
/// With windows, the decoder runs all stages for the first `batch_size`
/// planned rows of the row group, then for the next `batch_size` rows, and
/// so on. The window of a range is the window of its first row:
///
/// ```text
/// batch_size = 100, predicate on `a`, output `c`
///
/// rows:     0        100       200
/// a pages:  ├─ a0 ───┼─ a1 ────┤
/// c pages:  ├ c0 ┼ c1 ┼ c2 ┼ c3 ┤
/// plan:     a0 c0 c1 a1 c2 c3
/// ```
type RangeKey = (u64, ScanStage, RangeOrder);

/// A heap entry: the sort key of the next range of a cursor, the position
/// of the cursor in [`RowGroupRanges::cursors`], and the [`HeadPosition`] of
/// that range. The cursor position breaks ties, so ranges with equal keys
/// stay in file order of their columns.
type HeapEntry = (RangeKey, u32, HeadPosition);

/// Which range of a column chunk is next: [`CHUNK`], [`DICTIONARY`], or the
/// position of a data page in the pages that the decoder reads.
type HeadPosition = u32;

/// The next range is the whole column chunk. The column has no offset index.
const CHUNK: HeadPosition = u32::MAX;

/// The next range is the dictionary page.
const DICTIONARY: HeadPosition = u32::MAX - 1;

/// Converts a cursor or page position to a heap entry field.
fn position(position: usize) -> u32 {
    u32::try_from(position).expect("fewer than u32::MAX - 1 columns and pages")
}

/// The data pages of a column chunk that the decoder reads, in page order.
#[derive(Debug, Clone, Copy)]
enum PageSet<'a> {
    /// Every page of the offset index, which has this many pages.
    All(usize),
    /// The pages at these indexes in the offset index.
    Selected(&'a [usize]),
}

impl PageSet<'_> {
    fn len(&self) -> usize {
        match self {
            Self::All(len) => *len,
            Self::Selected(pages) => pages.len(),
        }
    }

    /// Index in the offset index of the page at `position`.
    fn page(&self, position: usize) -> usize {
        match self {
            Self::All(_) => position,
            Self::Selected(pages) => pages[position],
        }
    }
}

impl RowGroupRanges {
    fn new(row_group: RowGroupContext, cursors: Vec<(usize, ScanStage)>) -> Self {
        let mut selected = None;
        let mut heap = Vec::with_capacity(cursors.len());
        for (slot, &(column_idx, stage)) in cursors.iter().enumerate() {
            let (head, pages) = row_group.first_range(column_idx, stage);
            if let Some(pages) = pages {
                selected.get_or_insert_with(|| vec![None; cursors.len()])[slot] = Some(pages);
            }
            if let Some((order, head)) = head {
                heap.push(Reverse((row_group.key(stage, order), position(slot), head)));
            }
        }
        Self {
            row_group,
            cursors,
            selected,
            heap: BinaryHeap::from(heap),
        }
    }

    /// The data pages that the decoder reads of the cursor at `slot`, whose
    /// page locations are `locations`.
    fn pages(&self, slot: usize, locations: &[PageLocation]) -> PageSet<'_> {
        match self
            .selected
            .as_ref()
            .and_then(|selected| selected[slot].as_ref())
        {
            Some(pages) => PageSet::Selected(pages),
            None => PageSet::All(locations.len()),
        }
    }

    fn next(&mut self) -> Option<PlannedRange> {
        let Reverse(((_, stage, (first_row, Reverse(last_row), start)), slot, head)) =
            self.heap.pop()?;
        let row_group = &self.row_group;
        let column_idx = self.cursors[slot as usize].0;
        let (end, kind) = if head == CHUNK {
            (row_group.chunk(column_idx).end, PageKind::ColumnChunk)
        } else {
            let locations = row_group
                .locations(column_idx)
                .expect("pages have locations");
            let pages = self.pages(slot as usize, locations);
            let (end, kind, next) = if head == DICTIONARY {
                (locations[0].offset as u64, PageKind::Dictionary, 0)
            } else {
                let page = page_range(&locations[pages.page(head as usize)]);
                (page.end, PageKind::Data, head as usize + 1)
            };
            if let Some(order) = row_group.data_page(locations, pages, next) {
                let key = row_group.key(stage, order);
                self.heap.push(Reverse((key, slot, position(next))));
            }
            (end, kind)
        };
        Some(PlannedRange {
            range: start..end,
            row_group: self.row_group.row_group_idx,
            column: column_idx,
            kind,
            first_row,
            last_row,
            stage,
        })
    }
}

impl RowGroupContext {
    /// The [`RangeKey`] of a range that `stage` reads, ordered by `order`.
    fn key(&self, stage: ScanStage, order: RangeOrder) -> RangeKey {
        let window = match self.window_rows {
            Some(window_rows) => (order.0 - self.first_row) / window_rows,
            None => 0,
        };
        (window, stage, order)
    }

    fn locations(&self, column_idx: usize) -> Option<&[PageLocation]> {
        self.page_index
            .as_ref()?
            .offset_index(self.row_group_idx, column_idx)
            .map(|offset_index| offset_index.page_locations().as_slice())
    }

    /// Byte range of the whole column chunk.
    fn chunk(&self, column_idx: usize) -> Range<u64> {
        let (start, len) = self
            .metadata
            .row_group(self.row_group_idx)
            .column(column_idx)
            .byte_range();
        start..start + len
    }

    /// Planned rows of the whole row group.
    fn row_group_rows(&self) -> Range<u64> {
        self.first_row..self.first_row + self.rows.selected_before(self.row_count)
    }

    /// Planned rows of the data page at `idx` in `locations`.
    fn page_rows(&self, locations: &[PageLocation], idx: usize) -> Range<u64> {
        let raw_end = locations
            .get(idx + 1)
            .map(|next| next.first_row_index as usize)
            .unwrap_or(self.row_count);
        let first_row = self.first_row
            + self
                .rows
                .selected_before(locations[idx].first_row_index as usize);
        first_row..self.first_row + self.rows.selected_before(raw_end)
    }

    /// The sort key of the data page at `position` in `pages`, if any.
    fn data_page(
        &self,
        locations: &[PageLocation],
        pages: PageSet<'_>,
        position: usize,
    ) -> Option<RangeOrder> {
        if position >= pages.len() {
            return None;
        }
        let idx = pages.page(position);
        let rows = self.page_rows(locations, idx);
        Some((rows.start, Reverse(rows.end), locations[idx].offset as u64))
    }

    /// The first range of one column chunk: its sort key and position, or
    /// `None` if the column chunk has no range. Also returns the data pages
    /// that the decoder reads, if the selection removes pages.
    ///
    /// The ranges are the same bytes that `InMemoryRowGroup::fetch_ranges`
    /// requests, split at page boundaries when page locations are known.
    fn first_range(
        &self,
        column_idx: usize,
        stage: ScanStage,
    ) -> (Option<(RangeOrder, HeadPosition)>, Option<Vec<usize>>) {
        let fetch_selection = column_selection(
            self.selection.as_ref(),
            self.expanded_selection.as_ref(),
            self.stages.fetch(stage).cache_projection,
            column_idx,
        );
        let all_locations = self.locations(column_idx);
        let fetch = ColumnFetch::new(self.chunk(column_idx), all_locations, fetch_selection);
        // The decoder fetches a whole column chunk as one range. If page
        // locations are known, the plan splits it into the same bytes, page
        // by page.
        let locations = all_locations.filter(|l| !l.is_empty());
        let (locations, dictionary, selected) = match (fetch, locations) {
            (ColumnFetch::Chunk { range }, Some(locations)) => {
                (locations, dictionary_range(range.start, locations), None)
            }
            (ColumnFetch::Chunk { range }, None) => {
                let rows = self.row_group_rows();
                let order = (rows.start, Reverse(rows.end), range.start);
                return (Some((order, CHUNK)), None);
            }
            (
                ColumnFetch::Pages {
                    dictionary,
                    locations,
                    pages,
                },
                _,
            ) => (locations, dictionary, Some(pages)),
        };
        let pages = match &selected {
            Some(pages) => PageSet::Selected(pages),
            None => PageSet::All(locations.len()),
        };

        let head = if let Some(dictionary) = dictionary {
            // The dictionary serves exactly the rows of the data pages read.
            let rows = match pages.len() {
                0 => self.row_group_rows(),
                len => {
                    let first = self.page_rows(locations, pages.page(0));
                    let last = self.page_rows(locations, pages.page(len - 1));
                    first.start..last.end
                }
            };
            Some((
                (rows.start, Reverse(rows.end), dictionary.start),
                DICTIONARY,
            ))
        } else {
            self.data_page(locations, pages, 0).map(|order| (order, 0))
        };
        (head, selected)
    }
}

/// Counts the selected rows before a position in a row group.
#[derive(Debug, Clone)]
struct SelectedRows {
    /// `(first raw row, selected rows before it, selected)` per selector.
    /// `None` when every row is selected.
    runs: Option<Vec<(usize, u64, bool)>>,
}

impl SelectedRows {
    fn new(selection: Option<&RowSelection>, row_count: usize) -> Self {
        let runs = selection.map(|selection| {
            let mut runs = Vec::new();
            let mut raw = 0;
            let mut selected = 0;
            for selector in selection.iter() {
                if selector.row_count == 0 {
                    continue;
                }
                runs.push((raw, selected, !selector.skip));
                raw += selector.row_count;
                if !selector.skip {
                    selected += selector.row_count as u64;
                }
            }
            // A selection shorter than the row group skips the trailing rows.
            if raw < row_count {
                runs.push((raw, selected, false));
            }
            runs
        });
        Self { runs }
    }

    /// The number of selected rows in `0..raw`.
    fn selected_before(&self, raw: usize) -> u64 {
        let Some(runs) = &self.runs else {
            return raw as u64;
        };
        let idx = runs.partition_point(|(start, _, _)| *start < raw);
        let Some(&(start, selected_before, selected)) = idx.checked_sub(1).map(|idx| &runs[idx])
        else {
            return 0;
        };
        if selected {
            selected_before + (raw - start) as u64
        } else {
            selected_before
        }
    }
}

#[cfg(test)]
mod tests;
