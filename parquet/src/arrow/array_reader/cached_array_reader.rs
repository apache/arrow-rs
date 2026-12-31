// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`CachedArrayReader`] wrapper around [`ArrayReader`]

use crate::arrow::array_reader::ArrayReader;
use crate::arrow::array_reader::row_group_cache::{CacheEntry, Lookup, RowGroupCache};
use crate::arrow::arrow_reader::metrics::ArrowReaderMetrics;
use crate::errors::Result;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, UInt32Array, new_empty_array};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use arrow_schema::DataType as ArrowType;
use std::any::Any;
use std::sync::{Arc, RwLock};

/// Role of the cached array reader
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheRole {
    /// Predicate reader. The first producer of a column inserts what it
    /// decodes. Later producers of the column read from the cache.
    Producer,
    /// Output reader. It reads from the cache and removes the entries that it
    /// has moved past.
    Consumer,
}

/// A cached wrapper around an ArrayReader that avoids duplicate decoding
/// when the same column appears in both filter predicates and output projection.
///
/// The cache keeps what a predicate reader decoded, in the extent it decoded
/// it. It never makes a reader decode more rows than the reader would decode
/// without the cache.
///
/// The reader can operate in two roles:
/// - Producer: During filter phase, the first producer of a column inserts
///   one entry per batch into the cache. The entry holds the rows the
///   batch read from the inner reader. Later producers of the
///   same column only read from the cache.
/// - Consumer: During output building, serves rows from cache entries that
///   cover them, reads exactly the other rows from the inner reader, and
///   removes the entries that it has moved past.
///
/// The first producer is the reader that the shared cache registers first
/// for a column. The reader builder could decide this statically, but it
/// would need a per-column insert mask in the public [`CacheOptions`].
///
/// [`CacheOptions`]: crate::arrow::array_reader::CacheOptions
///
/// # Selecting the rows of an entry
///
/// A later reader collects the rows it wants from one entry as a bitmap of
/// the span. On `consume_batch`, it filters `wanted` by `held` to get the
/// positions of these rows in the entry array:
///
/// ```text
/// span rows       0 1 2 3 4 5 6 7
/// held            1 0 1 1 0 1 1 0      entry array: a b c d e
/// wanted          1 0 0 1 0 1 0 0
/// filter(wanted, held) = 1 0 1 1 0  -> output: a c d
/// ```
///
/// The reader slices the entry array if these positions are consecutive,
/// and filters it otherwise.
///
/// # Rows that a span does not hold
///
/// The span of an entry also covers the rows that the first producer skipped
/// (see [`CacheEntry`]). The selection of every later reader is a subset of
/// the selection of the first producer, so a later reader reads such a row
/// only if it decodes a contiguous chunk and filters it with a mask
/// ([`RowSelectionPolicy::Mask`]). The mask discards the row, so the reader
/// fills it with any value of the entry instead of decoding the pages of the
/// row a second time. It selects with one `take` when `wanted` has a row
/// that `held` does not have.
///
/// [`RowSelectionPolicy::Mask`]: crate::arrow::arrow_reader::RowSelectionPolicy::Mask
///
/// # Memory
///
/// The memory consumption of the cache has two stages:
/// 1. During the filter phase, the memory increases as the cache is populated
/// 2. It peaks when filters are built.
/// 3. It decreases as the cached data is consumed.
///
/// An output array that is a slice of one entry keeps the whole entry array
/// alive after the cache removes the entry. An entry holds at most one
/// producer batch, the same bound as the arrays that the inner readers slice.
///
/// ```text
///    ▲
///    │     ╭─╮
///    │    ╱   ╲
///    │   ╱     ╲
///    │  ╱       ╲
///    │ ╱         ╲
///    │╱           ╲
///    └─────────────╲──────► Time
///    │      │      │
///    Filter  Peak  Consume
///    Phase (Built) (Decrease)
/// ```
pub struct CachedArrayReader {
    /// The underlying array reader
    inner: Box<dyn ArrayReader>,
    /// Shared cache for this row group
    shared_cache: Arc<RwLock<RowGroupCache>>,
    /// Column index of this reader in the shared cache
    column_idx: usize,
    /// Number of rows in the row group
    row_count: usize,
    /// Current logical position in the data stream for this reader
    outer_position: usize,
    /// Current position in `inner`. It lags `outer_position` while the reader
    /// skips rows or serves them from the cache.
    inner_position: usize,
    /// Rows read from `inner` and not yet consumed
    inner_reads: usize,
    /// Bit `i` is set if this batch read row `span_start + i` from `inner`.
    /// Only tracked if `inserts`.
    decoded: BooleanBufferBuilder,
    /// Span start of the next entry that this reader inserts
    span_start: usize,
    /// Rows for the next `consume_batch`, in row order
    pending: Vec<Pending>,
    /// Position of `outer_position` relative to the cache entries, if it is
    /// current. It saves a shared cache lookup per run of selected rows.
    cursor: Lookup,
    /// Role of this reader (Producer or Consumer)
    role: CacheRole,
    /// True if this reader inserts its reads into the shared cache
    inserts: bool,
    /// Statistics to report on the Cache behavior
    metrics: ArrowReaderMetrics,
}

/// A cursor that forces a lookup on the next read
const STALE_CURSOR: Lookup = Lookup::Gap { end: 0 };

impl CachedArrayReader {
    /// Creates a new cached array reader with the specified role
    pub fn new(
        inner: Box<dyn ArrayReader>,
        cache: Arc<RwLock<RowGroupCache>>,
        column_idx: usize,
        row_count: usize,
        role: CacheRole,
        metrics: ArrowReaderMetrics,
    ) -> Self {
        let inserts =
            role == CacheRole::Producer && cache.write().unwrap().register_producer(column_idx);
        Self {
            inner,
            shared_cache: cache,
            column_idx,
            row_count,
            outer_position: 0,
            inner_position: 0,
            inner_reads: 0,
            decoded: BooleanBufferBuilder::new(0),
            span_start: 0,
            pending: Vec::new(),
            cursor: STALE_CURSOR,
            role,
            inserts,
            metrics,
        }
    }

    /// Reads up to `max_records` rows at `outer_position` from the inner reader
    ///
    /// The rows stay in the inner reader until `consume_batch`, so that a
    /// sparse selection costs one inner array per batch, not one per run.
    fn read_from_inner(&mut self, max_records: usize) -> Result<usize> {
        // Past the last row there is nothing to read, and looking for a row would
        // skip an inner reader that served nothing through the whole row group
        if self.outer_position >= self.row_count {
            return Ok(0);
        }
        if self.inner_position < self.outer_position {
            let to_skip = self.outer_position - self.inner_position;
            let skipped = self.inner.skip_records(to_skip)?;
            assert_eq!(skipped, to_skip);
            self.inner_position += skipped;
        }
        let read = self.inner.read_records(max_records)?;
        if read == 0 {
            return Ok(0);
        }
        let rows = self.outer_position..self.outer_position + read;
        if self.inserts {
            let decoded = &mut self.decoded;
            decoded.append_n(rows.start - self.span_start - decoded.len(), false);
            decoded.append_n(read, true);
        }
        match self.pending.last_mut() {
            Some(Pending::Inner(len)) => *len += read,
            _ => self.pending.push(Pending::Inner(read)),
        }
        self.inner_reads += read;
        self.inner_position += read;
        self.outer_position += read;
        Ok(read)
    }

    /// Adds `len` rows at `outer_position` of the entry at `self.cursor` to
    /// the pending rows
    ///
    /// It clones the entry only when the rows start a new pending entry,
    /// because a sparse selection pushes one row at a time.
    fn push_cached(&mut self, len: usize) {
        let Lookup::Entry(entry) = &self.cursor else {
            unreachable!("cached rows come from an entry")
        };
        let offset = self.outer_position - entry.span_start();
        if let Some(Pending::Cached {
            entry: last_entry,
            first,
            wanted,
        }) = self.pending.last_mut()
            && Arc::ptr_eq(last_entry, entry)
        {
            wanted.append_n(offset - *first - wanted.len(), false);
            wanted.append_n(len, true);
            return;
        }
        let mut wanted = BooleanBufferBuilder::new(len);
        wanted.append_n(len, true);
        self.pending.push(Pending::Cached {
            entry: Arc::clone(entry),
            first: offset,
            wanted,
        });
    }

    /// Makes `self.cursor` current for `outer_position`
    fn locate(&mut self) {
        let pos = self.outer_position;
        let current = match &self.cursor {
            Lookup::Entry(entry) => entry.end() > pos,
            Lookup::Gap { end } => pos < *end,
        };
        if !current {
            self.cursor = self
                .shared_cache
                .read()
                .unwrap()
                .lookup(self.column_idx, pos);
        }
    }
}

/// Rows that a [`CachedArrayReader`] returns on the next `consume_batch`
enum Pending {
    /// Rows read from the inner reader
    Inner(usize),
    /// Rows of the span of one cache entry
    Cached {
        entry: Arc<CacheEntry>,
        /// Offset in the span of the first wanted row
        first: usize,
        /// Bit `i` is set if the reader wants row `first + i` of the span
        wanted: BooleanBufferBuilder,
    },
}

/// The rows of `entry` that `wanted` selects, a bitmap of the span from
/// offset `first`, and the number of them that the entry holds
///
/// A selected row that the entry does not hold gets a filler value. Only a
/// mask chunk selects such rows, and its mask drops them.
fn select_wanted(
    entry: &CacheEntry,
    first: usize,
    wanted: &BooleanBuffer,
) -> Result<(ArrayRef, usize)> {
    let held = entry.held().slice(first, wanted.len());
    let base = entry.held().slice(0, first).count_set_bits();
    let wanted_count = wanted.count_set_bits();
    let array = entry.array();
    let relative = if held.count_set_bits() == held.len() {
        // The entry holds every row of the window, so the positions in the
        // entry array are the positions in the span
        wanted.clone()
    } else {
        let hits = (wanted & &held).count_set_bits();
        if hits < wanted_count {
            return Ok((take_with_fill(array, base, &held, wanted)?, hits));
        }
        // Positions in the entry array of the wanted rows
        arrow_select::filter::filter(
            &BooleanArray::new(wanted.clone(), None),
            &BooleanArray::new(held, None),
        )?
        .as_boolean()
        .values()
        .clone()
    };
    let single_run = {
        let mut runs = relative.set_slices();
        match (runs.next(), runs.next()) {
            (Some(run), None) => Some(run),
            _ => None,
        }
    };
    let out = match single_run {
        Some((start, end)) => array.slice(base + start, end - start),
        None => arrow_select::filter::filter(
            &array.slice(base, relative.len()),
            &BooleanArray::new(relative, None),
        )?,
    };
    Ok((out, wanted_count))
}

/// Index of the shortest value of `array`, if its values are offset-based
///
/// A `take` copies an offset-based value once per index, so filler rows that
/// repeat a large value can use a lot of memory or overflow the offsets.
/// Other types copy a fixed number of bytes per index, so index 0 is fine.
fn shortest_value_index(array: &ArrayRef) -> usize {
    fn shortest<O: arrow_array::OffsetSizeTrait>(offsets: &[O]) -> usize {
        (0..offsets.len() - 1)
            .min_by_key(|&i| offsets[i + 1] - offsets[i])
            .unwrap_or(0)
    }
    match array.data_type() {
        ArrowType::Utf8 => shortest(array.as_string::<i32>().value_offsets()),
        ArrowType::LargeUtf8 => shortest(array.as_string::<i64>().value_offsets()),
        ArrowType::Binary => shortest(array.as_binary::<i32>().value_offsets()),
        ArrowType::LargeBinary => shortest(array.as_binary::<i64>().value_offsets()),
        _ => 0,
    }
}

/// Selects the `wanted` rows of `array` with one `take`
///
/// `held` is the bitmap of the same rows. Bit `i` of it set means that the
/// next held value is in `array`, from index `base` on.
fn take_with_fill(
    array: &ArrayRef,
    base: usize,
    held: &BooleanBuffer,
    wanted: &BooleanBuffer,
) -> Result<ArrayRef> {
    let fill_index = shortest_value_index(array) as u32;
    let mut indices = Vec::with_capacity(wanted.count_set_bits());
    let mut next = base as u32;
    let held_chunks = held.bit_chunks();
    let wanted_chunks = wanted.bit_chunks();
    for (held, wanted) in held_chunks.iter_padded().zip(wanted_chunks.iter_padded()) {
        match (held, wanted) {
            (u64::MAX, u64::MAX) => indices.extend(next..next + 64),
            (0, u64::MAX) => indices.resize(indices.len() + 64, fill_index),
            _ => {
                let mut bits = wanted;
                while bits != 0 {
                    let bit = bits.trailing_zeros();
                    indices.push(if (held >> bit) & 1 == 1 {
                        next + (held & ((1 << bit) - 1)).count_ones()
                    } else {
                        fill_index
                    });
                    bits &= bits - 1;
                }
            }
        }
        next += held.count_ones();
    }
    Ok(arrow_select::take::take(
        array.as_ref(),
        &UInt32Array::from(indices),
        None,
    )?)
}

impl ArrayReader for CachedArrayReader {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_data_type(&self) -> &ArrowType {
        self.inner.get_data_type()
    }

    fn read_records(&mut self, num_records: usize) -> Result<usize> {
        if self.inserts {
            // The first producer never finds its own rows in the cache
            return self.read_from_inner(num_records);
        }
        let mut read = 0;
        while read < num_records {
            self.locate();
            let pos = self.outer_position;
            let remaining = num_records - read;
            match &self.cursor {
                Lookup::Entry(entry) => {
                    let len = remaining.min(entry.end() - pos);
                    self.push_cached(len);
                    self.outer_position += len;
                    read += len;
                }
                Lookup::Gap { end } => {
                    let len = remaining.min(end - pos);
                    let read_from_inner = self.read_from_inner(len)?;
                    read += read_from_inner;
                    if read_from_inner < len {
                        // End of the inner reader
                        break;
                    }
                }
            }
        }
        Ok(read)
    }

    fn skip_records(&mut self, num_records: usize) -> Result<usize> {
        // The inner reader skips lazily, on the next read that misses the cache
        self.outer_position += num_records;
        Ok(num_records)
    }

    fn consume_batch(&mut self) -> Result<ArrayRef> {
        let inner_reads = std::mem::take(&mut self.inner_reads);
        self.metrics.increment_inner_reads(inner_reads);

        let inner_array = if inner_reads > 0 {
            let array = self.inner.consume_batch()?;
            if self.inserts {
                let entry =
                    CacheEntry::new(Arc::clone(&array), self.span_start, self.decoded.finish());
                self.span_start = entry.end();
                // A full cache skips the insert. The consumer then reads these
                // rows from its own inner reader.
                self.shared_cache
                    .write()
                    .unwrap()
                    .insert(self.column_idx, entry);
            }
            Some(array)
        } else {
            None
        };

        let mut inner_offset = 0;
        let mut cache_reads = 0;
        let mut arrays = std::mem::take(&mut self.pending)
            .into_iter()
            .map(|pending| match pending {
                Pending::Inner(len) => {
                    let array = inner_array.as_ref().unwrap();
                    inner_offset += len;
                    if len == array.len() {
                        return Ok(Arc::clone(array));
                    }
                    Ok(array.slice(inner_offset - len, len))
                }
                Pending::Cached {
                    entry,
                    first,
                    mut wanted,
                } => {
                    let (array, hits) = select_wanted(&entry, first, &wanted.finish())?;
                    cache_reads += hits;
                    Ok(array)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        self.metrics.increment_cache_reads(cache_reads);

        if self.role == CacheRole::Consumer {
            if let Lookup::Entry(entry) = &self.cursor
                && entry.end() <= self.outer_position
            {
                self.cursor = STALE_CURSOR;
            }
            self.shared_cache
                .write()
                .unwrap()
                .remove_before(self.column_idx, self.outer_position);
        }

        match arrays.len() {
            0 => Ok(new_empty_array(self.inner.get_data_type())),
            1 => Ok(arrays.pop().unwrap()),
            _ => Ok(arrow_select::concat::concat(
                &arrays.iter().map(|a| a.as_ref()).collect::<Vec<_>>(),
            )?),
        }
    }

    fn get_def_levels(&self) -> Option<&[i16]> {
        None // we don't allow nullable parent for now.
    }

    fn get_rep_levels(&self) -> Option<&[i16]> {
        None
    }

    fn max_def_level(&self) -> i16 {
        self.inner.max_def_level()
    }
}

#[cfg(test)]
#[expect(clippy::single_range_in_vec_init)]
mod tests {
    use super::*;
    use crate::arrow::array_reader::ArrayReader;
    use crate::arrow::array_reader::row_group_cache::RowGroupCache;
    use arrow_array::{ArrayRef, Int32Array};
    use std::ops::Range;
    use std::sync::{Arc, RwLock};

    // Mock ArrayReader for testing. Like the real readers, it buffers the rows
    // of several reads, with skips between them, until `consume_batch`.
    struct MockArrayReader {
        data: Vec<i32>,
        position: usize,
        buffered: Vec<i32>,
        data_type: ArrowType,
    }

    impl MockArrayReader {
        fn new(data: Vec<i32>) -> Self {
            Self {
                data,
                position: 0,
                buffered: Vec::new(),
                data_type: ArrowType::Int32,
            }
        }
    }

    impl ArrayReader for MockArrayReader {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn get_data_type(&self) -> &ArrowType {
            &self.data_type
        }

        fn read_records(&mut self, batch_size: usize) -> Result<usize> {
            let remaining = self.data.len() - self.position;
            let to_read = std::cmp::min(batch_size, remaining);
            self.buffered
                .extend_from_slice(&self.data[self.position..self.position + to_read]);
            self.position += to_read;
            Ok(to_read)
        }

        fn consume_batch(&mut self) -> Result<ArrayRef> {
            Ok(Arc::new(Int32Array::from(std::mem::take(
                &mut self.buffered,
            ))))
        }

        fn skip_records(&mut self, num_records: usize) -> Result<usize> {
            let remaining = self.data.len() - self.position;
            let to_skip = std::cmp::min(num_records, remaining);
            self.position += to_skip;
            Ok(to_skip)
        }

        fn get_def_levels(&self) -> Option<&[i16]> {
            None
        }

        fn get_rep_levels(&self) -> Option<&[i16]> {
            None
        }
    }

    fn new_cached_reader(
        data: Vec<i32>,
        cache: &Arc<RwLock<RowGroupCache>>,
        column_idx: usize,
        role: CacheRole,
        metrics: &ArrowReaderMetrics,
    ) -> CachedArrayReader {
        let row_count = data.len();
        CachedArrayReader::new(
            Box::new(MockArrayReader::new(data)),
            Arc::clone(cache),
            column_idx,
            row_count,
            role,
            metrics.clone(),
        )
    }

    #[test]
    fn test_cached_reader_basic() {
        let metrics = ArrowReaderMetrics::disabled();
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        let mut cached_reader = new_cached_reader(
            vec![1, 2, 3, 4, 5],
            &cache,
            0,
            CacheRole::Producer,
            &metrics,
        );

        // Read 3 records
        let records_read = cached_reader.read_records(3).unwrap();
        assert_eq!(records_read, 3);

        let array = cached_reader.consume_batch().unwrap();
        assert_eq!(array.len(), 3);

        let int32_array = array.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(int32_array.values(), &[1, 2, 3]);

        // Read 3 more records
        let records_read = cached_reader.read_records(3).unwrap();
        assert_eq!(records_read, 2);
    }

    #[test]
    fn test_read_skip_pattern() {
        let metrics = ArrowReaderMetrics::disabled();
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        let mut cached_reader = new_cached_reader(
            vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
            &cache,
            0,
            CacheRole::Consumer,
            &metrics,
        );

        let read1 = cached_reader.read_records(2).unwrap();
        assert_eq!(read1, 2);

        let array1 = cached_reader.consume_batch().unwrap();
        assert_eq!(array1.len(), 2);
        let int32_array = array1.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(int32_array.values(), &[1, 2]);

        let skipped = cached_reader.skip_records(2).unwrap();
        assert_eq!(skipped, 2);

        let read2 = cached_reader.read_records(1).unwrap();
        assert_eq!(read2, 1);

        // Consume it (should be the 5th element after skipping 3,4)
        let array2 = cached_reader.consume_batch().unwrap();
        assert_eq!(array2.len(), 1);
        let int32_array = array2.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(int32_array.values(), &[5]);
    }

    #[test]
    fn test_multiple_reads_before_consume() {
        let metrics = ArrowReaderMetrics::disabled();
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        let mut cached_reader = new_cached_reader(
            vec![1, 2, 3, 4, 5, 6],
            &cache,
            0,
            CacheRole::Consumer,
            &metrics,
        );

        // Multiple reads should accumulate
        let read1 = cached_reader.read_records(2).unwrap();
        assert_eq!(read1, 2);

        let read2 = cached_reader.read_records(1).unwrap();
        assert_eq!(read2, 1);

        // Consume should return all accumulated records
        let array = cached_reader.consume_batch().unwrap();
        assert_eq!(array.len(), 3);
        let int32_array = array.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(int32_array.values(), &[1, 2, 3]);
    }

    #[test]
    fn test_eof_behavior() {
        let metrics = ArrowReaderMetrics::disabled();
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        let mut cached_reader =
            new_cached_reader(vec![1, 2, 3], &cache, 0, CacheRole::Consumer, &metrics);

        // Try to read more than available
        let read1 = cached_reader.read_records(5).unwrap();
        assert_eq!(read1, 3); // Should only get 3 records (all available)

        let array1 = cached_reader.consume_batch().unwrap();
        assert_eq!(array1.len(), 3);

        // Further reads should return 0
        let read2 = cached_reader.read_records(1).unwrap();
        assert_eq!(read2, 0);

        let array2 = cached_reader.consume_batch().unwrap();
        assert_eq!(array2.len(), 0);
    }

    #[test]
    fn test_cache_sharing() {
        let metrics = ArrowReaderMetrics::disabled();
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));

        // First reader - populate cache
        let mut cached_reader1 = new_cached_reader(
            vec![1, 2, 3, 4, 5],
            &cache,
            0,
            CacheRole::Producer,
            &metrics,
        );

        cached_reader1.read_records(3).unwrap();
        let array1 = cached_reader1.consume_batch().unwrap();
        assert_eq!(array1.len(), 3);

        // Second reader with different column index should not interfere
        let mut cached_reader2 = new_cached_reader(
            vec![10, 20, 30, 40, 50],
            &cache,
            1,
            CacheRole::Consumer,
            &metrics,
        );

        cached_reader2.read_records(2).unwrap();
        let array2 = cached_reader2.consume_batch().unwrap();
        assert_eq!(array2.len(), 2);

        // Verify the second reader got its own data, not from cache
        let int32_array = array2.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(int32_array.values(), &[10, 20]);
    }

    fn int_values(array: &ArrayRef) -> Vec<i32> {
        array
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    /// The cache entries of column 0, as `(runs, values)`
    fn entries(cache: &Arc<RwLock<RowGroupCache>>) -> Vec<(Vec<Range<usize>>, Vec<i32>)> {
        cache
            .read()
            .unwrap()
            .entries(0)
            .iter()
            .map(|entry| (entry.runs(), int_values(entry.array())))
            .collect()
    }

    fn insert(cache: &Arc<RwLock<RowGroupCache>>, first_row: usize, values: Vec<i32>) {
        let held = BooleanBuffer::new_set(values.len());
        let entry = CacheEntry::new(Arc::new(Int32Array::from(values)), first_row, held);
        assert!(cache.write().unwrap().insert(0, entry));
    }

    fn reader(
        data: Vec<i32>,
        cache: &Arc<RwLock<RowGroupCache>>,
        role: CacheRole,
        metrics: &ArrowReaderMetrics,
    ) -> CachedArrayReader {
        new_cached_reader(data, cache, 0, role, metrics)
    }

    /// The producer stores each read in the extent it decoded it.
    #[test]
    fn test_producer_stores_its_reads() {
        let metrics = ArrowReaderMetrics::disabled();
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        let mut producer = reader((1..=10).collect(), &cache, CacheRole::Producer, &metrics);

        assert_eq!(producer.read_records(2).unwrap(), 2);
        assert_eq!(producer.skip_records(3).unwrap(), 3);
        assert_eq!(producer.read_records(4).unwrap(), 4);
        assert_eq!(
            int_values(&producer.consume_batch().unwrap()),
            [1, 2, 6, 7, 8, 9]
        );

        // One entry per batch
        assert_eq!(
            entries(&cache),
            [(vec![0..2, 5..9], vec![1, 2, 6, 7, 8, 9])]
        );
    }

    /// A consumer reads cached rows from the cache and exactly the other
    /// selected rows from the inner reader.
    #[test]
    fn test_consumer_miss_reads_only_selected_rows() {
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        insert(&cache, 0, vec![10, 20, 30]);
        insert(&cache, 7, vec![80, 90, 100]);

        let metrics = ArrowReaderMetrics::enabled();
        let mut consumer = reader((1..=10).collect(), &cache, CacheRole::Consumer, &metrics);
        // Rows 0..3 hit, rows 3..5 miss
        assert_eq!(consumer.read_records(5).unwrap(), 5);
        assert_eq!(
            int_values(&consumer.consume_batch().unwrap()),
            [10, 20, 30, 4, 5]
        );
        assert_eq!(metrics.records_read_from_cache(), Some(3));
        assert_eq!(metrics.records_read_from_inner(), Some(2));

        // Rows 5..7 are skipped, rows 7..10 hit
        consumer.skip_records(2).unwrap();
        assert_eq!(consumer.read_records(3).unwrap(), 3);
        assert_eq!(
            int_values(&consumer.consume_batch().unwrap()),
            [80, 90, 100]
        );
        assert_eq!(metrics.records_read_from_cache(), Some(6));
        assert_eq!(metrics.records_read_from_inner(), Some(2));
    }

    /// An inner read on a miss stops where the next cache entry starts.
    #[test]
    fn test_consumer_miss_stops_at_next_entry() {
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        insert(&cache, 4, vec![50, 60]);
        let metrics = ArrowReaderMetrics::enabled();
        let mut consumer = reader((1..=8).collect(), &cache, CacheRole::Consumer, &metrics);
        consumer.skip_records(1).unwrap();
        assert_eq!(consumer.read_records(7).unwrap(), 7);
        assert_eq!(
            int_values(&consumer.consume_batch().unwrap()),
            [2, 3, 4, 50, 60, 7, 8]
        );
        assert_eq!(metrics.records_read_from_cache(), Some(2));
        assert_eq!(metrics.records_read_from_inner(), Some(5));
    }

    #[test]
    fn test_consumer_removes_entries_it_moved_past() {
        let metrics = ArrowReaderMetrics::disabled();
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        let mut producer = reader((1..=9).collect(), &cache, CacheRole::Producer, &metrics);
        for _ in 0..3 {
            producer.read_records(3).unwrap();
            producer.consume_batch().unwrap();
        }

        let mut consumer = reader((1..=9).collect(), &cache, CacheRole::Consumer, &metrics);
        consumer.read_records(2).unwrap();
        consumer.consume_batch().unwrap();
        assert_eq!(entries(&cache).len(), 3);

        // Skipped entries are removed too
        consumer.skip_records(5).unwrap();
        consumer.read_records(1).unwrap();
        consumer.consume_batch().unwrap();
        assert_eq!(entries(&cache), [(vec![6..9], vec![7, 8, 9])]);
    }

    /// A later producer of the same column only reads from the cache, and
    /// producers never remove entries.
    #[test]
    fn test_later_producer_does_not_insert() {
        let metrics = ArrowReaderMetrics::disabled();
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        let mut first = reader((1..=6).collect(), &cache, CacheRole::Producer, &metrics);
        let mut second = reader((1..=6).collect(), &cache, CacheRole::Producer, &metrics);

        first.read_records(2).unwrap();
        first.consume_batch().unwrap();

        assert_eq!(second.read_records(4).unwrap(), 4);
        assert_eq!(int_values(&second.consume_batch().unwrap()), [1, 2, 3, 4]);
        assert_eq!(entries(&cache), [(vec![0..2], vec![1, 2])]);
    }

    #[test]
    fn test_full_cache_still_reads() {
        let metrics = ArrowReaderMetrics::enabled();
        let cache = Arc::new(RwLock::new(RowGroupCache::new(0)));
        let mut producer = reader((1..=4).collect(), &cache, CacheRole::Producer, &metrics);
        assert_eq!(producer.read_records(3).unwrap(), 3);
        assert_eq!(int_values(&producer.consume_batch().unwrap()), [1, 2, 3]);
        assert!(entries(&cache).is_empty());
        assert_eq!(metrics.records_read_from_inner(), Some(3));
        assert_eq!(metrics.records_read_from_cache(), Some(0));
    }

    #[test]
    fn test_consumer_scattered_selection_in_one_entry() {
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        insert(&cache, 0, (0..10).collect());
        let metrics = ArrowReaderMetrics::enabled();
        let mut consumer = reader(vec![-1; 10], &cache, CacheRole::Consumer, &metrics);
        consumer.skip_records(1).unwrap();
        consumer.read_records(2).unwrap();
        consumer.skip_records(2).unwrap();
        consumer.read_records(1).unwrap();
        consumer.read_records(1).unwrap();
        consumer.skip_records(2).unwrap();
        consumer.read_records(1).unwrap();
        assert_eq!(
            int_values(&consumer.consume_batch().unwrap()),
            [1, 2, 5, 6, 9]
        );
        assert_eq!(metrics.records_read_from_cache(), Some(5));
        assert_eq!(metrics.records_read_from_inner(), Some(0));
        assert!(entries(&cache).is_empty());
    }

    #[test]
    fn test_consumer_scattered_selection_mixes_hits_and_inner_reads() {
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        insert(&cache, 2, vec![30, 40, 50, 60]);
        insert(&cache, 8, vec![90, 100]);
        let metrics = ArrowReaderMetrics::enabled();
        let mut consumer = reader((1..=12).collect(), &cache, CacheRole::Consumer, &metrics);
        consumer.read_records(1).unwrap();
        consumer.skip_records(2).unwrap();
        consumer.read_records(1).unwrap();
        consumer.skip_records(1).unwrap();
        consumer.read_records(3).unwrap();
        consumer.skip_records(1).unwrap();
        consumer.read_records(2).unwrap();
        assert_eq!(
            int_values(&consumer.consume_batch().unwrap()),
            [1, 40, 60, 7, 8, 100, 11]
        );
        assert_eq!(metrics.records_read_from_cache(), Some(3));
        assert_eq!(metrics.records_read_from_inner(), Some(4));
    }

    /// Counts inner `read_records` and `consume_batch` calls
    struct CountingReader {
        inner: MockArrayReader,
        reads: Arc<std::sync::atomic::AtomicUsize>,
        consumes: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl ArrayReader for CountingReader {
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn get_data_type(&self) -> &ArrowType {
            self.inner.get_data_type()
        }
        fn read_records(&mut self, n: usize) -> Result<usize> {
            self.reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.inner.read_records(n)
        }
        fn consume_batch(&mut self) -> Result<ArrayRef> {
            self.consumes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.inner.consume_batch()
        }
        fn skip_records(&mut self, n: usize) -> Result<usize> {
            self.inner.skip_records(n)
        }
        fn get_def_levels(&self) -> Option<&[i16]> {
            None
        }
        fn get_rep_levels(&self) -> Option<&[i16]> {
            None
        }
    }

    /// Reads every third row of `0..30` in two batches of 5 selected rows
    fn read_sparse(reader: &mut CachedArrayReader) -> Vec<Vec<i32>> {
        (0..2)
            .map(|_| {
                for _ in 0..5 {
                    assert_eq!(reader.read_records(1).unwrap(), 1);
                    reader.skip_records(2).unwrap();
                }
                int_values(&reader.consume_batch().unwrap())
            })
            .collect()
    }

    #[test]
    fn test_sparse_selection_one_entry_per_batch() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        let reads = Arc::new(AtomicUsize::new(0));
        let consumes = Arc::new(AtomicUsize::new(0));
        let counting = |data: Vec<i32>| CountingReader {
            inner: MockArrayReader::new(data),
            reads: Arc::clone(&reads),
            consumes: Arc::clone(&consumes),
        };
        let producer_metrics = ArrowReaderMetrics::enabled();
        let mut producer = CachedArrayReader::new(
            Box::new(counting((0..30).collect())),
            Arc::clone(&cache),
            0,
            30,
            CacheRole::Producer,
            producer_metrics.clone(),
        );
        let expected = vec![vec![0, 3, 6, 9, 12], vec![15, 18, 21, 24, 27]];
        assert_eq!(read_sparse(&mut producer), expected);
        assert_eq!(reads.load(Ordering::Relaxed), 10);
        assert_eq!(consumes.load(Ordering::Relaxed), 2);
        assert_eq!(producer_metrics.records_read_from_inner(), Some(10));
        let runs =
            |batch: usize| (0..5).map(move |i| (batch * 15 + 3 * i)..(batch * 15 + 3 * i + 1));
        assert_eq!(
            entries(&cache),
            [
                (runs(0).collect::<Vec<_>>(), expected[0].clone()),
                (runs(1).collect::<Vec<_>>(), expected[1].clone()),
            ]
        );

        reads.store(0, Ordering::Relaxed);
        consumes.store(0, Ordering::Relaxed);
        let metrics = ArrowReaderMetrics::enabled();
        let mut consumer = CachedArrayReader::new(
            Box::new(counting(vec![-1; 30])),
            Arc::clone(&cache),
            0,
            30,
            CacheRole::Consumer,
            metrics.clone(),
        );
        assert_eq!(read_sparse(&mut consumer), expected);
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        assert_eq!(consumes.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.records_read_from_cache(), Some(10));
        assert_eq!(metrics.records_read_from_inner(), Some(0));
        assert!(entries(&cache).is_empty());
    }

    /// A consumer that wants consecutive held rows of an entry gets a slice
    /// of the entry array, not a copy.
    #[test]
    fn test_consumer_slices_consecutive_held_rows() {
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        let metrics = ArrowReaderMetrics::enabled();
        let mut producer = reader((0..30).collect(), &cache, CacheRole::Producer, &metrics);
        read_sparse(&mut producer);
        let entry_values = cache.read().unwrap().entries(0)[0]
            .array()
            .to_data()
            .buffers()[0]
            .as_ptr();

        let mut consumer = reader(vec![-1; 30], &cache, CacheRole::Consumer, &metrics);
        // Rows 3, 6 and 9 are held rows 1..4 of the first entry
        consumer.skip_records(3).unwrap();
        for _ in 0..3 {
            consumer.read_records(1).unwrap();
            consumer.skip_records(2).unwrap();
        }
        let array = consumer.consume_batch().unwrap();
        assert_eq!(int_values(&array), [3, 6, 9]);
        let values = array.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(
            values.values().inner().as_ptr(),
            entry_values.wrapping_add(size_of::<i32>())
        );
    }

    /// A consumer selects a subset of the producer rows, plus rows inside an
    /// entry span that the entry does not hold. Only a masked read reaches
    /// such rows, so the consumer fills them instead of decoding them.
    #[test]
    fn test_sparse_consumer_subset_and_gaps() {
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        let metrics = ArrowReaderMetrics::enabled();
        let mut producer = reader((0..30).collect(), &cache, CacheRole::Producer, &metrics);
        read_sparse(&mut producer);

        let metrics = ArrowReaderMetrics::enabled();
        let mut consumer = reader((0..30).collect(), &cache, CacheRole::Consumer, &metrics);
        // Rows 0, 1, 2 (hit, fill, fill), 6 (hit), 7 (fill), 12..17 (hit,
        // fill, fill, hit, fill) and 29 (miss after the last entry)
        consumer.read_records(3).unwrap();
        consumer.skip_records(3).unwrap();
        consumer.read_records(2).unwrap();
        consumer.skip_records(4).unwrap();
        consumer.read_records(5).unwrap();
        consumer.skip_records(12).unwrap();
        consumer.read_records(1).unwrap();
        let values = int_values(&consumer.consume_batch().unwrap());
        assert_eq!(values.len(), 11);
        let held = [0, 3, 5, 8, 10];
        assert_eq!(held.map(|i| values[i]), [0, 6, 12, 15, 29]);
        // Rows 0, 6, 12 and 15. Filler rows do not count.
        assert_eq!(metrics.records_read_from_cache(), Some(4));
        assert_eq!(metrics.records_read_from_inner(), Some(1));
        assert!(entries(&cache).is_empty());
    }

    /// A producer reads a sparse selection, and a consumer reads the same
    /// rows with a mask over contiguous chunks. The consumer decodes nothing.
    #[test]
    fn test_masked_consumer_over_sparse_producer() {
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        let metrics = ArrowReaderMetrics::enabled();
        let mut producer = reader((0..30).collect(), &cache, CacheRole::Producer, &metrics);
        let expected = read_sparse(&mut producer);

        let metrics = ArrowReaderMetrics::enabled();
        let mut consumer = reader(vec![-1; 30], &cache, CacheRole::Consumer, &metrics);
        // Two chunks that end at the last selected row of each batch
        let mut batches = vec![];
        for chunk in [0..13, 13..28] {
            assert_eq!(consumer.read_records(chunk.len()).unwrap(), chunk.len());
            let array = consumer.consume_batch().unwrap();
            let mask = BooleanArray::from(chunk.map(|row| row % 3 == 0).collect::<Vec<_>>());
            batches.push(int_values(
                &arrow_select::filter::filter(&array, &mask).unwrap(),
            ));
        }
        assert_eq!(batches, expected);
        // Only the 10 held rows count. The 18 filler rows do not.
        assert_eq!(metrics.records_read_from_cache(), Some(10));
        assert_eq!(metrics.records_read_from_inner(), Some(0));
        assert!(entries(&cache).is_empty());
    }

    /// A consumer that the cache served does not advance its inner reader when
    /// it reads past the last row.
    #[test]
    fn test_consumer_does_not_fetch_past_the_last_row() {
        let metrics = ArrowReaderMetrics::disabled();
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));

        let mut producer = reader((1..=6).collect(), &cache, CacheRole::Producer, &metrics);
        assert_eq!(producer.read_records(6).unwrap(), 6);
        producer.consume_batch().unwrap();

        let mut consumer = reader((1..=6).collect(), &cache, CacheRole::Consumer, &metrics);
        assert_eq!(consumer.read_records(6).unwrap(), 6);
        assert_eq!(consumer.consume_batch().unwrap().len(), 6);

        assert_eq!(consumer.read_records(3).unwrap(), 0);
        assert_eq!(consumer.inner_position, 0);
    }

    /// Filler rows repeat the shortest value of the entry, not a large one.
    #[test]
    fn test_fill_uses_shortest_value() {
        use arrow_array::StringArray;
        let cache = Arc::new(RwLock::new(RowGroupCache::new(usize::MAX)));
        let big = "x".repeat(64 * 1024);
        let values: ArrayRef = Arc::new(StringArray::from(vec![big.as_str(), "a", "bc"]));
        assert_eq!(shortest_value_index(&values), 1);
        // The entry holds rows 0, 5000 and 9999 of the span 0..10000
        let held = BooleanBuffer::from_iter((0..10000).map(|row| matches!(row, 0 | 5000 | 9999)));
        assert!(
            cache
                .write()
                .unwrap()
                .insert(0, CacheEntry::new(values, 0, held))
        );

        let metrics = ArrowReaderMetrics::enabled();
        let mut consumer = CachedArrayReader::new(
            Box::new(MockArrayReader::new(vec![])),
            Arc::clone(&cache),
            0,
            10000,
            CacheRole::Consumer,
            metrics.clone(),
        );
        assert_eq!(consumer.read_records(10000).unwrap(), 10000);
        let array = consumer.consume_batch().unwrap();
        assert_eq!(array.len(), 10000);
        // 9997 filler rows of "a" and the 3 held values
        let held_bytes = big.len() + 3;
        assert_eq!(array.as_string::<i32>().values().len(), held_bytes + 9997);

        let mask = BooleanArray::from(
            (0..10000)
                .map(|row| matches!(row, 0 | 5000 | 9999))
                .collect::<Vec<_>>(),
        );
        let filtered = arrow_select::filter::filter(&array, &mask).unwrap();
        let filtered: Vec<_> = filtered.as_string::<i32>().iter().flatten().collect();
        assert_eq!(filtered, vec![big.as_str(), "a", "bc"]);
        assert_eq!(metrics.records_read_from_cache(), Some(3));
        assert_eq!(metrics.records_read_from_inner(), Some(0));
    }
}
