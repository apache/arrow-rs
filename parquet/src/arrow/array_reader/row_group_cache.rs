// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow_array::{Array, ArrayRef};
use arrow_buffer::BooleanBuffer;
use arrow_schema::DataType;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
#[cfg(test)]
use std::ops::Range;
use std::sync::Arc;

fn get_array_memory_size_for_cache(array: &ArrayRef) -> usize {
    match array.data_type() {
        // TODO: this is temporary workaround. It's very difficult to measure the actual memory usage of one StringViewArray,
        // because the underlying buffer is shared with multiple StringViewArrays.
        DataType::Utf8View => {
            use arrow_array::cast::AsArray;
            let array = array.as_string_view();
            array.len() * 16 + array.total_buffer_bytes_used() + std::mem::size_of_val(array)
        }
        _ => array.get_array_memory_size(),
    }
}

/// Rows that one producer batch decoded, as one array
///
/// The span of the entry is `span_start..end`. It starts where the previous
/// batch of the producer ended, so the spans of one column tile the rows that
/// the producer moved past. Bit `i` of `held` is set if the producer decoded
/// row `span_start + i`. The array holds the values of these rows in row
/// order.
///
/// The producers of all columns of one predicate decode the same rows, so
/// their entries share one `held` bitmap (see [`RowGroupCache::insert`]).
///
/// A later reader relies on its selection being a subset of the selection of
/// the producer. Then it reaches a row that the entry does not hold only in a
/// mask chunk, and the mask drops that row.
#[derive(Debug)]
pub(crate) struct CacheEntry {
    array: ArrayRef,
    span_start: usize,
    held: Arc<BooleanBuffer>,
    /// Memory of `array`, plus `held` if the cache does not share it
    size: usize,
}

impl CacheEntry {
    /// Creates an entry for `array`, which holds the set rows of `held`, a
    /// bitmap over the span that starts at `span_start`
    pub(crate) fn new(array: ArrayRef, span_start: usize, held: BooleanBuffer) -> Self {
        debug_assert_eq!(held.count_set_bits(), array.len());
        let size = get_array_memory_size_for_cache(&array) + held_size(&held);
        Self {
            array,
            span_start,
            held: Arc::new(held),
            size,
        }
    }

    pub(crate) fn array(&self) -> &ArrayRef {
        &self.array
    }

    /// The first row of the span
    pub(crate) fn span_start(&self) -> usize {
        self.span_start
    }

    /// Bit `i` is set if the entry holds row `span_start + i`
    pub(crate) fn held(&self) -> &BooleanBuffer {
        &self.held
    }

    /// The row after the last row of the span
    pub(crate) fn end(&self) -> usize {
        self.span_start + self.held.len()
    }

    /// The runs of rows that the entry holds
    #[cfg(test)]
    pub(crate) fn runs(&self) -> Vec<Range<usize>> {
        self.held
            .set_slices()
            .map(|(start, end)| self.span_start + start..self.span_start + end)
            .collect()
    }
}

fn held_size(held: &BooleanBuffer) -> usize {
    held.inner().capacity() + size_of::<BooleanBuffer>()
}

/// A `held` bitmap that the entries of several columns can share
#[derive(Debug)]
struct SharedHeld {
    held: Arc<BooleanBuffer>,
    /// Number of entries in the cache that use `held`
    ///
    /// The strong count of `held` is not this number, because a reader can
    /// still use an entry that the cache removed.
    entries: usize,
}

/// Position of a row relative to the cache entries of a column
#[derive(Debug, Clone)]
pub(crate) enum Lookup {
    /// The span of the entry contains the row
    Entry(Arc<CacheEntry>),
    /// No entry spans the rows from the row up to `end`
    Gap { end: usize },
}

/// Row group cache that stores decoded arrow arrays in the extents their
/// producer decoded them
///
/// This cache is designed to avoid duplicate decoding when the same column
/// appears in both filter predicates and output projection.
///
/// A `CacheEntry` holds the rows that one producer batch read from its
/// inner reader. Row indexes are relative to the rows that the underlying
/// column reader produces (which might already have a `RowSelection`
/// applied). The spans of the entries of one column do not overlap, because
/// only the first producer of a column inserts entries and it reads each row
/// at most once, in row order.
#[derive(Debug)]
pub struct RowGroupCache {
    /// Cached entries per column, keyed by the start of their span
    cache: HashMap<usize, BTreeMap<usize, Arc<CacheEntry>>>,
    /// The `held` bitmap that entries of different columns share, keyed by
    /// span start. The cache counts the size of each one once.
    shared_held: HashMap<usize, SharedHeld>,
    /// Columns that already have a producer
    producers: HashSet<usize>,
    /// Maximum cache size in bytes
    max_cache_bytes: usize,
    /// Current cache size in bytes
    current_cache_size: usize,
    /// Number of `shared_held` lookups by [`Self::remove_before`]
    #[cfg(test)]
    held_visits: usize,
}

impl RowGroupCache {
    /// Creates a new empty row group cache
    pub fn new(max_cache_bytes: usize) -> Self {
        Self {
            cache: HashMap::new(),
            shared_held: HashMap::new(),
            producers: HashSet::new(),
            max_cache_bytes,
            current_cache_size: 0,
            #[cfg(test)]
            held_visits: 0,
        }
    }

    /// Registers a producer for `column_idx`
    ///
    /// Returns true for the first producer of the column. Only that producer
    /// inserts entries.
    pub(crate) fn register_producer(&mut self, column_idx: usize) -> bool {
        self.producers.insert(column_idx)
    }

    /// Inserts `entry`
    ///
    /// If an entry of another column has the same span and the same `held`
    /// bitmap, `entry` shares that bitmap.
    ///
    /// Returns true if the entry was inserted, false if it would exceed the
    /// cache size limit.
    pub(crate) fn insert(&mut self, column_idx: usize, mut entry: CacheEntry) -> bool {
        let shared = self.shared_held.get_mut(&entry.span_start);
        let has_shared = shared.is_some();
        let share = shared.filter(|shared| shared.held == entry.held);
        if share.is_some() {
            entry.size -= held_size(&entry.held);
        }
        if self.current_cache_size + entry.size > self.max_cache_bytes {
            return false;
        }
        match share {
            Some(shared) => {
                entry.held = Arc::clone(&shared.held);
                shared.entries += 1;
            }
            None if !has_shared => {
                // The shared map owns the bitmap and its size from now on
                let size = held_size(&entry.held);
                entry.size -= size;
                self.current_cache_size += size;
                self.shared_held.insert(
                    entry.span_start,
                    SharedHeld {
                        held: Arc::clone(&entry.held),
                        entries: 1,
                    },
                );
            }
            // Another column decoded other rows of the same span
            None => {}
        }
        let size = entry.size;
        let existing = self
            .cache
            .entry(column_idx)
            .or_default()
            .insert(entry.span_start, Arc::new(entry));
        assert!(existing.is_none());
        self.current_cache_size += size;
        true
    }

    /// Returns the entry whose span contains `row`, or the gap that contains it
    pub(crate) fn lookup(&self, column_idx: usize, row: usize) -> Lookup {
        let Some(entries) = self.cache.get(&column_idx) else {
            return Lookup::Gap { end: usize::MAX };
        };
        if let Some((_, entry)) = entries.range(..=row).next_back()
            && entry.end() > row
        {
            return Lookup::Entry(Arc::clone(entry));
        }
        let end = entries
            .range(row + 1..)
            .next()
            .map_or(usize::MAX, |(&start, _)| start);
        Lookup::Gap { end }
    }

    /// Removes the entries of `column_idx` that end at or before `row`, and
    /// the shared bitmaps that no other entry uses
    ///
    /// The cost depends only on the number of entries that this call removes.
    pub(crate) fn remove_before(&mut self, column_idx: usize, row: usize) {
        let Some(entries) = self.cache.get_mut(&column_idx) else {
            return;
        };
        while let Some(entry) = entries.first_entry() {
            if entry.get().end() > row {
                break;
            }
            let entry = entry.remove();
            self.current_cache_size -= entry.size;

            #[cfg(test)]
            {
                self.held_visits += 1;
            }
            if let Entry::Occupied(mut shared) = self.shared_held.entry(entry.span_start)
                && Arc::ptr_eq(&shared.get().held, &entry.held)
            {
                shared.get_mut().entries -= 1;
                if shared.get().entries == 0 {
                    self.current_cache_size -= held_size(&shared.remove().held);
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn entries(&self, column_idx: usize) -> Vec<Arc<CacheEntry>> {
        self.cache
            .get(&column_idx)
            .map(|entries| entries.values().cloned().collect())
            .unwrap_or_default()
    }
}

#[cfg(test)]
#[expect(clippy::single_range_in_vec_init)]
mod tests {
    use super::*;
    use arrow_array::Int32Array;
    use arrow_buffer::BooleanBufferBuilder;

    /// A bitmap of the span `span_start..` that holds the rows of `runs`
    fn held(span_start: usize, runs: &[Range<usize>]) -> BooleanBuffer {
        let mut held = BooleanBufferBuilder::new(0);
        for run in runs {
            held.append_n(run.start - span_start - held.len(), false);
            held.append_n(run.len(), true);
        }
        held.finish()
    }

    fn entry(span_start: usize, runs: Vec<Range<usize>>) -> CacheEntry {
        let len = runs.iter().map(|r| r.len()).sum::<usize>();
        let array = Arc::new(Int32Array::from(vec![0; len]));
        CacheEntry::new(array, span_start, held(span_start, &runs))
    }

    /// `Some(span_start)` if an entry spans `row`, else `None`
    fn lookup(cache: &RowGroupCache, column_idx: usize, row: usize) -> Option<usize> {
        match cache.lookup(column_idx, row) {
            Lookup::Entry(entry) => Some(entry.span_start),
            Lookup::Gap { .. } => None,
        }
    }

    fn gap_end(cache: &RowGroupCache, row: usize) -> usize {
        match cache.lookup(0, row) {
            Lookup::Entry(_) => panic!("row {row} is in an entry"),
            Lookup::Gap { end } => end,
        }
    }

    #[test]
    fn test_cache_lookup_by_span() {
        let mut cache = RowGroupCache::new(usize::MAX);
        assert!(cache.insert(0, entry(1, vec![2..3, 5..7])));
        assert!(cache.insert(0, entry(10, vec![10..11])));

        assert_eq!(lookup(&cache, 0, 0), None);
        for row in 1..7 {
            assert_eq!(lookup(&cache, 0, row), Some(1));
        }
        assert_eq!(lookup(&cache, 0, 7), None);
        assert_eq!(lookup(&cache, 0, 10), Some(10));
        assert_eq!(lookup(&cache, 1, 2), None);

        assert_eq!(gap_end(&cache, 0), 1);
        assert_eq!(gap_end(&cache, 7), 10);
        assert_eq!(gap_end(&cache, 11), usize::MAX);
    }

    #[test]
    fn test_entry_span_and_runs() {
        let runs = vec![2..3, 5..7, 2000..2002];
        let entry = entry(1, runs.clone());
        assert_eq!(entry.span_start(), 1);
        assert_eq!(entry.end(), 2002);
        assert_eq!(entry.held().len(), 2001);
        assert_eq!(entry.held().count_set_bits(), 5);
        assert_eq!(entry.runs(), runs);
    }

    /// Columns with the same span and rows share one bitmap, and the cache
    /// counts its size once
    #[test]
    fn test_columns_share_held_bitmap() {
        let mut cache = RowGroupCache::new(usize::MAX);
        let runs = vec![0..1, 2..3, 4..5];
        let array_size = entry(0, runs.clone()).size - held_size(&held(0, &runs));
        let bitmap_size = held_size(&held(0, &runs));

        assert!(cache.insert(0, entry(0, runs.clone())));
        assert!(cache.insert(1, entry(0, runs.clone())));
        // Other rows of the same span keep their own bitmap
        assert!(cache.insert(2, entry(0, vec![1..4])));
        let held = |column_idx| Arc::clone(&cache.entries(column_idx)[0].held);
        assert!(Arc::ptr_eq(&held(0), &held(1)));
        assert!(!Arc::ptr_eq(&held(0), &held(2)));
        let three_rows = entry(0, vec![1..4]).size;
        assert_eq!(
            cache.current_cache_size,
            2 * array_size + bitmap_size + three_rows
        );

        // The bitmap stays until the last entry that uses it is removed
        cache.remove_before(0, 5);
        assert_eq!(
            cache.current_cache_size,
            array_size + bitmap_size + three_rows
        );
        cache.remove_before(1, 5);
        cache.remove_before(2, 5);
        assert_eq!(cache.current_cache_size, 0);
        assert!(cache.shared_held.is_empty());
    }

    #[test]
    fn test_cache_remove_before() {
        let mut cache = RowGroupCache::new(usize::MAX);
        assert!(cache.insert(0, entry(0, vec![0..3])));
        assert!(cache.insert(0, entry(3, vec![3..4, 5..6])));
        assert!(cache.insert(1, entry(0, vec![0..3])));

        cache.remove_before(0, 5);
        assert_eq!(lookup(&cache, 0, 0), None);
        assert_eq!(lookup(&cache, 0, 3), Some(3));
        assert_eq!(lookup(&cache, 1, 0), Some(0));

        cache.remove_before(0, 6);
        cache.remove_before(1, 3);
        assert_eq!(cache.current_cache_size, 0);
    }

    /// Span starts of the shared bitmaps, in order
    fn shared_spans(cache: &RowGroupCache) -> Vec<usize> {
        let mut spans = cache.shared_held.keys().copied().collect::<Vec<_>>();
        spans.sort_unstable();
        spans
    }

    /// Each removed entry costs one bitmap lookup, however many bitmaps the
    /// cache still holds
    #[test]
    fn test_remove_before_does_not_scan_shared_bitmaps() {
        const SPANS: usize = 1000;
        let mut cache = RowGroupCache::new(usize::MAX);
        for span in 0..SPANS {
            let start = span * 3;
            assert!(cache.insert(0, entry(start, vec![start..start + 3])));
        }
        for span in 0..SPANS {
            let end = (span + 1) * 3;
            // No entry ends in the middle of a span
            cache.remove_before(0, end - 1);
            assert_eq!(cache.held_visits, span);
            cache.remove_before(0, end);
            assert_eq!(cache.held_visits, span + 1);
            assert_eq!(cache.shared_held.len(), SPANS - span - 1);
        }
        assert_eq!(cache.current_cache_size, 0);
    }

    /// Readers of different columns remove a shared bitmap when the slowest
    /// one passes it. A slow reader does not keep the bitmaps that it does not
    /// use.
    #[test]
    fn test_remove_before_with_readers_at_different_positions() {
        let mut cache = RowGroupCache::new(usize::MAX);
        for start in [0, 3, 6, 9] {
            assert!(cache.insert(0, entry(start, vec![start..start + 3])));
        }
        // Column 1 has no entry at 6, as after an insert over the size limit
        for start in [0, 3, 9] {
            assert!(cache.insert(1, entry(start, vec![start..start + 3])));
        }
        let bitmap_size = held_size(&held(0, &[0..3]));
        let array_size = entry(0, vec![0..3]).size - bitmap_size;
        assert_eq!(cache.current_cache_size, 7 * array_size + 4 * bitmap_size);

        // Column 0 is ahead. Only column 1 still uses the bitmaps at 0 and 3.
        cache.remove_before(0, 9);
        assert_eq!(shared_spans(&cache), [0, 3, 9]);
        assert_eq!(cache.current_cache_size, 4 * array_size + 3 * bitmap_size);

        cache.remove_before(1, 3);
        assert_eq!(shared_spans(&cache), [3, 9]);

        // Column 1 overtakes column 0
        cache.remove_before(1, 12);
        assert_eq!(shared_spans(&cache), [9]);
        assert_eq!(cache.current_cache_size, array_size + bitmap_size);

        cache.remove_before(0, 12);
        assert_eq!(shared_spans(&cache), [0usize; 0]);
        assert_eq!(cache.current_cache_size, 0);
    }

    /// A reader that still uses a removed entry does not delay the removal of
    /// the bitmap from the cache
    #[test]
    fn test_remove_before_while_reader_uses_entry() {
        let mut cache = RowGroupCache::new(usize::MAX);
        assert!(cache.insert(0, entry(0, vec![0..3])));
        let in_use = cache.entries(0).pop().unwrap();

        cache.remove_before(0, 3);
        assert_eq!(cache.current_cache_size, 0);
        assert!(cache.shared_held.is_empty());
        assert_eq!(in_use.runs(), vec![0..3]);
    }

    #[test]
    fn test_cache_size_limit_skips_insert() {
        let size = entry(0, vec![0..3]).size;
        let mut cache = RowGroupCache::new(size);
        assert!(cache.insert(0, entry(0, vec![0..3])));
        assert!(!cache.insert(0, entry(3, vec![3..6])));
        assert_eq!(lookup(&cache, 0, 3), None);
        assert_eq!(cache.current_cache_size, size);
    }

    #[test]
    fn test_only_first_producer_registers() {
        let mut cache = RowGroupCache::new(usize::MAX);
        assert!(cache.register_producer(0));
        assert!(!cache.register_producer(0));
        assert!(cache.register_producer(1));
    }
}
