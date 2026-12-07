// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use std::collections::{BTreeMap, HashMap, HashSet};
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

/// Index of the shortest value of `array`, if its values are offset-based
///
/// A `take` copies an offset-based value once per index, so filler rows that
/// repeat a large value can use a lot of memory or overflow the offsets.
/// Other types copy a fixed number of bytes per index, so index 0 is fine.
fn shortest_value_index(array: &ArrayRef) -> usize {
    use arrow_array::cast::AsArray;
    fn shortest<O: arrow_array::OffsetSizeTrait>(offsets: &[O]) -> usize {
        (0..offsets.len() - 1)
            .min_by_key(|&i| offsets[i + 1] - offsets[i])
            .unwrap_or(0)
    }
    match array.data_type() {
        DataType::Utf8 => shortest(array.as_string::<i32>().value_offsets()),
        DataType::LargeUtf8 => shortest(array.as_string::<i64>().value_offsets()),
        DataType::Binary => shortest(array.as_binary::<i32>().value_offsets()),
        DataType::LargeBinary => shortest(array.as_binary::<i64>().value_offsets()),
        _ => 0,
    }
}

/// Rows that one producer batch decoded, as one array
///
/// `runs` are the sorted, disjoint row ranges that the array holds, in row
/// order. The array holds `offsets[i]..offsets[i + 1]` for `runs[i]`.
///
/// The span of the entry is `span_start..end`. It starts where the previous
/// batch of the producer ended, so the spans of one column tile the rows that
/// the producer moved past. The producer skipped every row in the span that
/// the runs do not hold.
///
/// A later reader relies on its selection being a subset of the selection of
/// the producer. Then it reaches a row outside the runs only in a mask chunk,
/// and the mask drops that row, so the fill value never reaches the output.
#[derive(Debug)]
pub(crate) struct CacheEntry {
    array: ArrayRef,
    span_start: usize,
    runs: Vec<Range<usize>>,
    offsets: Vec<usize>,
    fill_index: usize,
    size: usize,
}

impl CacheEntry {
    /// Creates an entry for `array`, which holds the rows of `runs`, with a
    /// span that starts at `span_start`
    pub(crate) fn new(array: ArrayRef, span_start: usize, runs: Vec<Range<usize>>) -> Self {
        let mut offsets = Vec::with_capacity(runs.len() + 1);
        offsets.push(0);
        for run in &runs {
            offsets.push(offsets[offsets.len() - 1] + run.len());
        }
        assert_eq!(offsets[runs.len()], array.len());
        assert!(span_start <= runs[0].start);
        let size = get_array_memory_size_for_cache(&array)
            + runs.capacity() * size_of::<Range<usize>>()
            + offsets.capacity() * size_of::<usize>();
        let fill_index = shortest_value_index(&array);
        Self {
            array,
            span_start,
            runs,
            offsets,
            fill_index,
            size,
        }
    }

    pub(crate) fn array(&self) -> &ArrayRef {
        &self.array
    }

    pub(crate) fn runs(&self) -> &[Range<usize>] {
        &self.runs
    }

    /// Index in [`Self::array`] of the first row of `runs[run]`
    pub(crate) fn offset(&self, run: usize) -> usize {
        self.offsets[run]
    }

    /// Index in [`Self::array`] of the value that fills rows the span does
    /// not hold
    pub(crate) fn fill_index(&self) -> usize {
        self.fill_index
    }

    /// The row after the last row of the entry
    pub(crate) fn end(&self) -> usize {
        self.runs[self.runs.len() - 1].end
    }
}

/// Position of a row relative to the cache entries of a column
#[derive(Debug, Clone)]
pub(crate) enum Lookup {
    /// The span of `entry` contains the row. `run` is the index of the first
    /// run of the entry that ends after the row.
    Entry { entry: Arc<CacheEntry>, run: usize },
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
    /// Columns that already have a producer
    producers: HashSet<usize>,
    /// Maximum cache size in bytes
    max_cache_bytes: usize,
    /// Current cache size in bytes
    current_cache_size: usize,
}

impl RowGroupCache {
    /// Creates a new empty row group cache
    pub fn new(max_cache_bytes: usize) -> Self {
        Self {
            cache: HashMap::new(),
            producers: HashSet::new(),
            max_cache_bytes,
            current_cache_size: 0,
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
    /// Returns true if the entry was inserted, false if it would exceed the
    /// cache size limit.
    pub(crate) fn insert(&mut self, column_idx: usize, entry: CacheEntry) -> bool {
        if self.current_cache_size + entry.size > self.max_cache_bytes {
            return false;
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
            let run = entry.runs.partition_point(|run| run.end <= row);
            return Lookup::Entry {
                entry: Arc::clone(entry),
                run,
            };
        }
        let end = entries
            .range(row + 1..)
            .next()
            .map_or(usize::MAX, |(&start, _)| start);
        Lookup::Gap { end }
    }

    /// Removes the entries of `column_idx` that end at or before `row`
    pub(crate) fn remove_before(&mut self, column_idx: usize, row: usize) {
        let Some(entries) = self.cache.get_mut(&column_idx) else {
            return;
        };
        while let Some(entry) = entries.first_entry() {
            if entry.get().end() > row {
                break;
            }
            self.current_cache_size -= entry.remove().size;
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

    fn entry(span_start: usize, runs: Vec<Range<usize>>) -> CacheEntry {
        let len = runs.iter().map(|r| r.len()).sum::<usize>();
        CacheEntry::new(Arc::new(Int32Array::from(vec![0; len])), span_start, runs)
    }

    /// `Some((span_start, run))` if an entry spans `row`, else `None`
    fn lookup(cache: &RowGroupCache, column_idx: usize, row: usize) -> Option<(usize, usize)> {
        match cache.lookup(column_idx, row) {
            Lookup::Entry { entry, run } => Some((entry.span_start, run)),
            Lookup::Gap { .. } => None,
        }
    }

    fn gap_end(cache: &RowGroupCache, row: usize) -> usize {
        match cache.lookup(0, row) {
            Lookup::Entry { .. } => panic!("row {row} is in an entry"),
            Lookup::Gap { end } => end,
        }
    }

    #[test]
    fn test_cache_lookup_by_span() {
        let mut cache = RowGroupCache::new(usize::MAX);
        assert!(cache.insert(0, entry(1, vec![2..3, 5..7])));
        assert!(cache.insert(0, entry(10, vec![10..11])));

        assert_eq!(lookup(&cache, 0, 0), None);
        assert_eq!(lookup(&cache, 0, 1), Some((1, 0)));
        assert_eq!(lookup(&cache, 0, 2), Some((1, 0)));
        for row in 3..7 {
            assert_eq!(lookup(&cache, 0, row), Some((1, 1)));
        }
        assert_eq!(lookup(&cache, 0, 7), None);
        assert_eq!(lookup(&cache, 0, 10), Some((10, 0)));
        assert_eq!(lookup(&cache, 1, 2), None);

        assert_eq!(gap_end(&cache, 0), 1);
        assert_eq!(gap_end(&cache, 7), 10);
        assert_eq!(gap_end(&cache, 11), usize::MAX);
    }

    #[test]
    fn test_entry_offsets() {
        let entry = entry(0, vec![2..3, 5..7, 9..10]);
        assert_eq!(
            (0..4).map(|run| entry.offset(run)).collect::<Vec<_>>(),
            [0, 1, 3, 4]
        );
        assert_eq!(entry.end(), 10);
    }

    #[test]
    fn test_cache_remove_before() {
        let mut cache = RowGroupCache::new(usize::MAX);
        assert!(cache.insert(0, entry(0, vec![0..3])));
        assert!(cache.insert(0, entry(3, vec![3..4, 5..6])));
        assert!(cache.insert(1, entry(0, vec![0..3])));

        cache.remove_before(0, 5);
        assert_eq!(lookup(&cache, 0, 0), None);
        assert_eq!(lookup(&cache, 0, 3), Some((3, 0)));
        assert_eq!(lookup(&cache, 1, 0), Some((0, 0)));

        cache.remove_before(0, 6);
        cache.remove_before(1, 3);
        assert_eq!(cache.current_cache_size, 0);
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
