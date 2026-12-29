// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Mapping row selections onto ranges: the byte ranges
//! of the data pages that must be fetched ([`RowSelection::scan_ranges`]) and
//! the expansion of a selection to batch boundaries.
//!
//! Page selection checks bitmap-backed selections directly, while batch
//! expansion streams their runs using [`MaskRunIter`].
//!
//! [`MaskRunIter`]: crate::arrow::arrow_reader::MaskRunIter

use super::{RowSelection, RowSelector};
use crate::arrow::in_memory_row_group::page_range;
use crate::file::page_index::offset_index::PageLocation;
use arrow_buffer::BooleanBuffer;
use arrow_buffer::bit_chunk_iterator::BitChunks;
use std::ops::Range;

/// Checks each page for a selected bit without expanding the mask into runs.
pub(super) fn scan_ranges_from_mask(
    mask: &BooleanBuffer,
    page_locations: &[PageLocation],
) -> Vec<Range<u64>> {
    let mut ranges = Vec::new();
    let mut row_start = 0;
    for (idx, page) in page_locations.iter().enumerate() {
        if row_start >= mask.len() {
            break;
        }
        let row_end = page_locations
            .get(idx + 1)
            .map_or(mask.len(), |next| next.first_row_index as usize)
            .min(mask.len());

        let chunks = BitChunks::new(
            mask.values(),
            mask.offset() + row_start,
            row_end - row_start,
        );
        if chunks.iter_padded().any(|word| word != 0) {
            let start = page.offset as u64;
            ranges.push(start..start + page.compressed_page_size as u64);
        }
        row_start = row_end;
    }
    ranges
}

/// Byte ranges of the data pages containing at least one selected row.
#[inline]
pub(super) fn scan_ranges_from_selectors<I>(
    selectors: I,
    page_locations: &[PageLocation],
) -> Vec<Range<u64>>
where
    I: IntoIterator<Item = RowSelector>,
{
    let mut ranges: Vec<Range<u64>> = vec![];
    let mut row_offset = 0;

    let mut pages = page_locations.iter().peekable();
    let mut selectors = selectors.into_iter();
    let mut current_selector = selectors.next();
    let mut current_page = pages.next();

    let mut current_page_included = false;

    while let Some((selector, page)) = current_selector.as_mut().zip(current_page) {
        if !(selector.skip || current_page_included) {
            let start = page.offset as u64;
            let end = start + page.compressed_page_size as u64;
            ranges.push(start..end);
            current_page_included = true;
        }

        if let Some(next_page) = pages.peek() {
            if row_offset + selector.row_count > next_page.first_row_index as usize {
                let remaining_in_page = next_page.first_row_index as usize - row_offset;
                selector.row_count -= remaining_in_page;
                row_offset += remaining_in_page;
                current_page = pages.next();
                current_page_included = false;
            } else {
                if row_offset + selector.row_count == next_page.first_row_index as usize {
                    current_page = pages.next();
                    current_page_included = false;
                }
                row_offset += selector.row_count;
                current_selector = selectors.next();
            }
        } else {
            current_selector = selectors.next()
        }
    }

    ranges
}

/// Adds the pages without rows directly before each page in `ranges`, and removes the others.
///
/// A page has no rows if the next page starts at the same row.
#[inline]
pub(super) fn include_pages_without_rows(
    ranges: Vec<Range<u64>>,
    page_locations: &[PageLocation],
) -> Vec<Range<u64>> {
    let same_row = |a: &PageLocation, b: &PageLocation| a.first_row_index == b.first_row_index;
    if !page_locations.windows(2).any(|w| same_row(&w[0], &w[1])) {
        return ranges;
    }

    let mut selected = ranges.iter().map(|range| range.start).peekable();
    let mut result = Vec::with_capacity(ranges.len());
    // Only the last page of a group can have rows
    for group in page_locations.chunk_by(same_row) {
        let mut last_selected = false;
        for page in group {
            last_selected = selected.next_if_eq(&(page.offset as u64)).is_some();
        }
        if last_selected {
            result.extend(group.iter().map(page_range));
        }
    }
    result
}

/// Grows each selected run to the batch boundaries containing it, merging
/// overlapping or adjacent ranges.
#[inline]
pub(super) fn expand_to_batch_boundaries_from_selectors<I>(
    selectors: I,
    batch_size: usize,
    total_rows: usize,
) -> RowSelection
where
    I: IntoIterator<Item = RowSelector>,
{
    let mut ranges: Vec<Range<usize>> = Vec::new();
    let mut row_offset = 0;

    // Selectors advance in row order, so expanded ranges can be merged as we go.
    for selector in selectors {
        let row_start = row_offset;
        row_offset += selector.row_count;
        if selector.skip {
            continue;
        }

        // Round the start down and the end up to cover complete batches.
        let batch_start = (row_start / batch_size) * batch_size;
        let batch_end = row_offset.next_multiple_of(batch_size).min(total_rows);

        // Ends are non-decreasing because selectors advance in row order.
        match ranges.last_mut() {
            // The ranges overlap or touch, so extend the last range.
            Some(last) if batch_start <= last.end => last.end = batch_end,
            // There is a gap, or this is the first selected range.
            _ => ranges.push(batch_start..batch_end),
        }
    }

    RowSelection::from_consecutive_ranges(ranges.into_iter(), total_rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use rstest::rstest;

    fn page_locations(starts: impl IntoIterator<Item = usize>) -> Vec<PageLocation> {
        starts
            .into_iter()
            .enumerate()
            .map(|(idx, row)| PageLocation {
                offset: (idx * 23 + 5) as i64,
                compressed_page_size: (idx % 13 + 1) as i32,
                first_row_index: row as i64,
            })
            .collect()
    }

    #[test]
    fn test_scan_ranges_pages_without_rows() {
        // Pages 0, 2, 3 and 6 have no rows, page 6 because the row group has 8 rows
        let pages = page_locations([0, 0, 3, 3, 3, 6, 8]);
        for (rows, expected) in [
            (0..8, vec![0, 1, 2, 3, 4, 5]),
            (0..1, vec![0, 1]),
            (2..4, vec![0, 1, 2, 3, 4]),
            (5..6, vec![2, 3, 4]),
            (6..8, vec![5]),
            (0..0, vec![]),
        ] {
            let selectors = RowSelection::from_consecutive_ranges(std::iter::once(rows.clone()), 8);
            let mask = BooleanBuffer::from_iter((0..8).map(|row| rows.contains(&row)));
            let expected: Vec<_> = expected
                .into_iter()
                .map(|i| page_range(&pages[i]))
                .collect();
            assert_eq!(selectors.scan_ranges(&pages), expected, "{rows:?}");
            let mask = RowSelection::from_boolean_buffer(mask);
            assert_eq!(mask.scan_ranges(&pages), expected, "{rows:?}");
        }
    }

    fn assert_mask_scan_ranges(
        mask: &BooleanBuffer,
        offset: usize,
        pages: &[PageLocation],
        total_rows: usize,
    ) {
        // Build the reference from individual bits, independent of word iterators.
        let selectors = RowSelection::from_consecutive_ranges(
            mask.iter()
                .enumerate()
                .filter_map(|(row, selected)| selected.then_some(row..row + 1)),
            mask.len(),
        );
        // Set padding bits to ensure they cannot cause extra pages to load.
        let padded = BooleanBuffer::from_iter(
            std::iter::repeat_n(true, offset)
                .chain(mask.iter())
                .chain(std::iter::repeat_n(true, 64)),
        );
        let selection = RowSelection::from_boolean_buffer(padded.slice(offset, mask.len()));
        assert_eq!(
            selection.scan_ranges(pages),
            selectors.scan_ranges(pages),
            "mask={mask:?}, offset={offset}, pages={pages:?}"
        );
        assert_eq!(
            selection.row_ranges_for_selected_pages(pages, total_rows),
            selectors.row_ranges_for_selected_pages(pages, total_rows)
        );
        assert!(selection.scan_ranges(&[]).is_empty());
    }

    #[rstest]
    #[case::all_unset(|_, _, _: &mut StdRng| false)]
    #[case::all_set(|_, _, _: &mut StdRng| true)]
    #[case::alternating(|row, _, _: &mut StdRng| row % 2 == 0)]
    #[case::page_ends(|row, page_rows, _: &mut StdRng| row % page_rows == page_rows - 1)]
    #[case::random_1_percent(|_, _, rng: &mut StdRng| rng.random_bool(0.01))]
    #[case::random_50_percent(|_, _, rng: &mut StdRng| rng.random_bool(0.5))]
    #[case::random_99_percent(|_, _, rng: &mut StdRng| rng.random_bool(0.99))]
    fn test_mask_scan_ranges_matches_selectors(
        #[case] is_set: fn(usize, usize, &mut StdRng) -> bool,
        #[values(0, 1, 7, 8, 63, 64, 65, 127, 128, 129, 511, 2049)] len: usize,
    ) {
        for page_rows in [1, 7, 31, 63, 64, 65, 127, 257] {
            // Include pages beyond the selection and a final partial page.
            let total_rows = len + 37;
            let pages = page_locations((0..total_rows).step_by(page_rows));
            let mut rng = StdRng::seed_from_u64(42);
            let mask =
                BooleanBuffer::from_iter((0..len).map(|row| is_set(row, page_rows, &mut rng)));
            for offset in [0, 1, 3, 7, 31, 63, 64, 65] {
                assert_mask_scan_ranges(&mask, offset, &pages, total_rows);
            }
        }
    }

    #[rstest]
    fn test_mask_scan_ranges_single_bits_and_padding(
        #[values(130, 257, 511, 512)] len: usize,
        #[values(0, 1, 7, 8, 31, 63, 64, 65)] offset: usize,
    ) {
        let pages = page_locations([0, 1, 130, 257, 386, 512, 549]);
        let selected_rows = std::iter::once(None).chain(
            [
                0, 1, 7, 8, 55, 56, 63, 64, 65, 127, 128, 129, 130, 255, 256, 257, 510, 511,
            ]
            .into_iter()
            .filter(|&row| row < len)
            .map(Some),
        );
        for selected_row in selected_rows {
            let mask = BooleanBuffer::from_iter((0..len).map(|row| selected_row == Some(row)));
            assert_mask_scan_ranges(&mask, offset, &pages, 600);
        }
    }

    #[test]
    fn test_scan_ranges() {
        let index = vec![
            PageLocation {
                offset: 0,
                compressed_page_size: 10,
                first_row_index: 0,
            },
            PageLocation {
                offset: 10,
                compressed_page_size: 10,
                first_row_index: 10,
            },
            PageLocation {
                offset: 20,
                compressed_page_size: 10,
                first_row_index: 20,
            },
            PageLocation {
                offset: 30,
                compressed_page_size: 10,
                first_row_index: 30,
            },
            PageLocation {
                offset: 40,
                compressed_page_size: 10,
                first_row_index: 40,
            },
            PageLocation {
                offset: 50,
                compressed_page_size: 10,
                first_row_index: 50,
            },
            PageLocation {
                offset: 60,
                compressed_page_size: 10,
                first_row_index: 60,
            },
        ];

        let selection = RowSelection::from(vec![
            // Skip first page
            RowSelector::skip(10),
            // Multiple selects in same page
            RowSelector::select(3),
            RowSelector::skip(3),
            RowSelector::select(4),
            // Select to page boundary
            RowSelector::skip(5),
            RowSelector::select(5),
            // Skip full page past page boundary
            RowSelector::skip(12),
            // Select across page boundaries
            RowSelector::select(12),
            // Skip final page
            RowSelector::skip(12),
        ]);

        let ranges = selection.scan_ranges(&index);

        // assert_eq!(mask, vec![false, true, true, false, true, true, false]);
        assert_eq!(ranges, vec![10..20, 20..30, 40..50, 50..60]);
        assert_eq!(
            selection.row_ranges_for_selected_pages(&index, 70),
            vec![10..20, 20..30, 40..50, 50..60]
        );

        let selection = RowSelection::from(vec![
            // Skip first page
            RowSelector::skip(10),
            // Multiple selects in same page
            RowSelector::select(3),
            RowSelector::skip(3),
            RowSelector::select(4),
            // Select to page boundary
            RowSelector::skip(5),
            RowSelector::select(5),
            // Skip full page past page boundary
            RowSelector::skip(12),
            // Select across page boundaries
            RowSelector::select(12),
            RowSelector::skip(1),
            // Select across page boundaries including final page
            RowSelector::select(8),
        ]);

        let ranges = selection.scan_ranges(&index);

        // assert_eq!(mask, vec![false, true, true, false, true, true, true]);
        assert_eq!(ranges, vec![10..20, 20..30, 40..50, 50..60, 60..70]);

        let selection = RowSelection::from(vec![
            // Skip first page
            RowSelector::skip(10),
            // Multiple selects in same page
            RowSelector::select(3),
            RowSelector::skip(3),
            RowSelector::select(4),
            // Select to page boundary
            RowSelector::skip(5),
            RowSelector::select(5),
            // Skip full page past page boundary
            RowSelector::skip(12),
            // Select to final page boundary
            RowSelector::select(12),
            RowSelector::skip(1),
            // Skip across final page boundary
            RowSelector::skip(8),
            // Select from final page
            RowSelector::select(4),
        ]);

        let ranges = selection.scan_ranges(&index);

        // assert_eq!(mask, vec![false, true, true, false, true, true, true]);
        assert_eq!(ranges, vec![10..20, 20..30, 40..50, 50..60, 60..70]);

        let selection = RowSelection::from(vec![
            // Skip first page
            RowSelector::skip(10),
            // Multiple selects in same page
            RowSelector::select(3),
            RowSelector::skip(3),
            RowSelector::select(4),
            // Select to remaining in page and first row of next page
            RowSelector::skip(5),
            RowSelector::select(6),
            // Skip remaining
            RowSelector::skip(50),
        ]);

        let ranges = selection.scan_ranges(&index);

        // assert_eq!(mask, vec![false, true, true, false, true, true, true]);
        assert_eq!(ranges, vec![10..20, 20..30, 30..40]);
    }
}
