// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! See [`ByteBudgetChunker`] for byte-budget-aware mini-batch sizing.

use crate::basic::Type;
use crate::column::writer::LevelDataRef;
use crate::column::writer::encoder::ColumnValueEncoder;
use crate::file::properties::ResolvedColumnProperties;
use crate::schema::types::ColumnDescriptor;

/// How [`write_granular_chunk`] should cut mini-batch windows in one chunk.
///
/// Cutting on exact value counts is the precise option and the expensive one:
/// it roughly doubles the number of mini-batches on a nullable column, because
/// the level:value ratio no longer rounds a window up to cover a second value.
/// It is used only where that precision buys something.
///
/// [`write_granular_chunk`]: super::GenericColumnWriter::write_granular_chunk
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubBatchStrategy {
    /// Cut after exactly this many values, walking definition levels to find
    /// the boundary.
    ///
    /// Used against the data page budget for encodings that compress a value
    /// against its predecessor, where the round-up below costs whole values of
    /// output: 16 MiB rather than 2 MiB for 128 values at one null in 16. See
    /// [#10538] for the measurements.
    ///
    /// [#10538]: https://github.com/apache/arrow-rs/issues/10538
    Values(usize),
    /// Cut after this many levels: the value budget scaled by the chunk's
    /// level:value ratio, rounded up.
    ///
    /// Used everywhere else, because everywhere else the round-up changes no
    /// bytes — the *dictionary page* budget shrinks toward zero as the
    /// dictionary fills, so a one-value budget is routine there for ordinary
    /// values, and `PLAIN` and `DELTA_LENGTH_BYTE_ARRAY` values cost the same
    /// wherever they land — while value-exact windows cost throughput
    /// ([#10554]).
    ///
    /// The round-up must stay bounded for that price to be acceptable. The
    /// level count alone does not bound it: the ratio is a chunk *average*,
    /// so a window over a run of clustered values can hold far more than the
    /// budget (28 values of 76 MiB followed by 996 nulls all land in a
    /// 37-level window, [#11994]). Each window is therefore also capped at
    /// `max_values` values, twice the value budget, so the page bound [#9972]
    /// added holds whatever the null layout: two values per page rather than
    /// one. The cap walks the window's definition levels, but adds no
    /// mini-batches where nulls are evenly spread.
    ///
    /// [#9972]: https://github.com/apache/arrow-rs/pull/9972
    /// [#10554]: https://github.com/apache/arrow-rs/pull/10554
    /// [#11994]: https://github.com/apache/arrow-rs/issues/11994
    Levels { levels: usize, max_values: usize },
}

/// Picks byte-budget-aware mini-batch sizes for one column.
///
/// The parquet column writer checks the data page byte limit only *after*
/// each mini-batch finishes writing. Mini-batches are sized in rows
/// (`write_batch_size`, default 1024), so for BYTE_ARRAY columns whose
/// values are large (e.g. multi-MiB blobs) a single mini-batch can buffer
/// GiB into one page before the limit is consulted.
///
/// This isolates the per-chunk decision that prevents that: given a chunk's
/// level data and the input values, pick the largest `sub_batch_size` such
/// that one mini-batch fits in one page byte budget. For the overwhelmingly
/// common case (small or fixed-width values) the answer is just `chunk_size`
/// and the decision is O(1) on the column type — only when the input might
/// overflow does the chunker consult the encoder's byte estimate.
pub(crate) struct ByteBudgetChunker {
    /// Configured data page byte limit for the column.
    page_byte_limit: usize,
    /// Max definition level of the column; a level equal to this marks a
    /// present (non-null) leaf value. Used to count values per chunk.
    max_def_level: i16,
    /// `true` when no chunk of `base_batch_size` values can ever overflow
    /// `page_byte_limit` regardless of input. Set once at column open from
    /// the physical type's known per-value byte size; lets the per-chunk
    /// decision short-circuit with no work for every numeric, bool, or
    /// narrow `FIXED_LEN_BYTE_ARRAY` column.
    static_always_fits: bool,
    /// Configured dictionary page byte limit for the column.
    dict_page_byte_limit: usize,
    /// As [`Self::static_always_fits`] but for the dictionary page: `true`
    /// when one `base_batch_size` mini-batch of this fixed-width type cannot
    /// overshoot `dict_page_byte_limit` by more than one mini-batch's worth.
    static_dict_always_fits: bool,
    /// Upper bound on the page bytes of any one value of this write call,
    /// from [`ColumnValueEncoder::max_value_bytes`]. `None` if the encoder
    /// has no bound, or if the call does not gather values by index.
    max_value_bytes: Option<usize>,
}

impl ByteBudgetChunker {
    #[inline]
    pub(crate) fn new(
        descr: &ColumnDescriptor,
        column_props: &ResolvedColumnProperties,
        base_batch_size: usize,
        max_value_bytes: Option<usize>,
    ) -> Self {
        let page_byte_limit = column_props.data_page_size_limit;
        let dict_page_byte_limit = column_props.dictionary_page_size_limit;
        let static_bytes_per_value = match descr.physical_type() {
            Type::BOOLEAN => Some(1),
            Type::INT32 | Type::FLOAT => Some(std::mem::size_of::<i32>()),
            Type::INT64 | Type::DOUBLE => Some(std::mem::size_of::<i64>()),
            Type::INT96 => Some(12),
            Type::FIXED_LEN_BYTE_ARRAY => Some(descr.type_length().max(0) as usize),
            Type::BYTE_ARRAY => None,
        };
        let static_fits = |limit: usize| {
            static_bytes_per_value
                .map(|b| b.saturating_mul(base_batch_size) <= limit)
                .unwrap_or(false)
        };
        Self {
            page_byte_limit,
            max_def_level: descr.max_def_level(),
            static_always_fits: static_fits(page_byte_limit),
            dict_page_byte_limit,
            static_dict_always_fits: static_fits(dict_page_byte_limit),
            max_value_bytes,
        }
    }

    /// Decide how many *values* at the start of a chunk belong in one
    /// mini-batch, so the mini-batch cannot overflow whichever page is
    /// currently accumulating value bytes: the data page when plain-encoding,
    /// or the *dictionary* page while dictionary-encoding.
    ///
    /// `None` means the whole chunk fits in a single mini-batch — the common
    /// case. `Some(_)` triggers granular sub-batching in
    /// `write_batch_internal`; see [`SubBatchStrategy`] for why the data page and
    /// dictionary page budgets get different windowing.
    ///
    /// While dictionary-encoding, the data page holds only small RLE indices,
    /// but the dictionary page accumulates the distinct values themselves —
    /// so it is the dictionary page's remaining budget that must bound the
    /// mini-batch. The per-mini-batch dictionary spill check would otherwise
    /// let one mini-batch of large values balloon the dictionary page.
    ///
    /// Returns `None` immediately (no value inspection) when the chunk is
    /// empty, or when the column is a fixed-width type whose mini-batches
    /// statically cannot overshoot the relevant page.
    ///
    /// `#[inline]`: this is a tiny per-chunk dispatcher; the actual byte
    /// inspection lives in the out-of-line `byte_budget_sub_batch`.
    #[inline]
    pub(crate) fn pick_sub_batch<E: ColumnValueEncoder>(
        &self,
        encoder: &E,
        values: &E::Values,
        value_indices: Option<&[usize]>,
        chunk_def: LevelDataRef<'_>,
        values_offset: usize,
        chunk_size: usize,
    ) -> Option<SubBatchStrategy> {
        if chunk_size == 0 {
            return None;
        }
        // The second element selects the windowing; see [`SubBatchStrategy`]. Only a
        // constant data page budget under an encoding that compresses against
        // the previous value is worth cutting exactly.
        let (budget, value_exact) = if encoder.has_dictionary() {
            if self.static_dict_always_fits {
                return None;
            }
            // Bound the mini-batch by the dictionary page's *remaining*
            // budget (it accumulates across mini-batches until it spills).
            // An encoder that cannot size its dictionary page (`?`) leaves
            // the chunk unsplit.
            let used = encoder.estimated_dict_page_size()?;
            (self.dict_page_byte_limit.saturating_sub(used), false)
        } else {
            if self.static_always_fits {
                return None;
            }
            (
                self.page_byte_limit,
                encoder.compresses_against_previous_value(),
            )
        };
        self.byte_budget_sub_batch::<E>(
            values,
            value_indices,
            chunk_def,
            values_offset,
            chunk_size,
            budget,
            value_exact,
        )
    }

    /// Inspect value sizes to decide how many of the chunk's values fit in
    /// `budget` bytes (the data page or dictionary page remaining budget).
    ///
    /// `#[inline(never)]` keeps this slow path out of the hot
    /// `write_batch_internal` loop; numeric and bool columns never reach it.
    #[inline(never)]
    #[expect(clippy::too_many_arguments)]
    fn byte_budget_sub_batch<E: ColumnValueEncoder>(
        &self,
        values: &E::Values,
        value_indices: Option<&[usize]>,
        chunk_def: LevelDataRef<'_>,
        values_offset: usize,
        chunk_size: usize,
        budget: usize,
        value_exact: bool,
    ) -> Option<SubBatchStrategy> {
        // Ask the encoder how many of the chunk's values fit in one page byte
        // budget. Dispatch on whether the caller supplied gather indices.
        // This mirrors how `write_mini_batch` picks `write_gather` or
        // `write`.
        let (fit, vals_in_chunk) = match value_indices {
            Some(idx) => {
                // Counting the chunk's values scans its def levels on a
                // nullable column, and most chunks fit outright. So first
                // try to prove the fit without the count. The next
                // `chunk_size` values contain the chunk's values, so if
                // that window fits, the chunk fits too.
                //
                // The window overlaps the windows of the following chunks,
                // almost entirely so on a sparse column. The proof must
                // therefore not read the window, or a sparse column pays
                // for `chunk_size` values on every chunk of a few values.
                // It uses the length of the window and a bound on one value.
                //
                // Only gather indices allow this lookahead, because each one
                // names a real value of a later chunk. A contiguous `values`
                // slice may hold placeholders past the values its levels
                // reference. Raw `ColumnWriter` callers pad them, and they
                // cannot be sized.
                let end = values_offset.saturating_add(chunk_size).min(idx.len());
                let start = values_offset.min(end);
                let window = &idx[start..end];
                let window_fits =
                    |max_value_bytes: usize| window.len().saturating_mul(max_value_bytes) <= budget;
                if window.is_empty() || self.max_value_bytes.is_some_and(window_fits) {
                    return None;
                }
                let vals_in_chunk = chunk_def.value_count(chunk_size, self.max_def_level);
                let chunk_idx = &window[..vals_in_chunk.min(window.len())];
                if chunk_idx.is_empty() {
                    return None;
                }
                let fit = E::count_values_within_byte_budget_gather(values, chunk_idx, budget)?;
                (fit, vals_in_chunk)
            }
            None => {
                // For a non-nullable, unrepeated column `value_count` is O(1)
                // (`Absent` or `Uniform` def levels). Nullable or nested
                // columns pay the def-level scan.
                let vals_in_chunk = chunk_def.value_count(chunk_size, self.max_def_level);
                if vals_in_chunk == 0 {
                    return None;
                }
                let fit = E::count_values_within_byte_budget(
                    values,
                    values_offset,
                    vals_in_chunk,
                    budget,
                )?;
                (fit, vals_in_chunk)
            }
        };
        if fit >= vals_in_chunk {
            return None;
        }
        // `count_values_within_byte_budget` never reports zero, but a
        // zero-wide window would not advance `write_granular_chunk`.
        let values_per_subbatch = fit.max(1);
        Some(if value_exact {
            SubBatchStrategy::Values(values_per_subbatch)
        } else {
            // Scale to a level count. Inexact on nullable chunks, and
            // deliberately so — see `SubBatchStrategy::Levels`.
            let levels_per_subbatch = if vals_in_chunk == chunk_size {
                values_per_subbatch
            } else {
                (values_per_subbatch * chunk_size)
                    .div_ceil(vals_in_chunk)
                    .max(1)
            };
            SubBatchStrategy::Levels {
                levels: chunk_size.min(levels_per_subbatch),
                max_values: values_per_subbatch.saturating_mul(2),
            }
        })
    }

    #[cfg(feature = "arrow")]
    #[inline]
    pub(crate) fn pick_fixed_width_sub_batch<E: ColumnValueEncoder>(
        &self,
        encoder: &E,
        descr: &ColumnDescriptor,
        chunk_def: LevelDataRef<'_>,
        chunk_size: usize,
    ) -> Option<SubBatchStrategy> {
        if chunk_size == 0 {
            return None;
        }
        let (budget, value_exact) = if encoder.has_dictionary() {
            if self.static_dict_always_fits {
                return None;
            }
            let used = encoder.estimated_dict_page_size()?;
            (self.dict_page_byte_limit.saturating_sub(used), false)
        } else {
            if self.static_always_fits {
                return None;
            }
            (
                self.page_byte_limit,
                encoder.compresses_against_previous_value(),
            )
        };
        self.fixed_width_sub_batch::<E>(descr, chunk_def, chunk_size, budget, value_exact)
    }

    #[cfg(feature = "arrow")]
    #[inline(never)]
    fn fixed_width_sub_batch<E: ColumnValueEncoder>(
        &self,
        descr: &ColumnDescriptor,
        chunk_def: LevelDataRef<'_>,
        chunk_size: usize,
        budget: usize,
        value_exact: bool,
    ) -> Option<SubBatchStrategy> {
        let vals_in_chunk = chunk_def.value_count(chunk_size, self.max_def_level);
        if vals_in_chunk == 0 {
            return None;
        }
        let fit = match descr.physical_type() {
            Type::FIXED_LEN_BYTE_ARRAY => {
                let len = descr.type_length().max(0) as usize;
                budget
                    .checked_div(len)
                    .map_or(vals_in_chunk, |q| q.saturating_add(1).min(vals_in_chunk))
            }
            _ => {
                let per = std::mem::size_of::<E::T>().max(1);
                (budget / per).max(1).min(vals_in_chunk)
            }
        };
        if fit >= vals_in_chunk {
            return None;
        }
        let values_per_subbatch = fit.max(1);
        Some(if value_exact {
            SubBatchStrategy::Values(values_per_subbatch)
        } else {
            let levels_per_subbatch = if vals_in_chunk == chunk_size {
                values_per_subbatch
            } else {
                (values_per_subbatch * chunk_size)
                    .div_ceil(vals_in_chunk)
                    .max(1)
            };
            SubBatchStrategy::Levels {
                levels: chunk_size.min(levels_per_subbatch),
                max_values: values_per_subbatch.saturating_mul(2),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::basic::Repetition;
    use crate::column::writer::encoder::ColumnValueEncoderImpl;
    use crate::data_type::{ByteArray, ByteArrayType};
    use crate::file::properties::WriterProperties;
    use crate::schema::types::{ColumnPath, Type as SchemaType};
    use std::sync::Arc;

    const BUDGET: usize = 100;

    /// Runs `pick_sub_batch` for one nullable, plain-encoded BYTE_ARRAY
    /// chunk whose data page budget is [`BUDGET`] bytes, over both the
    /// contiguous and the gather entry points, and checks they agree.
    fn pick(lens: &[usize], def: &[i16]) -> Option<SubBatchStrategy> {
        let values: Vec<_> = lens
            .iter()
            .map(|&n| ByteArray::from(vec![b'x'; n]))
            .collect();
        let indices: Vec<usize> = (0..values.len()).collect();
        let contiguous = pick_values(&values, None, def);
        assert_eq!(contiguous, pick_values(&values, Some(&indices), def));
        contiguous
    }

    fn pick_values(
        values: &[ByteArray],
        value_indices: Option<&[usize]>,
        def: &[i16],
    ) -> Option<SubBatchStrategy> {
        let descr = Arc::new(ColumnDescriptor::new(
            Arc::new(
                SchemaType::primitive_type_builder("col", Type::BYTE_ARRAY)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            ),
            1,
            0,
            ColumnPath::from("col"),
        ));
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(BUDGET)
            .build();
        let column_props = props.resolve_column_properties(descr.path());
        let encoder =
            ColumnValueEncoderImpl::<ByteArrayType>::try_new(&descr, &props, &column_props)
                .unwrap();
        let max_value_bytes = value_indices.and_then(|_| {
            <ColumnValueEncoderImpl<ByteArrayType> as ColumnValueEncoder>::max_value_bytes(values)
        });
        let chunker = ByteBudgetChunker::new(&descr, &column_props, def.len(), max_value_bytes);
        let chunk_def = LevelDataRef::Materialized(def);
        chunker.pick_sub_batch(&encoder, values, value_indices, chunk_def, 0, def.len())
    }

    #[test]
    fn small_chunk_is_not_split() {
        assert_eq!(pick(&[10, 10], &[1, 0, 1, 0]), None);
    }

    #[test]
    fn overflow_past_the_chunk_does_not_split_it() {
        // The chunk holds two small values. The next `chunk_size` values
        // reach an oversized value that belongs to a later chunk. That
        // overflow must not split this chunk.
        assert_eq!(pick(&[10, 10, 1000, 10], &[1, 0, 1, 0]), None);
    }

    #[test]
    fn overflow_inside_the_chunk_splits_it() {
        // Three values in four levels; the first already overflows the
        // budget, so one value per window, scaled to ceil(1 * 4 / 3) levels.
        assert_eq!(
            pick(&[1000, 10, 10], &[1, 1, 0, 1]),
            Some(SubBatchStrategy::Levels {
                levels: 2,
                max_values: 2
            })
        );
    }

    #[test]
    fn contiguous_values_past_the_chunk_are_not_read() {
        // Raw `ColumnWriter` callers may pad `values` past the values their
        // levels reference with placeholders that hold no data, which cannot
        // be sized; the contiguous path must not look ahead at them.
        let values = [ByteArray::from(vec![b'x'; 10]), ByteArray::new()];
        assert_eq!(pick_values(&values, None, &[1, 0]), None);
    }

    #[test]
    fn all_null_chunk_is_not_split() {
        assert_eq!(pick(&[1000], &[0, 0, 0, 0]), None);
    }
}
