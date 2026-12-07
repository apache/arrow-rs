// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`StageSchedule`]: what each decoding stage of a row group fetches.

use crate::arrow::ProjectionMask;

/// A decoding stage of a row group.
///
/// The decoder evaluates the [`RowFilter`] predicates in order, then decodes
/// the output columns.
///
/// [`RowFilter`]: crate::arrow::arrow_reader::RowFilter
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Stage {
    /// Evaluation of the predicate at this index in the `RowFilter`.
    Predicate(usize),
    /// Decoding of the output columns.
    Projection,
}

/// The columns that each decoding stage of a row group fetches.
///
/// A stage does not fetch a column that an earlier stage of the same row
/// group read (see [`columns_to_fetch`]).
///
/// [`columns_to_fetch`]: crate::arrow::in_memory_row_group::columns_to_fetch
#[derive(Debug)]
pub(crate) struct StageSchedule {
    /// Columns in the output.
    projection: ProjectionMask,
    /// Columns each predicate reads, in evaluation order.
    predicate_projections: Vec<ProjectionMask>,
}

impl StageSchedule {
    pub(crate) fn new(
        projection: ProjectionMask,
        predicate_projections: Vec<ProjectionMask>,
    ) -> Self {
        Self {
            projection,
            predicate_projections,
        }
    }

    /// Every stage, in decoding order.
    pub(crate) fn stages(&self) -> impl Iterator<Item = Stage> + '_ {
        (0..self.predicate_projections.len())
            .map(Stage::Predicate)
            .chain(std::iter::once(Stage::Projection))
    }

    /// The columns that `stage` decodes.
    pub(crate) fn projection(&self, stage: Stage) -> &ProjectionMask {
        match stage {
            Stage::Predicate(idx) => &self.predicate_projections[idx],
            Stage::Projection => &self.projection,
        }
    }
}
