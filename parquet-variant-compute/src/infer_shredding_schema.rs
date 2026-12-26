// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Infer a target shredding schema from sampled [`VariantArray`] batches.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields, TimeUnit};
use arrow::error::{ArrowError, Result};
use chrono::Timelike;
use parquet_variant::{Variant, VariantBasicType, VariantMetadataView, VariantView};

use crate::VariantArray;
use crate::variant_array::binary_array_value;

const DEFAULT_MIN_FIELD_RATIO: f64 = 0.10;
const DEFAULT_MAX_FIELDS: usize = 300;
const DEFAULT_MAX_DEPTH: usize = 50;
const DEFAULT_MAX_TRACKED_NODES: usize = 4_096;

/// Configuration for [`ShreddingSchemaInferrer`] and [`infer_shredding_schema_with_options`].
#[derive(Debug, Clone, PartialEq)]
pub struct InferShreddingSchemaOptions {
    min_field_ratio: f64,
    max_fields: usize,
    max_depth: usize,
    max_tracked_nodes: usize,
    shred_uuid: bool,
}

impl Default for InferShreddingSchemaOptions {
    fn default() -> Self {
        Self {
            min_field_ratio: DEFAULT_MIN_FIELD_RATIO,
            max_fields: DEFAULT_MAX_FIELDS,
            max_depth: DEFAULT_MAX_DEPTH,
            max_tracked_nodes: DEFAULT_MAX_TRACKED_NODES,
            shred_uuid: false,
        }
    }
}

impl InferShreddingSchemaOptions {
    /// Create options with the default thresholds (`0.10` min field ratio, `300` max fields,
    /// `50` max depth, `4_096` max tracked nodes, UUID shredding disabled).
    pub fn new() -> Self {
        Self::default()
    }

    /// Minimum fraction of non-null parent values in which a field's winning type class must
    /// appear to be shredded (in `0.0..=1.0`, default `0.10`).
    pub fn with_min_field_ratio(mut self, ratio: f64) -> Result<Self> {
        if !(0.0..=1.0).contains(&ratio) {
            return Err(ArrowError::InvalidArgumentError(format!(
                "min_field_ratio must be in 0.0..=1.0, got {ratio}"
            )));
        }
        self.min_field_ratio = ratio;
        Ok(self)
    }

    /// Maximum number of shredded leaf columns across the inferred schema (default `300`).
    #[must_use]
    pub fn with_max_fields(mut self, max_fields: usize) -> Self {
        self.max_fields = max_fields;
        self
    }

    /// Maximum container nesting depth to shred (default `50`).
    #[must_use]
    pub fn with_max_depth(mut self, max_depth: usize) -> Self {
        self.max_depth = max_depth;
        self
    }

    /// Maximum number of distinct nodes tracked in the statistics tree during sampling
    /// (default `4_096`). Once reached, counts for already-seen paths continue updating while
    /// unseen paths are ignored.
    #[must_use]
    pub fn with_max_tracked_nodes(mut self, max_tracked_nodes: usize) -> Self {
        self.max_tracked_nodes = max_tracked_nodes;
        self
    }

    /// Whether to shred Variant UUID values as `FixedSizeBinary(16)` (default `false`, for
    /// compatibility with readers that do not yet support shredded UUIDs).
    #[must_use]
    pub fn with_shred_uuid(mut self, shred_uuid: bool) -> Self {
        self.shred_uuid = shred_uuid;
        self
    }

    /// Returns the configured minimum field ratio.
    pub fn min_field_ratio(&self) -> f64 {
        self.min_field_ratio
    }

    /// Returns the configured maximum number of shredded leaf fields.
    pub fn max_fields(&self) -> usize {
        self.max_fields
    }

    /// Returns the configured maximum container nesting depth.
    pub fn max_depth(&self) -> usize {
        self.max_depth
    }

    /// Returns the configured maximum number of tracked nodes.
    pub fn max_tracked_nodes(&self) -> usize {
        self.max_tracked_nodes
    }

    /// Returns whether UUID shredding is enabled.
    pub fn shred_uuid(&self) -> bool {
        self.shred_uuid
    }
}

/// Variant spec equivalence classes plus container kinds. Variant order also serves as the
/// deterministic tie-breaker when two classes have equal counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(usize)]
enum ValueClass {
    Object = 0,
    List = 1,
    String = 2,
    ExactNumeric = 3,
    Double = 4,
    Float = 5,
    Boolean = 6,
    Timestamp = 7,
    TimestampNtz = 8,
    Date = 9,
    Time = 10,
    Binary = 11,
    Uuid = 12,
}

const NUM_CLASSES: usize = 13;

const ALL_CLASSES: [ValueClass; NUM_CLASSES] = [
    ValueClass::Object,
    ValueClass::List,
    ValueClass::String,
    ValueClass::ExactNumeric,
    ValueClass::Double,
    ValueClass::Float,
    ValueClass::Boolean,
    ValueClass::Timestamp,
    ValueClass::TimestampNtz,
    ValueClass::Date,
    ValueClass::Time,
    ValueClass::Binary,
    ValueClass::Uuid,
];

#[derive(Debug, Default)]
struct ExactNumericStats {
    min_int: i64,
    max_int: i64,
    has_int: bool,
    has_decimal: bool,
    max_int_digits: u8,
    max_scale: u8,
}

impl ExactNumericStats {
    fn merge_from(&mut self, other: &Self) {
        if other.has_int {
            if self.has_int {
                self.min_int = self.min_int.min(other.min_int);
                self.max_int = self.max_int.max(other.max_int);
            } else {
                self.min_int = other.min_int;
                self.max_int = other.max_int;
                self.has_int = true;
            }
        }
        self.has_decimal |= other.has_decimal;
        self.max_int_digits = self.max_int_digits.max(other.max_int_digits);
        self.max_scale = self.max_scale.max(other.max_scale);
    }
    fn observe_int(&mut self, value: i64) {
        if self.has_int {
            self.min_int = self.min_int.min(value);
            self.max_int = self.max_int.max(value);
        } else {
            self.min_int = value;
            self.max_int = value;
            self.has_int = true;
        }
        let digits = decimal_digits_u128(u128::from(value.unsigned_abs()));
        self.max_int_digits = self.max_int_digits.max(digits);
    }

    fn observe_decimal(&mut self, mut unscaled: i128, mut scale: u8) {
        if unscaled == 0 {
            self.observe_int(0);
            return;
        }
        while scale > 0 && unscaled % 10 == 0 {
            unscaled /= 10;
            scale -= 1;
        }
        if scale == 0
            && let Ok(v) = i64::try_from(unscaled)
        {
            self.observe_int(v);
            return;
        }
        self.has_decimal = true;
        let total_digits = decimal_digits_u128(unscaled.unsigned_abs());
        let int_digits = total_digits.saturating_sub(scale);
        self.max_int_digits = self.max_int_digits.max(int_digits);
        self.max_scale = self.max_scale.max(scale);
    }

    fn resolved_type(&self) -> Option<DataType> {
        if !self.has_decimal {
            if self.min_int >= i64::from(i32::MIN) && self.max_int <= i64::from(i32::MAX) {
                return Some(DataType::Int32);
            }
            return Some(DataType::Int64);
        }
        // Widen precision to the full physical Parquet container (9, 18, or 38 digits) at zero
        // extra storage cost so later batches do not spill on slightly larger magnitudes.
        let required_precision = self.max_int_digits.saturating_add(self.max_scale);
        let scale = i8::try_from(self.max_scale).ok()?;
        if required_precision <= 9 {
            Some(DataType::Decimal32(9, scale))
        } else if required_precision <= 18 {
            Some(DataType::Decimal64(18, scale))
        } else if required_precision <= 38 {
            Some(DataType::Decimal128(38, scale))
        } else {
            None
        }
    }
}

fn decimal_digits_u128(mut n: u128) -> u8 {
    let mut digits = 1u8;
    while n >= 10 {
        n /= 10;
        digits = digits.saturating_add(1);
    }
    digits
}

#[derive(Debug, Default)]
struct StatsNode {
    counts: [u64; NUM_CLASSES],
    exact_numeric: ExactNumericStats,
    timestamp_needs_nanos: bool,
    timestamp_ntz_needs_nanos: bool,
    object_fields: HashMap<String, Box<StatsNode>>,
    list_element: Option<Box<StatsNode>>,
    list_non_null_elements: u64,
}

impl StatsNode {
    fn merge_from(&mut self, other: Self, tracked_nodes: &mut usize, max_tracked_nodes: usize) {
        for (dst, src) in self.counts.iter_mut().zip(other.counts) {
            *dst += src;
        }
        self.exact_numeric.merge_from(&other.exact_numeric);
        self.timestamp_needs_nanos |= other.timestamp_needs_nanos;
        self.timestamp_ntz_needs_nanos |= other.timestamp_ntz_needs_nanos;
        self.list_non_null_elements += other.list_non_null_elements;

        for (name, child) in other.object_fields {
            if let Some(existing) = self.object_fields.get_mut(&name) {
                existing.merge_from(*child, tracked_nodes, max_tracked_nodes);
            } else if *tracked_nodes < max_tracked_nodes {
                let mut inserted = Box::new(StatsNode::default());
                *tracked_nodes += 1;
                inserted.merge_from(*child, tracked_nodes, max_tracked_nodes);
                self.object_fields.insert(name, inserted);
            }
        }
        if let Some(other_elem) = other.list_element {
            if let Some(existing_elem) = self.list_element.as_deref_mut() {
                existing_elem.merge_from(*other_elem, tracked_nodes, max_tracked_nodes);
            } else if *tracked_nodes < max_tracked_nodes {
                let mut inserted = Box::new(StatsNode::default());
                *tracked_nodes += 1;
                inserted.merge_from(*other_elem, tracked_nodes, max_tracked_nodes);
                self.list_element = Some(inserted);
            }
        }
    }

    fn non_null_count(&self) -> u64 {
        self.counts.iter().sum()
    }

    fn winning_class(&self, shred_uuid: bool) -> Option<(ValueClass, u64)> {
        let mut best: Option<(ValueClass, u64)> = None;
        for class in ALL_CLASSES {
            if class == ValueClass::Uuid && !shred_uuid {
                continue;
            }
            let count = self.counts[class as usize];
            if count == 0 {
                continue;
            }
            if best.is_none_or(|(_, best_count)| count > best_count) {
                best = Some((class, count));
            }
        }
        best
    }
}

/// Stateful schema inferrer that accumulates statistics across one or more [`VariantArray`]
/// batches and produces a target [`DataType`] suitable for [`crate::shred_variant()`].
///
/// # Example
/// ```
/// # use std::sync::Arc;
/// # use arrow::array::{ArrayRef, StringArray};
/// # use parquet_variant_compute::{
/// #     InferShreddingSchemaOptions, ShreddingSchemaInferrer, json_to_variant, shred_variant,
/// # };
/// let json: ArrayRef = Arc::new(StringArray::from(vec![
///     r#"{"service": "auth", "status": 200}"#,
///     r#"{"service": "pay", "status": 500}"#,
/// ]));
/// let variants = json_to_variant(&json).unwrap();
///
/// let mut inferrer = ShreddingSchemaInferrer::new(InferShreddingSchemaOptions::default());
/// inferrer.add_batch(&variants).unwrap();
/// let target = inferrer.finish().expect("should infer schema");
/// let shredded = shred_variant(&variants, &target).unwrap();
/// assert_eq!(shredded.len(), 2);
/// ```
#[derive(Debug)]
pub struct ShreddingSchemaInferrer {
    options: InferShreddingSchemaOptions,
    tracked_nodes: usize,
    root: StatsNode,
}

impl ShreddingSchemaInferrer {
    /// Create a new inferrer with the given options.
    pub fn new(options: InferShreddingSchemaOptions) -> Self {
        Self {
            options,
            tracked_nodes: 1,
            root: StatsNode::default(),
        }
    }

    /// Sample all non-null rows from an unshredded [`VariantArray`].
    ///
    /// Returns an error if `array` is already shredded or contains malformed Variant bytes.
    pub fn add_batch(&mut self, array: &VariantArray) -> Result<()> {
        if array.typed_value_column().is_some() {
            return Err(ArrowError::InvalidArgumentError(
                "Input is already shredded".to_string(),
            ));
        }
        let metadata_col = array.metadata_column().as_ref();
        let value_col = array.value_column().as_ref();

        // Accumulate into a batch-local tree and merge only after all rows parse cleanly so a
        // rejected batch never leaves partial counts or leaked tracked-node slots in `self`.
        let mut batch_root = StatsNode::default();
        let mut batch_tracked = 1usize;

        for i in 0..array.len() {
            if array.is_null(i) {
                continue;
            }
            let (Some(meta_bytes), Some(val_bytes)) = (
                binary_array_value(metadata_col, i),
                binary_array_value(value_col, i),
            ) else {
                continue;
            };
            let metadata = VariantMetadataView::try_new(meta_bytes)?;
            let view = VariantView::try_new(metadata, val_bytes)?;
            observe_view(&mut batch_root, &mut batch_tracked, &self.options, view, 0)?;
        }

        self.root.merge_from(
            batch_root,
            &mut self.tracked_nodes,
            self.options.max_tracked_nodes,
        );
        Ok(())
    }

    /// Finalize the collected statistics into a target shredding [`DataType`], or `None` if no
    /// value or field qualifies for shredding.
    pub fn finish(&self) -> Option<DataType> {
        let root_non_nulls = self.root.non_null_count();
        if root_non_nulls == 0 || self.options.max_fields == 0 {
            return None;
        }
        let mut remaining_fields = self.options.max_fields;
        self.build_node(&self.root, root_non_nulls, 0, &mut remaining_fields)
    }

    fn meets_threshold(&self, count: u64, parent_non_nulls: u64) -> bool {
        if count == 0 || parent_non_nulls == 0 {
            return false;
        }
        if self.options.min_field_ratio == 0.0 {
            return true;
        }
        // Divide rather than multiplying `parent_non_nulls * ratio` to avoid IEEE-754 ceil drift
        // on exact ratios like `7 / 100 >= 0.07`.
        #[expect(clippy::cast_precision_loss)]
        let fraction = (count as f64) / (parent_non_nulls as f64);
        fraction >= self.options.min_field_ratio
    }

    fn build_node(
        &self,
        node: &StatsNode,
        parent_non_nulls: u64,
        depth: usize,
        remaining_fields: &mut usize,
    ) -> Option<DataType> {
        if *remaining_fields == 0 {
            return None;
        }
        let (class, winning_count) = node.winning_class(self.options.shred_uuid)?;
        if !self.meets_threshold(winning_count, parent_non_nulls) {
            return None;
        }

        match class {
            ValueClass::Object => {
                if depth >= self.options.max_depth {
                    return None;
                }
                let mut candidates: Vec<(&str, &StatsNode, u64)> = node
                    .object_fields
                    .iter()
                    .filter_map(|(name, child)| {
                        let (_, win_count) = child.winning_class(self.options.shred_uuid)?;
                        self.meets_threshold(win_count, parent_non_nulls)
                            .then_some((name.as_str(), child.as_ref(), win_count))
                    })
                    .collect();

                // Allocate the field budget to highest-frequency fields first, breaking ties by name.
                candidates.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(b.0)));

                let mut fields: Vec<Field> = Vec::new();
                for (name, child, _) in candidates {
                    if *remaining_fields == 0 {
                        break;
                    }
                    // Keep the same row/element denominator across nested objects so cascading
                    // optional structs (e.g. 15% * 15% = 2.25%) cannot emit sparse columns.
                    if let Some(child_dt) =
                        self.build_node(child, parent_non_nulls, depth + 1, remaining_fields)
                    {
                        fields.push(Field::new(name, child_dt, true));
                    }
                }
                if fields.is_empty() {
                    return None;
                }
                fields.sort_by(|a, b| a.name().cmp(b.name()));
                Some(DataType::Struct(Fields::from(fields)))
            }
            ValueClass::List => {
                if depth >= self.options.max_depth || node.list_non_null_elements == 0 {
                    return None;
                }
                let elem = node.list_element.as_deref()?;
                let elem_denominator = parent_non_nulls.max(node.list_non_null_elements);
                let elem_dt =
                    self.build_node(elem, elem_denominator, depth + 1, remaining_fields)?;
                Some(DataType::List(Arc::new(Field::new("item", elem_dt, true))))
            }
            _ => {
                let dt = resolve_primitive_class(node, class)?;
                *remaining_fields -= 1;
                Some(dt)
            }
        }
    }
}

fn observe_view(
    node: &mut StatsNode,
    tracked_nodes: &mut usize,
    options: &InferShreddingSchemaOptions,
    view: VariantView<'_, '_>,
    depth: usize,
) -> Result<()> {
    match view.basic_type() {
        VariantBasicType::Object => {
            node.counts[ValueClass::Object as usize] += 1;
            if depth >= options.max_depth {
                return Ok(());
            }
            let obj = view.as_object()?.ok_or_else(|| {
                ArrowError::InvalidArgumentError("Expected Variant object".to_string())
            })?;
            for i in 0..obj.len() {
                let name_bytes = obj.field_name(i)?;
                let name = std::str::from_utf8(name_bytes).map_err(|e| {
                    ArrowError::InvalidArgumentError(format!("Invalid UTF-8 object key: {e}"))
                })?;
                if name.is_empty() {
                    continue;
                }
                let child_view = obj.field(i)?;
                if let Some(child_node) = node.object_fields.get_mut(name) {
                    observe_view(child_node, tracked_nodes, options, child_view, depth + 1)?;
                } else if *tracked_nodes < options.max_tracked_nodes {
                    *tracked_nodes += 1;
                    let mut child_node = Box::new(StatsNode::default());
                    observe_view(
                        &mut child_node,
                        tracked_nodes,
                        options,
                        child_view,
                        depth + 1,
                    )?;
                    node.object_fields.insert(name.to_string(), child_node);
                }
            }
        }
        VariantBasicType::Array => {
            node.counts[ValueClass::List as usize] += 1;
            if depth >= options.max_depth {
                return Ok(());
            }
            let list = view.as_list()?.ok_or_else(|| {
                ArrowError::InvalidArgumentError("Expected Variant list".to_string())
            })?;
            for i in 0..list.len() {
                let Some(elem_view) = list.get(i)? else {
                    continue;
                };
                // Skip Variant::Null elements from non-null element denominator.
                if is_variant_null(elem_view)? {
                    continue;
                }
                node.list_non_null_elements += 1;
                if let Some(elem_node) = node.list_element.as_deref_mut() {
                    observe_view(elem_node, tracked_nodes, options, elem_view, depth + 1)?;
                } else if *tracked_nodes < options.max_tracked_nodes {
                    *tracked_nodes += 1;
                    let mut elem_node = Box::new(StatsNode::default());
                    observe_view(&mut elem_node, tracked_nodes, options, elem_view, depth + 1)?;
                    node.list_element = Some(elem_node);
                }
            }
        }
        VariantBasicType::ShortString | VariantBasicType::Primitive => {
            let variant = view.try_to_variant()?;
            observe_primitive(node, &variant);
        }
    }
    Ok(())
}

fn is_variant_null(view: VariantView<'_, '_>) -> Result<bool> {
    if view.basic_type() != VariantBasicType::Primitive {
        return Ok(false);
    }
    Ok(matches!(view.try_to_variant()?, Variant::Null))
}

fn observe_primitive(node: &mut StatsNode, variant: &Variant<'_, '_>) {
    match variant {
        Variant::Null | Variant::Object(_) | Variant::List(_) => {}
        Variant::BooleanTrue | Variant::BooleanFalse => {
            node.counts[ValueClass::Boolean as usize] += 1;
        }
        Variant::Int8(v) => {
            node.counts[ValueClass::ExactNumeric as usize] += 1;
            node.exact_numeric.observe_int(i64::from(*v));
        }
        Variant::Int16(v) => {
            node.counts[ValueClass::ExactNumeric as usize] += 1;
            node.exact_numeric.observe_int(i64::from(*v));
        }
        Variant::Int32(v) => {
            node.counts[ValueClass::ExactNumeric as usize] += 1;
            node.exact_numeric.observe_int(i64::from(*v));
        }
        Variant::Int64(v) => {
            node.counts[ValueClass::ExactNumeric as usize] += 1;
            node.exact_numeric.observe_int(*v);
        }
        Variant::Decimal4(d) => {
            node.counts[ValueClass::ExactNumeric as usize] += 1;
            node.exact_numeric
                .observe_decimal(i128::from(d.integer()), d.scale());
        }
        Variant::Decimal8(d) => {
            node.counts[ValueClass::ExactNumeric as usize] += 1;
            node.exact_numeric
                .observe_decimal(i128::from(d.integer()), d.scale());
        }
        Variant::Decimal16(d) => {
            node.counts[ValueClass::ExactNumeric as usize] += 1;
            node.exact_numeric.observe_decimal(d.integer(), d.scale());
        }
        Variant::Float(_) => node.counts[ValueClass::Float as usize] += 1,
        Variant::Double(_) => node.counts[ValueClass::Double as usize] += 1,
        Variant::Date(_) => node.counts[ValueClass::Date as usize] += 1,
        Variant::Time(_) => node.counts[ValueClass::Time as usize] += 1,
        Variant::TimestampMicros(_) => node.counts[ValueClass::Timestamp as usize] += 1,
        Variant::TimestampNanos(ts) => {
            node.counts[ValueClass::Timestamp as usize] += 1;
            if ts.nanosecond() % 1_000 != 0 {
                node.timestamp_needs_nanos = true;
            }
        }
        Variant::TimestampNtzMicros(_) => node.counts[ValueClass::TimestampNtz as usize] += 1,
        Variant::TimestampNtzNanos(ts) => {
            node.counts[ValueClass::TimestampNtz as usize] += 1;
            if ts.nanosecond() % 1_000 != 0 {
                node.timestamp_ntz_needs_nanos = true;
            }
        }
        Variant::Binary(_) => node.counts[ValueClass::Binary as usize] += 1,
        Variant::String(_) | Variant::ShortString(_) => {
            node.counts[ValueClass::String as usize] += 1;
        }
        Variant::Uuid(_) => node.counts[ValueClass::Uuid as usize] += 1,
    }
}

fn resolve_primitive_class(node: &StatsNode, class: ValueClass) -> Option<DataType> {
    match class {
        ValueClass::Boolean => Some(DataType::Boolean),
        ValueClass::ExactNumeric => node.exact_numeric.resolved_type(),
        ValueClass::Float => Some(DataType::Float32),
        ValueClass::Double => Some(DataType::Float64),
        ValueClass::Date => Some(DataType::Date32),
        ValueClass::Time => Some(DataType::Time64(TimeUnit::Microsecond)),
        ValueClass::Timestamp => {
            let unit = if node.timestamp_needs_nanos {
                TimeUnit::Nanosecond
            } else {
                TimeUnit::Microsecond
            };
            Some(DataType::Timestamp(unit, Some("UTC".into())))
        }
        ValueClass::TimestampNtz => {
            let unit = if node.timestamp_ntz_needs_nanos {
                TimeUnit::Nanosecond
            } else {
                TimeUnit::Microsecond
            };
            Some(DataType::Timestamp(unit, None))
        }
        ValueClass::Binary => Some(DataType::Binary),
        ValueClass::String => Some(DataType::Utf8),
        ValueClass::Uuid => Some(DataType::FixedSizeBinary(16)),
        ValueClass::Object | ValueClass::List => None,
    }
}

/// Infer a shredding target [`DataType`] from a single [`VariantArray`] using default options.
pub fn infer_shredding_schema(array: &VariantArray) -> Result<Option<DataType>> {
    infer_shredding_schema_with_options(array, &InferShreddingSchemaOptions::default())
}

/// Infer a shredding target [`DataType`] from a single [`VariantArray`] with custom options.
pub fn infer_shredding_schema_with_options(
    array: &VariantArray,
    options: &InferShreddingSchemaOptions,
) -> Result<Option<DataType>> {
    let mut inferrer = ShreddingSchemaInferrer::new(options.clone());
    inferrer.add_batch(array)?;
    Ok(inferrer.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        VariantArrayBuilder, json_to_variant, shred_variant, unshred_variant, variant_to_json,
    };
    use arrow::array::{Array, BinaryViewArray, StringArray, StructArray};
    use arrow::datatypes::Field;
    use chrono::{DateTime, NaiveDate, NaiveDateTime};
    use parquet_variant::{
        EMPTY_VARIANT_METADATA_BYTES, VariantBuilderExt, VariantDecimal4, VariantDecimal8,
        VariantDecimal16,
    };
    use uuid::Uuid;

    fn variants_from_json(rows: &[Option<&str>]) -> VariantArray {
        let input: arrow::array::ArrayRef = Arc::new(StringArray::from(rows.to_vec()));
        json_to_variant(&input).unwrap()
    }

    // Guards: empty and all-null (SQL null or Variant::Null) samples must return None.
    #[test]
    fn empty_and_all_null_samples_return_none() {
        let empty = variants_from_json(&[]);
        assert_eq!(infer_shredding_schema(&empty).unwrap(), None);

        let sql_nulls = variants_from_json(&[None, None, None]);
        assert_eq!(infer_shredding_schema(&sql_nulls).unwrap(), None);

        let variant_nulls = variants_from_json(&[Some("null"), Some("null")]);
        assert_eq!(infer_shredding_schema(&variant_nulls).unwrap(), None);

        let all_null_field = variants_from_json(&[
            Some(r#"{"a": null, "b": "ok"}"#),
            Some(r#"{"a": null, "b": "ok"}"#),
        ]);
        assert_eq!(
            infer_shredding_schema(&all_null_field).unwrap(),
            Some(DataType::Struct(Fields::from(vec![Field::new(
                "b",
                DataType::Utf8,
                true
            )])))
        );
    }

    // Guards: 10% frequency cutoff applies to winning equivalence class, not raw mixed presence.
    #[test]
    fn min_field_ratio_checks_winning_class_count() {
        let mut rows: Vec<Option<String>> = Vec::new();
        // 100 rows total:
        // - `service`: 100 strings (100% -> kept)
        // - `rare`: 9 strings (9% < 10% -> dropped)
        // - `border`: 10 strings (10% == 10% -> kept)
        // - `chaotic`: present in 12 rows (12%), split 3 int / 3 string / 3 bool / 3 object (max 3% < 10% -> dropped)
        for i in 0..100 {
            let mut parts = vec![r#""service": "auth""#.to_string()];
            if i < 9 {
                parts.push(r#""rare": "x""#.to_string());
            }
            if i < 10 {
                parts.push(r#""border": "ok""#.to_string());
            }
            if i < 3 {
                parts.push(r#""chaotic": 1"#.to_string());
            } else if i < 6 {
                parts.push(r#""chaotic": "s""#.to_string());
            } else if i < 9 {
                parts.push(r#""chaotic": true"#.to_string());
            } else if i < 12 {
                parts.push(r#""chaotic": {"k": 1}"#.to_string());
            }
            rows.push(Some(format!("{{{}}}", parts.join(","))));
        }
        let refs: Vec<Option<&str>> = rows.iter().map(|s| s.as_deref()).collect();
        let variants = variants_from_json(&refs);

        let inferred = infer_shredding_schema(&variants).unwrap().unwrap();
        assert_eq!(
            inferred,
            DataType::Struct(Fields::from(vec![
                Field::new("border", DataType::Utf8, true),
                Field::new("service", DataType::Utf8, true),
            ]))
        );
    }

    // Guards: equivalence-class grouping prevents Int8 and Int64 from splitting votes against String.
    #[test]
    fn exact_numeric_class_groups_int_widths_and_decimals() {
        let mut builder = VariantArrayBuilder::new(13);
        // 4 Int8 + 4 Int64 = 8 ExactNumeric vs 5 String -> ExactNumeric wins as Int64
        for i in 0..4i8 {
            let mut obj = builder.new_object();
            obj.insert("v", i);
            obj.finish();
        }
        for _ in 0..4 {
            let mut obj = builder.new_object();
            obj.insert("v", i64::from(i32::MAX) + 10);
            obj.finish();
        }
        for _ in 0..5 {
            let mut obj = builder.new_object();
            obj.insert("v", "text");
            obj.finish();
        }
        let variants = builder.build();
        let inferred = infer_shredding_schema(&variants).unwrap().unwrap();
        assert_eq!(
            inferred,
            DataType::Struct(Fields::from(vec![Field::new("v", DataType::Int64, true)]))
        );
    }

    // Guards: Int8/Int16 widen to Int32; integers + decimals widen to full-container Decimal32/64/128; >38 stays unshredded.
    #[test]
    fn integer_and_decimal_promotion_rules() {
        // Int8 + Int16 -> Int32 (never Int8/Int16)
        let mut b1 = VariantArrayBuilder::new(2);
        b1.append_variant(Variant::Int8(5));
        b1.append_variant(Variant::Int16(500));
        assert_eq!(
            infer_shredding_schema(&b1.build()).unwrap(),
            Some(DataType::Int32)
        );

        // Int32 + Decimal4(12.34) -> Decimal32(9, 2), and shred_variant shreds both cleanly
        let mut b2 = VariantArrayBuilder::new(2);
        b2.append_variant(Variant::Int32(42));
        b2.append_variant(Variant::Decimal4(
            VariantDecimal4::try_new(1234, 2).unwrap(),
        ));
        let b2_arr = b2.build();
        let b2_schema = infer_shredding_schema(&b2_arr).unwrap().unwrap();
        assert_eq!(b2_schema, DataType::Decimal32(9, 2));
        let b2_shredded = shred_variant(&b2_arr, &b2_schema).unwrap();
        assert_eq!(b2_shredded.typed_value_column().unwrap().null_count(), 0);

        // Decimal8(scale=4) + i64(10^10) -> required precision 11 + 4 = 15 -> Decimal64(18, 4)
        let mut b3 = VariantArrayBuilder::new(2);
        b3.append_variant(Variant::Int64(10_000_000_000));
        b3.append_variant(Variant::Decimal8(
            VariantDecimal8::try_new(12_345, 4).unwrap(),
        ));
        assert_eq!(
            infer_shredding_schema(&b3.build()).unwrap(),
            Some(DataType::Decimal64(18, 4))
        );

        // Decimal16(10^37, scale=0) + Decimal4(1, scale=1) -> precision 39 > 38 -> unshredded None
        let mut b4 = VariantArrayBuilder::new(2);
        b4.append_variant(Variant::Decimal16(
            VariantDecimal16::try_new(10_i128.pow(37), 0).unwrap(),
        ));
        b4.append_variant(Variant::Decimal4(VariantDecimal4::try_new(1, 1).unwrap()));
        assert_eq!(infer_shredding_schema(&b4.build()).unwrap(), None);
    }

    // Guards: Timestamp and TimestampNtz stay in microsecond unless a sampled value has sub-microsecond nanos.
    #[test]
    fn timestamp_micros_vs_nanos_and_uuid_option() {
        let ts_micro = DateTime::from_timestamp(1_700_000_000, 123_000).unwrap();
        let ts_nano = DateTime::from_timestamp(1_700_000_000, 123_456).unwrap();
        let ntz_micro = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2026, 1, 1).unwrap(),
            chrono::NaiveTime::from_hms_micro_opt(12, 0, 0, 500).unwrap(),
        );
        let uuid = Uuid::nil();

        let mut b = VariantArrayBuilder::new(2);
        {
            let mut obj = b.new_object();
            obj.insert("ts_u", Variant::TimestampNanos(ts_micro));
            obj.insert("ts_n", Variant::TimestampNanos(ts_nano));
            obj.insert("ntz", Variant::TimestampNtzMicros(ntz_micro));
            obj.insert("id", Variant::Uuid(uuid));
            obj.finish();
        }
        let variants = b.build();

        // Default: UUID off, ts_u stays Microsecond despite Variant::TimestampNanos encoding
        let default_schema = infer_shredding_schema(&variants).unwrap().unwrap();
        assert_eq!(
            default_schema,
            DataType::Struct(Fields::from(vec![
                Field::new(
                    "ntz",
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                    true
                ),
                Field::new(
                    "ts_n",
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                    true
                ),
                Field::new(
                    "ts_u",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    true
                ),
            ]))
        );

        // With shred_uuid = true: UUID included as FixedSizeBinary(16)
        let opts = InferShreddingSchemaOptions::default().with_shred_uuid(true);
        let uuid_schema = infer_shredding_schema_with_options(&variants, &opts)
            .unwrap()
            .unwrap();
        assert_eq!(
            uuid_schema,
            DataType::Struct(Fields::from(vec![
                Field::new("id", DataType::FixedSizeBinary(16), true),
                Field::new(
                    "ntz",
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                    true
                ),
                Field::new(
                    "ts_n",
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                    true
                ),
                Field::new(
                    "ts_u",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    true
                ),
            ]))
        );
    }

    // Guards: max_fields prioritizes highest-frequency fields, max_depth stops deep shredding, max_tracked_nodes bounds memory.
    #[test]
    fn width_depth_and_tracked_node_limits() {
        let variants = variants_from_json(&[
            Some(r#"{"a": 1, "b": 2, "c": 3, "nested": {"deep": {"x": 1}}}"#),
            Some(r#"{"a": 1, "b": 2}"#),
            Some(r#"{"a": 1}"#),
        ]);

        // max_fields = 2 keeps top-2 most frequent (`a` and `b`)
        let opts_width = InferShreddingSchemaOptions::default().with_max_fields(2);
        assert_eq!(
            infer_shredding_schema_with_options(&variants, &opts_width).unwrap(),
            Some(DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Int32, true),
            ])))
        );

        // max_depth = 1 shreds root scalars only; `nested` is at depth 1 so its children are not shredded
        let opts_depth = InferShreddingSchemaOptions::default().with_max_depth(1);
        assert_eq!(
            infer_shredding_schema_with_options(&variants, &opts_depth).unwrap(),
            Some(DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Int32, true),
                Field::new("c", DataType::Int32, true),
            ])))
        );

        // max_tracked_nodes = 2 (root + 1 field) caps tracking without erroring
        let opts_mem = InferShreddingSchemaOptions::default().with_max_tracked_nodes(2);
        let schema = infer_shredding_schema_with_options(&variants, &opts_mem)
            .unwrap()
            .unwrap();
        let DataType::Struct(fields) = schema else {
            panic!("expected struct");
        };
        assert_eq!(fields.len(), 1);
    }

    // Guards: empty keys are skipped, nested lists of structs infer cleanly, and inferred schemas round-trip through shred_variant + unshred_variant.
    #[test]
    fn nested_lists_empty_keys_and_shred_round_trip() {
        let variants = variants_from_json(&[
            Some(
                r#"{"": 1, "service": "auth", "status": 200, "items": [{"id": 1, "score": 1.5}]}"#,
            ),
            Some(r#"{"service": "pay", "status": 500, "items": [{"id": 2, "score": 2.0}]}"#),
            Some(r#"{"service": "auth", "status": "timeout", "extra": true}"#),
        ]);

        let target = infer_shredding_schema(&variants).unwrap().unwrap();
        let shredded = shred_variant(&variants, &target).unwrap();
        let unshredded = unshred_variant(&shredded).unwrap();

        // Logical values (and untouched empty key / residual fields) match through JSON round-trip,
        // even when Int8/Int16 were widened to Int32 during shredding.
        let orig_ref: arrow::array::ArrayRef = Arc::new(variants.clone().into_inner());
        let rt_ref: arrow::array::ArrayRef = Arc::new(unshredded.into_inner());
        assert_eq!(
            variant_to_json(&orig_ref).unwrap(),
            variant_to_json(&rt_ref).unwrap()
        );
    }

    // Guards: streaming multi-batch add_batch matches single concatenated batch and is deterministic across row permutations.
    #[test]
    fn streaming_multi_batch_and_determinism() {
        let b1 =
            variants_from_json(&[Some(r#"{"b": 1, "a": "x"}"#), Some(r#"{"b": 2, "a": "y"}"#)]);
        let b2 = variants_from_json(&[
            Some(r#"{"b": 3, "a": "z", "c": 10}"#),
            Some(r#"{"b": 4, "a": "w", "c": 20}"#),
        ]);
        let combined = variants_from_json(&[
            Some(r#"{"b": 4, "a": "w", "c": 20}"#),
            Some(r#"{"b": 1, "a": "x"}"#),
            Some(r#"{"b": 3, "a": "z", "c": 10}"#),
            Some(r#"{"b": 2, "a": "y"}"#),
        ]);

        let mut inf = ShreddingSchemaInferrer::new(InferShreddingSchemaOptions::default());
        inf.add_batch(&b1).unwrap();
        inf.add_batch(&b2).unwrap();

        assert_eq!(inf.finish(), infer_shredding_schema(&combined).unwrap());
    }

    // Guards: already-shredded input, invalid options, and malformed Variant bytes return Err instead of panicking.
    #[test]
    fn rejects_invalid_options_shredded_input_and_malformed_bytes() {
        assert!(
            InferShreddingSchemaOptions::default()
                .with_min_field_ratio(-0.1)
                .is_err()
        );
        assert!(
            InferShreddingSchemaOptions::default()
                .with_min_field_ratio(1.1)
                .is_err()
        );
        assert!(
            InferShreddingSchemaOptions::default()
                .with_min_field_ratio(f64::NAN)
                .is_err()
        );

        let variants = variants_from_json(&[Some(r#"{"a": 1}"#)]);
        let target = infer_shredding_schema(&variants).unwrap().unwrap();
        let shredded = shred_variant(&variants, &target).unwrap();
        assert!(infer_shredding_schema(&shredded).is_err());

        // Corrupt object header claiming 200 fields in a 2-byte buffer must return Err, never panic.
        let metadata = Arc::new(BinaryViewArray::from_iter_values([
            EMPTY_VARIANT_METADATA_BYTES,
        ]));
        let corrupt_value = Arc::new(BinaryViewArray::from_iter_values([&[0x02u8, 200u8][..]]));
        let struct_array = StructArray::try_new(
            Fields::from(vec![
                Field::new("metadata", DataType::BinaryView, false),
                Field::new("value", DataType::BinaryView, true),
            ]),
            vec![metadata, corrupt_value],
            None,
        )
        .unwrap();
        let corrupt = VariantArray::try_new(&struct_array).unwrap();
        assert!(infer_shredding_schema(&corrupt).is_err());

        // A rejected batch containing a valid prefix before a malformed row must leave inferrer
        // state completely untouched.
        let mut inf = ShreddingSchemaInferrer::new(InferShreddingSchemaOptions::default());
        let good = variants_from_json(&[Some(r#"{"ok": 1}"#)]);
        inf.add_batch(&good).unwrap();
        let before = inf.finish();

        let good_meta = binary_array_value(good.metadata_column().as_ref(), 0).unwrap();
        let good_val = binary_array_value(good.value_column().as_ref(), 0).unwrap();
        let mixed_meta = Arc::new(BinaryViewArray::from_iter_values([
            good_meta,
            EMPTY_VARIANT_METADATA_BYTES,
        ]));
        let mixed_val = Arc::new(BinaryViewArray::from_iter_values([
            good_val,
            &[0x02u8, 200u8][..],
        ]));
        let mixed_struct = StructArray::try_new(
            Fields::from(vec![
                Field::new("metadata", DataType::BinaryView, false),
                Field::new("value", DataType::BinaryView, true),
            ]),
            vec![mixed_meta, mixed_val],
            None,
        )
        .unwrap();
        let bad_batch = VariantArray::try_new(&mixed_struct).unwrap();
        assert!(inf.add_batch(&bad_batch).is_err());
        assert_eq!(inf.finish(), before);
        assert_eq!(inf.root.non_null_count(), 1);
    }

    // Guards: infer -> shred -> variant_get preserves mixed-type residual values (e.g. Int inside Utf8-shredded field).
    #[test]
    fn mixed_type_shredded_field_extracts_residual_via_variant_get() {
        let variants = variants_from_json(&[
            Some(r#"{"x": "a"}"#),
            Some(r#"{"x": "b"}"#),
            Some(r#"{"x": 7}"#),
        ]);
        let target = infer_shredding_schema(&variants).unwrap().unwrap();
        assert_eq!(
            target,
            DataType::Struct(Fields::from(vec![Field::new("x", DataType::Utf8, true)]))
        );
        let shredded = shred_variant(&variants, &target).unwrap();
        let shredded_ref: arrow::array::ArrayRef = Arc::new(shredded.into_inner());
        let opts = crate::GetOptions::new_with_path(
            parquet_variant::VariantPath::try_from("$.x").unwrap(),
        )
        .with_as_type(Some(Arc::new(Field::new("x", DataType::Int64, true))));
        let extracted = crate::variant_get(&shredded_ref, opts).unwrap();
        let ints = extracted
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        assert!(ints.is_null(0));
        assert!(ints.is_null(1));
        assert_eq!(ints.value(2), 7);
    }

    // Guards: cascading optional nested objects (15% of 15% = 2.25% overall) do not bypass the 10% floor.
    #[test]
    fn cascading_optional_nested_objects_respect_root_threshold() {
        let mut rows: Vec<Option<String>> = Vec::with_capacity(100);
        for i in 0..100 {
            if i < 3 {
                rows.push(Some(
                    r#"{"keep": 1, "outer": {"common": 1, "inner": {"leaf": 1}}}"#.to_string(),
                ));
            } else if i < 15 {
                rows.push(Some(r#"{"keep": 1, "outer": {"common": 1}}"#.to_string()));
            } else {
                rows.push(Some(r#"{"keep": 1}"#.to_string()));
            }
        }
        let refs: Vec<Option<&str>> = rows.iter().map(|s| s.as_deref()).collect();
        let variants = variants_from_json(&refs);

        let inferred = infer_shredding_schema(&variants).unwrap().unwrap();
        assert_eq!(
            inferred,
            DataType::Struct(Fields::from(vec![
                Field::new("keep", DataType::Int32, true),
                Field::new(
                    "outer",
                    DataType::Struct(Fields::from(vec![Field::new(
                        "common",
                        DataType::Int32,
                        true
                    )])),
                    true,
                ),
            ]))
        );
    }

    // Guards: sliced VariantArray respects offset/length and equal-count class ties resolve deterministically.
    #[test]
    fn sliced_array_and_deterministic_class_tie_break() {
        let full = variants_from_json(&[
            Some(r#"{"only_head": 1}"#),
            Some(r#"{"x": 1}"#),
            Some(r#"{"x": "two"}"#),
        ]);
        let sliced = full.slice(1, 2);
        let reversed = variants_from_json(&[Some(r#"{"x": "two"}"#), Some(r#"{"x": 1}"#)]);

        let s1 = infer_shredding_schema(&sliced).unwrap().unwrap();
        let s2 = infer_shredding_schema(&reversed).unwrap().unwrap();
        assert_eq!(s1, s2);
        assert_eq!(
            s1,
            DataType::Struct(Fields::from(vec![Field::new("x", DataType::Utf8, true)]))
        );
    }
}
