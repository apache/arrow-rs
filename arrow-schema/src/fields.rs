// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::ops::Deref;
use std::sync::Arc;

use crate::{ArrowError, DataType, Field, FieldRef};

/// A cheaply cloneable, owned slice of [`FieldRef`]
///
/// Similar to `Arc<Vec<FieldRef>>` or `Arc<[FieldRef]>`
///
/// Can be constructed in a number of ways
///
/// ```
/// # use std::sync::Arc;
/// # use arrow_schema::{DataType, Field, Fields, SchemaBuilder};
/// // Can be constructed from Vec<Field>
/// Fields::from(vec![Field::new("a", DataType::Boolean, false)]);
/// // Can be constructed from Vec<FieldRef>
/// Fields::from(vec![Arc::new(Field::new("a", DataType::Boolean, false))]);
/// // Can be constructed from an iterator of Field
/// std::iter::once(Field::new("a", DataType::Boolean, false)).collect::<Fields>();
/// // Can be constructed from an iterator of FieldRef
/// std::iter::once(Arc::new(Field::new("a", DataType::Boolean, false))).collect::<Fields>();
/// ```
///
/// See [`SchemaBuilder`] for mutating or updating [`Fields`]
///
/// ```
/// # use arrow_schema::{DataType, Field, SchemaBuilder};
/// let mut builder = SchemaBuilder::new();
/// builder.push(Field::new("a", DataType::Boolean, false));
/// builder.push(Field::new("b", DataType::Boolean, false));
/// let fields = builder.finish().fields;
///
/// let mut builder = SchemaBuilder::from(&fields);
/// builder.remove(0);
/// let new = builder.finish().fields;
/// ```
///
/// [`SchemaBuilder`]: crate::SchemaBuilder
#[derive(Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct Fields(Arc<[FieldRef]>);

impl std::fmt::Debug for Fields {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.as_ref().fmt(f)
    }
}

impl Fields {
    /// Returns a new empty [`Fields`]
    pub fn empty() -> Self {
        Self(Arc::new([]))
    }

    /// Return size of this instance in bytes.
    pub fn size(&self) -> usize {
        self.iter()
            .map(|field| field.size() + std::mem::size_of::<FieldRef>())
            .sum()
    }

    /// Searches for a field by name, returning it along with its index if found
    pub fn find(&self, name: &str) -> Option<(usize, &FieldRef)> {
        self.0.iter().enumerate().find(|(_, b)| b.name() == name)
    }

    /// Check to see if `self` is a superset of `other`
    ///
    /// In particular returns true if both have the same number of fields, and [`Field::contains`]
    /// for each field across self and other
    ///
    /// In other words, any record that conforms to `other` should also conform to `self`
    pub fn contains(&self, other: &Fields) -> bool {
        if Arc::ptr_eq(&self.0, &other.0) {
            return true;
        }
        self.len() == other.len()
            && self
                .iter()
                .zip(other.iter())
                .all(|(a, b)| Arc::ptr_eq(a, b) || a.contains(b))
    }

    /// Returns a copy of this [`Fields`] containing only those [`FieldRef`] passing a predicate
    ///
    /// Performs a depth-first scan of [`Fields`] invoking `filter` for each [`FieldRef`]
    /// containing no child [`FieldRef`], a leaf field, along with a count of the number
    /// of such leaves encountered so far. Only [`FieldRef`] for which `filter`
    /// returned `true` will be included in the result.
    ///
    /// This can therefore be used to select a subset of fields from nested types
    /// such as [`DataType::Struct`] or [`DataType::List`].
    /// A [`DataType::Map`] is excluded if filtering removes its key or value field.
    ///
    /// ```
    /// # use arrow_schema::{DataType, Field, Fields};
    /// let fields = Fields::from(vec![
    ///     Field::new("a", DataType::Int32, true), // Leaf 0
    ///     Field::new("b", DataType::Struct(Fields::from(vec![
    ///         Field::new("c", DataType::Float32, false), // Leaf 1
    ///         Field::new("d", DataType::Float64, false), // Leaf 2
    ///         Field::new("e", DataType::Struct(Fields::from(vec![
    ///             Field::new("f", DataType::Int32, false),   // Leaf 3
    ///             Field::new("g", DataType::Float16, false), // Leaf 4
    ///         ])), true),
    ///     ])), false)
    /// ]);
    /// let filtered = fields.filter_leaves(|idx, _| [0, 2, 3, 4].contains(&idx));
    /// let expected = Fields::from(vec![
    ///     Field::new("a", DataType::Int32, true),
    ///     Field::new("b", DataType::Struct(Fields::from(vec![
    ///         Field::new("d", DataType::Float64, false),
    ///         Field::new("e", DataType::Struct(Fields::from(vec![
    ///             Field::new("f", DataType::Int32, false),
    ///             Field::new("g", DataType::Float16, false),
    ///         ])), true),
    ///     ])), false)
    /// ]);
    /// assert_eq!(filtered, expected);
    /// ```
    pub fn filter_leaves<F: FnMut(usize, &FieldRef) -> bool>(&self, mut filter: F) -> Self {
        self.try_filter_leaves(|idx, field| Ok(filter(idx, field)))
            .unwrap()
    }

    /// Returns a copy of this [`Fields`] containing only those [`FieldRef`] passing a predicate
    /// or an error if the predicate fails.
    ///
    /// See [`Fields::filter_leaves`] for more information.
    pub fn try_filter_leaves<F: FnMut(usize, &FieldRef) -> Result<bool, ArrowError>>(
        &self,
        mut filter: F,
    ) -> Result<Self, ArrowError> {
        fn filter_field<F: FnMut(&FieldRef) -> Result<bool, ArrowError>>(
            f: &FieldRef,
            filter: &mut F,
        ) -> Result<Option<FieldRef>, ArrowError> {
            use DataType::*;

            let v = match f.data_type() {
                Dictionary(_, v) => v.as_ref(),       // Key must be integer
                RunEndEncoded(_, v) => v.data_type(), // Run-ends must be integer
                d => d,
            };
            let d = match v {
                List(child) => {
                    let fields = filter_field(child, filter)?;
                    if let Some(fields) = fields {
                        List(fields)
                    } else {
                        return Ok(None);
                    }
                }
                LargeList(child) => {
                    let fields = filter_field(child, filter)?;
                    if let Some(fields) = fields {
                        LargeList(fields)
                    } else {
                        return Ok(None);
                    }
                }
                ListView(child) => {
                    let fields = filter_field(child, filter)?;
                    if let Some(fields) = fields {
                        ListView(fields)
                    } else {
                        return Ok(None);
                    }
                }
                LargeListView(child) => {
                    let fields = filter_field(child, filter)?;
                    if let Some(fields) = fields {
                        LargeListView(fields)
                    } else {
                        return Ok(None);
                    }
                }
                Map(child, ordered) => {
                    let Some(child) = filter_field(child, filter)? else {
                        return Ok(None);
                    };
                    if !matches!(child.data_type(), Struct(fields) if fields.len() == 2) {
                        return Ok(None);
                    }
                    Map(child, *ordered)
                }
                FixedSizeList(child, size) => {
                    let fields = filter_field(child, filter)?;
                    if let Some(fields) = fields {
                        FixedSizeList(fields, *size)
                    } else {
                        return Ok(None);
                    }
                }
                Struct(fields) => {
                    let filtered: Result<Vec<_>, _> =
                        fields.iter().map(|f| filter_field(f, filter)).collect();
                    let filtered: Fields = filtered?.iter().filter_map(|f| f.clone()).collect();

                    if filtered.is_empty() {
                        return Ok(None);
                    }

                    Struct(filtered)
                }
                Union(fields, mode) => {
                    let filtered: Result<Vec<_>, _> = fields
                        .iter()
                        .map(|(id, f)| filter_field(f, filter).map(|f| f.map(|f| (id, f))))
                        .collect();
                    let filtered: UnionFields =
                        filtered?.iter().filter_map(|f| f.clone()).collect();

                    if filtered.is_empty() {
                        return Ok(None);
                    }

                    Union(filtered, *mode)
                }
                _ => {
                    let filtered = filter(f)?;
                    return Ok(filtered.then(|| f.clone()));
                }
            };
            let d = match f.data_type() {
                Dictionary(k, _) => Dictionary(k.clone(), Box::new(d)),
                RunEndEncoded(v, f) => {
                    RunEndEncoded(v.clone(), Arc::new(f.as_ref().clone().with_data_type(d)))
                }
                _ => d,
            };
            Ok(Some(Arc::new(f.as_ref().clone().with_data_type(d))))
        }

        let mut leaf_idx = 0;
        let mut filter = |f: &FieldRef| {
            let t = filter(leaf_idx, f)?;
            leaf_idx += 1;
            Ok(t)
        };

        let filtered: Result<Vec<_>, _> = self
            .0
            .iter()
            .map(|f| filter_field(f, &mut filter))
            .collect();
        let filtered = filtered?.iter().filter_map(|f| f.clone()).collect();
        Ok(filtered)
    }
}

impl Default for Fields {
    fn default() -> Self {
        Self::empty()
    }
}

impl FromIterator<Field> for Fields {
    fn from_iter<T: IntoIterator<Item = Field>>(iter: T) -> Self {
        iter.into_iter().map(Arc::new).collect()
    }
}

impl FromIterator<FieldRef> for Fields {
    fn from_iter<T: IntoIterator<Item = FieldRef>>(iter: T) -> Self {
        Self(iter.into_iter().collect())
    }
}

impl From<Vec<Field>> for Fields {
    fn from(value: Vec<Field>) -> Self {
        value.into_iter().collect()
    }
}

impl From<Vec<FieldRef>> for Fields {
    fn from(value: Vec<FieldRef>) -> Self {
        Self(value.into())
    }
}

impl From<&[FieldRef]> for Fields {
    fn from(value: &[FieldRef]) -> Self {
        Self(value.into())
    }
}

impl<const N: usize> From<[FieldRef; N]> for Fields {
    fn from(value: [FieldRef; N]) -> Self {
        Self(Arc::new(value))
    }
}

impl Deref for Fields {
    type Target = [FieldRef];

    fn deref(&self) -> &Self::Target {
        self.0.as_ref()
    }
}

impl<'a> IntoIterator for &'a Fields {
    type Item = &'a FieldRef;
    type IntoIter = std::slice::Iter<'a, FieldRef>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

/// A cheaply cloneable, owned collection of [`FieldRef`] and their corresponding
/// type ids.
///
/// Invariants:
/// - All type ids are unique
/// - All type ids are non-negative
#[derive(Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct UnionFields(Arc<[(i8, FieldRef)]>);

fn union_fields_sorted(fields: &UnionFields) -> Vec<&(i8, FieldRef)> {
    let mut items: Vec<_> = fields.0.iter().collect();
    // Type ids are unique, so this is a canonical order for equality.
    items.sort_by_key(|entry| entry.0);
    items
}

impl PartialEq for UnionFields {
    fn eq(&self, other: &Self) -> bool {
        union_fields_sorted(self) == union_fields_sorted(other)
    }
}

impl Eq for UnionFields {}

impl PartialOrd for UnionFields {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for UnionFields {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        union_fields_sorted(self).cmp(&union_fields_sorted(other))
    }
}

impl std::hash::Hash for UnionFields {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        union_fields_sorted(self).hash(state);
    }
}

// Manual implementation to enforce invariants per docstring above
#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for UnionFields {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let entries = Vec::<(i8, FieldRef)>::deserialize(deserializer)?;
        let (type_ids, fields): (Vec<i8>, Vec<FieldRef>) = entries.into_iter().unzip();
        Self::try_new(type_ids, fields).map_err(serde::de::Error::custom)
    }
}

impl std::fmt::Debug for UnionFields {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.as_ref().fmt(f)
    }
}

/// Allows direct indexing into [`UnionFields`] to access fields by position.
///
/// # Panics
///
/// Panics if the index is out of bounds. Note that [`UnionFields`] supports
/// a maximum of 128 fields, as type IDs are represented as `i8` values.
///
/// For a non-panicking alternative, use [`UnionFields::get`].
impl std::ops::Index<usize> for UnionFields {
    type Output = (i8, FieldRef);

    fn index(&self, index: usize) -> &Self::Output {
        &self.0[index]
    }
}

impl UnionFields {
    /// Create a new [`UnionFields`] with no fields
    pub fn empty() -> Self {
        Self(Arc::from([]))
    }

    /// Create a new [`UnionFields`] from a [`Fields`] and array of type_ids
    ///
    /// See <https://arrow.apache.org/docs/format/Columnar.html#union-layout>
    ///
    /// # Errors
    ///
    /// This function returns an error if:
    /// - Iterators are not the same length
    /// - Any type_id appears more than once (duplicate type ids)
    /// - There is a negative type_id
    ///
    /// # Examples
    ///
    /// ```
    /// use arrow_schema::{DataType, Field, UnionFields};
    /// // Create a new UnionFields with type id mapping
    /// // 1 -> DataType::UInt8
    /// // 3 -> DataType::Utf8
    /// let result = UnionFields::try_new(
    ///     vec![1, 3],
    ///     vec![
    ///         Field::new("field1", DataType::UInt8, false),
    ///         Field::new("field3", DataType::Utf8, false),
    ///     ],
    /// );
    /// assert!(result.is_ok());
    ///
    /// // This will fail due to duplicate type ids
    /// let result = UnionFields::try_new(
    ///     vec![1, 1],
    ///     vec![
    ///         Field::new("field1", DataType::UInt8, false),
    ///         Field::new("field2", DataType::Utf8, false),
    ///     ],
    /// );
    /// assert!(result.is_err());
    /// ```
    pub fn try_new<F, T>(type_ids: T, fields: F) -> Result<Self, ArrowError>
    where
        F: IntoIterator,
        F::Item: Into<FieldRef>,
        T: IntoIterator<Item = i8>,
    {
        let mut type_ids_iter = type_ids.into_iter();
        let mut fields_iter = fields.into_iter().map(Into::into);

        let mut seen_type_ids = 0u128;

        let mut out = Vec::new();

        loop {
            match (type_ids_iter.next(), fields_iter.next()) {
                (None, None) => return Ok(Self(out.into())),
                (Some(type_id), Some(field)) => {
                    // check type id is non-negative
                    if type_id < 0 {
                        return Err(ArrowError::InvalidArgumentError(format!(
                            "type ids must be non-negative: {type_id}"
                        )));
                    }

                    // check type id uniqueness
                    let mask = 1_u128 << type_id;
                    if (seen_type_ids & mask) != 0 {
                        return Err(ArrowError::InvalidArgumentError(format!(
                            "duplicate type id: {type_id}"
                        )));
                    }

                    seen_type_ids |= mask;

                    out.push((type_id, field));
                }
                (None, Some(_)) => {
                    return Err(ArrowError::InvalidArgumentError(
                        "fields iterator has more elements than type_ids iterator".to_string(),
                    ));
                }
                (Some(_), None) => {
                    return Err(ArrowError::InvalidArgumentError(
                        "type_ids iterator has more elements than fields iterator".to_string(),
                    ));
                }
            }
        }
    }

    /// Create a new [`UnionFields`] from a collection of fields with automatically
    /// assigned type IDs starting from 0.
    ///
    /// The type IDs are assigned in increasing order: 0, 1, 2, 3, etc.
    ///
    /// See <https://arrow.apache.org/docs/format/Columnar.html#union-layout>
    ///
    /// # Panics
    ///
    /// Panics if the number of fields exceeds 127 (the maximum value for i8 type IDs).
    ///
    /// If you want to avoid panics, use [`UnionFields::try_from_fields`] instead, which
    /// returns a `Result`.
    ///
    /// # Examples
    ///
    /// ```
    /// use arrow_schema::{DataType, Field, UnionFields};
    /// // Create a new UnionFields with automatic type id assignment
    /// // 0 -> DataType::UInt8
    /// // 1 -> DataType::Utf8
    /// let union_fields = UnionFields::from_fields(vec![
    ///     Field::new("field1", DataType::UInt8, false),
    ///     Field::new("field2", DataType::Utf8, false),
    /// ]);
    /// assert_eq!(union_fields.len(), 2);
    /// ```
    pub fn from_fields<F>(fields: F) -> Self
    where
        F: IntoIterator,
        F::Item: Into<FieldRef>,
    {
        fields
            .into_iter()
            .enumerate()
            .map(|(i, field)| {
                let id = i8::try_from(i).expect("UnionFields cannot contain more than 128 fields");

                (id, field.into())
            })
            .collect()
    }

    /// Create a new [`UnionFields`] from a collection of fields with automatically
    /// assigned type IDs starting from 0.
    ///
    /// The type IDs are assigned in increasing order: 0, 1, 2, 3, etc.
    ///
    /// This is the non-panicking version of [`UnionFields::from_fields`].
    ///
    /// See <https://arrow.apache.org/docs/format/Columnar.html#union-layout>
    ///
    /// # Errors
    ///
    /// Returns an error if the number of fields exceeds 127 (the maximum value for i8 type IDs).
    ///
    /// # Examples
    ///
    /// ```
    /// use arrow_schema::{DataType, Field, UnionFields};
    /// // Create a new UnionFields with automatic type id assignment
    /// // 0 -> DataType::UInt8
    /// // 1 -> DataType::Utf8
    /// let result = UnionFields::try_from_fields(vec![
    ///     Field::new("field1", DataType::UInt8, false),
    ///     Field::new("field2", DataType::Utf8, false),
    /// ]);
    /// assert!(result.is_ok());
    /// assert_eq!(result.unwrap().len(), 2);
    ///
    /// // This will fail with too many fields
    /// let many_fields: Vec<_> = (0..200)
    ///     .map(|i| Field::new(format!("field{}", i), DataType::Int32, false))
    ///     .collect();
    /// let result = UnionFields::try_from_fields(many_fields);
    /// assert!(result.is_err());
    /// ```
    pub fn try_from_fields<F>(fields: F) -> Result<Self, ArrowError>
    where
        F: IntoIterator,
        F::Item: Into<FieldRef>,
    {
        let mut out = Vec::with_capacity(i8::MAX as usize + 1);

        for (i, field) in fields.into_iter().enumerate() {
            let id = i8::try_from(i).map_err(|_| {
                ArrowError::InvalidArgumentError(
                    "UnionFields cannot contain more than 128 fields".into(),
                )
            })?;

            out.push((id, field.into()));
        }

        Ok(Self(out.into()))
    }

    /// Return size of this instance in bytes.
    pub fn size(&self) -> usize {
        self.iter()
            .map(|(_, field)| field.size() + std::mem::size_of::<(i8, FieldRef)>())
            .sum()
    }

    /// Returns the number of fields in this [`UnionFields`]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns `true` if this is empty
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns an iterator over the fields and type ids in this [`UnionFields`]
    pub fn iter(&self) -> impl Iterator<Item = (i8, &FieldRef)> + '_ {
        self.0.iter().map(|(id, f)| (*id, f))
    }

    /// Returns a reference to the field at the given index, or `None` if out of bounds.
    ///
    /// This is a safe alternative to direct indexing via `[]`.
    ///
    /// # Example
    ///
    /// ```
    /// use arrow_schema::{DataType, Field, UnionFields};
    ///
    /// let fields = UnionFields::try_new(
    ///     vec![1, 3],
    ///     vec![
    ///         Field::new("field1", DataType::UInt8, false),
    ///         Field::new("field3", DataType::Utf8, false),
    ///     ],
    /// ).unwrap();
    ///
    /// assert!(fields.get(0).is_some());
    /// assert!(fields.get(1).is_some());
    /// assert!(fields.get(2).is_none());
    /// ```
    pub fn get(&self, index: usize) -> Option<&(i8, FieldRef)> {
        self.0.get(index)
    }

    /// Searches for a field by its type id, returning the type id and field reference if found.
    /// Returns `None` if no field with the given type id exists.
    pub fn find_by_type_id(&self, type_id: i8) -> Option<(i8, &FieldRef)> {
        self.iter().find(|&(i, _)| i == type_id)
    }

    /// Searches for a field by value equality, returning its type id and reference if found.
    /// Returns `None` if no matching field exists in this [`UnionFields`].
    pub fn find_by_field(&self, field: &Field) -> Option<(i8, &FieldRef)> {
        self.iter().find(|&(_, f)| f.as_ref() == field)
    }

    /// Merge this field into self if it is compatible.
    ///
    /// See [`Field::try_merge`]
    pub(crate) fn try_merge(&mut self, other: &Self) -> Result<(), ArrowError> {
        let mut output: Vec<_> = self.iter().map(|(id, f)| (id, f.clone())).collect();
        for (field_type_id, from_field) in other.iter() {
            let mut is_new_field = true;
            for (self_type_id, self_field) in &mut output {
                if from_field == self_field {
                    // If the nested fields in two unions are the same, they must have same
                    // type id.
                    if *self_type_id != field_type_id {
                        return Err(ArrowError::SchemaError(format!(
                            "Fail to merge schema field '{}' because the self_type_id = {} does not equal field_type_id = {}",
                            self_field.name(),
                            self_type_id,
                            field_type_id
                        )));
                    }

                    is_new_field = false;
                    break;
                }
            }

            if is_new_field {
                if let Some((_, self_field)) = output.iter().find(|(id, _)| *id == field_type_id) {
                    return Err(ArrowError::SchemaError(format!(
                        "Fail to merge schema field '{}' because type id {} is already used by field '{}'",
                        from_field.name(),
                        field_type_id,
                        self_field.name()
                    )));
                }
                output.push((field_type_id, from_field.clone()))
            }
        }
        *self = Self(output.into());
        Ok(())
    }
}

impl FromIterator<(i8, FieldRef)> for UnionFields {
    /// # Panics
    ///
    /// This will panic on invalid inputs:
    /// - Duplicate type IDs
    /// - Negative type IDs
    ///
    /// Prefer using [`UnionFields::try_new`] for a fallible construction method.
    fn from_iter<T: IntoIterator<Item = (i8, FieldRef)>>(iter: T) -> Self {
        let iter = iter.into_iter();
        let (type_ids, fields): (Vec<i8>, Vec<FieldRef>) = iter.unzip();
        Self::try_new(type_ids, fields).expect("invalid arguments passed")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::UnionMode;

    #[test]
    fn test_filter() {
        let floats = Fields::from(vec![
            Field::new("a", DataType::Float32, false),
            Field::new("b", DataType::Float32, false),
        ]);
        let fields = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("floats", DataType::Struct(floats.clone()), true),
            Field::new("b", DataType::Int16, true),
            Field::new(
                "c",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            ),
            Field::new(
                "d",
                DataType::Dictionary(
                    Box::new(DataType::Int32),
                    Box::new(DataType::Struct(floats.clone())),
                ),
                false,
            ),
            Field::new_list(
                "e",
                Field::new("floats", DataType::Struct(floats.clone()), true),
                true,
            ),
            Field::new_fixed_size_list(
                "f",
                Field::new_list_field(DataType::Int32, false),
                3,
                false,
            ),
            Field::new_map(
                "g",
                Field::MAP_ENTRIES_FIELD_DEFAULT_NAME,
                Field::new(
                    Field::MAP_KEY_FIELD_DEFAULT_NAME,
                    DataType::LargeUtf8,
                    false,
                ),
                Field::new(Field::MAP_VALUE_FIELD_DEFAULT_NAME, DataType::Int32, true),
                false,
                false,
            ),
            Field::new(
                "h",
                DataType::Union(
                    UnionFields::try_new(
                        vec![1, 3],
                        vec![
                            Field::new("field1", DataType::UInt8, false),
                            Field::new("field3", DataType::Utf8, false),
                        ],
                    )
                    .unwrap(),
                    UnionMode::Dense,
                ),
                true,
            ),
            Field::new(
                "i",
                DataType::RunEndEncoded(
                    Arc::new(Field::new(
                        Field::REE_RUN_ENDS_FIELD_DEFAULT_NAME,
                        DataType::Int32,
                        false,
                    )),
                    Arc::new(Field::new(
                        Field::REE_VALUES_FIELD_DEFAULT_NAME,
                        DataType::Struct(floats.clone()),
                        true,
                    )),
                ),
                false,
            ),
        ]);

        let floats_a = DataType::Struct(vec![floats[0].clone()].into());

        let r = fields.filter_leaves(|idx, _| idx == 0 || idx == 1);
        assert_eq!(r.len(), 2);
        assert_eq!(r[0], fields[0]);
        assert_eq!(r[1].data_type(), &floats_a);

        let r = fields.filter_leaves(|_, f| f.name() == "a");
        assert_eq!(r.len(), 5);
        assert_eq!(r[0], fields[0]);
        assert_eq!(r[1].data_type(), &floats_a);
        assert_eq!(
            r[2].data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(floats_a.clone()))
        );
        assert_eq!(
            r[3].as_ref(),
            &Field::new_list("e", Field::new("floats", floats_a.clone(), true), true)
        );
        assert_eq!(
            r[4].as_ref(),
            &Field::new(
                "i",
                DataType::RunEndEncoded(
                    Arc::new(Field::new(
                        Field::REE_RUN_ENDS_FIELD_DEFAULT_NAME,
                        DataType::Int32,
                        false
                    )),
                    Arc::new(Field::new(
                        Field::REE_VALUES_FIELD_DEFAULT_NAME,
                        floats_a.clone(),
                        true
                    )),
                ),
                false,
            )
        );

        let r = fields.filter_leaves(|_, f| f.name() == "floats");
        assert_eq!(r.len(), 0);

        let r = fields.filter_leaves(|idx, _| idx == 9);
        assert_eq!(r.len(), 1);
        assert_eq!(r[0], fields[6]);

        let r = fields.filter_leaves(|idx, _| idx == 10 || idx == 11);
        assert_eq!(r.len(), 1);
        assert_eq!(r[0], fields[7]);

        let union = DataType::Union(
            UnionFields::try_new(vec![1], vec![Field::new("field1", DataType::UInt8, false)])
                .unwrap(),
            UnionMode::Dense,
        );

        let r = fields.filter_leaves(|idx, _| idx == 12);
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].data_type(), &union);

        let r = fields.filter_leaves(|idx, _| idx == 14 || idx == 15);
        assert_eq!(r.len(), 1);
        assert_eq!(r[0], fields[9]);

        // Propagate error
        let r = fields.try_filter_leaves(|_, _| Err(ArrowError::SchemaError("error".to_string())));
        assert!(r.is_err());
    }

    #[test]
    fn test_filter_map() {
        for ordered in [false, true] {
            let fields = Fields::from(vec![
                Field::new_map(
                    "map",
                    "pairs",
                    Field::new("k", DataType::Utf8, false),
                    Field::new("v", DataType::Int32, true),
                    ordered,
                    true,
                ),
                Field::new("sibling", DataType::Boolean, false),
            ]);

            for keep_key in [false, true] {
                for keep_value in [false, true] {
                    let mut visited = Vec::new();
                    let filtered = fields.filter_leaves(|idx, _| {
                        visited.push(idx);
                        [keep_key, keep_value, true][idx]
                    });
                    let expected = if keep_key && keep_value {
                        fields.clone()
                    } else {
                        Fields::from(vec![fields[1].clone()])
                    };
                    assert_eq!(filtered, expected);
                    assert_eq!(visited, vec![0, 1, 2]);
                }
            }

            let error = fields.try_filter_leaves(|idx, _| match idx {
                0 => Ok(false),
                _ => Err(ArrowError::SchemaError("predicate failed".to_owned())),
            });
            assert!(
                matches!(error, Err(ArrowError::SchemaError(message)) if message == "predicate failed")
            );
        }
    }

    #[test]
    fn test_filter_map_nested_fields() {
        let fields = Fields::from(vec![Field::new_map(
            "map",
            "pairs",
            Field::new_struct(
                "k",
                vec![
                    Field::new("a", DataType::Int32, false),
                    Field::new("b", DataType::Int32, false),
                ],
                false,
            ),
            Field::new_struct(
                "v",
                vec![
                    Field::new("c", DataType::Int32, false),
                    Field::new("d", DataType::Int32, false),
                ],
                true,
            ),
            false,
            true,
        )]);
        let expected = Fields::from(vec![Field::new_map(
            "map",
            "pairs",
            Field::new_struct("k", vec![Field::new("a", DataType::Int32, false)], false),
            Field::new_struct("v", vec![Field::new("c", DataType::Int32, false)], true),
            false,
            true,
        )]);
        assert_eq!(
            fields.filter_leaves(|idx, _| idx == 0 || idx == 2),
            expected
        );
        assert!(fields.filter_leaves(|idx, _| idx < 2).is_empty());
        assert!(fields.filter_leaves(|idx, _| idx >= 2).is_empty());
    }

    #[test]
    fn test_filter_list_view() {
        let floats = Fields::from(vec![
            Field::new("a", DataType::Float32, false),
            Field::new("b", DataType::Float32, false),
        ]);
        let fields = Fields::from(vec![
            Field::new(
                "lv_struct",
                DataType::ListView(Arc::new(Field::new(
                    "floats",
                    DataType::Struct(floats.clone()),
                    true,
                ))),
                true,
            ),
            Field::new(
                "llv_struct",
                DataType::LargeListView(Arc::new(Field::new(
                    "floats",
                    DataType::Struct(floats.clone()),
                    true,
                ))),
                false,
            ),
            Field::new(
                "lv_prim",
                DataType::ListView(Arc::new(Field::new_list_field(DataType::Int32, false))),
                true,
            ),
            Field::new(
                "llv_prim",
                DataType::LargeListView(Arc::new(Field::new_list_field(DataType::Int64, true))),
                false,
            ),
        ]);

        let floats_a = DataType::Struct(vec![floats[0].clone()].into());

        // Filter by leaf field name "a" inside nested structs of ListView and LargeListView
        let r = fields.filter_leaves(|_, f| f.name() == "a");
        assert_eq!(r.len(), 2);
        assert_eq!(
            r[0].as_ref(),
            &Field::new(
                "lv_struct",
                DataType::ListView(Arc::new(Field::new("floats", floats_a.clone(), true))),
                true,
            )
        );
        assert_eq!(
            r[1].as_ref(),
            &Field::new(
                "llv_struct",
                DataType::LargeListView(Arc::new(Field::new("floats", floats_a, true))),
                false,
            )
        );

        // Parent ListView/LargeListView fields are not leaves themselves
        let r = fields.filter_leaves(|_, f| f.name() == "lv_struct" || f.name() == "llv_struct");
        assert_eq!(r.len(), 0);

        // Leaf indices: 0,1 (lv_struct.floats.a,b), 2,3 (llv_struct.floats.a,b), 4 (lv_prim.item), 5 (llv_prim.item)
        let r = fields.filter_leaves(|idx, _| idx == 4 || idx == 5);
        assert_eq!(r.len(), 2);
        assert_eq!(r[0], fields[2]);
        assert_eq!(r[1], fields[3]);
    }

    #[test]
    fn test_union_fields_try_new_valid() {
        let res = UnionFields::try_new(
            vec![1, 6, 7],
            vec![
                Field::new("f1", DataType::UInt8, false),
                Field::new("f6", DataType::Utf8, false),
                Field::new("f7", DataType::Int32, true),
            ],
        );
        assert!(res.is_ok());
        let union_fields = res.unwrap();
        assert_eq!(union_fields.len(), 3);
        assert_eq!(
            union_fields.iter().map(|(id, _)| id).collect::<Vec<_>>(),
            vec![1, 6, 7]
        );
    }

    #[test]
    fn test_union_fields_eq_ignores_type_id_order() {
        let left = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Utf8, true),
            ],
        )
        .unwrap();
        let right = UnionFields::try_new(
            vec![1, 0],
            vec![
                Field::new("b", DataType::Utf8, true),
                Field::new("a", DataType::Int32, false),
            ],
        )
        .unwrap();
        assert_eq!(left, right);
        let mut set = std::collections::HashSet::new();
        set.insert(left.clone());
        assert!(set.contains(&right));

        let different = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Int64, true),
            ],
        )
        .unwrap();
        assert_ne!(left, different);
    }

    #[test]
    fn test_union_fields_try_new_empty() {
        let res = UnionFields::try_new(Vec::<i8>::new(), Vec::<Field>::new());
        assert!(res.is_ok());
        assert!(res.unwrap().is_empty());
    }

    #[test]
    fn test_union_fields_try_new_duplicate_type_id() {
        let res = UnionFields::try_new(
            vec![1, 1],
            vec![
                Field::new("f1", DataType::UInt8, false),
                Field::new("f2", DataType::Utf8, false),
            ],
        );
        assert!(res.is_err());
        assert!(
            res.unwrap_err()
                .to_string()
                .contains("duplicate type id: 1")
        );
    }

    #[test]
    fn test_union_fields_try_new_duplicate_field() {
        let field = Field::new("field", DataType::UInt8, false);
        let res = UnionFields::try_new(vec![1, 2], vec![field.clone(), field]);
        assert!(res.is_ok());
    }

    #[test]
    fn test_union_fields_try_new_more_type_ids() {
        let res = UnionFields::try_new(
            vec![1, 2, 3],
            vec![
                Field::new("f1", DataType::UInt8, false),
                Field::new("f2", DataType::Utf8, false),
            ],
        );
        assert!(res.is_err());
        assert!(
            res.unwrap_err()
                .to_string()
                .contains("type_ids iterator has more elements")
        );
    }

    #[test]
    fn test_union_fields_try_new_more_fields() {
        let res = UnionFields::try_new(
            vec![1, 2],
            vec![
                Field::new("f1", DataType::UInt8, false),
                Field::new("f2", DataType::Utf8, false),
                Field::new("f3", DataType::Int32, true),
            ],
        );
        assert!(res.is_err());
        assert!(
            res.unwrap_err()
                .to_string()
                .contains("fields iterator has more elements")
        );
    }

    #[test]
    fn test_union_fields_try_new_negative_type_ids() {
        let res = UnionFields::try_new(
            vec![-128, -1, 0, 127],
            vec![
                Field::new("field_min", DataType::UInt8, false),
                Field::new("field_neg", DataType::Utf8, false),
                Field::new("field_zero", DataType::Int32, true),
                Field::new("field_max", DataType::Boolean, false),
            ],
        );
        assert!(res.is_err());
        assert!(
            res.unwrap_err()
                .to_string()
                .contains("type ids must be non-negative")
        )
    }

    #[test]
    fn test_union_fields_try_new_complex_types() {
        let res = UnionFields::try_new(
            vec![0, 1, 2],
            vec![
                Field::new(
                    "struct_field",
                    DataType::Struct(Fields::from(vec![
                        Field::new("a", DataType::Int32, false),
                        Field::new("b", DataType::Utf8, true),
                    ])),
                    false,
                ),
                Field::new_list(
                    "list_field",
                    Field::new("item", DataType::Float64, true),
                    true,
                ),
                Field::new(
                    "dict_field",
                    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                    false,
                ),
            ],
        );
        assert!(res.is_ok());
        assert_eq!(res.unwrap().len(), 3);
    }

    #[test]
    fn test_union_fields_try_new_single_field() {
        let res = UnionFields::try_new(
            vec![42],
            vec![Field::new("only_field", DataType::Int64, false)],
        );
        assert!(res.is_ok());
        let union_fields = res.unwrap();
        assert_eq!(union_fields.len(), 1);
        assert_eq!(union_fields.iter().next().unwrap().0, 42);
    }

    #[test]
    fn test_union_fields_try_from_fields_empty() {
        let res = UnionFields::try_from_fields(Vec::<Field>::new());
        assert!(res.is_ok());
        assert!(res.unwrap().is_empty());
    }

    #[test]
    fn test_union_fields_try_from_fields_single() {
        let res = UnionFields::try_from_fields(vec![Field::new("only", DataType::Int64, false)]);
        assert!(res.is_ok());
        let union_fields = res.unwrap();
        assert_eq!(union_fields.len(), 1);
        assert_eq!(union_fields.iter().next().unwrap().0, 0);
    }

    #[test]
    fn test_union_fields_try_from_fields_too_many() {
        let many_fields: Vec<_> = (0..200)
            .map(|i| Field::new(format!("field{i}"), DataType::Int32, false))
            .collect();
        let res = UnionFields::try_from_fields(many_fields);
        assert!(res.is_err());
        assert!(
            res.unwrap_err()
                .to_string()
                .contains("UnionFields cannot contain more than 128 fields")
        );
    }

    #[test]
    fn test_union_fields_try_from_fields_max_valid() {
        let fields: Vec<_> = (0..=i8::MAX)
            .map(|i| Field::new(format!("field{i}"), DataType::Int32, false))
            .collect();
        let res = UnionFields::try_from_fields(fields);
        assert!(res.is_ok());
        let union_fields = res.unwrap();
        assert_eq!(union_fields.len(), 128);
        assert_eq!(union_fields.iter().map(|(id, _)| id).min().unwrap(), 0);
        assert_eq!(union_fields.iter().map(|(id, _)| id).max().unwrap(), 127);
    }

    #[test]
    fn test_union_fields_try_from_fields_over_max() {
        // 129 fields should fail
        let fields: Vec<_> = (0..129)
            .map(|i| Field::new(format!("field{i}"), DataType::Int32, false))
            .collect();
        let res = UnionFields::try_from_fields(fields);
        assert!(res.is_err());
    }

    #[test]
    fn test_union_fields_try_from_fields_complex_types() {
        let res = UnionFields::try_from_fields(vec![
            Field::new(
                "struct_field",
                DataType::Struct(Fields::from(vec![
                    Field::new("a", DataType::Int32, false),
                    Field::new("b", DataType::Utf8, true),
                ])),
                false,
            ),
            Field::new_list(
                "list_field",
                Field::new("item", DataType::Float64, true),
                true,
            ),
            Field::new(
                "dict_field",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            ),
        ]);
        assert!(res.is_ok());
        assert_eq!(res.unwrap().len(), 3);
    }

    #[test]
    #[should_panic(
        expected = "invalid arguments passed: InvalidArgumentError(\"type ids must be non-negative: -1\")"
    )]
    fn test_union_fields_from_iter_should_validate() {
        let fields: Vec<(i8, FieldRef)> = vec![
            (0, Arc::new(Field::new("a", DataType::Int32, true))),
            (-1, Arc::new(Field::new("a", DataType::Int32, true))),
        ];
        UnionFields::from_iter(fields);
    }

    #[cfg(feature = "serde")]
    #[test]
    fn test_union_fields_serde_round_trip() {
        let fields = UnionFields::try_new(
            vec![1, 3],
            vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ],
        )
        .unwrap();
        let serialized = postcard::to_stdvec(&fields).unwrap();
        let deserialized: UnionFields = postcard::from_bytes(&serialized).unwrap();
        assert_eq!(fields, deserialized);
    }

    #[cfg(feature = "serde")]
    #[test]
    fn test_union_fields_deserialize_should_validate() {
        let field = Arc::new(Field::new("a", DataType::Int32, true));

        let duplicate: Vec<(i8, FieldRef)> = vec![(1, Arc::clone(&field)), (1, Arc::clone(&field))];
        let serialized = serde_json::to_string(&duplicate).unwrap();
        let err = serde_json::from_str::<UnionFields>(&serialized).unwrap_err();
        assert!(err.to_string().contains("duplicate type id: 1"), "{err}");

        let negative: Vec<(i8, FieldRef)> = vec![(0, Arc::clone(&field)), (-1, field)];
        let serialized = serde_json::to_string(&negative).unwrap();
        let err = serde_json::from_str::<UnionFields>(&serialized).unwrap_err();
        assert!(
            err.to_string()
                .contains("type ids must be non-negative: -1"),
            "{err}"
        );
    }
}
