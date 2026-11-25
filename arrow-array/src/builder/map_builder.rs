// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::builder::ArrayBuilder;
use crate::{Array, ArrayRef, MapArray, StructArray};
use arrow_buffer::{Buffer, NullBuffer, NullBufferBuilder, OffsetBuffer};
use arrow_schema::{ArrowError, Field, FieldRef};
use std::any::Any;
use std::sync::Arc;

/// Builder for [`MapArray`]
///
/// ```
/// # use arrow_array::builder::{Int32Builder, MapBuilder, StringBuilder};
/// # use arrow_array::{Int32Array, StringArray};
///
/// let string_builder = StringBuilder::new();
/// let int_builder = Int32Builder::with_capacity(4);
///
/// // Construct `[{"joe": 1}, {"blogs": 2, "foo": 4}, {}, null]`
/// let mut builder = MapBuilder::new(None, string_builder, int_builder);
///
/// builder.keys().append_value("joe");
/// builder.values().append_value(1);
/// builder.append(true).unwrap();
///
/// builder.keys().append_value("blogs");
/// builder.values().append_value(2);
/// builder.keys().append_value("foo");
/// builder.values().append_value(4);
/// builder.append(true).unwrap();
/// builder.append(true).unwrap();
/// builder.append(false).unwrap();
///
/// let array = builder.finish();
/// assert_eq!(array.value_offsets(), &[0, 1, 3, 3, 3]);
/// assert_eq!(array.values().as_ref(), &Int32Array::from(vec![1, 2, 4]));
/// assert_eq!(array.keys().as_ref(), &StringArray::from(vec!["joe", "blogs", "foo"]));
///
/// ```
#[derive(Debug)]
pub struct MapBuilder<K: ArrayBuilder, V: ArrayBuilder> {
    offsets_builder: Vec<i32>,
    null_buffer_builder: NullBufferBuilder,
    field_names: MapFieldNames,
    key_builder: K,
    value_builder: V,
    key_field: Option<FieldRef>,
    value_field: Option<FieldRef>,
    keys_sorted: bool,
}

/// The [`Field`] names for a [`MapArray`]
#[derive(Debug, Clone)]
pub struct MapFieldNames {
    /// [`Field`] name for map entries
    pub entry: String,
    /// [`Field`] name for map key
    pub key: String,
    /// [`Field`] name for map value
    pub value: String,
}

impl Default for MapFieldNames {
    fn default() -> Self {
        Self {
            entry: Field::MAP_ENTRIES_FIELD_DEFAULT_NAME.to_string(),
            key: Field::MAP_KEY_FIELD_DEFAULT_NAME.to_string(),
            value: Field::MAP_VALUE_FIELD_DEFAULT_NAME.to_string(),
        }
    }
}

impl<K: ArrayBuilder, V: ArrayBuilder> MapBuilder<K, V> {
    /// Creates a new `MapBuilder`
    pub fn new(field_names: Option<MapFieldNames>, key_builder: K, value_builder: V) -> Self {
        let capacity = key_builder.len();
        Self::with_capacity(field_names, key_builder, value_builder, capacity)
    }

    /// Creates a new `MapBuilder` with capacity
    pub fn with_capacity(
        field_names: Option<MapFieldNames>,
        key_builder: K,
        value_builder: V,
        capacity: usize,
    ) -> Self {
        let mut offsets_builder = Vec::with_capacity(capacity + 1);
        offsets_builder.push(0);
        Self {
            offsets_builder,
            null_buffer_builder: NullBufferBuilder::new(capacity),
            field_names: field_names.unwrap_or_default(),
            key_builder,
            value_builder,
            key_field: None,
            value_field: None,
            keys_sorted: false,
        }
    }

    /// Override the field passed to [`MapBuilder::new`]
    ///
    /// By default, a non-nullable field is created with the name `keys`
    ///
    /// Note: [`Self::finish`] and [`Self::finish_cloned`] will panic if the
    /// field's data type does not match that of `K` or the field is nullable
    pub fn with_keys_field(self, field: impl Into<FieldRef>) -> Self {
        Self {
            key_field: Some(field.into()),
            ..self
        }
    }

    /// Override the field passed to [`MapBuilder::new`]
    ///
    /// By default, a nullable field is created with the name `values`
    ///
    /// Note: [`Self::finish`] and [`Self::finish_cloned`] will panic if the
    /// field's data type does not match that of `V`
    pub fn with_values_field(self, field: impl Into<FieldRef>) -> Self {
        Self {
            value_field: Some(field.into()),
            ..self
        }
    }

    /// Sets whether the keys of the built [`MapArray`] are declared as sorted
    ///
    /// By default, the keys are declared as unsorted
    ///
    /// Note: this only sets the `keys_sorted` flag of [`DataType::Map`], see
    /// [`MapArray::ordered`]. The builder does not check the order of the keys
    ///
    /// [`DataType::Map`]: arrow_schema::DataType::Map
    pub fn with_keys_sorted(self, keys_sorted: bool) -> Self {
        Self {
            keys_sorted,
            ..self
        }
    }

    /// Returns the key array builder of the map
    pub fn keys(&mut self) -> &mut K {
        &mut self.key_builder
    }

    /// Returns the value array builder of the map
    pub fn values(&mut self) -> &mut V {
        &mut self.value_builder
    }

    /// Returns both the key and value array builders of the map
    pub fn entries(&mut self) -> (&mut K, &mut V) {
        (&mut self.key_builder, &mut self.value_builder)
    }

    /// Validates that key and value builders have equal lengths.
    #[inline]
    fn validate_equal_lengths(&self) -> Result<(), ArrowError> {
        if self.key_builder.len() != self.value_builder.len() {
            return Err(ArrowError::InvalidArgumentError(format!(
                "Cannot append to a map builder when its keys and values have unequal lengths of {} and {}",
                self.key_builder.len(),
                self.value_builder.len()
            )));
        }
        Ok(())
    }

    /// Returns the offset of the next map slot, i.e. the current number of entries.
    ///
    /// Returns an error if the next offset would be less than the last offset
    /// already recorded, or if the number of entries does not fit in an `i32`
    /// offset.
    #[inline]
    fn next_offset(&self) -> Result<i32, ArrowError> {
        let len = self.key_builder.len();
        let offset = i32::try_from(len).map_err(|_| {
            ArrowError::InvalidArgumentError(format!(
                "Cannot append to a map builder with {len} entries: offset exceeds i32::MAX"
            ))
        })?;
        // `keys().finish()` resets the child length, so the next offset can be
        // smaller than one already recorded. Reject that before either buffer
        // is updated.
        if let Some(&last) = self.offsets_builder.last()
            && offset < last
        {
            return Err(ArrowError::InvalidArgumentError(format!(
                "MapBuilder reached invalid state: values truncated unexpectedly \
                 (next offset {offset} is less than last offset {last})"
            )));
        }
        Ok(offset)
    }

    /// Finish the current map array slot
    ///
    /// Returns an error if the key and values builders are in an inconsistent state,
    /// the next offset would be less than the last offset, or the number of entries
    /// exceeds `i32::MAX`. A rejected append leaves the builder unchanged.
    #[inline]
    pub fn append(&mut self, is_valid: bool) -> Result<(), ArrowError> {
        self.validate_equal_lengths()?;
        let offset = self.next_offset()?;
        self.offsets_builder.push(offset);
        self.null_buffer_builder.append(is_valid);
        Ok(())
    }

    /// Append `n` nulls to this [`MapBuilder`]
    ///
    /// Returns an error if the key and values builders are in an inconsistent state,
    /// the next offset would be less than the last offset, or the number of entries
    /// exceeds `i32::MAX`. A rejected append leaves the builder unchanged.
    #[inline]
    pub fn append_nulls(&mut self, n: usize) -> Result<(), ArrowError> {
        self.validate_equal_lengths()?;
        let offset = self.next_offset()?;
        self.offsets_builder.extend(std::iter::repeat_n(offset, n));
        self.null_buffer_builder.append_n_nulls(n);
        Ok(())
    }

    /// Builds the [`MapArray`]
    ///
    /// # Panics
    ///
    /// Panics if:
    /// - the fields set with [`Self::with_keys_field`] or [`Self::with_values_field`]
    ///   do not match the data types of the key and value builders
    /// - the keys contain nulls
    /// - the key or value builder was finished after the last append
    pub fn finish(&mut self) -> MapArray {
        // Build the keys
        let keys_arr = self.key_builder.finish();
        let values_arr = self.value_builder.finish();
        let offset_buffer = Buffer::from_vec(std::mem::take(&mut self.offsets_builder));
        self.offsets_builder.push(0);
        let null_bit_buffer = self.null_buffer_builder.finish();

        self.finish_helper(keys_arr, values_arr, offset_buffer, null_bit_buffer)
    }

    /// Builds the [`MapArray`] without resetting the builder.
    ///
    /// # Panics
    ///
    /// Panics if:
    /// - the fields set with [`Self::with_keys_field`] or [`Self::with_values_field`]
    ///   do not match the data types of the key and value builders
    /// - the keys contain nulls
    /// - the key or value builder was finished after the last append
    pub fn finish_cloned(&self) -> MapArray {
        // Build the keys
        let keys_arr = self.key_builder.finish_cloned();
        let values_arr = self.value_builder.finish_cloned();
        let offset_buffer = Buffer::from_slice_ref(self.offsets_builder.as_slice());
        let nulls = self.null_buffer_builder.finish_cloned();
        self.finish_helper(keys_arr, values_arr, offset_buffer, nulls)
    }

    fn finish_preserve_values(&mut self) -> MapArray {
        // Build the keys
        let keys_arr = self.key_builder.finish_preserve_values();
        let values_arr = self.value_builder.finish_preserve_values();
        let offset_buffer = Buffer::from_vec(std::mem::take(&mut self.offsets_builder));
        self.offsets_builder.push(0);
        let null_bit_buffer = self.null_buffer_builder.finish();

        self.finish_helper(keys_arr, values_arr, offset_buffer, null_bit_buffer)
    }

    fn finish_helper(
        &self,
        keys_arr: Arc<dyn Array>,
        values_arr: Arc<dyn Array>,
        offset_buffer: Buffer,
        nulls: Option<NullBuffer>,
    ) -> MapArray {
        assert!(
            keys_arr.null_count() == 0,
            "Keys array must have no null values, found {} null value(s)",
            keys_arr.null_count()
        );
        // `append` keeps the offsets non-decreasing, but finishing a child builder
        // afterwards can still leave the last offset past the end of the child.
        // A longer child is allowed: those entries are not part of a map slot yet.
        let last_offset = *offset_buffer.typed_data::<i32>().last().unwrap() as usize;
        assert!(
            last_offset <= keys_arr.len() && last_offset <= values_arr.len(),
            "MapBuilder reached invalid state: values truncated unexpectedly \
             (last offset {last_offset}, keys length {}, values length {})",
            keys_arr.len(),
            values_arr.len()
        );

        let keys_field = match &self.key_field {
            Some(f) => {
                assert!(!f.is_nullable(), "Keys field must not be nullable");
                f.clone()
            }
            None => Arc::new(Field::new(
                self.field_names.key.as_str(),
                keys_arr.data_type().clone(),
                false, // always non-nullable
            )),
        };
        let values_field = match &self.value_field {
            Some(f) => f.clone(),
            None => Arc::new(Field::new(
                self.field_names.value.as_str(),
                values_arr.data_type().clone(),
                true,
            )),
        };

        let struct_array =
            StructArray::from(vec![(keys_field, keys_arr), (values_field, values_arr)]);

        let map_field = Arc::new(Field::new(
            self.field_names.entry.as_str(),
            struct_array.data_type().clone(),
            false, // always non-nullable
        ));
        // SAFETY: offsets are appended from the entry count, which the builder
        // keeps equal for keys and values. `append` and `append_nulls` keep them
        // non-decreasing, and the last offset was checked above to be within the
        // finished key and value arrays.
        let offsets = unsafe { OffsetBuffer::new_unchecked(offset_buffer.into()) };
        unsafe {
            MapArray::new_unchecked(map_field, offsets, struct_array, nulls, self.keys_sorted)
        }
    }

    /// Returns the current null buffer as a slice
    pub fn validity_slice(&self) -> Option<&[u8]> {
        self.null_buffer_builder.as_slice()
    }
}

impl<K: ArrayBuilder, V: ArrayBuilder> ArrayBuilder for MapBuilder<K, V> {
    fn len(&self) -> usize {
        self.null_buffer_builder.len()
    }

    fn finish(&mut self) -> ArrayRef {
        Arc::new(self.finish())
    }

    /// Builds the array without resetting the builder.
    fn finish_cloned(&self) -> ArrayRef {
        Arc::new(self.finish_cloned())
    }

    fn finish_preserve_values(&mut self) -> ArrayRef {
        Arc::new(self.finish_preserve_values())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn into_box_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::{Int32Builder, StringBuilder, make_builder, tests::PreserveValuesMock};
    use crate::{Int32Array, StringArray};
    use arrow_schema::DataType;
    use std::collections::HashMap;

    #[test]
    #[should_panic(expected = "Keys array must have no null values, found 1 null value(s)")]
    fn test_map_builder_with_null_keys_panics() {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        builder.keys().append_null();
        builder.values().append_value(42);
        builder.append(true).unwrap();

        builder.finish();
    }

    #[test]
    fn test_boxed_map_builder() {
        let keys_builder = make_builder(&DataType::Utf8, 5);
        let values_builder = make_builder(&DataType::Int32, 5);

        let mut builder = MapBuilder::new(None, keys_builder, values_builder);
        builder
            .keys()
            .as_any_mut()
            .downcast_mut::<StringBuilder>()
            .expect("should be an StringBuilder")
            .append_value("1");
        builder
            .values()
            .as_any_mut()
            .downcast_mut::<Int32Builder>()
            .expect("should be an Int32Builder")
            .append_value(42);
        builder.append(true).unwrap();

        let map_array = builder.finish();

        assert_eq!(
            map_array
                .keys()
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("should be an StringArray")
                .value(0),
            "1"
        );
        assert_eq!(
            map_array
                .values()
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("should be an Int32Array")
                .value(0),
            42
        );
    }

    #[test]
    fn test_with_values_field() {
        let value_field = Arc::new(Field::new("bars", DataType::Int32, false));
        let mut builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new())
            .with_values_field(value_field.clone());
        builder.keys().append_value(1);
        builder.values().append_value(2);
        builder.append(true).unwrap();
        builder.append(false).unwrap(); // This is fine as nullability refers to nullability of values
        builder.keys().append_value(3);
        builder.values().append_value(4);
        builder.append(true).unwrap();
        let map = builder.finish();

        assert_eq!(map.len(), 3);
        assert_eq!(
            map.data_type(),
            &DataType::Map(
                Arc::new(Field::new(
                    Field::MAP_ENTRIES_FIELD_DEFAULT_NAME,
                    DataType::Struct(
                        vec![
                            Arc::new(Field::new(
                                Field::MAP_KEY_FIELD_DEFAULT_NAME,
                                DataType::Int32,
                                false
                            )),
                            value_field.clone()
                        ]
                        .into()
                    ),
                    false,
                )),
                false
            )
        );

        builder.keys().append_value(5);
        builder.values().append_value(6);
        builder.append(true).unwrap();
        let map = builder.finish();

        assert_eq!(map.len(), 1);
        assert_eq!(
            map.data_type(),
            &DataType::Map(
                Arc::new(Field::new(
                    Field::MAP_ENTRIES_FIELD_DEFAULT_NAME,
                    DataType::Struct(
                        vec![
                            Arc::new(Field::new(
                                Field::MAP_KEY_FIELD_DEFAULT_NAME,
                                DataType::Int32,
                                false
                            )),
                            value_field
                        ]
                        .into()
                    ),
                    false,
                )),
                false
            )
        );
    }

    #[test]
    fn test_with_keys_field() {
        let mut key_metadata = HashMap::new();
        key_metadata.insert("foo".to_string(), "bar".to_string());
        let key_field = Arc::new(
            Field::new("other_key", DataType::Int32, false).with_metadata(key_metadata.clone()),
        );
        let mut builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new())
            .with_keys_field(key_field.clone());
        builder.keys().append_value(1);
        builder.values().append_value(2);
        builder.append(true).unwrap();
        let map = builder.finish();

        assert_eq!(map.len(), 1);
        assert_eq!(
            map.data_type(),
            &DataType::Map(
                Arc::new(Field::new(
                    Field::MAP_ENTRIES_FIELD_DEFAULT_NAME,
                    DataType::Struct(
                        vec![
                            Arc::new(
                                Field::new("other_key", DataType::Int32, false)
                                    .with_metadata(key_metadata)
                            ),
                            Arc::new(Field::new(
                                Field::MAP_VALUE_FIELD_DEFAULT_NAME,
                                DataType::Int32,
                                true
                            ))
                        ]
                        .into()
                    ),
                    false,
                )),
                false
            )
        );
    }

    #[test]
    fn test_append_nulls() {
        let mut builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());

        builder.keys().append_value(1);
        builder.values().append_value(100);
        builder.append(true).unwrap();

        builder.append_nulls(3).unwrap();

        builder.keys().append_value(2);
        builder.values().append_value(200);
        builder.append(true).unwrap();

        let map = builder.finish();
        assert_eq!(map.len(), 5);
        assert_eq!(map.null_count(), 3);
        assert!(map.is_valid(0));
        assert!(map.is_null(1));
        assert!(map.is_null(2));
        assert!(map.is_null(3));
        assert!(map.is_valid(4));
        assert_eq!(map.value_offsets(), &[0, 1, 1, 1, 1, 2]);
    }

    #[test]
    fn test_append_nulls_inconsistent_state() {
        let mut builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
        // Add a key without a matching value
        builder.keys().append_value(1);

        let result = builder.append_nulls(2);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("unequal lengths"));
    }

    #[test]
    #[should_panic(expected = "Keys field must not be nullable")]
    fn test_with_nullable_keys_field() {
        let mut builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new())
            .with_keys_field(Arc::new(Field::new(
                Field::MAP_KEY_FIELD_DEFAULT_NAME,
                DataType::Int32,
                true,
            )));

        builder.keys().append_value(1);
        builder.values().append_value(2);
        builder.append(true).unwrap();

        builder.finish();
    }

    #[test]
    #[should_panic(expected = "Incorrect datatype")]
    fn test_keys_field_type_mismatch() {
        let mut builder = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new())
            .with_keys_field(Arc::new(Field::new(
                Field::MAP_KEY_FIELD_DEFAULT_NAME,
                DataType::Utf8,
                false,
            )));

        builder.keys().append_value(1);
        builder.values().append_value(2);
        builder.append(true).unwrap();

        builder.finish();
    }

    #[test]
    fn test_finish_preserve_values() {
        let mut builder = MapBuilder::new(
            None,
            PreserveValuesMock::default(),
            PreserveValuesMock::default(),
        );

        builder.keys().inner.append_value(1);
        builder.values().inner.append_value(2);
        builder.append(true).unwrap();

        let map = builder.finish_preserve_values();

        assert_eq!(1, map.len());
        assert_eq!(1, builder.keys().called);
        assert_eq!(1, builder.values().called);
    }

    /// Mock builder that reports an arbitrary length without allocating anything,
    /// so offset overflow can be exercised without building `i32::MAX` entries.
    struct FixedLenBuilder(usize);

    impl ArrayBuilder for FixedLenBuilder {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }

        fn into_box_any(self: Box<Self>) -> Box<dyn Any> {
            self
        }

        fn len(&self) -> usize {
            self.0
        }

        fn finish(&mut self) -> ArrayRef {
            panic!("finish should never be called on FixedLenBuilder")
        }

        fn finish_cloned(&self) -> ArrayRef {
            panic!("finish_cloned should never be called on FixedLenBuilder")
        }
    }

    #[test]
    fn test_append_offset_overflow() {
        let len = i32::MAX as usize + 1;
        let mut builder = MapBuilder::new(None, FixedLenBuilder(len), FixedLenBuilder(len));

        let result = builder.append(true);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("exceeds i32::MAX"));

        let result = builder.append_nulls(1);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("exceeds i32::MAX"));

        // The builder must be left untouched after a rejected append
        assert_eq!(builder.offsets_builder, vec![0]);
        assert_eq!(builder.len(), 0);
    }

    #[test]
    fn test_append_rejects_decreasing_offset_after_child_finish() {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        builder.keys().append_value("1");
        builder.values().append_value(42);
        builder.append(true).unwrap();

        let offsets_before = builder.offsets_builder.clone();
        let len_before = builder.len();
        builder.keys().finish();
        builder.values().finish();

        let err = builder.append(true).unwrap_err();
        assert!(
            matches!(err, ArrowError::InvalidArgumentError(_)),
            "expected InvalidArgumentError, got {err}"
        );
        assert!(
            err.to_string().contains("values truncated unexpectedly"),
            "unexpected error: {err}"
        );
        assert_eq!(builder.offsets_builder, offsets_before);
        assert_eq!(builder.offsets_builder, vec![0, 1]);
        assert_eq!(builder.len(), len_before);

        let mut nulls = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        nulls.keys().append_value("1");
        nulls.values().append_value(42);
        nulls.append(true).unwrap();
        nulls.keys().finish();
        nulls.values().finish();
        let offsets_before = nulls.offsets_builder.clone();
        let err = nulls.append_nulls(2).unwrap_err();
        assert!(
            matches!(err, ArrowError::InvalidArgumentError(_)),
            "expected InvalidArgumentError, got {err}"
        );
        assert_eq!(nulls.offsets_builder, offsets_before);
        assert_eq!(nulls.len(), 1);
    }

    #[test]
    #[should_panic(expected = "values truncated unexpectedly")]
    fn test_finish_panics_when_child_was_finished_after_append() {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        builder.keys().append_value("1");
        builder.values().append_value(42);
        builder.append(true).unwrap();
        builder.keys().finish();
        builder.values().finish();
        let _array = builder.finish();
    }

    #[test]
    fn test_finish_allows_uncommitted_trailing_entries() {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        builder.keys().append_value("1");
        builder.values().append_value(42);
        builder.append(true).unwrap();
        builder.keys().append_value("trailing");
        builder.values().append_value(7);

        let map = builder.finish();
        assert_eq!(map.value_offsets(), &[0, 1]);
        assert_eq!(map.keys().len(), 2);
        assert_eq!(map.values().len(), 2);
    }

    #[test]
    fn test_keys_sorted_defaults_to_false() {
        let entries = Arc::new(Field::new(
            Field::MAP_ENTRIES_FIELD_DEFAULT_NAME,
            DataType::Struct(
                vec![
                    Field::new(Field::MAP_KEY_FIELD_DEFAULT_NAME, DataType::Utf8, false),
                    Field::new(Field::MAP_VALUE_FIELD_DEFAULT_NAME, DataType::Int32, true),
                ]
                .into(),
            ),
            false,
        ));

        let mut builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        builder.append(true).unwrap();
        let map = builder.finish();

        assert_eq!(map.data_type(), &DataType::Map(entries, false));
    }

    #[test]
    fn test_with_keys_sorted() {
        let entries = Arc::new(Field::new(
            Field::MAP_ENTRIES_FIELD_DEFAULT_NAME,
            DataType::Struct(
                vec![
                    Field::new(Field::MAP_KEY_FIELD_DEFAULT_NAME, DataType::Utf8, false),
                    Field::new(Field::MAP_VALUE_FIELD_DEFAULT_NAME, DataType::Int32, true),
                ]
                .into(),
            ),
            false,
        ));
        let expected = DataType::Map(entries, true);

        let mut builder =
            MapBuilder::new(None, StringBuilder::new(), Int32Builder::new()).with_keys_sorted(true);
        builder.keys().append_value("a");
        builder.values().append_value(1);
        builder.keys().append_value("b");
        builder.values().append_value(2);
        builder.append(true).unwrap();
        builder.append(false).unwrap();

        assert_eq!(builder.finish_cloned().data_type(), &expected);
        let map = builder.finish();
        assert_eq!(map.data_type(), &expected);
        assert_eq!(map.value_offsets(), &[0, 2, 2]);

        // The flag survives a reset of the builder
        builder.append(true).unwrap();
        assert_eq!(builder.finish().data_type(), &expected);

        builder.append(true).unwrap();
        assert_eq!(builder.finish_preserve_values().data_type(), &expected);

        // ArrayBuilder::finish, used by parent builders, keeps the flag too
        builder.append(true).unwrap();
        let mut builder: Box<dyn ArrayBuilder> = Box::new(builder);
        assert_eq!(builder.finish().data_type(), &expected);
    }

    #[test]
    fn test_make_builder_keeps_keys_sorted() {
        let entries = Field::new_struct(
            "entries",
            vec![
                Field::new("keys", DataType::Utf8, false),
                Field::new("values", DataType::Int32, true),
            ],
            false,
        );
        for sorted in [false, true] {
            let data_type = DataType::Map(Arc::new(entries.clone()), sorted);
            let mut builder = make_builder(&data_type, 1);
            builder
                .as_any_mut()
                .downcast_mut::<MapBuilder<Box<dyn ArrayBuilder>, Box<dyn ArrayBuilder>>>()
                .unwrap()
                .append(true)
                .unwrap();
            assert_eq!(builder.finish().data_type(), &data_type);
        }
    }
}
