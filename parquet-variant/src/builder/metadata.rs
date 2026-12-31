// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::cmp::Ordering;
use std::collections::HashMap;
use std::hash::BuildHasher;

use arrow_schema::ArrowError;
use indexmap::{
    IndexMap,
    map::{RawEntryApiV1, raw_entry_v1::RawEntryMut},
};

use crate::{VARIANT_SPEC_VERSION, VariantMetadata, int_size};

/// Write little-endian integer to buffer
fn write_offset(buf: &mut Vec<u8>, value: usize, nbytes: u8) {
    let bytes = value.to_le_bytes();
    buf.extend_from_slice(&bytes[..nbytes as usize]);
}

/// A trait for building variant metadata dictionaries, to be used in conjunction with a
/// [`ValueBuilder`]. The trait provides methods for managing field names and their IDs, as well as
/// rolling back a failed builder operation that might have created new field ids.
///
/// [`ValueBuilder`]: crate::builder::ValueBuilder
pub trait MetadataBuilder: std::fmt::Debug {
    /// Attempts to register a field name, returning the corresponding (possibly newly-created)
    /// field id on success. Attempting to register the same field name twice will _generally_
    /// produce the same field id both times, but the variant spec does not actually require it.
    fn try_upsert_field_name(&mut self, field_name: &str) -> Result<u32, ArrowError>;

    /// Retrieves the field name for a given field id, which must be less than
    /// [`Self::num_field_names`]. Panics if the field id is out of bounds.
    fn field_name(&self, field_id: usize) -> &str;

    /// Compares the field names of two field ids, which must be less than
    /// [`Self::num_field_names`]. Panics if a field id is out of bounds.
    fn cmp_field_names(&self, field_a_id: u32, field_b_id: u32) -> Ordering {
        self.field_name(field_a_id as _)
            .cmp(self.field_name(field_b_id as _))
    }

    /// Returns the number of field names stored in this metadata builder. Any number less than this
    /// is a valid field id. The builder can be reverted back to this size later on (discarding any
    /// newer/higher field ids) by calling [`Self::truncate_field_names`].
    fn num_field_names(&self) -> usize;

    /// Reverts the field names to a previous size, discarding any newly out of bounds field ids.
    fn truncate_field_names(&mut self, new_size: usize);

    /// Finishes the current metadata dictionary, returning the new size of the underlying buffer.
    fn finish(&mut self) -> usize;
}

impl MetadataBuilder for WritableMetadataBuilder {
    fn try_upsert_field_name(&mut self, field_name: &str) -> Result<u32, ArrowError> {
        Ok(self.upsert_field_name(field_name))
    }
    fn field_name(&self, field_id: usize) -> &str {
        self.field_name(field_id)
    }
    fn num_field_names(&self) -> usize {
        self.num_field_names()
    }
    fn truncate_field_names(&mut self, new_size: usize) {
        self.field_names.truncate(new_size)
    }
    fn finish(&mut self) -> usize {
        self.finish()
    }
}

// Hashing the entire dictionary into `known_field_names` costs roughly 4-5 full linear scans
// (`metadata.len()` entries each). Spend up to this many full scans before switching to
// incremental caching.
const MAX_FULL_SCANS_BEFORE_CACHING: usize = 4;

/// A metadata builder that cannot register new field names, and merely returns the field id
/// associated with a known field name. This is useful for variant unshredding operations, where the
/// metadata column is fixed and -- per variant shredding spec -- already contains all field names
/// from the typed_value column. It is also useful when projecting a subset of fields from a variant
/// object value, since the bytes can be copied across directly without re-encoding their field ids.
///
/// NOTE: [`Self::finish`] is a no-op. If the intent is to make a copy of the underlying bytes each
/// time `finish` is called, a different trait impl will be needed.
#[derive(Debug)]
pub struct ReadOnlyMetadataBuilder<'m> {
    metadata: &'m VariantMetadata<'m>,
    // A cache that tracks field names this builder has already seen, because finding the field id
    // for a given field name is expensive -- O(n) for a large and unsorted metadata dictionary.
    // Field names borrowed from a sorted `metadata` bypass this cache; see
    // `VariantMetadata::borrowed_field_id`.
    known_field_names: HashMap<&'m [u8], u32>,
    // For sparse projections, a few linear scans cost less than hashing the dictionary.
    scan_budget: usize,
    // Once the budget runs out, all entries before next_id are cached.
    next_id: usize,
}

impl<'m> ReadOnlyMetadataBuilder<'m> {
    /// Creates a new read-only metadata builder from the given metadata dictionary.
    pub fn new(metadata: &'m VariantMetadata<'m>) -> Self {
        Self {
            metadata,
            known_field_names: HashMap::new(),
            scan_budget: metadata.len().saturating_mul(MAX_FULL_SCANS_BEFORE_CACHING),
            next_id: 0,
        }
    }

    fn find_and_cache(&mut self, name: &[u8]) -> Result<Option<u32>, ArrowError> {
        let view = self.metadata.view();
        // Budget exhausted: scan forward from `next_id`, caching every entry we pass so each
        // entry is visited at most once from here on.
        if !view.is_sorted() && self.scan_budget == 0 {
            for id in self.next_id..view.len() {
                let key = view.entry(id)?;
                self.next_id = id + 1;
                // Unsorted dictionaries can contain duplicates. Keep the first id.
                self.known_field_names.entry(key).or_insert(id as u32);
                if key == name {
                    return Ok(Some(id as u32));
                }
            }
            return Ok(None);
        }

        let found = view.find(name)?;
        if !view.is_sorted() {
            let visited = found.map_or(view.len(), |id| id as usize + 1);
            self.scan_budget = self.scan_budget.saturating_sub(visited);
        }
        if let Some(id) = found {
            self.known_field_names.insert(view.entry(id as usize)?, id);
        }
        Ok(found)
    }
}

impl MetadataBuilder for ReadOnlyMetadataBuilder<'_> {
    fn try_upsert_field_name(&mut self, field_name: &str) -> Result<u32, ArrowError> {
        // Callers that copy fields out of an object and back into the same metadata dictionary
        // (unshredding, shredding, and projection all do this) pass field names that are slices of
        // the dictionary itself. For a sorted dictionary those resolve without hashing or any
        // string comparison, which matters because this builder is often created per row and so
        // its `known_field_names` cache would otherwise be populated and discarded without ever
        // serving a lookup. An unsorted dictionary may hold duplicate entries, so it keeps using
        // the cache and the name-based search below.
        if let Some(field_id) = self.metadata.borrowed_field_id(field_name) {
            return Ok(field_id);
        }

        let name = field_name.as_bytes();
        if let Some(field_id) = self.known_field_names.get(name) {
            return Ok(*field_id);
        }

        self.find_and_cache(name)?.ok_or_else(|| {
            ArrowError::InvalidArgumentError(format!(
                "Field name '{field_name}' not found in metadata dictionary"
            ))
        })
    }
    fn field_name(&self, field_id: usize) -> &str {
        &self.metadata[field_id]
    }
    /// Compares the field names of two field ids, which must be less than
    /// [`Self::num_field_names`]. Panics if a field id is out of bounds.
    fn cmp_field_names(&self, field_a_id: u32, field_b_id: u32) -> Ordering {
        let view = self.metadata.view();
        let name = |id: u32| {
            view.entry(id as _)
                .expect("Invalid metadata dictionary entry")
        };
        // Byte order is `str` order, so the comparison needs no UTF-8 validation.
        name(field_a_id).cmp(name(field_b_id))
    }
    fn num_field_names(&self) -> usize {
        self.metadata.len()
    }
    fn truncate_field_names(&mut self, new_size: usize) {
        debug_assert_eq!(self.metadata.len(), new_size);
    }
    fn finish(&mut self) -> usize {
        self.metadata.bytes.len()
    }
}

/// Builder for constructing metadata for [`Variant`] values.
///
/// This is used internally by the [`VariantBuilder`] to construct the metadata
///
/// You can use an existing `Vec<u8>` as the metadata buffer by using the `from` impl.
///
/// [`Variant`]: crate::Variant
/// [`VariantBuilder`]: crate::VariantBuilder
#[derive(Default, Debug)]
pub struct WritableMetadataBuilder {
    // We use IndexMap as a set because its raw entry API lets us reuse the
    // lookup hash on a miss and get the insertion index as the field ID.
    pub(crate) field_names: IndexMap<String, ()>,

    pub(crate) is_sorted: bool,

    /// Output buffer. Metadata is written to the end of this buffer
    metadata_buffer: Vec<u8>,
}

impl WritableMetadataBuilder {
    /// Upsert field name to dictionary, return its ID
    pub fn upsert_field_name(&mut self, field_name: &str) -> u32 {
        let hash = self.field_names.hasher().hash_one(field_name);
        let entry = self
            .field_names
            .raw_entry_mut_v1()
            .from_key_hashed_nocheck(hash, field_name);
        let id = entry.index();

        if let RawEntryMut::Vacant(entry) = entry {
            entry.insert_hashed_nocheck(hash, field_name.to_string(), ());
            let n = self.num_field_names();

            // Dictionary sort order tracking:
            // - An empty dictionary is unsorted (ambiguous in spec but required by interop tests)
            // - A single-entry dictionary is trivially sorted
            // - Otherwise, an already-sorted dictionary becomes unsorted if the new entry breaks order
            self.is_sorted =
                n == 1 || self.is_sorted && (self.field_name(n - 2) < self.field_name(n - 1));
        }

        id as u32
    }

    /// The current length of the underlying metadata buffer
    pub fn offset(&self) -> usize {
        self.metadata_buffer.len()
    }

    /// Returns the number of field names stored in the metadata builder.
    /// Note: this method should be the only place to call `self.field_names.len()`
    ///
    /// # Panics
    ///
    /// If the number of field names exceeds the maximum allowed value for `u32`.
    fn num_field_names(&self) -> usize {
        let n = self.field_names.len();
        assert!(u32::try_from(n).is_ok());

        n
    }

    fn field_name(&self, i: usize) -> &str {
        self.field_names.get_index(i).unwrap().0
    }

    fn metadata_size(&self) -> usize {
        self.field_names.keys().map(|k| k.len()).sum()
    }

    /// Finalizes the metadata dictionary and appends its serialized bytes to the underlying buffer,
    /// returning the resulting [`Self::offset`]. The builder state is reset and ready to start
    /// building a new metadata dictionary.
    pub fn finish(&mut self) -> usize {
        let nkeys = self.num_field_names();

        // Calculate metadata size
        let total_dict_size = self.metadata_size();

        let metadata_buffer = &mut self.metadata_buffer;
        let is_sorted = std::mem::take(&mut self.is_sorted);
        let field_names = std::mem::take(&mut self.field_names);

        // Determine appropriate offset size based on the larger of dict size or total string size
        let max_offset = std::cmp::max(total_dict_size, nkeys);
        let offset_size = int_size(max_offset) as u8;

        let offset_start = 1 + offset_size as usize;
        let string_start = offset_start + (nkeys + 1) * offset_size as usize;
        let metadata_size = string_start + total_dict_size;

        metadata_buffer.reserve(metadata_size);

        // Write header: version=1, field names are sorted, with calculated offset_size
        metadata_buffer
            .push(VARIANT_SPEC_VERSION | ((is_sorted as u8) << 4) | ((offset_size - 1) << 6));

        // Write dictionary size
        write_offset(metadata_buffer, nkeys, offset_size);

        // Write offsets
        let mut cur_offset = 0;
        for key in field_names.keys() {
            write_offset(metadata_buffer, cur_offset, offset_size);
            cur_offset += key.len();
        }
        // Write final offset
        write_offset(metadata_buffer, cur_offset, offset_size);

        // Write string data
        for (key, ()) in field_names {
            metadata_buffer.extend_from_slice(key.as_bytes());
        }

        metadata_buffer.len()
    }

    /// Returns the inner buffer, consuming self without finalizing any in progress metadata.
    pub fn into_inner(self) -> Vec<u8> {
        self.metadata_buffer
    }
}

impl<S: AsRef<str>> FromIterator<S> for WritableMetadataBuilder {
    fn from_iter<T: IntoIterator<Item = S>>(iter: T) -> Self {
        let mut this = Self::default();
        this.extend(iter);

        this
    }
}

impl<S: AsRef<str>> Extend<S> for WritableMetadataBuilder {
    fn extend<T: IntoIterator<Item = S>>(&mut self, iter: T) {
        let iter = iter.into_iter();
        let (min, _) = iter.size_hint();

        self.field_names.reserve(min);

        for field_name in iter {
            self.upsert_field_name(field_name.as_ref());
        }
    }
}

#[cfg(test)]
mod test {
    use crate::{
        ParentState, ValueBuilder, VariantMetadata,
        builder::{
            metadata::{MetadataBuilder, ReadOnlyMetadataBuilder, WritableMetadataBuilder},
            object::ObjectBuilder,
        },
    };

    #[test]
    fn test_metadata_builder_upsert_field_name() {
        let mut builder = WritableMetadataBuilder::default();
        for (names, sorted) in [
            (["", "apple", "banana"], true),
            (["banana", "", "apple"], false),
        ] {
            for (id, name) in names.iter().enumerate() {
                assert_eq!(builder.upsert_field_name(name), id as u32);
            }
            for (id, name) in names.iter().enumerate().rev() {
                assert_eq!(builder.upsert_field_name(name), id as u32);
            }
            let start = builder.offset();
            let end = builder.finish();
            let metadata = VariantMetadata::try_new(&builder.metadata_buffer[start..end]).unwrap();
            assert_eq!(metadata.iter().collect::<Vec<_>>(), names);
            assert_eq!(metadata.is_sorted(), sorted);
        }
    }

    #[test]
    fn test_metadata_builder_from_iter() {
        let metadata = WritableMetadataBuilder::from_iter(vec!["apple", "banana", "cherry"]);
        assert_eq!(metadata.num_field_names(), 3);
        assert_eq!(metadata.field_name(0), "apple");
        assert_eq!(metadata.field_name(1), "banana");
        assert_eq!(metadata.field_name(2), "cherry");
        assert!(metadata.is_sorted);

        let metadata = WritableMetadataBuilder::from_iter(["zebra", "apple", "banana"]);
        assert_eq!(metadata.num_field_names(), 3);
        assert_eq!(metadata.field_name(0), "zebra");
        assert_eq!(metadata.field_name(1), "apple");
        assert_eq!(metadata.field_name(2), "banana");
        assert!(!metadata.is_sorted);

        let metadata = WritableMetadataBuilder::from_iter(Vec::<&str>::new());
        assert_eq!(metadata.num_field_names(), 0);
        assert!(!metadata.is_sorted);
    }

    #[test]
    fn test_metadata_builder_extend() {
        let mut metadata = WritableMetadataBuilder::default();
        assert_eq!(metadata.num_field_names(), 0);
        assert!(!metadata.is_sorted);

        metadata.extend(["apple", "cherry"]);
        assert_eq!(metadata.num_field_names(), 2);
        assert_eq!(metadata.field_name(0), "apple");
        assert_eq!(metadata.field_name(1), "cherry");
        assert!(metadata.is_sorted);

        // extend with more field names that maintain sort order
        metadata.extend(vec!["dinosaur", "monkey"]);
        assert_eq!(metadata.num_field_names(), 4);
        assert_eq!(metadata.field_name(2), "dinosaur");
        assert_eq!(metadata.field_name(3), "monkey");
        assert!(metadata.is_sorted);

        // test extending with duplicate field names
        let initial_count = metadata.num_field_names();
        metadata.extend(["apple", "monkey"]);
        assert_eq!(metadata.num_field_names(), initial_count); // No new fields added
    }

    #[test]
    fn test_metadata_builder_extend_sort_order() {
        let mut metadata = WritableMetadataBuilder::default();

        metadata.extend(["middle"]);
        assert!(metadata.is_sorted);

        metadata.extend(["zebra"]);
        assert!(metadata.is_sorted);

        // add field that breaks sort order
        metadata.extend(["apple"]);
        assert!(!metadata.is_sorted);
    }

    #[test]
    fn test_metadata_builder_from_iter_with_string_types() {
        // &str
        let metadata = WritableMetadataBuilder::from_iter(["a", "b", "c"]);
        assert_eq!(metadata.num_field_names(), 3);

        // string
        let metadata = WritableMetadataBuilder::from_iter(vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
        ]);
        assert_eq!(metadata.num_field_names(), 3);

        // mixed types (anything that implements AsRef<str>)
        let field_names: Vec<Box<str>> = vec!["a".into(), "b".into(), "c".into()];
        let metadata = WritableMetadataBuilder::from_iter(field_names);
        assert_eq!(metadata.num_field_names(), 3);
    }

    #[test]
    fn test_unsorted_metadata_keeps_first_id() {
        // Unsorted dictionary with entries ["a", "", "a", "b", "c"].
        let metadata =
            VariantMetadata::try_new(&[1, 5, 0, 1, 1, 2, 3, 4, b'a', b'a', b'b', b'c']).unwrap();
        let mut builder = ReadOnlyMetadataBuilder::new(&metadata);
        builder.scan_budget = metadata.len();
        assert_eq!(builder.try_upsert_field_name("c").unwrap(), 4);
        assert_eq!(builder.try_upsert_field_name("").unwrap(), 1);
        assert_eq!(builder.try_upsert_field_name("b").unwrap(), 3);
        assert_eq!(builder.try_upsert_field_name(&metadata[2]).unwrap(), 0);
        assert!(builder.try_upsert_field_name("missing").is_err());
    }

    #[test]
    fn test_unsorted_cache_stops_at_invalid_offset() {
        // Invalid UTF-8 before "a" and an invalid offset after it.
        let metadata = VariantMetadata::new(&[1, 4, 0, 1, 2, 99, 2, 0xff, b'a']);
        let mut builder = ReadOnlyMetadataBuilder::new(&metadata);
        builder.scan_budget = 0;
        assert_eq!(builder.try_upsert_field_name("a").unwrap(), 1);
        assert_eq!(builder.next_id, 2);
        assert!(builder.try_upsert_field_name("missing").is_err());
        assert_eq!(builder.next_id, 2);
    }

    #[test]
    fn test_read_only_metadata_builder_fails_on_unknown_field() {
        // Create metadata with only one field
        let mut default_builder = WritableMetadataBuilder::default();
        default_builder.upsert_field_name("known_field");
        default_builder.finish();
        let metadata_bytes = default_builder.into_inner();

        // Use the metadata to build new variant values
        let metadata = VariantMetadata::try_new(&metadata_bytes).unwrap();
        let mut metadata_builder = ReadOnlyMetadataBuilder::new(&metadata);
        let mut value_builder = ValueBuilder::new();

        {
            let state = ParentState::variant(&mut value_builder, &mut metadata_builder);
            let mut obj = ObjectBuilder::new(state, false);

            // This should succeed
            obj.insert("known_field", "value");

            // This should fail because "unknown_field" is not in the metadata
            let result = obj.try_insert("unknown_field", "value");
            assert!(result.is_err());
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("Field name 'unknown_field' not found")
            );
        }
    }
}
