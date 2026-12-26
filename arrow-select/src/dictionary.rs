// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Dictionary utilities for Arrow arrays

use std::{collections::HashMap, sync::Arc};

use crate::interleave::interleave;
use crate::minify::{MinifyOptions, gather_ranges};
use ahash::RandomState;
use arrow_array::builder::BooleanBufferBuilder;
use arrow_array::types::{
    ArrowDictionaryKeyType, ArrowPrimitiveType, BinaryType, ByteArrayType, LargeBinaryType,
    LargeUtf8Type, Utf8Type,
};
use arrow_array::{
    AnyDictionaryArray, Array, ArrayRef, ArrowNativeTypeOp, DictionaryArray, GenericByteArray,
    PrimitiveArray, downcast_dictionary_array,
};
use arrow_array::{cast::AsArray, downcast_primitive};
use arrow_buffer::{ArrowNativeType, BooleanBuffer, ScalarBuffer, ToByteSlice};
use arrow_schema::{ArrowError, DataType};

/// Garbage collects a [DictionaryArray] by removing unreferenced values.
///
/// Returns a new [DictionaryArray] such that there are no values
/// that are not referenced by at least one key. There may still be duplicate
/// values.
///
/// See also [`garbage_collect_any_dictionary`] if you need to handle multiple dictionary types
pub fn garbage_collect_dictionary<K: ArrowDictionaryKeyType>(
    dictionary: &DictionaryArray<K>,
) -> Result<DictionaryArray<K>, ArrowError> {
    garbage_collect_dictionary_with_options(dictionary, &MinifyOptions::default())
}

/// Like [`garbage_collect_dictionary`], but minifies the kept values with `options`.
pub(crate) fn garbage_collect_dictionary_with_options<K: ArrowDictionaryKeyType>(
    dictionary: &DictionaryArray<K>,
    options: &MinifyOptions,
) -> Result<DictionaryArray<K>, ArrowError> {
    let (min, mask) = used_values(dictionary.keys());
    if min == 0 && mask.len() == dictionary.values().len() && mask.count_set_bits() == mask.len() {
        return Ok(dictionary.clone());
    }

    // The span of used keys bounds the cost, not the length of the values
    let mut new_keys = vec![K::Native::ZERO; mask.len()];
    for (new_key, old_key) in mask.set_indices().enumerate() {
        new_keys[old_key] =
            K::Native::from_usize(new_key).ok_or(ArrowError::DictionaryKeyOverflowError)?;
    }

    // Null keys can hold any value
    let keys = dictionary.keys().unary(|k| {
        new_keys
            .get(k.as_usize().wrapping_sub(min))
            .copied()
            .unwrap_or(K::Native::ZERO)
    });

    let ranges: Vec<_> = mask.set_slices().map(|(s, e)| s + min..e + min).collect();
    let values = gather_ranges(dictionary.values().as_ref(), &ranges, options)?;

    DictionaryArray::try_new(keys, values)
}

/// Returns the smallest valid key, and a mask over the keys from the
/// smallest to the largest valid key with a bit for each used key.
fn used_values<K: ArrowDictionaryKeyType>(keys: &PrimitiveArray<K>) -> (usize, BooleanBuffer) {
    let valid = || {
        keys.values()
            .iter()
            .enumerate()
            .filter(|(i, _)| keys.is_valid(*i))
            .map(|(_, k)| k.as_usize())
    };
    let Some((min, max)) = valid().fold(None, |acc: Option<(usize, usize)>, k| {
        Some(match acc {
            Some((min, max)) => (min.min(k), max.max(k)),
            None => (k, k),
        })
    }) else {
        return (0, BooleanBuffer::new_unset(0));
    };
    let mut used = BooleanBufferBuilder::new(max - min + 1);
    used.append_n(max - min + 1, false);
    valid().for_each(|k| used.set_bit(k - min, true));
    (min, used.finish())
}

/// Equivalent to [`garbage_collect_dictionary`] but without requiring casting to a specific key type.
pub fn garbage_collect_any_dictionary(
    dictionary: &dyn AnyDictionaryArray,
) -> Result<ArrayRef, ArrowError> {
    let dictionary: &dyn Array = dictionary;
    downcast_dictionary_array!(
        dictionary => garbage_collect_dictionary(dictionary).map(|dict| Arc::new(dict) as ArrayRef),
        _ => unreachable!("have a dictionary array")
    )
}

/// A best effort interner that maintains a fixed number of buckets
/// and interns keys based on their hash value
///
/// Hash collisions will result in replacement
struct Interner<'a, V> {
    state: RandomState,
    buckets: Vec<Option<InternerBucket<'a, V>>>,
    shift: u32,
}

/// A single bucket in [`Interner`].
type InternerBucket<'a, V> = (Option<&'a [u8]>, V);

impl<'a, V> Interner<'a, V> {
    /// Capacity controls the number of unique buckets allocated within the Interner
    ///
    /// A larger capacity reduces the probability of hash collisions, and should be set
    /// based on an approximation of the upper bound of unique values
    fn new(capacity: usize) -> Self {
        // Add additional buckets to help reduce collisions
        let shift = (capacity as u64 + 128).leading_zeros();
        let num_buckets = (u64::MAX >> shift) as usize;
        let buckets = (0..num_buckets.saturating_add(1)).map(|_| None).collect();
        Self {
            // A fixed seed to ensure deterministic behaviour
            state: RandomState::with_seeds(0, 0, 0, 0),
            buckets,
            shift,
        }
    }

    fn intern<F: FnOnce() -> Result<V, E>, E>(
        &mut self,
        new: Option<&'a [u8]>,
        f: F,
    ) -> Result<&V, E> {
        let hash = self.state.hash_one(new);
        let bucket_idx = hash >> self.shift;
        Ok(match &mut self.buckets[bucket_idx as usize] {
            Some((current, v)) => {
                if *current != new {
                    *v = f()?;
                    *current = new;
                }
                v
            }
            slot => &slot.insert((new, f()?)).1,
        })
    }
}

// Sparse hashing pays off only when retained values greatly outnumber key lookups.
pub(crate) const MAX_DENSE_MAPPING_VALUES_PER_ROW: usize = 256;

pub(crate) enum KeyMapping<K: ArrowDictionaryKeyType> {
    Dense(Vec<K::Native>),
    Sparse(HashMap<usize, K::Native, RandomState>),
}

impl<K: ArrowDictionaryKeyType> KeyMapping<K> {
    fn new_dense(len: usize) -> Self {
        Self::Dense(vec![K::Native::ZERO; len])
    }

    fn new_sparse(capacity: usize) -> Self {
        Self::Sparse(HashMap::with_capacity_and_hasher(
            capacity,
            RandomState::with_seeds(0, 0, 0, 0),
        ))
    }

    fn insert(&mut self, old_key: usize, new_key: K::Native) {
        match self {
            Self::Dense(mapping) => mapping[old_key] = new_key,
            Self::Sparse(mapping) => {
                mapping.insert(old_key, new_key);
            }
        }
    }

    #[inline]
    pub fn get(&self, old_key: usize) -> Option<K::Native> {
        match self {
            Self::Dense(mapping) => mapping.get(old_key).copied(),
            Self::Sparse(mapping) => mapping.get(&old_key).copied(),
        }
    }
}

pub(crate) struct MergedDictionaries<K: ArrowDictionaryKeyType> {
    /// Maps each input dictionary key to its merged key.
    pub key_mappings: Vec<KeyMapping<K>>,
    /// The new values
    pub values: ArrayRef,
}

/// Performs a cheap, pointer-based comparison of two byte array
///
/// See [`ScalarBuffer::ptr_eq`]
fn bytes_ptr_eq<T: ByteArrayType>(a: &dyn Array, b: &dyn Array) -> bool {
    match (a.as_bytes_opt::<T>(), b.as_bytes_opt::<T>()) {
        (Some(a), Some(b)) => {
            let values_eq = a.values().ptr_eq(b.values()) && a.offsets().ptr_eq(b.offsets());
            match (a.nulls(), b.nulls()) {
                (Some(a), Some(b)) => values_eq && a.inner().ptr_eq(b.inner()),
                (None, None) => values_eq,
                _ => false,
            }
        }
        _ => false,
    }
}

/// Returns `true` if two child value arrays have the same layout and backing buffers.
///
/// This first checks whether the [`ArrayRef`]s point to the same allocation, then uses
/// direct buffer comparisons for byte arrays and [`arrow_data::ArrayData::ptr_eq`] for
/// other types.
///
/// This checks storage identity, not logical equality. Arrays with equal values in
/// different buffers return `false`. Arrays with no allocated storage, such as two empty
/// primitive arrays built from empty `Vec`s or two [`arrow_array::NullArray`]s of the same
/// length, return `true`.
pub(crate) fn child_values_ptr_eq(left: &ArrayRef, right: &ArrayRef) -> bool {
    if Arc::ptr_eq(left, right) {
        return true;
    }

    match left.data_type() {
        DataType::Utf8 => bytes_ptr_eq::<Utf8Type>(left.as_ref(), right.as_ref()),
        DataType::LargeUtf8 => bytes_ptr_eq::<LargeUtf8Type>(left.as_ref(), right.as_ref()),
        DataType::Binary => bytes_ptr_eq::<BinaryType>(left.as_ref(), right.as_ref()),
        DataType::LargeBinary => bytes_ptr_eq::<LargeBinaryType>(left.as_ref(), right.as_ref()),
        _ => left.to_data().ptr_eq(&right.to_data()),
    }
}

/// A type-erased function that compares two array for pointer equality
type PtrEq = fn(&dyn Array, &dyn Array) -> bool;

/// A weak heuristic of whether to merge dictionary values that aims to only
/// perform the expensive merge computation when it is likely to yield at least
/// some return over the naive approach used by MutableArrayData
///
/// `len` is the total length of the merged output
///
/// Returns `(should_merge, has_overflow, shared_values)` where:
/// - `should_merge`: whether dictionary values should be merged
/// - `has_overflow`: whether the combined dictionary values would overflow the key type
/// - `shared_values`: whether every dictionary's values array has the same length and buffers as
///   the first one's, compared by buffers for byte and primitive values and by [`Arc`] otherwise
pub(crate) fn should_merge_dictionary_values<K: ArrowDictionaryKeyType>(
    dictionaries: &[&DictionaryArray<K>],
    len: usize,
) -> (bool, bool, bool) {
    use DataType::*;
    let first_values = dictionaries[0].values().as_ref();
    let ptr_eq: PtrEq = match first_values.data_type() {
        Utf8 => bytes_ptr_eq::<Utf8Type>,
        LargeUtf8 => bytes_ptr_eq::<LargeUtf8Type>,
        Binary => bytes_ptr_eq::<BinaryType>,
        LargeBinary => bytes_ptr_eq::<LargeBinaryType>,
        dt => {
            if !dt.is_primitive() {
                let first_values = dictionaries[0].values();
                return (
                    false,
                    K::Native::from_usize(dictionaries.iter().map(|d| d.values().len()).sum())
                        .is_none(),
                    dictionaries
                        .iter()
                        .skip(1)
                        .all(|d| Arc::ptr_eq(first_values, d.values())),
                );
            }
            |a, b| a.to_data().ptr_eq(&b.to_data())
        }
    };

    let mut single_dictionary = true;
    let mut total_values = first_values.len();
    for dict in dictionaries.iter().skip(1) {
        let values = dict.values().as_ref();
        total_values += values.len();
        if single_dictionary {
            single_dictionary = ptr_eq(first_values, values)
        }
    }

    let overflow = K::Native::from_usize(total_values).is_none();
    let values_exceed_length = total_values >= len;

    (
        !single_dictionary && (overflow || values_exceed_length),
        overflow,
        single_dictionary,
    )
}

/// Given an array of dictionaries and an optional key mask compute a values array
/// containing referenced values, along with mappings from the [`DictionaryArray`]
/// keys to the new keys within this values array. Best-effort will be made to ensure
/// that the dictionary values are unique
///
/// This method is meant to be very fast and the output dictionary values
/// may not be unique, unlike `GenericByteDictionaryBuilder` which is slower
/// but produces unique values. `key_lookups` is the number of times each
/// input's keys will be remapped, and defaults to the input length.
pub(crate) fn merge_dictionary_values<K: ArrowDictionaryKeyType>(
    dictionaries: &[&DictionaryArray<K>],
    masks: Option<&[BooleanBuffer]>,
    key_lookups: Option<&[usize]>,
) -> Result<MergedDictionaries<K>, ArrowError> {
    let mut num_values = 0;

    let mut values_arrays = Vec::with_capacity(dictionaries.len());
    let mut value_slices = Vec::with_capacity(dictionaries.len());

    for (idx, dictionary) in dictionaries.iter().enumerate() {
        let mask = masks.and_then(|m| m.get(idx));
        let key_mask_owned;
        let key_mask = match (dictionary.nulls(), mask) {
            (Some(n), None) => Some(n.inner()),
            (None, Some(n)) => Some(n),
            (Some(n), Some(m)) => {
                key_mask_owned = n.inner() & m;
                Some(&key_mask_owned)
            }
            (None, None) => None,
        };
        let keys = dictionary.keys().values();
        let values = dictionary.values().as_ref();
        let lookups = key_lookups.map_or(keys.len(), |lookups| lookups[idx]);
        let use_sparse_mapping =
            values.len() > lookups.saturating_mul(MAX_DENSE_MAPPING_VALUES_PER_ROW);

        let selected_values = if use_sparse_mapping {
            let referenced_keys = compute_referenced_keys(keys, key_mask);
            let len = referenced_keys.len();
            get_selected_values(values, referenced_keys.into_iter(), len)
        } else {
            let values_mask = compute_values_mask(keys, key_mask, values.len());
            let len = values_mask.count_set_bits();
            get_selected_values(values, values_mask.set_indices(), len)
        };
        num_values += selected_values.len();
        value_slices.push((selected_values, use_sparse_mapping));
        values_arrays.push(values)
    }

    // Map from value to new index
    let mut interner = Interner::new(num_values);
    // Interleave indices for new values array
    let mut indices = Vec::with_capacity(num_values);

    // Compute the mapping for each dictionary
    let key_mappings = dictionaries
        .iter()
        .enumerate()
        .zip(value_slices)
        .map(
            |((dictionary_idx, dictionary), (values, use_sparse_mapping))| {
                let mut mapping = match use_sparse_mapping {
                    true => KeyMapping::new_sparse(values.len()),
                    false => KeyMapping::new_dense(dictionary.values().len()),
                };

                for (value_idx, value) in values {
                    let new_key =
                        *interner.intern(value, || match K::Native::from_usize(indices.len()) {
                            Some(idx) => {
                                indices.push((dictionary_idx, value_idx));
                                Ok(idx)
                            }
                            None => Err(ArrowError::DictionaryKeyOverflowError),
                        })?;
                    mapping.insert(value_idx, new_key);
                }
                Ok(mapping)
            },
        )
        .collect::<Result<Vec<_>, ArrowError>>()?;

    Ok(MergedDictionaries {
        key_mappings,
        values: interleave(&values_arrays, &indices)?,
    })
}

/// Merges referenced entries from multiple dictionary values arrays.
///
/// `values_masks[i]` corresponds to `values_arrays[i]`, with each set bit identifying a
/// value to retain. Returns the merged values and a mapping from each source value index
/// to its index in the merged array. Mapping entries for unreferenced values are zero and
/// must not be used.
///
/// Referenced values are gathered without hashing when their count fits in `K`'s key space,
/// preserving duplicates across sources. Otherwise, values are deduplicated on a best-effort
/// basis to avoid key overflow.
pub(crate) fn merge_dictionary_values_with_masks<K: ArrowDictionaryKeyType>(
    values_arrays: &[&dyn Array],
    values_masks: &[BooleanBuffer],
) -> Result<MergedDictionaries<K>, ArrowError> {
    assert_eq!(values_arrays.len(), values_masks.len());
    let num_values = values_masks.iter().map(BooleanBuffer::count_set_bits).sum();

    // Dictionary values need not be unique. Avoid hashing when the referenced value count
    // fits in `K`'s key space, and only deduplicate to avoid overflow.
    if num_values == 0 || K::Native::from_usize(num_values - 1).is_some() {
        let zero = K::Native::from_usize(0).unwrap();
        let mut indices = Vec::with_capacity(num_values);
        let key_mappings = values_arrays
            .iter()
            .zip(values_masks)
            .enumerate()
            .map(|(dictionary_idx, (values, mask))| {
                let mut mapping = vec![zero; values.len()];
                for value_idx in mask.set_indices() {
                    mapping[value_idx] = K::Native::from_usize(indices.len()).unwrap();
                    indices.push((dictionary_idx, value_idx));
                }
                KeyMapping::Dense(mapping)
            })
            .collect();
        return Ok(MergedDictionaries {
            key_mappings,
            values: interleave(values_arrays, &indices)?,
        });
    }

    let value_slices = values_arrays
        .iter()
        .zip(values_masks)
        .map(|(values, mask)| {
            let len = mask.count_set_bits();
            get_selected_values(*values, mask.set_indices(), len)
        })
        .collect::<Vec<_>>();
    let mut interner = Interner::new(num_values);
    let mut indices = Vec::with_capacity(num_values);

    let key_mappings = values_arrays
        .iter()
        .enumerate()
        .zip(value_slices)
        .map(|((dictionary_idx, value_array), values)| {
            let zero = K::Native::ZERO;
            let mut mapping = vec![zero; value_array.len()];

            for (value_idx, value) in values {
                mapping[value_idx] =
                    *interner.intern(value, || match K::Native::from_usize(indices.len()) {
                        Some(idx) => {
                            indices.push((dictionary_idx, value_idx));
                            Ok(idx)
                        }
                        None => Err(ArrowError::DictionaryKeyOverflowError),
                    })?;
            }
            Ok(KeyMapping::Dense(mapping))
        })
        .collect::<Result<Vec<_>, ArrowError>>()?;

    Ok(MergedDictionaries {
        key_mappings,
        values: interleave(values_arrays, &indices)?,
    })
}

/// Returns the unique dictionary keys referenced by the selected rows.
///
/// Sorting makes repeated keys adjacent for deduplication and preserves the
/// ascending dictionary-key order of the dense mask path. This keeps the sparse
/// and dense paths' merged values ordered consistently.
fn compute_referenced_keys<K: ArrowNativeType>(
    keys: &ScalarBuffer<K>,
    mask: Option<&BooleanBuffer>,
) -> Vec<usize> {
    let mut indices = match mask {
        Some(mask) => mask
            .set_indices()
            .map(|idx| keys[idx].as_usize())
            .collect::<Vec<_>>(),
        None => keys.iter().map(|key| key.as_usize()).collect(),
    };
    indices.sort_unstable();
    indices.dedup();
    indices
}

/// Return a mask identifying the values that are referenced by keys in `dictionary`
/// at the positions indicated by `selection`
fn compute_values_mask<K: ArrowNativeType>(
    keys: &ScalarBuffer<K>,
    mask: Option<&BooleanBuffer>,
    max_key: usize,
) -> BooleanBuffer {
    let mut builder = BooleanBufferBuilder::new(max_key);
    builder.advance(max_key);

    match mask {
        Some(n) => n
            .set_indices()
            .for_each(|idx| builder.set_bit(keys[idx].as_usize(), true)),
        None => keys
            .iter()
            .for_each(|k| builder.set_bit(k.as_usize(), true)),
    }
    builder.finish()
}

fn selected_primitives_to_bytes<T: ArrowPrimitiveType, I: Iterator<Item = usize>>(
    array: &PrimitiveArray<T>,
    indices: I,
    len: usize,
) -> Vec<(usize, Option<&[u8]>)>
where
    T::Native: ToByteSlice,
{
    let mut out = Vec::with_capacity(len);
    let values = array.values();
    for idx in indices {
        out.push((
            idx,
            array.is_valid(idx).then_some(values[idx].to_byte_slice()),
        ))
    }
    out
}

macro_rules! selected_primitive_to_bytes_helper {
    ($t:ty, $array:expr, $indices:expr, $len:expr) => {
        selected_primitives_to_bytes::<$t, _>($array.as_primitive(), $indices, $len)
    };
}

fn get_selected_values<I: Iterator<Item = usize>>(
    array: &dyn Array,
    indices: I,
    len: usize,
) -> Vec<(usize, Option<&[u8]>)> {
    downcast_primitive! {
        array.data_type() => (selected_primitive_to_bytes_helper, array, indices, len),
        DataType::Utf8 => selected_bytes(array.as_string::<i32>(), indices, len),
        DataType::LargeUtf8 => selected_bytes(array.as_string::<i64>(), indices, len),
        DataType::Binary => selected_bytes(array.as_binary::<i32>(), indices, len),
        DataType::LargeBinary => selected_bytes(array.as_binary::<i64>(), indices, len),
        _ => unimplemented!("Dictionary merging for type {} is not implemented", array.data_type()),
    }
}

fn selected_bytes<T: ByteArrayType, I: Iterator<Item = usize>>(
    array: &GenericByteArray<T>,
    indices: I,
    len: usize,
) -> Vec<(usize, Option<&[u8]>)> {
    let mut out = Vec::with_capacity(len);
    for idx in indices {
        out.push((
            idx,
            array.is_valid(idx).then_some(array.value(idx).as_ref()),
        ))
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow_array::cast::as_string_array;
    use arrow_array::types::{Int8Type, Int32Type, UInt8Type};
    use arrow_array::{
        ArrayRef, DictionaryArray, Int8Array, Int32Array, ListArray, ListViewArray, NullArray,
        RunArray, StringArray, StringViewArray, UInt8Array, UnionArray,
    };
    use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer};
    use arrow_schema::{Field, UnionFields};
    use std::sync::Arc;

    fn assert_mapping(mapping: &KeyMapping<Int32Type>, expected: &[i32]) {
        let KeyMapping::Dense(actual) = mapping else {
            panic!("expected a dense mapping");
        };
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_child_values_ptr_eq_accepts_reusable_value_mapping() {
        let dictionary = DictionaryArray::<Int8Type>::new(
            Int8Array::from(vec![0, 1]),
            Arc::new(StringArray::from(vec!["a", "b"])),
        );
        let same_values = Arc::clone(dictionary.values());

        assert!(Arc::ptr_eq(dictionary.values(), &same_values));
        assert!(child_values_ptr_eq(dictionary.values(), &same_values));

        let shared_values = StringArray::from(vec!["a", "b"]);
        let first_dictionary = DictionaryArray::<Int8Type>::new(
            Int8Array::from(vec![0, 1]),
            Arc::new(shared_values.clone()),
        );
        let cloned_dictionary =
            DictionaryArray::<Int8Type>::new(Int8Array::from(vec![0, 1]), Arc::new(shared_values));

        assert!(!Arc::ptr_eq(
            first_dictionary.values(),
            cloned_dictionary.values()
        ));
        assert!(child_values_ptr_eq(
            first_dictionary.values(),
            cloned_dictionary.values()
        ));

        // Run boundaries do not affect whether the child value mapping can be reused.
        let run_values = StringArray::from(vec!["a", "b"]);
        let first_runs =
            RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1, 3]), &run_values).unwrap();
        let second_runs =
            RunArray::<Int32Type>::try_new(&Int32Array::from(vec![2, 3]), &run_values).unwrap();

        assert!(!Arc::ptr_eq(first_runs.values(), second_runs.values()));
        assert!(child_values_ptr_eq(
            first_runs.values(),
            second_runs.values()
        ));

        // Arrays without allocated buffers still have a reusable value mapping.
        let empty_left: ArrayRef = Arc::new(Int32Array::from(Vec::<i32>::new()));
        let empty_right: ArrayRef = Arc::new(Int32Array::from(Vec::<i32>::new()));
        assert!(child_values_ptr_eq(&empty_left, &empty_right));

        let null_left: ArrayRef = Arc::new(NullArray::new(3));
        let null_right: ArrayRef = Arc::new(NullArray::new(3));
        assert!(child_values_ptr_eq(&null_left, &null_right));
    }

    #[test]
    fn test_child_values_ptr_eq_rejects_different_storage_or_layout() {
        let independent_left: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        let independent_right: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));

        assert!(!child_values_ptr_eq(&independent_left, &independent_right));

        let storage = Int32Array::from(vec![1, 2, 3]);
        let prefix: ArrayRef = Arc::new(storage.slice(0, 2));
        let shifted: ArrayRef = Arc::new(storage.slice(1, 2));
        let shorter: ArrayRef = Arc::new(storage.slice(0, 1));

        assert!(!child_values_ptr_eq(&prefix, &shifted));
        assert!(!child_values_ptr_eq(&prefix, &shorter));
    }

    #[test]
    fn test_child_values_ptr_eq_rejects_different_nested_or_view_storage() {
        // Shared parent metadata is insufficient when child or payload storage differs.
        let list_field = Arc::new(Field::new_list_field(DataType::Int32, false));
        let shared_offsets = OffsetBuffer::new(vec![0_i32, 2].into());
        let first_list: ArrayRef = Arc::new(ListArray::new(
            Arc::clone(&list_field),
            shared_offsets.clone(),
            Arc::new(Int32Array::from(vec![1, 2])),
            None,
        ));
        let second_list: ArrayRef = Arc::new(ListArray::new(
            list_field,
            shared_offsets,
            Arc::new(Int32Array::from(vec![1, 3])),
            None,
        ));
        assert!(!child_values_ptr_eq(&first_list, &second_list));

        let first_payload: &[u8] = b"same payload one";
        let second_payload: &[u8] = b"same payload two";
        let view = arrow_data::ByteView::new(first_payload.len() as u32, &first_payload[..4]);
        let shared_views = ScalarBuffer::from(vec![view.into()]);
        let first_view: ArrayRef = Arc::new(StringViewArray::new(
            shared_views.clone(),
            vec![Buffer::from_slice_ref(first_payload)],
            None,
        ));
        let second_view: ArrayRef = Arc::new(StringViewArray::new(
            shared_views,
            vec![Buffer::from_slice_ref(second_payload)],
            None,
        ));
        assert!(!child_values_ptr_eq(&first_view, &second_view));
    }

    #[test]
    fn test_garbage_collect_i32_dictionary() {
        let values = StringArray::from_iter_values(["a", "b", "c", "d"]);
        let keys = Int32Array::from_iter_values([0, 1, 1, 3, 0, 0, 1]);
        let dict = DictionaryArray::<Int32Type>::new(keys, Arc::new(values));

        // Only "a", "b", "d" are referenced, "c" is not
        let gc = garbage_collect_dictionary(&dict).unwrap();

        let expected_values = StringArray::from_iter_values(["a", "b", "d"]);
        let expected_keys = Int32Array::from_iter_values([0, 1, 1, 2, 0, 0, 1]);
        let expected = DictionaryArray::<Int32Type>::new(expected_keys, Arc::new(expected_values));

        assert_eq!(gc, expected);
    }

    #[test]
    fn test_garbage_collect_any_dictionary() {
        let values = StringArray::from_iter_values(["a", "b", "c", "d"]);
        let keys = Int32Array::from_iter_values([0, 1, 1, 3, 0, 0, 1]);
        let dict = DictionaryArray::<Int32Type>::new(keys, Arc::new(values));

        let gc = garbage_collect_any_dictionary(&dict).unwrap();

        let expected_values = StringArray::from_iter_values(["a", "b", "d"]);
        let expected_keys = Int32Array::from_iter_values([0, 1, 1, 2, 0, 0, 1]);
        let expected = DictionaryArray::<Int32Type>::new(expected_keys, Arc::new(expected_values));

        assert_eq!(gc.as_ref(), &expected);
    }

    #[test]
    fn test_garbage_collect_with_nulls() {
        let values = StringArray::from_iter_values(["a", "b", "c"]);
        let keys = Int8Array::from(vec![Some(2), None, Some(0)]);
        let dict = DictionaryArray::<Int8Type>::new(keys, Arc::new(values));

        let gc = garbage_collect_dictionary(&dict).unwrap();

        let expected_values = StringArray::from_iter_values(["a", "c"]);
        let expected_keys = Int8Array::from(vec![Some(1), None, Some(0)]);
        let expected = DictionaryArray::<Int8Type>::new(expected_keys, Arc::new(expected_values));

        assert_eq!(gc, expected);
    }

    #[test]
    fn test_garbage_collect_empty_dictionary() {
        let values = StringArray::from_iter_values::<&str, _>([]);
        let keys = Int32Array::from_iter_values([]);
        let dict = DictionaryArray::<Int32Type>::new(keys, Arc::new(values));

        let gc = garbage_collect_dictionary(&dict).unwrap();

        assert_eq!(gc, dict);
    }

    #[test]
    fn test_garbage_collect_dictionary_all_unreferenced() {
        let values = StringArray::from_iter_values(["a", "b", "c"]);
        let keys = Int32Array::from(vec![None, None, None]);
        let dict = DictionaryArray::<Int32Type>::new(keys, Arc::new(values));

        let gc = garbage_collect_dictionary(&dict).unwrap();

        // All keys are null, so dictionary values can be empty
        let expected_values = StringArray::from_iter_values::<&str, _>([]);
        let expected_keys = Int32Array::from(vec![None, None, None]);
        let expected = DictionaryArray::<Int32Type>::new(expected_keys, Arc::new(expected_values));

        assert_eq!(gc, expected);
    }

    #[test]
    fn test_garbage_collect_sliced_large_dictionary() {
        let values = StringArray::from_iter_values((0..10_000).map(|i| format!("val_{i}")));
        let mut keys = vec![Some(0_i32); 10_000];
        keys[5_000] = Some(5_003);
        keys[5_001] = None;
        keys[5_002] = Some(5_001);
        keys[5_003] = Some(5_003);
        let dict = DictionaryArray::<Int32Type>::new(Int32Array::from(keys), Arc::new(values));

        let sliced = dict.slice(5_000, 4);
        let gc = garbage_collect_dictionary(&sliced).unwrap();
        gc.to_data().validate_full().unwrap();

        let expected_values = StringArray::from_iter_values(["val_5001", "val_5003"]);
        let expected_keys = Int32Array::from(vec![Some(1), None, Some(0), Some(1)]);
        let expected = DictionaryArray::<Int32Type>::new(expected_keys, Arc::new(expected_values));

        assert_eq!(gc, expected);
    }

    #[test]
    fn test_garbage_collect_dense_union_shared_child_rows() {
        // Union rows 0, 2, 3 share child row 0; unreferenced row 1 points to child row 1.
        let fields = UnionFields::try_new([0], [Field::new("a", DataType::Int32, false)]).unwrap();
        let union = UnionArray::try_new(
            fields,
            vec![0_i8; 4].into(),
            Some(vec![0, 1, 0, 0].into()),
            vec![Arc::new(Int32Array::from(vec![42, 99])) as ArrayRef],
        )
        .unwrap();
        let keys = Int32Array::from_iter_values([0, 2, 3]);
        let dict = DictionaryArray::<Int32Type>::new(keys, Arc::new(union));

        let gc = garbage_collect_dictionary(&dict).unwrap();
        gc.to_data().validate_full().unwrap();

        assert_eq!(gc.keys().values(), &[0, 1, 2]);
        let gc_union = gc.values().as_union();
        assert_eq!(gc_union.len(), 3);
        let child = gc_union.child(0).as_primitive::<Int32Type>();
        assert_eq!(child.values(), &[42]);
        assert_eq!(gc_union.offsets().unwrap().as_ref(), &[0, 0, 0]);
    }

    #[test]
    fn test_garbage_collect_list_view_overlapping_ranges() {
        // Value 0: [10, 20, 30], Value 1 (unreferenced): [40, 50], Value 2: [20, 30].
        let field = Arc::new(Field::new_list_field(DataType::Int32, false));
        let list_view = ListViewArray::new(
            field,
            vec![0, 3, 1].into(),
            vec![3, 2, 2].into(),
            Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50])),
            None,
        );
        let keys = Int32Array::from_iter_values([0, 2, 0]);
        let dict = DictionaryArray::<Int32Type>::new(keys, Arc::new(list_view));

        let gc = garbage_collect_dictionary(&dict).unwrap();
        gc.to_data().validate_full().unwrap();

        assert_eq!(gc.keys().values(), &[0, 1, 0]);
        let gc_list_view = gc.values().as_list_view::<i32>();
        assert_eq!(gc_list_view.len(), 2);
        // Overlapping values keep sharing the same child rows; unreferenced [40, 50] are dropped.
        assert_eq!(
            gc_list_view.values().as_primitive::<Int32Type>().values(),
            &[10, 20, 30]
        );
        assert_eq!(gc_list_view.offsets().as_ref(), &[0, 1]);
        assert_eq!(gc_list_view.sizes().as_ref(), &[3, 2]);
    }

    #[test]
    fn test_garbage_collect_run_end_encoded_values() {
        // Two runs: 5 copies of "a", then 3 copies of "b".
        let runs = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![5, 8]),
            &StringArray::from(vec!["a", "b"]),
        )
        .unwrap();
        // Keys select non-adjacent rows from the first run and one from the second run.
        let keys = Int32Array::from_iter_values([0, 2, 4, 6]);
        let dict = DictionaryArray::<Int32Type>::new(keys, Arc::new(runs));

        let gc = garbage_collect_dictionary(&dict).unwrap();
        gc.to_data().validate_full().unwrap();

        assert_eq!(gc.keys().values(), &[0, 1, 2, 3]);
        let gc_runs = gc.values().as_run::<Int32Type>();
        assert_eq!(gc_runs.len(), 4);
        // Non-adjacent rows from the first run stay merged into one run.
        assert_eq!(gc_runs.run_ends().values(), &[3, 4]);
        assert_eq!(
            as_string_array(gc_runs.values().as_ref())
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("a"), Some("b")]
        );
    }

    #[test]
    fn test_garbage_collect_edge_cases() {
        // Already compact: all values referenced in non-ascending order.
        let values = StringArray::from_iter_values(["a", "b", "c"]);
        let keys = Int32Array::from_iter_values([2, 0, 1]);
        let compact = DictionaryArray::<Int32Type>::new(keys, Arc::new(values));
        let gc = garbage_collect_dictionary(&compact).unwrap();
        assert_eq!(gc, compact);
        assert!(Arc::ptr_eq(gc.values(), compact.values()));

        // Empty keys with non-empty values.
        let values = StringArray::from_iter_values(["a", "b", "c"]);
        let keys = Int32Array::from_iter_values([]);
        let empty_keys = DictionaryArray::<Int32Type>::new(keys, Arc::new(values));
        let gc = garbage_collect_dictionary(&empty_keys).unwrap();
        assert_eq!(gc.len(), 0);
        assert_eq!(gc.values().len(), 0);

        // Non-zero minimum key with contiguous referenced range.
        let values = StringArray::from_iter_values(["a", "b", "c", "d", "e"]);
        let keys = UInt8Array::from_iter_values([2, 3, 2]);
        let shifted = DictionaryArray::<UInt8Type>::new(keys, Arc::new(values));
        let gc = garbage_collect_dictionary(&shifted).unwrap();
        let expected = DictionaryArray::<UInt8Type>::new(
            UInt8Array::from_iter_values([0, 1, 0]),
            Arc::new(StringArray::from_iter_values(["c", "d"])),
        );
        assert_eq!(gc, expected);
    }

    #[test]
    fn test_merge_strings() {
        let a = DictionaryArray::<Int32Type>::from_iter(["a", "b", "a", "b", "d", "c", "e"]);
        let b = DictionaryArray::<Int32Type>::from_iter(["c", "f", "c", "d", "a", "d"]);
        let merged = merge_dictionary_values(&[&a, &b], None, None).unwrap();

        let values = as_string_array(merged.values.as_ref());
        let actual: Vec<_> = values.iter().map(Option::unwrap).collect();
        assert_eq!(&actual, &["a", "b", "d", "c", "e", "f"]);

        assert_eq!(merged.key_mappings.len(), 2);
        assert_mapping(&merged.key_mappings[0], &[0, 1, 2, 3, 4]);
        assert_mapping(&merged.key_mappings[1], &[3, 5, 2, 0]);

        let a_slice = a.slice(1, 4);
        let merged = merge_dictionary_values(&[&a_slice, &b], None, None).unwrap();

        let values = as_string_array(merged.values.as_ref());
        let actual: Vec<_> = values.iter().map(Option::unwrap).collect();
        assert_eq!(&actual, &["a", "b", "d", "c", "f"]);

        assert_eq!(merged.key_mappings.len(), 2);
        assert_mapping(&merged.key_mappings[0], &[0, 1, 2, 0, 0]);
        assert_mapping(&merged.key_mappings[1], &[3, 4, 2, 0]);

        // Mask out only ["b", "b", "d"] from a
        let a_mask = BooleanBuffer::from_iter([false, true, false, true, true, false, false]);
        let b_mask = BooleanBuffer::new_set(b.len());
        let merged = merge_dictionary_values(&[&a, &b], Some(&[a_mask, b_mask]), None).unwrap();

        let values = as_string_array(merged.values.as_ref());
        let actual: Vec<_> = values.iter().map(Option::unwrap).collect();
        assert_eq!(&actual, &["b", "d", "c", "f", "a"]);

        assert_eq!(merged.key_mappings.len(), 2);
        assert_mapping(&merged.key_mappings[0], &[0, 0, 1, 0, 0]);
        assert_mapping(&merged.key_mappings[1], &[2, 3, 1, 4]);
    }

    #[test]
    fn test_merge_dictionary_values_with_masks() {
        let first = StringArray::from_iter_values(["a", "unused-a", "shared"]);
        let second = StringArray::from_iter_values(["shared", "b", "unused-b"]);
        let values = [&first as &dyn Array, &second as &dyn Array];
        let masks = [
            BooleanBuffer::from_iter([true, false, true]),
            BooleanBuffer::from_iter([true, true, false]),
        ];

        let merged = merge_dictionary_values_with_masks::<Int32Type>(&values, &masks).unwrap();

        let expected = StringArray::from_iter_values(["a", "shared", "shared", "b"]);
        assert_eq!(merged.values.as_ref(), &expected);
        assert_mapping(&merged.key_mappings[0], &[0, 0, 1]);
        assert_mapping(&merged.key_mappings[1], &[2, 3, 0]);
    }

    #[test]
    fn test_merge_nulls() {
        let buffer = Buffer::from(b"helloworldbingohelloworld");
        let offsets = OffsetBuffer::from_lengths([5, 5, 5, 5, 5]);
        let nulls = NullBuffer::from(vec![true, false, true, true, true]);
        let values = StringArray::new(offsets, buffer, Some(nulls));

        let key_values = vec![1, 2, 3, 1, 8, 2, 3];
        let key_nulls = NullBuffer::from(vec![true, true, false, true, false, true, true]);
        let keys = Int32Array::new(key_values.into(), Some(key_nulls));
        let a = DictionaryArray::new(keys, Arc::new(values));
        // [NULL, "bingo", NULL, NULL, NULL, "bingo", "hello"]

        let b = DictionaryArray::new(Int32Array::new_null(10), Arc::new(StringArray::new_null(0)));

        let merged = merge_dictionary_values(&[&a, &b], None, None).unwrap();
        let expected = StringArray::from(vec![None, Some("bingo"), Some("hello")]);
        assert_eq!(merged.values.as_ref(), &expected);
        assert_eq!(merged.key_mappings.len(), 2);
        assert_mapping(&merged.key_mappings[0], &[0, 0, 1, 2, 0]);
        assert_mapping(&merged.key_mappings[1], &[]);
    }

    #[test]
    fn test_merge_keys_smaller() {
        let values = StringArray::from_iter_values(["a", "b"]);
        let keys = Int32Array::from_iter_values([1]);
        let a = DictionaryArray::new(keys, Arc::new(values));

        let merged = merge_dictionary_values(&[&a], None, None).unwrap();
        let expected = StringArray::from(vec!["b"]);
        assert_eq!(merged.values.as_ref(), &expected);
    }

    #[test]
    fn test_compute_referenced_keys_preserves_dense_order() {
        let keys = Int32Array::from_iter_values([999, 1, 500, 1, 999]);

        let actual = compute_referenced_keys(keys.values(), None);

        assert_eq!(actual, vec![1, 500, 999]);
    }

    #[test]
    fn test_sparse_gate_counts_key_lookups() {
        let values: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..8 * MAX_DENSE_MAPPING_VALUES_PER_ROW).map(|idx| idx.to_string()),
        ));
        let is_sparse = |dictionary: &DictionaryArray<Int32Type>,
                         masks: Option<&[BooleanBuffer]>,
                         lookups: Option<&[usize]>| {
            let merged = merge_dictionary_values(&[dictionary], masks, lookups).unwrap();
            matches!(merged.key_mappings[0], KeyMapping::Sparse(_))
        };

        // One valid row of ten is over the gate by selected rows, but concat remaps all ten.
        let keys = Int32Array::from_iter((0..10).map(|idx| (idx == 0).then_some(999)));
        let mostly_null = DictionaryArray::new(keys, Arc::clone(&values));
        assert!(!is_sparse(&mostly_null, None, None));

        // Seven lookups stay under the gate, keeping the sparse path.
        let keys = Int32Array::from_iter_values([999; 7]);
        let short = DictionaryArray::new(keys, Arc::clone(&values));
        assert!(is_sparse(&short, None, None));

        // Interleave may look up the selected row more than once.
        let mask = BooleanBuffer::collect_bool(7, |idx| idx == 0);
        assert!(!is_sparse(
            &short,
            Some(std::slice::from_ref(&mask)),
            Some(&[10]),
        ));
        assert!(is_sparse(&short, Some(&[mask]), Some(&[7])));
    }

    #[test]
    fn test_merge_oversized_dictionary_slice() {
        let values_len = 4 * MAX_DENSE_MAPPING_VALUES_PER_ROW + 1;
        let values = StringArray::from_iter_values((0..values_len).map(|idx| idx.to_string()));
        let last = values_len as i32 - 1;
        let keys = Int32Array::from(vec![Some(last), None, Some(1), Some(last)]);
        let dictionary = DictionaryArray::new(keys, Arc::new(values));

        let merged = merge_dictionary_values(&[&dictionary], None, None).unwrap();
        let values = as_string_array(merged.values.as_ref());
        let actual = values.iter().collect::<Vec<_>>();
        let last_value = last.to_string();

        assert_eq!(actual, vec![Some("1"), Some(last_value.as_str())]);
        assert!(matches!(merged.key_mappings[0], KeyMapping::Sparse(_)));
        assert_eq!(merged.key_mappings[0].get(1), Some(0));
        assert_eq!(merged.key_mappings[0].get(last as usize), Some(1));
        assert_eq!(merged.key_mappings[0].get(500), None);
    }

    #[test]
    fn test_merge_sparse_dictionary_overflow() {
        const UNIQUE_VALUES: usize = u8::MAX as usize + 2;

        // One sparse value per dictionary exceeds the 256 values representable by UInt8.
        let dictionaries = (0..UNIQUE_VALUES)
            .map(|dictionary_idx| {
                let values = StringArray::from_iter_values(
                    (0..=MAX_DENSE_MAPPING_VALUES_PER_ROW)
                        .map(|value_idx| format!("{dictionary_idx}-{value_idx}")),
                );
                let keys = UInt8Array::from_iter_values([0]);
                DictionaryArray::<UInt8Type>::new(keys, Arc::new(values))
            })
            .collect::<Vec<_>>();
        let dictionaries = dictionaries.iter().collect::<Vec<_>>();

        let result = merge_dictionary_values(&dictionaries, None, None);

        assert!(matches!(
            result,
            Err(ArrowError::DictionaryKeyOverflowError)
        ));
    }
}
