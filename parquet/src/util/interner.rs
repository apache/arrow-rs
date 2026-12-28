// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::basic::Type;
use crate::data_type::AsBytes;
use crate::data_type::private::ParquetValueType;
use hashbrown::HashTable;
use std::fmt::Debug;

const DEFAULT_DEDUP_CAPACITY: usize = 4096;

// Dispatch on the physical type so byte arrays never need a per-value length check.
#[inline]
fn hash_value<T: ParquetValueType>(state: &ahash::RandomState, value: &T) -> u64 {
    let bytes = value.as_bytes();
    match T::PHYSICAL_TYPE {
        Type::INT32 | Type::FLOAT => state.hash_one(u32::from_ne_bytes(bytes.try_into().unwrap())),
        Type::INT64 | Type::DOUBLE => state.hash_one(u64::from_ne_bytes(bytes.try_into().unwrap())),
        _ => state.hash_one(bytes),
    }
}

/// Storage trait for [`Interner`]
pub trait Storage {
    type Key: Copy;

    type Value: ParquetValueType;

    /// Gets an element by its key
    fn get(&self, idx: Self::Key) -> &Self::Value;

    /// Adds a new element, returning the key
    fn push(&mut self, value: &Self::Value) -> Self::Key;

    /// Return an estimate of the memory used in this storage, in bytes
    fn estimated_memory_size(&self) -> usize;
}

/// A generic value interner supporting various different [`Storage`]
#[derive(Debug, Default)]
pub struct Interner<S: Storage> {
    state: ahash::RandomState,

    /// Used to provide a lookup from value to unique value
    dedup: HashTable<S::Key>,

    storage: S,
}

impl<S: Storage> Interner<S> {
    /// Create a new `Interner` with the provided storage
    pub fn new(storage: S) -> Self {
        Self {
            state: Default::default(),
            dedup: HashTable::with_capacity(DEFAULT_DEDUP_CAPACITY),
            storage,
        }
    }

    /// Intern the value, returning the interned key, and if this was a new value
    ///
    /// The dictionary encoder calls this once per value, so it and the hash probe
    /// of `HashTable::entry` must be inlined into the caller's loop. Without
    /// `#[inline]` (and hashbrown's `inline-more` feature) each has a single copy,
    /// and whether it is inlined depends on how rustc splits the crate into
    /// codegen units, so unrelated changes can turn it into a call per value.
    #[inline]
    pub fn intern(&mut self, value: &S::Value) -> S::Key {
        let hash = hash_value(&self.state, value);

        *self
            .dedup
            .entry(
                hash,
                // Dictionary keys distinguish signed zeros and distinct NaN payloads.
                |index| value.as_bytes() == self.storage.get(*index).as_bytes(),
                |key| hash_value(&self.state, self.storage.get(*key)),
            )
            .or_insert_with(|| self.storage.push(value))
            .get()
    }

    /// Return estimate of the memory used, in bytes
    pub fn estimated_memory_size(&self) -> usize {
        self.storage.estimated_memory_size() + self.dedup.allocation_size()
    }

    /// Returns the storage for this interner
    pub fn storage(&self) -> &S {
        &self.storage
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_type::ByteArray;

    struct Values<T>(Vec<T>);

    impl<T: ParquetValueType> Storage for Values<T> {
        type Key = usize;
        type Value = T;

        fn get(&self, index: usize) -> &T {
            &self.0[index]
        }

        fn push(&mut self, value: &T) -> usize {
            self.0.push(value.clone());
            self.0.len() - 1
        }

        fn estimated_memory_size(&self) -> usize {
            self.0.capacity() * size_of::<T>()
        }
    }

    #[test]
    fn dictionary_keys_remain_stable_after_rehash() {
        fn check<T: ParquetValueType>(values: &[T], distinct: impl Fn(usize) -> T) {
            let mut interner = Interner::new(Values(Vec::new()));
            let capacity = interner.dedup.capacity();

            // Each distinct bit pattern gets one key, in first-seen order.
            for (key, value) in values.iter().enumerate() {
                assert_eq!(interner.intern(value), key);
                assert_eq!(interner.intern(value), key);
            }

            // Force a rehash by adding enough new values to exceed the initial capacity.
            for i in 1..=capacity {
                assert_eq!(interner.intern(&distinct(i)), values.len() + i - 1);
            }
            assert!(interner.dedup.capacity() > capacity);

            // Lookup must still find the original keys, even in reverse order.
            for (key, value) in values.iter().enumerate().rev() {
                assert_eq!(interner.intern(value), key);
            }
        }

        // Signed zeros and NaNs with different payloads must get distinct keys.
        check(
            &[
                0.0,
                -0.0,
                f32::from_bits(0x7fc0_0001),
                f32::from_bits(0x7fc0_0002),
            ],
            |i| i as f32,
        );
        check(
            &[
                0.0,
                -0.0,
                f64::from_bits(0x7ff8_0000_0000_0001),
                f64::from_bits(0x7ff8_0001_0000_0001),
            ],
            |i| i as f64,
        );

        check(&[i32::MIN, -1, 0, i32::MAX], |i| i as i32);

        // Generate values that differ only in their upper 32 bits.
        check(&[i64::MIN, -1, 0, i64::MAX], |i| (i as i64) << 32);

        // Byte arrays with a common prefix but different lengths must get distinct keys.
        check(
            &[0, 4, 8, 12, 16].map(|len| ByteArray::from(vec![0; len])),
            |i| ByteArray::from(i.to_le_bytes().to_vec()),
        );
    }
}
