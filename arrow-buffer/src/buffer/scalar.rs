// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::alloc::Deallocation;
use crate::buffer::Buffer;
use crate::native::ArrowNativeType;
use crate::{BufferBuilder, MutableBuffer, OffsetBuffer};
use std::fmt::Formatter;
use std::marker::PhantomData;
use std::ops::Deref;

/// A strongly-typed [`Buffer`] supporting zero-copy cloning and slicing
///
/// The easiest way to think about `ScalarBuffer<T>` is being equivalent to a `Arc<Vec<T>>`,
/// with the following differences:
///
/// - slicing and cloning is O(1).
/// - support for external allocated memory (e.g. via FFI).
///
/// See [`Buffer`] for more low-level memory management details.
///
/// # Example: Convert to/from Vec (without copies)
///
/// (See [`Buffer::from_vec`] and [`Buffer::into_vec`] for a lower level API)
/// ```
/// # use arrow_buffer::ScalarBuffer;
/// // Zero-copy conversion from Vec
/// let buffer = ScalarBuffer::from(vec![1, 2, 3]);
/// assert_eq!(&buffer, &[1, 2, 3]);
/// // convert the buffer back to Vec without copy assuming:
/// // 1. the inner buffer is not sliced
/// // 2. the inner buffer uses standard allocation
/// // 3. there are no other references to the inner buffer
/// let vec: Vec<i32> = buffer.into();
/// assert_eq!(&vec, &[1, 2, 3]);
/// ```
///
/// # Example: Zero copy slicing
/// ```
/// # use arrow_buffer::ScalarBuffer;
/// let buffer = ScalarBuffer::from(vec![1, 2, 3]);
/// assert_eq!(&buffer, &[1, 2, 3]);
/// // Zero-copy slicing
/// let sliced = buffer.slice(1, 2);
/// assert_eq!(&sliced, &[2, 3]);
/// // Original buffer is unchanged
/// assert_eq!(&buffer, &[1, 2, 3]);
/// // converting the sliced buffer back to Vec incurs a copy
/// let vec: Vec<i32> = sliced.into();
/// ```
#[derive(Clone, Default)]
pub struct ScalarBuffer<T: ArrowNativeType> {
    /// Underlying data buffer
    buffer: Buffer,
    phantom: PhantomData<T>,
}

impl<T: ArrowNativeType> std::fmt::Debug for ScalarBuffer<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ScalarBuffer").field(&self.as_ref()).finish()
    }
}

impl<T: ArrowNativeType> ScalarBuffer<T> {
    /// Create a new [`ScalarBuffer`] from a [`Buffer`], and an `offset`
    /// and `length` in units of `T`
    ///
    /// # Panics
    ///
    /// This method will panic if
    ///
    /// * `offset` or `len` would result in overflow
    /// * `buffer` is not aligned to a multiple of `std::mem::align_of::<T>`
    /// * `bytes` is not large enough for the requested slice
    pub fn new(buffer: Buffer, offset: usize, len: usize) -> Self {
        let size = std::mem::size_of::<T>();
        let byte_offset = offset.checked_mul(size).expect("offset overflow");
        let byte_len = len.checked_mul(size).expect("length overflow");
        buffer.slice_with_length(byte_offset, byte_len).into()
    }

    /// Unsafe function to create a new [`ScalarBuffer`] from a [`Buffer`].
    /// Only use for testing purpose.
    ///
    /// # Safety
    ///
    /// This function is unsafe because it does not check if the `buffer` is aligned
    pub unsafe fn new_unchecked(buffer: Buffer) -> Self {
        Self {
            buffer,
            phantom: Default::default(),
        }
    }

    /// Creates a scalar buffer from `owner.as_ref()` without copying the slice.
    ///
    /// # Example
    /// ```
    /// # use arrow_buffer::ScalarBuffer;
    /// let buffer = ScalarBuffer::from_owner(vec![1_i32, 2, 3]);
    /// assert_eq!(&buffer, &[1, 2, 3]);
    /// ```
    pub fn from_owner<O>(owner: O) -> Self
    where
        O: AsRef<[T]> + crate::alloc::Allocation + 'static,
    {
        Self::from(Buffer::from_owner::<T, _>(owner))
    }

    /// Recovers the owner retained by [`Self::from_owner`], which is the owner
    /// stored by the underlying [`Buffer::from_owner`].
    ///
    /// This succeeds only if the buffer still covers the complete initial view of
    /// that owner, is held by nothing else, and `O` is the original owner type.
    /// Covering the same view again is enough, so a full-range slice, a
    /// `ScalarBuffer` built with [`Self::new`] over the whole view, or one converted
    /// from a [`Buffer`] created that way can still succeed. Buffers not created by
    /// [`Buffer::from_owner`], such as those from `from_vec` or
    /// `from_custom_allocation`, never succeed.
    ///
    /// On failure the original buffer is returned unchanged, without copying.
    pub fn try_into_owner<O: crate::alloc::Allocation + 'static>(self) -> Result<O, Self> {
        self.buffer.try_into_owner().map_err(Self::from)
    }

    /// Free up unused memory.
    ///
    /// This is a no-op if the buffer is not empty and its allocation has a smaller
    /// alignment than `T`, for example if it was created from a `Vec<u8>`.
    pub fn shrink_to_fit(&mut self) {
        // `realloc` only preserves the alignment of the original allocation
        if let Deallocation::Standard(layout) = self.buffer.deallocation()
            && layout.align() < std::mem::align_of::<T>()
            && !self.buffer.is_empty()
        {
            return;
        }
        self.buffer.shrink_to_fit();
    }

    /// Returns a zero-copy slice of this buffer with length `len` and starting at `offset`
    ///
    /// # Panics
    ///
    /// Panics for the same reasons as [`Self::new`]
    pub fn slice(&self, offset: usize, len: usize) -> Self {
        Self::new(self.buffer.clone(), offset, len)
    }

    /// Returns the inner [`Buffer`]
    pub fn inner(&self) -> &Buffer {
        &self.buffer
    }

    /// Returns the inner [`Buffer`], consuming self
    pub fn into_inner(self) -> Buffer {
        self.buffer
    }

    /// Claim memory used by this buffer in the provided memory pool.
    ///
    /// See [`Buffer::claim`] for details.
    #[cfg(feature = "pool")]
    pub fn claim(&self, pool: &dyn crate::MemoryPool) {
        self.buffer.claim(pool);
    }

    /// Returns true if this [`ScalarBuffer`] is equal to `other`, using pointer comparisons
    /// to determine buffer equality. This is cheaper than `PartialEq::eq` but may
    /// return false when the arrays are logically equal
    #[inline]
    pub fn ptr_eq(&self, other: &Self) -> bool {
        self.buffer.ptr_eq(&other.buffer)
    }

    /// Returns the number of elements in the buffer
    pub fn len(&self) -> usize {
        self.buffer.len() / std::mem::size_of::<T>()
    }

    /// Returns if the buffer is empty
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<T: ArrowNativeType> Deref for ScalarBuffer<T> {
    type Target = [T];

    #[inline]
    fn deref(&self) -> &Self::Target {
        // SAFETY: Verified alignment in From<Buffer>, preserved by shrink_to_fit
        unsafe {
            std::slice::from_raw_parts(
                self.buffer.as_ptr().cast::<T>(),
                self.buffer.len() / std::mem::size_of::<T>(),
            )
        }
    }
}

impl<T: ArrowNativeType> AsRef<[T]> for ScalarBuffer<T> {
    #[inline]
    fn as_ref(&self) -> &[T] {
        self
    }
}

impl<T: ArrowNativeType> From<MutableBuffer> for ScalarBuffer<T> {
    fn from(value: MutableBuffer) -> Self {
        Buffer::from(value).into()
    }
}

impl<T: ArrowNativeType> From<Buffer> for ScalarBuffer<T> {
    fn from(buffer: Buffer) -> Self {
        let align = std::mem::align_of::<T>();
        let is_aligned = buffer.as_ptr().align_offset(align) == 0;

        match buffer.deallocation() {
            Deallocation::Standard(_) => assert!(
                is_aligned,
                "Memory pointer is not aligned with the specified scalar type"
            ),
            Deallocation::Custom(_, _) => assert!(
                is_aligned,
                "Memory pointer from external source (e.g, FFI) is not aligned with the specified scalar type. Before importing buffer through FFI, please make sure the allocation is aligned."
            ),
        }

        Self {
            buffer,
            phantom: Default::default(),
        }
    }
}

impl<T: ArrowNativeType> From<OffsetBuffer<T>> for ScalarBuffer<T> {
    fn from(value: OffsetBuffer<T>) -> Self {
        value.into_inner()
    }
}

impl<T: ArrowNativeType> From<Vec<T>> for ScalarBuffer<T> {
    fn from(value: Vec<T>) -> Self {
        Self {
            buffer: Buffer::from_vec(value),
            phantom: Default::default(),
        }
    }
}

impl<T: ArrowNativeType> From<ScalarBuffer<T>> for Vec<T> {
    fn from(value: ScalarBuffer<T>) -> Self {
        value
            .buffer
            .into_vec()
            .unwrap_or_else(|buffer| buffer.typed_data::<T>().into())
    }
}

impl<T: ArrowNativeType> From<BufferBuilder<T>> for ScalarBuffer<T> {
    fn from(mut value: BufferBuilder<T>) -> Self {
        let len = value.len();
        Self::new(value.finish(), 0, len)
    }
}

impl<T: ArrowNativeType> FromIterator<T> for ScalarBuffer<T> {
    #[inline]
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        iter.into_iter().collect::<Vec<_>>().into()
    }
}

impl<'a, T: ArrowNativeType> IntoIterator for &'a ScalarBuffer<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.as_ref().iter()
    }
}

impl<T: ArrowNativeType, S: AsRef<[T]> + ?Sized> PartialEq<S> for ScalarBuffer<T> {
    fn eq(&self, other: &S) -> bool {
        self.as_ref().eq(other.as_ref())
    }
}

impl<T: ArrowNativeType, const N: usize> PartialEq<ScalarBuffer<T>> for [T; N] {
    fn eq(&self, other: &ScalarBuffer<T>) -> bool {
        self.as_ref().eq(other.as_ref())
    }
}

impl<T: ArrowNativeType> PartialEq<ScalarBuffer<T>> for [T] {
    fn eq(&self, other: &ScalarBuffer<T>) -> bool {
        self.as_ref().eq(other.as_ref())
    }
}

impl<T: ArrowNativeType> PartialEq<ScalarBuffer<T>> for Vec<T> {
    fn eq(&self, other: &ScalarBuffer<T>) -> bool {
        self.as_slice().eq(other.as_ref())
    }
}

/// If T implements Eq, then so does ScalarBuffer.
impl<T: ArrowNativeType + Eq> Eq for ScalarBuffer<T> {}

#[cfg(test)]
mod tests {
    use std::{ptr::NonNull, sync::Arc};

    use super::*;

    #[test]
    fn test_basic() {
        let expected = [0_i32, 1, 2];
        let buffer = Buffer::from_iter(expected.iter().copied());
        let typed = ScalarBuffer::<i32>::new(buffer.clone(), 0, 3);
        assert_eq!(*typed, expected);

        let typed = ScalarBuffer::<i32>::new(buffer.clone(), 1, 2);
        assert_eq!(*typed, expected[1..]);

        let typed = ScalarBuffer::<i32>::new(buffer.clone(), 1, 0);
        assert!(typed.is_empty());

        let typed = ScalarBuffer::<i32>::new(buffer, 3, 0);
        assert!(typed.is_empty());
    }

    #[test]
    fn owner_roundtrip_and_rejection() {
        let mut values = Vec::with_capacity(8);
        values.extend([1_i32, 2, 3]);
        let vec_capacity = values.capacity();
        assert!(vec_capacity > values.len());
        let view_len = 3 * std::mem::size_of::<i32>();
        let buffer = ScalarBuffer::from_owner(values);
        let ptr = buffer.inner().as_ptr();
        // Only the view is reported, not the spare capacity of the `Vec`
        assert_eq!(buffer.inner().capacity(), view_len);
        let buffer = buffer.try_into_owner::<Vec<u8>>().unwrap_err();
        assert_eq!(&buffer, &[1, 2, 3]);
        let owner = buffer.try_into_owner::<Vec<i32>>().unwrap();
        assert_eq!(owner.as_ptr().cast::<u8>(), ptr);
        assert_eq!(owner.capacity(), vec_capacity);

        let buffer = ScalarBuffer::from_owner([4_i32]);
        let buffer = buffer.try_into_owner::<[i32; 2]>().unwrap_err();
        assert_eq!(&buffer, &[4]);
        assert_eq!(buffer.try_into_owner::<[i32; 1]>().unwrap(), [4]);
    }

    #[test]
    fn owner_rejects_shared_and_sliced_views() {
        let buffer = ScalarBuffer::from_owner(vec![1_i32, 2, 3]);
        let shared = buffer.clone();
        let buffer = buffer.try_into_owner::<Vec<i32>>().unwrap_err();
        drop(shared);
        assert_eq!(buffer.try_into_owner::<Vec<i32>>().unwrap(), vec![1, 2, 3]);

        let buffer = ScalarBuffer::from_owner(vec![1_i32, 2, 3]);
        let sliced = buffer.slice(1, 2);
        drop(buffer);
        let buffer = sliced.try_into_owner::<Vec<i32>>().unwrap_err();
        assert_eq!(&buffer, &[2, 3]);

        let buffer = ScalarBuffer::from_owner(vec![1_i32, 2, 3]);
        let shortened = ScalarBuffer::new(buffer.into_inner(), 0, 2);
        let buffer = shortened.try_into_owner::<Vec<i32>>().unwrap_err();
        assert_eq!(&buffer, &[1, 2]);
    }

    #[test]
    fn owner_empty_vec_keeps_reserved_capacity() {
        let buffer = ScalarBuffer::from_owner(Vec::<i32>::with_capacity(4));
        assert!(buffer.is_empty());
        assert_eq!(buffer.inner().capacity(), 0);
        let owner = buffer.try_into_owner::<Vec<i32>>().unwrap();
        assert!(owner.is_empty());
        assert!(owner.capacity() >= 4);
    }

    #[test]
    fn owner_rejects_existing_custom_allocation() {
        let owner = Arc::new(vec![1_i32, 2]);
        let ptr = NonNull::new(owner.as_ptr().cast_mut().cast()).unwrap();
        let len = std::mem::size_of_val(owner.as_slice());
        // SAFETY: `owner` retains the allocation described by `ptr` and `len`.
        let buffer = unsafe { Buffer::from_custom_allocation(ptr, len, owner) };
        let buffer = ScalarBuffer::<i32>::from(buffer);
        let buffer = buffer.try_into_owner::<Vec<i32>>().unwrap_err();
        assert_eq!(&buffer, &[1, 2]);
    }

    #[cfg(feature = "pool")]
    #[test]
    fn owner_retains_pool_claim() {
        let pool = crate::pool::TrackingMemoryPool::default();
        let mut values = Vec::with_capacity(4);
        values.extend([1_i32, 2]);
        let view_len = 2 * std::mem::size_of::<i32>();
        let buffer = ScalarBuffer::from_owner(values);
        // External owners are not claimed in the pool by construction
        assert_eq!(pool.allocated(), 0);
        buffer.claim(&pool);
        // Only the initial view is reported, not the capacity of the `Vec`
        assert_eq!(pool.allocated(), view_len);
        let buffer = buffer.try_into_owner::<Vec<u8>>().unwrap_err();
        assert_eq!(&buffer, &[1, 2]);
        assert_eq!(pool.allocated(), view_len);
        let owner = buffer.try_into_owner::<Vec<i32>>().unwrap();
        assert_eq!(owner, vec![1, 2]);
        assert_eq!(pool.allocated(), 0);
    }

    #[test]
    fn test_debug() {
        let buffer = ScalarBuffer::from(vec![1, 2, 3]);
        assert_eq!(format!("{buffer:?}"), "ScalarBuffer([1, 2, 3])");
    }

    #[test]
    #[should_panic(expected = "Memory pointer is not aligned with the specified scalar type")]
    fn test_unaligned() {
        let expected = [0_i32, 1, 2];
        let buffer = Buffer::from_iter(expected.iter().copied());
        let buffer = buffer.slice(1);
        ScalarBuffer::<i32>::new(buffer, 0, 2);
    }

    #[test]
    #[should_panic(expected = "the offset of the new Buffer cannot exceed the existing length")]
    fn test_length_out_of_bounds() {
        let buffer = Buffer::from_iter([0_i32, 1, 2]);
        ScalarBuffer::<i32>::new(buffer, 1, 3);
    }

    #[test]
    #[should_panic(expected = "the offset of the new Buffer cannot exceed the existing length")]
    fn test_offset_out_of_bounds() {
        let buffer = Buffer::from_iter([0_i32, 1, 2]);
        ScalarBuffer::<i32>::new(buffer, 4, 0);
    }

    #[test]
    #[should_panic(expected = "offset overflow")]
    fn test_length_overflow() {
        let buffer = Buffer::from_iter([0_i32, 1, 2]);
        ScalarBuffer::<i32>::new(buffer, usize::MAX, 1);
    }

    #[test]
    #[should_panic(expected = "offset overflow")]
    fn test_start_overflow() {
        let buffer = Buffer::from_iter([0_i32, 1, 2]);
        ScalarBuffer::<i32>::new(buffer, usize::MAX / 4 + 1, 0);
    }

    #[test]
    #[should_panic(expected = "length overflow")]
    fn test_end_overflow() {
        let buffer = Buffer::from_iter([0_i32, 1, 2]);
        ScalarBuffer::<i32>::new(buffer, 0, usize::MAX / 4 + 1);
    }

    #[test]
    fn convert_from_buffer_builder() {
        let input = vec![1, 2, 3, 4];
        let buffer_builder = BufferBuilder::from(input.clone());
        let scalar_buffer = ScalarBuffer::from(buffer_builder);
        assert_eq!(scalar_buffer.as_ref(), input);
    }

    #[test]
    fn into_vec() {
        let input = vec![1u8, 2, 3, 4];

        // No copy
        let input_buffer = Buffer::from_vec(input.clone());
        let input_ptr = input_buffer.as_ptr();
        let input_len = input_buffer.len();
        let scalar_buffer = ScalarBuffer::<u8>::new(input_buffer, 0, input_len);
        let vec = Vec::from(scalar_buffer);
        assert_eq!(vec.as_slice(), input.as_slice());
        assert_eq!(vec.as_ptr(), input_ptr);

        // Custom allocation - makes a copy
        let mut input_clone = input.clone();
        let input_ptr = NonNull::new(input_clone.as_mut_ptr()).unwrap();
        let dealloc = Arc::new(());
        let buffer =
            unsafe { Buffer::from_custom_allocation(input_ptr, input_clone.len(), dealloc as _) };
        let scalar_buffer = ScalarBuffer::<u8>::new(buffer, 0, input.len());
        let vec = Vec::from(scalar_buffer);
        assert_eq!(vec, input.as_slice());
        assert_ne!(vec.as_ptr(), input_ptr.as_ptr());

        // Offset - makes a copy
        let input_buffer = Buffer::from_vec(input.clone());
        let input_ptr = input_buffer.as_ptr();
        let input_len = input_buffer.len();
        let scalar_buffer = ScalarBuffer::<u8>::new(input_buffer, 1, input_len - 1);
        let vec = Vec::from(scalar_buffer);
        assert_eq!(vec.as_slice(), &input[1..]);
        assert_ne!(vec.as_ptr(), input_ptr);

        // Inner buffer Arc ref count != 0 - makes a copy
        let buffer = Buffer::from_slice_ref(input.as_slice());
        let scalar_buffer = ScalarBuffer::<u8>::new(buffer, 0, input.len());
        let vec = Vec::from(scalar_buffer);
        assert_eq!(vec, input.as_slice());
        assert_ne!(vec.as_ptr(), input.as_ptr());
    }

    #[test]
    fn scalar_buffer_impl_eq() {
        fn are_equal<T: Eq>(a: &T, b: &T) -> bool {
            a.eq(b)
        }

        assert!(
            are_equal(
                &ScalarBuffer::<i16>::from(vec![23]),
                &ScalarBuffer::<i16>::from(vec![23])
            ),
            "ScalarBuffer should implement Eq if the inner type does"
        );
    }

    #[test]
    fn test_shrink_to_fit_under_aligned_allocation() {
        let mut bytes: Vec<u8> = Vec::with_capacity(64);
        bytes.extend_from_slice(&[1; 16]);
        let buffer = Buffer::from_vec(bytes);
        // skip to an aligned address, the `Vec<u8>` allocation may be unaligned
        let offset = buffer.as_ptr().align_offset(std::mem::align_of::<u16>());
        let mut values = ScalarBuffer::<u16>::from(buffer.slice_with_length(offset, 8));
        drop(buffer); // shrink_to_fit does nothing on a shared buffer

        values.shrink_to_fit();
        // `realloc` with an alignment of 1 may return a misaligned address
        assert_eq!(values.inner().capacity(), 64);
        assert_eq!(&values, &[0x0101; 4]);
    }
}
