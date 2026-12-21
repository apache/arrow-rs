// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::coalesce::{InProgressArray, append_gathered_nulls, check_filter_len};
use crate::filter::{FilterPredicate, FilterSelection};
use arrow_array::cast::AsArray;
use arrow_array::types::ByteViewType;
use arrow_array::{Array, ArrayRef, GenericByteViewArray, UInt32Array};
use arrow_buffer::{Buffer, NullBuffer, NullBufferBuilder};
use arrow_data::{ByteView, MAX_INLINE_VIEW_LEN};
use arrow_schema::ArrowError;
use std::marker::PhantomData;
use std::sync::{Arc, Weak};

/// InProgressArray for [`StringViewArray`] and [`BinaryViewArray`]
///
/// This structure buffers the views and data buffers as they are copied from
/// the source array, and then produces a new array when `finish` is called. It
/// also handles "garbage collection" by copying strings to a new buffer when
/// the source buffer is sparse (i.e. uses at least 2x more than the memory it
/// needs).
///
/// [`StringViewArray`]: arrow_array::StringViewArray
/// [`BinaryViewArray`]: arrow_array::BinaryViewArray
pub(crate) struct InProgressByteViewArray<B: ByteViewType> {
    /// The source array and information
    source: Option<Source>,
    /// the target batch size (and thus size for views allocation)
    batch_size: usize,
    /// The in progress views (guaranteed to be valid)
    views: Vec<u128>,
    /// In progress nulls
    nulls: NullBufferBuilder,
    /// current buffer
    current: Option<Vec<u8>>,
    /// completed buffers (corresponding to content of views)
    completed: Vec<Buffer>,
    /// Allocates new buffers of increasing size as needed
    buffer_source: BufferSource,
    /// Phantom so we can use the same struct for both StringViewArray and
    /// BinaryViewArray
    _phantom: PhantomData<B>,
    /// The size in bytes the [`Buffer`]s in [`Self::completed`] is taking
    completed_buffers_size: usize,
    /// The size in bytes from [`Self::source`] that it is being used in [`Self::completed`]
    size_of_completed_buffers_from_current_source: usize,
    /// Weak identity of the last indexed source. Repeated indexed copies from
    /// this source reuse the data-buffer references already in `completed`.
    /// Keeping only a weak reference avoids retaining its views and null bitmap.
    last_indexed_source: Option<Weak<dyn Array>>,
    /// Position in `completed` where `last_indexed_source`'s buffers begin.
    last_indexed_starting_buffer: u32,
}

struct Source {
    /// The array to copy form
    array: ArrayRef,
    /// Whether to drop, compact, or reuse the source array's data buffers
    gc_plan: BufferGcPlan,
}

// manually implement Debug because ByteViewType doesn't implement Debug
impl<B: ByteViewType> std::fmt::Debug for InProgressByteViewArray<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProgressByteViewArray")
            .field("batch_size", &self.batch_size)
            .field("views", &self.views.len())
            .field("nulls", &self.nulls)
            .field("current", &self.current.as_ref().map(|_| "Some(...)"))
            .field("completed", &self.completed.len())
            .finish()
    }
}

impl<B: ByteViewType> InProgressByteViewArray<B> {
    pub(crate) fn new(batch_size: usize) -> Self {
        let buffer_source = BufferSource::new();

        Self {
            batch_size,
            source: None,
            views: Vec::new(),                         // allocate in push
            nulls: NullBufferBuilder::new(batch_size), // no allocation
            current: None,
            completed: vec![],
            completed_buffers_size: 0,
            size_of_completed_buffers_from_current_source: 0,
            last_indexed_source: None,
            last_indexed_starting_buffer: 0,
            buffer_source,
            _phantom: PhantomData,
        }
    }

    /// Allocate space for output views and nulls if needed
    ///
    /// This is done on write (when we know it is necessary) rather than
    /// eagerly to avoid allocations that are not used.
    fn ensure_capacity(&mut self) {
        if self.views.capacity() == 0 {
            self.views.reserve(self.batch_size);
        }
    }

    /// Finishes in progress buffer, if any
    fn finish_current(&mut self) {
        let Some(next_buffer) = self.current.take() else {
            return;
        };
        let buffer: Buffer = next_buffer.into();

        self.completed_buffers_size += buffer.capacity();
        self.completed.push(buffer);
    }

    /// # Safety
    ///
    /// `filter.filter_len()` must not exceed `views.len()`.
    unsafe fn append_views_by_filter(&mut self, views: &[u128], filter: &FilterPredicate) {
        let selected_count = filter.count();
        let current_len = self.views.len();
        self.views.reserve(selected_count);

        let mut written = 0;

        // SAFETY: the caller guarantees that selected rows are in bounds,
        // `FilterPredicate` yields `selected_count` rows, and capacity was
        // reserved above.
        unsafe {
            let mut out = self.views.spare_capacity_mut().as_mut_ptr().cast::<u128>();

            match filter.selection() {
                FilterSelection::None => {}
                FilterSelection::All { .. } => {
                    std::ptr::copy_nonoverlapping(views.as_ptr(), out, selected_count);
                    written = selected_count;
                }
                FilterSelection::Slices(slices) => {
                    slices.for_each(|(start, end)| {
                        let len = end - start;
                        std::ptr::copy_nonoverlapping(views.as_ptr().add(start), out, len);
                        out = out.add(len);
                        written += len;
                    });
                }
                FilterSelection::Indices(indices) => {
                    indices.for_each(|idx| {
                        out.write(*views.get_unchecked(idx));
                        out = out.add(1);
                        written += 1;
                    });
                }
            }

            self.views.set_len(current_len + written);
        }

        debug_assert_eq!(written, selected_count);
    }

    fn append_nulls_by_filter(
        &mut self,
        filter: &FilterPredicate,
        source_nulls: Option<&NullBuffer>,
    ) {
        if let Some(nulls) = filter.filter_nulls(source_nulls) {
            self.nulls.append_buffer(&nulls);
        } else {
            self.nulls.append_n_non_nulls(filter.count());
        }
    }

    /// Copies the strings of the views at `start..` into this array's own
    /// buffers and points the views at the copies.
    ///
    /// # Safety
    ///
    /// - [`B::validate`](ByteViewType::validate) must succeed for
    ///   `&self.views[start..]` and `buffers`.
    /// - `selected_bytes` must satisfy `0 < selected_bytes <= i32::MAX as usize`
    ///   and equal the total length of the non-inline views at `start..`.
    unsafe fn compact_appended_views(
        &mut self,
        start: usize,
        selected_bytes: usize,
        buffers: &[Buffer],
    ) {
        debug_assert!(start <= self.views.len());
        debug_assert!(selected_bytes > 0);
        debug_assert!(i32::try_from(selected_bytes).is_ok());
        let mut remaining = selected_bytes;
        let mut dst = match self.current.take() {
            Some(current) => current,
            None => self.buffer_source.next_buffer(remaining),
        };
        let mut buffer_index: u32 = self.completed.len().try_into().expect("too many buffers");
        // Moving the views out lets the loop hold them mutably while a rollover
        // calls `finish_current`, and skips per-view bounds checks.
        let mut views = std::mem::take(&mut self.views);
        for view in &mut views[start..] {
            // From the lowest bit, a non-inline view holds 32 bits each of
            // length, prefix, buffer index and offset.
            let raw = *view;
            if raw as u32 <= MAX_INLINE_VIEW_LEN {
                continue;
            }
            let len = raw as u32 as usize;
            let max_len = dst.capacity().min(i32::MAX as usize);
            if max_len.saturating_sub(dst.len()) < len {
                if !dst.is_empty() {
                    self.current = Some(dst);
                    self.finish_current();
                    buffer_index = self.completed.len().try_into().expect("too many buffers");
                }
                dst = self.buffer_source.next_buffer(remaining);
            }
            let src_buffer_index = (raw >> 64) as u32 as usize;
            let offset = (raw >> 96) as usize;
            let src = &buffers[src_buffer_index][offset..offset + len];
            debug_assert!(i32::try_from(dst.len() + len).is_ok());
            debug_assert!(dst.capacity() - dst.len() >= len);
            *view =
                (raw as u64 as u128) | ((buffer_index as u128) << 64) | ((dst.len() as u128) << 96);
            dst.extend_from_slice(src);
            remaining -= len;
        }
        self.views = views;
        debug_assert_eq!(remaining, 0);
        self.current = Some(dst);
    }

    /// Appends `buffers` to `self.completed` and remaps the buffer indices of
    /// non-inline views at `start..` in place.
    ///
    /// # Safety
    ///
    /// [`B::validate`](ByteViewType::validate) must succeed for
    /// `&self.views[start..]` and `buffers`.
    unsafe fn reuse_appended_views(&mut self, start: usize, buffers: &[Buffer]) {
        #[cfg(debug_assertions)]
        for &raw in &self.views[start..] {
            let len = raw as u32;
            if len > MAX_INLINE_VIEW_LEN {
                let buf_idx = (raw >> 64) as u32 as usize;
                let offset = (raw >> 96) as usize;
                debug_assert!(buf_idx < buffers.len());
                debug_assert!(
                    offset
                        .checked_add(len as usize)
                        .is_some_and(|end| end <= buffers[buf_idx].len())
                );
            }
        }

        self.finish_current();

        let buffers_size: usize = buffers.iter().map(|b| b.capacity()).sum();
        self.completed_buffers_size += buffers_size;

        let starting_buffer = self.completed.len() as u32;
        self.completed.extend_from_slice(buffers);
        assert!(
            u32::try_from(self.completed.len()).is_ok(),
            "too many buffers"
        );

        if starting_buffer != 0 {
            // Non-inline views carry buffer_index in bits 64..96; adding
            // `starting_buffer` stays within u32 so it never carries into bit 96.
            let bump = (starting_buffer as u128) << 64;
            for view in &mut self.views[start..] {
                if *view as u32 > MAX_INLINE_VIEW_LEN {
                    *view += bump;
                }
            }
        }
    }

    /// Append views to self.views, updating the buffer index if necessary
    ///
    /// # Safety
    ///
    /// [`B::validate`](ByteViewType::validate) must succeed for `views` and
    /// `buffers`.
    ///
    /// Note: this function performs no unsafe operations itself, but it assumes
    /// `views` are valid views for self.views and `buffers` for self.buffers
    #[inline(never)]
    unsafe fn append_views_and_update_buffer_index(
        &mut self,
        views: &[u128],
        buffers: &[Buffer],
        is_reused: bool,
    ) {
        if let Some(buffer) = self.current.take() {
            let buffer: Buffer = buffer.into();
            self.completed_buffers_size += buffer.capacity();
            self.completed.push(buffer);
        }

        let buffers_size = buffers.iter().map(|b| b.capacity()).sum::<usize>();
        if !is_reused {
            self.completed_buffers_size += buffers_size;
        } else if self.size_of_completed_buffers_from_current_source == 0 {
            // Don't double count buffers size if already counted that
            self.size_of_completed_buffers_from_current_source += buffers_size;
        }

        let starting_buffer = self.completed.len() as u32;
        self.completed.extend_from_slice(buffers);
        assert!(
            u32::try_from(self.completed.len()).is_ok(),
            "too many buffers"
        );

        if starting_buffer == 0 {
            // If there are no buffers, we can just use the views as is
            self.views.extend_from_slice(views);
        } else {
            // If there are buffers, we need to update the buffer index
            let updated_views = views.iter().map(|v| {
                // A view of a string of 12 bytes or fewer stores the string
                // inline and has no buffer index, so adding 0 leaves it
                // unchanged.
                let offset = if *v as u32 > MAX_INLINE_VIEW_LEN {
                    starting_buffer
                } else {
                    0
                };
                // The buffer index is bits 64 to 95 of a view. Adding
                // `starting_buffer` gives the string's buffer index in the
                // output, which fits in 32 bits, so the sum never carries into
                // bit 96.
                v + ((offset as u128) << 64)
            });

            self.views.extend(updated_views);
        }
    }

    /// Append views to self.views, copying data from the buffers into
    /// self.buffers and updating the buffer index as necessary.
    ///
    /// # Arguments
    /// - `views` - the views to append
    /// - `view_buffer_size` - upper bound on the total number of bytes pointed
    ///   to by non-inline views in `views` (used to allocate new buffers if
    ///   needed)
    /// - `buffers` - the buffers the views point to
    ///
    /// # Safety
    ///
    /// - [`B::validate`](ByteViewType::validate) must succeed for `views` and
    ///   `buffers`.
    /// - `view_buffer_size` must fit in `i32` and be at least the total byte
    ///   length of all non-inline views in `views`.
    #[inline(never)]
    unsafe fn append_views_and_copy_strings(
        &mut self,
        views: &[u128],
        view_buffer_size: usize,
        buffers: &[Buffer],
    ) {
        // Note: the calculations below are designed to avoid any reallocations
        // of the current buffer, and to only allocate new buffers when
        // necessary, which is critical for performance.

        debug_assert!(i32::try_from(view_buffer_size).is_ok());

        // If there is no current buffer, allocate a new one
        let Some(current) = self.current.take() else {
            let new_buffer = self.buffer_source.next_buffer(view_buffer_size);
            // SAFETY: the caller guarantees the views and buffers are valid.
            unsafe { self.append_views_and_copy_strings_inner(views, new_buffer, buffers) };
            return;
        };

        // If there is a current buffer with enough space (and within the i32
        // view-offset limit), append the views and copy the strings into it.
        let max_additional = (i32::MAX as usize).saturating_sub(current.len());
        let initial_remaining = (current.capacity() - current.len()).min(max_additional);
        let mut remaining_capacity = initial_remaining;
        if view_buffer_size <= remaining_capacity {
            // SAFETY: the caller guarantees the views and buffers are valid.
            unsafe { self.append_views_and_copy_strings_inner(views, current, buffers) };
            return;
        }

        // Here there is a current buffer, but it doesn't have enough space to
        // hold all the strings. Copy as many views as we can into the current
        // buffer and then allocate a new buffer for the remaining views
        //
        // TODO: should we copy the strings too at the same time?
        let mut num_view_to_current = 0;
        for view in views {
            let b = ByteView::from(*view);
            let str_len = b.length;
            if remaining_capacity < str_len as usize {
                break;
            }
            if str_len > MAX_INLINE_VIEW_LEN {
                remaining_capacity -= str_len as usize;
            }
            num_view_to_current += 1;
        }

        let first_views = &views[0..num_view_to_current];
        let string_bytes_to_copy = initial_remaining - remaining_capacity;
        let remaining_view_buffer_size = view_buffer_size - string_bytes_to_copy;

        // SAFETY: `first_views` is a subset of the caller-validated views.
        unsafe { self.append_views_and_copy_strings_inner(first_views, current, buffers) };
        let completed: Buffer = self.current.take().expect("completed").into();
        self.completed_buffers_size += completed.capacity();
        self.completed.push(completed);

        // Copy any remaining views into a new buffer
        let remaining_views = &views[num_view_to_current..];
        let new_buffer = self.buffer_source.next_buffer(remaining_view_buffer_size);
        // SAFETY: `remaining_views` is a subset of the caller-validated views.
        unsafe { self.append_views_and_copy_strings_inner(remaining_views, new_buffer, buffers) };
    }

    /// Append views to self.views, copying data from the buffers into
    /// dst_buffer, which is then set as self.current
    ///
    /// # Panics:
    /// If `self.current` is `Some`
    ///
    /// # Safety
    ///
    /// [`B::validate`](ByteViewType::validate) must succeed for `views` and
    /// `buffers`.
    ///
    /// See `append_views_and_copy_strings` for more details
    #[inline(never)]
    unsafe fn append_views_and_copy_strings_inner(
        &mut self,
        views: &[u128],
        mut dst_buffer: Vec<u8>,
        buffers: &[Buffer],
    ) {
        assert!(self.current.is_none(), "current buffer should be None");

        if views.is_empty() {
            self.current = Some(dst_buffer);
            return;
        }

        let new_buffer_index: u32 = self.completed.len().try_into().expect("too many buffers");

        // In debug builds, check that the vector has enough capacity to copy
        // the views into it without reallocating.
        #[cfg(debug_assertions)]
        {
            let total_length: usize = views
                .iter()
                .filter_map(|v| {
                    let b = ByteView::from(*v);
                    if b.length > MAX_INLINE_VIEW_LEN {
                        Some(b.length as usize)
                    } else {
                        None
                    }
                })
                .sum();
            debug_assert!(
                dst_buffer.capacity() >= total_length,
                "dst_buffer capacity {} is less than total length {}",
                dst_buffer.capacity(),
                total_length
            );
        }

        // Copy the views, updating the buffer index and copying the data as needed
        let new_views = views.iter().map(|v| {
            let mut b: ByteView = ByteView::from(*v);
            if b.length > MAX_INLINE_VIEW_LEN {
                let buffer_index = b.buffer_index as usize;
                let buffer_offset = b.offset as usize;
                let str_len = b.length as usize;

                // Update view to location in current
                debug_assert!(i32::try_from(dst_buffer.len() + str_len).is_ok());
                b.offset = dst_buffer.len() as u32;
                b.buffer_index = new_buffer_index;

                // safety: input views are validly constructed
                let src = unsafe {
                    buffers
                        .get_unchecked(buffer_index)
                        .get_unchecked(buffer_offset..buffer_offset + str_len)
                };
                dst_buffer.extend_from_slice(src);
            }
            b.as_u128()
        });

        self.views.extend(new_views);
        self.current = Some(dst_buffer);
    }

    /// # Safety
    ///
    /// Every value in `indices` must be less than `src_views.len()`, and every
    /// selected non-inline view must reference a valid range in `src_buffers`.
    /// `selected_bytes` must equal the total length of the selected non-inline
    /// values, and every selected value must fit within `i32::MAX` bytes.
    #[inline(never)]
    unsafe fn append_indexed_views_and_copy_strings(
        &mut self,
        src_views: &[u128],
        indices: &[u32],
        src_buffers: &[Buffer],
        selected_bytes: usize,
    ) {
        // SAFETY: the caller guarantees the same index and ByteView buffer
        // invariants required by the delegated operation.
        unsafe {
            self.append_indexed_views_and_copy_strings_with_max_buffer_size(
                src_views,
                indices,
                src_buffers,
                selected_bytes,
                i32::MAX as usize,
            );
        }
    }

    /// Copies indexed views, capping `max_buffer_size` at `i32::MAX`.
    ///
    /// # Safety
    ///
    /// Every value in `indices` must be less than `src_views.len()`, and every
    /// selected non-inline view must reference a valid range in `src_buffers`.
    /// `selected_bytes` must equal the total length of the selected non-inline
    /// values, and every selected value must fit within `max_buffer_size`.
    unsafe fn append_indexed_views_and_copy_strings_with_max_buffer_size(
        &mut self,
        src_views: &[u128],
        indices: &[u32],
        src_buffers: &[Buffer],
        selected_bytes: usize,
        max_buffer_size: usize,
    ) {
        debug_assert!(
            indices.iter().all(|&idx| (idx as usize) < src_views.len()),
            "append_indexed_views_and_copy_strings_with_max_buffer_size requires caller-validated in-bounds indices",
        );
        if selected_bytes == 0 {
            self.views.reserve(indices.len());
            for &idx in indices {
                // SAFETY: caller validated idx < src_views.len().
                let raw = unsafe { *src_views.get_unchecked(idx as usize) };
                self.views.push(raw);
            }
            return;
        }
        let max_buffer_size = max_buffer_size.min(i32::MAX as usize);

        let mut dst_buffer = match self.current.take() {
            Some(current)
                if current.capacity() - current.len() >= selected_bytes
                    && current
                        .len()
                        .checked_add(selected_bytes)
                        .is_some_and(|len| len <= max_buffer_size) =>
            {
                current
            }
            Some(current) => {
                let completed_buffer: Buffer = current.into();
                self.completed_buffers_size += completed_buffer.capacity();
                self.completed.push(completed_buffer);
                self.buffer_source
                    .next_buffer(selected_bytes.min(max_buffer_size))
            }
            None => self
                .buffer_source
                .next_buffer(selected_bytes.min(max_buffer_size)),
        };

        if selected_bytes > max_buffer_size {
            // SAFETY: the caller guarantees the index, view, byte-count, and
            // per-value size invariants required by the delegated operation.
            unsafe {
                self.append_indexed_views_and_copy_strings_split(
                    src_views,
                    indices,
                    src_buffers,
                    selected_bytes,
                    max_buffer_size,
                    dst_buffer,
                )
            };
            return;
        }

        let current_len = self.views.len();
        self.views.reserve(indices.len());
        let output = self.views.spare_capacity_mut().as_mut_ptr().cast::<u128>();

        let buffer_index = self.completed.len().try_into().expect("too many buffers");
        for (i, &idx) in indices.iter().enumerate() {
            // SAFETY: caller validated idx < src_views.len().
            let raw = unsafe { *src_views.get_unchecked(idx as usize) };
            let mut view = ByteView::from(raw);
            if view.length > MAX_INLINE_VIEW_LEN {
                let source_buffer_index = view.buffer_index as usize;
                let source_buffer_offset = view.offset as usize;
                let length = view.length as usize;

                // SAFETY: source views carry valid buffer_index/offset/length.
                let src = unsafe {
                    src_buffers
                        .get_unchecked(source_buffer_index)
                        .get_unchecked(source_buffer_offset..source_buffer_offset + length)
                };
                // `selected_bytes` keeps the buffer within `max_buffer_size`, which
                // is at most `i32::MAX`, so the offset fits in `u32`.
                debug_assert!(dst_buffer.len() + length <= max_buffer_size);
                view.offset = dst_buffer.len() as u32;
                view.buffer_index = buffer_index;
                debug_assert!(dst_buffer.capacity() - dst_buffer.len() >= length);
                dst_buffer.extend_from_slice(src);
            }
            // SAFETY: `reserve` above allocated room for every selected view.
            unsafe { output.add(i).write(view.as_u128()) };
        }
        // SAFETY: the loop above initialized exactly `indices.len()` views.
        unsafe { self.views.set_len(current_len + indices.len()) };
        self.current = Some(dst_buffer);
    }

    /// Copies indexed views into bounded output buffers.
    ///
    /// # Safety
    ///
    /// Every value in `indices` must be less than `src_views.len()`, every
    /// selected non-inline view must reference a valid range in `src_buffers`,
    /// every selected value must fit within `max_buffer_size`,
    /// `max_buffer_size` must be at most `i32::MAX`, and `selected_bytes` must
    /// equal their total length.
    #[cold]
    #[inline(never)]
    unsafe fn append_indexed_views_and_copy_strings_split(
        &mut self,
        src_views: &[u128],
        indices: &[u32],
        src_buffers: &[Buffer],
        selected_bytes: usize,
        max_buffer_size: usize,
        mut dst_buffer: Vec<u8>,
    ) {
        let current_len = self.views.len();
        self.views.reserve(indices.len());
        let output = self.views.spare_capacity_mut().as_mut_ptr().cast::<u128>();
        let mut copied_bytes = 0usize;
        for (i, &idx) in indices.iter().enumerate() {
            // SAFETY: caller validated idx < src_views.len().
            let raw = unsafe { *src_views.get_unchecked(idx as usize) };
            let mut view = ByteView::from(raw);
            if view.length > MAX_INLINE_VIEW_LEN {
                let buffer_index = view.buffer_index as usize;
                let buffer_offset = view.offset as usize;
                let str_len = view.length as usize;
                assert!(str_len <= max_buffer_size);

                let dst_end = dst_buffer
                    .len()
                    .checked_add(str_len)
                    .expect("byte view buffer size overflow");
                if dst_end > max_buffer_size {
                    let completed_buffer: Buffer = dst_buffer.into();
                    self.completed_buffers_size += completed_buffer.capacity();
                    self.completed.push(completed_buffer);

                    let remaining = selected_bytes
                        .checked_sub(copied_bytes)
                        .expect("selected byte count mismatch");
                    dst_buffer = self
                        .buffer_source
                        .next_buffer(remaining.min(max_buffer_size));
                }

                // SAFETY: source views carry valid buffer_index/offset/length.
                let src = unsafe {
                    src_buffers
                        .get_unchecked(buffer_index)
                        .get_unchecked(buffer_offset..buffer_offset + str_len)
                };
                // The buffer stays within `max_buffer_size`, which is at most
                // `i32::MAX`, so the offset fits in `u32`.
                debug_assert!(dst_buffer.len() + str_len <= max_buffer_size);
                view.offset = dst_buffer.len() as u32;
                view.buffer_index = self.completed.len().try_into().expect("too many buffers");
                debug_assert!(dst_buffer.capacity() - dst_buffer.len() >= str_len);
                dst_buffer.extend_from_slice(src);
                copied_bytes = copied_bytes
                    .checked_add(str_len)
                    .expect("selected byte count overflow");
            }
            // SAFETY: `reserve` above allocated room for every selected view.
            unsafe { output.add(i).write(view.as_u128()) };
        }
        // SAFETY: the loop above initialized exactly `indices.len()` views.
        unsafe { self.views.set_len(current_len + indices.len()) };
        self.current = Some(dst_buffer);
    }
}

/// Returns the total size of the selected non-inline values, or `None` if a
/// value exceeds `max_buffer_size` or the total overflows `usize`.
///
/// # Safety
///
/// Every value in `indices` must be less than `src_views.len()`.
unsafe fn selected_non_inline_bytes(
    src_views: &[u128],
    indices: &[u32],
    max_buffer_size: usize,
) -> Option<usize> {
    debug_assert!(
        indices.iter().all(|&idx| (idx as usize) < src_views.len()),
        "selected_non_inline_bytes requires caller-validated in-bounds indices",
    );
    let mut total = 0usize;
    for &idx in indices {
        // SAFETY: caller validated idx < src_views.len().
        let raw = unsafe { *src_views.get_unchecked(idx as usize) };
        let length = raw as u32;
        if length > MAX_INLINE_VIEW_LEN {
            let length = length as usize;
            if length > max_buffer_size {
                return None;
            }
            total = total.checked_add(length)?;
        }
    }
    Some(total)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BufferGcPlan {
    /// No views reference external data buffers (all views are inline).
    InlineOnly,
    /// Copy referenced non-inline bytes into compacted output buffers.
    /// Guaranteed `0 < bytes <= i32::MAX as usize`.
    Compact(usize),
    /// Reuse the source array's external data buffers.
    Reuse,
}

fn buffer_gc_plan(views: &[u128], buffers: &[Buffer]) -> BufferGcPlan {
    if buffers.is_empty() {
        return BufferGcPlan::InlineOnly;
    }

    // A chunk sums at most `u32::MAX` lengths of at most `u32::MAX` bytes, so
    // only adding chunks together could overflow `u64`.
    let ideal_buffer_size = views
        .chunks(u32::MAX as usize)
        .map(|views| {
            views
                .iter()
                .map(|&view| {
                    let len = view as u32;
                    if len > MAX_INLINE_VIEW_LEN {
                        len as u64
                    } else {
                        0
                    }
                })
                .sum::<u64>()
        })
        .fold(0u64, u64::saturating_add);

    if ideal_buffer_size == 0 {
        return BufferGcPlan::InlineOnly;
    }

    // Compaction may write all referenced bytes into one buffer, where view
    // offsets must fit in `i32`, so larger selections keep reusing the source
    // buffers.
    let Ok(ideal_buffer_size) = i32::try_from(ideal_buffer_size) else {
        return BufferGcPlan::Reuse;
    };
    let ideal_buffer_size = ideal_buffer_size as usize;

    // Copying strings is expensive, so only compact when allocated buffer
    // capacity exceeds 2x the bytes actually referenced by the views.
    let threshold = ideal_buffer_size.saturating_mul(2);
    let mut curr_buffer_size = 0usize;
    for buffer in buffers {
        curr_buffer_size = curr_buffer_size.saturating_add(buffer.capacity());
        if curr_buffer_size > threshold {
            return BufferGcPlan::Compact(ideal_buffer_size);
        }
    }
    BufferGcPlan::Reuse
}

impl<B: ByteViewType> InProgressArray for InProgressByteViewArray<B> {
    fn supports_dense_indexed_copy(&self) -> bool {
        true
    }

    fn set_source(&mut self, source: Option<ArrayRef>) {
        // If used values from source, add only the size that was used
        self.completed_buffers_size += self.size_of_completed_buffers_from_current_source;
        self.size_of_completed_buffers_from_current_source = 0;
        self.last_indexed_source = None;

        self.source = source.map(|array| {
            let s = array.as_byte_view::<B>();
            let gc_plan = buffer_gc_plan(s.views(), s.data_buffers());

            Source { array, gc_plan }
        });
    }

    fn copy_rows(&mut self, offset: usize, len: usize) -> Result<(), ArrowError> {
        self.ensure_capacity();
        let source = self.source.take().ok_or_else(|| {
            ArrowError::InvalidArgumentError(
                "Internal Error: InProgressByteViewArray: source not set".to_string(),
            )
        })?;

        // If creating StringViewArray output, ensure input was valid utf8 too
        let s = source.array.as_byte_view::<B>();

        // add any nulls, as necessary
        if let Some(nulls) = s.nulls().as_ref() {
            let nulls = nulls.slice(offset, len);
            self.nulls.append_buffer(&nulls);
        } else {
            self.nulls.append_n_non_nulls(len);
        }

        let buffers = s.data_buffers();
        let views = &s.views().as_ref()[offset..offset + len];

        match source.gc_plan {
            BufferGcPlan::InlineOnly => {
                self.views.extend_from_slice(views);
            }
            BufferGcPlan::Compact(ideal_buffer_size) => {
                // SAFETY: `views` and `buffers` come from the same valid byte-view
                // array, and `BufferGcPlan::Compact` bounds `ideal_buffer_size` to
                // `i32::MAX` while covering all non-inline views in the source.
                unsafe { self.append_views_and_copy_strings(views, ideal_buffer_size, buffers) };
            }
            BufferGcPlan::Reuse => {
                // SAFETY: `views` and `buffers` come from the same valid byte-view array.
                unsafe { self.append_views_and_update_buffer_index(views, buffers, true) };
            }
        }
        self.source = Some(source);
        Ok(())
    }

    fn copy_rows_by_filter(&mut self, filter: &FilterPredicate) -> Result<(), ArrowError> {
        self.ensure_capacity();
        let source = self.source.take().ok_or_else(|| {
            ArrowError::InvalidArgumentError(
                "Internal Error: InProgressByteViewArray: source not set".to_string(),
            )
        })?;

        let s = source.array.as_byte_view::<B>();

        if !s.data_buffers().is_empty() {
            // Restore the source taken above before returning the guard error.
            self.source = Some(source);
            return Err(ArrowError::InvalidArgumentError(
                "Internal Error: InProgressByteViewArray::copy_rows_by_filter requires inline views"
                    .to_string(),
            ));
        }

        if let Err(e) = check_filter_len(filter, s.len()) {
            // Restore the source taken above before returning the error.
            self.source = Some(source);
            return Err(e);
        }

        self.append_nulls_by_filter(filter, s.nulls());
        // SAFETY: `check_filter_len` verified the filter is no longer than
        // `s.views()`.
        unsafe { self.append_views_by_filter(s.views(), filter) };

        self.source = Some(source);
        Ok(())
    }

    fn copy_rows_by_filter_from(
        &mut self,
        source: ArrayRef,
        filter: &FilterPredicate,
    ) -> Result<(), ArrowError> {
        let s = source.as_byte_view::<B>();
        check_filter_len(filter, s.len())?;
        self.ensure_capacity();
        self.append_nulls_by_filter(filter, s.nulls());
        let start = self.views.len();
        // SAFETY: `check_filter_len` verified the filter is no longer than `s.views()`.
        unsafe { self.append_views_by_filter(s.views(), filter) };

        let buffers = s.data_buffers();
        match buffer_gc_plan(&self.views[start..], buffers) {
            BufferGcPlan::InlineOnly => {}
            BufferGcPlan::Compact(ideal_buffer_size) => {
                // SAFETY: the views at `start..` and `buffers` come from the same
                // valid array, and `BufferGcPlan::Compact` holds the total length
                // of the non-inline ones, at most `i32::MAX`.
                unsafe { self.compact_appended_views(start, ideal_buffer_size, buffers) };
            }
            BufferGcPlan::Reuse => {
                // SAFETY: the views at `start..` and `buffers` come from the same valid array.
                unsafe { self.reuse_appended_views(start, buffers) };
            }
        }
        Ok(())
    }

    /// # Safety
    ///
    /// `indices` must not contain nulls, and every value must be less than
    /// `source.len()`.
    unsafe fn copy_rows_by_indices(
        &mut self,
        source: &ArrayRef,
        indices: &UInt32Array,
    ) -> Result<(), ArrowError> {
        if indices.is_empty() {
            return Ok(());
        }
        let typed = source.as_byte_view::<B>();
        self.ensure_capacity();

        if let Some(src_nulls) = typed.nulls() {
            // SAFETY: the caller validated every index against `typed.len()`, which
            // equals the length of its null buffer.
            unsafe { append_gathered_nulls(&mut self.nulls, src_nulls, indices) };
        } else {
            self.nulls.append_n_non_nulls(indices.len());
        }

        let index_values = indices.values();
        let src_views = typed.views();
        let src_buffers = typed.data_buffers();
        debug_assert!(
            index_values
                .iter()
                .all(|&idx| (idx as usize) < src_views.len()),
            "copy_rows_by_indices requires caller-validated in-bounds indices",
        );

        if src_buffers.is_empty() {
            let current_len = self.views.len();
            self.views.reserve(indices.len());
            // SAFETY: caller validated indices < typed.len() == src_views.len().
            unsafe {
                let base = self.views.spare_capacity_mut().as_mut_ptr().cast::<u128>();
                let src = src_views.as_ptr();
                for (i, &idx) in index_values.iter().enumerate() {
                    base.add(i).write(*src.add(idx as usize));
                }
                self.views.set_len(current_len + indices.len());
            }
            return Ok(());
        }

        let same_source = self
            .last_indexed_source
            .as_ref()
            .is_some_and(|cached| std::ptr::addr_eq(cached.as_ptr(), Arc::as_ptr(source)));

        if !same_source
            && let Some(selected_bytes) = unsafe {
                // SAFETY: the caller validated every index against `typed.len()`,
                // which equals `src_views.len()`.
                selected_non_inline_bytes(src_views, index_values, i32::MAX as usize)
            }
        {
            let source_capacity = src_buffers
                .iter()
                .try_fold(0usize, |total, buffer| total.checked_add(buffer.capacity()));
            if let (Some(source_capacity), Some(compaction_threshold)) =
                (source_capacity, selected_bytes.checked_mul(2))
                && source_capacity > compaction_threshold
            {
                // SAFETY: the caller validated every index against `typed.len()`,
                // which equals `src_views.len()`, and both the views and buffers
                // come from the same valid ByteView array.
                unsafe {
                    self.append_indexed_views_and_copy_strings(
                        src_views,
                        index_values,
                        src_buffers,
                        selected_bytes,
                    );
                }
                return Ok(());
            }
        }

        let starting_buffer: u32 = if same_source {
            self.last_indexed_starting_buffer
        } else {
            if let Some(buffer) = self.current.take() {
                let buffer: Buffer = buffer.into();
                self.completed_buffers_size += buffer.capacity();
                self.completed.push(buffer);
            }
            let start: u32 = self.completed.len().try_into().expect("too many buffers");
            let buffers_size = src_buffers.iter().map(|b| b.capacity()).sum::<usize>();
            self.completed_buffers_size += buffers_size;
            self.completed.extend_from_slice(src_buffers);
            self.last_indexed_source = Some(Arc::downgrade(source));
            self.last_indexed_starting_buffer = start;
            start
        };

        let current_len = self.views.len();
        self.views.reserve(indices.len());
        debug_assert!(
            index_values
                .iter()
                .all(|&idx| (idx as usize) < src_views.len()),
            "copy_rows_by_indices requires caller-validated in-bounds indices",
        );
        // SAFETY: caller validated indices < typed.len() == src_views.len().
        unsafe {
            let base = self.views.spare_capacity_mut().as_mut_ptr().cast::<u128>();
            let src = src_views.as_ptr();
            if starting_buffer == 0 {
                for (i, &idx) in index_values.iter().enumerate() {
                    base.add(i).write(*src.add(idx as usize));
                }
            } else {
                // Non-inline views (length > MAX_INLINE_VIEW_LEN) carry buffer_index
                // in bits [64, 96); bump via raw u128 add to skip the ByteView round-trip.
                let bump = (starting_buffer as u128) << 64;
                for (i, &idx) in index_values.iter().enumerate() {
                    let raw = *src.add(idx as usize);
                    let len = raw as u32;
                    let adjusted = if len > MAX_INLINE_VIEW_LEN {
                        raw + bump
                    } else {
                        raw
                    };
                    base.add(i).write(adjusted);
                }
            }
            self.views.set_len(current_len + indices.len());
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<ArrayRef, ArrowError> {
        self.finish_current();
        assert!(self.current.is_none());
        let buffers = std::mem::take(&mut self.completed);
        let views = std::mem::take(&mut self.views);
        let nulls = self.nulls.finish();
        self.nulls = NullBufferBuilder::new(self.batch_size);

        // Not reusing anything since we took all complete
        self.size_of_completed_buffers_from_current_source = 0;
        self.completed_buffers_size = 0;
        self.last_indexed_source = None;
        self.last_indexed_starting_buffer = 0;

        // Safety: we created valid views and buffers above and the
        // input arrays had value data and nulls
        let new_array = unsafe {
            GenericByteViewArray::<B>::new_unchecked(views.into(), buffers.into(), nulls)
        };
        Ok(Arc::new(new_array))
    }

    fn size(&self) -> usize {
        self.completed_buffers_size
            + self.current.as_ref().map_or(0, |c| c.capacity())
            + self.nulls.allocated_size()
            + self.views.capacity() * size_of::<u128>()
            + self
                .source
                .as_ref()
                .map_or(0, |s| s.array.get_array_memory_size())
    }
}

const STARTING_BLOCK_SIZE: usize = 4 * 1024; // (note the first size used is actually 8KiB)
const MAX_BLOCK_SIZE: usize = 1024 * 1024; // 1MiB

/// Manages allocating new buffers for `StringViewArray` in increasing sizes
#[derive(Debug)]
struct BufferSource {
    current_size: usize,
}

impl BufferSource {
    fn new() -> Self {
        Self {
            current_size: STARTING_BLOCK_SIZE,
        }
    }

    /// Return a new buffer, with a capacity of at least `min_size`
    fn next_buffer(&mut self, min_size: usize) -> Vec<u8> {
        let size = self.next_size(min_size);
        Vec::with_capacity(size)
    }

    fn next_size(&mut self, min_size: usize) -> usize {
        if self.current_size < MAX_BLOCK_SIZE {
            // If the current size is less than the max size, we can double it
            // we have fixed start/end block sizes, so we can't overflow
            self.current_size = self.current_size.saturating_mul(2);
        }
        if self.current_size >= min_size {
            self.current_size
        } else {
            // increase next size until we hit min_size or max  size
            while self.current_size <= min_size && self.current_size < MAX_BLOCK_SIZE {
                self.current_size = self.current_size.saturating_mul(2);
            }
            self.current_size.max(min_size)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::concat::concat;
    use crate::filter::FilterBuilder;
    use crate::take::take;
    use arrow_array::types::BinaryViewType;
    use arrow_array::{BinaryViewArray, BooleanArray, UInt32Array};

    #[test]
    fn test_buffer_source() {
        let mut source = BufferSource::new();
        assert_eq!(source.next_buffer(1000).capacity(), 8192);
        assert_eq!(source.next_buffer(1000).capacity(), 16384);
        assert_eq!(source.next_buffer(1000).capacity(), 32768);
        assert_eq!(source.next_buffer(1000).capacity(), 65536);
        assert_eq!(source.next_buffer(1000).capacity(), 131072);
        assert_eq!(source.next_buffer(1000).capacity(), 262144);
        assert_eq!(source.next_buffer(1000).capacity(), 524288);
        assert_eq!(source.next_buffer(1000).capacity(), 1024 * 1024);
        // clamped to max size
        assert_eq!(source.next_buffer(1000).capacity(), 1024 * 1024);
        // Can override with larger size request
        assert_eq!(source.next_buffer(10_000_000).capacity(), 10_000_000);
    }

    #[test]
    fn test_buffer_source_with_min_small() {
        let mut source = BufferSource::new();
        // First buffer should be 8kb
        assert_eq!(source.next_buffer(5_600).capacity(), 8 * 1024);
        // then 16kb
        assert_eq!(source.next_buffer(5_600).capacity(), 16 * 1024);
        // then 32kb
        assert_eq!(source.next_buffer(5_600).capacity(), 32 * 1024);
    }

    #[test]
    fn test_buffer_source_with_min_large() {
        let mut source = BufferSource::new();
        assert_eq!(source.next_buffer(500_000).capacity(), 512 * 1024);
        assert_eq!(source.next_buffer(500_000).capacity(), 1024 * 1024);
        // clamped to max size
        assert_eq!(source.next_buffer(500_000).capacity(), 1024 * 1024);
        // Can override with larger size request
        assert_eq!(source.next_buffer(2_000_000).capacity(), 2_000_000);
    }

    #[test]
    fn test_copy_rows_by_filter_rejects_non_inline_views() {
        let values: Vec<Option<&[u8]>> = vec![Some(b"This value is longer than 12 bytes")];
        let array = BinaryViewArray::from_iter(values);
        assert!(!array.data_buffers().is_empty());

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(1);
        in_progress.set_source(Some(Arc::new(array)));

        let filter = BooleanArray::from(vec![true]);
        let predicate = FilterBuilder::new(&filter).build();
        let err = in_progress.copy_rows_by_filter(&predicate).unwrap_err();

        assert!(
            err.to_string().contains("requires inline views"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_copy_rows_by_filter_from_reuses_non_inline_buffers() {
        let (array, _) = non_inline_array(32);
        let source_buffer = array.data_buffers()[0].as_ptr();

        // Select 24/32 rows so allocated buffer capacity stays within 2x used bytes.
        let filter = BooleanArray::from((0..32).map(|i| i % 4 != 0).collect::<Vec<_>>());
        let predicate = FilterBuilder::new(&filter).build();

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(32);
        in_progress
            .copy_rows_by_filter_from(Arc::new(array.clone()), &predicate)
            .unwrap();
        let output = in_progress.finish().unwrap();
        let output = output.as_binary_view();

        let expected = predicate.filter(&array).unwrap();
        assert_eq!(output, expected.as_binary_view());
        assert!(
            output
                .data_buffers()
                .iter()
                .any(|buffer| std::ptr::addr_eq(buffer.as_ptr(), source_buffer)),
            "expected dense filtered output to reuse the source data buffer"
        );
        output.to_data().validate_full().unwrap();
    }

    #[test]
    fn test_copy_rows_by_filter_from_compacts_sparse_non_inline_buffers() {
        let values = (0..32)
            .map(|i| format!("This value is longer than 12 bytes: {i}").into_bytes())
            .collect::<Vec<_>>();
        let array = BinaryViewArray::from_iter(values.iter().map(|v| Some(v.as_slice())));
        assert!(!array.data_buffers().is_empty());
        let source_buffer = array.data_buffers()[0].as_ptr();

        let filter = BooleanArray::from((0..32).map(|i| i == 3 || i == 29).collect::<Vec<_>>());
        let predicate = FilterBuilder::new(&filter).build();

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(32);
        in_progress
            .copy_rows_by_filter_from(Arc::new(array), &predicate)
            .unwrap();
        let output = in_progress.finish().unwrap();
        let output = output.as_binary_view();

        assert_eq!(output.len(), 2);
        assert_eq!(output.value(0), values[3].as_slice());
        assert_eq!(output.value(1), values[29].as_slice());
        assert!(
            !output
                .data_buffers()
                .iter()
                .any(|buffer| std::ptr::addr_eq(buffer.as_ptr(), source_buffer)),
            "expected sparse filtered output to compact into a new data buffer"
        );
        output.to_data().validate_full().unwrap();
    }

    #[test]
    fn test_copy_rows_by_filter_from_compacts_across_buffer_rollover() {
        // Two 20 KiB selections per batch out of 8 x 20 KiB rows guarantee
        // compaction. Batch 1 fills 40 KiB of a 64 KiB block, so batch 2 rolls
        // over to a new block mid-batch.
        let value_len = 20 * 1024;
        let make_batch = |tag: u8| {
            let mut values: Vec<Option<Vec<u8>>> = (0..8)
                .map(|row| Some(vec![tag.wrapping_add(row); value_len]))
                .collect();
            values.insert(4, Some(b"short".to_vec()));
            BinaryViewArray::from_iter(values.iter().map(|v| v.as_deref()))
        };

        let first = make_batch(1);
        let second = make_batch(100);
        let first_bufs: Vec<_> = first.data_buffers().iter().map(|b| b.as_ptr()).collect();
        let second_bufs: Vec<_> = second.data_buffers().iter().map(|b| b.as_ptr()).collect();

        let filter = BooleanArray::from(vec![
            false, true, false, false, true, false, true, false, false,
        ]);
        let predicate = FilterBuilder::new(&filter).build();

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(8);
        in_progress
            .copy_rows_by_filter_from(Arc::new(first.clone()), &predicate)
            .unwrap();
        in_progress
            .copy_rows_by_filter_from(Arc::new(second.clone()), &predicate)
            .unwrap();

        let output = in_progress.finish().unwrap();
        let output = output.as_binary_view();

        let expected_first = predicate.filter(&first).unwrap();
        let expected_second = predicate.filter(&second).unwrap();
        let expected = concat(&[expected_first.as_ref(), expected_second.as_ref()]).unwrap();
        assert_eq!(output, expected.as_binary_view());
        assert!(
            output.data_buffers().len() >= 2,
            "expected compaction to roll over across multiple output buffers"
        );
        for src_ptr in first_bufs.into_iter().chain(second_bufs) {
            assert!(
                !output
                    .data_buffers()
                    .iter()
                    .any(|buffer| std::ptr::addr_eq(buffer.as_ptr(), src_ptr)),
                "expected sparse source buffer to be compacted"
            );
        }
        output.to_data().validate_full().unwrap();
    }

    #[test]
    fn test_copy_rows_by_filter_from_skips_empty_buffer_on_rollover() {
        let values: Vec<Vec<u8>> = (0..8).map(|i| vec![b'a' + i; 128]).collect();
        let array = BinaryViewArray::from_iter(values.iter().map(|v| Some(v.as_slice())));
        let filter = BooleanArray::from((0..8).map(|i| i == 3).collect::<Vec<_>>());
        let predicate = FilterBuilder::new(&filter).build();

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(4);
        in_progress.current = Some(Vec::with_capacity(64));
        in_progress
            .copy_rows_by_filter_from(Arc::new(array), &predicate)
            .unwrap();

        let output = in_progress.finish().unwrap();
        let output = output.as_binary_view();

        assert_eq!(output.len(), 1);
        assert_eq!(output.value(0), values[3].as_slice());
        assert_eq!(output.data_buffers().len(), 1);
        assert_eq!(output.data_buffers()[0].len(), 128);
        output.to_data().validate_full().unwrap();
    }

    #[test]
    fn test_copy_rows_by_filter_from_drops_buffers_when_selected_rows_are_inline() {
        let values: Vec<Option<&[u8]>> = vec![
            Some(b"short"),
            Some(b"this value is definitely longer than 12 bytes"),
            None,
            Some(b"tiny"),
        ];
        let array = BinaryViewArray::from_iter(values);
        assert!(!array.data_buffers().is_empty());

        let filter = BooleanArray::from(vec![true, false, true, true]);
        let predicate = FilterBuilder::new(&filter).build();

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(4);
        in_progress
            .copy_rows_by_filter_from(Arc::new(array), &predicate)
            .unwrap();
        let output = in_progress.finish().unwrap();
        let output = output.as_binary_view();

        assert_eq!(output.len(), 3);
        assert_eq!(output.value(0), b"short");
        assert!(output.is_null(1));
        assert_eq!(output.value(2), b"tiny");
        assert!(
            output.data_buffers().is_empty(),
            "expected inline/null-only selection to drop external data buffers"
        );
        output.to_data().validate_full().unwrap();
    }

    #[test]
    fn test_copy_rows_by_filter_from_mixed_sparse_gc_and_dense_reuse() {
        let (dense_first_src, _) = non_inline_array(32);
        let dense_first_buf = dense_first_src.data_buffers()[0].as_ptr();
        let dense_filter = BooleanArray::from((0..32).map(|i| i % 4 != 0).collect::<Vec<_>>());
        let dense_pred = FilterBuilder::new(&dense_filter).build();

        let sparse_values: Vec<Option<Vec<u8>>> = (0..32)
            .map(|i| {
                if i == 15 {
                    None
                } else {
                    Some(format!("This value is longer than 12 bytes: {i}").into_bytes())
                }
            })
            .collect();
        let sparse_src = BinaryViewArray::from_iter(sparse_values.iter().map(|v| v.as_deref()));
        let sparse_buf = sparse_src.data_buffers()[0].as_ptr();
        let sparse_filter = BooleanArray::from(
            (0..32)
                .map(|i| i == 2 || i == 15 || i == 27)
                .collect::<Vec<_>>(),
        );
        let sparse_pred = FilterBuilder::new(&sparse_filter).build();

        let (dense_second_a, _) = non_inline_array(16);
        let (dense_second_b, _) = non_inline_array(16);
        let dense_second_src = concat(&[&dense_second_a, &dense_second_b])
            .unwrap()
            .as_binary_view()
            .clone();
        assert_eq!(dense_second_src.data_buffers().len(), 2);
        let dense_second_bufs: Vec<_> = dense_second_src
            .data_buffers()
            .iter()
            .map(|buffer| buffer.as_ptr())
            .collect();

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(64);
        // Dense selection populates `completed` before any compaction runs.
        in_progress
            .copy_rows_by_filter_from(Arc::new(dense_first_src.clone()), &dense_pred)
            .unwrap();
        // Sparse selection compacts into `self.current` with non-zero buffer index and nulls.
        in_progress
            .copy_rows_by_filter_from(Arc::new(sparse_src.clone()), &sparse_pred)
            .unwrap();
        // Dense selection flushes `self.current` to `completed` and remaps buffer indices.
        in_progress
            .copy_rows_by_filter_from(Arc::new(dense_second_src.clone()), &dense_pred)
            .unwrap();

        let output = in_progress.finish().unwrap();
        let output = output.as_binary_view();

        let expected_first = dense_pred.filter(&dense_first_src).unwrap();
        let expected_sparse = sparse_pred.filter(&sparse_src).unwrap();
        let expected_second = dense_pred.filter(&dense_second_src).unwrap();
        let expected = concat(&[
            expected_first.as_ref(),
            expected_sparse.as_ref(),
            expected_second.as_ref(),
        ])
        .unwrap();
        assert_eq!(output, expected.as_binary_view());
        assert!(
            output
                .data_buffers()
                .iter()
                .any(|buffer| std::ptr::addr_eq(buffer.as_ptr(), dense_first_buf)),
            "expected first dense source buffer to be reused"
        );
        assert!(
            !output
                .data_buffers()
                .iter()
                .any(|buffer| std::ptr::addr_eq(buffer.as_ptr(), sparse_buf)),
            "expected sparse source buffer to be compacted"
        );
        for dense_second_buf in dense_second_bufs {
            assert!(
                output
                    .data_buffers()
                    .iter()
                    .any(|buffer| std::ptr::addr_eq(buffer.as_ptr(), dense_second_buf)),
                "expected second dense source buffers to be reused"
            );
        }
        output.to_data().validate_full().unwrap();
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn test_copy_rows_by_filter_from_reuses_buffers_beyond_offset_limit() {
        // All views and buffers share one allocation, so the selection exceeds
        // `i32::MAX` bytes without using that much memory.
        let value_len = 16 * 1024 * 1024;
        let selected = i32::MAX as usize / value_len + 1;
        let buffer = Buffer::from_vec(vec![0u8; value_len]);
        let source_buffer = buffer.as_ptr();
        let view = ByteView::new(value_len as u32, &[0; 4]).as_u128();
        let array = BinaryViewArray::try_new(
            vec![view; selected + 1].into(),
            vec![buffer; 2 * selected + 1],
            None,
        )
        .unwrap();

        let filter = BooleanArray::from((0..=selected).map(|i| i < selected).collect::<Vec<_>>());
        let predicate = FilterBuilder::new(&filter).build();

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(selected);
        in_progress
            .copy_rows_by_filter_from(Arc::new(array), &predicate)
            .unwrap();
        let output = in_progress.finish().unwrap();
        let output = output.as_binary_view();

        assert_eq!(output.len(), selected);
        assert!(
            output
                .data_buffers()
                .iter()
                .all(|buffer| std::ptr::addr_eq(buffer.as_ptr(), source_buffer)),
            "expected a selection too large for one buffer to reuse the source data buffers"
        );
        output.to_data().validate_full().unwrap();
    }

    #[test]
    fn test_buffer_gc_plan_reuses_buffers_for_4_gib_selection() {
        // 256 * 16 MiB == 4 GiB (2^32). On 32-bit targets an unchecked `usize`
        // sum would wrap to 0 and return `InlineOnly`.
        let value_len = 16 * 1024 * 1024;
        let count = 256;
        let buffer = Buffer::from_vec(vec![0u8; value_len]);
        let view = ByteView::new(value_len as u32, &[0; 4]).as_u128();
        let array =
            BinaryViewArray::try_new(vec![view; count].into(), vec![buffer; 2 * count + 1], None)
                .unwrap();

        assert_eq!(
            buffer_gc_plan(array.views(), array.data_buffers()),
            BufferGcPlan::Reuse
        );
    }

    /// Build a compacted BinaryViewArray whose values all spill into external
    /// data buffers. `gc()` makes the buffers dense so the coalescer reuses them
    /// (`BufferGcPlan::Reuse`) rather than copying/compacting them.
    fn non_inline_array(n: usize) -> (BinaryViewArray, usize) {
        let values = (0..n)
            .map(|i| format!("This value is longer than 12 bytes: {i}").into_bytes())
            .collect::<Vec<_>>();
        let array = BinaryViewArray::from_iter(values.iter().map(|v| Some(v.as_slice()))).gc();
        assert!(!array.data_buffers().is_empty());
        let buffer_capacity = array.data_buffers().iter().map(|b| b.capacity()).sum();
        (array, buffer_capacity)
    }

    #[test]
    fn test_size_empty() {
        let in_progress = InProgressByteViewArray::<BinaryViewType>::new(64);
        assert_eq!(in_progress.size(), 0);
    }

    #[test]
    fn test_size_reused_buffers_not_double_counted() {
        let (array, buffer_capacity) = non_inline_array(64);
        let source: ArrayRef = Arc::new(array);

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(64);
        in_progress.set_source(Some(Arc::clone(&source)));

        in_progress.copy_rows(0, 60).unwrap();
        in_progress.copy_rows(60, 4).unwrap();

        // The reused buffers now live in `completed`, but while the source is
        // still set they are counted via the source, not `completed_buffers_size`,
        // to avoid double counting them.
        assert_eq!(in_progress.completed_buffers_size, 0);
        assert_eq!(
            in_progress.size_of_completed_buffers_from_current_source,
            buffer_capacity,
        );

        // Setting a new source commits the pending reused-buffer bytes, since the
        // old source (and its double count) is dropped.
        let other: ArrayRef = Arc::new(BinaryViewArray::from_iter(std::iter::once(Some(
            b"short".as_slice(),
        ))));
        in_progress.set_source(Some(Arc::clone(&other)));
        assert_eq!(in_progress.completed_buffers_size, buffer_capacity);
        assert_eq!(in_progress.size_of_completed_buffers_from_current_source, 0);

        // finish() releases everything.
        in_progress.finish().unwrap();
        assert_eq!(in_progress.completed_buffers_size, 0);
        assert_eq!(in_progress.size_of_completed_buffers_from_current_source, 0);
    }

    #[test]
    fn size_should_be_the_same_if_copying_multiple_time_from_same_source_or_once() {
        let (array, _buffer_capacity) = non_inline_array(64);
        let source: ArrayRef = Arc::new(array);

        let in_progress_size_with_split = {
            let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(64);
            in_progress.set_source(Some(Arc::clone(&source)));

            in_progress.copy_rows(0, 60).unwrap();
            in_progress.copy_rows(60, 4).unwrap();
            in_progress.set_source(None);

            in_progress.size()
        };

        let in_progress_size_without_split = {
            let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(64);
            in_progress.set_source(Some(Arc::clone(&source)));

            in_progress.copy_rows(0, 64).unwrap();
            in_progress.set_source(None);

            in_progress.size()
        };

        assert_eq!(in_progress_size_with_split, in_progress_size_without_split);
    }

    #[test]
    fn test_copy_rows_by_indices_inline_only() {
        let values: Vec<Option<&[u8]>> = vec![
            Some(b"a"),
            Some(b"bb"),
            None,
            Some(b"ccc"),
            Some(b"dddddddddddd"),
            Some(b"eee"),
        ];
        let source: ArrayRef = Arc::new(BinaryViewArray::from_iter(values.iter().copied()));
        assert!(source.as_binary_view().data_buffers().is_empty());
        let indices = UInt32Array::from(vec![5u32, 0, 2, 4, 1, 1, 3, 0]);

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(16);
        // SAFETY: `indices` contains no nulls and every index is less than `source.len()`.
        unsafe { in_progress.copy_rows_by_indices(&source, &indices).unwrap() };
        let actual = in_progress.finish().unwrap();

        let expected = take(source.as_ref(), &indices, None).unwrap();
        assert_eq!(actual.as_ref(), expected.as_ref());
        assert!(actual.as_binary_view().data_buffers().is_empty());
    }

    #[test]
    fn test_copy_rows_by_indices_reuses_same_source_buffers() {
        let (array, _) = non_inline_array(32);
        let source: ArrayRef = Arc::new(array);

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(64);

        let dense_indices = UInt32Array::from_iter_values(0..32u32);
        // SAFETY: both index arrays contain no nulls and every index is less than
        // `source.len()`.
        unsafe {
            in_progress
                .copy_rows_by_indices(&source, &dense_indices)
                .unwrap();
        }
        let after_first = in_progress.size();

        unsafe {
            in_progress
                .copy_rows_by_indices(&source, &UInt32Array::from(vec![1u32, 2, 4]))
                .unwrap();
        }
        let after_second = in_progress.size();

        let second_growth = after_second - after_first;
        assert!(
            second_growth <= 3 * size_of::<u128>(),
            "same-source re-entry added {second_growth} bytes"
        );

        in_progress.finish().unwrap();
    }

    #[test]
    fn test_copy_rows_by_indices_remaps_buffer_index() {
        let (array_a, _) = non_inline_array(8);
        let (array_b, _) = non_inline_array(8);
        let source_a: ArrayRef = Arc::new(array_a);
        let source_b: ArrayRef = Arc::new(array_b);

        let indices_a = UInt32Array::from(vec![0u32, 1, 3, 5, 7]);
        let indices_b = UInt32Array::from(vec![2u32, 5, 1, 6, 4]);

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(16);
        // SAFETY: both index arrays contain no nulls and every index is less than
        // its corresponding source length.
        unsafe {
            in_progress
                .copy_rows_by_indices(&source_a, &indices_a)
                .unwrap();
            in_progress
                .copy_rows_by_indices(&source_b, &indices_b)
                .unwrap();
        }
        let actual = in_progress.finish().unwrap();

        let taken_a = take(source_a.as_ref(), &indices_a, None).unwrap();
        let taken_b = take(source_b.as_ref(), &indices_b, None).unwrap();
        let expected = concat(&[taken_a.as_ref(), taken_b.as_ref()]).unwrap();
        assert_eq!(actual.as_ref(), expected.as_ref());

        let actual = actual.as_binary_view();
        assert_eq!(actual.data_buffers().len(), 2);
        for raw in &actual.views()[..indices_a.len()] {
            assert_eq!(ByteView::from(*raw).buffer_index, 0);
        }
        for raw in &actual.views()[indices_a.len()..] {
            assert_eq!(ByteView::from(*raw).buffer_index, 1);
        }
    }

    #[test]
    fn test_copy_rows_by_indices_compacts_into_single_buffer() {
        let (array, _) = non_inline_array(8);
        let source: ArrayRef = Arc::new(array);
        let indices = [0u32, 3, 7];
        let typed = source.as_binary_view();
        // SAFETY: every index is less than `typed.views().len()`.
        let selected_bytes =
            unsafe { selected_non_inline_bytes(typed.views(), &indices, usize::MAX) }.unwrap();

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(16);
        in_progress.nulls.append_n_non_nulls(indices.len());
        // SAFETY: every index selects a valid view from `typed`, whose views and
        // buffers come from the same validated ByteView array.
        unsafe {
            in_progress.append_indexed_views_and_copy_strings_with_max_buffer_size(
                typed.views(),
                &indices,
                typed.data_buffers(),
                selected_bytes,
                usize::MAX,
            );
        }
        let actual = in_progress.finish().unwrap();

        let expected = take(source.as_ref(), &UInt32Array::from(indices.to_vec()), None).unwrap();
        assert_eq!(actual.as_ref(), expected.as_ref());
        let actual = actual.as_binary_view();
        assert_eq!(actual.data_buffers().len(), 1);
        assert_eq!(actual.data_buffers()[0].len(), selected_bytes);
        actual.to_data().validate_full().unwrap();
    }

    #[test]
    fn test_copy_rows_by_indices_splits_compacted_buffers() {
        let (array, _) = non_inline_array(8);
        let source: ArrayRef = Arc::new(array);
        let indices = [0u32, 3, 7];
        let max_buffer_size = 80;
        let typed = source.as_binary_view();
        // SAFETY: every index is less than `typed.views().len()`.
        let selected_bytes =
            unsafe { selected_non_inline_bytes(typed.views(), &indices, max_buffer_size) }.unwrap();

        let mut in_progress = InProgressByteViewArray::<BinaryViewType>::new(16);
        in_progress.nulls.append_n_non_nulls(indices.len());
        // SAFETY: every index selects a valid view from `typed`, whose views and
        // buffers come from the same validated ByteView array.
        unsafe {
            in_progress.append_indexed_views_and_copy_strings_with_max_buffer_size(
                typed.views(),
                &indices,
                typed.data_buffers(),
                selected_bytes,
                max_buffer_size,
            );
        }
        let actual = in_progress.finish().unwrap();

        let expected = take(source.as_ref(), &UInt32Array::from(indices.to_vec()), None).unwrap();
        assert_eq!(actual.as_ref(), expected.as_ref());
        assert!(actual.as_binary_view().data_buffers().len() > 1);
        assert!(
            actual
                .as_binary_view()
                .data_buffers()
                .iter()
                .all(|buffer| buffer.len() <= max_buffer_size)
        );
        actual.to_data().validate_full().unwrap();
    }
}
