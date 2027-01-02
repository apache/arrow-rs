// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Checks that converting between buffer types does not leak memory when the `pool` feature
//! is enabled. This needs its own test binary because it replaces the global allocator.
//!
//! The leak this guards against only occurs on platforms where locking a
//! [`std::sync::Mutex`] allocates, such as macOS.

#![cfg(feature = "pool")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use arrow_buffer::{Buffer, MemoryPool, MutableBuffer, TrackingMemoryPool};

thread_local! {
    /// Net number of bytes allocated by the current thread
    static ALLOCATED: Cell<isize> = const { Cell::new(0) };
}

struct CountingAllocator;

// SAFETY: defers to `System` for all allocations
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATED.set(ALLOCATED.get() + layout.size() as isize);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        ALLOCATED.set(ALLOCATED.get() - layout.size() as isize);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// Returns the number of bytes still allocated after running `f`
fn leaked(f: impl Fn()) -> isize {
    // Exclude anything that is lazily initialized once
    f();
    let before = ALLOCATED.get();
    f();
    ALLOCATED.get() - before
}

fn mutable_buffer() -> MutableBuffer {
    let mut buffer = MutableBuffer::new(8);
    buffer.push(1_u64);
    buffer
}

#[test]
fn test_mutable_buffer_into_buffer() {
    let pool = TrackingMemoryPool::default();
    assert_eq!(leaked(|| drop(Buffer::from(mutable_buffer()))), 0);

    let claimed = || {
        let buffer = mutable_buffer();
        buffer.claim(&pool);
        let buffer = Buffer::from(buffer);
        assert_eq!(pool.used(), buffer.capacity());
    };
    assert_eq!(leaked(claimed), 0);
    assert_eq!(pool.used(), 0);
}

#[test]
fn test_buffer_into_mutable() {
    let pool = TrackingMemoryPool::default();
    let unclaimed = || drop(Buffer::from(mutable_buffer()).into_mutable().unwrap());
    assert_eq!(leaked(unclaimed), 0);

    let claimed = || {
        let buffer = Buffer::from(mutable_buffer());
        buffer.claim(&pool);
        let buffer = buffer.into_mutable().unwrap();
        assert_eq!(pool.used(), buffer.capacity());
    };
    assert_eq!(leaked(claimed), 0);
    assert_eq!(pool.used(), 0);
}

#[test]
fn test_buffer_into_vec() {
    let pool = TrackingMemoryPool::default();
    let unclaimed = || drop(Buffer::from_vec(vec![1_u64]).into_vec::<u64>().unwrap());
    assert_eq!(leaked(unclaimed), 0);

    let claimed = || {
        let buffer = Buffer::from_vec(vec![1_u64]);
        buffer.claim(&pool);
        let _vec = buffer.into_vec::<u64>().unwrap();
        assert_eq!(pool.used(), 0);
    };
    assert_eq!(leaked(claimed), 0);
}
