// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Checks that `interleave` and `take` allocate for the nested values they copy, rather than
//! for an index per nested value.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int8Type, Int32Type};
use arrow_array::{
    Array, BooleanArray, DictionaryArray, FixedSizeListArray, Int32Array, ListArray, RunArray,
    StringArray, StructArray, UInt32Array,
};
use arrow_buffer::{BooleanBuffer, OffsetBuffer};
use arrow_schema::{ArrowError, DataType, Field, Fields};
use arrow_select::interleave::interleave;
use arrow_select::take::take;

thread_local! {
    /// The largest allocation this thread requested while tracking
    static LARGEST_ALLOCATION: Cell<Option<usize>> = const { Cell::new(None) };
}

struct TrackingAllocator;

#[global_allocator]
static ALLOCATOR: TrackingAllocator = TrackingAllocator;

fn track(size: usize) {
    LARGEST_ALLOCATION.with(|largest| {
        if let Some(largest_size) = largest.get() {
            largest.set(Some(largest_size.max(size)));
        }
    });
}

// SAFETY: every call is forwarded to the system allocator
unsafe impl GlobalAlloc for TrackingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        track(layout.size());
        // SAFETY: forwarded with the caller's layout
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        track(layout.size());
        // SAFETY: forwarded with the caller's layout
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` was allocated by the system allocator with `layout`
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        track(new_size);
        // SAFETY: `ptr` was allocated by the system allocator with `layout`
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

/// Returns the result of `f` and the largest allocation it requested on this thread.
fn largest_allocation<T>(f: impl FnOnce() -> T) -> (T, usize) {
    LARGEST_ALLOCATION.set(Some(0));
    let result = f();
    (result, LARGEST_ALLOCATION.take().unwrap_or_default())
}

fn fixed_size_list_of(child: Arc<dyn Array>, size: i32) -> FixedSizeListArray {
    let field = Arc::new(Field::new_list_field(child.data_type().clone(), true));
    FixedSizeListArray::new(field, size, child, None)
}

#[test]
fn interleave_lists_allocates_for_the_values_they_hold() {
    // Two arrays of 256 rows of 32 Ki booleans, as alternating rows of about 1 MiB in all
    let booleans = |first: usize| {
        ListArray::new(
            Arc::new(Field::new_list_field(DataType::Boolean, false)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(32 * 1024, 256)),
            Arc::new(BooleanArray::new(
                BooleanBuffer::new_set(256 * 32 * 1024),
                None,
            )),
            None,
        )
        .slice(first, 256 - first)
    };
    let (a, b) = (booleans(0), booleans(1));
    let indices: Vec<_> = (0..255).map(|row| (row % 2, row / 2)).collect();
    let (result, largest) = largest_allocation(|| interleave(&[&a, &b], &indices).unwrap());
    assert_eq!(result.len(), 255);
    assert!(largest <= 2 * 1024 * 1024, "allocation of {largest} bytes");

    // The same rows in a struct beside a dictionary of their own in each array
    let structs = |lists: ListArray| {
        let labels: DictionaryArray<Int8Type> = std::iter::repeat_n("x", lists.len()).collect();
        StructArray::new(
            Fields::from(vec![
                Field::new("lists", lists.data_type().clone(), false),
                Field::new("labels", labels.data_type().clone(), false),
            ]),
            vec![Arc::new(lists), Arc::new(labels)],
            None,
        )
    };
    let (a, b) = (structs(a), structs(b));
    let (result, largest) = largest_allocation(|| interleave(&[&a, &b], &indices).unwrap());
    assert_eq!(result.len(), 255);
    assert!(largest <= 2 * 1024 * 1024, "allocation of {largest} bytes");

    // Lists of one-byte dictionary keys, 4 Ki a row
    let keys = |first: usize| {
        let labels: DictionaryArray<Int8Type> =
            std::iter::repeat_n(if first == 0 { "x" } else { "y" }, 256 * 4096).collect();
        ListArray::new(
            Arc::new(Field::new_list_field(labels.data_type().clone(), false)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(4096, 256)),
            Arc::new(labels),
            None,
        )
    };
    let (a, b) = (keys(0), keys(1));
    let (result, largest) = largest_allocation(|| interleave(&[&a, &b], &indices).unwrap());
    assert_eq!(result.as_list::<i32>().values().len(), 255 * 4096);
    assert!(largest <= 2 * 1024 * 1024, "allocation of {largest} bytes");
}

#[test]
fn interleave_short_nested_lists_allocates_for_their_rows() {
    // 1,024 rows of four list levels of three values each over 82,944 booleans, with or
    // without a struct around the values of each level
    let nested = |in_structs: bool| {
        let booleans = BooleanArray::from_iter((0..1024 * 81).map(|v| Some(v % 5 == 0)));
        let mut values: Arc<dyn Array> = Arc::new(booleans);
        for level in (0..4).rev() {
            if in_structs {
                let field = Field::new("values", values.data_type().clone(), false);
                values = Arc::new(StructArray::new(
                    Fields::from(vec![field]),
                    vec![values],
                    None,
                ));
            }
            values = Arc::new(ListArray::new(
                Arc::new(Field::new_list_field(values.data_type().clone(), false)),
                OffsetBuffer::from_lengths(std::iter::repeat_n(3, 1024 * 3usize.pow(level))),
                values,
                None,
            ));
        }
        values
    };
    let indices: Vec<_> = (0..1024).rev().map(|row| (0, row)).collect();

    for lists in [nested(false), nested(true)] {
        let (result, largest) =
            largest_allocation(|| interleave(&[lists.as_ref()], &indices).unwrap());

        for row in 0..1024 {
            let expected = lists.as_list::<i32>().value(1023 - row).to_data();
            assert_eq!(result.as_list::<i32>().value(row).to_data(), expected);
        }
        // An index for each boolean alone takes 1.3 MiB
        assert!(largest <= 256 * 1024, "allocation of {largest} bytes");
    }
}

#[test]
fn interleave_lists_of_strings_beyond_their_offsets_fails_before_allocating() {
    let strings = StringArray::from(vec!["x".repeat(1 << 18); 4]);
    let lists = ListArray::new(
        Arc::new(Field::new_list_field(DataType::Utf8, true)),
        OffsetBuffer::from_lengths([4]),
        Arc::new(strings),
        None,
    );
    let indices = vec![(0, 0); 2048];

    let (result, largest) = largest_allocation(|| interleave(&[&lists], &indices));

    assert!(matches!(result, Err(ArrowError::OffsetOverflowError(_))));
    assert!(largest <= 1024 * 1024, "allocation of {largest} bytes");
}

#[test]
fn take_fixed_size_list_of_booleans_allocates_for_the_rows_taken() {
    let size = 32 * 1024;
    let booleans = BooleanArray::from_iter((0..64 * size).map(|v| Some((v / size) % 3 == 0)));
    let lists = fixed_size_list_of(Arc::new(booleans), size as i32);
    let indices = UInt32Array::from_iter_values((0..32).map(|row| row * 2));

    let (taken, largest) = largest_allocation(|| take(&lists, &indices, None).unwrap());

    let taken = taken.as_fixed_size_list();
    assert_eq!(taken.len(), 32);
    for row in 0..32 {
        let expected = if (row * 2) % 3 == 0 { size } else { 0 };
        assert_eq!(taken.value(row).as_boolean().true_count(), expected);
    }
    // 128 KiB of values, where an index for each value takes 4 MiB
    assert!(largest <= 256 * 1024, "allocation of {largest} bytes");
}

#[test]
fn take_short_nested_fixed_size_lists_allocates_for_the_rows_taken() {
    // 1,024 rows of three levels of fixed-size lists of three over 27,648 booleans
    let booleans = BooleanArray::from_iter((0..1024 * 27).map(|v| Some(v % 5 == 0)));
    let mut lists = fixed_size_list_of(Arc::new(booleans), 3);
    for _ in 0..2 {
        lists = fixed_size_list_of(Arc::new(lists), 3);
    }
    let indices = UInt32Array::from_iter_values((0..1024).rev());

    let (taken, largest) = largest_allocation(|| take(&lists, &indices, None).unwrap());

    for row in 0..1024 {
        let expected = lists.value(1023 - row).to_data();
        assert_eq!(taken.as_fixed_size_list().value(row).to_data(), expected);
    }
    // An index for each boolean alone takes 108 KiB
    assert!(largest <= 64 * 1024, "allocation of {largest} bytes");
}

#[test]
fn take_fixed_size_list_of_one_run_allocates_for_the_runs_taken() {
    let size = 4096;
    let runs = RunArray::<Int32Type>::try_new(
        &Int32Array::from(vec![64 * size]),
        &Int32Array::from(vec![7]),
    )
    .unwrap();
    let lists = fixed_size_list_of(Arc::new(runs), size);
    let indices = UInt32Array::from_iter_values((0..64).rev());

    let (taken, largest) = largest_allocation(|| take(&lists, &indices, None).unwrap());

    let runs = taken.as_fixed_size_list().values().as_run::<Int32Type>();
    assert_eq!(runs.len(), 64 * size as usize);
    let values = runs.values().as_primitive::<Int32Type>();
    assert!(values.values().iter().all(|v| *v == 7));
    assert!(largest <= 64 * 1024, "allocation of {largest} bytes");
}
