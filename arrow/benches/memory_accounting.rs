// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Compares the heap that kernels and readers really allocate with what
//! `get_array_memory_size` reports and what `claim` charges to a `MemoryPool`.
//!
//! Each case runs at two input sizes. Scratch memory, which a case allocates
//! and frees before it returns, is never reported or claimed, so a pool can't
//! see it.
//!
//! Prints a table rather than timing anything. Run with:
//!
//! ```text
//! cargo bench -p arrow --features pool,ffi --bench memory_accounting
//! ```

use std::alloc::{GlobalAlloc, Layout, System};
use std::any::Any;
use std::cell::Cell;
use std::io::Cursor;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, Int32Array, Int64Array, Int64Builder, StringArray,
    StringBuilder, StringViewBuilder, UInt8Array, UInt32Array, make_array,
};
use arrow::buffer::{Buffer, ScalarBuffer};
use arrow::compute::kernels::{cmp, numeric, substring};
use arrow::compute::{
    BatchCoalescer, SortColumn, SortOptions, cast, concat, filter, interleave, lexsort_to_indices,
    like, sort, sort_to_indices, take,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ffi::{from_ffi, to_ffi};
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, Rows, SortField};
use arrow_buffer::{MemoryPool, TrackingMemoryPool};

thread_local! {
    static LIVE: Cell<usize> = const { Cell::new(0) };
    static PEAK: Cell<usize> = const { Cell::new(0) };
}

struct CountingAllocator;

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

// Counts per thread, so tests running in parallel don't see each other's
// allocations. Every case allocates and frees on the thread that runs it.
#[expect(unsafe_code)]
// SAFETY: only bookkeeping, every call is forwarded to `System`.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forwarded with the caller's layout.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            add(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forwarded with the caller's layout.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            add(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        sub(layout.size());
        // SAFETY: forwarded with the caller's pointer and layout.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: forwarded with the caller's arguments.
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            sub(layout.size());
            add(new_size);
        }
        new
    }
}

fn add(bytes: usize) {
    // `try_with` because the allocator runs during thread-local destruction.
    let _ = LIVE.try_with(|live| {
        let now = live.get() + bytes;
        live.set(now);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(now)));
    });
}

fn sub(bytes: usize) {
    let _ = LIVE.try_with(|live| live.set(live.get().saturating_sub(bytes)));
}

fn live() -> usize {
    LIVE.with(Cell::get)
}

/// What one run of a case allocated, in bytes.
#[derive(Debug, Clone, Copy)]
struct Measurement {
    /// Heap still allocated after the case, held by its output.
    retained: usize,
    /// Highest heap above the starting point while the case ran.
    peak: usize,
    /// `get_array_memory_size` of the output, `Rows::size` for rows, or what
    /// an unfinished builder's capacity methods add up to.
    reported: usize,
    /// Bytes charged to a `TrackingMemoryPool` by `claim` on the output.
    /// `None` for rows and builders, which can't be claimed.
    claimed: Option<usize>,
}

/// The output of a case: what `get_array_memory_size` and `claim` are asked about.
enum Output {
    Array(ArrayRef),
    Arrays(Vec<ArrayRef>),
    Batches(Vec<RecordBatch>),
    Rows(Rows),
    /// An unfinished builder, and the bytes its own methods say it holds.
    Builder {
        _builder: Box<dyn Any>,
        reported: usize,
    },
}

impl Output {
    fn reported(&self) -> usize {
        match self {
            Output::Array(a) => a.get_array_memory_size(),
            Output::Arrays(a) => a.iter().map(|a| a.get_array_memory_size()).sum(),
            Output::Batches(b) => b.iter().map(RecordBatch::get_array_memory_size).sum(),
            Output::Rows(r) => r.size(),
            Output::Builder { reported, .. } => *reported,
        }
    }

    fn claimed(&self) -> Option<usize> {
        let pool = TrackingMemoryPool::default();
        match self {
            Output::Array(a) => a.claim(&pool),
            Output::Arrays(a) => a.iter().for_each(|a| a.claim(&pool)),
            Output::Batches(b) => b.iter().for_each(|b| b.claim(&pool)),
            Output::Rows(_) | Output::Builder { .. } => return None,
        }
        Some(pool.used())
    }
}

/// Runs `case` on this thread and measures it. Its inputs are built before the
/// call, so only the work of the case is counted.
fn measure(case: impl FnOnce() -> Output) -> Measurement {
    let start = live();
    PEAK.with(|p| p.set(start));
    let output = case();
    let retained = live().saturating_sub(start);
    let peak = PEAK.with(Cell::get).saturating_sub(start);
    let reported = output.reported();
    let claimed = output.claimed();
    drop(output);
    Measurement {
        retained,
        peak,
        reported,
        claimed,
    }
}

/// A small deterministic generator, so the inputs are the same on every run.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
}

/// Inputs shared by the cases at one size.
struct Inputs {
    rows: usize,
    ints: ArrayRef,
    ints2: ArrayRef,
    strings: ArrayRef,
    mask: BooleanArray,
    indices: UInt32Array,
    interleave_indices: Vec<(usize, usize)>,
    int_strings: ArrayRef,
    batch: RecordBatch,
    csv: Vec<u8>,
    json: Vec<u8>,
    ipc: Vec<u8>,
}

impl Inputs {
    fn new(rows: usize) -> Self {
        let mut rng = Lcg(42);
        let ints: Int64Array = (0..rows)
            .map(|_| {
                let v = rng.next();
                (!v.is_multiple_of(10)).then_some((v % 1_000_000) as i64)
            })
            .collect();
        let ints2: Int64Array = (0..rows).map(|_| Some(rng.next() as i64 % 1000)).collect();
        let strings: StringArray = (0..rows)
            .map(|_| {
                let v = rng.next();
                (!v.is_multiple_of(10)).then(|| "x".repeat((v % 32) as usize) + &v.to_string())
            })
            .collect();
        let mask: BooleanArray = (0..rows)
            .map(|_| Some(rng.next().is_multiple_of(2)))
            .collect();
        let indices: UInt32Array = (0..rows)
            .map(|_| Some((rng.next() % rows as u64) as u32))
            .collect();
        let interleave_indices = indices
            .values()
            .iter()
            .enumerate()
            .map(|(n, i)| (n % 2, *i as usize))
            .collect();
        let int_strings: StringArray = ints2.iter().map(|v| v.map(|v| v.to_string())).collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
        ]));
        let ints: ArrayRef = Arc::new(ints);
        let strings: ArrayRef = Arc::new(strings);
        let batch =
            RecordBatch::try_new(schema, vec![Arc::clone(&ints), Arc::clone(&strings)]).unwrap();

        let mut csv = Vec::new();
        arrow::csv::Writer::new(&mut csv).write(&batch).unwrap();
        let mut json = Vec::new();
        {
            let mut writer = arrow::json::LineDelimitedWriter::new(&mut json);
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        let mut ipc = Vec::new();
        {
            let mut writer =
                arrow::ipc::writer::StreamWriter::try_new(&mut ipc, &batch.schema()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }

        Self {
            rows,
            ints,
            ints2: Arc::new(ints2),
            strings,
            mask,
            indices,
            interleave_indices,
            int_strings: Arc::new(int_strings),
            batch,
            csv,
            json,
            ipc,
        }
    }
}

type Case = (&'static str, fn(&Inputs) -> Output);

fn cases() -> Vec<Case> {
    vec![
        ("add i64", |i| {
            Output::Array(numeric::add(&i.ints, &i.ints2).unwrap())
        }),
        ("eq i64", |i| {
            Output::Array(Arc::new(cmp::eq(&i.ints, &i.ints2).unwrap()))
        }),
        ("filter i64", |i| {
            Output::Array(filter(&i.ints, &i.mask).unwrap())
        }),
        ("filter utf8", |i| {
            Output::Array(filter(&i.strings, &i.mask).unwrap())
        }),
        ("take i64", |i| {
            Output::Array(take(&i.ints, &i.indices, None).unwrap())
        }),
        ("take utf8", |i| {
            Output::Array(take(&i.strings, &i.indices, None).unwrap())
        }),
        ("concat utf8", |i| {
            Output::Array(concat(&[i.strings.as_ref(), i.strings.as_ref()]).unwrap())
        }),
        ("sort_to_indices i64", |i| {
            Output::Array(Arc::new(sort_to_indices(&i.ints, None, None).unwrap()))
        }),
        ("sort utf8", |i| {
            let options = SortOptions::default();
            Output::Array(sort(&i.strings, Some(options)).unwrap())
        }),
        ("lexsort_to_indices", |i| {
            let columns = [
                SortColumn {
                    values: Arc::clone(&i.ints2),
                    options: None,
                },
                SortColumn {
                    values: Arc::clone(&i.strings),
                    options: None,
                },
            ];
            Output::Array(Arc::new(lexsort_to_indices(&columns, None).unwrap()))
        }),
        ("RowConverter i64, utf8", |i| {
            let converter = RowConverter::new(vec![
                SortField::new(DataType::Int64),
                SortField::new(DataType::Utf8),
            ])
            .unwrap();
            let columns = [Arc::clone(&i.ints), Arc::clone(&i.strings)];
            Output::Rows(converter.convert_columns(&columns).unwrap())
        }),
        ("interleave utf8", |i| {
            let values = [i.strings.as_ref(), i.strings.as_ref()];
            Output::Array(interleave(&values, &i.interleave_indices).unwrap())
        }),
        ("BatchCoalescer filter", |i| {
            let mut coalescer = BatchCoalescer::new(i.batch.schema(), 8192);
            let mut batches = Vec::new();
            for offset in (0..i.rows).step_by(1024) {
                let len = 1024.min(i.rows - offset);
                let mask = i.mask.slice(offset, len);
                coalescer
                    .push_batch_with_filter(i.batch.slice(offset, len), &mask)
                    .unwrap();
                while let Some(batch) = coalescer.next_completed_batch() {
                    batches.push(batch);
                }
            }
            coalescer.finish_buffered_batch().unwrap();
            while let Some(batch) = coalescer.next_completed_batch() {
                batches.push(batch);
            }
            Output::Batches(batches)
        }),
        ("cast i64 to utf8", |i| {
            Output::Array(cast(&i.ints, &DataType::Utf8).unwrap())
        }),
        ("cast utf8 to i32", |i| {
            Output::Array(cast(&i.int_strings, &DataType::Int32).unwrap())
        }),
        ("cast utf8 to dict", |i| {
            let dict = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
            Output::Array(cast(&i.int_strings, &dict).unwrap())
        }),
        ("substring utf8", |i| {
            Output::Array(substring::substring(&i.strings, 1, Some(4)).unwrap())
        }),
        ("like utf8", |i| {
            let pattern = StringArray::new_scalar("%x1%");
            Output::Array(Arc::new(like(&i.strings, &pattern).unwrap()))
        }),
        ("slice i64 (1%)", |i| {
            Output::Array(i.ints.slice(0, i.rows / 100))
        }),
        ("Int64Builder", |i| {
            let mut b = Int64Builder::new();
            for v in i.ints.as_any().downcast_ref::<Int64Array>().unwrap() {
                b.append_option(v);
            }
            Output::Array(Arc::new(b.finish()))
        }),
        ("StringBuilder", |i| {
            let mut b = StringBuilder::new();
            for v in i.strings.as_any().downcast_ref::<StringArray>().unwrap() {
                b.append_option(v);
            }
            Output::Array(Arc::new(b.finish()))
        }),
        ("Int64Builder unfinished", |i| {
            let mut b = Int64Builder::new();
            for v in i.ints.as_any().downcast_ref::<Int64Array>().unwrap() {
                b.append_option(v);
            }
            let reported = b.capacity() * size_of::<i64>() + b.validity_capacity();
            Output::Builder {
                _builder: Box::new(b),
                reported,
            }
        }),
        ("StringBuilder unfinished", |i| {
            let mut b = StringBuilder::new();
            for v in i.strings.as_any().downcast_ref::<StringArray>().unwrap() {
                b.append_option(v);
            }
            let reported = b.values_capacity()
                + b.offsets_capacity() * size_of::<i32>()
                + b.validity_capacity();
            Output::Builder {
                _builder: Box::new(b),
                reported,
            }
        }),
        ("StringViewBuilder unfinished", |i| {
            let mut b = StringViewBuilder::new();
            for v in i.strings.as_any().downcast_ref::<StringArray>().unwrap() {
                b.append_option(v);
            }
            let reported = b.allocated_size();
            Output::Builder {
                _builder: Box::new(b),
                reported,
            }
        }),
        ("bytes::Bytes 1% slice", |i| {
            // Only the slice is wrapped, but it keeps the whole allocation alive.
            let bytes = bytes::Bytes::from(vec![1u8; i.rows * 8]);
            let slice = bytes.slice(0..i.rows * 8 / 100);
            drop(bytes);
            let values = ScalarBuffer::<u8>::from(Buffer::from(slice));
            Output::Array(Arc::new(UInt8Array::new(values, None)))
        }),
        ("bytes::Bytes wrapped twice", |i| {
            // Two buffers over the same memory, each with its own reservation.
            let bytes = bytes::Bytes::from(vec![1u8; i.rows * 8]);
            let arrays = (0..2)
                .map(|_| {
                    let values = ScalarBuffer::<u8>::from(Buffer::from(bytes.clone()));
                    Arc::new(UInt8Array::new(values, None)) as ArrayRef
                })
                .collect();
            Output::Arrays(arrays)
        }),
        ("FFI import i64", |i| ffi_round_trip(i.rows, i.rows)),
        ("FFI import i64 1% slice", |i| {
            ffi_round_trip(i.rows, i.rows / 100)
        }),
        ("Int32Array from Vec", |i| {
            let v: Vec<i32> = (0..i.rows as i32).collect();
            Output::Array(Arc::new(Int32Array::from(v)))
        }),
        ("csv read", |i| {
            let reader = arrow::csv::ReaderBuilder::new(i.batch.schema())
                .with_header(true)
                .with_batch_size(8192)
                .build(Cursor::new(i.csv.as_slice()))
                .unwrap();
            Output::Batches(reader.collect::<Result<_, _>>().unwrap())
        }),
        ("json read", |i| {
            let reader = arrow::json::ReaderBuilder::new(i.batch.schema())
                .with_batch_size(8192)
                .build(Cursor::new(i.json.as_slice()))
                .unwrap();
            Output::Batches(reader.collect::<Result<_, _>>().unwrap())
        }),
        ("ipc stream read", |i| {
            let reader =
                arrow::ipc::reader::StreamReader::try_new(Cursor::new(i.ipc.as_slice()), None)
                    .unwrap();
            Output::Batches(reader.collect::<Result<_, _>>().unwrap())
        }),
    ]
}

/// Exports the first `len` of `rows` new `i64` values through the C data
/// interface and imports them, dropping the original. The import holds the
/// exported array's buffers alive through its release callback.
#[expect(unsafe_code)]
fn ffi_round_trip(rows: usize, len: usize) -> Output {
    let array = Int64Array::from_iter_values(0..rows as i64).slice(0, len);
    let (ffi_array, ffi_schema) = to_ffi(&array.to_data()).unwrap();
    drop(array);
    // SAFETY: both structs were just created by `to_ffi` and are moved in once.
    let data = unsafe { from_ffi(ffi_array, &ffi_schema) }.unwrap();
    Output::Array(make_array(data))
}

fn mib(bytes: usize) -> String {
    format!("{:.2}", bytes as f64 / (1024.0 * 1024.0))
}

fn main() {
    let small = Inputs::new(100_000);
    let large = Inputs::new(1_000_000);

    println!();
    println!(
        "MiB at {} rows. Scratch is peak minus retained.",
        large.rows
    );
    println!(
        "{:<30} {:>9} {:>9} {:>9} {:>9} {:>9} {:>14}",
        "case", "retained", "reported", "claimed", "peak", "scratch", "scratch @100k"
    );
    for (name, case) in cases() {
        let s = measure(|| case(&small));
        let l = measure(|| case(&large));
        println!(
            "{:<30} {:>9} {:>9} {:>9} {:>9} {:>9} {:>14}",
            name,
            mib(l.retained),
            mib(l.reported),
            l.claimed.map_or_else(|| "-".to_string(), mib),
            mib(l.peak),
            mib(l.peak.saturating_sub(l.retained)),
            mib(s.peak.saturating_sub(s.retained)),
        );
    }
}
