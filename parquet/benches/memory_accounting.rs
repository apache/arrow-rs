// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Compares the heap the Parquet reader really allocates with what
//! `get_array_memory_size` reports for the batches it returns, reading from
//! memory, from a file, and through the async reader.
//!
//! This is the Parquet half of `arrow/benches/memory_accounting.rs`, which
//! also compares `claim`. Scratch memory, which the reader allocates and frees
//! before it returns, is never reported, so a pool can't see it.
//!
//! Prints a table rather than timing anything. Run with:
//!
//! ```text
//! cargo bench -p parquet --features async --bench memory_accounting
//! ```

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::io::{Cursor, Write};
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{Field, Schema};
use bytes::Bytes;
use futures::TryStreamExt;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::{ArrowWriter, ParquetRecordBatchStreamBuilder};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;

thread_local! {
    static LIVE: Cell<usize> = const { Cell::new(0) };
    static PEAK: Cell<usize> = const { Cell::new(0) };
}

struct CountingAllocator;

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

// Counts per thread. The reader allocates and frees on the thread that runs it.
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

/// What one read allocated, in bytes.
struct Measurement {
    /// Heap still allocated after the read, held by the batches.
    retained: usize,
    /// Highest heap above the starting point during the read.
    peak: usize,
    /// `get_array_memory_size` of the batches.
    reported: usize,
}

const BATCH_SIZE: usize = 8192;

/// Where the reader reads the file from.
#[derive(Clone, Copy)]
enum Source {
    /// `Bytes` already in memory, which the reader slices without copying.
    Bytes,
    /// A file on disk, through the synchronous reader.
    File,
    /// An `AsyncRead`, through `ParquetRecordBatchStream`.
    Async,
}

/// Reads all of `file` from `source` and measures it. Everything the read
/// needs is set up before the measurement starts.
fn measure(file: &Bytes, source: Source) -> Measurement {
    match source {
        Source::Bytes => {
            let input = file.clone();
            measure_read(|| {
                ParquetRecordBatchReaderBuilder::try_new(input)
                    .unwrap()
                    .with_batch_size(BATCH_SIZE)
                    .build()
                    .unwrap()
                    .collect::<Result<_, _>>()
                    .unwrap()
            })
        }
        Source::File => {
            let mut input = tempfile::tempfile().unwrap();
            input.write_all(file).unwrap();
            measure_read(|| {
                ParquetRecordBatchReaderBuilder::try_new(input)
                    .unwrap()
                    .with_batch_size(BATCH_SIZE)
                    .build()
                    .unwrap()
                    .collect::<Result<_, _>>()
                    .unwrap()
            })
        }
        Source::Async => {
            // A current-thread runtime polls the read on this thread, where it is counted.
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let input = Cursor::new(file.clone());
            measure_read(|| {
                runtime.block_on(async {
                    ParquetRecordBatchStreamBuilder::new(input)
                        .await
                        .unwrap()
                        .with_batch_size(BATCH_SIZE)
                        .build()
                        .unwrap()
                        .try_collect()
                        .await
                        .unwrap()
                })
            })
        }
    }
}

fn measure_read(read: impl FnOnce() -> Vec<RecordBatch>) -> Measurement {
    let start = live();
    PEAK.with(|p| p.set(start));
    let batches = read();
    let retained = live().saturating_sub(start);
    let peak = PEAK.with(Cell::get).saturating_sub(start);
    let reported = batches.iter().map(RecordBatch::get_array_memory_size).sum();
    drop(batches);
    Measurement {
        retained,
        peak,
        reported,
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

/// One column of `rows` values: nullable `i64`, random strings, or strings
/// with 100 distinct values.
fn column(kind: &str, rows: usize) -> ArrayRef {
    let mut rng = Lcg(42);
    match kind {
        "i64" => Arc::new(
            (0..rows)
                .map(|_| {
                    let v = rng.next();
                    (!v.is_multiple_of(10)).then_some((v % 1_000_000) as i64)
                })
                .collect::<Int64Array>(),
        ),
        "utf8" => Arc::new(
            (0..rows)
                .map(|_| {
                    let v = rng.next();
                    (!v.is_multiple_of(10)).then(|| "x".repeat((v % 32) as usize) + &v.to_string())
                })
                .collect::<StringArray>(),
        ),
        "utf8 dict" => Arc::new(
            (0..rows)
                .map(|_| Some(format!("value-{}", rng.next() % 100)))
                .collect::<StringArray>(),
        ),
        _ => unreachable!(),
    }
}

/// Writes one column to an in-memory Parquet file.
fn write(kind: &str, rows: usize, compression: Compression) -> Bytes {
    let values = column(kind, rows);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "c",
        values.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values]).unwrap();
    let props = WriterProperties::builder()
        .set_compression(compression)
        .set_dictionary_enabled(kind == "utf8 dict")
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    Bytes::from(out)
}

fn mib(bytes: usize) -> String {
    format!("{:.2}", bytes as f64 / (1024.0 * 1024.0))
}

fn main() {
    const SMALL: usize = 100_000;
    const LARGE: usize = 1_000_000;
    let compressions = [
        ("none", Compression::UNCOMPRESSED),
        ("snappy", Compression::SNAPPY),
        ("zstd", Compression::ZSTD(ZstdLevel::default())),
    ];

    println!();
    println!(
        "MiB at {LARGE} rows in one row group, read in batches of {BATCH_SIZE}. Scratch is peak minus retained."
    );
    println!(
        "{:<26} {:>9} {:>9} {:>9} {:>9} {:>9} {:>14}",
        "case", "file", "retained", "reported", "peak", "scratch", "scratch @100k"
    );
    let sources = [
        ("bytes", Source::Bytes),
        ("file", Source::File),
        ("async", Source::Async),
    ];
    for kind in ["i64", "utf8", "utf8 dict"] {
        for (codec, compression) in compressions {
            let small = write(kind, SMALL, compression);
            let large = write(kind, LARGE, compression);
            for (source_name, source) in sources {
                let s = measure(&small, source);
                let l = measure(&large, source);
                println!(
                    "{:<26} {:>9} {:>9} {:>9} {:>9} {:>9} {:>14}",
                    format!("{kind} {codec} {source_name}"),
                    mib(large.len()),
                    mib(l.retained),
                    mib(l.reported),
                    mib(l.peak),
                    mib(l.peak.saturating_sub(l.retained)),
                    mib(s.peak.saturating_sub(s.retained)),
                );
            }
        }
    }
}
