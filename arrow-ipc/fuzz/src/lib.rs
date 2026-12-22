// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Harnesses for the `arrow-ipc` fuzz targets.
//!
//! The targets in `fuzz_targets/` only call these functions, so the same code runs under
//! `cargo fuzz` and under `cargo test`.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::io::Cursor;
use std::sync::Arc;

use arbitrary::Arbitrary;
use arrow_array::{Int8Array, Int32Array, RecordBatch};
use arrow_buffer::Buffer;
use arrow_ipc::reader::{FileReaderBuilder, StreamDecoder};
use arrow_ipc::writer::{FileWriter, IpcWriteOptions, StreamWriter};
use arrow_ipc::{CompressionType, MessageHeader, root_as_message};
use arrow_schema::{DataType, Field, Schema};

/// Extra heap a single decode call may hold, in bytes.
///
/// A reader may reserve 64 MiB for a length that a message declares, before it has seen the
/// bytes. The cap adds 32 MiB to that. A reader that needs more for an input of a few KiB
/// has no bound on its allocations, and the run must fail instead of pass.
const DECODE_CAP_BYTES: isize = 96 << 20;

/// Limit on the decompressed bytes of one message, set on every reader.
///
/// A compressed buffer states its own length, and an honest stream of a constant column
/// decodes to a large buffer from a few bytes. Only the opt-in limit bounds that. The cap is
/// well under [`DECODE_CAP_BYTES`], because a growing output can hold up to twice the limit.
const MAX_DECOMPRESSED_BYTES: usize = 32 << 20;

thread_local! {
    /// Net heap bytes the current thread allocated since [`Capped::new`], or `None` when unarmed.
    /// A `const` initialiser keeps the access free of allocation, which an allocator needs.
    static GROWTH: Cell<Option<isize>> = const { Cell::new(None) };
}

/// A global allocator that aborts the process when an armed thread passes [`DECODE_CAP_BYTES`].
struct CappedAlloc;

#[global_allocator]
static ALLOC: CappedAlloc = CappedAlloc;

fn track(delta: isize) {
    let _ = GROWTH.try_with(|growth| {
        if let Some(total) = growth.get() {
            let total = total.saturating_add(delta);
            growth.set(Some(total));
            if total > DECODE_CAP_BYTES {
                // Disarm first: printing allocates, and that must not trip this check again.
                growth.set(None);
                eprintln!("allocation cap exceeded: {total} bytes, limit {DECODE_CAP_BYTES}");
                std::process::abort();
            }
        }
    });
}

// SAFETY: every call is forwarded to `System` with the caller's layout. `track` only observes
// sizes and never changes a pointer or a layout.
unsafe impl GlobalAlloc for CappedAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        track(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        track(layout.size() as isize);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        track(-(layout.size() as isize));
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        track(new_size as isize - layout.size() as isize);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

/// Limits the heap growth of the current thread while it is alive.
struct Capped;

impl Capped {
    fn new() -> Self {
        GROWTH.set(Some(0));
        Self
    }
}

impl Drop for Capped {
    fn drop(&mut self) {
        GROWTH.set(None);
    }
}

/// A [`StreamDecoder`] with the limit on decompressed bytes that every target sets.
fn decoder() -> StreamDecoder {
    StreamDecoder::new().with_max_decompressed_bytes(Some(MAX_DECOMPRESSED_BYTES))
}

/// Feed a stream to [`StreamDecoder`] in chunks.
///
/// The first byte selects the chunk size, the rest is the stream. A chunk size of 1 forces
/// every state of the decoder to resume across calls.
pub fn stream_decoder(data: &[u8]) {
    let Some((&selector, stream)) = data.split_first() else {
        return;
    };
    let chunk_size = match selector {
        0 => stream.len().max(1),
        n => usize::from(n),
    };
    let _cap = Capped::new();
    let mut decoder = decoder();
    for chunk in stream.chunks(chunk_size) {
        let mut buffer = Buffer::from_slice_ref(chunk);
        while !buffer.is_empty() {
            match decoder.decode(&mut buffer) {
                Ok(Some(batch)) => {
                    std::hint::black_box(batch.get_array_memory_size());
                }
                Ok(None) => {}
                Err(_) => return,
            }
        }
    }
    let _ = decoder.finish();
}

/// Read every record batch of an IPC file held in memory.
pub fn file_reader(data: &[u8]) {
    let _cap = Capped::new();
    let builder =
        FileReaderBuilder::new().with_max_decompressed_bytes(Some(MAX_DECOMPRESSED_BYTES));
    let Ok(reader) = builder.build(Cursor::new(data)) else {
        return;
    };
    for batch in reader {
        match batch {
            Ok(batch) => {
                std::hint::black_box(batch.get_array_memory_size());
            }
            Err(_) => return,
        }
    }
}

/// A small valid IPC file, as a seed for [`file_reader`].
pub fn seed_file() -> Vec<u8> {
    let schema = Schema::new(vec![Field::new("c", DataType::Int32, false)]);
    let column = Int32Array::from(vec![1, 2, 3]);
    let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![Arc::new(column)]).unwrap();
    let mut out = Vec::new();
    let mut writer = FileWriter::try_new(&mut out, &schema).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    out
}

/// The compression codec of a generated stream.
#[derive(Debug, Clone, Copy, Arbitrary)]
pub enum Codec {
    Lz4Frame,
    Zstd,
}

impl Codec {
    fn compression_type(self) -> CompressionType {
        match self {
            Codec::Lz4Frame => CompressionType::LZ4_FRAME,
            Codec::Zstd => CompressionType::ZSTD,
        }
    }
}

/// A wrong decompressed length that replaces the real one in a compressed buffer.
#[derive(Debug, Clone, Arbitrary)]
pub struct Lie {
    /// The stated length is `2^log2 + extra`, so it spans 1 byte to 128 TiB.
    pub log2: u8,
    pub extra: u16,
    /// Selects which compressed buffer states the wrong length. `None` changes all of them.
    pub buffer: Option<u8>,
}

/// A valid IPC stream with one compressed record batch.
///
/// A constant column compresses to a few bytes. With `lie: None` the stream is a decompression
/// bomb: its stated lengths are true, and its decoded size is `rows` bytes.
#[derive(Debug, Clone, Arbitrary)]
pub struct CompressedStream {
    pub codec: Codec,
    /// The column has `2^(rows_log2 % 28) + rows_extra` rows of one byte each.
    pub rows_log2: u8,
    pub rows_extra: u16,
    pub value: i8,
    pub lie: Option<Lie>,
}

impl CompressedStream {
    fn rows(&self) -> usize {
        (1_usize << (self.rows_log2 % 28)) + usize::from(self.rows_extra)
    }

    /// Encode the stream with the real lengths.
    pub fn honest_bytes(&self) -> Vec<u8> {
        let schema = Schema::new(vec![Field::new("c", DataType::Int8, false)]);
        let column = Int8Array::from(vec![self.value; self.rows()]);
        let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![Arc::new(column)]).unwrap();
        let options = IpcWriteOptions::default()
            .try_with_compression(Some(self.codec.compression_type()))
            .unwrap();
        let mut out = Vec::new();
        let mut writer = StreamWriter::try_new_with_options(&mut out, &schema, options).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        drop(writer);
        out
    }

    /// Encode the stream, then overwrite the stated length of the buffers the lie selects.
    pub fn bytes(&self) -> Vec<u8> {
        let mut bytes = self.honest_bytes();
        let Some(lie) = &self.lie else {
            return bytes;
        };
        let stated = ((1_i64 << (lie.log2 % 47)) + i64::from(lie.extra)).to_le_bytes();
        let mut prefixes = Vec::new();
        let mut pos = 0;
        // Frame: continuation marker, i32 metadata length, metadata, body.
        while let Some(frame) = bytes.get(pos..pos + 8) {
            let Ok(meta_len) = usize::try_from(i32::from_le_bytes(frame[4..8].try_into().unwrap()))
            else {
                break;
            };
            if meta_len == 0 {
                break;
            }
            let meta_start = pos + 8;
            let Some(message) = bytes
                .get(meta_start..meta_start + meta_len)
                .and_then(|meta| root_as_message(meta).ok())
            else {
                break;
            };
            let body_start = meta_start + meta_len;
            if message.header_type() == MessageHeader::RecordBatch {
                let batch = message.header_as_record_batch().unwrap();
                for buffer in batch.buffers().iter().flatten() {
                    let at = body_start + usize::try_from(buffer.offset()).unwrap();
                    let compressed = buffer.length() >= 8
                        && bytes
                            .get(at..at + 8)
                            .is_some_and(|prefix| prefix != (-1_i64).to_le_bytes());
                    if compressed {
                        prefixes.push(at);
                    }
                }
            }
            pos = body_start + usize::try_from(message.bodyLength()).unwrap();
        }
        if prefixes.is_empty() {
            return bytes;
        }
        let selected = match lie.buffer {
            Some(i) => vec![prefixes[usize::from(i) % prefixes.len()]],
            None => prefixes,
        };
        for at in selected {
            bytes[at..at + 8].copy_from_slice(&stated);
        }
        bytes
    }
}

/// Decode a [`CompressedStream`] with [`StreamDecoder`]. An error is fine, a large allocation is not.
pub fn compressed_buffer_length(stream: &CompressedStream) {
    let bytes = stream.bytes();
    let mut buffer = Buffer::from_vec(bytes);
    let _cap = Capped::new();
    let mut decoder = decoder();
    while !buffer.is_empty() {
        match decoder.decode(&mut buffer) {
            Ok(Some(batch)) => {
                std::hint::black_box(batch.get_array_memory_size());
            }
            Ok(None) => {}
            Err(_) => return,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream(codec: Codec, lie: Option<Lie>) -> CompressedStream {
        CompressedStream {
            codec,
            rows_log2: 12,
            rows_extra: 3,
            value: 7,
            lie,
        }
    }

    fn lie() -> Lie {
        Lie {
            log2: 20,
            extra: 3,
            buffer: None,
        }
    }

    fn decode_all(bytes: Vec<u8>) -> Result<usize, arrow_schema::ArrowError> {
        let mut decoder = decoder();
        let mut buffer = Buffer::from_vec(bytes);
        let mut rows = 0;
        while !buffer.is_empty() {
            if let Some(batch) = decoder.decode(&mut buffer)? {
                rows += batch.num_rows();
            }
        }
        Ok(rows)
    }

    #[test]
    fn honest_stream_decodes_and_lying_stream_is_rejected() {
        for codec in [Codec::Lz4Frame, Codec::Zstd] {
            assert_eq!(decode_all(stream(codec, None).bytes()).unwrap(), 4099);
            assert!(
                decode_all(stream(codec, Some(lie())).bytes()).is_err(),
                "{codec:?}"
            );
        }
    }

    #[test]
    fn limit_refuses_an_honest_stream_that_decodes_past_it() {
        let bomb = CompressedStream {
            codec: Codec::Zstd,
            rows_log2: 26,
            rows_extra: 0,
            value: 0,
            lie: None,
        };
        let bytes = bomb.bytes();
        assert!(bytes.len() < 1 << 20, "{} bytes", bytes.len());
        assert!(decode_all(bytes).is_err());
    }

    #[test]
    fn targets_accept_a_valid_stream_and_a_valid_file() {
        let honest = stream(Codec::Zstd, None).bytes();
        let mut chunked = vec![17];
        chunked.extend_from_slice(&honest);
        stream_decoder(&chunked);
        compressed_buffer_length(&stream(Codec::Lz4Frame, Some(lie())));

        let file = seed_file();
        file_reader(&file);
        file_reader(&file[..file.len() / 2]);
    }

    #[test]
    fn targets_accept_garbage() {
        for input in [
            &[][..],
            &[0],
            &[1, 0xff, 0xff, 0xff, 0xff],
            &[0; 64],
            &[0xff; 64],
        ] {
            stream_decoder(input);
            file_reader(input);
        }
    }
}
