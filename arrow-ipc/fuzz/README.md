<!---
  SPDX-License-Identifier: Apache-2.0
  SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
  SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# `arrow-ipc` fuzz targets

Fuzz targets for the `arrow-ipc` readers. Run them by hand. No CI job runs them.

This crate is not a member of the arrow-rs workspace. It needs a nightly toolchain and
[`cargo-fuzz`](https://github.com/rust-fuzz/cargo-fuzz).

## Run

```bash
cargo install cargo-fuzz
cd arrow-ipc/fuzz

# Optional: write valid inputs into corpus/ so the fuzzer starts from well-formed IPC.
cargo run --example write_seeds

cargo +nightly fuzz run stream_decoder corpus/stream_decoder
cargo +nightly fuzz run file_reader corpus/file_reader
cargo +nightly fuzz run compressed_buffer_length
```

`cargo test --lib` runs every target function once on a few hand-made inputs. It needs no
nightly toolchain.

## Targets

A target fails on a panic, and on a decode call that grows the heap of its thread by more than
96 MiB. A reader returns an error for invalid input. It does not panic, and it does not
allocate without a bound.

| Target | Input | What it runs |
| --- | --- | --- |
| `stream_decoder` | 1 byte that selects a chunk size, then raw bytes | `StreamDecoder::decode` on the bytes, split in chunks. A chunk size of 1 makes every decoder state resume across calls. |
| `file_reader` | raw bytes | `FileReader::try_new` on the bytes, then every record batch. This covers the footer, the blocks, and `FileDecoder`. |
| `compressed_buffer_length` | `arbitrary` structure | A valid stream with one `Int8` column that is compressed with LZ4 frame or ZSTD. The column has up to 2^27 rows. Optionally, the stated decompressed length of one or all compressed buffers is replaced by a wrong value. `StreamDecoder` decodes the stream. |

The 96 MiB cap is 64 MiB, which a reader may reserve for a length that a message declares,
plus 32 MiB. `compressed_buffer_length` covers two inputs. An honest stream of a constant column
decodes to a large buffer from a few bytes. A stream that states a wrong length can make a reader
allocate that length.

Every target sets `with_max_decompressed_bytes` to 32 MiB on its reader. An honest stream of a
constant column has a high compression ratio, so only this opt-in limit bounds its decoded size.
Without the limit, `compressed_buffer_length` fails on an input of a few bytes.

## Not covered

- The writers, `StreamReader`, `FileReader` with a projection, `skip_validation`, and
  `RecordBatchDecoder` called directly.
- Compressed buffers of types other than `Int8`, and compressed dictionary batches.
- Memory use other than live heap bytes of the thread that decodes. The target does not measure
  the resident set or the time that a decode takes.
- The `with_require_alignment` option of `StreamDecoder`.
