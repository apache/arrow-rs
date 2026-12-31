// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Write valid inputs into `corpus/<target>/`, so the fuzzer starts from well-formed IPC.

use std::fs;
use std::path::Path;

use arrow_ipc_fuzz::{Codec, CompressedStream, seed_file};

fn main() -> std::io::Result<()> {
    let root = Path::new("corpus");
    for target in ["stream_decoder", "file_reader"] {
        fs::create_dir_all(root.join(target))?;
    }
    for (name, codec) in [("lz4", Codec::Lz4Frame), ("zstd", Codec::Zstd)] {
        let stream = CompressedStream {
            codec,
            rows_log2: 10,
            rows_extra: 0,
            value: 7,
            lie: None,
        };
        // The first byte of a `stream_decoder` input selects the chunk size.
        let mut whole = vec![0];
        whole.extend(stream.bytes());
        fs::write(
            root.join("stream_decoder").join(format!("{name}-whole")),
            whole,
        )?;
        let mut small_chunks = vec![7];
        small_chunks.extend(stream.bytes());
        fs::write(
            root.join("stream_decoder").join(format!("{name}-chunks")),
            small_chunks,
        )?;
    }
    fs::write(root.join("file_reader").join("file"), seed_file())
}
