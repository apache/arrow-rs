// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Stream an Avro Object Container File to an object store using Tokio's `AsyncWrite`.
//!
//! Enable the `tokio` feature of `object_store` to use `BufWriter`.
//! The Tokio interface copies data into the upload buffer. A custom
//! `AsyncFileWriter` can pass owned `Bytes` to `BufWriter::put` to avoid that copy.
//!
//! Run with `cargo run -p arrow-avro --features async --example async_object_store`.

use arrow_array::record_batch;
use arrow_avro::errors::AvroError;
use arrow_avro::writer::AsyncArrowWriter;
use object_store::buffered::BufWriter;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), AvroError> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let path = Path::from("example.avro");
    let batch = record_batch!(("id", Int64, [1, 2, 3]))?;

    // A small capacity triggers multipart upload even for this tiny file.
    let mut sink = BufWriter::with_capacity(Arc::clone(&store), path.clone(), 64);
    let result = async {
        let mut writer = AsyncArrowWriter::try_new(&mut sink, batch.schema()).await?;
        writer.write(&batch).await?;
        Ok(writer)
    }
    .await;

    // Borrowing the sink lets us abort if delivery of the header or a batch fails.
    // BufWriter::abort can panic once finish has started shutting down the sink.
    let mut writer = match result {
        Ok(writer) => writer,
        Err(error) => {
            if let Err(abort_error) = sink.abort().await {
                eprintln!("Failed to abort multipart upload: {abort_error}");
            }
            return Err(error);
        }
    };
    writer.finish().await?;

    let metadata = store.head(&path).await.map_err(std::io::Error::from)?;
    assert_eq!(metadata.size, writer.bytes_written());
    Ok(())
}
