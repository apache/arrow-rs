// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Write an Avro Object Container File through a borrowed Apache OpenDAL writer.
//!
//! Run with `cargo run -p arrow-avro --features async --example async_opendal`.

use arrow_array::record_batch;
use arrow_avro::errors::AvroError;
use arrow_avro::reader::ReaderBuilder;
use arrow_avro::writer::AsyncArrowWriter;
use arrow_avro::writer::async_writer::AsyncFileWriter;
use bytes::Bytes;
use opendal::{Operator, Writer, services::Memory};

struct OpenDalSink(Writer);

impl AsyncFileWriter for &mut OpenDalSink {
    async fn write(&mut self, bytes: Bytes) -> Result<(), AvroError> {
        self.0.write(bytes).await.map_err(to_avro_error)
    }

    async fn complete(&mut self) -> Result<(), AvroError> {
        self.0.close().await.map_err(to_avro_error)?;
        Ok(())
    }
}

fn to_avro_error(error: opendal::Error) -> AvroError {
    AvroError::External(error.into())
}

#[tokio::main]
async fn main() -> Result<(), AvroError> {
    let operator = Operator::new(Memory::default()).map_err(to_avro_error)?;
    let path = "example.avro";
    let batch = record_batch!(("id", Int64, [1, 2, 3]))?;
    let mut sink = OpenDalSink(operator.writer(path).await.map_err(to_avro_error)?);
    let mut writer = AsyncArrowWriter::try_new(&mut sink, batch.schema()).await?;
    writer.write(&batch).await?;
    writer.close().await?;

    let bytes = operator.read(path).await.map_err(to_avro_error)?.to_bytes();
    let mut reader = ReaderBuilder::new().build(bytes.as_ref())?;
    let decoded = reader.next().expect("one batch")?;
    assert_eq!(decoded.columns(), batch.columns());
    Ok(())
}
