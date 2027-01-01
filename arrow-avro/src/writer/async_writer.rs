// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Write Avro files and streams to Tokio writers or custom [`AsyncFileWriter`] sinks.

use super::format::{AvroFormat, AvroOcfFormat};
use super::{Writer, WriterBuilder};
use crate::compression::CompressionCodec;
use crate::errors::AvroError;
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use std::mem;
use std::sync::Arc;
use tokio::io::{AsyncWrite, AsyncWriteExt};

/// An asynchronous destination for the bytes produced by [`AsyncArrowWriter`].
///
/// Tokio writers that implement [`AsyncWrite`] + [`Unpin`] + [`Send`] work
/// directly, including through a mutable reference. Custom sinks can take
/// ownership of each [`Bytes`] buffer and decide when to send it.
///
/// If you import other I/O traits with the same method names, qualify calls
/// such as `AsyncFileWriter::flush(&mut sink).await`.
///
/// # Example
///
/// Implement the trait for a mutable reference to retain access to the sink
/// even if writing the file header fails.
///
/// ```
/// use arrow_array::record_batch;
/// use arrow_avro::errors::AvroError;
/// use arrow_avro::writer::AsyncArrowWriter;
/// use arrow_avro::writer::async_writer::AsyncFileWriter;
/// use bytes::Bytes;
///
/// #[derive(Default)]
/// struct Chunks(Vec<Bytes>);
///
/// impl AsyncFileWriter for &mut Chunks {
///     async fn write(&mut self, bytes: Bytes) -> Result<(), AvroError> {
///         self.0.push(bytes);
///         Ok(())
///     }
///
///     async fn complete(&mut self) -> Result<(), AvroError> {
///         Ok(())
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), AvroError> {
/// let batch = record_batch!(("id", Int32, [1, 2]))?;
/// let mut chunks = Chunks::default();
/// let mut writer = AsyncArrowWriter::try_new(&mut chunks, batch.schema()).await?;
/// writer.write(&batch).await?;
/// writer.flush().await?;
/// let len = writer.bytes_written();
/// writer.close().await?;
/// assert_eq!(len, chunks.0.iter().map(|b| b.len() as u64).sum::<u64>());
/// # Ok(())
/// # }
/// ```
pub trait AsyncFileWriter: Send {
    /// Accept all of `bytes` in order, possibly buffering them for later delivery.
    fn write(&mut self, bytes: Bytes) -> impl Future<Output = Result<(), AvroError>> + Send;

    /// Flush pending output while keeping the sink open for more writes.
    ///
    /// The default does nothing for sinks that only publish on completion.
    fn flush(&mut self) -> impl Future<Output = Result<(), AvroError>> + Send {
        std::future::ready(Ok(()))
    }

    /// Flush and finalize the output, for example by committing a multipart upload.
    ///
    /// [`AsyncArrowWriter`] calls this at most once and never writes afterward.
    fn complete(&mut self) -> impl Future<Output = Result<(), AvroError>> + Send;
}

impl<T: AsyncWrite + Unpin + Send> AsyncFileWriter for T {
    async fn write(&mut self, bytes: Bytes) -> Result<(), AvroError> {
        self.write_all(&bytes)
            .await
            .map_err(|e| AvroError::IoError("Error writing Avro data".into(), e))
    }

    async fn flush(&mut self) -> Result<(), AvroError> {
        AsyncWriteExt::flush(self)
            .await
            .map_err(|e| AvroError::IoError("Error flushing Avro writer".into(), e))
    }

    async fn complete(&mut self) -> Result<(), AvroError> {
        self.shutdown()
            .await
            .map_err(|e| AvroError::IoError("Error closing Avro writer".into(), e))
    }
}

/// Writes [`RecordBatch`] values to an asynchronous Avro file or stream.
///
/// Use [`Self::try_new`] for an Object Container File (OCF) or
/// [`WriterBuilder::build_async`] to configure compression or select
/// Single Object Encoding (SOE).
///
/// Encoding and compression run on the calling thread. Each [`Self::write`]
/// stages one batch in memory and waits for the sink to accept it. For OCF,
/// the encoded or compressed block is copied into the framed output buffer.
///
/// Counters track accepted output and saturate at [`u64::MAX`].
///
/// Call [`Self::finish`] or [`Self::close`] to finalize the output. Dropping
/// the writer does not complete the sink.
///
/// # Errors and cancellation
///
/// An encoding error discards the failed batch and leaves the writer open.
/// If a sink operation fails or its pending future is dropped, the sink may
/// have received partial output. Further writes, flushes and completion
/// attempts then fail without touching the sink. Borrow the sink if you
/// need access to it after a failed build or a cancelled [`Self::close`].
///
/// # Example
///
/// ```
/// use arrow_array::record_batch;
/// use arrow_avro::writer::AsyncArrowWriter;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), arrow_avro::errors::AvroError> {
/// let batch = record_batch!(("id", Int64, [1, 2, 3]))?;
/// let mut writer = AsyncArrowWriter::try_new(Vec::new(), batch.schema()).await?;
/// writer.write(&batch).await?;
/// writer.finish().await?;
/// assert_eq!(writer.rows_written(), 3);
/// assert_eq!(writer.blocks_written(), 1);
/// let len = writer.bytes_written();
/// let file = writer.into_inner();
/// assert_eq!(len, file.len() as u64);
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct AsyncArrowWriter<W, F: AvroFormat = AvroOcfFormat> {
    sync_writer: Writer<Vec<u8>, F>,
    async_writer: W,
    state: State,
    bytes_written: u64,
    rows_written: u64,
    blocks_written: u64,
}

#[derive(Debug)]
enum State {
    Open,
    // Set before awaiting the sink so cancellation cannot lead to replay.
    Failed,
    Finished,
}

impl WriterBuilder {
    /// Build an [`AsyncArrowWriter`] with the selected format and writer options.
    ///
    /// OCF construction sends the header to the sink without flushing it.
    /// SOE construction performs no I/O. As with [`Self::build`],
    /// [`Self::with_capacity`] sets the initial OCF encoding buffer capacity.
    ///
    /// # Errors
    ///
    /// Returns an error for an invalid schema, an unsupported format or
    /// compression setting, an OCF buffer capacity above [`isize::MAX`] bytes,
    /// or a failed header write. Configuration errors leave the sink untouched.
    /// If the header write fails or is cancelled, the sink may contain an
    /// incomplete header.
    ///
    /// # Example
    ///
    /// Write a stream with a Confluent schema ID and flush between batches.
    ///
    /// ```
    /// use arrow_array::record_batch;
    /// use arrow_avro::schema::FingerprintStrategy;
    /// use arrow_avro::writer::{WriterBuilder, format::AvroSoeFormat};
    /// use tokio::io::BufWriter;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), arrow_avro::errors::AvroError> {
    /// let batch = record_batch!(("id", Int32, [1, 2]))?;
    /// let mut sink = BufWriter::new(Vec::new());
    /// let mut writer = WriterBuilder::new(batch.schema_ref().as_ref().clone())
    ///     .with_fingerprint_strategy(FingerprintStrategy::Id(42))
    ///     .build_async::<_, AvroSoeFormat>(&mut sink)
    ///     .await?;
    /// writer.write(&batch).await?;
    /// writer.flush().await?;
    /// writer.write(&batch).await?;
    /// writer.close().await?;
    /// assert_eq!(&sink.get_ref()[..5], &[0, 0, 0, 0, 42]);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn build_async<W: AsyncFileWriter, F: AvroFormat>(
        self,
        mut writer: W,
    ) -> Result<AsyncArrowWriter<W, F>, AvroError> {
        let mut sync_writer = self.build::<_, F>(Vec::new())?;
        if sync_writer.format.sync_marker().is_some() {
            if sync_writer.capacity > isize::MAX as usize {
                return Err(AvroError::InvalidArgument(format!(
                    "OCF buffer capacity {} exceeds the maximum of {} bytes",
                    sync_writer.capacity,
                    isize::MAX
                )));
            }
            // The sync writer checks codec support on the first block, after the header.
            if let Some(codec) = sync_writer.compression {
                let enabled = match codec {
                    CompressionCodec::Deflate => cfg!(feature = "deflate"),
                    CompressionCodec::Snappy => cfg!(feature = "snappy"),
                    CompressionCodec::ZStandard => cfg!(feature = "zstd"),
                    CompressionCodec::Bzip2 => cfg!(feature = "bzip2"),
                    CompressionCodec::Xz => cfg!(feature = "xz"),
                };
                if !enabled {
                    return Err(AvroError::InvalidArgument(format!(
                        "Support for the {codec:?} codec is disabled"
                    )));
                }
            }
        }

        let header = mem::take(&mut sync_writer.writer);
        let bytes_written = header.len() as u64;
        if !header.is_empty() {
            writer.write(header.into()).await?;
        }

        Ok(AsyncArrowWriter {
            sync_writer,
            async_writer: writer,
            state: State::Open,
            bytes_written,
            rows_written: 0,
            blocks_written: 0,
        })
    }
}

impl<W: AsyncFileWriter> AsyncArrowWriter<W> {
    /// Create an uncompressed OCF writer and send its header to `writer`.
    ///
    /// See [`WriterBuilder::build_async`] for configuration and error handling.
    pub async fn try_new(writer: W, arrow_schema: SchemaRef) -> Result<Self, AvroError> {
        WriterBuilder::new(Arc::unwrap_or_clone(arrow_schema))
            .build_async(writer)
            .await
    }

    /// Return the number of accepted OCF blocks, including empty blocks.
    pub fn blocks_written(&self) -> u64 {
        self.blocks_written
    }
}

impl<W: AsyncFileWriter, F: AvroFormat> AsyncArrowWriter<W, F> {
    /// Return the bytes accepted by the sink, including the header and framing.
    ///
    /// Buffered bytes count immediately. Partial output from failed or cancelled
    /// writes is excluded.
    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// Return the number of records in batches accepted by the sink.
    pub fn rows_written(&self) -> u64 {
        self.rows_written
    }

    /// Encode one batch and deliver it to the sink without flushing.
    ///
    /// Each OCF batch produces one block, even for zero rows. An empty SOE
    /// batch produces no output.
    ///
    /// # Errors
    ///
    /// Returns an error if the writer is no longer open, the batch cannot
    /// be encoded with the configured schema, or the sink rejects the data.
    pub async fn write(&mut self, batch: &RecordBatch) -> Result<(), AvroError> {
        self.ensure_open()?;

        // Take the buffer even on error, as an SOE record may be partially encoded.
        let result = self.sync_writer.write(batch);
        let buffer = mem::take(&mut self.sync_writer.writer);
        result?;

        if !buffer.is_empty() {
            let len = buffer.len() as u64;
            self.state = State::Failed;
            self.async_writer.write(buffer.into()).await?;
            self.state = State::Open;
            self.bytes_written = self.bytes_written.saturating_add(len);
        }
        self.rows_written = self.rows_written.saturating_add(batch.num_rows() as u64);
        if self.sync_writer.format.sync_marker().is_some() {
            self.blocks_written = self.blocks_written.saturating_add(1);
        }
        Ok(())
    }

    /// Flush buffered output and keep the writer open for more batches.
    ///
    /// This calls [`AsyncFileWriter::flush`]. For example, a Tokio buffered
    /// writer drains its buffer, but an object store upload remains uncommitted.
    ///
    /// # Errors
    ///
    /// Returns an error if the writer is no longer open or the sink fails to flush.
    pub async fn flush(&mut self) -> Result<(), AvroError> {
        self.ensure_open()?;
        self.state = State::Failed;
        self.async_writer.flush().await?;
        self.state = State::Open;
        Ok(())
    }

    /// Finalize the sink without consuming the writer.
    ///
    /// Calls [`AsyncFileWriter::complete`] once, which shuts down a Tokio
    /// writer. Repeated calls after success have no effect.
    ///
    /// # Errors
    ///
    /// Returns an error if the writer previously failed or the sink cannot complete.
    pub async fn finish(&mut self) -> Result<(), AvroError> {
        match self.state {
            State::Open => {
                self.state = State::Failed;
                self.async_writer.complete().await?;
                self.state = State::Finished;
                Ok(())
            }
            State::Failed => Err(AvroError::General(
                "Async Avro writer failed or was cancelled".into(),
            )),
            State::Finished => Ok(()),
        }
    }

    /// Consume the writer and call [`Self::finish`], returning any error.
    ///
    /// To recover an owned sink even if completion fails, call [`Self::finish`]
    /// and then [`Self::into_inner`] instead.
    pub async fn close(mut self) -> Result<(), AvroError> {
        self.finish().await
    }

    /// Return the sink without flushing or finalizing it.
    ///
    /// Call [`Self::finish`] first to ensure all buffered output is delivered.
    pub fn into_inner(self) -> W {
        self.async_writer
    }

    fn ensure_open(&self) -> Result<(), AvroError> {
        match self.state {
            State::Open => Ok(()),
            State::Failed => Err(AvroError::General(
                "Async Avro writer failed or was cancelled".into(),
            )),
            State::Finished => Err(AvroError::General(
                "Async Avro writer is already finished".into(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reader::{AsyncAvroFileReader, ReaderBuilder, read_header_info};
    use crate::schema::{FingerprintStrategy, SCHEMA_METADATA_KEY};
    use crate::writer::format::{AvroBinaryFormat, AvroSoeFormat};
    use arrow_array::record_batch;
    use futures::{FutureExt, TryStreamExt};
    use std::io::Cursor;
    use tokio::io::{AsyncReadExt, BufWriter, duplex};

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Call {
        Write,
        Flush,
        Complete,
    }
    use Call::*;

    #[derive(Default)]
    struct Sink {
        bytes: Vec<u8>,
        calls: Vec<Call>,
        interrupt_at: Option<usize>,
        pending: bool,
    }

    impl Sink {
        async fn record(&mut self, call: Call) -> Result<(), AvroError> {
            self.calls.push(call);
            if self.interrupt_at == Some(self.calls.len()) {
                if self.pending {
                    tokio::task::yield_now().await;
                }
                return Err(AvroError::General("sink error".into()));
            }
            Ok(())
        }
    }

    impl AsyncFileWriter for &mut Sink {
        async fn write(&mut self, bytes: Bytes) -> Result<(), AvroError> {
            // An interrupted write has already made partial progress.
            let (&first, rest) = bytes.split_first().expect("empty write");
            self.bytes.push(first);
            self.record(Write).await?;
            self.bytes.extend_from_slice(rest);
            Ok(())
        }

        async fn flush(&mut self) -> Result<(), AvroError> {
            self.record(Flush).await
        }

        async fn complete(&mut self) -> Result<(), AvroError> {
            self.record(Complete).await
        }
    }

    #[test]
    fn sink_futures_are_send() {
        fn check(mut sink: impl AsyncFileWriter) {
            fn assert_send(_: impl Send) {}
            assert_send(sink.write(Bytes::new()));
            assert_send(sink.flush());
            assert_send(sink.complete());
        }
        check(Vec::new());
        check(&mut Sink::default());
    }

    #[tokio::test]
    async fn writer_futures_are_send() -> Result<(), AvroError> {
        fn assert_send<F: Future + Send>(future: F) -> F {
            future
        }

        async fn check<W: AsyncFileWriter, F: AvroFormat + Send>(
            mut writer: AsyncArrowWriter<W, F>,
            batch: &RecordBatch,
        ) -> Result<(), AvroError> {
            assert_send(writer.write(batch)).await?;
            assert_send(writer.flush()).await?;
            assert_send(writer.finish()).await?;
            assert_send(writer.close()).await
        }

        let batch = record_batch!(("id", Int32, [1]))?;
        let file = AsyncArrowWriter::try_new(Vec::new(), batch.schema());
        check(assert_send(file).await?, &batch).await?;

        let mut sink = Sink::default();
        let stream = WriterBuilder::new(batch.schema_ref().as_ref().clone())
            .build_async::<_, AvroSoeFormat>(&mut sink);
        check(assert_send(stream).await?, &batch).await
    }

    #[tokio::test]
    async fn ocf_round_trip() -> Result<(), AvroError> {
        let batch = record_batch!(("id", Int32, [Some(1), None, Some(3)]))?;
        for (codec, enabled) in [
            (None, true),
            (Some(CompressionCodec::Deflate), cfg!(feature = "deflate")),
            (Some(CompressionCodec::Snappy), cfg!(feature = "snappy")),
            (Some(CompressionCodec::ZStandard), cfg!(feature = "zstd")),
            (Some(CompressionCodec::Bzip2), cfg!(feature = "bzip2")),
            (Some(CompressionCodec::Xz), cfg!(feature = "xz")),
        ] {
            let mut sink = Sink::default();
            let result = WriterBuilder::new(batch.schema_ref().as_ref().clone())
                .with_capacity(1)
                .with_compression(codec)
                .build_async::<_, AvroOcfFormat>(&mut sink)
                .await;
            if !enabled {
                assert!(
                    matches!(result, Err(AvroError::InvalidArgument(_))),
                    "{codec:?}"
                );
                assert!(sink.calls.is_empty());
                continue;
            }

            let mut writer = result?;
            let header_len = writer.bytes_written();
            assert_eq!((writer.rows_written(), writer.blocks_written()), (0, 0));
            writer.write(&batch).await?;
            let size = writer.bytes_written();
            assert_eq!((writer.rows_written(), writer.blocks_written()), (3, 1));
            writer.close().await?;
            assert_eq!(sink.calls, [Write, Write, Complete]);
            assert_eq!(size, sink.bytes.len() as u64);
            let header = read_header_info(&sink.bytes[..])?;
            assert_eq!(header.header_len(), header_len);
            assert_eq!(header.compression()?, codec);
            assert!(sink.bytes.ends_with(&header.sync()));

            let mut reader = ReaderBuilder::new().build(&sink.bytes[..])?;
            assert_eq!(reader.next().unwrap()?, batch);
            assert!(reader.next().is_none());
            let mut reader = AsyncAvroFileReader::builder(Cursor::new(sink.bytes), size, 1024)
                .try_build()
                .await?;
            assert_eq!(reader.try_next().await?.unwrap(), batch);
            assert!(reader.try_next().await?.is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn invalid_configuration_skips_sink_io() -> Result<(), AvroError> {
        let mut batch = record_batch!(("id", Int32, [1]))?;
        let builder = WriterBuilder::new(batch.schema_ref().as_ref().clone());
        let mut sink = Sink::default();
        assert!(
            builder
                .clone()
                .build_async::<_, AvroBinaryFormat>(&mut sink)
                .await
                .is_err()
        );
        assert!(
            builder
                .with_compression(Some(CompressionCodec::Snappy))
                .build_async::<_, AvroSoeFormat>(&mut sink)
                .await
                .is_err()
        );
        batch
            .schema_metadata_mut()
            .insert(SCHEMA_METADATA_KEY, "invalid JSON");
        assert!(
            AsyncArrowWriter::try_new(&mut sink, batch.schema())
                .await
                .is_err()
        );
        assert!(sink.calls.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn oversized_capacity_is_rejected_only_for_ocf() -> Result<(), AvroError> {
        let batch = record_batch!(("id", Int32, [1]))?;
        let builder = WriterBuilder::new(batch.schema_ref().as_ref().clone())
            .with_capacity(isize::MAX as usize + 1);
        let mut sink = Sink::default();
        let result = builder
            .clone()
            .build_async::<_, AvroOcfFormat>(&mut sink)
            .await;
        assert!(matches!(result, Err(AvroError::InvalidArgument(_))));
        assert!(sink.calls.is_empty());

        let mut writer = builder.build_async::<_, AvroSoeFormat>(&mut sink).await?;
        writer.write(&batch).await?;
        writer.close().await?;
        assert_eq!(sink.calls, [Write, Complete]);
        Ok(())
    }

    #[tokio::test]
    async fn ocf_counts_empty_blocks_and_zero_byte_records() -> Result<(), AvroError> {
        let batch = record_batch!(("id", Int32, [1, 2]))?;
        let records = batch.project(&[])?;
        let mut sink = Sink::default();
        let mut writer = AsyncArrowWriter::try_new(&mut sink, records.schema()).await?;
        let start = writer.bytes_written();
        assert!(writer.write(&batch.slice(0, 0)).await.is_err());
        writer.write(&records.slice(0, 0)).await?;
        assert_eq!(writer.bytes_written(), start + 18);
        assert_eq!((writer.rows_written(), writer.blocks_written()), (0, 1));
        writer.write(&records).await?;
        let size = writer.bytes_written();
        assert_eq!(size, start + 36);
        assert_eq!((writer.rows_written(), writer.blocks_written()), (2, 2));

        assert_eq!(writer.into_inner().calls, [Write, Write, Write]);
        let header = read_header_info(&sink.bytes[..])?;
        let blocks = &sink.bytes[header.header_len() as usize..];
        // Each block has two Avro longs (row count and payload length), then its marker.
        assert_eq!(&blocks[..2], &[0, 0]);
        assert_eq!(&blocks[2..18], header.sync());
        assert_eq!(&blocks[18..20], &[4, 0]);
        assert_eq!(&blocks[20..], header.sync());

        let reader = AsyncAvroFileReader::builder(Cursor::new(sink.bytes), size, 1024)
            .try_build()
            .await?;
        assert_eq!(reader.try_collect::<Vec<_>>().await?, [records]);
        Ok(())
    }

    #[tokio::test]
    async fn soe_prefixes_and_empty_batches() -> Result<(), AvroError> {
        let batch = record_batch!(("id", Int32, [1, 2]))?;
        for strategy in [FingerprintStrategy::Rabin, FingerprintStrategy::Id(42)] {
            let builder = WriterBuilder::new(batch.schema_ref().as_ref().clone())
                .with_fingerprint_strategy(strategy);
            let mut reference = builder.clone().build::<_, AvroSoeFormat>(Vec::new())?;
            reference.write(&batch)?;
            let expected = reference.into_inner();

            let mut sink = Sink::default();
            let mut writer = builder.build_async::<_, AvroSoeFormat>(&mut sink).await?;
            assert!(
                writer
                    .write(&batch.project(&[])?.slice(0, 0))
                    .await
                    .is_err()
            );
            writer.write(&batch.slice(0, 0)).await?;
            assert_eq!((writer.bytes_written(), writer.rows_written()), (0, 0));
            writer.write(&batch).await?;
            assert_eq!(writer.bytes_written(), expected.len() as u64);
            assert_eq!(writer.rows_written(), 2);
            writer.finish().await?;
            assert_eq!(sink.calls, [Write, Complete]);
            assert_eq!(sink.bytes, expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn failed_encoding_discards_partial_records() -> Result<(), AvroError> {
        let mut batch = record_batch!(("t", Second32, [1, i32::MAX]))?;
        // Force the second row to overflow even when avro_custom_types supports seconds.
        batch.schema_metadata_mut().insert(
            SCHEMA_METADATA_KEY,
            r#"{"type":"record","name":"Times","fields":[{"name":"t","type":{"type":"int","logicalType":"time-millis"}}]}"#,
        );
        let good = batch.slice(0, 1);
        let mut file = AsyncArrowWriter::try_new(Vec::new(), batch.schema()).await?;
        let header_len = file.bytes_written();
        assert!(matches!(
            file.write(&batch).await,
            Err(AvroError::InvalidArgument(_))
        ));
        assert_eq!(file.bytes_written(), header_len);
        assert_eq!((file.rows_written(), file.blocks_written()), (0, 0));
        file.write(&good).await?;
        assert_eq!((file.rows_written(), file.blocks_written()), (1, 1));

        let builder = WriterBuilder::new(batch.schema_ref().as_ref().clone());
        let mut reference = builder.clone().build::<_, AvroSoeFormat>(Vec::new())?;
        reference.write(&good)?;
        let mut writer = builder.build_async::<_, AvroSoeFormat>(Vec::new()).await?;
        assert!(matches!(
            writer.write(&batch).await,
            Err(AvroError::InvalidArgument(_))
        ));
        assert_eq!((writer.bytes_written(), writer.rows_written()), (0, 0));
        writer.write(&good).await?;
        writer.finish().await?;
        assert_eq!(writer.into_inner(), reference.into_inner());
        Ok(())
    }

    #[tokio::test]
    async fn explicit_flush_preserves_batch_order() -> Result<(), AvroError> {
        let batch = record_batch!(("id", Int32, [1, 2, 3]))?;
        let mut sink = Sink::default();
        let mut writer = AsyncArrowWriter::try_new(&mut sink, batch.schema()).await?;
        drop(writer.write(&batch));
        drop(writer.flush());
        drop(writer.finish());
        writer.write(&batch.slice(0, 1)).await?;
        writer.write(&batch.slice(1, 1)).await?;
        writer.flush().await?;
        writer.write(&batch.slice(2, 1)).await?;
        let size = writer.bytes_written();
        writer.finish().await?;
        writer.finish().await?;
        assert!(writer.write(&batch).await.is_err());
        assert!(writer.flush().await.is_err());
        assert_eq!((writer.rows_written(), writer.blocks_written()), (3, 3));
        assert_eq!(writer.bytes_written(), size);
        writer.close().await?;
        assert_eq!(sink.calls, [Write, Write, Write, Flush, Write, Complete]);
        assert_eq!(sink.bytes.len() as u64, size);
        Ok(())
    }

    #[tokio::test]
    async fn buffered_output_is_visible_before_finish() -> Result<(), AvroError> {
        async fn capture<F: AvroFormat>(
            batch: &RecordBatch,
        ) -> Result<(Vec<u8>, usize), AvroError> {
            let (tx, mut rx) = duplex(4096);
            let mut writer = WriterBuilder::new(batch.schema_ref().as_ref().clone())
                .build_async::<_, F>(BufWriter::new(tx))
                .await?;
            writer.write(&batch.slice(0, 1)).await?;
            writer.write(&batch.slice(1, 1)).await?;
            assert!(rx.read_u8().now_or_never().is_none());
            let flushed = writer.bytes_written() as usize;
            writer.flush().await?;
            let mut bytes = vec![0; flushed];
            rx.read_exact(&mut bytes).now_or_never().unwrap()?;
            assert!(rx.read_u8().now_or_never().is_none());
            writer.write(&batch.slice(2, 1)).await?;
            assert!(rx.read_u8().now_or_never().is_none());
            writer.finish().await?;
            rx.read_to_end(&mut bytes).now_or_never().unwrap()?;
            assert_eq!(bytes.len() as u64, writer.bytes_written());
            Ok((bytes, flushed))
        }
        let batch = record_batch!(("id", Int32, [1, 2, 3]))?;
        let (ocf, file_end) = capture::<AvroOcfFormat>(&batch).await?;
        let (soe, stream_end) = capture::<AvroSoeFormat>(&batch).await?;
        for (file, stream, rows) in [
            (&ocf[..file_end], &soe[..stream_end], 2),
            (&ocf[..], &soe[..], 3),
        ] {
            let mut reader = ReaderBuilder::new().with_batch_size(1).build(file)?;
            for row in 0..rows {
                assert_eq!(reader.next().unwrap()?, batch.slice(row, 1));
            }
            assert!(reader.next().is_none());
            let mut reference = WriterBuilder::new(batch.schema_ref().as_ref().clone())
                .build::<_, AvroSoeFormat>(Vec::new())?;
            reference.write(&batch.slice(0, rows))?;
            assert_eq!(stream, reference.into_inner());
        }
        Ok(())
    }

    #[tokio::test]
    async fn header_cancellation_and_io_error_release_the_borrow() -> Result<(), AvroError> {
        let batch = record_batch!(("id", Int32, [1]))?;
        let (mut sink, mut rx) = duplex(1);
        let build = AsyncArrowWriter::try_new(&mut sink, batch.schema());
        assert!(build.now_or_never().is_none());
        assert_eq!(rx.read_u8().now_or_never().unwrap()?, b'O');
        drop(rx);
        assert!(matches!(
            AsyncArrowWriter::try_new(&mut sink, batch.schema()).await,
            Err(AvroError::IoError(..))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn interrupted_sink_operations_are_terminal() -> Result<(), AvroError> {
        let batch = record_batch!(("id", Int32, [1]))?;
        for operation in [Write, Flush, Complete] {
            for pending in [true, false] {
                let mut sink = Sink {
                    interrupt_at: Some(3),
                    pending,
                    ..Default::default()
                };
                let mut writer = AsyncArrowWriter::try_new(&mut sink, batch.schema()).await?;
                writer.write(&batch).await?;
                let size = writer.bytes_written();
                let result = match operation {
                    Write => writer.write(&batch).now_or_never(),
                    Flush => writer.flush().now_or_never(),
                    Complete => writer.finish().now_or_never(),
                };
                if pending {
                    assert!(result.is_none());
                } else {
                    assert!(matches!(result, Some(Err(AvroError::General(_)))));
                }
                assert!(writer.write(&batch).await.is_err());
                assert!(writer.flush().await.is_err());
                assert!(writer.finish().await.is_err());
                assert_eq!((writer.rows_written(), writer.blocks_written()), (1, 1));
                assert_eq!(writer.bytes_written(), size);
                let sink = writer.into_inner();
                assert_eq!(sink.calls, [Write, Write, operation]);
                assert_eq!(
                    sink.bytes.len() as u64,
                    size + u64::from(operation == Write)
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn multipart_object_is_published_only_on_completion() -> Result<(), AvroError> {
        use object_store::{ObjectStore, ObjectStoreExt, buffered, memory::InMemory, path::Path};

        let batch = record_batch!(("id", Int32, [1, 2]))?;
        let path = Path::from("data.avro");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let sink = buffered::BufWriter::with_capacity(Arc::clone(&store), path.clone(), 64);
        let mut writer = AsyncArrowWriter::try_new(sink, batch.schema()).await?;
        writer.write(&batch).await?;
        writer.flush().await?;
        assert!(matches!(
            store.head(&path).await,
            Err(object_store::Error::NotFound { .. })
        ));
        writer.finish().await?;
        assert_eq!(
            store.head(&path).await.unwrap().size,
            writer.bytes_written()
        );
        Ok(())
    }

    mod imports {
        use crate::writer::*;

        #[tokio::test]
        async fn writer_glob_keeps_io_methods_unambiguous() {
            let mut bytes = Vec::new();
            {
                use std::io::Write;
                assert_eq!(bytes.write(b"a").unwrap(), 1);
                bytes.flush().unwrap();
            }
            {
                use tokio::io::{AsyncWriteExt, BufWriter};
                let mut sink = BufWriter::new(&mut bytes);
                assert_eq!(sink.write(b"b").await.unwrap(), 1);
                sink.flush().await.unwrap();
            }
            async_writer::AsyncFileWriter::write(&mut bytes, bytes::Bytes::from_static(b"c"))
                .await
                .unwrap();
            assert_eq!(bytes, b"abc");
        }
    }
}
