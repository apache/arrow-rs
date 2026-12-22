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
            if let Some(codec) = sync_writer.compression {
                validate_codec(codec)?;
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

// The synchronous writer first checks codec availability when it compresses
// a block. Reject disabled codecs before sending a header to the async sink.
fn validate_codec(codec: CompressionCodec) -> Result<(), AvroError> {
    let enabled = match codec {
        CompressionCodec::Deflate => cfg!(feature = "deflate"),
        CompressionCodec::Snappy => cfg!(feature = "snappy"),
        CompressionCodec::ZStandard => cfg!(feature = "zstd"),
        CompressionCodec::Bzip2 => cfg!(feature = "bzip2"),
        CompressionCodec::Xz => cfg!(feature = "xz"),
    };
    if enabled {
        Ok(())
    } else {
        Err(AvroError::InvalidArgument(format!(
            "Support for the {codec:?} codec is disabled"
        )))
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
        if matches!(self.state, State::Finished) {
            return Ok(());
        }
        self.ensure_open()?;
        self.state = State::Failed;
        self.async_writer.complete().await?;
        self.state = State::Finished;
        Ok(())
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
