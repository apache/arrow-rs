// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::{collections::VecDeque, fmt::Debug, pin::Pin, sync::Arc, task::Poll};

use crate::{FlightData, FlightDescriptor, SchemaAsIpc, error::Result};

use arrow_array::cast::AsArray;
use arrow_array::types::ByteViewType;
use arrow_array::{
    Array, ArrayRef, GenericByteViewArray, RecordBatch, RecordBatchOptions, UnionArray,
};
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions};

use arrow_schema::{ArrowError, DataType, Field, FieldRef, Fields, Schema, SchemaRef, UnionMode};
use bytes::Bytes;
use futures::{Stream, StreamExt, ready, stream::BoxStream};

/// Creates a [`Stream`] of [`FlightData`]s from a
/// `Stream` of [`Result`]<[`RecordBatch`], [`FlightError`]>.
///
/// This can be used to implement [`FlightService::do_get`] in an
/// Arrow Flight implementation;
///
/// This structure encodes a stream of `Result`s rather than `RecordBatch`es  to
/// propagate errors from streaming execution, where the generation of the
/// `RecordBatch`es is incremental, and an error may occur even after
/// several have already been successfully produced.
///
/// # Caveats
///
/// 1. All input record batches must have the same schema. The first batch sets the
///    expected schema unless [`FlightDataEncoderBuilder::with_schema`] supplies it.
///    A batch with a different schema produces an error and ends the stream.
/// 2. When [`DictionaryHandling`] is [`DictionaryHandling::Hydrate`],
///    [`DictionaryArray`]s are converted to their underlying types prior to
///    transport.
///    When [`DictionaryHandling`] is [`DictionaryHandling::Resend`] or [`DictionaryHandling::Delta`],
///    Dictionary [`FlightData`] is sent before each [`RecordBatch`] whose
///    [`DictionaryArray`](arrow_array::array::DictionaryArray) values differ from the last ones sent.
///    See <https://github.com/apache/arrow-rs/issues/3389>.
///
/// [`DictionaryArray`]: arrow_array::array::DictionaryArray
///
/// # Example
/// ```no_run
/// # use std::sync::Arc;
/// # use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
/// # async fn f() {
/// # let c1 = UInt32Array::from(vec![1, 2, 3, 4, 5, 6]);
/// # let batch = RecordBatch::try_from_iter(vec![
/// #      ("a", Arc::new(c1) as ArrayRef)
/// #   ])
/// #   .expect("cannot create record batch");
/// use arrow_flight::encode::FlightDataEncoderBuilder;
///
/// // Get an input stream of Result<RecordBatch, FlightError>
/// let input_stream = futures::stream::iter(vec![Ok(batch)]);
///
/// // Build a stream of `Result<FlightData>` (e.g. to return for do_get)
/// let flight_data_stream = FlightDataEncoderBuilder::new()
///  .build(input_stream);
///
/// // Create a tonic `Response` that can be returned from a Flight server
/// let response = tonic::Response::new(flight_data_stream);
/// # }
/// ```
///
/// # Example: Sending `Vec<RecordBatch>`
///
/// You can create a [`Stream`] to pass to [`Self::build`] from an existing
/// `Vec` of `RecordBatch`es like this:
///
/// ```
/// # use std::sync::Arc;
/// # use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
/// # async fn f() {
/// # fn make_batches() -> Vec<RecordBatch> {
/// #   let c1 = UInt32Array::from(vec![1, 2, 3, 4, 5, 6]);
/// #   let batch = RecordBatch::try_from_iter(vec![
/// #      ("a", Arc::new(c1) as ArrayRef)
/// #   ])
/// #   .expect("cannot create record batch");
/// #   vec![batch.clone(), batch.clone()]
/// # }
/// use arrow_flight::encode::FlightDataEncoderBuilder;
///
/// // Get batches that you want to send via Flight
/// let batches: Vec<RecordBatch> = make_batches();
///
/// // Create an input stream of Result<RecordBatch, FlightError>
/// let input_stream = futures::stream::iter(
///   batches.into_iter().map(Ok)
/// );
///
/// // Build a stream of `Result<FlightData>` (e.g. to return for do_get)
/// let flight_data_stream = FlightDataEncoderBuilder::new()
///  .build(input_stream);
/// # }
/// ```
///
/// # Example: Determining schema of encoded data
///
/// Encoding flight data may hydrate dictionaries, see [`DictionaryHandling`] for more information,
/// which changes the schema of the encoded data compared to the input record batches.
/// The fully hydrated schema can be accessed using the [`FlightDataEncoder::known_schema`] method
/// and explicitly informing the builder of the schema using [`FlightDataEncoderBuilder::with_schema`].
///
/// ```
/// # use std::sync::Arc;
/// # use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
/// # async fn f() {
/// # let c1 = UInt32Array::from(vec![1, 2, 3, 4, 5, 6]);
/// # let batch = RecordBatch::try_from_iter(vec![
/// #      ("a", Arc::new(c1) as ArrayRef)
/// #   ])
/// #   .expect("cannot create record batch");
/// use arrow_flight::encode::FlightDataEncoderBuilder;
///
/// // Get the schema of the input stream
/// let schema = batch.schema();
///
/// // Get an input stream of Result<RecordBatch, FlightError>
/// let input_stream = futures::stream::iter(vec![Ok(batch)]);
///
/// // Build a stream of `Result<FlightData>` (e.g. to return for do_get)
/// let flight_data_stream = FlightDataEncoderBuilder::new()
///  // Inform the builder of the input stream schema
///  .with_schema(schema)
///  .build(input_stream);
///
/// // Retrieve the schema of the encoded data
/// let encoded_schema = flight_data_stream.known_schema();
/// # }
/// ```
///
/// [`FlightService::do_get`]: crate::flight_service_server::FlightService::do_get
/// [`FlightError`]: crate::error::FlightError
#[derive(Debug)]
pub struct FlightDataEncoderBuilder {
    /// The maximum size of record batch messages in bytes
    /// (see details on [`Self::with_max_flight_data_size`]).
    max_flight_data_size: usize,
    /// Ipc writer options
    options: IpcWriteOptions,
    /// Metadata to add to the schema message
    app_metadata: Bytes,
    /// Optional schema, if known before data.
    schema: Option<SchemaRef>,
    /// Optional flight descriptor, if known before data.
    descriptor: Option<FlightDescriptor>,
    /// Deterimines how `DictionaryArray`s are encoded for transport.
    /// See [`DictionaryHandling`] for more information.
    dictionary_handling: DictionaryHandling,
}

/// Default target size for encoded [`FlightData`].
///
/// Note this value would normally be 4MB, but some messages can be larger,
/// see [`FlightDataEncoderBuilder::with_max_flight_data_size`], so we set it to 2MB.
pub const GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES: usize = 2097152;

impl Default for FlightDataEncoderBuilder {
    fn default() -> Self {
        Self {
            max_flight_data_size: GRPC_TARGET_MAX_FLIGHT_SIZE_BYTES,
            options: IpcWriteOptions::default(),
            app_metadata: Bytes::new(),
            schema: None,
            descriptor: None,
            dictionary_handling: DictionaryHandling::Hydrate,
        }
    }
}

impl FlightDataEncoderBuilder {
    /// Create a new [`FlightDataEncoderBuilder`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the maximum size, in bytes, of the record batch messages in the
    /// [`FlightData`] produced by this encoder. Defaults to 2MB.
    ///
    /// Since there is often a maximum message size for gRPC messages
    /// (typically around 4MB), this encoder splits up [`RecordBatch`]s
    /// (preserving order) into multiple [`FlightData`] objects to
    /// limit the size individual messages sent via gRPC.
    ///
    /// A message is larger than the limit only when
    ///
    /// - it holds a single row that is larger, or
    /// - splitting it into `n` pieces would leave a piece over the limit, and the
    ///   pieces together would be larger than the message by more than
    ///   `(n - 1) * limit / 2`, that is, the overhead of each piece would be more
    ///   than half of the limit. The overhead is the IPC header, and data that
    ///   every slice keeps, such as the child of a list view array, the children
    ///   of a dense union, the data buffers of view arrays inside other types or
    ///   of views that share long values, and a run-end encoded value that
    ///   several rows share.
    ///
    /// The limit does not apply to schema and dictionary messages, and does not
    /// include protobuf and gRPC framing.
    pub fn with_max_flight_data_size(mut self, max_flight_data_size: usize) -> Self {
        self.max_flight_data_size = max_flight_data_size;
        self
    }

    /// Set [`DictionaryHandling`] for encoder
    pub fn with_dictionary_handling(mut self, dictionary_handling: DictionaryHandling) -> Self {
        self.dictionary_handling = dictionary_handling;
        self
    }

    /// Specify application specific metadata included in the
    /// [`FlightData::app_metadata`] field of the the first Schema
    /// message
    pub fn with_metadata(mut self, app_metadata: Bytes) -> Self {
        self.app_metadata = app_metadata;
        self
    }

    /// Set the [`IpcWriteOptions`] used to encode the [`RecordBatch`]es for transport.
    pub fn with_options(mut self, options: IpcWriteOptions) -> Self {
        self.options = options;
        self
    }

    /// Specify a schema for the RecordBatches being sent. If a schema
    /// is not specified, an encoded Schema message will be sent when
    /// the first [`RecordBatch`], if any, is encoded. Some clients
    /// expect a Schema message even if there is no data sent.
    /// Every input batch must match this schema.
    pub fn with_schema(mut self, schema: SchemaRef) -> Self {
        self.schema = Some(schema);
        self
    }

    /// Specify a flight descriptor in the first FlightData message.
    pub fn with_flight_descriptor(mut self, descriptor: Option<FlightDescriptor>) -> Self {
        self.descriptor = descriptor;
        self
    }

    /// Takes a [`Stream`] of [`Result<RecordBatch>`] and returns a [`Stream`]
    /// of [`FlightData`], consuming self.
    ///
    /// See example on [`Self`] and [`FlightDataEncoder`] for more details
    pub fn build<S>(self, input: S) -> FlightDataEncoder
    where
        S: Stream<Item = Result<RecordBatch>> + Send + 'static,
    {
        let Self {
            max_flight_data_size,
            options,
            app_metadata,
            schema,
            descriptor,
            dictionary_handling,
        } = self;

        FlightDataEncoder::new(
            input.boxed(),
            schema,
            max_flight_data_size,
            options,
            app_metadata,
            descriptor,
            dictionary_handling,
        )
    }
}

/// Stream that encodes a stream of record batches to flight data.
///
/// See [`FlightDataEncoderBuilder`] for details and example.
pub struct FlightDataEncoder {
    /// Input stream
    inner: BoxStream<'static, Result<RecordBatch>>,
    /// Schema of input batches before dictionary handling
    input_schema: Option<SchemaRef>,
    /// schema, set after the first batch
    schema: Option<SchemaRef>,
    /// Target maximum size of flight data
    /// (see details on [`FlightDataEncoderBuilder::with_max_flight_data_size`]).
    max_flight_data_size: usize,
    /// do the encoding / tracking of dictionaries
    encoder: FlightIpcEncoder,
    /// optional metadata to add to schema FlightData
    app_metadata: Option<Bytes>,
    /// data queued up to send but not yet sent
    queue: VecDeque<FlightData>,
    /// Is this stream done (inner is empty or errored)
    done: bool,
    /// cleared after the first FlightData message is sent
    descriptor: Option<FlightDescriptor>,
    /// Deterimines how `DictionaryArray`s are encoded for transport.
    /// See [`DictionaryHandling`] for more information.
    dictionary_handling: DictionaryHandling,
}

impl FlightDataEncoder {
    fn new(
        inner: BoxStream<'static, Result<RecordBatch>>,
        schema: Option<SchemaRef>,
        max_flight_data_size: usize,
        options: IpcWriteOptions,
        app_metadata: Bytes,
        descriptor: Option<FlightDescriptor>,
        dictionary_handling: DictionaryHandling,
    ) -> Self {
        let options = if dictionary_handling == DictionaryHandling::Delta {
            options.with_dictionary_handling(arrow_ipc::writer::DictionaryHandling::Delta)
        } else {
            options
        };
        let mut encoder = Self {
            inner,
            input_schema: schema.clone(),
            schema: None,
            max_flight_data_size,
            encoder: FlightIpcEncoder::new(
                options,
                dictionary_handling == DictionaryHandling::Hydrate,
            ),
            app_metadata: Some(app_metadata),
            queue: VecDeque::new(),
            done: false,
            descriptor,
            dictionary_handling,
        };

        // If schema is known up front, enqueue it immediately
        if let Some(schema) = schema {
            encoder.encode_schema(&schema);
        }

        encoder
    }

    /// Report the schema of the encoded data when known.
    /// A schema is known when provided via the [`FlightDataEncoderBuilder::with_schema`] method.
    pub fn known_schema(&self) -> Option<SchemaRef> {
        self.schema.clone()
    }

    /// Place the `FlightData` in the queue to send
    #[inline]
    fn queue_message(&mut self, mut data: FlightData) {
        if let Some(descriptor) = self.descriptor.take() {
            data.flight_descriptor = Some(descriptor);
        }
        self.queue.push_back(data);
    }

    /// Encodes schema as a [`FlightData`] in self.queue.
    /// Updates `self.schema` and returns the new schema
    fn encode_schema(&mut self, schema: &SchemaRef) -> SchemaRef {
        // The first message is the schema message, and all
        // batches have the same schema
        let send_dictionaries = self.dictionary_handling != DictionaryHandling::Hydrate;
        let schema = Arc::new(prepare_schema_for_flight(
            schema,
            &mut self.encoder.dictionary_tracker,
            send_dictionaries,
        ));
        let mut schema_flight_data = self.encoder.encode_schema(&schema);

        // attach any metadata requested
        if let Some(app_metadata) = self.app_metadata.take() {
            schema_flight_data.app_metadata = app_metadata;
        }
        self.queue_message(schema_flight_data);
        // remember schema
        self.schema = Some(schema.clone());
        schema
    }

    /// Encodes batch into one or more `FlightData` messages in self.queue
    fn encode_batch(&mut self, batch: RecordBatch) -> Result<()> {
        match &self.input_schema {
            Some(expected) if expected.as_ref() != batch.schema_ref().as_ref() => {
                return Err(ArrowError::SchemaError(
                    "Record batch schema does not match input schema".to_string(),
                )
                .into());
            }
            None => self.input_schema = Some(batch.schema()),
            _ => {}
        }

        let schema = match &self.schema {
            Some(schema) => schema.clone(),
            // encode the schema if this is the first time we have seen it
            None => self.encode_schema(batch.schema_ref()),
        };

        let batch = match self.dictionary_handling {
            DictionaryHandling::Resend | DictionaryHandling::Delta => batch,
            DictionaryHandling::Hydrate => hydrate_dictionaries(&batch, schema)?,
        };

        let batches = split_batch_for_grpc_response(batch, self.max_flight_data_size);
        let last = batches.len().saturating_sub(1); // handle empty batches  
        for (i, batch) in batches.into_iter().enumerate() {
            self.encoder
                .ipc_write_context
                .set_reserve_scratch(i != last);
            let batch = compact_views(batch)?;
            let message = self.encode_piece(&batch)?;
            self.queue_or_split(batch, message)?;
        }

        Ok(())
    }

    /// Encodes `batch`, queues its dictionary messages, and returns its record
    /// batch message
    fn encode_piece(&mut self, batch: &RecordBatch) -> Result<FlightData> {
        let (flight_dictionaries, flight_batch) = self.encoder.encode_batch(batch)?;
        for dict in flight_dictionaries {
            self.queue_message(dict);
        }
        Ok(flight_batch)
    }

    /// Queues `message`, the encoding of `batch`, or, if it is over the limit,
    /// the messages of smaller pieces of `batch`.
    ///
    /// The `overhead` of a piece is the number of bytes that every piece has
    /// and `message` has only once, such as the IPC header, or the child of a
    /// list view array that every slice keeps. So the `n` pieces add up to
    /// `total = size + (n - 1) * overhead` bytes. A piece that fits has room
    /// for `limit - overhead` bytes of rows, fewer than `overhead` when
    /// `overhead > limit / 2`. Then `message` is queued as-is, unless all
    /// pieces fit:
    ///
    /// ```text
    ///     overhead           > limit / 2
    /// <=> (n - 1) * overhead > (n - 1) * limit / 2
    /// <=> total - size       > (n - 1) * limit / 2
    /// <=> total              > size + (n - 1) * limit / 2 = max_total
    /// ```
    fn queue_or_split(&mut self, batch: RecordBatch, message: FlightData) -> Result<()> {
        let size = message.data_header.len() + message.data_body.len();
        if size <= self.max_flight_data_size || batch.num_rows() <= 1 {
            self.queue_message(message);
            return Ok(());
        }

        // Reserving would give every piece at least the capacity of `message`
        self.encoder.ipc_write_context.set_reserve_scratch(false);
        // Pieces with equal row counts; one still over the limit is split again
        let pieces = split_batch(&batch, size.div_ceil(self.max_flight_data_size));
        let max_total =
            size.saturating_add((pieces.len() - 1).saturating_mul(self.max_flight_data_size) / 2);
        let mut encoded = vec![];
        let mut total = 0;
        let mut all_fit = true;
        for piece in pieces {
            let piece = compact_views(piece)?;
            let piece_message = self.encode_piece(&piece)?;
            let piece_size = piece_message.data_header.len() + piece_message.data_body.len();
            total += piece_size;
            all_fit &= piece_size <= self.max_flight_data_size;
            // Stop early: `total` only grows, and `all_fit` stays false
            if !all_fit && total > max_total {
                self.queue_message(message);
                return Ok(());
            }
            encoded.push((piece, piece_message));
        }
        // The pieces own their data, so free the rest before the recursion
        drop((batch, message));
        for (piece, piece_message) in encoded {
            self.queue_or_split(piece, piece_message)?;
        }
        Ok(())
    }
}

impl Stream for FlightDataEncoder {
    type Item = Result<FlightData>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        loop {
            if self.done && self.queue.is_empty() {
                return Poll::Ready(None);
            }

            // Any messages queued to send?
            if let Some(data) = self.queue.pop_front() {
                return Poll::Ready(Some(Ok(data)));
            }

            // Get next batch
            let batch = ready!(self.inner.poll_next_unpin(cx));

            match batch {
                None => {
                    // inner is done
                    self.done = true;
                    // queue must also be empty so we are done
                    assert!(self.queue.is_empty());
                    return Poll::Ready(None);
                }
                Some(Err(e)) => {
                    // error from inner
                    self.done = true;
                    self.queue.clear();
                    return Poll::Ready(Some(Err(e)));
                }
                Some(Ok(batch)) => {
                    // had data, encode into the queue
                    if let Err(e) = self.encode_batch(batch) {
                        self.done = true;
                        self.queue.clear();
                        return Poll::Ready(Some(Err(e)));
                    }
                }
            }
        }
    }
}

/// Defines how a [`FlightDataEncoder`] encodes [`DictionaryArray`]s
///
/// [`DictionaryArray`]: arrow_array::DictionaryArray
///
/// In the arrow flight protocol dictionary values and keys are sent as two separate messages.
/// When a sender is encoding a [`RecordBatch`] containing [`DictionaryArray`] columns, it will
/// first send a dictionary batch (a batch with header `MessageHeader::DictionaryBatch`) containing
/// the dictionary values. The receiver is responsible for reading this batch and maintaining state that associates
/// those dictionary values with the corresponding array using the `dict_id` as a key.
///
/// After sending the dictionary batch the sender will send the array data in a batch with header `MessageHeader::RecordBatch`.
/// For any dictionary array batches in this message, the encoded flight message will only contain the dictionary keys. The receiver
/// is then responsible for rebuilding the `DictionaryArray` on the client side using the dictionary values from the DictionaryBatch message
/// and the keys from the RecordBatch message.
///
/// For example, if we have a batch with a `TypedDictionaryArray<'_, UInt32Type, Utf8Type>` (a dictionary array where they keys are `u32` and the
/// values are `String`), then the DictionaryBatch will contain a `StringArray` and the RecordBatch will contain a `UInt32Array`.
///
/// Note that since `dict_id` defined in the `Schema` is used as a key to associate dictionary values to their arrays it is required that each
/// `DictionaryArray` in a `RecordBatch` have a unique `dict_id`.
///
/// A new dictionary batch is sent each time the encoder sees a dictionary whose values differ from the previously sent
/// dictionary for a given `dict_id`. With `DictionaryHandling::Delta`, a dictionary that starts with all the previously sent
/// values is sent as a delta dictionary batch that contains only the new values.
///
/// For clients which may not support `DictionaryEncoding`, the `DictionaryHandling::Hydrate` method will bypass the process defined above
/// and "hydrate" any `DictionaryArray` in the batch to their underlying value type (e.g. `TypedDictionaryArray<'_, UInt32Type, Utf8Type>` will
/// be sent as a `StringArray`). With this method all data will be sent in `MessageHeader::RecordBatch` messages and the batch schema
/// will be adjusted so that all dictionary encoded fields are changed to fields of the dictionary value type.
#[derive(Debug, PartialEq)]
pub enum DictionaryHandling {
    /// Expands to the underlying type (default). This likely sends more data
    /// over the network but requires less memory (dictionaries are not tracked)
    /// and is more compatible with other arrow flight client implementations
    /// that may not support `DictionaryEncoding`
    ///
    /// See also:
    /// * <https://github.com/apache/arrow-rs/issues/1206>
    Hydrate,
    /// Send dictionary FlightData before each RecordBatch whose [`DictionaryArray`]
    /// values differ from the last ones sent. See [`Self::Hydrate`] for more
    /// tradeoffs.
    ///
    /// [`DictionaryArray`]: arrow_array::DictionaryArray
    ///
    /// This requires identifying the different dictionaries in use and assigning
    //  them unique IDs
    Resend,
    /// Like [`Self::Resend`], but when a dictionary starts with all the values
    /// sent last for the same field, only the new values are sent, in a delta
    /// dictionary batch. Receivers must support delta dictionaries.
    ///
    /// This sets [`IpcWriteOptions::with_dictionary_handling`] to
    /// [`arrow_ipc::writer::DictionaryHandling::Delta`].
    Delta,
}

fn prepare_field_for_flight(
    field: &FieldRef,
    dictionary_tracker: &mut DictionaryTracker,
    send_dictionaries: bool,
) -> Field {
    match field.data_type() {
        DataType::List(inner) => Field::new_list(
            field.name(),
            prepare_field_for_flight(inner, dictionary_tracker, send_dictionaries),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
        DataType::LargeList(inner) => Field::new_large_list(
            field.name(),
            prepare_field_for_flight(inner, dictionary_tracker, send_dictionaries),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
        DataType::Struct(fields) => {
            let new_fields: Vec<Field> = fields
                .iter()
                .map(|f| prepare_field_for_flight(f, dictionary_tracker, send_dictionaries))
                .collect();
            Field::new_struct(field.name(), new_fields, field.is_nullable())
                .with_metadata(field.metadata().clone())
        }
        DataType::Union(fields, mode) => {
            let (type_ids, new_fields): (Vec<i8>, Vec<Field>) = fields
                .iter()
                .map(|(type_id, f)| {
                    (
                        type_id,
                        prepare_field_for_flight(f, dictionary_tracker, send_dictionaries),
                    )
                })
                .unzip();

            Field::new_union(field.name(), type_ids, new_fields, *mode)
                .with_nullable(field.is_nullable())
                .with_metadata(field.metadata().clone())
        }
        DataType::Dictionary(_, value_type) => {
            if !send_dictionaries {
                // Recurse into value type to handle nested dicts being stripped
                let value_field = Field::new(
                    field.name(),
                    value_type.as_ref().clone(),
                    field.is_nullable(),
                );
                prepare_field_for_flight(
                    &Arc::new(value_field),
                    dictionary_tracker,
                    send_dictionaries,
                )
                .with_metadata(field.metadata().clone())
            } else {
                // Recurse into value type BEFORE registering this dict's id,
                // matching the depth-first order of encode_dictionaries in the
                // IPC writer which processes nested dicts before the parent.
                let value_field = Field::new("values", value_type.as_ref().clone(), true);
                prepare_field_for_flight(
                    &Arc::new(value_field),
                    dictionary_tracker,
                    send_dictionaries,
                );
                dictionary_tracker.next_dict_id();
                #[expect(deprecated)]
                Field::new_dict(
                    field.name(),
                    field.data_type().clone(),
                    field.is_nullable(),
                    0,
                    field.dict_is_ordered().unwrap_or_default(),
                )
                .with_metadata(field.metadata().clone())
            }
        }
        DataType::ListView(inner) | DataType::LargeListView(inner) => {
            let prepared = prepare_field_for_flight(inner, dictionary_tracker, send_dictionaries);
            Field::new(
                field.name(),
                match field.data_type() {
                    DataType::ListView(_) => DataType::ListView(Arc::new(prepared)),
                    _ => DataType::LargeListView(Arc::new(prepared)),
                },
                field.is_nullable(),
            )
            .with_metadata(field.metadata().clone())
        }
        DataType::FixedSizeList(inner, size) => Field::new(
            field.name(),
            DataType::FixedSizeList(
                Arc::new(prepare_field_for_flight(
                    inner,
                    dictionary_tracker,
                    send_dictionaries,
                )),
                *size,
            ),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
        DataType::RunEndEncoded(run_ends, values) => Field::new(
            field.name(),
            DataType::RunEndEncoded(
                run_ends.clone(),
                Arc::new(prepare_field_for_flight(
                    values,
                    dictionary_tracker,
                    send_dictionaries,
                )),
            ),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
        DataType::Map(inner, sorted) => Field::new(
            field.name(),
            DataType::Map(
                prepare_field_for_flight(inner, dictionary_tracker, send_dictionaries).into(),
                *sorted,
            ),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Timestamp(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Binary
        | DataType::FixedSizeBinary(_)
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => field.as_ref().clone(),
    }
}

/// Prepare an arrow Schema for transport over the Arrow Flight protocol
///
/// Convert dictionary types to underlying types
///
/// See hydrate_dictionary for more information
fn prepare_schema_for_flight(
    schema: &Schema,
    dictionary_tracker: &mut DictionaryTracker,
    send_dictionaries: bool,
) -> Schema {
    let fields: Fields = schema
        .fields()
        .iter()
        .map(|field| prepare_field_for_flight(field, dictionary_tracker, send_dictionaries))
        .collect();

    Schema::new(fields).with_metadata(schema.metadata().clone())
}

/// IPC header bytes of a record batch message without columns
const IPC_MESSAGE_FRAMING: usize = 128;

/// IPC header and padding bytes of a typical column in a record batch message
const IPC_COLUMN_FRAMING: usize = 128;

/// Split [`RecordBatch`] into pieces whose messages should fit into
/// `max_flight_data_size` bytes, by the size of the data of its slices and
/// of a typical IPC framing.
///
/// Data is zero-copy sliced into batches.
fn split_batch_for_grpc_response(
    batch: RecordBatch,
    max_flight_data_size: usize,
) -> Vec<RecordBatch> {
    let framing = IPC_MESSAGE_FRAMING + IPC_COLUMN_FRAMING * batch.num_columns();
    // Pieces with an overhead over half of the limit are not split to fit,
    // see `FlightDataEncoder::queue_or_split`
    let room = match 2 * framing <= max_flight_data_size {
        true => max_flight_data_size - framing,
        false => max_flight_data_size,
    };
    // Buffer memory is cheaper to compute, and at least the size of the slices
    let memory = batch
        .columns()
        .iter()
        .map(|col| col.get_buffer_memory_size())
        .sum::<usize>();
    let size = match memory <= room {
        true => memory,
        false => batch.columns().iter().map(slice_size).sum::<usize>(),
    };
    split_batch(&batch, size.div_ceil(room)).collect()
}

/// `batch` sliced into `pieces` batches of about the same number of rows
fn split_batch(
    batch: &RecordBatch,
    pieces: usize,
) -> impl ExactSizeIterator<Item = RecordBatch> + '_ {
    let num_rows = batch.num_rows();
    let rows_per_batch = num_rows.div_ceil(pieces.max(1)).max(1);
    (0..num_rows)
        .step_by(rows_per_batch)
        .map(move |offset| batch.slice(offset, rows_per_batch.min(num_rows - offset)))
}

/// The bytes of the buffers of `column` that its slice uses
fn slice_size(column: &ArrayRef) -> usize {
    match column.data_type() {
        DataType::Utf8View => view_size(column.as_string_view()),
        DataType::BinaryView => view_size(column.as_binary_view()),
        _ => column
            .to_data()
            .get_slice_memory_size()
            .unwrap_or_else(|_| column.get_buffer_memory_size()),
    }
}

/// The bytes of `array` after [`compact_views`]
fn view_size<T: ByteViewType + ?Sized>(array: &GenericByteViewArray<T>) -> usize {
    let buffers: usize = array.data_buffers().iter().map(|buffer| buffer.len()).sum();
    let nulls = array.nulls().map_or(0, |nulls| nulls.len().div_ceil(8));
    array.len() * size_of::<u128>() + nulls + buffers.min(array.total_buffer_bytes_used())
}

/// The IPC writer writes all data buffers of a view array, however it is
/// sliced, so the top-level view columns of a piece get compact data
/// buffers when that makes them smaller
fn compact_views(batch: RecordBatch) -> Result<RecordBatch> {
    let mut columns: Option<Vec<ArrayRef>> = None;
    for (i, column) in batch.columns().iter().enumerate() {
        let compacted = match column.data_type() {
            DataType::Utf8View => gc_if_smaller(column.as_string_view()),
            DataType::BinaryView => gc_if_smaller(column.as_binary_view()),
            _ => None,
        };
        if let Some(compacted) = compacted {
            columns.get_or_insert_with(|| batch.columns().to_vec())[i] = compacted;
        }
    }
    let Some(columns) = columns else {
        return Ok(batch);
    };
    // Nested field names can differ from the schema, see
    // `RecordBatchOptions::with_match_field_names`
    let options = RecordBatchOptions::new()
        .with_row_count(Some(batch.num_rows()))
        .with_match_field_names(false);
    Ok(RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &options,
    )?)
}

/// `array` with compact data buffers, if its views point to fewer bytes than
/// its data buffers hold
fn gc_if_smaller<T: ByteViewType + ?Sized>(array: &GenericByteViewArray<T>) -> Option<ArrayRef> {
    let buffers: usize = array.data_buffers().iter().map(|buffer| buffer.len()).sum();
    (array.total_buffer_bytes_used() < buffers).then(|| Arc::new(array.gc()) as ArrayRef)
}

/// The data needed to encode a stream of flight data, holding on to
/// shared Dictionaries.
///
/// TODO: at allow dictionaries to be flushed / avoid building them
///
/// TODO limit on the number of dictionaries???
struct FlightIpcEncoder {
    options: IpcWriteOptions,
    data_gen: IpcDataGenerator,
    dictionary_tracker: DictionaryTracker,
    ipc_write_context: IpcWriteContext,
}

impl FlightIpcEncoder {
    fn new(options: IpcWriteOptions, error_on_replacement: bool) -> Self {
        Self {
            options,
            data_gen: IpcDataGenerator::default(),
            dictionary_tracker: DictionaryTracker::new(error_on_replacement),
            ipc_write_context: IpcWriteContext::default(),
        }
    }

    /// Encode a schema as a FlightData
    fn encode_schema(&self, schema: &Schema) -> FlightData {
        SchemaAsIpc::new(schema, &self.options).into()
    }

    /// Convert a `RecordBatch` to a Vec of `FlightData` representing
    /// dictionaries and a `FlightData` representing the batch
    fn encode_batch(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<(impl Iterator<Item = FlightData> + use<>, FlightData)> {
        let (encoded_dictionaries, encoded_batch) = self.data_gen.encode(
            batch,
            &mut self.dictionary_tracker,
            &self.options,
            &mut self.ipc_write_context,
        )?;

        let flight_dictionaries = encoded_dictionaries.into_iter().map(|e| e.into());
        let flight_batch = encoded_batch.into();

        Ok((flight_dictionaries, flight_batch))
    }
}

/// Hydrates any dictionaries arrays in `batch` to its underlying type. See
/// hydrate_dictionary for more information.
fn hydrate_dictionaries(batch: &RecordBatch, schema: SchemaRef) -> Result<RecordBatch> {
    let columns = schema
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, c)| hydrate_dictionary(c, field.data_type()))
        .collect::<Result<Vec<_>>>()?;

    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));

    Ok(RecordBatch::try_new_with_options(
        schema, columns, &options,
    )?)
}

/// Hydrates a dictionary to its underlying type.
fn hydrate_dictionary(array: &ArrayRef, data_type: &DataType) -> Result<ArrayRef> {
    let arr = match (array.data_type(), data_type) {
        (DataType::Union(_, UnionMode::Sparse), DataType::Union(fields, UnionMode::Sparse)) => {
            let union_arr = array.as_any().downcast_ref::<UnionArray>().unwrap();

            Arc::new(UnionArray::try_new(
                fields.clone(),
                union_arr.type_ids().clone(),
                None,
                fields
                    .iter()
                    .map(|(type_id, field)| {
                        Ok(arrow_cast::cast(
                            union_arr.child(type_id),
                            field.data_type(),
                        )?)
                    })
                    .collect::<Result<Vec<_>>>()?,
            )?)
        }
        (_, data_type) => arrow_cast::cast(array, data_type)?,
    };
    Ok(arr)
}

#[cfg(test)]
mod tests {
    use crate::decode::{DecodedPayload, FlightDataDecoder, FlightRecordBatchStream};
    use arrow_array::builder::{
        FixedSizeListBuilder, GenericByteDictionaryBuilder, GenericListViewBuilder, Int32Builder,
        LargeListBuilder, ListBuilder, StringDictionaryBuilder, StructBuilder,
    };
    use arrow_array::*;
    use arrow_array::{cast::downcast_array, types::*};
    use arrow_buffer::{OffsetBuffer, ScalarBuffer};
    use arrow_cast::pretty::pretty_format_batches;
    use arrow_ipc::{CompressionType, MetadataVersion};
    use arrow_schema::{UnionFields, UnionMode};
    use builder::MapBuilder;
    use futures::TryStreamExt;
    use rstest::rstest;
    use std::collections::HashMap;

    use super::*;

    #[test]
    /// ensure only the batch's used data (not the allocated data) is sent
    /// <https://github.com/apache/arrow-rs/issues/208>
    fn test_encode_flight_data() {
        // use 8-byte alignment - default alignment is 64 which produces bigger ipc data
        let options = IpcWriteOptions::try_new(8, false, MetadataVersion::V5).unwrap();
        let c1 = UInt32Array::from(vec![1, 2, 3, 4, 5, 6]);

        let batch = RecordBatch::try_from_iter(vec![("a", Arc::new(c1) as ArrayRef)])
            .expect("cannot create record batch");
        let schema = batch.schema_ref();

        let (_, baseline_flight_batch) = make_flight_data(&batch, &options);

        let big_batch = batch.slice(0, batch.num_rows() - 1);
        let optimized_big_batch =
            hydrate_dictionaries(&big_batch, Arc::clone(schema)).expect("failed to optimize");
        let (_, optimized_big_flight_batch) = make_flight_data(&optimized_big_batch, &options);

        assert_eq!(
            baseline_flight_batch.data_body.len(),
            optimized_big_flight_batch.data_body.len()
        );

        let small_batch = batch.slice(0, 1);
        let optimized_small_batch =
            hydrate_dictionaries(&small_batch, Arc::clone(schema)).expect("failed to optimize");
        let (_, optimized_small_flight_batch) = make_flight_data(&optimized_small_batch, &options);

        assert!(
            baseline_flight_batch.data_body.len() > optimized_small_flight_batch.data_body.len()
        );
    }

    #[tokio::test]
    async fn test_dictionary_hydration() {
        let arr1: DictionaryArray<UInt16Type> = vec!["a", "a", "b"].into_iter().collect();
        let arr2: DictionaryArray<UInt16Type> = vec!["c", "c", "d"].into_iter().collect();

        let schema = Arc::new(Schema::new(vec![Field::new_dictionary(
            "dict",
            DataType::UInt16,
            DataType::Utf8,
            false,
        )]));
        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema, vec![Arc::new(arr2)]).unwrap();

        let stream = futures::stream::iter(vec![Ok(batch1), Ok(batch2)]);

        let encoder = FlightDataEncoderBuilder::default().build(stream);
        let mut decoder = FlightDataDecoder::new(encoder);
        let expected_schema = Schema::new(vec![Field::new("dict", DataType::Utf8, false)]);
        let expected_schema = Arc::new(expected_schema);
        let mut expected_arrays = vec![
            StringArray::from(vec!["a", "a", "b"]),
            StringArray::from(vec!["c", "c", "d"]),
        ]
        .into_iter();
        while let Some(decoded) = decoder.next().await {
            let decoded = decoded.unwrap();
            match decoded.payload {
                DecodedPayload::None => {}
                DecodedPayload::Schema(s) => assert_eq!(s, expected_schema),
                DecodedPayload::RecordBatch(b) => {
                    assert_eq!(b.schema(), expected_schema);
                    let expected_array = expected_arrays.next().unwrap();
                    let actual_array = b.column_by_name("dict").unwrap();
                    let actual_array = downcast_array::<StringArray>(actual_array);

                    assert_eq!(actual_array, expected_array);
                }
            }
        }
    }

    #[tokio::test]
    async fn test_dictionary_resend() {
        let arr1: DictionaryArray<UInt16Type> = vec!["a", "a", "b"].into_iter().collect();
        let arr2: DictionaryArray<UInt16Type> = vec!["c", "c", "d"].into_iter().collect();

        let schema = Arc::new(Schema::new(vec![Field::new_dictionary(
            "dict",
            DataType::UInt16,
            DataType::Utf8,
            false,
        )]));
        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema, vec![Arc::new(arr2)]).unwrap();

        verify_flight_round_trip(vec![batch1, batch2]).await;
    }

    #[tokio::test]
    async fn test_dictionary_delta() {
        let arr1: DictionaryArray<UInt16Type> = vec!["a"].into_iter().collect();
        let arr2: DictionaryArray<UInt16Type> = vec!["a", "b"].into_iter().collect();

        let schema = Arc::new(Schema::new(vec![Field::new_dictionary(
            "dict",
            DataType::UInt16,
            DataType::Utf8,
            false,
        )]));
        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema, vec![Arc::new(arr2)]).unwrap();

        let encoded: Vec<FlightData> = FlightDataEncoderBuilder::default()
            .with_dictionary_handling(DictionaryHandling::Delta)
            .build(futures::stream::iter([Ok(batch1), Ok(batch2)]))
            .map(|data| data.unwrap())
            .collect()
            .await;

        // schema, dictionary, batch, delta dictionary, batch
        let message = arrow_ipc::root_as_message(&encoded[3].data_header).unwrap();
        let dictionary = message.header_as_dictionary_batch().unwrap();
        assert!(dictionary.isDelta());
        assert_eq!(dictionary.data().unwrap().length(), 1);
    }

    #[tokio::test]
    async fn test_dictionary_delta_then_replacement_round_trip() {
        let arr1: DictionaryArray<UInt16Type> = vec!["a"].into_iter().collect();
        let arr2: DictionaryArray<UInt16Type> = vec!["a", "b"].into_iter().collect();
        // Does not start with ["a", "b"], so it replaces the dictionary.
        let arr3: DictionaryArray<UInt16Type> = vec!["x"].into_iter().collect();

        let schema = Arc::new(Schema::new(vec![Field::new_dictionary(
            "dict",
            DataType::UInt16,
            DataType::Utf8,
            false,
        )]));
        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr2)]).unwrap();
        let batch3 = RecordBatch::try_new(schema, vec![Arc::new(arr3)]).unwrap();
        let batches = vec![batch1, batch2, batch3];

        let encoder = FlightDataEncoderBuilder::default()
            .with_dictionary_handling(DictionaryHandling::Delta)
            .build(futures::stream::iter(batches.clone().into_iter().map(Ok)));
        let decoded: Vec<RecordBatch> = FlightRecordBatchStream::new_from_flight_data(encoder)
            .map(|batch| batch.unwrap())
            .collect()
            .await;

        assert_eq!(decoded, batches);
    }

    #[tokio::test]
    async fn test_compression_round_trip() {
        // Round trip a batch through Flight with IPC body compression enabled. This exercises
        // the compressed `IpcDataGenerator::encode` path (per-buffer codec output), which the
        // uncompressed Flight tests and the writer-based compression tests do not cover.
        let ints = Int32Array::from_iter_values((0..1024).map(|i| i % 8));
        let strings = StringArray::from_iter_values((0..1024).map(|i| format!("value-{}", i % 8)));
        let batch = RecordBatch::try_from_iter(vec![
            ("ints", Arc::new(ints) as ArrayRef),
            ("strings", Arc::new(strings) as ArrayRef),
        ])
        .unwrap();

        for compression in [CompressionType::LZ4_FRAME, CompressionType::ZSTD] {
            let options = IpcWriteOptions::default()
                .try_with_compression(Some(compression))
                .unwrap();
            verify_flight_round_trip_with_options(vec![batch.clone()], options).await;
        }
    }

    #[rstest]
    #[case::default_hydrate(FlightDataEncoderBuilder::default(), DataType::Utf8)]
    #[case::resend(
        FlightDataEncoderBuilder::default().with_dictionary_handling(DictionaryHandling::Resend),
        DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8))
    )]
    #[tokio::test]
    async fn test_dictionary_known_schema(
        #[case] encoder_builder: FlightDataEncoderBuilder,
        #[case] expected_type: DataType,
    ) {
        let arr1: DictionaryArray<UInt16Type> = vec!["a", "a", "b"].into_iter().collect();
        let arr2: DictionaryArray<UInt16Type> = vec!["c", "c", "d"].into_iter().collect();

        let schema = Arc::new(Schema::new(vec![Field::new_dictionary(
            "dict",
            DataType::UInt16,
            DataType::Utf8,
            false,
        )]));
        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr2)]).unwrap();

        let stream = futures::stream::iter(vec![Ok(batch1), Ok(batch2)]);

        let encoder = encoder_builder.with_schema(schema).build(stream);
        let expected_schema = Arc::new(Schema::new(vec![Field::new("dict", expected_type, false)]));
        assert_eq!(Some(expected_schema), encoder.known_schema())
    }

    #[tokio::test]
    async fn test_multiple_dictionaries_resend() {
        // Create a schema with two dictionary fields that have the same dict ID
        let schema = Arc::new(Schema::new(vec![
            Field::new_dictionary("dict_1", DataType::UInt16, DataType::Utf8, false),
            Field::new_dictionary("dict_2", DataType::UInt16, DataType::Utf8, false),
        ]));

        let arr_one_1: Arc<DictionaryArray<UInt16Type>> =
            Arc::new(vec!["a", "a", "b"].into_iter().collect());
        let arr_one_2: Arc<DictionaryArray<UInt16Type>> =
            Arc::new(vec!["c", "c", "d"].into_iter().collect());
        let arr_two_1: Arc<DictionaryArray<UInt16Type>> =
            Arc::new(vec!["b", "a", "c"].into_iter().collect());
        let arr_two_2: Arc<DictionaryArray<UInt16Type>> =
            Arc::new(vec!["k", "d", "e"].into_iter().collect());
        let batch1 =
            RecordBatch::try_new(schema.clone(), vec![arr_one_1.clone(), arr_one_2.clone()])
                .unwrap();
        let batch2 =
            RecordBatch::try_new(schema.clone(), vec![arr_two_1.clone(), arr_two_2.clone()])
                .unwrap();

        verify_flight_round_trip(vec![batch1, batch2]).await;
    }

    #[tokio::test]
    async fn test_dictionary_list_hydration() {
        let mut builder = ListBuilder::new(StringDictionaryBuilder::<UInt16Type>::new());

        builder.append_value(vec![Some("a"), None, Some("b")]);

        let arr1 = builder.finish();

        builder.append_value(vec![Some("c"), None, Some("d")]);

        let arr2 = builder.finish();

        let schema = Arc::new(Schema::new(vec![Field::new_list(
            "dict_list",
            Field::new_dictionary("item", DataType::UInt16, DataType::Utf8, true),
            true,
        )]));

        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr2)]).unwrap();

        let stream = futures::stream::iter(vec![Ok(batch1), Ok(batch2)]);

        let encoder = FlightDataEncoderBuilder::default().build(stream);

        let mut decoder = FlightDataDecoder::new(encoder);
        let expected_schema = Schema::new(vec![Field::new_list(
            "dict_list",
            Field::new_list_field(DataType::Utf8, true),
            true,
        )]);

        let expected_schema = Arc::new(expected_schema);

        let mut expected_arrays = vec![
            StringArray::from_iter(vec![Some("a"), None, Some("b")]),
            StringArray::from_iter(vec![Some("c"), None, Some("d")]),
        ]
        .into_iter();

        while let Some(decoded) = decoder.next().await {
            let decoded = decoded.unwrap();
            match decoded.payload {
                DecodedPayload::None => {}
                DecodedPayload::Schema(s) => assert_eq!(s, expected_schema),
                DecodedPayload::RecordBatch(b) => {
                    assert_eq!(b.schema(), expected_schema);
                    let expected_array = expected_arrays.next().unwrap();
                    let list_array =
                        downcast_array::<ListArray>(b.column_by_name("dict_list").unwrap());
                    let elem_array = downcast_array::<StringArray>(list_array.value(0).as_ref());

                    assert_eq!(elem_array, expected_array);
                }
            }
        }
    }

    #[tokio::test]
    async fn test_dictionary_list_resend() {
        let mut builder = ListBuilder::new(StringDictionaryBuilder::<UInt16Type>::new());

        builder.append_value(vec![Some("a"), None, Some("b")]);

        let arr1 = builder.finish();

        builder.append_value(vec![Some("c"), None, Some("d")]);

        let arr2 = builder.finish();

        let schema = Arc::new(Schema::new(vec![Field::new_list(
            "dict_list",
            Field::new_dictionary("item", DataType::UInt16, DataType::Utf8, true),
            true,
        )]));

        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr2)]).unwrap();

        verify_flight_round_trip(vec![batch1, batch2]).await;
    }

    #[tokio::test]
    async fn test_dictionary_struct_hydration() {
        let struct_fields = vec![Field::new_list(
            "dict_list",
            Field::new_dictionary("item", DataType::UInt16, DataType::Utf8, true),
            true,
        )];

        let mut struct_builder = StructBuilder::new(
            struct_fields.clone(),
            vec![Box::new(builder::ListBuilder::new(
                StringDictionaryBuilder::<UInt16Type>::new(),
            ))],
        );

        struct_builder
            .field_builder::<ListBuilder<GenericByteDictionaryBuilder<UInt16Type,GenericStringType<i32>>>>(0)
            .unwrap()
            .append_value(vec![Some("a"), None, Some("b")]);

        struct_builder.append(true);

        let arr1 = struct_builder.finish();

        struct_builder
            .field_builder::<ListBuilder<GenericByteDictionaryBuilder<UInt16Type,GenericStringType<i32>>>>(0)
            .unwrap()
            .append_value(vec![Some("c"), None, Some("d")]);
        struct_builder.append(true);

        let arr2 = struct_builder.finish();

        let schema = Arc::new(Schema::new(vec![Field::new_struct(
            "struct",
            struct_fields,
            true,
        )]));

        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema, vec![Arc::new(arr2)]).unwrap();

        let stream = futures::stream::iter(vec![Ok(batch1), Ok(batch2)]);

        let encoder = FlightDataEncoderBuilder::default().build(stream);

        let mut decoder = FlightDataDecoder::new(encoder);
        let expected_schema = Schema::new(vec![Field::new_struct(
            "struct",
            vec![Field::new_list(
                "dict_list",
                Field::new_list_field(DataType::Utf8, true),
                true,
            )],
            true,
        )]);

        let expected_schema = Arc::new(expected_schema);

        let mut expected_arrays = vec![
            StringArray::from_iter(vec![Some("a"), None, Some("b")]),
            StringArray::from_iter(vec![Some("c"), None, Some("d")]),
        ]
        .into_iter();

        while let Some(decoded) = decoder.next().await {
            let decoded = decoded.unwrap();
            match decoded.payload {
                DecodedPayload::None => {}
                DecodedPayload::Schema(s) => assert_eq!(s, expected_schema),
                DecodedPayload::RecordBatch(b) => {
                    assert_eq!(b.schema(), expected_schema);
                    let expected_array = expected_arrays.next().unwrap();
                    let struct_array =
                        downcast_array::<StructArray>(b.column_by_name("struct").unwrap());
                    let list_array = downcast_array::<ListArray>(struct_array.column(0));

                    let elem_array = downcast_array::<StringArray>(list_array.value(0).as_ref());

                    assert_eq!(elem_array, expected_array);
                }
            }
        }
    }

    #[tokio::test]
    async fn test_dictionary_struct_resend() {
        let struct_fields = vec![Field::new_list(
            "dict_list",
            Field::new_dictionary("item", DataType::UInt16, DataType::Utf8, true),
            true,
        )];

        let mut struct_builder = StructBuilder::new(
            struct_fields.clone(),
            vec![Box::new(builder::ListBuilder::new(
                StringDictionaryBuilder::<UInt16Type>::new(),
            ))],
        );

        struct_builder.field_builder::<ListBuilder<GenericByteDictionaryBuilder<UInt16Type,GenericStringType<i32>>>>(0)
            .unwrap()
            .append_value(vec![Some("a"), None, Some("b")]);
        struct_builder.append(true);

        let arr1 = struct_builder.finish();

        struct_builder.field_builder::<ListBuilder<GenericByteDictionaryBuilder<UInt16Type,GenericStringType<i32>>>>(0)
            .unwrap()
            .append_value(vec![Some("c"), None, Some("d")]);
        struct_builder.append(true);

        let arr2 = struct_builder.finish();

        let schema = Arc::new(Schema::new(vec![Field::new_struct(
            "struct",
            struct_fields,
            true,
        )]));

        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema, vec![Arc::new(arr2)]).unwrap();

        verify_flight_round_trip(vec![batch1, batch2]).await;
    }

    #[tokio::test]
    async fn test_dictionary_union_hydration() {
        let struct_fields = vec![Field::new_list(
            "dict_list",
            Field::new_dictionary("item", DataType::UInt16, DataType::Utf8, true),
            true,
        )];

        let union_fields = [
            (
                0,
                Arc::new(Field::new_list(
                    "dict_list",
                    Field::new_dictionary("item", DataType::UInt16, DataType::Utf8, true),
                    true,
                )),
            ),
            (
                1,
                Arc::new(Field::new_struct("struct", struct_fields.clone(), true)),
            ),
            (2, Arc::new(Field::new("string", DataType::Utf8, true))),
        ]
        .into_iter()
        .collect::<UnionFields>();

        let struct_fields = vec![Field::new_list(
            "dict_list",
            Field::new_dictionary("item", DataType::UInt16, DataType::Utf8, true),
            true,
        )];

        let mut builder = builder::ListBuilder::new(StringDictionaryBuilder::<UInt16Type>::new());

        builder.append_value(vec![Some("a"), None, Some("b")]);

        let arr1 = builder.finish();

        let type_id_buffer = std::iter::once(0).collect::<ScalarBuffer<i8>>();
        let arr1 = UnionArray::try_new(
            union_fields.clone(),
            type_id_buffer,
            None,
            vec![
                Arc::new(arr1) as Arc<dyn Array>,
                new_null_array(union_fields.iter().nth(1).unwrap().1.data_type(), 1),
                new_null_array(union_fields.iter().nth(2).unwrap().1.data_type(), 1),
            ],
        )
        .unwrap();

        builder.append_value(vec![Some("c"), None, Some("d")]);

        let arr2 = Arc::new(builder.finish());
        let arr2 = StructArray::new(struct_fields.clone().into(), vec![arr2], None);

        let type_id_buffer = std::iter::once(1).collect::<ScalarBuffer<i8>>();
        let arr2 = UnionArray::try_new(
            union_fields.clone(),
            type_id_buffer,
            None,
            vec![
                new_null_array(union_fields.iter().next().unwrap().1.data_type(), 1),
                Arc::new(arr2),
                new_null_array(union_fields.iter().nth(2).unwrap().1.data_type(), 1),
            ],
        )
        .unwrap();

        let type_id_buffer = std::iter::once(2).collect::<ScalarBuffer<i8>>();
        let arr3 = UnionArray::try_new(
            union_fields.clone(),
            type_id_buffer,
            None,
            vec![
                new_null_array(union_fields.iter().next().unwrap().1.data_type(), 1),
                new_null_array(union_fields.iter().nth(1).unwrap().1.data_type(), 1),
                Arc::new(StringArray::from(vec!["e"])),
            ],
        )
        .unwrap();

        let (type_ids, union_fields): (Vec<_>, Vec<_>) = union_fields
            .iter()
            .map(|(type_id, field_ref)| (type_id, (*Arc::clone(field_ref)).clone()))
            .unzip();
        let schema = Arc::new(Schema::new(vec![Field::new_union(
            "union",
            type_ids.clone(),
            union_fields.clone(),
            UnionMode::Sparse,
        )]));

        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr2)]).unwrap();
        let batch3 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr3)]).unwrap();

        let stream = futures::stream::iter(vec![Ok(batch1), Ok(batch2), Ok(batch3)]);

        let encoder = FlightDataEncoderBuilder::default().build(stream);

        let mut decoder = FlightDataDecoder::new(encoder);

        let hydrated_struct_fields = vec![Field::new_list(
            "dict_list",
            Field::new_list_field(DataType::Utf8, true),
            true,
        )];

        let hydrated_union_fields = vec![
            Field::new_list(
                "dict_list",
                Field::new_list_field(DataType::Utf8, true),
                true,
            ),
            Field::new_struct("struct", hydrated_struct_fields.clone(), true),
            Field::new("string", DataType::Utf8, true),
        ];

        let expected_schema = Schema::new(vec![Field::new_union(
            "union",
            type_ids.clone(),
            hydrated_union_fields,
            UnionMode::Sparse,
        )]);

        let expected_schema = Arc::new(expected_schema);

        let mut expected_arrays = vec![
            StringArray::from_iter(vec![Some("a"), None, Some("b")]),
            StringArray::from_iter(vec![Some("c"), None, Some("d")]),
            StringArray::from(vec!["e"]),
        ]
        .into_iter();

        let mut batch = 0;
        while let Some(decoded) = decoder.next().await {
            let decoded = decoded.unwrap();
            match decoded.payload {
                DecodedPayload::None => {}
                DecodedPayload::Schema(s) => assert_eq!(s, expected_schema),
                DecodedPayload::RecordBatch(b) => {
                    assert_eq!(b.schema(), expected_schema);
                    let expected_array = expected_arrays.next().unwrap();
                    let union_arr =
                        downcast_array::<UnionArray>(b.column_by_name("union").unwrap());

                    let elem_array = match batch {
                        0 => {
                            let list_array = downcast_array::<ListArray>(union_arr.child(0));
                            downcast_array::<StringArray>(list_array.value(0).as_ref())
                        }
                        1 => {
                            let struct_array = downcast_array::<StructArray>(union_arr.child(1));
                            let list_array = downcast_array::<ListArray>(struct_array.column(0));

                            downcast_array::<StringArray>(list_array.value(0).as_ref())
                        }
                        _ => downcast_array::<StringArray>(union_arr.child(2)),
                    };

                    batch += 1;

                    assert_eq!(elem_array, expected_array);
                }
            }
        }
    }

    #[tokio::test]
    async fn test_dictionary_union_resend() {
        let struct_fields = vec![Field::new_list(
            "dict_list",
            Field::new_dictionary("item", DataType::UInt16, DataType::Utf8, true),
            true,
        )];

        let union_fields = [
            (
                0,
                Arc::new(Field::new_list(
                    "dict_list",
                    Field::new_dictionary("item", DataType::UInt16, DataType::Utf8, true),
                    true,
                )),
            ),
            (
                1,
                Arc::new(Field::new_struct("struct", struct_fields.clone(), true)),
            ),
            (2, Arc::new(Field::new("string", DataType::Utf8, true))),
        ]
        .into_iter()
        .collect::<UnionFields>();

        let mut field_types = union_fields.iter().map(|(_, field)| field.data_type());
        let dict_list_ty = field_types.next().unwrap();
        let struct_ty = field_types.next().unwrap();
        let string_ty = field_types.next().unwrap();

        let struct_fields = vec![Field::new_list(
            "dict_list",
            Field::new_dictionary("item", DataType::UInt16, DataType::Utf8, true),
            true,
        )];

        let mut builder = builder::ListBuilder::new(StringDictionaryBuilder::<UInt16Type>::new());

        builder.append_value(vec![Some("a"), None, Some("b")]);

        let arr1 = builder.finish();

        let type_id_buffer = std::iter::once(0).collect::<ScalarBuffer<i8>>();
        let arr1 = UnionArray::try_new(
            union_fields.clone(),
            type_id_buffer,
            None,
            vec![
                Arc::new(arr1),
                new_null_array(struct_ty, 1),
                new_null_array(string_ty, 1),
            ],
        )
        .unwrap();

        builder.append_value(vec![Some("c"), None, Some("d")]);

        let arr2 = Arc::new(builder.finish());
        let arr2 = StructArray::new(struct_fields.clone().into(), vec![arr2], None);

        let type_id_buffer = std::iter::once(1).collect::<ScalarBuffer<i8>>();
        let arr2 = UnionArray::try_new(
            union_fields.clone(),
            type_id_buffer,
            None,
            vec![
                new_null_array(dict_list_ty, 1),
                Arc::new(arr2),
                new_null_array(string_ty, 1),
            ],
        )
        .unwrap();

        let type_id_buffer = std::iter::once(2).collect::<ScalarBuffer<i8>>();
        let arr3 = UnionArray::try_new(
            union_fields.clone(),
            type_id_buffer,
            None,
            vec![
                new_null_array(dict_list_ty, 1),
                new_null_array(struct_ty, 1),
                Arc::new(StringArray::from(vec!["e"])),
            ],
        )
        .unwrap();

        let (type_ids, union_fields): (Vec<_>, Vec<_>) = union_fields
            .iter()
            .map(|(type_id, field_ref)| (type_id, (*Arc::clone(field_ref)).clone()))
            .unzip();
        let schema = Arc::new(Schema::new(vec![Field::new_union(
            "union",
            type_ids.clone(),
            union_fields.clone(),
            UnionMode::Sparse,
        )]));

        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr2)]).unwrap();
        let batch3 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr3)]).unwrap();

        verify_flight_round_trip(vec![batch1, batch2, batch3]).await;
    }

    #[tokio::test]
    async fn test_dictionary_map_hydration() {
        let mut builder = MapBuilder::new(
            None,
            StringDictionaryBuilder::<UInt16Type>::new(),
            StringDictionaryBuilder::<UInt16Type>::new(),
        );

        // {"k1":"a","k2":null,"k3":"b"}
        builder.keys().append_value("k1");
        builder.values().append_value("a");
        builder.keys().append_value("k2");
        builder.values().append_null();
        builder.keys().append_value("k3");
        builder.values().append_value("b");
        builder.append(true).unwrap();

        let arr1 = builder.finish();

        // {"k1":"c","k2":null,"k3":"d"}
        builder.keys().append_value("k1");
        builder.values().append_value("c");
        builder.keys().append_value("k2");
        builder.values().append_null();
        builder.keys().append_value("k3");
        builder.values().append_value("d");
        builder.append(true).unwrap();

        let arr2 = builder.finish();

        let schema = Arc::new(Schema::new(vec![Field::new_map(
            "dict_map",
            Field::MAP_ENTRIES_FIELD_DEFAULT_NAME,
            Field::new_dictionary(
                Field::MAP_KEY_FIELD_DEFAULT_NAME,
                DataType::UInt16,
                DataType::Utf8,
                false,
            ),
            Field::new_dictionary(
                Field::MAP_VALUE_FIELD_DEFAULT_NAME,
                DataType::UInt16,
                DataType::Utf8,
                true,
            ),
            false,
            false,
        )]));

        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr2)]).unwrap();

        let stream = futures::stream::iter(vec![Ok(batch1), Ok(batch2)]);

        let encoder = FlightDataEncoderBuilder::default().build(stream);

        let mut decoder = FlightDataDecoder::new(encoder);
        let expected_schema = Schema::new(vec![Field::new_map(
            "dict_map",
            Field::MAP_ENTRIES_FIELD_DEFAULT_NAME,
            Field::new(Field::MAP_KEY_FIELD_DEFAULT_NAME, DataType::Utf8, false),
            Field::new(Field::MAP_VALUE_FIELD_DEFAULT_NAME, DataType::Utf8, true),
            false,
            false,
        )]);

        let expected_schema = Arc::new(expected_schema);

        // array without dictionary fields
        let arr1 = MapArray::from_vec_of_maps::<StringArray, StringArray, _, _>(
            vec![Some(vec![
                ("k1", Some("a")),
                ("k2", None),
                ("k3", Some("b")),
            ])],
            false,
        );

        let arr2 = MapArray::from_vec_of_maps::<StringArray, StringArray, _, _>(
            vec![Some(vec![
                ("k1", Some("c")),
                ("k2", None),
                ("k3", Some("d")),
            ])],
            false,
        );

        let mut expected_arrays = vec![arr1, arr2].into_iter();

        while let Some(decoded) = decoder.next().await {
            let decoded = decoded.unwrap();
            match decoded.payload {
                DecodedPayload::None => {}
                DecodedPayload::Schema(s) => assert_eq!(s, expected_schema),
                DecodedPayload::RecordBatch(b) => {
                    assert_eq!(b.schema(), expected_schema);
                    let expected_array = expected_arrays.next().unwrap();
                    let map_array =
                        downcast_array::<MapArray>(b.column_by_name("dict_map").unwrap());

                    assert_eq!(map_array, expected_array);
                }
            }
        }
    }

    #[tokio::test]
    async fn test_dictionary_map_resend() {
        let mut builder = MapBuilder::new(
            None,
            StringDictionaryBuilder::<UInt16Type>::new(),
            StringDictionaryBuilder::<UInt16Type>::new(),
        );

        // {"k1":"a","k2":null,"k3":"b"}
        builder.keys().append_value("k1");
        builder.values().append_value("a");
        builder.keys().append_value("k2");
        builder.values().append_null();
        builder.keys().append_value("k3");
        builder.values().append_value("b");
        builder.append(true).unwrap();

        let arr1 = builder.finish();

        // {"k1":"c","k2":null,"k3":"d"}
        builder.keys().append_value("k1");
        builder.values().append_value("c");
        builder.keys().append_value("k2");
        builder.values().append_null();
        builder.keys().append_value("k3");
        builder.values().append_value("d");
        builder.append(true).unwrap();

        let arr2 = builder.finish();

        let schema = Arc::new(Schema::new(vec![Field::new_map(
            "dict_map",
            Field::MAP_ENTRIES_FIELD_DEFAULT_NAME,
            Field::new_dictionary(
                Field::MAP_KEY_FIELD_DEFAULT_NAME,
                DataType::UInt16,
                DataType::Utf8,
                false,
            ),
            Field::new_dictionary(
                Field::MAP_VALUE_FIELD_DEFAULT_NAME,
                DataType::UInt16,
                DataType::Utf8,
                true,
            ),
            false,
            false,
        )]));

        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr2)]).unwrap();

        verify_flight_round_trip(vec![batch1, batch2]).await;
    }

    #[tokio::test]
    async fn test_dictionary_ree_resend() {
        let dict_values1 = vec![Some("a"), None, Some("b")]
            .into_iter()
            .collect::<DictionaryArray<Int32Type>>();
        let run_ends1 = Int32Array::from(vec![1, 2, 3]);
        let arr1 = RunArray::try_new(&run_ends1, &dict_values1).unwrap();

        let dict_values2 = vec![Some("c"), Some("a")]
            .into_iter()
            .collect::<DictionaryArray<Int32Type>>();
        let run_ends2 = Int32Array::from(vec![1, 2]);
        let arr2 = RunArray::try_new(&run_ends2, &dict_values2).unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new(
            "ree",
            arr1.data_type().clone(),
            true,
        )]));

        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema, vec![Arc::new(arr2)]).unwrap();

        verify_flight_round_trip(vec![batch1, batch2]).await;
    }

    #[tokio::test]
    async fn test_dictionary_of_struct_of_dict_resend() {
        // Dict(Int8, Struct { dict: Dict(Int32, Utf8), int: Int32 })
        // This exercises the Dictionary branch recursing into its value type
        // before assigning its own dict_id (depth-first ordering).
        let struct_fields: Vec<Field> = vec![
            Field::new_dictionary("dict", DataType::Int32, DataType::Utf8, true),
            Field::new("int", DataType::Int32, false),
        ];

        let inner_values =
            StringArray::from(vec![Some("alpha"), None, Some("beta"), Some("gamma")]);
        let inner_keys = Int32Array::from_iter_values([0, 1, 2, 3, 0]);
        let inner_dict = DictionaryArray::new(inner_keys, Arc::new(inner_values));
        let int_array = Int32Array::from(vec![10, 20, 30, 40, 50]);

        let struct_array = StructArray::from(vec![
            (
                Arc::new(struct_fields[0].clone()),
                Arc::new(inner_dict) as ArrayRef,
            ),
            (
                Arc::new(struct_fields[1].clone()),
                Arc::new(int_array) as ArrayRef,
            ),
        ]);

        let outer_keys = Int8Array::from_iter_values([0, 0, 1, 2]);
        let arr1 = DictionaryArray::new(outer_keys, Arc::new(struct_array));

        let inner_values2 = StringArray::from(vec![Some("x"), Some("y")]);
        let inner_keys2 = Int32Array::from_iter_values([0, 1, 0]);
        let inner_dict2 = DictionaryArray::new(inner_keys2, Arc::new(inner_values2));
        let int_array2 = Int32Array::from(vec![100, 200, 300]);

        let struct_array2 = StructArray::from(vec![
            (
                Arc::new(struct_fields[0].clone()),
                Arc::new(inner_dict2) as ArrayRef,
            ),
            (
                Arc::new(struct_fields[1].clone()),
                Arc::new(int_array2) as ArrayRef,
            ),
        ]);

        let outer_keys2 = Int8Array::from_iter_values([0, 1]);
        let arr2 = DictionaryArray::new(outer_keys2, Arc::new(struct_array2));

        let schema = Arc::new(Schema::new(vec![Field::new(
            "dict_struct",
            arr1.data_type().clone(),
            false,
        )]));

        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema, vec![Arc::new(arr2)]).unwrap();

        verify_flight_round_trip(vec![batch1, batch2]).await;
    }

    async fn verify_dictionary_list_view_resend<O: OffsetSizeTrait>() {
        let mut builder =
            GenericListViewBuilder::<O, _>::new(StringDictionaryBuilder::<UInt16Type>::new());

        builder.append_value(vec![Some("a"), None, Some("b")]);
        let arr1 = builder.finish();

        builder.append_value(vec![Some("c"), None, Some("d")]);
        let arr2 = builder.finish();

        let inner = Arc::new(Field::new_dictionary(
            "item",
            DataType::UInt16,
            DataType::Utf8,
            true,
        ));
        let dt = if O::IS_LARGE {
            DataType::LargeListView(inner)
        } else {
            DataType::ListView(inner)
        };
        let schema = Arc::new(Schema::new(vec![Field::new("dict_list_view", dt, true)]));

        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema, vec![Arc::new(arr2)]).unwrap();

        verify_flight_round_trip(vec![batch1, batch2]).await;
    }

    #[tokio::test]
    async fn test_dictionary_list_view_resend() {
        verify_dictionary_list_view_resend::<i32>().await;
    }

    #[tokio::test]
    async fn test_dictionary_large_list_view_resend() {
        verify_dictionary_list_view_resend::<i64>().await;
    }

    #[tokio::test]
    async fn test_dictionary_fixed_size_list_resend() {
        let mut builder =
            FixedSizeListBuilder::new(StringDictionaryBuilder::<UInt16Type>::new(), 2);

        builder.values().append_value("a");
        builder.values().append_value("b");
        builder.append(true);
        let arr1 = builder.finish();

        builder.values().append_value("c");
        builder.values().append_value("d");
        builder.append(true);
        let arr2 = builder.finish();

        let schema = Arc::new(Schema::new(vec![Field::new_fixed_size_list(
            "dict_fsl",
            Field::new_dictionary("item", DataType::UInt16, DataType::Utf8, true),
            2,
            true,
        )]));

        let batch1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(arr1)]).unwrap();
        let batch2 = RecordBatch::try_new(schema, vec![Arc::new(arr2)]).unwrap();

        verify_flight_round_trip(vec![batch1, batch2]).await;
    }

    async fn verify_flight_round_trip(batches: Vec<RecordBatch>) {
        verify_flight_round_trip_with_options(batches, IpcWriteOptions::default()).await;
    }

    /// Encode `batches` through a [`FlightDataEncoderBuilder`] using `options`, decode them
    /// again, and assert the decoded batches match the originals.
    async fn verify_flight_round_trip_with_options(
        batches: Vec<RecordBatch>,
        options: IpcWriteOptions,
    ) {
        let expected_schema = batches.first().unwrap().schema();

        let encoder = FlightDataEncoderBuilder::default()
            .with_options(options)
            .with_dictionary_handling(DictionaryHandling::Resend)
            .build(futures::stream::iter(batches.clone().into_iter().map(Ok)));

        let mut expected_batches = batches.into_iter();

        let mut decoder = FlightDataDecoder::new(encoder);
        while let Some(decoded) = decoder.next().await {
            let decoded = decoded.unwrap();
            match decoded.payload {
                DecodedPayload::None => {}
                DecodedPayload::Schema(s) => assert_eq!(s, expected_schema),
                DecodedPayload::RecordBatch(b) => {
                    let expected_batch = expected_batches.next().unwrap();
                    assert_eq!(b, expected_batch);
                }
            }
        }
    }

    #[test]
    fn test_schema_metadata_encoded() {
        let schema = Schema::new(vec![Field::new("data", DataType::Int32, false)]).with_metadata(
            HashMap::from([("some_key".to_owned(), "some_value".to_owned())]),
        );

        let mut dictionary_tracker = DictionaryTracker::new(false);

        let got = prepare_schema_for_flight(&schema, &mut dictionary_tracker, false);
        assert!(got.metadata().contains_key("some_key"));
    }

    #[tokio::test]
    async fn test_union_field_metadata_round_trip() {
        verify_union_field_round_trip(false).await;
    }

    #[tokio::test]
    async fn test_nullable_union_field_round_trip() {
        verify_union_field_round_trip(true).await;
    }

    async fn verify_union_field_round_trip(nullable: bool) {
        for mode in [UnionMode::Sparse, UnionMode::Dense] {
            let values: ArrayRef = Arc::new(
                UnionArray::try_new(
                    UnionFields::try_new([0], [Field::new("bool", DataType::Boolean, true)])
                        .unwrap(),
                    ScalarBuffer::from(vec![0_i8, 0]),
                    (mode == UnionMode::Dense).then(|| ScalarBuffer::from(vec![0_i32, 1])),
                    vec![Arc::new(BooleanArray::from(vec![
                        Some(true),
                        if nullable { None } else { Some(false) },
                    ]))],
                )
                .unwrap(),
            );
            let field = Field::new("value", values.data_type().clone(), nullable)
                .with_metadata(HashMap::from([("key".to_owned(), "value".to_owned())]));
            let objects = Arc::new(StructArray::new(
                vec![field.clone()].into(),
                vec![Arc::clone(&values)],
                None,
            ));
            let lists = Arc::new(ListArray::new(
                Arc::new(field.clone().with_name("item")),
                OffsetBuffer::new(vec![0_i32, 1, 2].into()),
                Arc::clone(&values),
                None,
            ));
            let schema = Arc::new(Schema::new(vec![
                field,
                Field::new("object", objects.data_type().clone(), false),
                Field::new("list", lists.data_type().clone(), false),
            ]));
            let batch = RecordBatch::try_new(schema, vec![values, objects, lists]).unwrap();

            for handling in [DictionaryHandling::Hydrate, DictionaryHandling::Resend] {
                let encoder = FlightDataEncoderBuilder::new()
                    .with_dictionary_handling(handling)
                    .with_schema(batch.schema())
                    .build(futures::stream::iter(vec![Ok(batch.clone())]));
                let decoded = FlightRecordBatchStream::new_from_flight_data(encoder)
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                assert_eq!(decoded.len(), 1);
                assert_eq!(decoded[0].schema(), batch.schema());
                assert_eq!(decoded[0], batch);
            }
        }
    }

    #[tokio::test]
    async fn test_list_schema_round_trip() {
        let list_item = Field::new("list_item", DataType::Int32, false).with_metadata(
            HashMap::from([("level".to_owned(), "list_item".to_owned())]),
        );
        let mut list_builder = ListBuilder::new(Int32Builder::new()).with_field(list_item);
        list_builder.append_value([Some(1), Some(2)]);
        list_builder.append_value([Some(3)]);
        let list = Arc::new(list_builder.finish()) as ArrayRef;
        let list_field = Field::new("list", list.data_type().clone(), false)
            .with_metadata(HashMap::from([("level".to_owned(), "list".to_owned())]));

        let nested_item = Field::new("nested_item", DataType::Int32, true).with_metadata(
            HashMap::from([("level".to_owned(), "nested_item".to_owned())]),
        );
        let nested_list_builder =
            ListBuilder::new(Int32Builder::new()).with_field(nested_item.clone());
        let nested_list = Field::new_list("nested_list", nested_item, false).with_metadata(
            HashMap::from([("level".to_owned(), "nested_list".to_owned())]),
        );
        let mut large_list_builder =
            LargeListBuilder::new(nested_list_builder).with_field(nested_list);
        large_list_builder.values().append_value([Some(4), None]);
        large_list_builder.values().append_value([Some(5)]);
        large_list_builder.append(true);
        large_list_builder.append(false);
        let large_list = Arc::new(large_list_builder.finish()) as ArrayRef;
        let large_list_field =
            Field::new("large_list", large_list.data_type().clone(), true).with_metadata(
                HashMap::from([("level".to_owned(), "large_list".to_owned())]),
            );

        let fixed_size_item = Field::new("fixed_size_item", DataType::Int32, true).with_metadata(
            HashMap::from([("level".to_owned(), "fixed_size_item".to_owned())]),
        );
        let mut fixed_size_list_builder =
            FixedSizeListBuilder::new(Int32Builder::new(), 2).with_field(fixed_size_item);
        fixed_size_list_builder.values().append_value(6);
        fixed_size_list_builder.values().append_null();
        fixed_size_list_builder.append(true);
        fixed_size_list_builder.values().append_value(7);
        fixed_size_list_builder.values().append_value(8);
        fixed_size_list_builder.append(true);
        let fixed_size_list = Arc::new(fixed_size_list_builder.finish()) as ArrayRef;
        let fixed_size_list_field = Field::new(
            "fixed_size_list",
            fixed_size_list.data_type().clone(),
            false,
        )
        .with_metadata(HashMap::from([(
            "level".to_owned(),
            "fixed_size_list".to_owned(),
        )]));

        let schema = Arc::new(
            Schema::new(vec![list_field, large_list_field, fixed_size_list_field])
                .with_metadata(HashMap::from([("level".to_owned(), "schema".to_owned())])),
        );
        let batch = RecordBatch::try_new(schema, vec![list, large_list, fixed_size_list]).unwrap();

        verify_flight_round_trip(vec![batch]).await;
    }

    #[test]
    fn test_encode_no_column_batch() {
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(10)),
        )
        .expect("cannot create record batch");

        hydrate_dictionaries(&batch, batch.schema()).expect("failed to optimize");
    }

    fn make_flight_data(
        batch: &RecordBatch,
        options: &IpcWriteOptions,
    ) -> (Vec<FlightData>, FlightData) {
        flight_data_from_arrow_batch(batch, options)
    }

    fn flight_data_from_arrow_batch(
        batch: &RecordBatch,
        options: &IpcWriteOptions,
    ) -> (Vec<FlightData>, FlightData) {
        let data_gen = IpcDataGenerator::default();
        let mut dictionary_tracker = DictionaryTracker::new(false);
        let mut ipc_write_context = IpcWriteContext::default();

        let (encoded_dictionaries, encoded_batch) = data_gen
            .encode(
                batch,
                &mut dictionary_tracker,
                options,
                &mut ipc_write_context,
            )
            .expect("DictionaryTracker configured above to not error on replacement");

        let flight_dictionaries = encoded_dictionaries.into_iter().map(Into::into).collect();
        let flight_batch = encoded_batch.into();

        (flight_dictionaries, flight_batch)
    }

    #[test]
    fn test_split_batch_for_grpc_response() {
        let max_flight_data_size = 1024;

        // no split
        let c = UInt32Array::from(vec![1, 2, 3, 4, 5, 6]);
        let batch = RecordBatch::try_from_iter(vec![("a", Arc::new(c) as ArrayRef)])
            .expect("cannot create record batch");
        let split: Vec<_> = split_batch_for_grpc_response(batch.clone(), max_flight_data_size);
        assert_eq!(split.len(), 1);
        assert_eq!(batch, split[0]);

        // split once
        let n_rows = max_flight_data_size + 1;
        assert!(n_rows % 2 == 1, "should be an odd number");
        let c = UInt8Array::from((0..n_rows).map(|i| (i % 256) as u8).collect::<Vec<_>>());
        let batch = RecordBatch::try_from_iter(vec![("a", Arc::new(c) as ArrayRef)])
            .expect("cannot create record batch");
        let split: Vec<_> = split_batch_for_grpc_response(batch.clone(), max_flight_data_size);
        assert_eq!(split.len(), 2);
        assert_eq!(
            split.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            n_rows
        );
        let a = pretty_format_batches(&split).unwrap().to_string();
        let b = pretty_format_batches(&[batch]).unwrap().to_string();
        assert_eq!(a, b);
    }

    #[test]
    fn test_split_batch_for_grpc_response_sizes() {
        // 2000 8 byte entries into 2k pieces, with room for the IPC framing:
        // 9 chunks of about 223 rows
        verify_split(
            2000,
            2 * 1024,
            vec![223, 223, 223, 223, 223, 223, 223, 223, 216],
        );

        // 2000 8 byte entries into 4k pieces: 5 chunks of 400 rows
        verify_split(2000, 4 * 1024, vec![400, 400, 400, 400, 400]);

        // 2023 8 byte entries into 3k pieces does not divide evenly
        verify_split(2023, 3 * 1024, vec![338, 338, 338, 338, 338, 333]);

        // 10 8 byte entries into 1 byte pieces means each rows gets its own
        verify_split(10, 1, vec![1, 1, 1, 1, 1, 1, 1, 1, 1, 1]);

        // 10 8 byte entries into 1k byte pieces means one piece
        verify_split(10, 1024, vec![10]);
    }

    /// Creates a UInt64Array of 8 byte integers with input_rows rows
    /// `max_flight_data_size_bytes` pieces and verifies the row counts in
    /// those pieces
    fn verify_split(
        num_input_rows: u64,
        max_flight_data_size_bytes: usize,
        expected_sizes: Vec<usize>,
    ) {
        let array: UInt64Array = (0..num_input_rows).collect();

        let batch = RecordBatch::try_from_iter(vec![("a", Arc::new(array) as ArrayRef)])
            .expect("cannot create record batch");

        let input_rows = batch.num_rows();

        let split: Vec<_> =
            split_batch_for_grpc_response(batch.clone(), max_flight_data_size_bytes);
        let sizes: Vec<_> = split.iter().map(RecordBatch::num_rows).collect();
        let output_rows: usize = sizes.iter().sum();

        assert_eq!(sizes, expected_sizes, "mismatch for {batch:?}");
        assert_eq!(input_rows, output_rows, "mismatch for {batch:?}");
    }

    // test sending record batches
    // test sending record batches with multiple different dictionaries

    #[tokio::test]
    async fn flight_data_size_even() {
        let s1 = StringArray::from_iter_values(std::iter::repeat_n(".10 bytes.", 1024));
        let i1 = Int16Array::from_iter_values(0..1024);
        let s2 = StringArray::from_iter_values(std::iter::repeat_n("6bytes", 1024));
        let i2 = Int64Array::from_iter_values(0..1024);

        let batch = RecordBatch::try_from_iter(vec![
            ("s1", Arc::new(s1) as _),
            ("i1", Arc::new(i1) as _),
            ("s2", Arc::new(s2) as _),
            ("i2", Arc::new(i2) as _),
        ])
        .unwrap();

        verify_encoded_split(batch, 0).await;
    }

    #[tokio::test]
    async fn flight_data_size_uneven_variable_lengths() {
        // each row has a longer string than the last with increasing lengths 0 --> 1024
        let array = StringArray::from_iter_values((0..1024).map(|i| "*".repeat(i)));
        let batch = RecordBatch::try_from_iter(vec![("data", Arc::new(array) as _)]).unwrap();

        verify_encoded_split(batch, 160).await;
    }

    #[tokio::test]
    async fn flight_data_size_large_row() {
        // batch with individual that can each exceed the batch size
        let array1 = StringArray::from_iter_values(vec![
            "*".repeat(500),
            "*".repeat(500),
            "*".repeat(500),
            "*".repeat(500),
        ]);
        let array2 = StringArray::from_iter_values(vec![
            "*".to_string(),
            "*".repeat(1000),
            "*".repeat(2000),
            "*".repeat(4000),
        ]);

        let array3 = StringArray::from_iter_values(vec![
            "*".to_string(),
            "*".to_string(),
            "*".repeat(1000),
            "*".repeat(2000),
        ]);

        let batch = RecordBatch::try_from_iter(vec![
            ("a1", Arc::new(array1) as _),
            ("a2", Arc::new(array2) as _),
            ("a3", Arc::new(array3) as _),
        ])
        .unwrap();

        // only single rows that are larger than the limit exceed it
        verify_encoded_split(batch, 5784).await;
    }

    #[tokio::test]
    async fn flight_data_size_string_dictionary() {
        // Small dictionary (only 2 distinct values ==> 2 entries in dictionary)
        let array: DictionaryArray<Int32Type> = (1..1024)
            .map(|i| match i % 3 {
                0 => Some("value0"),
                1 => Some("value1"),
                _ => None,
            })
            .collect();

        let batch = RecordBatch::try_from_iter(vec![("a1", Arc::new(array) as _)]).unwrap();

        verify_encoded_split(batch, 0).await;
    }

    #[tokio::test]
    async fn flight_data_size_large_dictionary() {
        // large dictionary (all distinct values ==> 1024 entries in dictionary)
        let values: Vec<_> = (1..1024).map(|i| "**".repeat(i)).collect();

        let array: DictionaryArray<Int32Type> = values.iter().map(|s| Some(s.as_str())).collect();

        let batch = RecordBatch::try_from_iter(vec![("a1", Arc::new(array) as _)]).unwrap();

        // only single rows that are larger than the limit exceed it
        verify_encoded_split(batch, 1184).await;
    }

    #[tokio::test]
    async fn flight_data_size_large_dictionary_repeated_non_uniform() {
        // large dictionary (1024 distinct values) that are used throughout the array
        let values = StringArray::from_iter_values((0..1024).map(|i| "******".repeat(i)));
        let keys = Int32Array::from_iter_values((0..3000).map(|i| (3000 - i) % 1024));
        let array = DictionaryArray::new(keys, Arc::new(values));

        let batch = RecordBatch::try_from_iter(vec![("a1", Arc::new(array) as _)]).unwrap();

        // only single rows that are larger than the limit exceed it
        verify_encoded_split(batch, 5280).await;
    }

    #[tokio::test]
    async fn flight_data_size_multiple_dictionaries() {
        // high cardinality
        let values1: Vec<_> = (1..1024).map(|i| "**".repeat(i)).collect();
        // highish cardinality
        let values2: Vec<_> = (1..1024).map(|i| "**".repeat(i % 10)).collect();
        // medium cardinality
        let values3: Vec<_> = (1..1024).map(|i| "**".repeat(i % 100)).collect();

        let array1: DictionaryArray<Int32Type> = values1.iter().map(|s| Some(s.as_str())).collect();
        let array2: DictionaryArray<Int32Type> = values2.iter().map(|s| Some(s.as_str())).collect();
        let array3: DictionaryArray<Int32Type> = values3.iter().map(|s| Some(s.as_str())).collect();

        let batch = RecordBatch::try_from_iter(vec![
            ("a1", Arc::new(array1) as _),
            ("a2", Arc::new(array2) as _),
            ("a3", Arc::new(array3) as _),
        ])
        .unwrap();

        // only single rows that are larger than the limit exceed it
        verify_encoded_split(batch, 1504).await;
    }

    #[tokio::test]
    async fn flight_data_size_hydrate_dictionary_adaptive_resplit() {
        // The hydrated strings grow, so the last pieces of the first split
        // are over the limit and are split again
        let values: Vec<_> = (0..300).map(|i| "*".repeat(i)).collect();
        let array: DictionaryArray<Int32Type> = values.iter().map(|s| Some(s.as_str())).collect();
        let batch = RecordBatch::try_from_iter(vec![("a1", Arc::new(array) as ArrayRef)]).unwrap();

        let max_flight_data_size = 1024;
        let stream = FlightDataEncoderBuilder::new()
            .with_max_flight_data_size(max_flight_data_size)
            .build(futures::stream::iter([Ok(batch)]));

        let mut decoder = FlightDataDecoder::new(stream);
        let mut actual = Vec::new();
        let mut num_pieces = 0;
        while let Some(decoded) = decoder.next().await {
            let decoded = decoded.unwrap();
            let DecodedPayload::RecordBatch(batch) = &decoded.payload else {
                continue;
            };
            num_pieces += 1;

            let actual_size = flight_data_size(&decoded.inner);
            assert!(
                actual_size <= max_flight_data_size || batch.num_rows() <= 1,
                "piece exceeded max_flight_data_size: {actual_size} > {max_flight_data_size}"
            );

            let col = downcast_array::<StringArray>(batch.column(0));
            actual.extend(col.iter().map(|s| s.map(str::to_string)));
        }

        assert!(
            num_pieces > 1,
            "expected the batch to be split into multiple pieces"
        );
        let expected: Vec<_> = values.into_iter().map(Some).collect();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn flight_data_size_single_oversized_row() {
        let array = StringArray::from_iter_values(["*".repeat(10_000)]);
        let batch = RecordBatch::try_from_iter(vec![("a1", Arc::new(array) as ArrayRef)]).unwrap();

        let max_flight_data_size = 1024;
        let stream = FlightDataEncoderBuilder::new()
            .with_max_flight_data_size(max_flight_data_size)
            .build(futures::stream::iter([Ok(batch)]));

        let mut decoder = FlightDataDecoder::new(stream);
        let mut num_pieces = 0;
        while let Some(decoded) = decoder.next().await {
            let decoded = decoded.unwrap();
            let DecodedPayload::RecordBatch(batch) = &decoded.payload else {
                continue;
            };
            num_pieces += 1;
            assert_eq!(batch.num_rows(), 1);

            let actual_size = flight_data_size(&decoded.inner);
            assert!(
                actual_size > max_flight_data_size,
                "expected the oversized single row to exceed max_flight_data_size"
            );
        }

        assert_eq!(
            num_pieces, 1,
            "the single oversized row cannot be split further"
        );
    }

    /// The arrays of a decoded batch are slices of one message body
    /// <https://github.com/apache/arrow-rs/issues/9388>
    #[tokio::test]
    async fn flight_data_size_reencode_decoded_batches() {
        let strings = StringArray::from_iter_values((0..2000).map(|i| format!("value {i}")));
        let batch = RecordBatch::try_from_iter(vec![
            (
                "i",
                Arc::new(Int64Array::from_iter_values(0..2000)) as ArrayRef,
            ),
            ("s", Arc::new(strings) as ArrayRef),
            (
                "f",
                Arc::new(Float64Array::from_iter((0..2000).map(|i| i as f64))),
            ),
        ])
        .unwrap();
        let max_flight_data_size = 8192;

        let data = encode(limit(max_flight_data_size), vec![batch.clone()]).await;
        let decoded = decode(&data).await;
        assert!(decoded.len() > 1, "expected the batch to be split");

        let redata = encode(limit(max_flight_data_size), decoded.clone()).await;
        let redecoded = decode(&redata).await;
        assert_eq!(redecoded.len(), decoded.len());
        assert_round_trip(&batch, &redecoded);
    }

    #[tokio::test]
    async fn flight_data_size_compacts_views() {
        // Pieces compact their view columns, and the split counts only the
        // bytes that the views use: the IPC writer writes all 256 KiB of data
        // buffers of a view array for every slice
        let values: Vec<_> = (0..256)
            .map(|i| format!("{i:04}{}", "x".repeat(1020)))
            .collect();
        let max_flight_data_size = 64 * 1024;
        for views in [
            Arc::new(StringViewArray::from_iter_values(&values)) as ArrayRef,
            Arc::new(BinaryViewArray::from_iter_values(&values)) as ArrayRef,
        ] {
            let batch = RecordBatch::try_from_iter(vec![
                ("v", views),
                (
                    "i",
                    Arc::new(Int64Array::from_iter_values(0..256)) as ArrayRef,
                ),
            ])
            .unwrap();

            let data = encode(limit(max_flight_data_size), vec![batch.clone()]).await;
            assert_within_limit(&data, max_flight_data_size);
            let sent = sent_bytes(&data);
            assert!(sent < 300 * 1024, "{sent} bytes for 256 KiB of views");
            let decoded = decode(&data).await;
            assert_round_trip(&batch, &decoded);

            // The data buffers of decoded views are slices of one message body
            let redata = encode(limit(max_flight_data_size), decoded.clone()).await;
            assert_eq!(decode(&redata).await.len(), decoded.len());

            // A slice keeps all data buffers, but is sized by the bytes that
            // its views point to
            let data = encode(limit(max_flight_data_size), vec![batch.slice(0, 32)]).await;
            assert_eq!(record_batch_messages(&data).len(), 1);
        }
    }

    #[tokio::test]
    async fn flight_data_size_leaves_room_for_column_framing() {
        // The first split leaves room for the IPC header and padding of each
        // column. Without it, the 8 pieces of these 520 KB in 50 columns are
        // each larger than the limit, and are split again into 16
        let columns = (0..50).map(|i| {
            let array = Int64Array::from_iter_values(0..1300);
            (format!("c{i}"), Arc::new(array) as ArrayRef)
        });
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let max_flight_data_size = 64 * 1024;

        let data = encode(limit(max_flight_data_size), vec![batch.clone()]).await;
        assert_within_limit(&data, max_flight_data_size);
        let messages = record_batch_messages(&data).len();
        assert!(messages <= 10, "{messages} messages");
        assert_round_trip(&batch, &decode(&data).await);
    }

    #[tokio::test]
    async fn flight_data_size_compacts_views_with_other_field_names() {
        // Pieces with compacted views keep nested field names that differ
        // from the schema: the list column names its child "element" and the
        // schema "item", which `with_match_field_names(false)` allows
        let list = ListArray::new(
            Arc::new(Field::new("element", DataType::Int32, true)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(1, 1000)),
            Arc::new(Int32Array::from_iter_values(0..1000)),
            None,
        );
        let strings = StringViewArray::from_iter_values((0..1000).map(|i| format!("{i:040}")));
        let schema = Arc::new(Schema::new(vec![
            Field::new("l", DataType::new_list(DataType::Int32, true), true),
            Field::new("v", DataType::Utf8View, true),
        ]));
        let batch = RecordBatch::try_new_with_options(
            schema,
            vec![Arc::new(list) as ArrayRef, Arc::new(strings) as ArrayRef],
            &RecordBatchOptions::new().with_match_field_names(false),
        )
        .unwrap();

        // `Resend` keeps the field names of the columns, `Hydrate` casts them
        let builder = limit(16 * 1024).with_dictionary_handling(DictionaryHandling::Resend);
        let decoded = decode(&encode(builder, vec![batch.clone()]).await).await;
        assert!(decoded.len() > 1, "expected the batch to be split");
        assert_eq!(
            pretty_format_batches(&decoded).unwrap().to_string(),
            pretty_format_batches(&[batch]).unwrap().to_string()
        );
    }

    #[tokio::test]
    async fn flight_data_size_sends_as_is_when_overhead_is_large() {
        // A message is sent as-is when the overhead of its pieces is more than
        // half of the limit: every slice of these 256 row columns keeps 64 KiB
        // of child data or data buffers, more than the limit
        let max_flight_data_size = 16 * 1024;
        let values = Arc::new(Int32Array::from_iter_values(0..16384)) as ArrayRef;
        let list_view = ListViewArray::new(
            Arc::new(Field::new_list_field(DataType::Int32, false)),
            ScalarBuffer::from_iter((0..256).map(|i| i * 64)),
            ScalarBuffer::from(vec![64; 256]),
            values.clone(),
            None,
        );
        let union_fields = std::iter::once((0, Arc::new(Field::new("i", DataType::Int32, false))))
            .collect::<UnionFields>();
        let dense_union = UnionArray::try_new(
            union_fields,
            ScalarBuffer::from(vec![0; 256]),
            Some(ScalarBuffer::from_iter(0..256)),
            vec![values],
        )
        .unwrap();
        let strings = StringViewArray::from_iter_values(
            (0..256).map(|i| format!("{i:04}{}", "x".repeat(252))),
        );
        let nested_views = StructArray::from(vec![(
            Arc::new(Field::new("v", DataType::Utf8View, false)),
            Arc::new(strings) as ArrayRef,
        )]);

        for (name, array) in [
            ("list_view", Arc::new(list_view) as ArrayRef),
            ("dense_union", Arc::new(dense_union) as ArrayRef),
            ("nested_views", Arc::new(nested_views) as ArrayRef),
        ] {
            let batch = RecordBatch::try_from_iter(vec![(name, array)]).unwrap();
            let data = encode(limit(max_flight_data_size), vec![batch.clone()]).await;
            let messages = record_batch_messages(&data).len();
            assert!(messages < 16, "{name}: {messages} messages for 256 rows");
            assert_round_trip(&batch, &decode(&data).await);
        }
    }

    #[tokio::test]
    async fn flight_data_size_sends_pieces_that_fit() {
        // Pieces that all fit are sent, also when their padding makes them
        // larger together than size + (n - 1) * limit / 2: the 20-row pieces
        // have 32 bytes of padding each that the 40 rows do not have
        let batch = RecordBatch::try_from_iter(vec![(
            "i",
            Arc::new(Int64Array::from_iter_values(0..40)) as ArrayRef,
        )])
        .unwrap();
        let max_flight_data_size = 384;

        let data = encode(limit(max_flight_data_size), vec![batch.clone()]).await;
        assert_within_limit(&data, max_flight_data_size);
        assert_round_trip(&batch, &decode(&data).await);
    }

    #[tokio::test]
    async fn flight_data_size_splits_when_overhead_is_small() {
        // A small overhead does not stop the split: every piece keeps the
        // 6400 byte child of the list views, and the pieces must still fit
        let mut list_views = GenericListViewBuilder::<i32, _>::new(Int32Builder::new());
        list_views.values().append_slice(&vec![7; 1600]);
        for _ in 0..4096 {
            list_views.append(true);
        }
        let batch = RecordBatch::try_from_iter(vec![
            ("l", Arc::new(list_views.finish()) as ArrayRef),
            (
                "i",
                Arc::new(Int64Array::from_iter_values(0..4096)) as ArrayRef,
            ),
        ])
        .unwrap();
        let max_flight_data_size = 16 * 1024;

        let data = encode(limit(max_flight_data_size), vec![batch.clone()]).await;
        assert_within_limit(&data, max_flight_data_size);
        assert_round_trip(&batch, &decode(&data).await);
    }

    #[tokio::test]
    async fn flight_data_size_retained_child() {
        // Every piece keeps the 60 KiB child of the list views, which leaves
        // about 4 KiB of the limit for the 1 MiB of other data: pieces that
        // fit would send the child about 270 times
        let mut list_views = GenericListViewBuilder::<i32, _>::new(Int32Builder::new());
        list_views.values().append_slice(&vec![7; 15360]);
        for _ in 0..65536 {
            list_views.append(true);
        }
        let batch = RecordBatch::try_from_iter(vec![
            ("l", Arc::new(list_views.finish()) as ArrayRef),
            (
                "i",
                Arc::new(Int64Array::from_iter_values(0..65536)) as ArrayRef,
            ),
        ])
        .unwrap();

        let data = encode(limit(64 * 1024), vec![batch.clone()]).await;
        let sent = sent_bytes(&data);
        assert!(sent < 3 * 1024 * 1024, "{sent} bytes sent");
        assert_round_trip(&batch, &decode(&data).await);
    }

    #[tokio::test]
    async fn flight_data_size_sends_as_is_in_any_piece_order() {
        // A message is sent as-is when one of its pieces does not fit and the
        // overhead is more than half of the limit, also when that piece comes
        // first: every piece keeps the 40 KB child of the list views
        let max_flight_data_size = 64 * 1024;
        for large_rows_first in [true, false] {
            let mut list_views = GenericListViewBuilder::<i32, _>::new(Int32Builder::new());
            list_views.values().append_slice(&vec![7; 10_000]);
            for _ in 0..400 {
                list_views.append(true);
            }
            // The last 200 rows are split again: 40 KB in 100 rows, 5 KB in
            // the other 100
            let strings = (0..400).map(|i| match (i, large_rows_first) {
                (200..300, true) | (300..400, false) => "L".repeat(400),
                _ => "s".repeat(50),
            });
            let batch = RecordBatch::try_from_iter(vec![
                ("l", Arc::new(list_views.finish()) as ArrayRef),
                (
                    "s",
                    Arc::new(StringArray::from_iter_values(strings)) as ArrayRef,
                ),
            ])
            .unwrap();

            let data = encode(limit(max_flight_data_size), vec![batch.clone()]).await;
            let messages = record_batch_messages(&data).len();
            assert_eq!(messages, 2, "large rows first: {large_rows_first}");
            assert_round_trip(&batch, &decode(&data).await);
        }
    }

    #[tokio::test]
    async fn flight_data_size_wide_schema() {
        // The IPC header of 200 columns is larger than the limit by itself,
        // so the batch is split by the size of its data: 80 KB in 10 pieces.
        // Smaller pieces are not smaller: each buffer is padded to 64 bytes
        let columns = (0..200).map(|i| {
            let array = Int32Array::from_iter_values(0..100);
            (format!("c{i}"), Arc::new(array) as ArrayRef)
        });
        let batch = RecordBatch::try_from_iter(columns).unwrap();

        let data = encode(limit(8 * 1024), vec![batch.clone()]).await;
        assert_eq!(record_batch_messages(&data).len(), 10);
        assert_round_trip(&batch, &decode(&data).await);
    }

    #[tokio::test]
    async fn flight_data_size_long_shared_run() {
        // 10 rows share one run of a 50 KB value, larger than the limit:
        // pieces of these rows send the value once each
        let mut run_ends = vec![];
        let mut values = vec![];
        let mut row = 0;
        while row < 400 {
            if row == 100 {
                values.push("x".repeat(50_000));
                row += 10;
            } else {
                values.push(format!("{row:0200}"));
                row += 1;
            }
            run_ends.push(row);
        }
        let runs =
            RunArray::<Int32Type>::try_new(&Int32Array::from(run_ends), &StringArray::from(values))
                .unwrap();
        let batch = RecordBatch::try_from_iter(vec![("r", Arc::new(runs) as ArrayRef)]).unwrap();

        let data = encode(limit(16 * 1024), vec![batch.clone()]).await;
        let sent = sent_bytes(&data);
        assert!(sent < 3 * message_len(&batch) / 2, "{sent} bytes sent");
        assert_eq!(
            pretty_format_batches(&decode(&data).await)
                .unwrap()
                .to_string(),
            pretty_format_batches(&[batch]).unwrap().to_string()
        );
    }

    #[tokio::test]
    async fn flight_data_size_views_share_value() {
        // 50 views of one 50 KB string after 100 distinct strings: a slice
        // with more than one of these views keeps all data buffers
        let mut builder = builder::StringViewBuilder::new().with_deduplicate_strings();
        for row in 0..150 {
            match row {
                0..100 => builder.append_value(format!("{row:0200}")),
                _ => builder.append_value("x".repeat(50_000)),
            }
        }
        let batch = RecordBatch::try_from_iter(vec![("v", Arc::new(builder.finish()) as ArrayRef)])
            .unwrap();

        let data = encode(limit(16 * 1024), vec![batch.clone()]).await;
        let sent = sent_bytes(&data);
        // About 2.2x: the 2 pieces with these views each send all data buffers
        assert!(sent < 3 * message_len(&batch), "{sent} bytes sent");
        assert_round_trip(&batch, &decode(&data).await);
    }

    #[tokio::test]
    async fn flight_data_size_large_rows_together() {
        // The last 3 rows each take 60% of the limit: a piece with 2 of them
        // must be split again, although it holds most of the bytes of the
        // piece that it came from
        let max_flight_data_size = 16 * 1024;
        let values = (0..100).map(|i| match i {
            0..97 => format!("{i:010}"),
            _ => "*".repeat(max_flight_data_size * 6 / 10),
        });
        let array = StringArray::from_iter_values(values);
        let batch = RecordBatch::try_from_iter(vec![("s", Arc::new(array) as ArrayRef)]).unwrap();

        let data = encode(limit(max_flight_data_size), vec![batch.clone()]).await;
        assert_within_limit(&data, max_flight_data_size);
        assert_round_trip(&batch, &decode(&data).await);
    }

    #[tokio::test]
    async fn flight_data_size_compacts_views_of_split_pieces() {
        // The pieces of a split message compact their view columns too.
        // Without it, every piece of the last 50 rows sends the data buffers
        // of the 3 large values
        let max_flight_data_size = 16 * 1024;
        let values = (0..100).map(|i| match i {
            0..97 => format!("{i:010}"),
            _ => "*".repeat(max_flight_data_size * 6 / 10),
        });
        let array = StringViewArray::from_iter_values(values);
        let batch = RecordBatch::try_from_iter(vec![("s", Arc::new(array) as ArrayRef)]).unwrap();

        let data = encode(limit(max_flight_data_size), vec![batch.clone()]).await;
        assert_within_limit(&data, max_flight_data_size);
        assert_round_trip(&batch, &decode(&data).await);
    }

    #[tokio::test]
    async fn flight_data_size_large_middle_row() {
        // The two middle rows are larger than the limit, the others are
        // small: only those rows may exceed the limit
        let values = (0..1001).map(|i| match i {
            499 | 500 => "*".repeat(50_000),
            _ => format!("{i:010}"),
        });
        let array = StringArray::from_iter_values(values);
        let batch = RecordBatch::try_from_iter(vec![("s", Arc::new(array) as ArrayRef)]).unwrap();
        let max_flight_data_size = 16 * 1024;

        let data = encode(limit(max_flight_data_size), vec![batch.clone()]).await;
        assert_within_limit(&data, max_flight_data_size);
        assert_round_trip(&batch, &decode(&data).await);
    }

    #[tokio::test]
    async fn flight_data_size_resend_dictionary_once() {
        // The strings grow, so the last pieces are split again: the
        // dictionary that all pieces share is sent once
        let keys = Int32Array::from_iter_values((0..1000).map(|i| i % 10));
        let values = StringArray::from_iter_values((0..10).map(|i| format!("value {i}")));
        let strings = StringArray::from_iter_values((0..1000).map(|i| "*".repeat(i * i / 50)));
        let batch = RecordBatch::try_from_iter(vec![
            (
                "d",
                Arc::new(DictionaryArray::new(keys, Arc::new(values))) as ArrayRef,
            ),
            ("s", Arc::new(strings) as ArrayRef),
        ])
        .unwrap();
        let max_flight_data_size = 64 * 1024;

        let builder =
            limit(max_flight_data_size).with_dictionary_handling(DictionaryHandling::Resend);
        let data = encode(builder, vec![batch.clone()]).await;
        let dictionaries = data
            .iter()
            .filter(|data| {
                arrow_ipc::root_as_message(&data.data_header)
                    .unwrap()
                    .header_as_dictionary_batch()
                    .is_some()
            })
            .count();
        assert_eq!(dictionaries, 1);
        assert_within_limit(&data, max_flight_data_size);
        assert_round_trip(&batch, &decode(&data).await);
    }

    fn limit(max_flight_data_size: usize) -> FlightDataEncoderBuilder {
        FlightDataEncoderBuilder::new().with_max_flight_data_size(max_flight_data_size)
    }

    /// The messages of encoding `batches` with `builder`
    async fn encode(
        builder: FlightDataEncoderBuilder,
        batches: Vec<RecordBatch>,
    ) -> Vec<FlightData> {
        use futures::TryStreamExt;

        builder
            .build(futures::stream::iter(batches.into_iter().map(Ok)))
            .try_collect()
            .await
            .unwrap()
    }

    async fn decode(data: &[FlightData]) -> Vec<RecordBatch> {
        use futures::TryStreamExt;

        // The decoder needs a stream that owns its messages
        let data: Vec<FlightData> = data.to_vec();
        let data = futures::stream::iter(data.into_iter().map(Ok));
        crate::decode::FlightRecordBatchStream::new_from_flight_data(data)
            .try_collect()
            .await
            .unwrap()
    }

    /// The record batch messages of `data`, with their number of rows
    fn record_batch_messages(data: &[FlightData]) -> Vec<(&FlightData, i64)> {
        data.iter()
            .filter_map(|data| {
                let message = arrow_ipc::root_as_message(&data.data_header).unwrap();
                Some((data, message.header_as_record_batch()?.length()))
            })
            .collect()
    }

    /// Asserts that only record batch messages of one row are larger than
    /// `max_flight_data_size`
    fn assert_within_limit(data: &[FlightData], max_flight_data_size: usize) {
        for (i, (data, rows)) in record_batch_messages(data).into_iter().enumerate() {
            let size = data.data_header.len() + data.data_body.len();
            assert!(
                size <= max_flight_data_size || rows == 1,
                "message {i}: {size} bytes > {max_flight_data_size} with {rows} rows"
            );
        }
    }

    /// The bytes of the record batch messages of `data`
    fn sent_bytes(data: &[FlightData]) -> usize {
        record_batch_messages(data)
            .into_iter()
            .map(|(data, _)| data.data_header.len() + data.data_body.len())
            .sum()
    }

    /// The bytes of one message with all rows of `batch`
    fn message_len(batch: &RecordBatch) -> usize {
        let (_, data) = flight_data_from_arrow_batch(batch, &IpcWriteOptions::default());
        data.data_header.len() + data.data_body.len()
    }

    /// Asserts that `decoded` holds the rows of `batch`, in order
    fn assert_round_trip(batch: &RecordBatch, decoded: &[RecordBatch]) {
        let mut offset = 0;
        for piece in decoded {
            assert_eq!(&batch.slice(offset, piece.num_rows()), piece);
            offset += piece.num_rows();
        }
        assert_eq!(offset, batch.num_rows());
    }

    /// Return size, in memory of flight data
    fn flight_data_size(d: &FlightData) -> usize {
        let flight_descriptor_size = d
            .flight_descriptor
            .as_ref()
            .map(|descriptor| {
                let path_len: usize = descriptor.path.iter().map(|p| p.len()).sum();

                std::mem::size_of_val(descriptor) + descriptor.cmd.len() + path_len
            })
            .unwrap_or(0);

        flight_descriptor_size + d.app_metadata.len() + d.data_body.len() + d.data_header.len()
    }

    /// Coverage for <https://github.com/apache/arrow-rs/issues/3478>
    ///
    /// Encodes the specified batch using several values of
    /// `max_flight_data_size` between 1K to 5K and ensures that the
    /// resulting size of the flight data stays within the limit
    /// + `allowed_overage`
    ///
    /// `allowed_overage` is how far off the actual data encoding is
    /// from the target limit that was set. It is an improvement when
    /// the allowed_overage decreses.
    ///
    /// Note this overhead will likely always be greater than zero to
    /// account for encoding overhead such as IPC headers and padding.
    ///
    ///
    async fn verify_encoded_split(batch: RecordBatch, allowed_overage: usize) {
        let num_rows = batch.num_rows();

        // Track the overall required maximum overage
        let mut max_overage_seen = 0;

        for max_flight_data_size in [1024, 2021, 5000] {
            println!("Encoding {num_rows} with a maximum size of {max_flight_data_size}");

            let mut stream = FlightDataEncoderBuilder::new()
                .with_max_flight_data_size(max_flight_data_size)
                // use 8-byte alignment - default alignment is 64 which produces bigger ipc data
                .with_options(IpcWriteOptions::try_new(8, false, MetadataVersion::V5).unwrap())
                .build(futures::stream::iter([Ok(batch.clone())]));

            let mut i = 0;
            while let Some(data) = stream.next().await.transpose().unwrap() {
                let actual_data_size = flight_data_size(&data);

                let actual_overage = actual_data_size.saturating_sub(max_flight_data_size);

                assert!(
                    actual_overage <= allowed_overage,
                    "encoded data[{i}]: actual size {actual_data_size}, \
                         actual_overage: {actual_overage} \
                         allowed_overage: {allowed_overage}"
                );

                i += 1;

                max_overage_seen = max_overage_seen.max(actual_overage)
            }
        }

        // ensure that the specified overage is exactly the maximum so
        // that when the splitting logic improves, the tests must be
        // updated to reflect the better logic
        assert_eq!(
            allowed_overage, max_overage_seen,
            "Specified overage was too high"
        );
    }
}
