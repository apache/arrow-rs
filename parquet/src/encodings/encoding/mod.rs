// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Contains all supported encoders for Parquet.

use std::{cmp, marker::PhantomData};

use crate::basic::*;
use crate::data_type::private::ParquetValueType;
use crate::data_type::*;
use crate::encodings::alp::{
    ALP_DEFAULT_LOG_VECTOR_SIZE, ALP_MAX_LOG_VECTOR_SIZE, ALP_MIN_LOG_VECTOR_SIZE, AlpFloat,
};
use crate::encodings::rle::RleEncoder;
use crate::errors::{ParquetError, Result};
use crate::file::properties::ResolvedColumnProperties;
use crate::schema::types::ColumnDescPtr;
use crate::util::bit_util::{BitWriter, num_required_bits};
use crate::util::prefix::common_prefix_length;

pub use alp_encoder::AlpEncoder;
pub use byte_stream_split_encoder::{ByteStreamSplitEncoder, VariableWidthByteStreamSplitEncoder};
use bytes::Bytes;
pub use dict_encoder::DictEncoder;
pub use pfor_encoder::PforEncoder;

mod alp_encoder;
mod byte_stream_split_encoder;
mod dict_encoder;
mod pfor_encoder;
mod pfor_plan;

// ----------------------------------------------------------------------
// Encoders

/// An Parquet encoder for the data type `T`.
///
/// Currently this allocates internal buffers for the encoded values. After done putting
/// values, caller should call `flush_buffer()` to get an immutable buffer pointer.
pub trait Encoder<T: DataType>: Send {
    /// Encodes data from `values`.
    fn put(&mut self, values: &[T::T]) -> Result<()>;

    /// Encodes data from `values`, which contains spaces for null values, that is
    /// identified by `valid_bits`.
    ///
    /// Returns the number of non-null values encoded.
    #[cfg(test)]
    fn put_spaced(&mut self, values: &[T::T], valid_bits: &[u8]) -> Result<usize> {
        let num_values = values.len();
        let mut buffer = Vec::with_capacity(num_values);
        // TODO: this is pretty inefficient. Revisit in future.
        for (i, item) in values.iter().enumerate().take(num_values) {
            if crate::util::bit_util::get_bit(valid_bits, i) {
                buffer.push(item.clone());
            }
        }
        self.put(&buffer[..])?;
        Ok(buffer.len())
    }

    /// Returns the encoding type of this encoder.
    fn encoding(&self) -> Encoding;

    /// Returns an estimate of the encoded data, in bytes.
    /// Method call must be O(1).
    fn estimated_data_encoded_size(&self) -> usize;

    /// Returns an estimate of the memory use of this encoder, in bytes
    fn estimated_memory_size(&self) -> usize;

    /// Flushes the underlying byte buffer that's being processed by this encoder, and
    /// return the immutable copy of it. This will also reset the internal state.
    fn flush_buffer(&mut self) -> Result<Bytes>;
}

/// Gets a encoder for the particular data type `T` and encoding `encoding`. Memory usage
/// for the encoder instance is tracked by `mem_tracker`.
#[cfg_attr(all(not(feature = "experimental"), not(test)), expect(dead_code))]
pub fn get_encoder<T: DataType>(
    encoding: Encoding,
    descr: &ColumnDescPtr,
) -> Result<Box<dyn Encoder<T>>> {
    <T::T as private::GetEncoder>::get_encoder(descr, encoding, None)
}

pub(crate) fn get_encoder_with_properties<T: DataType>(
    encoding: Encoding,
    descr: &ColumnDescPtr,
    column_props: &ResolvedColumnProperties,
) -> Result<Box<dyn Encoder<T>>> {
    <T::T as private::GetEncoder>::get_encoder(descr, encoding, Some(column_props))
}

pub(crate) mod private {
    use super::*;

    /// A trait that allows getting an [`Encoder`] implementation for a [`DataType`]
    /// with the corresponding [`ParquetValueType`]. This is necessary to support
    /// [`Encoder`] implementations that may not be applicable for all [`DataType`]
    /// and by extension all [`ParquetValueType`], such as ALP, which encodes only
    /// floating-point columns.
    ///
    /// [`ParquetValueType`]: crate::data_type::private::ParquetValueType
    pub trait GetEncoder {
        #[expect(
            private_interfaces,
            reason = "this trait is not nameable outside the crate"
        )]
        fn get_encoder<T: DataType<T = Self>>(
            descr: &ColumnDescPtr,
            encoding: Encoding,
            options: Option<&ResolvedColumnProperties>,
        ) -> Result<Box<dyn Encoder<T>>> {
            get_encoder_default(descr, encoding, options)
        }
    }

    fn get_encoder_default<T: DataType>(
        descr: &ColumnDescPtr,
        encoding: Encoding,
        options: Option<&ResolvedColumnProperties>,
    ) -> Result<Box<dyn Encoder<T>>> {
        let encoder: Box<dyn Encoder<T>> = match encoding {
            Encoding::PLAIN => Box::new(PlainEncoder::new()),
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                return Err(general_err!(
                    "Cannot initialize this encoding through this function"
                ));
            }
            Encoding::RLE => match T::get_physical_type() {
                Type::BOOLEAN => Box::new(RleValueEncoder::new()),
                physical_type => return Err(unsupported_column_encoding(encoding, physical_type)),
            },
            Encoding::DELTA_BINARY_PACKED => match T::get_physical_type() {
                Type::INT32 | Type::INT64 => Box::new(
                    match options.and_then(|props| props.delta_binary_packed_encoder_options) {
                        Some(options) => DeltaBitPackEncoder::new_with_options(options),
                        None => DeltaBitPackEncoder::new(),
                    },
                ),
                physical_type => return Err(unsupported_column_encoding(encoding, physical_type)),
            },
            Encoding::DELTA_LENGTH_BYTE_ARRAY => match T::get_physical_type() {
                Type::BYTE_ARRAY => Box::new(
                    match options.and_then(|props| props.delta_binary_packed_encoder_options) {
                        Some(options) => DeltaLengthByteArrayEncoder::new_with_options(options),
                        None => DeltaLengthByteArrayEncoder::new(),
                    },
                ),
                physical_type => return Err(unsupported_column_encoding(encoding, physical_type)),
            },
            Encoding::DELTA_BYTE_ARRAY => match T::get_physical_type() {
                Type::BYTE_ARRAY | Type::FIXED_LEN_BYTE_ARRAY => Box::new(
                    match options.and_then(|props| props.delta_binary_packed_encoder_options) {
                        Some(options) => DeltaByteArrayEncoder::new_with_options(options),
                        None => DeltaByteArrayEncoder::new(),
                    },
                ),
                physical_type => return Err(unsupported_column_encoding(encoding, physical_type)),
            },
            Encoding::BYTE_STREAM_SPLIT => match T::get_physical_type() {
                Type::FIXED_LEN_BYTE_ARRAY => Box::new(VariableWidthByteStreamSplitEncoder::new(
                    descr.type_length(),
                )),
                Type::INT32 | Type::INT64 | Type::FLOAT | Type::DOUBLE => {
                    Box::new(ByteStreamSplitEncoder::new())
                }
                physical_type => return Err(unsupported_column_encoding(encoding, physical_type)),
            },
            Encoding::ALP => {
                return Err(general_err!(
                    "Encoding {} only supports FLOAT and DOUBLE, got {}",
                    encoding,
                    T::get_physical_type()
                ));
            }
            Encoding::PFOR => {
                return Err(general_err!(
                    "Encoding {} only supports INT32 and INT64, got {}",
                    encoding,
                    T::get_physical_type()
                ));
            }
            #[expect(deprecated, reason = "BIT_PACKED is the encoding we reject here")]
            e @ Encoding::BIT_PACKED => return Err(nyi_err!("Encoding {} is not supported", e)),
        };
        Ok(encoder)
    }

    impl GetEncoder for bool {}
    impl GetEncoder for i32 {
        #[expect(
            private_interfaces,
            reason = "this trait is not nameable outside the crate"
        )]
        fn get_encoder<T: DataType<T = Self>>(
            descr: &ColumnDescPtr,
            encoding: Encoding,
            options: Option<&ResolvedColumnProperties>,
        ) -> Result<Box<dyn Encoder<T>>> {
            match encoding {
                Encoding::PFOR => Ok(Box::new(PforEncoder::new())),
                _ => get_encoder_default(descr, encoding, options),
            }
        }
    }

    impl GetEncoder for i64 {
        #[expect(
            private_interfaces,
            reason = "this trait is not nameable outside the crate"
        )]
        fn get_encoder<T: DataType<T = Self>>(
            descr: &ColumnDescPtr,
            encoding: Encoding,
            options: Option<&ResolvedColumnProperties>,
        ) -> Result<Box<dyn Encoder<T>>> {
            match encoding {
                Encoding::PFOR => Ok(Box::new(PforEncoder::new())),
                _ => get_encoder_default(descr, encoding, options),
            }
        }
    }
    impl GetEncoder for Int96 {}
    impl GetEncoder for ByteArray {}
    impl GetEncoder for FixedLenByteArray {}

    impl<F: AlpFloat> GetEncoder for F {
        #[expect(
            private_interfaces,
            reason = "this trait is not nameable outside the crate"
        )]
        fn get_encoder<T: DataType<T = Self>>(
            descr: &ColumnDescPtr,
            encoding: Encoding,
            options: Option<&ResolvedColumnProperties>,
        ) -> Result<Box<dyn Encoder<T>>> {
            match encoding {
                Encoding::ALP => Ok(Box::new(AlpEncoder::new_with_options(
                    options
                        .and_then(|props| props.alp_encoder_options)
                        .unwrap_or_default(),
                ))),
                _ => get_encoder_default(descr, encoding, options),
            }
        }
    }
}

fn unsupported_column_encoding(encoding: Encoding, physical_type: Type) -> ParquetError {
    nyi_err!(
        "Encoding {} is not supported for physical type {:?}",
        encoding,
        physical_type
    )
}

// ----------------------------------------------------------------------
// Plain encoding

/// Plain encoding that supports all types.
/// Values are encoded back to back.
/// The plain encoding is used whenever a more efficient encoding can not be used.
/// It stores the data in the following format:
/// - BOOLEAN - 1 bit per value, 0 is false; 1 is true.
/// - INT32 - 4 bytes per value, stored as little-endian.
/// - INT64 - 8 bytes per value, stored as little-endian.
/// - FLOAT - 4 bytes per value, stored as IEEE little-endian.
/// - DOUBLE - 8 bytes per value, stored as IEEE little-endian.
/// - BYTE_ARRAY - 4 byte length stored as little endian, followed by bytes.
/// - FIXED_LEN_BYTE_ARRAY - just the bytes are stored.
pub struct PlainEncoder<T: DataType> {
    buffer: Vec<u8>,
    bit_writer: BitWriter,
    _phantom: PhantomData<T>,
}

impl<T: DataType> Default for PlainEncoder<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: DataType> PlainEncoder<T> {
    /// Creates new plain encoder.
    pub fn new() -> Self {
        Self {
            buffer: vec![],
            bit_writer: BitWriter::new(256),
            _phantom: PhantomData,
        }
    }
}

impl<T: DataType> Encoder<T> for PlainEncoder<T> {
    // Performance Note:
    // As far as can be seen these functions are rarely called and as such we can hint to the
    // compiler that they dont need to be folded into hot locations in the final output.
    #[cold]
    fn encoding(&self) -> Encoding {
        Encoding::PLAIN
    }

    fn estimated_data_encoded_size(&self) -> usize {
        self.buffer.len() + self.bit_writer.bytes_written()
    }

    #[inline]
    fn flush_buffer(&mut self) -> Result<Bytes> {
        self.buffer
            .extend_from_slice(self.bit_writer.flush_buffer());
        self.bit_writer.clear();
        Ok(std::mem::take(&mut self.buffer).into())
    }

    #[inline]
    fn put(&mut self, values: &[T::T]) -> Result<()> {
        T::T::encode(values, &mut self.buffer, &mut self.bit_writer)?;
        Ok(())
    }

    /// Return the estimated memory size of this encoder.
    fn estimated_memory_size(&self) -> usize {
        self.buffer.capacity() * std::mem::size_of::<u8>() + self.bit_writer.estimated_memory_size()
    }
}

// ----------------------------------------------------------------------
// RLE encoding

const DEFAULT_RLE_BUFFER_LEN: usize = 1024;

/// RLE/Bit-Packing hybrid encoding for values.
/// Currently is used only for data pages v2 and supports boolean types.
pub struct RleValueEncoder<T: DataType> {
    // Buffer with raw values that we collect,
    // when flushing buffer they are encoded using RLE encoder
    encoder: Option<RleEncoder>,
    _phantom: PhantomData<T>,
}

impl<T: DataType> Default for RleValueEncoder<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: DataType> RleValueEncoder<T> {
    /// Creates new rle value encoder.
    pub fn new() -> Self {
        Self {
            encoder: None,
            _phantom: PhantomData,
        }
    }
}

impl<T: DataType> Encoder<T> for RleValueEncoder<T> {
    #[inline]
    fn put(&mut self, values: &[T::T]) -> Result<()> {
        ensure_phys_ty!(Type::BOOLEAN, "RleValueEncoder only supports BoolType");

        let rle_encoder = self.encoder.get_or_insert_with(|| {
            let mut buffer = Vec::with_capacity(DEFAULT_RLE_BUFFER_LEN);
            // Reserve space for length
            buffer.extend_from_slice(&[0; 4]);
            RleEncoder::new_from_buf(1, buffer)
        });

        let mut buf = [0_u64; 64];
        for chunk in values.chunks(buf.len()) {
            let buf = &mut buf[..chunk.len()];
            for (b, value) in buf.iter_mut().zip(chunk) {
                *b = value.as_u64()?;
            }
            rle_encoder.put_batch(buf);
        }
        Ok(())
    }

    // Performance Note:
    // As far as can be seen these functions are rarely called and as such we can hint to the
    // compiler that they dont need to be folded into hot locations in the final output.
    #[cold]
    fn encoding(&self) -> Encoding {
        Encoding::RLE
    }

    #[inline]
    fn estimated_data_encoded_size(&self) -> usize {
        match self.encoder {
            Some(ref enc) => enc.len(),
            None => 0,
        }
    }

    #[inline]
    fn flush_buffer(&mut self) -> Result<Bytes> {
        ensure_phys_ty!(Type::BOOLEAN, "RleValueEncoder only supports BoolType");
        let rle_encoder = self
            .encoder
            .take()
            .expect("RLE value encoder is not initialized");

        // Flush all encoder buffers and raw values
        let mut buf = rle_encoder.consume();
        assert!(buf.len() >= 4, "should have had padding inserted");

        // Note that buf does not have any offset, all data is encoded bytes
        let len = (buf.len() - 4) as i32;
        buf[..4].copy_from_slice(&len.to_le_bytes());

        Ok(buf.into())
    }

    /// return the estimated memory size of this encoder.
    fn estimated_memory_size(&self) -> usize {
        self.encoder
            .as_ref()
            .map_or(0, |enc| enc.estimated_memory_size())
    }
}

// ----------------------------------------------------------------------
// DELTA_BINARY_PACKED encoding

const MAX_PAGE_HEADER_WRITER_SIZE: usize = 32;
const DEFAULT_NUM_MINI_BLOCKS: usize = 4;

/// Controls the block layout emitted by [`DeltaBitPackEncoder`] and the integer sub-encoders used
/// by [`DeltaLengthByteArrayEncoder`] and [`DeltaByteArrayEncoder`].
///
/// In the [Parquet DELTA_BINARY_PACKED encoding], each block records a minimum delta and each mini
/// block records its own bit width. The defaults use 128 values per block and 4 mini blocks for
/// `INT32`, and 256 values per block and 4 mini blocks for `INT64`.
///
/// Smaller blocks or mini blocks can reduce encoded size for bursty data, where the required bit
/// width changes over short ranges, and for short pages that would otherwise need more padding.
/// They also add more minimum-delta and bit-width metadata. Larger blocks or mini blocks can reduce
/// that metadata and block-processing overhead for long inputs with stable delta distributions,
/// improving compression or throughput, but an outlier then affects more values and the encoder
/// uses a larger scratch buffer. Benchmark representative data before changing the defaults.
///
/// The format requires block sizes to be multiples of 128 and mini block sizes to be multiples
/// of 32.
///
/// [Parquet DELTA_BINARY_PACKED encoding]: https://github.com/apache/parquet-format/blob/master/Encodings.md#delta-encoding-delta_binary_packed--5
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeltaBinaryPackedEncoderOptions {
    block_size: usize,
    mini_blocks_per_block: usize,
}

impl DeltaBinaryPackedEncoderOptions {
    /// Creates validated delta binary packed encoder options.
    pub fn try_new(block_size: usize, mini_blocks_per_block: usize) -> Result<Self> {
        if block_size == 0 || !block_size.is_multiple_of(128) {
            return Err(general_err!(
                "delta binary packed block size must be a positive multiple of 128, got {block_size}"
            ));
        }
        if mini_blocks_per_block == 0 || !block_size.is_multiple_of(mini_blocks_per_block) {
            return Err(general_err!(
                "delta binary packed mini block count must be a positive divisor of the block size, got {mini_blocks_per_block} for block size {block_size}"
            ));
        }

        let mini_block_size = block_size / mini_blocks_per_block;
        if !mini_block_size.is_multiple_of(32) {
            return Err(general_err!(
                "delta binary packed mini block size must be a multiple of 32, got {mini_block_size}"
            ));
        }

        Ok(Self {
            block_size,
            mini_blocks_per_block,
        })
    }

    /// Returns the number of values in each block.
    pub fn block_size(&self) -> usize {
        self.block_size
    }

    /// Returns the number of mini blocks in each block.
    pub fn mini_blocks_per_block(&self) -> usize {
        self.mini_blocks_per_block
    }
}

/// Options for the [Parquet ALP encoding].
///
/// ALP divides a column chunk into fixed-size vectors and picks encoding parameters for
/// each one. A larger vector amortises the per-vector parameters over more values, while a
/// smaller one lets those parameters track local changes in the data more closely.
/// Benchmark representative data before changing the default.
///
/// The format permits a `log_vector_size` of 3 to 15 inclusive. The default is 10, the
/// 1024-value vector recommended by the spec and used by the ALP paper.
///
/// [Parquet ALP encoding]: https://github.com/apache/parquet-format/blob/master/Encodings.md
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AlpEncoderOptions {
    log_vector_size: u8,
}

impl AlpEncoderOptions {
    /// Creates validated ALP encoder options.
    pub fn try_new(log_vector_size: u8) -> Result<Self> {
        if !(ALP_MIN_LOG_VECTOR_SIZE..=ALP_MAX_LOG_VECTOR_SIZE).contains(&log_vector_size) {
            return Err(general_err!(
                "ALP log_vector_size must be between {} and {}, got {log_vector_size}",
                ALP_MIN_LOG_VECTOR_SIZE,
                ALP_MAX_LOG_VECTOR_SIZE
            ));
        }
        Ok(Self { log_vector_size })
    }

    /// Returns the base-2 logarithm of the number of values in each vector.
    pub fn log_vector_size(&self) -> u8 {
        self.log_vector_size
    }

    /// Returns the number of values in each vector.
    pub(crate) fn vector_size(&self) -> usize {
        1usize << self.log_vector_size
    }
}

impl Default for AlpEncoderOptions {
    fn default() -> Self {
        Self {
            log_vector_size: ALP_DEFAULT_LOG_VECTOR_SIZE,
        }
    }
}

/// Delta bit packed encoder.
/// Consists of a header followed by blocks of delta encoded values binary packed.
///
/// Delta-binary-packing:
/// ```shell
///   [page-header] [block 1], [block 2], ... [block N]
/// ```
///
/// Each page header consists of:
/// ```shell
///   [block size] [number of miniblocks in a block] [total value count] [first value]
/// ```
///
/// Each block consists of:
/// ```shell
///   [min delta] [list of bitwidths of miniblocks] [miniblocks]
/// ```
///
/// Current implementation writes values in `put` method, multiple calls to `put` to
/// existing block or start new block if block size is exceeded. Calling `flush_buffer`
/// writes out all data and resets internal state, including page header.
///
/// Supports only INT32 and INT64.
pub struct DeltaBitPackEncoder<T: DataType> {
    page_header_writer: BitWriter,
    bit_writer: BitWriter,
    total_values: usize,
    first_value: i64,
    current_value: i64,
    block_size: usize,
    mini_block_size: usize,
    num_mini_blocks: usize,
    values_in_block: usize,
    deltas: Vec<i64>,
    _phantom: PhantomData<T>,
}

impl<T: DataType> Default for DeltaBitPackEncoder<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: DataType> DeltaBitPackEncoder<T> {
    /// Creates new delta bit packed encoder.
    pub fn new() -> Self {
        Self::assert_supported_type();

        // Size miniblocks so that they can be efficiently decoded
        let mini_block_size = match T::T::PHYSICAL_TYPE {
            Type::INT32 => 32,
            Type::INT64 => 64,
            _ => unreachable!(),
        };

        let num_mini_blocks = DEFAULT_NUM_MINI_BLOCKS;
        let block_size = mini_block_size * num_mini_blocks;
        assert_eq!(block_size % 128, 0);

        Self::new_with_layout(block_size, num_mini_blocks)
    }

    fn new_with_layout(block_size: usize, num_mini_blocks: usize) -> Self {
        DeltaBitPackEncoder {
            page_header_writer: BitWriter::new(MAX_PAGE_HEADER_WRITER_SIZE),
            // Don't pre-allocate: encoders are often created eagerly (e.g. as a
            // byte array fallback encoder) and may never be used. The buffer
            // grows on demand and retains its capacity across pages.
            bit_writer: BitWriter::new(0),
            total_values: 0,
            first_value: 0,
            current_value: 0, // current value to keep adding deltas
            block_size,       // can write fewer values than block size for last block
            mini_block_size: block_size / num_mini_blocks,
            num_mini_blocks,
            values_in_block: 0, // will be at most block_size
            deltas: vec![0; block_size],
            _phantom: PhantomData,
        }
    }

    /// Creates a delta bit packed encoder with a custom block layout.
    pub fn new_with_options(options: DeltaBinaryPackedEncoderOptions) -> Self {
        Self::assert_supported_type();

        let block_size = options.block_size();
        let num_mini_blocks = options.mini_blocks_per_block();
        Self::new_with_layout(block_size, num_mini_blocks)
    }

    /// Writes page header for blocks, this method is invoked when we are done encoding
    /// values. It is also okay to encode when no values have been provided
    fn write_page_header(&mut self) {
        // We ignore the result of each 'put' operation, because
        // MAX_PAGE_HEADER_WRITER_SIZE is chosen to fit all header values and
        // guarantees that writes will not fail.

        // Write the size of each block
        self.page_header_writer.put_vlq_int(self.block_size as u64);
        // Write the number of mini blocks
        self.page_header_writer
            .put_vlq_int(self.num_mini_blocks as u64);
        // Write the number of all values (including non-encoded first value)
        self.page_header_writer
            .put_vlq_int(self.total_values as u64);
        // Write first value
        self.page_header_writer.put_zigzag_vlq_int(self.first_value);
    }

    // Write current delta buffer (<= 'block size' values) into bit writer
    #[inline(never)]
    fn flush_block_values(&mut self) -> Result<()> {
        if self.values_in_block == 0 {
            return Ok(());
        }

        let mut min_delta = i64::MAX;
        assert!(self.values_in_block <= self.deltas.len());
        for &delta in self.deltas.iter().take(self.values_in_block) {
            min_delta = cmp::min(min_delta, delta);
        }

        // Write min delta
        self.bit_writer.put_zigzag_vlq_int(min_delta);

        // Slice to store bit width for each mini block
        let offset = self.bit_writer.skip(self.num_mini_blocks);

        for i in 0..self.num_mini_blocks {
            // Find how many values we need to encode - either block size or whatever
            // values left
            let n = cmp::min(self.mini_block_size, self.values_in_block);
            if n == 0 {
                // Decoders should be agnostic to the padding value, we therefore use 0xFF
                // when running tests. However, not all implementations may handle this correctly
                // so pad with 0 when not running tests
                let pad_value = cfg!(test).then(|| 0xFF).unwrap_or(0);
                for j in i..self.num_mini_blocks {
                    self.bit_writer.write_at(offset + j, pad_value);
                }
                break;
            }

            // Compute the max delta in current mini block
            let mut max_delta = i64::MIN;
            for j in 0..n {
                max_delta = cmp::max(max_delta, self.deltas[i * self.mini_block_size + j]);
            }

            // Compute bit width to store (max_delta - min_delta)
            let bit_width = num_required_bits(self.subtract_u64(max_delta, min_delta)) as usize;
            self.bit_writer.write_at(offset + i, bit_width as u8);

            // Encode values in current mini block using min_delta and bit_width. This
            // mini block's deltas are not read again, so they can be rewritten in place
            // with the values to pack
            let start = i * self.mini_block_size;
            for j in start..start + n {
                self.deltas[j] = self.subtract_u64(self.deltas[j], min_delta) as i64;
            }
            self.bit_writer
                .put_batch(&self.deltas[start..start + n], bit_width);

            // Pad the last block (n < mini_block_size)
            for _ in n..self.mini_block_size {
                self.bit_writer.put_value(0, bit_width);
            }

            self.values_in_block -= n;
        }

        assert_eq!(
            self.values_in_block, 0,
            "Expected 0 values in block, found {}",
            self.values_in_block
        );
        Ok(())
    }
}

// Implementation is shared between Int32Type and Int64Type,
// see `DeltaBitPackEncoderConversion` below for specifics.
impl<T: DataType> Encoder<T> for DeltaBitPackEncoder<T> {
    fn put(&mut self, values: &[T::T]) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }

        // Define values to encode, initialize state
        let mut idx = if self.total_values == 0 {
            self.first_value = self.as_i64(values, 0);
            self.current_value = self.first_value;
            1
        } else {
            0
        };
        // Add all values (including first value)
        self.total_values += values.len();

        // Write block
        while idx < values.len() {
            let value = self.as_i64(values, idx);
            self.deltas[self.values_in_block] = self.subtract(value, self.current_value);
            self.current_value = value;
            idx += 1;
            self.values_in_block += 1;
            if self.values_in_block == self.block_size {
                self.flush_block_values()?;
            }
        }
        Ok(())
    }

    // Performance Note:
    // As far as can be seen these functions are rarely called and as such we can hint to the
    // compiler that they dont need to be folded into hot locations in the final output.
    #[cold]
    fn encoding(&self) -> Encoding {
        Encoding::DELTA_BINARY_PACKED
    }

    fn estimated_data_encoded_size(&self) -> usize {
        self.bit_writer.bytes_written()
    }

    fn flush_buffer(&mut self) -> Result<Bytes> {
        // Write remaining values
        self.flush_block_values()?;
        // Write page header with total values
        self.write_page_header();

        let mut buffer = Vec::new();
        buffer.extend_from_slice(self.page_header_writer.flush_buffer());
        buffer.extend_from_slice(self.bit_writer.flush_buffer());

        // Reset state
        self.page_header_writer.clear();
        self.bit_writer.clear();
        self.total_values = 0;
        self.first_value = 0;
        self.current_value = 0;
        self.values_in_block = 0;

        Ok(buffer.into())
    }

    /// return the estimated memory size of this encoder.
    fn estimated_memory_size(&self) -> usize {
        self.page_header_writer.estimated_memory_size()
            + self.bit_writer.estimated_memory_size()
            + self.deltas.capacity() * std::mem::size_of::<i64>()
            + std::mem::size_of::<Self>()
    }
}

/// Helper trait to define specific conversions and subtractions when computing deltas
trait DeltaBitPackEncoderConversion<T: DataType> {
    // Method should panic if type is not supported, otherwise no-op
    fn assert_supported_type();

    fn as_i64(&self, values: &[T::T], index: usize) -> i64;

    fn subtract(&self, left: i64, right: i64) -> i64;

    fn subtract_u64(&self, left: i64, right: i64) -> u64;
}

const DELTA_BIT_PACK_TYPE_ERROR: &str =
    "DeltaBitPackDecoder only supports Int32Type, UInt32Type, Int64Type, and UInt64Type";

impl<T: DataType> DeltaBitPackEncoderConversion<T> for DeltaBitPackEncoder<T> {
    #[inline]
    fn assert_supported_type() {
        ensure_phys_ty!(Type::INT32 | Type::INT64, "{}", DELTA_BIT_PACK_TYPE_ERROR);
    }

    #[inline]
    fn as_i64(&self, values: &[T::T], index: usize) -> i64 {
        values[index].as_i64().expect(DELTA_BIT_PACK_TYPE_ERROR)
    }

    #[inline]
    fn subtract(&self, left: i64, right: i64) -> i64 {
        // It is okay for values to overflow, wrapping_sub wrapping around at the boundary
        match T::get_physical_type() {
            Type::INT32 => (left as i32).wrapping_sub(right as i32) as i64,
            Type::INT64 => left.wrapping_sub(right),
            _ => panic!("{}", DELTA_BIT_PACK_TYPE_ERROR),
        }
    }

    #[inline]
    fn subtract_u64(&self, left: i64, right: i64) -> u64 {
        match T::get_physical_type() {
            // Conversion of i32 -> u32 -> u64 is to avoid non-zero left most bytes in int repr
            Type::INT32 => (left as i32).wrapping_sub(right as i32) as u32 as u64,
            Type::INT64 => left.wrapping_sub(right) as u64,
            _ => panic!("{}", DELTA_BIT_PACK_TYPE_ERROR),
        }
    }
}

// ----------------------------------------------------------------------
// DELTA_LENGTH_BYTE_ARRAY encoding

/// Encoding for byte arrays to separate the length values and the data.
/// The lengths are encoded using DELTA_BINARY_PACKED encoding, data is
/// stored as raw bytes.
pub struct DeltaLengthByteArrayEncoder<T: DataType> {
    // length encoder
    len_encoder: DeltaBitPackEncoder<Int32Type>,
    // byte array data
    data: Vec<ByteArray>,
    // data size in bytes of encoded values
    encoded_size: usize,
    _phantom: PhantomData<T>,
}

impl<T: DataType> Default for DeltaLengthByteArrayEncoder<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: DataType> DeltaLengthByteArrayEncoder<T> {
    /// Creates new delta length byte array encoder.
    pub fn new() -> Self {
        Self {
            len_encoder: DeltaBitPackEncoder::new(),
            data: vec![],
            encoded_size: 0,
            _phantom: PhantomData,
        }
    }

    /// Creates a delta length byte array encoder with a custom layout for its length encoder.
    pub fn new_with_options(options: DeltaBinaryPackedEncoderOptions) -> Self {
        Self {
            len_encoder: DeltaBitPackEncoder::new_with_options(options),
            data: vec![],
            encoded_size: 0,
            _phantom: PhantomData,
        }
    }
}

impl<T: DataType> Encoder<T> for DeltaLengthByteArrayEncoder<T> {
    fn put(&mut self, values: &[T::T]) -> Result<()> {
        ensure_phys_ty!(
            Type::BYTE_ARRAY | Type::FIXED_LEN_BYTE_ARRAY,
            "DeltaLengthByteArrayEncoder only supports ByteArrayType"
        );

        let val_it = || {
            values
                .iter()
                .map(|x| x.as_any().downcast_ref::<ByteArray>().unwrap())
        };

        let lengths: Vec<i32> = val_it().map(|byte_array| byte_array.len() as i32).collect();
        self.len_encoder.put(&lengths)?;
        for byte_array in val_it() {
            self.encoded_size += byte_array.len();
            self.data.push(byte_array.clone());
        }

        Ok(())
    }

    // Performance Note:
    // As far as can be seen these functions are rarely called and as such we can hint to the
    // compiler that they dont need to be folded into hot locations in the final output.
    #[cold]
    fn encoding(&self) -> Encoding {
        Encoding::DELTA_LENGTH_BYTE_ARRAY
    }

    fn estimated_data_encoded_size(&self) -> usize {
        self.len_encoder.estimated_data_encoded_size() + self.encoded_size
    }

    fn flush_buffer(&mut self) -> Result<Bytes> {
        ensure_phys_ty!(
            Type::BYTE_ARRAY | Type::FIXED_LEN_BYTE_ARRAY,
            "DeltaLengthByteArrayEncoder only supports ByteArrayType"
        );

        let mut total_bytes = vec![];
        let lengths = self.len_encoder.flush_buffer()?;
        total_bytes.extend_from_slice(&lengths);
        self.data.iter().for_each(|byte_array| {
            total_bytes.extend_from_slice(byte_array.data());
        });
        self.data.clear();
        self.encoded_size = 0;

        Ok(total_bytes.into())
    }

    /// return the estimated memory size of this encoder.
    fn estimated_memory_size(&self) -> usize {
        self.len_encoder.estimated_memory_size() + self.data.len() + std::mem::size_of::<Self>()
    }
}

// ----------------------------------------------------------------------
// DELTA_BYTE_ARRAY encoding

/// Encoding for byte arrays, prefix lengths are encoded using DELTA_BINARY_PACKED
/// encoding, followed by suffixes with DELTA_LENGTH_BYTE_ARRAY encoding.
pub struct DeltaByteArrayEncoder<T: DataType> {
    prefix_len_encoder: DeltaBitPackEncoder<Int32Type>,
    suffix_writer: DeltaLengthByteArrayEncoder<ByteArrayType>,
    previous: Vec<u8>,
    _phantom: PhantomData<T>,
}

impl<T: DataType> Default for DeltaByteArrayEncoder<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: DataType> DeltaByteArrayEncoder<T> {
    /// Creates new delta byte array encoder.
    pub fn new() -> Self {
        Self {
            prefix_len_encoder: DeltaBitPackEncoder::new(),
            suffix_writer: DeltaLengthByteArrayEncoder::new(),
            previous: vec![],
            _phantom: PhantomData,
        }
    }

    /// Creates a delta byte array encoder with a custom layout for its prefix and suffix length
    /// encoders.
    pub fn new_with_options(options: DeltaBinaryPackedEncoderOptions) -> Self {
        Self {
            prefix_len_encoder: DeltaBitPackEncoder::new_with_options(options),
            suffix_writer: DeltaLengthByteArrayEncoder::new_with_options(options),
            previous: vec![],
            _phantom: PhantomData,
        }
    }
}

impl<T: DataType> Encoder<T> for DeltaByteArrayEncoder<T> {
    fn put(&mut self, values: &[T::T]) -> Result<()> {
        let mut prefix_lengths: Vec<i32> = vec![];
        let mut suffixes: Vec<ByteArray> = vec![];

        let values = values
            .iter()
            .map(|x| x.as_any())
            .map(|x| match T::get_physical_type() {
                Type::BYTE_ARRAY => x.downcast_ref::<ByteArray>().unwrap(),
                Type::FIXED_LEN_BYTE_ARRAY => x.downcast_ref::<FixedLenByteArray>().unwrap(),
                _ => panic!(
                    "DeltaByteArrayEncoder only supports ByteArrayType and FixedLenByteArrayType"
                ),
            });

        for byte_array in values {
            let current = byte_array.data();
            // Number of leading bytes shared with the previous value
            let match_len = common_prefix_length(&self.previous, current);
            prefix_lengths.push(match_len as i32);
            suffixes.push(byte_array.slice(match_len, byte_array.len() - match_len));
            // Update previous for the next prefix
            self.previous.clear();
            self.previous.extend_from_slice(current);
        }
        self.prefix_len_encoder.put(&prefix_lengths)?;
        self.suffix_writer.put(&suffixes)?;

        Ok(())
    }

    // Performance Note:
    // As far as can be seen these functions are rarely called and as such we can hint to the
    // compiler that they dont need to be folded into hot locations in the final output.
    #[cold]
    fn encoding(&self) -> Encoding {
        Encoding::DELTA_BYTE_ARRAY
    }

    fn estimated_data_encoded_size(&self) -> usize {
        self.prefix_len_encoder.estimated_data_encoded_size()
            + self.suffix_writer.estimated_data_encoded_size()
    }

    fn flush_buffer(&mut self) -> Result<Bytes> {
        match T::get_physical_type() {
            Type::BYTE_ARRAY | Type::FIXED_LEN_BYTE_ARRAY => {
                // TODO: investigate if we can merge lengths and suffixes
                // without copying data into new vector.
                let mut total_bytes = vec![];
                // Insert lengths ...
                let lengths = self.prefix_len_encoder.flush_buffer()?;
                total_bytes.extend_from_slice(&lengths);
                // ... followed by suffixes
                let suffixes = self.suffix_writer.flush_buffer()?;
                total_bytes.extend_from_slice(&suffixes);

                self.previous.clear();
                Ok(total_bytes.into())
            }
            _ => panic!(
                "DeltaByteArrayEncoder only supports ByteArrayType and FixedLenByteArrayType"
            ),
        }
    }

    /// return the estimated memory size of this encoder.
    fn estimated_memory_size(&self) -> usize {
        self.prefix_len_encoder.estimated_memory_size()
            + self.suffix_writer.estimated_memory_size()
            + (self.previous.capacity() * std::mem::size_of::<u8>())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use crate::encodings::decoding::{Decoder, DictDecoder, PlainDecoder, get_decoder};
    use crate::file::properties::{WriterProperties, WriterVersion};
    use crate::file::writer::SerializedFileWriter;
    use crate::schema::types::{ColumnDescPtr, ColumnDescriptor, ColumnPath, Type as SchemaType};
    use crate::util::bit_util;
    use crate::util::test_common::rand_gen::{RandGen, random_bytes};
    use std::panic::{AssertUnwindSafe, catch_unwind};

    const TEST_SET_SIZE: usize = 1024;

    #[test]
    fn test_delta_binary_packed_encoder_options() {
        let options = DeltaBinaryPackedEncoderOptions::try_new(256, 4).unwrap();
        assert_eq!(options.block_size(), 256);
        assert_eq!(options.mini_blocks_per_block(), 4);

        let encoder = DeltaBitPackEncoder::<Int32Type>::new_with_options(options);
        assert_eq!(encoder.block_size, 256);
        assert_eq!(encoder.mini_block_size, 64);
        assert_eq!(encoder.num_mini_blocks, 4);

        let props = WriterProperties::builder()
            .set_delta_binary_packed_encoder_options(options)
            .build();
        let column_props = props.resolve_column_properties(&ColumnPath::new(vec![]));
        let desc = create_test_col_desc_ptr(-1, Type::INT32);
        let mut encoder = get_encoder_with_properties::<Int32Type>(
            Encoding::DELTA_BINARY_PACKED,
            &desc,
            &column_props,
        )
        .unwrap();
        let input: Vec<i32> = (0..600).map(|value| value * value).collect();
        encoder.put(&input).unwrap();
        let encoded = encoder.flush_buffer().unwrap();
        let mut header = bit_util::BitReader::new(encoded.clone());
        assert_eq!(header.get_vlq_int().unwrap(), Some(256));
        assert_eq!(header.get_vlq_int().unwrap(), Some(4));

        let mut decoder = create_test_decoder::<Int32Type>(-1, Encoding::DELTA_BINARY_PACKED);
        decoder.set_data(encoded, input.len()).unwrap();
        let mut output = vec![0; input.len()];
        assert_eq!(decoder.get(&mut output).unwrap(), input.len());
        assert_eq!(output, input);

        let encoder = DeltaLengthByteArrayEncoder::<ByteArrayType>::new_with_options(options);
        assert_eq!(encoder.len_encoder.block_size, 256);
        let encoder = DeltaByteArrayEncoder::<ByteArrayType>::new_with_options(options);
        assert_eq!(encoder.prefix_len_encoder.block_size, 256);
        assert_eq!(encoder.suffix_writer.len_encoder.block_size, 256);

        let input: Vec<ByteArray> = (0..600)
            .map(|value| ByteArray::from(format!("prefix-{value:04}-suffix").into_bytes()))
            .collect();
        let desc = create_test_col_desc_ptr(-1, Type::BYTE_ARRAY);
        for encoding in [
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
            Encoding::DELTA_BYTE_ARRAY,
        ] {
            let mut encoder =
                get_encoder_with_properties::<ByteArrayType>(encoding, &desc, &column_props)
                    .unwrap();
            encoder.put(&input).unwrap();
            let encoded = encoder.flush_buffer().unwrap();
            let mut header = bit_util::BitReader::new(encoded.clone());
            assert_eq!(header.get_vlq_int().unwrap(), Some(256));
            assert_eq!(header.get_vlq_int().unwrap(), Some(4));

            let mut decoder = create_test_decoder::<ByteArrayType>(-1, encoding);
            decoder.set_data(encoded, input.len()).unwrap();
            let mut output = vec![ByteArray::default(); input.len()];
            assert_eq!(decoder.get(&mut output).unwrap(), input.len());
            assert_eq!(output, input);
        }
    }

    #[test]
    fn test_delta_binary_packed_encoder_options_validation() {
        for (block_size, mini_blocks_per_block, message) in [
            (0, 4, "positive multiple of 128"),
            (127, 4, "positive multiple of 128"),
            (128, 0, "positive divisor"),
            (128, 3, "positive divisor"),
            (256, 16, "must be a multiple of 32"),
        ] {
            let error = DeltaBinaryPackedEncoderOptions::try_new(block_size, mini_blocks_per_block)
                .unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
    }

    #[test]
    fn test_alp_encoder_options_validation() {
        // The format permits log_vector_size 3..=15.
        assert_eq!(AlpEncoderOptions::try_new(3).unwrap().vector_size(), 8);
        assert_eq!(AlpEncoderOptions::try_new(15).unwrap().vector_size(), 32768);
        assert_eq!(AlpEncoderOptions::default().log_vector_size(), 10);

        for bad in [0u8, 2, 16, 64] {
            let err = AlpEncoderOptions::try_new(bad).unwrap_err().to_string();
            assert!(
                err.contains("log_vector_size must be between 3 and 15"),
                "unexpected error for {bad}: {err}"
            );
        }
    }

    #[test]
    fn test_get_encoders_with_properties() {
        fn check<T: DataType>(
            encoding: Encoding,
            values: &[T::T],
            props: &ResolvedColumnProperties,
        ) {
            let desc = create_test_col_desc_ptr(-1, T::get_physical_type());
            let mut default = get_encoder::<T>(encoding, &desc).unwrap();
            let mut resolved = get_encoder_with_properties::<T>(encoding, &desc, props).unwrap();
            default.put(values).unwrap();
            resolved.put(values).unwrap();
            assert_eq!(resolved.encoding(), encoding);
            assert_eq!(
                resolved.flush_buffer().unwrap(),
                default.flush_buffer().unwrap()
            );
        }

        let path = ColumnPath::from("col");
        let props = WriterProperties::builder().build();
        let defaults = props.resolve_column_properties(&path);
        let ints: Vec<i32> = (0..600).map(|value| value * value).collect();
        check::<Int32Type>(Encoding::DELTA_BINARY_PACKED, &ints, &defaults);
        let longs: Vec<i64> = ints.iter().map(|&value| i64::from(value)).collect();
        check::<Int64Type>(Encoding::DELTA_BINARY_PACKED, &longs, &defaults);
        let bytes: Vec<ByteArray> = ints
            .iter()
            .map(|value| ByteArray::from(format!("prefix-{value}").into_bytes()))
            .collect();
        for encoding in [
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
            Encoding::DELTA_BYTE_ARRAY,
        ] {
            check::<ByteArrayType>(encoding, &bytes, &defaults);
        }

        let props = WriterProperties::builder()
            .set_delta_binary_packed_encoder_options(
                DeltaBinaryPackedEncoderOptions::try_new(256, 4).unwrap(),
            )
            .build();
        let custom = props.resolve_column_properties(&path);
        for props in [&defaults, &custom] {
            check::<Int32Type>(Encoding::PLAIN, &ints, props);
            for encoding in [Encoding::PLAIN, Encoding::BYTE_STREAM_SPLIT, Encoding::ALP] {
                check::<FloatType>(encoding, &[1.25, -2.5, 3.75], props);
                check::<DoubleType>(encoding, &[1.25, -2.5, 3.75], props);
            }
        }
    }

    #[test]
    fn test_get_encoders() {
        // supported encodings
        create_and_check_encoder::<Int32Type>(0, Encoding::PLAIN, None);
        create_and_check_encoder::<Int32Type>(0, Encoding::DELTA_BINARY_PACKED, None);
        create_and_check_encoder::<BoolType>(0, Encoding::RLE, None);

        // error when initializing
        create_and_check_encoder::<Int32Type>(
            0,
            Encoding::RLE_DICTIONARY,
            Some(general_err!(
                "Cannot initialize this encoding through this function"
            )),
        );
        create_and_check_encoder::<Int32Type>(
            0,
            Encoding::PLAIN_DICTIONARY,
            Some(general_err!(
                "Cannot initialize this encoding through this function"
            )),
        );
        create_and_check_encoder::<Int32Type>(
            0,
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
            Some(unsupported_column_encoding(
                Encoding::DELTA_LENGTH_BYTE_ARRAY,
                Type::INT32,
            )),
        );
        create_and_check_encoder::<Int32Type>(
            0,
            Encoding::DELTA_BYTE_ARRAY,
            Some(unsupported_column_encoding(
                Encoding::DELTA_BYTE_ARRAY,
                Type::INT32,
            )),
        );
        create_and_check_encoder::<Int32Type>(
            0,
            Encoding::ALP,
            Some(general_err!(
                "Encoding ALP only supports FLOAT and DOUBLE, got INT32"
            )),
        );

        // unsupported
        #[expect(deprecated)]
        create_and_check_encoder::<Int32Type>(
            0,
            Encoding::BIT_PACKED,
            Some(nyi_err!("Encoding BIT_PACKED is not supported")),
        );
    }

    #[test]
    fn column_construction_validates_encoding_fallback_matrix() {
        fn check_encoder<T: DataType>(encoding: Encoding, supported: bool) {
            let error = if supported {
                None
            } else if encoding == Encoding::ALP {
                Some(general_err!(
                    "Encoding ALP only supports FLOAT and DOUBLE, got {}",
                    T::get_physical_type()
                ))
            } else if encoding == Encoding::PFOR {
                Some(general_err!(
                    "Encoding PFOR only supports INT32 and INT64, got {}",
                    T::get_physical_type()
                ))
            } else {
                Some(unsupported_column_encoding(
                    encoding,
                    T::get_physical_type(),
                ))
            };
            create_and_check_encoder::<T>(4, encoding, error);
        }

        let encodings = [
            Encoding::PLAIN,
            Encoding::RLE,
            Encoding::DELTA_BINARY_PACKED,
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
            Encoding::DELTA_BYTE_ARRAY,
            Encoding::BYTE_STREAM_SPLIT,
            Encoding::ALP,
            Encoding::PFOR,
        ];
        for physical in [
            Type::BOOLEAN,
            Type::INT32,
            Type::INT64,
            Type::INT96,
            Type::FLOAT,
            Type::DOUBLE,
            Type::BYTE_ARRAY,
            Type::FIXED_LEN_BYTE_ARRAY,
        ] {
            let valid: &[Encoding] = match physical {
                Type::BOOLEAN => &[Encoding::PLAIN, Encoding::RLE],
                Type::INT32 | Type::INT64 => &[
                    Encoding::PLAIN,
                    Encoding::DELTA_BINARY_PACKED,
                    Encoding::BYTE_STREAM_SPLIT,
                    Encoding::PFOR,
                ],
                Type::INT96 => &[Encoding::PLAIN],
                Type::FLOAT | Type::DOUBLE => {
                    &[Encoding::PLAIN, Encoding::BYTE_STREAM_SPLIT, Encoding::ALP]
                }
                Type::BYTE_ARRAY => &[
                    Encoding::PLAIN,
                    Encoding::DELTA_LENGTH_BYTE_ARRAY,
                    Encoding::DELTA_BYTE_ARRAY,
                ],
                Type::FIXED_LEN_BYTE_ARRAY => &[
                    Encoding::PLAIN,
                    Encoding::DELTA_BYTE_ARRAY,
                    Encoding::BYTE_STREAM_SPLIT,
                ],
            };
            // Check the factory's returned errors directly, independently of the
            // infallible column writer constructor that unwraps those errors.
            for encoding in encodings {
                let supported = valid.contains(&encoding);
                match physical {
                    Type::BOOLEAN => check_encoder::<BoolType>(encoding, supported),
                    Type::INT32 => check_encoder::<Int32Type>(encoding, supported),
                    Type::INT64 => check_encoder::<Int64Type>(encoding, supported),
                    Type::INT96 => check_encoder::<Int96Type>(encoding, supported),
                    Type::FLOAT => check_encoder::<FloatType>(encoding, supported),
                    Type::DOUBLE => check_encoder::<DoubleType>(encoding, supported),
                    Type::BYTE_ARRAY => check_encoder::<ByteArrayType>(encoding, supported),
                    Type::FIXED_LEN_BYTE_ARRAY => {
                        check_encoder::<FixedLenByteArrayType>(encoding, supported)
                    }
                }
            }
            for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
                for dictionary in [false, true] {
                    for encoding in encodings {
                        let field = Arc::new(
                            SchemaType::primitive_type_builder("a", physical)
                                .with_length(4)
                                .build()
                                .unwrap(),
                        );
                        let schema = Arc::new(
                            SchemaType::group_type_builder("schema")
                                .with_fields(vec![field])
                                .build()
                                .unwrap(),
                        );
                        let props = Arc::new(
                            WriterProperties::builder()
                                .set_writer_version(version)
                                .set_dictionary_enabled(dictionary)
                                .set_encoding(encoding)
                                .build(),
                        );
                        let created = catch_unwind(AssertUnwindSafe(|| {
                            let mut writer =
                                SerializedFileWriter::new(Vec::new(), schema, props).unwrap();
                            let mut group = writer.next_row_group().unwrap();
                            group.next_column().unwrap().unwrap();
                        }));
                        assert_eq!(
                            created.is_ok(),
                            valid.contains(&encoding),
                            "{physical:?} {version:?} dictionary={dictionary} {encoding:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_bool() {
        BoolType::test(Encoding::PLAIN, TEST_SET_SIZE, -1);
        BoolType::test(Encoding::PLAIN_DICTIONARY, TEST_SET_SIZE, -1);
        BoolType::test(Encoding::RLE, TEST_SET_SIZE, -1);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_i32() {
        Int32Type::test(Encoding::PLAIN, TEST_SET_SIZE, -1);
        Int32Type::test(Encoding::PLAIN_DICTIONARY, TEST_SET_SIZE, -1);
        Int32Type::test(Encoding::DELTA_BINARY_PACKED, TEST_SET_SIZE, -1);
        Int32Type::test(Encoding::BYTE_STREAM_SPLIT, TEST_SET_SIZE, -1);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_i64() {
        Int64Type::test(Encoding::PLAIN, TEST_SET_SIZE, -1);
        Int64Type::test(Encoding::PLAIN_DICTIONARY, TEST_SET_SIZE, -1);
        Int64Type::test(Encoding::DELTA_BINARY_PACKED, TEST_SET_SIZE, -1);
        Int64Type::test(Encoding::BYTE_STREAM_SPLIT, TEST_SET_SIZE, -1);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_i96() {
        Int96Type::test(Encoding::PLAIN, TEST_SET_SIZE, -1);
        Int96Type::test(Encoding::PLAIN_DICTIONARY, TEST_SET_SIZE, -1);
    }

    #[test]
    fn test_float() {
        FloatType::test(Encoding::PLAIN, TEST_SET_SIZE, -1);
        FloatType::test(Encoding::PLAIN_DICTIONARY, TEST_SET_SIZE, -1);
        FloatType::test(Encoding::BYTE_STREAM_SPLIT, TEST_SET_SIZE, -1);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_double() {
        DoubleType::test(Encoding::PLAIN, TEST_SET_SIZE, -1);
        DoubleType::test(Encoding::PLAIN_DICTIONARY, TEST_SET_SIZE, -1);
        DoubleType::test(Encoding::BYTE_STREAM_SPLIT, TEST_SET_SIZE, -1);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_byte_array() {
        ByteArrayType::test(Encoding::PLAIN, TEST_SET_SIZE, -1);
        ByteArrayType::test(Encoding::PLAIN_DICTIONARY, TEST_SET_SIZE, -1);
        ByteArrayType::test(Encoding::DELTA_LENGTH_BYTE_ARRAY, TEST_SET_SIZE, -1);
        ByteArrayType::test(Encoding::DELTA_BYTE_ARRAY, TEST_SET_SIZE, -1);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_fixed_len_byte_array() {
        FixedLenByteArrayType::test(Encoding::PLAIN, TEST_SET_SIZE, 100);
        FixedLenByteArrayType::test(Encoding::PLAIN_DICTIONARY, TEST_SET_SIZE, 100);
        FixedLenByteArrayType::test(Encoding::DELTA_BYTE_ARRAY, TEST_SET_SIZE, 100);
        FixedLenByteArrayType::test(Encoding::BYTE_STREAM_SPLIT, TEST_SET_SIZE, 100);
    }

    #[test]
    fn test_dict_encoded_size() {
        fn run_test<T: DataType>(type_length: i32, values: &[T::T], expected_size: usize) {
            let mut encoder = create_test_dict_encoder::<T>(type_length);
            assert_eq!(encoder.dict_encoded_size(), 0);
            encoder.put(values).unwrap();
            assert_eq!(encoder.dict_encoded_size(), expected_size);
            // We do not reset encoded size of the dictionary keys after flush_buffer
            encoder.flush_buffer().unwrap();
            assert_eq!(encoder.dict_encoded_size(), expected_size);
        }

        // Only 2 variations of values 1 byte each
        run_test::<BoolType>(-1, &[true, false, true, false, true], 2);
        run_test::<Int32Type>(-1, &[1i32, 2i32, 3i32, 4i32, 5i32], 20);
        run_test::<Int64Type>(-1, &[1i64, 2i64, 3i64, 4i64, 5i64], 40);
        run_test::<FloatType>(-1, &[1f32, 2f32, 3f32, 4f32, 5f32], 20);
        run_test::<DoubleType>(-1, &[1f64, 2f64, 3f64, 4f64, 5f64], 40);
        // Int96: len + reference
        run_test::<Int96Type>(
            -1,
            &[Int96::from(vec![1, 2, 3]), Int96::from(vec![2, 3, 4])],
            24,
        );
        run_test::<ByteArrayType>(-1, &[ByteArray::from("abcd"), ByteArray::from("efj")], 15);
        run_test::<FixedLenByteArrayType>(
            2,
            &[ByteArray::from("ab").into(), ByteArray::from("bc").into()],
            4,
        );
    }

    #[test]
    fn test_estimated_data_encoded_size() {
        fn run_test<T: DataType>(
            encoding: Encoding,
            type_length: i32,
            values: &[T::T],
            initial_size: usize,
            max_size: usize,
            flush_size: usize,
        ) {
            let mut encoder = match encoding {
                Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY => {
                    Box::new(create_test_dict_encoder::<T>(type_length))
                }
                _ => create_test_encoder::<T>(type_length, encoding),
            };
            assert_eq!(encoder.estimated_data_encoded_size(), initial_size);

            encoder.put(values).unwrap();
            assert_eq!(encoder.estimated_data_encoded_size(), max_size);

            encoder.flush_buffer().unwrap();
            assert_eq!(encoder.estimated_data_encoded_size(), flush_size);
        }

        // PLAIN
        run_test::<Int32Type>(Encoding::PLAIN, -1, &[123; 1024], 0, 4096, 0);

        // DICTIONARY
        // NOTE: The final size is almost the same because the dictionary entries are
        // preserved after encoded values have been written.
        run_test::<Int32Type>(Encoding::RLE_DICTIONARY, -1, &[123, 1024], 0, 2, 0);

        // DELTA_BINARY_PACKED
        run_test::<Int32Type>(Encoding::DELTA_BINARY_PACKED, -1, &[123; 1024], 0, 35, 0);

        // RLE
        let mut values = vec![];
        values.extend_from_slice(&[true; 16]);
        values.extend_from_slice(&[false; 16]);
        run_test::<BoolType>(Encoding::RLE, -1, &values, 0, 6, 0);

        // DELTA_LENGTH_BYTE_ARRAY
        run_test::<ByteArrayType>(
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
            -1,
            &[ByteArray::from("ab"), ByteArray::from("abc")],
            0,
            5, // only value bytes, length encoder is not flushed yet
            0,
        );

        // DELTA_BYTE_ARRAY
        run_test::<ByteArrayType>(
            Encoding::DELTA_BYTE_ARRAY,
            -1,
            &[ByteArray::from("ab"), ByteArray::from("abc")],
            0,
            3, // only suffix bytes, length encoder is not flushed yet
            0,
        );

        // BYTE_STREAM_SPLIT
        run_test::<FloatType>(Encoding::BYTE_STREAM_SPLIT, -1, &[0.1, 0.2], 0, 8, 0);
    }

    #[test]
    fn test_byte_stream_split_example_f32() {
        // Test data from https://github.com/apache/parquet-format/blob/2a481fe1aad64ff770e21734533bb7ef5a057dac/Encodings.md#byte-stream-split-byte_stream_split--9
        let mut encoder = create_test_encoder::<FloatType>(0, Encoding::BYTE_STREAM_SPLIT);
        let mut decoder = create_test_decoder::<FloatType>(0, Encoding::BYTE_STREAM_SPLIT);

        let input = vec![
            f32::from_le_bytes([0xAA, 0xBB, 0xCC, 0xDD]),
            f32::from_le_bytes([0x00, 0x11, 0x22, 0x33]),
            f32::from_le_bytes([0xA3, 0xB4, 0xC5, 0xD6]),
        ];

        encoder.put(&input).unwrap();
        let encoded = encoder.flush_buffer().unwrap();

        assert_eq!(
            encoded,
            Bytes::from(vec![
                0xAA_u8, 0x00, 0xA3, 0xBB, 0x11, 0xB4, 0xCC, 0x22, 0xC5, 0xDD, 0x33, 0xD6
            ])
        );

        let mut decoded = vec![0.0; input.len()];
        decoder.set_data(encoded, input.len()).unwrap();
        decoder.get(&mut decoded).unwrap();

        assert_eq!(decoded, input);
    }

    // See: https://github.com/sunchao/parquet-rs/issues/47
    #[test]
    fn test_issue_47() {
        let mut encoder = create_test_encoder::<ByteArrayType>(0, Encoding::DELTA_BYTE_ARRAY);
        let mut decoder = create_test_decoder::<ByteArrayType>(0, Encoding::DELTA_BYTE_ARRAY);

        let input = vec![
            ByteArray::from("aa"),
            ByteArray::from("aaa"),
            ByteArray::from("aa"),
            ByteArray::from("aaa"),
        ];

        let mut output = vec![ByteArray::default(); input.len()];

        let mut result = put_and_get(&mut encoder, &mut decoder, &input[..2], &mut output[..2]);
        assert!(
            result.is_ok(),
            "first put_and_get() failed with: {}",
            result.unwrap_err()
        );
        result = put_and_get(&mut encoder, &mut decoder, &input[2..], &mut output[2..]);
        assert!(
            result.is_ok(),
            "second put_and_get() failed with: {}",
            result.unwrap_err()
        );
        assert_eq!(output, input);
    }

    trait EncodingTester<T: DataType> {
        fn test(enc: Encoding, total: usize, type_length: i32) {
            let result = match enc {
                Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY => {
                    Self::test_dict_internal(total, type_length)
                }
                enc => Self::test_internal(enc, total, type_length),
            };

            assert!(
                result.is_ok(),
                "Expected result to be OK but got err:\n {}",
                result.unwrap_err()
            );
        }

        fn test_internal(enc: Encoding, total: usize, type_length: i32) -> Result<()>;

        fn test_dict_internal(total: usize, type_length: i32) -> Result<()>;
    }

    impl<T: DataType + RandGen<T>> EncodingTester<T> for T {
        fn test_internal(enc: Encoding, total: usize, type_length: i32) -> Result<()> {
            let mut encoder = create_test_encoder::<T>(type_length, enc);
            let mut decoder = create_test_decoder::<T>(type_length, enc);
            let mut values = <T as RandGen<T>>::gen_vec(type_length, total);
            let mut result_data = vec![T::T::default(); total];

            // Test put/get spaced.
            let num_bytes = bit_util::ceil(total as i64, 8);
            let valid_bits = random_bytes(num_bytes as usize);
            let values_written = encoder.put_spaced(&values[..], &valid_bits[..])?;
            let data = encoder.flush_buffer()?;
            decoder.set_data(data, values_written)?;
            let _ = decoder.get_spaced(
                &mut result_data[..],
                values.len() - values_written,
                &valid_bits[..],
            )?;

            // Check equality
            for i in 0..total {
                if bit_util::get_bit(&valid_bits[..], i) {
                    assert_eq!(result_data[i], values[i]);
                } else {
                    assert_eq!(result_data[i], T::T::default());
                }
            }

            let mut actual_total = put_and_get(
                &mut encoder,
                &mut decoder,
                &values[..],
                &mut result_data[..],
            )?;
            assert_eq!(actual_total, total);
            assert_eq!(result_data, values);

            // Encode more data after flush and test with decoder

            values = <T as RandGen<T>>::gen_vec(type_length, total);
            actual_total = put_and_get(
                &mut encoder,
                &mut decoder,
                &values[..],
                &mut result_data[..],
            )?;
            assert_eq!(actual_total, total);
            assert_eq!(result_data, values);

            Ok(())
        }

        fn test_dict_internal(total: usize, type_length: i32) -> Result<()> {
            let mut encoder = create_test_dict_encoder::<T>(type_length);
            let mut values = <T as RandGen<T>>::gen_vec(type_length, total);
            encoder.put(&values[..])?;

            let mut data = encoder.flush_buffer()?;
            let mut decoder = create_test_dict_decoder::<T>();
            let mut dict_decoder = PlainDecoder::<T>::new(type_length);
            dict_decoder.set_data(encoder.write_dict()?, encoder.num_entries())?;
            decoder.set_dict(Box::new(dict_decoder))?;
            let mut result_data = vec![T::T::default(); total];
            decoder.set_data(data, total)?;
            let mut actual_total = decoder.get(&mut result_data)?;

            assert_eq!(actual_total, total);
            assert_eq!(result_data, values);

            // Encode more data after flush and test with decoder

            values = <T as RandGen<T>>::gen_vec(type_length, total);
            encoder.put(&values[..])?;
            data = encoder.flush_buffer()?;

            let mut dict_decoder = PlainDecoder::<T>::new(type_length);
            dict_decoder.set_data(encoder.write_dict()?, encoder.num_entries())?;
            decoder.set_dict(Box::new(dict_decoder))?;
            decoder.set_data(data, total)?;
            actual_total = decoder.get(&mut result_data)?;

            assert_eq!(actual_total, total);
            assert_eq!(result_data, values);

            Ok(())
        }
    }

    fn put_and_get<T: DataType>(
        encoder: &mut Box<dyn Encoder<T>>,
        decoder: &mut Box<dyn Decoder<T>>,
        input: &[T::T],
        output: &mut [T::T],
    ) -> Result<usize> {
        encoder.put(input)?;
        let data = encoder.flush_buffer()?;
        decoder.set_data(data, input.len())?;
        decoder.get(output)
    }

    /// The configured vector size must travel from `WriterProperties`, through
    /// `get_encoder_with_properties`, into the encoded page header - which is what
    /// lets the decoder read the page back without being configured itself.
    #[test]
    fn test_alp_encoder_options_reach_the_encoder() {
        let desc = create_test_col_desc_ptr(-1, Type::DOUBLE);
        let path = ColumnPath::from("t");
        let props = WriterProperties::builder()
            .set_column_alp_encoder_options(path.clone(), AlpEncoderOptions::try_new(13).unwrap())
            .build();
        let mut encoder = get_encoder_with_properties::<DoubleType>(
            Encoding::ALP,
            &desc,
            &props.resolve_column_properties(&path),
        )
        .unwrap();
        encoder.put(&[1.25, -2.5, 3.75]).unwrap();
        // log_vector_size is byte 2 of the ALP page header.
        assert_eq!(encoder.flush_buffer().unwrap()[2], 13);
    }

    fn create_and_check_encoder<T: DataType>(
        type_length: i32,
        encoding: Encoding,
        err: Option<ParquetError>,
    ) {
        let desc = create_test_col_desc_ptr(type_length, T::get_physical_type());
        let defaults = WriterProperties::builder().build();
        let custom = WriterProperties::builder()
            .set_delta_binary_packed_encoder_options(
                DeltaBinaryPackedEncoderOptions::try_new(256, 4).unwrap(),
            )
            .build();
        let path = ColumnPath::from("t");
        for encoder in [
            get_encoder::<T>(encoding, &desc),
            get_encoder_with_properties::<T>(
                encoding,
                &desc,
                &defaults.resolve_column_properties(&path),
            ),
            get_encoder_with_properties::<T>(
                encoding,
                &desc,
                &custom.resolve_column_properties(&path),
            ),
        ] {
            match &err {
                Some(parquet_error) => {
                    assert_eq!(
                        encoder.err().unwrap().to_string(),
                        parquet_error.to_string()
                    )
                }
                None => assert_eq!(encoder.unwrap().encoding(), encoding),
            }
        }
    }

    // Creates test column descriptor.
    fn create_test_col_desc_ptr(type_len: i32, t: Type) -> ColumnDescPtr {
        let ty = SchemaType::primitive_type_builder("t", t)
            .with_length(type_len)
            .build()
            .unwrap();
        Arc::new(ColumnDescriptor::new(
            Arc::new(ty),
            0,
            0,
            ColumnPath::new(vec![]),
        ))
    }

    fn create_test_encoder<T: DataType>(type_len: i32, enc: Encoding) -> Box<dyn Encoder<T>> {
        let desc = create_test_col_desc_ptr(type_len, T::get_physical_type());
        get_encoder(enc, &desc).unwrap()
    }

    fn create_test_decoder<T: DataType>(type_len: i32, enc: Encoding) -> Box<dyn Decoder<T>> {
        let desc = create_test_col_desc_ptr(type_len, T::get_physical_type());
        get_decoder(desc, enc).unwrap()
    }

    fn create_test_dict_encoder<T: DataType>(type_len: i32) -> DictEncoder<T> {
        let desc = create_test_col_desc_ptr(type_len, T::get_physical_type());
        DictEncoder::<T>::new(desc)
    }

    fn create_test_dict_decoder<T: DataType>() -> DictDecoder<T> {
        DictDecoder::<T>::new()
    }
}
