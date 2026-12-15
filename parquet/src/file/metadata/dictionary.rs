// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Decoding a column chunk's dictionary page directly into an Arrow array,
//! independent of the row-by-row [`ArrayReader`] machinery.
//!
//! This is useful for callers that want the *set* of distinct values stored
//! in a dictionary-encoded column chunk without reading any data pages, e.g.
//! to prune a row group when the query predicate's literals are known not to
//! be in the dictionary.
//!
//! [`ArrayReader`]: crate::arrow::array_reader::ArrayReader

use crate::arrow::{ByteArrayDecoderPlain, OffsetBuffer};
use crate::basic::{Encoding, PageType, Type as PhysicalType};
use crate::column::page::Page;
use crate::compression::{CodecOptions, create_codec};
#[cfg(feature = "encryption")]
use crate::encryption::decrypt::CryptoContext;
use crate::errors::{ParquetError, Result};
#[cfg(feature = "encryption")]
use crate::file::metadata::ColumnChunkMetaData;
use crate::file::metadata::ParquetMetaData;
use crate::file::serialized_reader::{
    SerializedPageReaderContext, decode_page, read_page_header_len_from_bytes, verify_page_size,
};
use arrow_array::ArrayRef;
use arrow_schema::DataType as ArrowType;
use bytes::Bytes;
#[cfg(feature = "encryption")]
use std::sync::Arc;

/// Decodes the dictionary page of a column chunk into an [`ArrayRef`].
///
/// `buffer` must contain the entire dictionary page, byte-for-byte, i.e. the
/// range `[dictionary_page_offset, data_page_offset)` of the column chunk.
///
/// Only `BYTE_ARRAY` columns are currently supported; other physical types
/// return an error. The returned array never contains nulls: dictionary
/// pages only store the distinct non-null values, with nulls represented via
/// definition levels in the data pages.
/// The returned array has `Binary` values, regardless of the column's logical type.
///
/// Note this only decodes whatever dictionary page is present -- it does
/// **not** verify that the entire column chunk is dictionary-encoded (i.e.
/// that every value in the chunk is drawn from this dictionary). Callers
/// that need that guarantee (for example, to use the dictionary as an exact
/// membership index) must check that themselves, e.g. via
/// [`crate::file::metadata::ColumnChunkMetaData::page_encoding_stats_mask`].
pub(crate) fn decode_dictionary_page(
    buffer: Bytes,
    parquet_meta_data: &ParquetMetaData,
    row_group_idx: usize,
    column_idx: usize,
    require_page_crc: bool,
) -> Result<ArrayRef> {
    let column_metadata = parquet_meta_data
        .row_group(row_group_idx)
        .column(column_idx);
    let column_descriptor = column_metadata.column_descr();

    if column_descriptor.physical_type() != PhysicalType::BYTE_ARRAY {
        return Err(ParquetError::General(format!(
            "decode_dictionary_page only supports BYTE_ARRAY columns, got {}",
            column_descriptor.physical_type()
        )));
    }

    // Dictionary pages are subject to the same modular encryption as data
    // pages: both the page header and the page body may be ciphertext, so
    // we must route through the same crypto-aware header/data path that
    // `SerializedPageReader` uses rather than parsing the header directly.
    let page_context = SerializedPageReaderContext {
        read_stats: true,
        require_page_crc,
        #[cfg(feature = "encryption")]
        crypto_context: dictionary_page_crypto_context(
            parquet_meta_data,
            column_metadata,
            row_group_idx,
            column_idx,
        )?,
    };

    let (consumed, header) =
        read_page_header_len_from_bytes(&page_context, buffer.as_ref(), 0, true)?;
    if header.r#type != PageType::DICTIONARY_PAGE {
        return Err(ParquetError::General(format!(
            "Expected a dictionary page, found {:?}",
            header.r#type
        )));
    }

    // `compressed_page_size` comes from the (possibly maliciously crafted)
    // file header; `verify_page_size` bounds-checks it against what we
    // actually fetched before we slice, instead of trusting it blindly.
    let remaining = (buffer.len() - consumed) as u64;
    verify_page_size(
        header.compressed_page_size,
        header.uncompressed_page_size,
        remaining,
    )?;
    let compressed_size = header.compressed_page_size as usize;
    let page_buf = buffer.slice(consumed..consumed + compressed_size);
    let page_buf = page_context.verify_and_decrypt_page_data(&header, page_buf, 0, true)?;

    let mut decompressor = create_codec(column_metadata.compression(), &CodecOptions::default())?;
    let page = decode_page(
        header,
        page_buf,
        column_descriptor.physical_type(),
        decompressor.as_mut(),
    )?;
    let Page::DictionaryPage {
        buf,
        num_values,
        encoding,
        ..
    } = page
    else {
        return Err(ParquetError::General(
            "Expected a dictionary page".to_string(),
        ));
    };
    let num_values = num_values as usize;

    // Dictionary values are always PLAIN-encoded. Older writers, such as
    // parquet-cpp 1.x, label the page with the deprecated PLAIN_DICTIONARY
    // instead, which the column reader also accepts.
    if !matches!(encoding, Encoding::PLAIN | Encoding::PLAIN_DICTIONARY) {
        return Err(ParquetError::General(format!(
            "Dictionary page encoding must be PLAIN, got {encoding:?}"
        )));
    }
    let mut decoder = ByteArrayDecoderPlain::new(buf, num_values, Some(num_values), false);
    let mut offsets = OffsetBuffer::<i32>::with_capacity(num_values);
    decoder.read(&mut offsets, usize::MAX)?;
    if offsets.len() != num_values {
        return Err(ParquetError::General(format!(
            "Expected {num_values} dictionary values, decoded {}",
            offsets.len()
        )));
    }

    Ok(offsets.into_array(None, ArrowType::Binary))
}

/// Builds the crypto context needed to decrypt the dictionary page of
/// `column_metadata`, or `None` if the file (or this column) isn't encrypted.
#[cfg(feature = "encryption")]
fn dictionary_page_crypto_context(
    parquet_meta_data: &ParquetMetaData,
    column_metadata: &ColumnChunkMetaData,
    row_group_idx: usize,
    column_idx: usize,
) -> Result<Option<Arc<CryptoContext>>> {
    let Some(file_decryptor) = parquet_meta_data.file_decryptor() else {
        return Ok(None);
    };
    let Some(crypto_metadata) = column_metadata.crypto_metadata() else {
        return Ok(None);
    };
    let ordinal = parquet_meta_data
        .row_group(row_group_idx)
        .ordinal()
        .ok_or_else(|| {
            ParquetError::General("Encrypted row group is missing its file ordinal".to_string())
        })?;
    let ordinal = usize::try_from(ordinal).map_err(|_| {
        ParquetError::General("Encrypted row group has an invalid file ordinal".to_string())
    })?;
    let crypto_context =
        CryptoContext::for_column(file_decryptor, crypto_metadata, ordinal, column_idx)?
            .for_dictionary_page();
    Ok(Some(Arc::new(crypto_context)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow::ArrowWriter;
    use crate::basic::Encoding;
    use crate::file::metadata::ParquetMetaDataReader;
    use crate::file::properties::WriterProperties;
    use crate::file::reader::{ChunkReader, FileReader, SerializedFileReader};
    use crate::parquet_thrift::{ThriftCompactOutputProtocol, WriteThrift};
    use arrow_array::{Array, BinaryArray, RecordBatch, StringArray};
    use arrow_schema::{Field, Schema};
    use std::sync::Arc;

    fn write_dictionary_encoded_strings(values: &[&str]) -> Bytes {
        let schema = Arc::new(Schema::new(vec![Field::new("s", ArrowType::Utf8, false)]));
        let array = Arc::new(StringArray::from_iter_values(values.iter().copied()));
        let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();

        let props = WriterProperties::builder()
            .set_dictionary_enabled(true)
            .build();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        Bytes::from(buf)
    }

    #[test]
    fn decode_dictionary_page_round_trips_strings() {
        let distinct_values = ["alpha", "beta", "gamma"];
        // Repeat so the column is worth dictionary-encoding but the
        // dictionary itself only contains the distinct values.
        let values: Vec<&str> = distinct_values.iter().copied().cycle().take(30).collect();
        let data = write_dictionary_encoded_strings(&values);

        let reader = SerializedFileReader::new(data.clone()).unwrap();
        let metadata = reader.metadata();
        let column_metadata = metadata.row_group(0).column(0);

        assert!(
            column_metadata.dictionary_page_offset().is_some(),
            "expected the column chunk to be dictionary-encoded"
        );

        let start = column_metadata.dictionary_page_offset().unwrap() as u64;
        let end = column_metadata.data_page_offset() as u64;
        let buffer = data.get_bytes(start, (end - start) as usize).unwrap();

        let array = decode_dictionary_page(buffer, metadata, 0, 0, false).unwrap();
        let array = array.as_any().downcast_ref::<BinaryArray>().unwrap();
        let decoded: Vec<&[u8]> = array.iter().map(|v| v.unwrap()).collect();
        assert_eq!(decoded, distinct_values.map(str::as_bytes));
    }

    #[test]
    fn decode_dictionary_page_errors_on_truncated_buffer() {
        let distinct_values = ["alpha", "beta", "gamma"];
        let values: Vec<&str> = distinct_values.iter().copied().cycle().take(30).collect();
        let data = write_dictionary_encoded_strings(&values);

        let reader = SerializedFileReader::new(data.clone()).unwrap();
        let metadata = reader.metadata();
        let column_metadata = metadata.row_group(0).column(0);

        let start = column_metadata.dictionary_page_offset().unwrap() as u64;
        let end = column_metadata.data_page_offset() as u64;
        let buffer = data.get_bytes(start, (end - start) as usize).unwrap();

        // Simulate a truncated/malformed file: the page header's declared
        // `compressed_page_size` no longer fits in what was actually
        // fetched. This must return an error rather than panic while
        // slicing (`Bytes::slice` panics on out-of-bounds ranges).
        let truncated = buffer.slice(..buffer.len() - 1);
        let err = decode_dictionary_page(truncated, metadata, 0, 0, false).unwrap_err();
        assert!(
            matches!(err, ParquetError::EOF(_)),
            "unexpected error: {err}"
        );
    }

    fn dictionary_page_with_header_change(
        data: &Bytes,
        change: impl FnOnce(&mut crate::file::metadata::thrift::PageHeader),
    ) -> (Bytes, ParquetMetaData) {
        let reader = SerializedFileReader::new(data.clone()).unwrap();
        let metadata = reader.metadata().clone();
        let column = metadata.row_group(0).column(0);
        let start = column.dictionary_page_offset().unwrap() as u64;
        let end = column.data_page_offset() as u64;
        let buffer = data.get_bytes(start, (end - start) as usize).unwrap();
        let context = SerializedPageReaderContext {
            read_stats: true,
            require_page_crc: false,
            #[cfg(feature = "encryption")]
            crypto_context: None,
        };
        let (header_len, mut header) =
            read_page_header_len_from_bytes(&context, &buffer, 0, true).unwrap();
        change(&mut header);
        let mut changed = Vec::new();
        header
            .write_thrift(&mut ThriftCompactOutputProtocol::new(&mut changed))
            .unwrap();
        changed.extend_from_slice(&buffer[header_len..]);
        (Bytes::from(changed), metadata)
    }

    #[test]
    fn decode_dictionary_page_rejects_missing_values() {
        let data = write_dictionary_encoded_strings(&["alpha", "beta", "alpha"]);
        let (buffer, metadata) = dictionary_page_with_header_change(&data, |header| {
            header.dictionary_page_header.as_mut().unwrap().num_values += 1;
        });
        let err = decode_dictionary_page(buffer, &metadata, 0, 0, false).unwrap_err();
        assert!(err.to_string().contains("dictionary values"), "{err}");
    }

    #[test]
    fn decode_dictionary_page_rejects_non_plain_encoding() {
        let data = write_dictionary_encoded_strings(&["alpha", "beta", "alpha"]);
        let (buffer, metadata) = dictionary_page_with_header_change(&data, |header| {
            header.dictionary_page_header.as_mut().unwrap().encoding = Encoding::RLE_DICTIONARY;
        });
        let err = decode_dictionary_page(buffer, &metadata, 0, 0, false).unwrap_err();
        assert!(err.to_string().contains("PLAIN"), "{err}");
    }

    #[test]
    fn decode_dictionary_page_accepts_plain_dictionary_encoding() {
        let data = write_dictionary_encoded_strings(&["alpha", "beta", "alpha"]);
        let (buffer, metadata) = dictionary_page_with_header_change(&data, |header| {
            header.dictionary_page_header.as_mut().unwrap().encoding = Encoding::PLAIN_DICTIONARY;
        });
        let array = decode_dictionary_page(buffer, &metadata, 0, 0, false).unwrap();
        let array = array.as_any().downcast_ref::<BinaryArray>().unwrap();
        let decoded: Vec<&[u8]> = array.iter().map(|v| v.unwrap()).collect();
        assert_eq!(decoded, [b"alpha".as_slice(), b"beta".as_slice()]);
    }

    #[test]
    fn decode_dictionary_page_rejects_non_byte_array() {
        let schema = Arc::new(Schema::new(vec![Field::new("i", ArrowType::Int32, false)]));
        let array = Arc::new(arrow_array::Int32Array::from(vec![1, 2, 3]));
        let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let data = Bytes::from(buf);

        let reader = SerializedFileReader::new(data).unwrap();
        let metadata = reader.metadata();

        let err = decode_dictionary_page(Bytes::new(), metadata, 0, 0, false).unwrap_err();
        assert!(err.to_string().contains("BYTE_ARRAY"));
    }

    #[cfg(feature = "crc")]
    #[test]
    fn decode_dictionary_page_enforces_require_page_crc() {
        let distinct_values = ["alpha", "beta", "gamma"];
        let values: Vec<&str> = distinct_values.iter().copied().cycle().take(30).collect();

        // File without PageHeader.crc fails closed when require_page_crc = true.
        let un_crc_data = write_dictionary_encoded_strings(&values);
        let reader = SerializedFileReader::new(un_crc_data.clone()).unwrap();
        let metadata = reader.metadata();
        let col = metadata.row_group(0).column(0);
        let start = col.dictionary_page_offset().unwrap() as u64;
        let end = col.data_page_offset() as u64;
        let buf = un_crc_data
            .get_bytes(start, (end - start) as usize)
            .unwrap();
        let err = decode_dictionary_page(buf, metadata, 0, 0, true)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Missing required page CRC checksum"),
            "unexpected error: {err}"
        );

        // File with write_page_crc(true) succeeds when require_page_crc = true.
        let schema = Arc::new(Schema::new(vec![Field::new("s", ArrowType::Utf8, false)]));
        let array = Arc::new(StringArray::from_iter_values(values.iter().copied()));
        let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();
        let props = WriterProperties::builder()
            .set_dictionary_enabled(true)
            .set_write_page_crc(true)
            .build();
        let mut crc_vec = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut crc_vec, schema, Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let crc_data = Bytes::from(crc_vec);
        let reader = SerializedFileReader::new(crc_data.clone()).unwrap();
        let metadata = reader.metadata();
        let col = metadata.row_group(0).column(0);
        let start = col.dictionary_page_offset().unwrap() as u64;
        let end = col.data_page_offset() as u64;
        let buf = crc_data.get_bytes(start, (end - start) as usize).unwrap();
        let decoded = decode_dictionary_page(buf, metadata, 0, 0, true).unwrap();
        let decoded = decoded.as_any().downcast_ref::<BinaryArray>().unwrap();
        let got: Vec<&[u8]> = decoded.iter().map(|v| v.unwrap()).collect();
        assert_eq!(got, distinct_values.map(str::as_bytes));
    }

    #[test]
    fn read_column_dictionary_round_trips_via_metadata_reader() {
        let distinct_values = ["alpha", "beta", "gamma"];
        let values: Vec<&str> = distinct_values.iter().copied().cycle().take(30).collect();
        let data = write_dictionary_encoded_strings(&values);

        let reader = SerializedFileReader::new(data.clone()).unwrap();
        let metadata = reader.metadata();

        let array = ParquetMetaDataReader::read_column_dictionary(&data, metadata, 0, 0)
            .unwrap()
            .unwrap();
        let array = array.as_any().downcast_ref::<BinaryArray>().unwrap();
        let decoded: Vec<&[u8]> = array.iter().map(|v| v.unwrap()).collect();
        assert_eq!(decoded, distinct_values.map(str::as_bytes));
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn read_column_dictionary_round_trips_with_encryption() {
        use crate::encryption::decrypt::FileDecryptionProperties;
        use crate::encryption::encrypt::FileEncryptionProperties;
        const FOOTER_KEY: &[u8] = b"0123456789012345";

        let distinct_values = ["alpha", "beta", "gamma"];
        let values: Vec<&str> = distinct_values.iter().copied().cycle().take(30).collect();

        let schema = Arc::new(Schema::new(vec![Field::new("s", ArrowType::Utf8, false)]));
        let array = Arc::new(StringArray::from_iter_values(values.iter().copied()));
        let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();

        let encryption_properties = FileEncryptionProperties::builder(FOOTER_KEY.to_vec())
            .build()
            .unwrap();
        let props = WriterProperties::builder()
            .set_dictionary_enabled(true)
            .with_file_encryption_properties(encryption_properties)
            .build();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let data = Bytes::from(buf);

        let decryption_properties = FileDecryptionProperties::builder(FOOTER_KEY.to_vec())
            .build()
            .unwrap();
        let metadata = ParquetMetaDataReader::new()
            .with_decryption_properties(Some(decryption_properties))
            .parse_and_finish(&data)
            .unwrap();

        let array = ParquetMetaDataReader::read_column_dictionary(&data, &metadata, 0, 0)
            .unwrap()
            .unwrap();
        let array = array.as_any().downcast_ref::<BinaryArray>().unwrap();
        let decoded: Vec<&[u8]> = array.iter().map(|v| v.unwrap()).collect();
        assert_eq!(decoded, distinct_values.map(str::as_bytes));
    }

    #[cfg(feature = "encryption")]
    #[test]
    fn read_column_dictionary_uses_file_ordinal_after_filtering() {
        use crate::encryption::decrypt::FileDecryptionProperties;
        use crate::encryption::encrypt::FileEncryptionProperties;
        use crate::file::metadata::ParquetMetaDataBuilder;

        const FOOTER_KEY: &[u8] = b"0123456789012345";
        let schema = Arc::new(Schema::new(vec![Field::new("s", ArrowType::Utf8, false)]));
        let props = WriterProperties::builder()
            .set_dictionary_enabled(true)
            .with_file_encryption_properties(
                FileEncryptionProperties::builder(FOOTER_KEY.to_vec())
                    .build()
                    .unwrap(),
            )
            .build();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema.clone(), Some(props)).unwrap();
            for value in ["first", "second"] {
                let array = Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                    value, 30,
                )));
                let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();
                writer.write(&batch).unwrap();
                writer.flush().unwrap();
            }
            writer.close().unwrap();
        }
        let data = Bytes::from(buf);
        let metadata = ParquetMetaDataReader::new()
            .with_decryption_properties(Some(
                FileDecryptionProperties::builder(FOOTER_KEY.to_vec())
                    .build()
                    .unwrap(),
            ))
            .parse_and_finish(&data)
            .unwrap();
        assert_eq!(metadata.row_group(1).ordinal(), Some(1));
        let second = metadata.row_group(1).clone();
        let filtered = ParquetMetaDataBuilder::new_from_metadata(metadata)
            .set_row_groups(vec![second])
            .build();
        let array = ParquetMetaDataReader::read_column_dictionary(&data, &filtered, 0, 0)
            .unwrap()
            .unwrap();
        let array = array.as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(array.value(0), b"second");

        let invalid = filtered
            .row_group(0)
            .clone()
            .into_builder()
            .set_ordinal(-1)
            .build()
            .unwrap();
        let invalid_metadata = ParquetMetaDataBuilder::new_from_metadata(filtered)
            .set_row_groups(vec![invalid])
            .build();
        let err = ParquetMetaDataReader::read_column_dictionary(&data, &invalid_metadata, 0, 0)
            .unwrap_err();
        assert!(err.to_string().contains("invalid file ordinal"), "{err}");
    }

    #[test]
    fn read_column_dictionary_returns_none_without_dictionary_page() {
        use crate::file::metadata::ParquetMetaDataReader;

        let schema = Arc::new(Schema::new(vec![Field::new("s", ArrowType::Utf8, false)]));
        let array = Arc::new(StringArray::from_iter_values(["a", "b", "c"]));
        let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();

        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .build();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let data = Bytes::from(buf);

        let reader = SerializedFileReader::new(data.clone()).unwrap();
        let metadata = reader.metadata();
        assert!(
            metadata
                .row_group(0)
                .column(0)
                .dictionary_page_offset()
                .is_none()
        );

        let result = ParquetMetaDataReader::read_column_dictionary(&data, metadata, 0, 0).unwrap();
        assert!(result.is_none());
    }
}
