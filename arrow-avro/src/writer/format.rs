// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Avro Writer Formats for Arrow.

use crate::compression::{CODEC_METADATA_KEY, CompressionCodec};
use crate::errors::AvroError;
use crate::schema::SCHEMA_METADATA_KEY;
use crate::writer::encoder::write_long;
use crate::writer::writer_avro_schema;
use arrow_schema::Schema;
use rand::Rng;
use std::collections::HashMap;
use std::fmt::Debug;
use std::io::Write;

/// Format abstraction implemented by each container‐level writer.
pub trait AvroFormat: Debug + Default {
    /// If `true`, the writer for this format will query `single_object_prefix()`
    /// and write the prefix before each record. If `false`, the writer can
    /// skip this step. This is a performance hint for the writer.
    const NEEDS_PREFIX: bool;

    /// Write any bytes required at the very beginning of the output stream
    /// (file header, etc.).
    /// Implementations **must not** write any record data.
    fn start_stream<W: Write>(
        &mut self,
        writer: &mut W,
        schema: &Schema,
        compression: Option<CompressionCodec>,
    ) -> Result<(), AvroError>;

    /// Starts the stream with additional file metadata from [`super::WriterBuilder`].
    ///
    /// The default implementation rejects non-empty metadata and otherwise calls
    /// [`Self::start_stream`]. Formats supporting metadata should override this method
    /// and reject keys starting with `avro.` before writing any bytes.
    fn start_stream_with_metadata<W: Write>(
        &mut self,
        writer: &mut W,
        schema: &Schema,
        compression: Option<CompressionCodec>,
        metadata: &HashMap<String, Vec<u8>>,
    ) -> Result<(), AvroError> {
        if !metadata.is_empty() {
            return Err(AvroError::InvalidArgument(
                "File metadata is not supported by this Avro format".to_string(),
            ));
        }
        self.start_stream(writer, schema, compression)
    }

    /// Return the 16‑byte sync marker (OCF) or `None` (binary stream).
    fn sync_marker(&self) -> Option<&[u8; 16]>;
}

/// Avro Object Container File (OCF) format writer.
#[derive(Debug, Default)]
pub struct AvroOcfFormat {
    sync_marker: [u8; 16],
}

impl AvroFormat for AvroOcfFormat {
    const NEEDS_PREFIX: bool = false;
    fn start_stream<W: Write>(
        &mut self,
        writer: &mut W,
        schema: &Schema,
        compression: Option<CompressionCodec>,
    ) -> Result<(), AvroError> {
        self.start_stream_with_metadata(writer, schema, compression, &HashMap::new())
    }

    fn start_stream_with_metadata<W: Write>(
        &mut self,
        writer: &mut W,
        schema: &Schema,
        compression: Option<CompressionCodec>,
        metadata: &HashMap<String, Vec<u8>>,
    ) -> Result<(), AvroError> {
        if let Some(key) = metadata.keys().find(|key| key.starts_with("avro.")) {
            return Err(AvroError::InvalidArgument(format!(
                "File metadata key '{key}' is reserved by Avro"
            )));
        }
        let mut rng = rand::rng();
        rng.fill_bytes(&mut self.sync_marker);
        let avro_schema =
            writer_avro_schema(schema).map_err(|e| AvroError::SchemaError(format!("{e:?}")))?;
        // Magic
        writer.write_all(b"Obj\x01")?;
        let codec_str = match compression {
            Some(CompressionCodec::Deflate) => "deflate",
            Some(CompressionCodec::Snappy) => "snappy",
            Some(CompressionCodec::ZStandard) => "zstandard",
            Some(CompressionCodec::Bzip2) => "bzip2",
            Some(CompressionCodec::Xz) => "xz",
            None => "null",
        };
        write_long(writer, 2 + metadata.len() as i64)?;
        write_string(writer, SCHEMA_METADATA_KEY)?;
        write_bytes(writer, avro_schema.json_string.as_bytes())?;
        write_string(writer, CODEC_METADATA_KEY)?;
        write_bytes(writer, codec_str.as_bytes())?;
        for (key, value) in metadata {
            write_string(writer, key)?;
            write_bytes(writer, value)?;
        }
        write_long(writer, 0)?;
        // Sync marker (16 bytes)
        writer.write_all(&self.sync_marker)?;
        Ok(())
    }

    fn sync_marker(&self) -> Option<&[u8; 16]> {
        Some(&self.sync_marker)
    }
}

/// Raw Avro binary streaming format using **Single-Object Encoding** per record.
///
/// Each record written by the stream writer is framed with a prefix determined
/// by the schema fingerprinting algorithm.
///
/// See: <https://avro.apache.org/docs/1.11.1/specification/#single-object-encoding>
/// See: <https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format>
#[derive(Debug, Default)]
pub struct AvroSoeFormat {}

impl AvroFormat for AvroSoeFormat {
    const NEEDS_PREFIX: bool = true;
    fn start_stream<W: Write>(
        &mut self,
        _writer: &mut W,
        _schema: &Schema,
        compression: Option<CompressionCodec>,
    ) -> Result<(), AvroError> {
        if compression.is_some() {
            return Err(AvroError::InvalidArgument(
                "Compression not supported for Avro SOE streaming".to_string(),
            ));
        }
        Ok(())
    }

    fn sync_marker(&self) -> Option<&[u8; 16]> {
        None
    }
}

/// Unframed Avro binary streaming format ("raw Avro record body bytes (no prefix, no OCF header)").
///
/// Each record written by the stream writer contains only the raw Avro
/// record body bytes (i.e., the Avro binary encoding of the datum) with **no**
/// per-record prefix and **no** Object Container File (OCF) header.
///
/// This format is useful when another transport provides framing (for example,
/// length-delimited buffers) or when embedding Avro record payloads inside a
/// larger envelope.
#[derive(Debug, Default)]
pub struct AvroBinaryFormat;

impl AvroFormat for AvroBinaryFormat {
    const NEEDS_PREFIX: bool = false;

    fn start_stream<W: Write>(
        &mut self,
        _writer: &mut W,
        _schema: &Schema,
        compression: Option<CompressionCodec>,
    ) -> Result<(), AvroError> {
        if compression.is_some() {
            return Err(AvroError::InvalidArgument(
                "Compression not supported for Avro binary streaming".to_string(),
            ));
        }
        Ok(())
    }

    fn sync_marker(&self) -> Option<&[u8; 16]> {
        None
    }
}

#[inline]
fn write_string<W: Write>(writer: &mut W, s: &str) -> Result<(), AvroError> {
    write_bytes(writer, s.as_bytes())
}

#[inline]
fn write_bytes<W: Write>(writer: &mut W, bytes: &[u8]) -> Result<(), AvroError> {
    write_long(writer, bytes.len() as i64)?;
    writer.write_all(bytes)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reader::read_header_info;
    use arrow_schema::TimeUnit;
    use arrow_schema::{DataType, Field, Schema};
    use std::collections::HashMap;
    use std::io::Cursor;
    use std::sync::Arc;

    fn test_schema() -> Schema {
        Schema::new(vec![Field::new("x", DataType::Int32, false)])
    }

    #[test]
    fn avro_ocf_format_rejects_reserved_file_metadata() {
        let mut format = AvroOcfFormat::default();
        let metadata = HashMap::from([("avro.schema".to_string(), b"invalid".to_vec())]);
        let mut output = Vec::new();
        let error = format
            .start_stream_with_metadata(&mut output, &test_schema(), None, &metadata)
            .unwrap_err();
        assert!(
            matches!(error, AvroError::InvalidArgument(message) if message.contains("avro.schema"))
        );
        assert!(output.is_empty());
    }

    #[test]
    fn avro_binary_format_rejects_compression() {
        let mut format = AvroBinaryFormat;
        let schema = test_schema();
        let err = format
            .start_stream(
                &mut Vec::<u8>::new(),
                &schema,
                Some(CompressionCodec::Snappy),
            )
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Compression not supported for Avro binary streaming")
        );
    }

    #[test]
    fn avro_soe_format_rejects_compression() {
        let mut format = AvroSoeFormat::default();
        let schema = test_schema();
        let err = format
            .start_stream(
                &mut Vec::<u8>::new(),
                &schema,
                Some(CompressionCodec::Snappy),
            )
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Compression not supported for Avro SOE streaming")
        );
    }

    #[test]
    fn avro_ocf_format_uses_avro_schema_metadata_verbatim() {
        let custom_json = r#"{"fields":[{"field-id":1,"type":["long","null"],"name":"x"}],"name":"r","type":"record"}"#;
        let schema = Schema::new_with_metadata(
            vec![Field::new("x", DataType::Int64, true)],
            HashMap::from([(SCHEMA_METADATA_KEY.to_string(), custom_json.to_string())]),
        );

        let mut buf = Vec::new();
        let mut format = AvroOcfFormat::default();
        format.start_stream(&mut buf, &schema, None).unwrap();

        let header = read_header_info(Cursor::new(buf)).unwrap();
        assert_eq!(header.writer_schema().unwrap().json_string, custom_json);
    }

    #[test]
    fn avro_ocf_format_without_avro_schema_metadata_strips_internal_extras() {
        let schema = Schema::new(vec![
            Field::new(
                "ts_ns",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                false,
            ),
            Field::new(
                "items",
                DataType::LargeList(Arc::new(Field::new("item", DataType::Int32, false))),
                false,
            ),
        ]);

        let mut buf = Vec::new();
        let mut format = AvroOcfFormat::default();
        format.start_stream(&mut buf, &schema, None).unwrap();

        let header = read_header_info(Cursor::new(buf)).unwrap();
        let json = header.writer_schema().unwrap().json_string;
        assert!(
            !json.contains("arrowTimeUnit"),
            "unexpected extra in: {json}"
        );
        assert!(
            !json.contains("arrowLargeList"),
            "unexpected extra in: {json}"
        );
    }
}
