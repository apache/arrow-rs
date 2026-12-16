// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Benchmarks reading Apache Iceberg manifests and manifest lists.
//!
//! The writer schemas are the ones Iceberg's Java implementation writes, copied
//! from the conformance tables in apache/iceberg-verification. The data follows
//! Java's defaults: metrics for the first 100 columns, string bounds truncated
//! to 16 characters, deflate compression, and blocks of about 64,000 bytes before
//! compression. Cases named `corner_*` are shapes real tables can have that
//! those defaults don't produce.

use std::collections::{HashMap, HashSet};
use std::hint::black_box;
use std::io::Cursor;
use std::iter::repeat_n;
use std::sync::Arc;

use arrow::compute::concat_batches;
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Int32Array, Int64Array, ListArray,
    RecordBatch, StringArray, StructArray, new_null_array,
};
use arrow_avro::compression::CompressionCodec;
use arrow_avro::reader::ReaderBuilder;
use arrow_avro::schema::SCHEMA_METADATA_KEY;
use arrow_avro::writer::WriterBuilder;
use arrow_avro::writer::format::AvroOcfFormat;
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

/// The `manifest_entry` schema of a v1 data manifest, from
/// <https://github.com/apache/iceberg-verification/blob/8a0bf203b7df685c913a3e85c36ba5a9462df12d/reference-tables/v1/partitioned-parquet-data/metadata/516446c4-d70f-421a-af9a-50fe8654ebbd-m0.avro>.
const V1_MANIFEST: &str = r#"{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int","field-id":0},{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},{"name":"data_file","type":{"type":"record","name":"r2","fields":[{"name":"file_path","type":"string","doc":"Location URI with FS scheme","field-id":100},{"name":"file_format","type":"string","doc":"File format name: avro, orc, or parquet","field-id":101},{"name":"partition","type":{"type":"record","name":"r102","fields":[{"name":"category","type":["null","string"],"default":null,"field-id":1000},{"name":"event_day","type":["null",{"type":"int","logicalType":"date"}],"default":null,"field-id":1001}]},"field-id":102},{"name":"record_count","type":"long","doc":"Number of records in the file","field-id":103},{"name":"file_size_in_bytes","type":"long","doc":"Total file size in bytes","field-id":104},{"name":"block_size_in_bytes","type":"long","field-id":105},{"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]},"logicalType":"map"}],"doc":"Map of column id to total size on disk","default":null,"field-id":108},{"name":"value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]},"logicalType":"map"}],"doc":"Map of column id to total count, including null and NaN","default":null,"field-id":109},{"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]},"logicalType":"map"}],"doc":"Map of column id to null value count","default":null,"field-id":110},{"name":"nan_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]},"logicalType":"map"}],"doc":"Map of column id to number of NaN values in the column","default":null,"field-id":137},{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]},"logicalType":"map"}],"doc":"Map of column id to lower bound","default":null,"field-id":125},{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]},"logicalType":"map"}],"doc":"Map of column id to upper bound","default":null,"field-id":128},{"name":"key_metadata","type":["null","bytes"],"doc":"Encryption key metadata blob","default":null,"field-id":131},{"name":"split_offsets","type":["null",{"type":"array","items":"long","element-id":133}],"doc":"Splittable offsets","default":null,"field-id":132},{"name":"sort_order_id","type":["null","int"],"doc":"Sort order ID","default":null,"field-id":140}]},"field-id":2}]}"#;

/// The `manifest_entry` schema of a v2 data manifest, from
/// <https://github.com/apache/iceberg-verification/blob/8a0bf203b7df685c913a3e85c36ba5a9462df12d/reference-tables/v2/partitioned-parquet-data/metadata/a0a27bf6-f023-4840-838f-5513264f8deb-m0.avro>.
const V2_MANIFEST: &str = r#"{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int","field-id":0},{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},{"name":"data_file","type":{"type":"record","name":"r2","fields":[{"name":"content","type":"int","doc":"Contents of the file: 0=data, 1=position deletes, 2=equality deletes","field-id":134},{"name":"file_path","type":"string","doc":"Location URI with FS scheme","field-id":100},{"name":"file_format","type":"string","doc":"File format name: avro, orc, or parquet","field-id":101},{"name":"partition","type":{"type":"record","name":"r102","fields":[{"name":"category","type":["null","string"],"default":null,"field-id":1000},{"name":"event_day","type":["null",{"type":"int","logicalType":"date"}],"default":null,"field-id":1001}]},"doc":"Partition data tuple, schema based on the partition spec","field-id":102},{"name":"record_count","type":"long","doc":"Number of records in the file","field-id":103},{"name":"file_size_in_bytes","type":"long","doc":"Total file size in bytes","field-id":104},{"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]},"logicalType":"map"}],"doc":"Map of column id to total size on disk","default":null,"field-id":108},{"name":"value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]},"logicalType":"map"}],"doc":"Map of column id to total count, including null and NaN","default":null,"field-id":109},{"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]},"logicalType":"map"}],"doc":"Map of column id to null value count","default":null,"field-id":110},{"name":"nan_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]},"logicalType":"map"}],"doc":"Map of column id to number of NaN values in the column","default":null,"field-id":137},{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]},"logicalType":"map"}],"doc":"Map of column id to lower bound","default":null,"field-id":125},{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]},"logicalType":"map"}],"doc":"Map of column id to upper bound","default":null,"field-id":128},{"name":"key_metadata","type":["null","bytes"],"doc":"Encryption key metadata blob","default":null,"field-id":131},{"name":"split_offsets","type":["null",{"type":"array","items":"long","element-id":133}],"doc":"Splittable offsets","default":null,"field-id":132},{"name":"equality_ids","type":["null",{"type":"array","items":"int","element-id":136}],"doc":"Equality comparison field IDs","default":null,"field-id":135},{"name":"sort_order_id","type":["null","int"],"doc":"Sort order ID","default":null,"field-id":140},{"name":"referenced_data_file","type":["null","string"],"doc":"Fully qualified location (URI with FS scheme) of a data file that all deletes reference","default":null,"field-id":143}]},"field-id":2}]}"#;

/// The `manifest_entry` schema of v3 data and delete manifests for an
/// unpartitioned table, from
/// <https://github.com/apache/iceberg-verification/blob/8a0bf203b7df685c913a3e85c36ba5a9462df12d/reference-tables/v3/deletion-vector-parquet-data/metadata/668dbbd5-f39a-445d-8f5b-e6d75995c4b6-m0.avro>.
const V3_MANIFEST: &str = r#"{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int","field-id":0},{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},{"name":"data_file","type":{"type":"record","name":"r2","fields":[{"name":"content","type":"int","doc":"Contents of the file: 0=data, 1=position deletes, 2=equality deletes","field-id":134},{"name":"file_path","type":"string","doc":"Location URI with FS scheme","field-id":100},{"name":"file_format","type":"string","doc":"File format name: avro, orc, or parquet","field-id":101},{"name":"partition","type":{"type":"record","name":"r102","fields":[]},"doc":"Partition data tuple, schema based on the partition spec","field-id":102},{"name":"record_count","type":"long","doc":"Number of records in the file","field-id":103},{"name":"file_size_in_bytes","type":"long","doc":"Total file size in bytes","field-id":104},{"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]},"logicalType":"map"}],"doc":"Map of column id to total size on disk","default":null,"field-id":108},{"name":"value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]},"logicalType":"map"}],"doc":"Map of column id to total count, including null and NaN","default":null,"field-id":109},{"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]},"logicalType":"map"}],"doc":"Map of column id to null value count","default":null,"field-id":110},{"name":"nan_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]},"logicalType":"map"}],"doc":"Map of column id to number of NaN values in the column","default":null,"field-id":137},{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]},"logicalType":"map"}],"doc":"Map of column id to lower bound","default":null,"field-id":125},{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]},"logicalType":"map"}],"doc":"Map of column id to upper bound","default":null,"field-id":128},{"name":"key_metadata","type":["null","bytes"],"doc":"Encryption key metadata blob","default":null,"field-id":131},{"name":"split_offsets","type":["null",{"type":"array","items":"long","element-id":133}],"doc":"Splittable offsets","default":null,"field-id":132},{"name":"equality_ids","type":["null",{"type":"array","items":"int","element-id":136}],"doc":"Equality comparison field IDs","default":null,"field-id":135},{"name":"sort_order_id","type":["null","int"],"doc":"Sort order ID","default":null,"field-id":140},{"name":"first_row_id","type":["null","long"],"doc":"The first row ID assigned to the first row in the data file","default":null,"field-id":142},{"name":"referenced_data_file","type":["null","string"],"doc":"Fully qualified location (URI with FS scheme) of a data file that all deletes reference","default":null,"field-id":143},{"name":"content_offset","type":["null","long"],"doc":"The offset in the file where the content starts","default":null,"field-id":144},{"name":"content_size_in_bytes","type":["null","long"],"doc":"The length of referenced content stored in the file","default":null,"field-id":145}]},"field-id":2}]}"#;

/// The `manifest_file` schema of a v2 manifest list, from
/// <https://github.com/apache/iceberg-verification/blob/8a0bf203b7df685c913a3e85c36ba5a9462df12d/reference-tables/v2/partitioned-parquet-data/metadata/snap-464121021900750417-1-a0a27bf6-f023-4840-838f-5513264f8deb.avro>.
const V2_MANIFEST_LIST: &str = r#"{"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string","doc":"Location URI with FS scheme","field-id":500},{"name":"manifest_length","type":"long","doc":"Total file size in bytes","field-id":501},{"name":"partition_spec_id","type":"int","doc":"Spec ID used to write","field-id":502},{"name":"content","type":"int","doc":"Contents of the manifest: 0=data, 1=deletes","field-id":517},{"name":"sequence_number","type":"long","doc":"Sequence number when the manifest was added","field-id":515},{"name":"min_sequence_number","type":"long","doc":"Lowest sequence number in the manifest","field-id":516},{"name":"added_snapshot_id","type":"long","doc":"Snapshot ID that added the manifest","field-id":503},{"name":"added_files_count","type":"int","doc":"Added entry count","field-id":504},{"name":"existing_files_count","type":"int","doc":"Existing entry count","field-id":505},{"name":"deleted_files_count","type":"int","doc":"Deleted entry count","field-id":506},{"name":"added_rows_count","type":"long","doc":"Added rows count","field-id":512},{"name":"existing_rows_count","type":"long","doc":"Existing rows count","field-id":513},{"name":"deleted_rows_count","type":"long","doc":"Deleted rows count","field-id":514},{"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":[{"name":"contains_null","type":"boolean","doc":"True if any file has a null partition value","field-id":509},{"name":"contains_nan","type":["null","boolean"],"doc":"True if any file has a nan partition value","default":null,"field-id":518},{"name":"lower_bound","type":["null","bytes"],"doc":"Partition lower bound for all files","default":null,"field-id":510},{"name":"upper_bound","type":["null","bytes"],"doc":"Partition upper bound for all files","default":null,"field-id":511}]},"element-id":508}],"doc":"Summary for each partition","default":null,"field-id":507},{"name":"key_metadata","type":["null","bytes"],"doc":"Encryption key metadata blob","default":null,"field-id":519}]}"#;

/// Eight partition fields in the style Java writes them. Java sanitizes a field
/// name that isn't a valid Avro name, such as one derived from a nested column,
/// and keeps the original in `iceberg-field-name`.
const EIGHT_PARTITION_FIELDS: &str = r#"{"type":"record","name":"r102","fields":[{"name":"region","type":["null","string"],"default":null,"field-id":1000},{"name":"event_day","type":["null",{"type":"int","logicalType":"date"}],"default":null,"field-id":1001},{"name":"event_hour","type":["null","int"],"default":null,"field-id":1002},{"name":"user_id_bucket","type":["null","int"],"default":null,"field-id":1003},{"name":"user_x2Eid_trunc","type":["null","string"],"default":null,"iceberg-field-name":"user.id_trunc","field-id":1004},{"name":"country","type":["null","string"],"default":null,"field-id":1005},{"name":"device_type","type":["null","string"],"default":null,"field-id":1006},{"name":"event_year","type":["null","int"],"default":null,"field-id":1007}]}"#;

/// Avro's default sync interval, which Iceberg doesn't change.
const BLOCK_BYTES: usize = 64_000;

/// The batch size iceberg-rust reads manifests with.
const BATCH_SIZE: usize = 1024;

/// The data files a manifest's entries describe.
#[derive(Clone, Copy)]
struct Shape {
    /// The number of columns with metrics.
    metric_columns: i32,
    /// The length of string lower and upper bounds.
    string_bound_len: usize,
    /// Whether the entries are deletion vectors instead of data files.
    deletion_vectors: bool,
}

const JAVA_DEFAULTS: Shape = Shape {
    metric_columns: 100,
    string_bound_len: 16,
    deletion_vectors: false,
};

enum Kind {
    Manifest(Shape),
    ManifestList,
}

struct Case {
    name: &'static str,
    schema: String,
    kind: Kind,
    codec: Option<CompressionCodec>,
    entries: &'static [usize],
}

fn cases() -> Vec<Case> {
    let manifest = |name, schema: &str, shape, entries| Case {
        name,
        schema: schema.to_string(),
        kind: Kind::Manifest(shape),
        codec: Some(CompressionCodec::Deflate),
        entries,
    };
    vec![
        manifest("v2", V2_MANIFEST, JAVA_DEFAULTS, &[1, 10, 100, 1000, 10000]),
        Case {
            codec: None,
            ..manifest("v2_uncompressed", V2_MANIFEST, JAVA_DEFAULTS, &[1, 10000])
        },
        manifest("v1", V1_MANIFEST, JAVA_DEFAULTS, &[1, 1000]),
        manifest("v3", V3_MANIFEST, JAVA_DEFAULTS, &[1, 1000]),
        manifest(
            "v3_deletion_vectors",
            V3_MANIFEST,
            Shape {
                metric_columns: 0,
                deletion_vectors: true,
                ..JAVA_DEFAULTS
            },
            &[1, 1000],
        ),
        Case {
            name: "v2_manifest_list",
            schema: V2_MANIFEST_LIST.to_string(),
            kind: Kind::ManifestList,
            codec: Some(CompressionCodec::Deflate),
            entries: &[1, 10, 100, 1000],
        },
        manifest(
            "corner_1000_metric_columns",
            V2_MANIFEST,
            Shape {
                metric_columns: 1000,
                ..JAVA_DEFAULTS
            },
            &[1, 1000],
        ),
        manifest(
            "corner_no_metrics",
            V2_MANIFEST,
            Shape {
                metric_columns: 0,
                ..JAVA_DEFAULTS
            },
            &[1, 1000],
        ),
        manifest(
            "corner_8_partition_fields",
            &with_partition(V2_MANIFEST, EIGHT_PARTITION_FIELDS),
            JAVA_DEFAULTS,
            &[1, 1000],
        ),
        manifest(
            "corner_untruncated_string_bounds",
            V2_MANIFEST,
            Shape {
                string_bound_len: 256,
                ..JAVA_DEFAULTS
            },
            &[1, 1000],
        ),
    ]
}

/// Replaces the partition record in a manifest schema's JSON. The JSON isn't
/// parsed and written back, because `serde_json` would reorder the keys.
fn with_partition(schema: &str, partition: &str) -> String {
    let start = schema
        .find(r#"{"type":"record","name":"r102""#)
        .expect("partition record");
    let mut depth = 0;
    let end = start
        + schema[start..]
            .char_indices()
            .find_map(|(i, c)| {
                match c {
                    '{' => depth += 1,
                    '}' => depth -= 1,
                    _ => {}
                }
                (depth == 0).then_some(i + 1)
            })
            .expect("end of partition record");
    format!("{}{partition}{}", &schema[..start], &schema[end..])
}

fn write_long(out: &mut Vec<u8>, n: i64) {
    let mut v = ((n << 1) ^ (n >> 63)) as u64;
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn read_long(bytes: &[u8], pos: &mut usize) -> i64 {
    let (mut v, mut shift) = (0u64, 0);
    loop {
        let b = bytes[*pos];
        *pos += 1;
        v |= u64::from(b & 0x7f) << shift;
        if b < 0x80 {
            return (v >> 1) as i64 ^ -((v & 1) as i64);
        }
        shift += 7;
    }
}

/// An object container file header with the given metadata and sync marker.
fn header(metadata: &[(&str, &[u8])], sync: &[u8]) -> Vec<u8> {
    let mut out = b"Obj\x01".to_vec();
    write_long(&mut out, metadata.len() as i64);
    for (key, value) in metadata {
        for bytes in [key.as_bytes(), *value] {
            write_long(&mut out, bytes.len() as i64);
            out.extend_from_slice(bytes);
        }
    }
    write_long(&mut out, 0);
    out.extend_from_slice(sync);
    out
}

/// The Arrow schema `arrow-avro` reads an Avro schema as, from a file with only
/// a header.
fn arrow_schema(avro_schema: &str) -> SchemaRef {
    let file = header(&[(SCHEMA_METADATA_KEY, avro_schema.as_bytes())], &[0; 16]);
    let reader = ReaderBuilder::new().build(Cursor::new(file)).unwrap();
    let schema = reader.schema();
    Arc::new(Schema::new_with_metadata(
        schema.fields().clone(),
        HashMap::from([(SCHEMA_METADATA_KEY.to_string(), avro_schema.to_string())]),
    ))
}

/// A null or zero column for a field the benchmarks don't populate.
fn default_column(field: &Field, rows: usize) -> ArrayRef {
    if field.is_nullable() {
        return new_null_array(field.data_type(), rows);
    }
    match field.data_type() {
        DataType::Int32 => Arc::new(Int32Array::from(vec![0; rows])),
        DataType::Int64 => Arc::new(Int64Array::from(vec![0; rows])),
        other => panic!("no default for required {} of type {other}", field.name()),
    }
}

fn longs(rows: usize, f: impl Fn(usize) -> i64) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values((0..rows).map(f)))
}

fn ints(rows: usize, f: impl Fn(usize) -> i32) -> ArrayRef {
    Arc::new(Int32Array::from_iter_values((0..rows).map(f)))
}

fn strings(rows: usize, f: impl Fn(usize) -> String) -> ArrayRef {
    Arc::new(StringArray::from_iter_values((0..rows).map(f)))
}

/// A list column with `len` elements per row, whose elements are `values`.
fn list(field: &Field, rows: usize, len: usize, values: ArrayRef) -> ArrayRef {
    let DataType::List(element) = field.data_type() else {
        panic!("{} is not a list", field.name());
    };
    Arc::new(ListArray::new(
        element.clone(),
        OffsetBuffer::from_lengths(repeat_n(len, rows)),
        values,
        None,
    ))
}

/// A map column written as a list of key-value records, with an entry for each
/// of `keys` in every row, or null when there are no keys.
fn int_map(field: &Field, rows: usize, keys: &[i32], values: ArrayRef) -> ArrayRef {
    if keys.is_empty() {
        return new_null_array(field.data_type(), rows);
    }
    let DataType::List(element) = field.data_type() else {
        panic!("{} is not a list", field.name());
    };
    let DataType::Struct(entry) = element.data_type() else {
        panic!("{} entries are not records", field.name());
    };
    let key_column: ArrayRef = Arc::new(Int32Array::from_iter_values(
        (0..rows).flat_map(|_| keys.iter().copied()),
    ));
    let entries = StructArray::new(entry.clone(), vec![key_column, values], None);
    list(field, rows, keys.len(), Arc::new(entries))
}

fn long_map(
    field: &Field,
    rows: usize,
    keys: &[i32],
    value: impl Fn(usize, i32) -> i64,
) -> ArrayRef {
    let values = Int64Array::from_iter_values(
        (0..rows)
            .flat_map(|row| keys.iter().map(move |&key| (row, key)))
            .map(|(row, key)| value(row, key)),
    );
    int_map(field, rows, keys, Arc::new(values))
}

fn binary_map(
    field: &Field,
    rows: usize,
    keys: &[i32],
    value: impl Fn(usize, i32) -> Vec<u8>,
) -> ArrayRef {
    let values = BinaryArray::from_iter_values(
        (0..rows)
            .flat_map(|row| keys.iter().map(move |&key| (row, key)))
            .map(|(row, key)| value(row, key)),
    );
    int_map(field, rows, keys, Arc::new(values))
}

/// The table's columns cycle through `long`, `int`, `string`, and `double`, so
/// bounds have the sizes Iceberg's single-value serialization gives them.
fn bound(shape: &Shape, row: usize, column: i32, upper: bool) -> Vec<u8> {
    let value = row as i64 * 1000 + column as i64 + upper as i64;
    match column % 4 {
        1 => (value as i32).to_le_bytes().to_vec(),
        2 => format!("{value:0>width$}", width = shape.string_bound_len).into_bytes(),
        3 => (value as f64).to_le_bytes().to_vec(),
        _ => value.to_le_bytes().to_vec(),
    }
}

fn partition(field: &Field, rows: usize) -> ArrayRef {
    let DataType::Struct(fields) = field.data_type() else {
        panic!("partition is not a record");
    };
    if fields.is_empty() {
        return Arc::new(StructArray::new_empty_fields(rows, None));
    }
    let columns = fields
        .iter()
        .map(|f| match f.data_type() {
            DataType::Utf8 => strings(rows, |row| format!("{}-{}", f.name(), row % 16)),
            DataType::Date32 => Arc::new(Date32Array::from_iter_values(
                (0..rows).map(|row| 20_000 + (row % 30) as i32),
            )) as ArrayRef,
            DataType::Int32 => ints(rows, |row| (row % 16) as i32),
            _ => default_column(f, rows),
        })
        .collect();
    Arc::new(StructArray::new(fields.clone(), columns, None))
}

fn data_file(field: &Field, rows: usize, shape: &Shape) -> ArrayRef {
    let DataType::Struct(fields) = field.data_type() else {
        panic!("data_file is not a record");
    };
    let columns: Vec<i32> = (1..=shape.metric_columns).collect();
    let float_columns: Vec<i32> = columns.iter().copied().filter(|c| c % 4 == 3).collect();
    let dv = shape.deletion_vectors;
    let data_path = |row: usize| {
        format!(
            "s3://warehouse/db/events/data/event_day=2026-12-{:02}/00000-{row}-6f1a2b3c-4d5e-4f60-8a71-92b3c4d5e6f7-{row:05}.parquet",
            row % 28 + 1
        )
    };
    let columns = fields
        .iter()
        .map(|f| match f.name().as_str() {
            "content" => ints(rows, |_| dv as i32),
            "file_path" if dv => strings(rows, |row| {
                format!("s3://warehouse/db/events/data/deletes-{row:05}.puffin")
            }),
            "file_path" => strings(rows, data_path),
            "file_format" => strings(rows, |_| if dv { "PUFFIN" } else { "PARQUET" }.into()),
            "partition" => partition(f, rows),
            "record_count" => longs(rows, |row| if dv { 10 } else { 100_000 + row as i64 }),
            "file_size_in_bytes" => longs(rows, |row| (64 << 20) + row as i64),
            "block_size_in_bytes" => longs(rows, |_| 64 << 20),
            "column_sizes" => long_map(f, rows, &columns, |row, c| 4096 + (row as i64) + c as i64),
            "value_counts" => long_map(f, rows, &columns, |_, _| 100_000),
            "null_value_counts" => {
                long_map(f, rows, &columns, |row, c| ((row as i64) + c as i64) % 10)
            }
            "nan_value_counts" => long_map(f, rows, &float_columns, |_, _| 0),
            "lower_bounds" => binary_map(f, rows, &columns, |row, c| bound(shape, row, c, false)),
            "upper_bounds" => binary_map(f, rows, &columns, |row, c| bound(shape, row, c, true)),
            "split_offsets" if !dv => list(f, rows, 1, Arc::new(Int64Array::from(vec![4; rows]))),
            "sort_order_id" if !dv => ints(rows, |_| 0),
            "referenced_data_file" if dv => strings(rows, data_path),
            "content_offset" if dv => longs(rows, |row| 4 + row as i64 * 64),
            "content_size_in_bytes" if dv => longs(rows, |_| 64),
            _ => default_column(f, rows),
        })
        .collect();
    Arc::new(StructArray::new(fields.clone(), columns, None))
}

/// Manifest entries for added files, which inherit their snapshot IDs and
/// sequence numbers where the format version allows it.
fn manifest_entries(schema: &SchemaRef, rows: usize, shape: &Shape) -> RecordBatch {
    let columns = schema
        .fields()
        .iter()
        .map(|f| match f.name().as_str() {
            "status" => ints(rows, |_| 1),
            "snapshot_id" if !f.is_nullable() => longs(rows, |_| 5_699_608_042_525_680_694),
            "data_file" => data_file(f, rows, shape),
            _ => default_column(f, rows),
        })
        .collect();
    RecordBatch::try_new(schema.clone(), columns).unwrap()
}

/// Manifest list entries with partition summaries for two partition fields.
fn manifest_files(schema: &SchemaRef, rows: usize) -> RecordBatch {
    let columns = schema
        .fields()
        .iter()
        .map(|f| match f.name().as_str() {
            "manifest_path" => strings(rows, |row| {
                format!(
                    "s3://warehouse/db/events/metadata/a0a27bf6-f023-4840-838f-{row:012}-m0.avro"
                )
            }),
            "manifest_length" => longs(rows, |row| 7549 + row as i64),
            "sequence_number" | "min_sequence_number" => longs(rows, |row| row as i64 + 1),
            "added_snapshot_id" => longs(rows, |row| 464_121_021_900_750_417 + row as i64),
            "added_files_count" => ints(rows, |_| 1),
            "added_rows_count" => longs(rows, |_| 100_000),
            "partitions" => {
                let DataType::List(element) = f.data_type() else {
                    panic!("partitions is not a list");
                };
                let DataType::Struct(summary) = element.data_type() else {
                    panic!("partition summaries are not records");
                };
                let n = rows * 2;
                let bounds = |upper: bool| -> ArrayRef {
                    Arc::new(BinaryArray::from_iter_values((0..n).map(|i| {
                        let row = (i / 2) as i32;
                        if i % 2 == 0 {
                            format!("category-{}", row % 16 + upper as i32).into_bytes()
                        } else {
                            (20_000 + row % 30 + upper as i32).to_le_bytes().to_vec()
                        }
                    })))
                };
                let summary_columns = summary
                    .iter()
                    .map(|s| match s.name().as_str() {
                        "contains_null" => Arc::new(BooleanArray::from(vec![false; n])) as ArrayRef,
                        "contains_nan" => new_null_array(s.data_type(), n),
                        "lower_bound" => bounds(false),
                        "upper_bound" => bounds(true),
                        _ => default_column(s, n),
                    })
                    .collect();
                let summaries = StructArray::new(summary.clone(), summary_columns, None);
                list(f, rows, 2, Arc::new(summaries))
            }
            _ => default_column(f, rows),
        })
        .collect();
    RecordBatch::try_new(schema.clone(), columns).unwrap()
}

/// Writes `batch` with `arrow-avro`'s writer, which encodes the data with the
/// Avro schema in the batch's metadata but writes a header with a schema it
/// derives from the Arrow schema (<https://github.com/apache/arrow-rs/issues/12728>).
/// The header is replaced with one that holds the original schema, as an
/// Iceberg writer's would.
fn write(batch: &RecordBatch, codec: Option<CompressionCodec>, rows_per_block: usize) -> Vec<u8> {
    let mut writer = WriterBuilder::new(batch.schema().as_ref().clone())
        .with_compression(codec)
        .build::<_, AvroOcfFormat>(Vec::new())
        .unwrap();
    for offset in (0..batch.num_rows()).step_by(rows_per_block) {
        let len = rows_per_block.min(batch.num_rows() - offset);
        writer.write(&batch.slice(offset, len)).unwrap();
    }
    writer.finish().unwrap();
    let file = writer.into_inner();
    let mut pos = 4;
    let mut codec_name = Vec::new();
    loop {
        let count = read_long(&file, &mut pos);
        if count == 0 {
            break;
        }
        if count < 0 {
            // A negative count is followed by the block's size in bytes.
            read_long(&file, &mut pos);
        }
        for _ in 0..count.unsigned_abs() {
            let mut field = || {
                let len = read_long(&file, &mut pos) as usize;
                pos += len;
                &file[pos - len..pos]
            };
            let (key, value) = (field(), field());
            if key == b"avro.codec" {
                codec_name = value.to_vec();
            }
        }
    }
    let schema = batch.schema();
    let avro_schema = schema.metadata()[SCHEMA_METADATA_KEY].as_bytes();
    let mut metadata = vec![(SCHEMA_METADATA_KEY, avro_schema)];
    if !codec_name.is_empty() {
        metadata.push(("avro.codec", codec_name.as_slice()));
    }
    let mut out = header(&metadata, &file[pos..pos + 16]);
    out.extend_from_slice(&file[pos + 16..]);
    out
}

/// Writes `batch` in blocks of about [`BLOCK_BYTES`] before compression.
fn avro_file(batch: &RecordBatch, codec: Option<CompressionCodec>) -> Vec<u8> {
    let rows = batch.num_rows();
    let rows_per_block = if rows > 1 {
        let all = write(batch, None, rows).len();
        let one = write(&batch.slice(0, 1), None, 1).len();
        (BLOCK_BYTES * (rows - 1) / (all - one).max(1)).max(1)
    } else {
        1
    };
    write(batch, codec, rows_per_block)
}

fn read(file: &[u8]) -> Vec<RecordBatch> {
    ReaderBuilder::new()
        .with_batch_size(BATCH_SIZE)
        .build(Cursor::new(file))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn bench_iceberg(c: &mut Criterion) {
    let mut build = c.benchmark_group("iceberg_build_reader");
    let mut files = Vec::new();
    // Building a reader depends only on the writer schema.
    let mut built = HashSet::new();
    for case in cases() {
        let schema = arrow_schema(&case.schema);
        for &entries in case.entries {
            let batch = match &case.kind {
                Kind::Manifest(shape) => manifest_entries(&schema, entries, shape),
                Kind::ManifestList => manifest_files(&schema, entries),
            };
            let file = avro_file(&batch, case.codec);
            // Check that the file has the case's schema and holds exactly the
            // generated entries.
            let reader = ReaderBuilder::new()
                .build(Cursor::new(file.as_slice()))
                .unwrap();
            assert_eq!(
                reader.avro_header().get(SCHEMA_METADATA_KEY),
                Some(case.schema.as_bytes()),
                "{}",
                case.name
            );
            let read_back = concat_batches(&schema, &read(&file)).unwrap();
            assert_eq!(read_back.columns(), batch.columns(), "{}", case.name);
            if entries == 1 && built.insert(case.schema.clone()) {
                build.bench_function(case.name, |b| {
                    b.iter(|| {
                        ReaderBuilder::new()
                            .with_batch_size(BATCH_SIZE)
                            .build(Cursor::new(black_box(file.as_slice())))
                            .unwrap()
                    })
                });
            }
            files.push((case.name, entries, file));
        }
    }
    build.finish();

    let mut group = c.benchmark_group("iceberg_read");
    for (name, entries, file) in &files {
        group.throughput(Throughput::Elements(*entries as u64));
        group.bench_with_input(BenchmarkId::new(*name, entries), file, |b, file| {
            b.iter(|| read(black_box(file)))
        });
    }
    group.finish();
}

criterion_group!(benches, bench_iceberg);
criterion_main!(benches);
