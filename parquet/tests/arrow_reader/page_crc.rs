// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Integration tests for writing `PageHeader.crc` checksums and enforcing `require_page_crc`.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, Float64Builder, ListBuilder, StringBuilder, StructBuilder,
};
use arrow_array::{Int64Array, LargeStringArray, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Fields, Schema};
use bytes::Bytes;
use parquet::DecodeResult;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::arrow::push_decoder::{ParquetPushDecoder, ParquetPushDecoderBuilder};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::Compression;
#[cfg(all(feature = "crc", feature = "zstd"))]
use parquet::basic::ZstdLevel;
use parquet::file::properties::{ReaderProperties, WriterProperties, WriterVersion};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::serialized_reader::ReadOptionsBuilder;
use parquet::schema::types::ColumnPath;

#[cfg(feature = "crc")]
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(feature = "crc")]
use arrow_array::{Array, BooleanArray};
#[cfg(feature = "crc")]
use arrow_select::concat::concat_batches;
#[cfg(feature = "crc")]
use parquet::arrow::arrow_reader::{
    ArrowPredicateFn, RowFilter, RowSelection, RowSelectionPolicy, RowSelector,
};
#[cfg(feature = "crc")]
use parquet::basic::PageType;
#[cfg(feature = "crc")]
use parquet::file::metadata::PageIndexPolicy;
#[cfg(feature = "crc")]
use parquet::file::reader::{ChunkReader, Length};

#[cfg(feature = "async")]
use futures::TryStreamExt;
#[cfg(feature = "async")]
use parquet::arrow::ParquetRecordBatchStreamBuilder;

fn build_test_batch(num_rows: usize) -> (Arc<Schema>, RecordBatch) {
    let struct_fields: Fields = vec![
        Field::new("name", DataType::Utf8, true),
        Field::new("score", DataType::Float64, false),
        Field::new("payload", DataType::Binary, true),
    ]
    .into();
    let item_field = Arc::new(Field::new(
        "item",
        DataType::Struct(struct_fields.clone()),
        true,
    ));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
        Field::new("text", DataType::LargeUtf8, true),
        Field::new("items", DataType::List(item_field), true),
    ]));

    let ids = Int64Array::from_iter_values((0..num_rows).map(|i| i as i64));
    // Low-cardinality column to force RLE_DICTIONARY + DictionaryPage.
    let tags = StringArray::from_iter_values((0..num_rows).map(|i| match i % 4 {
        0 => "alpha",
        1 => "beta",
        2 => "gamma",
        _ => "delta",
    }));
    // High-cardinality payload spanning multiple data pages.
    let texts = LargeStringArray::from_iter((0..num_rows).map(|i| {
        if i % 17 == 0 {
            None
        } else {
            Some(format!("record-{i:06}-{}", "parquet-page-crc-".repeat(12)))
        }
    }));

    // Nested List<Struct<name, score, payload>> with nulls, empty lists, and multi-element lists
    // to exercise both repetition and definition levels.
    let struct_builder = StructBuilder::new(
        struct_fields,
        vec![
            Box::new(StringBuilder::new()),
            Box::new(Float64Builder::new()),
            Box::new(BinaryBuilder::new()),
        ],
    );
    let mut list_builder = ListBuilder::new(struct_builder);
    for i in 0..num_rows {
        if i % 11 == 0 {
            list_builder.append_null();
            continue;
        }
        let n_items = i % 4;
        for j in 0..n_items {
            let sb = list_builder.values();
            if (i + j) % 5 == 0 {
                sb.field_builder::<StringBuilder>(0).unwrap().append_null();
            } else {
                sb.field_builder::<StringBuilder>(0)
                    .unwrap()
                    .append_value(format!("item-{i}-{j}"));
            }
            sb.field_builder::<Float64Builder>(1)
                .unwrap()
                .append_value((i * 10 + j) as f64 * 0.25);
            if (i + j) % 3 == 0 {
                sb.field_builder::<BinaryBuilder>(2).unwrap().append_null();
            } else {
                sb.field_builder::<BinaryBuilder>(2)
                    .unwrap()
                    .append_value(format!("bin-{i:04}-{j:02}").as_bytes());
            }
            sb.append(true);
        }
        list_builder.append(true);
    }

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(ids),
            Arc::new(tags),
            Arc::new(texts),
            Arc::new(list_builder.finish()),
        ],
    )
    .unwrap();
    (schema, batch)
}

fn encode_parquet(batch: &RecordBatch, props: WriterProperties) -> Bytes {
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    Bytes::from(buf)
}

fn drive_push_decoder(
    mut decoder: ParquetPushDecoder,
    file: &Bytes,
) -> Result<Vec<RecordBatch>, String> {
    let mut batches = Vec::new();
    loop {
        match decoder.try_decode().map_err(|e| e.to_string())? {
            DecodeResult::NeedsData(ranges) => {
                let data = ranges
                    .iter()
                    .map(|r| file.slice(r.start as usize..r.end as usize))
                    .collect();
                decoder
                    .push_ranges(ranges, data)
                    .map_err(|e| e.to_string())?;
            }
            DecodeResult::Data(batch) => batches.push(batch),
            DecodeResult::Finished => break,
        }
    }
    Ok(batches)
}

fn read_sync(
    bytes: Bytes,
    options: ArrowReaderOptions,
    root_indices: Option<&[usize]>,
) -> Result<Vec<RecordBatch>, String> {
    let mut builder = ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, options)
        .map_err(|e| e.to_string())?;
    if let Some(roots) = root_indices {
        let mask = ProjectionMask::roots(builder.parquet_schema(), roots.iter().copied());
        builder = builder.with_projection(mask);
    }
    builder
        .build()
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())
}

fn read_push(
    bytes: &Bytes,
    options: ArrowReaderOptions,
    root_indices: Option<&[usize]>,
) -> Result<Vec<RecordBatch>, String> {
    let metadata = ArrowReaderMetadata::load(bytes, options).map_err(|e| e.to_string())?;
    let mut builder = ParquetPushDecoderBuilder::new_with_metadata(metadata);
    if let Some(roots) = root_indices {
        let mask = ProjectionMask::roots(builder.parquet_schema(), roots.iter().copied());
        builder = builder.with_projection(mask);
    }
    let decoder = builder.build().map_err(|e| e.to_string())?;
    drive_push_decoder(decoder, bytes)
}

#[cfg(feature = "async")]
fn read_async(
    bytes: Bytes,
    options: ArrowReaderOptions,
    root_indices: Option<&[usize]>,
) -> Result<Vec<RecordBatch>, String> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let cursor = tokio::io::BufReader::new(std::io::Cursor::new(bytes));
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_options(cursor, options)
            .await
            .map_err(|e| e.to_string())?;
        if let Some(roots) = root_indices {
            let mask = ProjectionMask::roots(builder.parquet_schema(), roots.iter().copied());
            builder = builder.with_projection(mask);
        }
        builder
            .build()
            .map_err(|e| e.to_string())?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| e.to_string())
    })
}

fn read_serialized_file_pages(bytes: Bytes, require_page_crc: bool) -> Result<usize, String> {
    let props = ReaderProperties::builder()
        .set_require_page_crc(require_page_crc)
        .build();
    let options = ReadOptionsBuilder::new()
        .with_reader_properties(props)
        .build();
    let reader =
        SerializedFileReader::new_with_options(bytes, options).map_err(|e| e.to_string())?;
    let mut page_count = 0usize;
    for rg_idx in 0..reader.num_row_groups() {
        let rg = reader.get_row_group(rg_idx).map_err(|e| e.to_string())?;
        for col_idx in 0..rg.num_columns() {
            let mut page_reader = rg
                .get_column_page_reader(col_idx)
                .map_err(|e| e.to_string())?;
            while page_reader
                .get_next_page()
                .map_err(|e| e.to_string())?
                .is_some()
            {
                page_count += 1;
            }
        }
    }
    Ok(page_count)
}

#[cfg(feature = "crc")]
fn supported_test_cases() -> Vec<(WriterVersion, Compression)> {
    let mut cases = vec![
        (WriterVersion::PARQUET_1_0, Compression::UNCOMPRESSED),
        (WriterVersion::PARQUET_2_0, Compression::UNCOMPRESSED),
    ];
    #[cfg(feature = "lz4")]
    {
        cases.push((WriterVersion::PARQUET_1_0, Compression::LZ4_RAW));
        cases.push((WriterVersion::PARQUET_2_0, Compression::LZ4_RAW));
    }
    #[cfg(feature = "snap")]
    {
        cases.push((WriterVersion::PARQUET_1_0, Compression::SNAPPY));
        cases.push((WriterVersion::PARQUET_2_0, Compression::SNAPPY));
    }
    #[cfg(feature = "zstd")]
    {
        cases.push((
            WriterVersion::PARQUET_1_0,
            Compression::ZSTD(ZstdLevel::default()),
        ));
        cases.push((
            WriterVersion::PARQUET_2_0,
            Compression::ZSTD(ZstdLevel::default()),
        ));
    }
    cases
}

/// ChunkReader wrapper over `Bytes` that counts every byte fetched by the reader.
#[cfg(feature = "crc")]
#[derive(Clone)]
struct CountingBytesReader {
    data: Bytes,
    bytes_read: Arc<AtomicU64>,
}

#[cfg(feature = "crc")]
impl CountingBytesReader {
    fn new(data: Bytes) -> Self {
        Self {
            data,
            bytes_read: Arc::new(AtomicU64::new(0)),
        }
    }

    fn bytes_read(&self) -> u64 {
        self.bytes_read.load(Ordering::Relaxed)
    }

    fn reset(&self) {
        self.bytes_read.store(0, Ordering::Relaxed);
    }
}

#[cfg(feature = "crc")]
impl Length for CountingBytesReader {
    fn len(&self) -> u64 {
        self.data.len() as u64
    }
}

#[cfg(feature = "crc")]
impl ChunkReader for CountingBytesReader {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let slice = self.data.slice(start as usize..);
        self.bytes_read
            .fetch_add(slice.len() as u64, Ordering::Relaxed);
        Ok(bytes::Buf::reader(slice))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.bytes_read.fetch_add(length as u64, Ordering::Relaxed);
        Ok(self.data.slice(start as usize..start as usize + length))
    }
}

#[cfg(feature = "crc")]
#[test]
fn page_crc_round_trip_v1_v2_dictionary_and_nested() {
    let (schema, batch) = build_test_batch(480);

    for (version, compression) in supported_test_cases() {
        let props = WriterProperties::builder()
            .set_writer_version(version)
            .set_compression(compression)
            .set_max_row_group_row_count(Some(240))
            .set_write_batch_size(16)
            .set_data_page_row_count_limit(40)
            .set_data_page_size_limit(2048)
            .set_dictionary_enabled(true)
            .set_write_page_crc(true)
            .build();
        let bytes = encode_parquet(&batch, props);

        // Verify metadata actually contains dictionary pages on `tag`, expected DataPage v1/v2,
        // and multiple data pages on `text`.
        let probe = ParquetRecordBatchReaderBuilder::try_new_with_options(
            bytes.clone(),
            ArrowReaderOptions::new()
                .with_offset_index_policy(PageIndexPolicy::Required)
                .with_encoding_stats_as_mask(false),
        )
        .unwrap();
        let meta = probe.metadata();
        assert_eq!(meta.num_row_groups(), 2);
        let tag_col = meta.row_group(0).column(1);
        assert!(
            tag_col.dictionary_page_offset().is_some(),
            "expected DictionaryPage on low-cardinality `tag` column ({version:?}, {compression:?})"
        );
        let expected_data_page_type = match version {
            WriterVersion::PARQUET_1_0 => PageType::DATA_PAGE,
            WriterVersion::PARQUET_2_0 => PageType::DATA_PAGE_V2,
        };
        let stats = tag_col.page_encoding_stats().unwrap();
        assert!(
            stats
                .iter()
                .any(|s| s.page_type == PageType::DICTIONARY_PAGE)
        );
        assert!(stats.iter().any(|s| s.page_type == expected_data_page_type));
        let text_pages = meta.page_index().unwrap().page_locations(0, 2).unwrap();
        assert!(
            text_pages.len() >= 3,
            "expected >= 3 data pages on `text`, got {}",
            text_pages.len()
        );

        // Low-level SerializedFileReader with require_page_crc=true verifies every page.
        let pages_read = read_serialized_file_pages(bytes.clone(), true).unwrap();
        assert!(pages_read > 0);

        // Sync Arrow reader with require_page_crc=true.
        let sync_batches = read_sync(
            bytes.clone(),
            ArrowReaderOptions::new().with_require_page_crc(true),
            None,
        )
        .unwrap_or_else(|e| {
            panic!("sync require_page_crc failed ({version:?}, {compression:?}): {e}")
        });
        assert_eq!(concat_batches(&schema, &sync_batches).unwrap(), batch);

        // Push decoder with require_page_crc=true, including rebuild via `into_builder()`.
        let push_meta = ArrowReaderMetadata::load(
            &bytes,
            ArrowReaderOptions::new().with_require_page_crc(true),
        )
        .unwrap();
        let decoder = ParquetPushDecoderBuilder::new_with_metadata(push_meta)
            .build()
            .unwrap();
        let rebuilt = decoder.into_builder().unwrap().build().unwrap();
        let push_batches = drive_push_decoder(rebuilt, &bytes).unwrap_or_else(|e| {
            panic!("push decoder require_page_crc failed ({version:?}, {compression:?}): {e}")
        });
        assert_eq!(concat_batches(&schema, &push_batches).unwrap(), batch);

        // Async Arrow reader with require_page_crc=true.
        #[cfg(feature = "async")]
        {
            let async_batches = read_async(
                bytes,
                ArrowReaderOptions::new().with_require_page_crc(true),
                None,
            )
            .unwrap_or_else(|e| {
                panic!("async require_page_crc failed ({version:?}, {compression:?}): {e}")
            });
            assert_eq!(concat_batches(&schema, &async_batches).unwrap(), batch);
        }
    }
}

#[cfg(feature = "crc")]
#[test]
fn page_crc_require_page_crc_fails_closed_on_files_without_crc() {
    let (schema, batch) = build_test_batch(120);

    // Default WriterProperties leaves write_page_crc = false.
    let props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .build();
    assert!(!props.write_page_crc(&ColumnPath::from("id")));
    assert!(!ArrowReaderOptions::new().require_page_crc());

    let legacy_bytes = encode_parquet(&batch, props);

    // Default (require_page_crc = false) reads legacy files cleanly across all readers.
    let sync_ok = read_sync(legacy_bytes.clone(), ArrowReaderOptions::new(), None).unwrap();
    assert_eq!(concat_batches(&schema, &sync_ok).unwrap(), batch);

    let push_ok = read_push(&legacy_bytes, ArrowReaderOptions::new(), None).unwrap();
    assert_eq!(concat_batches(&schema, &push_ok).unwrap(), batch);

    #[cfg(feature = "async")]
    {
        let async_ok = read_async(legacy_bytes.clone(), ArrowReaderOptions::new(), None).unwrap();
        assert_eq!(concat_batches(&schema, &async_ok).unwrap(), batch);
    }

    assert!(read_serialized_file_pages(legacy_bytes.clone(), false).unwrap() > 0);

    // require_page_crc = true fails closed across sync, async, push decoder, and low-level reader.
    let err = read_sync(
        legacy_bytes.clone(),
        ArrowReaderOptions::new().with_require_page_crc(true),
        None,
    )
    .unwrap_err();
    assert!(
        err.contains("Missing required page CRC checksum"),
        "expected missing-CRC error on sync reader, got: {err}"
    );

    // Builder-level override: enable on builder even when options had false.
    let builder_err = ParquetRecordBatchReaderBuilder::try_new(legacy_bytes.clone())
        .unwrap()
        .with_require_page_crc(true)
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap_err()
        .to_string();
    assert!(
        builder_err.contains("Missing required page CRC checksum"),
        "expected missing-CRC error on builder override, got: {builder_err}"
    );

    // Builder-level override: disable on builder even when options had true.
    let builder_override_ok: Vec<RecordBatch> =
        ParquetRecordBatchReaderBuilder::try_new_with_options(
            legacy_bytes.clone(),
            ArrowReaderOptions::new().with_require_page_crc(true),
        )
        .unwrap()
        .with_require_page_crc(false)
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        concat_batches(&schema, &builder_override_ok).unwrap(),
        batch
    );

    // Push decoder fails closed (both plain and across `into_builder()` rebuild and with RowFilter).
    let push_err = read_push(
        &legacy_bytes,
        ArrowReaderOptions::new().with_require_page_crc(true),
        None,
    )
    .unwrap_err();
    assert!(
        push_err.contains("Missing required page CRC checksum"),
        "expected missing-CRC error on push decoder, got: {push_err}"
    );

    let push_meta = ArrowReaderMetadata::load(
        &legacy_bytes,
        ArrowReaderOptions::new().with_require_page_crc(true),
    )
    .unwrap();
    let predicate_mask = ProjectionMask::roots(push_meta.parquet_schema(), [0]);
    let filter = RowFilter::new(vec![Box::new(ArrowPredicateFn::new(
        predicate_mask,
        |b: RecordBatch| {
            let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            Ok(BooleanArray::from_iter(
                ids.iter().map(|v| v.map(|x| x >= 10)),
            ))
        },
    ))]);
    let decoder = ParquetPushDecoderBuilder::new_with_metadata(push_meta)
        .with_row_filter(filter)
        .build()
        .unwrap();
    let rebuilt = decoder.into_builder().unwrap().build().unwrap();
    let filter_err = drive_push_decoder(rebuilt, &legacy_bytes).unwrap_err();
    assert!(
        filter_err.contains("Missing required page CRC checksum"),
        "expected missing-CRC error on push decoder predicate stage, got: {filter_err}"
    );

    #[cfg(feature = "async")]
    {
        let async_err = read_async(
            legacy_bytes.clone(),
            ArrowReaderOptions::new().with_require_page_crc(true),
            None,
        )
        .unwrap_err();
        assert!(
            async_err.contains("Missing required page CRC checksum"),
            "expected missing-CRC error on async reader, got: {async_err}"
        );
    }

    let low_level_err = read_serialized_file_pages(legacy_bytes, true).unwrap_err();
    assert!(
        low_level_err.contains("Missing required page CRC checksum"),
        "expected missing-CRC error on SerializedFileReader, got: {low_level_err}"
    );
}

#[cfg(feature = "crc")]
#[test]
fn page_crc_detects_single_bit_corruption_in_data_dictionary_and_nested_pages() {
    let (_, batch) = build_test_batch(320);

    for (version, compression) in supported_test_cases() {
        let props = WriterProperties::builder()
            .set_writer_version(version)
            .set_compression(compression)
            .set_write_batch_size(16)
            .set_data_page_row_count_limit(40)
            .set_data_page_size_limit(2048)
            .set_dictionary_enabled(true)
            .set_write_page_crc(true)
            .build();
        let bytes = encode_parquet(&batch, props);

        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            bytes.clone(),
            ArrowReaderOptions::new()
                .with_offset_index_policy(PageIndexPolicy::Required)
                .with_require_page_crc(true),
        )
        .unwrap();
        let meta = builder.metadata().clone();

        // 1) Flip 1 bit in the DictionaryPage payload of `tag` (col 1).
        let tag_col = meta.row_group(0).column(1);
        let dict_start = tag_col.dictionary_page_offset().unwrap() as usize;
        let first_data_offset =
            meta.page_index().unwrap().page_locations(0, 1).unwrap()[0].offset as usize;
        assert!(first_data_offset > dict_start + 8);
        let mut dict_corrupt = bytes.to_vec();
        // Last byte of the dictionary page is inside the page payload (after the Thrift header).
        dict_corrupt[first_data_offset - 1] ^= 0x01;
        let dict_corrupt = Bytes::from(dict_corrupt);

        // Even with require_page_crc=false, present PageHeader.crc is verified and rejects corruption.
        let sync_err =
            read_sync(dict_corrupt.clone(), ArrowReaderOptions::new(), Some(&[1])).unwrap_err();
        assert!(
            sync_err.contains("Page CRC checksum mismatch"),
            "expected CRC mismatch on dictionary bit-flip ({version:?}, {compression:?}), got: {sync_err}"
        );

        let push_err = read_push(
            &dict_corrupt,
            ArrowReaderOptions::new().with_require_page_crc(true),
            Some(&[1]),
        )
        .unwrap_err();
        assert!(
            push_err.contains("Page CRC checksum mismatch"),
            "expected push decoder CRC mismatch on dictionary bit-flip ({version:?}, {compression:?}), got: {push_err}"
        );

        #[cfg(feature = "async")]
        {
            let async_err = read_async(
                dict_corrupt.clone(),
                ArrowReaderOptions::new().with_require_page_crc(true),
                Some(&[1]),
            )
            .unwrap_err();
            assert!(
                async_err.contains("Page CRC checksum mismatch"),
                "expected async CRC mismatch on dictionary bit-flip ({version:?}, {compression:?}), got: {async_err}"
            );
        }

        // Deferred dictionary path: skip page 0 of `tag` and select a row in a later data page,
        // forcing `SerializedPageReader::take_deferred_dictionary` to verify the dictionary CRC.
        let tag_locs = meta.page_index().unwrap().page_locations(0, 1).unwrap();
        if tag_locs.len() >= 2 {
            let later_row = tag_locs[1].first_row_index as usize;
            let selection = RowSelection::from(vec![
                RowSelector::skip(later_row),
                RowSelector::select(1),
                RowSelector::skip(batch.num_rows() - later_row - 1),
            ]);
            let deferred_builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
                dict_corrupt,
                ArrowReaderOptions::new()
                    .with_offset_index_policy(PageIndexPolicy::Required)
                    .with_require_page_crc(true),
            )
            .unwrap();
            let mask = ProjectionMask::roots(deferred_builder.parquet_schema(), [1]);
            let deferred_err = deferred_builder
                .with_projection(mask)
                .with_row_selection(selection)
                .with_row_selection_policy(RowSelectionPolicy::Selectors)
                .build()
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap_err()
                .to_string();
            assert!(
                deferred_err.contains("Page CRC checksum mismatch"),
                "expected CRC mismatch on deferred dictionary decode ({version:?}, {compression:?}), got: {deferred_err}"
            );
        }

        // 2) Flip 1 bit in a DataPage / DataPageV2 payload of `text` (col 2, multi-page).
        let text_locs = meta.page_index().unwrap().page_locations(0, 2).unwrap();
        assert!(
            text_locs.len() >= 3,
            "expected >= 3 data pages on `text`, got {}",
            text_locs.len()
        );
        let page1 = &text_locs[1];
        let flip_pos = page1.offset as usize + page1.compressed_page_size as usize - 1;
        let mut data_corrupt = bytes.to_vec();
        data_corrupt[flip_pos] ^= 0x80;
        let data_corrupt = Bytes::from(data_corrupt);

        let err = read_sync(data_corrupt, ArrowReaderOptions::new(), Some(&[2])).unwrap_err();
        assert!(
            err.contains("Page CRC checksum mismatch"),
            "expected CRC mismatch on data page bit-flip ({version:?}, {compression:?}), got: {err}"
        );

        // 3) Flip 1 bit in a nested List<Struct<...>> leaf page (leaf col 3 = items.item.name).
        let nested_locs = meta.page_index().unwrap().page_locations(0, 3).unwrap();
        assert!(nested_locs.len() >= 2);
        let nested_page = &nested_locs[0];
        let nested_flip =
            nested_page.offset as usize + nested_page.compressed_page_size as usize - 1;
        let mut nested_corrupt = bytes.to_vec();
        nested_corrupt[nested_flip] ^= 0x04;
        let err = read_sync(
            Bytes::from(nested_corrupt),
            ArrowReaderOptions::new(),
            Some(&[3]),
        )
        .unwrap_err();
        assert!(
            err.contains("Page CRC checksum mismatch"),
            "expected CRC mismatch on nested list leaf bit-flip ({version:?}, {compression:?}), got: {err}"
        );
    }
}

#[cfg(feature = "crc")]
#[test]
fn page_crc_row_selection_with_offset_index_skips_unselected_pages() {
    let (_, batch) = build_test_batch(640);
    #[cfg(feature = "lz4")]
    let compression = Compression::LZ4_RAW;
    #[cfg(not(feature = "lz4"))]
    let compression = Compression::UNCOMPRESSED;

    // Disable dictionary on `text` so `text` has pure multi-page data pages and
    // selecting 1 row fetches only that single page.
    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(compression)
        .set_data_page_row_count_limit(40)
        .set_data_page_size_limit(1024)
        .set_column_dictionary_enabled(ColumnPath::from("text"), false)
        .set_write_page_crc(true)
        .build();
    let bytes = encode_parquet(&batch, props);

    let probe = ParquetRecordBatchReaderBuilder::try_new_with_options(
        bytes.clone(),
        ArrowReaderOptions::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .with_require_page_crc(true),
    )
    .unwrap();
    let meta = probe.metadata().clone();
    assert_eq!(meta.num_row_groups(), 1);
    let text_col_idx = 2usize;
    let text_chunk_len = meta.row_group(0).column(text_col_idx).byte_range().1;
    let text_pages = meta
        .page_index()
        .unwrap()
        .page_locations(0, text_col_idx)
        .unwrap();
    assert!(
        text_pages.len() >= 8,
        "expected >= 8 data pages on `text`, got {}",
        text_pages.len()
    );

    let target_page_idx = 5usize;
    let target_row = text_pages[target_page_idx].first_row_index as usize + 3;
    let expected_text = batch
        .column(text_col_idx)
        .as_any()
        .downcast_ref::<LargeStringArray>()
        .unwrap()
        .value(target_row)
        .to_string();

    let make_selection = || {
        RowSelection::from(vec![
            RowSelector::skip(target_row),
            RowSelector::select(1),
            RowSelector::skip(batch.num_rows() - target_row - 1),
        ])
    };

    // 1) Read ONLY `target_row` from `text` via RowSelection + OffsetIndex + require_page_crc(true)
    //    and verify fetched bytes equal the single selected page.
    let counting = CountingBytesReader::new(bytes.clone());
    let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
        counting.clone(),
        ArrowReaderOptions::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .with_require_page_crc(true),
    )
    .unwrap();
    // Reset counter after footer + page index load so we measure only data page I/O.
    counting.reset();
    let mask = ProjectionMask::roots(builder.parquet_schema(), [text_col_idx]);
    let batches: Vec<RecordBatch> = builder
        .with_projection(mask)
        .with_row_selection(make_selection())
        .with_row_selection_policy(RowSelectionPolicy::Selectors)
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let fetched = counting.bytes_read();
    let expected_page_bytes = text_pages[target_page_idx].compressed_page_size as u64;
    assert_eq!(
        fetched, expected_page_bytes,
        "RowSelection + OffsetIndex must fetch only the selected page ({expected_page_bytes} B), not the full chunk ({text_chunk_len} B); fetched {fetched} B"
    );
    assert!(fetched * 4 < text_chunk_len);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .unwrap()
            .value(0),
        expected_text
    );

    let read_selected_sync = |data: Bytes| -> Result<Vec<RecordBatch>, String> {
        let b = ParquetRecordBatchReaderBuilder::try_new_with_options(
            data,
            ArrowReaderOptions::new()
                .with_page_index_policy(PageIndexPolicy::Required)
                .with_require_page_crc(true),
        )
        .map_err(|e| e.to_string())?;
        let mask = ProjectionMask::roots(b.parquet_schema(), [text_col_idx]);
        b.with_projection(mask)
            .with_row_selection(make_selection())
            .with_row_selection_policy(RowSelectionPolicy::Selectors)
            .build()
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())
    };

    let read_selected_push = |data: &Bytes| -> Result<Vec<RecordBatch>, String> {
        let md = ArrowReaderMetadata::load(
            data,
            ArrowReaderOptions::new()
                .with_page_index_policy(PageIndexPolicy::Required)
                .with_require_page_crc(true),
        )
        .map_err(|e| e.to_string())?;
        let mask = ProjectionMask::roots(md.parquet_schema(), [text_col_idx]);
        let decoder = ParquetPushDecoderBuilder::new_with_metadata(md)
            .with_projection(mask)
            .with_row_selection(make_selection())
            .with_row_selection_policy(RowSelectionPolicy::Selectors)
            .build()
            .map_err(|e| e.to_string())?;
        drive_push_decoder(decoder, data)
    };

    // 2) Flip 1 bit in SKIPPED page 1: selecting `target_row` (in page 5) must still succeed
    //    because page 1 is never fetched or decoded.
    let skipped = &text_pages[1];
    let mut skipped_corrupt = bytes.to_vec();
    skipped_corrupt[skipped.offset as usize + skipped.compressed_page_size as usize - 1] ^= 0x01;
    let skipped_corrupt = Bytes::from(skipped_corrupt);

    for ok_batches in [
        read_selected_sync(skipped_corrupt.clone()).unwrap(),
        read_selected_push(&skipped_corrupt).unwrap(),
    ] {
        assert_eq!(ok_batches.len(), 1);
        assert_eq!(
            ok_batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .unwrap()
                .value(0),
            expected_text
        );
    }

    #[cfg(feature = "async")]
    {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let async_ok: Vec<RecordBatch> = rt
            .block_on(async {
                let cursor = tokio::io::BufReader::new(std::io::Cursor::new(skipped_corrupt));
                let b = ParquetRecordBatchStreamBuilder::new_with_options(
                    cursor,
                    ArrowReaderOptions::new()
                        .with_page_index_policy(PageIndexPolicy::Required)
                        .with_require_page_crc(true),
                )
                .await
                .unwrap();
                let mask = ProjectionMask::roots(b.parquet_schema(), [text_col_idx]);
                b.with_projection(mask)
                    .with_row_selection(make_selection())
                    .with_row_selection_policy(RowSelectionPolicy::Selectors)
                    .build()
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
            })
            .unwrap();
        assert_eq!(async_ok.len(), 1);
        assert_eq!(
            async_ok[0]
                .column(0)
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .unwrap()
                .value(0),
            expected_text
        );
    }

    // 3) Flip 1 bit in FETCHED page 5: selecting `target_row` must fail closed with CRC mismatch.
    let target = &text_pages[target_page_idx];
    let mut target_corrupt = bytes.to_vec();
    target_corrupt[target.offset as usize + target.compressed_page_size as usize - 1] ^= 0x01;
    let target_corrupt = Bytes::from(target_corrupt);

    let sync_err = read_selected_sync(target_corrupt.clone()).unwrap_err();
    assert!(
        sync_err.contains("Page CRC checksum mismatch"),
        "expected sync CRC mismatch on selected page, got: {sync_err}"
    );
    let push_err = read_selected_push(&target_corrupt).unwrap_err();
    assert!(
        push_err.contains("Page CRC checksum mismatch"),
        "expected push decoder CRC mismatch on selected page, got: {push_err}"
    );

    #[cfg(feature = "async")]
    {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let async_err = rt
            .block_on(async {
                let cursor = tokio::io::BufReader::new(std::io::Cursor::new(target_corrupt));
                let b = ParquetRecordBatchStreamBuilder::new_with_options(
                    cursor,
                    ArrowReaderOptions::new()
                        .with_page_index_policy(PageIndexPolicy::Required)
                        .with_require_page_crc(true),
                )
                .await
                .unwrap();
                let mask = ProjectionMask::roots(b.parquet_schema(), [text_col_idx]);
                b.with_projection(mask)
                    .with_row_selection(make_selection())
                    .with_row_selection_policy(RowSelectionPolicy::Selectors)
                    .build()
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
            })
            .unwrap_err()
            .to_string();
        assert!(
            async_err.contains("Page CRC checksum mismatch"),
            "expected async CRC mismatch on selected page, got: {async_err}"
        );
    }
}

#[cfg(feature = "crc")]
#[test]
fn page_crc_per_column_override() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("crc_col", DataType::Int64, false),
        Field::new("plain_col", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(0..64)),
            Arc::new(Int64Array::from_iter_values(100..164)),
        ],
    )
    .unwrap();

    let props = WriterProperties::builder()
        .set_write_page_crc(false)
        .set_column_write_page_crc(ColumnPath::from("crc_col"), true)
        .build();
    let bytes = encode_parquet(&batch, props);

    // Projecting only the CRC-enabled column succeeds with require_page_crc=true.
    let ok = read_sync(
        bytes.clone(),
        ArrowReaderOptions::new().with_require_page_crc(true),
        Some(&[0]),
    )
    .unwrap();
    assert_eq!(ok.iter().map(RecordBatch::num_rows).sum::<usize>(), 64);

    // Projecting the non-CRC column fails closed with require_page_crc=true.
    let err = read_sync(
        bytes,
        ArrowReaderOptions::new().with_require_page_crc(true),
        Some(&[1]),
    )
    .unwrap_err();
    assert!(
        err.contains("Missing required page CRC checksum"),
        "expected missing-CRC error on plain_col, got: {err}"
    );
}

#[cfg(not(feature = "crc"))]
#[test]
fn page_crc_without_crc_feature_returns_clear_error() {
    let (_, batch) = build_test_batch(64);

    // Writing with write_page_crc=true without the `crc` feature fails up front on writer creation.
    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::UNCOMPRESSED)
        .set_write_page_crc(true)
        .build();
    let mut buf = Vec::new();
    let write_err = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))
        .unwrap_err()
        .to_string();
    assert!(
        write_err.contains("Cannot write page CRC: `crc` feature is not enabled"),
        "unexpected write error without `crc` feature: {write_err}"
    );

    // Per-column write_page_crc=true also fails up front without the `crc` feature.
    let per_col_props = WriterProperties::builder()
        .set_column_write_page_crc(ColumnPath::from("id"), true)
        .build();
    let mut buf = Vec::new();
    let per_col_err = ArrowWriter::try_new(&mut buf, batch.schema(), Some(per_col_props))
        .unwrap_err()
        .to_string();
    assert!(
        per_col_err.contains("Cannot write page CRC: `crc` feature is not enabled"),
        "unexpected per-column write error without `crc` feature: {per_col_err}"
    );

    // Reading with require_page_crc=true without the `crc` feature fails with a configuration error.
    let plain_bytes = encode_parquet(
        &batch,
        WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .build(),
    );

    let sync_err = read_sync(
        plain_bytes.clone(),
        ArrowReaderOptions::new().with_require_page_crc(true),
        None,
    )
    .unwrap_err();
    assert!(
        sync_err.contains("Cannot enforce required page CRC: `crc` feature is not enabled"),
        "unexpected sync read error without `crc` feature: {sync_err}"
    );

    let push_err = read_push(
        &plain_bytes,
        ArrowReaderOptions::new().with_require_page_crc(true),
        None,
    )
    .unwrap_err();
    assert!(
        push_err.contains("Cannot enforce required page CRC: `crc` feature is not enabled"),
        "unexpected push decoder error without `crc` feature: {push_err}"
    );

    #[cfg(feature = "async")]
    {
        let async_err = read_async(
            plain_bytes.clone(),
            ArrowReaderOptions::new().with_require_page_crc(true),
            None,
        )
        .unwrap_err();
        assert!(
            async_err.contains("Cannot enforce required page CRC: `crc` feature is not enabled"),
            "unexpected async read error without `crc` feature: {async_err}"
        );

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let dict_err = rt
            .block_on(async {
                let mut builder = ParquetRecordBatchStreamBuilder::new_with_options(
                    tokio::io::BufReader::new(std::io::Cursor::new(plain_bytes.clone())),
                    ArrowReaderOptions::new().with_require_page_crc(true),
                )
                .await
                .unwrap();
                builder.get_column_chunk_dictionary(0, 1).await
            })
            .unwrap_err()
            .to_string();
        assert!(
            dict_err.contains("Cannot enforce required page CRC: `crc` feature is not enabled"),
            "unexpected get_column_chunk_dictionary error without `crc` feature: {dict_err}"
        );
    }

    let low_level_err = read_serialized_file_pages(plain_bytes, true).unwrap_err();
    assert!(
        low_level_err.contains("Cannot enforce required page CRC: `crc` feature is not enabled"),
        "unexpected SerializedFileReader error without `crc` feature: {low_level_err}"
    );
}

#[cfg(all(feature = "crc", feature = "async"))]
#[test]
fn page_crc_async_get_column_chunk_dictionary_enforces_require_page_crc() {
    use arrow_array::BinaryArray;

    let (_, batch) = build_test_batch(120);

    let legacy_bytes = encode_parquet(
        &batch,
        WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(true)
            .build(),
    );
    let crc_bytes = encode_parquet(
        &batch,
        WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(true)
            .set_write_page_crc(true)
            .build(),
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        // 1) Un-CRC'd file with require_page_crc=false succeeds.
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_options(
            tokio::io::BufReader::new(std::io::Cursor::new(legacy_bytes.clone())),
            ArrowReaderOptions::new(),
        )
        .await
        .unwrap();
        let dict = builder
            .get_column_chunk_dictionary(0, 1)
            .await
            .unwrap()
            .unwrap();
        let dict = dict.as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(dict.len(), 4);

        // 2) Un-CRC'd file with ArrowReaderOptions::with_require_page_crc(true) fails closed.
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_options(
            tokio::io::BufReader::new(std::io::Cursor::new(legacy_bytes.clone())),
            ArrowReaderOptions::new().with_require_page_crc(true),
        )
        .await
        .unwrap();
        let err = builder
            .get_column_chunk_dictionary(0, 1)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Missing required page CRC checksum"),
            "expected missing-CRC error from get_column_chunk_dictionary, got: {err}"
        );

        // 3) Builder-level override with_require_page_crc(true) also fails closed.
        let mut builder = ParquetRecordBatchStreamBuilder::new(tokio::io::BufReader::new(
            std::io::Cursor::new(legacy_bytes),
        ))
        .await
        .unwrap()
        .with_require_page_crc(true);
        let err = builder
            .get_column_chunk_dictionary(0, 1)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Missing required page CRC checksum"),
            "expected missing-CRC error from builder override get_column_chunk_dictionary, got: {err}"
        );

        // 4) CRC'd file with require_page_crc=true succeeds.
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_options(
            tokio::io::BufReader::new(std::io::Cursor::new(crc_bytes.clone())),
            ArrowReaderOptions::new().with_require_page_crc(true),
        )
        .await
        .unwrap();
        let dict = builder
            .get_column_chunk_dictionary(0, 1)
            .await
            .unwrap()
            .unwrap();
        let dict = dict.as_any().downcast_ref::<BinaryArray>().unwrap();
        let values: Vec<&[u8]> = dict.iter().map(|v| v.unwrap()).collect();
        assert_eq!(
            values,
            vec![
                b"alpha".as_slice(),
                b"beta".as_slice(),
                b"gamma".as_slice(),
                b"delta".as_slice(),
            ]
        );

        // 5) Flipping 1 bit in the CRC'd dictionary page fails closed with CRC mismatch.
        let tag_col = builder.metadata().row_group(0).column(1);
        let data_start = tag_col.data_page_offset() as usize;
        let mut corrupt = crc_bytes.to_vec();
        corrupt[data_start - 1] ^= 0x01;
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_options(
            tokio::io::BufReader::new(std::io::Cursor::new(Bytes::from(corrupt))),
            ArrowReaderOptions::new().with_require_page_crc(true),
        )
        .await
        .unwrap();
        let err = builder
            .get_column_chunk_dictionary(0, 1)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Page CRC checksum mismatch"),
            "expected CRC mismatch from get_column_chunk_dictionary, got: {err}"
        );
    });
}

#[cfg(all(feature = "crc", feature = "encryption"))]
#[test]
fn page_crc_with_modular_encryption_gcm_and_ctr() {
    use parquet::encryption::decrypt::FileDecryptionProperties;
    use parquet::encryption::encrypt::{FileEncryptionProperties, ParquetCipher};

    let (schema, batch) = build_test_batch(240);
    let footer_key = b"0123456789012345".to_vec();
    let decryption = FileDecryptionProperties::builder(footer_key.clone())
        .build()
        .unwrap();

    for cipher in [ParquetCipher::AesGcmV1, ParquetCipher::AesGcmCtrV1] {
        for (version, compression) in supported_test_cases() {
            let encryption = FileEncryptionProperties::builder(footer_key.clone())
                .with_algorithm(cipher)
                .build()
                .unwrap();
            let props = WriterProperties::builder()
                .set_writer_version(version)
                .set_compression(compression)
                .set_write_batch_size(16)
                .set_data_page_row_count_limit(40)
                .set_data_page_size_limit(2048)
                .set_dictionary_enabled(true)
                .set_write_page_crc(true)
                .with_file_encryption_properties(encryption)
                .build();
            let bytes = encode_parquet(&batch, props);

            let read_opts = || {
                ArrowReaderOptions::new()
                    .with_file_decryption_properties(Arc::clone(&decryption))
                    .with_offset_index_policy(PageIndexPolicy::Required)
                    .with_require_page_crc(true)
            };

            // Sync, push decoder, and async readers all round-trip with require_page_crc=true.
            let sync_batches = read_sync(bytes.clone(), read_opts(), None).unwrap_or_else(|e| {
                panic!("encrypted sync round-trip failed ({cipher:?}, {version:?}, {compression:?}): {e}")
            });
            assert_eq!(concat_batches(&schema, &sync_batches).unwrap(), batch);

            let push_batches = read_push(&bytes, read_opts(), None).unwrap_or_else(|e| {
                panic!("encrypted push round-trip failed ({cipher:?}, {version:?}, {compression:?}): {e}")
            });
            assert_eq!(concat_batches(&schema, &push_batches).unwrap(), batch);

            #[cfg(feature = "async")]
            {
                let async_batches =
                    read_async(bytes.clone(), read_opts(), None).unwrap_or_else(|e| {
                        panic!(
                            "encrypted async round-trip failed ({cipher:?}, {version:?}, {compression:?}): {e}"
                        )
                    });
                assert_eq!(concat_batches(&schema, &async_batches).unwrap(), batch);

                // Async get_column_chunk_dictionary also verifies encrypted dictionary page CRC.
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let dict_len = rt.block_on(async {
                    let mut b = ParquetRecordBatchStreamBuilder::new_with_options(
                        tokio::io::BufReader::new(std::io::Cursor::new(bytes.clone())),
                        read_opts(),
                    )
                    .await
                    .unwrap();
                    b.get_column_chunk_dictionary(0, 1)
                        .await
                        .unwrap()
                        .unwrap()
                        .len()
                });
                assert_eq!(dict_len, 4);
            }

            // Flip 1 bit in an encrypted data page body: both AES_GCM_V1 and unauthenticated
            // AES_GCM_CTR_V1 must fail closed with CRC mismatch before decryption.
            let meta = ArrowReaderMetadata::load(&bytes, read_opts()).unwrap();
            let text_locs = meta
                .metadata()
                .page_index()
                .unwrap()
                .page_locations(0, 2)
                .unwrap();
            let page0 = &text_locs[0];
            let flip_pos = page0.offset as usize + page0.compressed_page_size as usize - 1;
            let mut tampered_data = bytes.to_vec();
            tampered_data[flip_pos] ^= 0x01;
            let err = read_sync(Bytes::from(tampered_data), read_opts(), Some(&[2])).unwrap_err();
            assert!(
                err.contains("Page CRC checksum mismatch"),
                "expected CRC mismatch on encrypted data page tamper ({cipher:?}, {version:?}, {compression:?}), got: {err}"
            );

            // Flip 1 bit in the encrypted dictionary page body of `tag` (col 1).
            let first_tag_data = meta
                .metadata()
                .page_index()
                .unwrap()
                .page_locations(0, 1)
                .unwrap()[0]
                .offset as usize;
            let mut tampered_dict = bytes.to_vec();
            tampered_dict[first_tag_data - 1] ^= 0x01;
            let err = read_sync(Bytes::from(tampered_dict), read_opts(), Some(&[1])).unwrap_err();
            assert!(
                err.contains("Page CRC checksum mismatch"),
                "expected CRC mismatch on encrypted dictionary page tamper ({cipher:?}, {version:?}, {compression:?}), got: {err}"
            );
        }

        // Encrypted file without write_page_crc fails closed under require_page_crc=true
        // and reads cleanly under require_page_crc=false.
        let encryption = FileEncryptionProperties::builder(footer_key.clone())
            .with_algorithm(cipher)
            .build()
            .unwrap();
        let un_crc_bytes = encode_parquet(
            &batch,
            WriterProperties::builder()
                .set_compression(Compression::UNCOMPRESSED)
                .with_file_encryption_properties(encryption)
                .build(),
        );
        let ok = read_sync(
            un_crc_bytes.clone(),
            ArrowReaderOptions::new().with_file_decryption_properties(Arc::clone(&decryption)),
            None,
        )
        .unwrap();
        assert_eq!(concat_batches(&schema, &ok).unwrap(), batch);

        let err = read_sync(
            un_crc_bytes,
            ArrowReaderOptions::new()
                .with_file_decryption_properties(Arc::clone(&decryption))
                .with_require_page_crc(true),
            None,
        )
        .unwrap_err();
        assert!(
            err.contains("Missing required page CRC checksum"),
            "expected missing-CRC error on encrypted file without CRCs ({cipher:?}), got: {err}"
        );
    }
}
