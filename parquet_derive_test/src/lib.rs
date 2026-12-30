// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Tests for the `parquet_derive` procedural macros.

#![doc(
    html_logo_url = "https://raw.githubusercontent.com/apache/parquet-format/25f05e73d8cd7f5c83532ce51cb4f4de8ba5f2a2/logo/parquet-logos_1.svg",
    html_favicon_url = "https://raw.githubusercontent.com/apache/parquet-format/25f05e73d8cd7f5c83532ce51cb4f4de8ba5f2a2/logo/parquet-logos_1.svg"
)]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![allow(clippy::approx_constant)]

use parquet_derive::{ParquetRecordReader, ParquetRecordWriter};
use std::sync::Arc;

#[derive(ParquetRecordWriter)]
#[expect(
    clippy::ref_option_ref,
    reason = "the point of this struct is to cover every field type the derive supports, including `&Option<&T>`"
)]
struct ACompleteRecord<'a> {
    pub a_bool: bool,
    pub a_str: &'a str,
    pub a_string: String,
    pub a_borrowed_string: &'a String,
    pub a_arc_str: Arc<str>,
    pub maybe_a_str: Option<&'a str>,
    pub maybe_a_string: Option<String>,
    pub maybe_a_arc_str: Option<Arc<str>>,
    pub i16: i16,
    pub i32: i32,
    pub u64: u64,
    pub maybe_u8: Option<u8>,
    pub maybe_i16: Option<i16>,
    pub maybe_u32: Option<u32>,
    pub maybe_usize: Option<usize>,
    pub isize: isize,
    pub float: f32,
    pub double: f64,
    pub maybe_float: Option<f32>,
    pub maybe_double: Option<f64>,
    pub borrowed_maybe_a_string: &'a Option<String>,
    pub borrowed_maybe_a_str: &'a Option<&'a str>,
    pub now: chrono::NaiveDateTime,
    pub uuid: uuid::Uuid,
    pub byte_vec: Vec<u8>,
    pub maybe_byte_vec: Option<Vec<u8>>,
    pub borrowed_byte_vec: &'a [u8],
    pub borrowed_maybe_byte_vec: &'a Option<Vec<u8>>,
    pub borrowed_maybe_borrowed_byte_vec: &'a Option<&'a [u8]>,
    pub jiff_date: jiff::civil::Date,
    pub maybe_jiff_date: Option<jiff::civil::Date>,
    pub jiff_date_time: jiff::civil::DateTime,
    pub maybe_jiff_date_time: Option<jiff::civil::DateTime>,
}

#[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
struct APartiallyCompleteRecord {
    pub bool: bool,
    pub string: String,
    pub i16: i16,
    pub i32: i32,
    pub u64: u64,
    pub isize: isize,
    pub float: f32,
    pub double: f64,
    pub now: chrono::NaiveDateTime,
    pub date: chrono::NaiveDate,
    pub uuid: uuid::Uuid,
    pub byte_vec: Vec<u8>,
    pub jiff_date: jiff::civil::Date,
    pub jiff_date_time: jiff::civil::DateTime,
}

// This struct has OPTIONAL columns
// If these fields are guaranteed to be valid
// we can load this struct into APartiallyCompleteRecord
#[derive(PartialEq, ParquetRecordWriter, Debug)]
struct APartiallyOptionalRecord {
    pub bool: bool,
    pub string: String,
    pub i16: Option<i16>,
    pub i32: Option<i32>,
    pub u64: Option<u64>,
    pub isize: isize,
    pub float: f32,
    pub double: f64,
    pub now: chrono::NaiveDateTime,
    pub date: chrono::NaiveDate,
    pub uuid: uuid::Uuid,
    pub byte_vec: Vec<u8>,
    pub jiff_date: jiff::civil::Date,
    pub jiff_date_time: Option<jiff::civil::DateTime>,
}

// This struct removes several fields from the "APartiallyCompleteRecord",
// and it shuffles the fields.
// we should still be able to load it from APartiallyCompleteRecord parquet file
#[derive(PartialEq, ParquetRecordReader, Debug)]
struct APrunedRecord {
    pub bool: bool,
    pub string: String,
    pub byte_vec: Vec<u8>,
    pub float: f32,
    pub double: f64,
    pub i16: i16,
    pub i32: i32,
    pub u64: u64,
    pub isize: isize,
}

// This struct has a field declared with a raw identifier,
// which maps to a parquet column named without the `r#` prefix
// (e.g. a column named `type`, as written by other tools)
#[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
struct ARecordWithRawIdentifiers {
    pub r#type: i32,
    pub count: i32,
}

#[cfg(test)]
mod tests {
    use super::*;

    use chrono::SubsecRound;
    use std::{env, fs, io::Write, sync::Arc};

    use parquet::file::{reader::FileReader, serialized_reader::SerializedFileReader};
    use parquet::{
        file::writer::SerializedFileWriter,
        record::{RecordReader, RecordWriter},
        schema::parser::parse_message_type,
    };
    use parquet_derive::{ParquetRecordReader, ParquetRecordWriter};

    #[test]
    fn test_parquet_derive_hello() {
        let file = get_temp_file("test_parquet_derive_hello", &[]);

        // The schema is not required, but this tests that the generated
        // schema agrees with what one would write by hand.
        let schema_str = "message rust_schema {
            REQUIRED boolean         a_bool;
            REQUIRED BINARY          a_str (STRING);
            REQUIRED BINARY          a_string (STRING);
            REQUIRED BINARY          a_borrowed_string (STRING);
            REQUIRED BINARY          a_arc_str (STRING);
            OPTIONAL BINARY          maybe_a_str (STRING);
            OPTIONAL BINARY          maybe_a_string (STRING);
            OPTIONAL BINARY          maybe_a_arc_str (STRING);
            REQUIRED INT32           i16 (INTEGER(16,true));
            REQUIRED INT32           i32;
            REQUIRED INT64           u64 (INTEGER(64,false));
            OPTIONAL INT32           maybe_u8 (INTEGER(8,false));
            OPTIONAL INT32           maybe_i16 (INTEGER(16,true));
            OPTIONAL INT32           maybe_u32 (INTEGER(32,false));
            OPTIONAL INT64           maybe_usize (INTEGER(64,false));
            REQUIRED INT64           isize (INTEGER(64,true));
            REQUIRED FLOAT           float;
            REQUIRED DOUBLE          double;
            OPTIONAL FLOAT           maybe_float;
            OPTIONAL DOUBLE          maybe_double;
            OPTIONAL BINARY          borrowed_maybe_a_string (STRING);
            OPTIONAL BINARY          borrowed_maybe_a_str (STRING);
            REQUIRED INT64           now (TIMESTAMP_MILLIS);
            REQUIRED FIXED_LEN_BYTE_ARRAY (16) uuid (UUID);
            REQUIRED BINARY          byte_vec;
            OPTIONAL BINARY          maybe_byte_vec;
            REQUIRED BINARY          borrowed_byte_vec;
            OPTIONAL BINARY          borrowed_maybe_byte_vec;
            OPTIONAL BINARY          borrowed_maybe_borrowed_byte_vec;
            REQUIRED INT32           jiff_date (DATE);
            OPTIONAL INT32           maybe_jiff_date (DATE);
            REQUIRED INT64           jiff_date_time (TIMESTAMP(MILLIS,false));
            OPTIONAL INT64           maybe_jiff_date_time (TIMESTAMP(MILLIS,false));
        }";

        let schema = Arc::new(parse_message_type(schema_str).unwrap());

        let a_str = "hello mother".to_owned();
        let a_borrowed_string = "cool news".to_owned();
        let a_arc_str: Arc<str> = "hello arc".into();
        let maybe_a_string = Some("it's true, I'm a string".to_owned());
        let maybe_a_str = Some(&a_str[..]);
        let maybe_a_arc_str = Some(a_arc_str.clone());
        let borrowed_byte_vec = vec![0x68, 0x69, 0x70];
        let borrowed_maybe_byte_vec = Some(vec![0x71, 0x72]);
        let borrowed_maybe_borrowed_byte_vec = Some(&borrowed_byte_vec[..]);
        let jiff_date = jiff::civil::date(2026, 12, 24);
        let maybe_jiff_date = Some(jiff_date);
        let jiff_date_time = jiff::civil::datetime(2026, 12, 28, 9, 41, 0, 0);
        let maybe_jiff_date_time = Some(jiff_date_time);

        let drs: Vec<ACompleteRecord> = vec![ACompleteRecord {
            a_bool: true,
            a_str: &a_str[..],
            a_string: "hello father".into(),
            a_borrowed_string: &a_borrowed_string,
            a_arc_str,
            maybe_a_str: Some(&a_str[..]),
            maybe_a_string: Some(a_str.clone()),
            maybe_a_arc_str,
            i16: -45,
            i32: 456,
            u64: 4563424,
            maybe_u8: None,
            maybe_i16: Some(3),
            maybe_u32: None,
            maybe_usize: Some(4456),
            isize: -365,
            float: 3.5,
            double: f64::NAN,
            maybe_float: None,
            maybe_double: Some(f64::MAX),
            borrowed_maybe_a_string: &maybe_a_string,
            borrowed_maybe_a_str: &maybe_a_str,
            now: chrono::Utc::now().naive_local(),
            uuid: uuid::Uuid::new_v4(),
            byte_vec: vec![0x65, 0x66, 0x67],
            maybe_byte_vec: Some(vec![0x88, 0x89, 0x90]),
            borrowed_byte_vec: &borrowed_byte_vec,
            borrowed_maybe_byte_vec: &borrowed_maybe_byte_vec,
            borrowed_maybe_borrowed_byte_vec: &borrowed_maybe_borrowed_byte_vec,
            jiff_date,
            maybe_jiff_date,
            jiff_date_time,
            maybe_jiff_date_time,
        }];

        let generated_schema = drs.as_slice().schema().unwrap();

        assert_eq!(&schema, &generated_schema);

        let props = Default::default();
        let mut writer = SerializedFileWriter::new(file, generated_schema, props).unwrap();

        let mut row_group = writer.next_row_group().unwrap();
        drs.as_slice().write_to_row_group(&mut row_group).unwrap();
        row_group.close().unwrap();
        writer.close().unwrap();
    }

    #[test]
    fn test_parquet_derive_read_write_combined() {
        let file = get_temp_file("test_parquet_derive_combined", &[]);
        let jiff_date = jiff::civil::date(2026, 12, 24);
        let jiff_date_time = jiff::civil::datetime(1960, 12, 28, 9, 41, 0, 0);
        let mut drs: Vec<APartiallyCompleteRecord> = vec![APartiallyCompleteRecord {
            bool: true,
            string: "a string".into(),
            i16: -45,
            i32: 456,
            u64: 4563424,
            isize: -365,
            float: 3.5,
            double: f64::NAN,
            now: chrono::Utc::now().naive_local(),
            date: chrono::naive::NaiveDate::from_ymd_opt(2015, 3, 14).unwrap(),
            uuid: uuid::Uuid::new_v4(),
            byte_vec: vec![0x65, 0x66, 0x67],
            jiff_date,
            jiff_date_time,
        }];

        let mut out: Vec<APartiallyCompleteRecord> = Vec::new();

        let generated_schema = drs.as_slice().schema().unwrap();

        let props = Default::default();
        let mut writer =
            SerializedFileWriter::new(file.try_clone().unwrap(), generated_schema, props).unwrap();

        let mut row_group = writer.next_row_group().unwrap();
        drs.as_slice().write_to_row_group(&mut row_group).unwrap();
        row_group.close().unwrap();
        writer.close().unwrap();

        let reader = SerializedFileReader::new(file).unwrap();

        let mut row_group = reader.get_row_group(0).unwrap();
        out.read_from_row_group(&mut *row_group, 1).unwrap();

        // correct for rounding error when writing milliseconds

        drs[0].now = drs[0].now.trunc_subsecs(3);

        assert!(out[0].double.is_nan()); // these three lines are necessary because NAN != NAN
        out[0].double = 0.;
        drs[0].double = 0.;

        assert_eq!(drs[0], out[0]);
    }

    #[test]
    fn test_parquet_derive_read_optional_but_valid_column() {
        let file = get_temp_file("test_parquet_derive_read_optional", &[]);
        let drs = vec![APartiallyOptionalRecord {
            bool: true,
            string: "a string".into(),
            i16: Some(-45),
            i32: Some(456),
            u64: Some(4563424),
            isize: -365,
            float: 3.5,
            double: f64::NAN,
            now: chrono::Utc::now().naive_local(),
            date: chrono::naive::NaiveDate::from_ymd_opt(2015, 3, 14).unwrap(),
            uuid: uuid::Uuid::new_v4(),
            byte_vec: vec![0x65, 0x66, 0x67],
            jiff_date: jiff::civil::date(2026, 12, 24),
            jiff_date_time: Some(jiff::civil::datetime(2026, 12, 28, 9, 41, 0, 0)),
        }];

        let generated_schema = drs.as_slice().schema().unwrap();

        let props = Default::default();
        let mut writer =
            SerializedFileWriter::new(file.try_clone().unwrap(), generated_schema, props).unwrap();

        let mut row_group = writer.next_row_group().unwrap();
        drs.as_slice().write_to_row_group(&mut row_group).unwrap();
        row_group.close().unwrap();
        writer.close().unwrap();

        let reader = SerializedFileReader::new(file).unwrap();
        let mut out: Vec<APartiallyCompleteRecord> = Vec::new();

        let mut row_group = reader.get_row_group(0).unwrap();
        out.read_from_row_group(&mut *row_group, 1).unwrap();

        assert_eq!(drs[0].i16.unwrap(), out[0].i16);
        assert_eq!(drs[0].i32.unwrap(), out[0].i32);
        assert_eq!(drs[0].u64.unwrap(), out[0].u64);
    }

    #[test]
    fn test_parquet_derive_read_pruned_and_shuffled_columns() {
        let file = get_temp_file("test_parquet_derive_read_pruned", &[]);
        let drs = vec![APartiallyCompleteRecord {
            bool: true,
            string: "a string".into(),
            i16: -45,
            i32: 456,
            u64: 4563424,
            isize: -365,
            float: 3.5,
            double: f64::NAN,
            now: chrono::Utc::now().naive_local(),
            date: chrono::naive::NaiveDate::from_ymd_opt(2015, 3, 14).unwrap(),
            uuid: uuid::Uuid::new_v4(),
            byte_vec: vec![0x65, 0x66, 0x67],
            jiff_date: jiff::civil::date(2026, 12, 24),
            jiff_date_time: jiff::civil::datetime(1960, 12, 28, 9, 41, 0, 0),
        }];

        let generated_schema = drs.as_slice().schema().unwrap();

        let props = Default::default();
        let mut writer =
            SerializedFileWriter::new(file.try_clone().unwrap(), generated_schema, props).unwrap();

        let mut row_group = writer.next_row_group().unwrap();
        drs.as_slice().write_to_row_group(&mut row_group).unwrap();
        row_group.close().unwrap();
        writer.close().unwrap();

        let reader = SerializedFileReader::new(file).unwrap();
        let mut out: Vec<APrunedRecord> = Vec::new();

        let mut row_group = reader.get_row_group(0).unwrap();
        out.read_from_row_group(&mut *row_group, 1).unwrap();

        assert_eq!(drs[0].bool, out[0].bool);
        assert_eq!(drs[0].string, out[0].string);
        assert_eq!(drs[0].byte_vec, out[0].byte_vec);
        assert_eq!(drs[0].float, out[0].float);
        assert!(drs[0].double.is_nan());
        assert!(out[0].double.is_nan());
        assert_eq!(drs[0].i16, out[0].i16);
        assert_eq!(drs[0].i32, out[0].i32);
        assert_eq!(drs[0].u64, out[0].u64);
        assert_eq!(drs[0].isize, out[0].isize);
    }

    #[test]
    fn test_parquet_derive_raw_identifiers() {
        let file = get_temp_file("test_parquet_derive_raw_identifiers", &[]);
        let drs = vec![ARecordWithRawIdentifiers {
            r#type: 456,
            count: 123,
        }];

        let generated_schema = drs.as_slice().schema().unwrap();

        // raw identifiers are written without the `r#` prefix,
        // while normal identifiers are unchanged
        assert_eq!(
            vec!["type", "count"],
            generated_schema
                .get_fields()
                .iter()
                .map(|field| field.name())
                .collect::<Vec<_>>()
        );

        let props = Default::default();
        let mut writer =
            SerializedFileWriter::new(file.try_clone().unwrap(), generated_schema, props).unwrap();

        let mut row_group = writer.next_row_group().unwrap();
        drs.as_slice().write_to_row_group(&mut row_group).unwrap();
        row_group.close().unwrap();
        writer.close().unwrap();

        let reader = SerializedFileReader::new(file).unwrap();
        let mut out: Vec<ARecordWithRawIdentifiers> = Vec::new();

        let mut row_group = reader.get_row_group(0).unwrap();
        out.read_from_row_group(&mut *row_group, 1).unwrap();

        assert_eq!(drs, out);
    }

    #[test]
    fn test_parquet_derive_read_into_non_empty_vec() {
        #[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
        struct ARecord {
            id: i32,
        }

        let file = get_temp_file("test_parquet_derive_read_into_non_empty_vec", &[]);
        let drs = [ARecord { id: 1 }];

        let schema = drs.as_slice().schema().unwrap();
        let mut writer =
            SerializedFileWriter::new(file.try_clone().unwrap(), schema, Default::default())
                .unwrap();
        let mut row_group = writer.next_row_group().unwrap();
        drs.as_slice().write_to_row_group(&mut row_group).unwrap();
        row_group.close().unwrap();
        writer.close().unwrap();

        let reader = SerializedFileReader::new(file).unwrap();
        let mut out = vec![ARecord { id: 7 }];
        out.read_from_row_group(&mut *reader.get_row_group(0).unwrap(), 1)
            .unwrap();

        assert_eq!(out, [ARecord { id: 7 }, ARecord { id: 1 }]);
    }

    #[test]
    fn test_aliased_result() {
        // Issue 7547, Where aliasing the `Result` led to
        // a collision with the macro internals of derive ParquetRecordReader

        mod aliased_result {
            // This is the normal pattern that raised this issue
            // pub type Result = std::result::Result<(), Box<dyn std::error::Error>>;

            // not an actual result type
            // Used here only to make the harder.
            pub type Result = ();

            #[derive(
                parquet_derive::ParquetRecordReader, parquet_derive::ParquetRecordWriter, Debug,
            )]
            pub struct ARecord {
                pub bool: bool,
                pub string: String,
            }

            impl ARecord {
                pub fn do_nothing(&self) -> Result {}
                pub fn validate(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
                    Ok(())
                }
            }
        }

        let foo = aliased_result::ARecord {
            bool: true,
            string: "test".to_string(),
        };
        foo.do_nothing();
        assert!(foo.validate().is_ok());
    }

    /// Returns file handle for a temp file in 'target' directory with a provided content
    pub fn get_temp_file(file_name: &str, content: &[u8]) -> fs::File {
        // build tmp path to a file in "target/debug/testdata"
        let dir = env::current_dir().unwrap().join("target/debug/testdata");
        fs::create_dir_all(&dir).unwrap();
        let path_buf = dir.join(file_name);

        // write file content
        let mut tmp_file = fs::File::create(path_buf.as_path()).unwrap();
        tmp_file.write_all(content).unwrap();
        tmp_file.sync_all().unwrap();

        // return file handle for both read and write
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path_buf.as_path());
        assert!(file.is_ok());
        file.unwrap()
    }

    #[test]
    fn test_parquet_derive_jiff_date_limits() {
        #[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
        struct AJiffDateRecord {
            date: jiff::civil::Date,
        }
        // Same column as `AJiffDateRecord`, but gives access to the stored value
        #[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
        struct ARawDateRecord {
            date: i32,
        }
        let file = get_temp_file("test_parquet_derive_jiff_date_limits", &[]);
        let drs = [
            AJiffDateRecord {
                date: jiff::civil::Date::MIN,
            },
            AJiffDateRecord {
                date: jiff::civil::Date::MAX,
            },
        ];

        let schema = drs.as_slice().schema().unwrap();
        let mut writer =
            SerializedFileWriter::new(file.try_clone().unwrap(), schema, Default::default())
                .unwrap();
        let mut row_group = writer.next_row_group().unwrap();
        drs.as_slice().write_to_row_group(&mut row_group).unwrap();
        row_group.close().unwrap();
        writer.close().unwrap();

        let reader = SerializedFileReader::new(file).unwrap();

        // the stored values are the number of days since the unix epoch
        let mut raw: Vec<ARawDateRecord> = Vec::new();
        raw.read_from_row_group(&mut *reader.get_row_group(0).unwrap(), 2)
            .unwrap();
        assert_eq!(
            raw,
            [
                ARawDateRecord { date: -4_371_587 },
                ARawDateRecord { date: 2_932_896 },
            ]
        );

        let mut out: Vec<AJiffDateRecord> = Vec::new();
        out.read_from_row_group(&mut *reader.get_row_group(0).unwrap(), 2)
            .unwrap();
        assert_eq!(out, drs);
    }

    #[test]
    fn test_parquet_derive_jiff_date_out_of_range() {
        #[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
        struct AJiffDateRecord {
            date: jiff::civil::Date,
        }
        // Same column as `AJiffDateRecord`, but gives access to the stored value
        #[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
        struct ARawDateRecord {
            date: i32,
        }
        // one day before `Date::MIN` and one day after `Date::MAX`,
        // then values which do not even fit in a `jiff::Span`
        for date in [-4_371_588, 2_932_897, i32::MIN, i32::MAX] {
            let file = get_temp_file("test_parquet_derive_jiff_date_out_of_range", &[]);
            let drs = [ARawDateRecord { date }];

            let schema = drs.as_slice().schema().unwrap();
            let mut writer =
                SerializedFileWriter::new(file.try_clone().unwrap(), schema, Default::default())
                    .unwrap();
            let mut row_group = writer.next_row_group().unwrap();
            drs.as_slice().write_to_row_group(&mut row_group).unwrap();
            row_group.close().unwrap();
            writer.close().unwrap();

            let reader = SerializedFileReader::new(file).unwrap();
            let mut out: Vec<AJiffDateRecord> = Vec::new();
            let err = out
                .read_from_row_group(&mut *reader.get_row_group(0).unwrap(), 1)
                .unwrap_err();

            assert!(
                err.to_string().contains("invalid date in column date"),
                "unexpected error for {date}: {err}"
            );
        }
    }

    /// Writes `records` as a single row group
    fn write_records<T>(name: &str, records: &[T]) -> fs::File
    where
        for<'a> &'a [T]: RecordWriter<T>,
    {
        let file = get_temp_file(name, &[]);
        let schema = records.schema().unwrap();
        let mut writer =
            SerializedFileWriter::new(file.try_clone().unwrap(), schema, Default::default())
                .unwrap();
        let mut row_group = writer.next_row_group().unwrap();
        records.write_to_row_group(&mut row_group).unwrap();
        row_group.close().unwrap();
        writer.close().unwrap();
        file
    }

    /// Reads all the records of the first row group
    fn read_records<T>(file: &fs::File) -> Vec<T>
    where
        Vec<T>: RecordReader<T>,
    {
        let reader = SerializedFileReader::new(file.try_clone().unwrap()).unwrap();
        let mut row_group = reader.get_row_group(0).unwrap();
        let num_rows = row_group.metadata().num_rows() as usize;
        let mut out: Vec<T> = Vec::new();
        out.read_from_row_group(&mut *row_group, num_rows).unwrap();
        out
    }

    #[test]
    fn test_parquet_derive_jiff_datetime_rounding() {
        use jiff::civil::{DateTime, datetime};

        #[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
        struct AJiffDateTimeRecord {
            datetime: jiff::civil::DateTime,
        }
        // Same column as `AJiffDateTimeRecord`, but gives access to the stored value
        #[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
        struct ARawDateTimeRecord {
            datetime: i64,
        }
        // written, stored, read
        let cases = [
            // exact milliseconds are kept, on both sides of the epoch
            (
                datetime(1970, 1, 1, 0, 0, 0, 0),
                0,
                datetime(1970, 1, 1, 0, 0, 0, 0),
            ),
            (
                datetime(1970, 1, 1, 0, 0, 0, 1_000_000),
                1,
                datetime(1970, 1, 1, 0, 0, 0, 1_000_000),
            ),
            (
                datetime(1969, 12, 31, 23, 59, 59, 999_000_000),
                -1,
                datetime(1969, 12, 31, 23, 59, 59, 999_000_000),
            ),
            (
                datetime(1969, 12, 31, 23, 59, 59, 0),
                -1_000,
                datetime(1969, 12, 31, 23, 59, 59, 0),
            ),
            // anything more precise is rounded down, on both sides of the epoch
            (
                datetime(1970, 1, 1, 0, 0, 0, 999_999),
                0,
                datetime(1970, 1, 1, 0, 0, 0, 0),
            ),
            (
                datetime(1969, 12, 31, 23, 59, 59, 999_999_999),
                -1,
                datetime(1969, 12, 31, 23, 59, 59, 999_000_000),
            ),
            (
                datetime(1969, 12, 31, 23, 59, 59, 998_999_999),
                -2,
                datetime(1969, 12, 31, 23, 59, 59, 998_000_000),
            ),
            // limits of the range
            (DateTime::MIN, -377_705_116_800_000, DateTime::MIN),
            (
                DateTime::MAX,
                253_402_300_799_999,
                datetime(9999, 12, 31, 23, 59, 59, 999_000_000),
            ),
        ];

        let written = cases.map(|(datetime, _, _)| AJiffDateTimeRecord { datetime });
        let stored = cases.map(|(_, datetime, _)| ARawDateTimeRecord { datetime });
        let read = cases.map(|(_, _, datetime)| AJiffDateTimeRecord { datetime });

        let file = write_records("test_parquet_derive_jiff_datetime_rounding", &written);
        assert_eq!(read_records::<ARawDateTimeRecord>(&file), stored);
        assert_eq!(read_records::<AJiffDateTimeRecord>(&file), read);
    }

    #[test]
    fn test_parquet_derive_jiff_datetime_optional() {
        use jiff::civil::datetime;
        use parquet::record::Field;

        #[derive(ParquetRecordWriter)]
        struct AnOptionalJiffDateTimeRecord {
            datetime: Option<jiff::civil::DateTime>,
        }
        let records = [
            Some(datetime(1969, 12, 31, 23, 59, 59, 998_999_999)),
            None,
            Some(datetime(1970, 1, 1, 0, 0, 0, 1_000_000)),
        ]
        .map(|datetime| AnOptionalJiffDateTimeRecord { datetime });

        let file = write_records("test_parquet_derive_jiff_datetime_optional", &records);

        // the derived reader does not support null values
        let reader = SerializedFileReader::new(file).unwrap();
        let stored: Vec<Field> = reader
            .get_row_iter(None)
            .unwrap()
            .map(|row| row.unwrap().into_columns().remove(0).1)
            .collect();
        assert_eq!(
            stored,
            [
                Field::TimestampMillis(-2),
                Field::Null,
                Field::TimestampMillis(1),
            ]
        );
    }

    #[test]
    fn test_parquet_derive_jiff_datetime_out_of_range() {
        #[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
        struct AJiffDateTimeRecord {
            datetime: jiff::civil::DateTime,
        }
        // Same column as `AJiffDateTimeRecord`, but gives access to the stored value
        #[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
        struct ARawDateTimeRecord {
            datetime: i64,
        }
        // one millisecond before `DateTime::MIN` and one after `DateTime::MAX`,
        // then the limits of the stored type
        for datetime in [
            -377_705_116_800_001,
            253_402_300_800_000,
            i64::MIN,
            i64::MAX,
        ] {
            let file = write_records(
                "test_parquet_derive_jiff_datetime_out_of_range",
                &[ARawDateTimeRecord { datetime }],
            );

            let reader = SerializedFileReader::new(file).unwrap();
            let mut out: Vec<AJiffDateTimeRecord> = Vec::new();
            let err = out
                .read_from_row_group(&mut *reader.get_row_group(0).unwrap(), 1)
                .unwrap_err();

            assert!(
                err.to_string()
                    .contains("invalid datetime in column datetime"),
                "unexpected error for {datetime}: {err}"
            );
        }
    }

    #[test]
    fn test_parquet_derive_jiff_datetime_same_as_chrono() {
        #[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
        struct AJiffDateTimeRecord {
            datetime: jiff::civil::DateTime,
        }
        #[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
        struct AChronoDateTimeRecord {
            datetime: chrono::NaiveDateTime,
        }
        // Same column as the records above, but gives access to the stored value
        #[derive(PartialEq, ParquetRecordWriter, ParquetRecordReader, Debug)]
        struct ARawDateTimeRecord {
            datetime: i64,
        }

        // year, month, day, hour, minute, second, nanosecond
        let cases: [(i16, i8, i8, i8, i8, i8, i32); 7] = [
            (-9999, 1, 1, 0, 0, 0, 1),
            (0, 2, 29, 12, 30, 15, 500_000_001),
            (1969, 12, 31, 23, 59, 59, 999_999_999),
            (1970, 1, 1, 0, 0, 0, 0),
            (1970, 1, 1, 0, 0, 0, 999_999),
            (2026, 12, 28, 10, 29, 45, 123_456_789),
            (9999, 12, 31, 23, 59, 59, 999_999_999),
        ];
        let jiff = cases.map(|(y, mo, d, h, mi, s, ns)| AJiffDateTimeRecord {
            datetime: jiff::civil::datetime(y, mo, d, h, mi, s, ns),
        });
        let chrono = cases.map(|(y, mo, d, h, mi, s, ns)| AChronoDateTimeRecord {
            datetime: chrono::NaiveDate::from_ymd_opt(y.into(), mo as u32, d as u32)
                .unwrap()
                .and_hms_nano_opt(h as u32, mi as u32, s as u32, ns as u32)
                .unwrap(),
        });

        let jiff_file = write_records("test_parquet_derive_jiff_datetime_same_as_jiff", &jiff);
        let chrono_file =
            write_records("test_parquet_derive_jiff_datetime_same_as_chrono", &chrono);

        // the stored values are the ones given by chrono itself
        let expected = chrono.map(|r| ARawDateTimeRecord {
            datetime: r.datetime.and_utc().timestamp_millis(),
        });
        assert_eq!(read_records::<ARawDateTimeRecord>(&jiff_file), expected);
        assert_eq!(read_records::<ARawDateTimeRecord>(&chrono_file), expected);

        // files written with either type can be read with the other
        assert_eq!(
            read_records::<AJiffDateTimeRecord>(&chrono_file),
            read_records::<AJiffDateTimeRecord>(&jiff_file),
        );
        assert_eq!(
            read_records::<AChronoDateTimeRecord>(&jiff_file),
            read_records::<AChronoDateTimeRecord>(&chrono_file),
        );
    }
}
