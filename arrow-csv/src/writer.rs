// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! CSV Writing: [`Writer`] and [`WriterBuilder`]
//!
//! This CSV writer allows Arrow data (in record batches) to be written as CSV files.
//! The writer does not support writing `ListArray` and `StructArray`.
//!
//! # Example
//! ```
//! # use arrow_array::*;
//! # use arrow_array::types::*;
//! # use arrow_csv::Writer;
//! # use arrow_schema::*;
//! # use std::sync::Arc;
//!
//! let schema = Schema::new(vec![
//!     Field::new("c1", DataType::Utf8, false),
//!     Field::new("c2", DataType::Float64, true),
//!     Field::new("c3", DataType::UInt32, false),
//!     Field::new("c4", DataType::Boolean, true),
//! ]);
//! let c1 = StringArray::from(vec![
//!     "Lorem ipsum dolor sit amet",
//!     "consectetur adipiscing elit",
//!     "sed do eiusmod tempor",
//! ]);
//! let c2 = PrimitiveArray::<Float64Type>::from(vec![
//!     Some(123.564532),
//!     None,
//!     Some(-556132.25),
//! ]);
//! let c3 = PrimitiveArray::<UInt32Type>::from(vec![3, 2, 1]);
//! let c4 = BooleanArray::from(vec![Some(true), Some(false), None]);
//!
//! let batch = RecordBatch::try_new(
//!     Arc::new(schema),
//!     vec![Arc::new(c1), Arc::new(c2), Arc::new(c3), Arc::new(c4)],
//! )
//! .unwrap();
//!
//! let mut output = Vec::with_capacity(1024);
//!
//! let mut writer = Writer::new(&mut output);
//! let batches = vec![&batch, &batch];
//! for batch in batches {
//!     writer.write(batch).unwrap();
//! }
//! ```
//!
//! # Whitespace Handling
//!
//! The writer supports trimming leading and trailing whitespace from string values,
//! compatible with Apache Spark's CSV options `ignoreLeadingWhiteSpace` and
//! `ignoreTrailingWhiteSpace`. This is useful when working with data that may have
//! unwanted padding.
//!
//! Whitespace trimming is applied to all string data types:
//! - `DataType::Utf8`
//! - `DataType::LargeUtf8`
//! - `DataType::Utf8View`
//!
//! ## Example: Use [`WriterBuilder`] to control whitespace handling
//!
//! ```
//! # use arrow_array::*;
//! # use arrow_csv::WriterBuilder;
//! # use arrow_schema::*;
//! # use std::sync::Arc;
//! let schema = Schema::new(vec![
//!     Field::new("name", DataType::Utf8, false),
//!     Field::new("comment", DataType::Utf8, false),
//! ]);
//!
//! let name = StringArray::from(vec![
//!     "  Alice  ",   // Leading and trailing spaces
//!     "Bob",         // No spaces
//!     "  Charlie",   // Leading spaces only
//! ]);
//! let comment = StringArray::from(vec![
//!     "  Great job!  ",
//!     "Well done",
//!     "Excellent  ",
//! ]);
//!
//! let batch = RecordBatch::try_new(
//!     Arc::new(schema),
//!     vec![Arc::new(name), Arc::new(comment)],
//! )
//! .unwrap();
//!
//! // Trim both leading and trailing whitespace
//! let mut output = Vec::new();
//! WriterBuilder::new()
//!     .with_ignore_leading_whitespace(true)
//!     .with_ignore_trailing_whitespace(true)
//!     .build(&mut output)
//!     .write(&batch)
//!     .unwrap();
//! assert_eq!(
//!     String::from_utf8(output).unwrap(),
//!     "\
//! name,comment\n\
//! Alice,Great job!\n\
//! Bob,Well done\n\
//! Charlie,Excellent\n"
//! );
//! ```
//!
//! # Quoting Styles
//!
//! The writer supports different quoting styles for fields, compatible with Apache Spark's
//! CSV options like `quoteAll`. You can control when fields are quoted using the
//! [`QuoteStyle`] enum.
//!
//! ## Example
//!
//! ```
//! # use arrow_array::*;
//! # use arrow_csv::{WriterBuilder, QuoteStyle};
//! # use arrow_schema::*;
//! # use std::sync::Arc;
//!
//! let schema = Schema::new(vec![
//!     Field::new("product", DataType::Utf8, false),
//!     Field::new("price", DataType::Float64, false),
//! ]);
//!
//! let product = StringArray::from(vec!["apple", "banana,organic", "cherry"]);
//! let price = Float64Array::from(vec![1.50, 2.25, 3.00]);
//!
//! let batch = RecordBatch::try_new(
//!     Arc::new(schema),
//!     vec![Arc::new(product), Arc::new(price)],
//! )
//! .unwrap();
//!
//! // Default behavior (QuoteStyle::Necessary)
//! let mut output = Vec::new();
//! WriterBuilder::new()
//!     .build(&mut output)
//!     .write(&batch)
//!     .unwrap();
//! assert_eq!(
//!     String::from_utf8(output).unwrap(),
//!     "product,price\napple,1.5\n\"banana,organic\",2.25\ncherry,3.0\n"
//! );
//!
//! // Quote all fields (Spark's quoteAll=true)
//! let mut output = Vec::new();
//! WriterBuilder::new()
//!     .with_quote_style(QuoteStyle::Always)
//!     .build(&mut output)
//!     .write(&batch)
//!     .unwrap();
//! assert_eq!(
//!     String::from_utf8(output).unwrap(),
//!     "\"product\",\"price\"\n\"apple\",\"1.5\"\n\"banana,organic\",\"2.25\"\n\"cherry\",\"3.0\"\n"
//! );
//! ```

use arrow_array::cast::AsArray;
use arrow_array::temporal_conversions::{
    date32_to_datetime, date64_to_datetime, timestamp_ms_to_datetime, timestamp_ns_to_datetime,
    timestamp_s_to_datetime, timestamp_us_to_datetime,
};
use arrow_array::timezone::Tz;
use arrow_array::types::{
    Date32Type, Date64Type, Decimal32Type, Decimal64Type, Decimal128Type, Int8Type, Int16Type,
    Int32Type, Int64Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::*;
use arrow_cast::display::*;
use arrow_schema::*;
use chrono::{DateTime, Offset, SecondsFormat, TimeZone, Utc};
use std::fmt::Write as _;
use std::io::Write;

const DEFAULT_NULL_VALUE: &str = "";
const BUF_FLUSH_THRESHOLD: usize = 16 * 1024;
const DICT_CACHE_MAX_VALUES: usize = 4096;
const DICT_CACHE_MIN_ROWS: usize = 16;

// Inclusive day offsets from 1970-01-01 covering 0001-01-01..=9999-12-31.
const MIN_FAST_DAYS: i64 = -719_162;
const MAX_FAST_DAYS: i64 = 2_932_896;

const DEC_DIGITS_LUT: &[u8; 200] = b"\
    0001020304050607080910111213141516171819\
    2021222324252627282930313233343536373839\
    4041424344454647484950515253545556575859\
    6061626364656667686970717273747576777879\
    8081828384858687888990919293949596979899";

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

/// The quoting style to use when writing CSV files.
///
/// This type is re-exported from the `csv` crate and supports different
/// strategies for quoting fields. It is compatible with Apache Spark's
/// CSV options like `quoteAll`.
///
/// # Example
///
/// ```
/// use arrow_csv::{WriterBuilder, QuoteStyle};
///
/// let builder = WriterBuilder::new()
///     .with_quote_style(QuoteStyle::Always); // Equivalent to Spark's quoteAll=true
/// ```
pub use csv::QuoteStyle;

struct BytesFmtWriter<'a>(&'a mut Vec<u8>);

impl std::fmt::Write for BytesFmtWriter<'_> {
    #[inline]
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }

    #[inline]
    fn write_char(&mut self, c: char) -> std::fmt::Result {
        if c.is_ascii() {
            self.0.push(c as u8);
        } else {
            let mut buf = [0u8; 4];
            self.0.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
        }
        Ok(())
    }
}

#[inline]
fn first_special_4(bytes: &[u8], b0: u8, b1: u8, b2: u8, b3: u8) -> Option<usize> {
    let mut offset = 0;
    let (chunks, remainder) = bytes.as_chunks::<16>();
    for chunk in chunks {
        let mut hit = false;
        for &b in chunk {
            hit |= (b == b0) | (b == b1) | (b == b2) | (b == b3);
        }
        if hit {
            for (i, &b) in chunk.iter().enumerate() {
                if (b == b0) | (b == b1) | (b == b2) | (b == b3) {
                    return Some(offset + i);
                }
            }
        }
        offset += 16;
    }
    for (i, &b) in remainder.iter().enumerate() {
        if (b == b0) | (b == b1) | (b == b2) | (b == b3) {
            return Some(offset + i);
        }
    }
    None
}

#[inline]
fn first_special_5(bytes: &[u8], b0: u8, b1: u8, b2: u8, b3: u8, b4: u8) -> Option<usize> {
    let mut offset = 0;
    let (chunks, remainder) = bytes.as_chunks::<16>();
    for chunk in chunks {
        let mut hit = false;
        for &b in chunk {
            hit |= (b == b0) | (b == b1) | (b == b2) | (b == b3) | (b == b4);
        }
        if hit {
            for (i, &b) in chunk.iter().enumerate() {
                if (b == b0) | (b == b1) | (b == b2) | (b == b3) | (b == b4) {
                    return Some(offset + i);
                }
            }
        }
        offset += 16;
    }
    for (i, &b) in remainder.iter().enumerate() {
        if (b == b0) | (b == b1) | (b == b2) | (b == b3) | (b == b4) {
            return Some(offset + i);
        }
    }
    None
}

#[inline]
fn find_byte(haystack: &[u8], needle: u8) -> Option<usize> {
    let mut offset = 0;
    let (chunks, remainder) = haystack.as_chunks::<16>();
    for chunk in chunks {
        let mut hit = false;
        for &b in chunk {
            hit |= b == needle;
        }
        if hit {
            for (i, &b) in chunk.iter().enumerate() {
                if b == needle {
                    return Some(offset + i);
                }
            }
        }
        offset += 16;
    }
    for (i, &b) in remainder.iter().enumerate() {
        if b == needle {
            return Some(offset + i);
        }
    }
    None
}

#[inline]
fn is_non_numeric_fast(bytes: &[u8]) -> bool {
    match bytes.first() {
        Some(b'0'..=b'9' | b'+' | b'-' | b'.' | b'i' | b'I' | b'n' | b'N') => {
            csv_core::is_non_numeric(bytes)
        }
        _ => true,
    }
}

#[inline]
fn write_two_digits(buf: &mut [u8], pos: usize, val: usize) {
    let idx = val * 2;
    buf[pos] = DEC_DIGITS_LUT[idx];
    buf[pos + 1] = DEC_DIGITS_LUT[idx + 1];
}

#[inline]
fn write_four_digits(buf: &mut [u8], pos: usize, val: u32) {
    let d1 = ((val / 100) as usize) * 2;
    let d2 = ((val % 100) as usize) * 2;
    buf[pos] = DEC_DIGITS_LUT[d1];
    buf[pos + 1] = DEC_DIGITS_LUT[d1 + 1];
    buf[pos + 2] = DEC_DIGITS_LUT[d2];
    buf[pos + 3] = DEC_DIGITS_LUT[d2 + 1];
}

#[inline]
fn format_u32_into(mut n: u32, buf: &mut [u8; 11]) -> usize {
    let mut curr = buf.len();
    while n >= 10_000 {
        let rem = n % 10_000;
        n /= 10_000;
        curr -= 4;
        write_four_digits(buf, curr, rem);
    }
    if n >= 100 {
        let rem = (n % 100) as usize;
        n /= 100;
        curr -= 2;
        write_two_digits(buf, curr, rem);
    }
    if n < 10 {
        curr -= 1;
        buf[curr] = b'0' + (n as u8);
    } else {
        curr -= 2;
        write_two_digits(buf, curr, n as usize);
    }
    curr
}

#[inline]
fn format_u32(n: u32, buf: &mut [u8; 11]) -> &[u8] {
    let start = format_u32_into(n, buf);
    &buf[start..]
}

#[inline]
fn format_i32(v: i32, buf: &mut [u8; 11]) -> &[u8] {
    let mut start = format_u32_into(v.unsigned_abs(), buf);
    if v < 0 {
        start -= 1;
        buf[start] = b'-';
    }
    &buf[start..]
}

#[inline]
fn format_u64_ending_at(mut n: u64, buf: &mut [u8], mut curr: usize) -> usize {
    while n >= 100_000_000 {
        let block = (n % 100_000_000) as u32;
        n /= 100_000_000;
        let hi = block / 10_000;
        let lo = block % 10_000;
        curr -= 8;
        write_four_digits(buf, curr, hi);
        write_four_digits(buf, curr + 4, lo);
    }
    let mut rem = n as u32;
    if rem >= 10_000 {
        let lo = rem % 10_000;
        rem /= 10_000;
        curr -= 4;
        write_four_digits(buf, curr, lo);
    }
    if rem >= 100 {
        let lo = (rem % 100) as usize;
        rem /= 100;
        curr -= 2;
        write_two_digits(buf, curr, lo);
    }
    if rem < 10 {
        curr -= 1;
        buf[curr] = b'0' + (rem as u8);
    } else {
        curr -= 2;
        write_two_digits(buf, curr, rem as usize);
    }
    curr
}

#[inline]
fn format_u64(n: u64, buf: &mut [u8; 20]) -> &[u8] {
    let start = format_u64_ending_at(n, buf, 20);
    &buf[start..]
}

#[inline]
fn format_i64(v: i64, buf: &mut [u8; 20]) -> &[u8] {
    let mut start = format_u64_ending_at(v.unsigned_abs(), buf, 20);
    if v < 0 {
        start -= 1;
        buf[start] = b'-';
    }
    &buf[start..]
}

#[inline]
fn write_19_padded_digits(mut n: u64, buf: &mut [u8], end: usize) {
    let mut curr = end;
    let lo8 = (n % 100_000_000) as u32;
    n /= 100_000_000;
    curr -= 8;
    write_four_digits(buf, curr, lo8 / 10_000);
    write_four_digits(buf, curr + 4, lo8 % 10_000);

    let mid8 = (n % 100_000_000) as u32;
    n /= 100_000_000;
    curr -= 8;
    write_four_digits(buf, curr, mid8 / 10_000);
    write_four_digits(buf, curr + 4, mid8 % 10_000);

    let hi3 = n as usize;
    curr -= 3;
    buf[curr] = b'0' + (hi3 / 100) as u8;
    write_two_digits(buf, curr + 1, hi3 % 100);
}

#[inline]
fn format_u128(mut n: u128, buf: &mut [u8; 40]) -> &[u8] {
    if n <= u128::from(u64::MAX) {
        let start = format_u64_ending_at(n as u64, buf, 40);
        return &buf[start..];
    }
    const TEN_19: u128 = 10_000_000_000_000_000_000;
    let lo = (n % TEN_19) as u64;
    n /= TEN_19;
    write_19_padded_digits(lo, buf, 40);
    if n >= TEN_19 {
        let mid = (n % TEN_19) as u64;
        n /= TEN_19;
        write_19_padded_digits(mid, buf, 21);
        buf[1] = b'0' + (n as u8);
        &buf[1..]
    } else {
        let start = format_u64_ending_at(n as u64, buf, 21);
        &buf[start..]
    }
}

#[inline]
fn write_decimal_digits_raw(out: &mut Vec<u8>, is_negative: bool, digits: &[u8], scale: i8) {
    if is_negative {
        out.push(b'-');
    }
    match scale.cmp(&0) {
        std::cmp::Ordering::Equal => out.extend_from_slice(digits),
        std::cmp::Ordering::Less => {
            out.extend_from_slice(digits);
            if digits != b"0" {
                let zeros = scale.unsigned_abs() as usize;
                out.resize(out.len() + zeros, b'0');
            }
        }
        std::cmp::Ordering::Greater => {
            let scale_usize = scale as usize;
            if digits.len() > scale_usize {
                let split = digits.len() - scale_usize;
                out.reserve(digits.len() + 1);
                out.extend_from_slice(&digits[..split]);
                out.push(b'.');
                out.extend_from_slice(&digits[split..]);
            } else {
                let leading_zeros = scale_usize - digits.len();
                out.reserve(2 + leading_zeros + digits.len());
                out.extend_from_slice(b"0.");
                out.resize(out.len() + leading_zeros, b'0');
                out.extend_from_slice(digits);
            }
        }
    }
}

#[inline]
fn write_decimal_digits(
    config: &CsvConfig,
    out: &mut Vec<u8>,
    scratch: &mut Vec<u8>,
    is_negative: bool,
    digits: &[u8],
    scale: i8,
) {
    if config.decimal_safe_unquoted {
        match config.quote_style {
            InternalQuoteStyle::Always => {
                out.push(config.quote);
                write_decimal_digits_raw(out, is_negative, digits, scale);
                out.push(config.quote);
            }
            InternalQuoteStyle::Necessary
            | InternalQuoteStyle::Never
            | InternalQuoteStyle::NonNumeric => {
                write_decimal_digits_raw(out, is_negative, digits, scale);
            }
        }
    } else {
        scratch.clear();
        write_decimal_digits_raw(scratch, is_negative, digits, scale);
        config.write_field_bytes(out, scratch);
    }
}

#[inline]
fn write_hex_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut stack = [0u8; 64];
    let (chunks, rem) = bytes.as_chunks::<32>();
    out.reserve(bytes.len() * 2);
    for chunk in chunks {
        for (i, &b) in chunk.iter().enumerate() {
            stack[i * 2] = HEX_DIGITS[(b >> 4) as usize];
            stack[i * 2 + 1] = HEX_DIGITS[(b & 0x0f) as usize];
        }
        out.extend_from_slice(&stack);
    }
    if !rem.is_empty() {
        for (i, &b) in rem.iter().enumerate() {
            stack[i * 2] = HEX_DIGITS[(b >> 4) as usize];
            stack[i * 2 + 1] = HEX_DIGITS[(b & 0x0f) as usize];
        }
        out.extend_from_slice(&stack[..rem.len() * 2]);
    }
}

#[inline]
fn write_fast_date(days: i64, buf: &mut [u8], pos: usize) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let mut y = (i64::from(yoe) + era * 400) as i32;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    if m <= 2 {
        y += 1;
    }
    let y = y as usize;
    write_two_digits(buf, pos, y / 100);
    write_two_digits(buf, pos + 2, y % 100);
    buf[pos + 4] = b'-';
    write_two_digits(buf, pos + 5, m as usize);
    buf[pos + 7] = b'-';
    write_two_digits(buf, pos + 8, d as usize);
}

#[inline]
fn write_fast_time(secs_in_day: u32, nanos: u32, buf: &mut [u8], mut pos: usize) -> usize {
    let hour = (secs_in_day / 3600) as usize;
    let rem = secs_in_day % 3600;
    let min = (rem / 60) as usize;
    let sec = (rem % 60) as usize;
    write_two_digits(buf, pos, hour);
    buf[pos + 2] = b':';
    write_two_digits(buf, pos + 3, min);
    buf[pos + 5] = b':';
    write_two_digits(buf, pos + 6, sec);
    pos += 8;
    if nanos != 0 {
        buf[pos] = b'.';
        pos += 1;
        if nanos.is_multiple_of(1_000_000) {
            let ms = (nanos / 1_000_000) as usize;
            buf[pos] = b'0' + (ms / 100) as u8;
            write_two_digits(buf, pos + 1, ms % 100);
            pos += 3;
        } else if nanos.is_multiple_of(1_000) {
            let us = (nanos / 1_000) as usize;
            write_two_digits(buf, pos, us / 10_000);
            write_two_digits(buf, pos + 2, (us / 100) % 100);
            write_two_digits(buf, pos + 4, us % 100);
            pos += 6;
        } else {
            let ns = nanos as usize;
            let rem = ns % 100_000_000;
            buf[pos] = b'0' + (ns / 100_000_000) as u8;
            write_two_digits(buf, pos + 1, rem / 1_000_000);
            write_two_digits(buf, pos + 3, (rem / 10_000) % 100);
            write_two_digits(buf, pos + 5, (rem / 100) % 100);
            write_two_digits(buf, pos + 7, rem % 100);
            pos += 9;
        }
    }
    pos
}

#[inline]
fn write_fast_offset(offset_secs: i32, buf: &mut [u8], pos: usize) -> usize {
    if offset_secs == 0 {
        buf[pos] = b'Z';
        pos + 1
    } else {
        buf[pos] = if offset_secs > 0 { b'+' } else { b'-' };
        let abs_mins = (offset_secs.unsigned_abs() / 60) as usize;
        write_two_digits(buf, pos + 1, abs_mins / 60);
        buf[pos + 3] = b':';
        write_two_digits(buf, pos + 4, abs_mins % 60);
        pos + 6
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InternalQuoteStyle {
    Necessary,
    Always,
    NonNumeric,
    Never,
}

impl From<QuoteStyle> for InternalQuoteStyle {
    fn from(style: QuoteStyle) -> Self {
        match style {
            QuoteStyle::Always => Self::Always,
            QuoteStyle::NonNumeric => Self::NonNumeric,
            QuoteStyle::Never => Self::Never,
            _ => Self::Necessary,
        }
    }
}

#[derive(Debug)]
struct CsvConfig {
    delimiter: u8,
    quote: u8,
    escape: u8,
    double_quote: bool,
    terminator: Terminator,
    quote_style: InternalQuoteStyle,
    special_bytes: [u8; 5],
    has_fifth_special: bool,
    int_safe_unquoted: bool,
    decimal_safe_unquoted: bool,
    float_safe_unquoted: bool,
    hex_safe_unquoted: bool,
    rfc3339_safe_unquoted: bool,
    true_bytes: Vec<u8>,
    false_bytes: Vec<u8>,
    null_raw: Vec<u8>,
    null_trimmed: Vec<u8>,
}

impl CsvConfig {
    #[expect(
        clippy::too_many_arguments,
        reason = "internal constructor called once from WriterBuilder::build"
    )]
    fn new(
        delimiter: u8,
        quote: u8,
        escape: u8,
        double_quote: bool,
        terminator: Terminator,
        quote_style: QuoteStyle,
        null_str: &str,
        ignore_leading_whitespace: bool,
        ignore_trailing_whitespace: bool,
    ) -> Self {
        let mut requires_quotes = [false; 256];
        requires_quotes[delimiter as usize] = true;
        requires_quotes[quote as usize] = true;
        if !double_quote {
            requires_quotes[escape as usize] = true;
        }
        let (term_a, term_b) = match terminator {
            Terminator::CRLF | Terminator::Any(b'\n' | b'\r') => {
                requires_quotes[b'\r' as usize] = true;
                requires_quotes[b'\n' as usize] = true;
                (b'\r', b'\n')
            }
            Terminator::Any(b) => {
                requires_quotes[b as usize] = true;
                (b, delimiter)
            }
        };
        let special_bytes = [
            delimiter,
            quote,
            term_a,
            term_b,
            if double_quote { delimiter } else { escape },
        ];
        let has_fifth_special = !double_quote
            && escape != delimiter
            && escape != quote
            && escape != term_a
            && escape != term_b;

        let none_special = |chars: &[u8]| chars.iter().all(|&b| !requires_quotes[b as usize]);

        let int_safe_unquoted = none_special(b"-0123456789");
        let decimal_safe_unquoted = int_safe_unquoted && !requires_quotes[b'.' as usize];
        let float_safe_unquoted = decimal_safe_unquoted && none_special(b"eE+NaNinf");
        let hex_safe_unquoted = none_special(b"0123456789abcdef");
        let rfc3339_safe_unquoted = none_special(b"0123456789-:T.Z+");

        let mut config = Self {
            delimiter,
            quote,
            escape,
            double_quote,
            terminator,
            quote_style: InternalQuoteStyle::from(quote_style),
            special_bytes,
            has_fifth_special,
            int_safe_unquoted,
            decimal_safe_unquoted,
            float_safe_unquoted,
            hex_safe_unquoted,
            rfc3339_safe_unquoted,
            true_bytes: Vec::new(),
            false_bytes: Vec::new(),
            null_raw: Vec::new(),
            null_trimmed: Vec::new(),
        };

        let mut true_bytes = Vec::new();
        config.write_field_bytes(&mut true_bytes, b"true");
        config.true_bytes = true_bytes;

        let mut false_bytes = Vec::new();
        config.write_field_bytes(&mut false_bytes, b"false");
        config.false_bytes = false_bytes;

        let mut null_raw = Vec::new();
        config.write_field_bytes(&mut null_raw, null_str.as_bytes());
        config.null_raw = null_raw;

        let mut trimmed_null = null_str;
        if ignore_leading_whitespace {
            trimmed_null = trimmed_null.trim_start();
        }
        if ignore_trailing_whitespace {
            trimmed_null = trimmed_null.trim_end();
        }
        let mut null_trimmed = Vec::new();
        config.write_field_bytes(&mut null_trimmed, trimmed_null.as_bytes());
        config.null_trimmed = null_trimmed;

        config
    }

    #[inline]
    fn first_special_pos(&self, bytes: &[u8]) -> Option<usize> {
        let s = self.special_bytes;
        if self.has_fifth_special {
            first_special_5(bytes, s[0], s[1], s[2], s[3], s[4])
        } else {
            first_special_4(bytes, s[0], s[1], s[2], s[3])
        }
    }

    #[inline]
    fn write_quoted_from(&self, out: &mut Vec<u8>, bytes: &[u8], scan_start: usize) {
        let quote = self.quote;
        let esc = if self.double_quote {
            quote
        } else {
            self.escape
        };
        out.reserve(bytes.len() + 4);
        out.push(quote);
        if scan_start > 0 {
            out.extend_from_slice(&bytes[..scan_start]);
        }
        let pair = [esc, quote];
        let mut tail = &bytes[scan_start..];
        if let Some(&first) = tail.first()
            && first == quote
        {
            out.extend_from_slice(&pair);
            tail = &tail[1..];
        }
        while let Some(pos) = find_byte(tail, quote) {
            out.extend_from_slice(&tail[..pos]);
            out.extend_from_slice(&pair);
            tail = &tail[pos + 1..];
        }
        out.extend_from_slice(tail);
        out.push(quote);
    }

    #[inline]
    fn write_field_bytes(&self, out: &mut Vec<u8>, bytes: &[u8]) {
        match self.quote_style {
            InternalQuoteStyle::Necessary => {
                if let Some(pos) = self.first_special_pos(bytes) {
                    self.write_quoted_from(out, bytes, pos);
                } else {
                    out.extend_from_slice(bytes);
                }
            }
            InternalQuoteStyle::Always => self.write_quoted_from(out, bytes, 0),
            InternalQuoteStyle::NonNumeric => {
                if is_non_numeric_fast(bytes) {
                    self.write_quoted_from(out, bytes, 0);
                } else {
                    out.extend_from_slice(bytes);
                }
            }
            InternalQuoteStyle::Never => out.extend_from_slice(bytes),
        }
    }

    #[inline]
    fn write_numeric_bytes(&self, out: &mut Vec<u8>, bytes: &[u8], safe_unquoted: bool) {
        if safe_unquoted {
            match self.quote_style {
                InternalQuoteStyle::Always => {
                    out.push(self.quote);
                    out.extend_from_slice(bytes);
                    out.push(self.quote);
                }
                InternalQuoteStyle::Necessary
                | InternalQuoteStyle::Never
                | InternalQuoteStyle::NonNumeric => {
                    out.extend_from_slice(bytes);
                }
            }
        } else {
            self.write_field_bytes(out, bytes);
        }
    }

    #[inline]
    fn write_rfc3339_bytes(&self, out: &mut Vec<u8>, bytes: &[u8]) {
        match self.quote_style {
            InternalQuoteStyle::Always | InternalQuoteStyle::NonNumeric => {
                out.push(self.quote);
                out.extend_from_slice(bytes);
                out.push(self.quote);
            }
            InternalQuoteStyle::Necessary | InternalQuoteStyle::Never => {
                out.extend_from_slice(bytes);
            }
        }
    }

    #[inline]
    fn write_bool(&self, out: &mut Vec<u8>, value: bool) {
        out.extend_from_slice(if value {
            &self.true_bytes
        } else {
            &self.false_bytes
        });
    }

    #[inline]
    fn write_binary(&self, out: &mut Vec<u8>, bytes: &[u8], scratch: &mut Vec<u8>) {
        if self.hex_safe_unquoted {
            match self.quote_style {
                InternalQuoteStyle::Always => {
                    out.push(self.quote);
                    write_hex_bytes(out, bytes);
                    out.push(self.quote);
                    return;
                }
                InternalQuoteStyle::Necessary | InternalQuoteStyle::Never => {
                    write_hex_bytes(out, bytes);
                    return;
                }
                InternalQuoteStyle::NonNumeric => {}
            }
        }
        scratch.clear();
        write_hex_bytes(scratch, bytes);
        self.write_field_bytes(out, scratch);
    }

    #[inline]
    fn write_terminator(&self, out: &mut Vec<u8>) {
        match self.terminator {
            Terminator::CRLF => out.extend_from_slice(b"\r\n"),
            Terminator::Any(b) => out.push(b),
        }
    }
}

#[derive(Debug)]
struct FormatConfig {
    /// The date format for date arrays, defaults to RFC3339
    date_format: Option<String>,
    /// The datetime format for datetime arrays, defaults to RFC3339
    datetime_format: Option<String>,
    /// The timestamp format for timestamp arrays, defaults to RFC3339
    timestamp_format: Option<String>,
    /// The timestamp format for timestamp (with timezone) arrays, defaults to RFC3339
    timestamp_tz_format: Option<String>,
    /// The time format for time arrays, defaults to RFC3339
    time_format: Option<String>,
    /// The value to represent null entries, defaults to [`DEFAULT_NULL_VALUE`]
    null_value: Option<String>,
}

impl FormatConfig {
    fn as_format_options(&self) -> FormatOptions<'_> {
        FormatOptions::default()
            .with_null(self.null_value.as_deref().unwrap_or(DEFAULT_NULL_VALUE))
            .with_date_format(self.date_format.as_deref())
            .with_datetime_format(self.datetime_format.as_deref())
            .with_timestamp_format(self.timestamp_format.as_deref())
            .with_timestamp_tz_format(self.timestamp_tz_format.as_deref())
            .with_time_format(self.time_format.as_deref())
    }
}

enum TimestampTz {
    Naive,
    FixedOffset(i32),
    Dynamic(Tz),
}

impl TimestampTz {
    fn parse(tz: Option<&str>) -> Result<Self, ArrowError> {
        match tz {
            None => Ok(Self::Naive),
            Some(tz_str) => {
                let parsed: Tz = tz_str.parse()?;
                if tz_str.starts_with(['+', '-']) || matches!(tz_str, "UTC" | "Z" | "Etc/UTC") {
                    let offset_secs = parsed
                        .offset_from_utc_datetime(&DateTime::UNIX_EPOCH.naive_utc())
                        .fix()
                        .local_minus_utc();
                    // RFC 3339 offsets have no seconds; arrow-cast falls back to UTC Z.
                    if offset_secs % 60 == 0 {
                        Ok(Self::FixedOffset(offset_secs))
                    } else {
                        Ok(Self::FixedOffset(0))
                    }
                } else {
                    Ok(Self::Dynamic(parsed))
                }
            }
        }
    }
}

enum DictionaryKeys<'a> {
    Int8(&'a Int8Array),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt8(&'a UInt8Array),
    UInt16(&'a UInt16Array),
    UInt32(&'a UInt32Array),
    UInt64(&'a UInt64Array),
}

impl DictionaryKeys<'_> {
    #[inline]
    fn value_index(&self, row_idx: usize) -> Option<usize> {
        match self {
            Self::Int8(k) => k.is_valid(row_idx).then(|| k.values()[row_idx] as usize),
            Self::Int16(k) => k.is_valid(row_idx).then(|| k.values()[row_idx] as usize),
            Self::Int32(k) => k.is_valid(row_idx).then(|| k.values()[row_idx] as usize),
            Self::Int64(k) => k.is_valid(row_idx).then(|| k.values()[row_idx] as usize),
            Self::UInt8(k) => k.is_valid(row_idx).then(|| k.values()[row_idx] as usize),
            Self::UInt16(k) => k.is_valid(row_idx).then(|| k.values()[row_idx] as usize),
            Self::UInt32(k) => k.is_valid(row_idx).then(|| k.values()[row_idx] as usize),
            Self::UInt64(k) => k.is_valid(row_idx).then(|| k.values()[row_idx] as usize),
        }
    }
}

struct DictValueCache {
    // `(offset, len)` into `data`; `u32::MAX` marks an unencoded entry.
    entries: Vec<(u32, u32)>,
    data: Vec<u8>,
}

impl DictValueCache {
    fn new(len: usize) -> Self {
        Self {
            entries: vec![(u32::MAX, 0); len],
            data: Vec::new(),
        }
    }
}

enum ColumnEncoder<'a> {
    Null,
    Boolean(&'a BooleanArray),
    Int8(&'a Int8Array),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt8(&'a UInt8Array),
    UInt16(&'a UInt16Array),
    UInt32(&'a UInt32Array),
    UInt64(&'a UInt64Array),
    Decimal32 {
        array: &'a Decimal32Array,
        scale: i8,
    },
    Decimal64 {
        array: &'a Decimal64Array,
        scale: i8,
    },
    Decimal128 {
        array: &'a Decimal128Array,
        scale: i8,
    },
    Date32(&'a Date32Array),
    Date64(&'a Date64Array),
    Time32Second(&'a Time32SecondArray),
    Time32Millisecond(&'a Time32MillisecondArray),
    Time64Microsecond(&'a Time64MicrosecondArray),
    Time64Nanosecond(&'a Time64NanosecondArray),
    Timestamp {
        values: &'a [i64],
        array: &'a dyn Array,
        has_nulls: bool,
        unit: TimeUnit,
        tz: TimestampTz,
    },
    Utf8 {
        array: &'a StringArray,
        trim_leading: bool,
        trim_trailing: bool,
    },
    LargeUtf8 {
        array: &'a LargeStringArray,
        trim_leading: bool,
        trim_trailing: bool,
    },
    Utf8View {
        array: &'a StringViewArray,
        trim_leading: bool,
        trim_trailing: bool,
    },
    Binary(&'a BinaryArray),
    LargeBinary(&'a LargeBinaryArray),
    FixedSizeBinary(&'a FixedSizeBinaryArray),
    BinaryView(&'a BinaryViewArray),
    Dictionary {
        keys: DictionaryKeys<'a>,
        values: Box<ColumnEncoder<'a>>,
        cache: Option<DictValueCache>,
    },
    Formatter {
        formatter: ArrayFormatter<'a>,
        array: &'a dyn Array,
        has_nulls: bool,
        direct_numeric: bool,
    },
}

impl<'a> ColumnEncoder<'a> {
    fn try_new(
        array: &'a dyn Array,
        config: &CsvConfig,
        format: &FormatConfig,
        options: &FormatOptions<'a>,
        allow_trim_leading: bool,
        allow_trim_trailing: bool,
        num_rows: usize,
    ) -> Result<Self, ArrowError> {
        match array.data_type() {
            DataType::Null => Ok(Self::Null),
            DataType::Boolean => Ok(Self::Boolean(array.as_boolean())),
            DataType::Int8 => Ok(Self::Int8(array.as_primitive::<Int8Type>())),
            DataType::Int16 => Ok(Self::Int16(array.as_primitive::<Int16Type>())),
            DataType::Int32 => Ok(Self::Int32(array.as_primitive::<Int32Type>())),
            DataType::Int64 => Ok(Self::Int64(array.as_primitive::<Int64Type>())),
            DataType::UInt8 => Ok(Self::UInt8(array.as_primitive::<UInt8Type>())),
            DataType::UInt16 => Ok(Self::UInt16(array.as_primitive::<UInt16Type>())),
            DataType::UInt32 => Ok(Self::UInt32(array.as_primitive::<UInt32Type>())),
            DataType::UInt64 => Ok(Self::UInt64(array.as_primitive::<UInt64Type>())),
            DataType::Decimal32(_, scale) => Ok(Self::Decimal32 {
                array: array.as_primitive::<Decimal32Type>(),
                scale: *scale,
            }),
            DataType::Decimal64(_, scale) => Ok(Self::Decimal64 {
                array: array.as_primitive::<Decimal64Type>(),
                scale: *scale,
            }),
            DataType::Decimal128(_, scale) => Ok(Self::Decimal128 {
                array: array.as_primitive::<Decimal128Type>(),
                scale: *scale,
            }),
            DataType::Date32 if config.rfc3339_safe_unquoted && format.date_format.is_none() => {
                Ok(Self::Date32(array.as_primitive::<Date32Type>()))
            }
            DataType::Date64
                if config.rfc3339_safe_unquoted && format.datetime_format.is_none() =>
            {
                Ok(Self::Date64(array.as_primitive::<Date64Type>()))
            }
            DataType::Time32(TimeUnit::Second)
                if config.rfc3339_safe_unquoted && format.time_format.is_none() =>
            {
                Ok(Self::Time32Second(array.as_primitive::<Time32SecondType>()))
            }
            DataType::Time32(TimeUnit::Millisecond)
                if config.rfc3339_safe_unquoted && format.time_format.is_none() =>
            {
                Ok(Self::Time32Millisecond(
                    array.as_primitive::<Time32MillisecondType>(),
                ))
            }
            DataType::Time64(TimeUnit::Microsecond)
                if config.rfc3339_safe_unquoted && format.time_format.is_none() =>
            {
                Ok(Self::Time64Microsecond(
                    array.as_primitive::<Time64MicrosecondType>(),
                ))
            }
            DataType::Time64(TimeUnit::Nanosecond)
                if config.rfc3339_safe_unquoted && format.time_format.is_none() =>
            {
                Ok(Self::Time64Nanosecond(
                    array.as_primitive::<Time64NanosecondType>(),
                ))
            }
            DataType::Timestamp(unit, tz_opt)
                if config.rfc3339_safe_unquoted
                    && match tz_opt {
                        None => format.timestamp_format.is_none(),
                        Some(_) => format.timestamp_tz_format.is_none(),
                    } =>
            {
                let tz = TimestampTz::parse(tz_opt.as_deref())?;
                let values: &'a [i64] = match unit {
                    TimeUnit::Second => array.as_primitive::<TimestampSecondType>().values(),
                    TimeUnit::Millisecond => {
                        array.as_primitive::<TimestampMillisecondType>().values()
                    }
                    TimeUnit::Microsecond => {
                        array.as_primitive::<TimestampMicrosecondType>().values()
                    }
                    TimeUnit::Nanosecond => {
                        array.as_primitive::<TimestampNanosecondType>().values()
                    }
                };
                Ok(Self::Timestamp {
                    values,
                    array,
                    has_nulls: array.null_count() > 0,
                    unit: *unit,
                    tz,
                })
            }
            DataType::Utf8 => Ok(Self::Utf8 {
                array: array.as_string::<i32>(),
                trim_leading: allow_trim_leading,
                trim_trailing: allow_trim_trailing,
            }),
            DataType::LargeUtf8 => Ok(Self::LargeUtf8 {
                array: array.as_string::<i64>(),
                trim_leading: allow_trim_leading,
                trim_trailing: allow_trim_trailing,
            }),
            DataType::Utf8View => Ok(Self::Utf8View {
                array: array.as_string_view(),
                trim_leading: allow_trim_leading,
                trim_trailing: allow_trim_trailing,
            }),
            DataType::Binary => Ok(Self::Binary(array.as_binary::<i32>())),
            DataType::LargeBinary => Ok(Self::LargeBinary(array.as_binary::<i64>())),
            DataType::FixedSizeBinary(_) => Ok(Self::FixedSizeBinary(array.as_fixed_size_binary())),
            DataType::BinaryView => Ok(Self::BinaryView(array.as_binary_view())),
            DataType::Dictionary(key_type, _) => {
                let (keys, values_arr): (DictionaryKeys<'a>, &'a dyn Array) =
                    match key_type.as_ref() {
                        DataType::Int8 => {
                            let d = array.as_dictionary::<Int8Type>();
                            (DictionaryKeys::Int8(d.keys()), d.values().as_ref())
                        }
                        DataType::Int16 => {
                            let d = array.as_dictionary::<Int16Type>();
                            (DictionaryKeys::Int16(d.keys()), d.values().as_ref())
                        }
                        DataType::Int32 => {
                            let d = array.as_dictionary::<Int32Type>();
                            (DictionaryKeys::Int32(d.keys()), d.values().as_ref())
                        }
                        DataType::Int64 => {
                            let d = array.as_dictionary::<Int64Type>();
                            (DictionaryKeys::Int64(d.keys()), d.values().as_ref())
                        }
                        DataType::UInt8 => {
                            let d = array.as_dictionary::<UInt8Type>();
                            (DictionaryKeys::UInt8(d.keys()), d.values().as_ref())
                        }
                        DataType::UInt16 => {
                            let d = array.as_dictionary::<UInt16Type>();
                            (DictionaryKeys::UInt16(d.keys()), d.values().as_ref())
                        }
                        DataType::UInt32 => {
                            let d = array.as_dictionary::<UInt32Type>();
                            (DictionaryKeys::UInt32(d.keys()), d.values().as_ref())
                        }
                        DataType::UInt64 => {
                            let d = array.as_dictionary::<UInt64Type>();
                            (DictionaryKeys::UInt64(d.keys()), d.values().as_ref())
                        }
                        _ => unreachable!("unsupported dictionary key type: {key_type}"),
                    };
                // Whitespace trimming only applies to top-level Utf8/LargeUtf8/Utf8View columns.
                let values = Box::new(Self::try_new(
                    values_arr, config, format, options, false, false, 0,
                )?);
                let cache = (num_rows >= DICT_CACHE_MIN_ROWS
                    && values_arr.len() <= num_rows
                    && values_arr.len() <= DICT_CACHE_MAX_VALUES)
                    .then(|| DictValueCache::new(values_arr.len()));
                Ok(Self::Dictionary {
                    keys,
                    values,
                    cache,
                })
            }
            data_type => {
                let formatter = ArrayFormatter::try_new(array, options)?;
                let direct_numeric = match data_type {
                    DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                        config.float_safe_unquoted
                    }
                    DataType::Decimal256(_, _) => config.decimal_safe_unquoted,
                    _ => false,
                };
                Ok(Self::Formatter {
                    formatter,
                    array,
                    has_nulls: array.null_count() > 0,
                    direct_numeric,
                })
            }
        }
    }

    #[inline]
    fn write_value(
        &mut self,
        row_idx: usize,
        config: &CsvConfig,
        out: &mut Vec<u8>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), Box<ArrowError>> {
        match self {
            Self::Null => out.extend_from_slice(&config.null_raw),
            Self::Boolean(a) => {
                if a.is_null(row_idx) {
                    out.extend_from_slice(&config.null_raw);
                } else {
                    config.write_bool(out, a.value(row_idx));
                }
            }
            Self::Int8(a) => write_signed_i32(a, row_idx, config, out),
            Self::Int16(a) => write_signed_i32(a, row_idx, config, out),
            Self::Int32(a) => write_signed_i32(a, row_idx, config, out),
            Self::Int64(a) => write_signed_i64(a, row_idx, config, out),
            Self::UInt8(a) => write_unsigned_u32(a, row_idx, config, out),
            Self::UInt16(a) => write_unsigned_u32(a, row_idx, config, out),
            Self::UInt32(a) => write_unsigned_u32(a, row_idx, config, out),
            Self::UInt64(a) => write_unsigned_u64(a, row_idx, config, out),
            Self::Decimal32 { array, scale } => {
                if array.is_null(row_idx) {
                    out.extend_from_slice(&config.null_raw);
                } else {
                    let v = array.values()[row_idx];
                    let mut buf = [0u8; 11];
                    let digits = format_u32(v.unsigned_abs(), &mut buf);
                    write_decimal_digits(config, out, scratch, v < 0, digits, *scale);
                }
            }
            Self::Decimal64 { array, scale } => {
                if array.is_null(row_idx) {
                    out.extend_from_slice(&config.null_raw);
                } else {
                    let v = array.values()[row_idx];
                    let mut buf = [0u8; 20];
                    let digits = format_u64(v.unsigned_abs(), &mut buf);
                    write_decimal_digits(config, out, scratch, v < 0, digits, *scale);
                }
            }
            Self::Decimal128 { array, scale } => {
                if array.is_null(row_idx) {
                    out.extend_from_slice(&config.null_raw);
                } else {
                    let v = array.values()[row_idx];
                    let mut buf = [0u8; 40];
                    let digits = format_u128(v.unsigned_abs(), &mut buf);
                    write_decimal_digits(config, out, scratch, v < 0, digits, *scale);
                }
            }
            Self::Date32(a) => write_date32(a, row_idx, config, out)?,
            Self::Date64(a) => write_date64(a, row_idx, config, out)?,
            Self::Time32Second(a) => write_time32_s(a, row_idx, config, out)?,
            Self::Time32Millisecond(a) => write_time32_ms(a, row_idx, config, out)?,
            Self::Time64Microsecond(a) => write_time64_us(a, row_idx, config, out)?,
            Self::Time64Nanosecond(a) => write_time64_ns(a, row_idx, config, out)?,
            Self::Timestamp {
                values,
                array,
                has_nulls,
                unit,
                tz,
            } => write_timestamp(
                values[row_idx],
                *has_nulls && array.is_null(row_idx),
                array.data_type(),
                *unit,
                tz,
                config,
                out,
            )?,
            Self::Utf8 {
                array,
                trim_leading,
                trim_trailing,
            } => write_string_value(
                array.is_null(row_idx),
                || array.value(row_idx),
                *trim_leading,
                *trim_trailing,
                config,
                out,
            ),
            Self::LargeUtf8 {
                array,
                trim_leading,
                trim_trailing,
            } => write_string_value(
                array.is_null(row_idx),
                || array.value(row_idx),
                *trim_leading,
                *trim_trailing,
                config,
                out,
            ),
            Self::Utf8View {
                array,
                trim_leading,
                trim_trailing,
            } => write_string_value(
                array.is_null(row_idx),
                || array.value(row_idx),
                *trim_leading,
                *trim_trailing,
                config,
                out,
            ),
            Self::Binary(a) => write_binary_opt(
                a.is_null(row_idx),
                || a.value(row_idx),
                config,
                out,
                scratch,
            ),
            Self::LargeBinary(a) => write_binary_opt(
                a.is_null(row_idx),
                || a.value(row_idx),
                config,
                out,
                scratch,
            ),
            Self::FixedSizeBinary(a) => write_binary_opt(
                a.is_null(row_idx),
                || a.value(row_idx),
                config,
                out,
                scratch,
            ),
            Self::BinaryView(a) => write_binary_opt(
                a.is_null(row_idx),
                || a.value(row_idx),
                config,
                out,
                scratch,
            ),
            Self::Dictionary {
                keys,
                values,
                cache,
            } => match keys.value_index(row_idx) {
                None => out.extend_from_slice(&config.null_raw),
                Some(val_idx) => {
                    if let Some(cache) = cache {
                        let (start, len) = cache.entries[val_idx];
                        if start != u32::MAX {
                            let s = start as usize;
                            out.extend_from_slice(&cache.data[s..s + len as usize]);
                            return Ok(());
                        }
                        let data_start = cache.data.len();
                        if let Err(e) =
                            values.write_value(val_idx, config, &mut cache.data, scratch)
                        {
                            cache.data.truncate(data_start);
                            return Err(e);
                        }
                        let encoded = &cache.data[data_start..];
                        out.extend_from_slice(encoded);
                        if let (Ok(s32), Ok(l32)) =
                            (u32::try_from(data_start), u32::try_from(encoded.len()))
                            && s32 != u32::MAX
                        {
                            cache.entries[val_idx] = (s32, l32);
                        } else {
                            cache.data.truncate(data_start);
                        }
                    } else {
                        values.write_value(val_idx, config, out, scratch)?;
                    }
                }
            },
            Self::Formatter {
                formatter,
                array,
                has_nulls,
                direct_numeric,
            } => {
                if *direct_numeric {
                    if *has_nulls && array.is_null(row_idx) {
                        out.extend_from_slice(&config.null_raw);
                    } else if matches!(config.quote_style, InternalQuoteStyle::Always) {
                        out.push(config.quote);
                        formatter
                            .value(row_idx)
                            .write(&mut BytesFmtWriter(out))
                            .map_err(Box::new)?;
                        out.push(config.quote);
                    } else {
                        formatter
                            .value(row_idx)
                            .write(&mut BytesFmtWriter(out))
                            .map_err(Box::new)?;
                    }
                } else {
                    scratch.clear();
                    formatter
                        .value(row_idx)
                        .write(&mut BytesFmtWriter(scratch))
                        .map_err(Box::new)?;
                    config.write_field_bytes(out, scratch);
                }
            }
        }
        Ok(())
    }
}

#[inline]
fn write_signed_i32<T>(
    array: &PrimitiveArray<T>,
    row_idx: usize,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) where
    T: ArrowPrimitiveType,
    T::Native: Into<i32>,
{
    if array.is_null(row_idx) {
        out.extend_from_slice(&config.null_raw);
    } else {
        let mut buf = [0u8; 11];
        let digits = format_i32(array.values()[row_idx].into(), &mut buf);
        config.write_numeric_bytes(out, digits, config.int_safe_unquoted);
    }
}

#[inline]
fn write_signed_i64(array: &Int64Array, row_idx: usize, config: &CsvConfig, out: &mut Vec<u8>) {
    if array.is_null(row_idx) {
        out.extend_from_slice(&config.null_raw);
    } else {
        let mut buf = [0u8; 20];
        let digits = format_i64(array.values()[row_idx], &mut buf);
        config.write_numeric_bytes(out, digits, config.int_safe_unquoted);
    }
}

#[inline]
fn write_unsigned_u32<T>(
    array: &PrimitiveArray<T>,
    row_idx: usize,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) where
    T: ArrowPrimitiveType,
    T::Native: Into<u32>,
{
    if array.is_null(row_idx) {
        out.extend_from_slice(&config.null_raw);
    } else {
        let mut buf = [0u8; 11];
        let digits = format_u32(array.values()[row_idx].into(), &mut buf);
        config.write_numeric_bytes(out, digits, config.int_safe_unquoted);
    }
}

#[inline]
fn write_unsigned_u64(array: &UInt64Array, row_idx: usize, config: &CsvConfig, out: &mut Vec<u8>) {
    if array.is_null(row_idx) {
        out.extend_from_slice(&config.null_raw);
    } else {
        let mut buf = [0u8; 20];
        let digits = format_u64(array.values()[row_idx], &mut buf);
        config.write_numeric_bytes(out, digits, config.int_safe_unquoted);
    }
}

#[cold]
#[inline(never)]
fn temporal_cast_error<V: std::fmt::Display>(
    value: V,
    data_type: &DataType,
) -> Result<(), Box<ArrowError>> {
    Err(Box::new(ArrowError::CastError(format!(
        "Failed to convert {value} to temporal for {data_type}"
    ))))
}

#[cold]
#[inline(never)]
fn datetime_cast_error(value: i64, data_type: &DataType) -> Result<(), Box<ArrowError>> {
    Err(Box::new(ArrowError::CastError(format!(
        "Failed to convert {value} to datetime for {data_type}"
    ))))
}

#[inline]
fn write_date32(
    array: &Date32Array,
    row_idx: usize,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) -> Result<(), Box<ArrowError>> {
    if array.is_null(row_idx) {
        out.extend_from_slice(&config.null_raw);
        return Ok(());
    }
    let v = array.values()[row_idx];
    let days = i64::from(v);
    if (MIN_FAST_DAYS..=MAX_FAST_DAYS).contains(&days) {
        let mut buf = [0u8; 10];
        write_fast_date(days, &mut buf, 0);
        config.write_rfc3339_bytes(out, &buf);
        Ok(())
    } else {
        write_date32_slow(v, array.data_type(), config, out)
    }
}

#[cold]
#[inline(never)]
fn write_date32_slow(
    v: i32,
    data_type: &DataType,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) -> Result<(), Box<ArrowError>> {
    let Some(dt) = date32_to_datetime(v) else {
        return temporal_cast_error(v, data_type);
    };
    let mut tmp = Vec::with_capacity(16);
    write!(BytesFmtWriter(&mut tmp), "{:?}", dt.date())
        .map_err(|_| Box::new(ArrowError::CastError("Format error".to_string())))?;
    config.write_rfc3339_bytes(out, &tmp);
    Ok(())
}

#[inline]
fn write_date64(
    array: &Date64Array,
    row_idx: usize,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) -> Result<(), Box<ArrowError>> {
    if array.is_null(row_idx) {
        out.extend_from_slice(&config.null_raw);
        return Ok(());
    }
    let v = array.values()[row_idx];
    let secs = v.div_euclid(1_000);
    let ms = v.rem_euclid(1_000) as u32;
    let days = secs.div_euclid(86_400);
    if (MIN_FAST_DAYS..=MAX_FAST_DAYS).contains(&days) {
        let secs_in_day = secs.rem_euclid(86_400) as u32;
        let mut buf = [0u8; 24];
        write_fast_date(days, &mut buf, 0);
        buf[10] = b'T';
        let end = write_fast_time(secs_in_day, ms * 1_000_000, &mut buf, 11);
        config.write_rfc3339_bytes(out, &buf[..end]);
        Ok(())
    } else {
        write_date64_slow(v, array.data_type(), config, out)
    }
}

#[cold]
#[inline(never)]
fn write_date64_slow(
    v: i64,
    data_type: &DataType,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) -> Result<(), Box<ArrowError>> {
    let Some(dt) = date64_to_datetime(v) else {
        return temporal_cast_error(v, data_type);
    };
    let mut tmp = Vec::with_capacity(32);
    write!(BytesFmtWriter(&mut tmp), "{dt:?}")
        .map_err(|_| Box::new(ArrowError::CastError("Format error".to_string())))?;
    config.write_rfc3339_bytes(out, &tmp);
    Ok(())
}

#[inline]
fn write_time32_s(
    array: &Time32SecondArray,
    row_idx: usize,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) -> Result<(), Box<ArrowError>> {
    if array.is_null(row_idx) {
        out.extend_from_slice(&config.null_raw);
        return Ok(());
    }
    let v = array.values()[row_idx];
    if (0..86_400).contains(&v) {
        let mut buf = [0u8; 8];
        let end = write_fast_time(v as u32, 0, &mut buf, 0);
        config.write_rfc3339_bytes(out, &buf[..end]);
        Ok(())
    } else {
        temporal_cast_error(v, array.data_type())
    }
}

#[inline]
fn write_time32_ms(
    array: &Time32MillisecondArray,
    row_idx: usize,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) -> Result<(), Box<ArrowError>> {
    if array.is_null(row_idx) {
        out.extend_from_slice(&config.null_raw);
        return Ok(());
    }
    let v = array.values()[row_idx];
    if (0..86_400_000).contains(&v) {
        let secs = (v / 1_000) as u32;
        let ms = (v % 1_000) as u32;
        let mut buf = [0u8; 12];
        let end = write_fast_time(secs, ms * 1_000_000, &mut buf, 0);
        config.write_rfc3339_bytes(out, &buf[..end]);
        Ok(())
    } else {
        temporal_cast_error(v, array.data_type())
    }
}

#[inline]
fn write_time64_us(
    array: &Time64MicrosecondArray,
    row_idx: usize,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) -> Result<(), Box<ArrowError>> {
    if array.is_null(row_idx) {
        out.extend_from_slice(&config.null_raw);
        return Ok(());
    }
    let v = array.values()[row_idx];
    if (0..86_400_000_000).contains(&v) {
        let secs = (v / 1_000_000) as u32;
        let us = (v % 1_000_000) as u32;
        let mut buf = [0u8; 16];
        let end = write_fast_time(secs, us * 1_000, &mut buf, 0);
        config.write_rfc3339_bytes(out, &buf[..end]);
        Ok(())
    } else {
        temporal_cast_error(v, array.data_type())
    }
}

#[inline]
fn write_time64_ns(
    array: &Time64NanosecondArray,
    row_idx: usize,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) -> Result<(), Box<ArrowError>> {
    if array.is_null(row_idx) {
        out.extend_from_slice(&config.null_raw);
        return Ok(());
    }
    let v = array.values()[row_idx];
    if (0..86_400_000_000_000).contains(&v) {
        let secs = (v / 1_000_000_000) as u32;
        let nanos = (v % 1_000_000_000) as u32;
        let mut buf = [0u8; 20];
        let end = write_fast_time(secs, nanos, &mut buf, 0);
        config.write_rfc3339_bytes(out, &buf[..end]);
        Ok(())
    } else {
        temporal_cast_error(v, array.data_type())
    }
}

#[inline]
fn write_fast_ts_with_offset(
    utc_secs: i64,
    nanos: u32,
    offset_secs: i32,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) {
    let local_secs = utc_secs + i64::from(offset_secs);
    let days = local_secs.div_euclid(86_400);
    let secs_in_day = local_secs.rem_euclid(86_400) as u32;
    let mut buf = [0u8; 36];
    write_fast_date(days, &mut buf, 0);
    buf[10] = b'T';
    let pos = write_fast_time(secs_in_day, nanos, &mut buf, 11);
    let end = write_fast_offset(offset_secs, &mut buf, pos);
    config.write_rfc3339_bytes(out, &buf[..end]);
}

#[inline]
fn write_timestamp(
    v: i64,
    is_null: bool,
    data_type: &DataType,
    unit: TimeUnit,
    tz: &TimestampTz,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) -> Result<(), Box<ArrowError>> {
    if is_null {
        out.extend_from_slice(&config.null_raw);
        return Ok(());
    }
    let (utc_secs, nanos) = match unit {
        TimeUnit::Second => (v, 0u32),
        TimeUnit::Millisecond => (v.div_euclid(1_000), v.rem_euclid(1_000) as u32 * 1_000_000),
        TimeUnit::Microsecond => (
            v.div_euclid(1_000_000),
            v.rem_euclid(1_000_000) as u32 * 1_000,
        ),
        TimeUnit::Nanosecond => (
            v.div_euclid(1_000_000_000),
            v.rem_euclid(1_000_000_000) as u32,
        ),
    };

    match tz {
        TimestampTz::Naive => {
            let days = utc_secs.div_euclid(86_400);
            if (MIN_FAST_DAYS..=MAX_FAST_DAYS).contains(&days) {
                let secs_in_day = utc_secs.rem_euclid(86_400) as u32;
                let mut buf = [0u8; 32];
                write_fast_date(days, &mut buf, 0);
                buf[10] = b'T';
                let end = write_fast_time(secs_in_day, nanos, &mut buf, 11);
                config.write_rfc3339_bytes(out, &buf[..end]);
                Ok(())
            } else {
                write_timestamp_slow(v, data_type, unit, tz, config, out)
            }
        }
        TimestampTz::FixedOffset(offset_secs) => {
            let utc_days = utc_secs.div_euclid(86_400);
            // Leave a 1-day margin on both ends so any +/-24h fixed offset stays in fast range.
            if (MIN_FAST_DAYS + 1..=MAX_FAST_DAYS - 1).contains(&utc_days) {
                write_fast_ts_with_offset(utc_secs, nanos, *offset_secs, config, out);
                Ok(())
            } else {
                write_timestamp_slow(v, data_type, unit, tz, config, out)
            }
        }
        TimestampTz::Dynamic(parsed_tz) => {
            let utc_days = utc_secs.div_euclid(86_400);
            if (MIN_FAST_DAYS + 1..=MAX_FAST_DAYS - 1).contains(&utc_days) {
                let Some(dt) = DateTime::from_timestamp(utc_secs, nanos) else {
                    return datetime_cast_error(v, data_type);
                };
                let naive = dt.naive_utc();
                let raw_offset = parsed_tz
                    .offset_from_utc_datetime(&naive)
                    .fix()
                    .local_minus_utc();
                let offset_secs = if raw_offset % 60 == 0 { raw_offset } else { 0 };
                write_fast_ts_with_offset(utc_secs, nanos, offset_secs, config, out);
                Ok(())
            } else {
                write_timestamp_slow(v, data_type, unit, tz, config, out)
            }
        }
    }
}

#[cold]
#[inline(never)]
fn write_timestamp_slow(
    v: i64,
    data_type: &DataType,
    unit: TimeUnit,
    tz: &TimestampTz,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) -> Result<(), Box<ArrowError>> {
    let Some(naive) = (match unit {
        TimeUnit::Second => timestamp_s_to_datetime(v),
        TimeUnit::Millisecond => timestamp_ms_to_datetime(v),
        TimeUnit::Microsecond => timestamp_us_to_datetime(v),
        TimeUnit::Nanosecond => timestamp_ns_to_datetime(v),
    }) else {
        return datetime_cast_error(v, data_type);
    };

    let mut tmp = Vec::with_capacity(40);
    match tz {
        TimestampTz::Naive => {
            write!(BytesFmtWriter(&mut tmp), "{naive:?}")
                .map_err(|_| Box::new(ArrowError::CastError("Format error".to_string())))?;
        }
        TimestampTz::FixedOffset(_) | TimestampTz::Dynamic(_) => {
            let parsed_tz = match tz {
                TimestampTz::Dynamic(t) => *t,
                _ => {
                    let DataType::Timestamp(_, Some(tz_str)) = data_type else {
                        unreachable!()
                    };
                    tz_str.parse().map_err(Box::new)?
                }
            };
            let utc = Utc.from_utc_datetime(&naive);
            let date = utc.with_timezone(&parsed_tz);
            let formatted = if date.offset().fix().local_minus_utc() % 60 == 0 {
                date.to_rfc3339_opts(SecondsFormat::AutoSi, true)
            } else {
                utc.to_rfc3339_opts(SecondsFormat::AutoSi, true)
            };
            tmp.extend_from_slice(formatted.as_bytes());
        }
    }
    config.write_rfc3339_bytes(out, &tmp);
    Ok(())
}

#[inline]
fn write_binary_opt<'a, F: FnOnce() -> &'a [u8]>(
    is_null: bool,
    get_value: F,
    config: &CsvConfig,
    out: &mut Vec<u8>,
    scratch: &mut Vec<u8>,
) {
    if is_null {
        out.extend_from_slice(&config.null_raw);
    } else {
        config.write_binary(out, get_value(), scratch);
    }
}

#[inline]
fn write_string_value<'a, F: FnOnce() -> &'a str>(
    is_null: bool,
    get_value: F,
    trim_leading: bool,
    trim_trailing: bool,
    config: &CsvConfig,
    out: &mut Vec<u8>,
) {
    if is_null {
        if trim_leading || trim_trailing {
            out.extend_from_slice(&config.null_trimmed);
        } else {
            out.extend_from_slice(&config.null_raw);
        }
    } else {
        let mut s = get_value();
        if trim_leading {
            s = s.trim_start();
        }
        if trim_trailing {
            s = s.trim_end();
        }
        config.write_field_bytes(out, s.as_bytes());
    }
}

#[cold]
#[inline(never)]
fn format_row_error(row_idx: usize, col_idx: usize, err: ArrowError) -> ArrowError {
    ArrowError::CsvError(format!(
        "Error processing row {}, col {}: {err}",
        row_idx + 1,
        col_idx + 1
    ))
}

fn flush_buf<W: Write>(writer: &mut W, buf: &mut Vec<u8>) -> Result<(), ArrowError> {
    if !buf.is_empty() {
        writer
            .write_all(buf)
            .map_err(|e| ArrowError::CsvError(e.to_string()))?;
        buf.clear();
    }
    Ok(())
}

fn check_field_count(
    first_field_count: &mut Option<usize>,
    num_columns: usize,
) -> Result<(), ArrowError> {
    match *first_field_count {
        None => {
            *first_field_count = Some(num_columns);
            Ok(())
        }
        Some(expected) if expected != num_columns => Err(ArrowError::CsvError(format!(
            "Encountered unequal lengths between records on CSV file. Expected {expected} \
             records, found {num_columns} records"
        ))),
        Some(_) => Ok(()),
    }
}

#[inline]
fn write_row(
    encoders: &mut [ColumnEncoder<'_>],
    row_idx: usize,
    config: &CsvConfig,
    buf: &mut Vec<u8>,
    scratch: &mut Vec<u8>,
    row_start: usize,
) -> Result<(), ArrowError> {
    let delimiter = config.delimiter;
    for (col_idx, encoder) in encoders.iter_mut().enumerate() {
        if col_idx > 0 {
            buf.push(delimiter);
        }
        if let Err(e) = encoder.write_value(row_idx, config, buf, scratch) {
            buf.truncate(row_start);
            return Err(format_row_error(row_idx, col_idx, *e));
        }
    }
    Ok(())
}

/// A CSV writer
///
/// See the [module documentation](crate::writer) for examples.
#[derive(Debug)]
pub struct Writer<W: Write> {
    /// The object to write to
    writer: W,
    /// Precomputed CSV formatting, quoting, and delimiter settings
    config: CsvConfig,
    /// Temporal and null formatting options for `ArrayFormatter`
    format: FormatConfig,
    /// Reusable output buffer flushed in chunks and at the end of `write`
    buf: Vec<u8>,
    /// Reusable scratch buffer for general-case `ArrayFormatter` / binary fallback
    scratch: Vec<u8>,
    /// Whether file should be written with headers, defaults to `true`
    has_headers: bool,
    /// Is the beginning-of-writer
    beginning: bool,
    /// Column count of the first written record, matching `csv::Writer` validation
    first_field_count: Option<usize>,
    /// Whether to ignore leading whitespace in string values
    ignore_leading_whitespace: bool,
    /// Whether to ignore trailing whitespace in string values
    ignore_trailing_whitespace: bool,
}

impl<W: Write> Writer<W> {
    /// Create a new CsvWriter from a writable object, with default options
    ///
    /// See [`WriterBuilder`] for configure options, and the [module
    /// documentation](crate::writer) for examples.
    pub fn new(writer: W) -> Self {
        let delimiter = b',';
        WriterBuilder::new().with_delimiter(delimiter).build(writer)
    }

    /// Write a RecordBatch to the underlying writer
    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), ArrowError> {
        let num_columns = batch.num_columns();
        let num_rows = batch.num_rows();
        if self.buf.capacity() == 0 {
            self.buf.reserve(BUF_FLUSH_THRESHOLD);
        }

        if self.beginning {
            if self.has_headers {
                let row_start = self.buf.len();
                let schema = batch.schema();
                let fields = schema.fields();
                if let Some((first, rest)) = fields.split_first() {
                    self.config
                        .write_field_bytes(&mut self.buf, first.name().as_bytes());
                    let delimiter = self.config.delimiter;
                    for field in rest {
                        self.buf.push(delimiter);
                        self.config
                            .write_field_bytes(&mut self.buf, field.name().as_bytes());
                    }
                }
                check_field_count(&mut self.first_field_count, num_columns)?;
                if self.buf.len() == row_start {
                    self.buf.push(self.config.quote);
                    self.buf.push(self.config.quote);
                }
                self.config.write_terminator(&mut self.buf);
                if self.buf.len() >= BUF_FLUSH_THRESHOLD {
                    flush_buf(&mut self.writer, &mut self.buf)?;
                }
            }
            self.beginning = false;
        }

        let options = self.format.as_format_options();
        let mut encoders = batch
            .columns()
            .iter()
            .map(|a| {
                if a.data_type().is_nested() {
                    Err(ArrowError::CsvError(format!(
                        "Nested type {} is not supported in CSV",
                        a.data_type()
                    )))
                } else {
                    ColumnEncoder::try_new(
                        a.as_ref(),
                        &self.config,
                        &self.format,
                        &options,
                        self.ignore_leading_whitespace,
                        self.ignore_trailing_whitespace,
                        num_rows,
                    )
                }
            })
            .collect::<Result<Vec<_>, ArrowError>>()?;

        if num_rows > 0 {
            let quote = self.config.quote;

            // Validate field count on the first row after formatting it, matching `csv::Writer`.
            let row0_start = self.buf.len();
            write_row(
                &mut encoders,
                0,
                &self.config,
                &mut self.buf,
                &mut self.scratch,
                row0_start,
            )?;
            if let Err(e) = check_field_count(&mut self.first_field_count, num_columns) {
                self.buf.truncate(row0_start);
                return Err(e);
            }
            if self.buf.len() == row0_start {
                self.buf.push(quote);
                self.buf.push(quote);
            }
            self.config.write_terminator(&mut self.buf);
            if self.buf.len() >= BUF_FLUSH_THRESHOLD {
                flush_buf(&mut self.writer, &mut self.buf)?;
            }

            if num_columns >= 2 {
                for row_idx in 1..num_rows {
                    let row_start = self.buf.len();
                    write_row(
                        &mut encoders,
                        row_idx,
                        &self.config,
                        &mut self.buf,
                        &mut self.scratch,
                        row_start,
                    )?;
                    self.config.write_terminator(&mut self.buf);
                    if self.buf.len() >= BUF_FLUSH_THRESHOLD {
                        flush_buf(&mut self.writer, &mut self.buf)?;
                    }
                }
            } else {
                for row_idx in 1..num_rows {
                    let row_start = self.buf.len();
                    write_row(
                        &mut encoders,
                        row_idx,
                        &self.config,
                        &mut self.buf,
                        &mut self.scratch,
                        row_start,
                    )?;
                    if self.buf.len() == row_start {
                        self.buf.push(quote);
                        self.buf.push(quote);
                    }
                    self.config.write_terminator(&mut self.buf);
                    if self.buf.len() >= BUF_FLUSH_THRESHOLD {
                        flush_buf(&mut self.writer, &mut self.buf)?;
                    }
                }
            }
        }

        flush_buf(&mut self.writer, &mut self.buf)?;
        self.writer.flush()?;

        Ok(())
    }

    /// Unwraps this `Writer<W>`, returning the underlying writer.
    pub fn into_inner(mut self) -> W {
        if !self.buf.is_empty() {
            self.writer.write_all(&self.buf).unwrap();
            self.writer.flush().unwrap();
        }
        self.writer
    }
}

impl<W: Write> RecordBatchWriter for Writer<W> {
    fn write(&mut self, batch: &RecordBatch) -> Result<(), ArrowError> {
        self.write(batch)
    }

    fn close(self) -> Result<(), ArrowError> {
        Ok(())
    }
}

/// A CSV writer builder
#[derive(Clone, Debug)]
pub struct WriterBuilder {
    /// Optional column delimiter. Defaults to `b','`
    delimiter: u8,
    /// Whether to write column names as file headers. Defaults to `true`
    has_header: bool,
    /// Optional quote character. Defaults to `b'"'`
    quote: u8,
    /// Optional escape character. Defaults to `b'\\'`
    escape: u8,
    /// Optional line terminator. Defaults to `LF` (`\n`)
    terminator: Terminator,
    /// Enable double quote escapes. Defaults to `true`
    double_quote: bool,
    /// Optional date format for date arrays
    date_format: Option<String>,
    /// Optional datetime format for datetime arrays
    datetime_format: Option<String>,
    /// Optional timestamp format for timestamp arrays
    timestamp_format: Option<String>,
    /// Optional timestamp format for timestamp with timezone arrays
    timestamp_tz_format: Option<String>,
    /// Optional time format for time arrays
    time_format: Option<String>,
    /// Optional value to represent null
    null_value: Option<String>,
    /// Whether to ignore leading whitespace in string values. Defaults to `false`
    ignore_leading_whitespace: bool,
    /// Whether to ignore trailing whitespace in string values. Defaults to `false`
    ignore_trailing_whitespace: bool,
    /// The quoting style to use. Defaults to `QuoteStyle::Necessary`
    quote_style: QuoteStyle,
}

/// The line terminator to use when writing CSV files.
#[derive(Clone, Debug)]
pub enum Terminator {
    /// Use CRLF (`\r\n`) as the line terminator
    CRLF,
    /// Use the specified byte character as the line terminator
    Any(u8),
}

impl Default for WriterBuilder {
    fn default() -> Self {
        WriterBuilder {
            delimiter: b',',
            has_header: true,
            quote: b'"',
            escape: b'\\',
            terminator: Terminator::Any(b'\n'),
            double_quote: true,
            date_format: None,
            datetime_format: None,
            timestamp_format: None,
            timestamp_tz_format: None,
            time_format: None,
            null_value: None,
            ignore_leading_whitespace: false,
            ignore_trailing_whitespace: false,
            quote_style: QuoteStyle::default(),
        }
    }
}

impl WriterBuilder {
    /// Create a new builder for configuring CSV [`Writer`] options.
    ///
    /// To convert a builder into a writer, call [`WriterBuilder::build`]. See
    /// the [module documentation](crate::writer) for more examples.
    ///
    /// # Example
    ///
    /// ```
    /// # use arrow_csv::{Writer, WriterBuilder};
    /// # use std::fs::File;
    ///
    /// fn example() -> Writer<File> {
    ///     let file = File::create("target/out.csv").unwrap();
    ///
    ///     // create a builder that doesn't write headers
    ///     let builder = WriterBuilder::new().with_header(false);
    ///     let writer = builder.build(file);
    ///
    ///     writer
    /// }
    /// ```
    pub fn new() -> Self {
        Self::default()
    }

    /// Set whether to write the CSV file with a header
    pub fn with_header(mut self, header: bool) -> Self {
        self.has_header = header;
        self
    }

    /// Returns `true` if this writer is configured to write a header
    pub fn header(&self) -> bool {
        self.has_header
    }

    /// Set the CSV file's column delimiter as a byte character
    pub fn with_delimiter(mut self, delimiter: u8) -> Self {
        self.delimiter = delimiter;
        self
    }

    /// Get the CSV file's column delimiter as a byte character
    pub fn delimiter(&self) -> u8 {
        self.delimiter
    }

    /// Set the CSV file's quote character as a byte character
    pub fn with_quote(mut self, quote: u8) -> Self {
        self.quote = quote;
        self
    }

    /// Get the CSV file's quote character as a byte character
    pub fn quote(&self) -> u8 {
        self.quote
    }

    /// Set the CSV file's escape character as a byte character
    ///
    /// In some variants of CSV, quotes are escaped using a special escape
    /// character like `\` (instead of escaping quotes by doubling them).
    ///
    /// By default, writing these idiosyncratic escapes is disabled, and is
    /// only used when `double_quote` is disabled.
    pub fn with_escape(mut self, escape: u8) -> Self {
        self.escape = escape;
        self
    }

    /// Get the CSV file's escape character as a byte character
    pub fn escape(&self) -> u8 {
        self.escape
    }

    /// Set whether to enable double quote escapes
    ///
    /// When enabled (which is the default), quotes are escaped by doubling
    /// them. e.g., `"` escapes to `""`.
    ///
    /// When disabled, quotes are escaped with the escape character (which
    /// is `\\` by default).
    pub fn with_double_quote(mut self, double_quote: bool) -> Self {
        self.double_quote = double_quote;
        self
    }

    /// Get whether double quote escapes are enabled
    pub fn double_quote(&self) -> bool {
        self.double_quote
    }

    /// Set the CSV file's date format
    pub fn with_date_format(mut self, format: String) -> Self {
        self.date_format = Some(format);
        self
    }

    /// Get the CSV file's date format if set, defaults to RFC3339
    pub fn date_format(&self) -> Option<&str> {
        self.date_format.as_deref()
    }

    /// Set the CSV file's datetime format
    pub fn with_datetime_format(mut self, format: String) -> Self {
        self.datetime_format = Some(format);
        self
    }

    /// Get the CSV file's datetime format if set, defaults to RFC3339
    pub fn datetime_format(&self) -> Option<&str> {
        self.datetime_format.as_deref()
    }

    /// Set the CSV file's time format
    pub fn with_time_format(mut self, format: String) -> Self {
        self.time_format = Some(format);
        self
    }

    /// Get the CSV file's datetime time if set, defaults to RFC3339
    pub fn time_format(&self) -> Option<&str> {
        self.time_format.as_deref()
    }

    /// Set the CSV file's timestamp format
    pub fn with_timestamp_format(mut self, format: String) -> Self {
        self.timestamp_format = Some(format);
        self
    }

    /// Get the CSV file's timestamp format if set, defaults to RFC3339
    pub fn timestamp_format(&self) -> Option<&str> {
        self.timestamp_format.as_deref()
    }

    /// Set the CSV file's timestamp tz format
    pub fn with_timestamp_tz_format(mut self, tz_format: String) -> Self {
        self.timestamp_tz_format = Some(tz_format);
        self
    }

    /// Get the CSV file's timestamp tz format if set, defaults to RFC3339
    pub fn timestamp_tz_format(&self) -> Option<&str> {
        self.timestamp_tz_format.as_deref()
    }

    /// Set the value to represent null in output
    pub fn with_null(mut self, null_value: String) -> Self {
        self.null_value = Some(null_value);
        self
    }

    /// Get the value to represent null in output
    pub fn null(&self) -> &str {
        self.null_value.as_deref().unwrap_or(DEFAULT_NULL_VALUE)
    }

    /// Set whether to ignore leading whitespace in string values
    /// For example, a string value such as "   foo" will be written as "foo"
    pub fn with_ignore_leading_whitespace(mut self, ignore: bool) -> Self {
        self.ignore_leading_whitespace = ignore;
        self
    }

    /// Get whether to ignore leading whitespace in string values
    pub fn ignore_leading_whitespace(&self) -> bool {
        self.ignore_leading_whitespace
    }

    /// Set whether to ignore trailing whitespace in string values
    /// For example, a string value such as "foo    " will be written as "foo"
    pub fn with_ignore_trailing_whitespace(mut self, ignore: bool) -> Self {
        self.ignore_trailing_whitespace = ignore;
        self
    }

    /// Get whether to ignore trailing whitespace in string values
    pub fn ignore_trailing_whitespace(&self) -> bool {
        self.ignore_trailing_whitespace
    }

    /// Set the quoting style for writing CSV files
    ///
    /// # Example
    ///
    /// ```
    /// use arrow_csv::{WriterBuilder, QuoteStyle};
    ///
    /// // Quote all fields (equivalent to Spark's quoteAll=true)
    /// let builder = WriterBuilder::new()
    ///     .with_quote_style(QuoteStyle::Always);
    ///
    /// // Only quote when necessary (default)
    /// let builder = WriterBuilder::new()
    ///     .with_quote_style(QuoteStyle::Necessary);
    /// ```
    pub fn with_quote_style(mut self, quote_style: QuoteStyle) -> Self {
        self.quote_style = quote_style;
        self
    }

    /// Get the configured quoting style
    pub fn quote_style(&self) -> QuoteStyle {
        self.quote_style
    }

    /// Set the CSV file's line terminator
    pub fn with_line_terminator(mut self, terminator: Terminator) -> Self {
        self.terminator = terminator;
        self
    }

    /// Get the CSV file's line terminator, defaults to `LF` (`\n`)
    pub fn line_terminator(&self) -> &Terminator {
        &self.terminator
    }

    /// Create a new `Writer`
    pub fn build<W: Write>(self, writer: W) -> Writer<W> {
        let null_str = self.null_value.as_deref().unwrap_or(DEFAULT_NULL_VALUE);
        let config = CsvConfig::new(
            self.delimiter,
            self.quote,
            self.escape,
            self.double_quote,
            self.terminator,
            self.quote_style,
            null_str,
            self.ignore_leading_whitespace,
            self.ignore_trailing_whitespace,
        );
        let format = FormatConfig {
            date_format: self.date_format,
            datetime_format: self.datetime_format,
            timestamp_format: self.timestamp_format,
            timestamp_tz_format: self.timestamp_tz_format,
            time_format: self.time_format,
            null_value: self.null_value,
        };
        Writer {
            writer,
            config,
            format,
            buf: Vec::new(),
            scratch: Vec::new(),
            beginning: true,
            first_field_count: None,
            has_headers: self.has_header,
            ignore_leading_whitespace: self.ignore_leading_whitespace,
            ignore_trailing_whitespace: self.ignore_trailing_whitespace,
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::verbose_file_reads,
    reason = "`tempfile::tempfile()` has no path, so the contents can only be read back through the handle"
)]
mod tests {
    use super::*;

    use crate::ReaderBuilder;
    use arrow_array::builder::{
        BinaryBuilder, Decimal32Builder, Decimal64Builder, Decimal128Builder, Decimal256Builder,
        FixedSizeBinaryBuilder, LargeBinaryBuilder,
    };
    use arrow_array::types::*;
    use arrow_array::{LargeStringArray, StringViewArray};
    use arrow_buffer::i256;
    use core::str;
    use rstest::rstest;
    use std::io::{Cursor, Read, Seek};
    use std::sync::Arc;

    #[test]
    fn test_write_csv() {
        let schema = Schema::new(vec![
            Field::new("c1", DataType::Utf8, false),
            Field::new("c2", DataType::Float64, true),
            Field::new("c3", DataType::UInt32, false),
            Field::new("c4", DataType::Boolean, true),
            Field::new("c5", DataType::Timestamp(TimeUnit::Millisecond, None), true),
            Field::new("c6", DataType::Time32(TimeUnit::Second), false),
            Field::new_dictionary("c7", DataType::Int32, DataType::Utf8, false),
        ]);

        let c1 = StringArray::from(vec![
            "Lorem ipsum dolor sit amet",
            "consectetur adipiscing elit",
            "sed do eiusmod tempor",
        ]);
        let c2 =
            PrimitiveArray::<Float64Type>::from(vec![Some(123.564532), None, Some(-556132.25)]);
        let c3 = PrimitiveArray::<UInt32Type>::from(vec![3, 2, 1]);
        let c4 = BooleanArray::from(vec![Some(true), Some(false), None]);
        let c5 =
            TimestampMillisecondArray::from(vec![None, Some(1555584887378), Some(1555555555555)]);
        let c6 = Time32SecondArray::from(vec![1234, 24680, 85563]);
        let c7: DictionaryArray<Int32Type> =
            vec!["cupcakes", "cupcakes", "foo"].into_iter().collect();

        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(c1),
                Arc::new(c2),
                Arc::new(c3),
                Arc::new(c4),
                Arc::new(c5),
                Arc::new(c6),
                Arc::new(c7),
            ],
        )
        .unwrap();

        let mut file = tempfile::tempfile().unwrap();

        let mut writer = Writer::new(&mut file);
        let batches = vec![&batch, &batch];
        for batch in batches {
            writer.write(batch).unwrap();
        }
        drop(writer);

        // check that file was written successfully
        file.rewind().unwrap();
        let mut buffer: Vec<u8> = vec![];
        file.read_to_end(&mut buffer).unwrap();

        let expected = r"c1,c2,c3,c4,c5,c6,c7
Lorem ipsum dolor sit amet,123.564532,3,true,,00:20:34,cupcakes
consectetur adipiscing elit,,2,false,2019-04-18T10:54:47.378,06:51:20,cupcakes
sed do eiusmod tempor,-556132.25,1,,2019-04-18T02:45:55.555,23:46:03,foo
Lorem ipsum dolor sit amet,123.564532,3,true,,00:20:34,cupcakes
consectetur adipiscing elit,,2,false,2019-04-18T10:54:47.378,06:51:20,cupcakes
sed do eiusmod tempor,-556132.25,1,,2019-04-18T02:45:55.555,23:46:03,foo
";
        assert_eq!(expected, str::from_utf8(&buffer).unwrap());
    }

    #[test]
    fn test_write_csv_decimal() {
        let schema = Schema::new(vec![
            Field::new("c1", DataType::Decimal32(9, 6), true),
            Field::new("c2", DataType::Decimal64(17, 6), true),
            Field::new("c3", DataType::Decimal128(38, 6), true),
            Field::new("c4", DataType::Decimal256(76, 6), true),
        ]);

        let mut c1_builder = Decimal32Builder::new().with_data_type(DataType::Decimal32(9, 6));
        c1_builder.extend(vec![Some(-3335724), Some(2179404), None, Some(290472)]);
        let c1 = c1_builder.finish();

        let mut c2_builder = Decimal64Builder::new().with_data_type(DataType::Decimal64(17, 6));
        c2_builder.extend(vec![Some(-3335724), Some(2179404), None, Some(290472)]);
        let c2 = c2_builder.finish();

        let mut c3_builder = Decimal128Builder::new().with_data_type(DataType::Decimal128(38, 6));
        c3_builder.extend(vec![Some(-3335724), Some(2179404), None, Some(290472)]);
        let c3 = c3_builder.finish();

        let mut c4_builder = Decimal256Builder::new().with_data_type(DataType::Decimal256(76, 6));
        c4_builder.extend(vec![
            Some(i256::from_i128(-3335724)),
            Some(i256::from_i128(2179404)),
            None,
            Some(i256::from_i128(290472)),
        ]);
        let c4 = c4_builder.finish();

        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(c1), Arc::new(c2), Arc::new(c3), Arc::new(c4)],
        )
        .unwrap();

        let mut file = tempfile::tempfile().unwrap();

        let mut writer = Writer::new(&mut file);
        let batches = vec![&batch, &batch];
        for batch in batches {
            writer.write(batch).unwrap();
        }
        drop(writer);

        // check that file was written successfully
        file.rewind().unwrap();
        let mut buffer: Vec<u8> = vec![];
        file.read_to_end(&mut buffer).unwrap();

        let expected = r"c1,c2,c3,c4
-3.335724,-3.335724,-3.335724,-3.335724
2.179404,2.179404,2.179404,2.179404
,,,
0.290472,0.290472,0.290472,0.290472
-3.335724,-3.335724,-3.335724,-3.335724
2.179404,2.179404,2.179404,2.179404
,,,
0.290472,0.290472,0.290472,0.290472
";
        assert_eq!(expected, str::from_utf8(&buffer).unwrap());
    }

    #[rstest]
    #[case::custom_delimiter_quote_null_and_time(
        WriterBuilder::new()
            .with_header(false)
            .with_delimiter(b'|')
            .with_quote(b'\'')
            .with_null("NULL".to_string())
            .with_time_format("%r".to_string()),
        "'Lorem ipsum \ndolor sit amet'|123.564532|3|true|12:20:34 AM\nconsectetur \"adipiscing\" elit|NULL|2|false|06:51:20 AM\nsed do eiusmod tempor|-556132.25|1|NULL|11:46:03 PM\n"
    )]
    #[case::custom_escape_with_header(
        WriterBuilder::new()
            .with_header(true)
            .with_double_quote(false)
            .with_escape(b'$'),
        "c1,c2,c3,c4,c6\n\"Lorem ipsum \ndolor sit amet\",123.564532,3,true,00:20:34\n\"consectetur $\"adipiscing$\" elit\",,2,false,06:51:20\nsed do eiusmod tempor,-556132.25,1,,23:46:03\n"
    )]
    fn test_write_csv_custom_options(#[case] builder: WriterBuilder, #[case] expected: &str) {
        let schema = Schema::new(vec![
            Field::new("c1", DataType::Utf8, false),
            Field::new("c2", DataType::Float64, true),
            Field::new("c3", DataType::UInt32, false),
            Field::new("c4", DataType::Boolean, true),
            Field::new("c6", DataType::Time32(TimeUnit::Second), false),
        ]);

        let c1 = StringArray::from(vec![
            "Lorem ipsum \ndolor sit amet",
            "consectetur \"adipiscing\" elit",
            "sed do eiusmod tempor",
        ]);
        let c2 =
            PrimitiveArray::<Float64Type>::from(vec![Some(123.564532), None, Some(-556132.25)]);
        let c3 = PrimitiveArray::<UInt32Type>::from(vec![3, 2, 1]);
        let c4 = BooleanArray::from(vec![Some(true), Some(false), None]);
        let c6 = Time32SecondArray::from(vec![1234, 24680, 85563]);

        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(c1),
                Arc::new(c2),
                Arc::new(c3),
                Arc::new(c4),
                Arc::new(c6),
            ],
        )
        .unwrap();

        let mut file = tempfile::tempfile().unwrap();
        let mut writer = builder.build(&mut file);
        writer.write(&batch).unwrap();
        drop(writer);

        file.rewind().unwrap();
        let mut buffer: Vec<u8> = vec![];
        file.read_to_end(&mut buffer).unwrap();
        assert_eq!(String::from_utf8(buffer).unwrap(), expected);
    }

    #[test]
    fn test_conversion_consistency() {
        // test if we can serialize and deserialize whilst retaining the same type information/ precision

        let schema = Schema::new(vec![
            Field::new("c1", DataType::Date32, false),
            Field::new("c2", DataType::Date64, false),
            Field::new("c3", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
        ]);

        let nanoseconds = vec![
            1599566300000000000,
            1599566200000000000,
            1599566100000000000,
        ];
        let c1 = Date32Array::from(vec![3, 2, 1]);
        let c2 = Date64Array::from(vec![3, 2, 1]);
        let c3 = TimestampNanosecondArray::from(nanoseconds.clone());

        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![Arc::new(c1), Arc::new(c2), Arc::new(c3)],
        )
        .unwrap();

        let builder = WriterBuilder::new().with_header(false);

        let mut buf: Cursor<Vec<u8>> = Default::default();
        // drop the writer early to release the borrow.
        {
            let mut writer = builder.build(&mut buf);
            writer.write(&batch).unwrap();
        }
        buf.set_position(0);

        let mut reader = ReaderBuilder::new(Arc::new(schema))
            .with_batch_size(3)
            .build_buffered(buf)
            .unwrap();

        let rb = reader.next().unwrap().unwrap();
        let c1 = rb.column(0).as_any().downcast_ref::<Date32Array>().unwrap();
        let c2 = rb.column(1).as_any().downcast_ref::<Date64Array>().unwrap();
        let c3 = rb
            .column(2)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();

        let actual = c1.into_iter().collect::<Vec<_>>();
        let expected = vec![Some(3), Some(2), Some(1)];
        assert_eq!(actual, expected);
        let actual = c2.into_iter().collect::<Vec<_>>();
        let expected = vec![Some(3), Some(2), Some(1)];
        assert_eq!(actual, expected);
        let actual = c3.into_iter().collect::<Vec<_>>();
        let expected = nanoseconds.into_iter().map(Some).collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_write_csv_invalid_cast() {
        let schema = Schema::new(vec![
            Field::new("c0", DataType::UInt32, false),
            Field::new("c1", DataType::Date64, false),
        ]);

        let c0 = UInt32Array::from(vec![Some(123), Some(234)]);
        let c1 = Date64Array::from(vec![Some(1926632005177), Some(1926632005177685347)]);
        let batch =
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(c0), Arc::new(c1)]).unwrap();

        let mut file = tempfile::tempfile().unwrap();
        let mut writer = Writer::new(&mut file);
        let batches = vec![&batch, &batch];

        for batch in batches {
            let err = writer.write(batch).unwrap_err().to_string();
            assert_eq!(
                err,
                "Csv error: Error processing row 2, col 2: Cast error: Failed to convert 1926632005177685347 to temporal for Date64"
            )
        }
        drop(writer);
    }

    #[test]
    fn test_write_csv_using_rfc3339() {
        let schema = Schema::new(vec![
            Field::new(
                "c1",
                DataType::Timestamp(TimeUnit::Millisecond, Some("+00:00".into())),
                true,
            ),
            Field::new("c2", DataType::Timestamp(TimeUnit::Millisecond, None), true),
            Field::new("c3", DataType::Date32, false),
            Field::new("c4", DataType::Time32(TimeUnit::Second), false),
        ]);

        let c1 = TimestampMillisecondArray::from(vec![Some(1555584887378), Some(1635577147000)])
            .with_timezone("+00:00".to_string());
        let c2 = TimestampMillisecondArray::from(vec![Some(1555584887378), Some(1635577147000)]);
        let c3 = Date32Array::from(vec![3, 2]);
        let c4 = Time32SecondArray::from(vec![1234, 24680]);

        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(c1), Arc::new(c2), Arc::new(c3), Arc::new(c4)],
        )
        .unwrap();

        let mut file = tempfile::tempfile().unwrap();

        let builder = WriterBuilder::new();
        let mut writer = builder.build(&mut file);
        let batches = vec![&batch];
        for batch in batches {
            writer.write(batch).unwrap();
        }
        drop(writer);

        file.rewind().unwrap();
        let mut buffer: Vec<u8> = vec![];
        file.read_to_end(&mut buffer).unwrap();

        assert_eq!(
            "c1,c2,c3,c4
2019-04-18T10:54:47.378Z,2019-04-18T10:54:47.378,1970-01-04,00:20:34
2021-10-30T06:59:07Z,2021-10-30T06:59:07,1970-01-03,06:51:20\n",
            String::from_utf8(buffer).unwrap()
        );
    }

    #[test]
    fn test_write_csv_tz_format() {
        let schema = Schema::new(vec![
            Field::new(
                "c1",
                DataType::Timestamp(TimeUnit::Millisecond, Some("+02:00".into())),
                true,
            ),
            Field::new(
                "c2",
                DataType::Timestamp(TimeUnit::Second, Some("+04:00".into())),
                true,
            ),
        ]);
        let c1 = TimestampMillisecondArray::from(vec![Some(1_000), Some(2_000)])
            .with_timezone("+02:00".to_string());
        let c2 = TimestampSecondArray::from(vec![Some(1_000_000), None])
            .with_timezone("+04:00".to_string());
        let batch =
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(c1), Arc::new(c2)]).unwrap();

        let mut file = tempfile::tempfile().unwrap();
        let mut writer = WriterBuilder::new()
            .with_timestamp_tz_format("%M:%H".to_string())
            .build(&mut file);
        writer.write(&batch).unwrap();

        drop(writer);
        file.rewind().unwrap();
        let mut buffer: Vec<u8> = vec![];
        file.read_to_end(&mut buffer).unwrap();

        let output = String::from_utf8(buffer).unwrap();
        assert_eq!(output, "c1,c2\n00:02,46:17\n00:02,\n");
    }

    #[test]
    fn test_write_csv_with_lf_terminator() {
        let output = write_batch_with_terminator(Terminator::Any(b'\n'));
        assert_eq!(output, "c1,c2\nhello,1\nworld,2\n");
    }

    #[test]
    fn test_write_csv_with_crlf_terminator() {
        let output = write_batch_with_terminator(Terminator::CRLF);
        assert_eq!(output, "c1,c2\r\nhello,1\r\nworld,2\r\n");
    }

    #[test]
    fn test_write_csv_with_any_terminator() {
        let output = write_batch_with_terminator(Terminator::Any(b'|'));
        assert_eq!(output, "c1,c2|hello,1|world,2|");
    }

    fn write_batch_with_terminator(terminator: Terminator) -> String {
        let schema = Schema::new(vec![
            Field::new("c1", DataType::Utf8, false),
            Field::new("c2", DataType::UInt32, false),
        ]);

        let c1 = StringArray::from(vec!["hello", "world"]);
        let c2 = PrimitiveArray::<UInt32Type>::from(vec![1, 2]);

        let batch =
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(c1), Arc::new(c2)]).unwrap();

        let mut buf = Vec::new();
        let mut writer = WriterBuilder::new()
            .with_line_terminator(terminator)
            .build(&mut buf);
        writer.write(&batch).unwrap();
        drop(writer);

        String::from_utf8(buf).unwrap()
    }

    #[test]
    fn test_write_csv_binary() {
        let fixed_size = 8;
        let schema = SchemaRef::new(Schema::new(vec![
            Field::new("c1", DataType::Binary, true),
            Field::new("c2", DataType::FixedSizeBinary(fixed_size), true),
            Field::new("c3", DataType::LargeBinary, true),
        ]));
        let mut c1_builder = BinaryBuilder::new();
        c1_builder.append_value(b"Homer");
        c1_builder.append_value(b"Bart");
        c1_builder.append_null();
        c1_builder.append_value(b"Bob");
        let mut c2_builder = FixedSizeBinaryBuilder::new(fixed_size);
        c2_builder.append_value(b"Simpson ").unwrap();
        c2_builder.append_value(b"Simpson ").unwrap();
        c2_builder.append_null();
        c2_builder.append_value(b"Flanders").unwrap();
        let mut c3_builder = LargeBinaryBuilder::new();
        c3_builder.append_null();
        c3_builder.append_null();
        c3_builder.append_value(b"Comic Book Guy");
        c3_builder.append_null();

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(c1_builder.finish()) as ArrayRef,
                Arc::new(c2_builder.finish()) as ArrayRef,
                Arc::new(c3_builder.finish()) as ArrayRef,
            ],
        )
        .unwrap();

        let mut buf = Vec::new();
        let builder = WriterBuilder::new();
        let mut writer = builder.build(&mut buf);
        writer.write(&batch).unwrap();
        drop(writer);
        assert_eq!(
            "\
            c1,c2,c3\n\
            486f6d6572,53696d70736f6e20,\n\
            42617274,53696d70736f6e20,\n\
            ,,436f6d696320426f6f6b20477579\n\
            426f62,466c616e64657273,\n\
            ",
            String::from_utf8(buf).unwrap()
        );
    }

    #[rstest]
    #[case::default(
        WriterBuilder::new(),
        "c1,c2,c3\n  leading space,123.45,  test  \ntrailing space  ,678.9,value  \n  both spaces  ,,\nno spaces,111.22,  another\n"
    )]
    #[case::trim_leading(
        WriterBuilder::new().with_ignore_leading_whitespace(true),
        "c1,c2,c3\nleading space,123.45,test  \ntrailing space  ,678.9,value  \nboth spaces  ,,\nno spaces,111.22,another\n"
    )]
    #[case::trim_trailing(
        WriterBuilder::new().with_ignore_trailing_whitespace(true),
        "c1,c2,c3\n  leading space,123.45,  test\ntrailing space,678.9,value\n  both spaces,,\nno spaces,111.22,  another\n"
    )]
    #[case::trim_both(
        WriterBuilder::new()
            .with_ignore_leading_whitespace(true)
            .with_ignore_trailing_whitespace(true),
        "c1,c2,c3\nleading space,123.45,test\ntrailing space,678.9,value\nboth spaces,,\nno spaces,111.22,another\n"
    )]
    fn test_write_csv_whitespace_handling(#[case] builder: WriterBuilder, #[case] expected: &str) {
        let schema = Schema::new(vec![
            Field::new("c1", DataType::Utf8, false),
            Field::new("c2", DataType::Float64, true),
            Field::new("c3", DataType::Utf8, true),
        ]);

        let c1 = StringArray::from(vec![
            "  leading space",
            "trailing space  ",
            "  both spaces  ",
            "no spaces",
        ]);
        let c2 = PrimitiveArray::<Float64Type>::from(vec![
            Some(123.45),
            Some(678.90),
            None,
            Some(111.22),
        ]);
        let c3 = StringArray::from(vec![
            Some("  test  "),
            Some("value  "),
            None,
            Some("  another"),
        ]);

        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(c1), Arc::new(c2), Arc::new(c3)],
        )
        .unwrap();

        let mut buf = Vec::new();
        let mut writer = builder.build(&mut buf);
        writer.write(&batch).unwrap();
        drop(writer);
        assert_eq!(String::from_utf8(buf).unwrap(), expected);
    }

    #[test]
    fn test_write_csv_whitespace_with_special_chars() {
        let schema = Schema::new(vec![Field::new("c1", DataType::Utf8, false)]);

        let c1 = StringArray::from(vec![
            "  quoted \"value\"  ",
            "  new\nline  ",
            "  comma,value  ",
            "\ttab\tvalue\t",
        ]);

        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(c1)]).unwrap();

        // Test with both ignore leading and trailing whitespace
        let mut buf = Vec::new();
        let builder = WriterBuilder::new()
            .with_ignore_leading_whitespace(true)
            .with_ignore_trailing_whitespace(true);
        let mut writer = builder.build(&mut buf);
        writer.write(&batch).unwrap();
        drop(writer);

        // Note: tabs are trimmed as they are whitespace characters
        assert_eq!(
            "c1\n\"quoted \"\"value\"\"\"\n\"new\nline\"\n\"comma,value\"\ntab\tvalue\n",
            String::from_utf8(buf).unwrap()
        );
    }

    #[rstest]
    #[case::default(
        WriterBuilder::new(),
        "utf8,large_utf8,utf8_view\n  leading,  leading,  leading\ntrailing  ,trailing  ,trailing  \n  both  ,  both  ,  both  \nno_spaces,no_spaces,no_spaces\n"
    )]
    #[case::trim_leading(
        WriterBuilder::new().with_ignore_leading_whitespace(true),
        "utf8,large_utf8,utf8_view\nleading,leading,leading\ntrailing  ,trailing  ,trailing  \nboth  ,both  ,both  \nno_spaces,no_spaces,no_spaces\n"
    )]
    #[case::trim_trailing(
        WriterBuilder::new().with_ignore_trailing_whitespace(true),
        "utf8,large_utf8,utf8_view\n  leading,  leading,  leading\ntrailing,trailing,trailing\n  both,  both,  both\nno_spaces,no_spaces,no_spaces\n"
    )]
    #[case::trim_both(
        WriterBuilder::new()
            .with_ignore_leading_whitespace(true)
            .with_ignore_trailing_whitespace(true),
        "utf8,large_utf8,utf8_view\nleading,leading,leading\ntrailing,trailing,trailing\nboth,both,both\nno_spaces,no_spaces,no_spaces\n"
    )]
    fn test_write_csv_whitespace_all_string_types(
        #[case] builder: WriterBuilder,
        #[case] expected: &str,
    ) {
        let schema = Schema::new(vec![
            Field::new("utf8", DataType::Utf8, false),
            Field::new("large_utf8", DataType::LargeUtf8, false),
            Field::new("utf8_view", DataType::Utf8View, false),
        ]);

        let utf8 = StringArray::from(vec!["  leading", "trailing  ", "  both  ", "no_spaces"]);

        let large_utf8 =
            LargeStringArray::from(vec!["  leading", "trailing  ", "  both  ", "no_spaces"]);

        let utf8_view =
            StringViewArray::from(vec!["  leading", "trailing  ", "  both  ", "no_spaces"]);

        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(utf8), Arc::new(large_utf8), Arc::new(utf8_view)],
        )
        .unwrap();

        let mut buf = Vec::new();
        let mut writer = builder.build(&mut buf);
        writer.write(&batch).unwrap();
        drop(writer);
        assert_eq!(String::from_utf8(buf).unwrap(), expected);
    }

    fn write_quote_style(batch: &RecordBatch, quote_style: QuoteStyle) -> String {
        let mut buf = Vec::new();
        let mut writer = WriterBuilder::new()
            .with_quote_style(quote_style)
            .build(&mut buf);
        writer.write(batch).unwrap();
        drop(writer);
        String::from_utf8(buf).unwrap()
    }

    fn write_quote_style_with_null(
        batch: &RecordBatch,
        quote_style: QuoteStyle,
        null_value: &str,
    ) -> String {
        let mut buf = Vec::new();
        let mut writer = WriterBuilder::new()
            .with_quote_style(quote_style)
            .with_null(null_value.to_string())
            .build(&mut buf);
        writer.write(batch).unwrap();
        drop(writer);
        String::from_utf8(buf).unwrap()
    }

    #[test]
    fn test_write_csv_quote_style() {
        let schema = Schema::new(vec![
            Field::new("text", DataType::Utf8, false),
            Field::new("number", DataType::Int32, false),
            Field::new("float", DataType::Float64, false),
        ]);

        let text = StringArray::from(vec!["hello", "world", "comma,value", "quote\"test"]);
        let number = Int32Array::from(vec![1, 2, 3, 4]);
        let float = Float64Array::from(vec![1.1, 2.2, 3.3, 4.4]);

        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(text), Arc::new(number), Arc::new(float)],
        )
        .unwrap();

        // Test with QuoteStyle::Necessary (default)
        assert_eq!(
            "text,number,float\nhello,1,1.1\nworld,2,2.2\n\"comma,value\",3,3.3\n\"quote\"\"test\",4,4.4\n",
            write_quote_style(&batch, QuoteStyle::Necessary)
        );

        // Test with QuoteStyle::Always (equivalent to Spark's quoteAll=true)
        assert_eq!(
            "\"text\",\"number\",\"float\"\n\"hello\",\"1\",\"1.1\"\n\"world\",\"2\",\"2.2\"\n\"comma,value\",\"3\",\"3.3\"\n\"quote\"\"test\",\"4\",\"4.4\"\n",
            write_quote_style(&batch, QuoteStyle::Always)
        );

        // Test with QuoteStyle::NonNumeric
        assert_eq!(
            "\"text\",\"number\",\"float\"\n\"hello\",1,1.1\n\"world\",2,2.2\n\"comma,value\",3,3.3\n\"quote\"\"test\",4,4.4\n",
            write_quote_style(&batch, QuoteStyle::NonNumeric)
        );

        // Test with QuoteStyle::Never (warning: can produce invalid CSV)
        // Note: This produces invalid CSV for fields with commas or quotes
        assert_eq!(
            "text,number,float\nhello,1,1.1\nworld,2,2.2\ncomma,value,3,3.3\nquote\"test,4,4.4\n",
            write_quote_style(&batch, QuoteStyle::Never)
        );
    }

    #[test]
    fn test_write_csv_quote_style_with_nulls() {
        let schema = Schema::new(vec![
            Field::new("text", DataType::Utf8, true),
            Field::new("number", DataType::Int32, true),
        ]);

        let text = StringArray::from(vec![Some("hello"), None, Some("world")]);
        let number = Int32Array::from(vec![Some(1), Some(2), None]);

        let batch =
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(text), Arc::new(number)]).unwrap();

        // Test with QuoteStyle::Always
        assert_eq!(
            "\"text\",\"number\"\n\"hello\",\"1\"\n\"\",\"2\"\n\"world\",\"\"\n",
            write_quote_style(&batch, QuoteStyle::Always)
        );

        // Test with QuoteStyle::Always and custom null value
        assert_eq!(
            "\"text\",\"number\"\n\"hello\",\"1\"\n\"NULL\",\"2\"\n\"world\",\"NULL\"\n",
            write_quote_style_with_null(&batch, QuoteStyle::Always, "NULL")
        );
    }

    fn reference_write_csv(builder: &WriterBuilder, batches: &[&RecordBatch]) -> Vec<u8> {
        let mut csv_builder = csv::WriterBuilder::new();
        let terminator = match builder.line_terminator() {
            Terminator::CRLF => csv::Terminator::CRLF,
            Terminator::Any(b) => csv::Terminator::Any(*b),
        };
        let mut out = Vec::new();
        {
            let mut w = csv_builder
                .delimiter(builder.delimiter())
                .quote(builder.quote())
                .quote_style(builder.quote_style())
                .double_quote(builder.double_quote())
                .escape(builder.escape())
                .terminator(terminator)
                .from_writer(&mut out);

            let options = FormatOptions::default()
                .with_null(builder.null())
                .with_date_format(builder.date_format())
                .with_datetime_format(builder.datetime_format())
                .with_timestamp_format(builder.timestamp_format())
                .with_timestamp_tz_format(builder.timestamp_tz_format())
                .with_time_format(builder.time_format());

            let trim_leading = builder.ignore_leading_whitespace();
            let trim_trailing = builder.ignore_trailing_whitespace();
            let mut beginning = true;

            for batch in batches {
                if beginning {
                    if builder.header() {
                        let headers: Vec<String> = batch
                            .schema()
                            .fields()
                            .iter()
                            .map(|f| f.name().clone())
                            .collect();
                        w.write_record(&headers).unwrap();
                    }
                    beginning = false;
                }
                let formatters: Vec<ArrayFormatter<'_>> = batch
                    .columns()
                    .iter()
                    .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
                    .collect();
                let mut cell = String::new();
                let mut record = csv::ByteRecord::new();
                for row_idx in 0..batch.num_rows() {
                    record.clear();
                    for (col_idx, fmt) in formatters.iter().enumerate() {
                        cell.clear();
                        fmt.value(row_idx).write(&mut cell).unwrap();
                        let should_trim = (trim_leading || trim_trailing)
                            && matches!(
                                batch.column(col_idx).data_type(),
                                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                            );
                        let field_str = if should_trim {
                            let mut s = cell.as_str();
                            if trim_leading {
                                s = s.trim_start();
                            }
                            if trim_trailing {
                                s = s.trim_end();
                            }
                            s
                        } else {
                            cell.as_str()
                        };
                        record.push_field(field_str.as_bytes());
                    }
                    w.write_byte_record(&record).unwrap();
                }
                w.flush().unwrap();
            }
        }
        out
    }

    fn write_with_builder(builder: &WriterBuilder, batches: &[&RecordBatch]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut writer = builder.clone().build(&mut out);
        for batch in batches {
            writer.write(batch).unwrap();
        }
        let _ = writer.into_inner();
        out
    }

    fn assert_parity_with_reference(builder: &WriterBuilder, batches: &[&RecordBatch]) {
        let actual = write_with_builder(builder, batches);
        let expected = reference_write_csv(builder, batches);
        assert_eq!(
            actual,
            expected,
            "CSV output mismatch for builder {builder:?}\nactual:\n{}\nexpected:\n{}",
            String::from_utf8_lossy(&actual),
            String::from_utf8_lossy(&expected)
        );
    }

    fn build_exhaustive_flat_batch() -> RecordBatch {
        use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
        use arrow_array::types::{IntervalDayTime, IntervalMonthDayNano};
        use half::f16;

        let n = 20usize;
        let c_null = NullArray::new(n);
        let c_bool = BooleanArray::from_iter((0..n).map(|i| match i % 3 {
            0 => Some(true),
            1 => Some(false),
            _ => None,
        }));
        let i8_vals: Vec<Option<i8>> = vec![
            Some(i8::MIN),
            Some(-100),
            Some(-10),
            Some(-1),
            Some(0),
            Some(1),
            Some(9),
            Some(10),
            Some(99),
            Some(i8::MAX),
            None,
            Some(-42),
            Some(42),
            Some(-127),
            Some(126),
            Some(0),
            Some(7),
            Some(-7),
            Some(120),
            None,
        ];
        let c_i8 = Int8Array::from(i8_vals);
        let c_i16 = Int16Array::from_iter((0..n).map(|i| match i {
            0 => Some(i16::MIN),
            1 => Some(i16::MAX),
            2 => None,
            _ => Some(((i as i16) - 10) * 1234),
        }));
        let c_i32 = Int32Array::from_iter((0..n).map(|i| match i {
            0 => Some(i32::MIN),
            1 => Some(i32::MAX),
            2 => Some(-10_000),
            3 => Some(0),
            4 => None,
            _ => Some(((i as i32) - 8) * 100_003),
        }));
        let i64_vals: Vec<Option<i64>> = vec![
            Some(i64::MIN),
            Some(i64::MAX),
            Some(-999_999_999_999_999_999),
            Some(-100_000_000),
            Some(-10_000),
            Some(-100),
            Some(-1),
            Some(0),
            Some(9),
            Some(10),
            Some(99),
            Some(100),
            Some(9_999),
            Some(10_000),
            Some(99_999_999),
            Some(100_000_000),
            Some(999_999_999_999_999_999),
            None,
            Some(-42),
            Some(123_456_789_012_345),
        ];
        let c_i64 = Int64Array::from(i64_vals);
        let c_u8 = UInt8Array::from_iter((0..n).map(|i| match i {
            0 => Some(0),
            1 => Some(9),
            2 => Some(10),
            3 => Some(99),
            4 => Some(100),
            5 => Some(u8::MAX),
            6 => None,
            _ => Some((i * 11) as u8),
        }));
        let c_u16 = UInt16Array::from_iter((0..n).map(|i| match i {
            0 => Some(0),
            1 => Some(u16::MAX),
            2 => None,
            _ => Some((i as u16) * 3211),
        }));
        let c_u32 = UInt32Array::from_iter((0..n).map(|i| match i {
            0 => Some(0),
            1 => Some(u32::MAX),
            2 => Some(10_000),
            3 => None,
            _ => Some((i as u32) * 123_456_789),
        }));
        let c_u64 = UInt64Array::from_iter((0..n).map(|i| match i {
            0 => Some(0),
            1 => Some(u64::MAX),
            2 => Some(100_000_000),
            3 => Some(10_000_000_000_000_000_000),
            4 => None,
            _ => Some((i as u64) * 987_654_321_098_765),
        }));
        let c_f16 = Float16Array::from_iter((0..n).map(|i| match i {
            0 => Some(f16::from_f32(-0.0)),
            1 => Some(f16::from_f32(0.0)),
            2 => Some(f16::from_f32(1.0)),
            3 => Some(f16::NAN),
            4 => Some(f16::INFINITY),
            5 => Some(f16::NEG_INFINITY),
            6 => None,
            _ => Some(f16::from_f32((i as f32) * 1.5 - 10.0)),
        }));
        let c_f32 = Float32Array::from_iter((0..n).map(|i| match i {
            0 => Some(-0.0),
            1 => Some(0.0),
            2 => Some(1.0),
            3 => Some(f32::NAN),
            4 => Some(f32::INFINITY),
            5 => Some(f32::NEG_INFINITY),
            6 => None,
            _ => Some((i as f32) * 1e-4 - 0.5),
        }));
        let c_f64 = Float64Array::from_iter((0..n).map(|i| match i {
            0 => Some(-0.0),
            1 => Some(0.0),
            2 => Some(1.0),
            3 => Some(1e20),
            4 => Some(1e-10),
            5 => Some(f64::NAN),
            6 => Some(f64::INFINITY),
            7 => Some(f64::NEG_INFINITY),
            8 => None,
            _ => Some((i as f64) * 123.456789 - 1000.0),
        }));

        let mut d32_pos = Decimal32Builder::new().with_data_type(DataType::Decimal32(9, 4));
        let mut d32_neg = Decimal32Builder::new().with_data_type(DataType::Decimal32(9, -2));
        let mut d64 = Decimal64Builder::new().with_data_type(DataType::Decimal64(18, 6));
        let mut d128_pos = Decimal128Builder::new().with_data_type(DataType::Decimal128(38, 6));
        let mut d128_zero = Decimal128Builder::new().with_data_type(DataType::Decimal128(38, 0));
        let mut d128_neg = Decimal128Builder::new().with_data_type(DataType::Decimal128(38, -3));
        let mut d128_big_scale =
            Decimal128Builder::new().with_data_type(DataType::Decimal128(38, 38));
        let mut d256 = Decimal256Builder::new().with_data_type(DataType::Decimal256(76, 6));

        for i in 0..n {
            if i == 5 {
                d32_pos.append_null();
                d32_neg.append_null();
                d64.append_null();
                d128_pos.append_null();
                d128_zero.append_null();
                d128_neg.append_null();
                d128_big_scale.append_null();
                d256.append_null();
                continue;
            }
            let v32 = match i {
                0 => 0,
                1 => -5,
                2 => 5,
                3 => i32::MIN,
                4 => i32::MAX,
                _ => ((i as i32) - 10) * 123_456,
            };
            d32_pos.append_value(v32);
            d32_neg.append_value(v32);

            let v64 = match i {
                0 => 0,
                1 => -5,
                2 => i64::MIN,
                3 => i64::MAX,
                _ => ((i as i64) - 10) * 9_876_543_210,
            };
            d64.append_value(v64);

            let v128: i128 = match i {
                0 => 0,
                1 => -5,
                2 => 5,
                3 => i128::from(u64::MAX),
                4 => -i128::from(u64::MAX),
                6 => 10_000_000_000_000_000_000_i128,
                7 => -10_000_000_000_000_000_001_i128,
                8 => i128::MIN,
                9 => i128::MAX,
                _ => ((i as i128) - 10) * 123_456_789_012_345_678_901_234_i128,
            };
            d128_pos.append_value(v128);
            d128_zero.append_value(v128);
            d128_neg.append_value(v128);
            d128_big_scale.append_value(v128);
            d256.append_value(i256::from_i128(v128));
        }

        let c_date32 = Date32Array::from(vec![
            Some(-719_528),  // 0000-01-01 (slow path)
            Some(-719_529),  // -0001-12-31 (slow path)
            Some(-719_162),  // 0001-01-01 (fast min)
            Some(-1),        // 1969-12-31
            Some(0),         // 1970-01-01
            Some(11_016),    // 2000-02-29
            Some(19_782),    // 2024-02-29
            Some(2_932_896), // 9999-12-31 (fast max)
            Some(2_932_897), // +10000-01-01 (slow path)
            None,
            Some(-365),
            Some(365),
            Some(18_000),
            Some(40_000),
            Some(-40_000),
            Some(10_957),
            Some(47_482),
            Some(-719_161),
            Some(2_932_895),
            Some(20_000),
        ]);
        let c_date64 = Date64Array::from(vec![
            Some(-1),
            Some(-1_001),
            Some(0),
            Some(123),
            Some(1_555_584_887_378),
            Some(-62_167_219_200_000), // 0000-01-01T00:00:00 (slow)
            Some(253_402_300_800_000), // +10000-01-01T00:00:00 (slow)
            None,
            Some(86_400_000),
            Some(-86_400_000),
            Some(1_000),
            Some(1_001),
            Some(1_635_577_147_000),
            Some(-500),
            Some(500),
            Some(123_456_789_000),
            Some(-123_456_789_123),
            Some(86_399_999),
            Some(-86_399_999),
            Some(2_000_000_000_000),
        ]);
        let c_time32s = Time32SecondArray::from_iter((0..n).map(|i| match i {
            0 => Some(0),
            1 => Some(86_399),
            2 => None,
            _ => Some(((i as i32) * 4_321) % 86_400),
        }));
        let c_time32ms = Time32MillisecondArray::from_iter((0..n).map(|i| match i {
            0 => Some(0),
            1 => Some(1),
            2 => Some(1_000),
            3 => Some(86_399_999),
            4 => None,
            _ => Some(((i as i32) * 1_234_567) % 86_400_000),
        }));
        let c_time64us = Time64MicrosecondArray::from_iter((0..n).map(|i| match i {
            0 => Some(0),
            1 => Some(1),
            2 => Some(1_000),
            3 => Some(1_000_000),
            4 => Some(86_399_999_999),
            5 => None,
            _ => Some(((i as i64) * 987_654_321) % 86_400_000_000),
        }));
        let c_time64ns = Time64NanosecondArray::from_iter((0..n).map(|i| match i {
            0 => Some(0),
            1 => Some(1),
            2 => Some(1_000),
            3 => Some(1_000_000),
            4 => Some(123_456_789),
            5 => Some(86_399_999_999_999),
            6 => None,
            _ => Some(((i as i64) * 123_456_789_012) % 86_400_000_000_000),
        }));
        let c_ts_s = TimestampSecondArray::from_iter((0..n).map(|i| match i {
            0 => Some(0),
            1 => Some(-1),
            2 => Some(-62_167_219_200), // year 0000 (slow)
            3 => Some(253_402_300_800), // year +10000 (slow)
            4 => None,
            _ => Some(1_555_584_887 + (i as i64) * 86_401),
        }));
        let c_ts_ms_utc = TimestampMillisecondArray::from_iter((0..n).map(|i| match i {
            0 => Some(0),
            1 => Some(-1),
            2 => Some(1_555_584_887_378),
            3 => Some(-62_135_596_800_000), // 0001-01-01 (near boundary -> slow)
            4 => None,
            _ => Some(1_600_000_000_000 + (i as i64) * 123_456),
        }))
        .with_timezone("+00:00".to_string());
        let c_ts_us_off = TimestampMicrosecondArray::from_iter((0..n).map(|i| match i {
            0 => Some(0),
            1 => Some(-1),
            2 => Some(1_555_584_887_378_000),
            3 => Some(1_555_584_887_378_123),
            4 => None,
            _ => Some(1_600_000_000_000_000 + (i as i64) * 987_654),
        }))
        .with_timezone("+05:30".to_string());
        let c_ts_ns_submin = TimestampNanosecondArray::from_iter((0..n).map(|i| match i {
            0 => Some(0),
            1 => Some(-1),
            2 => Some(1_555_584_887_378_123_456),
            3 => None,
            _ => Some(1_600_000_000_000_000_000 + (i as i64) * 123_456_789),
        }))
        .with_timezone("-07:52:58".to_string());
        // Winter EST (-05:00) and summer EDT (-04:00) + DST transition instants
        let c_ts_iana = TimestampMillisecondArray::from_iter((0..n).map(|i| match i {
            0 => Some(1_704_067_200_000), // 2024-01-01 UTC (EST -05:00)
            1 => Some(1_710_054_000_000), // 2024-03-10 DST spring forward
            2 => Some(1_719_792_000_000), // 2024-07-01 UTC (EDT -04:00)
            3 => Some(1_730_613_600_000), // 2024-11-03 DST fall back
            4 => None,
            _ => Some(1_700_000_000_000 + (i as i64) * 86_400_000 * 15),
        }))
        .with_timezone("America/New_York".to_string());

        let c_dur_s = DurationSecondArray::from_iter((0..n).map(|i| {
            if i == 3 {
                None
            } else {
                Some(((i as i64) - 5) * 3661)
            }
        }));
        let c_int_ym = IntervalYearMonthArray::from_iter((0..n).map(|i| {
            if i == 2 {
                None
            } else {
                Some((i as i32) * 5 - 20)
            }
        }));
        let c_int_dt = IntervalDayTimeArray::from_iter((0..n).map(|i| {
            if i == 2 {
                None
            } else {
                Some(IntervalDayTime::new((i as i32) - 5, (i as i32) * 1000))
            }
        }));
        let c_int_mdn = IntervalMonthDayNanoArray::from_iter((0..n).map(|i| {
            if i == 2 {
                None
            } else {
                Some(IntervalMonthDayNano::new(
                    i as i32,
                    -(i as i32),
                    (i as i64) * 1_000_000_001,
                ))
            }
        }));

        let str_vals: Vec<Option<&str>> = vec![
            Some(""),
            Some("123"),
            Some(" 42 "),
            Some("NaN"),
            Some("inf"),
            Some("-inf"),
            Some("  leading"),
            Some("trailing  "),
            Some("\u{00A0}nbspace\u{3000}"),
            Some("comma,here"),
            Some("quote\"inside\"twice"),
            Some("\"\"\""),
            Some("line\nbreak"),
            Some("cr\rbreak"),
            Some("crlf\r\nbreak"),
            Some("back\\slash"),
            Some("0123456789abcdef0123456789abcdef,after32"),
            Some("0123456789abcdef\"at16_and_longer_tail"),
            Some("unicode_é_日本語_🚀_0123456789abcdef"),
            None,
        ];
        let c_utf8 = StringArray::from(str_vals.clone());
        let c_large_utf8 = LargeStringArray::from(str_vals.clone());
        let mut sv_builder = StringViewBuilder::new();
        for v in &str_vals {
            sv_builder.append_option(*v);
        }
        let c_utf8_view = sv_builder.finish();

        let mut bin_b = BinaryBuilder::new();
        let mut lbin_b = LargeBinaryBuilder::new();
        let mut fsb_b = FixedSizeBinaryBuilder::new(4);
        let mut bview_b = BinaryViewBuilder::new();
        let long_payload: Vec<u8> = (0u8..75u8).collect();
        for i in 0..n {
            if i == 5 {
                bin_b.append_null();
                lbin_b.append_null();
                fsb_b.append_null();
                bview_b.append_null();
                continue;
            }
            let payload: &[u8] = match i {
                0 => b"",
                1 => b"\x12\x34",     // hex "1234" -> numeric!
                2 => b"\x1e\x05",     // hex "1e05" -> scientific float!
                3 => b"\xde\xad\xbe", // hex "deadbe" -> non-numeric
                4 => &long_payload,   // > 64 bytes
                _ => b"ArrowCSV!",
            };
            bin_b.append_value(payload);
            lbin_b.append_value(payload);
            bview_b.append_value(payload);
            fsb_b
                .append_value([0x12, 0x34, (i as u8) * 13, 0xef])
                .unwrap();
        }

        // Dictionary with padded strings (must NOT be trimmed!), null keys, and null values.
        let dict_keys = Int32Array::from_iter((0..n).map(|i| match i {
            3 | 17 => None,
            _ => Some((i % 5) as i32),
        }));
        let dict_vals = StringArray::from(vec![
            Some("  padded  "),
            Some("123"),
            Some("with,comma\"quote"),
            None,
            Some("plain"),
        ]);
        let c_dict = DictionaryArray::try_new(dict_keys, Arc::new(dict_vals)).unwrap();

        let dict_u8_keys = UInt8Array::from_iter((0..n).map(|i| Some((i % 3) as u8)));
        let dict_u8_vals = Int64Array::from(vec![Some(-10), None, Some(42)]);
        let c_dict_i64 = DictionaryArray::try_new(dict_u8_keys, Arc::new(dict_u8_vals)).unwrap();

        let c_ree = RunArray::<Int32Type>::try_new(
            &Int32Array::from(vec![5, 10, 15, n as i32]),
            &StringArray::from(vec![Some("run_a"), None, Some("run,b"), Some("123")]),
        )
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("null", DataType::Null, true),
            Field::new("bool", DataType::Boolean, true),
            Field::new("i8", DataType::Int8, true),
            Field::new("i16", DataType::Int16, true),
            Field::new("i32", DataType::Int32, true),
            Field::new("i64", DataType::Int64, true),
            Field::new("u8", DataType::UInt8, true),
            Field::new("u16", DataType::UInt16, true),
            Field::new("u32", DataType::UInt32, true),
            Field::new("u64", DataType::UInt64, true),
            Field::new("f16", DataType::Float16, true),
            Field::new("f32", DataType::Float32, true),
            Field::new("f64", DataType::Float64, true),
            Field::new("d32_pos", DataType::Decimal32(9, 4), true),
            Field::new("d32_neg", DataType::Decimal32(9, -2), true),
            Field::new("d64", DataType::Decimal64(18, 6), true),
            Field::new("d128_pos", DataType::Decimal128(38, 6), true),
            Field::new("d128_zero", DataType::Decimal128(38, 0), true),
            Field::new("d128_neg", DataType::Decimal128(38, -3), true),
            Field::new("d128_big", DataType::Decimal128(38, 38), true),
            Field::new("d256", DataType::Decimal256(76, 6), true),
            Field::new("date32", DataType::Date32, true),
            Field::new("date64", DataType::Date64, true),
            Field::new("time32s", DataType::Time32(TimeUnit::Second), true),
            Field::new("time32ms", DataType::Time32(TimeUnit::Millisecond), true),
            Field::new("time64us", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new("time64ns", DataType::Time64(TimeUnit::Nanosecond), true),
            Field::new("ts_s", DataType::Timestamp(TimeUnit::Second, None), true),
            Field::new(
                "ts_ms_utc",
                DataType::Timestamp(TimeUnit::Millisecond, Some("+00:00".into())),
                true,
            ),
            Field::new(
                "ts_us_off",
                DataType::Timestamp(TimeUnit::Microsecond, Some("+05:30".into())),
                true,
            ),
            Field::new(
                "ts_ns_submin",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("-07:52:58".into())),
                true,
            ),
            Field::new(
                "ts_iana",
                DataType::Timestamp(TimeUnit::Millisecond, Some("America/New_York".into())),
                true,
            ),
            Field::new("dur_s", DataType::Duration(TimeUnit::Second), true),
            Field::new("int_ym", DataType::Interval(IntervalUnit::YearMonth), true),
            Field::new("int_dt", DataType::Interval(IntervalUnit::DayTime), true),
            Field::new(
                "int_mdn",
                DataType::Interval(IntervalUnit::MonthDayNano),
                true,
            ),
            Field::new("utf8", DataType::Utf8, true),
            Field::new("large_utf8", DataType::LargeUtf8, true),
            Field::new("utf8_view", DataType::Utf8View, true),
            Field::new("bin", DataType::Binary, true),
            Field::new("lbin", DataType::LargeBinary, true),
            Field::new("fsb", DataType::FixedSizeBinary(4), true),
            Field::new("bview", DataType::BinaryView, true),
            Field::new_dictionary("dict_str", DataType::Int32, DataType::Utf8, true),
            Field::new_dictionary("dict_i64", DataType::UInt8, DataType::Int64, true),
            Field::new(
                "ree",
                DataType::RunEndEncoded(
                    Arc::new(Field::new("run_ends", DataType::Int32, false)),
                    Arc::new(Field::new("values", DataType::Utf8, true)),
                ),
                true,
            ),
        ]));

        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(c_null),
                Arc::new(c_bool),
                Arc::new(c_i8),
                Arc::new(c_i16),
                Arc::new(c_i32),
                Arc::new(c_i64),
                Arc::new(c_u8),
                Arc::new(c_u16),
                Arc::new(c_u32),
                Arc::new(c_u64),
                Arc::new(c_f16),
                Arc::new(c_f32),
                Arc::new(c_f64),
                Arc::new(d32_pos.finish()),
                Arc::new(d32_neg.finish()),
                Arc::new(d64.finish()),
                Arc::new(d128_pos.finish()),
                Arc::new(d128_zero.finish()),
                Arc::new(d128_neg.finish()),
                Arc::new(d128_big_scale.finish()),
                Arc::new(d256.finish()),
                Arc::new(c_date32),
                Arc::new(c_date64),
                Arc::new(c_time32s),
                Arc::new(c_time32ms),
                Arc::new(c_time64us),
                Arc::new(c_time64ns),
                Arc::new(c_ts_s),
                Arc::new(c_ts_ms_utc),
                Arc::new(c_ts_us_off),
                Arc::new(c_ts_ns_submin),
                Arc::new(c_ts_iana),
                Arc::new(c_dur_s),
                Arc::new(c_int_ym),
                Arc::new(c_int_dt),
                Arc::new(c_int_mdn),
                Arc::new(c_utf8),
                Arc::new(c_large_utf8),
                Arc::new(c_utf8_view),
                Arc::new(bin_b.finish()),
                Arc::new(lbin_b.finish()),
                Arc::new(fsb_b.finish()),
                Arc::new(bview_b.finish()),
                Arc::new(c_dict),
                Arc::new(c_dict_i64),
                Arc::new(c_ree),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_write_csv_exhaustive_types_and_options_parity() {
        let batch = build_exhaustive_flat_batch();
        let sliced = batch.slice(3, batch.num_rows() - 6);

        let builders = vec![
            WriterBuilder::new(),
            WriterBuilder::new().with_quote_style(QuoteStyle::Always),
            WriterBuilder::new().with_quote_style(QuoteStyle::NonNumeric),
            WriterBuilder::new().with_quote_style(QuoteStyle::Never),
            WriterBuilder::new()
                .with_double_quote(false)
                .with_escape(b'\\')
                .with_line_terminator(Terminator::CRLF),
            WriterBuilder::new()
                .with_header(false)
                .with_delimiter(b'|')
                .with_quote(b'\'')
                .with_double_quote(false)
                .with_escape(b'$')
                .with_line_terminator(Terminator::Any(b'\r')),
            WriterBuilder::new()
                .with_ignore_leading_whitespace(true)
                .with_ignore_trailing_whitespace(true)
                .with_null("  NULL  ".to_string())
                .with_quote_style(QuoteStyle::Always),
            WriterBuilder::new()
                .with_ignore_leading_whitespace(true)
                .with_ignore_trailing_whitespace(true)
                .with_null(" 42 ".to_string())
                .with_quote_style(QuoteStyle::NonNumeric),
            WriterBuilder::new()
                .with_null("0".to_string())
                .with_quote_style(QuoteStyle::NonNumeric),
            // Exotic delimiters/quotes overlapping with digits, signs, hex, and timestamps
            WriterBuilder::new().with_delimiter(b'0'),
            WriterBuilder::new()
                .with_delimiter(b'0')
                .with_quote_style(QuoteStyle::NonNumeric),
            WriterBuilder::new()
                .with_quote(b'-')
                .with_quote_style(QuoteStyle::Always),
            WriterBuilder::new()
                .with_delimiter(b'a')
                .with_double_quote(false)
                .with_escape(b'e'),
            WriterBuilder::new().with_delimiter(b':'),
            WriterBuilder::new().with_delimiter(b'.'),
            // Custom temporal formats
            WriterBuilder::new()
                .with_date_format("%Y/%m/%d".to_string())
                .with_datetime_format("%Y/%m/%d %H:%M:%S".to_string())
                .with_time_format("%H-%M-%S".to_string())
                .with_timestamp_format("%Y-%m-%d %H:%M".to_string())
                .with_timestamp_tz_format("%Y-%m-%d %H:%M %z".to_string()),
        ];

        for builder in &builders {
            assert_parity_with_reference(builder, &[&batch, &sliced]);
        }
    }

    #[test]
    fn test_write_csv_randomized_differential_parity() {
        let mut state: u64 = 0x5eed_cafe_1234_5678;
        let mut next_u64 = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        let alphabet: &[&str] = &[
            "a", "b", "0", "1", "9", "-", "+", ".", "e", "N", "i", ",", "\"", "\n", "\r", "\\",
            " ", "\t", "|", "'", "é", "日",
        ];

        let rows = 200usize;
        let mut strs = Vec::with_capacity(rows);
        let mut ints = Vec::with_capacity(rows);
        let mut bins = BinaryBuilder::new();
        for r in 0..rows {
            if r % 11 == 0 {
                strs.push(None);
                ints.push(None);
                bins.append_null();
                continue;
            }
            let len = (next_u64() as usize) % 64;
            let mut s = String::new();
            for _ in 0..len {
                let idx = (next_u64() as usize) % alphabet.len();
                s.push_str(alphabet[idx]);
            }
            strs.push(Some(s));
            ints.push(Some(next_u64() as i64));
            let blen = (next_u64() as usize) % 40;
            let mut raw = Vec::with_capacity(blen);
            for _ in 0..blen {
                raw.push(next_u64() as u8);
            }
            bins.append_value(&raw);
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("123", DataType::Utf8, true),
            Field::new("  spaced,col\"  ", DataType::Int64, true),
            Field::new("bin", DataType::Binary, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(strs)),
                Arc::new(Int64Array::from(ints)),
                Arc::new(bins.finish()),
            ],
        )
        .unwrap();

        for style in [
            QuoteStyle::Necessary,
            QuoteStyle::Always,
            QuoteStyle::NonNumeric,
            QuoteStyle::Never,
        ] {
            for double_quote in [true, false] {
                let builder = WriterBuilder::new()
                    .with_quote_style(style)
                    .with_double_quote(double_quote)
                    .with_ignore_leading_whitespace(double_quote)
                    .with_ignore_trailing_whitespace(!double_quote)
                    .with_line_terminator(if double_quote {
                        Terminator::Any(b'\n')
                    } else {
                        Terminator::CRLF
                    });
                assert_parity_with_reference(&builder, &[&batch]);
            }
        }
    }

    #[test]
    fn test_write_csv_edge_records_and_errors() {
        // 1. Single-column empty / null rows across all quote styles
        let one_col_schema = Arc::new(Schema::new(vec![Field::new("", DataType::Utf8, true)]));
        let one_col_batch = RecordBatch::try_new(
            one_col_schema,
            vec![Arc::new(StringArray::from(vec![
                Some(""),
                None,
                Some("x"),
                Some("   "),
            ]))],
        )
        .unwrap();
        for style in [
            QuoteStyle::Necessary,
            QuoteStyle::Always,
            QuoteStyle::NonNumeric,
            QuoteStyle::Never,
        ] {
            assert_parity_with_reference(
                &WriterBuilder::new()
                    .with_quote_style(style)
                    .with_ignore_leading_whitespace(true)
                    .with_ignore_trailing_whitespace(true),
                &[&one_col_batch],
            );
        }

        // 2. Zero-column batch with non-zero rows and zero-row batch
        let zero_col_batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(3)),
        )
        .unwrap();
        assert_parity_with_reference(&WriterBuilder::new(), &[&zero_col_batch]);
        assert_parity_with_reference(&WriterBuilder::new().with_header(false), &[&zero_col_batch]);

        let empty_rows_batch = RecordBatch::new_empty(Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, true),
        ])));
        assert_parity_with_reference(&WriterBuilder::new(), &[&empty_rows_batch]);
        assert_parity_with_reference(
            &WriterBuilder::new().with_header(false),
            &[&empty_rows_batch],
        );

        // 3. Multi-batch unequal column count error
        let b2 = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Int32, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![2])),
            ],
        )
        .unwrap();
        let b1 = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![3]))],
        )
        .unwrap();
        let mut out = Vec::new();
        let mut writer = Writer::new(&mut out);
        writer.write(&b2).unwrap();
        let err = writer.write(&b1).unwrap_err().to_string();
        assert_eq!(
            err,
            "Csv error: Encountered unequal lengths between records on CSV file. Expected 2 records, found 1 records"
        );

        // 4. Unreferenced invalid temporal entry in a Dictionary does not fail
        let dict_keys = Int32Array::from(vec![Some(0); 20]);
        let dict_vals = Date64Array::from(vec![
            Some(1_926_632_005_177),
            Some(1_926_632_005_177_685_347),
        ]);
        let dict_arr = DictionaryArray::try_new(dict_keys, Arc::new(dict_vals)).unwrap();
        let dict_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new_dictionary(
                "d",
                DataType::Int32,
                DataType::Date64,
                true,
            )])),
            vec![Arc::new(dict_arr)],
        )
        .unwrap();
        assert_parity_with_reference(&WriterBuilder::new(), &[&dict_batch]);

        // 5. Invalid temporal values produce identical error messages
        let bad_time = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "t",
                DataType::Time32(TimeUnit::Second),
                false,
            )])),
            vec![Arc::new(Time32SecondArray::from(vec![100, 90_000]))],
        )
        .unwrap();
        let mut tmp = Vec::new();
        let err = Writer::new(&mut tmp)
            .write(&bad_time)
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "Csv error: Error processing row 2, col 1: Cast error: Failed to convert 90000 to temporal for Time32(s)"
        );

        let bad_ts = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Second, None),
                false,
            )])),
            vec![Arc::new(TimestampSecondArray::from(vec![i64::MAX]))],
        )
        .unwrap();
        let err = Writer::new(&mut Vec::new())
            .write(&bad_ts)
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            format!(
                "Csv error: Error processing row 1, col 1: Cast error: Failed to convert {} to datetime for Timestamp(s)",
                i64::MAX
            )
        );

        // 6. Multi-flush batch (> 64 KiB) matches reference byte-for-byte
        let big_rows = 2_000usize;
        let big_str = StringArray::from_iter_values(
            (0..big_rows).map(|i| format!("payload_row_{i:06}_with_extra_padding_bytes")),
        );
        let big_i64 = Int64Array::from_iter_values((0..big_rows).map(|i| (i as i64) * 1_000_003));
        let big_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("s", DataType::Utf8, false),
                Field::new("n", DataType::Int64, false),
            ])),
            vec![Arc::new(big_str), Arc::new(big_i64)],
        )
        .unwrap();
        assert_parity_with_reference(&WriterBuilder::new(), &[&big_batch]);
    }

    #[test]
    fn test_direct_encoders_and_fast_helpers_contract() {
        // Verify write_fast_date matches chrono::NaiveDate across 0001-01-01..=9999-12-31
        let check_day = |days: i64| {
            let mut fast = [0u8; 10];
            write_fast_date(days, &mut fast, 0);
            let chrono_str = format!("{:?}", date32_to_datetime(days as i32).unwrap().date());
            assert_eq!(
                std::str::from_utf8(&fast).unwrap(),
                chrono_str,
                "mismatch at days={days}"
            );
        };
        for days in (MIN_FAST_DAYS..=MAX_FAST_DAYS).step_by(37) {
            check_day(days);
        }
        for boundary in [
            MIN_FAST_DAYS,
            MIN_FAST_DAYS + 1,
            -1,
            0,
            1,
            10_957, // 2000-01-01
            11_016, // 2000-02-29
            MAX_FAST_DAYS - 1,
            MAX_FAST_DAYS,
        ] {
            check_day(boundary);
        }

        // Verify is_non_numeric_fast matches csv_core::is_non_numeric across all 256 first bytes
        let suffixes: &[&[u8]] = &[b"", b"0", b"1", b"nf", b"aN", b"123", b".5"];
        for first in 0u8..=255u8 {
            for suffix in suffixes {
                let mut buf = Vec::with_capacity(1 + suffix.len());
                buf.push(first);
                buf.extend_from_slice(suffix);
                assert_eq!(
                    is_non_numeric_fast(&buf),
                    csv_core::is_non_numeric(&buf),
                    "mismatch for {buf:?}"
                );
            }
        }
        assert_eq!(is_non_numeric_fast(b""), csv_core::is_non_numeric(b""));

        // Verify CsvConfig safe-unquoted flags and ColumnEncoder direct dispatch
        let default_cfg = CsvConfig::new(
            b',',
            b'"',
            b'\\',
            true,
            Terminator::Any(b'\n'),
            QuoteStyle::Necessary,
            "",
            false,
            false,
        );
        assert!(default_cfg.int_safe_unquoted);
        assert!(default_cfg.decimal_safe_unquoted);
        assert!(default_cfg.float_safe_unquoted);
        assert!(default_cfg.hex_safe_unquoted);
        assert!(default_cfg.rfc3339_safe_unquoted);

        let digit_delim_cfg = CsvConfig::new(
            b'0',
            b'"',
            b'\\',
            true,
            Terminator::Any(b'\n'),
            QuoteStyle::Necessary,
            "",
            false,
            false,
        );
        assert!(!digit_delim_cfg.int_safe_unquoted);
        assert!(!digit_delim_cfg.decimal_safe_unquoted);
        assert!(!digit_delim_cfg.float_safe_unquoted);
        assert!(!digit_delim_cfg.hex_safe_unquoted);
        assert!(!digit_delim_cfg.rfc3339_safe_unquoted);

        let fmt_cfg = FormatConfig {
            date_format: None,
            datetime_format: None,
            timestamp_format: None,
            timestamp_tz_format: None,
            time_format: None,
            null_value: None,
        };
        let opts = fmt_cfg.as_format_options();

        let i64_arr = Int64Array::from(vec![1, 2, 3]);
        assert!(matches!(
            ColumnEncoder::try_new(&i64_arr, &default_cfg, &fmt_cfg, &opts, false, false, 3)
                .unwrap(),
            ColumnEncoder::Int64(_)
        ));
        let date_arr = Date32Array::from(vec![0, 1, 2]);
        assert!(matches!(
            ColumnEncoder::try_new(&date_arr, &default_cfg, &fmt_cfg, &opts, false, false, 3)
                .unwrap(),
            ColumnEncoder::Date32(_)
        ));
        let dict_arr: DictionaryArray<Int32Type> =
            vec!["a", "b"].into_iter().cycle().take(32).collect();
        assert!(matches!(
            ColumnEncoder::try_new(&dict_arr, &default_cfg, &fmt_cfg, &opts, false, false, 32)
                .unwrap(),
            ColumnEncoder::Dictionary { cache: Some(_), .. }
        ));
        assert!(matches!(
            ColumnEncoder::try_new(&dict_arr, &default_cfg, &fmt_cfg, &opts, false, false, 4)
                .unwrap(),
            ColumnEncoder::Dictionary { cache: None, .. }
        ));
        let f64_arr = Float64Array::from(vec![1.5]);
        assert!(matches!(
            ColumnEncoder::try_new(&f64_arr, &default_cfg, &fmt_cfg, &opts, false, false, 1)
                .unwrap(),
            ColumnEncoder::Formatter {
                direct_numeric: true,
                ..
            }
        ));
        assert!(matches!(
            ColumnEncoder::try_new(&f64_arr, &digit_delim_cfg, &fmt_cfg, &opts, false, false, 1)
                .unwrap(),
            ColumnEncoder::Formatter {
                direct_numeric: false,
                ..
            }
        ));
    }
}
