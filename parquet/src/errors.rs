// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Common Parquet errors and macros.

use core::num::TryFromIntError;
use std::error::Error;
use std::string::FromUtf8Error;
use std::{cell, io, result, str};

#[cfg(feature = "arrow")]
use arrow_schema::ArrowError;

/// Parquet error enumeration
// Note: we don't implement PartialEq as the semantics for the
// external variant are not well defined (#4469)
#[derive(Debug)]
#[non_exhaustive]
pub enum ParquetError {
    /// General Parquet error.
    /// Returned when code violates normal workflow of working with Parquet files.
    General(String),
    /// "Not yet implemented" Parquet error.
    /// Returned when functionality is not yet available.
    NYI(String),
    /// "End of file" Parquet error.
    /// Returned when IO related failures occur, e.g. when there are not enough bytes to
    /// decode.
    EOF(String),
    #[cfg(feature = "arrow")]
    /// Arrow error.
    /// Returned when reading into arrow or writing from arrow.
    ArrowError(String),
    /// Error when the requested column index is more than the
    /// number of columns in the row group
    IndexOutOfBound(usize, usize),
    /// An external error variant
    External(Box<dyn Error + Send + Sync>),
    /// Returned when a function needs more data to complete properly. The `usize` field indicates
    /// the total number of bytes required, not the number of additional bytes.
    NeedMoreData(usize),
    /// Returned when a function needs more data to complete properly.
    /// The `Range<u64>` indicates the range of bytes that are needed.
    NeedMoreDataRange(std::ops::Range<u64>),
    /// A `DELTA_BINARY_PACKED` miniblock uses more bits per value than its integer type has.
    InvalidDeltaBitWidth {
        /// The bit width the miniblock declares.
        actual: usize,
        /// The bit width of the integer type, 32 or 64.
        maximum: usize,
    },
    /// A `DELTA_BINARY_PACKED` minimum delta does not fit its integer type.
    InvalidDeltaMinDelta {
        /// The minimum delta stored in the block.
        actual: i64,
        /// The bit width of the integer type, 32 or 64.
        bit_width: usize,
    },
}

impl std::fmt::Display for ParquetError {
    fn fmt(&self, fmt: &mut std::fmt::Formatter) -> std::fmt::Result {
        match &self {
            ParquetError::General(message) => {
                write!(fmt, "Parquet error: {message}")
            }
            ParquetError::NYI(message) => write!(fmt, "NYI: {message}"),
            ParquetError::EOF(message) => write!(fmt, "EOF: {message}"),
            #[cfg(feature = "arrow")]
            ParquetError::ArrowError(message) => write!(fmt, "Arrow: {message}"),
            ParquetError::IndexOutOfBound(index, bound) => {
                write!(fmt, "Index {index} out of bound: {bound}")
            }
            ParquetError::External(e) => write!(fmt, "External: {e}"),
            ParquetError::NeedMoreData(needed) => write!(fmt, "NeedMoreData: {needed}"),
            ParquetError::NeedMoreDataRange(range) => {
                write!(fmt, "NeedMoreDataRange: {}..{}", range.start, range.end)
            }
            ParquetError::InvalidDeltaBitWidth { actual, maximum } => write!(
                fmt,
                "Parquet error: Invalid delta bit width {actual} which is larger than expected {maximum}"
            ),
            ParquetError::InvalidDeltaMinDelta { .. } => {
                write!(fmt, "Parquet error: 'min_delta' too large")
            }
        }
    }
}

impl Error for ParquetError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            ParquetError::External(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}

impl From<TryFromIntError> for ParquetError {
    fn from(e: TryFromIntError) -> ParquetError {
        ParquetError::General(format!("Integer overflow: {e}"))
    }
}

impl From<io::Error> for ParquetError {
    fn from(e: io::Error) -> ParquetError {
        ParquetError::External(Box::new(e))
    }
}

#[cfg(any(feature = "snap", test))]
impl From<snap::Error> for ParquetError {
    fn from(e: snap::Error) -> ParquetError {
        ParquetError::External(Box::new(e))
    }
}

#[cfg(any(feature = "snap", test))]
impl From<snipsnap::Error> for ParquetError {
    fn from(e: snipsnap::Error) -> ParquetError {
        ParquetError::External(Box::new(e))
    }
}

impl From<cell::BorrowMutError> for ParquetError {
    fn from(e: cell::BorrowMutError) -> ParquetError {
        ParquetError::External(Box::new(e))
    }
}

impl From<str::Utf8Error> for ParquetError {
    fn from(e: str::Utf8Error) -> ParquetError {
        ParquetError::External(Box::new(e))
    }
}

impl From<FromUtf8Error> for ParquetError {
    fn from(e: FromUtf8Error) -> ParquetError {
        ParquetError::External(Box::new(e))
    }
}

#[cfg(feature = "arrow")]
impl From<ArrowError> for ParquetError {
    fn from(e: ArrowError) -> ParquetError {
        ParquetError::External(Box::new(e))
    }
}

#[cfg(feature = "object_store")]
impl From<object_store::Error> for ParquetError {
    fn from(e: object_store::Error) -> ParquetError {
        ParquetError::External(Box::new(e))
    }
}

#[cfg(feature = "encryption")]
impl From<ring::error::Unspecified> for ParquetError {
    fn from(e: ring::error::Unspecified) -> ParquetError {
        ParquetError::External(Box::new(e))
    }
}

/// A specialized `Result` for Parquet errors.
pub type Result<T, E = ParquetError> = result::Result<T, E>;

// ----------------------------------------------------------------------
// Conversion from `ParquetError` to other types of `Error`s

impl From<ParquetError> for io::Error {
    fn from(e: ParquetError) -> Self {
        io::Error::other(e)
    }
}

// ----------------------------------------------------------------------
// Convenient macros for different errors

macro_rules! general_err {
    ($fmt:literal) => (ParquetError::General(format!($fmt)));
    ($fmt:expr) => (ParquetError::General($fmt.to_owned()));
    ($fmt:expr, $($args:expr),*) => (ParquetError::General(format!($fmt, $($args),*)));
    ($e:expr, $fmt:expr) => (ParquetError::General($fmt.to_owned(), $e));
    ($e:ident, $fmt:expr, $($args:tt),*) => (
        ParquetError::General(&format!($fmt, $($args),*), $e));
}

macro_rules! nyi_err {
    ($fmt:literal) => (ParquetError::NYI(format!($fmt)));
    ($fmt:expr) => (ParquetError::NYI($fmt.to_owned()));
    ($fmt:expr, $($args:expr),*) => (ParquetError::NYI(format!($fmt, $($args),*)));
}

macro_rules! eof_err {
    ($fmt:literal) => (ParquetError::EOF(format!($fmt)));
    ($fmt:expr) => (ParquetError::EOF($fmt.to_owned()));
    ($fmt:expr, $($args:expr),*) => (ParquetError::EOF(format!($fmt, $($args),*)));
}

#[cfg(feature = "arrow")]
macro_rules! arrow_err {
    ($fmt:literal) => (ParquetError::ArrowError(format!($fmt)));
    ($fmt:expr) => (ParquetError::ArrowError($fmt.to_owned()));
    ($fmt:expr, $($args:expr),*) => (ParquetError::ArrowError(format!($fmt, $($args),*)));
    ($e:expr, $fmt:expr) => (ParquetError::ArrowError($fmt.to_owned(), $e));
    ($e:ident, $fmt:expr, $($args:tt),*) => (
        ParquetError::ArrowError(&format!($fmt, $($args),*), $e));
}

// ----------------------------------------------------------------------
// Convert parquet error into other errors

#[cfg(feature = "arrow")]
impl From<ParquetError> for ArrowError {
    fn from(p: ParquetError) -> Self {
        match p {
            p @ (ParquetError::InvalidDeltaBitWidth { .. }
            | ParquetError::InvalidDeltaMinDelta { .. }) => Self::ExternalError(Box::new(p)),
            other => Self::ParquetError(format!("{other}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The single-argument arms of the error macros must format their argument, so that
    /// inline format arguments are not silently emitted as literal text.
    #[test]
    fn error_macros_format_inline_args() {
        let expected = 1;
        let actual = 2;
        assert_eq!(
            general_err!("expected {expected}, got {actual}").to_string(),
            "Parquet error: expected 1, got 2"
        );
        assert_eq!(
            nyi_err!("not yet: {expected}").to_string(),
            "NYI: not yet: 1"
        );
        assert_eq!(eof_err!("eof at {actual}").to_string(), "EOF: eof at 2");
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn delta_errors_keep_their_type_through_arrow() {
        fn source(err: &ArrowError) -> Option<&ParquetError> {
            match err {
                ArrowError::ExternalError(source) => source.downcast_ref(),
                _ => None,
            }
        }

        let bit_width = ArrowError::from(ParquetError::InvalidDeltaBitWidth {
            actual: 33,
            maximum: 32,
        });
        assert!(
            matches!(
                source(&bit_width),
                Some(ParquetError::InvalidDeltaBitWidth {
                    actual: 33,
                    maximum: 32
                })
            ),
            "{bit_width:?}"
        );

        let min_delta = ArrowError::from(ParquetError::InvalidDeltaMinDelta {
            actual: i64::MAX,
            bit_width: 32,
        });
        assert!(
            matches!(
                source(&min_delta),
                Some(ParquetError::InvalidDeltaMinDelta {
                    actual: i64::MAX,
                    bit_width: 32
                })
            ),
            "{min_delta:?}"
        );

        let other = ArrowError::from(general_err!("something else"));
        assert!(matches!(other, ArrowError::ParquetError(_)), "{other:?}");
    }
}
