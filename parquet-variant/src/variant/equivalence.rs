// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Equivalence classes of [`Variant`] primitive types, from the [Variant spec]. Two values in one
//! class that denote the same thing are logically equal even when their bytes differ.
//!
//! * Exact Numeric: `Int8`, `Int16`, `Int32`, `Int64`, `Decimal4`, `Decimal8`, `Decimal16`
//! * String: `ShortString`, `String`
//! * Timestamp: `TimestampMicros`, `TimestampNanos`
//! * TimestampNTZ: `TimestampNtzMicros`, `TimestampNtzNanos`
//! * Boolean: `BooleanTrue`, `BooleanFalse`
//! * Float: `Float`
//! * Double: `Double`
//! * Date: `Date`
//! * TimeNTZ: `Time`
//! * Binary: `Binary`
//! * UUID: `Uuid`
//! * NullType: `Null`
//!
//! [`Variant::canonical_primitive`] picks one representative encoding per value in each class, so
//! that logically equal primitives produce identical bytes.
//!
//! [Variant spec]: https://github.com/apache/parquet-format/blob/master/VariantEncoding.md#encoding-types

use crate::{Variant, VariantDecimal4, VariantDecimal8, VariantDecimal16};

impl<'m, 'v> Variant<'m, 'v> {
    /// Returns the representative encoding of this value within its equivalence class.
    ///
    /// * Exact Numeric: the smallest of `INT8`, `INT16`, `INT32`, `INT64` that holds the value.
    ///   Decimals drop trailing zeros; an integral decimal that fits an `i64` becomes an integer,
    ///   otherwise the smallest of `DECIMAL4`, `DECIMAL8`, `DECIMAL16` that holds it is used.
    /// * Float and Double keep their type; `-0.0` becomes `0.0` and every NaN becomes the same
    ///   bit pattern ([`f32::NAN`] / [`f64::NAN`]).
    /// * String: the short-string encoding when the value fits (at most 63 bytes).
    /// * Timestamp and TimestampNTZ: microseconds unless the value has sub-microsecond digits.
    /// * Null, Boolean, Date, Time, Binary and UUID have one encoding and are returned unchanged.
    /// * Objects and lists are returned unchanged; their contents are not visited.
    ///
    /// The match is exhaustive on purpose: a type added to the spec must be classified here.
    pub(crate) fn canonical_primitive(&self) -> Variant<'m, 'v> {
        match self {
            Variant::Int8(_)
            | Variant::Int16(_)
            | Variant::Int32(_)
            | Variant::Int64(_)
            | Variant::Decimal4(_)
            | Variant::Decimal8(_)
            | Variant::Decimal16(_) => self.canonical_exact_numeric(),
            Variant::Float(v) => Variant::Float(canonical_f32(*v)),
            Variant::Double(v) => Variant::Double(canonical_f64(*v)),
            // `From<&str>` picks the short-string encoding whenever the string fits
            Variant::String(s) => Variant::from(*s),
            Variant::ShortString(s) => Variant::from(s.as_str()),
            // `From<DateTime<Utc>>` / `From<NaiveDateTime>` pick micros unless there are
            // sub-microsecond digits
            Variant::TimestampMicros(v) | Variant::TimestampNanos(v) => Variant::from(*v),
            Variant::TimestampNtzMicros(v) | Variant::TimestampNtzNanos(v) => Variant::from(*v),
            Variant::Null
            | Variant::BooleanTrue
            | Variant::BooleanFalse
            | Variant::Date(_)
            | Variant::Time(_)
            | Variant::Binary(_)
            | Variant::Uuid(_)
            | Variant::Object(_)
            | Variant::List(_) => self.clone(),
        }
    }

    /// The narrowest integer that holds an integral value, otherwise the narrowest decimal after
    /// dropping trailing zeros. Only called for Exact Numeric variants.
    fn canonical_exact_numeric(&self) -> Variant<'static, 'static> {
        // The `as_int*` accessors already take every exact numeric that fits, integral decimals
        // included, so the ladder narrows each source type directly.
        if let Some(v) = self.as_int8() {
            return Variant::Int8(v);
        }
        if let Some(v) = self.as_int16() {
            return Variant::Int16(v);
        }
        if let Some(v) = self.as_int32() {
            return Variant::Int32(v);
        }
        if let Some(v) = self.as_int64() {
            return Variant::Int64(v);
        }
        // Only exact numerics reach this point, and every one of them is a valid DECIMAL16
        let d = self.as_decimal16().expect("exact numeric fits DECIMAL16");
        let (mut integer, mut scale) = (d.integer(), d.scale());
        while scale > 0 && integer % 10 == 0 {
            integer /= 10;
            scale -= 1;
        }
        // Stripping zeros only shrinks the unscaled value and the scale, so the result stays valid
        let d = VariantDecimal16::try_new(integer, scale).expect("stripped decimal fits DECIMAL16");
        VariantDecimal4::try_from(d)
            .map(Variant::from)
            .or_else(|_| VariantDecimal8::try_from(d).map(Variant::from))
            .unwrap_or_else(|_| Variant::from(d))
    }
}

/// Maps `-0.0` to `0.0` and every NaN to [`f32::NAN`].
fn canonical_f32(value: f32) -> f32 {
    if value == 0.0 {
        0.0
    } else if value.is_nan() {
        f32::NAN
    } else {
        value
    }
}

/// Maps `-0.0` to `0.0` and every NaN to [`f64::NAN`].
fn canonical_f64(value: f64) -> f64 {
    if value == 0.0 {
        0.0
    } else if value.is_nan() {
        f64::NAN
    } else {
        value
    }
}
