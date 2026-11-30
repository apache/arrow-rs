// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Helpers for casting decimal arrays to floating point types.
//!
//! Extracted from [`super`] as part of the cast module reorganization tracked in
//! apache/arrow-rs#11032. These helpers back the `Float16`/`Float32`/`Float64`
//! arms of the decimal cast dispatch and are re-exported from the parent module
//! so existing public API paths (e.g. `arrow_cast::single_decimal_to_float_lossy`)
//! are preserved.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, types::*};
use arrow_schema::ArrowError;

/// Integers below 2^53 convert to an `f64` exactly.
const F64_EXACT_INT_LIMIT: f64 = 9_007_199_254_740_992.0;
/// Integers below 2^24 convert to an `f32` exactly.
const F32_EXACT_INT_LIMIT: f64 = 16_777_216.0;

/// Lossy conversion from decimal to float.
///
/// Returns the `f64` nearest to the decimal's exact value, rounding once, for any
/// scale that fits in an `i8` -- as every Arrow decimal's does.
///
/// Conversion is lossy and follows standard floating point semantics. Values
/// that exceed the representable range become `INFINITY` or `-INFINITY` without
/// returning an error.
#[inline(always)]
pub fn single_decimal_to_float_lossy<D, F>(f: &F, x: D::Native, scale: i32) -> f64
where
    D: DecimalType,
    F: Fn(D::Native) -> f64,
{
    let unscaled = f(x);
    // Both operands are exact in this range, so this rounds once. A negative scale
    // multiplies, since `10^-scale` is the exact power of ten there.
    if (-22..=22).contains(&scale) && unscaled.abs() < F64_EXACT_INT_LIMIT {
        return if scale >= 0 {
            unscaled / 10_f64.powi(scale)
        } else {
            unscaled * 10_f64.powi(-scale)
        };
    }
    match i8::try_from(scale) {
        Ok(scale) => decimal_to_f64_rounded_once::<D>(x, scale, unscaled),
        Err(_) => unscaled / 10_f64.powi(scale),
    }
}

/// Rounds once for the values the arithmetic cannot convert exactly, by parsing
/// the decimal's own text.
#[cold]
#[inline(never)]
fn decimal_to_f64_rounded_once<D: DecimalType>(x: D::Native, scale: i8, unscaled: f64) -> f64 {
    // `format_decimal` always writes a decimal literal, so the parse cannot fail.
    // The fallback is there to keep that from being a panic, not because it runs.
    D::format_decimal(x, u8::MAX, scale)
        .parse::<f64>()
        .unwrap_or_else(|_| unscaled / 10_f64.powi(scale.into()))
}

/// As [`decimal_to_f64_rounded_once`], but narrowing to `f32` in one step.
/// Rounding to `f64` first and then to `f32` rounds twice: a decimal just above an
/// `f32` midpoint can collapse onto that midpoint in `f64`, and round-half-even
/// then sends it the wrong way.
#[cold]
#[inline(never)]
fn decimal_to_f32_rounded_once<D: DecimalType>(x: D::Native, scale: i8, unscaled: f64) -> f32 {
    // Unreachable, as in [`decimal_to_f64_rounded_once`].
    D::format_decimal(x, u8::MAX, scale)
        .parse::<f32>()
        .unwrap_or_else(|_| unscaled as f32 / 10_f32.powi(scale.into()))
}

/// Casts a decimal array to `Float64`, rounding each value once.
pub(crate) fn cast_decimal_to_f64<D, F>(
    array: &dyn Array,
    as_float: &F,
    scale: i8,
) -> Result<ArrayRef, ArrowError>
where
    D: DecimalType + ArrowPrimitiveType,
    F: Fn(D::Native) -> f64,
{
    let array = array.as_primitive::<D>();
    // No power of ten outside this range is exactly representable.
    if !(-22..=22).contains(&scale) {
        let values = array
            .unary::<_, Float64Type>(|x| decimal_to_f64_rounded_once::<D>(x, scale, as_float(x)));
        return Ok(Arc::new(values));
    }
    let pow = 10_f64.powi(scale.unsigned_abs().into());
    let values = if scale >= 0 {
        array.unary::<_, Float64Type>(|x| {
            let unscaled = as_float(x);
            if unscaled.abs() < F64_EXACT_INT_LIMIT {
                unscaled / pow
            } else {
                decimal_to_f64_rounded_once::<D>(x, scale, unscaled)
            }
        })
    } else {
        array.unary::<_, Float64Type>(|x| {
            let unscaled = as_float(x);
            if unscaled.abs() < F64_EXACT_INT_LIMIT {
                unscaled * pow
            } else {
                decimal_to_f64_rounded_once::<D>(x, scale, unscaled)
            }
        })
    };
    Ok(Arc::new(values))
}

/// Casts a decimal array to `Float32`, rounding each value once. Same shape as
/// [`cast_decimal_to_f64`], with the smaller bounds an `f32` allows: integers are
/// exact below 2^24, and `10^k` only up to `k = 10`.
pub(crate) fn cast_decimal_to_f32<D, F>(
    array: &dyn Array,
    as_float: &F,
    scale: i8,
) -> Result<ArrayRef, ArrowError>
where
    D: DecimalType + ArrowPrimitiveType,
    F: Fn(D::Native) -> f64,
{
    let array = array.as_primitive::<D>();
    // No power of ten outside this range is exactly representable.
    if !(-10..=10).contains(&scale) {
        let values = array
            .unary::<_, Float32Type>(|x| decimal_to_f32_rounded_once::<D>(x, scale, as_float(x)));
        return Ok(Arc::new(values));
    }
    let pow = 10_f32.powi(scale.unsigned_abs().into());
    let values = if scale >= 0 {
        array.unary::<_, Float32Type>(|x| {
            let unscaled = as_float(x);
            if unscaled.abs() < F32_EXACT_INT_LIMIT {
                unscaled as f32 / pow
            } else {
                decimal_to_f32_rounded_once::<D>(x, scale, unscaled)
            }
        })
    } else {
        array.unary::<_, Float32Type>(|x| {
            let unscaled = as_float(x);
            if unscaled.abs() < F32_EXACT_INT_LIMIT {
                unscaled as f32 * pow
            } else {
                decimal_to_f32_rounded_once::<D>(x, scale, unscaled)
            }
        })
    };
    Ok(Arc::new(values))
}
