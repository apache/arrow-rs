// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Cast support for numeric and boolean arrays.

use crate::cast::*;
use arrow_buffer::{BooleanBuffer, NullBuffer};
use half::f16;
use half::slice::HalfFloatSliceExt;

/// Uniform cast between two integer types, with an exact range check matching
/// [`num_cast`]. The wrapping conversion is only observed for slots that are
/// null in the output (input null slots or out-of-range values in safe mode).
pub(crate) trait IntCastTo<O>: Copy {
    fn wrapping_cast(self) -> O;
    fn in_range(self) -> bool;
}

macro_rules! int_cast_checked {
    ($from:ty, $to:ty) => {
        impl IntCastTo<$to> for $from {
            #[inline(always)]
            fn wrapping_cast(self) -> $to {
                self as $to
            }

            #[inline(always)]
            fn in_range(self) -> bool {
                <$to>::try_from(self).is_ok()
            }
        }
    };
}

macro_rules! impl_int_cast_category {
    ($macro:ident, $($from:ty => $to:ty),* $(,)?) => {$(
        $macro!($from, $to);
    )*};
}

impl_int_cast_category! {
    int_cast_checked,
    i16 => i8,
    i32 => i8, i32 => i16,
    i64 => i8, i64 => i16, i64 => i32,
    i8 => u8, i8 => u16, i8 => u32, i8 => u64,
    i16 => u8, i16 => u16, i16 => u32, i16 => u64,
    i32 => u8, i32 => u16, i32 => u32, i32 => u64,
    i64 => u8, i64 => u16, i64 => u32, i64 => u64,
    u8 => i8,
    u16 => i8, u16 => i16, u16 => u8,
    u32 => i8, u32 => i16, u32 => i32,
    u32 => u8, u32 => u16,
    u64 => i8, u64 => i16, u64 => i32, u64 => i64,
    u64 => u8, u64 => u16, u64 => u32,
}

/// Number of slots per chunk in the fallible integer cast fast path.
///
/// A 64-element chunk is large enough for LLVM to vectorize the conversion
/// and range checks, and small enough to keep chunk flag propagation simple.
const FALLIBLE_INTEGER_CHUNK: usize = 64;

/// Formats a strict integer cast failure with the same text as [`num_cast`]
/// callers historically produced.
#[cold]
fn cast_integer_error<T: std::fmt::Debug, TO: ArrowPrimitiveType>(value: T) -> ArrowError {
    ArrowError::CastError(format!(
        "Can't cast value {value:?} to type {}",
        TO::DATA_TYPE
    ))
}

/// Original fallible numeric cast kernels, used for fallback and all-null/empty
/// cases.
#[inline]
fn cast_fallible_integer_slow<FROM, TO>(
    from: &PrimitiveArray<FROM>,
    safe: bool,
) -> Result<PrimitiveArray<TO>, ArrowError>
where
    FROM: ArrowPrimitiveType,
    TO: ArrowPrimitiveType,
    FROM::Native: NumCast + NumericNative,
    TO::Native: NumCast + NumericNative,
{
    if safe {
        Ok(from.unary_opt(num_cast))
    } else {
        from.try_unary(|v| num_cast(v).ok_or_else(|| cast_integer_error::<_, TO>(v)))
    }
}

/// On portable x86-64 builds without AVX2, the existing safe kernel is faster
/// for 64-bit sources cast to 8/16-bit targets and for signed 8/16-bit sources
/// cast to `u64`. Keep that path rather than regressing those conversions;
/// AVX2 builds vectorize the new kernel.
const fn keep_portable_safe_path(from: NumericKind, to: NumericKind) -> bool {
    if !cfg!(all(target_arch = "x86_64", not(target_feature = "avx2"))) {
        return false;
    }
    (from.bits == 64 && to.bits <= 16) || (from.signed && from.bits <= 16 && to.bits == 64)
}

/// Fallible integer cast fast path.
///
/// Safe mode converts every slot in chunks and keeps an overflow flag without
/// returning early, only building a range bitmap when a slot was out of range.
/// Strict mode checks the chunk flag after conversion and reports the first
/// valid out-of-range value directly; null-only overflow does not fail.
#[inline]
fn cast_fallible_integer<FROM, TO>(
    from: &PrimitiveArray<FROM>,
    safe: bool,
) -> Result<PrimitiveArray<TO>, ArrowError>
where
    FROM: ArrowPrimitiveType,
    TO: ArrowPrimitiveType,
    FROM::Native: NumCast + NumericNative + IntCastTo<TO::Native>,
    TO::Native: NumCast + NumericNative,
{
    let len = from.len();
    if len == 0 {
        return cast_fallible_integer_slow::<FROM, TO>(from, safe);
    }
    if from.null_count() == len {
        let values = vec![TO::Native::default(); len];
        return Ok(PrimitiveArray::new(values.into(), from.nulls().cloned()));
    }
    if safe
        && const {
            keep_portable_safe_path(
                <FROM::Native as NumericNative>::KIND,
                <TO::Native as NumericNative>::KIND,
            )
        }
    {
        return cast_fallible_integer_slow::<FROM, TO>(from, true);
    }

    let input_values = from.values();
    let mut values: Vec<TO::Native> = Vec::with_capacity(len);
    if safe {
        let mut overflow = false;
        for chunk in input_values.chunks(FALLIBLE_INTEGER_CHUNK) {
            let mut chunk_overflow = false;
            values.extend(chunk.iter().map(|&v| {
                chunk_overflow |= !v.in_range();
                v.wrapping_cast()
            }));
            overflow |= chunk_overflow;
        }
        if !overflow {
            return Ok(PrimitiveArray::new(values.into(), from.nulls().cloned()));
        }

        let nulls = from.nulls();
        let out_of_range = BooleanBuffer::collect_bool(len, |i| !input_values[i].in_range());
        if !any_valid_overflow(nulls, &out_of_range) {
            // Only null slots were out of range.
            return Ok(PrimitiveArray::new(values.into(), nulls.cloned()));
        }
        let in_range = !&out_of_range;
        let validity = match nulls {
            Some(nulls) => nulls.inner() & &in_range,
            None => in_range,
        };
        // Existing safe casts leave null slots at Default. Preserve that for the
        // output slots this path turns null.
        clear_invalid_slots(&mut values, &validity);
        let nulls = NullBuffer::new(validity);
        Ok(PrimitiveArray::new(values.into(), Some(nulls)))
    } else {
        let nulls = from.nulls();
        let validity_chunks = nulls
            .filter(|nulls| nulls.null_count() > 0)
            .map(|nulls| nulls.inner().bit_chunks());
        for (chunk_index, chunk) in input_values.chunks(FALLIBLE_INTEGER_CHUNK).enumerate() {
            let mut chunk_overflow = false;
            values.extend(chunk.iter().map(|&v| {
                chunk_overflow |= !v.in_range();
                v.wrapping_cast()
            }));
            if chunk_overflow {
                let word = match &validity_chunks {
                    Some(chunks) if chunk_index < chunks.chunk_len() => chunks.chunk(chunk_index),
                    Some(chunks) => chunks.remainder_bits(),
                    None => u64::MAX,
                };
                // On AVX2, scan with a branchless mask: null-slot-only overflow
                // touches every overflowing chunk and a branchy scan is much
                // slower there. Otherwise keep the early-exit scan; its smaller
                // setup avoids regressing early errors and generic builds.
                if cfg!(target_feature = "avx2") {
                    if let Some(v) = first_valid_overflow::<FROM::Native, TO::Native>(chunk, word) {
                        return Err(cast_integer_error::<_, TO>(v));
                    }
                } else {
                    for (i, &v) in chunk.iter().enumerate() {
                        if !v.in_range() && (word & (1u64 << i)) != 0 {
                            return Err(cast_integer_error::<_, TO>(v));
                        }
                    }
                }
            }
        }
        Ok(PrimitiveArray::new(values.into(), nulls.cloned()))
    }
}

/// Returns the first valid out-of-range value in a chunk, if any.
#[inline(never)]
fn first_valid_overflow<F, T>(chunk: &[F], valid_bits: u64) -> Option<F>
where
    F: IntCastTo<T>,
{
    let mut out_of_range_bits = 0u64;
    for (i, &v) in chunk.iter().enumerate() {
        out_of_range_bits |= <u64 as From<bool>>::from(!v.in_range()) << i;
    }
    let first = out_of_range_bits & valid_bits;
    (first != 0).then(|| chunk[first.trailing_zeros() as usize])
}

/// Returns true if any valid row is marked in `out_of_range`.
fn any_valid_overflow(nulls: Option<&NullBuffer>, out_of_range: &BooleanBuffer) -> bool {
    match nulls {
        None => true,
        Some(nulls) if nulls.null_count() == 0 => true,
        Some(nulls) if nulls.null_count() == nulls.len() => false,
        Some(nulls) => nulls
            .inner()
            .bit_chunks()
            .iter_padded()
            .zip(out_of_range.bit_chunks().iter_padded())
            .any(|(valid, out_of_range)| valid & out_of_range != 0),
    }
}

/// Resets the slots whose bit is unset in `valid` to `T::default()`.
fn clear_invalid_slots<T: Copy + Default>(values: &mut [T], valid: &BooleanBuffer) {
    let chunks = valid.bit_chunks();
    let mut words = chunks
        .iter()
        .chain(std::iter::once(chunks.remainder_bits()));
    // Validity bit chunks each cover 64 slots, independently of the conversion
    // chunk size.
    for chunk in values.chunks_mut(64) {
        let word = words.next().unwrap_or(0);
        let valid_mask = if chunk.len() == 64 {
            u64::MAX
        } else {
            (1u64 << chunk.len()) - 1
        };
        let mut mask = !word & valid_mask;
        if mask == valid_mask && valid_mask != 0 {
            chunk.fill(T::default());
        } else {
            while mask != 0 {
                let idx = mask.trailing_zeros() as usize;
                chunk[idx] = T::default();
                mask &= mask - 1;
            }
        }
    }
}

/// Convert Array into a PrimitiveArray of type, and apply numeric cast
pub(crate) fn cast_numeric_arrays<FROM, TO>(
    from: &dyn Array,
    cast_options: &CastOptions,
) -> Result<ArrayRef, ArrowError>
where
    FROM: ArrowPrimitiveType,
    TO: ArrowPrimitiveType,
    FROM::Native: NumCast + NumericNative,
    TO::Native: NumCast + NumericNative,
{
    let from = from.as_primitive::<FROM>();
    let array: PrimitiveArray<TO> = if const {
        is_infallible_numeric_cast(
            <FROM::Native as NumericNative>::KIND,
            <TO::Native as NumericNative>::KIND,
        )
    } {
        // This cast cannot fail, so the fastest kernel, `unary`, can be used.
        from.unary(|v| num_cast(v).expect("numeric cast is infallible"))
    } else if cast_options.safe {
        // If the value can't be cast to the `TO::Native`, return null
        from.unary_opt(num_cast)
    } else {
        // If the value can't be cast to the `TO::Native`, return error
        from.try_unary(|v| {
            num_cast(v).ok_or_else(|| {
                ArrowError::CastError(format!("Can't cast value {v:?} to type {}", TO::DATA_TYPE))
            })
        })?
    };
    Ok(Arc::new(array))
}

/// Convert an integer array to another integer type, using a fast path for
/// fallible casts.
pub(crate) fn cast_integer_arrays<FROM, TO>(
    from: &dyn Array,
    cast_options: &CastOptions,
) -> Result<ArrayRef, ArrowError>
where
    FROM: ArrowPrimitiveType,
    TO: ArrowPrimitiveType,
    FROM::Native: NumCast + NumericNative + IntCastTo<TO::Native>,
    TO::Native: NumCast + NumericNative,
{
    let from = from.as_primitive::<FROM>();
    let array: PrimitiveArray<TO> = cast_fallible_integer(from, cast_options.safe)?;
    Ok(Arc::new(array))
}

/// Properties of a numeric native type that decide whether [`num_cast`] to
/// another numeric type can fail.
#[derive(Clone, Copy)]
pub(crate) struct NumericKind {
    float: bool,
    signed: bool,
    bits: u32,
}

/// A native type with a [`NumericKind`].
pub(crate) trait NumericNative {
    const KIND: NumericKind;
}

macro_rules! numeric_native {
    ($($t:ty => $float:literal, $signed:literal;)*) => {$(
        impl NumericNative for $t {
            const KIND: NumericKind = NumericKind {
                float: $float,
                signed: $signed,
                bits: 8 * std::mem::size_of::<$t>() as u32,
            };
        }
    )*};
}

numeric_native! {
    u8 => false, false;
    u16 => false, false;
    u32 => false, false;
    u64 => false, false;
    i8 => false, true;
    i16 => false, true;
    i32 => false, true;
    i64 => false, true;
    half::f16 => true, true;
    f32 => true, true;
    f64 => true, true;
}

/// Returns true if [`num_cast`] succeeds for every value of `from` when casting
/// to `to`: every cast to a float, and integer casts whose target holds every
/// source value.
///
/// This must hold for every bit pattern of the source type, not only for the
/// valid values of a particular array, because [`PrimitiveArray::unary`] applies
/// the conversion to null slots as well, and their contents are arbitrary.
pub(crate) const fn is_infallible_numeric_cast(from: NumericKind, to: NumericKind) -> bool {
    if to.float {
        true
    } else if from.float {
        false
    } else if from.signed == to.signed {
        to.bits >= from.bits
    } else {
        // Only an unsigned source fits a strictly wider signed target.
        !from.signed && to.bits > from.bits
    }
}

/// Natural cast between numeric types
/// Return None if the input `value` can't be casted to type `O`.
#[inline]
pub fn num_cast<I, O>(value: I) -> Option<O>
where
    I: NumCast,
    O: NumCast,
{
    num_traits::cast::cast::<I, O>(value)
}

/// Rounds to `f32` by round to odd, so that rounding the result to `f16` rounds
/// `v` once (`f16::from_f64` can round twice). Adding `0x1fff_ffff` to the 29
/// dropped bits carries into the lowest kept bit when any is set. Outside the `f32` normal range `as f32` rounds, but those values are
/// zero or infinity in `f16` either way.
#[inline]
fn round_to_odd_f32(v: f64) -> f32 {
    let bits = v.to_bits();
    let sticky = (bits & 0x1fff_ffff) + 0x1fff_ffff;
    f64::from_bits((bits | sticky) & !0x1fff_ffff) as f32
}

/// Rounds `v` to the nearest `f16`, ties to even.
///
/// `half`'s `NumCast` rounds through `f32` first, and its `f16::from_f64` can round
/// twice too, so either can give a neighbor of the nearest `f16` for a value just
/// off a midpoint. NaN stays
/// NaN, magnitudes from 65520 up become infinity, and magnitudes up to 2^-25 become
/// zero, keeping the sign.
///
/// ```
/// use arrow_cast::f64_to_f16;
/// use half::f16;
///
/// // Just above 1 + 2^-11, the midpoint of 1.0 and the next f16
/// let x = 1.0 + 2f64.powi(-11) + 2f64.powi(-40);
/// assert_eq!(f64_to_f16(x), f16::from_bits(0x3c01));
/// // The midpoint itself ties to even
/// assert_eq!(f64_to_f16(1.0 + 2f64.powi(-11)), f16::ONE);
/// ```
#[inline]
pub fn f64_to_f16(v: f64) -> f16 {
    f16::from_f32(round_to_odd_f32(v))
}

const F16_CHUNK: usize = 256;

/// Two loops, so the round to odd and `half`'s F16C or NEON conversion vectorize.
fn narrow_chunk_to_f16(wide: &[f64], out: &mut [f16], narrowed: &mut [f32; F16_CHUNK]) {
    let narrowed = &mut narrowed[..wide.len()];
    for (n, w) in narrowed.iter_mut().zip(wide) {
        *n = round_to_odd_f32(*w);
    }
    out.convert_from_f32_slice(narrowed);
}

/// Rounds each value in `wide` to the nearest `f16`, ties to even.
fn narrow_f64_to_f16(wide: &[f64]) -> Vec<f16> {
    let mut values = vec![f16::ZERO; wide.len()];
    let mut narrowed = [0f32; F16_CHUNK];
    for (out, chunk) in values.chunks_mut(F16_CHUNK).zip(wide.chunks(F16_CHUNK)) {
        narrow_chunk_to_f16(chunk, out, &mut narrowed);
    }
    values
}

pub(crate) fn cast_f64_to_f16(array: &PrimitiveArray<Float64Type>) -> PrimitiveArray<Float16Type> {
    PrimitiveArray::new(
        narrow_f64_to_f16(array.values()).into(),
        array.nulls().cloned(),
    )
}

/// Rounds each value to `f16` through `nearest`, the `f64` nearest it, correcting
/// midpoints with `cmp` as in [`fix_f16_midpoints`].
pub(crate) fn round_to_f16_via_f64<T: Copy>(
    values: &[T],
    nearest: impl Fn(T) -> f64,
    mut cmp: impl FnMut(T, f64) -> Ordering,
) -> Vec<f16> {
    let mut out = vec![f16::ZERO; values.len()];
    let mut wide = [0f64; F16_CHUNK];
    let mut narrowed = [0f32; F16_CHUNK];
    for (out, chunk) in out.chunks_mut(F16_CHUNK).zip(values.chunks(F16_CHUNK)) {
        let wide = &mut wide[..chunk.len()];
        for (w, v) in wide.iter_mut().zip(chunk) {
            *w = nearest(*v);
        }
        narrow_chunk_to_f16(wide, out, &mut narrowed);
        fix_f16_midpoints(wide, out, |i, w| cmp(chunk[i], w));
    }
    out
}

/// Corrects `out[i]` where `wide[i]` is an `f16` midpoint. `cmp(i, wide[i])`
/// compares the exact value with it.
fn fix_f16_midpoints(wide: &[f64], out: &mut [f16], mut cmp: impl FnMut(usize, f64) -> Ordering) {
    for (block, (wide, out)) in wide.chunks(64).zip(out.chunks_mut(64)).enumerate() {
        let mut candidates = 0u64;
        for (j, w) in wide.iter().enumerate() {
            candidates |= (may_be_f16_midpoint(*w) as u64) << j;
        }
        while candidates != 0 {
            let j = candidates.trailing_zeros() as usize;
            candidates &= candidates - 1;
            out[j] = f16_from_nearest_f64(wide[j], || cmp(block * 64 + j, wide[j]));
        }
    }
}

/// Rounds a value to `f16` given `nearest`, the `f64` nearest it. Every `f16`
/// midpoint is an `f64`, so only a midpoint can round the wrong way, and only
/// then is `exact_cmp` called to compare the value with it.
pub(crate) fn f16_from_nearest_f64(nearest: f64, exact_cmp: impl FnOnce() -> Ordering) -> f16 {
    if !is_f16_midpoint(nearest) {
        return f64_to_f16(nearest);
    }
    f64_to_f16(match exact_cmp() {
        Ordering::Less => nearest.next_down(),
        Ordering::Equal => nearest,
        Ordering::Greater => nearest.next_up(),
    })
}

/// A superset of [`is_f16_midpoint`] that vectorizes. From 2^-14 a midpoint's low
/// 42 bits are exactly bit 41, which rejects small integers. Below 2^-14 every
/// value down to 2^-25 passes.
fn may_be_f16_midpoint(v: f64) -> bool {
    let bits = v.to_bits();
    // |v| in [2^-25, 2^-14), comparing the bits as integers.
    let magnitude = bits & 0x7fff_ffff_ffff_ffff;
    let subnormal = magnitude.wrapping_sub(0x3e60_0000_0000_0000) < 0xb0_0000_0000_0000;
    (bits & 0x3ff_ffff_ffff == 0x200_0000_0000) | subnormal
}

/// Whether `v` lies halfway between two adjacent `f16` values, or between
/// `f16::MAX` and 2^16, the tie that rounds to infinity.
fn is_f16_midpoint(v: f64) -> bool {
    let bits = v.to_bits();
    let exponent = (bits >> 52) & 0x7ff;
    // From 2^-25 to 2^15.
    let in_range = exponent.wrapping_sub(998) <= 40;
    // The lowest set bit is the highest one an f16 drops: bit 41, or higher below
    // 2^-14 (biased 1009), where f16 is subnormal.
    let half_ulp = 41 + 1009u64.saturating_sub(exponent).min(11);
    let significand = (bits & 0xf_ffff_ffff_ffff) | 0x10_0000_0000_0000;
    in_range & (significand & significand.wrapping_neg() == 1 << half_ulp)
}

/// Compares the decimal `digits * 10^-scale` with `midpoint`, which must be an
/// `f16` midpoint. `digits` is an integer as `format_decimal` writes it at scale 0.
pub(crate) fn cmp_decimal_to_f16_midpoint(digits: &str, scale: i8, midpoint: f64) -> Ordering {
    debug_assert!(is_f16_midpoint(midpoint), "{midpoint:e}");
    let (negative, digits) = match digits.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, digits),
    };
    debug_assert!(!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()));
    // `|midpoint| = odd * 2^e`, with `odd < 2^12` and `-25 <= e <= 4`, so
    // `|midpoint| * 10^k` is an integer below 2^71 for `k = max(0, -e)`.
    let bits = midpoint.abs().to_bits();
    let significand = (bits & 0xf_ffff_ffff_ffff) | 0x10_0000_0000_0000;
    let zeros = significand.trailing_zeros();
    let odd = (significand >> zeros) as u128;
    let e = (bits >> 52) as i32 - 1075 + zeros as i32;
    let (target, k): (u128, i64) = match u32::try_from(-e) {
        Ok(k) => (odd * 5u128.pow(k), k.into()),
        Err(_) => (odd << e, 0),
    };
    let scale: i64 = scale.into();
    let magnitude = cmp_scaled_digits(digits, k - scale, target);
    match (negative, midpoint < 0.0) {
        (false, false) => magnitude,
        (true, true) => magnitude.reverse(),
        (false, true) => Ordering::Greater,
        (true, false) => Ordering::Less,
    }
}

/// Compares `digits * 10^shift` with `target`. The value stops growing once it
/// passes `target`, so it can't overflow.
fn cmp_scaled_digits(digits: &str, shift: i64, target: u128) -> Ordering {
    // The digits past the first `whole` fall below the units place.
    let whole =
        usize::try_from(-shift).map_or(digits.len(), |below| digits.len().saturating_sub(below));
    let mut value = 0u128;
    let mut passed = false;
    let mut below_units = false;
    for (i, d) in digits.bytes().map(|b| b.wrapping_sub(b'0')).enumerate() {
        if i >= whole {
            below_units |= d != 0;
        } else if !passed {
            value = value * 10 + d as u128;
            passed = value > target;
        }
    }
    if passed {
        return Ordering::Greater;
    }
    for _ in 0..shift.max(0) {
        if value == 0 {
            break;
        }
        value *= 10;
        if value > target {
            return Ordering::Greater;
        }
    }
    match value.cmp(&target) {
        Ordering::Equal if below_units => Ordering::Greater,
        ordering => ordering,
    }
}

/// Cast numeric types to Boolean
///
/// Any zero value returns `false` while non-zero returns `true`
pub(crate) fn cast_numeric_to_bool<FROM>(from: &dyn Array) -> Result<ArrayRef, ArrowError>
where
    FROM: ArrowPrimitiveType,
{
    Ok(Arc::new(BooleanArray::from_unary(
        from.as_primitive::<FROM>(),
        cast_num_to_bool,
    )))
}

/// Cast numeric types to boolean
#[inline]
pub fn cast_num_to_bool<I>(value: I) -> bool
where
    I: Default + PartialEq,
{
    value != I::default()
}

/// Cast Boolean types to numeric
///
/// `false` returns 0 while `true` returns 1
pub(crate) fn cast_bool_to_numeric<TO>(
    from: &dyn Array,
    cast_options: &CastOptions,
) -> Result<ArrayRef, ArrowError>
where
    TO: ArrowPrimitiveType,
{
    Ok(Arc::new(bool_to_numeric_cast::<TO>(
        from.as_any().downcast_ref::<BooleanArray>().unwrap(),
        cast_options,
    )))
}

fn bool_to_numeric_cast<T>(from: &BooleanArray, _cast_options: &CastOptions) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
{
    let to_numeric = |bits: u64, i: usize| {
        if bits & (1 << i) != 0 {
            T::Native::ONE
        } else {
            T::Native::ZERO
        }
    };
    // Unpack a 64-bit word at a time: the fixed-size inner loop helps the
    // compiler vectorize the conversion.
    let chunks = from.values().bit_chunks();
    let mut values = Vec::with_capacity(from.len());
    for bits in &chunks {
        values.extend((0..64).map(|i| to_numeric(bits, i)));
    }
    let bits = chunks.remainder_bits();
    values.extend((0..chunks.remainder_len()).map(|i| to_numeric(bits, i)));
    PrimitiveArray::new(values.into(), from.nulls().cloned())
}

/// Cast single bool value to numeric value.
#[inline]
pub fn single_bool_to_numeric<O>(value: bool) -> Option<O>
where
    O: num_traits::NumCast + Default,
{
    if value {
        // a workaround to cast a primitive to type O, infallible
        num_traits::cast::cast(1)
    } else {
        Some(O::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Ordering::*;
    use arrow_array::types::*;

    /// Checks the fast-path classification against `num_cast` for every pair of
    /// numeric types. `num_cast` fails only on values outside the target's range,
    /// so each type's extremes decide, plus NaN for floats.
    #[test]
    fn test_is_infallible_numeric_cast() {
        macro_rules! check {
            ($from:ty => $values:expr, [$($to:ty),*]) => {$(
                let infallible = is_infallible_numeric_cast(
                    <<$from as ArrowPrimitiveType>::Native as NumericNative>::KIND,
                    <<$to as ArrowPrimitiveType>::Native as NumericNative>::KIND,
                );
                let succeeds = $values
                    .iter()
                    .all(|&v| num_cast::<_, <$to as ArrowPrimitiveType>::Native>(v).is_some());
                assert_eq!(
                    infallible,
                    succeeds,
                    "{} to {}",
                    <$from as ArrowPrimitiveType>::DATA_TYPE,
                    <$to as ArrowPrimitiveType>::DATA_TYPE
                );
            )*};
        }
        macro_rules! check_all {
            ($($from:ty => $values:expr),* $(,)?) => {$(
                check!($from => $values, [
                    UInt8Type, UInt16Type, UInt32Type, UInt64Type, Int8Type, Int16Type,
                    Int32Type, Int64Type, Float16Type, Float32Type, Float64Type
                ]);
            )*};
        }
        check_all! {
            UInt8Type => [u8::MIN, u8::MAX],
            UInt16Type => [u16::MIN, u16::MAX],
            UInt32Type => [u32::MIN, u32::MAX],
            UInt64Type => [u64::MIN, u64::MAX],
            Int8Type => [i8::MIN, i8::MAX],
            Int16Type => [i16::MIN, i16::MAX],
            Int32Type => [i32::MIN, i32::MAX],
            Int64Type => [i64::MIN, i64::MAX],
            Float16Type => [f16::MIN, f16::MAX, f16::NAN],
            Float32Type => [f32::MIN, f32::MAX, f32::NAN],
            Float64Type => [f64::MIN, f64::MAX, f64::NAN],
        }
    }

    // Every midpoint, and the f64 on each side of it, from the f16 values themselves.
    #[test]
    fn test_is_f16_midpoint() {
        let finite = (0..0x7c00u16).map(|b| f16::from_bits(b).to_f64());
        let values: Vec<f64> = finite.chain([65536.0]).collect();
        for pair in values.windows(2) {
            let midpoint = f64::midpoint(pair[0], pair[1]);
            for v in [midpoint, -midpoint] {
                assert!(is_f16_midpoint(v), "{v:e}");
                assert!(may_be_f16_midpoint(v), "{v:e}");
                assert!(!is_f16_midpoint(v.next_up()), "{v:e}");
                assert!(!is_f16_midpoint(v.next_down()), "{v:e}");
            }
            assert!(!is_f16_midpoint(pair[0]), "{:e}", pair[0]);
            // Values f16 holds exactly are rejected from 2^-14 up, and so is zero.
            if pair[0] == 0.0 || pair[0] >= 2f64.powi(-14) {
                assert!(!may_be_f16_midpoint(pair[0]), "{:e}", pair[0]);
            }
        }
        for v in [65536.0, 1e300, 5e-324, 0.0, f64::INFINITY, f64::NAN] {
            assert!(!is_f16_midpoint(v), "{v:e}");
        }
    }

    #[test]
    fn test_cmp_decimal_to_f16_midpoint() {
        let check = |digits: &str, scale: i8, midpoint: f64, expected| {
            let actual = cmp_decimal_to_f16_midpoint(digits, scale, midpoint);
            assert_eq!(actual, expected, "{digits} {scale} {midpoint}");
        };
        let m = 1.00048828125;
        check("100048828125", 11, m, Equal);
        check("1000488281250000000000", 21, m, Equal);
        check("1000488281250000000001", 21, m, Greater);
        check("1000488281249999999999", 21, m, Less);
        check("10004882812", 10, m, Less);
        check("2", 0, m, Greater);
        check("0", 0, m, Less);
        check("0", 5, m, Less);
        check("0", 0, -m, Greater);
        check("-100048828125", 11, m, Less);
        check("-1000488281250000000001", 21, -m, Less);
        check("-1000488281249999999999", 21, -m, Greater);
        check("1", i8::MAX, m, Less);
        check("1", i8::MIN, m, Greater);
        // More digits than any integer type holds
        let zeros = "0".repeat(100);
        check(&format!("100048828125{zeros}"), 111, m, Equal);
        check(&format!("100048828125{zeros}1"), 112, m, Greater);
        check(&format!("100048828124{}", "9".repeat(100)), 111, m, Less);
        // The smallest midpoint, 2^-25, and integer midpoints
        check("298023223876953125", 25, 2f64.powi(-25), Equal);
        check("2980232238769531250000001", 32, 2f64.powi(-25), Greater);
        check("2049", 0, 2049.0, Equal);
        check("20490", 1, 2049.0, Equal);
        check("205", -1, 2049.0, Greater);
        check("20490000000000000000000001", 22, 2049.0, Greater);
        check("20489999999999999999999999", 22, 2049.0, Less);
        check("6552", -1, 65520.0, Equal);
        check("655205", 1, 65520.0, Greater);
    }
}
