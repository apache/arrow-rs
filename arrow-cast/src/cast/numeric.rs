// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Cast support for numeric and boolean arrays.

use crate::cast::*;
use half::f16;
use half::slice::HalfFloatSliceExt;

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

/// Rounds to `f32` by round to odd: clears the 29 fraction bits an `f32` drops,
/// which rounds toward zero, and sets the lowest kept bit when any of them was set.
/// An `f32` has 13 more significand bits than an `f16`, so the result lies on an
/// `f16` midpoint only when `v` does, and rounding it to `f16` rounds `v` once.
/// `f16::from_f64` can't be used: with F16C and in software it rounds twice.
///
/// In the `f32` normal range the cleared value is an `f32`, so `as f32` is exact.
/// Outside it, `as f32` rounds, but every such value rounds to a signed zero or
/// an infinity in `f16` either way. A NaN stays a NaN, since bits are only set.
#[inline]
fn round_to_odd_f32(v: f64) -> f32 {
    let bits = v.to_bits();
    // Adding 0x1fff_ffff to the dropped bits carries into bit 29, the lowest kept
    // bit, exactly when one of them is set. This vectorizes without a compare.
    let sticky = (bits & 0x1fff_ffff) + 0x1fff_ffff;
    f64::from_bits((bits | sticky) & !0x1fff_ffff) as f32
}

/// Rounds `v` to the nearest `f16`, ties to even.
pub(crate) fn f64_to_f16(v: f64) -> f16 {
    f16::from_f32(round_to_odd_f32(v))
}

/// Values per chunk of the `Float16` casts, small enough for the stack buffers.
const F16_CHUNK: usize = 256;

/// Narrows a chunk of at most [`F16_CHUNK`] values into `out`, in two loops, so
/// both the round to odd and `half`'s slice conversion, which uses F16C or NEON
/// when the build enables them, vectorize.
fn narrow_chunk_to_f16(wide: &[f64], out: &mut [f16], narrowed: &mut [f32; F16_CHUNK]) {
    let narrowed = &mut narrowed[..wide.len()];
    for (n, w) in narrowed.iter_mut().zip(wide) {
        *n = round_to_odd_f32(*w);
    }
    out.convert_from_f32_slice(narrowed);
}

/// Rounds each value in `wide` to the nearest `f16`, ties to even.
pub(crate) fn narrow_f64_to_f16(wide: &[f64]) -> Vec<f16> {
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

/// Rounds each value to the nearest `f16`, ties to even, given `nearest`, which
/// returns the `f64` nearest a value. Each chunk is converted to `f64` one value
/// at a time and narrowed in vectorized loops, and [`fix_f16_midpoints`] then
/// corrects the values whose `f64` can round the wrong way, calling `cmp` to
/// compare a value with its `f64`.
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

/// Corrects `out[i]`, narrowed from `wide[i]` by [`narrow_f64_to_f16`], where
/// `wide[i]` is an `f16` midpoint, calling `cmp(i, wide[i])` to compare the exact
/// value with it. It tests 64 values at a time into a bitmask with
/// [`may_be_f16_midpoint`] and visits only the set bits.
pub(crate) fn fix_f16_midpoints(
    wide: &[f64],
    out: &mut [f16],
    mut cmp: impl FnMut(usize, f64) -> Ordering,
) {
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

/// Rounds a value to the nearest `f16`, ties to even, given `nearest`, the `f64`
/// nearest it. Every `f16` midpoint is an `f64`, so `nearest` can only round the
/// wrong way when it is one. Only then is `exact_cmp` called, to compare the
/// value with `nearest`.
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

/// Whether `v` might be an `f16` midpoint, with constant masks, so a loop over
/// many values vectorizes. From 2^-14, where `f16` is normal, the highest bit a
/// midpoint drops is bit 41, so its low 42 bits are exactly that bit. That
/// rejects small integers and short binary fractions, which are common and never
/// midpoints. Below 2^-14 the bit moves up, so every value from 2^-25 to 2^-14
/// passes. [`is_f16_midpoint`] decides.
fn may_be_f16_midpoint(v: f64) -> bool {
    let bits = v.to_bits();
    // Floats order as integers by magnitude, so this compares |v| with
    // 2^-25 and 2^-14 as one unsigned range check.
    let magnitude = bits & 0x7fff_ffff_ffff_ffff;
    let subnormal = magnitude.wrapping_sub(0x3e60_0000_0000_0000) < 0xb0_0000_0000_0000;
    (bits & 0x3ff_ffff_ffff == 0x200_0000_0000) | subnormal
}

/// Whether `v` lies halfway between two adjacent `f16` values, or between
/// `f16::MAX` and 2^16, the tie that rounds to infinity.
fn is_f16_midpoint(v: f64) -> bool {
    let bits = v.to_bits();
    let exponent = (bits >> 52) & 0x7ff;
    // Midpoints run from 2^-25 to 2^15, biased exponents 998 to 1038.
    let in_range = exponent.wrapping_sub(998) <= 40;
    // An f16 keeps 10 of the 52 fraction bits, and fewer below 2^-14 (biased
    // 1009), where it is subnormal. A midpoint's lowest set bit is the highest
    // one dropped, and `x & -x` isolates the lowest set bit.
    let half_ulp = 41 + 1009u64.saturating_sub(exponent).min(11);
    let significand = (bits & 0xf_ffff_ffff_ffff) | 0x10_0000_0000_0000;
    in_range & (significand & significand.wrapping_neg() == 1 << half_ulp)
}

/// Compares the exact value of the decimal literal `text` with `midpoint`, which
/// must be an `f16` midpoint. Returns `Equal` if `text` is not a decimal literal.
pub(crate) fn cmp_decimal_text_to_f16_midpoint(text: &str, midpoint: f64) -> Ordering {
    // The integer arithmetic below holds only for a midpoint's exponent range.
    debug_assert!(is_f16_midpoint(midpoint), "{midpoint:e}");
    let (negative, rest) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    // `b | 0x20` lowercases an ASCII letter, so this finds `e` or `E`.
    let (mantissa, exponent) = match rest.bytes().position(|b| b | 0x20 == b'e') {
        Some(e) => match rest[e + 1..].parse::<i64>() {
            Ok(exponent) => (&rest[..e], exponent),
            Err(_) => return Ordering::Equal,
        },
        None => (rest, 0),
    };
    let (integer, fraction) = match mantissa.bytes().position(|b| b == b'.') {
        Some(point) => (&mantissa[..point], &mantissa[point + 1..]),
        None => (mantissa, ""),
    };
    if integer.len() + fraction.len() == 0 {
        return Ordering::Equal;
    }
    let digits = integer
        .bytes()
        .chain(fraction.bytes())
        .map(|b| b.wrapping_sub(b'0'));
    // A midpoint is `odd * 2^e`, with `odd` below 2^12 and `e` from -25 to 4, so
    // `|midpoint| * 10^k` is an integer below 2^71 for `k = max(0, -e)`, and the
    // literal's magnitude times 10^k is its digits times 10^shift.
    let bits = midpoint.abs().to_bits();
    let significand = (bits & 0xf_ffff_ffff_ffff) | 0x10_0000_0000_0000;
    let zeros = significand.trailing_zeros();
    let odd = (significand >> zeros) as u128;
    let e = (bits >> 52) as i32 - 1075 + zeros as i32;
    let (target, k) = match u32::try_from(-e) {
        Ok(k) => (odd * 5u128.pow(k), k as i64),
        Err(_) => (odd << e, 0),
    };
    let shift = i64::try_from(fraction.len())
        .ok()
        .and_then(|len| exponent.checked_sub(len)?.checked_add(k));
    let Some(shift) = shift else {
        return Ordering::Equal;
    };
    let Some(magnitude) = cmp_scaled_digits(digits, integer.len() + fraction.len(), shift, target)
    else {
        return Ordering::Equal;
    };
    match (negative, midpoint < 0.0) {
        (false, false) => magnitude,
        (true, true) => magnitude.reverse(),
        (false, true) => Ordering::Greater,
        (true, false) => Ordering::Less,
    }
}

/// Compares the integer with decimal `digits` times 10^`shift` with `target`,
/// in one pass that also checks every digit is below 10, or returns `None`. It
/// stops growing the value once it passes `target`, so it can't overflow.
fn cmp_scaled_digits(
    digits: impl Iterator<Item = u8>,
    len: usize,
    shift: i64,
    target: u128,
) -> Option<Ordering> {
    // The digits past the first `whole` fall below the units place.
    let whole =
        usize::try_from(shift.saturating_add_unsigned(len as u64)).map_or(0, |w| w.min(len));
    let mut value = 0u128;
    let mut passed = false;
    let mut below_units = false;
    for (i, d) in digits.enumerate() {
        if d > 9 {
            return None;
        }
        if i >= whole {
            below_units |= d != 0;
        } else if !passed {
            value = value * 10 + d as u128;
            passed = value > target;
        }
    }
    if passed {
        return Some(Ordering::Greater);
    }
    for _ in 0..shift.max(0) {
        if value == 0 {
            break;
        }
        value *= 10;
        if value > target {
            return Some(Ordering::Greater);
        }
    }
    Some(match value.cmp(&target) {
        Ordering::Equal if below_units => Ordering::Greater,
        ordering => ordering,
    })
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
    fn test_cmp_decimal_text_to_f16_midpoint() {
        let midpoint = 1.00048828125;
        for (text, ordering) in [
            ("1.00048828125", Ordering::Equal),
            ("+001.000488281250000e0", Ordering::Equal),
            ("100048828125e-11", Ordering::Equal),
            (".100048828125E+1", Ordering::Equal),
            ("1.000488281250000000001E0", Ordering::Greater),
            ("1.000488281250000000001", Ordering::Greater),
            ("1.000488281249999999999", Ordering::Less),
            ("1.0004882812", Ordering::Less),
            ("2", Ordering::Greater),
            ("0", Ordering::Less),
            ("-1.00048828125", Ordering::Less),
            ("1e99999999999999999999", Ordering::Equal), // not a literal this can decode
            ("1.0.0", Ordering::Equal),
            ("", Ordering::Equal),
        ] {
            assert_eq!(
                cmp_decimal_text_to_f16_midpoint(text, midpoint),
                ordering,
                "{text:?}"
            );
        }
        assert_eq!(
            cmp_decimal_text_to_f16_midpoint("-1.000488281250000000001", -midpoint),
            Ordering::Less
        );
        // 2^-25, the smallest midpoint.
        let smallest = 2f64.powi(-25);
        assert_eq!(
            cmp_decimal_text_to_f16_midpoint("0.0000000298023223876953125000001", smallest),
            Ordering::Greater
        );

        // More digits than any integer type holds, and integer midpoints.
        let zeros = "0".repeat(100);
        for (text, midpoint, ordering) in [
            (format!("1.00048828125{zeros}"), midpoint, Ordering::Equal),
            (
                format!("1.00048828125{zeros}1"),
                midpoint,
                Ordering::Greater,
            ),
            (
                format!("1.00048828124{}", "9".repeat(100)),
                midpoint,
                Ordering::Less,
            ),
            (format!("{zeros}1.00048828125"), midpoint, Ordering::Equal),
            (
                format!("0.{zeros}100048828125e101"),
                midpoint,
                Ordering::Equal,
            ),
            (
                format!("100048828125{zeros}e-111"),
                midpoint,
                Ordering::Equal,
            ),
            ("1e-9999".to_string(), midpoint, Ordering::Less),
            ("1e9999".to_string(), midpoint, Ordering::Greater),
            ("0e999999999999999999".to_string(), midpoint, Ordering::Less),
            ("-0".to_string(), midpoint, Ordering::Less),
            ("0".to_string(), -midpoint, Ordering::Greater),
            ("2049".to_string(), 2049.0, Ordering::Equal),
            ("2.049e3".to_string(), 2049.0, Ordering::Equal),
            ("20490e-1".to_string(), 2049.0, Ordering::Equal),
            (
                "2049.0000000000000000000001".to_string(),
                2049.0,
                Ordering::Greater,
            ),
            (
                "2048.9999999999999999999999".to_string(),
                2049.0,
                Ordering::Less,
            ),
            ("65520".to_string(), 65520.0, Ordering::Equal),
            ("65520.5".to_string(), 65520.0, Ordering::Greater),
        ] {
            assert_eq!(
                cmp_decimal_text_to_f16_midpoint(&text, midpoint),
                ordering,
                "{text:?} {midpoint}"
            );
        }
    }
}
