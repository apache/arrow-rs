// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::marker::PhantomData;
use std::ops::{BitXor, Shr};

use crate::cast::*;
use crate::parse::{DecimalParseError, parse_decimal_checked};
use arrow_buffer::{DivisorI32, DivisorI64, DivisorI128, DivisorI256};

/// A utility trait that provides checked conversions between
/// decimal types inspired by [`NumCast`]
pub trait DecimalCast: Sized {
    /// Convert the decimal to an i32
    fn to_i32(self) -> Option<i32>;

    /// Convert the decimal to an i64
    fn to_i64(self) -> Option<i64>;

    /// Convert the decimal to an i128
    fn to_i128(self) -> Option<i128>;

    /// Convert the decimal to an i256
    fn to_i256(self) -> Option<i256>;

    /// Convert a decimal from a decimal
    fn from_decimal<T: DecimalCast>(n: T) -> Option<Self>;

    /// Convert a decimal from a f64
    fn from_f64(n: f64) -> Option<Self>;

    /// Multiply, returning `None` on overflow
    ///
    /// Unlike [`ArrowNativeTypeOp::mul_checked`], this does not build an error
    /// message, which keeps per-value closures small enough to inline.
    fn mul_checked_opt(self, rhs: Self) -> Option<Self>
    where
        Self: ArrowNativeTypeOp,
    {
        self.mul_checked(rhs).ok()
    }
}

impl DecimalCast for i32 {
    fn to_i32(self) -> Option<i32> {
        Some(self)
    }

    fn to_i64(self) -> Option<i64> {
        Some(self as i64)
    }

    fn to_i128(self) -> Option<i128> {
        Some(self as i128)
    }

    fn to_i256(self) -> Option<i256> {
        Some(i256::from_i128(self as i128))
    }

    fn from_decimal<T: DecimalCast>(n: T) -> Option<Self> {
        n.to_i32()
    }

    fn from_f64(n: f64) -> Option<Self> {
        n.to_i32()
    }

    #[inline]
    fn mul_checked_opt(self, rhs: Self) -> Option<Self> {
        self.checked_mul(rhs)
    }
}

impl DecimalCast for i64 {
    fn to_i32(self) -> Option<i32> {
        i32::try_from(self).ok()
    }

    fn to_i64(self) -> Option<i64> {
        Some(self)
    }

    fn to_i128(self) -> Option<i128> {
        Some(self as i128)
    }

    fn to_i256(self) -> Option<i256> {
        Some(i256::from_i128(self as i128))
    }

    fn from_decimal<T: DecimalCast>(n: T) -> Option<Self> {
        n.to_i64()
    }

    fn from_f64(n: f64) -> Option<Self> {
        // Call implementation explicitly otherwise this resolves to `to_i64`
        // in arrow-buffer that behaves differently.
        num_traits::ToPrimitive::to_i64(&n)
    }

    #[inline]
    fn mul_checked_opt(self, rhs: Self) -> Option<Self> {
        self.checked_mul(rhs)
    }
}

impl DecimalCast for i128 {
    fn to_i32(self) -> Option<i32> {
        i32::try_from(self).ok()
    }

    fn to_i64(self) -> Option<i64> {
        i64::try_from(self).ok()
    }

    fn to_i128(self) -> Option<i128> {
        Some(self)
    }

    fn to_i256(self) -> Option<i256> {
        Some(i256::from_i128(self))
    }

    fn from_decimal<T: DecimalCast>(n: T) -> Option<Self> {
        n.to_i128()
    }

    fn from_f64(n: f64) -> Option<Self> {
        n.to_i128()
    }

    #[inline]
    fn mul_checked_opt(self, rhs: Self) -> Option<Self> {
        self.checked_mul(rhs)
    }
}

impl DecimalCast for i256 {
    fn to_i32(self) -> Option<i32> {
        self.to_i128().map(|x| i32::try_from(x).ok())?
    }

    fn to_i64(self) -> Option<i64> {
        self.to_i128().map(|x| i64::try_from(x).ok())?
    }

    fn to_i128(self) -> Option<i128> {
        self.to_i128()
    }

    fn to_i256(self) -> Option<i256> {
        Some(self)
    }

    fn from_decimal<T: DecimalCast>(n: T) -> Option<Self> {
        n.to_i256()
    }

    fn from_f64(n: f64) -> Option<Self> {
        i256::from_f64(n)
    }

    #[inline]
    fn mul_checked_opt(self, rhs: Self) -> Option<Self> {
        self.checked_mul(rhs)
    }
}

/// Code that divides many values by one divisor, given the function that divides by it
pub(crate) trait DivRemVisitor<T> {
    type Output;

    /// Runs with `div_rem`, which returns `(n / divisor, n % divisor)`
    fn visit(self, div_rem: impl Fn(T) -> (T, T) + Copy) -> Self::Output;
}

/// Divides the values of an array by a scalar with a divisor from arrow-buffer, precomputed once
pub(crate) trait ScalarDivRem: Sized {
    /// Calls `visitor` with a function that returns `n.div_rem_wrapping(divisor)` for every `n`
    /// of `values`, and returns its result. The function divides in a narrower type when
    /// `divisor` is positive and it and every value of `values` fit in it, so that the quotient
    /// and remainder are the same. Like `div_rem_wrapping`, the function panics if `divisor` is 0
    fn visit_div_rem<V: DivRemVisitor<Self>>(
        divisor: Self,
        values: &[Self],
        visitor: V,
    ) -> V::Output;
}

/// Calls `$visitor` with a function that divides by `$d` with a `$divisor`. It matches on the
/// variant once, outside the loop, and moves it into the function, so the loop doesn't branch on
/// the variant. A power of ten above 1 is never a power of two, so only `AddIndicator` gets its
/// own arm
macro_rules! visit_divisor {
    ($visitor:expr, $d:expr, $divisor:ident) => {{
        let plain = $d;
        match $divisor::new(plain) {
            Some($divisor::AddIndicator(d)) => $visitor.visit(
                #[inline(always)]
                move |n| d.wrapping_div_rem(n),
            ),
            // A cast never gets here. This arm keeps the result correct for other divisors,
            // and for a variant that arrow-buffer may add later
            _ => $visitor.visit(move |n| n.div_rem_wrapping(plain)),
        }
    }};
}

/// Implements [`ScalarDivRem`] for `$t` with `$divisor`, and with `narrow`, divides an array in
/// `$narrow` with `$narrow_divisor` when it fits. `$as_narrow` converts a value of `$t` that fits,
/// and `$from_narrow` converts back
macro_rules! impl_scalar_div_rem {
    ($t:ty, $divisor:ident) => {
        impl ScalarDivRem for $t {
            fn visit_div_rem<V: DivRemVisitor<Self>>(
                divisor: Self,
                _values: &[Self],
                visitor: V,
            ) -> V::Output {
                visit_divisor!(visitor, divisor, $divisor)
            }
        }
    };
    (
        $t:ty,
        $divisor:ident,
        narrow: $narrow_divisor:ident($narrow:ty),
        $as_narrow:expr,
        $from_narrow:expr
    ) => {
        impl ScalarDivRem for $t {
            fn visit_div_rem<V: DivRemVisitor<Self>>(
                divisor: Self,
                values: &[Self],
                visitor: V,
            ) -> V::Output {
                let max = $from_narrow(<$narrow>::MAX);
                // Divides in `$narrow` if the divisor and every value fit in it. The divisor must be
                // positive, because `$narrow::MIN / -1` overflows `$narrow`.
                if Self::ZERO < divisor && divisor <= max {
                    // `v ^ (v >> sign)` is `v`, or `-v - 1` if `v` is negative (-128 gives 127), so
                    // it is at most `max` exactly when `v` fits in `$narrow`. The same holds for the
                    // OR of all of them, because `max` is one less than a power of two. Null slots
                    // are included to avoid reading the null buffer. A large value in one only
                    // selects the wider divisor.
                    let sign = (size_of::<$t>() * 8 - 1) as u8;
                    let magnitude = values
                        .iter()
                        .fold(Self::ZERO, |acc, &v| acc | (v ^ (v >> sign)));
                    if magnitude <= max {
                        // The checks above make `$as_narrow` exact
                        let narrow = $narrow_divisor::new($as_narrow(divisor));
                        // Any other variant takes the wider divisor, so that only
                        // `visit_divisor!` compiles a fallback
                        if let Some($narrow_divisor::AddIndicator(d)) = narrow {
                            return visitor.visit(
                                #[inline(always)]
                                move |n| {
                                    let (q, r) = d.wrapping_div_rem($as_narrow(n));
                                    ($from_narrow(q), $from_narrow(r))
                                },
                            );
                        }
                    }
                }
                visit_divisor!(visitor, divisor, $divisor)
            }
        }
    };
}

impl_scalar_div_rem!(i32, DivisorI32);
impl_scalar_div_rem!(i64, DivisorI64);
impl_scalar_div_rem!(
    i128,
    DivisorI128,
    narrow: DivisorI64(i64),
    |v: i128| v as i64,
    <i128 as From<i64>>::from
);
impl_scalar_div_rem!(
    i256,
    DivisorI256,
    narrow: DivisorI128(i128),
    i256::as_i128,
    i256::from_i128
);

/// The bit operations that [`round_half_away`] needs, which every decimal native type has
pub(crate) trait SignBits:
    ArrowNativeTypeOp + Shr<u8, Output = Self> + BitXor<Output = Self>
{
}

impl<T> SignBits for T where T: ArrowNativeTypeOp + Shr<u8, Output = T> + BitXor<Output = T> {}

/// -1 if `v` is negative, otherwise 0
#[inline]
fn sign_mask<T: SignBits>(v: T) -> T {
    // Below 256, so it fits the `u8` that `i256` shifts by
    v >> (size_of::<T>() * 8 - 1) as u8
}

/// Rounds `q`, the quotient of a division by a positive divisor truncated toward zero, half away
/// from zero, given the remainder `r` and `max_down`, which is `(divisor - 1) / 2`, the largest
/// `|r|` that rounds toward zero.
///
/// Whether a value rounds depends on the data, so this uses only arithmetic and bit operations.
/// An `if` on the sign of the dividend compiles to a branch on each value for `i128` on x86_64.
/// `r` has the sign of the dividend or is 0, so with `s = sign_mask(r)`, `(r ^ s) - s` is `|r|`,
/// and `m = sign_mask(max_down - |r|)` is -1 when `|r|` is above `max_down` and 0 otherwise.
/// `(m ^ s) - s` gives `m` the sign of `-r`, so subtracting it steps away from zero. Neither the
/// step nor `|r|`, which is below the divisor, can overflow
#[inline]
fn round_half_away<T: SignBits>(q: T, r: T, max_down: T) -> T {
    let s = sign_mask(r);
    let abs_r = (r ^ s).sub_wrapping(s);
    let m = sign_mask(max_down.sub_wrapping(abs_r));
    q.sub_wrapping((m ^ s).sub_wrapping(s))
}

/// Construct closures to upscale decimals from `(input_precision, input_scale)` to
/// `(output_precision, output_scale)`.
///
/// Returns `(f_fallible, f_infallible)` where:
/// * `f_fallible` yields `None` when the requested cast would overflow
/// * `f_infallible` is present only when every input is guaranteed to succeed; otherwise it is `None`
///   and callers must fall back to `f_fallible`
///
/// Returns `None` if the required scale increase `delta_scale = output_scale - input_scale`
/// exceeds the supported precomputed precision table `O::MAX_FOR_EACH_PRECISION`.
/// In that case, non-zero values overflow the output scale while zero values remain representable.
#[expect(clippy::type_complexity)]
fn make_upscaler<I: DecimalType, O: DecimalType>(
    input_precision: u8,
    input_scale: i8,
    output_precision: u8,
    output_scale: i8,
) -> Option<(
    impl Fn(I::Native) -> Option<O::Native>,
    Option<impl Fn(I::Native) -> O::Native>,
)>
where
    I::Native: DecimalCast + ArrowNativeTypeOp,
    O::Native: DecimalCast + ArrowNativeTypeOp,
{
    let delta_scale = output_scale as i16 - input_scale as i16;

    // O::MAX_FOR_EACH_PRECISION[k] stores 10^k - 1 (e.g., 9, 99, 999, ...).
    // Adding 1 yields exactly 10^k without computing a power at runtime.
    // Using the precomputed table avoids pow(10, k) and its checked/overflow
    // handling, which is faster and simpler for scaling by 10^delta_scale.
    let max = O::MAX_FOR_EACH_PRECISION.get(delta_scale as usize)?;
    let mul = max.add_wrapping(O::Native::ONE);
    let f_fallible = move |x| O::Native::from_decimal(x)?.mul_checked_opt(mul);

    // if the gain in precision (digits) is greater than the multiplication due to scaling
    // every number will fit into the output type
    // Example: If we are starting with any number of precision 5 [xxxxx],
    // then an increase of scale by 3 will have the following effect on the representation:
    // [xxxxx] -> [xxxxx000], so for the cast to be infallible, the output type
    // needs to provide at least 8 digits precision
    // Narrowing the physical type must ignore null payloads and check
    // conversions rather than inferring that they fit from precision alone.
    let is_infallible_cast = I::MAX_PRECISION <= O::MAX_PRECISION
        && (input_precision as i16) + delta_scale <= (output_precision as i16);
    let f_infallible = is_infallible_cast
        .then_some(move |x| O::Native::from_decimal(x).unwrap().mul_wrapping(mul));
    Some((f_fallible, f_infallible))
}

/// Returns the divisor `10^(input_scale - output_scale)` of a downscale.
///
/// Returns `None` if the required scale reduction `delta_scale = input_scale - output_scale`
/// exceeds the supported precomputed precision table `I::MAX_FOR_EACH_PRECISION`.
/// In this scenario, any value would round to zero (e.g., dividing by 10^k where k exceeds the
/// available precision). Callers should therefore produce zero values (preserving nulls) rather
/// than returning an error.
fn downscale_divisor<I: DecimalType>(input_scale: i8, output_scale: i8) -> Option<I::Native>
where
    I::Native: ArrowNativeTypeOp,
{
    let delta_scale = input_scale as i16 - output_scale as i16;

    // delta_scale is guaranteed to be > 0, but may also be larger than I::MAX_PRECISION. If so, the
    // scale change divides out more digits than the input has precision and the result of the cast
    // is always zero. For example, if we try to apply delta_scale=10 a decimal32 value, the largest
    // possible result is 999999999/10000000000 = 0.0999999999, which rounds to zero. Smaller values
    // (e.g. 1/10000000000) or larger delta_scale (e.g. 999999999/10000000000000) produce even
    // smaller results, which also round to zero. In that case, just return an array of zeros.
    let max = I::MAX_FOR_EACH_PRECISION.get(delta_scale as usize)?;
    Some(max.add_wrapping(I::Native::ONE))
}

/// Construct closures to downscale decimals from `(input_precision, input_scale)` to
/// `(output_precision, output_scale)`, with `div_round`, which divides by the divisor from
/// [`downscale_divisor`] and rounds half away from zero.
///
/// Returns `(f_fallible, f_infallible)` where:
/// * `f_fallible` yields `None` when the requested cast would overflow
/// * `f_infallible` is present only when every input is guaranteed to succeed; otherwise it is `None`
///   and callers must fall back to `f_fallible`
#[expect(clippy::type_complexity)]
fn make_downscaler<I: DecimalType, O: DecimalType>(
    input_precision: u8,
    input_scale: i8,
    output_precision: u8,
    output_scale: i8,
    div_round: impl Fn(I::Native) -> I::Native + Copy,
) -> (
    impl Fn(I::Native) -> Option<O::Native> + Copy,
    Option<impl Fn(I::Native) -> O::Native>,
)
where
    I::Native: DecimalCast + ArrowNativeTypeOp,
    O::Native: DecimalCast + ArrowNativeTypeOp,
{
    let delta_scale = input_scale as i16 - output_scale as i16;
    let f_fallible = move |x: I::Native| O::Native::from_decimal(div_round(x));

    // if the reduction of the input number through scaling (dividing) is greater
    // than a possible precision loss (plus potential increase via rounding)
    // every input number will fit into the output type
    // Example: If we are starting with any number of precision 5 [xxxxx],
    // then and decrease the scale by 3 will have the following effect on the representation:
    // [xxxxx] -> [xx] (+ 1 possibly, due to rounding).
    // The rounding may add a digit, so the cast to be infallible,
    // the output type needs to have at least 3 digits of precision.
    // e.g. Decimal(5, 3) 99.999 to Decimal(3, 0) will result in 100:
    // [99999] -> [99] + 1 = [100], a cast to Decimal(2, 0) would not be possible
    // Narrowing the physical type must ignore null payloads and check
    // conversions rather than inferring that they fit from precision alone.
    let is_infallible_cast = I::MAX_PRECISION <= O::MAX_PRECISION
        && (input_precision as i16) - delta_scale < (output_precision as i16);
    let f_infallible = is_infallible_cast.then_some(move |x| f_fallible(x).unwrap());
    (f_fallible, f_infallible)
}

/// Apply the rescaler function to the value.
/// If the rescaler is infallible, use the infallible function.
/// Otherwise, use the fallible function and validate the precision.
fn apply_rescaler<I: DecimalType, O: DecimalType>(
    value: I::Native,
    output_precision: u8,
    f: impl Fn(I::Native) -> Option<O::Native>,
    f_infallible: Option<impl Fn(I::Native) -> O::Native>,
) -> Option<O::Native>
where
    I::Native: DecimalCast,
    O::Native: DecimalCast,
{
    if let Some(f_infallible) = f_infallible {
        Some(f_infallible(value))
    } else {
        f(value).filter(|v| O::is_valid_decimal_precision(*v, output_precision))
    }
}

/// Rescales a decimal value from `(input_precision, input_scale)` to
/// `(output_precision, output_scale)` and returns the converted number when it fits
/// within the output precision.
///
/// The function first validates that the requested precision and scale are supported for
/// both the source and destination decimal types. It then either upscales (multiplying
/// by an appropriate power of ten) or downscales (dividing with rounding) the input value.
/// When the scaling factor exceeds the precision table of the destination type, zero remains
/// representable while non-zero values overflow for upscaling, or rounded to zero for downscaling
/// (as any possible result would be zero at the requested scale).
///
/// This mirrors the column-oriented helpers of decimal casting but operates on a single value
/// (row-level) instead of an entire array.
///
/// Returns `None` if the value cannot be represented with the requested precision.
pub fn rescale_decimal<I: DecimalType, O: DecimalType>(
    value: I::Native,
    input_precision: u8,
    input_scale: i8,
    output_precision: u8,
    output_scale: i8,
) -> Option<O::Native>
where
    I::Native: DecimalCast + ArrowNativeTypeOp,
    O::Native: DecimalCast + ArrowNativeTypeOp,
{
    validate_decimal_precision_and_scale::<I>(input_precision, input_scale).ok()?;
    validate_decimal_precision_and_scale::<O>(output_precision, output_scale).ok()?;

    if input_scale <= output_scale {
        if let Some((f, f_infallible)) =
            make_upscaler::<I, O>(input_precision, input_scale, output_precision, output_scale)
        {
            apply_rescaler::<I, O>(value, output_precision, f, f_infallible)
        } else {
            // Scale increase exceeds supported precision table; zero remains representable, non-zero overflows
            (value == I::Native::ZERO).then_some(O::Native::ZERO)
        }
    } else {
        let Some(div) = downscale_divisor::<I>(input_scale, output_scale) else {
            // Scale reduction exceeds supported precision; result mathematically rounds to zero
            return Some(O::Native::ZERO);
        };
        let half = div.div_wrapping(I::Native::ONE.add_wrapping(I::Native::ONE));
        let half_neg = half.neg_wrapping();
        // This divides one value, so a precomputed divisor wouldn't pay off. The bounds of this
        // function don't give `round_half_away` the bit operations it needs
        let div_round = move |x: I::Native| {
            // div is >= 10 and so this cannot overflow
            let (d, r) = x.div_rem_wrapping(div);
            if x >= I::Native::ZERO {
                std::hint::select_unpredictable(r >= half, d.add_wrapping(I::Native::ONE), d)
            } else {
                std::hint::select_unpredictable(r <= half_neg, d.sub_wrapping(I::Native::ONE), d)
            }
        };
        let (f, f_infallible) = make_downscaler::<I, O>(
            input_precision,
            input_scale,
            output_precision,
            output_scale,
            div_round,
        );
        apply_rescaler::<I, O>(value, output_precision, f, f_infallible)
    }
}

fn cast_decimal_to_decimal_error<I, O>(
    output_precision: u8,
    output_scale: i8,
) -> impl Fn(<I as ArrowPrimitiveType>::Native) -> ArrowError
where
    I: DecimalType,
    O: DecimalType,
    I::Native: DecimalCast + ArrowNativeTypeOp,
    O::Native: DecimalCast + ArrowNativeTypeOp,
{
    move |x: I::Native| {
        ArrowError::CastError(format!(
            "Cannot cast to {}({}, {}). Overflowing on {:?}",
            O::PREFIX,
            output_precision,
            output_scale,
            x
        ))
    }
}

fn apply_decimal_cast<I: DecimalType, O: DecimalType>(
    array: &PrimitiveArray<I>,
    output_precision: u8,
    output_scale: i8,
    f_fallible: impl Fn(I::Native) -> Option<O::Native>,
    f_infallible: Option<impl Fn(I::Native) -> O::Native>,
    cast_options: &CastOptions,
) -> Result<PrimitiveArray<O>, ArrowError>
where
    I::Native: DecimalCast + ArrowNativeTypeOp,
    O::Native: DecimalCast + ArrowNativeTypeOp,
{
    let array = if let Some(f_infallible) = f_infallible {
        array.unary(f_infallible)
    } else if cast_options.safe {
        array.unary_opt(|x| {
            f_fallible(x).filter(|v| O::is_valid_decimal_precision(*v, output_precision))
        })
    } else {
        let error = cast_decimal_to_decimal_error::<I, O>(output_precision, output_scale);
        array.try_unary(|x| {
            let v = f_fallible(x).ok_or_else(|| error(x))?;
            O::validate_decimal_precision(v, output_precision, output_scale).map(|()| v)
        })?
    };
    Ok(array)
}

fn convert_to_smaller_scale_decimal<I, O>(
    array: &PrimitiveArray<I>,
    input_precision: u8,
    input_scale: i8,
    output_precision: u8,
    output_scale: i8,
    cast_options: &CastOptions,
) -> Result<PrimitiveArray<O>, ArrowError>
where
    I: DecimalType,
    O: DecimalType,
    I::Native: DecimalCast + ScalarDivRem + SignBits,
    O::Native: DecimalCast + ArrowNativeTypeOp,
{
    let Some(div) = downscale_divisor::<I>(input_scale, output_scale) else {
        // Scale reduction exceeds supported precision; result mathematically rounds to zero
        let zeros = vec![O::Native::ZERO; array.len()];
        return Ok(PrimitiveArray::new(zeros.into(), array.nulls().cloned()));
    };
    let downscale = Downscale::<I, O> {
        array,
        input_precision,
        input_scale,
        output_precision,
        output_scale,
        max_down: div
            .sub_wrapping(I::Native::ONE)
            .div_wrapping(I::Native::ONE.add_wrapping(I::Native::ONE)),
        cast_options,
        output: PhantomData,
    };
    I::Native::visit_div_rem(div, array.values(), downscale)
}

/// Downscales an array as [`convert_to_smaller_scale_decimal`] does, once it has the function that
/// divides by the divisor
struct Downscale<'a, I: DecimalType, O> {
    array: &'a PrimitiveArray<I>,
    input_precision: u8,
    input_scale: i8,
    output_precision: u8,
    output_scale: i8,
    max_down: I::Native,
    cast_options: &'a CastOptions<'a>,
    output: PhantomData<O>,
}

impl<I: DecimalType, O: DecimalType> DivRemVisitor<I::Native> for Downscale<'_, I, O>
where
    I::Native: DecimalCast + SignBits,
    O::Native: DecimalCast + ArrowNativeTypeOp,
{
    type Output = Result<PrimitiveArray<O>, ArrowError>;

    fn visit(self, div_rem: impl Fn(I::Native) -> (I::Native, I::Native) + Copy) -> Self::Output {
        let max_down = self.max_down;
        let (f_fallible, f_infallible) = make_downscaler::<I, O>(
            self.input_precision,
            self.input_scale,
            self.output_precision,
            self.output_scale,
            // Without the attribute, LLVM keeps the `i256` division out of line in the `unary`
            // loop. The `unary_opt` and `try_unary` loops still call a closure for each `i256`
            // value, which no attribute here removes
            #[inline(always)]
            move |x| {
                let (q, r) = div_rem(x);
                round_half_away(q, r, max_down)
            },
        );
        apply_decimal_cast(
            self.array,
            self.output_precision,
            self.output_scale,
            f_fallible,
            f_infallible,
            self.cast_options,
        )
    }
}

fn convert_to_bigger_or_equal_scale_decimal<I, O>(
    array: &PrimitiveArray<I>,
    input_precision: u8,
    input_scale: i8,
    output_precision: u8,
    output_scale: i8,
    cast_options: &CastOptions,
) -> Result<PrimitiveArray<O>, ArrowError>
where
    I: DecimalType,
    O: DecimalType,
    I::Native: DecimalCast + ArrowNativeTypeOp,
    O::Native: DecimalCast + ArrowNativeTypeOp,
{
    if let Some((f, f_infallible)) =
        make_upscaler::<I, O>(input_precision, input_scale, output_precision, output_scale)
    {
        apply_decimal_cast(
            array,
            output_precision,
            output_scale,
            f,
            f_infallible,
            cast_options,
        )
    } else {
        // Scale increase exceeds supported precision table; non-zero values overflow
        // while zero remains representable.
        let f_fallible = move |x| (x == I::Native::ZERO).then_some(O::Native::ZERO);
        apply_decimal_cast(
            array,
            output_precision,
            output_scale,
            f_fallible,
            None::<fn(I::Native) -> O::Native>,
            cast_options,
        )
    }
}

// Only support one type of decimal cast operations
pub(crate) fn cast_decimal_to_decimal_same_type<T>(
    array: &PrimitiveArray<T>,
    input_precision: u8,
    input_scale: i8,
    output_precision: u8,
    output_scale: i8,
    cast_options: &CastOptions,
) -> Result<ArrayRef, ArrowError>
where
    T: DecimalType,
    T::Native: DecimalCast + ScalarDivRem + SignBits,
{
    let array: PrimitiveArray<T> =
        if input_scale == output_scale && input_precision <= output_precision {
            array.clone()
        } else if input_scale <= output_scale {
            convert_to_bigger_or_equal_scale_decimal::<T, T>(
                array,
                input_precision,
                input_scale,
                output_precision,
                output_scale,
                cast_options,
            )?
        } else {
            // input_scale > output_scale
            convert_to_smaller_scale_decimal::<T, T>(
                array,
                input_precision,
                input_scale,
                output_precision,
                output_scale,
                cast_options,
            )?
        };

    Ok(Arc::new(array.with_precision_and_scale(
        output_precision,
        output_scale,
    )?))
}

// Support two different types of decimal cast operations
pub(crate) fn cast_decimal_to_decimal<I, O>(
    array: &PrimitiveArray<I>,
    input_precision: u8,
    input_scale: i8,
    output_precision: u8,
    output_scale: i8,
    cast_options: &CastOptions,
) -> Result<ArrayRef, ArrowError>
where
    I: DecimalType,
    O: DecimalType,
    I::Native: DecimalCast + ScalarDivRem + SignBits,
    O::Native: DecimalCast + ArrowNativeTypeOp,
{
    let array: PrimitiveArray<O> = if input_scale > output_scale {
        convert_to_smaller_scale_decimal::<I, O>(
            array,
            input_precision,
            input_scale,
            output_precision,
            output_scale,
            cast_options,
        )?
    } else {
        convert_to_bigger_or_equal_scale_decimal::<I, O>(
            array,
            input_precision,
            input_scale,
            output_precision,
            output_scale,
            cast_options,
        )?
    };

    Ok(Arc::new(array.with_precision_and_scale(
        output_precision,
        output_scale,
    )?))
}

/// Parses the given string as a decimal with the given scale, returning the
/// unscaled representation in the decimal type's native integer (e.g. `i32`
/// for `Decimal32Type`, `i256` for `Decimal256Type`).
///
/// Returns an error if the input is not a valid decimal string, or if the
/// scaled and rounded value does not fit the maximum precision of the decimal
/// type. The caller is responsible for validating the result against any
/// smaller target precision.
#[deprecated(
    since = "60.0.0",
    note = "Use `arrow_cast::parse::parse_decimal` instead"
)]
pub fn parse_string_to_decimal_native<T: DecimalType>(
    value_str: &str,
    scale: usize,
) -> Result<T::Native, ArrowError> {
    let overflow = || {
        ArrowError::InvalidArgumentError(format!(
            "Cannot convert {value_str} to {}: Overflow",
            T::PREFIX
        ))
    };
    let scale = i8::try_from(scale).map_err(|_| overflow())?;
    parse_decimal_checked::<T>(value_str, T::MAX_PRECISION, scale).map_err(|e| match e {
        DecimalParseError::InvalidFormat => {
            ArrowError::InvalidArgumentError(format!("Invalid decimal format: {value_str:?}"))
        }
        DecimalParseError::Overflow => overflow(),
    })
}

pub(crate) fn generic_string_to_decimal_cast<'a, T, S>(
    from: &'a S,
    precision: u8,
    scale: i8,
    cast_options: &CastOptions,
) -> Result<PrimitiveArray<T>, ArrowError>
where
    T: DecimalType,
    &'a S: StringArrayType<'a>,
{
    if cast_options.safe {
        let iter = from
            .iter()
            .map(|v| parse_decimal_checked::<T>(v?, precision, scale).ok());
        // Benefit:
        //     15-19% faster than appending to a PrimitiveBuilder (measured
        //     with the cast_kernels string-to-decimal benchmarks)
        // Soundness:
        //     The iterator is trustedLen because it comes from a `StringArray`.
        Ok(unsafe {
            PrimitiveArray::<T>::from_trusted_len_iter(iter)
                .with_precision_and_scale(precision, scale)?
        })
    } else {
        let mut builder = PrimitiveBuilder::<T>::with_capacity(from.len());
        for v in from.iter() {
            match v {
                Some(v) => {
                    let v = parse_decimal_checked::<T>(v, precision, scale).map_err(|e| {
                        let reason = match e {
                            DecimalParseError::InvalidFormat => "invalid decimal format",
                            DecimalParseError::Overflow => "value does not fit",
                        };
                        ArrowError::CastError(format!(
                            "Cannot cast string '{v}' to value of {}({precision}, {scale}) type: {reason}",
                            T::PREFIX,
                        ))
                    })?;
                    builder.append_value(v);
                }
                None => builder.append_null(),
            }
        }
        builder.finish().with_precision_and_scale(precision, scale)
    }
}

pub(crate) fn string_to_decimal_cast<T: DecimalType, Offset: OffsetSizeTrait>(
    from: &GenericStringArray<Offset>,
    precision: u8,
    scale: i8,
    cast_options: &CastOptions,
) -> Result<PrimitiveArray<T>, ArrowError> {
    generic_string_to_decimal_cast::<T, GenericStringArray<Offset>>(
        from,
        precision,
        scale,
        cast_options,
    )
}

pub(crate) fn string_view_to_decimal_cast<T: DecimalType>(
    from: &StringViewArray,
    precision: u8,
    scale: i8,
    cast_options: &CastOptions,
) -> Result<PrimitiveArray<T>, ArrowError> {
    generic_string_to_decimal_cast::<T, StringViewArray>(from, precision, scale, cast_options)
}

/// Cast Utf8 to decimal
pub(crate) fn cast_string_to_decimal<T: DecimalType, Offset: OffsetSizeTrait>(
    from: &dyn Array,
    precision: u8,
    scale: i8,
    cast_options: &CastOptions,
) -> Result<ArrayRef, ArrowError> {
    validate_decimal_precision_and_scale::<T>(precision, scale)?;

    let result = match from.data_type() {
        DataType::Utf8View => string_view_to_decimal_cast::<T>(
            from.as_any().downcast_ref::<StringViewArray>().unwrap(),
            precision,
            scale,
            cast_options,
        )?,
        DataType::Utf8 | DataType::LargeUtf8 => string_to_decimal_cast::<T, Offset>(
            from.as_any()
                .downcast_ref::<GenericStringArray<Offset>>()
                .unwrap(),
            precision,
            scale,
            cast_options,
        )?,
        _ => unreachable!(
            "cast_to_decimal only calls cast_string_to_decimal for Utf8, LargeUtf8, or Utf8View"
        ),
    };

    Ok(Arc::new(result))
}

pub(crate) fn cast_floating_point_to_decimal<T: ArrowPrimitiveType, D>(
    array: &PrimitiveArray<T>,
    precision: u8,
    scale: i8,
    cast_options: &CastOptions,
) -> Result<ArrayRef, ArrowError>
where
    <T as ArrowPrimitiveType>::Native: AsPrimitive<f64>,
    D: DecimalType + ArrowPrimitiveType,
    <D as ArrowPrimitiveType>::Native: DecimalCast,
{
    validate_decimal_precision_and_scale::<D>(precision, scale)?;
    let mul = 10_f64.powi(scale as i32);

    if cast_options.safe {
        array
            .unary_opt::<_, D>(|v| float_to_decimal_checked::<D>(v.as_(), mul, precision).ok())
            .with_precision_and_scale(precision, scale)
            .map(|a| Arc::new(a) as ArrayRef)
    } else {
        array
            .try_unary::<_, D, _>(|v| {
                float_to_decimal_checked::<D>(v.as_(), mul, precision)
                    .map_err(|e| e.into_arrow_error(v, precision, scale))
            })?
            .with_precision_and_scale(precision, scale)
            .map(|a| Arc::new(a) as ArrayRef)
    }
}

/// Converts a floating point value to the unscaled integer representation of a decimal.
///
/// Scales the input by `10^scale` and rounds half away from zero. Returns an error
/// if the precision or scale is invalid, or the result does not fit the native
/// type or the requested precision. Non-finite inputs are rejected.
/// Use [`float_to_decimal_opt`] when the reason for failure is not needed.
///
/// ```
/// use arrow_array::types::Decimal32Type;
/// use arrow_cast::cast::float_to_decimal;
///
/// assert_eq!(float_to_decimal::<Decimal32Type>(12.345, 5, 2).unwrap(), 1235);
/// assert!(float_to_decimal::<Decimal32Type>(12345.678, 5, 2).is_err());
/// ```
#[inline]
pub fn float_to_decimal<D>(input: f64, precision: u8, scale: i8) -> Result<D::Native, ArrowError>
where
    D: DecimalType,
    D::Native: DecimalCast,
{
    validate_decimal_precision_and_scale::<D>(precision, scale)?;
    float_to_decimal_checked::<D>(input, 10_f64.powi(scale as i32), precision)
        .map_err(|e| e.into_arrow_error(input, precision, scale))
}

/// Like [`float_to_decimal`], but returns `None` on failure.
/// With valid precision and scale, conversion failures do not allocate an error message.
///
/// ```
/// use arrow_array::types::Decimal32Type;
/// use arrow_cast::cast::float_to_decimal_opt;
///
/// assert_eq!(float_to_decimal_opt::<Decimal32Type>(12.345, 5, 2), Some(1235));
/// assert_eq!(float_to_decimal_opt::<Decimal32Type>(12345.678, 5, 2), None);
/// ```
pub fn float_to_decimal_opt<D>(input: f64, precision: u8, scale: i8) -> Option<D::Native>
where
    D: DecimalType,
    D::Native: DecimalCast,
{
    validate_decimal_precision_and_scale::<D>(precision, scale).ok()?;
    float_to_decimal_checked::<D>(input, 10_f64.powi(scale as i32), precision).ok()
}

// Keep failure reporting allocation-free for scalar Option and safe array casts.
enum FloatToDecimalError<D: DecimalType> {
    NativeOverflow,
    PrecisionOverflow(D::Native),
}

impl<D: DecimalType> FloatToDecimalError<D> {
    fn into_arrow_error(self, input: impl std::fmt::Debug, precision: u8, scale: i8) -> ArrowError {
        match self {
            Self::NativeOverflow => ArrowError::CastError(format!(
                "Cannot cast to {}({}, {}). Overflowing on {:?}",
                D::PREFIX,
                precision,
                scale,
                input
            )),
            Self::PrecisionOverflow(value) => {
                D::validate_decimal_precision(value, precision, scale).unwrap_err()
            }
        }
    }
}

// `mul` is precomputed once for array casts. Precision must already be validated.
#[inline]
fn float_to_decimal_checked<D>(
    input: f64,
    mul: f64,
    precision: u8,
) -> Result<D::Native, FloatToDecimalError<D>>
where
    D: DecimalType,
    D::Native: DecimalCast,
{
    let value =
        D::Native::from_f64((mul * input).round()).ok_or(FloatToDecimalError::NativeOverflow)?;
    if D::is_valid_decimal_precision(value, precision) {
        Ok(value)
    } else {
        Err(FloatToDecimalError::PrecisionOverflow(value))
    }
}

/// Cast a single floating point value to a decimal native with the given multiple.
/// Returns `None` if the scaled and rounded value does not fit the native integer
/// type. The caller must separately validate the decimal precision.
#[deprecated(since = "60.0.0", note = "Use `float_to_decimal` instead")]
#[inline(always)]
pub fn single_float_to_decimal<D>(input: f64, mul: f64) -> Option<D::Native>
where
    D: DecimalType + ArrowPrimitiveType,
    <D as ArrowPrimitiveType>::Native: DecimalCast,
{
    D::Native::from_f64((mul * input).round())
}

pub(crate) fn cast_decimal_to_integer<D, T>(
    array: &dyn Array,
    scale: i8,
    cast_options: &CastOptions,
) -> Result<ArrayRef, ArrowError>
where
    T: ArrowPrimitiveType,
    <T as ArrowPrimitiveType>::Native: NumCast,
    D: DecimalType + ArrowPrimitiveType,
    <D as ArrowPrimitiveType>::Native: ToPrimitive + ScalarDivRem,
{
    let array = array.as_primitive::<D>();

    let div: D::Native = D::Native::usize_as(10)
        .pow_checked(scale.unsigned_abs() as u32)
        .map_err(|_| {
            ArrowError::CastError(format!(
                "Cannot cast to {:?}. The scale {} causes overflow.",
                D::PREFIX,
                scale,
            ))
        })?;

    if scale < 0 {
        let mut value_builder = PrimitiveBuilder::<T>::with_capacity(array.len());
        match cast_options.safe {
            true => {
                for i in 0..array.len() {
                    if array.is_null(i) {
                        value_builder.append_null();
                    } else {
                        let v = array
                            .value(i)
                            .mul_checked(div)
                            .ok()
                            .and_then(<T::Native as NumCast>::from::<D::Native>);
                        value_builder.append_option(v);
                    }
                }
            }
            false => {
                for i in 0..array.len() {
                    if array.is_null(i) {
                        value_builder.append_null();
                    } else {
                        let v = array.value(i).mul_checked(div)?;

                        let value =
                            <T::Native as NumCast>::from::<D::Native>(v).ok_or_else(|| {
                                ArrowError::CastError(format!(
                                    "value of {:?} is out of range {}",
                                    v,
                                    T::DATA_TYPE
                                ))
                            })?;

                        value_builder.append_value(value);
                    }
                }
            }
        }
        Ok(Arc::new(value_builder.finish()))
    } else {
        let to_integer = ToInteger::<D, T> {
            array,
            cast_options,
            output: PhantomData,
        };
        let array = if scale == 0 {
            to_integer.visit(|v| (v, D::Native::ZERO))
        } else {
            D::Native::visit_div_rem(div, array.values(), to_integer)
        };
        Ok(Arc::new(array?))
    }
}

/// Divides each decimal in `array` by a power of ten, using the `div_rem` passed to `visit`, and
/// casts the quotient to the integer type `T`.
///
/// This is a struct because a closure can't be generic over the type of `div_rem`.
struct ToInteger<'a, D: DecimalType, T> {
    array: &'a PrimitiveArray<D>,
    cast_options: &'a CastOptions<'a>,
    output: PhantomData<T>,
}

impl<D: DecimalType, T: ArrowPrimitiveType> DivRemVisitor<D::Native> for ToInteger<'_, D, T>
where
    D::Native: ToPrimitive,
    T::Native: NumCast,
{
    type Output = Result<PrimitiveArray<T>, ArrowError>;

    fn visit(self, div_rem: impl Fn(D::Native) -> (D::Native, D::Native) + Copy) -> Self::Output {
        if self.cast_options.safe {
            return Ok(self
                .array
                .unary_opt(|v| <T::Native as NumCast>::from(div_rem(v).0)));
        }
        self.array.try_unary(|v| {
            let v = div_rem(v).0;
            <T::Native as NumCast>::from(v).ok_or_else(|| {
                ArrowError::CastError(format!("value of {:?} is out of range {}", v, T::DATA_TYPE))
            })
        })
    }
}

/// Convert an integer to a decimal native value without wrapping.
///
/// `AsPrimitive` / `as` silently truncates when the source is wider than `M`
/// (for example `5_000_000_000i64 as i32`). All integer sources fit in `i128`
/// losslessly, which [`DecimalCast`] then converts to the decimal native type
/// with a range check. For types that always fit (e.g. `i64` to `Decimal128`) this
/// should get optimized to being equivalent to `i64 as i128`.
fn integer_to_decimal_native<I, M>(value: I) -> Option<M>
where
    I: Into<i128>,
    M: DecimalCast,
{
    M::from_decimal(value.into())
}

/// Returns true if every value of `array` has at most `digits` decimal digits.
///
/// If the source type cannot hold that many digits, every value fits;
/// otherwise the data is scanned, including null slots, since `unary`
/// converts those as well.
fn integers_fit_digits<T>(array: &PrimitiveArray<T>, digits: u32) -> bool
where
    T: ArrowPrimitiveType,
    T::Native: ArrowNativeTypeOp,
{
    let Ok(bound) = T::Native::usize_as(10).pow_checked(digits) else {
        // The type's maximum is below the bound, and its minimum, one larger
        // in magnitude, is a power of two that no power of ten can equal.
        return true;
    };
    let hi = bound.sub_wrapping(T::Native::ONE);
    // Unsigned types have no negative values to bound.
    let lo = T::Native::ZERO.sub_checked(hi).unwrap_or(T::Native::ZERO);

    // The scan works in chunks, so an array that does not fit is rejected after
    // its first failing chunk. Each chunk is checked without branching, so it
    // vectorizes.
    array
        .values()
        .chunks(64)
        .all(|chunk| chunk.iter().fold(true, |ok, &v| ok & (v >= lo) & (v <= hi)))
}

fn cast_integer_to_decimal<
    T: ArrowPrimitiveType,
    D: DecimalType + ArrowPrimitiveType<Native = M>,
    M,
>(
    array: &PrimitiveArray<T>,
    precision: u8,
    scale: i8,
    cast_options: &CastOptions,
) -> Result<ArrayRef, ArrowError>
where
    <T as ArrowPrimitiveType>::Native: ArrowNativeTypeOp + Into<i128>,
    M: ArrowNativeTypeOp + DecimalCast,
{
    let overflow = |v: T::Native| {
        ArrowError::CastError(format!(
            "Cannot cast to {}({precision}, {scale}). Overflowing on {v:?}",
            D::PREFIX,
        ))
    };

    // An invalid precision or scale would let the bound below admit values the
    // decimal native type cannot hold, so reject it before choosing a kernel.
    validate_decimal_precision_and_scale::<D>(precision, scale)?;

    // Scan for values that don't fit in the target type before choosing a
    // kernel: in the common case that all values fit, the cast is infallible
    // and we can use the `unary` kernel, which is very fast. Empirically, the
    // cost of doing the out-of-range scan is small relative to the win from
    // using a faster kernel.
    //
    // A value fits when it has at most `precision - scale` decimal digits: a
    // nonnegative scale appends that many trailing zeros, and a negative scale
    // removes digits first. Validation guarantees the difference is not
    // negative.
    let digits = (precision as i32 - scale as i32) as u32;
    let all_fit = integers_fit_digits(array, digits);

    let array = if scale < 0 {
        // Compute the scale factor once in the source type. Scaling before the
        // checked conversion permits values that only fit the decimal native
        // type after scaling.
        //
        // scale_factor is always > 0, so div_wrapping(scale_factor) can never
        // overflow/panic
        let scale_factor = T::Native::usize_as(10)
            .pow_checked(scale.unsigned_abs() as u32)
            .ok();

        match (scale_factor, cast_options.safe) {
            (Some(scale_factor), _) if all_fit => array.unary::<_, D>(|v| {
                integer_to_decimal_native::<_, M>(v.div_wrapping(scale_factor))
                    .expect("value fits the decimal")
            }),
            (Some(scale_factor), true) => array.unary_opt::<_, D>(|v| {
                let v = integer_to_decimal_native::<_, M>(v.div_wrapping(scale_factor))?;
                (D::is_valid_decimal_precision(v, precision)).then_some(v)
            }),
            (Some(scale_factor), false) => array.try_unary::<_, D, _>(|v| {
                let v = integer_to_decimal_native::<_, M>(v.div_wrapping(scale_factor))
                    .ok_or_else(|| overflow(v))?;
                D::validate_decimal_precision(v, precision, scale).map(|()| v)
            })?,
            // A scale factor that overflows the source type is larger than all
            // source values, so integer division produces zero.
            //
            // For a well formed decimal scale, this path should never be reachable.
            (None, _) => array.unary::<_, D>(|_| M::ZERO),
        }
    } else {
        let scale_factor = M::usize_as(10)
            .pow_checked(scale.unsigned_abs() as u32)
            .map_err(|_| {
                ArrowError::CastError(format!(
                    "Cannot cast to {:?}({}, {}). The scale causes overflow.",
                    D::PREFIX,
                    precision,
                    scale,
                ))
            })?;

        if all_fit {
            array.unary::<_, D>(|v| {
                integer_to_decimal_native::<_, M>(v)
                    .expect("value fits the decimal")
                    .mul_wrapping(scale_factor)
            })
        } else if cast_options.safe {
            array.unary_opt::<_, D>(|v| {
                let v = integer_to_decimal_native::<_, M>(v)
                    .and_then(|v| v.mul_checked_opt(scale_factor))?;
                (D::is_valid_decimal_precision(v, precision)).then_some(v)
            })
        } else {
            array.try_unary::<_, D, _>(|v| {
                let v = integer_to_decimal_native::<_, M>(v)
                    .ok_or_else(|| overflow(v))
                    .and_then(|v| v.mul_checked(scale_factor))?;
                D::validate_decimal_precision(v, precision, scale).map(|()| v)
            })?
        }
    };

    Ok(Arc::new(array.with_precision_and_scale(precision, scale)?))
}

pub(crate) fn cast_from_decimal<D>(
    array: &dyn Array,
    scale: &i8,
    from_type: &DataType,
    to_type: &DataType,
    cast_options: &CastOptions,
) -> Result<ArrayRef, ArrowError>
where
    D: DecimalType + ArrowPrimitiveType,
    <D as ArrowPrimitiveType>::Native: ToPrimitive + ScalarDivRem,
{
    use DataType::*;
    // cast decimal to other type
    match to_type {
        UInt8 => cast_decimal_to_integer::<D, UInt8Type>(array, *scale, cast_options),
        UInt16 => cast_decimal_to_integer::<D, UInt16Type>(array, *scale, cast_options),
        UInt32 => cast_decimal_to_integer::<D, UInt32Type>(array, *scale, cast_options),
        UInt64 => cast_decimal_to_integer::<D, UInt64Type>(array, *scale, cast_options),
        Int8 => cast_decimal_to_integer::<D, Int8Type>(array, *scale, cast_options),
        Int16 => cast_decimal_to_integer::<D, Int16Type>(array, *scale, cast_options),
        Int32 => cast_decimal_to_integer::<D, Int32Type>(array, *scale, cast_options),
        Int64 => cast_decimal_to_integer::<D, Int64Type>(array, *scale, cast_options),
        Float16 => cast_decimal_to_f16::<D>(array, *scale),
        Float32 => cast_decimal_to_f32::<D>(array, *scale),
        Float64 => cast_decimal_to_f64::<D>(array, *scale),
        Utf8View => value_to_string_view(array, cast_options),
        Utf8 => value_to_string::<i32>(array, cast_options),
        LargeUtf8 => value_to_string::<i64>(array, cast_options),
        Null => Ok(new_null_array(to_type, array.len())),
        _ => Err(ArrowError::InvalidArgumentError(format!(
            "Casting from {from_type} to {to_type} not supported"
        ))),
    }
}

pub(crate) fn cast_to_decimal<D, M>(
    array: &dyn Array,
    precision: &u8,
    scale: &i8,
    from_type: &DataType,
    to_type: &DataType,
    cast_options: &CastOptions,
) -> Result<ArrayRef, ArrowError>
where
    D: DecimalType + ArrowPrimitiveType<Native = M>,
    M: ArrowNativeTypeOp + DecimalCast,
{
    use DataType::*;
    // cast data to decimal
    match from_type {
        UInt8 => cast_integer_to_decimal::<_, D, M>(
            array.as_primitive::<UInt8Type>(),
            *precision,
            *scale,
            cast_options,
        ),
        UInt16 => cast_integer_to_decimal::<_, D, _>(
            array.as_primitive::<UInt16Type>(),
            *precision,
            *scale,
            cast_options,
        ),
        UInt32 => cast_integer_to_decimal::<_, D, _>(
            array.as_primitive::<UInt32Type>(),
            *precision,
            *scale,
            cast_options,
        ),
        UInt64 => cast_integer_to_decimal::<_, D, _>(
            array.as_primitive::<UInt64Type>(),
            *precision,
            *scale,
            cast_options,
        ),
        Int8 => cast_integer_to_decimal::<_, D, _>(
            array.as_primitive::<Int8Type>(),
            *precision,
            *scale,
            cast_options,
        ),
        Int16 => cast_integer_to_decimal::<_, D, _>(
            array.as_primitive::<Int16Type>(),
            *precision,
            *scale,
            cast_options,
        ),
        Int32 => cast_integer_to_decimal::<_, D, _>(
            array.as_primitive::<Int32Type>(),
            *precision,
            *scale,
            cast_options,
        ),
        Int64 => cast_integer_to_decimal::<_, D, _>(
            array.as_primitive::<Int64Type>(),
            *precision,
            *scale,
            cast_options,
        ),
        Float16 => cast_floating_point_to_decimal::<_, D>(
            array.as_primitive::<Float16Type>(),
            *precision,
            *scale,
            cast_options,
        ),
        Float32 => cast_floating_point_to_decimal::<_, D>(
            array.as_primitive::<Float32Type>(),
            *precision,
            *scale,
            cast_options,
        ),
        Float64 => cast_floating_point_to_decimal::<_, D>(
            array.as_primitive::<Float64Type>(),
            *precision,
            *scale,
            cast_options,
        ),
        Utf8View | Utf8 => {
            cast_string_to_decimal::<D, i32>(array, *precision, *scale, cast_options)
        }
        LargeUtf8 => cast_string_to_decimal::<D, i64>(array, *precision, *scale, cast_options),
        Null => Ok(new_null_array(to_type, array.len())),
        _ => Err(ArrowError::InvalidArgumentError(format!(
            "Casting from {from_type} to {to_type} not supported"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_buffer::NullBuffer;

    #[test]
    fn decimal_narrowing_checks_values_and_skips_null_payloads() {
        use arrow_array::{Decimal128Array, Decimal256Array};
        use arrow_buffer::NullBuffer;

        let options = CastOptions {
            safe: false,
            ..Default::default()
        };
        for scale in [0, 2, 3] {
            let input = Decimal256Array::new(
                vec![i256::from_i128(12300), i256::MAX].into(),
                Some(NullBuffer::from(vec![true, false])),
            )
            .with_precision_and_scale(38, 2)
            .unwrap();
            let output =
                cast_with_options(&input, &DataType::Decimal128(38, scale), &options).unwrap();
            let expected = 123 * 10_i128.pow(scale as u32);
            assert_eq!(
                output.as_primitive::<Decimal128Type>(),
                &Decimal128Array::from(vec![Some(expected), None])
                    .with_precision_and_scale(38, scale)
                    .unwrap()
            );

            let input = Decimal256Array::from(vec![i256::MAX])
                .with_precision_and_scale(38, 2)
                .unwrap();
            assert!(cast_with_options(&input, &DataType::Decimal128(38, scale), &options).is_err());
        }
    }

    #[test]
    fn test_float_to_decimal() {
        fn check<D: DecimalType>()
        where
            D::Native: DecimalCast,
        {
            for (input, scale, expected) in [
                (12.345, 2, 1235),
                (-12.345, 2, -1235),
                (999.99, 2, 99999),
                (-999.99, 2, -99999),
                (99999.25, 0, 99999),
                (999992.5, -1, 99999),
                (0.0, 2, 0),
            ] {
                assert_eq!(
                    float_to_decimal_opt::<D>(input, 5, scale),
                    float_to_decimal::<D>(input, 5, scale).ok(),
                );
                assert_eq!(
                    float_to_decimal::<D>(input, 5, scale)
                        .unwrap()
                        .to_i128()
                        .unwrap(),
                    expected,
                );
            }
            for (input, scale) in [
                (12345.678, 2),
                (-12345.678, 2),
                (999.9975, 2),
                (-999.9975, 2),
                (99999.75, 0),
                (-99999.75, 0),
                (999997.5, -1),
                (-999997.5, -1),
                (f64::NAN, 0),
                (f64::INFINITY, 0),
                (f64::NEG_INFINITY, 0),
                (f64::MAX, 0),
            ] {
                assert!(float_to_decimal::<D>(input, 5, scale).is_err());
                assert!(float_to_decimal_opt::<D>(input, 5, scale).is_none());
            }
            for (precision, scale) in [(0, 0), (D::MAX_PRECISION + 1, 0), (5, 6)] {
                assert!(float_to_decimal::<D>(0.0, precision, scale).is_err());
                assert!(float_to_decimal_opt::<D>(0.0, precision, scale).is_none());
            }
        }
        check::<Decimal32Type>();
        check::<Decimal64Type>();
        check::<Decimal128Type>();
        check::<Decimal256Type>();
    }

    #[test]
    #[expect(deprecated)]
    fn test_single_float_to_decimal_preserves_native_range() {
        // Deprecation preserves acceptance of values that fit i32 but exceed
        // Decimal32's maximum precision. The new API checks that precision.
        for (input, expected) in [
            (1_000_000_000.0, 1_000_000_000),
            (-1_000_000_000.0, -1_000_000_000),
            (999_999_999.75, 1_000_000_000),
            (-999_999_999.75, -1_000_000_000),
        ] {
            assert_eq!(
                single_float_to_decimal::<Decimal32Type>(input, 1.0),
                Some(expected)
            );
            assert!(float_to_decimal::<Decimal32Type>(input, 9, 0).is_err());
        }
        assert_eq!(
            single_float_to_decimal::<Decimal32Type>(999_999_999.0, 1.0),
            Some(999_999_999),
        );
        assert_eq!(
            single_float_to_decimal::<Decimal32Type>(12.345, 100.0),
            Some(1235)
        );
        assert_eq!(
            single_float_to_decimal::<Decimal32Type>(f64::MAX, 1.0),
            None
        );
    }

    #[test]
    #[expect(deprecated)]
    fn test_parse_string_to_decimal_native() {
        assert_eq!(
            parse_string_to_decimal_native::<Decimal128Type>("123.456", 2).unwrap(),
            12346
        );
        // The value is checked against the maximum precision of the type, not
        // against any target precision
        assert_eq!(
            parse_string_to_decimal_native::<Decimal128Type>(&"9".repeat(38), 0).unwrap(),
            10_i128.pow(38) - 1
        );
        assert!(
            parse_string_to_decimal_native::<Decimal128Type>(&i128::MAX.to_string(), 0).is_err()
        );
        assert_eq!(
            parse_string_to_decimal_native::<Decimal128Type>("abc", 2)
                .unwrap_err()
                .to_string(),
            "Invalid argument error: Invalid decimal format: \"abc\""
        );
        assert_eq!(
            parse_string_to_decimal_native::<Decimal32Type>("1", 10)
                .unwrap_err()
                .to_string(),
            "Invalid argument error: Cannot convert 1 to Decimal32: Overflow"
        );
    }

    #[test]
    fn test_rescale_decimal_upscale_within_precision() {
        let result = rescale_decimal::<Decimal128Type, Decimal128Type>(
            12_345_i128, // 123.45 with scale 2
            5,
            2,
            8,
            5,
        );
        assert_eq!(result, Some(12_345_000_i128));
    }

    #[test]
    fn test_rescale_decimal_downscale_rounds_half_away_from_zero() {
        let positive = rescale_decimal::<Decimal128Type, Decimal128Type>(
            1_050_i128, // 1.050 with scale 3
            5, 3, 5, 1,
        );
        assert_eq!(positive, Some(11_i128)); // 1.1 with scale 1

        let negative = rescale_decimal::<Decimal128Type, Decimal128Type>(
            -1_050_i128, // -1.050 with scale 3
            5,
            3,
            5,
            1,
        );
        assert_eq!(negative, Some(-11_i128)); // -1.1 with scale 1
    }

    #[test]
    fn test_rescale_decimal_downscale_large_delta_returns_zero() {
        let result = rescale_decimal::<Decimal32Type, Decimal32Type>(12_345_i32, 9, 9, 9, 4);
        assert_eq!(result, Some(0_i32));
    }

    #[test]
    fn test_rescale_decimal_upscale_overflow_returns_none() {
        let result = rescale_decimal::<Decimal32Type, Decimal32Type>(9_999_i32, 4, 0, 5, 2);
        assert_eq!(result, None);
    }

    #[test]
    fn test_rescale_decimal256_extreme_scales() {
        assert_eq!(
            rescale_decimal::<Decimal256Type, Decimal256Type>(i256::ONE, 76, -76, 76, 0),
            None
        );
        assert_eq!(
            rescale_decimal::<Decimal256Type, Decimal256Type>(i256::ZERO, 76, -76, 76, 0),
            Some(i256::ZERO)
        );
        assert_eq!(
            rescale_decimal::<Decimal256Type, Decimal256Type>(i256::ONE, 76, i8::MIN, 76, 76),
            None
        );
        assert_eq!(
            rescale_decimal::<Decimal256Type, Decimal256Type>(i256::ONE, 76, 76, 76, i8::MIN),
            Some(i256::ZERO)
        );
    }

    #[test]
    fn test_rescale_decimal_invalid_input_precision_scale_returns_none() {
        let result = rescale_decimal::<Decimal128Type, Decimal128Type>(123_i128, 39, 39, 38, 38);
        assert_eq!(result, None);
    }

    #[test]
    fn test_rescale_decimal_invalid_output_precision_scale_returns_none() {
        let result = rescale_decimal::<Decimal128Type, Decimal128Type>(123_i128, 38, 38, 39, 39);
        assert_eq!(result, None);
    }

    #[test]
    fn test_rescale_decimal_upscale_large_delta() {
        // Delta scale 40 exceeds Decimal128 table (38 max precision)
        let zero = rescale_decimal::<Decimal128Type, Decimal128Type>(0_i128, 5, -2, 38, 38);
        assert_eq!(zero, Some(0_i128));

        let non_zero = rescale_decimal::<Decimal128Type, Decimal128Type>(1_i128, 5, -2, 38, 38);
        assert_eq!(non_zero, None);

        let negative = rescale_decimal::<Decimal128Type, Decimal128Type>(-1_i128, 5, -2, 38, 38);
        assert_eq!(negative, None);

        // Delta scale 19 exceeds Decimal32 table (9 max precision)
        let zero_d32 = rescale_decimal::<Decimal32Type, Decimal32Type>(0_i32, 3, -10, 9, 9);
        assert_eq!(zero_d32, Some(0_i32));

        let non_zero_d32 = rescale_decimal::<Decimal32Type, Decimal32Type>(1_i32, 3, -10, 9, 9);
        assert_eq!(non_zero_d32, None);
    }

    /// Casts `values` from `I(input_precision, input_scale)` to `O(output_precision, 0)` with
    /// `safe` true and false, and checks each result against division and rounding written out
    /// per value. It casts `values` as one array, sliced by one value at each end, with every
    /// other value null, and one value at a time, because the cast picks its division per array
    fn check_downscale<I: DecimalType, O: DecimalType>(
        values: &[I::Native],
        input_precision: u8,
        input_scale: i8,
        output_precision: u8,
    ) where
        I::Native: DecimalCast + ArrowNativeTypeOp,
        O::Native: DecimalCast + ArrowNativeTypeOp,
    {
        let delta = input_scale as usize;
        let div = I::MAX_FOR_EACH_PRECISION[delta].add_wrapping(I::Native::ONE);
        let infallible = (input_precision as usize) - delta < output_precision as usize;
        let expected = |x: I::Native| {
            let (mut q, r) = (x.div_wrapping(div), x.mod_wrapping(div));
            let abs_r = if r < I::Native::ZERO {
                r.neg_wrapping()
            } else {
                r
            };
            if abs_r >= div.sub_wrapping(abs_r) {
                q = if x < I::Native::ZERO {
                    q.sub_wrapping(I::Native::ONE)
                } else {
                    q.add_wrapping(I::Native::ONE)
                };
            }
            let q = O::Native::from_decimal(q);
            if infallible {
                q
            } else {
                q.filter(|q| O::is_valid_decimal_precision(*q, output_precision))
            }
        };
        let to_type = O::TYPE_CONSTRUCTOR(output_precision, 0);

        let check = |array: PrimitiveArray<I>| {
            let array = array
                .with_precision_and_scale(input_precision, input_scale)
                .unwrap();
            let want: Vec<_> = array.iter().map(|x| x.map(expected)).collect();
            let context = format!("{array:?} to {to_type}");
            for safe in [true, false] {
                let options = CastOptions {
                    safe,
                    ..Default::default()
                };
                let result = cast_with_options(&array, &to_type, &options);
                if !safe && want.iter().any(|w| matches!(w, Some(None))) {
                    assert!(result.is_err(), "{context}: {result:?}");
                    continue;
                }
                let result = result.unwrap();
                let got: Vec<_> = result.as_primitive::<O>().iter().collect();
                let want: Vec<_> = want.iter().map(|w| w.flatten()).collect();
                assert_eq!(got, want, "{context}, safe: {safe}");
            }
        };

        let array = PrimitiveArray::<I>::from_iter_values(values.iter().copied());
        check(array.clone());
        check(array.slice(1, array.len() - 2));
        let nulls = NullBuffer::from_iter((0..values.len()).map(|i| i % 2 == 0));
        check(PrimitiveArray::new(array.values().clone(), Some(nulls)));
        for &value in values {
            check(PrimitiveArray::from_iter_values([value]));
        }
    }

    /// Returns, for a downscale by `10^delta`, the values next to each point where the rounding
    /// or the result changes: 0, half of `10^delta`, `10^delta` itself, and the largest value
    /// of the type's maximum precision, each with both signs
    fn rounding_values<T: DecimalType>(delta: usize) -> Vec<T::Native>
    where
        T::Native: ArrowNativeTypeOp,
    {
        let one = T::Native::ONE;
        let div = T::MAX_FOR_EACH_PRECISION[delta].add_wrapping(one);
        let half = div.div_wrapping(one.add_wrapping(one));
        let max = T::MAX_FOR_EACH_PRECISION[T::MAX_PRECISION as usize];
        let positive = [
            one,
            half.sub_wrapping(one),
            half,
            half.add_wrapping(one),
            div.sub_wrapping(one),
            div,
            div.add_wrapping(one),
            max.sub_wrapping(half),
            max,
        ];
        let mut values = vec![T::Native::ZERO];
        for v in positive {
            values.extend([v, v.neg_wrapping()]);
        }
        values
    }

    /// Checks downscales of `T` by every delta into a type with room for every result, into
    /// one where rounding up the largest values overflows its precision, and into `Decimal32`.
    /// `extra` holds values at the bounds of the narrower native type that `fits` tests for,
    /// and values beyond `T`'s maximum precision. The casts are repeated on the values that
    /// `fits`, so that the array can be divided in the narrower type
    fn check_downscales<T: DecimalType>(extra: &[T::Native], fits: impl Fn(T::Native) -> bool)
    where
        T::Native: DecimalCast + ArrowNativeTypeOp,
    {
        let p = T::MAX_PRECISION;
        for delta in 1..=p {
            let scale = delta as i8;
            let mut all = rounding_values::<T>(delta as usize);
            all.extend_from_slice(extra);
            let narrow: Vec<_> = all.iter().copied().filter(|v| fits(*v)).collect();
            for values in [&all, &narrow] {
                if values.len() > 2 {
                    check_downscale::<T, T>(values, p, scale, p);
                    check_downscale::<T, T>(values, p, scale, (p - delta).max(1));
                }
            }
            check_downscale::<T, Decimal32Type>(&all, p, scale, DECIMAL32_MAX_PRECISION);
        }
    }

    /// Returns `div_rem` of every value
    struct Collect<'a, T>(&'a [T]);

    impl<T: Copy> DivRemVisitor<T> for Collect<'_, T> {
        type Output = Vec<(T, T)>;

        fn visit(self, div_rem: impl Fn(T) -> (T, T) + Copy) -> Self::Output {
            self.0.iter().map(|&n| div_rem(n)).collect()
        }
    }

    fn check_visit_div_rem<T: ScalarDivRem + ArrowNativeTypeOp>(values: &[T], divisors: &[T]) {
        for &d in divisors {
            let want: Vec<_> = values.iter().map(|n| n.div_rem_wrapping(d)).collect();
            let got = T::visit_div_rem(d, values, Collect(values));
            assert_eq!(got, want, "divisor {d:?}");
        }
    }

    /// Divisors that no cast passes: -1, whose quotient of `i64::MIN` wraps in `i64`
    /// but not in `i128`, negative divisors, and powers of two, which take the fallback arm
    #[test]
    fn test_visit_div_rem() {
        let divisors = [-1, -8, -7, 1, 7, 8, 10];
        let values = [i64::MIN, -7, 0, 7, i64::MAX];
        let (values, divisors) = (values.map(|v| v as i128), divisors.map(|v| v as i128));
        check_visit_div_rem(&values, &divisors);
        check_visit_div_rem(&values.map(i256::from_i128), &divisors.map(i256::from_i128));
        check_visit_div_rem(&[i32::MIN, -7, 0, 7, i32::MAX], &[-1, -8, -7, 1, 7, 8, 10]);
    }

    #[test]
    fn test_round_half_away_odd_and_even_divisors() {
        for d in 1..=12_i64 {
            for n in -50..=50_i64 {
                let (q, r) = (n / d, n % d);
                let want = if 2 * r.abs() >= d { q + n.signum() } else { q };
                assert_eq!(round_half_away(q, r, (d - 1) / 2), want, "{n} / {d}");
            }
        }
    }

    #[test]
    fn test_downscale_decimal32() {
        check_downscales::<Decimal32Type>(&[i32::MIN, i32::MAX], |_| false);
    }

    #[test]
    fn test_downscale_decimal64() {
        check_downscales::<Decimal64Type>(&[i64::MIN, i64::MAX], |_| false);
    }

    #[test]
    fn test_downscale_decimal128() {
        let (min, max) = (i64::MIN as i128, i64::MAX as i128);
        check_downscales::<Decimal128Type>(
            &[
                min - 1,
                min,
                min + 1,
                max - 1,
                max,
                max + 1,
                i128::MIN,
                i128::MAX,
            ],
            |v| i64::try_from(v).is_ok(),
        );
    }

    #[test]
    fn test_downscale_decimal256() {
        let (min, max) = (i256::from_i128(i128::MIN), i256::from_i128(i128::MAX));
        let one = i256::ONE;
        check_downscales::<Decimal256Type>(
            &[
                min - one,
                min,
                min + one,
                max - one,
                max,
                max + one,
                i256::MIN,
                i256::MAX,
            ],
            |v| v.to_i128().is_some(),
        );
    }

    /// Casts `values` from `D(D::MAX_PRECISION, scale)` to `T` with `safe` true and false, and
    /// checks the values, nulls, and error against a division written out per value. It also casts
    /// slices of `values`, `values` with nulls, and each value alone, because the cast picks its
    /// division from the whole array
    fn check_to_integer<D: DecimalType, T: ArrowPrimitiveType>(values: &[D::Native], scale: i8)
    where
        T::Native: NumCast,
        D::Native: ToPrimitive,
    {
        let div = D::Native::usize_as(10).pow_wrapping(scale as u32);
        let check = |array: PrimitiveArray<D>| {
            let array = array
                .with_precision_and_scale(D::MAX_PRECISION, scale)
                .unwrap();
            let quotients = array.iter().map(|v| v.map(|v| v.div_wrapping(div)));
            let want: PrimitiveArray<T> = quotients
                .clone()
                .map(|q| q.and_then(<T::Native as NumCast>::from))
                .collect();
            let first_error = quotients
                .flatten()
                .find(|q| <T::Native as NumCast>::from(*q).is_none())
                .map(|q| {
                    format!(
                        "Cast error: value of {q:?} is out of range {}",
                        T::DATA_TYPE
                    )
                });

            let cast = |safe| {
                let options = CastOptions {
                    safe,
                    ..Default::default()
                };
                cast_with_options(&array, &T::DATA_TYPE, &options)
            };
            let check_ok = |got: ArrayRef| assert_eq!(got.as_primitive::<T>(), &want, "{array:?}");
            check_ok(cast(true).unwrap());
            match (cast(false), first_error) {
                (Ok(got), None) => check_ok(got),
                (Err(got), Some(want)) => assert_eq!(got.to_string(), want),
                (got, want) => panic!("{array:?}: got {got:?}, want error {want:?}"),
            }
        };

        let array = PrimitiveArray::<D>::from_iter_values(values.iter().copied());
        check(array.slice(0, 0));
        check(array.clone());
        check(array.slice(1, array.len() - 2));
        for valid in [0, 1] {
            let nulls = NullBuffer::from_iter((0..values.len()).map(|i| i % 2 == valid));
            let array = PrimitiveArray::new(array.values().clone(), Some(nulls));
            check(array.slice(1, array.len() - 2));
            check(array);
        }
        check(PrimitiveArray::new_null(values.len()));
        let nulls = NullBuffer::new_valid(values.len());
        check(PrimitiveArray::new(array.values().clone(), Some(nulls)));
        for &value in values {
            check(PrimitiveArray::from_iter_values([value]));
        }
    }

    /// Checks casts of `D` to `T` for every scale from 0 to `D::MAX_SCALE`. The values are the
    /// smallest and largest that truncate to `T::MIN` and `T::MAX`, their neighbors, and `extra`.
    ///
    /// One value that doesn't fit the narrower type sends the whole array to the wider divisor, and
    /// one that doesn't fit `T` fails the strict cast. The casts are therefore repeated on only the
    /// values that `fits_narrow` accepts, only those that fit `T`, and only those that fit both.
    fn check_to_integer_scales<D: DecimalType, T: ArrowPrimitiveType>(
        extra: &[D::Native],
        fits_narrow: impl Fn(D::Native) -> bool,
    ) where
        T::Native: NumCast,
        D::Native: DecimalCast + ToPrimitive,
    {
        let one = D::Native::ONE;
        for scale in 0..=D::MAX_SCALE {
            let div = D::Native::usize_as(10).pow_wrapping(scale as u32);
            let mut all = vec![D::Native::ZERO, one, one.neg_wrapping()];
            for bound in [T::Native::MIN_TOTAL_ORDER, T::Native::MAX_TOTAL_ORDER] {
                let edge = bound.to_i128().and_then(D::Native::from_decimal);
                let edge = edge.and_then(|b| b.mul_checked(div).ok());
                let Some(edge) = edge else { continue };
                let last = div.sub_wrapping(one);
                for step in [D::Native::ZERO, one, last, div] {
                    all.extend(edge.add_checked(step).ok());
                    all.extend(edge.sub_checked(step).ok());
                }
            }
            all.extend_from_slice(extra);
            let fits = |v: &D::Native| <T::Native as NumCast>::from(v.div_wrapping(div)).is_some();
            let narrow: Vec<_> = all.iter().copied().filter(|v| fits_narrow(*v)).collect();
            let narrow_fits: Vec<_> = narrow.iter().copied().filter(fits).collect();
            let all_fits: Vec<_> = all.iter().copied().filter(fits).collect();
            for values in [all, narrow, all_fits, narrow_fits] {
                // `check_to_integer` drops the first and last value for its slices
                if values.len() > 2 {
                    check_to_integer::<D, T>(&values, scale);
                }
            }
        }
    }

    fn check_to_integers<D: DecimalType>(
        extra: &[D::Native],
        fits_narrow: impl Fn(D::Native) -> bool + Copy,
    ) where
        D::Native: DecimalCast + ToPrimitive,
    {
        check_to_integer_scales::<D, Int8Type>(extra, fits_narrow);
        check_to_integer_scales::<D, Int16Type>(extra, fits_narrow);
        check_to_integer_scales::<D, Int32Type>(extra, fits_narrow);
        check_to_integer_scales::<D, Int64Type>(extra, fits_narrow);
        check_to_integer_scales::<D, UInt8Type>(extra, fits_narrow);
        check_to_integer_scales::<D, UInt16Type>(extra, fits_narrow);
        check_to_integer_scales::<D, UInt32Type>(extra, fits_narrow);
        check_to_integer_scales::<D, UInt64Type>(extra, fits_narrow);
    }

    #[test]
    fn test_decimal32_to_integer() {
        check_to_integers::<Decimal32Type>(&[i32::MIN, i32::MAX], |_| false);
    }

    #[test]
    fn test_decimal64_to_integer() {
        check_to_integers::<Decimal64Type>(&[i64::MIN, i64::MAX], |_| false);
    }

    #[test]
    fn test_decimal128_to_integer() {
        let (min, max) = (i64::MIN as i128, i64::MAX as i128);
        check_to_integers::<Decimal128Type>(
            &[min - 1, min, max, max + 1, i128::MIN, i128::MAX],
            |v| i64::try_from(v).is_ok(),
        );
    }

    #[test]
    fn test_decimal256_to_integer() {
        let (min, max) = (i256::from_i128(i128::MIN), i256::from_i128(i128::MAX));
        let one = i256::ONE;
        check_to_integers::<Decimal256Type>(
            &[min - one, min, max, max + one, i256::MIN, i256::MAX],
            |v| v.to_i128().is_some(),
        );
    }
}
