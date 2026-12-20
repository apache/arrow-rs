// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::arith::derive_arith;
use crate::bigint::div::div_rem;
use crate::{AddIndicatorDivisorI256, DivisorI256};
use num_bigint::BigInt;
use num_traits::{
    Bounded, CheckedAdd, CheckedDiv, CheckedMul, CheckedNeg, CheckedRem, CheckedShl, CheckedShr,
    CheckedSub, ConstOne, ConstZero, FromBytes, FromPrimitive, MulAdd, MulAddAssign, Num, One,
    SaturatingAdd, SaturatingMul, SaturatingSub, Signed, ToBytes, ToPrimitive, WrappingAdd,
    WrappingMul, WrappingNeg, WrappingShl, WrappingShr, WrappingSub, Zero, cast::AsPrimitive,
};
use std::cmp::Ordering;
use std::num::ParseIntError;
use std::ops::{BitAnd, BitOr, BitXor, Neg, Not, Shl, Shr};
use std::str::FromStr;
use std::sync::LazyLock;

pub(crate) mod div;

/// An opaque error similar to [`std::num::ParseIntError`]
#[derive(Debug)]
pub struct ParseI256Error {}

impl From<ParseIntError> for ParseI256Error {
    fn from(_: ParseIntError) -> Self {
        Self {}
    }
}

impl std::fmt::Display for ParseI256Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Failed to parse as i256")
    }
}
impl std::error::Error for ParseI256Error {}

/// Error returned by i256::DivRem
enum DivRemError {
    /// Division by zero
    DivideByZero,
    /// Division overflow
    DivideOverflow,
}

/// A signed 256-bit integer
#[derive(Copy, Clone, Default, Eq, PartialEq, Hash)]
#[repr(C)]
pub struct i256 {
    low: u128,
    high: i128,
}

impl std::fmt::Debug for i256 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

static TEN_POW_38_DIVISOR: LazyLock<AddIndicatorDivisorI256> = LazyLock::new(|| {
    let ten_pow_38 = i256::from_i128(10_i128.pow(38));
    match DivisorI256::new(ten_pow_38) {
        Some(DivisorI256::AddIndicator(divisor)) => divisor,
        _ => unreachable!("expect AddIndicator as 10^38 is not a power of 2"),
    }
});

impl std::fmt::Display for i256 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use std::io::Write as _;

        if let Some(v) = Self::to_i128(*self) {
            return std::fmt::Display::fmt(&v, f);
        }

        let (q, r) = TEN_POW_38_DIVISOR.wrapping_div_rem(*self);
        // The remainder's magnitude is below 10^38, so it fits an `i128`
        let low = r.as_i128().unsigned_abs();
        // |i256::MIN| = 2^255 has 77 decimal digits
        let mut buf = [0u8; 77];
        let len = {
            let mut cursor = &mut buf[..];
            match q.to_i128() {
                Some(q) => {
                    // Every value of up to 76 digits, the largest `Decimal256` precision, takes this path
                    let top = q.unsigned_abs();
                    write!(cursor, "{top}{low:038}").unwrap();
                }
                None => {
                    // Only values of 77 digits, which no `Decimal256` precision allows, take this path
                    let (q2, r2) = TEN_POW_38_DIVISOR.wrapping_div_rem(q);
                    let top = q2.as_i128().unsigned_abs();
                    let mid = r2.as_i128().unsigned_abs();
                    write!(cursor, "{top}{mid:038}{low:038}").unwrap();
                }
            }
            let remaining = cursor.len();
            buf.len() - remaining
        };
        let digits = std::str::from_utf8(&buf[..len]).unwrap();
        f.pad_integral(!self.is_negative(), "", digits)
    }
}

impl FromStr for i256 {
    type Err = ParseI256Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        // i128 can store up to 38 decimal digits
        if s.len() <= 38 {
            return Ok(Self::from_i128(i128::from_str(s)?));
        }

        let (negative, s) = match s.as_bytes()[0] {
            b'-' => (true, &s[1..]),
            b'+' => (false, &s[1..]),
            _ => (false, s),
        };

        // Trim leading 0s
        let s = s.trim_start_matches('0');
        if s.is_empty() {
            return Ok(i256::ZERO);
        }

        if !s.as_bytes()[0].is_ascii_digit() {
            // Ensures no duplicate sign
            return Err(ParseI256Error {});
        }

        parse_impl(s, negative)
    }
}

impl From<i8> for i256 {
    fn from(value: i8) -> Self {
        Self::from_i128(value.into())
    }
}

impl From<i16> for i256 {
    fn from(value: i16) -> Self {
        Self::from_i128(value.into())
    }
}

impl From<i32> for i256 {
    fn from(value: i32) -> Self {
        Self::from_i128(value.into())
    }
}

impl From<i64> for i256 {
    fn from(value: i64) -> Self {
        Self::from_i128(value.into())
    }
}

impl From<i128> for i256 {
    fn from(value: i128) -> Self {
        Self::from_i128(value)
    }
}

/// Parse `s` with any sign and leading 0s removed
fn parse_impl(s: &str, negative: bool) -> Result<i256, ParseI256Error> {
    if s.len() <= 38 {
        let low = i128::from_str(s)?;
        return Ok(match negative {
            true => i256::from_parts(low.neg() as _, -1),
            false => i256::from_parts(low as _, 0),
        });
    }

    let split = s.len() - 38;
    if !s.as_bytes()[split].is_ascii_digit() {
        // Ensures not splitting codepoint and no sign
        return Err(ParseI256Error {});
    }
    let (hs, ls) = s.split_at(split);

    let mut low = i128::from_str(ls)?;
    let high = parse_impl(hs, negative)?;

    if negative {
        low = -low;
    }

    let low = i256::from_i128(low);

    high.checked_mul(i256::from_i128(10_i128.pow(38)))
        .and_then(|high| high.checked_add(low))
        .ok_or(ParseI256Error {})
}

impl PartialOrd for i256 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for i256 {
    fn cmp(&self, other: &Self) -> Ordering {
        // This is 25x faster than using a variable length encoding such
        // as BigInt as it avoids allocation and branching
        self.high.cmp(&other.high).then(self.low.cmp(&other.low))
    }
}

impl i256 {
    /// The additive identity for this integer type, i.e. `0`.
    pub const ZERO: Self = i256 { low: 0, high: 0 };

    /// The multiplicative identity for this integer type, i.e. `1`.
    pub const ONE: Self = i256 { low: 1, high: 0 };

    /// The multiplicative inverse for this integer type, i.e. `-1`.
    pub const MINUS_ONE: Self = i256 {
        low: u128::MAX,
        high: -1,
    };

    /// The maximum value that can be represented by this integer type
    pub const MAX: Self = i256 {
        low: u128::MAX,
        high: i128::MAX,
    };

    /// The minimum value that can be represented by this integer type
    pub const MIN: Self = i256 {
        low: u128::MIN,
        high: i128::MIN,
    };

    /// Create an integer value from its representation as a byte array in little-endian.
    #[inline]
    pub const fn from_le_bytes(b: [u8; 32]) -> Self {
        let (low, high) = split_array(b);
        Self {
            high: i128::from_le_bytes(high),
            low: u128::from_le_bytes(low),
        }
    }

    /// Create an integer value from its representation as a byte array in big-endian.
    #[inline]
    pub const fn from_be_bytes(b: [u8; 32]) -> Self {
        let (high, low) = split_array(b);
        Self {
            high: i128::from_be_bytes(high),
            low: u128::from_be_bytes(low),
        }
    }

    /// Create an `i256` value from a 128-bit value.
    pub const fn from_i128(v: i128) -> Self {
        Self::from_parts(v as u128, v >> 127)
    }

    /// Create an integer value from its representation as string.
    #[inline]
    pub fn from_string(value_str: &str) -> Option<Self> {
        value_str.parse().ok()
    }

    /// Create an optional i256 from the provided `f64`. Returning `None`
    /// if overflow occurred
    pub fn from_f64(v: f64) -> Option<Self> {
        let (integer, overflow) = i256::from_bigint_with_overflow(BigInt::from_f64(v)?);
        if overflow { None } else { Some(integer) }
    }

    /// Create an i256 from the provided low u128 and high i128
    #[inline]
    pub const fn from_parts(low: u128, high: i128) -> Self {
        Self { low, high }
    }

    /// Returns this `i256` as a low u128 and high i128
    pub const fn to_parts(self) -> (u128, i128) {
        (self.low, self.high)
    }

    /// Converts this `i256` into an `i128` returning `None` if this would result
    /// in truncation/overflow
    pub const fn to_i128(self) -> Option<i128> {
        let low = self.low as i128;
        // It fits when `high` is the sign extension of `low`. Testing that directly
        // compiles without a branch on the sign, which mixed-sign input mispredicts.
        if self.high == low >> 127 {
            Some(low)
        } else {
            None
        }
    }

    /// Wraps this `i256` into an `i128`
    pub const fn as_i128(self) -> i128 {
        self.low as i128
    }

    /// Return the memory representation of this integer as a byte array in little-endian byte order.
    #[inline]
    pub const fn to_le_bytes(self) -> [u8; 32] {
        let low = self.low.to_le_bytes();
        let high = self.high.to_le_bytes();
        let mut t = [0; 32];
        let mut i = 0;
        while i != 16 {
            t[i] = low[i];
            t[i + 16] = high[i];
            i += 1;
        }
        t
    }

    /// Return the memory representation of this integer as a byte array in big-endian byte order.
    #[inline]
    pub const fn to_be_bytes(self) -> [u8; 32] {
        let low = self.low.to_be_bytes();
        let high = self.high.to_be_bytes();
        let mut t = [0; 32];
        let mut i = 0;
        while i != 16 {
            t[i] = high[i];
            t[i + 16] = low[i];
            i += 1;
        }
        t
    }

    /// Create an i256 from the provided [`BigInt`] returning a bool indicating
    /// if overflow occurred
    fn from_bigint_with_overflow(v: BigInt) -> (Self, bool) {
        let v_bytes = v.to_signed_bytes_le();
        match v_bytes.len().cmp(&32) {
            Ordering::Less => {
                let mut bytes = if num_traits::Signed::is_negative(&v) {
                    [255_u8; 32]
                } else {
                    [0; 32]
                };
                bytes[0..v_bytes.len()].copy_from_slice(&v_bytes[..v_bytes.len()]);
                (Self::from_le_bytes(bytes), false)
            }
            Ordering::Equal => (Self::from_le_bytes(v_bytes.try_into().unwrap()), false),
            Ordering::Greater => (Self::from_le_bytes(v_bytes[..32].try_into().unwrap()), true),
        }
    }

    /// Computes the absolute value of this i256
    #[inline]
    pub const fn wrapping_abs(self) -> Self {
        let sa = self.sign_mask();

        // Inverted if negative
        Self::from_parts(self.low ^ sa.low, self.high ^ sa.high).wrapping_sub(sa)
    }

    /// Computes the absolute value of this i256 returning `None` if `Self == Self::MIN`
    #[inline]
    pub const fn checked_abs(self) -> Option<Self> {
        if !self.is_eq(Self::MIN) {
            Some(self.wrapping_abs())
        } else {
            None
        }
    }

    /// Negates this i256
    #[inline]
    pub const fn wrapping_neg(self) -> Self {
        Self::from_parts(!self.low, !self.high).wrapping_add(i256::ONE)
    }

    /// Negates this i256 returning `None` if `Self == Self::MIN`
    #[inline]
    pub const fn checked_neg(self) -> Option<Self> {
        if !self.is_eq(Self::MIN) {
            Some(self.wrapping_neg())
        } else {
            None
        }
    }

    /// Performs wrapping addition
    #[inline]
    pub const fn wrapping_add(self, other: Self) -> Self {
        let (low, carry) = self.low.overflowing_add(other.low);
        let high = self.high.wrapping_add(other.high).wrapping_add(carry as _);
        Self { low, high }
    }

    /// Performs checked addition
    #[inline]
    pub const fn checked_add(self, other: Self) -> Option<Self> {
        let (r, overflow) = self.overflowing_add(other);

        if overflow { None } else { Some(r) }
    }

    /// Performs wrapping subtraction
    #[inline]
    pub const fn wrapping_sub(self, other: Self) -> Self {
        let (low, carry) = self.low.overflowing_sub(other.low);
        let high = self.high.wrapping_sub(other.high).wrapping_sub(carry as _);
        Self { low, high }
    }

    /// Performs checked subtraction
    #[inline]
    pub const fn checked_sub(self, other: Self) -> Option<Self> {
        let (r, overflow) = self.overflowing_sub(other);

        if overflow { None } else { Some(r) }
    }

    /// Performs wrapping multiplication
    #[inline]
    pub const fn wrapping_mul(self, other: Self) -> Self {
        let (low, high) = mulx(self.low, other.low);

        // Compute the high multiples, only impacting the high 128-bits
        let hl = self.high.wrapping_mul(other.low as i128);
        let lh = (self.low as i128).wrapping_mul(other.high);

        Self {
            low,
            high: (high as i128).wrapping_add(hl).wrapping_add(lh),
        }
    }

    /// Const helper to check equality of two `i256` instances
    const fn is_eq(&self, other: Self) -> bool {
        (self.high == other.high) && (self.low == other.low)
    }

    /// Returns -1 if `self` is negative, otherwise 0
    #[inline]
    pub(crate) const fn sign_mask(self) -> Self {
        let s = self.high >> 127;
        Self::from_parts(s as u128, s)
    }

    /// Performs checked multiplication
    #[inline]
    pub const fn checked_mul(self, other: Self) -> Option<Self> {
        if self.is_eq(Self::ZERO) || other.is_eq(Self::ZERO) {
            return Some(i256::ZERO);
        }

        // Shift sign bit down to construct mask of all set bits if negative
        let l_sa = self.high >> 127;
        let r_sa = other.high >> 127;
        let out_sa = (l_sa ^ r_sa) as u128;

        // Compute absolute values
        let l_abs = self.wrapping_abs();
        let r_abs = other.wrapping_abs();

        // Overflow if both high parts are non-zero
        if l_abs.high != 0 && r_abs.high != 0 {
            return None;
        }

        // Perform checked multiplication on absolute values
        let (low, high) = mulx(l_abs.low, r_abs.low);

        // Compute the high multiples, only impacting the high 128-bits
        let Some(hl) = (l_abs.high as u128).checked_mul(r_abs.low) else {
            return None;
        };
        let Some(lh) = l_abs.low.checked_mul(r_abs.high as u128) else {
            return None;
        };

        let Some(high) = high.checked_add(hl) else {
            return None;
        };
        let Some(high) = high.checked_add(lh) else {
            return None;
        };

        // Reverse absolute value, if necessary
        let (low, c) = (low ^ out_sa).overflowing_sub(out_sa);
        let high = (high ^ out_sa).wrapping_sub(out_sa).wrapping_sub(c as u128) as i128;

        // Check for overflow in final conversion
        if high.is_negative() == (self.is_negative() ^ other.is_negative()) {
            Some(Self { low, high })
        } else {
            None
        }
    }

    /// Division operation, returns (quotient, remainder).
    /// This basically implements [Long division]: `<https://en.wikipedia.org/wiki/Division_algorithm>`
    #[inline]
    fn div_rem(self, other: Self) -> Result<(Self, Self), DivRemError> {
        if other == Self::ZERO {
            return Err(DivRemError::DivideByZero);
        }
        if other == Self::MINUS_ONE && self == Self::MIN {
            return Err(DivRemError::DivideOverflow);
        }

        let a = self.wrapping_abs();
        let b = other.wrapping_abs();

        let (div, rem) = if a.high == 0 && b.high == 0 {
            // Magnitudes below 2^128 don't need the long division
            (
                Self::from_parts(a.low / b.low, 0),
                Self::from_parts(a.low % b.low, 0),
            )
        } else {
            let (div, rem) = div_rem(&a.as_digits(), &b.as_digits());
            (Self::from_digits(div), Self::from_digits(rem))
        };

        Ok((
            if self.is_negative() == other.is_negative() {
                div
            } else {
                div.wrapping_neg()
            },
            if self.is_negative() {
                rem.wrapping_neg()
            } else {
                rem
            },
        ))
    }

    /// Interpret this [`i256`] as 4 `u64` digits, least significant first
    pub(crate) fn as_digits(self) -> [u64; 4] {
        [
            self.low as u64,
            (self.low >> 64) as u64,
            self.high as u64,
            (self.high as u128 >> 64) as u64,
        ]
    }

    /// Interpret 4 `u64` digits, least significant first, as a [`i256`]
    pub(crate) fn from_digits(digits: [u64; 4]) -> Self {
        Self::from_parts(
            digits[0] as u128 | ((digits[1] as u128) << 64),
            digits[2] as i128 | ((digits[3] as i128) << 64),
        )
    }

    /// Performs wrapping division
    ///
    /// Use [`Self::wrapping_div_rem`] if you also need the remainder.
    ///
    /// # Panics
    ///
    /// Panics if `other` is zero
    #[inline]
    pub fn wrapping_div(self, other: Self) -> Self {
        self.wrapping_div_rem(other).0
    }

    /// Performs checked division
    #[inline]
    pub fn checked_div(self, other: Self) -> Option<Self> {
        self.div_rem(other).map(|(v, _)| v).ok()
    }

    /// Performs wrapping remainder
    ///
    /// Use [`Self::wrapping_div_rem`] if you also need the quotient.
    ///
    /// # Panics
    ///
    /// Panics if `other` is zero
    #[inline]
    pub fn wrapping_rem(self, other: Self) -> Self {
        self.wrapping_div_rem(other).1
    }

    /// Performs checked remainder
    #[inline]
    pub fn checked_rem(self, other: Self) -> Option<Self> {
        self.div_rem(other).map(|(_, v)| v).ok()
    }

    /// Performs wrapping division and remainder, returning `(quotient, remainder)`
    ///
    /// This computes both results with one division, while calling
    /// [`Self::wrapping_div`] and [`Self::wrapping_rem`] divides twice.
    ///
    /// The quotient is truncated toward zero, and the remainder has the sign of
    /// `self`. `i256::MIN / -1` wraps to `(i256::MIN, 0)`.
    ///
    /// # Panics
    ///
    /// Panics if `other` is zero
    ///
    /// # Example
    /// ```
    /// # use arrow_buffer::i256;
    /// let (q, r) = i256::from_i128(-7).wrapping_div_rem(i256::from_i128(2));
    /// assert_eq!((q, r), (i256::from_i128(-3), i256::from_i128(-1)));
    ///
    /// let (q, r) = i256::MIN.wrapping_div_rem(i256::MINUS_ONE);
    /// assert_eq!((q, r), (i256::MIN, i256::ZERO));
    /// ```
    #[inline]
    pub fn wrapping_div_rem(self, other: Self) -> (Self, Self) {
        match self.div_rem(other) {
            Ok(v) => v,
            Err(DivRemError::DivideByZero) => panic!("attempt to divide by zero"),
            Err(DivRemError::DivideOverflow) => (Self::MIN, Self::ZERO),
        }
    }

    /// Performs checked division and remainder, returning `(quotient, remainder)`
    ///
    /// This computes both results with one division, while calling
    /// [`Self::checked_div`] and [`Self::checked_rem`] divides twice.
    ///
    /// The quotient is truncated toward zero, and the remainder has the sign of
    /// `self`.
    ///
    /// Returns `None` if `other` is zero or the quotient overflows, which happens
    /// only for `i256::MIN / -1`
    ///
    /// # Example
    /// ```
    /// # use arrow_buffer::i256;
    /// let qr = i256::from_i128(-7).checked_div_rem(i256::from_i128(2));
    /// assert_eq!(qr, Some((i256::from_i128(-3), i256::from_i128(-1))));
    ///
    /// assert_eq!(i256::ONE.checked_div_rem(i256::ZERO), None);
    /// assert_eq!(i256::MIN.checked_div_rem(i256::MINUS_ONE), None);
    /// ```
    #[inline]
    pub fn checked_div_rem(self, other: Self) -> Option<(Self, Self)> {
        self.div_rem(other).ok()
    }

    /// Performs checked exponentiation
    #[inline]
    pub const fn checked_pow(self, mut exp: u32) -> Option<Self> {
        if exp == 0 {
            return Some(i256::from_i128(1));
        }

        let mut base = self;
        let mut acc: Self = i256::from_i128(1);

        while exp > 1 {
            if (exp & 1) == 1 {
                let Some(next) = acc.checked_mul(base) else {
                    return None;
                };
                acc = next;
            }
            exp /= 2;
            let Some(next) = base.checked_mul(base) else {
                return None;
            };
            base = next;
        }
        // since exp!=0, finally the exp must be 1.
        // Deal with the final bit of the exponent separately, since
        // squaring the base afterwards is not necessary and may cause a
        // needless overflow.
        acc.checked_mul(base)
    }

    /// Performs wrapping exponentiation
    #[inline]
    pub const fn wrapping_pow(self, mut exp: u32) -> Self {
        if exp == 0 {
            return i256::from_i128(1);
        }

        let mut base = self;
        let mut acc: Self = i256::from_i128(1);

        while exp > 1 {
            if (exp & 1) == 1 {
                acc = acc.wrapping_mul(base);
            }
            exp /= 2;
            base = base.wrapping_mul(base);
        }

        // since exp!=0, finally the exp must be 1.
        // Deal with the final bit of the exponent separately, since
        // squaring the base afterwards is not necessary and may cause a
        // needless overflow.
        acc.wrapping_mul(base)
    }

    /// Returns a number [`i256`] representing sign of this [`i256`].
    ///
    /// 0 if the number is zero
    /// 1 if the number is positive
    /// -1 if the number is negative
    pub const fn signum(self) -> Self {
        if self.is_positive() {
            i256::ONE
        } else if self.is_negative() {
            i256::MINUS_ONE
        } else {
            i256::ZERO
        }
    }

    /// Returns `true` if this [`i256`] is negative
    #[inline]
    pub const fn is_negative(self) -> bool {
        self.high.is_negative()
    }

    /// Returns `true` if this [`i256`] is positive
    pub const fn is_positive(self) -> bool {
        self.high.is_positive() || self.high == 0 && self.low != 0
    }

    /// Returns the number of leading zeros in the binary representation of this [`i256`].
    pub const fn leading_zeros(&self) -> u32 {
        match self.high {
            0 => u128::BITS + self.low.leading_zeros(),
            _ => self.high.leading_zeros(),
        }
    }

    /// Returns the number of trailing zeros in the binary representation of this [`i256`].
    pub const fn trailing_zeros(&self) -> u32 {
        match self.low {
            0 => u128::BITS + self.high.trailing_zeros(),
            _ => self.low.trailing_zeros(),
        }
    }

    fn redundant_leading_sign_bits_i256(n: i256) -> u8 {
        let mask = n >> 255; // all ones or all zeros
        ((n ^ mask).leading_zeros() - 1) as u8 // we only need one sign bit
    }

    fn i256_to_f64(input: i256) -> f64 {
        let k = i256::redundant_leading_sign_bits_i256(input);
        let n = input << k; // left-justify (no redundant sign bits)
        // If the retained bits land exactly on a midpoint, set the low bit so
        // non-zero discarded bits push it just past and it rounds to nearest.
        let sticky = n.low != 0 || (n.high as u64) != 0;
        let n = ((n.high >> 64) as i64) | i64::from(sticky);
        (n as f64) * f64::powi(2.0, 192 - (k as i32)) // convert to f64 and scale it, as we left-shift k bit previous, so we need to scale it by 2^(192-k)
    }

    /// Computes the `base` logarithm of the number `self`
    /// Returns `None` if `self` is less than or equal to zero, or if `base` is less than 2.
    #[inline]
    pub fn checked_ilog(self, base: i256) -> Option<u32> {
        if base == Self::from(10) {
            // Faster implementation for base 10
            return self.checked_ilog10();
        }

        if self <= Self::ZERO {
            return None;
        }
        if base <= Self::ONE {
            return None;
        }
        if self < base {
            return Some(0);
        }

        let mut val = 1;
        let mut base_exp = base;

        let boundary = self.checked_div(base)?;
        while base_exp <= boundary {
            val += 1;
            base_exp = base_exp.checked_mul(base)?;
        }
        Some(val)
    }

    /// Computes the `base` logarithm of the number `self`
    ///
    /// # Panics
    ///
    /// Panics if `self` is less than or equal to zero, or if `base` is less than 2.
    #[inline]
    pub fn ilog(self, base: i256) -> u32 {
        self.checked_ilog(base)
            .unwrap_or_else(|| panic!("ilog overflow with {self} and base {base}"))
    }

    /// Computes the decimal logarithm of the number `self`
    /// Returns `None` if `self` is less than or equal to zero.
    #[inline]
    pub fn checked_ilog10(self) -> Option<u32> {
        if self <= Self::ZERO {
            return None;
        }
        if self < Self::from(10) {
            return Some(0);
        }

        /// `10^32`
        const POW10_32: i256 = i256::from_i128(100_000_000_000_000_000_000_000_000_000_000);

        /// `10^64`
        const POW10_64: i256 = i256::from_parts(
            146_510_663_073_550_942_663_504_491_129_887_260_672,
            29_387_358_770_557_187_699_218_413,
        );

        // Layered approach to calculate logarithm using i128 log operations only
        // Consult int_log10.rs stdlib implementiation for u128
        if self >= POW10_64 {
            let value = self.checked_div(POW10_64)?;
            // self is between 10^64 and 10^77 (~i256::MAX).
            // `value` is 14 digits max (10^77 / 10^64 = 10^13),
            // so it fits to `low` u128
            debug_assert_eq!(value.high, 0);
            Some(64 + value.low.checked_ilog10()?)
        } else if self >= POW10_32 {
            let value = self.checked_div(POW10_32)?;
            // self is between 10^32 and 10^64.
            // `value` is 33 digits max (10^64/10^32=10^32)
            // so it fits to `low` 128-bit value
            debug_assert_eq!(value.high, 0);
            Some(32 + value.low.checked_ilog10()?)
        } else {
            // self fits within u128 (high == 0 and self > 0).
            self.low.checked_ilog10()
        }
    }

    /// Computes the decimal logarithm of the number `self`
    ///
    /// # Panics
    ///
    /// Panics if `self` is less than or equal to zero.
    #[inline]
    pub fn ilog10(self) -> u32 {
        self.checked_ilog10()
            .unwrap_or_else(|| panic!("ilog10 overflow with {self}"))
    }

    /// Computes the binary logarithm of the number `self`
    /// Returns `None` if `self` is less than or equal to zero.
    #[inline]
    pub fn checked_ilog2(self) -> Option<u32> {
        self.checked_ilog(i256::from(2))
    }

    /// Computes the base 2 logarithm of the number, rounded down.
    ///
    /// # Panics
    ///
    /// Panics if `self` is less than or equal to zero
    #[inline]
    pub fn ilog2(self) -> u32 {
        self.checked_ilog2()
            .unwrap_or_else(|| panic!("ilog2 overflow with {self}"))
    }

    /// Calculates `self + rhs`.
    ///
    /// Returns the wrapping sum and a boolean indicating whether arithmetic overflow occurred.
    /// The returned sum wraps around the bounds of [`i256`] when overflow occurs.
    #[inline]
    pub const fn overflowing_add(self, rhs: Self) -> (Self, bool) {
        // Add the low limbs and capture the carry into the high limb.
        let (low, carry) = self.low.overflowing_add(rhs.low);

        // Treat the high limbs as raw two's-complement bit patterns.
        let high = (self.high as u128)
            .wrapping_add(rhs.high as u128)
            .wrapping_add(carry as u128) as i128;

        let result = Self { low, high };

        // Signed overflow occurs when:
        // - both operands have the same sign, and
        // - the result has the opposite sign.
        let overflow = (self.high < 0) == (rhs.high < 0) && (high < 0) != (self.high < 0);

        (result, overflow)
    }

    /// Calculates `self - rhs`.
    ///
    /// Returns the wrapping difference and a boolean indicating whether arithmetic overflow
    /// occurred. The returned difference wraps around the bounds of [`i256`] when overflow occurs.
    #[inline]
    pub const fn overflowing_sub(self, rhs: Self) -> (Self, bool) {
        // Subtract the low limbs and determine whether we borrowed.
        let (low, borrow) = self.low.overflowing_sub(rhs.low);

        // Subtract the high limbs as raw bit patterns, including the borrow.
        let high = (self.high as u128)
            .wrapping_sub(rhs.high as u128)
            .wrapping_sub(borrow as u128) as i128;

        let result = Self { low, high };

        // Signed overflow occurs when:
        // - operands have opposite signs, and
        // - the result's sign differs from the left operand's sign.
        let overflow = (self.high < 0) != (rhs.high < 0) && (high < 0) != (self.high < 0);

        (result, overflow)
    }
}

/// Temporary workaround due to lack of stable const array slicing
/// See <https://github.com/rust-lang/rust/issues/90091>
const fn split_array<const N: usize, const M: usize>(vals: [u8; N]) -> ([u8; M], [u8; M]) {
    let mut a = [0; M];
    let mut b = [0; M];
    let mut i = 0;
    while i != M {
        a[i] = vals[i];
        b[i] = vals[i + M];
        i += 1;
    }
    (a, b)
}

/// Performs an unsigned multiplication of `a * b` returning a tuple of
/// `(low, high)` where `low` contains the lower 128-bits of the result
/// and `high` the higher 128-bits
///
/// This mirrors the x86 mulx instruction but for 128-bit types
#[inline]
pub(crate) const fn mulx(a: u128, b: u128) -> (u128, u128) {
    const fn split(a: u128) -> (u128, u128) {
        (a & (u64::MAX as u128), a >> 64)
    }

    const MASK: u128 = u64::MAX as _;

    let (a_low, a_high) = split(a);
    let (b_low, b_high) = split(b);

    // Carry stores the upper 64-bits of low and lower 64-bits of high
    let (mut low, mut carry) = split(a_low * b_low);
    carry += a_high * b_low;

    // Update low and high with corresponding parts of carry
    low += carry << 64;
    let mut high = carry >> 64;

    // Update carry with overflow from low
    carry = low >> 64;
    low &= MASK;

    // Perform multiply including overflow from low
    carry += b_high * a_low;

    // Update low and high with values from carry
    low += carry << 64;
    high += carry >> 64;

    // Perform 4th multiplication
    high += a_high * b_high;

    (low, high)
}

derive_arith!(
    i256,
    Add,
    AddAssign,
    add,
    add_assign,
    wrapping_add,
    checked_add
);
derive_arith!(
    i256,
    Sub,
    SubAssign,
    sub,
    sub_assign,
    wrapping_sub,
    checked_sub
);
derive_arith!(
    i256,
    Mul,
    MulAssign,
    mul,
    mul_assign,
    wrapping_mul,
    checked_mul
);
derive_arith!(
    i256,
    Div,
    DivAssign,
    div,
    div_assign,
    wrapping_div,
    checked_div
);
derive_arith!(
    i256,
    Rem,
    RemAssign,
    rem,
    rem_assign,
    wrapping_rem,
    checked_rem
);

impl Neg for i256 {
    type Output = i256;

    #[cfg(debug_assertions)]
    fn neg(self) -> Self::Output {
        self.checked_neg().expect("i256 overflow")
    }

    #[cfg(not(debug_assertions))]
    fn neg(self) -> Self::Output {
        self.wrapping_neg()
    }
}

impl BitAnd for i256 {
    type Output = i256;

    #[inline]
    fn bitand(self, rhs: Self) -> Self::Output {
        Self {
            low: self.low & rhs.low,
            high: self.high & rhs.high,
        }
    }
}

impl BitOr for i256 {
    type Output = i256;

    #[inline]
    fn bitor(self, rhs: Self) -> Self::Output {
        Self {
            low: self.low | rhs.low,
            high: self.high | rhs.high,
        }
    }
}

impl BitXor for i256 {
    type Output = i256;

    #[inline]
    fn bitxor(self, rhs: Self) -> Self::Output {
        Self {
            low: self.low ^ rhs.low,
            high: self.high ^ rhs.high,
        }
    }
}

impl Shl<u8> for i256 {
    type Output = i256;

    #[inline]
    fn shl(self, rhs: u8) -> Self::Output {
        if rhs == 0 {
            self
        } else if rhs < 128 {
            Self {
                high: (self.high << rhs) | (self.low >> (128 - rhs)) as i128,
                low: self.low << rhs,
            }
        } else {
            Self {
                high: (self.low << (rhs - 128)) as i128,
                low: 0,
            }
        }
    }
}

impl Shr<u8> for i256 {
    type Output = i256;

    #[inline]
    fn shr(self, rhs: u8) -> Self::Output {
        if rhs == 0 {
            self
        } else if rhs < 128 {
            Self {
                high: self.high >> rhs,
                low: (self.low >> rhs) | ((self.high as u128) << (128 - rhs)),
            }
        } else {
            Self {
                high: self.high >> 127,
                low: (self.high >> (rhs - 128)) as u128,
            }
        }
    }
}

impl WrappingShl for i256 {
    #[inline]
    fn wrapping_shl(&self, rhs: u32) -> i256 {
        // Limit shift to 256 (max valid shift for i256)
        (*self).shl(rhs as u8)
    }
}

impl WrappingShr for i256 {
    #[inline]
    fn wrapping_shr(&self, rhs: u32) -> i256 {
        // Limit shift to 256 (max valid shift for i256)
        (*self).shr(rhs as u8)
    }
}

// Define Shl<T> and Shr<T> for specified integer types using
// an existing Shl<u8> and Shr<u8> implementation
macro_rules! define_standard_shift {
    // Handle multiple types
    ($trait_name:ident, $method:ident, [$($t:ty),+]) => {
        $(define_standard_shift!($trait_name, $method, $t);)+
    };
    // Handle single type
    ($trait_name:ident, $method:ident, $t:ty) => {
        impl $trait_name<$t> for i256 {
            type Output = i256;

            #[inline]
            fn $method(self, rhs: $t) -> Self::Output {
                let rhs = u8::try_from(rhs).expect("rhs overflow for shift");
                // Other possible overflows are handled by Shl<u8> implementation
                self.$method(rhs)
            }
        }
    };
}

define_standard_shift!(
    Shl,
    shl,
    [u16, u32, u64, u128, usize, i16, i32, i64, i128, isize]
);
define_standard_shift!(
    Shr,
    shr,
    [u16, u32, u64, u128, usize, i16, i32, i64, i128, isize]
);

macro_rules! define_as_primitive {
    ($native_ty:ty) => {
        impl AsPrimitive<i256> for $native_ty {
            fn as_(self) -> i256 {
                i256::from_i128(self as i128)
            }
        }
    };
}

define_as_primitive!(i8);
define_as_primitive!(i16);
define_as_primitive!(i32);
define_as_primitive!(i64);
define_as_primitive!(u8);
define_as_primitive!(u16);
define_as_primitive!(u32);
define_as_primitive!(u64);

impl ToPrimitive for i256 {
    fn to_i64(&self) -> Option<i64> {
        i64::try_from(i256::to_i128(*self)?).ok()
    }

    fn to_f64(&self) -> Option<f64> {
        match *self {
            Self::MIN => Some(-2_f64.powi(255)),
            Self::ZERO => Some(0f64),
            Self::ONE => Some(1f64),
            n => Some(Self::i256_to_f64(n)),
        }
    }

    fn to_f32(&self) -> Option<f32> {
        // `u128 as f32` rounds once; a magnitude of 2^128 or more overflows `f32` to infinity.
        let (low, high) = self.wrapping_abs().to_parts();
        let magnitude = if high == 0 { low as f32 } else { f32::INFINITY };
        Some(if *self < i256::ZERO {
            -magnitude
        } else {
            magnitude
        })
    }

    fn to_u64(&self) -> Option<u64> {
        u64::try_from(i256::to_i128(*self)?).ok()
    }

    // num-traits' defaults for the 128-bit methods go through `to_i64` and `to_u64`
    fn to_i128(&self) -> Option<i128> {
        i256::to_i128(*self)
    }

    fn to_u128(&self) -> Option<u128> {
        let (low, high) = self.to_parts();
        (high == 0).then_some(low)
    }
}

// num_traits checked implementations

impl CheckedNeg for i256 {
    fn checked_neg(&self) -> Option<Self> {
        (*self).checked_neg()
    }
}

impl CheckedAdd for i256 {
    fn checked_add(&self, v: &i256) -> Option<Self> {
        (*self).checked_add(*v)
    }
}

impl CheckedSub for i256 {
    fn checked_sub(&self, v: &i256) -> Option<Self> {
        (*self).checked_sub(*v)
    }
}

impl CheckedDiv for i256 {
    fn checked_div(&self, v: &i256) -> Option<Self> {
        (*self).checked_div(*v)
    }
}

impl CheckedMul for i256 {
    #[inline]
    fn checked_mul(&self, v: &i256) -> Option<Self> {
        (*self).checked_mul(*v)
    }
}

impl CheckedRem for i256 {
    fn checked_rem(&self, v: &i256) -> Option<Self> {
        (*self).checked_rem(*v)
    }
}

impl CheckedShl for i256 {
    fn checked_shl(&self, rhs: u32) -> Option<Self> {
        let rhs = u8::try_from(rhs).ok()?;
        Some(self.shl(rhs))
    }
}

impl CheckedShr for i256 {
    fn checked_shr(&self, rhs: u32) -> Option<Self> {
        let rhs = u8::try_from(rhs).ok()?;
        Some(self.shr(rhs))
    }
}

// num_traits wrapping implementations

impl WrappingAdd for i256 {
    fn wrapping_add(&self, v: &Self) -> Self {
        (*self).wrapping_add(*v)
    }
}

impl WrappingSub for i256 {
    fn wrapping_sub(&self, v: &Self) -> Self {
        (*self).wrapping_sub(*v)
    }
}

impl WrappingMul for i256 {
    fn wrapping_mul(&self, v: &Self) -> Self {
        (*self).wrapping_mul(*v)
    }
}

impl WrappingNeg for i256 {
    fn wrapping_neg(&self) -> Self {
        (*self).wrapping_neg()
    }
}

// num_traits saturating implementations

impl SaturatingAdd for i256 {
    fn saturating_add(&self, v: &Self) -> Self {
        self.checked_add(v).unwrap_or_else(|| {
            if v.is_negative() {
                i256::MIN
            } else {
                i256::MAX
            }
        })
    }
}

impl SaturatingSub for i256 {
    fn saturating_sub(&self, v: &Self) -> Self {
        self.checked_sub(v).unwrap_or_else(|| {
            if v.is_negative() {
                i256::MAX
            } else {
                i256::MIN
            }
        })
    }
}

impl SaturatingMul for i256 {
    fn saturating_mul(&self, v: &Self) -> Self {
        self.checked_mul(v).unwrap_or_else(|| {
            if v.is_negative() == self.is_negative() {
                i256::MAX
            } else {
                i256::MIN
            }
        })
    }
}

impl MulAdd for i256 {
    type Output = i256;

    fn mul_add(self, a: Self, b: Self) -> Self::Output {
        (self * a) + b
    }
}

impl MulAddAssign for i256 {
    fn mul_add_assign(&mut self, a: Self, b: Self) {
        *self = self.mul_add(a, b)
    }
}

impl Zero for i256 {
    fn zero() -> Self {
        i256::ZERO
    }

    fn is_zero(&self) -> bool {
        *self == i256::ZERO
    }
}

impl ConstZero for i256 {
    const ZERO: Self = i256::ZERO;
}

impl One for i256 {
    fn one() -> Self {
        i256::ONE
    }

    fn is_one(&self) -> bool {
        *self == i256::ONE
    }
}

impl ConstOne for i256 {
    const ONE: Self = i256::ONE;
}

impl Num for i256 {
    type FromStrRadixErr = ParseI256Error;

    fn from_str_radix(str: &str, radix: u32) -> Result<Self, Self::FromStrRadixErr> {
        if radix == 10 {
            str.parse()
        } else {
            // Parsing from non-10 baseseeÎ is not supported
            Err(ParseI256Error {})
        }
    }
}

impl Signed for i256 {
    fn abs(&self) -> Self {
        self.wrapping_abs()
    }

    fn abs_sub(&self, other: &Self) -> Self {
        if self > other {
            self.wrapping_sub(other)
        } else {
            i256::ZERO
        }
    }

    fn signum(&self) -> Self {
        (*self).signum()
    }

    fn is_positive(&self) -> bool {
        (*self).is_positive()
    }

    fn is_negative(&self) -> bool {
        (*self).is_negative()
    }
}

impl Bounded for i256 {
    fn min_value() -> Self {
        i256::MIN
    }

    fn max_value() -> Self {
        i256::MAX
    }
}

impl Not for i256 {
    type Output = i256;

    #[inline]
    fn not(self) -> Self::Output {
        Self::from_parts(!self.low, !self.high)
    }
}

impl ToBytes for i256 {
    type Bytes = [u8; 32];

    fn to_be_bytes(&self) -> Self::Bytes {
        (*self).to_be_bytes()
    }

    fn to_le_bytes(&self) -> Self::Bytes {
        (*self).to_le_bytes()
    }
}

impl FromBytes for i256 {
    type Bytes = [u8; 32];

    fn from_be_bytes(bytes: &Self::Bytes) -> Self {
        i256::from_be_bytes(*bytes)
    }

    fn from_le_bytes(bytes: &Self::Bytes) -> Self {
        i256::from_le_bytes(*bytes)
    }
}

impl FromPrimitive for i256 {
    // Use default implementations, based on 64-bit cast, for
    // from_isize, from_i8, from_i16, from_i32 and their unsigned counterparts

    fn from_i64(n: i64) -> Option<Self> {
        Some(i256::from(n))
    }

    fn from_i128(n: i128) -> Option<Self> {
        Some(i256::from(n))
    }

    fn from_u64(n: u64) -> Option<Self> {
        Some(i256::from_parts(n as u128, 0))
    }

    fn from_u128(n: u128) -> Option<Self> {
        Some(i256::from_parts(n, 0))
    }

    fn from_f32(n: f32) -> Option<Self> {
        i256::from_f64(f64::from(n))
    }

    fn from_f64(n: f64) -> Option<Self> {
        i256::from_f64(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use num_traits::Signed;
    use rand::{RngExt, SeedableRng, rng, rngs::StdRng};

    #[test]
    fn test_signed_cmp() {
        let a = i256::from_parts(i128::MAX as u128, 12);
        let b = i256::from_parts(i128::MIN as u128, 12);
        assert!(a < b);

        let a = i256::from_parts(i128::MAX as u128, 12);
        let b = i256::from_parts(i128::MIN as u128, -12);
        assert!(a > b);
    }

    #[test]
    fn test_to_i128() {
        let vals = [
            BigInt::from_i128(-1).unwrap(),
            BigInt::from_i128(i128::MAX).unwrap(),
            BigInt::from_i128(i128::MIN).unwrap(),
            BigInt::from_u128(u128::MIN).unwrap(),
            BigInt::from_u128(u128::MAX).unwrap(),
            // One past each bound, where the high half is 0 or -1 with the wrong sign
            BigInt::from(1u8) << 127u32,
            -(BigInt::from(1u8) << 127u32) - 1,
            -(BigInt::from(1u8) << 128u32),
            // A high half just past 0 or -1
            BigInt::from(1u8) << 128u32,
            -(BigInt::from(1u8) << 128u32) - 1,
        ];

        for v in vals {
            let (t, overflow) = i256::from_bigint_with_overflow(v.clone());
            assert!(!overflow);
            assert_eq!(t.to_i128(), v.to_i128(), "{v} vs {t}");
        }
    }

    /// Tests operations against the two provided [`i256`]
    fn test_ops(il: i256, ir: i256) {
        let bl = BigInt::from_signed_bytes_le(&il.to_le_bytes());
        let br = BigInt::from_signed_bytes_le(&ir.to_le_bytes());

        // Comparison
        assert_eq!(il.cmp(&ir), bl.cmp(&br), "{bl} cmp {br}");

        // Conversions
        assert_eq!(i256::from_le_bytes(il.to_le_bytes()), il);
        assert_eq!(i256::from_be_bytes(il.to_be_bytes()), il);
        assert_eq!(i256::from_le_bytes(ir.to_le_bytes()), ir);
        assert_eq!(i256::from_be_bytes(ir.to_be_bytes()), ir);

        // Conversions via num_traits
        assert_eq!(<i256 as FromBytes>::from_le_bytes(&il.to_le_bytes()), il);
        assert_eq!(<i256 as FromBytes>::from_be_bytes(&il.to_be_bytes()), il);
        assert_eq!(<i256 as ToBytes>::to_le_bytes(&il), il.to_le_bytes());
        assert_eq!(<i256 as ToBytes>::to_be_bytes(&il), il.to_be_bytes());

        // To i128
        assert_eq!(il.to_i128(), bl.to_i128(), "{bl}");
        assert_eq!(ir.to_i128(), br.to_i128(), "{br}");
        assert_eq!(ToPrimitive::to_i128(&il), bl.to_i128(), "{bl}");
        assert_eq!(ToPrimitive::to_u128(&il), bl.to_u128(), "{bl}");

        // Absolute value
        let (abs, overflow) = i256::from_bigint_with_overflow(bl.abs());
        assert_eq!(il.wrapping_abs(), abs);
        assert_eq!(il.checked_abs().is_none(), overflow);

        let (abs, overflow) = i256::from_bigint_with_overflow(br.abs());
        assert_eq!(ir.wrapping_abs(), abs);
        assert_eq!(ir.checked_abs().is_none(), overflow);

        // Negation
        let (neg, overflow) = i256::from_bigint_with_overflow(bl.clone().neg());
        assert_eq!(il.wrapping_neg(), neg);
        assert_eq!(il.checked_neg().is_none(), overflow);

        // Negation
        let (neg, overflow) = i256::from_bigint_with_overflow(br.clone().neg());
        assert_eq!(ir.wrapping_neg(), neg);
        assert_eq!(ir.checked_neg().is_none(), overflow);

        // Addition
        let actual = il.wrapping_add(ir);
        let (expected, overflow) = i256::from_bigint_with_overflow(bl.clone() + br.clone());
        assert_eq!(actual, expected);
        assert_eq!(il.overflowing_add(ir), (expected, overflow));

        let checked = il.checked_add(ir);
        match overflow {
            true => assert!(checked.is_none()),
            false => assert_eq!(checked, Some(actual)),
        }

        // Subtraction
        let actual = il.wrapping_sub(ir);
        let (expected, overflow) = i256::from_bigint_with_overflow(bl.clone() - br.clone());
        assert_eq!(actual.to_string(), expected.to_string());
        assert_eq!(il.overflowing_sub(ir), (expected, overflow));

        let checked = il.checked_sub(ir);
        match overflow {
            true => assert!(checked.is_none()),
            false => assert_eq!(checked, Some(actual), "{bl} - {br} = {expected}"),
        }

        // Multiplication
        let actual = il.wrapping_mul(ir);
        let (expected, overflow) = i256::from_bigint_with_overflow(bl.clone() * br.clone());
        assert_eq!(actual.to_string(), expected.to_string());

        let checked = il.checked_mul(ir);
        match overflow {
            true => assert!(
                checked.is_none(),
                "{il} * {ir} = {actual} vs {bl} * {br} = {expected}"
            ),
            false => assert_eq!(
                checked,
                Some(actual),
                "{il} * {ir} = {actual} vs {bl} * {br} = {expected}"
            ),
        }

        // Division and remainder
        test_div_rem(il, ir);

        // Exponentiation
        for exp in [0, 1, 2, 3, 8, 100] {
            let actual = il.wrapping_pow(exp);
            let (expected, overflow) = i256::from_bigint_with_overflow(bl.clone().pow(exp));
            assert_eq!(actual.to_string(), expected.to_string());

            let checked = il.checked_pow(exp);
            match overflow {
                true => assert!(
                    checked.is_none(),
                    "{il} ^ {exp} = {actual} vs {bl} * {exp} = {expected}"
                ),
                false => assert_eq!(
                    checked,
                    Some(actual),
                    "{il} ^ {exp} = {actual} vs {bl} ^ {exp} = {expected}"
                ),
            }
        }

        // Bit operations
        let actual = il & ir;
        let (expected, _) = i256::from_bigint_with_overflow(bl.clone() & br.clone());
        assert_eq!(actual.to_string(), expected.to_string());

        let actual = il | ir;
        let (expected, _) = i256::from_bigint_with_overflow(bl.clone() | br.clone());
        assert_eq!(actual.to_string(), expected.to_string());

        let actual = il ^ ir;
        let (expected, _) = i256::from_bigint_with_overflow(bl.clone() ^ br);
        assert_eq!(actual.to_string(), expected.to_string());

        for shift in [0_u8, 1, 4, 126, 128, 129, 254, 255] {
            let actual = il << shift;
            let (expected, _) = i256::from_bigint_with_overflow(bl.clone() << shift);
            assert_eq!(actual.to_string(), expected.to_string());

            let wrapping_actual = <i256 as WrappingShl>::wrapping_shl(&il, shift as u32);
            assert_eq!(wrapping_actual.to_string(), expected.to_string());

            let actual = il >> shift;
            let (expected, _) = i256::from_bigint_with_overflow(bl.clone() >> shift);
            assert_eq!(actual.to_string(), expected.to_string());

            let wrapping_actual = <i256 as WrappingShr>::wrapping_shr(&il, shift as u32);
            assert_eq!(wrapping_actual.to_string(), expected.to_string());

            // Check wrapping of the shift argument
            let wrapping_actual = <i256 as WrappingShr>::wrapping_shr(&il, 512 + shift as u32);
            assert_eq!(wrapping_actual.to_string(), expected.to_string());
        }
    }

    #[test]
    fn test_overflowing_add() {
        const POSITIVE_OVERFLOW: (i256, bool) = i256::MAX.overflowing_add(i256::ONE);
        const NEGATIVE_OVERFLOW: (i256, bool) = i256::MIN.overflowing_add(i256::MINUS_ONE);

        assert_eq!(POSITIVE_OVERFLOW, (i256::MIN, true));
        assert_eq!(NEGATIVE_OVERFLOW, (i256::MAX, true));
        assert_eq!(
            i256::from_parts(u128::MAX, 0).overflowing_add(i256::ONE),
            (i256::from_parts(0, 1), false)
        );
        assert_eq!(
            i256::ONE.overflowing_add(i256::from_i128(2)),
            (i256::from_i128(3), false)
        );
    }

    #[test]
    fn test_overflowing_sub() {
        const NEGATIVE_OVERFLOW: (i256, bool) = i256::MIN.overflowing_sub(i256::ONE);
        const POSITIVE_OVERFLOW: (i256, bool) = i256::MAX.overflowing_sub(i256::MINUS_ONE);

        assert_eq!(NEGATIVE_OVERFLOW, (i256::MAX, true));
        assert_eq!(POSITIVE_OVERFLOW, (i256::MIN, true));
        assert_eq!(
            i256::from_parts(0, 1).overflowing_sub(i256::ONE),
            (i256::from_parts(u128::MAX, 0), false)
        );
        assert_eq!(
            i256::from_i128(3).overflowing_sub(i256::from_i128(2)),
            (i256::ONE, false)
        );
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_i256() {
        let candidates = [
            i256::ZERO,
            i256::ONE,
            i256::MINUS_ONE,
            ConstZero::ZERO,
            ConstOne::ONE,
            i256::from_i128(2),
            i256::from_i128(-2),
            i256::from_parts(u128::MAX, 1),
            i256::from_parts(u128::MAX, -1),
            i256::from_parts(0, 1),
            i256::from_parts(0, -1),
            i256::from_parts(1, -1),
            i256::from_parts(1, 1),
            i256::from_parts(0, i128::MAX),
            i256::from_parts(0, i128::MIN),
            i256::from_parts(1, i128::MAX),
            i256::from_parts(1, i128::MIN),
            i256::from_parts(u128::MAX, i128::MIN),
            i256::from_parts(100, 32),
            i256::MIN,
            i256::MAX,
            i256::MIN >> 1,
            i256::MAX >> 1,
            i256::ONE << 127,
            i256::ONE << 128,
            i256::ONE << 129,
            i256::MINUS_ONE << 127,
            i256::MINUS_ONE << 128,
            i256::MINUS_ONE << 129,
        ];

        for il in candidates {
            for ir in candidates {
                test_ops(il, ir)
            }
        }
    }

    fn test_div_rem(n: i256, d: i256) {
        if d == i256::ZERO {
            // The wrapping methods panic on division by zero
            assert_eq!(n.checked_div(d), None);
            assert_eq!(n.checked_rem(d), None);
            assert_eq!(n.checked_div_rem(d), None);
            return;
        }

        let bn = BigInt::from_signed_bytes_le(&n.to_le_bytes());
        let bd = BigInt::from_signed_bytes_le(&d.to_le_bytes());

        // BigInt produces an integer over i256::MAX for i256::MIN / -1
        let (q, overflow) = i256::from_bigint_with_overflow(bn.clone() / bd.clone());
        let (r, _) = i256::from_bigint_with_overflow(bn % bd);

        assert_eq!(n.wrapping_div(d), q, "{n} / {d}");
        assert_eq!(n.wrapping_rem(d), r, "{n} % {d}");
        assert_eq!(n.wrapping_div_rem(d), (q, r), "{n} / {d}");
        assert_eq!(n.checked_div(d), (!overflow).then_some(q), "{n} / {d}");
        assert_eq!(n.checked_rem(d), (!overflow).then_some(r), "{n} % {d}");
        assert_eq!(
            n.checked_div_rem(d),
            (!overflow).then_some((q, r)),
            "{n} / {d}"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_div_rem_powers_of_ten() {
        let dividends = [
            i256::ZERO,
            i256::ONE,
            i256::MIN,
            i256::MAX,
            i256::from_i128(i128::MIN),
            i256::from_i128(i128::MAX),
            i256::from_i128(u64::MAX as i128),
            i256::from_i128(1 << 64),
            i256::from_i128((1 << 64) + 1),
            i256::from_parts(u128::MAX, 0),
            i256::from_parts(0, 1),
            i256::from_parts(1, 1),
        ];

        // 10^76 is the largest power of ten that fits in an i256
        for k in 0..=76 {
            let p = i256::from_i128(10).wrapping_pow(k);
            for d in [p - i256::ONE, p, p + i256::ONE] {
                for n in dividends
                    .into_iter()
                    .chain([p - i256::ONE, p, p + i256::ONE])
                {
                    for (n, d) in [
                        (n, d),
                        (n.wrapping_neg(), d),
                        (n, -d),
                        (n.wrapping_neg(), -d),
                    ] {
                        test_div_rem(n, d);
                    }
                }
            }
        }
    }

    #[test]
    #[should_panic(expected = "attempt to divide by zero")]
    fn test_wrapping_div_rem_zero_panics() {
        let _ = i256::ONE.wrapping_div_rem(i256::ZERO);
    }

    #[test]
    fn test_signed_ops() {
        // signum
        assert_eq!(i256::from_i128(1).signum(), i256::ONE);
        assert_eq!(i256::from_i128(0).signum(), i256::ZERO);
        assert_eq!(i256::from_i128(-0).signum(), i256::ZERO);
        assert_eq!(i256::from_i128(-1).signum(), i256::MINUS_ONE);

        // is_positive
        assert!(i256::from_i128(1).is_positive());
        assert!(!i256::from_i128(0).is_positive());
        assert!(!i256::from_i128(-0).is_positive());
        assert!(!i256::from_i128(-1).is_positive());

        // is_negative
        assert!(!i256::from_i128(1).is_negative());
        assert!(!i256::from_i128(0).is_negative());
        assert!(!i256::from_i128(-0).is_negative());
        assert!(i256::from_i128(-1).is_negative());
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_i256_fuzz() {
        let mut rng = rng();

        for _ in 0..1000 {
            let mut l = [0_u8; 32];
            let len = rng.random_range(0..=32);
            l.iter_mut().take(len).for_each(|x| *x = rng.random());

            let mut r = [0_u8; 32];
            let len = rng.random_range(0..=32);
            r.iter_mut().take(len).for_each(|x| *x = rng.random());

            // Random bytes almost never produce a negative value of small magnitude
            let l = i256::from_le_bytes(l);
            let r = i256::from_le_bytes(r);
            let l = if rng.random() { l.wrapping_neg() } else { l };
            let r = if rng.random() { r.wrapping_neg() } else { r };

            test_ops(l, r)
        }
    }

    #[test]
    fn test_i256_to_primitive() {
        let a = i256::MAX;
        assert!(a.to_i64().is_none());
        assert!(a.to_u64().is_none());

        let a = i256::from_i128(i128::MAX);
        assert!(a.to_i64().is_none());
        assert!(a.to_u64().is_none());

        let a = i256::from_i128(i64::MAX as i128);
        assert_eq!(a.to_i64().unwrap(), i64::MAX);
        assert_eq!(a.to_u64().unwrap(), i64::MAX as u64);

        let a = i256::from_i128(i64::MAX as i128 + 1);
        assert!(a.to_i64().is_none());
        assert_eq!(a.to_u64().unwrap(), i64::MAX as u64 + 1);

        let a = i256::MIN;
        assert!(a.to_i64().is_none());
        assert!(a.to_u64().is_none());

        let a = i256::from_i128(i128::MIN);
        assert!(a.to_i64().is_none());
        assert!(a.to_u64().is_none());

        let a = i256::from_i128(i64::MIN as i128);
        assert_eq!(a.to_i64().unwrap(), i64::MIN);
        assert!(a.to_u64().is_none());

        let a = i256::from_i128(i64::MIN as i128 - 1);
        assert!(a.to_i64().is_none());
        assert!(a.to_u64().is_none());

        // values whose two 64-bit halves agree in sign but exceed i64/u64
        // https://github.com/apache/arrow-rs/issues/10855
        let a = i256::from_i128((1i128 << 64) + 5);
        assert!(a.to_i64().is_none());
        assert!(a.to_u64().is_none());
        assert!(a.to_i32().is_none());
        assert!(a.to_i8().is_none());

        let a = i256::from_i128(-((1i128 << 64) + 5));
        assert!(a.to_i64().is_none());
        assert!(a.to_u64().is_none());
        assert!(a.to_i32().is_none());
        assert!(a.to_i8().is_none());

        let a = i256::from_i128(u64::MAX as i128);
        assert!(a.to_i64().is_none());
        assert_eq!(a.to_u64().unwrap(), u64::MAX);

        let a = i256::from_parts(5, 1);
        assert!(a.to_i64().is_none());
        assert!(a.to_u64().is_none());

        let a = i256::from_parts(u64::MAX as u128 + 5, 0);
        assert!(a.to_i64().is_none());
        assert!(a.to_u64().is_none());

        // `to_i128` and `to_u128` at and one past each bound of the 64- and 128-bit types,
        // and `-u128::MAX`, whose high half is -1 and low half is 1
        // https://github.com/apache/arrow-rs/issues/12646
        let vals = [
            BigInt::from(0),
            BigInt::from(-1),
            BigInt::from(i64::MAX),
            BigInt::from(i64::MAX) + 1,
            BigInt::from(i64::MIN),
            BigInt::from(i64::MIN) - 1,
            BigInt::from(u64::MAX),
            BigInt::from(u64::MAX) + 1,
            BigInt::from(i128::MAX),
            BigInt::from(i128::MAX) + 1,
            BigInt::from(i128::MIN),
            BigInt::from(i128::MIN) - 1,
            BigInt::from(u128::MAX),
            BigInt::from(u128::MAX) + 1,
            -BigInt::from(u128::MAX),
        ];
        for v in vals {
            let (a, overflow) = i256::from_bigint_with_overflow(v.clone());
            assert!(!overflow);
            assert_eq!(ToPrimitive::to_i128(&a), v.to_i128(), "{v}");
            assert_eq!(ToPrimitive::to_u128(&a), v.to_u128(), "{v}");
        }
    }

    #[test]
    fn test_i256_as_i128() {
        let a = i256::from_i128(i128::MAX).wrapping_add(i256::from_i128(1));
        let i128 = a.as_i128();
        assert_eq!(i128, i128::MIN);

        let a = i256::from_i128(i128::MAX).wrapping_add(i256::from_i128(2));
        let i128 = a.as_i128();
        assert_eq!(i128, i128::MIN + 1);

        let a = i256::from_i128(i128::MIN).wrapping_sub(i256::from_i128(1));
        let i128 = a.as_i128();
        assert_eq!(i128, i128::MAX);

        let a = i256::from_i128(i128::MIN).wrapping_sub(i256::from_i128(2));
        let i128 = a.as_i128();
        assert_eq!(i128, i128::MAX - 1);
    }

    #[test]
    fn test_string_roundtrip() {
        let roundtrip_cases = [
            i256::ZERO,
            i256::ONE,
            i256::MINUS_ONE,
            i256::from_i128(123456789),
            i256::from_i128(-123456789),
            i256::from_i128(i128::MIN),
            i256::from_i128(i128::MAX),
            i256::MIN,
            i256::MAX,
        ];
        for case in roundtrip_cases {
            let formatted = case.to_string();
            let back: i256 = formatted.parse().unwrap();
            assert_eq!(case, back);
        }
    }

    #[test]
    fn test_display_and_debug_formatting() {
        for v in [0_i128, 1, -1, 42, -42, i128::MAX, i128::MIN] {
            let val = i256::from_i128(v);
            assert_eq!(format!("{val:10}"), format!("{v:10}"));
            assert_eq!(format!("{val:10?}"), format!("{v:10?}"));
            assert_eq!(format!("{val:<10}"), format!("{v:<10}"));
            assert_eq!(format!("{val:>10}"), format!("{v:>10}"));
            assert_eq!(format!("{val:^10}"), format!("{v:^10}"));
            assert_eq!(format!("{val:*<10}"), format!("{v:*<10}"));
            assert_eq!(format!("{val:*>10}"), format!("{v:*>10}"));
            assert_eq!(format!("{val:*^10}"), format!("{v:*^10}"));
            assert_eq!(format!("{val:*^10?}"), format!("{v:*^10?}"));
            assert_eq!(format!("{val:+}"), format!("{v:+}"));
            assert_eq!(format!("{val:+?}"), format!("{v:+?}"));
            assert_eq!(format!("{val:+10}"), format!("{v:+10}"));
            assert_eq!(format!("{val:+010}"), format!("{v:+010}"));
            assert_eq!(format!("{val:+010?}"), format!("{v:+010?}"));
            assert_eq!(format!("{val:010}"), format!("{v:010}"));
            assert_eq!(format!("{val:010?}"), format!("{v:010?}"));
            assert_eq!(format!("{val:#}"), format!("{v:#}"));
            assert_eq!(format!("{val:#?}"), format!("{v:#?}"));
            assert_eq!(format!("{val:2}"), format!("{v:2}"));
            assert_eq!(format!("{val:02}"), format!("{v:02}"));
        }

        let ten_pow_38 = i256::from_i128(10_i128.pow(38));
        let q_min = ten_pow_38.wrapping_mul(i256::from_i128(i128::MIN));
        let r_max = ten_pow_38.wrapping_sub(i256::ONE);
        let large_cases = [
            i256::from_i128(i128::MAX) + i256::ONE,
            ten_pow_38.wrapping_mul(i256::from_i128(-1_000_000_000_000)),
            q_min.wrapping_sub(r_max),
            i256::MAX,
            i256::MIN,
        ];

        for val in large_cases {
            let expected = BigInt::from_signed_bytes_le(&val.to_le_bytes());
            assert_eq!(format!("{val:82}"), format!("{expected:82}"));
            assert_eq!(format!("{val:<82}"), format!("{expected:<82}"));
            assert_eq!(format!("{val:^82}"), format!("{expected:^82}"));
            assert_eq!(format!("{val:*>82}"), format!("{expected:*>82}"));
            assert_eq!(format!("{val:*>82?}"), format!("{expected:*>82}"));
            assert_eq!(format!("{val:+}"), format!("{expected:+}"));
            assert_eq!(format!("{val:+082}"), format!("{expected:+082}"));
            assert_eq!(format!("{val:+082?}"), format!("{expected:+082}"));
            assert_eq!(format!("{val:082}"), format!("{expected:082}"));
            assert_eq!(format!("{val:#}"), format!("{expected:#}"));
            assert_eq!(format!("{val:#?}"), format!("{expected:#}"));
            assert_eq!(format!("{val:77}"), format!("{expected:77}"));
        }
    }

    #[test]
    fn test_display_matches_bigint() {
        let ten_pow_38 = i256::from_i128(10_i128.pow(38));
        let ten_pow_76 = ten_pow_38.wrapping_mul(ten_pow_38);
        // Values that have a max/min 128-bit quotient when divided by 10^38
        let q_max = ten_pow_38.wrapping_mul(i256::from_i128(i128::MAX));
        let q_min = ten_pow_38.wrapping_mul(i256::from_i128(i128::MIN));
        let r_max = ten_pow_38.wrapping_sub(i256::ONE);
        let mut cases = vec![
            i256::ZERO,
            i256::ONE,
            i256::MINUS_ONE,
            i256::from_i128(i128::MAX),
            i256::from_i128(i128::MIN),
            i256::from_i128(i128::MAX).wrapping_add(i256::ONE),
            i256::from_i128(i128::MIN).wrapping_sub(i256::ONE),
            ten_pow_38,
            ten_pow_38.wrapping_sub(i256::ONE),
            ten_pow_38.wrapping_neg(),
            ten_pow_76,
            ten_pow_76.wrapping_neg(),
            ten_pow_76.wrapping_add(i256::ONE),
            i256::MAX,
            i256::MIN,
            i256::MIN.wrapping_add(i256::ONE),
            // The smallest Decimal256(76) value
            ten_pow_76.wrapping_sub(i256::ONE).wrapping_neg(),
            // cases for one division in Display
            q_max.wrapping_add(r_max),
            q_min.wrapping_sub(r_max),
            // cases for two divisions in Display
            q_max.wrapping_add(ten_pow_38),
            q_min.wrapping_sub(ten_pow_38),
        ];
        // Every digit count, with and without zeros in the lower chunks
        let mut value = i256::ONE;
        while value != i256::ZERO {
            cases.push(value);
            cases.push(value.wrapping_sub(i256::ONE));
            cases.push(value.wrapping_neg());
            value = value.wrapping_mul(i256::from_i128(10));
        }
        for case in cases {
            let expected = BigInt::from_signed_bytes_le(&case.to_le_bytes()).to_string();
            assert_eq!(case.to_string(), expected);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_i256_display_fuzz() {
        let mut rng = StdRng::seed_from_u64(42);

        for _ in 0..1000 {
            // The shift spreads the values over every digit count
            let case = i256::from_le_bytes(rng.random()) >> rng.random_range(0..=255u8);
            let expected = BigInt::from_signed_bytes_le(&case.to_le_bytes()).to_string();
            assert_eq!(case.to_string(), expected);
        }
    }

    #[test]
    fn test_from_string() {
        let cases = [
            (
                "000000000000000000000000000000000000000011",
                Some(i256::from_i128(11)),
            ),
            (
                "-000000000000000000000000000000000000000011",
                Some(i256::from_i128(-11)),
            ),
            (
                "-0000000000000000000000000000000000000000123456789",
                Some(i256::from_i128(-123456789)),
            ),
            ("-", None),
            ("+", None),
            ("--1", None),
            ("-+1", None),
            ("000000000000000000000000000000000000000", Some(i256::ZERO)),
            ("0000000000000000000000000000000000000000-11", None),
            ("11-1111111111111111111111111111111111111", None),
            (
                "115792089237316195423570985008687907853269984665640564039457584007913129639936",
                None,
            ),
        ];
        for (case, expected) in cases {
            assert_eq!(i256::from_string(case), expected)
        }
    }

    #[expect(clippy::op_ref)]
    fn test_reference_op(il: i256, ir: i256) {
        let r1 = il + ir;
        let r2 = &il + ir;
        let r3 = il + &ir;
        let r4 = &il + &ir;
        assert_eq!(r1, r2);
        assert_eq!(r1, r3);
        assert_eq!(r1, r4);

        let r1 = il - ir;
        let r2 = &il - ir;
        let r3 = il - &ir;
        let r4 = &il - &ir;
        assert_eq!(r1, r2);
        assert_eq!(r1, r3);
        assert_eq!(r1, r4);

        let r1 = il * ir;
        let r2 = &il * ir;
        let r3 = il * &ir;
        let r4 = &il * &ir;
        assert_eq!(r1, r2);
        assert_eq!(r1, r3);
        assert_eq!(r1, r4);

        let r1 = il / ir;
        let r2 = &il / ir;
        let r3 = il / &ir;
        let r4 = &il / &ir;
        assert_eq!(r1, r2);
        assert_eq!(r1, r3);
        assert_eq!(r1, r4);
    }

    #[test]
    fn test_i256_reference_op() {
        let candidates = [
            i256::ONE,
            i256::MINUS_ONE,
            i256::from_i128(2),
            i256::from_i128(-2),
            i256::from_i128(3),
            i256::from_i128(-3),
        ];

        for il in candidates {
            for ir in candidates {
                test_reference_op(il, ir)
            }
        }
    }

    #[test]
    fn test_i256_to_f64_midpoint_rounding() {
        // Regression test for #11314: the value is one above the binary64 midpoint.
        let integer = (1_i128 << 63) + 1024 + 1;
        assert_eq!(
            i256::from_i128(integer).to_f64().unwrap().to_bits(),
            (integer as f64).to_bits()
        );

        let two = i256::from(2);
        // Binary64 has a 53-bit significand: inside [2^e, 2^(e+1)) adjacent values
        // are 2^(e-52) apart, so the exact tie is 2^(e-53) above 2^e. Ties are where
        // #11314 rounded the wrong way. Start at 53 (below that the midpoint is not
        // an integer) and stop at 254 (2^255 overflows i256).
        for exponent in 53..=254 {
            let midpoint = two.wrapping_pow(exponent) + two.wrapping_pow(exponent - 53);
            for delta in -2_i64..=2 {
                for value in [
                    midpoint + i256::from(delta),
                    -(midpoint + i256::from(delta)),
                ] {
                    let expected: f64 = value.to_string().parse().unwrap();
                    assert_eq!(
                        value.to_f64().unwrap().to_bits(),
                        expected.to_bits(),
                        "i256 {value} should round to nearest"
                    );
                }
            }
        }
    }

    #[test]
    fn test_i256_to_f32_midpoint_rounding() {
        // One above a binary32 midpoint: rounding via `f64` first picks the wrong `f32`.
        let integer = (1_i128 << 53) + (1 << 29) + 1;
        assert_eq!(
            i256::from_i128(integer).to_f32().unwrap().to_bits(),
            (integer as f32).to_bits()
        );

        let two = i256::from(2);
        // The tie sits 2^(e-24) above 2^e. Start at e = 24 (below it the tie is not an integer)
        // and stop at 254 (2^255 overflows `i256`). Past 2^128 the result is infinity.
        for exponent in 24..=254 {
            let midpoint = two.wrapping_pow(exponent) + two.wrapping_pow(exponent - 24);
            for delta in -2_i64..=2 {
                for value in [
                    midpoint + i256::from(delta),
                    -(midpoint + i256::from(delta)),
                ] {
                    let expected: f32 = value.to_string().parse().unwrap();
                    assert_eq!(
                        value.to_f32().unwrap().to_bits(),
                        expected.to_bits(),
                        "i256 {value} should round to nearest"
                    );
                }
            }
        }

        for value in [i256::MIN, i256::MAX, i256::MINUS_ONE, i256::ZERO, i256::ONE] {
            let expected: f32 = value.to_string().parse().unwrap();
            assert_eq!(value.to_f32().unwrap().to_bits(), expected.to_bits());
        }
    }

    #[test]
    fn test_i256_to_f64_fuzz() {
        // `to_string().parse::<f64>()` is a correctly rounded decimal-to-binary oracle.
        for value in [i256::MIN, i256::MAX, i256::MINUS_ONE, i256::ZERO, i256::ONE] {
            let expected: f64 = value.to_string().parse().unwrap();
            assert_eq!(value.to_f64().unwrap().to_bits(), expected.to_bits());
        }

        let mut rng = StdRng::seed_from_u64(42);
        for _ in 0..1_000 {
            let low = u128::from(rng.random::<u64>()) | (u128::from(rng.random::<u64>()) << 64);
            let high = u128::from(rng.random::<u64>()) | (u128::from(rng.random::<u64>()) << 64);
            let value = i256::from_parts(low, high as i128);
            let expected: f64 = value.to_string().parse().unwrap();
            assert_eq!(value.to_f64().unwrap().to_bits(), expected.to_bits());
        }
    }

    #[test]
    fn test_decimal256_to_f64_typical_values() {
        let v = i256::from_i128(42_i128);
        assert_eq!(v.to_f64().unwrap(), 42.0);

        let v = i256::from_i128(-123456789012345678i128);
        assert_eq!(v.to_f64().unwrap(), -123_456_789_012_345_680.0);

        let v = i256::from_string("0").unwrap();
        assert_eq!(v.to_f64().unwrap(), 0.0);

        let v = i256::from_string("1").unwrap();
        assert_eq!(v.to_f64().unwrap(), 1.0);

        let mut rng = rng();
        for _ in 0..10 {
            let f64_value =
                (rng.random_range(i128::MIN..i128::MAX) as f64) * rng.random_range(0.0..1.0);
            let big = i256::from_f64(f64_value).unwrap();
            assert_eq!(big.to_f64().unwrap(), f64_value);
        }
    }

    #[test]
    fn test_decimal256_to_f64_large_positive_value() {
        let max_f = f64::MAX;
        let big = i256::from_f64(max_f * 2.0).unwrap_or(i256::MAX);
        let out = big.to_f64().unwrap();
        assert!(out.is_finite() && out.is_sign_positive());
    }

    #[test]
    fn test_decimal256_to_f64_large_negative_value() {
        let max_f = f64::MAX;
        let big_neg = i256::from_f64(-(max_f * 2.0)).unwrap_or(i256::MIN);
        let out = big_neg.to_f64().unwrap();
        assert!(out.is_finite() && out.is_sign_negative());
    }

    #[test]
    fn test_num_traits() {
        let value = i256::from_i128(-5);
        assert_eq!(
            <i256 as CheckedNeg>::checked_neg(&value),
            Some(i256::from(5))
        );

        assert_eq!(
            <i256 as CheckedAdd>::checked_add(&value, &value),
            Some(i256::from(-10))
        );

        assert_eq!(
            <i256 as CheckedSub>::checked_sub(&value, &value),
            Some(i256::from(0))
        );

        assert_eq!(
            <i256 as CheckedMul>::checked_mul(&value, &value),
            Some(i256::from(25))
        );

        assert_eq!(
            <i256 as CheckedDiv>::checked_div(&value, &value),
            Some(i256::from(1))
        );

        assert_eq!(
            <i256 as CheckedRem>::checked_rem(&value, &value),
            Some(i256::from(0))
        );

        assert_eq!(
            <i256 as WrappingAdd>::wrapping_add(&value, &value),
            i256::from(-10)
        );

        assert_eq!(
            <i256 as WrappingSub>::wrapping_sub(&value, &value),
            i256::from(0)
        );

        assert_eq!(
            <i256 as WrappingMul>::wrapping_mul(&value, &value),
            i256::from(25)
        );

        assert_eq!(<i256 as WrappingNeg>::wrapping_neg(&value), i256::from(5));

        // A single check for wrapping behavior, rely on trait implementation for others
        let result = <i256 as WrappingAdd>::wrapping_add(&i256::MAX, &i256::ONE);
        assert_eq!(result, i256::MIN);

        // Saturating operations
        assert_eq!(i256::MAX.saturating_add(&i256::ONE), i256::MAX);
        assert_eq!(i256::MIN.saturating_sub(&i256::ONE), i256::MIN);
        assert_eq!(i256::MIN.saturating_add(&i256::MINUS_ONE), i256::MIN);
        assert_eq!(i256::MAX.saturating_sub(&i256::MINUS_ONE), i256::MAX);
        assert_eq!(i256::MAX.saturating_mul(&i256::MAX), i256::MAX);
        assert_eq!(i256::MAX.saturating_mul(&i256::MIN), i256::MIN);
        assert_eq!(i256::MIN.saturating_mul(&i256::MAX), i256::MIN);
        assert_eq!(i256::MIN.saturating_mul(&i256::MIN), i256::MAX);
        assert_eq!(i256::MIN.saturating_mul(&i256::ONE), i256::MIN);
        assert_eq!(i256::MIN.saturating_mul(&i256::MINUS_ONE), i256::MAX);
        assert_eq!(
            i256::from(20).saturating_add(&i256::from(5)),
            i256::from(25)
        );
        assert_eq!(
            i256::from(20).saturating_sub(&i256::from(5)),
            i256::from(15)
        );
        assert_eq!(
            i256::from(20).saturating_mul(&i256::from(5)),
            i256::from(100)
        );

        // Mul-add
        assert_eq!(
            i256::from(20).mul_add(i256::from(5), i256::from(10)),
            i256::from(110)
        );

        let mut mul_add_value = i256::from(20);
        mul_add_value.mul_add_assign(i256::from(5), i256::from(10));
        assert_eq!(mul_add_value, i256::from(110));

        let value = i256::from(-5);
        assert_eq!(<i256 as Signed>::abs(&value), i256::from(5));

        assert_eq!(<i256 as One>::one(), i256::from(1));
        assert_eq!(<i256 as Zero>::zero(), i256::from(0));

        assert_eq!(<i256 as Bounded>::min_value(), i256::MIN);
        assert_eq!(<i256 as Bounded>::max_value(), i256::MAX);

        // Bitwise not
        assert_eq!(!i256::ZERO, i256::MINUS_ONE);
        assert_eq!(!i256::MINUS_ONE, i256::ZERO);
        assert_eq!(!i256::ONE, i256::from_parts(u128::MAX - 1, -1));
    }

    #[test]
    fn test_from_primitive() {
        let actual: [Option<i256>; 14] = [
            FromPrimitive::from_i8(10),
            FromPrimitive::from_i16(10),
            FromPrimitive::from_i32(10),
            FromPrimitive::from_i64(10),
            FromPrimitive::from_i128(10),
            FromPrimitive::from_isize(10),
            FromPrimitive::from_u8(10),
            FromPrimitive::from_u16(10),
            FromPrimitive::from_u32(10),
            FromPrimitive::from_u64(10),
            FromPrimitive::from_u128(10),
            FromPrimitive::from_usize(10),
            FromPrimitive::from_f32(10.0),
            FromPrimitive::from_f64(10.0),
        ];
        assert_eq!(actual, [Some(i256::from_i128(10)); 14]);
    }

    #[test]
    fn test_from_primitive_larger_64bit() {
        // Test that a default num_traits 64-bit implementation doesn't take over
        // `i256` custom 256-bit implementation
        let actual: [Option<i256>; 6] = [
            FromPrimitive::from_i128(i128::MIN),
            FromPrimitive::from_i128(i128::MAX),
            FromPrimitive::from_u128(u128::MAX),
            FromPrimitive::from_f32(1e30),
            FromPrimitive::from_f64(1e30),
            FromPrimitive::from_f64(-1e30),
        ];
        let expected = [
            i256::from_i128(i128::MIN),
            i256::from_i128(i128::MAX),
            i256::from_parts(u128::MAX, 0),
            i256::from_i128(1e30_f32 as i128),
            i256::from_i128(1e30_f64 as i128),
            i256::from_i128(-1e30_f64 as i128),
        ]
        .map(Some);
        assert_eq!(actual, expected);
    }

    #[should_panic(expected = "rhs overflow for shift")]
    #[test]
    fn test_shl_panic_on_arg_overflow() {
        let value = i256::from(123);
        let rhs = std::hint::black_box(500);
        let _ = value << rhs;
    }

    #[test]
    fn test_numtraits_from_str_radix() {
        assert_eq!(
            i256::from_str_radix("123456789", 10).expect("parsed"),
            i256::from(123456789)
        );
        assert_eq!(
            i256::from_str_radix("0", 10).expect("parsed"),
            i256::from(0)
        );
        assert!(i256::from_str_radix("abc", 10).is_err());
        assert!(i256::from_str_radix("0", 16).is_err());
    }

    #[test]
    fn test_leading_zeros() {
        // Without high part
        assert_eq!(i256::from(0).leading_zeros(), 256);
        assert_eq!(i256::from(1).leading_zeros(), 256 - 1);
        assert_eq!(i256::from(16).leading_zeros(), 256 - 5);
        assert_eq!(i256::from(17).leading_zeros(), 256 - 5);

        // With high part
        assert_eq!(i256::from_parts(2, 16).leading_zeros(), 128 - 5);
        assert_eq!(i256::from_parts(2, i128::MAX).leading_zeros(), 1);

        assert_eq!(i256::MAX.leading_zeros(), 1);
        assert_eq!(i256::from(-1).leading_zeros(), 0);
    }

    #[test]
    fn test_trailing_zeros() {
        // Without high part
        assert_eq!(i256::from(0).trailing_zeros(), 256);
        assert_eq!(i256::from(2).trailing_zeros(), 1);
        assert_eq!(i256::from(16).trailing_zeros(), 4);
        assert_eq!(i256::from(17).trailing_zeros(), 0);
        // With high part
        assert_eq!(i256::from_parts(0, i128::MAX).trailing_zeros(), 128);
        assert_eq!(i256::from_parts(0, 16).trailing_zeros(), 128 + 4);
        assert_eq!(i256::from_parts(2, i128::MAX).trailing_zeros(), 1);

        assert_eq!(i256::MAX.trailing_zeros(), 0);
        assert_eq!(i256::from(-1).trailing_zeros(), 0);
    }

    #[test]
    fn test_ilog() {
        let value = i256::from(128);

        // log2
        assert_eq!(value.ilog(i256::from(2)), 7);
        assert_eq!(value.ilog2(), 7);

        // log10
        assert_eq!(value.ilog(i256::from(10)), 2);
        assert_eq!(value.ilog10(), 2);

        // negative base
        assert_eq!(value.checked_ilog(i256::from(-2)), None);
        assert_eq!(value.checked_ilog(i256::from(-10)), None);
        assert_eq!(value.checked_ilog(i256::from(0)), None);
        assert_eq!(value.checked_ilog(i256::from(1)), None);

        // negative self
        let neg_value = i256::from(-128);
        assert_eq!(neg_value.checked_ilog(i256::from(2)), None);
        assert_eq!(neg_value.checked_ilog(i256::from(10)), None);
        assert_eq!(neg_value.checked_ilog10(), None);
        assert_eq!(neg_value.checked_ilog2(), None);

        // zero self
        assert_eq!(i256::ZERO.checked_ilog(i256::from(2)), None);
        assert_eq!(i256::ZERO.checked_ilog(i256::from(10)), None);
        assert_eq!(i256::ZERO.checked_ilog10(), None);
        assert_eq!(i256::ZERO.checked_ilog2(), None);

        // self == base, matches std: `n.ilog(n) == 1`
        assert_eq!(i256::from(2).checked_ilog(i256::from(2)), Some(1));
        assert_eq!(i256::from(3).checked_ilog(i256::from(3)), Some(1));
        assert_eq!(i256::from(5).checked_ilog(i256::from(5)), Some(1));
        assert_eq!(i256::from(1000).checked_ilog(i256::from(1000)), Some(1));
        assert_eq!(i256::from(2).checked_ilog2(), Some(1));
        assert_eq!(i256::from(2).ilog2(), 1);
        // base 10 goes through the checked_ilog10 fast path
        assert_eq!(i256::from(10).checked_ilog(i256::from(10)), Some(1));

        // self < base is 0
        assert_eq!(i256::from(3).checked_ilog(i256::from(5)), Some(0));

        // cross-check small results (0 and 1) against u128::ilog
        for base in [2i64, 3, 5, 7, 1000] {
            for v in 1i64..64 {
                let want = (v as u128).ilog(base as u128);
                assert_eq!(
                    i256::from(v).checked_ilog(i256::from(base)),
                    Some(want),
                    "checked_ilog({v}, {base})"
                );
            }
        }

        let value = i256::from_parts(100000000, 1234);
        assert_eq!(value.checked_ilog(i256::from(10)), Some(41));
        assert_eq!(value.checked_ilog10(), Some(41));

        // Large i256 values
        let large = i256::from_parts(100000000, i128::MAX);
        // log2 of 2 powered to approximately 255 should be 254
        assert_eq!(large.checked_ilog(i256::from(2)), Some(254));

        // log10(large)=76
        assert_eq!(large.checked_ilog(i256::from(10)), Some(76));
        assert_eq!(large.checked_ilog10(), Some(76));

        // log5(large)
        assert_eq!(large.checked_ilog(i256::from(5)), Some(109));

        // Maximum representable value is 2^254
        assert!(i256::from(2).checked_pow(255).is_none());
        let value = i256::from(2).checked_pow(254).expect("construct");
        assert_eq!(value.checked_ilog(i256::from(2)), Some(254));

        // Logarithm of a maximum representable value is 254
        assert_eq!(i256::MAX.checked_ilog(i256::from(2)), Some(254));
    }

    #[test]
    fn test_ilog10() {
        // Edge cases
        assert_eq!(i256::ZERO.checked_ilog10(), None);
        assert_eq!(i256::MINUS_ONE.checked_ilog10(), None);
        assert_eq!(i256::MAX.checked_ilog10(), Some(76));
        assert_eq!(i256::from(10).checked_ilog10(), Some(1));

        // small values
        assert_eq!(i256::from(1).checked_ilog10(), Some(0));
        assert_eq!(i256::from(9).checked_ilog10(), Some(0));

        // case with high == 0
        assert_eq!(i256::from(100).checked_ilog10(), Some(2));
        // case with high == 0 and full low
        assert_eq!(i256::from_parts(u128::MAX, 0).checked_ilog10(), Some(38));

        // case with high > 0
        assert_eq!(i256::from_parts(0, 1).checked_ilog10(), Some(38));

        // case with non-null high and low, slow branch
        let pow50 = i256::from(10).checked_pow(50).unwrap();
        assert_eq!(pow50.checked_ilog10(), Some(50));

        // case with non-null high and low, fast branch
        let pow64 = i256::from(10).checked_pow(64).unwrap();
        assert_eq!(pow64.checked_ilog10(), Some(64));
    }

    #[test]
    #[should_panic(expected = "ilog10 overflow")]
    fn test_ilog10_zero_panics() {
        let _ = i256::ZERO.ilog10();
    }

    #[test]
    #[should_panic(expected = "ilog overflow")]
    fn test_ilog_zero_panics() {
        let _ = i256::ZERO.ilog(i256::from(5));
    }

    #[test]
    #[should_panic(expected = "ilog2 overflow")]
    fn test_ilog2_zero_panics() {
        let _ = i256::ZERO.ilog2();
    }
}
