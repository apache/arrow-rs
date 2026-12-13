// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::cmp::Ordering;
use std::marker::PhantomData;
use std::sync::Arc;

use arrow_array::builder::PrimitiveBuilder;
use arrow_array::{ArrayRef, ArrowPrimitiveType};
use arrow_cast::parse::Parser;
use arrow_schema::{ArrowError, DataType};
use half::f16;
use num_traits::NumCast;

use crate::reader::tape::{Tape, TapeElement};
use crate::reader::{ArrayDecoder, DecoderContext};

/// A trait for JSON-specific primitive parsing logic
///
/// According to the specification unquoted fields should be parsed as a double-precision
/// floating point numbers, including scientific representation such as `2e3`
///
/// In practice, it is common to serialize numbers outside the range of an `f64` and expect
/// them to round-trip correctly. As such when parsing integers we first parse as the integer
/// and fallback to parsing as a floating point if this fails
trait ParseJsonNumber: Sized + NumCast {
    fn parse(s: &[u8]) -> Option<Self>;

    fn from_f64(v: f64) -> Option<Self> {
        NumCast::from(v)
    }
}

macro_rules! primitive_parse {
    ($($t:ty),+) => {
        $(impl ParseJsonNumber for $t {
            fn parse(s: &[u8]) -> Option<Self> {
                match lexical_core::parse::<Self>(s) {
                    Ok(f) => Some(f),
                    Err(_) => lexical_core::parse::<f64>(s).ok().and_then(NumCast::from),
                }
            }
        })+
    };
}

primitive_parse!(i8, i16, i32, i64, u8, u16, u32, u64);

/// Rounds `v` to `f32` using round-to-odd so the subsequent `f32 -> f16`
/// conversion performs the only rounding (`half`'s `NumCast` converts via `f32`
/// and `f16::from_f64` double-rounds with F16C / truncates low bits in fallback).
fn f64_to_f16(v: f64) -> f16 {
    let nearest = v as f32;
    if v.is_nan() || (nearest as f64) == v {
        return f16::from_f32(nearest);
    }
    let toward_zero = if (nearest as f64).abs() > v.abs() {
        f32::from_bits(nearest.to_bits() - 1)
    } else {
        nearest
    };
    f16::from_f32(f32::from_bits(toward_zero.to_bits() | 1))
}

/// If `abs_v` is an exact midpoint between two adjacent `f16` values (including
/// subnormals down to `2^-25` and the overflow threshold `65520.0`), returns
/// `(m, e)` such that `abs_v == m * 2^e` with odd `m` and `-25 <= e <= 4`.
fn f16_midpoint(abs_v: f64) -> Option<(u128, i32)> {
    let bits = abs_v.to_bits();
    let be = ((bits >> 52) & 0x7ff) as i32;
    if !(998..=1038).contains(&be) {
        return None;
    }
    let sig = (1u64 << 52) | (bits & ((1u64 << 52) - 1));
    let shift = if be >= 1009 { 41 } else { (1050 - be) as u32 };
    if (sig & ((1u64 << (shift + 1)) - 1)) != (1u64 << shift) {
        return None;
    }
    Some(((sig >> shift) as u128, (be - 1023) - (52 - shift as i32)))
}

/// Compares the magnitude of a valid finite decimal number `s` against the
/// exact midpoint `m * 2^e` (`1 <= m <= 4095`, `-25 <= e <= 4`).
fn cmp_decimal_to_midpoint(s: &[u8], m: u128, e: i32) -> Ordering {
    // Convert M = m * 2^e to exact decimal digits (max 4095 * 5^25 ≈ 1.22e21).
    let (mut tmp, scale) = if e >= 0 {
        (m << (e as u32), 0i64)
    } else {
        (m * 5u128.pow((-e) as u32), -e as i64)
    };
    let mut buf = [0u8; 32];
    let mut pos = buf.len();
    while tmp > 0 {
        pos -= 1;
        buf[pos] = b'0' + (tmp % 10) as u8;
        tmp /= 10;
    }
    let raw = &buf[pos..];
    let m_exp10 = (raw.len() as i64 - 1) - scale;
    let m_end = raw.iter().rposition(|&b| b != b'0').map_or(1, |i| i + 1);
    let m_digits = &raw[..m_end];

    let s = s
        .strip_prefix(b"-")
        .or_else(|| s.strip_prefix(b"+"))
        .unwrap_or(s);
    let (mantissa, exp) = match s.iter().position(|&b| b == b'e' || b == b'E') {
        Some(i) => (
            &s[..i],
            std::str::from_utf8(&s[i + 1..])
                .ok()
                .and_then(|e| e.parse::<i64>().ok())
                .unwrap_or(0),
        ),
        None => (s, 0),
    };

    let int_len = mantissa
        .iter()
        .position(|&b| b == b'.')
        .unwrap_or(mantissa.len());
    let Some(first_nz) = mantissa.iter().position(|&b| (b'1'..=b'9').contains(&b)) else {
        return Ordering::Less;
    };
    let place = if first_nz < int_len {
        (int_len - 1 - first_nz) as i64
    } else {
        -((first_nz - int_len) as i64)
    };

    exp.saturating_add(place).cmp(&m_exp10).then_with(|| {
        let mut s_digits = mantissa[first_nz..].iter().copied().filter(|&b| b != b'.');
        for &md in m_digits {
            let ord = s_digits.next().unwrap_or(b'0').cmp(&md);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        if s_digits.any(|b| b != b'0') {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    })
}

/// Parses a JSON number into `f16` with a single IEEE-754 round-to-nearest-even.
///
/// Every `f16` midpoint is exact in `f64`, so parsing to `f64` first can only
/// mis-round when the `f64` lands on an exact `f16` midpoint.
fn parse_f16(s: &[u8]) -> Option<f16> {
    let v = lexical_core::parse::<f64>(s).ok()?;
    let Some((m, e)) = f16_midpoint(v.abs()) else {
        return Some(f64_to_f16(v));
    };
    let f = v as f32;
    let adjusted = match cmp_decimal_to_midpoint(s, m, e) {
        Ordering::Equal => f,
        Ordering::Greater => f32::from_bits(f.to_bits() + 1),
        Ordering::Less => f32::from_bits(f.to_bits() - 1),
    };
    Some(f16::from_f32(adjusted))
}

impl ParseJsonNumber for f16 {
    fn parse(s: &[u8]) -> Option<Self> {
        parse_f16(s)
    }

    fn from_f64(v: f64) -> Option<Self> {
        Some(f64_to_f16(v))
    }
}

impl ParseJsonNumber for f32 {
    fn parse(s: &[u8]) -> Option<Self> {
        lexical_core::parse::<Self>(s).ok()
    }
}

impl ParseJsonNumber for f64 {
    fn parse(s: &[u8]) -> Option<Self> {
        lexical_core::parse::<Self>(s).ok()
    }
}

pub struct PrimitiveArrayDecoder<P: ArrowPrimitiveType> {
    data_type: DataType,
    ignore_type_conflicts: bool,
    // Invariant and Send
    phantom: PhantomData<fn(P) -> P>,
}

impl<P: ArrowPrimitiveType> PrimitiveArrayDecoder<P> {
    pub fn new(ctx: &DecoderContext, data_type: &DataType) -> Self {
        Self {
            data_type: data_type.clone(),
            ignore_type_conflicts: ctx.ignore_type_conflicts(),
            phantom: Default::default(),
        }
    }
}

impl<P> ArrayDecoder for PrimitiveArrayDecoder<P>
where
    P: ArrowPrimitiveType + Parser,
    P::Native: ParseJsonNumber + NumCast,
{
    fn decode(&mut self, tape: &Tape<'_>, pos: &[u32]) -> Result<ArrayRef, ArrowError> {
        let mut builder =
            PrimitiveBuilder::<P>::with_capacity(pos.len()).with_data_type(self.data_type.clone());
        let d = &self.data_type;

        for p in pos {
            let value = match tape.get(*p) {
                TapeElement::Null => {
                    builder.append_null();
                    continue;
                }
                TapeElement::String(idx) => {
                    let s = tape.get_string(idx);
                    P::parse(s).ok_or_else(|| {
                        ArrowError::JsonError(format!("failed to parse \"{s}\" as {d}"))
                    })
                }
                TapeElement::Number(idx) => {
                    let s = tape.get_string(idx);
                    ParseJsonNumber::parse(s.as_bytes())
                        .ok_or_else(|| ArrowError::JsonError(format!("failed to parse {s} as {d}")))
                }
                TapeElement::F32(v) => {
                    let v = f32::from_bits(v);
                    NumCast::from(v)
                        .ok_or_else(|| ArrowError::JsonError(format!("failed to parse {v} as {d}")))
                }
                TapeElement::I32(v) => NumCast::from(v)
                    .ok_or_else(|| ArrowError::JsonError(format!("failed to parse {v} as {d}"))),
                TapeElement::F64(high) => match tape.get(p + 1) {
                    TapeElement::F32(low) => {
                        let v = f64::from_bits(((high as u64) << 32) | low as u64);
                        ParseJsonNumber::from_f64(v).ok_or_else(|| {
                            ArrowError::JsonError(format!("failed to parse {v} as {d}"))
                        })
                    }
                    _ => unreachable!(),
                },
                TapeElement::I64(high) => match tape.get(p + 1) {
                    TapeElement::I32(low) => {
                        let v = ((high as i64) << 32) | (low as u32) as i64;
                        NumCast::from(v).ok_or_else(|| {
                            ArrowError::JsonError(format!("failed to parse {v} as {d}"))
                        })
                    }
                    _ => unreachable!(),
                },
                _ => Err(tape.error(*p, "primitive")),
            };

            match value {
                Ok(value) => builder.append_value(value),
                Err(_) if self.ignore_type_conflicts => builder.append_null(),
                Err(e) => return Err(e),
            }
        }

        Ok(Arc::new(builder.finish()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg_attr(miri, ignore)] // Iterates over all 31,744 f16 midpoints
    fn test_f16_rounding_all_midpoints() {
        for bits in 0x0000u16..=0x7bffu16 {
            let low = f16::from_bits(bits).to_f64();
            let high = if bits == 0x7bff {
                65536.0
            } else {
                f16::from_bits(bits + 1).to_f64()
            };
            let mid = f64::midpoint(low, high);
            let tie = if bits & 1 == 0 { bits } else { bits + 1 };

            let (m, e) = f16_midpoint(mid).expect("midpoint detected");
            let (val, scale) = if e >= 0 {
                (m << (e as u32), 0usize)
            } else {
                (m * 5u128.pow((-e) as u32), (-e) as usize)
            };
            let exact = format!("{val}e-{scale}");
            let above = format!("{val}00000000000000000001e-{}", scale + 20);
            let below = format!("{}99999999999999999999e-{}", val - 1, scale + 20);

            for (sign, prefix) in [(0u16, ""), (0x8000u16, "-")] {
                let s_mid = if sign == 0 { mid } else { -mid };
                let s_above = if sign == 0 {
                    mid.next_up()
                } else {
                    (-mid).next_down()
                };
                let s_below = if sign == 0 {
                    mid.next_down()
                } else {
                    (-mid).next_up()
                };

                assert_eq!(f64_to_f16(s_mid).to_bits(), tie | sign);
                assert_eq!(f64_to_f16(s_above).to_bits(), (bits + 1) | sign);
                assert_eq!(f64_to_f16(s_below).to_bits(), bits | sign);

                assert_eq!(
                    parse_f16(format!("{prefix}{exact}").as_bytes())
                        .unwrap()
                        .to_bits(),
                    tie | sign
                );
                assert_eq!(
                    parse_f16(format!("{prefix}{above}").as_bytes())
                        .unwrap()
                        .to_bits(),
                    (bits + 1) | sign
                );
                assert_eq!(
                    parse_f16(format!("{prefix}{below}").as_bytes())
                        .unwrap()
                        .to_bits(),
                    bits | sign
                );
            }
        }
    }

    #[test]
    fn test_parse_f16_special_and_edge_cases() {
        let cases: &[(&[u8], u16)] = &[
            (b"0", 0x0000),
            (b"-0.0", 0x8000),
            (b"-1e-500", 0x8000),
            (b"1e500", f16::INFINITY.to_bits()),
            (b"-1e500", f16::NEG_INFINITY.to_bits()),
            (b"Infinity", f16::INFINITY.to_bits()),
            (b"-Infinity", f16::NEG_INFINITY.to_bits()),
            (b"1.000488281250000000001", 0x3c01),
            (b"1.000488281250000000000", 0x3c00),
            (b"1.000488281249999999999", 0x3c00),
            (b"65519.99999999999999999999", f16::MAX.to_bits()),
            (b"65520", f16::INFINITY.to_bits()),
            (b"6552e1", f16::INFINITY.to_bits()),
            (b"65520.00000000000000000001", f16::INFINITY.to_bits()),
            (b"0.0000000298023223876953125", 0x0000),
            (b"0.0000000298023223876953125000001", 0x0001),
        ];
        for &(input, expected) in cases {
            assert_eq!(parse_f16(input).unwrap().to_bits(), expected, "{input:?}");
        }
        assert!(parse_f16(b"NaN").unwrap().is_nan());
        assert!(parse_f16(b"").is_none());
        assert!(parse_f16(b"not_a_number").is_none());
    }
}
