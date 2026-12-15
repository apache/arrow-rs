// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Defines basic arithmetic kernels for `PrimitiveArrays`.
//!
//! These kernels can leverage SIMD if available on your system.  Currently no runtime
//! detection is provided, you should enable the specific SIMD intrinsics using
//! `RUSTFLAGS="-C target-feature=+avx2"` for example.  See the documentation
//! [here](https://doc.rust-lang.org/stable/core/arch/) for more information.

use crate::arity::*;
use crate::numeric::{neg_abs, round_half_away};
use arrow_array::types::*;
use arrow_array::*;
use arrow_buffer::{DivisorI128, DivisorI256, i256};
use arrow_schema::*;
use std::cmp::min;
use std::sync::Arc;

/// Returns the precision and scale of the result of a multiplication of two decimal types,
/// and the divisor for fixed point multiplication.
///
/// The divisor is `None` when it does not fit in an `i256`. A product of two `i128` values is
/// below `10^77 / 2`, so every product then rounds to zero.
fn get_fixed_point_info(
    left: (u8, i8),
    right: (u8, i8),
    required_scale: i8,
) -> Result<(u8, i16, Option<i256>), ArrowError> {
    // Two i8 scales can add up to a value outside i8, such as -80 + -80
    let product_scale = i16::from(left.1) + i16::from(right.1);
    let precision = min(left.0 + right.0 + 1, DECIMAL128_MAX_PRECISION);

    if i16::from(required_scale) > product_scale {
        return Err(ArrowError::ComputeError(format!(
            "Required scale {required_scale} is greater than product scale {product_scale}",
        )));
    }

    // Not negative because of the check above
    let exponent = (product_scale - i16::from(required_scale)).unsigned_abs();
    let divisor = i256::from_i128(10).checked_pow(u32::from(exponent));

    Ok((precision, product_scale, divisor))
}

/// Whether every product of a value of `left` and a value of `right` fits in `i128`. One pass
/// over each side ORs `v ^ (v >> 127)`, which is `v` for `v >= 0` and `-v - 1` otherwise, so
/// every `|v|` is at most `2^b` for the bit length `b` of the result. Products are then at most
/// `2^(b_left + b_right)`, which fits when the bit lengths add up to at most 126. The OR can
/// exceed the largest value by up to 2x, so arrays close to the bound take the `i256` divisor.
/// It includes null slots, which keeps the pass free of the null buffer, so a large value in a
/// null slot sends the batch to the `i256` path
fn products_fit_i128(left: &[i128], right: &[i128]) -> bool {
    let bits = |values: &[i128]| {
        let magnitude = values.iter().fold(0, |acc, &v| acc | (v ^ (v >> 127)));
        128 - magnitude.leading_zeros()
    };
    bits(left) + bits(right) <= 126
}

/// Evaluates `$kernel` with `$round`, a function that returns `a * b / divisor` for two `i128`
/// values, rounded half away from zero, as an `i256`. `divisor` is positive. It builds the
/// divisor once, and when the divisor and every product of `$left` and `$right` fit in `i128`,
/// it multiplies and divides in `i128`. It matches on the divisor's variant before the loop, so
/// the loop doesn't branch on it. A power of ten above 1 is never a power of two, so only
/// `AddIndicator` gets its own arm
macro_rules! with_fixed_point_round {
    ($left:expr, $right:expr, $divisor:expr, |$round:ident| $kernel:expr) => {{
        let divisor: i256 = $divisor;
        let narrow = divisor
            .to_i128()
            .filter(|_| products_fit_i128($left.values(), $right.values()));
        if let Some(d) = narrow {
            let neg_abs_d = neg_abs(d);
            match DivisorI128::new(d) {
                Some(DivisorI128::AddIndicator(div)) => {
                    let $round = move |a: i128, b: i128| {
                        let (q, r) = div.wrapping_div_rem(a.wrapping_mul(b));
                        i256::from_i128(round_half_away(q, r, d, neg_abs_d))
                    };
                    $kernel
                }
                div => {
                    let $round = move |a: i128, b: i128| {
                        let p = a.wrapping_mul(b);
                        let (q, r) = match div {
                            Some(div) => div.wrapping_div_rem(p),
                            None => (p.wrapping_div(d), p.wrapping_rem(d)),
                        };
                        i256::from_i128(round_half_away(q, r, d, neg_abs_d))
                    };
                    $kernel
                }
            }
        } else {
            let neg_abs_d = neg_abs(divisor);
            let product = |a: i128, b: i128| i256::from_i128(a).wrapping_mul(i256::from_i128(b));
            match DivisorI256::new(divisor) {
                Some(DivisorI256::AddIndicator(div)) => {
                    // Without the attribute, LLVM keeps this out of line in the checked kernel's
                    // loop, which costs a call for each value. Stable Rust accepts it on a
                    // block's tail expression but not on a closure bound with `let`
                    let $round = {
                        #[inline(always)]
                        move |a: i128, b: i128| {
                            let (q, r) = div.wrapping_div_rem(product(a, b));
                            round_half_away(q, r, divisor, neg_abs_d)
                        }
                    };
                    $kernel
                }
                div => {
                    let $round = move |a: i128, b: i128| {
                        let p = product(a, b);
                        let (q, r) = match div {
                            Some(div) => div.wrapping_div_rem(p),
                            None => p.wrapping_div_rem(divisor),
                        };
                        round_half_away(q, r, divisor, neg_abs_d)
                    };
                    $kernel
                }
            }
        }
    }};
}

/// Perform `left * right` operation on two decimal arrays. If either left or right value is
/// null then the result is also null.
///
/// This performs decimal multiplication which allows precision loss if an exact representation
/// is not possible for the result, according to the required scale. In the case, the result
/// will be rounded to the required scale.
///
/// If the required scale is greater than the product scale, an error is returned.
/// If it is more than 76 below the product scale, every product rounds to zero.
///
/// This doesn't detect overflow. Once overflowing, the result will wrap around.
///
/// It is implemented for compatibility with precision loss `multiply` function provided by
/// other data processing engines. For multiplication with precision loss detection, use
/// `multiply_dyn` or `multiply_dyn_checked` instead.
pub fn multiply_fixed_point_dyn(
    left: &dyn Array,
    right: &dyn Array,
    required_scale: i8,
) -> Result<ArrayRef, ArrowError> {
    match (left.data_type(), right.data_type()) {
        (DataType::Decimal128(_, _), DataType::Decimal128(_, _)) => {
            let left = left.as_any().downcast_ref::<Decimal128Array>().unwrap();
            let right = right.as_any().downcast_ref::<Decimal128Array>().unwrap();

            multiply_fixed_point(left, right, required_scale).map(|a| Arc::new(a) as ArrayRef)
        }
        (_, _) => Err(ArrowError::CastError(format!(
            "Unsupported data type {}, {}",
            left.data_type(),
            right.data_type()
        ))),
    }
}

/// Perform `left * right` operation on two decimal arrays. If either left or right value is
/// null then the result is also null.
///
/// This performs decimal multiplication which allows precision loss if an exact representation
/// is not possible for the result, according to the required scale. In the case, the result
/// will be rounded to the required scale.
///
/// If the required scale is greater than the product scale, an error is returned.
/// If it is more than 76 below the product scale, every product rounds to zero.
///
/// It is implemented for compatibility with precision loss `multiply` function provided by
/// other data processing engines. For multiplication with precision loss detection, use
/// `multiply` or `multiply_checked` instead.
pub fn multiply_fixed_point_checked(
    left: &PrimitiveArray<Decimal128Type>,
    right: &PrimitiveArray<Decimal128Type>,
    required_scale: i8,
) -> Result<PrimitiveArray<Decimal128Type>, ArrowError> {
    let (precision, product_scale, divisor) = get_fixed_point_info(
        (left.precision(), left.scale()),
        (right.precision(), right.scale()),
        required_scale,
    )?;

    if i16::from(required_scale) == product_scale {
        return try_binary::<_, _, _, Decimal128Type>(left, right, |a, b| a.mul_checked(b))?
            .with_precision_and_scale(precision, required_scale);
    }

    let Some(divisor) = divisor else {
        return try_binary::<_, _, _, Decimal128Type>(left, right, |_, _| Ok(0))?
            .with_precision_and_scale(precision, required_scale);
    };

    // Out of line, so that building the error doesn't keep the closure from being inlined
    #[cold]
    #[inline(never)]
    fn overflow(a: i128, b: i128) -> ArrowError {
        let (a, b) = (i256::from_i128(a), i256::from_i128(b));
        ArrowError::ArithmeticOverflow(format!("Overflow happened on: {a:?} * {b:?}"))
    }

    let product = with_fixed_point_round!(left, right, divisor, |round| {
        try_binary::<_, _, _, Decimal128Type>(
            left,
            right,
            // Without the attribute, LLVM keeps this closure out of line once the `i256` division
            // is inlined into it, which costs a call for each value
            #[inline(always)]
            move |a, b| round(a, b).to_i128().ok_or_else(|| overflow(a, b)),
        )?
    });
    product.with_precision_and_scale(precision, required_scale)
}

/// Perform `left * right` operation on two decimal arrays. If either left or right value is
/// null then the result is also null.
///
/// This performs decimal multiplication which allows precision loss if an exact representation
/// is not possible for the result, according to the required scale. In the case, the result
/// will be rounded to the required scale.
///
/// If the required scale is greater than the product scale, an error is returned.
/// If it is more than 76 below the product scale, every product rounds to zero.
///
/// This doesn't detect overflow. Once overflowing, the result will wrap around.
/// For an overflow-checking variant, use `multiply_fixed_point_checked` instead.
///
/// It is implemented for compatibility with precision loss `multiply` function provided by
/// other data processing engines. For multiplication with precision loss detection, use
/// `multiply` or `multiply_checked` instead.
pub fn multiply_fixed_point(
    left: &PrimitiveArray<Decimal128Type>,
    right: &PrimitiveArray<Decimal128Type>,
    required_scale: i8,
) -> Result<PrimitiveArray<Decimal128Type>, ArrowError> {
    let (precision, product_scale, divisor) = get_fixed_point_info(
        (left.precision(), left.scale()),
        (right.precision(), right.scale()),
        required_scale,
    )?;

    if i16::from(required_scale) == product_scale {
        return binary(left, right, |a, b| a.mul_wrapping(b))?
            .with_precision_and_scale(precision, required_scale);
    }

    let Some(divisor) = divisor else {
        return binary(left, right, |_, _| 0)?.with_precision_and_scale(precision, required_scale);
    };

    let product = with_fixed_point_round!(left, right, divisor, |round| {
        binary::<_, _, _, Decimal128Type>(left, right, move |a, b| round(a, b).as_i128())?
    });
    product.with_precision_and_scale(precision, required_scale)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::numeric::mul;
    use arrow_buffer::NullBuffer;

    #[test]
    fn test_decimal_multiply_allow_precision_loss() {
        // Overflow happening as i128 cannot hold multiplying result.
        // [123456789]
        let a = Decimal128Array::from(vec![123456789000000000000000000])
            .with_precision_and_scale(38, 18)
            .unwrap();

        // [10]
        let b = Decimal128Array::from(vec![10000000000000000000])
            .with_precision_and_scale(38, 18)
            .unwrap();

        let err = mul(&a, &b).unwrap_err();
        assert!(
            err.to_string().contains(
                "Overflow happened on: 123456789000000000000000000 * 10000000000000000000"
            )
        );

        // Allow precision loss.
        let result = multiply_fixed_point_checked(&a, &b, 28).unwrap();
        // [1234567890]
        let expected = Decimal128Array::from(vec![12345678900000000000000000000000000000])
            .with_precision_and_scale(38, 28)
            .unwrap();

        assert_eq!(&expected, &result);
        assert_eq!(
            result.value_as_string(0),
            "1234567890.0000000000000000000000000000"
        );

        // Rounding case
        // [0.000000000000000001, 123456789.555555555555555555, 1.555555555555555555]
        let a = Decimal128Array::from(vec![1, 123456789555555555555555555, 1555555555555555555])
            .with_precision_and_scale(38, 18)
            .unwrap();

        // [1.555555555555555555, 11.222222222222222222, 0.000000000000000001]
        let b = Decimal128Array::from(vec![1555555555555555555, 11222222222222222222, 1])
            .with_precision_and_scale(38, 18)
            .unwrap();

        let result = multiply_fixed_point_checked(&a, &b, 28).unwrap();
        // [
        //    0.0000000000000000015555555556,
        //    1385459527.2345679012071330528765432099,
        //    0.0000000000000000015555555556
        // ]
        let expected = Decimal128Array::from(vec![
            15555555556,
            13854595272345679012071330528765432099,
            15555555556,
        ])
        .with_precision_and_scale(38, 28)
        .unwrap();

        assert_eq!(&expected, &result);

        // Rounded the value "1385459527.234567901207133052876543209876543210".
        assert_eq!(
            result.value_as_string(1),
            "1385459527.2345679012071330528765432099"
        );
        assert_eq!(result.value_as_string(0), "0.0000000000000000015555555556");
        assert_eq!(result.value_as_string(2), "0.0000000000000000015555555556");

        let a = Decimal128Array::from(vec![1230])
            .with_precision_and_scale(4, 2)
            .unwrap();

        let b = Decimal128Array::from(vec![1000])
            .with_precision_and_scale(4, 2)
            .unwrap();

        // Required scale is same as the product of the input scales. Behavior is same as multiply.
        let result = multiply_fixed_point_checked(&a, &b, 4).unwrap();
        assert_eq!(result.precision(), 9);
        assert_eq!(result.scale(), 4);

        let expected = mul(&a, &b).unwrap();
        assert_eq!(expected.as_ref(), &result);

        // Required scale cannot be larger than the product of the input scales.
        let result = multiply_fixed_point_checked(&a, &b, 5).unwrap_err();
        assert!(
            result
                .to_string()
                .contains("Required scale 5 is greater than product scale 4")
        );
    }

    #[test]
    fn test_decimal_multiply_allow_precision_loss_overflow() {
        // [99999999999123456789]
        let a = Decimal128Array::from(vec![99999999999123456789000000000000000000])
            .with_precision_and_scale(38, 18)
            .unwrap();

        // [9999999999910]
        let b = Decimal128Array::from(vec![9999999999910000000000000000000])
            .with_precision_and_scale(38, 18)
            .unwrap();

        let err = multiply_fixed_point_checked(&a, &b, 28).unwrap_err();
        assert!(err.to_string().contains(
            "Overflow happened on: 99999999999123456789000000000000000000 * 9999999999910000000000000000000"
        ));

        let result = multiply_fixed_point(&a, &b, 28).unwrap();
        let expected = Decimal128Array::from(vec![62946009661555981610246871926660136960])
            .with_precision_and_scale(38, 28)
            .unwrap();

        assert_eq!(&expected, &result);
    }

    #[test]
    fn test_decimal_multiply_fixed_point() {
        // [123456789]
        let a = Decimal128Array::from(vec![123456789000000000000000000])
            .with_precision_and_scale(38, 18)
            .unwrap();

        // [10]
        let b = Decimal128Array::from(vec![10000000000000000000])
            .with_precision_and_scale(38, 18)
            .unwrap();

        // `multiply` overflows on this case.
        let err = mul(&a, &b).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Arithmetic overflow: Overflow happened on: 123456789000000000000000000 * 10000000000000000000"
        );

        // Avoid overflow by reducing the scale.
        let result = multiply_fixed_point(&a, &b, 28).unwrap();
        // [1234567890]
        let expected = Decimal128Array::from(vec![12345678900000000000000000000000000000])
            .with_precision_and_scale(38, 28)
            .unwrap();

        assert_eq!(&expected, &result);
        assert_eq!(
            result.value_as_string(0),
            "1234567890.0000000000000000000000000000"
        );
    }

    #[test]
    fn test_decimal_multiply_fixed_point_rounding() {
        // Products below, at and above half for each sign, rounded from scale 1 to scale 0
        let a = Decimal128Array::from(vec![
            Some(14),
            Some(15),
            Some(16),
            Some(-14),
            Some(-15),
            Some(-16),
            Some(25),
            Some(-25),
            None,
        ])
        .with_precision_and_scale(38, 1)
        .unwrap();
        let b = Decimal128Array::from(vec![1, 1, 1, 1, 1, 1, -1, -1, 1])
            .with_precision_and_scale(38, 0)
            .unwrap();
        let expected = Decimal128Array::from(vec![
            Some(1),
            Some(2),
            Some(2),
            Some(-1),
            Some(-2),
            Some(-2),
            Some(-3),
            Some(3),
            None,
        ])
        .with_precision_and_scale(38, 0)
        .unwrap();

        // The slice without the null covers the paths without nulls
        for (a, b, expected) in [
            (a.clone(), b.clone(), expected.clone()),
            (a.slice(0, 8), b.slice(0, 8), expected.slice(0, 8)),
        ] {
            assert_eq!(multiply_fixed_point(&a, &b, 0).unwrap(), expected);
            assert_eq!(multiply_fixed_point_checked(&a, &b, 0).unwrap(), expected);
        }
    }

    #[test]
    fn test_decimal_multiply_fixed_point_required_scale_far_below_product_scale() {
        let a = Decimal128Array::from(vec![Some(0), Some(5), Some(5), Some(i128::MAX), None])
            .with_precision_and_scale(38, 0)
            .unwrap();
        let b = Decimal128Array::from(vec![Some(0), Some(5), Some(-5), Some(i128::MAX), Some(1)])
            .with_precision_and_scale(38, 0)
            .unwrap();

        // 10^76 is the largest power of ten that fits in an i256. Beyond it every product is zero.
        let at_limit = Decimal128Array::from(vec![Some(0), Some(0), Some(0), Some(3), None])
            .with_precision_and_scale(38, -76)
            .unwrap();
        assert_eq!(multiply_fixed_point(&a, &b, -76).unwrap(), at_limit);
        assert_eq!(multiply_fixed_point_checked(&a, &b, -76).unwrap(), at_limit);

        for required_scale in [-77, -100, -128] {
            let expected = Decimal128Array::from(vec![Some(0), Some(0), Some(0), Some(0), None])
                .with_precision_and_scale(38, required_scale)
                .unwrap();
            assert_eq!(
                multiply_fixed_point(&a, &b, required_scale).unwrap(),
                expected
            );
            assert_eq!(
                multiply_fixed_point_checked(&a, &b, required_scale).unwrap(),
                expected
            );
        }

        // The zero branches still check lengths through binary and try_binary
        let empty = Decimal128Array::from(Vec::<i128>::new())
            .with_precision_and_scale(38, 0)
            .unwrap();
        let expected = Decimal128Array::from(Vec::<i128>::new())
            .with_precision_and_scale(38, -77)
            .unwrap();
        assert_eq!(multiply_fixed_point(&empty, &empty, -77).unwrap(), expected);
        assert_eq!(
            multiply_fixed_point_checked(&empty, &empty, -77).unwrap(),
            expected
        );
        for result in [
            multiply_fixed_point(&a, &b.slice(0, 4), -77),
            multiply_fixed_point_checked(&a, &b.slice(0, 4), -77),
        ] {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("arrays of different length")
            );
        }

        // The exponent 76 - -90 does not fit in an i8
        let c = Decimal128Array::from(vec![Some(i128::MIN), None])
            .with_precision_and_scale(38, 38)
            .unwrap();
        let expected = Decimal128Array::from(vec![Some(0), None])
            .with_precision_and_scale(38, -90)
            .unwrap();
        assert_eq!(multiply_fixed_point(&c, &c, -90).unwrap(), expected);
        assert_eq!(multiply_fixed_point_checked(&c, &c, -90).unwrap(), expected);

        // The product scale -80 + -80 does not fit in an i8, and every required scale is above it
        let d = Decimal128Array::from(vec![1_i128])
            .with_precision_and_scale(1, -80)
            .unwrap();
        for result in [
            multiply_fixed_point(&d, &d, -100),
            multiply_fixed_point_checked(&d, &d, -100),
        ] {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("Required scale -100 is greater than product scale -160")
            );
        }
    }

    /// Multiplies `pairs` with `multiply_fixed_point` and `multiply_fixed_point_checked` from
    /// scale 38 times scale 0 to scale `38 - exponent`, so the product is divided by
    /// `10^exponent`, and checks each result against the product computed in `i256` and rounded
    /// half away from zero. It multiplies `pairs` as two arrays, sliced by one value at each end,
    /// with null slots holding `i128::MIN` and `i128::MAX`, which send the array to the `i256`
    /// path, and with null slots holding 0, which keep it on the `i128` path when the pairs fit,
    /// and one pair at a time, because the kernels pick their division per array
    fn check_fixed_point(pairs: &[(i128, i128)], exponent: u32) {
        let d = i256::from_i128(10).pow_wrapping(exponent);
        let expected = |a: i128, b: i128| {
            let p = i256::from_i128(a).wrapping_mul(i256::from_i128(b));
            let (mut q, r) = p.wrapping_div_rem(d);
            let abs_r = if r < i256::ZERO { r.wrapping_neg() } else { r };
            if abs_r >= d.wrapping_sub(abs_r) {
                q = if p < i256::ZERO {
                    q.wrapping_sub(i256::ONE)
                } else {
                    q.wrapping_add(i256::ONE)
                };
            }
            q
        };
        let required_scale = 38 - exponent as i8;
        let check = |left: Decimal128Array, right: Decimal128Array| {
            let left = left.with_precision_and_scale(38, 38).unwrap();
            let right = right.with_precision_and_scale(38, 0).unwrap();
            let want: Vec<_> = left
                .iter()
                .zip(right.iter())
                .map(|(a, b)| Some(expected(a?, b?)))
                .collect();
            let context = format!("{left:?} * {right:?} / 10^{exponent}");
            let wrapping = multiply_fixed_point(&left, &right, required_scale).unwrap();
            let want_wrapping: Vec<_> = want.iter().map(|q| q.map(|q| q.as_i128())).collect();
            assert_eq!(
                wrapping.iter().collect::<Vec<_>>(),
                want_wrapping,
                "{context}"
            );
            let checked = multiply_fixed_point_checked(&left, &right, required_scale);
            if want.iter().flatten().any(|q| q.to_i128().is_none()) {
                assert!(checked.is_err(), "{context}: {checked:?}");
            } else {
                let want: Vec<_> = want.iter().map(|q| q.map(|q| q.as_i128())).collect();
                let checked = checked.unwrap();
                assert_eq!(checked.iter().collect::<Vec<_>>(), want, "{context}");
            }
        };

        let (left, right): (Vec<i128>, Vec<i128>) = pairs.iter().copied().unzip();
        let (left, right) = (Decimal128Array::from(left), Decimal128Array::from(right));
        check(left.clone(), right.clone());
        let len = pairs.len();
        check(left.slice(1, len - 2), right.slice(1, len - 2));
        let with_nulls = |a: &Decimal128Array, garbage: i128| {
            let values = (0..len).map(|i| if i % 2 == 0 { a.value(i) } else { garbage });
            let nulls = NullBuffer::from_iter((0..len).map(|i| i % 2 == 0));
            Decimal128Array::new(values.collect::<Vec<_>>().into(), Some(nulls))
        };
        check(with_nulls(&left, i128::MIN), with_nulls(&right, i128::MAX));
        check(with_nulls(&left, 0), with_nulls(&right, 0));
        for &(a, b) in pairs {
            check(
                Decimal128Array::from(vec![a]),
                Decimal128Array::from(vec![b]),
            );
        }
    }

    /// Returns pairs whose products sit next to each point where the rounding of a division by
    /// `10^exponent` changes: 0, half of the divisor, and the divisor itself, with both signs
    fn rounding_pairs(exponent: u32) -> Vec<(i128, i128)> {
        // `10^e` as `x * y`, with `x` at most `10^max` so that `5 * x` fits when `max` is 37
        let split = |e: u32, max: u32| (10_i128.pow(e.min(max)), 10_i128.pow(e - e.min(max)));
        let (a, b) = split(exponent, 38);
        let (ha, hb) = split(exponent - 1, 37);
        let mut pairs = vec![(0, 0), (1, 1), (-1, 1)];
        for (x, y) in [(a, b), (5 * ha, hb)] {
            for (x, y) in [(x, y), (-x, y)] {
                // The product, and the product moved by `y` in each direction
                pairs.extend([(x, y), (x - 1, y), (x + 1, y)]);
                if y == 1 {
                    continue;
                }
                // `x * y` plus or minus `x`, for factors that can't move the product by one
                pairs.extend([(x, y - 1), (x, y + 1)]);
            }
        }
        pairs
    }

    #[test]
    fn test_multiply_fixed_point_every_exponent() {
        // The largest magnitudes whose bit lengths add up to 126, so their products fit in
        // `i128`, and the same products moved past it
        let (m63, p63, p62) = ((1_i128 << 63) - 1, 1_i128 << 63, 1_i128 << 62);
        let narrow = [
            (m63, m63),
            (-m63, m63),
            (-p63, -p63),
            (p62, p62),
            (-p62, p62 - 1),
        ];
        let wide = [
            (p63, p62),
            (-p63, p63),
            (m63, p63),
            (i128::MAX, 3),
            (i128::MIN, -1),
        ];
        // Products whose quotient doesn't fit in `i128` for small exponents
        let huge = [
            (i128::MAX, i128::MAX),
            (i128::MIN, i128::MAX),
            (i128::MIN, i128::MIN),
        ];
        for exponent in 1..=76 {
            let rounding = rounding_pairs(exponent);
            let fits = |&(a, b): &(i128, i128)| a.checked_mul(b).is_some();
            let mut all = rounding.clone();
            all.extend(narrow.iter().chain(&wide).chain(&huge));
            // The kernels bound each side separately
            let swapped: Vec<_> = all.iter().map(|&(a, b)| (b, a)).collect();
            all.extend(swapped);
            let narrow: Vec<_> = all.iter().copied().filter(fits).collect();
            check_fixed_point(&all, exponent);
            check_fixed_point(&narrow, exponent);
        }
    }

    /// Divisors that `multiply_fixed_point` never passes: 1 and powers of two, which take the
    /// fallback arm, and odd divisors, on products that fit in `i128` and products that don't
    #[test]
    fn test_with_fixed_point_round() {
        let narrow = [
            (0, 0),
            (7, 1),
            (-7, 1),
            (5, 3),
            (-5, 3),
            (i64::MAX as i128, 3),
        ];
        let wide = [(i128::MAX, 2), (i128::MIN, i128::MAX), (-7, 1), (5, 3)];
        let divisors = [1, 2, 3, 7, 8, 10, 1 << 64, (1 << 64) + 1, i128::MAX];
        for pairs in [&narrow[..], &wide[..]] {
            let (left, right): (Vec<i128>, Vec<i128>) = pairs.iter().copied().unzip();
            let (left, right) = (Decimal128Array::from(left), Decimal128Array::from(right));
            for divisor in divisors.map(i256::from_i128) {
                let got: Vec<i256> = with_fixed_point_round!(left, right, divisor, |round| {
                    pairs.iter().map(|&(a, b)| round(a, b)).collect()
                });
                let want: Vec<i256> = pairs
                    .iter()
                    .map(|&(a, b)| {
                        let p = i256::from_i128(a).wrapping_mul(i256::from_i128(b));
                        let (q, r) = p.wrapping_div_rem(divisor);
                        let twice_r = r.wrapping_mul(i256::from_i128(2)).wrapping_abs();
                        if twice_r >= divisor {
                            q.wrapping_add(i256::from_i128(p.signum().as_i128()))
                        } else {
                            q
                        }
                    })
                    .collect();
                assert_eq!(got, want, "{pairs:?} / {divisor}");
            }
        }
    }

    #[test]
    fn test_products_fit_i128() {
        let (p62, p63) = (1_i128 << 62, 1_i128 << 63);
        assert!(products_fit_i128(&[], &[]));
        assert!(products_fit_i128(&[-p63, p63 - 1], &[-p63, 0]));
        assert!(products_fit_i128(&[-p62, p62], &[p63 - 1]));
        assert!(!products_fit_i128(&[p63 - 1], &[p63]));
        assert!(!products_fit_i128(&[i128::MAX], &[2]));
        assert!(!products_fit_i128(&[i128::MIN], &[1]));
    }
}
