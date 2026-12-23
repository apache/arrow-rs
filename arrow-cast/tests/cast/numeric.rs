// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow_array::cast::{AsArray, as_boolean_array};
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Date64Type, Float16Type, Float32Type, Float64Type, Int8Type,
    Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Float16Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray, PrimitiveArray, StringArray,
    StringViewArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_buffer::{BooleanBuffer, NullBuffer, ScalarBuffer};
use arrow_cast::display::FormatOptions;
use arrow_cast::{CastOptions, can_cast_types, cast, cast_with_options, f64_to_f16};
use arrow_schema::DataType::{
    Boolean, Float16, Float32, Float64, Int8, Int16, Int32, Int64, LargeUtf8, UInt8, UInt16,
    UInt32, UInt64, Utf8, Utf8View,
};
use arrow_schema::{ArrowError, DataType};
use half::f16;

#[test]
fn test_cast_i32_to_f64() {
    let array = Int32Array::from(vec![5, 6, 7, 8, 9]);
    let b = cast(&array, &DataType::Float64).unwrap();
    let c = b.as_primitive::<Float64Type>();
    assert_eq!(5.0, c.value(0));
    assert_eq!(6.0, c.value(1));
    assert_eq!(7.0, c.value(2));
    assert_eq!(8.0, c.value(3));
    assert_eq!(9.0, c.value(4));
}

#[test]
fn test_cast_i32_to_u8() {
    let array = Int32Array::from(vec![-5, 6, -7, 8, 100000000]);
    let b = cast(&array, &DataType::UInt8).unwrap();
    let c = b.as_primitive::<UInt8Type>();
    assert!(!c.is_valid(0));
    assert_eq!(6, c.value(1));
    assert!(!c.is_valid(2));
    assert_eq!(8, c.value(3));
    // overflows return None
    assert!(!c.is_valid(4));
}

#[test]
#[should_panic(expected = "Can't cast value -5 to type UInt8")]
fn test_cast_int32_to_u8_with_error() {
    let array = Int32Array::from(vec![-5, 6, -7, 8, 100000000]);
    // overflow with the error
    let cast_option = CastOptions {
        safe: false,
        format_options: FormatOptions::default(),
    };
    let result = cast_with_options(&array, &DataType::UInt8, &cast_option);
    assert!(result.is_err());
    result.unwrap();
}

#[test]
fn test_cast_i32_to_u8_sliced() {
    let array = Int32Array::from(vec![-5, 6, -7, 8, 100000000]);
    assert_eq!(0, array.offset());
    let array = array.slice(2, 3);
    let b = cast(&array, &DataType::UInt8).unwrap();
    assert_eq!(3, b.len());
    let c = b.as_primitive::<UInt8Type>();
    assert!(!c.is_valid(0));
    assert_eq!(8, c.value(1));
    // overflows return None
    assert!(!c.is_valid(2));
}

#[test]
fn test_cast_i32_to_i32() {
    let array = Int32Array::from(vec![5, 6, 7, 8, 9]);
    let b = cast(&array, &DataType::Int32).unwrap();
    let c = b.as_primitive::<Int32Type>();
    assert_eq!(5, c.value(0));
    assert_eq!(6, c.value(1));
    assert_eq!(7, c.value(2));
    assert_eq!(8, c.value(3));
    assert_eq!(9, c.value(4));
}

#[test]
fn test_cast_int_to_utf8view() {
    let inputs = vec![
        Arc::new(Int8Array::from(vec![None, Some(8), Some(9), Some(10)])) as ArrayRef,
        Arc::new(Int16Array::from(vec![None, Some(8), Some(9), Some(10)])) as ArrayRef,
        Arc::new(Int32Array::from(vec![None, Some(8), Some(9), Some(10)])) as ArrayRef,
        Arc::new(Int64Array::from(vec![None, Some(8), Some(9), Some(10)])) as ArrayRef,
        Arc::new(UInt8Array::from(vec![None, Some(8), Some(9), Some(10)])) as ArrayRef,
        Arc::new(UInt16Array::from(vec![None, Some(8), Some(9), Some(10)])) as ArrayRef,
        Arc::new(UInt32Array::from(vec![None, Some(8), Some(9), Some(10)])) as ArrayRef,
        Arc::new(UInt64Array::from(vec![None, Some(8), Some(9), Some(10)])) as ArrayRef,
    ];
    let expected: ArrayRef = Arc::new(StringViewArray::from(vec![
        None,
        Some("8"),
        Some("9"),
        Some("10"),
    ]));

    for array in inputs {
        assert!(can_cast_types(array.data_type(), &DataType::Utf8View));
        let arr = cast(&array, &DataType::Utf8View).unwrap();
        assert_eq!(expected.as_ref(), arr.as_ref());
    }
}

#[test]
#[cfg_attr(miri, ignore)] // Unsupported inline assembly
fn test_cast_float_to_utf8view() {
    let inputs = vec![
        Arc::new(Float16Array::from(vec![
            Some(f16::from_f64(1.5)),
            Some(f16::from_f64(2.5)),
            None,
        ])) as ArrayRef,
        Arc::new(Float32Array::from(vec![Some(1.5), Some(2.5), None])) as ArrayRef,
        Arc::new(Float64Array::from(vec![Some(1.5), Some(2.5), None])) as ArrayRef,
    ];

    let expected: ArrayRef = Arc::new(StringViewArray::from(vec![Some("1.5"), Some("2.5"), None]));

    for array in inputs {
        assert!(can_cast_types(array.data_type(), &DataType::Utf8View));
        let arr = cast(&array, &DataType::Utf8View).unwrap();
        assert_eq!(expected.as_ref(), arr.as_ref());
    }
}

#[test]
fn test_cast_utf8_to_i32() {
    let array = StringArray::from(vec!["5", "6", "seven", "8", "9.1"]);
    let b = cast(&array, &DataType::Int32).unwrap();
    let c = b.as_primitive::<Int32Type>();
    assert_eq!(5, c.value(0));
    assert_eq!(6, c.value(1));
    assert!(!c.is_valid(2));
    assert_eq!(8, c.value(3));
    assert!(!c.is_valid(4));
}

#[test]
fn test_cast_utf8view_to_i32() {
    let array = StringViewArray::from(vec!["5", "6", "seven", "8", "9.1"]);
    let b = cast(&array, &DataType::Int32).unwrap();
    let c = b.as_primitive::<Int32Type>();
    assert_eq!(5, c.value(0));
    assert_eq!(6, c.value(1));
    assert!(!c.is_valid(2));
    assert_eq!(8, c.value(3));
    assert!(!c.is_valid(4));
}

#[test]
fn test_cast_utf8view_to_f32() {
    let array = StringViewArray::from(vec!["3", "4.56", "seven", "8.9"]);
    let b = cast(&array, &DataType::Float32).unwrap();
    let c = b.as_primitive::<Float32Type>();
    assert_eq!(3.0, c.value(0));
    assert_eq!(4.56, c.value(1));
    assert!(!c.is_valid(2));
    assert_eq!(8.9, c.value(3));
}

#[test]
#[cfg_attr(miri, ignore)] // Unsupported inline assembly
fn test_cast_string_to_f16() {
    let arrays = [
        Arc::new(StringViewArray::from(vec!["3", "4.56", "seven", "8.9"])) as ArrayRef,
        Arc::new(StringArray::from(vec!["3", "4.56", "seven", "8.9"])),
        Arc::new(LargeStringArray::from(vec!["3", "4.56", "seven", "8.9"])),
    ];
    for array in arrays {
        let b = cast(&array, &DataType::Float16).unwrap();
        let c = b.as_primitive::<Float16Type>();
        assert_eq!(half::f16::from_f32(3.0), c.value(0));
        assert_eq!(half::f16::from_f32(4.56), c.value(1));
        assert!(!c.is_valid(2));
        assert_eq!(half::f16::from_f32(8.9), c.value(3));
    }
}

#[test]
fn test_cast_f64_to_f16_rounds_once() {
    let midpoint = 1.0 + 2f64.powi(-11);
    // Just above the midpoint of 1.0 and the next f16, which an f32 cannot hold.
    let x = midpoint + 2f64.powi(-40);
    let out = cast(&Float64Array::from(vec![x, -x, midpoint]), &Float16).unwrap();
    let out = out.as_primitive::<Float16Type>();
    let next_above_one = f16::from_bits(0x3c01);
    assert_eq!(out.value(0), next_above_one);
    assert_eq!(out.value(1), -next_above_one);
    assert_eq!(out.value(2), f16::ONE);
}

// Each value with the bits of the f16 nearest it, ties to even.
const F64_TO_F16: [(f64, u16); 18] = [
    (f64::MAX, 0x7c00),
    (f64::MIN, 0xfc00),
    (3.5e38, 0x7c00), // past f32::MAX
    (65519.99999999999, 0x7bff),
    (65520.0, 0x7c00), // the midpoint of f16::MAX and 2^16 rounds to infinity
    (-65520.0, 0xfc00),
    (2.9802322387695312e-8, 0x0000), // 2^-25, the midpoint of 0 and the smallest subnormal
    (f64::from_bits(0x3e60000000000001), 0x0001), // the next f64 up
    (f64::from_bits(0xbe60000000000001), 0x8001),
    (1.4901161193847656e-7, 0x0002), // 2.5 * 2^-24, the midpoint of two subnormals
    (f64::from_bits(0x3e84000000000020), 0x0003),
    (1.0014648437499716, 0x3c01), // just below the midpoint of 0x3c01 and 0x3c02
    (-1e-300, 0x8000),
    (-0.0, 0x8000),
    (0.0, 0x0000),
    (f64::INFINITY, 0x7c00),
    (f64::NEG_INFINITY, 0xfc00),
    (1.0, 0x3c00),
];

#[test]
fn test_cast_f64_to_f16_edge_cases() {
    let input = Float64Array::from_iter_values(F64_TO_F16.iter().map(|(v, _)| *v));
    let out = cast(&input, &Float16).unwrap();
    let out = out.as_primitive::<Float16Type>();
    for (i, (v, bits)) in F64_TO_F16.iter().enumerate() {
        assert_eq!(out.value(i).to_bits(), *bits, "{v:e}");
        assert_eq!(f64_to_f16(*v).to_bits(), *bits, "f64_to_f16({v:e})");
    }
    let nan = cast(&Float64Array::from(vec![f64::NAN, -f64::NAN]), &Float16).unwrap();
    assert!(
        nan.as_primitive::<Float16Type>()
            .values()
            .iter()
            .all(|v| v.is_nan())
    );
    assert!(f64_to_f16(f64::NAN).is_nan());
    assert!(f64_to_f16(-f64::NAN).is_nan());
}

// Every midpoint of two adjacent f16 values, and of f16::MAX and 2^16, ties to
// even, and the f64 on each side of it rounds to that side.
#[test]
#[cfg_attr(miri, ignore)] // Takes too long
fn test_f64_to_f16_at_every_midpoint() {
    for bits in 0..=0x7bffu16 {
        let low = f16::from_bits(bits).to_f64();
        let high = match bits {
            0x7bff => 65536.0,
            _ => f16::from_bits(bits + 1).to_f64(),
        };
        let midpoint = f64::midpoint(low, high);
        let even = bits + (bits & 1);
        for (sign, s) in [(0, 1.0), (0x8000, -1.0)] {
            let rounded = |v: f64| f64_to_f16(s * v).to_bits();
            assert_eq!(rounded(midpoint), even | sign, "{midpoint:e}");
            assert_eq!(
                rounded(midpoint.next_up()),
                (bits + 1) | sign,
                "{midpoint:e}"
            );
            assert_eq!(rounded(midpoint.next_down()), bits | sign, "{midpoint:e}");
        }
    }
}

// Longer than one chunk and not a multiple of it, sliced, and with nulls.
#[test]
fn test_cast_f64_to_f16_long_sliced_array_with_nulls() {
    let n = 1001;
    let values = (0..n).map(|i| (i % 7 != 0).then_some(F64_TO_F16[i % F64_TO_F16.len()].0));
    let input = Float64Array::from_iter(values);
    let sliced = input.slice(3, n - 5);
    let out = cast(&sliced, &Float16).unwrap();
    let out = out.as_primitive::<Float16Type>();
    assert_eq!(out.len(), sliced.len());
    assert_eq!(out.nulls(), sliced.nulls());
    for i in (0..out.len()).filter(|&i| out.is_valid(i)) {
        assert_eq!(
            out.value(i).to_bits(),
            F64_TO_F16[(i + 3) % F64_TO_F16.len()].1
        );
    }
    assert!(
        cast(&Float64Array::from(Vec::<f64>::new()), &Float16)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn test_cast_with_options_utf8_to_i32() {
    let array = StringArray::from(vec!["5", "6", "seven", "8", "9.1"]);
    let result = cast_with_options(
        &array,
        &DataType::Int32,
        &CastOptions {
            safe: false,
            format_options: FormatOptions::default(),
        },
    );
    match result {
        Ok(_) => panic!("expected error"),
        Err(e) => {
            assert!(
                e.to_string()
                    .contains("Cast error: Cannot cast string 'seven' to value of Int32 type",),
                "Error: {e}"
            )
        }
    }
}

#[test]
fn test_cast_utf8_to_bool() {
    let strings = StringArray::from(vec!["true", "false", "invalid", " Y ", ""]);
    let casted = cast(&strings, &DataType::Boolean).unwrap();
    let expected = BooleanArray::from(vec![Some(true), Some(false), None, Some(true), None]);
    assert_eq!(*as_boolean_array(&casted), expected);
}

#[test]
fn test_cast_utf8view_to_bool() {
    let strings = StringViewArray::from(vec!["true", "false", "invalid", " Y ", ""]);
    let casted = cast(&strings, &DataType::Boolean).unwrap();
    let expected = BooleanArray::from(vec![Some(true), Some(false), None, Some(true), None]);
    assert_eq!(*as_boolean_array(&casted), expected);
}

#[test]
fn test_cast_with_options_utf8_to_bool() {
    let strings = StringArray::from(vec!["true", "false", "invalid", " Y ", ""]);
    let casted = cast_with_options(
        &strings,
        &DataType::Boolean,
        &CastOptions {
            safe: false,
            format_options: FormatOptions::default(),
        },
    );
    match casted {
        Ok(_) => panic!("expected error"),
        Err(e) => {
            assert!(
                e.to_string()
                    .contains("Cast error: Cannot cast value 'invalid' to value of Boolean type")
            )
        }
    }
}

#[test]
fn test_cast_bool_to_i32() {
    let array = BooleanArray::from(vec![Some(true), Some(false), None]);
    let b = cast(&array, &DataType::Int32).unwrap();
    let c = b.as_primitive::<Int32Type>();
    assert_eq!(1, c.value(0));
    assert_eq!(0, c.value(1));
    assert!(!c.is_valid(2));
}

#[test]
fn test_cast_bool_numeric_sliced() {
    for nulls in [
        None,
        Some(NullBuffer::from(
            [false, true, true, false, true, true].repeat(12),
        )),
        Some(NullBuffer::new_null(72)),
    ] {
        // Include true values under nulls and slices crossing a bitmap word boundary.
        let booleans = BooleanArray::new(
            BooleanBuffer::from([true, false, true, false, true, false].repeat(12)),
            nulls.clone(),
        );
        let numbers = Int32Array::new([1, 0, 1, 0, 1, 0].repeat(12).into(), nulls);
        for data_type in [
            Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float16, Float32, Float64,
        ] {
            let expected = cast(&numbers, &data_type).unwrap();
            for offset in [0, 3, 63, 72] {
                let input = booleans.slice(offset, 72 - offset);
                let expected = expected.slice(offset, 72 - offset);
                let actual = cast(&input, &data_type).unwrap();
                assert_eq!(actual.as_ref(), expected.as_ref());

                let actual = cast(expected.as_ref(), &Boolean).unwrap();
                assert_eq!(actual.as_ref(), &input);
            }
        }
    }
}

#[test]
fn test_cast_float_to_bool_special_values() {
    let numbers = Float64Array::from(vec![
        0.0,
        -0.0,
        1.5,
        -1.5,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ]);
    let expected = BooleanArray::from(vec![false, false, true, true, true, true, true]);
    for data_type in [Float16, Float32, Float64] {
        let input = cast(&numbers, &data_type).unwrap();
        let actual = cast(input.as_ref(), &Boolean).unwrap();
        assert_eq!(actual.as_ref(), &expected);
    }
}

#[test]
fn test_cast_bool_to_string() {
    for nulls in [
        None,
        Some(NullBuffer::from([false, false, true, true].repeat(18))),
        Some(NullBuffer::new_null(72)),
    ] {
        // Include both Boolean values under nulls, an unaligned slice, and an empty slice.
        let array = BooleanArray::new(BooleanBuffer::from([true, false].repeat(36)), nulls);
        let expected: Vec<_> = ["true", "false"]
            .repeat(36)
            .into_iter()
            .enumerate()
            .map(|(i, value)| array.is_valid(i).then_some(value))
            .collect();
        for (offset, len) in [(0, 72), (3, 65), (72, 0)] {
            let input = array.slice(offset, len);
            for data_type in [Utf8, LargeUtf8, Utf8View] {
                let actual = cast(&input, &data_type).unwrap();
                let values: Vec<_> = match data_type {
                    Utf8 => actual.as_string::<i32>().iter().collect(),
                    LargeUtf8 => actual.as_string::<i64>().iter().collect(),
                    Utf8View => actual.as_string_view().iter().collect(),
                    _ => unreachable!(),
                };
                assert_eq!(values, expected[offset..offset + len]);
            }
        }
    }
}

#[test]
fn test_cast_bool_to_f64() {
    let array = BooleanArray::from(vec![Some(true), Some(false), None]);
    let b = cast(&array, &DataType::Float64).unwrap();
    let c = b.as_primitive::<Float64Type>();
    assert_eq!(1.0, c.value(0));
    assert_eq!(0.0, c.value(1));
    assert!(!c.is_valid(2));
}

#[test]
fn test_cast_string_to_integral_overflow() {
    let str = Arc::new(StringArray::from(vec![
        Some("123"),
        Some("-123"),
        Some("86374"),
        Some("-40000"),
        None,
    ])) as ArrayRef;

    let options = CastOptions {
        safe: true,
        format_options: FormatOptions::default(),
    };
    let res = cast_with_options(&str, &DataType::Int16, &options).expect("should cast to i16");
    let expected = Arc::new(Int16Array::from(vec![
        Some(123),
        Some(-123),
        None,
        None,
        None,
    ])) as ArrayRef;
    assert_eq!(&res, &expected);
}

#[test]
#[cfg_attr(miri, ignore)] // Unsupported inline assembly
fn test_cast_from_f64() {
    let f64_values: Vec<f64> = vec![
        i64::MIN as f64,
        i32::MIN as f64,
        i16::MIN as f64,
        i8::MIN as f64,
        0_f64,
        u8::MAX as f64,
        u16::MAX as f64,
        u32::MAX as f64,
        u64::MAX as f64,
    ];
    let f64_array: ArrayRef = Arc::new(Float64Array::from(f64_values));

    let f64_expected = vec![
        -9223372036854776000.0,
        -2147483648.0,
        -32768.0,
        -128.0,
        0.0,
        255.0,
        65535.0,
        4294967295.0,
        18446744073709552000.0,
    ];
    assert_eq!(
        f64_expected,
        get_cast_values::<Float64Type>(&f64_array, &DataType::Float64)
            .iter()
            .map(|i| i.parse::<f64>().unwrap())
            .collect::<Vec<f64>>()
    );

    let f32_expected = vec![
        -9223372000000000000.0,
        -2147483600.0,
        -32768.0,
        -128.0,
        0.0,
        255.0,
        65535.0,
        4294967300.0,
        18446744000000000000.0,
    ];
    assert_eq!(
        f32_expected,
        get_cast_values::<Float32Type>(&f64_array, &DataType::Float32)
            .iter()
            .map(|i| i.parse::<f32>().unwrap())
            .collect::<Vec<f32>>()
    );

    let f16_expected = vec![
        f16::from_f64(-9223372000000000000.0),
        f16::from_f64(-2147483600.0),
        f16::from_f64(-32768.0),
        f16::from_f64(-128.0),
        f16::from_f64(0.0),
        f16::from_f64(255.0),
        f16::from_f64(65535.0),
        f16::from_f64(4294967300.0),
        f16::from_f64(18446744000000000000.0),
    ];
    assert_eq!(
        f16_expected,
        get_cast_values::<Float16Type>(&f64_array, &DataType::Float16)
            .iter()
            .map(|i| i.parse::<f16>().unwrap())
            .collect::<Vec<f16>>()
    );

    let i64_expected = vec![
        "-9223372036854775808",
        "-2147483648",
        "-32768",
        "-128",
        "0",
        "255",
        "65535",
        "4294967295",
        "null",
    ];
    assert_eq!(
        i64_expected,
        get_cast_values::<Int64Type>(&f64_array, &DataType::Int64)
    );

    let i32_expected = vec![
        "null",
        "-2147483648",
        "-32768",
        "-128",
        "0",
        "255",
        "65535",
        "null",
        "null",
    ];
    assert_eq!(
        i32_expected,
        get_cast_values::<Int32Type>(&f64_array, &DataType::Int32)
    );

    let i16_expected = vec![
        "null", "null", "-32768", "-128", "0", "255", "null", "null", "null",
    ];
    assert_eq!(
        i16_expected,
        get_cast_values::<Int16Type>(&f64_array, &DataType::Int16)
    );

    let i8_expected = vec![
        "null", "null", "null", "-128", "0", "null", "null", "null", "null",
    ];
    assert_eq!(
        i8_expected,
        get_cast_values::<Int8Type>(&f64_array, &DataType::Int8)
    );

    let u64_expected = vec![
        "null",
        "null",
        "null",
        "null",
        "0",
        "255",
        "65535",
        "4294967295",
        "null",
    ];
    assert_eq!(
        u64_expected,
        get_cast_values::<UInt64Type>(&f64_array, &DataType::UInt64)
    );

    let u32_expected = vec![
        "null",
        "null",
        "null",
        "null",
        "0",
        "255",
        "65535",
        "4294967295",
        "null",
    ];
    assert_eq!(
        u32_expected,
        get_cast_values::<UInt32Type>(&f64_array, &DataType::UInt32)
    );

    let u16_expected = vec![
        "null", "null", "null", "null", "0", "255", "65535", "null", "null",
    ];
    assert_eq!(
        u16_expected,
        get_cast_values::<UInt16Type>(&f64_array, &DataType::UInt16)
    );

    let u8_expected = vec![
        "null", "null", "null", "null", "0", "255", "null", "null", "null",
    ];
    assert_eq!(
        u8_expected,
        get_cast_values::<UInt8Type>(&f64_array, &DataType::UInt8)
    );
}

#[test]
#[cfg_attr(miri, ignore)] // Unsupported inline assembly
fn test_cast_from_f32() {
    let f32_values: Vec<f32> = vec![
        i32::MIN as f32,
        i32::MIN as f32,
        i16::MIN as f32,
        i8::MIN as f32,
        0_f32,
        u8::MAX as f32,
        u16::MAX as f32,
        u32::MAX as f32,
        u32::MAX as f32,
    ];
    let f32_array: ArrayRef = Arc::new(Float32Array::from(f32_values));

    let f64_expected = vec![
        "-2147483648.0",
        "-2147483648.0",
        "-32768.0",
        "-128.0",
        "0.0",
        "255.0",
        "65535.0",
        "4294967296.0",
        "4294967296.0",
    ];
    assert_eq!(
        f64_expected,
        get_cast_values::<Float64Type>(&f32_array, &DataType::Float64)
    );

    let f32_expected = vec![
        "-2147483600.0",
        "-2147483600.0",
        "-32768.0",
        "-128.0",
        "0.0",
        "255.0",
        "65535.0",
        "4294967300.0",
        "4294967300.0",
    ];
    assert_eq!(
        f32_expected,
        get_cast_values::<Float32Type>(&f32_array, &DataType::Float32)
    );

    let f16_expected = vec![
        "-inf", "-inf", "-32768.0", "-128.0", "0.0", "255.0", "inf", "inf", "inf",
    ];
    assert_eq!(
        f16_expected,
        get_cast_values::<Float16Type>(&f32_array, &DataType::Float16)
    );

    let i64_expected = vec![
        "-2147483648",
        "-2147483648",
        "-32768",
        "-128",
        "0",
        "255",
        "65535",
        "4294967296",
        "4294967296",
    ];
    assert_eq!(
        i64_expected,
        get_cast_values::<Int64Type>(&f32_array, &DataType::Int64)
    );

    let i32_expected = vec![
        "-2147483648",
        "-2147483648",
        "-32768",
        "-128",
        "0",
        "255",
        "65535",
        "null",
        "null",
    ];
    assert_eq!(
        i32_expected,
        get_cast_values::<Int32Type>(&f32_array, &DataType::Int32)
    );

    let i16_expected = vec![
        "null", "null", "-32768", "-128", "0", "255", "null", "null", "null",
    ];
    assert_eq!(
        i16_expected,
        get_cast_values::<Int16Type>(&f32_array, &DataType::Int16)
    );

    let i8_expected = vec![
        "null", "null", "null", "-128", "0", "null", "null", "null", "null",
    ];
    assert_eq!(
        i8_expected,
        get_cast_values::<Int8Type>(&f32_array, &DataType::Int8)
    );

    let u64_expected = vec![
        "null",
        "null",
        "null",
        "null",
        "0",
        "255",
        "65535",
        "4294967296",
        "4294967296",
    ];
    assert_eq!(
        u64_expected,
        get_cast_values::<UInt64Type>(&f32_array, &DataType::UInt64)
    );

    let u32_expected = vec![
        "null", "null", "null", "null", "0", "255", "65535", "null", "null",
    ];
    assert_eq!(
        u32_expected,
        get_cast_values::<UInt32Type>(&f32_array, &DataType::UInt32)
    );

    let u16_expected = vec![
        "null", "null", "null", "null", "0", "255", "65535", "null", "null",
    ];
    assert_eq!(
        u16_expected,
        get_cast_values::<UInt16Type>(&f32_array, &DataType::UInt16)
    );

    let u8_expected = vec![
        "null", "null", "null", "null", "0", "255", "null", "null", "null",
    ];
    assert_eq!(
        u8_expected,
        get_cast_values::<UInt8Type>(&f32_array, &DataType::UInt8)
    );
}

#[test]
#[cfg_attr(miri, ignore)] // Unsupported inline assembly
fn test_cast_from_uint64() {
    let u64_values: Vec<u64> = vec![
        0,
        u8::MAX as u64,
        u16::MAX as u64,
        u32::MAX as u64,
        u64::MAX,
    ];
    let u64_array: ArrayRef = Arc::new(UInt64Array::from(u64_values));

    let f64_expected = vec![0.0, 255.0, 65535.0, 4294967295.0, 18446744073709552000.0];
    assert_eq!(
        f64_expected,
        get_cast_values::<Float64Type>(&u64_array, &DataType::Float64)
            .iter()
            .map(|i| i.parse::<f64>().unwrap())
            .collect::<Vec<f64>>()
    );

    let f32_expected = vec![0.0, 255.0, 65535.0, 4294967300.0, 18446744000000000000.0];
    assert_eq!(
        f32_expected,
        get_cast_values::<Float32Type>(&u64_array, &DataType::Float32)
            .iter()
            .map(|i| i.parse::<f32>().unwrap())
            .collect::<Vec<f32>>()
    );

    let f16_expected = vec![
        f16::from_f64(0.0),
        f16::from_f64(255.0),
        f16::from_f64(65535.0),
        f16::from_f64(4294967300.0),
        f16::from_f64(18446744000000000000.0),
    ];
    assert_eq!(
        f16_expected,
        get_cast_values::<Float16Type>(&u64_array, &DataType::Float16)
            .iter()
            .map(|i| i.parse::<f16>().unwrap())
            .collect::<Vec<f16>>()
    );

    let i64_expected = vec!["0", "255", "65535", "4294967295", "null"];
    assert_eq!(
        i64_expected,
        get_cast_values::<Int64Type>(&u64_array, &DataType::Int64)
    );

    let i32_expected = vec!["0", "255", "65535", "null", "null"];
    assert_eq!(
        i32_expected,
        get_cast_values::<Int32Type>(&u64_array, &DataType::Int32)
    );

    let i16_expected = vec!["0", "255", "null", "null", "null"];
    assert_eq!(
        i16_expected,
        get_cast_values::<Int16Type>(&u64_array, &DataType::Int16)
    );

    let i8_expected = vec!["0", "null", "null", "null", "null"];
    assert_eq!(
        i8_expected,
        get_cast_values::<Int8Type>(&u64_array, &DataType::Int8)
    );

    let u64_expected = vec!["0", "255", "65535", "4294967295", "18446744073709551615"];
    assert_eq!(
        u64_expected,
        get_cast_values::<UInt64Type>(&u64_array, &DataType::UInt64)
    );

    let u32_expected = vec!["0", "255", "65535", "4294967295", "null"];
    assert_eq!(
        u32_expected,
        get_cast_values::<UInt32Type>(&u64_array, &DataType::UInt32)
    );

    let u16_expected = vec!["0", "255", "65535", "null", "null"];
    assert_eq!(
        u16_expected,
        get_cast_values::<UInt16Type>(&u64_array, &DataType::UInt16)
    );

    let u8_expected = vec!["0", "255", "null", "null", "null"];
    assert_eq!(
        u8_expected,
        get_cast_values::<UInt8Type>(&u64_array, &DataType::UInt8)
    );
}

#[test]
#[cfg_attr(miri, ignore)] // Unsupported inline assembly
fn test_cast_from_uint32() {
    let u32_values: Vec<u32> = vec![0, u8::MAX as u32, u16::MAX as u32, u32::MAX];
    let u32_array: ArrayRef = Arc::new(UInt32Array::from(u32_values));

    let f64_expected = vec!["0.0", "255.0", "65535.0", "4294967295.0"];
    assert_eq!(
        f64_expected,
        get_cast_values::<Float64Type>(&u32_array, &DataType::Float64)
    );

    let f32_expected = vec!["0.0", "255.0", "65535.0", "4294967300.0"];
    assert_eq!(
        f32_expected,
        get_cast_values::<Float32Type>(&u32_array, &DataType::Float32)
    );

    let f16_expected = vec!["0.0", "255.0", "inf", "inf"];
    assert_eq!(
        f16_expected,
        get_cast_values::<Float16Type>(&u32_array, &DataType::Float16)
    );

    let i64_expected = vec!["0", "255", "65535", "4294967295"];
    assert_eq!(
        i64_expected,
        get_cast_values::<Int64Type>(&u32_array, &DataType::Int64)
    );

    let i32_expected = vec!["0", "255", "65535", "null"];
    assert_eq!(
        i32_expected,
        get_cast_values::<Int32Type>(&u32_array, &DataType::Int32)
    );

    let i16_expected = vec!["0", "255", "null", "null"];
    assert_eq!(
        i16_expected,
        get_cast_values::<Int16Type>(&u32_array, &DataType::Int16)
    );

    let i8_expected = vec!["0", "null", "null", "null"];
    assert_eq!(
        i8_expected,
        get_cast_values::<Int8Type>(&u32_array, &DataType::Int8)
    );

    let u64_expected = vec!["0", "255", "65535", "4294967295"];
    assert_eq!(
        u64_expected,
        get_cast_values::<UInt64Type>(&u32_array, &DataType::UInt64)
    );

    let u32_expected = vec!["0", "255", "65535", "4294967295"];
    assert_eq!(
        u32_expected,
        get_cast_values::<UInt32Type>(&u32_array, &DataType::UInt32)
    );

    let u16_expected = vec!["0", "255", "65535", "null"];
    assert_eq!(
        u16_expected,
        get_cast_values::<UInt16Type>(&u32_array, &DataType::UInt16)
    );

    let u8_expected = vec!["0", "255", "null", "null"];
    assert_eq!(
        u8_expected,
        get_cast_values::<UInt8Type>(&u32_array, &DataType::UInt8)
    );
}

#[test]
#[cfg_attr(miri, ignore)] // Unsupported inline assembly
fn test_cast_from_uint16() {
    let u16_values: Vec<u16> = vec![0, u8::MAX as u16, u16::MAX];
    let u16_array: ArrayRef = Arc::new(UInt16Array::from(u16_values));

    let f64_expected = vec!["0.0", "255.0", "65535.0"];
    assert_eq!(
        f64_expected,
        get_cast_values::<Float64Type>(&u16_array, &DataType::Float64)
    );

    let f32_expected = vec!["0.0", "255.0", "65535.0"];
    assert_eq!(
        f32_expected,
        get_cast_values::<Float32Type>(&u16_array, &DataType::Float32)
    );

    let f16_expected = vec!["0.0", "255.0", "inf"];
    assert_eq!(
        f16_expected,
        get_cast_values::<Float16Type>(&u16_array, &DataType::Float16)
    );

    let i64_expected = vec!["0", "255", "65535"];
    assert_eq!(
        i64_expected,
        get_cast_values::<Int64Type>(&u16_array, &DataType::Int64)
    );

    let i32_expected = vec!["0", "255", "65535"];
    assert_eq!(
        i32_expected,
        get_cast_values::<Int32Type>(&u16_array, &DataType::Int32)
    );

    let i16_expected = vec!["0", "255", "null"];
    assert_eq!(
        i16_expected,
        get_cast_values::<Int16Type>(&u16_array, &DataType::Int16)
    );

    let i8_expected = vec!["0", "null", "null"];
    assert_eq!(
        i8_expected,
        get_cast_values::<Int8Type>(&u16_array, &DataType::Int8)
    );

    let u64_expected = vec!["0", "255", "65535"];
    assert_eq!(
        u64_expected,
        get_cast_values::<UInt64Type>(&u16_array, &DataType::UInt64)
    );

    let u32_expected = vec!["0", "255", "65535"];
    assert_eq!(
        u32_expected,
        get_cast_values::<UInt32Type>(&u16_array, &DataType::UInt32)
    );

    let u16_expected = vec!["0", "255", "65535"];
    assert_eq!(
        u16_expected,
        get_cast_values::<UInt16Type>(&u16_array, &DataType::UInt16)
    );

    let u8_expected = vec!["0", "255", "null"];
    assert_eq!(
        u8_expected,
        get_cast_values::<UInt8Type>(&u16_array, &DataType::UInt8)
    );
}

#[test]
#[cfg_attr(miri, ignore)] // Unsupported inline assembly
fn test_cast_from_uint8() {
    let u8_values: Vec<u8> = vec![0, u8::MAX];
    let u8_array: ArrayRef = Arc::new(UInt8Array::from(u8_values));

    let f64_expected = vec!["0.0", "255.0"];
    assert_eq!(
        f64_expected,
        get_cast_values::<Float64Type>(&u8_array, &DataType::Float64)
    );

    let f32_expected = vec!["0.0", "255.0"];
    assert_eq!(
        f32_expected,
        get_cast_values::<Float32Type>(&u8_array, &DataType::Float32)
    );

    let f16_expected = vec!["0.0", "255.0"];
    assert_eq!(
        f16_expected,
        get_cast_values::<Float16Type>(&u8_array, &DataType::Float16)
    );

    let i64_expected = vec!["0", "255"];
    assert_eq!(
        i64_expected,
        get_cast_values::<Int64Type>(&u8_array, &DataType::Int64)
    );

    let i32_expected = vec!["0", "255"];
    assert_eq!(
        i32_expected,
        get_cast_values::<Int32Type>(&u8_array, &DataType::Int32)
    );

    let i16_expected = vec!["0", "255"];
    assert_eq!(
        i16_expected,
        get_cast_values::<Int16Type>(&u8_array, &DataType::Int16)
    );

    let i8_expected = vec!["0", "null"];
    assert_eq!(
        i8_expected,
        get_cast_values::<Int8Type>(&u8_array, &DataType::Int8)
    );

    let u64_expected = vec!["0", "255"];
    assert_eq!(
        u64_expected,
        get_cast_values::<UInt64Type>(&u8_array, &DataType::UInt64)
    );

    let u32_expected = vec!["0", "255"];
    assert_eq!(
        u32_expected,
        get_cast_values::<UInt32Type>(&u8_array, &DataType::UInt32)
    );

    let u16_expected = vec!["0", "255"];
    assert_eq!(
        u16_expected,
        get_cast_values::<UInt16Type>(&u8_array, &DataType::UInt16)
    );

    let u8_expected = vec!["0", "255"];
    assert_eq!(
        u8_expected,
        get_cast_values::<UInt8Type>(&u8_array, &DataType::UInt8)
    );
}

#[test]
#[cfg_attr(miri, ignore)] // Unsupported inline assembly
fn test_cast_from_int64() {
    let i64_values: Vec<i64> = vec![
        i64::MIN,
        i32::MIN as i64,
        i16::MIN as i64,
        i8::MIN as i64,
        0,
        i8::MAX as i64,
        i16::MAX as i64,
        i32::MAX as i64,
        i64::MAX,
    ];
    let i64_array: ArrayRef = Arc::new(Int64Array::from(i64_values));

    let f64_expected = vec![
        -9223372036854776000.0,
        -2147483648.0,
        -32768.0,
        -128.0,
        0.0,
        127.0,
        32767.0,
        2147483647.0,
        9223372036854776000.0,
    ];
    assert_eq!(
        f64_expected,
        get_cast_values::<Float64Type>(&i64_array, &DataType::Float64)
            .iter()
            .map(|i| i.parse::<f64>().unwrap())
            .collect::<Vec<f64>>()
    );

    let f32_expected = vec![
        -9223372000000000000.0,
        -2147483600.0,
        -32768.0,
        -128.0,
        0.0,
        127.0,
        32767.0,
        2147483600.0,
        9223372000000000000.0,
    ];
    assert_eq!(
        f32_expected,
        get_cast_values::<Float32Type>(&i64_array, &DataType::Float32)
            .iter()
            .map(|i| i.parse::<f32>().unwrap())
            .collect::<Vec<f32>>()
    );

    let f16_expected = vec![
        f16::from_f64(-9223372000000000000.0),
        f16::from_f64(-2147483600.0),
        f16::from_f64(-32768.0),
        f16::from_f64(-128.0),
        f16::from_f64(0.0),
        f16::from_f64(127.0),
        f16::from_f64(32767.0),
        f16::from_f64(2147483600.0),
        f16::from_f64(9223372000000000000.0),
    ];
    assert_eq!(
        f16_expected,
        get_cast_values::<Float16Type>(&i64_array, &DataType::Float16)
            .iter()
            .map(|i| i.parse::<f16>().unwrap())
            .collect::<Vec<f16>>()
    );

    let i64_expected = vec![
        "-9223372036854775808",
        "-2147483648",
        "-32768",
        "-128",
        "0",
        "127",
        "32767",
        "2147483647",
        "9223372036854775807",
    ];
    assert_eq!(
        i64_expected,
        get_cast_values::<Int64Type>(&i64_array, &DataType::Int64)
    );

    let i32_expected = vec![
        "null",
        "-2147483648",
        "-32768",
        "-128",
        "0",
        "127",
        "32767",
        "2147483647",
        "null",
    ];
    assert_eq!(
        i32_expected,
        get_cast_values::<Int32Type>(&i64_array, &DataType::Int32)
    );

    assert_eq!(
        i32_expected,
        get_cast_values::<Date32Type>(&i64_array, &DataType::Date32)
    );

    let i16_expected = vec![
        "null", "null", "-32768", "-128", "0", "127", "32767", "null", "null",
    ];
    assert_eq!(
        i16_expected,
        get_cast_values::<Int16Type>(&i64_array, &DataType::Int16)
    );

    let i8_expected = vec![
        "null", "null", "null", "-128", "0", "127", "null", "null", "null",
    ];
    assert_eq!(
        i8_expected,
        get_cast_values::<Int8Type>(&i64_array, &DataType::Int8)
    );

    let u64_expected = vec![
        "null",
        "null",
        "null",
        "null",
        "0",
        "127",
        "32767",
        "2147483647",
        "9223372036854775807",
    ];
    assert_eq!(
        u64_expected,
        get_cast_values::<UInt64Type>(&i64_array, &DataType::UInt64)
    );

    let u32_expected = vec![
        "null",
        "null",
        "null",
        "null",
        "0",
        "127",
        "32767",
        "2147483647",
        "null",
    ];
    assert_eq!(
        u32_expected,
        get_cast_values::<UInt32Type>(&i64_array, &DataType::UInt32)
    );

    let u16_expected = vec![
        "null", "null", "null", "null", "0", "127", "32767", "null", "null",
    ];
    assert_eq!(
        u16_expected,
        get_cast_values::<UInt16Type>(&i64_array, &DataType::UInt16)
    );

    let u8_expected = vec![
        "null", "null", "null", "null", "0", "127", "null", "null", "null",
    ];
    assert_eq!(
        u8_expected,
        get_cast_values::<UInt8Type>(&i64_array, &DataType::UInt8)
    );
}

#[test]
#[cfg_attr(miri, ignore)] // Unsupported inline assembly
fn test_cast_from_int32() {
    let i32_values: Vec<i32> = vec![
        i32::MIN,
        i16::MIN as i32,
        i8::MIN as i32,
        0,
        i8::MAX as i32,
        i16::MAX as i32,
        i32::MAX,
    ];
    let i32_array: ArrayRef = Arc::new(Int32Array::from(i32_values));

    let f64_expected = vec![
        "-2147483648.0",
        "-32768.0",
        "-128.0",
        "0.0",
        "127.0",
        "32767.0",
        "2147483647.0",
    ];
    assert_eq!(
        f64_expected,
        get_cast_values::<Float64Type>(&i32_array, &DataType::Float64)
    );

    let f32_expected = vec![
        "-2147483600.0",
        "-32768.0",
        "-128.0",
        "0.0",
        "127.0",
        "32767.0",
        "2147483600.0",
    ];
    assert_eq!(
        f32_expected,
        get_cast_values::<Float32Type>(&i32_array, &DataType::Float32)
    );

    let f16_expected = vec![
        f16::from_f64(-2147483600.0),
        f16::from_f64(-32768.0),
        f16::from_f64(-128.0),
        f16::from_f64(0.0),
        f16::from_f64(127.0),
        f16::from_f64(32767.0),
        f16::from_f64(2147483600.0),
    ];
    assert_eq!(
        f16_expected,
        get_cast_values::<Float16Type>(&i32_array, &DataType::Float16)
            .iter()
            .map(|i| i.parse::<f16>().unwrap())
            .collect::<Vec<f16>>()
    );

    let i16_expected = vec!["null", "-32768", "-128", "0", "127", "32767", "null"];
    assert_eq!(
        i16_expected,
        get_cast_values::<Int16Type>(&i32_array, &DataType::Int16)
    );

    let i8_expected = vec!["null", "null", "-128", "0", "127", "null", "null"];
    assert_eq!(
        i8_expected,
        get_cast_values::<Int8Type>(&i32_array, &DataType::Int8)
    );

    let u64_expected = vec!["null", "null", "null", "0", "127", "32767", "2147483647"];
    assert_eq!(
        u64_expected,
        get_cast_values::<UInt64Type>(&i32_array, &DataType::UInt64)
    );

    let u32_expected = vec!["null", "null", "null", "0", "127", "32767", "2147483647"];
    assert_eq!(
        u32_expected,
        get_cast_values::<UInt32Type>(&i32_array, &DataType::UInt32)
    );

    let u16_expected = vec!["null", "null", "null", "0", "127", "32767", "null"];
    assert_eq!(
        u16_expected,
        get_cast_values::<UInt16Type>(&i32_array, &DataType::UInt16)
    );

    let u8_expected = vec!["null", "null", "null", "0", "127", "null", "null"];
    assert_eq!(
        u8_expected,
        get_cast_values::<UInt8Type>(&i32_array, &DataType::UInt8)
    );

    // The date32 to date64 cast increases the numerical values in order to keep the same dates.
    let i64_expected = vec![
        "-185542587187200000",
        "-2831155200000",
        "-11059200000",
        "0",
        "10972800000",
        "2831068800000",
        "185542587100800000",
    ];
    assert_eq!(
        i64_expected,
        get_cast_values::<Date64Type>(&i32_array, &DataType::Date64)
    );
}

#[test]
#[cfg_attr(miri, ignore)] // Unsupported inline assembly
fn test_cast_from_int16() {
    let i16_values: Vec<i16> = vec![i16::MIN, i8::MIN as i16, 0, i8::MAX as i16, i16::MAX];
    let i16_array: ArrayRef = Arc::new(Int16Array::from(i16_values));

    let f64_expected = vec!["-32768.0", "-128.0", "0.0", "127.0", "32767.0"];
    assert_eq!(
        f64_expected,
        get_cast_values::<Float64Type>(&i16_array, &DataType::Float64)
    );

    let f32_expected = vec!["-32768.0", "-128.0", "0.0", "127.0", "32767.0"];
    assert_eq!(
        f32_expected,
        get_cast_values::<Float32Type>(&i16_array, &DataType::Float32)
    );

    let f16_expected = vec![
        f16::from_f64(-32768.0),
        f16::from_f64(-128.0),
        f16::from_f64(0.0),
        f16::from_f64(127.0),
        f16::from_f64(32767.0),
    ];
    assert_eq!(
        f16_expected,
        get_cast_values::<Float16Type>(&i16_array, &DataType::Float16)
            .iter()
            .map(|i| i.parse::<f16>().unwrap())
            .collect::<Vec<f16>>()
    );

    let i64_expected = vec!["-32768", "-128", "0", "127", "32767"];
    assert_eq!(
        i64_expected,
        get_cast_values::<Int64Type>(&i16_array, &DataType::Int64)
    );

    let i32_expected = vec!["-32768", "-128", "0", "127", "32767"];
    assert_eq!(
        i32_expected,
        get_cast_values::<Int32Type>(&i16_array, &DataType::Int32)
    );

    let i16_expected = vec!["-32768", "-128", "0", "127", "32767"];
    assert_eq!(
        i16_expected,
        get_cast_values::<Int16Type>(&i16_array, &DataType::Int16)
    );

    let i8_expected = vec!["null", "-128", "0", "127", "null"];
    assert_eq!(
        i8_expected,
        get_cast_values::<Int8Type>(&i16_array, &DataType::Int8)
    );

    let u64_expected = vec!["null", "null", "0", "127", "32767"];
    assert_eq!(
        u64_expected,
        get_cast_values::<UInt64Type>(&i16_array, &DataType::UInt64)
    );

    let u32_expected = vec!["null", "null", "0", "127", "32767"];
    assert_eq!(
        u32_expected,
        get_cast_values::<UInt32Type>(&i16_array, &DataType::UInt32)
    );

    let u16_expected = vec!["null", "null", "0", "127", "32767"];
    assert_eq!(
        u16_expected,
        get_cast_values::<UInt16Type>(&i16_array, &DataType::UInt16)
    );

    let u8_expected = vec!["null", "null", "0", "127", "null"];
    assert_eq!(
        u8_expected,
        get_cast_values::<UInt8Type>(&i16_array, &DataType::UInt8)
    );
}

#[test]
fn test_cast_from_date32() {
    let i32_values: Vec<i32> = vec![
        i32::MIN,
        i16::MIN as i32,
        i8::MIN as i32,
        0,
        i8::MAX as i32,
        i16::MAX as i32,
        i32::MAX,
    ];
    let date32_array: ArrayRef = Arc::new(Date32Array::from(i32_values));

    let i64_expected = vec![
        "-2147483648",
        "-32768",
        "-128",
        "0",
        "127",
        "32767",
        "2147483647",
    ];
    assert_eq!(
        i64_expected,
        get_cast_values::<Int64Type>(&date32_array, &DataType::Int64)
    );
}

#[test]
#[cfg_attr(miri, ignore)] // Unsupported inline assembly
fn test_cast_from_int8() {
    let i8_values: Vec<i8> = vec![i8::MIN, 0, i8::MAX];
    let i8_array = Int8Array::from(i8_values);

    let f64_expected = vec!["-128.0", "0.0", "127.0"];
    assert_eq!(
        f64_expected,
        get_cast_values::<Float64Type>(&i8_array, &DataType::Float64)
    );

    let f32_expected = vec!["-128.0", "0.0", "127.0"];
    assert_eq!(
        f32_expected,
        get_cast_values::<Float32Type>(&i8_array, &DataType::Float32)
    );

    let f16_expected = vec!["-128.0", "0.0", "127.0"];
    assert_eq!(
        f16_expected,
        get_cast_values::<Float16Type>(&i8_array, &DataType::Float16)
    );

    let i64_expected = vec!["-128", "0", "127"];
    assert_eq!(
        i64_expected,
        get_cast_values::<Int64Type>(&i8_array, &DataType::Int64)
    );

    let i32_expected = vec!["-128", "0", "127"];
    assert_eq!(
        i32_expected,
        get_cast_values::<Int32Type>(&i8_array, &DataType::Int32)
    );

    let i16_expected = vec!["-128", "0", "127"];
    assert_eq!(
        i16_expected,
        get_cast_values::<Int16Type>(&i8_array, &DataType::Int16)
    );

    let i8_expected = vec!["-128", "0", "127"];
    assert_eq!(
        i8_expected,
        get_cast_values::<Int8Type>(&i8_array, &DataType::Int8)
    );

    let u64_expected = vec!["null", "0", "127"];
    assert_eq!(
        u64_expected,
        get_cast_values::<UInt64Type>(&i8_array, &DataType::UInt64)
    );

    let u32_expected = vec!["null", "0", "127"];
    assert_eq!(
        u32_expected,
        get_cast_values::<UInt32Type>(&i8_array, &DataType::UInt32)
    );

    let u16_expected = vec!["null", "0", "127"];
    assert_eq!(
        u16_expected,
        get_cast_values::<UInt16Type>(&i8_array, &DataType::UInt16)
    );

    let u8_expected = vec!["null", "0", "127"];
    assert_eq!(
        u8_expected,
        get_cast_values::<UInt8Type>(&i8_array, &DataType::UInt8)
    );
}

/// Convert `array` into a vector of strings by casting to data type dt
fn get_cast_values<T>(array: &dyn Array, dt: &DataType) -> Vec<String>
where
    T: ArrowPrimitiveType,
{
    let c = cast(array, dt).unwrap();
    let a = c.as_primitive::<T>();
    let mut v: Vec<String> = vec![];
    for i in 0..array.len() {
        if a.is_null(i) {
            v.push("null".to_string())
        } else {
            v.push(format!("{:?}", a.value(i)));
        }
    }
    v
}

trait TestInt: Copy + Default + PartialEq + std::fmt::Debug {
    fn from_i128(v: i128) -> Option<Self>;
    fn to_i128(self) -> i128;
    fn arbitrary(seed: u64) -> Self;
    fn min_i128() -> i128;
    fn max_i128() -> i128;
}

macro_rules! impl_test_int {
    ($t:ty, $arbitrary:expr) => {
        impl TestInt for $t {
            fn from_i128(v: i128) -> Option<Self> {
                <$t>::try_from(v).ok()
            }

            fn to_i128(self) -> i128 {
                self as i128
            }

            fn arbitrary(seed: u64) -> Self {
                ($arbitrary)(seed)
            }

            fn min_i128() -> i128 {
                <$t>::MIN as i128
            }

            fn max_i128() -> i128 {
                <$t>::MAX as i128
            }
        }
    };
}

impl_test_int!(u8, |seed: u64| seed as u8);
impl_test_int!(u16, |seed: u64| seed as u16);
impl_test_int!(u32, |seed: u64| seed as u32);
impl_test_int!(u64, |seed: u64| seed);
impl_test_int!(i8, |seed: u64| seed as i8);
impl_test_int!(i16, |seed: u64| seed as i16);
impl_test_int!(i32, |seed: u64| seed as i32);
impl_test_int!(i64, |seed: u64| seed as i64);

struct TestRng(u64);

impl TestRng {
    fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
}

fn make_test_array<F: ArrowPrimitiveType>(
    values: Vec<F::Native>,
    valid: Option<Vec<bool>>,
) -> PrimitiveArray<F> {
    let nulls = valid.map(|valid| NullBuffer::new(BooleanBuffer::from(valid.as_slice())));
    PrimitiveArray::new(ScalarBuffer::from(values), nulls)
}

fn edge_values<F, T>(in_range: &impl Fn(F::Native) -> bool) -> Vec<F::Native>
where
    F: ArrowPrimitiveType,
    T: ArrowPrimitiveType,
    F::Native: TestInt,
    T::Native: TestInt,
{
    let s_min = F::Native::min_i128();
    let s_max = F::Native::max_i128();
    let t_min = T::Native::min_i128();
    let t_max = T::Native::max_i128();
    let candidates = [
        s_min,
        s_min.saturating_add(1),
        s_max.saturating_sub(1),
        s_max,
        t_min.saturating_sub(1),
        t_min,
        t_min.saturating_add(1),
        t_min / 2,
        t_max / 2,
        t_max.saturating_sub(1),
        t_max,
        t_max.saturating_add(1),
        -129,
        -128,
        -127,
        -1,
        0,
        1,
        126,
        127,
        128,
        255,
        256,
        32_767,
        32_768,
        65_535,
        65_536,
    ];
    let mut values = Vec::new();
    for value in candidates {
        if let Some(value) = F::Native::from_i128(value) {
            values.push(value);
        }
    }
    for seed in 0..64u64 {
        values.push(F::Native::arbitrary(
            seed.wrapping_mul(0x9e37_79b9_7f4a_7c15),
        ));
    }
    assert!(values.iter().any(|v| !in_range(*v)));
    values
}

fn check_cast_result<F, T>(
    label: &str,
    array: &PrimitiveArray<F>,
    safe: bool,
    in_range: impl Fn(F::Native) -> bool,
) where
    F: ArrowPrimitiveType,
    T: ArrowPrimitiveType,
    F::Native: TestInt,
    T::Native: TestInt,
{
    let options = CastOptions {
        safe,
        ..Default::default()
    };
    let result = cast_with_options(array, &T::DATA_TYPE, &options);

    let mut expected_values = vec![T::Native::default(); array.len()];
    let mut expected_valid = vec![true; array.len()];
    let mut first_error: Option<F::Native> = None;
    for i in 0..array.len() {
        if array.is_null(i) {
            expected_valid[i] = false;
            continue;
        }
        let value = array.value(i);
        if in_range(value) {
            expected_values[i] = T::Native::from_i128(value.to_i128()).unwrap();
        } else if safe {
            expected_valid[i] = false;
        } else {
            first_error = Some(value);
            break;
        }
    }

    if let Some(value) = first_error {
        let expected = format!("Can't cast value {value:?} to type {}", T::DATA_TYPE);
        match result {
            Err(ArrowError::CastError(message)) => {
                assert_eq!(message, expected, "{label} safe={safe}");
            }
            Err(other) => panic!("{label} safe={safe}: unexpected error {other:?}"),
            Ok(_) => panic!("{label} safe={safe}: expected error but cast succeeded"),
        }
        return;
    }

    let actual = result.unwrap_or_else(|e| panic!("{label} safe={safe}: unexpected error {e:?}"));
    let actual = actual.as_primitive::<T>();
    let expected_nulls = expected_valid.iter().filter(|valid| !**valid).count();
    assert_eq!(actual.len(), array.len(), "{label} safe={safe}: length");
    assert_eq!(
        actual.null_count(),
        expected_nulls,
        "{label} safe={safe}: null_count"
    );
    for i in 0..array.len() {
        assert_eq!(
            actual.is_valid(i),
            expected_valid[i],
            "{label} safe={safe}: validity at {i}"
        );
        if expected_valid[i] {
            assert_eq!(
                actual.value(i),
                expected_values[i],
                "{label} safe={safe}: value at {i}"
            );
        }
    }
}

fn check_array_both_modes<F, T>(
    label: &str,
    array: &PrimitiveArray<F>,
    in_range: &impl Fn(F::Native) -> bool,
) where
    F: ArrowPrimitiveType,
    T: ArrowPrimitiveType,
    F::Native: TestInt,
    T::Native: TestInt,
{
    check_cast_result::<F, T>(label, array, true, in_range);
    check_cast_result::<F, T>(label, array, false, in_range);
}

fn check_integer_pair<F, T>(name: &str, in_range: impl Fn(F::Native) -> bool)
where
    F: ArrowPrimitiveType,
    T: ArrowPrimitiveType,
    F::Native: TestInt,
    T::Native: TestInt,
{
    let edges = edge_values::<F, T>(&in_range);
    let invalid1 = *edges.iter().find(|v| !in_range(**v)).unwrap();
    let invalid2 = edges
        .iter()
        .copied()
        .find(|&v| !in_range(v) && v != invalid1)
        .unwrap_or(invalid1);
    let zero = F::Native::from_i128(0).unwrap();

    let no_nulls = make_test_array::<F>(edges.clone(), None);
    check_array_both_modes::<F, T>(&format!("{name} edges"), &no_nulls, &in_range);

    let valid: Vec<bool> = (0..edges.len()).map(|i| i % 3 != 0).collect();
    let mut values = edges.clone();
    for (value, &valid) in values.iter_mut().zip(&valid) {
        if !valid {
            *value = invalid1;
        }
    }
    let with_nulls = make_test_array::<F>(values, Some(valid));
    check_array_both_modes::<F, T>(&format!("{name} edges_with_nulls"), &with_nulls, &in_range);

    let null_only: Vec<bool> = (0..137).map(|i| i % 10 != 0).collect();
    let values = (0..137)
        .map(|i| if null_only[i] { zero } else { invalid1 })
        .collect();
    let null_only = make_test_array::<F>(values, Some(null_only));
    check_array_both_modes::<F, T>(&format!("{name} null_slot_overflow"), &null_only, &in_range);

    let all_null_values = (0..130)
        .map(|i| if i % 2 == 0 { invalid1 } else { invalid2 })
        .collect();
    let all_null = make_test_array::<F>(all_null_values, Some(vec![false; 130]));
    check_array_both_modes::<F, T>(&format!("{name} all_null"), &all_null, &in_range);
    let all_null_zero = make_test_array::<F>(vec![zero; 130], Some(vec![false; 130]));
    check_array_both_modes::<F, T>(&format!("{name} all_null_zero"), &all_null_zero, &in_range);

    let dense_valid: Vec<bool> = (0..131).map(|i| i % 10 != 1).collect();
    let dense_values = (0..131)
        .map(|i| if dense_valid[i] { invalid1 } else { invalid2 })
        .collect();
    let dense = make_test_array::<F>(dense_values, Some(dense_valid));
    check_array_both_modes::<F, T>(&format!("{name} dense_overflow"), &dense, &in_range);

    let mut first_values = vec![zero; 130];
    let mut first_valid = vec![true; 130];
    first_values[5] = invalid2;
    first_valid[5] = false;
    first_values[10] = invalid1;
    first_values[20] = invalid2;
    let first = make_test_array::<F>(first_values, Some(first_valid));
    check_array_both_modes::<F, T>(&format!("{name} first_error_order"), &first, &in_range);

    for &len in &[
        0usize, 1, 2, 7, 8, 9, 15, 16, 17, 63, 64, 65, 127, 128, 129, 511, 512, 513,
    ] {
        let values: Vec<F::Native> = (0..len).map(|i| edges[i % edges.len()]).collect();
        let array = make_test_array::<F>(values, None);
        check_array_both_modes::<F, T>(&format!("{name} len_{len}"), &array, &in_range);
    }

    let empty = make_test_array::<F>(Vec::new(), None);
    check_array_both_modes::<F, T>(&format!("{name} empty"), &empty, &in_range);
    let empty_nulls = make_test_array::<F>(Vec::new(), Some(Vec::new()));
    check_array_both_modes::<F, T>(&format!("{name} empty_nulls"), &empty_nulls, &in_range);

    let mut rng = TestRng::new(0x12857 ^ name.len() as u64);
    for distribution in [10u64, 50, 90] {
        let len = 257;
        let valid: Vec<bool> = (0..len).map(|_| rng.next() % 100 >= distribution).collect();
        let values: Vec<F::Native> = (0..len)
            .map(|_| match rng.next() % 4 {
                0 => invalid1,
                1 => invalid2,
                2 => zero,
                _ => edges[(rng.next() as usize) % edges.len()],
            })
            .collect();
        let array = make_test_array::<F>(values, Some(valid));
        check_array_both_modes::<F, T>(
            &format!("{name} random_nulls_{distribution}"),
            &array,
            &in_range,
        );
    }

    let parent_len = 400;
    let parent_valid: Vec<bool> = (0..parent_len).map(|i| i % 10 != 0).collect();
    let parent_values: Vec<F::Native> = (0..parent_len)
        .map(|i| match i % 7 {
            0 => invalid1,
            1 => invalid2,
            _ => edges[i % edges.len()],
        })
        .collect();
    let parent = make_test_array::<F>(parent_values, Some(parent_valid));
    for &(offset, len) in &[
        (1usize, 70usize),
        (3, 300),
        (7, 65),
        (8, 64),
        (63, 70),
        (64, 300),
        (65, 300),
        (1, 0),
        (399, 1),
    ] {
        let sliced = parent.slice(offset, len);
        check_array_both_modes::<F, T>(
            &format!("{name} sliced_{offset}_{len}"),
            &sliced,
            &in_range,
        );
    }
    let parent_all_valid = make_test_array::<F>(vec![zero; 200], Some(vec![true; 200]));
    check_array_both_modes::<F, T>(
        &format!("{name} sliced_all_valid"),
        &parent_all_valid.slice(65, 70),
        &in_range,
    );
    let parent_all_null = make_test_array::<F>(vec![invalid1; 200], Some(vec![false; 200]));
    check_array_both_modes::<F, T>(
        &format!("{name} sliced_all_null"),
        &parent_all_null.slice(63, 70),
        &in_range,
    );

    for pos in 0..300 {
        let mut values = vec![zero; 300];
        values[pos] = invalid1;
        let array = make_test_array::<F>(values, None);
        check_array_both_modes::<F, T>(
            &format!("{name} single_invalid_pos_{pos}"),
            &array,
            &in_range,
        );
    }
}

#[test]
fn test_fallible_integer_cast_matrix() {
    check_integer_pair::<UInt8Type, Int8Type>("u8_to_i8", |v: u8| i8::try_from(v).is_ok());
    check_integer_pair::<UInt16Type, UInt8Type>("u16_to_u8", |v: u16| u8::try_from(v).is_ok());
    check_integer_pair::<UInt16Type, Int8Type>("u16_to_i8", |v: u16| i8::try_from(v).is_ok());
    check_integer_pair::<UInt16Type, Int16Type>("u16_to_i16", |v: u16| i16::try_from(v).is_ok());
    check_integer_pair::<UInt32Type, UInt8Type>("u32_to_u8", |v: u32| u8::try_from(v).is_ok());
    check_integer_pair::<UInt32Type, UInt16Type>("u32_to_u16", |v: u32| u16::try_from(v).is_ok());
    check_integer_pair::<UInt32Type, Int8Type>("u32_to_i8", |v: u32| i8::try_from(v).is_ok());
    check_integer_pair::<UInt32Type, Int16Type>("u32_to_i16", |v: u32| i16::try_from(v).is_ok());
    check_integer_pair::<UInt32Type, Int32Type>("u32_to_i32", |v: u32| i32::try_from(v).is_ok());
    check_integer_pair::<UInt64Type, UInt8Type>("u64_to_u8", |v: u64| u8::try_from(v).is_ok());
    check_integer_pair::<UInt64Type, UInt16Type>("u64_to_u16", |v: u64| u16::try_from(v).is_ok());
    check_integer_pair::<UInt64Type, UInt32Type>("u64_to_u32", |v: u64| u32::try_from(v).is_ok());
    check_integer_pair::<UInt64Type, Int8Type>("u64_to_i8", |v: u64| i8::try_from(v).is_ok());
    check_integer_pair::<UInt64Type, Int16Type>("u64_to_i16", |v: u64| i16::try_from(v).is_ok());
    check_integer_pair::<UInt64Type, Int32Type>("u64_to_i32", |v: u64| i32::try_from(v).is_ok());
    check_integer_pair::<UInt64Type, Int64Type>("u64_to_i64", |v: u64| i64::try_from(v).is_ok());
    check_integer_pair::<Int8Type, UInt8Type>("i8_to_u8", |v: i8| u8::try_from(v).is_ok());
    check_integer_pair::<Int8Type, UInt16Type>("i8_to_u16", |v: i8| u16::try_from(v).is_ok());
    check_integer_pair::<Int8Type, UInt32Type>("i8_to_u32", |v: i8| u32::try_from(v).is_ok());
    check_integer_pair::<Int8Type, UInt64Type>("i8_to_u64", |v: i8| u64::try_from(v).is_ok());
    check_integer_pair::<Int16Type, UInt8Type>("i16_to_u8", |v: i16| u8::try_from(v).is_ok());
    check_integer_pair::<Int16Type, UInt16Type>("i16_to_u16", |v: i16| u16::try_from(v).is_ok());
    check_integer_pair::<Int16Type, UInt32Type>("i16_to_u32", |v: i16| u32::try_from(v).is_ok());
    check_integer_pair::<Int16Type, UInt64Type>("i16_to_u64", |v: i16| u64::try_from(v).is_ok());
    check_integer_pair::<Int16Type, Int8Type>("i16_to_i8", |v: i16| i8::try_from(v).is_ok());
    check_integer_pair::<Int32Type, UInt8Type>("i32_to_u8", |v: i32| u8::try_from(v).is_ok());
    check_integer_pair::<Int32Type, UInt16Type>("i32_to_u16", |v: i32| u16::try_from(v).is_ok());
    check_integer_pair::<Int32Type, UInt32Type>("i32_to_u32", |v: i32| u32::try_from(v).is_ok());
    check_integer_pair::<Int32Type, UInt64Type>("i32_to_u64", |v: i32| u64::try_from(v).is_ok());
    check_integer_pair::<Int32Type, Int8Type>("i32_to_i8", |v: i32| i8::try_from(v).is_ok());
    check_integer_pair::<Int32Type, Int16Type>("i32_to_i16", |v: i32| i16::try_from(v).is_ok());
    check_integer_pair::<Int64Type, UInt8Type>("i64_to_u8", |v: i64| u8::try_from(v).is_ok());
    check_integer_pair::<Int64Type, UInt16Type>("i64_to_u16", |v: i64| u16::try_from(v).is_ok());
    check_integer_pair::<Int64Type, UInt32Type>("i64_to_u32", |v: i64| u32::try_from(v).is_ok());
    check_integer_pair::<Int64Type, UInt64Type>("i64_to_u64", |v: i64| u64::try_from(v).is_ok());
    check_integer_pair::<Int64Type, Int8Type>("i64_to_i8", |v: i64| i8::try_from(v).is_ok());
    check_integer_pair::<Int64Type, Int16Type>("i64_to_i16", |v: i64| i16::try_from(v).is_ok());
    check_integer_pair::<Int64Type, Int32Type>("i64_to_i32", |v: i64| i32::try_from(v).is_ok());
}

#[test]
fn test_strict_error_after_null_slot_overflow_across_chunks() {
    // A null-slot overflow in an earlier chunk (including local slot 6) must not
    // hide a valid failure in a later chunk, and its stored error value must be
    // the first valid failing value, not the null-slot payload.
    let mut values = vec![0i64; 300];
    let mut valid = vec![true; 300];
    for p in [0usize, 6, 63, 128, 200] {
        valid[p] = false;
        values[p] = 4_000_000_000;
    }
    values[70] = 3_000_000_000;
    values[80] = 5_000_000_000;
    let array = PrimitiveArray::<Int64Type>::new(
        ScalarBuffer::from(values),
        Some(NullBuffer::new(BooleanBuffer::from(valid.as_slice()))),
    );
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let expect_error = |array: &PrimitiveArray<Int64Type>| match cast_with_options(
        array,
        &DataType::Int32,
        &options,
    ) {
        Err(ArrowError::CastError(message)) => {
            assert_eq!(message, "Can't cast value 3000000000 to type Int32")
        }
        other => panic!("unexpected result: {other:?}"),
    };
    expect_error(&array);

    // Slice with a nonzero value/bitmap offset keeps null-slot exclusion and
    // first-valid-error ordering.
    let sliced = array.slice(69, 100);
    expect_error(&sliced);

    // Strict success when every out-of-range value is under a null slot across
    // multiple chunks, including a remainder chunk and a nonzero slice offset.
    let mut values = vec![0i64; 200];
    let mut valid = vec![true; 200];
    for p in (3..200).step_by(17) {
        valid[p] = false;
        values[p] = 4_000_000_000;
    }
    let array = PrimitiveArray::<Int64Type>::new(
        ScalarBuffer::from(values),
        Some(NullBuffer::new(BooleanBuffer::from(valid.as_slice()))),
    );
    let out = cast_with_options(&array, &DataType::Int32, &options).unwrap();
    let out = out.as_primitive::<Int32Type>();
    assert_eq!(out.len(), 200);
    assert_eq!(out.null_count(), array.null_count());

    let sliced = array.slice(3, 150);
    let out = cast_with_options(&sliced, &DataType::Int32, &options).unwrap();
    assert_eq!(out.len(), 150);
    assert_eq!(out.null_count(), sliced.null_count());
}
