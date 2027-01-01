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
    Array, ArrayRef, ArrowNativeTypeOp, BooleanArray, Date32Array, Float16Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray, PrimitiveArray,
    StringArray, StringViewArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_cast::display::FormatOptions;
use arrow_cast::{CastOptions, can_cast_types, cast, cast_with_options, f64_to_f16};
use arrow_schema::DataType;
use arrow_schema::DataType::{
    Boolean, Float16, Float32, Float64, Int8, Int16, Int32, Int64, LargeUtf8, UInt8, UInt16,
    UInt32, UInt64, Utf8, Utf8View,
};
use half::f16;
use rstest::rstest;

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

#[rstest]
#[case::utf8(Arc::new(StringArray::from(vec!["5", "6", "seven", "8", "9.1"])))]
#[case::utf8view(Arc::new(StringViewArray::from(vec!["5", "6", "seven", "8", "9.1"])))]
fn test_cast_string_to_i32(#[case] array: ArrayRef) {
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
fn test_cast_every_f16_to_f32_and_f64() {
    let input = Float16Array::from_iter_values((0..=u16::MAX).map(f16::from_bits));
    let f32s = cast(&input, &Float32).unwrap();
    let f64s = cast(&input, &Float64).unwrap();
    let f32s = f32s.as_primitive::<Float32Type>().values();
    let f64s = f64s.as_primitive::<Float64Type>().values();
    assert_eq!((f32s.len(), f64s.len()), (input.len(), input.len()));
    for (i, v) in input.values().iter().enumerate() {
        // The `const` conversions never use the CPU's `f16` instructions.
        if v.is_nan() {
            assert!(f32s[i].is_nan() && f64s[i].is_nan(), "{i:#x}");
        } else {
            assert_eq!(f32s[i].to_bits(), v.to_f32_const().to_bits(), "{i:#x}");
            assert_eq!(f64s[i].to_bits(), v.to_f64_const().to_bits(), "{i:#x}");
        }
    }
}

// Every midpoint of two adjacent f16 values, and of f16::MAX and 2^16, ties to
// even, and the f32 on each side of it rounds to that side.
#[test]
#[cfg_attr(miri, ignore)] // Takes too long
fn test_cast_f32_to_f16_at_every_midpoint() {
    let mut input = vec![
        0.0,
        -0.0,
        f32::INFINITY,
        f32::NEG_INFINITY,
        f32::MAX,
        f32::MIN,
    ];
    let mut expected = vec![0, 0x8000, 0x7c00, 0xfc00, 0x7c00, 0xfc00];
    for bits in 0..=0x7bffu16 {
        let low = f16::from_bits(bits).to_f32_const();
        let high = match bits {
            0x7bff => 65536.0,
            _ => f16::from_bits(bits + 1).to_f32_const(),
        };
        let midpoint = f32::midpoint(low, high);
        for (sign, s) in [(0, 1.0), (0x8000, -1.0)] {
            input.extend([midpoint.next_down(), midpoint, midpoint.next_up()].map(|v| s * v));
            expected.extend([bits, bits + (bits & 1), bits + 1].map(|bits| bits | sign));
        }
    }
    let out = cast(&Float32Array::from(input.clone()), &Float16).unwrap();
    let out = out.as_primitive::<Float16Type>().values();
    assert_eq!(out.len(), input.len());
    for ((v, out), expected) in input.iter().zip(out).zip(expected) {
        assert_eq!(out.to_bits(), expected, "{v:e}");
    }

    let nan = cast(&Float32Array::from(vec![f32::NAN, -f32::NAN]), &Float16).unwrap();
    let nan = nan.as_primitive::<Float16Type>().values();
    assert!(nan.iter().all(|v| v.is_nan()));
}

// Lengths on both sides of the 4 and 8 value vectors `half` uses, sliced, and with
// nulls.
#[test]
fn test_cast_f16_to_and_from_wider_floats_short_sliced_arrays() {
    let values = (0..40).map(|i| (i % 3 != 0).then_some(i as f64 - 20.5));
    let f64s: ArrayRef = Arc::new(Float64Array::from_iter(values));
    let f32s = cast(&f64s, &Float32).unwrap();
    let f16s = Float16Array::from_iter(
        f64s.as_primitive::<Float64Type>()
            .iter()
            .map(|v| v.map(f16::from_f64_const)),
    );
    let f16s: ArrayRef = Arc::new(f16s);
    for (from, to) in [(&f16s, &f32s), (&f16s, &f64s), (&f32s, &f16s)] {
        for len in 0..=33 {
            let out = cast(&from.slice(5, len), to.data_type()).unwrap();
            assert_eq!(&out, &to.slice(5, len), "{len}");
        }
    }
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

#[rstest]
#[case::utf8(Arc::new(StringArray::from(vec!["true", "false", "invalid", " Y ", ""])))]
#[case::utf8view(Arc::new(StringViewArray::from(vec!["true", "false", "invalid", " Y ", ""])))]
fn test_cast_string_to_bool(#[case] strings: ArrayRef) {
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

#[rstest]
#[case::no_nulls(None)]
#[case::mixed_nulls(Some(NullBuffer::from(
    [false, true, true, false, true, true].repeat(12),
)))]
#[case::all_nulls(Some(NullBuffer::new_null(72)))]
fn test_cast_bool_numeric_sliced(
    #[case] nulls: Option<NullBuffer>,
    #[values(
        Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float16, Float32, Float64
    )]
    data_type: DataType,
) {
    // Include true values under nulls and slices crossing a bitmap word boundary.
    let booleans = BooleanArray::new(
        BooleanBuffer::from([true, false, true, false, true, false].repeat(12)),
        nulls.clone(),
    );
    let numbers = Int32Array::new([1, 0, 1, 0, 1, 0].repeat(12).into(), nulls);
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

#[rstest]
#[case::no_nulls(None)]
#[case::mixed_nulls(Some(NullBuffer::from([false, false, true, true].repeat(18))))]
#[case::all_nulls(Some(NullBuffer::new_null(72)))]
fn test_cast_bool_to_string(
    #[case] nulls: Option<NullBuffer>,
    #[values((0, 72), (3, 65), (72, 0))] slice: (usize, usize),
    #[values(Utf8, LargeUtf8, Utf8View)] data_type: DataType,
) {
    // Include both Boolean values under nulls, an unaligned slice, and an empty slice.
    let array = BooleanArray::new(BooleanBuffer::from([true, false].repeat(36)), nulls);
    let expected: Vec<_> = ["true", "false"]
        .repeat(36)
        .into_iter()
        .enumerate()
        .map(|(i, value)| array.is_valid(i).then_some(value))
        .collect();
    let (offset, len) = slice;
    let input = array.slice(offset, len);
    let actual = cast(&input, &data_type).unwrap();
    let values: Vec<_> = match data_type {
        Utf8 => actual.as_string::<i32>().iter().collect(),
        LargeUtf8 => actual.as_string::<i64>().iter().collect(),
        Utf8View => actual.as_string_view().iter().collect(),
        _ => unreachable!(),
    };
    assert_eq!(values, expected[offset..offset + len]);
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

/// Asserts that casting `array` to `T` nulls the values that don't fit with
/// `safe: true`, and returns an error for the first of them with `safe: false`.
///
/// `to_i128` returns the integer that `v` converts to, or `None` if there is none.
/// `i128` holds every value of `T`, so `try_from` on it decides what fits without
/// using the cast under test.
fn check_cast_to_integer<F, T>(
    array: &PrimitiveArray<F>,
    to_i128: impl Fn(F::Native) -> Option<i128>,
) where
    F: ArrowPrimitiveType,
    T: ArrowPrimitiveType<Native: TryFrom<i128>>,
{
    let convert = |v: F::Native| T::Native::try_from(to_i128(v)?).ok();
    let expected: PrimitiveArray<T> = array.iter().map(|v| v.and_then(convert)).collect();
    let cast = |safe| {
        let options = CastOptions {
            safe,
            ..Default::default()
        };
        cast_with_options(array, &T::DATA_TYPE, &options)
    };

    let safe = cast(true).unwrap();
    assert_eq!(safe.as_primitive::<T>(), &expected);
    if array.nulls().is_none() && expected.null_count() == 0 {
        assert!(safe.nulls().is_none());
    }
    match array.iter().flatten().find(|&v| convert(v).is_none()) {
        Some(v) => assert_eq!(
            cast(false).unwrap_err().to_string(),
            format!(
                "Cast error: Can't cast value {v:?} to type {}",
                T::DATA_TYPE
            )
        ),
        None => assert_eq!(cast(false).unwrap().as_primitive::<T>(), &expected),
    }
}

fn check_integer_pair<F, T>()
where
    F: ArrowPrimitiveType<Native: Into<i128> + TryFrom<i128>>,
    T: ArrowPrimitiveType<Native: Into<i128> + TryFrom<i128>>,
{
    let bounds: [i128; 5] = [
        0,
        F::Native::MIN_TOTAL_ORDER.into(),
        F::Native::MAX_TOTAL_ORDER.into(),
        T::Native::MIN_TOTAL_ORDER.into(),
        T::Native::MAX_TOTAL_ORDER.into(),
    ];
    let edges: Vec<F::Native> = bounds
        .iter()
        .flat_map(|b| [b - 1, *b, b + 1])
        .filter_map(|v| F::Native::try_from(v).ok())
        .collect();
    check_edges_cast_to_integer::<F, T>(edges, |v| Some(v.into()));
}

/// Casts `edges`, and the edges that fit, with several null patterns and slices.
fn check_edges_cast_to_integer<F, T>(
    edges: Vec<F::Native>,
    to_i128: impl Fn(F::Native) -> Option<i128> + Copy,
) where
    F: ArrowPrimitiveType,
    T: ArrowPrimitiveType<Native: TryFrom<i128>>,
{
    let fits = |v: &F::Native| to_i128(*v).is_some_and(|v| T::Native::try_from(v).is_ok());
    let (fitting, overflowing): (Vec<_>, Vec<_>) = edges.iter().copied().partition(fits);

    let no_nulls = |values: &[F::Native]| PrimitiveArray::<F>::new(values.to_vec().into(), None);
    let with_nulls = |valid: &[F::Native], null: &[F::Native]| {
        let nulls = [vec![true; valid.len()], vec![false; null.len()]].concat();
        PrimitiveArray::<F>::new([valid, null].concat().into(), Some(nulls.into()))
    };
    let edges_with_nulls = with_nulls(&edges, &edges);
    for i in 0..edges_with_nulls.len() {
        check_cast_to_integer::<F, T>(&edges_with_nulls.slice(i, 1), to_i128);
    }
    for array in [
        edges_with_nulls,
        no_nulls(&edges),
        no_nulls(&fitting),
        with_nulls(&fitting, &fitting),
        with_nulls(&fitting, &overflowing),
        // Enough null slots to keep the checked kernels
        with_nulls(&edges, &edges.repeat(4)),
        with_nulls(&[], &edges),
    ] {
        check_cast_to_integer::<F, T>(&array, to_i128);
        check_cast_to_integer::<F, T>(&array.slice(1, array.len() - 1), to_i128);
        check_cast_to_integer::<F, T>(&array.slice(0, 0), to_i128);
    }
}

fn check_integer_overflow_positions<F, T>()
where
    F: ArrowPrimitiveType<Native: Into<i128> + TryFrom<i128>>,
    T: ArrowPrimitiveType<Native: Into<i128> + TryFrom<i128>>,
{
    let Some(bad) = [F::Native::MIN_TOTAL_ORDER, F::Native::MAX_TOTAL_ORDER]
        .into_iter()
        .find(|&v| T::Native::try_from(v.into()).is_err())
    else {
        return;
    };
    check_bad_value_positions::<F, T>(bad, |v| Some(v.into()));
}

/// Moves `bad` through every lane of the vector loop and its remainder, in a valid
/// slot and in a null one.
fn check_bad_value_positions<F, T>(
    bad: F::Native,
    to_i128: impl Fn(F::Native) -> Option<i128> + Copy,
) where
    F: ArrowPrimitiveType,
    T: ArrowPrimitiveType<Native: TryFrom<i128>>,
{
    // Two iterations of a 128-row loop, 32 `i8` lanes of AVX2 unrolled four times, and a remainder.
    const LEN: usize = 300;
    for i in 0..LEN {
        let next = (i + 1) % LEN;
        for (bad_slots, null_slot) in [(&[i][..], None), (&[i], Some(i)), (&[i, next], Some(next))]
        {
            let mut values = vec![F::Native::default(); LEN];
            bad_slots.iter().for_each(|&slot| values[slot] = bad);
            let nulls = null_slot.map(|null| (0..LEN).map(|slot| slot != null).collect());
            let array = PrimitiveArray::<F>::new(values.into(), nulls);
            check_cast_to_integer::<F, T>(&array, to_i128);
            check_cast_to_integer::<F, T>(&array.slice(3, LEN - 3), to_i128);
        }
    }
}

/// Calls `$check` for every pair of integer types.
macro_rules! check_integer_pairs {
    ($check:ident) => {
        check_integer_pairs!(
            $check, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type,
            UInt64Type
        )
    };
    ($check:ident, $($from:ty),*) => {$(
        $check::<$from, Int8Type>();
        $check::<$from, Int16Type>();
        $check::<$from, Int32Type>();
        $check::<$from, Int64Type>();
        $check::<$from, UInt8Type>();
        $check::<$from, UInt16Type>();
        $check::<$from, UInt32Type>();
        $check::<$from, UInt64Type>();
    )*};
}

#[test]
fn test_cast_between_integers() {
    check_integer_pairs!(check_integer_pair);
}

#[test]
fn test_cast_to_integer_drops_empty_null_buffer() {
    let int64: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(1), Some(2)]));
    let float64 = cast(&int64, &DataType::Float64).unwrap();
    for array in [int64, float64] {
        let array = array.slice(1, 2);
        assert!(array.nulls().is_some());
        let cast = cast(&array, &DataType::Int32).unwrap();
        assert!(cast.nulls().is_none());
    }
}

#[test]
#[cfg_attr(miri, ignore)] // Checks the lanes of vectorized loops, which Miri doesn't run
fn test_cast_between_integers_overflow_positions() {
    check_integer_pairs!(check_integer_overflow_positions);
}

/// Returns `v` truncated toward zero, or `None` for NaN and infinity.
fn truncate_to_i128(v: f64) -> Option<i128> {
    v.is_finite().then(|| v.trunc() as i128)
}

/// Calls `$check::<$from, T>($arg, $to_i128)` for every integer type `T`.
macro_rules! check_float_to_integers {
    ($check:ident, $from:ty, $arg:expr, $to_i128:expr) => {
        check_float_to_integers!(
            $check, $from, $arg, $to_i128, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type,
            UInt16Type, UInt32Type, UInt64Type
        )
    };
    ($check:ident, $from:ty, $arg:expr, $to_i128:expr, $($to:ty),*) => {$(
        $check::<$from, $to>($arg, $to_i128);
    )*};
}

#[test]
fn test_cast_float_to_integer() {
    // The limits of the integer types, and the magnitudes from which `f32` and `f64`
    // no longer hold a fraction or every integer.
    let limits = [7, 8, 15, 16, 23, 24, 31, 32, 51, 52, 53, 63, 64].map(|e| 2f64.powi(e));
    let mut values = vec![0.0, f64::MIN_POSITIVE, f64::MAX, f64::INFINITY, f64::NAN];
    for limit in limits {
        values.extend([-1.0, -0.5, 0.0, 0.5, 1.0].map(|offset| limit + offset));
    }
    values.extend([0.5, 0.9, 1.0, 1.5]);
    let values: Vec<f64> = values.into_iter().flat_map(|v| [v, -v]).collect();

    let f64s: Vec<f64> = values
        .iter()
        .flat_map(|v| [v.next_down(), *v, v.next_up()])
        .collect();
    let f32s: Vec<f32> = values
        .iter()
        .map(|v| *v as f32)
        .flat_map(|v| [v.next_down(), v, v.next_up()])
        .collect();
    let f16s: Vec<f16> = values.iter().map(|v| f16::from_f64(*v)).collect();
    // One value from 2^51 up sends the whole array to the checked kernel, so the
    // smaller values also run without the others.
    let small_f64s: Vec<f64> = f64s
        .iter()
        .copied()
        .filter(|v| v.abs() < 2f64.powi(51))
        .collect();
    let small_f32s: Vec<f32> = f32s
        .iter()
        .copied()
        .filter(|v| v.abs() < 2f32.powi(51))
        .collect();
    for values in [f64s, small_f64s] {
        check_float_to_integers!(
            check_edges_cast_to_integer,
            Float64Type,
            values.clone(),
            truncate_to_i128
        );
    }
    for values in [f32s, small_f32s] {
        check_float_to_integers!(
            check_edges_cast_to_integer,
            Float32Type,
            values.clone(),
            |v: f32| truncate_to_i128(v.into())
        );
    }
    check_float_to_integers!(
        check_edges_cast_to_integer,
        Float16Type,
        f16s.clone(),
        |v: f16| truncate_to_i128(v.into())
    );
}

#[test]
#[cfg_attr(miri, ignore)] // Checks the lanes of vectorized loops, which Miri doesn't run
fn test_cast_float_to_integer_bad_value_positions() {
    for bad in [f64::NAN, f64::INFINITY, -1e30] {
        check_float_to_integers!(
            check_bad_value_positions,
            Float64Type,
            bad,
            truncate_to_i128
        );
        check_float_to_integers!(
            check_bad_value_positions,
            Float32Type,
            bad as f32,
            |v: f32| truncate_to_i128(v.into())
        );
    }
}
