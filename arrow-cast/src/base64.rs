// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Functions for converting data in [`GenericBinaryArray`] such as [`StringArray`] to/from base64 encoded strings
//!
//! [`StringArray`]: arrow_array::StringArray

use arrow_array::{Array, GenericBinaryArray, GenericStringArray, OffsetSizeTrait};
use arrow_buffer::{Buffer, OffsetBuffer};
use arrow_schema::ArrowError;
use base64::encoded_len;
use base64::engine::Config;

pub use base64::prelude::*;

/// Base64 encode each element of `array` with the provided [`Engine`]
///
/// # Panics
///
/// Panics if the `Engine` emits output that is not valid UTF-8. A correct
/// `Engine` never does, but it is a safe trait so a misbehaving impl could;
/// validating keeps the returned [`GenericStringArray`] sound (#10284).
pub fn b64_encode<E: Engine, O: OffsetSizeTrait>(
    engine: &E,
    array: &GenericBinaryArray<O>,
) -> GenericStringArray<O> {
    let encode_padding = engine.config().encode_padding();
    let (offsets, buffer) = match array.nulls().filter(|n| n.null_count() > 0) {
        None => {
            let lengths = array
                .offsets()
                .lengths()
                .map(|len| encoded_len(len, encode_padding).unwrap());
            let offsets = OffsetBuffer::<O>::from_lengths(lengths);
            let buffer_len = offsets.last().as_usize();
            let mut buffer = vec![0_u8; buffer_len];
            let mut offset = 0;

            for i in 0..array.len() {
                let len = engine
                    .encode_slice(array.value(i), &mut buffer[offset..])
                    .unwrap();
                offset += len;
            }
            assert_eq!(offset, buffer_len);
            (offsets, buffer)
        }
        Some(nulls) if nulls.null_count() == array.len() => {
            (OffsetBuffer::<O>::new_zeroed(array.len()), Vec::new())
        }
        Some(nulls) => {
            let lengths = array
                .offsets()
                .lengths()
                .zip(nulls.iter())
                .map(|(len, valid)| {
                    if valid {
                        encoded_len(len, encode_padding).unwrap()
                    } else {
                        0
                    }
                });
            let offsets = OffsetBuffer::<O>::from_lengths(lengths);
            let buffer_len = offsets.last().as_usize();
            let mut buffer = vec![0_u8; buffer_len];
            let mut offset = 0;

            for (start, end) in nulls.valid_slices() {
                for i in start..end {
                    let len = engine
                        .encode_slice(array.value(i), &mut buffer[offset..])
                        .unwrap();
                    offset += len;
                }
            }
            assert_eq!(offset, buffer_len);
            (offsets, buffer)
        }
    };

    // `try_new` validates UTF-8 instead of trusting the (safe-trait) Engine.
    GenericStringArray::try_new(offsets, Buffer::from_vec(buffer), array.nulls().cloned())
        .expect("Engine produced invalid UTF-8")
}

/// Base64 decode each element of `array` with the provided [`Engine`]
///
/// # Errors
///
/// Returns an error if a value is not valid base64 for `engine`.
pub fn b64_decode<E: Engine, O: OffsetSizeTrait>(
    engine: &E,
    array: &GenericBinaryArray<O>,
) -> Result<GenericBinaryArray<O>, ArrowError> {
    let src_offsets = array.offsets();
    let mut offsets = Vec::with_capacity(array.len() + 1);
    offsets.push(O::usize_as(0));
    let mut offset = 0;

    let mut buffer = match array.nulls().filter(|n| n.null_count() > 0) {
        None => {
            let estimated_len = src_offsets.last().as_usize() - src_offsets.first().as_usize();
            let mut buffer = vec![0; estimated_len];
            for i in 0..array.len() {
                let len = engine
                    .decode_slice(array.value(i), &mut buffer[offset..])
                    .map_err(|err| {
                        ArrowError::InvalidArgumentError(format!("Failed to decode base64: {err}"))
                    })?;
                // Cannot overflow: decoded `len` <= input value length and `array` is valid
                offset += len;
                offsets.push(O::usize_as(offset));
            }
            buffer
        }
        Some(nulls) if nulls.null_count() == array.len() => {
            offsets.resize(array.len() + 1, O::usize_as(0));
            Vec::new()
        }
        Some(nulls) => {
            let estimated_len: usize = nulls
                .valid_slices()
                .map(|(start, end)| src_offsets[end].as_usize() - src_offsets[start].as_usize())
                .sum();
            let mut buffer = vec![0; estimated_len];

            for (start, end) in nulls.valid_slices() {
                offsets.resize(start + 1, O::usize_as(offset));
                for i in start..end {
                    let len = engine
                        .decode_slice(array.value(i), &mut buffer[offset..])
                        .map_err(|err| {
                            ArrowError::InvalidArgumentError(format!(
                                "Failed to decode base64: {err}"
                            ))
                        })?;
                    // Cannot overflow: decoded `len` <= input value length and `array` is valid
                    offset += len;
                    offsets.push(O::usize_as(offset));
                }
            }
            offsets.resize(array.len() + 1, O::usize_as(offset));
            buffer
        }
    };

    buffer.truncate(offset);

    // Safety: offsets monotonically increasing by construction
    let offsets = unsafe { OffsetBuffer::new_unchecked(offsets.into()) };

    GenericBinaryArray::try_new(offsets, Buffer::from_vec(buffer), array.nulls().cloned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::BinaryArray;
    use arrow_buffer::NullBuffer;
    use rand::{RngExt, rng};

    fn test_engine<E: Engine>(e: &E, a: &BinaryArray) {
        let encoded = b64_encode(e, a);
        encoded.to_data().validate_full().unwrap();

        let to_decode = encoded.into();
        let decoded = b64_decode(e, &to_decode).unwrap();
        decoded.to_data().validate_full().unwrap();

        assert_eq!(&decoded, a);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // Takes too long
    fn test_b64() {
        let mut rng = rng();
        let len = rng.random_range(1024..1050);
        let data: BinaryArray = (0..len)
            .map(|_| {
                let len = rng.random_range(0..16);
                Some((0..len).map(|_| rng.random::<u8>()).collect::<Vec<u8>>())
            })
            .collect();

        test_engine(&BASE64_STANDARD, &data);
        test_engine(&BASE64_STANDARD_NO_PAD, &data);
    }

    #[test]
    fn test_b64_decode_invalid_input() {
        let data: BinaryArray = vec![Some(b"!!!not base64!!!".to_vec())]
            .into_iter()
            .collect();
        let err = b64_decode(&BASE64_STANDARD, &data).unwrap_err().to_string();
        assert!(err.contains("Failed to decode base64"), "{err}");
    }

    /// Safe-Rust `Engine` that writes invalid UTF-8 into the encode buffer
    /// (#10284). `b64_encode` must reject it rather than build an unsound
    /// `StringArray`.
    struct EvilEngine;

    impl Engine for EvilEngine {
        type Config = <base64::engine::GeneralPurpose as Engine>::Config;
        type DecodeEstimate = <base64::engine::GeneralPurpose as Engine>::DecodeEstimate;

        fn internal_encode(&self, input: &[u8], output: &mut [u8]) -> usize {
            BASE64_STANDARD.internal_encode(input, output)
        }
        fn internal_decoded_len_estimate(&self, input_len: usize) -> Self::DecodeEstimate {
            BASE64_STANDARD.internal_decoded_len_estimate(input_len)
        }
        fn internal_decode(
            &self,
            input: &[u8],
            output: &mut [u8],
            estimate: Self::DecodeEstimate,
        ) -> Result<base64::engine::DecodeMetadata, base64::DecodeSliceError> {
            BASE64_STANDARD.internal_decode(input, output, estimate)
        }
        fn config(&self) -> &Self::Config {
            BASE64_STANDARD.config()
        }
        fn encode_slice<T: AsRef<[u8]>>(
            &self,
            input: T,
            output_buf: &mut [u8],
        ) -> Result<usize, base64::EncodeSliceError> {
            let len = BASE64_STANDARD.encode_slice(input, output_buf)?;
            for b in &mut output_buf[..len] {
                *b = 0xFF; // invalid UTF-8, but correct length
            }
            Ok(len)
        }

        fn padding(&self) -> base64::alphabet::Symbol {
            base64::alphabet::Symbol::new(b'=').unwrap()
        }
    }

    #[test]
    #[should_panic(expected = "produced invalid UTF-8")]
    fn test_b64_encode_rejects_invalid_utf8() {
        let data: BinaryArray = vec![Some(b"hello".to_vec())].into_iter().collect();
        let _ = b64_encode(&EvilEngine, &data);
    }

    #[test]
    #[should_panic(expected = "produced invalid UTF-8")]
    fn test_b64_encode_rejects_invalid_utf8_with_nulls() {
        let offsets = OffsetBuffer::<i32>::from_lengths([5, 5]);
        let values = Buffer::from_vec(b"helloWORLD".to_vec());
        let nulls = Some(NullBuffer::from(vec![false, true]));
        let data = BinaryArray::new(offsets, values, nulls);
        let _ = b64_encode(&EvilEngine, &data);
    }

    #[test]
    fn test_b64_encode_all_null_skips_engine() {
        let offsets = OffsetBuffer::<i32>::from_lengths([5, 7]);
        let values = Buffer::from_vec(b"hello1234567".to_vec());
        let nulls = Some(NullBuffer::new_null(2));
        let data = BinaryArray::new(offsets, values, nulls);

        // `EvilEngine` would produce invalid UTF-8 if invoked on null slots.
        let encoded = b64_encode(&EvilEngine, &data);
        encoded.to_data().validate_full().unwrap();
        assert_eq!(encoded.len(), 2);
        assert_eq!(encoded.null_count(), 2);
        assert_eq!(encoded.values().len(), 0);
    }

    fn make_retained_array<O: OffsetSizeTrait>(
        payloads: &[&[u8]],
        validity: Option<&[bool]>,
    ) -> GenericBinaryArray<O> {
        let offsets = OffsetBuffer::<O>::from_lengths(payloads.iter().map(|p| p.len()));
        let values: Vec<u8> = payloads.iter().flat_map(|p| p.iter().copied()).collect();
        let nulls = validity.map(|v| NullBuffer::from(v.to_vec()));
        GenericBinaryArray::<O>::new(offsets, Buffer::from_vec(values), nulls)
    }

    fn assert_retained_null_roundtrip<E: Engine, O: OffsetSizeTrait>(engine: &E) {
        let payloads: Vec<Vec<u8>> = vec![
            b"a".to_vec(),
            vec![0xAB; 512],
            b"hello world".to_vec(),
            vec![0xCD; 1024],
            b"".to_vec(),
            b"arrow-rs base64".to_vec(),
            vec![0xEF; 768],
            b"xy".to_vec(),
        ];
        let refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();

        // 0% nulls, 50% nulls, 100% nulls, and empty array
        let mixed = [true, false, true, false, true, false, false, true];
        let all_null = [false; 8];
        let cases = [
            (refs.as_slice(), None),
            (refs.as_slice(), Some(mixed.as_slice())),
            (refs.as_slice(), Some(all_null.as_slice())),
            (&[][..], None),
        ];

        for (case_payloads, validity) in cases {
            let retained = make_retained_array::<O>(case_payloads, validity);
            let compact_input: GenericBinaryArray<O> = match validity {
                Some(v) => case_payloads
                    .iter()
                    .zip(v.iter())
                    .map(|(p, &valid)| valid.then_some(*p))
                    .collect(),
                None => case_payloads.iter().map(|p| Some(*p)).collect(),
            };

            let encoded = b64_encode(engine, &retained);
            encoded.to_data().validate_full().unwrap();

            let expected_encoded_len: usize = match validity {
                Some(v) => case_payloads
                    .iter()
                    .zip(v.iter())
                    .filter(|(_, valid)| **valid)
                    .map(|(p, _)| encoded_len(p.len(), engine.config().encode_padding()).unwrap())
                    .sum(),
                None => case_payloads
                    .iter()
                    .map(|p| encoded_len(p.len(), engine.config().encode_padding()).unwrap())
                    .sum(),
            };
            assert_eq!(encoded.values().len(), expected_encoded_len);
            if let Some(v) = validity {
                for (len, &valid) in encoded.offsets().lengths().zip(v.iter()) {
                    if !valid {
                        assert_eq!(len, 0);
                    }
                }
            }

            // Build an encoded array that ALSO retains full base64 payloads in null slots.
            let dense_encoded: GenericBinaryArray<O> =
                b64_encode(engine, &make_retained_array::<O>(case_payloads, None)).into();
            let (dense_offsets, dense_values, _) = dense_encoded.into_parts();
            let retained_encoded = GenericBinaryArray::<O>::new(
                dense_offsets,
                dense_values,
                validity.map(|v| NullBuffer::from(v.to_vec())),
            );

            let decoded = b64_decode(engine, &retained_encoded).unwrap();
            decoded.to_data().validate_full().unwrap();
            assert_eq!(decoded, compact_input);

            let expected_decoded_len: usize = match validity {
                Some(v) => case_payloads
                    .iter()
                    .zip(v.iter())
                    .filter(|(_, valid)| **valid)
                    .map(|(p, _)| p.len())
                    .sum(),
                None => case_payloads.iter().map(|p| p.len()).sum(),
            };
            assert_eq!(decoded.values().len(), expected_decoded_len);
            // Verify backing allocation does not retain the full physical null buffer.
            let expected_valid_encoded_len = expected_encoded_len;
            assert!(
                decoded.values().capacity() <= expected_valid_encoded_len,
                "decoded capacity {} exceeded valid encoded bytes {}",
                decoded.values().capacity(),
                expected_valid_encoded_len
            );

            // Roundtrip from the already-compact encoded output as well.
            let decoded_from_compact = b64_decode(engine, &encoded.into()).unwrap();
            decoded_from_compact.to_data().validate_full().unwrap();
            assert_eq!(decoded_from_compact, compact_input);
            assert_eq!(decoded_from_compact.values().len(), expected_decoded_len);
        }
    }

    #[test]
    fn test_b64_retained_null_payloads_i32_and_i64() {
        assert_retained_null_roundtrip::<_, i32>(&BASE64_STANDARD);
        assert_retained_null_roundtrip::<_, i32>(&BASE64_STANDARD_NO_PAD);
        assert_retained_null_roundtrip::<_, i64>(&BASE64_STANDARD);
        assert_retained_null_roundtrip::<_, i64>(&BASE64_STANDARD_NO_PAD);
    }

    fn assert_decode_invalid_null_vs_valid<O: OffsetSizeTrait>() {
        // Invalid base64 in null slots must be ignored.
        let valid_only_good = make_retained_array::<O>(
            &[b"!!!not base64!!!", b"aGVsbG8=", b"@@bad@@", b"d29ybGQ="],
            Some(&[false, true, false, true]),
        );
        let decoded = b64_decode(&BASE64_STANDARD, &valid_only_good).unwrap();
        decoded.to_data().validate_full().unwrap();
        let expected: GenericBinaryArray<O> = vec![
            None,
            Some(b"hello".as_slice()),
            None,
            Some(b"world".as_slice()),
        ]
        .into_iter()
        .collect();
        assert_eq!(decoded, expected);
        assert_eq!(decoded.values().len(), 10);

        // Invalid base64 in a valid slot must still error.
        let invalid_valid_slot = make_retained_array::<O>(
            &[b"!!!ignored!!!", b"!!!not base64!!!", b"aGVsbG8="],
            Some(&[false, true, true]),
        );
        let err = b64_decode(&BASE64_STANDARD, &invalid_valid_slot)
            .unwrap_err()
            .to_string();
        assert!(err.contains("Failed to decode base64"), "{err}");
    }

    #[test]
    fn test_b64_decode_invalid_in_null_vs_valid_slot() {
        assert_decode_invalid_null_vs_valid::<i32>();
        assert_decode_invalid_null_vs_valid::<i64>();
    }

    #[test]
    fn test_b64_sliced_with_retained_nulls() {
        // Use a non-multiple-of-8 slice offset so both value offsets and null bit offset are non-zero.
        let payloads: [&[u8]; 12] = [
            b"drop0",
            b"drop1",
            b"drop2",
            b"keep3",
            b"null4_large_retained_payload",
            b"keep5",
            b"null6_large_retained_payload",
            b"null7_large_retained_payload",
            b"keep8",
            b"null9_large_retained_payload",
            b"drop10",
            b"drop11",
        ];
        let validity = [
            true, false, true, true, false, true, false, false, true, false, true, false,
        ];
        let full = make_retained_array::<i32>(&payloads, Some(&validity));
        let sliced = full.slice(3, 7);

        let encoded = b64_encode(&BASE64_STANDARD, &sliced);
        encoded.to_data().validate_full().unwrap();
        let expected_encoded: GenericStringArray<i32> = vec![
            Some(BASE64_STANDARD.encode(b"keep3")),
            None,
            Some(BASE64_STANDARD.encode(b"keep5")),
            None,
            None,
            Some(BASE64_STANDARD.encode(b"keep8")),
            None,
        ]
        .into_iter()
        .collect();
        assert_eq!(encoded, expected_encoded);
        assert_eq!(encoded.values().len(), expected_encoded.values().len());

        // Also test decode on a sliced array retaining full encoded null payloads.
        let dense_encoded: BinaryArray = b64_encode(
            &BASE64_STANDARD,
            &make_retained_array::<i32>(&payloads, None),
        )
        .into();
        let (offsets, values, _) = dense_encoded.into_parts();
        let full_retained_encoded =
            BinaryArray::new(offsets, values, Some(NullBuffer::from(validity.to_vec())));
        let sliced_encoded = full_retained_encoded.slice(3, 7);

        let decoded = b64_decode(&BASE64_STANDARD, &sliced_encoded).unwrap();
        decoded.to_data().validate_full().unwrap();
        let expected_decoded: BinaryArray = vec![
            Some(b"keep3".as_slice()),
            None,
            Some(b"keep5".as_slice()),
            None,
            None,
            Some(b"keep8".as_slice()),
            None,
        ]
        .into_iter()
        .collect();
        assert_eq!(decoded, expected_decoded);
        assert_eq!(decoded.values().len(), 15);
    }

    #[test]
    fn test_b64_all_valid_with_null_buffer() {
        let offsets = OffsetBuffer::<i32>::from_lengths([5, 5]);
        let values = Buffer::from_vec(b"helloworld".to_vec());
        let data = BinaryArray::new(offsets, values, Some(NullBuffer::new_valid(2)));

        let encoded = b64_encode(&BASE64_STANDARD, &data);
        encoded.to_data().validate_full().unwrap();
        assert_eq!(encoded.null_count(), 0);

        let decoded = b64_decode(&BASE64_STANDARD, &encoded.into()).unwrap();
        decoded.to_data().validate_full().unwrap();
        assert_eq!(decoded, data);
        assert_eq!(decoded.values().len(), 10);
    }
}
