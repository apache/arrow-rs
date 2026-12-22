// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Planning for the PFOR encoder: the frame of reference and bit width of one vector. The frame
//! is the vector's minimum, so no value falls below it, and the width is the one that costs the
//! fewest bits once the values too large for it are counted as exceptions.

use crate::encodings::pfor::{MAX_VECTOR_SIZE, PforInt, exception_bits};
use crate::util::bit_util::num_required_bits;

/// Histogram of the bit widths needed by `values` reduced by `frame`.
///
/// `out[b]` counts residuals requiring exactly `b` bits. Modular subtraction sends values below
/// the frame to the high bins, where the cost model treats them as exceptions.
fn build_residual_histogram<T: PforInt>(values: &[T], frame: T, out: &mut [i32; 65]) {
    let frame_bits = frame.to_bits();
    // Separate accumulators break dependencies between updates to the same histogram bin.
    let mut h = [[0i32; 65]; 4];
    for (i, value) in values.iter().enumerate() {
        h[i & 3][num_required_bits(value.residual_from(frame_bits)) as usize] += 1;
    }
    for b in 0..=64 {
        out[b] = h[0][b] + h[1][b] + h[2][b] + h[3][b];
    }
}

/// Pick the width that minimizes packed bits plus exception bits.
///
/// Returns the width and its cost in bits.
fn best_width_from_histogram<T: PforInt>(histogram: &[i32; 65], num_elements: usize) -> (u8, i64) {
    let max_bits = T::MAX_BIT_WIDTH;
    let exception_cost = exception_bits(T::BYTE_WIDTH);

    let mut best_cost = i64::MAX;
    let mut best_width = max_bits;

    let mut exceptions_above = num_elements as i64;
    for b in 0..=max_bits {
        exceptions_above -= histogram[b as usize] as i64;

        // A vector holds at most `MAX_VECTOR_SIZE` elements, which bounds the exceptions it can
        // name. The full-width candidate has none, so some width is always selected.
        if exceptions_above > MAX_VECTOR_SIZE as i64 {
            continue;
        }

        let total_cost = num_elements as i64 * b as i64 + exceptions_above * exception_cost;
        if total_cost < best_cost {
            best_cost = total_cost;
            best_width = b;
        }
    }

    (best_width, best_cost)
}

#[derive(Debug, Clone, Copy)]
pub(super) struct FrameChoice<T> {
    pub(super) frame_of_reference: T,
    pub(super) bit_width: u8,
}

/// Choose the frame of reference and the bit width of one vector.
///
/// The frame is the minimum, so no value falls below it and every exception is a value too large
/// for the width. The width is the one that costs the fewest bits once those are counted.
///
/// # Panics
///
/// Panics on an empty slice: an empty vector has no frame of reference.
pub(super) fn choose_frame_and_width<T: PforInt>(values: &[T]) -> FrameChoice<T> {
    let frame_of_reference = *values.iter().min().expect("vector is not empty");
    let mut histogram = [0i32; 65];
    build_residual_histogram(values, frame_of_reference, &mut histogram);
    let (bit_width, _) = best_width_from_histogram::<T>(&histogram, values.len());
    FrameChoice {
        frame_of_reference,
        bit_width,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_choose_frame_and_width() {
        let choice = choose_frame_and_width(&[3i32, -1, 7, 7, 0]);
        assert_eq!(choice.frame_of_reference, -1);
        assert_eq!(choice.bit_width, 4);
        let choice = choose_frame_and_width(&[5i64]);
        assert_eq!(choice.frame_of_reference, 5);
        assert_eq!(choice.bit_width, 0);
    }

    #[test]
    fn test_best_width_from_histogram_prefers_patching() {
        // 1000 values needing 4 bits and one needing 30. Packing all of them costs 30 bits each;
        // packing at 4 and patching the one costs 4 bits each plus one exception slot.
        let mut histogram = [0i32; 65];
        histogram[4] = 1000;
        histogram[30] = 1;
        let (width, cost) = best_width_from_histogram::<i32>(&histogram, 1001);
        assert_eq!(width, 4);
        assert_eq!(cost, 1001 * 4 + exception_bits(4));

        // With enough of them, the wide values stop being exceptions and set the width.
        let mut histogram = [0i32; 65];
        histogram[4] = 10;
        histogram[30] = 1000;
        let (width, _) = best_width_from_histogram::<i32>(&histogram, 1010);
        assert_eq!(width, 30);
    }

    #[test]
    fn test_build_residual_histogram_wraps_below_the_frame() {
        // A value below the frame lands in the top bin, which makes it fail the width test and
        // become an exception.
        let mut histogram = [0i32; 65];
        build_residual_histogram(&[10i32, 11, 9], 10, &mut histogram);
        assert_eq!(histogram[0], 1); // 10 - 10
        assert_eq!(histogram[1], 1); // 11 - 10
        // 9 - 10 wraps to a 32-bit residual, not a 64-bit one, so it needs 32 bits. Wrapping at 64
        // would put it past every width INT32 has, and the full-width candidate would then look
        // like it needed exceptions.
        assert_eq!(histogram[32], 1);
        assert_eq!(histogram[64], 0);

        // The same on INT64, where the wrap is at the full width.
        let mut histogram = [0i32; 65];
        build_residual_histogram(&[10i64, 9], 10, &mut histogram);
        assert_eq!(histogram[0], 1);
        assert_eq!(histogram[64], 1);
    }
}
