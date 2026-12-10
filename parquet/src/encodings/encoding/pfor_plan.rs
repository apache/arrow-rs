// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Planning for the PFOR encoder: whether to difference a vector, and the frame of reference and
//! bit width of the values it packs. The frame is searched rather than taken as the minimum, so
//! that a window can cover a dense cluster and leave outliers on both sides as exceptions, and the
//! width is the one that costs the fewest bits once those exceptions are counted.

use crate::encodings::pfor::{MAX_VECTOR_SIZE, PforInt, exception_bits, low_mask};
use crate::util::bit_util::num_required_bits;

/// `log2` of the number of buckets the approximate frame search uses.
const FRAME_SEARCH_BITS: u32 = 8;

const FRAME_SEARCH_BUCKETS: usize = 1 << FRAME_SEARCH_BITS;

fn fold_histograms(h: &[[i32; 65]; 4]) -> [i32; 65] {
    std::array::from_fn(|b| h[0][b] + h[1][b] + h[2][b] + h[3][b])
}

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
    *out = fold_histograms(&h);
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

fn build_frame_search_histograms<T: PforInt>(
    values: &[T],
    frame: T,
    shift: u32,
    width_hist: &mut [i32; 65],
    buckets: &mut [i32; FRAME_SEARCH_BUCKETS + 1],
) {
    let frame_bits = frame.to_bits();
    let mut h = [[0i32; 65]; 4];
    for (i, value) in values.iter().enumerate() {
        let residual = value.residual_from(frame_bits);
        h[i & 3][num_required_bits(residual) as usize] += 1;
        buckets[(residual >> shift) as usize] += 1;
    }
    *width_hist = fold_histograms(&h);
}

#[derive(Debug, Clone, Copy)]
struct MinMax<T> {
    min: T,
    max: T,
}

#[derive(Debug, Clone, Copy)]
struct FrameChoice<T> {
    frame_of_reference: T,
    bit_width: u8,
    cost_bits: i64,
}

/// Choose a frame of reference and a bit width together.
///
/// A frame above the minimum can cover a dense cluster while patching outliers on both sides. The
/// search slides candidate windows over a fixed-size histogram and counts only whole buckets, so
/// its estimated exception count is an upper bound. The minimum frame is costed exactly and is the
/// fallback; a candidate frame is chosen only when its exact cost is lower.
fn choose_frame_and_width<T: PforInt>(values: &[T], bounds: MinMax<T>) -> FrameChoice<T> {
    let num_elements = values.len();
    let max_bits = T::MAX_BIT_WIDTH;
    let exception_cost = exception_bits(T::BYTE_WIDTH);

    let min_val = bounds.min;
    let range = bounds.max.residual_from(min_val.to_bits());

    // Avoid a histogram pass whose updates all target the same bin.
    if range == 0 {
        return FrameChoice {
            frame_of_reference: min_val,
            bit_width: 0,
            cost_bits: 0,
        };
    }

    let range_bits = num_required_bits(range) as u32;
    let shift = range_bits.saturating_sub(FRAME_SEARCH_BITS);

    // Cost the minimum exactly while collecting buckets for alternative frames.
    let mut histogram = [0i32; 65];
    let mut counts = [0i32; FRAME_SEARCH_BUCKETS + 1];
    build_frame_search_histograms(values, min_val, shift, &mut histogram, &mut counts);

    // The exact minimum-frame cost is the bound the approximate search has to beat.
    let (bit_width, cost_bits) = best_width_from_histogram::<T>(&histogram, num_elements);
    let mut best = FrameChoice {
        frame_of_reference: min_val,
        bit_width,
        cost_bits,
    };

    // A vector that costs nothing at its minimum cannot be improved on.
    if best.cost_bits == 0 {
        return best;
    }

    let num_buckets = (range >> shift) as usize + 1;
    let mut prefix = [0i32; FRAME_SEARCH_BUCKETS + 2];
    for b in 0..num_buckets {
        prefix[b + 1] = prefix[b] + counts[b];
    }

    // Slide a `2^w`-wide window over whole buckets. The estimated exception count is an upper
    // bound, so the scan can reject a useful frame. It keeps a window only when the estimated
    // cost is below the bound.
    let mut best_start: Option<usize> = None;
    let mut best_end = 0usize;
    let mut scan_cost = best.cost_bits;
    for w in shift..=max_bits as u32 {
        let whole_buckets = 1u64 << (w - shift);
        let k = std::cmp::min(whole_buckets as usize, num_buckets);
        for s in 0..num_buckets {
            let end = std::cmp::min(s + k, num_buckets);
            let exceptions = num_elements as i64 - (prefix[end] - prefix[s]) as i64;
            if exceptions > MAX_VECTOR_SIZE as i64 {
                continue;
            }
            let cost = num_elements as i64 * w as i64 + exceptions * exception_cost;
            if cost < scan_cost {
                scan_cost = cost;
                best_start = Some(s);
                best_end = end;
            }
        }
        if k >= num_buckets {
            break; // one window already spans the data
        }
    }

    let Some(best_start) = best_start else {
        return best;
    };

    // Move the bucket boundary to the smallest covered value before costing the candidate exactly.
    let window_lo = (best_start as u64) << shift;
    // A window reaching the last bucket has no representable upper edge at full type width.
    let bounded_above = best_end < num_buckets;
    let window_hi = if bounded_above {
        (best_end as u64) << shift
    } else {
        0
    };

    let min_bits = min_val.to_bits();
    let mut frame_residual = 0u64;
    let mut covers_anything = false;
    for value in values {
        let residual = value.residual_from(min_bits);
        if residual < window_lo || (bounded_above && residual >= window_hi) {
            continue;
        }
        if !covers_anything || residual < frame_residual {
            frame_residual = residual;
            covers_anything = true;
        }
    }
    if !covers_anything {
        return best;
    }

    let scan_frame = T::from_bits(min_bits.wrapping_add(frame_residual));
    if scan_frame == min_val {
        return best;
    }

    // The bucket scan chooses only a frame; this pass chooses its exact width and cost.
    build_residual_histogram(values, scan_frame, &mut histogram);
    let (bit_width, exact_cost) = best_width_from_histogram::<T>(&histogram, num_elements);
    if exact_cost < best.cost_bits {
        best = FrameChoice {
            frame_of_reference: scan_frame,
            bit_width,
            cost_bits: exact_cost,
        };
    }
    best
}

/// # Panics
///
/// Panics on an empty slice: an empty vector has no frame of reference.
fn min_max<T: PforInt>(values: &[T]) -> MinMax<T> {
    let mut bounds = MinMax {
        min: values[0],
        max: values[0],
    };
    for &value in &values[1..] {
        if value < bounds.min {
            bounds.min = value;
        }
        if value > bounds.max {
            bounds.max = value;
        }
    }
    bounds
}

/// Map a signed value onto an unsigned one of the same magnitude.
///
/// Negative values alternate with positive ones instead of wrapping to the top of the range, so a
/// small negative difference needs few bits rather than all of them. Used only by
/// [`estimate_delta_cost_bits`]; nothing on the wire is zigzagged.
#[inline]
fn zigzag<T: PforInt>(value: T) -> u64 {
    let bits = value.to_bits();
    let sign_bits = T::BYTE_WIDTH * 8;
    let sign_mask = 0u64.wrapping_sub(bits >> (sign_bits - 1));
    let shifted = (bits << 1) & low_mask(sign_bits as u8);
    (shifted ^ sign_mask) & low_mask(sign_bits as u8)
}

/// Fill `deltas` with the backward differences of `values`, and return their bounds.
///
/// `deltas[0]` is zero: the first value travels in the plan's start value, and giving slot 0 a real
/// difference would mean either a shorter packed run or a value that is not a difference sitting in
/// the width histogram. Zero costs `bit_width` bits and distorts nothing.
///
/// Subtraction is modular, because a column that spans the type's range will wrap and the decoder
/// sums the same way.
fn compute_deltas<T: PforInt>(values: &[T], deltas: &mut Vec<T>) -> MinMax<T> {
    deltas.clear();
    deltas.push(T::default());
    let mut bounds = MinMax {
        min: T::default(),
        max: T::default(),
    };
    for i in 1..values.len() {
        let d = T::from_bits(values[i].to_bits().wrapping_sub(values[i - 1].to_bits()));
        deltas.push(d);
        if d < bounds.min {
            bounds.min = d;
        }
        if d > bounds.max {
            bounds.max = d;
        }
    }
    bounds
}

/// Estimate what packing the differences of `values` would cost, in bits.
///
/// The planner calls this before computing every difference, so a column that does not
/// difference well is declined cheaply. It costs a width histogram over a strided sample rather
/// than the span of the differences, so the few large negative steps of a sawtooth count as
/// exceptions instead of setting the width. Zigzagging approximates the width a frame search
/// around zero would choose.
fn estimate_delta_cost_bits<T: PforInt>(values: &[T]) -> i64 {
    // About this many differences, spread across the whole vector.
    const SAMPLE_TARGET: usize = 128;
    let num_elements = values.len();
    let stride = std::cmp::max(1, num_elements / SAMPLE_TARGET);

    let mut h = [[0i32; 65]; 4];
    let mut sampled = 0usize;
    let mut i = stride;
    while i < num_elements {
        let d = T::from_bits(values[i].to_bits().wrapping_sub(values[i - 1].to_bits()));
        h[sampled & 3][num_required_bits(zigzag(d)) as usize] += 1;
        sampled += 1;
        i += stride;
    }
    if sampled == 0 {
        return 0;
    }

    let histogram = fold_histograms(&h);
    let (_, sample_cost) = best_width_from_histogram::<T>(&histogram, sampled);

    // Both packed-width and exception costs scale with the element count.
    sample_cost * num_elements as i64 / sampled as i64
}

/// Everything the encoder decided about one vector.
#[derive(Debug, Clone, Copy)]
pub(super) struct PforVectorPlan<T> {
    /// Difference the values before framing and packing them.
    pub(super) delta: bool,
    /// Subtracted from every element before packing; added back on decode.
    pub(super) frame_of_reference: T,
    /// First value of the vector, stored only when `delta` is set. It is what makes a differenced
    /// vector decodable on its own, without the vector before it.
    pub(super) start_value: T,
    pub(super) bit_width: u8,
    /// Bits the vector occupies in the page: the info block, the start value and lane bases when
    /// differenced, the packed residuals and the exceptions. The offset-table entry is excluded.
    pub(super) cost_bits: i64,
}

/// Decide how to encode one vector.
///
/// Both transforms use the same cost model. When the returned plan has `delta == true`,
/// `delta_scratch` contains the differences; otherwise its contents are unspecified.
/// `extra_delta_bits` is side data a delta vector carries beyond its start value, charged against
/// it: a vector in FL_ORDER stores
/// [`STORED_LANE_BASES`](crate::encodings::pfor::STORED_LANE_BASES) more values.
pub(super) fn choose_vector_plan<T: PforInt>(
    values: &[T],
    delta_scratch: &mut Vec<T>,
    delta_enabled: bool,
    force_delta: bool,
    extra_delta_bits: i64,
) -> PforVectorPlan<T> {
    let raw = choose_frame_and_width(values, min_max(values));
    // The info block is the same size for every candidate, but the cost is the vector's size.
    let info_bits = (T::INFO_SIZE * 8) as i64;

    let mut plan = PforVectorPlan {
        delta: false,
        frame_of_reference: raw.frame_of_reference,
        start_value: T::default(),
        bit_width: raw.bit_width,
        cost_bits: raw.cost_bits + info_bits,
    };

    // One element has no difference to take, and a vector that costs nothing beyond its info
    // block cannot be improved on.
    if !delta_enabled || (!force_delta && (values.len() < 2 || raw.cost_bits == 0)) {
        return plan;
    }

    // A delta vector carries its own first value, so it starts one full-width value behind
    // whatever its differences pack to.
    let start_value_bits = (T::BYTE_WIDTH * 8) as i64 + extra_delta_bits;

    // Skip delta materialization and its frame search when the sampled estimate cannot beat the
    // non-delta plan.
    if !force_delta
        && estimate_delta_cost_bits(values) + start_value_bits + info_bits >= plan.cost_bits
    {
        return plan;
    }

    let delta_bounds = compute_deltas(values, delta_scratch);
    let delta = choose_frame_and_width(delta_scratch, delta_bounds);

    let delta_cost = delta.cost_bits + start_value_bits + info_bits;
    if force_delta || delta_cost < plan.cost_bits {
        plan = PforVectorPlan {
            delta: true,
            frame_of_reference: delta.frame_of_reference,
            start_value: values[0],
            bit_width: delta.bit_width,
            cost_bits: delta_cost,
        };
    }
    plan
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encodings::pfor::STORED_LANE_BASES;

    #[test]
    fn test_zigzag() {
        assert_eq!(zigzag(0i32), 0);
        assert_eq!(zigzag(-1i32), 1);
        assert_eq!(zigzag(1i32), 2);
        assert_eq!(zigzag(-2i32), 3);
        assert_eq!(zigzag(i32::MAX), u32::MAX as u64 - 1);
        assert_eq!(zigzag(i32::MIN), u32::MAX as u64);
        assert_eq!(zigzag(-1i64), 1);
        assert_eq!(zigzag(i64::MIN), u64::MAX);
        assert_eq!(zigzag(i64::MAX), u64::MAX - 1);
    }

    #[test]
    fn test_compute_deltas() {
        let mut deltas = Vec::new();
        let bounds = compute_deltas(&[10i32, 13, 11, 11], &mut deltas);
        // The first slot is zero: the value it would hold travels in the start value instead.
        assert_eq!(deltas, vec![0, 3, -2, 0]);
        assert_eq!(bounds.min, -2);
        assert_eq!(bounds.max, 3);

        // Differencing across the range of the type wraps, and the decoder sums the same way.
        let mut deltas = Vec::new();
        compute_deltas(&[i32::MIN, i32::MAX], &mut deltas);
        assert_eq!(deltas, vec![0, -1]);
    }

    #[test]
    fn test_min_max() {
        let bounds = min_max(&[3i32, -1, 7, 7, 0]);
        assert_eq!(bounds.min, -1);
        assert_eq!(bounds.max, 7);
        let bounds = min_max(&[5i64]);
        assert_eq!(bounds.min, 5);
        assert_eq!(bounds.max, 5);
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

    /// A delta vector in FL_ORDER carries the lane bases, so the planner charges them
    /// against the delta mode: a ramp that differences well on its own stays raw once they count.
    #[test]
    fn test_fastlanes_planner_charges_the_lane_bases() {
        let values: Vec<i32> = (0..64).map(|i| i * 2).collect();
        let mut deltas = Vec::new();
        assert!(choose_vector_plan(&values, &mut deltas, true, false, 0).delta);
        let lane_bases_bits = (STORED_LANE_BASES * 32) as i64;
        assert!(!choose_vector_plan(&values, &mut deltas, true, false, lane_bases_bits).delta);
    }
}
