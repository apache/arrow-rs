// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! The explicit SIMD forms of [`super::prefix_sum_and_untranspose`]. Each form keeps the running
//! sums of a group of lanes in registers, transposes each finished tile of steps in registers, and
//! stores each lane's part of the tile straight to its run, so the grid is read once and never
//! written back. NEON is part of the aarch64 baseline, and AVX2 is used when the build enables it,
//! as arrow-buffer's BMI2 paths are, so neither needs a run-time check. Every other target keeps
//! the plain form.

use super::{BLOCK_SIZE, CHAIN_ROWS, LANES, ROWS, run_start};

// Within a group of eight steps that starts at a multiple of eight, the chain rows are four apart,
// and within a group of eight lanes that starts at a multiple of eight, the runs are 64 values
// apart, so a tile of the grid is addressed by two strides. The assertion below checks both.
const GROUP_ROW_STRIDE: usize = 4 * LANES;
const GROUP_RUN_STRIDE: usize = 64;

const _: () = {
    let mut k = 0;
    while k < ROWS {
        let first = k - k % 8;
        assert!(CHAIN_ROWS[k] * LANES == CHAIN_ROWS[first] * LANES + (k % 8) * GROUP_ROW_STRIDE);
        assert!(run_start(k) == run_start(first) + (k % 8) * GROUP_RUN_STRIDE);
        k += 1;
    }
};

/// Run this target's vector form and return `true`, or return `false` if it has none and the
/// caller is to run the plain form.
pub(super) fn prefix_sum_and_untranspose(
    grid: &[u32; BLOCK_SIZE],
    bases: &[u32; LANES],
    out: &mut [i32; BLOCK_SIZE],
) -> bool {
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: NEON is part of the aarch64 baseline, and the `neon` target feature is
        // statically enabled for this build, so the NEON instructions are available.
        unsafe { neon::prefix_sum_and_untranspose(grid, bases, out) };
        true
    }

    #[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
    {
        // SAFETY: the `avx2` target feature is statically enabled for this build, so the AVX2
        // instructions are guaranteed to be available.
        unsafe { avx2::prefix_sum_and_untranspose(grid, bases, out) };
        true
    }

    #[cfg(not(any(
        all(target_arch = "aarch64", target_feature = "neon"),
        all(target_arch = "x86_64", target_feature = "avx2")
    )))]
    {
        let _ = (grid, bases, out);
        false
    }
}

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
mod neon {
    //! A tile is four lanes by four steps: four 128-bit rows of the grid, transposed in registers
    //! into four runs.

    use super::{
        BLOCK_SIZE, CHAIN_ROWS, GROUP_ROW_STRIDE, GROUP_RUN_STRIDE, LANES, ROWS, run_start,
    };
    use std::arch::aarch64::*;

    /// Transpose four rows of four lanes and store each lane's four values at its run, the runs
    /// [`GROUP_RUN_STRIDE`] apart from `dst`.
    ///
    /// # Safety
    ///
    /// `dst` must have room for four values at each of `dst`, `dst + 64`, `dst + 128` and
    /// `dst + 192`.
    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn tile_store(
        s0: uint32x4_t,
        s1: uint32x4_t,
        s2: uint32x4_t,
        s3: uint32x4_t,
        dst: *mut u32,
    ) {
        let a = vtrnq_u32(s0, s1);
        let b = vtrnq_u32(s2, s3);
        // SAFETY: the caller guarantees room for the four stores.
        unsafe {
            vst1q_u32(dst, vcombine_u32(vget_low_u32(a.0), vget_low_u32(b.0)));
            vst1q_u32(
                dst.add(GROUP_RUN_STRIDE),
                vcombine_u32(vget_low_u32(a.1), vget_low_u32(b.1)),
            );
            vst1q_u32(
                dst.add(2 * GROUP_RUN_STRIDE),
                vcombine_u32(vget_high_u32(a.0), vget_high_u32(b.0)),
            );
            vst1q_u32(
                dst.add(3 * GROUP_RUN_STRIDE),
                vcombine_u32(vget_high_u32(a.1), vget_high_u32(b.1)),
            );
        }
    }

    /// The running sums and the untranspose in one pass.
    ///
    /// Four lanes' chains run in one register. After four steps the four sums of each lane are
    /// transposed and stored at its run while still in registers. One group of four lanes is a
    /// chain of 32 dependent adds, so four groups advance together to keep four chains in flight.
    #[target_feature(enable = "neon")]
    pub(super) fn prefix_sum_and_untranspose(
        grid: &[u32; BLOCK_SIZE],
        bases: &[u32; LANES],
        out: &mut [i32; BLOCK_SIZE],
    ) {
        const GROUPS: usize = 4;
        let g = grid.as_ptr();
        // i32 and u32 have the same size and alignment.
        let o = out.as_mut_ptr().cast::<u32>();
        for lane in (0..LANES).step_by(4 * GROUPS) {
            let mut acc = [vdupq_n_u32(0); GROUPS];
            for (i, a) in acc.iter_mut().enumerate() {
                // SAFETY: `lane + 4 * i + 3 < 32`, so the load reads four of the 32 bases.
                *a = unsafe { vld1q_u32(bases.as_ptr().add(lane + 4 * i)) };
            }
            for k in (0..ROWS).step_by(4) {
                for (i, a) in acc.iter_mut().enumerate() {
                    // SAFETY: `k` and `lane + 4 * i` are multiples of four, so by the assertion on
                    // the two strides, load `j` reads lanes `lane + 4 * i` to `lane + 4 * i + 3`
                    // of row `CHAIN_ROWS[k + j]`, and `tile_store` writes steps `k` to `k + 3` of
                    // the runs of lanes `lane + 4 * i` to `lane + 4 * i + 3`. Every row is below
                    // 32 and every run lies inside the block, so all of them are in bounds.
                    unsafe {
                        let s = g.add(CHAIN_ROWS[k] * LANES + lane + 4 * i);
                        let s0 = vaddq_u32(*a, vld1q_u32(s));
                        let s1 = vaddq_u32(s0, vld1q_u32(s.add(GROUP_ROW_STRIDE)));
                        let s2 = vaddq_u32(s1, vld1q_u32(s.add(2 * GROUP_ROW_STRIDE)));
                        let s3 = vaddq_u32(s2, vld1q_u32(s.add(3 * GROUP_ROW_STRIDE)));
                        *a = s3;
                        tile_store(s0, s1, s2, s3, o.add(run_start(lane + 4 * i) + k));
                    }
                }
            }
        }
    }
}

#[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
mod avx2 {
    //! A tile is eight lanes by eight steps: eight 256-bit rows of the grid, transposed in
    //! registers into eight runs.

    use super::{
        BLOCK_SIZE, CHAIN_ROWS, GROUP_ROW_STRIDE, GROUP_RUN_STRIDE, LANES, ROWS, run_start,
    };
    use std::arch::x86_64::*;

    /// Eight rows of eight lanes starting at `src`, [`GROUP_ROW_STRIDE`] apart.
    ///
    /// # Safety
    ///
    /// `src` must have eight readable values at each of the eight rows.
    #[inline]
    #[target_feature(enable = "avx2")]
    #[expect(
        clippy::cast_ptr_alignment,
        reason = "the pointer goes only to the unaligned load"
    )]
    unsafe fn tile_load(src: *const u32) -> [__m256i; 8] {
        let mut rows = [_mm256_setzero_si256(); 8];
        for (j, row) in rows.iter_mut().enumerate() {
            // SAFETY: the caller guarantees eight readable values at each row.
            *row = unsafe { _mm256_loadu_si256(src.add(j * GROUP_ROW_STRIDE).cast::<__m256i>()) };
        }
        rows
    }

    /// Transpose eight rows of eight lanes and store each lane's eight values at its run, the runs
    /// [`GROUP_RUN_STRIDE`] apart from `dst`.
    ///
    /// # Safety
    ///
    /// `dst` must have room for eight values at each of `dst + 64 * j`, for `j` in `0..8`.
    #[inline]
    #[target_feature(enable = "avx2")]
    #[expect(
        clippy::cast_ptr_alignment,
        reason = "the pointer goes only to the unaligned store"
    )]
    unsafe fn tile_store(r: [__m256i; 8], dst: *mut u32) {
        let t0 = _mm256_unpacklo_epi32(r[0], r[1]);
        let t1 = _mm256_unpackhi_epi32(r[0], r[1]);
        let t2 = _mm256_unpacklo_epi32(r[2], r[3]);
        let t3 = _mm256_unpackhi_epi32(r[2], r[3]);
        let t4 = _mm256_unpacklo_epi32(r[4], r[5]);
        let t5 = _mm256_unpackhi_epi32(r[4], r[5]);
        let t6 = _mm256_unpacklo_epi32(r[6], r[7]);
        let t7 = _mm256_unpackhi_epi32(r[6], r[7]);
        let u0 = _mm256_unpacklo_epi64(t0, t2);
        let u1 = _mm256_unpackhi_epi64(t0, t2);
        let u2 = _mm256_unpacklo_epi64(t1, t3);
        let u3 = _mm256_unpackhi_epi64(t1, t3);
        let u4 = _mm256_unpacklo_epi64(t4, t6);
        let u5 = _mm256_unpackhi_epi64(t4, t6);
        let u6 = _mm256_unpacklo_epi64(t5, t7);
        let u7 = _mm256_unpackhi_epi64(t5, t7);
        let lanes = [
            _mm256_permute2x128_si256::<0x20>(u0, u4),
            _mm256_permute2x128_si256::<0x20>(u1, u5),
            _mm256_permute2x128_si256::<0x20>(u2, u6),
            _mm256_permute2x128_si256::<0x20>(u3, u7),
            _mm256_permute2x128_si256::<0x31>(u0, u4),
            _mm256_permute2x128_si256::<0x31>(u1, u5),
            _mm256_permute2x128_si256::<0x31>(u2, u6),
            _mm256_permute2x128_si256::<0x31>(u3, u7),
        ];
        for (j, v) in lanes.into_iter().enumerate() {
            // SAFETY: the caller guarantees room for the eight stores.
            unsafe { _mm256_storeu_si256(dst.add(j * GROUP_RUN_STRIDE).cast::<__m256i>(), v) };
        }
    }

    /// The running sums and the untranspose in one pass, two groups of eight lanes in flight.
    #[target_feature(enable = "avx2")]
    #[expect(
        clippy::cast_ptr_alignment,
        reason = "the pointer goes only to the unaligned load"
    )]
    pub(super) fn prefix_sum_and_untranspose(
        grid: &[u32; BLOCK_SIZE],
        bases: &[u32; LANES],
        out: &mut [i32; BLOCK_SIZE],
    ) {
        const GROUPS: usize = 2;
        let g = grid.as_ptr();
        // i32 and u32 have the same size and alignment.
        let o = out.as_mut_ptr().cast::<u32>();
        for lane in (0..LANES).step_by(8 * GROUPS) {
            let mut acc = [_mm256_setzero_si256(); GROUPS];
            for (i, a) in acc.iter_mut().enumerate() {
                // SAFETY: `lane + 8 * i + 7 < 32`, so the load reads eight of the 32 bases.
                *a = unsafe {
                    _mm256_loadu_si256(bases.as_ptr().add(lane + 8 * i).cast::<__m256i>())
                };
            }
            for k in (0..ROWS).step_by(8) {
                for (i, a) in acc.iter_mut().enumerate() {
                    // SAFETY: `k` and `lane + 8 * i` are multiples of eight, so by the assertion
                    // on the two strides, `tile_load` reads lanes `lane + 8 * i` to
                    // `lane + 8 * i + 7` of rows `CHAIN_ROWS[k]` to `CHAIN_ROWS[k + 7]`, and
                    // `tile_store` writes steps `k` to `k + 7` of the runs of those lanes. Every
                    // row is below 32 and every run lies inside the block, so all of them are in
                    // bounds.
                    let mut rows =
                        unsafe { tile_load(g.add(CHAIN_ROWS[k] * LANES + lane + 8 * i)) };
                    for row in &mut rows {
                        *a = _mm256_add_epi32(*a, *row);
                        *row = *a;
                    }
                    // SAFETY: see the load above.
                    unsafe { tile_store(rows, o.add(run_start(lane + 8 * i) + k)) };
                }
            }
        }
    }
}
