// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! The FastLanes bit-packing container (Afroozeh and Boncz, VLDB 2023) for one block of 1024
//! 32-bit values. The block is 32 rows of 32 lanes, and position `row * 32 + lane` holds the value
//! of that row and lane. A block packed at `w` bits takes `w` words per lane. The value in row `r`
//! of lane `l` starts at bit `r * w` of that lane's bit stream, whose words are
//! `packed[j * 32 + l]` for `j` in `0..w`, read least significant bit first. A value that runs
//! past the end of a word continues in the low bits of the next. The shifts depend on the row and
//! not on the lane, so every lane does the same work. The payload is `128 * w` bytes, the size of
//! sequential bit-packing, and its words are little-endian. The container packs the values in the
//! order it is given, and unpacks them to the same order.
//!
//! FastLanes' FL_ORDER permutation for one block, at 32-bit lanes. Position `p` holds the value at
//! file index `(p % 16) * 64 + FL_ORDER[(p / 16) % 8] * 8 + p / 128`, with
//! `FL_ORDER = [0, 4, 2, 6, 1, 5, 3, 7]`. Lane `l` then holds the 32 consecutive values from its
//! run start, so a difference down a lane is the difference of adjacent values. Step `k` of every
//! lane sits in the chain row of `k`, so a lane's running sum visits the rows in chain order, not
//! 0, 1, 2, and so on.
//!
//! The decode kernel for one block of an FL_ORDER delta vector, [`prefix_sum_and_untranspose`],
//! runs each lane's running sum from its base down the chain rows, over a block the container has
//! already unpacked, and writes the result in file order. Where the target has one, an explicit
//! SIMD form of that kernel replaces the plain loops.

mod simd;

use crate::encodings::pfor::low_mask;

pub(crate) const BLOCK_SIZE: usize = 1024;

pub(crate) const LANES: usize = 32;

/// Rows of the container. Every row holds one value of each lane.
const ROWS: usize = 32;

/// Pack 1024 values, each below `2^BIT_WIDTH`, into the `BIT_WIDTH` words of every lane.
#[inline(always)]
fn pack<const BIT_WIDTH: u32>(input: &[u32; BLOCK_SIZE], out: &mut [u32]) {
    let mask = low_mask(BIT_WIDTH as u8) as u32;
    let out = &mut out[..BIT_WIDTH as usize * LANES];
    out.fill(0);
    for row in 0..ROWS as u32 {
        let start = row * BIT_WIDTH;
        let word = (start / 32) as usize;
        let shift = start % 32;
        let end_word = ((start + BIT_WIDTH - 1) / 32) as usize;
        let src = &input[row as usize * LANES..][..LANES];
        if word == end_word {
            let dst = &mut out[word * LANES..][..LANES];
            for (d, &v) in dst.iter_mut().zip(src) {
                *d |= (v & mask) << shift;
            }
        } else {
            // A value that straddles two words starts partway into the first, so `shift` is never
            // zero here and the shift below is never by the full word.
            let low_bits = 32 - shift;
            for (lane, &v) in src.iter().enumerate() {
                let v = v & mask;
                out[word * LANES + lane] |= v << shift;
                out[end_word * LANES + lane] |= v >> low_bits;
            }
        }
    }
}

/// Unpack the `BIT_WIDTH` words of every lane into 1024 values, adding `frame` to each.
///
/// The words are read little-endian straight out of `packed`, which the page gives no alignment.
#[inline(always)]
fn unpack<const BIT_WIDTH: u32>(packed: &[u8], grid: &mut [u32; BLOCK_SIZE], frame: u32) {
    const ROW_BYTES: usize = LANES * 4;
    let mask = low_mask(BIT_WIDTH as u8) as u32;
    let packed = &packed[..BIT_WIDTH as usize * ROW_BYTES];
    for row in 0..ROWS as u32 {
        let start = row * BIT_WIDTH;
        let first = (start / 32) as usize;
        let shift = start % 32;
        let last = ((start + BIT_WIDTH - 1) / 32) as usize;
        let dst = &mut grid[row as usize * LANES..][..LANES];
        let lo = packed[first * ROW_BYTES..][..ROW_BYTES].as_chunks::<4>().0;
        if first == last {
            for (d, s) in dst.iter_mut().zip(lo) {
                *d = ((u32::from_le_bytes(*s) >> shift) & mask).wrapping_add(frame);
            }
        } else {
            let hi = packed[last * ROW_BYTES..][..ROW_BYTES].as_chunks::<4>().0;
            let low_bits = 32 - shift;
            for ((d, s), h) in dst.iter_mut().zip(lo).zip(hi) {
                let v = (u32::from_le_bytes(*s) >> shift) | (u32::from_le_bytes(*h) << low_bits);
                *d = (v & mask).wrapping_add(frame);
            }
        }
    }
}

/// Call `$f::<bit_width>` for a runtime `bit_width`, so that every shift and mask is a constant.
macro_rules! dispatch {
    ($bit_width:expr, $f:ident, $args:tt) => {
        dispatch!(@inner $bit_width, $f, $args,
            [1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32])
    };
    (@inner $bit_width:expr, $f:ident, $args:tt, [$($n:literal)*]) => {
        match $bit_width {
            $($n => $f::<$n> $args,)*
            _ => unreachable!("bit width {} outside the container", $bit_width),
        }
    };
}

/// Pack 1024 values of `bit_width` bits, `1 <= bit_width <= 32`, appending the `128 * bit_width`
/// payload bytes to `out`.
pub(crate) fn pack_block(bit_width: u8, input: &[u32; BLOCK_SIZE], out: &mut Vec<u8>) {
    let mut words = [0u32; BLOCK_SIZE];
    dispatch!(bit_width, pack, (input, &mut words));
    for word in &words[..bit_width as usize * LANES] {
        out.extend_from_slice(&word.to_le_bytes());
    }
}

/// Unpack 1024 values of `bit_width` bits, `1 <= bit_width <= 32`, from `packed`, which holds at
/// least `128 * bit_width` bytes, adding `frame` to each.
pub(crate) fn unpack_block(bit_width: u8, packed: &[u8], grid: &mut [u32; BLOCK_SIZE], frame: u32) {
    dispatch!(bit_width, unpack, (packed, grid, frame));
}

/// FastLanes' order table, as the paper gives it.
const FL_ORDER: [usize; 8] = [0, 4, 2, 6, 1, 5, 3, 7];

/// File index of the value at position `p` of a block in FL_ORDER.
const fn file_index(p: usize) -> usize {
    (p % 16) * 64 + FL_ORDER[(p / 16) % 8] * 8 + p / 128
}

/// File index of the first value of the run lane `lane` holds.
pub(crate) const fn run_start(lane: usize) -> usize {
    (lane % 16) * 64 + FL_ORDER[lane / 16] * 8
}

/// Row that holds step `step` of every lane's run.
const fn chain_row(step: usize) -> usize {
    4 * (step % 8) + FL_ORDER[step / 8] / 2
}

/// The rows in the order a running sum visits them, `CHAIN_ROWS[k] = chain_row(k)`.
const CHAIN_ROWS: [usize; ROWS] = {
    let mut rows = [0; ROWS];
    let mut k = 0;
    while k < ROWS {
        rows[k] = chain_row(k);
        k += 1;
    }
    rows
};

// The file index, the run starts and the chain rows describe one permutation.
const _: () = {
    let mut k = 0;
    while k < ROWS {
        let mut l = 0;
        while l < LANES {
            assert!(file_index(chain_row(k) * LANES + l) == run_start(l) + k);
            l += 1;
        }
        k += 1;
    }
};

/// File order to FL_ORDER, `grid[p] = input[file_index(p)]`.
pub(crate) fn transpose<T: Copy>(input: &[T; BLOCK_SIZE], grid: &mut [T; BLOCK_SIZE]) {
    for (p, slot) in grid.iter_mut().enumerate() {
        *slot = input[file_index(p)];
    }
}

/// FL_ORDER to file order, `out[file_index(p)] = grid[p]`.
///
/// Output block `a` of 64 consecutive values is gathered at a stride of 16: position
/// `a + 16 * (8 * i + j)` holds file index `64 * a + 8 * FL_ORDER[j] + i`. Writing one contiguous
/// output block at a time keeps the stores sequential.
fn untranspose(grid: &[u32; BLOCK_SIZE], out: &mut [i32; BLOCK_SIZE]) {
    for (a, block) in out.as_chunks_mut::<64>().0.iter_mut().enumerate() {
        for i in 0..8 {
            for j in 0..8 {
                block[8 * FL_ORDER[j] + i] = grid[a + 16 * (8 * i + j)] as i32;
            }
        }
    }
}

/// Running sums down every lane in chain order, in place: lane `l` starts from `bases[l]`, and each
/// step adds one row, which is one vector add across the 32 lanes.
fn prefix_sum_in_place(grid: &mut [u32; BLOCK_SIZE], bases: &[u32; LANES]) {
    let mut acc = *bases;
    for &row_index in &CHAIN_ROWS {
        let row = &mut grid[row_index * LANES..][..LANES];
        for (a, d) in acc.iter_mut().zip(row.iter_mut()) {
            *a = a.wrapping_add(*d);
            *d = *a;
        }
    }
}

/// The running sums of a grid of differences in FL_ORDER, lane `l` starting from `bases[l]`,
/// written to `out` in file order. `grid` is scratch, and what it holds afterwards is unspecified.
pub(crate) fn prefix_sum_and_untranspose(
    grid: &mut [u32; BLOCK_SIZE],
    bases: &[u32; LANES],
    out: &mut [i32; BLOCK_SIZE],
) {
    if simd::prefix_sum_and_untranspose(grid, bases, out) {
        return;
    }
    prefix_sum_in_place(grid, bases);
    untranspose(grid, out);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encodings::pfor::test_util::Rng;

    /// A block of random values below `2^bit_width`.
    fn random_block(rng: &mut Rng, bit_width: u8) -> [u32; BLOCK_SIZE] {
        std::array::from_fn(|_| (rng.next() & low_mask(bit_width)) as u32)
    }

    /// Every bit of every value against the container's definition: bit `b` of the value in row
    /// `r` of lane `l` is bit `r * w + b` of that lane's stream, and stream bit `n` is bit `n % 32`
    /// of word `packed[(n / 32) * 32 + l]`.
    #[test]
    fn test_pack_matches_the_layout_definition() {
        let mut rng = Rng(0x1234_5678);
        for bit_width in 1..=32u8 {
            let input = random_block(&mut rng, bit_width);
            let mut packed = Vec::new();
            pack_block(bit_width, &input, &mut packed);
            assert_eq!(packed.len(), 128 * bit_width as usize);
            let word = |j: usize, lane: usize| -> u32 {
                let at = (j * LANES + lane) * 4;
                u32::from_le_bytes(packed[at..at + 4].try_into().unwrap())
            };
            let w = bit_width as usize;
            for lane in 0..LANES {
                for row in 0..ROWS {
                    for bit in 0..w {
                        let n = row * w + bit;
                        let stored = (word(n / 32, lane) >> (n % 32)) & 1;
                        let wanted = (input[row * LANES + lane] >> bit) & 1;
                        assert_eq!(stored, wanted, "width {bit_width}");
                    }
                }
            }
        }
    }

    #[test]
    fn test_unpack_inverts_pack_and_adds_the_frame() {
        let mut rng = Rng(0x9E37_79B9);
        for bit_width in 1..=32u8 {
            let input = random_block(&mut rng, bit_width);
            let mut packed = Vec::new();
            pack_block(bit_width, &input, &mut packed);
            let mut grid = [0u32; BLOCK_SIZE];
            unpack_block(bit_width, &packed, &mut grid, 7);
            assert_eq!(grid, input.map(|v| v.wrapping_add(7)), "width {bit_width}");
        }
    }

    /// The FastLanes C++ reference implementation's (Afroozeh and Boncz, `cwida/FastLanes`)
    /// transposition of the identity block: entry `p` is the file index that lands at position `p`.
    /// Dumped from that reference, not computed from the formula.
    const REFERENCE_FILE_INDEX: [u16; BLOCK_SIZE] = [
        0, 64, 128, 192, 256, 320, 384, 448, 512, 576, 640, 704, 768, 832, 896, 960, 32, 96, 160,
        224, 288, 352, 416, 480, 544, 608, 672, 736, 800, 864, 928, 992, 16, 80, 144, 208, 272,
        336, 400, 464, 528, 592, 656, 720, 784, 848, 912, 976, 48, 112, 176, 240, 304, 368, 432,
        496, 560, 624, 688, 752, 816, 880, 944, 1008, 8, 72, 136, 200, 264, 328, 392, 456, 520,
        584, 648, 712, 776, 840, 904, 968, 40, 104, 168, 232, 296, 360, 424, 488, 552, 616, 680,
        744, 808, 872, 936, 1000, 24, 88, 152, 216, 280, 344, 408, 472, 536, 600, 664, 728, 792,
        856, 920, 984, 56, 120, 184, 248, 312, 376, 440, 504, 568, 632, 696, 760, 824, 888, 952,
        1016, 1, 65, 129, 193, 257, 321, 385, 449, 513, 577, 641, 705, 769, 833, 897, 961, 33, 97,
        161, 225, 289, 353, 417, 481, 545, 609, 673, 737, 801, 865, 929, 993, 17, 81, 145, 209,
        273, 337, 401, 465, 529, 593, 657, 721, 785, 849, 913, 977, 49, 113, 177, 241, 305, 369,
        433, 497, 561, 625, 689, 753, 817, 881, 945, 1009, 9, 73, 137, 201, 265, 329, 393, 457,
        521, 585, 649, 713, 777, 841, 905, 969, 41, 105, 169, 233, 297, 361, 425, 489, 553, 617,
        681, 745, 809, 873, 937, 1001, 25, 89, 153, 217, 281, 345, 409, 473, 537, 601, 665, 729,
        793, 857, 921, 985, 57, 121, 185, 249, 313, 377, 441, 505, 569, 633, 697, 761, 825, 889,
        953, 1017, 2, 66, 130, 194, 258, 322, 386, 450, 514, 578, 642, 706, 770, 834, 898, 962, 34,
        98, 162, 226, 290, 354, 418, 482, 546, 610, 674, 738, 802, 866, 930, 994, 18, 82, 146, 210,
        274, 338, 402, 466, 530, 594, 658, 722, 786, 850, 914, 978, 50, 114, 178, 242, 306, 370,
        434, 498, 562, 626, 690, 754, 818, 882, 946, 1010, 10, 74, 138, 202, 266, 330, 394, 458,
        522, 586, 650, 714, 778, 842, 906, 970, 42, 106, 170, 234, 298, 362, 426, 490, 554, 618,
        682, 746, 810, 874, 938, 1002, 26, 90, 154, 218, 282, 346, 410, 474, 538, 602, 666, 730,
        794, 858, 922, 986, 58, 122, 186, 250, 314, 378, 442, 506, 570, 634, 698, 762, 826, 890,
        954, 1018, 3, 67, 131, 195, 259, 323, 387, 451, 515, 579, 643, 707, 771, 835, 899, 963, 35,
        99, 163, 227, 291, 355, 419, 483, 547, 611, 675, 739, 803, 867, 931, 995, 19, 83, 147, 211,
        275, 339, 403, 467, 531, 595, 659, 723, 787, 851, 915, 979, 51, 115, 179, 243, 307, 371,
        435, 499, 563, 627, 691, 755, 819, 883, 947, 1011, 11, 75, 139, 203, 267, 331, 395, 459,
        523, 587, 651, 715, 779, 843, 907, 971, 43, 107, 171, 235, 299, 363, 427, 491, 555, 619,
        683, 747, 811, 875, 939, 1003, 27, 91, 155, 219, 283, 347, 411, 475, 539, 603, 667, 731,
        795, 859, 923, 987, 59, 123, 187, 251, 315, 379, 443, 507, 571, 635, 699, 763, 827, 891,
        955, 1019, 4, 68, 132, 196, 260, 324, 388, 452, 516, 580, 644, 708, 772, 836, 900, 964, 36,
        100, 164, 228, 292, 356, 420, 484, 548, 612, 676, 740, 804, 868, 932, 996, 20, 84, 148,
        212, 276, 340, 404, 468, 532, 596, 660, 724, 788, 852, 916, 980, 52, 116, 180, 244, 308,
        372, 436, 500, 564, 628, 692, 756, 820, 884, 948, 1012, 12, 76, 140, 204, 268, 332, 396,
        460, 524, 588, 652, 716, 780, 844, 908, 972, 44, 108, 172, 236, 300, 364, 428, 492, 556,
        620, 684, 748, 812, 876, 940, 1004, 28, 92, 156, 220, 284, 348, 412, 476, 540, 604, 668,
        732, 796, 860, 924, 988, 60, 124, 188, 252, 316, 380, 444, 508, 572, 636, 700, 764, 828,
        892, 956, 1020, 5, 69, 133, 197, 261, 325, 389, 453, 517, 581, 645, 709, 773, 837, 901,
        965, 37, 101, 165, 229, 293, 357, 421, 485, 549, 613, 677, 741, 805, 869, 933, 997, 21, 85,
        149, 213, 277, 341, 405, 469, 533, 597, 661, 725, 789, 853, 917, 981, 53, 117, 181, 245,
        309, 373, 437, 501, 565, 629, 693, 757, 821, 885, 949, 1013, 13, 77, 141, 205, 269, 333,
        397, 461, 525, 589, 653, 717, 781, 845, 909, 973, 45, 109, 173, 237, 301, 365, 429, 493,
        557, 621, 685, 749, 813, 877, 941, 1005, 29, 93, 157, 221, 285, 349, 413, 477, 541, 605,
        669, 733, 797, 861, 925, 989, 61, 125, 189, 253, 317, 381, 445, 509, 573, 637, 701, 765,
        829, 893, 957, 1021, 6, 70, 134, 198, 262, 326, 390, 454, 518, 582, 646, 710, 774, 838,
        902, 966, 38, 102, 166, 230, 294, 358, 422, 486, 550, 614, 678, 742, 806, 870, 934, 998,
        22, 86, 150, 214, 278, 342, 406, 470, 534, 598, 662, 726, 790, 854, 918, 982, 54, 118, 182,
        246, 310, 374, 438, 502, 566, 630, 694, 758, 822, 886, 950, 1014, 14, 78, 142, 206, 270,
        334, 398, 462, 526, 590, 654, 718, 782, 846, 910, 974, 46, 110, 174, 238, 302, 366, 430,
        494, 558, 622, 686, 750, 814, 878, 942, 1006, 30, 94, 158, 222, 286, 350, 414, 478, 542,
        606, 670, 734, 798, 862, 926, 990, 62, 126, 190, 254, 318, 382, 446, 510, 574, 638, 702,
        766, 830, 894, 958, 1022, 7, 71, 135, 199, 263, 327, 391, 455, 519, 583, 647, 711, 775,
        839, 903, 967, 39, 103, 167, 231, 295, 359, 423, 487, 551, 615, 679, 743, 807, 871, 935,
        999, 23, 87, 151, 215, 279, 343, 407, 471, 535, 599, 663, 727, 791, 855, 919, 983, 55, 119,
        183, 247, 311, 375, 439, 503, 567, 631, 695, 759, 823, 887, 951, 1015, 15, 79, 143, 207,
        271, 335, 399, 463, 527, 591, 655, 719, 783, 847, 911, 975, 47, 111, 175, 239, 303, 367,
        431, 495, 559, 623, 687, 751, 815, 879, 943, 1007, 31, 95, 159, 223, 287, 351, 415, 479,
        543, 607, 671, 735, 799, 863, 927, 991, 63, 127, 191, 255, 319, 383, 447, 511, 575, 639,
        703, 767, 831, 895, 959, 1023,
    ];

    /// Every position against the reference, and the reference is a permutation of the block.
    #[test]
    fn test_file_index_matches_the_reference() {
        let mut seen = [false; BLOCK_SIZE];
        for (p, &file) in REFERENCE_FILE_INDEX.iter().enumerate() {
            assert_eq!(file_index(p), file as usize, "position {p}");
            assert!(!seen[file as usize], "{file} appears twice");
            seen[file as usize] = true;
        }
    }

    /// `file_index(pos(l, k)) = run_start(l) + k` and `pos(l, k) % 32 = l`, with `pos` written
    /// out as the format describes it.
    #[test]
    fn test_formulas_are_consistent() {
        for l in 0..LANES {
            for k in 0..ROWS {
                let pos = FL_ORDER[k / 8] * 16 + (k % 8) * 128 + l;
                assert_eq!(file_index(pos), run_start(l) + k);
                assert_eq!(pos % LANES, l);
                assert_eq!(pos / LANES, chain_row(k));
            }
        }
    }

    #[test]
    fn test_chain_visits_the_rows_in_paper_order() {
        let expected: Vec<usize> = [0, 2, 1, 3]
            .iter()
            .flat_map(|&first| (0..8).map(move |i| first + 4 * i))
            .collect();
        assert_eq!(CHAIN_ROWS[..], expected[..]);
    }

    /// Transpose puts the value at `file_index(p)` at position `p`, and untranspose undoes it.
    #[test]
    fn test_transpose_follows_the_file_index() {
        let values = random_block(&mut Rng(7), 32);
        let mut grid = [0u32; BLOCK_SIZE];
        transpose(&values, &mut grid);
        for (p, &value) in grid.iter().enumerate() {
            assert_eq!(value, values[file_index(p)], "position {p}");
        }
        let mut back = [0i32; BLOCK_SIZE];
        untranspose(&grid, &mut back);
        assert_eq!(back.map(|v| v as u32), values);
    }

    /// A block of random values, the differences down each run from the lane bases in FL_ORDER,
    /// and the bases: lane `l > 0` starts from the value before its run, lane 0 from its first.
    fn differenced_block(rng: &mut Rng) -> ([u32; BLOCK_SIZE], [u32; BLOCK_SIZE], [u32; LANES]) {
        let values = random_block(rng, 32);
        let mut differences = [0u32; BLOCK_SIZE];
        let mut bases = [0u32; LANES];
        for (l, base) in bases.iter_mut().enumerate() {
            let start = run_start(l);
            *base = values[start.saturating_sub(1)];
            for k in 0..ROWS {
                let previous = if k == 0 { *base } else { values[start + k - 1] };
                differences[start + k] = values[start + k].wrapping_sub(previous);
            }
        }
        let mut grid = [0u32; BLOCK_SIZE];
        transpose(&differences, &mut grid);
        (values, grid, bases)
    }

    #[test]
    fn test_prefix_sum_and_untranspose_matches_a_sum_down_each_run() {
        let (values, mut grid, bases) = differenced_block(&mut Rng(11));
        let mut out = [0i32; BLOCK_SIZE];
        prefix_sum_and_untranspose(&mut grid, &bases, &mut out);
        assert_eq!(out.map(|v| v as u32), values);
    }

    /// The vector form this target compiles, or the plain form where it has none, against the
    /// plain form.
    #[test]
    fn test_vector_form_matches_the_plain_form() {
        let mut rng = Rng(13);
        for _ in 0..8 {
            let (_, grid, bases) = differenced_block(&mut rng);
            let mut out = [0i32; BLOCK_SIZE];
            prefix_sum_and_untranspose(&mut grid.clone(), &bases, &mut out);
            let mut plain_grid = grid;
            prefix_sum_in_place(&mut plain_grid, &bases);
            let mut plain = [0i32; BLOCK_SIZE];
            untranspose(&plain_grid, &mut plain);
            assert_eq!(out, plain);
        }
    }
}
