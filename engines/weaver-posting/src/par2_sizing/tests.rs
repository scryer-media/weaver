// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::geometry::DEFAULT_ARTICLE_BYTES;

const MIB: u64 = 1024 * 1024;

// One file of `bytes`, at the default article size.
fn single(bytes: u64) -> Par2Shape {
    par2_shape(&[bytes], DEFAULT_ARTICLE_BYTES).unwrap()
}

fn assert_row(shape: &Par2Shape, k: u64, input: u32, recovery: u32, volume_count: usize) {
    assert_eq!(shape.slice_bytes, k * DEFAULT_ARTICLE_BYTES, "{shape:?}");
    assert_eq!(shape.input_blocks, input, "{shape:?}");
    assert_eq!(shape.recovery_blocks, recovery, "{shape:?}");
    assert_eq!(shape.volumes.len(), volume_count, "{shape:?}");
    assert_eq!(
        shape.volumes.iter().sum::<u32>(),
        recovery,
        "volumes hold every recovery block"
    );
}

#[test]
fn the_plan_table_rows_are_reproduced() {
    // 100 MiB.
    assert_row(&single(100 * MIB), 1, 147, 25, 5);
    assert_eq!(single(100 * MIB).volumes, [1, 2, 4, 8, 10]);
    // 700 MiB: exactly 1,024 articles.
    assert_row(&single(700 * MIB), 1, 1_024, 123, 7);
    // 1.35 GiB, rounded to the byte: 1.35 * 2^30.
    assert_row(&single(1_449_551_462), 1, 2_023, 222, 8);
    // 9.12 GiB: 9.12 * 2^30.
    assert_row(&single(9_792_525_926), 4, 3_416, 350, 9);
    // 25.94 GiB: 25.94 * 2^30.
    assert_row(&single(27_852_700_221), 10, 3_886, 392, 9);
    // 80 GiB.
    assert_row(&single(80 * 1024 * MIB), 30, 3_995, 401, 9);
}

#[test]
fn the_census_cross_check_gives_391_for_3882() {
    assert_eq!(recovery_blocks(3_882), 391);
}

#[test]
fn small_sets_follow_the_flat_part_of_the_curve() {
    // log2 s <= 1: ceil(1.2 * s).
    assert_eq!(recovery_blocks(1), 2);
    assert_eq!(recovery_blocks(2), 3);
    // s = 4: 4.8 / 2.
    assert_eq!(recovery_blocks(4), 3);
}

// The integer count matches the real-number formula everywhere the sizing
// can reach, and both ends of the log2 interval agree, so no count rests on
// rounding.
#[test]
fn the_integer_curve_is_exact_over_every_reachable_count() {
    for s in 3..=MAX_INPUT_BLOCKS as u32 {
        let (low, high) = log2_bounds(s);
        let numerator = (6 * u128::from(s)) << LOG2_FRACTION_BITS;
        assert_eq!(
            numerator.div_ceil(5 * high),
            numerator.div_ceil(5 * low),
            "s={s} is too close to a whole count to decide"
        );
        let real = 1.2 * f64::from(s) / f64::from(s).log2();
        assert_eq!(recovery_blocks(s), real.ceil() as u32, "s={s}");
    }
}

#[test]
fn the_log2_bounds_hold_the_true_value() {
    let scale = (1u128 << LOG2_FRACTION_BITS) as f64;
    for s in [3u32, 5, 147, 1_000, 3_882, 32_767, 1 << 20, u32::MAX] {
        let (low, high) = log2_bounds(s);
        let real = f64::from(s).log2();
        assert!(low as f64 / scale <= real + 1e-12, "s={s}");
        assert!(high as f64 / scale >= real - 1e-12, "s={s}");
    }
    assert_eq!(
        log2_bounds(1024),
        (10 << LOG2_FRACTION_BITS, 10 << LOG2_FRACTION_BITS)
    );
}

#[test]
fn volumes_double_and_the_last_holds_the_rest() {
    assert_eq!(volumes(0), Vec::<u32>::new());
    assert_eq!(volumes(1), [1]);
    assert_eq!(volumes(3), [1, 2]);
    assert_eq!(volumes(31), [1, 2, 4, 8, 16]);
    assert_eq!(volumes(32), [1, 2, 4, 8, 16, 1]);
}

#[test]
fn the_slice_is_the_smallest_whole_number_of_articles() {
    // At k - 1 the set would pass 4,000 blocks; at k it does not.
    for bytes in [
        3 * 1024 * MIB,
        9_792_525_926,
        27_852_700_221,
        80 * 1024 * MIB,
        500 * 1024 * MIB,
    ] {
        let shape = single(bytes);
        let k = shape.slice_bytes / DEFAULT_ARTICLE_BYTES;
        assert!(u64::from(shape.input_blocks) <= TARGET_INPUT_BLOCKS);
        assert!(
            k == 1 || bytes.div_ceil((k - 1) * DEFAULT_ARTICLE_BYTES) > TARGET_INPUT_BLOCKS,
            "{bytes}: k={k}"
        );
    }
}

#[test]
fn many_files_each_take_a_block() {
    // 3,000 files of 2.5 articles: 9,000 blocks at k=1 and 6,000 at k=2, so
    // k grows to 3 and each file is one block.
    let sizes = vec![DEFAULT_ARTICLE_BYTES * 5 / 2; 3_000];
    let shape = par2_shape(&sizes, DEFAULT_ARTICLE_BYTES).unwrap();
    assert_eq!(shape.slice_bytes, 3 * DEFAULT_ARTICLE_BYTES);
    assert_eq!(shape.input_blocks, 3_000);
    // 1,500 files of 2.5 articles: 4,500 blocks at k=1, 3,000 at k=2.
    let half = vec![DEFAULT_ARTICLE_BYTES * 5 / 2; 1_500];
    let shape_half = par2_shape(&half, DEFAULT_ARTICLE_BYTES).unwrap();
    assert_eq!(shape_half.slice_bytes, 2 * DEFAULT_ARTICLE_BYTES);
    assert_eq!(shape_half.input_blocks, 3_000);
    // Empty files take no block.
    let mut with_empty = sizes.clone();
    with_empty.push(0);
    assert_eq!(
        par2_shape(&with_empty, DEFAULT_ARTICLE_BYTES).unwrap(),
        shape
    );
}

#[test]
fn more_files_than_the_target_make_every_file_one_block() {
    let mut sizes = vec![10; 5_000];
    sizes.push(3 * DEFAULT_ARTICLE_BYTES + 1);
    let shape = par2_shape(&sizes, DEFAULT_ARTICLE_BYTES).unwrap();
    assert_eq!(shape.slice_bytes, 4 * DEFAULT_ARTICLE_BYTES);
    assert_eq!(shape.input_blocks, 5_001);
}

#[test]
fn a_set_past_the_block_limit_is_refused_with_the_numbers() {
    let sizes = vec![1; MAX_INPUT_BLOCKS as usize + 1];
    assert_eq!(
        par2_shape(&sizes, DEFAULT_ARTICLE_BYTES),
        Err(Par2SizingError::TooManyInputBlocks {
            input_blocks: MAX_INPUT_BLOCKS + 1,
            slice_bytes: DEFAULT_ARTICLE_BYTES,
        })
    );
    let at_limit = vec![1; MAX_INPUT_BLOCKS as usize];
    assert_eq!(
        par2_shape(&at_limit, DEFAULT_ARTICLE_BYTES)
            .unwrap()
            .input_blocks,
        MAX_INPUT_BLOCKS as u32
    );
}

#[test]
fn bad_input_is_refused() {
    assert_eq!(
        par2_shape(&[], DEFAULT_ARTICLE_BYTES),
        Err(Par2SizingError::NoInput)
    );
    assert_eq!(
        par2_shape(&[0, 0], DEFAULT_ARTICLE_BYTES),
        Err(Par2SizingError::NoInput)
    );
    assert_eq!(
        par2_shape(&[10], MIN_ARTICLE_BYTES - 4),
        Err(Par2SizingError::ArticleBytes {
            article_bytes: MIN_ARTICLE_BYTES - 4
        })
    );
    assert_eq!(
        par2_shape(&[10], MIN_ARTICLE_BYTES + 2),
        Err(Par2SizingError::SliceNotMultipleOfFour {
            article_bytes: MIN_ARTICLE_BYTES + 2
        })
    );
}
