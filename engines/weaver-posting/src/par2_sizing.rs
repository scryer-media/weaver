// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The PAR2 set of a post: slice size, input and recovery blocks, and the
// recovery volume sizes.
//
// The slice is a whole number of articles, the smallest that keeps the set
// at or under 4,000 input blocks. Recovery blocks follow ParPar's `-r1n*1.2`
// curve, `ceil(1.2 * s / max(1, log2 s))` for `s` input blocks, computed in
// integers so every platform gives the same count. Volumes hold 1, 2, 4, ...
// blocks, the last holding the remainder.

use thiserror::Error;

use crate::geometry::{MAX_ARTICLE_BYTES, MIN_ARTICLE_BYTES, check_article_bytes};

// The input block count the slice is grown to stay within.
pub const TARGET_INPUT_BLOCKS: u64 = 4_000;
// The most input blocks a set may have.
pub const MAX_INPUT_BLOCKS: u64 = 32_768;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Par2Shape {
    pub slice_bytes: u64,
    pub input_blocks: u32,
    pub recovery_blocks: u32,
    // Recovery blocks per volume, in order: 1, 2, 4, ..., then the rest.
    pub volumes: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum Par2SizingError {
    #[error("no file has any bytes")]
    NoInput,
    #[error(
        "article size {article_bytes} is outside {MIN_ARTICLE_BYTES}..={MAX_ARTICLE_BYTES} bytes"
    )]
    ArticleBytes { article_bytes: u64 },
    #[error("article size {article_bytes} is not a multiple of 4, as a PAR2 slice must be")]
    SliceNotMultipleOfFour { article_bytes: u64 },
    #[error(
        "{input_blocks} input blocks at a {slice_bytes}-byte slice is over the {MAX_INPUT_BLOCKS} a set may have"
    )]
    TooManyInputBlocks { input_blocks: u64, slice_bytes: u64 },
}

// Size the PAR2 set over files of `file_sizes` bytes, posted in articles of
// `article_bytes`.
//
// The slice multiple `k` is found by binary search between a bound from the
// total bytes (the set can be no smaller than `total / slice` blocks) and the
// multiple at which every file is one block. Each probe sums the files once,
// so the cost is O(files * log2(largest file / article size)).
//
// When the files outnumber 4,000, no slice brings the set under it; the
// slice is then the smallest that makes every file one block.
pub fn par2_shape(file_sizes: &[u64], article_bytes: u64) -> Result<Par2Shape, Par2SizingError> {
    check_article_bytes(article_bytes)
        .map_err(|_| Par2SizingError::ArticleBytes { article_bytes })?;
    if !article_bytes.is_multiple_of(4) {
        return Err(Par2SizingError::SliceNotMultipleOfFour { article_bytes });
    }
    let total: u128 = file_sizes.iter().map(|&len| u128::from(len)).sum();
    let largest = file_sizes.iter().copied().max().unwrap_or(0);
    let files = file_sizes.iter().filter(|&&len| len > 0).count() as u128;
    if total == 0 {
        return Err(Par2SizingError::NoInput);
    }

    let article = u128::from(article_bytes);
    let target = u128::from(TARGET_INPUT_BLOCKS).max(files);
    // Every file is one block from here on, so the set is at its smallest.
    let one_block_each = u128::from(largest).div_ceil(article);
    let mut low = total.div_ceil(target * article).max(1);
    let mut high = one_block_each;
    if files < target {
        // blocks(k) <= files + total / (k * article), so this k is enough.
        high = high.min(total.div_ceil((target - files) * article));
    }
    low = low.min(high);
    while low < high {
        let mid = low + (high - low) / 2;
        if input_blocks(file_sizes, mid * article) <= target {
            high = mid;
        } else {
            low = mid + 1;
        }
    }

    let slice = low * article;
    let blocks = input_blocks(file_sizes, slice);
    let slice_bytes = u64::try_from(slice).unwrap_or(u64::MAX);
    if blocks > u128::from(MAX_INPUT_BLOCKS) {
        return Err(Par2SizingError::TooManyInputBlocks {
            input_blocks: u64::try_from(blocks).unwrap_or(u64::MAX),
            slice_bytes,
        });
    }
    let input_blocks = blocks as u32;
    let recovery_blocks = recovery_blocks(input_blocks);
    Ok(Par2Shape {
        slice_bytes,
        input_blocks,
        recovery_blocks,
        volumes: volumes(recovery_blocks),
    })
}

// The largest slice `par2_shape` makes for files whose largest is `largest`
// bytes, posted in articles of `article_bytes`: the slice that makes that
// file one block.
pub fn max_slice_bytes(largest: u64, article_bytes: u64) -> u64 {
    let article = article_bytes.max(1);
    largest
        .div_ceil(article)
        .max(1)
        .saturating_mul(article)
}

fn input_blocks(file_sizes: &[u64], slice: u128) -> u128 {
    file_sizes
        .iter()
        .map(|&len| u128::from(len).div_ceil(slice))
        .sum()
}

// `ceil(1.2 * s / max(1, log2 s))`, exactly.
//
// No floating point: `log2 s` is computed in fixed point with 62 fraction
// bits by repeated squaring, every step rounding down, so the result `L`
// satisfies `L <= log2 s < L + 8 * 2^-62`. The count is taken at both ends
// of that interval in integer division; where the two agree (every `s` the
// sizing can produce, checked by test) that is the exact count, and
// otherwise the larger is used.
pub fn recovery_blocks(input_blocks: u32) -> u32 {
    let s = u128::from(input_blocks);
    if s <= 2 {
        // log2 s <= 1: ceil(6 * s / 5).
        return (6 * s).div_ceil(5) as u32;
    }
    let (low, high) = log2_bounds(input_blocks);
    let numerator = (6 * s) << LOG2_FRACTION_BITS;
    let at_high = numerator.div_ceil(5 * high);
    let at_low = numerator.div_ceil(5 * low);
    debug_assert!(at_high <= at_low);
    at_low as u32
}

const LOG2_FRACTION_BITS: u32 = 62;

// `log2 x` in fixed point with `LOG2_FRACTION_BITS` fraction bits, as a
// lower and an upper bound. Exact (equal bounds) for a power of two.
fn log2_bounds(x: u32) -> (u128, u128) {
    const F: u32 = LOG2_FRACTION_BITS;
    let whole = 31 - x.leading_zeros();
    let mut result = u128::from(whole) << F;
    if x.is_power_of_two() {
        return (result, result);
    }
    // x / 2^whole, in [1, 2).
    let mut y = u128::from(x) << (F - whole);
    let two = 2u128 << F;
    for bit in 1..=F {
        y = (y * y) >> F;
        if y >= two {
            y >>= 1;
            result |= 1u128 << (F - bit);
        }
    }
    // Each step's two truncations lose under 3 * 2^-62 of log2 in total,
    // and the unread remainder is under 2^-62.
    (result, result + 8)
}

pub(crate) fn volumes(recovery_blocks: u32) -> Vec<u32> {
    let mut volumes = Vec::new();
    let mut left = recovery_blocks;
    let mut size = 1u32;
    while left > 0 {
        let take = size.min(left);
        volumes.push(take);
        left -= take;
        size = size.saturating_mul(2);
    }
    volumes
}

#[cfg(test)]
mod tests;
