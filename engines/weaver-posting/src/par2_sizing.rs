// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The PAR2 set of a post: slice size, input and recovery blocks, and the
// recovery volume sizes.
//
// The slice is a whole number of articles, the smallest that keeps the set
// at or under 4,000 input blocks. Recovery blocks are the job's recovery
// percentage of the input blocks, rounded up, and at least one. Volumes hold 1, 2, 4, ...
// blocks, the last holding the remainder.

use thiserror::Error;

use crate::geometry::{MAX_ARTICLE_BYTES, MIN_ARTICLE_BYTES, check_article_bytes};

// The input block count the slice is grown to stay within.
pub const TARGET_INPUT_BLOCKS: u64 = 4_000;
// The most input blocks a set may have.
pub const MAX_INPUT_BLOCKS: u64 = 32_768;
// The recovery a job makes, as a percentage of its input blocks.
pub const DEFAULT_RECOVERY_PERCENT: u32 = 15;
pub const MIN_RECOVERY_PERCENT: u32 = 1;
pub const MAX_RECOVERY_PERCENT: u32 = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Par2Shape {
    pub slice_bytes: u64,
    pub input_blocks: u32,
    pub recovery_blocks: u32,
    // Recovery blocks per volume, in order: 1, 2, 4, ..., then the rest.
    pub volumes: Vec<u32>,
}

impl Par2Shape {
    // The bytes of the BLAKE3 index packet each file of the set carries
    // once, for a set of `files` source files; none when par2-rs writes no
    // index for a set of its size.
    pub fn blake3_index_bytes(&self, files: usize) -> u64 {
        par2_rs::blake3_index_packet_len(
            files,
            self.input_blocks as usize,
            self.recovery_blocks as usize,
        )
        .unwrap_or(0)
    }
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
// `article_bytes`, with `recovery_percent` of its input blocks in recovery.
//
// The slice multiple `k` is found by binary search between a bound from the
// total bytes (the set can be no smaller than `total / slice` blocks) and the
// multiple at which every file is one block. Each probe sums the files once,
// so the cost is O(files * log2(largest file / article size)).
//
// When the files outnumber 4,000, no slice brings the set under it; the
// slice is then the smallest that makes every file one block.
pub fn par2_shape(
    file_sizes: &[u64],
    article_bytes: u64,
    recovery_percent: u32,
) -> Result<Par2Shape, Par2SizingError> {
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
    let recovery_blocks = recovery_blocks(input_blocks, recovery_percent);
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
    largest.div_ceil(article).max(1).saturating_mul(article)
}

fn input_blocks(file_sizes: &[u64], slice: u128) -> u128 {
    file_sizes
        .iter()
        .map(|&len| u128::from(len).div_ceil(slice))
        .sum()
}

// `recovery_percent` of `input_blocks`, rounded up, and at least one.
pub fn recovery_blocks(input_blocks: u32, recovery_percent: u32) -> u32 {
    let blocks = (u64::from(input_blocks) * u64::from(recovery_percent)).div_ceil(100);
    u32::try_from(blocks.max(1)).unwrap_or(u32::MAX)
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
