// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The PAR3 set of a post: block size, input and recovery blocks, cohorts.
//
// A block is one article's bytes, whatever the input's size, so a lost
// article costs one recovery block. PAR3 has no input block limit to grow
// the block against. The input blocks are counted as `par3-rs` lays the
// files out with no deduplication: every whole block, and each file's tail
// packed behind an earlier tail with room for it, a tail under 40 bytes
// taking no block. The recovery is the bytes the PAR2 shape of the same
// files and article size gives (its recovery blocks times its slice),
// whether or not the job makes PAR2, in blocks rounded up
// (`par3_recovery_blocks`). That count is then completed to whole rows of
// the FFT geometry `par3-rs` resolves for it (`fft_geometry_for`). That
// geometry is saved with the plan and handed to `par3-rs` as given, so the
// count and names planned are the ones written, even over a 7z archive
// smaller than its upper bound. Volumes hold 1, 2, 4, ... rows, the last
// holding the remainder; a row is one recovery block per cohort.

use par3_rs::creation::{CreationCodec, fft_geometry_for};
use par3_rs::fft::FftGeometry;
use thiserror::Error;

use crate::geometry::{MAX_ARTICLE_BYTES, MIN_ARTICLE_BYTES, check_article_bytes};
use crate::par2_sizing::{par2_shape, recovery_blocks};

// A tail shorter than this is stored in its file's description, not in a
// block.
const INLINE_TAIL_BYTES: u64 = 40;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Par3Shape {
    // The job's article size.
    pub block_bytes: u64,
    pub input_blocks: u64,
    // A whole number of rows: a multiple of `cohorts`.
    pub recovery_blocks: u64,
    // The FFT geometry's cohorts; one unless the set is interleaved.
    pub cohorts: u64,
    // Log2 of each cohort's recovery capacity.
    pub capacity_log2: u8,
}

impl Par3Shape {
    // The geometry the set is created with. It is fixed at plan time, so
    // any input count up to the planned one is written under the planned
    // names and recovery count: fewer inputs per cohort fit the same field.
    pub fn codec(&self) -> CreationCodec {
        CreationCodec::Fft {
            capacity_log2: self.capacity_log2 as i8,
            interleave: self.cohorts.saturating_sub(1),
        }
    }

    // The planned shape over `input_blocks` real blocks, as a 7z archive
    // smaller than its plan's upper bound lays out. Refused past the planned
    // count, or with no block, as the planned geometry would not hold it.
    pub fn over(&self, input_blocks: u64) -> Result<Par3Shape, Par3SizingError> {
        if input_blocks == 0 {
            return Err(Par3SizingError::NoBlocks);
        }
        if input_blocks > self.input_blocks {
            return Err(Par3SizingError::PastPlan {
                input_blocks,
                planned: self.input_blocks,
            });
        }
        Ok(Par3Shape {
            input_blocks,
            ..self.clone()
        })
    }

    // Recovery rows: one recovery block per cohort each.
    pub fn rows(&self) -> u64 {
        self.recovery_blocks / self.cohorts.max(1)
    }

    // Rows per volume, in order: 1, 2, 4, ..., then the rest.
    pub fn volumes(&self) -> Vec<u64> {
        let mut volumes = Vec::new();
        let mut left = self.rows();
        let mut size = 1u64;
        while left > 0 {
            let take = size.min(left);
            volumes.push(take);
            left -= take;
            size = size.saturating_mul(2);
        }
        volumes
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum Par3SizingError {
    #[error("the files fill no PAR3 block: each is empty or under 40 bytes")]
    NoBlocks,
    #[error(
        "article size {article_bytes} is outside {MIN_ARTICLE_BYTES}..={MAX_ARTICLE_BYTES} bytes"
    )]
    ArticleBytes { article_bytes: u64 },
    #[error(
        "{input_blocks} input blocks is past the {} the recovery curve counts",
        u32::MAX
    )]
    TooManyInputBlocks { input_blocks: u64 },
    #[error("{input_blocks} input blocks is past the {planned} the set was planned for")]
    PastPlan { input_blocks: u64, planned: u64 },
    #[error("a {block_bytes}-byte block does not fit the set's 2-byte field")]
    NotFieldAligned { block_bytes: u64 },
    // `par3-rs` refuses the geometry.
    #[error("{0}")]
    Geometry(String),
}

// A packet's header.
const PACKET_HEADER_BYTES: u64 = 48;
// The creator packet, with room for its text.
const CREATOR_BYTES: u64 = 128;
// The start, matrix and root packets, with room for their bodies.
const SET_PACKET_BYTES: u64 = 3 * (PACKET_HEADER_BYTES + 64);
// A file or folder: its packet with room for its hash, options and chunk
// description, its checksum packet's header, and its entry in its folder.
const ENTRY_BYTES: u64 = 2 * PACKET_HEADER_BYTES + 128;
// An input block's checksum pair.
const BLOCK_CHECKSUM_BYTES: u64 = 24;

// An upper bound of the bytes of one copy of the metadata of a set that
// describes `names` (files and folders, `/`-separated) over `input_blocks`
// blocks: the whole index, and the copy at the head of each volume.
// `par3-rs` states the metadata's size only once its plan has read the
// sources, so the job bounds it from the counts: each name is counted
// whole and each `/` as a folder, so shared folders are counted more than
// once.
pub fn par3_metadata_bound<'a>(names: impl IntoIterator<Item = &'a str>, input_blocks: u64) -> u64 {
    let (entries, name_bytes) = names
        .into_iter()
        .fold((0u64, 0u64), |(entries, bytes), name| {
            (
                entries + 1 + name.matches('/').count() as u64,
                bytes + name.len() as u64,
            )
        });
    CREATOR_BYTES
        + SET_PACKET_BYTES
        + entries * ENTRY_BYTES
        + name_bytes
        + BLOCK_CHECKSUM_BYTES * input_blocks
}

// A recovery packet's bytes beside its block: its header and the body
// before the block.
const RECOVERY_PACKET_BYTES: u64 = 48 + 40;

// The size of each file of a set of `shape` whose metadata takes
// `metadata_bytes`, as `par3-rs` lays the set out with one metadata copy a
// file (`MetadataCopies::Once`): the index is that copy, and a volume of
// `n` rows that copy and a recovery packet per cohort a row.
pub fn par3_file_sizes(shape: &Par3Shape, metadata_bytes: u64) -> Vec<u64> {
    let packet = RECOVERY_PACKET_BYTES + shape.block_bytes;
    std::iter::once(metadata_bytes)
        .chain(
            shape
                .volumes()
                .into_iter()
                .map(|rows| metadata_bytes + rows * shape.cohorts * packet),
        )
        .collect()
}

// The most a set of `shape` whose files are `sizes` (the index, then each
// volume) holds on disk while it is written, as
// `CreationPlan::peak_disk_bytes` states it: the index is written beside the
// spool of every recovery row, then the volumes last first, each beside the
// spool up to the end of its own rows, which are given back once it is
// staged. The spool is counted whole even when the rows stay in memory.
pub fn par3_peak_bytes(shape: &Par3Shape, sizes: &[u64]) -> u64 {
    let row = shape.cohorts * shape.block_bytes;
    let mut end = shape.rows() * row;
    let mut held = sizes.first().copied().unwrap_or(0);
    let mut peak = held + end;
    for (rows, size) in shape.volumes().iter().zip(sizes.iter().skip(1)).rev() {
        held += size;
        peak = peak.max(held + end);
        end -= rows * row;
    }
    peak
}

// Size the PAR3 set over files of `file_sizes` bytes, posted in articles of
// `article_bytes`.
pub fn par3_shape(file_sizes: &[u64], article_bytes: u64) -> Result<Par3Shape, Par3SizingError> {
    check_article_bytes(article_bytes)
        .map_err(|_| Par3SizingError::ArticleBytes { article_bytes })?;
    let input_blocks = par3_input_blocks(file_sizes, article_bytes);
    if input_blocks == 0 {
        return Err(Par3SizingError::NoBlocks);
    }
    par3_shape_for(
        article_bytes,
        input_blocks,
        par3_recovery_blocks(file_sizes, article_bytes, input_blocks)?,
    )
}

// The recovery blocks a PAR3 set of `input_blocks` article-sized blocks over
// files of `file_sizes` bytes asks for, before they are completed to whole
// rows: the PAR2 shape's recovery bytes for the same files and article size,
// divided by the article size and rounded up. Where the PAR2 shape is
// refused (more input blocks than a PAR2 set may have, or an article size
// that is not a multiple of 4), there are no PAR2 bytes to match, and the
// count is the PAR2 curve over the PAR3 set's own input blocks.
pub(crate) fn par3_recovery_blocks(
    file_sizes: &[u64],
    article_bytes: u64,
    input_blocks: u64,
) -> Result<u64, Par3SizingError> {
    match par2_shape(file_sizes, article_bytes) {
        Ok(par2) => {
            let bytes = u128::from(par2.recovery_blocks) * u128::from(par2.slice_bytes);
            let blocks = bytes.div_ceil(u128::from(article_bytes.max(1)));
            Ok(u64::try_from(blocks).unwrap_or(u64::MAX))
        }
        Err(_) => {
            let curve_input = u32::try_from(input_blocks)
                .map_err(|_| Par3SizingError::TooManyInputBlocks { input_blocks })?;
            Ok(u64::from(recovery_blocks(curve_input)))
        }
    }
}

// The shape of a set of `input_blocks` blocks of `block_bytes` asking for
// `wanted` recovery blocks: the geometry `par3-rs` resolves, with the count
// completed to whole rows. Refused where `par3-rs` would refuse to plan it.
pub fn par3_shape_for(
    block_bytes: u64,
    input_blocks: u64,
    wanted: u64,
) -> Result<Par3Shape, Par3SizingError> {
    let (codec, recovery_blocks) = fft_geometry_for(input_blocks, 0, wanted)
        .map_err(|error| Par3SizingError::Geometry(error.to_string()))?;
    let CreationCodec::Fft {
        capacity_log2,
        interleave,
    } = codec
    else {
        return Err(Par3SizingError::Geometry(format!(
            "an unexpected codec {codec:?}"
        )));
    };
    let cohorts = interleave + 1;
    let geometry = FftGeometry::new(input_blocks.div_ceil(cohorts), capacity_log2)
        .map_err(|error| Par3SizingError::Geometry(error.to_string()))?;
    if geometry.field_bytes() == 2 && !geometry.is_trivial() && !block_bytes.is_multiple_of(2) {
        return Err(Par3SizingError::NotFieldAligned { block_bytes });
    }
    Ok(Par3Shape {
        block_bytes,
        input_blocks,
        recovery_blocks,
        cohorts,
        capacity_log2: capacity_log2 as u8,
    })
}

// The blocks `par3-rs` lays files of `file_sizes` bytes out in, at
// `block_bytes` a block, with no deduplication. Tails go longest first; each
// takes the first earlier tail, in the order they were placed, that is still
// last in its block and leaves room for it, and that tail then closes. A
// tail that fits nowhere opens a block.
pub fn par3_input_blocks(file_sizes: &[u64], block_bytes: u64) -> u64 {
    let block = block_bytes.max(1);
    let mut blocks: u64 = file_sizes.iter().map(|&len| len / block).sum();
    let mut tails: Vec<u64> = file_sizes
        .iter()
        .map(|&len| len % block)
        .filter(|&tail| tail >= INLINE_TAIL_BYTES)
        .collect();
    tails.sort_unstable_by(|a, b| b.cmp(a));
    // The room behind each placed tail, under a max tree, as `par3-rs` keeps
    // it, so the first slot that fits is found without a scan.
    let mut slots = Slots::with_leaves(tails.len());
    let mut used = Vec::with_capacity(tails.len());
    for tail in tails {
        let at = match slots.take_first(tail) {
            Some(slot) => used[slot],
            None => {
                blocks += 1;
                0
            }
        };
        let now = at + tail;
        used.push(now);
        slots.set(used.len() - 1, block - now);
    }
    blocks
}

// Spare room per slot, in placement order, under a max tree.
struct Slots {
    tree: Vec<u64>,
    leaves: usize,
}

impl Slots {
    fn with_leaves(count: usize) -> Self {
        let leaves = count.next_power_of_two().max(1);
        Self {
            tree: vec![0; 2 * leaves],
            leaves,
        }
    }

    // The first slot with at least `room` spare; it closes.
    fn take_first(&mut self, room: u64) -> Option<usize> {
        if self.tree[1] < room {
            return None;
        }
        let mut node = 1;
        while node < self.leaves {
            node = if self.tree[2 * node] >= room {
                2 * node
            } else {
                2 * node + 1
            };
        }
        let slot = node - self.leaves;
        self.set(slot, 0);
        Some(slot)
    }

    fn set(&mut self, slot: usize, room: u64) {
        let mut node = slot + self.leaves;
        self.tree[node] = room;
        while node > 1 {
            node /= 2;
            self.tree[node] = self.tree[2 * node].max(self.tree[2 * node + 1]);
        }
    }
}

#[cfg(test)]
mod tests;
