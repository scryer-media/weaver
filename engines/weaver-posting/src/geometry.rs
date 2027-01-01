// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How one file splits into articles; parts never span files. A file is cut
// one of two ways. Fixed: every part is `article_bytes` long except the last.
// Aligned to the recovery packets of a PAR2 file the job made: every recovery
// packet starts a part, so one lost article never spoils two recovery blocks.
// `FileParts::range` is the only answer to which bytes a part carries.

use std::ops::Range;
use std::sync::Arc;

use thiserror::Error;
use weaver_nzb::PostedCut;

// Decoded bytes per article unless the job says otherwise.
pub const DEFAULT_ARTICLE_BYTES: u64 = 716_800;
pub const MIN_ARTICLE_BYTES: u64 = 64 * 1024;
pub const MAX_ARTICLE_BYTES: u64 = 1_048_576;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum GeometryError {
    #[error("the file has no bytes")]
    EmptyFile,
    #[error(
        "article size {article_bytes} is outside {MIN_ARTICLE_BYTES}..={MAX_ARTICLE_BYTES} bytes"
    )]
    ArticleBytes { article_bytes: u64 },
    #[error(
        "{file_size} bytes at {article_bytes} per article is {parts} parts, over {}",
        u32::MAX
    )]
    TooManyParts {
        file_size: u64,
        article_bytes: u64,
        parts: u64,
    },
    #[error("a recovery packet at {start} is out of order or past the file's end")]
    RecoveryStart { start: u64 },
}

// A remainder shorter than one of this many shares of an article is carried
// by the part before it.
const MERGED_SHARE: u64 = 8;

// How the PAR2 files a job makes are cut into articles. Every other file is
// cut `Fixed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CutStyle {
    Fixed,
    // Each recovery packet starts an article: see `FileParts::par2_aligned`.
    Par2PacketAligned,
}

impl CutStyle {
    // The most bytes one part cut this way can carry.
    pub fn largest_part(self, article_bytes: u64) -> u64 {
        match self {
            Self::Fixed => article_bytes,
            Self::Par2PacketAligned => {
                let merged = article_bytes.saturating_sub(1) / MERGED_SHARE;
                article_bytes
                    .saturating_add(merged)
                    .min(MAX_ARTICLE_BYTES.max(article_bytes))
            }
        }
    }
}

// One file's split into parts. A clone never copies the cuts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileParts {
    file_size: u64,
    cut: Cut,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Cut {
    Fixed { article_bytes: u64, count: u32 },
    // Where each part starts, in order; the first at 0.
    Aligned(Arc<[u64]>),
}

impl FileParts {
    pub fn new(file_size: u64, article_bytes: u64) -> Result<Self, GeometryError> {
        if file_size == 0 {
            return Err(GeometryError::EmptyFile);
        }
        check_article_bytes(article_bytes)?;
        let count = part_count(file_size, article_bytes, file_size.div_ceil(article_bytes))?;
        Ok(Self {
            file_size,
            cut: Cut::Fixed {
                article_bytes,
                count,
            },
        })
    }

    // The parts of a PAR2 file whose recovery packets start at
    // `recovery_starts`, in order. The bytes from one recovery packet to the
    // next, small packets between them included, are a span, as are the bytes
    // before the first. Each span is cut every `article_bytes`; what is left
    // over is carried by the part before it when it is short and the two fit
    // `MAX_ARTICLE_BYTES`, and is a part of its own otherwise.
    pub fn par2_aligned(
        file_size: u64,
        article_bytes: u64,
        recovery_starts: &[u64],
    ) -> Result<Self, GeometryError> {
        if file_size == 0 {
            return Err(GeometryError::EmptyFile);
        }
        check_article_bytes(article_bytes)?;
        let spans = || {
            let ends = recovery_starts.iter().copied().chain([file_size]);
            std::iter::once(0)
                .chain(recovery_starts.iter().copied())
                .zip(ends)
        };
        if let Some((start, _)) = spans().find(|(start, end)| start > end) {
            return Err(GeometryError::RecoveryStart { start });
        }
        let parts = spans()
            .map(|(start, end)| span_parts(end - start, article_bytes))
            .sum();
        let count = part_count(file_size, article_bytes, parts)?;
        let mut starts = Vec::with_capacity(count as usize);
        for (start, end) in spans() {
            let parts = span_parts(end - start, article_bytes);
            starts.extend((0..parts).map(|part| start + part * article_bytes));
        }
        Ok(Self {
            file_size,
            cut: Cut::Aligned(starts.into()),
        })
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    // How many parts the file has; at least one.
    pub fn count(&self) -> u32 {
        match &self.cut {
            Cut::Fixed { count, .. } => *count,
            // Checked to fit where the cuts are made.
            Cut::Aligned(starts) => starts.len() as u32,
        }
    }

    // The bytes of the file that 0-based part `part_index` carries.
    //
    // # Panics
    //
    // If `part_index` is not below `count()`.
    pub fn range(&self, part_index: u32) -> Range<u64> {
        assert!(
            part_index < self.count(),
            "part {part_index} of a {}-part file",
            self.count()
        );
        match &self.cut {
            Cut::Fixed { article_bytes, .. } => {
                let start = u64::from(part_index) * article_bytes;
                start..(start + article_bytes).min(self.file_size)
            }
            Cut::Aligned(starts) => {
                let at = part_index as usize;
                starts[at]..starts.get(at + 1).copied().unwrap_or(self.file_size)
            }
        }
    }

    // The part that carries the file's byte `pos`; none past its end.
    pub fn part_at(&self, pos: u64) -> Option<u32> {
        (pos < self.file_size).then(|| match &self.cut {
            Cut::Fixed { article_bytes, .. } => (pos / article_bytes) as u32,
            Cut::Aligned(starts) => (starts.partition_point(|&start| start <= pos) - 1) as u32,
        })
    }

    // The cut as the check of the written NZB is told it.
    pub(crate) fn posted_cut(&self) -> PostedCut {
        match &self.cut {
            Cut::Fixed { article_bytes, .. } => PostedCut::Fixed {
                article_size: *article_bytes,
            },
            Cut::Aligned(_) => PostedCut::Listed {
                part_sizes: (0..self.count())
                    .map(|part| {
                        let range = self.range(part);
                        range.end - range.start
                    })
                    .collect(),
            },
        }
    }
}

// How many parts a span of `len` bytes is cut into; none when it is empty.
fn span_parts(len: u64, article_bytes: u64) -> u64 {
    let (whole, rest) = (len / article_bytes, len % article_bytes);
    let merged = whole > 0
        && rest * MERGED_SHARE < article_bytes
        && article_bytes + rest <= MAX_ARTICLE_BYTES;
    whole + u64::from(rest > 0 && !merged)
}

fn part_count(file_size: u64, article_bytes: u64, parts: u64) -> Result<u32, GeometryError> {
    u32::try_from(parts).map_err(|_| GeometryError::TooManyParts {
        file_size,
        article_bytes,
        parts,
    })
}

pub(crate) fn check_article_bytes(article_bytes: u64) -> Result<(), GeometryError> {
    if (MIN_ARTICLE_BYTES..=MAX_ARTICLE_BYTES).contains(&article_bytes) {
        Ok(())
    } else {
        Err(GeometryError::ArticleBytes { article_bytes })
    }
}

#[cfg(test)]
mod tests;
