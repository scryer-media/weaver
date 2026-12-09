// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How one file splits into articles: every part is `article_bytes` long
// except the last, and parts never span files.

use std::ops::Range;

use thiserror::Error;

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
}

// One file's split into parts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileParts {
    file_size: u64,
    article_bytes: u64,
    count: u32,
}

impl FileParts {
    pub fn new(file_size: u64, article_bytes: u64) -> Result<Self, GeometryError> {
        if file_size == 0 {
            return Err(GeometryError::EmptyFile);
        }
        check_article_bytes(article_bytes)?;
        let parts = file_size.div_ceil(article_bytes);
        let count = u32::try_from(parts).map_err(|_| GeometryError::TooManyParts {
            file_size,
            article_bytes,
            parts,
        })?;
        Ok(Self {
            file_size,
            article_bytes,
            count,
        })
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    pub fn article_bytes(&self) -> u64 {
        self.article_bytes
    }

    // How many parts the file has; at least one.
    pub fn count(&self) -> u32 {
        self.count
    }

    // The bytes of the file that 0-based part `part_index` carries.
    //
    // # Panics
    //
    // If `part_index` is not below `count()`.
    pub fn range(&self, part_index: u32) -> Range<u64> {
        assert!(
            part_index < self.count,
            "part {part_index} of a {}-part file",
            self.count
        );
        let start = u64::from(part_index) * self.article_bytes;
        start..(start + self.article_bytes).min(self.file_size)
    }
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
