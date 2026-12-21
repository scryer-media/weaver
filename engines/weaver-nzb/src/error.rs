// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use thiserror::Error;

#[derive(Debug, Error)]
pub enum NzbError {
    #[error("XML parse error: {0}")]
    Xml(String),

    #[error("invalid value for '{attribute}' on <{element}>: {value}")]
    InvalidValue {
        element: String,
        attribute: String,
        value: String,
    },

    #[error("NZB contains no files")]
    EmptyNzb,

    #[error("NZB resource limit exceeded: {0}")]
    ResourceLimit(String),

    // The writer refused the document. `file` is the index of the file the
    // refused field belongs to; a field of the head has none. No refusal
    // carries the field's value.
    #[error("cannot write NZB {field}{}: {refusal}", file_suffix(*.file))]
    Unwritable {
        field: &'static str,
        file: Option<usize>,
        refusal: NzbWriteRefusal,
    },
}

// Why the writer refused a field or the document.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum NzbWriteRefusal {
    #[error("character U+{0:04X} is not allowed in XML")]
    ForbiddenCharacter(u32),

    #[error("empty")]
    Empty,

    #[error("file has no segments")]
    NoSegments,

    #[error("segment {number} has no message-ID")]
    NoMessageId { number: u32 },

    #[error("segment {number} declares {bytes} bytes")]
    SegmentBytes { number: u32, bytes: u32 },

    #[error("{count} files, the parser takes at most {limit}")]
    TooManyFiles { count: usize, limit: usize },

    #[error("{count} segments, the parser takes at most {limit}")]
    TooManySegments { count: usize, limit: usize },

    #[error("{total} declared bytes, the parser takes at most {limit}")]
    DeclaredBytes { total: u64, limit: u64 },

    #[error("{bytes} bytes of XML, the parser takes at most {limit}")]
    DocumentTooLarge { bytes: usize, limit: usize },
}

fn file_suffix(file: Option<usize>) -> String {
    file.map(|index| format!(" of file {index}"))
        .unwrap_or_default()
}
