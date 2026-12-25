// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use thiserror::Error;

use crate::encode::EncodeError;

// Errors that can occur during yEnc decoding or encoding.
#[derive(Debug, Error)]
pub enum YencError {
    #[error("missing =ybegin header")]
    MissingHeader,

    #[error("missing =yend trailer")]
    MissingTrailer,

    #[error("invalid header field `{}`: {}", .0.field(), .0)]
    InvalidHeader(HeaderFault),

    #[error("missing required header field `{0}`")]
    MissingField(ControlLine),

    #[error("CRC32 mismatch: expected {expected:#010x}, got {actual:#010x}")]
    CrcMismatch { expected: u32, actual: u32 },

    #[error("size mismatch: header says {expected}, decoded {actual} bytes")]
    SizeMismatch { expected: u64, actual: u64 },

    #[error("output buffer too small: need {needed}, have {available}")]
    BufferTooSmall { needed: usize, available: usize },

    #[error("malformed escape sequence at byte offset {0}")]
    MalformedEscape(usize),

    #[error("unexpected end of data")]
    UnexpectedEof,
}

// A control line of a yEnc article.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlLine {
    Begin,
    Part,
    End,
}

impl ControlLine {
    pub fn keyword(self) -> &'static str {
        match self {
            Self::Begin => "=ybegin",
            Self::Part => "=ypart",
            Self::End => "=yend",
        }
    }
}

impl std::fmt::Display for ControlLine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.keyword())
    }
}

// What is wrong with a header field, or with the bytes around a control
// line.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum HeaderFault {
    // The line does not start with its own keyword.
    #[error("missing {0} prefix")]
    MissingPrefix(ControlLine),
    // Another line follows the body where the trailer belongs.
    #[error("unexpected trailing line after yEnc body")]
    TrailingLine,
    // More follows the trailer than a stream may carry.
    #[error("too much data after =yend trailer")]
    DataAfterTrailer,
    // As `DataAfterTrailer`, in an article read up to its NNTP terminator.
    #[error("too much trailing data after the yEnc trailer")]
    DataBeforeTerminator,
    // The article could not be written as asked.
    #[error("{0}")]
    Encode(EncodeError),
}

impl HeaderFault {
    // The field the fault is in.
    pub fn field(self) -> &'static str {
        match self {
            Self::MissingPrefix(line) => line.keyword(),
            Self::TrailingLine | Self::DataBeforeTerminator => ControlLine::End.keyword(),
            Self::DataAfterTrailer => "stream",
            Self::Encode(EncodeError::LineSizeOutOfRange { .. }) => "line",
            Self::Encode(
                EncodeError::ColumnOutOfRange { .. }
                | EncodeError::TierUnavailable { .. }
                | EncodeError::DestinationTooSmall { .. },
            ) => "body",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_display_messages() {
        let err = YencError::MissingHeader;
        assert_eq!(err.to_string(), "missing =ybegin header");

        let err = YencError::CrcMismatch {
            expected: 0xDEADBEEF,
            actual: 0x12345678,
        };
        assert!(err.to_string().contains("0xdeadbeef"));
        assert!(err.to_string().contains("0x12345678"));

        for (fault, text) in [
            (
                HeaderFault::MissingPrefix(ControlLine::Begin),
                "invalid header field `=ybegin`: missing =ybegin prefix",
            ),
            (
                HeaderFault::MissingPrefix(ControlLine::Part),
                "invalid header field `=ypart`: missing =ypart prefix",
            ),
            (
                HeaderFault::TrailingLine,
                "invalid header field `=yend`: unexpected trailing line after yEnc body",
            ),
            (
                HeaderFault::DataAfterTrailer,
                "invalid header field `stream`: too much data after =yend trailer",
            ),
            (
                HeaderFault::DataBeforeTerminator,
                "invalid header field `=yend`: too much trailing data after the yEnc trailer",
            ),
        ] {
            assert_eq!(YencError::InvalidHeader(fault).to_string(), text);
        }
        assert_eq!(
            YencError::MissingField(ControlLine::Part).to_string(),
            "missing required header field `=ypart`"
        );

        let err = YencError::BufferTooSmall {
            needed: 1024,
            available: 512,
        };
        assert!(err.to_string().contains("1024"));
        assert!(err.to_string().contains("512"));
    }

    #[test]
    fn error_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<YencError>();
    }
}
