// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The headers an operator adds to a webhook.

use std::collections::HashSet;

use crate::signature::{ID_HEADER, SIGNATURE_HEADER, TIMESTAMP_HEADER};

/// The most headers one webhook carries.
pub const MAX_HEADERS: usize = 32;
/// The longest header name, in bytes.
pub const MAX_NAME_BYTES: usize = 128;
/// The longest header value, in bytes.
pub const MAX_VALUE_BYTES: usize = 8 * 1024;

/// The headers only the sender sets.
const SENDER_HEADERS: [&str; 9] = [
    "host",
    "content-length",
    "content-type",
    "transfer-encoding",
    "connection",
    "upgrade",
    ID_HEADER,
    TIMESTAMP_HEADER,
    SIGNATURE_HEADER,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HeaderError {
    #[error("the header has no name")]
    EmptyName,
    #[error("the header name is longer than {limit} bytes")]
    NameTooLong { limit: usize },
    #[error("the header name holds a line break")]
    NameLineBreak,
    #[error("the header name holds a character a header name cannot")]
    NameNotToken,
    #[error("this header is set by the sender")]
    SetBySender,
    #[error("the header value is longer than {limit} bytes")]
    ValueTooLong { limit: usize },
    #[error("the header value holds a line break")]
    ValueLineBreak,
    #[error("the header value holds a character other than visible ASCII, space and tab")]
    ValueNotVisibleAscii,
    #[error("the header is given twice")]
    Duplicate,
    #[error("there are more than {limit} headers")]
    TooMany { limit: usize },
}

/// The first header of a list that was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("header {index}: {error}")]
pub struct HeadersError {
    /// Its position, from 0.
    pub index: usize,
    #[source]
    pub error: HeaderError,
}

pub fn validate_header(name: &str, value: &str) -> Result<(), HeaderError> {
    if name.is_empty() {
        return Err(HeaderError::EmptyName);
    }
    if name.len() > MAX_NAME_BYTES {
        return Err(HeaderError::NameTooLong {
            limit: MAX_NAME_BYTES,
        });
    }
    if name.contains(['\r', '\n']) {
        return Err(HeaderError::NameLineBreak);
    }
    if !name.bytes().all(is_token_byte) {
        return Err(HeaderError::NameNotToken);
    }
    if SENDER_HEADERS
        .iter()
        .any(|header| header.eq_ignore_ascii_case(name))
    {
        return Err(HeaderError::SetBySender);
    }
    if value.len() > MAX_VALUE_BYTES {
        return Err(HeaderError::ValueTooLong {
            limit: MAX_VALUE_BYTES,
        });
    }
    if value.contains(['\r', '\n']) {
        return Err(HeaderError::ValueLineBreak);
    }
    if !value
        .bytes()
        .all(|byte| byte.is_ascii_graphic() || matches!(byte, b' ' | b'\t'))
    {
        return Err(HeaderError::ValueNotVisibleAscii);
    }
    Ok(())
}

/// Checks every header, and that no name is given twice in any case.
pub fn validate_headers<'h>(
    headers: impl IntoIterator<Item = (&'h str, &'h str)>,
) -> Result<(), HeadersError> {
    let mut seen = HashSet::new();
    for (index, (name, value)) in headers.into_iter().enumerate() {
        let refused = |error| HeadersError { index, error };
        if index == MAX_HEADERS {
            return Err(refused(HeaderError::TooMany { limit: MAX_HEADERS }));
        }
        validate_header(name, value).map_err(refused)?;
        if !seen.insert(name.to_ascii_lowercase()) {
            return Err(refused(HeaderError::Duplicate));
        }
    }
    Ok(())
}

/// Whether a byte may stand in an HTTP token.
fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}
