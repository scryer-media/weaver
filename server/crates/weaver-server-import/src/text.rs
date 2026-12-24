// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::{ImportError, MAX_INPUT_BYTES, MAX_LINE_BYTES, MAX_NAME_BYTES};

/// Applies the size bounds and decodes the file, without its byte order mark.
pub(crate) fn decode(bytes: &[u8]) -> Result<&str, ImportError> {
    let text = decode_unlined(bytes)?;
    for (index, line) in bytes.split(|byte| *byte == b'\n').enumerate() {
        if line.len() > MAX_LINE_BYTES {
            return Err(ImportError::LineTooLong { line: index + 1 });
        }
    }
    Ok(text)
}

/// The same without the line bound, for JSON, where a line means nothing.
pub(crate) fn decode_unlined(bytes: &[u8]) -> Result<&str, ImportError> {
    if bytes.len() > MAX_INPUT_BYTES {
        return Err(ImportError::TooLarge);
    }
    let text = std::str::from_utf8(bytes).map_err(|_| ImportError::NotUtf8)?;
    Ok(text.strip_prefix('\u{feff}').unwrap_or(text))
}

pub(crate) fn check_name(name: &str, line: usize) -> Result<(), ImportError> {
    if name.len() > MAX_NAME_BYTES {
        return Err(ImportError::NameTooLong { line });
    }
    Ok(())
}

/// The text, or `None` when there is none.
pub(crate) fn filled(value: &str) -> Option<String> {
    (!value.is_empty()).then(|| value.to_owned())
}
