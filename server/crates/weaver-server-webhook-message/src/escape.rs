// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Making a fact's value safe for the text it is inserted into.

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};

/// Everything but the characters a URL leaves bare in any part.
const URL_ESCAPED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// How the facts of one render are escaped. Template text never is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Escape {
    /// Inserted as it is.
    None,
    /// For the inside of a JSON string.
    Json,
    /// For a URL path segment or query value, and for a form's value.
    Url,
    /// For the text or a quoted attribute of an XML element.
    Xml,
}

impl Escape {
    /// `text`, escaped.
    pub fn text(self, text: &str) -> String {
        let mut escaped = String::with_capacity(text.len());
        for ch in text.chars() {
            let Ok(()) = self.char(ch, |piece| {
                escaped.push_str(piece);
                Ok::<_, std::convert::Infallible>(())
            });
        }
        escaped
    }

    /// Hands `emit` the escaped form of `ch`, in one or more pieces.
    pub(crate) fn char<E>(
        self,
        ch: char,
        mut emit: impl FnMut(&str) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut utf8 = [0; 4];
        match self {
            Escape::None => emit(ch.encode_utf8(&mut utf8)),
            Escape::Json => match ch {
                '"' => emit("\\\""),
                '\\' => emit("\\\\"),
                '\0'..='\u{1f}' => emit(&format!("\\u{:04x}", u32::from(ch))),
                _ => emit(ch.encode_utf8(&mut utf8)),
            },
            Escape::Xml => match ch {
                '&' => emit("&amp;"),
                '<' => emit("&lt;"),
                '>' => emit("&gt;"),
                '"' => emit("&quot;"),
                '\'' => emit("&apos;"),
                _ => emit(ch.encode_utf8(&mut utf8)),
            },
            Escape::Url => {
                utf8_percent_encode(ch.encode_utf8(&mut utf8), URL_ESCAPED).try_for_each(emit)
            }
        }
    }
}
