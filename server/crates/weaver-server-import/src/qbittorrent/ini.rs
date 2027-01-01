// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The ini format Qt's settings class writes: `Section` plus `Group\Key` is
//! the key `Section/Group/Key`, values are escaped and may be a comma list.

use super::value::QtValue;
use crate::{ImportError, ImportPlan, MAX_KEYS, MAX_LINE_BYTES, SkipReason, text::check_name};

/// One setting, or a section line, that may run over several file lines.
struct Entry<'a> {
    line: usize,
    text: &'a str,
    /// Where the first `=` outside quotes is.
    equals: Option<usize>,
}

struct Entries<'a> {
    text: &'a str,
    at: usize,
    line: usize,
}

impl<'a> Entries<'a> {
    fn next(&mut self) -> Result<Option<Entry<'a>>, ImportError> {
        let bytes = self.text.as_bytes();
        // Blank lines and the blanks before an entry.
        while let Some(byte) = bytes.get(self.at) {
            match byte {
                b'\n' => self.line += 1,
                b' ' | b'\t' | b'\r' => {}
                b';' => {
                    while bytes.get(self.at).is_some_and(|byte| *byte != b'\n') {
                        self.at += 1;
                    }
                    continue;
                }
                _ => break,
            }
            self.at += 1;
        }
        if self.at == bytes.len() {
            return Ok(None);
        }
        let (start, line) = (self.at, self.line);
        let mut quoted = false;
        let mut equals = None;
        while let Some(byte) = bytes.get(self.at) {
            match byte {
                b'=' if !quoted && equals.is_none() => equals = Some(self.at - start),
                b'"' => quoted = !quoted,
                // An escaped character, or a line that goes on.
                b'\\' => {
                    self.at += 1;
                    if bytes.get(self.at) == Some(&b'\r') && bytes.get(self.at + 1) == Some(&b'\n')
                    {
                        self.at += 1;
                    }
                    if bytes.get(self.at) == Some(&b'\n') {
                        self.line += 1;
                    }
                }
                b'\n' | b';' if !quoted => break,
                b'\n' => self.line += 1,
                _ => {}
            }
            self.at += 1;
            if self.at - start > MAX_LINE_BYTES {
                return Err(ImportError::LineTooLong { line });
            }
        }
        // A backslash may be the last byte of the file.
        self.at = self.at.min(bytes.len());
        Ok(Some(Entry {
            line,
            text: self.text[start..self.at].trim_end_matches('\r'),
            equals,
        }))
    }
}

/// Every setting, in file order.
pub(super) fn read(
    text: &str,
    plan: &mut ImportPlan,
) -> Result<Vec<(String, QtValue)>, ImportError> {
    let mut entries = Entries {
        text,
        at: 0,
        line: 1,
    };
    let mut settings = Vec::new();
    let mut section = String::new();
    while let Some(entry) = entries.next()? {
        if let Some(name) = entry.text.strip_prefix('[') {
            let name = name.split_once(']').map_or(name, |(name, _)| name).trim();
            section = if name.eq_ignore_ascii_case("general") {
                String::new()
            } else if name.eq_ignore_ascii_case("%general") {
                "General/".to_owned()
            } else {
                format!("{}/", unescape_key(name))
            };
            check_name(&section, entry.line)?;
            continue;
        }
        let Some(equals) = entry.equals else {
            plan.skip(format!("line {}", entry.line), SkipReason::NotASetting);
            continue;
        };
        let key = format!("{section}{}", unescape_key(entry.text[..equals].trim_end()));
        check_name(&key, entry.line)?;
        if settings.len() == MAX_KEYS {
            return Err(ImportError::TooManyKeys);
        }
        settings.push((key, QtValue::read(&entry.text[equals + 1..])));
    }
    Ok(settings)
}

/// `\` separates groups, `%XX` and `%UXXXX` are characters.
fn unescape_key(text: &str) -> String {
    let mut key = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(next) = rest.chars().next() {
        rest = &rest[next.len_utf8()..];
        match next {
            '\\' => key.push('/'),
            '%' => {
                let (digits, length) = match rest.strip_prefix('U') {
                    Some(digits) => (digits, 4),
                    None => (rest, 2),
                };
                let escaped = digits
                    .get(..length)
                    .filter(|hex| hex.bytes().all(|byte| byte.is_ascii_hexdigit()))
                    .and_then(|hex| u32::from_str_radix(hex, 16).ok())
                    .and_then(char::from_u32);
                match escaped {
                    Some(escaped) => {
                        key.push(escaped);
                        rest = &digits[length..];
                    }
                    None => key.push('%'),
                }
            }
            other => key.push(other),
        }
    }
    key
}
