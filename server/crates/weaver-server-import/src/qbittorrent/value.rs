// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Values of Qt's settings files: escapes, comma lists and the `@Type(...)`
//! wrappers.

/// Deepest a stored map may nest in another. qBittorrent stores flat ones.
const MAX_DEPTH: usize = 4;

#[derive(Debug, Clone, PartialEq)]
pub(super) enum QtValue {
    Text(String),
    Bool(bool),
    Int(i64),
    Float(f64),
    /// Names and their values, in file order.
    Map(Vec<(String, QtValue)>),
    /// A time of day, in milliseconds since midnight.
    Time(u32),
    /// `@Invalid()`: the client reads it as not set.
    Unset,
    /// A list, bytes, or a type no imported setting uses.
    Other,
}

impl QtValue {
    /// The right-hand side of one entry.
    pub(super) fn read(text: &str) -> Self {
        let Some(units) = unescape(text) else {
            return Self::Other;
        };
        let text = String::from_utf16_lossy(&units);
        let Some(wrapped) = text.strip_prefix('@') else {
            return Self::Text(text);
        };
        if wrapped.starts_with('@') {
            return Self::Text(wrapped.to_owned());
        }
        if text == "@Invalid()" {
            return Self::Unset;
        }
        if let Some(inner) = wrapped
            .strip_prefix("String(")
            .and_then(|inner| inner.strip_suffix(')'))
        {
            return Self::Text(inner.to_owned());
        }
        const VARIANT: &str = "@Variant(";
        if text.starts_with(VARIANT) && text.ends_with(')') {
            // One byte per character.
            let bytes: Option<Vec<u8>> = units[VARIANT.len()..units.len() - 1]
                .iter()
                .map(|unit| u8::try_from(*unit).ok())
                .collect();
            return bytes
                .and_then(|bytes| Stream(&bytes).variant(0))
                .unwrap_or(Self::Other);
        }
        const UNUSED: [&str; 5] = ["ByteArray(", "DateTime(", "Size(", "Rect(", "Point("];
        if text.ends_with(')') && UNUSED.iter().any(|name| wrapped.starts_with(name)) {
            return Self::Other;
        }
        Self::Text(text)
    }

    pub(super) fn text(&self) -> Option<String> {
        match self {
            Self::Text(text) => Some(text.clone()),
            Self::Bool(value) => Some(value.to_string()),
            Self::Int(value) => Some(value.to_string()),
            Self::Float(value) => Some(value.to_string()),
            Self::Map(_) | Self::Time(_) | Self::Unset | Self::Other => None,
        }
    }

    pub(super) fn int(&self) -> Option<i64> {
        match self {
            Self::Text(text) => text.trim().parse().ok(),
            Self::Bool(value) => Some(i64::from(*value)),
            Self::Int(value) => Some(*value),
            Self::Float(_) | Self::Map(_) | Self::Time(_) | Self::Unset | Self::Other => None,
        }
    }

    pub(super) fn float(&self) -> Option<f64> {
        let value = match self {
            Self::Text(text) => text.trim().parse().ok()?,
            Self::Int(value) => *value as f64,
            Self::Float(value) => *value,
            Self::Bool(_) | Self::Map(_) | Self::Time(_) | Self::Unset | Self::Other => {
                return None;
            }
        };
        value.is_finite().then_some(value)
    }

    /// Qt takes any text but an empty one, `0` and `false` for true. Only the
    /// spellings the client writes are taken here.
    pub(super) fn bool(&self) -> Option<bool> {
        match self {
            Self::Text(text) => match text.to_ascii_lowercase().as_str() {
                "true" | "1" => Some(true),
                "false" | "0" | "" => Some(false),
                _ => None,
            },
            Self::Bool(value) => Some(*value),
            Self::Int(value) => Some(*value != 0),
            Self::Float(_) | Self::Map(_) | Self::Time(_) | Self::Unset | Self::Other => None,
        }
    }

    pub(super) fn map(&self) -> Option<&[(String, QtValue)]> {
        match self {
            Self::Map(entries) => Some(entries),
            Self::Text(_)
            | Self::Bool(_)
            | Self::Int(_)
            | Self::Float(_)
            | Self::Time(_)
            | Self::Unset
            | Self::Other => None,
        }
    }

    /// Milliseconds since midnight.
    pub(super) fn time(&self) -> Option<u32> {
        match self {
            Self::Time(time) => Some(*time),
            Self::Text(_)
            | Self::Bool(_)
            | Self::Int(_)
            | Self::Float(_)
            | Self::Map(_)
            | Self::Unset
            | Self::Other => None,
        }
    }
}

/// Undoes the escapes and quotes. `None` for a list.
fn unescape(text: &str) -> Option<Vec<u16>> {
    let mut units: Vec<u16> = Vec::with_capacity(text.len());
    let mut quoted = false;
    // Blanks at the end count when any part of the value was quoted.
    let mut was_quoted = false;
    let mut rest = text.trim_start_matches([' ', '\t']);
    while let Some(next) = rest.chars().next() {
        rest = &rest[next.len_utf8()..];
        match next {
            '\\' => {
                let Some(escaped) = rest.chars().next() else {
                    break;
                };
                rest = &rest[escaped.len_utf8()..];
                let unit = match escaped {
                    'a' => 0x07,
                    'b' => 0x08,
                    'f' => 0x0c,
                    'n' => 0x0a,
                    'r' => 0x0d,
                    't' => 0x09,
                    'v' => 0x0b,
                    '"' | '?' | '\'' | '\\' => escaped as u16,
                    'x' => match digits(&mut rest, 16) {
                        Some(unit) => unit,
                        None => continue,
                    },
                    '0'..='7' => {
                        rest = &text[text.len() - rest.len() - 1..];
                        match digits(&mut rest, 8) {
                            Some(unit) => unit,
                            None => continue,
                        }
                    }
                    '\r' => {
                        rest = rest.strip_prefix('\n').unwrap_or(rest);
                        continue;
                    }
                    // A line that goes on, or an escape Qt does not know.
                    _ => continue,
                };
                units.push(unit);
            }
            '"' => {
                quoted = !quoted;
                was_quoted = true;
                if !quoted {
                    rest = rest.trim_start_matches([' ', '\t']);
                }
            }
            ',' if !quoted => return None,
            other => units.extend_from_slice(other.encode_utf16(&mut [0; 2])),
        }
    }
    if !was_quoted {
        while matches!(units.last(), Some(0x20 | 0x09 | 0x0d)) {
            units.pop();
        }
    }
    Some(units)
}

/// Takes every digit there is, as Qt does; its writer escapes a digit that
/// follows on its own.
fn digits(rest: &mut &str, radix: u32) -> Option<u16> {
    let end = rest
        .find(|c: char| !c.is_digit(radix))
        .unwrap_or(rest.len());
    let (taken, after) = rest.split_at(end);
    *rest = after;
    if taken.is_empty() {
        return None;
    }
    let unit = taken
        .chars()
        .filter_map(|c| c.to_digit(radix))
        .fold(0u32, |value, digit| (value * radix + digit) & 0xffff);
    u16::try_from(unit).ok()
}

/// Qt's binary stream, in the version its settings files are written in:
/// big-endian, a type number, then the value.
struct Stream<'a>(&'a [u8]);

impl Stream<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (taken, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*taken)
    }

    fn count(&mut self) -> Option<u32> {
        self.take().map(u32::from_be_bytes)
    }

    fn string(&mut self) -> Option<String> {
        let length = self.count()?;
        // The length of a text that is not there.
        if length == u32::MAX {
            return Some(String::new());
        }
        let (taken, rest) = self.0.split_at_checked(usize::try_from(length).ok()?)?;
        self.0 = rest;
        let units: Vec<u16> = taken
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&pair| u16::from_be_bytes(pair))
            .collect();
        String::from_utf16(&units).ok()
    }

    fn variant(&mut self, depth: usize) -> Option<QtValue> {
        match self.count()? {
            0 => Some(QtValue::Unset),
            1 => self.take::<1>().map(|[byte]| QtValue::Bool(byte != 0)),
            2 => self
                .take()
                .map(|bytes| QtValue::Int(i32::from_be_bytes(bytes).into())),
            3 => self.count().map(|value| QtValue::Int(value.into())),
            4 => self
                .take()
                .map(|bytes| QtValue::Int(i64::from_be_bytes(bytes))),
            5 => self
                .take()
                .and_then(|bytes| i64::try_from(u64::from_be_bytes(bytes)).ok())
                .map(QtValue::Int),
            6 => self
                .take()
                .map(|bytes| QtValue::Float(f64::from_be_bytes(bytes))),
            // A single float, under its old and its current number.
            135 | 38 => self
                .take()
                .map(|bytes| QtValue::Float(f32::from_be_bytes(bytes).into())),
            10 => self.string().map(QtValue::Text),
            15 => self.count().map(QtValue::Time),
            // A sorted map and a hash.
            8 | 28 if depth < MAX_DEPTH => {
                let count = self.count()?;
                let mut entries = Vec::new();
                for _ in 0..count {
                    let name = self.string()?;
                    entries.push((name, self.variant(depth + 1)?));
                }
                Some(QtValue::Map(entries))
            }
            _ => None,
        }
    }
}
