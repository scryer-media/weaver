// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A bounded bencode reader over borrowed bytes. [`decode`] checks a whole
//! value, its depth and its tokens included, before any of it is handed out;
//! the values it gives are slices of the input, so nothing is allocated here.

use crate::MAX_DEPTH;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fault {
    Malformed,
    TooDeep,
    TooManyTokens,
}

#[derive(Clone, Copy)]
pub(crate) enum Value<'a> {
    Int(i64),
    Bytes(&'a [u8]),
    List(List<'a>),
    Dict(Dict<'a>),
}

/// A checked list, from its `l` to its `e`.
#[derive(Clone, Copy)]
pub(crate) struct List<'a>(&'a [u8]);

/// A checked dictionary, from its `d` to its `e`.
#[derive(Clone, Copy)]
pub(crate) struct Dict<'a>(&'a [u8]);

pub(crate) struct Items<'a>(&'a [u8]);

pub(crate) struct Entries<'a>(Items<'a>);

/// The values under an empty name in a dictionary of dictionaries, at any
/// depth and in the order written. One pass, however deep.
pub(crate) struct Leaves<'a> {
    rest: &'a [u8],
    open: usize,
}

/// A name of the tree that is not empty holds no dictionary.
pub(crate) struct NotADictionary;

/// What an open container takes next.
#[derive(Clone, Copy)]
enum Expects {
    Item,
    KeyOrEnd,
    ValueOfKey,
}

/// The value `input` starts with. Bytes after it are left alone, as
/// libtorrent's `bdecode` leaves them.
pub(crate) fn decode(input: &[u8], max_tokens: usize) -> Result<Value<'_>, Fault> {
    let end = measure(input, max_tokens)?;
    let (value, _) = read(&input[..end])?;
    Ok(value)
}

/// The length of the value `input` starts with. Each list, dictionary,
/// integer and string is a token, and so is the `e` that ends a container.
fn measure(input: &[u8], max_tokens: usize) -> Result<usize, Fault> {
    let mut open = [Expects::Item; MAX_DEPTH];
    let mut depth = 0;
    let mut at = 0;
    let mut tokens = 0;
    loop {
        if tokens == max_tokens {
            return Err(Fault::TooManyTokens);
        }
        tokens += 1;
        let expects = match depth {
            0 => Expects::Item,
            _ => open[depth - 1],
        };
        match (*input.get(at).ok_or(Fault::Malformed)?, expects) {
            (b'0'..=b'9', _) => at = string(input, at)?.1,
            (b'e', Expects::Item | Expects::KeyOrEnd) if depth > 0 => {
                depth -= 1;
                at += 1;
            }
            (b'i', Expects::Item | Expects::ValueOfKey) => at = integer(input, at)?.1,
            (kind @ (b'l' | b'd'), Expects::Item | Expects::ValueOfKey) => {
                let slot = open.get_mut(depth).ok_or(Fault::TooDeep)?;
                *slot = if kind == b'l' {
                    Expects::Item
                } else {
                    Expects::KeyOrEnd
                };
                depth += 1;
                at += 1;
                continue;
            }
            _ => return Err(Fault::Malformed),
        }
        // A key or a whole value ended at `at`.
        if depth == 0 {
            return Ok(at);
        }
        open[depth - 1] = match open[depth - 1] {
            Expects::Item => Expects::Item,
            Expects::KeyOrEnd => Expects::ValueOfKey,
            Expects::ValueOfKey => Expects::KeyOrEnd,
        };
    }
}

/// The value `input` starts with and its length.
fn read(input: &[u8]) -> Result<(Value<'_>, usize), Fault> {
    match input.first().ok_or(Fault::Malformed)? {
        b'0'..=b'9' => string(input, 0).map(|(bytes, end)| (Value::Bytes(bytes), end)),
        b'i' => integer(input, 0).map(|(number, end)| (Value::Int(number), end)),
        b'l' => measure(input, usize::MAX).map(|end| (Value::List(List(&input[..end])), end)),
        b'd' => measure(input, usize::MAX).map(|end| (Value::Dict(Dict(&input[..end])), end)),
        _ => Err(Fault::Malformed),
    }
}

/// The string at `at` and where it ends. Its length is checked against what
/// is left of the input before the string is taken.
fn string(input: &[u8], at: usize) -> Result<(&[u8], usize), Fault> {
    let mut length = 0usize;
    let mut next = at;
    loop {
        match input.get(next) {
            Some(digit @ b'0'..=b'9') => {
                length = length
                    .checked_mul(10)
                    .and_then(|length| length.checked_add(usize::from(digit - b'0')))
                    .ok_or(Fault::Malformed)?;
                next += 1;
            }
            Some(b':') if next > at => break,
            _ => return Err(Fault::Malformed),
        }
    }
    let start = next + 1;
    let end = start.checked_add(length).ok_or(Fault::Malformed)?;
    let bytes = input.get(start..end).ok_or(Fault::Malformed)?;
    Ok((bytes, end))
}

/// The integer whose `i` is at `at` and where it ends. One that does not fit
/// an `i64` is malformed, as libtorrent's `bdecode` has it.
fn integer(input: &[u8], at: usize) -> Result<(i64, usize), Fault> {
    let start = at + 1;
    // The longest is `i64::MIN`, twenty characters, and its `e`.
    let window = &input[start..input.len().min(start + 21)];
    let length = window
        .iter()
        .position(|&byte| byte == b'e')
        .ok_or(Fault::Malformed)?;
    let digits = &window[..length];
    if digits.first() == Some(&b'+') {
        return Err(Fault::Malformed);
    }
    let number = std::str::from_utf8(digits)
        .ok()
        .and_then(|digits| digits.parse().ok())
        .ok_or(Fault::Malformed)?;
    Ok((number, start + length + 1))
}

impl<'a> Value<'a> {
    pub(crate) fn int(self) -> Option<i64> {
        match self {
            Self::Int(number) => Some(number),
            Self::Bytes(_) | Self::List(_) | Self::Dict(_) => None,
        }
    }

    pub(crate) fn bytes(self) -> Option<&'a [u8]> {
        match self {
            Self::Bytes(bytes) => Some(bytes),
            Self::Int(_) | Self::List(_) | Self::Dict(_) => None,
        }
    }

    pub(crate) fn list(self) -> Option<List<'a>> {
        match self {
            Self::List(list) => Some(list),
            Self::Int(_) | Self::Bytes(_) | Self::Dict(_) => None,
        }
    }

    pub(crate) fn dict(self) -> Option<Dict<'a>> {
        match self {
            Self::Dict(dict) => Some(dict),
            Self::Int(_) | Self::Bytes(_) | Self::List(_) => None,
        }
    }
}

impl<'a> List<'a> {
    pub(crate) fn iter(self) -> Items<'a> {
        Items(&self.0[1..self.0.len() - 1])
    }
}

impl<'a> Dict<'a> {
    /// The dictionary exactly as written, which is what an info-hash covers.
    pub(crate) fn raw(self) -> &'a [u8] {
        self.0
    }

    pub(crate) fn entries(self) -> Entries<'a> {
        Entries(Items(&self.0[1..self.0.len() - 1]))
    }

    pub(crate) fn leaves(self) -> Leaves<'a> {
        Leaves {
            rest: &self.0[1..],
            open: 1,
        }
    }

    /// Where in [`raw`](Self::raw) a `name` it lacks goes: before the first
    /// name that sorts after it.
    pub(crate) fn place_of(self, name: &[u8]) -> usize {
        let end = self.0.len() - 1;
        let mut entries = self.entries();
        loop {
            let left = entries.0.0.len();
            match entries.next() {
                Some((key, _)) if key > name => return end - left,
                Some(_) => {}
                None => return end,
            }
        }
    }

    /// The value of the first `name`, as `dict_find` takes the first
    /// (libtorrent src/bdecode.cpp:591).
    pub(crate) fn get(self, name: &[u8]) -> Option<Value<'a>> {
        self.entries()
            .find_map(|(key, value)| (key == name).then_some(value))
    }
}

// The bytes under these iterators were checked whole by `decode`, so a read
// fails only at their end.
impl<'a> Iterator for Items<'a> {
    type Item = Value<'a>;

    fn next(&mut self) -> Option<Value<'a>> {
        let (value, end) = read(self.0).ok()?;
        self.0 = &self.0[end..];
        Some(value)
    }
}

impl<'a> Iterator for Entries<'a> {
    type Item = (&'a [u8], Value<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        let (name, end) = string(self.0.0, 0).ok()?;
        self.0.0 = &self.0.0[end..];
        Some((name, self.0.next()?))
    }
}

impl<'a> Iterator for Leaves<'a> {
    type Item = Result<Value<'a>, NotADictionary>;

    fn next(&mut self) -> Option<Self::Item> {
        while self.open > 0 {
            if let Some(rest) = self.rest.strip_prefix(b"e") {
                self.rest = rest;
                self.open -= 1;
                continue;
            }
            let (name, end) = string(self.rest, 0).ok()?;
            self.rest = &self.rest[end..];
            if name.is_empty() {
                let (value, end) = read(self.rest).ok()?;
                self.rest = &self.rest[end..];
                return Some(Ok(value));
            }
            let Some(rest) = self.rest.strip_prefix(b"d") else {
                self.open = 0;
                return Some(Err(NotADictionary));
            };
            self.rest = rest;
            self.open += 1;
        }
        None
    }
}
