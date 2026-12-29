// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Rewrites a style sheet as it streams, so that what it loads is loaded
// through Weaver.

use super::address::{Address, Use};

// The longest address held to be rewritten, and the longest run of blanks
// before one.
const MAX_HELD: usize = 16 * 1024;

// What is being passed on as it comes, until its end is seen.
#[derive(Clone, Copy)]
enum Within {
    Sheet,
    Comment,
    Text(u8),
    // An address that carries what it names, up to its end.
    Data(Option<u8>),
}

// An address longer than one is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TooLong;

pub(super) struct Style {
    within: Within,
    // The last byte passed on, which tells `url(` from the end of a name.
    last: u8,
    held: Vec<u8>,
}

// What was made of the start of what is held.
enum Step {
    // So many bytes are used up.
    Used(usize),
    // More has to come first.
    More,
}

impl Style {
    pub(super) fn new() -> Self {
        Self {
            within: Within::Sheet,
            last: b' ',
            held: Vec::new(),
        }
    }

    // The whole of `sheet`, or nothing of it where it cannot be read.
    pub(super) fn whole(address: &Address, sheet: &str) -> String {
        let mut style = Self::new();
        let mut out = Vec::with_capacity(sheet.len());
        let done = style.push(address, sheet.as_bytes(), true, &mut out);
        match done {
            Ok(()) => String::from_utf8_lossy(&out).into_owned(),
            Err(TooLong) => String::new(),
        }
    }

    pub(super) fn push(
        &mut self,
        address: &Address,
        chunk: &[u8],
        last: bool,
        out: &mut Vec<u8>,
    ) -> Result<(), TooLong> {
        let mut held = std::mem::take(&mut self.held);
        held.extend_from_slice(chunk);
        let mut rest = held.as_slice();
        while !rest.is_empty() {
            match self.step(address, rest, last, out) {
                Step::Used(bytes) => {
                    rest = rest.get(bytes.max(1)..).unwrap_or_default();
                }
                Step::More if rest.len() > MAX_HELD => return Err(TooLong),
                Step::More => break,
            }
        }
        self.held = rest.to_vec();
        Ok(())
    }

    fn pass(&mut self, bytes: &[u8], out: &mut Vec<u8>) -> Step {
        out.extend_from_slice(bytes);
        if let Some(last) = bytes.last() {
            self.last = *last;
        }
        Step::Used(bytes.len())
    }

    fn step(&mut self, address: &Address, rest: &[u8], last: bool, out: &mut Vec<u8>) -> Step {
        match self.within {
            Within::Sheet => self.sheet(address, rest, last, out),
            Within::Comment => {
                if let Some(end) = find(rest, b"*/") {
                    self.within = Within::Sheet;
                    return self.pass(head(rest, end + 2), out);
                }
                // The end may be split between this and what comes.
                match rest {
                    b"*" if !last => Step::More,
                    [inside @ .., b'*'] if !inside.is_empty() && !last => self.pass(inside, out),
                    _ => self.pass(rest, out),
                }
            }
            Within::Text(quote) => self.until(rest, last, out, |byte| byte == quote),
            Within::Data(Some(quote)) => self.until(rest, last, out, |byte| byte == quote),
            Within::Data(None) => self.until(rest, last, out, |byte| byte == b')'),
        }
    }

    // Pass on what comes before an unescaped `ends`, and that with it.
    fn until(
        &mut self,
        rest: &[u8],
        last: bool,
        out: &mut Vec<u8>,
        ends: impl Fn(u8) -> bool,
    ) -> Step {
        let stop = rest.iter().position(|byte| *byte == b'\\' || ends(*byte));
        match stop {
            None => self.pass(rest, out),
            Some(at) if rest.get(at) == Some(&b'\\') => {
                if at > 0 {
                    self.pass(head(rest, at), out)
                } else if rest.len() < 2 && !last {
                    Step::More
                } else {
                    self.pass(head(rest, 2), out)
                }
            }
            Some(at) => {
                self.within = Within::Sheet;
                self.pass(head(rest, at + 1), out)
            }
        }
    }

    fn sheet(&mut self, address: &Address, rest: &[u8], last: bool, out: &mut Vec<u8>) -> Step {
        let marks = |byte: &u8| matches!(byte, b'/' | b'"' | b'\'' | b'\\' | b'u' | b'U' | b'@');
        match rest.iter().position(marks) {
            None => return self.pass(rest, out),
            Some(0) => {}
            Some(at) => return self.pass(head(rest, at), out),
        }
        match rest {
            [b'/' | b'\\'] if !last => Step::More,
            [b'/', b'*', ..] => {
                self.within = Within::Comment;
                self.pass(head(rest, 2), out)
            }
            [b'\\', ..] => self.pass(head(rest, 2), out),
            [quote @ (b'"' | b'\''), ..] => {
                self.within = Within::Text(*quote);
                self.pass(head(rest, 1), out)
            }
            [b'u' | b'U', ..] if !in_name(self.last) => match starts(rest, b"url(", last) {
                Some(true) => self.address(address, rest, last, out),
                Some(false) => self.pass(head(rest, 1), out),
                None => Step::More,
            },
            [b'@', ..] => match starts(rest, b"@import", last) {
                Some(true) => self.import(address, rest, last, out),
                Some(false) => self.pass(head(rest, 1), out),
                None => Step::More,
            },
            _ => self.pass(head(rest, 1), out),
        }
    }

    // `url(…)`, from its start.
    fn address(&mut self, address: &Address, rest: &[u8], last: bool, out: &mut Vec<u8>) -> Step {
        let Some(at) = after_blanks(rest, 4) else {
            return if last {
                self.pass(rest, out)
            } else {
                Step::More
            };
        };
        let quote = rest
            .get(at)
            .copied()
            .filter(|byte| matches!(byte, b'"' | b'\''));
        let start = at + usize::from(quote.is_some());
        let inside = rest.get(start..).unwrap_or_default();
        match starts(inside, b"data:", last) {
            Some(true) => {
                self.within = Within::Data(quote);
                return self.pass(head(rest, start + 5), out);
            }
            Some(false) => {}
            None => return Step::More,
        }
        let Some(length) = length(inside, quote.unwrap_or(b')'), last) else {
            return Step::More;
        };
        // Past the closing quote and bracket, or all there is.
        let used = match quote {
            None => start + length + 1,
            Some(_) => match after_blanks(rest, start + length + 1) {
                Some(end) if rest.get(end) == Some(&b')') => end + 1,
                Some(end) => end,
                None if last => rest.len(),
                None => return Step::More,
            },
        };
        let mapped = mapped(address, head(inside, length));
        self.pass(format!("url(\"{mapped}\")").as_bytes(), out);
        Step::Used(used.min(rest.len()))
    }

    // `@import` and a text, from its start. One of a `url(…)` is that's.
    fn import(&mut self, address: &Address, rest: &[u8], last: bool, out: &mut Vec<u8>) -> Step {
        let Some(at) = after_blanks(rest, 7) else {
            return if last {
                self.pass(rest, out)
            } else {
                Step::More
            };
        };
        let Some(quote @ (b'"' | b'\'')) = rest.get(at).copied() else {
            return self.pass(head(rest, at), out);
        };
        let inside = rest.get(at + 1..).unwrap_or_default();
        let Some(length) = length(inside, quote, last) else {
            return Step::More;
        };
        let mapped = mapped(address, head(inside, length));
        self.pass(format!("@import \"{mapped}\"").as_bytes(), out);
        Step::Used((at + length + 2).min(rest.len()))
    }
}

fn head(bytes: &[u8], length: usize) -> &[u8] {
    bytes.get(..length).unwrap_or(bytes)
}

fn find(bytes: &[u8], what: &[u8]) -> Option<usize> {
    bytes.windows(what.len()).position(|part| part == what)
}

fn in_name(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_') || !byte.is_ascii()
}

// Whether `bytes` start with `what`, in either case. None where more of them
// has to come to tell.
fn starts(bytes: &[u8], what: &[u8], last: bool) -> Option<bool> {
    let given = head(bytes, what.len());
    if !given.eq_ignore_ascii_case(head(what, given.len())) {
        return Some(false);
    }
    if given.len() < what.len() && !last {
        return None;
    }
    Some(given.len() == what.len())
}

// Where the first byte that is no blank is, from `at` on.
fn after_blanks(bytes: &[u8], at: usize) -> Option<usize> {
    let blanks = bytes
        .get(at..)?
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())?;
    Some(at + blanks)
}

// How much comes before an unescaped `end`. A sheet that ends first closes it.
fn length(bytes: &[u8], end: u8, last: bool) -> Option<usize> {
    let mut escaped = false;
    for (at, byte) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
        } else if *byte == b'\\' {
            escaped = true;
        } else if *byte == end {
            return Some(at);
        }
    }
    last.then_some(bytes.len())
}

// Where `given`, as a sheet writes it, is found, as a sheet's text holds it.
fn mapped(address: &Address, given: &[u8]) -> String {
    let given = unescaped(&String::from_utf8_lossy(given));
    match address.map(&given, Use::Load) {
        Some(mapped) => mapped,
        // On the page itself, or carried in it: no quote or escape is kept.
        None => given
            .chars()
            .filter(|c| !c.is_ascii_control() && !matches!(c, '"' | '\\'))
            .collect(),
    }
}

// A backslash and up to six hexadecimal digits are a character, and one
// before any other is that one.
fn unescaped(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text.chars().peekable();
    while let Some(c) = rest.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        let mut code = 0;
        let mut digits = 0;
        while digits < 6
            && let Some(digit) = rest.peek().and_then(|c| c.to_digit(16))
        {
            code = code * 16 + digit;
            digits += 1;
            rest.next();
        }
        if digits == 0 {
            out.extend(rest.next().filter(|c| *c != '\n'));
        } else {
            out.push(char::from_u32(code).unwrap_or(char::REPLACEMENT_CHARACTER));
            rest.next_if(char::is_ascii_whitespace);
        }
    }
    out
}
