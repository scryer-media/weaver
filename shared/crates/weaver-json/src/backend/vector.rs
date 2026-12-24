// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;

use serde::{Deserialize, Serialize};
use sonic_rs::error::Category;
use sonic_rs::format::{CompactFormatter, Formatter, PrettyFormatter};
use sonic_rs::writer::{BufferedWriter, WriteExt};
use sonic_rs::{Deserializer, Read, Serializer};

use super::{Backend, FIRST_BUFFER, Kept, Layout};
use crate::depth::{Depth, Guarded};
use crate::{ErrorKind, JsonError, MAX_DEPTH};

/// `sonic-rs`.
pub(crate) enum Vector {}

impl Backend for Vector {
    fn from_str<'a, T: Deserialize<'a>>(text: &'a str) -> Result<T, JsonError> {
        read(Deserializer::from_str(text))
    }

    fn from_slice<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, JsonError> {
        read(Deserializer::from_slice(bytes))
    }

    fn to_vec<T: Serialize + ?Sized>(value: &T, layout: Layout) -> Result<Vec<u8>, JsonError> {
        let mut out = Vec::with_capacity(FIRST_BUFFER);
        write(&mut out, value, layout).map_err(|_| JsonError::new(ErrorKind::Unwritable))?;
        Ok(out)
    }

    fn to_writer<W: io::Write, T: Serialize + ?Sized>(
        writer: W,
        value: &T,
        layout: Layout,
    ) -> Result<(), JsonError> {
        let mut kept = Kept::new(writer);
        let written = write(BufferedWriter::new(&mut kept), value, layout);
        kept.finish(written)
    }
}

fn read<'a, T: Deserialize<'a>>(mut parser: Deserializer<Read<'a>>) -> Result<T, JsonError> {
    let depth = Depth::new(MAX_DEPTH);
    T::deserialize(Guarded::new(&mut parser, &depth))
        .and_then(|value| parser.end().map(|()| value))
        .map_err(|error| {
            let kind = match error.classify() {
                _ if depth.exceeded() => ErrorKind::TooDeep,
                Category::Eof => ErrorKind::UnexpectedEnd,
                Category::TypeUnmatched | Category::NotFound => ErrorKind::Shape,
                Category::Io => ErrorKind::Io,
                _ => ErrorKind::Syntax,
            };
            JsonError::reading(kind, error.line(), error.column())
        })
}

fn write<W: WriteExt, T: Serialize + ?Sized>(
    writer: W,
    value: &T,
    layout: Layout,
) -> sonic_rs::Result<()> {
    match layout {
        Layout::Compact => value.serialize(&mut Serializer::with_formatter(writer, Compact)),
        Layout::Pretty => {
            value.serialize(&mut Serializer::with_formatter(writer, Pretty::default()))
        }
    }
}

#[derive(Clone, Copy)]
struct Compact;

impl Formatter for Compact {
    #[inline]
    fn write_string_fast<W: ?Sized + WriteExt>(
        &mut self,
        writer: &mut W,
        value: &str,
        quoted: bool,
    ) -> io::Result<()> {
        write_escaped(writer, value, quoted)
    }
}

#[derive(Clone, Default)]
struct Pretty(PrettyFormatter<'static>);

macro_rules! forward_layout {
    ($($method:ident($($first:ident)?)),* $(,)?) => {
        $(
            #[inline]
            fn $method<W: ?Sized + io::Write>(
                &mut self,
                writer: &mut W,
                $($first: bool,)?
            ) -> io::Result<()> {
                self.0.$method(writer, $($first)?)
            }
        )*
    };
}

impl Formatter for Pretty {
    #[inline]
    fn write_string_fast<W: ?Sized + WriteExt>(
        &mut self,
        writer: &mut W,
        value: &str,
        quoted: bool,
    ) -> io::Result<()> {
        write_escaped(writer, value, quoted)
    }

    forward_layout!(
        begin_array(),
        end_array(),
        begin_array_value(first),
        end_array_value(),
        begin_object(),
        end_object(),
        begin_object_key(first),
        begin_object_value(),
        end_object_value(),
    );
}

// The longest text handed to the library's own writer, which first makes room
// for every byte of it to be an escape: about two hundred bytes at most here.
const SHORT: usize = 32;

// Longer text goes out from where it stands, each run without an escape in one
// write, so no room is taken for escapes that are not there.
#[inline]
fn write_escaped<W: ?Sized + WriteExt>(writer: &mut W, text: &str, quoted: bool) -> io::Result<()> {
    let bytes = text.as_bytes();
    if bytes.len() <= SHORT {
        return CompactFormatter.write_string_fast(writer, text, quoted);
    }
    if quoted {
        writer.write_all(b"\"")?;
    }
    match first_escape(bytes) {
        None => writer.write_all(bytes)?,
        Some(at) => write_runs(writer, bytes, at)?,
    }
    if quoted {
        writer.write_all(b"\"")?;
    }
    Ok(())
}

// `bytes`, of which the first that needs an escape is at `at`.
#[inline(never)]
fn write_runs<W: ?Sized + io::Write>(
    writer: &mut W,
    mut bytes: &[u8],
    mut at: usize,
) -> io::Result<()> {
    loop {
        let (clean, escaped) = bytes.split_at(at);
        writer.write_all(clean)?;
        let Some((&byte, after)) = escaped.split_first() else {
            return Ok(());
        };
        write_escape(writer, byte)?;
        bytes = after;
        at = first_escape(bytes).unwrap_or(bytes.len());
    }
}

fn write_escape<W: ?Sized + io::Write>(writer: &mut W, byte: u8) -> io::Result<()> {
    let short: &[u8] = match byte {
        b'"' => b"\\\"",
        b'\\' => b"\\\\",
        b'\n' => b"\\n",
        b'\r' => b"\\r",
        b'\t' => b"\\t",
        0x08 => b"\\b",
        0x0c => b"\\f",
        _ => {
            let digit = |nibble: u8| nibble + if nibble < 10 { b'0' } else { b'a' - 10 };
            return writer.write_all(&[
                b'\\',
                b'u',
                b'0',
                b'0',
                digit(byte >> 4),
                digit(byte & 0x0f),
            ]);
        }
    };
    writer.write_all(short)
}

const fn needs_escape(byte: u8) -> bool {
    byte < 0x20 || byte == b'"' || byte == b'\\'
}

const BLOCK: usize = 32;
const WORD: usize = size_of::<u64>();

// Where the first byte that needs an escape stands: whole blocks while they
// are clean, then words. The last word overlaps what is known to be clean.
#[inline]
fn first_escape(bytes: &[u8]) -> Option<usize> {
    let Some(last) = bytes.last_chunk::<WORD>() else {
        return bytes.iter().position(|&byte| needs_escape(byte));
    };
    let mut rest = bytes;
    while let Some((block, after)) = rest.split_first_chunk::<BLOCK>() {
        if block
            .iter()
            .fold(false, |found, &b| found | needs_escape(b))
        {
            break;
        }
        rest = after;
    }
    while let Some((word, after)) = rest.split_first_chunk::<WORD>() {
        if let Some(at) = escape_in_word(*word) {
            return Some(bytes.len() - rest.len() + at);
        }
        rest = after;
    }
    escape_in_word(*last).map(|at| bytes.len() - WORD + at)
}

// Marks the high bit of each byte that needs an escape. A borrow can mark a
// byte after a real one, never before it, so the lowest mark is exact.
#[inline]
fn escape_in_word(word: [u8; WORD]) -> Option<usize> {
    const ONES: u64 = u64::from_ne_bytes([0x01; WORD]);
    const HIGH: u64 = u64::from_ne_bytes([0x80; WORD]);
    let word = u64::from_le_bytes(word);
    let below = |word: u64, bound: u64| word.wrapping_sub(ONES * bound) & !word;
    let marks = (below(word, 0x20)
        | below(word ^ (ONES * u64::from(b'"')), 1)
        | below(word ^ (ONES * u64::from(b'\\')), 1))
        & HIGH;
    (marks != 0).then(|| marks.trailing_zeros() as usize / 8)
}
