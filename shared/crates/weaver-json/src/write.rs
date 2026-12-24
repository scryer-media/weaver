// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;

use serde::Serialize;
use sonic_rs::Serializer;
use sonic_rs::format::{CompactFormatter, Formatter, PrettyFormatter};
use sonic_rs::writer::{BufferedWriter, WriteExt};

use crate::{ErrorKind, JsonError};

/// Write `value` as compact JSON bytes.
pub fn to_vec<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, JsonError> {
    vec_with(value, Compact)
}

/// Write `value` as compact JSON text.
pub fn to_string<T: Serialize + ?Sized>(value: &T) -> Result<String, JsonError> {
    text(to_vec(value)?)
}

/// Write `value` as compact JSON into `writer`, which is not flushed. Each
/// token is one or more writes, so an unbuffered writer wants a `BufWriter`.
pub fn to_writer<W: io::Write, T: Serialize + ?Sized>(
    writer: W,
    value: &T,
) -> Result<(), JsonError> {
    writer_with(writer, value, Compact)
}

/// Write `value` as JSON bytes indented by two spaces.
pub fn to_vec_pretty<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, JsonError> {
    vec_with(value, Pretty::default())
}

/// Write `value` as JSON text indented by two spaces.
pub fn to_string_pretty<T: Serialize + ?Sized>(value: &T) -> Result<String, JsonError> {
    text(to_vec_pretty(value)?)
}

/// Write `value` as JSON indented by two spaces into `writer`, which is not
/// flushed.
pub fn to_writer_pretty<W: io::Write, T: Serialize + ?Sized>(
    writer: W,
    value: &T,
) -> Result<(), JsonError> {
    writer_with(writer, value, Pretty::default())
}

// What a write starts with. It grows as the text does.
const FIRST_BUFFER: usize = 256;

fn vec_with<T: Serialize + ?Sized, F: Formatter>(
    value: &T,
    formatter: F,
) -> Result<Vec<u8>, JsonError> {
    let mut out = Vec::with_capacity(FIRST_BUFFER);
    value
        .serialize(&mut Serializer::with_formatter(&mut out, formatter))
        .map_err(|_| JsonError::new(ErrorKind::Unwritable))?;
    Ok(out)
}

fn text(bytes: Vec<u8>) -> Result<String, JsonError> {
    String::from_utf8(bytes).map_err(|_| JsonError::new(ErrorKind::Unwritable))
}

fn writer_with<W: io::Write, T: Serialize + ?Sized, F: Formatter>(
    writer: W,
    value: &T,
    formatter: F,
) -> Result<(), JsonError> {
    let mut kept = Kept {
        writer,
        error: None,
    };
    let written = value.serialize(&mut Serializer::with_formatter(
        BufferedWriter::new(&mut kept),
        formatter,
    ));
    match (written, kept.error) {
        (Ok(()), _) => Ok(()),
        (Err(_), Some(error)) => Err(JsonError::io(error)),
        (Err(_), None) => Err(JsonError::new(ErrorKind::Unwritable)),
    }
}

// Keeps the writer's own error, which the serializer would hand back as text.
struct Kept<W> {
    writer: W,
    error: Option<io::Error>,
}

impl<W> Kept<W> {
    fn keep(&mut self, error: io::Error) -> io::Error {
        let kind = error.kind();
        self.error.get_or_insert(error);
        kind.into()
    }
}

impl<W: io::Write> io::Write for Kept<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match self.writer.write(bytes) {
            // The caller tries an interrupted write again.
            Err(error) if error.kind() == io::ErrorKind::Interrupted => Err(error),
            written => written.map_err(|error| self.keep(error)),
        }
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.writer
            .write_all(bytes)
            .map_err(|error| self.keep(error))
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush().map_err(|error| self.keep(error))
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
