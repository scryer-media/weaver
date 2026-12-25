// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;

use serde::Serialize;
use sonic_rs::Serializer;
use sonic_rs::format::{CompactFormatter, Formatter, PrettyFormatter};
use sonic_rs::writer::{BufferedWriter, WriteExt};

use super::{Kept, Layout, Vector, WriteJson};
use crate::{ErrorKind, JsonError};

// What a write into memory of its own starts with, enough for most small
// documents and the spare room the library asks for. It grows as the text
// does.
const FIRST_BUFFER: usize = 1024;

impl WriteJson for Vector {
    fn extend<T: Serialize + ?Sized>(
        out: &mut Vec<u8>,
        value: &T,
        layout: Layout,
    ) -> Result<(), JsonError> {
        write(out, value, layout).map_err(|_| JsonError::new(ErrorKind::Unwritable))
    }

    fn to_vec<T: Serialize + ?Sized>(value: &T, layout: Layout) -> Result<Vec<u8>, JsonError> {
        let mut out = Vec::with_capacity(FIRST_BUFFER);
        Self::extend(&mut out, value, layout)?;
        Ok(out)
    }

    fn to_string<T: Serialize + ?Sized>(value: &T, layout: Layout) -> Result<String, JsonError> {
        String::from_utf8(Self::to_vec(value, layout)?)
            .map_err(|_| JsonError::new(ErrorKind::Unwritable))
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

// The library's own writer first makes room for every byte it is handed to be
// an escape, so it gets text no longer than a piece at a time.
const SHORT: usize = 64;
const PIECE: usize = 256;

// Text with nothing to escape goes out as it stands, in one write.
#[inline]
fn write_escaped<W: ?Sized + WriteExt>(writer: &mut W, text: &str, quoted: bool) -> io::Result<()> {
    if text.len() <= SHORT {
        return CompactFormatter.write_string_fast(writer, text, quoted);
    }
    if quoted {
        writer.write_all(b"\"")?;
    }
    if is_clean(text.as_bytes()) {
        writer.write_all(text.as_bytes())?;
    } else {
        write_pieces(writer, text)?;
    }
    if quoted {
        writer.write_all(b"\"")?;
    }
    Ok(())
}

#[inline(never)]
fn write_pieces<W: ?Sized + WriteExt>(writer: &mut W, mut text: &str) -> io::Result<()> {
    while !text.is_empty() {
        let (piece, rest) = text
            .split_at_checked(text.floor_char_boundary(PIECE))
            .unwrap_or((text, ""));
        CompactFormatter.write_string_fast(writer, piece, false)?;
        text = rest;
    }
    Ok(())
}

// Whether nothing in `bytes` needs an escape. The last block overlaps what
// was looked at before it.
#[inline]
fn is_clean(bytes: &[u8]) -> bool {
    const BLOCK: usize = 32;
    let clean = |block: &[u8]| {
        !block.iter().fold(false, |found, &byte| {
            found | (byte < 0x20) | (byte == b'"') | (byte == b'\\')
        })
    };
    let (blocks, _) = bytes.as_chunks::<BLOCK>();
    match bytes.last_chunk::<BLOCK>() {
        Some(last) => blocks.iter().all(|block| clean(block)) && clean(last),
        None => clean(bytes),
    }
}
