// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;

use serde::{Deserialize, Serialize};
use serde_json::de::{Read, SliceRead, StrRead};
use serde_json::error::Category;
use serde_json::{Deserializer, Serializer};

use super::{Backend, FIRST_BUFFER, Kept, Layout};
use crate::depth::{Depth, Guarded};
use crate::{ErrorKind, JsonError, MAX_DEPTH};

/// `serde_json`.
pub(crate) enum Portable {}

impl Backend for Portable {
    fn from_str<'a, T: Deserialize<'a>>(text: &'a str) -> Result<T, JsonError> {
        read(StrRead::new(text))
    }

    fn from_slice<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, JsonError> {
        read(SliceRead::new(bytes))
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
        let written = write(&mut kept, value, layout);
        kept.finish(written)
    }
}

fn read<'a, T: Deserialize<'a>>(text: impl Read<'a>) -> Result<T, JsonError> {
    let depth = Depth::new(MAX_DEPTH);
    let mut parser = Deserializer::new(text);
    // Its own bound is refused as broken text. `Guarded` keeps the same one
    // and says which it was.
    parser.disable_recursion_limit();
    T::deserialize(Guarded::new(&mut parser, &depth))
        .and_then(|value| parser.end().map(|()| value))
        .map_err(|error| {
            let kind = match error.classify() {
                _ if depth.exceeded() => ErrorKind::TooDeep,
                Category::Eof => ErrorKind::UnexpectedEnd,
                Category::Data => ErrorKind::Shape,
                Category::Io => ErrorKind::Io,
                Category::Syntax => ErrorKind::Syntax,
            };
            JsonError::reading(kind, error.line(), error.column())
        })
}

fn write<W: io::Write, T: Serialize + ?Sized>(
    writer: W,
    value: &T,
    layout: Layout,
) -> serde_json::Result<()> {
    match layout {
        Layout::Compact => value.serialize(&mut Serializer::new(writer)),
        Layout::Pretty => value.serialize(&mut Serializer::pretty(writer)),
    }
}
