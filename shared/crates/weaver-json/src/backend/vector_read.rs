// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use serde::Deserialize;
use sonic_rs::error::Category;
use sonic_rs::{Deserializer, Read};

use super::{ReadJson, Vector};
use crate::depth::{Depth, Guarded};
use crate::{ErrorKind, JsonError, MAX_DEPTH};

impl ReadJson for Vector {
    fn from_str<'a, T: Deserialize<'a>>(text: &'a str) -> Result<T, JsonError> {
        read(Deserializer::from_str(text))
    }

    fn from_slice<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, JsonError> {
        read(Deserializer::from_slice(bytes))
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
