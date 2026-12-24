// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use serde::Deserialize;
use sonic_rs::{Deserializer, Read};

use crate::JsonError;
use crate::depth::{Depth, Guarded};

/// How many arrays and objects may stand one inside another in what a type
/// reads.
pub const MAX_DEPTH: usize = 127;

/// Read one JSON value from text.
pub fn from_str<'a, T: Deserialize<'a>>(text: &'a str) -> Result<T, JsonError> {
    read(Deserializer::from_str(text))
}

/// Read one JSON value from bytes. A string the type reads must be UTF-8.
pub fn from_slice<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, JsonError> {
    read(Deserializer::from_slice(bytes))
}

fn read<'a, T: Deserialize<'a>>(mut parser: Deserializer<Read<'a>>) -> Result<T, JsonError> {
    let depth = Depth::new(MAX_DEPTH);
    T::deserialize(Guarded::new(&mut parser, &depth))
        .and_then(|value| parser.end().map(|()| value))
        .map_err(|error| JsonError::reading(&error, depth.exceeded()))
}
