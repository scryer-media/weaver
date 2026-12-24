// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use serde::Deserialize;

use crate::JsonError;
use crate::backend::{ReadJson, Reader};

/// How many arrays and objects may stand one inside another in what a type
/// reads.
pub const MAX_DEPTH: usize = 127;

/// Read one JSON value from text.
pub fn from_str<'a, T: Deserialize<'a>>(text: &'a str) -> Result<T, JsonError> {
    Reader::from_str(text)
}

/// Read one JSON value from bytes. A string the type reads must be UTF-8.
pub fn from_slice<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, JsonError> {
    Reader::from_slice(bytes)
}
