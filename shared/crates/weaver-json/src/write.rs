// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;

use serde::Serialize;

use crate::backend::{Layout, WriteJson, Writer};
use crate::{ErrorKind, JsonError};

/// Write `value` as compact JSON bytes.
pub fn to_vec<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, JsonError> {
    Writer::to_vec(value, Layout::Compact)
}

/// Write `value` as compact JSON text.
pub fn to_string<T: Serialize + ?Sized>(value: &T) -> Result<String, JsonError> {
    text(to_vec(value)?)
}

/// Write `value` as compact JSON onto the end of `out`. When it fails, `out`
/// holds what it held before.
pub fn append<T: Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) -> Result<(), JsonError> {
    Writer::append(out, value, Layout::Compact)
}

/// Write `value` as compact JSON into `writer`, which is not flushed. Each
/// token is one or more writes, so an unbuffered writer wants a `BufWriter`.
/// Into a `Vec`, [`append`] is quicker.
pub fn to_writer<W: io::Write, T: Serialize + ?Sized>(
    writer: W,
    value: &T,
) -> Result<(), JsonError> {
    Writer::to_writer(writer, value, Layout::Compact)
}

/// Write `value` as JSON bytes indented by two spaces.
pub fn to_vec_pretty<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, JsonError> {
    Writer::to_vec(value, Layout::Pretty)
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
    Writer::to_writer(writer, value, Layout::Pretty)
}

fn text(bytes: Vec<u8>) -> Result<String, JsonError> {
    String::from_utf8(bytes).map_err(|_| JsonError::new(ErrorKind::Unwritable))
}
