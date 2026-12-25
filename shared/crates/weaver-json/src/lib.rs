// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The one place Weaver reads and writes JSON.
//!
//! [`from_str`] and [`from_slice`] read into any `Deserialize` type,
//! [`to_vec`], [`to_string`], [`append`] and [`to_writer`] write any
//! `Serialize` type, and the `_pretty` forms write it indented for a person.
//! A document with no type of its own is a [`Value`]; its objects keep the
//! order their keys were added in, and [`json!`] builds one in place.
//!
//! What a type reads may nest [`MAX_DEPTH`] arrays and objects deep. What it
//! skips is stepped over without recursion and is not counted. The size of
//! the text is the caller's bound to set before it reads.
//!
//! No error holds or shows any of the text it came from.
//!
//! Memory: a read holds its result and one scratch buffer no longer than
//! the longest escaped string; a write starts with one KiB and grows with its
//! output, with room for two KiB more at most, and [`append`] grows the
//! caller's buffer the same way. Nothing is kept between calls or per thread.

mod backend;
mod depth;
mod error;
mod macros;
mod map;
mod number;
mod read;
#[cfg(test)]
mod tests;
mod value;
mod value_de;
mod value_ser;
mod write;

pub use error::{ErrorKind, JsonError};
pub use macros::ToJson;
pub use map::Map;
pub use number::Number;
pub use read::{MAX_DEPTH, from_slice, from_str};
pub use value::Value;
pub use value_de::from_value;
pub use value_ser::to_value;
pub use write::{
    append, to_string, to_string_pretty, to_vec, to_vec_pretty, to_writer, to_writer_pretty,
};
