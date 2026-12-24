// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The library that does the work, by target. Both read and write the same,
//! apart from what the tests list, and fail with the same error.

use std::io;

use serde::{Deserialize, Serialize};

use crate::{ErrorKind, JsonError};

#[cfg(any(test, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
mod portable;
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
mod vector;

#[cfg(any(test, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
pub(crate) use portable::Portable;
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
pub(crate) use vector::Vector;

/// What this target reads and writes with. `Vector` does not build for
/// 32-bit x86, and on 32-bit ARM its scalar path is not measured.
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
pub(crate) type Chosen = Vector;
#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
pub(crate) type Chosen = Portable;

/// How output is laid out.
#[derive(Clone, Copy)]
pub(crate) enum Layout {
    Compact,
    /// Indented by two spaces.
    Pretty,
}

pub(crate) trait Backend {
    fn from_str<'a, T: Deserialize<'a>>(text: &'a str) -> Result<T, JsonError>;

    fn from_slice<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, JsonError>;

    fn to_vec<T: Serialize + ?Sized>(value: &T, layout: Layout) -> Result<Vec<u8>, JsonError>;

    fn to_writer<W: io::Write, T: Serialize + ?Sized>(
        writer: W,
        value: &T,
        layout: Layout,
    ) -> Result<(), JsonError>;
}

// What a write into memory starts with, enough for most small documents and
// the spare room `Vector` asks for. It grows as the text does.
const FIRST_BUFFER: usize = 1024;

// Keeps the writer's own error, which the serializer would hand back as text.
struct Kept<W> {
    writer: W,
    error: Option<io::Error>,
}

impl<W> Kept<W> {
    fn new(writer: W) -> Self {
        Self {
            writer,
            error: None,
        }
    }

    fn keep(&mut self, error: io::Error) -> io::Error {
        let kind = error.kind();
        self.error.get_or_insert(error);
        kind.into()
    }

    // What a write through this comes to.
    fn finish<E>(self, written: Result<(), E>) -> Result<(), JsonError> {
        match (written, self.error) {
            (Ok(()), _) => Ok(()),
            (Err(_), Some(error)) => Err(JsonError::io(error)),
            (Err(_), None) => Err(JsonError::new(ErrorKind::Unwritable)),
        }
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
