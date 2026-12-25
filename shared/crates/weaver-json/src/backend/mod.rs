// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The library that does the work, chosen by target for reading and for
//! writing apart. Every pair reads and writes the same, apart from what the
//! tests list, and fails with the same error. A [`Value`](crate::Value) is
//! the module's own type, so what one side read the other writes.

use std::io;

use serde::{Deserialize, Serialize};

use crate::{ErrorKind, JsonError};

#[cfg(any(test, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
mod portable_read;
#[cfg(any(
    test,
    not(any(
        all(target_arch = "aarch64", target_feature = "neon"),
        all(
            target_arch = "x86_64",
            target_feature = "avx2",
            target_feature = "pclmulqdq",
            target_feature = "sse2"
        )
    ))
))]
mod portable_write;
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
mod vector_read;
#[cfg(any(
    all(target_arch = "aarch64", any(test, target_feature = "neon")),
    all(
        target_arch = "x86_64",
        any(
            test,
            all(
                target_feature = "avx2",
                target_feature = "pclmulqdq",
                target_feature = "sse2"
            )
        )
    )
))]
mod vector_write;

/// `serde_json`.
#[cfg(any(
    test,
    not(any(
        all(target_arch = "aarch64", target_feature = "neon"),
        all(
            target_arch = "x86_64",
            target_feature = "avx2",
            target_feature = "pclmulqdq",
            target_feature = "sse2"
        )
    ))
))]
pub(crate) enum Portable {}

/// `sonic-rs`.
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
pub(crate) enum Vector {}

// What this target reads with. `Vector` does not build for 32-bit x86, and
// on 32-bit ARM its scalar path is not measured.
cfg_select! {
    any(target_arch = "x86_64", target_arch = "aarch64") => {
        pub(crate) type Reader = Vector;
    }
    _ => {
        pub(crate) type Reader = Portable;
    }
}

// What this target writes with: `Vector` only where `sonic-rs` compiles its
// vector code, for its scalar writer is slower than `Portable`.
cfg_select! {
    any(
        all(target_arch = "aarch64", target_feature = "neon"),
        all(
            target_arch = "x86_64",
            target_feature = "avx2",
            target_feature = "pclmulqdq",
            target_feature = "sse2"
        )
    ) => {
        pub(crate) type Writer = Vector;
    }
    _ => {
        pub(crate) type Writer = Portable;
    }
}

/// How output is laid out.
#[derive(Clone, Copy)]
pub(crate) enum Layout {
    Compact,
    /// Indented by two spaces.
    Pretty,
}

pub(crate) trait ReadJson {
    fn from_str<'a, T: Deserialize<'a>>(text: &'a str) -> Result<T, JsonError>;

    fn from_slice<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, JsonError>;
}

pub(crate) trait WriteJson {
    // Written straight onto the end of `out`. A failed write may leave part
    // of the text there.
    fn extend<T: Serialize + ?Sized>(
        out: &mut Vec<u8>,
        value: &T,
        layout: Layout,
    ) -> Result<(), JsonError>;

    // As `extend`, and a failed write leaves `out` as it was.
    fn append<T: Serialize + ?Sized>(
        out: &mut Vec<u8>,
        value: &T,
        layout: Layout,
    ) -> Result<(), JsonError> {
        let before = out.len();
        let written = Self::extend(out, value, layout);
        if written.is_err() {
            out.truncate(before);
        }
        written
    }

    fn to_vec<T: Serialize + ?Sized>(value: &T, layout: Layout) -> Result<Vec<u8>, JsonError> {
        let mut out = Vec::with_capacity(FIRST_BUFFER);
        Self::extend(&mut out, value, layout)?;
        Ok(out)
    }

    fn to_writer<W: io::Write, T: Serialize + ?Sized>(
        writer: W,
        value: &T,
        layout: Layout,
    ) -> Result<(), JsonError>;
}

// What a write into memory of its own starts with, enough for most small
// documents and the spare room `Vector` asks for. It grows as the text does.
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
