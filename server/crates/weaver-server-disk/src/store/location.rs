// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Where a file or folder is, without saying what kind of storage holds it.

use std::ffi::OsStr;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

// One file or folder a [`super::Disk`] is asked about. What it wraps is
// private, so only this module and the backend that serves it can tell one
// kind of location from another.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Location {
    kind: Kind,
}

// Matched with no catch-all, so a kind added later is met at every use.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Kind {
    Local(PathBuf),
}

impl Location {
    // A path on this machine's own filesystems.
    pub fn local(path: impl Into<PathBuf>) -> Self {
        Self {
            kind: Kind::Local(path.into()),
        }
    }

    // `name` in this folder.
    pub fn join(&self, name: impl AsRef<Path>) -> Self {
        match &self.kind {
            Kind::Local(path) => Self::local(path.join(name)),
        }
    }

    // The folder this lies in; none for a root.
    pub fn parent(&self) -> Option<Self> {
        match &self.kind {
            Kind::Local(path) => path.parent().map(Self::local),
        }
    }

    // The last part of the name; none for a root.
    pub fn file_name(&self) -> Option<&OsStr> {
        match &self.kind {
            Kind::Local(path) => path.file_name(),
        }
    }

    // Whether this is `folder` or lies somewhere below it, by name alone.
    pub fn lies_in(&self, folder: &Self) -> bool {
        match (&self.kind, &folder.kind) {
            (Kind::Local(path), Kind::Local(folder)) => path.starts_with(folder),
        }
    }

    // The path on this machine, where there is one: for code that still
    // works by path.
    pub fn local_path(&self) -> Option<&Path> {
        match &self.kind {
            Kind::Local(path) => Some(path),
        }
    }

    // [`Self::local_path`] for code that cannot go on without one.
    pub fn on_this_machine(&self) -> io::Result<&Path> {
        self.local_path()
            .ok_or_else(|| io::ErrorKind::Unsupported.into())
    }

    // [`Self::on_this_machine`], the path itself.
    pub fn into_local(self) -> io::Result<PathBuf> {
        match self.kind {
            Kind::Local(path) => Ok(path),
        }
    }
}

// The location as an operator reads it.
impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            Kind::Local(path) => path.display().fmt(f),
        }
    }
}
