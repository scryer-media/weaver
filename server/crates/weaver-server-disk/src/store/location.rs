// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Where a file or folder is, without saying what kind of storage holds it.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::ffi::OsStr;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

use super::shares::{self, LocationRefused, ShareKey, SharePath, SharePlace};

// One file or folder a [`super::Disk`] is asked about. What it wraps is
// private, so only this module and the backend that serves it can tell one
// kind of location from another.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Location {
    kind: Kind,
}

impl Clone for Location {
    fn clone(&self) -> Self {
        Self {
            kind: self.kind.clone(),
        }
    }

    // Into the room this one already has, where both are of one kind.
    fn clone_from(&mut self, other: &Self) {
        match (&mut self.kind, &other.kind) {
            (Kind::Local(path), Kind::Local(other)) => path.clone_from(other),
            (Kind::Share(on), Kind::Share(other)) => on.clone_from(other),
            (Kind::Local(_), Kind::Share(_)) | (Kind::Share(_), Kind::Local(_)) => {
                self.kind = other.kind.clone();
            }
        }
    }
}

// Matched with no catch-all, so a kind added later is met at every use.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Kind {
    Local(PathBuf),
    // Boxed, so a location is no larger than the path it is for most.
    Share(Box<OnShare>),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct OnShare {
    key: ShareKey,
    place: SharePlace,
}

// What storage a location is on. Two on the same one can be renamed and
// linked to each other as far as this can tell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Storage<'a> {
    Local,
    Share(&'a ShareKey),
}

// Paths on this machine in path order, then those on shares in the order of
// their text.
impl Ord for Location {
    fn cmp(&self, other: &Self) -> Ordering {
        match (&self.kind, &other.kind) {
            (Kind::Local(path), Kind::Local(other)) => path.cmp(other),
            (Kind::Local(_), Kind::Share(_)) => Ordering::Less,
            (Kind::Share(_), Kind::Local(_)) => Ordering::Greater,
            (Kind::Share(on), Kind::Share(other)) => {
                shares::order((&on.key, &on.place), (&other.key, &other.place))
            }
        }
    }
}

impl PartialOrd for Location {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Location {
    // A path on this machine's own filesystems.
    pub fn local(path: impl Into<PathBuf>) -> Self {
        Self {
            kind: Kind::Local(path.into()),
        }
    }

    // A path on a share of the network.
    pub fn share(key: ShareKey, path: SharePath) -> Self {
        Self::on(key, SharePlace::at(path))
    }

    // What `Display` writes, read back:
    // `/smb/<host>[:port]/<share>/<path...>` for a share, and any other text
    // is a path on this machine. Only here does such a text name a share.
    pub fn parse(text: &str) -> Result<Self, LocationRefused> {
        match shares::parse(text) {
            Some(named) => named.map(|(key, path)| Self::share(key, path)),
            None => Ok(Self::local(text)),
        }
    }

    // [`Self::parse`] of a text that was saved or set before: one that names
    // no share, whatever it begins with, is the path on this machine it
    // always was.
    pub fn from_text(text: &str) -> Self {
        Self::parse(text).unwrap_or_else(|_| Self::local(text))
    }

    // The text that reads back as this very location; none for a path on this
    // machine that is not valid Unicode, which its shown form only resembles.
    pub fn exact_text(&self) -> Option<String> {
        match &self.kind {
            Kind::Local(path) => path.to_str().map(str::to_owned),
            Kind::Share(_) => Some(self.to_string()),
        }
    }

    pub(super) fn storage(&self) -> Storage<'_> {
        match &self.kind {
            Kind::Local(_) => Storage::Local,
            Kind::Share(on) => Storage::Share(&on.key),
        }
    }

    // The share and the place on it, for the backend that serves shares.
    pub(super) fn on_share(&self) -> Option<(&ShareKey, &SharePlace)> {
        match &self.kind {
            Kind::Local(_) => None,
            Kind::Share(on) => Some((&on.key, &on.place)),
        }
    }

    // `name` in this folder. On a share a name the server cannot hold is
    // told by the first use of the place, not here.
    pub fn join(&self, name: impl AsRef<Path>) -> Self {
        match &self.kind {
            Kind::Local(path) => Self::local(path.join(name)),
            Kind::Share(on) => Self::on(on.key.clone(), on.place.join(name.as_ref())),
        }
    }

    fn on(key: ShareKey, place: SharePlace) -> Self {
        Self {
            kind: Kind::Share(Box::new(OnShare { key, place })),
        }
    }

    // The folder this lies in; none for a root.
    pub fn parent(&self) -> Option<Self> {
        match &self.kind {
            Kind::Local(path) => path.parent().map(Self::local),
            Kind::Share(on) => {
                let above = on.place.parent()?;
                Some(Self::on(on.key.clone(), above))
            }
        }
    }

    // The last part of the name; none for a root.
    pub fn file_name(&self) -> Option<&OsStr> {
        match &self.kind {
            Kind::Local(path) => path.file_name(),
            Kind::Share(on) => on.place.file_name(),
        }
    }

    // Whether this is `folder` or lies somewhere below it, by name alone.
    pub fn lies_in(&self, folder: &Self) -> bool {
        match (&self.kind, &folder.kind) {
            (Kind::Local(path), Kind::Local(folder)) => path.starts_with(folder),
            (Kind::Share(on), Kind::Share(folder)) => {
                on.key == folder.key && on.place.lies_in(&folder.place)
            }
            (Kind::Local(_), Kind::Share(_)) | (Kind::Share(_), Kind::Local(_)) => false,
        }
    }

    // Changed to the folder this lies in; false for a root, which stays.
    pub fn pop(&mut self) -> bool {
        match &mut self.kind {
            Kind::Local(path) => path.pop(),
            Kind::Share(on) => on.place.pop(),
        }
    }

    // How many times `pop` changes this, and one for the root itself.
    pub fn depth(&self) -> usize {
        match &self.kind {
            Kind::Local(path) => path.ancestors().count(),
            Kind::Share(on) => on.place.depth(),
        }
    }

    // The name this has under `folder`, empty for the folder itself; none
    // when it does not lie there, by name alone.
    pub fn strip_prefix(&self, folder: &Self) -> Option<PathBuf> {
        match (&self.kind, &folder.kind) {
            (Kind::Local(path), Kind::Local(folder)) => {
                path.strip_prefix(folder).ok().map(Path::to_path_buf)
            }
            (Kind::Share(on), Kind::Share(folder)) if on.key == folder.key => {
                on.place.strip_prefix(&folder.place)
            }
            (Kind::Local(_) | Kind::Share(_), _) => None,
        }
    }

    // The bytes a stored digest or key is made of. They never change for one
    // location: a path's own on this machine, and on a share its text.
    pub fn stable_bytes(&self) -> Cow<'_, [u8]> {
        match &self.kind {
            Kind::Local(path) => Cow::Borrowed(path.as_os_str().as_encoded_bytes()),
            Kind::Share(_) => Cow::Owned(self.to_string().into_bytes()),
        }
    }

    // The share this lies on; none on this machine.
    pub fn share_key(&self) -> Option<&ShareKey> {
        match &self.kind {
            Kind::Local(_) => None,
            Kind::Share(on) => Some(&on.key),
        }
    }

    // The path on this machine, where there is one: for code that still
    // works by path.
    pub fn local_path(&self) -> Option<&Path> {
        match &self.kind {
            Kind::Local(path) => Some(path),
            Kind::Share(_) => None,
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
            Kind::Share(_) => Err(io::ErrorKind::Unsupported.into()),
        }
    }
}

// The location as an operator reads it.
impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            Kind::Local(path) => path.display().fmt(f),
            Kind::Share(on) => shares::write(f, &on.key, &on.place),
        }
    }
}

// Conveniences of tests, which keep their files on this machine. Production
// says which kind it means. A location on a share has no path to give.
#[cfg(any(test, feature = "test-support"))]
mod in_tests {
    use super::*;

    impl std::ops::Deref for Location {
        type Target = Path;

        fn deref(&self) -> &Path {
            self.local_path().expect("a path on this machine")
        }
    }

    impl AsRef<Path> for Location {
        fn as_ref(&self) -> &Path {
            self
        }
    }

    impl PartialEq<PathBuf> for Location {
        fn eq(&self, path: &PathBuf) -> bool {
            self.local_path() == Some(path)
        }
    }

    impl PartialEq<Path> for Location {
        fn eq(&self, path: &Path) -> bool {
            self.local_path() == Some(path)
        }
    }

    impl PartialEq<Location> for PathBuf {
        fn eq(&self, at: &Location) -> bool {
            at == self
        }
    }
}
