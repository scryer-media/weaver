// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Where a file or folder is, without saying what kind of storage holds it.

use std::borrow::{Borrow, Cow};
use std::cmp::Ordering;
use std::ffi::OsStr;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::io;
use std::path::{Path, PathBuf};

use super::shares::{self, LocationRefused, ShareKey, SharePath, SharePlace};

// One file or folder a [`super::Disk`] is asked about. What it wraps is
// private, so only this module and the backend that serves it can tell one
// kind of location from another.
#[derive(Debug, PartialEq, Eq)]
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
#[derive(Clone, Debug, PartialEq, Eq)]
enum Kind {
    Local(PathBuf),
    // Boxed, so a location is no larger than the path it is for most.
    Share(Box<OnShare>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct OnShare {
    key: ShareKey,
    place: SharePlace,
}

// A [`Location`], or a folder it lies in, read where it is: nothing is copied
// to look at it, compare it, find it in a map or walk up from it.
#[derive(Clone, Copy, Debug)]
pub struct LocationRef<'a> {
    kind: RefKind<'a>,
}

#[derive(Clone, Copy, Debug)]
enum RefKind<'a> {
    Local(&'a Path),
    // The folder this many names above the place.
    Share(&'a OnShare, usize),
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

impl Hash for Location {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.view().hash(state);
    }
}

impl<'a> From<&'a Location> for LocationRef<'a> {
    fn from(at: &'a Location) -> Self {
        at.view()
    }
}

impl<'a> From<&'a Cow<'_, Location>> for LocationRef<'a> {
    fn from(at: &'a Cow<'_, Location>) -> Self {
        at.view()
    }
}

impl PartialEq for LocationRef<'_> {
    fn eq(&self, other: &Self) -> bool {
        match (self.kind, other.kind) {
            (RefKind::Local(path), RefKind::Local(other)) => path == other,
            (RefKind::Share(on, up), RefKind::Share(other, other_up)) => {
                on.key == other.key && on.place.above(up) == other.place.above(other_up)
            }
            (RefKind::Local(_), RefKind::Share(..)) | (RefKind::Share(..), RefKind::Local(_)) => {
                false
            }
        }
    }
}

impl Eq for LocationRef<'_> {}

impl PartialEq<Location> for LocationRef<'_> {
    fn eq(&self, other: &Location) -> bool {
        *self == other.view()
    }
}

impl Hash for LocationRef<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self.kind {
            RefKind::Local(path) => {
                state.write_u8(0);
                path.hash(state);
            }
            RefKind::Share(on, up) => {
                state.write_u8(1);
                on.key.hash(state);
                on.place.above(up).hash(state);
            }
        }
    }
}

// What a map or a set keyed by locations is asked with, so a borrowed one
// finds its entry.
pub trait Viewed {
    fn viewed(&self) -> LocationRef<'_>;
}

impl Viewed for Location {
    fn viewed(&self) -> LocationRef<'_> {
        self.view()
    }
}

impl Viewed for LocationRef<'_> {
    fn viewed(&self) -> LocationRef<'_> {
        *self
    }
}

impl<'a> Borrow<dyn Viewed + 'a> for Location {
    fn borrow(&self) -> &(dyn Viewed + 'a) {
        self
    }
}

impl PartialEq for dyn Viewed + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.viewed() == other.viewed()
    }
}

impl Eq for dyn Viewed + '_ {}

impl Hash for dyn Viewed + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.viewed().hash(state);
    }
}

impl<'a> LocationRef<'a> {
    // A path on this machine's own filesystems.
    pub fn local(path: &'a Path) -> Self {
        Self {
            kind: RefKind::Local(path),
        }
    }

    // As a map keyed by locations is asked.
    pub fn key(&self) -> &(dyn Viewed + 'a) {
        self
    }

    // The folder this lies in; none for a root.
    pub fn parent(self) -> Option<Self> {
        let kind = match self.kind {
            RefKind::Local(path) => RefKind::Local(path.parent()?),
            RefKind::Share(on, up) => {
                let up = up + 1;
                (up < on.place.depth()).then_some(RefKind::Share(on, up))?
            }
        };
        Some(Self { kind })
    }

    // This, then each folder above it to the root.
    pub fn ancestors(self) -> impl Iterator<Item = Self> {
        std::iter::successors(Some(self), |at| at.parent())
    }

    pub fn file_name(self) -> Option<&'a OsStr> {
        match self.kind {
            RefKind::Local(path) => path.file_name(),
            RefKind::Share(on, up) => on.place.file_name_above(up),
        }
    }

    // See [`Location::lies_in`].
    pub fn lies_in<'b>(self, folder: impl Into<LocationRef<'b>>) -> bool {
        match (self.kind, folder.into().kind) {
            (RefKind::Local(path), RefKind::Local(folder)) => path.starts_with(folder),
            (RefKind::Share(on, up), RefKind::Share(folder, folder_up)) => {
                on.key == folder.key && on.place.lies_in_above(up, &folder.place, folder_up)
            }
            (RefKind::Local(_), RefKind::Share(..)) | (RefKind::Share(..), RefKind::Local(_)) => {
                false
            }
        }
    }

    // The empty path a relative one ends in: it names no folder.
    pub fn is_nowhere(self) -> bool {
        self.local_path().is_some_and(Path::is_empty)
    }

    pub fn join(self, name: impl AsRef<Path>) -> Location {
        match self.kind {
            RefKind::Local(path) => Location::local(path.join(name)),
            RefKind::Share(..) => self.to_location().join(name),
        }
    }

    pub fn to_location(self) -> Location {
        match self.kind {
            RefKind::Local(path) => Location::local(path),
            RefKind::Share(on, up) => {
                let mut place = on.place.clone();
                for _ in 0..up {
                    place.pop();
                }
                Location::on(on.key.clone(), place)
            }
        }
    }

    // The path on this machine, where there is one.
    pub fn local_path(self) -> Option<&'a Path> {
        match self.kind {
            RefKind::Local(path) => Some(path),
            RefKind::Share(..) => None,
        }
    }

    // [`Self::local_path`] for code that cannot go on without one.
    pub fn on_this_machine(self) -> io::Result<&'a Path> {
        self.local_path()
            .ok_or_else(|| io::ErrorKind::Unsupported.into())
    }

    // The share this lies on; none on this machine.
    pub fn share_key(self) -> Option<&'a ShareKey> {
        match self.kind {
            RefKind::Local(_) => None,
            RefKind::Share(on, _) => Some(&on.key),
        }
    }

    pub(super) fn storage(self) -> Storage<'a> {
        match self.kind {
            RefKind::Local(_) => Storage::Local,
            RefKind::Share(on, _) => Storage::Share(&on.key),
        }
    }

    // The share and the place on it, for the backend that serves shares.
    pub(super) fn on_share(self) -> Option<(&'a ShareKey, Cow<'a, SharePlace>)> {
        match self.kind {
            RefKind::Local(_) => None,
            RefKind::Share(on, 0) => Some((&on.key, Cow::Borrowed(&on.place))),
            RefKind::Share(on, up) => {
                let mut place = on.place.clone();
                for _ in 0..up {
                    place.pop();
                }
                Some((&on.key, Cow::Owned(place)))
            }
        }
    }
}

impl fmt::Display for LocationRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            RefKind::Local(path) => path.display().fmt(f),
            RefKind::Share(..) => self.to_location().fmt(f),
        }
    }
}

// What [`Location::from_text`] reads, a path on this machine left in the text.
#[derive(Debug)]
pub enum Named<'a> {
    Local(&'a Path),
    Share(Location),
}

impl<'a> Named<'a> {
    pub fn from_text(text: &'a str) -> Self {
        match shares::parse(text) {
            Some(Ok((key, path))) => Self::Share(Location::share(key, path)),
            Some(Err(_)) | None => Self::Local(Path::new(text)),
        }
    }

    pub fn view(&self) -> LocationRef<'_> {
        match self {
            Self::Local(path) => LocationRef::local(path),
            Self::Share(at) => at.view(),
        }
    }
}

impl Location {
    pub fn view(&self) -> LocationRef<'_> {
        LocationRef {
            kind: match &self.kind {
                Kind::Local(path) => RefKind::Local(path),
                Kind::Share(on) => RefKind::Share(on, 0),
            },
        }
    }

    // [`Self::parent`], read where it is.
    pub fn above(&self) -> Option<LocationRef<'_>> {
        self.view().parent()
    }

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

    // `Display`'s text, made in one step.
    pub fn into_text(self) -> String {
        match self.kind {
            Kind::Local(path) => path
                .into_os_string()
                .into_string()
                .unwrap_or_else(|path| path.to_string_lossy().into_owned()),
            Kind::Share(on) => Location {
                kind: Kind::Share(on),
            }
            .to_string(),
        }
    }

    // [`Self::into_text`] of a location that is still needed.
    pub fn text(&self) -> Cow<'_, str> {
        match &self.kind {
            Kind::Local(path) => path.to_string_lossy(),
            Kind::Share(_) => Cow::Owned(self.to_string()),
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
    pub fn strip_prefix(&self, folder: &Self) -> Option<Cow<'_, Path>> {
        match (&self.kind, &folder.kind) {
            (Kind::Local(path), Kind::Local(folder)) => {
                path.strip_prefix(folder).ok().map(Cow::Borrowed)
            }
            (Kind::Share(on), Kind::Share(folder)) if on.key == folder.key => {
                on.place.strip_prefix(&folder.place).map(Cow::Owned)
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
