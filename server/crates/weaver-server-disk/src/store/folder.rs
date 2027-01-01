// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A folder held open, and what is directly in it.

use std::ffi::OsString;
use std::io;
use std::path::{Component, Path};

use super::backend::{EntryKind, FileId, Folder};
use super::error::Result;
use super::{DiskFile, Location};

// The names of a folder's entries, read as they are taken.
pub type Names = Box<dyn Iterator<Item = Result<OsString>> + Send>;

// An open folder. Every name is of an entry directly in it, and a link in an
// entry's place is never followed: what is judged, made or removed through
// it is in the folder that was opened, whatever its path leads to since.
//
// Each call stands until the storage has answered.
pub struct DiskFolder(Box<dyn Folder>);

impl super::Disk {
    // The folder `at` leads to, through links.
    pub fn folder_blocking(&self, at: &Location) -> Result<DiskFolder> {
        self.open_folder_blocking(at).map(DiskFolder)
    }
}

impl DiskFolder {
    pub(crate) fn raw(&self) -> &dyn Folder {
        &*self.0
    }

    // Which folder it is; none where the storage does not say.
    pub fn identity(&self) -> Result<Option<FileId>> {
        self.0.identity()
    }

    pub fn kind_of(&self, name: impl AsRef<Path>) -> Result<EntryKind> {
        self.0.entry_kind(name.as_ref())
    }

    pub fn names(&self) -> Result<Names> {
        self.0.names()
    }

    pub fn folder(&self, name: impl AsRef<Path>) -> Result<DiskFolder> {
        self.0.entry_folder(name.as_ref()).map(DiskFolder)
    }

    // To read. A pipe in its place never holds the caller up.
    pub fn open(&self, name: impl AsRef<Path>) -> Result<DiskFile> {
        self.0.open_entry(name.as_ref()).map(DiskFile::from)
    }

    // `open`, for a file any number of folders down: each of them, and the
    // file, is opened from the one before, so no link is followed.
    pub fn open_under(&self, name: impl AsRef<Path>) -> Result<DiskFile> {
        let mut parts = name.as_ref().components();
        let Some(Component::Normal(last)) = parts.next_back() else {
            return Err(io::Error::from(io::ErrorKind::InvalidInput).into());
        };
        let mut held: Option<DiskFolder> = None;
        for part in parts {
            let Component::Normal(part) = part else {
                return Err(io::Error::from(io::ErrorKind::InvalidInput).into());
            };
            held = Some(held.as_ref().unwrap_or(self).folder(part)?);
        }
        held.as_ref().unwrap_or(self).open(last)
    }

    // To write, made here: an entry already there refuses it.
    pub fn create_new(&self, name: impl AsRef<Path>) -> Result<DiskFile> {
        self.0.create_entry(name.as_ref()).map(DiskFile::from)
    }

    pub fn create_dir(&self, name: impl AsRef<Path>) -> Result<()> {
        self.0.create_dir(name.as_ref())
    }

    pub fn remove_file(&self, name: impl AsRef<Path>) -> Result<()> {
        self.0.remove_file(name.as_ref())
    }

    // An empty folder.
    pub fn remove_dir(&self, name: impl AsRef<Path>) -> Result<()> {
        self.0.remove_dir(name.as_ref())
    }

    pub fn remove_dir_all(&self, name: impl AsRef<Path>) -> Result<()> {
        self.0.remove_dir_all(name.as_ref())
    }

    // Replaces a file at `to`.
    pub fn rename(&self, from: impl AsRef<Path>, to: impl AsRef<Path>) -> Result<()> {
        self.0.rename(from.as_ref(), to.as_ref())
    }

    // The folder itself goes, with everything in it.
    pub fn remove_with_contents(self) -> Result<()> {
        self.0.remove_with_contents()
    }
}

impl std::fmt::Debug for DiskFolder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiskFolder").finish_non_exhaustive()
    }
}
