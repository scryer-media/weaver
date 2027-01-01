// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The posting engine's folders over the disk layer: the folder a job's
// inputs are in, on this machine or on a share, and its staging folder,
// always on this machine. Every call blocks.

use std::borrow::Cow;
use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use weaver_posting::{
    Entry, EntryKind, FileId, JobError, ListedEntry, Listing, Looks, MoveError, SourceFile,
    SourceFiles, StagingFiles, WalkError, WritableFile,
};
use weaver_server_disk::operations::disk::beneath::{BeneathError, folder_under, resolved_folder};
use weaver_server_disk::store::{
    self, Disk, DiskFile, DiskFolder, Location, OpenMode, Stat, Synced,
};

// Where a path given or saved as text is: one that names a share is on it.
pub(crate) fn location_of(path: &Path) -> Location {
    path.to_str()
        .map_or_else(|| Location::local(path), Location::from_text)
}

// A job's folder of inputs.
#[derive(Clone)]
pub(crate) struct JobFolder {
    disk: Disk,
    at: Location,
    // As it was given or saved.
    base: PathBuf,
    reach: Reach,
}

// How a folder on this machine is come to.
#[derive(Clone, Copy)]
enum Reach {
    // Its path was saved with its links resolved, so a link in any part of
    // it was put there since and is refused.
    Resolved,
    // Weaver's own folder, whose path may lead through the operator's links.
    AsNamed,
}

impl JobFolder {
    pub fn new(base: &Path) -> Self {
        Self {
            disk: Disk::local().clone(),
            at: location_of(base),
            base: base.to_path_buf(),
            reach: Reach::Resolved,
        }
    }

    // `inputs` as names below the folder. One that is not inside it is left
    // as it was given, which the walk refuses.
    pub fn names(&self, inputs: &[PathBuf]) -> Vec<PathBuf> {
        inputs
            .iter()
            .map(|input| {
                if input.is_relative() && !input.has_root() {
                    return input.clone();
                }
                location_of(input)
                    .strip_prefix(&self.at)
                    .map_or_else(|| input.clone(), Cow::into_owned)
            })
            .collect()
    }

    // `error` with the names below the folder it gives made whole paths.
    pub fn shown(&self, error: JobError) -> JobError {
        let JobError::Walk(error) = error else {
            return error;
        };
        let whole = |name: PathBuf| self.whole(&name);
        JobError::Walk(match error {
            WalkError::OutsideBase { path } => WalkError::OutsideBase { path: whole(path) },
            WalkError::Unreadable { path, source } => WalkError::Unreadable {
                path: whole(path),
                source,
            },
            WalkError::Symlink { path } => WalkError::Symlink { path: whole(path) },
            WalkError::NotFileOrFolder { path } => WalkError::NotFileOrFolder { path: whole(path) },
            WalkError::NotUtf8 { path } => WalkError::NotUtf8 { path: whole(path) },
            WalkError::Overlap { path } => WalkError::Overlap { path: whole(path) },
            WalkError::OsMetadata { path } => WalkError::OsMetadata { path: whole(path) },
            WalkError::NoInputs => WalkError::NoInputs,
            WalkError::Duplicate { name } => WalkError::Duplicate { name },
            WalkError::TooManyFiles => WalkError::TooManyFiles,
        })
    }

    fn whole(&self, name: &Path) -> PathBuf {
        if name.as_os_str().is_empty() {
            return self.base.clone();
        }
        if self.at.share_key().is_none() || name.has_root() {
            return self.base.join(name);
        }
        PathBuf::from(self.place(name).to_string())
    }

    fn place(&self, name: &Path) -> Location {
        place(&self.at, name)
    }

    // The folder on this machine `name` below this one is, held open, no link
    // below this one followed.
    fn held(&self, name: &Path) -> io::Result<DiskFolder> {
        let at = self.place(name);
        match self.reach {
            Reach::Resolved => resolved_folder(&at),
            Reach::AsNamed => folder_under(&self.at, &at),
        }
        .map_err(|refused| match refused {
            BeneathError::Outside { .. } | BeneathError::NotUnder { .. } => {
                io::Error::new(io::ErrorKind::InvalidData, refused)
            }
            BeneathError::Io(error) => error,
        })
    }

    // `name` split into the folder it is directly in, held open, and its
    // own name; the empty name is this folder itself.
    fn entry_in<'a>(&self, name: &'a Path) -> io::Result<(DiskFolder, &'a OsStr)> {
        let own = name.file_name().ok_or(io::ErrorKind::InvalidInput)?;
        Ok((self.held(name.parent().unwrap_or(Path::new("")))?, own))
    }

    // The file `name` on this machine, opened from the folders that lead to
    // it. A link in its place is refused as what it is.
    fn open_here(&self, name: &Path) -> io::Result<DiskFile> {
        let (folder, own) = self.entry_in(name)?;
        folder.open(own).map_err(|error| match folder.kind_of(own) {
            Ok(store::EntryKind::Link) => io::ErrorKind::InvalidData.into(),
            Ok(_) | Err(_) => error.into(),
        })
    }
}

// `name` below `folder`; the empty name is the folder itself.
fn place(folder: &Location, name: &Path) -> Location {
    if name.as_os_str().is_empty() {
        folder.clone()
    } else {
        folder.join(name)
    }
}

fn entry_of(found: &Stat) -> Entry {
    Entry {
        kind: match found.kind {
            store::EntryKind::File => EntryKind::File,
            store::EntryKind::Folder => EntryKind::Folder,
            store::EntryKind::Link => EntryKind::Link,
            store::EntryKind::Other => EntryKind::Other,
        },
        len: found.len,
        modified: found.modified,
        id: found.id.map(|id| FileId {
            volume: id.volume,
            file: u128::from(id.file),
        }),
    }
}

impl SourceFiles for JobFolder {
    fn base(&self) -> &Path {
        &self.base
    }

    fn look(&self, name: &Path) -> io::Result<Entry> {
        if self.at.share_key().is_none()
            && let Some(folder) = name.parent()
        {
            self.held(folder)?;
        }
        Ok(entry_of(&self.disk.stat_entry_blocking(&self.place(name))?))
    }

    fn look_many<'a>(&'a self, names: &'a [&'a Path]) -> Looks<'a> {
        if self.at.share_key().is_none() {
            return Box::new(names.iter().map(|name| self.look(name)));
        }
        let mut listings = Listings::over(self, names);
        Box::new(names.iter().map(move |name| listings.look(name)))
    }

    fn list(&self, name: &Path) -> io::Result<Listing<'_>> {
        if self.at.share_key().is_none() {
            self.held(name)?;
        }
        let listed = self.disk.list_blocking(&self.place(name))?;
        Ok(Box::new(listed.map(|entry| {
            let entry = entry?;
            let found = entry.stat_blocking();
            Ok(ListedEntry {
                name: entry.name().into_owned(),
                entry: found.map(|found| entry_of(&found)).map_err(io::Error::from),
            })
        })))
    }

    fn open(&self, name: &Path) -> io::Result<Box<dyn SourceFile>> {
        if self.at.share_key().is_none() {
            return Ok(Box::new(OpenFile(self.open_here(name)?)));
        }
        let opened = self
            .disk
            .open_blocking(&self.place(name), OpenMode::Read)
            .map_err(io::Error::from);
        match opened {
            Ok(file) => Ok(Box::new(OpenFile(file))),
            // A share opens no folder and no link.
            Err(error) if is_no_file(&error) => {
                Err(io::Error::new(io::ErrorKind::InvalidData, error))
            }
            Err(error) => Err(error),
        }
    }

    // No link is followed: what opens says of itself.
    fn opened(&self, name: &Path) -> io::Result<Entry> {
        self.open(name)?.entry()
    }

    fn local_path(&self, name: &Path) -> Option<PathBuf> {
        self.place(name).local_path().map(Path::to_path_buf)
    }
}

// Whether a share refused to open what is there for being a link or a
// folder.
fn is_no_file(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::IsADirectory | io::ErrorKind::InvalidInput
    )
}

// The looks of `look_many` on a share: a folder more than one of the names
// is in is listed once, when the first of them is asked for.
struct Listings<'a> {
    files: &'a JobFolder,
    // How many of the names each folder holds.
    wanted: HashMap<&'a Path, usize>,
    // What each folder listed said of the names not asked for yet.
    listed: HashMap<&'a Path, HashMap<OsString, Entry>>,
}

impl<'a> Listings<'a> {
    fn over(files: &'a JobFolder, names: &[&'a Path]) -> Self {
        let mut wanted = HashMap::new();
        for name in names {
            if let Some(folder) = name.parent() {
                *wanted.entry(folder).or_insert(0) += 1;
            }
        }
        Self {
            files,
            wanted,
            listed: HashMap::new(),
        }
    }

    fn look(&mut self, name: &'a Path) -> io::Result<Entry> {
        if let (Some(folder), Some(last)) = (name.parent(), name.file_name())
            && self.wanted.get(folder).is_some_and(|&names| names > 1)
        {
            let files = self.files;
            let listed = self
                .listed
                .entry(folder)
                .or_insert_with(|| entries_in(files, folder));
            if let Some(entry) = listed.remove(last) {
                return Ok(entry);
            }
        }
        // Not in the listing as it is named, or the folder was not listed:
        // the entry itself answers.
        self.files.look(name)
    }
}

// What a listing of `folder` says of each entry; what it does not say is
// left out.
fn entries_in(files: &JobFolder, folder: &Path) -> HashMap<OsString, Entry> {
    files
        .list(folder)
        .into_iter()
        .flatten()
        .map_while(Result::ok)
        .filter_map(|listed| Some((listed.name, listed.entry.ok()?)))
        .collect()
}

// A job's staging folder, a path on this machine.
pub(crate) struct StagingFolder(JobFolder);

impl StagingFolder {
    pub fn new(dir: &Path) -> Self {
        Self(JobFolder {
            disk: Disk::local().clone(),
            at: Location::local(dir),
            base: dir.to_path_buf(),
            reach: Reach::AsNamed,
        })
    }
}

impl SourceFiles for StagingFolder {
    fn base(&self) -> &Path {
        self.0.base()
    }

    fn look(&self, name: &Path) -> io::Result<Entry> {
        self.0.look(name)
    }

    fn look_many<'a>(&'a self, names: &'a [&'a Path]) -> Looks<'a> {
        self.0.look_many(names)
    }

    fn list(&self, name: &Path) -> io::Result<Listing<'_>> {
        self.0.list(name)
    }

    fn open(&self, name: &Path) -> io::Result<Box<dyn SourceFile>> {
        self.0.open(name)
    }

    fn opened(&self, name: &Path) -> io::Result<Entry> {
        self.0.opened(name)
    }

    fn local_path(&self, name: &Path) -> Option<PathBuf> {
        Some(self.path(name))
    }
}

impl StagingFiles for StagingFolder {
    fn path(&self, name: &Path) -> PathBuf {
        self.0.whole(name)
    }

    fn create_dir_all(&self, name: &Path) -> io::Result<()> {
        Ok(self.0.disk.create_dir_all_blocking(&self.0.place(name))?)
    }

    fn create_dir(&self, name: &Path) -> io::Result<()> {
        Ok(self.0.disk.create_dir_blocking(&self.0.place(name))?)
    }

    fn remove_file(&self, name: &Path) -> io::Result<()> {
        Ok(self.0.disk.remove_file_blocking(&self.0.place(name))?)
    }

    fn remove_dir_all(&self, name: &Path) -> io::Result<()> {
        Ok(self.0.disk.remove_dir_all_blocking(&self.0.place(name))?)
    }

    fn open_to_write(&self, name: &Path) -> io::Result<Arc<dyn WritableFile>> {
        let file = self
            .0
            .disk
            .open_blocking(&self.0.place(name), OpenMode::ReadWrite)?;
        Ok(Arc::new(OpenFile(file)))
    }

    // A second name for the file, then the first name gone: a file already
    // under `to` is never replaced.
    fn move_new(&self, from: &Path, to: &Path) -> Result<(), MoveError> {
        let (from, to) = (self.0.place(from), self.0.place(to));
        self.0
            .disk
            .hard_link_blocking(&from, &to)
            .map_err(|error| MoveError::NotMade(error.into()))?;
        self.0
            .disk
            .remove_file_blocking(&from)
            .map_err(|error| MoveError::NotRemoved(error.into()))
    }
}

struct OpenFile(DiskFile);

impl SourceFile for OpenFile {
    fn entry(&self) -> io::Result<Entry> {
        Ok(entry_of(&self.0.stat()?))
    }

    fn read_at(&self, offset: u64, out: &mut [u8]) -> io::Result<usize> {
        Ok(self.0.read_at(offset, out)?)
    }

    fn read_exact_at(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        Ok(self.0.read_exact_at(offset, out)?)
    }
}

impl WritableFile for OpenFile {
    fn write_all_at(&self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        Ok(self.0.write_all_at(offset, bytes)?)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        Ok(self.0.set_len(len)?)
    }

    fn sync_data(&self) -> io::Result<()> {
        // The engine is told of a failure alone.
        match self.0.sync_data()? {
            Synced::Durable | Synced::Unconfirmed => Ok(()),
        }
    }
}
