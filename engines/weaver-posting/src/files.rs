// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The files a job reads and makes, through two folders the caller gives it:
// the folder its inputs are in, which is only read, and its staging folder,
// where its archive and recovery files are built. The engine opens no path
// of its own: every call names an entry by its path below the folder, plain
// parts only, and an empty path is the folder itself.
//
// Every call blocks.

use std::ffi::OsString;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

// What an entry is, a link being a link and not what it leads to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryKind {
    File,
    Folder,
    Link,
    Other,
}

// What a look at an entry found, or what an open file says of itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Entry {
    pub kind: EntryKind,
    pub len: u64,
    // None where the storage keeps no time for it.
    pub modified: Option<SystemTime>,
    // Which file it is, where the storage says.
    pub id: Option<FileId>,
}

// Two entries with the same one are the same file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FileId {
    pub volume: u64,
    pub file: u128,
}

impl Entry {
    pub(crate) fn modified(&self) -> io::Result<SystemTime> {
        self.modified
            .ok_or_else(|| io::Error::new(io::ErrorKind::Unsupported, SourceFault::NoModifiedTime))
    }
}

// Why a job cannot take a source file as it is. Carried inside the I/O
// error of its read, and worded once, here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SourceFault {
    #[error("the file has no modified time")]
    NoModifiedTime,
    #[error("not a regular file")]
    NotAFile,
    // A file of an archive, opened before the ones ahead of it.
    #[error("opened out of its owner's order")]
    OutOfOrder,
}

// One entry of a folder's listing.
#[derive(Debug)]
pub struct ListedEntry {
    pub name: OsString,
    // What it is, or why it could not be looked at.
    pub entry: io::Result<Entry>,
}

pub type Listing<'a> = Box<dyn Iterator<Item = io::Result<ListedEntry>> + 'a>;
pub type Looks<'a> = Box<dyn Iterator<Item = io::Result<Entry>> + 'a>;

// A folder read by names below it.
pub trait SourceFiles: Send + Sync {
    // The folder as text a plan saves and an operator is shown. Never
    // opened.
    fn base(&self) -> &Path;

    // What `name` is; a link is not followed.
    fn look(&self, name: &Path) -> io::Result<Entry>;

    // `look` at each of `names` in turn, each answer made when it is asked
    // for. A folder away from this machine may answer from listings of the
    // folders the names are in.
    fn look_many<'a>(&'a self, names: &'a [&'a Path]) -> Looks<'a>;

    // The entries of the folder `name`, in the order the storage gives them,
    // each with what `look` would say of it.
    fn list(&self, name: &Path) -> io::Result<Listing<'_>>;

    // Open `name` to read.
    fn open(&self, name: &Path) -> io::Result<Box<dyn SourceFile>>;

    // What `name` opened would say of itself, a link followed; without the
    // open where the folder can tell.
    fn opened(&self, name: &Path) -> io::Result<Entry> {
        self.open(name)?.entry()
    }

    // Where `name` is on this machine, for PAR3 creation, whose own disk
    // access opens it by path; none when it is not on this machine.
    fn local_path(&self, name: &Path) -> Option<PathBuf>;
}

// A file open to read. Every read names its offset, and none moves another's.
pub trait SourceFile: Send + Sync {
    // From the open file, not from its name.
    fn entry(&self) -> io::Result<Entry>;

    // One read; fewer bytes than asked for is no error, and none is the end.
    fn read_at(&self, offset: u64, out: &mut [u8]) -> io::Result<usize>;

    // All of `out`, or `UnexpectedEof`.
    fn read_exact_at(&self, offset: u64, out: &mut [u8]) -> io::Result<()>;
}

// A job's staging folder, on this machine.
pub trait StagingFiles: SourceFiles {
    // Where `name` is: what a library that writes by path is given.
    fn path(&self, name: &Path) -> PathBuf;

    fn create_dir_all(&self, name: &Path) -> io::Result<()>;

    // One folder, refused when anything is there.
    fn create_dir(&self, name: &Path) -> io::Result<()>;

    fn remove_file(&self, name: &Path) -> io::Result<()>;

    // A folder with everything in it, no link followed.
    fn remove_dir_all(&self, name: &Path) -> io::Result<()>;

    // Open `name` to read and write, made when it is not there, never cut.
    fn open_to_write(&self, name: &Path) -> io::Result<Arc<dyn WritableFile>>;

    // Give the file `from` the name `to`, refused when anything is there.
    fn move_new(&self, from: &Path, to: &Path) -> Result<(), MoveError>;
}

// Why a file was not moved.
#[derive(Debug)]
pub enum MoveError {
    // `to` was not made.
    NotMade(io::Error),
    // `to` was made, and `from` is still there.
    NotRemoved(io::Error),
}

// A staged file open to read and write.
pub trait WritableFile: SourceFile {
    fn write_all_at(&self, offset: u64, bytes: &[u8]) -> io::Result<()>;

    fn set_len(&self, len: u64) -> io::Result<()>;

    // Everything written is on the disk, the length with it; the file's
    // times may lag.
    fn sync_data(&self) -> io::Result<()>;
}

// An open file with a place in it, for a reader that goes front to back.
pub(crate) struct Forward<'a> {
    file: &'a dyn SourceFile,
    at: u64,
}

impl<'a> Forward<'a> {
    pub(crate) fn from(file: &'a dyn SourceFile, at: u64) -> Self {
        Self { file, at }
    }
}

impl Read for Forward<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let read = self.file.read_at(self.at, out)?;
        self.at += read as u64;
        Ok(read)
    }
}

impl Seek for Forward<'_> {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        self.at = place(self.file, self.at, to)?;
        Ok(self.at)
    }
}

// Where `to` is in `file`, for a reader or writer that is at `at`.
fn place(file: &(impl SourceFile + ?Sized), at: u64, to: SeekFrom) -> io::Result<u64> {
    let (from, by) = match to {
        SeekFrom::Start(at) => (at, 0),
        SeekFrom::Current(by) => (at, by),
        SeekFrom::End(by) => (file.entry()?.len, by),
    };
    from.checked_add_signed(by).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "a seek to before the start of the file",
        )
    })
}

// A staged file with a place in it, for a writer that seeks.
pub(crate) struct Cursor {
    file: Arc<dyn WritableFile>,
    at: u64,
}

impl Cursor {
    pub(crate) fn new(file: Arc<dyn WritableFile>) -> Self {
        Self { file, at: 0 }
    }
}

impl Write for Cursor {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.file.write_all_at(self.at, bytes)?;
        self.at += bytes.len() as u64;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for Cursor {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        self.at = place(&*self.file, self.at, to)?;
        Ok(self.at)
    }
}

#[cfg(any(test, feature = "bench-support"))]
pub mod local_files;
