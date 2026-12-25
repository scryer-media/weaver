// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A folder of this machine read and written straight through the system: for
// this crate's own tests and its bench.

use std::fs::{File, Metadata, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::{
    Entry, EntryKind, FileId, ListedEntry, Listing, Looks, MoveError, SourceFile, SourceFiles,
    StagingFiles, WritableFile,
};

#[derive(Debug, Clone)]
pub struct LocalFiles {
    base: PathBuf,
}

impl LocalFiles {
    pub fn new(base: impl Into<PathBuf>) -> Self {
        Self { base: base.into() }
    }

    // Every name a path of its own.
    pub const fn anywhere() -> Self {
        Self {
            base: PathBuf::new(),
        }
    }

    fn at(&self, name: &Path) -> PathBuf {
        if name.as_os_str().is_empty() {
            self.base.clone()
        } else {
            self.base.join(name)
        }
    }
}

fn entry_of(found: &Metadata) -> Entry {
    let kind = found.file_type();
    Entry {
        kind: if kind.is_symlink() {
            EntryKind::Link
        } else if kind.is_dir() {
            EntryKind::Folder
        } else if kind.is_file() {
            EntryKind::File
        } else {
            EntryKind::Other
        },
        len: found.len(),
        modified: found.modified().ok(),
        id: id_of(found),
    }
}

#[cfg(unix)]
fn id_of(found: &Metadata) -> Option<FileId> {
    use std::os::unix::fs::MetadataExt;
    Some(FileId {
        volume: found.dev(),
        file: u128::from(found.ino()),
    })
}

#[cfg(not(unix))]
fn id_of(_: &Metadata) -> Option<FileId> {
    None
}

impl SourceFiles for LocalFiles {
    fn base(&self) -> &Path {
        &self.base
    }

    fn look(&self, name: &Path) -> io::Result<Entry> {
        std::fs::symlink_metadata(self.at(name)).map(|found| entry_of(&found))
    }

    fn look_many<'a>(&'a self, names: &'a [&'a Path]) -> Looks<'a> {
        Box::new(names.iter().map(|name| self.look(name)))
    }

    fn list(&self, name: &Path) -> io::Result<Listing<'_>> {
        Ok(Box::new(std::fs::read_dir(self.at(name))?.map(|entry| {
            let entry = entry?;
            Ok(ListedEntry {
                name: entry.file_name(),
                entry: std::fs::symlink_metadata(entry.path()).map(|found| entry_of(&found)),
            })
        })))
    }

    fn open(&self, name: &Path) -> io::Result<Box<dyn SourceFile>> {
        Ok(Box::new(LocalFile(File::open(self.at(name))?)))
    }

    fn opened(&self, name: &Path) -> io::Result<Entry> {
        std::fs::metadata(self.at(name)).map(|found| entry_of(&found))
    }

    fn local_path(&self, name: &Path) -> Option<PathBuf> {
        Some(self.at(name))
    }
}

impl StagingFiles for LocalFiles {
    fn path(&self, name: &Path) -> PathBuf {
        self.at(name)
    }

    fn create_dir_all(&self, name: &Path) -> io::Result<()> {
        std::fs::create_dir_all(self.at(name))
    }

    fn create_dir(&self, name: &Path) -> io::Result<()> {
        std::fs::create_dir(self.at(name))
    }

    fn remove_file(&self, name: &Path) -> io::Result<()> {
        std::fs::remove_file(self.at(name))
    }

    fn remove_dir_all(&self, name: &Path) -> io::Result<()> {
        std::fs::remove_dir_all(self.at(name))
    }

    fn open_to_write(&self, name: &Path) -> io::Result<Arc<dyn WritableFile>> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.at(name))?;
        Ok(Arc::new(LocalFile(file)))
    }

    fn move_new(&self, from: &Path, to: &Path) -> Result<(), MoveError> {
        std::fs::hard_link(self.at(from), self.at(to)).map_err(MoveError::NotMade)?;
        std::fs::remove_file(self.at(from)).map_err(MoveError::NotRemoved)
    }
}

// `inputs` as names below `base`; one that is not inside it is kept.
#[cfg(test)]
pub(crate) fn below(base: &Path, inputs: &[PathBuf]) -> Vec<PathBuf> {
    inputs
        .iter()
        .map(|input| input.strip_prefix(base).unwrap_or(input).to_path_buf())
        .collect()
}

struct LocalFile(File);

#[cfg(unix)]
fn read_at(file: &File, out: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(file, out, offset)
}

#[cfg(windows)]
fn read_at(file: &File, out: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::windows::fs::FileExt::seek_read(file, out, offset)
}

#[cfg(unix)]
fn write_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<usize> {
    std::os::unix::fs::FileExt::write_at(file, bytes, offset)
}

#[cfg(windows)]
fn write_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<usize> {
    std::os::windows::fs::FileExt::seek_write(file, bytes, offset)
}

impl SourceFile for LocalFile {
    fn entry(&self) -> io::Result<Entry> {
        self.0.metadata().map(|found| entry_of(&found))
    }

    fn read_at(&self, offset: u64, out: &mut [u8]) -> io::Result<usize> {
        read_at(&self.0, out, offset)
    }

    fn read_exact_at(&self, mut offset: u64, mut out: &mut [u8]) -> io::Result<()> {
        while !out.is_empty() {
            match read_at(&self.0, out, offset) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(read) => {
                    out = &mut out[read..];
                    offset += read as u64;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

impl WritableFile for LocalFile {
    fn write_all_at(&self, mut offset: u64, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            match write_at(&self.0, bytes, offset) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(written) => {
                    bytes = &bytes[written..];
                    offset += written as u64;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.0.set_len(len)
    }

    fn sync_data(&self) -> io::Result<()> {
        self.0.sync_data()
    }
}
