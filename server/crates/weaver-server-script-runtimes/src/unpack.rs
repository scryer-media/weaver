// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Unpacking a toolchain's archive into a folder of its own.
//
// Files and folders are written first and links last, so nothing is ever
// written through a link; a link is made only when following it, and every
// link on its way, stays in the folder.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Write};
use std::path::{Component, Path, PathBuf};

use flate2::read::GzDecoder;
use tar::EntryType;

use crate::error::{ArchiveFault, InstallError};

// About ten and eight times what the largest toolchain unpacks to: some
// 15,000 entries and 250 MB.
pub(crate) const MAX_ENTRIES: usize = 150_000;
pub(crate) const MAX_UNPACKED_BYTES: u64 = 2 * 1024 * 1024 * 1024;
// Everything in the archive but the files' own bytes, which is held in memory
// while it is read: names past a header's length, and what a publisher adds.
// 15,000 entries of one header, one long name and its padding take 30 MB.
pub(crate) const MAX_HEADER_BYTES: u64 = 128 * 1024 * 1024;
// As many links as a path may lead through.
const MAX_LINK_HOPS: usize = 40;

#[derive(Clone, Copy)]
pub(crate) struct Bounds {
    pub entries: usize,
    pub bytes: u64,
    pub headers: u64,
}

impl Default for Bounds {
    fn default() -> Self {
        Self {
            entries: MAX_ENTRIES,
            bytes: MAX_UNPACKED_BYTES,
            headers: MAX_HEADER_BYTES,
        }
    }
}

// Reads no more than `left`, which the holder of the cell adds to.
struct Metered<'a, R> {
    from: R,
    left: &'a Cell<u64>,
}

impl<R: Read> Read for Metered<'_, R> {
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        let left = self.left.get();
        if left == 0 && !into.is_empty() {
            return Err(io::ErrorKind::QuotaExceeded.into());
        }
        let most = into.len().min(usize::try_from(left).unwrap_or(usize::MAX));
        let read = self.from.read(&mut into[..most])?;
        self.left.set(left - read as u64);
        Ok(read)
    }
}

// Unpacks `archive` into `dest`, which exists and is empty. Every entry is
// under the one folder `root`, which is left out of the paths written. Each
// file is on the disk when this returns; the folders are the caller's to sync.
pub(crate) fn unpack(
    archive: &Path,
    dest: &Path,
    root: &str,
    bounds: Bounds,
) -> Result<(), InstallError> {
    let file = File::open(archive).map_err(InstallError::disk)?;
    let left = Cell::new(bounds.headers);
    let mut archive = tar::Archive::new(Metered {
        from: GzDecoder::new(BufReader::new(file)),
        left: &left,
    });
    let mut links = BTreeMap::new();
    let mut unpacked = 0_u64;
    let entries = archive.entries().map_err(unreadable)?;
    for (index, entry) in entries.enumerate() {
        if index >= bounds.entries {
            return Err(refused(ArchiveFault::TooManyEntries));
        }
        let mut entry = entry.map_err(|error| match error.kind() {
            io::ErrorKind::QuotaExceeded => refused(ArchiveFault::TooLarge),
            _ => unreadable(error),
        })?;
        let kind = entry.header().entry_type();
        // Carries defaults for the entries after it and is none itself.
        if kind == EntryType::XGlobalHeader {
            continue;
        }
        let path = inside(&entry.path().map_err(unreadable)?, root)?;
        match kind {
            EntryType::Directory => {
                fs::create_dir_all(dest.join(path)).map_err(written)?;
            }
            EntryType::Regular | EntryType::Continuous => {
                if entry.size() > bounds.bytes - unpacked {
                    return Err(refused(ArchiveFault::TooLarge));
                }
                unpacked += entry.size();
                left.set(left.get() + entry.size());
                let mode = entry.header().mode().map_err(unreadable)?;
                write_file(&mut entry, &dest.join(path), mode)?;
            }
            EntryType::Symlink => {
                let target = link_target(&entry)?;
                if links.insert(path, target).is_some() {
                    return Err(refused(ArchiveFault::DuplicatePath));
                }
            }
            // Its target is named from the top of the archive, and came first.
            EntryType::Link => {
                let target = dest.join(inside(&link_target(&entry)?, root)?);
                if !fs::symlink_metadata(&target).is_ok_and(|held| held.is_file()) {
                    return Err(refused(ArchiveFault::LinkEscapes));
                }
                let path = dest.join(path);
                make_parent(&path)?;
                fs::hard_link(target, path).map_err(written)?;
            }
            _ => return Err(refused(ArchiveFault::EntryKind)),
        }
    }
    for (path, target) in &links {
        if !stays_inside(&links, path) {
            return Err(refused(ArchiveFault::LinkEscapes));
        }
        let path = dest.join(path);
        make_parent(&path)?;
        symlink(target, &path).map_err(written)?;
    }
    Ok(())
}

fn refused(fault: ArchiveFault) -> InstallError {
    InstallError::ArchiveUnsafe(fault)
}

fn unreadable(_: io::Error) -> InstallError {
    InstallError::ArchiveUnreadable
}

// The folder was empty: what is in the way came from the archive.
fn written(error: io::Error) -> InstallError {
    match error.kind() {
        io::ErrorKind::AlreadyExists | io::ErrorKind::NotADirectory => {
            refused(ArchiveFault::DuplicatePath)
        }
        _ => InstallError::disk(error),
    }
}

// `path` without the archive's top folder, by plain names alone.
fn inside(path: &Path, root: &str) -> Result<PathBuf, InstallError> {
    let mut names = path
        .components()
        .filter(|part| *part != Component::CurDir)
        .map(|part| match part {
            Component::Normal(name) => Ok(name),
            Component::Prefix(_)
            | Component::RootDir
            | Component::CurDir
            | Component::ParentDir => Err(refused(ArchiveFault::PathEscapes)),
        });
    match names.next().transpose()? {
        Some(top) if top == root => names.collect(),
        _ => Err(refused(ArchiveFault::PathEscapes)),
    }
}

fn link_target<R: Read>(entry: &tar::Entry<'_, R>) -> Result<PathBuf, InstallError> {
    entry
        .link_name()
        .map_err(unreadable)?
        .map(|target| target.into_owned())
        .ok_or(InstallError::ArchiveUnreadable)
}

fn make_parent(path: &Path) -> Result<(), InstallError> {
    match path.parent() {
        Some(parent) => fs::create_dir_all(parent).map_err(written),
        None => Ok(()),
    }
}

fn write_file(from: &mut impl Read, path: &Path, mode: u32) -> Result<(), InstallError> {
    make_parent(path)?;
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(if mode & 0o111 == 0 { 0o644 } else { 0o755 });
    }
    #[cfg(not(unix))]
    let _ = mode;
    let mut file = options.open(path).map_err(written)?;
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let read = match from.read(&mut buffer) {
            Ok(0) => return file.sync_all().map_err(InstallError::disk),
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(unreadable(error)),
        };
        file.write_all(&buffer[..read])
            .map_err(InstallError::disk)?;
    }
}

#[cfg(unix)]
fn symlink(target: &Path, path: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(target, path)
}

// Toolchains are installed on Linux alone.
#[cfg(not(unix))]
fn symlink(_: &Path, _: &Path) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

// Whether following the link at `path`, and every link on its way, never
// leaves the folder the paths are in.
fn stays_inside(links: &BTreeMap<PathBuf, PathBuf>, path: &Path) -> bool {
    enum Step {
        Up,
        Into(OsString),
    }
    // The steps of `target`, last first; none when it is absolute.
    fn steps(target: &Path) -> Option<Vec<Step>> {
        target
            .components()
            .rev()
            .filter(|part| *part != Component::CurDir)
            .map(|part| match part {
                Component::Normal(name) => Some(Step::Into(name.to_owned())),
                Component::ParentDir => Some(Step::Up),
                Component::CurDir | Component::RootDir | Component::Prefix(_) => None,
            })
            .collect()
    }

    let mut at = PathBuf::new();
    let mut todo = path.components().rev().fold(Vec::new(), |mut todo, part| {
        todo.push(Step::Into(part.as_os_str().to_owned()));
        todo
    });
    let mut hops = 0;
    while let Some(step) = todo.pop() {
        match step {
            Step::Up => {
                if !at.pop() {
                    return false;
                }
            }
            Step::Into(name) => {
                at.push(name);
                if let Some(target) = links.get(&at) {
                    hops += 1;
                    let Some(steps) = steps(target).filter(|_| hops <= MAX_LINK_HOPS) else {
                        return false;
                    };
                    at.pop();
                    todo.extend(steps);
                }
            }
        }
    }
    true
}
