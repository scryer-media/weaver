// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The plan's walk over a job's inputs: every file under them, its names,
// its size and its modified time. Only directory entries are read.
//
// A file's set name is its path below the input it was picked under, with
// `/` between its parts, and never names anything above that input:
//
// - a picked file is its bare name;
// - with one input, a picked folder's files are named from inside it;
// - with several, a picked folder's files are named from the folder, its
//   own name first.
//
// A file is still read from its own place. Files are in byte order of the set
// name. Empty files and empty folders are listed apart: PAR2 cannot describe
// either, and they are not posted. Files and folders an operating system
// keeps beside the payload (see `is_os_metadata`) are left out, a folder
// with all it holds, and listed.

use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use thiserror::Error;

use crate::files::{Entry, EntryKind, SourceFile, SourceFiles};

// A modified time, to the nanosecond, as seconds and nanoseconds from the
// Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileTime {
    pub secs: i64,
    pub nanos: u32,
}

impl FileTime {
    pub fn of(time: SystemTime) -> Self {
        match time.duration_since(UNIX_EPOCH) {
            Ok(after) => Self {
                secs: i64::try_from(after.as_secs()).unwrap_or(i64::MAX),
                nanos: after.subsec_nanos(),
            },
            Err(before) => {
                let before = before.duration();
                let secs = i64::try_from(before.as_secs()).unwrap_or(i64::MAX);
                if before.subsec_nanos() == 0 {
                    Self {
                        secs: -secs,
                        nanos: 0,
                    }
                } else {
                    Self {
                        secs: -secs - 1,
                        nanos: 1_000_000_000 - before.subsec_nanos(),
                    }
                }
            }
        }
    }
}

// One file of the job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalkedFile {
    // Where the file is read from, below the folder it is in: the job's
    // base folder, or its staging folder for a file it made.
    pub path: PathBuf,
    // Its set name: what its recovery sets and archive name it.
    pub name: String,
    // Its posted name: what its articles and NZB entry name it.
    pub posted: String,
    pub size: u64,
    pub modified: FileTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Walked {
    // Files with bytes, in name order.
    pub files: Vec<WalkedFile>,
    // Names of files with no bytes, in name order.
    pub empty_files: Vec<String>,
    // Where each of `empty_files` is, below the job's base folder.
    pub empty_paths: Vec<PathBuf>,
    // Names of folders with no entry, in name order.
    pub empty_dirs: Vec<String>,
    // The names as read, beside the three lists.
    pub(crate) raw: RawNames,
    // The operating system's own entries, not walked.
    pub left_out: LeftOut,
}

// The most left-out entries a plan lists.
pub const MAX_LISTED_LEFT_OUT: usize = 20;

// The entries the walk left out: the first `MAX_LISTED_LEFT_OUT`, each by
// its path as the job would name it (bytes that are not UTF-8 shown as
// U+FFFD, cut for display), in the order they were found, and how many.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LeftOut {
    pub listed: Vec<String>,
    pub count: usize,
}

impl LeftOut {
    fn add(&mut self, raw: &[u8]) {
        if self.listed.len() < MAX_LISTED_LEFT_OUT {
            self.listed
                .push(crate::names::listed(&String::from_utf8_lossy(raw)));
        }
        self.count += 1;
    }
}

// Names an operating system gives entries of its own beside a user's files,
// matched without regard to ASCII case. A name starting `._` is one too.
const OS_METADATA_NAMES: [&[u8]; 15] = [
    b".DS_Store",
    b"Thumbs.db",
    b"ehthumbs.db",
    b"desktop.ini",
    b".directory",
    b"Icon\r",
    b".localized",
    b".Spotlight-V100",
    b".Trashes",
    b".fseventsd",
    b".TemporaryItems",
    b".AppleDouble",
    b".apdisk",
    b"$RECYCLE.BIN",
    b"System Volume Information",
];

// Whether `name`, one part of a path, is an operating system's own entry.
pub fn is_os_metadata(name: &[u8]) -> bool {
    name.starts_with(b"._")
        || OS_METADATA_NAMES
            .iter()
            .any(|known| known.eq_ignore_ascii_case(name))
}

// Names as read: each its relative path's parts as the platform gives them
// (bytes on Unix, UTF-8 elsewhere), joined by `/`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct RawNames {
    pub files: Vec<Vec<u8>>,
    pub empty_files: Vec<Vec<u8>>,
    pub empty_dirs: Vec<Vec<u8>>,
}

// A path is the input as given, or one below the job's base folder.
#[derive(Debug, Error)]
pub enum WalkError {
    #[error("the job has no input")]
    NoInputs,
    #[error("{path} is not inside the job's folder")]
    OutsideBase { path: PathBuf },
    #[error("{path}: {source}")]
    Unreadable {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("{path} is a symbolic link")]
    Symlink { path: PathBuf },
    #[error("{path} is neither a file nor a folder")]
    NotFileOrFolder { path: PathBuf },
    // Only where a name is not Unicode text: elsewhere than Unix.
    #[error("{path} has a name that is not UTF-8")]
    NotUtf8 { path: PathBuf },
    #[error("{name} is named by two inputs")]
    Duplicate { name: String },
    #[error("{path} is under two inputs")]
    Overlap { path: PathBuf },
    #[error("{path} is an operating system's own file or folder, not one to post")]
    OsMetadata { path: PathBuf },
    #[error("the job has more than {MAX_JOB_FILES} files and folders")]
    TooManyFiles,
}

// The most entries a job may list: files, empty files and empty folders
// together. A plan at the bound encodes under `MAX_RESUME_BYTES`
// (16,777,216) for 255-byte names: a file's entry is 4 (set name length) +
// 255 + 1 (posted name option) + 4 + 255 (a posted name, saved only when it
// is not the set name's last part) + 1 (read path option) + 4 + 255 (a read
// path, saved only for a file not read from its set name below the plan's
// root) + 8 (size) + 8 + 4 (modified) = 795 bytes, an empty file's 4 + 255
// and as much again for its read path with its 4-byte index, an empty
// folder's 4 + 255, so 20,000 entries take at most 20,000 x 795 =
// 15,900,000 bytes, and the listed renames at most 20 x (4 + 243 + 1 + 4 +
// 243 + 4 + 243 + 1) = 14,860 more. A checkpoint is a value of its own:
// each file's takes at least 4 (bitmap length) + 5 (bitmap header) + 4
// (exception count) + 1 + 8 (first accepted) = 22 bytes, 440,000 in all,
// which leaves about 16 MB for the delivered bits (one per article),
// exceptions and the recovery list.
pub const MAX_JOB_FILES: usize = 20_000;

// Why a name read from a plan is not one the walk could have made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum NameError {
    #[error("the name is empty")]
    Empty,
    #[error("a part of the name is empty, `.`, `..` or not a plain name")]
    Part,
    #[error("the name has a character an NZB cannot hold")]
    Forbidden,
}

// Whether `name` is a name the walk makes: not empty, its parts joined by
// `/`, each part one plain path component (not empty, `.` or `..`, and no
// separator or prefix of this platform), and no character an NZB cannot
// hold. Joined to the base, such a name stays inside it.
pub fn check_name(name: &str) -> Result<(), NameError> {
    if name.is_empty() {
        return Err(NameError::Empty);
    }
    if name.chars().any(crate::names::forbidden) {
        return Err(NameError::Forbidden);
    }
    for part in name.split('/') {
        let mut components = Path::new(part).components();
        let plain = matches!(
            (components.next(), components.next()),
            (Some(Component::Normal(only)), None) if only == part
        );
        if !plain {
            return Err(NameError::Part);
        }
    }
    Ok(())
}

// A name two of a job's files share, empty files counted.
pub(crate) fn duplicate_name(files: &[WalkedFile], empty_files: &[String]) -> Option<String> {
    let names = files.iter().map(|file| &file.name);
    let mut all: Vec<&String> = names.chain(empty_files).collect();
    all.sort_unstable();
    all.windows(2)
        .find(|pair| pair[0] == pair[1])
        .map(|pair| pair[0].clone())
}

// Refuse a job past `MAX_JOB_FILES` entries.
pub fn check_job_size(walked: &Walked) -> Result<(), WalkError> {
    let entries = walked.files.len() + walked.empty_files.len() + walked.empty_dirs.len();
    if entries > MAX_JOB_FILES {
        return Err(WalkError::TooManyFiles);
    }
    Ok(())
}

// Walk `inputs`, each the path below `source` of a file or folder, or an
// empty path for the folder itself. Names are cleaned by the rules every job takes
// (`names::Rules::BASIC`); `plan_job` names them again for its settings.
pub fn walk_inputs(source: &dyn SourceFiles, inputs: &[PathBuf]) -> Result<Walked, WalkError> {
    if inputs.is_empty() {
        return Err(WalkError::NoInputs);
    }
    let single = inputs.len() == 1;
    let mut found = Found::default();
    let mut left_out = LeftOut::default();
    // Folders still to read, with their names.
    let mut folders: Vec<(PathBuf, Vec<u8>)> = Vec::new();
    for input in inputs {
        let path = plain_name(input)?;
        let is_base = path.as_os_str().is_empty();
        // The input's own name: what its entries are named from when the
        // job has several inputs.
        let named = if is_base { source.base() } else { &path };
        let own = match named.file_name() {
            Some(part) => raw_part(part, &path)?,
            None => Vec::new(),
        };
        if is_os_metadata(&own) {
            return Err(WalkError::OsMetadata { path });
        }
        if is_base {
            folders.push((path, if single { Vec::new() } else { own }));
        } else {
            refuse_linked_folders(source, &path)?;
            let entry = source.look(&path);
            visit(path, entry, own, &mut found, &mut folders)?;
            // One picked folder: its entries are named from inside it.
            if single && let Some((_, name)) = folders.last_mut() {
                name.clear();
            }
        }
        while let Some((folder, name)) = folders.pop() {
            let unreadable = |source| WalkError::Unreadable {
                path: folder.clone(),
                source,
            };
            let entries = source.list(&folder).map_err(unreadable)?;
            let mut any = false;
            for entry in entries {
                let listed = entry.map_err(unreadable)?;
                let path = folder.join(&listed.name);
                let part = raw_part(&listed.name, &path)?;
                let child = if name.is_empty() {
                    part
                } else {
                    let mut child = name.clone();
                    child.push(b'/');
                    child.extend_from_slice(&part);
                    child
                };
                if is_os_metadata(last_part(&child)) {
                    left_out.add(&child);
                    continue;
                }
                // A folder that holds only what is left out is empty.
                any = true;
                visit(path, listed.entry, child, &mut found, &mut folders)?;
                found.check_size()?;
            }
            if !any && !name.is_empty() {
                found.empty_dirs.push(name);
                found.check_size()?;
            }
        }
        found.check_size()?;
    }

    found.files.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    found.empty_files.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    found.empty_dirs.sort_unstable();
    found.empty_dirs.dedup();
    let mut all: Vec<&[u8]> = found
        .files
        .iter()
        .map(|(raw, _)| raw.as_slice())
        .chain(found.empty_files.iter().map(|(raw, _)| raw.as_slice()))
        .collect();
    all.sort_unstable();
    if let Some(pair) = all.windows(2).find(|pair| pair[0] == pair[1]) {
        return Err(WalkError::Duplicate {
            name: String::from_utf8_lossy(pair[0]).into_owned(),
        });
    }
    // A file reached through two inputs, one inside the other.
    let mut paths: Vec<&Path> = found
        .files
        .iter()
        .map(|(_, file)| file.path.as_path())
        .chain(found.empty_files.iter().map(|(_, path)| path.as_path()))
        .collect();
    paths.sort_unstable();
    if let Some(pair) = paths.windows(2).find(|pair| pair[0] == pair[1]) {
        return Err(WalkError::Overlap {
            path: pair[0].to_path_buf(),
        });
    }

    let mut walked = Walked {
        left_out,
        ..Walked::default()
    };
    for (raw, file) in found.files {
        walked.raw.files.push(raw);
        walked.files.push(file);
    }
    for (raw, path) in found.empty_files {
        walked.raw.empty_files.push(raw);
        walked.empty_paths.push(path);
    }
    walked.raw.empty_dirs = found.empty_dirs;
    crate::names::name_walked(&mut walked, crate::names::Rules::BASIC);
    Ok(walked)
}

// What the walk found, each entry by its name as read.
#[derive(Default)]
struct Found {
    files: Vec<(Vec<u8>, WalkedFile)>,
    empty_files: Vec<(Vec<u8>, PathBuf)>,
    empty_dirs: Vec<Vec<u8>>,
}

impl Found {
    fn check_size(&self) -> Result<(), WalkError> {
        let entries = self.files.len() + self.empty_files.len() + self.empty_dirs.len();
        if entries > MAX_JOB_FILES {
            return Err(WalkError::TooManyFiles);
        }
        Ok(())
    }
}

// The last part of a name as read.
fn last_part(name: &[u8]) -> &[u8] {
    name.rsplit(|byte| *byte == b'/').next().unwrap_or(name)
}

// A part of a path as the walk names it: its bytes on Unix; elsewhere its
// UTF-8 text, and a part that is not is refused.
#[cfg(unix)]
fn raw_part(part: &std::ffi::OsStr, _path: &Path) -> Result<Vec<u8>, WalkError> {
    use std::os::unix::ffi::OsStrExt;
    Ok(part.as_bytes().to_vec())
}

#[cfg(not(unix))]
fn raw_part(part: &std::ffi::OsStr, path: &Path) -> Result<Vec<u8>, WalkError> {
    part.to_str()
        .map(|part| part.as_bytes().to_vec())
        .ok_or_else(|| WalkError::NotUtf8 {
            path: path.to_path_buf(),
        })
}

// Why a walked file was not opened.
#[derive(Debug)]
pub(crate) enum OpenWalkedError {
    // A regular file, no longer of the walked size: a changed input.
    SizeChanged { found: u64 },
    // Not opened, or not a regular file.
    Io(std::io::Error),
}

// Open a walked file to read it, confirming from the open file that it is
// still a regular file of the `size` the walk found.
pub(crate) fn open_walked(
    files: &dyn SourceFiles,
    name: &Path,
    size: u64,
) -> Result<Box<dyn SourceFile>, OpenWalkedError> {
    #[cfg(test)]
    crate::driver::read_log::opened(&files.base().join(name));
    let file = files.open(name).map_err(OpenWalkedError::Io)?;
    let entry = file.entry().map_err(OpenWalkedError::Io)?;
    if entry.kind != EntryKind::File {
        return Err(OpenWalkedError::Io(not_a_file()));
    }
    if entry.len != size {
        return Err(OpenWalkedError::SizeChanged { found: entry.len });
    }
    Ok(file)
}

pub(crate) fn not_a_file() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        crate::files::SourceFault::NotAFile,
    )
}

// Refuse an input reached through a symbolic link: each folder between the
// job's folder and the input at `path` (the input itself is checked when it
// is visited).
fn refuse_linked_folders(source: &dyn SourceFiles, path: &Path) -> Result<(), WalkError> {
    let Some(folders) = path.parent() else {
        return Ok(());
    };
    let mut at = PathBuf::new();
    for part in folders.components() {
        at.push(part);
        let entry = source.look(&at).map_err(|source| WalkError::Unreadable {
            path: at.clone(),
            source,
        })?;
        if entry.kind == EntryKind::Link {
            return Err(WalkError::Symlink { path: at });
        }
    }
    Ok(())
}

// Record a file, or queue a folder to read.
fn visit(
    path: PathBuf,
    entry: std::io::Result<Entry>,
    name: Vec<u8>,
    found: &mut Found,
    folders: &mut Vec<(PathBuf, Vec<u8>)>,
) -> Result<(), WalkError> {
    let unreadable = |source| WalkError::Unreadable {
        path: path.clone(),
        source,
    };
    let entry = entry.map_err(unreadable)?;
    match entry.kind {
        EntryKind::Link => return Err(WalkError::Symlink { path }),
        EntryKind::Folder => {
            folders.push((path, name));
            return Ok(());
        }
        EntryKind::Other => return Err(WalkError::NotFileOrFolder { path }),
        EntryKind::File => {}
    }
    if entry.len == 0 {
        found.empty_files.push((name, path));
        return Ok(());
    }
    let modified = entry.modified().map_err(unreadable)?;
    found.files.push((
        name,
        WalkedFile {
            path,
            name: String::new(),
            posted: String::new(),
            size: entry.len,
            modified: FileTime::of(modified),
        },
    ));
    Ok(())
}

// An input's path below the job's folder, its parts all plain names; empty
// for the folder itself.
fn plain_name(input: &Path) -> Result<PathBuf, WalkError> {
    let mut name = PathBuf::new();
    for component in input.components() {
        match component {
            Component::Normal(part) => {
                raw_part(part, input)?;
                name.push(part);
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(WalkError::OutsideBase {
                    path: input.to_path_buf(),
                });
            }
        }
    }
    Ok(name)
}

#[cfg(test)]
pub(crate) mod tests;
