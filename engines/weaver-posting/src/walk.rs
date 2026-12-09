// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The plan's walk over a job's inputs: every file under them, the name it is
// posted and described under, its size and its modified time. Only
// directory entries are read.
//
// A file's name is its path relative to the job's base folder, with `/`
// between its parts; a job of one file uses the file's bare name, and is
// still read from its path. Files are
// in path order (byte order of the name). Empty files and empty folders are
// listed apart: PAR2 cannot describe either, and they are not posted.

use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use thiserror::Error;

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
    // Where the file is read from, inside the job's base folder.
    pub path: PathBuf,
    // The name it is posted and described under.
    pub name: String,
    pub size: u64,
    pub modified: FileTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Walked {
    // Files with bytes, in path order.
    pub files: Vec<WalkedFile>,
    // Names of files with no bytes, in path order.
    pub empty_files: Vec<String>,
    // Names of folders with no entry, in path order.
    pub empty_dirs: Vec<String>,
}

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
    #[error("{path} has a name that is not UTF-8")]
    NotUtf8 { path: PathBuf },
    #[error("{name:?} has a character an NZB cannot hold")]
    ForbiddenCharacter { name: String },
    #[error("{name} is named by two inputs")]
    Duplicate { name: String },
    #[error("{name:?} is not a name of plain parts joined by /")]
    NotPlainName { name: String },
    #[error("the job has more than {MAX_JOB_FILES} files and folders")]
    TooManyFiles,
}

// The most entries a job may list: files, empty files and empty folders
// together. A plan at the bound encodes under `MAX_RESUME_BYTES`
// (16,777,216) with room to spare for 255-byte names: a file's entry is
// 4 (name length) + 255 + 1 (read path option) + 8 (size) + 8 + 4
// (modified) = 280 bytes, an empty file's or folder's 4 + 255 = 259, so
// 20,000 entries take at most 20,000 x 280 = 5,600,000 bytes (a read path
// is saved only for a job's one file). Each file's checkpoint then takes at
// least 4 (bitmap length) + 5 (bitmap header) + 4 (exception count) +
// 1 + 8 (first accepted) = 22 bytes, 440,000 in all, which leaves about
// 10.7 MB for the delivered bits (one per article), exceptions, settings
// and the recovery list.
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
    if name.chars().any(forbidden) {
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

// Walk `inputs`, each a file or folder inside `base` (a relative input is
// taken from `base`).
pub fn walk_inputs(base: &Path, inputs: &[PathBuf]) -> Result<Walked, WalkError> {
    if inputs.is_empty() {
        return Err(WalkError::NoInputs);
    }
    let mut walked = Walked::default();
    // Folders still to read, with their names.
    let mut folders: Vec<(PathBuf, String)> = Vec::new();
    for input in inputs {
        let path = if input.is_absolute() {
            input.clone()
        } else {
            base.join(input)
        };
        let name = relative_name(base, &path)?;
        if name.is_empty() {
            folders.push((path, name));
        } else {
            refuse_linked_folders(base, &name)?;
            visit(path, name, &mut walked, &mut folders)?;
        }
        while let Some((folder, name)) = folders.pop() {
            let entries = std::fs::read_dir(&folder).map_err(|source| WalkError::Unreadable {
                path: folder.clone(),
                source,
            })?;
            let mut any = false;
            for entry in entries {
                let entry = entry.map_err(|source| WalkError::Unreadable {
                    path: folder.clone(),
                    source,
                })?;
                any = true;
                let path = entry.path();
                let Some(part) = entry.file_name().to_str().map(str::to_owned) else {
                    return Err(WalkError::NotUtf8 { path });
                };
                let child = if name.is_empty() {
                    part
                } else {
                    format!("{name}/{part}")
                };
                visit(path, child, &mut walked, &mut folders)?;
                check_job_size(&walked)?;
            }
            if !any && !name.is_empty() {
                walked.empty_dirs.push(name);
                check_job_size(&walked)?;
            }
        }
        check_job_size(&walked)?;
    }

    walked.files.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    walked.empty_files.sort_unstable();
    walked.empty_dirs.sort_unstable();
    if let Some(name) = duplicate_name(&walked.files, &walked.empty_files) {
        return Err(WalkError::Duplicate { name });
    }
    walked.empty_dirs.dedup();

    if let [only] = &mut walked.files[..]
        && walked.empty_files.is_empty()
        && walked.empty_dirs.is_empty()
        && let Some((_, bare)) = only.name.rsplit_once('/')
    {
        only.name = bare.to_owned();
    }
    Ok(walked)
}

// Why a walked file was not opened.
#[derive(Debug)]
pub(crate) enum OpenWalkedError {
    // A regular file, no longer of the walked size: a changed input.
    SizeChanged { found: u64 },
    // Not opened, or not a regular file.
    Io(std::io::Error),
}

// Open a walked file to read it, confirming from the open handle that it is
// still a regular file of the `size` the walk found.
pub(crate) fn open_walked(path: &Path, size: u64) -> Result<std::fs::File, OpenWalkedError> {
    #[cfg(test)]
    crate::driver::read_log::opened(path);
    let file = std::fs::File::open(path).map_err(OpenWalkedError::Io)?;
    let metadata = file.metadata().map_err(OpenWalkedError::Io)?;
    if !metadata.file_type().is_file() {
        return Err(OpenWalkedError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "not a regular file",
        )));
    }
    if metadata.len() != size {
        return Err(OpenWalkedError::SizeChanged {
            found: metadata.len(),
        });
    }
    Ok(file)
}

// Refuse an input reached through a symbolic link: each folder between
// `base` and the input named `name` (the input itself is checked when it is
// visited).
fn refuse_linked_folders(base: &Path, name: &str) -> Result<(), WalkError> {
    let mut path = base.to_path_buf();
    let Some((folders, _)) = name.rsplit_once('/') else {
        return Ok(());
    };
    for part in folders.split('/') {
        path.push(part);
        let metadata =
            std::fs::symlink_metadata(&path).map_err(|source| WalkError::Unreadable {
                path: path.clone(),
                source,
            })?;
        if metadata.file_type().is_symlink() {
            return Err(WalkError::Symlink { path });
        }
    }
    Ok(())
}

// Record a file, or queue a folder to read.
fn visit(
    path: PathBuf,
    name: String,
    walked: &mut Walked,
    folders: &mut Vec<(PathBuf, String)>,
) -> Result<(), WalkError> {
    match check_name(&name) {
        Ok(()) => {}
        Err(NameError::Forbidden) => return Err(WalkError::ForbiddenCharacter { name }),
        Err(NameError::Empty | NameError::Part) => return Err(WalkError::NotPlainName { name }),
    }
    let metadata = std::fs::symlink_metadata(&path).map_err(|source| WalkError::Unreadable {
        path: path.clone(),
        source,
    })?;
    let kind = metadata.file_type();
    if kind.is_symlink() {
        return Err(WalkError::Symlink { path });
    }
    if kind.is_dir() {
        folders.push((path, name));
        return Ok(());
    }
    if !kind.is_file() {
        return Err(WalkError::NotFileOrFolder { path });
    }
    if metadata.len() == 0 {
        walked.empty_files.push(name);
        return Ok(());
    }
    let modified = metadata
        .modified()
        .map_err(|source| WalkError::Unreadable {
            path: path.clone(),
            source,
        })?;
    walked.files.push(WalkedFile {
        path,
        name,
        size: metadata.len(),
        modified: FileTime::of(modified),
    });
    Ok(())
}

// `path` relative to `base`, its parts joined with `/`; empty for `base`
// itself.
fn relative_name(base: &Path, path: &Path) -> Result<String, WalkError> {
    let outside = || WalkError::OutsideBase {
        path: path.to_path_buf(),
    };
    let relative = path.strip_prefix(base).map_err(|_| outside())?;
    let mut name = String::new();
    for component in relative.components() {
        let Component::Normal(part) = component else {
            return Err(outside());
        };
        let Some(part) = part.to_str() else {
            return Err(WalkError::NotUtf8 {
                path: path.to_path_buf(),
            });
        };
        if !name.is_empty() {
            name.push('/');
        }
        name.push_str(part);
    }
    Ok(name)
}

// A character XML 1.0 cannot hold, or a control character.
fn forbidden(c: char) -> bool {
    c.is_control() || c == '\u{fffe}' || c == '\u{ffff}'
}

#[cfg(test)]
pub(crate) mod tests;
