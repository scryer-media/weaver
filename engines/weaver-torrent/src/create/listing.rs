// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The files a new torrent is made of: one file, or every file below a
//! folder.

use std::path::{Path, PathBuf};

use super::CreateError;

/// One file of the source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceFile {
    /// Its path below the source folder, one name per component; empty
    /// when the source is this one file.
    pub path: Vec<String>,
    /// Where it is read from.
    pub disk: PathBuf,
    pub length: u64,
    /// When it last changed, in milliseconds since the Unix epoch, when
    /// the filesystem says.
    pub modified_ms: Option<i64>,
    /// The attributes its `attr` key carries.
    pub attrs: FileAttrs,
}

/// A file's `attr` flags other than padding (BEP 47).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FileAttrs {
    pub hidden: bool,
    pub executable: bool,
}

impl FileAttrs {
    /// What libtorrent `list_files` reads from a file's status: executable
    /// when its owner may run it (Unix), hidden when it carries the hidden
    /// attribute (Windows).
    fn of(meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            Self {
                hidden: false,
                executable: meta.permissions().mode() & 0o100 != 0,
            }
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            const FILE_ATTRIBUTE_HIDDEN: u32 = 0x2;
            Self {
                hidden: meta.file_attributes() & FILE_ATTRIBUTE_HIDDEN != 0,
                executable: false,
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = meta;
            Self::default()
        }
    }
}

pub(super) fn modified_ms(modified: std::io::Result<std::time::SystemTime>) -> Option<i64> {
    let since = modified.ok()?.duration_since(std::time::UNIX_EPOCH).ok()?;
    i64::try_from(since.as_millis()).ok()
}

/// What a torrent is made of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listing {
    /// The torrent's name: the source's own name.
    pub name: String,
    /// Whether the source is a single file, which makes a single-file
    /// torrent. A folder makes a multi-file torrent even when it holds one
    /// file.
    pub single_file: bool,
    /// The folder the source lies in, where a client that seeds it saves
    /// the torrent.
    pub save_path: PathBuf,
    /// The files, in no particular order.
    pub files: Vec<SourceFile>,
}

impl Listing {
    /// The bytes of payload, before padding.
    pub fn total(&self) -> u64 {
        self.files.iter().map(|f| f.length).sum()
    }
}

/// The files of `source`: the file itself, or every file below the folder.
/// With `ignore_dotfiles` a name that starts with a dot is left out, with
/// all below it, and a single file so named leaves nothing. A symbolic
/// link is read as what it leads to, which must lie inside the source; a
/// name that is not UTF-8 is refused. A single file carries the attributes
/// libtorrent `list_files` gives it; the files of a folder carry none, as
/// qBittorrent lists them by name and size only.
pub fn list_source(source: &Path, ignore_dotfiles: bool) -> Result<Listing, CreateError> {
    let meta = std::fs::metadata(source).map_err(|e| CreateError::io(source, e))?;
    let name = utf8_name(source)?;
    let save_path = source
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    if meta.is_file() {
        if ignore_dotfiles && name.starts_with('.') {
            return Err(CreateError::AllFiltered);
        }
        return Ok(Listing {
            name,
            single_file: true,
            save_path,
            files: vec![SourceFile {
                path: Vec::new(),
                disk: source.to_path_buf(),
                length: meta.len(),
                modified_ms: modified_ms(meta.modified()),
                attrs: FileAttrs::of(&meta),
            }],
        });
    }
    if !meta.is_dir() {
        return Err(CreateError::NotAFile(source.to_path_buf()));
    }
    let root = std::fs::canonicalize(source).map_err(|e| CreateError::io(source, e))?;
    let mut files = Vec::new();
    let mut walk = walkdir::WalkDir::new(source)
        .min_depth(1)
        .follow_links(true)
        .sort_by_file_name()
        .into_iter();
    while let Some(entry) = walk.next() {
        let entry = entry.map_err(|e| walk_error(source, e))?;
        let disk = entry.path();
        let name = utf8_name(disk)?;
        if ignore_dotfiles && name.starts_with('.') {
            if entry.file_type().is_dir() {
                walk.skip_current_dir();
            }
            continue;
        }
        if entry.path_is_symlink() {
            let target = std::fs::canonicalize(disk).map_err(|e| CreateError::io(disk, e))?;
            if !target.starts_with(&root) {
                return Err(CreateError::LinkOutside(disk.to_path_buf()));
            }
        }
        let kind = entry.file_type();
        if kind.is_dir() {
            continue;
        }
        if !kind.is_file() {
            return Err(CreateError::NotAFile(disk.to_path_buf()));
        }
        let path = disk
            .strip_prefix(source)
            .map_err(|_| CreateError::NotAFile(disk.to_path_buf()))?
            .components()
            .map(|c| {
                c.as_os_str()
                    .to_str()
                    .map(str::to_owned)
                    .ok_or_else(|| CreateError::NotUtf8(disk.to_path_buf()))
            })
            .collect::<Result<Vec<String>, _>>()?;
        let meta = entry.metadata().map_err(|e| walk_error(source, e))?;
        files.push(SourceFile {
            path,
            disk: disk.to_path_buf(),
            length: meta.len(),
            modified_ms: modified_ms(meta.modified()),
            attrs: FileAttrs::default(),
        });
    }
    if files.is_empty() {
        return Err(if ignore_dotfiles {
            CreateError::AllFiltered
        } else {
            CreateError::NoFiles
        });
    }
    Ok(Listing {
        name,
        single_file: false,
        save_path,
        files,
    })
}

// A walk that failed and gave no cause of its own.
#[derive(Debug, thiserror::Error)]
#[error("walk failed")]
struct WalkFailed;

/// A walk's error: a link that leads to a folder above it, or a read that
/// failed.
fn walk_error(source: &Path, e: walkdir::Error) -> CreateError {
    if e.loop_ancestor().is_some() {
        return CreateError::LinkLoop(e.path().unwrap_or(source).to_path_buf());
    }
    let path = e.path().unwrap_or(source).to_path_buf();
    let io = e
        .into_io_error()
        .unwrap_or_else(|| std::io::Error::other(WalkFailed));
    CreateError::Io { path, source: io }
}

/// The last component of `path`, which must be UTF-8.
fn utf8_name(path: &Path) -> Result<String, CreateError> {
    let name = path
        .file_name()
        .ok_or_else(|| CreateError::NotAFile(path.to_path_buf()))?;
    name.to_str()
        .map(str::to_owned)
        .ok_or_else(|| CreateError::NotUtf8(path.to_path_buf()))
}
