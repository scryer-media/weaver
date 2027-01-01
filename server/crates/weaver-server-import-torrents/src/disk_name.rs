// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What qBittorrent adds to the name of a file on disk.

const UNFINISHED_SUFFIX: &str = ".!qB";
const UNWANTED_FOLDER: &str = ".unwanted";

/// A file's path in the torrent, and what its path on disk had added to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskName {
    pub path: String,
    pub mark: DiskMark,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DiskMark {
    /// The path is as it was.
    None,
    /// `.!qB` at its end: the file was not finished.
    Unfinished,
    /// In a folder `.unwanted`: the file was not to be downloaded.
    Unwanted,
    UnfinishedAndUnwanted,
}

/// Reads a path of [`ImportedTorrent::renamed_files`]. The suffix counts in
/// any case, and only `.unwanted` right above the file does. A path has the
/// separators of the system it was saved on.
///
/// [`ImportedTorrent::renamed_files`]: crate::ImportedTorrent::renamed_files
pub fn read_disk_name(on_disk: &str) -> DiskName {
    let (folder, file) = split(on_disk);
    let finished = file
        .len()
        .checked_sub(UNFINISHED_SUFFIX.len())
        .filter(|&end| end > 0)
        .and_then(|end| file.split_at_checked(end))
        .filter(|(_, suffix)| suffix.eq_ignore_ascii_case(UNFINISHED_SUFFIX))
        .map(|(name, _)| name);
    let wanted = folder
        .strip_suffix(['/', '\\'])
        .map(split)
        .filter(|&(_, name)| name == UNWANTED_FOLDER)
        .map(|(above, _)| above);
    DiskName {
        path: [wanted.unwrap_or(folder), finished.unwrap_or(file)].concat(),
        mark: match (finished.is_some(), wanted.is_some()) {
            (false, false) => DiskMark::None,
            (true, false) => DiskMark::Unfinished,
            (false, true) => DiskMark::Unwanted,
            (true, true) => DiskMark::UnfinishedAndUnwanted,
        },
    }
}

/// A path up to its last separator, which is kept, and what follows it.
fn split(path: &str) -> (&str, &str) {
    path.split_at(path.rfind(['/', '\\']).map_or(0, |at| at + 1))
}
