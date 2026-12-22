// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The files a send takes from a job's delivered folder.

use std::io::{Read as _, Seek as _};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use weaver_server_jobs::jobs::dir_markers::{OUTPUT_DIR_MARKER, WORKING_DIR_MARKER};
use weaver_server_jobs::jobs::working_dir::WORKING_DIR_MARKER_UPGRADE;

use crate::pipeline::completion::finalize::output::metadata_is_link_or_reparse;
use crate::shares::{NamePolicy, NameRefused, SendFailure, ShareName, SharePath};

#[derive(Debug, Clone)]
pub(super) struct SourceFile {
    // Relative to the job's folder and "/"-separated.
    pub(super) rel: String,
    // The same path, as names the share can hold.
    pub(super) names: Vec<ShareName>,
    pub(super) path: PathBuf,
    pub(super) size: u64,
    pub(super) modified: Option<SystemTime>,
}

impl SourceFile {
    pub(super) fn under(&self, folder: &SharePath) -> SharePath {
        self.names
            .iter()
            .fold(folder.clone(), |path, name| path.join(name))
    }
}

// Every regular file under `root`, in a stable order. Links and Weaver's own
// markers are not among them, and neither is what a link leads to. A name the
// share cannot hold is refused here, before anything is sent. Blocking.
pub(super) fn walk(root: &Path) -> Result<Vec<SourceFile>, SendFailure> {
    let unread = |file: &str| SendFailure::LocalRead {
        file: if file.is_empty() {
            root.file_name()
                .unwrap_or(root.as_os_str())
                .to_string_lossy()
                .into_owned()
        } else {
            file.to_string()
        },
    };
    let metadata = std::fs::symlink_metadata(root).map_err(|_| unread(""))?;
    if metadata_is_link_or_reparse(&metadata) || !metadata.is_dir() {
        return Err(unread(""));
    }
    let mut files = Vec::new();
    let mut folders = vec![(root.to_path_buf(), String::new(), Vec::new())];
    while let Some((folder, folder_rel, folder_names)) = folders.pop() {
        for entry in std::fs::read_dir(&folder).map_err(|_| unread(&folder_rel))? {
            let entry = entry.map_err(|_| unread(&folder_rel))?;
            let name = entry.file_name();
            if name == OUTPUT_DIR_MARKER
                || name == WORKING_DIR_MARKER
                || name == WORKING_DIR_MARKER_UPGRADE
            {
                continue;
            }
            let shown = name.to_string_lossy();
            let rel = if folder_rel.is_empty() {
                shown.clone().into_owned()
            } else {
                format!("{folder_rel}/{shown}")
            };
            let metadata = entry.metadata().map_err(|_| unread(&rel))?;
            if metadata_is_link_or_reparse(&metadata) || !(metadata.is_dir() || metadata.is_file())
            {
                continue;
            }
            let refused = |why| SendFailure::NameInvalid {
                file: rel.clone(),
                why,
            };
            let share_name = name
                .to_str()
                .ok_or(NameRefused::ForbiddenChar(char::REPLACEMENT_CHARACTER))
                .and_then(|name| ShareName::new(name, NamePolicy::Refuse))
                .map_err(refused)?;
            let mut names = folder_names.clone();
            names.push(share_name);
            if metadata.is_dir() {
                folders.push((entry.path(), rel, names));
            } else {
                files.push(SourceFile {
                    rel,
                    names,
                    path: entry.path(),
                    size: metadata.len(),
                    modified: metadata.modified().ok(),
                });
            }
        }
    }
    files.sort_unstable_by(|a, b| a.rel.cmp(&b.rel));
    Ok(files)
}

// A local file read one chunk at a time, each on a thread that may block.
pub(super) struct LocalFile {
    file: std::fs::File,
    chunk: Vec<u8>,
}

impl LocalFile {
    pub(super) async fn open(path: PathBuf, offset: u64) -> std::io::Result<Self> {
        weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
            let mut file = std::fs::File::open(path)?;
            file.seek(std::io::SeekFrom::Start(offset))?;
            Ok(Self {
                file,
                chunk: Vec::new(),
            })
        })
        .await
        .map_err(std::io::Error::other)?
    }

    // Fills the chunk with up to `most` bytes; it is empty at the file's end.
    pub(super) async fn next(mut self, most: u32) -> std::io::Result<Self> {
        weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
            self.chunk.clear();
            (&mut self.file)
                .take(u64::from(most))
                .read_to_end(&mut self.chunk)?;
            Ok(self)
        })
        .await
        .map_err(std::io::Error::other)?
    }

    pub(super) fn chunk(&self) -> &[u8] {
        &self.chunk
    }
}
