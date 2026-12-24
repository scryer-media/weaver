// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The files a send takes from a job's delivered folder.

use std::time::SystemTime;

use weaver_server_disk::store::{Cause, Disk, DiskFile, Location, OpenMode};
use weaver_server_jobs::jobs::dir_markers::{OUTPUT_DIR_MARKER, WORKING_DIR_MARKER};
use weaver_server_jobs::jobs::working_dir::WORKING_DIR_MARKER_UPGRADE;

use crate::shares::{NamePolicy, NameRefused, SendFailure, ShareName, SharePath};

#[derive(Debug, Clone)]
pub(super) struct SourceFile {
    // Relative to the job's folder and "/"-separated.
    pub(super) rel: String,
    // The same path, as names the share can hold.
    pub(super) names: Vec<ShareName>,
    pub(super) path: Location,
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

// A folder's own name, never the path that leads to it.
fn own_name(folder: &Location) -> String {
    folder.file_name().map_or_else(
        || folder.to_string(),
        |name| name.to_string_lossy().into_owned(),
    )
}

// The files `walk` finds under `root`, on a thread that may block.
pub(super) async fn files_under(root: Location) -> Result<Vec<SourceFile>, SendFailure> {
    walked(root, walk).await
}

async fn walked(
    root: Location,
    walk: impl FnOnce(&Location) -> Result<Vec<SourceFile>, SendFailure> + Send + 'static,
) -> Result<Vec<SourceFile>, SendFailure> {
    let file = own_name(&root);
    weaver_server_base::runtime::panic_trap::spawn_blocking(move || walk(&root))
        .await
        .unwrap_or(Err(SendFailure::LocalRead { file }))
}

// Every regular file under `root`, in a stable order. Links and Weaver's own
// markers are not among them, and neither is what a link leads to. A name the
// share cannot hold is refused here, before anything is sent. Blocking.
pub(super) fn walk(root: &Location) -> Result<Vec<SourceFile>, SendFailure> {
    let unread = |file: &str| SendFailure::LocalRead {
        file: if file.is_empty() {
            own_name(root)
        } else {
            file.to_string()
        },
    };
    let disk = Disk::local();
    let stat = disk.stat_entry_blocking(root).map_err(|_| unread(""))?;
    if stat.redirects || !stat.is_folder() {
        return Err(unread(""));
    }
    let mut files = Vec::new();
    let mut folders = vec![(root.clone(), String::new(), Vec::new())];
    while let Some((folder, folder_rel, folder_names)) = folders.pop() {
        for entry in disk
            .list_blocking(&folder)
            .map_err(|_| unread(&folder_rel))?
        {
            let entry = entry.map_err(|_| unread(&folder_rel))?;
            let name = entry.name();
            if *name == *OUTPUT_DIR_MARKER
                || *name == *WORKING_DIR_MARKER
                || *name == *WORKING_DIR_MARKER_UPGRADE
            {
                continue;
            }
            let shown = name.to_string_lossy();
            let rel = if folder_rel.is_empty() {
                shown.clone().into_owned()
            } else {
                format!("{folder_rel}/{shown}")
            };
            let stat = entry.stat_blocking().map_err(|_| unread(&rel))?;
            if stat.redirects || !(stat.is_folder() || stat.is_plain_file()) {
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
            if stat.is_folder() {
                folders.push((entry.at().into_owned(), rel, names));
            } else {
                files.push(SourceFile {
                    rel,
                    names,
                    path: entry.at().into_owned(),
                    size: stat.len,
                    modified: stat.modified,
                });
            }
        }
    }
    files.sort_unstable_by(|a, b| a.rel.cmp(&b.rel));
    Ok(files)
}

// A local file read one chunk at a time, each on a thread that may block.
pub(super) struct LocalFile {
    file: DiskFile,
    // Where the next chunk starts.
    at: u64,
    chunk: Vec<u8>,
}

impl LocalFile {
    pub(super) async fn open(path: Location, offset: u64) -> std::io::Result<Self> {
        weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
            Ok(Self {
                file: Disk::local().open_blocking(&path, OpenMode::Read)?,
                at: offset,
                chunk: Vec::new(),
            })
        })
        .await
        .map_err(std::io::Error::other)?
    }

    // Fills the chunk with up to `most` bytes; it is empty at the file's end.
    pub(super) async fn next(mut self, most: u32) -> std::io::Result<Self> {
        weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
            // Room for what the file still holds, and for a look past its end.
            let left = self.file.len()?.saturating_sub(self.at);
            let room = left.clamp(1, u64::from(most.max(1)));
            self.chunk
                .resize(usize::try_from(room).map_err(std::io::Error::other)?, 0);
            let mut filled = 0;
            while filled < self.chunk.len() {
                match self
                    .file
                    .read_at(self.at + filled as u64, &mut self.chunk[filled..])
                {
                    Ok(0) => break,
                    Ok(read) => filled += read,
                    Err(error)
                        if error.cause() == Cause::Other(std::io::ErrorKind::Interrupted) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            self.chunk.truncate(filled);
            self.at += filled as u64;
            Ok(self)
        })
        .await
        .map_err(std::io::Error::other)?
    }

    pub(super) fn chunk(&self) -> &[u8] {
        &self.chunk
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_walk_that_dies_names_the_jobs_folder_alone() {
        let root = Location::local("/srv/complete/tv/Slate Harbour");
        let died = walked(root, |_| std::panic::resume_unwind(Box::new("died"))).await;
        assert_eq!(
            died.unwrap_err(),
            SendFailure::LocalRead {
                file: "Slate Harbour".to_string()
            }
        );
    }
}
