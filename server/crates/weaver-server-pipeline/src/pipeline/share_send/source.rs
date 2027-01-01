// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The files a send takes from a job's delivered folder.

use std::time::SystemTime;

use weaver_server_disk::operations::disk::beneath::{BeneathError, recorded_folder};
use weaver_server_disk::store::{Cause, DiskFile, DiskFolder, EntryKind, Location};
use weaver_server_jobs::jobs::dir_markers::{OUTPUT_DIR_MARKER, WORKING_DIR_MARKER};
use weaver_server_jobs::jobs::working_dir::WORKING_DIR_MARKER_UPGRADE;

use crate::shares::{NamePolicy, NameRefused, SendFailure, ShareName, SharePath};

#[derive(Debug, Clone)]
pub(super) struct SourceFile {
    // Relative to the job's folder and "/"-separated.
    pub(super) rel: String,
    // The same path, as names the share can hold.
    pub(super) names: Vec<ShareName>,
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

// A job's delivered folder, and the folders one can be delivered under. Each
// time it is read it is opened with no link followed from there on, so a
// folder a link has replaced is not read through.
#[derive(Debug, Clone)]
pub(super) struct SourceFolder {
    pub(super) at: Location,
    pub(super) roots: Vec<Location>,
}

impl SourceFolder {
    fn held(&self) -> Result<DiskFolder, BeneathError> {
        recorded_folder(&self.roots, &self.at)
    }

    fn open(&self, rel: &str) -> std::io::Result<DiskFile> {
        let file = self.held()?.open_under(rel)?;
        if !file.stat()?.is_plain_file() {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        Ok(file)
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
pub(super) async fn files_under(root: SourceFolder) -> Result<Vec<SourceFile>, SendFailure> {
    walked(root, walk).await
}

async fn walked(
    root: SourceFolder,
    walk: impl FnOnce(&SourceFolder) -> Result<Vec<SourceFile>, SendFailure> + Send + 'static,
) -> Result<Vec<SourceFile>, SendFailure> {
    let file = own_name(&root.at);
    weaver_server_base::runtime::panic_trap::spawn_blocking(move || walk(&root))
        .await
        .unwrap_or(Err(SendFailure::LocalRead { file }))
}

// Every regular file under `root`, in a stable order. Links and Weaver's own
// markers are not among them, and neither is what a link leads to. A name the
// share cannot hold is refused here, before anything is sent. Blocking.
pub(super) fn walk(root: &SourceFolder) -> Result<Vec<SourceFile>, SendFailure> {
    let unread = |file: &str| SendFailure::LocalRead {
        file: if file.is_empty() {
            own_name(&root.at)
        } else {
            file.to_string()
        },
    };
    let mut files = Vec::new();
    let top = root.held().map_err(|_| unread(""))?;
    gather(&top, "", &[], &unread, &mut files)?;
    files.sort_unstable_by(|a, b| a.rel.cmp(&b.rel));
    Ok(files)
}

fn gather(
    folder: &DiskFolder,
    folder_rel: &str,
    folder_names: &[ShareName],
    unread: &dyn Fn(&str) -> SendFailure,
    files: &mut Vec<SourceFile>,
) -> Result<(), SendFailure> {
    for name in folder.names().map_err(|_| unread(folder_rel))? {
        let name = name.map_err(|_| unread(folder_rel))?;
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
        let kind = folder.kind_of(&name).map_err(|_| unread(&rel))?;
        if matches!(kind, EntryKind::Link | EntryKind::Other) {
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
        let mut names = folder_names.to_vec();
        names.push(share_name);
        if kind == EntryKind::Folder {
            let inner = folder.folder(&name).map_err(|_| unread(&rel))?;
            gather(&inner, &rel, &names, unread, files)?;
            continue;
        }
        let stat = folder
            .open(&name)
            .and_then(|file| file.stat())
            .map_err(|_| unread(&rel))?;
        if !stat.is_plain_file() {
            return Err(unread(&rel));
        }
        files.push(SourceFile {
            rel,
            names,
            size: stat.len,
            modified: stat.modified,
        });
    }
    Ok(())
}

// A local file read one chunk at a time, each on a thread that may block.
pub(super) struct LocalFile {
    file: DiskFile,
    // Where the next chunk starts.
    at: u64,
    chunk: Vec<u8>,
}

impl LocalFile {
    pub(super) async fn open(
        folder: SourceFolder,
        rel: String,
        offset: u64,
    ) -> std::io::Result<Self> {
        weaver_server_base::runtime::panic_trap::spawn_blocking(move || {
            Ok(Self {
                file: folder.open(&rel)?,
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
        let root = SourceFolder {
            at: Location::local("/srv/complete/tv/Slate Harbour"),
            roots: Vec::new(),
        };
        let died = walked(root, |_| std::panic::resume_unwind(Box::new("died"))).await;
        assert_eq!(
            died.unwrap_err(),
            SendFailure::LocalRead {
                file: "Slate Harbour".to_string()
            }
        );
    }

    // Found while the folder was the job's, and a link to another folder since:
    // nothing is listed or read there.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_folder_a_link_has_replaced_is_not_read_through() {
        let dir = tempfile::tempdir().unwrap();
        let (job, private) = (dir.path().join("tv/job"), dir.path().join("private"));
        for (folder, bytes) in [(&job, "ours"), (&private, "them")] {
            std::fs::create_dir_all(folder.join("sub")).unwrap();
            std::fs::write(folder.join("sub/a.bin"), bytes).unwrap();
        }
        let source = SourceFolder {
            at: Location::local(&job),
            roots: vec![Location::local(dir.path().join("tv"))],
        };
        let files = files_under(source.clone()).await.unwrap();
        assert_eq!(files.len(), 1);
        let whole = LocalFile::open(source.clone(), files[0].rel.clone(), 0)
            .await
            .unwrap()
            .next(64)
            .await
            .unwrap();
        assert_eq!(whole.chunk(), b"ours");

        // A folder inside it, then the job's folder itself.
        std::fs::rename(job.join("sub"), job.join("old")).unwrap();
        std::os::unix::fs::symlink(private.join("sub"), job.join("sub")).unwrap();
        assert!(
            LocalFile::open(source.clone(), files[0].rel.clone(), 0)
                .await
                .is_err()
        );
        std::fs::rename(&job, dir.path().join("away")).unwrap();
        std::os::unix::fs::symlink(&private, &job).unwrap();
        assert!(
            LocalFile::open(source.clone(), files[0].rel.clone(), 0)
                .await
                .is_err()
        );
        assert!(files_under(source).await.is_err());
    }
}
