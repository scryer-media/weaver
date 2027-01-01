// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Takes a removed job's files back off its share.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::watch;
use tracing::{info, warn};
use weaver_server_base::jobs::ids::JobId;
use weaver_server_base::runtime::panic_trap::spawn_blocking;
use weaver_server_disk::store::Location;

use super::source::{SourceFile, SourceFolder, walk};
use super::task::{folders_of, is_upload_leftover, list_all, saved_share};
use super::{SendLedger, SendStop, ShareConnector};
use crate::shares::{About, EntryKind, NamePolicy, SendOutcome, Share, ShareError, SharePath};

pub(crate) struct SendUndo {
    pub(super) job_id: JobId,
    pub(super) source: Location,
    pub(super) ledger: Arc<SendLedger>,
    // The attempt that was running, told to stop.
    pub(super) attempt: Option<watch::Sender<SendStop>>,
    pub(super) db: crate::Database,
    pub(super) connector: Arc<dyn ShareConnector>,
}

// A send that has ended, and the files it was sending.
pub(crate) struct SendRemains {
    job_id: JobId,
    share_id: u32,
    dest_dir: String,
    files: Arc<[SourceFile]>,
    db: crate::Database,
    connector: Arc<dyn ShareConnector>,
}

impl SendUndo {
    // Waits for the attempt to end and says what it was sending, which must
    // be asked before the job's local folder goes. `None` when the job has no
    // folder on a share, or nothing says which files there are its own.
    pub(crate) async fn settle(self) -> Option<SendRemains> {
        if let Some(attempt) = self.attempt {
            attempt.closed().await;
        }
        let row = self.ledger.row()?;
        let files = match self.ledger.files() {
            Some(files) => files,
            None => {
                let source = SourceFolder {
                    at: self.source,
                    roots: Vec::new(),
                };
                match spawn_blocking(move || walk(&source)).await {
                    Ok(Ok(files)) => files.into(),
                    Ok(Err(_)) | Err(_) => {
                        warn!(
                            job_id = self.job_id.0,
                            "a removed job's files stay on its share: its local files no longer say which are its own"
                        );
                        return None;
                    }
                }
            }
        };
        Some(SendRemains {
            job_id: self.job_id,
            share_id: row.share_id,
            dest_dir: row.dest_dir,
            files,
            db: self.db,
            connector: self.connector,
        })
    }
}

impl SendRemains {
    // Removes the files this send put in the folder it made, by name, then
    // the folders it leaves empty. Whatever else is there stays.
    pub(crate) async fn remove(self) {
        match self.take_back().await {
            Ok(()) => info!(
                job_id = self.job_id.0,
                "removed job's files taken off its share"
            ),
            Err(why) => warn!(
                job_id = self.job_id.0,
                ?why,
                "a removed job's files could not all be taken off its share"
            ),
        }
    }

    async fn take_back(&self) -> Result<(), SendOutcome> {
        let saved = saved_share(&self.db, self.share_id).await?;
        let whole = |error| SendOutcome::of(error, About::Whole(&self.dest_dir));
        let dest = SharePath::parse(&self.dest_dir, NamePolicy::Refuse)
            .map_err(|why| whole(ShareError::NameInvalid(why)))?;
        let share = self.connector.connect(&saved).await.map_err(whole)?;
        self.clear(&share, &dest)
            .await
            .map_err(|error| SendOutcome::of(error, About::Folder(&dest)))?;
        share.close().await;
        Ok(())
    }

    async fn clear(&self, share: &Share, dest: &SharePath) -> Result<(), ShareError> {
        let own: HashMap<String, u64> = self
            .files
            .iter()
            .map(|file| (file.under(dest).to_string(), file.size))
            .collect();
        // Deepest first, so a folder is empty by the time it is asked to go.
        let mut folders = folders_of(dest, &self.files);
        folders.sort_by_key(|folder| std::cmp::Reverse(folder.components().len()));
        for folder in folders {
            for (name, kind, size) in list_all(share, &folder).await? {
                let path = folder.join(&name);
                let ours = own.get(&path.to_string()) == Some(&size) || is_upload_leftover(&name);
                if kind == EntryKind::File && ours {
                    match share.remove_file(&path).await {
                        Ok(()) | Err(ShareError::NotFound) => {}
                        Err(error) => return Err(error),
                    }
                }
            }
            match share.remove_empty_dir(&folder).await {
                Ok(()) | Err(ShareError::NotFound | ShareError::DirectoryNotEmpty) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}
