// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// One attempt at sending a job, off the pipeline's turn.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::sync::{mpsc, watch};
use tracing::warn;
use weaver_server_base::jobs::ids::JobId;
use weaver_server_base::runtime::panic_trap::spawn_blocking;
use weaver_server_composition::jobs::share_send::{
    OutputShare, SendCheckpoint, SendWait, SendingFile, SentFile, ShareSendRow,
};
use weaver_server_disk::store::Location;
use weaver_server_jobs::jobs::phase_progress::PhaseCounters;

use super::source::{LocalFile, SourceFile, SourceFolder, files_under};
use super::{SendEnd, SendEvent, SendLedger, SendStop, ShareConnector};
use crate::history::delete_files::{CopyKept, DeliveredCopy, remove_delivered_copy};
use crate::pipeline::completion::finalize::output::complete_destination_name;
use crate::pipeline::queue::destination_roots;
use crate::shares::{
    About, Checkpoint, EntryKind, NamePolicy, SendFailure, SendOutcome, Share, ShareConfig,
    ShareError, ShareName, SharePath, ShareStoreError, SharesPersistenceQueries as _, Upload,
    UploadOptions, Verify,
};

pub(super) struct SendRun {
    pub(super) run: u64,
    pub(super) job_id: JobId,
    pub(super) share_id: u32,
    pub(super) db: crate::Database,
    pub(super) config: crate::settings::SharedConfig,
    pub(super) connector: Arc<dyn ShareConnector>,
    pub(super) category: Option<String>,
    // The job's delivered folder.
    pub(super) source: Location,
    pub(super) ledger: Arc<SendLedger>,
    pub(super) counters: Arc<PhaseCounters>,
    pub(super) checkpoint_every: u64,
    pub(super) stop: watch::Receiver<SendStop>,
    pub(super) events: mpsc::Sender<SendEvent>,
}

// Why an attempt ended before every file was sent.
enum Halt {
    Stopped,
    Outcome(SendOutcome),
}

impl From<SendOutcome> for Halt {
    fn from(outcome: SendOutcome) -> Self {
        Self::Outcome(outcome)
    }
}

impl From<SendWait> for Halt {
    fn from(wait: SendWait) -> Self {
        Self::Outcome(wait.into())
    }
}

impl From<SendFailure> for Halt {
    fn from(failure: SendFailure) -> Self {
        Self::Outcome(failure.into())
    }
}

// How a call to the share ended.
enum Refused {
    Stopped,
    Share(ShareError),
}

impl Refused {
    fn about(self, about: About<'_>) -> Halt {
        match self {
            Self::Stopped => Halt::Stopped,
            Self::Share(error) => Halt::Outcome(SendOutcome::of(error, about)),
        }
    }
}

// Runs one call to the share, let go of when the send is told to stop.
async fn unless_stopped<T>(
    stop: &mut watch::Receiver<SendStop>,
    call: impl Future<Output = Result<T, ShareError>>,
) -> Result<T, Refused> {
    tokio::select! {
        biased;
        _ = stop.wait_for(|stop| *stop != SendStop::Go) => Err(Refused::Stopped),
        done = call => done.map_err(Refused::Share),
    }
}

// A temporary file the share library makes while it uploads.
pub(super) fn is_upload_leftover(name: &ShareName) -> bool {
    let name = name.as_str();
    name.starts_with(".smbshare-") && name.ends_with(".part")
}

// The files and folders directly in `dir`. One that is not there is empty.
pub(super) async fn list_all(
    share: &Share,
    dir: &SharePath,
) -> Result<Vec<(ShareName, EntryKind, u64)>, ShareError> {
    let mut listing = match share.list(dir).await {
        Ok(listing) => listing,
        Err(ShareError::NotFound) => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut entries = Vec::new();
    while let Some(batch) = listing.next_batch().await? {
        entries.extend(
            batch
                .into_iter()
                .map(|entry| (entry.name, entry.kind, entry.size)),
        );
    }
    Ok(entries)
}

// Every folder the files go in, the job's own first.
pub(super) fn folders_of(dest: &SharePath, files: &[SourceFile]) -> Vec<SharePath> {
    let mut folders = BTreeSet::new();
    for file in files {
        for depth in 1..file.names.len() {
            folders.insert(file.names[..depth].to_vec());
        }
    }
    std::iter::once(dest.clone())
        .chain(folders.into_iter().map(|names| {
            names
                .iter()
                .fold(dest.clone(), |path, name| path.join(name))
        }))
        .collect()
}

// The saved share, or why a send cannot use it.
pub(super) async fn saved_share(db: &crate::Database, id: u32) -> Result<ShareConfig, SendOutcome> {
    let db = db.clone();
    match spawn_blocking(move || db.share(id)).await {
        Ok(Ok(Some(share))) => Ok(share),
        Ok(Ok(None)) => Err(SendFailure::ShareGone.into()),
        Ok(Err(
            ShareStoreError::PasswordUnreadable { .. } | ShareStoreError::PasswordNotSealed,
        )) => Err(SendFailure::SignInRefused.into()),
        Ok(Err(
            error @ (ShareStoreError::Store(_)
            | ShareStoreError::Invalid(_)
            | ShareStoreError::InUse { .. }),
        )) => {
            warn!(share = id, %error, "could not read the SMB share a job is sent to");
            Err(SendWait::ShareUnreachable.into())
        }
        Err(error) => {
            warn!(share = id, %error, "reading the SMB share a job is sent to did not finish");
            Err(SendWait::ShareUnreachable.into())
        }
    }
}

impl SendRun {
    pub(super) async fn go(mut self) {
        let end = match self.send().await {
            Ok(end) => end,
            Err(Halt::Stopped) => SendEnd::Stopped,
            Err(Halt::Outcome(SendOutcome::Wait(wait))) => SendEnd::Held {
                wait,
                progressed: self.ledger.take_progress(),
            },
            Err(Halt::Outcome(SendOutcome::Fail(failure))) => SendEnd::Failed(failure),
        };
        let done = SendEvent::Done {
            job_id: self.job_id,
            share_id: self.share_id,
            run: self.run,
            end,
        };
        let events = self.events.clone();
        // The stop's receiver goes first: whoever waits for the attempt to
        // end has it end before the pipeline hears.
        drop(self);
        let _ = events.send(done).await;
    }

    async fn send(&mut self) -> Result<SendEnd, Halt> {
        let row = self.ledger.row();
        if let Some(row) = row.as_ref().filter(|row| row.sent) {
            // A restart came between the last file and the job's history.
            if self.ledger.output().is_none()
                && let Ok(share) = saved_share(&self.db, row.share_id).await
            {
                self.ledger
                    .set_output(output_share(&share, row.dest_dir.clone()));
            }
            return Ok(SendEnd::Sent(
                remove_delivered_copy(&self.db, &self.source, self.job_id).await,
            ));
        }
        let folder = self.destination_folder().await?;
        let saved = saved_share(&self.db, self.share_id).await?;
        let files: Arc<[SourceFile]> = files_under(self.source_folder().await).await?.into();
        if files.is_empty() {
            return Ok(SendEnd::Nothing);
        }
        self.ledger.set_files(Arc::clone(&files));
        let total: u64 = files.iter().map(|file| file.size).sum();
        self.counters.total_bytes.store(total, Ordering::Relaxed);

        let connector = Arc::clone(&self.connector);
        let share = unless_stopped(&mut self.stop, connector.connect(&saved))
            .await
            .map_err(|refused| refused.about(About::Whole(&saved.name)))?;

        let (dest, present, mut resume) = match &row {
            Some(row) => {
                let dest = SharePath::parse(&row.dest_dir, NamePolicy::Refuse).map_err(|why| {
                    SendFailure::NameInvalid {
                        file: row.dest_dir.clone(),
                        why,
                    }
                })?;
                let present = self.already_there(&share, &dest, &files).await?;
                let resume = row.file.as_ref().and_then(|file| {
                    let bytes = file.checkpoint.as_ref()?;
                    // One that no longer decodes has its file sent afresh.
                    let checkpoint = Checkpoint::from_bytes(bytes.as_bytes()).ok()?;
                    Some((file.rel.clone(), checkpoint))
                });
                (Some(dest), present, resume)
            }
            None => (None, vec![false; files.len()], None),
        };
        // The bytes that are on the share already, whole files first.
        let mut sent: u64 = files
            .iter()
            .zip(&present)
            .filter(|(_, present)| **present)
            .map(|(file, _)| file.size)
            .sum();
        let part = files
            .iter()
            .zip(&present)
            .filter(|(_, present)| !**present)
            .find_map(|(file, _)| {
                let (rel, checkpoint) = resume.as_ref()?;
                (*rel == file.rel).then_some(checkpoint.offset)
            })
            .unwrap_or(0);
        self.counters
            .completed_bytes
            .store(sent + part, Ordering::Relaxed);
        let space = unless_stopped(&mut self.stop, share.free_space())
            .await
            .map_err(|refused| refused.about(About::Whole(&saved.name)))?;
        if total.saturating_sub(sent + part) > space.free_bytes {
            return Err(SendWait::ShareFull.into());
        }

        let dest = match dest {
            Some(dest) => dest,
            None => self.claim(&share, &saved, &folder).await?,
        };
        self.ledger
            .set_output(output_share(&saved, dest.to_string()));
        let _ = self
            .events
            .send(SendEvent::Underway {
                job_id: self.job_id,
                run: self.run,
            })
            .await;

        let verify = if saved.verify_uploads {
            Verify::ReadBack
        } else {
            Verify::SizeOnly
        };
        let mut made = BTreeSet::new();
        if row.is_some() {
            // The folder may have been taken away while the send waited.
            unless_stopped(&mut self.stop, share.create_dir_all(&dest))
                .await
                .map_err(|refused| refused.about(About::Folder(&dest)))?;
        }
        for (file, present) in files.iter().zip(&present) {
            if *present {
                continue;
            }
            let to = file.under(&dest);
            let parent = &file.names[..file.names.len() - 1];
            if !parent.is_empty() && made.insert(parent.to_vec()) {
                let folder = parent
                    .iter()
                    .fold(dest.clone(), |path, name| path.join(name));
                unless_stopped(&mut self.stop, share.create_dir_all(&folder))
                    .await
                    .map_err(|refused| {
                        refused.about(About::Item {
                            name: &file.rel,
                            path: &folder,
                        })
                    })?;
            }
            let from = match resume.take() {
                Some((rel, checkpoint)) if rel == file.rel => Some(checkpoint),
                kept => {
                    resume = kept;
                    None
                }
            };
            self.send_file(&share, file, &to, verify, from, sent)
                .await?;
            sent += file.size;
            self.counters.completed_bytes.store(sent, Ordering::Relaxed);
        }
        self.sweep_leftovers(&share, &dest, &files).await?;
        share.close().await;
        Ok(SendEnd::Sent(self.keep_only_the_share(&files).await))
    }

    // Where in the share the category sends its jobs, as the settings stand.
    async fn destination_folder(&self) -> Result<SharePath, Halt> {
        let dest = {
            let config = self.config.read().await;
            super::share_dest(&config.categories, self.category.as_deref()).cloned()
        };
        let dest = dest
            .filter(|dest| dest.share_id == self.share_id)
            .ok_or(SendFailure::ShareGone)?;
        SharePath::parse(&dest.folder, NamePolicy::Refuse).map_err(|why| {
            SendFailure::NameInvalid {
                file: dest.folder.clone(),
                why,
            }
            .into()
        })
    }

    // Which files the share already holds whole, from one listing a folder.
    async fn already_there(
        &mut self,
        share: &Share,
        dest: &SharePath,
        files: &[SourceFile],
    ) -> Result<Vec<bool>, Halt> {
        let mut sizes = HashMap::new();
        for folder in folders_of(dest, files) {
            let entries = unless_stopped(&mut self.stop, list_all(share, &folder))
                .await
                .map_err(|refused| refused.about(About::Folder(&folder)))?;
            for (name, kind, size) in entries {
                if kind == EntryKind::File {
                    sizes.insert(folder.join(&name).to_string(), size);
                }
            }
        }
        Ok(files
            .iter()
            .map(|file| sizes.get(&file.under(dest).to_string()) == Some(&file.size))
            .collect())
    }

    // Makes the job's own folder on the share under the first free name, by
    // the rule its local folder was named by.
    async fn claim(
        &mut self,
        share: &Share,
        saved: &ShareConfig,
        folder: &SharePath,
    ) -> Result<SharePath, Halt> {
        let name = self
            .source
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        unless_stopped(&mut self.stop, share.create_dir_all(folder))
            .await
            .map_err(|refused| refused.about(About::Folder(folder)))?;
        for attempt in 0u32..=u32::MAX {
            if *self.stop.borrow() != SendStop::Go {
                return Err(Halt::Stopped);
            }
            let candidate = complete_destination_name(&name, self.job_id, attempt);
            let candidate = ShareName::new(&candidate, NamePolicy::Refuse).map_err(|why| {
                SendFailure::NameInvalid {
                    file: candidate.clone(),
                    why,
                }
            })?;
            let dest = folder.join(&candidate);
            // Not let go of half way: a folder made is a folder recorded.
            match share.create_dir(&dest).await {
                Ok(()) => {
                    self.ledger.save(
                        &self.db,
                        self.job_id,
                        ShareSendRow {
                            share_id: saved.id,
                            dest_dir: dest.to_string(),
                            file: None,
                            sent: false,
                        },
                    );
                    return Ok(dest);
                }
                Err(ShareError::AlreadyExists) => {}
                Err(error) => {
                    let about = About::Item {
                        name: candidate.as_str(),
                        path: &dest,
                    };
                    return Err(SendOutcome::of(error, about).into());
                }
            }
        }
        Err(SendOutcome::of(ShareError::AlreadyExists, About::Folder(folder)).into())
    }

    // Sends one file. One that reads back different is sent once more, from
    // its start.
    async fn send_file(
        &mut self,
        share: &Share,
        file: &SourceFile,
        to: &SharePath,
        verify: Verify,
        resume: Option<Checkpoint>,
        sent: u64,
    ) -> Result<(), Halt> {
        match self.upload(share, file, to, verify, resume, sent).await {
            Err(Halt::Outcome(SendOutcome::Fail(SendFailure::VerifyFailed { .. }))) => {
                warn!(
                    job_id = self.job_id.0,
                    file = file.rel,
                    "a file sent to the share differs there; sending it again"
                );
                self.save_file(None);
                self.upload(share, file, to, verify, None, sent).await?;
            }
            ended => ended?,
        }
        self.save_file(None);
        Ok(())
    }

    async fn upload(
        &mut self,
        share: &Share,
        file: &SourceFile,
        to: &SharePath,
        verify: Verify,
        resume: Option<Checkpoint>,
        sent: u64,
    ) -> Result<(), Halt> {
        let options = || UploadOptions {
            verify,
            modified: file.modified,
            replace: false,
        };
        let about = About::Item {
            name: &file.rel,
            path: to,
        };
        let mut offset = 0;
        let mut resumed = None;
        if let Some(checkpoint) = resume {
            let refused = if checkpoint.offset > file.size {
                true
            } else {
                match unless_stopped(
                    &mut self.stop,
                    share.resume_upload(to, &checkpoint, options()),
                )
                .await
                {
                    Ok(upload) => {
                        offset = checkpoint.offset;
                        resumed = Some(upload);
                        false
                    }
                    Err(Refused::Share(ShareError::ResumeRefused(_))) => true,
                    Err(refused) => return Err(refused.about(about)),
                }
            };
            if refused {
                self.save_file(None);
                let temp = to
                    .parent()
                    .unwrap_or_else(SharePath::root)
                    .join(&checkpoint.temp);
                match unless_stopped(&mut self.stop, share.remove_file(&temp)).await {
                    Ok(()) | Err(Refused::Share(ShareError::NotFound)) => {}
                    Err(refused) => return Err(refused.about(about)),
                }
            }
        }
        let mut upload = match resumed {
            Some(upload) => upload,
            None => unless_stopped(&mut self.stop, share.upload(to, options()))
                .await
                .map_err(|refused| refused.about(about))?,
        };
        let filled = self.fill(share, file, to, &mut upload, offset, sent).await;
        if let Err(halt) = filled {
            self.let_go(upload, file, &halt).await;
            return Err(halt);
        }
        unless_stopped(&mut self.stop, upload.finish())
            .await
            .map(|_| ())
            .map_err(|refused| refused.about(about))
    }

    // The job's folder, and what it can lie under as the categories stand now.
    async fn source_folder(&self) -> SourceFolder {
        let config = self.config.read().await;
        SourceFolder {
            at: self.source.clone(),
            roots: destination_roots(
                &Location::from_text(&config.complete_dir()),
                &config.categories,
            ),
        }
    }

    // Writes the file's bytes from `offset` on, a chunk at a time, keeping a
    // checkpoint as they add up.
    async fn fill(
        &mut self,
        share: &Share,
        file: &SourceFile,
        to: &SharePath,
        upload: &mut Upload,
        offset: u64,
        sent: u64,
    ) -> Result<(), Halt> {
        let unread = |_| SendFailure::LocalRead {
            file: file.rel.clone(),
        };
        let about = About::Item {
            name: &file.rel,
            path: to,
        };
        let most = share.capabilities().max_write.max(1);
        let mut local = LocalFile::open(self.source_folder().await, file.rel.clone(), offset)
            .await
            .map_err(unread)?;
        let mut written = offset;
        let mut kept_at = offset;
        let mut keeps = true;
        loop {
            local = local.next(most).await.map_err(unread)?;
            if local.chunk().is_empty() {
                break;
            }
            unless_stopped(&mut self.stop, upload.write(local.chunk()))
                .await
                .map_err(|refused| refused.about(about))?;
            written += local.chunk().len() as u64;
            let confirmed = upload.confirmed_bytes();
            if confirmed > offset {
                self.ledger.note_progress();
            }
            self.counters
                .completed_bytes
                .store(sent + confirmed, Ordering::Relaxed);
            if keeps && written < file.size && written - kept_at >= self.checkpoint_every {
                match upload.checkpoint().await {
                    Ok(checkpoint) => {
                        self.keep(file, &checkpoint);
                        kept_at = written;
                    }
                    // The server names no file it could be resumed by.
                    Err(ShareError::ResumeRefused(_)) => keeps = false,
                    Err(error) => return Err(SendOutcome::of(error, about).into()),
                }
            }
        }
        if written != file.size {
            return Err(SendFailure::LocalRead {
                file: file.rel.clone(),
            }
            .into());
        }
        Ok(())
    }

    // Leaves an upload cut short. What a checkpoint names stays to be resumed
    // from; anything else goes.
    async fn let_go(&self, mut upload: Upload, file: &SourceFile, halt: &Halt) {
        let stop = *self.stop.borrow();
        let resumes = match halt {
            Halt::Stopped => match stop {
                SendStop::Go | SendStop::Pause => match upload.checkpoint().await {
                    Ok(checkpoint) => {
                        self.keep(file, &checkpoint);
                        true
                    }
                    Err(_) => self.ledger.checkpointed(&file.rel),
                },
                SendStop::Remove => false,
            },
            Halt::Outcome(SendOutcome::Wait(_)) => self.ledger.checkpointed(&file.rel),
            Halt::Outcome(SendOutcome::Fail(_)) => false,
        };
        if !resumes {
            upload.abort().await;
        }
    }

    fn keep(&self, file: &SourceFile, checkpoint: &Checkpoint) {
        match SendCheckpoint::new(checkpoint.to_bytes()) {
            Ok(checkpoint) => self.save_file(Some(SendingFile {
                rel: file.rel.clone(),
                checkpoint: Some(checkpoint),
            })),
            Err(error) => {
                warn!(job_id = self.job_id.0, %error, "a send's checkpoint was not kept");
            }
        }
    }

    // Records which file is in flight. Nothing is written when the row says
    // so already.
    fn save_file(&self, file: Option<SendingFile>) {
        if let Some(row) = self.ledger.row().filter(|row| row.file != file) {
            self.ledger
                .save(&self.db, self.job_id, ShareSendRow { file, ..row });
        }
    }

    // Removes what interrupted uploads left behind in the job's folders.
    async fn sweep_leftovers(
        &mut self,
        share: &Share,
        dest: &SharePath,
        files: &[SourceFile],
    ) -> Result<(), Halt> {
        let own: BTreeSet<String> = files
            .iter()
            .map(|file| file.under(dest).to_string())
            .collect();
        for folder in folders_of(dest, files) {
            let entries = unless_stopped(&mut self.stop, list_all(share, &folder))
                .await
                .map_err(|refused| refused.about(About::Folder(&folder)))?;
            for (name, kind, _) in entries {
                let path = folder.join(&name);
                if kind != EntryKind::File
                    || !is_upload_leftover(&name)
                    || own.contains(&path.to_string())
                {
                    continue;
                }
                match unless_stopped(&mut self.stop, share.remove_file(&path)).await {
                    Ok(()) | Err(Refused::Share(ShareError::NotFound)) => {}
                    Err(refused) => return Err(refused.about(About::Folder(&path))),
                }
            }
        }
        Ok(())
    }

    // Every file is on the share. The local copy goes only once the row says
    // so, so a restart never looks for files that were removed.
    async fn keep_only_the_share(&self, files: &[SourceFile]) -> DeliveredCopy {
        let Some(row) = self.ledger.row() else {
            return DeliveredCopy::Kept(CopyKept::Failed);
        };
        let sent = files
            .iter()
            .map(|file| SentFile {
                rel_path: file.rel.clone(),
                size_bytes: file.size,
            })
            .collect();
        let row = ShareSendRow {
            file: None,
            sent: true,
            ..row
        };
        let Some(written) = self.ledger.save_sent(&self.db, self.job_id, row, sent) else {
            return DeliveredCopy::Kept(CopyKept::Failed);
        };
        match written.await {
            Ok(Ok(())) => remove_delivered_copy(&self.db, &self.source, self.job_id).await,
            Ok(Err(_)) | Err(_) => DeliveredCopy::Kept(CopyKept::Failed),
        }
    }
}

fn output_share(share: &ShareConfig, path: String) -> OutputShare {
    OutputShare {
        share_id: share.id,
        host: share.host.clone(),
        port: Some(share.port),
        share: share.share.clone(),
        path,
    }
}
