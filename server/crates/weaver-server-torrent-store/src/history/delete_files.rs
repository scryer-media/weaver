// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::torrents::history_persistence::TorrentsPersistenceTorrentHistoryListsInternalQueries;
use crate::torrents::history_persistence::{HistoryFile, HistoryList};
use crate::torrents::live::ProtocolLiveAmong;
use crate::torrents::queries::TorrentDatabase;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tracing::{debug, info, warn};
use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::ConflictFault;
use weaver_server_disk::store::{Cause, Disk, Location};
use weaver_server_history::history::async_ops::DuplicateIdentityOnDelete;
use weaver_server_history::history::job_history_queries::{HistoryQueries, SentFileAt, SentFiles};
use weaver_server_history::history::output_files::{OutputFile, OutputFileListing};
use weaver_server_history::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use weaver_server_history::history::persistence::HistoryPersistenceRecordArchivedHistoryFilesInternalQueries;
use weaver_server_jobs::jobs::error::InternalFault;
use weaver_server_jobs::jobs::working_dir::HeldOutputDir;
use weaver_server_postproc::post_processing::database::PostprocDatabase;
use weaver_server_postproc::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use weaver_server_postproc::post_processing::events::PostProcessingEventsScriptStartsInternalQueries;

// The database a history delete reads and writes: the post-processing
// side (scripts, history, jobs) and the torrents that may still hold a
// job's files.
pub trait DeleteFilesDatabase: PostprocDatabase + TorrentDatabase {}

impl<D: PostprocDatabase + TorrentDatabase> DeleteFilesDatabase for D {}

// Why a job's files were left where they are, or their entry unmarked, when
// its archive was asked for. Its words are the result's message.
#[derive(Debug, thiserror::Error)]
enum NotArchived {
    #[error(
        "the torrent is still live and its files are its own; remove the torrent to remove them"
    )]
    TorrentLive,
    #[error("{path} is not managed by Weaver: {source}")]
    WorkingDirRefused {
        path: Location,
        source: Box<weaver_server_jobs::jobs::error::SchedulerError>,
    },
    #[error("left {}: not managed by Weaver", listed(.0))]
    LeftInPlace(Vec<Location>),
    #[error("{0}")]
    ScriptsNotStopped(weaver_server_db::persistence::StateError),
    #[error(
        "'{dir}' cannot be reached: neither it nor the folder holding it is there; nothing was removed"
    )]
    Unreachable { dir: Named },
    #[error("could not inspect '{dir}': {source}; nothing was removed")]
    NotInspected { dir: Named, source: std::io::Error },
    #[error("could not read the files on the share: {0}; nothing was removed")]
    ShareUnread(weaver_server_db::persistence::StateError),
    #[error("could not record the files before removing them: {0}; nothing was removed")]
    Unrecorded(weaver_server_db::persistence::StateError),
    #[error("{0}")]
    NotRemoved(weaver_server_jobs::jobs::error::SchedulerError),
    #[error(
        "the files were removed but the entry could not be marked archived: {0}; archiving again marks it"
    )]
    NotMarked(weaver_server_db::persistence::StateError),
}

impl NotArchived {
    fn result(&self) -> weaver_server_jobs::jobs::control::ArchiveHistoryResult {
        use weaver_server_jobs::jobs::control::ArchiveHistoryOutcome as Outcome;
        let outcome = match self {
            Self::TorrentLive | Self::WorkingDirRefused { .. } | Self::LeftInPlace(_) => {
                Outcome::NotManaged
            }
            Self::ScriptsNotStopped(_)
            | Self::Unreachable { .. }
            | Self::NotInspected { .. }
            | Self::ShareUnread(_)
            | Self::Unrecorded(_)
            | Self::NotRemoved(_)
            | Self::NotMarked(_) => Outcome::Failed,
        };
        weaver_server_jobs::jobs::control::ArchiveHistoryResult::new(
            outcome,
            None,
            Some(self.to_string()),
        )
    }
}

fn listed(dirs: &[Location]) -> String {
    dirs.iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

// A recorded folder as a message names it: nothing where none is recorded.
#[derive(Debug)]
struct Named(Option<Location>);

impl std::fmt::Display for Named {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Some(dir) => dir.fmt(f),
            None => Ok(()),
        }
    }
}

// A job's working folder that did not go. Carried in the `io::Error` under
// the kind the system gave.
#[derive(Debug, thiserror::Error)]
#[error("failed to remove historical intermediate directory '{dir}': {error}")]
struct IntermediateNotRemoved {
    dir: Location,
    error: std::io::Error,
}

// An output folder that is the job's own and did not go. Carried in the
// `io::Error` under the kind the system gave.
#[derive(Debug, thiserror::Error)]
#[error("failed to remove '{dir}': {source}")]
struct OutputNotRemoved {
    dir: Location,
    source: std::io::Error,
}

impl From<OutputNotRemoved> for std::io::Error {
    fn from(fault: OutputNotRemoved) -> Self {
        let kind = fault.source.kind();
        Self::new(kind, fault)
    }
}

// One job's working directories a history delete will remove, and the ones
// it will leave on disk because their ownership marker no longer matches.
#[derive(Debug, Default)]
struct JobCleanupDirs {
    owned: BTreeSet<Location>,
    left_in_place: Vec<Location>,
}

pub async fn retry_script_stop_wait<F, W>(
    job_id: JobId,
    mut wait: W,
) -> Result<(), weaver_server_db::persistence::StateError>
where
    F: std::future::Future<Output = Result<(), weaver_server_db::persistence::StateError>>,
    W: FnMut() -> F,
{
    for attempt in 0..7 {
        match wait().await {
            Ok(()) => return Ok(()),
            Err(error) => {
                if attempt == 6 {
                    return Err(ConflictFault::ScriptsNotStopped {
                        job: job_id.0,
                        error: Box::new(error),
                    }
                    .into());
                }
                warn!(job_id = job_id.0, %error, "could not confirm scripts stopped; retrying history cleanup barrier");
                tokio::time::sleep(Duration::from_secs(1 << attempt)).await;
            }
        }
    }
    unreachable!("the last attempt returns its error")
}

impl JobCleanupDirs {
    async fn admit(
        &mut self,
        intermediate_dir: &Location,
        job_id: JobId,
        path: Location,
    ) -> Result<(), weaver_server_jobs::jobs::error::SchedulerError> {
        let judged = weaver_server_jobs::jobs::working_dir::prepare_history_working_dir(
            intermediate_dir,
            &path,
            job_id,
        )
        .await?;
        match judged {
            weaver_server_jobs::jobs::working_dir::HistoryWorkingDir::Owned => {
                self.owned.insert(path);
            }
            weaver_server_jobs::jobs::working_dir::HistoryWorkingDir::LeftInPlace => {
                if !self.left_in_place.contains(&path) {
                    self.left_in_place.push(path);
                }
            }
        }
        Ok(())
    }

    // Which of a job's working directories a history cleanup may remove: the
    // one its record names when that is a direct child of the intermediate
    // root and not a delivery folder, and every one still carrying its
    // marker. An unmarked recorded working directory is marked the job's, as
    // a delete always took it. A directory that refuses is returned with the
    // reason, and then nothing of the job may go. A recorded folder whose
    // parent is one of `destinations` is where the job delivered, and is
    // never taken for a working directory: it goes, if at all, as an output
    // folder, on its own marker.
    async fn plan(
        intermediate_dir: &Location,
        job_id: JobId,
        recorded: Option<&Location>,
        marked: Vec<Location>,
        destinations: &[Location],
    ) -> Result<
        Self,
        (
            Location,
            Box<weaver_server_jobs::jobs::error::SchedulerError>,
        ),
    > {
        let mut dirs = Self::default();
        let candidates = recorded
            .and_then(|dir| working_dir_on_record(intermediate_dir, dir, destinations))
            .into_iter()
            .chain(marked);
        for path in candidates {
            if let Err(error) = dirs.admit(intermediate_dir, job_id, path.clone()).await {
                return Err((path, Box::new(error)));
            }
        }
        Ok(dirs)
    }

    // Removes every owned directory. Returns how many it removed, and every
    // directory left on disk: the ones already set aside plus any whose
    // marker stopped matching between the two looks.
    async fn remove(
        self,
        intermediate_dir: &Location,
        job_id: JobId,
    ) -> Result<RemovedWorkingDirs, weaver_server_jobs::jobs::error::SchedulerError> {
        let mut left_in_place = self.left_in_place;
        let mut removed = 0;
        for dir in self.owned {
            let root = intermediate_dir.clone();
            let target = dir.clone();
            let removal = tokio::task::spawn_blocking(move || {
                weaver_server_jobs::jobs::working_dir::remove_job_working_dir(
                    &root, &target, job_id,
                )
            })
            .await
            .map_err(|error| {
                weaver_server_jobs::jobs::error::SchedulerError::Io(std::io::Error::other(error))
            })?;
            match removal {
                Ok(weaver_server_jobs::jobs::working_dir::HistoryWorkingDir::Owned) => {
                    removed += 1;
                    info!(dir = %dir, "removed historical intermediate directory");
                }
                Ok(weaver_server_jobs::jobs::working_dir::HistoryWorkingDir::LeftInPlace) => {
                    left_in_place.push(dir);
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(weaver_server_jobs::jobs::error::SchedulerError::Io(
                        std::io::Error::new(error.kind(), IntermediateNotRemoved { dir, error }),
                    ));
                }
            }
        }
        Ok(RemovedWorkingDirs {
            removed,
            left_in_place,
        })
    }
}

struct RemovedWorkingDirs {
    removed: usize,
    left_in_place: Vec<Location>,
}

// What a history cleanup found at a job's recorded output directory before
// removing anything.
#[derive(Debug)]
enum OutputDirProof {
    // Nothing to remove: no directory recorded, or none on disk while the
    // folder that would hold it is there.
    Absent,
    // Neither it nor the folder that would hold it is there, as when a mount
    // is offline: whether its files are gone cannot be told.
    Unreachable,
    // On disk without a marker naming this job, or a legacy marker another
    // job's record shares; left as it is.
    NotManaged,
    // On disk with a marker proving it this job's.
    Owned,
    Failed(std::io::Error),
}

// A directory a history delete may remove: a direct child of the
// intermediate root, never the root itself or anything deeper.
fn cleanupable_history_output_dir(
    intermediate_dir: &Location,
    output_dir: &Location,
) -> Option<Location> {
    output_dir
        .strip_prefix(intermediate_dir)
        .filter(|suffix| {
            let mut components = suffix.components();
            matches!(components.next(), Some(std::path::Component::Normal(_)))
                && components.next().is_none()
        })
        .map(|_| output_dir.clone())
}

// The recorded folder as the job's working directory: a direct child of the
// intermediate root that is neither a destination root nor a delivery
// folder, one whose parent is a destination root (as when the complete
// folder is the intermediate one).
pub fn working_dir_on_record(
    intermediate_dir: &Location,
    recorded: &Location,
    destinations: &[Location],
) -> Option<Location> {
    cleanupable_history_output_dir(intermediate_dir, recorded)
        .filter(|dir| !destinations.contains(dir) && !is_delivery_dir(dir, destinations))
}

// Whether `dir` sits directly in one of `destinations`, where jobs deliver.
pub(crate) fn is_delivery_dir(dir: &Location, destinations: &[Location]) -> bool {
    dir.above()
        .is_some_and(|parent| destinations.iter().any(|folder| parent == *folder))
}

// What a removed output folder held: its first `keep` files in listing
// order and its totals, links neither listed nor followed. A folder that
// cannot be read gives no record; the removal goes ahead as it would.
async fn record_output_files(dir: &Location, keep: usize) -> Option<OutputFileListing> {
    let path = dir.clone();
    match tokio::task::spawn_blocking(move || {
        weaver_server_history::history::output_files::list_output_files(&path, keep)
    })
    .await
    {
        Ok(Ok(listing)) => Some(listing),
        Ok(Err(error)) if error.kind() == std::io::ErrorKind::NotFound => None,
        Ok(Err(error)) => {
            warn!(dir = %dir, %error, "could not record the files of an output directory before removing it");
            None
        }
        Err(error) => {
            warn!(dir = %dir, %error, "the output directory record task failed");
            None
        }
    }
}

// What a job put on its share, for the record its archive keeps: its first
// `keep` files and the totals of all of them. `None` when nothing is listed
// for it. The share itself is not asked and keeps its files.
async fn record_sent_files<D: DeleteFilesDatabase>(
    db: &D,
    job_id: JobId,
    keep: usize,
) -> Result<Option<OutputFileListing>, weaver_server_db::persistence::StateError> {
    let db = db.clone();
    tokio::task::spawn_blocking(move || {
        let Some(totals) = db.sent_file_totals(job_id.0)? else {
            return Ok(None);
        };
        let files = db
            .list_sent_files(job_id.0, SentFiles::All, 0, keep)?
            .into_iter()
            .map(|SentFileAt { file, .. }| OutputFile {
                name: file
                    .rel_path
                    .rsplit('/')
                    .next()
                    .unwrap_or_default()
                    .to_owned(),
                rel_path: file.rel_path,
                size_bytes: file.size_bytes,
            })
            .collect();
        Ok(Some(OutputFileListing {
            files,
            total_count: totals.count,
            total_bytes: totals.bytes,
        }))
    })
    .await
    .map_err(weaver_server_db::persistence::StateError::TaskEnded)?
}

// Whether `dir` is there and proven `job_id`'s: a marker naming the job, or
// a legacy marker when `legacy_ok` says no other job records the folder.
async fn prove_output_dir(dir: &Location, job_id: JobId, legacy_ok: bool) -> OutputDirProof {
    let path = dir.clone();
    let proof =
        tokio::task::spawn_blocking(move || match Disk::local().stat_entry_blocking(&path) {
            Err(error) if error.cause() == Cause::NotFound => {
                let parent_there = path.above().is_some_and(|parent| {
                    Disk::local()
                        .stat_blocking(parent)
                        .is_ok_and(|stat| stat.is_folder())
                });
                if parent_there {
                    OutputDirProof::Absent
                } else {
                    OutputDirProof::Unreachable
                }
            }
            Err(error) => OutputDirProof::Failed(error.into()),
            Ok(_) => {
                if weaver_server_jobs::jobs::working_dir::output_dir_owner(&path)
                    .is_some_and(|owner| owner.admits(job_id, legacy_ok))
                {
                    OutputDirProof::Owned
                } else {
                    OutputDirProof::NotManaged
                }
            }
        })
        .await
        .unwrap_or_else(|error| OutputDirProof::Failed(std::io::Error::other(error)));
    match &proof {
        OutputDirProof::NotManaged => warn!(
            dir = %dir,
            job_id = job_id.0,
            "refusing recursive cleanup of an output directory without a Weaver ownership marker of the job"
        ),
        OutputDirProof::Unreachable => warn!(
            dir = %dir,
            "neither the output directory nor the folder holding it is reachable"
        ),
        OutputDirProof::Failed(error) => warn!(
            dir = %dir,
            error = %error,
            "could not inspect complete output directory before cleanup"
        ),
        OutputDirProof::Absent | OutputDirProof::Owned => {}
    }
    proof
}

// What removing a proven output directory came to.
#[derive(Debug)]
enum OutputDirRemoval {
    Removed,
    // Gone by the time the removal ran.
    Absent,
    // Its marker stopped proving it the job's before the removal ran.
    NotManaged,
    // A torrent has files in it.
    Held,
}

// Removes an output directory `prove_output_dir` proved the job's, proving
// it again on the blocking thread first, the marker last. One a torrent has
// files in, as when it was added where the job delivered, stays whole.
async fn remove_proven_output_dir<D: DeleteFilesDatabase>(
    db: &D,
    dir: &Location,
    job_id: JobId,
    legacy_ok: bool,
) -> std::io::Result<OutputDirRemoval> {
    let path = dir.clone();
    let db = db.clone();
    let removal = tokio::task::spawn_blocking(move || {
        match Disk::local().stat_entry_blocking(&path) {
            Err(error) if error.cause() == Cause::NotFound => {
                return Ok(OutputDirRemoval::Absent);
            }
            Err(error) => return Err(error.into()),
            Ok(_) => {}
        }
        // Held open from the proof to the removal, so what goes is what was
        // proven, whatever is put at its path meanwhile.
        let Some(held) =
            HeldOutputDir::open(&path).filter(|held| held.owner().admits(job_id, legacy_ok))
        else {
            return Ok(OutputDirRemoval::NotManaged);
        };
        if crate::torrents::shared::torrent_in(&db, &path) {
            return Ok(OutputDirRemoval::Held);
        }
        held.remove().map(|()| OutputDirRemoval::Removed)
    })
    .await
    .map_err(std::io::Error::other)?;
    match &removal {
        Ok(OutputDirRemoval::Removed) => {
            debug!(dir = %dir, "removed complete output directory");
        }
        Ok(OutputDirRemoval::NotManaged) => warn!(
            dir = %dir,
            "an output directory stopped carrying the job's ownership marker; cleanup leaves it"
        ),
        Ok(OutputDirRemoval::Held) => info!(
            dir = %dir,
            "an output directory stays: a torrent has files in it"
        ),
        Ok(OutputDirRemoval::Absent) => {}
        Err(error) => warn!(
            dir = %dir,
            error = %error,
            "failed to remove complete output directory"
        ),
    }
    removal
}

// Proves and removes a job's recorded output directory for a delete with
// files. What came of it is logged; a delete does not report it.
async fn delete_owned_output_dir<D: DeleteFilesDatabase>(
    db: &D,
    dir: &Location,
    job_id: JobId,
    legacy_ok: bool,
) {
    if matches!(
        prove_output_dir(dir, job_id, legacy_ok).await,
        OutputDirProof::Owned
    ) {
        let _ = remove_proven_output_dir(db, dir, job_id, legacy_ok).await;
    }
}

// What became of the local folder of a job whose files are all somewhere
// else now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveredCopy {
    Removed,
    Absent,
    Kept(CopyKept),
}

// Why such a folder is still here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyKept {
    // It carries no marker naming the job, so it is not known to be its own.
    NotProvenOwned,
    // Neither it nor the folder that would hold it can be reached.
    Unreachable,
    // A torrent has files in it.
    Held,
    // Reading or removing it failed; some of it may be gone.
    Failed,
}

// Removes the folder `job_id` delivered into, on the proof a history delete
// asks for: a marker naming this very job. A folder with any other marker, or
// none, stays whole, and so does one a torrent has files in.
pub async fn remove_delivered_copy<D: DeleteFilesDatabase>(
    db: &D,
    dir: &Location,
    job_id: JobId,
) -> DeliveredCopy {
    match prove_output_dir(dir, job_id, false).await {
        OutputDirProof::Absent => DeliveredCopy::Absent,
        OutputDirProof::Unreachable => DeliveredCopy::Kept(CopyKept::Unreachable),
        OutputDirProof::NotManaged => DeliveredCopy::Kept(CopyKept::NotProvenOwned),
        OutputDirProof::Failed(_) => DeliveredCopy::Kept(CopyKept::Failed),
        OutputDirProof::Owned => match remove_proven_output_dir(db, dir, job_id, false).await {
            Ok(OutputDirRemoval::Removed) => DeliveredCopy::Removed,
            Ok(OutputDirRemoval::Absent) => DeliveredCopy::Absent,
            Ok(OutputDirRemoval::NotManaged) => DeliveredCopy::Kept(CopyKept::NotProvenOwned),
            Ok(OutputDirRemoval::Held) => DeliveredCopy::Kept(CopyKept::Held),
            Err(_) => DeliveredCopy::Kept(CopyKept::Failed),
        },
    }
}

// Which of the recorded output folders more than one job records: a folder
// whose marker predates job-named markers is removed only when no other
// job records it. One read for the whole request.
// Which jobs of a batch wait at the script-stop barrier: those with a
// script queued, running or waiting to be admitted, read for the whole
// batch at once. A script a job gains after that read, such as one a mark
// queues while earlier jobs are removed, is seen before that job's turn:
// the jobs still to go are read again, in one statement, whenever any job
// gained a script since the last read.
pub struct LiveScripts {
    starts: u64,
    live: std::collections::HashSet<u64>,
}

impl LiveScripts {
    pub async fn read<D: DeleteFilesDatabase>(db: &D, job_ids: Vec<u64>) -> Self {
        let starts = db.script_starts();
        let live = jobs_with_live_scripts(db, job_ids).await;
        Self { starts, live }
    }

    // Whether `rest[0]` waits at its barrier; `rest` is that job and the
    // ones after it.
    pub async fn waits<D: DeleteFilesDatabase>(&mut self, db: &D, rest: &[u64]) -> bool {
        if db.script_starts() != self.starts {
            *self = Self::read(db, rest.to_vec()).await;
        }
        rest.first()
            .is_some_and(|job_id| self.live.contains(job_id))
    }
}

// The jobs among `job_ids` with a script queued, running or waiting to be
// admitted, in one read per bind-safe chunk. A read that fails counts every
// job live, so each keeps its own barrier.
async fn jobs_with_live_scripts<D: DeleteFilesDatabase>(
    db: &D,
    job_ids: Vec<u64>,
) -> std::collections::HashSet<u64> {
    if job_ids.is_empty() {
        return std::collections::HashSet::new();
    }
    let read_db = db.clone();
    let ids = job_ids.clone();
    match tokio::task::spawn_blocking(move || read_db.jobs_with_live_script_events(&ids)).await {
        Ok(Ok(live)) => live,
        Ok(Err(error)) => {
            warn!(%error, "could not list jobs with live scripts; each job waits at its own script-stop barrier");
            job_ids.into_iter().collect()
        }
        Err(error) => {
            warn!(%error, "the live-script listing task failed; each job waits at its own script-stop barrier");
            job_ids.into_iter().collect()
        }
    }
}

async fn shared_output_dirs<D: DeleteFilesDatabase>(
    db: &D,
    dirs: Vec<String>,
) -> Result<BTreeSet<String>, weaver_server_jobs::jobs::error::SchedulerError> {
    if dirs.is_empty() {
        return Ok(BTreeSet::new());
    }
    let lookup_db = db.clone();
    tokio::task::spawn_blocking(move || lookup_db.shared_output_dirs(&dirs))
        .await
        .map_err(|error| {
            weaver_server_jobs::jobs::error::SchedulerError::Internal(
                InternalFault::OutputFolderLookup(error),
            )
        })?
        .map_err(weaver_server_jobs::jobs::error::SchedulerError::State)
}

fn legacy_ok(shared: &BTreeSet<String>, dir: &Location) -> bool {
    !shared.contains(&dir.to_string())
}

// The job's staging directories on disk now, under each of `roots`.
async fn present_staging_dirs(staging_roots: &[Location], job_id: JobId) -> Vec<Location> {
    let mut staged = Vec::new();
    for root in staging_roots {
        let staging = weaver_server_jobs::jobs::working_dir::staging_dir_for(root, job_id);
        if Disk::local().stat_entry(staging.clone()).await.is_ok() {
            staged.push(staging);
        }
    }
    staged
}

// The marked working directories of `job_ids` under the intermediate root,
// and which of them are live in a class. A job a class still holds is live:
// its folders are the class's, never a history row's to take, not those it
// is marked in nor the one its row records. Which are live is read from the
// database, one batched lookup per class that keeps live jobs, before the
// scan: whether or not the class is running.
async fn scan_marked_dirs<D: DeleteFilesDatabase>(
    db: &D,
    intermediate_dir: &Location,
    job_ids: &BTreeSet<JobId>,
) -> Result<
    (BTreeMap<JobId, Vec<Location>>, BTreeSet<JobId>),
    weaver_server_jobs::jobs::error::SchedulerError,
> {
    let root = intermediate_dir.clone();
    let mut owners = job_ids.clone();
    let db = db.clone();
    match tokio::task::spawn_blocking(move || {
        let ids = owners.iter().copied().collect::<Vec<_>>();
        let live = weaver_server_jobs::jobs::model::Protocol::live_among(&db, &ids)
            .map_err(std::io::Error::other)?;
        owners.retain(|job_id| !live.contains(job_id));
        weaver_server_jobs::jobs::working_dir::job_working_dirs(&root, &owners)
            .map(|marked| (marked, live))
    })
    .await
    {
        Ok(Ok(marked)) => Ok(marked),
        Ok(Err(error)) => Err(weaver_server_jobs::jobs::error::SchedulerError::Io(error)),
        Err(error) => Err(weaver_server_jobs::jobs::error::SchedulerError::Internal(
            InternalFault::WorkingDirLookup(error),
        )),
    }
}

// The files the history rows of `job_ids` list, the jobs of torrents that
// are no longer live: a torrent's job lists the files it wrote with its row,
// as an NZB job marks its folders. Batched lookups, served by their keys; a
// torrent's job that lists none has an empty list, and an NZB job none.
async fn listed_files<D: DeleteFilesDatabase>(
    db: &D,
    job_ids: Vec<JobId>,
) -> Result<BTreeMap<JobId, HistoryList>, weaver_server_jobs::jobs::error::SchedulerError> {
    if job_ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let db = db.clone();
    tokio::task::spawn_blocking(move || db.torrent_history_lists(&job_ids))
        .await
        .map_err(|error| {
            weaver_server_jobs::jobs::error::SchedulerError::Internal(
                InternalFault::HistoryFilesLookup(error),
            )
        })?
        .map_err(weaver_server_jobs::jobs::error::SchedulerError::State)
}

// What a removal of the listed jobs' files leaves where it is, but for what
// others list.
#[derive(Default)]
struct Staying {
    // What the live torrents hold under the folders of the jobs that list a
    // folder to go whole.
    held: crate::torrents::service::LiveHeld,
    // The folders that stay, however empty.
    protected: crate::torrents::protected::Protected,
}

// Why what stays was not read.
#[derive(Debug, thiserror::Error)]
enum StayingUnread {
    #[error("{0}")]
    Read(weaver_server_db::persistence::StateError),
    #[error("{0}")]
    TaskEnded(tokio::task::JoinError),
}

// `Staying` for the listed jobs of one call, read once for all of them. A
// read of what is held that fails leaves every listed file of the call where
// it is.
async fn staying<D: DeleteFilesDatabase>(
    db: &D,
    intermediate_dir: &Location,
    staging_roots: &[Location],
    listed: &BTreeMap<JobId, Listed>,
) -> Result<std::sync::Arc<Staying>, StayingUnread> {
    use crate::torrents::protected::{Protected, Roots};
    use crate::torrents::service::LiveHeld;
    if listed.is_empty() {
        return Ok(Default::default());
    }
    let dirs = listed
        .values()
        .filter(|listed| listed.files.iter().any(|file| file.whole))
        .flat_map(|listed| [listed.dir.clone(), listed.base.clone()])
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let emptied = listed
        .values()
        .flat_map(|listed| {
            let files = listed.files.iter();
            files
                .filter_map(|file| {
                    let mut folder = Location::from_text(&file.path);
                    folder.pop().then_some(folder)
                })
                .chain([listed.dir.clone(), listed.base.clone()])
        })
        .collect::<BTreeSet<_>>();
    let db = db.clone();
    let work = intermediate_dir.clone();
    // The complete folder is the first of them.
    let complete = staging_roots.first().cloned();
    let complete = complete.unwrap_or_else(|| Location::local(""));
    let read = tokio::task::spawn_blocking(move || {
        let held = match dirs.is_empty() {
            true => LiveHeld::default(),
            false => LiveHeld::under(&db, &dirs)?,
        };
        let roots = Roots {
            complete: &complete,
            work: &work,
        };
        let protected = Protected::read(&db, roots, &[], emptied);
        Ok::<_, weaver_server_db::persistence::StateError>(Staying { held, protected })
    });
    match read.await {
        Ok(Ok(staying)) => Ok(std::sync::Arc::new(staying)),
        Ok(Err(error)) => Err(StayingUnread::Read(error)),
        Err(error) => Err(StayingUnread::TaskEnded(error)),
    }
}

// The jobs of `listed` of whose files it is not known which another torrent
// has too, each with why.
async fn unsettled_files<D: DeleteFilesDatabase>(
    db: &D,
    intermediate_dir: &Location,
    rows: &BTreeMap<JobId, Option<String>>,
    listed: &BTreeMap<JobId, HistoryList>,
) -> Result<
    BTreeMap<JobId, weaver_server_jobs::jobs::error::FilesUnsettled>,
    weaver_server_jobs::jobs::error::SchedulerError,
> {
    use crate::torrents::shared::{Doubt, Left, history_shared};
    use weaver_server_jobs::jobs::error::FilesUnsettled;
    let left: Vec<Left> = listed
        .iter()
        .filter(|(_, list)| !list.files.is_empty())
        .filter_map(|(job_id, list)| {
            let dir = rows.get(job_id)?.as_deref()?;
            Some(Listed::of(Location::from_text(dir), list.clone(), intermediate_dir).left(*job_id))
        })
        .collect();
    if left.is_empty() {
        return Ok(BTreeMap::new());
    }
    let db = db.clone();
    tokio::task::spawn_blocking(move || {
        let mut unsettled = BTreeMap::new();
        let shared = history_shared(&db, &left);
        for (left, shared) in left.iter().zip(shared) {
            if let Err(doubt) = shared {
                let job_id = left.job_id;
                warn!(job_id = job_id.0, %doubt, "a removed torrent's entry stays: another torrent may list its files");
                let why = match doubt {
                    Doubt::NotIndexed(_) => FilesUnsettled::Indexing,
                    Doubt::LookupFailed(_) | Doubt::TooMany | Doubt::Misplaced => {
                        FilesUnsettled::Unread
                    }
                };
                unsettled.insert(job_id, why);
            }
        }
        unsettled
    })
    .await
    .map_err(|error| {
 weaver_server_jobs::jobs::error::SchedulerError::Internal(InternalFault::SharedFilesLookup(error))
})
}

// Which torrents share the files the jobs of one call list, asked for a run
// of them at a time right before their files go.
#[derive(Default)]
struct SharedFiles {
    // What the last run asked came to, for those of it still to go.
    read: BTreeMap<JobId, Result<crate::torrents::shared::Shared, crate::torrents::shared::Doubt>>,
}

// How many jobs one question asks for: few enough that no answer is old when
// its files go.
const SHARED_AT_ONCE: usize = 64;

impl SharedFiles {
    // Something was waited for: what was read before is asked again.
    fn waited(&mut self) {
        self.read.clear();
    }

    // What others share of `job_id`'s files, one of `listed`; `rest` is the
    // jobs whose turn comes after it.
    async fn of<D: DeleteFilesDatabase>(
        &mut self,
        db: &D,
        job_id: JobId,
        rest: &[u64],
        listed: &BTreeMap<JobId, Listed>,
    ) -> std::io::Result<Result<crate::torrents::shared::Shared, crate::torrents::shared::Doubt>>
    {
        if let Some(read) = self.read.remove(&job_id) {
            return Ok(read);
        }
        let left: Vec<_> = std::iter::once(job_id)
            .chain(rest.iter().copied().map(JobId).filter(|id| *id != job_id))
            .filter_map(|id| Some(listed.get(&id)?.left(id)))
            .take(SHARED_AT_ONCE)
            .collect();
        let db = db.clone();
        self.read = tokio::task::spawn_blocking(move || {
            let shared = crate::torrents::shared::history_shared(&db, &left);
            left.iter().map(|left| left.job_id).zip(shared).collect()
        })
        .await
        .map_err(std::io::Error::other)?;
        Ok(self
            .read
            .remove(&job_id)
            .unwrap_or_else(|| Ok(Default::default())))
    }
}

// Removes the files a torrent's job listed, whoever made them, leaving what
// a live torrent holds (`remove_history_files`), and what one lists, which
// is that one's from then on (`shared::remove_unshared`). What another entry
// lists goes. While it is not known what others list, everything stays, not
// managed, and so it does when the folder leads elsewhere than when the files
// were written there: what is there is not theirs.
async fn remove_listed_files(
    job_id: JobId,
    intermediate_dir: &Location,
    listed: Listed,
    shared: Result<crate::torrents::shared::Shared, crate::torrents::shared::Doubt>,
    staying: std::sync::Arc<Staying>,
) -> std::io::Result<crate::torrents::service::ListedRemoval> {
    let intermediate = intermediate_dir.clone();
    let work = intermediate.clone();
    let (elsewhere, listed) =
        tokio::task::spawn_blocking(move || (listed.leads_elsewhere(&work), listed))
            .await
            .map_err(std::io::Error::other)?;
    let Listed {
        dir, base, files, ..
    } = listed;
    if elsewhere {
        warn!(
            job_id = job_id.0,
            "a removed torrent's save folder leads elsewhere than when its files were written; they stay"
        );
        // One that lists nothing leaves nothing of its own there.
        let left = (!files.is_empty()).then_some(base);
        return Ok(crate::torrents::service::ListedRemoval {
            removed: 0,
            not_managed: left.into_iter().collect(),
            elsewhere,
        });
    }
    let shared = match shared {
        Ok(shared) => shared,
        Err(doubt) => {
            warn!(job_id = job_id.0, %doubt, "a removed torrent's listed files stay: another torrent may list them");
            return Ok(crate::torrents::service::ListedRemoval {
                removed: 0,
                not_managed: vec![base],
                elsewhere,
            });
        }
    };
    tokio::task::spawn_blocking(move || {
        crate::torrents::shared::remove_unshared(job_id, &base, files, &shared, |files| {
            crate::torrents::service::remove_history_files(
                job_id,
                &intermediate,
                &dir,
                &base,
                files,
                &staying.held,
                &staying.protected,
            )
        })
    })
    .await
    .map_err(std::io::Error::other)
}

// `remove_listed_files` of the job whose `turn` it is, one of `listed`, which
// it is taken from; what others share of its files is `shares`' to say.
async fn remove_shared_apart<D: DeleteFilesDatabase>(
    db: &D,
    intermediate_dir: &Location,
    (job_id, rest): (JobId, &[u64]),
    listed: &mut BTreeMap<JobId, Listed>,
    shares: &mut SharedFiles,
    staying: std::sync::Arc<Staying>,
) -> std::io::Result<crate::torrents::service::ListedRemoval> {
    let shared = shares.of(db, job_id, rest, listed).await?;
    let Some(listed) = listed.remove(&job_id) else {
        return Ok(Default::default());
    };
    remove_listed_files(job_id, intermediate_dir, listed, shared, staying).await
}

// History deletion owns persistence and files independently of the pipeline.
// In order: one read of the
// batch's history rows, the marker judgement of every directory, one delete
// transaction for every row, then per job the script-stopped barrier and only
// after it the job's directories. `duplicate_identity` says whether the
// transaction forgets the jobs' duplicate identity (an operator's delete) or
// keeps it (history retention). Returns the ids whose rows the transaction
// removed, and the batch outcome.
pub async fn delete_history_rows<D: DeleteFilesDatabase>(
    db: &D,
    intermediate_dir: &Location,
    staging_roots: &[Location],
    job_ids: BTreeSet<JobId>,
    delete_files: bool,
    duplicate_identity: DuplicateIdentityOnDelete,
) -> (
    BTreeSet<JobId>,
    Result<
        weaver_server_jobs::jobs::control::HistoryDeleteBatchOutcome,
        weaver_server_jobs::jobs::error::SchedulerError,
    >,
) {
    db.cancel_event_scripts_of(&job_ids.iter().map(|id| id.0).collect());
    let mut output_dirs = BTreeMap::new();
    let mut refused = BTreeMap::new();
    let ids = job_ids.iter().copied().collect::<Vec<_>>();
    let lookup_db = db.clone();
    let rows = match tokio::task::spawn_blocking(move || {
        let _probe = weaver_server_base::runtime::perf_probe::scope(
            "db.list_job_history_output_dirs.history_delete",
        );
        lookup_db.list_job_history_output_dirs(&ids)
    })
    .await
    {
        Ok(Ok(rows)) => rows,
        Ok(Err(error)) => {
            return (
                BTreeSet::new(),
                Err(weaver_server_jobs::jobs::error::SchedulerError::State(
                    error,
                )),
            );
        }
        Err(error) => {
            return (
                BTreeSet::new(),
                Err(weaver_server_jobs::jobs::error::SchedulerError::Internal(
                    InternalFault::HistoryLookup(error),
                )),
            );
        }
    };

    // A job's working directory is the one its record names, or one that
    // still carries its marker: a delivered job's record names where it
    // delivered, and its working directory stays only for what it could not
    // remove.
    let (mut marked, live) = match scan_marked_dirs(db, intermediate_dir, &job_ids).await {
        Ok(scanned) => scanned,
        Err(error) => return (BTreeSet::new(), Err(error)),
    };
    // Read before the rows go with them.
    let mut listed = if delete_files {
        let ids = job_ids
            .iter()
            .filter(|id| !live.contains(id))
            .copied()
            .collect();
        match listed_files(db, ids).await {
            Ok(listed) => listed,
            Err(error) => return (BTreeSet::new(), Err(error)),
        }
    } else {
        BTreeMap::new()
    };
    let mut listed_dirs = BTreeMap::new();
    // Read before any row goes: an entry is all that says its files are
    // Weaver's to remove.
    let mut unsettled = match unsettled_files(db, intermediate_dir, &rows, &listed).await {
        Ok(unsettled) => unsettled,
        Err(error) => return (BTreeSet::new(), Err(error)),
    };

    let mut cleanup = BTreeMap::new();
    let mut delete_ids = Vec::with_capacity(job_ids.len());
    for job_id in job_ids {
        if let Some(why) = unsettled.remove(&job_id) {
            refused.insert(
                job_id,
                weaver_server_jobs::jobs::error::SchedulerError::FilesUnsettled(why),
            );
            continue;
        }
        let recorded = rows
            .get(&job_id)
            .cloned()
            .flatten()
            .filter(|_| !live.contains(&job_id))
            .map(|dir| Location::from_text(&dir));
        // A job that lists its files is a torrent's: its folder is where its
        // files are, theirs, and what goes of it is what it lists.
        let (recorded, files) = take_listed(recorded, listed.remove(&job_id), intermediate_dir);
        let planned = JobCleanupDirs::plan(
            intermediate_dir,
            job_id,
            recorded.as_ref(),
            marked.remove(&job_id).unwrap_or_default(),
            staging_roots,
        )
        .await;
        let dirs = match planned {
            Ok(dirs) => dirs,
            Err((_, error)) => {
                refused.insert(job_id, *error);
                output_dirs.remove(&job_id);
                continue;
            }
        };
        if delete_files {
            if let Some(dir) = recorded {
                output_dirs.entry(job_id).or_insert(dir);
            }
        } else {
            output_dirs.remove(&job_id);
        }
        if let Some(files) = files {
            listed_dirs.insert(job_id, files);
        }
        cleanup.insert(job_id, dirs);
        delete_ids.push(job_id);
    }

    // Read while every row is still there: a legacy marker is proof only
    // when no other job records the same folder.
    let shared = match shared_output_dirs(
        db,
        output_dirs.values().map(|dir| dir.to_string()).collect(),
    )
    .await
    {
        Ok(shared) => shared,
        Err(error) => return (BTreeSet::new(), Err(error)),
    };

    // What stays in a job's folder is kept once nothing here knows the job,
    // so its folder says that before its row goes. One that leads elsewhere
    // by now is not its folder.
    let kept: Vec<(JobId, Location, Option<Listed>)> = delete_ids
        .iter()
        .filter(|id| !live.contains(id))
        .filter_map(|id| {
            let dir = Location::from_text(rows.get(id)?.as_ref()?);
            Some((*id, dir, listed_dirs.get(id).cloned()))
        })
        .collect();
    let work = intermediate_dir.clone();
    let delete_db = db.clone();
    let delete_set = delete_ids.clone();
    match tokio::task::spawn_blocking(move || {
        for (job_id, dir, listed) in &kept {
            if listed
                .as_ref()
                .is_some_and(|listed| listed.leads_elsewhere(&work))
            {
                continue;
            }
            crate::torrents::service::finish_dir(dir, *job_id);
        }
        delete_db.delete_job_histories(&delete_set, duplicate_identity)
    })
    .await
    {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => {
            return (
                BTreeSet::new(),
                Err(weaver_server_jobs::jobs::error::SchedulerError::Internal(
                    InternalFault::HistoryBundles(error),
                )),
            );
        }
        Err(error) => {
            return (
                BTreeSet::new(),
                Err(weaver_server_jobs::jobs::error::SchedulerError::Internal(
                    InternalFault::HistoryDeleteTask(error),
                )),
            );
        }
    }

    // Every accepted id's record is gone now, including an id that had no
    // row. No pipeline state participates in a history deletion.
    let removed = delete_ids.iter().copied().collect::<BTreeSet<_>>();
    // Every job's scripts stop first; what live torrents hold is read once
    // after, so no wait leaves that read stale before the files go.
    let mut deleted = BTreeMap::new();
    let mut stopped = Vec::with_capacity(cleanup.len());
    let order: Vec<u64> = cleanup.keys().map(|id: &JobId| id.0).collect();
    let mut scripted = LiveScripts::read(db, order.clone()).await;
    for (turn, (job_id, dirs)) in cleanup.into_iter().enumerate() {
        if scripted.waits(db, &order[turn..]).await
            && let Err(error) = retry_script_stop_wait(job_id, || {
                weaver_server_postproc::post_processing::events::wait_for_job_events_stopped(
                    db, job_id.0,
                )
            })
            .await
        {
            deleted.insert(
                job_id,
                Err(weaver_server_jobs::jobs::error::SchedulerError::State(
                    error,
                )),
            );
            continue;
        }
        stopped.push((job_id, dirs));
    }
    let staying = staying(db, intermediate_dir, staging_roots, &listed_dirs).await;
    if let Err(error) = &staying {
        warn!(%error, "could not read what live torrents hold; deleted torrents' files stay");
    }
    // A script a job gained since its barrier above stops before the job's
    // files go. Nothing is read again unless a script has started since.
    let removal_order: Vec<u64> = stopped.iter().map(|(id, _)| id.0).collect();
    let mut shares = SharedFiles::default();
    for (turn, (job_id, dirs)) in stopped.into_iter().enumerate() {
        if scripted.waits(db, &removal_order[turn..]).await {
            shares.waited();
            if let Err(error) = retry_script_stop_wait(job_id, || {
                weaver_server_postproc::post_processing::events::wait_for_job_events_stopped(
                    db, job_id.0,
                )
            })
            .await
            {
                deleted.insert(
                    job_id,
                    Err(weaver_server_jobs::jobs::error::SchedulerError::State(
                        error,
                    )),
                );
                continue;
            }
        }
        match dirs.remove(intermediate_dir, job_id).await {
            Ok(RemovedWorkingDirs { left_in_place, .. }) => {
                // A delete reports only what it left of the working
                // directories; the output directory's fate is logged.
                if let Some(dir) = output_dirs.get(&job_id) {
                    delete_owned_output_dir(db, dir, job_id, legacy_ok(&shared, dir)).await;
                }
                if let Ok(staying) = &staying
                    && listed_dirs.contains_key(&job_id)
                {
                    let gone = remove_shared_apart(
                        db,
                        intermediate_dir,
                        (job_id, &removal_order[turn..]),
                        &mut listed_dirs,
                        &mut shares,
                        staying.clone(),
                    )
                    .await;
                    match gone {
                        // Said as it was found.
                        Ok(listed) if listed.elsewhere => {}
                        Ok(listed) if !listed.not_managed.is_empty() => info!(
                            job_id = job_id.0,
                            left = ?listed.not_managed.iter().map(Location::to_string).collect::<Vec<_>>(),
                            "a deleted torrent's files stay where nothing proves Weaver may remove them"
                        ),
                        Ok(_) => {}
                        Err(error) => {
                            warn!(job_id = job_id.0, %error, "could not remove a torrent's listed files");
                        }
                    }
                }
                // What the staging directory still holds is the rest of the
                // delivery the working directory held, and goes the way it
                // went, with or without the files.
                let staged = weaver_server_jobs::jobs::working_dir::remove_job_staging(
                    staging_roots,
                    job_id,
                )
                .await;
                deleted.insert(
                    job_id,
                    staged.map(
                        |()| weaver_server_jobs::jobs::control::HistoryDeleteOutcome {
                            left_in_place,
                        },
                    ),
                );
            }
            Err(error) => {
                deleted.insert(job_id, Err(error));
            }
        }
    }
    (
        removed,
        Ok(weaver_server_jobs::jobs::control::HistoryDeleteBatchOutcome { deleted, refused }),
    )
}

// Housekeeping for a failed job whose scripts have stopped: the working
// directories that carry its marker, `marked`, as a scan of the intermediate
// root found them, and its staging directory go, and its record stays. The
// folder its record names goes only as one of those: unmarked, another
// job's, or a delivery folder, it is not housekeeping's to remove and stays,
// said once. Returns whether housekeeping has done all it ever will for the
// job; false when its recorded folder carries its marker and is still there,
// which the next sweep's scan finds, and false when a category folder could
// not be searched for its staging, which the next sweep tries again.
pub async fn sweep_failed_job_files(
    intermediate_dir: &Location,
    staging_roots: &[Location],
    job_id: JobId,
    recorded: Option<Location>,
    marked: Vec<Location>,
) -> Result<bool, weaver_server_jobs::jobs::error::SchedulerError> {
    let dirs = JobCleanupDirs {
        owned: marked.into_iter().collect(),
        left_in_place: Vec::new(),
    };
    let left_in_place = dirs.remove(intermediate_dir, job_id).await?.left_in_place;
    for dir in &left_in_place {
        warn!(
            job_id = job_id.0,
            dir = %dir,
            "a failed job's working directory stopped matching its marker; housekeeping leaves it"
        );
    }
    let staged = present_staging_dirs(staging_roots, job_id).await;
    let checked =
        weaver_server_jobs::jobs::working_dir::remove_job_staging_checked(staging_roots, job_id)
            .await?;
    for staging in staged {
        info!(dir = %staging, "removed a failed job's staging directory");
    }
    let Some(recorded) = recorded else {
        return Ok(checked);
    };
    let (root, destinations) = (intermediate_dir.clone(), staging_roots.to_vec());
    tokio::task::spawn_blocking(move || {
        match Disk::local().stat_entry_blocking(&recorded) {
            Err(error) if error.cause() == Cause::NotFound => return Ok(true),
            Err(error) => return Err(error.into()),
            Ok(_) => {}
        }
        // Still there. A delivery folder, or one outside the intermediate
        // root, was never a working directory housekeeping takes.
        let Some(dir) = working_dir_on_record(&root, &recorded, &destinations) else {
            return Ok(true);
        };
        match weaver_server_jobs::jobs::working_dir::working_dir_owner(&root, &dir)? {
            Some(owner) if owner == job_id => return Ok(false),
            Some(owner) => debug!(
                job_id = job_id.0,
                owner = owner.0,
                dir = %dir,
                "a failed job's recorded folder belongs to another job; housekeeping leaves it"
            ),
            None => warn!(
                job_id = job_id.0,
                dir = %dir,
                "a failed job's recorded folder does not carry its marker; housekeeping leaves it, and removing the entry's files takes it"
            ),
        }
        Ok(true)
    })
    .await
    .map_err(|error| weaver_server_jobs::jobs::error::SchedulerError::Io(std::io::Error::other(error)))?
    .map_err(weaver_server_jobs::jobs::error::SchedulerError::Io)
    .map(|swept| swept && checked)
}

// Archiving history entries: their files are removed while the entries, and
// their stored NZBs, stay. What goes is what a delete with files takes, proven the same
// way: the job's working directories, marked or the unmarked one its record
// names inside the intermediate root, its staging directories, and its
// recorded output directory when its marker names the job (or is a legacy
// marker no other job's record shares). In order:
//
// 1. one read of the batch's rows, and the marker judgement of every
//    working directory;
// 2. one read of which recorded output folders other jobs share;
// 3. per job, the script-stopped barrier, then the proof of its output
//    directory and the listing of what it holds, before anything goes;
// 4. one transaction keeping the record of every listed folder, unstamped;
// 5. per job, the script-stopped barrier again for a script the job gained
//    since step 3, then the removal;
// 6. one transaction stamping every entry whose files are gone as archived.
//
// Every id gets its own outcome whatever fails: a record that cannot be
// kept leaves its job untouched, and a stamp that cannot be written turns
// the removals it would have stamped into failures a retry settles, as the
// retry finds their folders gone and the record kept in step 4 still there.
pub async fn archive_history<D: DeleteFilesDatabase>(
    db: &D,
    intermediate_dir: &Location,
    staging_roots: &[Location],
    job_ids: BTreeSet<JobId>,
    now: i64,
    keep: usize,
) -> Result<
    BTreeMap<JobId, weaver_server_jobs::jobs::control::ArchiveHistoryResult>,
    weaver_server_jobs::jobs::error::SchedulerError,
> {
    use weaver_server_jobs::jobs::control::{
        ArchiveHistoryOutcome as Outcome, ArchiveHistoryResult as Archive,
    };

    let ids = job_ids.iter().copied().collect::<Vec<_>>();
    let lookup_db = db.clone();
    let states = tokio::task::spawn_blocking(move || lookup_db.list_job_history_file_states(&ids))
        .await
        .map_err(|error| {
            weaver_server_jobs::jobs::error::SchedulerError::Internal(InternalFault::HistoryLookup(
                error,
            ))
        })?
        .map_err(weaver_server_jobs::jobs::error::SchedulerError::State)?;

    let mut outcomes = BTreeMap::new();
    let mut pending = BTreeMap::new();
    let mut on_share = BTreeSet::new();
    for job_id in job_ids {
        match states.get(&job_id) {
            None => {
                outcomes.insert(job_id, Archive::new(Outcome::NotFound, None, None));
            }
            Some(state) => match state.archived_at {
                Some(archived_at) => {
                    outcomes.insert(
                        job_id,
                        Archive::new(Outcome::AlreadyGone, Some(archived_at), None),
                    );
                }
                None => {
                    if state.output_share.is_some() {
                        on_share.insert(job_id);
                    }
                    pending.insert(
                        job_id,
                        state
                            .output_dir
                            .clone()
                            .map(|dir| Location::from_text(&dir)),
                    );
                }
            },
        }
    }
    if pending.is_empty() {
        return Ok(outcomes);
    }

    let pending_ids = pending.keys().copied().collect::<BTreeSet<_>>();
    let (mut marked, live) = scan_marked_dirs(db, intermediate_dir, &pending_ids).await?;
    let ids = pending_ids
        .iter()
        .filter(|id| !live.contains(id))
        .copied()
        .collect();
    let mut listed = listed_files(db, ids).await?;
    let mut listed_dirs = BTreeMap::new();
    let mut planned = Vec::with_capacity(pending.len());
    for (job_id, recorded) in pending {
        // A torrent still live holds its files: its entry is not archived,
        // and keeps no stamp, until the torrent goes.
        if live.contains(&job_id) {
            outcomes.insert(job_id, NotArchived::TorrentLive.result());
            continue;
        }
        let (recorded, files) = take_listed(recorded, listed.remove(&job_id), intermediate_dir);
        if let Some(files) = files {
            listed_dirs.insert(job_id, files);
        }
        match JobCleanupDirs::plan(
            intermediate_dir,
            job_id,
            recorded.as_ref(),
            marked.remove(&job_id).unwrap_or_default(),
            staging_roots,
        )
        .await
        {
            Ok(dirs) => planned.push((job_id, recorded, dirs)),
            // A working directory that refuses leaves the whole job as it
            // is, as it refuses a delete.
            Err((path, source)) => {
                outcomes.insert(
                    job_id,
                    NotArchived::WorkingDirRefused { path, source }.result(),
                );
            }
        }
    }
    db.cancel_event_scripts_of(&planned.iter().map(|(id, _, _)| id.0).collect());
    let shared = shared_output_dirs(
        db,
        planned
            .iter()
            .filter_map(|(_, recorded, _)| recorded.as_ref())
            .map(|dir| dir.to_string())
            .collect(),
    )
    .await?;

    // Proven and listed before anything of any job goes.
    let mut proven = Vec::with_capacity(planned.len());
    let mut records = Vec::new();
    let order: Vec<u64> = planned.iter().map(|(id, _, _)| id.0).collect();
    let mut scripted = LiveScripts::read(db, order.clone()).await;
    for (turn, (job_id, recorded, dirs)) in planned.into_iter().enumerate() {
        if scripted.waits(db, &order[turn..]).await
            && let Err(error) = retry_script_stop_wait(job_id, || {
                weaver_server_postproc::post_processing::events::wait_for_job_events_stopped(
                    db, job_id.0,
                )
            })
            .await
        {
            outcomes.insert(job_id, NotArchived::ScriptsNotStopped(error).result());
            continue;
        }
        let output = match recorded.as_ref() {
            None => OutputDirProof::Absent,
            // One of the job's own working directories goes with them.
            Some(dir) if dirs.owned.contains(dir) => OutputDirProof::Absent,
            Some(dir) => prove_output_dir(dir, job_id, legacy_ok(&shared, dir)).await,
        };
        let listed = match (&output, recorded.as_ref()) {
            (OutputDirProof::Owned, Some(dir)) => Some(dir),
            (_, Some(dir)) if dirs.owned.contains(dir) => Some(dir),
            (
                OutputDirProof::Absent
                | OutputDirProof::Unreachable
                | OutputDirProof::NotManaged
                | OutputDirProof::Failed(_),
                Some(_),
            )
            | (_, None) => None,
        };
        match output {
            OutputDirProof::Unreachable => {
                outcomes.insert(
                    job_id,
                    NotArchived::Unreachable {
                        dir: Named(recorded),
                    }
                    .result(),
                );
                continue;
            }
            OutputDirProof::Failed(error) => {
                outcomes.insert(
                    job_id,
                    NotArchived::NotInspected {
                        dir: Named(recorded),
                        source: error,
                    }
                    .result(),
                );
                continue;
            }
            output => {
                // A job on a share is listed as it was sent: its folder here
                // is gone.
                let sent = if on_share.contains(&job_id) {
                    match record_sent_files(db, job_id, keep).await {
                        Ok(sent) => sent,
                        Err(error) => {
                            outcomes.insert(job_id, NotArchived::ShareUnread(error).result());
                            continue;
                        }
                    }
                } else {
                    None
                };
                let listing = match (sent, listed) {
                    (Some(sent), _) => Some(sent),
                    (None, Some(dir)) => record_output_files(dir, keep).await,
                    (None, None) => None,
                };
                if let Some(listing) = listing {
                    records.push((job_id, listing));
                }
                proven.push((job_id, recorded, dirs, output));
            }
        }
    }

    // Kept before the removal, so a stamp that fails after it loses nothing.
    if !records.is_empty() {
        let record_db = db.clone();
        let kept = records.clone();
        let recorded =
            tokio::task::spawn_blocking(move || record_db.record_archived_history_files(&kept))
                .await
                .map_err(weaver_server_db::persistence::StateError::TaskEnded)
                .and_then(|result| result);
        if let Err(error) = recorded {
            warn!(%error, "could not keep the record of output folders before removing them");
            let unkept = NotArchived::Unrecorded(error);
            let unrecorded = records
                .iter()
                .map(|(job_id, _)| *job_id)
                .collect::<BTreeSet<_>>();
            proven.retain(|(job_id, ..)| {
                if !unrecorded.contains(job_id) {
                    return true;
                }
                outcomes.insert(*job_id, unkept.result());
                false
            });
        }
    }

    // One failure answers for every job listed.
    let staying = staying(db, intermediate_dir, staging_roots, &listed_dirs)
        .await
        .map_err(std::sync::Arc::new);
    // A script that started after a job's barrier in step 3, such as one a
    // mark queued while later jobs were listed, stops before the job's files
    // go. Nothing is read again unless a script has started since.
    let removal_order: Vec<u64> = proven.iter().map(|(id, ..)| id.0).collect();
    let mut shares = SharedFiles::default();
    let mut stamp = Vec::new();
    for (turn, (job_id, recorded, dirs, output)) in proven.into_iter().enumerate() {
        #[cfg(any(test, feature = "test-support"))]
        archive_removals::run(archive_removals::Step::Turn(job_id));
        if scripted.waits(db, &removal_order[turn..]).await {
            shares.waited();
            if let Err(error) = retry_script_stop_wait(job_id, || {
                #[cfg(any(test, feature = "test-support"))]
                archive_removals::run(archive_removals::Step::Wait(job_id));
                weaver_server_postproc::post_processing::events::wait_for_job_events_stopped(
                    db, job_id.0,
                )
            })
            .await
            {
                outcomes.insert(job_id, NotArchived::ScriptsNotStopped(error).result());
                continue;
            }
        }
        let removal = remove_job_files(
            db,
            intermediate_dir,
            staging_roots,
            ProvenJob {
                job_id,
                recorded,
                output,
                dirs,
            },
            &shared,
        )
        .await;
        let removal = match (removal, listed_dirs.contains_key(&job_id)) {
            (Ok(mut removal), true) => match &staying {
                Ok(staying) => {
                    let gone = remove_shared_apart(
                        db,
                        intermediate_dir,
                        (job_id, &removal_order[turn..]),
                        &mut listed_dirs,
                        &mut shares,
                        staying.clone(),
                    )
                    .await;
                    match gone {
                        Ok(gone) => {
                            removal.removed += gone.removed;
                            for left in gone.not_managed {
                                if !removal.not_managed.contains(&left) {
                                    removal.not_managed.push(left);
                                }
                            }
                            Ok(removal)
                        }
                        Err(error) => {
                            Err(weaver_server_jobs::jobs::error::SchedulerError::Io(error))
                        }
                    }
                }
                Err(error) => Err(weaver_server_jobs::jobs::error::SchedulerError::Internal(
                    InternalFault::LiveTorrentsUnread(Box::new(error.clone())),
                )),
            },
            (removal, _) => removal,
        };
        let outcome = match removal {
            Err(error) => NotArchived::NotRemoved(error).result(),
            Ok(JobFilesRemoval { not_managed, .. }) if !not_managed.is_empty() => {
                NotArchived::LeftInPlace(not_managed).result()
            }
            Ok(JobFilesRemoval { removed, .. }) => {
                stamp.push(job_id);
                let outcome = if removed > 0 {
                    Outcome::Archived
                } else {
                    Outcome::AlreadyGone
                };
                Archive::new(outcome, Some(now), None)
            }
        };
        outcomes.insert(job_id, outcome);
    }

    if !stamp.is_empty() {
        let stamp_db = db.clone();
        let stamped = stamp.clone();
        let result =
            tokio::task::spawn_blocking(move || stamp_db.stamp_history_archived(&stamped, now))
                .await
                .map_err(weaver_server_db::persistence::StateError::TaskEnded)
                .and_then(|result| result);
        if let Err(error) = result {
            warn!(%error, "could not mark history entries archived");
            let unmarked = NotArchived::NotMarked(error);
            for job_id in stamp {
                outcomes.insert(job_id, unmarked.result());
            }
        }
    }
    Ok(outcomes)
}

// What a test runs at each job's turn of an archive's removals, and when
// that turn waits for the job's scripts, on the thread that archives.
#[cfg(any(test, feature = "test-support"))]
pub mod archive_removals {
    use std::cell::RefCell;

    use weaver_server_base::jobs::ids::JobId;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Step {
        Turn(JobId),
        Wait(JobId),
    }

    type Hook = Box<dyn FnMut(Step)>;

    thread_local! {
        static RUN: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    pub fn set(run: impl FnMut(Step) + 'static) {
        RUN.with(|slot| *slot.borrow_mut() = Some(Box::new(run)));
    }

    pub(super) fn run(step: Step) {
        let taken = RUN.with(|slot| slot.borrow_mut().take());
        if let Some(mut run) = taken {
            run(step);
            RUN.with(|slot| {
                let mut slot = slot.borrow_mut();
                if slot.is_none() {
                    *slot = Some(run);
                }
            });
        }
    }
}

struct JobFilesRemoval {
    // How many directories were on disk and went.
    removed: usize,
    // Directories of the job left on disk because nothing proves Weaver
    // manages them.
    not_managed: Vec<Location>,
}

// What a torrent's job lists, by where it is: `dir`, the folder its row
// records, and `base`, the one its files are under (`history_base`), which
// is another where they went to a folder of others' beside it. `root` and
// `led` are its row's (`HistoryList`).
#[derive(Clone)]
struct Listed {
    dir: Location,
    base: Location,
    files: Vec<HistoryFile>,
    root: Option<Location>,
    led: Option<String>,
}

impl Listed {
    fn of(dir: Location, list: HistoryList, intermediate_dir: &Location) -> Self {
        let HistoryList { files, root, led } = list;
        let base =
            crate::torrents::service::history_base(&dir, root.as_ref(), &files, intermediate_dir);
        Self {
            dir,
            base,
            files,
            root,
            led,
        }
    }

    // Whether its files' folder leads elsewhere than when they were written
    // there. For a thread that may block.
    fn leads_elsewhere(&self, intermediate_dir: &Location) -> bool {
        crate::torrents::service::history_leads_elsewhere(
            &self.dir,
            self.root.as_ref(),
            &self.files,
            intermediate_dir,
            self.led.as_deref(),
        )
    }

    // Its files, to ask who else lists them.
    fn left(&self, job_id: JobId) -> crate::torrents::shared::Left {
        crate::torrents::shared::Left {
            job_id,
            dir: self.base.clone(),
            paths: self
                .files
                .iter()
                .map(|file| Location::from_text(&file.path))
                .collect(),
        }
    }
}

// A job's recorded folder and the files its row lists: with a list, the
// folder is where those files are, and is no folder of the job's to prove or
// take; only what the list names goes.
fn take_listed(
    recorded: Option<Location>,
    list: Option<HistoryList>,
    intermediate_dir: &Location,
) -> (Option<Location>, Option<Listed>) {
    match (recorded, list) {
        (Some(dir), Some(list)) => (None, Some(Listed::of(dir, list, intermediate_dir))),
        (recorded, _) => (recorded, None),
    }
}

// A job with what was found to be its own on disk.
struct ProvenJob {
    job_id: JobId,
    // The output directory its row names, and what it proved to be.
    recorded: Option<Location>,
    output: OutputDirProof,
    dirs: JobCleanupDirs,
}

// One job's part of an archive, once its directories are proven and
// its scripts have stopped: its working directories, its recorded output
// directory when proven the job's, and its staging directories.
async fn remove_job_files<D: DeleteFilesDatabase>(
    db: &D,
    intermediate_dir: &Location,
    staging_roots: &[Location],
    job: ProvenJob,
    shared: &BTreeSet<String>,
) -> Result<JobFilesRemoval, weaver_server_jobs::jobs::error::SchedulerError> {
    let ProvenJob {
        job_id,
        recorded,
        output,
        dirs,
    } = job;
    let RemovedWorkingDirs {
        mut removed,
        left_in_place: mut not_managed,
    } = dirs.remove(intermediate_dir, job_id).await?;
    let leave = |dir: &Location, not_managed: &mut Vec<Location>| {
        if !not_managed.iter().any(|left| left == dir) {
            not_managed.push(dir.clone());
        }
    };
    match (output, recorded.as_ref()) {
        (OutputDirProof::Owned, Some(dir)) => {
            match remove_proven_output_dir(db, dir, job_id, legacy_ok(shared, dir)).await {
                Ok(OutputDirRemoval::Removed) => removed += 1,
                Ok(OutputDirRemoval::Absent) => {}
                Ok(OutputDirRemoval::NotManaged | OutputDirRemoval::Held) => {
                    leave(dir, &mut not_managed)
                }
                Err(error) => {
                    return Err(weaver_server_jobs::jobs::error::SchedulerError::Io(
                        OutputNotRemoved {
                            dir: dir.clone(),
                            source: error,
                        }
                        .into(),
                    ));
                }
            }
        }
        (OutputDirProof::NotManaged, Some(dir)) => leave(dir, &mut not_managed),
        (OutputDirProof::Absent | OutputDirProof::Unreachable | OutputDirProof::Failed(_), _)
        | (OutputDirProof::Owned | OutputDirProof::NotManaged, None) => {}
    }
    let staged = present_staging_dirs(staging_roots, job_id).await;
    weaver_server_jobs::jobs::working_dir::remove_job_staging(staging_roots, job_id).await?;
    removed += staged.len();
    Ok(JobFilesRemoval {
        removed,
        not_managed,
    })
}

#[cfg(test)]
mod not_archived_tests {
    use weaver_server_jobs::jobs::control::ArchiveHistoryOutcome as Outcome;

    use super::*;

    // The message an archive's result gives a client.
    #[test]
    fn a_refused_archive_gives_its_words() {
        let dir = || Location::local("/a/b");
        for (fault, outcome, words) in [
            (
                NotArchived::TorrentLive,
                Outcome::NotManaged,
                "the torrent is still live and its files are its own; remove the torrent to remove them",
            ),
            (
                NotArchived::LeftInPlace(vec![dir(), Location::local("/c")]),
                Outcome::NotManaged,
                "left /a/b, /c: not managed by Weaver",
            ),
            (
                NotArchived::Unreachable {
                    dir: Named(Some(dir())),
                },
                Outcome::Failed,
                "'/a/b' cannot be reached: neither it nor the folder holding it is there; nothing was removed",
            ),
            (
                NotArchived::NotInspected {
                    dir: Named(None),
                    source: std::io::Error::other("it failed"),
                },
                Outcome::Failed,
                "could not inspect '': it failed; nothing was removed",
            ),
        ] {
            let result = fault.result();
            assert_eq!(result.outcome, outcome);
            assert_eq!(result.message.as_deref(), Some(words));
        }
    }
}
