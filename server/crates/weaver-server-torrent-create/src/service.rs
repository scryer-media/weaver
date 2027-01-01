// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The torrent creation service: the operator's actions on torrent jobs, and
// the one runner that makes them. An action writes through the upload store
// and rings the runner; it never waits for a run. The runner runs one job at
// a time, oldest first, and only while torrents are on: when they go off the
// job under way stops and goes back to the queue.
//
// Every action takes the control lock for its writes, as the runner does to
// start a job and to settle it, so a job is never both started and changed
// by an action. The lock is held for database writes only, never for a run.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use weaver_server_base::jobs::ids::JobId;
use weaver_server_composition::Database;
use weaver_server_composition::tags::TagsQueries;
use weaver_server_db::persistence::StateError;
use weaver_server_disk::operations::disk::beneath::{
    Access, BeneathError, name_under, open_file_in, resolved_folder,
};
use weaver_server_disk::operations::disk::{StorageCapacity, StorageKind};
use weaver_server_disk::runtime::file_cache;
use weaver_server_disk::store::{DiskFolder, EntryKind, Location};
use weaver_server_posting::{PostingClock, UploadActivity, UploadChange};
use weaver_server_posting_store::{
    MadeTorrent, NewUploadJob, PostingStore, Settle, StatusMove, StoreError, TextsUnreadable,
    TorrentCode, TorrentJobFormat, TorrentOptions, TorrentTexts, UploadCounters, UploadJobRow,
    UploadKind, UploadStatus, UploadTorrentRow, check_tags, check_torrent_texts,
};
use weaver_server_torrent_store::torrents::metainfo;
use weaver_server_torrent_store::torrents::model::ContentLayout;
use weaver_server_torrent_store::torrents::sealed;
use weaver_server_torrents::torrents::service::{
    ActionError, AddError, AddRequest, AddSource, Placement, TorrentService,
};
use weaver_torrent::core::torrent_metainfo::MAX_TORRENT_FILE_BYTES;
use weaver_torrent::create::{
    self, CREATED_BY, CreateError, HashRun, HashingFault, Listing, Sameness, SourceReads,
    TorrentFormat, TorrentMeta,
};
use weaver_torrent::storage::ReadTurns;

use crate::code::code_of;
use crate::files::torrent_path;
use crate::snapshot::{self, Snapshot};

// What the service runs over.
pub struct TorrentCreateEnv {
    // The data folder: each job's .torrent goes under `posting/torrent`.
    pub data_dir: Arc<dyn Fn() -> PathBuf + Send + Sync>,
    // The disks whose read turns a hash takes; `None` hashes on turns of
    // its own.
    pub capacity: Option<Arc<StorageCapacity>>,
    // The threads one hash runs on.
    pub threads: usize,
    pub clock: Arc<PostingClock>,
    // Whether the server has uploads, and where whether a torrent job is
    // left is kept for upload presence.
    pub activity: UploadActivity,
    // Called on a blocking thread at each point a run passes, for a test to
    // hold the run there.
    #[cfg(test)]
    pub(crate) hold: Option<Arc<dyn Fn(RunPoint) + Send + Sync>>,
}

// The points a run passes that a test can hold it at.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunPoint {
    // Picked, before it is registered as running: no stop finds it yet.
    Picked,
    // Registered as running, before the source is listed and hashed.
    Hashing,
    // The .torrent written, before its seeding is added.
    Seeding,
}

impl TorrentCreateEnv {
    pub fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir: Arc::new(move || data_dir.clone()),
            capacity: None,
            threads: hash_threads(),
            clock: Arc::new(PostingClock::system()),
            activity: UploadActivity::default(),
            #[cfg(test)]
            hold: None,
        }
    }
}

// Every thread the machine has: one job hashes at a time, and it is as
// fast as the disk and the cores allow.
pub fn hash_threads() -> usize {
    std::thread::available_parallelism()
        .map(std::num::NonZero::get)
        .unwrap_or(1)
}

#[derive(Debug, thiserror::Error)]
pub enum TorrentCreateError {
    #[error("torrents are switched off")]
    Disabled,
    #[error("this server has no uploads")]
    Unavailable,
    #[error("{0}")]
    Refused(#[from] CreateError),
    #[error("{0}")]
    Invalid(RequestFault),
    #[error("there is no upload job {0}")]
    JobNotFound(u64),
    #[error("upload job {0} is not a torrent job")]
    NotTorrent(u64),
    #[error("torrent job {id} is {}: it cannot be {action}", status.as_str())]
    JobState {
        id: u64,
        status: UploadStatus,
        action: JobAction,
    },
    #[error("{0}")]
    CopyInvalid(CopyFault),
    #[error("the tracker's copy could not be added: {0}")]
    CopyNotAdded(CopyNotAdded),
    #[error("the file does not describe the same data as the torrent job {0} made")]
    CopyDifferent(u64),
    #[error("the .torrent of job {0} cannot be read: {1}")]
    FileUnreadable(u64, MadeUnreadable),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    State(#[from] StateError),
    #[error("a torrent creation task ended early: {0}")]
    Task(tokio::task::JoinError),
}

// What was asked of a torrent job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobAction {
    Pause,
    Resume,
    Cancel,
    Remove,
    // Its .torrent.
    Download,
    TakeCopy,
}

impl std::fmt::Display for JobAction {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Pause => "paused",
            Self::Resume => "resumed",
            Self::Cancel => "cancelled",
            Self::Remove => "removed",
            Self::Download => "downloaded",
            Self::TakeCopy => "given a tracker's copy",
        })
    }
}

// Why a request is refused before any disk is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RequestFault {
    #[error("the source must be an absolute path")]
    RelativeSource,
    // By its place in its list, from one.
    #[error("{list} {at} is not a URL, such as {}", list.example())]
    NotAUrl { list: UrlList, at: usize },
}

// A list of URLs a request gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UrlList {
    Trackers,
    WebSeeds,
}

impl UrlList {
    fn example(self) -> &'static str {
        match self {
            Self::Trackers => "udp://tracker.example:1337/announce",
            Self::WebSeeds => "https://files.example/",
        }
    }
}

impl std::fmt::Display for UrlList {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Trackers => "tracker",
            Self::WebSeeds => "web seed",
        })
    }
}

// Why a tracker's copy is not a torrent to compare.
#[derive(Debug, thiserror::Error)]
pub enum CopyFault {
    #[error("the torrent file is over {MAX_TORRENT_FILE_BYTES} bytes")]
    TooLarge,
    #[error("{0}")]
    Metainfo(metainfo::MetainfoFault),
    #[error("{0}")]
    Compare(CreateError),
}

// Why a tracker's copy does not seed.
#[derive(Debug, thiserror::Error)]
pub enum CopyNotAdded {
    #[error("{0}")]
    Add(AddError),
    // Its trackers or web seeds did not join the torrent already seeding.
    #[error("{0}")]
    Merge(ActionError),
}

impl TorrentCreateError {
    // The stable code a caller decides on, where the error has one.
    pub fn code(&self) -> Option<TorrentCode> {
        Some(match self {
            Self::Disabled => TorrentCode::TorrentsDisabled,
            Self::Unavailable => TorrentCode::UploadsUnavailable,
            Self::Refused(error) => code_of(error),
            Self::Invalid(_) | Self::Store(StoreError::TorrentOptions(_)) => {
                TorrentCode::OptionsInvalid
            }
            Self::Store(StoreError::Tags(_)) => TorrentCode::OptionsInvalid,
            Self::Store(StoreError::StateTooLarge(_)) => TorrentCode::SourceTooLarge,
            Self::JobNotFound(_) | Self::NotTorrent(_) => TorrentCode::JobNotFound,
            Self::JobState { .. } => TorrentCode::JobState,
            Self::CopyInvalid(_) => TorrentCode::CopyInvalid,
            Self::CopyNotAdded(_) => TorrentCode::CopyNotAdded,
            Self::CopyDifferent(_) => TorrentCode::CopyDifferent,
            Self::FileUnreadable(..) => TorrentCode::FileUnreadable,
            Self::Store(_) | Self::State(_) | Self::Task(_) => return None,
        })
    }

    // The smallest piece size that fits, for a refusal of too many pieces
    // or too large a .torrent.
    pub fn fits(&self) -> Option<u32> {
        match self {
            Self::Refused(error) => error.fits(),
            _ => None,
        }
    }
}

// A torrent job to make.
#[derive(Debug, Clone)]
pub struct TorrentRequest {
    // The job's name; the source's own name when none.
    pub name: Option<String>,
    // The file or folder the torrent is made of, absolute.
    pub source_path: PathBuf,
    pub format: TorrentFormat,
    // `None` chooses one from the payload's size.
    pub piece_length: Option<u32>,
    pub private: bool,
    pub ignore_dotfiles: bool,
    pub start_seeding: bool,
    pub trackers: Vec<Vec<String>>,
    pub web_seeds: Vec<String>,
    pub comment: Option<String>,
    pub source: Option<String>,
    pub tags: Vec<String>,
}

impl TorrentRequest {
    pub fn new(source_path: PathBuf) -> Self {
        Self {
            name: None,
            source_path,
            format: create::DEFAULT_FORMAT,
            piece_length: None,
            private: false,
            ignore_dotfiles: false,
            start_seeding: true,
            trackers: Vec::new(),
            web_seeds: Vec::new(),
            comment: None,
            source: None,
            tags: Vec::new(),
        }
    }
}

// What a torrent job would make, before it is made: nothing is hashed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentPreview {
    pub name: String,
    pub single_file: bool,
    pub format: TorrentFormat,
    pub files: usize,
    // The files' bytes, padding left out.
    pub total_bytes: u64,
    pub piece_length: u32,
    pub pieces: u32,
}

// What a tracker's copy of a made torrent became.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrackerCopyOutcome {
    // The copy is the same data: it seeds in place of the made torrent.
    Replaced(JobId),
    // The copy shares the made torrent's info hash: its trackers were added
    // to the torrent that seeds it.
    AlreadySeeding(JobId),
}

// Why a run is being stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum StopReason {
    None = 0,
    Pause = 1,
    Off = 2,
    Cancel = 3,
    Shutdown = 4,
    Remove = 5,
}

impl StopReason {
    fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Pause,
            2 => Self::Off,
            3 => Self::Cancel,
            4 => Self::Shutdown,
            5 => Self::Remove,
            _ => Self::None,
        }
    }
}

// The job a run is under way for, and what it has hashed.
pub(crate) struct LiveJob {
    id: u64,
    piece_length: u32,
    progress: AtomicU64,
    stop: create::Stop,
    // Hashed and written, its seeding being added: set under the control
    // lock as the run hands off to the add.
    seeding: AtomicBool,
    reason: AtomicU8,
}

impl LiveJob {
    pub(crate) fn new(id: u64, piece_length: u32) -> Self {
        Self {
            id,
            piece_length,
            progress: AtomicU64::new(0),
            stop: create::Stop::new(),
            seeding: AtomicBool::new(false),
            reason: AtomicU8::new(StopReason::None as u8),
        }
    }

    fn stop(&self, reason: StopReason) {
        // The first reason given stands: a cancel after a pause is still a
        // pause, as the posting runner keeps it.
        let _ = self.reason.compare_exchange(
            StopReason::None as u8,
            reason as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        self.stop.stop();
    }

    fn reason(&self) -> StopReason {
        StopReason::from_u8(self.reason.load(Ordering::Acquire))
    }

    fn hashed_pieces(&self) -> u64 {
        self.progress.load(Ordering::Relaxed) / u64::from(self.piece_length.max(1))
    }
}

#[derive(Default)]
struct Control {
    running: Option<Arc<LiveJob>>,
}

struct Inner {
    store: PostingStore<Database>,
    env: TorrentCreateEnv,
    torrents: Option<TorrentService>,
    stopping: AtomicBool,
    wake: Notify,
    control: Mutex<Control>,
    changes: watch::Sender<u64>,
    // Moves at the end of each look the runner takes at the queue.
    looks: watch::Sender<u64>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl Inner {
    fn control(&self) -> MutexGuard<'_, Control> {
        self.control.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // The rows of the jobs `change` names were written. Told by the task
    // that wrote them, right after, as posting tells of its own.
    fn changed(&self, change: UploadChange) {
        self.env.activity.job_changed(change);
        self.changes
            .send_modify(|count| *count = count.wrapping_add(1));
    }

    fn on(&self) -> bool {
        self.env.activity.available()
            && self
                .torrents
                .as_ref()
                .is_some_and(TorrentService::takes_new)
    }

    // Refuses what is done only while jobs are made.
    fn check_on(&self) -> Result<(), TorrentCreateError> {
        if !self.env.activity.available() {
            return Err(TorrentCreateError::Unavailable);
        }
        if !self.on() {
            return Err(TorrentCreateError::Disabled);
        }
        Ok(())
    }

    // Read again whether a torrent job is left, after one is made or goes.
    fn count_jobs(&self) {
        if let Err(error) = self
            .env
            .activity
            .refresh_torrent_jobs(|| self.store.any_job_of(UploadKind::Torrent))
        {
            tracing::warn!(%error, "could not read whether torrent jobs remain");
        }
    }

    // A refusal of `action` on job `id` as it stands.
    fn refused(&self, id: u64, action: JobAction) -> TorrentCreateError {
        match self.store.job(id) {
            Ok(Some(row)) => TorrentCreateError::JobState {
                id,
                status: row.status,
                action,
            },
            Ok(None) => TorrentCreateError::JobNotFound(id),
            Err(error) => error.into(),
        }
    }

    // Torrent job `id`, or a refusal for a job of the other kind.
    fn torrent_job(&self, id: u64) -> Result<UploadJobRow, TorrentCreateError> {
        let row = self
            .store
            .job(id)?
            .ok_or(TorrentCreateError::JobNotFound(id))?;
        if row.kind != UploadKind::Torrent {
            return Err(TorrentCreateError::NotTorrent(id));
        }
        Ok(row)
    }

    fn torrent_row(&self, id: u64) -> Result<UploadTorrentRow, TorrentCreateError> {
        self.store
            .torrent(id)?
            .ok_or(TorrentCreateError::NotTorrent(id))
    }
}

// The service. Cloned handles share one runner.
#[derive(Clone)]
pub struct TorrentCreateService {
    inner: Arc<Inner>,
}

async fn blocking<T, F>(f: F) -> Result<T, TorrentCreateError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, TorrentCreateError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(TorrentCreateError::Task)?
}

impl TorrentCreateService {
    // The service over `db`, making torrents for `torrents` to seed; with
    // none, torrents are off for it. Jobs a run was under way for go back to
    // the queue, and the runner waits for torrents to be on.
    pub async fn start(
        db: Database,
        env: TorrentCreateEnv,
        torrents: Option<TorrentService>,
    ) -> Self {
        let service = Self {
            inner: Arc::new(Inner {
                store: PostingStore::new(db),
                env,
                torrents,
                stopping: AtomicBool::new(false),
                wake: Notify::new(),
                control: Mutex::new(Control::default()),
                changes: watch::channel(0).0,
                looks: watch::channel(0).0,
                tasks: Mutex::new(Vec::new()),
            }),
        };
        let inner = Arc::clone(&service.inner);
        let recovered = blocking(move || {
            let _control = inner.control();
            let counts = inner.store.unsettled_counts(UploadKind::Torrent)?;
            if counts.interrupted > 0 {
                inner.store.move_all(
                    UploadKind::Torrent,
                    &[UploadStatus::Preparing],
                    UploadStatus::Queued,
                    None,
                    None,
                )?;
            }
            inner.count_jobs();
            Ok(())
        })
        .await;
        if let Err(error) = recovered {
            tracing::warn!(%error, "torrent jobs could not be read at start");
        }
        let mut tasks = vec![tokio::spawn(run(Arc::clone(&service.inner)))];
        if let Some(torrents) = &service.inner.torrents {
            tasks.push(tokio::spawn(watch_switch(
                Arc::clone(&service.inner),
                torrents.taking(),
            )));
        }
        *service
            .inner
            .tasks
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = tasks;
        service
    }

    pub fn store(&self) -> &PostingStore<Database> {
        &self.inner.store
    }

    // Whether torrents are on, so jobs are made and run.
    pub fn enabled(&self) -> bool {
        self.inner.on()
    }

    // A count that moves at each change of a job's row the service makes.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.inner.changes.subscribe()
    }

    // A count that moves at the end of each look the runner takes at the
    // queue.
    pub fn looks(&self) -> watch::Receiver<u64> {
        self.inner.looks.subscribe()
    }

    // The pieces job `id` has hashed, while a run is under way for it.
    pub fn hashed_pieces(&self, id: u64) -> Option<u64> {
        self.inner
            .control()
            .running
            .as_ref()
            .filter(|live| live.id == id)
            .map(|live| live.hashed_pieces())
    }

    // The pieces hashed for each of `ids`, in order, under one look.
    pub fn hashed_pieces_of(&self, ids: &[u64]) -> Vec<Option<u64>> {
        let running = self
            .inner
            .control()
            .running
            .as_ref()
            .map(|live| (live.id, live.hashed_pieces()));
        ids.iter()
            .map(|id| running.filter(|(running, _)| running == id).map(|(_, n)| n))
            .collect()
    }

    // What `request` would make: its files listed and its pieces laid out,
    // nothing hashed. Refused while torrents are off.
    pub async fn plan(
        &self,
        request: TorrentRequest,
    ) -> Result<TorrentPreview, TorrentCreateError> {
        self.inner.check_on()?;
        check_request(&request)?;
        blocking(move || {
            let (listing, plan) = lay_out(&request)?;
            Ok(preview(&listing, &plan))
        })
        .await
    }

    // Make a job: its source listed and laid out, the listing kept to check
    // against at its run, queued. Refused while torrents are off.
    pub async fn create(
        &self,
        mut request: TorrentRequest,
    ) -> Result<UploadJobRow, TorrentCreateError> {
        self.inner.check_on()?;
        // A URL listed again, in any tier, keeps its first place only, as
        // libtorrent's `create_torrent::add_tracker` keeps it.
        request.trackers = create::tracker_tiers(std::mem::take(&mut request.trackers));
        check_request(&request)?;
        let inner = Arc::clone(&self.inner);
        let row = blocking(move || {
            let (listing, plan) = lay_out(&request)?;
            let options = TorrentOptions {
                source_path: request.source_path.to_string_lossy().into_owned(),
                format: job_format(plan.format),
                piece_length: plan.piece_length,
                requested_piece_length: request.piece_length.unwrap_or(0),
                total_pieces: u64::from(plan.pieces),
                private: request.private,
                ignore_dotfiles: request.ignore_dotfiles,
                start_seeding: request.start_seeding,
            };
            let control = inner.control();
            let id = inner.store.create_torrent(
                NewUploadJob {
                    kind: UploadKind::Torrent,
                    name: request.name.clone().unwrap_or_else(|| plan.name.clone()),
                    created_at: inner.env.clock.unix_ms(),
                    profile_name: None,
                    base_dir: listing.save_path.to_string_lossy().into_owned(),
                    total_bytes: listing.files.iter().map(|file| file.length).sum(),
                    total_articles: u64::from(plan.pieces),
                    staging_bytes: 0,
                    plan_format: snapshot::SNAPSHOT_FORMAT,
                    plan: snapshot::encode(&listing),
                    tags: request.tags.clone(),
                    servers: Vec::new(),
                    password: None,
                },
                options,
                texts_of(&request),
            )?;
            inner.count_jobs();
            drop(control);
            inner.changed(UploadChange::Job(id));
            inner
                .store
                .job(id)?
                .ok_or(TorrentCreateError::JobNotFound(id))
        })
        .await?;
        self.inner.wake.notify_one();
        Ok(row)
    }

    // Keep a job for `request` that failed as it was made, with `error`
    // (its code and text): what qBittorrent's torrent creator does with a
    // task its run refuses. Nothing is listed or hashed, and it is kept and
    // pruned as any failed job. Refused while torrents are off, or for
    // options past their bounds.
    pub async fn create_failed(
        &self,
        mut request: TorrentRequest,
        error: (TorrentCode, String),
    ) -> Result<UploadJobRow, TorrentCreateError> {
        self.inner.check_on()?;
        request.trackers = create::tracker_tiers(std::mem::take(&mut request.trackers));
        check_request(&request)?;
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let source = &request.source_path;
            let name = request.name.clone().unwrap_or_else(|| {
                source
                    .file_name()
                    .map(|name| name.to_string_lossy().into_owned())
                    .unwrap_or_else(|| source.to_string_lossy().into_owned())
            });
            let base_dir = source
                .parent()
                .unwrap_or(source)
                .to_string_lossy()
                .into_owned();
            let requested = request.piece_length.unwrap_or(0);
            let options = TorrentOptions {
                source_path: source.to_string_lossy().into_owned(),
                format: job_format(request.format),
                piece_length: requested,
                requested_piece_length: requested,
                total_pieces: 0,
                private: request.private,
                ignore_dotfiles: request.ignore_dotfiles,
                start_seeding: request.start_seeding,
            };
            let now = inner.env.clock.unix_ms();
            let control = inner.control();
            let id = inner.store.create_failed_torrent(
                NewUploadJob {
                    kind: UploadKind::Torrent,
                    name,
                    created_at: now,
                    profile_name: None,
                    base_dir,
                    total_bytes: 0,
                    total_articles: 0,
                    staging_bytes: 0,
                    plan_format: snapshot::SNAPSHOT_FORMAT,
                    plan: Vec::new(),
                    tags: request.tags.clone(),
                    servers: Vec::new(),
                    password: None,
                },
                options,
                texts_of(&request),
                now,
                (error.0.into(), error.1),
            )?;
            inner.count_jobs();
            drop(control);
            inner.changed(UploadChange::Job(id));
            inner
                .store
                .job(id)?
                .ok_or(TorrentCreateError::JobNotFound(id))
        })
        .await
    }

    // Pause job `id`: a run under way stops, its hashing lost; a queued job
    // waits for a resume. Refused once the run is adding its seeding: the
    // job is about to settle created, and nothing is recorded.
    pub async fn pause(&self, id: u64) -> Result<(), TorrentCreateError> {
        self.set_paused(vec![id], true).await?.into_iter().collect()
    }

    // Resume paused job `id`: it goes back to the queue and is hashed from
    // its start. Refused while torrents are off.
    pub async fn resume(&self, id: u64) -> Result<(), TorrentCreateError> {
        self.set_paused(vec![id], false)
            .await?
            .into_iter()
            .collect()
    }

    // Pause each job of `ids`, or resume it: what came of each, in the
    // order given, with every row written in one transaction, one change
    // told and at most one ring of the runner. The outer error is of them
    // all, and none of them moved.
    pub async fn set_paused(
        &self,
        ids: Vec<u64>,
        paused: bool,
    ) -> Result<Vec<Result<(), TorrentCreateError>>, TorrentCreateError> {
        let (action, from, to) = match paused {
            true => (JobAction::Pause, UploadStatus::Queued, UploadStatus::Paused),
            false => {
                self.inner.check_on()?;
                (
                    JobAction::Resume,
                    UploadStatus::Paused,
                    UploadStatus::Queued,
                )
            }
        };
        let inner = Arc::clone(&self.inner);
        let answers = blocking(move || {
            let control = inner.control();
            let running = control.running.as_ref().filter(|_| paused);
            let stopping = running.filter(|live| ids.contains(&live.id));
            let rest: Vec<u64> = ids
                .iter()
                .copied()
                .filter(|id| stopping.is_none_or(|live| live.id != *id))
                .collect();
            let mut moves = inner
                .store
                .move_each(&rest, Some(UploadKind::Torrent), &[from], to)?
                .into_iter();
            // Refused once it adds its seeding.
            let stopped = stopping.is_some_and(|live| !live.seeding.load(Ordering::Acquire));
            if let Some(live) = stopping.filter(|_| stopped) {
                live.stop(StopReason::Pause);
            }
            let answers: Vec<_> = ids
                .iter()
                .map(|&id| {
                    if stopping.is_some_and(|live| live.id == id) {
                        return match stopped {
                            true => Ok(()),
                            false => Err(inner.refused(id, action)),
                        };
                    }
                    match moves.next() {
                        Some(StatusMove::Moved) => Ok(()),
                        Some(StatusMove::Stands {
                            kind: UploadKind::Usenet,
                            ..
                        }) => Err(TorrentCreateError::NotTorrent(id)),
                        Some(StatusMove::Stands {
                            kind: UploadKind::Torrent,
                            status,
                        }) => Err(TorrentCreateError::JobState { id, status, action }),
                        Some(StatusMove::Gone) => Err(TorrentCreateError::JobNotFound(id)),
                        Some(StatusMove::Passed) | None => Err(inner.refused(id, action)),
                    }
                })
                .collect();
            let done = ids.iter().zip(&answers);
            let done: Vec<u64> = done
                .filter_map(|(id, answer)| answer.is_ok().then_some(*id))
                .collect();
            if !done.is_empty() {
                inner.changed(UploadChange::Jobs(done));
            }
            Ok(answers)
        })
        .await?;
        if !paused && answers.iter().any(Result::is_ok) {
            self.inner.wake.notify_one();
        }
        Ok(answers)
    }

    // Cancel job `id`: a run under way stops, and the job settles
    // cancelled. Refused once the run is adding its seeding, as a pause is.
    pub async fn cancel(&self, id: u64) -> Result<(), TorrentCreateError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let control = inner.control();
            if let Some(live) = control.running.as_ref().filter(|live| live.id == id) {
                if live.seeding.load(Ordering::Acquire) {
                    return Err(inner.refused(id, JobAction::Cancel));
                }
                live.stop(StopReason::Cancel);
                inner.changed(UploadChange::Job(id));
                return Ok(());
            }
            let row = inner.torrent_job(id)?;
            if row.status.settled() {
                return Err(inner.refused(id, JobAction::Cancel));
            }
            inner.store.settle_torrent(
                id,
                settle(&inner, &row, UploadStatus::Cancelled, None),
                None,
                None,
            )?;
            inner.changed(UploadChange::Job(id));
            Ok(())
        })
        .await
    }

    // Remove job `id`, settled or not running: its row and its .torrent go.
    // A torrent seeding what it made is left alone. The row it had.
    pub async fn remove(&self, id: u64) -> Result<UploadJobRow, TorrentCreateError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let control = inner.control();
            if control.running.as_ref().is_some_and(|live| live.id == id) {
                return Err(inner.refused(id, JobAction::Remove));
            }
            let removed = remove_now(&inner, id)?;
            inner.count_jobs();
            inner.changed(UploadChange::Job(id));
            Ok(removed)
        })
        .await
    }

    // Delete job `id` whatever its state, as qBittorrent's `deleteTask`
    // deletes a task: a run under way stops and its job is removed when the
    // run ends, also once past its hashing while its seeding is added; any
    // other job is removed now.
    pub async fn delete(&self, id: u64) -> Result<(), TorrentCreateError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let control = inner.control();
            match control.running.as_ref().filter(|live| live.id == id) {
                Some(live) => live.stop(StopReason::Remove),
                None => {
                    remove_now(&inner, id)?;
                    inner.count_jobs();
                }
            }
            inner.changed(UploadChange::Job(id));
            Ok(())
        })
        .await
    }

    // The source of torrent job `id`, as it was given when it was made.
    pub async fn source_path(&self, id: u64) -> Result<String, TorrentCreateError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            inner.torrent_job(id)?;
            Ok(inner.torrent_row(id)?.options.source_path)
        })
        .await
    }

    // The .torrent job `id` made: its name for a download, and its bytes,
    // checked against the length and hash the job recorded.
    pub async fn torrent_file(&self, id: u64) -> Result<(String, Bytes), TorrentCreateError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let row = inner.torrent_job(id)?;
            let made = inner
                .torrent_row(id)?
                .made
                .ok_or_else(|| inner.refused(id, JobAction::Download))?;
            let bytes = read_made(&inner, id, &made)?;
            Ok((format!("{}.torrent", row.name), bytes))
        })
        .await
    }

    // Add the tracker's copy of the torrent job `id` made, as a private
    // tracker hands one back: the same data seeds under it in place of the
    // made one. A copy of other data is refused, and nothing is added or
    // changed. Refused while torrents are off. It seeds where the job's
    // source lies, whoever asks: an entry point checks its caller against
    // `source_path` first.
    pub async fn add_tracker_copy(
        &self,
        id: u64,
        copy: Vec<u8>,
    ) -> Result<TrackerCopyOutcome, TorrentCreateError> {
        self.inner.check_on()?;
        let Some(torrents) = self.inner.torrents.clone() else {
            return Err(TorrentCreateError::Disabled);
        };
        if copy.len() > MAX_TORRENT_FILE_BYTES {
            return Err(TorrentCreateError::CopyInvalid(CopyFault::TooLarge));
        }
        let inner = Arc::clone(&self.inner);
        let (torrent, sameness, (tiers, web_seeds), copy, tags) = blocking(move || {
            let row = inner.torrent_job(id)?;
            let torrent = inner.torrent_row(id)?;
            let made = match (&row.status, &torrent.made) {
                (UploadStatus::Created, Some(made)) => made.clone(),
                _ => return Err(inner.refused(id, JobAction::TakeCopy)),
            };
            let ours = read_made(&inner, id, &made)?;
            let parsed = metainfo::parse(&copy)
                .map_err(|fault| TorrentCreateError::CopyInvalid(CopyFault::Metainfo(fault)))?;
            let tiers = tiers_of(&parsed);
            let web_seeds = url_seeds_of(&copy);
            let copy = Bytes::from(copy);
            let sameness = create::compare(&ours, &copy)
                .map_err(|error| TorrentCreateError::CopyInvalid(CopyFault::Compare(error)))?;
            Ok((
                torrent,
                sameness,
                (tiers, web_seeds),
                copy,
                job_tags(&inner, id),
            ))
        })
        .await?;
        if sameness == Sameness::Different {
            return Err(TorrentCreateError::CopyDifferent(id));
        }
        let added = torrents
            .add(seeding_add(
                &torrent.options.source_path,
                copy.to_vec(),
                tags,
            ))
            .await;
        let added = match (sameness, added) {
            (Sameness::SameInfoHash, Err(AddError::Duplicate(existing))) => {
                // qBittorrent's merge of a duplicate add: the copy's trackers
                // and its web seeds join the torrent already seeding. The
                // seeds are the copy's, named by the tracker's file, never
                // the operator's.
                torrents
                    .add_trackers(existing, tiers)
                    .await
                    .map_err(|error| {
                        TorrentCreateError::CopyNotAdded(CopyNotAdded::Merge(error))
                    })?;
                torrents
                    .add_torrent_named_web_seeds(existing, web_seeds)
                    .await
                    .map_err(|error| {
                        TorrentCreateError::CopyNotAdded(CopyNotAdded::Merge(error))
                    })?;
                return Ok(TrackerCopyOutcome::AlreadySeeding(existing));
            }
            (_, Err(error)) => {
                return Err(TorrentCreateError::CopyNotAdded(CopyNotAdded::Add(error)));
            }
            (_, Ok(added)) => added,
        };
        if let Some(made) = torrent.seed_job_id.filter(|made| *made != added.0) {
            // The made torrent's files are the source: never deleted.
            if let Err(error) = torrents.remove(JobId(made), false).await {
                tracing::warn!(job = id, %error, "the made torrent could not be removed");
            }
        }
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let _control = inner.control();
            inner.store.set_torrent_seed(id, Some(added.0))?;
            inner.changed(UploadChange::Job(id));
            Ok(())
        })
        .await?;
        Ok(TrackerCopyOutcome::Replaced(added))
    }

    // Stop the runner: a run under way stops and its job stays preparing,
    // for the next start to queue again.
    pub async fn shutdown(&self) {
        self.inner.stopping.store(true, Ordering::Release);
        if let Some(live) = &self.inner.control().running {
            live.stop(StopReason::Shutdown);
        }
        self.inner.wake.notify_one();
        let tasks = std::mem::take(
            &mut *self
                .inner
                .tasks
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        // The runner ends at its next look; the switch watcher never ends on
        // its own.
        let mut tasks = tasks.into_iter();
        let runner = tasks.next();
        for watcher in tasks {
            watcher.abort();
        }
        if let Some(runner) = runner {
            let _ = runner.await;
        }
    }
}

// Refusals that need no disk: the bounds the store checks at the write.
fn check_request(request: &TorrentRequest) -> Result<(), TorrentCreateError> {
    if !request.source_path.is_absolute() {
        return Err(TorrentCreateError::Invalid(RequestFault::RelativeSource));
    }
    check_tags(&request.tags)?;
    check_torrent_texts(&texts_of(request))?;
    // Each URL, bounded above, parses as the tracker-add path parses one.
    // A refusal names it by its place in the list, never by its text: a
    // tracker URL may hold a passkey.
    let lists = [
        (
            UrlList::Trackers,
            request.trackers.iter().flatten().collect::<Vec<_>>(),
        ),
        (UrlList::WebSeeds, request.web_seeds.iter().collect()),
    ];
    for (list, urls) in lists {
        for (at, url) in urls.into_iter().enumerate() {
            if weaver_torrent::Url::parse(url.trim()).is_err() {
                return Err(TorrentCreateError::Invalid(RequestFault::NotAUrl {
                    list,
                    at: at + 1,
                }));
            }
        }
    }
    Ok(())
}

fn texts_of(request: &TorrentRequest) -> TorrentTexts {
    TorrentTexts {
        trackers: request.trackers.clone(),
        web_seeds: request.web_seeds.clone(),
        comment: request.comment.clone(),
        source: request.source.clone(),
    }
}

fn lay_out(request: &TorrentRequest) -> Result<(Listing, create::Plan), TorrentCreateError> {
    let listing = create::list_source(&request.source_path, request.ignore_dotfiles)?;
    let plan = create::plan(&listing, request.format, request.piece_length)?;
    Ok((listing, plan))
}

fn preview(listing: &Listing, plan: &create::Plan) -> TorrentPreview {
    TorrentPreview {
        name: plan.name.clone(),
        single_file: plan.single_file,
        format: plan.format,
        files: listing.files.len(),
        total_bytes: listing.files.iter().map(|file| file.length).sum(),
        piece_length: plan.piece_length,
        pieces: plan.pieces,
    }
}

pub(crate) fn job_format(format: TorrentFormat) -> TorrentJobFormat {
    match format {
        TorrentFormat::V1 => TorrentJobFormat::V1,
        TorrentFormat::V2 => TorrentJobFormat::V2,
        TorrentFormat::Hybrid => TorrentJobFormat::Hybrid,
    }
}

fn engine_format(format: TorrentJobFormat) -> TorrentFormat {
    match format {
        TorrentJobFormat::V1 => TorrentFormat::V1,
        TorrentJobFormat::V2 => TorrentFormat::V2,
        TorrentJobFormat::Hybrid => TorrentFormat::Hybrid,
    }
}

// The tracker tiers a parsed torrent lists, in order.
fn tiers_of(parsed: &metainfo::Parsed) -> Vec<Vec<String>> {
    let mut tiers: Vec<Vec<String>> = Vec::new();
    for tracker in &parsed.trackers {
        let tier = tracker.tier as usize;
        if tiers.len() <= tier {
            tiers.resize_with(tier + 1, Vec::new);
        }
        tiers[tier].push(tracker.url.clone());
    }
    tiers.retain(|tier| !tier.is_empty());
    tiers
}

// The add that seeds `bytes` where the source lies, its files as the
// torrent lists them, in seed mode: the source is taken as complete and each
// piece is checked as a peer first asks for it.
fn seeding_add(source_path: &str, bytes: Vec<u8>, tags: Vec<String>) -> AddRequest {
    let save_path = Path::new(source_path)
        .parent()
        .map(|parent| parent.to_string_lossy().into_owned());
    AddRequest {
        source: AddSource::Metainfo(bytes),
        category: None,
        policy_override: None,
        paused: false,
        forced: false,
        unpack: Some(false),
        metadata: Vec::new(),
        upload_limit: None,
        download_limit: None,
        placement: Placement {
            save_path,
            layout: Some(ContentLayout::Original),
            download_path: None,
            seed_mode: true,
            no_download_path: false,
        },
        tags,
    }
}

// The BEP 19 web seeds a torrent's `url-list` names, as a session reads
// them (libtorrent `torrent_info::web_seeds`, which qBittorrent's merge of a
// duplicate add hands to `add_url_seed`): none for one that does not read.
fn url_seeds_of(bytes: &[u8]) -> Vec<String> {
    let Ok(meta) = weaver_torrent::torrent_from_bytes(bytes) else {
        return Vec::new();
    };
    let Ok(info) = meta.info.data.clone().validate() else {
        return Vec::new();
    };
    let multi_file = info.iter_file_details().nth(1).is_some();
    meta.web_seeds(multi_file)
        .into_iter()
        .filter(|seed| seed.kind == weaver_torrent::WebSeedKind::Url)
        .map(|seed| seed.url)
        .collect()
}

// Job `id`'s tags, for the torrent seeding what it made. One that cannot be
// read leaves the torrent untagged: the seeding still goes ahead.
fn job_tags(inner: &Inner, id: u64) -> Vec<String> {
    inner
        .store
        .database()
        .job_tags(JobId(id))
        .unwrap_or_else(|error| {
            tracing::warn!(job = id, %error, "a torrent job's tags could not be read");
            Vec::new()
        })
}

// The .torrent a job made, as it is kept: sealed with the instance key, as
// its tracker and web seed URLs may carry a passkey. Without a kept key
// one that lists no such URL holds no secret and is kept as made; one that
// lists any is not kept.
fn seal_made(inner: &Inner, bytes: &[u8]) -> std::io::Result<Vec<u8>> {
    let key = inner.store.database().encryption_key();
    let carries_urls = || {
        metainfo::parse(bytes).map_or(true, |parsed| !tiers_of(&parsed).is_empty())
            || !url_seeds_of(bytes).is_empty()
    };
    if sealed::kept_key(key).is_err() && !carries_urls() {
        return Ok(bytes.to_vec());
    }
    sealed::seal_metainfo(key, bytes).map_err(|error| std::io::Error::other(error.to_string()))
}

// The .torrent `made` records, read, checked against its length and hash,
// and opened.
fn read_made(inner: &Inner, id: u64, made: &MadeTorrent) -> Result<Bytes, TorrentCreateError> {
    read_made_torrent(inner.store.database(), made)
        .map(Bytes::from)
        .map_err(|error| TorrentCreateError::FileUnreadable(id, error))
}

// Why a made .torrent could not be read.
#[derive(Debug, thiserror::Error)]
pub enum MadeUnreadable {
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Refused(MadeRefused),
}

// Why a made .torrent that was read is not served.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum MadeRefused {
    #[error("it changed since it was made")]
    Changed,
    #[error("its recorded length is over the bound")]
    LengthOverBound,
    #[error("{0}")]
    Unopened(sealed::Unopened),
}

// A made .torrent, read whole, checked against the hash its job recorded,
// opened with the instance key, and checked against the length its job
// recorded: what its downloads serve. The hash is of the file as kept, the
// length of the .torrent inside it.
pub fn read_made_torrent(db: &Database, made: &MadeTorrent) -> Result<Vec<u8>, MadeUnreadable> {
    let changed = || MadeUnreadable::Refused(MadeRefused::Changed);
    if made.len > MAX_TORRENT_FILE_BYTES as u64 {
        return Err(MadeUnreadable::Refused(MadeRefused::LengthOverBound));
    }
    let stored = std::fs::read(&made.path)?;
    if *blake3::hash(&stored).as_bytes() != made.blake3 {
        return Err(changed());
    }
    let opened = sealed::open_metainfo(db.encryption_key(), stored)
        .map_err(|why| MadeUnreadable::Refused(MadeRefused::Unopened(why)))?;
    if opened.len() as u64 != made.len {
        return Err(changed());
    }
    Ok(opened)
}

fn settle(
    inner: &Inner,
    row: &UploadJobRow,
    status: UploadStatus,
    error: Option<(TorrentCode, String)>,
) -> Settle {
    let now = inner.env.clock.unix_ms();
    let elapsed = row
        .started_at
        .map_or(0, |started| u64::try_from(now - started).unwrap_or(0));
    Settle {
        status,
        settled_at: now,
        counters: UploadCounters {
            elapsed_ms: elapsed,
            ..row.counters
        },
        totals: None,
        failure: None,
        error: error.map(|(code, text)| (code.into(), text)),
        nzb: None,
    }
}

// Each turn of the torrent switch: when torrents go off the run under way
// stops and its job goes back to the queue; when they come on the runner is
// rung.
async fn watch_switch(inner: Arc<Inner>, mut taking: watch::Receiver<bool>) {
    while taking.changed().await.is_ok() {
        if !*taking.borrow_and_update()
            && let Some(live) = &inner.control().running
        {
            live.stop(StopReason::Off);
        }
        inner.wake.notify_one();
    }
}

async fn run(inner: Arc<Inner>) {
    loop {
        let woken = inner.wake.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        if inner.stopping.load(Ordering::Acquire) {
            return;
        }
        while inner.on() && !inner.stopping.load(Ordering::Acquire) {
            let picked = {
                let inner = Arc::clone(&inner);
                blocking(move || Ok(inner.store.next_queued(UploadKind::Torrent, None, 0)?)).await
            };
            match picked {
                Ok(Some(id)) => {
                    if !run_job(&inner, id).await {
                        break;
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    tracing::warn!(%error, "the torrent job queue could not be read");
                    break;
                }
            }
        }
        inner
            .looks
            .send_modify(|count| *count = count.wrapping_add(1));
        woken.await;
    }
}

// What a run made, before it is written.
#[derive(Debug)]
pub(crate) struct Made {
    bytes: Bytes,
    info_hashes: weaver_torrent::core::InfoHashes,
}

// What a picked job was saved with that cannot be read back, now or on a
// later try.
#[derive(Debug, thiserror::Error)]
enum SavedUnreadable {
    #[error("the job's saved trackers could not be read back: {0}")]
    Texts(#[source] TextsUnreadable),
    #[error("the job's saved listing could not be read back: {0}")]
    Listing(#[source] snapshot::StateUnread),
}

// Fails queued job `id`, which cannot start for `why`.
fn settle_unreadable(
    inner: &Inner,
    id: u64,
    why: &SavedUnreadable,
) -> Result<(), TorrentCreateError> {
    let row = inner.torrent_job(id)?;
    let failure = (TorrentCode::StateUnreadable, why.to_string());
    inner.store.settle_torrent(
        id,
        settle(inner, &row, UploadStatus::Failed, Some(failure)),
        None,
        None,
    )?;
    Ok(())
}

// How a picked job's start went.
enum Begun {
    // Started: registered as running in the same look that moved it to
    // preparing, so no action sees it preparing and not running.
    Running(
        Box<(UploadTorrentRow, TorrentTexts)>,
        Option<Snapshot>,
        Arc<LiveJob>,
    ),
    // What it was saved with could not be read back (`SavedUnreadable`): it
    // failed, and the next job is picked.
    Unreadable,
    // Nothing to start: gone, no longer queued, or the runner is stopping
    // or torrents went off since it was picked.
    Not,
}

// Run the picked job to its end. False when it could not be started and is
// still queued: the turn ends there, and the next wake looks again.
async fn run_job(inner: &Arc<Inner>, id: u64) -> bool {
    let begun = {
        let inner = Arc::clone(inner);
        blocking(move || {
            #[cfg(test)]
            if let Some(hold) = &inner.env.hold {
                hold(RunPoint::Picked);
            }
            let mut control = inner.control();
            // A shutdown or switch-off that came since the pick found no run
            // to stop; one that comes later finds this one registered.
            if !inner.on() || inner.stopping.load(Ordering::Acquire) {
                return Ok(Begun::Not);
            }
            let Some(torrent) = inner.store.torrent(id)? else {
                return Ok(Begun::Not);
            };
            let unreadable = |why| {
                settle_unreadable(&inner, id, &why)?;
                Ok(Begun::Unreadable)
            };
            let texts = match inner.store.torrent_texts_read(id)? {
                None => TorrentTexts::default(),
                Some(Ok(texts)) => texts,
                Some(Err(why)) => return unreadable(SavedUnreadable::Texts(why)),
            };
            let kept = match inner.store.load_state(id)? {
                Some(state) => match snapshot::decode(state.plan_format, &state.plan) {
                    Ok(kept) => Some(kept),
                    Err(why) => return unreadable(SavedUnreadable::Listing(why)),
                },
                None => None,
            };
            if !inner.store.begin(id, inner.env.clock.unix_ms())? {
                return Ok(Begun::Not);
            }
            let live = Arc::new(LiveJob::new(id, torrent.options.piece_length));
            control.running = Some(Arc::clone(&live));
            inner.env.activity.set_torrent_running(true);
            Ok(Begun::Running(Box::new((torrent, texts)), kept, live))
        })
        .await
    };
    let ((torrent, texts), kept, live) = match begun {
        Ok(Begun::Running(torrent, kept, live)) => (*torrent, kept, live),
        Ok(Begun::Unreadable) => {
            inner.changed(UploadChange::Job(id));
            return true;
        }
        Ok(Begun::Not) => return true,
        Err(error) => {
            tracing::warn!(job = id, %error, "a torrent job could not be started");
            return false;
        }
    };
    inner.changed(UploadChange::Job(id));

    let made = {
        let options = torrent.options.clone();
        let live = Arc::clone(&live);
        let capacity = inner.env.capacity.clone();
        let threads = inner.env.threads;
        let now = u64::try_from(inner.env.clock.unix_ms() / 1000).unwrap_or(0);
        #[cfg(test)]
        let hold = inner.env.hold.clone();
        tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            if let Some(hold) = hold {
                hold(RunPoint::Hashing);
            }
            make(
                &options,
                &texts,
                kept,
                &live,
                capacity.as_deref(),
                threads,
                now,
            )
        })
        .await
        .unwrap_or_else(|error| Err(CreateError::Hashing(HashingFault::Ended(error))))
    };

    let ended = {
        let inner = Arc::clone(inner);
        let live = Arc::clone(&live);
        let options = torrent.options.clone();
        blocking(move || end(&inner, id, &options, &live, made)).await
    };
    let seeded = match ended {
        Ok(seed) => seed,
        Err(error) => {
            tracing::warn!(job = id, %error, "a torrent job's end could not be written");
            inner.control().running = None;
            inner.env.activity.set_torrent_running(false);
            None
        }
    };
    if let Some((bytes, made)) = seeded {
        #[cfg(test)]
        if let Some(hold) = inner.env.hold.clone() {
            let _ = tokio::task::spawn_blocking(move || hold(RunPoint::Seeding)).await;
        }
        seed(inner, id, &torrent.options, bytes, made, &live).await;
    }
    inner.changed(UploadChange::Job(id));
    true
}

// The folder a source is read from, held open from before it is listed, and
// the read-ahead a hash asks of the system. A job's source is saved with its
// links resolved: a link in its path was put there since, and is refused.
pub(crate) struct HeldSource {
    // The source's own folder, or the one its single file is in.
    root: Location,
    dir: DiskFolder,
    single_file: bool,
}

impl HeldSource {
    pub(crate) fn open(source: &Path) -> Result<Self, CreateError> {
        let unread = |error: std::io::Error| CreateError::Io {
            path: source.to_path_buf(),
            source: error,
        };
        let whole = Location::local(source);
        let (Some(above), Some(name)) = (whole.parent(), source.file_name()) else {
            return Err(CreateError::NotAFile(source.to_path_buf()));
        };
        let parent = resolved_folder(&above).map_err(|refused| match refused {
            BeneathError::Outside { .. } | BeneathError::NotUnder { .. } => {
                CreateError::SourceChanged
            }
            BeneathError::Io(error) => unread(error),
        })?;
        match parent.kind_of(name).map_err(|error| unread(error.into()))? {
            EntryKind::Folder => Ok(Self {
                dir: parent.folder(name).map_err(|error| unread(error.into()))?,
                root: whole,
                single_file: false,
            }),
            EntryKind::File => Ok(Self {
                root: above,
                dir: parent,
                single_file: true,
            }),
            EntryKind::Link => Err(CreateError::SourceChanged),
            EntryKind::Other => Err(CreateError::NotAFile(source.to_path_buf())),
        }
    }
}

impl create::ReadHints for HeldSource {
    // Under the folder held, whatever its path leads to since: a link inside
    // it is followed as far as it stays inside, as the listing does.
    fn open(&self, path: &Path) -> std::io::Result<std::fs::File> {
        let at = Location::local(path);
        let name = name_under(&self.root, &at)?;
        let file = match self.single_file {
            true => self.dir.open(&name)?,
            false => open_file_in(&self.dir, &self.root, &name, Access::Read)?,
        };
        Ok(file.into_local()?)
    }

    fn sequential(&self, file: &std::fs::File) {
        file_cache::advise_sequential(file);
    }

    fn will_read(&self, file: &std::fs::File, offset: u64, len: u64) {
        file_cache::advise_will_need(file, offset, len);
    }
}

// How a source on a volume of `kind` is read: by every thread at once only
// on one known to be solid-state. One that spins, a network share, one
// whose kind is not known and a source on no known volume are read by one
// reader, front to back.
pub(crate) fn source_reads(kind: Option<StorageKind>) -> SourceReads {
    match kind {
        Some(StorageKind::Solid) => SourceReads::AtOnce,
        Some(StorageKind::Rotational | StorageKind::Network | StorageKind::Unknown) | None => {
            SourceReads::InOrder
        }
    }
}

// List, check, lay out and hash the source, off the runtime.
pub(crate) fn make(
    options: &TorrentOptions,
    texts: &TorrentTexts,
    kept: Option<Snapshot>,
    live: &LiveJob,
    capacity: Option<&StorageCapacity>,
    threads: usize,
    now: u64,
) -> Result<Made, CreateError> {
    let source = Path::new(&options.source_path);
    let held = HeldSource::open(source)?;
    let listing = create::list_source(source, options.ignore_dotfiles)?;
    if kept.is_some_and(|kept| kept != snapshot::of(&listing)) {
        return Err(CreateError::SourceChanged);
    }
    let plan = create::plan(
        &listing,
        engine_format(options.format),
        Some(options.piece_length),
    )?;
    let (read_turns, reads) = match capacity {
        Some(capacity) => {
            let volume = capacity.volume(&Location::local(source));
            let turns = capacity.volume_reads(&volume);
            (
                ReadTurns::new(Arc::clone(turns.turns()), turns.whole_pieces()),
                source_reads(Some(capacity.kind_on_disk(volume.disk.as_ref()))),
            )
        }
        None => (ReadTurns::private(), source_reads(None)),
    };
    let hashes = create::hash(
        &listing,
        &plan,
        &HashRun {
            threads,
            reads,
            read_turns,
            progress: &live.progress,
            stop: &live.stop,
            hints: &held,
        },
    )?;
    let meta = TorrentMeta {
        trackers: texts.trackers.clone(),
        web_seeds: texts.web_seeds.clone(),
        comment: texts.comment.clone(),
        created_by: Some(CREATED_BY.to_owned()),
        creation_date: i64::try_from(now).ok(),
        private: options.private,
        source: texts.source.clone(),
        ssl_cert: None,
    };
    let created = create::finish(&listing, &plan, &meta, &hashes)?;
    Ok(Made {
        bytes: created.torrent_bytes(),
        info_hashes: created.info_hashes(),
    })
}

// Remove job `id`, not running and in a removable state: its row and its
// .torrent. Called under the control lock.
fn remove_now(inner: &Inner, id: u64) -> Result<UploadJobRow, TorrentCreateError> {
    let row = inner.torrent_job(id)?;
    if !row.status.removable() {
        return Err(inner.refused(id, JobAction::Remove));
    }
    let Some((removed, torrent_path)) = inner.store.remove(id)? else {
        return Err(inner.refused(id, JobAction::Remove));
    };
    if let Some(path) = torrent_path {
        weaver_server_posting::delete_file(Path::new(&path));
    }
    Ok(removed)
}

// Write a run's end: the stop it was asked for, its failure, or its
// .torrent. A made torrent to seed comes back, its row still preparing and
// the run still registered, for the add to settle it; any other end leaves
// the run in the same look that writes the row.
fn end(
    inner: &Inner,
    id: u64,
    options: &TorrentOptions,
    live: &LiveJob,
    made: Result<Made, CreateError>,
) -> Result<Option<(Bytes, MadeTorrent)>, TorrentCreateError> {
    let mut control = inner.control();
    let ended = write_end(inner, id, options, live, made);
    if !matches!(ended, Ok(Some(_))) {
        control.running = None;
        inner.env.activity.set_torrent_running(false);
    }
    ended
}

fn write_end(
    inner: &Inner,
    id: u64,
    options: &TorrentOptions,
    live: &LiveJob,
    made: Result<Made, CreateError>,
) -> Result<Option<(Bytes, MadeTorrent)>, TorrentCreateError> {
    let row = inner
        .store
        .job(id)?
        .ok_or(TorrentCreateError::JobNotFound(id))?;
    match live.reason() {
        StopReason::Shutdown => return Ok(None),
        StopReason::Pause | StopReason::Off => {
            let to = match live.reason() {
                StopReason::Pause => UploadStatus::Paused,
                _ => UploadStatus::Queued,
            };
            inner
                .store
                .set_status(id, &[UploadStatus::Preparing], to, None)?;
            return Ok(None);
        }
        StopReason::Cancel => {
            inner.store.settle_torrent(
                id,
                settle(inner, &row, UploadStatus::Cancelled, None),
                None,
                None,
            )?;
            return Ok(None);
        }
        StopReason::Remove => {
            // The store removes only a job at rest: settled first, so a
            // stop between the two writes leaves it cancelled, never queued.
            inner.store.settle_torrent(
                id,
                settle(inner, &row, UploadStatus::Cancelled, None),
                None,
                None,
            )?;
            remove_now(inner, id)?;
            inner.count_jobs();
            return Ok(None);
        }
        StopReason::None => {}
    }
    let made = match made {
        Ok(made) => made,
        Err(error) => {
            let failure = (code_of(&error), error.to_string());
            inner.store.settle_torrent(
                id,
                settle(inner, &row, UploadStatus::Failed, Some(failure)),
                None,
                None,
            )?;
            return Ok(None);
        }
    };
    let path = torrent_path(&(inner.env.data_dir)(), id);
    let written = seal_made(inner, &made.bytes).and_then(|stored| {
        std::fs::create_dir_all(path.parent().unwrap_or(Path::new(".")))?;
        weaver_server_posting::write_atomic(&(inner.env.data_dir)(), &path, &stored)
    });
    // The length recorded is the .torrent's, not the sealed file's.
    let len = made.bytes.len() as u64;
    let (path, _, blake3) = match written {
        Ok(written) => written,
        Err(error) => {
            let failure = (
                TorrentCode::WriteFailed,
                format!("the .torrent could not be written: {error}"),
            );
            inner.store.settle_torrent(
                id,
                settle(inner, &row, UploadStatus::Failed, Some(failure)),
                None,
                None,
            )?;
            return Ok(None);
        }
    };
    let record = MadeTorrent {
        path,
        len,
        blake3,
        info_hash_v1: made.info_hashes.v1.map(|hash| hash.0),
        info_hash_v2: made.info_hashes.v2.map(|hash| hash.0),
    };
    if options.start_seeding {
        // Under the control lock: from here a pause or cancel is refused.
        live.seeding.store(true, Ordering::Release);
        return Ok(Some((made.bytes, record)));
    }
    inner.store.settle_torrent(
        id,
        settle(inner, &row, UploadStatus::Created, None),
        Some(record),
        None,
    )?;
    Ok(None)
}

// Why what a job made does not seed.
#[derive(Debug, thiserror::Error)]
enum NotSeeded {
    #[error("{0}")]
    Add(AddError),
    #[error("{}", TorrentCreateError::Disabled)]
    Disabled,
}

// Seed what job `id` made where its source lies, and settle it created. A
// failed add leaves it created, with the add's failure as its error. A
// delete that came while the add was made removes the job once settled,
// its seeding left alone as a remove leaves it. The run leaves in the same
// look that writes the row.
async fn seed(
    inner: &Arc<Inner>,
    id: u64,
    options: &TorrentOptions,
    bytes: Bytes,
    made: MadeTorrent,
    live: &Arc<LiveJob>,
) {
    let added = match &inner.torrents {
        Some(torrents) => {
            let tags = {
                let inner = Arc::clone(inner);
                tokio::task::spawn_blocking(move || job_tags(&inner, id))
                    .await
                    .unwrap_or_default()
            };
            torrents
                .add(seeding_add(&options.source_path, bytes.to_vec(), tags))
                .await
                .map_err(NotSeeded::Add)
        }
        None => Err(NotSeeded::Disabled),
    };
    let (seed_job, error) = match added {
        Ok(job) => (Some(job.0), None),
        Err(why) => (None, Some((TorrentCode::SeedFailed, why.to_string()))),
    };
    let inner = Arc::clone(inner);
    let live = Arc::clone(live);
    let settled = blocking(move || {
        let mut control = inner.control();
        control.running = None;
        inner.env.activity.set_torrent_running(false);
        let row = inner
            .store
            .job(id)?
            .ok_or(TorrentCreateError::JobNotFound(id))?;
        inner.store.settle_torrent(
            id,
            settle(&inner, &row, UploadStatus::Created, error),
            Some(made),
            seed_job,
        )?;
        if live.reason() == StopReason::Remove {
            remove_now(&inner, id)?;
            inner.count_jobs();
        }
        Ok(())
    })
    .await;
    if let Err(error) = settled {
        tracing::warn!(job = id, %error, "a seeded torrent job could not be settled");
    }
}
