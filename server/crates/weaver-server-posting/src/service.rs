// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The posting service: the operator's actions on posting jobs, and the one
// runner that posts them. An action writes through the store and rings the
// runner; it never waits for a run. The runner sleeps until it is rung and
// runs one job at a time, oldest first.
//
// Every action takes the control lock for its writes, as the runner does to
// start a job and to settle it, so a job is never both started and changed
// by an action. The lock is held for database writes only, never for a run.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use weaver_nntp::NntpClient;
use weaver_posting::{
    ArchiveError, Clock, JobError, JobPlan, JobSeed, JobSettings, LeftOut, PLAN_FORMAT_VERSION,
    Packaging, PostCancel, PostCheckpoint, PostJobError, PostProgress, RecoveryError, Renames,
    ResumeError, ServerRefusal, SettingsError, decode_plan, encode_plan, par2_names, par3_names,
    plan_job, plan_renames,
};
use weaver_server_base::runtime::hardware_profile::{HardwareProfile, Reservations};
use weaver_server_base::runtime::system_profile::SystemProfile;
use weaver_server_composition::Database;
use weaver_server_db::persistence::StateError;
use weaver_server_disk::operations::disk::StorageCapacity;
use weaver_server_disk::scratch::SPARE_DIR;
use weaver_server_posting_store::{
    JobFailure, JobFailureReason, JobPassword, LastTry, NewUploadJob, PostingCode, PostingProfile,
    PostingSettings, PostingStore, RecoverySetting, ResolvedSettings, RunTotals, ServerChoiceError,
    Settle, StatusMove, StoreError, UploadCounters, UploadErrorCode, UploadJobRow, UploadKind,
    UploadStatus, check_layer, check_servers, check_tags, resolve,
};

use crate::activity::{UploadActivity, UploadChange};
use crate::clock::PostingClock;
use crate::files;
use crate::retention;
use crate::sizing::PlanSize;
use crate::sources::{JobFolder, location_of};

const MIB: u64 = 1024 * 1024;

// The posting buffer each hardware profile sizes.
pub fn buffer_bytes_for(profile: HardwareProfile) -> u64 {
    match profile {
        HardwareProfile::Efficient => 32 * MIB,
        HardwareProfile::Balanced => 64 * MIB,
        HardwareProfile::Performance => 128 * MIB,
    }
}

// The memory a run is given: the posting buffer, and PAR2 creation's
// workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunMemory {
    pub buffer_bytes: u64,
    pub par2_bytes: usize,
}

impl RunMemory {
    // What `profile` gives a run on `machine`, or the Balanced profile's
    // share before a profile is in force: its posting buffer, and the
    // repair workspace for PAR2 creation. `webrtc` is the WebRTC setting in
    // force with the profile.
    pub fn of(profile: Option<HardwareProfile>, machine: &SystemProfile, webrtc: bool) -> Self {
        let profile = profile.unwrap_or(HardwareProfile::Balanced);
        Self {
            buffer_bytes: buffer_bytes_for(profile),
            par2_bytes: usize::try_from(
                profile
                    .tuning(machine, Reservations::webrtc(webrtc))
                    .repair_memory_bytes,
            )
            .unwrap_or(usize::MAX),
        }
    }
}

impl Default for RunMemory {
    fn default() -> Self {
        Self {
            buffer_bytes: buffer_bytes_for(HardwareProfile::Balanced),
            par2_bytes: (64 * MIB) as usize,
        }
    }
}

pub type NntpSource = Arc<dyn Fn() -> Option<Arc<NntpClient>> + Send + Sync>;

// The folders a job's files go in, as the settings name them now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostingFolders {
    // Staging goes under `posting/{job id}` here, when it is on this
    // machine.
    pub intermediate: PathBuf,
    // NZBs go under `posting/nzb` here.
    // On this machine. Staging goes under `posting/{job id}` in its scratch
    // folder when the intermediate folder is on a share.
    pub data: PathBuf,
}

impl PostingFolders {
    // The folder every staging goes in that starts while these stand.
    pub(crate) fn staging_root(&self) -> PathBuf {
        let on_share = location_of(&self.intermediate).share_key().is_some();
        if on_share {
            self.data.join(SPARE_DIR)
        } else {
            self.intermediate.clone()
        }
    }

    // Where a job started now stages.
    pub(crate) fn staging_dir(&self, id: u64) -> PathBuf {
        files::staging_dir(&self.staging_root(), id)
    }

    // The folder whose disk a job started now is booked on, when that is
    // not the intermediate folder's.
    pub(crate) fn staging_aside(&self) -> Option<PathBuf> {
        let root = self.staging_root();
        (root != self.intermediate).then(|| root.join("posting"))
    }
}

// Read on a blocking thread, at each job start and each staging delete.
pub type FolderSource = Arc<dyn Fn() -> PostingFolders + Send + Sync>;

// The id of every news server there is, whether or not it is active or may
// post. Read on a blocking thread, at each plan and create that chooses
// servers.
pub type ServerIdSource = Arc<dyn Fn() -> Vec<u32> + Send + Sync>;

// What the service runs over.
pub struct PostingEnv {
    pub folders: FolderSource,
    // The disks a start is judged on; `None` judges none.
    pub capacity: Option<Arc<StorageCapacity>>,
    // Free space every start leaves on its disk.
    pub reserve: u64,
    // The live news client, and a count that moves each time it is rebuilt.
    pub nntp: NntpSource,
    pub nntp_changes: Option<watch::Receiver<u64>>,
    // The servers a job may choose.
    pub server_ids: ServerIdSource,
    pub memory: Arc<dyn Fn() -> RunMemory + Send + Sync>,
    // Whether the server has uploads, and where the counts of its jobs are
    // kept.
    pub activity: UploadActivity,
    // A fresh job seed from the system's randomness, or why there is none.
    pub seeds: Arc<dyn Fn() -> Result<[u8; 32], getrandom::Error> + Send + Sync>,
    pub clock: Arc<PostingClock>,
}

impl PostingEnv {
    // An env over fixed folders; `folders` may be replaced by a source that
    // reads the settings.
    pub fn new(intermediate_dir: PathBuf, data_dir: PathBuf, nntp: NntpSource) -> Self {
        let folders = PostingFolders {
            intermediate: intermediate_dir,
            data: data_dir,
        };
        // Until a source that reads the settings replaces it, the servers
        // there are the live client's.
        let live = Arc::clone(&nntp);
        let server_ids: ServerIdSource = Arc::new(move || {
            live().map_or_else(Vec::new, |client| {
                client
                    .pool()
                    .server_identities()
                    .into_iter()
                    .map(|server| server.stable_id.0)
                    .collect()
            })
        });
        Self {
            folders: Arc::new(move || folders.clone()),
            capacity: None,
            reserve: 0,
            nntp,
            nntp_changes: None,
            server_ids,
            memory: Arc::new(RunMemory::default),
            activity: UploadActivity::default(),
            seeds: Arc::new(fresh_seed),
            clock: Arc::new(PostingClock::system()),
        }
    }
}

// A job's seed comes from the system's randomness only: every Message-ID,
// derived name and archive IV follows from it, so no other source is used.
fn fresh_seed() -> Result<[u8; 32], getrandom::Error> {
    let mut seed = [0; 32];
    getrandom::fill(&mut seed)?;
    Ok(seed)
}

// The longest archive password, in characters.
pub const MAX_PASSWORD_CHARS: usize = 128;
// The length of a password Weaver makes, and its characters.
pub const GENERATED_PASSWORD_CHARS: usize = 32;
const PASSWORD_ALPHABET: &[u8; 62] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

// Why an archive password was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PasswordRefusal {
    Empty,
    TooLong,
    ControlCharacter,
    // The job posts its files as they are: there is no archive to encrypt.
    NeedsSevenZ,
}

impl PasswordRefusal {
    // The stable reason a caller decides on.
    pub const fn reason(self) -> &'static str {
        match self {
            Self::Empty => "EMPTY",
            Self::TooLong => "TOO_LONG",
            Self::ControlCharacter => "CONTROL_CHARACTER",
            Self::NeedsSevenZ => "NEEDS_7Z",
        }
    }
}

// Refuse a password that is empty, over `MAX_PASSWORD_CHARS`, or holds a
// control character.
pub fn check_password(text: &str) -> Result<(), PasswordRefusal> {
    if text.is_empty() {
        return Err(PasswordRefusal::Empty);
    }
    if text.chars().count() > MAX_PASSWORD_CHARS {
        return Err(PasswordRefusal::TooLong);
    }
    if text.chars().any(char::is_control) {
        return Err(PasswordRefusal::ControlCharacter);
    }
    Ok(())
}

// A fresh archive password: `GENERATED_PASSWORD_CHARS` letters and digits
// from the system's randomness, each equally likely.
pub fn new_archive_password() -> Result<String, PostingError> {
    password_from(getrandom::fill).map_err(PostingError::PasswordRandomness)
}

// A password drawn from `fill`: a byte past the last whole multiple of the
// alphabet is dropped, so no character is likelier than another.
pub(crate) fn password_from<E>(
    mut fill: impl FnMut(&mut [u8]) -> Result<(), E>,
) -> Result<String, E> {
    let limit = (256 / PASSWORD_ALPHABET.len() * PASSWORD_ALPHABET.len()) as u8;
    let mut out = String::with_capacity(GENERATED_PASSWORD_CHARS);
    let mut bytes = [0u8; 64];
    while out.len() < GENERATED_PASSWORD_CHARS {
        fill(&mut bytes)?;
        for &byte in bytes.iter().filter(|&&byte| byte < limit) {
            if out.len() == GENERATED_PASSWORD_CHARS {
                break;
            }
            out.push(char::from(
                PASSWORD_ALPHABET[usize::from(byte) % PASSWORD_ALPHABET.len()],
            ));
        }
    }
    Ok(out)
}

#[derive(Debug, thiserror::Error)]
pub enum PostingError {
    #[error("posting is switched off")]
    Disabled,
    #[error("this server has no uploads")]
    Unavailable,
    #[error(transparent)]
    SettingsInvalid(#[from] PostingSettingsFault),
    #[error(transparent)]
    PlanInvalid(Box<PlanFault>),
    #[error("there is no posting profile called {0:?}")]
    ProfileNotFound(String),
    #[error("there is no posting job {0}")]
    JobNotFound(u64),
    #[error("posting job {id} is {}: it cannot be {action}", .status.as_str())]
    JobState {
        id: u64,
        status: UploadStatus,
        action: PostingAction,
    },
    #[error(transparent)]
    Servers(#[from] ServerChoiceError),
    #[error(transparent)]
    Store(Box<StoreError>),
    #[error(transparent)]
    State(Box<StateError>),
    #[error("a posting task ended early: {0}")]
    Task(tokio::task::JoinError),
    #[error("no system randomness for the job's seed: {0}")]
    Seed(getrandom::Error),
    #[error("the archive password cannot be used: {}", .0.reason())]
    Password(PasswordRefusal),
    #[error("no system randomness for a password: {0}")]
    PasswordRandomness(getrandom::Error),
}

impl From<StoreError> for PostingError {
    fn from(error: StoreError) -> Self {
        Self::Store(Box::new(error))
    }
}

impl From<StateError> for PostingError {
    fn from(error: StateError) -> Self {
        Self::State(Box::new(error))
    }
}

fn plan_fault(fault: impl Into<PlanFault>) -> PostingError {
    PostingError::PlanInvalid(Box::new(fault.into()))
}

/// Why settings cannot post.
#[derive(Debug, thiserror::Error)]
pub enum PostingSettingsFault {
    #[error(transparent)]
    Layer(#[from] SettingsError),
    #[error("PAR3 is posted only beside PAR2: choose PAR2, or PAR2 and PAR3")]
    Par3Alone,
}

/// Why no job can be made or read from a plan.
#[derive(Debug, thiserror::Error)]
pub enum PlanFault {
    #[error(transparent)]
    Job(#[from] JobError),
    #[error(transparent)]
    Saved(#[from] ResumeError),
    #[error(transparent)]
    Par3(#[from] RecoveryError),
    #[error(
        "PAR3 creation needs {need} bytes, over the {limit} bytes this machine gives recovery creation; choose PAR2 or a smaller job"
    )]
    Par3Memory { need: u64, limit: u64 },
    #[error(
        "LZMA2 would hold {need} bytes while it compresses, over the {limit} bytes this machine gives archive and recovery creation; turn Compress off"
    )]
    Lzma2Memory { need: u64, limit: u64 },
}

/// What was asked of a posting job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostingAction {
    Pause,
    Resume,
    Cancel,
    Remove,
}

impl std::fmt::Display for PostingAction {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Pause => "paused",
            Self::Resume => "resumed",
            Self::Cancel => "cancelled",
            Self::Remove => "removed",
        })
    }
}

pub use weaver_server_db::persistence::refusal_code::PostingRefusalCode;

impl PostingError {
    // The stable code a caller decides on, where the error has one.
    pub fn code(&self) -> Option<PostingRefusalCode> {
        Some(match self {
            Self::Disabled => PostingRefusalCode::Job(PostingCode::Disabled),
            Self::Unavailable => PostingRefusalCode::UploadsUnavailable,
            Self::SettingsInvalid(_) => PostingRefusalCode::Job(PostingCode::SettingsInvalid),
            Self::PlanInvalid(_) => PostingRefusalCode::Job(PostingCode::PlanInvalid),
            Self::ProfileNotFound(_) => PostingRefusalCode::Job(PostingCode::ProfileNotFound),
            Self::JobNotFound(_) => PostingRefusalCode::Job(PostingCode::JobNotFound),
            Self::JobState { .. } => PostingRefusalCode::Job(PostingCode::JobState),
            Self::Password(_) => PostingRefusalCode::Job(PostingCode::PasswordInvalid),
            Self::Store(error) => match &**error {
                StoreError::PasswordNeedsKey => {
                    PostingRefusalCode::Job(PostingCode::PasswordNeedsKey)
                }
                StoreError::TooManyProfiles => {
                    PostingRefusalCode::Job(PostingCode::TooManyProfiles)
                }
                StoreError::ProfileName(_) => PostingRefusalCode::Job(PostingCode::SettingsInvalid),
                StoreError::Tags(_) => PostingRefusalCode::Job(PostingCode::PlanInvalid),
                StoreError::Servers(_) => PostingRefusalCode::Job(PostingCode::ServersInvalid),
                StoreError::State(_)
                | StoreError::StateTooLarge(_)
                | StoreError::Settings(_)
                | StoreError::TorrentOptions(_)
                | StoreError::ServersUnwritable(_) => return None,
            },
            Self::Servers(_) => PostingRefusalCode::Job(PostingCode::ServersInvalid),
            Self::State(_) | Self::Task(_) | Self::Seed(_) | Self::PasswordRandomness(_) => {
                return None;
            }
        })
    }

    // Why an archive password was refused, when it was.
    pub fn password_refused(&self) -> Option<PasswordRefusal> {
        match self {
            Self::Password(refusal) => Some(*refusal),
            _ => None,
        }
    }

    // Why a list of chosen servers was refused, when it was.
    pub fn servers_refused(&self) -> Option<ServerChoiceError> {
        match self {
            Self::Servers(error) => Some(*error),
            Self::Store(error) => match &**error {
                StoreError::Servers(error) => Some(*error),
                _ => None,
            },
            _ => None,
        }
    }
}

// A job to make: where its inputs are, and the settings it overrides.
#[derive(Debug, Clone, Default)]
pub struct CreateRequest {
    pub name: String,
    pub base_dir: PathBuf,
    pub inputs: Vec<PathBuf>,
    pub profile: Option<String>,
    pub overrides: PostingSettings,
    pub tags: Vec<String>,
    // The servers it posts to, in the order it takes them, in place of its
    // profile's: none for the profile's choice, and an empty list for every
    // server that may post.
    pub servers: Option<Vec<u32>>,
    // The password its 7z archive is encrypted with, and where it is given.
    pub password: Option<JobPassword>,
}

// What a job would be, before it is made.
#[derive(Debug, Clone)]
pub struct PlanPreview {
    pub size: PlanSize,
    pub settings: ResolvedSettings,
    // The servers it chose, in the order it takes them; empty for every
    // server that may post.
    pub servers: Vec<u32>,
    // In 7z mode, the one archive it posts.
    pub archive_name: Option<String>,
    // Its empty files and folders, and whether they are posted (packed in
    // its archive) rather than left out.
    pub empty_files: usize,
    pub empty_dirs: usize,
    pub packs_empty_entries: bool,
    // Whether its PAR3 set records them instead (direct mode with PAR3).
    pub par3_records_empty_entries: bool,
    // The entries it posts under a name other than their own: the first
    // listed, every one counted.
    pub renames: Renames,
    // The operating system's own files and folders the walk left out: the
    // first listed, every one counted.
    pub left_out: LeftOut,
    // Whether some file sits in a folder below its picked input, and
    // whether no recovery set or archive carries those folders.
    pub files_in_folders: bool,
    pub folders_not_carried: bool,
}

// Why a run is being stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum StopReason {
    None = 0,
    Pause = 1,
    Hold = 2,
    Cancel = 3,
    Shutdown = 4,
    // A server change left no server the job may post to.
    NoServer = 5,
}

impl StopReason {
    fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Pause,
            2 => Self::Hold,
            3 => Self::Cancel,
            4 => Self::Shutdown,
            5 => Self::NoServer,
            _ => Self::None,
        }
    }
}

// The job a run is under way for: its counts, read in place by queries.
pub struct LiveJob {
    pub id: u64,
    pub(crate) progress: PostProgress,
    pub(crate) cancel: PostCancel,
    phase: AtomicU8,
    stop: AtomicU8,
    // Posting came on again while the run stopped for a hold.
    requeue: AtomicBool,
    // True once the run's end is written.
    ended: watch::Sender<bool>,
    // What earlier runs did, and when this one began on the run clock.
    base: UploadCounters,
    began: Duration,
}

// A running job's progress, as a query reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveProgress {
    pub phase: UploadStatus,
    // What holds every lane of the job now, read from memory: an upload
    // quota, a limit of zero or a route with no leg up. Not a status, and
    // never saved.
    pub hold: Option<weaver_posting::PostHold>,
    // Articles delivered, earlier runs included.
    pub posted_articles: u64,
    // Distinct articles a server accepted, earlier runs included, delivered
    // or not yet checked: a part posted again counts once.
    pub sent_articles: u64,
    // Articles a check found, earlier runs included.
    pub checked_articles: u64,
    pub bytes: u64,
    pub failed_tries: u64,
    pub reposts: u64,
    pub elapsed_ms: u64,
}

impl LiveJob {
    pub(crate) fn new(id: u64, base: UploadCounters, began: Duration) -> Self {
        Self {
            id,
            progress: PostProgress::default(),
            cancel: PostCancel::new(),
            phase: AtomicU8::new(UploadStatus::Preparing.code() as u8),
            stop: AtomicU8::new(StopReason::None as u8),
            requeue: AtomicBool::new(false),
            ended: watch::channel(false).0,
            base,
            began,
        }
    }

    // The phase the run last saved, or Checking as soon as the engine says
    // every article is sent and checks remain.
    pub(crate) fn phase(&self) -> UploadStatus {
        let saved = UploadStatus::from_code(i64::from(self.phase.load(Ordering::Acquire)))
            .unwrap_or(UploadStatus::Preparing);
        match saved {
            UploadStatus::Posting | UploadStatus::Checking => self.engine_phase(),
            other => other,
        }
    }

    // Posting or Checking, as the engine reports it.
    pub(crate) fn engine_phase(&self) -> UploadStatus {
        if self.progress.checking.load(Ordering::Acquire) {
            UploadStatus::Checking
        } else {
            UploadStatus::Posting
        }
    }

    // Move to `phase`: whether it moved.
    pub(crate) fn set_phase(&self, phase: UploadStatus) -> bool {
        self.phase.swap(phase.code() as u8, Ordering::AcqRel) != phase.code() as u8
    }

    pub(crate) fn stop_reason(&self) -> StopReason {
        StopReason::from_u8(self.stop.load(Ordering::Acquire))
    }

    // Stop the run for `reason`: the first reason given stands, except that
    // a cancel replaces any other, so a job cancelled while its run is
    // still ending is cancelled.
    pub(crate) fn stop(&self, reason: StopReason) {
        if reason == StopReason::Cancel {
            self.stop.store(reason as u8, Ordering::Release);
        } else {
            let _ = self.stop.compare_exchange(
                StopReason::None as u8,
                reason as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
        self.cancel.cancel();
    }

    // Posting came on again while this run was stopping for a hold: the
    // job goes back to the queue when the run ends, not to Held.
    pub(crate) fn requeue_when_stopped(&self, requeue: bool) {
        self.requeue.store(requeue, Ordering::Release);
    }

    pub(crate) fn requeues(&self) -> bool {
        self.requeue.load(Ordering::Acquire)
    }

    // A receiver that reads true once the run has ended and its end is
    // written.
    pub(crate) fn ended(&self) -> watch::Receiver<bool> {
        self.ended.subscribe()
    }

    pub(crate) fn mark_ended(&self) {
        self.ended.send_replace(true);
    }

    pub(crate) fn counters(&self, clock: &PostingClock) -> UploadCounters {
        let progress = &self.progress;
        let run = clock.now().saturating_sub(self.began);
        UploadCounters {
            posted_articles: progress.parts_delivered.load(Ordering::Acquire),
            accepted_articles: progress.parts_accepted.load(Ordering::Acquire),
            failed_tries: self.base.failed_tries + progress.failures.load(Ordering::Acquire),
            reposts: self.base.reposts + progress.reposts.load(Ordering::Acquire),
            elapsed_ms: self.base.elapsed_ms + u64::try_from(run.as_millis()).unwrap_or(u64::MAX),
        }
    }

    // The job's bytes and articles as this run posted them, once it has
    // opened, and so sized, every file.
    pub(crate) fn totals(&self) -> Option<RunTotals> {
        let articles = self.progress.job_articles.load(Ordering::Acquire);
        (articles > 0).then(|| RunTotals {
            bytes: self.progress.job_bytes.load(Ordering::Acquire),
            articles,
        })
    }

    pub fn snapshot(&self, clock: &PostingClock) -> LiveProgress {
        let counters = self.counters(clock);
        LiveProgress {
            phase: self.phase(),
            hold: self.progress.holds.current(),
            posted_articles: counters.posted_articles,
            sent_articles: counters.accepted_articles,
            checked_articles: self.progress.checked.load(Ordering::Acquire),
            bytes: self.progress.bytes_posted.load(Ordering::Acquire),
            failed_tries: counters.failed_tries,
            reposts: counters.reposts,
            elapsed_ms: counters.elapsed_ms,
        }
    }
}

#[derive(Default)]
pub(crate) struct Control {
    pub(crate) running: Option<Arc<LiveJob>>,
    // The start-up read for a switched-on service is done.
    pub(crate) recovered: bool,
}

pub(crate) struct Inner {
    pub(crate) store: PostingStore<Database>,
    pub(crate) env: PostingEnv,
    pub(crate) activity: UploadActivity,
    pub(crate) enabled: AtomicBool,
    pub(crate) stopping: AtomicBool,
    pub(crate) wake: Notify,
    pub(crate) control: Mutex<Control>,
    // Moves at each change of a job the runner or an action made.
    pub(crate) changes: watch::Sender<u64>,
    // Some job was held for want of a server that may post.
    pub(crate) held_for_servers: AtomicBool,
    // Moves at the end of each look the runner takes at the queue.
    pub(crate) looks: watch::Sender<u64>,
    runner: Mutex<Option<JoinHandle<()>>>,
}

impl Inner {
    pub(crate) fn control(&self) -> MutexGuard<'_, Control> {
        self.control.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // The rows of the jobs `change` names were written. Told by the task
    // that wrote them, right after, so that no caller that stops waiting and
    // no later failure leaves a change untold: a follower reads again only
    // the jobs it is told of.
    pub(crate) fn changed(&self, change: UploadChange) {
        self.activity.job_changed(change);
        self.changes
            .send_modify(|count| *count = count.wrapping_add(1));
    }

    // The activity counts from one `EXISTS` over the usenet jobs, settled
    // ones included, and the running job. Torrent jobs are not posting's:
    // the torrent creation service keeps their presence.
    pub(crate) fn refresh_activity(&self, control: &Control) {
        let jobs = match self.store.any_job_of(UploadKind::Usenet) {
            Ok(any) => usize::from(any),
            Err(error) => {
                tracing::warn!(%error, "could not read whether posting jobs remain");
                return;
            }
        };
        self.activity.set(
            jobs.max(usize::from(control.running.is_some())),
            usize::from(control.running.is_some()),
        );
    }

    // Jobs a run was under way for go back to the queue, and held jobs too,
    // once the service is on: one read of the unsettled counts, and a write
    // only for what is there. The row of a run still under way is never
    // moved here: that run writes its own end.
    pub(crate) fn recover(&self, control: &mut Control) -> Result<(), StateError> {
        let counts = self.store.unsettled_counts(UploadKind::Usenet)?;
        let running = control.running.as_ref().map(|live| live.id);
        if counts.interrupted > usize::from(running.is_some()) {
            self.store.move_all(
                UploadKind::Usenet,
                &[
                    UploadStatus::Preparing,
                    UploadStatus::Posting,
                    UploadStatus::Checking,
                ],
                UploadStatus::Queued,
                None,
                running,
            )?;
        }
        if counts.held > 0 {
            self.store.move_all(
                UploadKind::Usenet,
                &[UploadStatus::Held],
                UploadStatus::Queued,
                None,
                None,
            )?;
        }
        control.recovered = true;
        self.held_for_servers.store(false, Ordering::Release);
        Ok(())
    }
}

// The posting service. Cloned handles share one runner.
#[derive(Clone)]
pub struct PostingService {
    pub(crate) inner: Arc<Inner>,
}

async fn blocking<T, F>(f: F) -> Result<T, PostingError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, PostingError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(PostingError::Task)?
}

impl PostingService {
    // The service over `db`, switched on or off, and off whatever is asked
    // where the server has no uploads. Off, it reads one `EXISTS`
    // for the presence of jobs and builds nothing else; on, it recovers the
    // jobs a run was under way for and starts its runner.
    pub async fn start(db: Database, env: PostingEnv, enabled: bool) -> Self {
        let activity = env.activity.clone();
        let enabled = enabled && activity.available();
        let service = Self {
            inner: Arc::new(Inner {
                store: PostingStore::new(db),
                env,
                activity,
                enabled: AtomicBool::new(enabled),
                stopping: AtomicBool::new(false),
                wake: Notify::new(),
                control: Mutex::new(Control::default()),
                changes: watch::channel(0).0,
                held_for_servers: AtomicBool::new(false),
                looks: watch::channel(0).0,
                runner: Mutex::new(None),
            }),
        };
        let inner = Arc::clone(&service.inner);
        let started = blocking(move || {
            let mut control = inner.control();
            if enabled {
                inner.recover(&mut control)?;
            }
            inner.refresh_activity(&control);
            Ok(())
        })
        .await;
        if let Err(error) = started {
            tracing::warn!(%error, "posting jobs could not be read at start");
        }
        if enabled {
            service.ensure_runner();
            service.inner.wake.notify_one();
        }
        service
    }

    fn ensure_runner(&self) {
        let mut runner = self
            .inner
            .runner
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if runner.is_none() {
            *runner = Some(tokio::spawn(crate::runner::run(Arc::clone(&self.inner))));
        }
    }

    pub fn store(&self) -> &PostingStore<Database> {
        &self.inner.store
    }

    pub fn activity(&self) -> UploadActivity {
        self.inner.activity.clone()
    }

    pub fn enabled(&self) -> bool {
        self.inner.enabled.load(Ordering::Acquire)
    }

    // Refuses what only a service switched on does.
    pub fn check_enabled(&self) -> Result<(), PostingError> {
        if !self.inner.activity.available() {
            return Err(PostingError::Unavailable);
        }
        if !self.enabled() {
            return Err(PostingError::Disabled);
        }
        Ok(())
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

    // The progress of job `id`, while a run is under way for it.
    pub fn live(&self, id: u64) -> Option<LiveProgress> {
        let control = self.inner.control();
        control
            .running
            .as_ref()
            .filter(|live| live.id == id)
            .map(|live| live.snapshot(&self.inner.env.clock))
    }

    // The progress of each of `ids`, in order, under one look at the run.
    pub fn live_of(&self, ids: &[u64]) -> Vec<Option<LiveProgress>> {
        let running = {
            let control = self.inner.control();
            control
                .running
                .as_ref()
                .filter(|live| ids.contains(&live.id))
                .map(|live| (live.id, live.snapshot(&self.inner.env.clock)))
        };
        ids.iter()
            .map(|id| {
                running
                    .as_ref()
                    .filter(|(running, _)| running == id)
                    .map(|(_, progress)| progress.clone())
            })
            .collect()
    }

    // Posting switched on or off. Off, a run under way stops after the
    // article in flight, its staging kept, and its job is held; `run_ended`
    // waits for that run to end. On, held jobs go back to the queue and the
    // runner is rung; a run still stopping for a hold sends its job back to
    // the queue when it ends.
    pub async fn set_enabled(&self, on: bool) -> Result<(), PostingError> {
        if on && !self.inner.activity.available() {
            return Err(PostingError::Unavailable);
        }
        let was = self.inner.enabled.swap(on, Ordering::AcqRel);
        if on {
            let inner = Arc::clone(&self.inner);
            blocking(move || {
                let mut control = inner.control();
                if let Some(live) = &control.running
                    && live.stop_reason() == StopReason::Hold
                {
                    live.requeue_when_stopped(true);
                }
                let recovered = inner.recover(&mut control);
                // Which jobs went back to the queue is not read.
                inner.changed(UploadChange::All);
                recovered?;
                inner.refresh_activity(&control);
                Ok(())
            })
            .await?;
            self.ensure_runner();
            self.inner.wake.notify_one();
        } else if was {
            let stopping = self.inner.control().running.as_ref().map(|live| {
                live.requeue_when_stopped(false);
                live.stop(StopReason::Hold);
                live.id
            });
            // Followers of the jobs are told that posting went off.
            self.inner
                .changed(UploadChange::Jobs(stopping.into_iter().collect()));
            self.inner.wake.notify_one();
        }
        Ok(())
    }

    // Wait until the run under way now, if any, has ended and its end is
    // written: the run's own end, with no polling.
    pub async fn run_ended(&self) {
        let ended = self
            .inner
            .control()
            .running
            .as_ref()
            .map(|live| live.ended());
        if let Some(mut ended) = ended {
            // A closed channel means the run's job is gone with it.
            let _ = ended.wait_for(|ended| *ended).await;
        }
    }

    // The settings `request` resolves to, and what its plan would post.
    pub async fn plan(&self, request: CreateRequest) -> Result<PlanPreview, PostingError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let Chosen { settings, servers } = resolved(&inner, &request)?;
            let date = inner.env.clock.unix_time().as_secs();
            let plan = plan_of(
                &request,
                job_settings(&request, &settings, JobSeed([0; 32]), date)?,
            )?;
            check_par3_memory(&inner, &plan)?;
            Ok(PlanPreview {
                size: PlanSize::of(&plan),
                settings,
                servers,
                packs_empty_entries: plan.packs_empty_entries(),
                par3_records_empty_entries: plan.par3_records_empty_entries(),
                empty_files: plan.empty_files.len(),
                empty_dirs: plan.empty_dirs.len(),
                files_in_folders: plan.files_in_folders(),
                folders_not_carried: plan.folders_not_carried(),
                archive_name: plan.archive.map(|archive| archive.name),
                renames: plan.renames,
                left_out: plan.left_out,
            })
        })
        .await
    }

    // The entries job `id` posts under a name other than their own, read
    // from its saved plan; `None` once it has none (settled or gone).
    pub async fn renames(&self, id: u64) -> Result<Option<Renames>, PostingError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let Some(plan) = inner.store.load_plan(id)? else {
                return Ok(None);
            };
            plan_renames(&plan).map(Some).map_err(plan_fault)
        })
        .await
    }

    // Make a job: its settings resolved and frozen with a fresh seed into
    // its plan, queued. Refused while posting is off.
    pub async fn create(&self, request: CreateRequest) -> Result<UploadJobRow, PostingError> {
        self.check_enabled()?;
        // Tags are bounded before the inputs are walked; the store checks
        // them again at the write.
        check_tags(&request.tags)?;
        let inner = Arc::clone(&self.inner);
        let row = blocking(move || {
            let Chosen { settings, servers } = resolved(&inner, &request)?;
            let clock = &inner.env.clock;
            let seed = JobSeed((inner.env.seeds)().map_err(PostingError::Seed)?);
            let plan = plan_of(
                &request,
                job_settings(&request, &settings, seed, clock.unix_time().as_secs())?,
            )?;
            check_par3_memory(&inner, &plan)?;
            let size = PlanSize::of(&plan);
            let encoded = encode_plan(&plan).map_err(plan_fault)?;
            let control = inner.control();
            let id = inner.store.create(NewUploadJob {
                kind: UploadKind::Usenet,
                name: request.name.clone(),
                created_at: clock.unix_ms(),
                profile_name: request.profile.clone(),
                base_dir: request.base_dir.to_string_lossy().into_owned(),
                total_bytes: size.bytes(),
                total_articles: size.articles(),
                staging_bytes: size.staging_bytes(),
                plan_format: PLAN_FORMAT_VERSION,
                plan: encoded,
                tags: request.tags.clone(),
                servers,
                password: request.password.clone(),
            })?;
            inner.refresh_activity(&control);
            drop(control);
            inner.changed(UploadChange::Job(id));
            inner.store.job(id)?.ok_or(PostingError::JobNotFound(id))
        })
        .await?;
        self.inner.wake.notify_one();
        Ok(row)
    }

    // Pause job `id`: a run under way stops after the article in flight,
    // its staging kept; a queued or held job waits for a resume.
    pub async fn pause(&self, id: u64) -> Result<(), PostingError> {
        self.set_paused(vec![id], true).await?.into_iter().collect()
    }

    // Resume job `id`, paused or held: it goes back to the queue.
    pub async fn resume(&self, id: u64) -> Result<(), PostingError> {
        self.set_paused(vec![id], false)
            .await?
            .into_iter()
            .collect()
    }

    // Pause each job of `ids`, or resume it: what came of each, in the
    // order given, with every row written in one transaction, one change
    // told and one ring of the runner. The outer error is of them all, and
    // none of them moved.
    pub async fn set_paused(
        &self,
        ids: Vec<u64>,
        paused: bool,
    ) -> Result<Vec<Result<(), PostingError>>, PostingError> {
        let (action, from, to) = match paused {
            true => (
                PostingAction::Pause,
                [UploadStatus::Queued, UploadStatus::Held],
                UploadStatus::Paused,
            ),
            false => {
                self.check_enabled()?;
                (
                    PostingAction::Resume,
                    [UploadStatus::Paused, UploadStatus::Held],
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
            let mut moves = inner.store.move_each(&rest, None, &from, to)?.into_iter();
            if let Some(live) = stopping {
                live.stop(StopReason::Pause);
            }
            let answers: Vec<_> = ids
                .iter()
                .map(|&id| {
                    if stopping.is_some_and(|live| live.id == id) {
                        return Ok(());
                    }
                    match moves.next() {
                        Some(StatusMove::Moved) => Ok(()),
                        Some(StatusMove::Stands { status, .. }) => {
                            Err(PostingError::JobState { id, status, action })
                        }
                        Some(StatusMove::Gone) => Err(PostingError::JobNotFound(id)),
                        Some(StatusMove::Passed) | None => Err(refused(&inner, id, action)),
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
        if answers.iter().any(Result::is_ok) {
            self.inner.wake.notify_one();
        }
        Ok(answers)
    }

    // Cancel job `id`: a run under way stops; the staging its state lists
    // is deleted, and the job settles cancelled.
    pub async fn cancel(&self, id: u64) -> Result<(), PostingError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let control = inner.control();
            if let Some(live) = control.running.as_ref().filter(|live| live.id == id) {
                live.stop(StopReason::Cancel);
                inner.changed(UploadChange::Job(id));
                return Ok(());
            }
            let row = inner.store.job(id)?.ok_or(PostingError::JobNotFound(id))?;
            if row.status.settled() {
                return Err(refused(&inner, id, PostingAction::Cancel));
            }
            if let Some(staging) = staging_of(&row) {
                delete_staging(&inner, id, &staging);
            }
            inner.store.settle(
                id,
                Settle {
                    status: UploadStatus::Cancelled,
                    settled_at: inner.env.clock.unix_ms(),
                    counters: row.counters,
                    totals: None,
                    error: None,
                    failure: None,
                    nzb: None,
                },
            )?;
            inner.refresh_activity(&control);
            inner.changed(UploadChange::Job(id));
            Ok(())
        })
        .await?;
        self.inner.wake.notify_one();
        Ok(())
    }

    // Prune the jobs settled more than `days` before `now_ms`, with their
    // NZB files, for the history retention: how many went. When any went,
    // the presence of jobs is read again and the change count moves, as on
    // a remove; a pass with nothing due writes and publishes nothing.
    pub async fn prune_settled(&self, days: u32, now_ms: i64) -> Result<usize, PostingError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            // Those gone before a failure are told of too.
            let mut gone = Vec::new();
            let pruned = retention::prune_settled(&inner.store, days, now_ms, &mut gone);
            if !gone.is_empty() {
                let control = inner.control();
                inner.refresh_activity(&control);
                // Retention prunes torrent jobs too.
                if let Err(error) = inner
                    .activity
                    .refresh_torrent_jobs(|| inner.store.any_job_of(UploadKind::Torrent))
                {
                    tracing::warn!(%error, "could not read whether torrent jobs remain");
                }
                inner.changed(UploadChange::Jobs(gone));
            }
            Ok(pruned?)
        })
        .await
    }

    // Remove job `id`, settled or not running: its row, state, tags,
    // staging and NZB file go. The row it had.
    pub async fn remove(&self, id: u64) -> Result<UploadJobRow, PostingError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            let control = inner.control();
            if control.running.as_ref().is_some_and(|live| live.id == id) {
                return Err(refused(&inner, id, PostingAction::Remove));
            }
            let row = inner.store.job(id)?.ok_or(PostingError::JobNotFound(id))?;
            if !row.status.removable() {
                return Err(refused(&inner, id, PostingAction::Remove));
            }
            if let Some(staging) = staging_of(&row).filter(|_| !row.status.settled()) {
                delete_staging(&inner, id, &staging);
            }
            let Some((removed, torrent_path)) = inner.store.remove(id)? else {
                return Err(refused(&inner, id, PostingAction::Remove));
            };
            for path in [&removed.nzb_path, &torrent_path].into_iter().flatten() {
                files::delete_file(std::path::Path::new(path));
            }
            inner.refresh_activity(&control);
            inner.changed(UploadChange::Job(id));
            Ok(removed)
        })
        .await
    }

    // Stop the runner: a run under way stops after the article in flight,
    // its staging and state kept, its row as it stands; the next start
    // queues it again.
    pub async fn shutdown(&self) {
        self.inner.stopping.store(true, Ordering::Release);
        if let Some(live) = &self.inner.control().running {
            live.stop(StopReason::Shutdown);
        }
        self.inner.wake.notify_one();
        let runner = self
            .inner
            .runner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(runner) = runner {
            let _ = runner.await;
        }
    }

    // A page of jobs, newest first, of one kind and status when given, read
    // off the async workers.
    pub async fn list(
        &self,
        kind: Option<UploadKind>,
        status: Option<UploadStatus>,
        after: Option<u64>,
        limit: usize,
    ) -> Result<Vec<UploadJobRow>, PostingError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || Ok(inner.store.list_of(kind, status, after, limit)?)).await
    }

    pub async fn job(&self, id: u64) -> Result<Option<UploadJobRow>, PostingError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || Ok(inner.store.job(id)?)).await
    }

    pub async fn defaults(&self) -> Result<PostingSettings, PostingError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || Ok(inner.store.defaults()?)).await
    }

    // Save the defaults, refused when a value they set cannot post.
    pub async fn save_defaults(&self, settings: PostingSettings) -> Result<(), PostingError> {
        check_settings(&settings)?;
        let inner = Arc::clone(&self.inner);
        blocking(move || Ok(inner.store.save_defaults(&settings)?)).await
    }

    pub async fn profiles(&self) -> Result<Vec<PostingProfile>, PostingError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || Ok(inner.store.profiles()?)).await
    }

    // Save profile `name` with the servers its jobs post to, refused when a
    // value it sets cannot post, and when `servers` lists one twice or one
    // that does not exist.
    pub async fn save_profile(
        &self,
        name: String,
        settings: PostingSettings,
        servers: Vec<u32>,
    ) -> Result<PostingProfile, PostingError> {
        check_settings(&settings)?;
        check_servers(&servers)?;
        let inner = Arc::clone(&self.inner);
        blocking(move || {
            check_known(&inner, &servers)?;
            Ok(inner.store.save_profile(&name, &settings, &servers)?)
        })
        .await
    }

    // Delete profile `name`: whether there was one. Jobs made from it keep
    // their frozen settings.
    pub async fn delete_profile(&self, name: String) -> Result<bool, PostingError> {
        let inner = Arc::clone(&self.inner);
        blocking(move || Ok(inner.store.delete_profile(&name)?)).await
    }
}

// Why an action on job `id` was refused: it is not there, or not in a
// state the action applies to.
fn refused(inner: &Inner, id: u64, action: PostingAction) -> PostingError {
    match inner.store.job(id) {
        Ok(Some(row)) => PostingError::JobState {
            id,
            status: row.status,
            action,
        },
        Ok(None) => PostingError::JobNotFound(id),
        Err(error) => PostingError::from(error),
    }
}

// A job's settings and the servers it chose, before it is made.
struct Chosen {
    settings: ResolvedSettings,
    servers: Vec<u32>,
}

// The settings `request` resolves to over its profile and the saved
// defaults, and the servers it chose: its own list, or else its profile's.
// A list that names a server twice, or one that does not exist, is refused;
// one that exists but may not post now is kept.
fn resolved(inner: &Inner, request: &CreateRequest) -> Result<Chosen, PostingError> {
    check_settings(&request.overrides)?;
    if let Some(servers) = &request.servers {
        check_servers(servers)?;
    }
    let (profile, profile_servers) = match &request.profile {
        Some(name) => {
            let profile = inner
                .store
                .profile(name)?
                .ok_or_else(|| PostingError::ProfileNotFound(name.clone()))?;
            (profile.settings, profile.servers)
        }
        None => (PostingSettings::default(), Vec::new()),
    };
    let servers = request.servers.clone().unwrap_or(profile_servers);
    check_servers(&servers)?;
    check_known(inner, &servers)?;
    let defaults = inner.store.defaults()?;
    Ok(Chosen {
        settings: resolve(&request.overrides, &profile, &defaults),
        servers,
    })
}

// The engine's settings for `request`: its archive encrypted when it was
// given a password, which only a 7z job takes.
fn job_settings(
    request: &CreateRequest,
    settings: &ResolvedSettings,
    seed: JobSeed,
    date: u64,
) -> Result<weaver_posting::JobSettings, PostingError> {
    let mut job = settings.job_settings(seed, date);
    if let Some(password) = &request.password {
        check_password(&password.text).map_err(PostingError::Password)?;
        match &mut job.packaging {
            Packaging::SevenZ(sevenz) => sevenz.encrypt = true,
            Packaging::Direct => return Err(PostingError::Password(PasswordRefusal::NeedsSevenZ)),
        }
    }
    Ok(job)
}

// Refuse a layer whose values cannot post, or that asks for PAR3 alone.
fn check_settings(layer: &PostingSettings) -> Result<(), PostingError> {
    check_layer(layer).map_err(PostingSettingsFault::Layer)?;
    layer.recovery.map_or(Ok(()), check_recovery)
}

// PAR3 is posted only beside PAR2: a downloader repairs from the PAR2 set,
// and the PAR3 set is a second chance, not the only one.
fn check_recovery(recovery: RecoverySetting) -> Result<(), PostingError> {
    match recovery {
        RecoverySetting::Par3 => Err(PostingSettingsFault::Par3Alone.into()),
        RecoverySetting::None | RecoverySetting::Par2 | RecoverySetting::Par2AndPar3 => Ok(()),
    }
}

// Refuse the first of `servers` that does not exist.
fn check_known(inner: &Inner, servers: &[u32]) -> Result<(), ServerChoiceError> {
    if servers.is_empty() {
        return Ok(());
    }
    let known: std::collections::HashSet<u32> = (inner.env.server_ids)().into_iter().collect();
    match servers.iter().find(|id| !known.contains(id)) {
        Some(&id) => Err(ServerChoiceError::Unknown(id)),
        None => Ok(()),
    }
}

// The staging folder a job recorded when it first started; none for a job
// that never started.
pub(crate) fn staging_of(row: &UploadJobRow) -> Option<PathBuf> {
    row.staging_dir.as_deref().map(PathBuf::from)
}

// The names a job's files in staging may have. The archive's name and the
// recovery files' names come from the plan, in 7z mode as in direct mode,
// so ones a stopped run left part-written, before its checkpoint listed
// them, go too.
pub(crate) fn staged_names(saved: weaver_server_posting_store::SavedState) -> Vec<String> {
    let Ok(plan) = decode_plan(&saved.plan) else {
        return Vec::new();
    };
    let mut names = std::collections::BTreeSet::new();
    if let Some(archive) = &plan.archive {
        names.insert(archive.name.clone());
    }
    if let Some(shape) = &plan.par2 {
        names.extend(par2_names(&plan.name, shape));
    }
    if let Some(shape) = &plan.par3 {
        names.extend(par3_names(&plan.name, shape));
    }
    if let Some((_, bytes)) = &saved.checkpoint
        && let Ok(checkpoint) = PostCheckpoint::decode(bytes, &plan)
    {
        names.extend(checkpoint.staging.into_iter().map(|file| file.name));
    }
    names.into_iter().collect()
}

// Delete the staging job `id`'s state names from `staging`, and the folder
// once empty.
pub(crate) fn delete_staging(inner: &Inner, id: u64, staging: &Path) {
    let names = match inner.store.load_state(id) {
        Ok(Some(saved)) => staged_names(saved),
        Ok(None) => Vec::new(),
        Err(error) => {
            tracing::warn!(id, %error, "could not read a posting job's state to delete its staging");
            Vec::new()
        }
    };
    files::delete_staged(staging, &names);
}

// The job `request` asks for, from what is in its folder now.
fn plan_of(request: &CreateRequest, settings: JobSettings) -> Result<JobPlan, PostingError> {
    let folder = JobFolder::new(&request.base_dir);
    plan_job(
        &request.name,
        &folder,
        &folder.names(&request.inputs),
        settings,
    )
    .map_err(|error| plan_fault(folder.shown(error)))
}

// Refuse a plan whose PAR3 set this machine cannot make: `par3-rs` plans
// and writes the set in the repair memory a run is given, spilling the
// recovery blocks to staging past it, and states from the set's counts the
// least memory it makes the set in. The job's staging folder is not known
// yet; the figure is taken for the longest one the folders now give.
// Refused here, the job is never made.
// The LZMA2 coder of a 7z job is held to the same memory.
fn check_par3_memory(inner: &Inner, plan: &JobPlan) -> Result<(), PostingError> {
    let memory_limit = (inner.env.memory)().par2_bytes;
    let limit = u64::try_from(memory_limit).unwrap_or(u64::MAX);
    let staging = (inner.env.folders)().staging_dir(u64::MAX);
    let need = plan
        .par3_memory_bytes(&staging, memory_limit)
        .map_err(plan_fault)?;
    if let Some(need) = need
        && need > limit
    {
        return Err(plan_fault(PlanFault::Par3Memory { need, limit }));
    }
    if let Some(need) = plan.lzma2_memory_bytes()
        && need > limit
    {
        return Err(plan_fault(PlanFault::Lzma2Memory { need, limit }));
    }
    Ok(())
}

// The code and text a failed run settles with.
pub(crate) fn failure(error: &JobError) -> (UploadErrorCode, String) {
    let code = match error {
        JobError::Name(_)
        | JobError::Settings(_)
        | JobError::Walk(_)
        | JobError::NoFiles
        | JobError::Sizing(_)
        | JobError::Par3Sizing(_) => PostingCode::PlanInvalid,
        JobError::InputChanged { .. } => PostingCode::InputChanged,
        JobError::InputUnreadable { .. } => PostingCode::InputUnreadable,
        JobError::Staging(_) => PostingCode::StagingFailed,
        JobError::Recovery(_) | JobError::RecoveryChanged { .. } => PostingCode::RecoveryFailed,
        JobError::Archive(ArchiveError::InputChanged { .. }) => PostingCode::InputChanged,
        JobError::Archive(ArchiveError::Read { .. }) => PostingCode::InputUnreadable,
        JobError::Archive(_) => PostingCode::ArchiveFailed,
        JobError::ArchiveChanged { .. } => PostingCode::ArchiveChanged,
        JobError::PasswordMissing => PostingCode::PasswordMissing,
        JobError::Post(PostJobError::StateSaveFailed(_)) => PostingCode::SaveFailed,
        JobError::Post(PostJobError::ServersRefused {
            refusal: ServerRefusal::Account,
            ..
        }) => PostingCode::ServerRefused,
        JobError::Post(PostJobError::ServersRefused {
            refusal: ServerRefusal::NotPermitted,
            ..
        }) => PostingCode::NotPermitted,
        JobError::Post(_) | JobError::Cancelled => PostingCode::PostFailed,
    };
    (code.into(), error.to_string())
}

// Why a run that ended in the post settles failed, beside its code: the
// post's reason, and the last try of a part that was not delivered.
pub(crate) fn failure_detail(error: &JobError) -> Option<JobFailure> {
    let JobError::Post(error) = error else {
        return None;
    };
    let last_try = error.failed_try().map(|at| LastTry {
        server: at.server.clone(),
        message_id: at.message_id.clone(),
        stage: at.stage,
        reply_code: at.reply.as_ref().map(|(code, _)| *code),
        reply_text: at.reply.as_ref().map(|(_, text)| text.clone()),
        sends: at.sends,
        message_ids: at.ids,
    });
    Some(JobFailure {
        reason: JobFailureReason::Post(error.reason()),
        last_try,
    })
}
