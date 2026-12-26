// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a rule reads of a torrent, of a queue job and of an upload job, one
// line for each entry of the catalog and each kind of job: a value, absent
// where the entry is not for that kind, or unknown where the value was not to
// be had.

use std::sync::Arc;

use weaver_rules::job::{
    Job, JobCrossSeedOrigin, JobCrossSeedSource, JobFact, JobField, JobKind, JobPauser, JobSource,
    JobState, JobTorrentVersion, JobTrackerStatus, Unmeasured,
};
use weaver_rules::{Family, Observation, Scalar};
use weaver_server_jobs::jobs::JobId;
use weaver_server_jobs::jobs::control::{HoldOrigin, HoldOwner};
use weaver_server_jobs::jobs::model::{JobStatus, RunState};
use weaver_server_jobs::jobs::phase_progress::{JobPhase, JobPhaseProgress};
use weaver_server_pipeline::pipeline::queue::{Globals, JobRow};
use weaver_server_posting::LiveProgress;
use weaver_server_posting_store::{UploadCounters, UploadKind, UploadOutline, UploadStatus};
use weaver_server_rules::{FactMask, JobFacts};
use weaver_server_torrents::torrents::model::{CrossSeedOrigin, CrossSeedSourceKind};
use weaver_server_torrents::torrents::service::snapshot::TorrentRow;
use weaver_server_torrents::torrents::{
    TorrentSource, TorrentState, TorrentVersion, TrackerStatus,
};

use crate::rule_id;

type Value = Observation<Scalar, Unmeasured>;
// How an entry is read of a job, at a time in milliseconds since the epoch.
type Read<J, V> = fn(&J, i64) -> V;

const FIELDS: usize = Job::FIELDS.len();
const FACTS: usize = Job::FACTS.len();

/// How each entry of the catalog is read of one kind of job, in its order.
pub(crate) struct Table<J: 'static> {
    pub(crate) fields: [(JobField, Read<J, Scalar>); FIELDS],
    pub(crate) facts: [(JobFact, Read<J, Value>); FACTS],
}

/// The entries of a table a set asks for, picked once for many jobs.
pub(crate) struct Picked<J: 'static> {
    fields: Vec<(JobField, Read<J, Scalar>)>,
    facts: Vec<(JobFact, Read<J, Value>)>,
}

impl<J> Table<J> {
    pub(crate) fn pick(&self, wanted: FactMask) -> Picked<J> {
        let fields = self.fields.iter().copied();
        let facts = self.facts.iter().copied();
        Picked {
            fields: fields
                .filter(|(field, _)| wanted.has_field(*field))
                .collect(),
            facts: facts.filter(|(fact, _)| wanted.has_fact(*fact)).collect(),
        }
    }
}

impl<J> Picked<J> {
    pub(crate) fn facts(&self, id: JobId, job: &J, now_ms: i64) -> JobFacts {
        let mut facts = JobFacts::new(rule_id(id));
        for (field, read) in &self.fields {
            facts.field(*field, read(job, now_ms));
        }
        for (fact, read) in &self.facts {
            facts.fact(*fact, read(job, now_ms));
        }
        facts
    }
}

/// The most bytes of a text a rule reads.
pub(crate) const MAX_TEXT_BYTES: usize = 1024;

/// `text` cut to what a rule reads of it, at a character's end.
pub(crate) fn cut(text: &str) -> &str {
    &text[..text.floor_char_boundary(MAX_TEXT_BYTES)]
}

const ABSENT: Value = Observation::Absent;
const NOT_READ: Value = Observation::Unknown(Unmeasured::NotRead);
const NO_ANSWER: Value = Observation::Unknown(Unmeasured::NoTrackerAnswer);

fn text(text: &str) -> Scalar {
    Scalar::Text(Arc::from(cut(text)))
}

fn texts<'a>(list: impl IntoIterator<Item = &'a str>) -> Scalar {
    Scalar::TextList(list.into_iter().map(Arc::from).collect())
}

/// The most tracker hosts a rule reads of one torrent: the row's first.
pub(crate) const MAX_TRACKER_HOSTS: usize = 64;

pub(crate) fn tracker_hosts(hosts: &[Box<str>]) -> Scalar {
    texts(hosts.iter().take(MAX_TRACKER_HOSTS).map(|host| &**host))
}

fn known(value: Scalar) -> Value {
    Observation::Known(value)
}

fn uint(value: u64) -> Value {
    known(Scalar::Uint(value))
}

fn flag(value: bool) -> Value {
    known(Scalar::Bool(value))
}

fn uint_or(value: Option<u64>, none: Value) -> Value {
    value.map_or(none, uint)
}

fn text_or(value: Option<&str>, none: Value) -> Value {
    value.map_or(none, |value| known(text(value)))
}

// Whole percent, 100 only when nothing is missing.
fn percent(share: f64) -> Scalar {
    Scalar::Uint((share.clamp(0.0, 1.0) * 100.0).floor() as u64)
}

const HOUR_SECONDS: u64 = 3600;
const HOUR_MS: u64 = 1000 * HOUR_SECONDS;

// Whole hours from `at_ms` to `now_ms`; none for a time still to come.
fn hours_since(at_ms: i64, now_ms: i64) -> u64 {
    u64::try_from(now_ms.saturating_sub(at_ms)).map_or(0, |ms| ms / HOUR_MS)
}

fn hours_since_or(at_ms: Option<i64>, now_ms: i64, none: Value) -> Value {
    uint_or(at_ms.map(|at_ms| hours_since(at_ms, now_ms)), none)
}

pub(crate) fn torrent_state(state: TorrentState) -> JobState {
    match state {
        TorrentState::Queued => JobState::Queued,
        TorrentState::CheckingResumeData | TorrentState::CheckingFiles => JobState::Checking,
        TorrentState::FetchingMetadata => JobState::FetchingMetadata,
        TorrentState::Downloading => JobState::Downloading,
        TorrentState::Stalled => JobState::Stalled,
        TorrentState::NeedsCertificate => JobState::NeedsCertificate,
        TorrentState::Seeding => JobState::Seeding,
        TorrentState::Paused => JobState::Paused,
        TorrentState::FilesMissing => JobState::FilesMissing,
        TorrentState::Stopped => JobState::Stopped,
        TorrentState::Moving => JobState::Moving,
    }
}

pub(crate) fn queue_state(status: &JobStatus) -> JobState {
    match status {
        JobStatus::AwaitingQueueScripts | JobStatus::Queued => JobState::Queued,
        JobStatus::Checking | JobStatus::CheckingFiles => JobState::Checking,
        JobStatus::FetchingMetadata => JobState::FetchingMetadata,
        JobStatus::Downloading => JobState::Downloading,
        JobStatus::Stalled => JobState::Stalled,
        JobStatus::Seeding => JobState::Seeding,
        JobStatus::Paused => JobState::Paused,
        JobStatus::Moving => JobState::Moving,
        JobStatus::Verifying
        | JobStatus::QueuedRepair
        | JobStatus::Repairing
        | JobStatus::QueuedExtract
        | JobStatus::Extracting
        | JobStatus::QueuedPostProcessing
        | JobStatus::PostProcessing
        | JobStatus::Sending => JobState::Processing,
        JobStatus::Complete => JobState::Complete,
        JobStatus::Partial => JobState::Partial,
        JobStatus::Failed { .. } => JobState::Failed,
    }
}

pub(crate) fn upload_state(status: UploadStatus) -> JobState {
    match status {
        UploadStatus::Queued => JobState::Queued,
        UploadStatus::Preparing => JobState::Preparing,
        UploadStatus::Posting => JobState::Posting,
        UploadStatus::Checking => JobState::Checking,
        UploadStatus::Paused => JobState::Paused,
        UploadStatus::Held => JobState::Held,
        UploadStatus::Posted => JobState::Posted,
        UploadStatus::Failed => JobState::Failed,
        UploadStatus::Cancelled => JobState::Cancelled,
        UploadStatus::Created => JobState::Created,
    }
}

fn upload_kind(kind: UploadKind) -> JobKind {
    match kind {
        UploadKind::Usenet => JobKind::UsenetUpload,
        UploadKind::Torrent => JobKind::TorrentUpload,
    }
}

pub(crate) fn pauser(origin: HoldOrigin) -> JobPauser {
    match origin {
        HoldOrigin::Manual => JobPauser::Manual,
        HoldOrigin::Scheduled => JobPauser::Scheduled,
        HoldOrigin::SpeedTest => JobPauser::SpeedTest,
        HoldOrigin::Wifi => JobPauser::Wifi,
    }
}

pub(crate) fn source(source: TorrentSource) -> JobSource {
    match source {
        TorrentSource::Magnet => JobSource::Magnet,
        TorrentSource::Metainfo => JobSource::Metainfo,
    }
}

pub(crate) fn cross_seed_source(kind: CrossSeedSourceKind) -> JobCrossSeedSource {
    match kind {
        CrossSeedSourceKind::Torrent => JobCrossSeedSource::Torrent,
        CrossSeedSourceKind::Usenet => JobCrossSeedSource::Usenet,
    }
}

pub(crate) fn cross_seed_origin(origin: CrossSeedOrigin) -> JobCrossSeedOrigin {
    match origin {
        CrossSeedOrigin::Operator => JobCrossSeedOrigin::Operator,
        CrossSeedOrigin::Feed => JobCrossSeedOrigin::Feed,
        CrossSeedOrigin::Search => JobCrossSeedOrigin::Search,
        CrossSeedOrigin::Announce => JobCrossSeedOrigin::Announce,
    }
}

pub(crate) fn version(version: TorrentVersion) -> JobTorrentVersion {
    match version {
        TorrentVersion::V1 => JobTorrentVersion::V1,
        TorrentVersion::V2 => JobTorrentVersion::V2,
        TorrentVersion::Hybrid => JobTorrentVersion::Hybrid,
    }
}

pub(crate) fn tracker_status(status: TrackerStatus) -> JobTrackerStatus {
    match status {
        TrackerStatus::NotContacted => JobTrackerStatus::NotContacted,
        TrackerStatus::Working => JobTrackerStatus::Working,
        TrackerStatus::NotWorking => JobTrackerStatus::NotWorking,
        TrackerStatus::TrackerError => JobTrackerStatus::TrackerError,
        TrackerStatus::Unreachable => JobTrackerStatus::Unreachable,
        TrackerStatus::Disabled => JobTrackerStatus::Disabled,
        TrackerStatus::Unsupported => JobTrackerStatus::Unsupported,
    }
}

// What stands for a value its metainfo gives and it does not hold: not read
// while the metainfo is still to come, absent once it is in hand.
fn unnamed(row: &TorrentRow) -> Value {
    match row.view.version {
        Some(_) => ABSENT,
        None => NOT_READ,
    }
}

pub(crate) const TORRENT: Table<TorrentRow> = Table {
    fields: [
        (JobField::Kind, |_, _| text(JobKind::Torrent.as_str())),
        (JobField::Name, |row, _| text(&row.view.name)),
        (JobField::Category, |row, _| {
            text(row.view.category.as_deref().unwrap_or_default())
        }),
        (JobField::Tags, |row, _| {
            texts(row.view.tags.iter().map(String::as_str))
        }),
        (JobField::State, |row, _| {
            text(torrent_state(row.view.state).as_str())
        }),
        (JobField::Private, |row, _| Scalar::Bool(row.view.private)),
        (JobField::SizeBytes, |row, _| {
            Scalar::Uint(row.view.total_bytes)
        }),
        (JobField::ProgressPercent, |row, _| {
            percent(row.view.progress)
        }),
        (JobField::AgeHours, |row, now_ms| {
            Scalar::Uint(hours_since(row.view.added_at_ms, now_ms))
        }),
    ],
    facts: [
        (JobFact::Ratio, |row, _| {
            known(Scalar::Float(row.view.ratio))
        }),
        (JobFact::UploadedBytes, |row, _| {
            uint(row.view.uploaded_bytes)
        }),
        (JobFact::DownloadedBytes, |row, _| {
            uint(row.view.downloaded_bytes)
        }),
        (JobFact::RunUploadedBytes, |row, _| {
            uint(row.view.run_uploaded_bytes)
        }),
        (JobFact::RunDownloadedBytes, |row, _| {
            uint(row.view.run_downloaded_bytes)
        }),
        (JobFact::WastedBytes, |row, _| uint(row.view.wasted_bytes)),
        (JobFact::HaveBytes, |row, _| uint(row.view.have_bytes)),
        (JobFact::WantedBytes, |row, _| match row.view.version {
            Some(_) => uint(row.view.wanted_bytes),
            None => NOT_READ,
        }),
        (JobFact::RemainingBytes, |row, _| match row.view.version {
            Some(_) => uint(
                row.view
                    .wanted_bytes
                    .saturating_sub(row.view.wanted_have_bytes),
            ),
            None => NOT_READ,
        }),
        (JobFact::UploadBps, |row, _| uint(row.view.upload_bps)),
        (JobFact::DownloadBps, |row, _| uint(row.view.download_bps)),
        (JobFact::UploadAvgBps, |row, _| {
            uint(row.view.upload_avg_bps)
        }),
        (JobFact::DownloadAvgBps, |row, _| {
            uint(row.view.download_avg_bps)
        }),
        (JobFact::EtaSeconds, |row, _| {
            uint_or(row.view.eta_seconds, ABSENT)
        }),
        (JobFact::UploadLimit, |row, _| {
            uint_or(row.view.upload_limit, ABSENT)
        }),
        (JobFact::DownloadLimit, |row, _| {
            uint_or(row.view.download_limit, ABSENT)
        }),
        (JobFact::Peers, |row, _| uint(row.view.peers.into())),
        (JobFact::PeersSeeding, |row, _| uint(row.view.seeds.into())),
        (JobFact::PeersLeeching, |row, _| {
            uint(row.view.leechers.into())
        }),
        (JobFact::MaxPeers, |row, _| uint(row.view.max_peers.into())),
        (JobFact::SwarmSeeds, |row, _| {
            uint_or(row.view.swarm_seeds.map(u64::from), NO_ANSWER)
        }),
        (JobFact::SwarmLeechers, |row, _| {
            uint_or(row.view.swarm_leechers.map(u64::from), NO_ANSWER)
        }),
        (JobFact::ActiveHours, |row, _| {
            uint(row.view.active_seconds / HOUR_SECONDS)
        }),
        (JobFact::SeedingHours, |row, _| {
            uint(row.view.seeding_seconds / HOUR_SECONDS)
        }),
        (JobFact::ConsecutiveSeedingHours, |row, _| {
            uint(row.view.consecutive_seeding_seconds / HOUR_SECONDS)
        }),
        (JobFact::IdleHours, |row, now_ms| {
            hours_since_or(row.view.last_activity_ms, now_ms, ABSENT)
        }),
        (JobFact::CompletedHours, |row, now_ms| {
            hours_since_or(row.view.completed_at_ms, now_ms, ABSENT)
        }),
        (JobFact::LastSeenCompleteHours, |row, now_ms| {
            hours_since_or(row.view.last_seen_complete_ms, now_ms, ABSENT)
        }),
        (JobFact::SeedingGoalMet, |row, _| {
            flag(row.view.seeding_goal_met)
        }),
        (JobFact::Forced, |row, _| flag(row.view.forced)),
        (JobFact::CrossSeed, |row, _| {
            flag(row.view.cross_seed.is_some())
        }),
        (JobFact::Source, |row, _| {
            known(text(source(row.view.source).as_str()))
        }),
        (JobFact::Version, |row, _| {
            row.view
                .version
                .map_or(NOT_READ, |held| known(text(version(held).as_str())))
        }),
        (JobFact::Infohash, |row, _| known(text(&row.view.infohash))),
        (JobFact::OriginalName, |row, _| {
            known(text(&row.view.original_name))
        }),
        (JobFact::Comment, |row, _| {
            text_or(row.view.comment.as_deref(), unnamed(row))
        }),
        (JobFact::CreatedBy, |row, _| {
            text_or(row.view.created_by.as_deref(), unnamed(row))
        }),
        (JobFact::TrackerHosts, |row, _| {
            known(tracker_hosts(&row.trackers.hosts))
        }),
        (JobFact::TrackerStatuses, |row, _| {
            known(texts(
                row.trackers
                    .statuses
                    .iter()
                    .map(|status| tracker_status(status).as_str()),
            ))
        }),
        (JobFact::TrackerRule, |row, _| {
            text_or(row.view.tracker_rule.as_deref(), ABSENT)
        }),
        (JobFact::QueuePosition, |row, _| {
            uint_or(row.view.queue_position.map(u64::from), ABSENT)
        }),
        (JobFact::PausedBy, |row, _| {
            text_or(
                row.view.paused_by.map(|origin| pauser(origin).as_str()),
                ABSENT,
            )
        }),
        (JobFact::StorageDir, |row, _| {
            text_or(row.view.storage_dir.as_deref(), ABSENT)
        }),
        (JobFact::DiskFreeBytes, |_, _| NOT_READ),
        (JobFact::Health, |_, _| ABSENT),
        (JobFact::FailedBytes, |_, _| ABSENT),
        (JobFact::TotalFiles, |_, _| ABSENT),
        (JobFact::CompletedFiles, |_, _| ABSENT),
        (JobFact::RemainingParFiles, |_, _| ABSENT),
        (JobFact::HasPassword, |_, _| ABSENT),
        (JobFact::TotalArticles, |_, _| ABSENT),
        (JobFact::PostedArticles, |_, _| ABSENT),
        (JobFact::AcceptedArticles, |_, _| ABSENT),
        (JobFact::FailedTries, |_, _| ABSENT),
        (JobFact::Reposts, |_, _| ABSENT),
        (JobFact::Profile, |_, _| ABSENT),
        (JobFact::ErrorCode, |_, _| ABSENT),
        (JobFact::CrossSeedSource, |row, _| {
            let made_from = row.view.cross_seed.as_ref();
            text_or(
                made_from
                    .and_then(|made| made.source_kind)
                    .map(|kind| cross_seed_source(kind).as_str()),
                ABSENT,
            )
        }),
        (JobFact::CrossSeedOrigin, |row, _| {
            let made_from = row.view.cross_seed.as_ref();
            text_or(
                made_from
                    .and_then(|made| made.origin)
                    .map(|origin| cross_seed_origin(origin).as_str()),
                ABSENT,
            )
        }),
        (JobFact::CrossSeedPartial, |row, _| {
            let made_from = row.view.cross_seed.as_ref();
            made_from.map_or(ABSENT, |made| flag(made.linked_files.is_some()))
        }),
    ],
};

/// A queue job's figures its row may not state yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Stated {
    /// How many files it has, and how much of them is to be fetched.
    outline: bool,
    /// How much of it is in hand.
    held: bool,
}

impl Stated {
    // A job a restart found waits for its restore: until its outline is read
    // its row counts no files, and one with bytes on disk does not say how
    // many until it is installed.
    fn of(row: &JobRow) -> Self {
        let restart = row
            .intents
            .restore
            .as_ref()
            .and_then(|request| request.restart.as_ref());
        let outline = restart.is_none_or(|read| !read.outline_pending);
        Self {
            outline,
            held: outline && restart.is_none_or(|read| !read.on_disk),
        }
    }
}

/// What is copied of a queue job's texts, by what is asked for.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Texts {
    name: bool,
    category: bool,
    storage_dir: bool,
}

impl Texts {
    pub(crate) fn of(wanted: FactMask) -> Self {
        Self {
            name: wanted.has_field(JobField::Name),
            category: wanted.has_field(JobField::Category),
            storage_dir: wanted.has_fact(JobFact::StorageDir),
        }
    }
}

/// A queue job as it stood when its row was read, with its tags.
#[derive(Debug, Clone)]
pub(crate) struct QueueJob {
    pub(crate) id: JobId,
    pub(crate) tags: Vec<String>,
    stated: Stated,
    name: String,
    category: String,
    storage_dir: Option<String>,
    status: JobStatus,
    paused_by: Option<HoldOrigin>,
    download: Option<JobPhaseProgress>,
    last_byte_at_ms: Option<i64>,
    created_at_ms: i64,
    progress: f64,
    total_bytes: u64,
    downloaded_bytes: u64,
    wanted_bytes: u64,
    remaining_bytes: u64,
    failed_bytes: u64,
    health: u32,
    total_files: u32,
    completed_files: u32,
    remaining_par_files: u32,
    has_password: bool,
}

impl QueueJob {
    /// The values of `row`, copied under the queue's lock. Its tags are put
    /// in once the lock is let go.
    pub(crate) fn of(row: &JobRow, globals: &Globals, texts: Texts) -> Self {
        let view = row.view(globals);
        let job = view.job();
        let copy = |asked: bool, text: Option<&str>| {
            asked
                .then(|| text.map(|text| cut(text).to_owned()))
                .flatten()
        };
        let status = view.status().clone();
        // The queue's hold, not a pause of the job's own, which has no other
        // name than its state.
        let held = matches!(view.run_state(), RunState::Paused);
        Self {
            id: row.id,
            tags: Vec::new(),
            stated: Stated::of(row),
            name: copy(texts.name, Some(&job.name)).unwrap_or_default(),
            category: copy(texts.category, job.category.as_deref()).unwrap_or_default(),
            storage_dir: copy(texts.storage_dir, job.output_dir.as_deref()),
            status,
            paused_by: held
                .then(|| globals.holds.reason(HoldOwner::All, false))
                .flatten(),
            download: view
                .phase_progress()
                .iter()
                .find(|phase| phase.phase == JobPhase::Downloading)
                .copied(),
            last_byte_at_ms: i64::try_from(row.report.observed_byte_at_ms)
                .ok()
                .filter(|at_ms| *at_ms > 0),
            created_at_ms: job.created_at_epoch_ms as i64,
            progress: job.progress,
            total_bytes: job.total_bytes,
            downloaded_bytes: job.downloaded_bytes,
            wanted_bytes: job.wanted_bytes,
            remaining_bytes: job.remaining_bytes,
            failed_bytes: job.failed_bytes,
            health: job.health,
            total_files: job.total_files,
            completed_files: job.completed_files,
            remaining_par_files: job.remaining_par_files,
            has_password: job.password.is_some(),
        }
    }

    // A figure its row states only once its outline is read.
    fn outlined(&self, value: u64) -> Value {
        match self.stated.outline {
            true => uint(value),
            false => NOT_READ,
        }
    }

    // A figure its row states only once what it has on disk is.
    fn held(&self, value: u64) -> Value {
        match self.stated.held {
            true => uint(value),
            false => NOT_READ,
        }
    }
}

// A job whose download is over, in work or ended: when it was is not kept.
fn completed(job: &QueueJob) -> Value {
    if job.status.past_download() || job.status.finished() {
        NOT_READ
    } else {
        ABSENT
    }
}

pub(crate) const QUEUE: Table<QueueJob> = Table {
    fields: [
        (JobField::Kind, |_, _| text(JobKind::Usenet.as_str())),
        (JobField::Name, |job, _| text(&job.name)),
        (JobField::Category, |job, _| text(&job.category)),
        (JobField::Tags, |job, _| {
            texts(job.tags.iter().map(String::as_str))
        }),
        (JobField::State, |job, _| {
            text(queue_state(&job.status).as_str())
        }),
        (JobField::Private, |_, _| Scalar::Bool(false)),
        (JobField::SizeBytes, |job, _| Scalar::Uint(job.total_bytes)),
        (JobField::ProgressPercent, |job, _| percent(job.progress)),
        (JobField::AgeHours, |job, now_ms| {
            Scalar::Uint(hours_since(job.created_at_ms, now_ms))
        }),
    ],
    facts: [
        (JobFact::Ratio, |_, _| ABSENT),
        (JobFact::UploadedBytes, |_, _| ABSENT),
        (JobFact::DownloadedBytes, |job, _| {
            job.held(job.downloaded_bytes)
        }),
        (JobFact::RunUploadedBytes, |_, _| ABSENT),
        (JobFact::RunDownloadedBytes, |_, _| ABSENT),
        (JobFact::WastedBytes, |_, _| ABSENT),
        (JobFact::HaveBytes, |job, _| {
            job.held(job.wanted_bytes.saturating_sub(job.remaining_bytes))
        }),
        (JobFact::WantedBytes, |job, _| {
            job.outlined(job.wanted_bytes)
        }),
        (JobFact::RemainingBytes, |job, _| {
            job.held(job.remaining_bytes)
        }),
        (JobFact::UploadBps, |_, _| ABSENT),
        // A download under way has no rate until it is measured.
        (JobFact::DownloadBps, |job, _| match &job.download {
            Some(phase) => uint_or(phase.rate_bps, NOT_READ),
            None => uint(0),
        }),
        (JobFact::UploadAvgBps, |_, _| ABSENT),
        (JobFact::DownloadAvgBps, |_, _| NOT_READ),
        (JobFact::EtaSeconds, |job, _| match &job.download {
            Some(phase) => uint_or(
                phase.estimated_remaining_ms.map(|ms| ms.div_ceil(1000)),
                NOT_READ,
            ),
            None => ABSENT,
        }),
        (JobFact::UploadLimit, |_, _| ABSENT),
        (JobFact::DownloadLimit, |_, _| ABSENT),
        (JobFact::Peers, |_, _| ABSENT),
        (JobFact::PeersSeeding, |_, _| ABSENT),
        (JobFact::PeersLeeching, |_, _| ABSENT),
        (JobFact::MaxPeers, |_, _| ABSENT),
        (JobFact::SwarmSeeds, |_, _| ABSENT),
        (JobFact::SwarmLeechers, |_, _| ABSENT),
        (JobFact::ActiveHours, |_, _| NOT_READ),
        (JobFact::SeedingHours, |_, _| ABSENT),
        (JobFact::ConsecutiveSeedingHours, |_, _| ABSENT),
        // Counted from the last byte of this run of the server alone.
        (JobFact::IdleHours, |job, now_ms| {
            hours_since_or(job.last_byte_at_ms, now_ms, NOT_READ)
        }),
        (JobFact::CompletedHours, |job, _| completed(job)),
        (JobFact::LastSeenCompleteHours, |_, _| ABSENT),
        (JobFact::SeedingGoalMet, |_, _| ABSENT),
        (JobFact::Forced, |_, _| ABSENT),
        (JobFact::CrossSeed, |_, _| ABSENT),
        (JobFact::Source, |_, _| ABSENT),
        (JobFact::Version, |_, _| ABSENT),
        (JobFact::Infohash, |_, _| ABSENT),
        (JobFact::OriginalName, |_, _| ABSENT),
        (JobFact::Comment, |_, _| ABSENT),
        (JobFact::CreatedBy, |_, _| ABSENT),
        (JobFact::TrackerHosts, |_, _| ABSENT),
        (JobFact::TrackerStatuses, |_, _| ABSENT),
        (JobFact::TrackerRule, |_, _| ABSENT),
        (JobFact::QueuePosition, |_, _| ABSENT),
        (JobFact::PausedBy, |job, _| {
            text_or(job.paused_by.map(|origin| pauser(origin).as_str()), ABSENT)
        }),
        (JobFact::StorageDir, |job, _| {
            text_or(job.storage_dir.as_deref(), ABSENT)
        }),
        (JobFact::DiskFreeBytes, |_, _| NOT_READ),
        (JobFact::Health, |job, _| job.held(job.health.into())),
        (JobFact::FailedBytes, |job, _| job.held(job.failed_bytes)),
        (JobFact::TotalFiles, |job, _| {
            job.outlined(job.total_files.into())
        }),
        (JobFact::CompletedFiles, |job, _| {
            job.held(job.completed_files.into())
        }),
        (JobFact::RemainingParFiles, |job, _| {
            job.outlined(job.remaining_par_files.into())
        }),
        (JobFact::HasPassword, |job, _| flag(job.has_password)),
        (JobFact::TotalArticles, |_, _| ABSENT),
        (JobFact::PostedArticles, |_, _| ABSENT),
        (JobFact::AcceptedArticles, |_, _| ABSENT),
        (JobFact::FailedTries, |_, _| ABSENT),
        (JobFact::Reposts, |_, _| ABSENT),
        (JobFact::Profile, |_, _| ABSENT),
        (JobFact::ErrorCode, |_, _| ABSENT),
        (JobFact::CrossSeedSource, |_, _| ABSENT),
        (JobFact::CrossSeedOrigin, |_, _| ABSENT),
        (JobFact::CrossSeedPartial, |_, _| ABSENT),
    ],
};

/// An upload job as a lap read it, with its tags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UploadRow {
    pub(crate) outline: UploadOutline,
    pub(crate) tags: Vec<String>,
}

/// How far the run under way for an upload job is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Run {
    Posting(LiveProgress),
    /// How many pieces are hashed.
    Hashing(u64),
}

/// An upload job, and the run under way for it, when there is one.
#[derive(Debug, Clone)]
pub(crate) struct UploadJob {
    pub(crate) row: Arc<UploadRow>,
    pub(crate) run: Option<Run>,
}

impl UploadJob {
    fn outline(&self) -> &UploadOutline {
        &self.row.outline
    }

    fn status(&self) -> UploadStatus {
        match &self.run {
            Some(Run::Posting(live)) => live.phase,
            Some(Run::Hashing(_)) => UploadStatus::Preparing,
            None => self.outline().status,
        }
    }

    fn counters(&self) -> UploadCounters {
        match &self.run {
            Some(Run::Posting(live)) => UploadCounters {
                posted_articles: live.posted_articles,
                accepted_articles: live.sent_articles,
                failed_tries: live.failed_tries,
                reposts: live.reposts,
                elapsed_ms: live.elapsed_ms,
            },
            Some(Run::Hashing(_)) | None => self.outline().counters,
        }
    }

    // Whole percent of its articles posted or its pieces hashed.
    fn progress(&self) -> u64 {
        let outline = self.outline();
        match (outline.kind, &self.run) {
            (_, None) if matches!(outline.status, UploadStatus::Posted | UploadStatus::Created) => {
                100
            }
            (UploadKind::Usenet, _) => {
                whole_percent(self.counters().posted_articles, outline.total_articles)
            }
            (UploadKind::Torrent, Some(Run::Hashing(pieces))) => {
                whole_percent(*pieces, outline.total_pieces.unwrap_or(0))
            }
            (UploadKind::Torrent, Some(Run::Posting(_)) | None) => 0,
        }
    }

    // When all it was to make was made.
    fn delivered_at(&self) -> Option<i64> {
        let outline = self.outline();
        match outline.status {
            UploadStatus::Posted | UploadStatus::Created => outline.settled_at,
            UploadStatus::Queued
            | UploadStatus::Preparing
            | UploadStatus::Posting
            | UploadStatus::Checking
            | UploadStatus::Paused
            | UploadStatus::Held
            | UploadStatus::Failed
            | UploadStatus::Cancelled => None,
        }
    }

    // A figure of a post's articles, which a torrent job has none of.
    fn articles(&self, value: u64) -> Value {
        match self.outline().kind {
            UploadKind::Usenet => uint(value),
            UploadKind::Torrent => ABSENT,
        }
    }
}

// Whole percent of `total` that `done` is, 100 only when nothing is missing.
fn whole_percent(done: u64, total: u64) -> u64 {
    if total == 0 {
        return 0;
    }
    (u128::from(done.min(total)) * 100 / u128::from(total)) as u64
}

pub(crate) const UPLOAD: Table<UploadJob> = Table {
    fields: [
        (JobField::Kind, |job, _| {
            text(upload_kind(job.outline().kind).as_str())
        }),
        (JobField::Name, |job, _| text(&job.outline().name)),
        (JobField::Category, |_, _| text("")),
        (JobField::Tags, |job, _| {
            texts(job.row.tags.iter().map(String::as_str))
        }),
        (JobField::State, |job, _| {
            text(upload_state(job.status()).as_str())
        }),
        (JobField::Private, |job, _| {
            Scalar::Bool(job.outline().private)
        }),
        (JobField::SizeBytes, |job, _| {
            Scalar::Uint(job.outline().total_bytes)
        }),
        (JobField::ProgressPercent, |job, _| {
            Scalar::Uint(job.progress())
        }),
        (JobField::AgeHours, |job, now_ms| {
            Scalar::Uint(hours_since(job.outline().created_at, now_ms))
        }),
    ],
    facts: [
        (JobFact::Ratio, |_, _| ABSENT),
        (JobFact::UploadedBytes, |_, _| ABSENT),
        (JobFact::DownloadedBytes, |_, _| ABSENT),
        (JobFact::RunUploadedBytes, |_, _| ABSENT),
        (JobFact::RunDownloadedBytes, |_, _| ABSENT),
        (JobFact::WastedBytes, |_, _| ABSENT),
        (JobFact::HaveBytes, |_, _| ABSENT),
        (JobFact::WantedBytes, |_, _| ABSENT),
        (JobFact::RemainingBytes, |_, _| ABSENT),
        (JobFact::UploadBps, |_, _| ABSENT),
        (JobFact::DownloadBps, |_, _| ABSENT),
        (JobFact::UploadAvgBps, |_, _| ABSENT),
        (JobFact::DownloadAvgBps, |_, _| ABSENT),
        (JobFact::EtaSeconds, |_, _| ABSENT),
        (JobFact::UploadLimit, |_, _| ABSENT),
        (JobFact::DownloadLimit, |_, _| ABSENT),
        (JobFact::Peers, |_, _| ABSENT),
        (JobFact::PeersSeeding, |_, _| ABSENT),
        (JobFact::PeersLeeching, |_, _| ABSENT),
        (JobFact::MaxPeers, |_, _| ABSENT),
        (JobFact::SwarmSeeds, |_, _| ABSENT),
        (JobFact::SwarmLeechers, |_, _| ABSENT),
        (JobFact::ActiveHours, |job, _| {
            uint(job.counters().elapsed_ms / HOUR_MS)
        }),
        (JobFact::SeedingHours, |_, _| ABSENT),
        (JobFact::ConsecutiveSeedingHours, |_, _| ABSENT),
        (JobFact::IdleHours, |_, _| ABSENT),
        (JobFact::CompletedHours, |job, now_ms| {
            hours_since_or(job.delivered_at(), now_ms, ABSENT)
        }),
        (JobFact::LastSeenCompleteHours, |_, _| ABSENT),
        (JobFact::SeedingGoalMet, |_, _| ABSENT),
        (JobFact::Forced, |_, _| ABSENT),
        (JobFact::CrossSeed, |_, _| ABSENT),
        (JobFact::Source, |_, _| ABSENT),
        (JobFact::Version, |_, _| ABSENT),
        (JobFact::Infohash, |_, _| ABSENT),
        (JobFact::OriginalName, |_, _| ABSENT),
        (JobFact::Comment, |_, _| ABSENT),
        (JobFact::CreatedBy, |_, _| ABSENT),
        (JobFact::TrackerHosts, |_, _| ABSENT),
        (JobFact::TrackerStatuses, |_, _| ABSENT),
        (JobFact::TrackerRule, |_, _| ABSENT),
        (JobFact::QueuePosition, |_, _| ABSENT),
        (JobFact::PausedBy, |_, _| ABSENT),
        (JobFact::StorageDir, |job, _| {
            known(text(&job.outline().base_dir))
        }),
        (JobFact::DiskFreeBytes, |_, _| ABSENT),
        (JobFact::Health, |_, _| ABSENT),
        (JobFact::FailedBytes, |_, _| ABSENT),
        (JobFact::TotalFiles, |_, _| ABSENT),
        (JobFact::CompletedFiles, |_, _| ABSENT),
        (JobFact::RemainingParFiles, |_, _| ABSENT),
        (JobFact::HasPassword, |job, _| {
            flag(job.outline().has_password)
        }),
        (JobFact::TotalArticles, |job, _| {
            job.articles(job.outline().total_articles)
        }),
        (JobFact::PostedArticles, |job, _| {
            job.articles(job.counters().posted_articles)
        }),
        (JobFact::AcceptedArticles, |job, _| {
            job.articles(job.counters().accepted_articles)
        }),
        (JobFact::FailedTries, |job, _| {
            job.articles(job.counters().failed_tries)
        }),
        (JobFact::Reposts, |job, _| {
            job.articles(job.counters().reposts)
        }),
        (JobFact::Profile, |job, _| {
            text_or(job.outline().profile_name.as_deref(), ABSENT)
        }),
        (JobFact::ErrorCode, |job, _| {
            text_or(
                job.outline().error_code.as_ref().map(|code| code.as_str()),
                ABSENT,
            )
        }),
        (JobFact::CrossSeedSource, |_, _| ABSENT),
        (JobFact::CrossSeedOrigin, |_, _| ABSENT),
        (JobFact::CrossSeedPartial, |_, _| ABSENT),
    ],
};
