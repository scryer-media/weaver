// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a rule reads of a torrent, of a queue job and of an upload job, one
// line for each entry of the catalog and each kind of job: a value, absent
// where the entry is not for that kind, or unknown where the value was not to
// be had.

use std::sync::Arc;

use weaver_rules::job::{Job, Unmeasured};
use weaver_rules::{Family, Observation, Scalar};
use weaver_server_jobs::jobs::JobId;
use weaver_server_jobs::jobs::control::{HoldOrigin, HoldOwner};
use weaver_server_jobs::jobs::model::{JobStatus, RunState};
use weaver_server_jobs::jobs::phase_progress::{JobPhase, JobPhaseProgress};
use weaver_server_pipeline::pipeline::queue::{Globals, JobRow};
use weaver_server_posting::LiveProgress;
use weaver_server_posting_store::{UploadCounters, UploadKind, UploadOutline, UploadStatus};
use weaver_server_rules::{FactMask, JobFacts};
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
    pub(crate) fields: [(&'static str, Read<J, Scalar>); FIELDS],
    pub(crate) facts: [(&'static str, Read<J, Value>); FACTS],
}

/// The entries of a table a set asks for, picked once for many jobs.
pub(crate) struct Picked<J: 'static> {
    fields: Vec<(&'static str, Read<J, Scalar>)>,
    facts: Vec<(&'static str, Read<J, Value>)>,
}

impl<J> Table<J> {
    pub(crate) fn pick(&self, wanted: FactMask) -> Picked<J> {
        let fields = self.fields.iter().copied();
        let facts = self.facts.iter().copied();
        Picked {
            fields: fields.filter(|(name, _)| wanted.has_field(name)).collect(),
            facts: facts.filter(|(name, _)| wanted.has_fact(name)).collect(),
        }
    }
}

impl<J> Picked<J> {
    pub(crate) fn facts(&self, id: JobId, job: &J, now_ms: i64) -> JobFacts {
        let mut facts = JobFacts::new(rule_id(id));
        for (name, read) in &self.fields {
            facts.field(name, read(job, now_ms));
        }
        for (name, read) in &self.facts {
            facts.fact(name, read(job, now_ms));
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

pub(crate) fn torrent_state(state: TorrentState) -> &'static str {
    match state {
        TorrentState::Queued => "queued",
        TorrentState::CheckingResumeData | TorrentState::CheckingFiles => "checking",
        TorrentState::FetchingMetadata => "fetching_metadata",
        TorrentState::Downloading => "downloading",
        TorrentState::Stalled => "stalled",
        TorrentState::NeedsCertificate => "needs_certificate",
        TorrentState::Seeding => "seeding",
        TorrentState::Paused => "paused",
        TorrentState::FilesMissing => "files_missing",
        TorrentState::Stopped => "stopped",
        TorrentState::Moving => "moving",
    }
}

pub(crate) fn queue_state(status: &JobStatus) -> &'static str {
    match status {
        JobStatus::AwaitingQueueScripts | JobStatus::Queued => "queued",
        JobStatus::Checking | JobStatus::CheckingFiles => "checking",
        JobStatus::FetchingMetadata => "fetching_metadata",
        JobStatus::Downloading => "downloading",
        JobStatus::Stalled => "stalled",
        JobStatus::Seeding => "seeding",
        JobStatus::Paused => "paused",
        JobStatus::Moving => "moving",
        JobStatus::Verifying
        | JobStatus::QueuedRepair
        | JobStatus::Repairing
        | JobStatus::QueuedExtract
        | JobStatus::Extracting
        | JobStatus::QueuedPostProcessing
        | JobStatus::PostProcessing
        | JobStatus::Sending => "processing",
        JobStatus::Complete => "complete",
        JobStatus::Partial => "partial",
        JobStatus::Failed { .. } => "failed",
    }
}

pub(crate) fn upload_state(status: UploadStatus) -> &'static str {
    match status {
        UploadStatus::Queued => "queued",
        UploadStatus::Preparing => "preparing",
        UploadStatus::Posting => "posting",
        UploadStatus::Checking => "checking",
        UploadStatus::Paused => "paused",
        UploadStatus::Held => "held",
        UploadStatus::Posted => "posted",
        UploadStatus::Failed => "failed",
        UploadStatus::Cancelled => "cancelled",
        UploadStatus::Created => "created",
    }
}

fn upload_kind(kind: UploadKind) -> &'static str {
    match kind {
        UploadKind::Usenet => "usenet_upload",
        UploadKind::Torrent => "torrent_upload",
    }
}

pub(crate) fn pauser(origin: HoldOrigin) -> &'static str {
    match origin {
        HoldOrigin::Manual => "manual",
        HoldOrigin::Scheduled => "scheduled",
        HoldOrigin::SpeedTest => "speed_test",
        HoldOrigin::Wifi => "wifi",
    }
}

pub(crate) fn source(source: TorrentSource) -> &'static str {
    match source {
        TorrentSource::Magnet => "magnet",
        TorrentSource::Metainfo => "metainfo",
    }
}

pub(crate) fn version(version: TorrentVersion) -> &'static str {
    match version {
        TorrentVersion::V1 => "v1",
        TorrentVersion::V2 => "v2",
        TorrentVersion::Hybrid => "hybrid",
    }
}

pub(crate) fn tracker_status(status: TrackerStatus) -> &'static str {
    match status {
        TrackerStatus::NotContacted => "not_contacted",
        TrackerStatus::Working => "working",
        TrackerStatus::NotWorking => "not_working",
        TrackerStatus::TrackerError => "tracker_error",
        TrackerStatus::Unreachable => "unreachable",
        TrackerStatus::Disabled => "disabled",
        TrackerStatus::Unsupported => "unsupported",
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
        ("kind", |_, _| text("torrent")),
        ("name", |row, _| text(&row.view.name)),
        ("category", |row, _| {
            text(row.view.category.as_deref().unwrap_or_default())
        }),
        ("tags", |row, _| {
            texts(row.view.tags.iter().map(String::as_str))
        }),
        ("state", |row, _| text(torrent_state(row.view.state))),
        ("private", |row, _| Scalar::Bool(row.view.private)),
        ("size_bytes", |row, _| Scalar::Uint(row.view.total_bytes)),
        ("progress_percent", |row, _| percent(row.view.progress)),
        ("age_hours", |row, now_ms| {
            Scalar::Uint(hours_since(row.view.added_at_ms, now_ms))
        }),
    ],
    facts: [
        ("ratio", |row, _| known(Scalar::Float(row.view.ratio))),
        ("uploaded_bytes", |row, _| uint(row.view.uploaded_bytes)),
        ("downloaded_bytes", |row, _| uint(row.view.downloaded_bytes)),
        ("run_uploaded_bytes", |row, _| {
            uint(row.view.run_uploaded_bytes)
        }),
        ("run_downloaded_bytes", |row, _| {
            uint(row.view.run_downloaded_bytes)
        }),
        ("wasted_bytes", |row, _| uint(row.view.wasted_bytes)),
        ("have_bytes", |row, _| uint(row.view.have_bytes)),
        ("wanted_bytes", |row, _| match row.view.version {
            Some(_) => uint(row.view.wanted_bytes),
            None => NOT_READ,
        }),
        ("remaining_bytes", |row, _| match row.view.version {
            Some(_) => uint(
                row.view
                    .wanted_bytes
                    .saturating_sub(row.view.wanted_have_bytes),
            ),
            None => NOT_READ,
        }),
        ("upload_bps", |row, _| uint(row.view.upload_bps)),
        ("download_bps", |row, _| uint(row.view.download_bps)),
        ("upload_avg_bps", |row, _| uint(row.view.upload_avg_bps)),
        ("download_avg_bps", |row, _| uint(row.view.download_avg_bps)),
        ("eta_seconds", |row, _| {
            uint_or(row.view.eta_seconds, ABSENT)
        }),
        ("upload_limit", |row, _| {
            uint_or(row.view.upload_limit, ABSENT)
        }),
        ("download_limit", |row, _| {
            uint_or(row.view.download_limit, ABSENT)
        }),
        ("peers", |row, _| uint(row.view.peers.into())),
        ("peers_seeding", |row, _| uint(row.view.seeds.into())),
        ("peers_leeching", |row, _| uint(row.view.leechers.into())),
        ("max_peers", |row, _| uint(row.view.max_peers.into())),
        ("swarm_seeds", |row, _| {
            uint_or(row.view.swarm_seeds.map(u64::from), NO_ANSWER)
        }),
        ("swarm_leechers", |row, _| {
            uint_or(row.view.swarm_leechers.map(u64::from), NO_ANSWER)
        }),
        ("active_hours", |row, _| {
            uint(row.view.active_seconds / HOUR_SECONDS)
        }),
        ("seeding_hours", |row, _| {
            uint(row.view.seeding_seconds / HOUR_SECONDS)
        }),
        ("consecutive_seeding_hours", |row, _| {
            uint(row.view.consecutive_seeding_seconds / HOUR_SECONDS)
        }),
        ("idle_hours", |row, now_ms| {
            hours_since_or(row.view.last_activity_ms, now_ms, ABSENT)
        }),
        ("completed_hours", |row, now_ms| {
            hours_since_or(row.view.completed_at_ms, now_ms, ABSENT)
        }),
        ("last_seen_complete_hours", |row, now_ms| {
            hours_since_or(row.view.last_seen_complete_ms, now_ms, ABSENT)
        }),
        ("seeding_goal_met", |row, _| flag(row.view.seeding_goal_met)),
        ("forced", |row, _| flag(row.view.forced)),
        ("cross_seed", |row, _| flag(row.view.cross_seed.is_some())),
        ("source", |row, _| known(text(source(row.view.source)))),
        ("version", |row, _| {
            row.view
                .version
                .map_or(NOT_READ, |held| known(text(version(held))))
        }),
        ("infohash", |row, _| known(text(&row.view.infohash))),
        ("original_name", |row, _| {
            known(text(&row.view.original_name))
        }),
        ("comment", |row, _| {
            text_or(row.view.comment.as_deref(), unnamed(row))
        }),
        ("created_by", |row, _| {
            text_or(row.view.created_by.as_deref(), unnamed(row))
        }),
        ("tracker_hosts", |row, _| {
            known(tracker_hosts(&row.trackers.hosts))
        }),
        ("tracker_statuses", |row, _| {
            known(texts(row.trackers.statuses.iter().map(tracker_status)))
        }),
        ("tracker_rule", |row, _| {
            text_or(row.view.tracker_rule.as_deref(), ABSENT)
        }),
        ("queue_position", |row, _| {
            uint_or(row.view.queue_position.map(u64::from), ABSENT)
        }),
        ("paused_by", |row, _| {
            text_or(row.view.paused_by.map(pauser), ABSENT)
        }),
        ("storage_dir", |row, _| {
            text_or(row.view.storage_dir.as_deref(), ABSENT)
        }),
        ("disk_free_bytes", |_, _| NOT_READ),
        ("health", |_, _| ABSENT),
        ("failed_bytes", |_, _| ABSENT),
        ("total_files", |_, _| ABSENT),
        ("completed_files", |_, _| ABSENT),
        ("remaining_par_files", |_, _| ABSENT),
        ("has_password", |_, _| ABSENT),
        ("total_articles", |_, _| ABSENT),
        ("posted_articles", |_, _| ABSENT),
        ("accepted_articles", |_, _| ABSENT),
        ("failed_tries", |_, _| ABSENT),
        ("reposts", |_, _| ABSENT),
        ("profile", |_, _| ABSENT),
        ("error_code", |_, _| ABSENT),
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
            name: wanted.has_field("name"),
            category: wanted.has_field("category"),
            storage_dir: wanted.has_fact("storage_dir"),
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
        ("kind", |_, _| text("usenet")),
        ("name", |job, _| text(&job.name)),
        ("category", |job, _| text(&job.category)),
        ("tags", |job, _| texts(job.tags.iter().map(String::as_str))),
        ("state", |job, _| text(queue_state(&job.status))),
        ("private", |_, _| Scalar::Bool(false)),
        ("size_bytes", |job, _| Scalar::Uint(job.total_bytes)),
        ("progress_percent", |job, _| percent(job.progress)),
        ("age_hours", |job, now_ms| {
            Scalar::Uint(hours_since(job.created_at_ms, now_ms))
        }),
    ],
    facts: [
        ("ratio", |_, _| ABSENT),
        ("uploaded_bytes", |_, _| ABSENT),
        ("downloaded_bytes", |job, _| job.held(job.downloaded_bytes)),
        ("run_uploaded_bytes", |_, _| ABSENT),
        ("run_downloaded_bytes", |_, _| ABSENT),
        ("wasted_bytes", |_, _| ABSENT),
        ("have_bytes", |job, _| {
            job.held(job.wanted_bytes.saturating_sub(job.remaining_bytes))
        }),
        ("wanted_bytes", |job, _| job.outlined(job.wanted_bytes)),
        ("remaining_bytes", |job, _| job.held(job.remaining_bytes)),
        ("upload_bps", |_, _| ABSENT),
        // A download under way has no rate until it is measured.
        ("download_bps", |job, _| match &job.download {
            Some(phase) => uint_or(phase.rate_bps, NOT_READ),
            None => uint(0),
        }),
        ("upload_avg_bps", |_, _| ABSENT),
        ("download_avg_bps", |_, _| NOT_READ),
        ("eta_seconds", |job, _| match &job.download {
            Some(phase) => uint_or(
                phase.estimated_remaining_ms.map(|ms| ms.div_ceil(1000)),
                NOT_READ,
            ),
            None => ABSENT,
        }),
        ("upload_limit", |_, _| ABSENT),
        ("download_limit", |_, _| ABSENT),
        ("peers", |_, _| ABSENT),
        ("peers_seeding", |_, _| ABSENT),
        ("peers_leeching", |_, _| ABSENT),
        ("max_peers", |_, _| ABSENT),
        ("swarm_seeds", |_, _| ABSENT),
        ("swarm_leechers", |_, _| ABSENT),
        ("active_hours", |_, _| NOT_READ),
        ("seeding_hours", |_, _| ABSENT),
        ("consecutive_seeding_hours", |_, _| ABSENT),
        // Counted from the last byte of this run of the server alone.
        ("idle_hours", |job, now_ms| {
            hours_since_or(job.last_byte_at_ms, now_ms, NOT_READ)
        }),
        ("completed_hours", |job, _| completed(job)),
        ("last_seen_complete_hours", |_, _| ABSENT),
        ("seeding_goal_met", |_, _| ABSENT),
        ("forced", |_, _| ABSENT),
        ("cross_seed", |_, _| ABSENT),
        ("source", |_, _| ABSENT),
        ("version", |_, _| ABSENT),
        ("infohash", |_, _| ABSENT),
        ("original_name", |_, _| ABSENT),
        ("comment", |_, _| ABSENT),
        ("created_by", |_, _| ABSENT),
        ("tracker_hosts", |_, _| ABSENT),
        ("tracker_statuses", |_, _| ABSENT),
        ("tracker_rule", |_, _| ABSENT),
        ("queue_position", |_, _| ABSENT),
        ("paused_by", |job, _| {
            text_or(job.paused_by.map(pauser), ABSENT)
        }),
        ("storage_dir", |job, _| {
            text_or(job.storage_dir.as_deref(), ABSENT)
        }),
        ("disk_free_bytes", |_, _| NOT_READ),
        ("health", |job, _| job.held(job.health.into())),
        ("failed_bytes", |job, _| job.held(job.failed_bytes)),
        ("total_files", |job, _| job.outlined(job.total_files.into())),
        ("completed_files", |job, _| {
            job.held(job.completed_files.into())
        }),
        ("remaining_par_files", |job, _| {
            job.outlined(job.remaining_par_files.into())
        }),
        ("has_password", |job, _| flag(job.has_password)),
        ("total_articles", |_, _| ABSENT),
        ("posted_articles", |_, _| ABSENT),
        ("accepted_articles", |_, _| ABSENT),
        ("failed_tries", |_, _| ABSENT),
        ("reposts", |_, _| ABSENT),
        ("profile", |_, _| ABSENT),
        ("error_code", |_, _| ABSENT),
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
        ("kind", |job, _| text(upload_kind(job.outline().kind))),
        ("name", |job, _| text(&job.outline().name)),
        ("category", |_, _| text("")),
        ("tags", |job, _| {
            texts(job.row.tags.iter().map(String::as_str))
        }),
        ("state", |job, _| text(upload_state(job.status()))),
        ("private", |job, _| Scalar::Bool(job.outline().private)),
        ("size_bytes", |job, _| {
            Scalar::Uint(job.outline().total_bytes)
        }),
        ("progress_percent", |job, _| Scalar::Uint(job.progress())),
        ("age_hours", |job, now_ms| {
            Scalar::Uint(hours_since(job.outline().created_at, now_ms))
        }),
    ],
    facts: [
        ("ratio", |_, _| ABSENT),
        ("uploaded_bytes", |_, _| ABSENT),
        ("downloaded_bytes", |_, _| ABSENT),
        ("run_uploaded_bytes", |_, _| ABSENT),
        ("run_downloaded_bytes", |_, _| ABSENT),
        ("wasted_bytes", |_, _| ABSENT),
        ("have_bytes", |_, _| ABSENT),
        ("wanted_bytes", |_, _| ABSENT),
        ("remaining_bytes", |_, _| ABSENT),
        ("upload_bps", |_, _| ABSENT),
        ("download_bps", |_, _| ABSENT),
        ("upload_avg_bps", |_, _| ABSENT),
        ("download_avg_bps", |_, _| ABSENT),
        ("eta_seconds", |_, _| ABSENT),
        ("upload_limit", |_, _| ABSENT),
        ("download_limit", |_, _| ABSENT),
        ("peers", |_, _| ABSENT),
        ("peers_seeding", |_, _| ABSENT),
        ("peers_leeching", |_, _| ABSENT),
        ("max_peers", |_, _| ABSENT),
        ("swarm_seeds", |_, _| ABSENT),
        ("swarm_leechers", |_, _| ABSENT),
        ("active_hours", |job, _| {
            uint(job.counters().elapsed_ms / HOUR_MS)
        }),
        ("seeding_hours", |_, _| ABSENT),
        ("consecutive_seeding_hours", |_, _| ABSENT),
        ("idle_hours", |_, _| ABSENT),
        ("completed_hours", |job, now_ms| {
            hours_since_or(job.delivered_at(), now_ms, ABSENT)
        }),
        ("last_seen_complete_hours", |_, _| ABSENT),
        ("seeding_goal_met", |_, _| ABSENT),
        ("forced", |_, _| ABSENT),
        ("cross_seed", |_, _| ABSENT),
        ("source", |_, _| ABSENT),
        ("version", |_, _| ABSENT),
        ("infohash", |_, _| ABSENT),
        ("original_name", |_, _| ABSENT),
        ("comment", |_, _| ABSENT),
        ("created_by", |_, _| ABSENT),
        ("tracker_hosts", |_, _| ABSENT),
        ("tracker_statuses", |_, _| ABSENT),
        ("tracker_rule", |_, _| ABSENT),
        ("queue_position", |_, _| ABSENT),
        ("paused_by", |_, _| ABSENT),
        ("storage_dir", |job, _| known(text(&job.outline().base_dir))),
        ("disk_free_bytes", |_, _| ABSENT),
        ("health", |_, _| ABSENT),
        ("failed_bytes", |_, _| ABSENT),
        ("total_files", |_, _| ABSENT),
        ("completed_files", |_, _| ABSENT),
        ("remaining_par_files", |_, _| ABSENT),
        ("has_password", |job, _| flag(job.outline().has_password)),
        ("total_articles", |job, _| {
            job.articles(job.outline().total_articles)
        }),
        ("posted_articles", |job, _| {
            job.articles(job.counters().posted_articles)
        }),
        ("accepted_articles", |job, _| {
            job.articles(job.counters().accepted_articles)
        }),
        ("failed_tries", |job, _| {
            job.articles(job.counters().failed_tries)
        }),
        ("reposts", |job, _| job.articles(job.counters().reposts)),
        ("profile", |job, _| {
            text_or(job.outline().profile_name.as_deref(), ABSENT)
        }),
        ("error_code", |job, _| {
            text_or(
                job.outline().error_code.as_ref().map(|code| code.as_str()),
                ABSENT,
            )
        }),
    ],
};
