// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Support reports: an NZB or torrent analysis plus what Weaver did with the
// job.
//
// The analysis half is [`weaver_nzb::analysis`] or
// [`weaver_torrent::analysis`]. This half appends the job's outcome from
// state Weaver already keeps, under the same rule: nothing in a report
// names the job, a file, a path, a server host or a password. Every string
// is a constant from a fixed list or a generated token; a torrent's
// trackers appear by scheme and host only.

use crate::history::queries::HistoryQueries;
use crate::history::timeline::HistoryTimelineQueries;
use crate::jobs::JobsSupportFactsPersistenceQueries;
use crate::jobs::queries::JobsQueries;
#[cfg(test)]
mod tests;
mod torrent;

pub use torrent::TorrentJobSection;
use weaver_server_composition::support::human_bytes;
pub use weaver_server_composition::support::{ActiveReportGroup, ActiveReportJobs};

use std::fmt::Write as _;

use serde::Serialize;
use weaver_nzb::analysis::{NzbReport, analyze};
use weaver_server_disk::store::{Disk, Location};

use crate::history::JobEvent;
use crate::history::event_kind::{EventKind, StoredEventKind};
use crate::ingest::decode_persisted_nzb_bytes;
use crate::jobs::Protocol;
use crate::jobs::give_up_reason::GiveUpReason;
use crate::jobs::job_failure::JobFailureCode;
use crate::jobs::model::{
    ActiveStatus, DownloadState, HistoryStatus, PostState, RunState, TerminalDiscardKind,
};
use crate::jobs::server_attribution::{JobServerContribution, contributions_from_storage};
use crate::jobs::stored_word::StoredWord;
use crate::jobs::support_facts::JobSupportFacts;
use crate::persistence::Database;
use crate::persistence::sql_runtime::SqlEngine;
use crate::torrents::service::{TorrentService, TorrentSupport};
use crate::{JobHistoryRow, JobId, JobInfo, SchedulerHandle, StateError};

// A report in both forms: text to paste, JSON to attach.
#[derive(Debug, Clone)]
pub struct SupportReport {
    pub text: String,
    pub json: String,
}

#[derive(Debug, thiserror::Error)]
pub enum SupportReportError {
    #[error("job {0} not found")]
    NotFound(u64),
    #[error("the NZB for job {0} is no longer stored")]
    NzbUnavailable(u64),
    #[error("the NZB could not be read: {0}")]
    Parse(ReadFault),
    #[error("the torrent could not be read: {0}")]
    TorrentParse(ReadFault),
    #[error("the torrent for job {0} is no longer held")]
    TorrentUnavailable(u64),
    #[error(transparent)]
    State(#[from] StateError),
    #[error("support report task failed: {0}")]
    Task(ReportTaskFault),
}

// The reader's own error, kept as the source of the report's.
type ReadFault = Box<dyn std::error::Error + Send + Sync>;

// Why the task that makes a report gave none.
#[derive(Debug, thiserror::Error)]
pub enum ReportTaskFault {
    #[error(transparent)]
    Ended(#[from] tokio::task::JoinError),
    // The finished report did not read back.
    #[error(transparent)]
    Unreadable(#[from] weaver_json::JsonError),
}

// Why a report could not be made: the stable snake_case code a reader tells
// the failures apart by. The message is for people and can change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SupportReportCode {
    JobNotFound,
    NzbUnavailable,
    NzbUnreadable,
    TorrentUnreadable,
    TorrentUnavailable,
    StateReadFailed,
    ReportTaskFailed,
}

impl SupportReportError {
    pub const fn code(&self) -> SupportReportCode {
        match self {
            Self::NotFound(_) => SupportReportCode::JobNotFound,
            Self::NzbUnavailable(_) => SupportReportCode::NzbUnavailable,
            Self::Parse(_) => SupportReportCode::NzbUnreadable,
            Self::TorrentParse(_) => SupportReportCode::TorrentUnreadable,
            Self::TorrentUnavailable(_) => SupportReportCode::TorrentUnavailable,
            Self::State(_) => SupportReportCode::StateReadFailed,
            Self::Task(_) => SupportReportCode::ReportTaskFailed,
        }
    }
}

// Where the report was made. Every field is a fixed name.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct ReportEnvironment {
    pub weaver_version: &'static str,
    pub datastore: SqlEngine,
    pub os: &'static str,
    pub arch: &'static str,
    pub hardware_profile: Option<&'static str>,
}

impl ReportEnvironment {
    pub fn current(db: &Database, handle: &SchedulerHandle) -> Self {
        Self {
            weaver_version: env!("CARGO_PKG_VERSION"),
            datastore: db.engine(),
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            hardware_profile: handle
                .hardware_profile_in_force()
                .map(|profile| profile.active.as_str()),
        }
    }
}

// Analyze NZB bytes that nobody submitted: the standalone analyzer.
pub fn analyze_nzb_bytes(
    xml: &[u8],
    environment: &ReportEnvironment,
    now_epoch_secs: u64,
) -> Result<SupportReport, SupportReportError> {
    let nzb = analyze_xml(xml, environment, now_epoch_secs)?;
    Ok(render(&nzb, None, environment))
}

// Analyze a .torrent file that nobody submitted.
pub fn analyze_torrent_bytes(
    bytes: &[u8],
    environment: &ReportEnvironment,
    now_epoch_secs: u64,
) -> Result<SupportReport, SupportReportError> {
    analyze_torrent_bytes_with_service(bytes, environment, now_epoch_secs, None)
}

pub fn analyze_torrent_bytes_with_service(
    bytes: &[u8],
    environment: &ReportEnvironment,
    now_epoch_secs: u64,
    service: Option<&TorrentService>,
) -> Result<SupportReport, SupportReportError> {
    let report = weaver_torrent::analysis::analyze_metainfo(bytes, now_epoch_secs)
        .map_err(torrent::analysis_error)?
        .with_weaver_version(environment.weaver_version);
    let enabled = service.is_some_and(|s| s.analysis_webrtc(&report));
    let report = report.with_webrtc(enabled);
    Ok(torrent::render(&report, None, environment))
}

// Analyze a magnet link that nobody submitted: what it carries.
pub fn analyze_magnet(
    link: &str,
    environment: &ReportEnvironment,
    now_epoch_secs: u64,
) -> Result<SupportReport, SupportReportError> {
    analyze_magnet_with_service(link, environment, now_epoch_secs, None)
}

pub fn analyze_magnet_with_service(
    link: &str,
    environment: &ReportEnvironment,
    now_epoch_secs: u64,
    service: Option<&TorrentService>,
) -> Result<SupportReport, SupportReportError> {
    let report = weaver_torrent::analysis::analyze_magnet_link(link, now_epoch_secs)
        .map_err(torrent::analysis_error)?
        .with_weaver_version(environment.weaver_version);
    let enabled = service.is_some_and(|s| s.analysis_webrtc(&report));
    let report = report.with_webrtc(enabled);
    Ok(torrent::render(&report, None, environment))
}

// The support report for one job, live or finished. A torrent's held state
// is read from `torrents` when the service runs.
pub async fn job_support_report(
    db: &Database,
    handle: &SchedulerHandle,
    torrents: Option<&TorrentService>,
    job_id: u64,
) -> Result<SupportReport, SupportReportError> {
    let environment = ReportEnvironment::current(db, handle);
    let live = handle.get_job(JobId(job_id)).ok();
    let held = match torrents {
        Some(torrents) => torrents.support(JobId(job_id)).await,
        None => None,
    };
    let db = db.clone();
    tokio::task::spawn_blocking(move || {
        build_job_support_report(&db, live, held, job_id, &environment, now_epoch_secs())
    })
    .await
    .map_err(|error| SupportReportError::Task(error.into()))?
}

// The blocking body of [`job_support_report`], with every input explicit.
// The job's kind is decided here, once, from where the job is: the torrent
// service holds it, the queue lists it, or history keeps it.
pub fn build_job_support_report(
    db: &Database,
    live: Option<JobInfo>,
    held: Option<TorrentSupport>,
    job_id: u64,
    environment: &ReportEnvironment,
    now_epoch_secs: u64,
) -> Result<SupportReport, SupportReportError> {
    let protocol = match (&held, &live) {
        (Some(_), _) => Protocol::Torrent,
        (None, Some(info)) => info.protocol,
        (None, None) => {
            db.get_job_history(job_id)?
                .ok_or(SupportReportError::NotFound(job_id))?
                .protocol
        }
    };
    match protocol {
        Protocol::Nzb => build_nzb_job_report(db, live, job_id, environment, now_epoch_secs),
        Protocol::Torrent => {
            torrent::build_job_report(db, live, held, job_id, environment, now_epoch_secs)
        }
    }
}

fn build_nzb_job_report(
    db: &Database,
    live: Option<JobInfo>,
    job_id: u64,
    environment: &ReportEnvironment,
    now_epoch_secs: u64,
) -> Result<SupportReport, SupportReportError> {
    // The scheduler also answers for finished jobs it still caches, whose
    // NZB has moved to history; only an active row makes the job live here.
    let active = match &live {
        Some(_) => db.load_active_job_persisted_nzb(JobId(job_id))?,
        None => None,
    };
    let (job, stored) = match (live, active) {
        (Some(info), Some(stored)) => (JobSection::from_live(&info), Some(stored)),
        (live, _) => match db.get_job_history(job_id)? {
            Some(row) => {
                let stored = db.load_history_job_persisted_nzb(job_id)?;
                (JobSection::from_history(&row), stored)
            }
            None => match live {
                Some(info) => (JobSection::from_live(&info), None),
                None => return Err(SupportReportError::NotFound(job_id)),
            },
        },
    };
    let mut job = job;
    job.apply_event_kind_counts(&db.get_job_event_kind_counts(job_id)?);
    job.apply_support_facts(&db.load_job_support_facts(JobId(job_id))?, now_epoch_secs);

    let (path, compressed) = stored.ok_or(SupportReportError::NzbUnavailable(job_id))?;
    let raw = match compressed {
        Some(bytes) => bytes,
        None => Disk::local()
            .read_blocking(&Location::local(&path))
            .map_err(|_| SupportReportError::NzbUnavailable(job_id))?,
    };
    let xml = decode_persisted_nzb_bytes(&raw)
        .map_err(|error| SupportReportError::Parse(error.into()))?;
    let nzb = analyze_xml(&xml, environment, now_epoch_secs)?;
    Ok(render(&nzb, Some(&job), environment))
}

fn analyze_xml(
    xml: &[u8],
    environment: &ReportEnvironment,
    now_epoch_secs: u64,
) -> Result<NzbReport, SupportReportError> {
    let (nzb, diagnostics) = weaver_nzb::parse_nzb_with_diagnostics(xml)
        .map_err(|error| SupportReportError::Parse(error.into()))?;
    Ok(analyze(&nzb, &diagnostics, now_epoch_secs).with_weaver_version(environment.weaver_version))
}

// The wall clock, for callers that analyze "as of now".
pub fn now_epoch_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

#[derive(Serialize)]
struct CombinedReport<'a> {
    nzb: &'a NzbReport,
    job: Option<&'a JobSection>,
    environment: &'a ReportEnvironment,
}

fn render(
    nzb: &NzbReport,
    job: Option<&JobSection>,
    environment: &ReportEnvironment,
) -> SupportReport {
    let combined = CombinedReport {
        nzb,
        job,
        environment,
    };
    let json = weaver_json::to_string_pretty(&combined).expect("report types always serialize");
    let mut text = nzb.to_text();
    if let Some(job) = job {
        job.render(&mut text);
    }
    write_environment(&mut text, environment);
    SupportReport { text, json }
}

fn write_environment(text: &mut String, environment: &ReportEnvironment) {
    let _ = writeln!(
        text,
        "env weaver {}  db {}  os {}/{}  profile {}",
        environment.weaver_version,
        environment.datastore,
        environment.os,
        environment.arch,
        environment.hardware_profile.unwrap_or("-"),
    );
}

// Where the job stands now, from the queue or from history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobSource {
    Queue,
    History,
}

// A failure reduced to the class a report gives. Its message is left out: it
// can name files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureVerdict {
    Cancelled,
    Password,
    Repair,
    Extraction,
    Disk,
    Script,
    Checksum,
    MissingArticles,
    Duplicate,
    // A stored secret does not open with this instance's key.
    Secret,
    // A torrent's causes: what it is made of never came or is no torrent,
    // its trackers cannot be relied on, or its route or session would not
    // carry it.
    Metadata,
    Tracker,
    Route,
    Session,
    Other,
}

impl FailureVerdict {
    pub const fn of(cause: JobFailureCode) -> Self {
        match cause {
            JobFailureCode::OperatorCancelled | JobFailureCode::Cancelled => Self::Cancelled,
            JobFailureCode::RemovedAsDuplicate | JobFailureCode::TorrentConflict => Self::Duplicate,
            JobFailureCode::SecretUnreadable => Self::Secret,
            JobFailureCode::TorrentMetadataMissing | JobFailureCode::TorrentInvalid => {
                Self::Metadata
            }
            JobFailureCode::TorrentTrackerFailed => Self::Tracker,
            JobFailureCode::TorrentNoRoute => Self::Route,
            JobFailureCode::TorrentSessionFailed => Self::Session,
            JobFailureCode::PasswordRequired => Self::Password,
            JobFailureCode::RepairFailed => Self::Repair,
            JobFailureCode::ArchiveUnreadable
            | JobFailureCode::ExtractionLimit
            | JobFailureCode::ExtractionDeadline
            | JobFailureCode::MemoryLimit => Self::Extraction,
            JobFailureCode::DiskFull
            | JobFailureCode::DiskError
            | JobFailureCode::MoveFailed
            | JobFailureCode::NameRefused
            | JobFailureCode::TorrentFolderUnusable => Self::Disk,
            JobFailureCode::ScriptMarkedBad | JobFailureCode::ScriptsFailed => Self::Script,
            JobFailureCode::CorruptArticles => Self::Checksum,
            JobFailureCode::MissingArticles | JobFailureCode::ServersUnavailable => {
                Self::MissingArticles
            }
            JobFailureCode::Shutdown
            | JobFailureCode::FilesDamaged
            | JobFailureCode::OutOfMemory
            | JobFailureCode::UnwantedContent
            | JobFailureCode::UnsafeDelivery
            | JobFailureCode::ShareSendFailed
            | JobFailureCode::NzbUnreadable
            | JobFailureCode::StoreUnavailable
            | JobFailureCode::Internal
            | JobFailureCode::TorrentFailed
            | JobFailureCode::Unrecorded
            | JobFailureCode::Unclassified => Self::Other,
        }
    }

    // The cause a history row keeps. A cancelled row is one whatever it says,
    // and a failed one that kept no cause failed all the same.
    fn of_history(row: &JobHistoryRow) -> Option<Self> {
        match row.status {
            HistoryStatus::Cancelled => Some(Self::Cancelled),
            HistoryStatus::Failed => Some(row.failure_code().map_or(Self::Other, Self::of)),
            HistoryStatus::Complete | HistoryStatus::Partial => row.failure_code().map(Self::of),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cancelled => "cancelled",
            Self::Password => "password",
            Self::Repair => "repair",
            Self::Extraction => "extraction",
            Self::Disk => "disk",
            Self::Script => "script",
            Self::Checksum => "checksum",
            Self::MissingArticles => "missing_articles",
            Self::Duplicate => "duplicate",
            Self::Secret => "secret",
            Self::Metadata => "metadata",
            Self::Tracker => "tracker",
            Self::Route => "route",
            Self::Session => "session",
            Self::Other => "other",
        }
    }
}

// A server's stand-in: `s3` is configured server id 3, never its host.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerToken(u32);

impl std::fmt::Display for ServerToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "s{}", self.0)
    }
}

impl Serialize for ServerToken {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ProviderOutcome {
    pub server: ServerToken,
    pub articles: u32,
    pub wire_bytes: u64,
}

// The first of the job's archives that was given up on.
//
// `reason` is its stable label. A stored label that is not made
// of lowercase letters, digits and underscores is read back as `unknown`, so
// the row cannot carry text into the report.
#[derive(Debug, Clone, Serialize)]
pub struct DemotionOutcome {
    pub reason: StoredWord<GiveUpReason>,
    pub stage: ReportedStatus,
    pub at_epoch_secs: u64,
    pub age_secs: u64,
    pub sets: u32,
}

// A gap's position: the NZB report's file token and the segment's place in
// that file's segment list, counted from 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GapToken {
    file: u32,
    segment: u32,
}

impl std::fmt::Display for GapToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "f{:02}#{}", self.file, self.segment)
    }
}

impl Serialize for GapToken {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ServerGapOutcome {
    pub server: ServerToken,
    pub refused: u32,
}

// The job's articles that never arrived.
#[derive(Debug, Clone, Serialize)]
pub struct GapOutcome {
    // Articles no server had.
    pub missing: u32,
    // Segments whose retries or decodes ran out.
    pub failed: u32,
    // Per server, how many of those it was asked for and refused.
    pub servers: Vec<ServerGapOutcome>,
    // The first gaps booked, in position order.
    pub sample: Vec<GapToken>,
}

impl DemotionOutcome {
    fn of(facts: &JobSupportFacts, now_epoch_secs: u64) -> Option<Self> {
        let demotion = facts.demotion.as_ref()?;
        Some(Self {
            reason: demotion.reason.clone(),
            stage: demotion
                .stage
                .known()
                .filter(|stage| *stage != ActiveStatus::Cancelled)
                .map_or(ReportedStatus::Other, ReportedStatus::Active),
            at_epoch_secs: demotion.at_epoch_secs,
            age_secs: now_epoch_secs.saturating_sub(demotion.at_epoch_secs),
            sets: demotion.sets,
        })
    }
}

impl GapOutcome {
    fn of(facts: &JobSupportFacts) -> Option<Self> {
        let gaps = &facts.gaps;
        if gaps.is_empty() {
            return None;
        }
        let mut servers: Vec<ServerGapOutcome> = gaps
            .servers
            .iter()
            .map(|entry| ServerGapOutcome {
                server: ServerToken(entry.0),
                refused: entry.1,
            })
            .collect();
        servers.sort_by_key(|server| std::cmp::Reverse(server.refused));
        Some(Self {
            missing: gaps.missing,
            failed: gaps.failed,
            servers,
            sample: gaps
                .sorted_sample()
                .into_iter()
                .map(|position| GapToken {
                    file: position.0.saturating_add(1),
                    segment: position.1.saturating_add(1),
                })
                .collect(),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StageOutcome {
    NotRun,
    Started,
    Complete,
    Failed,
}

impl StageOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotRun => "not run",
            Self::Started => "started",
            Self::Complete => "complete",
            Self::Failed => "failed",
        }
    }
}

// How the output directory is written, never what it says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PathKind {
    None,
    Absolute,
    WindowsDrive,
    Unc,
    Relative,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct OutputShape {
    pub kind: PathKind,
    pub components: u32,
}

impl OutputShape {
    fn of(path: Option<&str>) -> Self {
        let Some(path) = path.map(str::trim).filter(|path| !path.is_empty()) else {
            return Self {
                kind: PathKind::None,
                components: 0,
            };
        };
        let bytes = path.as_bytes();
        let kind = if path.starts_with("\\\\") || path.starts_with("//") {
            PathKind::Unc
        } else if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            PathKind::WindowsDrive
        } else if path.starts_with('/') {
            PathKind::Absolute
        } else {
            PathKind::Relative
        };
        let components = path
            .split(['/', '\\'])
            .filter(|part| !part.is_empty())
            .count();
        Self {
            kind,
            components: u32::try_from(components).unwrap_or(u32::MAX),
        }
    }

    fn as_text(self) -> String {
        let kind = match self.kind {
            PathKind::None => return "none".to_string(),
            PathKind::Absolute => "absolute",
            PathKind::WindowsDrive => "drive",
            PathKind::Unc => "unc",
            PathKind::Relative => "relative",
        };
        format!("{kind}, {} parts", self.components)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct DiscardCount {
    pub kind: TerminalDiscardKind,
    pub files: u32,
    pub bytes: u64,
}

// What the job did, from state Weaver already keeps.
#[derive(Debug, Clone, Serialize)]
pub struct JobSection {
    pub source: JobSource,
    pub status: ReportedStatus,
    #[serde(serialize_with = "download_state_word")]
    pub download_state: Option<DownloadState>,
    #[serde(serialize_with = "post_state_word")]
    pub post_state: Option<PostState>,
    #[serde(serialize_with = "run_state_word")]
    pub run_state: Option<RunState>,
    pub failure: Option<FailureVerdict>,
    // 0-1000.
    pub health: u32,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    pub failed_bytes: u64,
    pub optional_recovery_bytes: u64,
    pub optional_recovery_downloaded_bytes: u64,
    pub total_files: Option<u32>,
    pub completed_files: Option<u32>,
    pub remaining_par_files: Option<u32>,
    pub discards: Vec<DiscardCount>,
    pub providers: Vec<ProviderOutcome>,
    pub demotion: Option<DemotionOutcome>,
    pub gaps: Option<GapOutcome>,
    pub verification_runs: u32,
    pub repair: StageOutcome,
    pub extraction: StageOutcome,
    pub extraction_member_failures: u32,
    pub files_reported_missing: u32,
    pub output: OutputShape,
    pub category_set: bool,
    pub password_supplied: bool,
    pub run_secs: Option<u64>,
}

// What a report says for a status it does not name.
const OTHER_STATUS: &str = "other";

// A job's status as a report says it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportedStatus {
    Active(ActiveStatus),
    History(HistoryStatus),
    Other,
}

impl ReportedStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active(status) => status.as_str(),
            Self::History(status) => status.as_str(),
            Self::Other => OTHER_STATUS,
        }
    }
}

impl Serialize for ReportedStatus {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

fn download_state_word<S: serde::Serializer>(
    state: &Option<DownloadState>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    state.map(DownloadState::as_str).serialize(serializer)
}

fn post_state_word<S: serde::Serializer>(
    state: &Option<PostState>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    state.map(PostState::as_str).serialize(serializer)
}

fn run_state_word<S: serde::Serializer>(
    state: &Option<RunState>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    state.map(RunState::as_str).serialize(serializer)
}

fn providers(contributions: &[JobServerContribution]) -> Vec<ProviderOutcome> {
    let mut providers: Vec<ProviderOutcome> = contributions
        .iter()
        .map(|contribution| ProviderOutcome {
            server: ServerToken(contribution.server_id),
            articles: contribution.articles,
            wire_bytes: contribution.wire_bytes,
        })
        .collect();
    providers.sort_by_key(|provider| std::cmp::Reverse(provider.articles));
    providers
}

impl JobSection {
    fn empty(source: JobSource, status: ReportedStatus) -> Self {
        Self {
            source,
            status,
            download_state: None,
            post_state: None,
            run_state: None,
            failure: None,
            health: 0,
            total_bytes: 0,
            downloaded_bytes: 0,
            failed_bytes: 0,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            total_files: None,
            completed_files: None,
            remaining_par_files: None,
            discards: Vec::new(),
            providers: Vec::new(),
            demotion: None,
            gaps: None,
            verification_runs: 0,
            repair: StageOutcome::NotRun,
            extraction: StageOutcome::NotRun,
            extraction_member_failures: 0,
            files_reported_missing: 0,
            output: OutputShape::of(None),
            category_set: false,
            password_supplied: false,
            run_secs: None,
        }
    }

    pub fn from_live(info: &JobInfo) -> Self {
        let mut section = Self::empty(
            JobSource::Queue,
            ReportedStatus::Active(info.status.active()),
        );
        section.download_state = Some(info.download_state);
        section.post_state = Some(info.post_state);
        section.run_state = Some(info.run_state);
        section.failure = info.failure_cause.map(FailureVerdict::of);
        section.health = info.health;
        section.total_bytes = info.total_bytes;
        section.downloaded_bytes = info.downloaded_bytes;
        section.failed_bytes = info.failed_bytes;
        section.optional_recovery_bytes = info.optional_recovery_bytes;
        section.optional_recovery_downloaded_bytes = info.optional_recovery_downloaded_bytes;
        section.total_files = Some(info.total_files);
        section.completed_files = Some(info.completed_files);
        section.remaining_par_files = Some(info.remaining_par_files);
        for discard in &info.terminal_discards {
            let kind: TerminalDiscardKind = discard.kind;
            match section.discards.iter_mut().find(|count| count.kind == kind) {
                Some(count) => {
                    count.files += 1;
                    count.bytes += discard.bytes;
                }
                None => section.discards.push(DiscardCount {
                    kind,
                    files: 1,
                    bytes: discard.bytes,
                }),
            }
        }
        section.providers = providers(&info.server_attribution);
        section.output = OutputShape::of(info.output_dir.as_deref());
        section.category_set = info.category.as_deref().is_some_and(|c| !c.is_empty());
        section.password_supplied = info.password.as_deref().is_some_and(|p| !p.is_empty());
        section
    }

    pub fn from_history(row: &JobHistoryRow) -> Self {
        let mut section = Self::empty(JobSource::History, ReportedStatus::History(row.status));
        section.failure = FailureVerdict::of_history(row);
        section.health = row.health;
        section.total_bytes = row.total_bytes;
        section.downloaded_bytes = row.downloaded_bytes;
        section.failed_bytes = row.failed_bytes;
        section.optional_recovery_bytes = row.optional_recovery_bytes;
        section.optional_recovery_downloaded_bytes = row.optional_recovery_downloaded_bytes;
        section.providers = providers(&contributions_from_storage(
            row.server_attribution.as_deref(),
        ));
        section.output = OutputShape::of(row.output_dir.as_deref());
        section.category_set = row.category.as_deref().is_some_and(|c| !c.is_empty());
        section.run_secs = (row.completed_at >= row.created_at && row.created_at > 0)
            .then(|| u64::try_from(row.completed_at - row.created_at).unwrap_or(0));
        section
    }

    // Fold the job's recorded events into stage outcomes. Only the event
    // kinds are read; their messages can name files.
    pub fn apply_events(&mut self, events: &[JobEvent]) {
        for event in events {
            if let Some(kind) = event.kind.known() {
                self.apply_event_kind(kind, 1);
            }
        }
    }

    // The same as applying the events counted, given each kind's count in
    // the order of each kind's newest event: every outcome a stage takes is
    // its newest event's, and the rest are counts.
    pub fn apply_event_kind_counts(&mut self, counts: &[(StoredEventKind, u64, u64)]) {
        for (kind, count, _) in counts {
            if let Some(kind) = kind.known() {
                self.apply_event_kind(kind, *count);
            }
        }
    }

    fn apply_event_kind(&mut self, kind: EventKind, count: u64) {
        let count = u32::try_from(count).unwrap_or(u32::MAX);
        match kind {
            EventKind::JobVerificationComplete => {
                self.verification_runs = self.verification_runs.saturating_add(count);
            }
            EventKind::RepairStarted => self.repair = advance(self.repair, StageOutcome::Started),
            EventKind::RepairComplete => self.repair = advance(self.repair, StageOutcome::Complete),
            EventKind::RepairFailed => self.repair = advance(self.repair, StageOutcome::Failed),
            EventKind::ExtractionReady | EventKind::ExtractionMemberStarted => {
                self.extraction = advance(self.extraction, StageOutcome::Started);
            }
            EventKind::ExtractionComplete => {
                self.extraction = advance(self.extraction, StageOutcome::Complete);
            }
            EventKind::ExtractionFailed => {
                self.extraction = advance(self.extraction, StageOutcome::Failed);
            }
            EventKind::ExtractionMemberFailed => {
                self.extraction_member_failures =
                    self.extraction_member_failures.saturating_add(count);
            }
            EventKind::FileMissing => {
                self.files_reported_missing = self.files_reported_missing.saturating_add(count);
            }
            EventKind::JobCreated
            | EventKind::JobPaused
            | EventKind::JobResumed
            | EventKind::JobCancelled
            | EventKind::JobCompleted
            | EventKind::JobFailed
            | EventKind::DownloadStarted
            | EventKind::DownloadFinished
            | EventKind::DownloadPipelineDrained
            | EventKind::ServerAttempt
            | EventKind::ArticleDownloaded
            | EventKind::ArticleNotFound
            | EventKind::SegmentDecoded
            | EventKind::SegmentCommitted
            | EventKind::FileComplete
            | EventKind::VerificationStarted
            | EventKind::VerificationComplete
            | EventKind::JobVerificationStarted
            | EventKind::ExtractionMemberWaitingStarted
            | EventKind::ExtractionMemberWaitingFinished
            | EventKind::ExtractionMemberAppendStarted
            | EventKind::ExtractionMemberAppendFinished
            | EventKind::ExtractionMemberFinished
            | EventKind::ExtractionProgress
            | EventKind::ArchiveDemoted
            | EventKind::RecoverySetUnused
            | EventKind::SfvMismatch
            | EventKind::StagedDeliveryLeft
            | EventKind::MoveToCompleteStarted
            | EventKind::MoveToCompleteFinished
            | EventKind::MoveToCompleteFailed
            | EventKind::SegmentRetryScheduled
            | EventKind::SegmentFailedPermanent
            | EventKind::GlobalPaused
            | EventKind::GlobalResumed
            | EventKind::PhaseProgressUpdated
            | EventKind::PostProcessingScript
            | EventKind::ScriptError
            | EventKind::ScriptWarning
            | EventKind::ScriptOutput
            | EventKind::ScriptDetail
            | EventKind::ScriptDebug => {}
        }
    }

    // The job's stored demotion and article-gap summary.
    pub fn apply_support_facts(&mut self, facts: &JobSupportFacts, now_epoch_secs: u64) {
        self.demotion = DemotionOutcome::of(facts, now_epoch_secs);
        self.gaps = GapOutcome::of(facts);
    }

    fn render(&self, text: &mut String) {
        let source = match self.source {
            JobSource::Queue => "queue",
            JobSource::History => "history",
        };
        let _ = writeln!(text, "job ({source})");
        let mut status = format!("  status {}", self.status.as_str());
        if let Some(failure) = self.failure {
            let _ = write!(status, "  verdict {}", failure.as_str());
        }
        let _ = write!(
            status,
            "  health {}.{}%",
            self.health / 10,
            self.health % 10
        );
        if let Some(secs) = self.run_secs {
            let _ = write!(status, "  ran {secs}s");
        }
        let _ = writeln!(text, "{status}");
        if let (Some(download), Some(post), Some(run)) =
            (self.download_state, self.post_state, self.run_state)
        {
            let _ = writeln!(
                text,
                "  states download {}  post {}  run {}",
                download.as_str(),
                post.as_str(),
                run.as_str()
            );
        }
        let _ = writeln!(
            text,
            "  bytes {} of {}  failed {}  recovery {} of {}",
            human_bytes(self.downloaded_bytes),
            human_bytes(self.total_bytes),
            human_bytes(self.failed_bytes),
            human_bytes(self.optional_recovery_downloaded_bytes),
            human_bytes(self.optional_recovery_bytes),
        );
        if let (Some(total), Some(done), Some(par_left)) = (
            self.total_files,
            self.completed_files,
            self.remaining_par_files,
        ) {
            let mut files = format!("  files {done}/{total} done  par left {par_left}");
            for discard in &self.discards {
                let _ = write!(
                    files,
                    "  discard {} x{} {}",
                    discard.kind.as_str(),
                    discard.files,
                    human_bytes(discard.bytes)
                );
            }
            let _ = writeln!(text, "{}", clip(&files));
        }
        if self.providers.is_empty() {
            let _ = writeln!(text, "  servers: none attributed");
        } else {
            let mut servers = String::from("  servers");
            for provider in self.providers.iter().take(MAX_SERVERS) {
                let _ = write!(
                    servers,
                    "  {} {} art {}",
                    provider.server,
                    provider.articles,
                    human_bytes(provider.wire_bytes)
                );
            }
            if self.providers.len() > MAX_SERVERS {
                let _ = write!(servers, "  +{}", self.providers.len() - MAX_SERVERS);
            }
            let _ = writeln!(text, "{}", clip(&servers));
        }
        if let Some(demotion) = &self.demotion {
            let _ = writeln!(
                text,
                "{}",
                clip(&format!(
                    "  demoted {}  in {}  sets {}  {} ago",
                    demotion.reason.as_str(),
                    demotion.stage.as_str(),
                    demotion.sets,
                    human_age(demotion.age_secs)
                ))
            );
        }
        if let Some(gaps) = &self.gaps {
            let mut line = format!("  gaps missing {}  failed {}", gaps.missing, gaps.failed);
            if !gaps.servers.is_empty() {
                line.push_str("  refused");
                for server in gaps.servers.iter().take(MAX_SERVERS) {
                    let _ = write!(line, " {} {}", server.server, server.refused);
                }
                if gaps.servers.len() > MAX_SERVERS {
                    let _ = write!(line, " +{}", gaps.servers.len() - MAX_SERVERS);
                }
            }
            let _ = writeln!(text, "{}", clip(&line));
            if !gaps.sample.is_empty() {
                // Wrapped rather than clipped: the sample is the part a
                // reader looks at to see where the gaps cluster.
                let mut words: Vec<String> = gaps.sample.iter().map(ToString::to_string).collect();
                let total = u64::from(gaps.missing) + u64::from(gaps.failed);
                if total > gaps.sample.len() as u64 {
                    words.push(format!("(first {} of {total})", gaps.sample.len()));
                }
                let mut line = String::from("  gap at");
                for word in words {
                    if line.len() + 1 + word.len() > MAX_COLUMNS {
                        let _ = writeln!(text, "{line}");
                        line = String::from("        ");
                    }
                    line.push(' ');
                    line.push_str(&word);
                }
                let _ = writeln!(text, "{line}");
            }
        }
        let _ = writeln!(
            text,
            "  verify {}  repair {}  extract {}  member fails {}  missing {}",
            self.verification_runs,
            self.repair.as_str(),
            self.extraction.as_str(),
            self.extraction_member_failures,
            self.files_reported_missing,
        );
        let _ = writeln!(
            text,
            "  output {}  category {}  password {}",
            self.output.as_text(),
            yes_no(self.category_set),
            yes_no(self.password_supplied),
        );
    }
}

// A failure or completion is final for the run it ends; a later start
// begins a new run.
fn advance(current: StageOutcome, next: StageOutcome) -> StageOutcome {
    match (current, next) {
        (_, StageOutcome::Started) => StageOutcome::Started,
        (_, outcome) => outcome,
    }
}

const MAX_SERVERS: usize = 3;
const MAX_COLUMNS: usize = 80;

fn clip(line: &str) -> String {
    if line.len() > MAX_COLUMNS {
        format!("{}...", &line[..MAX_COLUMNS - 3])
    } else {
        line.to_string()
    }
}

fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

fn human_age(secs: u64) -> String {
    match secs {
        0..60 => format!("{secs}s"),
        60..3_600 => format!("{}m", secs / 60),
        3_600..86_400 => format!("{}h", secs / 3_600),
        _ => format!("{}d", secs / 86_400),
    }
}
