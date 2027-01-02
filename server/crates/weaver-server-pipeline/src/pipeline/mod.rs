// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::job_failure::JobFailure;
use crate::jobs::persistence::JobsPersistenceQueries;
use crate::jobs::queries::JobsQueries;
use crate::settings::archive_passwords::SettingsArchivePasswordsInternalQueries;
use weaver_server_disk::store::Location;
pub mod activation;
pub mod adoption;
pub(crate) use activation::read_stored_spec_and_passwords;
pub use completion::finalize::RuntimeRow;
use completion::finalize::fault::{
    MoveFault, MoveNoRoom, MoveNotRecorded, NameRefused, SourceUnread, UnsafeDelivery,
};
pub(crate) use completion::finalize::{ActiveRuntimeValues, RestoredPostProcessing};
pub mod archive;
mod capacity;
pub mod completion;
pub use completion::finalize::claim_complete_destination_path;
mod db_reply;
mod decode;
pub use decode::hashing::{ArticleHashes, FileHashers, HashingSnapshot, hash_decoded};
pub mod diagnostics;
pub mod disk_vote;
pub mod download;
pub mod extraction;
pub mod full_disk;
pub mod graph;
pub mod health;
pub mod held;
mod infrastructure_retry;
mod next_up;
mod nzb_admission;
pub mod orchestrator;
pub(crate) mod post_health;
mod progress;
pub mod queue;
mod queue_window;
pub(crate) use queue_window::waits_its_turn;
mod scan_inputs;
mod server_attribution;
pub mod share_send;
mod support_facts;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
// What the unit tests compiled apart in tests/pipeline_units.rs reach in the
// private pipeline modules.
#[cfg(feature = "pipeline-test-fixtures")]
#[doc(hidden)]
pub mod units {
    pub mod post_health {
        pub use super::super::post_health::*;
    }
    pub mod layout {
        pub use super::super::decode::units::layout::*;
    }
    pub mod finalize {
        pub use super::super::completion::finalize::*;
    }
    pub mod deobfuscate {
        pub use super::super::completion::finalize::deobfuscate::*;
    }
    pub mod extraction_error {
        pub use super::super::extraction::error::*;
    }
    pub mod adapters {
        pub use super::super::extraction::error::units::adapters::*;
    }
    pub mod given_up {
        pub use super::super::post_health::units::given_up::*;
    }
    pub mod held {
        pub use super::super::held::*;
    }
    pub mod check {
        pub use super::super::completion::finalize::check::*;
    }
    pub mod order {
        pub use super::super::queue::order::*;
    }
    pub mod decode {
        pub use super::super::decode::units::decode::*;
    }
    pub mod control {
        pub use super::super::orchestrator::units::control::*;
    }
}

pub(crate) use orchestrator::is_terminal_status;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;

use crate::pipeline::download::HeldDownloadRefill;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::{broadcast, mpsc, oneshot};
use tracing::{debug, error, info, warn};

#[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
use crate::RestoreJobRequest;
use crate::jobs::{ArchivePasswordCandidate, ArchivePasswordSource};
use crate::jobs::{JobPhase, PhaseCounters};
use crate::{
    DownloadPressureReason, DownloadPressureState, DownloadQueue, DownloadWork, JobInfo, JobSpec,
    JobState, JobStatus, NntpRuntimeActivation, PipelineMetrics, RuntimeTuner, SharedPipelineState,
    TokenBucket,
};
#[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
use par2_rs::checksum;
use weaver_nntp::NntpClient;
pub use weaver_server_base::events::model::PipelineEvent;
use weaver_server_base::jobs::ids::{JobId, NzbFileId, SegmentId};
use weaver_server_base::runtime::job_debug_ring::StallReason;
use weaver_server_base::runtime::system_profile::SystemProfile;

use self::download::{DownloadLaneMode, DownloadLaneRuntimeState, LaneParkReason};
pub use self::extraction::ExtractionError;
use self::extraction::ProcessMemoryBudget;
pub(crate) use self::extraction::safety::ProcessMemoryPermit;
pub use weaver_server_disk::pipeline::extraction::safety::ExtractionLimits;

// Maximum number of retries for a single segment before giving up.
const MAX_SEGMENT_RETRIES: u32 = 3;
// Consecutive established-transport failures of one segment before its retry
// is held back past the server recovery backoff while its server is
// quarantined, so the next recovery probe carries different work.
const SEGMENT_TRANSPORT_STREAK_HOLD: u32 = 2;
// Consecutive established-transport failures of one segment after which the
// fault is the article's, provided other segments downloaded meanwhile.
const SEGMENT_TRANSPORT_STREAK_ARTICLE_LOCAL: u32 = 3;
// Longer than the longest server recovery backoff.
const SEGMENT_TRANSPORT_HOLD_DELAY: std::time::Duration = std::time::Duration::from_secs(90);

// A segment's run of established-transport failures.
#[derive(Debug, Clone, Copy)]
pub(super) struct TransportFailureStreak {
    pub(super) failures: u32,
    // `segments_downloaded` when the run began; any advance since proves the
    // servers were serving other articles while this one kept failing.
    pub(super) downloaded_at_start: u64,
}
const DOWNLOAD_RESTART_CHECKPOINT_BYTES: u64 = 256 * 1024 * 1024;
const DOWNLOAD_RESTART_MAX_DURABLE_LEAD_MULTIPLIER: u64 = 4;
const STALLED_DOWNLOAD_CHECK_INTERVAL: Duration = Duration::from_secs(5 * 60);
const STALLED_DOWNLOAD_IDLE_THRESHOLD: Duration = Duration::from_secs(5 * 60);

fn download_restart_checkpoint_bytes() -> u64 {
    static CHECKPOINT_BYTES: OnceLock<u64> = OnceLock::new();
    *CHECKPOINT_BYTES.get_or_init(|| {
        std::env::var("WEAVER_E2E_DOWNLOAD_RESTART_CHECKPOINT_BYTES")
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|bytes| *bytes > 0)
            .unwrap_or(DOWNLOAD_RESTART_CHECKPOINT_BYTES)
    })
}

fn health_milli(total: u64, failed_bytes: u64) -> u32 {
    total
        .saturating_sub(failed_bytes)
        .saturating_mul(1000)
        .checked_div(total)
        .unwrap_or(1000) as u32
}

// Password candidates carried by a persisted NZB: its `<meta
// type="password">` and the `{{password}}` convention in its file name, in
// harvest order. The spec's explicit password is not included.
pub(crate) fn persisted_nzb_password_candidates(
    nzb_path: &std::path::Path,
    nzb_zstd: &[u8],
) -> Result<Vec<ArchivePasswordCandidate>, crate::ingest::PersistedNzbError> {
    crate::ingest::outline::read_stored_outline(nzb_zstd, nzb_path).map(|read| read.passwords)
}

// The candidates a job carries, as `JobState::nzb_password_candidates` holds
// them: those supplied with the job (`Integration`, `DnzbHeader`), then its
// NZB's. The harvest sorts them into buckets by label.
pub(crate) fn job_carried_password_candidates(
    supplied: &[ArchivePasswordCandidate],
    nzb: Vec<ArchivePasswordCandidate>,
) -> Vec<ArchivePasswordCandidate> {
    let mut carried = supplied.to_vec();
    carried.extend(nzb);
    carried
}

// Builds the list from the job's carried candidates and the global ones, in
// four buckets, each capped as
// `settings::archive_passwords` states: integration (`Explicit` from the spec,
// then `Integration`), header (`DnzbHeader`), NZB (`NzbMeta`, then
// `FilenameConvention`), and global (`Settings`, then `PasswordFile`). A value
// already in the list is skipped without taking a slot, so the earliest
// source keeps its label.
pub fn assemble_archive_password_candidates(
    spec_password: Option<&str>,
    carried: &[ArchivePasswordCandidate],
    global: &[ArchivePasswordCandidate],
) -> Vec<ArchivePasswordCandidate> {
    use crate::settings::archive_passwords::{
        MAX_ARCHIVE_PASSWORDS, MAX_HEADER_ARCHIVE_PASSWORDS, MAX_INTEGRATION_ARCHIVE_PASSWORDS,
        MAX_NZB_ARCHIVE_PASSWORDS,
    };

    let spec = crate::ingest::normalize_archive_password_candidate(spec_password)
        .map(|value| ArchivePasswordCandidate::new(ArchivePasswordSource::Explicit, value));
    let job = || carried.iter();
    let with = |sources: &'static [ArchivePasswordSource]| {
        move |candidate: &&ArchivePasswordCandidate| sources.contains(&candidate.source())
    };
    let buckets: [(Vec<&ArchivePasswordCandidate>, usize); 4] = [
        (
            spec.iter()
                .chain(job().filter(with(&[ArchivePasswordSource::Integration])))
                .collect(),
            MAX_INTEGRATION_ARCHIVE_PASSWORDS,
        ),
        (
            job()
                .filter(with(&[ArchivePasswordSource::DnzbHeader]))
                .collect(),
            MAX_HEADER_ARCHIVE_PASSWORDS,
        ),
        (
            job()
                .filter(with(&[ArchivePasswordSource::NzbMeta]))
                .chain(job().filter(with(&[ArchivePasswordSource::FilenameConvention])))
                .collect(),
            MAX_NZB_ARCHIVE_PASSWORDS,
        ),
        (global.iter().collect(), MAX_ARCHIVE_PASSWORDS),
    ];

    let mut candidates: Vec<ArchivePasswordCandidate> = Vec::new();
    for (bucket, cap) in buckets {
        let mut kept = 0;
        for candidate in bucket {
            if kept >= cap {
                break;
            }
            if candidates
                .iter()
                .any(|existing| existing.value() == candidate.value())
            {
                continue;
            }
            candidates.push(candidate.clone());
            kept += 1;
        }
    }
    candidates
}

// The job half of the harvest, read from the database: the passwords
// supplied with the job, then its persisted NZB's, and whether the NZB's
// parse succeeded (`harvested`). A missing row is an empty list; a row that
// did not load is the loader's error.
pub fn read_job_password_candidates(
    db: &crate::Database,
    job_id: JobId,
) -> Result<(Vec<ArchivePasswordCandidate>, bool), crate::LoadError> {
    Ok(match db.load_active_job_password_sources(job_id)? {
        Some(((nzb_path, Some(nzb_zstd)), supplied)) => {
            db.nzb_parsed();
            match persisted_nzb_password_candidates(&nzb_path, &nzb_zstd) {
                Ok(nzb) => (job_carried_password_candidates(&supplied, nzb), true),
                Err(error) => {
                    warn!(
                        job_id = job_id.0,
                        error = %error,
                        "failed to parse persisted NZB for password candidates"
                    );
                    (Vec::new(), false)
                }
            }
        }
        Some(((_, None), supplied)) => (supplied, true),
        None => (Vec::new(), true),
    })
}

impl Pipeline {
    // Consumption boundaries may follow an await in the same actor turn. Read
    // a recorded override there even when it has not reached the runtime spec.
    pub(crate) fn job_password_at_boundary(
        &self,
        job_id: JobId,
        fallback: Option<&str>,
    ) -> Option<String> {
        self.shared_state.queue.read(|inner| {
            inner
                .jobs
                .iter()
                .find(|row| row.id == job_id)
                .and_then(|row| row.intents.update.as_ref())
                .and_then(|update| match &update.password {
                    crate::jobs::FieldUpdate::Unchanged => None,
                    crate::jobs::FieldUpdate::Clear => Some(None),
                    crate::jobs::FieldUpdate::Set(password) => Some(Some(password.clone())),
                })
                .unwrap_or_else(|| fallback.map(str::to_owned))
        })
    }

    // The one place a job's archive-password candidate list is built. Every
    // consumer takes it from here: the direct store's `-hp` and `-mhe` header
    // admission, the restart seam, archive probe and topology, finalize and
    // nested extraction.
    //
    // The job half (the passwords supplied with the job and its NZB's) is a
    // database read, a decrypt and a parse, memoized per job in
    // `nzb_password_candidates` once it has been read (a missing row or NZB is
    // remembered as empty, a failed read or parse is retried). The global half
    // is read fresh on every call, so a caller on a per-article path must
    // memoize the result itself.
    pub(crate) fn archive_password_candidates_for_job(
        &self,
        job_id: JobId,
    ) -> Vec<ArchivePasswordCandidate> {
        let state = self.jobs.get(&job_id);
        let spec_password = self.job_password_at_boundary(
            job_id,
            state.and_then(|state| state.spec.password.as_deref()),
        );
        let carried = match state.and_then(|state| state.nzb_password_candidates.get()) {
            Some(cached) => cached.clone(),
            None => {
                let (candidates, harvested) = read_job_password_candidates(&self.db, job_id)
                    .unwrap_or_else(|error| {
                        warn!(
                            job_id = job_id.0,
                            error = %error,
                            "failed to load password candidates for job"
                        );
                        (Vec::new(), false)
                    });
                // A job in the pipeline already has its row, and nothing
                // adds NZB bytes or supplied passwords to a row later, so a
                // missing row or NZB stays missing and its list is
                // remembered too. A failed read or parse is not, so it is
                // retried.
                if harvested && let Some(state) = state {
                    let _ = state.nzb_password_candidates.set(candidates.clone());
                }
                candidates
            }
        };

        let global = match self.db.global_archive_password_candidates() {
            Ok(global) => global,
            Err(_) => {
                warn!(job_id = job_id.0, "could not load global archive passwords");
                Vec::new()
            }
        };

        assemble_archive_password_candidates(spec_password.as_deref(), &carried, &global)
    }

    // Bring the job's record of full file names up to date after files were
    // renamed on disk.
    pub(crate) fn record_file_renames(
        &mut self,
        job_id: JobId,
        renames: &[crate::ingest::FileRename],
    ) {
        let Some(state) = self.jobs.get_mut(&job_id) else {
            return;
        };
        let mut metadata = state.spec.metadata.to_vec();
        if !crate::ingest::record_file_renames(&mut metadata, renames) {
            return;
        }
        state.spec.metadata = metadata.as_slice().into();
        let update = crate::jobs::JobUpdate {
            metadata: crate::jobs::FieldUpdate::Set(metadata),
            ..Default::default()
        };
        if self.db.update_active_job(job_id, &update).is_err() {
            warn!(job_id = job_id.0, "could not persist renamed file names");
        }
    }
}

pub(super) struct DownloadLaneOwner {
    // Weak lease counters: only live response contexts keep them alive.
    body_activity: Vec<(JobId, u64, std::sync::Weak<std::sync::atomic::AtomicU64>)>,
    job_id: JobId,
    mode: DownloadLaneMode,
    completion_critical: bool,
    // The server this lane is connected to, once a refill has told the
    // scheduler where the lane lives. `None` until the first refill.
    server_idx: Option<usize>,
    connection: bool,
    outstanding: HashMap<SegmentId, DownloadWork>,
    // The estimated bytes of `outstanding`, kept with it as articles enter
    // and leave, so sizing a lane's share never walks what it holds.
    outstanding_bytes: u64,
}

// The cut plan of each file a lease holds articles of. A file's articles
// are cut at the slices of the sets that describe it, so a job of many
// sets cuts each article for its own file's alone.
#[derive(Debug, Clone, Default)]
pub struct CheckpointPlans(Vec<(u32, weaver_yenc::CheckpointPlan)>);

impl CheckpointPlans {
    // The file's plan, or none for a file the lease holds nothing of.
    pub fn of(&self, file_index: u32) -> &weaver_yenc::CheckpointPlan {
        self.0
            .iter()
            .find(|(file, _)| *file == file_index)
            .map_or(&weaver_yenc::CheckpointPlan::None, |(_, plan)| plan)
    }

    pub fn holds(&self, file_index: u32) -> bool {
        self.0.iter().any(|(file, _)| *file == file_index)
    }

    pub fn insert(&mut self, file_index: u32, plan: weaver_yenc::CheckpointPlan) {
        if !self.holds(file_index) {
            self.0.push((file_index, plan));
        }
    }
}

pub struct DownloadBatchLease {
    pub body_activity: Arc<std::sync::atomic::AtomicU64>,
    pub lane_id: u64,
    pub job_id: JobId,
    pub runtime_generation: u64,
    pub lane_mode: DownloadLaneMode,
    pub server_modes: Vec<(usize, DownloadLaneMode)>,
    // The class every work in this batch is counted under. A batch is cut
    // from one job and one class; the worker reports it back on park so the
    // class gauges are released against what was booked.
    pub completion_critical: bool,
    // The job's retention exclusions — the set server ordering and lane
    // acquisition use. Job-derived, so a server-config change applies without
    // rewriting queued work, and the same for every article on the lane:
    // each result unions it with its own work's failure ledger rather than
    // reporting this set alone.
    pub effective_exclude_servers: weaver_nntp::ServerSet,
    // The servers the lane's adopt or dial must not use. A batch is cut for
    // one server, so this is every other server: the connection goes where
    // the scheduler's answer was for. Kept apart from the excludes above,
    // which reach the failure ledger — a pin is not a failure.
    pub dial_exclude_servers: weaver_nntp::ServerSet,
    // Immutable geometry of each file in the batch, captured when it was
    // leased. Each response carries its file's snapshot through durable
    // commit so grids admitted later cannot reinterpret old decoder output.
    pub checkpoint_plans: CheckpointPlans,
    // The recovery sets' hashers of the files in the batch, as the job held
    // them when the lease was cut. `None` when no set hashes any of them.
    pub hashing: Option<HashingSnapshot>,
    // Byte pressure at lease time. Carried onto every observation this lease
    // produces so the depth explorer can discard distorted samples.
    pub pressure_clear: bool,
    // The job's repeated-article cache, when several of its files share an
    // article: the lane answers those references from it.
    pub repeated: Option<Arc<download::repeated::RepeatedArticles>>,
    pub works: Vec<DownloadWork>,
}

pub struct DownloadLaneRefillRequest {
    pub(super) lane_id: u64,
    pub(super) runtime_generation: u64,
    pub(super) server_idx: usize,
    pub(super) supports_pipelining: bool,
    // The mode the scheduler last **booked** this lane's depth gauge under —
    // not necessarily the one it is running. A lane started on a lease mode
    // of `Pipelined { depth: 2 }` that fell back to `Sequential` is still
    // counted at depth 2 until a refill moves it, so reporting the running
    // mode here decremented a gauge nothing had incremented and underflowed
    // `download_lanes_active{mode="sequential"}`. Lanes therefore carry the
    // booked mode forward and update it from each granted lease.
    pub(super) current_mode: DownloadLaneMode,
    // On the ask a lane makes once its pipe is dry, after a park for want of
    // work that ended an idle hold: when that hold began. The ask is held
    // only for what is left of the same window, so a lane out of work is
    // held for `DOWNLOAD_REFILL_IDLE_HOLD` in all, not once per ask.
    pub(super) idle_since: Option<Instant>,
    pub response_tx: oneshot::Sender<DownloadLaneRefillResponse>,
}

impl DownloadLaneRefillRequest {
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub fn idle_since(&self) -> Option<Instant> {
        self.idle_since
    }
}

pub struct DownloadLaneRefillResponse {
    pub lease: Option<DownloadBatchLease>,
    pub park_reason: LaneParkReason,
    // Set on a park for want of work that ended an idle hold: when the hold
    // began. The lane hands it back on its next ask.
    pub idle_since: Option<Instant>,
}

pub struct DownloadLaneParked {
    pub(super) lane_id: u64,
    pub(super) job_id: JobId,
    pub(super) mode: DownloadLaneMode,
    pub completion_critical: bool,
    pub reason: LaneParkReason,
    pub release_connection_slot: bool,
}

pub enum OwnedDownloadLaneEvent {
    LeaseObsolete {
        lease: DownloadBatchLease,
    },
    AcquireFailed {
        lease: DownloadBatchLease,
        error: weaver_nntp::client::BlockingBodyLaneAcquireError,
    },
    BatchComplete {
        lane_id: u64,
        results: Vec<DownloadResult>,
        unrequested_works: Vec<DownloadWork>,
        stats: weaver_nntp::blocking::BlockingLaneStats,
        // Present only on a lane's final event. Streamed per-article events
        // carry none: the bounded channel is their backpressure, and the
        // rendezvous exists to order this lane's results ahead of the park
        // message that follows on `parked_tx`.
        ack: Option<std::sync::mpsc::SyncSender<()>>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DownloadResultOrigin {
    NormalPrimary,
    Recovery,
    CompletionCriticalPrimary,
    CompletionCriticalRecovery,
}

impl DownloadResultOrigin {
    pub(super) fn from_work(is_recovery: bool, completion_critical: bool) -> Self {
        match (is_recovery, completion_critical) {
            (false, false) => Self::NormalPrimary,
            (true, false) => Self::Recovery,
            (false, true) => Self::CompletionCriticalPrimary,
            (true, true) => Self::CompletionCriticalRecovery,
        }
    }

    pub(super) fn is_recovery(self) -> bool {
        matches!(self, Self::Recovery | Self::CompletionCriticalRecovery)
    }

    pub(super) fn is_completion_critical(self) -> bool {
        matches!(
            self,
            Self::CompletionCriticalPrimary | Self::CompletionCriticalRecovery
        )
    }
}

// Result of a download task.
pub struct DownloadResult {
    pub(super) lane_id: u64,
    // Job this article belongs to. Carried on the result itself so the
    // completion path never has to ask which job owns the lane it arrived on.
    pub(super) job_id: JobId,
    pub segment_id: SegmentId,
    pub runtime_generation: u64,
    pub data: std::result::Result<DownloadPayload, DownloadError>,
    pub(super) attempts: Vec<weaver_nntp::client::FetchAttemptTrace>,
    pub lane_observation: Option<DownloadLaneObservation>,
    // Server that successfully served this payload, if known.
    pub(super) source_server_idx: Option<usize>,
    // Scheduler attribution for metrics, warmup, and retry semantics.
    pub(super) origin: DownloadResultOrigin,
    // How many times this segment has been retried so far.
    pub retry_count: u32,
    // Servers intentionally excluded for this fetch attempt.
    pub exclude_servers: weaver_nntp::ServerSet,
    // Where the work sat in its queue, so a refused article goes back there.
    pub(super) place: Option<crate::pipeline::download::queue::QueuePlace>,
    // Whether this result releases one NNTP connection dispatch slot.
    pub(super) release_connection_slot: bool,
}

// A delayed retry re-entering the download queue, tagged with the NNTP pool
// generation it was scheduled under so the orchestrator can drop stale
// `exclude_servers` indices after a `RebuildNntp` reshaped the pool.
pub(in crate::pipeline) struct RetryWork {
    pub(in crate::pipeline) scheduled_pool_generation: u64,
    pub(in crate::pipeline) infrastructure_retry: bool,
    pub(in crate::pipeline) hold: RetryHold,
    pub(in crate::pipeline) work: DownloadWork,
}

// What a retry's delay is for. Kept in memory only, with the retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::pipeline) enum RetryHold {
    // The ordinary wait before the article is asked again: while it runs,
    // its job waits on it.
    Ordinary,
    // Held past a quarantined server's recovery backoff
    // (`SEGMENT_TRANSPORT_HOLD_DELAY`) so the server's probe carries other
    // work. It steers the probe; the job does not wait on it.
    ProbeHold,
}

impl RetryWork {
    // Whether this retry's deadline, while parked, is a wait its job's
    // dispatch stall is explained by. The one owner of that answer: a probe
    // hold never is.
    pub(in crate::pipeline) fn explains_dispatch_wait(&self) -> bool {
        self.hold == RetryHold::Ordinary
    }
}

#[derive(Debug, Clone)]
pub struct DownloadWaitStatus {
    pub reason: crate::jobs::wait_reason::WaitCode,
    pub retry_at_epoch_ms: Option<f64>,
    pub pending_count: usize,
    // The servers the article parked last under this wait excludes, so a
    // job whose refused article waits out its retry names the servers that
    // article waits on without walking the retry queue.
    pub exclude_servers: weaver_nntp::ServerSet,
}

#[derive(Debug, Clone)]
pub struct DownloadLaneObservation {
    pub server_idx: Option<usize>,
    pub mode: DownloadLaneMode,
    pub supports_pipelining: bool,
    // Command-to-status-line wait this one response measured, present only
    // when the lane could take an unbiased sample (nothing else outstanding
    // when the request went out).
    pub latency_sample: Option<Duration>,
    // This response was its connection's first. Its timings carry setup
    // costs no later response repeats, so the depth explorer keeps it out
    // of the link model and the rung comparison.
    pub cold: bool,
    // Status-line-to-terminator wait: what the article cost on the wire,
    // smoothed over the lane's warm responses.
    pub transfer: Option<Duration>,
    // Decoded payload of this one response, for the depth explorer's
    // throughput window.
    pub payload_bytes: u64,
    // This response's elapsed time with deliberate throttle waits removed.
    pub policy_elapsed: Duration,
    // Whether byte pressure was clear when the batch was leased. Samples
    // taken under pressure say nothing about the depth under test.
    pub pressure_clear: bool,
    // The lane held a full rung of articles, in flight and queued behind,
    // when this response was read. A response read with less waited on the
    // lane's next lease, so its time says how late the work came as well as
    // how fast the server is.
    pub fed: bool,
    pub batch_complete: bool,
    pub batch_clean: bool,
    pub unresolved_count: u64,
    pub connection_discarded: bool,
    // The server answered a request on this connection while a later one
    // was already on the wire, since the connection last had nothing
    // outstanding: it demonstrably took pipelined requests. A fault without
    // it is how any connection fails (an idle close, a restart, an outage)
    // and says nothing about pipelining; a clean batch without it ran one
    // request at a time and proves nothing either.
    pub answered_pipelined: bool,
}

pub enum DownloadPayload {
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    Raw(Bytes),
    Decoded(DecodeResult),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownloadFailureKind {
    ArticleNotFound,
    CapacityUnavailable,
    ServerQuota,
    LaneUnavailable,
    // The server's network route had no room for the lane: a tunnel on it
    // is full, or its WireGuard session budget is spent. Requeued as an
    // unavailable lane is, and no verdict about the server or the article.
    RouteCapacity,
    Unrequested,
    ConnectionEstablishment,
    EstablishedTransport,
    // The article's response never came: the session expired at its status
    // line, or the batch was abandoned ahead of it. Nothing about the article
    // was seen, so it never costs the article. Whether it cost the connection
    // is the lane's verdict, not this kind's: a lane that re-authenticated in
    // place keeps its socket, and one that lost it says so.
    Unanswered,
    Auth,
    ContentOrProtocol,
}

impl DownloadFailureKind {
    pub fn preserves_article_retry_budget(&self) -> bool {
        matches!(
            self,
            Self::CapacityUnavailable
                | Self::ServerQuota
                | Self::LaneUnavailable
                | Self::RouteCapacity
                | Self::Unrequested
                | Self::ConnectionEstablishment
                | Self::EstablishedTransport
                | Self::Unanswered
                | Self::Auth
        )
    }

    fn infrastructure_wait_reason(&self) -> Option<crate::jobs::wait_reason::WaitCode> {
        use crate::jobs::wait_reason::WaitCode;

        match self {
            Self::CapacityUnavailable => Some(WaitCode::ConnectionCapacity),
            Self::ServerQuota => Some(WaitCode::ServerQuota),
            Self::LaneUnavailable => Some(WaitCode::NoEligibleServer),
            Self::RouteCapacity => Some(WaitCode::RouteFull),
            Self::Unrequested => Some(WaitCode::LaneReplaced),
            Self::ConnectionEstablishment => Some(WaitCode::Connecting),
            Self::EstablishedTransport | Self::Unanswered => Some(WaitCode::Transport),
            Self::Auth => Some(WaitCode::LoginBlocked),
            Self::ArticleNotFound | Self::ContentOrProtocol => None,
        }
    }
}

// What a refusal for want of a selected group (412) says about the article.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GroupRefusal {
    // The failure is not a 412.
    #[default]
    None,
    // The refusal teaches the server's requirement, and the next connection
    // selects one of the work's groups before asking again. It costs the
    // article nothing.
    Learning,
    // The work had no group to select, or the connection had one selected
    // and the server refused anyway. Asking again is answered the same way,
    // so the article pays a retry like for any other refusal.
    Settled,
}

// Why an article was not fetched: what the server or its connection said, or
// what the lane decided before asking.
#[derive(Debug, Clone, thiserror::Error)]
pub enum FetchFault {
    #[error("{0}")]
    Nntp(Arc<weaver_nntp::NntpError>),
    #[error("failed to acquire BODY lane")]
    NoLane,
    #[error("BODY not requested because the lease's first work exceeded server quota")]
    LeaseOverQuota,
    #[error("lane pipeline faulted before this article's response")]
    LaneFaulted,
    // What a test stages.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    #[error("{0}")]
    Staged(String),
}

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
impl From<&str> for FetchFault {
    fn from(said: &str) -> Self {
        Self::Staged(said.to_owned())
    }
}

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
impl From<String> for FetchFault {
    fn from(said: String) -> Self {
        Self::Staged(said)
    }
}

#[derive(Debug, Clone)]
pub struct DownloadFailure {
    pub kind: DownloadFailureKind,
    pub(super) fault: FetchFault,
    pub(super) retry_after: Option<Duration>,
    pub(super) quota_rejection: Option<weaver_nntp::transfer::QuotaRejection>,
    pub group_refusal: GroupRefusal,
}

impl DownloadFailure {
    pub fn new(kind: DownloadFailureKind, fault: impl Into<FetchFault>) -> Self {
        Self {
            kind,
            fault: fault.into(),
            retry_after: None,
            quota_rejection: None,
            group_refusal: GroupRefusal::None,
        }
    }

    // Whether the article keeps its retry count for this failure.
    pub fn preserves_article_retry_budget(&self) -> bool {
        self.kind.preserves_article_retry_budget() && self.group_refusal != GroupRefusal::Settled
    }

    // Settle a 412 the next connection cannot answer by selecting a group:
    // `no_group` when the work lists none, `group_selected` when the
    // connection that was refused had one selected.
    pub fn settle_group_refusal(&mut self, no_group: bool, group_selected: bool) {
        if self.group_refusal == GroupRefusal::Learning && (no_group || group_selected) {
            self.group_refusal = GroupRefusal::Settled;
        }
    }

    fn server_quota(fault: FetchFault, rejection: weaver_nntp::transfer::QuotaRejection) -> Self {
        let retry_after = rejection
            .retry_at
            .map(|deadline| deadline.saturating_duration_since(Instant::now()));
        Self {
            kind: DownloadFailureKind::ServerQuota,
            fault,
            retry_after,
            quota_rejection: Some(rejection),
            group_refusal: GroupRefusal::None,
        }
    }

    fn infrastructure_kind(
        error: &weaver_nntp::NntpError,
        transport_kind: DownloadFailureKind,
    ) -> Option<DownloadFailureKind> {
        use weaver_nntp::NntpError;

        match error {
            // A 412 learns the GROUP prologue needed by the next connection;
            // no article content has been received or rejected yet.
            NntpError::NoGroupSelected => Some(DownloadFailureKind::ConnectionEstablishment),
            // The recovery gate holding the server open for one probe: local
            // admission, self-clearing, and no verdict about the article.
            NntpError::ServerRecovering
            | NntpError::PoolExhausted
            | NntpError::PoolShutdown
            | NntpError::TooManyConnections
            | NntpError::ServerOverLimit { .. }
            // Never got a socket before the deadline: local lane capacity, not
            // a transport fault of the server.
            | NntpError::AcquireTimeout(_) => Some(DownloadFailureKind::CapacityUnavailable),
            // A session that expired part-way through a batch costs the
            // connection, not the server and not the article: the 480 stood
            // where the article's status line would have, so the article is
            // re-asked on a freshly authenticated connection.
            NntpError::SessionExpired => Some(DownloadFailureKind::Unanswered),
            NntpError::AuthenticationFailed
            | NntpError::AuthenticationRejected
            | NntpError::AuthenticationRequired
            | NntpError::AccessDenied
            | NntpError::GreetingAccessDenied => Some(DownloadFailureKind::Auth),
            // Incomplete transport framing is not evidence of corrupt article
            // content. Server health and parked retries bound repeated faults.
            NntpError::ServiceUnavailable
            | NntpError::Timeout
            | NntpError::SoftTimeout { .. }
            | NntpError::ConnectionClosed
            | NntpError::ServerDisconnectedMidBody
            | NntpError::TruncatedMultilineBody
            | NntpError::MalformedMultilineTerminator
            | NntpError::Io(_) => Some(transport_kind),
            _ => None,
        }
    }

    pub(super) fn from_lane_acquire_failure(error: Option<weaver_nntp::NntpError>) -> Self {
        use weaver_nntp::NntpError;

        let Some(error) = error else {
            return Self::new(DownloadFailureKind::LaneUnavailable, FetchFault::NoLane);
        };
        if let NntpError::QuotaBlocked(rejection) = &error {
            let rejection = rejection.as_ref().clone();
            return Self::server_quota(FetchFault::Nntp(Arc::new(error)), rejection);
        }
        if error.is_route_capacity() {
            return Self::new(
                DownloadFailureKind::RouteCapacity,
                FetchFault::Nntp(Arc::new(error)),
            );
        }

        // Nothing read before a lane is open is an answer about an article.
        // A server that answered GROUP 411 for every newsgroup the work lists
        // does not carry the post: the articles move to the next server as on
        // a 430 (the refusal names its server). An answer with no class (an
        // odd greeting, a 483, an unknown AUTHINFO reply, a line that does not
        // parse) is the server refusing the connection: the dial has cooled
        // it, and the articles wait like any refused connect.
        let kind = Self::infrastructure_kind(&error, DownloadFailureKind::ConnectionEstablishment)
            .unwrap_or(match &error {
                NntpError::NoSuchGroup => DownloadFailureKind::ArticleNotFound,
                error if error.is_unclassed_setup_answer() => {
                    DownloadFailureKind::ConnectionEstablishment
                }
                _ => DownloadFailureKind::LaneUnavailable,
            });

        Self::new(kind, FetchFault::Nntp(Arc::new(error)))
    }

    pub fn from_nntp(error: weaver_nntp::NntpError) -> Self {
        use weaver_nntp::NntpError;

        if let NntpError::QuotaBlocked(rejection) = &error {
            let rejection = rejection.as_ref().clone();
            return Self::server_quota(FetchFault::Nntp(Arc::new(error)), rejection);
        }
        if matches!(&error, NntpError::BodyNotRequestedDueToQuota { .. }) {
            return Self::new(
                DownloadFailureKind::Unrequested,
                FetchFault::Nntp(Arc::new(error)),
            );
        }

        let kind = match &error {
            NntpError::ArticleNotFound
            | NntpError::NoSuchArticle { .. }
            | NntpError::NoArticleWithNumber => DownloadFailureKind::ArticleNotFound,
            error => Self::infrastructure_kind(error, DownloadFailureKind::EstablishedTransport)
                .unwrap_or(DownloadFailureKind::ContentOrProtocol),
        };

        let no_group = matches!(error, NntpError::NoGroupSelected);
        let mut failure = Self::new(kind, FetchFault::Nntp(Arc::new(error)));
        if no_group {
            failure.group_refusal = GroupRefusal::Learning;
        }
        failure
    }
}

#[derive(Debug, Clone)]
pub enum DownloadError {
    Fetch(DownloadFailure),
    // Local cache or resource failure; never evidence that an article is missing.
    Local {
        raw_size: u64,
        error: download::repeated::ArticleCacheFault,
    },
    Decode {
        raw_size: u64,
        error: Arc<weaver_yenc::YencError>,
    },
}

impl DownloadError {
    pub(super) fn local(error: download::repeated::ArticleCacheFault) -> Self {
        Self::Local { raw_size: 0, error }
    }

    #[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
    pub(super) fn fetch(kind: DownloadFailureKind, message: impl Into<FetchFault>) -> Self {
        Self::Fetch(DownloadFailure::new(kind, message))
    }

    pub(super) fn from_nntp(error: weaver_nntp::NntpError) -> Self {
        Self::Fetch(DownloadFailure::from_nntp(error))
    }

    // Whether this failure left the NNTP connection in a known-good state:
    // the server's response was read to completion and the socket can carry
    // the next BODY.
    //
    // `ArticleNotFound` (430) is a complete, bodyless server answer — it says
    // nothing about the connection. Treating it as a transport fault used to
    // QUIT the TLS session, abandon the rest of the leased batch, and block
    // the server's pipelining proof, all because one article lives on another
    // provider. `ServerQuota` / `Unrequested` are local policy outcomes where
    // no BODY was ever issued, so they are clean for the same reason (they
    // still park the lane, just without discarding it).
    //
    // `Unanswered` says nothing about the socket either. A 480 at the status
    // line is one complete line; the blocking lane drains the replies behind
    // it and re-authenticates in place, and when that fails, or the batch
    // was abandoned, the lane reports the
    // connection discarded (`connection_discarded`, `ring_is_closed`) and that
    // verdict drops it.
    //
    // Decode failures stay dirty: the yEnc decoder can fail on a body the
    // transport never finished delivering.
    pub(super) fn leaves_connection_clean(&self) -> bool {
        match self {
            Self::Fetch(failure) => matches!(
                failure.kind,
                DownloadFailureKind::ArticleNotFound
                    | DownloadFailureKind::ServerQuota
                    | DownloadFailureKind::Unrequested
                    | DownloadFailureKind::Unanswered
            ),
            Self::Decode { .. } | Self::Local { .. } => false,
        }
    }
}

// Whether a download outcome leaves the lane's connection reusable.
//
// See [`DownloadError::leaves_connection_clean`].
pub fn download_outcome_keeps_connection(
    data: &std::result::Result<DownloadPayload, DownloadError>,
) -> bool {
    match data {
        Ok(_) => true,
        Err(error) => error.leaves_connection_clean(),
    }
}

// An undecoded article body waiting for a decode slot. Test-only: see
// [`DownloadPayload::Raw`].
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(super) struct PendingDecodeWork {
    pub(super) segment_id: SegmentId,
    pub(super) raw: Bytes,
    pub(in crate::pipeline) servers: PoolServers,
}

// Native outcomes share the existing repair completion queue. Dispatch occurs
// once per operation; block reads and native evidence stay format-specific.
#[derive(Debug)]
pub struct MoveToCompleteResult {
    pub moved_entries: u32,
    // By which step they were placed.
    pub tally: completion::finalize::output::MoveTally,
    // Delivered files the deobfuscation pass renamed on the way out.
    pub renamed_members: Vec<crate::ingest::FileRename>,
}

// A final-move refusal that must never enter terminal post-processing versus
// an ordinary move failure, whose legacy script handling remains intact.
#[derive(Debug)]
pub enum MoveToCompleteFailure {
    Security(UnsafeDelivery),
    Operational(MoveFault),
    // An operational failure whose cause is known: the destination refused
    // an entry for its name.
    NameRefused(NameRefused),
    // Part of the delivery could not be read by the scan before the move:
    // nothing moved, and nothing says the delivery is safe.
    Unscanned(SourceUnread),
    // Part of the delivery could not be read as it was to move. What moved
    // stays in the destination, the rest where it was.
    Unread(SourceUnread),
    // The row that says the move began could not be written for want of
    // room on the database's disk: nothing moved, and the job waits for
    // room on the data folder's disk.
    RowFull(MoveNotRecorded),
    // An operational failure whose cause is known: the disk `path` lies on
    // had no room for an entry. The job waits for room there.
    // `needs` is what the entries whose copy found no room still have to
    // deliver: what is left of each in the working directory, which is what
    // the move writes when it goes on; none when nothing of them was copied
    // or what is left could not be measured. `again` are the names in the
    // destination those copies were writing: a copy removes what it wrote as
    // it fails, but not on every mount, so the move settles what is there.
    OutOfSpace {
        path: Location,
        why: Box<MoveNoRoom>,
        needs: Option<u64>,
        again: Vec<Location>,
        // An entry was refused by a quota, not by the disk.
        quota: bool,
    },
}

impl MoveToCompleteFailure {
    // Whether a job whose move ended so may end with the part of its
    // delivery that moved. What is unsafe or was not scanned is not
    // delivered, and a job that waits for room is still to move the rest.
    pub(super) const fn may_end_in_part(&self) -> bool {
        match self {
            Self::Operational(_) | Self::NameRefused(_) | Self::Unread(_) => true,
            Self::Security(_) | Self::Unscanned(_) | Self::RowFull(_) | Self::OutOfSpace { .. } => {
                false
            }
        }
    }
}

impl std::fmt::Display for MoveToCompleteFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Security(refusal) => refusal.fmt(formatter),
            Self::Operational(fault) => fault.fmt(formatter),
            Self::NameRefused(refused) => refused.fmt(formatter),
            Self::Unscanned(unread) | Self::Unread(unread) => unread.fmt(formatter),
            Self::RowFull(not_recorded) => not_recorded.fmt(formatter),
            Self::OutOfSpace { why, .. } => why.fmt(formatter),
        }
    }
}

// A failed job's working directory, released off the actor: its history
// is recorded once this comes back.
pub struct FailedJobReleased {
    pub(super) job_id: JobId,
    pub(super) failure: JobFailure,
    // Why part of its delivery is still staged, when it is.
    pub(super) left: Option<weaver_server_base::events::model::StagedLeft>,
}

pub struct MoveToCompleteDone {
    pub(super) job_id: JobId,
    pub(super) dest: Location,
    pub result: Result<MoveToCompleteResult, MoveToCompleteFailure>,
    // What a move that failed delivered all the same, when a file of it is
    // one someone can use.
    pub(super) part: Option<PartDelivered>,
}

pub struct PartDelivered {
    // The whole files of the delivery that are not in the destination, by
    // the names it gave them.
    pub(super) missing: HashSet<String>,
    // The folders that still hold what did not move.
    pub(super) left_in: Vec<Location>,
}

pub enum TerminalPostProcessingEvent {
    ScriptsAdmitted(TerminalScriptsAdmitted),
    QueueAdmitted(JobId),
    QueueDone(JobId, Result<(), crate::StateError>),
    AddedScriptsDone(JobId, Result<(), crate::StateError>),
    Started(JobId),
    Done(TerminalPostProcessingDone),
    CancelJobsDone(orchestrator::CancelJobsDone),
}

// What the script settings said when a job's terminal pass began: read off
// the actor, so the turn that hears a move finish reads no setting itself.
pub struct TerminalScriptsAdmitted {
    pub(super) job_id: JobId,
    pub(super) facts: crate::post_processing::model::PostProcessingFacts,
    pub(super) primary_failure: Option<JobFailure>,
    pub(super) admission: Result<
        Option<crate::post_processing::executor::PostProcessingJobAdmission>,
        crate::StateError,
    >,
    // Whether a queue script could have an event of the job queued or
    // running, asked only when the admission runs no script of its own.
    pub(super) queue_events_may_hold: bool,
}

pub struct TerminalPostProcessingDone {
    pub(super) job_id: JobId,
    pub(super) primary_failure: Option<JobFailure>,
    pub(super) result: Result<
        crate::post_processing::executor::JobPostProcessingReport,
        crate::post_processing::executor::PostProcessingExecutorError,
    >,
}

// Map a yEnc CRC outcome onto the pipeline's `crc_valid` flag.
//
// `crc_valid` here means "not known bad", which is what the CRC-error metric
// and the segment event are counting. An article whose `=yend` carried no
// usable `crc32=`/`pcrc32=` is *unverifiable*, not corrupt, and must not be
// reported as a CRC failure — use [`weaver_yenc::CrcVerification::Verified`]
// directly wherever real verification is the question.
pub(super) fn crc_not_mismatched(status: weaver_yenc::CrcVerification) -> bool {
    status != weaver_yenc::CrcVerification::Mismatch
}

// Whether an article that could not be checked also carries evidence that its
// body was cut short.
//
// An unverifiable article is ordinarily accepted: absent a checksum there is
// nothing to fail it on. But a missing `=yend` — or a length the headers
// themselves disagree about — is evidence the response ended early, and
// silently accepting those bytes writes a hole into the file that no later
// stage can see. Such an article is worth asking another server for.
//
// A verified checksum always wins: it proves the bytes whatever the size
// fields say. A mismatch keeps its own handling.
pub(super) fn yenc_truncation_suspected(result: &weaver_yenc::DecodeResult) -> bool {
    if result.crc_status != weaver_yenc::CrcVerification::Unverified {
        return false;
    }
    let defects = result.defects;
    // The codec treats any article carrying a part or a begin as multipart,
    // and only fills in the size defect that matches that reading.
    let multipart = result.metadata.part.is_some() || result.metadata.begin.is_some();
    let multipart_length_confirmed = result.metadata.begin.is_some()
        && result.metadata.end.is_some()
        && !defects.ypart_size_mismatch;
    let single_part_length_confirmed = !multipart
        && !defects.missing_size
        && !defects.invalid_size
        && !defects.ybegin_size_mismatch;
    let length_confirmed = multipart_length_confirmed || single_part_length_confirmed;
    defects.ypart_size_mismatch
        || defects.yend_size_mismatch
        || defects.ybegin_size_mismatch
        || (!result.has_trailer && !length_confirmed)
}

// How a segment was encoded on the wire, and therefore what evidence it
// carries into the pipeline.
//
// This is not cosmetic. A yEnc article declares where its bytes belong and
// what they check to, and the whole zero-I/O verification story is built on
// that. A uuencode article declares neither, so several stages that are
// correct for yEnc are unsound for uuencode and gate on this.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentEncoding {
    // yEnc: per-part offsets and CRC, block-aligned CRC segments.
    Yenc,
    // uuencode: decoded bytes and a segment index, nothing more.
    Uu(UuSegmentFacts),
}

// The only things a uuencode article establishes beyond its bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UuSegmentFacts {
    // A line in this part failed to decode. Its bytes are kept regardless —
    // PAR2 adjudicates, not the decoder — but the file is no longer clean.
    pub(super) damaged: bool,
    // This part carried the uuencode `end` marker, so it ends the file.
    pub(super) ended: bool,
}

impl UuSegmentFacts {
    // Whether the part decoded clean. uuencode carries no checksum, so the
    // only thing that says a part is bad is a line that did not decode
    // whole, as one cut short does; a part with no such line is "not known
    // bad", which is different from having checked and passed.
    pub(super) fn clean(self) -> bool {
        !self.damaged
    }
}

impl SegmentEncoding {
    // uuencode segments cannot be placed from the article itself, so they are
    // assembled sequentially rather than by declared offset.
    pub(super) fn is_uu(self) -> bool {
        matches!(self, Self::Uu(_))
    }

    pub(super) fn uu_facts(self) -> Option<UuSegmentFacts> {
        match self {
            Self::Uu(facts) => Some(facts),
            Self::Yenc => None,
        }
    }
}

// The decoded bytes of a part held until it can be placed: a uuencode part
// waiting for its prefix, or an article that declared no usable start
// waiting for the ordinal before it.
//
// Disk-backed entries retain their trusted decoded length alongside the
// spool file's path, under the job's working directory. The spool file's
// metadata is never used for allocation or validation when the part is
// released. Dropping an entry leaves its file: a part let go removes it, and
// one the process stops with stays for the job's restart to take back.
pub(super) enum ParkedBytes {
    Memory(DecodedChunk),
    Spilled {
        path: Location,
        decoded_bytes: usize,
    },
}

impl ParkedBytes {
    fn decoded_bytes(&self) -> usize {
        match self {
            Self::Memory(chunk) => chunk.len_bytes(),
            Self::Spilled { decoded_bytes, .. } => *decoded_bytes,
        }
    }

    fn is_spilled(&self) -> bool {
        matches!(self, Self::Spilled { .. })
    }
}

// A uuencode part held ahead of its file's cursor, with what its decode
// found and the server it came from, so it is placed as it arrived.
pub(super) struct ParkedUu {
    pub(super) bytes: ParkedBytes,
    pub(super) facts: UuSegmentFacts,
    pub(super) source: SegmentSource,
}

// An article that declared no usable start, held until the ordinal before
// it is placed. Its decoded bytes are in `bytes`; `result` keeps everything
// else it decoded to, with no data of its own.
pub(super) struct UnanchoredPart {
    pub(super) result: DecodeResult,
    pub(super) bytes: ParkedBytes,
    pub(super) source: SegmentSource,
}

// Every article held for the ordinal before it, by file, with how many are
// held across every file. Parts go in and come out only through these
// methods, so the count is always the number held, in memory or spilled,
// and is never recounted. A file that holds nothing has no entry.
#[derive(Default)]
pub(super) struct UnanchoredPark {
    files: HashMap<NzbFileId, BTreeMap<u32, UnanchoredPart>>,
    parts: usize,
}

impl UnanchoredPark {
    pub(super) fn parts(&self) -> usize {
        self.parts
    }

    pub(super) fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    pub(super) fn contains_key(&self, file_id: &NzbFileId) -> bool {
        self.files.contains_key(file_id)
    }

    pub(super) fn get(&self, file_id: &NzbFileId) -> Option<&BTreeMap<u32, UnanchoredPart>> {
        self.files.get(file_id)
    }

    pub(super) fn iter(
        &self,
    ) -> std::collections::hash_map::Iter<'_, NzbFileId, BTreeMap<u32, UnanchoredPart>> {
        self.files.iter()
    }

    pub(super) fn keys(
        &self,
    ) -> std::collections::hash_map::Keys<'_, NzbFileId, BTreeMap<u32, UnanchoredPart>> {
        self.files.keys()
    }

    // Hold a part, returning the one it replaced at the same ordinal.
    pub(super) fn insert(
        &mut self,
        file_id: NzbFileId,
        ordinal: u32,
        part: UnanchoredPart,
    ) -> Option<UnanchoredPart> {
        let replaced = self.files.entry(file_id).or_default().insert(ordinal, part);
        if replaced.is_none() {
            self.parts += 1;
        }
        replaced
    }

    pub(super) fn remove(&mut self, file_id: NzbFileId, ordinal: u32) -> Option<UnanchoredPart> {
        let parked = self.files.get_mut(&file_id)?;
        let part = parked.remove(&ordinal)?;
        if parked.is_empty() {
            self.files.remove(&file_id);
        }
        debug_assert!(self.parts > 0, "unanchored park over-release");
        self.parts = self.parts.saturating_sub(1);
        Some(part)
    }

    // Every part the file holds.
    pub(super) fn remove_file(
        &mut self,
        file_id: NzbFileId,
    ) -> Option<BTreeMap<u32, UnanchoredPart>> {
        let parked = self.files.remove(&file_id)?;
        debug_assert!(self.parts >= parked.len(), "unanchored park over-release");
        self.parts = self.parts.saturating_sub(parked.len());
        Some(parked)
    }
}

impl std::ops::Index<&NzbFileId> for UnanchoredPark {
    type Output = BTreeMap<u32, UnanchoredPart>;

    fn index(&self, file_id: &NzbFileId) -> &Self::Output {
        &self.files[file_id]
    }
}

// Sequential-assembly state for one uuencode file.
//
// A uuencode part's position is the cumulative *decoded* length of every part
// before it, which is only knowable once that whole prefix has arrived. So
// assembly is strictly sequential: a part that arrives early has to wait, and
// it has to wait until its prefix provides an offset.
// That is the structural difference from yEnc, whose out-of-order parts can be
// persisted immediately at the offset their own header declares.
#[derive(Default)]
pub(super) struct UuFileAssembly {
    // The next segment ordinal the cursor will place.
    pub(super) next_index: scan_inputs::UuCursor,
    // The decoded byte offset that ordinal will be placed at.
    pub(super) next_offset: u64,
    // Parts that arrived ahead of the cursor, keyed by ordinal.
    //
    // Bounded by the same per-file limit the write reorder buffer uses; see
    // the admission check at the placement seam for what happens on overflow.
    parked: BTreeMap<u32, ParkedUu>,
    // A part decoded with damage, or a gap was closed by shifting later parts
    // down over a part that never arrived.
    pub(super) damaged: bool,
    // The uuencode `end` marker was seen on some part.
    pub(super) saw_end: bool,
    // The name from the uuencode `begin` header, from whichever part carried
    // it. First non-empty wins.
    //
    // yEnc repeats `name=` on every article, so the article that completes a
    // file always carries the name to the identity seam. uuencode states it
    // once, on the part that opens the body — which is normally the first
    // part, and is emphatically not the last. Both reference decoders apply
    // the name whichever part it arrives on, so it is retained here rather
    // than read off the completing article.
    pub(super) filename: Option<String>,
}

impl Pipeline {
    // The cursor of a uuencoded file, made on its first part. A restored
    // job's root already holds the parts laid before the restart, so the
    // cursor starts where they end.
    pub(in crate::pipeline) fn uu_file(&mut self, file_id: NzbFileId) -> &mut UuFileAssembly {
        let graph_jobs = &self.graph_jobs;
        self.uu_files.get_or_insert_with(file_id, || {
            let (next_index, next_offset, damaged) =
                Self::graph_ordered_front(graph_jobs, file_id).unwrap_or_default();
            UuFileAssembly {
                next_index: scan_inputs::UuCursor::at(next_index),
                next_offset,
                damaged,
                ..UuFileAssembly::default()
            }
        })
    }

    // Move the cursor past every ordinal from it on that will never arrive:
    // no part of it is coming, so the parts behind it are placed one hole
    // early and the file is damaged from there. The repair, or the file's
    // verdict, rules on what that leaves.
    pub(in crate::pipeline) fn pass_given_up_uu(&mut self, file_id: NzbFileId) {
        let Some(mut next) = self.uu_files.get(&file_id).map(|uu| uu.next_index.get()) else {
            return;
        };
        let from = next;
        while self.graph_article_given_up(SegmentId {
            file_id,
            segment_number: next,
        }) {
            next = next.saturating_add(1);
        }
        if next != from
            && let Some(uu) = self.uu_files.get_mut(&file_id)
        {
            uu.damaged = true;
            uu.next_index.set(next);
        }
    }
}

// Result of a decode task.
pub struct DecodeResult {
    pub segment_id: SegmentId,
    pub raw_size: u64,
    // How the article was encoded. Everything below that reads like a
    // declared placement or a checksum is meaningful only for
    // [`SegmentEncoding::Yenc`].
    pub encoding: SegmentEncoding,
    pub yenc_layout: YencLayoutAssertions,
    pub crc_valid: bool,
    // Evidence the body was cut short, with no checksum to say so. Such an
    // article is written but never counted as coverage: another server is
    // asked for it first. See [`yenc_truncation_suspected`].
    pub truncation_suspected: bool,
    pub part_crc_verified: bool,
    pub part_crc: u32,
    pub expected_file_crc: Option<u32>,
    pub data: DecodedChunk,
    // Original filename from the yEnc header (for swap detection observability).
    pub yenc_name: String,
    // Geometry actually applied by the decoder for this response.
    pub checkpoint_plan: weaver_yenc::CheckpointPlan,
    // The decode pass's CRC32 segments, cut at PAR2 block boundaries when the
    // recovery set's block size was known to the decoder. [`Self::part_crc`] is
    // their fold, so they add evidence without changing any verdict.
    pub segments: Vec<weaver_yenc::Segment>,
    // What the recovery sets over the file made of the bytes as decoded,
    // when any made anything of them (`hash_decoded`). Boxed, and `None`
    // with no allocation for an article nothing hashed.
    pub hashed: Option<Box<ArticleHashes>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct YencLayoutAssertions {
    pub file_size: u64,
    pub part: Option<u32>,
    pub total: Option<u32>,
    pub begin: Option<u64>,
    pub end: Option<u64>,
}

// The server a body came from and the servers its article had excluded, as
// numbered by the pool generation that fetched it. A rebuild may give the
// same index to another server, so the set is read under another generation
// only through the map from its own: a body fetched before a rebuild and
// decoded after it cannot pass old indices off as current ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolServers {
    generation: u64,
    source: Option<usize>,
    excluded: weaver_nntp::ServerSet,
}

impl PoolServers {
    pub fn stamped(
        generation: u64,
        source: Option<usize>,
        excluded: weaver_nntp::ServerSet,
    ) -> Self {
        Self {
            generation,
            source,
            excluded,
        }
    }

    // No server, under every generation.
    pub(in crate::pipeline) fn none() -> Self {
        Self::stamped(0, None, weaver_nntp::ServerSet::EMPTY)
    }

    // The source and excluded servers as the current pool numbers them:
    // carried across each rebuild since they were taken, a server that is
    // gone or is no longer the same server dropping out.
    pub(in crate::pipeline) fn under(
        self,
        layouts: &PoolLayouts,
        generation: u64,
    ) -> (Option<usize>, weaver_nntp::ServerSet) {
        if self.generation == generation {
            (self.source, self.excluded)
        } else {
            (
                self.source
                    .and_then(|source| layouts.index(self.generation, source)),
                layouts.set(self.generation, self.excluded),
            )
        }
    }
}

// How many past pool layouts a set taken under one of them can still be
// carried from. Work outlives a rebuild by a retry's delay or a decode at
// most, so a set older than this many rebuilds reads as no server at all.
const POOL_LAYOUTS_KEPT: usize = 16;

// The server layouts of recent pool generations, each with the map from it
// to the current pool. The maps are built once per rebuild, by each server's
// identity rather than by chaining one rebuild's map after another, so a
// server that left the pool for one generation and came back is still the
// same server to work taken before it left.
#[derive(Default)]
pub struct PoolLayouts {
    held: std::collections::VecDeque<(
        u64,
        Vec<weaver_nntp::ServerIdentity>,
        weaver_nntp::ServerRemap,
    )>,
}

impl PoolLayouts {
    // The pool is now `generation`, laid out as `identities`; `previous`
    // is the generation it replaced and how that one was laid out, used
    // when no layout is held yet. Returns the map from the previous
    // generation to this one.
    pub fn activate(
        &mut self,
        previous: (u64, Vec<weaver_nntp::ServerIdentity>),
        generation: u64,
        identities: Vec<weaver_nntp::ServerIdentity>,
    ) -> weaver_nntp::ServerRemap {
        if self
            .held
            .back()
            .is_none_or(|(held, _, _)| *held != previous.0)
        {
            self.held
                .push_back((previous.0, previous.1, weaver_nntp::ServerRemap::NONE));
        }
        for (_, layout, remap) in &mut self.held {
            *remap = weaver_nntp::ServerRemap::between(layout, &identities);
        }
        let from_previous = self
            .held
            .back()
            .map_or(weaver_nntp::ServerRemap::NONE, |(_, _, remap)| *remap);
        let count = identities.len();
        self.held.push_back((
            generation,
            identities,
            weaver_nntp::ServerRemap::identity(count),
        ));
        while self.held.len() > POOL_LAYOUTS_KEPT {
            self.held.pop_front();
        }
        from_previous
    }

    fn remap(&self, generation: u64) -> Option<&weaver_nntp::ServerRemap> {
        self.held
            .iter()
            .rev()
            .find(|(held, _, _)| *held == generation)
            .map(|(_, _, remap)| remap)
    }

    // `set`, taken under `generation`, as the current pool numbers it.
    pub(in crate::pipeline) fn set(
        &self,
        generation: u64,
        set: weaver_nntp::ServerSet,
    ) -> weaver_nntp::ServerSet {
        self.remap(generation)
            .map_or(weaver_nntp::ServerSet::EMPTY, |remap| remap.set(set))
    }

    // The server `index` of `generation` as the current pool numbers it.
    pub(in crate::pipeline) fn index(&self, generation: u64, index: usize) -> Option<usize> {
        self.remap(generation).and_then(|remap| remap.index(index))
    }
}

#[derive(Debug)]
pub struct SegmentSource {
    pub servers: PoolServers,
}

// Completion of a decode task, including explicit failures so backlog
// accounting is always drained. Only the test-only buffer-decode path sends
// these; production decodes inline in the download lanes.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) enum DecodeDone {
    Success {
        result: DecodeResult,
        source: SegmentSource,
    },
    Failed {
        segment_id: SegmentId,
        raw_size: u64,
        error: String,
        servers: PoolServers,
    },
}

pub enum DecodedChunk {
    Contiguous(Bytes),
    Batches { chunks: Vec<Bytes>, len: usize },
    Shared(Arc<download::repeated::SharedArticle>),
}

impl DecodedChunk {
    pub(super) fn len_bytes(&self) -> usize {
        match self {
            Self::Contiguous(bytes) => bytes.len(),
            Self::Batches { len, .. } => *len,
            Self::Shared(body) => body.data.len_bytes(),
        }
    }

    // The decoded bytes as one view, adopting a single buffer rather than
    // copying it, and a shared body stays shared. Only output the decoder left
    // in several batches is joined, and a part that declares its length is
    // never left in several.
    pub(super) fn into_bytes(self) -> Bytes {
        match self {
            Self::Contiguous(bytes) => bytes,
            Self::Shared(body) => match &body.data {
                Self::Contiguous(bytes) => bytes.clone(),
                data => data.joined(),
            },
            data @ Self::Batches { .. } => data.joined(),
        }
    }

    pub(super) fn to_bytes(&self) -> Bytes {
        match self {
            Self::Contiguous(bytes) => bytes.clone(),
            Self::Shared(body) => body.data.to_bytes(),
            Self::Batches { .. } => self.joined(),
        }
    }

    fn joined(&self) -> Bytes {
        let mut bytes = bytes::BytesMut::with_capacity(self.len_bytes());
        self.for_each_slice(|slice| bytes.extend_from_slice(slice));
        bytes.freeze()
    }

    pub(super) fn for_each_slice<F>(&self, mut f: F)
    where
        F: FnMut(&[u8]),
    {
        match self {
            Self::Contiguous(bytes) => f(bytes),
            Self::Shared(body) => body.data.for_each_slice(f),
            Self::Batches { chunks, .. } => {
                for chunk in chunks {
                    f(chunk.as_ref());
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) fn write_to<W>(&self, writer: &mut W) -> std::io::Result<()>
    where
        W: std::io::Write,
    {
        match self {
            Self::Contiguous(bytes) => writer.write_all(bytes),
            Self::Shared(body) => body.data.write_to(writer),
            Self::Batches { chunks, .. } => {
                for chunk in chunks {
                    writer.write_all(chunk.as_ref())?;
                }
                Ok(())
            }
        }
    }
}

impl Pipeline {
    // Publishes one per-article event on the segment stream rather than the
    // job-level broadcast, so the always-on job-level subscribers are not
    // woken several times per article to discard it. The event is built only
    // when someone is listening.
    pub(crate) fn send_segment_event(&self, event: impl FnOnce() -> PipelineEvent) {
        self.shared_state.publish_segment_event(event);
    }
}

impl From<Vec<u8>> for DecodedChunk {
    fn from(value: Vec<u8>) -> Self {
        Self::Contiguous(Bytes::from(value))
    }
}

impl From<Vec<Box<[u8]>>> for DecodedChunk {
    fn from(chunks: Vec<Box<[u8]>>) -> Self {
        // `Bytes::from(Box<[u8]>)` adopts the allocation, so the decoder's
        // batches reach the writer and the router without being copied once.
        let mut chunks: Vec<Bytes> = chunks
            .into_iter()
            .filter(|chunk| !chunk.is_empty())
            .map(Bytes::from)
            .collect();
        match chunks.len() {
            0 => Self::Contiguous(Bytes::new()),
            1 => Self::Contiguous(chunks.pop().expect("single chunk")),
            _ => {
                let len = chunks.iter().map(|chunk| chunk.len()).sum();
                Self::Batches { chunks, len }
            }
        }
    }
}

// The one way a segment can stop being outstanding without arriving.
//
// A segment reaches exactly one of these, exactly once, and the job's
// `failed_bytes` is the sum of the *declared* sizes of the segments that hold
// one that was asked for. Delivery is the fourth terminal state and is
// recorded where it already was — the assembly bitmap — so a delivered
// segment never appears here at all.
//
// `Abandoned` alone adds nothing to `failed_bytes`: the feed stopped asking,
// and nothing says the article is gone, so the post's ledger keeps its bytes
// apart. Every other variant contributes its declared bytes. What matters is
// that there is one place a segment can acquire a state and no place at all
// where bytes are added without one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentTerminalState {
    // Every configured server refused the article.
    Missing,
    // The download retry budget ran out without a usable body.
    RetriesExhausted,
    // Bodies arrived but no attempt decoded into the declared placement.
    DecodeExhausted,
    // No server may fetch the article: one that would refuses the
    // credentials. The servers never said the article is gone, but none
    // can bring it, so the post's health and its first-article sample count
    // it as they count a missing article.
    Unservable,
    // Unservable too, after every server asked said the article is not
    // there: a server that would have been asked next refuses the
    // credentials. Counted the same; only the support facts tell the two
    // apart, by what the servers said.
    UnservableNotFound,
    // The feed stopped asking for the article once it gave the post up.
    Abandoned,
}

// What the settlement concluded a delivered job actually delivered.
//
// Built once, from the claim census, at the last gate before the payload
// leaves the working directory — while every settlement fact that decided the
// job is still in hand. The terminal record is written from this rather than
// from the live wire counters, which know only what the download layer saw and
// nothing about what repair, verification or a discard did with it afterwards.
#[derive(Debug, Clone, Default)]
pub struct TerminalReconciliation {
    // Declared bytes of the delivered files that really are short.
    pub failed_bytes: u64,
    // Health over the delivered files alone, 0-1000.
    pub health: u32,
    // Files that left the accounting, and why.
    pub(in crate::pipeline) discards: Vec<crate::jobs::model::TerminalDiscard>,
}

// A rename a job's row asks for. After a failure it waits until `retry_at`,
// longer for each failure in a row.
#[derive(Default)]
pub(crate) struct RenameRetry {
    pub(crate) failures: u32,
    pub(crate) retry_at: Option<tokio::time::Instant>,
}

impl RenameRetry {
    const FIRST_BACKOFF: std::time::Duration = std::time::Duration::from_secs(1);
    const MAX_BACKOFF: std::time::Duration = std::time::Duration::from_secs(300);

    pub(crate) fn failed(&mut self, now: tokio::time::Instant) {
        self.failures = self.failures.saturating_add(1);
        let backoff = Self::FIRST_BACKOFF
            .saturating_mul(1 << (self.failures - 1).min(16))
            .min(Self::MAX_BACKOFF);
        self.retry_at = Some(now + backoff);
    }
}

// The pipeline engine. Owns the scheduler loop and drives work through
// download → decode → commit → verify → repair → extract stages.
pub struct Pipeline {
    _control_runtime: queue::RuntimeGuard,
    // Broadcasts pipeline events to subscribers (API, journal, etc).
    pub event_tx: broadcast::Sender<PipelineEvent>,
    // NNTP client for fetching articles.
    pub nntp: Arc<NntpClient>,
    // Runtime tuner for adaptive concurrency.
    pub tuner: RuntimeTuner,
    // The operator's hardware profile, or the recommendation standing in
    // for one never chosen. In force whenever no schedule rule is.
    pub configured_hardware_profile: crate::runtime::HardwareProfile,
    // The profile the schedule has in force over the operator's choice, as
    // the schedule asked for it. It governs only while this machine can
    // honour it.
    pub(super) scheduled_hardware_profile: Option<crate::runtime::HardwareProfile>,
    // Whether the saved WebRTC setting is on, so the tuning counts WebRTC's
    // memory.
    pub webrtc: bool,
    // Shared atomic metrics.
    pub metrics: Arc<PipelineMetrics>,
    // Per-job state.
    pub jobs: HashMap<JobId, JobState>,
    // The graph runtime of each job holding its articles, given when they
    // are built.
    pub graph_jobs: scan_inputs::GraphJobs,
    // The graph runtimes of jobs that dropped their articles while something
    // of them was still out on a thread: each is stopped, and kept only until
    // the last of its mail is heard.
    pub retiring_graph_jobs: HashMap<JobId, graph::job::GraphJob>,
    // The jobs whose working directory an activation is moving under the
    // intermediate folder, each with that activation's number. No other
    // activation is sent for one until that reply is heard, so one move at a
    // time has the directory. The watch is shared with the move's guard,
    // which lets a job cancelled meanwhile go once the move is done.
    pub(super) moving_jobs: HashMap<JobId, (u64, Arc<activation::MoveWatch>)>,
    // The repair slots graph jobs share, and what each job's recovery
    // objects said when it last advanced.
    pub graph_status: graph::status::GraphStatus,
    // The holds accountant every graph job's namespaces share, so the
    // budgets bound the process, not each job.
    pub graph_holds: Arc<weaver_graph::holds::HoldsAccountant>,
    // The decode pool every graph job's engine runs share, apart from the
    // holds, sized to the hardware profile in force.
    pub graph_decode: Arc<graph::engine::DecodePool>,
    // Where the engines graph jobs run say what they found.
    pub graph_runs: graph::engine::RunMail,
    // The jobs outside the pipeline whose runs speak on that mail too.
    pub graph_outside: Arc<graph::engine::Outside>,
    // Where a test hears the turn stamp as the select arm handling graph mail
    // left it, so the stamp of a turn woken by that mail can be pinned.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(super) graph_mail_stamps: Option<
        tokio::sync::mpsc::UnboundedSender<
            weaver_server_base::operations::instrumentation::PipelineTurnReading,
        >,
    >,
    // Each graph job's health probe, and where its rounds say what they
    // found.
    pub(super) post_probes: post_health::Probes,
    pub nzb_admitted: HashSet<JobId>,
    pub(crate) nzb_seen: HashSet<JobId>,
    // The jobs whose rows ask for their folder to be renamed, each with its
    // backoff after a failed rename.
    pub(crate) pending_renames: HashMap<JobId, RenameRetry>,
    // The ids a walk found gone from the queue while their work was still
    // in flight. Each turn looks at these alone, and forgets each once its
    // work drains.
    pub(crate) nzb_retired_busy: HashSet<JobId>,
    pub(crate) nzb_pause_releases: HashSet<JobId>,
    // The paused jobs whose resume waits for a download slot and is stored
    // already: each is written once, when the resume is asked for.
    pub(crate) resumes_stored: HashSet<JobId>,
    pub(crate) nzb_reprocess_pending: HashSet<JobId>,
    // The slots whose take or release is out on the writer, not yet
    // committed. Both count as held.
    pub(crate) nzb_admitting: HashSet<JobId>,
    pub(crate) nzb_releasing: HashSet<JobId>,
    // The jobs whose install reads are out.
    pub(crate) installing: HashSet<JobId>,
    // What the last walk over every queue row saw, and whether it left
    // anything for the next turn to look at again.
    pub(crate) queue_walk_mark: Option<nzb_admission::QueueWalkMark>,
    pub(crate) queue_walk_due: bool,
    // Restores are installed a batch a turn; while some still wait, the
    // loop's wait does not block, so dispatch and every ready event run
    // between batches.
    pub(crate) restores_waiting: bool,
    // When a restart's installs began, and how many have gone in since: the
    // pass is logged once, when the last restore is in.
    pub(crate) restore_pass: Option<(Instant, usize)>,
    // The queue window (`queue_window`): the jobs out of it, each with the
    // articles it still counts toward the queue's depth, and their sum.
    pub(crate) window_parked: HashMap<JobId, u64>,
    pub(crate) window_parked_articles: u64,
    // The runtime columns an installed job's active row is known to hold,
    // so leaving the window writes only what changed.
    pub(crate) window_stored: HashMap<JobId, completion::finalize::ActiveRuntimeValues>,
    // Jobs out of the window that a script's directives call back in.
    pub(crate) window_due: HashSet<JobId>,
    // Jobs out of the window whose rows could not be read back; a restart
    // reads them again.
    pub(crate) window_unreadable: HashSet<JobId>,
    // Each row's stored queue position as last written, loaded from the
    // database on the first order change.
    pub(crate) queue_positions: Option<HashMap<JobId, i64>>,
    // Set by a position write that did not commit: the positions above are
    // then not what the database holds, and the next order change reads
    // them back first.
    pub(crate) queue_positions_lost: Arc<std::sync::atomic::AtomicBool>,
    // The jobs the last dispatch pass checked for a changed hold, sorted.
    pub(crate) dispatch_hold_watch: Vec<JobId>,
    // Typed terminal provenance retained until the ordered history archive has
    // durably updated duplicate-promotion eligibility.
    pub(super) semantic_terminal_causes: HashMap<JobId, crate::jobs::SemanticTerminalCause>,
    // Per job, the servers refusing the login that an article every other
    // server answered not-found for was never asked of, by identity so a
    // change of the server list cannot point an entry at another server.
    // Written when such an article is booked, read when a failure for want
    // of articles is worded, dropped with the job, on cancel as at its end.
    pub(super) login_refusals: HashMap<JobId, Vec<weaver_nntp::pool::ServerIdentity>>,
    // The stage a failed job was in when it failed, kept until its history
    // row records the failure kind.
    pub(super) pipeline_failure_stages:
        HashMap<JobId, crate::post_processing::model::PipelineFailureStage>,
    // Job dispatch order (FIFO by submission). First Downloading job is active.
    pub(super) job_order: Vec<JobId>,
    // The whole queue's order, installed jobs and parked ones alike, as it
    // was last stored: a reorder among parked jobs is stored too.
    pub(super) stored_queue_order: Vec<JobId>,
    // Number of in-flight article downloads (primary + recovery).
    pub(super) articles_in_flight: usize,
    // Number of NNTP connection tasks currently fetching articles.
    pub(super) active_download_connections: usize,
    // Active connection lanes carrying completion-critical PAR2 work.
    pub(super) active_completion_critical_connections: usize,
    // Number of in-flight recovery downloads (subset of articles_in_flight).
    pub(super) active_recovery: usize,
    // Runtime-only per-server BODY depth explorers. Seeded from the persisted
    // depth on first observation; the measurements themselves never persist.
    pub(super) download_lane_runtime: DownloadLaneRuntimeState,
    // Refill requests the scheduler had nothing for yet, waiting for the
    // next wake or for their hold to run out.
    pub(super) held_download_refills: Vec<HeldDownloadRefill>,
    // A lane parked and its connection slot came back; the run loop owes a
    // dispatch pass.
    //
    // The loop turns once per pipeline event and dispatches at the top of the
    // turn, so a park observed part-way through a turn used to wait out the
    // rest of it — up to `DOWNLOAD_RESULTS_PER_TURN` awaited result ingests,
    // which measured as a median 340 ms and a worst case of 2.3 s before the
    // freed connection was handed back out. Setting this makes the park
    // itself the wake, with no timer to poll.
    pub download_dispatch_wake: bool,
    // The graph jobs that wait for room on a disk, which a reading of a disk
    // anyone waits on wakes in the order they began to wait.
    pub(super) disk_waiting: std::collections::BTreeSet<JobId>,
    // How many times a writer had begun to wait on the output and working
    // ledgers when the loop last looked: a count that moved means a job may
    // have begun to wait since.
    pub(super) disk_tickets_seen: [u64; 2],
    // How many times a disk anyone waits on had rung when the loop last
    // heard it: a count that moved means a reading came, or room was given
    // back, since.
    pub(super) disk_rings_seen: u64,
    // The jobs among `disk_waiting` a step left owing nothing with no run
    // live: they wake on the next turn whatever the disk reads. A turn
    // with none of them looks at no job.
    pub(super) disk_idle: std::collections::BTreeSet<JobId>,
    // A job the last walk would have started did not fit on the disk, or
    // the disk had no fresh reading: the disk's ledger is waited on, so its
    // readings and the promises given back ring, and one that may let a job
    // start brings the next walk.
    pub(super) admission_disk: weaver_server_disk::operations::start_rule::StartWait,
    // The jobs the last walk would have started but for the disk, and why.
    pub(super) disk_unadmitted: std::collections::BTreeMap<JobId, nzb_admission::DiskUnadmitted>,
    // What each job holding a slot was promised on the disk when it
    // started: still with the walk, or handed to its graph.
    pub(super) start_promises: HashMap<JobId, nzb_admission::StartPromise>,
    // The jobs a write found the disk full for: each fetches nothing until
    // a reading taken since shows room, and then runs on from its last
    // checkpoint.
    pub(super) full_disk: std::collections::BTreeMap<JobId, full_disk::FullDisk>,
    // The jobs let go whose final move goes on into the destination named,
    // started at the top of the next turn as a restart starts one.
    pub(super) full_disk_moves: Vec<(JobId, full_disk::Stage)>,
    // The wait of the history archives the database had no room for, on the
    // database's folder. None unless an archive is kept.
    pub(super) archive_wait: Option<full_disk::ArchiveWait>,
    // The removals of spool files a held job no longer reads, for a test to
    // wait on.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(super) full_disk_sweeps: Vec<tokio::task::JoinHandle<()>>,
    // A `RebuildNntp` has activated a new pool whose predecessor still holds
    // sockets at the provider. Fresh dials wait until the old generation has
    // drained: the provider counts both generations against one allowance,
    // so a dial now would be refused as over the limit and park the new pool
    // — a healthy server — for the whole holdoff window.
    pub(super) nntp_handoff_draining: bool,
    // Jobs currently inside an active article download pass.
    pub(super) active_download_passes: HashSet<JobId>,
    // Jobs that still have decode/write pipeline work after network downloads finished.
    pub(super) jobs_finalizing_download: HashSet<JobId>,
    // Released download results waiting to be committed into decode/write state.
    pub(super) pending_released_download_results_by_job: HashMap<JobId, usize>,
    // Estimated decoded/raw bytes held by released results that are not committed yet.
    pub(super) pending_released_download_result_bytes_by_job: HashMap<JobId, u64>,
    // In-flight article download count per job.
    pub(super) articles_in_flight_by_job: HashMap<JobId, usize>,
    // In-flight NNTP connection task count per job.
    pub active_download_connections_by_job: HashMap<JobId, usize>,
    // Completion-critical connection lanes per job. Kept separately from
    // article counts because pipelined lanes can carry several articles.
    pub(super) active_completion_critical_connections_by_job: HashMap<JobId, usize>,
    // In-flight article download count per file.
    pub(super) articles_in_flight_by_file: HashMap<NzbFileId, usize>,
    // In-flight decode task count per job.
    pub(super) active_decodes_by_job: decode::ActiveDecodes,
    // In-flight decode task count per file.
    pub(super) active_decodes_by_file: HashMap<NzbFileId, usize>,
    // Raw article bytes reserved until the actor consumes each decode result.
    pub(super) active_decode_bytes: HashMap<SegmentId, u64>,
    // Last time a job made observable progress in the download stage.
    pub(super) job_last_download_activity: HashMap<JobId, Instant>,
    // Delayed retry tasks that have been scheduled but not yet re-queued.
    pub(super) pending_retries_by_job: HashMap<JobId, usize>,
    // Delayed retry tasks by exact segment.
    pub(super) pending_retries_by_segment: HashMap<SegmentId, usize>,
    // Runs of established-transport failures by exact segment. Transport
    // faults keep the article retry budget, so an article that breaks every
    // connection it is fetched on would otherwise retry forever — and, as the
    // highest-priority work, be every recovery probe of its server.
    pub(super) transport_failure_streaks: HashMap<SegmentId, TransportFailureStreak>,
    pub download_wait_by_job: HashMap<JobId, DownloadWaitStatus>,
    // The one terminal state each segment reached, and the only thing the
    // per-job failed-byte ledger is derived from.
    pub(in crate::pipeline) segment_terminal_states: HashMap<SegmentId, SegmentTerminalState>,
    // Each job's articles that will never arrive, this run's and those its
    // graph root was restored holding lost: what the feed weighs a post on.
    pub(in crate::pipeline) given_up: HashMap<JobId, post_health::GivenUp>,
    // What the claim census concluded for a job on its way out, keyed until
    // the terminal record has been written from it.
    pub terminal_reconciliations: HashMap<JobId, TerminalReconciliation>,
    // Files already counted into `weaver_files_missing_total`. A completion
    // check re-enters many times per job; this keeps the counter per-file
    // rather than per-check. Per-file, so the set is bounded by the job's
    // file count and never touched from a per-segment path.
    pub(in crate::pipeline) files_counted_missing: HashSet<NzbFileId>,
    // Work parked specifically on per-server quota capacity or policy changes.
    pub(super) server_quota_parked: HashSet<SegmentId>,
    // The egress each piece of work in `server_quota_parked` waits on, when
    // an egress download quota rather than a server quota parked it.
    pub(super) egress_quota_parked: HashMap<SegmentId, u32>,
    // Directory for active downloads (per-job subdirectories).
    pub intermediate_dir: Location,
    // Directory for completed downloads (category subdirectories).
    pub complete_dir: Location,
    // Legacy logical NZB path base retained for compatibility with existing rows and tests.
    pub(super) nzb_dir: PathBuf,
    // Jobs whose provider shares have moved since the last checkpoint.
    pub(super) dirty_server_attribution: HashSet<JobId>,
    // Jobs whose support facts changed since the last checkpoint.
    pub(super) dirty_support_facts: HashSet<JobId>,
    // Jobs an article decoded for since their report was last published.
    // The snapshot tick publishes each once, however many articles decoded.
    pub(super) reports_due: HashSet<JobId>,
    pub(super) server_attribution_checkpoint_at: Instant,
    // Forces the PAR2 ignore-extension list for a test, so the "override
    // disables it" case can be exercised without mutating a process-global
    // environment variable while other tests are running.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(super) par2_ignore_extensions_override: Option<Vec<String>>,
    // Undecoded article bodies waiting for a decode slot. Only tests hand
    // the pipeline an undecoded body; the download lanes decode inline.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(super) pending_decode: VecDeque<PendingDecodeWork>,
    // Jobs that should re-enter completion/post-processing on the next loop pass.
    pub pending_completion_checks: VecDeque<JobId>,
    // Presence gates every attempt to resume a partially restored job.
    pub blocked_restores: HashMap<JobId, crate::jobs::handle::RestoreJobRequest>,
    // The jobs whose work crashed the daemon on its last run, each parked
    // paused as it installs instead of being restored into the same panic.
    pub(crate) crash_marks: weaver_server_base::runtime::panic_trap::CrashMarks,
    // Jobs installed mid-move, whose move resumes once their install batch
    // is in place.
    pub(crate) moves_to_resume: Vec<JobId>,
    // Jobs installed mid-send, whose send goes on once their install batch
    // is in place.
    pub(crate) sends_to_resume: Vec<JobId>,
    pub(crate) share_sends: share_send::ShareSends,
    // Channels for pipeline stage results. Every article now arrives as a
    // download lane event; the sender is held so the receiver stays open,
    // and tests still feed results through it.
    #[cfg_attr(
        not(all(feature = "pipeline-test-fixtures", not(test))),
        allow(dead_code)
    )]
    pub(super) download_done_tx: mpsc::Sender<DownloadResult>,
    pub(super) download_done_rx: mpsc::Receiver<DownloadResult>,
    pub(super) download_refill_tx: mpsc::Sender<DownloadLaneRefillRequest>,
    pub(super) download_refill_rx: mpsc::Receiver<DownloadLaneRefillRequest>,
    pub(super) download_lane_parked_tx: mpsc::Sender<DownloadLaneParked>,
    pub(super) download_lane_parked_rx: mpsc::Receiver<DownloadLaneParked>,
    pub(super) owned_download_lane_event_tx: mpsc::Sender<OwnedDownloadLaneEvent>,
    pub(super) owned_download_lane_event_rx: mpsc::Receiver<OwnedDownloadLaneEvent>,
    pub(super) owned_download_lane_pool: download::owned_lane::OwnedDownloadLanePool,
    // Only the test-only decode of an undecoded body sends here. Production
    // holds the sender so the receiver stays open and never yields.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) decode_done_tx: mpsc::Sender<DecodeDone>,
    pub(super) decode_done_rx: mpsc::Receiver<DecodeDone>,
    // Channel through which due retries re-enter the pipeline loop.
    pub(in crate::pipeline) retry_tx: mpsc::Sender<RetryWork>,
    pub(in crate::pipeline) retry_rx: mpsc::Receiver<RetryWork>,
    // Pipeline-owned infrastructure retries, drained in deadline batches.
    pub(in crate::pipeline) infrastructure_retries:
        infrastructure_retry::InfrastructureRetryQueue<RetryWork>,
    // Monotonic NNTP pool generation, bumped on every `RebuildNntp`. Server
    // indices in `DownloadWork::exclude_servers` are only meaningful within
    // the generation they were computed under; delayed retries carry the
    // generation they were scheduled under so stale indices can be dropped
    // when they re-enter after a rebuild.
    pub pool_generation: u64,
    // The layouts of recent pool generations, to carry a set of servers
    // taken under one of them to the current pool.
    pub(in crate::pipeline) pool_layouts: PoolLayouts,
    // Per-server article attempt counters for the active NNTP generation,
    // indexed by runtime `server_idx`.
    //
    // Held as a plain `Vec` with no lock: the completion path indexes it
    // directly and only ever does `Relaxed` `fetch_add`s through the `Arc`s.
    // It is rebuilt exactly when a new NNTP generation is activated, from
    // `metrics.server_metrics`, which re-uses the counters of any stable
    // server id it has already seen so lifetime totals survive a config
    // reload. A stale generation may hand us an out-of-range index; the
    // completion path bounds-checks and skips.
    pub(super) server_counters:
        Vec<Arc<weaver_server_base::operations::instrumentation::ServerCounters>>,
    // Wall-clock start of each in-flight job stage, keyed by `(job, stage)`.
    //
    // Per-job, not per-segment: a job passes through each stage at most a
    // handful of times, so a `HashMap` here costs nothing measurable and never
    // appears on an article path.
    pub(super) job_stage_started_at: HashMap<
        (
            JobId,
            weaver_server_base::operations::instrumentation::JobStageKind,
        ),
        Instant,
    >,
    // The generation whose predecessor pool finished draining; see
    // `nntp_handoff_draining`.
    pub(super) nntp_handoff_drained_tx: mpsc::Sender<u64>,
    pub(super) nntp_handoff_drained_rx: mpsc::Receiver<u64>,
    // Channel for background final-move results.
    pub(super) job_activated_tx: mpsc::Sender<activation::JobActivated>,
    // Where the database answers the turn: see [`db_reply`].
    pub(super) db_reply_tx: mpsc::UnboundedSender<db_reply::DbReply>,
    pub(super) db_reply_rx: mpsc::UnboundedReceiver<db_reply::DbReply>,
    pub(super) job_activated_rx: mpsc::Receiver<activation::JobActivated>,
    // Channel for local files adopted from an existing directory.
    pub(super) adopted_tx: mpsc::Sender<adoption::AdoptedMessage>,
    pub(super) adopted_rx: mpsc::Receiver<adoption::AdoptedMessage>,
    // Pending check-file / sampled-article verification before disk adoption.
    pub(super) adoption_pending: HashMap<JobId, adoption::AdoptionPending>,
    // Active disk readers and adopted-file ownership per job.
    pub(super) adopted_readers: HashMap<JobId, adoption::AdoptedReaderState>,
    // Per active job, the files whose articles in hand are slices streamed
    // from disk: such a file never takes a real article beside them. It
    // rides the job's checkpoint, so a restore knows it too.
    pub(super) adopted_files: HashMap<JobId, std::collections::BTreeSet<u32>>,
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub adoption_test_hook: Option<adoption::AdoptionTestHook>,
    pub(super) move_done_tx: mpsc::Sender<MoveToCompleteDone>,
    pub move_done_rx: mpsc::Receiver<MoveToCompleteDone>,
    // Channel for failed jobs whose working directory was released.
    pub(super) failed_release_tx: mpsc::Sender<FailedJobReleased>,
    pub failed_release_rx: mpsc::Receiver<FailedJobReleased>,
    pub(super) terminal_post_processing_done_tx: mpsc::Sender<TerminalPostProcessingEvent>,
    pub terminal_post_processing_done_rx: mpsc::Receiver<TerminalPostProcessingEvent>,
    pub(super) script_effects_rx: tokio::sync::watch::Receiver<()>,
    pub(super) terminal_post_processing_executor:
        crate::post_processing::executor::PostProcessingExecutor,
    pub(super) inflight_terminal_post_processing: HashSet<JobId>,
    pub(super) queue_script_waiters: HashSet<JobId>,
    pub(super) queue_scripts_completed: HashSet<JobId>,
    // Jobs kept from downloading while a blocking instance runs on their
    // arrival.
    pub(super) added_script_holds: HashSet<JobId>,
    pub script_data_dir: PathBuf,
    pub(super) terminal_post_processing_cancellations:
        HashMap<JobId, tokio::sync::watch::Sender<bool>>,
    // The holds the pipeline last put in force from the queue: whether
    // downloads are held, and who holds them.
    pub(super) applied_holds: crate::jobs::HoldSet,
    pub(super) applied_random_read_iops: Option<f64>,
    pub(super) applied_sequential_write_mbps: Option<f64>,
    // Whether a finished job's files are listed for cross-seeds, as the
    // settings last read said.
    pub(super) lists_cross_seed_sources: bool,
    pub(super) applied_storage_classification: Option<(
        weaver_server_base::runtime::system_profile::StorageKind,
        weaver_server_base::runtime::system_profile::FilesystemType,
    )>,
    // The memory tier's base size the backlog limits are sized on, kept to
    // size them again when the storage class is learned after start-up.
    pub(super) backlog_base_bytes: usize,
    // Estimated bytes charged to the speed limiter for in-flight downloads.
    pub(crate) rate_limit_reservations: HashMap<SegmentId, u64>,
    // The operator's global bandwidth limits.
    pub(super) configured_bandwidth: crate::proxies::Bandwidth,
    // The global limits a schedule rule has in force, if one does.
    pub(super) scheduled_bandwidth: Option<crate::proxies::Bandwidth>,
    // The split a schedule rule has in force over the operator's, if one does.
    pub(super) scheduled_split: Option<crate::bandwidth::BandwidthSplit>,
    // Effective bandwidth rate limiter.
    pub(super) rate_limiter: TokenBucket,
    // When the usenet/torrent split last measured, and the usenet bytes
    // counted by then.
    pub(super) split_sampled: Option<(tokio::time::Instant, u64)>,
    // What the split measured over its last tick, which the shares follow
    // until the next.
    pub(super) split_tick: crate::bandwidth::SplitTick,
    // The split's rates in force.
    pub(super) split_applied: crate::bandwidth::SplitRates,
    // The lowest rate each side was held to since the split last measured:
    // what a side measured against it pressed, a change of the cap within
    // the tick included.
    pub(super) split_held: crate::bandwidth::SplitRates,
    // Max pending segments per write reorder buffer (memory-adaptive).
    pub(super) write_buf_max_pending: usize,
    // Max in-memory raw article bytes queued or active for decode.
    pub(super) decode_backlog_budget_bytes: usize,
    // Max in-memory decoded bytes parked outside the volume writers (UU
    // and unanchored parks). What waits on a volume has that volume's own
    // limits instead (`download::volume_pace`).
    pub(super) write_backlog_budget_bytes: usize,
    // Whether raw decode backlog is in a hard-pressure drain cycle.
    pub(super) download_decode_hard_pressure_latched: bool,
    // Whether decoded write backlog is in a hard-pressure drain cycle.
    pub(super) download_write_hard_pressure_latched: bool,
    // Start time of the current hard pressure stall, if downloads are blocked.
    pub(super) download_pressure_hard_stall_started_at: Option<Instant>,
    // Next time soft byte pressure may issue a replacement article.
    pub(super) download_pressure_soft_dispatch_after: Option<Instant>,
    // Whether the last dispatch pass was held back by a gate that lifts with
    // time alone (a schedule window, the rate limiter, a download quota,
    // byte pressure) or found eligible work it could not place, so the idle
    // tick must try again. Without it nothing would wake dispatch when such
    // a gate lifts.
    pub(super) download_dispatch_retry: bool,
    // Whether the last metrics refresh still showed a non-zero rate. The
    // rate windows only move when sampled, so the fast tick runs until the
    // gauges read zero.
    pub(super) metrics_rates_moving: bool,
    // Entries in `phase_progress` for a phase other than the download,
    // kept so liveness is a comparison rather than a walk of every job's
    // phases.
    pub(super) post_download_phases: usize,
    // Whether nothing has happened since the last state reconcile, so the
    // next one would find exactly what the last one did.
    pub(super) reconcile_clean: bool,
    // What each reconcile candidate looked like when its completion check
    // was last scheduled by the reconcile; an unchanged job is not checked
    // again.
    pub(super) reconcile_signatures: HashMap<JobId, (u64, u64, u64, usize, usize)>,
    // Per-job delay after restart-durable-lead throttling parks primary work.
    pub(super) download_restart_durable_lead_retry_after: HashMap<JobId, Instant>,
    // The one over-limit article reserved until its result is processed or returned.
    pub checkpoint_progress_articles: HashMap<JobId, (u64, SegmentId)>,
    // The bytes still to come and the bytes wanted of each paused job, as its
    // graph root last said them before its articles were released, so a
    // paused job reports the figures it stopped at.
    pub(super) released_remaining: HashMap<JobId, (u64, u64)>,
    pub(super) download_lane_owners: HashMap<u64, DownloadLaneOwner>,
    // Set by the download-dispatch test fixtures: every dispatch pass and
    // every lane result batch then checks that the in-flight gauges are what
    // the lane records hold (see `Pipeline::audit_lane_holdings`).
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(super) audit_lane_holdings: bool,
    // Where a test stops this pipeline's moves of working folders.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(super) move_gates: activation::MoveGates,
    // When each deferred job's articles become old enough to fetch.
    //
    // Absent means the question has not been asked yet or was answered
    // "eligible" — see [`Pipeline::propagation_hold_until`], which is where the
    // answer is computed and cached as a monotonic deadline plus a stable
    // epoch-millisecond timestamp for clients. The dispatch gate and run-loop
    // sleep use the monotonic deadline, so eligibility wakes without polling.
    pub(super) propagation_ready_at: HashMap<JobId, (Instant, i64)>,
    // Configured minimum post age, updated through the scheduler command channel.
    pub(super) propagation_delay: Duration,
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(super) propagation_delay_forced: Option<Duration>,
    // How deep the unservable-article booking is nested in itself now, and
    // the deepest it has been.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(super) unservable_booking_depth: (usize, usize),
    // Every message-id an article spent, in the order spent.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub(super) spent_message_ids: Option<Vec<String>>,
    // Queued articles the dispatch-hold reason has read.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub dispatch_hold_items_examined: std::sync::atomic::AtomicUsize,
    // Exclusion sets the login-refusal wait has asked about.
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    pub login_refusal_sets_examined: std::sync::atomic::AtomicUsize,
    // Last time we logged a queued/no-active-download liveness stall.
    pub(super) last_download_dispatch_stall_log_at: Option<Instant>,
    // When the dispatch pass first found queued work and nothing in flight,
    // in the run of such passes going on now; `None` outside one. The
    // liveness line speaks only once such a run has lasted
    // `DOWNLOAD_DISPATCH_STALL_LOG_INTERVAL`, so the passes right after an
    // add or a restart, before the job's volume is sized, say nothing.
    pub(super) download_dispatch_liveness_since: Option<Instant>,
    // The last pass that found queued work with nothing in flight explained:
    // held back by a gate (the rate limit, byte pressure), every server
    // filled by posting, or a wait found when a stall clock came due. The
    // liveness line, the kick and the release each wait for a whole window
    // of their own after it, so an explained wait that ends between two
    // due points does not count toward the window it ended in.
    pub(super) download_dispatch_explained_at: Option<Instant>,
    // The dispatch stall the watchdog is timing toward a kick or a release.
    pub(super) download_dispatch_stall: Option<download::DispatchStallWatch>,
    // The available fill servers of the dispatch attempt running now, in
    // its order; `None` outside one. Read by the rotation hint, which keeps
    // an article off its hinted server only while one of these could take it.
    pub(super) download_pass_fill_servers: Option<weaver_nntp::ServerSet>,
    // The servers the last dispatch pass found filled by posting: no free
    // permit, no idle download lane, and a posting lane holding a permit.
    // Read once per pass; a job's wait and the stall watchdog test their
    // own servers against it until the next pass.
    pub(super) download_pass_posting_filled: weaver_nntp::ServerSet,
    // Download lanes told to yield their connection to a post waiting for a
    // permit of their server, by lane, with that server. A lane here is given
    // no work at its refills and parks once its pipe is dry; it leaves when
    // its park is heard or the post no longer needs it. At most one per
    // connection, and empty while no post waits.
    pub(super) download_lanes_yielding_to_posts: HashMap<u64, usize>,
    // The provider policy sampled once at the top of the dispatch pass running
    // now, read by every candidate of the pass; `None` outside one.
    pub(super) download_pass_provider_policy:
        Option<Arc<weaver_nntp::provider_policy::ProviderPolicy>>,
    // Whether the stall watchdog escalates (kick, then release). Read once
    // from `WEAVER_DOWNLOAD_STALL_RECOVERY` at construction; on by default.
    pub(super) download_stall_recovery: bool,
    // Retry-storm window: when it opened, and the retry and download counts
    // it opened with. A pipeline that retries without ever finishing an
    // article is as stalled as one with no active downloads, but it looks
    // busy from every gauge the stall log reads, so it gets its own window.
    pub(super) download_retry_storm_window: Option<(Instant, u64, u64)>,
    // The storm under way, if one is: when the window that found it closed,
    // and the retry and download counts at that moment. The storm is warned
    // about once as it starts and noted once as it ends, never per window.
    pub(super) download_retry_storm: Option<(Instant, u64, u64)>,
    // Rate limiter, per job, for the owned blocking lane acquire warning.
    pub(super) owned_lane_acquire_failure_log_throttle: download::JobLogThrottle,
    // Rate limiter, per job, for the "a pass found this job ineligible"
    // warning. Every dispatch wake re-visits every job, so this one fires as
    // fast as the actor is woken until the job leaves the phase it is in.
    pub(super) dispatch_ineligible_log_throttle: download::JobLogThrottle,
    // Rate limiter, per job, for the line naming a job the admission walk
    // keeps from starting for the disk.
    pub(super) disk_unadmitted_log_throttle: download::JobLogThrottle,
    // Rate limiter for the one warning about jobs waiting for a slot while
    // no job holding one downloads.
    pub(super) dispatch_slot_wait_log_throttle: weaver_log_throttle::KeyedThrottle<()>,
    // Last time an owned blocking lane failed to be acquired at all, warned
    // about or not. The under-cap report below is gated on it: lanes below
    // their cap are only a fault when a lane actually failed to open.
    pub(super) last_owned_lane_acquire_failure_at: Option<Instant>,
    // When the servers were first seen below their configured connection cap
    // while work was queued, and whether that underfill has been reported.
    // Cleared as soon as a pass finds the lanes filled or the queue empty, so
    // only a *sustained* underfill is logged, once as it starts and once as
    // it ends.
    pub(super) download_lanes_under_cap_since: Option<Instant>,
    pub(super) download_lanes_under_cap_reported: bool,
    // Current in-memory decoded backlog retained for sequential write ordering.
    pub(super) write_buffered_bytes: usize,
    // Current in-memory decoded segment count retained for sequential write ordering.
    pub(super) write_buffered_segments: usize,
    // Disk-backed uuencode parts waiting for their missing prefix.
    pub(super) uu_spooled_bytes: usize,
    // Disk-backed uuencode segment count waiting for their missing prefix.
    pub(super) uu_spooled_segments: usize,
    // Every UU part held ahead of its cursor, regardless of storage form.
    //
    // This bounds map and temporary-path overhead even when decoded bytes are
    // tiny.
    pub(super) uu_parked_segments: usize,
    // Aggregate disk-backed UU byte admission limit.
    pub(super) uu_spool_max_bytes: usize,
    // Aggregate ahead-of-cursor UU entry admission limit.
    pub(super) uu_spool_max_segments: usize,
    // Per-file bound on the uuencode reorder park. A uuencode file is placed
    // strictly in ordinal order, and with several lanes each fetching its
    // own run of the file the parts furthest from the cursor arrive first
    // and stay parked until every lane behind them has drained. That is the
    // aggregate spool's budget to hold, so the bound is the same number; it
    // must never be the yEnc reorder depth, which is sized for a window of a
    // few articles and displaces a long file's tail on every pass.
    pub(super) uu_park_max_segments: usize,
    // Free space preserved on the intermediate filesystem while spilling UU.
    pub(super) uu_spool_min_free_bytes: u64,
    // The spool filesystem's latest free-space reading, from the
    // intermediate root's sampler. Never probes on the pipeline task.
    pub(super) uu_spool_capacity: crate::operations::CapacityReader,
    // Spills admitted against the current reading, so a burst between
    // refreshes cannot each see the same headroom.
    pub(super) uu_spool_debits: crate::operations::CapacityDebits,
    // One background free-space sampler per configured root. Everything on
    // the pipeline that gates work on free space reads these readings.
    pub storage_capacity: Arc<crate::operations::StorageCapacity>,
    // The writer threads of the volumes graph jobs write to, what one says
    // when dispatch should look again (a volume fell below the line it
    // was stopped at, or an operation failed), and whether a job was
    // refused dispatch because a volume held its budget of bytes.
    pub volume_writers: Arc<crate::pipeline::graph::disk::PipelineWriters>,
    pub volume_rooms: tokio::sync::mpsc::UnboundedReceiver<()>,
    pub(super) volume_budget_held: std::sync::atomic::AtomicBool,
    // Which volumes held dispatch for their write buffer in most of the
    // last seconds, and what of that was last published for requests.
    pub(super) disk_vote: crate::pipeline::disk_vote::DiskVote,
    pub(super) disk_limits: Arc<crate::pipeline::disk_vote::DiskLimits>,
    // The barriers each job listed as still writing out asked to be told
    // of, one set per listed job, and what rings when they return: the
    // room channel the volumes' writers already ring.
    pub(super) disk_tells:
        HashMap<JobId, Vec<weaver_server_disk::operations::disk::writer::Barrier>>,
    pub(super) disk_tell: tokio::sync::mpsc::UnboundedSender<()>,
    // The clock the shutdown settle of the volume writers goes by, and how
    // long a volume may stand still before it is left behind. The machine's
    // clock outside tests; a test may put one it moves by hand here.
    pub shutdown_settle: weaver_server_disk::operations::disk::writer::SettleBound,
    // What queues each volume's first write-rate probe on its writer, once.
    pub volume_probes: Arc<crate::pipeline::graph::disk::VolumeProbes>,
    // The keeper of every volume's buffer limits.
    pub volume_buffers: Arc<crate::operations::VolumeBuffers>,
    // For each job with released results waiting for the loop: their bytes,
    // counted as arrived on each volume they are held on.
    pub volume_arrived_by_job: HashMap<JobId, crate::pipeline::download::VolumeHolds>,
    // For each job with articles leased to lanes: their bytes, reserved on
    // the volume each lands on (`Reservation::reserve`). Each article is
    // reserved once, as it is leased, and given back once, as it leaves its
    // lane's record however it ends (`note_lane_work_left`).
    pub(super) volume_reserved_by_job: HashMap<JobId, crate::pipeline::download::VolumeHolds>,
    // Released results whose bytes land on a volume that had no room for
    // them, kept per job in the order they came until that volume has room
    // (`ParkedResults`); and whether a volume may have room since.
    pub(super) parked_download_results: crate::pipeline::download::ParkedResults,
    pub(super) parked_results_room: bool,
    // What decode windows took from each disk they go on, for every graph
    // job together.
    pub(super) window_ledgers: weaver_server_disk::scratch::ScratchLedgers,
    // Largest refused UU spill. Dispatch preserves cursor progress until
    // this many bytes can be parked in memory or admitted to the spool.
    pub(super) uu_spool_blocked_spill_bytes: Option<usize>,
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    // Test-only free-space reading; `Some(None)` exercises a filesystem that
    // has never produced a reading.
    pub(super) uu_spool_available_bytes_for_test: Option<Option<u64>>,
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    // Test-only: a health probe batch waits for a seat on this server.
    pub(super) probe_waits_on_for_test: Option<usize>,
    // Sequential-assembly state for uuencode files, created on the first
    // uuencode part of a file and dropped with that file's write buffer.
    pub(super) uu_files: scan_inputs::UuFiles,
    // How often each uuencode segment has been displaced by park pressure and
    // requeued while its file's cursor stood still, paired with the cursor
    // position that count was taken at. Purely a livelock bound — deliberately
    // NOT the decode-failure counter, because park pressure is an ordering
    // condition and must never spend a segment's retry budget; and the count
    // restarts whenever the cursor has moved, because a displacement behind a
    // moving cursor is progress, not a cycle.
    pub(super) uu_park_requeues: HashMap<SegmentId, (u32, u32)>,
    // Articles that declared no usable start and arrived before the ordinal
    // they follow, held decoded until that ordinal is placed. Their bytes are
    // charged to the write-buffer ledger while they wait in memory, and to
    // the spool's once their paused job spills them.
    pub(super) unanchored_parked: UnanchoredPark,
    // Aggregate bound on the articles held above, in memory or spilled. Bytes
    // alone do not bound it: an article can decode to almost nothing, and
    // each held one keeps its decode result. It is the uuencode park's
    // aggregate entry bound, kept apart from it and from the write backlog.
    pub(super) unanchored_park_max_parts: usize,
    // How often each article that declared no usable start has been sent back
    // for the ordinal before it because the park above had no room for it,
    // paired with how many ordinals of its file were placed when that count
    // was taken. Like the park counter above, a livelock bound and never a
    // retry budget: the bytes are not at fault, and the count restarts
    // whenever the file has placed another part.
    pub(super) unanchored_requeues: HashMap<SegmentId, (u32, usize)>,
    // Ordinals that reached a terminal state while their damaged bytes stayed
    // on disk, and that something parked above is waiting to start after.
    // Booking a terminal state cannot write a part, so the release runs at the
    // next seam that can.
    pub(super) pending_unanchored_release: Vec<SegmentId>,
    // Tracks decode failure retries per segment. When yEnc decode fails (CRC/size
    // mismatch), the segment is re-downloaded. After `MAX_SEGMENT_RETRIES` decode
    // failures, the segment is marked permanently failed.
    pub(super) decode_retries: HashMap<SegmentId, u32>,
    // Transient byte-progress state for active user-visible phases.
    pub(super) phase_progress: HashMap<(JobId, JobPhase), progress::JobPhaseRuntime>,
    // Cached per-job retention exclusions (pool server indices whose
    // retention window is older than the job). TTL'd; cleared on NNTP
    // client rebuilds and job removal. Behind a lock so a read-only pass
    // refreshes it in place; only the pipeline's own turn takes it.
    pub(super) job_retention_exclude_cache:
        std::sync::Mutex<HashMap<JobId, (Instant, weaver_nntp::ServerSet)>>,
    // Rate limiter, per job, for the "no eligible news server" warning.
    pub(super) no_eligible_server_warn_throttle: download::JobLogThrottle,
    // Rate limiter, per job, for BODY work waiting on local lane capacity.
    //
    // Kept apart from the warning above: the two answer different questions,
    // and one window shared between them let the benign report hide the one
    // that says the servers are unusable.
    pub(super) body_lane_capacity_log_throttle: download::JobLogThrottle,
    // Rate limiter, per job, for representative NNTP BODY fetch failures at
    // info level.
    pub(super) body_fetch_failure_log_throttle: download::JobLogThrottle,
    // Rate limiter, per job and kind, for the warnings one article raises.
    pub(super) article_warning_log_throttle:
        weaver_log_throttle::KeyedThrottle<(JobId, download::ArticleWarning)>,
    // Jobs currently performing their final move into the complete directory.
    pub inflight_moves: HashSet<JobId>,
    // Failed jobs whose working directory is being released; each records
    // its history when the release comes back.
    pub releasing_failed_jobs: HashSet<JobId>,
    pub pending_graph_terminals: HashMap<JobId, health::PendingGraphTerminal>,
    // Final moves admitted after the post-processing hold is lifted.
    pub(super) deferred_moves: HashSet<JobId>,
    // Jobs whose delivery waits for a volume's writer, with the barrier it
    // waits on: the last of their file operations to return, or a failed
    // one's report. The mail that says the barrier returned, or the report,
    // starts the delivery again; mail of the job's other file operations
    // does not.
    pub moves_awaiting_disk: HashMap<JobId, crate::pipeline::graph::disk::JobBarrier>,
    // Complete destinations reserved for in-flight moves so concurrent jobs do not collide.
    pub(super) reserved_complete_destinations: HashMap<JobId, Location>,
    // The renames the final move made in a job's delivery, kept until its
    // history row is written: the files it left not whole are listed under
    // the names they have.
    pub(super) delivery_renames: HashMap<JobId, Vec<crate::ingest::FileRename>>,
    // The whole files a job's failed final move did not deliver, by their
    // names in the delivery, kept until its history row is written.
    pub(super) undelivered: HashMap<JobId, HashSet<String>>,
    // Shared state for control plane reads (API handlers read without channel round-trip).
    pub shared_state: SharedPipelineState,
    // SQLite database for durable history.
    pub db: crate::Database,
    // Tracks detached `db_fire_and_forget` writes so shutdown `drain` can join
    // them (bounded) instead of dropping in-flight writes. `db_fire_and_forget`
    // only has `&self`, so the JoinSet lives behind a shared mutex; the lock is
    // only ever held to spawn/drain, never across an await.
    pub(super) fire_and_forget_tasks: Arc<std::sync::Mutex<tokio::task::JoinSet<()>>>,
    // Shared config for runtime category lookups (dest_dir overrides).
    pub config: crate::settings::SharedConfig,
    // What the hardware profile in force grants graph work as it starts:
    // the low-priority post-processing pool repairs run inside, niced on
    // Unix so the OS scheduler prefers download/decode threads when CPU is
    // contended, and the budgets of a run and a repair.
    pub(super) graph_hardware: crate::pipeline::graph::hardware::Hardware,
    // Environment-derived, always-on extraction ceilings.
    pub(super) extraction_limits: Arc<ExtractionLimits>,
    // What every job holding its articles is charged for them, from the
    // moment they are built until the job leaves the pipeline.
    pub(super) job_article_memory: HashMap<JobId, ProcessMemoryPermit>,
    // The number the next read of a job's articles is told by.
    pub(super) next_activation: u64,
    // The jobs next up, their article lists read ahead: see [`next_up`].
    pub(super) next_up: next_up::NextUp,
    // Paused jobs still holding their articles while what was out for them
    // on a connection or in the decoder comes back.
    pub(super) parking_jobs: HashSet<JobId>,
    // Parked jobs whose held parts are still in memory, to spill to their
    // spool on the next turn.
    pub(super) spilling_jobs: HashSet<JobId>,
    pub(super) repeated_articles: HashMap<JobId, Arc<download::repeated::RepeatedArticles>>,
    // Shared allowance for scheduling, repair metadata, and extraction decoders.
    pub(super) process_memory_budget: Arc<ProcessMemoryBudget>,
}

#[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
#[doc(hidden)]
pub mod tests;
