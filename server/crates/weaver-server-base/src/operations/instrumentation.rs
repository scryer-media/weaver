// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Observability collection primitives shared by the pipeline, the database
// runtime and the HTTP surface.
//
// Everything here obeys one rule: **instrumentation must never compromise the
// hot path.** Concretely that means the types used on per-segment, per-article
// and per-byte paths ([`AtomicHistogram`], [`ServerCounters`]) only ever
// perform `Relaxed` atomic loads/stores/`fetch_add`s. They allocate nothing,
// format nothing, take no lock and read no clock. Anything that needs a map, a
// lock or an allocation is confined to low-frequency events (a job submitted,
// a verification finished, an NNTP runtime activation) or to scrape time.
//
// The 100 ms [`crate::MetricsSnapshot`] tick is deliberately untouched: none of
// these values are copied into it. Readers pull them on demand through the
// snapshot accessors at the bottom of this module, which is where the `Vec`
// allocations live.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use serde::Serialize;

use crate::sql_engine::SqlEngine;
// ---------------------------------------------------------------------------
// Histograms
// ---------------------------------------------------------------------------

// Maximum number of finite bucket bounds an [`AtomicHistogram`] accepts. The
// bucket array is one longer to hold the `+Inf` overflow bucket. Keeping this
// a small constant lets `observe` be a fixed-cost linear scan with no
// allocation and no indirection beyond the `&'static [f64]` bounds slice.
pub const HISTOGRAM_MAX_BUCKETS: usize = 16;

// Lock-free, allocation-free duration histogram with `const` bucket bounds.
//
// Hot-path contract: [`AtomicHistogram::observe`] does a linear scan over at
// most [`HISTOGRAM_MAX_BUCKETS`] `f64` comparisons followed by exactly three
// `Relaxed` `fetch_add`s. It never allocates, never locks and never reads a
// clock — the caller supplies a `Duration` that some existing measurement on
// that path already produced.
//
// The running sum is kept in **nanoseconds** in a `u64`, which saturates after
// ~584 years of accumulated observed time; a process that reaches that has
// bigger problems than a skewed average. No float is ever stored in an atomic:
// the conversion to seconds happens once, at snapshot time.
#[derive(Debug)]
pub struct AtomicHistogram {
    bounds: &'static [f64],
    counts: [AtomicU64; HISTOGRAM_MAX_BUCKETS + 1],
    sum_nanos: AtomicU64,
    count: AtomicU64,
}

impl AtomicHistogram {
    // Build a histogram over `bounds` (upper-inclusive, in seconds, ascending).
    //
    // # Panics
    // Panics if `bounds` is longer than [`HISTOGRAM_MAX_BUCKETS`]. Bounds are
    // `&'static` compile-time constants, so this can only fire in development.
    pub const fn new(bounds: &'static [f64]) -> Self {
        assert!(
            bounds.len() <= HISTOGRAM_MAX_BUCKETS,
            "histogram bounds exceed HISTOGRAM_MAX_BUCKETS"
        );
        Self {
            bounds,
            counts: [const { AtomicU64::new(0) }; HISTOGRAM_MAX_BUCKETS + 1],
            sum_nanos: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }

    // The finite upper bounds, in seconds.
    pub const fn bounds(&self) -> &'static [f64] {
        self.bounds
    }

    // Record one observation.
    //
    // Hot-path safe: bounded float compares plus three `Relaxed` `fetch_add`s.
    // No allocation, no lock, no clock read.
    pub fn observe(&self, duration: Duration) {
        let seconds = duration.as_secs_f64();
        let mut index = self.bounds.len();
        for (candidate, bound) in self.bounds.iter().enumerate() {
            if seconds <= *bound {
                index = candidate;
                break;
            }
        }
        self.counts[index].fetch_add(1, Ordering::Relaxed);
        self.sum_nanos.fetch_add(
            u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    // Copy the current state out. Allocates one `Vec`; called at scrape time
    // only, never on a per-segment path.
    pub fn snapshot(&self) -> HistogramSnapshot {
        let counts = (0..=self.bounds.len())
            .map(|index| self.counts[index].load(Ordering::Relaxed))
            .collect::<Vec<_>>();
        HistogramSnapshot {
            bounds: self.bounds,
            counts,
            sum: self.sum_nanos.load(Ordering::Relaxed) as f64 / 1_000_000_000.0,
            count: self.count.load(Ordering::Relaxed),
        }
    }
}

/// Measures one pipeline turn, excluding the idle select wait. Awaited work
/// inside a handler remains part of the observation, including slow I/O.
///
/// It also keeps the turn stamp current, from the clock readings the
/// measurement takes anyway, so a reader that cannot wait for the pipeline
/// still learns what it is doing.
pub struct TurnTimer<'a> {
    histogram: &'a AtomicHistogram,
    stamp: &'a PipelineTurnStamp,
    started: Option<std::time::Instant>,
    elapsed: Duration,
}

impl<'a> TurnTimer<'a> {
    // A turn opens by reading the queue's intents.
    pub fn new(histogram: &'a AtomicHistogram, stamp: &'a PipelineTurnStamp) -> Self {
        let now = std::time::Instant::now();
        stamp.busy(PipelinePhase::QueueIntents, now);
        Self {
            histogram,
            stamp,
            started: Some(now),
            elapsed: Duration::ZERO,
        }
    }

    // The turn moves on to another part of its work.
    pub fn phase(&self, phase: PipelinePhase) {
        self.stamp.phase(phase);
    }

    // The turn waits for its next event; the wait is not turn time.
    pub fn pause(&mut self) {
        if let Some(started) = self.started.take() {
            self.elapsed += started.elapsed();
            self.stamp.phase(PipelinePhase::WaitingForWork);
        }
    }

    // An event ended the wait, and `phase` is the handling of it.
    pub fn resume(&mut self, phase: PipelinePhase) {
        if self.started.is_none() {
            let now = std::time::Instant::now();
            self.started = Some(now);
            self.stamp.busy(phase, now);
        } else {
            self.stamp.phase(phase);
        }
    }

    // The turn's closing bookkeeping, with the jobs it left installed.
    pub fn end_of_turn(&self, installed_jobs: usize) {
        self.stamp.end_of_turn(installed_jobs);
    }
}

impl Drop for TurnTimer<'_> {
    fn drop(&mut self) {
        let now = std::time::Instant::now();
        if let Some(started) = self.started.take() {
            self.elapsed += now.saturating_duration_since(started);
        }
        self.histogram.observe(self.elapsed);
        self.stamp.ended(now);
    }
}

// What a pipeline turn is doing, as a stable code. The codes are written
// into the diagnostics package, so a released code keeps its meaning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PipelinePhase {
    // Between one turn's end and the next one's start.
    BetweenTurns = 0,
    // Waiting in the select for an event; no work is being done.
    WaitingForWork = 1,
    // The steps every turn takes before it waits.
    QueueIntents = 2,
    ReadyResults = 3,
    CompletionChecks = 4,
    ParkAndSpill = 5,
    Dispatch = 6,
    DownloadResults = 7,
    // Handling the event that ended the wait.
    IntentChanged = 8,
    DownloadDone = 9,
    LaneRefill = 10,
    LaneParked = 11,
    LaneEvent = 12,
    PostProbe = 13,
    DecodeDone = 14,
    NntpHandoffDrained = 15,
    JobActivated = 16,
    DbReply = 17,
    MoveDone = 18,
    FailedRelease = 19,
    ScriptEffects = 20,
    TerminalPostProcessing = 21,
    Retry = 22,
    MetricsTick = 23,
    RateLimit = 24,
    DurableLeadRetry = 25,
    Propagation = 26,
    InfrastructureRetry = 27,
    ServerHealth = 28,
    ConnectionHold = 29,
    RenameRetry = 30,
    TuneTick = 31,
    StallCheck = 32,
    StateReconcile = 33,
    RestoreBatch = 34,
    // The bookkeeping that closes every turn.
    EndOfTurn = 35,
    // The turn that saw shutdown, settling the queue before the loop ends.
    Shutdown = 36,
    // A select arm: a graph run or repair off the loop reported back.
    GraphRun = 37,
}

impl PipelinePhase {
    const ALL: [Self; 38] = [
        Self::BetweenTurns,
        Self::WaitingForWork,
        Self::QueueIntents,
        Self::ReadyResults,
        Self::CompletionChecks,
        Self::ParkAndSpill,
        Self::Dispatch,
        Self::DownloadResults,
        Self::IntentChanged,
        Self::DownloadDone,
        Self::LaneRefill,
        Self::LaneParked,
        Self::LaneEvent,
        Self::PostProbe,
        Self::DecodeDone,
        Self::NntpHandoffDrained,
        Self::JobActivated,
        Self::DbReply,
        Self::MoveDone,
        Self::FailedRelease,
        Self::ScriptEffects,
        Self::TerminalPostProcessing,
        Self::Retry,
        Self::MetricsTick,
        Self::RateLimit,
        Self::DurableLeadRetry,
        Self::Propagation,
        Self::InfrastructureRetry,
        Self::ServerHealth,
        Self::ConnectionHold,
        Self::RenameRetry,
        Self::TuneTick,
        Self::StallCheck,
        Self::StateReconcile,
        Self::RestoreBatch,
        Self::EndOfTurn,
        Self::Shutdown,
        Self::GraphRun,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BetweenTurns => "between_turns",
            Self::WaitingForWork => "waiting_for_work",
            Self::QueueIntents => "queue_intents",
            Self::ReadyResults => "ready_results",
            Self::CompletionChecks => "completion_checks",
            Self::ParkAndSpill => "park_and_spill",
            Self::Dispatch => "dispatch",
            Self::DownloadResults => "download_results",
            Self::IntentChanged => "intent_changed",
            Self::DownloadDone => "download_done",
            Self::LaneRefill => "lane_refill",
            Self::LaneParked => "lane_parked",
            Self::LaneEvent => "lane_event",
            Self::PostProbe => "post_probe",
            Self::DecodeDone => "decode_done",
            Self::NntpHandoffDrained => "nntp_handoff_drained",
            Self::JobActivated => "job_activated",
            Self::DbReply => "db_reply",
            Self::MoveDone => "move_done",
            Self::FailedRelease => "failed_release",
            Self::ScriptEffects => "script_effects",
            Self::TerminalPostProcessing => "terminal_post_processing",
            Self::Retry => "retry",
            Self::MetricsTick => "metrics_tick",
            Self::RateLimit => "rate_limit",
            Self::DurableLeadRetry => "durable_lead_retry",
            Self::Propagation => "propagation",
            Self::InfrastructureRetry => "infrastructure_retry",
            Self::ServerHealth => "server_health",
            Self::ConnectionHold => "connection_hold",
            Self::RenameRetry => "rename_retry",
            Self::TuneTick => "tune_tick",
            Self::StallCheck => "stall_check",
            Self::StateReconcile => "state_reconcile",
            Self::RestoreBatch => "restore_batch",
            Self::EndOfTurn => "end_of_turn",
            Self::Shutdown => "shutdown",
            Self::GraphRun => "graph_run",
        }
    }

    // Whether the pipeline is doing work in this phase, rather than waiting
    // for it or passing between turns.
    pub const fn is_busy(self) -> bool {
        !matches!(self, Self::BetweenTurns | Self::WaitingForWork)
    }

    fn from_code(code: u8) -> Self {
        Self::ALL
            .get(usize::from(code))
            .copied()
            .unwrap_or(Self::BetweenTurns)
    }
}

// The pipeline's own record of the turn it is in, for readers that must not
// wait for the pipeline to answer.
//
// Hot-path contract: the pipeline writes it a few times per turn, never per
// article or per job, with plain atomic stores fed by the clock readings
// [`TurnTimer`] already takes. It allocates nothing, formats nothing and
// takes no lock, so no reader can hold it against the pipeline. The fields
// are written one at a time, so a reader can see a phase with the start of
// the busy stretch before it; that skew is one turn at most.
#[derive(Debug)]
pub struct PipelineTurnStamp {
    origin: std::time::Instant,
    phase: std::sync::atomic::AtomicU8,
    // Nanoseconds after `origin` at which the current busy stretch began:
    // the turn's start, or the end of its wait.
    busy_since_nanos: AtomicU64,
    turns_completed: AtomicU64,
    last_turn_ended_nanos: AtomicU64,
    // Jobs installed in the pipeline when the last turn closed; `u64::MAX`
    // until a turn has closed.
    installed_jobs: AtomicU64,
}

// A point-in-time reading of a [`PipelineTurnStamp`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PipelineTurnReading {
    pub phase: PipelinePhase,
    // How long the pipeline has been busy without waiting, while it is.
    pub busy_for: Option<Duration>,
    pub turns_completed: u64,
    // How long ago the last turn ended, once one has.
    pub since_last_turn_ended: Option<Duration>,
    pub installed_jobs: Option<u64>,
}

impl Default for PipelineTurnStamp {
    fn default() -> Self {
        Self::new()
    }
}

impl PipelineTurnStamp {
    pub fn new() -> Self {
        Self {
            origin: std::time::Instant::now(),
            phase: std::sync::atomic::AtomicU8::new(PipelinePhase::BetweenTurns as u8),
            busy_since_nanos: AtomicU64::new(0),
            turns_completed: AtomicU64::new(0),
            last_turn_ended_nanos: AtomicU64::new(0),
            installed_jobs: AtomicU64::new(u64::MAX),
        }
    }

    // The instant every stamped time is measured from.
    pub fn origin(&self) -> std::time::Instant {
        self.origin
    }

    fn nanos_at(&self, at: std::time::Instant) -> u64 {
        u64::try_from(at.saturating_duration_since(self.origin).as_nanos()).unwrap_or(u64::MAX)
    }

    // A busy stretch began at `at`, doing `phase`.
    pub fn busy(&self, phase: PipelinePhase, at: std::time::Instant) {
        self.busy_since_nanos
            .store(self.nanos_at(at), Ordering::Relaxed);
        self.phase.store(phase as u8, Ordering::Release);
    }

    // The current busy stretch moved on to `phase`.
    pub fn phase(&self, phase: PipelinePhase) {
        self.phase.store(phase as u8, Ordering::Release);
    }

    pub fn end_of_turn(&self, installed_jobs: usize) {
        self.installed_jobs.store(
            u64::try_from(installed_jobs).unwrap_or(u64::MAX - 1),
            Ordering::Relaxed,
        );
        self.phase
            .store(PipelinePhase::EndOfTurn as u8, Ordering::Release);
    }

    // A turn ended at `at`.
    pub fn ended(&self, at: std::time::Instant) {
        self.last_turn_ended_nanos
            .store(self.nanos_at(at), Ordering::Relaxed);
        self.turns_completed.fetch_add(1, Ordering::Relaxed);
        self.phase
            .store(PipelinePhase::BetweenTurns as u8, Ordering::Release);
    }

    // Reads the stamp as of `now`. Loads only.
    pub fn read(&self, now: std::time::Instant) -> PipelineTurnReading {
        let phase = PipelinePhase::from_code(self.phase.load(Ordering::Acquire));
        let now_nanos = self.nanos_at(now);
        let busy_for = phase.is_busy().then(|| {
            Duration::from_nanos(
                now_nanos.saturating_sub(self.busy_since_nanos.load(Ordering::Relaxed)),
            )
        });
        let turns_completed = self.turns_completed.load(Ordering::Relaxed);
        let since_last_turn_ended = (turns_completed > 0).then(|| {
            Duration::from_nanos(
                now_nanos.saturating_sub(self.last_turn_ended_nanos.load(Ordering::Relaxed)),
            )
        });
        let installed_jobs = self.installed_jobs.load(Ordering::Relaxed);
        PipelineTurnReading {
            phase,
            busy_for,
            turns_completed,
            since_last_turn_ended,
            installed_jobs: (installed_jobs != u64::MAX).then_some(installed_jobs),
        }
    }
}

// Point-in-time copy of an [`AtomicHistogram`].
//
// `counts` holds **per-bucket** (not cumulative) counts and is always
// `bounds.len() + 1` long; the final entry is the `+Inf` overflow bucket.
// Renderers that need Prometheus' cumulative `le` buckets accumulate as they
// go. `sum` is in seconds.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HistogramSnapshot {
    pub bounds: &'static [f64],
    pub counts: Vec<u64>,
    pub sum: f64,
    pub count: u64,
}

impl HistogramSnapshot {
    // An all-zero snapshot over `bounds`, for series that must pre-exist.
    pub fn empty(bounds: &'static [f64]) -> Self {
        Self {
            bounds,
            counts: vec![0; bounds.len() + 1],
            sum: 0.0,
            count: 0,
        }
    }

    // Cumulative (`le`) counts, one per finite bound plus a final `+Inf` entry.
    // Convenience for exporters; the stored `counts` stay per-bucket.
    pub fn cumulative_counts(&self) -> Vec<u64> {
        let mut running = 0u64;
        self.counts
            .iter()
            .map(|count| {
                running = running.saturating_add(*count);
                running
            })
            .collect()
    }
}

// Article round-trip latency, seconds. Spans a fast local feed to a stalled
// remote connection just short of the fetch timeout.
pub const ARTICLE_LATENCY_BOUNDS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

// Decode task duration, seconds.
pub const DECODE_TASK_DURATION_BOUNDS: &[f64] = &[
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5,
];

// Archive member extraction duration, seconds.
pub const EXTRACT_MEMBER_DURATION_BOUNDS: &[f64] =
    &[0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 15.0, 60.0, 300.0, 900.0];

// Whole-job wall duration from submission to terminal state, seconds.
pub const JOB_DURATION_BOUNDS: &[f64] = &[
    1.0, 5.0, 15.0, 60.0, 300.0, 900.0, 1800.0, 3600.0, 7200.0, 21600.0, 43200.0, 86400.0,
];

// Per-stage wall duration, seconds.
pub const STAGE_DURATION_BOUNDS: &[f64] = &[
    0.1, 0.5, 1.0, 5.0, 15.0, 60.0, 300.0, 900.0, 1800.0, 3600.0, 7200.0,
];

// Database operation duration, seconds.
pub const DB_OP_DURATION_BOUNDS: &[f64] = &[
    0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 5.0, 10.0,
];

// HTTP request duration, seconds.
pub const HTTP_REQUEST_DURATION_BOUNDS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

// ---------------------------------------------------------------------------
// Per-server article attempts
// ---------------------------------------------------------------------------

// How one article fetch attempt against one server ended.
//
// Distinct from [`crate::events::model::ServerAttemptOutcome`]: that type is
// part of the event stream's public shape, this one is the metric label set
// and additionally carries `QuotaBlocked`, which the event stream drops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerAttemptOutcomeKind {
    Success,
    NotFound,
    AuthFailure,
    TransientFailure,
    PermanentFailure,
    QuotaBlocked,
}

impl ServerAttemptOutcomeKind {
    // Every outcome, in label order. Exporters emit a row per
    // `(outcome, recovery)` pair so the series pre-exist at zero.
    pub const ALL: [Self; 6] = [
        Self::Success,
        Self::NotFound,
        Self::AuthFailure,
        Self::TransientFailure,
        Self::PermanentFailure,
        Self::QuotaBlocked,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::NotFound => "not_found",
            Self::AuthFailure => "auth_failure",
            Self::TransientFailure => "transient_failure",
            Self::PermanentFailure => "permanent_failure",
            Self::QuotaBlocked => "quota_blocked",
        }
    }

    pub const fn index(self) -> usize {
        match self {
            Self::Success => 0,
            Self::NotFound => 1,
            Self::AuthFailure => 2,
            Self::TransientFailure => 3,
            Self::PermanentFailure => 4,
            Self::QuotaBlocked => 5,
        }
    }

    // Whether this outcome represents a completed network round-trip whose
    // elapsed time is meaningful. Quota blocks never reached the wire.
    pub const fn has_round_trip(self) -> bool {
        !matches!(self, Self::QuotaBlocked)
    }
}

// Lifetime counters for one news server, addressed by the runtime `server_idx`
// of the active NNTP generation and identified by its durable stable id.
//
// Hot-path contract: [`ServerCounters::note_attempt`] is a single `Relaxed`
// `fetch_add` into a fixed `[[AtomicU64; 2]; 6]` array, and
// [`ServerCounters::observe_latency`] delegates to [`AtomicHistogram::observe`].
// The orchestrator holds these as a plain `Vec<Arc<ServerCounters>>` with no
// lock; the exporter reaches the same `Arc`s through [`ServerMetricsRegistry`],
// whose `RwLock` is only ever written at NNTP runtime activation.
#[derive(Debug)]
pub struct ServerCounters {
    stable_server_id: u32,
    // `[outcome][recovery as usize]`.
    attempts: [[AtomicU64; 2]; 6],
    article_latency: AtomicHistogram,
}

impl ServerCounters {
    pub fn new(stable_server_id: u32) -> Self {
        Self {
            stable_server_id,
            attempts: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            article_latency: AtomicHistogram::new(ARTICLE_LATENCY_BOUNDS),
        }
    }

    pub const fn stable_server_id(&self) -> u32 {
        self.stable_server_id
    }

    // Count one attempt. Hot-path safe: one `Relaxed` `fetch_add`.
    pub fn note_attempt(&self, outcome: ServerAttemptOutcomeKind, recovery: bool) {
        self.attempts[outcome.index()][usize::from(recovery)].fetch_add(1, Ordering::Relaxed);
    }

    // Record the round-trip time of one attempt. Hot-path safe: see
    // [`AtomicHistogram::observe`]. Callers must skip outcomes for which
    // [`ServerAttemptOutcomeKind::has_round_trip`] is false.
    pub fn observe_latency(&self, elapsed: Duration) {
        self.article_latency.observe(elapsed);
    }

    // How many article requests this server answered with the article and
    // how many with "no such article", over both queues. Read-time only: four
    // `Relaxed` loads of the cells [`Self::note_attempt`] already keeps.
    pub fn article_outcomes(&self) -> ServerArticleOutcomes {
        let count = |outcome: ServerAttemptOutcomeKind| {
            self.attempts[outcome.index()]
                .iter()
                .map(|cell| cell.load(Ordering::Relaxed))
                .sum()
        };
        ServerArticleOutcomes {
            stable_server_id: self.stable_server_id,
            found: count(ServerAttemptOutcomeKind::Success),
            not_found: count(ServerAttemptOutcomeKind::NotFound),
        }
    }

    // Copy this server's counters out. Scrape-time only.
    pub fn snapshot(&self, server_idx: usize) -> ServerMetricsSnapshot {
        let mut attempts = Vec::with_capacity(ServerAttemptOutcomeKind::ALL.len() * 2);
        for outcome in ServerAttemptOutcomeKind::ALL {
            for recovery in [false, true] {
                attempts.push(ServerAttemptCount {
                    outcome: outcome.as_str(),
                    recovery,
                    count: self.attempts[outcome.index()][usize::from(recovery)]
                        .load(Ordering::Relaxed),
                });
            }
        }
        ServerMetricsSnapshot {
            stable_server_id: self.stable_server_id,
            server_idx,
            attempts,
            article_latency: self.article_latency.snapshot(),
        }
    }
}

// What one server answered to the article requests it was sent: see
// [`ServerCounters::article_outcomes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerArticleOutcomes {
    // Durable database identity; survives reorder and client rebuilds.
    pub stable_server_id: u32,
    pub found: u64,
    pub not_found: u64,
}

// One `(outcome, recovery)` attempt cell for a server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ServerAttemptCount {
    // One of `success`, `not_found`, `auth_failure`, `transient_failure`,
    // `permanent_failure`, `quota_blocked`.
    pub outcome: &'static str,
    // Whether the attempt came from the recovery (PAR2 top-up) queue.
    pub recovery: bool,
    pub count: u64,
}

// Per-server article attempt counters and latency, for one server of the
// currently active NNTP generation.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ServerMetricsSnapshot {
    // Durable database identity; survives reorder and client rebuilds.
    pub stable_server_id: u32,
    // Position in the active NNTP generation. Changes across rebuilds.
    pub server_idx: usize,
    // Every `(outcome, recovery)` combination, including zeroes.
    pub attempts: Vec<ServerAttemptCount>,
    pub article_latency: HistogramSnapshot,
}

// Owns the `Arc<ServerCounters>` for every server the process has ever seen.
//
// The orchestrator takes a plain `Vec<Arc<ServerCounters>>` from
// [`ServerMetricsRegistry::activate`] and indexes it directly by
// `server_idx` — no lock is touched on the completion path. The exporter reads
// through the `RwLock`, which is only ever write-locked at NNTP runtime
// activation (a config reload, not a per-article event). Counters are keyed by
// stable id and re-used across activations, so lifetime totals survive a
// server reorder or a client rebuild.
#[derive(Debug, Default)]
pub struct ServerMetricsRegistry {
    active: RwLock<Vec<Arc<ServerCounters>>>,
    lifetime: Mutex<HashMap<u32, Arc<ServerCounters>>>,
}

impl ServerMetricsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    // Rebuild the active index from the stable ids of a freshly activated NNTP
    // generation, re-using the existing counters for any stable id already
    // seen. Returns the same `Vec` the caller should store for hot-path use.
    //
    // Called only when a new NNTP runtime generation is activated.
    pub fn activate(&self, stable_ids: &[u32]) -> Vec<Arc<ServerCounters>> {
        let counters = {
            let mut lifetime = self
                .lifetime
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            stable_ids
                .iter()
                .map(|stable_id| {
                    Arc::clone(
                        lifetime
                            .entry(*stable_id)
                            .or_insert_with(|| Arc::new(ServerCounters::new(*stable_id))),
                    )
                })
                .collect::<Vec<_>>()
        };
        *self
            .active
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = counters.clone();
        counters
    }

    // What the server with this stable id answered to article requests,
    // when it is in the active generation. Found by identity, never by pool
    // position, so a reader holding another generation's pool reads the
    // right server or none.
    pub fn article_outcomes(&self, stable_server_id: u32) -> Option<ServerArticleOutcomes> {
        self.active
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .find(|counters| counters.stable_server_id == stable_server_id)
            .map(|counters| counters.article_outcomes())
    }

    // Snapshot every server of the active generation. Scrape-time only.
    pub fn snapshot(&self) -> Vec<ServerMetricsSnapshot> {
        self.active
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .enumerate()
            .map(|(server_idx, counters)| counters.snapshot(server_idx))
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Job lifecycle
// ---------------------------------------------------------------------------

// Terminal disposition of a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobResultKind {
    Complete,
    Failed,
    Cancelled,
}

impl JobResultKind {
    pub const ALL: [Self; 3] = [Self::Complete, Self::Failed, Self::Cancelled];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub const fn index(self) -> usize {
        match self {
            Self::Complete => 0,
            Self::Failed => 1,
            Self::Cancelled => 2,
        }
    }
}

// A user-visible job stage whose wall duration is timed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JobStageKind {
    Download,
    Verify,
    Repair,
    Extract,
    Move,
    PostProcess,
}

impl JobStageKind {
    pub const ALL: [Self; 6] = [
        Self::Download,
        Self::Verify,
        Self::Repair,
        Self::Extract,
        Self::Move,
        Self::PostProcess,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Download => "download",
            Self::Verify => "verify",
            Self::Repair => "repair",
            Self::Extract => "extract",
            Self::Move => "move",
            Self::PostProcess => "post_process",
        }
    }

    pub const fn index(self) -> usize {
        match self {
            Self::Download => 0,
            Self::Verify => 1,
            Self::Repair => 2,
            Self::Extract => 3,
            Self::Move => 4,
            Self::PostProcess => 5,
        }
    }
}

// Verdict of a verification pass or a settled native recovery assessment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerificationOutcomeKind {
    Intact,
    Damaged,
    Missing,
    Unverifiable,
}

impl VerificationOutcomeKind {
    pub const ALL: [Self; 4] = [
        Self::Intact,
        Self::Damaged,
        Self::Missing,
        Self::Unverifiable,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Intact => "intact",
            Self::Damaged => "damaged",
            Self::Missing => "missing",
            Self::Unverifiable => "unverifiable",
        }
    }

    pub const fn index(self) -> usize {
        match self {
            Self::Intact => 0,
            Self::Damaged => 1,
            Self::Missing => 2,
            Self::Unverifiable => 3,
        }
    }
}

// Outcome of a repair or an extraction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageOutcomeKind {
    Complete,
    Failed,
}

impl StageOutcomeKind {
    pub const ALL: [Self; 2] = [Self::Complete, Self::Failed];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Failed => "failed",
        }
    }

    pub const fn index(self) -> usize {
        match self {
            Self::Complete => 0,
            Self::Failed => 1,
        }
    }
}

// A `(origin, category)` submission tally.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JobSubmissionCount {
    // [`crate::SubmissionOrigin::as_str`], e.g. `api`, `rss`, `nzbget`.
    pub origin: &'static str,
    // The job's category, or `""` when it has none.
    pub category: String,
    pub count: u64,
}

// A `(result, category)` terminal tally.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JobFinishCount {
    // `complete`, `failed` or `cancelled`.
    pub result: &'static str,
    // The job's category, or `""` when it has none.
    pub category: String,
    pub count: u64,
}

// Everything the exporter needs about job lifecycle, pulled on demand.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct JobLifecycleMetricsSnapshot {
    pub submitted: Vec<JobSubmissionCount>,
    pub finished: Vec<JobFinishCount>,
    // Keyed by [`JobResultKind::as_str`].
    pub job_duration: Vec<(&'static str, HistogramSnapshot)>,
    // Keyed by [`JobStageKind::as_str`].
    pub stage_duration: Vec<(&'static str, HistogramSnapshot)>,
    // Keyed by [`VerificationOutcomeKind::as_str`].
    pub verifications: Vec<(&'static str, u64)>,
    // Keyed by [`StageOutcomeKind::as_str`].
    pub repairs: Vec<(&'static str, u64)>,
    pub repair_slices_repaired_total: u64,
    // Jobs that finished complete, partial or failed with a repair applied.
    pub jobs_repaired_total: u64,
    // Keyed by [`StageOutcomeKind::as_str`].
    pub extractions: Vec<(&'static str, u64)>,
    pub files_missing_total: u64,
    pub missing_segments_total: u64,
    // Decoded bytes attributed to each category (`""` when none).
    pub bytes_by_category: Vec<(String, u64)>,
}

// Job lifecycle collection state.
//
// Every counter here is driven by a **low-frequency** event: a job created, a
// job reaching a terminal status, a verification/repair/extraction result, a
// missing file. Those are per-job or per-archive-member, never per segment, so
// the `Mutex<HashMap<..>>` label maps are safe (the same shape
// `jobs::duplicate` already uses for admission metrics).
//
// The one exception is `bytes_by_category`, which *is* fed from a per-segment
// path. That path never touches the map: the category's `Arc<AtomicU64>` is
// resolved once when the job is added and stashed in the job's runtime state,
// so the per-segment site is a single `Relaxed` `fetch_add` through an already
// resolved pointer.
#[derive(Debug)]
pub struct JobLifecycleMetrics {
    submitted: Mutex<HashMap<(&'static str, String), u64>>,
    finished: Mutex<HashMap<(&'static str, String), u64>>,
    job_duration: [AtomicHistogram; 3],
    stage_duration: [AtomicHistogram; 6],
    verifications: [AtomicU64; 4],
    repairs: [AtomicU64; 2],
    repair_slices_repaired_total: AtomicU64,
    jobs_repaired_total: AtomicU64,
    extractions: [AtomicU64; 2],
    files_missing_total: AtomicU64,
    missing_segments_total: AtomicU64,
    bytes_by_category: Mutex<HashMap<String, Arc<AtomicU64>>>,
}

impl Default for JobLifecycleMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl JobLifecycleMetrics {
    pub fn new() -> Self {
        Self {
            submitted: Mutex::new(HashMap::new()),
            finished: Mutex::new(HashMap::new()),
            job_duration: std::array::from_fn(|_| AtomicHistogram::new(JOB_DURATION_BOUNDS)),
            stage_duration: std::array::from_fn(|_| AtomicHistogram::new(STAGE_DURATION_BOUNDS)),
            verifications: std::array::from_fn(|_| AtomicU64::new(0)),
            repairs: std::array::from_fn(|_| AtomicU64::new(0)),
            repair_slices_repaired_total: AtomicU64::new(0),
            jobs_repaired_total: AtomicU64::new(0),
            extractions: std::array::from_fn(|_| AtomicU64::new(0)),
            files_missing_total: AtomicU64::new(0),
            missing_segments_total: AtomicU64::new(0),
            bytes_by_category: Mutex::new(HashMap::new()),
        }
    }

    // One job accepted for download. Low-frequency: per submission.
    pub fn note_submitted(&self, origin: &'static str, category: &str) {
        let mut submitted = self
            .submitted
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(count) = submitted.get_mut(&(origin, category.to_string())) {
            *count += 1;
        } else {
            submitted.insert((origin, category.to_string()), 1);
        }
    }

    // One job reached a terminal status. Low-frequency: per job.
    pub fn note_finished(&self, result: JobResultKind, category: &str, elapsed: Option<Duration>) {
        {
            let mut finished = self
                .finished
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let key = (result.as_str(), category.to_string());
            if let Some(count) = finished.get_mut(&key) {
                *count += 1;
            } else {
                finished.insert(key, 1);
            }
        }
        if let Some(elapsed) = elapsed {
            self.job_duration[result.index()].observe(elapsed);
        }
    }

    // One stage of one job finished. Low-frequency: per job per stage.
    pub fn note_stage_duration(&self, stage: JobStageKind, elapsed: Duration) {
        self.stage_duration[stage.index()].observe(elapsed);
    }

    // Low-frequency: one per PAR2 repair attempt.
    pub fn note_repair(&self, outcome: StageOutcomeKind, slices_repaired: u64) {
        self.repairs[outcome.index()].fetch_add(1, Ordering::Relaxed);
        if slices_repaired > 0 {
            self.repair_slices_repaired_total
                .fetch_add(slices_repaired, Ordering::Relaxed);
        }
    }

    // Low-frequency: one per job that finished with a repair applied.
    pub fn note_job_repaired(&self) {
        self.jobs_repaired_total.fetch_add(1, Ordering::Relaxed);
    }

    // Low-frequency: one per file that could not be assembled.
    pub fn note_file_missing(&self, missing_segments: u64) {
        self.files_missing_total.fetch_add(1, Ordering::Relaxed);
        if missing_segments > 0 {
            self.missing_segments_total
                .fetch_add(missing_segments, Ordering::Relaxed);
        }
    }

    // Resolve (creating if needed) the byte counter for `category`.
    //
    // Called **once per job**, when the job is added. The returned `Arc` is
    // stashed in the job's runtime state so the per-segment byte accounting
    // site never looks the map up.
    pub fn category_bytes_counter(&self, category: Option<&str>) -> Arc<AtomicU64> {
        let key = category.unwrap_or("");
        let mut map = self
            .bytes_by_category
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(counter) = map.get(key) {
            return Arc::clone(counter);
        }
        let counter = Arc::new(AtomicU64::new(0));
        map.insert(key.to_string(), Arc::clone(&counter));
        counter
    }

    // Copy everything out. Scrape-time only; allocates.
    pub fn snapshot(&self) -> JobLifecycleMetricsSnapshot {
        let submitted = {
            let submitted = self
                .submitted
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut rows = submitted
                .iter()
                .map(|((origin, category), count)| JobSubmissionCount {
                    origin,
                    category: category.clone(),
                    count: *count,
                })
                .collect::<Vec<_>>();
            rows.sort_by(|left, right| {
                left.origin
                    .cmp(right.origin)
                    .then_with(|| left.category.cmp(&right.category))
            });
            rows
        };
        let finished = {
            let finished = self
                .finished
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut rows = finished
                .iter()
                .map(|((result, category), count)| JobFinishCount {
                    result,
                    category: category.clone(),
                    count: *count,
                })
                .collect::<Vec<_>>();
            rows.sort_by(|left, right| {
                left.result
                    .cmp(right.result)
                    .then_with(|| left.category.cmp(&right.category))
            });
            rows
        };
        let bytes_by_category = {
            let map = self
                .bytes_by_category
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let mut rows = map
                .iter()
                .map(|(category, counter)| (category.clone(), counter.load(Ordering::Relaxed)))
                .collect::<Vec<_>>();
            rows.sort_by(|left, right| left.0.cmp(&right.0));
            rows
        };

        JobLifecycleMetricsSnapshot {
            submitted,
            finished,
            job_duration: JobResultKind::ALL
                .iter()
                .map(|result| {
                    (
                        result.as_str(),
                        self.job_duration[result.index()].snapshot(),
                    )
                })
                .collect(),
            stage_duration: JobStageKind::ALL
                .iter()
                .map(|stage| {
                    (
                        stage.as_str(),
                        self.stage_duration[stage.index()].snapshot(),
                    )
                })
                .collect(),
            verifications: VerificationOutcomeKind::ALL
                .iter()
                .map(|outcome| {
                    (
                        outcome.as_str(),
                        self.verifications[outcome.index()].load(Ordering::Relaxed),
                    )
                })
                .collect(),
            repairs: StageOutcomeKind::ALL
                .iter()
                .map(|outcome| {
                    (
                        outcome.as_str(),
                        self.repairs[outcome.index()].load(Ordering::Relaxed),
                    )
                })
                .collect(),
            repair_slices_repaired_total: self.repair_slices_repaired_total.load(Ordering::Relaxed),
            jobs_repaired_total: self.jobs_repaired_total.load(Ordering::Relaxed),
            extractions: StageOutcomeKind::ALL
                .iter()
                .map(|outcome| {
                    (
                        outcome.as_str(),
                        self.extractions[outcome.index()].load(Ordering::Relaxed),
                    )
                })
                .collect(),
            files_missing_total: self.files_missing_total.load(Ordering::Relaxed),
            missing_segments_total: self.missing_segments_total.load(Ordering::Relaxed),
            bytes_by_category,
        }
    }
}

// ---------------------------------------------------------------------------
// Pipeline stage histograms
// ---------------------------------------------------------------------------

// Wall-clock histograms for pipeline stages that already measure themselves.
//
// Hot-path contract: every `observe` here is fed by a `Duration` that the
// surrounding code already computed for its own purposes. Nothing in this
// struct starts a clock.
#[derive(Debug)]
pub struct PipelineHistograms {
    pub turn_duration: AtomicHistogram,
    pub decode_task_duration: AtomicHistogram,
    pub extract_member_duration: AtomicHistogram,
    // Set once the corresponding histogram has a real feeding site. Until
    // then the snapshot reports `None` rather than an all-zero series that
    // would read as "nothing is slow".
    decode_task_observed: AtomicU64,
    extract_member_observed: AtomicU64,
}

impl Default for PipelineHistograms {
    fn default() -> Self {
        Self::new()
    }
}

impl PipelineHistograms {
    pub const fn new() -> Self {
        Self {
            turn_duration: AtomicHistogram::new(&[0.0001, 0.001, 0.01, 0.1, 1.0, 10.0, 60.0]),
            decode_task_duration: AtomicHistogram::new(DECODE_TASK_DURATION_BOUNDS),
            extract_member_duration: AtomicHistogram::new(EXTRACT_MEMBER_DURATION_BOUNDS),
            decode_task_observed: AtomicU64::new(0),
            extract_member_observed: AtomicU64::new(0),
        }
    }

    // Hot-path safe when the caller already holds a wall-clock measurement.
    pub fn observe_decode_task(&self, elapsed: Duration) {
        self.decode_task_observed.store(1, Ordering::Relaxed);
        self.decode_task_duration.observe(elapsed);
    }

    pub fn snapshot(&self) -> PipelineHistogramsSnapshot {
        PipelineHistogramsSnapshot {
            turn_duration: self.turn_duration.snapshot(),
            decode_task_duration: (self.decode_task_observed.load(Ordering::Relaxed) != 0)
                .then(|| self.decode_task_duration.snapshot()),
            extract_member_duration: (self.extract_member_observed.load(Ordering::Relaxed) != 0)
                .then(|| self.extract_member_duration.snapshot()),
        }
    }
}

// Pipeline stage duration histograms.
//
// The two `Option`s are `Some` only once their stage has actually been timed;
// a stage that has no zero-cost measurement available on its path stays `None`
// rather than reporting a fabricated empty series.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PipelineHistogramsSnapshot {
    pub turn_duration: HistogramSnapshot,
    pub decode_task_duration: Option<HistogramSnapshot>,
    pub extract_member_duration: Option<HistogramSnapshot>,
}

// ---------------------------------------------------------------------------
// Database runtime
// ---------------------------------------------------------------------------

// Database executor saturation and operation latency.
//
// Not a hot-path type: every site that feeds it is already blocking on a
// channel round-trip to the database runtime thread and already reads a clock
// for the existing `perf_probe` record.
#[derive(Debug)]
pub struct DbRuntimeMetrics {
    engine: SqlEngine,
    concurrency: u64,
    in_flight: AtomicU64,
    blocked_submissions_total: AtomicU64,
    op_duration: AtomicHistogram,
}

impl DbRuntimeMetrics {
    pub fn new(engine: SqlEngine, concurrency: u64) -> Self {
        Self {
            engine,
            concurrency,
            in_flight: AtomicU64::new(0),
            blocked_submissions_total: AtomicU64::new(0),
            op_duration: AtomicHistogram::new(DB_OP_DURATION_BOUNDS),
        }
    }

    pub const fn engine(&self) -> SqlEngine {
        self.engine
    }

    // Mark one operation as submitted. The returned guard decrements the
    // in-flight gauge when it is dropped, so an operation that errors out
    // early (worker stopped, worker panicked) cannot leave the gauge stuck
    // high.
    #[must_use = "the in-flight count is decremented when this guard drops"]
    pub fn note_submission_started(&self) -> DbInFlightGuard<'_> {
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        DbInFlightGuard { metrics: self }
    }

    // Record how long one submitted operation took.
    pub fn note_submission_finished(&self, elapsed: Duration) {
        self.op_duration.observe(elapsed);
    }

    pub fn note_submission_blocked(&self) {
        self.blocked_submissions_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> DbRuntimeMetricsSnapshot {
        DbRuntimeMetricsSnapshot {
            engine: self.engine,
            concurrency: self.concurrency,
            in_flight: self.in_flight.load(Ordering::Relaxed),
            blocked_submissions_total: self.blocked_submissions_total.load(Ordering::Relaxed),
            op_duration: self.op_duration.snapshot(),
        }
    }
}

// Keeps the database in-flight gauge honest across early returns: dropping
// it is the "operation is no longer in flight" event.
#[derive(Debug)]
pub struct DbInFlightGuard<'a> {
    metrics: &'a DbRuntimeMetrics,
}

impl Drop for DbInFlightGuard<'_> {
    fn drop(&mut self) {
        let _ =
            self.metrics
                .in_flight
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                    Some(current.saturating_sub(1))
                });
    }
}

// Database executor state at scrape time.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DbRuntimeMetricsSnapshot {
    // `sqlite` or `postgres`.
    pub engine: SqlEngine,
    // Configured executor concurrency (always 1 for the serialized sqlite worker).
    pub concurrency: u64,
    // Operations currently submitted and not yet answered.
    pub in_flight: u64,
    // Lifetime count of submissions that had to block on a full executor queue.
    pub blocked_submissions_total: u64,
    pub op_duration: HistogramSnapshot,
}

// ---------------------------------------------------------------------------
// HTTP request metrics
// ---------------------------------------------------------------------------

// One `(route, method, status)` request tally.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HttpRequestCount {
    // A route **template**, never a raw path.
    pub route: &'static str,
    pub method: &'static str,
    pub status: u16,
    pub count: u64,
}

// HTTP surface counters, keyed by route template to bound cardinality.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HttpMetricsSnapshot {
    pub requests: Vec<HttpRequestCount>,
    // Keyed by route template.
    pub duration: Vec<(&'static str, HistogramSnapshot)>,
}

// ---------------------------------------------------------------------------
// Process and filesystem sampling
// ---------------------------------------------------------------------------

// Process-level resource usage, sampled at scrape time.
//
// Every field is optional: platforms differ in what they can answer cheaply,
// and a metric that cannot be read is better absent than zero.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct ProcessMetricsSnapshot {
    pub cpu_seconds_total: Option<f64>,
    pub resident_memory_bytes: Option<u64>,
    pub virtual_memory_bytes: Option<u64>,
    pub open_fds: Option<u64>,
    pub max_fds: Option<u64>,
    pub threads: Option<u64>,
    pub start_time_seconds: Option<f64>,
}

// Free/total capacity for one configured directory role.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DiskSpaceSnapshot {
    // `data`, `intermediate` or `complete`.
    pub role: &'static str,
    pub path: String,
    pub total_bytes: u64,
    pub available_bytes: u64,
}

// The usenet pipeline's held bytes in RAM against the hold limit, as its
// holds accountant counts them, read under its one lock.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct HoldsMetricsSnapshot {
    pub resident_bytes: u64,
    pub resident_limit_bytes: u64,
    // The most `resident_bytes` has been since the pipeline started.
    pub resident_peak_bytes: u64,
    // Bytes ever kept in RAM past the limit, summed.
    pub resident_past_limit_bytes: u64,
}

// One volume's write figures, as its writer and the rate sampler left them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VolumeSnapshot {
    // The mount path or drive root.
    pub label: String,
    // `ssd`, `platter`, `network` or `unknown`.
    pub kind: &'static str,
    pub device: Option<u64>,
    pub written_bytes: u64,
    // Time spent inside write calls.
    pub write_nanos: u64,
    // Write calls made, and how many of them did not start where the
    // previous write to the same file ended.
    pub write_calls: u64,
    pub write_seeks: u64,
    // Bytes per second inside write calls; zero until measured.
    pub write_rate: u64,
    // Bytes per second written to it over the last window, whether or not
    // the volume was the limit; zero when nothing was written.
    pub throughput: u64,
    // Bytes waiting in memory for the volume's writer.
    pub buffered_bytes: u64,
    // Bytes that arrived for the jobs writing to the volume and are not
    // handed to its writer yet: being decoded. The limits below are read
    // against these and the buffered bytes together.
    pub arrived_bytes: u64,
    // What counts against the hard limit: the articles leased to lanes and
    // not arrived, what arrived and is being decoded, and what waits for
    // the writer. Never more than the hard limit, but for one article
    // granted alone to a volume that counted nothing.
    pub counted_bytes: u64,
    // Of `counted_bytes`, what the queuing threads carry for output they
    // hold in memory to be written there: held bytes, which only more of
    // that output frees, never the writer.
    pub carried_bytes: u64,
    // The most `counted_bytes` has been.
    pub peak_bytes: u64,
    // The volume's buffer limits, over the bytes it counts: the soft one
    // is a reported figure, nothing is leased or queued past the hard one.
    // Zero until the volume is sized.
    pub buffer_soft_bytes: u64,
    pub buffer_limit_bytes: u64,
    // Times the volume's writer found nothing more to do after working.
    pub idle_turns: u64,
    // What the volume's writer did and what waiting on it cost.
    pub writer: VolumeWriterSnapshot,
}

// The label of each kind of loop wait, in the order of
// `VolumeWriterSnapshot::loop_waits_by_kind`.
pub const LOOP_WAIT_KINDS: [&str; 3] = ["read", "settle", "budget"];

// The label of each place a loop wait is made from, in the order of the
// inner index of `VolumeWriterSnapshot::loop_waits_by_site`: the caller
// path that stood the loop, named where it calls the wait.
pub const LOOP_WAIT_SITES: [&str; 32] = [
    "leaf_write",
    "leaf_release",
    "object_release",
    "tail",
    "recovery_volume",
    "capture",
    "given_back",
    "spill",
    "refused",
    "shut",
    "apply_all",
    "hand_over",
    "answer_again",
    "again_staged",
    "front_settle",
    "unnamed",
    "judge",
    "verified",
    "repair",
    "reopen",
    "bind_sets",
    "recovery_at",
    "give_up",
    "materialise",
    "zeros",
    "read_on",
    "object_read",
    "take_held",
    "replay_file",
    "durable",
    "unkept",
    "torrent",
];

// One volume's writer counts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct VolumeWriterSnapshot {
    // Batches the writer ran, and the operations in them it ran.
    pub batches: u64,
    pub operations: u64,
    // Times the pipeline loop stood still for the writer, and for how long.
    pub loop_waits: u64,
    pub loop_wait_nanos: u64,
    // The same, by what the loop waited for: a read after a file's writes,
    // a file's operations to settle, and the volume's limit while the loop
    // produced output itself (`LOOP_WAIT_KINDS`, in that order).
    pub loop_waits_by_kind: [u64; 3],
    pub loop_wait_nanos_by_kind: [u64; 3],
    // The same again, by kind and then by the place the wait was made from
    // (`LOOP_WAIT_SITES`, in that order).
    pub loop_waits_by_site: [[u64; 32]; 3],
    pub loop_wait_nanos_by_site: [[u64; 32]; 3],
    // Reads the pipeline loop made itself of the writer's files, after its
    // wait, and how long they took, the open included.
    pub loop_reads: u64,
    pub loop_read_nanos: u64,
    // Times a thread other than the loop (a check, a repair, a replay)
    // stood for the writer, and for how long.
    pub aside_waits: u64,
    pub aside_wait_nanos: u64,
    // Files the writer opened, and the time inside those opens.
    pub opens: u64,
    pub open_nanos: u64,
    // The steps of those opens, each when it ran: create, sparse mark and
    // length set at creation.
    pub open_creates: u64,
    pub open_create_nanos: u64,
    pub open_marks: u64,
    pub open_mark_nanos: u64,
    pub open_sizes: u64,
    pub open_size_nanos: u64,
    // Lengths the writer set, at a close or a truncate, the time inside
    // those calls, and closes already at their length that set nothing.
    pub length_sets: u64,
    pub length_set_nanos: u64,
    pub length_sets_skipped: u64,
    // Handles the writer dropped, and the time inside those drops.
    pub closes: u64,
    pub close_nanos: u64,
    // Write-outs the writer started on a share, each after a stride of a
    // file's writes, and the time inside those calls, which wait for the
    // write-out the one before started.
    pub write_outs: u64,
    pub write_out_nanos: u64,
    // Operations that came back with an error.
    pub failed_operations: u64,
    // Operations not run: their caller gave its files up, or an earlier
    // operation of the same caller failed.
    pub abandoned_operations: u64,
    // Writer threads started for the volume, one after another.
    pub threads: u64,
    // Times the writer woke to mail after waiting for it.
    pub woken: u64,
}

#[cfg(test)]
mod tests;
