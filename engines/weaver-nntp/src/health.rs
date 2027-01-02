// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Per-server health tracking with automatic degradation and disabling.
//
// Servers transition through four states based on connection outcomes:
//
// - **Healthy** — all good, use normally
// - **Degraded** — experiencing transient failures, still usable but deprioritised
// - **CoolingDown** — short-lived quarantine after transport/capacity problems
// - **Disabled** — temporarily taken out of rotation (auth failure or too many consecutive errors)

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

// The current operational state of a server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerState {
    // Server is operating normally.
    Healthy,
    // Server is experiencing transient failures but is still usable.
    Degraded {
        consecutive_failures: u32,
    },
    // Server hit a short-lived transport/capacity issue and should be skipped
    // briefly without affecting the longer-lived health state machine.
    CoolingDown {
        until: Instant,
        reason: CooldownReason,
        resume_degraded: Option<u32>,
    },
    // Server is temporarily disabled and should not be used.
    Disabled {
        until: Instant,
        reason: DisableReason,
    },
}

impl ServerState {
    // Whether the server is down at `now`: switched off by a fault, or in a
    // transport cooldown that is still running. A capacity hold is not down;
    // the server works, it is only being given fewer requests.
    pub fn is_down(&self, now: Instant) -> bool {
        match self {
            Self::Disabled { until, .. } => *until > now,
            Self::CoolingDown {
                until,
                reason: CooldownReason::Transport,
                ..
            } => *until > now,
            Self::CoolingDown {
                reason: CooldownReason::Capacity,
                ..
            }
            | Self::Healthy
            | Self::Degraded { .. } => false,
        }
    }
}

// Why a server entered a short-lived cooldown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CooldownReason {
    // Transport-level problems such as timeouts, disconnects, or 400 errors.
    Transport,
    // Capacity-related problems such as too many connections or pool exhaustion.
    Capacity,
}

// Why a server was disabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisableReason {
    // Authentication failed — credentials are wrong or expired.
    AuthFailure,
    // Too many consecutive failures exceeded the disable threshold.
    ConsecutiveFailures,
    // The windowed transport-failure ratio exceeded the configured threshold.
    //
    // The consecutive-failure machine cannot catch a server that fails a
    // steady fraction of attempts: any success resets the run, so a primary
    // stalling 10% of BODY fetches stays "Healthy" forever while a clean
    // backup idles. The ratio window catches failures spread across attempts.
    FailureRatio,
}

// What a failure booked against a server's health was: the provider
// answering, or a failure of the path to it on its download route (see
// [`crate::pool::path_failure`]). Both move the same health; only a
// provider answer holds a posting route of the server's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailureSource {
    Provider,
    Path,
}

// How long a server that refused the login is left alone before its next
// recovery probe. Production's value: a process runs on
// `plan_timing::timing().login_refusal_cooldown`.
pub const LOGIN_REFUSAL_COOLDOWN: Duration = Duration::from_mins(5);

// How long a fill server refusing the login is waited for, by default.
pub const LOGIN_REFUSAL_GIVE_UP: Duration = Duration::from_hours(1);

// Configuration thresholds for health state transitions.
#[derive(Debug, Clone)]
pub struct HealthConfig {
    // Consecutive failures before entering the Degraded state.
    pub degraded_threshold: u32,
    // Consecutive failures before entering the Disabled state.
    pub disable_threshold: u32,
    // Initial backoff duration when disabled due to consecutive failures.
    pub base_backoff: Duration,
    // Maximum backoff duration.
    pub max_backoff: Duration,
    // How long to disable a server after an authentication failure.
    pub auth_disable_duration: Duration,
    // How long a fill server must refuse the login without a break before
    // the refusal is a verdict on the work only it could serve. Until then
    // that work waits for it, as through any other outage.
    pub auth_give_up_after: Duration,
    // How long to cool down a server after a transport-level failure.
    pub transient_cooldown: Duration,
    // How long to cool down a server after a capacity-related failure.
    pub capacity_cooldown: Duration,
    // Length of the rolling window for failure-ratio accounting.
    pub failure_ratio_window: Duration,
    // Minimum attempts inside one window before the ratio can trip; keeps
    // isolated blips on quiet servers from disabling anything.
    pub failure_ratio_min_attempts: u32,
    // Percentage of failed attempts within a window that disables the server.
    pub failure_ratio_threshold_pct: u32,
}

impl Default for HealthConfig {
    fn default() -> Self {
        Self {
            degraded_threshold: 5,
            disable_threshold: 10,
            base_backoff: Duration::from_secs(30),
            max_backoff: Duration::from_secs(60),
            auth_disable_duration: crate::plan_timing::timing().login_refusal_cooldown,
            auth_give_up_after: LOGIN_REFUSAL_GIVE_UP,
            transient_cooldown: Duration::from_secs(10),
            capacity_cooldown: Duration::from_secs(5),
            // 10% sustained transport failure over 40+ attempts is pathological
            // for any real provider (normal transient rates are well under 1%),
            // while the sample floor keeps a single blip from ever tripping.
            failure_ratio_window: Duration::from_secs(30),
            failure_ratio_min_attempts: 40,
            failure_ratio_threshold_pct: 10,
        }
    }
}

// Per-server health state tracker.
#[derive(Debug)]
pub struct ServerHealth {
    state: ServerState,
    // Total successful operations since creation.
    pub success_count: u64,
    // Total failed operations since creation.
    pub failure_count: u64,
    // Current run of consecutive failures (reset on success).
    pub consecutive_failures: u32,
    // Lifetime disable transitions, independent of the current episode backoff.
    disable_count: u32,
    recovery_attempts: u32,
    recovery_pending: bool,
    recovery_event: Option<(u64, u64)>,
    pub(crate) recovery: std::sync::Arc<crate::recovery::RecoveryGate>,
    config: HealthConfig,
    // Exponentially weighted moving average of latency in microseconds.
    latency_ewma_us: f64,
    // Number of latency samples recorded.
    latency_samples: u32,
    // Recent premature connection deaths (connections that died before
    // `MIN_CONNECTION_LIFETIME`). Stored as timestamps for time-windowed counting.
    premature_deaths: Vec<Instant>,
    // Start of the current failure-ratio window; `None` until the first attempt.
    ratio_window_started: Option<Instant>,
    // Attempts recorded in the current failure-ratio window.
    ratio_attempts: u32,
    // Failed attempts recorded in the current failure-ratio window.
    ratio_failures: u32,
    // Where the last refused login left the server's run of refusals, for
    // the tracker to report once.
    login_refusal: Option<crate::recovery::LoginRefusalRun>,
    // A provider answer has been booked since the server last recovered:
    // the state it is in is not its download route's path failures alone.
    provider_failed: bool,
}

impl ServerHealth {
    // Create a new `ServerHealth` starting in the `Healthy` state.
    // Connections younger than this when they die are counted as premature deaths.
    pub const MIN_CONNECTION_LIFETIME: Duration = Duration::from_secs(60);
    // Window for counting recent premature deaths.
    const PREMATURE_DEATH_WINDOW: Duration = Duration::from_secs(120);

    pub fn new(config: HealthConfig) -> Self {
        Self {
            state: ServerState::Healthy,
            success_count: 0,
            failure_count: 0,
            consecutive_failures: 0,
            disable_count: 0,
            recovery_attempts: 0,
            recovery_pending: false,
            recovery_event: None,
            recovery: std::sync::Arc::default(),
            config,
            latency_ewma_us: 0.0,
            latency_samples: 0,
            premature_deaths: Vec::new(),
            ratio_window_started: None,
            ratio_attempts: 0,
            ratio_failures: 0,
            login_refusal: None,
            provider_failed: false,
        }
    }

    // Record a successful operation — resets consecutive failures and returns to Healthy.
    pub fn record_success(&mut self) {
        self.success_count += 1;
        if self.recovery_pending {
            return;
        }
        self.consecutive_failures = 0;
        self.note_ratio_attempt(false, false);
        // In-flight fetches routinely land right after a failure-ratio trip —
        // at the trip threshold most attempts still succeed. Those stragglers
        // must not lift the quarantine whose whole purpose is shifting work
        // away from a server that keeps succeeding most of the time.
        if let ServerState::Disabled { until, reason } = self.state
            && matches!(
                reason,
                DisableReason::AuthFailure | DisableReason::FailureRatio
            )
            && Instant::now() < until
        {
            return;
        }
        self.state = ServerState::Healthy;
        self.recovery_attempts = 0;
        self.provider_failed = false;
    }

    // Record one attempt into the failure-ratio window; returns `true` when
    // the window tripped and moved the server to [`ServerState::Disabled`].
    //
    // Unlike `consecutive_failures` (reset by any success), the window counts
    // cumulatively, so a server failing a steady fraction of a busy workload
    // trips even though successes vastly outnumber failures. Quiet servers
    // never reach `failure_ratio_min_attempts` within one window and fall
    // back to the consecutive machine.
    fn note_ratio_attempt(&mut self, failed: bool, allow_trip: bool) -> bool {
        let now = Instant::now();
        match self.ratio_window_started {
            Some(started) if now.duration_since(started) <= self.config.failure_ratio_window => {}
            _ => {
                self.ratio_window_started = Some(now);
                self.ratio_attempts = 0;
                self.ratio_failures = 0;
            }
        }
        self.ratio_attempts += 1;
        if failed {
            self.ratio_failures += 1;
        }
        if !allow_trip || matches!(self.state, ServerState::Disabled { .. }) {
            return false;
        }
        if self.ratio_attempts < self.config.failure_ratio_min_attempts
            || self.ratio_failures.saturating_mul(100)
                < self
                    .ratio_attempts
                    .saturating_mul(self.config.failure_ratio_threshold_pct)
        {
            return false;
        }
        self.quarantine(DisableReason::FailureRatio);
        self.ratio_window_started = None;
        self.ratio_attempts = 0;
        self.ratio_failures = 0;
        true
    }

    // Record a failed operation.
    //
    // If `is_auth` is true the server is immediately disabled regardless of the
    // consecutive failure count. Otherwise the state transitions through
    // Degraded and eventually Disabled based on configured thresholds.
    pub fn record_failure(&mut self, is_auth: bool) {
        self.record_failure_gated(is_auth, true);
    }

    // [`Self::record_failure`] with an explicit failure-ratio trip gate.
    //
    // [`HealthTracker`] passes `allow_ratio_trip: false` when no other fill
    // server could absorb the shifted load — disabling the only usable
    // server would turn a 10%-flaky-but-90%-working connection into a full
    // outage. The window still counts attempts either way.
    pub fn record_failure_gated(&mut self, is_auth: bool, allow_ratio_trip: bool) {
        self.record_failure_from(is_auth, allow_ratio_trip, FailureSource::Provider);
    }

    // [`Self::record_failure_gated`] for a failure of `source`. A login
    // refusal is the provider's answer whatever `source` says. The kind
    // changes nothing in the health below; it is kept only to say what the
    // state was produced by.
    pub(crate) fn record_failure_from(
        &mut self,
        is_auth: bool,
        allow_ratio_trip: bool,
        source: FailureSource,
    ) {
        if is_auth || source == FailureSource::Provider {
            self.note_provider_answer();
        }
        self.failure_count += 1;
        self.consecutive_failures += 1;

        if matches!(self.state, ServerState::Disabled { .. }) {
            return;
        }

        if is_auth {
            let Some((until, run)) = self.recovery.quarantine_for_credentials(
                self.config.auth_disable_duration,
                self.config.auth_give_up_after,
                self.recovery_event,
            ) else {
                return;
            };
            self.login_refusal = Some(run);
            self.disable_count += 1;
            self.recovery_pending = true;
            self.state = ServerState::Disabled {
                until,
                reason: DisableReason::AuthFailure,
            };
            return;
        }

        // A ratio trip subsumes the consecutive-threshold transitions below.
        if self.note_ratio_attempt(true, allow_ratio_trip) {
            return;
        }

        if self.recovery_pending || self.consecutive_failures >= self.config.disable_threshold {
            self.quarantine(DisableReason::ConsecutiveFailures);
        } else if self.consecutive_failures >= self.config.degraded_threshold {
            self.state = ServerState::Degraded {
                consecutive_failures: self.consecutive_failures,
            };
        }
    }

    // Record a short-lived transport or capacity failure.
    //
    // Capacity failures only trigger a brief cooldown. Transport failures also
    // advance the longer-lived degraded/disabled thresholds so a flaky primary
    // eventually yields to backup servers instead of re-entering immediately forever.
    pub fn record_cooldown(&mut self, reason: CooldownReason) {
        self.record_cooldown_gated(reason, true);
    }

    // [`Self::record_cooldown`] with an explicit failure-ratio trip gate
    // (see [`Self::record_failure_gated`]).
    pub fn record_cooldown_gated(&mut self, reason: CooldownReason, allow_ratio_trip: bool) {
        self.failure_count += 1;

        if matches!(self.state, ServerState::Disabled { .. }) {
            return;
        }

        // Ratio accounting runs first: when sustained transport flake trips
        // the window, the resulting disable subsumes the short cooldown.
        // Capacity rejections are provider connection policy, not flakiness,
        // and stay out of the ratio window.
        if matches!(reason, CooldownReason::Transport)
            && self.note_ratio_attempt(true, allow_ratio_trip)
        {
            return;
        }

        let (duration, resume_degraded) = match reason {
            // Transport problems should still participate in the longer-lived
            // degraded/disabled state machine so a server that repeatedly
            // times out does not keep hopping in and out of short cooldowns
            // forever while remaining the preferred primary.
            CooldownReason::Transport => {
                self.consecutive_failures += 1;

                if self.recovery_pending
                    || self.consecutive_failures >= self.config.disable_threshold
                {
                    self.quarantine(DisableReason::ConsecutiveFailures);
                    return;
                }

                let resume_degraded = if self.consecutive_failures >= self.config.degraded_threshold
                {
                    Some(self.consecutive_failures)
                } else {
                    None
                };

                (self.config.transient_cooldown, resume_degraded)
            }
            CooldownReason::Capacity => {
                let resume_degraded = match self.state {
                    ServerState::Degraded {
                        consecutive_failures,
                    } => Some(consecutive_failures),
                    ServerState::CoolingDown {
                        resume_degraded, ..
                    } => resume_degraded,
                    ServerState::Healthy | ServerState::Disabled { .. } => None,
                };

                (self.config.capacity_cooldown, resume_degraded)
            }
        };

        self.state = ServerState::CoolingDown {
            until: Instant::now() + duration,
            reason,
            resume_degraded,
        };
    }

    // A provider answer is in the server's present run: its state, and a
    // quarantine running now, hold every route of the server.
    fn note_provider_answer(&mut self) {
        self.provider_failed = true;
        self.recovery.note_provider_answer();
    }

    // Whether a provider answer has been booked since the server last
    // recovered. False while its state is its download route's path
    // failures alone, which do not hold a posting route of its own.
    pub(crate) fn provider_failed(&self) -> bool {
        self.provider_failed
    }

    // Whether this server can currently accept work.
    pub fn is_available(&self) -> bool {
        !matches!(
            self.state,
            ServerState::Disabled { .. } | ServerState::CoolingDown { .. }
        )
    }

    // The current state of this server.
    pub fn state(&self) -> &ServerState {
        &self.state
    }

    // How many times this server has been disabled since process start. Drives
    // the exponential re-enable backoff and is exported as a monitoring
    // counter — a server that keeps flapping shows a climbing value even when
    // each individual outage is short enough to miss a scrape.
    pub fn disable_count(&self) -> u32 {
        self.disable_count
    }

    // If the server is disabled and the backoff period has elapsed, transition
    // back to Degraded. A separate gate admits one fresh demanded connection;
    // cached stragglers cannot decide the recovery outcome.
    pub fn check_reenable(&mut self) {
        let _ = self.check_reenable_at(Instant::now());
    }

    // True when the state changed, so the tracker publishes only then.
    fn check_reenable_at(&mut self, now: Instant) -> bool {
        match self.state {
            ServerState::Disabled { until, .. } if now >= until => {
                let probe_failures = 0;
                self.consecutive_failures = probe_failures;
                self.state = ServerState::Degraded {
                    consecutive_failures: probe_failures,
                };
                true
            }
            ServerState::CoolingDown {
                until,
                resume_degraded,
                ..
            } if now >= until => {
                self.state = match resume_degraded {
                    Some(consecutive_failures) => ServerState::Degraded {
                        consecutive_failures,
                    },
                    None => ServerState::Healthy,
                };
                true
            }
            _ => false,
        }
    }

    // Record a latency sample, updating the EWMA with α=0.2.
    //
    // The first sample seeds the EWMA directly; subsequent samples are
    // blended using `new = α * sample + (1 - α) * old`.
    pub fn record_latency(&mut self, duration: Duration) {
        let sample_us = duration.as_secs_f64() * 1_000_000.0;
        if self.latency_samples == 0 {
            self.latency_ewma_us = sample_us;
        } else {
            const ALPHA: f64 = 0.2;
            self.latency_ewma_us = ALPHA * sample_us + (1.0 - ALPHA) * self.latency_ewma_us;
        }
        self.latency_samples += 1;
    }

    // The EWMA latency in milliseconds once a request has been timed; a
    // server nothing has been asked of has no figure.
    pub fn measured_latency_ms(&self) -> Option<f64> {
        (self.latency_samples > 0).then(|| self.latency_ewma_us / 1_000.0)
    }

    // Returns the EWMA latency in milliseconds, or 50.0 if no samples have
    // been recorded yet (cold start default).
    pub fn latency_ms(&self) -> f64 {
        if self.latency_samples == 0 {
            50.0
        } else {
            self.latency_ewma_us / 1_000.0
        }
    }

    // Record a premature connection death — a connection that died before
    // reaching `MIN_CONNECTION_LIFETIME`. Indicates infrastructure problems
    // (firewalls, proxies, ISP throttling) rather than article-level issues.
    pub fn record_premature_death(&mut self) {
        let now = Instant::now();
        self.premature_deaths.push(now);
        // Prune entries outside the window.
        let cutoff = now - Self::PREMATURE_DEATH_WINDOW;
        self.premature_deaths.retain(|&t| t > cutoff);
    }

    // Count of premature connection deaths within the recent time window.
    pub fn recent_premature_deaths(&self) -> usize {
        let cutoff = Instant::now() - Self::PREMATURE_DEATH_WINDOW;
        self.premature_deaths
            .iter()
            .filter(|&&t| t > cutoff)
            .count()
    }

    // Compute the exponential backoff duration capped at `max_backoff`.
    fn compute_backoff(&self) -> Duration {
        let multiplier = 2u32.saturating_pow(self.recovery_attempts);
        let backoff = self.config.base_backoff.saturating_mul(multiplier);
        backoff.min(self.config.max_backoff)
    }

    fn quarantine(&mut self, reason: DisableReason) {
        let duration = self.compute_backoff();
        let Some(until) =
            self.recovery
                .quarantine_from(duration, self.recovery_event, !self.provider_failed)
        else {
            return;
        };
        self.recovery_attempts = self.recovery_attempts.saturating_add(1);
        self.disable_count = self.disable_count.saturating_add(1);
        self.recovery_pending = true;
        self.state = ServerState::Disabled { until, reason };
    }

    // A lifted gate with the recovery still pending here is a probe that was
    // answered (see [`crate::recovery::ConnectionHealth::answered`]): the
    // server is up from that answer, whatever the outcome being recorded now.
    fn settle_answered_recovery(&mut self) {
        if self.recovery_pending && !self.recovery.quarantined() {
            self.recovery_pending = false;
            self.recovery_attempts = 0;
            self.state = ServerState::Healthy;
            self.ratio_window_started = None;
            self.provider_failed = false;
        }
    }

    #[cfg(test)]
    pub(crate) fn record_connection_outcome(
        &mut self,
        ticket: &crate::recovery::ConnectionHealth,
        success: bool,
        auth: bool,
        allow_ratio_trip: bool,
    ) {
        self.record_connection_outcome_from(
            ticket,
            success,
            auth,
            allow_ratio_trip,
            FailureSource::Provider,
        );
    }

    // [`Self::record_connection_outcome`], a failure booked as `source`.
    pub(crate) fn record_connection_outcome_from(
        &mut self,
        ticket: &crate::recovery::ConnectionHealth,
        success: bool,
        auth: bool,
        allow_ratio_trip: bool,
        source: FailureSource,
    ) {
        if !success && !ticket.first_failure() {
            return;
        }
        if !ticket.current() {
            if success {
                self.success_count += 1;
            } else {
                self.failure_count += 1;
            }
            return;
        }
        if success {
            ticket.complete_recovery();
        }
        self.settle_answered_recovery();
        if success {
            self.record_success();
        } else {
            if ticket.probing() {
                self.recovery_pending = true;
                self.recovery_attempts = self.recovery_attempts.max(1);
                // Probe admission is authoritative even if no ranking pass
                // has refreshed this generation's expired health snapshot.
                self.state = ServerState::Degraded {
                    consecutive_failures: 0,
                };
            }
            self.recovery_event = Some(ticket.event_key());
            self.record_failure_from(auth, allow_ratio_trip, source);
            self.recovery_event = None;
        }
    }
}

// Each server's availability as the tracker last decided it, readable
// without the tracker's lock.
//
// The tracker writes a server's entry whenever that server's state changes,
// and the entry carries the instant an unavailable state ends. Reading it at
// any later instant gives the answer [`HealthTracker::is_available`] would
// give then, re-enable included, so a reader never has to wait for the lock
// or ask again because someone else held it.
#[derive(Debug)]
pub(crate) struct AvailabilityBoard {
    origin: Instant,
    // Zero while the server is available; otherwise one more than the
    // nanoseconds from `origin` at which its cooldown or disable ends.
    until: Vec<AtomicU64>,
    #[cfg(test)]
    clock: std::sync::Mutex<Option<Instant>>,
}

impl AvailabilityBoard {
    fn new(server_count: usize) -> Self {
        Self {
            origin: Instant::now(),
            until: (0..server_count).map(|_| AtomicU64::new(0)).collect(),
            #[cfg(test)]
            clock: std::sync::Mutex::new(None),
        }
    }

    fn publish(&self, idx: usize, state: &ServerState) {
        let raw = match state {
            ServerState::Healthy | ServerState::Degraded { .. } => 0,
            ServerState::CoolingDown { until, .. } | ServerState::Disabled { until, .. } => {
                u64::try_from(until.saturating_duration_since(self.origin).as_nanos())
                    .unwrap_or(u64::MAX - 1)
                    .saturating_add(1)
            }
        };
        if let Some(slot) = self.until.get(idx) {
            slot.store(raw, Ordering::Release);
        }
    }

    // Every server's entry as stored, for the tests that compare boards.
    #[cfg(test)]
    fn raw(&self) -> Vec<u64> {
        self.until
            .iter()
            .map(|slot| slot.load(Ordering::Acquire))
            .collect()
    }

    // Whether the server accepts work now.
    pub(crate) fn is_available(&self, idx: usize) -> bool {
        let raw = self
            .until
            .get(idx)
            .map_or(0, |slot| slot.load(Ordering::Acquire));
        raw == 0 || self.now() >= self.origin + Duration::from_nanos(raw - 1)
    }

    fn now(&self) -> Instant {
        #[cfg(test)]
        if let Some(now) = *self.clock.lock().unwrap() {
            return now;
        }
        Instant::now()
    }
}

// The one line said when a server's run of login refusals has lasted its
// give-up time and the work that waited on it has been weighed.
pub(crate) fn warn_login_refusal_gave_up(server_idx: usize, give_up_after: Duration) {
    tracing::warn!(
        server = server_idx,
        give_up_after_secs = give_up_after.as_secs(),
        "server has refused the login for its whole give-up time; the work only it \
         can serve is booked missing"
    );
}

// Manages health state for multiple servers.
#[derive(Debug)]
pub struct HealthTracker {
    servers: Vec<ServerHealth>,
    board: Arc<AvailabilityBoard>,
    #[cfg(test)]
    reenable_clock: Option<Instant>,
    // Backfill flag per server, parallel to `servers`. Failure-ratio trips
    // only fire when another FILL server can absorb the shifted load;
    // backfill servers never count (health never unlocks backfill, so
    // disabling the last fill server in their favor would stall fill work).
    backfill: Vec<bool>,
}

impl HealthTracker {
    pub(crate) fn set_recovery_gate(
        &mut self,
        idx: usize,
        gate: Arc<crate::recovery::RecoveryGate>,
    ) {
        // The gate's run of login refusals carries over: a pool rebuilt
        // over the same server never ends it. What does is said where the
        // pool becomes the one in use; see `NntpPool::activated`.
        self.servers[idx].recovery = gate;
    }

    // The lock-free view of every server's availability this tracker keeps
    // current.
    pub(crate) fn availability(&self) -> Arc<AvailabilityBoard> {
        Arc::clone(&self.board)
    }

    fn publish(&self, idx: usize) {
        self.board.publish(idx, self.servers[idx].state());
    }

    // The outcome of a connection, a failure booked as `source`.
    pub(crate) fn record_connection_outcome(
        &mut self,
        server_idx: usize,
        ticket: &crate::recovery::ConnectionHealth,
        success: bool,
        auth: bool,
        source: FailureSource,
    ) {
        let allow_ratio_trip = self.ratio_trip_allowed(server_idx);
        let probing = !success && ticket.probing();
        let failures_before = self.servers[server_idx].failure_count;
        self.servers[server_idx].record_connection_outcome_from(
            ticket,
            success,
            auth,
            allow_ratio_trip,
            source,
        );
        self.publish(server_idx);
        self.report_login_refusal(server_idx);
        // A ticket reports only its first failure, so the count moves once.
        if probing && self.servers[server_idx].failure_count != failures_before {
            Self::warn_probe_failed(server_idx, &self.servers[server_idx]);
        }
    }

    // One line when a server's run of login refusals begins, never per
    // article or per probe. The line for a run that has lasted its give-up
    // time is said where the verdict is told; see
    // `NntpPool::mark_login_refusal_verdicts_told`. A backfill server's
    // refusal is answered at once and holds nothing, so neither line is
    // said for it.
    fn report_login_refusal(&mut self, server_idx: usize) {
        let backfill = self.backfill.get(server_idx).copied().unwrap_or(false);
        let health = &mut self.servers[server_idx];
        let run = health.login_refusal.take();
        if backfill {
            return;
        }
        match run {
            Some(crate::recovery::LoginRefusalRun::Began) => tracing::warn!(
                server = server_idx,
                give_up_after_secs = health.config.auth_give_up_after.as_secs(),
                "server refuses the login; the work only it can serve waits for it"
            ),
            Some(crate::recovery::LoginRefusalRun::Waiting) | None => {}
        }
    }

    // One line per failed recovery probe: a server that never leaves
    // quarantine is otherwise invisible between throttled fetch-failure logs.
    fn warn_probe_failed(server_idx: usize, health: &ServerHealth) {
        tracing::warn!(
            server = server_idx,
            recovery_attempts = health.recovery_attempts,
            "recovery probe failed; server stays quarantined until the next probe"
        );
    }

    // Create a tracker for `server_count` servers, all starting Healthy and
    // all treated as fill servers.
    pub fn new(server_count: usize, config: HealthConfig) -> Self {
        Self::new_with_backfill(server_count, config, vec![false; server_count])
    }

    // Create a tracker with explicit per-server backfill flags.
    pub fn new_with_backfill(
        server_count: usize,
        config: HealthConfig,
        backfill: Vec<bool>,
    ) -> Self {
        debug_assert_eq!(backfill.len(), server_count);
        let servers = (0..server_count)
            .map(|_| ServerHealth::new(config.clone()))
            .collect();
        Self {
            servers,
            board: Arc::new(AvailabilityBoard::new(server_count)),
            backfill,
            #[cfg(test)]
            reenable_clock: None,
        }
    }

    // Whether a failure-ratio trip on `server_idx` has somewhere to shift
    // load: another fill server that is currently usable. A server sitting in
    // an unexpired disable/cooldown does not count — conservative, since the
    // next window re-evaluates after it re-enables.
    fn ratio_trip_allowed(&self, server_idx: usize) -> bool {
        self.servers.iter().enumerate().any(|(idx, server)| {
            idx != server_idx
                && !self.backfill.get(idx).copied().unwrap_or(false)
                && matches!(
                    server.state(),
                    ServerState::Healthy | ServerState::Degraded { .. }
                )
        })
    }

    // Record a successful operation for the given server.
    pub fn record_success(&mut self, server_idx: usize) {
        self.servers[server_idx].record_success();
        self.publish(server_idx);
    }

    // Record a failed operation for the given server.
    pub fn record_failure(&mut self, server_idx: usize, is_auth: bool) {
        self.record_failure_from(server_idx, is_auth, FailureSource::Provider);
    }

    // [`Self::record_failure`], booked as `source`.
    pub(crate) fn record_failure_from(
        &mut self,
        server_idx: usize,
        is_auth: bool,
        source: FailureSource,
    ) {
        let allow_ratio_trip = self.ratio_trip_allowed(server_idx);
        self.servers[server_idx].record_failure_from(is_auth, allow_ratio_trip, source);
        self.publish(server_idx);
        self.report_login_refusal(server_idx);
    }

    // Record a short-lived cooldown-worthy failure for the given server.
    pub fn record_cooldown(&mut self, server_idx: usize, reason: CooldownReason) {
        let allow_ratio_trip = self.ratio_trip_allowed(server_idx);
        self.servers[server_idx].record_cooldown_gated(reason, allow_ratio_trip);
        self.publish(server_idx);
    }

    // Whether the given server is available for work. Every other change
    // of state publishes as it is made, so a re-check that changed nothing
    // leaves the board as it stands.
    pub fn is_available(&mut self, server_idx: usize) -> bool {
        let now = self.reenable_now();
        if self.servers[server_idx].check_reenable_at(now) {
            self.publish(server_idx);
        }
        self.servers[server_idx].is_available()
    }

    // Check all disabled servers and re-enable any whose backoff has
    // expired, publishing only the ones that changed.
    pub fn check_reenable_all(&mut self) {
        let now = self.reenable_now();
        for idx in 0..self.servers.len() {
            if self.servers[idx].check_reenable_at(now) {
                self.publish(idx);
            }
        }
    }

    // Server `idx` is taken back now, whatever time its disable or cooldown
    // has left.
    #[cfg(any(test, feature = "test-support"))]
    pub fn lapse_disable_for_test(&mut self, idx: usize) {
        let past_any = Instant::now() + std::time::Duration::from_secs(366 * 24 * 3600);
        if self.servers[idx].check_reenable_at(past_any) {
            self.publish(idx);
        }
    }

    fn reenable_now(&self) -> Instant {
        #[cfg(test)]
        if let Some(now) = self.reenable_clock {
            return now;
        }
        Instant::now()
    }

    // Publish every server whether it changed or not, as every re-check
    // once did, for the tests that hold the board to that.
    #[cfg(test)]
    fn publish_all(&self) {
        for idx in 0..self.servers.len() {
            self.publish(idx);
        }
    }

    #[cfg(test)]
    pub(crate) fn set_reenable_clock(&mut self, now: Instant) {
        self.reenable_clock = Some(now);
        *self.board.clock.lock().unwrap() = Some(now);
    }

    // Return server indices ordered by health: Healthy first, Degraded second,
    // Disabled servers are excluded entirely.
    pub fn ordered_servers(&mut self) -> Vec<usize> {
        self.check_reenable_all();

        let mut healthy = Vec::new();
        let mut degraded = Vec::new();

        for (idx, server) in self.servers.iter().enumerate() {
            match server.state() {
                ServerState::Healthy => healthy.push(idx),
                ServerState::Degraded { .. } => degraded.push(idx),
                ServerState::CoolingDown { .. } | ServerState::Disabled { .. } => {}
            }
        }

        healthy.extend(degraded);
        healthy
    }

    // Record a premature connection death for the given server.
    pub fn record_premature_death(&mut self, server_idx: usize) {
        self.servers[server_idx].record_premature_death();
    }

    // Recent premature deaths for the given server.
    pub fn recent_premature_deaths(&self, server_idx: usize) -> usize {
        self.servers[server_idx].recent_premature_deaths()
    }

    // Record a latency sample for the given server.
    pub fn record_latency(&mut self, server_idx: usize, duration: Duration) {
        self.servers[server_idx].record_latency(duration);
    }

    // Returns the EWMA latency in milliseconds for the given server.
    pub fn measured_latency_ms(&self, server_idx: usize) -> Option<f64> {
        self.servers[server_idx].measured_latency_ms()
    }

    pub fn latency_ms(&self, server_idx: usize) -> f64 {
        self.servers[server_idx].latency_ms()
    }

    // Get a reference to the health state for a specific server.
    pub fn server(&self, server_idx: usize) -> &ServerHealth {
        &self.servers[server_idx]
    }
}

#[cfg(test)]
#[path = "health/recovery_tests.rs"]
mod recovery_tests;

#[cfg(test)]
mod tests {
    use super::*;

    // Longer than any test runs: a quarantine or cooldown never lapses on
    // its own, so a test that needs one over says so with [`lapse`].
    const NEVER_LAPSES: Duration = Duration::from_secs(3600);

    fn test_config() -> HealthConfig {
        HealthConfig {
            degraded_threshold: 3,
            disable_threshold: 5,
            base_backoff: NEVER_LAPSES,
            max_backoff: NEVER_LAPSES * 2,
            auth_disable_duration: NEVER_LAPSES,
            auth_give_up_after: LOGIN_REFUSAL_GIVE_UP,
            transient_cooldown: NEVER_LAPSES,
            capacity_cooldown: NEVER_LAPSES,
            // High sample floor so consecutive-machine tests above never
            // interact with the ratio window.
            failure_ratio_window: Duration::from_secs(3600),
            failure_ratio_min_attempts: 40,
            failure_ratio_threshold_pct: 10,
        }
    }

    // End the server's current quarantine or cooldown now, instead of
    // waiting for it to run out.
    fn lapse(health: &mut ServerHealth) {
        match &mut health.state {
            ServerState::Disabled { until, .. } | ServerState::CoolingDown { until, .. } => {
                *until = Instant::now();
            }
            ServerState::Healthy | ServerState::Degraded { .. } => {
                panic!("nothing to lapse in {:?}", health.state)
            }
        }
        if health.recovery.quarantined() {
            health.recovery.expire_now();
        }
    }

    fn ratio_config(min_attempts: u32, threshold_pct: u32, window: Duration) -> HealthConfig {
        HealthConfig {
            failure_ratio_window: window,
            failure_ratio_min_attempts: min_attempts,
            failure_ratio_threshold_pct: threshold_pct,
            ..test_config()
        }
    }

    #[test]
    fn failure_ratio_trips_despite_interleaved_successes() {
        let mut health = ServerHealth::new(ratio_config(10, 20, Duration::from_secs(3600)));

        // 8 successes and 2 transport failures, interleaved so the run of
        // consecutive failures never exceeds one — the consecutive machine is
        // structurally blind to this shape.
        for attempt in 0..10 {
            if attempt % 5 == 4 {
                health.record_cooldown(CooldownReason::Transport);
            } else {
                health.record_success();
            }
            assert!(health.consecutive_failures <= 1);
        }

        assert!(matches!(
            health.state(),
            ServerState::Disabled {
                reason: DisableReason::FailureRatio,
                ..
            }
        ));
        assert!(!health.is_available());
    }

    #[test]
    fn failure_ratio_needs_min_samples() {
        let mut health = ServerHealth::new(ratio_config(10, 20, Duration::from_secs(3600)));

        // 25% failure ratio, but below the sample floor: a blip, not a trend.
        health.record_cooldown(CooldownReason::Transport);
        for _ in 0..3 {
            health.record_success();
        }

        assert_eq!(*health.state(), ServerState::Healthy);
        assert!(health.is_available());
    }

    #[test]
    fn capacity_cooldowns_stay_out_of_the_ratio_window() {
        let mut health = ServerHealth::new(ratio_config(4, 25, Duration::from_secs(3600)));

        // Provider capacity rejections at any rate must not trip the ratio.
        for _ in 0..12 {
            health.record_cooldown(CooldownReason::Capacity);
            health.record_success();
        }

        assert!(!matches!(
            health.state(),
            ServerState::Disabled {
                reason: DisableReason::FailureRatio,
                ..
            }
        ));
    }

    #[test]
    fn success_stragglers_do_not_lift_ratio_disable() {
        let mut health = ServerHealth::new(ratio_config(4, 50, Duration::from_secs(3600)));

        for _ in 0..2 {
            health.record_success();
            health.record_cooldown(CooldownReason::Transport);
        }
        assert!(matches!(
            health.state(),
            ServerState::Disabled {
                reason: DisableReason::FailureRatio,
                ..
            }
        ));

        // At a 10% failure rate, ~9 in-flight successes land right after the
        // trip. They must not restore Healthy while the quarantine holds.
        for _ in 0..9 {
            health.record_success();
        }
        assert!(!health.is_available());
        assert!(matches!(
            health.state(),
            ServerState::Disabled {
                reason: DisableReason::FailureRatio,
                ..
            }
        ));
    }

    #[test]
    fn ratio_window_expiry_resets_counts() {
        let window = NEVER_LAPSES;
        let mut health = ServerHealth::new(ratio_config(4, 50, window));

        health.record_cooldown(CooldownReason::Transport);
        health.record_cooldown(CooldownReason::Transport);
        // Start the window a full length back rather than waiting it out.
        health.ratio_window_started = health
            .ratio_window_started
            .map(|started| started - window - Duration::from_millis(1));

        // Fresh window: 1 failure over 4 attempts stays under 50% — without
        // the reset the carried failures would have tripped at attempt four.
        for _ in 0..3 {
            health.record_success();
        }
        health.record_cooldown(CooldownReason::Transport);

        // The final failure still earns its short transport cooldown, but the
        // ratio must not have tripped: without the reset, six attempts with
        // three failures would have crossed the 50% threshold.
        assert!(matches!(
            health.state(),
            ServerState::CoolingDown {
                reason: CooldownReason::Transport,
                ..
            }
        ));
    }

    // Drive one server in a tracker through a 50% failure pattern that
    // crosses the ratio threshold (min 4 samples).
    fn drive_ratio_pattern(tracker: &mut HealthTracker, server_idx: usize) {
        for _ in 0..4 {
            tracker.record_success(server_idx);
            tracker.record_cooldown(server_idx, CooldownReason::Transport);
        }
    }

    #[test]
    fn tracker_ratio_trip_requires_another_usable_fill_server() {
        // Single server: never trip — disabling the only server would turn a
        // flaky-but-working connection into a full outage.
        let mut solo = HealthTracker::new(1, ratio_config(4, 50, Duration::from_secs(3600)));
        drive_ratio_pattern(&mut solo, 0);
        assert!(!matches!(
            solo.server(0).state(),
            ServerState::Disabled {
                reason: DisableReason::FailureRatio,
                ..
            }
        ));

        // A backfill server is not an alternative: health never unlocks
        // backfill, so the fill workload would stall.
        let mut with_backfill = HealthTracker::new_with_backfill(
            2,
            ratio_config(4, 50, Duration::from_secs(3600)),
            vec![false, true],
        );
        drive_ratio_pattern(&mut with_backfill, 0);
        assert!(!matches!(
            with_backfill.server(0).state(),
            ServerState::Disabled {
                reason: DisableReason::FailureRatio,
                ..
            }
        ));

        // A second fill server that is itself disabled does not count either.
        let mut peer_down = HealthTracker::new(2, ratio_config(4, 50, Duration::from_secs(3600)));
        peer_down.record_failure(1, true);
        assert!(!peer_down.is_available(1));
        drive_ratio_pattern(&mut peer_down, 0);
        assert!(!matches!(
            peer_down.server(0).state(),
            ServerState::Disabled {
                reason: DisableReason::FailureRatio,
                ..
            }
        ));

        // With a healthy second fill server the trip fires and shifts load.
        let mut pair = HealthTracker::new(2, ratio_config(4, 50, Duration::from_secs(3600)));
        drive_ratio_pattern(&mut pair, 0);
        assert!(matches!(
            pair.server(0).state(),
            ServerState::Disabled {
                reason: DisableReason::FailureRatio,
                ..
            }
        ));
        assert!(pair.is_available(1));
    }

    #[test]
    fn ratio_disable_reenables_as_degraded_probe() {
        let mut health = ServerHealth::new(ratio_config(4, 50, Duration::from_secs(3600)));

        for _ in 0..2 {
            health.record_success();
            health.record_cooldown(CooldownReason::Transport);
        }
        assert!(!health.is_available());

        lapse(&mut health);
        health.check_reenable();

        // Same re-entry semantics as a consecutive-failure disable: probe as
        // Degraded one failure below the breaker.
        assert!(matches!(health.state(), ServerState::Degraded { .. }));
        assert!(health.is_available());
    }

    #[test]
    fn healthy_by_default() {
        let health = ServerHealth::new(test_config());
        assert_eq!(*health.state(), ServerState::Healthy);
        assert!(health.is_available());
        assert_eq!(health.success_count, 0);
        assert_eq!(health.failure_count, 0);
        assert_eq!(health.consecutive_failures, 0);
    }

    #[test]
    fn degradation_after_failures() {
        let mut health = ServerHealth::new(test_config());

        // Below threshold — still healthy.
        for _ in 0..2 {
            health.record_failure(false);
        }
        assert_eq!(*health.state(), ServerState::Healthy);

        // Hit the degraded threshold (3).
        health.record_failure(false);
        assert!(matches!(
            health.state(),
            ServerState::Degraded {
                consecutive_failures: 3
            }
        ));
        assert!(health.is_available());
    }

    #[test]
    fn disable_after_many_failures() {
        let mut health = ServerHealth::new(test_config());

        // Accumulate failures up to the disable threshold (5).
        for _ in 0..5 {
            health.record_failure(false);
        }

        assert!(matches!(
            health.state(),
            ServerState::Disabled {
                reason: DisableReason::ConsecutiveFailures,
                ..
            }
        ));
        assert!(!health.is_available());
        assert_eq!(health.failure_count, 5);
    }

    #[test]
    fn auth_failure_disables_immediately() {
        let mut health = ServerHealth::new(test_config());

        // A single auth failure should disable immediately.
        health.record_failure(true);

        assert!(matches!(
            health.state(),
            ServerState::Disabled {
                reason: DisableReason::AuthFailure,
                ..
            }
        ));
        assert!(!health.is_available());
        assert_eq!(health.failure_count, 1);
        assert_eq!(health.consecutive_failures, 1);
    }

    #[test]
    fn disable_count_is_observable() {
        let mut health = ServerHealth::new(test_config());
        assert_eq!(health.disable_count(), 0);

        health.record_failure(true);
        assert_eq!(health.disable_count(), 1);
    }

    #[test]
    fn auth_rejection_survives_inflight_results_during_cooldown() {
        let config = test_config();
        let mut health = ServerHealth::new(config.clone());
        health.record_failure(true);
        health.check_reenable();
        health.record_success();
        health.record_failure(false);
        health.record_cooldown(CooldownReason::Transport);
        health.record_cooldown(CooldownReason::Capacity);
        assert!(matches!(
            health.state(),
            ServerState::Disabled {
                reason: DisableReason::AuthFailure,
                ..
            }
        ));
        assert!(!health.is_available());
        assert!(ServerHealth::new(config).is_available());
    }

    #[test]
    fn success_resets_consecutive() {
        let mut health = ServerHealth::new(test_config());

        // Push into degraded state.
        for _ in 0..4 {
            health.record_failure(false);
        }
        assert!(matches!(health.state(), ServerState::Degraded { .. }));

        // A success should reset everything back to healthy.
        health.record_success();
        assert_eq!(*health.state(), ServerState::Healthy);
        assert_eq!(health.consecutive_failures, 0);
        assert_eq!(health.success_count, 1);
        assert_eq!(health.failure_count, 4);
    }

    #[test]
    fn reenable_after_backoff() {
        let mut health = ServerHealth::new(test_config());

        health.record_failure(true);
        assert!(!health.is_available());

        lapse(&mut health);

        health.check_reenable();
        // Re-enables as Degraded (probationary), not Healthy.
        assert!(matches!(health.state(), ServerState::Degraded { .. }));
        assert!(health.is_available());
        // A new recovery attempt starts without stale failure debt.
        assert_eq!(health.consecutive_failures, 0);

        // Untagged success (or handshake alone) cannot prove recovery.
        health.record_success();
        assert!(matches!(health.state(), ServerState::Degraded { .. }));
        let probe = health.recovery.admit(true).unwrap();
        health.record_connection_outcome(&probe.0, true, false, false);
        assert_eq!(*health.state(), ServerState::Healthy);
        assert_eq!(health.consecutive_failures, 0);
    }

    // A re-check publishes only a server whose state it changed. Stepped
    // from before to after the end of a cooldown and of a disable, the board
    // holds what publishing every server on every re-check would have left,
    // and answers and orders the servers as that did.
    #[test]
    fn a_recheck_that_changes_nothing_leaves_the_board_as_publishing_would() {
        let config = HealthConfig {
            transient_cooldown: Duration::from_secs(60),
            base_backoff: Duration::from_secs(120),
            ..test_config()
        };
        let mut tracker = HealthTracker::new(3, config);
        let board = tracker.availability();
        tracker.record_cooldown(0, CooldownReason::Transport);
        for _ in 0..5 {
            tracker.record_failure(1, false);
        }
        let ends = |tracker: &HealthTracker, idx: usize| match tracker.server(idx).state() {
            ServerState::CoolingDown { until, .. } | ServerState::Disabled { until, .. } => *until,
            state => panic!("server {idx} has no end in {state:?}"),
        };
        let cooled = ends(&tracker, 0);
        let enabled = ends(&tracker, 1);
        assert!(matches!(
            tracker.server(1).state(),
            ServerState::Disabled { .. }
        ));
        assert!(cooled < enabled);

        let tick = Duration::from_nanos(1);
        let steps = [
            (cooled - tick, [false, false, true], vec![2]),
            (cooled, [true, false, true], vec![0, 2]),
            (cooled + tick, [true, false, true], vec![0, 2]),
            (enabled - tick, [true, false, true], vec![0, 2]),
            (enabled, [true, true, true], vec![0, 2, 1]),
            (enabled + tick, [true, true, true], vec![0, 2, 1]),
        ];
        for (at, available, order) in steps {
            tracker.set_reenable_clock(at);
            let read = |board: &AvailabilityBoard| [0, 1, 2].map(|idx| board.is_available(idx));
            // The board alone, before the tracker re-checks anything.
            assert_eq!(read(&board), available, "{at:?}");
            assert_eq!(tracker.ordered_servers(), order, "{at:?}");
            let asked = [0, 1, 2].map(|idx| tracker.is_available(idx));
            let kept = board.raw();
            assert_eq!(asked, available, "{at:?}");
            assert_eq!(read(&board), available, "{at:?}");

            tracker.publish_all();
            assert_eq!(board.raw(), kept, "{at:?}");
            assert_eq!(read(&board), available, "{at:?}");
        }
    }

    #[test]
    fn ordered_servers_healthy_first() {
        let config = test_config();
        let mut tracker = HealthTracker::new(3, config);

        // Server 1 is degraded.
        for _ in 0..3 {
            tracker.record_failure(1, false);
        }

        let order = tracker.ordered_servers();
        // Servers 0 and 2 are healthy, server 1 is degraded — healthy come first.
        assert_eq!(order, vec![0, 2, 1]);
    }

    #[test]
    fn ordered_servers_excludes_disabled() {
        let config = test_config();
        let mut tracker = HealthTracker::new(3, config);

        // Disable server 1 via auth failure.
        tracker.record_failure(1, true);

        let order = tracker.ordered_servers();
        // Server 1 should be excluded entirely.
        assert_eq!(order, vec![0, 2]);
        assert!(!tracker.is_available(1));
    }

    #[test]
    fn cooldown_excludes_server_until_expiry() {
        let mut health = ServerHealth::new(test_config());
        health.record_cooldown(CooldownReason::Transport);

        assert!(matches!(
            health.state(),
            ServerState::CoolingDown {
                reason: CooldownReason::Transport,
                ..
            }
        ));
        assert!(!health.is_available());

        lapse(&mut health);
        health.check_reenable();

        assert_eq!(*health.state(), ServerState::Healthy);
        assert!(health.is_available());
        assert_eq!(health.consecutive_failures, 1);
    }

    #[test]
    fn cooldown_from_degraded_restores_degraded_state() {
        let mut health = ServerHealth::new(test_config());
        for _ in 0..3 {
            health.record_failure(false);
        }
        assert!(matches!(
            health.state(),
            ServerState::Degraded {
                consecutive_failures: 3
            }
        ));

        health.record_cooldown(CooldownReason::Capacity);
        assert!(!health.is_available());

        lapse(&mut health);
        health.check_reenable();

        assert!(matches!(
            health.state(),
            ServerState::Degraded {
                consecutive_failures: 3
            }
        ));
        assert_eq!(health.consecutive_failures, 3);
    }

    #[test]
    fn repeated_transport_cooldowns_eventually_disable_server() {
        let mut health = ServerHealth::new(test_config());

        for expected_failures in 1..test_config().disable_threshold {
            health.record_cooldown(CooldownReason::Transport);
            assert!(matches!(
                health.state(),
                ServerState::CoolingDown {
                    reason: CooldownReason::Transport,
                    ..
                }
            ));
            assert_eq!(health.consecutive_failures, expected_failures);

            lapse(&mut health);
            health.check_reenable();
        }

        assert!(matches!(
            health.state(),
            ServerState::Degraded {
                consecutive_failures: 4
            }
        ));

        health.record_cooldown(CooldownReason::Transport);
        assert!(matches!(
            health.state(),
            ServerState::Disabled {
                reason: DisableReason::ConsecutiveFailures,
                ..
            }
        ));
        assert!(!health.is_available());
        assert_eq!(health.consecutive_failures, test_config().disable_threshold);
    }

    #[test]
    fn latency_cold_start_returns_default() {
        let health = ServerHealth::new(test_config());
        // No samples recorded — should return the 50ms cold start default.
        assert!((health.latency_ms() - 50.0).abs() < f64::EPSILON);
    }

    #[test]
    fn latency_first_sample_seeds_ewma() {
        let mut health = ServerHealth::new(test_config());
        health.record_latency(Duration::from_millis(100));
        // First sample seeds directly: 100ms.
        assert!((health.latency_ms() - 100.0).abs() < 0.01);
    }

    #[test]
    fn latency_ewma_converges() {
        let mut health = ServerHealth::new(test_config());

        // Seed with 100ms.
        health.record_latency(Duration::from_millis(100));
        assert!((health.latency_ms() - 100.0).abs() < 0.01);

        // Feed 10 samples of 200ms — EWMA should converge toward 200ms.
        for _ in 0..10 {
            health.record_latency(Duration::from_millis(200));
        }

        // After 10 samples with alpha=0.2: should be very close to 200ms.
        // Exact: 100 * 0.8^10 + 200 * (1 - 0.8^10) = 100*0.107 + 200*0.893 ≈ 189.3
        let latency = health.latency_ms();
        assert!(
            latency > 180.0 && latency < 200.0,
            "expected EWMA to converge near 200ms, got {latency}ms"
        );
    }

    #[test]
    fn latency_ewma_update_formula() {
        let mut health = ServerHealth::new(test_config());

        // Seed: 100ms
        health.record_latency(Duration::from_millis(100));

        // Second sample: 200ms
        // EWMA = 0.2 * 200 + 0.8 * 100 = 40 + 80 = 120ms
        health.record_latency(Duration::from_millis(200));
        assert!((health.latency_ms() - 120.0).abs() < 0.01);

        // Third sample: 200ms
        // EWMA = 0.2 * 200 + 0.8 * 120 = 40 + 96 = 136ms
        health.record_latency(Duration::from_millis(200));
        assert!((health.latency_ms() - 136.0).abs() < 0.01);
    }

    // A server nothing has been timed on has no measured latency, whatever
    // start value ranking uses for it.
    #[test]
    fn measured_latency_is_absent_until_a_request_is_timed() {
        let mut tracker = HealthTracker::new(2, test_config());
        assert_eq!(tracker.measured_latency_ms(0), None);
        assert!((tracker.latency_ms(0) - 50.0).abs() < f64::EPSILON);
        tracker.record_latency(0, Duration::from_millis(80));
        assert!((tracker.measured_latency_ms(0).unwrap() - 80.0).abs() < 0.01);
        assert_eq!(tracker.measured_latency_ms(1), None);
    }

    #[test]
    fn tracker_record_latency() {
        let config = test_config();
        let mut tracker = HealthTracker::new(2, config);

        // Cold start for both servers.
        assert!((tracker.latency_ms(0) - 50.0).abs() < f64::EPSILON);
        assert!((tracker.latency_ms(1) - 50.0).abs() < f64::EPSILON);

        // Record latency for server 0 only.
        tracker.record_latency(0, Duration::from_millis(80));
        assert!((tracker.latency_ms(0) - 80.0).abs() < 0.01);
        // Server 1 should still be at cold start.
        assert!((tracker.latency_ms(1) - 50.0).abs() < f64::EPSILON);
    }

    #[test]
    fn circuit_breaker_disables_after_consecutive_failures() {
        let config = test_config(); // disable_threshold = 5
        let mut tracker = HealthTracker::new(1, config);

        // Record 5 consecutive transient failures.
        for _ in 0..5 {
            tracker.record_failure(0, false);
        }

        // Server should be disabled.
        assert!(!tracker.is_available(0));
        assert!(matches!(
            tracker.server(0).state(),
            ServerState::Disabled {
                reason: DisableReason::ConsecutiveFailures,
                ..
            }
        ));
    }

    #[test]
    fn circuit_breaker_ten_failures_disables_with_default_config() {
        // Use default config (disable_threshold = 10).
        let config = HealthConfig::default();
        let mut tracker = HealthTracker::new(1, config);

        // 10 consecutive failures should disable the server.
        for i in 0..10 {
            tracker.record_failure(0, false);
            if i < 9 {
                // Should still be available (healthy or degraded).
                assert!(
                    tracker.server(0).is_available(),
                    "server should be available after {} failures",
                    i + 1
                );
            }
        }

        assert!(!tracker.server(0).is_available());
    }
}
