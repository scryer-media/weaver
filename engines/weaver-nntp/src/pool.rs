// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;
use std::sync::Mutex as SyncMutex;
use std::sync::MutexGuard as SyncMutexGuard;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant as TokioInstant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, trace, warn};

use crate::address_plan::AddressPlanSnapshot;
use crate::connection::ServerConfig;
use crate::error::{NntpError, Result};
use crate::health::{HealthConfig, HealthTracker, ServerState};
use crate::transfer::{ServerTransferControl, StableServerId};

mod route_state;

pub(crate) use route_state::RouteState;
pub use route_state::{RouteRole, RouteStatus};
use route_state::{ServerRoutes, upload_dialer};

// Identifies a specific server in the configuration.
#[derive(Debug, Clone, Copy, Hash, Eq, PartialEq)]
pub struct ServerId(pub usize);

// Whether BODY work can use any server without constructing a ranked order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyServerAvailability {
    // At least one server is usable, even if all of its permits are busy.
    Eligible,
    // No server is usable now, but one has a timed health recovery.
    WaitingUntil(Duration),
    // No admissible server has a timed recovery.
    Blocked,
}

// Multi-server NNTP connection pool.
pub struct NntpPool {
    route_probes_started: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    probe_waits: Vec<tokio::sync::watch::Sender<(u64, Option<tokio::time::Instant>)>>,
    // How many times each server's posting-route probe loop has parked.
    #[cfg(test)]
    post_probe_waits: Vec<tokio::sync::watch::Sender<u64>>,
    configs: Vec<ServerConfig>,
    // Each server's routes, parallel to `configs`: its download route, on
    // the dialer in `configs`, and its posting route when it has one.
    routes: Vec<ServerRoutes>,
    stable_ids: Vec<StableServerId>,
    transfer_controls: Vec<Option<Arc<ServerTransferControl>>>,
    semaphores: Vec<Arc<Semaphore>>,
    shutdown: CancellationToken,
    max_idle_age: Duration,
    health: Arc<Mutex<HealthTracker>>,
    // The health tracker's availability, read without its lock.
    availability: Arc<crate::health::AvailabilityBoard>,
    recovery_gates: Vec<Arc<crate::recovery::RecoveryGate>>,
    // Each server's login identity, as a fingerprint, and configured
    // backfill flag, as this pool was built; see [`NntpPool::activated`].
    setups: Vec<(u64, bool)>,
    // `HealthConfig::auth_give_up_after`, for the line said at the verdict.
    login_refusal_give_up: Duration,
    // Bumped by every change to any of `recovery_gates`; see
    // [`NntpPool::server_health_changes`].
    health_changed: Arc<tokio::sync::watch::Sender<u64>>,
    // Per server, when a dial on its download route last failed on the
    // path (see [`path_failure`]). A server without a posting route of its
    // own books its posting dials here too: one route, both roles.
    last_connect_failure: Vec<Arc<Mutex<Option<Instant>>>>,
    // The same for a server's posting route, when it has one of its own.
    post_connect_failure: Vec<Option<Arc<Mutex<Option<Instant>>>>>,
    // Per server, when a dial to it last failed on the provider's answer,
    // whichever route carried it. It holds the server's every route.
    provider_connect_failure: Vec<Arc<Mutex<Option<Instant>>>>,
    reconnect_delay: Duration,
    // Priority group for each server (parallel to configs).
    groups: Vec<u32>,
    // Backfill flag for each server (parallel to configs).
    backfill: Vec<bool>,
    // The servers that are not backfill.
    fill: crate::ServerSet,
    // The servers by priority level, shared by every policy sampled.
    policy_levels: crate::provider_policy::PolicyLevels,
    // Retention window in days for each server (parallel to configs).
    retention_days: Vec<u32>,
    // Maximum connections per server (parallel to configs).
    max_connections: Vec<usize>,
    // Per server, how many posting lanes hold one of its permits now; see
    // [`NntpPool::post_lanes_held`].
    post_lanes_held: Vec<Arc<AtomicUsize>>,
    // Per-server deadline (unix epoch ms, `0` = none) before which fresh
    // connects are skipped because the provider refused the last one.
    over_limit_until: Vec<AtomicU64>,
    // Per-server state of the episode behind `over_limit_until`: how many
    // connects in a row the provider has refused, and whether one caller is
    // out probing it. Only episode transitions take this lock; the steady
    // state reads the atomic deadline alone.
    over_limit_episodes: Vec<SyncMutex<OverLimitEpisode>>,
    // The blocking-connect warning's window, per server index. A server that
    // cannot be connected to fails on every dispatch pass, so an unthrottled
    // warning would be a log flood; a silent one is what made the condition
    // invisible.
    blocking_connect_warnings: weaver_log_throttle::KeyedThrottle<usize>,
    // Cold connection admission only; established BODY lanes never touch it.
    auth_admission: Vec<AuthAdmission>,
}

struct AuthAdmission {
    // 0 = unverified, 1 = verified, >=2 = monotonic retry deadline plus 2.
    state: AtomicU64,
    cooldown: Duration,
    epoch: Instant,
}

impl AuthAdmission {
    fn elapsed_ms(&self) -> u64 {
        self.epoch
            .elapsed()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    fn check(&self) -> Result<()> {
        let mut state = self.state.load(Ordering::Acquire);
        while state >= 2 {
            if self.elapsed_ms() < state - 2 {
                return Err(NntpError::AuthenticationRejected);
            }
            match self
                .state
                .compare_exchange(state, 0, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(current) => state = current,
            }
        }
        Ok(())
    }

    // `posting` says the dial was a posting lane's: a greeting 502 it met is
    // a failed dial, not a refused login (see
    // `NntpError::is_posting_greeting_refusal`), and latches nothing.
    fn finish<T>(&self, result: &Result<T>, posting: bool) {
        match result {
            Err(error) if error.is_posting_greeting_refusal(posting) => {}
            Ok(_) => {
                let _ = self
                    .state
                    .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire);
            }
            Err(
                NntpError::AuthenticationFailed
                | NntpError::AuthenticationRejected
                | NntpError::AuthenticationRequired
                | NntpError::AccessDenied
                | NntpError::GreetingAccessDenied,
            ) => {
                self.state.store(
                    self.elapsed_ms()
                        .saturating_add(self.cooldown.as_millis().try_into().unwrap_or(u64::MAX))
                        .saturating_add(2),
                    Ordering::Release,
                );
            }
            Err(_) => {}
        }
    }

    // Asked before every dial; `probe` says the dial is
    // its server's recovery probe. A refused login latches the admission so
    // cold dials stop fanning out, and quarantines the server; the
    // quarantine's probe is then the one dial due, and it must reach the
    // server. The latch is re-armed by every sibling dial the refusal turned
    // away, so it can outlast the quarantine by the spread of their answers;
    // were it asked for the probe, the probe would be turned away without
    // dialing, the quarantine re-armed for its whole length, and the server
    // waited for twice as long. So the probe passes the latch.
    fn before_dial(&self, probe: bool) -> Result<()> {
        if probe { Ok(()) } else { self.check() }
    }

    // Told every dial's outcome, after [`Self::before_dial`]. A probe that
    // logs in ends the latch: the login is taken again. Any other dial that
    // connects is turned away still if a sibling's refusal latched the
    // admission meanwhile.
    fn after_dial<T>(&self, probe: bool, posting: bool, result: &Result<T>) -> Result<()> {
        if probe {
            match result {
                Ok(_) => self.state.store(1, Ordering::Release),
                Err(_) => self.finish(result, posting),
            }
            return Ok(());
        }
        self.finish(result, posting);
        if result.is_ok() { self.check() } else { Ok(()) }
    }
}

pub struct BlockingConnectionPermit {
    _permit: OwnedSemaphorePermit,
    pub(crate) socket_slot: crate::socket_budget::SocketSlot,
    pub(crate) health_lease: Arc<crate::recovery::ConnectionHealthLease>,
    pub(crate) max_idle_age: Duration,
}

#[cfg(any(test, feature = "test-support"))]
impl BlockingConnectionPermit {
    // Mark the permit's socket idle with `recall`, as a lane that parked
    // keeping its connection does, for tests that hold a permit in a lane's
    // place.
    pub fn mark_idle_for_test(&self, recall: Arc<dyn Fn(u64) + Send + Sync>) {
        self.socket_slot
            .idle(crate::socket_budget::SocketPhase::OwnedIdle, recall);
    }
}

#[cfg(test)]
impl BlockingConnectionPermit {
    // A permit backed by its own semaphore, for lane tests that never
    // contend for a pool slot.
    pub(crate) fn for_tests() -> Self {
        let semaphore = Arc::new(Semaphore::new(1));
        Self {
            max_idle_age: Duration::from_mins(5),
            _permit: semaphore
                .try_acquire_owned()
                .expect("a fresh semaphore always has its one permit"),
            socket_slot: crate::socket_budget::SocketBudget::new(1)
                .try_acquire()
                .unwrap(),
            health_lease: Arc::new(
                Arc::new(crate::recovery::RecoveryGate::default())
                    .admit(true)
                    .unwrap(),
            ),
        }
    }
}

// One posting lane counted against its server in
// [`NntpPool::post_lanes_held`]: the count goes up when this is made and down
// when it drops, however the lane ends, a panic included. A posting lane
// holds one beside its connection permit for as long as it holds the permit.
pub struct PostLaneHold {
    held: Arc<AtomicUsize>,
}

impl PostLaneHold {
    fn new(held: Arc<AtomicUsize>) -> Self {
        held.fetch_add(1, Ordering::AcqRel);
        Self { held }
    }

    // A hold counted nowhere, for lane tests outside any pool.
    #[cfg(test)]
    pub(crate) fn for_tests() -> Self {
        Self::new(Arc::new(AtomicUsize::new(0)))
    }
}

impl Drop for PostLaneHold {
    fn drop(&mut self) {
        self.held.fetch_sub(1, Ordering::AcqRel);
    }
}

// A server permit taken and counted as a posting lane's, with a socket
// counted on its posting route and no connection, for tests that need a
// server filled by posting. All go back on drop in a posting lane's order:
// the permit, then the socket (its close published), then the count.
#[cfg(any(test, feature = "test-support"))]
pub struct PostLaneForTest {
    _permit: OwnedSemaphorePermit,
    _socket: crate::socket_budget::SocketSlot,
    _hold: PostLaneHold,
}

// A permit and a download socket held as a download lane with work in
// flight holds them, with no connection.
#[cfg(any(test, feature = "test-support"))]
pub struct DownloadLaneForTest {
    _socket: crate::socket_budget::SocketSlot,
    _permit: OwnedSemaphorePermit,
}

// A permit and a route socket held as a route's own probe holds them while
// it dials, counted as the route's probe under way, with no connection. All
// go back on drop in the probe's order: the count, then the socket (its
// close published), then the permit.
#[cfg(any(test, feature = "test-support"))]
pub struct RouteProbeForTest {
    _under_way: route_state::ProbeUnderWay,
    _socket: crate::socket_budget::SocketSlot,
    _permit: OwnedSemaphorePermit,
}

// How long fresh connects to a server pause after the provider first answers
// a connect with "too many connections". Existing sessions keep running; only
// new sockets wait, which is what the provider is actually asking for.
//
// When the pause ends, one connect goes out as a probe. A probe the provider
// accepts ends the episode; a refused one doubles the pause, up to
// [`OVER_LIMIT_HOLDOFF_MAX`], so a provider still holding a previous
// process's sessions is asked again in half a minute rather than ten, while
// one that keeps refusing is left alone for longer each time.
pub const OVER_LIMIT_HOLDOFF_INITIAL: Duration = Duration::from_secs(30);

// Ceiling the over-limit holdoff doubles toward while every probe is refused.
pub const OVER_LIMIT_HOLDOFF_MAX: Duration = Duration::from_secs(10 * 60);

// How long a probe connect owns the right to ask the provider before another
// caller may take it over. Longer than any connect timeout, so a probe that
// is still dialling is never doubled up; short enough that a probe whose
// caller vanished does not hold the server closed for long.
pub(crate) const OVER_LIMIT_PROBE_WINDOW: Duration = Duration::from_secs(30);

// Whether a failed fresh dial is the provider declining one more socket
// rather than the server failing. Every failed dial is one or the other: a
// decline arms the over-limit holdoff, anything else is the server's health
// and is paced by the ordinary reconnect delay.
//
// A decline is only the provider's explicit too-many-connections reply. A
// dial the server accepted and then dropped (closed, reset, a failed
// handshake) is the server's health, however many other sockets are busy,
// and so is a refused, unreachable or timed-out dial.
pub(crate) fn dial_declined_over_limit(error: &NntpError) -> bool {
    matches!(
        error,
        NntpError::TooManyConnections | NntpError::ServerOverLimit { .. }
    )
}

// Whether a failed dial says its path failed rather than the provider
// answering: an I/O error, a timeout, a dropped connection, or the route's
// own legs failing it. A login refused, access denied, too many
// connections, a 4xx or 5xx greeting or an answer with no class is the
// provider answering, and is not. A route refusal that is no evidence (a
// full tunnel, a skipped leg) says nothing, and is not either.
pub(crate) fn path_failure(error: &NntpError) -> bool {
    match error {
        NntpError::Io(_)
        | NntpError::Timeout
        | NntpError::ConnectionClosed
        | NntpError::TruncatedMultilineBody
        | NntpError::ServerDisconnectedMidBody
        | NntpError::MalformedMultilineTerminator
        | NntpError::SoftTimeout { .. } => true,
        NntpError::Route(route) => route.is_evidence(),
        NntpError::Tls(_)
        | NntpError::UnexpectedResponse { .. }
        | NntpError::MalformedResponse(_)
        | NntpError::ServerRecovering
        | NntpError::SessionExpired
        | NntpError::AuthenticationRequired
        | NntpError::AuthenticationFailed
        | NntpError::AuthenticationRejected
        | NntpError::NoSuchArticle { .. }
        | NntpError::ArticleNotFound
        | NntpError::NoSuchGroup
        | NntpError::NoGroupSelected
        | NntpError::NoArticleWithNumber
        | NntpError::ServiceUnavailable
        | NntpError::CommandNotRecognized
        | NntpError::TooManyConnections
        | NntpError::AccessDenied
        | NntpError::GreetingAccessDenied
        | NntpError::ServerOverLimit { .. }
        | NntpError::TlsRequired
        | NntpError::PostingNotPermitted
        | NntpError::PostingFailed { .. }
        | NntpError::PoolExhausted
        | NntpError::PoolShutdown
        | NntpError::Stopped
        | NntpError::AcquireTimeout(_)
        | NntpError::QuotaBlocked(_)
        | NntpError::BodyNotRequestedDueToQuota { .. } => false,
    }
}

// Which dial booked a failure: a lane's, or a route probe's. They book the
// same, but for the few answers kept apart below.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DialSide {
    Lane,
    Probe,
}

// Which reconnect hold a failed dial sets: its route's, or the one the
// provider's answer puts on every route of the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HoldScope {
    Route,
    Provider,
}

// What one failed dial books, apart from an over-limit refusal, which arms
// the holdoff and books nothing here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DialFailureBooking {
    // A failure of the server's health, its kind, and whether it is a login
    // refusal.
    pub(crate) health: Option<(crate::health::FailureSource, bool)>,
    // The reconnect hold set.
    pub(crate) hold: Option<HoldScope>,
}

// The one rule for what a failed dial books, the lane's and the probe's.
//
// - A route refusal that is no evidence (a full tunnel, a skipped leg)
//   books nothing.
// - A path failure (see [`path_failure`]) holds the route it happened on.
//   It is a failure of the server's health only on the download route, or
//   on the one route of a server without a posting route of its own. A
//   route's legs failing it (a hop, an egress, a bind) is the leg's alone,
//   and the routing layer cools the leg: it holds the route, and the
//   server's health does not hear of it.
// - The provider answering (TLS, service unavailable, a login refused, an
//   answer with no class) is a failure of the server, and holds every route.
// - A login refused, an answer with no class, and a dial the pool turned
//   away (no permit, shut down) set no reconnect hold on a lane; the probe
//   holds the server after them, as it always has. Any other answer is
//   booked by the probe as the provider's, and by a lane not at all.
pub(crate) fn dial_failure_booking(
    error: &NntpError,
    own_post_route: bool,
    side: DialSide,
) -> DialFailureBooking {
    use crate::health::FailureSource::{Path, Provider};
    let none = DialFailureBooking {
        health: None,
        hold: None,
    };
    let probe = side == DialSide::Probe;
    if dial_declined_over_limit(error) {
        return none;
    }
    if let NntpError::Route(route) = error {
        if !route.is_evidence() {
            return none;
        }
        return DialFailureBooking {
            health: (!own_post_route && !route.is_path_evidence()).then_some((Path, false)),
            hold: Some(HoldScope::Route),
        };
    }
    if path_failure(error) {
        return DialFailureBooking {
            health: (!own_post_route).then_some((Path, false)),
            hold: Some(HoldScope::Route),
        };
    }
    match error {
        NntpError::Tls(_) | NntpError::ServiceUnavailable => DialFailureBooking {
            health: Some((Provider, false)),
            hold: Some(HoldScope::Provider),
        },
        error if error.is_credentials_refusal() => DialFailureBooking {
            health: Some((Provider, true)),
            hold: probe.then_some(HoldScope::Provider),
        },
        error if error.is_unclassed_setup_answer() => DialFailureBooking {
            health: Some((Provider, false)),
            hold: probe.then_some(HoldScope::Provider),
        },
        NntpError::PoolExhausted | NntpError::PoolShutdown | NntpError::AcquireTimeout(_) => {
            DialFailureBooking {
                health: None,
                hold: probe.then_some(HoldScope::Provider),
            }
        }
        _ if probe => DialFailureBooking {
            health: Some((Provider, false)),
            hold: Some(HoldScope::Provider),
        },
        _ => none,
    }
}

// The pause the `refusals`th consecutive refused connect of an episode earns,
// doubling from the plan timing's initial holdoff (production:
// [`OVER_LIMIT_HOLDOFF_INITIAL`]) up to [`OVER_LIMIT_HOLDOFF_MAX`].
pub fn over_limit_holdoff(refusals: u32) -> Duration {
    let doublings = refusals.saturating_sub(1).min(16);
    crate::plan_timing::timing()
        .over_limit_holdoff_initial
        .saturating_mul(1u32 << doublings)
        .min(OVER_LIMIT_HOLDOFF_MAX)
}

// How many of `max` connections each server gives back, by what each
// `holds` on the tunnel: in proportion to those, and never a server's last
// one. Each round shares what is left among the servers with room, in
// proportion; a round whose shares all round down gives one apiece, the
// largest holder first. At most one round per server caps it, so the work
// is bounded by the server count, not by `max`. Asks more than the floor
// lets go are cut to what it does.
pub(crate) fn spread_give_back(max: usize, holds: &[usize]) -> Vec<usize> {
    let room: Vec<usize> = holds.iter().map(|held| held.saturating_sub(1)).collect();
    let mut out = vec![0; holds.len()];
    let mut left = max.min(room.iter().sum());
    let mut open: Vec<usize> = (0..holds.len()).filter(|&i| room[i] > 0).collect();
    open.sort_by_key(|&i| std::cmp::Reverse(holds[i]));
    while left > 0 && !open.is_empty() {
        let weight: usize = open.iter().map(|&i| holds[i]).sum();
        let mut given = 0;
        for &i in &open {
            let share = (left.saturating_mul(holds[i]) / weight).min(room[i] - out[i]);
            out[i] += share;
            given += share;
        }
        if given == 0 {
            for &i in open.iter().take(left) {
                out[i] += 1;
                given += 1;
            }
        }
        left -= given;
        open.retain(|&i| out[i] < room[i]);
    }
    out
}

fn duration_to_epoch_ms(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

// What [`NntpPool::admit_fresh_connect`] let a caller do, handed back with
// the connect's outcome so the pool knows what that outcome proves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FreshConnectAdmission {
    // No over-limit episode was running when the connect was admitted. Its
    // success says nothing about a refusal that may have arrived since: a
    // socket the provider accepted before it started refusing is not proof
    // that it accepts again.
    Open,
    // The one connect allowed out after a holdoff to ask whether the
    // provider accepts new sockets again. Its outcome settles the episode —
    // unless the slot has changed hands since it was admitted, in which
    // case the later word stands. The token names this probe among those
    // the server has issued.
    Probe { token: u64 },
}

// One server's over-limit episode. `over_limit_until` is the lock-free
// mirror of whether an episode exists at all; this holds the rest.
#[derive(Debug, Default)]
struct OverLimitEpisode {
    // Consecutive refused connects; each one doubles the next holdoff.
    refusals: u32,
    // Epoch ms at which one caller was let through to probe the provider
    // after the pause ended, `0` when nobody is probing.
    probe_started: u64,
    // Which probe holds the slot: the count of probes ever admitted for
    // this server, so a late report from an earlier one is told apart.
    probe_token: u64,
}

// How often one server's blocking-lane connect failures may be warned about.
// Every dispatch pass retries, so the failures arrive as fast as the scheduler
// runs; the warning stands for all of them and carries the count.
const BLOCKING_CONNECT_WARN_INTERVAL: Duration = Duration::from_secs(60);

fn unix_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

// Configuration for creating an NNTP pool.
pub struct PoolConfig {
    pub servers: Vec<ServerPoolConfig>,
    pub max_idle_age: Duration,
    pub health_config: HealthConfig,
    pub reconnect_delay: Duration,
    pub stale_check_age: Duration,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            servers: Vec::new(),
            max_idle_age: Duration::from_mins(5),
            health_config: HealthConfig::default(),
            reconnect_delay: Duration::from_secs(1),
            stale_check_age: Duration::from_secs(30),
        }
    }
}

// Per-server pool configuration.
pub struct ServerPoolConfig {
    pub server: ServerConfig,
    // Durable database identity. Unlike [`ServerId`], this survives reorder
    // and client rebuilds.
    pub stable_id: StableServerId,
    // Shared BODY policy obtained from a long-lived registry.
    pub transfer_control: Option<Arc<ServerTransferControl>>,
    pub max_connections: usize,
    // Priority group. Lower values tried first within a tier.
    pub group: u32,
    // Backfill servers are ordered after every fill server and are only
    // reachable once all fill servers are excluded for a request.
    pub backfill: bool,
    // Days of retention this server is expected to hold (0 = unlimited).
    // Inert metadata for the pool: callers translate it into per-request
    // exclusions; carrying it here keeps it aligned with server indices.
    pub retention_days: u32,
    // The server's posting route. `None` posts through `server.dialer`, the
    // download route.
    pub post_dialer: Option<Arc<crate::route_dialer::RouteDialer>>,
    // Whether the server may be posted to. A server that may not refuses
    // every posting lane before it dials.
    pub posting_allowed: bool,
}

// What makes a pool's server the same server in the next pool: see
// [`NntpPool::server_identities`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ServerIdentity {
    pub stable_id: StableServerId,
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
}

#[cfg(any(test, feature = "test-support"))]
impl Default for ServerPoolConfig {
    fn default() -> Self {
        Self::new(ServerConfig::default())
    }
}

impl ServerPoolConfig {
    pub fn new(server: ServerConfig) -> Self {
        Self {
            server,
            stable_id: StableServerId::default(),
            transfer_control: None,
            max_connections: 1,
            group: 0,
            backfill: false,
            retention_days: 0,
            post_dialer: None,
            posting_allowed: true,
        }
    }
}

// See [`NntpPool::server_health_changes`].
pub struct ServerHealthChanges {
    receiver: tokio::sync::watch::Receiver<u64>,
    pool: std::sync::Weak<NntpPool>,
}

impl ServerHealthChanges {
    // Completes on the next change to any server's recovery. Never completes
    // once the pool is gone.
    pub async fn changed(&mut self) {
        if self.receiver.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    // Whether this watch is on `pool`, rather than on a pool it replaced.
    pub fn follows(&self, pool: &Arc<NntpPool>) -> bool {
        std::ptr::eq(self.pool.as_ptr(), Arc::as_ptr(pool))
    }
}

// A watch on the sockets that hold each server's permits: those of its
// download route, and those of its posting route when it has its own. A
// socket opening, going idle or closing there, or a post starting or
// ending a wait for a permit, completes [`Self::changed`] for the servers
// asked. A connection gives its permit back before its socket's close is
// published, so a change heard after a posting lane lets go finds that
// permit free. Kept for the pool's life, it misses nothing between waits.
pub struct PermitReturns {
    receivers: Vec<Vec<tokio::sync::watch::Receiver<u64>>>,
    pool: std::sync::Weak<NntpPool>,
}

impl PermitReturns {
    // Completes on the next change to the sockets of any server in
    // `servers` after the last time it completed. Never completes for an
    // empty set, or once the pool is gone.
    pub async fn changed(&mut self, servers: crate::ServerSet) {
        let mut waits = self
            .receivers
            .iter_mut()
            .enumerate()
            .filter(|(idx, _)| servers.contains(*idx))
            .flat_map(|(_, receivers)| receivers.iter_mut())
            .map(|receiver| Some(Box::pin(receiver.changed())))
            .collect::<Vec<_>>();
        std::future::poll_fn(move |context| {
            for wait in &mut waits {
                let Some(pending) = wait else {
                    continue;
                };
                match std::future::Future::poll(pending.as_mut(), context) {
                    std::task::Poll::Ready(Ok(())) => return std::task::Poll::Ready(()),
                    // The budget is gone with its pool: nothing more comes.
                    std::task::Poll::Ready(Err(_)) => *wait = None,
                    std::task::Poll::Pending => {}
                }
            }
            std::task::Poll::Pending
        })
        .await;
    }

    // Whether this watch is on `pool`, rather than on a pool it replaced.
    pub fn follows(&self, pool: &Arc<NntpPool>) -> bool {
        std::ptr::eq(self.pool.as_ptr(), Arc::as_ptr(pool))
    }
}

// Fill servers' verdicts of login refusal found untold; see
// [`NntpPool::login_refusal_verdicts_untold`].
#[derive(Debug)]
pub struct UntoldLoginVerdicts(Vec<(usize, crate::recovery::UntoldVerdict)>);

// A recovery probe held out on a server, for tests. Answering it lifts the
// quarantine; dropping it unanswered gives the probe back.
#[cfg(any(test, feature = "test-support"))]
pub struct RecoveryProbeForTest(crate::recovery::ConnectionHealthLease);

#[cfg(any(test, feature = "test-support"))]
impl RecoveryProbeForTest {
    pub fn answer(self) {
        assert!(self.0.0.complete_recovery());
    }
}

impl Drop for NntpPool {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

// A pool asked to hold more servers than Weaver takes. The stored server
// list is trimmed to `MAX_PROVIDERS` when it is loaded, so this is only
// reachable from a caller that skipped that, and it is answered in words,
// never by a panic.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{servers} servers are enabled and Weaver takes at most {max}")]
pub struct PoolTooLarge {
    pub servers: usize,
    pub max: usize,
}

impl NntpPool {
    // A pool for `config`, or the reason it cannot be built: more servers
    // than `MAX_PROVIDERS`. Every pool built from stored or user settings
    // is built here.
    pub fn try_new(config: PoolConfig) -> std::result::Result<Self, PoolTooLarge> {
        let servers = config.servers.len();
        let max = crate::MAX_PROVIDERS;
        if servers > max {
            return Err(PoolTooLarge { servers, max });
        }
        Ok(Self::new(config))
    }

    // Create a new multi-server connection pool. Fixtures and benches build
    // through here; settings go through [`Self::try_new`].
    pub fn new(config: PoolConfig) -> Self {
        let server_count = config.servers.len();
        // Server sets hold one bit per pool index; a pool past them could
        // only be answered by aliasing servers, so it is never built.
        assert!(
            server_count <= crate::ServerSet::CAPACITY,
            "a pool holds at most {} servers, {server_count} configured",
            crate::ServerSet::CAPACITY
        );
        let mut configs = Vec::with_capacity(server_count);
        let mut routes = Vec::with_capacity(server_count);
        let mut stable_ids = Vec::with_capacity(server_count);
        let mut transfer_controls = Vec::with_capacity(server_count);
        let mut semaphores = Vec::with_capacity(server_count);
        let mut last_connect_failure = Vec::with_capacity(server_count);
        let mut post_connect_failure = Vec::with_capacity(server_count);
        let mut provider_connect_failure = Vec::with_capacity(server_count);
        let mut groups = Vec::with_capacity(server_count);
        let mut backfill = Vec::with_capacity(server_count);
        let mut retention_days = Vec::with_capacity(server_count);
        let mut max_connections = Vec::with_capacity(server_count);
        let mut over_limit_until = Vec::with_capacity(server_count);
        let mut over_limit_episodes = Vec::with_capacity(server_count);
        let shutdown = CancellationToken::new();

        // A config where every server is backfill has no fill tier to
        // exhaust; treat it as an all-fill config so downloads can proceed.
        let all_backfill = server_count > 0 && config.servers.iter().all(|spc| spc.backfill);
        if all_backfill {
            warn!("every configured server is marked backfill; treating all servers as fill");
        }

        for spc in &config.servers {
            let budget = spc.transfer_control.as_ref().map_or_else(
                || crate::socket_budget::SocketBudget::new(spc.max_connections),
                |control| Arc::clone(&control.socket_budget),
            );
            let download = RouteState::new(
                Arc::clone(&spc.server.dialer),
                budget,
                spc.max_connections,
                &shutdown,
            );
            // A posting route keeps sockets of its own, under the server's
            // one connection cap, and its connections upload. Its budget
            // lives with the transfer control, as the download route's does.
            let post = spc.post_dialer.as_ref().map(|post| {
                RouteState::new(
                    upload_dialer(post),
                    spc.transfer_control.as_ref().map_or_else(
                        || crate::socket_budget::SocketBudget::new(spc.max_connections),
                        |control| Arc::clone(&control.post_socket_budget),
                    ),
                    spc.max_connections,
                    &shutdown,
                )
            });
            post_connect_failure.push(post.as_ref().map(|_| Arc::new(Mutex::new(None))));
            routes.push(ServerRoutes::new(download, post, spc.posting_allowed));
            if let Some(control) = &spc.transfer_control {
                assert_eq!(
                    spc.stable_id,
                    control.stable_server_id(),
                    "ServerPoolConfig stable_id must match its transfer control"
                );
            }
            stable_ids.push(spc.stable_id);
            transfer_controls.push(spc.transfer_control.clone());
            groups.push(spc.group);
            backfill.push(spc.backfill && !all_backfill);
            retention_days.push(spc.retention_days);
            max_connections.push(spc.max_connections);
            over_limit_until.push(AtomicU64::new(0));
            over_limit_episodes.push(SyncMutex::new(OverLimitEpisode::default()));
            semaphores.push(Arc::new(Semaphore::new(spc.max_connections)));
            configs.push(spc.server.clone());
            last_connect_failure.push(Arc::new(Mutex::new(None)));
            provider_connect_failure.push(Arc::new(Mutex::new(None)));
        }

        let auth_cooldown = config.health_config.auth_disable_duration;
        let login_refusal_give_up = config.health_config.auth_give_up_after;
        let mut health =
            HealthTracker::new_with_backfill(server_count, config.health_config, backfill.clone());
        for (idx, control) in transfer_controls.iter().enumerate() {
            if let Some(control) = control {
                health.set_recovery_gate(idx, Arc::clone(&control.recovery));
            }
        }
        // Each server as this pool was built: its login identity, as a
        // fingerprint, and its configured role.
        let setups: Vec<(u64, bool)> = config
            .servers
            .iter()
            .map(|spc| {
                (
                    crate::transfer::ServerTransferControl::login_fingerprint(
                        &spc.server.host,
                        spc.server.port,
                        spc.server.username.as_deref(),
                        spc.server.password.as_deref(),
                    ),
                    spc.backfill,
                )
            })
            .collect();
        let recovery_gates: Vec<_> = (0..server_count)
            .map(|idx| Arc::clone(&health.server(idx).recovery))
            .collect();
        let health_changed = Arc::new(tokio::sync::watch::channel(0).0);
        for (gate, (identity, backfill)) in recovery_gates.iter().zip(&setups) {
            gate.add_listener(Arc::downgrade(&health_changed));
            gate.built(*identity, *backfill);
        }
        let availability = health.availability();
        let health = Arc::new(Mutex::new(health));

        NntpPool {
            route_probes_started: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            probe_waits: (0..server_count)
                .map(|_| tokio::sync::watch::channel((0, None)).0)
                .collect(),
            #[cfg(test)]
            post_probe_waits: (0..server_count)
                .map(|_| tokio::sync::watch::channel(0).0)
                .collect(),
            configs,
            routes,
            stable_ids,
            transfer_controls,
            semaphores,
            shutdown,
            max_idle_age: config.max_idle_age,
            health,
            availability,
            recovery_gates,
            setups,
            login_refusal_give_up,
            health_changed,
            last_connect_failure,
            post_connect_failure,
            provider_connect_failure,
            reconnect_delay: config.reconnect_delay,
            policy_levels: crate::provider_policy::PolicyLevels::of(
                groups.iter().zip(&backfill).map(|(priority, backfill)| {
                    crate::provider_policy::ProviderGroup {
                        backfill: *backfill,
                        priority: *priority,
                    }
                }),
            ),
            groups,
            fill: (0..server_count).filter(|idx| !backfill[*idx]).collect(),
            backfill,
            retention_days,
            post_lanes_held: (0..server_count)
                .map(|_| Arc::new(AtomicUsize::new(0)))
                .collect(),
            max_connections,
            over_limit_until,
            over_limit_episodes,
            blocking_connect_warnings: weaver_log_throttle::KeyedThrottle::default(),
            auth_admission: (0..server_count)
                .map(|_| AuthAdmission {
                    state: AtomicU64::new(0),
                    cooldown: auth_cooldown,
                    epoch: Instant::now(),
                })
                .collect(),
        }
    }

    // The route server `idx` takes for `role`. Panics past the pool's
    // servers, as the other per-server vectors do.
    pub(crate) fn route(&self, idx: usize, role: RouteRole) -> &RouteState {
        self.routes[idx].get(role)
    }

    // Every server's download-route sockets, in server order.
    fn download_sockets(&self) -> impl Iterator<Item = &Arc<crate::socket_budget::SocketBudget>> {
        self.routes
            .iter()
            .map(|routes| &routes.get(RouteRole::Download).sockets)
    }

    // When a dial on server `idx`'s route for `role` last failed on the
    // path: the posting route's own stamp when it is a route of its own,
    // the download route's otherwise.
    fn path_connect_failure(&self, idx: usize, role: RouteRole) -> &Arc<Mutex<Option<Instant>>> {
        match (role, &self.post_connect_failure[idx]) {
            (RouteRole::Post, Some(post)) => post,
            _ => &self.last_connect_failure[idx],
        }
    }

    // Whether server `idx`'s route for `role` is a posting route of its
    // own, apart from its download route.
    pub(crate) fn own_post_route(&self, idx: usize, role: RouteRole) -> bool {
        role == RouteRole::Post
            && self
                .post_connect_failure
                .get(idx)
                .is_some_and(Option::is_some)
    }

    // What a failed dial on server `idx`'s route for `role` books: see
    // [`dial_failure_booking`].
    pub(crate) fn dial_failure_booking(
        &self,
        idx: usize,
        role: RouteRole,
        error: &NntpError,
        side: DialSide,
    ) -> DialFailureBooking {
        // A posting dial's greeting 502 is a failed dial, never a refused
        // login: a lane's books nothing here (the job's own backoff paces
        // the next), and a probe's books the provider's failure as any
        // failed probe does.
        if error.is_posting_greeting_refusal(role == RouteRole::Post) {
            return match side {
                DialSide::Probe => DialFailureBooking {
                    health: Some((crate::health::FailureSource::Provider, false)),
                    hold: Some(HoldScope::Provider),
                },
                DialSide::Lane => DialFailureBooking {
                    health: None,
                    hold: None,
                },
            };
        }
        dial_failure_booking(error, self.own_post_route(idx, role), side)
    }

    // The reconnect stamp a hold of `scope` on server `idx`'s route for
    // `role` sets: the route's own, or the provider's, which holds every
    // route. A server with one route has the same holds either way.
    fn connect_failure_stamp(
        &self,
        idx: usize,
        role: RouteRole,
        scope: HoldScope,
    ) -> &Arc<Mutex<Option<Instant>>> {
        match scope {
            HoldScope::Route => self.path_connect_failure(idx, role),
            HoldScope::Provider => &self.provider_connect_failure[idx],
        }
    }

    async fn stamp_connect_failure(&self, idx: usize, role: RouteRole, scope: HoldScope) {
        *self.connect_failure_stamp(idx, role, scope).lock().await = Some(Instant::now());
    }

    // A dial on server `idx`'s route for `role` connected: that route's
    // hold, and the provider's, end.
    async fn clear_connect_failures(&self, idx: usize, role: RouteRole) {
        self.clear_connect_failure(&mut *self.path_connect_failure(idx, role).lock().await);
        self.clear_connect_failure(&mut *self.provider_connect_failure[idx].lock().await);
    }

    // Join the line of lanes waiting for room on server `server`'s route
    // for `role`, after its dial was refused for room with `error`. `first`
    // when the lane was let go from the line and refused again. `None` when
    // the refusal names nothing that rings as the route frees, or the pool
    // is going: the lane takes the refusal.
    pub fn join_route_line(
        &self,
        server: ServerId,
        role: RouteRole,
        error: &NntpError,
        first: bool,
    ) -> Option<crate::route_line::RouteTurn> {
        let slots = error.route_room_slots()?;
        self.routes.get(server.0)?.get(role).line.join(slots, first)
    }

    // Whether server `server`'s route for `role` has no leg up: every leg it
    // reports is given no connection while it cools. A dialer that reports
    // no leg targets (a direct path) is never down here.
    pub fn route_down(&self, server: ServerId, role: RouteRole) -> bool {
        self.routes
            .get(server.0)
            .and_then(|routes| routes.get(role).dialer.inner.leg_targets())
            .is_some_and(|targets| targets.borrow().iter().all(|&target| target == 0))
    }

    // Server `server`'s route for `role` as a lane waiting on it sees it: up,
    // down while no leg takes a connection, or probing while the route's own
    // probe holds every connection its legs take. Up for a server the pool
    // does not know. One read of the leg targets and one atomic load.
    pub fn route_status(&self, server: ServerId, role: RouteRole) -> RouteStatus {
        self.routes
            .get(server.0)
            .map_or(RouteStatus::Up, |routes| routes.get(role).status())
    }

    // Whether a connection permit of `server` is held now by work other
    // than the posting lanes (open or dialling) and the probes of its
    // posting route: a download lane, a download probe, or a check of the
    // server. Posting runs one job at a time, so the posting lanes are the
    // posting job's own. A few atomic loads; false for a server the pool
    // does not know.
    pub fn permit_held_by_other_work(&self, server: ServerId) -> bool {
        let idx = server.0;
        let (Some(semaphore), Some(&configured), Some(post_lanes)) = (
            self.semaphores.get(idx),
            self.max_connections.get(idx),
            self.post_lanes_held.get(idx),
        ) else {
            return false;
        };
        let held = configured.saturating_sub(semaphore.available_permits());
        let own = post_lanes.load(Ordering::Acquire).saturating_add(
            self.routes
                .get(idx)
                .map_or(0, |routes| routes.get(RouteRole::Post).probes_under_way()),
        );
        held > own
    }

    // Hold one of `server`'s permits and a socket of its download route, as
    // a download lane with work in flight does, with no connection. None
    // while every permit, or every socket of the route, is held.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold_download_lane_for_test(&self, server: ServerId) -> Option<DownloadLaneForTest> {
        let permit = Arc::clone(self.semaphores.get(server.0)?)
            .try_acquire_owned()
            .ok()?;
        let socket = self
            .route(server.0, RouteRole::Download)
            .sockets
            .try_acquire()?;
        socket.active();
        Some(DownloadLaneForTest {
            _socket: socket,
            _permit: permit,
        })
    }

    // Hold one of `server`'s permits and a socket of its route for `role`,
    // counted as that route's probe under way, as the route's own probe task
    // does while it dials, with no connection. None while every permit, or
    // every socket of the route, is held.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold_route_probe_for_test(
        &self,
        server: ServerId,
        role: RouteRole,
    ) -> Option<RouteProbeForTest> {
        let permit = Arc::clone(self.semaphores.get(server.0)?)
            .try_acquire_owned()
            .ok()?;
        let route = self.route(server.0, role);
        // The probe runs once the budget has followed the legs; bring it up
        // to date rather than wait on the task that does.
        if let Some(targets) = route.dialer.inner.leg_targets() {
            route.sockets.configure_legs(&targets.borrow());
        }
        let socket = route.sockets.try_acquire()?;
        Some(RouteProbeForTest {
            _under_way: route.probe_under_way(),
            _socket: socket,
            _permit: permit,
        })
    }

    // Block until any of `servers`' routes for `role` is up again (see
    // [`Self::route_status`]: a leg takes connections, and not only for the
    // route's own probe), or until `stop` resolves: true when one came up.
    // False at once when none of the routes reports legs, as nothing would
    // ring. A route is read again each time its legs or its sockets change,
    // so the end of a probe is heard with the socket it gives back.
    pub fn wait_route_up<T>(
        &self,
        servers: &[ServerId],
        role: RouteRole,
        stop: impl std::future::Future<Output = T>,
    ) -> bool {
        let mut runtime = None;
        let mut watches = Vec::new();
        for server in servers {
            let Some(route) = self.routes.get(server.0).map(|routes| routes.get(role)) else {
                continue;
            };
            if let Some(targets) = route.dialer.inner.leg_targets() {
                runtime.get_or_insert_with(|| route.dialer.runtime.clone());
                watches.push((route, targets, route.sockets.subscribe()));
            }
        }
        let Some(runtime) = runtime else {
            return false;
        };
        let mut up = watches
            .into_iter()
            .map(|(route, mut targets, mut sockets)| {
                Box::pin(async move {
                    loop {
                        // Seen before the route is read, so a change after
                        // the read rings the wait.
                        targets.borrow_and_update();
                        sockets.borrow_and_update();
                        if route.status() == RouteStatus::Up {
                            return;
                        }
                        let changed = tokio::select! {
                            changed = targets.changed() => changed.is_ok(),
                            changed = sockets.changed() => changed.is_ok(),
                        };
                        // A route whose sender is gone never comes up here.
                        if !changed {
                            std::future::pending::<()>().await;
                        }
                    }
                })
            })
            .collect::<Vec<_>>();
        let any_up = std::future::poll_fn(move |context| {
            match up
                .iter_mut()
                .any(|route| std::future::Future::poll(route.as_mut(), context).is_ready())
            {
                true => std::task::Poll::Ready(()),
                false => std::task::Poll::Pending,
            }
        });
        let came_up = runtime.block_on(async {
            tokio::select! {
                biased;
                _ = stop => false,
                _ = any_up => true,
            }
        });
        // The routes' socket budgets follow their legs on a task of their
        // own; bring them up to date now, so the dial that follows finds the
        // leg's room rather than a budget the task has yet to widen.
        if came_up {
            for server in servers {
                if let Some(route) = self.routes.get(server.0).map(|routes| routes.get(role))
                    && let Some(targets) = route.dialer.inner.leg_targets()
                {
                    route.sockets.configure_legs(&targets.borrow());
                }
            }
        }
        came_up
    }

    // How many lanes wait for room on server `server`'s route for `role`,
    // as it changes.
    #[cfg(any(test, feature = "test-support"))]
    pub fn route_line_waiting(
        &self,
        server: ServerId,
        role: RouteRole,
    ) -> tokio::sync::watch::Receiver<usize> {
        self.route(server.0, role).line_waiting()
    }

    // How a new connection to this server picks its address: each route
    // with legs, the posting route included when it is a route of its own,
    // is probed as its legs come back.
    pub(crate) fn start_route_probes(self: &Arc<Self>) {
        if self.route_probes_started.swap(true, Ordering::AcqRel) {
            return;
        }
        for (idx, routes) in self.routes.iter().enumerate() {
            for (role, route) in routes.distinct() {
                self.start_route_probe(idx, role, route);
            }
        }
    }

    fn start_route_probe(self: &Arc<Self>, idx: usize, role: RouteRole, route: &RouteState) {
        {
            let dialer = &route.dialer;
            let Some(mut targets) = dialer.inner.leg_targets() else {
                return;
            };
            let weak = Arc::downgrade(self);
            let stopped = self.shutdown.clone();
            let semaphore = self.semaphores[idx].clone();
            let mut sockets = route.sockets.subscribe();
            let mut recovery = self.recovery_gates[idx].subscribe();
            dialer.runtime.spawn(async move {
                // A leg that needs a probe changes the route's leg targets
                // when its cooldown lapses, so the loop wakes on that change
                // rather than on a clock. It probes at most once per change;
                // only a probe held back by this server's own gates (auth
                // admission, over-limit, health, permits, socket budget)
                // wakes on the gate's release or its actual retry deadline.
                let mut retry_at: Option<tokio::time::Instant> = None;
                let mut wait_permit = false;
                let mut wait_sockets = false;
                let mut wait_recovery = false;
                // A probe refused by a full route waits for what rings as it
                // gets room, heard before the route is asked again. Each slot
                // is kept with what hears it.
                let mut room_waits: Vec<(
                    Arc<tokio::sync::Notify>,
                    std::pin::Pin<Box<tokio::sync::futures::OwnedNotified>>,
                )> = Vec::new();
                let armed = |slot: &Arc<tokio::sync::Notify>| {
                    let mut notified = Box::pin(Arc::clone(slot).notified_owned());
                    notified.as_mut().enable();
                    notified
                };
                let mut room_now = false;
                let mut first = true;
                loop {
                    if !first && !room_now {
                        #[cfg(test)]
                        if let Some(pool) = weak.upgrade() {
                            match role {
                                RouteRole::Download => pool.probe_waits[idx].send_modify(|state| {
                                    state.0 += 1;
                                    state.1 = retry_at;
                                }),
                                RouteRole::Post => pool.post_probe_waits[idx].send_modify(|waits| *waits += 1),
                            }
                        }
                        tokio::select! {
                            _ = stopped.cancelled() => break,
                            result = targets.changed() => if result.is_err() { break; },
                            result = sockets.changed(), if wait_sockets => if result.is_err() { break; },
                            result = recovery.changed(), if wait_recovery => if result.is_err() { break; },
                            result = semaphore.clone().acquire_owned(), if wait_permit => {
                                if result.is_err() { break; }
                            },
                            () = std::future::poll_fn(|cx| {
                                if room_waits.iter_mut().any(|(_, slot)| slot.as_mut().poll(cx).is_ready()) {
                                    std::task::Poll::Ready(())
                                } else {
                                    std::task::Poll::Pending
                                }
                            }), if !room_waits.is_empty() => {},
                            () = async {
                                match retry_at {
                                    Some(at) => tokio::time::sleep_until(at).await,
                                    None => std::future::pending().await,
                                }
                            } => {},
                        }
                    }
                    first = false;
                    // A dial made on the route's word that it had room keeps
                    // hearing the slots heard before it, so a socket freed
                    // after its refusal is not missed; a pass that waited
                    // starts hearing afresh.
                    if !std::mem::take(&mut room_now) {
                        room_waits.clear();
                    }
                    retry_at = None;
                    wait_permit = false;
                    wait_sockets = false;
                    wait_recovery = false;
                    sockets.borrow_and_update();
                    recovery.borrow_and_update();
                    let Some(pool) = weak.upgrade() else {
                        break;
                    };
                    let route = &pool.route(idx, role).dialer;
                    if !route.inner.needs_probe() {
                        continue;
                    }
                    if pool.auth_admission[idx].check().is_err() {
                        let auth = &pool.auth_admission[idx];
                        let remaining = auth.state.load(Ordering::Acquire).saturating_sub(2).saturating_sub(auth.elapsed_ms());
                        retry_at = Some(tokio::time::Instant::now() + Duration::from_millis(remaining));
                        continue;
                    }
                    if let Some(until) = pool.over_limit_until_epoch_ms(ServerId(idx)) {
                        retry_at = Some(tokio::time::Instant::now() + Duration::from_millis(until.saturating_sub(unix_epoch_ms())));
                        continue;
                    }
                    {
                        let mut health = pool.health.lock().await;
                        // A posting route of its own is held by a state the
                        // provider's answers produced, not by one the
                        // download route's path failures did.
                        if !health.is_available(idx)
                            && (!pool.own_post_route(idx, role)
                                || health.server(idx).provider_failed())
                        {
                            if let crate::health::ServerState::CoolingDown { until, .. } | crate::health::ServerState::Disabled { until, .. } = health.server(idx).state() {
                                retry_at = Some(tokio::time::Instant::from_std(*until));
                            }
                            wait_recovery = true;
                            continue;
                        }
                    }
                    let Ok(permit) = pool.semaphores[idx].clone().try_acquire_owned() else {
                        wait_permit = true;
                        continue;
                    };
                    let Some(slot) = pool.route(idx, role).sockets.try_acquire() else {
                        pool.route(idx, role).sockets.recall_idle();
                        wait_sockets = true;
                        continue;
                    };
                    let Some(health_lease) = pool.admit_connection(idx, role, false) else {
                        wait_recovery = true;
                        continue;
                    };
                    // Counted as under way while it holds its permit and
                    // socket, and uncounted before it gives the socket back,
                    // so a lane woken by that return reads the route without
                    // it. Nothing waits on the count rising.
                    let under_way = pool.route(idx, role).probe_under_way();
                    let dial_pool = Arc::clone(&pool);
                    let started = std::time::Instant::now();
                    let dial = tokio::task::spawn_blocking(move || dial_pool.dial_route_probe(idx, role));
                    let result = tokio::select! {
                        _ = stopped.cancelled() => break,
                        joined = dial => joined.unwrap_or(Err(NntpError::PoolShutdown)),
                    };
                    if let Some(slots) = result.as_ref().err().and_then(NntpError::route_room_slots)
                        && !slots.is_empty()
                    {
                        // A slot already heard that rang since is a socket
                        // freed: the route is dialled again, and the slot is
                        // heard afresh.
                        let mut rang = false;
                        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                        for (slot, notified) in &mut room_waits {
                            if notified.as_mut().poll(&mut cx).is_ready() {
                                rang = true;
                                *notified = armed(slot);
                            }
                        }
                        // A slot not heard before may have rung before it
                        // was: if the route has room, it is dialled again.
                        // A refusal on slots already heard is not, so a route
                        // that says it has room and refuses does not spin.
                        let mut unheard = false;
                        for slot in slots {
                            if room_waits.iter().any(|(seen, _)| Arc::ptr_eq(seen, &slot)) {
                                continue;
                            }
                            let notified = armed(&slot);
                            room_waits.push((slot, notified));
                            unheard = true;
                        }
                        room_now = rang || (unheard && pool.route(idx, role).dialer.room().is_ok());
                    }
                    if let Err(error) = &result {
                        pool.warn_route_probe_failed(ServerId(idx), role, error, started.elapsed());
                        let booking = pool.dial_failure_booking(idx, role, error, DialSide::Probe);
                        if let Some((source, auth)) = booking.health {
                            pool.health.lock().await.record_connection_outcome(idx, &health_lease.0, false, auth, source);
                            pool.retire_quarantined_idle(idx);
                        }
                        if let Some(scope) = booking.hold {
                            pool.stamp_connect_failure(idx, role, scope).await;
                        }
                    }
                    if let Ok(connection) = result {
                        pool.clear_connect_failures(idx, role).await;
                        // The dial itself heals the leg it ran over. The
                        // session is closed at once, with its slot and permit:
                        // a download lane dials its own connection.
                        slot.set_path(connection.route_path.as_ref());
                        slot.observe_outcome(connection.route_outcome.as_ref());
                        slot.active();
                        drop(connection);
                    }
                    drop(under_way);
                    drop(slot);
                    drop(health_lease);
                    drop(permit);
                }
            });
        }
    }

    // The address plan of this server's direct leg as it stands: none for
    // a server reached only through proxies.
    pub fn address_plan_snapshot(&self, server: ServerId) -> Option<AddressPlanSnapshot> {
        self.routes
            .get(server.0)?
            .get(RouteRole::Download)
            .address_plan_snapshot()
    }

    // The address plan of the direct leg of this server's posting route, as
    // it stands: the download route's when the server has no posting route.
    pub fn post_address_plan_snapshot(&self, server: ServerId) -> Option<AddressPlanSnapshot> {
        self.routes
            .get(server.0)?
            .get(RouteRole::Post)
            .address_plan_snapshot()
    }

    // Whether a normal (in-cap) lease could be taken right now without
    // waiting on the server's connection semaphore.
    pub fn has_available_permit(&self, server: ServerId) -> bool {
        let idx = server.0;
        idx < self.semaphores.len()
            && self.route_available(idx)
            && self.semaphores[idx].available_permits() > 0
    }

    // How many posting lanes hold one of `server`'s permits now, dialling
    // or open. One atomic read: no lock, and no socket is looked at. 0 for
    // a server the pool does not have.
    pub fn post_lanes_held(&self, server: ServerId) -> usize {
        self.post_lanes_held
            .get(server.0)
            .map_or(0, |held| held.load(Ordering::Acquire))
    }

    // Count a posting lane against `server` until the hold drops.
    pub(crate) fn hold_post_lane(&self, server: ServerId) -> PostLaneHold {
        PostLaneHold::new(Arc::clone(&self.post_lanes_held[server.0]))
    }

    // Take one of `server`'s permits as a posting lane would, counted in
    // [`Self::post_lanes_held`] and with an open socket on the posting
    // route, with no connection. None while every permit, or every socket
    // of the route, is held.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold_post_lane_for_test(&self, server: ServerId) -> Option<PostLaneForTest> {
        let permit = Arc::clone(self.semaphores.get(server.0)?)
            .try_acquire_owned()
            .ok()?;
        let socket = self
            .route(server.0, RouteRole::Post)
            .sockets
            .try_acquire()?;
        socket.active();
        Some(PostLaneForTest {
            _permit: permit,
            _socket: socket,
            _hold: self.hold_post_lane(server),
        })
    }

    // A posting lane found every one of `server`'s permits held: ask one
    // idle download lane holding a permit to close, through the recall its
    // owner registered on the download route's sockets when it went idle.
    // Its permit comes back when the owner drops it. A lane with work in
    // flight has no recall and is never asked. True when one was asked.
    pub fn recall_idle_download_lane(&self, server: ServerId) -> bool {
        let idx = server.0;
        idx < self.semaphores.len()
            && self.semaphores[idx].available_permits() == 0
            && self.route(idx, RouteRole::Download).sockets.recall_idle()
    }

    // Whether a post waits for one of `server`'s permits that no idle
    // download lane has been recalled for yet. A download lane that runs out
    // of work on that server parks at once then, so its recall serves the
    // post instead of an idle hold keeping the permit.
    pub fn post_waits_for_permit(&self, server: ServerId) -> bool {
        self.unserved_post_waits(server) > 0
    }

    // How many posts wait for one of `server`'s permits that no idle
    // download lane has been recalled for yet. One atomic load.
    pub fn unserved_post_waits(&self, server: ServerId) -> usize {
        if server.0 >= self.semaphores.len() {
            return 0;
        }
        self.route(server.0, RouteRole::Download)
            .sockets
            .post_waits_unserved()
    }

    // How many posts wait for one of `server`'s permits, whether or not an
    // idle download lane has been recalled for them. One atomic load.
    pub fn post_waiters(&self, server: ServerId) -> usize {
        if server.0 >= self.semaphores.len() {
            return 0;
        }
        self.route(server.0, RouteRole::Download)
            .sockets
            .post_waiters()
    }

    // Block until a permit of one of `servers` is back in the pool, or
    // `stop` is ready. The permit is taken as it comes back and let go at
    // once, so the caller's next lease finds it: the wait ends on the return
    // itself, with nothing polled. While it waits, the post is counted on
    // each server's download sockets, so an idle download lane is recalled
    // for it, whether it went idle before the wait began or goes idle during
    // it; a lane with work in flight is waited for. False when `stop` came
    // first, or there is no such server.
    pub fn wait_permit_returned<T>(
        &self,
        servers: &[ServerId],
        stop: impl std::future::Future<Output = T>,
    ) -> bool {
        let known: Vec<usize> = servers
            .iter()
            .map(|server| server.0)
            .filter(|&idx| idx < self.semaphores.len())
            .collect();
        let Some(&first) = known.first() else {
            return false;
        };
        // A permit already free ends the wait; no idle lane is asked for it.
        if known
            .iter()
            .any(|&idx| self.semaphores[idx].available_permits() > 0)
        {
            return true;
        }
        let runtime = self.route(first, RouteRole::Post).dialer.runtime.clone();
        let _waiting = known
            .iter()
            .map(|&idx| {
                self.route(idx, RouteRole::Download)
                    .sockets
                    .wait_for_permit()
            })
            .collect::<Vec<_>>();
        let mut returned = known
            .into_iter()
            .map(|idx| Box::pin(Arc::clone(&self.semaphores[idx]).acquire_owned()))
            .collect::<Vec<_>>();
        let any_returned = std::future::poll_fn(move |context| {
            for permit in &mut returned {
                if let std::task::Poll::Ready(permit) =
                    std::future::Future::poll(permit.as_mut(), context)
                {
                    // A closed semaphore returns nothing to wait for.
                    return std::task::Poll::Ready(permit.is_ok());
                }
            }
            std::task::Poll::Pending
        });
        runtime.block_on(async {
            tokio::select! {
                biased;
                _ = stop => false,
                returned = any_returned => returned,
            }
        })
    }

    // Whether server `idx`'s download route takes connections now.
    pub fn route_available(&self, idx: usize) -> bool {
        self.route_available_for(idx, RouteRole::Download)
    }

    // Whether server `idx`'s route for `role` takes connections now.
    pub fn route_available_for(&self, idx: usize, role: RouteRole) -> bool {
        self.routes
            .get(idx)
            .is_some_and(|routes| routes.get(role).available())
    }

    // Whether server `idx` may be posted to.
    pub fn posting_allowed(&self, idx: usize) -> bool {
        self.routes
            .get(idx)
            .is_some_and(|routes| routes.posting_allowed())
    }

    // Close every idle download lane's socket across all servers.
    //
    // Called when a network change is suspected (e.g. I/O errors after an
    // interface switch). Sockets are closed without recording health
    // failures, since the servers themselves are fine.
    pub fn drain_all_idle(&self) {
        let mut total = 0usize;
        for budget in self.download_sockets() {
            for _ in 0..budget.snapshot().physical {
                if !budget.recall_idle() {
                    break;
                }
                total += 1;
            }
        }
        if total > 0 {
            warn!(
                count = total,
                "drained all idle connections (suspected network change)"
            );
        }
    }

    // Cover `owed` connections whose socket was dialled over a path `on`
    // accepts, less those already marked to close for it, and say how many
    // that still needed and how many were asked to close. The answer reads
    // a level, so asking again covers again whatever a dropped mark left:
    // what is needed is spread over the servers in proportion to what each
    // holds there, and each keeps its last one. Idle ones close now, and
    // for the rest busy ones close once their work ends, if anything is
    // still owed (`stands`) then. What the floor leaves uncovered is not
    // given: it comes back as connections close by themselves. As in
    // [`Self::drain_all_idle`], no health failure is recorded: they close to
    // give the tunnel they ride its bytes back, and the servers are fine.
    pub fn retire_idle_on(
        &self,
        owed: usize,
        on: impl Fn(&weaver_tunnel::pipe::DialPath) -> bool,
        stands: crate::socket_budget::GiveBackStands,
    ) -> (usize, usize) {
        let (holds, marked): (Vec<usize>, Vec<usize>) = self
            .download_sockets()
            .map(|budget| budget.give_back_holds(&on))
            .unzip();
        let needed = owed.saturating_sub(marked.iter().sum());
        let retired = spread_give_back(needed, &holds)
            .into_iter()
            .zip(self.download_sockets())
            .filter(|(ask, _)| *ask > 0)
            .map(|(ask, budget)| budget.recall_idle_on(ask, &on, &stands))
            .sum();
        (needed, retired)
    }

    // Shut down the pool and wait for active leases to drain.
    pub async fn shutdown(&self) {
        self.shutdown.cancel();
        for (_, route) in self.routes.iter().flat_map(ServerRoutes::distinct) {
            route.line.close();
        }

        // Generation replacement must not let the new client race the old
        // client's still-live BODY sockets for the same provider allowance.
        // Every lane is fenced by its configured semaphore permit.
        let deadline = TokioInstant::now() + Duration::from_secs(15);
        loop {
            let configured_leases: usize = self
                .semaphores
                .iter()
                .zip(&self.max_connections)
                .map(|(semaphore, configured)| {
                    configured.saturating_sub(semaphore.available_permits())
                })
                .sum();
            if configured_leases == 0 {
                break;
            }
            if TokioInstant::now() >= deadline {
                warn!(
                    configured_leases,
                    "timed out draining active NNTP leases during shutdown"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        debug!("NNTP pool shut down");
    }

    // The number of configured servers.
    pub fn server_count(&self) -> usize {
        self.configs.len()
    }

    // Priority group for each server (indexed by pool position).
    pub fn server_groups(&self) -> &[u32] {
        &self.groups
    }

    // Backfill flag for each server (indexed by pool position). An
    // all-backfill config is normalized to all-fill at construction.
    pub fn server_backfill_flags(&self) -> &[bool] {
        &self.backfill
    }

    // Retention window in days for each server (0 = unlimited), indexed by
    // pool position.
    pub fn server_retention_days(&self) -> &[u32] {
        &self.retention_days
    }

    // Whether any configured server is a backfill server.
    pub fn has_backfill_servers(&self) -> bool {
        self.backfill.iter().any(|backfill| *backfill)
    }

    // Total configured connections across fill (non-backfill) servers.
    pub fn fill_connection_capacity(&self) -> usize {
        self.backfill
            .iter()
            .zip(&self.max_connections)
            .filter(|(backfill, _)| !**backfill)
            .map(|(_, configured)| *configured)
            .sum()
    }

    pub fn configured_connections(&self, server: ServerId) -> Option<usize> {
        self.max_connections.get(server.0).copied()
    }

    // Deadline of this server's active over-limit holdoff, if one is running.
    pub fn over_limit_until_epoch_ms(&self, server: ServerId) -> Option<u64> {
        let deadline = self.over_limit_until.get(server.0)?.load(Ordering::Acquire);
        // Zero is the steady state; skip the clock read on the dispatch path
        // unless a holdoff was ever armed.
        if deadline == 0 {
            return None;
        }
        let now = unix_epoch_ms();
        if deadline > now {
            return Some(deadline);
        }
        // The pause is over but the episode is not: while one caller's probe
        // is out, everyone else is still held, until that probe answers.
        let probe_started = self.over_limit_episode(server.0)?.probe_started;
        let probe_until = probe_started.saturating_add(duration_to_epoch_ms(
            crate::plan_timing::timing().over_limit_probe_window,
        ));
        (probe_started != 0 && probe_until > now).then_some(probe_until)
    }

    // This server's episode state, readable through a poisoned lock: the
    // state is plain data, and refusing to connect because some thread
    // panicked elsewhere would be the worse outcome.
    fn over_limit_episode(&self, idx: usize) -> Option<SyncMutexGuard<'_, OverLimitEpisode>> {
        let slot = self.over_limit_episodes.get(idx)?;
        Some(match slot.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        })
    }

    // Consecutive refused connects in this server's current over-limit
    // episode, `0` when none is running.
    pub fn over_limit_refusals(&self, server: ServerId) -> u32 {
        self.over_limit_episode(server.0)
            .map(|episode| episode.refusals)
            .unwrap_or(0)
    }

    // Whether a fresh socket to `server` may be opened right now.
    //
    // [`FreshConnectAdmission::Open`] when no holdoff is running. During a
    // holdoff every caller gets [`NntpError::ServerOverLimit`]. Once the
    // holdoff ends, exactly one caller is let through as the
    // [`FreshConnectAdmission::Probe`] and the rest keep getting the error
    // until that probe's outcome is reported through
    // [`Self::note_fresh_connect_outcome`] (or one of the outcome methods it
    // dispatches to). A probe must report, or its slot stays taken for
    // [`OVER_LIMIT_PROBE_WINDOW`].
    pub fn admit_fresh_connect(&self, server: ServerId) -> Result<FreshConnectAdmission> {
        let idx = server.0;
        let deadline_slot = self
            .over_limit_until
            .get(idx)
            .ok_or(NntpError::PoolExhausted)?;
        // One atomic load on the steady-state path.
        if deadline_slot.load(Ordering::Acquire) == 0 {
            return Ok(FreshConnectAdmission::Open);
        }
        let now = unix_epoch_ms();
        let mut episode = self
            .over_limit_episode(idx)
            .ok_or(NntpError::PoolExhausted)?;
        // Re-read under the lock: the episode may have moved on meanwhile.
        let deadline = deadline_slot.load(Ordering::Acquire);
        if deadline == 0 {
            return Ok(FreshConnectAdmission::Open);
        }
        if deadline > now {
            return Err(NntpError::ServerOverLimit {
                until_epoch_ms: deadline,
            });
        }
        if episode.probe_started != 0 {
            let probe_until = episode.probe_started.saturating_add(duration_to_epoch_ms(
                crate::plan_timing::timing().over_limit_probe_window,
            ));
            if probe_until > now {
                return Err(NntpError::ServerOverLimit {
                    until_epoch_ms: probe_until,
                });
            }
        }
        episode.probe_started = now;
        episode.probe_token = episode.probe_token.wrapping_add(1);
        self.health_changed
            .send_modify(|revision| *revision = revision.wrapping_add(1));
        debug!(
            server = idx,
            refusals = episode.refusals,
            "holdoff ended; probing the provider with one connect"
        );
        Ok(FreshConnectAdmission::Probe {
            token: episode.probe_token,
        })
    }

    // Book the result of a connect that passed [`Self::admit_fresh_connect`].
    //
    // A refusal always counts. Anything else only means something when the
    // connect was the probe: an ordinary connect that was already dialling
    // when the provider started refusing may well succeed, and must not
    // clear the holdoff the refusal just armed.
    pub fn note_fresh_connect_outcome<T>(
        &self,
        server: ServerId,
        admission: FreshConnectAdmission,
        result: &Result<T>,
    ) {
        self.note_fresh_connect_outcome_on(server, RouteRole::Download, admission, result);
    }

    // As [`Self::note_fresh_connect_outcome`], for a connect on the route
    // `role` takes: a refusal is booked on that route's sockets.
    pub fn note_fresh_connect_outcome_on<T>(
        &self,
        server: ServerId,
        role: RouteRole,
        admission: FreshConnectAdmission,
        result: &Result<T>,
    ) {
        match result {
            Err(error) if dial_declined_over_limit(error) => {
                self.note_provider_over_limit_on(server, role);
            }
            Ok(_) => self.note_provider_admitted(server, admission),
            Err(_) => self.release_over_limit_probe(server, admission),
        }
    }

    // The provider accepted the probe: whatever over-limit episode was
    // running is over, and the next refusal starts a new one from the
    // shortest pause. Nothing happens for an [`FreshConnectAdmission::Open`]
    // connect, or for a probe whose slot has since been reset by a newer
    // refusal or taken over by a later probe. The provider's limit is one
    // per server, so every route of the server hears the holdoff end,
    // whichever route the probe dialled.
    pub fn note_provider_admitted(&self, server: ServerId, admission: FreshConnectAdmission) {
        let FreshConnectAdmission::Probe { token } = admission else {
            return;
        };
        let idx = server.0;
        let Some(deadline_slot) = self.over_limit_until.get(idx) else {
            return;
        };
        let Some(mut episode) = self.over_limit_episode(idx) else {
            return;
        };
        if episode.probe_started == 0 || episode.probe_token != token {
            return;
        }
        let refusals = episode.refusals;
        episode.refusals = 0;
        episode.probe_started = 0;
        deadline_slot.store(0, Ordering::Release);
        drop(episode);
        self.health_changed
            .send_modify(|revision| *revision = revision.wrapping_add(1));
        if let Some(routes) = self.routes.get(idx) {
            for (_, route) in routes.distinct() {
                route.over_limit_cleared();
            }
        }
        info!(
            server = idx,
            server_address = %self.server_address(server),
            refusals,
            "provider accepts new connections again; over-limit holdoff cleared"
        );
    }

    // A probe that failed for some reason other than a refusal (a timeout, a
    // TLS fault) has answered nothing about the provider's limit. Free the
    // probe slot so the next caller can ask instead of waiting out the
    // window — if it is still this probe's slot.
    pub fn release_over_limit_probe(&self, server: ServerId, admission: FreshConnectAdmission) {
        let FreshConnectAdmission::Probe { token } = admission else {
            return;
        };
        if let Some(mut episode) = self.over_limit_episode(server.0)
            && episode.probe_token == token
        {
            episode.probe_started = 0;
            drop(episode);
            self.health_changed
                .send_modify(|revision| *revision = revision.wrapping_add(1));
        }
    }

    // Whether a blocking-lane connect failure on `server` is warned about
    // now: `Some(failures held back since the last warning)`, or `None`
    // while the server's window is open.
    pub fn note_blocking_connect_warning(&self, server: ServerId) -> Option<u64> {
        self.blocking_connect_warnings
            .admit(server.0, BLOCKING_CONNECT_WARN_INTERVAL)
    }

    // A probe of server `server`'s route for `role` failed with `error`
    // after `elapsed`: warned about through the same window as a lane's
    // failed connect, so a route that stays down is told at the default
    // level, at most once per window per server. A refusal for room is not a
    // failure, and a pool going away says nothing of the route.
    pub(crate) fn warn_route_probe_failed(
        &self,
        server: ServerId,
        role: RouteRole,
        error: &NntpError,
        elapsed: Duration,
    ) {
        if error.is_route_capacity() || matches!(error, NntpError::PoolShutdown) {
            return;
        }
        let admitted = self.note_blocking_connect_warning(server);
        match role {
            RouteRole::Post => weaver_log_throttle::event_throttled!(
                admitted,
                WARN,
                server = server.0,
                address = %self.server_address(server),
                error = %error,
                elapsed_ms = elapsed.as_millis(),
                "posting route probe failed"
            ),
            RouteRole::Download => weaver_log_throttle::event_throttled!(
                admitted,
                WARN,
                server = server.0,
                address = %self.server_address(server),
                error = %error,
                elapsed_ms = elapsed.as_millis(),
                "route probe failed"
            ),
        }
    }

    // `host:port` of one configured server, for a log line that has to say
    // which one it is talking about.
    pub fn server_address(&self, server: ServerId) -> String {
        self.configs
            .get(server.0)
            .map_or_default(|config| format!("{}:{}", config.host, config.port))
    }

    // Whether fresh connects to this server are currently held off. One
    // atomic load, so callers on the dispatch path can ask freely.
    pub fn is_over_limit(&self, server: ServerId) -> bool {
        self.over_limit_until_epoch_ms(server).is_some()
    }

    // Park fresh connects to `server` after the provider refused one.
    //
    // A client restart can collect one rejection per configured connection in
    // a couple of seconds while the provider still holds the previous
    // process's sessions open, so only the first rejection of a window arms
    // and reports it; the rest are silent until the deadline passes. Each
    // window that ends in another refusal (the probe's) doubles the next one,
    // from [`OVER_LIMIT_HOLDOFF_INITIAL`] up to [`OVER_LIMIT_HOLDOFF_MAX`].
    pub fn note_provider_over_limit(&self, server: ServerId) {
        self.note_provider_over_limit_on(server, RouteRole::Download);
    }

    // As [`Self::note_provider_over_limit`], for a refusal of a connect on
    // the route `role` takes: the refusal is booked on that route's
    // sockets. The holdoff is the server's.
    pub fn note_provider_over_limit_on(&self, server: ServerId, role: RouteRole) {
        let idx = server.0;
        if let Some(routes) = self.routes.get(idx) {
            let budget = &routes.get(role).sockets;
            budget.note_provider_refusal();
        }
        let Some(deadline_slot) = self.over_limit_until.get(idx) else {
            return;
        };
        let Some(mut episode) = self.over_limit_episode(idx) else {
            return;
        };
        let now = unix_epoch_ms();
        let current = deadline_slot.load(Ordering::Acquire);
        if current > now {
            // One of the burst the running pause already stands for.
            trace!(server = idx, "provider refused a connection while held off");
            return;
        }
        // A pause that ended longer ago than the longest holdoff, with nothing
        // asking since, is history: this refusal is a new episode and starts
        // again from the shortest pause.
        let stale = current != 0
            && now.saturating_sub(current) > duration_to_epoch_ms(OVER_LIMIT_HOLDOFF_MAX);
        let refusals = if stale {
            1
        } else {
            episode.refusals.saturating_add(1)
        };
        let holdoff = over_limit_holdoff(refusals);
        let deadline = now.saturating_add(duration_to_epoch_ms(holdoff));
        episode.refusals = refusals;
        episode.probe_started = 0;
        deadline_slot.store(deadline, Ordering::Release);
        drop(episode);
        self.health_changed
            .send_modify(|revision| *revision = revision.wrapping_add(1));
        warn!(
            server = idx,
            server_address = %self.server_address(server),
            configured_connections = self.max_connections.get(idx).copied().unwrap_or(0),
            refusals,
            holdoff_secs = holdoff.as_secs(),
            retry_at_epoch_ms = deadline,
            "provider refused a new connection as over its limit; existing \
             connections keep running, one probe connect follows the holdoff \
             and each refused probe doubles it — lower this server's \
             configured connection count if this repeats"
        );
    }

    // Every server's standing for article eligibility, as of now. Health
    // availability comes from the tracker's published board, and credentials
    // and routes are lock-free reads of their own. Only a server with a
    // quota takes its transfer state's lock, briefly, to read what is left;
    // one without a quota is known from a lock-free read to have no limit.
    pub fn provider_policy(&self) -> crate::provider_policy::ProviderPolicy {
        self.provider_policy_with(Self::quota_left_lock_free, None)
    }

    // The policy as a connection already open to `server` reads it before it
    // issues its next request: the one view every recheck of an admitted
    // connection, or of work already bound to one, is judged by (a work
    // guard, an owned lane's lease and pre-BODY checks). A quarantine holds
    // back new connections; the one it has admitted, its probe, is past that
    // hold and must still be able to carry the request it was admitted for,
    // so `holds_probe`, the connection being its server's unanswered probe,
    // reads the server without its own hold. Any other connection, and
    // every other server, stands as in [`Self::provider_policy`].
    pub fn provider_policy_on_connection(
        &self,
        server: usize,
        holds_probe: bool,
    ) -> crate::provider_policy::ProviderPolicy {
        self.provider_policy_with(Self::quota_left_lock_free, holds_probe.then_some(server))
    }

    fn quota_left_lock_free(control: &crate::transfer::ServerTransferControl) -> u64 {
        if control.quota_configured() {
            Self::quota_left(control)
        } else {
            u64::MAX
        }
    }

    // The policy with every server's quota read from a snapshot, as it once
    // was, for the tests that hold the lock-free read to it.
    #[cfg(test)]
    pub(crate) fn provider_policy_by_snapshot(&self) -> crate::provider_policy::ProviderPolicy {
        self.provider_policy_with(Self::quota_left, None)
    }

    // What the quota leaves before local reservations; no limit without one.
    fn quota_left(control: &crate::transfer::ServerTransferControl) -> u64 {
        let quota = control.snapshot();
        if quota.quota_enabled {
            quota
                .quota_limit_bytes
                .saturating_sub(quota.quota_used_bytes)
        } else {
            u64::MAX
        }
    }

    // `connected` is the server of the connection asking, if one is: see
    // [`Self::provider_policy_on_connection`].
    fn provider_policy_with(
        &self,
        quota_left: impl Fn(&crate::transfer::ServerTransferControl) -> u64,
        connected: Option<usize>,
    ) -> crate::provider_policy::ProviderPolicy {
        use crate::provider_policy::{ProviderGroup, ProviderPolicy, ProviderState};
        ProviderPolicy::sampled(
            (0..self.configs.len())
                .map(|idx| {
                    let quota_remaining = self.transfer_controls[idx]
                        .as_deref()
                        .map_or(u64::MAX, &quota_left);
                    ProviderState {
                        group: ProviderGroup {
                            backfill: self.backfill[idx],
                            priority: self.server_groups()[idx],
                        },
                        available: self.availability.is_available(idx)
                            && self.route_available(idx)
                            && (connected == Some(idx) || !self.recovery_holds_new_work(idx)),
                        refuses_credentials: self.refuses_credentials(idx),
                        quota_remaining,
                    }
                })
                .collect(),
            self.policy_levels.clone(),
        )
    }

    // Inspect BODY eligibility without allocating or ranking server candidates.
    pub async fn body_server_availability(
        &self,
        failure_excludes: crate::ServerSet,
        retention_excludes: crate::ServerSet,
        requested_body_bytes: u64,
    ) -> BodyServerAvailability {
        let excluded = failure_excludes.union(retention_excludes);
        let now = Instant::now();
        let mut health = self.health.lock().await;
        health.check_reenable_all();
        let backfill_unlocked = crate::provider_policy::backfill_unlocked(self.fill, excluded);
        let mut retry_after = None;
        for server_idx in 0..self.configs.len() {
            if excluded.contains(server_idx)
                || !self.route_available(server_idx)
                || (self.backfill[server_idx] && !backfill_unlocked)
                || self.transfer_controls[server_idx]
                    .as_ref()
                    .is_some_and(|control| {
                        control.quota_rejection_for(requested_body_bytes).is_some()
                    })
            {
                continue;
            }
            match health.server(server_idx).state() {
                ServerState::Healthy | ServerState::Degraded { .. } => {
                    return BodyServerAvailability::Eligible;
                }
                ServerState::CoolingDown { until, .. } | ServerState::Disabled { until, .. } => {
                    let delay = until.saturating_duration_since(now);
                    retry_after =
                        Some(retry_after.map_or(delay, |current: Duration| current.min(delay)));
                }
            }
        }
        retry_after.map_or(
            BodyServerAvailability::Blocked,
            BodyServerAvailability::WaitingUntil,
        )
    }

    // Whether every fill (non-backfill) server is in `exclude` — the gate
    // that makes backfill servers reachable for a request
    // ([`crate::provider_policy::backfill_unlocked`]).
    pub fn fill_servers_exhausted(&self, exclude: crate::ServerSet) -> bool {
        crate::provider_policy::backfill_unlocked(self.fill, exclude)
    }

    // The servers that are not backfill.
    pub fn fill_servers(&self) -> crate::ServerSet {
        self.fill
    }

    // The same gate for an article that carries its own failure exclusions
    // and its job's retention exclusions apart.
    pub fn backfill_open_for(
        &self,
        failure_excludes: crate::ServerSet,
        retention_excludes: crate::ServerSet,
    ) -> bool {
        crate::provider_policy::backfill_unlocked(
            self.fill,
            failure_excludes.union(retention_excludes),
        )
    }

    // Whether pool server `idx` is a backfill server.
    pub fn is_backfill(&self, idx: usize) -> bool {
        self.backfill.get(idx).copied().unwrap_or(false)
    }

    // Whether this server refuses this pool's credentials: health disabled it
    // for `DisableReason::AuthFailure`, that disable still runs, and the
    // server has refused the login for `HealthConfig::auth_give_up_after`
    // with no login taken and no change of its login identity or
    // configured role between ([`Self::activated`]). This
    // is the one answer to "may this server serve an article" beyond the
    // article's own exclusions and its job's retention: a refusing server
    // serves nothing, so the work it alone could serve is unservable, not
    // waiting. Before the give-up time the
    // refusal is a wait, as every other quarantine (transport, capacity, an
    // outage) is. A backfill server's refusal is the answer at once: it never
    // holds work back. Lock-free on a healthy server; reads the recovery
    // gate, which holds the same deadline the health state does.
    pub fn refuses_credentials(&self, idx: usize) -> bool {
        self.recovery_gates
            .get(idx)
            .is_some_and(|gate| gate.refuses_credentials(self.is_backfill(idx)))
    }

    // The fill servers whose run of login refusals is still a wait (see
    // [`Self::refuses_credentials`]): quarantined, of any kind, inside a run
    // not yet its give-up time old. Empty in the common case; reads one
    // atomic per server that is not quarantined.
    pub fn login_refusal_waits(&self) -> crate::ServerSet {
        self.recovery_gates
            .iter()
            .enumerate()
            .filter(|(idx, gate)| {
                !self.is_backfill(*idx) && gate.login_refusal_wait_ends().is_some()
            })
            .map(|(idx, _)| idx)
            .collect()
    }

    // This pool is now the one in use. A server whose login identity (host,
    // port, username, password) or configured role (backfill or fill) is
    // other than the last pool's ends its run of login refusals, and its
    // quarantine's probe is due at once. Called once, where the pool is
    // put in use: a pool built and then dropped, because the rebuild
    // failed, changes nothing, and the pool still in use while this one
    // was being built could not spend a probe meant for this one.
    pub fn activated(&self) {
        for (gate, (identity, backfill)) in self.recovery_gates.iter().zip(&self.setups) {
            gate.activated(*identity, *backfill);
        }
    }

    // The earliest instant a fill server's run of login refusals is to be
    // looked at: when it becomes a verdict, the one change to what a server
    // may serve that no connection outcome announces, or, already past,
    // when it became one nobody has been told of while the server refuses
    // now. A caller waits for it, then weighs the waiting work between
    // [`Self::login_refusal_verdicts_untold`] and
    // [`Self::mark_login_refusal_verdicts_told`]. None in the common case,
    // at one atomic read per server that is not quarantined.
    pub fn next_login_refusal_verdict(&self) -> Option<Instant> {
        self.recovery_gates
            .iter()
            .enumerate()
            .filter(|(idx, _)| !self.is_backfill(*idx))
            .filter_map(|(_, gate)| gate.login_refusal_verdict_due())
            .min()
    }

    // The fill servers whose run of login refusals has lasted its give-up
    // time, untold, and that refuse the login now. None in the common case.
    // The caller weighs the work that waited on them and then marks the
    // verdicts told.
    pub fn login_refusal_verdicts_untold(&self) -> Option<UntoldLoginVerdicts> {
        let untold: Vec<_> = self
            .recovery_gates
            .iter()
            .enumerate()
            .filter(|(idx, _)| !self.is_backfill(*idx))
            .filter_map(|(idx, gate)| Some((idx, gate.login_refusal_verdict_untold()?)))
            .collect();
        (!untold.is_empty()).then_some(UntoldLoginVerdicts(untold))
    }

    // Marks told, and says the give-up line once for, every verdict of
    // `untold` whose server has refused the login without a break since it
    // was found: the work weighed in between was weighed against a server
    // that refused. Any other stays untold and is found again. Every
    // watcher of the server's health hears the change. Says whether any
    // was marked.
    pub fn mark_login_refusal_verdicts_told(&self, untold: &UntoldLoginVerdicts) -> bool {
        let mut told = false;
        for (idx, verdict) in &untold.0 {
            if self.recovery_gates[*idx].mark_login_refusal_verdict_told(*verdict) {
                crate::health::warn_login_refusal_gave_up(*idx, self.login_refusal_give_up);
                told = true;
            }
        }
        told
    }

    // Server `idx` fails on transport and is quarantined for it, as an
    // outage quarantines it, whatever it was quarantined for before.
    #[cfg(any(test, feature = "test-support"))]
    pub fn quarantine_for_transport_for_test(&self, idx: usize) {
        self.recovery_gates[idx].quarantine(Duration::from_mins(5), None);
    }

    // Server `idx` refuses the login and is quarantined for it afresh,
    // whatever it was quarantined for before: the run of refusals goes on,
    // or begins and becomes the verdict after `give_up`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn refuse_login_for_test(&self, idx: usize, give_up: Duration) {
        self.recovery_gates[idx].quarantine_for_credentials(Duration::from_mins(5), give_up, None);
    }

    // Server `idx`'s quarantine reaches its deadline now: its probe is due.
    #[cfg(any(test, feature = "test-support"))]
    pub fn expire_quarantine_for_test(&self, idx: usize) {
        self.recovery_gates[idx].expire_now();
    }

    // Every reconnect hold on server `idx` lapses now: each route's own,
    // and the provider's.
    #[cfg(test)]
    pub(crate) fn lapse_reconnect_holds_for_test(&self, idx: usize) {
        let stamps = [
            Some(&self.last_connect_failure[idx]),
            self.post_connect_failure[idx].as_ref(),
            Some(&self.provider_connect_failure[idx]),
        ];
        for stamp in stamps.into_iter().flatten() {
            *stamp.blocking_lock() = None;
        }
    }

    // Read server `idx`'s run of login refusals against `now` instead of
    // the clock.
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_login_refusal_clock(&self, idx: usize, now: Instant) {
        self.recovery_gates[idx].set_refusal_clock(now);
    }

    // Access the health tracker for observability.
    pub fn health(&self) -> &Arc<Mutex<HealthTracker>> {
        &self.health
    }

    // Server configurations (parallel to health tracker indices).
    pub fn server_configs(&self) -> &[ServerConfig] {
        &self.configs
    }

    // Each server's identity, in pool order. A server is the same one when
    // its stable id, host, port and account all match: a reorder, a
    // priority, connection-count or enable change keeps it, while a new
    // host, port or account may hold different articles and counts as a new
    // server, which nothing has asked.
    pub fn server_identities(&self) -> Vec<ServerIdentity> {
        self.stable_ids
            .iter()
            .zip(&self.configs)
            .map(|(stable, config)| ServerIdentity {
                stable_id: *stable,
                host: config.host.clone(),
                port: config.port,
                username: config.username.clone(),
            })
            .collect()
    }

    // The pool position of the server with this stable id.
    pub fn server_for_stable_id(&self, id: StableServerId) -> Option<ServerId> {
        self.stable_ids
            .iter()
            .position(|stable| *stable == id)
            .map(ServerId)
    }

    // Lend `count` of this server's connections out of the pool until the
    // loan is dropped. The budget is shared across client generations, so a
    // rebuilt pool keeps the loan.
    pub fn lend_connections(
        &self,
        server: ServerId,
        count: usize,
    ) -> Option<crate::socket_budget::ConnectionLoan> {
        let budget = Arc::clone(&self.routes.get(server.0)?.get(RouteRole::Download).sockets);
        budget.lend(count);
        Some(crate::socket_budget::ConnectionLoan::new(budget, count))
    }

    pub fn stable_server_id(&self, server: ServerId) -> Option<StableServerId> {
        self.stable_ids.get(server.0).copied()
    }

    pub fn server_transfer_control(&self, server: ServerId) -> Option<Arc<ServerTransferControl>> {
        self.transfer_controls.get(server.0).cloned().flatten()
    }

    // Whether `server`'s quota turns work away. No lock and no `Arc` clone:
    // the presentation asks it of every fill server on every article.
    pub fn server_quota_blocked(&self, server: ServerId) -> bool {
        self.transfer_controls
            .get(server.0)
            .and_then(Option::as_ref)
            .is_some_and(|control| control.quota_blocked())
    }

    pub fn try_acquire_blocking_permit(
        &self,
        server: ServerId,
    ) -> Result<BlockingConnectionPermit> {
        self.try_acquire_blocking_permit_for_work(server, true)
    }

    pub(crate) fn try_acquire_blocking_permit_for_work(
        &self,
        server: ServerId,
        demanded: bool,
    ) -> Result<BlockingConnectionPermit> {
        self.try_acquire_blocking_permit_uncontended(server, demanded, RouteRole::Download)
            .unwrap_or(Err(NntpError::PoolExhausted))
    }

    // As [`Self::try_acquire_blocking_permit_for_work`], with `None` when
    // the server's reconnect stamp was held by another caller for the
    // moment. That is a lock collision to retry at once, not a shortage:
    // nothing announces its end, so a caller that waits for an event on it
    // waits for nothing. The socket is one of the route `role` takes; the
    // permit is one of the server's, whichever route it is for.
    pub(crate) fn try_acquire_blocking_permit_uncontended(
        &self,
        server: ServerId,
        demanded: bool,
        role: RouteRole,
    ) -> Option<Result<BlockingConnectionPermit>> {
        let idx = server.0;
        if idx >= self.semaphores.len() {
            return Some(Err(NntpError::PoolExhausted));
        }
        // The route's own hold, and the provider's, which holds every route.
        let route_failed = self.path_connect_failure(idx, role).try_lock().ok()?;
        let provider_failed = self.provider_connect_failure[idx].try_lock().ok()?;
        if self.reconnect_hold(*route_failed).is_some()
            || self.reconnect_hold(*provider_failed).is_some()
        {
            return Some(Err(NntpError::ServerRecovering));
        }
        drop((route_failed, provider_failed));
        Some(self.acquire_blocking_permit_past_reconnect_hold(idx, demanded, role))
    }

    fn acquire_blocking_permit_past_reconnect_hold(
        &self,
        idx: usize,
        demanded: bool,
        role: RouteRole,
    ) -> Result<BlockingConnectionPermit> {
        let permit = self.semaphores[idx]
            .clone()
            .try_acquire_owned()
            .map_err(|_| NntpError::PoolExhausted)?;
        let budget = &self.route(idx, role).sockets;
        // A distinct error, not `PoolExhausted`: this refusal is the recovery
        // gate holding the tier open for one probe, and reading it as
        // saturation sends the operator looking for a permit leak on a server
        // that has every permit free.
        // Except for a server refusing this pool's credentials: no probe
        // is due there, and its refusal is the answer the work gets.
        let health_lease = self.admit_connection(idx, role, demanded).ok_or_else(|| {
            if self.refuses_credentials(idx) {
                NntpError::AuthenticationRejected
            } else {
                NntpError::ServerRecovering
            }
        })?;
        let socket_slot = budget
            .try_acquire()
            .or_else(|| {
                budget.recall_idle();
                budget.try_acquire()
            })
            .ok_or(NntpError::PoolExhausted)?;
        // Told only now that the probe has its socket: a probe given back
        // for want of one goes unannounced, and its giving back is the one
        // change its watchers hear.
        health_lease.announce();
        Ok(BlockingConnectionPermit {
            max_idle_age: self.max_idle_age,
            _permit: permit,
            socket_slot,
            health_lease: Arc::new(health_lease),
        })
    }

    // The recovery gate's lease for a new connection on server `idx`'s route
    // for `role`. A posting route of its own is admitted past a quarantine
    // the download route's path failures alone produced, and is never its
    // probe; see [`crate::recovery::RecoveryGate::admit_own_post_route`].
    fn admit_connection(
        &self,
        idx: usize,
        role: RouteRole,
        demanded: bool,
    ) -> Option<crate::recovery::ConnectionHealthLease> {
        let gate = &self.recovery_gates[idx];
        if self.own_post_route(idx, role) {
            gate.admit_own_post_route(demanded)
        } else {
            gate.admit(demanded)
        }
    }

    // Clear a server's reconnect stamp after a dial to it succeeded. A
    // delay still running ends here, early and by no clock, so the health
    // watch rings for whoever waits on that delay's end.
    fn clear_connect_failure(&self, failed_at: &mut Option<Instant>) {
        if self.reconnect_hold(failed_at.take()).is_some() {
            self.health_changed
                .send_modify(|revision| *revision = revision.wrapping_add(1));
        }
    }

    // A blocking dial on server `idx`'s route for `role` failed and holds
    // `scope`: as [`Self::stamp_connect_failure`], from a blocking thread.
    pub(crate) fn note_blocking_connect_failure(
        &self,
        idx: usize,
        role: RouteRole,
        scope: HoldScope,
    ) {
        *self.connect_failure_stamp(idx, role, scope).blocking_lock() = Some(Instant::now());
    }

    // The route probe's dial to server `idx`, on a blocking thread: the
    // login latch and the over-limit holdoff admit it, and its outcome is
    // booked with both, as a download lane's dial is.
    fn dial_route_probe(
        &self,
        idx: usize,
        role: RouteRole,
    ) -> Result<crate::blocking::BlockingNntpConnection> {
        let server = ServerId(idx);
        let config = self.connect_config_for(server, role)?;
        self.with_blocking_connect_admission(server, role, false, || {
            let admission = self.admit_fresh_connect(server)?;
            let result = crate::blocking::BlockingNntpConnection::connect(&config);
            // A refusal here is the provider declining a new socket, not
            // answering for the sessions already held, so it arms the
            // holdoff and stays out of health entirely.
            self.note_fresh_connect_outcome_on(server, role, admission, &result);
            result
        })
    }

    // `probe` says the dial is its server's recovery probe: see
    // [`AuthAdmission::before_dial`].
    pub(crate) fn with_blocking_connect_admission<T>(
        &self,
        server: ServerId,
        role: RouteRole,
        probe: bool,
        connect: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let admission = self
            .auth_admission
            .get(server.0)
            .ok_or(NntpError::PoolExhausted)?;
        admission.before_dial(probe)?;
        let result = connect();
        admission.after_dial(probe, role == RouteRole::Post, &result)?;
        result
    }

    // The config a blocking connection to `server` dials with.
    pub fn blocking_connect_config(&self, server: ServerId) -> Result<ServerConfig> {
        self.configs
            .get(server.0)
            .cloned()
            .ok_or(NntpError::PoolExhausted)
    }

    // The config a blocking posting connection to `server` dials with: the
    // download config on the server's posting route, with the default read
    // buffers, since a posting lane reads only short replies.
    pub fn blocking_post_connect_config(&self, server: ServerId) -> Result<ServerConfig> {
        let mut config = self.blocking_connect_config(server)?;
        config.dialer = Arc::clone(self.routes[server.0].post_dialer());
        config.buffer_profile = crate::connection::NntpBufferProfile::default();
        Ok(config)
    }

    // The config a connection on the route `role` takes dials with.
    fn connect_config_for(&self, server: ServerId, role: RouteRole) -> Result<ServerConfig> {
        match role {
            RouteRole::Download => self.blocking_connect_config(server),
            RouteRole::Post => self.blocking_post_connect_config(server),
        }
    }

    // The sockets of server `idx`'s route for `role`, as they stand.
    pub fn route_socket_snapshot(
        &self,
        idx: usize,
        role: RouteRole,
    ) -> crate::socket_budget::SocketBudgetSnapshot {
        self.route(idx, role).sockets.snapshot()
    }

    // Returns `(available_permits, configured_connections)` for the given server.
    //
    // This is lock-free — it reads semaphore permits and the pre-stored
    // max_connections value, so it can be called from synchronous contexts.
    pub fn server_load(&self, idx: usize) -> (usize, usize) {
        (
            self.semaphores[idx].available_permits(),
            self.max_connections[idx],
        )
    }

    pub fn socket_budget_snapshot(&self, idx: usize) -> crate::socket_budget::SocketBudgetSnapshot {
        self.route(idx, RouteRole::Download).sockets.snapshot()
    }

    pub fn recovery_snapshot(&self, idx: usize) -> crate::recovery::RecoverySnapshot {
        self.recovery_gates[idx].snapshot()
    }

    // When the reconnect delay after a dial that failed at `failed_at` ends,
    // while it still runs.
    fn reconnect_hold(&self, failed_at: Option<Instant>) -> Option<Instant> {
        failed_at
            .map(|at| at + self.reconnect_delay)
            .filter(|until| *until > Instant::now())
    }

    // What holds a new connection to server `idx` back right now, if
    // anything: the reconnect delay after a failed dial, or the recovery gate
    // of a quarantined server. The permit path refuses a dial on exactly
    // these terms, so a dispatcher that reads this sends no lease that would
    // only come back refused. A connection already open is not new and is
    // not held.
    pub fn connection_hold(
        &self,
        idx: usize,
        demanded: bool,
    ) -> Option<crate::recovery::ConnectionHold> {
        use crate::recovery::ConnectionHold;
        let gate = self.recovery_gates.get(idx)?.hold(demanded);
        if gate == Some(ConnectionHold::Recovery) {
            return gate;
        }
        // Provider refusal holds fresh sockets even when recovery considers
        // the server healthy. An expired episode admits one probe only.
        let provider = self.over_limit_until_epoch_ms(ServerId(idx)).map(|until| {
            Instant::now() + Duration::from_millis(until.saturating_sub(unix_epoch_ms()))
        });
        // The download route's own reconnect hold, and the one the provider's
        // answer puts on every route. A posting route of its own keeps its
        // hold to itself.
        let reconnect = [
            &self.last_connect_failure[idx],
            &self.provider_connect_failure[idx],
        ]
        .into_iter()
        .filter_map(|stamp| {
            stamp
                .try_lock()
                .ok()
                .and_then(|failed_at| self.reconnect_hold(*failed_at))
        });
        let deadline = provider
            .into_iter()
            .chain(reconnect)
            .chain(match gate {
                Some(ConnectionHold::Until(at)) => Some(at),
                _ => None,
            })
            .max();
        if let Some(until) = deadline {
            return Some(ConnectionHold::Until(until));
        }
        if self.over_limit_until[idx].load(Ordering::Acquire) != 0 {
            return Some(if demanded {
                ConnectionHold::Probe
            } else {
                ConnectionHold::Recovery
            });
        }
        gate
    }

    // How many new demanded connections server `idx` admits right now: its
    // free permits, at most one while its recovery probe is due, and none
    // while it is held.
    pub fn new_connection_seats(&self, idx: usize) -> usize {
        match self.connection_hold(idx, true) {
            None => self.server_load(idx).0,
            Some(crate::recovery::ConnectionHold::Probe) => self.server_load(idx).0.min(1),
            Some(_) => 0,
        }
    }

    // The earliest instant a held server admits demanded work again on its
    // own, with no recovery event to announce it.
    pub fn next_connection_hold_deadline(&self) -> Option<Instant> {
        (0..self.server_count())
            .filter_map(|idx| match self.connection_hold(idx, true) {
                Some(crate::recovery::ConnectionHold::Until(at)) => Some(at),
                _ => None,
            })
            .min()
    }

    // A watch on every server's recovery gate: its `changed` completes on
    // each quarantine, probe answer or probe given back, on any server, after
    // the last time it completed. Kept for the pool's life, it misses nothing
    // between waits.
    pub fn server_health_changes(self: &Arc<Self>) -> ServerHealthChanges {
        ServerHealthChanges {
            receiver: self.health_changed.subscribe(),
            pool: Arc::downgrade(self),
        }
    }

    // A watch on the sockets that hold each server's permits; see
    // [`PermitReturns`].
    pub fn permit_returns(self: &Arc<Self>) -> PermitReturns {
        PermitReturns {
            receivers: self
                .routes
                .iter()
                .map(|routes| {
                    routes
                        .distinct()
                        .map(|(_, route)| route.sockets.subscribe())
                        .collect()
                })
                .collect(),
            pool: Arc::downgrade(self),
        }
    }

    // Quarantine server `idx` with its deadline already past and take its
    // one probe, as a dial would. Health leaves the server ranked, as it
    // does once a quarantine's deadline has lapsed.
    #[cfg(any(test, feature = "test-support"))]
    pub fn take_recovery_probe_for_test(&self, idx: usize) -> RecoveryProbeForTest {
        let gate = &self.recovery_gates[idx];
        gate.quarantine(Duration::ZERO, None)
            .expect("an unconditional quarantine always lands");
        let probe = gate
            .admit(true)
            .expect("a lapsed quarantine admits one demanded probe");
        probe.announce();
        RecoveryProbeForTest(probe)
    }

    // Whether server `idx`'s quarantine holds every new connection now:
    // before its deadline, or while its one probe is out. Such a server
    // takes no new article until its recovery changes, so the provider
    // policy reads it as unavailable and the next priority level takes the
    // work meanwhile, as it does for a server health has disabled. A
    // quarantine whose probe is due is available, so the probe has work;
    // taking the probe is a recovery change, which the next pass sees. The
    // probe's own connection is past the hold and reads the policy without
    // it: see [`Self::provider_policy_on_connection`]. The one owner of this
    // answer for the policy; lock-free on a server that is not quarantined.
    pub(crate) fn recovery_holds_new_work(&self, idx: usize) -> bool {
        matches!(
            self.recovery_gates
                .get(idx)
                .and_then(|gate| gate.hold(true)),
            Some(
                crate::recovery::ConnectionHold::Until(_)
                    | crate::recovery::ConnectionHold::Recovery
            )
        )
    }

    pub fn requires_recovery(&self, idx: usize) -> bool {
        self.recovery_gates[idx].quarantined()
    }

    pub(crate) fn retire_quarantined_idle(&self, idx: usize) {
        if self.requires_recovery(idx) {
            let sockets = &self.route(idx, RouteRole::Download).sockets;
            for _ in 0..sockets.snapshot().physical {
                if !sockets.recall_idle() {
                    break;
                }
            }
        }
    }

    // Currently leased connections for the given server.
    pub fn active_connections(&self, idx: usize) -> usize {
        self.max_connections[idx].saturating_sub(self.semaphores[idx].available_permits())
    }
}

#[cfg(test)]
#[path = "pool/recovery_tests.rs"]
mod recovery_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::health::{DisableReason, HealthConfig, ServerState};

    // A route whose one leg is back for its probe counts as probing while
    // the probe dials, holding the route's one socket; once the probe fails
    // and gives the socket back it does not, and its failure took the
    // server's connect warning window, as a lane's failed connect does.
    #[tokio::test]
    async fn a_route_probe_in_flight_is_probing_and_its_failure_is_warned() {
        use weaver_tunnel::pipe::{DialError, Dialed, Dialer, Target};
        struct Probe {
            targets: tokio::sync::watch::Sender<Vec<u16>>,
            dialling: tokio::sync::mpsc::UnboundedSender<()>,
            fail: tokio::sync::Notify,
            needed: std::sync::atomic::AtomicBool,
        }
        #[async_trait::async_trait]
        impl Dialer for Probe {
            fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
                None
            }
            fn leg_targets(&self) -> Option<tokio::sync::watch::Receiver<Vec<u16>>> {
                Some(self.targets.subscribe())
            }
            // One probe only.
            fn needs_probe(&self) -> bool {
                self.needed.swap(false, Ordering::AcqRel)
            }
            async fn dial(&self, _: &Target) -> std::result::Result<Dialed, DialError> {
                self.dialling.send(()).unwrap();
                self.fail.notified().await;
                Err(DialError::Egress(std::io::Error::other("fixture leg down")))
            }
            fn budget(&self) -> Duration {
                Duration::from_secs(30)
            }
            fn describe(&self) -> String {
                "probe fixture".into()
            }
        }
        let (dialling, mut dials) = tokio::sync::mpsc::unbounded_channel();
        let probe = Arc::new(Probe {
            targets: tokio::sync::watch::channel(vec![1]).0,
            dialling,
            fail: tokio::sync::Notify::new(),
            needed: std::sync::atomic::AtomicBool::new(true),
        });
        let mut config = test_pool_config(4);
        config.servers[0].server.tls = false;
        config.servers[0].server.dialer = Arc::new(crate::route_dialer::RouteDialer {
            inner: probe.clone(),
            plan: None,
            runtime: tokio::runtime::Handle::current(),
            server: 1,
            direction: Default::default(),
            egress_controls: Arc::new(crate::transfer::ServerTransferRegistry::new()),
        });
        let pool = Arc::new(NntpPool::new(config));
        let mut changed = pool.route(0, RouteRole::Download).sockets.subscribe();
        assert_eq!(
            pool.route_status(ServerId(0), RouteRole::Download),
            RouteStatus::Up
        );
        pool.start_route_probes();
        dials.recv().await.unwrap();
        assert_eq!(
            pool.route_status(ServerId(0), RouteRole::Download),
            RouteStatus::Probing
        );
        // The probe's permit is its own: no other work holds one.
        assert!(!pool.permit_held_by_other_work(ServerId(0)));
        probe.fail.notify_one();
        while pool.route(0, RouteRole::Download).probes_under_way() != 0
            || pool
                .route(0, RouteRole::Download)
                .sockets
                .snapshot()
                .physical
                != 0
        {
            changed.changed().await.unwrap();
        }
        assert_eq!(
            pool.route_status(ServerId(0), RouteRole::Download),
            RouteStatus::Up
        );
        assert!(
            pool.note_blocking_connect_warning(ServerId(0)).is_none(),
            "the failed probe was warned about in this window"
        );
        pool.shutdown.cancel();
    }

    #[tokio::test]
    async fn route_probe_opens_one_socket_closes_it_and_preserves_provider_health() {
        use std::sync::atomic::{AtomicBool, AtomicUsize};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use weaver_tunnel::pipe::{DialError, DialPath, Dialed, DialedStream, Dialer, Target};
        struct Probe {
            needed: AtomicBool,
            attempts: AtomicUsize,
            targets: tokio::sync::watch::Sender<Vec<u16>>,
            attempted: tokio::sync::mpsc::UnboundedSender<usize>,
            checked: tokio::sync::mpsc::UnboundedSender<()>,
        }
        #[async_trait::async_trait]
        impl Dialer for Probe {
            fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
                None
            }
            fn leg_targets(&self) -> Option<tokio::sync::watch::Receiver<Vec<u16>>> {
                Some(self.targets.subscribe())
            }
            fn needs_probe(&self) -> bool {
                self.checked.send(()).ok();
                self.needed.load(Ordering::Acquire)
            }
            async fn dial(&self, _: &Target) -> std::result::Result<Dialed, DialError> {
                assert!(self.needed.swap(false, Ordering::AcqRel));
                let attempt = self.attempts.fetch_add(1, Ordering::AcqRel);
                self.attempted.send(attempt).unwrap();
                if attempt == 0 {
                    return Err(DialError::Egress(std::io::Error::other("fixture leg down")));
                }
                let (stream, peer) = tokio::io::duplex(1024);
                tokio::spawn(async move {
                    let (reader, mut writer) = tokio::io::split(peer);
                    writer.write_all(b"200 ready\r\n").await.unwrap();
                    let mut lines = BufReader::new(reader).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        let reply = if line == "CAPABILITIES" {
                            &b"101 capabilities\r\nVERSION 2\r\nREADER\r\n.\r\n"[..]
                        } else {
                            &b"500 unsupported\r\n"[..]
                        };
                        if writer.write_all(reply).await.is_err() {
                            break;
                        }
                    }
                });
                Ok(Dialed {
                    stream: DialedStream::Tunnel(Box::new(stream)),
                    outcome: Arc::new(weaver_tunnel::bridge::ConnectionOutcome::default()),
                    path: DialPath {
                        leg: Some(0),
                        ..Default::default()
                    },
                    peer: Some("127.0.0.1:119".parse().unwrap()),
                    source: None,
                    setup: None,
                    read_mark: None,
                })
            }
            fn budget(&self) -> Duration {
                Duration::from_secs(30)
            }
            fn describe(&self) -> String {
                "probe fixture".into()
            }
        }
        let (attempted, mut attempts) = tokio::sync::mpsc::unbounded_channel();
        let (checked, mut checks) = tokio::sync::mpsc::unbounded_channel();
        let probe = Arc::new(Probe {
            needed: AtomicBool::new(true),
            attempts: AtomicUsize::new(0),
            targets: tokio::sync::watch::channel(vec![4]).0,
            attempted,
            checked,
        });
        let mut config = test_pool_config(4);
        config.health_config.degraded_threshold = 1;
        config.servers[0].server.tls = false;
        config.servers[0].server.dialer = Arc::new(crate::route_dialer::RouteDialer {
            inner: probe.clone(),
            plan: None,
            runtime: tokio::runtime::Handle::current(),
            server: 1,
            direction: Default::default(),
            egress_controls: Arc::new(crate::transfer::ServerTransferRegistry::new()),
        });
        let pool = Arc::new(NntpPool::new(config));
        let mut changed = pool.route(0, RouteRole::Download).sockets.subscribe();
        pool.start_route_probes();
        assert_eq!(attempts.recv().await, Some(0));
        while pool
            .route(0, RouteRole::Download)
            .sockets
            .snapshot()
            .physical
            != 0
        {
            changed.changed().await.unwrap();
        }
        assert!(matches!(
            pool.health.lock().await.server(0).state(),
            ServerState::Healthy
        ));
        probe.needed.store(true, Ordering::Release);
        probe.targets.send_modify(|_| {});
        assert_eq!(attempts.recv().await, Some(1));
        // The dial holds its slot until the session is closed at once.
        while pool
            .route(0, RouteRole::Download)
            .sockets
            .snapshot()
            .physical
            != 0
        {
            changed.changed().await.unwrap();
        }
        while checks.try_recv().is_ok() {}
        pool.start_route_probes();
        probe.targets.send_modify(|_| {});
        checks.recv().await.unwrap();
        assert_eq!(probe.attempts.load(Ordering::Acquire), 2);
        assert_eq!(
            pool.route(0, RouteRole::Download)
                .sockets
                .snapshot()
                .physical,
            0
        );
        assert!(matches!(
            pool.health.lock().await.server(0).state(),
            ServerState::Healthy
        ));
        pool.shutdown().await;
    }

    #[tokio::test(start_paused = true)]
    async fn route_probe_checks_on_target_changes_and_dials_once_per_change() {
        use std::sync::atomic::{AtomicBool, AtomicUsize};
        use weaver_tunnel::pipe::{DialError, Dialed, Dialer, Target};
        struct Counting {
            needed: AtomicBool,
            checks: AtomicUsize,
            dials: AtomicUsize,
            targets: tokio::sync::watch::Sender<Vec<u16>>,
            checked: tokio::sync::mpsc::UnboundedSender<()>,
            dialed: tokio::sync::mpsc::UnboundedSender<()>,
        }
        #[async_trait::async_trait]
        impl Dialer for Counting {
            fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
                None
            }
            fn leg_targets(&self) -> Option<tokio::sync::watch::Receiver<Vec<u16>>> {
                Some(self.targets.subscribe())
            }
            fn needs_probe(&self) -> bool {
                self.checks.fetch_add(1, Ordering::AcqRel);
                self.checked.send(()).ok();
                self.needed.load(Ordering::Acquire)
            }
            async fn dial(&self, _: &Target) -> std::result::Result<Dialed, DialError> {
                self.dials.fetch_add(1, Ordering::AcqRel);
                self.dialed.send(()).ok();
                Err(DialError::Egress(std::io::Error::other("fixture leg down")))
            }
            fn budget(&self) -> Duration {
                Duration::from_secs(30)
            }
            fn describe(&self) -> String {
                "counting fixture".into()
            }
        }
        let (checked, mut checks) = tokio::sync::mpsc::unbounded_channel();
        let (dialed, mut dials) = tokio::sync::mpsc::unbounded_channel();
        let route = Arc::new(Counting {
            needed: AtomicBool::new(false),
            checks: AtomicUsize::new(0),
            dials: AtomicUsize::new(0),
            targets: tokio::sync::watch::channel(vec![4]).0,
            checked,
            dialed,
        });
        let mut config = test_pool_config(4);
        config.servers[0].server.tls = false;
        config.servers[0].server.dialer = Arc::new(crate::route_dialer::RouteDialer {
            inner: route.clone(),
            plan: None,
            runtime: tokio::runtime::Handle::current(),
            server: 1,
            direction: Default::default(),
            egress_controls: Arc::new(crate::transfer::ServerTransferRegistry::new()),
        });
        let pool = Arc::new(NntpPool::new(config));
        pool.start_route_probes();
        checks.recv().await.unwrap();

        // Observe the parked loop and verify that it armed no timer.
        let mut waits = pool.probe_waits[0].subscribe();
        waits.wait_for(|state| state.0 >= 1).await.unwrap();
        assert!(waits.borrow().1.is_none());
        assert_eq!(route.checks.load(Ordering::Acquire), 1);
        assert_eq!(route.dials.load(Ordering::Acquire), 0);

        // A lapse changes the targets: one probe dial for that change, and
        // none after it while the targets stay put, even though the leg
        // still reports that it needs one.
        route.needed.store(true, Ordering::Release);
        route.targets.send_modify(|_| {});
        dials.recv().await.unwrap();
        waits.wait_for(|state| state.0 >= 2).await.unwrap();
        assert!(waits.borrow().1.is_none());
        assert_eq!(route.dials.load(Ordering::Acquire), 1);

        // The next lapse gets its own probe.
        route.targets.send_modify(|_| {});
        dials.recv().await.unwrap();
        waits.wait_for(|state| state.0 >= 3).await.unwrap();
        assert!(waits.borrow().1.is_none());
        assert_eq!(route.dials.load(Ordering::Acquire), 2);
        pool.shutdown().await;
    }

    // A probe refused by a full route waits for the route's freed-socket
    // ring, not only for its targets to change: the socket freed lets it
    // dial again, once, with the targets left as they were.
    #[tokio::test(start_paused = true)]
    async fn route_probe_refused_by_a_full_route_dials_again_when_a_socket_frees() {
        use std::sync::atomic::{AtomicBool, AtomicUsize};
        use weaver_tunnel::pipe::{Capacity, DialError, Dialed, Dialer, Purpose, Target};
        struct Full {
            full: AtomicBool,
            freed: Arc<tokio::sync::Notify>,
            dials: AtomicUsize,
            targets: tokio::sync::watch::Sender<Vec<u16>>,
            dialed: tokio::sync::mpsc::UnboundedSender<()>,
        }
        #[async_trait::async_trait]
        impl Dialer for Full {
            fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
                None
            }
            fn leg_targets(&self) -> Option<tokio::sync::watch::Receiver<Vec<u16>>> {
                Some(self.targets.subscribe())
            }
            fn needs_probe(&self) -> bool {
                true
            }
            fn room(&self, _: &Purpose) -> std::result::Result<(), Vec<Arc<tokio::sync::Notify>>> {
                if self.full.load(Ordering::Acquire) {
                    Err(vec![Arc::clone(&self.freed)])
                } else {
                    Ok(())
                }
            }
            async fn dial(&self, _: &Target) -> std::result::Result<Dialed, DialError> {
                self.dials.fetch_add(1, Ordering::AcqRel);
                self.dialed.send(()).ok();
                if self.full.load(Ordering::Acquire) {
                    return Err(DialError::AtCapacity(Capacity {
                        waits: vec![Arc::clone(&self.freed)],
                        demand: Vec::new(),
                    }));
                }
                Err(DialError::Egress(std::io::Error::other("fixture leg down")))
            }
            fn budget(&self) -> Duration {
                Duration::from_secs(30)
            }
            fn describe(&self) -> String {
                "full fixture".into()
            }
        }
        let (dialed, mut dials) = tokio::sync::mpsc::unbounded_channel();
        let route = Arc::new(Full {
            full: AtomicBool::new(true),
            freed: Arc::default(),
            dials: AtomicUsize::new(0),
            targets: tokio::sync::watch::channel(vec![4]).0,
            dialed,
        });
        let mut config = test_pool_config(4);
        config.servers[0].server.tls = false;
        config.servers[0].server.dialer = Arc::new(crate::route_dialer::RouteDialer {
            inner: route.clone(),
            plan: None,
            runtime: tokio::runtime::Handle::current(),
            server: 1,
            direction: Default::default(),
            egress_controls: Arc::new(crate::transfer::ServerTransferRegistry::new()),
        });
        let pool = Arc::new(NntpPool::new(config));
        pool.start_route_probes();

        // Refused by the full route, the probe parks with no timer and no
        // second dial.
        dials.recv().await.unwrap();
        let mut waits = pool.probe_waits[0].subscribe();
        waits.wait_for(|state| state.0 >= 1).await.unwrap();
        assert!(waits.borrow().1.is_none());
        assert_eq!(route.dials.load(Ordering::Acquire), 1);

        // A socket frees: one dial, and the probe parks again.
        route.full.store(false, Ordering::Release);
        route.freed.notify_waiters();
        dials.recv().await.unwrap();
        waits.wait_for(|state| state.0 >= 2).await.unwrap();
        assert!(waits.borrow().1.is_none());
        assert_eq!(route.dials.load(Ordering::Acquire), 2);
        pool.shutdown().await;
    }

    // A route that says it has room and refuses the probe again: a socket
    // freed between that refusal and the probe hearing it is not lost, and
    // a refusal with no ring since does not spin the probe.
    #[tokio::test(start_paused = true)]
    async fn route_probe_hears_a_socket_freed_after_a_refusal_it_dialled_on_room() {
        use std::sync::atomic::AtomicUsize;
        use weaver_tunnel::pipe::{Capacity, DialError, Dialed, Dialer, Purpose, Target};
        struct Refusing {
            freed: Arc<tokio::sync::Notify>,
            dials: AtomicUsize,
            targets: tokio::sync::watch::Sender<Vec<u16>>,
        }
        #[async_trait::async_trait]
        impl Dialer for Refusing {
            fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
                None
            }
            fn leg_targets(&self) -> Option<tokio::sync::watch::Receiver<Vec<u16>>> {
                Some(self.targets.subscribe())
            }
            fn needs_probe(&self) -> bool {
                true
            }
            fn room(&self, _: &Purpose) -> std::result::Result<(), Vec<Arc<tokio::sync::Notify>>> {
                Ok(())
            }
            async fn dial(&self, _: &Target) -> std::result::Result<Dialed, DialError> {
                // The second refusal is followed by a socket freeing before
                // the probe hears the slot again.
                if self.dials.fetch_add(1, Ordering::AcqRel) == 1 {
                    self.freed.notify_waiters();
                }
                Err(DialError::AtCapacity(Capacity {
                    waits: vec![Arc::clone(&self.freed)],
                    demand: Vec::new(),
                }))
            }
            fn budget(&self) -> Duration {
                Duration::from_secs(30)
            }
            fn describe(&self) -> String {
                "refusing fixture".into()
            }
        }
        let route = Arc::new(Refusing {
            freed: Arc::default(),
            dials: AtomicUsize::new(0),
            targets: tokio::sync::watch::channel(vec![4]).0,
        });
        let mut config = test_pool_config(4);
        config.servers[0].server.tls = false;
        config.servers[0].server.dialer = Arc::new(crate::route_dialer::RouteDialer {
            inner: route.clone(),
            plan: None,
            runtime: tokio::runtime::Handle::current(),
            server: 1,
            direction: Default::default(),
            egress_controls: Arc::new(crate::transfer::ServerTransferRegistry::new()),
        });
        let pool = Arc::new(NntpPool::new(config));
        let mut waits = pool.probe_waits[0].subscribe();
        pool.start_route_probes();

        // The first refusal names a slot not heard before and the route says
        // it has room: a second dial. The slot rings after its refusal: a
        // third. The third is refused with no ring since: the probe parks.
        waits.wait_for(|state| state.0 >= 1).await.unwrap();
        assert!(waits.borrow().1.is_none());
        assert_eq!(route.dials.load(Ordering::Acquire), 3);
        pool.shutdown().await;
    }

    #[test]
    fn cold_auth_admission_fans_out_then_latches_rejection() {
        let pool = NntpPool::new(test_pool_config(4));
        let attempts = std::sync::atomic::AtomicUsize::new(0);
        let (started, starts) = std::sync::mpsc::channel();
        let release = (SyncMutex::new(false), std::sync::Condvar::new());
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    let result: Result<()> = pool.with_blocking_connect_admission(
                        ServerId(0),
                        RouteRole::Download,
                        false,
                        || {
                            attempts.fetch_add(1, Ordering::Relaxed);
                            started.send(()).unwrap();
                            let (lock, ready) = &release;
                            let _guard = ready
                                .wait_while(lock.lock().unwrap(), |open| !*open)
                                .unwrap();
                            Err(NntpError::AuthenticationRejected)
                        },
                    );
                    assert!(matches!(result, Err(NntpError::AuthenticationRejected)));
                });
            }
            let concurrent = (0..4).take_while(|_| starts.recv().is_ok()).count();
            *release.0.lock().unwrap() = true;
            release.1.notify_all();
            assert_eq!(
                concurrent, 4,
                "all cold dials must start before any finishes"
            );
        });
        assert_eq!(attempts.load(Ordering::Relaxed), 4);
        assert!(matches!(
            pool.with_blocking_connect_admission(ServerId(0), RouteRole::Download, false, || {
                panic!("latched authentication failure must prevent another dial")
            }),
            Err::<(), _>(NntpError::AuthenticationRejected)
        ));
        // A late successful sibling must not erase the rejection.
        pool.auth_admission[0].finish(&Ok(()), false);
        assert!(pool.auth_admission[0].check().is_err());
        pool.auth_admission[0].state.store(2, Ordering::Release);
        assert!(
            pool.with_blocking_connect_admission(
                ServerId(0),
                RouteRole::Download,
                false,
                || Ok(())
            )
            .is_ok()
        );
        let rebuilt = NntpPool::new(test_pool_config(4));
        assert!(
            rebuilt
                .with_blocking_connect_admission(ServerId(0), RouteRole::Download, false, || Ok(()))
                .is_ok()
        );
    }

    // A refused login latches the admission, and the siblings it turned
    // away re-arm the latch past the quarantine's deadline. The quarantine's
    // probe still dials: turned away by the latch, it would re-arm the
    // quarantine without asking the server. Logging in, it ends the latch.
    #[test]
    fn the_recovery_probe_dials_through_a_latched_login_refusal() {
        let pool = NntpPool::new(test_pool_config(4));
        let refused: Result<()> = Err(NntpError::AuthenticationFailed);
        pool.auth_admission[0].finish(&refused, false);
        assert!(matches!(
            pool.with_blocking_connect_admission(ServerId(0), RouteRole::Download, false, || {
                panic!("a latched refusal turns an ordinary dial away")
            }),
            Err::<(), _>(NntpError::AuthenticationRejected)
        ));
        let dials = std::sync::atomic::AtomicUsize::new(0);
        let refused_again =
            pool.with_blocking_connect_admission(ServerId(0), RouteRole::Download, true, || {
                dials.fetch_add(1, Ordering::Relaxed);
                Err::<(), _>(NntpError::AuthenticationFailed)
            });
        assert!(matches!(
            refused_again,
            Err(NntpError::AuthenticationFailed)
        ));
        assert_eq!(dials.load(Ordering::Relaxed), 1, "the probe dialed");
        assert!(pool.auth_admission[0].check().is_err(), "still latched");
        assert!(
            pool.with_blocking_connect_admission(ServerId(0), RouteRole::Download, true, || {
                dials.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
            .is_ok()
        );
        assert_eq!(dials.load(Ordering::Relaxed), 2);
        assert!(
            pool.with_blocking_connect_admission(
                ServerId(0),
                RouteRole::Download,
                false,
                || Ok(())
            )
            .is_ok(),
            "the probe's login ends the latch"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_dials_start_before_the_first_greeting() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = test_pool_config(4);
        config.servers[0].server.host = "127.0.0.1".into();
        config.servers[0].server.port = listener.local_addr().unwrap().port();
        config.servers[0].server.tls = false;
        let route = planned_route(&mut config);
        let pool = Arc::new(NntpPool::new(config));
        let server = tokio::spawn(async move {
            // A serialized first handshake cannot pass: the server deliberately
            // withholds every greeting until all four sockets arrive.
            let mut sockets = Vec::new();
            for _ in 0..4 {
                sockets.push(listener.accept().await.unwrap().0);
            }
            let mut sessions = tokio::task::JoinSet::new();
            for socket in sockets {
                sessions.spawn(async move {
                    let (reader, mut writer) = socket.into_split();
                    writer.write_all(b"200 ready\r\n").await.unwrap();
                    let mut lines = BufReader::new(reader).lines();
                    while let Some(line) = lines.next_line().await.unwrap() {
                        if line == "CAPABILITIES" {
                            writer
                                .write_all(b"101 capabilities\r\nVERSION 2\r\nREADER\r\n.\r\n")
                                .await
                                .unwrap();
                        } else {
                            writer.write_all(b"500 unsupported\r\n").await.unwrap();
                        }
                    }
                });
            }
            while let Some(result) = sessions.join_next().await {
                result.unwrap();
            }
        });
        let mut dials = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let pool = Arc::clone(&pool);
            dials.spawn_blocking(move || {
                crate::blocking::BlockingNntpConnection::connect(&pool.configs[0])
            });
        }
        async {
            while let Some(result) = dials.join_next().await {
                drop(result.unwrap().unwrap());
            }
            server.await.unwrap();
        }
        .await;
        // Four cold dials at once still race the addresses only once; the
        // rest dial the address that race pinned.
        let plan = route.snapshot();
        assert_eq!(plan.races_won, 1);
        assert_eq!(
            plan.pinned.map(|address| address.ip()),
            Some(std::net::IpAddr::from([127, 0, 0, 1]))
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_session_that_never_hears_a_greeting_is_booked_against_its_address() {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = test_pool_config(4);
        config.servers[0].server.host = "127.0.0.1".into();
        config.servers[0].server.port = listener.local_addr().unwrap().port();
        config.servers[0].server.tls = false;
        let route = planned_route(&mut config);
        let pool = Arc::new(NntpPool::new(config));
        let server = tokio::spawn(async move {
            // The first socket is closed unanswered; the second is greeted
            // with a refusal, which is still the server answering.
            drop(listener.accept().await.unwrap().0);
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.write_all(b"502 not today\r\n").await.unwrap();
        });
        let failures = || route.snapshot().addresses[0].consecutive_failures;

        let dial = || {
            let pool = Arc::clone(&pool);
            tokio::task::spawn_blocking(move || {
                crate::blocking::BlockingNntpConnection::connect(&pool.configs[0]).is_err()
            })
        };
        assert!(dial().await.unwrap());
        assert_eq!(failures(), 1);

        assert!(dial().await.unwrap());
        assert_eq!(failures(), 0);
        server.await.unwrap();
    }

    // Route the first server over a direct leg whose address plan the test
    // reads.
    fn planned_route(config: &mut PoolConfig) -> Arc<crate::route_dialer::AddressPlanned> {
        let route = crate::route_dialer::AddressPlanned::loopback_for_tests(
            "pool test",
            Duration::from_secs(30),
        );
        config.servers[0].server.dialer = Arc::new(crate::route_dialer::RouteDialer {
            inner: route.clone(),
            plan: Some(route.plan.clone()),
            egress_controls: Arc::new(crate::transfer::ServerTransferRegistry::new()),
            runtime: tokio::runtime::Handle::current(),
            server: 1,
            direction: Default::default(),
        });
        route
    }

    fn test_pool_config(max_per_server: usize) -> PoolConfig {
        PoolConfig {
            servers: vec![ServerPoolConfig {
                server: ServerConfig {
                    host: "news.example.com".into(),
                    port: 563,
                    tls: true,
                    ..Default::default()
                },
                max_connections: max_per_server,
                group: 0,
                ..ServerPoolConfig::default()
            }],
            max_idle_age: Duration::from_mins(5),
            health_config: HealthConfig::default(),
            reconnect_delay: Duration::from_secs(1),
            stale_check_age: Duration::from_secs(30),
        }
    }

    #[test]
    fn pool_creation() {
        let pool = NntpPool::new(test_pool_config(10));
        assert_eq!(pool.server_count(), 1);
    }

    // A give-back is spread over the servers on the tunnel in proportion to
    // what each holds there, never in list order: two servers holding 20
    // each, asked for 20, keep 10 each. The first server's work does not
    // move to the second.
    #[test]
    fn a_give_back_is_spread_over_the_servers_by_what_each_holds() {
        let mut config = test_pool_config(20);
        let mut second = test_pool_config(20).servers.remove(0);
        second.server.host = "news2.example.com".into();
        second.stable_id = StableServerId(2);
        config.servers.push(second);
        let pool = NntpPool::new(config);
        let tunnel = weaver_tunnel::pipe::DialPath {
            egress: 1,
            proxies: vec![3],
            ..Default::default()
        };
        let on = |path: &weaver_tunnel::pipe::DialPath| path.egress == 1 && path.proxies == [3];
        let mut closed = Vec::new();
        let mut slots = Vec::new();
        for budget in pool.download_sockets().take(2) {
            let (tx, rx) = std::sync::mpsc::channel::<u64>();
            for _ in 0..20 {
                let slot = budget.try_acquire().unwrap();
                slot.set_path(Some(&tunnel));
                slot.active();
                let tx = tx.clone();
                slot.idle(
                    crate::socket_budget::SocketPhase::OwnedIdle,
                    Arc::new(move |id| tx.send(id).unwrap()),
                );
                slots.push(slot);
            }
            closed.push(rx);
        }
        assert_eq!(pool.retire_idle_on(20, on, Arc::new(|| true)), (20, 20));
        let given: Vec<usize> = closed.iter().map(|rx| rx.try_iter().count()).collect();
        assert_eq!(given, [10, 10]);
    }

    // A lone side is given every byte; two sides pressing, half each.
    struct LoneOrHalves;

    impl weaver_tunnel::pipe::SocketDivider for LoneOrHalves {
        fn shares(&self, cap: u64) -> [u64; weaver_tunnel::pipe::SIDES] {
            [cap / 2, cap - cap / 2]
        }

        fn share_out(&self, cap: u64, shares: &[u64], _: &[Option<u64>], used: &[u64]) -> Vec<u64> {
            match used {
                [_, 0] => vec![cap, 0],
                [0, _] => vec![0, cap],
                _ => shares.to_vec(),
            }
        }

        fn presses(&self, used: u64, given: u64) -> bool {
            used >= given
        }
    }

    // Usenet marks busy connections to cover what it owes. The press
    // lapses, and connections whose article ended meanwhile drop their
    // marks and keep working. When the press returns usenet is woken, and
    // the answer covers the whole level again, not only what grew: the
    // marks dropped are made again. Once the marked connections close, both
    // sides hold their share.
    #[test]
    fn a_returning_press_covers_again_the_marks_a_lapse_dropped() {
        use weaver_tunnel::pipe::{
            DialPath, SessionSockets, SocketBudget, SocketClass, overhead_bytes, stream_bytes,
        };
        let peer = stream_bytes(None);
        let tunnel = Arc::new(SessionSockets::new(
            SocketBudget {
                bytes: overhead_bytes(1420) + 4 * peer + 100 * peer,
                reserve: 4 * peer,
                torrent_kept: 0,
                mtu: 1420,
            },
            Arc::new(LoneOrHalves),
        ));
        let pool = NntpPool::new(test_pool_config(100));
        let path = DialPath {
            egress: 1,
            proxies: vec![3],
            ..Default::default()
        };
        let on = |path: &DialPath| path.egress == 1 && path.proxies == [3];
        // Usenet alone fills the tunnel, then closes one that torrents take:
        // 99 busy connections on the tunnel, each with its socket.
        let mut connections = Vec::new();
        while tunnel.has_room(SocketClass::Nntp, peer) {
            let permit = tunnel.take(SocketClass::Nntp, peer).ok().flatten().unwrap();
            let slot = pool
                .route(0, RouteRole::Download)
                .sockets
                .try_acquire()
                .unwrap();
            slot.set_path(Some(&path));
            slot.active();
            connections.push((slot, permit));
        }
        assert_eq!(connections.len(), 100);
        drop(connections.pop());
        let mut peers = vec![
            tunnel
                .take(SocketClass::Torrent, peer)
                .ok()
                .flatten()
                .unwrap(),
        ];
        let owed = |tunnel: &SessionSockets| {
            usize::try_from(tunnel.owed(SocketClass::Nntp).div_ceil(peer)).unwrap()
        };
        let stands: crate::socket_budget::GiveBackStands = {
            let tunnel = Arc::clone(&tunnel);
            Arc::new(move || tunnel.owes(SocketClass::Nntp))
        };
        let press = || {
            let Err(refused) = tunnel.wait_room(SocketClass::Torrent, peer) else {
                panic!("usenet holds the room");
            };
            refused.demand.expect("crowded out")
        };

        let want = press();
        assert_eq!(tunnel.woken(), [true, false]);
        assert_eq!(owed(&tunnel), 49);
        assert_eq!(
            pool.retire_idle_on(owed(&tunnel), on, Arc::clone(&stands)),
            (49, 49)
        );

        // The press lapses; 15 marked connections end their article and
        // take the next, their marks gone.
        drop(want);
        assert!(!tunnel.owes(SocketClass::Nntp));
        for (slot, _) in &connections[..15] {
            assert!(slot.claim_reuse(), "a lapsed mark closed its connection");
        }

        // The press returns: usenet is woken and covers the level again.
        let want = press();
        assert_eq!(tunnel.woken(), [true, false], "usenet woken again");
        assert_eq!(owed(&tunnel), 49);
        assert_eq!(
            pool.retire_idle_on(owed(&tunnel), on, Arc::clone(&stands)),
            (15, 15),
            "the dropped marks are made again"
        );

        // Every connection ends its article: the marked ones close.
        connections.retain(|(slot, _)| slot.claim_reuse());
        assert_eq!(connections.len(), 50);
        assert!(!tunnel.owes(SocketClass::Nntp));
        while tunnel.has_room(SocketClass::Torrent, peer) {
            peers.push(
                tunnel
                    .take(SocketClass::Torrent, peer)
                    .ok()
                    .flatten()
                    .unwrap(),
            );
        }
        drop(want);
        assert_eq!(
            tunnel.held(SocketClass::Nntp),
            50 * peer,
            "usenet at its share"
        );
        assert_eq!(
            tunnel.held(SocketClass::Torrent),
            50 * peer,
            "torrents at theirs"
        );
    }

    // A server holding one connected socket and one still dialling owes the
    // tunnel one: the answer counts the dial as nothing, keeps the last, and
    // finds nothing to give, so usenet is marked dry. Once the dial connects
    // usenet is woken again and covers it.
    #[test]
    fn a_dial_that_connects_wakes_a_dry_usenet_again() {
        use weaver_tunnel::bridge::ConnectionOutcome;
        use weaver_tunnel::pipe::{
            DialPath, SessionSockets, SocketBudget, SocketClass, overhead_bytes, stream_bytes,
        };
        let peer = stream_bytes(None);
        let tunnel = Arc::new(SessionSockets::new(
            SocketBudget {
                bytes: overhead_bytes(1420) + 2 * peer,
                reserve: 0,
                torrent_kept: 0,
                mtu: 1420,
            },
            Arc::new(LoneOrHalves),
        ));
        let pool = NntpPool::new(test_pool_config(10));
        let path = DialPath {
            egress: 1,
            proxies: vec![3],
            ..Default::default()
        };
        let on = |path: &DialPath| path.egress == 1 && path.proxies == [3];
        let stands: crate::socket_budget::GiveBackStands = {
            let tunnel = Arc::clone(&tunnel);
            Arc::new(move || tunnel.owes(SocketClass::Nntp))
        };
        // Each socket holds its bytes from the dial, as a tunnel stream does,
        // and its outcome is told when it connects.
        let dial = || {
            let permit = tunnel.take(SocketClass::Nntp, peer).ok().flatten().unwrap();
            let outcome = Arc::new(ConnectionOutcome::default());
            outcome.on_connected(permit.connected_signal());
            let slot = pool
                .route(0, RouteRole::Download)
                .sockets
                .try_acquire()
                .unwrap();
            slot.set_path(Some(&path));
            slot.observe_outcome(Some(&outcome));
            (slot, permit, outcome)
        };
        let connected = dial();
        connected.0.active();
        let dialling = dial();

        let Err(refused) = tunnel.wait_room(SocketClass::Torrent, peer) else {
            panic!("usenet holds the room");
        };
        let _want = refused.demand.expect("crowded out");
        assert_eq!(tunnel.woken(), [true, false]);
        assert_eq!(tunnel.owed(SocketClass::Nntp), peer);
        assert_eq!(
            pool.retire_idle_on(1, on, Arc::clone(&stands)),
            (1, 0),
            "the dial counts as nothing and the last is kept"
        );
        tunnel.dry(SocketClass::Nntp);

        dialling.0.active();
        assert_eq!(tunnel.woken(), [true, false], "usenet woken again");
        assert_eq!(
            pool.retire_idle_on(1, on, Arc::clone(&stands)),
            (1, 1),
            "the connected dial is covered"
        );
        drop(connected);
    }

    // The spread keeps each server's last connection, and asks no more than
    // that floor lets go.
    #[test]
    fn a_give_back_spread_keeps_each_servers_last_connection() {
        assert_eq!(spread_give_back(20, &[20, 20]), [10, 10]);
        assert_eq!(spread_give_back(20, &[30, 10]), [15, 5]);
        assert_eq!(spread_give_back(5, &[1, 4]), [0, 3]);
        assert_eq!(spread_give_back(1, &[1]), [0]);
        assert_eq!(spread_give_back(3, &[2, 2, 2]), [1, 1, 1]);
        assert_eq!(spread_give_back(1, &[2, 3]), [0, 1]);
        assert_eq!(spread_give_back(0, &[5, 5]), [0, 0]);
    }

    #[test]
    #[should_panic(expected = "ServerPoolConfig stable_id must match its transfer control")]
    fn pool_rejects_mismatched_transfer_control_identity() {
        let registry = crate::transfer::ServerTransferRegistry::new();
        let control = registry.configure(
            crate::transfer::StableServerId(2),
            crate::transfer::ServerTransferConfig::default(),
        );
        let mut config = test_pool_config(1);
        config.servers[0].stable_id = crate::transfer::StableServerId(1);
        config.servers[0].transfer_control = Some(control);
        let _ = NntpPool::new(config);
    }

    #[test]
    fn pool_multi_server() {
        let config = PoolConfig {
            servers: vec![
                ServerPoolConfig {
                    server: ServerConfig {
                        host: "primary.example.com".into(),
                        ..Default::default()
                    },
                    max_connections: 10,
                    group: 0,
                    ..ServerPoolConfig::default()
                },
                ServerPoolConfig {
                    server: ServerConfig {
                        host: "backup.example.com".into(),
                        ..Default::default()
                    },
                    max_connections: 5,
                    group: 0,
                    ..ServerPoolConfig::default()
                },
            ],
            max_idle_age: Duration::from_mins(5),
            health_config: HealthConfig::default(),
            reconnect_delay: Duration::from_secs(1),
            stale_check_age: Duration::from_secs(30),
        };
        let pool = NntpPool::new(config);
        assert_eq!(pool.server_count(), 2);
    }

    #[tokio::test]
    async fn fill_servers_exhausted_ignores_backfill_servers() {
        let config = PoolConfig {
            servers: vec![
                ServerPoolConfig {
                    server: ServerConfig {
                        host: "fill.example.com".into(),
                        ..Default::default()
                    },
                    max_connections: 2,
                    group: 0,
                    ..ServerPoolConfig::default()
                },
                ServerPoolConfig {
                    server: ServerConfig {
                        host: "backfill.example.com".into(),
                        ..Default::default()
                    },
                    max_connections: 2,
                    group: 1,
                    backfill: true,
                    ..ServerPoolConfig::default()
                },
            ],
            ..PoolConfig::default()
        };
        let pool = NntpPool::new(config);
        assert!(pool.fill_servers_exhausted(crate::ServerSet::from([0])));
        assert!(!pool.fill_servers_exhausted(crate::ServerSet::EMPTY));
    }

    #[tokio::test]
    async fn pool_shutdown_idempotent() {
        let pool = NntpPool::new(test_pool_config(5));
        pool.shutdown().await;
        pool.shutdown().await;
    }

    #[test]
    fn pool_invalid_server_id() {
        let pool = NntpPool::new(test_pool_config(5));
        let result = pool.try_acquire_blocking_permit(ServerId(99));
        assert!(matches!(result, Err(NntpError::PoolExhausted)));
    }

    #[tokio::test]
    async fn health_tracker_is_created() {
        let config = PoolConfig {
            servers: vec![
                ServerPoolConfig {
                    server: ServerConfig {
                        host: "a.example.com".into(),
                        ..Default::default()
                    },
                    max_connections: 5,
                    group: 0,
                    ..ServerPoolConfig::default()
                },
                ServerPoolConfig {
                    server: ServerConfig {
                        host: "b.example.com".into(),
                        ..Default::default()
                    },
                    max_connections: 5,
                    group: 0,
                    ..ServerPoolConfig::default()
                },
            ],
            max_idle_age: Duration::from_mins(5),
            health_config: HealthConfig::default(),
            reconnect_delay: Duration::from_secs(1),
            stale_check_age: Duration::from_secs(30),
        };
        let pool = NntpPool::new(config);

        let health = pool.health().lock().await;
        // Both servers should start healthy.
        assert!(matches!(health.server(0).state(), ServerState::Healthy));
        assert!(matches!(health.server(1).state(), ServerState::Healthy));
    }

    #[test]
    fn pool_config_default() {
        let config = PoolConfig::default();
        assert!(config.servers.is_empty());
        assert_eq!(config.max_idle_age, Duration::from_mins(5));
        assert_eq!(config.reconnect_delay, Duration::from_secs(1));
        assert_eq!(config.stale_check_age, Duration::from_secs(30));
    }

    #[tokio::test]
    async fn health_exposed_via_accessor() {
        let pool = NntpPool::new(test_pool_config(5));
        let health = pool.health();
        let h = health.lock().await;
        // Server 0 should be healthy.
        let ordered = {
            drop(h);
            let mut h2 = health.lock().await;
            h2.ordered_servers()
        };
        assert_eq!(ordered, vec![0]);
    }

    #[test]
    fn server_load_initial() {
        let pool = NntpPool::new(test_pool_config(10));
        let (available, max) = pool.server_load(0);
        // No connections acquired yet, so all permits should be available.
        assert_eq!(available, 10);
        assert_eq!(max, 10);
    }

    #[test]
    fn server_load_multi_server() {
        let config = PoolConfig {
            servers: vec![
                ServerPoolConfig {
                    server: ServerConfig {
                        host: "a.example.com".into(),
                        ..Default::default()
                    },
                    max_connections: 10,
                    group: 0,
                    ..ServerPoolConfig::default()
                },
                ServerPoolConfig {
                    server: ServerConfig {
                        host: "b.example.com".into(),
                        ..Default::default()
                    },
                    max_connections: 5,
                    group: 1,
                    ..ServerPoolConfig::default()
                },
            ],
            max_idle_age: Duration::from_mins(5),
            health_config: HealthConfig::default(),
            reconnect_delay: Duration::from_secs(1),
            stale_check_age: Duration::from_secs(30),
        };
        let pool = NntpPool::new(config);

        let (avail0, max0) = pool.server_load(0);
        assert_eq!(avail0, 10);
        assert_eq!(max0, 10);

        let (avail1, max1) = pool.server_load(1);
        assert_eq!(avail1, 5);
        assert_eq!(max1, 5);
    }

    #[tokio::test]
    async fn body_availability_treats_saturated_server_as_eligible() {
        let pool = NntpPool::new(test_pool_config(1));
        let _permit = pool
            .try_acquire_blocking_permit(ServerId(0))
            .expect("configured lane should be acquirable");

        assert_eq!(
            pool.body_server_availability(crate::ServerSet::EMPTY, crate::ServerSet::EMPTY, 0)
                .await,
            BodyServerAvailability::Eligible
        );
    }

    #[tokio::test]
    async fn body_availability_respects_fill_backfill_and_health_deadlines() {
        let mut config = test_pool_config(1);
        config.servers.push(ServerPoolConfig {
            server: ServerConfig {
                host: "backup.example.com".into(),
                ..Default::default()
            },
            stable_id: StableServerId(2),
            max_connections: 1,
            backfill: true,
            ..ServerPoolConfig::default()
        });
        let pool = NntpPool::new(config);
        pool.health()
            .lock()
            .await
            .record_cooldown(0, crate::health::CooldownReason::Transport);

        assert!(matches!(
            pool.body_server_availability(crate::ServerSet::EMPTY, crate::ServerSet::EMPTY, 0).await,
            BodyServerAvailability::WaitingUntil(delay) if !delay.is_zero()
        ));
        assert_eq!(
            pool.body_server_availability(crate::ServerSet::from([0]), crate::ServerSet::EMPTY, 0)
                .await,
            BodyServerAvailability::Eligible
        );
        assert_eq!(
            pool.body_server_availability(crate::ServerSet::EMPTY, crate::ServerSet::from([0]), 0)
                .await,
            BodyServerAvailability::Eligible
        );
    }

    #[tokio::test]
    async fn body_availability_keeps_degraded_servers_and_waits_for_disabled_servers() {
        let pool = NntpPool::new(test_pool_config(1));
        {
            let mut health = pool.health().lock().await;
            for _ in 0..3 {
                health.record_failure(0, false);
            }
        }
        assert_eq!(
            pool.body_server_availability(crate::ServerSet::EMPTY, crate::ServerSet::EMPTY, 0)
                .await,
            BodyServerAvailability::Eligible
        );

        pool.health().lock().await.record_failure(0, true);
        assert!(matches!(
            pool.body_server_availability(crate::ServerSet::EMPTY, crate::ServerSet::EMPTY, 0).await,
            BodyServerAvailability::WaitingUntil(delay) if !delay.is_zero()
        ));
    }

    // Backfill fills only articles the fill servers do not have. A fill
    // server refusing this pool's credentials, a short cooldown and a
    // consecutive-failure outage all leave the backfill tier closed.
    #[tokio::test]
    async fn body_availability_never_unlocks_backfill_for_an_unavailable_fill_server() {
        let fill_plus_backfill = || {
            let mut config = test_pool_config(1);
            config.servers.push(ServerPoolConfig {
                server: ServerConfig {
                    host: "backup.example.com".into(),
                    ..Default::default()
                },
                stable_id: StableServerId(2),
                max_connections: 1,
                backfill: true,
                ..ServerPoolConfig::default()
            });
            config
        };
        let disabled = NntpPool::new(fill_plus_backfill());
        disabled.health().lock().await.record_failure(0, true);
        assert!(
            matches!(
                disabled
                    .body_server_availability(crate::ServerSet::EMPTY, crate::ServerSet::EMPTY, 0)
                    .await,
                BodyServerAvailability::WaitingUntil(_)
            ),
            "a fill server refusing credentials must not open backfill"
        );
        assert!(!disabled.fill_servers_exhausted(crate::ServerSet::EMPTY));
        assert_eq!(
            disabled
                .body_server_availability(crate::ServerSet::from([0]), crate::ServerSet::EMPTY, 0)
                .await,
            BodyServerAvailability::Eligible,
            "an article the fill server does not have still reaches backfill"
        );

        let cooling = NntpPool::new(fill_plus_backfill());
        cooling
            .health()
            .lock()
            .await
            .record_cooldown(0, crate::health::CooldownReason::Transport);
        assert!(
            matches!(
                cooling.body_server_availability(crate::ServerSet::EMPTY, crate::ServerSet::EMPTY, 0).await,
                BodyServerAvailability::WaitingUntil(delay) if !delay.is_zero()
            ),
            "a 5-10s cooldown must wait, not spill onto backfill"
        );
        assert!(
            !cooling.fill_servers_exhausted(crate::ServerSet::EMPTY),
            "CoolingDown must not open the backfill gate"
        );

        let outage = NntpPool::new(fill_plus_backfill());
        {
            let mut health = outage.health().lock().await;
            for _ in 0..HealthConfig::default().disable_threshold {
                health.record_failure(0, false);
            }
            assert!(
                matches!(
                    health.server(0).state(),
                    ServerState::Disabled {
                        reason: DisableReason::ConsecutiveFailures,
                        ..
                    }
                ),
                "test setup: server 0 must be outage-disabled"
            );
        }
        assert!(
            matches!(
                outage.body_server_availability(crate::ServerSet::EMPTY, crate::ServerSet::EMPTY, 0).await,
                BodyServerAvailability::WaitingUntil(delay) if !delay.is_zero()
            ),
            "an outage disable heals on its own and must wait, not spill onto backfill"
        );
        assert!(
            !outage.fill_servers_exhausted(crate::ServerSet::EMPTY),
            "ConsecutiveFailures must not open the backfill gate"
        );
    }

    #[tokio::test]
    async fn body_availability_reports_quota_block_without_health_deadline() {
        let stable_id = StableServerId(1);
        let registry = crate::transfer::ServerTransferRegistry::new();
        let control = registry.configure(
            stable_id,
            crate::transfer::ServerTransferConfig {
                closed: false,
                quota: Some(crate::transfer::QuotaRuntimeConfig {
                    limit_bytes: 0,
                    generation: 1,
                    retry_at: None,
                }),
                ..Default::default()
            },
        );
        let mut config = test_pool_config(1);
        config.servers[0].stable_id = stable_id;
        config.servers[0].transfer_control = Some(control);
        let pool = NntpPool::new(config);

        assert_eq!(
            pool.body_server_availability(crate::ServerSet::EMPTY, crate::ServerSet::EMPTY, 0)
                .await,
            BodyServerAvailability::Blocked
        );
    }

    #[test]
    fn over_limit_holdoff_doubles_from_thirty_seconds_to_ten_minutes() {
        assert_eq!(over_limit_holdoff(0), Duration::from_secs(30));
        assert_eq!(over_limit_holdoff(1), Duration::from_secs(30));
        assert_eq!(over_limit_holdoff(2), Duration::from_secs(60));
        assert_eq!(over_limit_holdoff(3), Duration::from_secs(120));
        assert_eq!(over_limit_holdoff(4), Duration::from_secs(240));
        assert_eq!(over_limit_holdoff(5), Duration::from_secs(480));
        assert_eq!(over_limit_holdoff(6), Duration::from_secs(600));
        assert_eq!(over_limit_holdoff(7), Duration::from_secs(600));
        assert_eq!(over_limit_holdoff(u32::MAX), Duration::from_secs(600));
    }

    // The first refusal buys a short pause; when it ends, one caller is let
    // through to ask the provider and everyone else keeps waiting on that
    // answer. A refused probe doubles the pause.
    #[test]
    fn one_probe_follows_the_holdoff_and_a_refused_probe_doubles_it() {
        let pool = NntpPool::new(test_pool_config(4));
        let before = unix_epoch_ms();
        pool.note_provider_over_limit(ServerId(0));
        let deadline = pool.over_limit_until_epoch_ms(ServerId(0)).unwrap();
        assert!(deadline >= before + 30_000 && deadline <= unix_epoch_ms() + 30_000);
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 1);
        assert!(matches!(
            pool.admit_fresh_connect(ServerId(0)),
            Err(NntpError::ServerOverLimit { until_epoch_ms }) if until_epoch_ms == deadline
        ));

        // The pause ends.
        pool.over_limit_until[0].store(unix_epoch_ms() - 1, Ordering::Release);
        assert!(!pool.is_over_limit(ServerId(0)));
        // Exactly one caller is admitted as the probe...
        assert!(pool.admit_fresh_connect(ServerId(0)).is_ok());
        // ...and the rest are held for as long as that probe may take.
        let held = pool.admit_fresh_connect(ServerId(0));
        assert!(
            matches!(held, Err(NntpError::ServerOverLimit { .. })),
            "{held:?}"
        );
        assert!(
            pool.is_over_limit(ServerId(0)),
            "a server with a probe out still reads as held off"
        );

        // The probe is refused: a longer pause, counted against the episode.
        pool.note_provider_over_limit(ServerId(0));
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 2);
        let second = pool.over_limit_until_epoch_ms(ServerId(0)).unwrap();
        assert!(second >= unix_epoch_ms() + 59_000 && second <= unix_epoch_ms() + 60_000);
        assert_eq!(pool.over_limit_episode(0).unwrap().probe_started, 0);

        // A third window is longer again.
        pool.over_limit_until[0].store(unix_epoch_ms() - 1, Ordering::Release);
        assert!(pool.admit_fresh_connect(ServerId(0)).is_ok());
        pool.note_provider_over_limit(ServerId(0));
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 3);
        let third = pool.over_limit_until_epoch_ms(ServerId(0)).unwrap();
        assert!(third >= unix_epoch_ms() + 119_000 && third <= unix_epoch_ms() + 120_000);
    }

    // The provider accepting a socket ends the episode outright: no holdoff,
    // no probe slot, and the next refusal starts again from the short pause.
    #[test]
    fn an_admitted_connect_clears_the_holdoff_and_resets_the_backoff() {
        let pool = NntpPool::new(test_pool_config(4));
        pool.note_provider_over_limit(ServerId(0));
        pool.over_limit_until[0].store(unix_epoch_ms() - 1, Ordering::Release);
        assert!(pool.admit_fresh_connect(ServerId(0)).is_ok());
        pool.note_provider_over_limit(ServerId(0));
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 2);

        pool.over_limit_until[0].store(unix_epoch_ms() - 1, Ordering::Release);
        let probe = pool.admit_fresh_connect(ServerId(0)).unwrap();
        assert!(matches!(probe, FreshConnectAdmission::Probe { .. }));
        pool.note_fresh_connect_outcome::<()>(ServerId(0), probe, &Ok(()));

        assert!(!pool.is_over_limit(ServerId(0)));
        assert_eq!(pool.over_limit_until_epoch_ms(ServerId(0)), None);
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 0);
        assert_eq!(pool.over_limit_episode(0).unwrap().probe_started, 0);
        // Two callers in a row are admitted: nothing is probing any more.
        assert!(matches!(
            pool.admit_fresh_connect(ServerId(0)),
            Ok(FreshConnectAdmission::Open)
        ));
        assert!(matches!(
            pool.admit_fresh_connect(ServerId(0)),
            Ok(FreshConnectAdmission::Open)
        ));

        // A new refusal is a new episode, back at the shortest pause.
        pool.note_provider_over_limit(ServerId(0));
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 1);
        let deadline = pool.over_limit_until_epoch_ms(ServerId(0)).unwrap();
        assert!(deadline <= unix_epoch_ms() + 30_000);
    }

    // A connect admitted while nothing was held off, that completes only
    // after a refusal has armed the holdoff, proves nothing: the provider
    // accepted it before it began refusing. The holdoff stands.
    #[test]
    fn a_connect_that_was_already_dialling_does_not_clear_a_new_holdoff() {
        let pool = NntpPool::new(test_pool_config(4));
        let admission = pool.admit_fresh_connect(ServerId(0)).unwrap();
        assert_eq!(admission, FreshConnectAdmission::Open);

        pool.note_provider_over_limit(ServerId(0));
        pool.note_fresh_connect_outcome::<()>(ServerId(0), admission, &Ok(()));

        assert!(pool.is_over_limit(ServerId(0)));
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 1);
        assert!(matches!(
            pool.admit_fresh_connect(ServerId(0)),
            Err(NntpError::ServerOverLimit { .. })
        ));

        // Its failing for any other reason frees no probe slot either: after
        // the pause the probe is still exactly one caller.
        pool.note_fresh_connect_outcome::<()>(ServerId(0), admission, &Err(NntpError::Timeout));
        pool.over_limit_until[0].store(unix_epoch_ms() - 1, Ordering::Release);
        assert!(matches!(
            pool.admit_fresh_connect(ServerId(0)),
            Ok(FreshConnectAdmission::Probe { .. })
        ));
        pool.note_fresh_connect_outcome::<()>(
            ServerId(0),
            FreshConnectAdmission::Open,
            &Err(NntpError::Timeout),
        );
        assert!(pool.admit_fresh_connect(ServerId(0)).is_err());
    }

    // A probe only settles the episode while the slot is still its own. A
    // refusal booked after it went out resets the slot and starts a longer
    // pause; the probe's late success neither clears that pause nor does
    // its late failure free the slot a later probe holds.
    #[test]
    fn a_superseded_probe_neither_clears_nor_frees_anything() {
        let pool = NntpPool::new(test_pool_config(4));
        pool.note_provider_over_limit(ServerId(0));
        pool.over_limit_until[0].store(unix_epoch_ms() - 1, Ordering::Release);
        let first = pool.admit_fresh_connect(ServerId(0)).unwrap();
        assert!(matches!(first, FreshConnectAdmission::Probe { .. }));

        // A connect that was already dialling is refused meanwhile.
        pool.note_provider_over_limit(ServerId(0));
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 2);
        let deadline = pool.over_limit_until_epoch_ms(ServerId(0)).unwrap();

        pool.note_provider_admitted(ServerId(0), first);
        assert_eq!(pool.over_limit_until_epoch_ms(ServerId(0)), Some(deadline));
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 2);

        // The pause ends and a second probe goes out; the first probe's late
        // failure report leaves that slot alone.
        pool.over_limit_until[0].store(unix_epoch_ms() - 1, Ordering::Release);
        let second = pool.admit_fresh_connect(ServerId(0)).unwrap();
        assert!(matches!(second, FreshConnectAdmission::Probe { .. }));
        pool.release_over_limit_probe(ServerId(0), first);
        assert!(pool.admit_fresh_connect(ServerId(0)).is_err());
        pool.release_over_limit_probe(ServerId(0), second);
        assert!(pool.admit_fresh_connect(ServerId(0)).is_ok());
    }

    // An episode nobody probed — the queue drained during the pause — does
    // not carry its refusal count into the next one. A refusal long after
    // the last pause ended starts again from the shortest pause.
    #[test]
    fn a_refusal_long_after_the_last_pause_starts_a_new_episode() {
        let pool = NntpPool::new(test_pool_config(4));
        pool.note_provider_over_limit(ServerId(0));
        pool.over_limit_until[0].store(unix_epoch_ms() - 1, Ordering::Release);
        assert!(pool.admit_fresh_connect(ServerId(0)).is_ok());
        pool.note_provider_over_limit(ServerId(0));
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 2);

        // The 60 s pause ended more than the longest holdoff ago.
        pool.over_limit_until[0].store(
            unix_epoch_ms() - duration_to_epoch_ms(OVER_LIMIT_HOLDOFF_MAX) - 1_000,
            Ordering::Release,
        );
        assert!(!pool.is_over_limit(ServerId(0)));
        assert!(matches!(
            pool.admit_fresh_connect(ServerId(0)),
            Ok(FreshConnectAdmission::Probe { .. })
        ));
        pool.note_provider_over_limit(ServerId(0));
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 1);
        let deadline = pool.over_limit_until_epoch_ms(ServerId(0)).unwrap();
        assert!(deadline <= unix_epoch_ms() + 30_000);
    }

    // A probe whose caller never reported back does not hold the server
    // closed for good: after the probe window another caller may ask.
    #[test]
    fn a_stale_probe_slot_is_taken_over() {
        let pool = NntpPool::new(test_pool_config(4));
        pool.note_provider_over_limit(ServerId(0));
        pool.over_limit_until[0].store(unix_epoch_ms() - 1, Ordering::Release);
        assert!(pool.admit_fresh_connect(ServerId(0)).is_ok());
        assert!(pool.admit_fresh_connect(ServerId(0)).is_err());

        pool.over_limit_episode(0).unwrap().probe_started =
            unix_epoch_ms() - duration_to_epoch_ms(OVER_LIMIT_PROBE_WINDOW) - 1;
        assert!(!pool.is_over_limit(ServerId(0)));
        assert!(pool.admit_fresh_connect(ServerId(0)).is_ok());
        assert!(pool.admit_fresh_connect(ServerId(0)).is_err());
    }

    #[test]
    fn blocking_connect_warnings_report_once_a_window_per_server() {
        let mut config = test_pool_config(4);
        config.servers.push(test_pool_config(4).servers.remove(0));
        let pool = NntpPool::new(config);

        // The first failure of a window reports itself; the rest are counted
        // and stay quiet: a server that refuses one connect refuses the next
        // dispatch pass's too.
        assert_eq!(pool.note_blocking_connect_warning(ServerId(0)), Some(0));
        assert_eq!(pool.note_blocking_connect_warning(ServerId(0)), None);
        assert_eq!(pool.note_blocking_connect_warning(ServerId(0)), None);
        // Each server has its own window.
        assert_eq!(pool.note_blocking_connect_warning(ServerId(1)), Some(0));
    }

    #[test]
    fn repeated_rejections_never_reduce_the_configured_connection_count() {
        let pool = NntpPool::new(test_pool_config(8));

        pool.note_provider_over_limit(ServerId(0));
        let first_deadline = pool.over_limit_until_epoch_ms(ServerId(0)).unwrap();
        for _ in 0..32 {
            pool.note_provider_over_limit(ServerId(0));
        }

        assert_eq!(pool.configured_connections(ServerId(0)), Some(8));
        assert_eq!(pool.server_load(0), (8, 8));
        assert_eq!(pool.fill_connection_capacity(), 8);
        // Rejections inside an armed window neither extend it nor re-report it.
        assert_eq!(
            pool.over_limit_until_epoch_ms(ServerId(0)),
            Some(first_deadline)
        );
    }

    #[tokio::test]
    async fn provider_hold_seats_only_one_probe_and_announces_its_answer() {
        use crate::recovery::ConnectionHold;
        let pool = Arc::new(NntpPool::new(test_pool_config(4)));
        let mut changes = pool.server_health_changes();
        pool.note_provider_over_limit(ServerId(0));
        changes.changed().await;
        assert_eq!(pool.new_connection_seats(0), 0);
        assert!(pool.next_connection_hold_deadline().is_some());

        pool.over_limit_until[0].store(unix_epoch_ms() - 1, Ordering::Release);
        assert_eq!(pool.connection_hold(0, true), Some(ConnectionHold::Probe));
        assert_eq!(pool.new_connection_seats(0), 1);
        let probe = pool.admit_fresh_connect(ServerId(0)).unwrap();
        changes.changed().await;
        assert_eq!(pool.new_connection_seats(0), 0);
        assert!(pool.next_connection_hold_deadline().is_some());
        assert!(pool.admit_fresh_connect(ServerId(0)).is_err());

        pool.release_over_limit_probe(ServerId(0), probe);
        changes.changed().await;
        assert_eq!(pool.new_connection_seats(0), 1);
        let probe = pool.admit_fresh_connect(ServerId(0)).unwrap();
        pool.note_provider_admitted(ServerId(0), probe);
        changes.changed().await;
        assert_eq!(pool.new_connection_seats(0), 4);
        assert_eq!(pool.next_connection_hold_deadline(), None);
    }

    // A server whose one recovery probe is out holds every new connection,
    // for a dispatcher's choice of server and for the permit path alike, and
    // only the probe's answer lifts the hold. The answer is an event a watch
    // taken before it sees: nothing has to ask again to find out.
    #[tokio::test]
    async fn a_probe_out_holds_new_connections_until_its_answer_wakes_the_watch() {
        use crate::recovery::ConnectionHold;
        let pool = Arc::new(NntpPool::new(test_pool_config(2)));
        assert_eq!(pool.connection_hold(0, true), None);

        let probe = pool.take_recovery_probe_for_test(0);
        assert_eq!(
            pool.connection_hold(0, true),
            Some(ConnectionHold::Recovery)
        );
        assert!(matches!(
            pool.try_acquire_blocking_permit_for_work(ServerId(0), true),
            Err(NntpError::ServerRecovering)
        ));
        assert_eq!(
            pool.next_connection_hold_deadline(),
            None,
            "a probe's answer is an event, not a deadline"
        );

        let mut changes = pool.server_health_changes();
        probe.answer();
        changes.changed().await;
        assert_eq!(pool.connection_hold(0, true), None);
        assert!(
            pool.try_acquire_blocking_permit_for_work(ServerId(0), true)
                .is_ok()
        );
    }

    // A probe given back unanswered lets the next demanded dial through as
    // the probe; the watch wakes on that too.
    #[tokio::test]
    async fn a_probe_given_back_wakes_the_watch_and_admits_the_next_probe() {
        use crate::recovery::ConnectionHold;
        let pool = Arc::new(NntpPool::new(test_pool_config(2)));
        let probe = pool.take_recovery_probe_for_test(0);
        let mut changes = pool.server_health_changes();
        drop(probe);
        changes.changed().await;
        assert_eq!(pool.connection_hold(0, true), Some(ConnectionHold::Probe));
        assert_eq!(pool.new_connection_seats(0), 1);
        assert_eq!(
            pool.connection_hold(0, false),
            Some(ConnectionHold::Recovery),
            "a dial no work waits on is never the probe"
        );
    }

    // The delay after a failed dial is a hold with a deadline, and the
    // deadline is what the pool reports for a waiter to sleep until.
    #[tokio::test]
    async fn a_failed_dial_holds_new_connections_until_the_reconnect_delay_ends() {
        use crate::recovery::ConnectionHold;
        let mut config = test_pool_config(2);
        config.reconnect_delay = Duration::from_secs(3600);
        let pool = NntpPool::new(config);
        let failed_at = Instant::now();
        *pool.last_connect_failure[0].lock().await = Some(failed_at);
        let until = failed_at + Duration::from_secs(3600);
        assert_eq!(
            pool.connection_hold(0, true),
            Some(ConnectionHold::Until(until))
        );
        assert_eq!(pool.next_connection_hold_deadline(), Some(until));
        assert!(matches!(
            pool.try_acquire_blocking_permit_for_work(ServerId(0), true),
            Err(NntpError::ServerRecovering)
        ));

        *pool.last_connect_failure[0].lock().await =
            failed_at.checked_sub(Duration::from_secs(7200));
        assert_eq!(pool.connection_hold(0, true), None);
        assert_eq!(pool.next_connection_hold_deadline(), None);
    }

    // A local server that greets and answers CAPABILITIES on its first
    // `served` connections, and accepts then drops every later one.
    fn spawn_dropping_server(served: usize) -> (u16, Arc<std::sync::atomic::AtomicUsize>) {
        use std::io::{BufRead, BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let accepted_by_server = Arc::clone(&accepted);
        std::thread::spawn(move || {
            for socket in listener.incoming() {
                let Ok(mut socket) = socket else { return };
                let slot = accepted_by_server.fetch_add(1, Ordering::SeqCst);
                if slot >= served {
                    drop(socket);
                    continue;
                }
                std::thread::spawn(move || {
                    if socket.write_all(b"200 ready\r\n").is_err() {
                        return;
                    }
                    let reader = BufReader::new(socket.try_clone().unwrap());
                    for line in reader.lines() {
                        let Ok(line) = line else { return };
                        let reply: &[u8] = if line == "CAPABILITIES" {
                            b"101 capabilities\r\nVERSION 2\r\nREADER\r\n.\r\n"
                        } else {
                            b"500 unsupported\r\n"
                        };
                        if socket.write_all(reply).is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (port, accepted)
    }

    fn blocking_lane_client(
        port: u16,
        max_connections: usize,
        reconnect_delay: Duration,
    ) -> (Arc<NntpPool>, crate::client::NntpClient) {
        let mut config = test_pool_config(max_connections);
        config.servers[0].server.host = "127.0.0.1".into();
        config.servers[0].server.port = port;
        config.servers[0].server.tls = false;
        config.reconnect_delay = reconnect_delay;
        let pool = Arc::new(NntpPool::new(config));
        let client = crate::client::NntpClient::from_pool(Arc::clone(&pool));
        (pool, client)
    }

    // The connection downloads use: a failed dial holds every new lane on its
    // server until the reconnect delay ends, without a socket, and once the
    // delay has passed the next lane dials again.
    #[test]
    fn a_failed_blocking_dial_holds_new_lanes_until_the_reconnect_delay_ends() {
        use crate::client::BlockingBodyLaneAcquireError;
        let (port, accepted) = spawn_dropping_server(0);
        let (pool, client) = blocking_lane_client(port, 2, Duration::from_secs(3600));

        let first = client
            .try_acquire_blocking_body_lane(&[], crate::ServerSet::EMPTY)
            .err()
            .expect("the dropped dial fails");
        assert!(
            matches!(first, BlockingBodyLaneAcquireError::Other(_)),
            "{first:?}"
        );
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        let recorded = pool.last_connect_failure[0]
            .blocking_lock()
            .expect("the failed dial records its failure");

        let held = client
            .try_acquire_blocking_body_lane(&[], crate::ServerSet::EMPTY)
            .err()
            .expect("the reconnect delay holds the next lane");
        assert!(
            matches!(held, BlockingBodyLaneAcquireError::ServerRecovering),
            "{held:?}"
        );
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            1,
            "a held lane opens no socket"
        );

        // Date the failure a full delay back rather than waiting it out.
        *pool.last_connect_failure[0].blocking_lock() =
            recorded.checked_sub(Duration::from_secs(3600));
        let next = client
            .try_acquire_blocking_body_lane(&[], crate::ServerSet::EMPTY)
            .err()
            .expect("the next dial is dropped too");
        assert!(
            matches!(next, BlockingBodyLaneAcquireError::Other(_)),
            "{next:?}"
        );
        assert_eq!(accepted.load(Ordering::SeqCst), 2);
    }

    // A dial the server accepted and then dropped is the server's health,
    // however many lanes are busy on it: it never arms the over-limit
    // holdoff, and the next lane waits the ordinary reconnect delay.
    #[test]
    fn a_dropped_blocking_dial_beside_busy_lanes_waits_the_reconnect_delay_not_the_holdoff() {
        use crate::client::BlockingBodyLaneAcquireError;
        let (port, accepted) = spawn_dropping_server(2);
        let (pool, client) = blocking_lane_client(port, 4, Duration::from_secs(3600));

        let busy: Vec<_> = (0..2)
            .map(|_| {
                client
                    .try_acquire_blocking_body_lane(&[], crate::ServerSet::EMPTY)
                    .expect("the first two connections are served")
            })
            .collect();
        assert_eq!(
            pool.route(0, RouteRole::Download)
                .sockets
                .snapshot()
                .physical,
            2
        );

        let dropped = client
            .try_acquire_blocking_body_lane(&[], crate::ServerSet::EMPTY)
            .err()
            .expect("the dropped dial must fail");
        assert!(
            matches!(
                &dropped,
                BlockingBodyLaneAcquireError::Other(NntpError::ConnectionClosed | NntpError::Io(_))
            ),
            "{dropped:?}"
        );
        assert!(!pool.is_over_limit(ServerId(0)));
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 0);
        assert!(pool.last_connect_failure[0].blocking_lock().is_some());

        let next = client
            .try_acquire_blocking_body_lane(&[], crate::ServerSet::EMPTY)
            .err()
            .expect("the reconnect delay holds the next lane");
        assert!(
            matches!(next, BlockingBodyLaneAcquireError::ServerRecovering),
            "{next:?}"
        );
        assert_eq!(accepted.load(Ordering::SeqCst), 3);
        assert!(!pool.is_over_limit(ServerId(0)));
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 0);
        drop(busy);
    }

    // When the over-limit holdoff ends, lanes dial again. A dial that fails
    // on the socket is not a refusal: the probe slot is given back, so the
    // next lane dials too, and the episode's refusal count stands.
    #[test]
    fn a_blocking_lane_dials_again_once_the_over_limit_holdoff_expires() {
        use crate::client::BlockingBodyLaneAcquireError;
        let (port, accepted) = spawn_dropping_server(0);
        let (pool, client) = blocking_lane_client(port, 4, Duration::ZERO);
        pool.note_provider_over_limit(ServerId(0));

        let held = client
            .try_acquire_blocking_body_lane(&[], crate::ServerSet::EMPTY)
            .err()
            .expect("a held-off server opens no lane");
        assert!(
            matches!(
                held,
                BlockingBodyLaneAcquireError::ProviderCapacity(NntpError::ServerOverLimit { .. })
            ),
            "{held:?}"
        );
        assert_eq!(accepted.load(Ordering::SeqCst), 0);

        // Rewind the deadline instead of waiting out the window.
        pool.over_limit_until[0].store(unix_epoch_ms() - 1, Ordering::Release);
        assert!(!pool.is_over_limit(ServerId(0)));

        let probe = client
            .try_acquire_blocking_body_lane(&[], crate::ServerSet::EMPTY)
            .err()
            .expect("the dropped dial fails");
        assert!(
            matches!(probe, BlockingBodyLaneAcquireError::Other(_)),
            "{probe:?}"
        );
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        assert_eq!(pool.over_limit_episode(0).unwrap().probe_started, 0);

        let next = client
            .try_acquire_blocking_body_lane(&[], crate::ServerSet::EMPTY)
            .err()
            .expect("the next dial is dropped too");
        assert!(
            matches!(next, BlockingBodyLaneAcquireError::Other(_)),
            "{next:?}"
        );
        assert_eq!(accepted.load(Ordering::SeqCst), 2);
        assert_eq!(pool.over_limit_refusals(ServerId(0)), 1);
    }

    // A quarantined server whose deadline has lapsed, with no probe out,
    // admits one new connection, the probe, however many permits are free:
    // the dispatcher seats exactly one lease on it, not one per permit.
    #[test]
    fn a_lapsed_quarantine_seats_one_probe_not_every_free_permit() {
        use crate::recovery::ConnectionHold;
        let pool = NntpPool::new(test_pool_config(30));
        pool.recovery_gates[0].quarantine(Duration::ZERO, None);
        assert_eq!(pool.server_load(0).0, 30);
        assert_eq!(pool.connection_hold(0, true), Some(ConnectionHold::Probe));
        assert_eq!(pool.new_connection_seats(0), 1);
        assert_eq!(
            pool.connection_hold(0, false),
            Some(ConnectionHold::Recovery),
            "a dial no work waits on is never the probe"
        );
    }

    // One watch kept across waits misses no change: a probe answered while
    // nobody waits is still seen by the next wait.
    #[tokio::test]
    async fn a_kept_watch_sees_a_change_made_between_waits() {
        let pool = Arc::new(NntpPool::new(test_pool_config(2)));
        let mut changes = pool.server_health_changes();
        let probe = pool.take_recovery_probe_for_test(0);
        changes.changed().await;
        probe.answer();
        changes.changed().await;
        assert_eq!(pool.connection_hold(0, true), None);
        assert!(changes.follows(&pool));
        let other = Arc::new(NntpPool::new(test_pool_config(2)));
        assert!(!changes.follows(&other));
    }

    // A primary whose quarantine has lapsed is ranked again while its one
    // probe is out, yet takes no new connection until that probe answers. A
    // probe whose BODY hangs held every article of a job behind it: the
    // backup, one priority level down, was refused each article as
    // `HigherPriority` and nothing downloaded. While the probe is out the
    // primary is unavailable to the policy, the backup takes the work, and
    // the probe's taking wakes the watch so the next pass sees it. Once the
    // probe answers, the primary is first again.
    #[tokio::test]
    async fn a_primary_with_its_probe_out_leaves_its_work_to_the_next_level() {
        use crate::provider_policy::{ArticleEligibility, ProviderGroup};
        let server = |host: &str, group: u32| ServerPoolConfig {
            server: ServerConfig {
                host: host.into(),
                ..Default::default()
            },
            max_connections: 4,
            group,
            ..ServerPoolConfig::default()
        };
        let pool = Arc::new(NntpPool::new(PoolConfig {
            servers: vec![
                server("primary.example.com", 0),
                server("backup.example.com", 1),
            ],
            ..PoolConfig::default()
        }));
        let none = crate::ServerSet::EMPTY;
        let primary = ProviderGroup {
            backfill: false,
            priority: 0,
        };
        let backup = ProviderGroup {
            backfill: false,
            priority: 1,
        };
        let backup_answer = |pool: &NntpPool| pool.provider_policy().eligibility(1, none, none, 1);

        // A lapsed quarantine with its probe due: the primary has work for
        // the probe, and the backup still waits on it.
        pool.recovery_gates[0].quarantine(Duration::ZERO, None);
        assert_eq!(
            pool.provider_policy().eligibility(0, none, none, 1),
            ArticleEligibility::Eligible(primary)
        );
        assert_eq!(
            backup_answer(&pool),
            ArticleEligibility::HigherPriority(primary)
        );

        // The probe goes out: the watch wakes, and the backup takes the work.
        // Read as a value, not awaited, so a missing publish fails at once.
        let mut changes = pool.server_health_changes();
        changes.receiver.borrow_and_update();
        let probe = pool.take_recovery_probe_for_test(0);
        assert!(
            changes.receiver.has_changed().unwrap(),
            "the probe going out wakes the watch"
        );
        changes.receiver.borrow_and_update();
        assert_eq!(
            pool.provider_policy().eligibility(0, none, none, 1),
            ArticleEligibility::Unavailable
        );
        assert_eq!(backup_answer(&pool), ArticleEligibility::Eligible(backup));
        // The probe's own connection is past the hold: it may still issue
        // the article it was admitted for, or the probe could never answer
        // and the primary would never come back.
        assert_eq!(
            pool.provider_policy_on_connection(0, true)
                .eligibility(0, none, none, 1),
            ArticleEligibility::Eligible(primary)
        );
        // Any other connection to the primary is held with it.
        assert_eq!(
            pool.provider_policy_on_connection(0, false)
                .eligibility(0, none, none, 1),
            ArticleEligibility::Unavailable
        );
        assert_eq!(
            pool.provider_policy_on_connection(1, false)
                .eligibility(1, none, none, 1),
            ArticleEligibility::Eligible(backup)
        );

        // The probe answers: the primary is first again.
        probe.answer();
        assert!(
            changes.receiver.has_changed().unwrap(),
            "the probe's answer wakes the watch"
        );
        assert_eq!(
            pool.provider_policy().eligibility(0, none, none, 1),
            ArticleEligibility::Eligible(primary)
        );
        assert_eq!(
            backup_answer(&pool),
            ArticleEligibility::HigherPriority(primary)
        );

        // A quarantine before its deadline holds every connection: the
        // backup takes the work then too.
        pool.recovery_gates[0].quarantine(Duration::from_hours(1), None);
        assert_eq!(backup_answer(&pool), ArticleEligibility::Eligible(backup));
    }

    // A probe admitted and given back at once because no socket was free
    // changes nothing its watchers could act on, and they hear of it once,
    // by its giving back, not once for the admission and again for that.
    #[tokio::test]
    async fn a_probe_given_back_for_want_of_a_socket_is_heard_of_once() {
        let pool = Arc::new(NntpPool::new(test_pool_config(1)));
        let held: Vec<_> =
            std::iter::from_fn(|| pool.route(0, RouteRole::Download).sockets.try_acquire())
                .collect();
        assert!(!held.is_empty(), "the server's every socket is held");
        pool.recovery_gates[0].quarantine(Duration::ZERO, None);
        let mut changes = pool.server_health_changes();
        let before = *changes.receiver.borrow_and_update();

        assert!(matches!(
            pool.try_acquire_blocking_permit_for_work(ServerId(0), true),
            Err(NntpError::PoolExhausted)
        ));

        assert_eq!(
            changes.receiver.borrow().wrapping_sub(before),
            1,
            "one change heard for the attempt"
        );
        assert_eq!(
            pool.recovery_gates[0].hold(true),
            Some(crate::recovery::ConnectionHold::Probe),
            "the probe is due again"
        );
        drop(held);
    }

    // A route that counts the times it hears a holdoff end.
    #[derive(Default)]
    struct HearsClearing(std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl weaver_tunnel::pipe::Dialer for HearsClearing {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }
        async fn dial(
            &self,
            _: &weaver_tunnel::pipe::Target,
        ) -> std::result::Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError>
        {
            Err(weaver_tunnel::pipe::DialError::Skipped(
                weaver_tunnel::Skip::NoDestination,
            ))
        }
        fn over_limit_cleared(&self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn budget(&self) -> Duration {
            Duration::from_secs(30)
        }
        fn describe(&self) -> String {
            "hears clearing".into()
        }
    }

    // A pool of one server with a download and a posting route of its own,
    // and the two routes behind them.
    fn two_route_pool(
        runtime: &tokio::runtime::Runtime,
    ) -> (NntpPool, Arc<HearsClearing>, Arc<HearsClearing>) {
        let route = |inner: Arc<HearsClearing>| {
            Arc::new(crate::route_dialer::RouteDialer {
                inner,
                plan: None,
                egress_controls: Arc::new(crate::transfer::ServerTransferRegistry::new()),
                runtime: runtime.handle().clone(),
                server: 1,
                direction: Default::default(),
            })
        };
        let (download, post) = (
            Arc::new(HearsClearing::default()),
            Arc::new(HearsClearing::default()),
        );
        let mut config = test_pool_config(2);
        config.servers[0].server.dialer = route(Arc::clone(&download));
        config.servers[0].post_dialer = Some(route(Arc::clone(&post)));
        (NntpPool::new(config), download, post)
    }

    // A pool built again for a server with a transfer control keeps the
    // posting route's sockets, as it keeps the download route's.
    #[test]
    fn a_rebuilt_pool_keeps_the_posting_routes_socket_budget() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let registry = crate::transfer::ServerTransferRegistry::new();
        let control = registry.control(StableServerId::default());
        let build = || {
            let (pool, _, _) = two_route_pool(&runtime);
            let mut config = test_pool_config(2);
            config.servers[0].server.dialer = Arc::clone(&pool.configs[0].dialer);
            config.servers[0].post_dialer = Some(Arc::clone(pool.routes[0].post_dialer()));
            config.servers[0].transfer_control = Some(Arc::clone(&control));
            NntpPool::new(config)
        };
        let first = build();
        first.note_fresh_connect_outcome_on(
            ServerId(0),
            RouteRole::Post,
            FreshConnectAdmission::Open,
            &Err::<(), _>(NntpError::TooManyConnections),
        );
        let second = build();
        let refusals =
            |pool: &NntpPool, role| pool.route_socket_snapshot(0, role).provider_refusals;
        assert_eq!(
            (
                refusals(&second, RouteRole::Post),
                refusals(&second, RouteRole::Download)
            ),
            (1, 0)
        );
        assert!(Arc::ptr_eq(
            &first.routes[0].get(RouteRole::Post).sockets,
            &second.routes[0].get(RouteRole::Post).sockets
        ));
    }

    // A provider refusing a posting connect is booked on the posting route's
    // sockets, and one refusing a download connect on the download route's.
    // The holdoff either arms is the server's.
    #[test]
    fn an_over_limit_refusal_is_booked_on_the_route_dialled() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let (pool, _, _) = two_route_pool(&runtime);
        let refusals = |role| pool.route_socket_snapshot(0, role).provider_refusals;
        let refused: Result<()> = Err(NntpError::TooManyConnections);

        pool.note_fresh_connect_outcome_on(
            ServerId(0),
            RouteRole::Post,
            FreshConnectAdmission::Open,
            &refused,
        );
        assert_eq!(
            (refusals(RouteRole::Post), refusals(RouteRole::Download)),
            (1, 0)
        );
        assert!(pool.is_over_limit(ServerId(0)), "the server is held off");

        pool.note_fresh_connect_outcome_on(
            ServerId(0),
            RouteRole::Download,
            FreshConnectAdmission::Open,
            &refused,
        );
        assert_eq!(
            (refusals(RouteRole::Post), refusals(RouteRole::Download)),
            (1, 1)
        );
        pool.note_provider_over_limit(ServerId(0));
        assert_eq!(
            (refusals(RouteRole::Post), refusals(RouteRole::Download)),
            (1, 2)
        );
    }

    // The provider's limit is one per server: a probe admitted on either
    // route ends the holdoff for both, and both routes hear it.
    #[test]
    fn an_admitted_probe_on_either_route_clears_both() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for role in [RouteRole::Post, RouteRole::Download] {
            let (pool, download, post) = two_route_pool(&runtime);
            pool.note_provider_over_limit_on(ServerId(0), role);
            pool.over_limit_until[0].store(unix_epoch_ms() - 1, Ordering::Release);
            let probe = pool.admit_fresh_connect(ServerId(0)).unwrap();
            assert!(matches!(probe, FreshConnectAdmission::Probe { .. }));
            pool.note_fresh_connect_outcome_on::<()>(ServerId(0), role, probe, &Ok(()));

            assert!(!pool.is_over_limit(ServerId(0)));
            assert_eq!(
                (
                    download.0.load(Ordering::SeqCst),
                    post.0.load(Ordering::SeqCst)
                ),
                (1, 1),
                "{role:?}"
            );
        }
    }

    // A route whose legs ask for one probe, and whose destination refuses
    // the dial.
    struct RefusingProbe {
        needed: std::sync::atomic::AtomicBool,
        targets: tokio::sync::watch::Sender<Vec<u16>>,
    }

    #[async_trait::async_trait]
    impl weaver_tunnel::pipe::Dialer for RefusingProbe {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }
        fn leg_targets(&self) -> Option<tokio::sync::watch::Receiver<Vec<u16>>> {
            Some(self.targets.subscribe())
        }
        fn needs_probe(&self) -> bool {
            self.needed.swap(false, Ordering::AcqRel)
        }
        async fn dial(
            &self,
            _: &weaver_tunnel::pipe::Target,
        ) -> std::result::Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError>
        {
            Err(weaver_tunnel::pipe::DialError::Refused(
                std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
            ))
        }
        fn budget(&self) -> Duration {
            Duration::from_secs(30)
        }
        fn describe(&self) -> String {
            "refusing probe".into()
        }
    }

    // A pool of one plain server whose probing route is `own_post`'s posting
    // route of its own, or its one route. The reconnect delay outlasts the
    // test.
    fn refused_probe_pool(own_post: bool) -> Arc<NntpPool> {
        let route = Arc::new(crate::route_dialer::RouteDialer {
            inner: Arc::new(RefusingProbe {
                needed: std::sync::atomic::AtomicBool::new(true),
                targets: tokio::sync::watch::channel(vec![4]).0,
            }),
            plan: None,
            egress_controls: Arc::new(crate::transfer::ServerTransferRegistry::new()),
            runtime: tokio::runtime::Handle::current(),
            server: 1,
            direction: Default::default(),
        });
        let mut config = test_pool_config(2);
        config.reconnect_delay = Duration::from_secs(3600);
        config.servers[0].server.tls = false;
        if own_post {
            config.servers[0].post_dialer = Some(route);
        } else {
            config.servers[0].server.dialer = route;
        }
        Arc::new(NntpPool::new(config))
    }

    // A posting route of its own whose probe the destination refuses holds
    // that route's next dial, and does not cool the server for downloads:
    // its health is untouched, download dispatch sees no hold, and a
    // download dial is admitted. The same probe on a server's one route
    // books against the server, as it always has.
    #[tokio::test]
    async fn a_posting_route_probe_failure_leaves_the_server_to_downloads() {
        let pool = refused_probe_pool(true);
        let mut waits = pool.post_probe_waits[0].subscribe();
        pool.start_route_probes();
        waits.wait_for(|parked| *parked >= 1).await.unwrap();

        let health = pool.health.lock().await;
        assert_eq!(health.server(0).failure_count, 0);
        assert!(matches!(health.server(0).state(), ServerState::Healthy));
        drop(health);
        assert!(pool.connection_hold(0, true).is_none());
        assert!(matches!(
            pool.try_acquire_blocking_permit_uncontended(ServerId(0), true, RouteRole::Download),
            Some(Ok(_))
        ));
        assert!(matches!(
            pool.try_acquire_blocking_permit_uncontended(ServerId(0), true, RouteRole::Post),
            Some(Err(NntpError::ServerRecovering))
        ));
        pool.shutdown().await;

        let pool = refused_probe_pool(false);
        let mut waits = pool.probe_waits[0].subscribe();
        pool.start_route_probes();
        waits.wait_for(|parked| parked.0 >= 1).await.unwrap();
        assert_eq!(pool.health.lock().await.server(0).failure_count, 1);
        assert!(matches!(
            pool.connection_hold(0, true),
            Some(crate::recovery::ConnectionHold::Until(_))
        ));
        for role in [RouteRole::Download, RouteRole::Post] {
            assert!(matches!(
                pool.try_acquire_blocking_permit_uncontended(ServerId(0), true, role),
                Some(Err(NntpError::ServerRecovering))
            ));
        }
        pool.shutdown().await;
    }
}
