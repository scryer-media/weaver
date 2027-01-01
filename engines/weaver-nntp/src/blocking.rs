// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::route_stream::BlockingSocket;
use std::collections::VecDeque;
#[cfg(not(rustls_tls))]
#[path = "s2n_io.rs"]
mod s2n_io;
#[cfg(not(rustls_tls))]
use std::ffi::{CStr, CString};
use std::io::{self, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpStream};
#[cfg(not(rustls_tls))]
use std::os::fd::AsRawFd;
#[cfg(not(rustls_tls))]
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[cfg(not(rustls_tls))]
use bytes::BufMut;
use bytes::BytesMut;
#[cfg(not(rustls_tls))]
use s2n_tls_sys as s2n;
use tokio_util::codec::Decoder;
use tracing::{debug, trace, warn};
use weaver_yenc::CheckpointPlan;

use crate::client::{
    BodyLaneMode, BodyLaneTraceMeta, DecodedBody, DecodedBodyCpu, DecodedBodyError, DecodedBodyIo,
    DecodedBodyTrace, FetchAttemptOutcome, FetchAttemptTrace, ProbeBatchResult,
};
use crate::codec::{NntpCodec, NntpFrame, SMALL_REPLY_LENGTH};
use crate::commands::Command;
use crate::connection::{NntpBufferProfile, ServerConfig};
use crate::error::{NntpError, Result, SoftRead};
use crate::fused_yenc::{
    FusedYencArticle, FusedYencArticleDecoder, FusedYencArticleStats, FusedYencError,
};
use crate::pool::{BlockingConnectionPermit, ServerId};
use crate::response::parse_response;
#[cfg(not(rustls_tls))]
use crate::response_fault::S2nStep;
use crate::response_fault::{ResponseFault, StreamFault, TlsFault};
use crate::tls::{
    NntpTlsBackend, RustlsSession, TLS_RECORD_PLAINTEXT, TlsCipherPreference, TransportReadStats,
    build_tls_config_with_name_mismatch_certificate, make_server_name,
    selected_blocking_tls_backend, tls_backend_for_preference,
};
use crate::transfer::{
    ActiveTransferBudget, BodyTransferAccounting, QuotaRejection, ServerTransferControl,
    StableServerId, TransferClock, active_transfer_read_timeout, active_transfer_timeout,
};
use crate::types::{ArticleId, Capabilities, Response};

mod login_text;
mod post_lane;
use login_text::without_login;
pub use post_lane::{
    BlockingPostLane, CheckMiss, POST_WRITE_FLOOR_BYTES_PER_SEC, PostDisposition, PostFailure,
    PostInFlight, PostPoint, PostVerdict, Posted, post_verdict,
};

const MIN_TIMEOUT: Duration = Duration::from_secs(1);
#[cfg(not(rustls_tls))]
const S2N_BLOCKING_IO_SLICE: Duration = Duration::from_millis(100);

fn classify_active_io_error(
    error: NntpError,
    active_timeout: bool,
    budget: Option<&ActiveTransferBudget>,
) -> NntpError {
    let timed_out = match &error {
        NntpError::Timeout => true,
        NntpError::Io(io_error) => matches!(
            io_error.kind(),
            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
        ),
        _ => false,
    };
    if active_timeout && budget.is_some_and(|budget| budget.remaining().is_zero() || timed_out) {
        active_transfer_timeout(budget.expect("active BODY budget is present"))
    } else {
        error
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct BlockingLaneStats {
    pub socket_reads: u64,
    pub socket_writes: u64,
    pub tls_recv_calls: u64,
    pub tls_send_calls: u64,
    pub body_responses: u64,
    pub decoded_articles: u64,
}

#[cfg(not(rustls_tls))]
struct BlockingS2nStream {
    conn: RawS2nConnection,
    _config: RawS2nConfig,
    // Stable address for the s2n callback contexts, even when the lane moves.
    tcp: Box<BlockingSocket>,
    // The socket timeout set at connect; a deadline write shortens it for its
    // last slice and puts it back.
    io_slice: Duration,
    stats: BlockingLaneStats,
}

// Blocking rustls transport for the owned BODY lane. Mirrors the async
// `ManualTls` read shape — large buffered ciphertext reads decrypted in bulk
// through the shared `RustlsSession` engine — so throughput economics match
// the s2n lane rather than a per-record `rustls::StreamOwned` loop.
struct BlockingManualTlsStream {
    tcp: BlockingSocket,
    session: RustlsSession,
    read_buffer: Vec<u8>,
    stats: BlockingLaneStats,
}

enum BlockingTransport {
    Plain(BlockingSocket),
    Rustls(Box<BlockingManualTlsStream>),
    #[cfg(not(rustls_tls))]
    S2n(BlockingS2nStream),
}

#[cfg(not(rustls_tls))]
struct RawS2nConfig {
    ptr: NonNull<s2n::s2n_config>,
}

#[cfg(not(rustls_tls))]
struct RawS2nConnection {
    ptr: NonNull<s2n::s2n_connection>,
}

// One BODY command written to the wire whose response has not been read yet.
struct BodyRingRequest {
    message_id: String,
    // The ring was empty when this went out, so the wait for its status line
    // is a clean round-trip sample rather than time spent queued behind
    // another article's payload.
    issued_alone: bool,
}

// What [`BlockingBodyLane::ring_issue`] did with a request.
pub enum RingIssueOutcome {
    // The command is on the ring; its response is owed.
    Issued,
    // Nothing was written and the lane is still healthy — the caller owns the
    // trace as this article's outcome and may keep reading the ring, but must
    // not issue again.
    Rejected(Box<DecodedBodyTrace>),
    // The write failed and the connection is poisoned. Everything still on the
    // ring is unanswerable.
    Failed(Box<DecodedBodyTrace>),
}

// A lane's outstanding BODY commands, driven one at a time by the caller.
//
// [`BlockingBodyLane::fetch_decoded_pipeline_with_estimates`] writes a whole
// batch and then reads it back, which empties the pipe at every batch edge:
// the last response of one batch is read before the first command of the next
// is written, so the server sits idle for a round trip. The ring lets the
// caller top the pipe up while responses are still arriving, and keep topping
// it up across a batch boundary.
#[derive(Default)]
struct BodyRing {
    outstanding: VecDeque<BodyRingRequest>,
    // Requests written but not yet pushed to the wire. Batching the flush
    // keeps a top-up of several commands in one segment, as the batch writer
    // did.
    unflushed: usize,
    // The connection faulted; nothing still on the ring will ever be answered.
    closed: bool,
    // Depth the caller last issued at, and the size of the judging window that
    // depth opens.
    current_depth: usize,
    window_depth: usize,
    window_responses: u64,
    window_clean: bool,
    // The server answered a request while a later one was already on the
    // wire, since the ring was last empty. Cleared when the ring drains.
    answered_pipelined: bool,
}

pub struct BlockingBodyLane {
    conn: BlockingNntpConnection,
    checkpoint_plan: CheckpointPlan,
    server_id: ServerId,
    stable_server_id: StableServerId,
    remote_ip: Option<IpAddr>,
    mode: BodyLaneMode,
    // Command-to-status-line wait. Only sampled when no other request was
    // outstanding, so pipelined batches cannot report it as near zero.
    latency_ewma: Option<Duration>,
    // Status-line-to-terminator wait: what the article itself cost on the
    // wire, independent of how far away the server is.
    transfer_ewma: Option<Duration>,
    // Successful responses this connection has produced. The first one is
    // cold: see [`Self::take_response_sample`].
    responses_completed: u64,
    // What the latest successful response measured, until the caller takes
    // it.
    last_sample: ResponseSample,
    soft_timeout: Duration,
    // Outstanding pipelined BODY commands, when the caller drives the lane
    // request-by-request instead of batch-by-batch.
    ring: BodyRing,
    idle_since: std::sync::Mutex<Option<Instant>>,
    // The caller's stop, when it has one. See [`Self::set_stop`].
    stop: Option<Arc<AtomicBool>>,
    _permit: BlockingConnectionPermit,
}

// The reply a session's setup was refused with: its greeting, or a reply to
// its login (`login`). The server's code and text, the connection's own login
// hidden in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetupRefusal {
    pub login: bool,
    pub code: u16,
    pub text: String,
}

thread_local! {
    // Armed by `with_setup_refusal` on this thread: the refusal a connect
    // made under it met, if any.
    static SETUP_REFUSAL: std::cell::RefCell<Option<Option<SetupRefusal>>> =
        const { std::cell::RefCell::new(None) };
}

// Run `connect` on this thread, and keep the reply a session's setup was
// refused with inside it, if one was. A connect made outside it keeps
// nothing.
pub fn with_setup_refusal<T>(connect: impl FnOnce() -> T) -> (T, Option<SetupRefusal>) {
    let outer = SETUP_REFUSAL.with(|slot| slot.replace(Some(None)));
    let result = connect();
    let refusal = SETUP_REFUSAL.with(|slot| slot.replace(outer)).flatten();
    (result, refusal)
}

// `as_user` is the name and password the connection logs in with.
fn note_setup_refusal(login: bool, code: u16, text: &str, as_user: Option<(&str, &str)>) {
    SETUP_REFUSAL.with(|slot| {
        if let Some(kept) = slot.borrow_mut().as_mut() {
            *kept = Some(SetupRefusal {
                login,
                code,
                text: without_login(text, as_user),
            });
        }
    });
}

pub struct BlockingNntpConnection {
    pub route_path: Option<weaver_tunnel::pipe::DialPath>,
    egress_control: Option<Arc<ServerTransferControl>>,
    pub(crate) route_outcome: Option<Arc<weaver_tunnel::bridge::ConnectionOutcome>>,
    transport: BlockingTransport,
    codec: NntpCodec,
    read_buf: BytesMut,
    buffer_profile: NntpBufferProfile,
    capabilities: Capabilities,
    // The configured endpoint, kept so a requirement learned here is
    // recorded against the server rather than the resolved address.
    host: String,
    port: u16,
    remote_addr: Option<SocketAddr>,
    command_timeout: Duration,
    // What [`Self::reply_budget`] reads the time from.
    reply_clock: TransferClock,
    current_group: Option<String>,
    credentials: Option<(String, String)>,
    poisoned: bool,
    // The server answered a pipelined BODY with 480, asking for a login,
    // and the socket is still framed. Nothing new may be written until every
    // reply queued behind that 480 has been read and the session has logged
    // in in place. See
    // [`Self::reauthenticate_expired_session`].
    reauth_pending: bool,
    // A 480 at a BODY was answered by logging in, and no BODY has been
    // answered on this socket since. A 480 now is the server refusing the
    // account it just took, not another request to log in.
    login_unproven: bool,
    transfer_control: Option<Arc<ServerTransferControl>>,
    body_accounting: VecDeque<BodyTransferAccounting>,
    body_activity: Option<Arc<AtomicU64>>,
    // The egress's accounting for each outstanding BODY, in step with
    // `body_accounting`. Empty when the connection has no egress control.
    egress_accounting: VecDeque<BodyTransferAccounting>,
    // Immutable geometry the next decoded article's CRC pass checkpoints at.
    // Set per fetch by the lane; never inherited from a prior job.
    checkpoint_plan: CheckpointPlan,
    // How long the last decoded article waited for its status line. The lane
    // takes this to separate distance from transfer cost.
    last_response_line_wait: Duration,
    // Command-to-status-line time of the CAPABILITIES exchange session setup
    // made, when it made one.
    capabilities_round_trip: Option<Duration>,
    // That exchange was answered with a listing (101), which `capabilities`
    // now holds.
    capabilities_listed: bool,
    // The greeting was 200 ("posting allowed") rather than 201. Recorded
    // only: RFC 3977 5.1.2 calls the distinction insufficient in practice.
    greeting_allows_posting: bool,
    // Bytes of command lines handed to the transport, over the session. A
    // posting lane charges what its commands sent to its egress's uploads.
    command_bytes_sent: u64,
    // Armed when session setup declined to select a group this caller
    // offered, because the server has never been shown to need one. See
    // [`crate::server_caps`].
    group_probe_armed: bool,
    // The recovery ticket of the lane this connection serves, told when a
    // BODY is answered. See [`crate::recovery::ConnectionHealth::answered`].
    health: Option<Arc<crate::recovery::ConnectionHealth>>,
}

impl BlockingBodyLane {
    // The caller owns attribution and generation. Replace before each
    // response so a reused connection never credits the previous lease.
    pub fn set_body_activity(&mut self, activity: Arc<AtomicU64>) {
        self.conn.body_activity = Some(activity);
    }

    // Apply the batch's immutable geometry before every decoded response, so
    // a lane reused by another job cannot carry previous checkpoint state.
    pub fn set_checkpoint_plan(&mut self, checkpoint_plan: CheckpointPlan) {
        self.checkpoint_plan = checkpoint_plan;
    }

    // Once `stop` is set, a BODY in flight ends at its next read turn with
    // [`NntpError::Stopped`] and the connection is let go, even while the
    // server is still sending: a caller that is done with the answer does
    // not wait out a slow article.
    pub fn set_stop(&mut self, stop: Arc<AtomicBool>) {
        self.stop = Some(stop);
    }

    pub fn connect(
        server_id: ServerId,
        stable_server_id: StableServerId,
        transfer_control: Option<Arc<ServerTransferControl>>,
        config: &ServerConfig,
        groups: &[String],
        soft_timeout: Duration,
        permit: BlockingConnectionPermit,
    ) -> Result<Self> {
        if transfer_control
            .as_ref()
            .is_some_and(|control| control.stable_server_id() != stable_server_id)
        {
            return Err(ResponseFault::OtherServersControl.into());
        }
        // On a pipelining server the first candidate group rides in the
        // session-setup write; `select_group` then short-circuits on it.
        let mut conn =
            BlockingNntpConnection::connect_for_group(config, groups.first().map(String::as_str))?;
        conn.set_transfer_control(transfer_control);
        conn.health = Some(Arc::clone(&permit.health_lease.0));
        permit.socket_slot.set_path(conn.route_path.as_ref());
        permit
            .socket_slot
            .observe_outcome(conn.route_outcome.as_ref());
        // A body lane only ever fetches by message-id, which RFC 3977 serves
        // without a selected group. Walking the candidate groups costs a round
        // trip each before the first article can be asked for, so it runs only
        // for a server that has proven it refuses message-id fetches with 412.
        if !conn.needs_group_prologue() {
            let remote_ip = conn.remote_ip();
            permit.socket_slot.active();
            return Ok(Self {
                conn,
                checkpoint_plan: CheckpointPlan::None,
                server_id,
                stable_server_id,
                remote_ip,
                mode: BodyLaneMode::Sequential,
                latency_ewma: None,
                transfer_ewma: None,
                responses_completed: 0,
                last_sample: ResponseSample::default(),
                soft_timeout,
                ring: BodyRing::default(),
                _permit: permit,
                idle_since: std::sync::Mutex::new(None),
                stop: None,
            });
        }
        for group in groups {
            match conn.select_group(group) {
                Ok(()) => {
                    let remote_ip = conn.remote_ip();
                    permit.socket_slot.active();
                    return Ok(Self {
                        conn,
                        checkpoint_plan: CheckpointPlan::None,
                        server_id,
                        stable_server_id,
                        remote_ip,
                        mode: BodyLaneMode::Sequential,
                        latency_ewma: None,
                        transfer_ewma: None,
                        responses_completed: 0,
                        last_sample: ResponseSample::default(),
                        soft_timeout,
                        ring: BodyRing::default(),
                        idle_since: std::sync::Mutex::new(None),
                        stop: None,
                        _permit: permit,
                    });
                }
                Err(NntpError::NoSuchGroup) => continue,
                Err(error) => return Err(error),
            }
        }

        if groups.is_empty() {
            let remote_ip = conn.remote_ip();
            permit.socket_slot.active();
            Ok(Self {
                conn,
                checkpoint_plan: CheckpointPlan::None,
                server_id,
                stable_server_id,
                remote_ip,
                mode: BodyLaneMode::Sequential,
                latency_ewma: None,
                transfer_ewma: None,
                responses_completed: 0,
                last_sample: ResponseSample::default(),
                soft_timeout,
                ring: BodyRing::default(),
                idle_since: std::sync::Mutex::new(None),
                stop: None,
                _permit: permit,
            })
        } else {
            Err(NntpError::NoSuchGroup)
        }
    }

    // Point an established lane at another job's newsgroups.
    //
    // A body lane fetches by message-id, which needs no selected group on
    // most servers, so on those this costs nothing. A server that has proven
    // it insists on one gets the same GROUP walk a fresh connect runs, on
    // the socket already open — which is the point: a job boundary no longer
    // costs the lane its connection. Call it only between leases, with no
    // BODY outstanding.
    pub fn adopt_groups(&mut self, groups: &[String]) -> Result<()> {
        if !self.conn.needs_group_prologue() || groups.is_empty() {
            return Ok(());
        }
        // A GROUP written behind an unread BODY response would read that
        // article's payload as its own status line; a poisoned socket cannot
        // be re-pointed at all. Either way the lane is not worth keeping.
        if self.conn.poisoned || !self.ring.outstanding.is_empty() || self.conn.bodies_outstanding()
        {
            return Err(NntpError::ConnectionClosed);
        }
        // Already on one of the candidates: the walk would only get there
        // after a 411 for each candidate ahead of it.
        if let Some(current) = self.conn.current_group()
            && groups.iter().any(|group| group == current)
        {
            return Ok(());
        }
        for group in groups {
            match self.conn.select_group(group) {
                Ok(()) => return Ok(()),
                Err(NntpError::NoSuchGroup) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(NntpError::NoSuchGroup)
    }

    pub fn server_id(&self) -> ServerId {
        self.server_id
    }

    pub fn stable_server_id(&self) -> StableServerId {
        self.stable_server_id
    }

    // Whether the egress this connection leaves through would turn away a
    // BODY of `requested_body_bytes` now. A connection on an egress that is
    // out of quota cannot carry work until the quota resets, while the route
    // may have other egresses that can.
    pub fn egress_quota_rejection(&self, requested_body_bytes: u64) -> Option<QuotaRejection> {
        self.conn
            .egress_transfer_control()
            .and_then(|control| control.quota_rejection_for(requested_body_bytes))
    }

    pub fn remote_ip(&self) -> Option<IpAddr> {
        self.remote_ip
    }

    pub fn mode(&self) -> BodyLaneMode {
        self.mode
    }

    pub fn latency_ewma(&self) -> Option<Duration> {
        self.latency_ewma
    }

    pub fn transfer_ewma(&self) -> Option<Duration> {
        self.transfer_ewma
    }

    pub fn supports_pipelining(&self) -> bool {
        self.conn.capabilities().supports_pipelining()
    }

    pub fn stats(&self) -> BlockingLaneStats {
        self.conn.stats()
    }

    // Whether this lane's connection can still be used or parked.
    pub fn is_healthy(&self) -> bool {
        !self.conn.poisoned
    }

    // Whether the server has closed its side of the connection.
    //
    // Inspect only between leases, through TLS where applicable. Partial
    // records remain in the transport and inspection never waits for input.
    pub fn peer_closed(&mut self) -> bool {
        if !self.ring.outstanding.is_empty() || self.conn.bodies_outstanding() {
            return false;
        }
        if !self.accepts_new_work() {
            return true;
        }
        let idle = self
            .idle_since
            .lock()
            .expect("lane idle clock poisoned")
            .map_or(Duration::ZERO, |since| since.elapsed());
        if idle >= self._permit.max_idle_age {
            return true;
        }
        if self.conn.transport.tcp().is_none() {
            return idle >= Duration::from_secs(30);
        }
        !self.conn.read_buf.is_empty() || self.conn.transport.idle_terminal()
    }

    // Free the read buffers of a lane that is waiting for work, keeping the
    // connection open. The next read allocates them again at their normal
    // size. Does nothing while a response is owed or unread bytes are held.
    pub fn release_idle_buffers(&mut self) {
        if !self.ring.outstanding.is_empty() || self.conn.bodies_outstanding() {
            return;
        }
        self.conn.release_idle_buffers();
    }

    pub fn socket_id(&self) -> u64 {
        self._permit.socket_slot.id()
    }

    pub fn mark_idle(&self, recall: Arc<dyn Fn(u64) + Send + Sync>) {
        self.idle_since
            .lock()
            .expect("lane idle clock poisoned")
            .get_or_insert_with(Instant::now);
        self._permit
            .socket_slot
            .idle(crate::socket_budget::SocketPhase::OwnedIdle, recall);
    }

    pub fn mark_active(&self) {
        *self.idle_since.lock().expect("lane idle clock poisoned") = None;
        self._permit.socket_slot.active();
    }

    pub fn is_recovery_probe(&self) -> bool {
        self._permit.health_lease.0.probing()
    }

    // Whether this lane may be kept idle between leases. See
    // [`crate::recovery::ConnectionHealth::may_rest_idle`].
    pub fn may_rest_idle(&self) -> bool {
        self._permit.health_lease.0.may_rest_idle()
    }

    pub fn accepts_new_work(&self) -> bool {
        self._permit.health_lease.0.current() && self._permit.socket_slot.claim_reuse()
    }

    // Answer an existence probe on this lane's connection.
    //
    // The lane must be between leases: the ring is checked rather than
    // assumed, because a probe written behind an unread BODY response would
    // read that article's payload as its own status line.
    //
    // `inconclusive` means nothing here may be reported as a missing article
    // unless the server actually said so.
    pub fn probe_exists(&mut self, message_ids: &[String]) -> ProbeBatchResult {
        if message_ids.is_empty() {
            return ProbeBatchResult {
                exists: Vec::new(),
                inconclusive: false,
            };
        }
        if !self.ring.outstanding.is_empty() || self.conn.bodies_outstanding() || self.conn.poisoned
        {
            return ProbeBatchResult {
                exists: vec![false; message_ids.len()],
                inconclusive: true,
            };
        }
        match self.conn.probe_exists(message_ids) {
            Ok(exists) => ProbeBatchResult {
                exists,
                inconclusive: false,
            },
            Err(error) => {
                debug!(
                    server = self.server_id.0,
                    error = %error,
                    batch = message_ids.len(),
                    "owned lane could not settle an existence probe"
                );
                ProbeBatchResult {
                    exists: vec![false; message_ids.len()],
                    inconclusive: true,
                }
            }
        }
    }

    pub fn fetch_decoded_sequential(&mut self, message_id: &str) -> DecodedBodyTrace {
        self.fetch_decoded_sequential_with_estimate(message_id, 0)
    }

    pub fn fetch_decoded_sequential_with_estimate(
        &mut self,
        message_id: &str,
        estimated_body_bytes: u64,
    ) -> DecodedBodyTrace {
        self.mode = BodyLaneMode::Sequential;
        let started = Instant::now();
        let result = self.read_decoded_body(message_id, estimated_body_bytes);
        let elapsed = started.elapsed();
        let policy_elapsed = result.as_ref().map_or(elapsed, |decoded| {
            elapsed.saturating_sub(decoded.io.throttle_wait)
        });
        if result.is_ok() {
            // Nothing else was outstanding, so the status-line wait is a clean
            // latency sample.
            let latency = self.conn.take_response_line_wait().min(policy_elapsed);
            self.book_response(Some(latency), policy_elapsed.saturating_sub(latency));
        }
        self.trace_item(message_id, policy_elapsed, result)
    }

    pub fn fetch_decoded_pipeline(
        &mut self,
        message_ids: &[&str],
        max_depth: usize,
    ) -> Vec<(usize, DecodedBodyTrace, BodyLaneTraceMeta)> {
        self.fetch_decoded_pipeline_with_estimates(message_ids, &[], max_depth)
    }

    pub fn fetch_decoded_pipeline_with_estimates(
        &mut self,
        message_ids: &[&str],
        estimated_body_bytes: &[u64],
        max_depth: usize,
    ) -> Vec<(usize, DecodedBodyTrace, BodyLaneTraceMeta)> {
        self.mode = match max_depth {
            0 | 1 => BodyLaneMode::Sequential,
            depth => BodyLaneMode::Pipelined {
                depth: depth.min(u8::MAX as usize) as u8,
            },
        };

        let offered = message_ids.len().min(max_depth);
        if offered == 0 {
            return Vec::new();
        }

        let mut out = Vec::with_capacity(offered);
        let mut batch_clean = true;
        let mut requested = 0usize;
        let mut quota_rejection = None;
        let request_error = (|| {
            for (idx, message_id) in message_ids[..offered].iter().enumerate() {
                let estimate = estimated_body_bytes.get(idx).copied().unwrap_or(0);
                match self
                    .conn
                    .write_body_request_with_estimate(message_id, estimate)
                {
                    Ok(()) => requested += 1,
                    Err(NntpError::QuotaBlocked(rejection)) => {
                        quota_rejection = Some((idx, rejection));
                        break;
                    }
                    Err(error) => return Err(error),
                }
            }
            if requested > 0 {
                self.conn.flush_commands()
            } else {
                Ok(())
            }
        })();

        if let Err(error) = request_error {
            self.conn.fail_body_pipeline();
            let elapsed = Duration::ZERO;
            for (idx, message_id) in message_ids.iter().take(requested).enumerate() {
                let is_last = idx + 1 == requested;
                let trace = self.trace_item(
                    message_id,
                    elapsed,
                    Err(DecodedBodyError::Nntp(clone_nntp_error(&error))),
                );
                out.push((
                    idx,
                    trace,
                    BodyLaneTraceMeta {
                        batch_complete: is_last,
                        batch_clean: false,
                        batch_response_count: if is_last { requested as u64 } else { 0 },
                        unresolved_count: 0,
                        connection_discarded: true,
                        answered_pipelined: false,
                    },
                ));
            }
            return out;
        }

        let mut closed_early = false;
        // Every request was written before the first read, so an answer
        // with a later request still owed was read with that one on the wire.
        let mut answered_pipelined = false;
        for (idx, message_id) in message_ids.iter().take(requested).enumerate() {
            let started = Instant::now();
            let result = if closed_early {
                Err(DecodedBodyError::Nntp(NntpError::ConnectionClosed))
            } else {
                self.read_next_decoded_body()
            };
            let elapsed = started.elapsed();
            let policy_elapsed = result.as_ref().map_or(elapsed, |decoded| {
                elapsed.saturating_sub(decoded.io.throttle_wait)
            });
            if result.is_ok() {
                let response_line_wait = self.conn.take_response_line_wait().min(policy_elapsed);
                // Only the head of the batch was issued with nothing else in
                // flight; later responses are already queued behind it, so
                // their status-line wait says nothing about distance.
                self.book_response(
                    (idx == 0).then_some(response_line_wait),
                    policy_elapsed.saturating_sub(response_line_wait),
                );
            }
            // The whole batch is read: a session that expired part-way
            // through logs in again before the lane is handed back.
            let mut result = result;
            if idx + 1 == requested && !closed_early {
                self.reauthenticate_drained_session(&mut result);
            }
            if self.conn.poisoned
                || matches!(result, Err(DecodedBodyError::Nntp(ref e)) if is_connection_error(e))
            {
                closed_early = true;
            }
            let trace = self.trace_item(message_id, policy_elapsed, result);
            let kept = decoded_result_keeps_connection(&trace.result);
            batch_clean &= kept;
            answered_pipelined |= kept && !closed_early && idx + 1 < requested;
            let is_complete = closed_early || (idx + 1 == requested && quota_rejection.is_none());
            out.push((
                idx,
                trace,
                BodyLaneTraceMeta {
                    batch_complete: is_complete,
                    batch_clean: batch_clean && !closed_early,
                    batch_response_count: if is_complete { (idx + 1) as u64 } else { 0 },
                    unresolved_count: if closed_early {
                        requested.saturating_sub(idx + 1) as u64
                    } else {
                        0
                    },
                    connection_discarded: closed_early,
                    answered_pipelined,
                },
            ));
        }

        if let Some((quota_idx, source)) = quota_rejection {
            // Revalidate the tail against whichever control refused the head.
            let refusing_control = match source.scope {
                crate::transfer::TransferScope::Server => self.conn.transfer_control.clone(),
                crate::transfer::TransferScope::Egress => self.conn.egress_transfer_control(),
            };
            for (tail_idx, message_id) in
                message_ids.iter().enumerate().take(offered).skip(quota_idx)
            {
                let estimate = estimated_body_bytes.get(tail_idx).copied().unwrap_or(0);
                let error = if tail_idx == quota_idx {
                    NntpError::QuotaBlocked(source.clone())
                } else if let Some(rejection) = refusing_control
                    .as_ref()
                    .and_then(|control| control.quota_rejection_for(estimate))
                {
                    NntpError::quota_blocked(rejection)
                } else {
                    NntpError::BodyNotRequestedDueToQuota {
                        preceding_rejection: source.clone(),
                        requested_body_bytes: estimate,
                    }
                };
                let trace = self.trace_item(
                    message_id,
                    Duration::ZERO,
                    Err(DecodedBodyError::Nntp(error)),
                );
                let batch_complete = !closed_early && tail_idx + 1 == offered;
                out.push((
                    tail_idx,
                    trace,
                    BodyLaneTraceMeta {
                        batch_complete,
                        batch_clean: batch_clean && !closed_early,
                        batch_response_count: if batch_complete { requested as u64 } else { 0 },
                        unresolved_count: 0,
                        connection_discarded: closed_early,
                        answered_pipelined,
                    },
                ));
            }
        }

        out
    }

    // BODY commands written to this lane whose responses have not been read.
    pub fn ring_outstanding(&self) -> usize {
        self.ring.outstanding.len()
    }

    // The ring faulted: every request still on it is unanswerable and the
    // connection must be discarded rather than parked.
    pub fn ring_is_closed(&self) -> bool {
        self.ring.closed
    }

    // The session expired mid-batch and the replies queued behind its 480
    // are still being read. Keep reading the ring; issue nothing until the
    // lane has re-authenticated, which it does by itself once the ring is
    // empty.
    pub fn holds_new_requests(&self) -> bool {
        self.conn.reauth_pending
    }

    // Write one more BODY onto the ring at `depth`.
    //
    // The command is buffered, not flushed; [`Self::ring_read_next`] pushes it
    // before it waits, so a caller that tops the ring up by several requests
    // still spends one write on them. `depth` is the pipeline depth in force,
    // and sizes the window the lane judges its responses over.
    pub fn ring_issue(
        &mut self,
        message_id: &str,
        estimated_body_bytes: u64,
        depth: usize,
    ) -> RingIssueOutcome {
        if self.ring.closed || self.conn.poisoned {
            let trace = self.trace_item(
                message_id,
                Duration::ZERO,
                Err(DecodedBodyError::Nntp(NntpError::ConnectionClosed)),
            );
            return RingIssueOutcome::Failed(Box::new(trace));
        }
        // A caller that ignored [`Self::holds_new_requests`]. Nothing goes out
        // behind a 480 until the session has been re-authenticated, and the
        // lane is still healthy, so this article simply was not answered.
        if self.conn.reauth_pending {
            let trace = self.trace_item(
                message_id,
                Duration::ZERO,
                Err(DecodedBodyError::Nntp(NntpError::SessionExpired)),
            );
            return RingIssueOutcome::Rejected(Box::new(trace));
        }
        let depth = depth.max(1);
        self.ring.current_depth = depth;
        self.mode = match depth {
            1 => BodyLaneMode::Sequential,
            depth => BodyLaneMode::Pipelined {
                depth: depth.min(u8::MAX as usize) as u8,
            },
        };
        let issued_alone = self.ring.outstanding.is_empty();
        match self
            .conn
            .write_body_request_with_estimate(message_id, estimated_body_bytes)
        {
            Ok(()) => {}
            // The transfer budget refused this article before anything reached
            // the wire, so the ring and the connection are exactly as they
            // were and the lane stays usable.
            Err(error @ NntpError::QuotaBlocked(_)) => {
                let trace = self.trace_item(
                    message_id,
                    Duration::ZERO,
                    Err(DecodedBodyError::Nntp(error)),
                );
                return RingIssueOutcome::Rejected(Box::new(trace));
            }
            Err(error) => {
                self.conn.fail_body_pipeline();
                self.ring.closed = true;
                let trace = self.trace_item(
                    message_id,
                    Duration::ZERO,
                    Err(DecodedBodyError::Nntp(error)),
                );
                return RingIssueOutcome::Failed(Box::new(trace));
            }
        }
        self.ring.unflushed += 1;
        self.ring.outstanding.push_back(BodyRingRequest {
            message_id: message_id.to_string(),
            issued_alone,
        });
        RingIssueOutcome::Issued
    }

    // Read the response to the oldest request on the ring, or `None` when the
    // ring is empty.
    //
    // The trace meta is judged over rolling windows of the issuing depth, so
    // a caller that never lets the ring drain still gets the same
    // `batch_complete` / `batch_clean` verdicts the batch API produced per
    // batch. A fault closes the window immediately and reports everything
    // still on the ring as unresolved.
    pub fn ring_read_next(&mut self) -> Option<(DecodedBodyTrace, BodyLaneTraceMeta)> {
        let request = self.ring.outstanding.pop_front()?;
        if self.ring.unflushed > 0 && !self.ring.closed {
            self.ring.unflushed = 0;
            if let Err(error) = self.conn.flush_commands() {
                self.conn.fail_body_pipeline();
                self.ring.closed = true;
                let trace = self.trace_item(
                    &request.message_id,
                    Duration::ZERO,
                    Err(DecodedBodyError::Nntp(error)),
                );
                let meta = self.close_ring_window(false);
                return Some((trace, meta));
            }
        }
        if self.ring.window_depth == 0 {
            self.ring.window_depth = self.ring.current_depth.max(1);
            self.ring.window_clean = true;
        }

        let started = Instant::now();
        let result = if self.ring.closed {
            Err(DecodedBodyError::Nntp(NntpError::ConnectionClosed))
        } else {
            self.read_next_decoded_body()
        };
        let elapsed = started.elapsed();
        let policy_elapsed = result.as_ref().map_or(elapsed, |decoded| {
            elapsed.saturating_sub(decoded.io.throttle_wait)
        });
        if result.is_ok() {
            let response_line_wait = self.conn.take_response_line_wait().min(policy_elapsed);
            // Only a request issued into an empty ring measures distance;
            // anything issued behind another article was queued behind its
            // payload and would read as near zero.
            self.book_response(
                request.issued_alone.then_some(response_line_wait),
                policy_elapsed.saturating_sub(response_line_wait),
            );
        }
        // The last reply owed behind a 480 has been read: log in again on
        // this socket. A refusal poisons the connection, so the window below
        // closes as unhealthy and the caller discards the lane.
        let mut result = result;
        if self.ring.outstanding.is_empty() && !self.ring.closed {
            self.reauthenticate_drained_session(&mut result);
        }
        if self.conn.poisoned
            || matches!(result, Err(DecodedBodyError::Nntp(ref e)) if is_connection_error(e))
        {
            self.ring.closed = true;
        }
        let trace = self.trace_item(&request.message_id, policy_elapsed, result);
        let kept_connection = decoded_result_keeps_connection(&trace.result);
        self.ring.window_clean &= kept_connection;
        self.ring.window_responses += 1;
        // Everything still on the ring was flushed before this read, so an
        // answer read with requests still owed was read with them on the
        // wire: the server takes pipelined requests on this connection.
        if kept_connection && !self.ring.closed && !self.ring.outstanding.is_empty() {
            self.ring.answered_pipelined = true;
        }

        let meta = if self.ring.closed {
            self.close_ring_window(false)
        } else if self.ring.window_responses >= self.ring.window_depth as u64 {
            self.close_ring_window(true)
        } else {
            BodyLaneTraceMeta {
                batch_complete: false,
                batch_clean: self.ring.window_clean,
                batch_response_count: 0,
                unresolved_count: 0,
                connection_discarded: false,
                answered_pipelined: self.ring.answered_pipelined,
            }
        };
        // A drained ring starts the next run from nothing: a connection the
        // server drops while it sits idle must not inherit this run's proof.
        if self.ring.outstanding.is_empty() {
            self.ring.answered_pipelined = false;
        }
        Some((trace, meta))
    }

    // Give up on everything still outstanding. The connection is poisoned:
    // responses to those commands are still in the socket, so it can never be
    // handed back to the pool.
    pub fn ring_abandon(&mut self) -> usize {
        let dropped = self.ring.outstanding.len();
        if dropped > 0 || self.ring.unflushed > 0 {
            self.conn.fail_body_pipeline();
        }
        self.ring.outstanding.clear();
        self.ring.unflushed = 0;
        self.ring.closed = true;
        self.ring.window_depth = 0;
        self.ring.window_responses = 0;
        self.ring.answered_pipelined = false;
        dropped
    }

    // Log in again on a session a 480 asked to, once nothing is outstanding
    // on it, and give `result`, the reply just read, the login's refusal if
    // that reply was itself a 480 asking for it: the refusal is the answer
    // the article got, and is told to health as one. A no-op unless a 480
    // is pending.
    fn reauthenticate_drained_session(
        &mut self,
        result: &mut std::result::Result<DecodedBody, DecodedBodyError>,
    ) {
        if !self.conn.reauth_pending() || self.conn.poisoned {
            return;
        }
        let budget = ActiveTransferBudget::new(self.soft_timeout);
        match self.conn.reauthenticate_expired_session(Some(&budget)) {
            Ok(()) => debug!(
                server = self.server_id.0,
                "logged in again in place after a 480"
            ),
            Err(error) => {
                debug!(
                    server = self.server_id.0,
                    error = %error,
                    "the login a 480 asked for was not taken; dropping the connection"
                );
                if matches!(
                    result,
                    Err(DecodedBodyError::Nntp(NntpError::SessionExpired))
                ) {
                    *result = Err(DecodedBodyError::Nntp(error));
                }
            }
        }
    }

    fn close_ring_window(&mut self, healthy: bool) -> BodyLaneTraceMeta {
        let meta = BodyLaneTraceMeta {
            batch_complete: true,
            batch_clean: self.ring.window_clean && healthy,
            batch_response_count: self.ring.window_responses,
            unresolved_count: if healthy {
                0
            } else {
                self.ring.outstanding.len() as u64
            },
            connection_discarded: !healthy,
            answered_pipelined: self.ring.answered_pipelined,
        };
        self.ring.window_depth = 0;
        self.ring.window_responses = 0;
        self.ring.window_clean = true;
        meta
    }

    pub fn park(mut self) {
        // An unread response still in the socket makes QUIT meaningless: the
        // reply read back would be the tail of an article, not the server's.
        if !self.conn.bodies_outstanding()
            && self.ring.outstanding.is_empty()
            && !self.conn.poisoned
        {
            self.conn.command_timeout = self.conn.command_timeout.min(Duration::from_millis(250));
            let _ = self.conn.quit();
        } else {
            self.conn.fail_body_pipeline();
        }
    }

    fn read_decoded_body(
        &mut self,
        message_id: &str,
        estimated_body_bytes: u64,
    ) -> std::result::Result<DecodedBody, DecodedBodyError> {
        let mut budget = ActiveTransferBudget::new(self.soft_timeout).with_stop(self.stop.clone());
        self.conn.set_checkpoint_plan(self.checkpoint_plan.clone());
        match self.conn.stream_yenc_article_with_active_budget(
            message_id,
            estimated_body_bytes,
            &mut budget,
        ) {
            Ok(article) => Ok(decoded_body_from_article(article)),
            Err(FusedYencError::Yenc(error)) => {
                Err(DecodedBodyError::Decode { raw_size: 0, error })
            }
            Err(FusedYencError::Nntp(error)) => Err(DecodedBodyError::Nntp(error)),
        }
    }

    fn read_next_decoded_body(&mut self) -> std::result::Result<DecodedBody, DecodedBodyError> {
        let mut budget = ActiveTransferBudget::new(self.soft_timeout).with_stop(self.stop.clone());
        self.conn.set_checkpoint_plan(self.checkpoint_plan.clone());
        match self
            .conn
            .stream_next_yenc_article_with_active_budget(&mut budget)
        {
            Ok(article) => Ok(decoded_body_from_article(article)),
            Err(FusedYencError::Yenc(error)) => {
                Err(DecodedBodyError::Decode { raw_size: 0, error })
            }
            Err(FusedYencError::Nntp(error)) => Err(DecodedBodyError::Nntp(error)),
        }
    }

    fn trace_item(
        &self,
        message_id: &str,
        elapsed: Duration,
        result: std::result::Result<DecodedBody, DecodedBodyError>,
    ) -> DecodedBodyTrace {
        let (outcome, error) = match &result {
            Ok(_) | Err(DecodedBodyError::Decode { .. }) => (FetchAttemptOutcome::Success, None),
            Err(DecodedBodyError::Nntp(
                NntpError::ArticleNotFound
                | NntpError::NoSuchArticle { .. }
                | NntpError::NoArticleWithNumber,
            )) => (
                FetchAttemptOutcome::NotFound,
                Some("article not found".to_string()),
            ),
            Err(DecodedBodyError::Nntp(NntpError::QuotaBlocked(_))) => (
                FetchAttemptOutcome::QuotaBlocked,
                Some("server download quota blocked".to_string()),
            ),
            Err(DecodedBodyError::Nntp(NntpError::BodyNotRequestedDueToQuota { .. })) => (
                FetchAttemptOutcome::QuotaUnrequested,
                Some("BODY was not issued after quota rejection".to_string()),
            ),
            // A login a 480 asked for and the server did not take, or a 480
            // to the first BODY after it, is the server refusing the account
            // as surely as a refused login at the dial is, and health must
            // hear it as one: told as anything else, the server is never held
            // and the article is asked of it again without end.
            Err(DecodedBodyError::Nntp(error)) if error.is_credentials_refusal() => (
                FetchAttemptOutcome::AuthenticationFailure,
                Some("authentication/access failure".to_string()),
            ),
            Err(DecodedBodyError::Nntp(error)) if is_transient(error) => (
                FetchAttemptOutcome::transient(error),
                Some(error.to_string()),
            ),
            Err(other) => (
                FetchAttemptOutcome::PermanentFailure,
                Some(format!("{other:?}")),
            ),
        };
        // A transport failure on a connection whose route went away under
        // it says nothing of the server: see `ConnectionOutcome::route_lost`.
        let outcome = if outcome == FetchAttemptOutcome::TransientFailure
            && self
                .conn
                .route_outcome
                .as_ref()
                .is_some_and(|route| route.lost_route())
        {
            FetchAttemptOutcome::RouteLost
        } else {
            outcome
        };

        let path_failure = matches!(
            &result,
            Err(DecodedBodyError::Nntp(error)) if crate::pool::path_failure(error)
        );

        let result = match result {
            Err(DecodedBodyError::Nntp(
                NntpError::ArticleNotFound
                | NntpError::NoSuchArticle { .. }
                | NntpError::NoArticleWithNumber,
            )) => Err(DecodedBodyError::Nntp(NntpError::NoSuchArticle {
                message_id: message_id.to_string(),
            })),
            other => other,
        };

        DecodedBodyTrace {
            attempts: vec![FetchAttemptTrace {
                route_feedback: self.conn.route_outcome.clone(),
                connection_health: Some(Arc::clone(&self._permit.health_lease.0)),
                server_idx: self.server_id.0,
                remote_ip: self.remote_ip,
                elapsed,
                outcome,
                error,
                path_failure,
            }],
            result,
        }
    }

    // Book one successful response: its status-line wait when the request
    // went out alone, and the wire time of its article.
    //
    // The connection's first response is only recorded as the sample the
    // caller can take; it does not move the lane's averages. That response
    // carries costs no later one repeats — a session that still has to
    // re-authenticate or select a group answers its first BODY late, and a
    // socket still in slow start delivers its first article slowly — and on
    // a pipelined lane it is also the only request ever issued alone, so
    // without this rule the lane's idea of the server's distance would be
    // that one cold sample for as long as the connection lived.
    fn book_response(&mut self, latency: Option<Duration>, transfer: Duration) {
        let cold = self.responses_completed == 0;
        let settled = self.responses_completed >= SETTLED_AFTER_RESPONSES;
        self.responses_completed = self.responses_completed.saturating_add(1);
        self.last_sample = ResponseSample {
            latency,
            cold,
            settled,
        };
        if cold {
            return;
        }
        if let Some(latency) = latency {
            self.latency_ewma = Some(blend_ewma(self.latency_ewma, latency));
        }
        self.transfer_ewma = Some(blend_ewma(self.transfer_ewma, transfer));
    }

    // What the latest successful response measured, taken once. A response
    // that failed leaves nothing to take.
    pub fn take_response_sample(&mut self) -> ResponseSample {
        std::mem::take(&mut self.last_sample)
    }
}

// What one successful response on a lane measured.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResponseSample {
    // Command-to-status-line wait, present only when the request went out
    // with nothing else outstanding on the connection.
    pub latency: Option<Duration>,
    // The response was the connection's first. Its timings include setup
    // costs no later response repeats, so it describes the connection's
    // start, not the link.
    pub cold: bool,
    // The connection had already answered [`SETTLED_AFTER_RESPONSES`]
    // requests, so its congestion window has had the round trips it needs
    // to open and this response's wire rate is the address's, not the
    // socket's ramp. Implies `!cold`.
    pub settled: bool,
}

// Responses a connection answers before its wire rate is taken as the
// address's. The first response is cold; the next few are still read
// through a window that doubles each round trip, and on a link with a long
// round trip and large articles that ramp outlasts several of them.
pub const SETTLED_AFTER_RESPONSES: u64 = 4;

fn blend_ewma(current: Option<Duration>, sample: Duration) -> Duration {
    match current {
        Some(current) => current.mul_f64(0.75) + sample.mul_f64(0.25),
        None => sample,
    }
}

impl BlockingNntpConnection {
    // Declare immutable checkpoint geometry for subsequent decoded articles.
    pub fn set_checkpoint_plan(&mut self, checkpoint_plan: CheckpointPlan) {
        self.checkpoint_plan = checkpoint_plan;
    }

    // Consume the last article's status-line wait, so a lane cannot credit
    // one response's latency to the next.
    fn take_response_line_wait(&mut self) -> Duration {
        std::mem::replace(&mut self.last_response_line_wait, Duration::ZERO)
    }

    // Connect through the config's route.
    pub fn connect(config: &ServerConfig) -> Result<Self> {
        Self::connect_for_group(config, None)
    }

    // Connect and, on a server known to pipeline, select `initial_group`
    // inside the session-setup write. An unselectable group is not an
    // error here; the lane walks its candidate list afterwards.
    pub fn connect_for_group(config: &ServerConfig, initial_group: Option<&str>) -> Result<Self> {
        Self::connect_with_backend(config, None, initial_group)
    }

    // `backend_override` bypasses env/platform backend selection; tests use
    // it to exercise a specific TLS transport deterministically.
    fn connect_with_backend(
        config: &ServerConfig,
        backend_override: Option<NntpTlsBackend>,
        initial_group: Option<&str>,
    ) -> Result<Self> {
        let dialer = &config.dialer;
        let dialed = dialer.runtime.block_on(dialer.dial(config))?;
        // The route's part is done: a lane waiting behind this one for the
        // route may dial now.
        crate::route_line::routed();
        let remote_addr = dialed.stream.tcp().and_then(|s| s.peer_addr().ok());
        let socket = dialer.blocking_stream(dialed.stream, config)?;
        let mut result = Self::from_tcp(
            config,
            socket,
            remote_addr,
            backend_override,
            initial_group,
            Some(dialed.outcome),
            dialed.setup,
        );
        if let Ok(connection) = &mut result {
            connection.egress_control = Some(
                dialer
                    .egress_controls
                    .control(crate::transfer::StableServerId(dialed.path.egress)),
            );
            connection.route_path = Some(dialed.path);
        }
        result
    }

    // The TLS backend that carries this server's bytes on an owned lane.
    //
    // Total by construction, because every server is lane-served: a backend
    // that cannot build trust for this config yields to the rustls lane,
    // which verifies against the platform's webpki roots and so needs no
    // per-server trust material. That covers the s2n lane without a pinned
    // CA PEM and an environment override that does not parse. An explicit
    // `backend_override` is honoured as given — it exists so a test can pin
    // one transport, and silently swapping it would make the test meaningless.
    fn blocking_tls_backend(
        config: &ServerConfig,
        backend_override: Option<NntpTlsBackend>,
    ) -> NntpTlsBackend {
        if config.tls_name_mismatch_certificate_der.is_some() {
            return NntpTlsBackend::ManualRustls;
        }
        if let Some(backend) = backend_override {
            return backend;
        }
        let selected = selected_blocking_tls_backend().unwrap_or(NntpTlsBackend::ManualRustls);
        let backend = tls_backend_for_preference(selected, config.tls_cipher_preference);
        #[cfg(not(rustls_tls))]
        if backend == NntpTlsBackend::S2n && config.tls_ca_cert.is_none() {
            return NntpTlsBackend::ManualRustls;
        }
        backend
    }

    // Hand a connected socket to the TLS backend. The same wrapping serves
    // the implicit-TLS dial and the STARTTLS upgrade: both arrive here with a
    // socket whose next byte is the start of a handshake.
    fn wrap_tls(
        config: &ServerConfig,
        tcp: BlockingSocket,
        backend_override: Option<NntpTlsBackend>,
    ) -> Result<BlockingTransport> {
        Ok(match Self::blocking_tls_backend(config, backend_override) {
            NntpTlsBackend::ManualRustls => {
                BlockingTransport::Rustls(Box::new(BlockingManualTlsStream::connect(
                    tcp,
                    &config.host,
                    config.tls_ca_cert.as_deref(),
                    config.tls_name_mismatch_certificate_der.as_deref(),
                    config.tls_cipher_preference,
                    config.command_timeout.max(MIN_TIMEOUT),
                )?))
            }
            #[cfg(not(rustls_tls))]
            NntpTlsBackend::S2n => BlockingTransport::S2n(BlockingS2nStream::connect(
                tcp,
                &config.host,
                config.tls_ca_cert.as_deref(),
                config.command_timeout.max(MIN_TIMEOUT),
            )?),
        })
    }

    fn from_tcp(
        config: &ServerConfig,
        tcp: impl Into<BlockingSocket>,
        remote_addr: Option<SocketAddr>,
        backend_override: Option<NntpTlsBackend>,
        initial_group: Option<&str>,
        route_outcome: Option<Arc<weaver_tunnel::bridge::ConnectionOutcome>>,
        mut pipe_setup: Option<weaver_tunnel::pipe::SetupHandle>,
    ) -> Result<Self> {
        let tcp = tcp.into();
        // Implicit TLS handshakes before the greeting is read; STARTTLS keeps
        // the socket plain until the greeting has arrived and the server has
        // answered 382, and is upgraded below.
        let transport = if config.tls {
            Self::wrap_tls(config, tcp, backend_override)?
        } else {
            BlockingTransport::Plain(tcp)
        };

        let read_buf_capacity = config.buffer_profile.read_buf_capacity;
        let mut conn = Self {
            route_path: None,
            egress_control: None,
            route_outcome,
            transport,
            codec: NntpCodec::new(),
            read_buf: BytesMut::with_capacity(read_buf_capacity),
            buffer_profile: config.buffer_profile,
            capabilities: match config.pipelining {
                crate::connection::PipeliningCapability::Probe => Capabilities::default(),
                crate::connection::PipeliningCapability::Known(supports) => {
                    Capabilities::from_pipelining(supports)
                }
            },
            host: config.host.clone(),
            port: config.port,
            remote_addr,
            command_timeout: config.command_timeout.max(MIN_TIMEOUT),
            reply_clock: TransferClock::REAL,
            current_group: None,
            credentials: None,
            poisoned: false,
            reauth_pending: false,
            login_unproven: false,
            transfer_control: None,
            body_accounting: VecDeque::new(),
            body_activity: None,
            egress_accounting: VecDeque::new(),
            checkpoint_plan: CheckpointPlan::None,
            last_response_line_wait: Duration::ZERO,
            capabilities_round_trip: None,
            capabilities_listed: false,
            greeting_allows_posting: false,
            command_bytes_sent: 0,
            group_probe_armed: false,
            health: None,
        };

        // The route's setup evidence is whether the server answered over this
        // connection: a greeting that arrived is a reached server, whatever the session makes of it afterwards. A
        // session that the server drops after greeting it is not an address,
        // proxy, or pool member that fails to answer.
        let greeting = match conn.read_response() {
            Ok(greeting) => greeting,
            Err(error) => {
                if let Some(setup) = pipe_setup.take() {
                    setup.complete(false);
                }
                return Err(error);
            }
        };
        if let Some(setup) = pipe_setup.take() {
            setup.complete(true);
        }
        debug!(code = greeting.code.raw(), msg = %greeting.message, "received blocking NNTP greeting");
        let as_user = config.username.as_deref().zip(config.password.as_deref());
        match greeting.code.raw() {
            200 | 201 => conn.greeting_allows_posting = greeting.code.raw() == 200,
            400 | 502 => {
                note_setup_refusal(false, greeting.code.raw(), &greeting.message, as_user);
                return Err(
                    match NntpError::from_login_status(greeting.code, &greeting.message) {
                        // Said as the greeting, before any command: see
                        // `NntpError::GreetingAccessDenied`.
                        NntpError::AccessDenied => NntpError::GreetingAccessDenied,
                        error => error,
                    },
                );
            }
            _ => {
                note_setup_refusal(false, greeting.code.raw(), &greeting.message, as_user);
                return Err(NntpError::unexpected(greeting.code, &greeting.message));
            }
        }

        // In-band TLS upgrade, before anything that could carry credentials.
        // A 382 is the server's undertaking that the next byte it reads is a
        // ClientHello, so the plain socket moves straight into the TLS
        // backend and the framing state starts again on the other side of the
        // handshake. Everything after this — CAPABILITIES, AUTHINFO, GROUP —
        // is the ordinary post-greeting session setup, now encrypted.
        if config.starttls && matches!(conn.transport, BlockingTransport::Plain(_)) {
            let response = conn.send_command(&Command::StartTls)?;
            if response.code.raw() != 382 {
                conn.poisoned = true;
                return Err(NntpError::unexpected(response.code, &response.message));
            }
            conn.transport = match conn.transport {
                BlockingTransport::Plain(tcp) => {
                    match Self::wrap_tls(config, tcp, backend_override) {
                        Ok(transport) => transport,
                        Err(error) => {
                            // The socket went into the handshake and did not
                            // come back out; there is no plaintext session to
                            // return to.
                            return Err(error);
                        }
                    }
                }
                encrypted => encrypted,
            };
            conn.codec = NntpCodec::new();
            conn.read_buf.clear();
            debug!(host = %config.host, "blocking STARTTLS upgrade complete");
        }

        // Session setup: authentication and nothing else, unless this server
        // has proven it needs a selected group. Every command here runs before
        // the lane's first BODY can be asked for, so each one costs a full
        // round trip of the article's time to first byte — see
        // [`crate::server_caps`] for why MODE READER is never sent and GROUP is
        // learned instead of assumed.
        let requires_group =
            crate::server_caps::requires_group_selection(&config.host, config.port);
        let requested_group = initial_group.filter(|_| requires_group);
        if matches!(
            config.pipelining,
            crate::connection::PipeliningCapability::Known(true)
        ) {
            conn.pipelined_session_setup(config, requested_group)?;
        } else {
            if let (Some(user), Some(pass)) = (&config.username, &config.password) {
                let user = user.clone();
                let pass = pass.clone();
                conn.authenticate(&user, &pass)?;
                conn.credentials = Some((user, pass));
            }
            if let Some(group) = requested_group {
                let resp = conn.send_command(&Command::Group(group.to_string()))?;
                if resp.code.is_error() {
                    debug!(
                        code = resp.code.raw(),
                        group, "initial blocking GROUP not selected"
                    );
                } else {
                    conn.current_group = Some(group.to_string());
                }
            }
        }
        if matches!(
            config.pipelining,
            crate::connection::PipeliningCapability::Probe
        ) {
            conn.fetch_capabilities()?;
        }

        // Setup is over: from here the next status line answers the caller's
        // own command, and is the one that can still be about the group this
        // connection chose not to select.
        conn.group_probe_armed = initial_group.is_some() && !requires_group;

        Ok(conn)
    }

    pub fn remote_ip(&self) -> Option<IpAddr> {
        self.remote_addr.map(|addr| addr.ip())
    }

    pub fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    // Whether the greeting was 200 rather than 201. Nothing acts on it.
    pub fn greeting_allows_posting(&self) -> bool {
        self.greeting_allows_posting
    }

    // How long the CAPABILITIES command session setup sent took to answer;
    // `None` when setup sent none.
    pub fn capabilities_round_trip(&self) -> Option<Duration> {
        self.capabilities_round_trip
    }

    // Name of the negotiated TLS cipher suite, as the backend reports it;
    // `None` on plaintext.
    pub fn negotiated_cipher_suite(&self) -> Option<String> {
        match &self.transport {
            BlockingTransport::Plain(_) => None,
            BlockingTransport::Rustls(inner) => inner.session.negotiated_cipher_suite(),
            #[cfg(not(rustls_tls))]
            BlockingTransport::S2n(inner) => inner.negotiated_cipher_suite(),
        }
    }

    pub fn current_group(&self) -> Option<&str> {
        self.current_group.as_deref()
    }

    // Session setup for a server known to pipeline. AUTHINFO goes first and
    // on its own: RFC 4643 forbids pipelining it, and a provider that
    // enforces that answers the whole batch with 480s or drops the
    // connection. A GROUP this server has proven it needs then leaves in one
    // flush and is answered in order (RFC 4644) — usually there is nothing at
    // all to send, which is the point: the lane reaches its first BODY in
    // four round trips.
    fn pipelined_session_setup(
        &mut self,
        config: &ServerConfig,
        initial_group: Option<&str>,
    ) -> Result<()> {
        if let (Some(user), Some(pass)) = (&config.username, &config.password) {
            let user = user.clone();
            let pass = pass.clone();
            self.authenticate(&user, &pass)?;
            self.credentials = Some((user, pass));
        }

        let Some(group) = initial_group else {
            return Ok(());
        };

        debug!(group, "selecting the group this server insists on");
        self.write_command_frame(&Command::Group(group.to_string()))?;
        self.flush_commands()?;

        let group_resp = self.read_response()?;
        if group_resp.code.is_error() {
            debug!(
                code = group_resp.code.raw(),
                group, "pipelined blocking GROUP not selected"
            );
        } else {
            self.current_group = Some(group.to_string());
        }
        Ok(())
    }

    pub fn stats(&self) -> BlockingLaneStats {
        match &self.transport {
            BlockingTransport::Plain(_) => BlockingLaneStats::default(),
            BlockingTransport::Rustls(inner) => inner.stats,
            #[cfg(not(rustls_tls))]
            BlockingTransport::S2n(inner) => inner.stats,
        }
    }

    fn fetch_capabilities(&mut self) -> Result<()> {
        let started = Instant::now();
        let listing = self.request_capabilities()?;
        self.capabilities_round_trip = Some(started.elapsed());
        if let Some(listing) = listing {
            self.capabilities = listing;
            self.capabilities_listed = true;
        }
        Ok(())
    }

    // Ask CAPABILITIES and parse the listing. `None` when the server answers
    // with anything but a listing; the connection is in step either way.
    fn request_capabilities(&mut self) -> Result<Option<Capabilities>> {
        let budget = self.reply_budget(SoftRead::CapabilityListing);
        let resp = self
            .send_command_with_active_budget(&Command::Capabilities, Some(&budget))
            .inspect_err(|error| self.poison_on_soft_timeout(error))?;
        if resp.code.raw() != 101 {
            return Ok(None);
        }
        let data = self.read_small_block(&budget)?;
        let listing = Capabilities::parse(&data);
        trace!(caps = ?listing, "parsed blocking NNTP capabilities");
        Ok(Some(listing))
    }

    fn authenticate(&mut self, username: &str, password: &str) -> Result<()> {
        let user_resp = self.send_command(&Command::AuthInfoUser(username.to_string()))?;
        match user_resp.code.raw() {
            281 => return Ok(()),
            381 => {}
            _ => {
                note_setup_refusal(
                    true,
                    user_resp.code.raw(),
                    &user_resp.message,
                    Some((username, password)),
                );
                return Err(NntpError::from_login_status(
                    user_resp.code,
                    &user_resp.message,
                ));
            }
        }

        let pass_resp = self.send_command(&Command::AuthInfoPass(password.to_string()))?;
        match pass_resp.code.raw() {
            281 => Ok(()),
            _ => {
                note_setup_refusal(
                    true,
                    pass_resp.code.raw(),
                    &pass_resp.message,
                    Some((username, password)),
                );
                Err(NntpError::from_login_status(
                    pass_resp.code,
                    &pass_resp.message,
                ))
            }
        }
    }

    fn authenticate_with_active_budget(
        &mut self,
        username: &str,
        password: &str,
        budget: Option<&ActiveTransferBudget>,
    ) -> Result<()> {
        let user_resp = self.send_command_with_active_budget(
            &Command::AuthInfoUser(username.to_string()),
            budget,
        )?;
        match user_resp.code.raw() {
            281 => return Ok(()),
            381 => {}
            _ => {
                return Err(NntpError::from_login_status(
                    user_resp.code,
                    &user_resp.message,
                ));
            }
        }

        let pass_resp = self.send_command_with_active_budget(
            &Command::AuthInfoPass(password.to_string()),
            budget,
        )?;
        match pass_resp.code.raw() {
            281 => Ok(()),
            _ => Err(NntpError::from_login_status(
                pass_resp.code,
                &pass_resp.message,
            )),
        }
    }

    // Whether a mid-batch 480 is waiting for this session to be
    // re-authenticated. Nothing new may be written meanwhile.
    pub fn reauth_pending(&self) -> bool {
        self.reauth_pending
    }

    // Log in, on this socket, a session a 480 part-way through a batch asked
    // to. Call it only once every reply queued behind the 480
    // has been read: an AUTHINFO written earlier would be answered by one of
    // them.
    //
    // Any refusal, or a socket that goes away, poisons the connection, and
    // the refusal is returned for the caller to tell.
    pub(crate) fn reauthenticate_expired_session(
        &mut self,
        budget: Option<&ActiveTransferBudget>,
    ) -> Result<()> {
        if !self.reauth_pending || self.poisoned {
            return Ok(());
        }
        match self.log_in_for_body(budget) {
            Ok(()) => {
                self.reauth_pending = false;
                Ok(())
            }
            Err(error) => {
                self.fail_body_pipeline();
                Err(error)
            }
        }
    }

    // Log in on this socket because the server answered a BODY with 480,
    // which asks for a login whether or not an account is configured. With
    // none, the name and password sent are empty: a server that needs no
    // login takes them (281), and one that wants an account refuses them.
    // The dial never logs in without an account; only a 480 does.
    //
    // A login not taken is the server refusing the account. Any answer
    // other than a refusal, a connection limit or a busy server, and a
    // connection closed in place of an answer, is told as a refused login.
    fn log_in_for_body(&mut self, budget: Option<&ActiveTransferBudget>) -> Result<()> {
        let (user, pass) = self.credentials.clone().unwrap_or_default();
        match self.authenticate_with_active_budget(&user, &pass, budget) {
            Ok(()) => {
                // A new session need not keep the old one's group.
                self.current_group = None;
                self.login_unproven = true;
                Ok(())
            }
            Err(error)
                if error.is_credentials_refusal()
                    || matches!(
                        error,
                        NntpError::TooManyConnections | NntpError::ServiceUnavailable
                    )
                    || (is_transient(&error) && !matches!(error, NntpError::ConnectionClosed)) =>
            {
                Err(error)
            }
            Err(_) => Err(NntpError::AuthenticationFailed),
        }
    }

    fn write_command_frame(&mut self, cmd: &Command) -> Result<()> {
        self.write_command_frame_with_timeout(cmd, self.command_timeout)
    }

    fn write_command_frame_with_timeout(&mut self, cmd: &Command, timeout: Duration) -> Result<()> {
        let encoded = cmd.encode();
        self.write_bytes_with_timeout(&encoded, timeout)?;
        self.command_bytes_sent = self.command_bytes_sent.saturating_add(encoded.len() as u64);
        Ok(())
    }

    // Hand `bytes` to the transport whole, within `timeout`.
    fn write_bytes_with_timeout(&mut self, bytes: &[u8], timeout: Duration) -> Result<()> {
        self.transport.write_all(bytes, timeout).inspect_err(|_| {
            if let Some(outcome) = &self.route_outcome {
                outcome.failed();
            }
        })
    }

    // Hand `bytes` to the transport whole, before `deadline`. Each socket
    // call waits at most the time left, so a peer that takes a trickle
    // forever still ends at the deadline.
    fn write_bytes_before(&mut self, bytes: &[u8], deadline: Instant) -> Result<()> {
        self.transport
            .write_all_before(bytes, deadline)
            .inspect_err(|_| {
                if let Some(outcome) = &self.route_outcome {
                    outcome.failed();
                }
            })
    }

    fn flush_commands_before(&mut self, deadline: Instant) -> Result<()> {
        self.transport.flush_before(deadline).inspect_err(|_| {
            if let Some(outcome) = &self.route_outcome {
                outcome.failed();
            }
        })
    }

    fn write_command_frame_with_active_budget(
        &mut self,
        cmd: &Command,
        budget: Option<&ActiveTransferBudget>,
    ) -> Result<()> {
        let (timeout, active_timeout) = active_transfer_read_timeout(self.command_timeout, budget)?;
        self.write_command_frame_with_timeout(cmd, timeout)
            .map_err(|error| classify_active_io_error(error, active_timeout, budget))
    }

    pub fn flush_commands(&mut self) -> Result<()> {
        self.flush_commands_with_timeout(self.command_timeout)
    }

    fn flush_commands_with_timeout(&mut self, timeout: Duration) -> Result<()> {
        self.transport.flush(timeout).inspect_err(|_| {
            if let Some(outcome) = &self.route_outcome {
                outcome.failed();
            }
        })
    }

    fn flush_commands_with_active_budget(
        &mut self,
        budget: Option<&ActiveTransferBudget>,
    ) -> Result<()> {
        let (timeout, active_timeout) = active_transfer_read_timeout(self.command_timeout, budget)?;
        self.flush_commands_with_timeout(timeout)
            .map_err(|error| classify_active_io_error(error, active_timeout, budget))
    }

    pub fn send_command(&mut self, cmd: &Command) -> Result<Response> {
        self.write_command_frame(cmd)?;
        self.flush_commands()?;
        self.read_response()
    }

    fn send_command_with_active_budget(
        &mut self,
        cmd: &Command,
        budget: Option<&ActiveTransferBudget>,
    ) -> Result<Response> {
        self.write_command_frame_with_active_budget(cmd, budget)?;
        self.flush_commands_with_active_budget(budget)?;
        self.read_response_with_active_budget(budget)
    }

    pub fn write_body_request(&mut self, message_id: &str) -> Result<()> {
        self.write_body_request_with_estimate(message_id, 0)
    }

    pub fn write_body_request_with_estimate(
        &mut self,
        message_id: &str,
        estimated_body_bytes: u64,
    ) -> Result<()> {
        self.reserve_body(estimated_body_bytes)?;
        let cmd = Command::Body(ArticleId::MessageId(message_id.to_string()));
        if let Err(error) = self.write_command_frame(&cmd) {
            self.unreserve_last_body();
            return Err(error);
        }
        Ok(())
    }

    fn set_transfer_control(&mut self, control: Option<Arc<ServerTransferControl>>) {
        debug_assert!(self.body_accounting.is_empty());
        self.transfer_control = control;
    }

    // The egress control this connection's route leaves through, if any.
    pub(crate) fn egress_transfer_control(&self) -> Option<Arc<ServerTransferControl>> {
        self.egress_control.clone()
    }

    // Whether any BODY is admitted and not yet finished or aborted.
    fn bodies_outstanding(&self) -> bool {
        !self.body_accounting.is_empty() || !self.egress_accounting.is_empty()
    }

    // Admit one BODY against the server, then against the egress. A refusal
    // from either leaves nothing reserved and names who refused.
    fn reserve_body(&mut self, estimated_body_bytes: u64) -> Result<()> {
        if let Some(control) = &self.transfer_control {
            self.body_accounting.push_back(
                control
                    .start_body(estimated_body_bytes)
                    .map_err(NntpError::quota_blocked)?,
            );
        }
        if let Some(control) = &self.egress_control {
            match control.start_body(estimated_body_bytes) {
                Ok(accounting) => self.egress_accounting.push_back(accounting),
                Err(rejection) => {
                    if self.transfer_control.is_some() {
                        self.body_accounting.pop_back();
                    }
                    return Err(NntpError::quota_blocked(rejection));
                }
            }
        }
        Ok(())
    }

    // Undo the last `reserve_body`, for a BODY that was never sent.
    fn unreserve_last_body(&mut self) {
        if self.transfer_control.is_some() {
            self.body_accounting.pop_back();
        }
        if self.egress_control.is_some() {
            self.egress_accounting.pop_back();
        }
    }

    fn charge_active_body(&mut self, bytes: usize) -> Duration {
        if let Some(activity) = &self.body_activity {
            activity.fetch_add(bytes as u64, Ordering::Relaxed);
        }
        // Both levels are charged before either is waited on, so the read
        // waits for the later deadline: the lower of the two rates.
        let egress_charge = match (self.egress_accounting.front_mut(), &self.egress_control) {
            (Some(BodyTransferAccounting::Tracked(permit)), _) => permit.charge(bytes),
            (Some(BodyTransferAccounting::Unlimited), Some(control)) => {
                control.record_unlimited_body_bytes(bytes);
                None
            }
            (None, Some(control)) => control.charge_read(bytes),
            (_, None) => None,
        };
        let server_charge = match self.body_accounting.front_mut() {
            Some(BodyTransferAccounting::Unlimited) => {
                if let Some(control) = &self.transfer_control {
                    control.record_unlimited_body_bytes(bytes);
                }
                None
            }
            Some(BodyTransferAccounting::Tracked(permit)) => permit.charge(bytes),
            None => None,
        };
        let egress_wait = egress_charge.map_or(Duration::ZERO, |charge| charge.wait_blocking());
        let server_wait = server_charge.map_or(Duration::ZERO, |charge| charge.wait_blocking());
        // The route counts these bytes once their wait is over. A chunk is
        // read before the rate it owes is paid, so counting it on arrival
        // would put every connection's first unpaid chunk into the leg's
        // first second, ahead of the time the limit allots it.
        if let Some(outcome) = &self.route_outcome {
            outcome.read(bytes);
        }
        if let Some(BodyTransferAccounting::Tracked(permit)) = self.egress_accounting.front_mut() {
            permit.add_throttle_wait(egress_wait);
        }
        if let Some(BodyTransferAccounting::Tracked(permit)) = self.body_accounting.front_mut() {
            permit.add_throttle_wait(server_wait);
        }
        egress_wait.saturating_add(server_wait)
    }

    fn finish_active_body(&mut self) {
        if let Some(BodyTransferAccounting::Tracked(permit)) = self.body_accounting.pop_front() {
            permit.finish();
        }
        if let Some(BodyTransferAccounting::Tracked(permit)) = self.egress_accounting.pop_front() {
            permit.finish();
        }
    }

    fn abort_active_body(&mut self) {
        self.body_accounting.pop_front();
        self.egress_accounting.pop_front();
    }

    fn abort_all_bodies(&mut self) {
        self.body_accounting.clear();
        self.egress_accounting.clear();
    }

    fn fail_body_pipeline(&mut self) {
        self.poisoned = true;
        self.current_group = None;
        self.abort_all_bodies();
    }

    fn poison_on_soft_timeout(&mut self, error: &NntpError) {
        if matches!(error, NntpError::SoftTimeout { .. }) {
            if let Some(outcome) = &self.route_outcome {
                outcome.failed();
            }
            self.poisoned = true;
            self.current_group = None;
        } else if matches!(error, NntpError::Stopped) {
            // A request may be on the wire with its answer unread.
            self.poisoned = true;
            self.current_group = None;
        }
    }

    fn read_response(&mut self) -> Result<Response> {
        match self.read_frame()? {
            NntpFrame::Line(line) => {
                let response = parse_response(&line)?;
                self.observe_group_requirement(&response);
                Ok(response)
            }
            NntpFrame::MultiLineData(_) => Err(ResponseFault::BlockForLine.into()),
        }
    }

    fn read_response_with_active_budget(
        &mut self,
        budget: Option<&ActiveTransferBudget>,
    ) -> Result<Response> {
        match self.read_frame_with_active_budget(budget)? {
            NntpFrame::Line(line) => {
                let response = parse_response(&line)?;
                self.observe_group_requirement(&response);
                Ok(response)
            }
            NntpFrame::MultiLineData(_) => Err(ResponseFault::BlockForLine.into()),
        }
    }

    // Learn, from the first response after session setup, whether this server
    // insists on a selected group the connection did not select.
    //
    // 412 is the only code that can mean this, and only on a connection that
    // was offered a group and declined to spend the round trip on it. The
    // connection is poisoned rather than repaired in place: the caller's
    // command has already been refused, and a pipelined batch may have more
    // refusals behind it. Discarding the socket lets the ordinary retry open
    // a fresh one, which now selects the group — so only the first connection
    // to such a server pays for the discovery.
    fn observe_group_requirement(&mut self, response: &Response) {
        if !std::mem::take(&mut self.group_probe_armed) {
            return;
        }
        if response.code.raw() != 412 {
            return;
        }
        if crate::server_caps::note_group_required(&self.host, self.port) {
            warn!(
                host = %self.host,
                port = self.port,
                "server refuses message-id fetches without a selected group; \
                 later connections will select one"
            );
        }
        self.poisoned = true;
    }

    // Whether this server has proven it refuses message-id fetches without a
    // selected group. Lanes skip the GROUP round trip unless it has.
    pub fn needs_group_prologue(&self) -> bool {
        crate::server_caps::requires_group_selection(&self.host, self.port)
    }

    fn read_frame(&mut self) -> Result<NntpFrame> {
        loop {
            if let Some(frame) = self.codec.decode(&mut self.read_buf)? {
                return Ok(frame);
            }
            self.read_into_buffer()?;
        }
    }

    fn read_frame_with_active_budget(
        &mut self,
        budget: Option<&ActiveTransferBudget>,
    ) -> Result<NntpFrame> {
        loop {
            if let Some(budget) = budget
                && budget.remaining().is_zero()
            {
                return Err(active_transfer_timeout(budget));
            }
            if let Some(frame) = self.codec.decode(&mut self.read_buf)? {
                return Ok(frame);
            }
            let (timeout, active_timeout) =
                active_transfer_read_timeout(self.command_timeout, budget)?;
            if let Err(error) = self.read_into_buffer_with_stats_timeout(timeout) {
                return Err(classify_active_io_error(error, active_timeout, budget));
            }
        }
    }

    // The time one small reply has, its status line and its block together.
    // It is never given more for bytes that arrive, so it is a deadline.
    fn reply_budget(&self, reading: SoftRead) -> ActiveTransferBudget {
        ActiveTransferBudget::with_clock(self.reply_clock, self.command_timeout).reading(reading)
    }

    // The block of a CAPABILITIES or HEAD reply, within what is left of its
    // `budget` and [`SMALL_REPLY_LENGTH`]. A block that fails leaves the
    // socket inside it, so the connection is not used again.
    fn read_small_block(&mut self, budget: &ActiveTransferBudget) -> Result<bytes::Bytes> {
        self.codec.set_multiline(true);
        self.codec.set_raw_multiline(false);
        self.codec.set_multiline_limit(SMALL_REPLY_LENGTH);
        let frame = self.read_frame_with_active_budget(Some(budget));
        self.codec.set_multiline(false);
        self.codec.set_raw_multiline(false);
        if let Err(error) = &frame {
            self.poison_on_soft_timeout(error);
            self.fail_body_pipeline();
        }
        match frame {
            Ok(NntpFrame::MultiLineData(data)) => Ok(data.freeze()),
            Ok(NntpFrame::Line(line)) => Err(ResponseFault::LineForBlock { line }.into()),
            Err(err) => Err(err),
        }
    }

    // Existence for a batch of message-ids, on this already-open connection.
    //
    // This is what lets the health probe ride a warm owned lane instead of
    // prising a connection permit away from one and dialling its own socket:
    // that dial is TCP, TLS, greeting and AUTHINFO — about four and a half
    // round trips — paid once per probe batch, which at a hundred milliseconds
    // of distance dwarfs the batch itself.
    //
    // STAT leaves in a single pipelined write where the server supports it,
    // so the batch costs one round trip rather than one per article. Every
    // article STAT calls missing is then re-asked with HEAD, also in one
    // write, because a provider's STAT index can lag its spool. A server that
    // implements neither command cannot settle the batch, and says so with
    // [`NntpError::CommandNotRecognized`] rather than a list of false
    // missing verdicts.
    pub fn probe_exists(&mut self, message_ids: &[String]) -> Result<Vec<bool>> {
        self.probe_exists_with(message_ids, StatProof::AnyReply)
    }

    // `probe_exists`, with `proof` saying what a STAT 223 must carry to count
    // as the article found. A 223 that does not prove it is a miss, which
    // HEAD then settles as any other miss.
    pub(crate) fn probe_exists_with(
        &mut self,
        message_ids: &[String],
        proof: StatProof,
    ) -> Result<Vec<bool>> {
        self.probe_misses_with(message_ids, proof, None)
    }

    // As `probe_exists_with`, and, when `misses` is given, the status line
    // that settled each id not found (the HEAD's when HEAD was asked after
    // the STAT), by the id's place in `message_ids`.
    pub(crate) fn probe_misses_with(
        &mut self,
        message_ids: &[String],
        proof: StatProof,
        mut misses: Option<&mut Vec<CheckMiss>>,
    ) -> Result<Vec<bool>> {
        if let Some(misses) = misses.as_deref_mut() {
            misses.clear();
            misses.resize(message_ids.len(), None);
        }
        if message_ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut stat_verdict = None;
        if crate::server_caps::supports_stat(&self.host, self.port) {
            match self.stat_batch(message_ids, proof, misses.as_deref_mut()) {
                Ok(results) => stat_verdict = Some(results),
                // The server has just retired STAT, which `stat_batch` has
                // recorded. HEAD alone has to settle the batch now.
                Err(error) if reports_unsupported_command(&error) => {}
                Err(error) => return Err(error),
            }
        }

        let head_supported = crate::server_caps::supports_head(&self.host, self.port);
        let have_stat = stat_verdict.is_some();
        let mut exists = match (stat_verdict, head_supported) {
            (Some(results), _) => results,
            (None, true) => vec![false; message_ids.len()],
            (None, false) => return Err(NntpError::CommandNotRecognized),
        };
        if !head_supported {
            return Ok(exists);
        }

        let missing: Vec<&str> = message_ids
            .iter()
            .zip(&exists)
            .filter_map(|(id, found)| (!found).then_some(id.as_str()))
            .collect();
        if missing.is_empty() {
            return Ok(exists);
        }

        let mut head_misses = misses.as_ref().map(|_| vec![None; missing.len()]);
        let confirmed = match self.head_batch(&missing, head_misses.as_mut()) {
            Ok(confirmed) => confirmed,
            // HEAD is gone too. If STAT answered, its verdict is the final
            // one; if it did not, nothing here can settle the batch.
            Err(error) if reports_unsupported_command(&error) => {
                return if have_stat {
                    Ok(exists)
                } else {
                    Err(NntpError::CommandNotRecognized)
                };
            }
            Err(error) => return Err(error),
        };

        let mut confirmed = confirmed.into_iter();
        let mut head_misses = head_misses.into_iter().flatten();
        for (index, found) in exists.iter_mut().enumerate() {
            if *found {
                continue;
            }
            let head_miss = head_misses.next();
            if confirmed.next() == Some(true) {
                *found = true;
                if let Some(misses) = misses.as_deref_mut() {
                    misses[index] = None;
                }
            } else if let (Some(misses), Some(Some(reply))) = (misses.as_deref_mut(), head_miss) {
                misses[index] = Some(reply);
            }
        }
        Ok(exists)
    }

    // One pipelined STAT batch.
    fn stat_batch(
        &mut self,
        message_ids: &[String],
        proof: StatProof,
        misses: Option<&mut Vec<CheckMiss>>,
    ) -> Result<Vec<bool>> {
        let ids: Vec<&str> = message_ids.iter().map(String::as_str).collect();
        self.probe_batch(&ids, Command::Stat, misses, |conn, response, id, _| {
            conn.classify_stat_response(response, id, proof)
        })
    }

    // One pipelined HEAD batch, used to second-guess a STAT miss.
    fn head_batch(
        &mut self,
        message_ids: &[&str],
        misses: Option<&mut Vec<CheckMiss>>,
    ) -> Result<Vec<bool>> {
        self.probe_batch(
            message_ids,
            Command::Head,
            misses,
            |conn, response, _, budget| conn.classify_head_response(response, budget),
        )
    }

    // Ask `command` of every id, in one write where the server pipelines,
    // and turn each status line into a verdict with `classify`. Every reply
    // is read even after a refusal, so the socket is left exactly where the
    // next command expects it.
    //
    // A 480 asks for a login, as it does at a BODY: once every reply of the
    // batch is read, the connection logs in on the same socket (the stored
    // account, or the empty login the BODY path sends) and the ids the 480s
    // answered are asked once more. A 480 to that second asking, or to the
    // first command after an earlier 480's login, is the server refusing the
    // account it took.
    //
    // With `misses`, the status line of each id not found is kept at its
    // place.
    fn probe_batch(
        &mut self,
        message_ids: &[&str],
        command: fn(ArticleId) -> Command,
        mut misses: Option<&mut Vec<CheckMiss>>,
        mut classify: impl FnMut(
            &mut Self,
            &Response,
            &str,
            &ActiveTransferBudget,
        ) -> Result<Result<bool>>,
    ) -> Result<Vec<bool>> {
        let mut results = vec![false; message_ids.len()];
        let mut refusal = None;
        let mut asking: Vec<usize> = (0..message_ids.len()).collect();
        let mut logged_in = false;
        loop {
            let pipelined = self.capabilities.supports_pipelining();
            if pipelined {
                self.write_probe_batch(asking.iter().map(|&index| message_ids[index]), command)?;
            }
            let mut wants_login = Vec::new();
            for &index in &asking {
                if !pipelined {
                    self.write_probe_batch(std::iter::once(message_ids[index]), command)?;
                }
                let budget = self.reply_budget(SoftRead::ArticleProbe);
                let response = self
                    .read_response_with_active_budget(Some(&budget))
                    .inspect_err(|error| self.poison_on_soft_timeout(error))?;
                if response.code.raw() == 480 && !logged_in && !self.login_unproven {
                    wants_login.push(index);
                    continue;
                }
                if response.code.raw() != 480 {
                    // Any other answer: the login holds.
                    self.login_unproven = false;
                }
                match classify(self, &response, message_ids[index], &budget)? {
                    Ok(exists) => {
                        results[index] = exists;
                        if !exists && let Some(misses) = misses.as_deref_mut() {
                            misses[index] = Some((response.code.raw(), response.message.clone()));
                        }
                    }
                    Err(error) => {
                        let _ = refusal.get_or_insert(error);
                    }
                }
            }
            if wants_login.is_empty() {
                break;
            }
            if let Err(error) = self.log_in_for_body(None) {
                self.fail_body_pipeline();
                return Err(error);
            }
            logged_in = true;
            asking = wants_login;
        }
        match refusal {
            Some(error) => Err(error),
            None => Ok(results),
        }
    }

    // The demanded command was answered with its 2xx status line. See
    // [`crate::recovery::ConnectionHealth::answered`].
    fn note_answered(&self) {
        if let Some(health) = &self.health {
            health.answered();
        }
    }

    // Write one probe command per id and flush them together.
    //
    // A half-written batch leaves the peer expecting bytes that will never
    // arrive, so any failure here poisons the connection rather than letting
    // the lane read a reply to a command it did not finish sending.
    fn write_probe_batch<'a>(
        &mut self,
        message_ids: impl Iterator<Item = &'a str>,
        command: fn(ArticleId) -> Command,
    ) -> Result<()> {
        for message_id in message_ids {
            let cmd = command(ArticleId::MessageId(message_id.to_string()));
            if let Err(error) = self.write_command_frame(&cmd) {
                self.fail_body_pipeline();
                return Err(error);
            }
        }
        if let Err(error) = self.flush_commands() {
            self.fail_body_pipeline();
            return Err(error);
        }
        Ok(())
    }

    // Turn one STAT status line into an existence verdict.
    //
    // A 500/501 is the server saying it does not implement STAT. That is an
    // answer about the command, not a fault on the socket: it is recorded so
    // the probe switches to HEAD, and the connection stays healthy.
    //
    // The outer result is the socket failing; the inner one is the server's
    // answer, a verdict or a refusal. 451 is the article missing, beside 430
    // and 423, as it is at a BODY. Under [`StatProof::NamedArticle`] a 223
    // counts as found only when its text names `message_id`.
    fn classify_stat_response(
        &mut self,
        response: &Response,
        message_id: &str,
        proof: StatProof,
    ) -> Result<Result<bool>> {
        Ok(match response.code.raw() {
            223 => {
                self.note_answered();
                Ok(match proof {
                    StatProof::AnyReply => true,
                    StatProof::NamedArticle => stat_names_article(&response.message, message_id),
                })
            }
            430 | 423 | 451 => Ok(false),
            code if crate::server_caps::is_command_unsupported(code) => {
                if crate::server_caps::note_stat_unsupported(&self.host, self.port) {
                    debug!(host = %self.host, port = self.port, "server does not implement STAT");
                }
                Err(NntpError::CommandNotRecognized)
            }
            _ => Err(NntpError::from_status(response.code, &response.message)),
        })
    }

    // Turn one HEAD status line into an existence verdict.
    //
    // A 221 carries headers that have to be drained before the next status
    // line can be read, so the multi-line body is consumed and discarded in
    // place; only its arrival matters. The outer result is the socket
    // failing, the inner one the server's answer.
    fn classify_head_response(
        &mut self,
        response: &Response,
        budget: &ActiveTransferBudget,
    ) -> Result<Result<bool>> {
        Ok(match response.code.raw() {
            221 => {
                self.note_answered();
                self.read_small_block(budget)?;
                Ok(true)
            }
            430 | 423 | 451 => Ok(false),
            code if crate::server_caps::is_command_unsupported(code) => {
                if crate::server_caps::note_head_unsupported(&self.host, self.port) {
                    debug!(host = %self.host, port = self.port, "server does not implement HEAD");
                }
                Err(NntpError::CommandNotRecognized)
            }
            _ => Err(NntpError::from_status(response.code, &response.message)),
        })
    }

    pub fn select_group(&mut self, group: &str) -> Result<()> {
        if self.current_group.as_deref() == Some(group) {
            return Ok(());
        }
        let response = self.send_command(&Command::Group(group.to_string()))?;
        if response.code.raw() == 480 {
            if let Some((user, pass)) = self.credentials.clone() {
                self.authenticate(&user, &pass)?;
                self.current_group = None;
                let retry = self.send_command(&Command::Group(group.to_string()))?;
                if retry.code.is_error() {
                    return Err(NntpError::from_status(retry.code, &retry.message));
                }
                self.current_group = Some(group.to_string());
                return Ok(());
            }
            return Err(NntpError::AuthenticationRequired);
        }
        if response.code.is_error() {
            return Err(NntpError::from_status(response.code, &response.message));
        }
        self.current_group = Some(group.to_string());
        Ok(())
    }

    pub fn stream_yenc_article(
        &mut self,
        message_id: &str,
    ) -> std::result::Result<FusedYencArticle, FusedYencError> {
        self.stream_yenc_article_with_estimate(message_id, 0)
    }

    // [`Self::stream_yenc_article`], calling `on_chunk` with each decoded
    // batch as it is produced rather than only once the article is complete.
    //
    // The batches handed to `on_chunk` are exactly the ones that end up in
    // [`FusedYencArticle::chunks`], in the same order, so a caller can hash or
    // write incrementally and still fall back to the buffered article. One
    // exception: a part an unstuffed `..` line left one dot short, and that
    // checks once the dot is kept, gets the dot in its buffered chunks only
    // (see [`FusedYencArticle::keep_dropped_dot`]).
    pub fn stream_yenc_article_with_chunks<F>(
        &mut self,
        message_id: &str,
        on_chunk: F,
    ) -> std::result::Result<FusedYencArticle, FusedYencError>
    where
        F: FnMut(&[u8]) -> Result<()>,
    {
        self.stream_yenc_article_with_estimate_inner(message_id, 0, None, on_chunk)
    }

    pub fn stream_yenc_article_with_estimate(
        &mut self,
        message_id: &str,
        estimated_body_bytes: u64,
    ) -> std::result::Result<FusedYencArticle, FusedYencError> {
        self.stream_yenc_article_with_estimate_inner(message_id, estimated_body_bytes, None, |_| {
            Ok(())
        })
    }

    fn stream_yenc_article_with_active_budget(
        &mut self,
        message_id: &str,
        estimated_body_bytes: u64,
        budget: &mut ActiveTransferBudget,
    ) -> std::result::Result<FusedYencArticle, FusedYencError> {
        self.stream_yenc_article_with_estimate_inner(
            message_id,
            estimated_body_bytes,
            Some(budget),
            |_| Ok(()),
        )
    }

    fn stream_yenc_article_with_estimate_inner<F>(
        &mut self,
        message_id: &str,
        estimated_body_bytes: u64,
        budget: Option<&mut ActiveTransferBudget>,
        on_chunk: F,
    ) -> std::result::Result<FusedYencArticle, FusedYencError>
    where
        F: FnMut(&[u8]) -> Result<()>,
    {
        self.reserve_body(estimated_body_bytes)?;
        let cmd = Command::Body(ArticleId::MessageId(message_id.to_string()));
        let request_started = Instant::now();
        let initial = match self.send_command_with_active_budget(&cmd, budget.as_deref()) {
            Ok(initial) => initial,
            Err(error) => {
                self.poison_on_soft_timeout(&error);
                self.abort_active_body();
                return Err(error.into());
            }
        };
        let initial = if initial.code.raw() == 480 && !self.login_unproven {
            // The server asks for a login: log in and ask again. A 480 to
            // the BODY asked again, or to the first BODY after an earlier
            // 480's login, is the server refusing the account it took.
            if let Err(error) = self.log_in_for_body(budget.as_deref()) {
                self.poison_on_soft_timeout(&error);
                self.abort_active_body();
                return Err(error.into());
            }
            match self.send_command_with_active_budget(&cmd, budget.as_deref()) {
                Ok(initial) => initial,
                Err(error) => {
                    self.poison_on_soft_timeout(&error);
                    self.abort_active_body();
                    return Err(error.into());
                }
            }
        } else {
            initial
        };
        self.last_response_line_wait = request_started.elapsed();
        self.stream_yenc_article_response(initial, budget, on_chunk)
    }

    pub fn stream_next_yenc_article(
        &mut self,
    ) -> std::result::Result<FusedYencArticle, FusedYencError> {
        self.stream_next_yenc_article_inner(None, |_| Ok(()))
    }

    // [`Self::stream_next_yenc_article`] with per-batch delivery; see
    // [`Self::stream_yenc_article_with_chunks`].
    pub fn stream_next_yenc_article_with_chunks<F>(
        &mut self,
        on_chunk: F,
    ) -> std::result::Result<FusedYencArticle, FusedYencError>
    where
        F: FnMut(&[u8]) -> Result<()>,
    {
        self.stream_next_yenc_article_inner(None, on_chunk)
    }

    fn stream_next_yenc_article_with_active_budget(
        &mut self,
        budget: &mut ActiveTransferBudget,
    ) -> std::result::Result<FusedYencArticle, FusedYencError> {
        self.stream_next_yenc_article_inner(Some(budget), |_| Ok(()))
    }

    fn stream_next_yenc_article_inner<F>(
        &mut self,
        budget: Option<&mut ActiveTransferBudget>,
        on_chunk: F,
    ) -> std::result::Result<FusedYencArticle, FusedYencError>
    where
        F: FnMut(&[u8]) -> Result<()>,
    {
        let response_started = Instant::now();
        let initial = match self.read_response_with_active_budget(budget.as_deref()) {
            Ok(initial) => initial,
            Err(error) => {
                self.fail_body_pipeline();
                return Err(error.into());
            }
        };
        if initial.code.raw() == 480 && !self.login_unproven {
            // Mid-batch, a 480 asks for a login: the session expired, or the
            // server wants one on a connection that sent none. It is not a
            // refusal of the account, and the article spends no try.
            //
            // A 480 is one line, so the reply stream is still in step. The
            // rest of the batch's replies are queued behind it and an AUTHINFO
            // written now would be answered by one of them, so the session is
            // only marked: the caller reads those replies first, then logs in
            // on this socket (RFC 4643 §2.3).
            self.abort_active_body();
            self.reauth_pending = true;
            return Err(NntpError::SessionExpired.into());
        }
        if initial.code.raw() == 480 {
            // The first BODY after a 480's login is refused again: the
            // server refuses the account it took. Logging in once more
            // would ask the article again without end.
            self.fail_body_pipeline();
            return Err(NntpError::AuthenticationRequired.into());
        }
        self.last_response_line_wait = response_started.elapsed();
        self.stream_yenc_article_response(initial, budget, on_chunk)
    }

    fn stream_yenc_article_response<F>(
        &mut self,
        initial: Response,
        mut budget: Option<&mut ActiveTransferBudget>,
        mut on_chunk: F,
    ) -> std::result::Result<FusedYencArticle, FusedYencError>
    where
        F: FnMut(&[u8]) -> Result<()>,
    {
        if initial.code.raw() != 480 {
            // A BODY answered with anything but 480: the login holds.
            self.login_unproven = false;
        }
        let mut decoder = match FusedYencArticleDecoder::from_body_response(initial) {
            Ok(decoder) => decoder,
            Err(error) => {
                if matches!(
                    &error,
                    FusedYencError::Nntp(
                        NntpError::ArticleNotFound
                            | NntpError::NoSuchArticle { .. }
                            | NntpError::NoArticleWithNumber
                    )
                ) {
                    self.abort_active_body();
                } else {
                    self.fail_body_pipeline();
                }
                return Err(error);
            }
        };
        self.note_answered();
        let profile_cpu = profile_cpu_timings_enabled();
        decoder.set_profile_cpu(profile_cpu);
        decoder.set_checkpoint_plan(self.checkpoint_plan.clone());
        let mut read_calls = 0u64;
        let mut read_bytes = 0u64;
        let mut transport_read = TransportReadStats::default();
        let mut article_chunks = Vec::new();
        let mut throttle_wait = Duration::ZERO;
        let mut output_callback_cpu = Duration::ZERO;

        loop {
            let payload_before = decoder.body_payload_bytes_consumed();
            let decoded = decoder.decode_available(&mut self.read_buf);
            let payload_delta = decoder
                .body_payload_bytes_consumed()
                .saturating_sub(payload_before);
            // Every turn follows bytes arriving (the status line or a read),
            // and a deliberate local rate-limit wait is not the server's
            // silence, so the inactivity budget restarts after both.
            let waited = self.charge_active_body(payload_delta as usize);
            throttle_wait = throttle_wait.saturating_add(waited);
            if let Some(budget) = budget.as_deref_mut() {
                budget.progress_at(budget.now());
            }
            match decoded {
                Err(error) => {
                    self.fail_body_pipeline();
                    return Err(error);
                }
                Ok(Some(mut article)) => {
                    let chunks = std::mem::take(&mut article.chunks);
                    if let Err(error) = deliver_fused_output_chunks(
                        chunks,
                        &mut article_chunks,
                        &mut on_chunk,
                        &mut output_callback_cpu,
                        profile_cpu,
                    ) {
                        self.fail_body_pipeline();
                        return Err(error);
                    }
                    article.stats.read_calls = read_calls;
                    article.stats.read_bytes = read_bytes;
                    article.stats.transport_read = transport_read;
                    article.stats.throttle_wait = throttle_wait;
                    article.stats.leftover_bytes_after_terminator = self.read_buf.len() as u64;
                    article.stats.output_batches = article_chunks.len() as u64;
                    article.stats.output_callback_cpu = output_callback_cpu;
                    article.chunks = article_chunks;
                    if let Some(lane_stats) = self.transport.lane_stats_mut() {
                        lane_stats.body_responses += 1;
                        lane_stats.decoded_articles += 1;
                    }
                    self.finish_active_body();
                    // The whole part is in hand only now: a dot an unstuffed
                    // line lost is kept here, after `on_chunk` saw the batch.
                    article.keep_dropped_dot()?;
                    return Ok(article);
                }
                Ok(None) => {
                    if let Err(error) = deliver_fused_output_chunks(
                        decoder.drain_output_chunks(),
                        &mut article_chunks,
                        &mut on_chunk,
                        &mut output_callback_cpu,
                        profile_cpu,
                    ) {
                        self.fail_body_pipeline();
                        return Err(error);
                    }
                }
            }

            let (read_timeout, active_timeout) =
                match active_transfer_read_timeout(self.command_timeout, budget.as_deref()) {
                    Ok(timeout) => timeout,
                    Err(error) => {
                        self.fail_body_pipeline();
                        return Err(error.into());
                    }
                };
            let (n, stats) = match self.read_into_buffer_with_stats_timeout(read_timeout) {
                Ok(read) => read,
                Err(error) => {
                    let error = classify_active_io_error(error, active_timeout, budget.as_deref());
                    self.fail_body_pipeline();
                    return Err(error.into());
                }
            };
            read_calls += 1;
            read_bytes += n as u64;
            transport_read.add(stats);
        }
    }

    pub fn quit(&mut self) -> Result<()> {
        self.route_outcome = None;
        let _ = self.send_command(&Command::Quit);
        Ok(())
    }

    // The refusal a server sent while an article was still going to it, when
    // it has arrived: a server that hangs up behind one breaks the send
    // before the reply is read. What has not arrived is not waited for.
    // Anything but a refusal says nothing of an article cut short. The
    // connection is lost either way. Windows discards what had arrived when
    // the peer resets the connection, so a refusal may be gone there.
    fn refusal_waiting(&mut self) -> Option<(u16, String)> {
        self.transport.set_read_timeout(ARRIVED).ok()?;
        for _ in 0..REFUSAL_READS {
            match self.codec.decode(&mut self.read_buf) {
                Ok(Some(NntpFrame::Line(line))) => {
                    let reply = parse_response(&line).ok()?;
                    let code = reply.code.raw();
                    return (code >= 400).then_some((code, reply.message));
                }
                Ok(None) => {}
                Ok(Some(NntpFrame::MultiLineData(_))) | Err(_) => return None,
            }
            self.read_into_buffer_with_stats_timeout(ARRIVED).ok()?;
        }
        None
    }

    fn read_into_buffer(&mut self) -> Result<usize> {
        let (bytes, _) = self.read_into_buffer_with_stats()?;
        Ok(bytes)
    }

    fn read_into_buffer_with_stats(&mut self) -> Result<(usize, TransportReadStats)> {
        self.read_into_buffer_with_stats_timeout(self.command_timeout)
    }

    // Free the read buffers while nothing is waiting in them. A buffer
    // holding unread bytes is kept.
    fn release_idle_buffers(&mut self) {
        if !self.read_buf.is_empty() {
            return;
        }
        self.read_buf = BytesMut::new();
        if let BlockingTransport::Rustls(inner) = &mut self.transport {
            inner.read_buffer = Vec::new();
        }
    }

    fn read_into_buffer_with_stats_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<(usize, TransportReadStats)> {
        // Freed while the lane waited for work: take the normal size back
        // before the first read rather than growing into it.
        if self.read_buf.capacity() == 0 {
            self.read_buf.reserve(self.buffer_profile.read_buf_capacity);
        }
        let socket_read_size = self.buffer_profile.socket_read_size;
        let (n, stats) = self
            .transport
            .read_into_buf(&mut self.read_buf, socket_read_size, timeout)
            .map_err(|error| {
                if let Some(outcome) = &self.route_outcome {
                    outcome.failed();
                }
                self.poisoned = true;
                self.current_group = None;
                NntpError::from(error)
            })?;
        #[cfg(test)]
        read_probe::transport_read(n, self.read_buf.len(), self.read_buf.capacity());
        if n == 0 {
            if let Some(outcome) = &self.route_outcome {
                outcome.failed();
            }
            self.poisoned = true;
            self.current_group = None;
            return Err(NntpError::ConnectionClosed);
        }
        Ok((n, stats))
    }
}

// The shortest wait a socket read takes: long enough only for bytes that
// are already there.
const ARRIVED: Duration = Duration::from_millis(1);

// Reads of a broken connection before its refusal is given up.
const REFUSAL_READS: usize = 8;

// Whether the peer has closed an otherwise idle TCP stream, without
// blocking and without consuming anything it may have sent.
pub(crate) fn tcp_peer_closed(tcp: &TcpStream) -> bool {
    if tcp.set_nonblocking(true).is_err() {
        return true;
    }
    let mut probe = [0u8; 1];
    let closed = match tcp.peek(&mut probe) {
        // Any unsolicited plaintext is terminal for an idle NNTP session.
        Ok(_) => true,
        Err(err) => !matches!(
            err.kind(),
            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
        ),
    };
    let _ = tcp.set_nonblocking(false);
    closed
}

impl BlockingTransport {
    fn idle_terminal(&mut self) -> bool {
        match self {
            Self::Plain(tcp) => tcp.tcp().is_some_and(tcp_peer_closed),
            Self::Rustls(inner) => {
                if inner.tcp.set_nonblocking(true).is_err() {
                    return true;
                }
                let mut plaintext = BytesMut::new();
                let mut remaining = 64 * 1024;
                // An idle lane may have freed its read buffer; a zero-length
                // read would look like the peer closing.
                if inner.read_buffer.is_empty() {
                    inner.read_buffer.resize(TLS_RECORD_PLAINTEXT, 0);
                }
                let closed = loop {
                    if inner.session.idle_terminal() {
                        break true;
                    }
                    if remaining == 0 {
                        break false;
                    }
                    let limit = inner.read_buffer.len().min(remaining);
                    match inner.tcp.read(&mut inner.read_buffer[..limit]) {
                        Ok(0) => break true,
                        Ok(n) => {
                            remaining -= n;
                            if inner
                                .session
                                .feed_ciphertext_slice(
                                    &inner.read_buffer[..n],
                                    &mut plaintext,
                                    None,
                                )
                                .is_err()
                                || !plaintext.is_empty()
                            {
                                break true;
                            }
                        }
                        Err(error)
                            if matches!(
                                error.kind(),
                                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                            ) =>
                        {
                            break false;
                        }
                        Err(_) => break true,
                    }
                };
                inner.tcp.set_nonblocking(false).is_err() || closed
            }
            #[cfg(not(rustls_tls))]
            Self::S2n(inner) => inner.idle_terminal(),
        }
    }

    // How long one read of the socket waits, whichever TLS is over it.
    fn set_read_timeout(&self, timeout: Duration) -> io::Result<()> {
        match self {
            Self::Plain(tcp) => tcp.set_read_timeout(Some(timeout)),
            Self::Rustls(inner) => inner.tcp.set_read_timeout(Some(timeout)),
            #[cfg(not(rustls_tls))]
            Self::S2n(inner) => inner.tcp.set_read_timeout(Some(timeout)),
        }
    }

    // The direct TCP socket under this transport, if it is not tunnelled.
    fn tcp(&self) -> Option<&TcpStream> {
        match self {
            BlockingTransport::Plain(tcp) => tcp.tcp(),
            BlockingTransport::Rustls(inner) => inner.tcp.tcp(),
            #[cfg(not(rustls_tls))]
            BlockingTransport::S2n(inner) => inner.tcp.tcp(),
        }
    }

    fn read_into_buf(
        &mut self,
        dst: &mut BytesMut,
        target_read_size: usize,
        timeout: Duration,
    ) -> io::Result<(usize, TransportReadStats)> {
        match self {
            BlockingTransport::Plain(tcp) => {
                tcp.set_read_timeout(Some(timeout))?;
                // Straight into the connection's buffer: no staging copy.
                let n = tcp.read_into(dst, target_read_size)?;
                #[cfg(test)]
                read_probe::socket_read(n, 0);
                Ok((
                    n,
                    TransportReadStats {
                        try_read_calls: 1,
                        try_read_bytes: n as u64,
                        plaintext_bytes: n as u64,
                        ..TransportReadStats::default()
                    },
                ))
            }
            BlockingTransport::Rustls(inner) => inner.read_into_buf(dst, target_read_size, timeout),
            #[cfg(not(rustls_tls))]
            BlockingTransport::S2n(inner) => inner.read_into_buf(dst, target_read_size, timeout),
        }
    }

    fn write_all(&mut self, bytes: &[u8], timeout: Duration) -> Result<()> {
        match self {
            BlockingTransport::Plain(tcp) => {
                tcp.set_write_timeout(Some(timeout))
                    .map_err(NntpError::from)?;
                tcp.write_all(bytes).map_err(NntpError::from)
            }
            BlockingTransport::Rustls(inner) => inner.write_all(bytes, timeout),
            #[cfg(not(rustls_tls))]
            BlockingTransport::S2n(inner) => inner.write_all(bytes, timeout),
        }
    }

    fn flush(&mut self, timeout: Duration) -> Result<()> {
        match self {
            BlockingTransport::Plain(tcp) => {
                tcp.set_write_timeout(Some(timeout))
                    .map_err(NntpError::from)?;
                tcp.flush().map_err(NntpError::from)
            }
            BlockingTransport::Rustls(inner) => inner.flush(timeout),
            #[cfg(not(rustls_tls))]
            BlockingTransport::S2n(inner) => inner.flush(timeout),
        }
    }

    fn write_all_before(&mut self, bytes: &[u8], deadline: Instant) -> Result<()> {
        match self {
            BlockingTransport::Plain(tcp) => socket_write_all_before(tcp, bytes, deadline),
            BlockingTransport::Rustls(inner) => inner.write_all_before(bytes, deadline),
            #[cfg(not(rustls_tls))]
            BlockingTransport::S2n(inner) => inner.write_all_before(bytes, deadline),
        }
    }

    fn flush_before(&mut self, deadline: Instant) -> Result<()> {
        match self {
            BlockingTransport::Plain(tcp) => socket_flush_before(tcp, deadline),
            BlockingTransport::Rustls(inner) => inner.flush_before(deadline),
            #[cfg(not(rustls_tls))]
            BlockingTransport::S2n(inner) => inner.flush_before(deadline),
        }
    }

    fn lane_stats_mut(&mut self) -> Option<&mut BlockingLaneStats> {
        match self {
            BlockingTransport::Plain(_) => None,
            BlockingTransport::Rustls(inner) => Some(&mut inner.stats),
            #[cfg(not(rustls_tls))]
            BlockingTransport::S2n(inner) => Some(&mut inner.stats),
        }
    }
}

// The time left before `deadline` at `now`; `None` once none is left.
fn time_left(deadline: Instant, now: Instant) -> Option<Duration> {
    deadline
        .checked_duration_since(now)
        .filter(|left| !left.is_zero())
}

// Write `bytes` whole before `deadline`, each socket call waiting at most the
// time left.
fn socket_write_all_before(
    socket: &mut BlockingSocket,
    mut bytes: &[u8],
    deadline: Instant,
) -> Result<()> {
    while !bytes.is_empty() {
        let left = time_left(deadline, Instant::now()).ok_or(NntpError::Timeout)?;
        socket
            .set_write_timeout(Some(left))
            .map_err(NntpError::from)?;
        match socket.write(bytes) {
            Ok(0) => {
                return Err(NntpError::from(StreamFault::SocketTookNothing.into_io()));
            }
            Ok(n) => bytes = &bytes[n..],
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::Interrupted
                        | io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                ) => {}
            Err(error) => return Err(NntpError::from(error)),
        }
    }
    Ok(())
}

fn socket_flush_before(socket: &mut BlockingSocket, deadline: Instant) -> Result<()> {
    let left = time_left(deadline, Instant::now()).ok_or(NntpError::Timeout)?;
    socket
        .set_write_timeout(Some(left))
        .map_err(NntpError::from)?;
    socket.flush().map_err(|error| match error.kind() {
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => NntpError::Timeout,
        _ => NntpError::from(error),
    })
}

impl BlockingManualTlsStream {
    fn connect(
        tcp: impl Into<BlockingSocket>,
        host: &str,
        ca_cert_path: Option<&std::path::Path>,
        adopted_name_mismatch_certificate_der: Option<&[u8]>,
        cipher_preference: TlsCipherPreference,
        timeout: Duration,
    ) -> Result<Self> {
        let tcp = tcp.into();
        tcp.set_read_timeout(Some(timeout))
            .map_err(NntpError::from)?;
        tcp.set_write_timeout(Some(timeout))
            .map_err(NntpError::from)?;
        tcp.set_nonblocking(false).map_err(NntpError::from)?;

        let config = build_tls_config_with_name_mismatch_certificate(
            ca_cert_path,
            adopted_name_mismatch_certificate_der,
            cipher_preference,
        )?;
        let server_name = make_server_name(host)?;
        let session = RustlsSession::new(config, server_name)?;
        let mut stream = Self {
            tcp,
            session,
            // One record's worth for the handshake; the first read sizes it
            // to the profile.
            read_buffer: vec![0u8; TLS_RECORD_PLAINTEXT],
            stats: BlockingLaneStats::default(),
        };
        stream.complete_handshake().map_err(NntpError::from)?;
        Ok(stream)
    }

    fn complete_handshake(&mut self) -> io::Result<()> {
        let mut discarded = BytesMut::new();

        while self.session.is_handshaking() {
            self.flush_outbound()?;

            if self.session.is_handshaking() {
                let n = self.tcp.read(&mut self.read_buffer)?;
                if n == 0 {
                    return Err(StreamFault::ClosedInHandshake.into_io());
                }
                self.session
                    .feed_ciphertext_slice(&self.read_buffer[..n], &mut discarded, None)?;
            }
        }

        self.flush_outbound()
    }

    fn flush_outbound(&mut self) -> io::Result<()> {
        while let Some(outbound) = self.session.next_outbound()? {
            self.tcp.write_all(&outbound)?;
            self.stats.socket_writes += 1;
        }
        self.tcp.flush()
    }

    fn read_into_buf(
        &mut self,
        dst: &mut BytesMut,
        target_read_size: usize,
        timeout: Duration,
    ) -> io::Result<(usize, TransportReadStats)> {
        let mut stats = TransportReadStats::default();
        let drained = self.session.drain_plaintext(dst, Some(&mut stats))?;
        if drained > 0 {
            stats.cached_plaintext_returns += 1;
            return Ok((drained, stats));
        }

        self.tcp.set_read_timeout(Some(timeout))?;
        let read_size = target_read_size.max(1);
        if self.read_buffer.len() < read_size {
            self.read_buffer.resize(read_size, 0);
        }
        // Room for everything one read can decrypt before reading: the read
        // itself, a record held over from the last read, and one drain chunk
        // of slack. Without it the drain's chunked reserves meet a nearly full
        // buffer mid-read and double it.
        dst.reserve(read_size + 2 * TLS_RECORD_PLAINTEXT);

        let started = Instant::now();
        loop {
            let n = self.tcp.read(&mut self.read_buffer[..read_size])?;
            #[cfg(test)]
            read_probe::socket_read(n, self.read_buffer.len());
            self.stats.socket_reads += 1;
            stats.try_read_calls += 1;
            if n == 0 {
                stats.backend_zero_returns += 1;
                return Ok((0, stats));
            }
            stats.try_read_bytes += n as u64;
            self.stats.tls_recv_calls += 1;
            let produced = self.session.feed_ciphertext_slice(
                &self.read_buffer[..n],
                dst,
                Some(&mut stats),
            )?;
            if produced > 0 {
                stats.backend_recv_calls += 1;
                stats.backend_recv_bytes += produced as u64;
                return Ok((produced, stats));
            }
            // Partial record buffered; keep reading. Each read is bounded by
            // the socket timeout, this guard bounds pathological trickle.
            stats.backend_pending_empty_returns += 1;
            if started.elapsed() >= timeout {
                return Err(StreamFault::RecordIncomplete.into_io());
            }
        }
    }

    // rustls queues at most `DEFAULT_BUFFER_LIMIT` (64 KiB) of plaintext and
    // takes only part of a write past it, so a write larger than that (an
    // article) is fed in what the queue accepts, and the queue is drained to
    // the socket between pieces.
    fn write_all(&mut self, mut bytes: &[u8], timeout: Duration) -> Result<()> {
        self.tcp
            .set_write_timeout(Some(timeout))
            .map_err(NntpError::from)?;
        loop {
            let taken = self
                .session
                .buffer_plaintext_partial(bytes)
                .map_err(NntpError::from)?;
            self.stats.tls_send_calls += 1;
            let queued = self.session.has_outbound();
            bytes = &bytes[taken..];
            self.flush_outbound().map_err(NntpError::from)?;
            if bytes.is_empty() {
                return Ok(());
            }
            if taken == 0 && !queued {
                // Nothing was waiting to make room for, so another try
                // would take nothing either.
                return Err(NntpError::from(StreamFault::SessionTookNothing.into_io()));
            }
        }
    }

    fn flush(&mut self, timeout: Duration) -> Result<()> {
        self.tcp
            .set_write_timeout(Some(timeout))
            .map_err(NntpError::from)?;
        self.flush_outbound().map_err(NntpError::from)
    }

    // `write_all` with one deadline for the whole write: every socket call
    // waits at most the time left.
    fn write_all_before(&mut self, mut bytes: &[u8], deadline: Instant) -> Result<()> {
        loop {
            let taken = self
                .session
                .buffer_plaintext_partial(bytes)
                .map_err(NntpError::from)?;
            self.stats.tls_send_calls += 1;
            let queued = self.session.has_outbound();
            bytes = &bytes[taken..];
            self.flush_before(deadline)?;
            if bytes.is_empty() {
                return Ok(());
            }
            if taken == 0 && !queued {
                return Err(NntpError::from(StreamFault::SessionTookNothing.into_io()));
            }
        }
    }

    fn flush_before(&mut self, deadline: Instant) -> Result<()> {
        while let Some(outbound) = self.session.next_outbound().map_err(NntpError::from)? {
            socket_write_all_before(&mut self.tcp, &outbound, deadline)?;
            self.stats.socket_writes += 1;
        }
        socket_flush_before(&mut self.tcp, deadline)
    }
}

#[cfg(not(rustls_tls))]
impl BlockingS2nStream {
    fn idle_terminal(&mut self) -> bool {
        let Some(tcp) = self.tcp.tcp() else {
            return false;
        };
        if tcp.set_nonblocking(true).is_err() {
            return true;
        }
        let mut input = s2n_io::IdleInput {
            tcp,
            remaining: 64 * 1024,
        };
        let context = (&mut input as *mut s2n_io::IdleInput<'_>).cast();
        // s2n invokes this bounded callback synchronously; restore the direct
        // fd before the stack context or its socket reference leaves scope.
        let configured = unsafe {
            s2n::s2n_connection_set_recv_ctx(self.conn.as_ptr(), context) == 0
                && s2n::s2n_connection_set_recv_cb(self.conn.as_ptr(), Some(s2n_io::idle_recv)) == 0
        };
        let mut blocked = s2n::s2n_blocked_status::NOT_BLOCKED;
        let mut byte = [0u8; 1];
        let result = if configured {
            unsafe {
                s2n::s2n_recv(
                    self.conn.as_ptr(),
                    byte.as_mut_ptr().cast(),
                    1,
                    &mut blocked,
                )
            }
        } else {
            0
        };
        let terminal = result >= 0 || !s2n_retryable_blocked();
        let restored = unsafe { s2n::s2n_connection_set_fd(self.conn.as_ptr(), tcp.as_raw_fd()) };
        tcp.set_nonblocking(false).is_err() || restored != 0 || terminal
    }

    fn connect(
        tcp: impl Into<BlockingSocket>,
        host: &str,
        ca_cert_path: Option<&std::path::Path>,
        timeout: Duration,
    ) -> Result<Self> {
        let tcp = Box::new(tcp.into());
        // Keep the direct S2N fd blocking for the throughput path, but wake a
        // stalled syscall often enough for the elapsed operation deadline to
        // be checked without reconfiguring socket options on every I/O call.
        let io_slice = timeout.min(S2N_BLOCKING_IO_SLICE);
        tcp.set_read_timeout(Some(io_slice))
            .map_err(NntpError::from)?;
        tcp.set_write_timeout(Some(io_slice))
            .map_err(NntpError::from)?;
        tcp.set_nonblocking(false).map_err(NntpError::from)?;

        let config = RawS2nConfig::new(ca_cert_path)?;
        let conn = RawS2nConnection::new_client()?;

        let mut stream = Self {
            conn,
            _config: config,
            tcp,
            io_slice,
            stats: BlockingLaneStats::default(),
        };
        stream.configure(host)?;
        stream.negotiate(timeout)?;
        Ok(stream)
    }

    fn configure(&mut self, host: &str) -> Result<()> {
        let server_name = CString::new(host).map_err(|_| TlsFault::S2nHostNul {
            host: host.to_owned(),
        })?;
        check_s2n_status(S2nStep::SetConfig, unsafe {
            s2n::s2n_connection_set_config(self.conn.as_ptr(), self._config.as_ptr())
        })?;
        check_s2n_status(S2nStep::SetServerName, unsafe {
            s2n::s2n_set_server_name(self.conn.as_ptr(), server_name.as_ptr())
        })?;
        check_s2n_status(S2nStep::PreferThroughput, unsafe {
            s2n::s2n_connection_prefer_throughput(self.conn.as_ptr())
        })?;
        check_s2n_status(S2nStep::ConfigureBuffering, unsafe {
            s2n::s2n_connection_set_recv_buffering(self.conn.as_ptr(), true)
        })?;
        check_s2n_status(S2nStep::SetBlinding, unsafe {
            s2n::s2n_connection_set_blinding(
                self.conn.as_ptr(),
                s2n::s2n_blinding::SELF_SERVICE_BLINDING,
            )
        })?;
        if let Some(tcp) = self.tcp.tcp() {
            check_s2n_status(S2nStep::SetFd, unsafe {
                s2n::s2n_connection_set_fd(self.conn.as_ptr(), tcp.as_raw_fd())
            })?;
        } else {
            let context = (&mut *self.tcp as *mut BlockingSocket).cast();
            // The boxed context outlives conn, and s2n calls it synchronously
            // on this lane's sole owning thread.
            check_s2n_status(S2nStep::SetReceiveContext, unsafe {
                s2n::s2n_connection_set_recv_ctx(self.conn.as_ptr(), context)
            })?;
            check_s2n_status(S2nStep::SetSendContext, unsafe {
                s2n::s2n_connection_set_send_ctx(self.conn.as_ptr(), context)
            })?;
            check_s2n_status(S2nStep::SetReceiveCallback, unsafe {
                s2n::s2n_connection_set_recv_cb(self.conn.as_ptr(), Some(s2n_io::recv))
            })?;
            check_s2n_status(S2nStep::SetSendCallback, unsafe {
                s2n::s2n_connection_set_send_cb(self.conn.as_ptr(), Some(s2n_io::send))
            })?;
        }
        Ok(())
    }

    fn negotiate(&mut self, timeout: Duration) -> Result<()> {
        let started = Instant::now();
        loop {
            let mut blocked = s2n::s2n_blocked_status::NOT_BLOCKED;
            let rc = unsafe { s2n::s2n_negotiate(self.conn.as_ptr(), &mut blocked) };
            if rc >= 0 {
                let _ = unsafe { s2n::s2n_connection_free_handshake(self.conn.as_ptr()) };
                return Ok(());
            }
            if s2n_retryable_blocked() && started.elapsed() < timeout {
                continue;
            }
            return Err(s2n_last_error(S2nStep::Handshake, blocked));
        }
    }

    fn read_into_buf(
        &mut self,
        dst: &mut BytesMut,
        target_read_size: usize,
        timeout: Duration,
    ) -> io::Result<(usize, TransportReadStats)> {
        self.read_buffered_pull_direct(dst, target_read_size, timeout)
    }

    fn read_buffered_pull_direct(
        &mut self,
        dst: &mut BytesMut,
        target_read_size: usize,
        timeout: Duration,
    ) -> io::Result<(usize, TransportReadStats)> {
        let target = target_read_size.max(1);
        dst.reserve(target);

        let started = Instant::now();
        let mut total = 0usize;
        let mut stats = TransportReadStats::default();
        loop {
            if total >= target {
                stats.backend_target_full_returns += 1;
                break;
            }

            let want = target - total;
            dst.reserve(want);
            let writable = dst.chunk_mut();
            let writable_len = writable.len().min(want);
            if writable_len == 0 {
                stats.backend_target_full_returns += 1;
                break;
            }

            let mut blocked = s2n::s2n_blocked_status::NOT_BLOCKED;
            let n = unsafe {
                s2n::s2n_recv(
                    self.conn.as_ptr(),
                    writable.as_mut_ptr().cast(),
                    writable_len as isize,
                    &mut blocked,
                )
            };
            if n > 0 {
                let n = n as usize;
                // s2n reads the socket itself; this is what one receive
                // call handed back.
                #[cfg(test)]
                read_probe::socket_read(n, 0);
                unsafe { dst.advance_mut(n) };
                total += n;
                self.stats.tls_recv_calls += 1;
                stats.backend_recv_calls += 1;
                stats.backend_recv_bytes += n as u64;
                stats.plaintext_bytes += n as u64;

                if self.peek_plaintext() > 0 || self.peek_buffered_ciphertext() > 0 {
                    continue;
                }
                break;
            }
            if n == 0 {
                stats.backend_zero_returns += 1;
                break;
            }
            if total == 0 {
                stats.backend_pending_empty_returns += 1;
            } else {
                stats.backend_pending_after_bytes_returns += 1;
            }
            if s2n_retryable_blocked() {
                if total > 0 {
                    break;
                }
                if self.peek_plaintext() > 0 || self.peek_buffered_ciphertext() > 0 {
                    continue;
                }
                if started.elapsed() < timeout {
                    continue;
                }
            }
            return Err(nntp_error_to_io(s2n_last_error(S2nStep::Receive, blocked)));
        }

        Ok((total, stats))
    }

    fn peek_plaintext(&self) -> u32 {
        unsafe { s2n::s2n_peek(self.conn.as_ptr()) }
    }

    fn peek_buffered_ciphertext(&self) -> u32 {
        unsafe { s2n::s2n_peek_buffered(self.conn.as_ptr()) }
    }

    fn negotiated_cipher_suite(&self) -> Option<String> {
        // s2n owns the returned static string; a null means no suite.
        let name = unsafe { s2n::s2n_connection_get_cipher(self.conn.as_ptr()) };
        if name.is_null() {
            return None;
        }
        unsafe { CStr::from_ptr(name) }
            .to_str()
            .ok()
            .map(str::to_string)
    }

    // `write_all` with one deadline for the bytes and the flush together. The
    // socket waits at most one I/O slice per call, cut to the time left for
    // the last slice.
    fn write_all_before(&mut self, bytes: &[u8], deadline: Instant) -> Result<()> {
        let result = self
            .send_before(bytes, deadline)
            .and_then(|()| self.flush_until(deadline));
        let restored = self
            .tcp
            .set_write_timeout(Some(self.io_slice))
            .map_err(NntpError::from);
        result.and(restored)
    }

    fn flush_before(&mut self, deadline: Instant) -> Result<()> {
        let result = self.flush_until(deadline);
        let restored = self
            .tcp
            .set_write_timeout(Some(self.io_slice))
            .map_err(NntpError::from);
        result.and(restored)
    }

    // Shorten the socket's write wait to the time left when that is less
    // than one slice; `Timeout` once none is left.
    fn wait_at_most_time_left(&mut self, deadline: Instant) -> Result<()> {
        let left = time_left(deadline, Instant::now()).ok_or(NntpError::Timeout)?;
        if left < self.io_slice {
            self.tcp
                .set_write_timeout(Some(left))
                .map_err(NntpError::from)?;
        }
        Ok(())
    }

    fn send_before(&mut self, mut bytes: &[u8], deadline: Instant) -> Result<()> {
        while !bytes.is_empty() {
            self.wait_at_most_time_left(deadline)?;
            let mut blocked = s2n::s2n_blocked_status::NOT_BLOCKED;
            let n = unsafe {
                s2n::s2n_send(
                    self.conn.as_ptr(),
                    bytes.as_ptr().cast(),
                    bytes.len() as isize,
                    &mut blocked,
                )
            };
            if n > 0 {
                self.stats.tls_send_calls += 1;
                bytes = &bytes[n as usize..];
                continue;
            }
            if n == 0 {
                return Err(NntpError::from(StreamFault::S2nTookNothing.into_io()));
            }
            if s2n_retryable_blocked() {
                continue;
            }
            return Err(s2n_last_error(S2nStep::Send, blocked));
        }
        Ok(())
    }

    fn flush_until(&mut self, deadline: Instant) -> Result<()> {
        loop {
            self.wait_at_most_time_left(deadline)?;
            let mut blocked = s2n::s2n_blocked_status::NOT_BLOCKED;
            let rc = unsafe { s2n::s2n_flush(self.conn.as_ptr(), &mut blocked) };
            if rc >= 0 {
                return Ok(());
            }
            if s2n_retryable_blocked() {
                continue;
            }
            return Err(s2n_last_error(S2nStep::Flush, blocked));
        }
    }

    fn write_all(&mut self, mut bytes: &[u8], timeout: Duration) -> Result<()> {
        let started = Instant::now();
        while !bytes.is_empty() {
            let mut blocked = s2n::s2n_blocked_status::NOT_BLOCKED;
            let n = unsafe {
                s2n::s2n_send(
                    self.conn.as_ptr(),
                    bytes.as_ptr().cast(),
                    bytes.len() as isize,
                    &mut blocked,
                )
            };
            if n > 0 {
                self.stats.tls_send_calls += 1;
                bytes = &bytes[n as usize..];
                continue;
            }
            if n == 0 {
                return Err(NntpError::from(StreamFault::S2nTookNothing.into_io()));
            }
            if s2n_retryable_blocked() && started.elapsed() < timeout {
                continue;
            }
            return Err(s2n_last_error(S2nStep::Send, blocked));
        }
        self.flush(timeout)
    }

    fn flush(&mut self, timeout: Duration) -> Result<()> {
        let started = Instant::now();
        loop {
            let mut blocked = s2n::s2n_blocked_status::NOT_BLOCKED;
            let rc = unsafe { s2n::s2n_flush(self.conn.as_ptr(), &mut blocked) };
            if rc >= 0 {
                return Ok(());
            }
            if s2n_retryable_blocked() && started.elapsed() < timeout {
                continue;
            }
            return Err(s2n_last_error(S2nStep::Flush, blocked));
        }
    }
}

#[cfg(not(rustls_tls))]
impl RawS2nConfig {
    fn new(ca_cert_path: Option<&std::path::Path>) -> Result<Self> {
        s2n_tls::init::init();
        let ca_cert_path = ca_cert_path.ok_or(TlsFault::BlockingS2nNeedsCa)?;
        let pem_data =
            std::fs::read(ca_cert_path).map_err(|error| TlsFault::BlockingS2nCaUnreadable {
                path: ca_cert_path.to_owned(),
                error: Arc::new(error),
            })?;
        let pem = CString::new(pem_data).map_err(|_| TlsFault::BlockingS2nCaNul {
            path: ca_cert_path.to_owned(),
        })?;
        let policy = CString::new("default_tls13").expect("static s2n policy has no NUL");
        let ptr = NonNull::new(unsafe { s2n::s2n_config_new_minimal() })
            .ok_or(TlsFault::S2nConfigAlloc)?;
        let config = Self { ptr };
        check_s2n_status(S2nStep::SetPolicy, unsafe {
            s2n::s2n_config_set_cipher_preferences(config.as_ptr(), policy.as_ptr())
        })?;
        check_s2n_status(S2nStep::LoadCa, unsafe {
            s2n::s2n_config_add_pem_to_trust_store(config.as_ptr(), pem.as_ptr())
        })?;
        // Pinned OFF, deliberately and permanently: the read loop
        // (`read_buffered_pull_direct`) already IS the multi-record
        // optimization — it drains one record per `s2n_recv` into advancing
        // offsets of the destination until the target fills or s2n is dry,
        // so every record is copied exactly once and the per-call cost being
        // amortized is a bare FFI call. s2n's internal multi-record mode
        // reaches the same call shape by assembling through its own buffered
        // plaintext first — extra copy work per byte to economize calls that
        // cost nothing here. It measured worse for exactly that reason.
        // Pinned rather than left to the library default so an upstream
        // default change cannot silently reintroduce the copies.
        check_s2n_status(S2nStep::ConfigureMultiRecord, unsafe {
            s2n::s2n_config_set_recv_multi_record(config.as_ptr(), false)
        })?;
        Ok(config)
    }

    fn as_ptr(&self) -> *mut s2n::s2n_config {
        self.ptr.as_ptr()
    }
}

#[cfg(not(rustls_tls))]
impl Drop for RawS2nConfig {
    fn drop(&mut self) {
        let _ = unsafe { s2n::s2n_config_free(self.as_ptr()) };
    }
}

#[cfg(not(rustls_tls))]
impl RawS2nConnection {
    fn new_client() -> Result<Self> {
        s2n_tls::init::init();
        let ptr = NonNull::new(unsafe { s2n::s2n_connection_new(s2n::s2n_mode::CLIENT) })
            .ok_or(TlsFault::S2nConnectionAlloc)?;
        Ok(Self { ptr })
    }

    fn as_ptr(&self) -> *mut s2n::s2n_connection {
        self.ptr.as_ptr()
    }
}

#[cfg(not(rustls_tls))]
impl Drop for RawS2nConnection {
    fn drop(&mut self) {
        let _ = unsafe { s2n::s2n_connection_free(self.as_ptr()) };
    }
}

#[cfg(not(rustls_tls))]
unsafe impl Send for RawS2nConfig {}
#[cfg(not(rustls_tls))]
unsafe impl Send for RawS2nConnection {}

#[cfg(not(rustls_tls))]
fn check_s2n_status(step: S2nStep, rc: libc::c_int) -> Result<()> {
    if rc < 0 {
        return Err(s2n_last_error(step, s2n::s2n_blocked_status::NOT_BLOCKED));
    }
    Ok(())
}

#[cfg(not(rustls_tls))]
fn s2n_last_error(step: S2nStep, blocked: s2n::s2n_blocked_status::Type) -> NntpError {
    let errno = unsafe { *s2n::s2n_errno_location() };
    let kind = unsafe { s2n::s2n_error_get_type(errno) as s2n::s2n_error_type::Type };
    if kind == s2n::s2n_error_type::CLOSED {
        return NntpError::ConnectionClosed;
    }
    if kind == s2n::s2n_error_type::IO {
        return NntpError::from(io::Error::last_os_error());
    }
    if kind == s2n::s2n_error_type::BLOCKED {
        return NntpError::from(
            StreamFault::S2nTimedOut {
                step,
                blocked: i64::from(blocked),
            }
            .into_io(),
        );
    }

    TlsFault::BlockingS2n {
        step,
        name: s2n_error_name(errno),
        message: s2n_error_message(errno),
        kind: i64::from(kind),
        errno,
    }
    .into()
}

#[cfg(not(rustls_tls))]
fn s2n_retryable_blocked() -> bool {
    // s2n can leave BLOCKED_ON_READ set after a fatal transport error.
    // Only the error type determines whether the operation may be retried.
    let errno = unsafe { *s2n::s2n_errno_location() };
    let kind = unsafe { s2n::s2n_error_get_type(errno) as s2n::s2n_error_type::Type };
    kind == s2n::s2n_error_type::BLOCKED
}

#[cfg(not(rustls_tls))]
fn s2n_error_name(errno: libc::c_int) -> String {
    unsafe_cstr_to_string(unsafe { s2n::s2n_strerror_name(errno) })
}

#[cfg(not(rustls_tls))]
fn s2n_error_message(errno: libc::c_int) -> String {
    unsafe_cstr_to_string(unsafe { s2n::s2n_strerror(errno, std::ptr::null()) })
}

#[cfg(not(rustls_tls))]
fn unsafe_cstr_to_string(ptr: *const libc::c_char) -> String {
    if ptr.is_null() {
        return "<null>".to_string();
    }
    unsafe { CStr::from_ptr(ptr) }
        .to_string_lossy()
        .into_owned()
}

#[cfg(not(rustls_tls))]
fn nntp_error_to_io(error: NntpError) -> io::Error {
    match error {
        // The caller holds the only handle, unless the fault was shared: the
        // shared one goes on inside an error of its own kind.
        NntpError::Io(error) => {
            Arc::try_unwrap(error).unwrap_or_else(|shared| io::Error::new(shared.kind(), shared))
        }
        other => io::Error::other(other),
    }
}

fn decoded_body_from_article(article: FusedYencArticle) -> DecodedBody {
    DecodedBody {
        raw_size: decoded_raw_size_from_fused_stats(&article.stats),
        cpu: decoded_cpu_from_fused_stats(&article.stats),
        io: decoded_io_from_fused_stats(&article.stats),
        decoded: article.chunks,
        body: article.body,
    }
}

fn decoded_cpu_from_fused_stats(stats: &FusedYencArticleStats) -> DecodedBodyCpu {
    DecodedBodyCpu {
        raw_decode: stats.fused_decode_cpu,
        read_poll: stats.read_poll_cpu,
        response_line: stats.response_line_cpu,
        yenc_header: stats.yenc_header_cpu,
        body_decode: stats.body_decode_cpu,
        yend_line: stats.yend_line_cpu,
        nntp_terminator: stats.nntp_terminator_cpu,
        feed: stats.output_callback_cpu,
        finish: stats.article_finish_cpu,
    }
}

fn decoded_io_from_fused_stats(stats: &FusedYencArticleStats) -> DecodedBodyIo {
    DecodedBodyIo {
        read_calls: stats.read_calls,
        read_bytes: stats.read_bytes,
        input_chunks: stats.input_chunks,
        decode_calls: stats.decode_calls,
        crc_update_calls: stats.crc_update_calls,
        output_batches: stats.output_batches,
        leftover_bytes_after_terminator: stats.leftover_bytes_after_terminator,
        buffer_compactions: stats.buffer_compactions,
        encoded_bytes_consumed: stats.encoded_bytes_consumed,
        decoded_bytes_written: stats.decoded_bytes_written,
        transport_read: stats.transport_read,
        throttle_wait: stats.throttle_wait,
    }
}

fn decoded_raw_size_from_fused_stats(stats: &FusedYencArticleStats) -> u32 {
    stats
        .encoded_bytes_consumed
        .saturating_sub(stats.nntp_terminator_bytes)
        .min(u32::MAX as u64) as u32
}

// Hand every decoded batch the fused decoder has produced to `on_chunk`, in
// order, before appending it to the article's own chunk list.
//
// This is what makes the streaming design observable to a caller: batches are
// delivered as they are decoded, not once at article finish.
fn deliver_fused_output_chunks<F>(
    chunks: Vec<Box<[u8]>>,
    article_chunks: &mut Vec<Box<[u8]>>,
    on_chunk: &mut F,
    output_callback_cpu: &mut Duration,
    profile_cpu: bool,
) -> std::result::Result<(), FusedYencError>
where
    F: FnMut(&[u8]) -> Result<()>,
{
    if chunks.is_empty() {
        return Ok(());
    }

    let cpu_started = profile_cpu
        .then(crate::fused_yenc::thread_cpu_time)
        .flatten();
    for chunk in chunks {
        if let Err(err) = on_chunk(&chunk) {
            crate::fused_yenc::add_cpu_delta(output_callback_cpu, cpu_started);
            return Err(err.into());
        }
        article_chunks.push(chunk);
    }
    crate::fused_yenc::add_cpu_delta(output_callback_cpu, cpu_started);
    Ok(())
}

// What a STAT 223 must carry to count as the article found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StatProof {
    // Any 223: the download side's existence probe.
    AnyReply,
    // A 223 whose text is `n <id>` with the asked article's id. Some
    // providers answer a bare 223 for an article they do not hold, so a
    // poster checking its own articles does not take one as proof.
    NamedArticle,
}

// Whether a 223's text (`n <id> ...`) names `message_id`, compared exactly
// without the angle brackets.
fn stat_names_article(text: &str, message_id: &str) -> bool {
    let asked = message_id
        .strip_prefix('<')
        .and_then(|id| id.strip_suffix('>'))
        .unwrap_or(message_id);
    let Some((number, rest)) = text.split_once(' ') else {
        return false;
    };
    if number.is_empty() || !number.bytes().all(|byte| byte.is_ascii_digit()) {
        return false;
    }
    rest.strip_prefix('<')
        .and_then(|rest| rest.split_once('>'))
        .is_some_and(|(named, _)| named == asked)
}

// Whether an error is the server refusing the command itself (500/501)
// rather than answering it.
//
// 500 is mapped to its own variant; 501 arrives as an unexpected response,
// so both shapes have to be recognised here.
fn reports_unsupported_command(error: &NntpError) -> bool {
    match error {
        NntpError::CommandNotRecognized => true,
        NntpError::UnexpectedResponse { code, .. } => {
            crate::server_caps::is_command_unsupported(code.raw())
        }
        _ => false,
    }
}

fn profile_cpu_timings_enabled() -> bool {
    matches!(
        std::env::var("WEAVER_PROFILE_NNTP_CPU")
            .or_else(|_| std::env::var("WEAVER_PROFILE_HOT_PATHS"))
            .ok()
            .as_deref()
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .as_deref(),
        Some("1" | "true" | "yes" | "on")
    )
}

fn clone_nntp_error(error: &NntpError) -> NntpError {
    match error {
        NntpError::Route(error) => NntpError::Route(error.clone()),
        NntpError::Timeout => NntpError::Timeout,
        NntpError::ConnectionClosed => NntpError::ConnectionClosed,
        NntpError::TruncatedMultilineBody => NntpError::TruncatedMultilineBody,
        NntpError::ServerDisconnectedMidBody => NntpError::ServerDisconnectedMidBody,
        NntpError::MalformedMultilineTerminator => NntpError::MalformedMultilineTerminator,
        NntpError::ServerRecovering => NntpError::ServerRecovering,
        NntpError::SessionExpired => NntpError::SessionExpired,
        NntpError::AuthenticationRequired => NntpError::AuthenticationRequired,
        NntpError::AuthenticationFailed => NntpError::AuthenticationFailed,
        NntpError::AuthenticationRejected => NntpError::AuthenticationRejected,
        NntpError::NoSuchArticle { message_id } => NntpError::NoSuchArticle {
            message_id: message_id.clone(),
        },
        NntpError::ArticleNotFound => NntpError::ArticleNotFound,
        NntpError::NoSuchGroup => NntpError::NoSuchGroup,
        NntpError::NoGroupSelected => NntpError::NoGroupSelected,
        NntpError::NoArticleWithNumber => NntpError::NoArticleWithNumber,
        NntpError::ServiceUnavailable => NntpError::ServiceUnavailable,
        NntpError::CommandNotRecognized => NntpError::CommandNotRecognized,
        NntpError::TooManyConnections => NntpError::TooManyConnections,
        NntpError::ServerOverLimit { until_epoch_ms } => NntpError::ServerOverLimit {
            until_epoch_ms: *until_epoch_ms,
        },
        NntpError::AccessDenied => NntpError::AccessDenied,
        NntpError::GreetingAccessDenied => NntpError::GreetingAccessDenied,
        NntpError::TlsRequired => NntpError::TlsRequired,
        NntpError::PostingNotPermitted => NntpError::PostingNotPermitted,
        NntpError::PostingFailed { message } => NntpError::PostingFailed {
            message: message.clone(),
        },
        NntpError::PoolExhausted => NntpError::PoolExhausted,
        NntpError::PoolShutdown => NntpError::PoolShutdown,
        NntpError::Stopped => NntpError::Stopped,
        NntpError::SoftTimeout { reading, seconds } => NntpError::SoftTimeout {
            reading: *reading,
            seconds: *seconds,
        },
        NntpError::AcquireTimeout(seconds) => NntpError::AcquireTimeout(*seconds),
        NntpError::QuotaBlocked(rejection) => NntpError::QuotaBlocked(rejection.clone()),
        NntpError::BodyNotRequestedDueToQuota {
            preceding_rejection,
            requested_body_bytes,
        } => NntpError::BodyNotRequestedDueToQuota {
            preceding_rejection: preceding_rejection.clone(),
            requested_body_bytes: *requested_body_bytes,
        },
        NntpError::UnexpectedResponse { code, message } => NntpError::UnexpectedResponse {
            code: *code,
            message: message.clone(),
        },
        NntpError::MalformedResponse(fault) => NntpError::MalformedResponse(fault.clone()),
        NntpError::Io(error) => NntpError::Io(error.clone()),
        NntpError::Tls(error) => TlsFault::Session(error.clone()).into(),
    }
}

// Whether a decoded BODY outcome left the connection fully consumed and
// reusable for the rest of the pipelined batch.
//
// A 430 is a complete server response with no body to drain, so it neither
// desynchronises the response stream nor says anything about the socket. It
// must therefore not mark the batch dirty — doing so tore down the TLS
// session and permanently blocked the server's pipelining proof over a
// perfectly ordinary "this article lives on another provider".
//
// Decode failures are deliberately *not* treated as clean here: the yEnc
// decoder can fail on a body the transport never finished delivering, and
// keeping a possibly mid-body socket is not worth the saved reconnect.
fn decoded_result_keeps_connection(
    result: &std::result::Result<DecodedBody, DecodedBodyError>,
) -> bool {
    match result {
        Ok(_) => true,
        // A 480 at the status line is one line too. When it cost the socket
        // (the re-auth after the drain failed) the lane
        // closes its window as unhealthy on its own.
        Err(DecodedBodyError::Nntp(NntpError::SessionExpired)) => true,
        Err(DecodedBodyError::Nntp(error)) => error.is_article_not_found(),
        Err(DecodedBodyError::Decode { .. }) => false,
    }
}

fn is_transient(err: &NntpError) -> bool {
    matches!(
        err,
        NntpError::Io(_)
            | NntpError::Timeout
            | NntpError::ConnectionClosed
            | NntpError::TruncatedMultilineBody
            | NntpError::ServerDisconnectedMidBody
            | NntpError::MalformedMultilineTerminator
            // The next connection can select the group learned from this 412.
            | NntpError::NoGroupSelected
            | NntpError::ServiceUnavailable
            | NntpError::TooManyConnections
            | NntpError::PoolExhausted
            | NntpError::SoftTimeout { .. }
            | NntpError::AcquireTimeout(_)
    )
}

fn is_connection_error(err: &NntpError) -> bool {
    matches!(
        err,
        NntpError::Io(_)
            | NntpError::Timeout
            | NntpError::ConnectionClosed
            | NntpError::TruncatedMultilineBody
            | NntpError::ServerDisconnectedMidBody
            | NntpError::MalformedMultilineTerminator
            | NntpError::TooManyConnections
            | NntpError::AccessDenied
            | NntpError::GreetingAccessDenied
            | NntpError::SoftTimeout { .. }
    )
}

// Test-only record of how a connection uses its read buffers, for the
// measurement in `tests::socket_use`. Off unless a test turns it on, and kept
// per thread so recording never contends between lanes.
#[cfg(test)]
pub(crate) mod read_probe {
    use std::cell::RefCell;
    use std::sync::atomic::{AtomicBool, Ordering};

    pub(crate) static ENABLED: AtomicBool = AtomicBool::new(false);

    #[derive(Debug, Default, Clone)]
    pub(crate) struct Samples {
        // Bytes each transport read added to `read_buf`.
        pub(crate) added: Vec<u32>,
        // Bytes each socket read returned, where this crate makes the read.
        pub(crate) socket: Vec<u32>,
        pub(crate) read_buf_len_max: usize,
        pub(crate) read_buf_capacity_max: usize,
        pub(crate) transport_buffer_max: usize,
    }

    thread_local! {
        static SAMPLES: RefCell<Samples> = RefCell::new(Samples::default());
    }

    fn enabled() -> bool {
        ENABLED.load(Ordering::Relaxed)
    }

    pub(crate) fn transport_read(added: usize, read_buf_len: usize, read_buf_capacity: usize) {
        if !enabled() {
            return;
        }
        SAMPLES.with(|samples| {
            let mut samples = samples.borrow_mut();
            samples.added.push(added as u32);
            samples.read_buf_len_max = samples.read_buf_len_max.max(read_buf_len);
            samples.read_buf_capacity_max = samples.read_buf_capacity_max.max(read_buf_capacity);
        });
    }

    pub(crate) fn socket_read(bytes: usize, transport_buffer: usize) {
        if !enabled() {
            return;
        }
        SAMPLES.with(|samples| {
            let mut samples = samples.borrow_mut();
            samples.socket.push(bytes as u32);
            samples.transport_buffer_max = samples.transport_buffer_max.max(transport_buffer);
        });
    }

    pub(crate) fn take() -> Samples {
        SAMPLES.with(|samples| std::mem::take(&mut *samples.borrow_mut()))
    }
}

#[cfg(test)]
mod tests;
