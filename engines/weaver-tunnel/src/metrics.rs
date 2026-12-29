// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Process-local counters for the tunnel engine. Every label is a closed set
// held in a fixed array, so recording is a relaxed atomic add.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::dns::WireKind;
pub use crate::i2p::proxy::Refusal as BrowsingRefusal;
use crate::pipe::DialError;
use crate::resolution::record::TrustOutcome;

// The kind of proxy a tunnel hop speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TunnelKind {
    HttpConnect,
    Http3Connect,
    Socks5,
    Ssh,
    WireGuard,
    I2p,
}

impl TunnelKind {
    pub const ALL: [Self; 6] = [
        Self::HttpConnect,
        Self::Http3Connect,
        Self::Socks5,
        Self::Ssh,
        Self::WireGuard,
        Self::I2p,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::HttpConnect => "http_connect",
            Self::Http3Connect => "http3_connect",
            Self::Socks5 => "socks5",
            Self::Ssh => "ssh",
            Self::WireGuard => "wireguard",
            Self::I2p => "i2p",
        }
    }

    // The tunnel kinds that hold a session, which a hop prepares and retires.
    pub const SESSIONS: [Self; 4] = [Self::Http3Connect, Self::Ssh, Self::WireGuard, Self::I2p];
}

// How a dial ended: success, or the kind of error that ended it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DialResult {
    Success,
    Skipped,
    AtCapacity,
    Bind,
    Egress,
    Hop,
    Destination,
    Refused,
    Timeout,
    Fatal,
}

impl DialResult {
    pub const ALL: [Self; 10] = [
        Self::Success,
        Self::Skipped,
        Self::AtCapacity,
        Self::Bind,
        Self::Egress,
        Self::Hop,
        Self::Destination,
        Self::Refused,
        Self::Timeout,
        Self::Fatal,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Skipped => "skipped",
            Self::AtCapacity => "at_capacity",
            Self::Bind => "bind",
            Self::Egress => "egress",
            Self::Hop => "hop",
            Self::Destination => "destination",
            Self::Refused => "refused",
            Self::Timeout => "timeout",
            Self::Fatal => "fatal",
        }
    }

    pub fn of<T>(result: &Result<T, DialError>) -> Self {
        match result {
            Ok(_) => Self::Success,
            // A spent session budget is counted as a skipped dial.
            Err(DialError::Skipped(_) | DialError::SessionBudget) => Self::Skipped,
            Err(DialError::AtCapacity(_)) => Self::AtCapacity,
            Err(DialError::Bind(_)) => Self::Bind,
            Err(DialError::Egress(_)) => Self::Egress,
            Err(DialError::Hop { .. }) => Self::Hop,
            Err(
                DialError::Destination(_)
                | DialError::I2pNameOffI2p { .. }
                | DialError::NotAnI2pName { .. },
            ) => Self::Destination,
            Err(DialError::Refused(_)) => Self::Refused,
            // The far side's failure, or the I2P leg's own.
            Err(DialError::I2p(fault)) if fault.is_destinations() => Self::Destination,
            Err(DialError::I2p(_)) => Self::Hop,
            Err(DialError::Timeout { .. }) => Self::Timeout,
            Err(DialError::Fatal(_)) => Self::Fatal,
        }
    }

    pub fn is_success(self) -> bool {
        self == Self::Success
    }
}

// Which resolver answered a name: the host's own DNS, DNS servers asked
// from the egress or over a proxy, or the resolver inside a WireGuard
// tunnel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolver {
    Host,
    Routed,
    WireGuard,
}

impl Resolver {
    pub const ALL: [Self; 3] = [Self::Host, Self::Routed, Self::WireGuard];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Host => "host",
            Self::Routed => "routed",
            Self::WireGuard => "wireguard",
        }
    }
}

// How a resolution cache answered: from an answer it held, by waiting on a
// lookup already asking for the name, or by asking itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheOutcome {
    Hit,
    Joined,
    Miss,
}

impl CacheOutcome {
    pub const ALL: [Self; 3] = [Self::Hit, Self::Joined, Self::Miss];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Joined => "joined",
            Self::Miss => "miss",
        }
    }
}

const KINDS: usize = TunnelKind::ALL.len();
const RESULTS: usize = DialResult::ALL.len();
// A ladder has at most eight rungs; anything past that shares the last slot.
pub const RUNGS: usize = 8;

static STREAMS: [[AtomicU64; RESULTS]; KINDS] =
    [const { [const { AtomicU64::new(0) }; RESULTS] }; KINDS];
static SESSION_PREPARES: [[AtomicU64; 2]; KINDS] =
    [const { [const { AtomicU64::new(0) }; 2] }; KINDS];
static SESSION_RETIREMENTS: [AtomicU64; KINDS] = [const { AtomicU64::new(0) }; KINDS];
static RESOLUTIONS: [[AtomicU64; 2]; Resolver::ALL.len()] =
    [const { [const { AtomicU64::new(0) }; 2] }; Resolver::ALL.len()];
static CACHE: [[AtomicU64; CacheOutcome::ALL.len()]; Resolver::ALL.len()] =
    [const { [const { AtomicU64::new(0) }; CacheOutcome::ALL.len()] }; Resolver::ALL.len()];
static RUNG_COOLDOWNS: [AtomicU64; RUNGS] = [const { AtomicU64::new(0) }; RUNGS];
static RUNG_FALLBACKS: [AtomicU64; RUNGS] = [const { AtomicU64::new(0) }; RUNGS];
static REVOCATIONS: AtomicU64 = AtomicU64::new(0);
static DNS_WIRES: [AtomicU64; WireKind::ALL.len()] =
    [const { AtomicU64::new(0) }; WireKind::ALL.len()];
static DNS_TRUST: [AtomicU64; TrustOutcome::ALL.len()] =
    [const { AtomicU64::new(0) }; TrustOutcome::ALL.len()];
// Give-backs a tunnel asked of a side over its share, and their bytes; the
// peers dropped and idle usenet connections retired to answer them.
static SOCKET_GIVE_BACKS: AtomicU64 = AtomicU64::new(0);
static SOCKET_GIVE_BACK_BYTES: AtomicU64 = AtomicU64::new(0);
static SOCKET_PEERS_DROPPED: AtomicU64 = AtomicU64::new(0);
static SOCKET_IDLE_RETIRED: AtomicU64 = AtomicU64::new(0);

fn rung(index: usize) -> usize {
    index.min(RUNGS - 1)
}

// A stream opened through a hop of `kind`.
pub fn record_stream<T>(kind: TunnelKind, result: &Result<T, DialError>) {
    STREAMS[kind as usize][DialResult::of(result) as usize].fetch_add(1, Ordering::Relaxed);
}

pub fn record_session_prepare(kind: TunnelKind, ok: bool) {
    SESSION_PREPARES[kind as usize][usize::from(ok)].fetch_add(1, Ordering::Relaxed);
}

pub fn record_session_retirement(kind: TunnelKind) {
    SESSION_RETIREMENTS[kind as usize].fetch_add(1, Ordering::Relaxed);
}

pub fn record_resolution(resolver: Resolver, ok: bool) {
    RESOLUTIONS[resolver as usize][usize::from(ok)].fetch_add(1, Ordering::Relaxed);
    #[cfg(any(test, feature = "test-support"))]
    counted_here(resolver);
}

pub fn record_cache(resolver: Resolver, outcome: CacheOutcome) {
    CACHE[resolver as usize][outcome as usize].fetch_add(1, Ordering::Relaxed);
    #[cfg(any(test, feature = "test-support"))]
    counted_here(resolver);
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    // The resolutions and cache answers counted on this thread, by
    // resolver. A test on a runtime of one thread reads its own lookups
    // here, whatever other tests count at the same time. A lookup made on a
    // blocking thread is counted on that thread.
    static RESOLVED_HERE: std::cell::Cell<[u64; Resolver::ALL.len()]> =
        const { std::cell::Cell::new([0; Resolver::ALL.len()]) };
}

#[cfg(any(test, feature = "test-support"))]
fn counted_here(resolver: Resolver) {
    RESOLVED_HERE.with(|counted| {
        let mut all = counted.get();
        all[resolver as usize] += 1;
        counted.set(all);
    });
}

// The resolutions and cache answers of `resolver` counted on this thread.
#[cfg(any(test, feature = "test-support"))]
pub fn resolved_here(resolver: Resolver) -> u64 {
    RESOLVED_HERE.with(|counted| counted.get()[resolver as usize])
}

// A lookup of routed DNS came to an answer from a server on `wire`.
pub fn record_dns_wire(wire: WireKind) {
    DNS_WIRES[wire as usize].fetch_add(1, Ordering::Relaxed);
    #[cfg(any(test, feature = "test-support"))]
    WIRES_HERE.with(|counted| {
        let mut all = counted.get();
        all[wire as usize] += 1;
        counted.set(all);
    });
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    // The routed DNS answers and judgements counted on this thread, by wire
    // and by outcome. A test on a runtime of one thread reads its own
    // lookups' counts here, whatever other tests count at the same time.
    static WIRES_HERE: std::cell::Cell<[u64; WireKind::ALL.len()]> =
        const { std::cell::Cell::new([0; WireKind::ALL.len()]) };
    static JUDGED_HERE: std::cell::Cell<[u64; TrustOutcome::ALL.len()]> =
        const { std::cell::Cell::new([0; TrustOutcome::ALL.len()]) };
}

// `dns_snapshot` of the counts made on this thread only.
#[cfg(any(test, feature = "test-support"))]
pub fn dns_here() -> DnsMetricsSnapshot {
    let wires = WIRES_HERE.get();
    let judged = JUDGED_HERE.get();
    DnsMetricsSnapshot {
        wires: WireKind::ALL
            .into_iter()
            .map(|wire| (wire, wires[wire as usize]))
            .collect(),
        trust: TrustOutcome::ALL
            .into_iter()
            .map(|outcome| (outcome, judged[outcome as usize]))
            .collect(),
        dnssec_queries: DNSSEC_QUERIES_HERE.get(),
    }
}

// How a lookup of routed DNS was judged: an answer taken as sent,
// validated or unsigned, or one refused for failing the DNSSEC check. Once per lookup; and bogus once more
// for each address family that failed the check in a lookup the other
// family answered.
pub fn record_dns_trust(outcome: TrustOutcome) {
    DNS_TRUST[outcome as usize].fetch_add(1, Ordering::Relaxed);
    #[cfg(test)]
    TRUST_HERE.with_borrow_mut(|judged| judged.push(outcome));
    #[cfg(any(test, feature = "test-support"))]
    JUDGED_HERE.with(|counted| {
        let mut all = counted.get();
        all[outcome as usize] += 1;
        counted.set(all);
    });
}

#[cfg(test)]
thread_local! {
    // Every outcome counted on this thread, in order. A test on a runtime of
    // one thread reads the outcomes of its own lookups here, whatever other
    // tests count at the same time.
    pub(crate) static TRUST_HERE: std::cell::RefCell<Vec<TrustOutcome>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

// Queries sent to listed servers to check DNSSEC signatures, the address
// queries among them: each counted as it goes out, whether or not a reply
// comes, and again when it is sent again.
static DNSSEC_QUERIES: AtomicU64 = AtomicU64::new(0);

pub fn record_dnssec_queries(sent: u64) {
    DNSSEC_QUERIES.fetch_add(sent, Ordering::Relaxed);
    #[cfg(any(test, feature = "test-support"))]
    DNSSEC_QUERIES_HERE.set(DNSSEC_QUERIES_HERE.get() + sent);
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    // The DNSSEC queries counted on this thread. A test on a runtime of one
    // thread reads its own lookups' queries here, whatever other tests
    // count at the same time.
    static DNSSEC_QUERIES_HERE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn dnssec_queries_here() -> u64 {
    DNSSEC_QUERIES_HERE.get()
}

pub fn dnssec_queries() -> u64 {
    DNSSEC_QUERIES.load(Ordering::Relaxed)
}

// A rung of a ladder was set aside after its path failed.
pub fn record_rung_cooldown(index: usize) {
    RUNG_COOLDOWNS[rung(index)].fetch_add(1, Ordering::Relaxed);
}

// A ladder carried a connection on a rung below its first.
pub fn record_rung_fallback(index: usize) {
    RUNG_FALLBACKS[rung(index)].fetch_add(1, Ordering::Relaxed);
}

// A leg's sockets and streams were revoked.
pub fn record_revocation() {
    REVOCATIONS.fetch_add(1, Ordering::Relaxed);
}

// A tunnel asked a side over its share to give `bytes` back.
pub fn record_socket_give_back(bytes: u64) {
    SOCKET_GIVE_BACKS.fetch_add(1, Ordering::Relaxed);
    SOCKET_GIVE_BACK_BYTES.fetch_add(bytes, Ordering::Relaxed);
}

// Torrent peers dropped to give a tunnel's bytes back.
pub fn record_socket_peers_dropped(peers: u64) {
    SOCKET_PEERS_DROPPED.fetch_add(peers, Ordering::Relaxed);
}

// Idle usenet connections retired to give a tunnel's bytes back.
pub fn record_socket_idle_retired(connections: u64) {
    SOCKET_IDLE_RETIRED.fetch_add(connections, Ordering::Relaxed);
}

// What the browser proxy used a site's stream for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BrowsingRequest {
    Http,
    // A `CONNECT`.
    Tunnel,
}

impl BrowsingRequest {
    pub const ALL: [Self; 2] = [Self::Http, Self::Tunnel];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Tunnel => "tunnel",
        }
    }
}

// How a request of the browser proxy came by its site's stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BrowsingStream {
    Opened,
    // One that carried a request before. A request sent again after such a
    // stream was found dead counts here and as `Opened`.
    Reused,
    // One of those that brought no byte of its answer in time, and was given up.
    Silent,
}

impl BrowsingStream {
    pub const ALL: [Self; 3] = [Self::Opened, Self::Reused, Self::Silent];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Opened => "opened",
            Self::Reused => "reused",
            Self::Silent => "silent",
        }
    }
}

// The stream a site's answer to a request came on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BrowsingAnswer {
    // One opened for the request: the wait is for the stream and the answer.
    Opened,
    // One a request before it had used.
    Reused,
}

impl BrowsingAnswer {
    pub const ALL: [Self; 2] = [Self::Opened, Self::Reused];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Opened => "opened",
            Self::Reused => "reused",
        }
    }
}

// The way a browser's or a site's body, or a tunnel's bytes, went through the browser proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BrowsingBytes {
    // To sites.
    Sent,
    Received,
}

impl BrowsingBytes {
    pub const ALL: [Self; 2] = [Self::Sent, Self::Received];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sent => "sent",
            Self::Received => "received",
        }
    }
}

static BROWSING_ACCEPTED: AtomicU64 = AtomicU64::new(0);
static BROWSING_OPEN: AtomicU64 = AtomicU64::new(0);
static BROWSING_REQUESTS: [AtomicU64; BrowsingRequest::ALL.len()] =
    [const { AtomicU64::new(0) }; BrowsingRequest::ALL.len()];
static BROWSING_STREAMS: [AtomicU64; BrowsingStream::ALL.len()] =
    [const { AtomicU64::new(0) }; BrowsingStream::ALL.len()];
static BROWSING_ANSWERS: [AtomicU64; BrowsingAnswer::ALL.len()] =
    [const { AtomicU64::new(0) }; BrowsingAnswer::ALL.len()];
static BROWSING_ANSWER_WAIT_MILLIS: [AtomicU64; BrowsingAnswer::ALL.len()] =
    [const { AtomicU64::new(0) }; BrowsingAnswer::ALL.len()];
static BROWSING_REFUSALS: [AtomicU64; BrowsingRefusal::ALL.len()] =
    [const { AtomicU64::new(0) }; BrowsingRefusal::ALL.len()];
static BROWSING_BYTES: [AtomicU64; BrowsingBytes::ALL.len()] =
    [const { AtomicU64::new(0) }; BrowsingBytes::ALL.len()];

// The browser proxy took a connection.
pub fn record_browsing_opened() {
    BROWSING_ACCEPTED.fetch_add(1, Ordering::Relaxed);
    BROWSING_OPEN.fetch_add(1, Ordering::Relaxed);
}

pub fn record_browsing_closed() {
    BROWSING_OPEN.fetch_sub(1, Ordering::Relaxed);
}

// A request had a site's stream, opened for it or used before.
pub fn record_browsing_request(request: BrowsingRequest) {
    BROWSING_REQUESTS[request as usize].fetch_add(1, Ordering::Relaxed);
}

pub fn record_browsing_stream(stream: BrowsingStream) {
    BROWSING_STREAMS[stream as usize].fetch_add(1, Ordering::Relaxed);
}

// A site's answer began, `waited` after it was asked for.
pub fn record_browsing_answer(answer: BrowsingAnswer, waited: std::time::Duration) {
    let millis = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX);
    BROWSING_ANSWERS[answer as usize].fetch_add(1, Ordering::Relaxed);
    BROWSING_ANSWER_WAIT_MILLIS[answer as usize].fetch_add(millis, Ordering::Relaxed);
}

pub fn record_browsing_refusal(refusal: BrowsingRefusal) {
    BROWSING_REFUSALS[refusal as usize].fetch_add(1, Ordering::Relaxed);
}

pub fn record_browsing_bytes(way: BrowsingBytes, bytes: u64) {
    BROWSING_BYTES[way as usize].fetch_add(bytes, Ordering::Relaxed);
}

// The browser proxy's counters, apart from the tunnel snapshot as the DNS
// counters are.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BrowsingMetricsSnapshot {
    pub accepted: u64,
    pub open: u64,
    pub requests: Vec<(BrowsingRequest, u64)>,
    pub streams: Vec<(BrowsingStream, u64)>,
    // The answers that began, and the milliseconds waited for them in all.
    pub answers: Vec<(BrowsingAnswer, u64, u64)>,
    pub refusals: Vec<(BrowsingRefusal, u64)>,
    pub bytes: Vec<(BrowsingBytes, u64)>,
}

pub fn browsing_snapshot() -> BrowsingMetricsSnapshot {
    let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    BrowsingMetricsSnapshot {
        accepted: load(&BROWSING_ACCEPTED),
        open: load(&BROWSING_OPEN),
        requests: BrowsingRequest::ALL
            .into_iter()
            .map(|request| (request, load(&BROWSING_REQUESTS[request as usize])))
            .collect(),
        streams: BrowsingStream::ALL
            .into_iter()
            .map(|stream| (stream, load(&BROWSING_STREAMS[stream as usize])))
            .collect(),
        answers: BrowsingAnswer::ALL
            .into_iter()
            .map(|answer| {
                (
                    answer,
                    load(&BROWSING_ANSWERS[answer as usize]),
                    load(&BROWSING_ANSWER_WAIT_MILLIS[answer as usize]),
                )
            })
            .collect(),
        refusals: BrowsingRefusal::ALL
            .into_iter()
            .map(|refusal| (refusal, load(&BROWSING_REFUSALS[refusal as usize])))
            .collect(),
        bytes: BrowsingBytes::ALL
            .into_iter()
            .map(|way| (way, load(&BROWSING_BYTES[way as usize])))
            .collect(),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TunnelMetricsSnapshot {
    pub streams: Vec<(TunnelKind, DialResult, u64)>,
    // (kind, succeeded, failed), for session kinds only.
    pub session_prepares: Vec<(TunnelKind, u64, u64)>,
    pub session_retirements: Vec<(TunnelKind, u64)>,
    // (resolver, succeeded, failed).
    pub resolutions: Vec<(Resolver, u64, u64)>,
    pub cache: Vec<(Resolver, CacheOutcome, u64)>,
    // Indexed by rung.
    pub rung_cooldowns: Vec<u64>,
    pub rung_fallbacks: Vec<u64>,
    pub revocations: u64,
    pub socket_give_backs: u64,
    pub socket_give_back_bytes: u64,
    pub socket_peers_dropped: u64,
    pub socket_idle_retired: u64,
}

pub fn snapshot() -> TunnelMetricsSnapshot {
    let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    TunnelMetricsSnapshot {
        streams: TunnelKind::ALL
            .into_iter()
            .flat_map(|kind| {
                DialResult::ALL.into_iter().map(move |result| {
                    (kind, result, load(&STREAMS[kind as usize][result as usize]))
                })
            })
            .collect(),
        session_prepares: TunnelKind::SESSIONS
            .into_iter()
            .map(|kind| {
                let counts = &SESSION_PREPARES[kind as usize];
                (kind, load(&counts[1]), load(&counts[0]))
            })
            .collect(),
        session_retirements: TunnelKind::SESSIONS
            .into_iter()
            .map(|kind| (kind, load(&SESSION_RETIREMENTS[kind as usize])))
            .collect(),
        resolutions: Resolver::ALL
            .into_iter()
            .map(|resolver| {
                let counts = &RESOLUTIONS[resolver as usize];
                (resolver, load(&counts[1]), load(&counts[0]))
            })
            .collect(),
        cache: Resolver::ALL
            .into_iter()
            .flat_map(|resolver| {
                CacheOutcome::ALL.into_iter().map(move |outcome| {
                    (
                        resolver,
                        outcome,
                        load(&CACHE[resolver as usize][outcome as usize]),
                    )
                })
            })
            .collect(),
        rung_cooldowns: RUNG_COOLDOWNS.iter().map(load).collect(),
        rung_fallbacks: RUNG_FALLBACKS.iter().map(load).collect(),
        revocations: load(&REVOCATIONS),
        socket_give_backs: load(&SOCKET_GIVE_BACKS),
        socket_give_back_bytes: load(&SOCKET_GIVE_BACK_BYTES),
        socket_peers_dropped: load(&SOCKET_PEERS_DROPPED),
        socket_idle_retired: load(&SOCKET_IDLE_RETIRED),
    }
}

// The routed DNS counters, apart from the tunnel snapshot so its shape
// stays as consumers build it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DnsMetricsSnapshot {
    // Answered lookups by the wire of the server that answered.
    pub wires: Vec<(WireKind, u64)>,
    // Lookups by how their answer was judged.
    pub trust: Vec<(TrustOutcome, u64)>,
    // Queries sent to check DNSSEC signatures.
    pub dnssec_queries: u64,
}

pub fn dns_snapshot() -> DnsMetricsSnapshot {
    let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    DnsMetricsSnapshot {
        wires: WireKind::ALL
            .into_iter()
            .map(|wire| (wire, load(&DNS_WIRES[wire as usize])))
            .collect(),
        trust: TrustOutcome::ALL
            .into_iter()
            .map(|outcome| (outcome, load(&DNS_TRUST[outcome as usize])))
            .collect(),
        dnssec_queries: dnssec_queries(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_dial_error_has_its_own_result_label() {
        let io = || std::io::Error::other("x");
        let errors = [
            DialError::Skipped(crate::Skip::NoDestination),
            DialError::AtCapacity(Default::default()),
            DialError::Bind(io()),
            DialError::Egress(io()),
            DialError::Hop {
                proxy: 1,
                source: crate::TunnelError::Configuration(crate::ConfigFault::NoDns),
            },
            DialError::Destination(io()),
            DialError::Refused(io()),
            DialError::Timeout {
                stage: crate::pipe::TimedOut::Stage("x".into()),
            },
            DialError::Fatal(crate::TunnelError::Configuration(crate::ConfigFault::NoDns)),
        ];
        let mut results: Vec<DialResult> = errors
            .into_iter()
            .map(|error| DialResult::of::<()>(&Err(error)))
            .collect();
        results.insert(0, DialResult::of(&Ok::<(), DialError>(())));
        assert_eq!(results, DialResult::ALL);
        let labels: std::collections::HashSet<_> =
            DialResult::ALL.iter().map(|r| r.as_str()).collect();
        assert_eq!(labels.len(), DialResult::ALL.len());
    }

    #[test]
    fn a_rung_past_the_tracked_range_counts_on_the_last_one() {
        assert_eq!(rung(0), 0);
        assert_eq!(rung(RUNGS - 1), RUNGS - 1);
        assert_eq!(rung(RUNGS + 5), RUNGS - 1);
    }
}
