// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The host's record of what one built-in router generation did. Every
//! event adds to a fixed counter or histogram with a relaxed atomic add and
//! joins a bounded ring for the diagnostics bundle; nothing allocates,
//! waits or writes to the database. Each generation is given its own
//! record through its environment, so two routers never add to one count.
//! The exporter reads the counters at scrape time.

use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering},
};

use weaver_i2p_router::events::{
    AckMove, Admission, Attempt, Budget, Build, Built, Class, Datagram, Decline, Dial, DialEnd,
    Direction, Event, Garlic, Inbound, IssueReason, Label, LeaseLookup, LeaseSet, LeaseSource,
    Link, LinkError, Lookup, LookupEnd, LookupKind, LossRule, MoveCause, Near, NetDb, OpenFailure,
    Pass, PathChange, PathHalf, Pool, ROUND_TRIP_BOUNDS_MS, RecordSource, Refusal, Removal, Reseed,
    ResetCause, STREAM_SIZE_BOUNDS_BYTES, SendLimit, SessionPhase, Side, Stall, Stream, StreamEnd,
    StreamSignal, Transport, Trigger, Tunnel,
};

/// Histogram bucket bounds in milliseconds. The last bucket is open.
pub const DURATION_BOUNDS_MS: [u64; 11] = [
    50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 20_000, 30_000, 60_000,
];
const BUCKETS: usize = DURATION_BOUNDS_MS.len() + 1;
// The router buckets stream round trips against these bounds.
const _: () = {
    let mut at = 0;
    while at < DURATION_BOUNDS_MS.len() {
        assert!(DURATION_BOUNDS_MS[at] == ROUND_TRIP_BOUNDS_MS[at] as u64);
        at += 1;
    }
    assert!(DURATION_BOUNDS_MS.len() == ROUND_TRIP_BOUNDS_MS.len());
};

/// Stream size bucket bounds in bytes, both ways together. The last
/// bucket is open.
pub const SIZE_BOUNDS_BYTES: [u64; 8] = STREAM_SIZE_BOUNDS_BYTES;
const SIZE_BUCKETS: usize = SIZE_BOUNDS_BYTES.len() + 1;

/// Floodfills asked per lease-set lookup: bucket bounds. The last bucket
/// is open.
pub const ASKED_BOUNDS: [u64; 9] = [0, 1, 2, 3, 4, 5, 6, 7, 8];
const ASKED_BUCKETS: usize = ASKED_BOUNDS.len() + 1;

/// Events kept for the diagnostics bundle, newest last.
pub const RING: usize = 512;

const T: usize = Transport::VALUES.len();
const A: usize = Attempt::VALUES.len();
const E: usize = LinkError::VALUES.len();
const K: usize = LookupKind::VALUES.len();
const R: usize = Refusal::VALUES.len();
const S: usize = RecordSource::VALUES.len();
const D: usize = Direction::VALUES.len();
const P: usize = Pool::VALUES.len();
const N: usize = Near::VALUES.len();
const C: usize = Decline::VALUES.len();
const I: usize = IssueReason::VALUES.len();
const Q: usize = Pass::VALUES.len();
const SIDE: usize = Side::VALUES.len();
const PHASE: usize = SessionPhase::VALUES.len();
const STALL: usize = Stall::VALUES.len();
const TRIGGER: usize = Trigger::VALUES.len();
const SOURCE: usize = LeaseSource::VALUES.len();
const REMOVAL: usize = Removal::VALUES.len();
const CLASS: usize = Class::VALUES.len();
const OPEN_FAILURE: usize = OpenFailure::VALUES.len();
const DIAL_END: usize = DialEnd::VALUES.len();
const RESET: usize = ResetCause::VALUES.len();
const END: usize = StreamEnd::VALUES.len();
const LOSS: usize = LossRule::VALUES.len();
const HALF: usize = PathHalf::VALUES.len();
const MOVE: usize = MoveCause::VALUES.len();
const ACK_MOVE: usize = AckMove::VALUES.len();
const SIGNAL: usize = Signal::VALUES.len();
const LIMIT: usize = SendLimit::VALUES.len();
const PATH: usize = PathChange::VALUES.len();
const LEASE_END: usize = LookupEnd::VALUES.len();
/// A garlic session event that is not an opening or an establishment.
const GARLIC: usize = 5 + PHASE + STALL;
/// A tunnel test: passed, or missed on a direction.
const TEST: usize = 1 + D;

/// A dial's result: linked, or the error it failed with.
const DIAL: usize = 1 + E;
/// A lookup's result: found, referred, timed out, or refused for a reason.
const LOOKUP: usize = 3 + R;
/// A record's admission: added, unchanged, or refused for a reason.
const ADMISSION: usize = 2 + R;
/// A build's result: built, unanswered, or refused with a class.
const BUILT: usize = 2 + C;

struct Counts<const LEN: usize>([AtomicU64; LEN]);

impl<const LEN: usize> Counts<LEN> {
    const fn new() -> Self {
        Self([const { AtomicU64::new(0) }; LEN])
    }
    fn add(&self, at: usize, by: u64) {
        self.0[at].fetch_add(by, Ordering::Relaxed);
    }
    fn get(&self, at: usize) -> u64 {
        self.0[at].load(Ordering::Relaxed)
    }
}

/// Per-bucket (not cumulative) counts, the sum in milliseconds, for each
/// of `LEN` label sets.
struct Durations<const LEN: usize> {
    buckets: [[AtomicU64; BUCKETS]; LEN],
    sum_ms: Counts<LEN>,
}

impl<const LEN: usize> Durations<LEN> {
    const fn new() -> Self {
        Self {
            buckets: [const { [const { AtomicU64::new(0) }; BUCKETS] }; LEN],
            sum_ms: Counts::new(),
        }
    }
    fn observe(&self, at: usize, ms: u32) {
        let bucket = DURATION_BOUNDS_MS.partition_point(|&bound| bound < u64::from(ms));
        self.buckets[at][bucket].fetch_add(1, Ordering::Relaxed);
        self.sum_ms.add(at, u64::from(ms));
    }
    fn add(&self, at: usize, bucket: usize, count: u64, sum_ms: u64) {
        if let Some(slot) = self.buckets[at].get(bucket) {
            slot.fetch_add(count, Ordering::Relaxed);
            self.sum_ms.add(at, sum_ms);
        }
    }
    fn get(&self, at: usize) -> Histogram {
        Histogram {
            buckets: std::array::from_fn(|b| self.buckets[at][b].load(Ordering::Relaxed)),
            sum_ms: self.sum_ms.get(at),
        }
    }
}

/// One label set's histogram: per-bucket counts against
/// [`DURATION_BOUNDS_MS`], the open bucket last.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Histogram {
    pub buckets: [u64; BUCKETS],
    pub sum_ms: u64,
}

impl Histogram {
    pub fn count(&self) -> u64 {
        self.buckets.iter().sum()
    }
}

/// Per-bucket stream sizes against [`SIZE_BOUNDS_BYTES`] and their sum.
struct Sizes {
    buckets: [AtomicU64; SIZE_BUCKETS],
    sum: Counts<1>,
}

impl Sizes {
    const fn new() -> Self {
        Self {
            buckets: [const { AtomicU64::new(0) }; SIZE_BUCKETS],
            sum: Counts::new(),
        }
    }
    fn add(&self, bucket: usize, count: u64) {
        if let Some(slot) = self.buckets.get(bucket) {
            slot.fetch_add(count, Ordering::Relaxed);
        }
    }
    fn get(&self) -> SizeHistogram {
        SizeHistogram {
            buckets: std::array::from_fn(|b| self.buckets[b].load(Ordering::Relaxed)),
            sum_bytes: self.sum.get(0),
        }
    }
}

/// Stream sizes: per-bucket counts against [`SIZE_BOUNDS_BYTES`], the
/// open bucket last.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SizeHistogram {
    pub buckets: [u64; SIZE_BUCKETS],
    pub sum_bytes: u64,
}

impl SizeHistogram {
    pub fn count(&self) -> u64 {
        self.buckets.iter().sum()
    }
}

/// What a stream's sender met, as counted apart from its life events.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Signal {
    ChokeSent,
    ChokeReceived,
    Timeout,
    TailProbe,
    BlackoutEntered,
    BlackoutLeft,
    PathWithdrawn,
}

impl Signal {
    pub const VALUES: &[Self] = &[
        Self::ChokeSent,
        Self::ChokeReceived,
        Self::Timeout,
        Self::TailProbe,
        Self::BlackoutEntered,
        Self::BlackoutLeft,
        Self::PathWithdrawn,
    ];
    fn id(self) -> usize {
        match self {
            Self::ChokeSent => 0,
            Self::ChokeReceived => 1,
            Self::Timeout => 2,
            Self::TailProbe => 3,
            Self::BlackoutEntered => 4,
            Self::BlackoutLeft => 5,
            Self::PathWithdrawn => 6,
        }
    }
}

/// Floodfills asked per lease-set lookup: per-bucket counts against
/// [`ASKED_BOUNDS`], the open bucket last, and their sum.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AskedHistogram {
    pub buckets: [u64; ASKED_BUCKETS],
    pub sum: u64,
}

impl AskedHistogram {
    pub fn count(&self) -> u64 {
        self.buckets.iter().sum()
    }
}

struct Ring {
    entries: [Option<(u64, Event)>; RING],
    next: usize,
}

pub struct Events {
    dials_started: Counts<{ T * A }>,
    dials: Counts<{ T * A * DIAL }>,
    dial_ms: Durations<{ T * 2 }>,
    links_ended: Counts<{ T * E }>,
    lookups_sent: Counts<K>,
    lookups: Counts<{ K * LOOKUP }>,
    lookup_ms: Durations<K>,
    records: Counts<{ S * ADMISSION }>,
    builds: Counts<{ D * P * N * BUILT }>,
    build_ms: Durations<{ D * P }>,
    reseed_failures: Counts<I>,
    reseed_passes: Counts<Q>,
    reseed_imported: Counts<1>,
    garlic_opened: Counts<SIDE>,
    garlic_establish_ms: Durations<SIDE>,
    garlic: Counts<GARLIC>,
    leases_published: Counts<TRIGGER>,
    lease_confirm_ms: Durations<1>,
    lease_verify_ms: Durations<1>,
    peer_leases: Counts<SOURCE>,
    lease_lookups: Counts<LEASE_END>,
    lease_lookup_ms: Durations<2>,
    lease_lookup_asked: Counts<ASKED_BUCKETS>,
    lease_lookup_asked_sum: Counts<1>,
    lease_lookup_referred: Counts<1>,
    lease_lookup_lapsed: Counts<1>,
    lease_lookup_late: Counts<1>,
    tunnel_tests: Counts<TEST>,
    tunnels_removed: Counts<{ D * REMOVAL * 2 }>,
    tunnels_expired: Counts<D>,
    drained_bytes: Counts<1>,
    budget_exhausted: Counts<CLASS>,
    stream_open_failures: Counts<OPEN_FAILURE>,
    stream_dials: Counts<DIAL_END>,
    stream_resets_sent: Counts<RESET>,
    streams_closed: Counts<END>,
    stream_bytes: Sizes,
    stream_rtt_ms: Durations<1>,
    stream_losses: Counts<LOSS>,
    stream_lost_packets: Counts<LOSS>,
    stream_moves: Counts<{ HALF * MOVE }>,
    stream_ack_moves: Counts<ACK_MOVE>,
    stream_signals: Counts<SIGNAL>,
    stream_held_ms: Counts<LIMIT>,
    stream_paths: Counts<PATH>,
    ring: Mutex<Ring>,
    /// Events left out of the ring while the bundle was reading it.
    ring_skipped: Counts<1>,
}

impl Default for Events {
    fn default() -> Self {
        Self::new()
    }
}

/// What a router generation is for: the label its record is exported
/// under.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Role {
    /// Carries the route's traffic.
    Serving,
    /// A hidden generation that tests a saved relay's endpoint.
    Discovering,
}

impl Role {
    pub const ALL: [Self; 2] = [Self::Serving, Self::Discovering];
}

fn dial_result(result: Dial) -> usize {
    match result {
        Dial::Linked => 0,
        Dial::Failed(error) => 1 + error.id(),
    }
}

fn lookup_result(result: Lookup) -> usize {
    match result {
        Lookup::Found => 0,
        Lookup::Referred => 1,
        Lookup::TimedOut => 2,
        Lookup::Refused(reason) => 3 + reason.id(),
    }
}

fn admission(result: Admission) -> usize {
    match result {
        Admission::Added => 0,
        Admission::Unchanged => 1,
        Admission::Refused(reason) => 2 + reason.id(),
    }
}

fn built(result: Built) -> usize {
    match result {
        Built::Built => 0,
        Built::Unanswered => 1,
        Built::Refused { at: _, class } => 2 + class.id(),
    }
}

fn garlic(event: Garlic) -> Option<usize> {
    match event {
        Garlic::Opened { by: _ } | Garlic::Established { by: _, ms: _ } => None,
        Garlic::Restarted => Some(0),
        Garlic::Exhausted => Some(1),
        Garlic::Terminated => Some(2),
        Garlic::Displaced => Some(3),
        Garlic::StepDeferred => Some(4),
        Garlic::Expired { phase } => Some(5 + phase.id()),
        Garlic::Stalled { cause } => Some(5 + PHASE + cause.id()),
    }
}

fn test(event: Option<Direction>) -> usize {
    event.map_or(0, |direction| 1 + direction.id())
}

/// Every garlic session event counted apart from openings and
/// establishments, in counter order.
pub fn garlic_events() -> impl Iterator<Item = Garlic> {
    [
        Garlic::Restarted,
        Garlic::Exhausted,
        Garlic::Terminated,
        Garlic::Displaced,
        Garlic::StepDeferred,
    ]
    .into_iter()
    .chain(
        SessionPhase::VALUES
            .iter()
            .map(|&phase| Garlic::Expired { phase }),
    )
    .chain(Stall::VALUES.iter().map(|&cause| Garlic::Stalled { cause }))
}

/// Every tunnel test result: passed (`None`), or missed on a direction.
pub fn tunnel_tests() -> impl Iterator<Item = Option<Direction>> {
    std::iter::once(None).chain(Direction::VALUES.iter().map(|&d| Some(d)))
}

/// Every dial result, in counter order.
pub fn dial_results() -> impl Iterator<Item = Dial> {
    std::iter::once(Dial::Linked).chain(LinkError::VALUES.iter().map(|&e| Dial::Failed(e)))
}

/// Every lookup result, in counter order.
pub fn lookup_results() -> impl Iterator<Item = Lookup> {
    [Lookup::Found, Lookup::Referred, Lookup::TimedOut]
        .into_iter()
        .chain(Refusal::VALUES.iter().map(|&r| Lookup::Refused(r)))
}

/// Every admission, in counter order.
pub fn admissions() -> impl Iterator<Item = Admission> {
    [Admission::Added, Admission::Unchanged]
        .into_iter()
        .chain(Refusal::VALUES.iter().map(|&r| Admission::Refused(r)))
}

/// Every build result, in counter order. A refusal's hop position is not
/// a label.
pub fn build_results() -> impl Iterator<Item = Built> {
    [Built::Built, Built::Unanswered].into_iter().chain(
        Decline::VALUES
            .iter()
            .map(|&class| Built::Refused { at: 0, class }),
    )
}

impl Events {
    /// An empty record.
    pub const fn new() -> Self {
        Self {
            dials_started: Counts::new(),
            dials: Counts::new(),
            dial_ms: Durations::new(),
            links_ended: Counts::new(),
            lookups_sent: Counts::new(),
            lookups: Counts::new(),
            lookup_ms: Durations::new(),
            records: Counts::new(),
            builds: Counts::new(),
            build_ms: Durations::new(),
            reseed_failures: Counts::new(),
            reseed_passes: Counts::new(),
            reseed_imported: Counts::new(),
            garlic_opened: Counts::new(),
            garlic_establish_ms: Durations::new(),
            garlic: Counts::new(),
            leases_published: Counts::new(),
            lease_confirm_ms: Durations::new(),
            lease_verify_ms: Durations::new(),
            peer_leases: Counts::new(),
            lease_lookups: Counts::new(),
            lease_lookup_ms: Durations::new(),
            lease_lookup_asked: Counts::new(),
            lease_lookup_asked_sum: Counts::new(),
            lease_lookup_referred: Counts::new(),
            lease_lookup_lapsed: Counts::new(),
            lease_lookup_late: Counts::new(),
            tunnel_tests: Counts::new(),
            tunnels_removed: Counts::new(),
            tunnels_expired: Counts::new(),
            drained_bytes: Counts::new(),
            budget_exhausted: Counts::new(),
            stream_open_failures: Counts::new(),
            stream_dials: Counts::new(),
            stream_resets_sent: Counts::new(),
            streams_closed: Counts::new(),
            stream_bytes: Sizes::new(),
            stream_rtt_ms: Durations::new(),
            stream_losses: Counts::new(),
            stream_lost_packets: Counts::new(),
            stream_moves: Counts::new(),
            stream_ack_moves: Counts::new(),
            stream_signals: Counts::new(),
            stream_held_ms: Counts::new(),
            stream_paths: Counts::new(),
            ring: Mutex::new(Ring {
                entries: [None; RING],
                next: 0,
            }),
            ring_skipped: Counts::new(),
        }
    }

    /// Counts one event and keeps it in the ring. The ring is skipped,
    /// and the skip counted, while the bundle holds it: the router never
    /// waits here. Stream events that come with every stream or every
    /// loss are counted only, so they cannot push the rest out of the ring.
    pub fn record(&self, event: &Event, wall_ms: u64) {
        match *event {
            Event::Link(link) => self.link(link),
            Event::NetDb(netdb) => self.netdb(netdb),
            Event::Build(build) => self.build(build),
            Event::Reseed(reseed) => self.reseed(reseed),
            Event::Garlic(event) => {
                if !self.garlic(event) {
                    return;
                }
            }
            Event::Lease(event) => {
                if !self.lease(event) {
                    return;
                }
            }
            Event::Tunnel(event) => self.tunnel(event),
            // Their totals are already exported from the router's status;
            // the events only join the ring.
            Event::Inbound(Inbound::Drained { bytes }) => self.drained_bytes.add(0, bytes),
            Event::Inbound(
                Inbound::Delivered { bytes: _ }
                | Inbound::Discarded {
                    reason: _,
                    messages: _,
                    bytes: _,
                }
                | Inbound::FragmentExpired { first: _, count: _ }
                | Inbound::Ssu2Dropped {
                    reason: _,
                    count: _,
                },
            ) => {}
            Event::Budget(Budget::Exhausted { class }) => self.budget_exhausted.add(class.id(), 1),
            Event::Budget(Budget::Refused { class: _, count: _ }) => {}
            // Datagram ports are few and their counts already come as
            // deltas; the events only join the ring.
            Event::Datagram(
                Datagram::Bound
                | Datagram::Unbound
                | Datagram::Moved {
                    sent: _,
                    received: _,
                }
                | Datagram::Dropped { loss: _, count: _ },
            ) => {}
            Event::Stream(stream) => {
                if !self.stream(stream) {
                    return;
                }
            }
        }
        match self.ring.try_lock() {
            Ok(mut ring) => {
                let next = ring.next;
                ring.entries[next % RING] = Some((wall_ms, *event));
                ring.next = next.wrapping_add(1);
            }
            Err(_) => self.ring_skipped.add(0, 1),
        }
    }

    fn link(&self, link: Link) {
        match link {
            Link::Dialing { transport, attempt } => {
                self.dials_started.add(transport.id() * A + attempt.id(), 1)
            }
            Link::Dialed {
                transport,
                attempt,
                ms,
                result,
            } => {
                self.dials.add(
                    (transport.id() * A + attempt.id()) * DIAL + dial_result(result),
                    1,
                );
                let failed = usize::from(matches!(result, Dial::Failed(_)));
                self.dial_ms.observe(transport.id() * 2 + failed, ms);
            }
            Link::Ended { transport, reason } => {
                self.links_ended.add(transport.id() * E + reason.id(), 1)
            }
        }
    }

    fn netdb(&self, netdb: NetDb) {
        match netdb {
            NetDb::LookupSent { kind } => self.lookups_sent.add(kind.id(), 1),
            NetDb::LookupEnded { kind, ms, result } => {
                self.lookups
                    .add(kind.id() * LOOKUP + lookup_result(result), 1);
                self.lookup_ms.observe(kind.id(), ms);
            }
            NetDb::Record { source, result } => self
                .records
                .add(source.id() * ADMISSION + admission(result), 1),
        }
    }

    fn build(&self, build: Build) {
        let Build {
            direction,
            pool,
            hops: _,
            near,
            ms,
            result,
        } = build;
        let at = direction.id() * P + pool.id();
        self.builds
            .add((at * N + near.id()) * BUILT + built(result), 1);
        self.build_ms.observe(at, ms);
    }

    fn reseed(&self, reseed: Reseed) {
        match reseed {
            Reseed::SourceFailed {
                position: _,
                reason,
            } => self.reseed_failures.add(reason.id(), 1),
            Reseed::Finished {
                outcome,
                tried: _,
                productive: _,
                imported,
            } => {
                self.reseed_passes.add(outcome.id(), 1);
                self.reseed_imported.add(0, u64::from(imported));
            }
        }
    }

    /// Counts a session event; true when it also joins the ring. A deferred
    /// key step may come with every message, so it is counted only.
    fn garlic(&self, event: Garlic) -> bool {
        match event {
            Garlic::Opened { by } => self.garlic_opened.add(by.id(), 1),
            Garlic::Established { by, ms } => self.garlic_establish_ms.observe(by.id(), ms),
            Garlic::Restarted
            | Garlic::Stalled { .. }
            | Garlic::Expired { .. }
            | Garlic::Exhausted
            | Garlic::Terminated
            | Garlic::Displaced
            | Garlic::StepDeferred => {
                if let Some(at) = garlic(event) {
                    self.garlic.add(at, 1)
                }
            }
        }
        event != Garlic::StepDeferred
    }

    /// Counts a lease-set event; true when it also joins the ring.
    fn lease(&self, event: LeaseSet) -> bool {
        match event {
            LeaseSet::Published { trigger } => self.leases_published.add(trigger.id(), 1),
            LeaseSet::Confirmed { ms } => self.lease_confirm_ms.observe(0, ms),
            LeaseSet::Verified { ms } => self.lease_verify_ms.observe(0, ms),
            LeaseSet::PeerUpdated { source } => self.peer_leases.add(source.id(), 1),
            // Counted in the router's status.
            LeaseSet::Unconfirmed | LeaseSet::VerifyFailed { .. } => {}
            LeaseSet::Lookup(lookup) => return self.lease_lookup(lookup),
        }
        true
    }

    /// Counts an ended lookup. Found answers and cached misses come with
    /// every open and stay out of the ring; a cached miss sent nothing, so
    /// it is not timed or sized.
    fn lease_lookup(&self, lookup: LeaseLookup) -> bool {
        let LeaseLookup {
            end,
            ms,
            asked,
            referred,
            lapsed,
            late,
        } = lookup;
        self.lease_lookups.add(end.id(), 1);
        let (found, ringed) = match end {
            LookupEnd::Found => (true, false),
            LookupEnd::Missed(_) | LookupEnd::NoTunnels => (false, true),
            LookupEnd::Cached(_) => return false,
        };
        self.lease_lookup_ms.observe(usize::from(!found), ms);
        let bucket = ASKED_BOUNDS.partition_point(|&bound| bound < u64::from(asked));
        self.lease_lookup_asked.add(bucket, 1);
        self.lease_lookup_asked_sum.add(0, u64::from(asked));
        self.lease_lookup_referred.add(0, u64::from(referred));
        self.lease_lookup_lapsed.add(0, u64::from(lapsed));
        self.lease_lookup_late.add(0, u64::from(late));
        ringed
    }

    fn tunnel(&self, event: Tunnel) {
        match event {
            Tunnel::TestPassed => self.tunnel_tests.add(test(None), 1),
            Tunnel::TestMissed { direction } => self.tunnel_tests.add(test(Some(direction)), 1),
            Tunnel::Removed {
                direction,
                reason,
                draining,
            } => self.tunnels_removed.add(
                (direction.id() * REMOVAL + reason.id()) * 2 + usize::from(draining),
                1,
            ),
            Tunnel::Expired { direction } => self.tunnels_expired.add(direction.id(), 1),
        }
    }

    /// Counts a stream report; true when it also joins the ring. Opens,
    /// answers, SYN repeats and undone timeouts are exported from the
    /// router's status.
    fn stream(&self, event: Stream) -> bool {
        match event {
            Stream::ResetReceived { count: _ } => true,
            Stream::OpenFailed { cause, count } => {
                self.stream_open_failures.add(cause.id(), u64::from(count));
                true
            }
            Stream::Dialled { end, count } => {
                self.stream_dials.add(end.id(), u64::from(count));
                end != DialEnd::Opened
            }
            Stream::ResetSent { cause, count } => {
                self.stream_resets_sent.add(cause.id(), u64::from(count));
                true
            }
            Stream::Closed { end, count, bytes } => {
                self.streams_closed.add(end.id(), u64::from(count));
                self.stream_bytes.sum.add(0, bytes);
                end != StreamEnd::Closed
            }
            Stream::Sized { bucket, count } => {
                self.stream_bytes.add(usize::from(bucket), u64::from(count));
                false
            }
            Stream::RoundTrip {
                bucket,
                count,
                sum_ms,
            } => {
                self.stream_rtt_ms
                    .add(0, usize::from(bucket), u64::from(count), sum_ms);
                false
            }
            Stream::Signal { signal, count } => {
                let (signal, ringed) = match signal {
                    StreamSignal::ChokeSent => (Signal::ChokeSent, false),
                    StreamSignal::ChokeReceived => (Signal::ChokeReceived, false),
                    StreamSignal::Timeout => (Signal::Timeout, false),
                    StreamSignal::TailProbe => (Signal::TailProbe, false),
                    StreamSignal::BlackoutEntered => (Signal::BlackoutEntered, true),
                    StreamSignal::BlackoutLeft => (Signal::BlackoutLeft, true),
                    StreamSignal::PathWithdrawn => (Signal::PathWithdrawn, false),
                };
                self.signal(signal, u64::from(count), ringed)
            }
            Stream::Lost {
                rule,
                count,
                packets,
            } => {
                self.stream_losses.add(rule.id(), u64::from(count));
                self.stream_lost_packets.add(rule.id(), packets);
                false
            }
            Stream::PathMoved { half, cause, count } => {
                self.stream_moves
                    .add(half.id() * MOVE + cause.id(), u64::from(count));
                true
            }
            Stream::AckMoved { cause, count } => {
                self.stream_ack_moves.add(cause.id(), u64::from(count));
                false
            }
            Stream::Held { limit, ms } => {
                self.stream_held_ms.add(limit.id(), ms);
                false
            }
            Stream::Path { change, count } => {
                self.stream_paths.add(change.id(), u64::from(count));
                false
            }
        }
    }

    fn signal(&self, signal: Signal, count: u64, ringed: bool) -> bool {
        self.stream_signals.add(signal.id(), count);
        ringed
    }

    pub fn stream_open_failures(&self, cause: OpenFailure) -> u64 {
        self.stream_open_failures.get(cause.id())
    }
    pub fn stream_dials(&self, end: DialEnd) -> u64 {
        self.stream_dials.get(end.id())
    }
    pub fn stream_resets_sent(&self, cause: ResetCause) -> u64 {
        self.stream_resets_sent.get(cause.id())
    }
    pub fn streams_closed(&self, end: StreamEnd) -> u64 {
        self.streams_closed.get(end.id())
    }
    pub fn stream_bytes(&self) -> SizeHistogram {
        self.stream_bytes.get()
    }
    pub fn stream_rtt_ms(&self) -> Histogram {
        self.stream_rtt_ms.get(0)
    }
    pub fn stream_losses(&self, rule: LossRule) -> u64 {
        self.stream_losses.get(rule.id())
    }
    pub fn stream_lost_packets(&self, rule: LossRule) -> u64 {
        self.stream_lost_packets.get(rule.id())
    }
    pub fn stream_moves(&self, half: PathHalf, cause: MoveCause) -> u64 {
        self.stream_moves.get(half.id() * MOVE + cause.id())
    }
    pub fn stream_ack_moves(&self, cause: AckMove) -> u64 {
        self.stream_ack_moves.get(cause.id())
    }
    pub fn stream_signals(&self, signal: Signal) -> u64 {
        self.stream_signals.get(signal.id())
    }
    /// Milliseconds streams were held by `limit`.
    pub fn stream_held_ms(&self, limit: SendLimit) -> u64 {
        self.stream_held_ms.get(limit.id())
    }
    pub fn stream_paths(&self, change: PathChange) -> u64 {
        self.stream_paths.get(change.id())
    }

    pub fn garlic_opened(&self, by: Side) -> u64 {
        self.garlic_opened.get(by.id())
    }
    pub fn garlic_establish_ms(&self, by: Side) -> Histogram {
        self.garlic_establish_ms.get(by.id())
    }
    /// A garlic event from [`garlic_events`].
    pub fn garlic_events(&self, event: Garlic) -> u64 {
        garlic(event).map_or(0, |at| self.garlic.get(at))
    }
    pub fn leases_published(&self, trigger: Trigger) -> u64 {
        self.leases_published.get(trigger.id())
    }
    pub fn lease_confirm_ms(&self) -> Histogram {
        self.lease_confirm_ms.get(0)
    }
    pub fn lease_verify_ms(&self) -> Histogram {
        self.lease_verify_ms.get(0)
    }
    pub fn peer_leases(&self, source: LeaseSource) -> u64 {
        self.peer_leases.get(source.id())
    }
    /// Ended lease-set lookups by how they ended; cached misses share one
    /// count whatever their cause.
    pub fn lease_lookups(&self, end: LookupEnd) -> u64 {
        self.lease_lookups.get(end.id())
    }
    /// Lease-set lookup times, for lookups that found it or missed.
    pub fn lease_lookup_ms(&self, found: bool) -> Histogram {
        self.lease_lookup_ms.get(usize::from(!found))
    }
    pub fn lease_lookup_asked(&self) -> AskedHistogram {
        AskedHistogram {
            buckets: std::array::from_fn(|b| self.lease_lookup_asked.get(b)),
            sum: self.lease_lookup_asked_sum.get(0),
        }
    }
    /// Floodfills asked because another named them.
    pub fn lease_lookup_referred(&self) -> u64 {
        self.lease_lookup_referred.get(0)
    }
    /// Queries that lapsed, each ranking its floodfill after the others.
    pub fn lease_lookup_lapsed(&self) -> u64 {
        self.lease_lookup_lapsed.get(0)
    }
    /// Answers used after their query lapsed.
    pub fn lease_lookup_late(&self) -> u64 {
        self.lease_lookup_late.get(0)
    }
    /// A tunnel test result from [`tunnel_tests`].
    pub fn tunnel_tests(&self, missed: Option<Direction>) -> u64 {
        self.tunnel_tests.get(test(missed))
    }
    pub fn tunnels_removed(&self, direction: Direction, reason: Removal, draining: bool) -> u64 {
        self.tunnels_removed
            .get((direction.id() * REMOVAL + reason.id()) * 2 + usize::from(draining))
    }
    pub fn tunnels_expired(&self, direction: Direction) -> u64 {
        self.tunnels_expired.get(direction.id())
    }
    pub fn drained_bytes(&self) -> u64 {
        self.drained_bytes.get(0)
    }
    pub fn budget_exhausted(&self, class: Class) -> u64 {
        self.budget_exhausted.get(class.id())
    }

    pub fn dials_started(&self, transport: Transport, attempt: Attempt) -> u64 {
        self.dials_started.get(transport.id() * A + attempt.id())
    }
    pub fn dials(&self, transport: Transport, attempt: Attempt, result: Dial) -> u64 {
        self.dials
            .get((transport.id() * A + attempt.id()) * DIAL + dial_result(result))
    }
    /// Dial times on `transport`, for dials that linked or that failed.
    pub fn dial_ms(&self, transport: Transport, linked: bool) -> Histogram {
        self.dial_ms.get(transport.id() * 2 + usize::from(!linked))
    }
    pub fn links_ended(&self, transport: Transport, reason: LinkError) -> u64 {
        self.links_ended.get(transport.id() * E + reason.id())
    }
    pub fn lookups_sent(&self, kind: LookupKind) -> u64 {
        self.lookups_sent.get(kind.id())
    }
    pub fn lookups(&self, kind: LookupKind, result: Lookup) -> u64 {
        self.lookups.get(kind.id() * LOOKUP + lookup_result(result))
    }
    pub fn lookup_ms(&self, kind: LookupKind) -> Histogram {
        self.lookup_ms.get(kind.id())
    }
    pub fn records(&self, source: RecordSource, result: Admission) -> u64 {
        self.records
            .get(source.id() * ADMISSION + admission(result))
    }
    pub fn builds(&self, direction: Direction, pool: Pool, near: Near, result: Built) -> u64 {
        let at = direction.id() * P + pool.id();
        self.builds
            .get((at * N + near.id()) * BUILT + built(result))
    }
    pub fn build_ms(&self, direction: Direction, pool: Pool) -> Histogram {
        self.build_ms.get(direction.id() * P + pool.id())
    }
    pub fn reseed_failures(&self, reason: IssueReason) -> u64 {
        self.reseed_failures.get(reason.id())
    }
    pub fn reseed_passes(&self, outcome: Pass) -> u64 {
        self.reseed_passes.get(outcome.id())
    }
    pub fn reseed_imported(&self) -> u64 {
        self.reseed_imported.get(0)
    }
    pub fn ring_skipped(&self) -> u64 {
        self.ring_skipped.get(0)
    }

    /// The ring's events, oldest first, with their wall-clock times in
    /// Unix milliseconds. Copies at most [`RING`] entries.
    pub fn recent(&self) -> Vec<(u64, Event)> {
        let ring = self
            .ring
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let start = ring.next.saturating_sub(RING);
        (start..ring.next)
            .filter_map(|at| ring.entries[at % RING])
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weaver_i2p_router::events::Termination;

    #[test]
    fn each_event_lands_in_its_own_counter_and_the_ring() {
        let events = Events::new();
        let dialed = Event::Link(Link::Dialed {
            transport: Transport::Ssu2,
            attempt: Attempt::Fallback,
            ms: 300,
            result: Dial::Failed(LinkError::Terminated(Termination::Banned)),
        });
        events.record(&dialed, 7);
        events.record(
            &Event::NetDb(NetDb::LookupEnded {
                kind: LookupKind::Exploratory,
                ms: 40,
                result: Lookup::Refused(Refusal::Date),
            }),
            8,
        );
        events.record(
            &Event::Build(Build {
                direction: Direction::Outbound,
                pool: Pool::Client,
                hops: 3,
                near: Near::Dialled,
                ms: 70_000,
                result: Built::Refused {
                    at: 2,
                    class: Decline::Bandwidth,
                },
            }),
            9,
        );
        for transport in Transport::VALUES {
            for attempt in Attempt::VALUES {
                for result in dial_results() {
                    let want = u64::from(
                        (*transport, *attempt, result)
                            == (
                                Transport::Ssu2,
                                Attempt::Fallback,
                                Dial::Failed(LinkError::Terminated(Termination::Banned)),
                            ),
                    );
                    assert_eq!(events.dials(*transport, *attempt, result), want);
                }
            }
        }
        let failed = events.dial_ms(Transport::Ssu2, false);
        assert_eq!(
            (failed.count(), failed.sum_ms, failed.buckets[3]),
            (1, 300, 1)
        );
        assert_eq!(events.dial_ms(Transport::Ssu2, true).count(), 0);
        for result in lookup_results() {
            let want = u64::from(result == Lookup::Refused(Refusal::Date));
            assert_eq!(events.lookups(LookupKind::Exploratory, result), want);
            assert_eq!(events.lookups(LookupKind::Router, result), 0);
        }
        let refused = Built::Refused {
            at: 0,
            class: Decline::Bandwidth,
        };
        assert_eq!(
            events.builds(Direction::Outbound, Pool::Client, Near::Dialled, refused),
            1
        );
        let build = events.build_ms(Direction::Outbound, Pool::Client);
        assert_eq!(build.buckets[BUCKETS - 1], 1);
        let recent = events.recent();
        assert_eq!(recent.len(), 3);
        assert_eq!(recent[0], (7, dialed));
    }

    #[test]
    fn the_ring_keeps_the_newest_events_in_order() {
        let events = Events::new();
        for at in 0..(RING as u64 + 5) {
            events.record(
                &Event::NetDb(NetDb::LookupSent {
                    kind: LookupKind::Router,
                }),
                at,
            );
        }
        let recent = events.recent();
        assert_eq!(recent.len(), RING);
        assert_eq!(recent.first().map(|e| e.0), Some(5));
        assert_eq!(recent.last().map(|e| e.0), Some(RING as u64 + 4));
        assert_eq!(events.lookups_sent(LookupKind::Router), RING as u64 + 5);
    }

    #[test]
    fn every_label_value_has_a_distinct_counter() {
        let mut seen = std::collections::HashSet::new();
        for result in dial_results() {
            assert!(seen.insert(("dial", dial_result(result))));
        }
        assert_eq!(seen.len(), DIAL);
        for result in lookup_results() {
            assert!(seen.insert(("lookup", lookup_result(result))));
        }
        for result in admissions() {
            assert!(seen.insert(("admission", admission(result))));
        }
        for result in build_results() {
            assert!(seen.insert(("built", built(result))));
        }
        assert_eq!(seen.len(), DIAL + LOOKUP + ADMISSION + BUILT);
        for event in garlic_events() {
            assert!(seen.insert(("garlic", garlic(event).unwrap())));
        }
        for result in tunnel_tests() {
            assert!(seen.insert(("test", test(result))));
        }
        assert_eq!(
            seen.len(),
            DIAL + LOOKUP + ADMISSION + BUILT + GARLIC + TEST
        );
    }

    #[test]
    fn session_lease_and_tunnel_events_land_in_their_counters() {
        let events = Events::new();
        for event in [
            Event::Garlic(Garlic::Opened { by: Side::Remote }),
            Event::Garlic(Garlic::Established {
                by: Side::Remote,
                ms: 400,
            }),
            Event::Garlic(Garlic::Expired {
                phase: SessionPhase::Answering,
            }),
            Event::Lease(LeaseSet::Published {
                trigger: Trigger::VerifyFailed,
            }),
            Event::Lease(LeaseSet::Verified { ms: 12_000 }),
            Event::Tunnel(Tunnel::TestMissed {
                direction: Direction::Outbound,
            }),
            Event::Tunnel(Tunnel::Removed {
                direction: Direction::Inbound,
                reason: Removal::Surplus,
                draining: true,
            }),
            Event::Inbound(Inbound::Drained { bytes: 1_024 }),
            Event::Budget(Budget::Exhausted {
                class: Class::Streams,
            }),
        ] {
            events.record(&event, 1);
        }
        assert_eq!(events.garlic_opened(Side::Remote), 1);
        assert_eq!(events.garlic_opened(Side::Local), 0);
        assert_eq!(events.garlic_establish_ms(Side::Remote).buckets[3], 1);
        for event in garlic_events() {
            let want = u64::from(
                event
                    == Garlic::Expired {
                        phase: SessionPhase::Answering,
                    },
            );
            assert_eq!(events.garlic_events(event), want);
        }
        assert_eq!(events.leases_published(Trigger::VerifyFailed), 1);
        assert_eq!(events.lease_verify_ms().sum_ms, 12_000);
        assert_eq!(events.tunnel_tests(Some(Direction::Outbound)), 1);
        assert_eq!(events.tunnel_tests(None), 0);
        assert_eq!(
            events.tunnels_removed(Direction::Inbound, Removal::Surplus, true),
            1
        );
        assert_eq!(
            events.tunnels_removed(Direction::Inbound, Removal::Surplus, false),
            0
        );
        assert_eq!(events.drained_bytes(), 1_024);
        assert_eq!(events.budget_exhausted(Class::Streams), 1);
        assert_eq!(events.recent().len(), 9);
    }

    #[test]
    fn lease_lookups_land_in_their_counters_and_only_the_misses_in_the_ring() {
        use weaver_i2p_router::events::{LeaseRefusal, LeaseSetType, Missed};
        let events = Events::new();
        let lookup = |end, ms, asked, referred, lapsed, late| {
            Event::Lease(LeaseSet::Lookup(LeaseLookup {
                end,
                ms,
                asked,
                referred,
                lapsed,
                late,
            }))
        };
        let encrypted = Missed::Refused(LeaseRefusal::Format(LeaseSetType::Encrypted));
        let refused = lookup(LookupEnd::Missed(encrypted), 900, 1, 0, 0, 0);
        for event in [
            lookup(LookupEnd::Found, 1_200, 5, 2, 1, 1),
            refused,
            lookup(LookupEnd::Cached(encrypted), 0, 0, 0, 0, 0),
            lookup(LookupEnd::Cached(Missed::NotFound), 0, 0, 0, 0, 0),
            lookup(LookupEnd::Missed(Missed::NoReply), 30_000, 8, 0, 8, 0),
        ] {
            events.record(&event, 1);
        }
        for &end in LookupEnd::VALUES {
            let want = match end {
                LookupEnd::Found | LookupEnd::Missed(Missed::NoReply) => 1,
                LookupEnd::Missed(missed) if missed == encrypted => 1,
                LookupEnd::Cached(_) => 2,
                LookupEnd::Missed(_) | LookupEnd::NoTunnels => 0,
            };
            assert_eq!(events.lease_lookups(end), want, "{end:?}");
        }
        let found = events.lease_lookup_ms(true);
        assert_eq!(
            (found.count(), found.sum_ms, found.buckets[5]),
            (1, 1_200, 1)
        );
        assert_eq!(events.lease_lookup_ms(false).count(), 2);
        let asked = events.lease_lookup_asked();
        assert_eq!(
            (
                asked.count(),
                asked.sum,
                asked.buckets[1],
                asked.buckets[5],
                asked.buckets[8]
            ),
            (3, 14, 1, 1, 1)
        );
        assert_eq!(events.lease_lookup_referred(), 2);
        assert_eq!(events.lease_lookup_lapsed(), 9);
        assert_eq!(events.lease_lookup_late(), 1);
        let recent: Vec<_> = events.recent().into_iter().map(|(_, e)| e).collect();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0], refused);
    }

    #[test]
    fn a_deferred_key_step_is_counted_and_left_out_of_the_ring() {
        let events = Events::new();
        for event in [
            Garlic::StepDeferred,
            Garlic::StepDeferred,
            Garlic::Restarted,
        ] {
            events.record(&Event::Garlic(event), 1);
        }
        assert_eq!(events.garlic_events(Garlic::StepDeferred), 2);
        let recent: Vec<_> = events.recent().into_iter().map(|(_, e)| e).collect();
        assert_eq!(recent, [Event::Garlic(Garlic::Restarted)]);
    }

    #[test]
    fn dial_ends_land_in_their_counters_and_only_the_failures_in_the_ring() {
        let events = Events::new();
        let dialled = |end, count| Event::Stream(Stream::Dialled { end, count });
        let lease = dialled(DialEnd::Lease, 2);
        for event in [
            dialled(DialEnd::Opened, 5),
            lease,
            dialled(DialEnd::Opened, 1),
        ] {
            events.record(&event, 1);
        }
        for &end in DialEnd::VALUES {
            let want = match end {
                DialEnd::Opened => 6,
                DialEnd::Lease => 2,
                DialEnd::Full
                | DialEnd::Sessions
                | DialEnd::Refused
                | DialEnd::NoReply
                | DialEnd::Unanswered
                | DialEnd::Left => 0,
            };
            assert_eq!(events.stream_dials(end), want, "{end:?}");
        }
        let recent: Vec<_> = events.recent().into_iter().map(|(_, e)| e).collect();
        assert_eq!(recent, [lease]);
    }

    #[test]
    fn stream_events_land_in_their_counters_and_only_the_rare_ones_in_the_ring() {
        let events = Events::new();
        let moved = Event::Stream(Stream::PathMoved {
            half: PathHalf::Remote,
            cause: MoveCause::Stalled,
            count: 1,
        });
        for event in [
            Stream::Signal {
                signal: StreamSignal::Timeout,
                count: 2,
            },
            Stream::Signal {
                signal: StreamSignal::PathWithdrawn,
                count: 3,
            },
            Stream::Lost {
                rule: LossRule::Tail,
                count: 1,
                packets: 3,
            },
            Stream::Closed {
                end: StreamEnd::Closed,
                count: 1,
                bytes: 2 << 20,
            },
            Stream::Closed {
                end: StreamEnd::Idle,
                count: 1,
                bytes: 0,
            },
            Stream::Sized {
                bucket: 0,
                count: 1,
            },
            Stream::Sized {
                bucket: 4,
                count: 1,
            },
            Stream::RoundTrip {
                bucket: 4,
                count: 1,
                sum_ms: 700,
            },
            Stream::ResetSent {
                cause: ResetCause::Unaccepted,
                count: 1,
            },
            Stream::Signal {
                signal: StreamSignal::BlackoutEntered,
                count: 1,
            },
            Stream::Held {
                limit: SendLimit::Window,
                ms: 1_500,
            },
            Stream::Held {
                limit: SendLimit::Window,
                ms: 500,
            },
            Stream::Path {
                change: PathChange::Left,
                count: 3,
            },
            Stream::AckMoved {
                cause: AckMove::Last,
                count: 4,
            },
        ] {
            events.record(&Event::Stream(event), 1);
        }
        events.record(&moved, 2);
        assert_eq!(events.stream_signals(Signal::Timeout), 2);
        assert_eq!(events.stream_signals(Signal::PathWithdrawn), 3);
        assert_eq!(events.stream_signals(Signal::BlackoutEntered), 1);
        assert_eq!(events.stream_signals(Signal::BlackoutLeft), 0);
        assert_eq!(events.stream_losses(LossRule::Tail), 1);
        assert_eq!(events.stream_lost_packets(LossRule::Tail), 3);
        assert_eq!(events.stream_losses(LossRule::Time), 0);
        assert_eq!(events.streams_closed(StreamEnd::Closed), 1);
        assert_eq!(events.streams_closed(StreamEnd::Idle), 1);
        let bytes = events.stream_bytes();
        assert_eq!(
            (
                bytes.count(),
                bytes.buckets[0],
                bytes.buckets[4],
                bytes.sum_bytes
            ),
            (2, 1, 1, 2 << 20)
        );
        let rtt = events.stream_rtt_ms();
        assert_eq!((rtt.count(), rtt.buckets[4], rtt.sum_ms), (1, 1, 700));
        assert_eq!(events.stream_resets_sent(ResetCause::Unaccepted), 1);
        assert_eq!(events.stream_moves(PathHalf::Remote, MoveCause::Stalled), 1);
        assert_eq!(events.stream_moves(PathHalf::Local, MoveCause::Stalled), 0);
        assert_eq!(events.stream_held_ms(SendLimit::Window), 2_000);
        assert_eq!(events.stream_held_ms(SendLimit::App), 0);
        assert_eq!(events.stream_paths(PathChange::Left), 3);
        assert_eq!(events.stream_paths(PathChange::Chosen), 0);
        assert_eq!(events.stream_ack_moves(AckMove::Last), 4);
        assert_eq!(events.stream_ack_moves(AckMove::Earlier), 0);
        // Held time, path counts and ACK moves are not kept in the ring.
        // The idle end, the reset, the blackout and the move.
        let recent = events.recent();
        assert_eq!(recent.len(), 4);
        assert_eq!(recent[3], (2, moved));
    }
}
