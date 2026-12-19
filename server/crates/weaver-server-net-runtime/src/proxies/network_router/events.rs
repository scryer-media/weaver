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
    Admission, Attempt, Budget, Build, Built, Class, Decline, Dial, Direction, Event, Garlic,
    Inbound, IssueReason, Label, LeaseSet, LeaseSource, Link, LinkError, Lookup, LookupKind, Near,
    NetDb, Pass, Pool, RecordSource, Refusal, Removal, Reseed, SessionPhase, Side, Transport,
    Trigger, Tunnel,
};

/// Histogram bucket bounds in milliseconds. The last bucket is open.
pub const DURATION_BOUNDS_MS: [u64; 11] = [
    50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 20_000, 30_000, 60_000,
];
const BUCKETS: usize = DURATION_BOUNDS_MS.len() + 1;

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
const TRIGGER: usize = Trigger::VALUES.len();
const SOURCE: usize = LeaseSource::VALUES.len();
const REMOVAL: usize = Removal::VALUES.len();
const CLASS: usize = Class::VALUES.len();
/// A garlic session event that is not an opening or an establishment.
const GARLIC: usize = 4 + PHASE;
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
    tunnel_tests: Counts<TEST>,
    tunnels_removed: Counts<{ D * REMOVAL * 2 }>,
    tunnels_expired: Counts<D>,
    drained_bytes: Counts<1>,
    budget_exhausted: Counts<CLASS>,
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
        Garlic::Expired { phase } => Some(4 + phase.id()),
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
    ]
    .into_iter()
    .chain(
        SessionPhase::VALUES
            .iter()
            .map(|&phase| Garlic::Expired { phase }),
    )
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
            tunnel_tests: Counts::new(),
            tunnels_removed: Counts::new(),
            tunnels_expired: Counts::new(),
            drained_bytes: Counts::new(),
            budget_exhausted: Counts::new(),
            ring: Mutex::new(Ring {
                entries: [None; RING],
                next: 0,
            }),
            ring_skipped: Counts::new(),
        }
    }

    /// Counts one event and keeps it in the ring. The ring is skipped,
    /// and the skip counted, while the bundle holds it: the router never
    /// waits here.
    pub fn record(&self, event: &Event, wall_ms: u64) {
        match *event {
            Event::Link(link) => self.link(link),
            Event::NetDb(netdb) => self.netdb(netdb),
            Event::Build(build) => self.build(build),
            Event::Reseed(reseed) => self.reseed(reseed),
            Event::Garlic(event) => self.garlic(event),
            Event::Lease(event) => self.lease(event),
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

    fn garlic(&self, event: Garlic) {
        match event {
            Garlic::Opened { by } => self.garlic_opened.add(by.id(), 1),
            Garlic::Established { by, ms } => self.garlic_establish_ms.observe(by.id(), ms),
            other => {
                if let Some(at) = garlic(other) {
                    self.garlic.add(at, 1)
                }
            }
        }
    }

    fn lease(&self, event: LeaseSet) {
        match event {
            LeaseSet::Published { trigger } => self.leases_published.add(trigger.id(), 1),
            LeaseSet::Confirmed { ms } => self.lease_confirm_ms.observe(0, ms),
            LeaseSet::Verified { ms } => self.lease_verify_ms.observe(0, ms),
            LeaseSet::PeerUpdated { source } => self.peer_leases.add(source.id(), 1),
            // Counted in the router's status.
            LeaseSet::Unconfirmed | LeaseSet::VerifyFailed => {}
        }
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
}
