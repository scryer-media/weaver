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
    Admission, Attempt, Build, Built, Decline, Dial, Direction, Event, IssueReason, Label, Link,
    LinkError, Lookup, LookupKind, Near, NetDb, Pass, Pool, RecordSource, Refusal, Reseed,
    Transport,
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
    }
}
