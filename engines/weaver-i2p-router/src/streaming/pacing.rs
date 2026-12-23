// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One path controller per outbound tunnel and one per remote
//! destination's inbound lease. Each measures its own delivery rate over
//! the last ten round trips and its shortest round trip, paces the streams
//! on it at a gain over that rate, and caps the bytes they hold in flight
//! at twice the product of the two. A reservation covers one packet,
//! including a repair. It does not put a packet in flight or start its
//! retransmission timer.
//!
//! Only delivery moves an estimate. A stream that delivered nothing on a
//! shared hop in the current or the previous round never changes it, and
//! a hop keeps its estimate across a stream's move to another hop.

use super::*;
use crate::{DestHash, RouterHash, tunnels::TunnelId};
use weaver_i2p_proto::lease::Lease;

const CELL: u64 = 1024;
const MIN_RATE: u64 = 4 * 1024;
const MAX_RATE: u64 = 64 * 1024 * 1024;

// Include garlic and fragmentation overhead. Measure delivery in the
// same units as reservations, even when a final packet is tiny.
pub(super) const fn cost(bytes: usize) -> u64 {
    (bytes as u64 + 160).div_ceil(CELL) * CELL
}

/// One full Streaming packet.
pub(super) const PACKET: u64 = cost(MTU);
/// What a hop holds in flight before it has a delivery-rate sample.
pub(super) const INITIAL_WINDOW: u64 = 10 * PACKET;
const MIN_CAP: u64 = 4 * PACKET;
/// The round trip of a stream that has measured none.
const ASSUMED_RTT: Duration = Duration::from_secs(1);

// Gains in 1/1024ths. Start-up doubles the delivery rate per round trip:
// 2/ln2 paces fast enough to double what is in flight each round, and
// ln2/2 drains the queue that start-up built in one round.
const UNIT: u64 = 1024;
const STARTUP_GAIN: u64 = 2955;
const DRAIN_GAIN: u64 = 355;
// Probe a quarter above the rate for a round, drain it for a round, then
// cruise for six.
const CYCLE: [u64; 8] = [1280, 768, 1024, 1024, 1024, 1024, 1024, 1024];
const CRUISE: u8 = 2;
/// Rounds a delivery-rate or aggregation sample counts for.
const RATE_ROUNDS: u64 = 10;
const MIN_RTT_WINDOW: Duration = Duration::from_secs(10);
/// Rounds without a quarter's growth that end start-up.
const FULL_ROUNDS: u8 = 3;
/// A round losing more than one byte in this many sets the loss ceiling.
const LOSS_SHARE: u64 = 50;
/// A clean round that reached the loss ceiling raises it by one part in
/// this many: a ceiling cut to 0.7 of its peak climbs back in about six
/// clean rounds, slower than start-up's doubling so a path that lost at
/// that peak is not refilled to the same loss in one or two rounds.
/// Provisional until the lab's loss cells settle it.
const CEILING_RISE: u64 = 16;
/// The most a hop sends at once: the paced rate over this quantum.
const QUANTUM: Duration = Duration::from_millis(2);
/// The shortest gap between blackout probes on one hop.
const MIN_PROBE_GAP: Duration = Duration::from_millis(10);
/// Repairs without delivery for this long move a stream to another path.
const STALLED: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Eq, PartialEq, Hash)]
enum Hop {
    Local(TunnelId),
    Remote(DestHash, RouterHash, u32),
}

#[derive(Clone, Copy)]
pub(crate) struct Path {
    pub via: TunnelId,
    pub lease: Lease,
}

impl Path {
    fn hops(self, peer: DestHash) -> [Hop; 2] {
        [
            Hop::Local(self.via),
            Hop::Remote(peer, self.lease.gateway, self.lease.tunnel),
        ]
    }
}

const RING: usize = RATE_ROUNDS as usize + 1;

/// The highest value of the last `RATE_ROUNDS` rounds: a deque of
/// decreasing values in a fixed ring, one entry per round at most, so an
/// update is amortised constant time. Rounds are kept modulo 2^32.
#[derive(Clone, Copy)]
struct MaxFilter {
    ring: [(u32, u32); RING],
    head: u8,
    len: u8,
}

impl MaxFilter {
    const EMPTY: Self = Self {
        ring: [(0, 0); RING],
        head: 0,
        len: 0,
    };

    fn at(&self, i: u8) -> usize {
        (usize::from(self.head) + usize::from(i)) % RING
    }

    fn get(&self) -> u64 {
        if self.len == 0 {
            0
        } else {
            u64::from(self.ring[usize::from(self.head)].1)
        }
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn expire(&mut self, round: u64) {
        let round = round as u32;
        while self.len > 0
            && round.wrapping_sub(self.ring[usize::from(self.head)].0) >= RATE_ROUNDS as u32
        {
            self.head = ((usize::from(self.head) + 1) % RING) as u8;
            self.len -= 1;
        }
    }

    fn update(&mut self, round: u64, value: u64) {
        self.expire(round);
        let (round, value) = (round as u32, value.min(u64::from(u32::MAX)) as u32);
        while self.len > 0 && self.ring[self.at(self.len - 1)].1 <= value {
            self.len -= 1;
        }
        if self.len > 0 && self.ring[self.at(self.len - 1)].0 == round {
            return;
        }
        let tail = self.at(self.len);
        self.ring[tail] = (round, value);
        self.len += 1;
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    Startup,
    Drain,
    /// Probing at the gain of this phase of `CYCLE`.
    Cruise(u8),
}

struct Meter {
    users: usize,
    granted: bool,
    /// The grant's bytes per second, or `MAX_RATE`.
    ceiling: u64,
    next: Instant,
    dispatch: Instant,
    inserted: Duration,
    mode: Mode,
    rate: MaxFilter,
    /// Bytes acknowledged ahead of the rate, the aggregation allowance.
    extra: MaxFilter,
    min_rtt: Option<(Duration, Instant)>,
    /// The rate before any sample: the initial window over the stream's
    /// round trip when the hop was first used.
    opening: u64,
    opening_rtt: Duration,
    round: u64,
    // When the round began. A packet sent at or after this, once
    // acknowledged, ends it.
    round_start: Instant,
    round_bytes: u64,
    round_lost: u64,
    round_peak: u64,
    // The flight reached the loss ceiling in this round.
    round_capped: bool,
    // Samples of rounds up to this one are application-limited.
    app_round: Option<u64>,
    full_rate: u64,
    full_rounds: u8,
    loss_cap: Option<u64>,
    flight: u64,
    heard: Instant,
    probe_at: Instant,
    epoch: Instant,
    epoch_bytes: u64,
}

/// What an ACK delivered to a stream.
#[derive(Clone, Copy, Default)]
pub(super) struct Delivery {
    pub bytes: u64,
    /// The latest send among the packets it newly acknowledged.
    pub newest: Option<Instant>,
    /// The round trip it measured.
    pub rtt: Option<Duration>,
}

fn per_second(bytes: u64, over: Duration) -> u64 {
    (u128::from(bytes) * 1_000_000 / over.as_micros().max(1)) as u64
}

fn over(rate: u64, time: Duration) -> u64 {
    (u128::from(rate) * time.as_micros() / 1_000_000) as u64
}

impl Meter {
    fn new(now: Instant, rtt: Option<Duration>) -> Self {
        let rtt = rtt.unwrap_or(ASSUMED_RTT);
        Self {
            users: 0,
            granted: false,
            ceiling: MAX_RATE,
            next: now,
            dispatch: now,
            inserted: Duration::ZERO,
            mode: Mode::Startup,
            rate: MaxFilter::EMPTY,
            extra: MaxFilter::EMPTY,
            min_rtt: None,
            opening: per_second(INITIAL_WINDOW, rtt).clamp(MIN_RATE, MAX_RATE),
            opening_rtt: rtt,
            round: 0,
            round_start: now,
            round_bytes: 0,
            round_lost: 0,
            round_peak: 0,
            round_capped: false,
            app_round: None,
            full_rate: 0,
            full_rounds: 0,
            loss_cap: None,
            flight: 0,
            heard: now,
            probe_at: now,
            epoch: now,
            epoch_bytes: 0,
        }
    }

    fn min_rtt(&self) -> Duration {
        self.min_rtt.map_or(self.opening_rtt, |(min, _)| min)
    }

    /// The delivery rate: the highest sample of the last ten rounds. The
    /// start only grows from the opening rate.
    fn bandwidth(&self) -> u64 {
        if self.mode == Mode::Startup {
            self.rate.get().max(self.opening)
        } else if self.rate.is_empty() {
            self.opening
        } else {
            self.rate.get()
        }
    }

    fn bdp(&self) -> u64 {
        over(self.bandwidth(), self.min_rtt())
    }

    fn gain(&self) -> u64 {
        match self.mode {
            Mode::Startup => STARTUP_GAIN,
            Mode::Drain => DRAIN_GAIN,
            Mode::Cruise(phase) => CYCLE[usize::from(phase)],
        }
    }

    fn pacing_rate(&self) -> u64 {
        (self.bandwidth() * self.gain() / UNIT)
            .clamp(MIN_RATE, MAX_RATE)
            .min(self.ceiling)
    }

    fn gap(&self, cost: u64) -> Duration {
        Duration::from_nanos(cost * 1_000_000_000 / self.pacing_rate())
    }

    /// The bytes the hop holds in flight at most: twice the delivery rate
    /// over the shortest round trip, with the ACK-aggregation allowance,
    /// never less than the initial window in the start, and never more
    /// than the loss ceiling.
    fn cap(&self) -> u64 {
        let cap = if self.rate.is_empty() {
            INITIAL_WINDOW
        } else {
            let bdp = self.bdp();
            2 * bdp + self.extra.get().min(bdp)
        };
        let cap = cap.max(if self.mode == Mode::Startup {
            INITIAL_WINDOW
        } else {
            MIN_CAP
        });
        self.loss_cap.map_or(cap, |ceiling| cap.min(ceiling))
    }

    fn observe_rtt(&mut self, rtt: Duration, now: Instant) {
        if self.min_rtt.is_none_or(|(min, at)| {
            rtt <= min || now.saturating_duration_since(at) >= MIN_RTT_WINDOW
        }) {
            self.min_rtt = Some((rtt, now));
        }
    }

    fn ack(&mut self, now: Instant, delivery: Delivery) {
        self.heard = now;
        if let Some(rtt) = delivery.rtt {
            self.observe_rtt(rtt, now);
        }
        self.round_bytes += delivery.bytes;
        // ACKs that arrive together carry more than the rate over their
        // interval. Allow for the largest such excess of the last rounds.
        let expected = over(self.bandwidth(), now.saturating_duration_since(self.epoch));
        if self.epoch_bytes <= expected {
            self.epoch = now;
            self.epoch_bytes = 0;
        }
        self.epoch_bytes += delivery.bytes;
        let excess = self.epoch_bytes.saturating_sub(over(
            self.bandwidth(),
            now.saturating_duration_since(self.epoch),
        ));
        self.extra.update(self.round, excess);
        if delivery.newest.is_some_and(|sent| sent >= self.round_start) {
            self.end_round(now);
        }
    }

    fn end_round(&mut self, now: Instant) {
        let sample = per_second(
            self.round_bytes,
            now.saturating_duration_since(self.round_start),
        );
        let limited = self.app_round.is_some_and(|round| round >= self.round);
        let lossy = self.round_lost > 0
            && self.round_lost * LOSS_SHARE > self.round_bytes + self.round_lost;
        self.round += 1;
        self.rate.expire(self.round);
        self.extra.expire(self.round);
        // A round the application left short counts only when it shows
        // more than the hop has, or when nothing else is left.
        if !limited || self.rate.is_empty() || sample > self.rate.get() {
            self.rate.update(self.round, sample);
        }
        if lossy {
            self.loss_cap = Some((self.round_peak * 7 / 10).max(MIN_CAP));
        } else if self.round_capped
            && let Some(ceiling) = &mut self.loss_cap
        {
            *ceiling += *ceiling / CEILING_RISE;
        }
        match self.mode {
            Mode::Startup if lossy => self.mode = Mode::Drain,
            Mode::Startup if !limited => {
                let rate = self.rate.get();
                if rate >= self.full_rate + self.full_rate / 4 {
                    self.full_rate = rate;
                    self.full_rounds = 0;
                } else {
                    self.full_rounds += 1;
                    if self.full_rounds >= FULL_ROUNDS {
                        self.mode = Mode::Drain;
                    }
                }
            }
            Mode::Startup | Mode::Drain => {}
            Mode::Cruise(phase) => self.mode = Mode::Cruise((phase + 1) % CYCLE.len() as u8),
        }
        self.drained();
        self.round_start = now;
        self.round_bytes = 0;
        self.round_lost = 0;
        self.round_peak = self.flight;
        self.round_capped = false;
    }

    fn drained(&mut self) {
        if self.mode == Mode::Drain && self.flight <= self.bdp() {
            self.mode = Mode::Cruise(CRUISE);
        }
    }

    fn set_flight(&mut self, flight: u64) {
        self.flight = flight;
        self.round_peak = self.round_peak.max(flight);
        if self
            .loss_cap
            .is_some_and(|ceiling| flight + PACKET > ceiling)
        {
            self.round_capped = true;
        }
        self.drained();
    }

    fn lost(&mut self, cost: u64) {
        self.round_lost += cost;
    }

    // An unused path wins first. For occupied paths, balance stream
    // counts against measured capacity. A grant can reduce this estimate
    // but cannot claim unobserved throughput.
    fn load(&self) -> u64 {
        self.users as u64 * MAX_RATE / self.bandwidth().min(self.ceiling).max(1)
    }

    fn available(&self, now: Instant) -> Instant {
        // Timer granularity must not throttle a high-rate link to one
        // packet per runtime tick. Never bank idle credit.
        self.next.checked_sub(QUANTUM).unwrap_or(now)
    }

    fn sent(&mut self, now: Instant, cost: u64) {
        // A late runtime wake may release several reservations together.
        // Preserve spacing even in that case.
        self.dispatch = now + self.gap(cost).saturating_sub(QUANTUM);
    }
}

/// Idle outbound tunnels whose estimates are kept while attached.
const KEPT_TUNNELS: usize = 2 * crate::address::MAX_QUANTITY as usize;
/// Idle leases of one destination whose estimates are kept while it has
/// streams, the most recently used last. A lease set carries up to 16
/// leases (`MAX_NUM_LEASES`, LeaseSet.h); a peer publishes 2 by Java's
/// default (`TunnelPoolSettings.DEFAULT_QUANTITY`) and 5 by i2pd's
/// (`DEFAULT_INBOUND_TUNNELS_QUANTITY`, Destination.h). 4 keeps a Java
/// peer's lease set across one rotation and most of an i2pd peer's, each
/// charged while it is kept. Provisional until the lab's loss cells settle
/// it.
const KEPT_LEASES: usize = 4;
// Tunnel meters, kept or in use, and the attached set, with bucket slack.
// A stream on a tunnel that leaves the attached set moves off it.
pub(super) const GRANT_BYTES: usize =
    2 * KEPT_TUNNELS * (size_of::<(Hop, Meter)>() + size_of::<TunnelId>() * 2 + 2);
/// The leases one destination publishes at most (`MAX_NUM_LEASES`,
/// LeaseSet.h): the lease meters its streams can hold in use.
pub(super) const LEASES: usize = 16;
/// One lease meter in use, with bucket slack. A destination's first
/// `LEASES` streams each hold one; tunnel meters are the address's own,
/// within `GRANT_BYTES`.
pub(super) const LEASE_METER_BYTES: usize = 2 * (size_of::<(Hop, Meter)>() + 1);
/// A destination's entry, with bucket slack. Its kept leases charge
/// their own meters while they are kept.
pub(super) const PEER_ENTRY_BYTES: usize = 2 * (size_of::<(DestHash, Peer)>() + 1);
/// One kept lease: its meter and its place in its destination's list,
/// with bucket slack.
pub(super) const KEPT_METER_BYTES: usize =
    2 * (size_of::<(Hop, Meter)>() + 1 + size_of::<(Hop, Charge)>());

/// Seconds before its end at which a lease stops taking new streams, and
/// a destination is looked up again: i2pd's `LEASE_ENDDATE_THRESHOLD`.
pub(crate) const LEASE_LEAD: u32 = 51;

#[derive(Default)]
struct Peer {
    lanes: usize,
    kept: Vec<(Hop, Charge)>,
}

pub(super) struct Pacing {
    budget: Budget,
    meters: HashMap<Hop, Meter>,
    // The streams with a path on each outbound tunnel.
    on_via: HashMap<TunnelId, HashSet<u32>>,
    peers: HashMap<DestHash, Peer>,
    attached: HashSet<TunnelId>,
    // Idle tunnel meters, the most recently used last.
    kept: Vec<TunnelId>,
}

/// How much a stream may hold in flight.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) struct Room {
    /// Bytes.
    pub cap: u64,
    /// When the stream may send again if the cap holds it.
    pub wake: Option<Instant>,
    /// A hop has heard nothing for the tail-probe bound and admits only
    /// probes.
    pub blackout: bool,
    /// A full hop has heard nothing for the tail-probe bound, whether or
    /// not this call admits its probe.
    pub silent: bool,
}

/// What a stream's send window holds when it is routed.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Flight {
    /// Nothing outstanding.
    Drained,
    Open,
    /// Resending a packet that timed out on the current path.
    TimedOut,
}

#[derive(Default)]
pub(super) struct Lane {
    pub id: u32,
    peer: Option<DestHash>,
    pub path: Option<Path>,
    // Comparison only. A parked path owns no meters or reservations
    // and can never be used for dispatch without a new live offer.
    pub parked: Option<Path>,
    pub reserved: Option<Instant>,
    booked: [Option<Duration>; 2],
    pub repairing_since: Option<Instant>,
    // An ACK has advanced since this path was chosen.
    answered: bool,
    // The round of each hop in which this stream last delivered.
    delivered: [Option<u64>; 2],
    // The bytes this stream counts in its hops' flight.
    flight: u64,
    // The stream's smoothed round trip, for a hop it opens.
    rtt: Option<Duration>,
    // Which clock held the last booking that had to wait.
    pub held: Option<super::limits::Limit>,
}

impl Lane {
    pub fn new(id: u32) -> Self {
        Self {
            id,
            ..Self::default()
        }
    }

    fn hops(&self) -> Option<[Hop; 2]> {
        Some(self.path?.hops(self.peer?))
    }

    fn progress(&mut self) {
        self.repairing_since = None;
        self.answered = true;
        // A probe wait has no place in either queue. Real reservations
        // must keep their position even when an ACK arrives early.
        if self.booked == [None; 2] {
            self.reserved = None;
        }
    }
}

#[cfg(test)]
impl Default for Pacing {
    fn default() -> Self {
        Self::new(Budget::new(64).unwrap())
    }
}

impl Pacing {
    pub(super) fn new(budget: Budget) -> Self {
        Self {
            budget,
            meters: HashMap::new(),
            on_via: HashMap::new(),
            peers: HashMap::new(),
            attached: HashSet::new(),
            kept: Vec::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn room(&self) -> usize {
        self.meters.capacity()
            + self.on_via.capacity()
            + self.peers.capacity()
            + self.attached.capacity()
            + self.kept.capacity()
    }

    pub fn idle(&mut self) {
        debug_assert!(self.meters.values().all(|m| m.users == 0) && self.peers.is_empty());
        self.on_via = HashMap::new();
        self.peers = HashMap::new();
        self.meters.shrink_to_fit();
    }

    /// Keep the estimates of idle tunnels still attached, and drop the
    /// rest. Linear in the kept and attached tunnels.
    pub fn retain(&mut self, attached: &[TunnelId]) {
        self.attached.clear();
        self.attached.extend(attached.iter().copied());
        super::shrink::trim(&mut self.attached);
        let (meters, live) = (&mut self.meters, &self.attached);
        self.kept.retain(|via| {
            let keep = live.contains(via);
            if !keep {
                meters.remove(&Hop::Local(*via));
            }
            keep
        });
        super::shrink::trim(&mut self.kept);
    }

    /// The streams with a path on a tunnel outside `live`.
    pub fn off<'a>(&'a self, live: &'a HashSet<TunnelId>) -> impl Iterator<Item = u32> + 'a {
        self.on_via
            .iter()
            .filter(|(via, _)| !live.contains(via))
            .flat_map(|(_, ids)| ids.iter().copied())
    }

    // All streams on this outbound tunnel share its grant. Neither
    // another local tunnel nor the remote lease inherits that ceiling.
    pub fn limit(&mut self, via: TunnelId, bytes_per_second: u64) {
        let meter = self.meters.get_mut(&Hop::Local(via)).unwrap();
        meter.granted = true;
        meter.ceiling = bytes_per_second.clamp(1, MAX_RATE);
    }

    fn unuse(&mut self, hop: Hop, peer: DestHash) {
        let meter = self.meters.get_mut(&hop).unwrap();
        meter.users -= 1;
        if meter.users > 0 {
            return;
        }
        match hop {
            Hop::Local(via) if self.attached.contains(&via) => {
                self.kept.push(via);
                if self.kept.len() > KEPT_TUNNELS {
                    let old = self.kept.remove(0);
                    self.meters.remove(&Hop::Local(old));
                }
            }
            Hop::Local(_) => {
                self.meters.remove(&hop);
            }
            Hop::Remote(..) => {
                let kept = &mut self.peers.get_mut(&peer).unwrap().kept;
                // At the bound the oldest lease's charge carries the newest.
                let charge = if kept.len() == KEPT_LEASES {
                    let (old, charge) = kept.remove(0);
                    self.meters.remove(&old);
                    Some(charge)
                } else {
                    self.budget.charge(Class::Streams, KEPT_METER_BYTES).ok()
                };
                match charge {
                    Some(charge) => kept.push((hop, charge)),
                    // Refused, the estimate is not kept: the lease is
                    // measured afresh when a stream takes it again.
                    None => {
                        self.meters.remove(&hop);
                    }
                }
            }
        }
    }

    fn reuse(&mut self, hop: Hop, peer: DestHash, now: Instant, rtt: Option<Duration>) {
        let meter = self
            .meters
            .entry(hop)
            .or_insert_with(|| Meter::new(now, rtt));
        meter.users += 1;
        if meter.users == 1 {
            match hop {
                Hop::Local(via) => {
                    if let Some(at) = self.kept.iter().position(|&id| id == via) {
                        self.kept.remove(at);
                        super::shrink::trim(&mut self.kept);
                    }
                }
                Hop::Remote(..) => {
                    let kept = &mut self.peers.get_mut(&peer).unwrap().kept;
                    if let Some(at) = kept.iter().position(|(id, _)| *id == hop) {
                        // In use again, it is charged as its stream's.
                        drop(kept.remove(at));
                        super::shrink::trim(kept);
                    }
                }
            }
        }
    }

    pub fn release(&mut self, lane: &mut Lane) {
        lane.parked = None;
        lane.reserved = None;
        let Some(hops) = lane.hops() else { return };
        let peer = lane.peer.unwrap();
        let path = lane.path.take().unwrap();
        for hop in hops {
            let meter = self.meters.get_mut(&hop).unwrap();
            meter.flight = meter.flight.saturating_sub(lane.flight);
            self.unuse(hop, peer);
        }
        lane.flight = 0;
        lane.delivered = [None; 2];
        let ids = self.on_via.get_mut(&path.via).unwrap();
        ids.remove(&lane.id);
        if ids.is_empty() {
            self.on_via.remove(&path.via);
            super::shrink::trim(&mut self.on_via);
        } else {
            super::shrink::trim(ids);
        }
        let entry = self.peers.get_mut(&peer).unwrap();
        entry.lanes -= 1;
        if entry.lanes == 0 {
            for (hop, _) in self.peers.remove(&peer).unwrap().kept {
                self.meters.remove(&hop);
            }
            super::shrink::trim(&mut self.peers);
        }
        super::shrink::trim(&mut self.meters);
    }

    #[cfg(test)]
    fn select(
        &mut self,
        lane: &mut Lane,
        local: &[TunnelId],
        remote: &[Lease],
        wall: u32,
        seed: u32,
        now: Instant,
    ) {
        self.route(
            lane,
            tests::PEER,
            &scheduler::Routes {
                local,
                remote,
                wall,
                grants: &[],
                opening: false,
            },
            Flight::Open,
            seed,
            now,
        );
    }

    /// After a timeout of a packet sent on the current path, with no
    /// answer since that path was chosen, take the next live lease and the
    /// next outbound tunnel in order, as i2pd moves a stream on its
    /// resends (`Stream::HandleResendTimer`): each is tried before any
    /// twice. A single lease or tunnel is kept.
    pub fn route(
        &mut self,
        lane: &mut Lane,
        peer: DestHash,
        routes: &scheduler::Routes<'_>,
        flight: Flight,
        seed: u32,
        now: Instant,
    ) -> Option<crate::events::MoveCause> {
        let drained = flight == Flight::Drained;
        debug_assert!(lane.peer.is_none_or(|known| known == peer));
        lane.peer = Some(peer);
        let local = routes.local;
        let remote = routes.remote;
        let live = |lease: &Lease| lease.expires > routes.wall;
        let usable = Self::usable(remote, routes.wall);
        let old = lane.path;
        // Move a stalled stream only after repeated repairs without
        // delivery. A working stream remains sticky through reordering.
        let stalled = lane
            .repairing_since
            .is_some_and(|at| now.duration_since(at) >= STALLED);
        // A peer may publish its first lease before the rest of its
        // inbound pool is ready. Reconsider a shared half only between
        // flights, when we have neither outstanding data nor a booking.
        let spread =
            drained && !stalled && lane.reserved.is_none() && (local.len() > 1 || remote.len() > 1);
        let rotated = old
            .filter(|_| flight == Flight::TimedOut && !lane.answered)
            .and_then(|path| Self::rotation(path, local, remote, routes.wall));
        if rotated.is_none()
            && !stalled
            && !spread
            && let Some(path) = old
            && local.contains(&path.via)
            && let Some(&lease) = remote.iter().find(|l| {
                // A lease near its end is left between flights.
                (if drained { usable(l) } else { live(l) })
                    && l.gateway == path.lease.gateway
                    && l.tunnel == path.lease.tunnel
            })
        {
            lane.path = Some(Path { lease, ..path });
            return None;
        }
        // An unused path can take one of several senders. Once it has
        // a user, stay sticky. Preserve the surviving half on renewal.
        let key = |candidate: Hop, side: usize, tie: u32| {
            let load = self.meters.get(&candidate).map_or(0, Meter::load);
            let prefer = old.is_none_or(|path| {
                let previous = path.hops(peer)[side];
                if stalled {
                    candidate != previous
                } else {
                    candidate == previous
                        || (spread && load == 0 && self.meters[&previous].users > 1)
                }
            });
            (!prefer, load, tie)
        };
        let (via, lease) = match rotated {
            Some((via, lease)) => (Some(via), Some(lease)),
            None => (
                local
                    .iter()
                    .copied()
                    .min_by_key(|&id| key(Hop::Local(id), 0, id.get().get() ^ seed)),
                remote.iter().copied().filter(usable).min_by_key(|l| {
                    key(
                        Hop::Remote(peer, l.gateway, l.tunnel),
                        1,
                        l.tunnel ^ seed.rotate_left(16),
                    )
                }),
            ),
        };
        let (Some(via), Some(lease)) = (via, lease) else {
            let parked = old.or(lane.parked);
            self.release(lane);
            lane.parked = parked;
            return None;
        };
        let path = Path { via, lease };
        lane.repairing_since = None;
        if old.is_some_and(|p| p.hops(peer) == path.hops(peer)) {
            lane.path = Some(path);
            return None;
        }
        use crate::events::MoveCause;
        let cause = old.map(|_| match () {
            () if rotated.is_some() => MoveCause::Timeout,
            () if stalled => MoveCause::Stalled,
            () if spread => MoveCause::Spread,
            () => MoveCause::Gone,
        });
        // Take the new hops before leaving the old ones, so a hop on both
        // keeps its meter and a destination keeps its leases' estimates.
        self.peers.entry(peer).or_default().lanes += 1;
        for hop in path.hops(peer) {
            self.reuse(hop, peer, now, lane.rtt);
        }
        self.release(lane);
        self.on_via.entry(via).or_default().insert(lane.id);
        lane.path = Some(path);
        lane.answered = false;
        cause
    }

    /// Which leases a stream may move to: those with more than
    /// `LEASE_LEAD` seconds left, or with none, the live one that ends
    /// last (i2pd `LEASE_ENDDATE_THRESHOLD`, LeaseSet.h:35, and its use in
    /// `Stream::UpdateCurrentRemoteLease`, Streaming.cpp:1615-1625).
    fn usable(remote: &[Lease], wall: u32) -> impl Fn(&Lease) -> bool + use<> {
        let lead = wall.saturating_add(LEASE_LEAD);
        let floor = if remote.iter().any(|l| l.expires > lead) {
            lead
        } else {
            remote
                .iter()
                .map(|l| l.expires)
                .filter(|&end| end > wall)
                .max()
                .map_or(u32::MAX, |end| end - 1)
        };
        move |lease: &Lease| lease.expires > floor
    }

    // The tunnel and usable lease after the current ones, in list order.
    // None when the current path is no longer offered.
    fn rotation(
        path: Path,
        local: &[TunnelId],
        remote: &[Lease],
        wall: u32,
    ) -> Option<(TunnelId, Lease)> {
        let at = local.iter().position(|&id| id == path.via)?;
        let via = local[(at + 1) % local.len()];
        let at = remote
            .iter()
            .position(|l| l.gateway == path.lease.gateway && l.tunnel == path.lease.tunnel)?;
        let usable = Self::usable(remote, wall);
        let lease = remote[at + 1..]
            .iter()
            .chain(&remote[..=at])
            .copied()
            .find(|l| usable(l))?;
        Some((via, lease))
    }

    /// Count the stream's bytes in flight on its hops, and return the most
    /// it may hold: its own flight and the room its hops have left. After
    /// nothing has been heard on a hop for `wait`, the tail-probe bound,
    /// the hop admits one more packet per shortest round trip.
    pub fn window(
        &mut self,
        lane: &mut Lane,
        now: Instant,
        flight: u64,
        rtt: Option<Duration>,
        wait: Duration,
    ) -> Room {
        lane.rtt = rtt;
        let Some(hops) = lane.hops() else {
            lane.flight = flight;
            return Room {
                cap: INITIAL_WINDOW,
                wake: None,
                blackout: false,
                silent: false,
            };
        };
        let mut room = u64::MAX;
        let mut wake = None;
        let mut blackout = false;
        for hop in hops {
            let meter = self.meters.get_mut(&hop).unwrap();
            let total = (meter.flight + flight).saturating_sub(lane.flight);
            meter.set_flight(total);
            let mut free = meter.cap().saturating_sub(total);
            if free < PACKET {
                let silent = meter.heard.max(meter.round_start) + wait;
                if now < silent {
                    wake = wake.max(Some(silent));
                } else {
                    blackout = true;
                    if now >= meter.probe_at {
                        free = PACKET;
                        meter.probe_at = now + meter.min_rtt().max(MIN_PROBE_GAP);
                    } else {
                        wake = wake.max(Some(meter.probe_at));
                    }
                }
            }
            room = room.min(free);
        }
        lane.flight = flight;
        let cap = flight.saturating_add(room);
        let held = cap < flight + PACKET;
        Room {
            cap,
            wake: wake.filter(|_| held),
            blackout: blackout && held,
            silent: blackout,
        }
    }

    /// The stream had nothing to send with room on its hops: their next
    /// rounds' samples are application-limited.
    pub fn app_limited(&mut self, lane: &Lane) {
        if let Some(hops) = lane.hops() {
            for hop in hops {
                let meter = self.meters.get_mut(&hop).unwrap();
                if meter.flight + PACKET <= meter.cap() {
                    meter.app_round = Some(meter.round + 1);
                }
            }
        }
    }

    #[cfg(test)]
    fn ack(&mut self, lane: &mut Lane, now: Instant, bytes: u64) {
        self.feedback(
            lane,
            now,
            Delivery {
                bytes,
                newest: Some(now),
                rtt: None,
            },
        );
    }

    pub fn feedback(&mut self, lane: &mut Lane, now: Instant, delivery: Delivery) {
        if delivery.bytes == 0 {
            return;
        }
        let Some(hops) = lane.hops() else { return };
        lane.progress();
        for (i, hop) in hops.into_iter().enumerate() {
            let meter = self.meters.get_mut(&hop).unwrap();
            meter.ack(now, delivery);
            lane.delivered[i] = Some(meter.round);
        }
    }

    // An ACK for an old sequence repaired here ends the blackout but
    // does not establish capacity.
    pub fn migrated_progress(&mut self, lane: &mut Lane, now: Instant) {
        if let Some(hops) = lane.hops() {
            lane.progress();
            for hop in hops {
                self.meters.get_mut(&hop).unwrap().heard = now;
            }
        }
    }

    #[cfg(test)]
    fn admit(&mut self, lane: &mut Lane, now: Instant, bytes: usize, repair: bool) -> bool {
        self.reserve(lane, now, bytes, repair.then_some([true; 2]))
    }

    pub fn limits_view(&self, lane: &Lane) -> Option<super::limits::MeterPair> {
        let [local, lease] = lane.hops()?.map(|hop| {
            self.meters
                .get(&hop)
                .map_or_else(Default::default, |m| super::limits::MeterSample {
                    rate: m.bandwidth(),
                    loss: m.loss_cap.is_some(),
                    ceiling: m.ceiling,
                    granted: m.granted,
                    phase: match m.mode {
                        Mode::Startup => super::limits::Phase::Startup,
                        Mode::Drain => super::limits::Phase::Drain,
                        Mode::Cruise(_) => super::limits::Phase::Cycle,
                    },
                })
        });
        Some(super::limits::MeterPair { local, lease })
    }

    /// `repair` names the hops a repaired packet was first sent on. Its
    /// loss counts on each of them that the stream delivered on in this
    /// round or the last, or that it has alone.
    pub fn reserve(
        &mut self,
        lane: &mut Lane,
        now: Instant,
        bytes: usize,
        repair: Option<[bool; 2]>,
    ) -> bool {
        let Some(hops) = lane.hops() else {
            return true;
        };
        if lane.reserved.is_none() {
            lane.booked = [None; 2];
        } else if lane.reserved.is_some_and(|at| at > now) {
            return false;
        }
        let mut due = [now; 2];
        for (i, hop) in hops.iter().enumerate() {
            let meter = self.meters.get_mut(hop).unwrap();
            if let Some(offset) = lane.booked[i] {
                let booked = lane.reserved.unwrap() + (meter.inserted - offset);
                // A rate cut can overtake several bookings. Move the queue
                // with its first delayed waiter. Clamping each waiter
                // separately gives them all the same slot and lets a
                // returning sender win it repeatedly.
                if meter.dispatch > booked.max(now) && meter.next > booked {
                    // A long scheduler pause is not additional path debt.
                    let slip = meter.dispatch.duration_since(booked.max(now));
                    meter.next += slip;
                    meter.inserted += slip;
                }
                due[i] = now.max(booked);
                lane.booked[i] = Some(meter.inserted);
            } else {
                due[i] = now.max(meter.available(now));
            }
            due[i] = due[i].max(meter.dispatch);
        }
        let at = due[0].max(due[1]);
        if at > now {
            use super::limits::Limit;
            lane.held = Some(match due[0].cmp(&due[1]) {
                std::cmp::Ordering::Greater => Limit::Local,
                std::cmp::Ordering::Less => Limit::Lease,
                std::cmp::Ordering::Equal => Limit::Tied,
            });
        }
        if at == now && repair.is_some() {
            lane.repairing_since.get_or_insert(now);
        }
        let cost = cost(bytes);
        for (i, hop) in hops.iter().enumerate() {
            let meter = self.meters.get_mut(hop).unwrap();
            if at == now
                && let Some(losses) = repair
                && losses[i]
                && (meter.users == 1
                    || lane.delivered[i].is_some_and(|round| round + 1 >= meter.round))
            {
                meter.lost(cost);
            }
            // Reserve only the limiting clock. A slow destination must
            // not park unrelated traffic using the same outbound tunnel.
            if due[i] == at && lane.booked[i].is_none() {
                meter.next = meter.next.max(at) + meter.gap(cost);
                lane.booked[i] = Some(meter.inserted);
            }
            if at == now {
                meter.sent(now, cost);
            }
        }
        lane.reserved = Some(at);
        at <= now
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) const PEER: DestHash = DestHash::new([9; 32]);

    fn lease(tunnel: u32) -> Lease {
        Lease {
            gateway: RouterHash::new([1; 32]),
            tunnel,
            expires: 600,
        }
    }

    const WAIT: Duration = Duration::from_secs(1);

    fn routed(
        pacing: &mut Pacing,
        id: u32,
        via: TunnelId,
        lease: Lease,
        rtt: Duration,
        now: Instant,
    ) -> Lane {
        let mut lane = Lane::new(id);
        pacing.window(&mut lane, now, 0, Some(rtt), WAIT);
        pacing.route(
            &mut lane,
            PEER,
            &scheduler::Routes {
                local: &[via],
                remote: &[lease],
                wall: 0,
                grants: &[],
                opening: false,
            },
            Flight::Open,
            id,
            now,
        );
        lane
    }

    fn moved(pacing: &mut Pacing, lane: &mut Lane, via: TunnelId, lease: Lease, now: Instant) {
        pacing.route(
            lane,
            PEER,
            &scheduler::Routes {
                local: &[via],
                remote: &[lease],
                wall: 0,
                grants: &[],
                opening: false,
            },
            Flight::Open,
            0,
            now,
        );
        assert!(lane.path.unwrap().via == via);
    }

    // One round trip per call, its bytes in ten evenly spaced ACKs. The
    // last acknowledges a packet sent after the round began, so it ends
    // the round with `bytes / rtt`.
    fn round(pacing: &mut Pacing, lane: &mut Lane, at: &mut Instant, rtt: Duration, bytes: u64) {
        for piece in 1..=10 {
            *at += rtt / 10;
            pacing.feedback(
                lane,
                *at,
                Delivery {
                    bytes: bytes / 10 + if piece == 10 { bytes % 10 } else { 0 },
                    newest: (piece == 10).then_some(*at),
                    rtt: (piece == 10).then_some(rtt),
                },
            );
        }
    }

    fn meter<'a>(pacing: &'a Pacing, lane: &Lane, side: usize) -> &'a Meter {
        &pacing.meters[&lane.hops().unwrap()[side]]
    }

    #[test]
    fn startup_opens_at_the_initial_window_over_the_handshake_round_trip() {
        let start = Instant::now();
        let mut pacing = Pacing::default();
        let rtt = Duration::from_millis(100);
        let mut lane = routed(&mut pacing, 1, TunnelId::fixture(1), lease(1), rtt, start);
        let room = pacing.window(&mut lane, start, 0, Some(rtt), WAIT);
        assert_eq!(room.cap, INITIAL_WINDOW);
        for side in 0..2 {
            let meter = meter(&pacing, &lane, side);
            assert_eq!(meter.mode, Mode::Startup);
            assert_eq!(meter.bandwidth(), INITIAL_WINDOW * 10);
            // The start-up gain is 2/ln 2.
            assert_eq!(
                meter.pacing_rate(),
                INITIAL_WINDOW * 10 * STARTUP_GAIN / UNIT
            );
            assert_eq!(STARTUP_GAIN * 10_000 / UNIT, 28_857);
        }
        // A first round of one packet does not slow the start.
        let mut at = start;
        round(&mut pacing, &mut lane, &mut at, rtt, PACKET);
        for side in 0..2 {
            let meter = meter(&pacing, &lane, side);
            assert_eq!(meter.mode, Mode::Startup);
            assert_eq!(meter.bandwidth(), INITIAL_WINDOW * 10);
            assert!(meter.cap() >= INITIAL_WINDOW);
        }
    }

    #[test]
    fn startup_grows_only_while_delivery_grows_and_drains_to_the_path() {
        let start = Instant::now();
        let rtt = Duration::from_millis(50);
        for limited in [false, true] {
            let mut pacing = Pacing::default();
            let mut lane = routed(&mut pacing, 1, TunnelId::fixture(1), lease(1), rtt, start);
            let mut at = start;
            // Growth of 25% or more per round keeps the start-up.
            for step in 0..6 {
                round(&mut pacing, &mut lane, &mut at, rtt, 50_000 << step);
                assert_eq!(meter(&pacing, &lane, 0).mode, Mode::Startup);
            }
            let top = 50_000 << 5;
            let flight = if limited {
                0
            } else {
                3 * over(per_second(top, rtt), rtt)
            };
            pacing.window(&mut lane, at, flight, Some(rtt), WAIT);
            // Rounds the application left short do not count as a full pipe.
            for _ in 0..FULL_ROUNDS {
                if limited {
                    pacing.app_limited(&lane);
                }
                assert_eq!(meter(&pacing, &lane, 0).mode, Mode::Startup);
                round(&mut pacing, &mut lane, &mut at, rtt, top);
            }
            let after = meter(&pacing, &lane, 0).mode;
            assert_eq!(after, if limited { Mode::Startup } else { Mode::Drain });
            if limited {
                continue;
            }
            // The drain gain holds until the flight fits the path.
            assert_eq!(meter(&pacing, &lane, 0).gain(), DRAIN_GAIN);
            let bdp = meter(&pacing, &lane, 0).bdp();
            pacing.window(&mut lane, at, bdp + PACKET, Some(rtt), WAIT);
            assert_eq!(meter(&pacing, &lane, 0).mode, Mode::Drain);
            pacing.window(&mut lane, at, bdp, Some(rtt), WAIT);
            assert_eq!(meter(&pacing, &lane, 0).mode, Mode::Cruise(CRUISE));
            // Then one round per phase of 1.25, 0.75 and six of 1.0.
            let mut gains = Vec::new();
            for _ in 0..CYCLE.len() {
                round(&mut pacing, &mut lane, &mut at, rtt, top);
                gains.push(meter(&pacing, &lane, 0).gain());
            }
            gains.rotate_left(CYCLE.len() - 1 - usize::from(CRUISE));
            assert_eq!(gains, CYCLE);
        }
    }

    #[test]
    fn a_lossy_start_ends_the_startup_at_once() {
        let start = Instant::now();
        let rtt = Duration::from_millis(50);
        let mut pacing = Pacing::default();
        let mut lane = routed(&mut pacing, 1, TunnelId::fixture(1), lease(1), rtt, start);
        let mut at = start;
        round(&mut pacing, &mut lane, &mut at, rtt, 50_000);
        pacing.window(&mut lane, at, 150_000, Some(rtt), WAIT);
        for hop in lane.hops().unwrap() {
            pacing.meters.get_mut(&hop).unwrap().lost(10_000);
        }
        round(&mut pacing, &mut lane, &mut at, rtt, 100_000);
        assert_eq!(meter(&pacing, &lane, 0).mode, Mode::Drain);
        assert_eq!(meter(&pacing, &lane, 0).loss_cap, Some(105_000));
    }

    #[test]
    fn the_rate_is_the_highest_round_of_the_last_ten_and_the_minimum_of_ten_seconds() {
        let start = Instant::now();
        let rtt = Duration::from_millis(100);
        let mut pacing = Pacing::default();
        let mut lane = routed(&mut pacing, 1, TunnelId::fixture(1), lease(1), rtt, start);
        let mut at = start;
        round(&mut pacing, &mut lane, &mut at, rtt, 400_000);
        for n in 1..RATE_ROUNDS {
            round(&mut pacing, &mut lane, &mut at, rtt, 100_000);
            assert_eq!(meter(&pacing, &lane, 0).bandwidth(), 4_000_000, "round {n}");
        }
        round(&mut pacing, &mut lane, &mut at, rtt, 100_000);
        assert_eq!(meter(&pacing, &lane, 0).bandwidth(), 1_000_000);
        // A longer round trip replaces the minimum only once it is ten
        // seconds old.
        let slow = Duration::from_millis(400);
        let since = at;
        while at < since + MIN_RTT_WINDOW - slow {
            round(&mut pacing, &mut lane, &mut at, slow, 400_000);
            assert_eq!(meter(&pacing, &lane, 0).min_rtt(), rtt);
        }
        round(&mut pacing, &mut lane, &mut at, slow, 400_000);
        round(&mut pacing, &mut lane, &mut at, slow, 400_000);
        assert_eq!(meter(&pacing, &lane, 0).min_rtt(), slow);
    }

    #[test]
    fn the_max_filter_matches_a_scan_of_the_last_ten_rounds() {
        // Rounds start just short of the 32-bit wrap.
        let mut round = (1u64 << 32) - 40;
        let mut seed = 7u64;
        let mut filter = MaxFilter::EMPTY;
        let mut seen: Vec<(u64, u64)> = Vec::new();
        for _ in 0..2_000 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            round += (seed >> 61) % 3;
            let value = (seed >> 20) % 1_000;
            if seed & 1 == 0 {
                filter.expire(round);
            } else {
                filter.update(round, value);
                seen.push((round, value));
            }
            let scan = seen
                .iter()
                .filter(|&&(at, _)| round - at < RATE_ROUNDS)
                .map(|&(_, value)| value)
                .max()
                .unwrap_or(0);
            assert_eq!(filter.get(), scan);
            let any = seen.iter().any(|&(at, _)| round - at < RATE_ROUNDS);
            assert_eq!(filter.is_empty(), !any);
        }
    }

    #[test]
    fn the_flight_cap_is_twice_the_path_with_the_aggregation_allowance() {
        let start = Instant::now();
        let rtt = Duration::from_millis(100);
        let mut pacing = Pacing::default();
        let mut lane = routed(&mut pacing, 1, TunnelId::fixture(1), lease(1), rtt, start);
        let mut at = start;
        // Past the ten rounds that remember the start's aggregation.
        for _ in 0..=RATE_ROUNDS {
            round(&mut pacing, &mut lane, &mut at, rtt, 100_000);
        }
        let bdp = 100_000;
        assert_eq!(meter(&pacing, &lane, 0).bdp(), bdp);
        // Paced ACKs allow for one ACK's bytes.
        assert_eq!(meter(&pacing, &lane, 0).cap(), 2 * bdp + bdp / 10);
        // Twice the rate's bytes arrive within one millisecond.
        for _ in 0..2 {
            at += Duration::from_micros(500);
            pacing.feedback(
                &mut lane,
                at,
                Delivery {
                    bytes: 100_000,
                    newest: None,
                    rtt: None,
                },
            );
        }
        let cap = meter(&pacing, &lane, 0).cap();
        assert_eq!(cap, 3 * bdp);
        let room = pacing.window(&mut lane, at, 0, Some(rtt), WAIT);
        assert_eq!(room.cap, cap);
    }

    #[test]
    fn a_round_losing_more_than_one_fiftieth_sets_a_ceiling_probed_up_slowly() {
        let start = Instant::now();
        let rtt = Duration::from_millis(100);
        for (lost, ceiling) in [(2_000, None), (2_100, Some(140_000))] {
            let mut pacing = Pacing::default();
            let mut lane = routed(&mut pacing, 1, TunnelId::fixture(1), lease(1), rtt, start);
            let mut at = start;
            pacing.window(&mut lane, at, 200_000, Some(rtt), WAIT);
            for hop in lane.hops().unwrap() {
                pacing.meters.get_mut(&hop).unwrap().lost(lost);
            }
            round(&mut pacing, &mut lane, &mut at, rtt, 100_000 - lost);
            assert_eq!(meter(&pacing, &lane, 0).loss_cap, ceiling);
            let Some(ceiling) = ceiling else { continue };
            assert_eq!(meter(&pacing, &lane, 0).cap(), ceiling);
            // A clean round below the ceiling leaves it.
            pacing.window(&mut lane, at, ceiling / 2, Some(rtt), WAIT);
            round(&mut pacing, &mut lane, &mut at, rtt, 100_000);
            assert_eq!(meter(&pacing, &lane, 0).loss_cap, Some(ceiling));
            // One that reached it raises it by a sixteenth.
            pacing.window(&mut lane, at, ceiling, Some(rtt), WAIT);
            round(&mut pacing, &mut lane, &mut at, rtt, 100_000);
            assert_eq!(
                meter(&pacing, &lane, 0).loss_cap,
                Some(ceiling + ceiling / CEILING_RISE)
            );
        }
    }

    // Two streams on one tunnel and one lease. One delivers 9.1 MB/s; the
    // other times out again and again, backed off, and delivers nothing.
    #[test]
    fn a_stream_that_delivered_nothing_never_changes_a_shared_meter() {
        let start = Instant::now();
        let rtt = Duration::from_millis(37);
        let mut pacing = Pacing::default();
        let via = TunnelId::fixture(1);
        let mut busy = routed(&mut pacing, 1, via, lease(1), rtt, start);
        let mut stuck = routed(&mut pacing, 2, via, lease(1), rtt, start);
        assert!(busy.hops() == stuck.hops());
        let mut at = start;
        let per_round = over(9_100_000, rtt);
        let mut timeouts = [1_400, 1_600, 3_200, 6_400, 12_800, 25_600, 45_000]
            .into_iter()
            .scan(start, |due, ms| {
                *due += Duration::from_millis(ms);
                Some(*due)
            })
            .peekable();
        while let Some(&due) = timeouts.peek() {
            round(&mut pacing, &mut busy, &mut at, rtt, per_round);
            if at >= due {
                timeouts.next();
                stuck.reserved = None;
                assert!(pacing.reserve(&mut stuck, at, MTU, Some([true; 2])));
                // Nothing it delivered: the empty ACK is no evidence either.
                pacing.feedback(&mut stuck, at, Delivery::default());
            }
            for side in 0..2 {
                let meter = meter(&pacing, &busy, side);
                assert_eq!(meter.loss_cap, None);
                assert_eq!(meter.round_lost, 0);
                assert!(meter.bandwidth() >= 9_000_000, "{}", meter.bandwidth());
            }
        }
        // Once it delivers in the round, its loss counts.
        pacing.feedback(
            &mut stuck,
            at,
            Delivery {
                bytes: PACKET,
                newest: None,
                rtt: None,
            },
        );
        stuck.reserved = None;
        let later = at + Duration::from_secs(1);
        assert!(pacing.reserve(&mut stuck, later, MTU, Some([true; 2])));
        assert_eq!(meter(&pacing, &busy, 0).round_lost, PACKET);
    }

    // The SSU2 case: each move of the outbound tunnel used to restart the
    // tunnel's estimate from the initial rate.
    #[test]
    fn a_path_move_starts_its_own_estimate_and_keeps_every_other() {
        let start = Instant::now();
        let (min, smoothed) = (Duration::from_millis(15), Duration::from_millis(37));
        let mut pacing = Pacing::default();
        let vias = [1, 2].map(TunnelId::fixture);
        pacing.retain(&vias);
        let mut lane = routed(&mut pacing, 1, vias[0], lease(1), smoothed, start);
        let mut at = start;
        for _ in 0..4 {
            round(&mut pacing, &mut lane, &mut at, min, over(8_400_000, min));
        }
        let fast = pacing.meters[&Hop::Local(vias[0])].bandwidth();
        assert!(fast >= 8_000_000, "{fast}");
        let remote = Hop::Remote(PEER, lease(1).gateway, 1);
        for turn in 0..6 {
            pacing.window(&mut lane, at, 0, Some(smoothed), WAIT);
            moved(&mut pacing, &mut lane, vias[1], lease(1), at);
            let fresh = &pacing.meters[&Hop::Local(vias[1])];
            if turn == 0 {
                // The new tunnel starts from the initial window over the
                // stream's round trip.
                assert_eq!(fresh.bandwidth(), per_second(INITIAL_WINDOW, smoothed));
            }
            assert!(!pacing.meters[&remote].rate.is_empty());
            for _ in 0..2 {
                round(&mut pacing, &mut lane, &mut at, min, over(155_000, min));
            }
            moved(&mut pacing, &mut lane, vias[0], lease(1), at);
            assert_eq!(pacing.meters[&Hop::Local(vias[0])].bandwidth(), fast);
            assert_ne!(pacing.meters[&Hop::Local(vias[1])].bandwidth(), fast);
            assert!(!pacing.meters[&remote].rate.is_empty());
        }
        // A tunnel that leaves the set takes its estimate with it.
        pacing.release(&mut lane);
        pacing.retain(&vias[1..]);
        assert!(!pacing.meters.contains_key(&Hop::Local(vias[0])));
        assert!(pacing.meters.contains_key(&Hop::Local(vias[1])));
    }

    #[test]
    fn pacing_puts_at_most_one_quantum_on_the_wire_from_the_first_packet() {
        let start = Instant::now();
        let rtt = Duration::from_millis(20);
        for rate in [0, 20_000_000] {
            let mut pacing = Pacing::default();
            let mut lane = routed(&mut pacing, 1, TunnelId::fixture(1), lease(1), rtt, start);
            let mut at = start;
            for _ in 0..(rate > 0) as u32 * 3 {
                round(&mut pacing, &mut lane, &mut at, rtt, over(rate, rtt));
            }
            let paced = meter(&pacing, &lane, 0).pacing_rate();
            let mut burst = 0;
            while pacing.reserve(&mut lane, at, MTU, None) {
                lane.reserved = None;
                burst += 1;
            }
            assert!(burst >= 1);
            assert!(
                burst * PACKET <= over(paced, QUANTUM) + PACKET,
                "{burst} at {paced}"
            );
            assert!(lane.reserved.unwrap() > at);
        }
    }

    // A fixed-rate path that holds 500 messages in its queue.
    struct Bottleneck {
        rate: u64,
        delay: Duration,
        queue: usize,
        free: Instant,
        // Send, service end and ACK of each packet in flight.
        flight: std::collections::VecDeque<(Instant, Instant, Instant)>,
        peak: usize,
    }

    impl Bottleneck {
        fn send(&mut self, now: Instant) {
            let queued = self.flight.iter().filter(|&&(_, end, _)| end > now).count();
            assert!(
                queued < self.queue,
                "the queue overflowed at {queued} messages"
            );
            self.peak = self.peak.max(queued + 1);
            let end = self.free.max(now) + Duration::from_micros(PACKET * 1_000_000 / self.rate);
            self.free = end;
            self.flight.push_back((now, end, end + self.delay));
        }
    }

    #[test]
    fn a_start_against_a_fixed_rate_path_never_overflows_its_500_message_queue() {
        let delay = Duration::from_millis(50);
        let start = Instant::now();
        let mut link = Bottleneck {
            rate: 4 << 20,
            delay,
            queue: 500,
            free: start,
            flight: Default::default(),
            peak: 0,
        };
        let mut pacing = Pacing::default();
        let mut lane = routed(&mut pacing, 1, TunnelId::fixture(1), lease(1), delay, start);
        let (mut now, mut flight, mut acked) = (start, 0, 0);
        // Each send and the paced rate it went out under.
        let mut sends: Vec<(Instant, u64)> = Vec::new();
        let end = start + Duration::from_secs(8);
        while now < end {
            while let Some(&(sent, _, ack)) = link.flight.front()
                && ack <= now
            {
                link.flight.pop_front();
                flight -= PACKET;
                if now >= end - Duration::from_secs(2) {
                    acked += PACKET;
                }
                pacing.feedback(
                    &mut lane,
                    now,
                    Delivery {
                        bytes: PACKET,
                        newest: Some(sent),
                        rtt: Some(ack - sent),
                    },
                );
            }
            let mut wake = None;
            loop {
                let room = pacing.window(&mut lane, now, flight, Some(delay), WAIT);
                assert!(!room.blackout);
                if flight + PACKET > room.cap {
                    break;
                }
                if !pacing.reserve(&mut lane, now, MTU, None) {
                    wake = lane.reserved;
                    break;
                }
                lane.reserved = None;
                link.send(now);
                let paced = lane
                    .hops()
                    .unwrap()
                    .map(|hop| pacing.meters[&hop].pacing_rate());
                sends.push((now, paced[0].min(paced[1])));
                flight += PACKET;
            }
            now = [wake, link.flight.front().map(|&(_, _, ack)| ack)]
                .into_iter()
                .flatten()
                .min()
                .unwrap();
        }
        // It fills the path within the two seconds measured.
        assert!(acked / 2 >= link.rate * 9 / 10, "{} B/s", acked / 2);
        assert!(link.peak <= 500);
        // From the first packet, no run of sends carries more than its
        // paced time and one quantum at the highest rate in it, and the
        // packet that opens the run. Rounded up, with a byte a packet for
        // gaps kept in whole nanoseconds.
        let span = QUANTUM * 10;
        for (i, &(at, _)) in sends.iter().enumerate() {
            let earlier = sends[..=i]
                .iter()
                .rev()
                .take_while(|&&(t, _)| at - t < span);
            let (count, rate) = earlier.fold((0, 0), |(n, top), &(_, rate)| (n + 1, rate.max(top)));
            let first = sends[i + 1 - count].0;
            let paced = u128::from(rate) * (at - first + QUANTUM).as_nanos();
            let bound = paced.div_ceil(1_000_000_000) as u64 + PACKET + count as u64;
            assert!(
                count as u64 * PACKET <= bound,
                "{count} packets in {:?}",
                at - first
            );
        }
    }

    #[test]
    fn a_silent_path_probes_once_per_round_trip_until_it_is_heard() {
        let start = Instant::now();
        let rtt = Duration::from_millis(15);
        let mut pacing = Pacing::default();
        let mut lane = routed(&mut pacing, 1, TunnelId::fixture(1), lease(1), rtt, start);
        let mut flight = INITIAL_WINDOW;
        let room = pacing.window(&mut lane, start, flight, Some(rtt), WAIT);
        assert_eq!(
            (room.cap, room.wake, room.blackout),
            (flight, Some(start + WAIT), false)
        );
        let mut now = start + WAIT;
        let mut probes = 0;
        while now < start + WAIT * 2 {
            let room = pacing.window(&mut lane, now, flight, Some(rtt), WAIT);
            if room.cap >= flight + PACKET {
                assert_eq!(room.cap, flight + PACKET);
                probes += 1;
                flight += PACKET;
            } else {
                assert!(room.blackout);
                now = room.wake.unwrap();
            }
        }
        // One per round trip of the path, and never one per tick.
        assert_eq!(probes, WAIT.as_millis() as u32 / 15 + 1);
        // An ACK ends it.
        pacing.ack(&mut lane, now, PACKET);
        let room = pacing.window(&mut lane, now, flight, Some(rtt), WAIT);
        assert!(!room.blackout);
        assert_eq!(room.wake, Some(now + WAIT));
    }

    #[test]
    fn the_streams_off_the_attached_tunnels_match_a_walk_over_every_stream() {
        let start = Instant::now();
        let mut pacing = Pacing::default();
        let vias = [1, 2, 3].map(TunnelId::fixture);
        let rtt = Duration::from_millis(50);
        let mut lanes: Vec<Lane> = (0..12)
            .map(|id| {
                routed(
                    &mut pacing,
                    id,
                    vias[id as usize % 3],
                    lease(id % 4),
                    rtt,
                    start,
                )
            })
            .collect();
        moved(&mut pacing, &mut lanes[0], vias[1], lease(0), start);
        pacing.release(&mut lanes[4]);
        for live in [&vias[..1], &vias[1..], &vias[..0], &vias[..]] {
            let live: HashSet<TunnelId> = live.iter().copied().collect();
            let mut indexed: Vec<u32> = pacing.off(&live).collect();
            indexed.sort_unstable();
            let walked: Vec<u32> = lanes
                .iter()
                .filter(|lane| lane.path.is_some_and(|path| !live.contains(&path.via)))
                .map(|lane| lane.id)
                .collect();
            assert_eq!(indexed, walked);
        }
    }

    #[test]
    fn an_idle_tunnel_keeps_its_grant_debt_while_attached_but_not_after() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        let via = TunnelId::fixture(1);
        pacing.retain(&[via]);
        let mut lane = Lane::default();
        pacing.select(&mut lane, &[via], &[lease(1)], 0, 1, now);
        pacing.limit(via, 8 * CELL);
        assert!(pacing.admit(&mut lane, now, 1700, false));
        pacing.release(&mut lane);
        for id in 1..=3 {
            let mut next = Lane::default();
            pacing.select(&mut next, &[via], &[lease(id)], 0, id, now);
            pacing.limit(via, 8 * CELL);
            assert!(!pacing.admit(&mut next, now, 1700, false));
            pacing.release(&mut next);
            pacing.idle();
        }
        pacing.retain(&[]);
        assert!(pacing.meters.is_empty());
        pacing.select(&mut lane, &[via], &[lease(1)], 0, 1, now);
        pacing.limit(via, 8 * CELL);
        assert!(pacing.admit(&mut lane, now, 1700, false));
    }

    #[test]
    fn a_stream_leaves_a_lease_near_its_end_between_flights() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        let via = [TunnelId::fixture(1)];
        let wall = 1000;
        let near = Lease {
            expires: wall + LEASE_LEAD,
            ..lease(1)
        };
        let far = Lease {
            expires: wall + 600,
            ..lease(2)
        };
        let route = |pacing: &mut Pacing, lane: &mut Lane, remote: &[Lease], flight| {
            let routes = scheduler::Routes {
                local: &via,
                remote,
                wall,
                grants: &[],
                opening: false,
            };
            pacing.route(lane, PEER, &routes, flight, 0, now);
            lane.path.map(|path| path.lease.tunnel)
        };
        // Alone, the near lease is still taken: it is the live one that
        // ends last.
        let mut lane = Lane::default();
        assert_eq!(
            route(&mut pacing, &mut lane, &[near], Flight::Drained),
            Some(1)
        );
        // With a longer-lived one offered, a stream in flight stays put
        // and moves once its flight drains.
        assert_eq!(
            route(&mut pacing, &mut lane, &[near, far], Flight::Open),
            Some(1)
        );
        assert_eq!(
            route(&mut pacing, &mut lane, &[near, far], Flight::Drained),
            Some(2)
        );
        // A new stream and a rotation after a timeout skip it too.
        let mut fresh = Lane::default();
        assert_eq!(
            route(&mut pacing, &mut fresh, &[near, far], Flight::Open),
            Some(2)
        );
        let path = Path {
            via: via[0],
            lease: far,
        };
        let rotated = Pacing::rotation(path, &via, &[far, near], wall);
        assert_eq!(rotated.map(|(_, lease)| lease.tunnel), Some(2));
    }

    #[test]
    fn a_late_path_takes_one_drained_stream_without_disturbing_its_peers() {
        let mut pacing = Pacing::default();
        let now = Instant::now();
        let local = [1, 2].map(TunnelId::fixture);
        let remote = [lease(1), lease(2)];
        let mut lanes = [Lane::default(), Lane::default(), Lane::default()];
        for lane in &mut lanes {
            pacing.select(lane, &local[..1], &remote[..1], 0, 42, now);
        }
        let old = lanes[0].hops().unwrap();
        let routes = scheduler::Routes {
            local: &local,
            remote: &remote,
            grants: &[],
            opening: false,
            wall: 0,
        };
        pacing.route(&mut lanes[0], PEER, &routes, Flight::Open, 42, now);
        assert!(lanes[0].hops().unwrap() == old);
        lanes[1].reserved = Some(now + Duration::from_millis(1));
        pacing.route(&mut lanes[1], PEER, &routes, Flight::Drained, 42, now);
        assert!(lanes[1].hops().unwrap() == old);
        pacing.route(&mut lanes[2], PEER, &routes, Flight::Drained, 42, now);
        assert_eq!(lanes[2].path.unwrap().lease, remote[1]);
        assert!(lanes[2].path.unwrap().via == local[1]);
        for lane in &mut lanes[..2] {
            lane.reserved = None;
            pacing.route(lane, PEER, &routes, Flight::Drained, 42, now);
            assert!(lane.hops().unwrap() == old);
        }
        assert_eq!(pacing.meters[&old[1]].users, 2);
    }

    #[test]
    fn streams_spread_then_stick_and_renew_only_the_expired_half() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        let local = [1, 2, 3].map(TunnelId::fixture);
        let leases = [lease(1), lease(2), lease(3)];
        let mut lanes = [Lane::default(), Lane::default(), Lane::default()];
        for lane in &mut lanes {
            pacing.select(lane, &local, &leases, 0, 17, now);
        }
        assert_eq!(pacing.meters.len(), 6);
        for lane in &mut lanes {
            let first = lane.path.unwrap();
            pacing.select(lane, &local, &leases, 1, 88, now);
            assert!(lane.hops().unwrap() == first.hops(PEER));
            let updated = Lease {
                expires: 1200,
                ..lease(9)
            };
            pacing.select(lane, &local, &[first.lease, updated], 600, 88, now);
            let next = lane.path.unwrap();
            assert!(next.via == first.via);
            assert_eq!(next.lease, updated);
        }
        // The three tunnels, the new lease, and the old leases' estimates
        // kept for the destination.
        assert_eq!(pacing.meters.len(), 7);
        for lane in &mut lanes {
            pacing.release(lane);
        }
        assert!(pacing.meters.is_empty());
    }

    #[test]
    fn repairs_and_data_share_each_bottleneck_but_independent_paths_do_not_wait() {
        for shared_local in [true, false] {
            let mut pacing = Pacing::default();
            let mut lanes = [Lane::default(), Lane::default(), Lane::default()];
            let now = Instant::now();
            for (i, lane) in lanes.iter_mut().enumerate() {
                let (via, gateway) = match i {
                    0 => (1, 1),
                    1 if shared_local => (1, 2),
                    1 => (2, 1),
                    _ => (3, 3),
                };
                pacing.select(
                    lane,
                    &[TunnelId::fixture(via)],
                    &[lease(gateway)],
                    0,
                    1,
                    now,
                );
            }
            assert!(pacing.admit(&mut lanes[0], now, 1700, true));
            assert!(!pacing.admit(&mut lanes[1], now, 1700, false));
            let due = lanes[1].reserved.unwrap();
            assert!(due > now);
            assert!(!pacing.admit(&mut lanes[1], now, 1700, false));
            assert_eq!(lanes[1].reserved, Some(due));
            assert!(pacing.admit(&mut lanes[2], now, 1700, false));
            assert!(pacing.admit(&mut lanes[1], due, 1700, false));
        }
    }

    #[test]
    fn late_wake_cannot_dispatch_the_whole_backlog() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        let mut lanes = [Lane::default(), Lane::default(), Lane::default()];
        for lane in &mut lanes {
            pacing.select(lane, &[TunnelId::fixture(1)], &[lease(1)], 0, 1, now);
        }
        assert!(pacing.admit(&mut lanes[0], now, 1700, true));
        for lane in &mut lanes[1..] {
            assert!(!pacing.admit(lane, now, 1700, true));
        }
        let late = now + Duration::from_secs(10);
        assert!(pacing.admit(&mut lanes[1], late, 1700, true));
        assert!(!pacing.admit(&mut lanes[2], late, 1700, true));
        assert!(lanes[2].reserved.unwrap() > late);
    }

    #[test]
    fn a_persistent_blackout_moves_the_stream_but_ack_progress_keeps_it_sticky() {
        let now = Instant::now();
        let local = [1, 2].map(TunnelId::fixture);
        let leases = [lease(1), lease(2)];
        for progress in [false, true] {
            let mut pacing = Pacing::default();
            let mut lane = Lane::default();
            pacing.select(&mut lane, &local, &leases, 0, 1, now);
            let old = lane.path.unwrap();
            assert!(pacing.admit(&mut lane, now, 1700, true));
            lane.reserved = None;
            let heard = now + Duration::from_millis(500);
            pacing.ack(&mut lane, heard, if progress { 1700 } else { 0 });
            pacing.select(&mut lane, &local, &leases, 0, 1, now + STALLED);
            let new = lane.path.unwrap();
            assert_eq!(new.via == old.via, progress);
            assert_eq!(new.lease == old.lease, progress);
            // A move keeps the old lease's estimate for the destination.
            assert_eq!(pacing.meters.len(), if progress { 2 } else { 3 });
        }
    }

    #[test]
    fn a_kept_lease_is_charged_while_kept_and_released_with_its_destination() {
        let now = Instant::now();
        let rtt = Duration::from_millis(50);
        let budget = Budget::new(64).unwrap();
        let held = || budget.used(Class::Streams);
        let mut pacing = Pacing::new(budget.clone());
        let via = TunnelId::fixture(1);
        pacing.retain(&[via]);
        let mut lane = routed(&mut pacing, 1, via, lease(1), rtt, now);
        assert_eq!(held(), 0);
        // Each lease left is kept, to the bound, and charged while kept.
        for tunnel in 2..KEPT_LEASES as u32 + 4 {
            moved(&mut pacing, &mut lane, via, lease(tunnel), now);
            let kept = (tunnel as usize - 1).min(KEPT_LEASES);
            assert_eq!(pacing.peers[&PEER].kept.len(), kept);
            assert_eq!(held(), kept * KEPT_METER_BYTES);
        }
        // A kept lease another stream takes is charged as that stream's.
        let newest = KEPT_LEASES as u32 + 2;
        let mut other = routed(&mut pacing, 2, via, lease(newest), rtt, now);
        assert_eq!(held(), (KEPT_LEASES - 1) * KEPT_METER_BYTES);
        pacing.release(&mut other);
        assert_eq!(held(), KEPT_LEASES * KEPT_METER_BYTES);
        // The destination's last stream gone, its kept leases go too.
        pacing.release(&mut lane);
        assert_eq!(held(), 0);
        assert!(pacing.peers.is_empty());
        assert!(pacing.meters.keys().all(|hop| matches!(hop, Hop::Local(_))));
    }

    #[test]
    fn a_lease_the_budget_cannot_keep_is_measured_afresh() {
        let start = Instant::now();
        let (min, smoothed) = (Duration::from_millis(15), Duration::from_millis(37));
        let budget = Budget::new(64).unwrap();
        let mut pacing = Pacing::new(budget.clone());
        let via = TunnelId::fixture(1);
        pacing.retain(&[via]);
        let mut lane = routed(&mut pacing, 1, via, lease(1), smoothed, start);
        let mut at = start;
        for _ in 0..4 {
            round(&mut pacing, &mut lane, &mut at, min, over(8_400_000, min));
        }
        let first = Hop::Remote(PEER, lease(1).gateway, 1);
        let fast = pacing.meters[&first].bandwidth();
        assert!(fast > per_second(INITIAL_WINDOW, smoothed), "{fast}");
        // With room, the lease left keeps its estimate.
        moved(&mut pacing, &mut lane, via, lease(2), at);
        moved(&mut pacing, &mut lane, via, lease(1), at);
        assert_eq!(pacing.meters[&first].bandwidth(), fast);
        // Refused, it is not kept, and the stream goes on.
        let fill = budget
            .charge(
                Class::Streams,
                budget.general_limit(Class::Streams) - budget.used(Class::Streams),
            )
            .unwrap();
        moved(&mut pacing, &mut lane, via, lease(3), at);
        assert!(!pacing.meters.contains_key(&first));
        assert_eq!(pacing.peers[&PEER].kept.len(), 1);
        assert_eq!(lane.path.unwrap().lease, lease(3));
        drop(fill);
        pacing.window(&mut lane, at, 0, Some(smoothed), WAIT);
        moved(&mut pacing, &mut lane, via, lease(1), at);
        assert_eq!(
            pacing.meters[&first].bandwidth(),
            per_second(INITIAL_WINDOW, smoothed)
        );
    }

    #[test]
    fn kept_leases_of_many_destinations_give_back_their_charge_and_room() {
        let now = Instant::now();
        let budget = Budget::new(64).unwrap();
        let mut pacing = Pacing::new(budget.clone());
        let via = TunnelId::fixture(1);
        pacing.retain(&[via]);
        let idle = pacing.room();
        let mut lanes = Vec::new();
        for index in 0..1000u32 {
            let mut hash = [0; 32];
            hash[..4].copy_from_slice(&index.to_le_bytes());
            let peer = DestHash::new(hash);
            let mut lane = Lane::new(index);
            for tunnel in [1, 2] {
                let routes = scheduler::Routes {
                    local: &[via],
                    remote: &[lease(tunnel)],
                    wall: 0,
                    grants: &[],
                    opening: false,
                };
                pacing.route(&mut lane, peer, &routes, Flight::Open, index, now);
            }
            lanes.push(lane);
        }
        assert_eq!(budget.used(Class::Streams), 1000 * KEPT_METER_BYTES);
        assert!(pacing.room() >= 3 * 1000, "{}", pacing.room());
        for lane in &mut lanes {
            pacing.release(lane);
        }
        assert_eq!(budget.used(Class::Streams), 0);
        assert!(
            pacing.room() <= idle + 3 * super::super::shrink::FLOOR,
            "{} idle {idle}",
            pacing.room()
        );
    }

    #[test]
    fn the_kept_and_attached_tunnels_give_back_their_room() {
        let mut pacing = Pacing::default();
        let vias: Vec<_> = (1..=256).map(TunnelId::fixture).collect();
        pacing.retain(&vias);
        let full = pacing.attached.capacity();
        assert!(full >= 256);
        pacing.retain(&vias[..1]);
        assert!(pacing.attached.capacity() <= super::super::shrink::FLOOR);
        // Kept tunnels shrink with the attached set.
        let now = Instant::now();
        pacing.retain(&vias[..KEPT_TUNNELS]);
        for via in &vias[..KEPT_TUNNELS] {
            let mut lane = Lane::default();
            pacing.select(&mut lane, &[*via], &[lease(1)], 0, 1, now);
            pacing.release(&mut lane);
        }
        assert_eq!(pacing.kept.len(), KEPT_TUNNELS);
        pacing.retain(&[]);
        assert!(pacing.kept.is_empty());
        assert!(pacing.kept.capacity() <= super::super::shrink::FLOOR);
    }
}
