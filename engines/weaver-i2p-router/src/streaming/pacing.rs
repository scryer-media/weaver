// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One clock per outbound tunnel and one per remote destination's inbound
//! lease. A reservation covers one packet, including a repair. It does not
//! put a packet in flight or start its retransmission timer.
//!
//! A repair always cuts the stream's own window and its destination's
//! lease clock. It cuts a shared outbound tunnel only when that tunnel
//! carries a single destination, or when a second destination reports
//! loss within the same interval: one remote's losses are not evidence
//! against the tunnel the other destinations use.

use super::*;
use crate::{DestHash, RouterHash, tunnels::TunnelId};
use weaver_i2p_proto::lease::Lease;

pub(super) const INTERVAL: Duration = Duration::from_millis(500);
// Six full Streaming packets per half-second, accounting for two
// tunnel cells apiece. This is a starting estimate, not a ceiling.
const INITIAL: u64 = 24 * 1024;
const MIN: u64 = 4 * 1024;
const MAX: u64 = 64 * 1024 * 1024;
const CELL: u64 = 1024;

// Include garlic and fragmentation overhead. Measure delivery in the
// same units as reservations, even when a final packet is tiny.
pub(super) fn cost(bytes: usize) -> u64 {
    (bytes as u64 + 160).div_ceil(CELL) * CELL
}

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

struct Meter {
    users: usize,
    // Distinct destinations on an outbound tunnel, and the first one to
    // report loss in the current interval.
    peers: usize,
    reported: Option<(Instant, DestHash)>,
    next: Instant,
    committed: Instant,
    rate: u64,
    ceiling: u64,
    start: Instant,
    delivered: u64,
    last_ack: Instant,
    loss: Option<Instant>,
    probe: Instant,
    dispatch: Instant,
    inserted: Duration,
    previous: u64,
    sustained: u64,
    loss_rate: Option<u64>,
    clean: u8,
    granted: bool,
    // All leases share a probe allowance and a single refill clock.
    // Offset in ms from start, always inside one observation interval.
    refill_ms: u16,
    probe_left: u32,
    // Bytes of forward progress needed to dilute repairs to 1 in 32.
    repair_debt: u64,
}

impl Meter {
    fn new(now: Instant) -> Self {
        Self {
            users: 0,
            peers: 0,
            reported: None,
            next: now,
            committed: now,
            // Start with a single flight. ACKs open the path quickly if
            // it has capacity. Do not make a stock relay a global cap.
            rate: INITIAL,
            ceiling: MAX,
            start: now,
            delivered: 0,
            last_ack: now,
            loss: None,
            probe: now,
            dispatch: now,
            inserted: Duration::ZERO,
            previous: 0,
            sustained: 0,
            loss_rate: None,
            clean: 0,
            granted: false,
            refill_ms: 0,
            probe_left: 0,
            repair_debt: 0,
        }
    }

    fn progress(&mut self, now: Instant) {
        self.last_ack = now;
        self.probe = now;
    }

    /// `allowance` bounds the growth one stream may give a meter it
    /// shares with others. Returns the growth given.
    fn ack(&mut self, now: Instant, bytes: u64, allowance: u64) -> u64 {
        self.progress(now);
        self.delivered += bytes;
        let before = self.rate;
        if self.loss.is_none() {
            // Increase by the newly delivered bytes per opening flight.
            let growth = if self.users > 1 {
                (bytes * 8).min(allowance)
            } else {
                bytes * 8
            };
            self.rate = (self.rate + growth).min(self.ceiling);
            // Quick ACKs cannot replenish an explicit tunnel grant.
            if !self.granted {
                self.next = self.next.min(now);
            }
        }
        let elapsed = now.duration_since(self.start);
        if elapsed < INTERVAL {
            return self.rate.saturating_sub(before);
        }
        let delivery = (u128::from(self.delivered) * 1_000_000 / elapsed.as_micros()) as u64;
        // A burst can pass before the relay updates its meter. Require
        // two independent intervals to establish a sustainable rate.
        self.sustained = self.previous.min(delivery);
        self.previous = delivery;
        self.repair_debt = self.repair_debt.saturating_sub(self.delivered);
        // After repeated losses, draining the backlog at the reduced
        // rate only proves that rate works. Probe gradually until two
        // intervals demonstrate headroom above the last failed rate.
        if self
            .loss_rate
            .is_some_and(|rate| self.sustained >= rate + rate / 4)
        {
            self.loss_rate = None;
        }
        if self.loss.is_some()
            && self.loss_rate.is_none()
            && self.repair_debt <= 32 * 4 * CELL
            && self.delivered >= 4 * CELL
        {
            // Isolated repairs, followed by forward progress over a full
            // interval, do not establish sustained congestion. Resume
            // ACK-clocked growth without refunding a flight of credit.
            self.loss = None;
            self.repair_debt = 0;
            self.rate = self.rate.max(delivery).min(self.ceiling);
        } else if self.loss.is_some() && delivery >= self.rate * 2 / 3 {
            self.clean = (self.clean + 1).min(20);
            // Small, infrequent probes near the last loss. Accelerate
            // after multiple clean intervals with sustained demand.
            if self.clean >= 2 && self.sustained >= self.rate * 2 / 3 {
                // A relay can drop an entire later flight. Wait for
                // feedback near a recent loss and avoid a large step
                // while repairs still account for substantial traffic.
                let near_loss = self
                    .loss_rate
                    .is_some_and(|failed| self.rate >= failed * 15 / 16 && self.clean <= 8);
                let step = if near_loss && delivery < self.rate {
                    128
                } else if self.loss_rate.is_some() || self.repair_debt > 32 * 4 * CELL {
                    32
                } else if self.clean >= 12 {
                    2
                } else if self.rate < INITIAL || self.clean >= 8 {
                    8
                } else {
                    32
                };
                // Several paced senders can spend a fractional increase
                // waiting for the next whole cell. Probe one extra cell
                // per interval across the entire shared path, never per
                // stream. Near a failed rate, require two intervals of
                // delivery at the current rate before taking that step.
                let mut increase = self.rate / step;
                if self.users > 1
                    && self.sustained >= self.rate * 3 / 4
                    && (!near_loss || self.sustained >= self.rate)
                {
                    let cell_rate = CELL * 1_000 / INTERVAL.as_millis() as u64;
                    increase = increase.max(cell_rate.min(self.rate / 8));
                }
                self.rate = (self.rate + increase).min(self.ceiling);
            }
        } else {
            self.clean = 0;
        }
        // At most half a flight of growth from independent leases.
        // After repeated loss, reduce that to an eighth until there is
        // sustained delivery at the current rate.
        self.refill_ms = 0;
        self.probe_left = self.probe_allowance();
        #[cfg(test)]
        self.trace(now, "ack", delivery);
        self.start = now;
        self.delivered = 0;
        self.rate.saturating_sub(before)
    }

    fn probe_allowance(&self) -> u32 {
        let divisor = if self.loss_rate.is_some() && self.sustained < self.rate {
            8
        } else {
            2
        };
        (self.rate / divisor) as u32
    }

    fn independent_delivery(
        &mut self,
        now: Instant,
        previous: Instant,
        first: Option<Instant>,
        bytes: u64,
        allowance: u64,
    ) {
        let epoch = self.start + Duration::from_millis(u64::from(self.refill_ms));
        let elapsed = now.saturating_duration_since(epoch);
        // Require two successive ACKs and a whole fresh flight sent
        // after the last refill. A compressed ACK train, repairs or old
        // packets cannot each restart growth on the shared tunnel.
        let interval =
            if elapsed >= ACK_DELAY && previous > epoch && first.is_some_and(|at| at > epoch) {
                self.refill_ms = now.duration_since(self.start).as_micros().div_ceil(1000) as u16;
                self.probe_left = self.probe_allowance();
                elapsed
            } else {
                INTERVAL
            };
        let probe = (bytes * 1_000_000 / interval.as_micros() as u64)
            .min(u64::from(self.probe_left))
            .min(allowance);
        self.probe_left -= probe as u32;
        self.rate = self.rate.saturating_add(probe).min(self.ceiling);
    }

    fn loss(&mut self, now: Instant, sent: Instant, gap: bool, bytes: usize) {
        // Account even for repairs coalesced into the same rate cut.
        // Bound the history so a blackout cannot suppress growth forever.
        self.repair_debt = (self.repair_debt + 32 * bytes as u64).min(512 * CELL);
        self.probe_left = 0;
        self.refill_ms = INTERVAL.as_millis() as u16;
        // Multiple NACKs and timeouts in one delayed loss interval are
        // evidence about a single flight, even across different streams.
        if self
            .loss
            .is_some_and(|at| sent < at || now.duration_since(at) < INTERVAL * 2)
        {
            return;
        }
        self.clean = 0;
        // Retain only capacity already demonstrated across two intervals.
        // A fresh sample after this repair can confirm it at a lower rate.
        // Repeated loss or an ACK blackout invalidates that history.
        self.previous = if self.loss.is_none() && now.duration_since(self.last_ack) < INTERVAL * 2 {
            self.sustained
        } else {
            0
        };
        self.rate = if self.loss.is_none() {
            // A single loss on a proven fast tunnel must not reset it to
            // the opening rate of an unknown tunnel.
            self.previous.clamp(INITIAL, MAX)
        } else if gap || self.rate > INITIAL {
            self.loss_rate = Some(self.rate);
            // A timeout with continuing delivery can be a lost return
            // ACK. Hold the clock for one observation, still charging
            // every repair. A selective gap confirms forward loss.
            let productive =
                now.duration_since(self.last_ack) < INTERVAL && self.sustained >= self.rate * 2 / 3;
            match (productive, gap) {
                (true, false) => self.rate,
                (true, true) => (self.rate - self.rate / 16).max(MIN),
                (false, _) => (self.rate - self.rate / 8).max(MIN),
            }
        } else {
            // A missing return ACK is not proof of forward congestion.
            // Silence still admits only probes. Selective gaps can lower
            // the estimate further when the peer confirms forward loss.
            self.rate
        };
        self.rate = self.rate.min(self.ceiling);
        self.sustained = 0;
        self.loss = Some(now);
        #[cfg(test)]
        self.trace(now, if gap { "gap" } else { "timeout" }, 0);
        self.start = now;
        self.delivered = 0;
    }

    /// Whether a loss reported by `peer` is evidence against this shared
    /// outbound tunnel.
    fn shared_loss(&mut self, now: Instant, peer: DestHash) -> bool {
        if self.peers <= 1 {
            return true;
        }
        match self.reported {
            Some((at, first)) if now.saturating_duration_since(at) < INTERVAL => {
                if first == peer {
                    return false;
                }
                self.reported = None;
                true
            }
            _ => {
                self.reported = Some((now, peer));
                false
            }
        }
    }

    #[cfg(test)]
    fn trace(&self, now: Instant, event: &str, delivery: u64) {
        static TRACE: std::sync::LazyLock<bool> =
            std::sync::LazyLock::new(|| std::env::var_os("WEAVER_I2P_TRACE_PACING").is_some());
        if *TRACE {
            eprintln!(
                "pacing {event} users={} delivery={delivery} rate={} clean={} debt={} last_loss_rate={:?} interval_ms={} ack_age_ms={}",
                self.users,
                self.rate,
                self.clean,
                self.repair_debt,
                self.loss_rate,
                now.duration_since(self.start).as_millis(),
                now.duration_since(self.last_ack).as_millis()
            );
        }
    }

    // An unused path wins first. For occupied paths, balance stream
    // counts against capacity proven over two intervals. A grant can
    // reduce this estimate but cannot claim unobserved throughput.
    fn load(&self) -> u64 {
        let capacity = self.sustained.max(INITIAL).min(self.ceiling);
        let available = if self.loss.is_some() {
            capacity.min(self.rate)
        } else {
            capacity
        };
        self.users as u64 * MAX / available
    }

    fn available(&self, now: Instant, repair: bool) -> Instant {
        if self.loss.is_none() && !repair && !self.granted {
            // Allow at most half an interval of startup credit, bounded
            // even on a fast link or after a scheduler stall.
            let credit = Duration::from_micros(8 * CELL * 1_000_000 / self.rate).min(INTERVAL);
            self.next.checked_sub(credit).unwrap_or(now)
        } else {
            // Timer granularity must not throttle a high-rate link to
            // one packet per runtime tick. Never bank idle credit.
            let credit = Duration::from_micros(8 * CELL * 1_000_000 / self.rate)
                .min(Duration::from_millis(2));
            self.next.checked_sub(credit).unwrap_or(now).max(self.probe)
        }
    }

    // Count admissions, not reservations that may disappear with a lane.
    fn commit(&mut self, now: Instant, cost: u64) {
        if self.granted {
            self.committed =
                self.committed.max(now) + Duration::from_micros(cost * 1_000_000 / self.ceiling);
        }
    }

    fn sent(&mut self, now: Instant, cost: u64) {
        self.commit(now, cost);
        // A late runtime wake may release several reservations together.
        // Preserve spacing on a recovering link even in that case.
        if self.loss.is_some() || self.granted {
            let gap = Duration::from_micros(cost * 1_000_000 / self.rate);
            self.dispatch = now + gap.saturating_sub(Duration::from_millis(2));
        }
        if self.loss.is_some() && now.duration_since(self.last_ack) >= INTERVAL * 2 {
            // Silence is not a new flight of credit. Leave only probes
            // until a fresh cumulative or selective ACK makes progress.
            self.probe = now + INTERVAL;
        }
    }
}

type GrantClocks = [Option<(TunnelId, Instant)>; crate::address::MAX_QUANTITY as usize];
pub(super) const GRANT_BYTES: usize = size_of::<GrantClocks>();
// The production stream limit is 256. Reserve four buckets for the two
// path meters and two for the stream's tunnel and destination pair,
// including the control bytes and the final SIMD group.
pub(super) const METER_BYTES: usize = 1536;
const _: () = assert!(
    4 * (size_of::<(Hop, Meter)>() + 1) + 2 * (size_of::<((TunnelId, DestHash), usize)>() + 1)
        < METER_BYTES
);

/// Seconds before its end at which a lease stops taking new streams.
pub(crate) const LEASE_LEAD: u32 = 51;

#[derive(Default)]
pub(super) struct Pacing {
    meters: HashMap<Hop, Meter>,
    // Streams per outbound tunnel and destination.
    pairs: HashMap<(TunnelId, DestHash), usize>,
    // Only the debt survives an idle tunnel. Active meters and their
    // high-water bucket allocation still go away with the last stream.
    clocks: GrantClocks,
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
    #[cfg(test)]
    pub trace_id: u32,
    peer: Option<DestHash>,
    pub path: Option<Path>,
    // Comparison only. A parked path owns no meters or reservations
    // and can never be used for dispatch without a new live offer.
    pub parked: Option<Path>,
    pub reserved: Option<Instant>,
    booked: [Option<Duration>; 2],
    adjacent: Option<(Instant, u8)>,
    pub coalesce_until: Option<Instant>,
    pub repairing_since: Option<Instant>,
    // An ACK has advanced since this path was chosen.
    answered: bool,
    // This stream's delivery over the current interval, and the growth
    // it has given each of its meters in that interval.
    delivery: Option<(Instant, u64)>,
    grown: [u64; 2],
    // Which clock held the last booking that had to wait.
    pub held: Option<super::limits::Limit>,
}

impl Lane {
    fn hops(&self) -> Option<[Hop; 2]> {
        Some(self.path?.hops(self.peer?))
    }

    /// Record delivered bytes and return how much more each meter may
    /// grow on this stream's account: no more than its own delivery rate,
    /// measured over at least one interval.
    fn allowance(&mut self, now: Instant, bytes: u64) -> [u64; 2] {
        let (start, total) = match self.delivery {
            Some((start, total)) if now.saturating_duration_since(start) < INTERVAL => {
                (start, total)
            }
            _ => {
                self.grown = [0; 2];
                (now, 0)
            }
        };
        let total = total.saturating_add(bytes);
        self.delivery = Some((start, total));
        let elapsed = now.saturating_duration_since(start).max(INTERVAL);
        let own = (u128::from(total) * 1_000_000 / elapsed.as_micros()) as u64;
        self.grown.map(|grown| own.saturating_sub(grown))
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

impl Pacing {
    pub fn idle(&mut self) {
        debug_assert!(self.meters.is_empty() && self.pairs.is_empty());
        self.meters = HashMap::new();
        self.pairs = HashMap::new();
    }

    // Use the complete attached grant set, including pressure-hidden paths.
    pub fn retain_grants(&mut self, grants: &[(TunnelId, u64)]) {
        for slot in &mut self.clocks {
            if slot.is_some_and(|(id, _)| !grants.iter().any(|&(via, _)| via == id)) {
                *slot = None;
            }
        }
    }

    // All streams on this outbound tunnel share its grant. Neither
    // another local tunnel nor the remote lease inherits that ceiling.
    pub fn limit(&mut self, via: TunnelId, bytes_per_second: u64) {
        let meter = self.meters.get_mut(&Hop::Local(via)).unwrap();
        meter.granted = true;
        meter.ceiling = bytes_per_second.clamp(1, MAX);
        meter.rate = meter.rate.min(meter.ceiling);
        if let Some(&(_, until)) = self.clocks.iter().flatten().find(|&&(id, _)| id == via) {
            meter.committed = meter.committed.max(until);
            meter.next = meter.next.max(until);
        } else {
            // The address validates the quantity before installing paths.
            let slot = self.clocks.iter_mut().find(|slot| slot.is_none()).unwrap();
            *slot = Some((via, meter.committed));
        }
    }

    pub fn release(&mut self, lane: &mut Lane) {
        lane.parked = None;
        lane.reserved = None;
        lane.adjacent = None;
        lane.coalesce_until = None;
        if let Some(hops) = lane.hops() {
            let path = lane.path.take().unwrap();
            let pair = (path.via, lane.peer.unwrap());
            let streams = self.pairs.get_mut(&pair).unwrap();
            *streams -= 1;
            if *streams == 0 {
                self.pairs.remove(&pair);
                self.meters.get_mut(&hops[0]).unwrap().peers -= 1;
            }
            for hop in hops {
                let meter = self.meters.get_mut(&hop).unwrap();
                meter.users -= 1;
                if meter.users == 0 {
                    if let Hop::Local(via) = hop
                        && meter.granted
                        && let Some((_, until)) =
                            self.clocks.iter_mut().flatten().find(|(id, _)| *id == via)
                    {
                        *until = meter.committed;
                    }
                    self.meters.remove(&hop);
                }
            }
        }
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
    ) {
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
            .is_some_and(|at| now.duration_since(at) >= INTERVAL * 4);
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
            return;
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
            return;
        };
        let path = Path { via, lease };
        lane.repairing_since = None;
        if old.is_some_and(|p| p.hops(peer) == path.hops(peer)) {
            lane.path = Some(path);
            return;
        }
        for hop in path.hops(peer) {
            self.meters
                .entry(hop)
                .or_insert_with(|| Meter::new(now))
                .users += 1;
        }
        let streams = self.pairs.entry((via, peer)).or_default();
        *streams += 1;
        if *streams == 1 {
            self.meters.get_mut(&Hop::Local(via)).unwrap().peers += 1;
        }
        self.release(lane);
        lane.path = Some(path);
        lane.answered = false;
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

    #[cfg(test)]
    fn ack(&mut self, lane: &mut Lane, now: Instant, bytes: u64) {
        self.feedback(lane, now, bytes, None);
    }

    pub fn feedback(&mut self, lane: &mut Lane, now: Instant, bytes: u64, first: Option<Instant>) {
        if bytes > 0
            && let Some([via, lease]) = lane.hops()
        {
            lane.progress();
            let allowance = lane.allowance(now, bytes);
            let remote = self.meters.get_mut(&lease).unwrap();
            let clean = remote.loss.is_none();
            let previous = remote.last_ack;
            let users = remote.users;
            lane.grown[1] += remote.ack(now, bytes, allowance[1]);
            let local = self.meters.get_mut(&via).unwrap();
            let grown = local.ack(now, bytes, allowance[0]);
            // A repair initially cuts both clocks. More local users than
            // lease users proves at least one other lease shares this
            // outbound tunnel. After one observation interval, let clean
            // traffic probe its spare capacity at one extra cell per cell
            // delivered per interval. Keep booked time and blackout debt.
            if clean
                && local.users > users
                && local
                    .loss
                    .is_some_and(|at| previous > at && now.duration_since(at) >= INTERVAL)
            {
                let before = local.rate;
                local.independent_delivery(
                    now,
                    previous,
                    first,
                    bytes,
                    allowance[0].saturating_sub(grown),
                );
                lane.grown[0] += grown + local.rate.saturating_sub(before);
            } else {
                lane.grown[0] += grown;
            }
        }
    }

    // An ACK for an old sequence repaired here ends the blackout but
    // does not establish capacity or buy cross-lease probe credit.
    pub fn migrated_progress(&mut self, lane: &mut Lane, now: Instant) {
        if let Some(hops) = lane.hops() {
            lane.progress();
            for hop in hops {
                self.meters.get_mut(&hop).unwrap().progress(now);
            }
        }
    }

    #[cfg(test)]
    fn admit(
        &mut self,
        lane: &mut Lane,
        now: Instant,
        bytes: usize,
        repair: Option<(Instant, bool)>,
    ) -> bool {
        self.reserve(
            lane,
            now,
            bytes,
            repair.map(|(sent, gap)| (sent, gap, [true; 2])),
        )
    }

    pub fn limits_view(&self, lane: &Lane) -> Option<super::limits::MeterPair> {
        let [local, lease] = lane.hops()?.map(|hop| {
            self.meters
                .get(&hop)
                .map_or_else(Default::default, |m| super::limits::MeterSample {
                    rate: m.rate,
                    loss: m.loss.is_some(),
                    ceiling: m.ceiling,
                    granted: m.granted,
                })
        });
        Some(super::limits::MeterPair { local, lease })
    }

    pub fn reserve(
        &mut self,
        lane: &mut Lane,
        now: Instant,
        bytes: usize,
        repair: Option<(Instant, bool, [bool; 2])>,
    ) -> bool {
        let Some(hops) = lane.hops() else {
            return true;
        };
        let peer = lane.peer.unwrap();
        if lane.reserved.is_none() {
            lane.booked = [None; 2];
        } else if lane.reserved.is_some_and(|at| at > now) {
            return false;
        }
        // With several senders sharing a slow path, spacing every single
        // packet across all streams can solicit a whole return cell per
        // packet. Let one cumulative ACK cover a small group. Never take
        // more than half an interval from other senders on either clock.
        if let Some((first, remaining)) = lane.adjacent.take()
            && lane.reserved.is_none()
            && repair.is_none()
            && now.duration_since(first) <= Duration::from_millis(2)
            && hops.iter().all(|hop| {
                let m = &self.meters[hop];
                let gap = Duration::from_micros(cost(bytes) * 1_000_000 / m.rate);
                m.dispatch > now
                    && m.dispatch + gap <= first + INTERVAL / 2
                    && m.probe <= now
                    && now.duration_since(m.last_ack) < INTERVAL
            })
        {
            for hop in &hops {
                let m = self.meters.get_mut(hop).unwrap();
                let gap = Duration::from_micros(cost(bytes) * 1_000_000 / m.rate);
                m.next += gap;
                m.dispatch += gap;
                m.inserted += gap;
                m.commit(now, cost(bytes));
            }
            if remaining > 1 {
                lane.adjacent = Some((first, remaining - 1));
            }
            lane.reserved = Some(now);
            return true;
        }
        let mut probe = now;
        let mut due = [now; 2];
        for (i, hop) in hops.iter().enumerate() {
            let meter = self.meters.get_mut(hop).unwrap();
            if let Some(offset) = lane.booked[i] {
                let booked = lane.reserved.unwrap() + (meter.inserted - offset);
                // A probe or a rate cut can overtake several bookings.
                // Move the queue with its first delayed waiter. Clamping
                // each waiter separately gives them all the same slot
                // and lets a returning sender win it repeatedly.
                let floor = meter.dispatch.max(meter.probe);
                if floor > booked.max(now) && meter.next > booked {
                    // A long scheduler pause is not additional path debt.
                    let slip = floor.duration_since(booked.max(now));
                    meter.next += slip;
                    meter.inserted += slip;
                }
                due[i] = now.max(booked);
                lane.booked[i] = Some(meter.inserted);
            } else {
                due[i] = now.max(meter.available(now, repair.is_some()));
            }
            probe = probe.max(meter.probe);
            due[i] = due[i].max(meter.dispatch).max(meter.probe);
        }
        let at = due[0].max(due[1]);
        if at > now {
            use super::limits::Limit;
            lane.held = Some(if at == probe && probe > due[0].min(due[1]) {
                Limit::Probe
            } else {
                match due[0].cmp(&due[1]) {
                    std::cmp::Ordering::Greater => Limit::Local,
                    std::cmp::Ordering::Less => Limit::Lease,
                    std::cmp::Ordering::Equal => Limit::Tied,
                }
            });
        }
        #[cfg(test)]
        trace::record(lane.trace_id, now, |bin| {
            // Clocks run concurrently. Report only the limiting wait and
            // count ties separately, once per booking, never per wakeup.
            if at > now {
                let limiting = match due[0].cmp(&due[1]) {
                    std::cmp::Ordering::Greater => 0,
                    std::cmp::Ordering::Less => 1,
                    std::cmp::Ordering::Equal => 2,
                };
                bin.wait_us[limiting] += at.duration_since(now).as_micros();
            }
            bin.rate = hops.map(|hop| self.meters[&hop].rate);
        });
        // Silence is a temporary gate, not a booking against future
        // bandwidth. A first packet after idle may be acknowledged
        // before the next probe. Preserve any existing queue position.
        if at > now && at == probe && lane.booked == [None; 2] {
            lane.reserved = Some(at);
            return false;
        }
        if at == now && repair.is_some() {
            lane.repairing_since.get_or_insert(now);
        }
        let cost = cost(bytes);
        for (i, hop) in hops.iter().enumerate() {
            let meter = self.meters.get_mut(hop).unwrap();
            // A replacement pays for transmitting the repair, but only
            // a surviving hop shared the original transmission's loss.
            if at == now
                && let Some((sent, gap, losses)) = repair
                && losses[i]
                && match hops[i] {
                    Hop::Local(_) => meter.shared_loss(now, peer),
                    Hop::Remote(..) => true,
                }
            {
                meter.loss(now, sent, gap, bytes);
            }
            if meter.loss.is_some() {
                lane.coalesce_until = Some(now + INTERVAL * 2);
            }
            // Reserve only the limiting clock. A slow destination must
            // not park unrelated traffic using the same outbound tunnel.
            if due[i] == at && lane.booked[i].is_none() {
                meter.next =
                    meter.next.max(at) + Duration::from_micros(cost * 1_000_000 / meter.rate);
                lane.booked[i] = Some(meter.inserted);
            }
            if at == now {
                meter.sent(now, cost);
                if repair.is_none() && meter.users > 1 && meter.loss.is_some() && meter.clean > 0 {
                    lane.adjacent = Some((now, 2));
                }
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
    fn accepted_grant_is_shared_through_fast_acks_and_repairs() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        let via = TunnelId::fixture(1);
        let mut first = Lane::default();
        let mut second = Lane::default();
        let mut other = Lane::default();
        pacing.select(&mut first, &[via], &[lease(1)], 0, 1, now);
        pacing.select(&mut second, &[via], &[lease(2)], 0, 2, now);
        pacing.select(&mut other, &[TunnelId::fixture(2)], &[lease(1)], 0, 3, now);
        pacing.limit(via, 8 * CELL);
        assert!(pacing.admit(&mut first, now, 1700, None));
        pacing.ack(&mut first, now, 2 * CELL);
        assert!(pacing.admit(&mut other, now, 1700, None));
        assert!(!pacing.admit(&mut second, now, 1700, None));
        let at = second.reserved.unwrap();
        assert_eq!(at, now + Duration::from_millis(248));
        assert!(pacing.admit(&mut second, at, 1700, Some((now, true))));
        pacing.ack(&mut second, at + INTERVAL, 128 * CELL);
        assert_eq!(pacing.meters[&Hop::Local(via)].rate, 8 * CELL);
        assert_eq!(
            pacing.meters[&Hop::Remote(PEER, lease(1).gateway, 1)].ceiling,
            MAX
        );
    }

    #[test]
    fn maximum_grant_keeps_its_debt_after_fast_acks_and_reuse() {
        let now = Instant::now();
        let via = TunnelId::fixture(1);
        for grant in [MAX, MAX + 1] {
            let mut pacing = Pacing::default();
            let mut lane = Lane::default();
            pacing.select(&mut lane, &[via], &[lease(1)], 0, 1, now);
            pacing.limit(via, grant);
            assert!(pacing.admit(&mut lane, now, 1700, None));
            let booked = pacing.meters[&Hop::Local(via)].next;
            pacing.ack(&mut lane, now, 2 * CELL);
            assert_eq!(pacing.meters[&Hop::Local(via)].next, booked);
            pacing.release(&mut lane);
            pacing.select(&mut lane, &[via], &[lease(2)], 0, 2, now);
            pacing.limit(via, grant);
            assert!(pacing.meters[&Hop::Local(via)].next > now);
        }
    }

    #[test]
    fn migrated_repair_pays_both_clocks_but_only_charges_loss_on_surviving_hops() {
        let now = Instant::now();
        let via = TunnelId::fixture(1);
        for losses in [[true, false], [false, true], [false, false]] {
            let mut pacing = Pacing::default();
            let mut lane = Lane::default();
            pacing.select(&mut lane, &[via], &[lease(1)], 0, 1, now);
            pacing.limit(via, 8 * CELL);
            assert!(pacing.reserve(&mut lane, now, 1700, Some((now, true, losses))));
            let at = now + INTERVAL;
            pacing.migrated_progress(&mut lane, at);
            assert!(lane.repairing_since.is_none());
            for (hop, loss) in lane.hops().unwrap().into_iter().zip(losses) {
                let meter = &pacing.meters[&hop];
                assert!(meter.next > now);
                assert_eq!(meter.loss.is_some(), loss);
                assert_eq!(meter.last_ack, at);
                assert_eq!(meter.delivered, 0);
                assert_eq!(meter.probe_left, 0);
            }
            assert_eq!(
                pacing.meters[&Hop::Local(via)].committed,
                now + INTERVAL / 2
            );
        }
    }

    #[test]
    fn grant_debt_survives_pressure_and_last_stream_but_not_retirement() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        let via = TunnelId::fixture(1);
        let mut lane = Lane::default();
        pacing.select(&mut lane, &[via], &[lease(1)], 0, 1, now);
        pacing.limit(via, 8 * CELL);
        assert!(pacing.admit(&mut lane, now, 1700, None));
        pacing.select(&mut lane, &[], &[lease(1)], 0, 1, now);
        pacing.retain_grants(&[(via, 8 * CELL)]);

        // Hiding a path and cancelling an unsent booking cannot reset
        // its clock or charge the replacement stream for that booking.
        for id in 1..=3 {
            let mut next = Lane::default();
            pacing.select(&mut next, &[via], &[lease(id)], 0, id, now);
            pacing.limit(via, 8 * CELL);
            assert!(!pacing.admit(&mut next, now, 1700, None));
            assert_eq!(next.reserved, Some(now + Duration::from_millis(248)));
            pacing.release(&mut next);
            pacing.idle();
        }

        pacing.retain_grants(&[]);
        assert!(pacing.clocks.iter().all(Option::is_none));
        pacing.select(&mut lane, &[via], &[lease(1)], 0, 1, now);
        pacing.limit(via, 8 * CELL);
        assert!(pacing.admit(&mut lane, now, 1700, None));
    }

    #[test]
    fn new_streams_share_granted_and_measured_capacity_independently() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        let local = [1, 2].map(TunnelId::fixture);
        let leases = [lease(1), lease(2)];
        let mut lanes = std::array::from_fn::<_, 4, _>(|_| Lane::default());
        for i in 0..2 {
            pacing.select(&mut lanes[i], &local[i..=i], &leases[i..=i], 0, 1, now);
        }
        pacing.limit(local[0], INITIAL / 3);
        pacing.limit(local[1], MAX / 2);
        // One burst on the first return path cannot claim all the streams.
        pacing.ack(&mut lanes[0], now + INTERVAL, INITIAL * 10);
        assert_eq!(pacing.meters[&Hop::Local(local[1])].load(), MAX / INITIAL);
        for interval in [1, 2] {
            pacing.ack(&mut lanes[1], now + INTERVAL * interval, INITIAL * 3 / 2);
        }
        for lane in &mut lanes[2..] {
            pacing.select(lane, &local, &leases, 0, 1, now + INTERVAL * 2);
            let path = lane.path.unwrap();
            assert!(path.via == local[1]);
            assert_eq!(path.lease, leases[1]);
        }
        for lane in &mut lanes {
            pacing.release(lane);
        }
        assert!(pacing.meters.is_empty());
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
            wall: 0,
        };
        pacing.route(&mut lanes[0], PEER, &routes, Flight::Open, 42, now);
        assert!(lanes[0].hops().unwrap() == old);
        lanes[1].reserved = Some(now + INTERVAL);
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
        assert_eq!(pacing.meters.len(), 4);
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
            assert!(pacing.admit(&mut lanes[0], now, 1700, Some((now, true))));
            assert!(!pacing.admit(&mut lanes[1], now, 1700, None));
            let due = lanes[1].reserved.unwrap();
            assert!(due > now);
            assert!(!pacing.admit(&mut lanes[1], now, 1700, None));
            assert_eq!(lanes[1].reserved, Some(due));
            assert!(pacing.admit(&mut lanes[2], now, 1700, None));
            assert!(pacing.admit(&mut lanes[1], due, 1700, None));
        }
    }

    #[test]
    fn a_late_ack_can_replace_a_queued_repair_without_charging_loss() {
        let now = Instant::now();
        for cancelled in [false, true] {
            let mut pacing = Pacing::default();
            let mut lanes = [Lane::default(), Lane::default()];
            for lane in &mut lanes {
                pacing.select(lane, &[TunnelId::fixture(1)], &[lease(1)], 0, 1, now);
            }
            assert!(pacing.admit(&mut lanes[0], now, 1700, None));
            let repair = Some((now, false));
            let lane = &mut lanes[1];
            assert!(!pacing.admit(lane, now, 1700, repair));
            let due = lane.reserved.unwrap();
            let hop = lane.hops().unwrap()[0];
            let booked = pacing.meters[&hop].next;
            assert!(!pacing.admit(lane, now + ACK_DELAY, 1700, repair));
            assert_eq!(pacing.meters[&hop].next, booked);
            assert!(lane.repairing_since.is_none());
            assert!(pacing.meters.values().all(|m| m.loss.is_none()));
            if cancelled {
                pacing.ack(lane, now + ACK_DELAY, 2 * CELL);
            }
            let pending = if cancelled { None } else { repair };
            assert!(pacing.admit(lane, due, 1700, pending));
            assert_eq!(lane.repairing_since.is_some(), !cancelled);
            for meter in pacing.meters.values() {
                assert_eq!(meter.loss.is_some(), !cancelled);
                assert_eq!(meter.repair_debt, if cancelled { 0 } else { 32 * 1700 });
            }
        }
    }

    #[test]
    fn two_timeouts_separated_by_confirmed_delivery_retain_the_lower_rate() {
        let start = Instant::now();
        for blackout in [false, true] {
            let mut meter = Meter::new(start);
            meter.ack(start + INTERVAL, 1024 * CELL, u64::MAX);
            meter.ack(start + INTERVAL * 2, 1024 * CELL, u64::MAX);
            meter.loss(start + INTERVAL * 2, start, false, 1861);
            meter.ack(start + INTERVAL * 3, 512 * CELL, u64::MAX);
            let at = start + INTERVAL * if blackout { 6 } else { 4 };
            meter.loss(at, at - INTERVAL, false, 1861);
            assert_eq!(meter.rate, if blackout { INITIAL } else { 1024 * CELL });
        }
    }

    #[test]
    fn one_burst_does_not_prove_capacity_but_sustained_delivery_survives_a_loss() {
        let now = Instant::now();
        for intervals in [1, 2] {
            let mut meter = Meter::new(now);
            for i in 1..=intervals {
                meter.ack(now + INTERVAL * i, 512 * 1024, u64::MAX);
            }
            let at = now + INTERVAL * intervals;
            meter.loss(at, now, true, 1700);
            assert_eq!(
                meter.rate,
                if intervals == 1 { INITIAL } else { 1024 * 1024 }
            );
            meter.loss(at + INTERVAL, at, true, 1700);
            assert_eq!(
                meter.rate,
                if intervals == 1 { INITIAL } else { 1024 * 1024 }
            );
        }
    }

    #[test]
    fn an_isolated_repair_does_not_hold_a_fast_path_at_the_cold_rate() {
        let start = Instant::now();
        for repairs in [1, 2, 6] {
            let mut meter = Meter::new(start);
            meter.ack(start + INTERVAL / 2, 128 * CELL, u64::MAX);
            for _ in 0..repairs {
                meter.loss(start + INTERVAL, start, true, 1700);
            }
            // No immediate refill, even after several fresh ACKs.
            meter.ack(start + INTERVAL * 3 / 2, 6 * CELL, u64::MAX);
            assert_eq!(meter.rate, INITIAL);
            meter.ack(start + INTERVAL * 2, 4 * CELL, u64::MAX);
            meter.ack(start + INTERVAL * 2 + ACK_DELAY, 4 * CELL, u64::MAX);
            assert_eq!(meter.rate > INITIAL, repairs <= 2);
        }
    }

    #[test]
    fn strong_delivery_retires_a_loss_episode_but_a_trickle_does_not() {
        let start = Instant::now();
        for bytes in [10 * CELL, 256 * CELL] {
            let mut meter = Meter::new(start);
            for _ in 0..6 {
                meter.loss(start, start, true, 1700);
            }
            meter.ack(start + INTERVAL, bytes, u64::MAX);
            assert_eq!(meter.loss.is_none(), bytes == 256 * CELL);
            if meter.loss.is_some() {
                for i in 2..=32 {
                    meter.ack(start + INTERVAL * i, bytes, u64::MAX);
                }
                assert!(meter.loss.is_none());
            }
        }
    }

    #[test]
    fn draining_a_shared_backlog_does_not_restart_slow_start_after_repeated_loss() {
        let start = Instant::now();
        let mut meter = Meter::new(start);
        meter.loss(start, start, true, 1700);
        let cut = start + INTERVAL * 2;
        meter.loss(cut, cut - INTERVAL, true, 1700);
        for i in 1..=16 {
            let prior = meter.rate;
            meter.ack(cut + INTERVAL * i, 11 * CELL, u64::MAX);
            assert!(meter.loss.is_some());
            assert!(meter.rate <= prior + prior / 32);
        }
        meter.ack(cut + INTERVAL * 17, 20 * CELL, u64::MAX);
        assert!(meter.loss.is_some());
        meter.ack(cut + INTERVAL * 18, 20 * CELL, u64::MAX);
        assert!(meter.loss.is_none());
    }

    #[test]
    fn productive_intervals_soften_the_cut_but_do_not_immediately_retry_the_failed_rate() {
        let start = Instant::now();
        for cells in [3, 12] {
            let mut meter = Meter::new(start);
            for _ in 0..6 {
                meter.loss(start, start, true, 1861);
            }
            let cut = start + INTERVAL * 2;
            meter.ack(start + INTERVAL, cells * CELL, u64::MAX);
            meter.ack(cut, cells * CELL, u64::MAX);
            let failed = meter.rate;
            meter.loss(cut, cut - INTERVAL, true, 1861);
            let reduced = meter.rate;
            assert_eq!(reduced, failed * if cells == 12 { 15 } else { 14 } / 16);
            for i in 1..=8 {
                meter.ack(cut + INTERVAL * i, 11 * CELL, u64::MAX);
            }
            assert!(meter.rate > reduced);
            assert!(meter.rate < failed);
        }
    }

    #[test]
    fn a_return_blackout_and_old_flight_do_not_compound_the_forward_cut() {
        let start = Instant::now();
        let mut meter = Meter::new(start);
        let first = start + INTERVAL;
        meter.loss(first, start, true, 1700);
        meter.loss(first + INTERVAL * 3, start, true, 1700);
        assert_eq!(meter.rate, INITIAL);
        for interval in 4..10 {
            let now = first + INTERVAL * interval;
            meter.loss(now, now - INTERVAL, false, 1700);
            assert_eq!(meter.rate, INITIAL);
        }
        let now = first + INTERVAL * 12;
        meter.loss(now, now - INTERVAL, true, 1700);
        assert!(meter.rate < INITIAL);
    }

    #[test]
    fn shared_probe_is_one_cell_per_interval_independent_of_sender_count() {
        let start = Instant::now();
        for users in [2, 3, 32] {
            let mut meter = Meter::new(start);
            meter.users = users;
            for _ in 0..6 {
                meter.loss(start, start, false, 1861);
            }
            meter.ack(start + INTERVAL, 12 * CELL, u64::MAX);
            assert_eq!(meter.rate, INITIAL);
            meter.ack(start + INTERVAL * 2, 12 * CELL, u64::MAX);
            assert_eq!(meter.rate, INITIAL + 2 * CELL);
        }
    }

    #[test]
    fn shared_probes_do_not_override_the_backoff_near_a_failed_rate() {
        let start = Instant::now();
        let mut meter = Meter::new(start);
        meter.users = 3;
        meter.loss(start, start, true, 1861);
        let cut = start + INTERVAL * 2;
        meter.loss(cut, cut - INTERVAL, true, 1861);
        // A full cell below the failed rate is a useful probe.
        meter.ack(cut + INTERVAL, 12 * CELL, u64::MAX);
        meter.ack(cut + INTERVAL * 2, 12 * CELL, u64::MAX);
        let near = meter.rate;
        assert_eq!(near, INITIAL - INITIAL / 8 + 2 * CELL);
        // Delivery now lags. A whole cell would jump above the failed rate.
        meter.ack(cut + INTERVAL * 3, 11 * CELL, u64::MAX);
        assert_eq!(meter.rate, near + near / 128);
        meter.ack(cut + INTERVAL * 4, 12 * CELL, u64::MAX);
        assert!(meter.rate < INITIAL);
        let before = meter.rate;
        meter.ack(cut + INTERVAL * 5, 12 * CELL, u64::MAX);
        assert_eq!(meter.rate, before + 2 * CELL);
    }

    #[test]
    fn a_timeout_during_sustained_delivery_needs_fresh_evidence_to_hold_again() {
        let start = Instant::now();
        let mut meter = Meter::new(start);
        for _ in 0..6 {
            meter.loss(start, start, false, 1861);
        }
        meter.ack(start + INTERVAL, 12 * CELL, u64::MAX);
        let at = start + INTERVAL * 2;
        meter.ack(at, 12 * CELL, u64::MAX);
        let before = meter.rate;
        assert!(before > INITIAL);
        meter.loss(at, at - INTERVAL, false, 1861);
        assert_eq!(meter.rate, before);
        assert_eq!(meter.loss_rate, Some(before));
        assert!(meter.repair_debt > 0);
        meter.loss(at + INTERVAL * 2, at + INTERVAL, false, 1861);
        assert!(meter.rate < before);
    }

    #[test]
    fn independent_refill_requires_a_new_flight_and_one_clock_for_all_senders() {
        let now = Instant::now();
        let mut meter = Meter::new(now);
        let previous = now + ACK_DELAY / 2;
        let at = now + ACK_DELAY;
        meter.probe_left = 0;
        for first in [None, Some(now)] {
            meter.independent_delivery(at, previous, first, 8 * CELL, u64::MAX);
        }
        assert_eq!(meter.rate, INITIAL);
        meter.independent_delivery(at, previous, Some(previous), 8 * CELL, u64::MAX);
        let raised = INITIAL + INITIAL / 2;
        assert_eq!(meter.rate, raised);
        meter.independent_delivery(at + ACK_DELAY, at, Some(previous), 8 * CELL, u64::MAX);
        assert_eq!(meter.rate, raised);
        // A new loss suppresses the extra probe until another full sample.
        meter.loss(at, now, true, 1700);
        let cut = meter.rate;
        meter.independent_delivery(
            at + ACK_DELAY * 2,
            at + ACK_DELAY,
            Some(at + ACK_DELAY),
            8 * CELL,
            u64::MAX,
        );
        assert_eq!(meter.rate, cut);
    }

    #[test]
    fn repeated_loss_bounds_probes_across_all_leases_and_ack_sizes() {
        let now = Instant::now();
        let via = TunnelId::fixture(1);
        let mut pacing = Pacing::default();
        let mut lanes = [Lane::default(), Lane::default(), Lane::default()];
        for (id, lane) in lanes.iter_mut().enumerate() {
            pacing.select(lane, &[via], &[lease(id as u32 + 1)], 0, 1, now);
        }
        let local = Hop::Local(via);
        let meter = pacing.meters.get_mut(&local).unwrap();
        meter.loss(now, now, true, 1700);
        let again = now + INTERVAL * 2;
        meter.loss(again, again, true, 1700);
        let rate = meter.rate;
        for lane in &mut lanes[1..] {
            pacing.ack(lane, again + INTERVAL / 2, CELL);
        }
        for lane in &mut lanes[1..] {
            pacing.ack(lane, again + INTERVAL, 32 * CELL);
        }
        assert_eq!(pacing.meters[&local].rate, rate + rate / 8);
    }

    #[test]
    fn only_independent_clean_delivery_reopens_a_shared_outbound_clock() {
        let now = Instant::now();
        let via = TunnelId::fixture(1);
        for shared_lease in [true, false] {
            let mut pacing = Pacing::default();
            let mut slow = Lane::default();
            let mut other = Lane::default();
            pacing.select(&mut slow, &[via], &[lease(1)], 0, 1, now);
            let target = if shared_lease { 1 } else { 2 };
            pacing.select(&mut other, &[via], &[lease(target)], 0, 2, now);
            let ceiling = INITIAL + 3 * CELL;
            pacing.limit(via, ceiling);
            assert!(pacing.admit(&mut slow, now, 1700, Some((now, true))));
            let local = Hop::Local(via);
            let booked = pacing.meters[&local].next;
            pacing.ack(&mut other, now + INTERVAL / 2, CELL);
            assert_eq!(pacing.meters[&local].rate, INITIAL);
            pacing.ack(&mut other, now + INTERVAL, CELL);
            let expected = if shared_lease {
                INITIAL
            } else {
                INITIAL + 2 * CELL
            };
            assert_eq!(pacing.meters[&local].rate, expected);
            pacing.ack(&mut other, now + INTERVAL, CELL);
            let meter = &pacing.meters[&local];
            assert_eq!(meter.rate, if shared_lease { INITIAL } else { ceiling });
            assert_eq!(meter.next, booked);
            assert!(meter.loss.is_some());
            assert_eq!(
                pacing.meters[&Hop::Remote(PEER, lease(1).gateway, 1)].rate,
                INITIAL
            );
        }
    }

    #[test]
    fn a_slow_lease_leaves_the_outbound_clock_available_to_other_peers() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        let mut slow = Lane::default();
        let mut other = Lane::default();
        let via = [TunnelId::fixture(1)];
        pacing.select(&mut slow, &via, &[lease(1)], 0, 1, now);
        pacing.select(&mut other, &via, &[lease(2)], 0, 2, now);
        let meter = pacing
            .meters
            .get_mut(&Hop::Remote(PEER, lease(1).gateway, 1))
            .unwrap();
        meter.loss(now, now, true, 1700);
        meter.next = now + INTERVAL;
        assert!(!pacing.admit(&mut slow, now, 1700, None));
        assert_eq!(pacing.meters[&Hop::Local(via[0])].next, now);
        assert!(pacing.admit(&mut other, now, 1700, None));
    }

    #[test]
    fn adjacent_send_preserves_order_of_existing_reservations() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        let mut lanes = [Lane::default(), Lane::default(), Lane::default()];
        for lane in &mut lanes {
            pacing.select(lane, &[TunnelId::fixture(1)], &[lease(1)], 0, 1, now);
        }
        for meter in pacing.meters.values_mut() {
            meter.loss(now, now, true, 1800);
            meter.clean = 1;
        }
        assert!(pacing.admit(&mut lanes[0], now, 1800, None));
        for lane in &mut lanes[1..] {
            assert!(!pacing.admit(lane, now, 1800, None));
        }
        let first = lanes[1].reserved.unwrap();
        let second = lanes[2].reserved.unwrap();
        lanes[0].reserved = None;
        assert!(pacing.admit(&mut lanes[0], now, 1800, None));
        assert!(!pacing.admit(&mut lanes[1], first, 1800, None));
        assert!(!pacing.admit(&mut lanes[2], second, 1800, None));
        assert_eq!(lanes[1].reserved, Some(second));
        assert!(lanes[2].reserved.unwrap() > second);
        assert!(pacing.admit(&mut lanes[1], second, 1800, None));
    }

    #[test]
    fn adjacent_data_charges_both_hops_and_never_bursts_repairs() {
        let now = Instant::now();
        for (rate, limit, repair) in [
            (INITIAL, 3, false),
            (INITIAL * 2, 3, false),
            (INITIAL * 3 / 4, 2, false),
            (MIN, 1, false),
            (INITIAL, 1, true),
        ] {
            let mut pacing = Pacing::default();
            let mut lanes = [Lane::default(), Lane::default()];
            for lane in &mut lanes {
                pacing.select(lane, &[TunnelId::fixture(1)], &[lease(1)], 0, 1, now);
            }
            let hops = lanes[0].hops().unwrap();
            for hop in hops {
                let meter = pacing.meters.get_mut(&hop).unwrap();
                meter.loss(now, now, true, 1800);
                meter.rate = rate;
                meter.clean = 1;
            }
            assert!(pacing.admit(&mut lanes[0], now, 1800, None));
            for _ in 1..limit {
                lanes[0].reserved = None;
                assert!(pacing.admit(&mut lanes[0], now, 1800, None));
            }
            for hop in hops {
                let gap = Duration::from_micros(2 * CELL * 1_000_000 / rate);
                assert_eq!(pacing.meters[&hop].next, now + gap * limit);
            }
            lanes[0].reserved = None;
            assert!(!pacing.admit(&mut lanes[0], now, 1800, repair.then_some((now, true))));
            assert!(!pacing.admit(&mut lanes[1], now, 1800, None));
        }
    }

    #[test]
    fn blackout_preserves_the_order_of_waiters_and_the_next_sender() {
        let start = Instant::now();
        let mut pacing = Pacing::default();
        let mut lanes = [Lane::default(), Lane::default(), Lane::default()];
        for lane in &mut lanes {
            pacing.select(lane, &[TunnelId::fixture(1)], &[lease(1)], 0, 1, start);
        }
        let now = start + INTERVAL * 2 - Duration::from_millis(40);
        assert!(pacing.admit(&mut lanes[0], now, 1700, Some((start, true))));
        lanes[0].reserved = None;
        for i in [1, 2, 0] {
            assert!(!pacing.admit(&mut lanes[i], now, 1700, None));
        }
        let first = lanes[1].reserved.unwrap();
        assert!(pacing.admit(&mut lanes[1], first, 1700, None));
        lanes[1].reserved = None;
        // The first send crossed the silence threshold. Even if its ACK
        // arrives before the next probe, the two sleepers need distinct slots.
        for i in [2, 0] {
            let wake = lanes[i].reserved.unwrap();
            assert!(!pacing.admit(&mut lanes[i], wake, 1700, None));
        }
        let second = lanes[2].reserved.unwrap();
        let third = lanes[0].reserved.unwrap();
        assert_eq!(second, first + INTERVAL);
        assert!(third > second);
        pacing.ack(&mut lanes[1], second - Duration::from_millis(1), 2 * CELL);
        assert!(!pacing.admit(&mut lanes[1], second, 1700, None));
        assert!(lanes[1].reserved.unwrap() > third);
        assert!(pacing.admit(&mut lanes[2], second, 1700, None));
        assert!(pacing.admit(&mut lanes[0], third, 1700, None));
    }

    #[test]
    fn late_wake_cannot_dispatch_the_whole_backlog() {
        let now = Instant::now();
        let mut pacing = Pacing::default();
        let mut lanes = [Lane::default(), Lane::default(), Lane::default()];
        for lane in &mut lanes {
            pacing.select(lane, &[TunnelId::fixture(1)], &[lease(1)], 0, 1, now);
        }
        assert!(pacing.admit(&mut lanes[0], now, 1700, Some((now, true))));
        for lane in &mut lanes[1..] {
            assert!(!pacing.admit(lane, now, 1700, Some((now, true))));
        }
        let late = now + Duration::from_secs(10);
        assert!(pacing.admit(&mut lanes[1], late, 1700, Some((now, true))));
        assert!(!pacing.admit(&mut lanes[2], late, 1700, Some((now, true))));
        assert_eq!(lanes[2].reserved, Some(late + INTERVAL));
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
            assert!(pacing.admit(&mut lane, now, 1700, Some((now, true))));
            lane.reserved = None;
            pacing.ack(&mut lane, now + INTERVAL, if progress { 1700 } else { 0 });
            pacing.select(&mut lane, &local, &leases, 0, 1, now + INTERVAL * 4);
            let new = lane.path.unwrap();
            assert_eq!(new.via == old.via, progress);
            assert_eq!(new.lease == old.lease, progress);
            assert_eq!(pacing.meters.len(), 2);
        }
    }

    #[test]
    fn progress_ends_a_probe_wait_without_refunding_a_grant_or_a_booking() {
        let start = Instant::now();
        let via = TunnelId::fixture(1);
        let mut lane = Lane::default();
        let mut pacing = Pacing::default();
        pacing.select(&mut lane, &[via], &[lease(1)], 0, 1, start);
        pacing.limit(via, 8 * CELL);
        let now = start + INTERVAL * 4;
        assert!(pacing.admit(&mut lane, now, 1700, Some((start, true))));
        lane.reserved = None;
        assert!(!pacing.admit(&mut lane, now, 1700, None));
        assert_eq!(lane.reserved, Some(now + INTERVAL));
        let early = now + Duration::from_millis(20);
        pacing.ack(&mut lane, early, 2 * CELL);
        assert!(lane.reserved.is_none());
        assert!(!pacing.admit(&mut lane, early, 1700, None));
        let booked = now + Duration::from_millis(248);
        assert_eq!(lane.reserved, Some(booked));
        pacing.migrated_progress(&mut lane, early);
        assert_eq!(lane.reserved, Some(booked));
        assert!(pacing.admit(&mut lane, booked, 1700, None));
    }

    #[test]
    fn silence_allows_a_probe_and_never_accumulates_a_flight() {
        let now = Instant::now();
        let mut lane = Lane::default();
        let mut pacing = Pacing::default();
        pacing.select(&mut lane, &[TunnelId::fixture(1)], &[lease(1)], 0, 1, now);
        let later = now + Duration::from_secs(5);
        assert!(pacing.admit(&mut lane, later, 1700, Some((now, true))));
        lane.reserved = None;
        assert!(!pacing.admit(&mut lane, later, 1700, Some((now, true))));
        assert_eq!(lane.reserved, Some(later + INTERVAL));
    }

    #[test]
    fn one_destination_cuts_its_own_lease_and_a_shared_tunnel_needs_a_second() {
        let now = Instant::now();
        let via = [TunnelId::fixture(1)];
        let leases = [lease(1), lease(2)];
        let [a, b] = [DestHash::new([1; 32]), DestHash::new([2; 32])];
        let later = now + Duration::from_millis(100);
        for second in [a, b] {
            let mut pacing = Pacing::default();
            let mut lanes = [Lane::default(), Lane::default(), Lane::default()];
            for (i, (lane, peer)) in lanes.iter_mut().zip([a, a, b]).enumerate() {
                let side = usize::from(peer == b);
                let routes = scheduler::Routes {
                    local: &via,
                    remote: &leases[side..=side],
                    grants: &[],
                    wall: 0,
                };
                pacing.route(lane, peer, &routes, Flight::Open, i as u32, now);
            }
            let local = Hop::Local(via[0]);
            assert_eq!(pacing.meters[&local].peers, 2);
            assert_eq!(pacing.meters[&local].users, 3);
            assert!(pacing.admit(&mut lanes[0], now, 1700, Some((now, true))));
            assert!(
                pacing.meters[&Hop::Remote(a, leases[0].gateway, 1)]
                    .loss
                    .is_some()
            );
            assert!(pacing.meters[&local].loss.is_none());
            // A second report within the interval: from the same
            // destination it is still one remote's evidence.
            let lane = if second == a { 1 } else { 2 };
            assert!(pacing.admit(&mut lanes[lane], later, 1700, Some((now, true))));
            assert_eq!(pacing.meters[&local].loss.is_some(), second == b);
            for lane in &mut lanes {
                pacing.release(lane);
            }
            assert!(pacing.meters.is_empty() && pacing.pairs.is_empty());
        }
    }

    #[test]
    fn one_stream_grows_a_shared_meter_by_no_more_than_its_own_delivery_rate() {
        let now = Instant::now();
        let via = TunnelId::fixture(1);
        let mut pacing = Pacing::default();
        let mut lanes = [Lane::default(), Lane::default()];
        pacing.select(&mut lanes[0], &[via], &[lease(1)], 0, 1, now);
        pacing.select(&mut lanes[1], &[via], &[lease(2)], 0, 2, now);
        let bytes = 512 * 1024;
        let at = now + Duration::from_millis(1);
        pacing.ack(&mut lanes[0], at, bytes);
        // Measured over one interval, this stream moved 1 MiB/s.
        let own = bytes * 2;
        assert_eq!(pacing.meters[&Hop::Local(via)].rate, INITIAL + own);
        // Its own lease clock is not shared, so slow start is unchanged.
        assert_eq!(
            pacing.meters[&Hop::Remote(PEER, lease(1).gateway, 1)].rate,
            INITIAL + bytes * 8
        );
        // Its allowance for this interval is spent.
        pacing.ack(&mut lanes[0], at, CELL);
        assert_eq!(
            pacing.meters[&Hop::Local(via)].rate,
            INITIAL + own + CELL * 2
        );
        // The other stream grows the tunnel on its own account.
        pacing.ack(&mut lanes[1], at, CELL);
        assert_eq!(
            pacing.meters[&Hop::Local(via)].rate,
            INITIAL + own + CELL * 4
        );
    }
}
