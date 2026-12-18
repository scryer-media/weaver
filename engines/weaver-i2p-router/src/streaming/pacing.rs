// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One clock per outbound tunnel and one per remote inbound lease. A
//! reservation covers one packet, including a repair. It does not put a
//! packet in flight or start its retransmission timer.

use super::*;
use crate::{RouterHash, tunnels::TunnelId};
use weaver_i2p_proto::lease::Lease;

const INTERVAL: Duration = Duration::from_millis(500);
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
    Remote(RouterHash, u32),
}

#[derive(Clone, Copy)]
pub(crate) struct Path {
    pub via: TunnelId,
    pub lease: Lease,
}

impl Path {
    fn hops(self) -> [Hop; 2] {
        [
            Hop::Local(self.via),
            Hop::Remote(self.lease.gateway, self.lease.tunnel),
        ]
    }
}

struct Meter {
    users: usize,
    next: Instant,
    rate: u64,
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
    // Bytes of forward progress needed to dilute repairs to 1 in 32.
    repair_debt: u64,
}

impl Meter {
    fn new(now: Instant) -> Self {
        Self {
            users: 0,
            next: now,
            // Start with a single flight. ACKs open the path quickly if
            // it has capacity. Do not make a stock relay a global cap.
            rate: INITIAL,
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
            repair_debt: 0,
        }
    }

    fn ack(&mut self, now: Instant, bytes: u64) {
        self.last_ack = now;
        self.probe = now;
        self.delivered += bytes;
        if self.loss.is_none() {
            // Increase by the newly delivered bytes per opening flight.
            self.rate = (self.rate + bytes * 8).min(MAX);
            self.next = self.next.min(now);
        }
        let elapsed = now.duration_since(self.start);
        if elapsed < INTERVAL {
            return;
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
            self.rate = self.rate.max(delivery).min(MAX);
        } else if self.loss.is_some() && delivery >= self.rate * 2 / 3 {
            self.clean = (self.clean + 1).min(20);
            // Small, infrequent probes near the last loss. Accelerate
            // after multiple clean intervals with sustained demand.
            if self.clean >= 2 && self.sustained >= self.rate * 2 / 3 {
                // A relay can drop an entire later flight. Wait for
                // feedback near a recent loss and avoid a large step
                // while repairs still account for substantial traffic.
                let step = if let Some(failed) = self.loss_rate {
                    if self.rate >= failed * 15 / 16 && self.clean <= 8 && delivery < self.rate {
                        128
                    } else {
                        32
                    }
                } else if self.repair_debt > 32 * 4 * CELL {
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
                // stream. Bound the probe on very slow paths.
                let mut increase = self.rate / step;
                if self.users > 1 && self.sustained >= self.rate * 3 / 4 {
                    let cell_rate = CELL * 1_000 / INTERVAL.as_millis() as u64;
                    increase = increase.max(cell_rate.min(self.rate / 8));
                }
                self.rate = (self.rate + increase).min(MAX);
            }
        } else {
            self.clean = 0;
        }
        #[cfg(test)]
        self.trace(now, "ack", delivery);
        self.start = now;
        self.delivered = 0;
    }

    fn loss(&mut self, now: Instant, sent: Instant, gap: bool, bytes: usize) {
        // Account even for repairs coalesced into the same rate cut.
        // Bound the history so a blackout cannot suppress growth forever.
        self.repair_debt = (self.repair_debt + 32 * bytes as u64).min(512 * CELL);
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
        self.sustained = 0;
        self.loss = Some(now);
        #[cfg(test)]
        self.trace(now, if gap { "gap" } else { "timeout" }, 0);
        self.start = now;
        self.delivered = 0;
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

    fn available(&self, now: Instant, repair: bool) -> Instant {
        if self.loss.is_none() && !repair {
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

    fn sent(&mut self, now: Instant, cost: u64) {
        // A late runtime wake may release several reservations together.
        // Preserve spacing on a recovering link even in that case.
        if self.loss.is_some() {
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

#[derive(Default)]
pub(super) struct Pacing {
    meters: HashMap<Hop, Meter>,
}

#[derive(Default)]
pub(super) struct Lane {
    pub path: Option<Path>,
    pub reserved: Option<Instant>,
    booked: [Option<Duration>; 2],
    adjacent: Option<(Instant, u8)>,
    pub coalesce_until: Option<Instant>,
    pub repairing_since: Option<Instant>,
}

impl Pacing {
    pub fn release(&mut self, lane: &mut Lane) {
        lane.reserved = None;
        lane.adjacent = None;
        lane.coalesce_until = None;
        if let Some(path) = lane.path.take() {
            for hop in path.hops() {
                let meter = self.meters.get_mut(&hop).unwrap();
                meter.users -= 1;
                if meter.users == 0 {
                    self.meters.remove(&hop);
                }
            }
        }
    }

    pub fn select(
        &mut self,
        lane: &mut Lane,
        local: &[TunnelId],
        remote: &[Lease],
        wall: u32,
        seed: u32,
        now: Instant,
    ) {
        let live = |lease: &Lease| lease.expires > wall;
        let old = lane.path;
        // Move a stalled stream only after repeated repairs without
        // delivery. A working stream remains sticky through reordering.
        let stalled = lane
            .repairing_since
            .is_some_and(|at| now.duration_since(at) >= INTERVAL * 4);
        if !stalled
            && let Some(path) = old
            && local.contains(&path.via)
            && let Some(&lease) = remote.iter().find(|l| {
                live(l) && l.gateway == path.lease.gateway && l.tunnel == path.lease.tunnel
            })
        {
            lane.path = Some(Path { lease, ..path });
            return;
        }
        let users = |hop| self.meters.get(&hop).map_or(0, |m| m.users);
        // Prefer the surviving half during renewal. Break ties with the
        // per-stream random id. Both slices have protocol bounds.
        let via = local.iter().copied().min_by_key(|&id| {
            (
                old.is_some_and(|p| (id == p.via) == stalled),
                users(Hop::Local(id)),
                id.get().get() ^ seed,
            )
        });
        let lease = remote.iter().copied().filter(live).min_by_key(|l| {
            (
                old.is_some_and(|p| {
                    (p.lease.gateway == l.gateway && p.lease.tunnel == l.tunnel) == stalled
                }),
                users(Hop::Remote(l.gateway, l.tunnel)),
                l.tunnel ^ seed.rotate_left(16),
            )
        });
        let (Some(via), Some(lease)) = (via, lease) else {
            self.release(lane);
            return;
        };
        let path = Path { via, lease };
        lane.repairing_since = None;
        if old.is_some_and(|p| p.hops() == path.hops()) {
            lane.path = Some(path);
            return;
        }
        for hop in path.hops() {
            self.meters
                .entry(hop)
                .or_insert_with(|| Meter::new(now))
                .users += 1;
        }
        self.release(lane);
        lane.path = Some(path);
    }

    pub fn ack(&mut self, lane: &mut Lane, now: Instant, bytes: u64) {
        if bytes > 0
            && let Some(path) = lane.path
        {
            lane.repairing_since = None;
            for hop in path.hops() {
                self.meters.get_mut(&hop).unwrap().ack(now, bytes);
            }
        }
    }

    pub fn admit(
        &mut self,
        lane: &mut Lane,
        now: Instant,
        bytes: usize,
        repair: Option<(Instant, bool)>,
    ) -> bool {
        let Some(path) = lane.path else { return true };
        if lane.reserved.is_none() {
            lane.booked = [None; 2];
        } else if lane.reserved.is_some_and(|at| at > now) {
            return false;
        }
        let hops = path.hops();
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
            }
            if remaining > 1 {
                lane.adjacent = Some((first, remaining - 1));
            }
            lane.reserved = Some(now);
            return true;
        }
        let mut due = [now; 2];
        for (i, hop) in hops.iter().enumerate() {
            let meter = &self.meters[hop];
            if let Some(offset) = lane.booked[i] {
                // Shift existing bookings together. Otherwise two waiters
                // can end up racing for the same dispatch time after a pair.
                let shift = meter.inserted - offset;
                due[i] = now.max(lane.reserved.unwrap() + shift);
                lane.booked[i] = Some(meter.inserted);
            } else {
                due[i] = now.max(meter.available(now, repair.is_some()));
            }
            due[i] = due[i].max(meter.dispatch).max(meter.probe);
        }
        let at = due[0].max(due[1]);
        if at == now && repair.is_some() {
            lane.repairing_since.get_or_insert(now);
        }
        let cost = cost(bytes);
        for (i, hop) in hops.iter().enumerate() {
            let meter = self.meters.get_mut(hop).unwrap();
            // An ACK can retire a queued repair and let fresh data use
            // its reservation. Charge loss only for a dispatched repair.
            if at == now
                && let Some((sent, gap)) = repair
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

    fn lease(tunnel: u32) -> Lease {
        Lease {
            gateway: RouterHash::new([1; 32]),
            tunnel,
            expires: 600,
        }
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
            assert!(lane.path.unwrap().hops() == first.hops());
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
            let hop = lane.path.unwrap().hops()[0];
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
            meter.ack(start + INTERVAL, 1024 * CELL);
            meter.ack(start + INTERVAL * 2, 1024 * CELL);
            meter.loss(start + INTERVAL * 2, start, false, 1861);
            meter.ack(start + INTERVAL * 3, 512 * CELL);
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
                meter.ack(now + INTERVAL * i, 512 * 1024);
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
            meter.ack(start + INTERVAL / 2, 128 * CELL);
            for _ in 0..repairs {
                meter.loss(start + INTERVAL, start, true, 1700);
            }
            // No immediate refill, even after several fresh ACKs.
            meter.ack(start + INTERVAL * 3 / 2, 6 * CELL);
            assert_eq!(meter.rate, INITIAL);
            meter.ack(start + INTERVAL * 2, 4 * CELL);
            meter.ack(start + INTERVAL * 2 + ACK_DELAY, 4 * CELL);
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
            meter.ack(start + INTERVAL, bytes);
            assert_eq!(meter.loss.is_none(), bytes == 256 * CELL);
            if meter.loss.is_some() {
                for i in 2..=32 {
                    meter.ack(start + INTERVAL * i, bytes);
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
            meter.ack(cut + INTERVAL * i, 11 * CELL);
            assert!(meter.loss.is_some());
            assert!(meter.rate <= prior + prior / 32);
        }
        meter.ack(cut + INTERVAL * 17, 20 * CELL);
        assert!(meter.loss.is_some());
        meter.ack(cut + INTERVAL * 18, 20 * CELL);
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
            meter.ack(start + INTERVAL, cells * CELL);
            meter.ack(cut, cells * CELL);
            let failed = meter.rate;
            meter.loss(cut, cut - INTERVAL, true, 1861);
            let reduced = meter.rate;
            assert_eq!(reduced, failed * if cells == 12 { 15 } else { 14 } / 16);
            for i in 1..=8 {
                meter.ack(cut + INTERVAL * i, 11 * CELL);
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
            meter.ack(start + INTERVAL, 12 * CELL);
            assert_eq!(meter.rate, INITIAL);
            meter.ack(start + INTERVAL * 2, 12 * CELL);
            assert_eq!(meter.rate, INITIAL + 2 * CELL);
        }
    }

    #[test]
    fn a_timeout_during_sustained_delivery_needs_fresh_evidence_to_hold_again() {
        let start = Instant::now();
        let mut meter = Meter::new(start);
        for _ in 0..6 {
            meter.loss(start, start, false, 1861);
        }
        meter.ack(start + INTERVAL, 12 * CELL);
        let at = start + INTERVAL * 2;
        meter.ack(at, 12 * CELL);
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
            .get_mut(&Hop::Remote(lease(1).gateway, 1))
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
            let hops = lanes[0].path.unwrap().hops();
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
}
