// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Decides when a stream's data goes out; the congestion window still
// decides how much may be in flight.
//
// A token bucket fills at a rate set from the window: twice the window per
// smoothed round trip in slow start, five quarters of it after. ACKs wake
// the stream; what each wake sends is what the bucket holds, so data leaves
// at the window's rate whether an ACK, a timer or the writer woke it. The
// bucket holds what the rate adds in one millisecond, the timer's step, so
// a stream woken no more often than its timer still sends at that rate.
//
// The window does not say what the path holds: on a short path most of a
// large window sits in the receiver's socket queue and overflows it. The
// sender does not see that queue, so losses teach it: what may arrive within a
// tick is held to a ceiling that doubles each round until a packet is lost,
// falls when one is, and from then on rises by a packet a round. A round trip
// under a tick puts its whole flight within one; a longer one spreads it, and
// may have as many times more in flight.
// Within the ceiling one instant releases a tick of the rate, at most half the
// window and at least sixteen packets. libtorrent does not pace: each packet
// it reads runs `while (send_pkt());` (v2.1.2 utp_stream.cpp:2995), one
// datagram per call, so one pass sends all the window has room for
// (3263-3283).

use std::time::Duration;

use tokio::time::Instant;

use crate::seq_nr::SeqNr;

// The bucket fills at these multiples of the window per round trip, in
// eighths.
const SLOW_START_GAIN_8THS: u128 = 16;
const AVOIDANCE_GAIN_8THS: u128 = 10;
// The ceiling at first. Measured on a path of a few microseconds,
// delivery is highest with 49 to 90 packets out.
pub(crate) const FLIGHT_CEILING_PACKETS: usize = 64;
// What a loss leaves of the flight it hit, in tenths: BBR.Beta
// (draft-ietf-ccwg-bbr-07 section 2.8).
const LOSS_TENTHS: usize = 7;
// The least packets the bucket holds, and the least the ceiling falls to.
pub(crate) const PACE_BURST_PACKETS: usize = 16;
// The coarsest step at which the stream's timer wakes it.
const PACE_TICK: Duration = Duration::from_millis(1);

// How a round the ceiling held raises it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CeilingGrowth {
    // No loss yet: to twice what it was.
    Doubling,
    // By a packet.
    Additive,
}

// The most packets that may be in flight for each tick of the round trip,
// learned from loss. A round ends when the first packet sent after it began is
// acknowledged, and lasts a tick at least. Only a round in which the ceiling
// held the flight raises it: any other says nothing of what a larger flight
// would meet.
#[derive(Debug)]
struct FlightCeiling {
    packets: usize,
    growth: CeilingGrowth,
    // The newest packet sent when the running loss episode lowered it. The
    // episode ends once the peer has acknowledged all up to that one, resends
    // of what was lost among them.
    episode_end: Option<SeqNr>,
    // When the round began, and the packet whose acknowledgement ends it.
    round: Option<(Instant, SeqNr)>,
    held: bool,
}

impl Default for FlightCeiling {
    fn default() -> Self {
        Self {
            packets: FLIGHT_CEILING_PACKETS,
            growth: CeilingGrowth::Doubling,
            episode_end: None,
            round: None,
            held: false,
        }
    }
}

impl FlightCeiling {
    fn begin_round(&mut self, now: Instant, highest_sent: SeqNr) {
        self.round = Some((now, highest_sent + 1));
        self.held = false;
    }

    // `flight` is the packets in flight per tick of the round trip that the
    // lost one was sent into, itself among them.
    fn on_loss(&mut self, now: Instant, flight: usize, acked: SeqNr, highest_sent: SeqNr) {
        self.begin_round(now, highest_sent);
        self.end_episode(acked);
        if flight <= self.packets && self.episode_end.is_none() {
            self.packets = (flight * LOSS_TENTHS / 10).max(PACE_BURST_PACKETS);
            self.growth = CeilingGrowth::Additive;
            self.episode_end = Some(highest_sent);
        }
    }

    fn advance(&mut self, now: Instant, acked: SeqNr, highest_sent: SeqNr) {
        self.end_episode(acked);
        let Some((began, end)) = self.round else {
            self.begin_round(now, highest_sent);
            return;
        };
        if !acked.is_at_or_after(end) || now.saturating_duration_since(began) < PACE_TICK {
            return;
        }
        if self.held {
            self.packets = self.packets.saturating_add(match self.growth {
                CeilingGrowth::Doubling => self.packets,
                CeilingGrowth::Additive => 1,
            });
        }
        self.begin_round(now, highest_sent);
    }

    fn end_episode(&mut self, acked: SeqNr) {
        self.episode_end = self.episode_end.filter(|end| !acked.is_at_or_after(*end));
    }
}

#[derive(Debug, Default)]
pub(crate) struct Pacer {
    // Bytes that may still go out now.
    budget: usize,
    // When the budget was last brought up to date; none before the first
    // send.
    refilled_at: Option<Instant>,
    // The window, round trip and gain the last refill used.
    window: usize,
    ceiling: FlightCeiling,
    srtt: Duration,
    gain_8ths: u128,
    mss: usize,
}

impl Pacer {
    fn srtt_nanos(&self) -> u128 {
        self.srtt.as_nanos().max(1)
    }

    // The bytes the bucket fills by in `elapsed`.
    fn fill(&self, elapsed: Duration) -> u128 {
        elapsed.as_nanos() * self.gain_8ths * self.window as u128 / (8 * self.srtt_nanos())
    }

    pub(crate) fn capacity(&self) -> usize {
        usize::try_from(self.fill(PACE_TICK))
            .unwrap_or(usize::MAX)
            .min(self.window / 2)
            .max(PACE_BURST_PACKETS.saturating_mul(self.mss))
    }

    // The round trip, or a tick when that is longer.
    fn spread_nanos(&self) -> u128 {
        self.srtt.max(PACE_TICK).as_nanos()
    }

    /// The most that may be in flight, whatever the window.
    pub(crate) fn flight_ceiling(&self) -> usize {
        let per_tick = self.ceiling.packets.saturating_mul(self.mss) as u128;
        let flight = per_tick.saturating_mul(self.spread_nanos()) / PACE_TICK.as_nanos();
        usize::try_from(flight).unwrap_or(usize::MAX)
    }

    /// The ceiling, not the window or a want of data, kept a packet back.
    pub(crate) fn on_ceiling_held(&mut self) {
        self.ceiling.held = true;
    }

    /// A packet sent with `flight` bytes in flight, itself among them, was
    /// lost. That lowers the ceiling, once per loss episode, unless the
    /// flight was larger than it is now. `acked` is the last packet
    /// acknowledged with all before it, `highest_sent` the newest sent.
    pub(crate) fn on_loss(
        &mut self,
        now: Instant,
        flight: usize,
        acked: SeqNr,
        highest_sent: SeqNr,
    ) {
        let per_tick = flight as u128 * PACE_TICK.as_nanos() / self.spread_nanos();
        let packets = (per_tick as usize).div_ceil(self.mss.max(1));
        self.ceiling.on_loss(now, packets, acked, highest_sent);
    }

    /// Raises the ceiling if a round that it held passed without a loss.
    pub(crate) fn advance_round(&mut self, now: Instant, acked: SeqNr, highest_sent: SeqNr) {
        self.ceiling.advance(now, acked, highest_sent);
    }

    // Tests that drive the machinery around the ceiling let this many packets
    // out.
    #[cfg(test)]
    pub(crate) fn set_flight_ceiling(&mut self, packets: usize) {
        self.ceiling.packets = packets;
    }

    /// Brings the budget up to `now` for a window of `window` bytes per
    /// round trip of `srtt`, faster while the window is in slow start.
    pub fn refill(
        &mut self,
        now: Instant,
        window: usize,
        srtt: Duration,
        mss: usize,
        slow_start: bool,
    ) {
        self.window = window.max(mss);
        self.srtt = srtt;
        self.mss = mss.max(1);
        self.gain_8ths = if slow_start {
            SLOW_START_GAIN_8THS
        } else {
            AVOIDANCE_GAIN_8THS
        };
        let capacity = self.capacity();
        let Some(at) = self.refilled_at else {
            self.budget = capacity;
            self.refilled_at = Some(now);
            return;
        };
        let added = self.fill(now.saturating_duration_since(at));
        if added > 0 {
            let added = usize::try_from(added).unwrap_or(usize::MAX);
            self.budget = self.budget.saturating_add(added).min(capacity);
            self.refilled_at = Some(now);
        } else {
            self.budget = self.budget.min(capacity);
        }
    }

    pub fn cost(&self, payload: usize) -> usize {
        payload.max(self.mss)
    }

    /// Whether a packet of `payload` bytes may go out now.
    pub fn allows(&self, payload: usize) -> bool {
        self.budget >= self.cost(payload)
    }

    /// Takes a sent packet of `payload` bytes out of the budget. A packet
    /// that must go out whatever the budget leaves it empty.
    pub fn charge(&mut self, payload: usize) {
        self.budget = self.budget.saturating_sub(self.cost(payload));
    }

    /// When the budget covers a packet of `payload` bytes.
    pub fn ready_at(&self, payload: usize) -> Option<Instant> {
        let at = self.refilled_at?;
        let short = self.cost(payload).saturating_sub(self.budget) as u128;
        let per = (self.gain_8ths * self.window as u128).max(1);
        let nanos = (short * 8 * self.srtt_nanos()).div_ceil(per);
        let wait = Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX));
        Some(at + wait)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MSS: usize = 1000;

    fn pacer(now: Instant, window: usize, srtt: Duration, slow_start: bool) -> Pacer {
        let mut pacer = Pacer::default();
        pacer.refill(now, window, srtt, MSS, slow_start);
        pacer
    }

    fn drain(pacer: &mut Pacer) -> usize {
        let mut sent = 0;
        while pacer.allows(MSS) {
            pacer.charge(MSS);
            sent += 1;
        }
        sent
    }

    #[test]
    fn a_small_window_holds_the_burst_floor() {
        let now = Instant::now();
        let mut pacer = pacer(now, 10 * MSS, Duration::from_millis(100), true);
        assert_eq!(drain(&mut pacer), PACE_BURST_PACKETS);
    }

    #[test]
    fn slow_start_fills_at_twice_the_window_per_round_trip() {
        let now = Instant::now();
        let srtt = Duration::from_millis(100);
        let mut pacer = pacer(now, 100 * MSS, srtt, true);
        drain(&mut pacer);
        assert!(!pacer.allows(MSS));
        // Two packets per millisecond: the next is ready in half of one.
        assert_eq!(pacer.ready_at(MSS), Some(now + Duration::from_micros(500)));
        pacer.refill(now + Duration::from_millis(5), 100 * MSS, srtt, MSS, true);
        assert_eq!(drain(&mut pacer), 10);
    }

    #[test]
    fn after_slow_start_it_fills_at_five_quarters_of_the_window() {
        let now = Instant::now();
        // A hundred packets a millisecond.
        let srtt = Duration::from_millis(10);
        let mut pacer = pacer(now, 800 * MSS, srtt, false);
        drain(&mut pacer);
        pacer.refill(
            now + Duration::from_micros(400),
            800 * MSS,
            srtt,
            MSS,
            false,
        );
        assert_eq!(drain(&mut pacer), 40);
    }

    #[test]
    fn an_idle_bucket_never_holds_more_than_its_capacity() {
        let now = Instant::now();
        let srtt = Duration::from_millis(100);
        let mut pacer = pacer(now, 100 * MSS, srtt, true);
        pacer.refill(now + Duration::from_secs(60), 100 * MSS, srtt, MSS, true);
        assert_eq!(drain(&mut pacer), PACE_BURST_PACKETS);
    }

    // However short the round trip, one instant releases at most half the
    // window.
    #[test]
    fn an_instant_never_releases_more_than_half_the_window() {
        let now = Instant::now();
        for srtt in [Duration::from_micros(100), Duration::ZERO] {
            let mut fast = pacer(now, 1000 * MSS, srtt, false);
            assert_eq!(drain(&mut fast), 500, "srtt {srtt:?}");
        }
    }

    // On a longer round trip a tick of the rate bounds the instant.
    #[test]
    fn an_instant_releases_a_tick_of_the_rate() {
        let now = Instant::now();
        // 2000 packets per 10 ms in slow start: 400 a millisecond.
        let mut slower = pacer(now, 2000 * MSS, Duration::from_millis(10), true);
        assert_eq!(drain(&mut slower), 400);
    }

    // Rounds of `round` from `start`, each held by the ceiling, and the
    // ceiling after each.
    fn held_rounds(pacer: &mut Pacer, start: Instant, round: Duration) -> [usize; 3] {
        [1u16, 2, 3].map(|n| {
            pacer.on_ceiling_held();
            pacer.advance_round(start + round * n.into(), n.into(), n.into());
            pacer.ceiling.packets
        })
    }

    fn at_rounds_start(start: Instant, srtt: Duration) -> Pacer {
        let mut fast = pacer(start, 4000 * MSS, srtt, false);
        fast.advance_round(start, 0.into(), 0.into());
        fast
    }

    // Until a packet is lost, each round doubles the ceiling. A round ends
    // with the ACK of the first packet sent in it, no sooner than a
    // millisecond after it began.
    #[test]
    fn the_ceiling_doubles_each_round_until_a_loss() {
        let start = Instant::now();
        let round = Duration::from_millis(1);
        let mut fast = at_rounds_start(start, round);
        assert_eq!(fast.flight_ceiling(), FLIGHT_CEILING_PACKETS * MSS);
        assert_eq!(held_rounds(&mut fast, start, round), [128, 256, 512]);
        fast.on_ceiling_held();
        fast.advance_round(start + round * 7 / 2, 4.into(), 9.into());
        assert_eq!(fast.flight_ceiling(), 512 * MSS, "half a millisecond");
        fast.advance_round(start + round * 9, 3.into(), 9.into());
        assert_eq!(fast.flight_ceiling(), 512 * MSS, "its first not answered");
        fast.advance_round(start + round * 9, 4.into(), 9.into());
        assert_eq!(fast.flight_ceiling(), 1024 * MSS);
    }

    #[test]
    fn a_round_the_ceiling_did_not_hold_leaves_it() {
        let start = Instant::now();
        let mut fast = at_rounds_start(start, Duration::from_millis(1));
        fast.advance_round(start + Duration::from_millis(1), 1.into(), 1.into());
        assert_eq!(fast.flight_ceiling(), FLIGHT_CEILING_PACKETS * MSS);
    }

    // The flight may be the ceiling for each tick of the round trip, and a
    // loss leaves seven tenths of what each tick of it held.
    #[test]
    fn the_ceiling_counts_for_each_tick_of_the_round_trip() {
        let now = Instant::now();
        for (srtt_us, packets) in [(100, 64), (1_000, 64), (1_500, 96), (20_000, 1280)] {
            let mut fast = pacer(now, 4000 * MSS, Duration::from_micros(srtt_us), false);
            assert_eq!(fast.flight_ceiling(), packets * MSS, "{srtt_us} us");
            fast.on_loss(now, (packets + 1) * MSS, 1.into(), 9.into());
            assert_eq!(fast.ceiling.packets, FLIGHT_CEILING_PACKETS);
            fast.on_loss(now, packets * MSS, 1.into(), 9.into());
            assert_eq!(fast.ceiling.packets, 44, "{srtt_us} us");
        }
    }

    // A loss leaves seven tenths of the flight it hit, once per episode, never
    // under sixteen packets. The episode ends when all sent before the cut is
    // acknowledged.
    #[test]
    fn each_loss_episode_lowers_the_ceiling_once() {
        let now = Instant::now();
        let mut fast = pacer(now, 1000 * MSS, Duration::from_millis(1), false);
        let mut lose = |flight: usize, acked: u16, highest_sent: u16| {
            fast.on_loss(now, flight * MSS, acked.into(), highest_sent.into());
            fast.flight_ceiling() / MSS
        };
        assert_eq!(lose(65, 65_500, 20), 64, "sent into more than the ceiling");
        assert_eq!(lose(60, 65_500, 20), 42);
        assert_eq!(lose(40, 65_510, 50), 42, "the same episode");
        assert_eq!(lose(40, 19, 60), 42, "one packet still out");
        assert_eq!(lose(43, 20, 60), 42, "sent into more than the ceiling");
        for (flight, acked, packets) in [(42, 20, 29), (29, 60, 20), (18, 100, 16), (16, 140, 16)] {
            assert_eq!(lose(flight, acked, acked + 40), packets);
        }
    }

    // After the first loss a round adds one packet, and a round with a loss
    // adds none.
    #[test]
    fn after_a_loss_the_ceiling_rises_a_packet_a_round() {
        let start = Instant::now();
        let round = Duration::from_millis(1);
        let mut fast = at_rounds_start(start, round);
        fast.on_loss(start, 64 * MSS, 0.into(), 0.into());
        assert_eq!(held_rounds(&mut fast, start, round), [45, 46, 47]);
        fast.on_ceiling_held();
        fast.on_loss(start + round * 4, 90 * MSS, 4.into(), 4.into());
        fast.advance_round(start + round * 4, 5.into(), 5.into());
        assert_eq!(fast.flight_ceiling(), 47 * MSS);
    }

    #[test]
    fn small_packets_cost_a_segment() {
        let now = Instant::now();
        let mut pacer = pacer(now, 10 * MSS, Duration::from_secs(1), true);
        let mut sent = 0;
        while pacer.allows(1) {
            pacer.charge(1);
            sent += 1;
        }
        assert_eq!(sent, PACE_BURST_PACKETS);
    }
}
