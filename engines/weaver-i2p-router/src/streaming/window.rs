// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Sequence-indexed send and receive windows. A hole cannot alias a later
//! sequence, even if every packet after the hole was selectively ACKed.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use weaver_i2p_proto::streaming::Packet;

use super::{
    Error, Outbound, Result,
    pipe::{Chunk, Mail},
};
use crate::budget::{Budget, Charge, Class};

pub(super) const WINDOW: usize = 512;
const INITIAL_RTO: Duration = Duration::from_secs(9);
const MIN_RTO: Duration = Duration::from_millis(100);
const MAX_RTO: Duration = Duration::from_secs(45);
/// The ACK delay assumed of a peer until one is seen on the stream: Java
/// holds an unrequested ACK this long.
const ASSUMED_ACK_WAIT: Duration = Duration::from_millis(500);
/// The most a learned ACK delay may hold the timer back. Java bounds an
/// unrequested ACK to its delay, 500 ms by default, and i2pd to
/// min(RTT/10, 200 ms); a longer wait is the network's or a choke's, and
/// the variance in the timer already covers jitter.
const MAX_ACK_WAIT: Duration = ASSUMED_ACK_WAIT;
/// The lowest delay option that chokes. i2pd sends 60000 when its ACK
/// cannot list every gap and reads 60000 and above as a choke; Java sends
/// 61000 and never asks for a delay this long otherwise.
const CHOKE_DELAY: u16 = 60_000;

fn slot(n: u32) -> usize {
    n as usize % WINDOW
}

fn ring<T>() -> Vec<Option<Box<T>>> {
    (0..WINDOW).map(|_| None).collect()
}

struct Segment {
    chunk: Chunk,
    close: bool,
    // Arrived ahead of the next expected sequence, and still counted in
    // the stream's and the destination's held bytes.
    ahead: bool,
}

// Include the shared charge and allocation headers for it and the payload.
pub(super) const RECEIVE_OVERHEAD: usize = size_of::<Segment>() + size_of::<Charge>() + 64;

/// Charged bytes one stream holds for its reader, received in order or
/// ahead of a hole: a full window of full packets. That covers the
/// largest window either reference sends into (i2pd 512 packets; Java
/// 128, with a 130-packet receive buffer). Reaching it chokes the peer;
/// half of it free again lifts the choke.
pub(super) const RECEIVE_BOUND: usize = WINDOW * (super::MTU + RECEIVE_OVERHEAD);
/// A peer that sends on through a choke is refused past twice the bound.
const RECEIVE_CEILING: usize = RECEIVE_BOUND * 2;
/// One stream's full hold fits whatever the pool size.
const HOLD_FLOOR: usize = RECEIVE_BOUND;

/// Charged bytes all streams to one remote destination may hold for their
/// readers, in order or past a hole: one eighth of the Streams pool, never
/// below one stream's bound. Reaching it chokes that destination's streams
/// that hold data; other destinations keep the other seven eighths.
pub(super) fn destination_hold(budget: &Budget) -> usize {
    (budget.limit(Class::Streams) / 8).max(HOLD_FLOOR)
}

pub(super) struct Receive {
    slots: Vec<Option<Box<Segment>>>,
    progress: Arc<Charge>,
    bitmap: [u64; WINDOW / 64],
    next: u32,
    highest: u32,
    // Charged bytes held ahead of a hole, and those queued for the reader
    // as of the last delivery (reads only lower it).
    ahead: usize,
    queued: usize,
    // What this stream has added to `peer_held`.
    counted: usize,
    peer_held: Arc<AtomicUsize>,
    peer_hold: usize,
    pub closed: bool,
    pub blocked: bool,
}

impl Drop for Receive {
    fn drop(&mut self) {
        self.peer_held.fetch_sub(self.counted, Ordering::Relaxed);
    }
}

impl Receive {
    /// `peer_held` is shared by every stream to the same destination.
    pub fn new(budget: &Budget, peer_held: Arc<AtomicUsize>) -> Result<Self> {
        let progress = budget.charge(Class::Streams, super::wire::MAX_PACKET + RECEIVE_OVERHEAD)?;
        Ok(Self {
            slots: ring(),
            progress: Arc::new(progress),
            bitmap: [0; WINDOW / 64],
            next: 0,
            highest: 0,
            ahead: 0,
            queued: 0,
            counted: 0,
            peer_hold: destination_hold(budget),
            peer_held,
            closed: false,
            blocked: false,
        })
    }

    pub fn peer_held(&self) -> &Arc<AtomicUsize> {
        &self.peer_held
    }

    fn cost(payload: &[u8]) -> usize {
        payload.len() + RECEIVE_OVERHEAD
    }

    fn held(&self, seq: u32) -> bool {
        let i = slot(seq);
        self.bitmap[i / 64] & (1 << (i % 64)) != 0
    }

    /// True requests an immediate acknowledgement for a gap, duplicate,
    /// or end of stream. Never ACK a packet we couldn't afford to retain.
    pub fn insert(&mut self, packet: &Packet, budget: &Budget) -> Result<bool> {
        let seq = packet.seq;
        // After the peer's CLOSE only an empty CLOSE next in order (a peer
        // that numbers each CLOSE it sends repeats it there) is counted and
        // acknowledged at its own number; it delivers nothing. A repeat is a
        // duplicate and is acknowledged again. Anything else is dropped
        // unacknowledged.
        if self.closed {
            if seq == self.next
                && seq != u32::MAX
                && packet.close
                && packet.payload.is_empty()
                && !self.held(seq)
            {
                self.next += 1;
                self.highest = self.highest.max(seq);
                return Ok(true);
            }
            if seq < self.next || self.held(seq) {
                return Ok(true);
            }
            return Err(Error::Ended);
        }
        if seq < self.next || seq - self.next >= WINDOW as u32 || self.held(seq) {
            return Ok(true);
        }
        if seq == u32::MAX {
            return Err(Error::Sequence);
        }
        let ahead = seq != self.next;
        let cost = Self::cost(&packet.payload);
        // The stream's reserved packet is always taken next in order, so
        // each stream progresses whatever the others hold.
        let reserved = !ahead && Arc::strong_count(&self.progress) == 1;
        let held = self.queued + self.ahead + cost;
        let peer = self.peer_held.load(Ordering::Relaxed) + cost;
        // A peer that sends on through a choke is refused past twice
        // either bound. A packet past either bound and a hole is dropped
        // unacknowledged, so the sender repairs it once the hole closes.
        if !reserved && (held > RECEIVE_CEILING || peer > self.peer_hold * 2)
            || ahead && (held > RECEIVE_BOUND || peer > self.peer_hold)
        {
            return Err(Error::Held);
        }
        let i = slot(seq);
        // Out-of-order packets or two full send windows can otherwise
        // consume the last byte needed to make either side readable.
        // Only the receiver creates references. A partially read chunk
        // keeps its slot until the application releases its final byte.
        let charge = if reserved {
            self.progress.clone()
        } else {
            Arc::new(budget.charge(Class::Streams, cost)?)
        };
        if ahead {
            self.ahead += cost;
            self.counted += cost;
            self.peer_held.fetch_add(cost, Ordering::Relaxed);
        }
        self.slots[i] = Some(Box::new(Segment {
            chunk: Chunk {
                bytes: packet.payload.clone(),
                charge,
            },
            close: packet.close,
            ahead,
        }));
        self.bitmap[i / 64] |= 1 << (i % 64);
        self.highest = self.highest.max(seq);
        Ok(seq != self.next || packet.syn || packet.close)
    }

    pub fn has_gaps(&self) -> bool {
        !self.blocked && !self.closed && self.next <= self.highest
    }

    /// Move contiguous chunks to the application queue as they arrive, so
    /// the ACK covers what is received, not what is read. The queue is
    /// bounded by [`RECEIVE_BOUND`]; the read-side wakeup rechecks it.
    pub fn deliver(&mut self, mail: &Mail) -> bool {
        let before = self.next;
        let mut app = mail.lock();
        while !self.closed && self.held(self.next) {
            let i = slot(self.next);
            let segment = self.slots[i].take().unwrap();
            self.bitmap[i / 64] &= !(1 << (i % 64));
            self.next += 1;
            if segment.ahead {
                self.ahead -= Self::cost(&segment.chunk.bytes);
            }
            if !segment.chunk.bytes.is_empty() && !app.dropped {
                app.push(segment.chunk);
            }
            if segment.close {
                app.eof = true;
                self.closed = true;
            }
        }
        // A full buffer reopens only once half of it is free, so the peer
        // is not unchoked for one packet at a time.
        self.queued = app.queued() + app.incoming.len() * RECEIVE_OVERHEAD;
        let held = self.queued + self.ahead;
        if held >= self.counted {
            self.peer_held
                .fetch_add(held - self.counted, Ordering::Relaxed);
        } else {
            self.peer_held
                .fetch_sub(self.counted - held, Ordering::Relaxed);
        }
        self.counted = held;
        // The destination's share chokes only a stream that holds data, so
        // its own reads reopen it.
        let peer = self.peer_held.load(Ordering::Relaxed);
        let full = held >= RECEIVE_BOUND
            || held > 0 && peer >= self.peer_hold
            || self.blocked
                && !self.closed
                && (held > RECEIVE_BOUND / 2 || held > 0 && peer > self.peer_hold / 2);
        let changed = full != self.blocked;
        self.blocked = full;
        // The reader wakes once its read mark is met, the queue is full
        // or the stream ended. A reset wakes it through retire.
        if self.next != before {
            let reader = app.readable();
            drop(app);
            if let Some(reader) = reader {
                reader.wake();
            }
        }
        changed || self.next != before
    }

    pub fn ack(&self, selective: bool) -> (Option<u32>, Vec<u32>) {
        let mut through = self.next.checked_sub(1);
        let mut gaps = Vec::new();
        if selective && !self.blocked && !self.closed {
            let mut committed = 0;
            for n in self.next..=self.highest {
                if self.held(n) {
                    through = Some(n);
                    committed = gaps.len();
                } else if gaps.len() < 255 {
                    gaps.push(n);
                } else {
                    break;
                }
            }
            gaps.truncate(committed);
        }
        (through, gaps)
    }
}

// Slots cannot be reused until every earlier packet is acknowledged.
// Link the existing slots in transmit order and, separately, in order
// of second NACK. Selective ACKs unlink arbitrary slots in constant time.
const SENT: usize = 0;
const FAST: usize = 1;
// A locally refused packet is never in SENT, so the two orders share links.
const LOCAL: usize = 2;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Pending,
    Retry,
    InFlight,
}

#[derive(Default, Clone, Copy)]
struct Order {
    head: Option<u32>,
    tail: Option<u32>,
}

#[derive(Default, Clone, Copy)]
struct Links {
    prev: Option<u32>,
    next: Option<u32>,
}

// The write permit moves from a mailbox chunk to the encoded send window.
// The repair cancellation flag, shared charge and Bytes can all outlive
// the allocating stream while local dispatch is pending.
pub(super) fn send_bytes() -> usize {
    super::wire::data_size(super::MTU, true) + size_of::<Sent>() + size_of::<Charge>() + 96
}

// Local tunnel and remote lease can be replaced independently. A
// generation changes only for the side that moved.
type Generations = [u64; 2];

#[derive(Clone, Copy)]
pub(super) struct Repair {
    pub bytes: usize,
    pub sent: Instant,
    pub gap: bool,
    path: Generations,
}

impl Repair {
    pub fn losses(self, window: &SendWindow) -> [bool; 2] {
        std::array::from_fn(|i| self.path[i] == window.path[i])
    }
}

struct Sent {
    links: [Links; 2],
    message: Outbound,
    // Keep the previous transmission while a repair waits for its link.
    sent: Option<Instant>,
    path: Generations,
    pending_path: Generations,
    phase: Phase,
    cancel: Option<Arc<AtomicBool>>,
    // Repeated gap reports for the previous flight cannot establish
    // loss of its repair. Silence is handled by the retransmission timer.
    fast_from: u32,
    retries: u8,
    nacks: u8,
}

impl Drop for Sent {
    fn drop(&mut self) {
        // The original packet was ACKed while its repair was still queued,
        // or the whole stream was retired.
        if let Some(cancel) = &self.cancel {
            cancel.store(true, Ordering::Release);
        }
    }
}

#[derive(Clone, Copy)]
struct Recovery {
    started: Instant,
    prior_rto: Duration,
    end: u32,
    // The packet whose timeout began the recovery, its first transmission,
    // and the window before the collapse. A report naming it missing
    // proves the loss.
    head: u32,
    original: Instant,
    window: usize,
    threshold: usize,
    lost: bool,
}

/// How long the shortest round trip stays the floor for early ACKs.
/// Tunnels on either side rotate within ten minutes; a slower minimum must
/// not hold a stream's growth back once the peer has moved.
const MIN_RTT_WINDOW: Duration = Duration::from_secs(10);
const MAX_ACK_DELAY: Duration = Duration::from_millis(200);

pub(super) struct SendWindow {
    slots: Vec<Option<Box<Sent>>>,
    base: u32,
    pub next: u32,
    pub delivered: u64,
    // Earliest dispatch in a newly acknowledged, unambiguous data batch.
    pub clean_since: Option<Instant>,
    pub migrated_acks: u32,
    // Timeouts shown to be early and undone.
    pub undone: u32,
    path_start: u32,
    path: Generations,
    count: usize,
    window: usize,
    threshold: usize,
    credits: usize,
    smoothed: Option<Duration>,
    // The shortest accepted round trip on this path, and when it was
    // taken. An ACK sooner than half of it after the send cannot be the
    // peer's answer to that send. Either side rotates its tunnels, so the
    // minimum holds for MIN_RTT_WINDOW and a path change drops it.
    min_rtt: Option<(Duration, Instant)>,
    variance: Duration,
    // How long past the shortest round trip the peer has held an ACK for
    // the oldest packet it covers, and when that longest hold was seen.
    // It holds for MIN_RTT_WINDOW, as the minimum does. None until a data
    // packet's ACK is seen.
    ack_wait: Option<(Duration, Instant)>,
    // When a data packet last asked the peer for an immediate ACK.
    asked: Option<Instant>,
    pub rto: Duration,
    order: [Order; 3],
    fast_count: usize,
    recovery: Option<Recovery>,
    probe: Option<(u32, Instant)>,
    fast_recovery: bool,
    pause: Option<Instant>,
    // The ACK-through of the packet that last changed the choke. An older
    // packet, one that reports less, never changes it again.
    choke_mark: Option<u32>,
    // The highest sequence sent when the choke arrived. An ACK through it
    // shows the peer took what it had been sent, as i2pd lifts its own.
    choke_through: u32,
    // When a choke was last stated. A packet sent by then waited behind
    // the choke and gives no round-trip or ACK-delay sample.
    choked_at: Option<Instant>,
    pub finished: bool,
}

impl SendWindow {
    pub fn new() -> Self {
        Self {
            slots: ring(),
            base: 0,
            next: 0,
            delivered: 0,
            clean_since: None,
            migrated_acks: 0,
            undone: 0,
            path_start: 1,
            path: [0; 2],
            count: 0,
            window: 10,
            threshold: WINDOW,
            credits: 0,
            smoothed: None,
            min_rtt: None,
            variance: Duration::ZERO,
            ack_wait: None,
            asked: None,
            rto: INITIAL_RTO,
            order: [Order::default(); 3],
            fast_count: 0,
            recovery: None,
            probe: None,
            fast_recovery: false,
            pause: None,
            choke_mark: None,
            choke_through: 0,
            choked_at: None,
            finished: false,
        }
    }

    /// Why [`Self::room`] is false.
    pub fn held(&self, now: Instant) -> super::limits::Limit {
        use super::limits::Limit;
        if self.finished {
            Limit::App
        } else if self.pause.is_some_and(|until| until > now) {
            Limit::Choke
        } else if self.count >= self.window {
            Limit::Window
        } else {
            Limit::Ring
        }
    }

    pub fn limits_view(&self, now: Instant) -> super::limits::WindowView {
        let ms = |d: Option<Duration>| d.map_or(0, |d| d.as_millis() as u64);
        [
            self.window as u64,
            self.count as u64,
            self.threshold as u64,
            ms(self.smoothed),
            ms(self.min_rtt(now)),
            ms(Some(self.rto)),
            ms(self.ack_wait()),
        ]
    }

    pub fn change_path(&mut self, local: bool, remote: bool) {
        self.path_start = self.next;
        self.min_rtt = None;
        self.path[0] += u64::from(local);
        self.path[1] += u64::from(remote);
    }

    pub fn empty(&self) -> bool {
        self.count == 0
    }

    pub fn room(&self, now: Instant) -> bool {
        !self.finished
            && self.count < self.window
            && self.next - self.base < WINDOW as u32
            && self.pause.is_none_or(|until| until <= now)
    }

    fn enqueue(&mut self, queue: usize, seq: u32) {
        let order = &mut self.order[queue];
        let queue = if queue == LOCAL { SENT } else { queue };
        let prev = order.tail.replace(seq);
        if let Some(last) = prev {
            self.slots[slot(last)].as_mut().unwrap().links[queue].next = Some(seq);
        } else {
            order.head = Some(seq);
        }
        self.slots[slot(seq)].as_mut().unwrap().links[queue] = Links { prev, next: None };
    }

    fn unlink(&mut self, queue: usize, seq: u32) {
        let order = &mut self.order[queue];
        let queue = if queue == LOCAL { SENT } else { queue };
        let Links { prev, next } = self.slots[slot(seq)].as_ref().unwrap().links[queue];
        if let Some(left) = prev {
            self.slots[slot(left)].as_mut().unwrap().links[queue].next = next;
        } else {
            order.head = next;
        }
        if let Some(right) = next {
            self.slots[slot(right)].as_mut().unwrap().links[queue].prev = prev;
        } else {
            order.tail = prev;
        }
    }

    pub fn remember(&mut self, message: Outbound, now: Instant, close: bool) {
        let seq = self.remember_pending(message, close);
        self.complete(seq, Some(now));
    }

    pub fn remember_pending(&mut self, message: Outbound, close: bool) -> u32 {
        let seq = self.next;
        self.slots[slot(seq)] = Some(Box::new(Sent {
            links: [Links::default(); 2],
            message,
            sent: None,
            path: self.path,
            pending_path: self.path,
            phase: Phase::Pending,
            cancel: None,
            fast_from: 0,
            retries: 0,
            nacks: 0,
        }));
        self.next += 1;
        self.count += 1;
        self.finished = close;
        seq
    }

    fn min_rtt(&self, now: Instant) -> Option<Duration> {
        self.min_rtt
            .filter(|&(_, at)| now.saturating_duration_since(at) < MIN_RTT_WINDOW)
            .map(|(min, _)| min)
    }

    fn sample(&mut self, sample: Duration, now: Instant) {
        if self.min_rtt(now).is_none_or(|min| sample <= min) {
            self.min_rtt = Some((sample, now));
        }
        let mean = match self.smoothed {
            None => {
                self.variance = sample / 2;
                sample
            }
            Some(old) => {
                self.variance = (self.variance * 3 + old.abs_diff(sample)) / 4;
                (old * 7 + sample) / 8
            }
        };
        self.smoothed = Some(mean);
    }

    /// How long in-order data waits for its ACK: a quarter of the round
    /// trip, which stays inside the half round trip of slack a Java
    /// sender's first timer allows (1.5 times its first sample), and at
    /// most i2pd's own 200 ms ACK delay.
    pub fn ack_delay(&self) -> Duration {
        self.smoothed.map_or(super::ACK_DELAY, |rtt| {
            (rtt / 4).clamp(Duration::from_millis(5), MAX_ACK_DELAY)
        })
    }

    fn reset_rto(&mut self, mean: Duration) {
        // The timer runs from the oldest packet in flight, which the peer
        // may ACK only after its own delay. Never fire before that delay
        // would end, with the jitter allowance i2pd adds to its own.
        let floor = mean + self.variance * 2 + self.ack_wait().unwrap_or(ASSUMED_ACK_WAIT);
        self.rto = (mean + self.variance * 4)
            .max(floor)
            .clamp(MIN_RTO, MAX_RTO);
    }

    fn ack_wait(&self) -> Option<Duration> {
        self.ack_wait.map(|(wait, _)| wait)
    }

    // A peer that ACKs at once when asked and on its own timer otherwise
    // (Java holds an unrequested ACK up to 500 ms) gives many short waits
    // between its long ones. The longest wait holds for MIN_RTT_WINDOW
    // after it was seen, whatever ACKs come between; a later wait replaces
    // it only once that window has passed.
    fn observe_ack_wait(&mut self, wait: Duration, now: Instant) {
        let wait = wait.min(MAX_ACK_WAIT);
        let held = self
            .ack_wait
            .filter(|&(old, at)| wait < old && now.saturating_duration_since(at) < MIN_RTT_WINDOW);
        self.ack_wait = Some(held.unwrap_or((wait, now)));
    }

    /// Whether the next data packet asks the peer to ACK at once: when it
    /// leaves less than a third of the window open, or ends the flight.
    /// At most once per quarter of the shortest round trip, so the peer
    /// answers with at most four extra ACKs per round trip while the ACK
    /// clock never leaves the window empty for longer than that quarter.
    pub fn asks_ack(&self, now: Instant, last: bool) -> bool {
        let left = self.window.saturating_sub(self.count + 1);
        let interval = self.min_rtt(now).map_or(super::ACK_DELAY, |min| min / 4);
        (last || left * 3 < self.window)
            && self
                .asked
                .is_none_or(|at| now.saturating_duration_since(at) >= interval)
    }

    pub fn ask_ack(&mut self, now: Instant) {
        self.asked = Some(now);
    }

    pub fn acknowledge(&mut self, packet: &Packet, now: Instant) -> Result<()> {
        self.clean_since = None;
        // Only a packet carrying the delay option states the choke: Java
        // repeats it on each packet while choking and sends 0 to lift it.
        // i2pd states it once and lifts it by acknowledging what was sent
        // before it; that is checked once this ACK is applied. A packet
        // reporting less than the one that last changed the choke was sent
        // before it, and changes nothing.
        let current = match (packet.ack, self.choke_mark) {
            (Some(through), Some(mark)) => through >= mark,
            _ => true,
        };
        match packet.delay {
            Some(ms) if current && ms >= CHOKE_DELAY => {
                self.pause = Some(now + Duration::from_millis(u64::from(ms)));
                self.choke_mark = packet.ack;
                self.choke_through = self.next.saturating_sub(1);
                self.choked_at = Some(now);
            }
            Some(_) if current && self.pause.is_some() => {
                self.pause = None;
                self.choke_mark = packet.ack;
            }
            _ => {}
        }
        let lifts = current && packet.delay.is_none() && self.pause.is_some();
        let Some(through) = packet.ack else {
            return Ok(());
        };
        if through >= self.next {
            return Err(Error::Sequence);
        }
        let base = self.base;
        // The ACK boundary itself can be listed as missing. Find the
        // highest sequence actually acknowledged, once per report.
        let mut missing = packet.nacks.iter().copied().rev().peekable();
        let highest = (base..=through).rev().find(|&seq| {
            missing.next_if_eq(&seq).is_none()
                && self.slots[slot(seq)]
                    .as_ref()
                    .is_none_or(|s| s.sent.is_some())
        });
        let mut gaps = packet
            .nacks
            .iter()
            .copied()
            .filter(|&n| n >= base)
            .peekable();
        let mut clean = packet.nacks.is_empty() && self.probe.is_none_or(|(tail, _)| tail < base);
        let mut sample = None;
        // The oldest single transmission this report covers.
        let mut oldest: Option<Instant> = None;
        let recovery = self.recovery;
        // Whether this report covers the packet that timed out, and shows
        // that its first transmission arrived.
        let mut head = false;
        let mut original = false;
        for seq in self.base..=through {
            let i = slot(seq);
            if gaps.next_if_eq(&seq).is_some() {
                if let Some(flight) = &mut self.recovery
                    && flight.head == seq
                {
                    flight.lost = true;
                }
                if let Some(sent) = &mut self.slots[i]
                    && sent.phase == Phase::InFlight
                    && highest.is_some_and(|n| n >= sent.fast_from)
                {
                    sent.nacks = sent.nacks.saturating_add(1);
                    if sent.nacks == 2 {
                        self.fast_count += 1;
                        self.enqueue(FAST, seq);
                    }
                }
                continue;
            }
            let Some(sent) = &self.slots[i] else {
                continue;
            };
            let Some(stamp) = sent.sent else {
                // Local queue admission is not evidence of transmission.
                continue;
            };
            let phase = sent.phase;
            if sent.nacks >= 2 {
                self.fast_count -= 1;
                if phase == Phase::InFlight {
                    self.unlink(FAST, seq);
                }
                self.fast_recovery &= self.fast_count != 0;
            }
            match phase {
                Phase::InFlight => self.unlink(SENT, seq),
                Phase::Retry => self.unlink(LOCAL, seq),
                Phase::Pending => {}
            }
            let sent = self.slots[i].take().unwrap();
            // Too soon to answer this send: it releases the slot but grows
            // no meter and gives no round-trip sample.
            let early = self
                .min_rtt(now)
                .is_some_and(|min| now.saturating_duration_since(stamp) < min / 2);
            // An ACK for a completed repair on a replacement path shows
            // progress but cannot prove which transmission got through.
            if early {
                clean = false;
            } else if seq >= self.path_start {
                self.delivered += super::pacing::cost(sent.message.data.len());
            } else if seq != 0 && sent.path == self.path {
                self.migrated_acks += 1;
            }
            clean &= sent.retries == 0
                && sent.path == self.path
                && seq >= self.path_start
                && !sent.message.data.is_empty()
                && phase == Phase::InFlight;
            if clean {
                self.clean_since = Some(self.clean_since.unwrap_or(stamp).min(stamp));
            }
            if let Some(flight) = recovery {
                head |= seq == flight.head;
                // An ACK sooner than any answer to the resend, or one for a
                // packet of the flight that was never resent, answers data
                // sent before the timeout.
                original |= if seq == flight.head {
                    early
                } else {
                    sent.retries == 0 && stamp < flight.started
                };
            }
            // A packet outstanding across a choke waited for the peer to
            // read; its ACK measures the choke, not the path or the delay.
            let across = self.choked_at.is_some_and(|at| stamp <= at);
            if sent.retries == 0 && sent.path == self.path && !early && !across {
                // Samples from the flight a timeout collapsed waited behind
                // it; they never shorten the timer that backed off.
                if recovery.is_none_or(|flight| stamp >= flight.started) {
                    sample = Some(now.saturating_duration_since(stamp));
                }
                if seq != 0 {
                    oldest = Some(oldest.map_or(stamp, |at| at.min(stamp)));
                }
            }
            self.count -= 1;
            self.credits += 1;
            if self.window < self.threshold || self.credits >= self.window {
                self.window = (self.window + 1).min(WINDOW);
                self.credits = 0;
            }
        }
        if !clean {
            self.clean_since = None;
        }
        while self.base < self.next && self.slots[slot(self.base)].is_none() {
            self.base += 1;
        }
        if let Some(sample) = sample {
            self.sample(sample, now);
        }
        if let Some(stamp) = oldest
            && let Some(min) = self.min_rtt(now)
        {
            self.observe_ack_wait(
                now.saturating_duration_since(stamp).saturating_sub(min),
                now,
            );
        }
        if sample.is_some()
            && let Some(mean) = self.smoothed
        {
            self.reset_rto(mean);
        }
        if lifts && (through >= self.choke_through || self.order[SENT].head.is_none()) {
            self.pause = None;
            self.choke_mark = Some(through);
        }
        if let Some(flight) = self.recovery
            && head
            && original
            && !flight.lost
        {
            self.undo(flight, now);
        } else if self.recovery.is_some_and(|flight| self.base >= flight.end) {
            // The backoff stays until a sample from a packet sent after
            // the timeout replaces it. A repaired SYN has no unambiguous
            // RTT sample yet.
            self.recovery = None;
            if self.smoothed.is_none() {
                self.rto = INITIAL_RTO;
            }
        }
        Ok(())
    }

    // The timer fired before the peer's ACK for data it already held.
    // Restore the window it collapsed, and keep the timer above the wait
    // just seen for the packet that timed out.
    fn undo(&mut self, flight: Recovery, now: Instant) {
        self.undone = self.undone.wrapping_add(1);
        self.recovery = None;
        self.window = self.window.max(flight.window);
        self.threshold = flight.threshold;
        self.credits = 0;
        let rtt = self.min_rtt(now).or(self.smoothed).unwrap_or_default();
        self.observe_ack_wait(
            now.saturating_duration_since(flight.original)
                .saturating_sub(rtt),
            now,
        );
        self.rto = flight.prior_rto;
        if let Some(mean) = self.smoothed {
            self.reset_rto(mean);
        }
    }

    pub fn deadline(&self, now: Instant) -> Option<Instant> {
        let pause = self.pause.filter(|&until| until > now);
        if pause.is_none() && (self.order[LOCAL].head.is_some() || self.order[FAST].head.is_some())
        {
            return Some(now);
        }
        let Some(seq) = self.order[SENT].head else {
            return pause;
        };
        let packet = self.slots[slot(seq)].as_ref().unwrap();
        let sent = packet.sent.expect("in flight");
        let delay = self
            .recovery
            .filter(|flight| sent < flight.started)
            .map_or(self.rto, |flight| flight.prior_rto);
        let due = sent + delay;
        let due = self
            .probe
            .filter(|&(tail, _)| tail == seq && packet.nacks == 0)
            .map_or(due, |(_, until)| due.max(until));
        // A choked peer still reports its state in the ACK of the oldest
        // packet, so its timer keeps running as the probe that asks.
        Some(pause.map_or(due, |until| until.min(due)))
    }

    /// An unconfirmed group can be a lost ACK on a shared return
    /// tunnel. Use one fresh segment to solicit a cumulative ACK. Never
    /// defer a known hole, a retry, or a second timeout for this sequence.
    pub fn can_probe(&self, now: Instant) -> bool {
        (1..=3).contains(&(self.next - self.base))
            && self.base != 0
            && self.room(now)
            && self.rto <= Duration::from_millis(500)
            && self.probe.is_none_or(|(seq, _)| seq != self.base)
            && (self.base..self.next).all(|seq| {
                self.slots[slot(seq)]
                    .as_ref()
                    .is_some_and(|s| s.phase == Phase::InFlight && s.retries == 0 && s.nacks == 0)
            })
    }

    pub fn probed(&mut self, now: Instant) {
        self.probe = Some((self.base, now + self.rto));
    }

    fn due_repair(&self, now: Instant) -> Option<u32> {
        let held = self.pause.is_some_and(|until| until > now);
        let seq = if held {
            self.order[SENT].head?
        } else {
            self.order[LOCAL]
                .head
                .or(self.order[FAST].head)
                .or(self.order[SENT].head)?
        };
        let sent = self.slots[slot(seq)].as_ref().unwrap();
        (sent.sent.is_some() && self.deadline(now)? <= now).then_some(seq)
    }

    pub fn repair(&self, now: Instant) -> Option<Repair> {
        let seq = self.due_repair(now)?;
        let sent = self.slots[slot(seq)].as_ref().unwrap();
        (seq != 0).then_some(Repair {
            bytes: sent.message.data.len(),
            sent: sent.sent?,
            gap: sent.nacks >= 2,
            path: sent.path,
        })
    }

    #[cfg(test)]
    pub fn retransmit(&mut self, now: Instant) -> Result<Option<Outbound>> {
        Ok(self.retransmit_pending(now)?.map(|(seq, message)| {
            self.complete(seq, Some(now));
            message
        }))
    }

    /// A first transmission refused locally still owns its sequence and bytes.
    /// Peek until the caller has a live path and a dispatch permit.
    pub fn retry_pending(&self, now: Instant) -> Option<(u32, Outbound)> {
        let seq = self.order[LOCAL].head?;
        let packet = self.slots[slot(seq)].as_ref().unwrap();
        (packet.sent.is_none() && self.pause.is_none_or(|until| until <= now))
            .then(|| (seq, packet.message.clone()))
    }

    pub fn requeue(&mut self, seq: u32) {
        debug_assert_eq!(self.order[LOCAL].head, Some(seq));
        self.unlink(LOCAL, seq);
        self.queue_on_path(seq);
    }

    fn queue_on_path(&mut self, seq: u32) {
        let packet = self.slots[slot(seq)].as_mut().unwrap();
        packet.pending_path = self.path;
        packet.phase = Phase::Pending;
    }

    pub fn retransmit_pending(&mut self, now: Instant) -> Result<Option<(u32, Outbound)>> {
        let Some(seq) = self.due_repair(now) else {
            return Ok(None);
        };
        let sent = self.slots[slot(seq)].as_ref().unwrap();
        if sent.retries == 10 {
            return Err(Error::Timeout);
        }
        if sent.phase == Phase::Retry {
            self.requeue(seq);
        } else {
            if sent.nacks >= 2 {
                self.unlink(FAST, seq);
            }
            self.unlink(SENT, seq);
            self.queue_on_path(seq);
        }
        let sent = self.slots[slot(seq)].as_ref().unwrap();
        let mut message = sent.message.clone();
        message.turn = sent.retries + 1;
        Ok(Some((seq, message)))
    }

    pub fn cancel_flag(&mut self, seq: u32) -> Arc<AtomicBool> {
        let packet = self.slots[slot(seq)].as_mut().unwrap();
        debug_assert!(packet.phase == Phase::Pending && packet.sent.is_some());
        packet
            .cancel
            .get_or_insert_with(|| Arc::new(AtomicBool::new(false)))
            .clone()
    }

    /// Completions are ordered per link. A late ACK can have freed the
    /// pending repair and even allowed its ring slot to be reused.
    pub fn complete(&mut self, seq: u32, sent: Option<Instant>) -> bool {
        if seq < self.base || seq >= self.next {
            return false;
        }
        let Some(packet) = self.slots[slot(seq)].as_mut() else {
            return false;
        };
        if packet.phase != Phase::Pending {
            return false;
        }
        packet.cancel = None;
        let Some(now) = sent else {
            packet.phase = Phase::Retry;
            self.enqueue(LOCAL, seq);
            return true;
        };
        packet.phase = Phase::InFlight;
        packet.path = packet.pending_path;
        if let Some(previous) = packet.sent.replace(now) {
            let fast = packet.nacks >= 2;
            packet.retries += 1;
            packet.nacks = 0;
            packet.fast_from = self.next;
            self.repaired(seq, now, previous, fast);
        }
        self.enqueue(SENT, seq);
        true
    }

    fn repaired(&mut self, seq: u32, now: Instant, previous: Instant, fast: bool) {
        // Keep the old deadlines for the rest of this flight. Back off
        // once for its loss, even when packets were sent slightly apart.
        let timeout = !fast
            && self
                .recovery
                .is_none_or(|flight| previous >= flight.started);
        let (window, threshold) = (self.window, self.threshold);
        if timeout || fast && !self.fast_recovery {
            self.threshold = (self.window / 2).max(3);
            self.window = if timeout { 3 } else { self.threshold };
            self.credits = 0;
        }
        if timeout {
            self.recovery = Some(Recovery {
                started: now,
                prior_rto: self.rto,
                end: self.next,
                head: seq,
                original: previous,
                window,
                threshold,
                lost: false,
            });
            self.rto = (self.rto * 2).min(MAX_RTO);
        }
        if fast {
            self.fast_count -= 1;
            self.fast_recovery = self.fast_count != 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message() -> Outbound {
        Outbound {
            peer: crate::DestHash::new([1; 32]),
            data: bytes::Bytes::from_static(b"payload"),
            turn: 0,
            _charge: Arc::new(
                Budget::new(64)
                    .unwrap()
                    .charge(Class::Streams, 4096)
                    .unwrap(),
            ),
        }
    }

    fn ack(seq: u32) -> Packet {
        Packet {
            ack: Some(seq),
            ..Packet::default()
        }
    }

    fn data(seq: u32, size: usize) -> Packet {
        Packet {
            seq,
            payload: bytes::Bytes::from(vec![seq as u8; size]),
            ..Packet::default()
        }
    }

    #[test]
    fn a_stream_holds_a_bounded_run_ahead_of_its_hole_and_acks_nothing_past_it() {
        let budget = Budget::new(64).unwrap();
        let held = Arc::new(AtomicUsize::new(0));
        let mut rx = Receive::new(&budget, held.clone()).unwrap();
        let size = 3000;
        let cost = Receive::cost(&vec![0; size]);
        let mut last = 0;
        while rx.insert(&data(last + 1, size), &budget).is_ok() {
            last += 1;
        }
        assert!(matches!(
            rx.insert(&data(last + 1, size), &budget),
            Err(Error::Held)
        ));
        // The run is the stream's bound, inside the sequence window.
        assert!(last as usize * cost <= RECEIVE_BOUND);
        assert!((last as usize + 1) * cost > RECEIVE_BOUND);
        assert!((last as usize) < WINDOW);
        // The peer hears of every held segment and of the hole, never of
        // the refused one.
        assert_eq!(rx.ack(true), (Some(last), vec![0]));
        assert_eq!(held.load(Ordering::Relaxed), last as usize * cost);
        let mail = Mail::new(1, budget.clone(), Arc::default()).unwrap();
        assert!(!rx.insert(&data(0, size), &budget).unwrap());
        assert!(rx.deliver(&mail));
        // Delivery releases the hold, so the repair is now admitted.
        rx.insert(&data(last + 1, size), &budget).unwrap();
        drop(rx);
        assert_eq!(held.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn unread_data_and_data_past_a_hole_are_acked_up_to_the_bound() {
        let budget = Budget::new(64).unwrap();
        let mut rx = Receive::new(&budget, Arc::default()).unwrap();
        let mail = Mail::new(1, budget.clone(), Arc::default()).unwrap();
        let size = weaver_i2p_proto::streaming::MTU;
        let arrive = |rx: &mut Receive, seq: u32| {
            let admitted = rx.insert(&data(seq, size), &budget).map(|_| ());
            rx.deliver(&mail);
            admitted
        };
        for seq in 0..100 {
            arrive(&mut rx, seq).unwrap();
        }
        assert!(!rx.blocked);
        assert_eq!(rx.ack(true), (Some(99), vec![]));
        // Packets past a hole are kept and reported; only the hole is asked for.
        for seq in 101..150 {
            arrive(&mut rx, seq).unwrap();
        }
        assert_eq!(rx.ack(true), (Some(149), vec![100]));
        arrive(&mut rx, 100).unwrap();
        // The choke comes at the bound: a full window of full packets.
        let mut seq = 150;
        while !rx.blocked {
            arrive(&mut rx, seq).unwrap();
            seq += 1;
        }
        assert_eq!(seq as usize, WINDOW);
        assert_eq!(rx.ack(true), (Some(seq - 1), vec![]));
        // A peer that sends on through the choke is held to twice the bound.
        while arrive(&mut rx, seq).is_ok() {
            seq += 1;
        }
        assert_eq!(seq as usize, 2 * WINDOW);
        assert!(matches!(arrive(&mut rx, seq), Err(Error::Held)));
        assert_eq!(rx.ack(true), (Some(seq - 1), vec![]));
    }

    #[test]
    fn one_destination_with_slow_readers_takes_only_its_share() {
        let budget = Budget::new(64).unwrap();
        let size = weaver_i2p_proto::streaming::MTU;
        let cost = Receive::cost(&vec![0; size]);
        let hold = destination_hold(&budget);
        let held = Arc::new(AtomicUsize::new(0));
        let mut streams = Vec::new();
        for id in 0..16 {
            let mut rx = Receive::new(&budget, held.clone()).unwrap();
            let mail = Mail::new(id, budget.clone(), Arc::default()).unwrap();
            // The peer sends until choked, then a window more.
            let mut seq = 0;
            while !rx.blocked {
                rx.insert(&data(seq, size), &budget).unwrap();
                rx.deliver(&mail);
                seq += 1;
            }
            for _ in 0..WINDOW {
                if rx.insert(&data(seq, size), &budget).is_ok() {
                    rx.deliver(&mail);
                }
                seq += 1;
            }
            streams.push((rx, mail));
        }
        // Past twice the share each stream took at most its reserved packet.
        let buffered: usize = streams.iter().map(|(rx, _)| rx.queued + rx.ahead).sum();
        assert!(buffered <= hold * 2 + 16 * cost, "{buffered} {hold}");
        assert_eq!(held.load(Ordering::Relaxed), buffered);
        assert!(streams.iter().all(|(rx, _)| rx.blocked));
        // Another destination's stream still receives and is acknowledged.
        let mut other = Receive::new(&budget, Arc::default()).unwrap();
        let mail = Mail::new(99, budget.clone(), Arc::default()).unwrap();
        for seq in 0..100 {
            other.insert(&data(seq, size), &budget).unwrap();
            other.deliver(&mail);
        }
        assert!(!other.blocked);
        assert_eq!(other.ack(true), (Some(99), vec![]));
        drop(streams);
        assert_eq!(held.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn streams_to_one_destination_share_one_hold_and_others_keep_theirs() {
        let budget = Budget::new(64).unwrap();
        let size = weaver_i2p_proto::streaming::MTU;
        let hold = destination_hold(&budget);
        let held = Arc::new(AtomicUsize::new(0));
        let mut refused = None;
        let mut streams = Vec::new();
        'fill: for stream in 0.. {
            let mut rx = Receive::new(&budget, held.clone()).unwrap();
            for seq in 1..WINDOW as u32 {
                match rx.insert(&data(seq, size), &budget) {
                    Ok(_) => {}
                    Err(Error::Held) => {
                        refused = Some(stream);
                        streams.push(rx);
                        break 'fill;
                    }
                    Err(other) => panic!("{other:?}"),
                }
            }
            streams.push(rx);
        }
        assert!(refused.is_some_and(|n| n > 0));
        assert!(held.load(Ordering::Relaxed) <= hold);
        assert!(held.load(Ordering::Relaxed) + Receive::cost(&vec![0; size]) > hold);
        let mut other = Receive::new(&budget, Arc::default()).unwrap();
        other.insert(&data(1, size), &budget).unwrap();
        drop(streams);
        assert_eq!(held.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn queued_data_cannot_be_acked_or_expire_before_dispatch() {
        let mut tx = SendWindow::new();
        let start = Instant::now();
        let sent = start + tx.rto * 3;
        let seq = tx.remember_pending(message(), false);
        tx.acknowledge(&ack(seq), sent).unwrap();
        assert!(!tx.empty());
        assert_eq!(tx.deadline(sent), None);
        assert!(tx.retransmit_pending(sent).unwrap().is_none());
        assert!(tx.complete(seq, Some(sent)));
        assert_eq!(tx.deadline(sent), Some(sent + tx.rto));
        let rtt = Duration::from_millis(32);
        tx.acknowledge(&ack(seq), sent + rtt).unwrap();
        assert_eq!(tx.smoothed, Some(rtt));
        assert!(tx.empty());
    }

    #[test]
    fn repair_backoff_outlasts_the_original_flight_until_a_fresh_sample() {
        let mut tx = SendWindow::new();
        let start = Instant::now();
        tx.remember(message(), start, false);
        let now = start + INITIAL_RTO;
        assert!(tx.retransmit(now).unwrap().is_some());
        tx.acknowledge(&ack(0), now).unwrap();
        assert_eq!(tx.rto, INITIAL_RTO);
        assert!(tx.smoothed.is_none());

        tx.remember(message(), now, false);
        let sent = now + Duration::from_millis(100);
        tx.acknowledge(&ack(1), sent).unwrap();
        let measured = tx.rto;
        tx.remember(message(), sent, false);
        let retry = sent + measured;
        assert!(tx.retransmit(retry).unwrap().is_some());
        assert_eq!(tx.rto, measured * 2);
        tx.remember(message(), retry, false);
        tx.acknowledge(&ack(2), retry + Duration::from_millis(50))
            .unwrap();
        assert!(!tx.empty());
        assert_eq!(tx.deadline(retry), Some(retry + measured * 2));
        assert_eq!(tx.smoothed, Some(Duration::from_millis(100)));
    }

    #[test]
    fn a_local_retry_preserves_sequence_and_waits_for_resume() {
        let mut tx = SendWindow::new();
        let now = Instant::now();
        let original = message();
        let seq = tx.remember_pending(original.clone(), false);
        assert!(tx.complete(seq, None));
        tx.acknowledge(
            &Packet {
                delay: Some(60_000),
                ..Packet::default()
            },
            now,
        )
        .unwrap();
        assert!(tx.retry_pending(now).is_none());
        let at = now + Duration::from_secs(60);
        assert_eq!(tx.deadline(now), Some(at));
        assert!(tx.retransmit_pending(at).unwrap().is_none());
        let (retry, item) = tx.retry_pending(at).unwrap();
        assert_eq!(retry, seq);
        assert!(Arc::ptr_eq(&original._charge, &item._charge));
        tx.requeue(seq);
        assert_eq!(tx.deadline(at), None);
        assert!(tx.complete(seq, Some(at)));
        assert_eq!(tx.slots[slot(seq)].as_ref().unwrap().retries, 0);
    }

    #[test]
    fn a_choke_that_drops_data_is_probed_on_the_timer_and_lifted_by_the_next_ack() {
        let mut tx = SendWindow::new();
        let start = Instant::now();
        for _ in 0..4 {
            tx.remember(message(), start, false);
        }
        let now = start + Duration::from_millis(100);
        tx.acknowledge(&ack(0), now).unwrap();
        // i2pd's ACK when its receive queue is full: packet 2 was dropped.
        tx.acknowledge(
            &Packet {
                ack: Some(3),
                nacks: vec![1, 2],
                delay: Some(65_534),
                ..Packet::default()
            },
            now,
        )
        .unwrap();
        assert!(!tx.room(now));
        let due = start + tx.rto;
        assert_eq!(tx.deadline(now), Some(due));
        let (seq, _) = tx.retransmit_pending(due).unwrap().unwrap();
        assert_eq!(seq, 1);
        assert!(tx.complete(seq, Some(due)));
        assert!(!tx.room(due));
        // i2pd's next ACK, through what was sent before the choke, lifts it.
        let later = due + Duration::from_millis(100);
        tx.acknowledge(
            &Packet {
                ack: Some(3),
                nacks: vec![2],
                ..Packet::default()
            },
            later,
        )
        .unwrap();
        assert!(tx.room(later));
    }

    #[test]
    fn only_a_current_packet_changes_the_choke() {
        let mut tx = SendWindow::new();
        let start = Instant::now();
        for _ in 0..4 {
            tx.remember(message(), start, false);
        }
        let now = start + Duration::from_millis(100);
        let choke = |through, delay| Packet {
            ack: Some(through),
            delay,
            ..Packet::default()
        };
        tx.acknowledge(&choke(1, Some(61_000)), now).unwrap();
        assert!(!tx.room(now));
        // A packet the peer sent before choking, arriving late.
        tx.acknowledge(&ack(0), now).unwrap();
        assert!(!tx.room(now));
        // A newer one without the delay option, short of what was sent
        // before the choke, leaves it in place.
        tx.acknowledge(&choke(2, None), now).unwrap();
        assert!(!tx.room(now));
        // Java's resume lifts it, and a stale choke behind it does not
        // set it again.
        tx.acknowledge(&choke(2, Some(0)), now).unwrap();
        assert!(tx.room(now));
        tx.acknowledge(&choke(1, Some(61_000)), now).unwrap();
        assert!(tx.room(now));
        // i2pd's lowest choke value chokes.
        tx.acknowledge(&choke(2, Some(60_000)), now).unwrap();
        assert!(!tx.room(now));
    }

    #[test]
    fn a_choke_gives_no_delay_sample_and_a_learned_delay_has_a_ceiling() {
        let start = Instant::now();
        let rtt = Duration::from_millis(100);
        let mut tx = SendWindow::new();
        tx.remember(message(), start, false);
        tx.acknowledge(&ack(0), start + rtt).unwrap();
        let sent = start + rtt;
        tx.remember(message(), sent, false);
        tx.remember(message(), sent, false);
        let choked = sent + rtt;
        tx.acknowledge(
            &Packet {
                ack: Some(1),
                delay: Some(61_000),
                ..Packet::default()
            },
            choked,
        )
        .unwrap();
        let (smoothed, wait) = (tx.smoothed, tx.ack_wait);
        // Released after thirty seconds of choke.
        let lifted = choked + Duration::from_secs(30);
        tx.acknowledge(
            &Packet {
                ack: Some(2),
                delay: Some(0),
                ..Packet::default()
            },
            lifted,
        )
        .unwrap();
        assert!(tx.room(lifted));
        assert_eq!((tx.smoothed, tx.ack_wait), (smoothed, wait));
        assert!(tx.rto < Duration::from_secs(1));
        // A peer that holds its ACK for three seconds is taken to hold it
        // no longer than the longest delayed ACK the references send.
        let mut tx = SendWindow::new();
        tx.remember(message(), start, false);
        tx.acknowledge(&ack(0), start + rtt).unwrap();
        tx.remember(message(), start + rtt, false);
        tx.acknowledge(&ack(1), start + rtt * 2 + Duration::from_secs(3))
            .unwrap();
        assert_eq!(tx.ack_wait(), Some(MAX_ACK_WAIT));
    }

    #[test]
    fn a_long_ack_hold_keeps_the_timer_above_it_between_prompt_acks() {
        let start = Instant::now();
        let rtt = Duration::from_millis(5);
        let hold = Duration::from_millis(500);
        let mut tx = SendWindow::new();
        tx.remember(message(), start, false);
        tx.acknowledge(&ack(0), start + rtt).unwrap();
        // One packet the peer ACKs on its own 500 ms timer.
        let mut now = start + rtt;
        tx.remember(message(), now, false);
        now += rtt + hold;
        tx.acknowledge(&ack(1), now).unwrap();
        assert!(tx.rto > hold);
        // Forty packets it ACKs at once, as asked.
        for seq in 2..42 {
            tx.remember(message(), now, false);
            now += rtt;
            tx.acknowledge(&ack(seq), now).unwrap();
        }
        assert!(tx.rto > hold, "{:?}", tx.rto);
        assert_eq!(tx.ack_wait(), Some(hold));
        // Once the window has passed with no long hold, prompt ACKs set it.
        now += MIN_RTT_WINDOW;
        tx.remember(message(), now, false);
        now += rtt;
        tx.acknowledge(&ack(42), now).unwrap();
        assert!(tx.ack_wait() < Some(hold));
    }

    #[test]
    fn an_ack_sooner_than_half_the_minimum_round_trip_grows_nothing_and_is_not_a_sample() {
        let now = Instant::now();
        let rtt = Duration::from_millis(200);
        let mut tx = SendWindow::new();
        tx.remember(message(), now, false);
        tx.acknowledge(&ack(0), now + rtt).unwrap();
        assert_eq!(tx.min_rtt(now + rtt), Some(rtt));
        let (smoothed, rto) = (tx.smoothed, tx.rto);
        let sent = now + rtt;
        tx.remember(message(), sent, false);
        tx.acknowledge(&ack(1), sent + rtt / 2 - Duration::from_millis(1))
            .unwrap();
        // The slot is released, but nothing is delivered or measured.
        assert!(tx.empty());
        assert_eq!(tx.delivered, 0);
        assert_eq!(tx.clean_since, None);
        assert_eq!((tx.smoothed, tx.rto), (smoothed, rto));
        assert_eq!(tx.min_rtt(sent), Some(rtt));
        let sent = sent + rtt;
        tx.remember(message(), sent, false);
        tx.acknowledge(&ack(2), sent + rtt / 2).unwrap();
        assert_eq!(tx.delivered, super::super::pacing::cost(7));
        assert_eq!(tx.min_rtt(sent + rtt / 2), Some(rtt / 2));
    }

    #[test]
    fn a_faster_path_is_learned_after_a_change_or_once_the_minimum_ages() {
        let now = Instant::now();
        let slow = Duration::from_millis(800);
        let fast = Duration::from_millis(100);
        let mut tx = SendWindow::new();
        tx.remember(message(), now, false);
        tx.acknowledge(&ack(0), now + slow).unwrap();
        // The peer moved to a faster tunnel we cannot see: early at first.
        let sent = now + slow;
        tx.remember(message(), sent, false);
        tx.acknowledge(&ack(1), sent + fast).unwrap();
        assert_eq!(tx.delivered, 0);
        // Once the minimum ages out, the fast answers count again.
        let sent = now + slow + MIN_RTT_WINDOW;
        tx.remember(message(), sent, false);
        tx.acknowledge(&ack(2), sent + fast).unwrap();
        assert_eq!(tx.min_rtt(sent + fast), Some(fast));
        assert!(tx.delivered > 0);
        // A path change drops the minimum at once.
        tx.change_path(true, false);
        assert_eq!(tx.min_rtt(sent + fast), None);
    }

    #[test]
    fn only_fresh_ack_batches_supply_a_dispatch_watermark() {
        let now = Instant::now();
        let mut tx = SendWindow::new();
        tx.remember(message(), now, false);
        tx.acknowledge(&ack(0), now).unwrap();
        assert_eq!(tx.clean_since, None);
        tx.remember(message(), now, false);
        tx.remember(message(), now + Duration::from_millis(4), false);
        tx.acknowledge(&ack(2), now + Duration::from_millis(9))
            .unwrap();
        assert_eq!(tx.clean_since, Some(now));
        tx.acknowledge(&ack(2), now + Duration::from_millis(10))
            .unwrap();
        assert_eq!(tx.clean_since, None);
        let next = now + Duration::from_secs(1);
        tx.remember(message(), next, false);
        let due = next + tx.rto;
        let (seq, _) = tx.retransmit_pending(due).unwrap().unwrap();
        assert!(tx.complete(seq, Some(due)));
        tx.remember(message(), due, false);
        tx.acknowledge(&ack(4), due + Duration::from_millis(10))
            .unwrap();
        assert_eq!(tx.clean_since, None);
    }

    #[test]
    fn only_completed_repairs_belong_to_the_selected_path() {
        let now = Instant::now();
        for local in [false, true] {
            for completed in [false, true] {
                let mut tx = SendWindow::new();
                tx.remember(message(), now, false);
                tx.acknowledge(&ack(0), now).unwrap();
                tx.remember(message(), now, false);
                let due = now + tx.rto;
                // Selection can change the route after peeking the repair.
                let repair = tx.repair(due).unwrap();
                tx.change_path(local, !local);
                assert_eq!(repair.losses(&tx), [!local, local]);
                let (seq, _) = tx.retransmit_pending(due).unwrap().unwrap();
                assert!(tx.complete(seq, None));
                assert_eq!(tx.repair(due).unwrap().losses(&tx), [!local, local]);
                tx.retransmit_pending(due).unwrap().unwrap();
                if completed {
                    assert!(tx.complete(seq, Some(due)));
                    assert_eq!(tx.repair(due + tx.rto).unwrap().losses(&tx), [true; 2]);
                }
                tx.acknowledge(&ack(seq), due).unwrap();
                assert_eq!(tx.delivered, 0);
                assert_eq!(tx.migrated_acks, u32::from(completed));
            }
        }
    }

    #[test]
    fn refused_repairs_cost_no_backoff_and_late_acks_cancel_pending_repairs() {
        let mut tx = SendWindow::new();
        let initial = tx.rto;
        let now = Instant::now();
        tx.remember(message(), now, false);
        let due = now + initial;
        for _ in 0..12 {
            let (seq, _) = tx.retransmit_pending(due).unwrap().unwrap();
            assert_eq!(tx.deadline(due), None);
            assert!(tx.complete(seq, None));
            assert_eq!(tx.window, 10);
            assert_eq!(tx.rto, initial);
        }
        let (seq, _) = tx.retransmit_pending(due).unwrap().unwrap();
        let cancelled = tx.cancel_flag(seq);
        tx.acknowledge(&ack(seq), due).unwrap();
        assert!(cancelled.load(Ordering::Acquire));
        assert!(!tx.complete(seq, Some(due)));
        assert!(tx.empty());
        let item = message();
        for n in 1..WINDOW as u32 {
            tx.remember(item.clone(), due, false);
            tx.acknowledge(&ack(n), due).unwrap();
        }
        let next = tx.remember_pending(item, false);
        assert_eq!(slot(next), slot(seq));
        assert!(!tx.complete(seq, None));
        assert!(tx.complete(next, Some(due)));
    }

    #[test]
    fn queued_fast_repairs_share_one_cut_and_ignore_repeated_nacks() {
        let mut tx = SendWindow::new();
        let now = Instant::now();
        for _ in 0..3 {
            tx.remember(message(), now, false);
        }
        let report = Packet {
            nacks: vec![0, 1],
            ..ack(2)
        };
        tx.acknowledge(&report, now).unwrap();
        tx.acknowledge(&report, now).unwrap();
        let window = tx.window;
        for seq in 0..2 {
            assert_eq!(tx.retransmit_pending(now).unwrap().unwrap().0, seq);
        }
        tx.acknowledge(&report, now).unwrap();
        assert_eq!(tx.deadline(now), None);
        assert_eq!(tx.window, window);
        assert!(tx.complete(0, None));
        assert!(tx.complete(1, Some(now)));
        assert_eq!(tx.retransmit_pending(now).unwrap().unwrap().0, 0);
        assert!(tx.complete(0, Some(now)));
        assert_eq!(tx.window, window / 2);
        assert_eq!(tx.fast_count, 0);
        assert_eq!(tx.deadline(now), Some(now + tx.rto));
    }

    mod read_mark {
        use std::{
            io::ErrorKind,
            pin::Pin,
            task::{Context, Poll, Wake, Waker},
        };

        use tokio::io::{AsyncRead, ReadBuf};

        use super::*;
        use crate::streaming::pipe::{CHUNKS, HOLD_CHUNKS, MOST_MARK};

        #[derive(Default)]
        struct Wakes(AtomicUsize);

        impl Wake for Wakes {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        impl Wakes {
            fn count(&self) -> usize {
                self.0.load(Ordering::Relaxed)
            }
        }

        /// Reads into `room` bytes once, with `wakes` as the waker.
        fn read(
            stream: &mut crate::Stream,
            wakes: &Arc<Wakes>,
            room: usize,
        ) -> Poll<std::io::Result<Vec<u8>>> {
            let waker = Waker::from(wakes.clone());
            let mut bytes = vec![0; room];
            let mut into = ReadBuf::new(&mut bytes);
            Pin::new(stream)
                .poll_read(&mut Context::from_waker(&waker), &mut into)
                .map_ok(|()| into.filled().to_vec())
        }

        struct Reader {
            budget: Budget,
            rx: Receive,
            mail: Arc<Mail>,
            stream: crate::Stream,
            wakes: Arc<Wakes>,
            seq: u32,
        }

        impl Reader {
            fn new(mark: usize) -> Self {
                let budget = Budget::new(64).unwrap();
                let rx = Receive::new(&budget, Arc::default()).unwrap();
                let mail = Mail::new(1, budget.clone(), Arc::default()).unwrap();
                mail.set_read_mark(mark);
                let stream = mail.open().stream;
                Self {
                    budget,
                    rx,
                    mail,
                    stream,
                    wakes: Arc::default(),
                    seq: 0,
                }
            }

            fn read(&mut self, room: usize) -> Poll<std::io::Result<Vec<u8>>> {
                read(&mut self.stream, &self.wakes, room)
            }

            fn arrive(&mut self, packet: Packet) {
                self.rx.insert(&packet, &self.budget).unwrap();
                self.rx.deliver(&self.mail);
                self.seq += 1;
            }

            fn data(&mut self, size: usize) {
                self.arrive(data(self.seq, size));
            }
        }

        const BLOCK: usize = 16 * 1024;
        const MTU: usize = weaver_i2p_proto::streaming::MTU;

        #[test]
        fn full_packets_wake_the_reader_once_when_the_mark_is_crossed() {
            let mut reader = Reader::new(BLOCK);
            assert!(reader.read(BLOCK).is_pending());
            let crossing = BLOCK.div_ceil(MTU);
            for n in 1..=crossing {
                reader.data(MTU);
                assert_eq!(reader.wakes.count(), usize::from(n == crossing), "{n}");
            }
            assert!(matches!(reader.read(BLOCK), Poll::Ready(Ok(b)) if b.len() == BLOCK));
        }

        #[test]
        fn a_mark_of_one_wakes_the_reader_for_every_packet() {
            let mut reader = Reader::new(1);
            for n in 1..=CHUNKS + 3 {
                assert!(reader.read(BLOCK).is_pending());
                reader.data(MTU);
                assert_eq!(reader.wakes.count(), n);
                assert!(matches!(reader.read(BLOCK), Poll::Ready(Ok(b)) if b.len() == MTU));
            }
        }

        #[test]
        fn half_a_queue_of_small_packets_wakes_the_reader_below_the_mark() {
            let mut reader = Reader::new(BLOCK);
            assert!(reader.read(BLOCK).is_pending());
            for n in 1..=HOLD_CHUNKS {
                reader.data(1);
                assert_eq!(reader.wakes.count(), usize::from(n == HOLD_CHUNKS), "{n}");
                assert!(!reader.rx.blocked);
            }
            assert!(matches!(reader.read(BLOCK), Poll::Ready(Ok(b)) if b.len() == HOLD_CHUNKS));
            assert!(reader.read(BLOCK).is_pending());
        }

        #[test]
        fn a_close_below_the_mark_wakes_once_and_delivers_then_ends() {
            let mut reader = Reader::new(BLOCK);
            assert!(reader.read(BLOCK).is_pending());
            reader.data(100);
            assert_eq!(reader.wakes.count(), 0);
            let seq = reader.seq;
            reader.arrive(Packet {
                seq,
                close: true,
                ..Packet::default()
            });
            assert_eq!(reader.wakes.count(), 1);
            assert!(matches!(reader.read(BLOCK), Poll::Ready(Ok(b)) if b.len() == 100));
            assert!(matches!(reader.read(BLOCK), Poll::Ready(Ok(b)) if b.is_empty()));
            assert_eq!(reader.wakes.count(), 1);
        }

        #[test]
        fn after_the_peers_close_only_its_next_close_is_counted() {
            let mut reader = Reader::new(BLOCK);
            let close = |seq| Packet {
                seq,
                close: true,
                ..Packet::default()
            };
            reader.arrive(close(0));
            let next = reader.rx.next;
            // An empty packet, data, or a CLOSE past the next number are
            // dropped unacknowledged and leave the count where it was.
            for packet in [
                Packet {
                    seq: next,
                    ..Packet::default()
                },
                data(next, 10),
                close(next + 1),
            ] {
                assert!(matches!(
                    reader.rx.insert(&packet, &reader.budget),
                    Err(Error::Ended)
                ));
                assert_eq!(reader.rx.next, next);
            }
            // The next CLOSE is counted; its repeat is a duplicate.
            for _ in 0..2 {
                assert!(reader.rx.insert(&close(next), &reader.budget).unwrap());
                assert_eq!(reader.rx.next, next + 1);
            }
        }

        #[test]
        fn a_reset_below_the_mark_wakes_at_once_with_the_error() {
            let mut reader = Reader::new(BLOCK);
            assert!(reader.read(BLOCK).is_pending());
            reader.data(100);
            assert_eq!(reader.wakes.count(), 0);
            reader.mail.retire(Some(ErrorKind::ConnectionReset));
            assert_eq!(reader.wakes.count(), 1);
            assert!(matches!(
                reader.read(BLOCK),
                Poll::Ready(Err(e)) if e.kind() == ErrorKind::ConnectionReset
            ));
        }

        #[test]
        fn lowering_the_mark_below_the_queue_wakes_and_delivers_it() {
            let mut reader = Reader::new(BLOCK);
            assert!(reader.read(BLOCK).is_pending());
            for _ in 0..3 {
                reader.data(MTU);
            }
            assert_eq!(reader.wakes.count(), 0);
            reader.mail.set_read_mark(3 * MTU + 1);
            assert_eq!(reader.wakes.count(), 0);
            reader.mail.set_read_mark(2 * MTU);
            assert_eq!(reader.wakes.count(), 1);
            assert!(matches!(reader.read(BLOCK), Poll::Ready(Ok(b)) if b.len() == 3 * MTU));
        }

        #[test]
        fn a_read_with_less_room_than_the_mark_waits_only_for_its_room() {
            let mut reader = Reader::new(BLOCK);
            assert!(reader.read(4).is_pending());
            reader.data(3);
            assert_eq!(reader.wakes.count(), 0);
            reader.data(3);
            assert_eq!(reader.wakes.count(), 1);
            assert!(matches!(reader.read(4), Poll::Ready(Ok(b)) if b.len() == 4));
        }

        #[test]
        fn the_mark_is_bounded_by_half_the_queue() {
            assert_eq!(HOLD_CHUNKS, 16);
            assert_eq!(MOST_MARK, 16 * 1812);
            let mut reader = Reader::new(usize::MAX);
            assert_eq!(reader.mail.lock().mark, MOST_MARK);
            // The highest mark wakes at half the queue, far from the choke.
            assert!(reader.read(MOST_MARK).is_pending());
            for n in 1..=HOLD_CHUNKS {
                reader.data(MTU);
                assert_eq!(reader.wakes.count(), usize::from(n == HOLD_CHUNKS), "{n}");
                assert!(!reader.rx.blocked);
            }
            assert!(matches!(reader.read(MOST_MARK), Poll::Ready(Ok(b)) if b.len() == MOST_MARK));
            // A 16 KiB mark wakes at 10 full packets.
            let mut reader = Reader::new(BLOCK);
            assert!(reader.read(BLOCK).is_pending());
            for n in 1..=10 {
                reader.data(MTU);
                assert_eq!(reader.wakes.count(), usize::from(n == 10), "{n}");
            }
            reader.mail.set_read_mark(0);
            assert_eq!(reader.mail.lock().mark, 1);
        }
    }
}
