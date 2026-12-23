// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One destination, one reliable stream. Keep gap-acked chunks until the
//! cumulative acknowledgement passes them, since the receiver may renege.

use super::pace::{Pacer, Rate};
use super::{
    DatagramQueue, Duration, Instant, MAX_PIECES, MAX_WINDOW, MIN_GRANT, MTU, PROBE_MTU, Tsn,
    wire::*,
};
use bytes::Bytes;
use std::collections::VecDeque;

const MAX_PENDING: usize = 64 * 1024;
const BYTES_PER_SLOT: usize = MAX_WINDOW / MAX_PIECES;
const DATA_HEADERS: usize = 12 + 16;
pub(super) const PAYLOAD: usize = MTU - DATA_HEADERS;
const RTO_MIN: Duration = Duration::from_millis(200);
const RTO_MAX: Duration = Duration::from_secs(10);
pub(super) const INITIAL_CWND: usize = 10 * PAYLOAD;
/// Losses in a row that show a path no longer carries a packet size
/// (RFC 8899 section 5.1.2).
const MAX_PROBES: u8 = 3;
/// RFC 9260 section 6.2 lets a peer hold a SACK this long.
const PEER_ACK_DELAY: Duration = Duration::from_millis(200);
/// Below this a timer measures the host's scheduling, not the path.
const TIMER_SLACK: Duration = Duration::from_millis(2);
/// The least round trip is looked for over one to two of these.
const LEAST_WINDOW: Duration = Duration::from_secs(150);
/// Chunks acknowledged past a gap that make it a loss at once, as long as
/// this path has never been seen to reorder.
const GAP_THRESHOLD: usize = 3;

struct Message {
    bytes: Bytes,
    ppid: u32,
    begun: bool,
}

struct Piece {
    bytes: Bytes,
    sid: u16,
    ssn: u16,
    flags: u8,
    ppid: u32,
    sent: Instant,
    retries: u8,
    in_flight: bool,
    resend: bool,
    /// What its first transmission left in.
    packet: Packet,
}

// The four queues charge at most one slot each per BYTES_PER_SLOT.
// Include the fixed bitmap in the metadata reserve even at minimum grant.
const _: () = {
    let slot = size_of::<Message>() + size_of::<Piece>() + 2 * size_of::<Tsn>();
    assert!(slot * (MIN_GRANT / BYTES_PER_SLOT) + size_of::<Gaps>() <= MIN_GRANT / 2);
};

impl Piece {
    fn encode(&self, out: &mut [u8], tsn: Tsn) -> usize {
        let len = 16 + self.bytes.len();
        let padded = len.next_multiple_of(4);
        out[0] = DATA;
        out[1] = self.flags;
        put16(out, 2, len as u16);
        put32(out, 4, tsn.0);
        put16(out, 8, self.sid);
        put16(out, 10, self.ssn);
        put32(out, 12, self.ppid);
        out[16..len].copy_from_slice(&self.bytes);
        out[len..padded].fill(0);
        padded
    }
}

#[derive(Clone, Copy)]
enum Packet {
    Base,
    Probe,
    Large,
}

#[derive(Clone, Copy)]
enum PacketSize {
    /// `lost` probes in a row were lost, or their arrival was not shown.
    Untried {
        lost: u8,
    },
    /// The packet that ends with this TSN is the probe.
    Pending {
        end: Tsn,
        lost: u8,
    },
    /// Large packets arrive. `lost` counts the times in a row that one did
    /// not. Only a packet sent after `since` can add to it: later than every
    /// large packet known to have arrived, and than the last loss counted.
    Large {
        since: Tsn,
        lost: u8,
    },
    Base,
}

/// What was found lost, and so which reduction it asks for.
#[derive(Clone, Copy)]
enum Loss {
    /// Part of a flight. One reduction answers for the whole flight.
    Chunk,
    /// A retransmission that left at this time.
    Retry(Instant),
    Timeout,
}

/// The most recently sent chunk known to have arrived (RFC 8985 section 6.2,
/// steps 1 and 2).
#[derive(Clone, Copy)]
struct Heard {
    sent: Instant,
    tsn: Tsn,
    rtt: Duration,
}

impl Heard {
    fn left_after(&self, sent: Instant, tsn: Tsn) -> bool {
        self.sent > sent || self.sent == sent && self.tsn.after(tsn)
    }
}

/// The least round trip since `began` and in the window before that.
struct Least {
    began: Instant,
    now: Duration,
    before: Duration,
}

/// What one SACK newly acknowledges on the current path.
#[derive(Default)]
struct News {
    acked: usize,
    latest: Option<Heard>,
    /// The round trip of the latest chunk that was sent only once.
    rtt: Option<Duration>,
}

/// The loss probe of RFC 8985 section 7.
#[derive(Clone, Copy)]
enum Tail {
    Idle,
    Due,
    Sent { end: Tsn, resent: bool },
}

struct Path {
    size: PacketSize,
    cwnd: usize,
    threshold: usize,
    partial: usize,
    recovery: Option<Tsn>,
    /// Until this is acknowledged, a timeout is being recovered from.
    restart: Option<Tsn>,
    /// When the window was last reduced.
    reduced: Option<Instant>,
    heard: Option<Heard>,
    least: Option<Least>,
    /// A chunk sent once has arrived after a later one.
    reordered: bool,
    /// Quarters of the least round trip to wait for late chunks.
    quarters: u32,
    /// Recoveries left before `quarters` returns to one.
    keep: u8,
    /// Until this is acknowledged, more duplicates do not add a quarter.
    duplicated: Option<Tsn>,
    srtt: Option<Duration>,
    variation: Duration,
    rto: Duration,
}

impl Path {
    fn new() -> Self {
        Self {
            size: PacketSize::Untried { lost: 0 },
            cwnd: INITIAL_CWND,
            threshold: MAX_WINDOW,
            partial: 0,
            recovery: None,
            restart: None,
            reduced: None,
            heard: None,
            least: None,
            reordered: false,
            quarters: 1,
            keep: 0,
            duplicated: None,
            srtt: None,
            variation: Duration::ZERO,
            rto: Duration::from_secs(1),
        }
    }

    /// A chunk sent only once has arrived, and with it the whole packet it
    /// left in. That shows the size, however late it is.
    fn carried(&mut self, packet: Packet, tsn: Tsn) {
        if matches!(packet, Packet::Base) {
            return;
        }
        let since = match self.size {
            PacketSize::Large { since, .. } if since.after(tsn) => since,
            _ => tsn,
        };
        self.size = PacketSize::Large { since, lost: 0 };
    }

    /// A chunk sent only once is lost. `last` is the newest TSN sent.
    ///
    /// Congestion and reordering lose packets of any size, so one loss says
    /// little about the size. A probe is sent again until MAX_PROBES in a row
    /// are lost. A size that has arrived stands until large packets are lost
    /// that many times in a row with none arriving (RFC 8899 section 4.3),
    /// and is then probed once more.
    fn refused(&mut self, packet: Packet, tsn: Tsn, last: Tsn) {
        match (packet, &mut self.size) {
            // The probe's two chunks are one loss.
            (Packet::Probe, &mut PacketSize::Pending { end, lost }) if end.offset(tsn) < 2 => {
                self.size = if lost + 1 == MAX_PROBES {
                    PacketSize::Base
                } else {
                    PacketSize::Untried { lost: lost + 1 }
                };
            }
            (Packet::Probe | Packet::Large, PacketSize::Large { since, lost })
                if tsn.after(*since) =>
            {
                *since = last;
                *lost += 1;
                if *lost == MAX_PROBES {
                    self.size = PacketSize::Untried {
                        lost: MAX_PROBES - 1,
                    };
                }
            }
            _ => {}
        }
    }

    fn sample(&mut self, sample: Duration) {
        let sample = sample.min(RTO_MAX);
        let srtt = if let Some(previous) = self.srtt {
            self.variation = (3 * self.variation + previous.abs_diff(sample)) / 4;
            (7 * previous + sample) / 8
        } else {
            self.variation = sample / 2;
            sample
        };
        self.srtt = Some(srtt);
        self.rto =
            (srtt + (4 * self.variation).max(Duration::from_millis(1))).clamp(RTO_MIN, RTO_MAX);
    }

    /// A chunk that was in flight has arrived.
    fn arrived(&mut self, news: &mut News, piece: &Piece, tsn: Tsn, highest: Tsn, now: Instant) {
        news.acked += piece.bytes.len();
        let rtt = now.saturating_duration_since(piece.sent);
        if piece.retries == 0 {
            news.rtt = Some(news.rtt.map_or(rtt, |least| least.min(rtt)));
            self.reordered |= !tsn.after(highest);
        } else if self.least().is_none_or(|least| rtt < least) {
            // The acknowledgement is of an earlier transmission.
            return;
        }
        if news
            .latest
            .as_ref()
            .is_none_or(|latest| !latest.left_after(piece.sent, tsn))
        {
            news.latest = Some(Heard {
                sent: piece.sent,
                tsn,
                rtt,
            });
        }
    }

    fn hear(&mut self, news: &mut News, now: Instant) {
        if let Some(rtt) = news.rtt {
            let least = self.least.get_or_insert(Least {
                began: now,
                now: rtt,
                before: rtt,
            });
            if now.saturating_duration_since(least.began) >= LEAST_WINDOW {
                least.before = least.now;
                least.now = rtt;
                least.began = now;
            }
            least.now = least.now.min(rtt);
        }
        if let Some(latest) = news.latest.take() {
            match &mut self.heard {
                Some(heard) if heard.left_after(latest.sent, latest.tsn) => heard.rtt = latest.rtt,
                heard => *heard = Some(latest),
            }
        }
    }

    fn least(&self) -> Option<Duration> {
        self.least.as_ref().map(|least| least.now.min(least.before))
    }

    /// How long past its round trip a chunk may still arrive (RFC 8985
    /// section 6.2, step 4), with `sacked` chunks acknowledged past a gap.
    fn allowance(&self, sacked: usize) -> Duration {
        let recovering = self.recovery.is_some() || self.restart.is_some();
        if !self.reordered && (recovering || sacked >= GAP_THRESHOLD) {
            return Duration::ZERO;
        }
        let least = self.least().unwrap_or_default();
        (least * self.quarters / 4).min(self.srtt.unwrap_or(least))
    }

    /// Follow one SACK's cumulative acknowledgement and duplicate reports.
    /// `next` is the TSN the next new chunk will carry.
    fn acknowledged(&mut self, cumulative: Tsn, duplicates: bool, next: Tsn) {
        let passed = |end: &mut Option<Tsn>| end.take_if(|end| !end.after(cumulative)).is_some();
        let recovered = passed(&mut self.recovery) | passed(&mut self.restart);
        passed(&mut self.duplicated);
        if duplicates && self.duplicated.is_none() {
            // A retransmission was not needed. Wait longer from now on.
            self.duplicated = Some(next.prev());
            self.quarters = (self.quarters + 1).min(u32::from(u8::MAX));
            self.keep = 16;
        } else if recovered {
            self.keep = self.keep.saturating_sub(1);
            if self.keep == 0 {
                self.quarters = 1;
            }
        }
    }

    /// Grow for one SACK. `advanced` means it moved the cumulative
    /// acknowledgement. `full` means the window it acknowledges had filled
    /// cwnd. All sizes here count payload, as cwnd does.
    fn delivered(&mut self, acked: usize, advanced: bool, full: bool) {
        if self.cwnd <= self.threshold {
            // RFC 9260 section 7.2.1: slow start grows only while the window
            // is fully utilized and the sender is not in Fast Recovery.
            if advanced && full && self.recovery.is_none() {
                self.cwnd = (self.cwnd + acked.min(MTU)).min(MAX_WINDOW);
            }
            return;
        }
        // RFC 9260 section 7.2.2: count all newly acknowledged bytes, by the
        // cumulative acknowledgement or a gap block. A window of them earns
        // one packet if the sender had a full window outstanding.
        self.partial += acked;
        if self.partial < self.cwnd {
            return;
        }
        if full {
            self.partial -= self.cwnd;
            self.cwnd = (self.cwnd + MTU).min(MAX_WINDOW);
        } else {
            self.partial = self.cwnd;
        }
    }

    fn lost(&mut self, end: Tsn, loss: Loss, now: Instant) {
        // RFC 5681 section 4.3: one reduction for each flight, and one more
        // for the loss of what was sent again after it.
        let (timeout, answered) = match loss {
            Loss::Chunk => (false, self.recovery.is_some()),
            Loss::Retry(sent) => (false, self.reduced.is_some_and(|at| sent < at)),
            Loss::Timeout => (true, false),
        };
        if answered {
            return;
        }
        self.threshold = (self.cwnd / 2).max(4 * MTU);
        self.cwnd = if timeout { MTU } else { self.threshold };
        self.partial = 0;
        self.recovery = (!timeout).then_some(end);
        self.restart = timeout.then_some(end);
        self.reduced = Some(now);
    }
}

// Each set bit marks a gap-acknowledged TSN, relative to the latest
// cumulative acknowledgement. Only the first `end` bits are live.
struct Gaps {
    bits: [u64; MAX_PIECES / 64],
    end: usize,
}

impl Gaps {
    fn contains(&self, i: usize) -> bool {
        i < self.end && self.bits[i / 64] & (1 << (i % 64)) != 0
    }

    // Align the previous report after the cumulative TSN has advanced.
    fn word(&self, start: usize) -> u64 {
        if start >= self.end {
            return 0;
        }
        let i = start / 64;
        let shift = start % 64;
        let mut bits = self.bits[i] >> shift;
        if shift != 0 && (i + 1) * 64 < self.end {
            bits |= self.bits[i + 1] << (64 - shift);
        }
        bits
    }

    // Intersect [start, end) with the word starting at base. The caller
    // guarantees at least one bit overlaps, so both shifts are below 64.
    fn mask(base: usize, start: usize, end: usize) -> u64 {
        (u64::MAX << start.saturating_sub(base)) & (u64::MAX >> (base + 64).saturating_sub(end))
    }

    fn take_word(base: usize, ranges: &mut &[[u8; 4]]) -> u64 {
        let mut bits = 0;
        while let Some((gap, rest)) = ranges.split_first() {
            // Convert the wire's 1-based, inclusive offsets to a Rust range.
            let first = usize::from(u16_at(gap, 0)) - 1;
            if first >= base + 64 {
                break;
            }
            let end = usize::from(u16_at(gap, 2));
            bits |= Self::mask(base, first, end);
            if end > base + 64 {
                break;
            }
            *ranges = rest;
        }
        bits
    }
}

pub(super) struct Sender {
    pub retransmissions: u64,
    pub first: Tsn,
    pub last: Tsn,
    pub sid: u16,
    pub window: usize,
    pub deadline: Option<Instant>,
    pub grant: usize,
    next_ssn: u16,
    max_message: usize,
    pending: VecDeque<Message>,
    unsent: usize,
    pieces: VecDeque<Piece>,
    // Outstanding prefix sent before the most recent ICE path change.
    old_path: usize,
    cumulative: Tsn,
    gaps: Gaps,
    // How many are marked in `gaps`.
    sacked: usize,
    // The highest TSN the peer has reported.
    highest: Tsn,
    queued: VecDeque<Tsn>,
    // Chunks sent once were sent in TSN order. All before this one have
    // arrived or were found lost, so each is looked at once.
    undecided: Tsn,
    // Retransmissions in the order they left, each until it is found to have
    // arrived or to be lost again.
    resent: VecDeque<Tsn>,
    // Something was heard, or a wait ended, since losses were last judged.
    unjudged: bool,
    // When the first chunk that is late now will be lost.
    reorder: Option<Instant>,
    tail: Tail,
    // When new data last left or was last acknowledged in order.
    quiet: Option<Instant>,
    // A round trip was measured since the last loss probe.
    measured: bool,
    // Timeouts in a row. RFC 9260 section 8.1 ends the association on "the
    // total number of consecutive retransmissions to its peer", and "The
    // counter used for endpoint failure detection MUST be reset each time a
    // DATA chunk sent to that peer endpoint is acknowledged (by the reception
    // of a SACK chunk)." So one chunk sent again many times while others
    // arrive is no failure of the peer.
    expired: u8,
    held: usize,
    acked_prefix: usize,
    flight: usize,
    // The last TSN out when the window last filled, if the latest run of
    // sends ended that way. SACKs taken together before the next run all
    // acknowledge that full window, though each leaves less of it
    // outstanding for the one after.
    filled: Option<Tsn>,
    pacer: Pacer,
    // When the packet that the pacer keeps back may leave.
    paced: Option<Instant>,
    // The first retransmission of a recovery does not wait for the pacer
    // (RFC 9260 section 7.2.4, RFC 9002 section 7.3.2).
    prompt: bool,
    probe: bool,
    // Window probe timeouts in a row with no SACK from the peer.
    unanswered: u8,
    path: Path,
}

impl Sender {
    #[cfg(test)]
    pub fn storage(&self) -> (usize, usize) {
        let payload = self.acked_prefix
            + self.pending.iter().map(|m| m.bytes.len()).sum::<usize>()
            + self.pieces.iter().map(|p| p.bytes.len()).sum::<usize>();
        assert_eq!(payload, self.held);
        (
            payload,
            self.pending.capacity() * size_of::<Message>()
                + self.pieces.capacity() * size_of::<Piece>()
                + self.queued.capacity() * size_of::<Tsn>()
                + self.resent.capacity() * size_of::<Tsn>()
                + size_of::<Gaps>(),
        )
    }

    pub fn new(first: Tsn, max_message: usize) -> Self {
        Self {
            retransmissions: 0,
            first,
            last: first.prev(),
            sid: 0,
            window: 0,
            deadline: None,
            grant: MIN_GRANT,
            next_ssn: 0,
            max_message: if max_message == 0 {
                16384
            } else {
                max_message.min(16384)
            },
            pending: VecDeque::new(),
            unsent: 0,
            pieces: VecDeque::new(),
            old_path: 0,
            cumulative: first.prev(),
            gaps: Gaps {
                bits: [0; MAX_PIECES / 64],
                end: 0,
            },
            sacked: 0,
            highest: first.prev(),
            queued: VecDeque::new(),
            undecided: first,
            resent: VecDeque::new(),
            unjudged: false,
            reorder: None,
            tail: Tail::Idle,
            quiet: None,
            measured: true,
            expired: 0,
            held: 0,
            acked_prefix: 0,
            flight: 0,
            filled: None,
            pacer: Pacer::default(),
            paced: None,
            prompt: false,
            probe: false,
            unanswered: 0,
            path: Path::new(),
        }
    }

    /// Tests of the window alone let it leave at one instant.
    #[cfg(test)]
    pub fn unpaced(&mut self) {
        self.pacer.off = true;
    }

    #[cfg(test)]
    pub fn paced(&mut self) {
        self.pacer.off = false;
    }

    pub fn new_path(&mut self) {
        self.path = Path::new();
        self.old_path = self.pieces.len();
        self.filled = None;
        self.pacer.reset();
        self.paced = None;
        self.reorder = None;
        self.tail = Tail::Idle;
        self.measured = true;
    }

    /// Until a non-retransmitted chunk is measured, sample one short burst.
    pub fn round_trip(&self) -> Duration {
        self.path.srtt.unwrap_or(Duration::from_millis(100))
    }

    pub fn grant(&mut self, bytes: usize) -> usize {
        let target = bytes.clamp(MIN_GRANT, MAX_WINDOW).max(self.held);
        if target < self.grant {
            fn trim<T>(items: &mut VecDeque<T>, target: usize) -> usize {
                let slots = items.len().next_power_of_two();
                if items.capacity() * BYTES_PER_SLOT > target && slots < items.capacity() {
                    items.shrink_to(slots);
                }
                items.capacity() * BYTES_PER_SLOT
            }
            self.grant = target
                .max(trim(&mut self.pending, target))
                .max(trim(&mut self.pieces, target))
                .max(trim(&mut self.queued, target))
                .max(trim(&mut self.resent, target));
        } else {
            self.grant = target;
        }
        self.grant
    }

    // At most one slot in each queue per 256 payload bytes of grant.
    // Use powers of two to include spare capacity after deque growth.
    fn slots(&self) -> usize {
        1 << (self.grant / BYTES_PER_SLOT).ilog2()
    }

    pub fn empty(&self) -> bool {
        self.pieces.is_empty() && self.pending.is_empty()
    }

    pub fn full(&self) -> bool {
        self.held >= self.grant || self.pending.len() >= self.slots()
    }

    pub fn write_room(&self) -> usize {
        (self.grant - self.held)
            .min(MAX_PENDING - self.unsent)
            .min(self.slots().saturating_sub(self.pending.len()) * self.max_message)
    }

    pub fn write(&mut self, mut bytes: Bytes) -> Option<Bytes> {
        let mut room = self.write_room();
        let mut split = false;
        while !bytes.is_empty() && room > 0 && self.pending.len() < self.slots() {
            let len = bytes.len().min(room).min(self.max_message);
            // The driver hands over one owned buffer. A partial acceptance
            // or multiple messages must not pin the rest of that allocation.
            split |= len < bytes.len();
            let chunk = bytes.split_to(len);
            self.enqueue(
                if split {
                    Bytes::copy_from_slice(&chunk)
                } else {
                    chunk
                },
                53,
            );
            room -= len;
        }
        (!bytes.is_empty()).then_some(bytes)
    }

    pub fn write_empty_message(&mut self) -> bool {
        if self.full() || self.unsent >= MAX_PENDING {
            return false;
        }
        self.enqueue(Bytes::from_static(&[0]), super::channel::EMPTY_BINARY);
        true
    }

    pub fn channel(&mut self, bytes: &'static [u8]) {
        self.enqueue(Bytes::from_static(bytes), 50);
    }

    fn enqueue(&mut self, bytes: Bytes, ppid: u32) {
        self.held += bytes.len();
        self.unsent += bytes.len();
        self.pending.push_back(Message {
            bytes,
            ppid,
            begun: false,
        });
    }

    pub fn transmit(
        &mut self,
        out: &mut [u8],
        header: Header,
        now: Instant,
        limit: usize,
        queue: DatagramQueue,
    ) -> Option<usize> {
        if std::mem::take(&mut self.unjudged) {
            self.judge(now);
        }
        self.paced = None;
        // Until a round trip is measured, the initial window is the limit.
        let rate = self.path.srtt.map(|srtt| Rate::new(self.path.cwnd, srtt));
        if matches!(self.tail, Tail::Due) {
            let before = self.flight;
            if let Some(n) = self.probe_tail(&mut out[12..MTU.min(limit)], now, queue) {
                self.pacer.sent(self.flight - before);
                header.finish_packet(&mut out[..12 + n]);
                return Some(12 + n);
            }
            self.tail = Tail::Idle;
        }
        let wait = rate.and_then(|rate| self.pacer.wait(now, rate));
        while let Some(tsn) = self.queued.pop_front() {
            let index = tsn.offset(self.cumulative.next());
            let Some(piece) = self.pieces.get_mut(index) else {
                continue;
            };
            piece.resend = false;
            if self.gaps.contains(index) {
                continue;
            }
            if wait.is_some() && !self.prompt {
                piece.resend = true;
                self.queued.push_front(tsn);
                self.paced = wait;
                self.stopped(self.would_fill(queue));
                return None;
            }
            if !piece.in_flight {
                if self.flight != 0 && self.flight + piece.bytes.len() > self.path.cwnd {
                    piece.resend = true;
                    self.queued.push_front(tsn);
                    self.stopped(true);
                    return None;
                }
                piece.in_flight = true;
                self.flight += piece.bytes.len();
            }
            self.prompt = false;
            self.pacer.sent(self.pieces[index].bytes.len());
            self.resend(index, now);
            if index == 0 {
                self.deadline = Some(now + self.path.rto);
            }
            // Retries always fit the original path.
            let n = 12 + self.pieces[index].encode(&mut out[12..], tsn);
            header.finish_packet(&mut out[..n]);
            return Some(n);
        }

        self.prompt = false;
        if wait.is_some() && self.next_len(queue, PAYLOAD) != 0 {
            self.paced = wait;
            self.stopped(self.would_fill(queue));
            return None;
        }
        let bulk = self.unsent >= 4 * MTU;
        let before = self.flight;
        let Some(n) = self.fresh(&mut out[12..MTU.min(limit)], now, queue) else {
            self.stopped(self.flight >= self.path.cwnd);
            return None;
        };
        let mut n = 12 + n;
        // Probe using two independently recoverable DATA chunks. Either one
        // acknowledged from this packet proves that all of it arrived. A
        // narrow path can always take each retransmission on its own.
        let probing = match self.path.size {
            PacketSize::Untried { lost } if bulk && n == MTU => Some(lost),
            _ => None,
        };
        if limit >= PROBE_MTU
            && (probing.is_some() || matches!(self.path.size, PacketSize::Large { .. }))
        {
            n += self.fresh(&mut out[n..PROBE_MTU], now, queue).unwrap_or(0);
            let packet = match probing {
                Some(lost) if n == PROBE_MTU => {
                    let end = self.last;
                    self.path.size = PacketSize::Pending { end, lost };
                    Some(Packet::Probe)
                }
                None if n > MTU => Some(Packet::Large),
                _ => None,
            };
            if let Some(packet) = packet {
                for piece in self.pieces.iter_mut().rev().take(2) {
                    piece.packet = packet;
                }
            }
        }
        self.pacer.sent(self.flight - before);
        header.finish_packet(&mut out[..n]);
        Some(n)
    }

    fn resend(&mut self, index: usize, now: Instant) {
        let tsn = self.cumulative.plus(index + 1);
        let piece = &mut self.pieces[index];
        if piece.retries != 0 && matches!(self.tail, Tail::Due) || self.resent.len() >= self.slots()
        {
            // Drop what needs no further decision, and this chunk itself.
            let (pieces, first) = (&self.pieces, self.cumulative.next());
            self.resent.retain(|&old| {
                old != tsn
                    && pieces
                        .get(old.offset(first))
                        .is_some_and(|piece| piece.in_flight && !piece.resend)
            });
        }
        let piece = &mut self.pieces[index];
        piece.retries = piece.retries.saturating_add(1);
        piece.sent = now;
        self.retransmissions = self.retransmissions.saturating_add(1);
        self.resent.push_back(tsn);
    }

    /// When a loss probe is due (RFC 8985 section 7.2). A flight whose end is
    /// lost brings no SACK that shows it, so the probe asks for one.
    fn tail_at(&self) -> Option<Instant> {
        if !matches!(self.tail, Tail::Idle)
            || !self.measured
            || self.probe
            || self.sacked != 0
            || self.old_path != 0
            || !self.queued.is_empty()
            || self.path.recovery.is_some()
            || self.path.restart.is_some()
        {
            return None;
        }
        let (first, last) = (self.pieces.front()?, self.pieces.back()?);
        // Two chunks can share a packet, and the peer may wait for another.
        let one = self.pieces.len() == 1 || self.pieces.len() == 2 && first.sent == last.sent;
        let wait = match self.path.srtt {
            Some(srtt) if one => 2 * srtt + PEER_ACK_DELAY,
            Some(srtt) => 2 * srtt + TIMER_SLACK,
            None => Duration::from_secs(1),
        };
        let at = self.quiet? + wait;
        Some(self.deadline.map_or(at, |end| at.min(end)))
    }

    /// One new chunk past the window if there is one, or else the last chunk
    /// again (RFC 8985 section 7.3).
    fn probe_tail(&mut self, out: &mut [u8], now: Instant, queue: DatagramQueue) -> Option<usize> {
        let index = self.pieces.len().checked_sub(1)?;
        let (n, resent) = if let Some(n) = self.fresh(out, now, queue) {
            (n, false)
        } else {
            self.resend(index, now);
            (self.pieces[index].encode(out, self.last), true)
        };
        self.tail = Tail::Sent {
            end: self.last,
            resent,
        };
        self.measured = false;
        self.deadline = Some(now + self.path.rto);
        Some(n)
    }

    /// The next time `timeout` has something to do.
    pub fn wake(&self) -> Option<Instant> {
        [self.deadline, self.reorder, self.tail_at(), self.paced]
            .into_iter()
            .flatten()
            .min()
    }

    fn stopped(&mut self, full: bool) {
        self.filled = full.then_some(self.last);
    }

    /// What one more chunk costs the receiver's queue besides its payload.
    /// Each can travel separately, with up to three padding bytes.
    fn framing(queue: DatagramQueue) -> usize {
        queue.overhead + DATA_HEADERS + 3
    }

    /// Whether the window would be full by now had the pacer not kept data
    /// back. RFC 9002 section 7.8: that delay is not a want of data.
    fn would_fill(&self, queue: DatagramQueue) -> bool {
        let cwnd = self.path.cwnd;
        let missing = cwnd.saturating_sub(self.flight);
        let pieces = self.pieces.len() + missing.div_ceil(PAYLOAD);
        missing <= self.unsent
            && cwnd <= self.window
            && pieces <= self.slots()
            && cwnd + pieces * Self::framing(queue) <= queue.capacity
    }

    /// The payload of the next new chunk, at most `most`, or zero if none
    /// may leave.
    fn next_len(&self, queue: DatagramQueue, most: usize) -> usize {
        // A loss probe may exceed the window by its one packet.
        let over = if matches!(self.tail, Tail::Due) {
            MTU
        } else {
            0
        };
        if self.pieces.len() >= self.slots() || self.flight >= self.path.cwnd + over {
            return 0;
        }
        let Some(msg) = self.pending.front() else {
            return 0;
        };
        let room = if self.probing() {
            1
        } else {
            self.window.saturating_sub(self.flight)
        };
        let len = msg.bytes.len().min(most).min(room);
        // rwnd and congestion control count payload. Bound a fresh burst
        // separately, without spending the receiver's credit on framing
        // or preventing a retransmission from filling a gap.
        if len == 0
            || self.flight + len + (self.pieces.len() + 1) * Self::framing(queue) > queue.capacity
        {
            return 0;
        }
        len
    }

    /// A lost window update cannot strand a sender with no outstanding TSN.
    fn probing(&self) -> bool {
        self.window == 0 && self.pieces.is_empty()
    }

    fn fresh(&mut self, out: &mut [u8], now: Instant, queue: DatagramQueue) -> Option<usize> {
        let len = self.next_len(queue, PAYLOAD.min(out.len() - 16));
        if len == 0 {
            return None;
        }
        self.probe = self.probing();
        let msg = self.pending.front_mut().expect("it has a length");
        let mut flags = if msg.begun { 0 } else { BEGIN };
        msg.begun = true;
        let bytes = msg.bytes.split_to(len);
        let ppid = msg.ppid;
        if msg.bytes.is_empty() {
            flags |= END;
            self.pending.pop_front();
        }
        let piece = Piece {
            bytes,
            sid: self.sid,
            ssn: self.next_ssn,
            flags,
            ppid,
            sent: now,
            retries: 0,
            in_flight: true,
            resend: false,
            packet: Packet::Base,
        };
        if flags & END != 0 {
            self.next_ssn = self.next_ssn.wrapping_add(1);
        }
        self.unsent -= len;
        self.flight += len;
        self.last = self.last.next();
        self.quiet = Some(now);
        let n = piece.encode(out, self.last);
        if self.pieces.is_empty() {
            self.deadline = Some(now + self.path.rto);
        }
        self.pieces.push_back(piece);
        Some(n)
    }

    pub fn sack(&mut self, ack: Sack<'_>, now: Instant) -> Result<(), super::Reason> {
        let count = ack.cumulative.offset(self.cumulative);
        if ack.cumulative.after(self.last) {
            return Err(super::Reason::Protocol);
        }
        if count > self.pieces.len() {
            return Ok(());
        }
        let high = ack
            .gaps
            .last_chunk::<4>()
            .map_or(0, |b| usize::from(u16_at(b, 2)));
        if high > self.pieces.len() - count {
            return Ok(());
        }
        // A peer that answers keeps a closed window without spending the
        // loss budget (RFC 9260 section 6.1, rule A).
        self.unanswered = 0;
        self.window = ack.window.min(MAX_WINDOW);
        let full = self.filled.is_some_and(|last| last.after(self.cumulative));
        self.unjudged = true;
        self.path
            .acknowledged(ack.cumulative, !ack.duplicates.is_empty(), self.last.next());
        self.probed(ack, count == 0, now);
        let mut news = News::default();
        if count == 0 {
            // Probes can repeat indefinitely while the receiver advertises no
            // room. They are not evidence of path failure. On reopening, send
            // the unconfirmed byte before filling the rest of the window.
            if self.probe
                && self.window > 0
                && let Some(piece) = self.pieces.front_mut()
            {
                self.probe = false;
                self.expired = 0;
                if !piece.resend {
                    piece.resend = true;
                    self.queued.push_front(self.cumulative.next());
                }
            }
            let covered = high.max(self.gaps.end);
            if covered != 0 {
                self.selective(ack.gaps, 0, high, covered, &mut news, now);
                self.path.hear(&mut news, now);
                self.path.delivered(news.acked, false, full);
            }
            return Ok(());
        }
        let mut sample = None;
        for i in 0..count {
            let piece = self
                .pieces
                .pop_front()
                .expect("bounded by outstanding TSNs");
            if self.sacked != 0 && self.gaps.contains(i) {
                self.sacked -= 1;
            }
            // Every fragment references the original message allocation.
            // A cumulative ACK releases it only after its final fragment.
            self.acked_prefix += piece.bytes.len();
            if piece.flags & END != 0 {
                self.held -= std::mem::take(&mut self.acked_prefix);
            }
            if piece.in_flight {
                self.flight -= piece.bytes.len();
            }
            if self.old_path > 0 {
                self.old_path -= 1;
                continue;
            }
            let tsn = self.cumulative.plus(i + 1);
            if piece.retries == 0 {
                self.path.carried(piece.packet, tsn);
            }
            if piece.in_flight {
                self.path.arrived(&mut news, &piece, tsn, self.highest, now);
                if piece.retries == 0 && sample.is_none() {
                    sample = Some(now.saturating_duration_since(piece.sent));
                }
            }
        }
        self.cumulative = ack.cumulative;
        self.probe = false;
        self.expired = 0;
        self.quiet = Some(now);
        if self.cumulative.after(self.highest) {
            self.highest = self.cumulative;
        }
        if let Some(rtt) = sample {
            self.path.sample(rtt);
            self.measured = true;
        }
        self.deadline = (!self.pieces.is_empty()).then_some(now + self.path.rto);
        let covered = high.max(self.gaps.end.saturating_sub(count));
        if covered != 0 {
            self.selective(ack.gaps, count, high, covered, &mut news, now);
        } else {
            self.gaps.end = 0;
        }
        self.path.hear(&mut news, now);
        self.path.delivered(news.acked, true, full);
        if self.pieces.is_empty() {
            // RFC 9260 section 7.2.2: all sent data is acknowledged.
            self.path.partial = 0;
        }
        Ok(())
    }

    /// What a SACK says about a loss probe (RFC 8985 section 7.4.2).
    fn probed(&mut self, ack: Sack<'_>, repeated: bool, now: Instant) {
        let Tail::Sent { end, resent } = self.tail else {
            return;
        };
        if end.after(ack.cumulative) {
            return;
        }
        let twice = ack
            .duplicates
            .as_chunks::<4>()
            .0
            .iter()
            .any(|tsn| Tsn(u32::from_be_bytes(*tsn)) == end);
        if resent && !twice {
            if ack.cumulative.after(end) {
                // Only one of the two arrived: the probe repaired a loss.
                self.path.lost(self.last, Loss::Chunk, now);
            } else if !repeated || !ack.gaps.is_empty() {
                return;
            }
        }
        self.tail = Tail::Idle;
    }

    // Gap blocks are ordered, disjoint and bounded by outstanding TSNs.
    // Build the bitmap one word at a time. Only changed bits need a
    // descriptor visit.
    fn selective(
        &mut self,
        ranges: &[u8],
        count: usize,
        high: usize,
        covered: usize,
        news: &mut News,
        now: Instant,
    ) {
        let mut ranges = ranges.as_chunks::<4>().0;
        for w in 0..covered.div_ceil(64) {
            let base = w * 64;
            let bits = Gaps::take_word(base, &mut ranges);
            // Left-to-right replacement reads only current and later words.
            let mut changed = self.gaps.word(base + count) ^ bits;
            self.gaps.bits[w] = bits;
            while changed != 0 {
                let bit = changed.trailing_zeros() as usize;
                changed &= changed - 1;
                let i = base + bit;
                let tsn = self.cumulative.plus(i + 1);
                let piece = &mut self.pieces[i];
                if bits & (1 << bit) != 0 {
                    self.sacked += 1;
                    self.expired = 0;
                    if i >= self.old_path && piece.retries == 0 {
                        self.path.carried(piece.packet, tsn);
                    }
                    if piece.in_flight {
                        self.flight -= piece.bytes.len();
                        piece.in_flight = false;
                        if i >= self.old_path {
                            self.path.arrived(news, piece, tsn, self.highest, now);
                        }
                    }
                } else {
                    // Reneged, including a block omitted from the tail.
                    self.sacked -= 1;
                    piece.in_flight = true;
                    self.flight += piece.bytes.len();
                    if self.undecided.after(tsn) {
                        self.undecided = tsn;
                    }
                }
            }
        }
        self.gaps.end = high;
        let highest = self.cumulative.plus(high);
        if highest.after(self.highest) {
            self.highest = highest;
        }
    }

    /// Find what is lost (RFC 8985 section 6.2, step 5): a chunk that left
    /// before one that has arrived, once its own round trip and the allowance
    /// for reordering have passed. Until this path reorders, the allowance is
    /// zero as soon as three chunks past a gap have arrived, as RFC 9260
    /// section 7.2.4 has it for three reports.
    ///
    /// SACKs only record. This runs just before the next packet leaves, when
    /// every SACK taken since the last one has been heard, so a gap that a
    /// later SACK of the same batch fills is not a loss.
    fn judge(&mut self, now: Instant) {
        self.reorder = None;
        let Some(newest) = self.path.heard else {
            return;
        };
        let wait = newest.rtt + self.path.allowance(self.sacked);
        let first = self.cumulative.next();
        let mut index = if self.undecided.after(first) {
            self.undecided.offset(first)
        } else {
            0
        };
        while let Some(piece) = self.pieces.get_mut(index) {
            let tsn = first.plus(index);
            if piece.in_flight && !piece.resend && piece.retries == 0 {
                if !newest.left_after(piece.sent, tsn) {
                    break;
                }
                if piece.sent + wait > now {
                    self.reorder = Some(piece.sent + wait);
                    break;
                }
                piece.resend = true;
                self.queued.push_back(tsn);
                self.tail = Tail::Idle;
                self.prompt |= self.path.recovery.is_none();
                self.path.refused(piece.packet, tsn, self.last);
                // A probe can be lost to its size alone (RFC 8899 section 3).
                if !matches!(piece.packet, Packet::Probe) {
                    self.path.lost(self.last, Loss::Chunk, now);
                }
            }
            index += 1;
        }
        self.undecided = first.plus(index);
        while let Some(&tsn) = self.resent.front() {
            if let Some(piece) = self.pieces.get_mut(tsn.offset(first))
                && piece.in_flight
                && !piece.resend
            {
                if !newest.left_after(piece.sent, tsn) {
                    break;
                }
                let at = piece.sent + wait;
                if at > now {
                    self.reorder = Some(self.reorder.map_or(at, |first| first.min(at)));
                    break;
                }
                let loss = Loss::Retry(piece.sent);
                piece.resend = true;
                self.queued.push_back(tsn);
                self.tail = Tail::Idle;
                self.path.lost(self.last, loss, now);
            }
            self.resent.pop_front();
        }
    }

    pub fn timeout(&mut self, now: Instant) -> Result<(), super::Reason> {
        if self.reorder.take_if(|at| *at <= now).is_some() {
            self.unjudged = true;
        }
        if self.tail_at().is_some_and(|at| at <= now) {
            self.tail = Tail::Due;
            return Ok(());
        }
        if self.deadline.is_none_or(|deadline| now < deadline) {
            return Ok(());
        }
        if self.pieces.is_empty() {
            return Ok(());
        }
        if self.probe {
            // A probe the peer answered with a SACK does not count. One it
            // did not answer counts as any retransmission does.
            if self.unanswered >= 5 {
                return Err(super::Reason::Retransmissions);
            }
            self.unanswered += 1;
        } else {
            if self.expired >= 5 {
                return Err(super::Reason::Retransmissions);
            }
            self.expired += 1;
            self.path.lost(self.last, Loss::Timeout, now);
        }
        // T3 declares the outstanding flight lost. Rebuild in TSN order,
        // charging each retransmission only when it actually leaves.
        self.queued.clear();
        self.prompt = false;
        self.resent.clear();
        self.undecided = self.last.next();
        self.reorder = None;
        self.tail = Tail::Idle;
        self.flight = 0;
        self.stopped(false);
        for (index, chunk) in self.pieces.iter_mut().enumerate() {
            chunk.in_flight = false;
            chunk.resend = !self.gaps.contains(index);
            let tsn = self.cumulative.plus(index + 1);
            if chunk.resend {
                self.queued.push_back(tsn);
                if chunk.retries == 0 {
                    self.path.refused(chunk.packet, tsn, self.last);
                }
            }
        }
        self.path.rto = (self.path.rto * 2).min(RTO_MAX);
        self.deadline = Some(now + self.path.rto);
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::WEBRTC_QUEUE;

    /// T3 without the loss probe before it.
    fn expire(tx: &mut Sender) {
        tx.measured = false;
        tx.timeout(tx.deadline.unwrap()).unwrap();
        assert!(tx.path.restart.is_some());
    }

    #[test]
    fn a_lost_probe_costs_no_window() {
        let mut now = Instant::now();
        let mut tx = Sender::new(Tsn(u32::MAX - 1), 0);
        tx.unpaced();
        tx.window = MAX_WINDOW;
        assert!(tx.write(Bytes::from(vec![1; 32 * 1024])).is_none());
        let header = Header {
            source: 5000,
            destination: 5000,
            tag: 1,
            zero: false,
        };
        let mut out = [0; PROBE_MTU];
        let mut send = |tx: &mut Sender, now| {
            let n = tx.transmit(&mut out, header, now, PROBE_MTU, WEBRTC_QUEUE)?;
            Some((n, Tsn(u32_at(&out, 16))))
        };
        let probe = tx.first;
        assert_eq!(send(&mut tx, now), Some((PROBE_MTU, probe)));
        while send(&mut tx, now).is_some() {}
        now += Duration::from_millis(20);
        let report = |tx: &mut Sender, from: u16, end: u16| {
            let mut gaps = [0; 4];
            put16(&mut gaps, 0, from);
            put16(&mut gaps, 2, end);
            tx.sack(
                Sack {
                    cumulative: tx.cumulative,
                    window: MAX_WINDOW,
                    gaps: &gaps,
                    duplicates: &[],
                },
                now,
            )
            .unwrap();
        };
        // Only the probe's two chunks are missing, and both are sent again.
        for end in 3..=5 {
            report(&mut tx, 3, end);
        }
        for tsn in [probe, probe.next()] {
            assert_eq!(send(&mut tx, now).unwrap().1, tsn);
        }
        assert!(matches!(tx.path.size, PacketSize::Untried { lost: 1 }));
        assert!(tx.path.recovery.is_none());
        assert!(tx.path.cwnd >= INITIAL_CWND);
        assert_eq!(tx.path.threshold, MAX_WINDOW);
    }

    // One chunk of the probe arrives and proves the size, the other is lost.
    #[test]
    fn a_probe_chunk_lost_after_the_size_is_proven_counts_and_costs_no_window() {
        let mut now = Instant::now();
        let mut tx = Sender::new(Tsn(u32::MAX - 1), 0);
        tx.window = MAX_WINDOW;
        assert!(tx.write(Bytes::from(vec![1; 32 * 1024])).is_none());
        let header = Header {
            source: 5000,
            destination: 5000,
            tag: 1,
            zero: false,
        };
        let mut out = [0; PROBE_MTU];
        let probe = tx.first;
        // The probe, then packets of the base size.
        let sent = tx.transmit(&mut out, header, now, PROBE_MTU, WEBRTC_QUEUE);
        assert_eq!(sent, Some(PROBE_MTU));
        for _ in 0..4 {
            let sent = tx.transmit(&mut out, header, now, MTU, WEBRTC_QUEUE);
            assert_eq!(sent, Some(MTU));
        }
        now += Duration::from_millis(20);
        for end in 2..=4 {
            let mut gaps = [0; 4];
            put16(&mut gaps, 0, 2);
            put16(&mut gaps, 2, end);
            let ack = Sack {
                cumulative: probe,
                window: MAX_WINDOW,
                gaps: &gaps,
                duplicates: &[],
            };
            tx.sack(ack, now).unwrap();
        }
        let sent = tx.transmit(&mut out, header, now, MTU, WEBRTC_QUEUE);
        assert!(sent.is_some());
        assert_eq!(Tsn(u32_at(&out, 16)), probe.next());
        assert!(matches!(tx.path.size, PacketSize::Large { lost: 1, .. }));
        assert!(tx.path.recovery.is_none());
        assert!(tx.path.cwnd >= INITIAL_CWND);
        assert_eq!(tx.path.threshold, MAX_WINDOW);
    }

    #[test]
    fn a_swap_is_reordering_and_three_chunks_past_a_gap_are_a_loss() {
        let mut now = Instant::now();
        let mut tx = Sender::new(Tsn(u32::MAX), 0);
        tx.window = MAX_WINDOW;
        let mut out = [0; MTU];
        for _ in 0..6 {
            assert!(tx.write(Bytes::from_static(b"x")).is_none());
            tx.fresh(&mut out, now, WEBRTC_QUEUE).unwrap();
        }
        now += Duration::from_millis(20);
        let report = |tx: &mut Sender, advance, gaps: &[u8]| {
            tx.sack(
                Sack {
                    cumulative: tx.cumulative.plus(advance),
                    window: MAX_WINDOW,
                    gaps,
                    duplicates: &[],
                },
                now,
            )
            .unwrap();
            tx.judge(now);
        };

        // A repeated report adds nothing.
        for end in [2, 2, 3] {
            report(&mut tx, 0, &[0, 2, 0, end]);
            assert!(tx.queued.is_empty());
        }
        assert_eq!((tx.flight, tx.sacked), (4, 2));
        report(&mut tx, 0, &[0, 2, 0, 4]);
        assert_eq!((tx.flight, tx.sacked), (3, 3));
        assert_eq!(tx.queued, [tx.first]);
        assert!(!tx.path.reordered);
        // It was only late.
        report(&mut tx, 4, &[]);
        assert_eq!((tx.flight, tx.sacked, tx.gaps.end), (2, 0, 0));
        assert!(tx.path.reordered);
    }

    #[test]
    fn a_withdrawn_gap_restores_flight() {
        let now = Instant::now();
        let mut tx = Sender::new(Tsn(7), 0);
        tx.window = MAX_WINDOW;
        let mut out = [0; MTU];
        for bytes in [b"a".as_slice(), b"bc"] {
            assert!(tx.write(Bytes::from_static(bytes)).is_none());
            tx.fresh(&mut out, now, WEBRTC_QUEUE).unwrap();
        }
        let mut ack = Sack {
            cumulative: tx.cumulative,
            window: MAX_WINDOW,
            gaps: &[],
            duplicates: &[],
        };
        for (gaps, flight, sacked) in [
            (&[0, 2, 0, 2][..], 1, 1),
            (&[], 3, 0),
            (&[0, 2, 0, 2], 1, 1),
        ] {
            ack.gaps = gaps;
            tx.sack(ack, now).unwrap();
            assert_eq!((tx.flight, tx.sacked), (flight, sacked));
            assert_eq!(tx.pieces[1].in_flight, sacked == 0);
        }
    }

    #[test]
    fn a_hole_is_queued_once_and_again_only_when_withdrawn() {
        let mut now = Instant::now();
        let mut tx = Sender::new(Tsn(u32::MAX - 64), 0);
        tx.window = MAX_WINDOW;
        let mut out = [0; MTU];
        for _ in 0..256 {
            assert!(tx.write(Bytes::from_static(b"x")).is_none());
            tx.fresh(&mut out, now, WEBRTC_QUEUE).unwrap();
        }
        now += Duration::from_millis(20);
        let header = Header {
            source: 5000,
            destination: 5000,
            tag: 1,
            zero: false,
        };
        let report = |tx: &mut Sender, first, end| {
            let mut gaps = [0; 4];
            put16(&mut gaps, 0, first);
            put16(&mut gaps, 2, end);
            tx.sack(
                Sack {
                    cumulative: tx.cumulative,
                    window: MAX_WINDOW,
                    gaps: &gaps,
                    duplicates: &[],
                },
                now,
            )
            .unwrap();
        };
        for end in 129..=256 {
            report(&mut tx, 129, end);
            if end == 131 {
                for _ in 0..64 {
                    tx.transmit(&mut out, header, now, MTU, WEBRTC_QUEUE)
                        .unwrap();
                }
            }
        }
        tx.judge(now);
        assert_eq!(tx.queued.len(), 64);
        assert_eq!(tx.retransmissions, 64);
        assert_eq!(tx.undecided, tx.last.next());

        // Skip the remaining queued retries when gap-acked, then withdraw
        // the report. Only the skipped retries are eligible again.
        report(&mut tx, 65, 255);
        assert!(
            tx.transmit(&mut out, header, now, MTU, WEBRTC_QUEUE)
                .is_none()
        );
        report(&mut tx, 129, 256);
        now += Duration::from_millis(20);
        tx.judge(now);
        assert_eq!(tx.queued.len(), 64);
        assert_eq!(tx.queued.front(), Some(&tx.first.plus(64)));
    }

    #[test]
    fn gap_reports_match_scalar_sender_across_tsn_wrap() {
        let now = Instant::now();
        let mut tx = Sender::new(Tsn(u32::MAX - 96), 0);
        tx.grant(MAX_WINDOW);
        tx.path.cwnd = MAX_WINDOW;
        tx.window = MAX_WINDOW;
        let mut out = [0; MTU];
        for _ in 0..MAX_PIECES {
            assert!(tx.write(Bytes::from_static(b"x")).is_none());
            tx.fresh(&mut out, now, WEBRTC_QUEUE).unwrap();
        }

        // Scalar reference: retain a flag per TSN. Mix repeats, withdrawals
        // and advances on either side of word boundaries.
        let mut seed = 0xa594_ee11u32;
        let mut previous = vec![false; MAX_PIECES];
        for step in 0..96 {
            let count = [0, 0, 1, 63, 64, 65, 0, 0][step % 8];
            previous.drain(..count);
            let cumulative = tx.cumulative.plus(count);
            let mut present = vec![false; previous.len()];
            let mut ranges = Vec::new();
            let mut first = 1;
            while first < present.len() && step % 8 != 6 {
                seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                let end = (first + 1 + (seed as usize % 180)).min(present.len());
                present[first..end].fill(true);
                ranges.extend_from_slice(&((first + 1) as u16).to_be_bytes());
                ranges.extend_from_slice(&(end as u16).to_be_bytes());
                first = end + 1 + (seed >> 28) as usize;
            }
            let ack = Sack {
                cumulative,
                window: MAX_WINDOW,
                gaps: &ranges,
                duplicates: &[],
            };
            for _ in 0..2 {
                tx.sack(ack, now).unwrap();
                assert_eq!(tx.flight, present.iter().filter(|&&p| !p).count());
                assert_eq!(tx.sacked, present.iter().filter(|&&p| p).count());
                for (i, piece) in tx.pieces.iter().enumerate() {
                    assert_eq!(tx.gaps.contains(i), present[i]);
                    assert_eq!(piece.in_flight, !present[i]);
                }
            }
            previous = present;
        }
        expire(&mut tx);
        for (i, piece) in tx.pieces.iter().enumerate() {
            assert_eq!(piece.resend, !previous[i]);
        }
    }

    #[test]
    fn bulk_flight_accounts_for_the_supplied_transport_overhead() {
        let now = Instant::now();
        let mut out = [0; MTU];
        let mut tx = Sender::new(Tsn(1), 1);
        tx.window = MAX_WINDOW;
        assert!(tx.write(Bytes::from_static(b"ab")).is_none());
        let mut queue = DatagramQueue {
            capacity: 2 * (DATA_HEADERS + 4 + 8),
            overhead: 9,
        };
        assert!(tx.fresh(&mut out, now, queue).is_some());
        assert!(tx.fresh(&mut out, now, queue).is_none());
        queue.overhead = 8;
        assert!(tx.fresh(&mut out, now, queue).is_some());
        assert_eq!(tx.flight, 2);
    }

    #[test]
    fn bulk_flight_fits_the_receivers_datagram_queue() {
        let now = Instant::now();
        let header = Header {
            source: 5000,
            destination: 5000,
            tag: 1,
            zero: false,
        };
        // First flights recorded with the original transport budget.
        for (limit, expected) in [
            (MTU, (997_128, 939_508, 860)),
            (PROBE_MTU, (961_497, 906_152, 1333)),
        ] {
            let mut tx = Sender::new(Tsn(1), 16384);
            tx.grant(MAX_WINDOW);
            tx.path.cwnd = MAX_WINDOW;
            tx.path.size = PacketSize::Large {
                since: tx.last,
                lost: 0,
            };
            tx.window = MAX_WINDOW;
            let mut out = [0; PROBE_MTU];
            let mut rest = Some(Bytes::from(vec![1; MAX_WINDOW]));
            let mut delivered = 0;
            while delivered < MAX_WINDOW {
                let mut queued = 0;
                loop {
                    rest = rest.and_then(|bytes| tx.write(bytes));
                    let Some(n) = tx.transmit(&mut out, header, now, limit, WEBRTC_QUEUE) else {
                        break;
                    };
                    queued += WEBRTC_QUEUE.overhead + n;
                }
                assert!(
                    queued <= WEBRTC_QUEUE.capacity,
                    "{queued} bytes queued before next ACK"
                );
                assert!(tx.flight > 0);
                if delivered == 0 {
                    assert_eq!((queued, tx.flight, tx.pieces.len()), expected);
                }
                delivered += tx.flight;
                tx.sack(
                    Sack {
                        cumulative: tx.last,
                        window: MAX_WINDOW,
                        gaps: &[],
                        duplicates: &[],
                    },
                    now,
                )
                .unwrap();
            }
            assert_eq!(delivered, MAX_WINDOW);
            assert!(tx.empty());
        }
    }

    #[test]
    fn tiny_messages_cannot_pin_unbounded_descriptor_storage() {
        let mut tx = Sender::new(Tsn(1), 1);
        tx.window = MAX_WINDOW;
        let now = Instant::now();
        let mut out = [0; MTU];
        for grant in [MIN_GRANT, 3 * MIN_GRANT, MAX_WINDOW] {
            tx.grant(grant);
            let mut rest = tx.write(Bytes::from(vec![1; grant]));
            while tx.fresh(&mut out, now, WEBRTC_QUEUE).is_some() {
                rest = rest.and_then(|bytes| tx.write(bytes));
            }
            expire(&mut tx);
            let (held, metadata) = tx.storage();
            assert!(held > 0 && held <= grant);
            assert!(metadata <= grant / 2, "metadata {metadata}, grant {grant}");
            assert!(tx.grant(MIN_GRANT) <= grant);
        }
    }

    #[test]
    fn partial_ack_keeps_the_whole_backing_allocation_charged() {
        let mut tx = Sender::new(Tsn(1), 0);
        tx.window = MAX_WINDOW;
        let now = Instant::now();
        let mut out = [0; MTU];
        assert!(tx.write(Bytes::from(vec![1; MIN_GRANT])).is_none());
        tx.fresh(&mut out, now, WEBRTC_QUEUE).unwrap();
        tx.sack(
            Sack {
                cumulative: tx.last,
                window: MAX_WINDOW,
                gaps: &[],
                duplicates: &[],
            },
            now,
        )
        .unwrap();
        assert!(tx.full());
        assert!(tx.write(Bytes::from_static(b"x")).is_some());
    }

    #[test]
    fn congestion_growth_and_recovery_boundaries() {
        let now = Instant::now();
        let mut path = Path::new();
        path.delivered(2 * MTU, true, false);
        assert_eq!(path.cwnd, INITIAL_CWND);
        path.delivered(2 * MTU, false, true);
        assert_eq!(path.cwnd, INITIAL_CWND, "gap blocks grow only avoidance");
        path.delivered(2 * MTU, true, true);
        assert_eq!(path.cwnd, INITIAL_CWND + MTU);
        let half = path.cwnd / 2;
        path.lost(Tsn(10), Loss::Chunk, now);
        path.lost(Tsn(11), Loss::Chunk, now);
        path.delivered(MTU, true, true);
        assert_eq!(path.recovery, Some(Tsn(10)));
        assert_eq!((path.cwnd, path.threshold), (half, half));
        path.recovery = None;
        path.delivered(MTU, true, true);
        let window = half + MTU;
        assert_eq!(path.cwnd, window);
        path.delivered(window - 1, true, true);
        assert_eq!(path.cwnd, window);
        path.delivered(1, false, true);
        assert_eq!(path.cwnd, window + MTU);
        path.lost(Tsn(12), Loss::Timeout, now);
        assert_eq!(path.cwnd, MTU);
        assert_eq!(path.threshold, 4 * MTU);
        assert_eq!(path.partial, 0);
    }

    // RFC 9260 section 7.2.2: with less than a window outstanding, credit
    // stops at one window and growth waits.
    #[test]
    fn avoidance_credit_stops_at_one_window_while_it_is_not_full() {
        let mut path = Path::new();
        path.threshold = 10 * MTU;
        path.cwnd = 11 * MTU;
        path.delivered(40 * MTU, true, false);
        assert_eq!((path.cwnd, path.partial), (11 * MTU, 11 * MTU));
        path.delivered(MTU, true, true);
        assert_eq!((path.cwnd, path.partial), (12 * MTU, MTU));
    }

    // RFC 8985 section 6.2, step 4.
    #[test]
    fn duplicates_widen_the_allowance_until_sixteen_recoveries_later() {
        let ms = Duration::from_millis;
        let now = Instant::now();
        let mut path = Path::new();
        path.srtt = Some(ms(100));
        path.hear(
            &mut News {
                rtt: Some(ms(80)),
                ..News::default()
            },
            now,
        );
        assert_eq!(path.allowance(2), ms(20));
        assert_eq!(path.allowance(3), ms(0));
        path.reordered = true;
        assert_eq!(path.allowance(3), ms(20));
        // One quarter for each round trip with a duplicate, up to the
        // smoothed round trip.
        path.acknowledged(Tsn(5), true, Tsn(9));
        path.acknowledged(Tsn(7), true, Tsn(12));
        assert_eq!(path.allowance(3), ms(40));
        path.acknowledged(Tsn(8), true, Tsn(12));
        assert_eq!(path.allowance(3), ms(60));
        for n in 0..5 {
            path.acknowledged(Tsn(20 + n), true, Tsn(21 + n));
        }
        assert_eq!(path.allowance(3), ms(100));
        for n in 0..16 {
            assert_eq!(path.allowance(3), ms(100));
            path.lost(Tsn(30 + n), Loss::Chunk, now);
            path.acknowledged(Tsn(30 + n), false, Tsn(31 + n));
        }
        assert_eq!(path.allowance(3), ms(20));
    }

    #[test]
    fn the_least_round_trip_follows_a_longer_path() {
        let mut now = Instant::now();
        let mut path = Path::new();
        let mut hear = |ms, after| {
            now += after;
            let rtt = Some(Duration::from_millis(ms));
            path.hear(
                &mut News {
                    rtt,
                    ..News::default()
                },
                now,
            );
            path.least().unwrap().as_millis()
        };
        assert_eq!(hear(10, Duration::ZERO), 10);
        assert_eq!(hear(90, LEAST_WINDOW), 10);
        assert_eq!(hear(80, LEAST_WINDOW), 80);
    }

    // RFC 5681 section 4.3.
    #[test]
    fn a_lost_retransmission_is_a_second_reduction_and_only_one() {
        let start = Instant::now();
        let later = start + Duration::from_millis(20);
        let mut path = Path::new();
        path.cwnd = 100 * MTU;
        path.lost(Tsn(9), Loss::Chunk, start);
        assert_eq!(path.cwnd, 50 * MTU);
        for _ in 0..3 {
            path.lost(Tsn(12), Loss::Retry(start), later);
            path.lost(Tsn(12), Loss::Chunk, later);
            assert_eq!(path.cwnd, 25 * MTU);
        }
    }
}
