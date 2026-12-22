// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One destination, one reliable stream. Keep gap-acked chunks until the
//! cumulative acknowledgement passes them, since the receiver may renege.

use super::{
    DatagramQueue, Duration, Instant, MAX_PIECES, MAX_WINDOW, MIN_GRANT, MTU, PROBE_MTU, Tsn,
    wire::*,
};
use bytes::Bytes;
use std::collections::VecDeque;

const MAX_PENDING: usize = 64 * 1024;
const BYTES_PER_SLOT: usize = MAX_WINDOW / MAX_PIECES;
const DATA_HEADERS: usize = 12 + 16;
const PAYLOAD: usize = MTU - DATA_HEADERS;
const RTO_MIN: Duration = Duration::from_millis(200);
const RTO_MAX: Duration = Duration::from_secs(10);
const INITIAL_CWND: usize = 10 * PAYLOAD;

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
    missing: u8,
    in_flight: bool,
    resend: bool,
}

// The three queues charge at most one slot each per BYTES_PER_SLOT.
// Include both fixed bitmaps in the metadata reserve even at minimum grant.
const _: () = {
    let slot = size_of::<Message>() + size_of::<Piece>() + size_of::<Tsn>();
    let maps = size_of::<Gaps>() + size_of::<Retries>();
    assert!(slot * (MIN_GRANT / BYTES_PER_SLOT) + maps <= MIN_GRANT / 2);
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
enum PacketSize {
    Untried,
    Pending(Tsn),
    Large,
    Base,
}

struct Path {
    size: PacketSize,
    cwnd: usize,
    threshold: usize,
    partial: usize,
    recovery: Option<Tsn>,
    srtt: Option<Duration>,
    variation: Duration,
    rto: Duration,
}

impl Path {
    fn new() -> Self {
        Self {
            size: PacketSize::Untried,
            cwnd: INITIAL_CWND,
            threshold: MAX_WINDOW,
            partial: 0,
            recovery: None,
            srtt: None,
            variation: Duration::ZERO,
            rto: Duration::from_secs(1),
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

    fn lost(&mut self, end: Tsn, timeout: bool) {
        if !timeout && self.recovery.is_some() {
            return;
        }
        self.threshold = (self.cwnd / 2).max(4 * MTU);
        self.cwnd = if timeout { MTU } else { self.threshold };
        self.partial = 0;
        self.recovery = (!timeout).then_some(end);
    }
}

// Suspected, queued or already retried chunks no longer count missing reports.
// Use the TSN as a circular index so a cumulative ACK never shifts the
// bitmap. At most MAX_PIECES consecutive TSNs are outstanding.
struct Retries([u64; MAX_PIECES / 64]);

impl Retries {
    fn set(&mut self, tsn: Tsn, retry: bool) {
        let i = tsn.0 as usize % MAX_PIECES;
        let mask = 1 << (i % 64);
        if retry {
            self.0[i / 64] |= mask;
        } else {
            self.0[i / 64] &= !mask;
        }
    }

    // Align 64 TSNs with one word of the gap report, including at wrap.
    fn word(&self, first: Tsn) -> u64 {
        let i = first.0 as usize % MAX_PIECES;
        let shift = i % 64;
        let mut word = self.0[i / 64] >> shift;
        if shift != 0 {
            word |= self.0[(i / 64 + 1) % self.0.len()] << (64 - shift);
        }
        word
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
    retries: Retries,
    // One-based start of the sole live gap block if all earlier chunks are
    // suspected, queued for retry or retransmitted. Zero disables prefix reuse.
    settled_from: u16,
    #[cfg(test)]
    hole_visits: usize,
    #[cfg(test)]
    word_visits: usize,
    queued: VecDeque<Tsn>,
    // How many at the end of `queued` have three misses but no decision yet.
    suspects: usize,
    held: usize,
    acked_prefix: usize,
    flight: usize,
    // The last TSN out when the window last filled, if the latest run of
    // sends ended that way. SACKs taken together before the next run all
    // acknowledge that full window, though each leaves less of it
    // outstanding for the one after.
    filled: Option<Tsn>,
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
                + size_of::<Gaps>()
                + size_of::<Retries>(),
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
            retries: Retries([0; MAX_PIECES / 64]),
            settled_from: 0,
            #[cfg(test)]
            hole_visits: 0,
            #[cfg(test)]
            word_visits: 0,
            queued: VecDeque::new(),
            suspects: 0,
            held: 0,
            acked_prefix: 0,
            flight: 0,
            filled: None,
            probe: false,
            unanswered: 0,
            path: Path::new(),
        }
    }

    pub fn new_path(&mut self) {
        self.path = Path::new();
        self.old_path = self.pieces.len();
        self.stopped(false);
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
                .max(trim(&mut self.queued, target));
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
        if self.suspects != 0 {
            self.judge();
        }
        while let Some(tsn) = self.queued.pop_front() {
            let index = tsn.offset(self.cumulative.next());
            let Some(piece) = self.pieces.get_mut(index) else {
                continue;
            };
            piece.resend = false;
            if self.gaps.contains(index) {
                // The queued retry was skipped. A later withdrawal may
                // still require the first retransmission.
                self.retries.set(tsn, piece.retries != 0);
                continue;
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
            piece.retries = piece.retries.saturating_add(1);
            self.retransmissions = self.retransmissions.saturating_add(1);
            piece.sent = now;
            if index == 0 {
                self.deadline = Some(now + self.path.rto);
            }
            // Retries always fit the original path. A retry makes the
            // probe's ACK ambiguous, and a smaller path may have taken over.
            if index >= self.old_path && !matches!(self.path.size, PacketSize::Untried) {
                self.path.size = PacketSize::Base;
            }
            let n = 12 + piece.encode(&mut out[12..], tsn);
            header.finish_packet(&mut out[..n]);
            return Some(n);
        }

        let bulk = self.unsent >= 4 * MTU;
        let Some(n) = self.fresh(&mut out[12..MTU.min(limit)], now, queue) else {
            self.stopped(self.flight >= self.path.cwnd);
            return None;
        };
        let mut n = 12 + n;
        // Probe using two independently recoverable DATA chunks. A
        // cumulative ACK covering the second proves the whole packet arrived.
        // A narrow path can always take each retransmission on its own.
        let probing = matches!(self.path.size, PacketSize::Untried) && bulk && n == MTU;
        if limit >= PROBE_MTU && (probing || matches!(self.path.size, PacketSize::Large)) {
            n += self.fresh(&mut out[n..PROBE_MTU], now, queue).unwrap_or(0);
            if probing && n == PROBE_MTU {
                self.path.size = PacketSize::Pending(self.last);
            }
        }
        header.finish_packet(&mut out[..n]);
        Some(n)
    }

    fn stopped(&mut self, full: bool) {
        self.filled = full.then_some(self.last);
    }

    fn fresh(&mut self, out: &mut [u8], now: Instant, queue: DatagramQueue) -> Option<usize> {
        if self.pieces.len() >= self.slots() || self.flight >= self.path.cwnd {
            return None;
        }
        let msg = self.pending.front_mut()?;
        // A lost window update cannot strand a sender with no outstanding TSN.
        let probe = self.window == 0 && self.pieces.is_empty();
        let room = if probe {
            1
        } else {
            self.window.saturating_sub(self.flight)
        };
        let len = msg.bytes.len().min(PAYLOAD).min(room).min(out.len() - 16);
        // rwnd and congestion control count payload. Bound a fresh burst
        // separately, without spending the receiver's credit on framing
        // or preventing a retransmission from filling a gap.
        // Each chunk can travel separately, with up to three padding bytes.
        let framing = queue.overhead + DATA_HEADERS + 3;
        if len == 0 || self.flight + len + (self.pieces.len() + 1) * framing > queue.capacity {
            return None;
        }
        self.probe = probe;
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
            missing: 0,
            in_flight: true,
            resend: false,
        };
        if flags & END != 0 {
            self.next_ssn = self.next_ssn.wrapping_add(1);
        }
        self.unsent -= len;
        self.flight += len;
        self.last = self.last.next();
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
        if let PacketSize::Pending(probe) = self.path.size
            && probe.offset(self.cumulative) <= count
        {
            self.path.size = PacketSize::Large;
        }
        self.window = ack.window.min(MAX_WINDOW);
        let full = self.filled.is_some_and(|last| last.after(self.cumulative));
        if count == 0 {
            // Probes can repeat indefinitely while the receiver advertises no
            // room. They are not evidence of path failure. On reopening, send
            // the unconfirmed byte before filling the rest of the window.
            if self.probe
                && self.window > 0
                && let Some(piece) = self.pieces.front_mut()
            {
                self.probe = false;
                piece.retries = 0;
                if !piece.resend {
                    piece.resend = true;
                    self.retries.set(self.cumulative.next(), true);
                    self.queued.push_front(self.cumulative.next());
                }
            }
            if self.gaps.end == 0
                && high == 2
                && let Some(acked) = self.adjacent_gap()
            {
                self.path.delivered(acked, false, full);
                return Ok(());
            }
            let covered = high.max(self.gaps.end);
            if covered != 0 {
                let acked = self.selective(ack.gaps, 0, high, covered);
                self.path.delivered(acked, false, full);
            }
            return Ok(());
        }
        let mut acked = 0;
        let mut sample = None;
        for i in 0..count {
            let piece = self
                .pieces
                .pop_front()
                .expect("bounded by outstanding TSNs");
            if piece.resend || piece.retries != 0 || piece.missing >= 3 {
                self.retries.set(self.cumulative.plus(i + 1), false);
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
            } else if piece.in_flight {
                acked += piece.bytes.len();
                if piece.retries == 0 && sample.is_none() {
                    sample = Some(now.saturating_duration_since(piece.sent));
                }
            }
        }
        self.cumulative = ack.cumulative;
        self.probe = false;
        if self
            .path
            .recovery
            .is_some_and(|end| !end.after(self.cumulative))
        {
            self.path.recovery = None;
        }
        if let Some(rtt) = sample {
            self.path.sample(rtt);
        }
        self.deadline = (!self.pieces.is_empty()).then_some(now + self.path.rto);
        let covered = high.max(self.gaps.end.saturating_sub(count));
        if covered != 0 {
            acked += self.selective(ack.gaps, count, high, covered);
        } else {
            self.gaps.end = 0;
        }
        self.path.delivered(acked, true, full);
        if self.pieces.is_empty() {
            // RFC 9260 section 7.2.2: all sent data is acknowledged.
            self.path.partial = 0;
        }
        Ok(())
    }

    // A validated gap ending at offset two acknowledges only the second
    // chunk. Keep the first miss and bitmap for the next SACK. Returns the
    // bytes newly acknowledged on the current path.
    fn adjacent_gap(&mut self) -> Option<usize> {
        let first = &self.pieces[0];
        if first.missing == 0 && first.retries == 0 && !first.resend && self.pieces[1].in_flight {
            self.pieces[0].missing = 1;
            let second = &mut self.pieces[1];
            second.in_flight = false;
            let len = second.bytes.len();
            self.flight -= len;
            self.gaps.bits[0] = 0b10;
            self.gaps.end = 2;
            self.settled_from = 0;
            return Some(if self.old_path <= 1 { len } else { 0 });
        }
        None
    }

    // Gap blocks are ordered, disjoint and bounded by outstanding TSNs.
    // Build the bitmap one word at a time. Only changed bits and missing
    // chunks below the newest acknowledgement need a descriptor visit.
    // Inlining specializes the gap-only call for a zero shift.
    #[inline(always)]
    fn selective(&mut self, ranges: &[u8], count: usize, high: usize, covered: usize) -> usize {
        // As a single block grows behind a lost burst, its settled prefix
        // never changes. Rebuild only the word at the edge and the new tail.
        // Any shift, withdrawal or split requires the full comparison.
        let single = if ranges.len() == 4 {
            u16_at(ranges, 0)
        } else {
            0
        };
        let growing = self.gaps.end != 0
            && self.settled_from != 0
            && self.settled_from == single
            && count == 0
            && high >= self.gaps.end;
        let start = if growing { self.gaps.end / 64 } else { 0 };
        let mut ranges = ranges.as_chunks::<4>().0;
        let mut newest = 0;
        let mut acked = 0;
        for w in start..covered.div_ceil(64) {
            #[cfg(test)]
            {
                self.word_visits += 1;
            }
            let base = w * 64;
            let bits = Gaps::take_word(base, &mut ranges);
            // Left-to-right replacement reads only current and later words.
            let mut changed = self.gaps.word(base + count) ^ bits;
            self.gaps.bits[w] = bits;
            while changed != 0 {
                let bit = changed.trailing_zeros() as usize;
                changed &= changed - 1;
                let i = base + bit;
                let piece = &mut self.pieces[i];
                if bits & (1 << bit) != 0 {
                    if piece.in_flight {
                        self.flight -= piece.bytes.len();
                        piece.in_flight = false;
                        if i >= self.old_path {
                            acked += piece.bytes.len();
                        }
                    }
                    newest = i + 1;
                } else {
                    // Reneged, including a block omitted from the tail.
                    piece.in_flight = true;
                    self.flight += piece.bytes.len();
                }
            }
        }
        self.gaps.end = high;
        if growing {
            return acked;
        }
        let mut settled = if newest != 0 { single } else { 0 };
        for w in 0..newest.div_ceil(64) {
            #[cfg(test)]
            {
                self.word_visits += 1;
            }
            let first = self.cumulative.plus(w * 64 + 1);
            let mut holes =
                !(self.gaps.bits[w] | self.retries.word(first)) & Gaps::mask(w * 64, 0, newest);
            while holes != 0 {
                let i = w * 64 + holes.trailing_zeros() as usize;
                holes &= holes - 1;
                #[cfg(test)]
                {
                    self.hole_visits += 1;
                }
                let piece = &mut self.pieces[i];
                debug_assert!(!piece.resend && piece.retries == 0);
                piece.missing = piece.missing.saturating_add(1);
                if piece.missing >= 3 {
                    let tsn = self.cumulative.plus(i + 1);
                    self.retries.set(tsn, true);
                    self.queued.push_back(tsn);
                    self.suspects += 1;
                } else {
                    settled = 0;
                }
            }
        }
        self.settled_from = settled;
        acked
    }

    /// RFC 9260 section 7.2.4 counts miss indications per SACK and acts on the
    /// third. It says "SHOULD wait for two further miss indications ... before
    /// taking action", not at what moment to act. Here SACKs only count, and
    /// this decides just before the next packet leaves, when every SACK taken
    /// since the last one has been heard. Nothing is sent in between, so no
    /// retransmission leaves later for it, and a gap that a later SACK of the
    /// same batch fills costs neither a retransmission nor half the window.
    ///
    /// usrsctp and Pion decide inside each SACK. If a later one fills the gap,
    /// both drop the retransmission but keep the reduced window: usrsctp
    /// c8aebc9 sctp_indata.c:5120 (cut) and 3110-3130 (unmark), Pion sctp
    /// 7f97184 association.go:3231-3236 (cut) and 1557 (skip).
    fn judge(&mut self) {
        let start = self.queued.len() - std::mem::take(&mut self.suspects);
        let mut kept = start;
        for at in start..self.queued.len() {
            let tsn = self.queued[at];
            let index = tsn.offset(self.cumulative.next());
            let Some(piece) = self.pieces.get_mut(index) else {
                continue;
            };
            if self.gaps.contains(index) {
                self.retries.set(tsn, false);
                continue;
            }
            piece.resend = true;
            self.path.lost(self.last, false);
            self.queued[kept] = tsn;
            kept += 1;
        }
        self.queued.truncate(kept);
    }

    pub fn timeout(&mut self, now: Instant) -> Result<(), super::Reason> {
        if self.deadline.is_none_or(|deadline| now < deadline) {
            return Ok(());
        }
        let Some(piece) = self.pieces.front_mut() else {
            return Ok(());
        };
        if self.probe {
            // A probe the peer answered with a SACK does not count. One it
            // did not answer counts as any retransmission does.
            if self.unanswered >= 5 {
                return Err(super::Reason::Retransmissions);
            }
            self.unanswered += 1;
        } else {
            if piece.retries >= 5 {
                return Err(super::Reason::Retransmissions);
            }
            self.path.lost(self.last, true);
        }
        // T3 declares the outstanding flight lost. Rebuild in TSN order,
        // charging each retransmission only when it actually leaves.
        self.queued.clear();
        self.suspects = 0;
        self.flight = 0;
        self.stopped(false);
        for (index, chunk) in self.pieces.iter_mut().enumerate() {
            chunk.in_flight = false;
            chunk.missing = 0;
            chunk.resend = !self.gaps.contains(index);
            let tsn = self.cumulative.plus(index + 1);
            self.retries.set(tsn, chunk.resend || chunk.retries != 0);
            if chunk.resend {
                self.queued.push_back(tsn);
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

    #[test]
    fn adjacent_reordering_skips_bitmap_walk_and_preserves_loss_evidence() {
        let now = Instant::now();
        let mut tx = Sender::new(Tsn(u32::MAX), 0);
        tx.window = MAX_WINDOW;
        let mut out = [0; MTU];
        for _ in 0..6 {
            assert!(tx.write(Bytes::from_static(b"x")).is_none());
            tx.fresh(&mut out, now, WEBRTC_QUEUE).unwrap();
        }
        let report = |tx: &mut Sender, advance, gaps: &[u8]| {
            tx.sack(
                Sack {
                    cumulative: tx.cumulative.plus(advance),
                    window: MAX_WINDOW,
                    gaps,
                },
                now,
            )
            .unwrap();
        };

        // Chunk two arrives before one. The next cumulative ACK closes the gap.
        report(&mut tx, 0, &[0, 2, 0, 2]);
        assert_eq!(tx.flight, 5);
        assert!(tx.gaps.contains(1));
        assert_eq!(tx.pieces[0].missing, 1);
        report(&mut tx, 2, &[]);
        assert_eq!(tx.flight, 4);
        assert_eq!(tx.gaps.end, 0);
        assert!(tx.queued.is_empty());
        assert_eq!(tx.word_visits, 0, "an isolated gap walked the bitmap");

        // A duplicate adds no evidence. Two more distinct acknowledgements
        // turn the same initial gap into a real fast retransmit.
        for end in [2, 2, 3] {
            report(&mut tx, 0, &[0, 2, 0, end]);
            assert!(tx.queued.is_empty());
        }
        report(&mut tx, 0, &[0, 2, 0, 4]);
        tx.judge();
        assert_eq!(tx.flight, 1);
        assert_eq!(tx.queued, [tx.cumulative.next()]);
        assert_eq!(tx.retries.word(tx.cumulative.next()) & 1, 1);
    }

    #[test]
    fn withdrawn_adjacent_gap_restores_flight_and_keeps_the_first_miss() {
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
            gaps: &[0, 2, 0, 2],
        };
        tx.sack(ack, now).unwrap();
        assert_eq!(tx.flight, 1);
        ack.gaps = &[];
        tx.sack(ack, now).unwrap();
        assert_eq!(tx.flight, 3);
        assert!(tx.pieces[1].in_flight);
        ack.gaps = &[0, 2, 0, 2];
        tx.sack(ack, now).unwrap();
        assert_eq!(tx.flight, 1);
        assert_eq!(tx.pieces[0].missing, 2);
        assert!(tx.queued.is_empty());
    }

    #[test]
    fn persistent_holes_stop_costing_descriptor_visits_after_fast_retransmit() {
        let now = Instant::now();
        let mut tx = Sender::new(Tsn(u32::MAX - 64), 0);
        tx.window = MAX_WINDOW;
        let mut out = [0; MTU];
        for _ in 0..256 {
            assert!(tx.write(Bytes::from_static(b"x")).is_none());
            tx.fresh(&mut out, now, WEBRTC_QUEUE).unwrap();
        }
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
                },
                now,
            )
            .unwrap();
        };
        for end in 129..=256 {
            report(&mut tx, 129, end);
            if end == 131 {
                assert_eq!(tx.queued.len(), 128);
                for _ in 0..64 {
                    tx.transmit(&mut out, header, now, MTU, WEBRTC_QUEUE)
                        .unwrap();
                }
            }
        }
        assert_eq!(tx.queued.len(), 64);
        assert_eq!(tx.retransmissions, 64);
        assert_eq!(tx.hole_visits, 3 * 128);
        // Three complete comparisons at three words in each direction,
        // followed by at most one changed word per new acknowledgement.
        assert!(
            tx.word_visits <= 3 * 2 * 3 + 125,
            "visited {} words",
            tx.word_visits
        );

        // Skip the remaining queued retries when gap-acked, then withdraw
        // the report. Only the skipped retries are eligible again.
        report(&mut tx, 65, 255);
        assert!(
            tx.transmit(&mut out, header, now, MTU, WEBRTC_QUEUE)
                .is_none()
        );
        report(&mut tx, 129, 256);
        assert_eq!(tx.queued.len(), 64);
        assert_eq!(tx.queued.front(), Some(&tx.first.plus(64)));
        tx.sack(
            Sack {
                cumulative: tx.last,
                window: MAX_WINDOW,
                gaps: &[],
            },
            now,
        )
        .unwrap();
        assert_eq!(tx.retries.0, [0; MAX_PIECES / 64]);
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

        // Scalar reference: retain a flag and missing count per TSN. Mix
        // repeats, withdrawals and advances on either side of word boundaries.
        let mut seed = 0xa594_ee11u32;
        let mut previous = vec![false; MAX_PIECES];
        let mut missing = vec![0; MAX_PIECES];
        let mut queued = VecDeque::new();
        for step in 0..96 {
            let count = [0, 0, 1, 63, 64, 65, 0, 0][step % 8];
            previous.drain(..count);
            missing.drain(..count);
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
            let newest = present
                .iter()
                .zip(&previous)
                .rposition(|(&now, &old)| now && !old);
            if let Some(last) = newest {
                for (i, misses) in missing[..last].iter_mut().enumerate() {
                    if !present[i] && *misses < 3 {
                        *misses += 1;
                        if *misses == 3 {
                            queued.push_back(cumulative.plus(i + 1));
                        }
                    }
                }
            }
            let ack = Sack {
                cumulative,
                window: MAX_WINDOW,
                gaps: &ranges,
            };
            for _ in 0..2 {
                tx.sack(ack, now).unwrap();
                tx.judge();
                assert_eq!(tx.flight, present.iter().filter(|&&p| !p).count());
                assert_eq!(tx.queued, queued);
                for (i, piece) in tx.pieces.iter().enumerate() {
                    assert_eq!(tx.gaps.contains(i), present[i]);
                    assert_eq!(piece.in_flight, !present[i]);
                    assert_eq!(piece.missing, missing[i]);
                    assert_eq!(piece.resend, missing[i] == 3);
                }
            }
            previous = present;
        }
        tx.timeout(tx.deadline.unwrap()).unwrap();
        for (i, piece) in tx.pieces.iter().enumerate() {
            assert_eq!(piece.resend, !previous[i]);
            assert_eq!(
                tx.retries.word(tx.cumulative.plus(i + 1)) & 1 != 0,
                piece.resend
            );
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
            tx.path.size = PacketSize::Large;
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
            tx.timeout(tx.deadline.unwrap()).unwrap();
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
            },
            now,
        )
        .unwrap();
        assert!(tx.full());
        assert!(tx.write(Bytes::from_static(b"x")).is_some());
    }

    #[test]
    fn congestion_growth_and_recovery_boundaries() {
        let mut path = Path::new();
        path.delivered(2 * MTU, true, false);
        assert_eq!(path.cwnd, INITIAL_CWND);
        path.delivered(2 * MTU, false, true);
        assert_eq!(path.cwnd, INITIAL_CWND, "gap blocks grow only avoidance");
        path.delivered(2 * MTU, true, true);
        assert_eq!(path.cwnd, INITIAL_CWND + MTU);
        let half = path.cwnd / 2;
        path.lost(Tsn(10), false);
        path.lost(Tsn(11), false);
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
        path.lost(Tsn(12), true);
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
}
