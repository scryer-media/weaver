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
    gap_acked: bool,
    in_flight: bool,
    resend: bool,
}

// The server memory plan sets aside half the send grant for these
// three descriptor queues. Each has at most one slot per BYTES_PER_SLOT.
const _: () =
    assert!(size_of::<Message>() + size_of::<Piece>() + size_of::<Tsn>() <= BYTES_PER_SLOT / 2);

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

    fn delivered(&mut self, acked: usize, flight: usize) {
        if self.recovery.is_some() || flight + PAYLOAD < self.cwnd {
            return;
        }
        if self.cwnd <= self.threshold {
            self.cwnd += acked.min(MTU);
        } else {
            self.partial += acked;
            if self.partial >= self.cwnd {
                self.partial -= self.cwnd;
                self.cwnd += MTU;
            }
        }
        self.cwnd = self.cwnd.min(MAX_WINDOW);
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
    // Last reported gap end relative to cumulative, including TSN wrap.
    gap_end: usize,
    queued: VecDeque<Tsn>,
    held: usize,
    acked_prefix: usize,
    flight: usize,
    probe: bool,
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
                + self.queued.capacity() * size_of::<Tsn>(),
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
            gap_end: 0,
            queued: VecDeque::new(),
            held: 0,
            acked_prefix: 0,
            flight: 0,
            probe: false,
            path: Path::new(),
        }
    }

    pub fn new_path(&mut self) {
        self.path = Path::new();
        self.old_path = self.pieces.len();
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
        while let Some(tsn) = self.queued.pop_front() {
            let index = tsn.offset(self.cumulative.next());
            let Some(piece) = self.pieces.get_mut(index) else {
                continue;
            };
            piece.resend = false;
            if piece.gap_acked {
                continue;
            }
            if !piece.in_flight {
                if self.flight != 0 && self.flight + piece.bytes.len() > self.path.cwnd {
                    piece.resend = true;
                    self.queued.push_front(tsn);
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
        let mut n = 12 + self.fresh(&mut out[12..MTU.min(limit)], now, queue)?;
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
            gap_acked: false,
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
        if let PacketSize::Pending(probe) = self.path.size
            && probe.offset(self.cumulative) <= count
        {
            self.path.size = PacketSize::Large;
        }
        let before = self.flight;
        let mut acked = 0;
        let mut sample = None;
        self.window = ack.window.min(MAX_WINDOW);
        // Probes can repeat indefinitely while the receiver advertises no
        // room. They are not evidence of path failure. On reopening, send
        // the unconfirmed byte before filling the rest of the window.
        if self.probe
            && self.window > 0
            && count == 0
            && let Some(piece) = self.pieces.front_mut()
        {
            self.probe = false;
            piece.retries = 0;
            if !piece.resend {
                piece.resend = true;
                self.queued.push_front(self.cumulative.next());
            }
        }
        for _ in 0..count {
            let piece = self
                .pieces
                .pop_front()
                .expect("bounded by outstanding TSNs");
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
        if count > 0 {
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
        }
        // Ranges have already been checked for order and overlap. A repeated
        // report with no newly acknowledged chunk is not evidence of loss.
        let mut newest = 0;
        let mut gaps = ack.gaps.as_chunks::<4>().0.iter();
        let mut gap = gaps.next();
        // A receiver can renege on the last gap block, including by
        // reporting no gaps. Restore the outstanding charge for everything
        // omitted from this report, not just holes below the new high TSN.
        let covered = high.max(self.gap_end.saturating_sub(count));
        self.gap_end = high;
        for (i, piece) in self.pieces.iter_mut().take(covered).enumerate() {
            let index = i + 1;
            if gap.is_some_and(|g| index > usize::from(u16_at(g, 2))) {
                gap = gaps.next();
            }
            let present = gap.is_some_and(|g| index >= usize::from(u16_at(g, 0)));
            if present && !piece.gap_acked {
                if piece.in_flight {
                    self.flight -= piece.bytes.len();
                    piece.in_flight = false;
                    if index > self.old_path {
                        acked += piece.bytes.len();
                    }
                }
                newest = index;
            } else if !present && piece.gap_acked {
                piece.in_flight = true;
                self.flight += piece.bytes.len();
            }
            piece.gap_acked = present;
        }
        for (i, piece) in self.pieces.iter_mut().take(newest).enumerate() {
            if piece.gap_acked || piece.resend || piece.retries != 0 {
                continue;
            }
            piece.missing = piece.missing.saturating_add(1);
            if piece.missing >= 3 {
                piece.resend = true;
                self.queued.push_back(self.cumulative.plus(i + 1));
                self.path.lost(self.last, false);
            }
        }
        if count > 0 {
            self.path.delivered(acked, before);
        }
        Ok(())
    }

    pub fn timeout(&mut self, now: Instant) -> Result<(), super::Reason> {
        if self.deadline.is_none_or(|deadline| now < deadline) {
            return Ok(());
        }
        let Some(piece) = self.pieces.front_mut() else {
            return Ok(());
        };
        if !self.probe {
            if piece.retries >= 5 {
                return Err(super::Reason::Retransmissions);
            }
            self.path.lost(self.last, true);
        }
        // T3 declares the outstanding flight lost. Rebuild in TSN order,
        // charging each retransmission only when it actually leaves.
        self.queued.clear();
        self.flight = 0;
        for (index, chunk) in self.pieces.iter_mut().enumerate() {
            chunk.in_flight = false;
            chunk.missing = 0;
            chunk.resend = !chunk.gap_acked;
            if chunk.resend {
                self.queued.push_back(self.cumulative.plus(index + 1));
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
        path.delivered(2 * MTU, 0);
        assert_eq!(path.cwnd, INITIAL_CWND);
        path.delivered(2 * MTU, INITIAL_CWND);
        assert_eq!(path.cwnd, INITIAL_CWND + MTU);
        let half = path.cwnd / 2;
        path.lost(Tsn(10), false);
        path.lost(Tsn(11), false);
        path.delivered(MTU, half);
        assert_eq!(path.recovery, Some(Tsn(10)));
        assert_eq!((path.cwnd, path.threshold), (half, half));
        path.recovery = None;
        path.delivered(MTU, half);
        let window = half + MTU;
        assert_eq!(path.cwnd, window);
        path.delivered(window - 1, window);
        assert_eq!(path.cwnd, window);
        path.delivered(1, window);
        assert_eq!(path.cwnd, window + MTU);
        path.lost(Tsn(12), true);
        assert_eq!(path.cwnd, MTU);
        assert_eq!(path.threshold, 4 * MTU);
        assert_eq!(path.partial, 0);
    }
}
