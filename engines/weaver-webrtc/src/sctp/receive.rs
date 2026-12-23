// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The cumulative TSN advances as pieces become deliverable. A message
//! boundary never holds up the stream reader, even with a closed window.

use super::{Duration, Instant, MAX_PIECES, MAX_WINDOW, MIN_GRANT, MTU, Tsn, wire::*};
use bytes::{Bytes, BytesMut};
use std::collections::VecDeque;

const BUFFER: usize = 1600;
const ACK_DELAY: Duration = Duration::from_millis(20);
// Acknowledgements held for a caller that takes several packets before it
// sends. Past either bound the next one also answers for the packet before.
const HELD_ACKS: usize = 64;
const HELD_ACK_BYTES: usize = 16 * 1024;

pub(super) struct Piece {
    sid: u16,
    ssn: u16,
    ppid: u32,
    flags: u8,
    bytes: Box<[u8]>,
}

impl Piece {
    pub fn data(&self, tsn: Tsn) -> Data<'_> {
        Data {
            tsn,
            sid: self.sid,
            ssn: self.ssn,
            ppid: self.ppid,
            flags: self.flags,
            bytes: &self.bytes,
        }
    }
}

pub(super) struct Receiver {
    pub cumulative: Tsn,
    pub deadline: Option<Instant>,
    target: usize,
    promised: usize,
    sampled_from: Option<Instant>,
    sampled_bytes: usize,
    ready: VecDeque<BytesMut>,
    held: usize,
    ahead: VecDeque<Option<Piece>>,
    occupied: [u64; MAX_PIECES / 64],
    duplicate: Option<Tsn>,
    first: bool,
    update: bool,
    // SACK packets already due when a later packet arrived, oldest first.
    acks: VecDeque<Box<[u8]>>,
    ack_bytes: usize,
}

impl Receiver {
    #[cfg(test)]
    pub fn allocated(&self) -> usize {
        self.ready.capacity() * size_of::<BytesMut>()
            + self.ready.iter().map(BytesMut::capacity).sum::<usize>()
            + self.ahead.capacity() * size_of::<Option<Piece>>()
            + self
                .ahead
                .iter()
                .flatten()
                .map(|p| p.bytes.len())
                .sum::<usize>()
            + self.acks.capacity() * size_of::<Box<[u8]>>()
            + self.ack_bytes
    }

    pub fn new() -> Self {
        Self {
            cumulative: Tsn(0),
            deadline: None,
            target: MIN_GRANT / 2,
            promised: 0,
            sampled_from: None,
            sampled_bytes: 0,
            ready: VecDeque::new(),
            held: 0,
            ahead: VecDeque::new(),
            occupied: [0; MAX_PIECES / 64],
            duplicate: None,
            first: true,
            update: false,
            acks: VecDeque::new(),
            ack_bytes: 0,
        }
    }

    pub fn grant(&mut self, bytes: usize) -> usize {
        let target = bytes.clamp(MIN_GRANT, 2 * MAX_WINDOW) / 2;
        // A denied request also consumes its sample. Do not retry a shared
        // reservation on every read while the budget is full.
        if target != self.target || self.busy() {
            self.sampled_from = None;
            self.sampled_bytes = 0;
        }
        self.target = target;
        if self.available() > self.promised && !self.first {
            self.update = true;
        }
        // Keep the old credit until it is spent. A sparse gap may outlive
        // most of that credit. Release spare slots before returning the grant.
        let window = self.target.max(self.held + self.promised);
        if self.ready.capacity() * size_of::<BytesMut>() > window / 4 {
            self.ready.shrink_to_fit();
        }
        let slot = size_of::<Option<Piece>>();
        if self.ahead.capacity() * slot > window / 2
            && self.ahead.len() <= self.ahead.capacity() / 2
        {
            self.ahead.shrink_to_fit();
        }
        2 * window.max(self.ahead.capacity() * slot * 2)
    }

    pub fn full(&self) -> bool {
        self.held >= self.target || self.busy()
    }

    fn busy(&self) -> bool {
        self.sampled_bytes >= self.target * 3 / 4
    }

    fn available(&self) -> usize {
        self.promised.max(self.target.saturating_sub(self.held))
    }

    pub fn advertise(&mut self) -> usize {
        self.promised = self.available();
        self.promised
    }

    pub(super) fn readable(&self) -> bool {
        !self.ready.is_empty()
    }

    pub fn read(&mut self) -> Option<Bytes> {
        let bytes = self.ready.pop_front()?.freeze();
        self.held -= bytes.len();
        let extra = self.available() - self.promised;
        if extra >= MTU || (self.promised == 0 && extra > 0) {
            self.update = true;
        }
        Some(bytes)
    }

    pub fn deliver(&mut self, bytes: &[u8]) {
        // Coalesce short writes. A peer sending one byte per chunk cannot
        // pin one packet buffer or one queue entry per byte.
        self.held += bytes.len();
        let mut bytes = bytes;
        if let Some(tail) = self.ready.back_mut()
            && tail.len() < tail.capacity()
        {
            let take = (tail.capacity() - tail.len()).min(bytes.len());
            tail.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if bytes.is_empty() {
                return;
            }
        }
        // Only a short tail needs spare capacity. A run of 801-byte chunks
        // in 1600-byte allocations would leave no room for the queue itself.
        let mut buf = BytesMut::with_capacity(if bytes.len() < BUFFER / 2 {
            BUFFER
        } else {
            bytes.len()
        });
        buf.extend_from_slice(bytes);
        self.ready.push_back(buf);
    }

    pub fn acknowledge(&mut self, now: Instant) {
        self.deadline = Some(now);
    }

    /// Before another packet is taken, set aside the SACK already due for
    /// the ones before it. The sender then sees one for at least every
    /// second packet, and one for each gap or duplicate (RFC 9260 section
    /// 6.2), however many packets the caller takes before it sends. Called
    /// once per packet, so no packet ever yields two.
    pub fn hold_due(&mut self, now: Instant, limit: usize, header: Header) {
        if self.deadline.is_none_or(|d| d > now)
            || self.acks.len() >= HELD_ACKS
            || self.ack_bytes >= HELD_ACK_BYTES
        {
            return;
        }
        let mut out = [0; MTU];
        let n = self.sack(&mut out[..limit], header);
        self.ack_bytes += n;
        self.acks.push_back(out[..n].into());
    }

    /// The oldest SACK set aside.
    pub fn held_ack(&mut self) -> Option<Box<[u8]>> {
        let ack = self.acks.pop_front()?;
        self.ack_bytes -= ack.len();
        if self.acks.is_empty() {
            self.acks = VecDeque::new();
        }
        Some(ack)
    }

    pub fn due(&self, now: Instant) -> bool {
        self.update || self.deadline.is_some_and(|d| d <= now)
    }

    fn marked(&self, tsn: Tsn) -> bool {
        let i = tsn.0 as usize % MAX_PIECES;
        self.occupied[i / 64] & (1 << (i % 64)) != 0
    }

    /// True means the borrowed data is next. Any accepted later data is
    /// retained once, even if a sender repeats the same TSN before the gap.
    pub fn accept(&mut self, data: Data<'_>, now: Instant, round_trip: Duration) -> bool {
        let offset = data.tsn.offset(self.cumulative);
        if !data.tsn.after(self.cumulative) || (offset <= MAX_PIECES && self.marked(data.tsn)) {
            self.duplicate = Some(data.tsn);
            self.acknowledge(now);
            return false;
        }
        let ahead = offset != 1;
        let len = data.bytes.len();
        // Reserve a packet for the left edge. A missing TSN must still fit
        // even when every later piece has arrived first.
        if offset > MAX_PIECES
            || len > self.promised
            || (ahead
                && (len + 1500 > self.promised
                    || offset * size_of::<Option<Piece>>() > self.target / 2))
        {
            self.acknowledge(now);
            return false;
        }
        self.promised -= len;
        // A reader may empty the queue before the next packet. Measure
        // unique accepted bytes over one RTT, independently of read timing.
        if self.target < MAX_WINDOW && matches!(data.ppid, 52 | 53) {
            let start = self.sampled_from.get_or_insert(now);
            if now.saturating_duration_since(*start) > round_trip {
                *start = now;
                self.sampled_bytes = 0;
            }
            self.sampled_bytes = self.sampled_bytes.saturating_add(len);
        }
        if self.first
            || ahead
            || !self.ahead.is_empty()
            || self.deadline.is_some()
            || data.flags & IMMEDIATE != 0
            || self.promised == 0
        {
            self.acknowledge(now);
        } else {
            self.deadline = Some(now + ACK_DELAY);
        }
        self.first = false;
        if !ahead {
            self.advance();
            return true;
        }
        if self.ahead.len() < offset {
            // Geometric growth must also fit the reserved gap storage.
            if offset > self.ahead.capacity() {
                let limit = (self.target / 2 / size_of::<Option<Piece>>()).min(MAX_PIECES);
                self.ahead
                    .reserve_exact(offset.next_power_of_two().min(limit) - self.ahead.len());
            }
            self.ahead.resize_with(offset, || None);
        }
        let i = data.tsn.0 as usize % MAX_PIECES;
        self.occupied[i / 64] |= 1 << (i % 64);
        self.ahead[offset - 1] = Some(Piece {
            sid: data.sid,
            ssn: data.ssn,
            ppid: data.ppid,
            flags: data.flags,
            bytes: data.bytes.into(),
        });
        self.held += len;
        false
    }

    fn advance(&mut self) -> Option<Piece> {
        self.cumulative = self.cumulative.next();
        let piece = self.ahead.pop_front().flatten()?;
        let i = self.cumulative.0 as usize % MAX_PIECES;
        self.occupied[i / 64] &= !(1 << (i % 64));
        self.held -= piece.bytes.len();
        Some(piece)
    }

    pub fn next(&mut self) -> Option<Piece> {
        if self.marked(self.cumulative.next()) {
            self.advance()
        } else {
            None
        }
    }

    /// FORWARD TSN may cover both abandoned holes and received chunks
    /// the sender already saw in our gap reports. Return each received
    /// chunk in order. Jump the remaining distance once the queue is empty.
    pub fn forward(&mut self, tsn: Tsn) -> Option<Piece> {
        while tsn.after(self.cumulative) {
            if self.ahead.is_empty() {
                self.cumulative = tsn;
                break;
            }
            if let Some(piece) = self.advance() {
                return Some(piece);
            }
        }
        None
    }

    // A gap block is a run of received TSNs. Offsets start at one, so zero
    // means no block is open. Return the first free byte after the blocks.
    fn write_gaps(&self, out: &mut [u8]) -> usize {
        let last = self.ahead.len();
        let mut n = 28;
        let mut offset = 1;
        let mut start = 0;
        while offset <= last && n + 4 <= out.len() {
            let i = self.cumulative.plus(offset).0 as usize % MAX_PIECES;
            let take = (64 - i % 64).min(last + 1 - offset);
            let bits = self.occupied[i / 64] >> (i % 64);
            // XOR each bit with its predecessor, carrying an open block
            // across words. Visit only transitions within the receive window.
            let previous = (bits << 1) | u64::from(start != 0);
            let mut edges = (bits ^ previous) & (u64::MAX >> (64 - take));
            while edges != 0 {
                let point = offset + edges.trailing_zeros() as usize;
                if start == 0 {
                    start = point;
                } else {
                    put16(out, n, start as u16);
                    put16(out, n + 2, (point - 1) as u16);
                    n += 4;
                    if n + 4 > out.len() {
                        return n;
                    }
                    start = 0;
                }
                edges &= edges - 1;
            }
            offset += take;
        }
        if start != 0 {
            put16(out, n, start as u16);
            put16(out, n + 2, last as u16);
            n += 4;
        }
        n
    }

    pub fn sack(&mut self, out: &mut [u8], header: Header) -> usize {
        put32(out, 16, self.cumulative.0);
        put32(out, 20, self.advertise() as u32);
        let mut n = self.write_gaps(out);
        put16(out, 24, ((n - 28) / 4) as u16);
        put16(out, 26, 0);
        if let Some(duplicate) = self.duplicate.take()
            && n + 4 <= out.len()
        {
            put16(out, 26, 1);
            put32(out, n, duplicate.0);
            n += 4;
        }
        self.deadline = None;
        self.update = false;
        header.finish(out, SACK, 0, n - 16)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sack_matches_scalar_ranges_across_word_and_tsn_wrap() {
        let header = Header {
            source: 5000,
            destination: 5000,
            tag: 123,
            zero: true,
        };
        let mut seed = 701u32;
        for alignment in [0, 1, 31, 62, 63] {
            for span in [0, 2, 4, 63, 64, 65, 128, 512, MAX_PIECES - 1, MAX_PIECES] {
                for percent in [1, 50, 95, 100] {
                    let mut rx = Receiver::new();
                    rx.cumulative = Tsn(u32::MAX - alignment);
                    rx.ahead.resize_with(span, || None);
                    let mut ranges: Vec<(u16, u16)> = Vec::new();
                    for offset in 2..=span {
                        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                        if offset != span && seed % 100 >= percent {
                            continue;
                        }
                        let i = rx.cumulative.plus(offset).0 as usize % MAX_PIECES;
                        rx.occupied[i / 64] |= 1 << (i % 64);
                        let point = offset as u16;
                        if let Some((_, end)) = ranges.last_mut()
                            && *end + 1 == point
                        {
                            *end = point;
                        } else {
                            ranges.push((point, point));
                        }
                    }
                    for limit in [28, 32, 39, 80, MTU] {
                        let mut out = [0; MTU];
                        let n = rx.sack(&mut out[..limit], header);
                        let count = ranges.len().min((limit - 28) / 4);
                        assert_eq!(n, 28 + 4 * count);
                        assert_eq!(u16_at(&out, 24) as usize, count);
                        for (block, &range) in out[28..n].as_chunks::<4>().0.iter().zip(&ranges) {
                            assert_eq!((u16_at(block, 0), u16_at(block, 2)), range);
                        }
                    }
                }
            }
        }
    }
}
