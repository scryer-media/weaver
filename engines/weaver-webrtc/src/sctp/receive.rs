// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The cumulative TSN advances as pieces become deliverable. A message
//! boundary never holds up the stream reader, even with a closed window.

use super::{Duration, Instant, MAX_PIECES, MAX_WINDOW, MIN_GRANT, MTU, Tsn, wire::*};
use bytes::{Bytes, BytesMut};
use std::collections::VecDeque;

const BUFFER: usize = 1600;
const ACK_DELAY: Duration = Duration::from_millis(20);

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

    // Count a run starting at the next logical bit, crossing both word and
    // TSN wrap boundaries. At most 64 words plus the encoded gap blocks.
    fn run(&self, offset: usize, mut length: usize, present: bool) -> usize {
        let mut n = 0;
        while length > 0 {
            let i = self.cumulative.plus(offset + n).0 as usize % MAX_PIECES;
            let word = self.occupied[i / 64];
            let bits = if present { !word } else { word };
            let take = (64 - i % 64).min(length);
            let same = ((bits >> (i % 64)).trailing_zeros() as usize).min(take);
            n += same;
            if same < take {
                break;
            }
            length -= take;
        }
        n
    }

    pub fn sack(&mut self, out: &mut [u8], header: Header) -> usize {
        put32(out, 16, self.cumulative.0);
        put32(out, 20, self.advertise() as u32);
        let mut offset = 1;
        let mut n = 28;
        while offset <= self.ahead.len() && n + 4 <= out.len() {
            offset += self.run(offset, self.ahead.len() + 1 - offset, false);
            if offset > self.ahead.len() {
                break;
            }
            let len = self.run(offset, self.ahead.len() + 1 - offset, true);
            put16(out, n, offset as u16);
            put16(out, n + 2, (offset + len - 1) as u16);
            offset += len;
            n += 4;
        }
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
