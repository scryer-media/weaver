// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Sequence-indexed send and receive windows. A hole cannot alias a later
//! sequence, even if every packet after the hole was selectively ACKed.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use weaver_i2p_proto::streaming::Packet;

use super::{
    Error, Outbound, Result,
    pipe::{CHUNKS, Chunk, Mail},
};
use crate::budget::{Budget, Class};

pub(super) const WINDOW: usize = 512;

fn slot(n: u32) -> usize {
    n as usize % WINDOW
}

fn ring<T>() -> Vec<Option<Box<T>>> {
    (0..WINDOW).map(|_| None).collect()
}

struct Segment {
    chunk: Chunk,
    close: bool,
}

pub(super) struct Receive {
    slots: Vec<Option<Box<Segment>>>,
    bitmap: [u64; WINDOW / 64],
    next: u32,
    highest: u32,
    pub closed: bool,
    pub blocked: bool,
}

impl Receive {
    pub fn new() -> Self {
        Self {
            slots: ring(),
            bitmap: [0; WINDOW / 64],
            next: 0,
            highest: 0,
            closed: false,
            blocked: false,
        }
    }

    fn held(&self, seq: u32) -> bool {
        let i = slot(seq);
        self.bitmap[i / 64] & (1 << (i % 64)) != 0
    }

    /// True requests an immediate acknowledgement for a gap, duplicate,
    /// or end of stream. Never ACK a packet we couldn't afford to retain.
    pub fn insert(&mut self, packet: &Packet, budget: &Budget) -> Result<bool> {
        let seq = packet.seq;
        if self.closed || seq < self.next || seq - self.next >= WINDOW as u32 || self.held(seq) {
            return Ok(true);
        }
        if seq == u32::MAX {
            return Err(Error::Sequence);
        }
        let i = slot(seq);
        let charge = budget.charge(Class::Streams, packet.payload.len() + 128)?;
        self.slots[i] = Some(Box::new(Segment {
            chunk: Chunk {
                bytes: packet.payload.clone(),
                charge: Arc::new(charge),
            },
            close: packet.close,
        }));
        self.bitmap[i / 64] |= 1 << (i % 64);
        self.highest = self.highest.max(seq);
        Ok(seq != self.next || packet.syn || packet.close)
    }

    pub fn has_gaps(&self) -> bool {
        !self.blocked && !self.closed && self.next <= self.highest
    }

    /// Move contiguous chunks to the bounded application queue. Resume on
    /// the read-side wakeup when a slot becomes available.
    pub fn deliver(&mut self, mail: &Mail) -> bool {
        let before = self.next;
        let mut app = mail.lock();
        while !self.closed && self.held(self.next) && app.incoming.len() < CHUNKS {
            let i = slot(self.next);
            let segment = self.slots[i].take().unwrap();
            self.bitmap[i / 64] &= !(1 << (i % 64));
            self.next += 1;
            if !segment.chunk.bytes.is_empty() && !app.dropped {
                app.incoming.push_back(segment.chunk);
            }
            if segment.close {
                app.eof = true;
                self.closed = true;
            }
        }
        let full = app.incoming.len() == CHUNKS;
        let changed = full != self.blocked;
        self.blocked = full;
        if self.next != before {
            let reader = app.reader.take();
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

struct Sent {
    links: [Links; 2],
    message: Outbound,
    sent: Instant,
    // Repeated gap reports for the previous flight cannot establish
    // loss of its repair. Silence is handled by the retransmission timer.
    fast_from: u32,
    retries: u8,
    nacks: u8,
}

pub(super) struct SendWindow {
    slots: Vec<Option<Box<Sent>>>,
    base: u32,
    pub next: u32,
    pub delivered: u64,
    pub path_start: u32,
    count: usize,
    window: usize,
    threshold: usize,
    credits: usize,
    smoothed: Option<Duration>,
    variance: Duration,
    pub rto: Duration,
    order: [Order; 2],
    recovery: Option<(Instant, Duration)>,
    probe: Option<(u32, Instant)>,
    fast_recovery: bool,
    pause: Option<Instant>,
    pub finished: bool,
}

impl SendWindow {
    pub fn new() -> Self {
        Self {
            slots: ring(),
            base: 0,
            next: 0,
            delivered: 0,
            path_start: 1,
            count: 0,
            window: 10,
            threshold: WINDOW,
            credits: 0,
            smoothed: None,
            variance: Duration::ZERO,
            rto: Duration::from_secs(9),
            order: [Order::default(); 2],
            recovery: None,
            probe: None,
            fast_recovery: false,
            pause: None,
            finished: false,
        }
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
        self.slots[slot(self.next)] = Some(Box::new(Sent {
            links: [Links::default(); 2],
            message,
            sent: now,
            fast_from: 0,
            retries: 0,
            nacks: 0,
        }));
        self.enqueue(SENT, self.next);
        self.next += 1;
        self.count += 1;
        self.finished = close;
    }

    fn sample(&mut self, sample: Duration) {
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
        self.reset_rto(mean);
    }

    // Keep ACKs close enough to the sender's delivery clock to avoid
    // adding a fixed 50 ms to every short round trip. Leave a small
    // coalescing window even when a sample rounds down to zero.
    pub fn ack_delay(&self) -> Duration {
        self.smoothed.map_or(super::ACK_DELAY, |rtt| {
            (rtt / 4).clamp(Duration::from_millis(5), super::ACK_DELAY)
        })
    }

    fn reset_rto(&mut self, mean: Duration) {
        // A paced sender may have only one packet outstanding. Allow a
        // delayed ACK (up to 200 ms on i2pd) before declaring a timeout.
        self.rto =
            (mean + self.variance * 4).clamp(Duration::from_millis(250), Duration::from_secs(45));
    }

    pub fn acknowledge(&mut self, packet: &Packet, now: Instant) -> Result<()> {
        if let Some(ms) = packet.delay {
            match ms {
                0 => self.pause = None,
                60_000.. => self.pause = Some(now + Duration::from_millis(u64::from(ms))),
                _ => {}
            }
        }
        let Some(through) = packet.ack else {
            return Ok(());
        };
        if through >= self.next {
            return Err(Error::Sequence);
        }
        let base = self.base;
        // The ACK boundary itself can be listed as missing. Find the
        // highest sequence actually acknowledged, once per report.
        let mut highest = Some(through);
        for &gap in packet.nacks.iter().rev() {
            if highest != Some(gap) {
                break;
            }
            highest = gap.checked_sub(1);
        }
        let mut gaps = packet
            .nacks
            .iter()
            .copied()
            .filter(|&n| n >= base)
            .peekable();
        let mut sample = None;
        for seq in self.base..=through {
            let i = slot(seq);
            if gaps.next_if_eq(&seq).is_some() {
                if let Some(sent) = &mut self.slots[i]
                    && highest.is_some_and(|n| n >= sent.fast_from)
                {
                    sent.nacks = sent.nacks.saturating_add(1);
                    if sent.nacks == 2 {
                        self.enqueue(FAST, seq);
                    }
                }
                continue;
            }
            let Some(sent) = &self.slots[i] else {
                continue;
            };
            if sent.nacks >= 2 {
                self.unlink(FAST, seq);
                self.fast_recovery &= self.order[FAST].head.is_some();
            }
            self.unlink(SENT, seq);
            let sent = self.slots[i].take().unwrap();
            // Late ACKs still free their slots. They must not inflate
            // the rate learned by a replacement path.
            if seq >= self.path_start {
                self.delivered += super::pacing::cost(sent.message.data.len());
            }
            if sent.retries == 0 {
                sample = Some(now.saturating_duration_since(sent.sent));
            }
            self.count -= 1;
            self.credits += 1;
            if self.window < self.threshold || self.credits >= self.window {
                self.window = (self.window + 1).min(WINDOW);
                self.credits = 0;
            }
        }
        while self.base < self.next && self.slots[slot(self.base)].is_none() {
            self.base += 1;
        }
        if let Some(sample) = sample {
            self.sample(sample);
        }
        if self.empty()
            && self.recovery.take().is_some()
            && let Some(mean) = self.smoothed
        {
            // An ACK for a retransmission is ambiguous for RTT sampling.
            // Once the whole flight drains, the next one can use the
            // last unambiguous estimate instead of inheriting backoff.
            self.reset_rto(mean);
        }
        Ok(())
    }

    pub fn deadline(&self, now: Instant) -> Option<Instant> {
        let pause = self.pause.filter(|&until| until > now);
        if self.empty() {
            return pause;
        }
        let due = if self.order[FAST].head.is_none() {
            let seq = self.order[SENT].head.unwrap();
            let packet = self.slots[slot(seq)].as_ref().unwrap();
            let sent = packet.sent;
            let delay = self
                .recovery
                .filter(|&(at, _)| sent < at)
                .map_or(self.rto, |(_, rto)| rto);
            let due = sent + delay;
            self.probe
                .filter(|&(tail, _)| tail == seq && packet.nacks == 0)
                .map_or(due, |(_, until)| due.max(until))
        } else {
            now
        };
        Some(pause.map_or(due, |until| until.max(due)))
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
                    .is_some_and(|s| s.retries == 0 && s.nacks == 0)
            })
    }

    pub fn probed(&mut self, now: Instant) {
        self.probe = Some((self.base, now + self.rto));
    }

    pub fn repair(&self, now: Instant) -> Option<(usize, Instant, bool)> {
        let seq = self.order[FAST].head.or(self.order[SENT].head)?;
        let sent = self.slots[slot(seq)].as_ref().unwrap();
        (seq != 0 && self.deadline(now)? <= now).then_some((
            sent.message.data.len(),
            sent.sent,
            self.order[FAST].head.is_some(),
        ))
    }

    pub fn retransmit(&mut self, now: Instant) -> Result<Option<Outbound>> {
        if self.empty() || self.deadline(now).is_none_or(|when| when > now) {
            return Ok(None);
        }
        let fast = self.order[FAST].head;
        let seq = fast.or(self.order[SENT].head).unwrap();
        let sent = self.slots[slot(seq)].as_ref().unwrap();
        if sent.retries == 10 {
            return Err(Error::Timeout);
        }
        // Keep the old deadlines for the rest of this flight. Back off
        // once for its loss, even when packets were sent slightly apart.
        let timeout = fast.is_none() && self.recovery.is_none_or(|(at, _)| sent.sent >= at);
        if timeout || fast.is_some() && !self.fast_recovery {
            self.threshold = (self.window / 2).max(3);
            self.window = if timeout { 3 } else { self.threshold };
            self.credits = 0;
        }
        if timeout {
            self.recovery = Some((now, self.rto));
            self.rto = (self.rto * 2).min(Duration::from_secs(45));
        }
        if fast.is_some() {
            self.unlink(FAST, seq);
        }
        self.fast_recovery = self.order[FAST].head.is_some();
        self.unlink(SENT, seq);
        self.enqueue(SENT, seq);
        let sent = self.slots[slot(seq)].as_mut().unwrap();
        sent.retries += 1;
        sent.nacks = 0;
        sent.fast_from = self.next;
        sent.sent = now;
        Ok(Some(sent.message.clone()))
    }
}
