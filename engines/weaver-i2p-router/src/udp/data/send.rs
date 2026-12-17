// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The send window tracks packet numbers, while the retransmission queue
//! stores only I2NP blocks. ACK information is regenerated at transmit time.

use std::{
    collections::{BTreeSet, VecDeque},
    sync::Arc,
};

use super::*;

const WINDOW: usize = 256;
const RETRIES: u8 = 5;
const MSS: usize = MIN_UDP;
const MIN_WINDOW: usize = 2 * MSS;
// Stable boundaries allow retransmission after a path MTU reduction.
const BODY: usize = MIN_UDP - OVERHEAD - 8;
const MAX_RTO: Duration = Duration::from_secs(16);

struct Piece {
    bytes: Vec<u8>,
    expires: Instant,
    wall_ms: u64,
    retries: u8,
    _charge: Arc<Charge>,
}

impl Piece {
    fn expired(&self, now: Instant, wall_ms: u64) -> bool {
        self.expires <= now || self.wall_ms <= wall_ms
    }
}

struct Sent {
    number: u32,
    fragment: Box<Piece>,
    size: usize,
    sent: Instant,
    due: Instant,
}

pub(super) struct Sender {
    next: u32,
    queued: VecDeque<Box<Piece>>,
    sent: Vec<Option<Box<Sent>>>,
    deadlines: BTreeSet<(Instant, u32)>,
    inflight: usize,
    window: usize,
    threshold: usize,
    recovery: u32,
    smoothed: Option<Duration>,
    variance: Duration,
    pub dropped: u64,
}

impl Sender {
    pub fn new(first: u32) -> Self {
        Self {
            next: first,
            queued: VecDeque::new(),
            sent: (0..WINDOW).map(|_| None).collect(),
            deadlines: BTreeSet::new(),
            inflight: 0,
            window: 10 * MSS,
            threshold: WINDOW * MSS,
            recovery: first,
            smoothed: None,
            variance: Duration::ZERO,
            dropped: 0,
        }
    }

    pub fn reduce(&mut self) {
        self.threshold = (self.window / 2).max(MIN_WINDOW);
        self.window = MIN_WINDOW;
        self.recovery = self.next;
    }

    pub fn due(&self) -> Option<Instant> {
        self.deadlines.first().map(|(at, _)| *at)
    }

    pub fn delay(&self) -> Duration {
        (self.smoothed.unwrap_or(Duration::from_millis(300)) / 6)
            .clamp(Duration::from_millis(10), Duration::from_millis(150))
    }

    pub fn queue(
        &mut self,
        budget: &Budget,
        msg: Message<'_>,
        bytes: &[u8],
        now: Instant,
        wall_ms: u64,
    ) -> Result<()> {
        let count = bytes.len().div_ceil(BODY);
        if self.queued.len() + self.deadlines.len() + count > WINDOW {
            return Err(Error::Full);
        }
        let charge = Arc::new(budget.charge(Class::Links, bytes.len() + count * 384)?);
        let deadline = weaver_i2p_proto::i2np::deadline_ms(msg.expiration_ms).saturating_add(1);
        let expires = now + Duration::from_millis(deadline.saturating_sub(wall_ms));
        let before = self.queued.len();
        // The receiver learns the total fragment count from the last one.
        for (i, chunk) in bytes.chunks(BODY).enumerate().rev() {
            let block = if count == 1 {
                Block::I2np(bytes)
            } else if i == 0 {
                Block::First(chunk)
            } else {
                Block::Follow {
                    id: msg.id,
                    number: i as u8,
                    last: i + 1 == count,
                    data: chunk,
                }
            };
            let Ok(bytes) = packet::encode(&[block]) else {
                self.queued.truncate(before);
                return Err(Error::Block);
            };
            self.queued.push_back(Box::new(Piece {
                bytes,
                expires,
                wall_ms: deadline,
                retries: 0,
                _charge: charge.clone(),
            }));
        }
        Ok(())
    }

    pub fn front(&self) -> Option<&[u8]> {
        let piece = self.queued.front()?;
        (self.inflight + piece.bytes.len() + OVERHEAD <= self.window)
            .then_some(piece.bytes.as_slice())
    }

    pub fn issue(&mut self, now: Instant) -> Result<u32> {
        let number = self.next;
        if number >= u32::MAX - WINDOW as u32 {
            return Err(Error::Exhausted);
        }
        // ACK-only and control packets consume sequence space too. Before
        // reusing a ring slot recover any still-unacknowledged data there.
        if let Some(old) = self.sent[number as usize % WINDOW].as_ref() {
            self.retry(old.number, now, 0, false)?;
        }
        self.next += 1;
        Ok(number)
    }

    pub fn rto(&self) -> Duration {
        self.smoothed
            .map_or(Duration::from_secs(1), |rtt| rtt + self.variance * 4)
            .clamp(Duration::from_secs(1), MAX_RTO)
    }

    pub fn reset_rtt(&mut self) {
        self.smoothed = None;
        self.variance = Duration::ZERO;
    }

    pub fn commit(&mut self, number: u32, now: Instant, size: usize) -> (bool, bool) {
        let fragment = self.queued.pop_front().expect("selected data packet");
        let delay = (self.rto() * (1 << fragment.retries)).min(MAX_RTO);
        let due = (now + delay).min(fragment.expires);
        let resent = fragment.retries > 0;
        self.deadlines.insert((due, number));
        self.inflight += size;
        self.sent[number as usize % WINDOW] = Some(Box::new(Sent {
            number,
            fragment,
            size,
            sent: now,
            due,
        }));
        (
            resent || self.queued.is_empty() || self.inflight * 3 >= self.window * 2,
            resent,
        )
    }

    fn take(&mut self, number: u32) -> Option<Box<Sent>> {
        let slot = &mut self.sent[number as usize % WINDOW];
        if slot.as_ref()?.number != number {
            return None;
        }
        let sent = slot.take()?;
        self.deadlines.remove(&(sent.due, number));
        self.inflight -= sent.size;
        Some(sent)
    }

    fn retry(&mut self, number: u32, now: Instant, wall_ms: u64, urgent: bool) -> Result<()> {
        let Some(sent) = self.take(number) else {
            return Ok(());
        };
        let mut fragment = sent.fragment;
        if fragment.expired(now, wall_ms) {
            self.dropped = self.dropped.saturating_add(1);
            return Ok(());
        }
        if fragment.retries >= RETRIES {
            self.dropped = self.dropped.saturating_add(1);
            return Err(Error::Timeout);
        }
        if number >= self.recovery {
            // Reduce once for a burst of losses in the same flight.
            self.threshold = (self.window / 2).max(MIN_WINDOW);
            self.window = self.threshold;
            self.recovery = self.next;
        }
        fragment.retries += 1;
        if urgent {
            self.queued.push_front(fragment);
        } else {
            self.queued.push_back(fragment);
        }
        Ok(())
    }

    pub fn expire(&mut self, now: Instant, wall_ms: u64) -> Result<()> {
        while let Some(&(at, number)) = self.deadlines.first() {
            if at > now {
                break;
            }
            self.retry(number, now, wall_ms, true)?;
        }
        while self.queued.front().is_some_and(|p| p.expired(now, wall_ms)) {
            self.queued.pop_front();
            self.dropped = self.dropped.saturating_add(1);
        }
        Ok(())
    }

    pub fn validate_ack(&self, through: u32, count: u8, ranges: &[u8]) -> Result<()> {
        if through >= self.next {
            return Err(Error::Block);
        }
        let _ranges = packet::ack_ranges(through, count, ranges).map_err(|_| Error::Block)?;
        Ok(())
    }

    pub fn acknowledge(
        &mut self,
        through: u32,
        count: u8,
        ranges: &[u8],
        now: Instant,
    ) -> Result<()> {
        let floor = self.next.saturating_sub(WINDOW as u32);
        let mut upper = through;
        let mut sample = None;
        for range in packet::ack_ranges(through, count, ranges).map_err(|_| Error::Block)? {
            if upper < floor {
                break;
            }
            // Only explicit gaps are NACKs. Packets below the last range
            // are neither acknowledged nor declared lost.
            for n in (range.end().saturating_add(1).max(floor))..=upper {
                if through - n >= 3 {
                    self.retry(n, now, 0, true)?;
                }
            }
            for n in ((*range.start()).max(floor)..=*range.end()).rev() {
                let Some(sent) = self.take(n) else { continue };
                if sample.is_none() {
                    sample = Some(now.saturating_duration_since(sent.sent).min(MAX_RTO));
                }
                if n >= self.recovery {
                    let increase = if self.window < self.threshold {
                        sent.size
                    } else {
                        (MSS * sent.size / self.window).max(1)
                    };
                    self.window = (self.window + increase).min(WINDOW * MSS);
                }
            }
            if *range.start() == 0 {
                break;
            }
            upper = *range.start() - 1;
        }
        if let Some(sample) = sample {
            if let Some(old) = self.smoothed {
                self.variance = (self.variance * 3 + old.abs_diff(sample)) / 4;
                self.smoothed = Some((old * 7 + sample) / 8);
            } else {
                self.smoothed = Some(sample);
                self.variance = sample / 2;
            }
        }
        Ok(())
    }
}
