// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The send window tracks packet numbers, while the retransmission queue
//! stores only I2NP blocks. ACK information is regenerated at transmit time.

use std::{collections::VecDeque, sync::Arc};

use super::{
    assemble::{Counts, count},
    *,
};
use crate::driver::metrics::Ssu2Discard;

const ROW: usize = 16;
const WINDOW: usize = ROW * ROW;
const _: () = assert!(WINDOW == u8::MAX as usize + 1);
const RETRIES: u8 = 5;
const MSS: usize = MIN_UDP;
const MIN_WINDOW: usize = 2 * MSS;
// Stable boundaries allow retransmission after a path MTU reduction.
const BODY: usize = MIN_UDP - OVERHEAD - 8;
const MAX_RTO: Duration = Duration::from_secs(16);

/// The encoded fragments and their retained send-window entries.
pub(crate) const fn send_bytes(len: usize) -> usize {
    len + len.div_ceil(BODY) * 384
}

fn lane(priority: Priority) -> usize {
    match priority {
        Priority::Control | Priority::Own => 0,
        Priority::Build => 1,
        Priority::Transit => 2,
    }
}

struct Piece {
    bytes: Vec<u8>,
    priority: Priority,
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

// The ring holds the exact deadlines. Keep only the earliest slot of
// each row. Cancelling the winner checks at most 16 slots and 16 heads.
#[derive(Default)]
struct Deadlines {
    heads: [u8; ROW],
    occupied: u16,
    first: u8,
    count: u16,
}

impl Deadlines {
    fn key(sent: &[Option<Box<Sent>>], slot: u8) -> (Instant, u32) {
        let packet = sent[usize::from(slot)].as_ref().unwrap();
        (packet.due, packet.number)
    }

    fn first(&self, sent: &[Option<Box<Sent>>]) -> Option<(Instant, u32)> {
        (self.count != 0).then(|| Self::key(sent, self.first))
    }

    fn insert(&mut self, sent: &[Option<Box<Sent>>], number: u32) {
        let slot = number as u8;
        let row = usize::from(slot) / ROW;
        let key = Self::key(sent, slot);
        if self.occupied & (1 << row) == 0 || key < Self::key(sent, self.heads[row]) {
            self.heads[row] = slot;
            self.occupied |= 1 << row;
        }
        if self.count == 0 || key < Self::key(sent, self.first) {
            self.first = slot;
        }
        self.count += 1;
    }

    fn remove(&mut self, sent: &[Option<Box<Sent>>], number: u32) {
        let slot = number as u8;
        let row = usize::from(slot) / ROW;
        self.count -= 1;
        if self.heads[row] != slot {
            return;
        }
        let start = row * ROW;
        if let Some(next) = sent[start..start + ROW]
            .iter()
            .flatten()
            .min_by_key(|packet| (packet.due, packet.number))
        {
            self.heads[row] = next.number as u8;
        } else {
            self.occupied &= !(1 << row);
        }
        if self.first == slot && self.count != 0 {
            self.first = (0..ROW)
                .filter(|i| self.occupied & (1 << i) != 0)
                .map(|i| self.heads[i])
                .min_by_key(|&i| Self::key(sent, i))
                .unwrap();
        }
    }
}

pub(super) struct Sender {
    next: u32,
    queued: [VecDeque<Box<Piece>>; 3],
    transit_sent: usize,
    sent: Vec<Option<Box<Sent>>>,
    deadlines: Deadlines,
    inflight: usize,
    window: usize,
    threshold: usize,
    recovery: u32,
    smoothed: Option<Duration>,
    variance: Duration,
    counts: Arc<Counts>,
}

impl Sender {
    pub fn new(first: u32, counts: Arc<Counts>) -> Self {
        Self {
            next: first,
            queued: Default::default(),
            transit_sent: 0,
            sent: (0..WINDOW).map(|_| None).collect(),
            deadlines: Deadlines::default(),
            inflight: 0,
            window: 10 * MSS,
            threshold: WINDOW * MSS,
            recovery: first,
            smoothed: None,
            variance: Duration::ZERO,
            counts,
        }
    }

    pub fn reduce(&mut self) {
        self.threshold = (self.window / 2).max(MIN_WINDOW);
        self.window = MIN_WINDOW;
        self.recovery = self.next;
    }

    pub fn due(&self) -> Option<Instant> {
        self.deadlines.first(&self.sent).map(|(at, _)| at)
    }

    pub fn delay(&self) -> Duration {
        (self.smoothed.unwrap_or(Duration::from_millis(300)) / 6)
            .clamp(Duration::from_millis(10), Duration::from_millis(150))
    }

    pub fn queue(
        &mut self,
        reserve: impl FnOnce(Class, usize) -> Result<Charge>,
        msg: Message<'_>,
        bytes: &[u8],
        priority: Priority,
        now: Instant,
        wall_ms: u64,
    ) -> Result<()> {
        let count = bytes.len().div_ceil(BODY);
        // Reserve admission for local work even when no ACK ever arrives
        // for transit. One full 65,535-byte message fits in a quarter ring.
        let transit = priority.relayed();
        let forwarded = self.queued[1].len() + self.queued[2].len();
        if self.queued[0].len() + forwarded + usize::from(self.deadlines.count) + count > WINDOW
            || (transit && forwarded + self.transit_sent + count > WINDOW / 4)
        {
            return Err(Error::Full);
        }
        let class = if transit { Class::Relay } else { Class::Links };
        // A full window leaves the port's reservation intact for its retry.
        let charge = Arc::new(reserve(class, send_bytes(bytes.len()))?);
        let deadline = weaver_i2p_proto::i2np::deadline_ms(msg.expiration_ms).saturating_add(1);
        let expires = now + Duration::from_millis(deadline.saturating_sub(wall_ms));
        let queue = &mut self.queued[lane(priority)];
        let before = queue.len();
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
                queue.truncate(before);
                return Err(Error::Block);
            };
            queue.push_back(Box::new(Piece {
                bytes,
                priority,
                expires,
                wall_ms: deadline,
                retries: 0,
                _charge: charge.clone(),
            }));
        }
        Ok(())
    }

    pub fn front(&self) -> Option<(&[u8], Priority)> {
        let piece = self.queued.iter().find_map(VecDeque::front)?;
        // Even at the two-packet congestion floor retain one full packet
        // for a local send. A transit retry stays behind local traffic.
        let reserve = if piece.priority.relayed() { MSS } else { 0 };
        (self.inflight + piece.bytes.len() + OVERHEAD + reserve <= self.window)
            .then_some((&piece.bytes, piece.priority))
    }

    pub fn shed_transit(&mut self) {
        for queue in &mut self.queued[1..] {
            count(&self.counts, Ssu2Discard::SendShed, queue.len());
            queue.clear();
        }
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

    pub fn commit(
        &mut self,
        number: u32,
        now: Instant,
        size: usize,
        priority: Priority,
    ) -> (bool, bool) {
        let fragment = self.queued[lane(priority)]
            .pop_front()
            .expect("selected data packet");
        self.transit_sent += usize::from(priority.relayed());
        let delay = (self.rto() * (1 << fragment.retries)).min(MAX_RTO);
        let due = (now + delay).min(fragment.expires);
        let resent = fragment.retries > 0;
        self.inflight += size;
        self.sent[number as usize % WINDOW] = Some(Box::new(Sent {
            number,
            fragment,
            size,
            sent: now,
            due,
        }));
        self.deadlines.insert(&self.sent, number);
        (
            resent
                || self.queued[lane(priority)].is_empty()
                || self.inflight * 3 >= self.window * 2,
            resent,
        )
    }

    fn take(&mut self, number: u32) -> Option<Box<Sent>> {
        let slot = &mut self.sent[number as usize % WINDOW];
        if slot.as_ref()?.number != number {
            return None;
        }
        let sent = slot.take()?;
        self.deadlines.remove(&self.sent, number);
        self.inflight -= sent.size;
        self.transit_sent -= usize::from(sent.fragment.priority.relayed());
        Some(sent)
    }

    fn retry(&mut self, number: u32, now: Instant, wall_ms: u64, urgent: bool) -> Result<()> {
        let Some(sent) = self.take(number) else {
            return Ok(());
        };
        let mut fragment = sent.fragment;
        if fragment.expired(now, wall_ms) {
            count(&self.counts, Ssu2Discard::RetryExpired, 1);
            return Ok(());
        }
        if fragment.retries >= RETRIES {
            count(&self.counts, Ssu2Discard::RetriesExhausted, 1);
            if fragment.priority.relayed() {
                return Ok(());
            }
            return Err(Error::Timeout);
        }
        if number >= self.recovery {
            // Reduce once for a burst of losses in the same flight.
            self.threshold = (self.window / 2).max(MIN_WINDOW);
            self.window = self.threshold;
            self.recovery = self.next;
        }
        fragment.retries += 1;
        let queue = &mut self.queued[lane(fragment.priority)];
        if urgent {
            queue.push_front(fragment);
        } else {
            queue.push_back(fragment);
        }
        Ok(())
    }

    pub fn expire(&mut self, now: Instant, wall_ms: u64) -> Result<()> {
        while let Some((at, number)) = self.deadlines.first(&self.sent) {
            if at > now {
                break;
            }
            self.retry(number, now, wall_ms, true)?;
        }
        for queue in &mut self.queued {
            while queue.front().is_some_and(|p| p.expired(now, wall_ms)) {
                queue.pop_front();
                count(&self.counts, Ssu2Discard::SendExpired, 1);
            }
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
        wall_ms: u64,
    ) -> Result<()> {
        let floor = self.next.saturating_sub(WINDOW as u32);
        let mut failed = None;
        let mut upper = through;
        let mut sample = None;
        for range in packet::ack_ranges(through, count, ranges).map_err(|_| Error::Block)? {
            if upper < floor {
                break;
            }
            // Only explicit gaps are NACKs. Packets below the last range
            // are neither acknowledged nor declared lost.
            for n in (range.end().saturating_add(1).max(floor))..=upper {
                if through - n >= 3
                    && let Err(reason) = self.retry(n, now, wall_ms, true)
                {
                    failed.get_or_insert(reason);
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
        // The whole ACK is applied before a message out of retries is reported.
        failed.map_or(Ok(()), Err)
    }
}

#[test]
fn packet_ring_finds_the_earliest_deadline_under_ack_expiry_and_slot_reuse() {
    let start = Instant::now();
    let budget = Budget::new(64).unwrap();
    let charge = Arc::new(budget.charge(Class::Links, 4096).unwrap());
    let mut sender = Sender::new(0, Fragments::default().counts());
    let mut random = 0x8f91_2b5d_u32;
    for number in 0..16_384u32 {
        random = random.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        for old in [number.checked_sub(256), number.checked_sub(random >> 24)] {
            if let Some(old) = old {
                sender.take(old);
            }
        }
        let due = start + Duration::from_millis(u64::from((random >> 8) & 31));
        sender.queued[0].push_back(Box::new(Piece {
            bytes: vec![1],
            priority: Priority::Own,
            expires: due,
            wall_ms: 1,
            retries: 0,
            _charge: charge.clone(),
        }));
        sender.commit(number, start, 1, Priority::Own);
        let held = || sender.sent.iter().flatten();
        assert_eq!(
            sender.deadlines.first(&sender.sent),
            held().map(|packet| (packet.due, packet.number)).min()
        );
        assert_eq!(usize::from(sender.deadlines.count), held().count());
    }
    let mut last = None;
    while let Some(pair) = sender.deadlines.first(&sender.sent) {
        assert!(last.replace(pair) < Some(pair));
        sender.take(pair.1).unwrap();
    }
    assert!(sender.sent.iter().all(Option::is_none));
    assert_eq!(sender.due(), None);
    assert_eq!(sender.inflight, 0);
}
