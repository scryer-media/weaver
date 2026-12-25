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

use weaver_i2p_proto::streaming::{HOLE_SPAN, Holes, Nacks, Packet};

use super::{
    Error, Outbound, Result,
    pipe::{Chunk, Mail},
};
use crate::budget::{Budget, Charge, Class};

/// The slots of a send window.
pub(super) const WINDOW: usize = 512;
/// The sequences taken past the one next in order: three of i2pd's
/// 512-packet windows, as its own receiver takes (`m_MaxWindowSize*3`,
/// Streaming.cpp:351). Its sender counts a window in packets not
/// acknowledged, so selective ACKs let it run on well past a hole that has
/// not closed (Streaming.cpp:777-835).
pub(super) const RECEIVE_SPAN: usize = 3 * 512;
// The holes go out as a copy of the receive bitmap's span, in whole words.
const _: () = assert!(RECEIVE_SPAN <= HOLE_SPAN && RECEIVE_SPAN.is_multiple_of(64));
/// The sequences a peer accepts past its lowest missing one unless it is
/// known to take more: Java's `Connection.MAX_WINDOW_SIZE` (128), past
/// which `MessageInputStream.canAccept` drops a packet.
pub(super) const SPAN: u32 = 128;
/// The span of a peer that writes 9 in its SYN: the ring. i2pd keeps a
/// packet up to three of its 512-packet windows past its in-order point
/// (`m_MaxWindowSize*3`, Streaming.cpp:351), but see `WIDE_MISSING`.
pub(super) const WIDE_SPAN: u32 = WINDOW as u32;
/// i2pd drops a packet when 256 or more sequences up to and including it
/// are missing (Streaming.cpp:356-379, and 1323-1328 for its ACK). Every
/// missing sequence is one this side has not seen acknowledged, so while
/// the peer reports a hole a wide stream holds fewer than this many
/// unacknowledged packets before it sends another.
const WIDE_MISSING: usize = 255;
const PACKET: u64 = super::pacing::PACKET;

/// The span a peer accepts, read from the resend delay byte of its SYN.
/// i2pd writes its timer in seconds, 9 until a round trip is measured
/// (`INITIAL_RTO`, Streaming.h; `packet[size] = m_RTO/1000`, Streaming.cpp),
/// and Java its resend delay, 1 second by default
/// (`i2p.streaming.initialResendDelay`, ConnectionOptions.java). Weaver
/// writes its own 9-second timer and accepts `WINDOW`.
pub(super) fn span_for(resend_delay: u8) -> u32 {
    if resend_delay == 9 { WIDE_SPAN } else { SPAN }
}
const INITIAL_RTO: Duration = Duration::from_secs(9);
const MIN_RTO: Duration = Duration::from_millis(100);
const MAX_RTO: Duration = Duration::from_secs(45);
/// The most a timeout doubles the timer to, unless the measured timer is
/// already longer. i2pd brings its timer back to 9 s at every timeout and
/// gives up after ten (`HandleResendTimer`, Streaming.cpp:1818-1849), about
/// 90 s; Java probes a stream silent for 90 s (`DEFAULT_INACTIVITY_TIMEOUT`,
/// ConnectionOptions.java:143). Every timeout moves the stream to its next
/// path, where a longer wait buys nothing.
pub(super) const MAX_BACKOFF: Duration = INITIAL_RTO;
/// The repairs the timer sends unanswered: from its firing, or from the
/// last ACK that took new data, whichever is later. The rest of the flight
/// waits for that ACK or the next firing. Java sends up to 16 per firing
/// (`MAX_RTX`, Connection.java:127,1536) and i2pd one
/// (`m_NumPacketsToSend = 1`, Streaming.cpp:1828). Each repair is a garlic
/// message and spends a tag the peer has not seen. Ten firings unanswered
/// end the stream, so it sends at most 160 repairs into silence: half
/// Java's 320-tag look-ahead (`MAX_RCV_WINDOW_ES`, RatchetSKM.java:1013),
/// a fifth of i2pd's 800 (ECIESX25519AEADRatchetSession.h:41).
const BURST: u8 = 16;
/// Sends of one packet, and timer firings with no new data acknowledged,
/// before the stream ends: i2pd's `MAX_NUM_RESEND_ATTEMPTS` (Streaming.h:59),
/// which it counts per stream and clears on any ACK (Streaming.cpp:957).
/// Java ends a stream past 8 sends of one packet (`DEFAULT_MAX_SENDS`,
/// ConnectionOptions.java:134).
const MAX_RESENDS: u8 = 10;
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
pub(super) const CHOKE_DELAY: u16 = 60_000;
/// The choke only Java sends (`Packet.SEND_DELAY_CHOKE`); i2pd reads it as
/// a Java peer (`DELAY_CHOKING_JAVA`, Streaming.h). A stream given the wide
/// span narrows to `SPAN` on it for good.
const JAVA_CHOKE_DELAY: u16 = 61_000;
/// The choke i2pd's receiver sends for a packet it dropped
/// (`DELAY_CHOKING_2`, Streaming.h:78, Streaming.cpp:351-379, 1363). Its
/// sender then sends nothing new and resends from its oldest packet, each
/// one a full resend timer after it was last sent, its window unchanged
/// (Streaming.cpp:500-504, 1871-1888).
const DROP_CHOKE_DELAY: u16 = 65_535;
/// The most holes one ACK lists: its count is one byte.
const LISTED: u32 = 255;

/// Why this side holds the peer's fresh data back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Choke {
    /// The reader has left [`UNREAD_BOUND`] unread, or the destination's
    /// streams hold its share.
    ReaderFull,
    /// A packet arrived [`RECEIVE_SPAN`] or more past the one next in
    /// order and was dropped.
    Dropped,
}

impl Choke {
    /// The delay option that states it. Java recognizes a choke above 60 s
    /// (`MIN_DELAY_CHOKE`, Packet.java:192) and i2pd from 60 s on. The exact
    /// value 61 s also identifies a Java peer to i2pd and changes its limits.
    /// On a drop i2pd's sender keeps its window, and on 60001 cuts it to 3
    /// packets (Streaming.cpp:500-524).
    pub fn delay(self) -> u16 {
        match self {
            Self::ReaderFull => CHOKE_DELAY + 1,
            Self::Dropped => DROP_CHOKE_DELAY,
        }
    }
}

fn slot(seq: u32, slots: usize) -> usize {
    seq as usize % slots
}

/// Bytes of the slot table of a window of `slots`.
pub(super) const fn table_bytes(slots: usize) -> usize {
    slots * size_of::<Option<Box<()>>>()
}

/// Packets by sequence. The `N` slots exist only while the window holds a
/// packet: its owner charges them with `reserve` before the first is put
/// and `release` frees them once the last is gone. A window used without a
/// budget, as its own tests do, allocates them uncharged.
struct Table<T, const N: usize> {
    slots: Vec<Option<Box<T>>>,
    charge: Option<Charge>,
}

impl<T, const N: usize> Default for Table<T, N> {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            charge: None,
        }
    }
}

impl<T, const N: usize> Table<T, N> {
    fn ring() -> Vec<Option<Box<T>>> {
        (0..N).map(|_| None).collect()
    }

    fn get(&self, seq: u32) -> Option<&T> {
        self.slots.get(slot(seq, N))?.as_deref()
    }

    fn get_mut(&mut self, seq: u32) -> Option<&mut T> {
        self.slots.get_mut(slot(seq, N))?.as_deref_mut()
    }

    fn take(&mut self, seq: u32) -> Option<Box<T>> {
        self.slots.get_mut(slot(seq, N))?.take()
    }

    fn put(&mut self, seq: u32, value: Box<T>) {
        if self.slots.is_empty() {
            self.slots = Self::ring();
        }
        self.slots[slot(seq, N)] = Some(value);
    }

    fn allocated(&self) -> bool {
        !self.slots.is_empty()
    }

    fn reserve(&mut self, budget: &Budget) -> std::result::Result<(), crate::budget::Error> {
        if self.charge.is_none() {
            self.charge = Some(budget.charge(Class::Streams, table_bytes(N))?);
        }
        if self.slots.is_empty() {
            self.slots = Self::ring();
        }
        Ok(())
    }

    fn release(&mut self) {
        debug_assert!(self.slots.iter().all(Option::is_none));
        self.slots = Vec::new();
        self.charge = None;
    }
}

/// One bit per ring slot, in `W` words.
#[derive(Clone)]
struct Bits<const W: usize>([u64; W]);

impl<const W: usize> Default for Bits<W> {
    fn default() -> Self {
        Self([0; W])
    }
}

impl<const W: usize> Bits<W> {
    fn get(&self, seq: u32) -> bool {
        let i = slot(seq, W * 64);
        self.0[i / 64] & (1 << (i % 64)) != 0
    }

    fn set(&mut self, seq: u32, on: bool) {
        let i = slot(seq, W * 64);
        let bit = 1u64 << (i % 64);
        if on {
            self.0[i / 64] |= bit;
        } else {
            self.0[i / 64] &= !bit;
        }
    }

    /// The `n`th sequence, from zero, in `from..=to` whose bit is `on`, a
    /// word at a time.
    fn nth(&self, on: bool, from: u32, to: u32, mut n: u32) -> Option<u32> {
        let mut seq = from;
        while seq <= to {
            let i = slot(seq, W * 64);
            let shift = i % 64;
            let take = ((64 - shift) as u32).min(to - seq + 1);
            let word = self.0[i / 64] >> shift;
            let mut word = if on { word } else { !word };
            if take < 64 {
                word &= (1u64 << take) - 1;
            }
            let count = word.count_ones();
            if n < count {
                for _ in 0..n {
                    word &= word - 1;
                }
                return Some(seq + word.trailing_zeros());
            }
            n -= count;
            seq += take;
        }
        None
    }

    /// The missing sequences of the `len` from `from` on, as a copy of
    /// their bits. The span is no longer than the ring.
    fn holes(&self, from: u32, len: usize) -> Holes {
        let mut bits = [0; HOLE_SPAN / 64];
        for (k, word) in bits.iter_mut().enumerate().take(len.div_ceil(64)) {
            *word = self.word_at(from.wrapping_add(64 * k as u32));
        }
        Holes::new(from, len, bits)
    }

    /// The 64 bits from `seq` on, bit `i` for `seq + i`, across the ring's
    /// end.
    fn word_at(&self, seq: u32) -> u64 {
        let i = slot(seq, W * 64);
        let (word, shift) = (i / 64, i % 64);
        let low = self.0[word] >> shift;
        if shift == 0 {
            low
        } else {
            low | self.0[(word + 1) % self.0.len()] << (64 - shift)
        }
    }

    /// The lowest sequence in `from..=to` whose bit is set, a word at a time.
    fn first(&self, from: u32, to: u32) -> Option<u32> {
        let mut seq = from;
        while seq <= to {
            let i = slot(seq, W * 64);
            let shift = i % 64;
            let take = ((64 - shift) as u32).min(to - seq + 1);
            let mut word = self.0[i / 64] >> shift;
            if take < 64 {
                word &= (1u64 << take) - 1;
            }
            if word != 0 {
                return Some(seq + word.trailing_zeros());
            }
            seq += take;
        }
        None
    }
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

/// Bytes of one reserve slot: the largest packet a stream retains.
pub(super) const PACKET_BYTES: usize = super::wire::MAX_PACKET + RECEIVE_OVERHEAD;
/// Reserve slots per address.
pub(super) const RESERVE_SLOTS: usize = 8;

/// Packets an address's streams may take next in order when the budget
/// refuses them, so a reader waiting on one stream is not starved by
/// unread data on the others. Each slot is one packet's charge, free while
/// only the reserve holds it; a stream holds at most one until its reader
/// takes that packet. Charged to Control when the address's first stream
/// joins and given back when its last leaves, so the Streams class holds
/// only what streams hold.
#[derive(Default)]
pub(super) struct Reserve(Box<[Arc<Charge>]>);

impl Reserve {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn new(budget: &Budget) -> Result<Self> {
        (0..RESERVE_SLOTS)
            .map(|_| Ok(Arc::new(budget.charge(Class::Control, PACKET_BYTES)?)))
            .collect::<Result<_>>()
            .map(Self)
    }

    fn take(&self) -> Option<Arc<Charge>> {
        self.0
            .iter()
            .find(|slot| Arc::strong_count(slot) == 1)
            .cloned()
    }
}

/// Charged bytes one stream holds ahead of a hole: the receive span in full
/// packets. A packet past it is dropped unacknowledged. A reader that left
/// [`UNREAD_BOUND`] is no longer full once no more than half of this is
/// unread.
pub(super) const RECEIVE_BOUND: usize = RECEIVE_SPAN * (super::MTU + RECEIVE_OVERHEAD);
/// Charged bytes received in order and not yet read that choke the peer.
/// More than the span a closed hole can release at once, which the
/// reader has had no turn to read and must not read as a slow reader: i2pd
/// too keeps its unread limit above its window (Streaming.cpp:273).
const UNREAD_BOUND: usize = RECEIVE_BOUND + RECEIVE_BOUND / 2;
/// Charged bytes one stream holds in all, unread and ahead of a hole.
/// From [`UNREAD_BOUND`] up to it, what a peer sends on through a choke is
/// still taken.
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
    // Packets ahead of a hole, and those next in order while there is one.
    slots: Table<Segment, RECEIVE_SPAN>,
    // The packet next in order while no hole holds the table.
    head: Option<Box<Segment>>,
    // Held by the stream's packet taken next in order, until its reader
    // takes it. While free, the next such packet may use a reserve slot
    // and passes the stream's ceilings.
    progress: Arc<()>,
    reserve: Arc<Reserve>,
    bitmap: Bits<{ RECEIVE_SPAN / 64 }>,
    next: u32,
    highest: u32,
    // The highest sequence dropped for lying past the span.
    refused: Option<u32>,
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
    /// Payload bytes taken, each sequence once.
    pub taken: u64,
}

impl Drop for Receive {
    fn drop(&mut self) {
        self.peer_held.fetch_sub(self.counted, Ordering::Relaxed);
    }
}

impl Receive {
    /// `peer_held` is shared by every stream to the same destination.
    pub fn new(budget: &Budget, reserve: Arc<Reserve>, peer_held: Arc<AtomicUsize>) -> Self {
        Self {
            slots: Table::default(),
            head: None,
            progress: Arc::default(),
            reserve,
            bitmap: Bits::default(),
            next: 0,
            highest: 0,
            refused: None,
            ahead: 0,
            queued: 0,
            counted: 0,
            peer_hold: destination_hold(budget),
            peer_held,
            closed: false,
            blocked: false,
            taken: 0,
        }
    }

    pub fn peer_held(&self) -> &Arc<AtomicUsize> {
        &self.peer_held
    }

    fn cost(payload: &[u8]) -> usize {
        payload.len() + RECEIVE_OVERHEAD
    }

    fn held(&self, seq: u32) -> bool {
        self.bitmap.get(seq)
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
        if self.past_span(seq) {
            self.refused = self.refused.max(Some(seq));
            return Ok(true);
        }
        if seq < self.next || self.held(seq) {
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
        // Any but the reserved packet is refused past the stream's ceiling
        // or twice the destination's share. One ahead of a hole is also
        // refused past the bound on those alone, whatever is unread, or
        // past the share. No refused packet is acknowledged, so the sender
        // repairs it.
        if !reserved && (held > RECEIVE_CEILING || peer > self.peer_hold * 2)
            || ahead && (self.ahead + cost > RECEIVE_BOUND || peer > self.peer_hold)
        {
            return Err(Error::Held);
        }
        // Out-of-order packets or two full send windows can otherwise
        // consume the last byte needed to make either side readable.
        // Only the receiver creates references. A partially read chunk
        // keeps its slot until the application releases its final byte.
        let charge = match budget.charge(Class::Streams, cost) {
            Ok(charge) => Arc::new(charge),
            Err(refused) => match reserved.then(|| self.reserve.take()).flatten() {
                Some(slot) => slot,
                None => return Err(refused.into()),
            },
        };
        if ahead && !self.slots.allocated() {
            self.slots.reserve(budget)?;
            if let Some(head) = self.head.take() {
                self.slots.put(self.next, head);
            }
        }
        if ahead {
            self.ahead += cost;
            self.counted += cost;
            self.peer_held.fetch_add(cost, Ordering::Relaxed);
        }
        let segment = Box::new(Segment {
            chunk: Chunk {
                bytes: packet.payload.clone(),
                charge,
                _progress: reserved.then(|| self.progress.clone()),
            },
            close: packet.close,
            ahead,
        });
        if self.slots.allocated() {
            self.slots.put(seq, segment);
        } else {
            self.head = Some(segment);
        }
        self.bitmap.set(seq, true);
        self.highest = self.highest.max(seq);
        self.taken += packet.payload.len() as u64;
        Ok(seq != self.next || packet.syn || packet.close)
    }

    /// Why the peer must send nothing new, if it must not: a full reader
    /// first, then a dropped packet, as i2pd orders its own
    /// (Streaming.cpp:1361-1366). A drop holds until the hole that caused
    /// it closes to within the span.
    ///
    /// More holes than one ACK lists are no choke. The ACK stops short of
    /// the first it cannot list ([`Self::ack`]), so the peer resends the
    /// listed ones a resend timer after it sent them and holds what is
    /// past them as unacknowledged. A choke for them puts i2pd's sender on
    /// its timeout path instead: it resets its timer to 9 s, doubles it
    /// each pass and changes tunnels (Streaming.cpp:1893-1935).
    pub fn choke(&self) -> Option<Choke> {
        if self.blocked {
            Some(Choke::ReaderFull)
        } else if self.closed {
            None
        } else if self.refused.is_some_and(|seq| self.past_span(seq)) {
            Some(Choke::Dropped)
        } else {
            None
        }
    }

    fn past_span(&self, seq: u32) -> bool {
        seq.checked_sub(self.next)
            .is_some_and(|ahead| ahead >= RECEIVE_SPAN as u32)
    }

    /// The lowest hole one ACK has no room to list.
    fn unlisted(&self) -> Option<u32> {
        self.bitmap.nth(false, self.next, self.highest, LISTED)
    }

    /// A full reader names its holes too, beside its choke, as i2pd
    /// (Streaming.cpp:1295-1370) and Java (MessageInputStream.java:222-232)
    /// do: a sender resends what it is not told arrived.
    pub fn has_gaps(&self) -> bool {
        !self.closed && self.next <= self.highest
    }

    /// The sequence next in order.
    pub fn next(&self) -> u32 {
        self.next
    }

    /// The sequence after the newest packet held or delivered. A packet
    /// past it opens a hole.
    pub fn frontier(&self) -> u32 {
        if self.next > self.highest {
            self.next
        } else {
            self.highest + 1
        }
    }

    /// Move contiguous chunks to the application queue as they arrive, so
    /// the ACK covers what is received, not what is read. The queue
    /// chokes the peer at [`UNREAD_BOUND`]; the read-side wakeup rechecks
    /// it.
    pub fn deliver(&mut self, mail: &Mail) -> bool {
        let before = self.next;
        let mut app = mail.lock();
        while !self.closed && self.held(self.next) {
            let segment = self
                .slots
                .take(self.next)
                .or_else(|| self.head.take())
                .unwrap();
            self.bitmap.set(self.next, false);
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
        if self.ahead == 0 && self.slots.allocated() {
            self.slots.release();
        }
        // Data ahead of a hole waits for its sender, not for the reader, so
        // the stream's own bound counts only what is unread. The
        // destination's share is about memory and counts both; it chokes
        // only a stream that holds data, so its own reads reopen it.
        let peer = self.peer_held.load(Ordering::Relaxed);
        let full = self.queued >= UNREAD_BOUND
            || held > 0 && peer >= self.peer_hold
            || self.blocked
                && !self.closed
                && (self.queued > RECEIVE_BOUND / 2 || held > 0 && peer > self.peer_hold / 2);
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

    /// The ACK through and the holes up to it, as many as one ACK lists,
    /// lowest first. With more, the ACK stops just short of the first that
    /// does not fit and may name its own last sequence missing: i2pd
    /// (Streaming.cpp:791-812) and Java (Connection.java:531-552) take a
    /// listed sequence as missing wherever the ACK ends. Read a word of the
    /// bitmap at a time; the holes are a copy of its span, listed only as
    /// the packet is encoded.
    pub fn ack(&self, selective: bool) -> (Option<u32>, Nacks) {
        // Nothing is held past `next` until a packet arrives there.
        if !selective || !self.has_gaps() || !self.held(self.highest) {
            return (self.next.checked_sub(1), Nacks::default());
        }
        let through = self.unlisted().map_or(self.highest, |hole| hole - 1);
        let span = (through - self.next + 1) as usize;
        let holes = self.bitmap.holes(self.next, span);
        (Some(through), Nacks::Holes(Box::new(holes)))
    }
}

// Slots cannot be reused until every earlier packet is acknowledged.
// Link the existing slots in transmit order and, separately, in the order
// they were found lost. Selective ACKs unlink arbitrary slots in constant time.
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

/// Why a packet is sent again.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Cause {
    /// The retransmission timer ran out on the oldest packet in flight.
    Timeout,
    /// The peer named it missing, and a packet sent later than it reached
    /// the peer more than the reordering window after it.
    Lost,
    /// Nothing was heard for the tail-probe bound after the last send.
    /// The packet is sent to draw an ACK, not because it is lost.
    TailProbe,
}

/// What the peer's reports say of a packet in flight.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mark {
    Unreported,
    /// Named missing; lost once the reordering window has passed.
    Missing,
    /// Lost and waiting for its repair.
    Lost,
}

#[derive(Clone, Copy)]
pub(super) struct Repair {
    pub bytes: usize,
    pub cause: Cause,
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
    // Why the pending transmission is a repeat, while it waits.
    cause: Option<Cause>,
    // Position of the last transmission in the stream's transmit order.
    order: u64,
    retries: u8,
    mark: Mark,
    // Counted in the window's bytes in flight: queued for its first
    // transmission, or sent and neither acknowledged, lost nor taken back
    // for a repair.
    counted: bool,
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
    // The packet whose timeout began the recovery and its first
    // transmission. A report naming it missing proves the loss.
    head: u32,
    original: Instant,
    lost: bool,
}

/// The retransmission timer's firings and the repairs they sent.
#[derive(Clone, Copy, Default)]
struct Timer {
    // When the timer last fired. A packet sent since then that times out
    // fires it again.
    fired: Option<Instant>,
    // The firing, or the later ACK that took new data, the count runs from.
    since: Option<Instant>,
    // Repairs sent on the timer since then.
    sent: u8,
    // Firings in a row with no new data acknowledged.
    firings: u8,
}

/// How long the shortest round trip stays the floor for early ACKs.
/// Tunnels on either side rotate within ten minutes; a slower minimum must
/// not hold a stream's growth back once the peer has moved.
const MIN_RTT_WINDOW: Duration = Duration::from_secs(10);
const MAX_ACK_DELAY: Duration = Duration::from_millis(200);
/// Java's `IMMEDIATE_ACK_DELAY` (ConnectionPacketHandler.java:34).
const MAX_FOLLOW: Duration = Duration::from_millis(120);
/// The shortest wait before a tail probe: a timer tick, as Linux's.
const MIN_PROBE_WAIT: Duration = Duration::from_millis(10);

/// The newest transmission the peer has acknowledged, and its round trip.
/// A packet named missing that was sent before it is lost once that round
/// trip and the reordering window have passed since its own send.
#[derive(Clone, Copy)]
struct Newest {
    // Transmit order, which also orders sends made at one instant.
    order: u64,
    rtt: Duration,
}

/// What the sender met since the stream last took these.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub(super) struct Signals {
    pub timeouts: u32,
    pub lost_time: u32,
    pub lost_tail: u32,
    pub tail_probes: u32,
    pub chokes: u32,
}

pub(super) struct SendWindow {
    pub signals: Signals,
    slots: Table<Sent, WINDOW>,
    base: u32,
    pub next: u32,
    pub delivered: u64,
    pub migrated_acks: u32,
    // Timeouts shown to be early and undone.
    pub undone: u32,
    // The latest send among the packets the last ACK newly acknowledged,
    // and the round trip it measured.
    pub newest_acked: Option<Instant>,
    pub rtt_sample: Option<Duration>,
    path_start: u32,
    path: Generations,
    count: usize,
    // Bytes in flight, in `pacing::cost` units, and the most the path
    // controller lets the stream hold.
    flight: u64,
    cap: u64,
    // The cap holds the stream until then, and whether its path is silent.
    cap_wake: Option<(Instant, bool)>,
    /// How far past the lowest unacknowledged sequence the peer accepts.
    pub span: u32,
    // The wide span is trusted once a report covers a sequence `SPAN` or
    // more past a hole it names. Until then, a report that names a hole
    // while more than `SPAN` past it was sent is a sign of a peer that
    // takes only `SPAN`, and the next timeout narrows the stream for good.
    wide_shown: bool,
    narrow_sign: bool,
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
    // The highest sequence any report has acknowledged through, and the
    // slots at or below it still held: holes, and packets not yet sent.
    // A report visits only these and what it newly covers.
    reported: Option<u32>,
    held: Bits<{ WINDOW / 64 }>,
    // Packets marked lost and not yet repaired or acknowledged, and their
    // slots, so the lowest is repaired first.
    fast_count: usize,
    lost: Bits<{ WINDOW / 64 }>,
    recovery: Option<Recovery>,
    timer: Timer,
    newest: Option<Newest>,
    // When the next packet named missing passes its reordering window.
    reorder_due: Option<Instant>,
    // The last transmission of any packet, and how many there have been.
    last_sent: Option<Instant>,
    sends: u64,
    // When a tail probe went out, until an ACK advances.
    probed: Option<Instant>,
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
            signals: Signals::default(),
            slots: Table::default(),
            base: 0,
            next: 0,
            delivered: 0,
            migrated_acks: 0,
            undone: 0,
            newest_acked: None,
            rtt_sample: None,
            path_start: 1,
            path: [0; 2],
            count: 0,
            flight: 0,
            cap: super::pacing::INITIAL_WINDOW,
            cap_wake: None,
            span: SPAN,
            wide_shown: false,
            narrow_sign: false,
            smoothed: None,
            min_rtt: None,
            variance: Duration::ZERO,
            ack_wait: None,
            asked: None,
            rto: INITIAL_RTO,
            order: [Order::default(); 3],
            reported: None,
            held: Bits::default(),
            fast_count: 0,
            lost: Bits::default(),
            recovery: None,
            timer: Timer::default(),
            newest: None,
            reorder_due: None,
            last_sent: None,
            sends: 0,
            probed: None,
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
        } else if !self.within_span() {
            Limit::Ring
        } else if self.cap_wake.is_some_and(|(_, silent)| silent) {
            Limit::Probe
        } else {
            Limit::Window
        }
    }

    pub fn limits_view(&self, now: Instant) -> super::limits::WindowSample {
        super::limits::WindowSample {
            cap: self.cap,
            flight: self.flight,
            span: self.span,
            smoothed_rtt: self.smoothed,
            min_rtt: self.min_rtt(now),
            rto: self.rto,
            ack_wait: self.ack_wait(),
        }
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

    /// The end of the peer's choke, while one holds new packets.
    pub fn paused_until(&self) -> Option<Instant> {
        self.pause
    }

    /// Charge the slot table before a packet is remembered. False when
    /// the budget refuses it.
    pub fn reserve(&mut self, budget: &Budget) -> bool {
        self.slots.reserve(budget).is_ok()
    }

    /// Whether the SYN, the first sequence, is acknowledged.
    pub fn syn_acked(&self) -> bool {
        self.base > 0
    }

    pub fn room(&self, now: Instant) -> bool {
        !self.finished
            && (self.flight == 0 || self.flight + PACKET <= self.cap)
            && self.within_span()
            && self.pause.is_none_or(|until| until <= now)
    }

    /// Whether the next sequence is one the peer keeps.
    fn within_span(&self) -> bool {
        self.next - self.base < self.span
            && (self.span <= SPAN
                || self.reported.is_none_or(|high| high < self.base)
                || self.count < WIDE_MISSING)
    }

    pub fn flight(&self) -> u64 {
        self.flight
    }

    pub fn smoothed(&self) -> Option<Duration> {
        self.smoothed
    }

    /// The path controller's cap on bytes in flight, and when it next
    /// admits a probe while the path is silent.
    pub fn set_cap(&mut self, cap: u64, wake: Option<(Instant, bool)>) {
        self.cap = cap;
        self.cap_wake = wake;
    }

    /// The tail-probe bound: two smoothed round trips and the peer's ACK
    /// delay, or the timer before a round trip is measured.
    pub fn probe_wait(&self) -> Duration {
        self.smoothed
            .map_or(self.rto, |rtt| {
                rtt * 2 + self.ack_wait().unwrap_or(ASSUMED_ACK_WAIT)
            })
            .max(MIN_PROBE_WAIT)
    }

    fn count_flight(&mut self, seq: u32, on: bool) {
        let packet = self.slots.get_mut(seq).unwrap();
        if packet.counted != on {
            packet.counted = on;
            let cost = super::pacing::cost(packet.message.data.len());
            if on {
                self.flight += cost;
            } else {
                self.flight -= cost;
            }
        }
    }

    fn enqueue(&mut self, queue: usize, seq: u32) {
        if queue == FAST {
            self.lost.set(seq, true);
        }
        let order = &mut self.order[queue];
        let queue = if queue == LOCAL { SENT } else { queue };
        let prev = order.tail.replace(seq);
        if let Some(last) = prev {
            self.slots.get_mut(last).unwrap().links[queue].next = Some(seq);
        } else {
            order.head = Some(seq);
        }
        self.slots.get_mut(seq).unwrap().links[queue] = Links { prev, next: None };
    }

    fn unlink(&mut self, queue: usize, seq: u32) {
        if queue == FAST {
            self.lost.set(seq, false);
        }
        let order = &mut self.order[queue];
        let queue = if queue == LOCAL { SENT } else { queue };
        let Links { prev, next } = self.slots.get(seq).unwrap().links[queue];
        if let Some(left) = prev {
            self.slots.get_mut(left).unwrap().links[queue].next = next;
        } else {
            order.head = next;
        }
        if let Some(right) = next {
            self.slots.get_mut(right).unwrap().links[queue].prev = prev;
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
        self.slots.put(
            seq,
            Box::new(Sent {
                links: [Links::default(); 2],
                message,
                sent: None,
                path: self.path,
                pending_path: self.path,
                phase: Phase::Pending,
                cancel: None,
                cause: None,
                order: 0,
                retries: 0,
                mark: Mark::Unreported,
                counted: true,
            }),
        );
        self.flight += super::pacing::cost(self.slots.get(seq).unwrap().message.data.len());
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

    /// How long after one ACK naming a hole the next one may follow:
    /// Java's answer to a requested ACK, min(120 ms, RTT / 8)
    /// (ConnectionPacketHandler.java:229-237). Java's sender resends at the
    /// third ACK naming a packet (PacketLocal.java:146-152); one ACK per
    /// arrival names a reordered packet three times within a few
    /// arrivals.
    pub fn follow_delay(&self) -> Duration {
        self.smoothed.map_or(MAX_FOLLOW, |rtt| {
            (rtt / 8).clamp(Duration::from_millis(5), MAX_FOLLOW)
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
        let left = self.cap.saturating_sub(self.flight + PACKET);
        let interval = self.min_rtt(now).map_or(super::ACK_DELAY, |min| min / 4);
        (last || left * 3 < self.cap)
            && self
                .asked
                .is_none_or(|at| now.saturating_duration_since(at) >= interval)
    }

    pub fn ask_ack(&mut self, now: Instant) {
        self.asked = Some(now);
    }

    pub fn acknowledge(&mut self, packet: &Packet, now: Instant) -> Result<()> {
        self.newest_acked = None;
        self.rtt_sample = None;
        if packet.delay == Some(JAVA_CHOKE_DELAY) {
            self.span = SPAN;
        }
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
                if self.pause.is_none() {
                    self.signals.chokes += 1;
                }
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
        if self.span == WIDE_SPAN
            && !self.wide_shown
            && let Some(hole) = packet.nacks.iter().filter(|&n| n >= base).min()
        {
            if through >= hole + SPAN {
                self.wide_shown = true;
            } else if self.next > hole + SPAN {
                self.narrow_sign = true;
            }
        }
        let mut gaps = packet.nacks.iter().filter(|&n| n >= base).peekable();
        // The slots this report can change: those still held at or below
        // what earlier reports covered, then what this one newly covers.
        // Each is read from the bitmap as it is reached; a visit changes
        // only its own bit.
        let (held_to, fresh) = match self.reported {
            Some(high) if high >= base => (Some(high.min(through)), high + 1),
            _ => (None, base),
        };
        let mut at = base;
        self.reported = Some(self.reported.map_or(through, |high| high.max(through)));
        let mut advanced = false;
        let mut sample = None;
        // The oldest single transmission this report covers.
        let mut oldest: Option<Instant> = None;
        let recovery = self.recovery;
        // Whether this report covers the packet that timed out, and shows
        // that its first transmission arrived.
        let mut head = false;
        let mut original = false;
        loop {
            let seq = match held_to {
                Some(to) if at <= to => match self.held.first(at, to) {
                    Some(seq) => seq,
                    None => {
                        at = fresh;
                        continue;
                    }
                },
                _ if at.max(fresh) <= through => at.max(fresh),
                _ => break,
            };
            at = seq + 1;
            self.held.set(seq, true);
            while gaps.next_if(|&n| n < seq).is_some() {}
            if gaps.next_if_eq(&seq).is_some() {
                if let Some(flight) = &mut self.recovery
                    && flight.head == seq
                {
                    flight.lost = true;
                }
                if let Some(sent) = self.slots.get_mut(seq)
                    && sent.phase == Phase::InFlight
                    && sent.mark == Mark::Unreported
                {
                    sent.mark = Mark::Missing;
                }
                continue;
            }
            let Some(sent) = self.slots.get(seq) else {
                self.held.set(seq, false);
                continue;
            };
            let Some(stamp) = sent.sent else {
                // Local queue admission is not evidence of transmission.
                continue;
            };
            let phase = sent.phase;
            let lost = sent.mark == Mark::Lost;
            if lost {
                self.fast_count -= 1;
                if phase == Phase::InFlight {
                    self.unlink(FAST, seq);
                }
            }
            match phase {
                // A packet found lost has left the transmit order.
                Phase::InFlight if !lost => self.unlink(SENT, seq),
                Phase::InFlight | Phase::Pending => {}
                Phase::Retry => self.unlink(LOCAL, seq),
            }
            let sent = self.slots.take(seq).unwrap();
            if sent.counted {
                self.flight -= super::pacing::cost(sent.message.data.len());
            }
            self.held.set(seq, false);
            advanced = true;
            let rtt = now.saturating_duration_since(stamp);
            // Too soon to answer this send: it releases the slot but grows
            // no meter and gives no round-trip sample.
            let early = self.min_rtt(now).is_some_and(|min| rtt < min / 2);
            // A repeat answered sooner than the shortest round trip may be
            // the answer to its earlier transmission.
            let ambiguous = sent.retries > 0 && self.min_rtt(now).is_some_and(|min| rtt < min);
            if !early && !ambiguous && self.newest.is_none_or(|n| sent.order > n.order) {
                self.newest = Some(Newest {
                    order: sent.order,
                    rtt,
                });
            }
            if !early && sent.retries == 0 {
                self.newest_acked = Some(self.newest_acked.map_or(stamp, |at| at.max(stamp)));
            }
            // An ACK for a completed repair on a replacement path shows
            // progress but cannot prove which transmission got through.
            if !early {
                if seq >= self.path_start {
                    self.delivered += super::pacing::cost(sent.message.data.len());
                } else if seq != 0 && sent.path == self.path {
                    self.migrated_acks += 1;
                }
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
        }
        while self.base < self.next && self.slots.get(self.base).is_none() {
            self.base += 1;
        }
        if self.count == 0 && self.slots.allocated() {
            self.slots.release();
        }
        if advanced {
            self.probed = None;
            // An answer: the timer may send another burst, and the firings
            // count again from none.
            self.timer.since = Some(now);
            self.timer.sent = 0;
            self.timer.firings = 0;
        }
        if let Some(sample) = sample {
            self.sample(sample, now);
        }
        self.rtt_sample = sample;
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
            self.timer = Timer::default();
            if self.smoothed.is_none() {
                self.rto = INITIAL_RTO;
            }
        }
        self.detect(now);
        Ok(())
    }

    /// The reordering window: a quarter of the shortest round trip.
    fn reorder_window(&self, now: Instant, rtt: Duration) -> Duration {
        self.min_rtt(now).or(self.smoothed).unwrap_or(rtt) / 4
    }

    /// Mark lost each packet named missing that was sent before the newest
    /// acknowledged transmission, once that transmission's round trip and
    /// the reordering window have passed since its own send. The transmit
    /// order is send-time order, so this pops from its front and stops at
    /// the first packet that is not yet due; a lost packet leaves it.
    fn detect(&mut self, now: Instant) {
        self.reorder_due = None;
        let Some(newest) = self.newest else { return };
        let wait = newest.rtt + self.reorder_window(now, newest.rtt);
        while let Some(seq) = self.order[SENT].head {
            let packet = self.slots.get_mut(seq).unwrap();
            if packet.order >= newest.order || packet.mark != Mark::Missing {
                break;
            }
            let due = packet.sent.expect("in flight") + wait;
            if due > now {
                self.reorder_due = Some(due);
                break;
            }
            packet.mark = Mark::Lost;
            self.fast_count += 1;
            if self.probed.is_some() {
                self.signals.lost_tail += 1;
            } else {
                self.signals.lost_time += 1;
            }
            self.count_flight(seq, false);
            self.unlink(SENT, seq);
            self.enqueue(FAST, seq);
        }
    }

    /// Mark the packets whose reordering window has passed.
    pub fn detect_due(&mut self, now: Instant) {
        if self.reorder_due.is_some_and(|at| at <= now) {
            self.detect(now);
        }
    }

    // The timer fired before the peer's ACK for data it already held.
    // Restore the timer it backed off, kept above the wait just seen for
    // the packet that timed out.
    fn undo(&mut self, flight: Recovery, now: Instant) {
        self.undone = self.undone.wrapping_add(1);
        self.recovery = None;
        self.timer = Timer::default();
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

    /// The retransmission timer runs from the oldest packet in flight, and
    /// again from a tail probe. Once a burst is spent it runs from the
    /// burst's start.
    pub fn timeout_due(&self) -> Option<(u32, Instant)> {
        let seq = self.order[SENT].head?;
        let sent = self.slots.get(seq).unwrap().sent.expect("in flight");
        let due = match self.recovery {
            None => {
                let probe = self.probed.map_or(sent, |at| at + self.rto);
                (sent + self.rto).max(probe)
            }
            Some(flight) if sent < flight.started => sent + flight.prior_rto,
            Some(_) => sent + self.rto,
        };
        let due = match self.timer.since {
            Some(since) if self.timer.sent >= BURST => due.max(since + self.rto),
            _ => due,
        };
        Some((seq, due))
    }

    /// Count a repair sent on the timer. The first after a firing's burst
    /// is spent, or for a packet sent since the timer last fired, fires it
    /// again; ten firings with no new data acknowledged end the stream.
    fn fire(&mut self, previous: Instant, now: Instant) -> Result<()> {
        let timer = &mut self.timer;
        if timer
            .fired
            .is_none_or(|at| previous >= at || timer.sent >= BURST)
        {
            if timer.firings == MAX_RESENDS {
                return Err(Error::Timeout);
            }
            timer.firings += 1;
            timer.fired = Some(now);
            timer.since = Some(now);
            timer.sent = 0;
        }
        timer.sent += 1;
        Ok(())
    }

    /// One tail probe per flight: two smoothed round trips and the peer's
    /// ACK delay after the last send, or when the retransmission timer
    /// would fire if that is sooner, while nothing is known lost and once
    /// a round trip has been measured. The timer then runs again from the
    /// probe.
    fn tail_probe_due(&self, timeout: Instant) -> Option<(u32, Instant)> {
        if self.probed.is_some()
            || self.recovery.is_some()
            || self.order[FAST].head.is_some()
            || self.order[LOCAL].head.is_some()
        {
            return None;
        }
        let tail = self.order[SENT].tail?;
        let wait =
            (self.smoothed? * 2 + self.ack_wait().unwrap_or(ASSUMED_ACK_WAIT)).max(MIN_PROBE_WAIT);
        Some((tail, (self.last_sent? + wait).min(timeout)))
    }

    pub fn deadline(&self, now: Instant) -> Option<Instant> {
        let pause = self.pause.filter(|&until| until > now);
        // As `due_repair`: a choke holds only a first transmission.
        match self.local_head() {
            Some(true) => return Some(now),
            Some(false) if pause.is_none() => return Some(now),
            Some(false) => {}
            None if self.order[FAST].head.is_some() => return Some(now),
            None => {}
        }
        let Some((_, timeout)) = self.timeout_due() else {
            return pause;
        };
        // A choked peer still reports its state in the ACK of the oldest
        // packet, so its timer keeps running as the probe that asks.
        if let Some(until) = pause {
            return Some(until.min(timeout));
        }
        let due = self
            .tail_probe_due(timeout)
            .map_or(timeout, |(_, probe)| probe);
        let due = self.cap_wake.map_or(due, |(at, _)| at.min(due));
        Some(self.reorder_due.map_or(due, |at| at.min(due)))
    }

    /// A tail probe went out as fresh data.
    pub fn probed(&mut self, now: Instant) {
        self.probed = Some(now);
    }

    /// Whether a packet waits for a local retry, and whether that packet
    /// is a repair rather than a first transmission.
    fn local_head(&self) -> Option<bool> {
        let seq = self.order[LOCAL].head?;
        Some(self.slots.get(seq).unwrap().sent.is_some())
    }

    // A choke holds fresh data, never a repair: Java resends on its timer
    // while choked (`ResendPacketEvent`, Connection.java:1716) and i2pd
    // resends from its oldest packet (`ResendPacket`, Streaming.cpp:1870-
    // 1885). i2pd's 65534 and 65535 say it dropped a packet, and a repair
    // is what lifts them. Lost packets go lowest first: i2pd keeps a packet
    // below the highest it holds only while it is missing at least as many
    // as lie between them (`receivedSeqn - lastSavedSeq` is unsigned,
    // Streaming.cpp:373), so the repair of its lowest hole, which it takes
    // in order, must arrive first.
    fn due_repair(&self, now: Instant) -> Option<(u32, Cause)> {
        let held = self.pause.is_some_and(|until| until > now);
        if let Some(seq) = self.order[LOCAL].head {
            let packet = self.slots.get(seq).unwrap();
            if packet.sent.is_some() {
                return Some((seq, packet.cause.unwrap_or(Cause::Timeout)));
            }
            // The first transmission waits for the choke, and goes first.
            if !held {
                return None;
            }
        } else if self.order[FAST].head.is_some() {
            return self
                .lost
                .first(self.base, self.next - 1)
                .map(|seq| (seq, Cause::Lost));
        }
        let (head, timeout) = self.timeout_due()?;
        if !held
            && let Some((tail, due)) = self.tail_probe_due(timeout)
            && due <= now
        {
            return Some((tail, Cause::TailProbe));
        }
        (timeout <= now).then_some((head, Cause::Timeout))
    }

    pub fn repair(&self, now: Instant) -> Option<Repair> {
        let (seq, cause) = self.due_repair(now)?;
        let sent = self.slots.get(seq).unwrap();
        sent.sent?;
        (seq != 0).then_some(Repair {
            bytes: sent.message.data.len(),
            cause,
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
        let packet = self.slots.get(seq).unwrap();
        (packet.sent.is_none() && self.pause.is_none_or(|until| until <= now))
            .then(|| (seq, packet.message.clone()))
    }

    pub fn requeue(&mut self, seq: u32) {
        debug_assert_eq!(self.order[LOCAL].head, Some(seq));
        self.unlink(LOCAL, seq);
        self.queue_on_path(seq);
    }

    fn queue_on_path(&mut self, seq: u32) {
        let packet = self.slots.get_mut(seq).unwrap();
        packet.pending_path = self.path;
        packet.phase = Phase::Pending;
    }

    pub fn retransmit_pending(&mut self, now: Instant) -> Result<Option<(u32, Outbound)>> {
        let Some((seq, cause)) = self.due_repair(now) else {
            return Ok(None);
        };
        let sent = self.slots.get(seq).unwrap();
        if sent.retries == MAX_RESENDS {
            return Err(Error::Timeout);
        }
        // A local retry was counted when it was first handed out.
        if cause == Cause::Timeout && sent.phase != Phase::Retry {
            let previous = sent.sent.expect("in flight");
            self.fire(previous, now)?;
        }
        let sent = self.slots.get(seq).unwrap();
        if sent.phase == Phase::Retry {
            self.requeue(seq);
        } else {
            if sent.mark == Mark::Lost {
                self.unlink(FAST, seq);
            } else {
                self.unlink(SENT, seq);
                self.count_flight(seq, false);
            }
            self.queue_on_path(seq);
        }
        if cause == Cause::TailProbe {
            self.probed = Some(now);
            self.signals.tail_probes += 1;
        }
        let sent = self.slots.get_mut(seq).unwrap();
        sent.cause = Some(cause);
        let mut message = sent.message.clone();
        message.turn = sent.retries + 1;
        Ok(Some((seq, message)))
    }

    pub fn cancel_flag(&mut self, seq: u32) -> Arc<AtomicBool> {
        let packet = self.slots.get_mut(seq).unwrap();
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
        let Some(packet) = self.slots.get_mut(seq) else {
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
        self.count_flight(seq, true);
        let packet = self.slots.get_mut(seq).unwrap();
        packet.phase = Phase::InFlight;
        packet.path = packet.pending_path;
        let cause = packet.cause.take().unwrap_or(Cause::Timeout);
        self.sends += 1;
        packet.order = self.sends;
        if let Some(previous) = packet.sent.replace(now) {
            let fast = packet.mark == Mark::Lost;
            packet.retries += 1;
            packet.mark = Mark::Unreported;
            if cause != Cause::TailProbe || fast {
                self.repaired(seq, now, previous, fast);
            }
        }
        self.last_sent = Some(now);
        self.enqueue(SENT, seq);
        true
    }

    // The path controller answers loss. The window only backs off its
    // timer, once per firing, even when packets were sent slightly apart.
    // A firing after a spent burst may resend a packet of the old flight.
    fn repaired(&mut self, seq: u32, now: Instant, previous: Instant, fast: bool) {
        let fired = self.timer.fired;
        let timeout = !fast
            && self.recovery.is_none_or(|flight| {
                previous >= flight.started || fired.is_some_and(|at| at > flight.started)
            });
        if timeout {
            self.recovery = Some(Recovery {
                started: now,
                prior_rto: self.rto,
                end: self.next,
                head: seq,
                original: previous,
                lost: false,
            });
            self.rto = (self.rto * 2).min(MAX_BACKOFF.max(self.rto));
            self.signals.timeouts += 1;
            if self.narrow_sign && !self.wide_shown {
                self.span = SPAN;
            }
        }
        if fast {
            self.fast_count -= 1;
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
        let mut rx = Receive::new(
            &budget,
            Arc::new(Reserve::new(&budget).unwrap()),
            held.clone(),
        );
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
        // The run is the stream's bound, inside the receive span.
        assert!(last as usize * cost <= RECEIVE_BOUND);
        assert!((last as usize + 1) * cost > RECEIVE_BOUND);
        assert!((last as usize) < RECEIVE_SPAN);
        // The peer hears of every held segment and of the hole, never of
        // the refused one.
        assert_eq!(listed(&rx), (Some(last), vec![0]));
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
        let budget = Budget::new(256).unwrap();
        let mut rx = Receive::new(
            &budget,
            Arc::new(Reserve::new(&budget).unwrap()),
            Arc::default(),
        );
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
        assert_eq!(listed(&rx), (Some(99), vec![]));
        // Packets past a hole are kept and reported; only the hole is asked for.
        for seq in 101..150 {
            arrive(&mut rx, seq).unwrap();
        }
        assert_eq!(listed(&rx), (Some(149), vec![100]));
        arrive(&mut rx, 100).unwrap();
        // The choke comes at a span and a half of full packets.
        let mut seq = 150;
        while !rx.blocked {
            arrive(&mut rx, seq).unwrap();
            seq += 1;
        }
        assert_eq!(seq as usize, RECEIVE_SPAN + RECEIVE_SPAN / 2);
        assert_eq!(listed(&rx), (Some(seq - 1), vec![]));
        // A peer that sends on through the choke is held to the ceiling.
        while arrive(&mut rx, seq).is_ok() {
            seq += 1;
        }
        assert_eq!(seq as usize, 2 * RECEIVE_SPAN);
        assert!(matches!(arrive(&mut rx, seq), Err(Error::Held)));
        assert_eq!(listed(&rx), (Some(seq - 1), vec![]));
    }

    // Unread data takes nothing from what may be held past a hole, up to the
    // ceiling on both.
    #[test]
    fn unread_data_and_data_past_a_hole_share_only_the_ceiling() {
        let budget = Budget::new(256).unwrap();
        let size = weaver_i2p_proto::streaming::MTU;
        let cost = Receive::cost(&vec![0; size]);
        for (unread, ahead) in [(1, 1535), (1536, 1535), (2303, 769)] {
            let held = Arc::new(AtomicUsize::new(0));
            let mut rx = Receive::new(
                &budget,
                Arc::new(Reserve::new(&budget).unwrap()),
                held.clone(),
            );
            let mail = Mail::new(1, budget.clone(), Arc::default()).unwrap();
            for seq in 0..unread {
                rx.insert(&data(seq, size), &budget).unwrap();
                rx.deliver(&mail);
            }
            let mut kept = 0;
            for seq in unread + 1..unread + RECEIVE_SPAN as u32 {
                match rx.insert(&data(seq, size), &budget) {
                    Ok(_) => kept += 1,
                    Err(Error::Held) => {}
                    Err(error) => panic!("{error:?}"),
                }
                rx.deliver(&mail);
            }
            assert_eq!(kept, ahead);
            assert_eq!(rx.choke(), None);
            let total = held.load(Ordering::Relaxed);
            assert_eq!(total, (unread + ahead) as usize * cost);
            assert!(total <= RECEIVE_CEILING);
        }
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
            let mut rx = Receive::new(
                &budget,
                Arc::new(Reserve::new(&budget).unwrap()),
                held.clone(),
            );
            let mail = Mail::new(id, budget.clone(), Arc::default()).unwrap();
            // The peer sends until choked, then a span more.
            let mut seq = 0;
            while !rx.blocked {
                rx.insert(&data(seq, size), &budget).unwrap();
                rx.deliver(&mail);
                seq += 1;
            }
            for _ in 0..RECEIVE_SPAN {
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
        let mut other = Receive::new(
            &budget,
            Arc::new(Reserve::new(&budget).unwrap()),
            Arc::default(),
        );
        let mail = Mail::new(99, budget.clone(), Arc::default()).unwrap();
        for seq in 0..100 {
            other.insert(&data(seq, size), &budget).unwrap();
            other.deliver(&mail);
        }
        assert!(!other.blocked);
        assert_eq!(listed(&other), (Some(99), vec![]));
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
            let mut rx = Receive::new(
                &budget,
                Arc::new(Reserve::new(&budget).unwrap()),
                held.clone(),
            );
            for seq in 1..RECEIVE_SPAN as u32 {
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
        let mut other = Receive::new(
            &budget,
            Arc::new(Reserve::new(&budget).unwrap()),
            Arc::default(),
        );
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
        // The first expiry is a tail probe, which backs nothing off.
        let probe = sent + measured;
        assert_eq!(tx.repair(probe).unwrap().cause, Cause::TailProbe);
        assert!(tx.retransmit(probe).unwrap().is_some());
        assert_eq!(tx.rto, measured);
        let retry = probe + measured;
        assert_eq!(tx.repair(retry).unwrap().cause, Cause::Timeout);
        assert!(tx.retransmit(retry).unwrap().is_some());
        assert_eq!(tx.rto, measured * 2);
        tx.remember(message(), retry, false);
        tx.acknowledge(&ack(2), retry + Duration::from_millis(50))
            .unwrap();
        assert!(!tx.empty());
        assert_eq!(tx.timeout_due().unwrap().1, retry + measured * 2);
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
        assert_eq!(tx.slots.get(seq).unwrap().retries, 0);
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
                nacks: Nacks::Listed(vec![1, 2]),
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
                nacks: Nacks::Listed(vec![2]),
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
        assert_eq!((tx.rtt_sample, tx.newest_acked), (None, None));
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
    fn an_ack_names_the_latest_first_send_it_covers_and_its_round_trip() {
        let now = Instant::now();
        let mut tx = SendWindow::new();
        tx.remember(message(), now, false);
        tx.remember(message(), now + Duration::from_millis(4), false);
        tx.acknowledge(&ack(1), now + Duration::from_millis(9))
            .unwrap();
        assert_eq!(tx.newest_acked, Some(now + Duration::from_millis(4)));
        assert_eq!(tx.rtt_sample, Some(Duration::from_millis(5)));
        // A repeat covers nothing new.
        tx.acknowledge(&ack(1), now + Duration::from_millis(10))
            .unwrap();
        assert_eq!((tx.newest_acked, tx.rtt_sample), (None, None));
        // A resent packet is no first send and gives no sample.
        let next = now + Duration::from_secs(1);
        tx.remember(message(), next, false);
        let due = next + tx.rto;
        let (seq, _) = tx.retransmit_pending(due).unwrap().unwrap();
        assert!(tx.complete(seq, Some(due)));
        tx.acknowledge(&ack(2), due + Duration::from_millis(10))
            .unwrap();
        assert_eq!((tx.newest_acked, tx.rtt_sample), (None, None));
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
            // Taken back for its repair, it is no longer in flight.
            assert_eq!(tx.flight, 0);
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
        assert_eq!(slot(next, WINDOW), slot(seq, WINDOW));
        assert!(!tx.complete(seq, None));
        assert!(tx.complete(next, Some(due)));
    }

    // Hand out and send every repair due at `now`, in order.
    fn resend_due(tx: &mut SendWindow, now: Instant) -> Vec<u32> {
        let mut sent = Vec::new();
        while let Some((seq, _)) = tx.retransmit_pending(now).unwrap() {
            assert_eq!(tx.slots.get(seq).unwrap().cause, Some(Cause::Timeout));
            assert!(tx.complete(seq, Some(now)));
            sent.push(seq);
        }
        sent
    }

    #[test]
    fn a_timer_firing_resends_one_burst_and_each_answer_lets_another_go() {
        let mut tx = SendWindow::new();
        let start = Instant::now();
        for _ in 0..100 {
            tx.remember(message(), start, false);
        }
        // No round trip yet, so the first expiry is the timer's.
        let due = tx.deadline(start).unwrap();
        assert_eq!(due, start + INITIAL_RTO);
        assert_eq!(resend_due(&mut tx, due), (0..16).collect::<Vec<_>>());
        assert_eq!(tx.signals.timeouts, 1);
        // The rest of the flight waits for an answer or the next firing.
        assert_eq!(tx.deadline(due), Some(due + tx.rto));

        // An answer lets the next burst go at once, with no new backoff.
        let answer = due + Duration::from_secs(1);
        tx.acknowledge(&ack(0), answer).unwrap();
        assert_eq!(resend_due(&mut tx, answer), (16..32).collect::<Vec<_>>());
        assert_eq!(tx.signals.timeouts, 1);

        // Unanswered, the timer fires again from the answer and backs off.
        let next = answer + tx.rto;
        assert_eq!(tx.deadline(answer), Some(next));
        assert_eq!(resend_due(&mut tx, next), (32..48).collect::<Vec<_>>());
        assert_eq!(tx.signals.timeouts, 2);
    }

    #[test]
    fn a_stream_that_hears_nothing_sends_ten_bursts_and_ends() {
        let mut tx = SendWindow::new();
        let start = Instant::now();
        for _ in 0..100 {
            tx.remember(message(), start, false);
        }
        let mut now = start;
        let (mut firings, mut repairs) = (0, 0);
        let ended = 'run: loop {
            now = tx.deadline(now).unwrap();
            firings += 1;
            loop {
                match tx.retransmit_pending(now) {
                    Ok(Some((seq, _))) => {
                        assert!(tx.complete(seq, Some(now)));
                        repairs += 1;
                    }
                    Ok(None) => break,
                    Err(error) => break 'run error,
                }
            }
        };
        assert!(matches!(ended, Error::Timeout));
        // The eleventh firing ends the stream, as a packet's eleventh send
        // did when every firing resent the whole flight.
        assert_eq!(firings, 11);
        assert_eq!(tx.signals.timeouts, 10);
        // At most `BURST` tags per firing go to a peer that reads nothing.
        assert_eq!(repairs, 10 * usize::from(BURST));
    }

    #[test]
    fn a_path_that_lost_one_packet_repairs_it_alone_at_each_expiry() {
        let rtt = Duration::from_millis(200);
        let (mut tx, sent) = measured(rtt);
        for _ in 0..20 {
            tx.remember(message(), sent, false);
        }
        // Everything but the last packet arrives.
        tx.acknowledge(&ack(19), sent + rtt).unwrap();
        let mut now = sent + rtt;
        for cause in [Cause::TailProbe, Cause::Timeout] {
            now = tx.deadline(now).unwrap();
            assert_eq!(tx.repair(now).unwrap().cause, cause);
            let (seq, _) = tx.retransmit_pending(now).unwrap().unwrap();
            assert_eq!(seq, 20);
            assert!(tx.complete(seq, Some(now)));
            assert!(tx.retransmit_pending(now).unwrap().is_none());
        }
        assert_eq!(tx.signals.timeouts, 1);
        tx.acknowledge(&ack(20), now + rtt).unwrap();
        assert!(tx.empty());
    }

    #[test]
    fn lost_packets_leave_the_flight_once_and_repairs_rejoin_it_when_sent() {
        let mut tx = SendWindow::new();
        let now = Instant::now();
        for _ in 0..3 {
            tx.remember(message(), now, false);
        }
        let report = Packet {
            nacks: Nacks::Listed(vec![0, 1]),
            ..ack(2)
        };
        let cost = super::super::pacing::cost(message().data.len());
        assert_eq!(tx.flight, 3 * cost);
        tx.acknowledge(&report, now).unwrap();
        tx.acknowledge(&report, now).unwrap();
        assert_eq!(tx.flight, 0);
        for seq in 0..2 {
            assert_eq!(tx.retransmit_pending(now).unwrap().unwrap().0, seq);
        }
        tx.acknowledge(&report, now).unwrap();
        assert_eq!(tx.deadline(now), None);
        assert_eq!(tx.flight, 0);
        assert!(tx.complete(0, None));
        assert!(tx.complete(1, Some(now)));
        assert_eq!(tx.flight, cost);
        assert_eq!(tx.retransmit_pending(now).unwrap().unwrap().0, 0);
        assert!(tx.complete(0, Some(now)));
        assert_eq!(tx.flight, 2 * cost);
        assert_eq!(tx.fast_count, 0);
        assert_eq!(tx.timeout_due().unwrap().1, now + tx.rto);
    }

    #[test]
    fn no_sequence_goes_past_the_peer_span_or_the_cap() {
        // i2pd writes its 9 s timeout and takes 512; Java writes 1 s and
        // takes 128.
        assert_eq!(span_for(9), WIDE_SPAN);
        for other in [0, 1, 8, 10, 255] {
            assert_eq!(span_for(other), SPAN);
        }
        let now = Instant::now();
        for span in [SPAN, WIDE_SPAN] {
            let mut tx = SendWindow::new();
            tx.span = span;
            tx.set_cap(u64::MAX, None);
            while tx.room(now) {
                tx.remember(message(), now, false);
            }
            assert_eq!(tx.next, span);
            assert_eq!(tx.held(now), super::super::limits::Limit::Ring);
            // A hole at the base holds the span even with later ACKs.
            tx.acknowledge(&nacked(span - 1, &[0]), now).unwrap();
            assert!(!tx.room(now));
            tx.acknowledge(&ack(span - 1), now).unwrap();
            assert!(tx.room(now));
        }
        let cost = super::super::pacing::cost(message().data.len());
        let mut tx = SendWindow::new();
        tx.span = WIDE_SPAN;
        let cap = 3 * super::super::pacing::PACKET;
        tx.set_cap(cap, None);
        while tx.room(now) {
            tx.remember(message(), now, false);
        }
        // Room is room for one more full packet.
        assert_eq!((tx.next, tx.flight), (5, 5 * cost));
        assert_eq!(tx.held(now), super::super::limits::Limit::Window);
    }

    #[test]
    fn a_wide_stream_narrows_for_good_on_a_java_choke_or_a_peer_that_drops_past_span() {
        let now = Instant::now();
        let wide = || {
            let mut tx = SendWindow::new();
            tx.span = WIDE_SPAN;
            tx.set_cap(u64::MAX, None);
            for _ in 0..300 {
                tx.remember(message(), now, false);
            }
            tx
        };
        let time_out = |tx: &mut SendWindow| {
            // A tail probe goes first and restarts the timer from itself.
            loop {
                let due = tx.timeout_due().unwrap().1;
                let cause = tx.repair(due).unwrap().cause;
                tx.retransmit(due).unwrap().unwrap();
                if cause == Cause::Timeout {
                    break;
                }
            }
        };
        let later = now + Duration::from_millis(100);

        // Nothing past the hole plus SPAN arrives though 300 were sent.
        let mut tx = wide();
        tx.acknowledge(&nacked(100, &[1]), later).unwrap();
        assert_eq!(tx.span, WIDE_SPAN);
        time_out(&mut tx);
        assert_eq!(tx.span, SPAN);
        assert_eq!(tx.held(later), super::super::limits::Limit::Ring);
        // A later report past the span does not widen it again.
        tx.acknowledge(&nacked(200, &[1]), later).unwrap();
        assert_eq!(tx.span, SPAN);

        // A peer that takes the wide span keeps it through a timeout.
        let mut tx = wide();
        tx.acknowledge(&nacked(100, &[1]), later).unwrap();
        tx.acknowledge(&nacked(200, &[1]), later).unwrap();
        time_out(&mut tx);
        assert_eq!(tx.span, WIDE_SPAN);

        // A timeout with no report naming a hole is no sign.
        let mut tx = wide();
        tx.acknowledge(&ack(0), later).unwrap();
        time_out(&mut tx);
        assert_eq!(tx.span, WIDE_SPAN);

        // Java's choke value narrows at once, and the lift keeps it narrow.
        let mut tx = wide();
        let choke = |delay| Packet {
            delay: Some(delay),
            ..ack(10)
        };
        tx.acknowledge(&choke(JAVA_CHOKE_DELAY), later).unwrap();
        assert_eq!(tx.span, SPAN);
        tx.acknowledge(&choke(0), later).unwrap();
        assert_eq!(tx.span, SPAN);
        // i2pd's own choke leaves the span.
        let mut tx = wide();
        tx.acknowledge(&choke(CHOKE_DELAY), later).unwrap();
        assert_eq!(tx.span, WIDE_SPAN);
    }

    // The selective ACK with its holes listed.
    fn listed(rx: &Receive) -> (Option<u32>, Vec<u32>) {
        let (through, nacks) = rx.ack(true);
        (through, nacks.iter().collect())
    }

    // The ACK, walked one sequence at a time.
    fn walked_ack(rx: &Receive) -> (Option<u32>, Vec<u32>) {
        let mut through = rx.next.checked_sub(1);
        let mut gaps = Vec::new();
        for n in rx.next..=rx.highest {
            if !rx.held(n) {
                if gaps.len() == 255 {
                    break;
                }
                gaps.push(n);
            }
            through = Some(n);
        }
        (through, gaps)
    }

    #[test]
    fn the_ack_read_by_words_matches_the_walk_over_every_sequence() {
        let key = aws_lc_rs::signature::Ed25519KeyPair::from_seed_unchecked(&[5; 32]).unwrap();
        let mut destination = vec![0; 391];
        destination[352..384]
            .copy_from_slice(aws_lc_rs::signature::KeyPair::public_key(&key).as_ref());
        destination[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
        let local = weaver_i2p_proto::streaming::Local::new(destination.into(), &[5; 32]).unwrap();
        let budget = Budget::configured(64).unwrap();
        let mut rx = Receive::new(
            &budget,
            Arc::new(Reserve::new(&budget).unwrap()),
            Arc::default(),
        );
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut draw = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for round in 0..4000u32 {
            let next = u32::try_from(draw() % 3000).unwrap();
            let span = u32::try_from(draw() % RECEIVE_SPAN as u64).unwrap();
            // From sparse to dense, and runs longer than one word.
            let density = draw() % 8;
            rx.bitmap = Bits::default();
            rx.next = next;
            rx.highest = next + span;
            for seq in next..=next + span {
                let held = match density {
                    0 => false,
                    7 => true,
                    d => draw() % 8 < d,
                };
                rx.bitmap.set(seq, held);
            }
            // The highest sequence seen is always a held one.
            rx.bitmap.set(next + span, true);
            let walked = walked_ack(&rx);
            assert_eq!(listed(&rx), walked, "round {round}");
            // The packet carrying the copied holes encodes byte for byte as
            // the one carrying the walked list.
            let (ack, nacks) = rx.ack(true);
            let packet = |nacks| Packet {
                send_id: 1,
                receive_id: 2,
                ack,
                nacks,
                ..Packet::default()
            };
            let encode = |p: &Packet| local.encode(p, local.hash(), 1, 2, 9).unwrap();
            assert_eq!(
                encode(&packet(nacks)),
                encode(&packet(Nacks::Listed(walked.1))),
                "round {round}"
            );
        }
        // An empty receiver acknowledges nothing.
        let fresh = Receive::new(
            &budget,
            Arc::new(Reserve::new(&budget).unwrap()),
            Arc::default(),
        );
        assert_eq!(listed(&fresh), (None, Vec::new()));
    }

    fn nacked(through: u32, nacks: &[u32]) -> Packet {
        Packet {
            nacks: Nacks::Listed(nacks.to_vec()),
            ..ack(through)
        }
    }

    // One packet answered after `rtt`, so the window has a round trip.
    fn measured(rtt: Duration) -> (SendWindow, Instant) {
        let mut tx = SendWindow::new();
        let start = Instant::now();
        tx.remember(message(), start, false);
        tx.acknowledge(&ack(0), start + rtt).unwrap();
        (tx, start + rtt)
    }

    #[test]
    fn a_packet_named_missing_at_the_end_of_an_ack_is_not_acknowledged() {
        let mut tx = SendWindow::new();
        let now = Instant::now();
        for _ in 0..6 {
            tx.remember(message(), now, false);
        }
        tx.acknowledge(&nacked(4, &[2, 3, 4]), now + Duration::from_millis(100))
            .unwrap();
        let kept: Vec<_> = (0..6).filter(|&seq| tx.slots.get(seq).is_some()).collect();
        assert_eq!(kept, [2, 3, 4, 5]);
    }

    #[test]
    fn one_report_of_a_hole_is_a_loss_once_a_later_send_arrived_past_the_reordering_window() {
        let rtt = Duration::from_millis(100);
        let (mut tx, sent) = measured(rtt);
        tx.remember(message(), sent, false);
        let later = sent + rtt / 4 + Duration::from_millis(1);
        tx.remember(message(), later, false);
        // Packet 2, sent more than a quarter round trip after packet 1,
        // arrived without it: one report is enough.
        let now = later + rtt;
        tx.acknowledge(&nacked(2, &[1]), now).unwrap();
        let repair = tx.repair(now).unwrap();
        assert_eq!(repair.cause, Cause::Lost);
        assert_eq!(tx.retransmit_pending(now).unwrap().unwrap().0, 1);
    }

    #[test]
    fn a_hole_inside_the_reordering_window_waits_and_an_ack_in_time_clears_it() {
        let rtt = Duration::from_millis(100);
        for filled in [false, true] {
            let (mut tx, sent) = measured(rtt);
            tx.remember(message(), sent, false);
            tx.remember(message(), sent, false);
            let now = sent + rtt;
            tx.acknowledge(&nacked(2, &[1]), now).unwrap();
            assert!(tx.repair(now).is_none());
            let due = sent + rtt + rtt / 4;
            assert_eq!(tx.deadline(now), Some(due));
            if filled {
                // Reordered, not lost.
                tx.acknowledge(&ack(2), due - Duration::from_millis(1))
                    .unwrap();
                assert!(tx.empty());
                assert_eq!(tx.flight, 0);
            } else {
                tx.detect_due(due);
                assert_eq!(tx.repair(due).unwrap().cause, Cause::Lost);
                assert_eq!(tx.retransmit_pending(due).unwrap().unwrap().0, 1);
            }
        }
    }

    #[test]
    fn a_repair_is_lost_again_only_when_a_send_after_it_arrives_without_it() {
        let rtt = Duration::from_millis(100);
        let (mut tx, sent) = measured(rtt);
        for _ in 0..2 {
            tx.remember(message(), sent, false);
        }
        let now = sent + rtt;
        tx.acknowledge(&nacked(2, &[1]), now).unwrap();
        tx.detect_due(now + rtt);
        let at = now + rtt;
        let (seq, _) = tx.retransmit_pending(at).unwrap().unwrap();
        assert!(tx.complete(seq, Some(at)));
        // Reports of the hole sent before the repair could arrive.
        tx.acknowledge(&nacked(2, &[1]), at + rtt / 2).unwrap();
        tx.detect_due(at + rtt * 3);
        assert_ne!(tx.repair(at + rtt).map(|r| r.cause), Some(Cause::Lost));
        // A packet sent after the repair arrives without it.
        let next = at + rtt / 2;
        tx.remember(message(), next, false);
        tx.acknowledge(&nacked(3, &[1]), next + rtt * 2).unwrap();
        assert_eq!(tx.repair(next + rtt * 2).unwrap().cause, Cause::Lost);
    }

    #[test]
    fn the_first_silence_sends_one_tail_probe_that_keeps_the_flight_and_the_timer_follows_it() {
        let rtt = Duration::from_millis(100);
        let (mut tx, sent) = measured(rtt);
        for _ in 0..3 {
            tx.remember(message(), sent, false);
        }
        let flight = tx.flight;
        let wait = tx.ack_wait().unwrap_or(ASSUMED_ACK_WAIT);
        let probe = (sent + rtt * 2 + wait).min(sent + tx.rto);
        assert_eq!(tx.deadline(sent), Some(probe));
        assert!(tx.repair(probe - Duration::from_millis(1)).is_none());
        assert_eq!(tx.repair(probe).unwrap().cause, Cause::TailProbe);
        let (seq, _) = tx.retransmit_pending(probe).unwrap().unwrap();
        assert_eq!(seq, 3);
        assert!(tx.complete(seq, Some(probe)));
        assert_eq!(tx.flight, flight);
        assert!(tx.recovery.is_none());
        // No second probe; the timer now runs from the probe.
        assert_eq!(tx.deadline(probe), Some(probe + tx.rto));
        let timeout = probe + tx.rto;
        assert_eq!(tx.repair(timeout).unwrap().cause, Cause::Timeout);
        // An ACK that advances arms the next flight's probe.
        tx.acknowledge(&nacked(3, &[1, 2]), probe + rtt).unwrap();
        assert!(tx.probed.is_none());
    }

    #[test]
    fn a_tail_probe_answered_through_the_tail_marks_the_holes_lost() {
        let rtt = Duration::from_millis(100);
        let (mut tx, sent) = measured(rtt);
        for _ in 0..3 {
            tx.remember(message(), sent, false);
        }
        let probe = tx.deadline(sent).unwrap();
        let (seq, _) = tx.retransmit_pending(probe).unwrap().unwrap();
        assert!(tx.complete(seq, Some(probe)));
        tx.acknowledge(&nacked(3, &[1, 2]), probe + rtt).unwrap();
        let now = probe + rtt;
        assert_eq!(tx.repair(now).unwrap().cause, Cause::Lost);
        assert_eq!(tx.retransmit_pending(now).unwrap().unwrap().0, 1);
    }

    // No stream holds unacknowledged data in silence: it can send, has a
    // repair due, or has a timer no later than its backed-off timeout. A
    // first transmission held by a choke waits at most for the choke.
    fn assert_not_silent(tx: &SendWindow, now: Instant) {
        if tx.empty() || tx.room(now) || tx.repair(now).is_some() {
            return;
        }
        let bound = now + tx.rto.max(MAX_BACKOFF);
        let at = tx.deadline(now).expect("unacknowledged data has a timer");
        assert!(
            at <= bound || tx.pause == Some(at),
            "the timer is {:?} past the timeout",
            at - bound
        );
    }

    #[test]
    fn a_choke_holds_fresh_data_while_lost_packets_are_repaired_lowest_first() {
        let start = Instant::now();
        let ms = Duration::from_millis;
        let mut tx = SendWindow::new();
        tx.set_cap(u64::MAX, None);
        for _ in 0..10 {
            tx.remember(message(), start, false);
        }
        tx.acknowledge(&ack(0), start + ms(100)).unwrap();
        // 3 is reported missing and repaired.
        tx.acknowledge(&nacked(5, &[3]), start + ms(200)).unwrap();
        let at = start + ms(225);
        tx.detect_due(at);
        let (seq, _) = tx.retransmit_pending(at).unwrap().unwrap();
        assert_eq!(seq, 3);
        assert!(tx.complete(seq, Some(at)));
        tx.remember(message(), at, false);
        // Its repair is lost too, and so is 6. i2pd states 65535 when it
        // drops a packet it cannot place.
        let report = Packet {
            delay: Some(65_535),
            ..nacked(10, &[3, 6])
        };
        tx.acknowledge(&report, start + ms(425)).unwrap();
        assert_not_silent(&tx, start + ms(425));
        let now = start + ms(450);
        tx.detect_due(now);
        assert!(!tx.room(now));
        assert_eq!(tx.held(now), super::super::limits::Limit::Choke);
        // Every unacknowledged packet is lost and none is in flight: a
        // choke that held repairs left no timer but its own 65.5 s end.
        assert!(tx.order[SENT].head.is_none());
        assert_eq!(tx.deadline(now), Some(now));
        // 6 was found lost first; 3, which i2pd takes in order, goes first.
        for want in [3, 6] {
            let repair = tx.repair(now).unwrap();
            assert_eq!(repair.cause, Cause::Lost);
            let (seq, _) = tx.retransmit_pending(now).unwrap().unwrap();
            assert_eq!(seq, want);
            assert!(tx.complete(seq, Some(now)));
        }
        assert!(tx.retransmit_pending(now).unwrap().is_none());
        assert!(!tx.room(now));
        assert_not_silent(&tx, now);
        // An ACK through what was sent before the choke lifts it.
        let later = now + ms(200);
        tx.acknowledge(&ack(10), later).unwrap();
        assert!(tx.room(later));
    }

    #[test]
    fn a_repair_refused_locally_is_retried_under_a_choke_and_a_first_send_waits() {
        let start = Instant::now();
        let ms = Duration::from_millis;
        let mut tx = SendWindow::new();
        for _ in 0..4 {
            tx.remember(message(), start, false);
        }
        tx.acknowledge(&ack(0), start + ms(100)).unwrap();
        tx.acknowledge(&nacked(3, &[1]), start + ms(200)).unwrap();
        let now = start + ms(300);
        tx.detect_due(now);
        let (seq, _) = tx.retransmit_pending(now).unwrap().unwrap();
        // No path took it.
        assert!(tx.complete(seq, None));
        let choke = Packet {
            delay: Some(61_000),
            ..nacked(3, &[1])
        };
        tx.acknowledge(&choke, now).unwrap();
        assert_eq!(tx.deadline(now), Some(now));
        assert_eq!(tx.repair(now).unwrap().cause, Cause::Lost);
        let (again, _) = tx.retransmit_pending(now).unwrap().unwrap();
        assert_eq!(again, seq);
        assert!(tx.complete(again, Some(now)));
        assert_not_silent(&tx, now);
        // A first transmission no path took waits for the choke to lift.
        let fresh = tx.remember_pending(message(), false);
        assert!(tx.complete(fresh, None));
        assert!(tx.retry_pending(now).is_none());
        assert!(tx.deadline(now).is_some_and(|at| at > now));
        assert_not_silent(&tx, now);
    }

    #[test]
    fn timeouts_back_off_to_nine_seconds_unless_measured_longer_and_end_at_the_tenth() {
        let (mut tx, mut now) = measured(Duration::from_millis(100));
        tx.remember(message(), now, false);
        let started = now;
        let mut resends = 0;
        loop {
            assert_not_silent(&tx, now);
            let due = tx.deadline(now).unwrap();
            assert!(due > now && due - now <= MAX_BACKOFF);
            now = due;
            match tx.retransmit_pending(now) {
                Ok(Some((seq, _))) => {
                    resends += 1;
                    assert!(tx.complete(seq, Some(now)));
                }
                Ok(None) => panic!("the timer fired with nothing to send"),
                Err(Error::Timeout) => break,
                Err(other) => panic!("{other:?}"),
            }
            assert!(tx.rto <= MAX_BACKOFF);
        }
        // Ten resends, the first a tail probe, then the typed timeout:
        // about i2pd's 90 s, within Java's 90 s of silence before it probes.
        assert_eq!(resends, 10);
        assert!(now - started <= MAX_BACKOFF * 10);
        // A measured timer longer than the backoff bound is not doubled.
        let (mut tx, now) = measured(Duration::from_secs(12));
        let rto = tx.rto;
        assert!(rto > MAX_BACKOFF && rto <= MAX_RTO);
        tx.remember(message(), now, false);
        let due = tx.timeout_due().unwrap().1;
        assert_eq!(tx.repair(due).unwrap().cause, Cause::TailProbe);
        tx.retransmit(due).unwrap().unwrap();
        let due = tx.timeout_due().unwrap().1;
        assert_eq!(tx.repair(due).unwrap().cause, Cause::Timeout);
        tx.retransmit(due).unwrap().unwrap();
        assert_eq!(tx.rto, rto);
    }

    /// i2pd's test for a packet past its in-order point, as written: the
    /// distance to its highest saved packet is unsigned (Streaming.cpp:
    /// 351-379).
    fn i2pd_keeps(last: u32, saved: &std::collections::BTreeSet<u32>, seq: u32) -> bool {
        if seq == last + 1 {
            return true;
        }
        if seq - last >= 3 * 512 {
            return false;
        }
        let Some(&top) = saved.last() else {
            return seq - last < 256;
        };
        let (mut nacks, mut next) = (0u8, last + 1);
        for &held in saved {
            for _ in next..held {
                nacks = nacks.wrapping_add(1);
            }
            next = held + 1;
        }
        u32::from(nacks).wrapping_add(seq.wrapping_sub(top)) < 256
    }

    /// Java's: up to its window, `Connection.MAX_WINDOW_SIZE`, past the
    /// highest ready block (`canAccept`, MessageInputStream.java:135-136).
    fn java_keeps(last: u32, _: &std::collections::BTreeSet<u32>, seq: u32) -> bool {
        seq <= last + SPAN
    }

    // A peer that loses every other first transmission of a long run and
    // a burst, answering each round 100 ms later with i2pd's ACK: through
    // its highest packet, naming every hole. The stream moves path twice.
    // Every packet the peer does not yet hold is one it keeps.
    fn sends_only_what_the_peer_keeps(
        span: u32,
        keeps: impl Fn(u32, &std::collections::BTreeSet<u32>, u32) -> bool,
    ) -> bool {
        const TOTAL: u32 = 1500;
        let lost = |seq: u32| {
            (40..=70).contains(&seq) || (100..=900).contains(&seq) && seq.is_multiple_of(2)
        };
        let ms = Duration::from_millis;
        let start = Instant::now();
        let mut tx = SendWindow::new();
        tx.span = span;
        tx.set_cap(u64::MAX, None);
        // The SYN, answered.
        tx.remember(message(), start, false);
        tx.acknowledge(&ack(0), start + ms(100)).unwrap();
        let (mut last, mut saved) = (0u32, std::collections::BTreeSet::new());
        let mut first = std::collections::HashSet::new();
        let mut now = start + ms(100);
        let mut report: Option<Packet> = None;
        let mut bounded = false;
        let arrive = |seq: u32, last: &mut u32, saved: &mut std::collections::BTreeSet<u32>| {
            if seq <= *last || saved.contains(&seq) {
                return;
            }
            assert!(keeps(*last, saved, seq), "seq {seq} past {last} is dropped");
            saved.insert(seq);
            while saved.remove(&(*last + 1)) {
                *last += 1;
            }
        };
        for round in 0.. {
            assert!(round < 1000, "the transfer stalls");
            if let Some(report) = report.take() {
                tx.acknowledge(&report, now).unwrap();
            }
            tx.detect_due(now);
            match round {
                5 => tx.change_path(true, false),
                9 => tx.change_path(false, true),
                _ => {}
            }
            while let Some((seq, _)) = tx.retransmit_pending(now).unwrap() {
                assert!(tx.complete(seq, Some(now)));
                arrive(seq, &mut last, &mut saved);
            }
            while tx.next < TOTAL && tx.room(now) {
                let seq = tx.next;
                tx.remember(message(), now, false);
                if !(lost(seq) && first.insert(seq)) {
                    arrive(seq, &mut last, &mut saved);
                }
            }
            if tx.next < TOTAL && !tx.room(now) {
                bounded |=
                    tx.held(now) == super::super::limits::Limit::Ring && tx.next - tx.base < span;
            }
            assert_not_silent(&tx, now);
            if tx.next == TOTAL && tx.empty() {
                break;
            }
            let top = saved.last().copied().unwrap_or(last);
            let holes: Vec<u32> = (last + 1..top).filter(|s| !saved.contains(s)).collect();
            report = Some(nacked(top, &holes));
            now += ms(100);
        }
        bounded
    }

    #[test]
    fn no_packet_goes_where_i2pd_or_java_would_drop_it_through_loss_and_path_moves() {
        // Holes of every other packet reach i2pd's bound of 255 missing
        // inside the wide span; the bound holds the stream short of it.
        assert!(sends_only_what_the_peer_keeps(WIDE_SPAN, i2pd_keeps));
        // Java's window binds before any hole count does.
        sends_only_what_the_peer_keeps(SPAN, java_keeps);
        // Without holes the wide span is the whole ring.
        let now = Instant::now();
        let mut tx = SendWindow::new();
        tx.span = WIDE_SPAN;
        tx.set_cap(u64::MAX, None);
        while tx.room(now) {
            tx.remember(message(), now, false);
        }
        assert_eq!(tx.next, WIDE_SPAN);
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
                let rx = Receive::new(
                    &budget,
                    Arc::new(Reserve::new(&budget).unwrap()),
                    Arc::default(),
                );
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
