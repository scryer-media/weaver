// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Existing-session message protection and independent DH rotation in
//! each direction. No key or nonce is ever reset on an active chain.

use super::{
    ChaChaPoly, Error, MAX_TAGS, MAX_WIRE, Materials, Plain, Result, Tag, X25519,
    chain::{
        AHEAD, Chain, Growth, MIN_AHEAD, Rate, WINDOW_FULL, WINDOW_MIN, WINDOW_WORKING,
        WORKING_AHEAD, Window, opening_span, window_bytes,
    },
    hkdf_sha256,
    payload::{self, Block, NextKey, Stage},
};
use zeroize::Zeroizing;

const REKEY: usize = 4096;
const MAX_ACKS: usize = 32;

/// The most bytes a session holds: two full receive windows, a full
/// journal and a full acknowledgement queue.
pub const MAX_HELD: usize = size_of::<Session>()
    + 2 * super::chain::WINDOW_MAX
    + (MAX_TAGS * 2 + 1).next_power_of_two() * size_of::<TagChange>()
    + (MAX_ACKS * 4).next_power_of_two();

/// What a quiet session holds: one window at the quiet look-ahead and a
/// journal drained after each message.
pub const QUIET_HELD: usize =
    size_of::<Session>() + WINDOW_MIN + WORKING_JOURNAL * size_of::<TagChange>();
/// The tags that window holds.
pub const QUIET_TAGS: usize = MIN_AHEAD;
/// What a session at the working receive rate holds when it steps its
/// keys while growth is held: one window at the working look-ahead, one
/// at the quiet look-ahead, and a journal drained after each message.
pub const WORKING_HELD: usize = QUIET_HELD + WINDOW_WORKING;
/// The tags those two windows hold.
pub const WORKING_TAGS: usize = WORKING_AHEAD + MIN_AHEAD;
/// What a session at the most receive rate holds when it steps its keys
/// while growth is held: as `WORKING_HELD`, with the old window at its
/// full look-ahead.
pub const CEILING_HELD: usize = QUIET_HELD + WINDOW_FULL;
/// The tags those two windows hold.
pub const CEILING_TAGS: usize = AHEAD + MIN_AHEAD;
/// The most one message adds to a session while growth is allowed: a new
/// tagset's window at its full look-ahead, and the journal entries of the
/// step that retires the oldest window's tags and adds the new one's.
pub const GROWTH_HELD: usize =
    WINDOW_FULL + (MAX_TAGS / 2 + AHEAD).next_power_of_two() * size_of::<TagChange>();
/// The tags that window holds.
pub const GROWTH_TAGS: usize = AHEAD;

/// What a key step adds to a session before it gives back the window it
/// retires: the new tagset's window, the journal entries that retire the
/// old window's tags and add the new one's, and the tags the new window
/// holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Step {
    pub held: usize,
    pub tags: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TagChange {
    Add(Tag),
    Remove(Tag),
    /// The caller missed updates. Clear only this session's index before
    /// processing the following Add events.
    Reset,
}

struct Journal {
    entries: Vec<TagChange>,
    reset: bool,
}

impl Journal {
    fn push(&mut self, change: TagChange) {
        if self.entries.len() == MAX_TAGS * 2 {
            self.reset = true;
        }
        if !self.reset {
            self.entries.push(change);
        }
    }

    // The capacity the journal holds once `trim` has run and `more`
    // entries are pushed.
    fn capacity_after(&self, more: usize) -> usize {
        let mut capacity = self.entries.capacity();
        if self.entries.is_empty() {
            capacity = capacity.min(WORKING_JOURNAL);
        }
        if self.reset {
            return capacity;
        }
        let len = (self.entries.len() + more).min(MAX_TAGS * 2);
        while capacity < len {
            capacity = (capacity * 2).max(WORKING_JOURNAL);
        }
        capacity
    }

    // A key step fills the journal with a window's worth of changes. Once
    // the caller has drained them, give that memory back down to what one
    // message's changes take.
    fn trim(&mut self) {
        if self.entries.is_empty() && self.entries.capacity() > WORKING_JOURNAL {
            self.entries.shrink_to(WORKING_JOURNAL);
        }
    }
}

/// Journal entries one message's changes take: a vector's first
/// allocation holds four.
const WORKING_JOURNAL: usize = 4;

#[derive(Default)]
struct Dh {
    local: Option<X25519>,
    remote: Option<[u8; 32]>,
}

impl Dh {
    fn generate(&mut self, fill: &mut impl FnMut(&mut [u8])) -> Result<[u8; 32]> {
        let mut seed = Zeroizing::new([0; 32]);
        fill(&mut seed[..]);
        let key = X25519::new(&seed)?;
        let public = key.public_key()?;
        self.local = Some(key);
        Ok(public)
    }

    fn advance(&mut self, chain: &Chain, block: NextKey) -> Result<Chain> {
        let peer = block.public.or(self.remote).ok_or(Error::Key)?;
        let shared = self.local.as_ref().ok_or(Error::Key)?.agree(&peer)?;
        let seed = hkdf_sha256::<32>(&shared[..], &[], b"XDHRatchetTagSet")?;
        let id = chain.id.checked_add(1).ok_or(Error::Exhausted)?;
        let next = Chain::new(&chain.root, &seed[..], id)?;
        self.remote = Some(peer);
        Ok(next)
    }
}

/// Whether a send takes the key step the peer's forward key owes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyStep {
    /// Step the receive keys and send the reverse key.
    Take,
    /// Keep the current receive tagset; the step waits for a later send.
    Defer,
}

pub struct Session {
    send: Chain,
    recv: Window,
    previous: Option<Window>,
    outbound: Dh,
    inbound: Dh,
    forward: Option<NextKey>,
    reverse: Option<NextKey>,
    offer: Option<NextKey>,
    // The last `prepare` deferred the offer: the next seal may go out
    // without its step.
    deferred: bool,
    acks: Vec<u8>,
    journal: Journal,
    rate: Rate,
}

fn nonce(number: u16) -> [u8; 12] {
    let mut iv = [0; 12];
    iv[4..6].copy_from_slice(&number.to_le_bytes());
    iv
}

impl Session {
    pub(super) fn new(materials: Materials, initiator: bool) -> Result<Self> {
        let ab = Chain::new(&materials.root, &materials.keys[..32], 0)?;
        let ba = Chain::new(&materials.root, &materials.keys[32..], 0)?;
        let (send, receive) = if initiator { (ab, ba) } else { (ba, ab) };
        Ok(Self {
            send,
            recv: Window::new(receive, Growth::Allowed, MIN_AHEAD)?,
            previous: None,
            outbound: Dh::default(),
            inbound: Dh::default(),
            forward: None,
            reverse: None,
            offer: None,
            deferred: false,
            acks: Vec::new(),
            journal: Journal {
                entries: Vec::new(),
                reset: false,
            },
            rate: Rate::default(),
        })
    }

    /// Bytes the session holds now, itself included: tag windows grow as
    /// the peer's messages open them, and queues as they fill.
    pub fn held_bytes(&self) -> usize {
        size_of::<Self>()
            + self.recv.held_bytes()
            + self.previous.as_ref().map_or(0, Window::held_bytes)
            + self.journal.entries.capacity() * size_of::<TagChange>()
            + self.acks.capacity()
    }

    /// Whether the receive windows may take more memory. A new tagset's
    /// window always opens, at its opening span while growth is held.
    pub fn set_growth(&mut self, growth: Growth) {
        self.recv.set_growth(growth);
        if let Some(old) = &mut self.previous {
            old.set_growth(growth);
        }
    }

    /// What the next `prepare` at `now` adds when it steps the receive
    /// keys, at the growth set last; None when no step is owed.
    pub fn step(&self, now: u32) -> Option<Step> {
        self.offer?;
        let span = opening_span(self.recv.growth(), self.rate.span(now));
        let retired = self.previous.as_ref().map_or(0, Window::len);
        let journal = self.journal.capacity_after(retired + span);
        let grown = journal.saturating_sub(self.journal.entries.capacity());
        Some(Step {
            held: window_bytes(span) + grown * size_of::<TagChange>(),
            tags: span,
        })
    }

    /// Whether the receive rate at `now` needs more than the quiet
    /// look-ahead: the next message, or the next tagset, may grow the
    /// windows.
    pub fn busy(&self, now: u32) -> bool {
        self.rate.span(now) > MIN_AHEAD
    }

    /// The tags the session's receive windows hold.
    pub fn tag_count(&self) -> usize {
        self.recv.len() + self.previous.as_ref().map_or(0, Window::len)
    }

    /// Seed the caller's per-address tag index once, then drain changes.
    pub fn tags(&self) -> impl Iterator<Item = Tag> + '_ {
        self.recv
            .tags()
            .chain(self.previous.iter().flat_map(Window::tags))
    }

    /// Apply after prepare, open and retire_previous, including on error.
    /// A bounded journal prevents a stalled caller accumulating updates.
    pub fn changes(&mut self) -> impl Iterator<Item = TagChange> + '_ {
        if self.journal.reset {
            self.journal.reset = false;
            let entries = &mut self.journal.entries;
            entries.clear();
            entries.push(TagChange::Reset);
            entries.extend(self.recv.tags().map(TagChange::Add));
            if let Some(old) = &self.previous {
                entries.extend(old.tags().map(TagChange::Add));
            }
        }
        self.journal.entries.drain(..)
    }

    /// Arm a three-minute timer for the preceding generation on a change.
    pub fn receive_generation(&self) -> u16 {
        self.recv.chain.id
    }

    pub fn retire_previous(&mut self) {
        if let Some(old) = self.previous.take() {
            for tag in old.tags() {
                self.journal.push(TagChange::Remove(tag));
            }
        }
    }

    pub fn needs_reply(&self) -> bool {
        self.offer.is_some() || !self.acks.is_empty()
    }

    /// Whether the next send requires a key exchange before sealing.
    pub fn needs_prepare(&self) -> bool {
        self.offer.is_some() || !self.forward_ready()
    }

    // Whether the send chain needs no new forward key before sealing.
    fn forward_ready(&self) -> bool {
        self.send.next < REKEY || self.forward.is_some()
    }

    /// Before sending, prepare any outstanding reverse key and initiate a
    /// new outbound DH step if needed. Only key generation draws entropy.
    /// A new tagset's window opens at the span the receive rate at `now`
    /// needs.
    pub fn prepare(&mut self, fill: impl FnMut(&mut [u8]), now: u32) -> Result<()> {
        self.prepare_with(fill, now, KeyStep::Take)
    }

    /// `prepare`, taking the peer's forward key only at `KeyStep::Take`.
    /// Deferred, the message seals on the current tagsets with no reverse
    /// key, and the step stays owed: `step` still reports it.
    pub fn prepare_with(
        &mut self,
        mut fill: impl FnMut(&mut [u8]),
        now: u32,
        key_step: KeyStep,
    ) -> Result<()> {
        self.journal.trim();
        self.deferred = self.offer.is_some() && key_step == KeyStep::Defer;
        if let (Some(offer), KeyStep::Take) = (self.offer, key_step) {
            let public = if offer.request {
                Some(self.inbound.generate(&mut fill)?)
            } else {
                None
            };
            let next = self.inbound.advance(&self.recv.chain, offer)?;
            let id = (next.id - 1) / 2;
            self.retire_previous();
            let window = Window::new(next, self.recv.growth(), self.rate.span(now))?;
            for tag in window.tags() {
                self.journal.push(TagChange::Add(tag));
            }
            self.previous = Some(std::mem::replace(&mut self.recv, window));
            self.reverse = Some(NextKey {
                id,
                public,
                reverse: true,
                request: false,
            });
            self.offer = None;
        }
        if self.send.next >= REKEY && self.forward.is_none() {
            self.request_step(&mut fill)?;
        }
        Ok(())
    }

    fn request_step(&mut self, fill: &mut impl FnMut(&mut [u8])) -> Result<()> {
        let next = self.send.id.checked_add(1).ok_or(Error::Exhausted)?;
        // Both keys change on the first step, then the peers alternate.
        let public = if next == 1 || next.is_multiple_of(2) {
            Some(self.outbound.generate(fill)?)
        } else {
            None
        };
        self.forward = Some(NextKey {
            id: next / 2,
            reverse: false,
            request: !next.is_multiple_of(2),
            public,
        });
        Ok(())
    }

    /// The pair returned in an ACK if the next message requests one.
    pub fn next_message(&self) -> Result<(u16, u16)> {
        let number = u16::try_from(self.send.next).map_err(|_| Error::Exhausted)?;
        Ok((self.send.id, number))
    }

    /// Send an existing-session payload. NextKey and queued ACK blocks are
    /// prepended so that any padding in the supplied payload stays last.
    pub fn seal(&mut self, payload: &[u8]) -> Result<Vec<u8>> {
        let mut has_key = false;
        let mut count = 0;
        payload::scan(payload, Stage::Existing, |block| {
            count += 1;
            has_key |= matches!(block, Block::NextKey(_));
        })?;
        if has_key {
            return Err(Error::Payload);
        }
        self.seal_message(0, count, payload.len(), |wire| {
            wire.extend_from_slice(payload);
            Ok(())
        })
    }

    /// Encode and seal in the final buffer. The reserved standard header
    /// and Garlic length are outside the authenticated session message.
    pub fn seal_garlic(&mut self, blocks: &[Block<'_>]) -> Result<Vec<u8>> {
        let len = payload::encoded_len(blocks)?;
        if blocks.iter().any(|b| matches!(b, Block::NextKey(_))) {
            return Err(Error::Payload);
        }
        self.seal_message(
            crate::i2np::Header::Standard.size() + 4,
            blocks.len(),
            len,
            |wire| payload::append(blocks, wire),
        )
    }

    /// Seal blocks the caller has already checked.
    pub(super) fn seal_message(
        &mut self,
        headroom: usize,
        count: usize,
        payload_len: usize,
        append: impl FnOnce(&mut Vec<u8>) -> Result<()>,
    ) -> Result<Vec<u8>> {
        let deferred = std::mem::take(&mut self.deferred);
        if self.needs_prepare() && !(deferred && self.forward_ready()) {
            return Err(Error::Prepare);
        }
        let (_, number) = self.next_message()?;
        let mut control = [Block::AckRequest; 3];
        let mut used = 0;
        if let Some(key) = self.forward {
            control[used] = Block::NextKey(key);
            used += 1;
        }
        if let Some(key) = self.reverse {
            control[used] = Block::NextKey(key);
            used += 1;
        }
        if !self.acks.is_empty() {
            control[used] = Block::Ack(&self.acks);
            used += 1;
        }
        let control = &control[..used];
        if count + control.len() > payload::MAX_BLOCKS {
            return Err(Error::Length);
        }
        let len = payload::encoded_len(control)? + payload_len + 24;
        if len > MAX_WIRE {
            return Err(Error::Length);
        }
        let mut wire = Zeroizing::new(Vec::with_capacity(headroom + len));
        wire.resize(headroom + 8, 0);
        payload::append(control, &mut wire)?;
        append(&mut wire)?;
        debug_assert_eq!(wire.len() + 16, headroom + len);
        let (tag, key) = self.send.step()?;
        wire[headroom..headroom + 8].copy_from_slice(&tag);
        let auth = ChaChaPoly::new(&key)?.seal_detached(
            nonce(number),
            &tag,
            &mut wire[headroom + tag.len()..],
        )?;
        wire.extend_from_slice(auth.as_ref());
        self.acks.clear();
        Ok(std::mem::take(&mut *wire))
    }

    /// Open a message read at `now`, on the caller's clock: the windows
    /// look as far ahead as the receive rate needs.
    pub fn open(&mut self, wire: &[u8], now: u32) -> Result<Plain> {
        self.journal.trim();
        if !(24..=MAX_WIRE).contains(&wire.len()) {
            return Err(Error::Length);
        }
        let (tag, body) = wire.split_first_chunk::<8>().ok_or(Error::Length)?;
        let (window, current, number, cipher) = if let Some((n, key)) = self.recv.lookup(tag) {
            let cipher = ChaChaPoly::new(key)?;
            (&mut self.recv, true, n, cipher)
        } else {
            let old = self.previous.as_mut().ok_or(Error::Tag)?;
            let (n, key) = old.lookup(tag).ok_or(Error::Tag)?;
            let cipher = ChaChaPoly::new(key)?;
            (old, false, n, cipher)
        };
        let mut plain = Zeroizing::new(body.to_vec());
        cipher.open(nonce(number), tag, &mut plain)?;
        // An authenticated message spends its tag on every outcome, so a
        // replay of one whose payload is refused is refused by tag too.
        let id = window.chain.id;
        self.rate.record(now);
        let span = self.rate.span(now);
        window.consume(number, span, |event| self.journal.push(event))?;
        let mut ack = false;
        let mut reverse = None;
        let mut forward = None;
        payload::scan(&plain, Stage::Existing, |block| match block {
            Block::NextKey(key) if key.reverse => reverse = Some(key),
            Block::NextKey(key) if current => forward = Some(key),
            Block::AckRequest => ack = true,
            _ => {}
        })?;
        if let Some(offer) = forward {
            let next = id.checked_add(1).ok_or(Error::Exhausted)?;
            if offer.id != next / 2
                || offer.request == next.is_multiple_of(2)
                || offer.public.is_some() != (next == 1 || next.is_multiple_of(2))
                || self.offer.is_some_and(|previous| previous != offer)
            {
                return Err(Error::Key);
            }
        }
        if let Some(response) = reverse
            && self.forward.is_some()
        {
            let next = self.send.id.checked_add(1).ok_or(Error::Exhausted)?;
            // Late reverse blocks from a previous generation are harmless.
            if response.id == (next - 1) / 2 && response.public.is_some() != next.is_multiple_of(2)
            {
                self.send = self.outbound.advance(&self.send, response)?;
                self.forward = None;
            }
        }
        if current {
            self.reverse = None;
        }
        if let Some(next) = forward {
            self.offer = Some(next);
        }
        if ack && self.acks.len() < MAX_ACKS * 4 {
            self.acks.extend_from_slice(&id.to_be_bytes());
            self.acks.extend_from_slice(&number.to_be_bytes());
        }
        Ok(plain)
    }
}
