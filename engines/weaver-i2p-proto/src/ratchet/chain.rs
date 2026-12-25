// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Independent forward-only KDFs for session tags and message keys.

use super::{Error, Key, Result, Tag, hkdf_sha256};
use std::collections::VecDeque;
use zeroize::Zeroizing;

const LIMIT: usize = u16::MAX as usize + 1;
/// The most a window looks ahead, at any receive rate: i2pd's ceiling
/// (ECIESX25519AEADRatchetSession `ECIESX25519_MAX_NUM_GENERATED_TAGS`),
/// two and a half times Java I2P's (RatchetSKM `MAX_RCV_WINDOW_ES`, 320).
/// A peer sending 3,000 messages a second may lose a quarter second of
/// them in a row and still be read.
pub(super) const AHEAD: usize = 800;
/// The look-ahead of a session reading 160 messages a loss period: the
/// working figure per-address reach is measured at. A session reading
/// faster grows past it, up to `AHEAD`, as its rate needs.
pub(super) const WORKING_AHEAD: usize = 160;
/// The look-ahead of a quiet session's window, and the span of a new
/// tagset's window while growth is held.
pub(super) const MIN_AHEAD: usize = 24;
/// How long a sender goes on sending to a lease that stopped answering
/// before it moves to another: what it sends meanwhile is lost, and the
/// look-ahead reaches past it at the rate the peer sends. Java I2P keeps a
/// cached lease until a reply times out, 55 s after the message that asked
/// for one, and asks at most every 60 s (OutboundClientMessageOneShotJob
/// `REPLY_TIMEOUT_MS_MIN`, `REPLY_REQUEST_INTERVAL`), so up to 115 s; i2pd
/// moves to another lease on its second resend, with the timeout capped at
/// 9 s (Streaming `INITIAL_RTO`, `HandleResendTimer`), so within 18 s.
/// The longer of the two.
pub const LOSS_SECONDS: u32 = 115;
/// The most tags a held window adds for one message once it looks half its
/// span ahead: the one it read and another, so what lost messages took is
/// made good without the journal growing past one message's changes.
const REFILL: usize = 2;
/// The positions one window spans at most: as many behind the newest
/// message read as ahead of it, for messages that arrive out of order, as
/// Java I2P and i2pd keep (RatchetTagSet `addTags` trims at the look-ahead;
/// i2pd `HandleExistingSessionMessage` at index less 800), and that
/// message's own.
pub(super) const SLOTS: usize = 2 * AHEAD + 1;

/// The most heap bytes one window holds: its full span, at the capacity
/// the queue rounds it up to.
pub(super) const WINDOW_MAX: usize = SLOTS.next_power_of_two() * size_of::<Option<Entry>>();
/// What a window holds at its full look-ahead with nothing lost.
pub(super) const WINDOW_FULL: usize = window_bytes(AHEAD);
/// What a window holds at the working look-ahead with nothing lost.
pub(super) const WINDOW_WORKING: usize = window_bytes(WORKING_AHEAD);
/// What a window holds at its opening look-ahead.
pub(super) const WINDOW_MIN: usize = window_bytes(MIN_AHEAD);

/// The span a new window opens at: `span` within the look-ahead bounds,
/// or the quiet span while growth is held.
pub(super) fn opening_span(growth: Growth, span: usize) -> usize {
    match growth {
        Growth::Allowed => span.clamp(MIN_AHEAD, AHEAD),
        Growth::Held => MIN_AHEAD,
    }
}

/// What a new window opening at `span` holds: its span, at the capacity
/// the queue rounds it up to.
pub(super) const fn window_bytes(span: usize) -> usize {
    span.next_power_of_two() * size_of::<Option<Entry>>()
}

/// Messages read in the last `LOSS_SECONDS`, on the caller's clock: the
/// previous period's count, weighted by the part of it still inside the
/// last `LOSS_SECONDS`, and the current period's. Constant work a message.
#[derive(Default)]
pub(super) struct Rate {
    start: u32,
    current: u32,
    previous: u32,
}

impl Rate {
    pub fn record(&mut self, now: u32) {
        let elapsed = now.saturating_sub(self.start);
        if elapsed >= 2 * LOSS_SECONDS {
            (self.start, self.previous, self.current) = (now, 0, 0);
        } else if elapsed >= LOSS_SECONDS {
            (self.start, self.previous, self.current) =
                (self.start + LOSS_SECONDS, self.current, 0);
        }
        self.current = self.current.saturating_add(1);
    }

    fn expected(&self, now: u32) -> u64 {
        let period = u64::from(LOSS_SECONDS);
        let elapsed = u64::from(now.saturating_sub(self.start));
        let (previous, current, into) = if elapsed >= 2 * period {
            return 0;
        } else if elapsed >= period {
            (self.current, 0, elapsed - period)
        } else {
            (self.previous, self.current, elapsed)
        };
        u64::from(previous) * (period - into) / period + u64::from(current)
    }

    /// The look-ahead the rate needs: the messages a peer sends in
    /// `LOSS_SECONDS`, between the quiet span and the most.
    pub fn span(&self, now: u32) -> usize {
        usize::try_from(self.expected(now))
            .unwrap_or(usize::MAX)
            .clamp(MIN_AHEAD, AHEAD)
    }
}

/// Whether a receive window may take more memory to look further ahead.
/// The caller decides from its own budget; held growth is never a failure.
///
/// A held window still slides. Each message it opens retires its tag and
/// exposes the next one, and where lost messages would keep it in place it
/// gives up the oldest tags not read, so it always looks at least half its
/// span past the newest message read. A loss run longer than what it looks
/// ahead leaves the peer's later tags outside the window, and a message
/// later than what it keeps behind is not read. Peers tolerate a small
/// look-ahead: Java I2P opens each tagset with 24 tags and grows it with
/// use up to 320 (RatchetSKM `MIN_RCV_WINDOW_ES`, `MAX_RCV_WINDOW_ES`;
/// RatchetTagSet `addTags`), and i2pd opens with 24 and grows by twice the
/// index used (ECIESX25519AEADRatchetSession `HandleNextMessage`,
/// `ECIESX25519_MIN_NUM_GENERATED_TAGS`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum Growth {
    /// The window looks as far ahead as the receive rate needs.
    #[default]
    Allowed,
    /// The window keeps the memory it holds: it slides at its current span,
    /// over lost messages too, and a new tagset's window opens at the quiet
    /// look-ahead.
    Held,
}

pub(super) struct Chain {
    pub id: u16,
    pub next: usize,
    pub root: Key,
    tags: Key,
    constant: Key,
    keys: Key,
}

fn key(data: &[u8]) -> Key {
    let mut key = Zeroizing::new([0; 32]);
    key.copy_from_slice(data);
    key
}

impl Chain {
    pub fn new(root: &[u8; 32], seed: &[u8], id: u16) -> Result<Self> {
        let step = hkdf_sha256::<64>(root, seed, b"KDFDHRatchetStep")?;
        let pair = hkdf_sha256::<64>(&step[32..], &[], b"TagAndKeyGenKeys")?;
        let tags = hkdf_sha256::<64>(&pair[..32], &[], b"STInitialization")?;
        Ok(Self {
            id,
            next: 0,
            root: key(&step[..32]),
            tags: key(&tags[..32]),
            constant: key(&tags[32..]),
            keys: key(&pair[32..]),
        })
    }

    pub fn next_tag(&mut self) -> Result<Tag> {
        if self.next >= LIMIT {
            return Err(Error::Exhausted);
        }
        let out = hkdf_sha256::<64>(&self.tags[..], &self.constant[..], b"SessionTagKeyGen")?;
        let mut tag = [0; 8];
        tag.copy_from_slice(&out[32..40]);
        self.tags.copy_from_slice(&out[..32]);
        self.next += 1;
        Ok(tag)
    }

    pub fn step(&mut self) -> Result<(Tag, Key)> {
        let out = hkdf_sha256::<64>(&self.keys[..], &[], b"SymmetricRatchet")?;
        let tag = self.next_tag()?;
        self.keys.copy_from_slice(&out[..32]);
        Ok((tag, key(&out[32..])))
    }
}

struct Entry {
    tag: Tag,
    key: Key,
    // The next message number in this entry's tag bucket.
    link: Option<u16>,
}

/// The live entries cover message numbers `base..chain.next`, so the
/// window holds only the span the peer has opened, at most `SLOTS`. The
/// span follows the receive rate: as it falls, the window stops deriving
/// tags until the peer's messages have used the surplus, and gives the
/// memory back. Tags already derived stay until used or retired with the
/// tagset: the chain only steps forward. For
/// packets arriving by tag, the first uniformly random tag byte picks a
/// bucket. Both the index and skipped keys have a fixed maximum size, even
/// under reordering.
pub(super) struct Window {
    pub chain: Chain,
    slots: VecDeque<Option<Entry>>,
    base: usize,
    live: usize,
    buckets: [Option<u16>; 256],
    floor: usize,
    growth: Growth,
    // The most message numbers the window spans while growth is held.
    held_span: usize,
}

impl Window {
    /// A window looking `span` ahead, or the quiet span while held.
    pub fn new(chain: Chain, growth: Growth, span: usize) -> Result<Self> {
        let base = chain.next;
        let mut window = Self {
            chain,
            slots: VecDeque::new(),
            base,
            live: 0,
            buckets: [None; 256],
            floor: 0,
            growth,
            held_span: 0,
        };
        let span = opening_span(growth, span);
        window.held_span = span;
        for _ in 0..span {
            window.add()?;
        }
        Ok(window)
    }

    pub fn growth(&self) -> Growth {
        self.growth
    }

    /// Hold the window at the span it covers now, or let it grow again.
    pub fn set_growth(&mut self, growth: Growth) {
        if growth == Growth::Held && self.growth == Growth::Allowed {
            self.held_span = self.slots.len();
        }
        self.growth = growth;
    }

    // Growth is allowed, or another tag keeps the span the window held.
    fn may_add(&self) -> bool {
        match self.growth {
            Growth::Allowed => true,
            Growth::Held => self.slots.len() < self.held_span,
        }
    }

    /// Heap bytes the window holds now.
    pub fn held_bytes(&self) -> usize {
        self.slots.capacity() * size_of::<Option<Entry>>()
    }

    /// The tags the window holds.
    pub fn len(&self) -> usize {
        self.live
    }

    pub fn tags(&self) -> impl Iterator<Item = Tag> + '_ {
        self.slots.iter().flatten().map(|e| e.tag)
    }

    fn entry(&self, number: usize) -> Option<&Entry> {
        self.slots.get(number.checked_sub(self.base)?)?.as_ref()
    }

    pub fn lookup(&self, tag: &Tag) -> Option<(u16, &Key)> {
        let mut link = self.buckets[usize::from(tag[0])];
        while let Some(number) = link {
            let e = self.entry(usize::from(number))?;
            if e.tag == *tag {
                return Some((number, &e.key));
            }
            link = e.link;
        }
        None
    }

    fn add(&mut self) -> Result<Tag> {
        let number = u16::try_from(self.chain.next).map_err(|_| Error::Exhausted)?;
        // The oldest live entry would share this one's ring position.
        if self.slots.len() >= SLOTS {
            return Err(Error::Tag);
        }
        let (tag, key) = self.chain.step()?;
        if self.lookup(&tag).is_some() {
            return Err(Error::Tag);
        }
        let link = self.buckets[usize::from(tag[0])].replace(number);
        if self.slots.is_empty() {
            self.base = usize::from(number);
        }
        self.slots.push_back(Some(Entry { tag, key, link }));
        self.live += 1;
        Ok(tag)
    }

    fn remove(&mut self, number: usize) -> Option<Tag> {
        let index = number.checked_sub(self.base)?;
        let entry = self.slots.get_mut(index)?.take()?;
        self.live -= 1;
        let mut link = &mut self.buckets[usize::from(entry.tag[0])];
        while let Some(at) = *link {
            if usize::from(at) == number {
                *link = entry.link;
                break;
            }
            let next = usize::from(at).checked_sub(self.base)?;
            link = &mut self.slots.get_mut(next)?.as_mut()?.link;
        }
        while self.slots.front().is_some_and(Option::is_none) {
            self.slots.pop_front();
            self.base += 1;
        }
        // The key zeroizes as the entry drops.
        Some(entry.tag)
    }

    /// Move the receive window only after AEAD authentication, to look
    /// `span` ahead. Work is proportional to the number of newly exposed
    /// and retired positions, and to the window once as it shrinks.
    pub fn consume(
        &mut self,
        number: u16,
        span: usize,
        mut notify: impl FnMut(super::TagChange),
    ) -> Result<()> {
        use super::TagChange::{Add, Remove};
        let n = usize::from(number);
        notify(Remove(self.remove(n).ok_or(Error::Tag)?));
        let ahead = span.clamp(MIN_AHEAD, AHEAD);
        let floor = n.saturating_sub(ahead);
        for old in self.floor..floor {
            if let Some(tag) = self.remove(old) {
                notify(Remove(tag));
            }
        }
        self.floor = self.floor.max(floor);
        // A held window looks this far ahead whatever was lost. Past it, it
        // fills again `REFILL` tags a message.
        let reach = n + 1 + ahead.min(self.held_span / 2);
        let first = self.chain.next;
        for _ in first..(n + 1 + ahead).min(LIMIT) {
            let reached = self.chain.next >= reach;
            if reached && self.growth == Growth::Held && self.chain.next - first >= REFILL {
                break;
            }
            if !self.may_add() {
                if reached {
                    break;
                }
                // The front is live and, short of the reach, behind `n`.
                if let Some(tag) = self.remove(self.base) {
                    notify(Remove(tag));
                }
            }
            notify(Add(self.add()?));
        }
        // Give the memory back once the window fits in half of it: the
        // queue doubles as it grows, so it halves as it shrinks.
        let fit = self.slots.len().max(ahead).next_power_of_two();
        if self.slots.capacity() >= 2 * fit {
            self.slots.shrink_to(fit);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A first window holds the 24 tags a new session opens, and grows to
    // the full span only as the peer's messages move it on.
    #[test]
    fn a_window_holds_the_span_the_peer_has_opened() {
        let mut window = Window::new(
            Chain::new(&[7; 32], b"s", 0).unwrap(),
            Growth::Allowed,
            MIN_AHEAD,
        )
        .unwrap();
        let entry = size_of::<Option<Entry>>();
        assert_eq!(window.tags().count(), 24);
        assert_eq!(window.len(), 24);
        assert!(window.held_bytes() <= 32 * entry);
        let mut rate = Rate::default();
        for n in 0..1000 {
            rate.record(5);
            window.consume(n, rate.span(5), |_| {}).unwrap();
        }
        assert_eq!(window.tags().count(), AHEAD);
        assert_eq!(window.len(), AHEAD);
        assert!(window.held_bytes() <= WINDOW_MAX);
        let _ = entry;
    }

    // The span is the messages read in the last `LOSS_SECONDS`, between
    // the quiet span and the most, and falls as the reads stop.
    #[test]
    fn the_span_follows_the_messages_of_the_last_loss_period() {
        let mut rate = Rate::default();
        assert_eq!(rate.span(1000), MIN_AHEAD);
        for second in 1000..1100 {
            rate.record(second);
        }
        assert_eq!(rate.span(1099), 100);
        for _ in 0..200 {
            rate.record(1100);
        }
        assert_eq!(rate.span(1100), 300);
        for _ in 0..AHEAD {
            rate.record(1100);
        }
        assert_eq!(rate.span(1100), AHEAD);
        // Half a period on, half of the full one is still inside it.
        let full = 300 + AHEAD as u64;
        let half = 1000 + LOSS_SECONDS + LOSS_SECONDS / 2;
        assert_eq!(
            rate.expected(half),
            full * u64::from(LOSS_SECONDS - LOSS_SECONDS / 2) / u64::from(LOSS_SECONDS)
        );
        assert_eq!(rate.span(1000 + 2 * LOSS_SECONDS), MIN_AHEAD);
        // One message every ten seconds keeps a window at the quiet span.
        let mut slow = Rate::default();
        for k in 0..100 {
            slow.record(10 * k);
        }
        assert_eq!(slow.span(990), MIN_AHEAD);
    }
}
