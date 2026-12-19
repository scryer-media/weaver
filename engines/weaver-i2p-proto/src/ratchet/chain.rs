// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Independent forward-only KDFs for session tags and message keys.

use super::{Error, Key, MAX_TAGS, Result, Tag, hkdf_sha256};
use std::collections::VecDeque;
use zeroize::Zeroizing;

const LIMIT: usize = u16::MAX as usize + 1;
/// The look-ahead a window keeps once it has grown.
pub(super) const AHEAD: usize = 160;
/// The look-ahead a window opens with, and the span of a new tagset's
/// window while growth is held.
pub(super) const MIN_AHEAD: usize = 24;
const SLOTS: usize = MAX_TAGS / 2;

/// The most heap bytes one window holds: its full span, at the capacity
/// the queue rounds it up to.
pub(super) const WINDOW_MAX: usize = SLOTS.next_power_of_two() * size_of::<Option<Entry>>();
/// What a window holds at its full look-ahead with nothing lost.
pub(super) const WINDOW_FULL: usize = AHEAD.next_power_of_two() * size_of::<Option<Entry>>();
/// What a window holds at its opening look-ahead.
pub(super) const WINDOW_MIN: usize = MIN_AHEAD.next_power_of_two() * size_of::<Option<Entry>>();

/// Whether a receive window may take more memory to look further ahead.
/// The caller decides from its own budget; held growth is never a failure.
///
/// A held window still slides: each message it opens retires its tag and
/// exposes the next one, so a peer sending in order, with no loss, is
/// always read. Only a loss run longer than the held span leaves the
/// peer's later tags outside the window. Peers tolerate a small
/// look-ahead: Java I2P opens each tagset with 24 tags and grows it with
/// use up to 320 (RatchetSKM `MIN_RCV_WINDOW_ES`, `MAX_RCV_WINDOW_ES`;
/// RatchetTagSet `addTags`), and i2pd opens with 24 and grows by twice the
/// index used (ECIESX25519AEADRatchetSession `HandleNextMessage`,
/// `ECIESX25519_MIN_NUM_GENERATED_TAGS`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum Growth {
    /// The window keeps its full look-ahead.
    #[default]
    Allowed,
    /// The window keeps the memory it holds: it slides at its current span,
    /// and a new tagset's window opens at the opening look-ahead.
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
/// window holds only the span the peer has opened, at most `SLOTS`. For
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
    pub fn new(chain: Chain, growth: Growth) -> Result<Self> {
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
        let span = match growth {
            Growth::Allowed => window.ahead(0),
            Growth::Held => window.ahead(0).min(MIN_AHEAD),
        };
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

    fn ahead(&self, n: usize) -> usize {
        if self.chain.id == 0 {
            (MIN_AHEAD + n / 4).min(AHEAD)
        } else {
            AHEAD
        }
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

    /// Move the receive window only after AEAD authentication. Work is
    /// proportional to the number of newly exposed and retired positions.
    pub fn consume(&mut self, number: u16, mut notify: impl FnMut(super::TagChange)) -> Result<()> {
        use super::TagChange::{Add, Remove};
        let n = usize::from(number);
        notify(Remove(self.remove(n).ok_or(Error::Tag)?));
        let ahead = self.ahead(n);
        let floor = (n + 1).saturating_sub(ahead / 2);
        for old in self.floor..floor {
            if let Some(tag) = self.remove(old) {
                notify(Remove(tag));
            }
        }
        self.floor = self.floor.max(floor);
        for _ in self.chain.next..(n + 1 + ahead).min(LIMIT) {
            if !self.may_add() {
                break;
            }
            notify(Add(self.add()?));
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
        let mut window =
            Window::new(Chain::new(&[7; 32], b"s", 0).unwrap(), Growth::Allowed).unwrap();
        let entry = size_of::<Option<Entry>>();
        assert_eq!(window.tags().count(), 24);
        assert_eq!(window.len(), 24);
        assert!(window.held_bytes() <= 32 * entry);
        for n in 0..1000 {
            window.consume(n, |_| {}).unwrap();
        }
        assert_eq!(window.tags().count(), AHEAD);
        assert_eq!(window.len(), AHEAD);
        assert!(window.held_bytes() <= WINDOW_MAX);
        let _ = entry;
    }
}
