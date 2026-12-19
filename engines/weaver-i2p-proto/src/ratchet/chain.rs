// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Independent forward-only KDFs for session tags and message keys.

use super::{Error, Key, MAX_TAGS, Result, Tag, hkdf_sha256};
use std::collections::VecDeque;
use zeroize::Zeroizing;

const LIMIT: usize = u16::MAX as usize + 1;
const AHEAD: usize = 160;
const SLOTS: usize = MAX_TAGS / 2;

/// The most heap bytes one window holds: its full span, at the capacity
/// the queue rounds it up to.
pub(super) const WINDOW_MAX: usize = SLOTS.next_power_of_two() * size_of::<Option<Entry>>();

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
}

impl Window {
    pub fn new(chain: Chain) -> Result<Self> {
        let base = chain.next;
        let mut window = Self {
            chain,
            slots: VecDeque::new(),
            base,
            live: 0,
            buckets: [None; 256],
            floor: 0,
        };
        for _ in 0..window.ahead(0) {
            window.add()?;
        }
        Ok(window)
    }

    fn ahead(&self, n: usize) -> usize {
        if self.chain.id == 0 {
            (24 + n / 4).min(AHEAD)
        } else {
            AHEAD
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
        let mut window = Window::new(Chain::new(&[7; 32], b"s", 0).unwrap()).unwrap();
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
