// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Independent forward-only KDFs for session tags and message keys.

use super::{Error, Key, MAX_TAGS, Result, Tag, hkdf_sha256};
use zeroize::{Zeroize, Zeroizing};

const LIMIT: usize = u16::MAX as usize + 1;
const AHEAD: usize = 160;
const SLOTS: usize = MAX_TAGS / 2;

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
    number: u16,
    link: Option<u8>,
}

/// The ring is indexed by message number. For packets arriving by tag,
/// use the first uniformly random tag byte as a bucket. Both the index
/// and skipped keys have a fixed maximum size, even under reordering.
pub(super) struct Window {
    pub chain: Chain,
    slots: Box<[Option<Entry>]>,
    buckets: [Option<u8>; 256],
    floor: usize,
}

impl Window {
    pub fn new(chain: Chain) -> Result<Self> {
        let mut window = Self {
            chain,
            slots: std::iter::repeat_with(|| None).take(SLOTS).collect(),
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

    pub fn tags(&self) -> impl Iterator<Item = Tag> + '_ {
        self.slots.iter().flatten().map(|e| e.tag)
    }

    pub fn lookup(&self, tag: &Tag) -> Option<(u16, &Key)> {
        let mut link = self.buckets[usize::from(tag[0])];
        while let Some(slot) = link {
            let e = self.slots[usize::from(slot)].as_ref()?;
            if e.tag == *tag {
                return Some((e.number, &e.key));
            }
            link = e.link;
        }
        None
    }

    fn add(&mut self) -> Result<Tag> {
        let number = u16::try_from(self.chain.next).map_err(|_| Error::Exhausted)?;
        let slot = usize::from(number) % SLOTS;
        let (tag, key) = self.chain.step()?;
        if self.slots[slot].is_some() || self.lookup(&tag).is_some() {
            return Err(Error::Tag);
        }
        let link = self.buckets[usize::from(tag[0])].replace(slot as u8);
        self.slots[slot] = Some(Entry {
            tag,
            key,
            number,
            link,
        });
        Ok(tag)
    }

    fn remove(&mut self, number: usize) -> Option<Tag> {
        let slot = number % SLOTS;
        let entry = self.slots[slot].as_mut()?;
        if usize::from(entry.number) != number {
            return None;
        }
        entry.key.zeroize();
        let entry = self.slots[slot].take()?;
        let mut link = &mut self.buckets[usize::from(entry.tag[0])];
        while let Some(index) = *link {
            if usize::from(index) == slot {
                *link = entry.link;
                break;
            }
            link = &mut self.slots[usize::from(index)].as_mut()?.link;
        }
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
