// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The parts of an object's facts that are encoded where they change, not
// each time the facts are taken, and kept apart from the facts' own bytes.
// A job checkpoints after every step, and an object's facts often hold a
// large part that settles early, or one that grows a piece at a time,
// beside a small part that moves with every delivery; encoding and writing
// the large part each step makes every step cost the whole of it.
//
// A `Sealed` value is one part; a `Shelf` is a run of them, one per chunk,
// for a value that grows. Either is reached for change only through
// `change`, which drops the part's bytes so they are encoded again when the
// walk next asks for them, so its bytes always say what it holds and
// nothing outside has a copy to keep fresh. Many changes between two walks
// cost one encoding.
// Within its owner's facts it encodes as nothing: the owner walks its sealed
// values in the order its encoding meets them, and each is numbered by its
// place in that walk. Its bytes are the facts' parts, each under that
// number and its chunk, so a checkpoint writes again only the parts whose
// bytes changed. A restore decodes the owner with each sealed value empty,
// then walks them in the same order to give each its parts. The values and
// their bytes are shared, so taking the owner's facts copies neither.
//
// A part does not hold another: a part's own encoding is no owner's walk,
// so a sealed value inside it keeps no bytes and comes back empty.
//
// A sealed value counts its changes, and a shelf marks each chunk it
// changes under a generation of its own, so the same walk can take only the
// parts changed since the generations it took last: an owner that keeps
// them pays for what changed since, not for all it holds.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, OnceLock};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::Durable;
use crate::marks::Marks;

// One part of a facts blob: its shelf in the high half of the key, its
// chunk in the low half.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Part {
    pub key: u64,
    pub bytes: Arc<[u8]>,
}

// A part changed since the walk before: its bytes now, or `None` for one
// that went away.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub key: u64,
    pub bytes: Option<Arc<[u8]>>,
}

// Why a state's facts and their parts do not encode, or do not go back
// together. The codec's own error is shared, so the fault copies; two are the
// same when they say the same.
#[derive(Clone, Debug, thiserror::Error)]
pub enum PartsFault {
    // The codec refused to encode the owner's own bytes.
    #[error("{0}")]
    Encode(Arc<rmp_serde::encode::Error>),
    // Bytes the codec does not read as what they are said to be.
    #[error("{0}")]
    Decode(Arc<rmp_serde::decode::Error>),
    // A part's value would not encode.
    #[error("a sealed part does not encode")]
    PartNotEncoded,
    #[error("more sealed parts than a key numbers")]
    TooManyParts,
    // A part left over once every sealed value took its own.
    #[error("a part the facts do not name")]
    Unnamed,
    #[error("a part recorded twice")]
    Twice,
    // A sealed value with no part, or with more than its one.
    #[error("a sealed part is not one part")]
    NotOnePart,
}

impl PartsFault {
    fn encode(error: rmp_serde::encode::Error) -> Self {
        Self::Encode(Arc::new(error))
    }

    fn decode(error: rmp_serde::decode::Error) -> Self {
        Self::Decode(Arc::new(error))
    }
}

impl PartialEq for PartsFault {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Encode(ours), Self::Encode(theirs)) => ours.to_string() == theirs.to_string(),
            (Self::Decode(ours), Self::Decode(theirs)) => ours.to_string() == theirs.to_string(),
            (Self::Encode(_) | Self::Decode(_), _) => false,
            (
                Self::PartNotEncoded
                | Self::TooManyParts
                | Self::Unnamed
                | Self::Twice
                | Self::NotOnePart,
                _,
            ) => std::mem::discriminant(self) == std::mem::discriminant(other),
        }
    }
}

impl Eq for PartsFault {}

fn key(shelf: u32, chunk: u32) -> u64 {
    (u64::from(shelf) << 32) | u64::from(chunk)
}

// A state's bytes and the parts they name.
pub fn encode_parts<T: Durable>(state: &T) -> Result<(Vec<u8>, Vec<Part>), PartsFault> {
    let taken = encode_since(state, None)?;
    Ok((taken.bytes, taken.parts))
}

// A state's bytes, and the generation of each of its sealed values, by its
// number in the walk: with `since` the generations of a walk before, the
// parts changed after them; without, every part.
pub struct Taken {
    pub bytes: Vec<u8>,
    pub parts: Vec<Part>,
    pub changes: Vec<Change>,
    pub at: Vec<u64>,
}

pub fn encode_since<T: Durable>(state: &T, since: Option<&[u64]>) -> Result<Taken, PartsFault> {
    let mut take = Take {
        since,
        ..Take::default()
    };
    state.parts(&mut take)?;
    Ok(Taken {
        bytes: rmp_serde::to_vec(state).map_err(PartsFault::encode)?,
        parts: take.parts,
        changes: take.changes,
        at: take.at,
    })
}

// A state back from its bytes and every part they name: a part they do not
// name is a blob that is not the one its bytes were taken with.
pub fn decode_parts<T: Durable>(bytes: &[u8], parts: &[Part]) -> Result<T, PartsFault> {
    let mut state: T = rmp_serde::from_slice(bytes).map_err(PartsFault::decode)?;
    let mut give = Give::new(parts)?;
    state.restore_parts(&mut give)?;
    if give.parts.is_empty() {
        Ok(state)
    } else {
        Err(PartsFault::Unnamed)
    }
}

// The walk of an owner's sealed values as its facts are taken: each leaves
// its parts under the next number, every part, or with `since` only those
// changed after the generation its number had then.
#[derive(Default)]
pub struct Take<'a> {
    next: u32,
    since: Option<&'a [u64]>,
    parts: Vec<Part>,
    changes: Vec<Change>,
    at: Vec<u64>,
}

impl Take<'_> {
    pub fn sealed<T: Serialize>(&mut self, sealed: &Sealed<T>) -> Result<(), PartsFault> {
        let shelf = self.shelve()?;
        self.at.push(sealed.at);
        match self.since(shelf) {
            None => self.keep(shelf, 0, sealed.sealed_bytes()),
            Some(since) if sealed.at > since => self.change(shelf, 0, Some(sealed)),
            Some(_) => Ok(()),
        }
    }

    pub fn shelf<T: Serialize>(&mut self, shelf: &Shelf<T>) -> Result<(), PartsFault> {
        let number = self.shelve()?;
        self.at.push(shelf.marks.at());
        match self.since(number) {
            None => shelf
                .chunks
                .iter()
                .try_for_each(|(chunk, sealed)| self.keep(number, *chunk, sealed.sealed_bytes())),
            Some(since) => shelf
                .marks
                .since(since)
                .try_for_each(|chunk| self.change(number, chunk, shelf.chunks.get(&chunk))),
        }
    }

    // A value the walk before did not reach has changed whole.
    fn since(&self, number: u32) -> Option<u64> {
        self.since
            .map(|since| since.get(number as usize).copied().unwrap_or(0))
    }

    fn change<T: Serialize>(
        &mut self,
        shelf: u32,
        chunk: u32,
        sealed: Option<&Sealed<T>>,
    ) -> Result<(), PartsFault> {
        let bytes = match sealed {
            None => None,
            Some(sealed) => Some(Arc::clone(
                sealed.sealed_bytes().ok_or(PartsFault::PartNotEncoded)?,
            )),
        };
        self.changes.push(Change {
            key: key(shelf, chunk),
            bytes,
        });
        Ok(())
    }

    fn shelve(&mut self) -> Result<u32, PartsFault> {
        let shelf = self.next;
        self.next = shelf.checked_add(1).ok_or(PartsFault::TooManyParts)?;
        Ok(shelf)
    }

    fn keep(
        &mut self,
        shelf: u32,
        chunk: u32,
        bytes: Option<&Arc<[u8]>>,
    ) -> Result<(), PartsFault> {
        let bytes = bytes.ok_or(PartsFault::PartNotEncoded)?;
        self.parts.push(Part {
            key: key(shelf, chunk),
            bytes: Arc::clone(bytes),
        });
        Ok(())
    }
}

// The walk of an owner's sealed values as its facts are restored, in the
// order they were taken: each is given the parts under its number.
pub struct Give {
    parts: BTreeMap<u64, Arc<[u8]>>,
    next: u32,
}

impl Give {
    fn new(parts: &[Part]) -> Result<Self, PartsFault> {
        let kept: BTreeMap<u64, Arc<[u8]>> = parts
            .iter()
            .map(|part| (part.key, Arc::clone(&part.bytes)))
            .collect();
        if kept.len() != parts.len() {
            return Err(PartsFault::Twice);
        }
        Ok(Self {
            parts: kept,
            next: 0,
        })
    }

    pub fn sealed<T: DeserializeOwned>(
        &mut self,
        sealed: &mut Sealed<T>,
    ) -> Result<(), PartsFault> {
        let shelf = self.shelve();
        match self.chunks(shelf).as_slice() {
            [(0, bytes)] => {
                let at = sealed.at + 1;
                *sealed = decode(Arc::clone(bytes))?;
                sealed.at = at;
                Ok(())
            }
            _ => Err(PartsFault::NotOnePart),
        }
    }

    pub fn shelf<T: DeserializeOwned>(&mut self, shelf: &mut Shelf<T>) -> Result<(), PartsFault> {
        let number = self.shelve();
        for (chunk, bytes) in self.chunks(number) {
            shelf.chunks.insert(chunk, decode(bytes)?);
            shelf.touch(chunk);
        }
        Ok(())
    }

    fn shelve(&mut self) -> u32 {
        let shelf = self.next;
        self.next = shelf.saturating_add(1);
        shelf
    }

    // Every chunk of a shelf, in chunk order, each given once.
    fn chunks(&mut self, shelf: u32) -> Vec<(u32, Arc<[u8]>)> {
        let keys: Vec<u64> = self
            .parts
            .range(key(shelf, 0)..=key(shelf, u32::MAX))
            .map(|(key, _)| *key)
            .collect();
        keys.into_iter()
            .filter_map(|key| self.parts.remove_entry(&key))
            .map(|(key, bytes)| (key as u32, bytes))
            .collect()
    }
}

fn decode<T: DeserializeOwned>(bytes: Arc<[u8]>) -> Result<Sealed<T>, PartsFault> {
    let value = rmp_serde::from_slice(&bytes).map_err(PartsFault::decode)?;
    Ok(Sealed {
        value: Arc::new(value),
        bytes: filled(Some(bytes)),
        at: 1,
    })
}

// A part's own bytes.
fn encode<T: Serialize>(value: &T) -> Option<Arc<[u8]>> {
    rmp_serde::to_vec(value).ok().map(Arc::from)
}

// The bytes a value encodes to, made on the first ask and shared by every
// copy of the value it was asked of: `None` inside when the value would not
// encode.
type Bytes = Arc<OnceLock<Option<Arc<[u8]>>>>;

// Bytes still to be made.
fn unmade() -> Bytes {
    Arc::new(OnceLock::new())
}

// Bytes made already, as a restore gives them.
fn filled(bytes: Option<Arc<[u8]>>) -> Bytes {
    Arc::new(OnceLock::from(bytes))
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    // The encodings sealed values made on this thread.
    static ENCODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// How many times sealed values on this thread were encoded for their bytes.
#[cfg(any(test, feature = "test-support"))]
pub fn sealed_encodes() -> usize {
    ENCODES.with(std::cell::Cell::get)
}

#[derive(Clone)]
pub struct Sealed<T> {
    value: Arc<T>,
    // Encoded when first asked for, not when the value changes: a value
    // that changes many times between two walks of its owner is encoded
    // once. `None` inside when the value would not encode: the owner's
    // facts then fail to encode too, and say so as unsupported.
    bytes: Bytes,
    // How many times it changed, its making the first.
    at: u64,
}

impl<T: Serialize> Sealed<T> {
    // The bytes the value encodes to, encoded on the first ask since it
    // last changed. Only `change` and `set` change the value, and each
    // gives it a fresh cell, so the bytes a filled cell holds stay those of
    // the value.
    fn sealed_bytes(&self) -> Option<&Arc<[u8]>> {
        self.bytes
            .get_or_init(|| {
                #[cfg(any(test, feature = "test-support"))]
                ENCODES.with(|encodes| encodes.set(encodes.get() + 1));
                encode(&*self.value)
            })
            .as_ref()
    }
}

impl<T: Serialize + Clone> Sealed<T> {
    pub fn new(value: T) -> Self {
        Self {
            value: Arc::new(value),
            bytes: unmade(),
            at: 1,
        }
    }

    pub fn get(&self) -> &T {
        &self.value
    }

    // The one way to change the value: its bytes are made again when next
    // asked for.
    pub fn change<R>(&mut self, change: impl FnOnce(&mut T) -> R) -> R {
        let out = change(Arc::make_mut(&mut self.value));
        self.bytes = unmade();
        self.at += 1;
        out
    }

    // The value made `value`, its bytes made again only when that changes
    // it.
    pub fn set(&mut self, value: T)
    where
        T: PartialEq,
    {
        if *self.value != value {
            self.bytes = unmade();
            self.value = Arc::new(value);
            self.at += 1;
        }
    }

    // The bytes the value encodes to.
    pub fn bytes(&self) -> Option<&[u8]> {
        self.sealed_bytes().map(|bytes| &**bytes)
    }
}

impl<T: Serialize + Clone + Default> Default for Sealed<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: fmt::Debug> fmt::Debug for Sealed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.value.fmt(f)
    }
}

impl<T: PartialEq> PartialEq for Sealed<T> {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}

impl<T: Eq> Eq for Sealed<T> {}

impl<T> Serialize for Sealed<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_unit()
    }
}

// Empty: its owner's restore gives it its value.
impl<'de, T: Default> Deserialize<'de> for Sealed<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        <()>::deserialize(deserializer)?;
        Ok(Self {
            value: Arc::default(),
            bytes: filled(None),
            at: 0,
        })
    }
}

// A value kept as chunks, each its own part: a value that grows a chunk at
// a time costs each change one chunk. The owner says which chunk an entry
// lies in, so a chunk keeps its number whatever grows around it.
#[derive(Clone)]
pub struct Shelf<T> {
    chunks: BTreeMap<u32, Sealed<T>>,
    // Each chunk changed, a chunk that went away among them.
    marks: Marks<u32>,
}

impl<T> Default for Shelf<T> {
    fn default() -> Self {
        Self {
            chunks: BTreeMap::new(),
            marks: Marks::default(),
        }
    }
}

impl<T> Shelf<T> {
    fn touch(&mut self, chunk: u32) {
        self.marks.mark(chunk);
    }
}

impl<T: Serialize + Clone + Default> Shelf<T> {
    pub fn get(&self, chunk: u32) -> Option<&T> {
        self.chunks.get(&chunk).map(Sealed::get)
    }

    pub fn chunks(&self) -> impl DoubleEndedIterator<Item = (u32, &T)> {
        self.chunks
            .iter()
            .map(|(chunk, sealed)| (*chunk, sealed.get()))
    }

    // Change one chunk, made empty first if the shelf has none; it is
    // encoded again on the way out, and dropped if `empty` says it holds
    // nothing then.
    pub fn change<R>(
        &mut self,
        chunk: u32,
        empty: impl FnOnce(&T) -> bool,
        change: impl FnOnce(&mut T) -> R,
    ) -> R {
        let sealed = self.chunks.entry(chunk).or_default();
        let out = sealed.change(change);
        if empty(sealed.get()) {
            self.chunks.remove(&chunk);
        }
        self.touch(chunk);
        out
    }

    // The shelf made these chunks, each encoded again only when it changed.
    pub fn set(&mut self, chunks: impl IntoIterator<Item = (u32, T)>)
    where
        T: PartialEq,
    {
        let mut next = BTreeMap::new();
        for (chunk, value) in chunks {
            self.put(chunk, Some(value));
            if let Some(sealed) = self.chunks.remove(&chunk) {
                next.insert(chunk, sealed);
            }
        }
        let gone: Vec<u32> = self.chunks.keys().copied().collect();
        for chunk in gone {
            self.put(chunk, None);
        }
        self.chunks = next;
    }

    // One chunk made `value`, encoded again only when that changes it, or
    // dropped for `None`; every other chunk is left as it is.
    pub fn put(&mut self, chunk: u32, value: Option<T>)
    where
        T: PartialEq,
    {
        let changed = match (self.chunks.get_mut(&chunk), value) {
            (Some(sealed), Some(value)) => {
                let changed = *sealed.get() != value;
                sealed.set(value);
                changed
            }
            (None, Some(value)) => {
                self.chunks.insert(chunk, Sealed::new(value));
                true
            }
            (Some(_), None) => {
                self.chunks.remove(&chunk);
                true
            }
            (None, None) => false,
        };
        if changed {
            self.touch(chunk);
        }
    }
}

impl<T: fmt::Debug> fmt::Debug for Shelf<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.chunks.iter()).finish()
    }
}

impl<T: PartialEq> PartialEq for Shelf<T> {
    fn eq(&self, other: &Self) -> bool {
        self.chunks == other.chunks
    }
}

impl<T: Eq> Eq for Shelf<T> {}

impl<T> Serialize for Shelf<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_unit()
    }
}

// Empty: its owner's restore gives it its chunks.
impl<'de, T> Deserialize<'de> for Shelf<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        <()>::deserialize(deserializer)?;
        Ok(Self::default())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde::{Deserialize, Serialize};

    use super::{
        Change, Give, PartsFault, Sealed, Shelf, Take, decode_parts, encode_parts, encode_since,
    };
    use crate::facts::Durable;

    // Counts its own encodings, so a test can see when a value is encoded.
    #[derive(Clone, Debug, Default, Deserialize)]
    #[serde(from = "Vec<u32>")]
    struct Counted {
        items: Vec<u32>,
        seen: Option<&'static AtomicUsize>,
    }

    impl From<Vec<u32>> for Counted {
        fn from(items: Vec<u32>) -> Self {
            Self { items, seen: None }
        }
    }

    impl Serialize for Counted {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            if let Some(seen) = self.seen {
                seen.fetch_add(1, Ordering::SeqCst);
            }
            self.items.serialize(serializer)
        }
    }

    #[derive(Serialize, Deserialize)]
    struct Owner {
        moving: u64,
        settled: Sealed<Counted>,
        grown: Shelf<Vec<u32>>,
    }

    impl Durable for Owner {
        const VERSION: u16 = 1;

        fn parts(&self, take: &mut Take) -> Result<(), PartsFault> {
            take.sealed(&self.settled)?;
            take.shelf(&self.grown)
        }

        fn restore_parts(&mut self, give: &mut Give) -> Result<(), PartsFault> {
            give.sealed(&mut self.settled)?;
            give.shelf(&mut self.grown)
        }
    }

    // Holds a part inside a part.
    #[derive(Serialize, Deserialize)]
    struct Nested {
        outer: Sealed<Sealed<Vec<u32>>>,
    }

    impl Durable for Nested {
        const VERSION: u16 = 1;

        fn parts(&self, take: &mut Take) -> Result<(), PartsFault> {
            take.sealed(&self.outer)
        }

        fn restore_parts(&mut self, give: &mut Give) -> Result<(), PartsFault> {
            give.sealed(&mut self.outer)
        }
    }

    #[test]
    fn an_unchanged_part_is_not_encoded_again_when_its_owner_is() {
        static SEEN: AtomicUsize = AtomicUsize::new(0);
        let mut owner = Owner {
            moving: 0,
            settled: Sealed::new(Counted {
                items: vec![7, 8, 9],
                seen: Some(&SEEN),
            }),
            grown: Shelf::default(),
        };
        assert_eq!(SEEN.load(Ordering::SeqCst), 0, "sealed when first asked");
        let (first, first_parts) = encode_parts(&owner).unwrap();
        assert_eq!(SEEN.load(Ordering::SeqCst), 1, "the first walk seals it");
        owner.moving += 1;
        let (second, second_parts) = encode_parts(&owner).unwrap();
        assert_ne!(first, second);
        assert_eq!(first_parts, second_parts, "the parts are the same parts");
        assert_eq!(
            SEEN.load(Ordering::SeqCst),
            1,
            "the owner's encodings reuse it"
        );
        owner.settled.change(|counted| counted.items.push(10));
        assert_eq!(SEEN.load(Ordering::SeqCst), 1, "a change waits for the ask");
        let (bytes, parts) = encode_parts(&owner).unwrap();
        assert_eq!(
            SEEN.load(Ordering::SeqCst),
            2,
            "the next walk seals it again"
        );
        let restored: Owner = decode_parts(&bytes, &parts).unwrap();
        assert_eq!(restored.moving, 1);
        assert_eq!(restored.settled.get().items, [7, 8, 9, 10]);
        assert_eq!(restored.settled.bytes(), owner.settled.bytes());
    }

    // Many changes then one ask encode once, and a second ask encodes
    // nothing; the change count moves once per change, as the walk reads
    // it, and a copy taken after the ask shares the bytes.
    #[test]
    fn changes_between_two_asks_encode_once() {
        const CHANGES: u64 = 25;
        let mut sealed = Sealed::new(Vec::<u64>::new());
        let start = super::sealed_encodes();
        for at in 0..CHANGES {
            sealed.change(|items| items.push(at));
        }
        assert_eq!(sealed.at, 1 + CHANGES, "one count per change");
        assert_eq!(super::sealed_encodes() - start, 0, "no change encodes");
        let bytes = sealed.bytes().map(<[u8]>::to_vec);
        assert_eq!(super::sealed_encodes() - start, 1, "the ask encodes once");
        assert_eq!(bytes, rmp_serde::to_vec(sealed.get()).ok());
        let copy = sealed.clone();
        assert_eq!(copy.bytes().map(<[u8]>::to_vec), bytes);
        assert_eq!(sealed.bytes().map(<[u8]>::to_vec), bytes);
        assert_eq!(
            super::sealed_encodes() - start,
            1,
            "a second ask encodes nothing"
        );
        sealed.set((0..CHANGES).collect());
        assert_eq!(sealed.at, 1 + CHANGES, "a value set alike is no change");
        assert_eq!(sealed.bytes().map(<[u8]>::to_vec), bytes);
        assert_eq!(super::sealed_encodes() - start, 1, "nor an encoding");
    }

    // The value changes only through `Sealed::change`, `Sealed::set` and a
    // restore (`Give::sealed`, `Give::shelf`), and a shelf's chunks only
    // through those and `Sealed::new` (`Shelf::change`, `Shelf::set`,
    // `Shelf::put`). Each gives the value a fresh cell: after its bytes were
    // asked for, a change by any of them then an ask hands out the bytes of
    // the new value, and a copy taken before keeps its own.
    #[test]
    fn every_change_after_an_ask_hands_out_the_new_value() {
        fn now<T: Serialize>(value: &T) -> Option<Vec<u8>> {
            rmp_serde::to_vec(value).ok()
        }
        fn asked(sealed: &Sealed<Vec<u32>>) -> Option<Vec<u8>> {
            sealed.bytes().map(<[u8]>::to_vec)
        }
        let mut sealed = Sealed::new(vec![1]);
        let was = asked(&sealed);
        let copy = sealed.clone();
        sealed.change(|items| items.push(2));
        assert_eq!(asked(&sealed), now(&vec![1, 2]), "change");
        assert_eq!(asked(&copy), was, "a copy keeps its own");
        sealed.set(vec![3]);
        assert_eq!(asked(&sealed), now(&vec![3]), "set");

        let mut owner = Owner {
            moving: 0,
            settled: Sealed::new(Counted::from(vec![4])),
            grown: Shelf::default(),
        };
        owner.grown.put(0, Some(vec![5]));
        let (bytes, parts) = encode_parts(&owner).unwrap();
        owner.settled.change(|counted| counted.items.push(6));
        owner.grown.put(0, Some(vec![7]));
        let (_, changed) = encode_parts(&owner).unwrap();
        let mut restored: Owner = decode_parts(&bytes, &changed).unwrap();
        assert_eq!(
            restored.settled.bytes().map(<[u8]>::to_vec),
            now(&vec![4, 6]),
            "a restore"
        );
        let mut give = Give::new(&parts).unwrap();
        restored.restore_parts(&mut give).unwrap();
        assert_eq!(
            restored.settled.bytes().map(<[u8]>::to_vec),
            now(&vec![4]),
            "a restore over a value asked of"
        );
        assert_eq!(restored.grown.get(0), Some(&vec![5]));

        let mut shelf = Shelf::default();
        shelf.put(0, Some(vec![8]));
        let asked_chunk = |shelf: &Shelf<Vec<u32>>| shelf.chunks.get(&0).and_then(asked);
        asked_chunk(&shelf);
        shelf.change(0, Vec::is_empty, |chunk| chunk.push(9));
        assert_eq!(asked_chunk(&shelf), now(&vec![8, 9]), "Shelf::change");
        shelf.put(0, Some(vec![10]));
        assert_eq!(asked_chunk(&shelf), now(&vec![10]), "Shelf::put");
        shelf.set([(0, vec![11])]);
        assert_eq!(asked_chunk(&shelf), now(&vec![11]), "Shelf::set");
    }

    #[test]
    fn a_shelf_changes_only_the_chunk_it_was_changed_in() {
        let mut owner = Owner {
            moving: 0,
            settled: Sealed::default(),
            grown: Shelf::default(),
        };
        owner.grown.change(0, Vec::is_empty, |chunk| chunk.push(1));
        owner.grown.change(3, Vec::is_empty, |chunk| chunk.push(30));
        let (_, before) = encode_parts(&owner).unwrap();
        owner.grown.change(3, Vec::is_empty, |chunk| chunk.push(31));
        let (bytes, after) = encode_parts(&owner).unwrap();
        assert_eq!(before.len(), 3, "the sealed value and two chunks");
        let changed: Vec<_> = after.iter().filter(|part| !before.contains(part)).collect();
        assert_eq!(changed.len(), 1, "one chunk changed: {changed:?}");
        let restored: Owner = decode_parts(&bytes, &after).unwrap();
        assert_eq!(restored.grown, owner.grown);
        owner.grown.change(0, Vec::is_empty, Vec::clear);
        assert_eq!(owner.grown.get(0), None, "an emptied chunk is dropped");
    }

    #[test]
    fn a_walk_since_another_takes_the_parts_changed_after_it() {
        let mut owner = Owner {
            moving: 0,
            settled: Sealed::default(),
            grown: Shelf::default(),
        };
        owner.grown.put(2, Some(vec![20]));
        owner.grown.put(5, Some(vec![50]));
        let (_, before) = encode_parts(&owner).unwrap();
        let since = encode_since(&owner, None).unwrap().at;
        let changes_since = |owner: &Owner| {
            let taken = encode_since(owner, Some(&since)).unwrap();
            (taken.bytes, taken.changes)
        };
        let (_, none) = changes_since(&owner);
        assert!(none.is_empty(), "nothing changed: {none:?}");
        owner.grown.put(5, Some(vec![50]));
        owner.grown.put(7, None);
        let (_, same) = changes_since(&owner);
        assert!(same.is_empty(), "a value put again unchanged: {same:?}");
        owner.grown.put(5, Some(vec![51]));
        owner.grown.put(2, None);
        owner.moving += 1;
        let (bytes, changes) = changes_since(&owner);
        let (whole, after) = encode_parts(&owner).unwrap();
        assert_eq!(bytes, whole, "the owner's bytes are the one encoding");
        let changed = after.iter().find(|part| !before.contains(part)).unwrap();
        let gone = before
            .iter()
            .find(|part| !after.iter().any(|now| now.key == part.key));
        assert_eq!(
            changes,
            vec![
                Change {
                    key: changed.key,
                    bytes: Some(changed.bytes.clone()),
                },
                Change {
                    key: gone.unwrap().key,
                    bytes: None,
                },
            ]
        );
        let restored: Owner = decode_parts(&bytes, &after).unwrap();
        let restored_since = encode_since(&restored, Some(&[])).unwrap().changes;
        assert_eq!(
            restored_since.len(),
            after.len(),
            "a restore no walk has taken changes every part"
        );
    }

    #[test]
    fn facts_and_parts_that_do_not_belong_together_are_refused() {
        let owner = Owner {
            moving: 0,
            settled: Sealed::default(),
            grown: Shelf::default(),
        };
        let (bytes, mut parts) = encode_parts(&owner).unwrap();
        parts.push(parts[0].clone());
        assert_eq!(
            decode_parts::<Owner>(&bytes, &parts).err(),
            Some(PartsFault::Twice)
        );
        parts.pop();
        let mut extra = parts[0].clone();
        extra.key = u64::MAX;
        parts.push(extra);
        assert_eq!(
            decode_parts::<Owner>(&bytes, &parts).err(),
            Some(PartsFault::Unnamed)
        );
        parts.pop();
        parts.clear();
        assert_eq!(
            decode_parts::<Owner>(&bytes, &parts).err(),
            Some(PartsFault::NotOnePart)
        );
    }

    #[test]
    fn a_part_inside_a_part_comes_back_empty() {
        let outer = Sealed::new(Sealed::new(vec![1u32]));
        let (bytes, parts) = encode_parts(&Nested { outer }).unwrap();
        assert_eq!(parts.len(), 1, "only the outer part is taken");
        let restored: Nested = decode_parts(&bytes, &parts).unwrap();
        let inner = restored.outer.get();
        assert!(inner.get().is_empty());
        assert_eq!(inner.bytes(), None);
    }
}
