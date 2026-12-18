// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The slices of each bound member checked as its articles are decoded,
// against the set's BLAKE3 index.
//
// A member a set with an authenticated index binds keeps one positional
// check, under the first such set in set order, made at its first hash. The
// decoder hashes a fresh article's bytes with the member's layout, away from
// the object, piece by piece as they were decoded, and the object accepts
// the pieces in order right after it is fed those bytes. A slice is ruled
// the moment its last byte is accepted. Only an intact ruling counts: a
// slice ruled damaged is left to its checksums, and read back where they
// say nothing.
//
// A ruling stands only while the member holds the bytes it was made from.
// A feed drops the rulings of the slices it touches; bytes fed with no
// hash after them leave those slices unruled for good, since what the check
// holds of them is no longer what the member holds. A slice accepted twice
// is given up by the check itself.
//
// While no checksum a member was fed has crossed a slice boundary, the
// slice checksums prove every slice from the articles' own: the member's
// hasher stands off and no check is made. From the first that crosses one
// it is on for good. A slice that passed while it stood off is proven by
// its checksums or read back.
//
// Each check holds at most `CHECK_MEMORY` for slices it has not ruled, and
// the object at most `HASHING_MEMORY` across them: past that the check that
// holds the most is dropped and its member hashes nothing more. A check
// whose slices are all ruled is dropped too. The rulings are kept per
// member, two bits a slice, and are what a checkpoint records: in-flight
// state is not, and a restart reads back what was not ruled.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use par2_rs::{Blake3Fed, Blake3FileLayout, Blake3Index, Blake3PositionalCheck, FileId};
use serde::{Deserialize, Serialize};
use weaver_graph::{ByteRange, Hashed, Hashing, MemberId, Segment, SliceVerdict};

use super::sets::SetState;

// What one check may hold for slices it has not ruled.
const CHECK_MEMORY: usize = 1 << 20;
// What every check of one object may hold at once.
const HASHING_MEMORY: usize = 64 << 20;
// The most slices a PAR2 set describes, so the most a member's rulings
// hold.
const MAX_SLICES: usize = 32_768;

const UNKNOWN: u8 = 0;
const INTACT: u8 = 1;
const DAMAGED: u8 = 2;
// Bytes the check never saw replaced what it holds of the slice: nothing it
// rules of it stands.
const VOID: u8 = 3;

// A member's hasher, for the decoder. Off while the slice checksums prove
// what the member's articles bring.
pub(super) struct Hasher {
    layout: Blake3FileLayout,
    on: AtomicBool,
    #[cfg(test)]
    pub(super) calls: std::sync::atomic::AtomicUsize,
}

impl Hashing for Hasher {
    fn hash(&self, offset: u64, bytes: &[u8]) -> Hashed {
        if !self.on.load(Ordering::Relaxed) {
            return Hashed::empty();
        }
        #[cfg(test)]
        self.calls.fetch_add(1, Ordering::Relaxed);
        Hashed::new(self.layout.hash(offset, bytes))
    }
}

// Each slice's ruling, two bits a slice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Ruled {
    slices: usize,
    bits: Vec<u8>,
    // Slices ruled intact or damaged.
    known: usize,
}

impl Ruled {
    fn new(slices: usize) -> Self {
        Self {
            slices,
            bits: vec![0; slices.div_ceil(4)],
            known: 0,
        }
    }

    fn get(&self, slice: usize) -> u8 {
        self.bits
            .get(slice / 4)
            .map_or(UNKNOWN, |byte| (byte >> ((slice % 4) * 2)) & 0b11)
    }

    fn set(&mut self, slice: usize, value: u8) {
        if slice >= self.slices {
            return;
        }
        let was = self.get(slice);
        let shift = (slice % 4) * 2;
        let byte = &mut self.bits[slice / 4];
        *byte = (*byte & !(0b11 << shift)) | (value << shift);
        self.known -= usize::from(matches!(was, INTACT | DAMAGED));
        self.known += usize::from(matches!(value, INTACT | DAMAGED));
    }

    // The ruling of slice `slice`, when it has one.
    pub(super) fn verdict(&self, slice: usize) -> Option<bool> {
        match self.get(slice) {
            INTACT => Some(true),
            DAMAGED => Some(false),
            _ => None,
        }
    }

    // The slice verdicts the checksums gave, with these rulings over them:
    // an intact ruling proves a slice the checksums did not. A damaged one
    // is no verdict by itself: the slice stays as the checksums left it,
    // and is read back where they say nothing.
    pub(super) fn over(&self, verdicts: &mut [SliceVerdict]) {
        for (slice, verdict) in verdicts.iter_mut().enumerate() {
            if self.verdict(slice) == Some(true) && *verdict == SliceVerdict::Unknown {
                *verdict = SliceVerdict::Intact;
            }
        }
    }

    #[cfg(test)]
    pub(super) fn slices(&self) -> usize {
        self.slices
    }

    fn all(&self) -> bool {
        self.known == self.slices
    }
}

// The rulings of one member under one set, as a checkpoint keeps them:
// two bits a slice, unknown, intact or damaged.
#[derive(Serialize, Deserialize)]
pub(super) struct RuledFacts {
    // 1: two bits a slice, four slices a byte, lowest first.
    format: u8,
    key: [u8; 16],
    file: [u8; 16],
    member: MemberId,
    slices: u32,
    #[serde(with = "crate::byte_value")]
    bits: Vec<u8>,
}

const RULED_FORMAT: u8 = 1;

// A kept record as read: the set and member it is of, with the file and
// its rulings.
type Restored = (([u8; 16], MemberId), (FileId, Ruled));

impl RuledFacts {
    // The rulings, or `None` for a record this build cannot read or that
    // does not hold together: its member is then read back.
    fn read(self) -> Option<Restored> {
        let slices = self.slices as usize;
        if self.format != RULED_FORMAT
            || slices > MAX_SLICES
            || self.bits.len() != slices.div_ceil(4)
        {
            return None;
        }
        let mut ruled = Ruled::new(slices);
        for slice in 0..slices {
            let value = (self.bits[slice / 4] >> ((slice % 4) * 2)) & 0b11;
            if matches!(value, INTACT | DAMAGED) {
                ruled.set(slice, value);
            }
        }
        Some((
            (self.key, self.member),
            (FileId::from_bytes(self.file), ruled),
        ))
    }
}

// A member's positional check, made at the first hash it accepts.
enum Check {
    Unmade,
    Open(Blake3PositionalCheck),
    // Dropped for memory, or once every slice is ruled.
    Dropped,
}

// One bound member's check.
struct Checked {
    key: [u8; 16],
    file: FileId,
    // The index the check is of. A set read again holds an index of the
    // same pin, and the check goes on.
    index: Arc<Blake3Index>,
    check: Check,
    hasher: Arc<Hasher>,
    // What the check held when last counted.
    held: usize,
    ruled: Ruled,
    // What of the bytes the last feed placed is still owed its hash: it
    // shrinks from the front as the hashes of the article's pieces are
    // accepted in order.
    pending: Option<ByteRange>,
    // Whether any article of the member was fed with a checksum across a
    // slice boundary: from then on the member is hashed for good.
    straddled: bool,
}

impl Checked {
    // The slices `range` of the member touches.
    fn slices(&self, range: ByteRange) -> std::ops::Range<usize> {
        let size = self.hasher.layout.slice_size().max(1);
        let length = self.hasher.layout.length();
        let end = range.end.min(length);
        if range.start >= end {
            return 0..0;
        }
        (range.start / size) as usize..end.div_ceil(size) as usize
    }
}

#[derive(Default)]
pub(super) struct Hashers {
    members: BTreeMap<MemberId, Checked>,
    // The checked members by the set they are checked under.
    by_key: BTreeSet<([u8; 16], MemberId)>,
    // Open checks by what they hold, for dropping the largest.
    by_held: BTreeSet<(usize, MemberId)>,
    held: usize,
    // Members whose last feed is still owed its hash.
    pending: Vec<MemberId>,
    // Rulings a checkpoint kept, until the member's check is made again.
    restored: BTreeMap<([u8; 16], MemberId), (FileId, Ruled)>,
    version: u64,
    ruled: Vec<(usize, bool)>,
    #[cfg(test)]
    pub(super) accepted: usize,
    #[cfg(test)]
    pub(super) weighed: usize,
}

impl Hashers {
    pub(super) fn version(&self) -> u64 {
        self.version
    }

    pub(super) fn hashing(&self, member: MemberId) -> Option<Arc<dyn Hashing>> {
        let checked = self.members.get(&member)?;
        Some(Arc::clone(&checked.hasher) as Arc<dyn Hashing>)
    }

    #[cfg(test)]
    pub(super) fn hasher(&self, member: MemberId) -> Option<Arc<Hasher>> {
        self.members
            .get(&member)
            .map(|checked| checked.hasher.clone())
    }

    // Whether the member's check holds any state yet.
    #[cfg(test)]
    pub(super) fn made(&self, member: MemberId) -> bool {
        self.members
            .get(&member)
            .is_some_and(|checked| !matches!(checked.check, Check::Unmade))
    }

    // The member's rulings under set `key`, with what is owed a hash
    // already given up (`settle`).
    pub(super) fn ruled(&self, key: &[u8; 16], member: MemberId) -> Option<&Ruled> {
        self.members
            .get(&member)
            .filter(|checked| checked.key == *key)
            .map(|checked| &checked.ruled)
    }

    // Each of `members`, and each member of the sets `changed` binds or is
    // checked under, checked under the first set in set order that binds
    // it and whose authenticated index lays its file out, and under none
    // when no set does. Nothing changed, nothing is done. The version moves
    // when a member's check is made or goes, never for a member's hasher
    // going off or on.
    pub(super) fn bind(
        &mut self,
        sets: &BTreeMap<[u8; 16], SetState>,
        covered: &super::Cover,
        mut members: BTreeSet<MemberId>,
        changed: BTreeSet<[u8; 16]>,
    ) {
        if members.is_empty() && changed.is_empty() {
            return;
        }
        for key in &changed {
            if let Some(state) = sets.get(key) {
                members.extend(state.members().values());
            }
            members.extend(
                self.by_key
                    .range((*key, MemberId(0))..=(*key, MemberId(u32::MAX)))
                    .map(|(_, member)| *member),
            );
        }
        let mut moved = false;
        for member in members {
            #[cfg(test)]
            {
                self.weighed += 1;
            }
            let wanted = covered
                .sets(member)
                .iter()
                .filter_map(|key| {
                    let state = sets.get(key)?;
                    let index = state.blake3()?;
                    let file = state.bound(member)?;
                    index.file_layout(&file)?;
                    Some((state.first_seen, *key, file, index))
                })
                .min_by_key(|(seen, key, ..)| (*seen, *key));
            match (self.members.get(&member), &wanted) {
                (None, None) => continue,
                (Some(checked), Some((_, key, file, index)))
                    if checked.key == *key
                        && checked.file == *file
                        && checked.index.pin() == index.pin() =>
                {
                    continue;
                }
                _ => {}
            }
            moved |= self.forget(member);
            if let Some((_, key, file, index)) = wanted {
                moved |= self.check(member, key, file, index);
            }
        }
        self.restored.clear();
        self.version += u64::from(moved);
    }

    // The member checked under set `key`, its file laid out by `index`; its
    // check itself is made at its first hash.
    fn check(
        &mut self,
        member: MemberId,
        key: [u8; 16],
        file: FileId,
        index: &Arc<Blake3Index>,
    ) -> bool {
        let Some(layout) = index.file_layout(&file) else {
            return false;
        };
        let slices = layout.slice_count();
        let ruled = match self.restored.remove(&(key, member)) {
            Some((at, ruled)) if at == file && ruled.slices == slices => ruled,
            _ => Ruled::new(slices),
        };
        let done = ruled.all();
        self.members.insert(
            member,
            Checked {
                key,
                file,
                index: Arc::clone(index),
                check: if done { Check::Dropped } else { Check::Unmade },
                hasher: Arc::new(Hasher {
                    layout,
                    on: AtomicBool::new(!done),
                    #[cfg(test)]
                    calls: Default::default(),
                }),
                held: 0,
                ruled,
                pending: None,
                straddled: false,
            },
        );
        self.by_key.insert((key, member));
        true
    }

    // The object is bound in another namespace: every check and every kept
    // ruling was of the old one's members.
    pub(super) fn rehomed(&mut self) {
        if !self.members.is_empty() {
            self.version += 1;
        }
        self.members.clear();
        self.by_key.clear();
        self.by_held.clear();
        self.held = 0;
        self.pending.clear();
        self.restored.clear();
    }

    fn forget(&mut self, member: MemberId) -> bool {
        let Some(checked) = self.members.remove(&member) else {
            return false;
        };
        self.by_key.remove(&(checked.key, member));
        self.by_held.remove(&(checked.held, member));
        self.held -= checked.held;
        self.pending.retain(|at| *at != member);
        true
    }

    // Bytes the member was fed and no hash followed: nothing the check
    // rules of the slices they touch stands.
    pub(super) fn settle(&mut self) {
        for member in std::mem::take(&mut self.pending) {
            let Some(checked) = self.members.get_mut(&member) else {
                continue;
            };
            if let Some(range) = checked.pending.take() {
                for slice in checked.slices(range) {
                    checked.ruled.set(slice, VOID);
                }
            }
        }
    }

    // The member was fed `segments`: the rulings of the slices they touch
    // go. Its hasher stands off while no checksum it was fed has crossed a
    // slice boundary, and is on for good from the first that does.
    pub(super) fn fed(&mut self, member: MemberId, segments: &[Segment]) {
        self.settle();
        let Some(checked) = self.members.get_mut(&member) else {
            return;
        };
        let (Some(start), Some(end)) = (
            segments.iter().map(|segment| segment.range.start).min(),
            segments.iter().map(|segment| segment.range.end).max(),
        ) else {
            return;
        };
        let range = ByteRange::new(start, end);
        for slice in checked.slices(range) {
            if checked.ruled.get(slice) != VOID {
                checked.ruled.set(slice, UNKNOWN);
            }
        }
        checked.pending = Some(range);
        self.pending.push(member);
        if !checked.straddled {
            checked.straddled = segments
                .iter()
                .any(|segment| checked.slices(segment.range).len() > 1);
            if !matches!(checked.check, Check::Dropped) {
                checked
                    .hasher
                    .on
                    .store(checked.straddled, Ordering::Relaxed);
            }
        }
    }

    // What the decoder made of the fresh bytes `range` of the member, right
    // after they were fed: taken when it starts where what is still owed a
    // hash starts, and refused otherwise.
    pub(super) fn hashed(&mut self, member: MemberId, range: ByteRange, hashed: Hashed) {
        let Some(checked) = self.members.get_mut(&member) else {
            return;
        };
        let Some(fed) = hashed.take::<Blake3Fed>() else {
            return;
        };
        let Some(owed) = checked.pending else {
            return;
        };
        if range.start != owed.start || range.end > owed.end || range.is_empty() {
            return;
        }
        // A member whose checksums prove every slice makes no check.
        if matches!(checked.check, Check::Unmade) {
            if !checked.straddled {
                return;
            }
            checked.check = match checked.index.positional_check(&checked.file, CHECK_MEMORY) {
                Some(check) => Check::Open(check),
                None => Check::Dropped,
            };
        }
        let Check::Open(check) = &mut checked.check else {
            return;
        };
        if range.end == owed.end {
            checked.pending = None;
            self.pending.retain(|at| *at != member);
        } else {
            checked.pending = Some(ByteRange::new(range.end, owed.end));
        }
        check.accept(fed);
        #[cfg(test)]
        {
            self.accepted += 1;
        }
        self.ruled.clear();
        check.take_ruled(&mut self.ruled);
        for &(slice, intact) in &self.ruled {
            if checked.ruled.get(slice) != VOID {
                checked
                    .ruled
                    .set(slice, if intact { INTACT } else { DAMAGED });
            }
        }
        let now = check.held_bytes();
        let was = std::mem::replace(&mut checked.held, now);
        self.by_held.remove(&(was, member));
        self.held = self.held - was + now;
        if checked.ruled.all() {
            self.drop_check(member);
        } else {
            self.by_held.insert((now, member));
        }
        while self.held > HASHING_MEMORY {
            let Some(&(_, largest)) = self.by_held.last() else {
                break;
            };
            self.drop_check(largest);
        }
    }

    // The member's check goes: what it ruled stands, and its hasher stays
    // off.
    fn drop_check(&mut self, member: MemberId) {
        let Some(checked) = self.members.get_mut(&member) else {
            return;
        };
        checked.check = Check::Dropped;
        checked.hasher.on.store(false, Ordering::Relaxed);
        self.by_held.remove(&(checked.held, member));
        self.held -= checked.held;
        checked.held = 0;
    }

    // The rulings a checkpoint keeps: those of members with any, with what
    // is still owed a hash left unknown.
    pub(super) fn facts(&self) -> Vec<RuledFacts> {
        self.members
            .iter()
            .filter(|(_, checked)| checked.ruled.known > 0)
            .map(|(member, checked)| {
                let owed = checked.pending.map_or(0..0, |range| checked.slices(range));
                let mut bits = vec![0; checked.ruled.slices.div_ceil(4)];
                for slice in 0..checked.ruled.slices {
                    let value = match checked.ruled.get(slice) {
                        value @ (INTACT | DAMAGED) if !owed.contains(&slice) => value,
                        _ => UNKNOWN,
                    };
                    bits[slice / 4] |= value << ((slice % 4) * 2);
                }
                RuledFacts {
                    format: RULED_FORMAT,
                    key: checked.key,
                    file: *checked.file.as_bytes(),
                    member: *member,
                    slices: checked.ruled.slices as u32,
                    bits,
                }
            })
            .collect()
    }

    // Rulings a checkpoint kept, for the next `bind` to give the members'
    // checks. A record that does not read is dropped.
    pub(super) fn restore(&mut self, facts: Vec<RuledFacts>) {
        self.restored = facts.into_iter().filter_map(RuledFacts::read).collect();
    }
}

#[cfg(test)]
mod ruled_tests {
    use super::*;

    // Rulings written to a checkpoint read back the same, and a record of
    // another format, past the slice bound or of the wrong size reads as
    // none.
    #[test]
    fn rulings_read_back_as_written_and_bad_records_read_as_none() {
        let mut ruled = Ruled::new(9);
        ruled.set(0, INTACT);
        ruled.set(4, DAMAGED);
        ruled.set(8, INTACT);
        ruled.set(5, VOID);
        let facts = |format, slices, bits: Vec<u8>| RuledFacts {
            format,
            key: [1; 16],
            file: [2; 16],
            member: MemberId(3),
            slices,
            bits,
        };
        // The bits are written as one MessagePack binary value, at the end
        // of the record, and read back from it.
        let written = rmp_serde::to_vec(&facts(RULED_FORMAT, 9, ruled.bits.clone())).unwrap();
        let mut bin = vec![0xc4, ruled.bits.len() as u8];
        bin.extend_from_slice(&ruled.bits);
        assert!(written.ends_with(&bin));
        let read_back: RuledFacts = rmp_serde::from_slice(&written).unwrap();
        let (_, (_, read)) = read_back.read().unwrap();
        let mut expected = ruled.clone();
        expected.set(5, UNKNOWN);
        assert_eq!(read, expected);
        assert_eq!(read.known, 3);
        assert!(facts(2, 9, ruled.bits.clone()).read().is_none());
        assert!(facts(RULED_FORMAT, 13, ruled.bits.clone()).read().is_none());
        let past = MAX_SLICES as u32 + 1;
        let bits = vec![0; (past as usize).div_ceil(4)];
        assert!(facts(RULED_FORMAT, past, bits).read().is_none());
    }
}
