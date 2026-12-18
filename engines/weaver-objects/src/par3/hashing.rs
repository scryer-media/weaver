// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The extents of each bound member checked as its articles are decoded.
//
// Each member a set's file is bound to keeps one `StreamingVerifier` while
// the object hashes it. The decoder hashes a fresh article's bytes with the
// member's `ExtentHashing`, away from the object, piece by piece as they
// were decoded, and the object accepts the pieces in order right after it
// is fed those bytes. Accepted bytes are what the member now holds at that
// range: the verifier rules each extent from the newest bytes over it.
// Bytes fed with no hash after them are forgotten: nothing ruled of the
// extents they touch stands. A ruling reads back only the extents left
// unknown.
//
// A file with a block extent that carries no fingerprint is not hashed:
// only the whole file's fingerprint checks such an extent, and that needs
// every byte in order. Every verifier draws on one budget per object. A
// piece the budget refuses leaves its extent unknown, and a verifier the
// budget cannot open is not made. The rulings are kept per member, two
// bits an extent, and are what a checkpoint records: in-flight state is
// not, and a restart reads back what was not ruled.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use par3_rs::Par3Set;
use par3_rs::evidence::{
    ExtentHashing, ExtentVerdict, ExtentVerdicts, HashedExtents, StreamingVerifier,
};
use par3_rs::layout::{BlockLayout, ExtentKind};
use par3_rs::runtime::{ExecutionOptions, MemoryBudget};
use par3_rs::source::{SourceId, SourceSnapshot};
use serde::{Deserialize, Serialize};
use weaver_graph::{ByteRange, Hashed, Hashing, MemberId, Segment};

// What every verifier of one object may hold at once.
pub(super) const HASHING_MEMORY: usize = 64 << 20;

// A member's hasher, for the decoder.
struct Hasher(ExtentHashing);

impl Hashing for Hasher {
    fn hash(&self, offset: u64, bytes: &[u8]) -> Hashed {
        Hashed::new(self.0.hash(offset, bytes))
    }
}

// The most extents a kept record holds: a PAR3 file of a job's size has
// far fewer.
const MAX_EXTENTS: usize = 1 << 22;
// 1: two bits an extent, four extents a byte, lowest first: unknown,
// intact, damaged.
const RULED_FORMAT: u8 = 1;

// The rulings of one member as file `file` of the set `set`, as a
// checkpoint keeps them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct RuledFacts {
    format: u8,
    set: String,
    file: u32,
    member: MemberId,
    extents: u32,
    #[serde(with = "crate::byte_value")]
    bits: Vec<u8>,
}

impl RuledFacts {
    // The rulings, or `None` for a record this build cannot read or that
    // does not hold together: its member is then read back.
    fn read(self) -> Option<((String, MemberId), (usize, ExtentVerdicts))> {
        let extents = self.extents as usize;
        if self.format != RULED_FORMAT
            || extents > MAX_EXTENTS
            || self.bits.len() != extents.div_ceil(4)
        {
            return None;
        }
        let mut verdicts = ExtentVerdicts::new(extents);
        for index in 0..extents {
            match (self.bits[index / 4] >> ((index % 4) * 2)) & 0b11 {
                1 => verdicts.set(index, ExtentVerdict::Intact),
                2 => verdicts.set(index, ExtentVerdict::Damaged),
                _ => {}
            }
        }
        Some(((self.set, self.member), (self.file as usize, verdicts)))
    }
}

// Whether a verdict rules its extent.
fn rules(verdict: Option<ExtentVerdict>) -> bool {
    matches!(
        verdict,
        Some(ExtentVerdict::Intact | ExtentVerdict::Damaged)
    )
}

// One bound member's check: the set, file and path it is checked as, the
// verifier, and whether it accepted any bytes.
struct Checked {
    set: String,
    file: usize,
    path: String,
    layout: Arc<BlockLayout>,
    verifier: StreamingVerifier,
    hasher: Arc<Hasher>,
    accepted: bool,
    // What of the bytes the last feed placed is still owed its hash: it
    // shrinks from the front as the hashes of the article's pieces are
    // accepted in order.
    pending: Option<ByteRange>,
    // What a checkpoint kept, under what the verifier rules since.
    kept: Option<ExtentVerdicts>,
}

impl Checked {
    // The extents `range` of the member touches.
    fn extents(&self, range: ByteRange) -> std::ops::Range<usize> {
        let Some(shape) = self.layout.files().get(self.file) else {
            return 0..0;
        };
        let extents = &shape.extents;
        let end = range.end.min(shape.len);
        if range.start >= end {
            return 0..0;
        }
        let first = extents.first_after(range.start);
        let mut last = first;
        while extents.range(last).is_some_and(|extent| extent.start < end) {
            last += 1;
        }
        first..last
    }

    // The verifier's rulings, with what a checkpoint kept under them.
    fn verdicts(&self) -> ExtentVerdicts {
        let mut verdicts = self.verifier.verdicts().clone();
        if let Some(kept) = &self.kept {
            for index in 0..verdicts.len() {
                if !rules(verdicts.get(index)) && rules(kept.get(index)) {
                    verdicts.set(index, kept.get(index).expect("bounded"));
                }
            }
        }
        verdicts
    }

    // Bytes `range` the verifier will not be handed: nothing it ruled of
    // the extents they touch stands.
    fn forget(&mut self, range: ByteRange) {
        self.verifier.forget(range.start, range.len());
    }
}

#[derive(Default)]
pub(super) struct Hashers {
    members: BTreeMap<MemberId, Checked>,
    // The checked members by the path they are checked as.
    by_path: BTreeMap<String, MemberId>,
    // The sets the members were made for, with the first set and file that
    // describes each path, and each set's layout as it is made.
    made_for: Option<Arc<Vec<Par3Set>>>,
    described: BTreeMap<String, (String, usize, usize)>,
    layouts: BTreeMap<usize, Option<Arc<BlockLayout>>>,
    // Members whose last feed is still owed its hash.
    pending: Vec<MemberId>,
    // Rulings a checkpoint kept, until the member's verifier is made.
    restored: BTreeMap<(String, MemberId), (usize, ExtentVerdicts)>,
    budget: Option<MemoryBudget>,
    version: u64,
    #[cfg(test)]
    pub(super) accepted: usize,
    #[cfg(test)]
    pub(super) weighed: usize,
}

// The set id `repaired` names a set by: the digest of its root packet.
pub(super) fn set_id(set: &Par3Set) -> String {
    set.root_hash()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

// Whether each extent of the file is checked alone, by its own fingerprint
// or inline bytes.
fn checked_alone(layout: &BlockLayout, file: usize) -> bool {
    layout.files().get(file).is_some_and(|shape| {
        shape.extents.iter().all(|extent| {
            !matches!(
                extent.kind,
                ExtentKind::Block {
                    fingerprint: None,
                    ..
                }
            )
        })
    })
}

impl Hashers {
    pub(super) fn version(&self) -> u64 {
        self.version
    }

    pub(super) fn hashing(&self, member: MemberId) -> Option<Arc<dyn Hashing>> {
        let checked = self.members.get(&member)?;
        Some(Arc::clone(&checked.hasher) as Arc<dyn Hashing>)
    }

    fn options(&mut self) -> ExecutionOptions {
        let budget = self
            .budget
            .get_or_insert_with(|| MemoryBudget::new(HASHING_MEMORY))
            .clone();
        let mut options = ExecutionOptions::default();
        options.memory = budget;
        options
    }

    // A verifier for each bound member, under the first set that describes
    // its path, and none for a member no longer bound there. Only the paths
    // `changed` names are weighed, every path when the sets changed: a bind
    // that moved nothing returns at once.
    pub(super) fn bind(
        &mut self,
        bound: &BTreeMap<String, MemberId>,
        changed: BTreeSet<String>,
        sets: &Arc<Vec<Par3Set>>,
    ) {
        let same_sets = self
            .made_for
            .as_ref()
            .is_some_and(|read| Arc::ptr_eq(read, sets));
        if same_sets && changed.is_empty() {
            return;
        }
        let paths: BTreeSet<String> = if same_sets {
            changed
        } else {
            self.made_for = Some(Arc::clone(sets));
            self.layouts.clear();
            self.described.clear();
            for (at, set) in sets.iter().enumerate() {
                let id = set_id(set);
                for (file, described) in set.files().iter().enumerate() {
                    self.described
                        .entry(described.path().to_owned())
                        .or_insert_with(|| (id.clone(), file, at));
                }
            }
            bound.keys().chain(self.by_path.keys()).cloned().collect()
        };
        let mut moved = false;
        for path in paths {
            #[cfg(test)]
            {
                self.weighed += 1;
            }
            let wanted = bound
                .get(&path)
                .zip(self.described.get(&path))
                .map(|(member, (id, file, at))| (*member, id.clone(), *file, *at));
            let now = self.by_path.get(&path).copied();
            if let (Some(member), Some((want, id, file, _))) = (now, &wanted)
                && member == *want
                && self
                    .members
                    .get(&member)
                    .is_some_and(|checked| checked.set == *id && checked.file == *file)
            {
                continue;
            }
            if let Some(member) = now {
                moved |= self.forget(member);
            }
            if let Some((member, id, file, at)) = wanted
                && !self.members.contains_key(&member)
            {
                moved |= self.check(member, (id, file, at), path, sets);
            }
        }
        self.version += u64::from(moved);
    }

    // The member checked as file `file` of set `at`, at `path`.
    fn check(
        &mut self,
        member: MemberId,
        (id, file, at): (String, usize, usize),
        path: String,
        sets: &Arc<Vec<Par3Set>>,
    ) -> bool {
        let options = self.options();
        let layout = self
            .layouts
            .entry(at)
            .or_insert_with(|| BlockLayout::new(&sets[at], &options).ok().map(Arc::new))
            .clone();
        let Some(layout) = layout.filter(|layout| checked_alone(layout, file)) else {
            return false;
        };
        let Some((len, extents)) = layout
            .files()
            .get(file)
            .map(|shape| (shape.len, shape.extents.len()))
        else {
            return false;
        };
        let Ok(verifier) = StreamingVerifier::new(
            Arc::clone(&layout),
            file,
            SourceId(u64::from(member.0)),
            SourceSnapshot { len, generation: 0 },
            options,
        ) else {
            return false;
        };
        let kept = self
            .restored
            .remove(&(id.clone(), member))
            .filter(|(at, kept)| *at == file && kept.len() == extents)
            .map(|(_, kept)| kept);
        let hasher = Arc::new(Hasher(verifier.hashing()));
        self.by_path.insert(path.clone(), member);
        self.members.insert(
            member,
            Checked {
                set: id,
                file,
                path,
                layout,
                verifier,
                hasher,
                accepted: false,
                pending: None,
                kept,
            },
        );
        true
    }

    // The object is bound in another namespace: every check and every kept
    // ruling was of the old one's members.
    pub(super) fn rehomed(&mut self) {
        if !self.members.is_empty() {
            self.version += 1;
        }
        self.members.clear();
        self.by_path.clear();
        self.pending.clear();
        self.restored.clear();
    }

    fn forget(&mut self, member: MemberId) -> bool {
        let Some(checked) = self.members.remove(&member) else {
            return false;
        };
        self.by_path.remove(&checked.path);
        self.pending.retain(|at| *at != member);
        true
    }

    // Bytes the member was fed and no hash followed: the verifier forgets
    // them.
    fn settle(&mut self) {
        for member in std::mem::take(&mut self.pending) {
            let Some(checked) = self.members.get_mut(&member) else {
                continue;
            };
            if let Some(range) = checked.pending.take() {
                checked.forget(range);
            }
        }
    }

    // The member was fed bytes over `segments`: until their hashes come,
    // they are owed.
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
        // What a checkpoint kept of these extents is of bytes the member no
        // longer holds.
        let touched = checked.extents(range);
        if let Some(kept) = &mut checked.kept {
            for index in touched {
                kept.set(index, ExtentVerdict::Unknown);
            }
        }
        checked.pending = Some(range);
        self.pending.push(member);
    }

    // What the decoder made of the fresh bytes `range` of the member, right
    // after they were fed: taken when it starts where what is still owed a
    // hash starts, and refused otherwise.
    pub(super) fn hashed(&mut self, member: MemberId, range: ByteRange, hashed: Hashed) {
        let Some(checked) = self.members.get_mut(&member) else {
            return;
        };
        let Some(hashed) = hashed.take::<HashedExtents>() else {
            return;
        };
        let Some(owed) = checked.pending else {
            return;
        };
        if range.start != owed.start || range.end > owed.end || range.is_empty() {
            return;
        }
        // Bytes for another layout, or past the file, are none of its.
        if checked.verifier.accept(hashed).is_err() {
            return;
        }
        checked.accepted = true;
        if range.end == owed.end {
            checked.pending = None;
            self.pending.retain(|at| *at != member);
        } else {
            checked.pending = Some(ByteRange::new(range.end, owed.end));
        }
        #[cfg(test)]
        {
            self.accepted += 1;
        }
    }

    // What the member's articles ruled so far, when it is checked as file
    // `file` of the set `set` and accepted any of it or a checkpoint kept
    // any ruling; bytes still owed a hash are forgotten first.
    pub(super) fn ruled(
        &mut self,
        member: MemberId,
        set: &str,
        file: usize,
    ) -> Option<ExtentVerdicts> {
        self.settle();
        let checked = self.members.get(&member)?;
        if checked.set != set || checked.file != file {
            return None;
        }
        let verdicts = checked.verdicts();
        // A member nothing ruled is read back whole, as one never hashed
        // is.
        (checked.accepted || verdicts.iter().any(|verdict| rules(Some(verdict))))
            .then_some(verdicts)
    }

    // The rulings a checkpoint keeps: those of members with any, with what
    // is still owed a hash left unknown.
    pub(super) fn facts(&self) -> Vec<RuledFacts> {
        let mut out = Vec::new();
        for (member, checked) in &self.members {
            let verdicts = checked.verdicts();
            let owed = checked.pending.map_or(0..0, |range| checked.extents(range));
            let mut bits = vec![0u8; verdicts.len().div_ceil(4)];
            let mut any = false;
            for (index, verdict) in verdicts.iter().enumerate() {
                let value = match verdict {
                    _ if owed.contains(&index) => 0,
                    ExtentVerdict::Intact => 1,
                    ExtentVerdict::Damaged => 2,
                    ExtentVerdict::Unknown | ExtentVerdict::Unprotected => 0,
                };
                any |= value != 0;
                bits[index / 4] |= value << ((index % 4) * 2);
            }
            if any && verdicts.len() <= MAX_EXTENTS {
                out.push(RuledFacts {
                    format: RULED_FORMAT,
                    set: checked.set.clone(),
                    file: checked.file as u32,
                    member: *member,
                    extents: verdicts.len() as u32,
                    bits,
                });
            }
        }
        out
    }

    // Rulings a checkpoint kept, for the member's verifier once a bind makes
    // it again. A record that does not read is dropped.
    pub(super) fn restore(&mut self, facts: Vec<RuledFacts>) {
        self.restored = facts.into_iter().filter_map(RuledFacts::read).collect();
    }
}

#[cfg(test)]
mod ruled_tests {
    use super::*;

    // Rulings written to a checkpoint read back the same, the bits as one
    // MessagePack binary value, and a record of another format, past the
    // extent bound or of the wrong size reads as none.
    #[test]
    fn rulings_read_back_as_written_and_bad_records_read_as_none() {
        // Extents 0 and 5 intact, 4 damaged, 2 unprotected.
        let bits = vec![0b0000_0001, 0b0000_0110, 0];
        let facts = |format, extents, bits: Vec<u8>| RuledFacts {
            format,
            set: "set".to_owned(),
            file: 2,
            member: MemberId(3),
            extents,
            bits,
        };
        let mut unprotected = bits.clone();
        unprotected[0] |= 3 << 4;
        let written = rmp_serde::to_vec(&facts(RULED_FORMAT, 9, unprotected.clone())).unwrap();
        let mut bin = vec![0xc4, 3];
        bin.extend_from_slice(&unprotected);
        assert!(written.ends_with(&bin));
        let read_back: RuledFacts = rmp_serde::from_slice(&written).unwrap();
        assert_eq!(read_back, facts(RULED_FORMAT, 9, unprotected));
        let ((set, member), (file, read)) = read_back.read().unwrap();
        assert_eq!((set.as_str(), member, file), ("set", MemberId(3), 2));
        let ruled: Vec<_> = read.iter().collect();
        let mut expected = vec![ExtentVerdict::Unknown; 9];
        expected[0] = ExtentVerdict::Intact;
        expected[5] = ExtentVerdict::Intact;
        expected[4] = ExtentVerdict::Damaged;
        assert_eq!(ruled, expected);
        assert!(facts(2, 9, bits.clone()).read().is_none());
        assert!(facts(RULED_FORMAT, 13, bits).read().is_none());
        let past = MAX_EXTENTS as u32 + 1;
        let bits = vec![0; (past as usize).div_ceil(4)];
        assert!(facts(RULED_FORMAT, past, bits).read().is_none());
    }
}
