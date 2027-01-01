// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A namespace is the list of members an object produces. The root's members
// are the files of the job; a RAR object's are the files inside the RAR.
// Each member is a leaf, or is bound to the object that owns it. The
// namespace records what has arrived for each member, by range and by
// provenance, and the name the tree's ledger gave each one to be written
// under.

use std::collections::{BTreeMap, BTreeSet};
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::deliver::Provenance;
use crate::evidence::Algorithm;
use crate::marks::Marked;
use crate::object::{Clean, Kind, ObjectId};
use crate::recovery::Recovery;
use crate::sniff::{Sniff, signed, sniff_among};
use crate::spans::Spans;
use crate::volume::ByteRange;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemberId(pub u32);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Member {
    pub id: MemberId,
    // What the producer called it. Changes when a recovery object
    // recognises an obfuscated member and renames it, or when its producer,
    // having started it over, announces it again under another name.
    pub name: String,
    // The name it is written under: the wanted name until the tree's one
    // ledger places it, and what that ledger gave it after.
    pub output_name: String,
    pub length: Option<u64>,
    // The object that owns it, or `None` for a leaf. Decided once, at the
    // member boundary, by the sniffer; revised only by a refusal, which
    // unbinds it, or a retraction, which starts it over.
    pub bound_to: Option<ObjectId>,
    pub coverage: Coverage,
    // Nothing more will arrive for it: everything that could has.
    pub closed: bool,
    // The CRC32 its object's headers state for its bytes, when they do.
    pub crc32: Option<u32>,
    // Its producer checked the bytes it said against `crc32` as it decoded
    // them. Not kept: a restore folds a closed member's stated CRC32, and
    // one restored open checks its file as any other does.
    pub checked: bool,
    // Its front came: clean bytes from offset zero were once in hand, so
    // more than its name placed it, whether or not the front is kept now.
    // Only a retraction, which starts the member over, takes it back.
    pub fronted: bool,
    // The kind whose reading of it was refuted: a verdict about its bytes,
    // or a later piece's, said that kind was wrong against the claim its
    // set's names made. A name that moves it refutes nothing. That kind is
    // no answer to who owns it, now or after a restart: its bytes say
    // (`said`). Only a retraction takes it back.
    pub refuted: Option<Kind>,
    // Its object places it itself, and no run of that object makes it, as
    // the object said when it was in its node and announced it
    // (`Tree::own_word`). False for every member of an engine that makes
    // every member, and for one a run named while its object was out. Not
    // kept: a restore asks the rebuilt object again. A retraction keeps it:
    // the record says whose member it was until its producer announces it
    // again, when the tree sets it from the object's word then.
    pub own: bool,
    // How far its own articles reached, when their producer said so: past
    // what arrived where it lost bytes, short of its length where they
    // declared more than they held. Its coverage cannot tell the two apart,
    // as both are damage there. Not kept: a restore tells its close again at
    // its coverage's end.
    pub reached: Option<u64>,
}

impl Member {
    // What the member is, as founding asks it: by its name and its front,
    // among the members of its namespace, except that the kind whose
    // reading of it was refuted is no answer, and then its bytes alone say.
    // The one question every path asks that decides who owns a member. A
    // member whose name `never_open` names is a leaf whatever its front is;
    // while the rule is not known (`None`) nothing is said of it yet.
    pub fn said(
        &self,
        front: &[u8],
        namespace: &Namespace,
        never_open: &dyn Fn(&str) -> Option<bool>,
    ) -> Sniff {
        match never_open(&self.name) {
            Some(true) => return Sniff::Leaf,
            None => return Sniff::Pending,
            Some(false) => {}
        }
        let beside = namespace.members().map(|member| member.name.as_str());
        match sniff_among(&self.name, front, self.length, beside) {
            Sniff::Object(kind) if Some(kind) == self.refuted => signed(front, self.length),
            said => said,
        }
    }

    // The kind of digest its stated check is of: what a level that judges
    // the member folds as its bytes pass. A member that states no check
    // needs none, and nothing is folded for it.
    pub fn check(&self) -> Option<Algorithm> {
        self.crc32.map(|_| Algorithm::Crc32)
    }

    pub fn is_leaf(&self) -> bool {
        self.bound_to.is_none()
    }

    // Complete means every byte of a known length has arrived, in any
    // provenance. Whether it is also clean is `coverage.is_clean()`.
    pub fn is_complete(&self) -> bool {
        self.length
            .is_some_and(|length| self.coverage.covered(ByteRange::new(0, length)))
    }

    // Closed whole: nothing more will arrive, every byte did, and every one
    // of them is good. Such a member is delivered whatever its producer or
    // its siblings do after.
    pub fn is_whole(&self) -> bool {
        self.closed && self.is_complete() && self.coverage.is_clean()
    }
}

// One contiguous run of bytes that arrived, with how they arrived.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Run {
    pub range: ByteRange,
    pub provenance: Provenance,
}

// What has arrived for one member: disjoint runs in offset order, adjacent
// runs of one provenance merged. Writing a range replaces whatever it
// overlapped, which is what a repair does and what a replay must do.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Coverage {
    runs: Spans<Run>,
}

impl Coverage {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn runs(&self) -> impl Iterator<Item = &Run> {
        self.runs.values()
    }

    pub fn bytes_covered(&self) -> u64 {
        self.runs.values().map(|run| run.range.len()).sum()
    }

    // Whether runs tile every byte of `range`, whatever their provenance:
    // a lost run counts, so this says the range is accounted for, not that
    // its bytes arrived (`Provenance::arrived`).
    pub fn covered(&self, range: ByteRange) -> bool {
        if range.is_empty() {
            return true;
        }
        let mut cursor = range.start;
        for run in self.from(range).map(|(_, run)| run) {
            if run.range.end <= cursor {
                continue;
            }
            if run.range.start > cursor {
                return false;
            }
            cursor = run.range.end;
            if cursor >= range.end {
                return true;
            }
        }
        false
    }

    // Whether every byte in `range` arrived with a verified provenance.
    pub fn verified(&self, range: ByteRange) -> bool {
        self.covered(range)
            && self
                .overlapping(range)
                .all(|run| run.provenance.is_verified())
    }

    pub fn is_clean(&self) -> bool {
        self.runs.values().all(|run| run.provenance.is_verified())
    }

    // Whether any byte in `range` is held as damage: what clean bytes over
    // it would mend.
    pub fn damaged(&self, range: ByteRange) -> bool {
        self.overlapping(range)
            .any(|run| run.provenance.is_damaged())
    }

    // `range` cut where the record's word on arrival changes, in offset
    // order, each part with whether the record says its bytes arrived. A
    // part it says was lost may still hold bytes placed over the loss; one
    // it says arrived holds them.
    pub fn by_arrival(&self, range: ByteRange) -> Vec<(ByteRange, bool)> {
        let mut parts = Vec::new();
        let mut at = range.start;
        for run in self.overlapping(range) {
            if run.provenance.arrived() {
                continue;
            }
            let Some(lost) = run.range.intersect(range) else {
                continue;
            };
            if at < lost.start {
                parts.push((ByteRange::new(at, lost.start), true));
            }
            if lost.start.max(at) < lost.end {
                parts.push((ByteRange::new(lost.start.max(at), lost.end), false));
            }
            at = at.max(lost.end);
        }
        if at < range.end {
            parts.push((ByteRange::new(at, range.end), true));
        }
        parts
    }

    pub fn damaged_ranges(&self) -> impl Iterator<Item = ByteRange> + '_ {
        self.runs
            .values()
            .filter(|run| run.provenance.is_damaged())
            .map(|run| run.range)
    }

    // The runs `range` reaches, found from the one at or before its start,
    // so a member's every arrival reads only the runs it lands on.
    pub fn overlapping(&self, range: ByteRange) -> impl Iterator<Item = &Run> {
        self.from(range)
            .map(|(_, run)| run)
            .filter(move |run| run.range.intersect(range).is_some())
    }

    // The runs that start before `range` ends, from the one at or before its
    // start: runs are disjoint and in offset order, so no earlier run can
    // reach it, and a probe reads only the runs it spans.
    fn from(&self, range: ByteRange) -> impl Iterator<Item = (u64, &Run)> {
        let from = self
            .runs
            .last_to(range.start)
            .map_or(range.start, |(start, _)| start);
        self.runs.range(from..range.end.max(from))
    }

    // Record that `range` arrived with `provenance`, replacing any earlier
    // record of those bytes.
    pub fn write(&mut self, range: ByteRange, provenance: Provenance) {
        if range.is_empty() {
            return;
        }
        self.cut(range);
        let mut run = Run { range, provenance };
        // Merge with a same-provenance neighbour on either side.
        let before = self.runs.range(..range.start).next_back();
        if let Some((start, before)) = before.map(|(start, run)| (start, *run))
            && before.range.end == run.range.start
            && before.provenance == provenance
        {
            self.runs.remove(start);
            run.range.start = before.range.start;
        }
        if let Some(&after) = self.runs.get(run.range.end)
            && after.provenance == provenance
        {
            self.runs.remove(after.range.start);
            run.range.end = after.range.end;
        }
        self.runs.insert(run.range.start, run);
    }

    // Forget `range`: the bytes are gone, for example after a retraction.
    pub fn erase(&mut self, range: ByteRange) {
        self.cut(range);
    }

    pub fn clear(&mut self) {
        self.runs.clear();
    }

    // Whether its runs stand in a map, which one run alone never needs.
    #[cfg(any(test, feature = "test-support"))]
    pub fn mapped(&self) -> bool {
        self.runs.mapped()
    }

    // Remove `range` from every run it overlaps, keeping the parts outside it.
    fn cut(&mut self, range: ByteRange) {
        let touched: Vec<Run> = self
            .from(range)
            .map(|(_, run)| *run)
            .filter(|run| run.range.end > range.start)
            .collect();
        for run in touched {
            self.runs.remove(run.range.start);
            if run.range.start < range.start {
                let left = Run {
                    range: ByteRange::new(run.range.start, range.start),
                    ..run
                };
                self.runs.insert(left.range.start, left);
            }
            if run.range.end > range.end {
                let right = Run {
                    range: ByteRange::new(range.end, run.range.end),
                    ..run
                };
                self.runs.insert(right.range.start, right);
            }
        }
    }
}

// The members of one object, and the names they are written under. Every
// way to change a member's record marks it, as does every change to what
// the tree keeps of it beside the record, so a snapshot reads again only the
// members marked since it read last.
#[derive(Debug, Default)]
pub struct Namespace {
    members: Marked<MemberId, Member>,
    next: u32,
    // The front of each member, up to FIRST_BYTES: what a recovery object
    // recognises an obfuscated member by. Kept apart from the members so a
    // member record stays a plain value.
    first_bytes: BTreeMap<MemberId, Front>,
    // Further postings of a member, each by the member it is: a volume
    // posted again under a name of its own. A posting keeps its own record
    // of what arrived under its name and whether it ended; everywhere else
    // it is the member, and the namespace lists it nowhere.
    copies: BTreeMap<MemberId, MemberId>,
    // The further postings that fold into each member that has any, filed
    // with `copies`, so a member posted once asks nothing of them and one
    // posted again reads only its own.
    folded: BTreeMap<MemberId, Folded>,
    // The members posted more than once whose own posting ended. Such a
    // member closes once its own posting and every further one have.
    ended: BTreeSet<MemberId>,
    // The names of every record, kept as they come, change and go, so
    // what a member is by the names beside it is a lookup.
    listing: crate::sniff::Listing,
    // How many further postings' records `copies_of` has read.
    #[cfg(test)]
    copies_read: AtomicUsize,
}

// The further postings of one member, and how many of them have not ended.
#[derive(Debug, Default)]
struct Folded {
    copies: BTreeSet<MemberId>,
    open: usize,
}

// What arrived of FIRST_BYTES of a member from `at`, and how: bytes past a
// hole are kept, so the front reaches as far as they do once it fills, and
// damage is a hole with bytes in it, filled by the repair that replaces it.
// The window starts at the member's start, unless no clean byte arrived in
// its first FIRST_BYTES: then it starts at the lowest clean byte that did,
// so a member whose first article never comes clean still shows its clean
// bytes, and where they start. A clean byte lower down moves it back.
#[derive(Debug, Default)]
struct Front {
    at: u64,
    bytes: Vec<u8>,
    arrived: Coverage,
    // Which write left the front as it is: drawn from one sequence every
    // namespace shares, so no two writes anywhere carry the same stamp. A
    // recovery object that moves between namespaces, or outlives one, never
    // mistakes another front for one it read.
    stamp: u64,
}

// The stamps fronts are written under. Zero is no front.
static FRONT_WRITES: AtomicU64 = AtomicU64::new(1);

// How much of a member's front the namespace keeps. PAR2 identifies a file
// by the MD5 of its first 16 KiB, and nothing needs more.
pub const FIRST_BYTES: usize = 16 * 1024;

// Where the kept window starts for a member whose lowest clean byte is at
// `lowest`: at the start when that byte is inside the first FIRST_BYTES,
// else at that byte.
pub fn window_start(lowest: u64) -> u64 {
    if lowest < FIRST_BYTES as u64 {
        0
    } else {
        lowest
    }
}

impl Front {
    // The window moved to start at `at`: what it held there stays, the rest
    // goes.
    fn move_to(&mut self, at: u64) {
        let window = ByteRange::at(at, FIRST_BYTES as u64);
        let mut moved = Front {
            at,
            bytes: Vec::new(),
            arrived: Coverage::new(),
            stamp: self.stamp,
        };
        for run in self.arrived.runs() {
            let Some(range) = run
                .range
                .intersect(window)
                .filter(|range| !range.is_empty())
            else {
                continue;
            };
            let from = (range.start - self.at) as usize;
            let to = (range.end - self.at) as usize;
            let into = (range.start - at) as usize;
            let end = into + (to - from);
            if end > moved.bytes.len() {
                moved.bytes.resize(end, 0);
            }
            moved.bytes[into..end].copy_from_slice(&self.bytes[from..to]);
            moved.arrived.write(range, run.provenance);
        }
        *self = moved;
    }

    fn holds_clean(&self) -> bool {
        self.arrived.runs().any(|run| !run.provenance.is_damaged())
    }

    // The first clean run the window holds, and where it starts.
    fn clean(&self) -> (u64, &[u8]) {
        let mut start = None;
        let mut reached = 0;
        for run in self.arrived.runs() {
            match start {
                None if !run.provenance.is_damaged() => {
                    start = Some(run.range.start);
                    reached = run.range.end;
                }
                None => {}
                Some(_) if run.range.start == reached && !run.provenance.is_damaged() => {
                    reached = run.range.end;
                }
                Some(_) => break,
            }
        }
        let Some(start) = start else {
            return (0, &[]);
        };
        let from = ((start - self.at) as usize).min(self.bytes.len());
        let to = ((reached - self.at) as usize).min(self.bytes.len());
        (start, &self.bytes[from..to])
    }
}

impl Namespace {
    pub fn new() -> Self {
        Self::default()
    }

    // A member the producer announced. Its output name is the tree's to
    // give; until it does, the member wants the name it was announced by.
    pub fn announce(&mut self, name: &str, length: Option<u64>) -> MemberId {
        let id = MemberId(self.next);
        self.next += 1;
        self.listing.add(name);
        self.members.insert(
            id,
            Member {
                id,
                name: name.to_owned(),
                output_name: name.to_owned(),
                length,
                bound_to: None,
                coverage: Coverage::new(),
                closed: false,
                crc32: None,
                checked: false,
                fronted: false,
                refuted: None,
                own: false,
                reached: None,
            },
        );
        id
    }

    // Restore a member with the identity and names it had before. The next
    // announced member comes after every restored one; the tree's ledger
    // takes the names back with `Tree::rebuild_names`.
    pub fn restore(&mut self, member: Member) {
        self.next = self.next.max(member.id.0 + 1);
        let (id, now) = (member.id, member.closed);
        self.listing.add(&member.name);
        if let Some(was) = self.members.insert(id, member) {
            self.listing.forget(&was.name);
            self.closing(id, was.closed, now);
        }
    }

    pub fn get(&self, member: MemberId) -> Option<&Member> {
        self.members.get(&member)
    }

    pub fn get_mut(&mut self, member: MemberId) -> Option<&mut Member> {
        self.members.get_mut(&member)
    }

    // The member's rows changed by what the tree keeps of it beside its
    // record: its owner, whether it waits on one, what it was given up as.
    // A further posting of it answers by it, so each is marked with it.
    pub fn mark(&mut self, member: MemberId) {
        self.members.mark(member);
        if let Some(folded) = self.folded.get(&member) {
            for copy in &folded.copies {
                self.members.mark(*copy);
            }
        }
    }

    // The generation of the members' marks: a change to one marks it under
    // a later one.
    pub fn generation(&self) -> u64 {
        self.members.marks().at()
    }

    // The members marked since generation `at`, one gone since among them.
    pub fn changed_since(&self, at: u64) -> impl Iterator<Item = MemberId> + '_ {
        self.members.marks().since(at)
    }

    // Whether `members` lists the member: it is here, and is no further
    // posting of another.
    pub fn lists(&self, member: MemberId) -> bool {
        self.members.get(&member).is_some() && !self.copies.contains_key(&member)
    }

    // The members, each once: a further posting of one is not listed.
    pub fn members(&self) -> impl Iterator<Item = &Member> + Clone {
        self.members
            .values()
            .filter(|member| !self.copies.contains_key(&member.id))
    }

    // Every record, the members' and each further posting's own, which a
    // checkpoint keeps.
    pub fn records(&self) -> impl Iterator<Item = &Member> {
        self.members.values()
    }

    pub fn len(&self) -> usize {
        self.members.len() - self.copies.len()
    }

    // How many records the namespace keeps: its members, and each further
    // posting folded into one, which keeps a record of its own.
    pub fn records_len(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    // The member a posting is: itself, or the member it was folded into.
    pub fn resolve(&self, posting: MemberId) -> MemberId {
        self.copies.get(&posting).copied().unwrap_or(posting)
    }

    // The member `copy` was folded into, when it was.
    pub fn copy_of(&self, copy: MemberId) -> Option<MemberId> {
        self.copies.get(&copy).copied()
    }

    // `copy` is a further posting of `into` from now on.
    fn link(&mut self, copy: MemberId, into: MemberId) {
        self.unlink(copy);
        let open = self.members.get(&copy).is_some_and(|record| !record.closed);
        let folded = self.folded.entry(into).or_default();
        folded.copies.insert(copy);
        folded.open += usize::from(open);
        self.copies.insert(copy, into);
    }

    // `copy` is no further posting of anything.
    fn unlink(&mut self, copy: MemberId) {
        let Some(was) = self.copies.remove(&copy) else {
            return;
        };
        let open = self.members.get(&copy).is_some_and(|record| !record.closed);
        if let Some(folded) = self.folded.get_mut(&was) {
            folded.copies.remove(&copy);
            folded.open -= usize::from(open);
            if folded.copies.is_empty() {
                self.folded.remove(&was);
            }
        }
    }

    // The record of `posting` went from closed `was` to closed `now`: a
    // further posting that ends, or opens again, is counted for the member
    // it folds into.
    fn closing(&mut self, posting: MemberId, was: bool, now: bool) {
        let Some(folded) = self
            .copies
            .get(&posting)
            .and_then(|into| self.folded.get_mut(into))
        else {
            return;
        };
        match (was, now) {
            (false, true) => folded.open -= 1,
            (true, false) => folded.open += 1,
            _ => {}
        }
    }

    // Whether any further posting folds into the member.
    fn has_copies(&self, member: MemberId) -> bool {
        self.folded.contains_key(&member)
    }

    // How many further postings of the member have not ended.
    fn open_copies(&self, member: MemberId) -> usize {
        self.folded.get(&member).map_or(0, |folded| folded.open)
    }

    // The further postings of the member, by their own records.
    pub fn copies_of(&self, member: MemberId) -> impl Iterator<Item = &Member> + '_ {
        self.folded
            .get(&member)
            .into_iter()
            .flat_map(|folded| folded.copies.iter())
            .filter_map(|copy| self.members.get(copy))
            .inspect(|_| {
                #[cfg(test)]
                self.copies_read.fetch_add(1, Ordering::Relaxed);
            })
    }

    // Which posting brought each part of `range` of a member: a further
    // posting where its record holds the part, the member's own posting for
    // the rest. Bytes a member already took, delivered again by the posting
    // that brought them, meet the first copy as they met it then and are
    // taken again. A posting that is a further posting brought all of it.
    pub fn brought(&self, posting: MemberId, range: ByteRange) -> Vec<(ByteRange, MemberId)> {
        let member = self.resolve(posting);
        if member != posting {
            return vec![(range, posting)];
        }
        let mut copies: Vec<&Member> = self.copies_of(member).collect();
        copies.sort_by_key(|copy| copy.id);
        let mut by = Vec::new();
        let mut claimed = Coverage::new();
        for copy in copies {
            for run in copy.coverage.overlapping(range) {
                let Some(piece) = run.range.intersect(range) else {
                    continue;
                };
                by.extend(
                    gaps(piece, &claimed)
                        .into_iter()
                        .map(|part| (part, copy.id)),
                );
                claimed.write(piece, Provenance::Fresh);
            }
        }
        by.extend(gaps(range, &claimed).into_iter().map(|part| (part, member)));
        by.sort_by_key(|(part, _)| part.start);
        by
    }

    // Every posting of the member: its own record, then its copies'.
    pub fn postings(&self, member: MemberId) -> impl Iterator<Item = &Member> + '_ {
        self.members
            .get(&member)
            .into_iter()
            .chain(self.copies_of(member))
    }

    // Whether `copy` can fold into `into` as another posting of it: their
    // fronts agree wherever both brought them clean, and both did somewhere,
    // since a front that never came, or came damaged, says nothing. A
    // posting that has further postings of its own does not fold, nor does
    // one into itself.
    pub fn folds(&self, copy: MemberId, into: MemberId) -> bool {
        let (Some(one), Some(other)) = (self.members.get(&copy), self.members.get(&into)) else {
            return false;
        };
        if copy == into
            || self.copies.contains_key(&copy)
            || self.copies.contains_key(&into)
            || self.folded.contains_key(&copy)
        {
            return false;
        }
        let (front, held) = (self.first_bytes(copy), self.first_bytes(into));
        let common = ByteRange::new(0, front.len().min(held.len()) as u64);
        let mut clean = Coverage::new();
        clean_within(&one.coverage, common, &mut clean);
        let mut agreed = 0;
        for run in other.coverage.overlapping(common) {
            if !run.provenance.is_verified() {
                continue;
            }
            for mine in clean.overlapping(run.range) {
                let Some(shared) = mine.range.intersect(run.range) else {
                    continue;
                };
                let (start, end) = (shared.start as usize, shared.end as usize);
                if front[start..end] != held[start..end] {
                    return false;
                }
                agreed += end - start;
            }
        }
        agreed > 0
    }

    // `copy` is another posting of `into`: from now on its bytes are
    // `into`'s, and its own record holds what `into` took of it, which is
    // nothing yet. What it recorded while it was a member of its own comes
    // back, each run with how it arrived: those bytes go down again as
    // `into`'s, and where `into` holds them clean already they were never
    // the copy's to give. A member that closed before stays closed: what
    // the copy brings after mends it, as a repair would.
    pub fn fold(&mut self, copy: MemberId, into: MemberId) -> Option<Coverage> {
        if !self.folds(copy, into) {
            return None;
        }
        if self.members.get(&into).is_some_and(|record| record.closed) {
            self.ended.insert(into);
        }
        self.link(copy, into);
        self.members
            .get_mut(&copy)
            .map(|record| std::mem::take(&mut record.coverage))
    }

    // A fold a checkpoint recorded. Whether the member's own posting had
    // ended is not kept: the restored job closes again every volume with
    // nothing left to fetch, which ends that posting again.
    pub fn restore_copy(&mut self, copy: MemberId, into: MemberId) -> bool {
        let folds = copy != into
            && self.members.contains_key(&copy)
            && self.members.contains_key(&into)
            && !self.copies.contains_key(&into);
        if folds {
            self.link(copy, into);
            self.members.mark(copy);
        }
        folds
    }

    // The posting brings nothing more. The member it is closes once every
    // posting of it has: true when that is now.
    pub fn end(&mut self, posting: MemberId) -> bool {
        let member = self.resolve(posting);
        match self.members.get_mut(&posting) {
            Some(copy) if posting != member => {
                let was = std::mem::replace(&mut copy.closed, true);
                self.closing(posting, was, true);
            }
            Some(_) => {
                self.ended.insert(member);
            }
            None => return false,
        }
        let every = self.ended.contains(&member) && self.open_copies(member) == 0;
        if !self.has_copies(member) {
            self.ended.remove(&member);
        }
        let Some(record) = self
            .members
            .get_mut(&member)
            .filter(|record| !record.closed)
        else {
            return false;
        };
        record.closed = every;
        every
    }

    // Bytes of `posting` over `range` are not in hand: a restart could not
    // read them back, and they come again. The posting holds none of them,
    // and the member it is loses what it took of them: all of `range` from
    // its own posting, and from a further posting only what that posting's
    // record says the member took, since the rest came from another posting
    // and is not this one's to lose. Both are open until they come. Returns
    // the member and the parts of `range` it lost, in order.
    pub fn uncover(&mut self, posting: MemberId, range: ByteRange) -> (MemberId, Vec<ByteRange>) {
        let member = self.resolve(posting);
        let lost: Vec<ByteRange> = if posting == member {
            vec![range]
        } else {
            self.members.get(&posting).map_or_else(Vec::new, |copy| {
                copy.coverage
                    .overlapping(range)
                    .filter_map(|run| run.range.intersect(range))
                    .collect()
            })
        };
        if let Some(record) = self.members.get_mut(&posting) {
            record.coverage.erase(range);
            let was = std::mem::replace(&mut record.closed, false);
            self.closing(posting, was, false);
        }
        if let Some(record) = self.members.get_mut(&member) {
            for part in &lost {
                record.coverage.erase(*part);
            }
            record.closed = false;
        }
        (member, lost)
    }

    // More of `posting` comes again: its record is open until it ends.
    pub fn reopen(&mut self, posting: MemberId) {
        if let Some(record) = self.members.get_mut(&posting) {
            let was = std::mem::replace(&mut record.closed, false);
            self.closing(posting, was, false);
        }
    }

    // Bytes of `posting` arrived over `range` with `provenance`. The
    // posting records them, and the member it is takes them except where
    // another posting brought those bytes first, or its own record already
    // answers them: the first copy, clean or refuted, stands against every
    // other posting's copy but a repair, a repair stands against everything
    // but a repair, and anything replaces other damage or a hole. What it takes
    // lands as it came, except under a checksum's verdict, which stands
    // over the bytes it judged until a repair. Returns the member and the
    // parts of `range` it took, in order, each with what it landed as.
    pub fn arrive(
        &mut self,
        posting: MemberId,
        range: ByteRange,
        provenance: Provenance,
    ) -> (MemberId, Vec<(ByteRange, Provenance)>) {
        self.land(posting, range, provenance, false)
    }

    // A set's own repair of `range`, as it comes back: as `arrive`, except
    // that bytes a repair already wrote stand against it. Two sets that
    // disagree on a member never rewrite each other's repair: the first
    // stands, and the second loses where they differ.
    pub fn arrive_repair(
        &mut self,
        posting: MemberId,
        range: ByteRange,
    ) -> (MemberId, Vec<(ByteRange, Provenance)>) {
        self.land(posting, range, Provenance::Repaired, true)
    }

    fn land(
        &mut self,
        posting: MemberId,
        range: ByteRange,
        provenance: Provenance,
        contested: bool,
    ) -> (MemberId, Vec<(ByteRange, Provenance)>) {
        let (member, taken) = self.taken_of(posting, range, provenance, contested);
        // A further posting records what the member took of it: bytes the
        // first copy answered were never its, and say nothing of it.
        let postings: &[MemberId] = if posting == member {
            &[member]
        } else {
            &[posting, member]
        };
        for id in postings {
            if let Some(record) = self.members.get_mut(id) {
                for &(part, landed) in &taken {
                    record.coverage.write(part, landed);
                }
            }
        }
        (member, taken)
    }

    // The same acceptance decision used by arrive, before evidence is fed:
    // the parts of `range` the member takes, each with what it lands as.
    pub fn taking(
        &self,
        posting: MemberId,
        range: ByteRange,
        provenance: Provenance,
    ) -> (MemberId, Vec<(ByteRange, Provenance)>) {
        self.taken_of(posting, range, provenance, false)
    }

    fn taken_of(
        &self,
        posting: MemberId,
        range: ByteRange,
        provenance: Provenance,
        contested: bool,
    ) -> (MemberId, Vec<(ByteRange, Provenance)>) {
        let member = self.resolve(posting);
        // A member that holds nothing over `range` has nothing to land on.
        let held = self
            .members
            .get(&member)
            .map(|record| &record.coverage)
            .filter(|held| held.overlapping(range).next().is_some());
        let mut taken: Vec<(ByteRange, Provenance)> = Vec::new();
        let mut take = |piece: ByteRange, landed: Provenance| match taken.last_mut() {
            Some((last, was)) if last.end == piece.start && *was == landed => last.end = piece.end,
            _ => taken.push((piece, landed)),
        };
        let standing = self.standing(posting, member, range, provenance, contested);
        for part in gaps(range, &standing) {
            let mut at = part.start;
            for run in held.into_iter().flat_map(|held| held.overlapping(part)) {
                let Some(piece) = run.range.intersect(part) else {
                    continue;
                };
                if piece.start > at {
                    take(ByteRange::new(at, piece.start), provenance);
                }
                take(piece, run.provenance.landing(provenance));
                at = piece.end;
            }
            if at < part.end {
                take(ByteRange::new(at, part.end), provenance);
            }
        }
        (member, taken)
    }

    // What of `range` stands against bytes of `posting` arriving with
    // `provenance`: what another posting brought first, against any copy
    // but a repair, since the first copy stands, and what the member's own
    // record answers: a contested repair is answered by an earlier one too.
    fn standing(
        &self,
        posting: MemberId,
        member: MemberId,
        range: ByteRange,
        provenance: Provenance,
        contested: bool,
    ) -> Coverage {
        let mut standing = match provenance {
            Provenance::Repaired => Coverage::new(),
            Provenance::Fresh | Provenance::Damaged | Provenance::Refuted | Provenance::Lost => {
                self.first_elsewhere(posting, member, range)
            }
        };
        if let Some(record) = self.members.get(&member) {
            for run in record.coverage.overlapping(range) {
                if (run.provenance.answers(provenance)
                    || (contested && run.provenance == Provenance::Repaired))
                    && let Some(piece) = run.range.intersect(range)
                {
                    standing.write(piece, Provenance::Fresh);
                }
            }
        }
        standing
    }

    // What of `range` a posting of the member other than `posting` brought
    // first. A further posting's own record says what it brought clean; the
    // member's own posting is whatever the member holds that `posting` did
    // not bring, but damage: a copy a checksum refuted is still the first
    // copy, and only a repair displaces it.
    fn first_elsewhere(&self, posting: MemberId, member: MemberId, range: ByteRange) -> Coverage {
        let mut clean = Coverage::new();
        // A member no further posting folds into has none to ask, and is
        // the posting itself.
        if !self.has_copies(member) {
            return clean;
        }
        if posting != member
            && let (Some(record), Some(own)) =
                (self.members.get(&member), self.members.get(&posting))
        {
            let mut held = Coverage::new();
            for run in record.coverage.overlapping(range) {
                if !matches!(run.provenance, Provenance::Damaged | Provenance::Lost)
                    && let Some(piece) = run.range.intersect(range)
                {
                    held.write(piece, Provenance::Fresh);
                }
            }
            let mut brought = Coverage::new();
            clean_within(&own.coverage, range, &mut brought);
            for run in brought.runs() {
                held.erase(run.range);
            }
            for run in held.runs() {
                clean.write(run.range, Provenance::Fresh);
            }
        }
        // Where what the member holds stands over all of `range`, no other
        // posting adds to it, and none is asked.
        if clean.covered(range) {
            return clean;
        }
        for copy in self.copies_of(member).filter(|copy| copy.id != posting) {
            clean_within(&copy.coverage, range, &mut clean);
        }
        clean
    }

    pub fn bind(&mut self, member: MemberId, object: ObjectId) {
        if let Some(found) = self.members.get_mut(&member) {
            found.bound_to = Some(object);
        }
    }

    pub fn unbind(&mut self, member: MemberId) {
        if let Some(found) = self.members.get_mut(&member) {
            found.bound_to = None;
        }
    }

    // The one identity revision after the first bytes: a recovery object
    // recognised the member. The name it now wants goes up to the tree,
    // whose ledger moves its output name, in `Tree::rename`.
    pub fn rename(&mut self, member: MemberId, name: &str) -> Option<&Member> {
        let found = self.members.get_mut(&member)?;
        self.listing.forget(&found.name);
        self.listing.add(name);
        found.name = name.to_owned();
        Some(found)
    }

    // A recovery object recognised the member as a file it describes: it
    // takes the description's name and length. A member none of whose bytes
    // decoded reached only the post's encoded bound, and what it reached
    // past the length is not it.
    pub fn recognise(&mut self, member: MemberId, name: &str, length: u64) -> Option<&Member> {
        let found = self.members.get_mut(&member)?;
        self.listing.forget(&found.name);
        self.listing.add(name);
        found.name = name.to_owned();
        let reached = found.coverage.runs().last().map_or(0, |run| run.range.end);
        if reached > length {
            found.coverage.erase(ByteRange::new(length, reached));
        }
        found.length = Some(length);
        Some(found)
    }

    // A member bound under its own name is a file its recovery set describes
    // as `size` long; `verified` says the set's blocks verify, as it ruled
    // it clean or repaired it. The one place a recovery set settles a
    // member's length: verified, the member is the length the set
    // describes, shorter or longer than what arrived, as par2 rebuilds a
    // file of another size at the size it describes. Before that, a member
    // that reached less and holds damage takes the described length, so
    // the tail it lacks is damage to repair. True when its length changed.
    pub fn take_described(&mut self, member: MemberId, size: u64, verified: bool) -> bool {
        let Some(found) = self.members.get(&member) else {
            return false;
        };
        let differs = found.length.is_some_and(|length| length != size);
        let short = found.length.is_some_and(|length| length < size) && !found.coverage.is_clean();
        if (verified && differs) || short {
            let name = found.name.clone();
            self.recognise(member, &name, size);
            return true;
        }
        false
    }

    // A recovery object repaired the member and describes it as `size`
    // long, but it is booked longer, with no verified byte past that size:
    // what lies past was booked for articles that never came, and the
    // member keeps its name and takes the described size. True when it did.
    pub fn trim_booked(&mut self, member: MemberId, size: u64) -> bool {
        let Some(found) = self.members.get(&member) else {
            return false;
        };
        let booked = found.length.is_some_and(|length| length > size)
            && !found
                .coverage
                .overlapping(ByteRange::new(size, u64::MAX))
                .any(|run| run.provenance.is_verified());
        if booked {
            let name = found.name.clone();
            self.recognise(member, &name, size);
        }
        booked
    }

    // The member starts over: its bytes are forgotten and it is unbound. Its
    // output name is kept, so what comes back lands where it was, until its
    // producer announces it again under another name. Whose member it was,
    // the object's or its run's (`own`), is kept too until that announce
    // says so again.
    pub fn retract(&mut self, member: MemberId) {
        if let Some(found) = self.members.get_mut(&member) {
            found.coverage.clear();
            found.bound_to = None;
            found.length = None;
            let was = std::mem::replace(&mut found.closed, false);
            found.crc32 = None;
            found.checked = false;
            found.fronted = false;
            found.refuted = None;
            found.reached = None;
            self.closing(member, was, false);
        }
        self.ended.remove(&member);
        self.first_bytes.remove(&member);
    }

    // The member is gone for good, and its further postings with it. Its
    // name is the tree's to release.
    pub fn remove(&mut self, member: MemberId) -> Option<Member> {
        let copies: Vec<MemberId> = self.copies_of(member).map(|copy| copy.id).collect();
        for copy in copies {
            self.unlink(copy);
            self.first_bytes.remove(&copy);
            if let Some(gone) = self.members.remove(&copy) {
                self.listing.forget(&gone.name);
            }
        }
        self.unlink(member);
        self.ended.remove(&member);
        self.first_bytes.remove(&member);
        let gone = self.members.remove(&member)?;
        self.listing.forget(&gone.name);
        Some(gone)
    }

    // Whether a member's name is a recovery volume's by the names of the
    // namespace beside it (`Listing::recovery`).
    pub fn names_recovery_beside(&self, name: &str) -> bool {
        self.listing.recovery(name)
    }

    // Whether a member is recovery data: by its front, whatever its name,
    // once the front has said (`sniff::recovery_by_front`); by its posted
    // name among the names beside it (`names_recovery_beside`) only while
    // the front has not, its first article lost or not yet come. The one
    // answer the tree, the census, the delivery and the caps read for a
    // member no object holds.
    pub fn recovery_data(&self, member: MemberId) -> bool {
        let Some(record) = self.get(member) else {
            return false;
        };
        self.recovery_by_front(member)
            .unwrap_or_else(|| self.names_recovery_beside(&record.name))
    }

    // What the member's front alone says of its being recovery data, `None`
    // while it says nothing (`sniff::recovery_by_front`). A RAR3 recovery
    // volume's front signs nothing, so under RAR's `.rev` it says nothing,
    // unless the RAR recovery object that held the member refuted it by the
    // footer it ends on (`RarRecovery::deliver`): then a front that signs
    // nothing is no recovery data, as under any other name.
    pub fn recovery_by_front(&self, member: MemberId) -> Option<bool> {
        let record = self.get(member)?;
        let front = self.first_bytes(member);
        let said = crate::sniff::recovery_by_front(&record.name, front, record.length);
        match said {
            None if record.refuted == Some(crate::object::Kind::RarRecovery)
                && !front.is_empty()
                && matches!(
                    crate::sniff::signed(front, record.length),
                    crate::sniff::Sniff::Leaf
                ) =>
            {
                Some(false)
            }
            said => said,
        }
    }

    // Keep the part of a delivered range that lies in the member's first
    // FIRST_BYTES, with how it arrived. Bytes over what is kept replace it,
    // the way a repair replaces a damaged first article.
    pub fn keep_first_bytes(
        &mut self,
        member: MemberId,
        offset: u64,
        bytes: &[u8],
        provenance: Provenance,
    ) {
        if !self.members.contains_key(&member) {
            return;
        }
        if bytes.is_empty() {
            return;
        }
        // A clean byte below the window, or one anywhere while the window
        // holds none, moves it.
        let (held_at, holds_clean) = self
            .first_bytes
            .get(&member)
            .map_or((0, false), |front| (front.at, front.holds_clean()));
        let at = window_start(offset);
        let moves = !provenance.is_damaged() && at != held_at && (at < held_at || !holds_clean);
        let window = ByteRange::at(if moves { at } else { held_at }, FIRST_BYTES as u64);
        let Some(kept) = ByteRange::at(offset, bytes.len() as u64)
            .intersect(window)
            .filter(|kept| !kept.is_empty())
        else {
            return;
        };
        let front = self.first_bytes.entry(member).or_default();
        if moves {
            front.move_to(at);
        }
        let start = (kept.start - front.at) as usize;
        let end = (kept.end - front.at) as usize;
        let from = (kept.start - offset) as usize;
        if end > front.bytes.len() {
            front.bytes.resize(end, 0);
        }
        front.bytes[start..end].copy_from_slice(&bytes[from..from + (end - start)]);
        front.arrived.write(kept, provenance);
        front.stamp = FRONT_WRITES.fetch_add(1, Ordering::Relaxed);
        if !self.first_bytes(member).is_empty()
            && let Some(record) = self.members.get_mut(&member)
        {
            record.fronted = true;
        }
    }

    // The member's front: what arrived contiguous from offset zero, at most
    // FIRST_BYTES, because a front with a hole in it identifies nothing,
    // and damage says nothing of what the member is.
    pub fn first_bytes(&self, member: MemberId) -> &[u8] {
        self.stamped_front(member).1
    }

    // The clean bytes the member has, and where they start: its front, or,
    // with none, the first clean run the kept window holds past the hole
    // where its front stopped, at most FIRST_BYTES of it. What an object is
    // offered the member by.
    pub fn clean(&self, member: MemberId) -> Clean<'_> {
        let front = self.first_bytes(member);
        if !front.is_empty() {
            return Clean::start(front);
        }
        let (at, bytes) = self
            .first_bytes
            .get(&member)
            .map_or((0, &[][..]), Front::clean);
        Clean::run(at, bytes)
    }

    // The member's front with the stamp of the write that left it so: the
    // same stamp is the same front, and zero is none. Fronts are not kept
    // across a restart, so a restored front comes again under a new stamp.
    pub fn stamped_front(&self, member: MemberId) -> (u64, &[u8]) {
        let Some(front) = self.first_bytes.get(&member).filter(|front| front.at == 0) else {
            return (0, &[]);
        };
        let mut reached = 0;
        for run in front.arrived.runs() {
            if run.range.start != reached || run.provenance.is_damaged() {
                break;
            }
            reached = run.range.end;
        }
        let kept = usize::try_from(reached).unwrap_or(0).min(front.bytes.len());
        (front.stamp, &front.bytes[..kept])
    }

    // The member's front came once and is not in hand: a restart kept the
    // record of it, not its bytes. `Some(false)` while it comes again,
    // `Some(true)` once its first byte is lost, `None` when its front is in
    // hand or never came.
    pub fn front_away(&self, member: MemberId) -> Option<bool> {
        let record = self.members.get(&member)?;
        (record.fronted && self.first_bytes(member).is_empty())
            .then(|| record.coverage.damaged(ByteRange::new(0, 1)))
    }

    // The bytes the namespace keeps in memory for the record `member`: the
    // record with its names and the runs of what arrived, and its front with
    // the runs of where that arrived. A run alone is part of its record. Zero
    // for a record it does not hold.
    pub fn resident(&self, member: MemberId) -> u64 {
        let Some(record) = self.members.get(&member) else {
            return 0;
        };
        let run = std::mem::size_of::<(u64, Run)>();
        let mut bytes = std::mem::size_of::<Member>()
            + record.name.len()
            + record.output_name.len()
            + record.coverage.runs.apart() * run;
        if let Some(front) = self.first_bytes.get(&member) {
            bytes +=
                std::mem::size_of::<Front>() + front.bytes.len() + front.arrived.runs.apart() * run;
        }
        bytes as u64
    }

    pub fn find_by_name(&self, name: &str) -> Option<&Member> {
        self.members().find(|member| member.name == name)
    }

    // Whether every byte that arrived for every member arrived verified.
    // Coverage is the one record of damage; completion reads it here.
    pub fn is_clean(&self) -> bool {
        self.members().all(|member| member.coverage.is_clean())
    }

    // What of the member's damaged `range` a recovery object that found the
    // member whole or made it so proves: the part its checks reach, over
    // the member's length, or up to the range's end while that length is
    // not known.
    pub fn proven(
        &self,
        member: MemberId,
        range: ByteRange,
        recovery: &dyn Recovery,
    ) -> Option<ByteRange> {
        let length = self.get(member)?.length.unwrap_or(range.end);
        range.intersect(recovery.proves(member, length))
    }

    // Every damaged range of every member, in member order.
    pub fn damaged_ranges(&self) -> impl Iterator<Item = (MemberId, ByteRange)> + '_ {
        self.members().flat_map(|member| {
            member
                .coverage
                .damaged_ranges()
                .map(move |range| (member.id, range))
        })
    }
}

// Record in `into` what of `range` arrived clean in `coverage`.
fn clean_within(coverage: &Coverage, range: ByteRange, into: &mut Coverage) {
    for run in coverage.overlapping(range) {
        if run.provenance.is_verified()
            && let Some(piece) = run.range.intersect(range)
        {
            into.write(piece, Provenance::Fresh);
        }
    }
}

// The parts of `range` that `covered` does not reach, in order.
fn gaps(range: ByteRange, covered: &Coverage) -> Vec<ByteRange> {
    let mut out = Vec::new();
    let mut at = range.start;
    for run in covered.overlapping(range) {
        if run.range.start > at {
            out.push(ByteRange::new(at, run.range.start));
        }
        at = at.max(run.range.end);
    }
    if at < range.end {
        out.push(ByteRange::new(at, range.end));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    // A namespace's listing follows its members' names as they come,
    // change and go: an old `.p01` is recovery data only while a `.par2`
    // of its stem is a member's name.
    #[test]
    fn a_namespace_tells_old_numbered_volumes_by_its_members_now() {
        let mut namespace = Namespace::new();
        namespace.announce("x.p01", Some(10));
        assert!(!namespace.names_recovery_beside("x.p01"));
        let index = namespace.announce("a9f3c1e0", Some(10));
        assert!(!namespace.names_recovery_beside("x.p01"));
        namespace.rename(index, "x.par2");
        assert!(namespace.names_recovery_beside("x.p01"));
        let again = namespace.announce("x.par2", Some(10));
        namespace.remove(index);
        assert!(namespace.names_recovery_beside("x.p01"));
        namespace.recognise(again, "x.bin", 10);
        assert!(!namespace.names_recovery_beside("x.p01"));
        let restored = namespace.get(again).cloned().map(|mut member| {
            member.name = "x.par2".to_owned();
            member
        });
        namespace.restore(restored.expect("member"));
        assert!(namespace.names_recovery_beside("x.p01"));
    }

    fn runs(coverage: &Coverage) -> Vec<(u64, u64, Provenance)> {
        coverage
            .runs()
            .map(|run| (run.range.start, run.range.end, run.provenance))
            .collect()
    }

    fn landed(pieces: &[(u64, u64, Provenance)]) -> Vec<(ByteRange, Provenance)> {
        pieces
            .iter()
            .map(|&(start, end, provenance)| (ByteRange::new(start, end), provenance))
            .collect()
    }

    #[test]
    fn adjacent_runs_of_one_provenance_merge() {
        let mut coverage = Coverage::new();
        coverage.write(ByteRange::new(0, 10), Provenance::Fresh);
        coverage.write(ByteRange::new(20, 30), Provenance::Fresh);
        coverage.write(ByteRange::new(10, 20), Provenance::Fresh);
        assert_eq!(runs(&coverage), vec![(0, 30, Provenance::Fresh)]);
        assert!(coverage.covered(ByteRange::new(0, 30)));
        assert!(!coverage.covered(ByteRange::new(0, 31)));
    }

    #[test]
    fn a_repair_replaces_the_damaged_middle_of_a_run() {
        let mut coverage = Coverage::new();
        coverage.write(ByteRange::new(0, 30), Provenance::Damaged);
        coverage.write(ByteRange::new(10, 20), Provenance::Repaired);
        assert_eq!(
            runs(&coverage),
            vec![
                (0, 10, Provenance::Damaged),
                (10, 20, Provenance::Repaired),
                (20, 30, Provenance::Damaged),
            ]
        );
        assert!(coverage.covered(ByteRange::new(0, 30)));
        assert!(!coverage.verified(ByteRange::new(0, 30)));
        assert!(coverage.verified(ByteRange::new(10, 20)));
        assert_eq!(coverage.damaged_ranges().count(), 2);
    }

    // A loss holds no bytes: what is read back of a range is everything
    // else in it, damaged bytes and bytes nothing recorded among them.
    #[test]
    fn a_range_is_cut_where_the_record_says_its_bytes_were_lost() {
        let mut coverage = Coverage::new();
        coverage.write(ByteRange::new(0, 10), Provenance::Fresh);
        coverage.write(ByteRange::new(10, 20), Provenance::Lost);
        coverage.write(ByteRange::new(20, 30), Provenance::Damaged);
        coverage.write(ByteRange::new(30, 40), Provenance::Lost);
        assert_eq!(
            coverage.by_arrival(ByteRange::new(5, 45)),
            vec![
                (ByteRange::new(5, 10), true),
                (ByteRange::new(10, 20), false),
                (ByteRange::new(20, 30), true),
                (ByteRange::new(30, 40), false),
                (ByteRange::new(40, 45), true),
            ]
        );
        assert_eq!(
            coverage.by_arrival(ByteRange::new(12, 18)),
            vec![(ByteRange::new(12, 18), false)]
        );
        assert_eq!(
            coverage.by_arrival(ByteRange::new(0, 10)),
            vec![(ByteRange::new(0, 10), true)]
        );
    }

    // A member posted short of the length its set describes takes that
    // length when it holds damage or the set's blocks verify, and keeps its
    // own when it reached less clean and nothing verified it. One booked
    // longer, or longer by bytes that arrived, takes it once verified.
    #[test]
    fn a_described_member_takes_its_length_when_short_and_damaged_or_verified() {
        let short = |damaged: bool, rebuilt: bool| {
            let mut namespace = Namespace::new();
            let member = namespace.announce("ember.bin", Some(20));
            let provenance = match damaged {
                true => Provenance::Damaged,
                false => Provenance::Fresh,
            };
            namespace.arrive(member, ByteRange::new(0, 20), provenance);
            let changed = namespace.take_described(member, 30, rebuilt);
            (changed, namespace.get(member).unwrap().length)
        };
        assert_eq!(short(false, false), (false, Some(20)));
        assert_eq!(short(true, false), (true, Some(30)));
        assert_eq!(short(false, true), (true, Some(30)));
        let booked = |rebuilt: bool| {
            let mut namespace = Namespace::new();
            let member = namespace.announce("ember.bin", Some(40));
            namespace.arrive(member, ByteRange::new(0, 30), Provenance::Repaired);
            let changed = namespace.take_described(member, 30, rebuilt);
            (changed, namespace.get(member).unwrap().length)
        };
        assert_eq!(booked(false), (false, Some(40)));
        assert_eq!(booked(true), (true, Some(30)));
        let longer = |verified: bool| {
            let mut namespace = Namespace::new();
            let member = namespace.announce("ember.bin", Some(40));
            namespace.arrive(member, ByteRange::new(0, 40), Provenance::Fresh);
            let changed = namespace.take_described(member, 30, verified);
            let record = namespace.get(member).unwrap();
            (
                changed,
                record.length,
                record.coverage.covered(ByteRange::new(30, 40)),
            )
        };
        assert_eq!(longer(false), (false, Some(40), true));
        assert_eq!(longer(true), (true, Some(30), false));
    }

    // Damage arriving over a member whose middle a repair rebuilt: the
    // member takes it only at the damaged ends, and the repair stands.
    #[test]
    fn damage_never_takes_back_a_repair() {
        let mut namespace = Namespace::new();
        let member = namespace.announce("ember.bin", Some(30));
        namespace.arrive(member, ByteRange::new(0, 30), Provenance::Damaged);
        namespace.arrive(member, ByteRange::new(10, 20), Provenance::Repaired);
        let (_, taken) = namespace.arrive(member, ByteRange::new(0, 30), Provenance::Damaged);
        assert_eq!(
            taken,
            landed(&[(0, 10, Provenance::Damaged), (20, 30, Provenance::Damaged)])
        );
        assert_eq!(
            runs(&namespace.get(member).unwrap().coverage),
            vec![
                (0, 10, Provenance::Damaged),
                (10, 20, Provenance::Repaired),
                (20, 30, Provenance::Damaged),
            ]
        );
        let (_, taken) = namespace.arrive(member, ByteRange::new(5, 25), Provenance::Fresh);
        assert_eq!(
            taken,
            landed(&[(5, 10, Provenance::Fresh), (20, 25, Provenance::Fresh)])
        );
    }

    #[test]
    fn a_repair_replaces_damaged_and_verified_bytes_alike() {
        let mut namespace = Namespace::new();
        let member = namespace.announce("ember.bin", Some(30));
        namespace.arrive(member, ByteRange::new(0, 10), Provenance::Fresh);
        namespace.arrive(member, ByteRange::new(10, 20), Provenance::Damaged);
        let (_, taken) = namespace.arrive(member, ByteRange::new(5, 15), Provenance::Repaired);
        assert_eq!(taken, landed(&[(5, 15, Provenance::Repaired)]));
        let (_, taken) = namespace.arrive(member, ByteRange::new(0, 30), Provenance::Repaired);
        assert_eq!(taken, landed(&[(0, 30, Provenance::Repaired)]));
        assert_eq!(
            runs(&namespace.get(member).unwrap().coverage),
            vec![(0, 30, Provenance::Repaired)]
        );
    }

    // A set's repair as it comes back lands over anything but an earlier
    // repair: there the first repair stands.
    #[test]
    fn a_returned_repair_never_rewrites_an_earlier_repair() {
        let mut namespace = Namespace::new();
        let member = namespace.announce("ember.bin", Some(30));
        namespace.arrive(member, ByteRange::new(0, 10), Provenance::Fresh);
        namespace.arrive(member, ByteRange::new(10, 20), Provenance::Damaged);
        let (_, taken) = namespace.arrive_repair(member, ByteRange::new(10, 20));
        assert_eq!(taken, landed(&[(10, 20, Provenance::Repaired)]));
        let (_, taken) = namespace.arrive_repair(member, ByteRange::new(5, 30));
        assert_eq!(
            taken,
            landed(&[
                (5, 10, Provenance::Repaired),
                (20, 30, Provenance::Repaired)
            ])
        );
        assert_eq!(
            runs(&namespace.get(member).unwrap().coverage),
            vec![(0, 5, Provenance::Fresh), (5, 30, Provenance::Repaired)]
        );
        let (_, taken) = namespace.arrive_repair(member, ByteRange::new(0, 30));
        assert_eq!(taken, landed(&[(0, 5, Provenance::Repaired)]));
    }

    // A member and a further posting of it, folded: whichever posting brings
    // clean bytes first, they stand against the other, and each posting's
    // own bytes coming again are taken again.
    fn posted_twice() -> (Namespace, MemberId, MemberId) {
        let mut namespace = Namespace::new();
        let member = namespace.announce("ember.bin", Some(40));
        let copy = namespace.announce("ember.copy", Some(40));
        for posting in [member, copy] {
            namespace.keep_first_bytes(posting, 0, &[7; 40], Provenance::Fresh);
            namespace.arrive(posting, ByteRange::new(30, 40), Provenance::Fresh);
        }
        let before = namespace.fold(copy, member).expect("the fronts agree");
        assert_eq!(runs(&before), vec![(30, 40, Provenance::Fresh)]);
        assert!(
            namespace
                .get(copy)
                .unwrap()
                .coverage
                .runs()
                .next()
                .is_none()
        );
        (namespace, member, copy)
    }

    // A posting folded after bytes of it came while it was a member of its
    // own: they go down again as the member's, and where the member holds
    // them clean already the first copy stands, since the member never took
    // them from the copy.
    #[test]
    fn a_folded_postings_earlier_bytes_meet_the_first_copy() {
        let (mut namespace, member, copy) = posted_twice();
        let (_, taken) = namespace.arrive(copy, ByteRange::new(30, 40), Provenance::Fresh);
        assert!(taken.is_empty(), "{taken:?}");
        let (_, taken) = namespace.arrive(copy, ByteRange::new(0, 10), Provenance::Fresh);
        assert_eq!(taken, landed(&[(0, 10, Provenance::Fresh)]));
        assert_eq!(
            runs(&namespace.get(member).unwrap().coverage),
            vec![(0, 10, Provenance::Fresh), (30, 40, Provenance::Fresh)]
        );
    }

    // A member and `copies` further postings of it, folded while every one
    // of them is open, the member holding all its bytes from its own.
    fn posted_many(copies: u32) -> (Namespace, MemberId, Vec<MemberId>) {
        let mut namespace = Namespace::new();
        let member = namespace.announce("ember.bin", Some(40));
        namespace.keep_first_bytes(member, 0, &[7; 40], Provenance::Fresh);
        namespace.arrive(member, ByteRange::new(0, 40), Provenance::Fresh);
        let copies: Vec<MemberId> = (0..copies)
            .map(|index| {
                let copy = namespace.announce(&format!("ember.copy{index}"), Some(40));
                namespace.keep_first_bytes(copy, 0, &[7; 40], Provenance::Fresh);
                namespace.arrive(copy, ByteRange::new(0, 10), Provenance::Fresh);
                assert!(namespace.fold(copy, member).is_some());
                copy
            })
            .collect();
        (namespace, member, copies)
    }

    // Every further posting keeps a record of its own: the namespace lists
    // the member once and holds a record for each posting.
    #[test]
    fn each_folded_posting_is_a_record_the_namespace_holds() {
        let (namespace, member, copies) = posted_many(50);
        assert_eq!(namespace.len(), 1);
        assert_eq!(namespace.records_len(), 51);
        assert_eq!(namespace.copies_of(member).count(), copies.len());
        assert!(copies.iter().all(|copy| namespace.resident(*copy) > 0));
    }

    // Postings that end one by one, the member's own first: the member
    // closes with the last of them, and neither ending one nor its bytes
    // coming again over what the member holds reads any other posting.
    #[test]
    fn ending_further_postings_one_by_one_reads_none_of_the_others() {
        let (mut namespace, member, copies) = posted_many(1000);
        assert_eq!(namespace.copies_read.load(Ordering::Relaxed), 0);
        assert!(!namespace.end(member));
        let (last, rest) = copies.split_last().unwrap();
        for copy in rest {
            let (_, taken) = namespace.arrive(*copy, ByteRange::new(0, 40), Provenance::Fresh);
            assert!(taken.is_empty(), "{taken:?}");
            assert!(!namespace.end(*copy));
            assert!(!namespace.get(member).unwrap().closed);
        }
        namespace.arrive(*last, ByteRange::new(0, 40), Provenance::Fresh);
        assert!(namespace.end(*last));
        assert!(namespace.get(member).unwrap().closed);
        assert_eq!(namespace.copies_read.load(Ordering::Relaxed), 0);
    }

    // A further posting opened again, by a loss, a retraction, a restore or
    // more of it coming, holds its member open until it ends again.
    #[test]
    fn a_further_posting_opened_again_holds_its_member_open() {
        let reopen: [fn(&mut Namespace, MemberId); 4] = [
            |namespace, copy| {
                namespace.uncover(copy, ByteRange::new(0, 10));
            },
            |namespace, copy| namespace.retract(copy),
            |namespace, copy| {
                let mut record = namespace.get(copy).unwrap().clone();
                record.closed = false;
                namespace.restore(record);
            },
            |namespace, copy| namespace.reopen(copy),
        ];
        for (case, again) in reopen.into_iter().enumerate() {
            let (mut namespace, member, copies) = posted_many(2);
            namespace.end(member);
            namespace.end(copies[0]);
            assert!(namespace.end(copies[1]), "case {case}");
            again(&mut namespace, copies[0]);
            namespace.get_mut(member).unwrap().closed = false;
            assert!(!namespace.end(copies[1]), "case {case}");
            assert!(namespace.end(copies[0]), "case {case}");
        }
    }

    // A further posting whose bytes were not read back after a restart
    // takes from the member only what the member took of it: bytes another
    // posting brought first stay the member's, and they still stand against
    // the copy when it comes again, as they did before the restart.
    #[test]
    fn an_uncovered_copy_loses_only_what_the_member_took_of_it() {
        let (mut namespace, member, copy) = posted_twice();
        namespace.arrive(member, ByteRange::new(0, 20), Provenance::Fresh);
        namespace.arrive(copy, ByteRange::new(10, 30), Provenance::Fresh);
        let (resolved, lost) = namespace.uncover(copy, ByteRange::new(0, 30));
        assert_eq!(resolved, member);
        assert_eq!(lost, vec![ByteRange::new(20, 30)]);
        assert_eq!(
            runs(&namespace.get(member).unwrap().coverage),
            vec![(0, 20, Provenance::Fresh), (30, 40, Provenance::Fresh)]
        );
        assert!(
            namespace
                .get(copy)
                .unwrap()
                .coverage
                .runs()
                .next()
                .is_none()
        );
        let (_, taken) = namespace.arrive(copy, ByteRange::new(0, 30), Provenance::Fresh);
        assert_eq!(taken, landed(&[(20, 30, Provenance::Fresh)]));
        let (_, taken) = namespace.arrive(member, ByteRange::new(0, 20), Provenance::Fresh);
        assert_eq!(
            taken,
            landed(&[(0, 20, Provenance::Fresh)]),
            "its own bytes again"
        );
        let (_, lost) = namespace.uncover(member, ByteRange::new(0, 40));
        assert_eq!(lost, vec![ByteRange::new(0, 40)]);
        assert!(
            namespace
                .get(member)
                .unwrap()
                .coverage
                .runs()
                .next()
                .is_none()
        );
    }

    // Bytes a member took, delivered again by the posting that brought each
    // part, are all taken again, where the member's own posting delivering
    // all of them would meet the copy's bytes as a first copy.
    #[test]
    fn a_member_delivered_again_by_who_brought_it_takes_all_of_it() {
        let (mut namespace, member, copy) = posted_twice();
        namespace.arrive(copy, ByteRange::new(0, 20), Provenance::Fresh);
        namespace.arrive(member, ByteRange::new(20, 30), Provenance::Fresh);
        let (_, taken) = namespace.taking(member, ByteRange::new(0, 40), Provenance::Fresh);
        assert_eq!(taken, landed(&[(20, 40, Provenance::Fresh)]));
        let brought = namespace.brought(member, ByteRange::new(0, 40));
        assert_eq!(
            brought,
            vec![
                (ByteRange::new(0, 20), copy),
                (ByteRange::new(20, 40), member)
            ]
        );
        for (part, posting) in brought {
            let (_, taken) = namespace.taking(posting, part, Provenance::Fresh);
            assert_eq!(taken, vec![(part, Provenance::Fresh)], "{posting:?}");
        }
        assert_eq!(
            namespace.brought(copy, ByteRange::new(0, 40)),
            vec![(ByteRange::new(0, 40), copy)]
        );
    }

    #[test]
    fn the_first_clean_copy_stands_until_a_repair_or_damage_displaces_it() {
        let (mut namespace, member, copy) = posted_twice();
        namespace.arrive(member, ByteRange::new(0, 20), Provenance::Fresh);
        let (_, taken) = namespace.arrive(copy, ByteRange::new(10, 30), Provenance::Fresh);
        assert_eq!(taken, landed(&[(20, 30, Provenance::Fresh)]));
        let (_, taken) = namespace.arrive(copy, ByteRange::new(0, 10), Provenance::Fresh);
        assert!(taken.is_empty(), "{taken:?}");
        let (_, taken) = namespace.arrive(member, ByteRange::new(20, 30), Provenance::Fresh);
        assert!(taken.is_empty(), "the copy brought them first: {taken:?}");
        let (_, taken) = namespace.arrive(copy, ByteRange::new(20, 30), Provenance::Fresh);
        assert_eq!(
            taken,
            landed(&[(20, 30, Provenance::Fresh)]),
            "its own bytes again"
        );
        let (_, taken) = namespace.arrive(copy, ByteRange::new(0, 10), Provenance::Damaged);
        assert!(taken.is_empty(), "{taken:?}");
    }

    // A first copy that was wrong, then a recovery set's repair of it: the
    // repair takes the range, and a further posting's clean copy after it
    // takes nothing.
    #[test]
    fn a_recovery_proof_displaces_the_first_copy() {
        let (mut namespace, member, copy) = posted_twice();
        namespace.arrive(member, ByteRange::new(0, 30), Provenance::Fresh);
        let (_, taken) = namespace.arrive(member, ByteRange::new(5, 15), Provenance::Repaired);
        assert_eq!(taken, landed(&[(5, 15, Provenance::Repaired)]));
        let (_, taken) = namespace.arrive(copy, ByteRange::new(0, 30), Provenance::Fresh);
        assert!(taken.is_empty(), "{taken:?}");
        assert_eq!(
            runs(&namespace.get(member).unwrap().coverage),
            vec![
                (0, 5, Provenance::Fresh),
                (5, 15, Provenance::Repaired),
                (15, 40, Provenance::Fresh),
            ]
        );
    }

    // A first copy a checksum refuted is still the first copy: a further
    // posting's clean copy of those bytes is not written over it, and only
    // a repair displaces it.
    #[test]
    fn a_further_copy_does_not_displace_a_refuted_first_copy() {
        let mut namespace = Namespace::new();
        let member = namespace.announce("ember.bin", Some(100));
        let copy = namespace.announce("ember.copy", Some(100));
        for posting in [member, copy] {
            namespace.keep_first_bytes(posting, 0, &[7; 10], Provenance::Fresh);
            namespace.arrive(posting, ByteRange::new(0, 10), Provenance::Fresh);
        }
        assert!(namespace.fold(copy, member).is_some());
        namespace.arrive(member, ByteRange::new(10, 100), Provenance::Fresh);
        namespace.arrive(member, ByteRange::new(10, 90), Provenance::Refuted);
        let (_, taken) = namespace.arrive(copy, ByteRange::new(10, 90), Provenance::Fresh);
        assert!(
            taken.is_empty(),
            "the further copy was written over the refuted first copy: {taken:?}"
        );
        assert_eq!(
            runs(&namespace.get(member).unwrap().coverage),
            vec![
                (0, 10, Provenance::Fresh),
                (10, 90, Provenance::Refuted),
                (90, 100, Provenance::Fresh),
            ]
        );
        let (_, taken) = namespace.arrive(member, ByteRange::new(10, 90), Provenance::Repaired);
        assert_eq!(taken, landed(&[(10, 90, Provenance::Repaired)]));
        assert_eq!(
            runs(&namespace.get(member).unwrap().coverage),
            vec![
                (0, 10, Provenance::Fresh),
                (10, 90, Provenance::Repaired),
                (90, 100, Provenance::Fresh),
            ]
        );
    }

    // Bytes a checksum refuted: the same posting's bytes arriving again
    // land under the verdict, as do bytes it judged that come after it, and
    // only a repair displaces it.
    #[test]
    fn a_fresh_copy_of_its_own_posting_does_not_lift_a_checksum_verdict() {
        let mut namespace = Namespace::new();
        let member = namespace.announce("ember.bin", Some(100));
        namespace.arrive(member, ByteRange::new(0, 60), Provenance::Fresh);
        namespace.arrive(member, ByteRange::new(10, 90), Provenance::Refuted);
        let (_, taken) = namespace.arrive(member, ByteRange::new(60, 100), Provenance::Fresh);
        assert_eq!(
            taken,
            landed(&[(60, 90, Provenance::Refuted), (90, 100, Provenance::Fresh)]),
            "bytes the verdict was said of before they came"
        );
        let (_, taken) = namespace.arrive(member, ByteRange::new(0, 100), Provenance::Fresh);
        assert_eq!(
            taken,
            landed(&[
                (0, 10, Provenance::Fresh),
                (10, 90, Provenance::Refuted),
                (90, 100, Provenance::Fresh),
            ])
        );
        assert_eq!(
            runs(&namespace.get(member).unwrap().coverage),
            vec![
                (0, 10, Provenance::Fresh),
                (10, 90, Provenance::Refuted),
                (90, 100, Provenance::Fresh),
            ]
        );
        assert!(
            namespace
                .get(member)
                .unwrap()
                .coverage
                .damaged(ByteRange::new(10, 90))
        );
        let (_, taken) = namespace.arrive(member, ByteRange::new(10, 90), Provenance::Repaired);
        assert_eq!(taken, landed(&[(10, 90, Provenance::Repaired)]));
        assert_eq!(
            runs(&namespace.get(member).unwrap().coverage),
            vec![
                (0, 10, Provenance::Fresh),
                (10, 90, Provenance::Repaired),
                (90, 100, Provenance::Fresh),
            ]
        );
    }

    // A lookup meets only the runs that can touch its range, however many
    // runs come before it: the one it starts inside, and those starting
    // before it ends. A member fetched out of order has thousands of runs,
    // and a restore looks each of them up.
    #[test]
    fn a_lookup_meets_only_the_runs_near_its_range() {
        let mut coverage = Coverage::new();
        for run in 0..10_000u64 {
            coverage.write(ByteRange::new(run * 10, run * 10 + 5), Provenance::Fresh);
        }
        let met = |range: ByteRange| {
            coverage
                .overlapping(range)
                .map(|run| (run.range.start, run.range.end))
                .collect::<Vec<_>>()
        };
        assert_eq!(met(ByteRange::new(50_002, 50_004)), vec![(50_000, 50_005)]);
        assert_eq!(met(ByteRange::new(50_007, 50_009)), Vec::new());
        assert_eq!(
            met(ByteRange::new(50_003, 50_012)),
            vec![(50_000, 50_005), (50_010, 50_015)]
        );
        assert_eq!(met(ByteRange::new(50_005, 50_010)), Vec::new());
        assert!(coverage.covered(ByteRange::new(99_990, 99_995)));
        assert!(!coverage.covered(ByteRange::new(99_990, 99_996)));
        assert_eq!(coverage.overlapping(ByteRange::new(4, 11)).count(), 2);
        coverage.erase(ByteRange::new(99_992, 99_993));
        assert_eq!(coverage.runs().count(), 10_001);
        assert!(!coverage.covered(ByteRange::new(99_990, 99_995)));
    }

    // Thousands of disjoint runs with gaps between them, then overwrites
    // and erases scattered over them, against a map of every byte: each
    // probe reads only the runs it spans, and answers as the byte map does,
    // whether it starts before the first run, in a gap, in a run, on a
    // boundary, or past the last run.
    #[test]
    fn coverage_probes_agree_with_a_byte_map_over_thousands_of_runs() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |bound: u64| {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % bound
        };
        let kinds = [
            Provenance::Fresh,
            Provenance::Repaired,
            Provenance::Damaged,
            Provenance::Refuted,
            Provenance::Lost,
        ];
        let mut coverage = Coverage::new();
        let mut bytes: Vec<Option<Provenance>> = Vec::new();
        let put = |coverage: &mut Coverage,
                   bytes: &mut Vec<Option<Provenance>>,
                   range: ByteRange,
                   provenance: Option<Provenance>| {
            if bytes.len() < range.end as usize {
                bytes.resize(range.end as usize, None);
            }
            bytes[range.start as usize..range.end as usize].fill(provenance);
            match provenance {
                Some(provenance) => coverage.write(range, provenance),
                None => coverage.erase(range),
            }
        };
        let mut at = 3;
        for _ in 0..4000 {
            at += next(4);
            let range = ByteRange::at(at, 1 + next(8));
            let provenance = kinds[next(kinds.len() as u64) as usize];
            put(&mut coverage, &mut bytes, range, Some(provenance));
            at = range.end;
        }
        let end = at;
        for _ in 0..400 {
            let range = ByteRange::at(next(end), 1 + next(24));
            let provenance = match next(3) {
                0 => None,
                _ => Some(kinds[next(kinds.len() as u64) as usize]),
            };
            put(&mut coverage, &mut bytes, range, provenance);
        }
        assert!(
            coverage.runs().count() > 2000,
            "{}",
            coverage.runs().count()
        );
        let mut previous: Option<Run> = None;
        for run in coverage.runs() {
            assert!(!run.range.is_empty());
            if let Some(before) = previous {
                assert!(before.range.end <= run.range.start);
                assert!(before.range.end < run.range.start || before.provenance != run.provenance);
            }
            previous = Some(*run);
        }
        let byte = |offset: u64| bytes.get(offset as usize).copied().flatten();
        let mut starts: Vec<u64> = (0..end + 40).step_by(7).collect();
        for run in coverage.runs() {
            for edge in [run.range.start, run.range.end] {
                starts.extend([edge.saturating_sub(1), edge, edge + 1]);
            }
        }
        starts.extend([0, 1, 2, 3, end, end + 1, end + 100]);
        let mut probes = 0;
        for start in starts {
            for len in [0, 1, 2, 5, 16, 33, 120] {
                let range = ByteRange::at(start, len);
                let all = (range.start..range.end).map(byte);
                let covered = all.clone().all(|byte| byte.is_some());
                let verified = all
                    .clone()
                    .all(|byte| byte.is_some_and(Provenance::is_verified));
                let damaged = all
                    .clone()
                    .any(|byte| byte.is_some_and(Provenance::is_damaged));
                assert_eq!(coverage.covered(range), covered, "covered {range:?}");
                assert_eq!(coverage.verified(range), verified, "verified {range:?}");
                assert_eq!(coverage.damaged(range), damaged, "damaged {range:?}");
                let reached: Vec<Run> = coverage.overlapping(range).copied().collect();
                let naive: Vec<Run> = coverage
                    .runs()
                    .filter(|run| run.range.intersect(range).is_some())
                    .copied()
                    .collect();
                assert_eq!(reached, naive, "overlapping {range:?}");
                probes += 1;
            }
        }
        assert!(probes > 10_000, "{probes}");
    }

    #[test]
    fn a_gap_is_not_covered_and_erase_opens_one() {
        let mut coverage = Coverage::new();
        coverage.write(ByteRange::new(0, 10), Provenance::Fresh);
        coverage.write(ByteRange::new(15, 20), Provenance::Fresh);
        assert!(!coverage.covered(ByteRange::new(5, 16)));
        coverage.erase(ByteRange::new(2, 4));
        assert_eq!(
            runs(&coverage),
            vec![
                (0, 2, Provenance::Fresh),
                (4, 10, Provenance::Fresh),
                (15, 20, Provenance::Fresh)
            ]
        );
    }

    #[test]
    fn a_rename_changes_the_wanted_name_and_leaves_the_output_name_to_the_tree() {
        let mut namespace = Namespace::new();
        let member = namespace.announce("3f9a.bin", Some(10));
        assert_eq!(namespace.get(member).unwrap().output_name, "3f9a.bin");
        assert!(namespace.rename(member, "other.srt").is_some());
        let record = namespace.get(member).unwrap();
        assert_eq!(
            (record.name.as_str(), record.output_name.as_str()),
            ("other.srt", "3f9a.bin")
        );
    }

    #[test]
    fn a_member_is_charged_its_record_and_the_front_kept_for_it() {
        let mut namespace = Namespace::new();
        let member = namespace.announce("ember.bin", Some(2 * FIRST_BYTES as u64));
        let run = std::mem::size_of::<(u64, Run)>() as u64;
        let record = std::mem::size_of::<Member>() as u64 + 2 * "ember.bin".len() as u64;
        assert_eq!(namespace.resident(member), record);
        let bytes = vec![7u8; 2 * FIRST_BYTES];
        namespace
            .get_mut(member)
            .unwrap()
            .coverage
            .write(ByteRange::new(0, bytes.len() as u64), Provenance::Fresh);
        namespace.keep_first_bytes(member, 0, &bytes, Provenance::Fresh);
        // One run is part of its record; a second makes both stand apart.
        let front = std::mem::size_of::<Front>() as u64 + FIRST_BYTES as u64;
        assert_eq!(namespace.resident(member), record + front);
        namespace
            .get_mut(member)
            .unwrap()
            .coverage
            .write(ByteRange::new(0, 1), Provenance::Repaired);
        assert_eq!(namespace.resident(member), record + 2 * run + front);
        namespace.retract(member);
        assert_eq!(namespace.resident(member), record);
        namespace.remove(member);
        assert_eq!(namespace.resident(member), 0);
    }

    // A lost first article arrives as damage, zero filled: it is no front,
    // and what arrived clean past it waits for the repair that fills it.
    #[test]
    fn damage_at_the_front_identifies_nothing_until_a_repair_fills_it() {
        let mut namespace = Namespace::new();
        let member = namespace.announce("ember.bin", Some(600));
        namespace.keep_first_bytes(member, 0, &[0; 200], Provenance::Damaged);
        namespace.keep_first_bytes(member, 200, &[7; 400], Provenance::Fresh);
        assert_eq!(namespace.first_bytes(member), &[]);
        namespace.keep_first_bytes(member, 0, &[9; 200], Provenance::Repaired);
        assert_eq!(namespace.first_bytes(member).len(), 600);
        assert_eq!(namespace.first_bytes(member)[199..201], [9, 7]);
    }

    #[test]
    fn a_member_is_complete_when_its_known_length_is_covered() {
        let mut namespace = Namespace::new();
        let member = namespace.announce("a.bin", Some(4));
        namespace
            .get_mut(member)
            .unwrap()
            .coverage
            .write(ByteRange::new(0, 4), Provenance::Fresh);
        assert!(namespace.get(member).unwrap().is_complete());
        let restored = namespace.remove(member).unwrap();
        namespace.restore(restored);
        assert_eq!(namespace.announce("b.bin", None), MemberId(1));
    }

    // A member whose first article is lost keeps the clean run past the
    // hole: inside the first FIRST_BYTES from the start, from its lowest
    // clean byte past them. A lower clean byte moves the window down, and a
    // front that comes moves it back to the start; damage moves nothing.
    #[test]
    fn the_window_past_a_lost_front_follows_the_lowest_clean_byte() {
        let first = FIRST_BYTES as u64;
        let mut namespace = Namespace::new();
        let member = namespace.announce("k3x9q0.bin", Some(4 * first));
        namespace.keep_first_bytes(member, 0, &[0; 64], Provenance::Damaged);
        namespace.keep_first_bytes(member, 64, &[1; 64], Provenance::Fresh);
        let clean = namespace.clean(member);
        assert_eq!((clean.at, clean.bytes), (64, &[1; 64][..]));
        assert!(clean.front().is_empty());

        // Past the first FIRST_BYTES, the window starts at the clean byte.
        let mut namespace = Namespace::new();
        let member = namespace.announce("k3x9q0.bin", Some(4 * first));
        namespace.keep_first_bytes(member, 0, &[0; 64], Provenance::Damaged);
        namespace.keep_first_bytes(member, 3 * first, &[3; 32], Provenance::Fresh);
        assert_eq!(namespace.clean(member).at, 3 * first);
        // A clean byte lower down moves it there, and damage does not.
        namespace.keep_first_bytes(member, 2 * first, &[2; 32], Provenance::Fresh);
        namespace.keep_first_bytes(member, first + 7, &[9; 32], Provenance::Damaged);
        let clean = namespace.clean(member);
        assert_eq!((clean.at, clean.bytes), (2 * first, &[2; 32][..]));
        // The front that comes takes the window back to the start.
        namespace.keep_first_bytes(member, 0, &[5; 64], Provenance::Repaired);
        let clean = namespace.clean(member);
        assert_eq!((clean.at, clean.front()), (0, &[5; 64][..]));
    }
}
