// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The bytes a store object reads itself: the signature header, the end
// header and whatever the header parse asks for, the bytes after the
// container, and the file a password is proved against. Each wanted range
// keeps its bytes and how they arrived; everything else passes through.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use weaver_graph::{ByteRange, Coverage, Provenance, Spans};

// Bytes that arrived side by side, whatever order they came in. Room is left
// before them once bytes come in front, as a `Vec` leaves it after.
#[derive(Clone, Debug)]
struct Stretch {
    bytes: Vec<u8>,
    // Where in `bytes` the stretch starts.
    front: usize,
}

impl PartialEq for Stretch {
    fn eq(&self, other: &Self) -> bool {
        self.bytes() == other.bytes()
    }
}

impl Eq for Stretch {}

impl Stretch {
    fn of(bytes: &[u8]) -> Self {
        Self {
            bytes: bytes.to_vec(),
            front: 0,
        }
    }

    fn bytes(&self) -> &[u8] {
        self.bytes.get(self.front..).unwrap_or(&[])
    }

    fn len(&self) -> usize {
        self.bytes().len()
    }

    fn append(&mut self, bytes: &[u8]) {
        self.bytes.extend_from_slice(bytes);
    }

    // Room for as much again is made each time none is left, so bytes that
    // come last first are moved as rarely as an append moves them.
    fn prepend(&mut self, bytes: &[u8]) {
        match self.front.checked_sub(bytes.len()) {
            Some(front) => self.front = front,
            None => {
                let len = bytes.len() + self.len();
                let mut grown = Vec::with_capacity(2 * len);
                grown.resize(len + bytes.len(), 0);
                grown.extend_from_slice(self.bytes());
                *self = Self {
                    bytes: grown,
                    front: len,
                };
            }
        }
        if let Some(into) = self.bytes.get_mut(self.front..self.front + bytes.len()) {
            into.copy_from_slice(bytes);
        }
    }

    // The two joined, the shorter one moved.
    fn join(mut self, mut after: Self) -> Self {
        if self.len() < after.len() {
            after.prepend(self.bytes());
            return after;
        }
        self.append(after.bytes());
        self
    }
}

// The bytes of a range that arrived, each stretch by its start, no two
// touching: only what came is held, wherever in the range it landed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Stretches {
    by_start: Spans<Stretch>,
}

impl Stretches {
    // Every stretch, by its start, in order.
    fn iter(&self) -> impl Iterator<Item = (u64, &[u8])> {
        self.by_start
            .iter()
            .map(|(start, stretch)| (start, stretch.bytes()))
    }

    // The bytes in hand inside a range, each run of them by its start.
    pub(crate) fn within(&self, range: ByteRange) -> impl Iterator<Item = (u64, &[u8])> {
        self.meeting(range).filter_map(move |(start, stretch)| {
            let part = ByteRange::at(start, stretch.len() as u64).intersect(range)?;
            let bytes = stretch
                .bytes()
                .get((part.start - start) as usize..(part.end - start) as usize)?;
            Some((part.start, bytes))
        })
    }

    // How many bytes are held, and how many allocated.
    #[cfg(test)]
    pub(crate) fn held(&self) -> (usize, usize) {
        self.by_start
            .values()
            .fold((0, 0), |(held, allocated), stretch| {
                (held + stretch.len(), allocated + stretch.bytes.capacity())
            })
    }

    // The bytes of a range that arrived side by side; `None` when some of it
    // is not in hand.
    pub(crate) fn slice(&self, range: ByteRange) -> Option<&[u8]> {
        let (start, stretch) = self.by_start.last_to(range.start)?;
        let at = usize::try_from(range.start - start).ok()?;
        stretch
            .bytes()
            .get(at..at.checked_add(usize::try_from(range.len()).ok()?)?)
    }

    // The stretches that overlap or touch a range, in order.
    fn meeting(&self, range: ByteRange) -> impl Iterator<Item = (u64, &Stretch)> {
        let first = self
            .by_start
            .last_to(range.start)
            .map_or(range.start, |(start, _)| start);
        self.by_start
            .range(first..=range.end)
            .filter(move |(start, stretch)| start + stretch.len() as u64 >= range.start)
    }

    // Put bytes that came in their place, over any in hand there, joined to
    // whatever they touch. Bytes that touch nothing stand apart: nothing is
    // held for what lies between.
    pub(crate) fn put(&mut self, at: u64, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        let range = ByteRange::at(at, bytes.len() as u64);
        // Bytes that carry the stretch before them on, and reach no other.
        let next = self.by_start.range(at + 1..).next().map(|(at, _)| at);
        if next.is_none_or(|next| next > range.end)
            && let Some((start, stretch)) = self.by_start.last_to_mut(at)
            && start + stretch.len() as u64 == at
        {
            stretch.append(bytes);
            return;
        }
        let meeting: Vec<u64> = self.meeting(range).map(|(start, _)| start).collect();
        let mut meeting = meeting.into_iter();
        let first = meeting
            .next()
            .and_then(|start| Some((start, self.by_start.remove(start)?)));
        let Some((mut start, mut stretch)) = first else {
            self.by_start.insert(at, Stretch::of(bytes));
            return;
        };
        let mut left = bytes;
        if at < start {
            let (before, rest) = left.split_at(((start - at) as usize).min(left.len()));
            stretch.prepend(before);
            start = at;
            left = rest;
        }
        // Where in the stretch what is left goes: over what it holds, then
        // after it.
        let into = (range.end - start) as usize - left.len();
        let over = left.len().min(stretch.len() - into);
        let (over, after) = left.split_at(over);
        let from = stretch.front + into;
        stretch.bytes[from..from + over.len()].copy_from_slice(over);
        stretch.append(after);
        for next in meeting {
            let Some(mut beyond) = self.by_start.remove(next) else {
                continue;
            };
            let end = start + stretch.len() as u64;
            beyond.front += ((end - next) as usize).min(beyond.len());
            stretch = stretch.join(beyond);
        }
        self.by_start.insert(start, stretch);
    }

    // The bytes in hand from `at` on, side by side, and none of what lies
    // before them any more: a reader that reached `at` has no more use for it.
    // `None` when the byte at `at` is not in hand.
    pub(crate) fn take_from(&mut self, at: u64) -> Option<Vec<u8>> {
        loop {
            let first = self.by_start.range(..=at).next().map(|(start, _)| start);
            let Some((start, stretch)) =
                first.and_then(|start| Some((start, self.by_start.remove(start)?)))
            else {
                break;
            };
            let reached = usize::try_from(at - start)
                .ok()
                .and_then(|from| stretch.bytes().get(from..))
                .filter(|bytes| !bytes.is_empty());
            if let Some(bytes) = reached {
                return Some(bytes.to_vec());
            }
        }
        None
    }

    // Everything other stretches, apart from these, hold.
    fn take_in(&mut self, other: Self) {
        for (start, stretch) in other.by_start {
            let before = self
                .by_start
                .range(..start)
                .next_back()
                .filter(|(at, before)| at + before.len() as u64 == start)
                .map(|(at, _)| at);
            let mut joined = (start, stretch);
            if let Some(at) = before
                && let Some(before) = self.by_start.remove(at)
            {
                joined = (at, before.join(joined.1));
            }
            self.by_start.insert(joined.0, joined.1);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Piece {
    range: ByteRange,
    // The range's bytes that arrived: no more than reached it, however long
    // it is declared to be.
    stretches: Stretches,
    coverage: Coverage,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(from = "Stored")]
pub(crate) struct Kept {
    // Disjoint, keyed by start.
    pieces: BTreeMap<u64, Piece>,
    // Bumped whenever a range is wanted, so a delivery absorbed before its
    // range was wanted is absorbed again.
    generation: u64,
    // Every part wanted since the last absorb, and whatever lies between
    // them: what of a delivery already absorbed is worth absorbing again.
    fresh: Option<ByteRange>,
    // Restored from pieces no `Kept` writes.
    torn: bool,
}

// What is kept, and not what a delivery in hand has still to be held to.
impl PartialEq for Kept {
    fn eq(&self, other: &Self) -> bool {
        self.pieces == other.pieces
            && self.generation == other.generation
            && self.torn == other.torn
    }
}

impl Eq for Kept {}

// A piece as facts carry it: its range, its bytes from the range's start,
// and how they arrived. One whose bytes have a hole is written as several
// touching pieces, each from where bytes start again, and read back as one.
#[derive(Serialize)]
struct Written<'a> {
    range: ByteRange,
    #[serde(serialize_with = "serialize_bytes")]
    bytes: &'a [u8],
    coverage: Coverage,
}

#[derive(Deserialize)]
struct Read {
    range: ByteRange,
    bytes: Vec<u8>,
    coverage: Coverage,
}

#[derive(Deserialize)]
struct Stored {
    pieces: BTreeMap<u64, Read>,
    generation: u64,
}

impl Serialize for Kept {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Kept<'a> {
            pieces: BTreeMap<u64, Written<'a>>,
            generation: u64,
        }
        Kept {
            pieces: self.pieces.values().flat_map(Piece::written).collect(),
            generation: self.generation,
        }
        .serialize(serializer)
    }
}

impl From<Stored> for Kept {
    fn from(stored: Stored) -> Self {
        let mut kept = Self {
            pieces: BTreeMap::new(),
            generation: stored.generation,
            fresh: None,
            torn: false,
        };
        let mut last: Option<Piece> = None;
        for (start, read) in stored.pieces {
            let end = last.as_ref().map_or(0, |last| last.range.end);
            let held = ByteRange::new(
                read.range.start,
                read.range.start.saturating_add(read.bytes.len() as u64),
            );
            kept.torn |= start != read.range.start
                || start < end
                || !read.range.covers(held)
                || !read.coverage.runs().all(|run| held.covers(run.range));
            if kept.torn {
                break;
            }
            let mut piece = Piece::of(read);
            last = match last.take() {
                Some(mut last) if last.range.end == start => {
                    last.range.end = piece.range.end;
                    last.take_in(&mut piece);
                    Some(last)
                }
                Some(last) => {
                    kept.pieces.insert(last.range.start, last);
                    Some(piece)
                }
                None => Some(piece),
            };
        }
        if let Some(last) = last {
            kept.pieces.insert(last.range.start, last);
        }
        kept
    }
}

// MessagePack reads both its byte strings and the earlier integer arrays
// into Vec<u8>, so the reader and the owning facts' versions stay as they are.
fn serialize_bytes<S: serde::Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_bytes(bytes)
}

// How many times this thread collected every run in hand, for a test.
#[cfg(test)]
pub(crate) mod collected {
    use std::cell::Cell;

    thread_local! {
        static COLLECTED: Cell<usize> = const { Cell::new(0) };
    }

    pub(crate) fn bump() {
        COLLECTED.with(|count| count.set(count.get() + 1));
    }

    pub(crate) fn count() -> usize {
        COLLECTED.with(Cell::get)
    }
}

// How many kept bytes this thread held deliveries against, for a test.
#[cfg(test)]
pub(crate) mod compared {
    use std::cell::Cell;

    thread_local! {
        static COMPARED: Cell<u64> = const { Cell::new(0) };
    }

    pub(crate) fn add(bytes: u64) {
        COMPARED.with(|count| count.set(count.get() + bytes));
    }

    pub(crate) fn count() -> u64 {
        COMPARED.with(Cell::get)
    }
}

impl Piece {
    fn new(range: ByteRange) -> Self {
        Self {
            range,
            stretches: Stretches::default(),
            coverage: Coverage::new(),
        }
    }

    // A piece read back: of its bytes, those that arrived.
    fn of(read: Read) -> Self {
        let mut piece = Self::new(read.range);
        for run in read.coverage.runs() {
            let at = (run.range.start - read.range.start) as usize;
            if let Some(bytes) = read.bytes.get(at..at + run.range.len() as usize) {
                piece.stretches.put(run.range.start, bytes);
            }
        }
        piece.coverage = read.coverage;
        piece
    }

    fn written(&self) -> Vec<(u64, Written<'_>)> {
        let first = self.range.start;
        let mut starts: Vec<u64> = vec![first];
        starts.extend(
            self.stretches
                .iter()
                .map(|(start, _)| start)
                .filter(|start| *start > first),
        );
        let ends = starts.iter().skip(1).copied().chain([self.range.end]);
        starts
            .iter()
            .zip(ends)
            .map(|(&start, end)| {
                let range = ByteRange::new(start, end);
                let mut coverage = Coverage::new();
                for run in self.coverage.overlapping(range) {
                    if let Some(part) = run.range.intersect(range) {
                        coverage.write(part, run.provenance);
                    }
                }
                let bytes = self
                    .stretches
                    .by_start
                    .get(start)
                    .map_or(&[][..], Stretch::bytes);
                let written = Written {
                    range,
                    bytes,
                    coverage,
                };
                (start, written)
            })
            .collect()
    }

    // The first offset at which bytes in hand differ from ones that came.
    fn differs(&self, at: u64, came: &[u8]) -> Option<u64> {
        let range = ByteRange::at(at, came.len() as u64);
        self.stretches.within(range).find_map(|(start, held)| {
            let came = came.get((start - at) as usize..)?;
            held.iter()
                .zip(came)
                .position(|(held, came)| held != came)
                .map(|offset| start + offset as u64)
        })
    }

    // This piece as far as `range`, which lies inside it, reaches.
    fn part(&self, range: ByteRange) -> Self {
        let mut part = Self::new(range);
        for (start, bytes) in self.stretches.within(range) {
            part.stretches.put(start, bytes);
        }
        for run in self.coverage.overlapping(range) {
            if let Some(held) = run.range.intersect(range) {
                part.coverage.write(held, run.provenance);
            }
        }
        part
    }

    // Everything another piece, apart from this one, holds.
    fn take_in(&mut self, other: &mut Piece) {
        self.stretches.take_in(std::mem::take(&mut other.stretches));
        for run in other.coverage.runs() {
            self.coverage.write(run.range, run.provenance);
        }
    }
}

// The first offset of `range` its coverage does not hold as `provenance`:
// a byte it never had, or one it had with another.
fn first_untrusted(coverage: &Coverage, range: ByteRange, provenance: Provenance) -> Option<u64> {
    let mut at = range.start;
    for run in coverage.overlapping(range) {
        let start = run.range.start.max(range.start);
        if start > at {
            return Some(at);
        }
        if run.provenance != provenance {
            return Some(start);
        }
        at = at.max(run.range.end);
        if at >= range.end {
            return None;
        }
    }
    (at < range.end).then_some(at)
}

impl Kept {
    // Whether restored pieces are ones it could have kept: each under its
    // own start, disjoint, no longer than its range, covered only inside
    // the bytes it holds.
    pub(crate) fn sound(&self) -> bool {
        let mut end = 0;
        !self.torn
            && self.pieces.iter().all(|(start, piece)| {
                let fits = *start == piece.range.start
                    && piece.range.start >= end
                    && piece.coverage.runs().all(|run| {
                        piece.range.covers(run.range) && piece.stretches.slice(run.range).is_some()
                    });
                end = piece.range.end;
                fits
            })
    }

    // How many bytes are kept.
    pub(crate) fn len(&self) -> u64 {
        self.pieces.values().map(|piece| piece.range.len()).sum()
    }

    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    // How many bytes the pieces hold, and how many they have allocated.
    #[cfg(test)]
    pub(crate) fn held(&self) -> (usize, usize) {
        self.pieces
            .values()
            .map(|piece| piece.stretches.held())
            .fold((0, 0), |all, piece| (all.0 + piece.0, all.1 + piece.1))
    }

    // How many pieces hold their bytes or how they arrived in a map.
    #[cfg(test)]
    pub(crate) fn mapped(&self) -> usize {
        self.pieces
            .values()
            .filter(|piece| piece.stretches.by_start.mapped() || piece.coverage.mapped())
            .count()
    }

    pub(crate) fn want(&mut self, range: ByteRange) {
        if range.is_empty() {
            return;
        }
        // Pieces are disjoint and keyed by start, so their ends rise with
        // their starts: those touching the range are the last ones starting
        // at or before its end, back to the first that ends before it.
        let mut touching: Vec<u64> = self
            .pieces
            .range(..=range.end)
            .rev()
            .take_while(|(_, piece)| piece.range.end >= range.start)
            .map(|(start, _)| *start)
            .collect();
        touching.reverse();
        if let [start] = touching.as_slice()
            && let Some(piece) = self.pieces.get_mut(start)
            && piece.range.start <= range.start
        {
            let end = piece.range.end;
            if range.end <= end {
                return;
            }
            // One piece that only reaches further keeps what it holds.
            piece.range.end = range.end;
            self.wanted(ByteRange::new(end, range.end));
            return;
        }
        let mut merged = range;
        for start in &touching {
            let piece = &self.pieces[start];
            merged = ByteRange::new(
                merged.start.min(piece.range.start),
                merged.end.max(piece.range.end),
            );
        }
        let mut grown = Piece::new(merged);
        for start in touching {
            if let Some(mut piece) = self.pieces.remove(&start) {
                grown.take_in(&mut piece);
            }
        }
        self.pieces.insert(merged.start, grown);
        self.wanted(range);
    }

    fn wanted(&mut self, range: ByteRange) {
        self.fresh = Some(self.fresh.map_or(range, |fresh| {
            ByteRange::new(fresh.start.min(range.start), fresh.end.max(range.end))
        }));
        self.generation += 1;
    }

    // What was wanted since the last absorb, as far as it lies in `range`.
    pub(crate) fn wanted_in(&self, range: ByteRange) -> Option<ByteRange> {
        self.fresh?.intersect(range)
    }

    // The wanted ranges inside `range`, clipped to it, in order.
    pub(crate) fn ranges_in(&self, range: ByteRange) -> Vec<ByteRange> {
        self.overlapping(range)
            .filter_map(|piece| piece.range.intersect(range))
            .collect()
    }

    pub(crate) fn forget(&mut self, range: ByteRange) {
        let gone: Vec<u64> = self
            .overlapping(range)
            .filter(|piece| range.covers(piece.range))
            .map(|piece| piece.range.start)
            .collect();
        for start in gone {
            self.pieces.remove(&start);
        }
    }

    // Keep nothing in `gone`, in order of start, and no longer want it: each
    // piece that meets any of it is cut to what lies between, in one pass.
    pub(crate) fn let_go(&mut self, gone: &[ByteRange]) {
        let (Some(first), Some(end)) = (gone.first(), gone.iter().map(|range| range.end).max())
        else {
            return;
        };
        let met: Vec<u64> = self
            .overlapping(ByteRange::new(first.start, end))
            .map(|piece| piece.range.start)
            .collect();
        let mut gone = gone.iter().peekable();
        for start in met {
            let Some(piece) = self.pieces.remove(&start) else {
                continue;
            };
            let mut at = piece.range.start;
            while at < piece.range.end {
                while gone.next_if(|gone| gone.end <= at).is_some() {}
                let next = gone.peek().copied();
                if let Some(gone) = next.filter(|gone| gone.start <= at) {
                    at = gone.end;
                    continue;
                }
                let until = next.map_or(piece.range.end, |gone| gone.start.min(piece.range.end));
                let part = piece.part(ByteRange::new(at, until));
                self.pieces.insert(at, part);
                at = until;
            }
        }
    }

    // The pieces meeting a range, in order: from the last piece starting at
    // or before its start, since pieces are disjoint and every one before
    // that one ends at or before it, up to its end.
    fn overlapping(&self, range: ByteRange) -> impl Iterator<Item = &Piece> {
        let first = self
            .pieces
            .range(..=range.start)
            .next_back()
            .map_or(range.start, |(start, _)| *start);
        self.pieces
            .range(first..range.end.max(range.start + 1))
            .map(|(_, piece)| piece)
            .filter(move |piece| piece.range.intersect(range).is_some())
    }

    // Whether absorbing a delivery would change anything kept, in its bytes
    // or in how far they can be trusted.
    pub(crate) fn absorbs(&self, range: ByteRange, bytes: &[u8], provenance: Provenance) -> bool {
        self.overlapping(range).any(|piece| {
            let Some(overlap) = piece.range.intersect(range) else {
                return false;
            };
            let from = &bytes
                [(overlap.start - range.start) as usize..(overlap.end - range.start) as usize];
            first_untrusted(&piece.coverage, overlap, provenance).is_some()
                || piece.stretches.slice(overlap) != Some(from)
        })
    }

    // Keep what of a delivery lands in a wanted range. The first offset where
    // anything kept changed, in its bytes or in how far they can be trusted;
    // `None` when nothing did.
    pub(crate) fn absorb(
        &mut self,
        range: ByteRange,
        bytes: &[u8],
        provenance: Provenance,
    ) -> Option<u64> {
        self.fresh = None;
        let mut changed: Option<u64> = None;
        // The pieces meeting the range: those starting before its end, back
        // to the first that ends at or before its start.
        for (_, piece) in self
            .pieces
            .range_mut(..range.end)
            .rev()
            .take_while(|(_, piece)| piece.range.end > range.start)
        {
            let Some(overlap) = piece.range.intersect(range) else {
                continue;
            };
            let from = &bytes
                [(overlap.start - range.start) as usize..(overlap.end - range.start) as usize];
            #[cfg(test)]
            compared::add(overlap.len());
            // Bytes not in hand yet are not trusted either, so the first of
            // them is never missed.
            let trusted = first_untrusted(&piece.coverage, overlap, provenance);
            let differs = piece.differs(overlap.start, from);
            let Some(first) = [trusted, differs].into_iter().flatten().min() else {
                continue;
            };
            piece.stretches.put(overlap.start, from);
            piece.coverage.write(overlap, provenance);
            changed = Some(changed.map_or(first, |was| was.min(first)));
        }
        changed
    }

    // The bytes of a range, once every one of them is in.
    pub(crate) fn read(&self, range: ByteRange) -> Option<&[u8]> {
        let piece = self
            .overlapping(range)
            .find(|piece| piece.range.covers(range))?;
        if !piece.coverage.covered(range) {
            return None;
        }
        piece.stretches.slice(range)
    }

    pub(crate) fn verified(&self, range: ByteRange) -> bool {
        self.overlapping(range)
            .find(|piece| piece.range.covers(range))
            .is_some_and(|piece| piece.coverage.verified(range))
    }

    // Let a range go, handing back what was in hand of it, run by run.
    pub(crate) fn take(&mut self, range: ByteRange) -> Vec<(ByteRange, Vec<u8>, Provenance)> {
        let mut taken = Vec::new();
        for piece in self.overlapping(range) {
            for run in piece.coverage.overlapping(range) {
                let Some(part) = run.range.intersect(range) else {
                    continue;
                };
                let Some(bytes) = piece.stretches.slice(part) else {
                    continue;
                };
                taken.push((part, bytes.to_vec(), run.provenance));
            }
        }
        self.forget(range);
        taken
    }

    // The bytes in hand from `offset` on, as far as they run unbroken.
    pub(crate) fn from(&self, offset: u64) -> &[u8] {
        let Some(piece) = self
            .pieces
            .range(..=offset)
            .next_back()
            .map(|(_, piece)| piece)
            .filter(|piece| piece.range.contains(offset))
        else {
            return &[];
        };
        let Some(run) = piece.coverage.overlapping(ByteRange::at(offset, 1)).next() else {
            return &[];
        };
        piece
            .stretches
            .slice(ByteRange::new(offset, run.range.end))
            .unwrap_or(&[])
    }

    // How the run in hand at `offset`, the one `from` reads, arrived.
    pub(crate) fn provenance_at(&self, offset: u64) -> Option<Provenance> {
        let (_, piece) = self.pieces.range(..=offset).next_back()?;
        piece
            .coverage
            .overlapping(ByteRange::new(offset, offset.saturating_add(1)))
            .next()
            .map(|run| run.provenance)
    }

    // Every run in hand, in order, with its bytes and how they arrived.
    pub(crate) fn runs(&self) -> Vec<(ByteRange, &[u8], Provenance)> {
        #[cfg(test)]
        collected::bump();
        self.runs_from(0).collect()
    }

    // The runs in hand, in order, from the piece holding `offset` on, or the
    // last one before it: every run of a piece before that one ends at or
    // before `offset`, since pieces are disjoint and each run lies inside
    // its piece.
    pub(crate) fn runs_from(
        &self,
        offset: u64,
    ) -> impl Iterator<Item = (ByteRange, &[u8], Provenance)> {
        let first = self
            .pieces
            .range(..=offset)
            .next_back()
            .map_or(0, |(start, _)| *start);
        self.pieces.range(first..).flat_map(|(_, piece)| {
            piece.coverage.runs().filter_map(move |run| {
                Some((run.range, piece.stretches.slice(run.range)?, run.provenance))
            })
        })
    }

    // Where the next byte in hand at or after `offset` is, if any. Pieces
    // are disjoint and in order, and each one's runs lie inside it in
    // order, so the first run ending past `offset`, looked for from the
    // piece holding it or the last one before it, is the nearest.
    pub(crate) fn next_in_hand(&self, offset: u64) -> Option<u64> {
        let first = self
            .pieces
            .range(..=offset)
            .next_back()
            .map_or(offset, |(start, _)| *start);
        self.pieces
            .range(first..)
            .filter(|(_, piece)| piece.range.end > offset)
            .find_map(|(_, piece)| {
                let after = ByteRange::new(offset.max(piece.range.start), piece.range.end);
                piece.coverage.overlapping(after).next()
            })
            .map(|run| run.range.start.max(offset))
    }

    // The bytes in hand that run unbroken to the end of a range, within it.
    pub(crate) fn suffix(&self, range: ByteRange) -> &[u8] {
        let mut gaps = Vec::new();
        self.missing(range, &mut gaps);
        let start = gaps.last().map_or(range.start, |gap| gap.end);
        self.read(ByteRange::new(start, range.end)).unwrap_or(&[])
    }

    // The parts of a range not in hand yet.
    pub(crate) fn missing(&self, range: ByteRange, out: &mut Vec<ByteRange>) {
        let mut cursor = range.start;
        while cursor < range.end {
            let run = self.from(cursor).len() as u64;
            if run > 0 {
                cursor += run;
                continue;
            }
            let next = self
                .next_in_hand(cursor)
                .map_or(range.end, |next| next.min(range.end));
            out.push(ByteRange::new(cursor, next));
            cursor = next;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The reader and writer before retained bytes were encoded as byte strings.
    #[derive(Serialize, Deserialize)]
    struct ArrayPiece {
        range: ByteRange,
        bytes: Vec<u8>,
        coverage: Coverage,
    }

    #[derive(Serialize, Deserialize)]
    struct ArrayKept {
        pieces: BTreeMap<u64, ArrayPiece>,
        generation: u64,
    }

    // As that writer kept them: zeros between bytes that came apart.
    fn arrays(kept: &Kept) -> ArrayKept {
        let filled = |piece: &Piece| {
            let mut bytes = Vec::new();
            for (start, stretch) in piece.stretches.iter() {
                bytes.resize((start - piece.range.start) as usize, 0);
                bytes.extend_from_slice(stretch);
            }
            bytes
        };
        ArrayKept {
            pieces: kept
                .pieces
                .iter()
                .map(|(start, piece)| {
                    (
                        *start,
                        ArrayPiece {
                            range: piece.range,
                            bytes: filled(piece),
                            coverage: piece.coverage.clone(),
                        },
                    )
                })
                .collect(),
            generation: kept.generation,
        }
    }

    #[test]
    fn retained_bytes_encode_as_messagepack_binary_at_every_length_width() {
        for (length, header) in [
            (0, vec![0xc4, 0]),
            (4, vec![0xc4, 4]),
            (256, vec![0xc5, 1, 0]),
            (65_557, vec![0xc6, 0, 1, 0, 21]),
        ] {
            let bytes: Vec<u8> = (0..length).map(|index| index as u8).collect();
            let piece = Written {
                range: ByteRange::at(10, length),
                bytes: &bytes,
                coverage: Coverage::new(),
            };
            let encoded = rmp_serde::to_vec(&piece).unwrap();
            // A Piece is a three-field array; its range precedes the byte string.
            assert_eq!(encoded[0], 0x93);
            let at = 1 + rmp_serde::to_vec(&piece.range).unwrap().len();
            assert_eq!(&encoded[at..at + header.len()], header);
            assert_eq!(
                &encoded[at + header.len()..at + header.len() + length as usize],
                piece.bytes
            );
        }
    }

    #[test]
    fn retained_bytes_restore_both_array_and_binary_snapshots_and_the_old_reader_reads_binary() {
        let mut kept = Kept::default();
        kept.want(ByteRange::new(10, 30));
        kept.absorb(
            ByteRange::new(10, 14),
            &[0, 127, 128, 255],
            Provenance::Fresh,
        );
        kept.absorb(
            ByteRange::new(20, 24),
            &[255, 128, 127, 0],
            Provenance::Repaired,
        );
        kept.want(ByteRange::new(100, 200));
        kept.want(ByteRange::new(300, 400));
        kept.absorb(ByteRange::new(300, 304), &[255; 4], Provenance::Fresh);
        let old = rmp_serde::to_vec(&arrays(&kept)).unwrap();
        let new = rmp_serde::to_vec(&kept).unwrap();
        assert_ne!(old, new);

        for encoded in [&old, &new] {
            let restored: Kept = rmp_serde::from_slice(encoded).unwrap();
            assert!(restored.sound());
            assert_eq!(rmp_serde::to_vec(&arrays(&restored)).unwrap(), old);
            assert_eq!(restored.runs(), kept.runs());
            let from_reader: Kept = rmp_serde::from_read(std::io::Cursor::new(encoded)).unwrap();
            assert_eq!(rmp_serde::to_vec(&from_reader).unwrap(), new);
        }

        // The unchanged Vec<u8> reader also accepts MessagePack's binary form,
        // and holds the same bytes: a piece with a hole reaches it as pieces
        // that touch.
        let older: ArrayKept = rmp_serde::from_slice(&new).unwrap();
        let read: ArrayKept = rmp_serde::from_read(std::io::Cursor::new(&new)).unwrap();
        for older in [older, read] {
            let again: Kept = rmp_serde::from_slice(&rmp_serde::to_vec(&older).unwrap()).unwrap();
            assert_eq!(again, kept);
        }
    }

    #[test]
    fn a_zip_tail_keeps_one_encoded_byte_per_retained_byte() {
        let mut kept = Kept::default();
        for (start, length) in [(0, 64), (1_000_000, 65_557)] {
            let range = ByteRange::at(start, length);
            kept.want(range);
            let bytes: Vec<_> = (0..length).map(|index| index as u8).collect();
            kept.absorb(range, &bytes, Provenance::Fresh);
        }
        let encoded = rmp_serde::to_vec(&kept).unwrap();
        let old = rmp_serde::to_vec(&arrays(&kept)).unwrap();
        assert_eq!(kept.len(), 65_621);
        assert!(encoded.len() < 65_621 + 128);
        assert!(old.len() > encoded.len() + 32_000);
        let restored: Kept = rmp_serde::from_slice(&encoded).unwrap();
        assert_eq!(restored.runs(), kept.runs());
    }

    // Wants and deliveries over many pieces, touching, overlapping, nested
    // and apart, leave the pieces sound.
    #[test]
    fn range_lookups_keep_the_pieces_sound() {
        let kinds = [Provenance::Fresh, Provenance::Damaged, Provenance::Repaired];
        let mut ranged = Kept::default();
        let mut seed = 0x2545_f491_u64;
        let mut next = move |bound: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % bound
        };
        for step in 0..4_000 {
            let start = next(100_000);
            let wants = step % 3 == 0;
            let len = 1 + match (wants, step % 7 == 0) {
                (true, true) => next(600),
                (true, false) => next(40),
                (false, _) => next(3_000),
            };
            let range = ByteRange::new(start, start + len);
            if wants {
                ranged.want(range);
            } else {
                let bytes: Vec<u8> = (0..len).map(|at| (next(4) + at) as u8).collect();
                let kind = kinds[next(kinds.len() as u64) as usize];
                ranged.absorb(range, &bytes, kind);
            }
            assert!(ranged.sound(), "step {step}");
        }
        assert!(ranged.pieces.len() > 100, "{}", ranged.pieces.len());
        assert!(ranged.sound());
    }

    // The 13,000-entry shape: a local header wanted for each entry, every
    // one in hand but each tenth. Each entry asks for the gaps of its
    // header, as a pass over the entries does, and finds each tenth missing.
    #[test]
    fn a_header_looks_for_its_gaps_near_itself_not_over_every_header() {
        const ENTRIES: u64 = 13_000;
        const STRIDE: u64 = 4_096;
        const HEADER: u64 = 46;
        let mut kept = Kept::default();
        for entry in 0..ENTRIES {
            let header = ByteRange::at(entry * STRIDE, HEADER);
            kept.want(header);
            if !entry.is_multiple_of(10) {
                kept.absorb(header, &[entry as u8; HEADER as usize], Provenance::Fresh);
            }
        }
        let headers: Vec<ByteRange> = (0..ENTRIES)
            .map(|entry| ByteRange::at(entry * STRIDE, HEADER))
            .collect();
        let mut now = Vec::new();
        for header in &headers {
            kept.missing(*header, &mut now);
        }
        let missed: Vec<ByteRange> = headers.iter().copied().step_by(10).collect();
        assert_eq!(now, missed);
    }

    #[test]
    fn only_wanted_bytes_are_kept_and_a_later_want_keeps_what_was_kept() {
        let mut kept = Kept::default();
        kept.want(ByteRange::new(10, 20));
        assert_eq!(
            kept.absorb(ByteRange::new(0, 30), &[1; 30], Provenance::Fresh),
            Some(10)
        );
        assert_eq!(
            kept.absorb(ByteRange::new(0, 30), &[1; 30], Provenance::Fresh),
            None
        );
        assert_eq!(kept.read(ByteRange::new(10, 20)), Some(&[1u8; 10][..]));
        kept.want(ByteRange::new(15, 40));
        assert_eq!(kept.read(ByteRange::new(10, 20)), Some(&[1u8; 10][..]));
        let mut missing = Vec::new();
        kept.missing(ByteRange::new(10, 40), &mut missing);
        assert_eq!(missing, vec![ByteRange::new(20, 40)]);
        assert_eq!(
            kept.absorb(ByteRange::new(12, 13), &[9], Provenance::Repaired),
            Some(12)
        );
        assert!(kept.verified(ByteRange::new(10, 20)));
    }

    #[test]
    fn a_range_wanted_far_past_any_byte_holds_only_what_arrived() {
        let mut kept = Kept::default();
        let declared = ByteRange::new(32, 1 << 62);
        kept.want(declared);
        assert_eq!(kept.from(32), &[] as &[u8]);
        assert_eq!(
            kept.absorb(ByteRange::new(0, 64), &[7; 64], Provenance::Fresh),
            Some(32)
        );
        assert_eq!(kept.read(ByteRange::new(32, 64)), Some(&[7u8; 32][..]));
        assert_eq!(kept.read(declared), None);
        kept.want(ByteRange::new(0, 40));
        assert_eq!(kept.from(32), &[7u8; 32][..]);
        assert!(kept.sound());
        let mut missing = Vec::new();
        kept.missing(declared, &mut missing);
        assert_eq!(missing, vec![ByteRange::new(64, 1 << 62)]);
    }

    // Two bytes a gibibyte apart in one wanted range are two bytes kept, and
    // the hole between them is still missing.
    #[test]
    fn bytes_that_land_past_a_hole_are_kept_without_the_hole() {
        const FAR: u64 = 1 << 30;
        let mut kept = Kept::default();
        kept.want(ByteRange::new(0, 2 * FAR));
        kept.absorb(ByteRange::new(0, 1), &[3], Provenance::Fresh);
        kept.absorb(ByteRange::at(FAR, 1), &[5], Provenance::Fresh);
        let (held, allocated) = kept.held();
        assert_eq!(held, 2);
        assert!(allocated <= 64, "{allocated}");
        assert_eq!(kept.read(ByteRange::at(FAR, 1)), Some(&[5][..]));
        assert_eq!(kept.from(1), &[] as &[u8]);
        // Wanted wider, it is still two.
        kept.want(ByteRange::new(0, 4 * FAR));
        assert_eq!(kept.held().0, 2);
        let mut missing = Vec::new();
        kept.missing(ByteRange::new(0, FAR + 1), &mut missing);
        assert_eq!(missing, vec![ByteRange::new(1, FAR)]);
    }

    // Bytes that come last first are kept once each, side by side, and moved
    // no more than an append would move them.
    #[test]
    fn bytes_that_come_last_first_are_kept_side_by_side() {
        const LEN: usize = 200_000;
        let bytes: Vec<u8> = (0..LEN).map(|at| (at % 251) as u8).collect();
        let whole = ByteRange::new(0, LEN as u64);
        let mut kept = Kept::default();
        kept.want(whole);
        for start in (0..LEN).step_by(100).rev() {
            let range = ByteRange::at(start as u64, 100);
            kept.absorb(range, &bytes[start..start + 100], Provenance::Fresh);
            let (held, allocated) = kept.held();
            assert_eq!(held, LEN - start);
            assert!(allocated <= 2 * held, "{allocated} for {held}");
        }
        assert_eq!(kept.read(whole), Some(&bytes[..]));
    }

    // Wants and deliveries in any order, against a map of single bytes: what
    // is kept, how it arrived, where the first change was and how much is
    // held, live and read back from facts.
    #[test]
    fn whatever_order_bytes_come_in_exactly_what_came_is_kept() {
        const SPACE: u64 = 1_200;
        let kinds = [Provenance::Fresh, Provenance::Damaged, Provenance::Repaired];
        let mut seed = 0x9e37_79b9_u64;
        let mut next = move |bound: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % bound
        };
        for _ in 0..40 {
            let mut kept = Kept::default();
            // Each wanted offset, with its byte once it came.
            let mut model: BTreeMap<u64, Option<(u8, Provenance)>> = BTreeMap::new();
            for step in 0..60 {
                let start = next(SPACE);
                let range = ByteRange::new(start, start + 1 + next(150));
                if step % 6 == 0 {
                    kept.want(range);
                    for at in range.start..range.end {
                        model.entry(at).or_default();
                    }
                } else {
                    let bytes: Vec<u8> = (range.start..range.end)
                        .map(|at| (at % 7 + next(8) / 7) as u8)
                        .collect();
                    let kind = kinds[next(kinds.len() as u64) as usize];
                    let mut first = None;
                    for (at, held) in model.range_mut(range.start..range.end) {
                        let came = Some((bytes[(at - range.start) as usize], kind));
                        if *held != came {
                            first = first.or(Some(*at));
                            *held = came;
                        }
                    }
                    assert_eq!(kept.absorbs(range, &bytes, kind), first.is_some());
                    assert_eq!(kept.absorb(range, &bytes, kind), first);
                }
                let restored: Kept =
                    rmp_serde::from_slice(&rmp_serde::to_vec(&kept).unwrap()).unwrap();
                assert_eq!(restored, kept);
                assert!(restored.sound());
                let ours: Vec<(u64, u8, Provenance)> = kept
                    .runs()
                    .into_iter()
                    .flat_map(|(range, bytes, kind)| {
                        (range.start..range.end)
                            .zip(bytes.iter().copied())
                            .map(move |(at, byte)| (at, byte, kind))
                    })
                    .collect();
                let came: Vec<(u64, u8, Provenance)> = model
                    .iter()
                    .filter_map(|(at, held)| held.map(|(byte, kind)| (*at, byte, kind)))
                    .collect();
                assert_eq!(ours, came);
                assert_eq!(kept.held().0, came.len());
                let probe = ByteRange::at(next(SPACE), 1 + next(60));
                let expected: Option<Vec<u8>> = (probe.start..probe.end)
                    .map(|at| model.get(&at).copied().flatten().map(|(byte, _)| byte))
                    .collect();
                assert_eq!(kept.read(probe).map(<[u8]>::to_vec), expected);
            }
        }
    }

    // What is let go is neither in hand nor wanted any more, and everything
    // else of the pieces it was cut out of is as it was, by every cut of two.
    #[test]
    fn what_is_let_go_leaves_the_rest_as_it_was() {
        for (first, second) in [
            (ByteRange::new(0, 4), ByteRange::new(6, 9)),
            (ByteRange::new(3, 12), ByteRange::new(5, 7)),
            (ByteRange::new(8, 21), ByteRange::new(28, 40)),
            (ByteRange::new(12, 18), ByteRange::new(31, 33)),
        ] {
            let mut kept = Kept::default();
            kept.want(ByteRange::new(0, 10));
            kept.want(ByteRange::new(20, 40));
            let bytes: Vec<u8> = (0..30).collect();
            kept.absorb(ByteRange::new(0, 30), &bytes, Provenance::Fresh);
            kept.absorb(ByteRange::new(24, 26), &[90, 91], Provenance::Repaired);
            let was = kept.clone();
            kept.let_go(&[first, second]);
            assert!(kept.sound());
            for at in 0..40 {
                let byte = ByteRange::at(at, 1);
                let (read, verified, wanted) = match first.contains(at) || second.contains(at) {
                    true => (None, false, Vec::new()),
                    false => (was.read(byte), was.verified(byte), was.ranges_in(byte)),
                };
                assert_eq!(kept.read(byte), read, "{first:?} {second:?} at {at}");
                assert_eq!(
                    kept.verified(byte),
                    verified,
                    "{first:?} {second:?} at {at}"
                );
                assert_eq!(kept.ranges_in(byte), wanted, "{first:?} {second:?} at {at}");
            }
        }
    }
}
