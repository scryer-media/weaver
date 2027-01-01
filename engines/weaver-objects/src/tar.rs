// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The tar object: a tar volume streamed into its entries as its bytes
// arrive. A tar is a walk: each entry's headers say how long its data is,
// and the next entry starts after that data's padding, so the object reads
// its headers in order from the front and never seeks. An entry's data maps
// straight through to its member; headers, padding and the two zero blocks
// that end the archive are envelope, kept by the object so it can hand them
// back. Whatever follows the end blocks is envelope too, but nothing of the
// archive: it stays with the owner, and none of it is kept here. Tar carries no checksum over data, so nothing is
// verified; a header's own checksum is the only failure it can see, and it
// speaks of the walk, never of the volume's bytes.
//
// The object is pure: no I/O, no threads, no files. Bytes past the header
// the walk waits on are held by its owner, who hands them back once the walk
// reaches them.

mod header;

#[cfg(test)]
mod tests;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use weaver_graph::{
    Budget, ByteRange, Coverage, Delivery, Durable, Emit, Evidenced, Extent, Facts, Kind, Located,
    MemberId, Object, Placement, Provenance, Pull, Seek, Standing, VolumeIndex, Why,
};

use crate::grid::crc32;
use crate::kept::Kept;
use crate::lost::Lost;
use header::{Body, Read};

// The one envelope, in the volume's own coordinates.
const ENVELOPE: u32 = 0;
const VOLUME: VolumeIndex = VolumeIndex(0);

// The most of an entry's data that may be envelope: a link's or a
// directory's data is kept in memory to be handed back.
const ENVELOPE_LIMIT: u64 = 1 << 20;

// One entry as the walk read it.
#[derive(Serialize, Deserialize)]
struct Record {
    start: u64,
    data: ByteRange,
    // Past the data's padding: where the next entry starts.
    end: u64,
    member: Option<MemberId>,
    // The data is the member's, not envelope.
    carries: bool,
    // Of the header bytes the entry was read from, so a repair that changes
    // them is told from one that delivers them again.
    crc: u32,
}

// What the walk keeps of one entry in memory: its headers, its padding, its
// data where that is envelope, and what is recorded of it and its member.
fn held(headers: ByteRange, data: ByteRange, end: u64, carries: bool) -> u64 {
    const RECORDED: u64 = (size_of::<Record>() + size_of::<Out>()) as u64;
    let kept = if carries { 0 } else { data.len() };
    headers
        .len()
        .saturating_add(kept)
        .saturating_add(end - data.end)
        .saturating_add(RECORDED)
}

impl Record {
    fn held(&self) -> u64 {
        held(self.headers(), self.data, self.end, self.carries)
    }

    fn headers(&self) -> ByteRange {
        ByteRange::new(self.start, self.data.start)
    }

    // The entry's bytes in volume order, each with the member it is.
    fn pieces(&self) -> [(ByteRange, Option<MemberId>); 3] {
        [
            (self.headers(), None),
            (self.data, self.member.filter(|_| self.carries)),
            (ByteRange::new(self.data.end, self.end), None),
        ]
    }
}

// What has been said for one member.
#[derive(Serialize, Deserialize)]
struct Out {
    // Where its data lies in the volume; empty for a directory.
    data: ByteRange,
    coverage: Coverage,
    closed: bool,
}

// The two zero blocks, with the checksum of what they were read as.
#[derive(Serialize, Deserialize)]
struct End {
    range: ByteRange,
    crc: u32,
}

// Where the walk stands with bytes past an end it read, which it did not
// keep, once a repair changed what it read that end from.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
enum Reopened {
    #[default]
    Never,
    // The end blocks are not what they were read as, and the bytes past the
    // first of them are asked for again. The end stands until they come, so
    // the owner finds them where it put them.
    Asked,
    // The walk goes on past where the end was, on bytes that come again.
    Walking,
}

// Its facts are the whole of it: the walk so far, the headers it kept and
// what it said.
#[derive(Default, Serialize, Deserialize)]
pub struct Tar {
    kept: Kept,
    records: Vec<Record>,
    members: Vec<Out>,
    // Where the next entry starts.
    cursor: u64,
    // The bytes from the cursor the walk waits on.
    ahead: Option<ByteRange>,
    end: Option<End>,
    length: Option<u64>,
    reached: u64,
    lost: Lost,
    gone: bool,
    // Facts written before it was kept hold none.
    #[serde(default)]
    reopened: Reopened,
    // How far the entry at the cursor was read: read again from its start
    // where facts bring none.
    #[serde(skip)]
    chain: Option<header::Chain>,
    // What the entries walked may number and hold.
    #[serde(skip)]
    budget: Budget,
    // What the entries walked hold, as `held` says of each; added up again
    // after a restore or a rewind.
    #[serde(skip)]
    holds: Option<u64>,
    // Moves whenever the walk changes what `locate` reads: the records, the
    // cursor, what it waits on, the end and the length.
    #[serde(skip)]
    placed: crate::placed::Placed,
}

impl Durable for Tar {
    const VERSION: u16 = 2;

    // Entries follow one another from the front, each inside its own span,
    // up to the cursor, and name only members said.
    fn impossible(&self) -> Option<&'static str> {
        let mut at = 0;
        let walked = self.records.iter().all(|record| {
            let fits = record.start == at
                && record.start <= record.data.start
                && record.data.end <= record.end
                && record
                    .member
                    .is_none_or(|member| (member.0 as usize) < self.members.len());
            at = record.end;
            fits
        });
        (!walked || at > self.cursor || !self.kept.sound()).then_some("a walk no tar gives")
    }
}

impl Tar {
    pub fn new() -> Self {
        Self::default()
    }

    // Held to what `budget` grants.
    pub fn within(mut self, budget: Budget) -> Self {
        self.budget = budget;
        self
    }

    fn holds(&mut self) -> u64 {
        *self.holds.get_or_insert_with(|| {
            self.records
                .iter()
                .map(Record::held)
                .fold(0, u64::saturating_add)
        })
    }

    fn give_up(&mut self, why: Why, out: &mut Vec<Emit>) {
        self.gone = true;
        out.push(Emit::Refuse(why));
    }

    fn crc_of(&self, range: ByteRange) -> u32 {
        self.kept.read(range).map_or(0, crc32)
    }

    // Read entries from the cursor for as long as their headers are in.
    fn walk(&mut self, out: &mut Vec<Emit>) {
        while self.end.is_none() && !self.gone {
            match header::read(&self.kept, self.cursor, &mut self.chain) {
                Read::Wait(range) => return self.wait(range, out),
                Read::Damaged(block) => {
                    return self.wait(ByteRange::new(self.cursor, block.end), out);
                }
                Read::End(range) => {
                    self.placed.moved();
                    self.ahead = None;
                    self.end = Some(End {
                        range,
                        crc: self.crc_of(range),
                    });
                    self.reopened = Reopened::Never;
                    return;
                }
                Read::Entry(entry) => self.record(entry, out),
                Read::Unsupported => return self.give_up(Why::Unsupported, out),
            }
        }
    }

    fn wait(&mut self, range: ByteRange, out: &mut Vec<Emit>) {
        if self.lost.meets(range) {
            return self.give_up(Why::Unrepairable, out);
        }
        // What is waited on is kept from the entry's start, every extension
        // ahead of its header with it, however many there are.
        let holds = self.holds().saturating_add(range.len());
        if let Some(why) = self.budget.over_listing(self.records.len() as u64, holds) {
            return self.give_up(why, out);
        }
        if self.ahead != Some(range) {
            self.placed.moved();
        }
        self.ahead = Some(range);
        self.kept.want(range);
    }

    fn record(&mut self, entry: header::Entry, out: &mut Vec<Emit>) {
        let bounds = entry.data.checked_add(entry.size).and_then(|data_end| {
            let end = entry.data.checked_add(header::padded(entry.size)?)?;
            Some((ByteRange::new(entry.data, data_end), end))
        });
        let Some((data, end)) = bounds else {
            return self.give_up(Why::Unsupported, out);
        };
        let carries = entry.body == Body::File;
        if !carries && data.len() > ENVELOPE_LIMIT {
            return self.give_up(Why::Unsupported, out);
        }
        let headers = ByteRange::new(self.cursor, entry.data);
        let holds = self
            .holds()
            .saturating_add(held(headers, data, end, carries));
        let entries = self.records.len() as u64 + 1;
        if let Some(why) = self.budget.over_listing(entries, holds) {
            return self.give_up(why, out);
        }
        self.holds = Some(holds);
        if !carries {
            self.kept.want(data);
        }
        self.kept.want(ByteRange::new(data.end, end));
        let member = (entry.body != Body::Skipped).then(|| self.announce(entry, data, out));
        self.records.push(Record {
            start: self.cursor,
            data,
            end,
            member,
            carries,
            crc: self.crc_of(headers),
        });
        self.cursor = end;
        self.ahead = None;
        self.placed.moved();
    }

    fn announce(&mut self, entry: header::Entry, data: ByteRange, out: &mut Vec<Emit>) -> MemberId {
        let member = MemberId(self.members.len() as u32);
        let (name, data) = match entry.body {
            Body::Directory if !entry.name.ends_with('/') => {
                (format!("{}/", entry.name), ByteRange::at(data.start, 0))
            }
            Body::Directory => (entry.name, ByteRange::at(data.start, 0)),
            _ => (entry.name, data),
        };
        out.push(Emit::Member {
            member,
            name,
            length: Some(data.len()),
        });
        let closed = data.is_empty();
        if closed {
            out.push(Emit::MemberClosed(member));
        }
        self.members.push(Out {
            data,
            coverage: Coverage::new(),
            closed,
        });
        member
    }

    // What arrived past the first end block: the second, which is an
    // entry's data where the first is found to be its header, and all that
    // followed the two.
    fn past_the_end(&self) -> Option<ByteRange> {
        let end = self.end.as_ref()?.range;
        Some(ByteRange::new(
            (end.start + header::BLOCK).min(end.end),
            self.reached.max(end.end),
        ))
    }

    // Repaired bytes changed headers the walk already read: everything said
    // from that entry on was built on wrong bytes, so it is retracted and the
    // walk starts again there.
    fn rewind_if_changed(&mut self, range: ByteRange, out: &mut Vec<Emit>) {
        let first = self
            .records
            .partition_point(|record| record.data.start <= range.start);
        let changed = self.records[first..]
            .iter()
            .take_while(|record| record.start < range.end)
            .position(|record| self.crc_of(record.headers()) != record.crc);
        if let Some(index) = changed {
            return self.rewind(first + index, out);
        }
        if let Some(end) = &self.end
            && end.range.intersect(range).is_some()
            && self.crc_of(end.range) != end.crc
        {
            let past = self.past_the_end();
            if self.reopened != Reopened::Asked
                && let Some(range) = past
            {
                self.reopened = Reopened::Asked;
                out.push(Emit::Again {
                    volume: VOLUME,
                    range,
                });
            }
        }
    }

    // The end is none: the walk goes on from where it was read.
    fn reopen(&mut self) {
        self.end = None;
        self.reopened = Reopened::Walking;
        self.placed.moved();
    }

    fn rewind(&mut self, index: usize, out: &mut Vec<Emit>) {
        let undone = self.records.split_off(index);
        self.holds = None;
        self.cursor = undone[0].start;
        out.extend(
            undone
                .iter()
                .filter_map(|record| record.member)
                .map(Emit::Retract),
        );
        let kept = self
            .records
            .iter()
            .filter(|record| record.member.is_some())
            .count();
        self.members.truncate(kept);
        if self.end.take().is_some() {
            self.reopened = Reopened::Walking;
        }
        self.ahead = None;
        self.placed.moved();
    }

    // Data bytes to the members they belong to, as they arrive.
    fn route(
        &mut self,
        range: ByteRange,
        bytes: &Evidenced,
        provenance: Provenance,
        out: &mut Vec<Emit>,
    ) {
        let first = self
            .records
            .partition_point(|record| record.data.end <= range.start);
        for record in &self.records[first..] {
            if record.data.start >= range.end {
                break;
            }
            let (Some(member), true) = (record.member, record.carries) else {
                continue;
            };
            let Some(part) = record.data.intersect(range) else {
                continue;
            };
            let at = (part.start - range.start) as usize;
            let offset = part.start - record.data.start;
            out.push(Emit::Bytes {
                member,
                offset,
                bytes: bytes.slice(at..at + part.len() as usize),
                provenance,
            });
            let said = &mut self.members[member.0 as usize];
            said.coverage
                .write(ByteRange::at(offset, part.len()), provenance);
            if !said.closed && said.coverage.covered(ByteRange::new(0, record.data.len())) {
                said.closed = true;
                out.push(Emit::MemberClosed(member));
            }
        }
    }

    // How far past the walk the bytes are envelope: what the walk waits on,
    // or, once it has ended, the end blocks and, with the volume's length
    // known, everything after them.
    fn kept_until(&self) -> u64 {
        match (&self.end, self.length) {
            (Some(_), Some(_)) => u64::MAX,
            (Some(end), None) => end.range.end,
            (None, _) => self.ahead.map_or(self.cursor, |ahead| ahead.end),
        }
    }

    // A walk that cannot reach the end once nothing more arrives: it waits on
    // a header whose own checksum fails, or the volume ends inside what the
    // walk needs. Both speak of what the tar reads out, never of the
    // volume's bytes, so the walk marks nothing in the volume. A walk that
    // went on past an end it had read, and stopped short of another, cannot
    // reach one either: the bytes it needs there arrived and were not kept.
    fn short(&self) -> Option<Why> {
        if self.reopened == Reopened::Asked {
            return Some(Why::Unrepairable);
        }
        if self.end.is_some() {
            return None;
        }
        let header = matches!(
            header::read(&self.kept, self.cursor, &mut self.chain.clone()),
            Read::Damaged(_)
        );
        let length = self.length.unwrap_or(self.reached);
        let unread = self.reopened == Reopened::Walking
            && self.cursor < length
            && !header::is_zero_block(&self.kept, self.cursor);
        (header || unread || self.missing_tail(length).is_some()).then_some(Why::Unrepairable)
    }

    // What the walk still needs when nothing more can arrive: the tail of an
    // entry the volume ends inside, or of the header the walk waits on.
    fn missing_tail(&self, length: u64) -> Option<ByteRange> {
        if let Some(last) = self.records.last()
            && last.end > length
        {
            return (last.data.end > length).then(|| ByteRange::new(length, last.data.end));
        }
        let ahead = self.ahead.filter(|ahead| ahead.end > length)?;
        // A single zero block where the volume ends ends the archive too;
        // so does a volume that ends where an entry would start.
        if self.cursor >= length || header::is_zero_block(&self.kept, self.cursor) {
            return None;
        }
        Some(ByteRange::new(length, ahead.end))
    }
}

impl Object for Tar {
    fn kind(&self) -> Kind {
        Kind::Tar
    }

    // Entries take their bytes as they arrive, until I refuse the stream.
    fn passes_on(&self) -> bool {
        !self.gone
    }

    fn deliver(
        &mut self,
        delivery: Delivery<'_>,
        _: &mut dyn FnMut(&Placement, &mut Vec<u8>) -> bool,
        out: &mut Vec<Emit>,
    ) {
        if delivery.volume != VOLUME || delivery.bytes.is_empty() {
            return;
        }
        let range = delivery.range();
        self.reached = self.reached.max(range.end);
        // Reading a header can make the walk want more of this very delivery:
        // the next header, an extension's data. What was wanted before is
        // taken once; each look after takes only what the last one wanted.
        let mut part = range;
        loop {
            let generation = self.kept.generation();
            let bytes = &delivery.bytes
                [(part.start - range.start) as usize..(part.end - range.start) as usize];
            if let Some(at) = self.kept.absorb(part, bytes, delivery.provenance) {
                if self.chain.as_ref().is_some_and(|chain| chain.read_past(at)) {
                    self.chain = None;
                }
                self.rewind_if_changed(part, out);
            }
            self.walk(out);
            if self.gone {
                return;
            }
            if self.kept.generation() == generation {
                break;
            }
            let Some(wanted) = self.kept.wanted_in(range) else {
                break;
            };
            part = wanted;
        }
        self.route(range, delivery.bytes, delivery.provenance, out);
    }

    fn volume_closed(&mut self, _volume: VolumeIndex, _out: &mut Vec<Emit>) {}

    fn volume_lost(&mut self, volume: VolumeIndex, range: ByteRange, out: &mut Vec<Emit>) {
        if volume != VOLUME {
            return;
        }
        self.lost.hold(range);
        if self.end.is_none()
            && self
                .ahead
                .is_some_and(|ahead| ahead.intersect(range).is_some())
        {
            self.give_up(Why::Unrepairable, out);
        }
    }

    // Nothing more will arrive. A member still damaged, a walk left short,
    // or a member named and never placed, leaves the archive unread.
    fn quiet(&mut self, standing: &dyn Standing, out: &mut Vec<Emit>) {
        if let Some(why) = crate::quiet::damaged(standing)
            .or_else(|| self.short())
            .or_else(|| crate::quiet::unplaced(standing, None))
        {
            self.give_up(why, out);
        }
    }

    // A tar is read in order; it never asks for anything ahead of it.
    fn wants(&self, _out: &mut Vec<Seek>) {}

    fn pulled(&mut self, _seek: Seek, _pull: Pull, _out: &mut Vec<Emit>) {}

    // Each member the bytes reached forgets what was said of them and is
    // open until they are said again.
    fn unposted(&mut self, volume: VolumeIndex, range: ByteRange) {
        let mut placements = Vec::new();
        self.locate(volume, range, &mut placements);
        crate::said::unposted(&placements, &mut self.members, |out| {
            (&mut out.coverage, &mut out.closed)
        });
        if self.reopened == Reopened::Asked
            && self
                .past_the_end()
                .is_some_and(|past| past.intersect(range).is_some())
        {
            self.reopen();
        }
    }

    // What an end that no longer stands asked for is asked for again: the
    // bytes past it are in no facts.
    fn restored(&mut self, out: &mut Vec<Emit>) {
        if self.reopened == Reopened::Asked
            && let Some(range) = self.past_the_end()
        {
            out.push(Emit::Again {
                volume: VOLUME,
                range,
            });
        }
    }

    fn placement(&self) -> Option<u64> {
        Some(self.placed.number())
    }

    fn locate(&self, volume: VolumeIndex, range: ByteRange, out: &mut Vec<Placement>) {
        if volume != VOLUME {
            return out.push(Placement::Held { range });
        }
        let mut at = range.start;
        let first = self.records.partition_point(|record| record.end <= at);
        for record in &self.records[first..] {
            if at >= range.end {
                break;
            }
            for (piece, member) in record.pieces() {
                let Some(part) = piece.intersect(ByteRange::new(at, range.end)) else {
                    continue;
                };
                out.push(match member {
                    Some(member) => Placement::Member {
                        member,
                        range: ByteRange::new(
                            part.start - record.data.start,
                            part.end - record.data.start,
                        ),
                    },
                    None => Placement::Envelope {
                        envelope: ENVELOPE,
                        range: part,
                    },
                });
                at = part.end;
            }
        }
        if at >= range.end {
            return;
        }
        let split = self.kept_until().clamp(at, range.end);
        if split > at {
            out.push(Placement::Envelope {
                envelope: ENVELOPE,
                range: ByteRange::new(at, split),
            });
        }
        if split < range.end {
            out.push(Placement::Held {
                range: ByteRange::new(split, range.end),
            });
        }
    }

    // Every member is an entry's raw data, so every range of one lies
    // somewhere: not located yet until the walk reads the entry's header,
    // and never for a range past the data that header says it has.
    fn extent(&self, member: MemberId, range: ByteRange, out: &mut Vec<Extent>) -> Located {
        let Some(said) = self.members.get(member.0 as usize) else {
            return Located::NotYet;
        };
        let wanted = ByteRange::new(
            said.data.start.saturating_add(range.start),
            said.data.start.saturating_add(range.end),
        );
        let Some(range) = said.data.intersect(wanted) else {
            return Located::Never;
        };
        out.push(Extent {
            volume: VOLUME,
            range,
        });
        Located::Whole
    }

    fn sized(&mut self, volume: VolumeIndex, length: u64, _out: &mut Vec<Emit>) {
        // A length said anew is the producer's word now.
        if volume != VOLUME || self.length == Some(length) {
            return;
        }
        self.length = Some(length);
        self.placed.moved();
    }

    // Not what follows the end blocks: the owner has it.
    fn envelope(&self, envelope: u32, range: ByteRange) -> Option<Bytes> {
        if envelope != ENVELOPE {
            return None;
        }
        if range.is_empty() {
            return Some(Bytes::new());
        }
        self.kept.read(range).map(Bytes::copy_from_slice)
    }

    fn reads_in_order(&self) -> bool {
        true
    }
    fn facts(&self) -> Facts {
        Facts::of(Kind::Tar, self)
    }
}
