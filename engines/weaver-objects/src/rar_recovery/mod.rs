// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A RAR recovery volume set: the standalone `.rev` files RAR writes beside
// a volume set, RAR5 or RAR3. It lives in the namespace of the set's
// volumes, as a PAR2 set posted beside them does, claims every `.rev` of the
// set as a volume of its own, and covers the data volumes the set's naming
// puts in it, one slice per volume. It is never delivered.
//
// It rules once the volumes are in. A volume is whole by the checksum RAR
// keeps for it, whatever the articles' own checks said: they prove the
// bytes are as posted, not that they are what RAR wrote. The articles'
// CRC32s, folded on the grid as they pass, give the volume's own CRC32, so
// a volume is read back only when the fold cannot speak for it, and is
// judged once until its arrival changes. The set is clean when every volume
// is whole; a restore when no more are missing or not whole than it holds
// recovery volumes, which unrar-rs runs over the volumes where they lie and
// which rebuilds each bad volume whole, set aside from its member, after
// which each volume it rebuilt is judged again from what was rebuilt, and
// its member takes it only once whole; impossible otherwise.

mod check;
mod header;
mod restore;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use weaver_graph::recovery::{MemberAccess, RepairOutcome};
use weaver_graph::{
    Budget, ByteRange, Claim, Delivery, Durable, Emit, Extent, Facts, Give, Kind, Located,
    MemberId, Namespace, Object, ObjectId, PartsFault, Placement, Pull, Recovery, Seek, Segment,
    SliceVerdict, Take, VolumeIndex, Weight,
};

use self::header::{Footer, Header, RAR3_FOOTER, Read};
use self::restore::{Failed, Held, Stated, StatedBy};
use crate::engine::SetName;
use crate::grid::{Folded, Grid, WHOLE};
use crate::rar_engine::naming;

const REV5_SIGN: &[u8] = b"Rar!\x1aRev";

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Rev {
    name: String,
    // The volume's contiguous front, as far as a RAR5 header needs it.
    front: Vec<u8>,
    // Derived only from front. Rebuild once on first use after a restart.
    #[serde(skip)]
    row: OnceLock<Read<u16>>,
    // What states its set (`source`), and the stem it was read against: read
    // again once the name, the front or the stem is another.
    #[serde(skip)]
    sourced: OnceLock<(Option<Arc<str>>, Source)>,
    // How much of the front the header needs; zero once it is read or the
    // volume is no RAR5 one.
    wanted: usize,
    // The RAR3 footer, byte by byte as it arrives.
    footer: [Option<u8>; RAR3_FOOTER],
    length: Option<u64>,
    closed: bool,
    lost: bool,
    // The footer's bytes that arrived damaged, one bit each: what they read
    // as refutes nothing. Last, and none when absent.
    #[serde(default)]
    footer_damaged: u8,
    // What the repairs so far found of its bytes. Not kept: after a restart
    // the next repair finds it again.
    #[serde(skip)]
    standing: Standing,
}

// What the bytes of a recovery volume in hand were found to be, until more
// of them arrive.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Standing {
    #[default]
    Unjudged,
    // They have the checksum the volume states for them.
    Sound,
    // A RAR 3.0 volume, which states no checksum, over an article that
    // failed its own: used only once nothing else can come.
    Doubted,
    // They fail the checksum the volume states, or state no place in a set:
    // no restore uses the volume.
    Unsound,
}

// The place a recovery volume states: a copy of one in hand rebuilds nothing
// more.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Place {
    // A RAR5 volume's row.
    Row(u16),
    // A RAR3 volume's position among the set's recovery volumes.
    Position(u32),
}

// What states the set a recovery volume is of, and its place in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Source {
    // A RAR5 volume's signed header. A front too short to tell is one still
    // to come.
    Header,
    // The name RAR 3.0 gave it: its last bytes are parity and state nothing.
    // `None` until a set is bound, whose own name says where the count of
    // data volumes starts.
    Name(Option<naming::Rar30Rev>),
    // The footer RAR 3.10 and later end a volume in.
    Footer,
}

impl Rev {
    fn new() -> Self {
        Self {
            wanted: REV5_SIGN.len(),
            ..Self::default()
        }
    }

    // Whole in hand: nothing more comes and nothing of it was lost.
    fn usable(&self) -> bool {
        self.closed && !self.lost && self.length.is_some()
    }

    fn recovery_row(&self) -> &Read<u16> {
        self.row.get_or_init(|| header::recovery_row(&self.front))
    }

    // Whether the volume, of the set called `stem`, brings a place `seen`
    // does not hold yet, which it then joins. One whose place is not known
    // counts as one of its own.
    fn adds_place(&self, stem: Option<&Arc<str>>, seen: &mut BTreeSet<Place>) -> bool {
        match self.source(stem) {
            Source::Header => match self.recovery_row() {
                Read::Header(row) => seen.insert(Place::Row(*row)),
                Read::Short(_) => !self.closed,
                Read::Not => false,
            },
            Source::Name(_) | Source::Footer => self
                .stated(stem)
                .is_none_or(|stated| seen.insert(Place::Position(stated.position))),
        }
    }

    // The header tells how much of the front it needs only as the front
    // grows, so the front takes from these bytes for as long as each read of
    // it asks for more and they reach: what it takes never depends on where
    // the deliveries were cut.
    fn take(&mut self, offset: u64, bytes: &[u8], damaged: bool) {
        self.standing = Standing::Unjudged;
        let end = offset + bytes.len() as u64;
        while self.wanted > self.front.len() {
            let have = self.front.len() as u64;
            if offset > have || end <= have {
                break;
            }
            let fresh = &bytes[(have - offset) as usize..];
            let room = self.wanted - self.front.len();
            self.front
                .extend_from_slice(&fresh[..fresh.len().min(room)]);
            self.row.take();
            self.sourced.take();
            self.wanted = match self.recovery_row() {
                Read::Short(needed) => *needed,
                Read::Header(_) | Read::Not => 0,
            };
        }
        if let Some(length) = self.length {
            let start = length.saturating_sub(RAR3_FOOTER as u64);
            for at in offset.max(start)..end.min(length) {
                let slot = (at - start) as usize;
                self.footer[slot] = Some(bytes[(at - offset) as usize]);
                let bit = 1u8 << slot;
                if damaged {
                    self.footer_damaged |= bit;
                } else {
                    self.footer_damaged &= !bit;
                }
            }
        }
    }

    // What states the volume's set, read against the set called `stem` once
    // one is bound. UnRAR too tells a RAR 3.0 volume by its name alone.
    fn source(&self, stem: Option<&Arc<str>>) -> Source {
        let (against, source) = self
            .sourced
            .get_or_init(|| (stem.cloned(), self.read_source(stem.map(|stem| &**stem))));
        if against.as_ref() == stem {
            *source
        } else {
            self.read_source(stem.map(|stem| &**stem))
        }
    }

    fn read_source(&self, stem: Option<&str>) -> Source {
        if self.front.starts_with(REV5_SIGN) || matches!(self.recovery_row(), Read::Short(_)) {
            return Source::Header;
        }
        match stem {
            Some(stem) => match naming::rar30_rev(&self.name, stem) {
                Some(named) => Source::Name(Some(named)),
                None => Source::Footer,
            },
            None if naming::rar30_named(&self.name) => Source::Name(None),
            None => Source::Footer,
        }
    }

    // The last seven bytes, once every one of them is in.
    fn tail(&self) -> Option<[u8; RAR3_FOOTER]> {
        let mut tail = [0; RAR3_FOOTER];
        for (byte, have) in tail.iter_mut().zip(self.footer) {
            *byte = have?;
        }
        Some(tail)
    }

    // A volume whose footer, every byte of it clean, gives counts no RAR3
    // recovery volume has: no RAR recovery volume at all, whatever its name.
    // Read from the footer the volume carries in any case; nothing more of it
    // is read. One that ends in no footer is refuted by none.
    fn refutes(&self, stem: Option<&Arc<str>>) -> bool {
        let (Some(footer), Some(length)) = (self.tail(), self.length) else {
            return false;
        };
        self.footer_damaged == 0
            && header::rar3(&footer, length).is_none()
            && match self.source(stem) {
                Source::Footer => true,
                Source::Header | Source::Name(_) => false,
            }
    }

    // Where a volume's footer starts while it is still to come: a volume
    // that ends in one says what it is there, so that much of it is wanted
    // however the rest waits.
    fn footer_wanted(&self, stem: Option<&Arc<str>>) -> Option<u64> {
        let length = self.length?;
        match self.source(stem) {
            Source::Footer => self
                .tail()
                .is_none()
                .then(|| length.saturating_sub(RAR3_FOOTER as u64)),
            Source::Header | Source::Name(_) => None,
        }
    }

    fn header(&self, stem: Option<&Arc<str>>) -> Option<Header> {
        match self.source(stem) {
            Source::Header => match header::rar5(&self.front) {
                Read::Header(header) => Some(header),
                Read::Short(_) | Read::Not => None,
            },
            Source::Name(named) => {
                let named = named?;
                Some(Header::wide(named.data, named.recovery, self.length?))
            }
            Source::Footer => header::rar3(&self.tail()?, self.length?),
        }
    }

    // Where the volume stands in the set called `stem`, as it states it.
    // `None` when it states nothing a restore can place.
    fn stated(&self, stem: Option<&Arc<str>>) -> Option<Stated> {
        match self.source(stem) {
            Source::Header => {
                let Read::Header(row) = self.recovery_row() else {
                    return None;
                };
                let header = self.header(stem)?;
                Some(Stated {
                    data_count: header.data_count,
                    rec_count: header.rec_count,
                    position: u32::from(*row).checked_sub(header.data_count)?,
                    by: StatedBy::Header,
                })
            }
            Source::Name(named) => {
                let named = named?;
                Some(Stated {
                    data_count: named.data,
                    rec_count: named.recovery,
                    position: named.position - 1,
                    by: StatedBy::Name,
                })
            }
            Source::Footer => {
                let footer = Footer::of(&self.tail()?)?;
                Some(Stated {
                    data_count: footer.data_count,
                    rec_count: footer.rec_count,
                    position: footer.position,
                    by: StatedBy::Footer,
                })
            }
        }
    }
}

// Whether every byte of the member arrived: a restore reads the volumes in
// hand whole, and rebuilds the others.
fn all_arrived(access: &dyn MemberAccess, member: MemberId, length: u64) -> bool {
    let mut runs = Vec::new();
    access.arrived(member, ByteRange::new(0, length), &mut runs);
    let mut reached = 0;
    for run in runs {
        if run.start > reached {
            return false;
        }
        reached = reached.max(run.end);
    }
    reached >= length
}

#[derive(Serialize, Deserialize)]
pub struct RarRecovery {
    id: ObjectId,
    revs: Vec<Rev>,
    // The set the recovery volumes' names cover, as the set's naming gives
    // it.
    stem: Option<String>,
    // The set's data volumes in the namespace, by their index in the set.
    bound: BTreeMap<u32, MemberId>,
    // Raised each time `bound` changes: with whether the set is refuted,
    // what `coverage_version` says. Not kept across a restart.
    #[serde(skip)]
    bound_changes: u64,
    // The members the last bind came to cover, by their names then, until
    // taken. Not kept across a restart.
    #[serde(skip)]
    newly: Vec<(MemberId, String)>,
    // Their names as they were bound.
    names: BTreeMap<MemberId, String>,
    // A data volume's name, to name the ones no member carries after.
    reference: Option<String>,
    // The set `reference` is a volume of (`bound_stem`): read again once it
    // is another.
    #[serde(skip)]
    reference_stem: OnceLock<Option<Arc<str>>>,
    // The bound volumes every byte of which had come clean at the last
    // bind: the only ones a ruling judges by what arrived, and a change to
    // them takes the ruling back.
    whole: BTreeSet<u32>,
    // The CRC32s of the bytes fed for each covered member, folded over the
    // whole member.
    grid: Grid,
    // What the last repair came to, for the members bound then.
    last: Option<Last>,
    // Members of the namespace a range of which the parent refused: a data
    // volume among them is missing for good.
    refused: BTreeSet<MemberId>,
    // How many bound data volumes are among them, counted where either
    // changes so a round reads it without walking the set. Not kept: a
    // restore counts it at its next bind, and till then asks for nothing
    // early.
    #[serde(skip)]
    refused_bound: u64,
    // The sets of the namespace, by stem, that a ruling of a set bound by
    // its table alone could not prove, each with the volumes of it that were
    // whole then: none had the CRC32 the table gives. The set is passed over
    // until a volume of it is whole that is not among these. It records
    // what the evidence said, not a verdict: no more than the namespace's
    // members, and kept, so a restart passes over the same sets. Last, and
    // empty when absent: a set kept before it restores having passed over
    // none, as it had.
    #[serde(default)]
    passed: BTreeMap<String, BTreeSet<MemberId>>,
    // Built for a recovery volume posted under no name a set's naming
    // reads, its front signing nothing, as a RAR3 one opens on parity: the
    // tree founds it for a member as wide as a RAR 1.5 to 4.x set's volumes
    // (`Tree::unnamed_rar3_rev`). Nothing but a rebuild ties it to a set,
    // and it is the member it was posted as until one does: once the job is
    // quiet with no rebuild made from it, it is refuted. Last, and false
    // when absent, as every set kept before was named or tabled.
    #[serde(default)]
    unnamed: bool,
    // The set an unnamed recovery volume rebuilt a volume of that proved
    // whole by the CRC32 its end-of-archive header states: the only proof
    // it is that set's. Last, and none when absent.
    #[serde(default)]
    proven: Option<String>,
}

// The verdict a repair reached, or that it came up short of recovery
// volumes: it needs as many in hand as it found data volumes missing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Ruling {
    Reached(RepairOutcome),
    Short { needed: u64 },
}

// A ruling, with each bound volume it judged and whether it found it whole:
// a ruling taken again while this one stands judges only the others.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Last {
    ruling: Ruling,
    judged: BTreeMap<u32, bool>,
}

impl Durable for RarRecovery {
    // 2: a repair that came up short kept with the volumes it needs.
    // 3: the members the parent refused a range of.
    // 4: a ruling kept with the volumes it found whole by their checksums.
    // 5: the articles' CRC32s folded per volume; a ruling keeps every
    //    volume it judged, whole or not. Since: the sets a table bound and
    //    could not prove, with their volumes whole then, last and defaulted,
    //    so a set kept before restores. Since too: whether it is an unnamed
    //    RAR3 recovery volume's, and the set a rebuild proved it of, and each
    //    footer byte that arrived damaged, last and defaulted alike.
    const VERSION: u16 = 5;

    fn parts(&self, take: &mut Take) -> Result<(), PartsFault> {
        self.grid.parts(take)
    }

    fn restore_parts(&mut self, give: &mut Give) -> Result<(), PartsFault> {
        self.grid.restore_parts(give)
    }
}

impl RarRecovery {
    pub fn new(id: ObjectId) -> Self {
        Self {
            id,
            revs: Vec::new(),
            stem: None,
            bound: BTreeMap::new(),
            bound_changes: 0,
            newly: Vec::new(),
            names: BTreeMap::new(),
            reference: None,
            reference_stem: OnceLock::new(),
            whole: BTreeSet::new(),
            grid: Grid::default(),
            last: None,
            refused: BTreeSet::new(),
            refused_bound: 0,
            passed: BTreeMap::new(),
            unnamed: false,
            proven: None,
        }
    }

    fn rev(&mut self, volume: VolumeIndex) -> &mut Rev {
        let at = volume.0 as usize;
        if self.revs.len() <= at {
            self.revs.resize_with(at + 1, Rev::new);
        }
        &mut self.revs[at]
    }

    // What the set's recovery volumes say of it: the first header with a
    // table of sizes, which is signed; else the first width a name or a
    // footer gives, of a volume found sound before the others, and of one
    // found unsound or whose footer arrived damaged only where no other
    // gives any; else any.
    fn header(&self) -> Option<Header> {
        let stem = self.bound_stem();
        let mut found: Option<(u8, Header)> = None;
        for rev in &self.revs {
            let Some(header) = rev.header(stem.as_ref()) else {
                continue;
            };
            let rank = match (header.sizes.is_empty(), header.last_described) {
                (false, true) => return Some(header),
                (false, false) => match rev.standing {
                    Standing::Sound => 0,
                    Standing::Unjudged | Standing::Doubted if rev.footer_damaged == 0 => 1,
                    Standing::Unjudged | Standing::Doubted | Standing::Unsound => 2,
                },
                (true, _) => 3,
            };
            if found.as_ref().is_none_or(|(held, _)| rank < *held) {
                found = Some((rank, header));
            }
        }
        found.map(|(_, header)| header)
    }

    // Whether what the set is rests on footers alone, which sign nothing,
    // with none of their volumes found sound: the ones read state sets of
    // different shapes, or one still to come states nothing yet and a
    // volume counted by the others has no member. A RAR5 header is signed, and
    // settles it.
    fn unsettled(&self) -> bool {
        let stem = self.bound_stem();
        let mut shape: Option<Stated> = None;
        let mut differ = false;
        let mut unread = false;
        for rev in &self.revs {
            if rev.standing == Standing::Unsound {
                continue;
            }
            let Some(stated) = rev.stated(stem.as_ref()) else {
                unread |= !rev.closed;
                continue;
            };
            match stated.by {
                StatedBy::Header => return false,
                StatedBy::Name | StatedBy::Footer if rev.standing == Standing::Sound => {
                    return false;
                }
                StatedBy::Name | StatedBy::Footer => {}
            }
            differ |= !shape.get_or_insert(stated).same_set(&stated);
        }
        differ || (unread && shape.is_some() && self.unbound())
    }

    // Whether a data volume the set counts has no member.
    fn unbound(&self) -> bool {
        (0..self.slots()).any(|at| !self.bound.contains_key(&at))
    }

    // Each data volume's size as the set's header describes it, by index: a
    // RAR5 table gives every one, and a RAR3 footer every one but the last,
    // which falls short of the width the others share.
    fn described_sizes(&self) -> Vec<(u32, u64)> {
        let Some(header) = self.header() else {
            return Vec::new();
        };
        let described = header
            .sizes
            .len()
            .saturating_sub(usize::from(!header.last_described));
        header
            .sizes
            .into_iter()
            .take(described)
            .enumerate()
            .map(|(index, size)| (index as u32, size))
            .collect()
    }

    // Whether the set's header states each volume's size: a RAR5 table
    // does, and a RAR3 footer gives only the width the volumes share, which
    // says nothing of a volume that reached less.
    fn states_sizes(&self) -> bool {
        self.header().is_some_and(|header| header.last_described)
    }

    // Every data volume of the set, by index: as many as the header counts,
    // or as the names reach. A RAR3 footer signs nothing, and any seven
    // bytes may read as one, so it counts the set's volumes only once the
    // set covers one, as a RAR 3.0 name does; a RAR5 header is signed and
    // checksummed, and counts them always.
    fn slots(&self) -> u32 {
        let named = self.bound.keys().next_back().map_or(0, |last| last + 1);
        self.header()
            .filter(|header| header.last_described || !self.bound.is_empty())
            .map_or(named, |header| header.data_count.max(named))
    }

    fn ruling(&self) -> Option<Ruling> {
        self.last.as_ref().map(|last| last.ruling)
    }

    // The set a table describes, for recovery volumes no name ties to one:
    // the one set of named volumes in the namespace every volume of which
    // the table gives a place, none of them at a size other than the one it
    // gives there, and at least one at that size. Sizes are what any set
    // cut alike shares, so they only bind it: a ruling proves it by the
    // CRC32s the table gives (`proved`). A set the volumes are bound to and
    // proved by stays bound. Of the others that fit, the first is bound that
    // no ruling has passed over, or that has a whole volume more than when
    // one did (`passed`): a ruling that could not prove a set passes over it
    // only for the volumes then whole, so the next fitting set is tried, and
    // a set whose volumes come whole later, by another recovery or a late
    // article, is tried again on them. Once no fitting set is left to try,
    // the volumes bind none. A RAR3 footer has no table, and binds none,
    // but for an unnamed recovery volume (`described_by_width`).
    fn described(&self, namespace: &Namespace) -> Option<String> {
        if self.unnamed {
            return self.described_by_width(namespace);
        }
        let table = self.header().and_then(Header::table)?;
        // Per set: whether every volume fits, whether one is sized, and
        // whether one is whole that no ruling passing over the set saw.
        let mut sets: BTreeMap<String, (bool, bool, bool)> = BTreeMap::new();
        for member in namespace
            .members()
            .filter(|member| member.bound_to != Some(self.id))
        {
            let Some(volume) = naming::parse(&member.name) else {
                continue;
            };
            let size = table.sizes.get(volume.index() as usize);
            let stem = volume.stem();
            let set = sets.entry(stem.to_owned()).or_insert((true, false, false));
            match (size, member.length) {
                (None, _) => set.0 = false,
                (Some(size), Some(length)) if *size != length => set.0 = false,
                (Some(_), Some(_)) => set.1 = true,
                (Some(_), None) => {}
            }
            if member.is_whole()
                && !self
                    .passed
                    .get(stem)
                    .is_some_and(|seen| seen.contains(&member.id))
            {
                set.2 = true;
            }
        }
        let fitting = |stem: &str| sets.get(stem).is_some_and(|set| set.0 && set.1);
        if let Some(stem) = self.bound_stem()
            && fitting(&stem)
            && self.proved(self.judged())
        {
            return Some(stem.to_string());
        }
        sets.iter()
            .filter(|(stem, (fits, sized, fresh))| {
                *fits && *sized && (*fresh || !self.passed.contains_key(*stem))
            })
            .map(|(stem, _)| stem.clone())
            .next()
    }

    // The set an unnamed RAR3 recovery volume's footer fits: a set of named
    // RAR 1.5 to 4.x volumes in the namespace, each of an index the
    // footer's data count reaches, none wider than the recovery volume, and
    // one at least as wide, its front a RAR 1.5 to 4.x volume's: RAR writes
    // every data volume but the last as wide as its recovery volumes. A
    // footer counts and sizes only, so this only binds the set: a rebuild
    // proves it (`proved`). The set proved stays bound; of the others that
    // fit, the first no ruling passed over, or with a whole volume more than
    // when one did (`passed`), as a set its table binds. One walk of the
    // namespace, as `described`.
    fn described_by_width(&self, namespace: &Namespace) -> Option<String> {
        let header = self.header()?;
        let width = *header.sizes.first()?;
        let mut sets: BTreeMap<String, (bool, bool, bool)> = BTreeMap::new();
        for member in namespace
            .members()
            .filter(|member| member.bound_to != Some(self.id))
        {
            let Some(volume) = naming::parse(&member.name) else {
                continue;
            };
            let stem = volume.stem();
            let front = namespace.first_bytes(member.id);
            let set = sets.entry(stem.to_owned()).or_insert((true, false, false));
            if volume.index() >= header.data_count
                || front.starts_with(check::RAR5_SIGN)
                || member.length.is_some_and(|length| length > width)
            {
                set.0 = false;
            }
            if member.length == Some(width) && front.starts_with(check::RAR4_SIGN) {
                set.1 = true;
            }
            if member.is_whole()
                && !self
                    .passed
                    .get(stem)
                    .is_some_and(|seen| seen.contains(&member.id))
            {
                set.2 = true;
            }
        }
        let fitting = |stem: &str| sets.get(stem).is_some_and(|set| set.0 && set.1);
        if let Some(stem) = self.bound_stem()
            && fitting(&stem)
            && self.proven.as_deref() == Some(&*stem)
        {
            return Some(stem.to_string());
        }
        sets.iter()
            .filter(|(stem, (fits, sized, fresh))| {
                *fits && *sized && (*fresh || !self.passed.contains_key(*stem))
            })
            .map(|(stem, _)| stem.clone())
            .next()
    }

    // The set the volumes bound are of, by the set's naming.
    fn bound_stem(&self) -> Option<Arc<str>> {
        self.reference_stem
            .get_or_init(|| {
                let reference = naming::parse(self.reference.as_deref()?)?;
                Some(Arc::from(reference.stem()))
            })
            .clone()
    }

    // Whether every recovery volume's own footer refutes it.
    fn footers_refute(&self) -> bool {
        let stem = self.bound_stem();
        self.revs.iter().all(|rev| rev.refutes(stem.as_ref()))
    }

    // A set its own footers refute lets its members go once each is in
    // whole, or, `quiet`, as they are.
    fn let_refuted_go(&self, quiet: bool, out: &mut Vec<Emit>) {
        if !self.revs.is_empty()
            && self.footers_refute()
            && (quiet || self.revs.iter().all(|rev| rev.closed))
        {
            out.push(Emit::Refuted);
        }
    }

    // Whether the volumes bound are the set the recovery volumes rebuild.
    // Their names prove it for a set they tie. A set bound by its table
    // alone is proved by a volume whose CRC32 is the one the table gives
    // at its place: as a ruling judged it, or as its articles' CRC32s fold
    // over it whole. An unnamed RAR3 recovery volume's set is proved only by
    // a volume it rebuilt (`proven`): its footer states no checksum of any.
    fn proved(&self, judged: &BTreeMap<u32, bool>) -> bool {
        if self.unnamed {
            return self.proven.is_some() && self.proven.as_deref() == self.bound_stem().as_deref();
        }
        if self.stem.is_some() || judged.values().any(|whole| *whole) {
            return true;
        }
        let Some(table) = self.header().and_then(Header::table) else {
            return false;
        };
        self.whole.iter().any(|index| {
            let at = *index as usize;
            let (Some(&member), Some(&size), Some(&crc)) = (
                self.bound.get(index),
                table.sizes.get(at),
                table.crcs.get(at),
            ) else {
                return false;
            };
            let fold = self.grid.fold(member, WHOLE, 0, ByteRange::new(0, size));
            crate::grid::verdict(fold, size, 0, crc) == SliceVerdict::Intact
        })
    }

    // What the last ruling judged, or nothing before one.
    fn judged(&self) -> &BTreeMap<u32, bool> {
        const NONE: &BTreeMap<u32, bool> = &BTreeMap::new();
        self.last.as_ref().map_or(NONE, |last| &last.judged)
    }

    // A set bound by its table that a ruling could not prove: the volumes
    // are another set's, and it covers none of them.
    fn refuted(&self) -> bool {
        self.stem.is_none() && self.ruling() == Some(Ruling::Reached(RepairOutcome::Unread))
    }

    // Whether a data volume of `length` bytes, read by `read`, is whole, the
    // one test of it: held to the checksum RAR keeps for it. A RAR5 set's
    // table states one for each volume; a RAR3 set's states none, and a RAR
    // 1.5 to 4.x volume states its own. `fold` is the grid's fold of every
    // byte that arrived, which speaks for the volume as it arrived; without
    // one, or where it says nothing, the volume is read back. `None` when the
    // set holds no checksum for the volume. `proof` holds a RAR 1.5 to 4.x
    // volume to the CRC32 its end-of-archive header states, and finds one
    // that states none not whole (`check::Volume::proves_rar4`).
    fn judge(
        header: Option<&Header>,
        (index, length, proof): (u32, u64, bool),
        fold: Option<Folded>,
        read: &mut check::Reader<'_>,
        buffer: &mut Vec<u8>,
    ) -> Option<bool> {
        let row = header.and_then(|header| {
            let at = index as usize;
            Some((*header.sizes.get(at)?, *header.crcs.get(at)?))
        });
        let mut volume = check::Volume::new(read, length, fold, buffer);
        match row {
            Some((size, crc)) => Some(volume.matches(size, crc)),
            None if proof => volume.proves_rar4(),
            None => volume.sound_rar4(),
        }
    }

    // How many of the set's data volumes are not judged whole.
    fn missing(&self, judged: &BTreeMap<u32, bool>) -> u64 {
        let sound = judged.values().filter(|whole| **whole).count() as u64;
        u64::from(self.slots()).saturating_sub(sound)
    }

    // Whether a restore run now would use the volume: whole in hand, and not
    // found unsound. A doubted one waits until nothing else can come.
    fn counted(rev: &Rev, coming: bool) -> bool {
        rev.usable()
            && match rev.standing {
                Standing::Unjudged | Standing::Sound => true,
                Standing::Doubted => !coming,
                Standing::Unsound => false,
            }
    }

    // How many data volumes the recovery volumes in hand cover, or with
    // `include_pending` those still to come too: one for each place, however
    // many copies of it there are.
    fn available(&self, include_pending: bool) -> u64 {
        let stem = self.bound_stem();
        let coming = !include_pending && self.coming();
        let mut seen = BTreeSet::new();
        self.revs
            .iter()
            .filter(|rev| {
                let pending = include_pending && !rev.closed && !rev.lost;
                (Self::counted(rev, coming) || pending) && rev.adds_place(stem.as_ref(), &mut seen)
            })
            .count() as u64
    }

    // The `short` volumes still to come that are fetched next, by index: the
    // ones that bring a place of their own first. A copy of one in hand or
    // already picked covers nothing more, so one is fetched only where the
    // others do not reach.
    fn picked(&self, short: u64) -> BTreeSet<usize> {
        let short = usize::try_from(short).unwrap_or(usize::MAX);
        if short == 0 {
            return BTreeSet::new();
        }
        let stem = self.bound_stem();
        let coming = self.coming();
        let mut seen = BTreeSet::new();
        for rev in self.revs.iter().filter(|rev| Self::counted(rev, coming)) {
            rev.adds_place(stem.as_ref(), &mut seen);
        }
        let (fresh, copies): (Vec<_>, Vec<_>) = self
            .revs
            .iter()
            .enumerate()
            .filter(|(_, rev)| !rev.closed && !rev.lost)
            .partition(|(_, rev)| rev.adds_place(stem.as_ref(), &mut seen));
        fresh
            .into_iter()
            .chain(copies)
            .take(short)
            .map(|(index, _)| index)
            .collect()
    }

    fn usable(&self) -> u64 {
        self.available(false)
    }

    fn coming(&self) -> bool {
        self.revs.iter().any(|rev| !rev.closed)
    }

    // The set's ruling on what was refused: a data volume a range of which
    // will never come needs a recovery volume of its own, so the set is
    // impossible once those outnumber the recovery volumes in hand and
    // still to come whole.
    fn refused_short(&self) -> Option<RepairOutcome> {
        let damaged = self
            .bound
            .values()
            .filter(|member| self.refused.contains(member))
            .count() as u64;
        if damaged == 0 {
            return None;
        }
        let reachable = self.available(true);
        (damaged > reachable).then_some(RepairOutcome::Impossible { damaged, reachable })
    }

    // Whether the volume has the checksum it states for its bytes, read
    // through once until more of them arrive. One that states none holds.
    fn holds(
        &mut self,
        stated: &Stated,
        volume: Held<VolumeIndex>,
        access: &mut dyn MemberAccess,
        budget: &Budget,
    ) -> bool {
        let rev = &mut self.revs[volume.from.0 as usize];
        match (rev.standing, stated.by) {
            (Standing::Unsound, _) => false,
            (Standing::Sound, _) | (_, StatedBy::Name) => true,
            (Standing::Unjudged | Standing::Doubted, StatedBy::Header | StatedBy::Footer) => {
                let sound = restore::sound(stated, volume, access, budget);
                rev.standing = match sound {
                    true => Standing::Sound,
                    false => Standing::Unsound,
                };
                sound
            }
        }
    }

    // Before a ruling on a set whose shape is not settled, and after a
    // restore that came to nothing: each recovery volume in hand not judged
    // yet is, by its own checksum, and one that fails it or states no place
    // in the set counts for nothing from now on. Whether any did: with none,
    // another restore would come to the same.
    fn discount(&mut self, access: &mut dyn MemberAccess, budget: &Budget) -> bool {
        let stem = self.bound_stem();
        let mut found = false;
        for index in 0..self.revs.len() {
            let rev = &mut self.revs[index];
            if !rev.usable() || rev.standing != Standing::Unjudged {
                continue;
            }
            let stated = rev
                .stated(stem.as_ref())
                .filter(|stated| stated.position < stated.rec_count);
            let holds = match (stated, rev.length) {
                (Some(stated), Some(length)) => {
                    let from = VolumeIndex(index as u32);
                    self.holds(&stated, Held { from, length }, access, budget)
                }
                (None, _) | (_, None) => {
                    rev.standing = Standing::Unsound;
                    false
                }
            };
            found |= !holds;
        }
        found
    }

    // A RAR 3.0 recovery volume states no checksum, so all there is to tell
    // of one is whether an article of it failed its own.
    fn doubt(&mut self, access: &dyn MemberAccess) {
        let stem = self.bound_stem();
        for (index, rev) in self.revs.iter_mut().enumerate() {
            let Some(length) = rev.length.filter(|_| rev.usable()) else {
                continue;
            };
            if rev.standing == Standing::Unsound
                || !matches!(rev.source(stem.as_ref()), Source::Name(Some(_)))
            {
                continue;
            }
            let whole = ByteRange::new(0, length);
            rev.standing = match access.volume_damaged(VolumeIndex(index as u32), whole) {
                true => Standing::Doubted,
                false => Standing::Unjudged,
            };
        }
    }

    // The set as the restore takes it, `missing` volumes short: the data
    // volumes that arrived whole and were not judged otherwise, and one
    // recovery volume in hand at each place: of several, the first that has
    // the checksum it states. `None` when they are no one set: a volume
    // bound past the set's count, or recovery volumes of sets of two shapes.
    fn set(
        &mut self,
        judged: &BTreeMap<u32, bool>,
        missing: u64,
        access: &mut dyn MemberAccess,
        budget: &Budget,
    ) -> Option<restore::Set> {
        let mut revs = self.placed();
        let first = match revs
            .iter()
            .find(|(stated, _)| stated.by == StatedBy::Header)
        {
            Some((first, _)) => {
                let first = *first;
                revs.retain(|(stated, _)| stated.by == StatedBy::Header);
                first
            }
            None => revs.first()?.0,
        };
        // A RAR3 footer whose CRC32 fails may count any set: the first that
        // holds, or that has none to fail, says which set it is, and one
        // that fails and says another is passed over.
        let mut shape = first;
        if revs.iter().any(|(stated, _)| !stated.same_set(&first)) {
            let holds: Vec<bool> = revs
                .iter()
                .map(|(stated, volume)| match stated.by {
                    StatedBy::Header | StatedBy::Name => true,
                    StatedBy::Footer => self.holds(stated, *volume, access, budget),
                })
                .collect();
            if let Some(at) = holds.iter().position(|holds| *holds) {
                shape = revs[at].0;
            }
            let mut foreign = false;
            let mut holds = holds.into_iter();
            revs.retain(|(stated, _)| {
                let same = stated.same_set(&shape);
                let held = holds.next() == Some(true);
                foreign |= !same && held;
                same && held
            });
            if foreign {
                return None;
            }
        }

        let mut data = vec![None; shape.data_count as usize];
        let mut longest = 0;
        for (index, &member) in &self.bound {
            let place = data.get_mut(*index as usize)?;
            let Some(length) = access.length(member) else {
                continue;
            };
            let sound = judged.get(index);
            if sound == Some(&true) {
                longest = longest.max(length);
            }
            let refuted = self.whole.contains(index) && sound == Some(&false);
            if !refuted && all_arrived(access, member, length) {
                *place = Some(Held {
                    from: member,
                    length,
                });
            }
        }

        let mut places: BTreeMap<u32, Vec<(Stated, Held<VolumeIndex>)>> = BTreeMap::new();
        for rev in revs {
            places.entry(rev.0.position).or_default().push(rev);
        }
        let mut chosen = Vec::new();
        for (position, copies) in places {
            let volume = match (shape.by, copies.as_slice()) {
                (_, [(_, only)]) => Some(*only),
                // RAR 3.0 wrote each as long as the longest data volume.
                (StatedBy::Name, _) => copies
                    .iter()
                    .map(|(_, volume)| *volume)
                    .min_by_key(|volume| (volume.length < longest, self.doubted(volume.from))),
                (StatedBy::Header | StatedBy::Footer, _) => copies
                    .iter()
                    .find(|(stated, volume)| self.holds(stated, *volume, access, budget))
                    .map(|(_, volume)| *volume),
            };
            chosen.extend(volume.map(|volume| (position, volume)));
        }
        // Doubted ones only as far as the others do not reach.
        let good = chosen
            .iter()
            .filter(|(_, volume)| !self.doubted(volume.from))
            .count() as u64;
        let mut room = missing.saturating_sub(good);
        let mut recovery = vec![None; shape.rec_count as usize];
        for (position, volume) in chosen {
            // A RAR 3.0 name may state a place past the set's last.
            let Some(place) = recovery.get_mut(position as usize) else {
                continue;
            };
            if self.doubted(volume.from) {
                if room == 0 {
                    continue;
                }
                room -= 1;
            }
            *place = Some(volume);
        }
        let sizes = match shape.by {
            StatedBy::Header => self.header().map_or_default(|header| header.sizes),
            StatedBy::Footer | StatedBy::Name => Vec::new(),
        };
        Some(restore::Set::new(data, recovery, sizes))
    }

    fn doubted(&self, volume: VolumeIndex) -> bool {
        self.revs[volume.0 as usize].standing == Standing::Doubted
    }

    // The recovery volumes in hand that state a place in the set and were
    // not found unsound, each with what it states.
    fn placed(&self) -> Vec<(Stated, Held<VolumeIndex>)> {
        let stem = self.bound_stem();
        self.revs
            .iter()
            .enumerate()
            .filter(|(_, rev)| rev.usable() && rev.standing != Standing::Unsound)
            .filter_map(|(index, rev)| {
                Some((
                    rev.stated(stem.as_ref())?,
                    Held {
                        from: VolumeIndex(index as u32),
                        length: rev.length?,
                    },
                ))
            })
            .collect()
    }

    // Each bound volume judged, then the set's ruling on as many as are not
    // whole. A volume the standing ruling judged keeps that judgment; one
    // that did not arrive whole is not whole, unread; the others are judged
    // from the grid's fold, read back only where it says nothing. A volume
    // the set holds no checksum for counts against it, so a set short of
    // one waits on its recovery volumes like any; once none can come, it
    // rules on nothing rather than short.
    // A set that covers no data volume rules on nothing: no member is whole
    // or short by it, whatever its recovery volumes say of a set.
    // A set whose shape its footers leave unsettled has the volumes in hand
    // judged before anything is counted by one.
    // Last, whether this ruling proved the set an unnamed recovery volume's
    // by a volume it rebuilt (`rebuild`).
    fn rule(
        &mut self,
        access: &mut dyn MemberAccess,
        budget: &Budget,
    ) -> (RepairOutcome, BTreeMap<u32, bool>, bool) {
        if self.bound.is_empty() {
            return (RepairOutcome::Unread, BTreeMap::new(), false);
        }
        let settled = self.unsettled() && {
            self.discount(access, budget);
            !self.unsettled() && self.usable() > 0
        };
        let header = self.header();
        let mut judged = self
            .last
            .as_ref()
            .map_or_default(|last| last.judged.clone());
        let mut buffer = Vec::new();
        let mut unjudged = false;
        for (&index, &member) in &self.bound {
            if judged.contains_key(&index) {
                continue;
            }
            let whole = match access.length(member) {
                Some(length) if self.whole.contains(&index) => {
                    let fold = self.grid.fold(member, WHOLE, 0, ByteRange::new(0, length));
                    let read = &mut |range, into: &mut Vec<u8>| access.read(member, range, into);
                    let at = (index, length, false);
                    Self::judge(header.as_ref(), at, fold, read, &mut buffer)
                }
                _ => Some(false),
            };
            match whole {
                Some(whole) => {
                    judged.insert(index, whole);
                }
                None => unjudged = true,
            }
        }
        // A set its table bound and no volume proves is another set's: it
        // rules on nothing. One this ruling proves first names the volumes
        // no member carries only now, and rules again once they are in. An
        // unnamed recovery volume's set is proved by the rebuild alone.
        if !self.unnamed {
            if !self.proved(&judged) {
                return (RepairOutcome::Unread, judged, false);
            }
            if !self.proved(self.judged()) && self.unbound() {
                return (RepairOutcome::Waiting, judged, false);
            }
        }
        // The volumes no member carries are named only once the shape is
        // settled (`absent`): the set rules again once they are in.
        if settled && self.unbound() {
            return (RepairOutcome::Waiting, judged, false);
        }
        let at = (unjudged, &mut buffer);
        let (outcome, proved) = self.rebuild(access, budget, &mut judged, at);
        (outcome, judged, proved)
    }

    // The ruling on what was judged, and the restore when it is due. Each
    // volume the restore rebuilt is judged again from the region it was set
    // aside in, as its member reads once the namespace takes it, and only a
    // whole one is kept: the ruling stands on the volumes' judgments, never
    // on what the restore wrote. A rebuilt byte the namespace refused fails
    // the repair, which is told apart from its ruling: the set rules nothing
    // then, and is due again.
    //
    // An unnamed recovery volume rules on nothing until its set is proved
    // (`proved`): a set it is not needed for, cannot rebuild, or whose
    // rebuilt volume does not prove whole by the CRC32 its end-of-archive
    // header states, is no set of it, and is passed over (`repair`). One it
    // rebuilt a volume of that proves whole is its set: the volume is
    // kept when a member is bound at its place, and otherwise the
    // ruling waits, so the set names the volumes no member carries
    // (`absent`) and rebuilds them into those once they are in. Each
    // rebuilt volume is judged again by that one proof. The second value
    // says whether this ruling proved the set.
    //
    // A restore that comes to nothing has each recovery volume in hand judged
    // by its own checksum, and the ones that fail count no more: the set is
    // restored again from the others in hand, waits for the ones still to
    // come, or is impossible. Each restore after the first follows one that
    // set at least one volume aside so, which is never used again, so a
    // ruling runs at most one restore for each bad volume and one more.
    fn rebuild(
        &mut self,
        access: &mut dyn MemberAccess,
        budget: &Budget,
        judged: &mut BTreeMap<u32, bool>,
        (mut unjudged, buffer): (bool, &mut Vec<u8>),
    ) -> (RepairOutcome, bool) {
        let unproved = self.unnamed && !self.proved(judged);
        let impossible = |missing: u64, usable: u64, unjudged: bool| {
            if unjudged || unproved {
                RepairOutcome::Unread
            } else {
                RepairOutcome::Impossible {
                    damaged: missing,
                    reachable: usable,
                }
            }
        };
        self.doubt(access);
        let mut said = 0;
        let (rebuilt, usable) = loop {
            // A volume set aside may be the one that counted the set.
            let missing = self.missing(judged);
            if missing == 0 {
                let clean = match unproved {
                    true => RepairOutcome::Unread,
                    false => RepairOutcome::Clean,
                };
                return (clean, false);
            }
            let usable = self.usable();
            if missing > usable {
                let short = if self.coming() {
                    RepairOutcome::Waiting
                } else {
                    impossible(missing, usable, unjudged)
                };
                return (short, false);
            }
            let restored = match self.set(judged, missing, access, budget) {
                // Its volumes were judged as they were chosen, and too few of
                // them hold.
                Some(_) if missing > self.usable() => continue,
                Some(set) => {
                    let writes = self.writes(&set, judged, access);
                    access.will_write(writes.saturating_sub(said));
                    said = said.max(writes);
                    restore::restore(&set, access, budget)
                }
                None => Err(Failed::Unrestorable),
            };
            match restored {
                Ok(rebuilt) => break (rebuilt, usable),
                Err(Failed::Unrestorable) if self.discount(access, budget) => {}
                Err(Failed::Unrestorable | Failed::Unkept) => {
                    return (impossible(missing, usable, unjudged), false);
                }
                Err(Failed::Refused) => return (RepairOutcome::Waiting, false),
            }
        };
        let header = self.header();
        let rebuilt: Vec<_> = rebuilt
            .into_iter()
            .map(|volume| {
                let read =
                    &mut |range, into: &mut Vec<u8>| access.read_aside(&volume.aside, range, into);
                let at = (volume.index, volume.length, self.unnamed);
                let whole = Self::judge(header.as_ref(), at, None, read, buffer);
                (volume, whole)
            })
            .collect();
        // An unproved set is proved only when every volume rebuilt proves
        // whole: nothing of it is written otherwise.
        if unproved && (rebuilt.is_empty() || rebuilt.iter().any(|(_, whole)| *whole != Some(true)))
        {
            return (RepairOutcome::Unread, false);
        }
        let mut written = 0;
        let mut unbound = false;
        for (volume, whole) in rebuilt {
            let Some(&member) = self.bound.get(&volume.index) else {
                unbound = true;
                continue;
            };
            match (whole, access.length(member)) {
                // As far as the member reaches: a RAR3 restore pads a volume
                // to the widest of its set.
                (Some(true), Some(length)) => {
                    access.keep_aside(volume.aside, member, volume.length.min(length));
                    judged.insert(volume.index, true);
                    written += 1;
                }
                (None, _) => unjudged = true,
                (Some(_), _) => {}
            }
        }
        let outcome = match self.missing(judged) {
            0 => RepairOutcome::Repaired { slices: written },
            // Proved by a volume no member carries yet: named now
            // (`absent`), and rebuilt into it once it is in.
            _ if unproved && unbound => RepairOutcome::Waiting,
            left if unproved && !unjudged => RepairOutcome::Impossible {
                damaged: left,
                reachable: usable,
            },
            left => impossible(left, usable, unjudged),
        };
        (outcome, unproved)
    }

    // What a restore writes in all: each volume it rebuilds, set aside, and
    // again as its member takes it while the repair's output still stands. A
    // volume no member is bound to is taken for as long as it is rebuilt.
    fn writes(
        &self,
        set: &restore::Set,
        judged: &BTreeMap<u32, bool>,
        access: &dyn MemberAccess,
    ) -> u64 {
        (0..self.slots())
            .filter(|index| judged.get(index) != Some(&true))
            .map(|index| {
                let aside = set.reach(index as usize);
                let member = self
                    .bound
                    .get(&index)
                    .and_then(|&member| access.length(member));
                aside.saturating_add(member.unwrap_or(aside).min(aside))
            })
            .fold(0, u64::saturating_add)
    }
}

impl Object for RarRecovery {
    fn kind(&self) -> Kind {
        Kind::RarRecovery
    }

    // A set every volume of which is refuted by its own footer is no RAR
    // recovery set: its members are the files they were posted as
    // (`Rev::refutes`). A footer that says nothing either way, or of which
    // a byte arrived damaged, refutes nothing. The set lets them go once
    // each is in whole (`wants` asks for what it had deferred), or once the
    // job is quiet.
    fn deliver(
        &mut self,
        delivery: Delivery<'_>,
        _: &mut dyn FnMut(&Placement, &mut Vec<u8>) -> bool,
        out: &mut Vec<Emit>,
    ) {
        let damaged = delivery.provenance.is_damaged();
        self.rev(delivery.volume)
            .take(delivery.offset, delivery.bytes, damaged);
        self.let_refuted_go(false, out);
    }

    // An unnamed recovery volume no rebuild proved of a set is the member it
    // was posted as: the job is quiet, and nothing more can prove it.
    fn quiet(&mut self, _standing: &dyn weaver_graph::Standing, out: &mut Vec<Emit>) {
        if self.unnamed && self.proven.is_none() {
            out.push(Emit::Refuted);
            return;
        }
        self.let_refuted_go(true, out);
    }

    fn sized(&mut self, volume: VolumeIndex, length: u64, _out: &mut Vec<Emit>) {
        self.rev(volume).length = Some(length);
    }

    fn volume_closed(&mut self, volume: VolumeIndex, out: &mut Vec<Emit>) {
        self.rev(volume).closed = true;
        self.let_refuted_go(false, out);
    }

    fn volume_lost(&mut self, volume: VolumeIndex, _range: ByteRange, _out: &mut Vec<Emit>) {
        self.rev(volume).lost = true;
    }

    fn wants(&self, out: &mut Vec<Seek>) {
        Recovery::wants(self, out);
    }

    fn pulled(&mut self, _seek: Seek, _pull: Pull, _out: &mut Vec<Emit>) {}

    // The volume stays in its member's own file, where the restore reads it.
    // The front and footer it copies out are in its facts, which a restart
    // keeps: it says nothing of the posted bytes.
    fn unposted(&mut self, _volume: VolumeIndex, _range: ByteRange) {}

    fn locate(&self, volume: VolumeIndex, range: ByteRange, out: &mut Vec<Placement>) {
        out.push(Placement::Envelope {
            envelope: volume.0,
            range,
        });
    }

    fn extent(&self, _member: MemberId, _range: ByteRange, _out: &mut Vec<Extent>) -> Located {
        Located::Never
    }

    fn envelope(&self, _envelope: u32, _range: ByteRange) -> Option<Bytes> {
        None
    }

    // Every recovery volume of the set this one covers, numbered as it
    // comes. The first is the one the object was built for. Bytes outrank
    // names: a front that signs another kind is that kind's, whatever its
    // name. A RAR5 front whose table is read joins the set whose table it
    // is, whatever its name, and no other; one that signs nothing, as a
    // RAR3 volume's does, is claimed by its name.
    fn claim(&mut self, name: &str, clean: weaver_graph::Clean<'_>, length: Option<u64>) -> Claim {
        let first_bytes = clean.front();
        if matches!(
            weaver_graph::signed(first_bytes, length),
            weaver_graph::Sniff::Object(kind) if kind != Kind::RarRecovery
        ) {
            return Claim::default();
        }
        let theirs = match header::rar5(first_bytes) {
            Read::Header(header) => header.table(),
            Read::Short(_) | Read::Not => None,
        };
        let ours = self.header().and_then(Header::table);
        let joins = match (theirs, ours) {
            (Some(theirs), Some(ours)) => theirs == ours,
            _ => {
                let rev =
                    first_bytes.starts_with(REV5_SIGN) || naming::recovery_stem(name).is_some();
                rev && self.stem.is_some() && naming::recovery_stem(name) == self.stem
            }
        };
        (joins && !self.revs.is_empty())
            .then_some(VolumeIndex(self.revs.len() as u32))
            .into_iter()
            .collect()
    }

    // The first volume says what ties the set together: its name, its
    // table, or, for one under no name whose front signs nothing, neither
    // (`unnamed`).
    fn bound(&mut self, volume: VolumeIndex, name: &str, front: &[u8], _length: Option<u64>) {
        let first = self.revs.iter().all(|rev| rev.name.is_empty());
        if self.stem.is_none() {
            self.stem = naming::recovery_stem(name);
        }
        if first
            && self.stem.is_none()
            && !front.is_empty()
            && !front.starts_with(REV5_SIGN)
            && matches!(header::rar5(front), Read::Not)
        {
            self.unnamed = true;
        }
        let rev = self.rev(volume);
        rev.name = name.to_owned();
        rev.sourced.take();
        rev.take(0, front, false);
    }

    fn renamed(&mut self, volume: VolumeIndex, name: &str, _out: &mut Vec<Emit>) {
        let rev = self.rev(volume);
        rev.name = name.to_owned();
        rev.sourced.take();
    }

    fn recovery(&self) -> Option<&dyn Recovery> {
        Some(self)
    }

    fn recovery_mut(&mut self) -> Option<&mut dyn Recovery> {
        Some(self)
    }

    fn facts(&self) -> Facts {
        Facts::of(Kind::RarRecovery, self)
    }
}

impl Recovery for RarRecovery {
    fn rebuilds(&self) -> bool {
        true
    }

    fn carried_inside(&self) -> bool {
        false
    }

    fn outgrows_recovery(&self) -> bool {
        false
    }

    // The data volumes the set's naming puts in the set, one member per
    // index; the first a name gives an index keeps it. The set is the one
    // with the longest name the first recovery volume's name covers: a set
    // called `set2` owns `set21.rev` ahead of one called `set`.
    fn bind(&mut self, namespace: &mut Namespace, renamed: &mut Vec<MemberId>) {
        self.newly.clear();
        let was_refuted = self.refuted();
        let Some(rev) = self.revs.first() else {
            return;
        };
        let stem = match self.stem {
            Some(_) => namespace
                .members()
                .filter(|member| member.bound_to != Some(self.id))
                .filter_map(|member| naming::parse(&member.name))
                .map(|volume| volume.stem().to_owned())
                .filter(|stem| naming::recovery_covers(&rev.name, stem))
                .max_by_key(String::len),
            None => self.described(namespace),
        };
        let mut bound = BTreeMap::new();
        let mut names = BTreeMap::new();
        for member in namespace
            .members()
            .filter(|member| member.bound_to != Some(self.id))
        {
            let Some(volume) =
                naming::parse(&member.name).filter(|name| Some(name.stem()) == stem.as_deref())
            else {
                continue;
            };
            // A volume posted twice is whole where either posting is: the
            // set binds a whole one when there is one.
            let taken = bound.get(&volume.index()).copied();
            if taken.is_none_or(|taken| {
                member.is_whole() && !namespace.get(taken).is_some_and(|held| held.is_whole())
            }) {
                if let Some(taken) = taken {
                    names.remove(&taken);
                }
                bound.insert(volume.index(), member.id);
                names.insert(member.id, member.name.clone());
            }
        }
        // A volume takes the size its table gives as any described member
        // does (`Namespace::take_described`). A RAR3 footer states no size,
        // only the width the volumes share, which a volume that reached less
        // may rightly fall short of: it only trims what was booked past it.
        let repaired = matches!(
            self.ruling(),
            Some(Ruling::Reached(RepairOutcome::Repaired { .. }))
        );
        let verified = matches!(
            self.outcome(),
            Some(RepairOutcome::Clean | RepairOutcome::Repaired { .. })
        );
        let stated = self.states_sizes();
        for (index, size) in self.described_sizes() {
            let Some(member) = bound.get(&index).copied() else {
                continue;
            };
            let settled = if stated {
                namespace.take_described(member, size, verified)
            } else {
                repaired && namespace.trim_booked(member, size)
            };
            if settled {
                renamed.push(member);
            }
        }
        let whole: BTreeSet<u32> = bound
            .iter()
            .filter(|(_, member)| {
                namespace
                    .get(**member)
                    .is_some_and(|record| record.is_whole())
            })
            .map(|(index, _)| *index)
            .collect();
        // A repair's acknowledged writes can only add whole volumes. A
        // loss takes back that proof even when the bound member IDs stand.
        let acknowledged_growth = repaired && self.whole.is_subset(&whole);
        if bound != self.bound || (whole != self.whole && !acknowledged_growth) {
            self.last = None;
        }
        // A volume no longer bound is fed nothing while it is not, so what
        // the grid holds of it would speak for bytes since replaced, a
        // repair's among them: it is forgotten, and a later bind folds it
        // from what is replayed then, reading back the rest.
        let kept: BTreeSet<MemberId> = bound.values().copied().collect();
        for member in self.bound.values() {
            if !kept.contains(member) {
                self.grid.forget(*member);
            }
        }
        let reference = names.values().next();
        if reference != self.reference.as_ref() {
            self.reference = reference.cloned();
            self.reference_stem.take();
            for rev in &mut self.revs {
                rev.sourced.take();
            }
        }
        self.refused_bound = names
            .keys()
            .filter(|member| self.refused.contains(member))
            .count() as u64;
        // What it covered as the bind began: nothing while refuted, else
        // the volumes it bound then, read only when the cover moved.
        let moved = bound != self.bound;
        let was: Option<BTreeSet<MemberId>> = (moved || was_refuted != self.refuted()).then(|| {
            if was_refuted {
                BTreeSet::new()
            } else {
                self.bound.values().copied().collect()
            }
        });
        if moved {
            self.bound = bound;
            self.bound_changes += 1;
        }
        if let Some(was) = was.filter(|_| !self.refuted()) {
            let now: BTreeSet<MemberId> = self.bound.values().copied().collect();
            self.newly.extend(
                now.difference(&was)
                    .filter_map(|member| Some((*member, namespace.get(*member)?.name.clone()))),
            );
        }
        self.names = names;
        self.whole = whole;
    }

    fn take_newly(&mut self, out: &mut Vec<(MemberId, String)>) {
        out.append(&mut self.newly);
    }

    // The data volumes the header counts that no member carries, named in
    // the set's own numbering, at the size the header gives.
    // A set bound by its table names none until it is proved: they would
    // be announced in another set's numbering. Nor does one whose shape
    // is not settled yet (`unsettled`).
    fn absent(&self, out: &mut Vec<(String, u64)>) {
        let (Some(header), Some(reference)) = (self.header(), self.reference.as_deref()) else {
            return;
        };
        if !self.proved(self.judged()) || self.unsettled() {
            return;
        }
        for (index, size) in header.sizes.iter().enumerate() {
            let index = index as u32;
            if self.bound.contains_key(&index) {
                continue;
            }
            if let Some(name) = naming::sibling(reference, index) {
                out.push((name, *size));
            }
        }
    }

    fn covers(&self, member: MemberId) -> bool {
        !self.refuted() && self.bound.values().any(|bound| *bound == member)
    }

    fn covers_some(&self) -> bool {
        !self.refuted() && !self.bound.is_empty()
    }

    fn covers_any_of(&self, namespace: &Namespace) -> bool {
        !self.refuted() && self.bound.values().any(|member| namespace.lists(*member))
    }

    fn covered_members(&self, out: &mut Vec<MemberId>) {
        if self.refuted() {
            return;
        }
        let mut listed: Vec<MemberId> = self.bound.values().copied().collect();
        listed.sort_unstable();
        listed.dedup();
        out.extend(listed);
    }

    // `bound` and whether the set is refuted are all `covers` reads: each
    // change of `bound` raises its count, and refuted adds one.
    fn coverage_version(&self) -> u64 {
        self.bound_changes * 2 + u64::from(self.refuted())
    }

    // A set that binds no data volume has yet to learn what it describes:
    // its name or its table ties it to none of the volumes in, so it rules
    // once every other member is, on nothing it covers.
    fn undescribed(&self) -> bool {
        self.bound.is_empty()
    }

    // A record or another set can repair a data volume after this set
    // found it unusable. Rule again on the new bytes, while preserving a
    // successful ruling when our own repair is written back. Every segment
    // is folded on the member's grid, which a ruling judges the volume by.
    fn feed(&mut self, member: MemberId, segments: &[Segment]) {
        self.grid.offer_all(member, WHOLE, segments);
        if self.covers(member)
            && segments
                .iter()
                .any(|segment| segment.verified && !segment.range.is_empty())
            && matches!(
                self.ruling(),
                Some(Ruling::Short { .. } | Ruling::Reached(RepairOutcome::Impossible { .. }))
            )
        {
            self.last = None;
        }
    }

    // One slice per volume: intact once a ruling found it whole, or found
    // the set whole or rebuilt.
    fn verdicts(&self, member: MemberId, out: &mut Vec<SliceVerdict>) {
        let Some((index, _)) = self.bound.iter().find(|(_, bound)| **bound == member) else {
            return;
        };
        let sound = self
            .last
            .as_ref()
            .is_some_and(|last| last.judged.get(index) == Some(&true));
        out.push(match self.outcome() {
            _ if sound => SliceVerdict::Intact,
            Some(RepairOutcome::Clean | RepairOutcome::Repaired { .. }) => SliceVerdict::Intact,
            Some(RepairOutcome::Impossible { .. }) => SliceVerdict::Damaged,
            Some(RepairOutcome::Waiting | RepairOutcome::Unread) | None => SliceVerdict::Unknown,
        });
    }

    // A recovery volume is spent whole. Once its front is in, the rest
    // waits deferred (what is in hand of it the root leaves be) until the
    // set comes up short, and then as many volumes as the set is short of
    // are wanted whole, those of a new row first. Before the set has ruled,
    // each bound data volume a range of which was refused is missing for
    // good and needs a recovery volume of its own: as many are wanted then,
    // while the set can still reach them, so its first ruling finds them in
    // hand. Nothing of the deferral is kept: the same ruling says it again
    // on every round, after a restart too.
    fn wants(&self, out: &mut Vec<Seek>) {
        let short = match self.ruling() {
            Some(Ruling::Short { needed }) => needed.saturating_sub(self.usable()),
            None if self.refused_bound > 0 => {
                let reachable = self.available(true);
                if self.refused_bound <= reachable {
                    self.refused_bound.saturating_sub(self.usable())
                } else {
                    0
                }
            }
            Some(Ruling::Reached(_)) | None => 0,
        };
        // A set its own footers refute is the files it was posted as: what
        // of them was deferred is wanted now, so each is whole when it is
        // given back.
        let refuted = self.footers_refute();
        let stem = self.bound_stem();
        let picked = self.picked(short);
        for (index, rev) in self.revs.iter().enumerate() {
            let volume = VolumeIndex(index as u32);
            if rev.closed {
                continue;
            }
            if refuted || picked.contains(&index) {
                out.push(Seek::recovery(
                    volume,
                    ByteRange::new(0, u64::MAX),
                    Weight::FIRST,
                ));
                continue;
            }
            // An unnamed one is fetched as the member it may yet be: nothing
            // of it waits.
            if rev.front.is_empty() || self.unnamed {
                continue;
            }
            let end = match rev.footer_wanted(stem.as_ref()) {
                Some(start) => {
                    out.push(Seek::recovery(
                        volume,
                        ByteRange::new(start, start + RAR3_FOOTER as u64),
                        Weight::FIRST,
                    ));
                    start
                }
                None => u64::MAX,
            };
            out.push(Seek::deferred(volume, ByteRange::new(0, end)));
        }
    }

    // Kept for every member of the namespace, bound or not: a bind later
    // counts what was refused before.
    fn refused(&mut self, member: MemberId, _range: ByteRange) {
        if self.refused.insert(member) && self.names.contains_key(&member) {
            self.refused_bound += 1;
        }
    }

    fn repair(&mut self, access: &mut dyn MemberAccess, budget: Budget) -> RepairOutcome {
        if let Some(short) = self.refused_short() {
            return short;
        }
        let (outcome, judged, proved) = self.rule(access, &budget);
        if proved {
            self.proven = self.bound_stem().map(|stem| stem.to_string());
        }
        // A set its table or its width bound that the ruling could not
        // prove is passed over, on the volumes whole now, for the next that
        // fits. An unnamed recovery volume still to come has not ruled.
        if self.stem.is_none()
            && !self.bound.is_empty()
            && !self.proved(&judged)
            && (!self.unnamed || outcome == RepairOutcome::Unread)
            && let Some(stem) = self.bound_stem()
        {
            let whole = self
                .whole
                .iter()
                .filter_map(|index| self.bound.get(index).copied())
                .collect();
            self.passed.insert(stem.to_string(), whole);
        }
        let ruling = match outcome {
            RepairOutcome::Waiting => Ruling::Short {
                needed: self.missing(&judged),
            },
            reached => Ruling::Reached(reached),
        };
        self.last = Some(Last { ruling, judged });
        outcome
    }

    // A recovery volume is spent whole, so one is in hand once it closes
    // unlost; a wait is over once as many are as it needs, or none more
    // can come.
    fn outcome(&self) -> Option<RepairOutcome> {
        if let Some(short) = self.refused_short() {
            return Some(short);
        }
        match self.ruling()? {
            Ruling::Reached(outcome) => Some(outcome),
            Ruling::Short { needed } => {
                (self.usable() < needed && self.coming()).then_some(RepairOutcome::Waiting)
            }
        }
    }
}
