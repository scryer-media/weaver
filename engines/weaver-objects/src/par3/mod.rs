// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The PAR3 object. Same shape as the PAR2 one: built over the first .par3
// member, it claims the others as further volumes, and the namespace keeps
// every volume's bytes in the member's own file.
//
// A PAR3 block is checked by a BLAKE3 fingerprint, not a CRC32, so the
// segment checksums fold into nothing it can compare. Its bound members'
// articles are hashed as they are decoded instead (`hashing`), and it reads
// back only the extents they left unknown. It keeps the
// front of each volume to learn early which members it describes, and reads
// every arrived run of each volume back when it repairs, a piece at a time,
// leaving its data and recovery blocks where they lie until the rebuild
// spends them. Only packets that lie wholly in a volume's readable ranges
// count: one a hole cuts is dropped, and the scan carries on past it.
//
// A member binds to a described file by its path or bare name, or, when no
// described name answers to it, by its bytes: the repair reads it back and
// identifies it, and the next bind gives it the described name. A described
// file no member is is announced absent, and the repair writes it whole.

mod columns;
pub(crate) mod facts;
mod hashing;
mod identity;
mod rebuild;
mod volumes;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use par3_rs::layout::{BlockLayout, FileLayout};
use par3_rs::runtime::ExecutionOptions;
use par3_rs::{
    ChunkDescription, Fingerprint, HEADER_SIZE, MAGIC, Packet, PacketBody, PacketHeader,
    PacketType, Par3File, Par3Set, ScanLimits,
};
use serde::{Deserialize, Serialize};
use weaver_graph::recovery::{MemberAccess, RepairOutcome, SetRuling, Unbound, UnboundReason};
use weaver_graph::{
    ByteRange, Claim, Coverage, Delivery, Emit, Extent, Kind, Located, Member, MemberId, Namespace,
    Object, ObjectId, Placement, Pull, Recovery, Seek, Segment, SliceVerdict, VolumeIndex, Weight,
};

use crate::elimination::{self, Length};
use crate::par2::combine;
use crate::past_hole::{Packets, Searched, Searches};
use crate::recovery_volume::{self, Refusal, Shown};

// How much of each volume's front is kept to read the index from. An index
// file is metadata only; a recovery volume repeats it ahead of its blocks.
const FRONT_CAP: usize = 1024 * 1024;
// What one job may carry.
const MAX_CARRIERS: usize = 4096;
const MAX_SETS: usize = 256;
// What one repair's decoder may hold when the owner grants it no memory:
// half the allowance a job has when the host's memory is unknown.
const REPAIR_MEMORY_LIMIT: u64 = 128 << 20;

// A set's ruling and the members its files were bound to when it ruled.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Settled {
    members: Vec<Option<MemberId>>,
    slice_size: u64,
    blocks_reachable: u64,
    damaged_slices: u64,
    outcome: RepairOutcome,
    // Ruled clean on another set's word that every bound member is clean,
    // reading none back.
    vouched: bool,
}

impl Settled {
    // A PAR3 ruling reads every bound member back, unless another set
    // vouched for them all.
    fn ruling(&self, id: &str) -> SetRuling {
        SetRuling {
            id: id.to_owned(),
            slice_size: self.slice_size,
            blocks_reachable: self.blocks_reachable,
            damaged_slices: self.damaged_slices,
            outcome: Some(self.outcome),
            read: !self.vouched,
            name: None,
        }
    }
}

// What the last repair came to: the verdict it reached, or that it came up
// short with so many volumes closed. A repair spends recovery by reading the
// volumes back, so what it waits for is in hand once another closes. One
// that read no set whole found what describes the files in bytes not yet
// read: it waits, as a short one does, on the volume that may describe them
// while damage shows, and otherwise checked nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Ruling {
    Reached(RepairOutcome),
    Short { closed: usize },
    Undescribed { closed: usize, waiting: bool },
}

#[derive(Debug, Default)]
struct Volume {
    front: Vec<u8>,
    arrived: Coverage,
    closed: bool,
    // The rows the volume's name says it carries. A volume is cut and named
    // by row, one recovery block of each cohort of its set, so it brings
    // this many blocks to every cohort; a set of one cohort has a block a
    // row.
    named_rows: Option<u64>,
    // The name it was bound under, which a later volume of the set continues.
    name: Option<String>,
    // How many times what its front reads as has changed.
    changes: u64,
    // How many times what arrived of it has changed: a scan of its spans
    // kept stands while this does.
    held: u64,
}

impl Volume {
    // The packets the readable spans of the kept front hold, in order.
    fn front_packets(&self) -> Vec<Packet> {
        let mut packets = Vec::new();
        for span in readable(&self.arrived) {
            let end = span.end.min(self.front.len() as u64);
            if let Some(bytes) = usize::try_from(span.start)
                .ok()
                .and_then(|start| self.front.get(start..end as usize))
            {
                scan(bytes, &mut packets);
            }
        }
        packets
    }

    // Whether the volume shows it carries recovery blocks: its packets,
    // header by header from its start through what arrived of its front,
    // reach a recovery packet, or its name says it carries some and its
    // front holds a packet. A recovery volume repeats the index ahead of
    // its blocks, so its first article may hold only index packets. A
    // volume whose start never came was taken by a whole packet of the set
    // past that hole whose hash passed, or by its name: its front says
    // nothing of what it carries, and a packet past the hole may run past
    // what of it is kept, as a recovery block does. It may carry blocks
    // until the repair reads it.
    fn shows_recovery(&self) -> bool {
        let Some(first) = readable(&self.arrived).into_iter().next() else {
            return false;
        };
        if first.start != 0 {
            return true;
        }
        let end = first.end.min(self.front.len() as u64);
        let mut at = 0u64;
        while at.saturating_add(HEADER_SIZE as u64) <= end {
            let Ok(header) = PacketHeader::parse(&self.front[at as usize..end as usize], at) else {
                return false;
            };
            if matches!(
                header.packet_type,
                PacketType::RecoveryData | PacketType::RecoveryExternalData
            ) {
                return true;
            }
            at = at.saturating_add(header.length);
        }
        at > 0 && self.named_rows.unwrap_or(0) > 0
    }
}

// A member that may be a described file no member carries: no described
// name answers to it, and its length fits that file's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Unnamed {
    // Exact once any byte of it arrived checked; otherwise only the bound
    // its post's encoded size sets, as a PAR2 member's is.
    length: u64,
    intact: bool,
    complete: bool,
}

impl Unnamed {
    fn of(member: &Member) -> Option<Self> {
        Some(Self {
            length: member.length?,
            intact: member
                .coverage
                .runs()
                .any(|run| run.provenance.is_verified()),
            complete: member.is_complete(),
        })
    }

    // What is known of its length: exact once a byte of it checked.
    fn bound(self) -> Length {
        if self.intact {
            Length::Exact(self.length)
        } else {
            Length::AtMost(self.length)
        }
    }
}

// What a group of unnamed members could be by length: the exact lengths
// of those with a checked byte, and the longest bound of the rest. Any of
// them fits a file exactly when the group does.
#[derive(Debug, Default)]
struct Fitting {
    exact: BTreeSet<u64>,
    at_most: Option<u64>,
}

impl Fitting {
    fn add(&mut self, unnamed: Unnamed) {
        match unnamed.bound() {
            Length::Exact(length) => {
                self.exact.insert(length);
            }
            Length::AtMost(bound) => {
                self.at_most = Some(self.at_most.map_or(bound, |was| was.max(bound)));
            }
        }
    }

    // Whether any member of the group could be a described file of `long`.
    fn fits(&self, long: u64) -> bool {
        self.exact.contains(&long) || self.at_most.is_some_and(|bound| long <= bound)
    }
}

// The lengths of a group of described files. A member fits one of them
// exactly when it fits the group.
#[derive(Debug, Default)]
struct Lengths(BTreeSet<u64>);

impl Lengths {
    fn fitted_by(&self, unnamed: Unnamed) -> bool {
        match unnamed.bound() {
            Length::Exact(length) => self.0.contains(&length),
            Length::AtMost(bound) => self.0.range(..=bound).next().is_some(),
        }
    }
}

// Of `files`, each described path and size in order, those `missing` says
// no member carries or is bound to and no unnamed member may yet turn out
// to be, onto `out` once each. An unnamed member a readback identified may
// be only that file; one not identified may be any it fits. Each file and
// each unnamed member is looked at a bounded number of times, each look
// counted in `work`.
fn absent<'f>(
    files: impl Iterator<Item = (&'f str, u64)>,
    (unnamed, identified): (&BTreeMap<MemberId, Unnamed>, &BTreeMap<MemberId, String>),
    missing: impl Fn(&str) -> bool,
    out: &mut Vec<(String, u64)>,
    work: &mut u64,
) {
    let mut anything = Fitting::default();
    let mut only: BTreeMap<&str, Fitting> = BTreeMap::new();
    for (member, unnamed) in unnamed {
        *work += 1;
        match identified.get(member) {
            None => anything.add(*unnamed),
            Some(path) => only.entry(path).or_default().add(*unnamed),
        }
    }
    let mut listed: BTreeSet<(String, u64)> = out.iter().cloned().collect();
    for (path, size) in files {
        *work += 1;
        let maybe = anything.fits(size) || only.get(path).is_some_and(|group| group.fits(size));
        if missing(path) && !maybe {
            let named = (path.to_owned(), size);
            if !listed.contains(&named) {
                listed.insert(named.clone());
                out.push(named);
            }
        }
    }
}

// A described file as binding by name sees it.
#[derive(Clone, Copy, Debug)]
struct Described<'f> {
    path: &'f str,
    name: &'f str,
    size: u64,
}

impl<'f> Described<'f> {
    fn of(file: &'f par3_rs::Par3File) -> Self {
        Self {
            path: file.path(),
            name: file.name(),
            size: file.size(),
        }
    }
}

// The members' names, each with the first member that carries it and how
// many do. A described file is answered to by the members carrying its
// path or its bare name.
struct Names<'n>(BTreeMap<&'n str, (MemberId, usize)>);

impl<'n> Names<'n> {
    fn of(members: impl Iterator<Item = (&'n str, MemberId)>, work: &mut u64) -> Self {
        let mut names: BTreeMap<&'n str, (MemberId, usize)> = BTreeMap::new();
        for (name, member) in members {
            *work += 1;
            names.entry(name).or_insert((member, 0)).1 += 1;
        }
        Self(names)
    }

    // The names the file answers to that members carry, each once. Its bare
    // name counts only when `by_bare`, that is when no other described path
    // answers to that name too.
    fn answering(
        &self,
        file: Described<'_>,
        by_bare: bool,
    ) -> impl Iterator<Item = (MemberId, usize)> {
        let path = self.0.get(file.path);
        let name = (by_bare && file.name != file.path)
            .then(|| self.0.get(file.name))
            .flatten();
        path.into_iter().chain(name).copied()
    }

    // The one member that answers to the file, when only one does.
    fn only(&self, file: Described<'_>, by_bare: bool) -> Option<MemberId> {
        let mut answering = self.answering(file, by_bare);
        match (answering.next(), answering.next()) {
            (Some((member, 1)), None) => Some(member),
            _ => None,
        }
    }

    // Whether any member answers to the file.
    fn carried(&self, file: Described<'_>, by_bare: bool) -> bool {
        self.answering(file, by_bare).next().is_some()
    }
}

// Each path and bare name of the described files, with the first path it
// answers to and whether it answers to more than one. A bare name shared by
// files in several folders, or equal to another file's path, answers to
// more than one.
struct Answers<'f>(BTreeMap<&'f str, (&'f str, bool)>);

impl<'f> Answers<'f> {
    fn of(files: &[Described<'f>], work: &mut u64) -> Self {
        let mut answers: BTreeMap<&'f str, (&'f str, bool)> = BTreeMap::new();
        for &file in files {
            *work += 1;
            let bare = (file.name != file.path).then_some(file.name);
            for key in std::iter::once(file.path).chain(bare) {
                let (first, many) = answers.entry(key).or_insert((file.path, false));
                *many |= *first != file.path;
            }
        }
        Self(answers)
    }

    // Whether the name answers to exactly one described path.
    fn one(&self, name: &str) -> bool {
        self.0.get(name).is_some_and(|(_, many)| !many)
    }
}

// What the members' names say of the described files.
struct ByName<'f> {
    // Each path exactly one member answers to, and that member.
    bound: BTreeMap<String, MemberId>,
    // Every described path, and whether a member answers to it.
    described: BTreeMap<String, bool>,
    // The members no described file answers to whose length fits a file
    // none does.
    unnamed: BTreeMap<MemberId, Unnamed>,
    // The length of each described path, as the first file of it says.
    lengths: BTreeMap<&'f str, u64>,
}

// Binding by name over `files`, every file the sets describe in order, and
// `others`, the namespace's members the object does not own. Each file and
// each member is looked at a bounded number of times, each look counted in
// `work`.
fn by_name<'f, 'm, I>(files: &[Described<'f>], others: impl Fn() -> I, work: &mut u64) -> ByName<'f>
where
    I: Iterator<Item = &'m Member>,
{
    let names = Names::of(
        others().map(|member| (member.name.as_str(), member.id)),
        work,
    );
    let answers = Answers::of(files, work);
    let mut bound = BTreeMap::new();
    let mut described = BTreeMap::new();
    // Every path, and every bare name that answers to one path only, and the
    // length of each path. A member under a bare name that answers to
    // several paths is bound by neither; its content says which it is.
    let mut answered: BTreeSet<&str> = BTreeSet::new();
    let mut lengths: BTreeMap<&'f str, u64> = BTreeMap::new();
    for &file in files {
        *work += 1;
        let by_bare = answers.one(file.name);
        if let Some(member) = names.only(file, by_bare) {
            bound.insert(file.path.to_owned(), member);
        }
        described.insert(file.path.to_owned(), names.carried(file, by_bare));
        answered.insert(file.path);
        if by_bare {
            answered.insert(file.name);
        }
        lengths.entry(file.path).or_insert(file.size);
    }
    // The lengths of the files no member answers to.
    let free = Lengths(
        files
            .iter()
            .filter(|file| described.get(file.path) == Some(&false))
            .map(|file| file.size)
            .collect(),
    );
    let unnamed = others()
        .filter(|member| {
            *work += 1;
            !answered.contains(member.name.as_str())
        })
        .filter_map(|member| {
            Some((
                member.id,
                Unnamed::of(member).filter(|u| free.fitted_by(*u))?,
            ))
        })
        .collect();
    ByName {
        bound,
        described,
        unnamed,
        lengths,
    }
}

// The free files the members with no intact byte are by elimination, each
// with the member it is: longest file first, each free file no member is
// takes the member it fits most tightly, once the files those members could
// be are no more than they are.
fn by_elimination(
    free: &[(String, u64)],
    blank: &[(MemberId, Unnamed)],
    work: &mut u64,
) -> Vec<(String, MemberId)> {
    let unnamed = blank
        .iter()
        .map(|(member, unnamed)| (*member, unnamed.bound()))
        .collect();
    elimination::by_elimination(free, unnamed, work)
}

pub struct Par3 {
    id: ObjectId,
    volumes: Vec<Volume>,
    // Described paths and the member each is bound to.
    bound: BTreeMap<String, MemberId>,
    // The members `bound` names, each once.
    covered: BTreeSet<MemberId>,
    // Raised each time `covered` changes: what `coverage_version` says.
    covered_changes: u64,
    // The members the last bind came to cover, by their names then, until
    // taken.
    newly: Vec<(MemberId, String)>,
    // Members that may be a free described file. Those complete are what a
    // repair reads back to identify.
    unnamed: BTreeMap<MemberId, Unnamed>,
    // Every described path, and whether a member carries its name: only a
    // path none carries binds by content.
    described: BTreeMap<String, bool>,
    // The described path a readback identified each unnamed member as.
    identified: BTreeMap<MemberId, String>,
    // The rows the last repair still lacked while it waited, summed over
    // its waiting sets: for each, its lost blocks past the recovery blocks
    // in hand in its thinnest cohort, as if every lost block lay there. A
    // repair counts the lost blocks but not their cohorts.
    needed: u64,
    // What the last repair came to, for the members bound then.
    last: Option<Ruling>,
    // Each set as the last repair ruled it.
    ruled: Vec<SetRuling>,
    // Each set a repair settled, by its id: what it ruled and the members
    // its files were bound to then. The ruling stands while they are; only
    // a set that waited or could not rebuild is tried again.
    settled: BTreeMap<String, Settled>,
    // Bounded, transient evidence for unchanged accepted replay. A restore
    // with no evidence revalidates its cached ruling on the first feed.
    input: crate::grid::Grid,
    // The repair's decoder allowance when the owner grants it none.
    memory_limit: u64,
    // The namespace's damage as the object was shown it, and the whole
    // blocks of bound files its refusals touch, counted again whenever
    // either changes.
    shown: Shown,
    refused_blocks: u64,
    // The rows those blocks need: for each set, the most of them one of its
    // cohorts holds, summed over the sets.
    refused_rows: u64,
    // The most cohorts a set counted then deals its blocks round, at least
    // one: the blocks a row of the volumes brings.
    cohorts: u64,
    // What the kept fronts were last read as.
    fronts: Mutex<Fronts>,
    // How many sets the kept fronts described when a volume last closed: a
    // volume past a lost front that no set could place before may hold a
    // packet of one found since.
    known_sets: usize,
    // What each volume offered past a lost front has shown so far of a
    // packet of these sets. Not kept across a restart: the bytes past the
    // hole are offered again.
    searches: Searches<par3_rs::FingerprintHasher>,
    // What the last repair's read of the volumes found, for the next to
    // scan only the volumes that changed since. Not kept across a restart.
    // Let go once a read finds every set settled: see `quiet`.
    scans: volumes::Scans,
    // The last read, when it found every set settled: what the volumes held
    // then, and each set it described. While they hold the same, a repair
    // rules from `settled` without reading them. Not kept across a restart.
    quiet: Option<Quiet>,
    // The bound members' extents checked as their articles are decoded.
    // Not kept across a restart.
    hashers: hashing::Hashers,
    // Bound paths whose member changed since the hashers last took them.
    hashing_paths: BTreeSet<String>,
}

// A read that found every set settled: each readable volume as `repaired`
// lists it, and each set by its id with its described paths, in the order
// the read described them.
struct Quiet {
    held: Vec<(VolumeIndex, u64, Vec<ByteRange>)>,
    sets: Vec<(String, Vec<String>)>,
}

// The packets each volume's kept front held when it was last scanned, and
// the sets they all described, each with the changes of the fronts it was
// read at.
#[derive(Default)]
struct Fronts {
    packets: Vec<Option<(u64, Vec<Packet>)>>,
    sets: Option<(Vec<u64>, Arc<Vec<Par3Set>>)>,
    // How many fronts were scanned.
    scans: u64,
}

impl Par3 {
    // A repair's workspace: what it was granted, or the object's own
    // allowance when it was granted none, as PAR2 sizes its own.
    fn workspace(&self, budget: &weaver_graph::Budget) -> u64 {
        budget.memory_or(self.memory_limit)
    }

    pub fn new(id: ObjectId) -> Self {
        Self {
            id,
            volumes: Vec::new(),
            bound: BTreeMap::new(),
            covered: BTreeSet::new(),
            covered_changes: 0,
            newly: Vec::new(),
            unnamed: BTreeMap::new(),
            described: BTreeMap::new(),
            identified: BTreeMap::new(),
            needed: 0,
            last: None,
            ruled: Vec::new(),
            settled: BTreeMap::new(),
            input: crate::grid::Grid::default(),
            memory_limit: REPAIR_MEMORY_LIMIT,
            shown: Shown::default(),
            refused_blocks: 0,
            refused_rows: 0,
            cohorts: 1,
            fronts: Mutex::new(Fronts::default()),
            known_sets: 0,
            searches: Searches::default(),
            scans: volumes::Scans::default(),
            quiet: None,
            hashers: hashing::Hashers::default(),
            hashing_paths: BTreeSet::new(),
        }
    }

    // The described paths and the members they are bound to, with the
    // members they name.
    // What it covered before, when that changed.
    fn set_bound(&mut self, bound: BTreeMap<String, MemberId>) -> Option<BTreeSet<MemberId>> {
        let covered: BTreeSet<MemberId> = bound.values().copied().collect();
        // The paths whose member changed, for the hashers.
        for (path, member) in &bound {
            if self.bound.get(path) != Some(member) {
                self.hashing_paths.insert(path.clone());
            }
        }
        for path in self.bound.keys() {
            if !bound.contains_key(path) {
                self.hashing_paths.insert(path.clone());
            }
        }
        self.bound = bound;
        if covered != self.covered {
            self.covered_changes += 1;
            return Some(std::mem::replace(&mut self.covered, covered));
        }
        None
    }

    fn volume(&mut self, index: VolumeIndex) -> &mut Volume {
        let at = index.0 as usize;
        if self.volumes.len() <= at {
            self.volumes.resize_with(at + 1, Volume::default);
        }
        &mut self.volumes[at]
    }

    // The sets as far as the readable spans of the kept fronts describe them.
    // Only a front that changed since it was last read is scanned again.
    fn front_sets(&self) -> Arc<Vec<Par3Set>> {
        let mut fronts = self.fronts.lock().unwrap_or_else(PoisonError::into_inner);
        let changes: Vec<u64> = self.volumes.iter().map(|volume| volume.changes).collect();
        if let Some((at, sets)) = &fronts.sets
            && *at == changes
        {
            return Arc::clone(sets);
        }
        let Fronts { packets, scans, .. } = &mut *fronts;
        packets.resize_with(self.volumes.len(), || None);
        let mut all = Vec::new();
        for (volume, kept) in self.volumes.iter().zip(packets.iter_mut()) {
            let found = match kept {
                Some((at, found)) if *at == volume.changes => found,
                _ => {
                    *scans += 1;
                    &kept.insert((volume.changes, volume.front_packets())).1
                }
            };
            all.extend(found.iter().cloned());
        }
        let sets = Arc::new(sets(all));
        fronts.sets = Some((changes, Arc::clone(&sets)));
        sets
    }

    fn coming(&self) -> bool {
        self.volumes.iter().any(|volume| !volume.closed)
    }

    // The input blocks whose whole-block extents in the bound files a
    // refused range touches, each once. A file's last, partial block may be
    // packed with another file's, so it is left out: the count never runs
    // ahead of the blocks really lost. Nor is a block whose fingerprint a
    // whole block of a bound file nothing refused carries: equal
    // fingerprints are equal bytes, and the rebuild copies them.
    // Counted by cohort as well: a block of index `i` is in cohort `i` round
    // the set's cohorts, and only recovery of its own cohort rebuilds it.
    fn count_refused(&mut self, sets: &[Par3Set]) {
        let mut blocks = 0u64;
        let mut rows = 0u64;
        self.cohorts = sets.iter().map(cohorts).max().unwrap_or(1);
        for set in sets {
            let size = set.block_size();
            if size == 0 {
                continue;
            }
            let refused = |member: &MemberId, range: ByteRange| {
                self.shown.refusals.get(member).is_some_and(|ranges| {
                    ranges
                        .iter()
                        .any(|refused| refused.intersect(range).is_some_and(|at| !at.is_empty()))
                })
            };
            let fingerprint = |index: u64| set.block_checksum(index).map(|sum| sum.fingerprint);
            let (lost, kept): (Vec<_>, Vec<_>) = set
                .files()
                .iter()
                .filter_map(|file| Some((self.bound.get(file.path())?, file)))
                .flat_map(|(member, file)| {
                    whole_blocks(file, size).map(move |(range, index)| (member, range, index))
                })
                .partition(|(member, range, _)| refused(member, *range));
            if lost.is_empty() {
                continue;
            }
            let held: BTreeSet<Fingerprint> = kept
                .iter()
                .filter_map(|(_, _, index)| fingerprint(*index))
                .collect();
            let lost: BTreeSet<u64> = lost
                .iter()
                .map(|(_, _, index)| *index)
                .filter(|index| fingerprint(*index).is_none_or(|sum| !held.contains(&sum)))
                .collect();
            blocks += lost.len() as u64;
            rows += most_in_a_cohort(lost.iter().copied(), cohorts(set));
        }
        self.refused_blocks = blocks;
        self.refused_rows = rows;
    }

    // The rows the volumes can still bring, by what their names say: so
    // many blocks to every cohort. A volume that names none carries none
    // once it is read through without showing a recovery packet; before
    // that it says nothing, and `None`. A loss inside a volume is not
    // counted against it, so the reach never falls short of the rows
    // really there.
    fn reach(&self) -> Option<u64> {
        self.volumes
            .iter()
            .map(|volume| match volume.named_rows {
                // Claimed by its name and nothing of it read yet: what it
                // brings is not known.
                _ if !volume.closed && volume.arrived.runs().next().is_none() => None,
                Some(rows) => Some(rows),
                None if volume.closed && !volume.shows_recovery() => Some(0),
                None => None,
            })
            .sum()
    }

    // The object's ruling on what was refused: impossible once the refused
    // blocks of a cohort outrun the rows its volumes can bring.
    fn refused_short(&self) -> Option<RepairOutcome> {
        let damaged = self.refused_blocks;
        if damaged == 0 {
            return None;
        }
        let rows = self.reach()?;
        (self.refused_rows > rows).then_some(RepairOutcome::Impossible {
            damaged,
            reachable: rows.saturating_mul(self.cohorts),
        })
    }

    // Whether the refusals show the object will be short before any repair
    // has said so: whole blocks of bound files will never come, no repair
    // has ruled since what it binds last changed, none has settled a set,
    // and the rows its volumes can bring are known and may cover them.
    // Its first repair then finds the blocks in hand rather than waiting on
    // them; a repair's ruling takes over from there.
    fn refused_wanting(&self) -> bool {
        self.refused_blocks > 0
            && self.last.is_none()
            && self.settled.is_empty()
            && self.reach().is_some_and(|reach| self.refused_rows <= reach)
    }

    // The volumes wanted whole now, by index: those that bring the rows
    // still lacking. While the last repair waits on damaged blocks, the
    // rows it lacked past the recovery it held; while only the refusals
    // show the object will be short, the rows they need past those the
    // closed volumes hold. Otherwise none.
    //
    // Smallest first until the rows are covered, then any of those taken
    // that the rest cover without: the fewest blocks a repair would ask
    // for. Should the named volumes not bring them all, every open volume
    // whose name says nothing is wanted too. A repair still short once
    // these close asks again; a closed volume is never asked twice.
    fn raised(&self) -> Vec<bool> {
        let mut raised = vec![false; self.volumes.len()];
        let lacking = if self.needed > 0 {
            self.needed
        } else if self.refused_wanting() {
            let held: u64 = self
                .volumes
                .iter()
                .filter(|volume| volume.closed)
                .filter_map(|volume| volume.named_rows)
                .sum();
            self.refused_rows.saturating_sub(held)
        } else {
            return raised;
        };
        if lacking == 0 {
            return raised;
        }
        let rows = |index: usize| self.volumes[index].named_rows.unwrap_or(0);
        let mut order: Vec<usize> = (0..self.volumes.len())
            .filter(|index| !self.volumes[*index].closed && rows(*index) > 0)
            .collect();
        order.sort_by_key(|index| (rows(*index), *index));
        let mut brought = 0u64;
        let mut taken = Vec::new();
        for index in order {
            if brought >= lacking {
                break;
            }
            brought = brought.saturating_add(rows(index));
            taken.push(index);
        }
        for index in taken {
            if brought - rows(index) >= lacking {
                brought -= rows(index);
            } else {
                raised[index] = true;
            }
        }
        if brought < lacking {
            for (index, volume) in self.volumes.iter().enumerate() {
                raised[index] |= !volume.closed && volume.named_rows.is_none();
            }
        }
        raised
    }

    // Whether the namespace shows damage the sets not yet read may cover: a
    // member, none of the object's own volumes, held damaged or refused,
    // that no described file is bound to. Only then is a volume read for
    // the descriptions: on a whole post the object checks nothing and
    // costs nothing.
    fn undescribed_damage(&self) -> bool {
        self.shown.undescribed(|member| self.covers(member))
    }

    // The volume to read for the descriptions while no set was read whole
    // and damage shows. `None` otherwise.
    fn describing(&self) -> Option<usize> {
        let undescribed = matches!(self.last, Some(Ruling::Undescribed { .. }));
        undescribed.then(|| self.describer()).flatten()
    }

    // The volume that may describe the sets while damage shows: every
    // volume of a set carries its description ahead of its blocks, so the
    // first still open, an index before any volume and then the one that
    // names the fewest blocks. `None` once none is left to read.
    fn describer(&self) -> Option<usize> {
        if !self.undescribed_damage() {
            return None;
        }
        let mut order: Vec<usize> = (0..self.volumes.len()).collect();
        order.sort_by_key(|index| (self.volumes[*index].named_rows, *index));
        order.into_iter().find(|index| !self.volumes[*index].closed)
    }

    // Damage the namespace shows for the first time makes an object that
    // read no set, and ruled it checked nothing, due again: on what it saw
    // then, no volume was worth reading for the sets; now one is.
    // An impossible verdict stands: damage only grows, so what the object
    // could not rebuild it still cannot.
    fn damage_shown(&mut self) {
        if let Some(Ruling::Undescribed { waiting: false, .. }) = self.last {
            self.last = None;
        }
    }

    fn closed(&self) -> usize {
        self.volumes.iter().filter(|volume| volume.closed).count()
    }

    fn free(&self, path: &str) -> bool {
        self.described.get(path) == Some(&false)
    }

    // The free paths exactly one unnamed member was identified as.
    fn by_content(&self) -> BTreeMap<String, MemberId> {
        let mut claims: BTreeMap<&str, Vec<MemberId>> = BTreeMap::new();
        for (member, path) in &self.identified {
            let complete = self
                .unnamed
                .get(member)
                .is_some_and(|member| member.complete);
            if complete && self.free(path) {
                claims.entry(path).or_default().push(*member);
            }
        }
        claims
            .into_iter()
            .filter_map(|(path, members)| match members.as_slice() {
                [member] => Some((path.to_owned(), *member)),
                _ => None,
            })
            .collect()
    }

    // Read back every unnamed member not yet identified and bind those the
    // sets now name by content, so this repair verifies them with the rest.
    fn identify(&mut self, sets: &[Par3Set], access: &mut dyn MemberAccess) {
        if self.unnamed.is_empty() {
            return;
        }
        let layouts: Vec<BlockLayout> = sets
            .iter()
            .filter_map(|set| BlockLayout::new(set, &ExecutionOptions::default()).ok())
            .collect();
        let files: Vec<&FileLayout> = layouts.iter().flat_map(BlockLayout::files).collect();
        let candidates = identity::Candidates::new(&files, |path| self.free(path));
        let mut read = 0;
        // The members of each content, in member order, by the paths that
        // content is described at.
        let mut alike: BTreeMap<&[&str], Vec<MemberId>> = BTreeMap::new();
        for (&member, unnamed) in &self.unnamed {
            if !unnamed.complete || !unnamed.intact || self.identified.contains_key(&member) {
                continue;
            }
            let len = unnamed.length;
            if let Some(paths) = candidates.identify(access, member, len, &mut read) {
                alike.entry(paths).or_default().push(member);
            }
        }
        // One member to one path: the paths of a content no member was
        // identified as before take its members in turn, in the sets'
        // order. Members past its paths stay unidentified, and paths past
        // its members stay absent.
        let had: BTreeSet<&str> = self.identified.values().map(String::as_str).collect();
        let mut paired = Vec::new();
        for (paths, members) in alike {
            let open = paths.iter().filter(|path| !had.contains(*path));
            paired.extend(members.into_iter().zip(open));
        }
        for (member, path) in paired {
            self.identified.insert(member, (*path).to_owned());
        }
        // A member with no intact byte has nothing to say what it is, so it
        // is what is left, as a PAR2 member no slice named is. The repair
        // makes every byte of it over.
        let taken: BTreeSet<&str> = self.identified.values().map(String::as_str).collect();
        let mut free: Vec<(String, u64)> = files
            .iter()
            .filter(|file| {
                file.len != 0
                    && self.free(&file.path)
                    && !self.bound.contains_key(&file.path)
                    && !taken.contains(file.path.as_str())
            })
            .map(|file| (file.path.clone(), file.len))
            .collect();
        free.sort_by_key(|(_, long)| std::cmp::Reverse(*long));
        free.dedup();
        let blank: Vec<(MemberId, Unnamed)> = self
            .unnamed
            .iter()
            .filter(|(member, unnamed)| {
                unnamed.complete && !unnamed.intact && !self.identified.contains_key(member)
            })
            .map(|(member, unnamed)| (*member, *unnamed))
            .collect();
        let mut work = 0;
        for (path, member) in by_elimination(&free, &blank, &mut work) {
            self.identified.insert(member, path);
        }
        let mut bound = std::mem::take(&mut self.bound);
        bound.extend(self.by_content());
        self.set_bound(bound);
    }

    // A free file of the set that a member still arriving may turn out to
    // be is not missing yet: the set waits for that member, and asks for no
    // recovery on its account.
    fn identifying(&self, set: &Par3Set, arriving: &Fitting) -> bool {
        set.files().iter().any(|file| {
            !self.bound.contains_key(file.path())
                && self.free(file.path())
                && arriving.fits(file.size())
        })
    }

    // The unnamed members still arriving, which `identifying` asks of.
    fn arriving(&self) -> Fitting {
        let mut arriving = Fitting::default();
        for member in self.unnamed.values().filter(|member| !member.complete) {
            arriving.add(*member);
        }
        arriving
    }
}

// A volume's readable spans: what arrived, runs that abut joined, so a
// packet is cut only where a hole is.
fn readable(arrived: &Coverage) -> Vec<ByteRange> {
    let mut spans: Vec<ByteRange> = Vec::new();
    for run in arrived.runs() {
        match spans.last_mut() {
            Some(last) if last.abuts(run.range) => last.end = run.range.end,
            _ => spans.push(run.range),
        }
    }
    spans
}

// PAR3 packets as a search past a hole reads them: of an input set a held
// volume's front describes, and no longer than the longest such a set
// holds, a recovery data packet of its block size or the most of a front a
// volume keeps, past which no packet that describes a set is read.
struct SetPackets {
    sets: Arc<Vec<Par3Set>>,
}

impl Packets for SetPackets {
    type Hasher = par3_rs::FingerprintHasher;
    const MAGIC: &'static [u8] = MAGIC;
    const HEADER: usize = HEADER_SIZE;
    // The packet hash covers the packet from its length on.
    const HASHED_FROM: usize = 24;

    fn ours(&self, header: &[u8]) -> Option<u64> {
        let header = PacketHeader::parse(header, 0).ok()?;
        self.sets
            .iter()
            .any(|set| set.input_set_id() == header.input_set_id)
            .then_some(header.length)
    }

    fn longest(&self) -> u64 {
        let blocks = self
            .sets
            .iter()
            .map(|set| {
                set.block_size()
                    .saturating_add(par3_rs::RecoveryDataPacket::BODY_BASE_LEN as u64)
            })
            .max()
            .unwrap_or(0);
        (HEADER_SIZE as u64)
            .saturating_add(blocks)
            .max(FRONT_CAP as u64)
    }

    fn hasher(&self) -> Self::Hasher {
        par3_rs::FingerprintHasher::new()
    }

    fn update(hasher: &mut Self::Hasher, bytes: &[u8]) {
        hasher.update(bytes);
    }

    fn passes(hasher: Self::Hasher, header: &[u8]) -> bool {
        PacketHeader::parse(header, 0).is_ok_and(|header| hasher.finalize() == header.hash)
    }
}

// The packets of one readable span. Each span is scanned on its own: a
// packet a hole cuts is dropped and the scan picks up past the hole, and a
// span that fails to scan contributes nothing.
fn scan(bytes: &[u8], into: &mut Vec<Packet>) {
    if let Ok(found) = par3_rs::scan_packets_with_limits(bytes, &ScanLimits::default()) {
        into.extend(found.into_iter().map(|(_, packet)| packet));
    }
}

// The cohorts a set's one FFT matrix deals its blocks round, block `i` and
// recovery block `i` to cohort `i` round them; one under a Cauchy matrix,
// or for a set that names no one matrix.
fn cohorts(set: &Par3Set) -> u64 {
    match set.matrix_packets() {
        [only] => match only.body() {
            PacketBody::FftMatrix(fft) => fft.interleave.saturating_add(1),
            _ => 1,
        },
        _ => 1,
    }
}

// How many of `indices` the fullest of `cohorts` cohorts holds.
fn most_in_a_cohort(indices: impl Iterator<Item = u64>, cohorts: u64) -> u64 {
    by_cohort(indices, cohorts).into_values().max().unwrap_or(0)
}

// How many of `indices` the emptiest of `cohorts` cohorts holds: none while
// a cohort holds none.
fn fewest_in_a_cohort(indices: impl Iterator<Item = u64>, cohorts: u64) -> u64 {
    let counts = by_cohort(indices, cohorts);
    match counts.len() as u64 == cohorts.max(1) {
        true => counts.into_values().min().unwrap_or(0),
        false => 0,
    }
}

// How many of `indices` each cohort holds, for the cohorts holding any.
fn by_cohort(indices: impl Iterator<Item = u64>, cohorts: u64) -> BTreeMap<u64, u64> {
    let mut counts = BTreeMap::new();
    for index in indices {
        *counts.entry(index % cohorts.max(1)).or_insert(0) += 1;
    }
    counts
}

// The whole blocks a file's chunks map, each as its range in the file and
// its input block index.
fn whole_blocks(file: &Par3File, size: u64) -> impl Iterator<Item = (ByteRange, u64)> + '_ {
    let mut at = 0;
    file.chunks().iter().flat_map(move |chunk| {
        let start = at;
        at += chunk.length();
        let (count, first) = match chunk {
            ChunkDescription::Protected {
                length,
                first_block_index: Some(first),
                ..
            } => (length / size, *first),
            _ => (0, 0),
        };
        (0..count).map(move |step| (ByteRange::at(start + step * size, size), first + step))
    })
}

// Every set the packets describe; a job of more sets than the limit has none.
fn sets(packets: Vec<Packet>) -> Vec<Par3Set> {
    let sets = Par3Set::from_packets(packets).unwrap_or_default();
    if sets.len() > MAX_SETS {
        return Vec::new();
    }
    sets
}

impl Object for Par3 {
    fn kind(&self) -> Kind {
        Kind::Par3
    }

    fn facts(&self) -> weaver_graph::Facts {
        facts::of(self)
    }

    fn deliver(
        &mut self,
        delivery: Delivery<'_>,
        _: &mut dyn FnMut(&Placement, &mut Vec<u8>) -> bool,
        _out: &mut Vec<Emit>,
    ) {
        let volume = self.volume(delivery.volume);
        volume.arrived.write(delivery.range(), delivery.provenance);
        volume.held += 1;
        let Ok(offset) = usize::try_from(delivery.offset) else {
            return;
        };
        // Bytes past a hole are kept past zeroes, which no packet hash
        // passes.
        if offset >= FRONT_CAP {
            return;
        }
        volume.changes += 1;
        let end = offset.saturating_add(delivery.bytes.len()).min(FRONT_CAP);
        if end > volume.front.len() {
            volume.front.resize(end, 0);
        }
        volume.front[offset..end].copy_from_slice(&delivery.bytes[..end - offset]);
    }

    // A closed volume's front is all it brings: a set it describes that the
    // object did not know may place a member it could not before. Asked
    // once per close, and said only when the sets grew.
    fn volume_closed(&mut self, volume: VolumeIndex, out: &mut Vec<Emit>) {
        self.volume(volume).closed = true;
        let known = self.front_sets().len();
        if known > self.known_sets {
            self.known_sets = known;
            out.push(Emit::Learned);
        }
    }

    // A loss is a hole in what arrived, which no packet in it passes; the
    // volume still closes once the rest is in.
    fn volume_lost(&mut self, _volume: VolumeIndex, _range: ByteRange, _out: &mut Vec<Emit>) {}

    fn wants(&self, out: &mut Vec<Seek>) {
        Recovery::wants(self, out);
    }

    // Every answer means wait: a lost article of the volume reaches
    // `volume_lost` at its exact range, and the rest of it still comes.
    fn pulled(&mut self, _seek: Seek, _pull: Pull, _out: &mut Vec<Emit>) {}

    // The kept fronts are not in the facts, nor what waited while the
    // object was out for a repair: each volume's front is asked for again,
    // and all of it past the front that it never heard.
    fn restored(&mut self, out: &mut Vec<Emit>) {
        let past = ByteRange::new(FRONT_CAP as u64, u64::MAX);
        for (index, volume) in self.volumes.iter().enumerate() {
            let mut asked = Coverage::new();
            asked.write(ByteRange::new(0, u64::MAX), weaver_graph::Provenance::Fresh);
            for run in volume.arrived.runs() {
                if let Some(heard) = run.range.intersect(past) {
                    asked.erase(heard);
                }
            }
            let volume = VolumeIndex(index as u32);
            out.extend(asked.runs().map(|run| Emit::Again {
                volume,
                range: run.range,
            }));
        }
    }

    // What arrived there is to come again, and the blocks it carried; a
    // volume closed over them is open until they do.
    fn unposted(&mut self, volume: VolumeIndex, range: ByteRange) {
        if let Some(found) = self.volumes.get_mut(volume.0 as usize) {
            found.arrived.erase(range);
            found.held += 1;
            found.closed = false;
            found.changes += 1;
        }
    }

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

    // Every PAR3 file is a volume of the one object, numbered as it comes,
    // up to the carrier limit.
    // By the magic its bytes open with, or, before any bytes, by a name
    // that continues the set's: the stem of a volume already held, then a
    // `.vol` name ending in `.par3`. A member whose front will not come is
    // one by a packet in its clean bytes past the hole, of an input set a
    // volume held already shows, its hash passing: searched for as those
    // bytes are handed over, not yet while the packet has not passed whole,
    // and none once the search's bound is past (`past_hole`). Magic alone,
    // or a packet of another set, claims nothing.
    fn claim(&mut self, name: &str, clean: weaver_graph::Clean<'_>, _length: Option<u64>) -> Claim {
        let first_bytes = clean.front();
        let place = VolumeIndex(self.volumes.len() as u32);
        if clean.at > 0 {
            // The sets the held fronts describe, scanned again only where a
            // front changed since.
            let sets = self.front_sets();
            if sets.is_empty() || self.volumes.len() >= MAX_CARRIERS {
                self.searches.end(name);
                return Claim::default();
            }
            let format = SetPackets { sets };
            return match self.searches.read(name, (clean.at, clean.bytes), &format) {
                Searched::Found => Claim::Places(vec![place]),
                Searched::More => Claim::NotYet(Vec::new()),
                Searched::Never => Claim::default(),
            };
        }
        let ours = if first_bytes.is_empty() {
            self.volumes
                .iter()
                .filter_map(|volume| volume.name.as_deref())
                .any(|held| recovery_volume::same_set(held, name, ".par3"))
        } else {
            first_bytes.get(..MAGIC.len()) == Some(MAGIC.as_slice())
        };
        (ours && self.volumes.len() < MAX_CARRIERS)
            .then_some(place)
            .into_iter()
            .collect()
    }

    // An impossible verdict counted the blocks of the volumes bound then,
    // and an unread one the packets they could bring; a volume bound since
    // may bring more of either, so the object is tried again. Without this
    // the verdict would depend on whether a volume's front decided before
    // or after the damage arrived.
    fn bound(&mut self, volume: VolumeIndex, name: &str, _front: &[u8], _length: Option<u64>) {
        self.searches.end(name);
        let found = self.volume(volume);
        found.named_rows = recovery_volume::named_blocks(name, ".par3");
        found.name = Some(name.to_owned());
        if matches!(
            self.last,
            Some(
                Ruling::Reached(RepairOutcome::Impossible { .. } | RepairOutcome::Unread)
                    | Ruling::Undescribed { .. }
            )
        ) {
            self.last = None;
        }
    }

    fn recovery(&self) -> Option<&dyn Recovery> {
        Some(self)
    }

    fn recovery_mut(&mut self) -> Option<&mut dyn Recovery> {
        Some(self)
    }
}

impl Recovery for Par3 {
    fn rebuilds(&self) -> bool {
        true
    }

    fn carried_inside(&self) -> bool {
        false
    }

    // PAR3 may name one block in many places of a file.
    fn outgrows_recovery(&self) -> bool {
        true
    }

    // By path or bare name, where only a unique match binds; or by content,
    // for a member no described name answers to. A member under the
    // described path keeps its name; one under only the bare name of a path
    // that runs through folders, or found by content, takes the described
    // path.
    fn bind(&mut self, namespace: &mut Namespace, renamed: &mut Vec<MemberId>) {
        self.newly.clear();
        if self.shown.bind(namespace, self.id) {
            self.damage_shown();
        }
        let sets = self.front_sets();
        let files: Vec<Described<'_>> = sets
            .iter()
            .flat_map(Par3Set::files)
            .map(Described::of)
            .collect();
        let id = self.id;
        let ByName {
            mut bound,
            described,
            unnamed,
            lengths,
        } = by_name(
            &files,
            || {
                namespace
                    .members()
                    .filter(move |member| member.bound_to != Some(id))
            },
            &mut 0,
        );
        // A verdict stands on what the object could bind when it ruled: the
        // files described, the members bound, and the members it may yet
        // identify once it is complete. A rename only moves a member from
        // the last to the second, so a member completing is what makes it
        // stale.
        let learned = !described.keys().eq(self.described.keys())
            || unnamed.iter().any(|(member, now)| {
                now.complete && self.unnamed.get(member).is_none_or(|was| !was.complete)
            });
        self.unnamed = unnamed;
        self.described = described;
        let unnamed = &self.unnamed;
        self.identified
            .retain(|member, _| unnamed.contains_key(member));
        // The name each member recognised had before it.
        let mut before: BTreeMap<MemberId, String> = BTreeMap::new();
        for (path, member) in self.by_content() {
            let Some(&length) = lengths.get(path.as_str()) else {
                continue;
            };
            if let Some(record) = namespace.get(member) {
                before.entry(member).or_insert_with(|| record.name.clone());
            }
            if namespace.recognise(member, &path, length).is_some() {
                renamed.push(member);
            }
            bound.insert(path, member);
        }
        // A member bound by its bare name to a path that runs through
        // folders takes the whole path, as one identified by content does;
        // its length stays as `Namespace::take_described` settles it.
        let bare: Vec<(MemberId, &str)> = bound
            .iter()
            .filter_map(|(path, &member)| {
                let name = &namespace.get(member)?.name;
                (name != path).then_some((member, path.as_str()))
            })
            .collect();
        for (member, path) in bare {
            if let Some(record) = namespace.get(member) {
                before.entry(member).or_insert_with(|| record.name.clone());
            }
            if namespace.rename(member, path).is_some() {
                renamed.push(member);
            }
        }
        // A member bound under the described path itself keeps the name it
        // arrived under, and takes the described length as
        // `Namespace::take_described` says, once the set's blocks verify.
        let verified = matches!(
            self.last,
            Some(Ruling::Reached(
                RepairOutcome::Clean | RepairOutcome::Repaired { .. }
            ))
        );
        for (path, member) in &bound {
            let Some(&size) = lengths.get(path.as_str()) else {
                continue;
            };
            if namespace.take_described(*member, size, verified) {
                renamed.push(*member);
            }
        }
        if learned || bound != self.bound {
            self.last = None;
        }
        if let Some(was) = self.set_bound(bound) {
            for member in self.covered.difference(&was) {
                let name = before
                    .remove(member)
                    .or_else(|| Some(namespace.get(*member)?.name.clone()));
                self.newly.extend(name.map(|name| (*member, name)));
            }
        }
        self.count_refused(&sets);
        let changed = std::mem::take(&mut self.hashing_paths);
        self.hashers.bind(&self.bound, changed, &sets);
    }

    fn take_newly(&mut self, out: &mut Vec<(MemberId, String)>) {
        out.append(&mut self.newly);
    }

    // Every described file no member carries by name and none may yet turn
    // out to be by content, by path and size, once each. A member of the
    // file's size that no described name answers to may be it until a
    // readback says what it is.
    fn absent(&self, out: &mut Vec<(String, u64)>) {
        let sets = self.front_sets();
        let files = sets
            .iter()
            .flat_map(Par3Set::files)
            .map(|file| (file.path(), file.size()));
        absent(
            files,
            (&self.unnamed, &self.identified),
            |path| self.free(path) && !self.bound.contains_key(path),
            out,
            &mut 0,
        );
    }

    // No front read so far describes a file: the description is in a volume
    // the root has only sampled the head of.
    fn undescribed(&self) -> bool {
        self.described.is_empty()
    }

    fn covers(&self, member: MemberId) -> bool {
        self.covered.contains(&member)
    }

    fn covers_some(&self) -> bool {
        !self.covered.is_empty()
    }

    fn covers_any_of(&self, namespace: &Namespace) -> bool {
        self.covered.iter().any(|member| namespace.lists(*member))
    }

    fn covered_members(&self, out: &mut Vec<MemberId>) {
        out.extend(self.covered.iter().copied());
    }

    fn coverage_version(&self) -> u64 {
        self.covered_changes
    }

    fn feed(&mut self, member: MemberId, segments: &[Segment]) {
        if self.covers(member) && !self.input.matches(member, segments) {
            self.last = None;
            self.settled
                .retain(|_, settled| !settled.members.contains(&Some(member)));
            self.ruled.clear();
        }
        self.feed_proven(member, segments);
    }

    // Only the whole member's CRC32 is kept here. The set's blocks are
    // ruled by the articles hashed as they are decoded (`hashed`): an extent
    // they ruled is known, and a ruling reads back only the extents they
    // left unknown, each by its own range, and of those only what arrived.
    // A damaged or lost article so names its own blocks without a read of
    // the rest of the member.
    fn feed_proven(&mut self, member: MemberId, segments: &[Segment]) {
        self.hashers.fed(member, segments);
        self.input.offer_all(member, crate::grid::WHOLE, segments);
    }

    // Kept for every member of the namespace, bound or not: a bind later
    // counts what was refused before.
    fn refused(&mut self, member: MemberId, range: ByteRange) {
        match self.shown.refused(member, range) {
            Refusal::Known => return,
            Refusal::Own => {}
            Refusal::Damage => self.damage_shown(),
        }
        let sets = self.front_sets();
        self.count_refused(&sets);
    }

    fn hashing(&self, member: MemberId) -> Option<Arc<dyn weaver_graph::Hashing>> {
        self.hashers.hashing(member)
    }

    fn hashing_version(&self) -> u64 {
        self.hashers.version()
    }

    fn hashed(&mut self, member: MemberId, range: ByteRange, hashed: weaver_graph::Hashed) {
        self.hashers.hashed(member, range, hashed);
    }

    // Nothing is known before a readback.
    fn verdicts(&self, _member: MemberId, _out: &mut Vec<SliceVerdict>) {}

    // While it read no set whole and damage shows, the one volume that may
    // describe them is wanted now, all of it, then the next once that one
    // is read through without one. Otherwise every volume whose head shows
    // it carries recovery is deferred: the rest waits until a repair is
    // short, or until a refusal shows it will be, and then only the volumes
    // that bring the rows lacking are (`raised`). Nothing of the deferral
    // is kept: the same fronts say it again on every round.
    fn wants(&self, out: &mut Vec<Seek>) {
        let describing = self.describing();
        let raised = self.raised();
        for (index, volume) in self.volumes.iter().enumerate() {
            let short = raised[index];
            if volume.closed {
                continue;
            }
            if describing == Some(index) {
                recovery_volume::gaps(&volume.arrived, |range| {
                    out.push(Seek::recovery(
                        VolumeIndex(index as u32),
                        range,
                        Weight::FIRST,
                    ))
                });
                continue;
            }
            if !short {
                if volume.shows_recovery() {
                    recovery_volume::gaps(&volume.arrived, |range| {
                        out.push(Seek::deferred(VolumeIndex(index as u32), range))
                    });
                }
                continue;
            }
            let start = volume.arrived.runs().next().map_or(0, |run| {
                if run.range.start == 0 {
                    run.range.end
                } else {
                    0
                }
            });
            out.push(Seek::recovery(
                VolumeIndex(index as u32),
                ByteRange::new(start, u64::MAX),
                Weight::FIRST,
            ));
        }
    }

    fn repair(
        &mut self,
        access: &mut dyn MemberAccess,
        budget: weaver_graph::Budget,
    ) -> RepairOutcome {
        let outcome = self.repaired(access, budget);
        // What the read found is kept for the next; the pieces of the
        // volumes it held go with it.
        self.scans.let_go_pieces();
        outcome
    }

    fn outcome(&self) -> Option<RepairOutcome> {
        if let Some(short) = self.refused_short() {
            return Some(short);
        }
        match self.last? {
            Ruling::Reached(outcome) => Some(outcome),
            Ruling::Short { closed }
            | Ruling::Undescribed {
                closed,
                waiting: true,
            } => (self.closed() == closed).then_some(RepairOutcome::Waiting),
            Ruling::Undescribed { waiting: false, .. } => Some(RepairOutcome::Unread),
        }
    }

    fn sets(&self, out: &mut Vec<SetRuling>) {
        // A bind since the last repair voids its rulings with its outcome,
        // as a wait that is over does.
        let current = self.outcome().is_some();
        out.extend(self.ruled.iter().map(|ruled| SetRuling {
            outcome: ruled.outcome.filter(|_| current),
            ..ruled.clone()
        }));
    }

    // A repair that read no set whole, and has no volume left that may
    // describe one, bound nothing: what it describes never arrived whole.
    fn unbound(&self, out: &mut Vec<Unbound>) {
        if self.bound.is_empty()
            && matches!(self.last, Some(Ruling::Undescribed { waiting: false, .. }))
        {
            out.push(Unbound {
                id: None,
                reason: UnboundReason::Undescribed,
            });
        }
    }
}

impl Par3 {
    // The ruling the last read stands at, unread, while it found every set
    // settled and nothing since could change one: the volumes hold what
    // they held, no member a repair would identify waits, and each set is
    // still settled over the members its paths are bound to. A read then
    // finds the same sets, binds nothing new and rules each from `settled`,
    // as this does. `None` otherwise, and the volumes are read.
    fn still_settled(
        &mut self,
        held: &[(VolumeIndex, u64, Vec<ByteRange>)],
    ) -> Option<RepairOutcome> {
        let quiet = self.quiet.as_ref().filter(|quiet| quiet.held == held)?;
        let identifies = self
            .unnamed
            .iter()
            .any(|(member, unnamed)| unnamed.complete && !self.identified.contains_key(member));
        if identifies
            || self
                .by_content()
                .iter()
                .any(|(path, member)| self.bound.get(path) != Some(member))
        {
            return None;
        }
        let mut ruled = Vec::with_capacity(quiet.sets.len());
        let mut outcome = RepairOutcome::Unread;
        for (id, paths) in &quiet.sets {
            let members: Vec<Option<MemberId>> = paths
                .iter()
                .map(|path| self.bound.get(path).copied())
                .collect();
            let settled = self.settled.get(id).filter(|was| was.members == members)?;
            ruled.push(settled.ruling(id));
            outcome = combine(outcome, settled.outcome);
        }
        self.ruled = ruled;
        self.needed = 0;
        self.last = Some(Ruling::Reached(outcome));
        Some(outcome)
    }

    fn repaired(
        &mut self,
        access: &mut dyn MemberAccess,
        budget: weaver_graph::Budget,
    ) -> RepairOutcome {
        if let Some(short) = self.refused_short() {
            return short;
        }
        // Every readable span of every volume, scanned one at a time a piece
        // at a time; a span that does not read back whole is left out. The
        // data and recovery blocks stay in the volumes until spent.
        let held: Vec<(VolumeIndex, u64, Vec<ByteRange>)> = self
            .volumes
            .iter()
            .enumerate()
            .map(|(index, volume)| {
                (
                    VolumeIndex(index as u32),
                    volume.held,
                    readable(&volume.arrived),
                )
            })
            .filter(|(_, _, spans)| !spans.is_empty())
            .collect();
        if let Some(outcome) = self.still_settled(&held) {
            return outcome;
        }
        self.quiet = None;
        let grant = self.workspace(&budget);
        let volumes::Read {
            sets,
            payloads,
            volumes,
        } = volumes::read_kept(
            &mut self.scans,
            held.clone(),
            ScanLimits::default(),
            MAX_SETS,
            grant,
            access,
        );
        // With no set described by anything read, the object waits on a
        // volume that may carry a description while damage shows; with no
        // damage, or none left open, it checked nothing.
        if sets.is_empty() {
            self.needed = 0;
            self.ruled.clear();
            let waiting = self.describer().is_some();
            self.last = Some(Ruling::Undescribed {
                closed: self.closed(),
                waiting,
            });
            return match waiting {
                true => RepairOutcome::Waiting,
                false => RepairOutcome::Unread,
            };
        }
        self.identify(&sets, access);
        let coming = self.coming();
        let mut outcome = RepairOutcome::Unread;
        let mut waiting = 0;
        self.ruled.clear();
        let arriving = self.arriving();
        // Each set read, while every one so far is settled.
        let mut quiet = Some(Vec::with_capacity(sets.len()));
        for (set, mut payloads) in sets.into_iter().zip(payloads) {
            // The digest of the set's root packet, which its recovery packets
            // name it by.
            let id: String = set
                .root_hash()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            let members: Vec<Option<MemberId>> = set
                .files()
                .iter()
                .map(|file| self.bound.get(file.path()).copied())
                .collect();
            let described = |id: &str| {
                let paths = set.files().iter().map(|file| file.path().to_owned());
                (id.to_owned(), paths.collect::<Vec<_>>())
            };
            if let Some(settled) = self.settled.get(&id).filter(|was| was.members == members) {
                self.ruled.push(settled.ruling(&id));
                outcome = combine(outcome, settled.outcome);
                if let Some(quiet) = quiet.as_mut() {
                    quiet.push(described(&id));
                }
                continue;
            }
            let result = if self.identifying(&set, &arriving) {
                rebuild::SetRepair {
                    outcome: RepairOutcome::Waiting,
                    lost: 0,
                    vouched: false,
                }
            } else {
                let memory_bytes = Some(self.workspace(&budget));
                rebuild::repair_set(
                    (&set, &mut payloads, &volumes),
                    &self.bound,
                    (&self.input, &mut self.hashers),
                    coming,
                    weaver_graph::Budget {
                        memory_bytes,
                        window_bytes: budget.window_bytes,
                        window_reserved: budget.window_reserved,
                        threads: budget.threads,
                        pool: budget.pool.clone(),
                        lender: budget.lender.clone(),
                        storage: budget.storage,
                    },
                    access,
                )
            };
            let usable = rebuild::usable_recovery(&set, &payloads);
            if result.outcome == RepairOutcome::Waiting && result.lost > 0 {
                // Every lost block may lie in the cohort holding the fewest
                // recovery blocks; at least one row more, so a repair that
                // waits always asks for something.
                let held = fewest_in_a_cohort(usable.iter().copied(), cohorts(&set));
                waiting += result.lost.saturating_sub(held).max(1);
            }
            let settled = Settled {
                members,
                slice_size: set.block_size(),
                blocks_reachable: usable.len() as u64,
                damaged_slices: result.lost,
                outcome: result.outcome,
                vouched: result.vouched,
            };
            self.ruled.push(settled.ruling(&id));
            if matches!(
                result.outcome,
                RepairOutcome::Clean | RepairOutcome::Repaired { .. }
            ) {
                if let Some(quiet) = quiet.as_mut() {
                    quiet.push(described(&id));
                }
                self.settled.insert(id, settled);
            } else {
                quiet = None;
            }
            outcome = combine(outcome, result.outcome);
        }
        // Every set settled: what the read kept is no more use while the
        // volumes hold what they hold, and a change to one is read afresh.
        if let Some(sets) = quiet {
            self.quiet = Some(Quiet { held, sets });
            self.scans = volumes::Scans::default();
        }
        self.needed = waiting;
        self.last = Some(match outcome {
            RepairOutcome::Waiting => Ruling::Short {
                closed: self.closed(),
            },
            reached => Ruling::Reached(reached),
        });
        outcome
    }
}
