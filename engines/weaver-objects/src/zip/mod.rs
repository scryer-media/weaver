// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The zip store: a zip, whole or spanned over `.z01` … `.zip`, streamed into
// its members as its bytes arrive, in any order, with no engine and no file
// of its own. It bids for the directory at the container's tail and reads
// the entries from it; a stored entry's data is its member's bytes once the
// entry's local header says where they start. When nothing above can bring
// the tail forward, it walks the local headers from the front instead, as
// it does from the start for an archive opening with a bounded ZipCrypto
// entry, whose keys run from its first byte.
// Stored ZipCrypto entries decipher directly into their members. Compressed
// entries, other ciphers and unknown extents go to an engine, before any
// member is said whenever the directory can say so.
//
// The object is pure: no I/O, no threads, no files. Bytes it cannot place yet
// are held by its owner, who hands them back once the map places them.

mod basis;
mod bids;
mod carried;
mod crypto;
mod directory;
mod geometry;
mod held;
mod map;
mod place;
mod record;
pub(crate) mod records;
mod walk;

#[cfg(test)]
mod tests;

// What the object looked at on this thread, for a test to measure.
#[cfg(test)]
pub(super) mod looked {
    use std::cell::Cell;

    #[derive(Clone, Copy, Debug)]
    pub(super) struct Counts {
        // Entries the pass over local headers looked at.
        pub(super) locals: u64,
        // Entries the pass over keys looked at.
        pub(super) opened: u64,
        // Ranges under the map checksummed again.
        pub(super) rechecked: u64,
        // Times the tail was looked through for the end record of a
        // directory to read.
        pub(super) searched: u64,
        // Bytes of deliveries held against what is kept, each round's part
        // counted whole.
        pub(super) spanned: u64,
    }

    impl Counts {
        pub(super) fn since(self, before: Self) -> Self {
            Self {
                locals: self.locals - before.locals,
                opened: self.opened - before.opened,
                rechecked: self.rechecked - before.rechecked,
                searched: self.searched - before.searched,
                spanned: self.spanned - before.spanned,
            }
        }
    }

    thread_local! {
        static COUNTS: Cell<Counts> = const {
            Cell::new(Counts { locals: 0, opened: 0, rechecked: 0, searched: 0, spanned: 0 })
        };
    }

    fn add(change: impl FnOnce(&mut Counts)) {
        COUNTS.with(|cell| {
            let mut counts = cell.get();
            change(&mut counts);
            cell.set(counts);
        });
    }

    pub(super) fn locals(now: usize) {
        add(|counts| counts.locals += now as u64);
    }

    pub(super) fn opened(now: usize) {
        add(|counts| counts.opened += now as u64);
    }

    pub(super) fn rechecked(now: usize) {
        add(|counts| counts.rechecked += now as u64);
    }

    pub(super) fn searched() {
        add(|counts| counts.searched += 1);
    }

    pub(super) fn spanned(now: u64) {
        add(|counts| counts.spanned += now);
    }

    pub(super) fn counts() -> Counts {
        COUNTS.with(Cell::get)
    }
}

// What a test reads of where a zip's work ran: the bytes delivered to it on
// this thread, and the cipher bytes its keys ran over on this thread and on
// every thread.
#[cfg(any(test, feature = "test-support"))]
pub mod counting {
    use std::cell::Cell;
    use std::sync::atomic::{AtomicU64, Ordering};

    thread_local! {
        static DELIVERED: Cell<u64> = const { Cell::new(0) };
        static DECIPHERED: Cell<u64> = const { Cell::new(0) };
        // The most ciphertext a zip held for its keys on this thread.
        static QUEUED_MOST: Cell<u64> = const { Cell::new(0) };
        // A smaller cap on what a zip holds for its keys, for a fixture
        // smaller than the real one.
        static CAP: Cell<Option<u64>> = const { Cell::new(None) };
    }

    pub(super) fn queued(total: u64) {
        QUEUED_MOST.with(|most| most.set(most.get().max(total)));
    }

    pub fn queued_most_here() -> u64 {
        QUEUED_MOST.with(Cell::get)
    }

    pub(super) fn cap() -> Option<u64> {
        CAP.with(Cell::get)
    }

    // Cap what a zip holds for its keys on this thread at `cap` bytes, the
    // most held so far forgotten.
    pub fn cap_here(cap: u64) {
        CAP.with(|here| here.set(Some(cap)));
        QUEUED_MOST.with(|most| most.set(0));
    }

    // The cap a zip holds its keys' ciphertext to, as built.
    pub const CAP_BUILT: u64 = super::held::CAP;
    static DECIPHERED_EVERYWHERE: AtomicU64 = AtomicU64::new(0);

    pub(super) fn delivered(len: usize) {
        DELIVERED.with(|here| here.set(here.get() + len as u64));
    }

    pub(super) fn deciphered(len: usize) {
        DECIPHERED.with(|here| here.set(here.get() + len as u64));
        DECIPHERED_EVERYWHERE.fetch_add(len as u64, Ordering::Relaxed);
    }

    pub fn delivered_here() -> u64 {
        DELIVERED.with(Cell::get)
    }

    pub fn deciphered_here() -> u64 {
        DECIPHERED.with(Cell::get)
    }

    pub fn deciphered_everywhere() -> u64 {
        DECIPHERED_EVERYWHERE.load(Ordering::Relaxed)
    }
}

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde::{Deserialize, Serialize};
use weaver_graph::{
    Budget, ByteRange, Claim, Delivery, Durable, Emit, Extent, Facts, Give, Impossible, Kind,
    Located, MemberId, Object, PartsFault, Placement, Posting, Pull, Seek, Standing, Take,
    VolumeIndex, Weight, Why,
};
use zeroize::Zeroizing;

use crate::engine::{Format, SetName};
use crate::grid::{Grid, crc32};
use crate::kept::Kept;
use crate::placed::Placed;
use crate::zip_engine::ZipFormat;
use crate::zip_engine::naming::{LAST, VolumeName};
use geometry::Geometry;
use map::{Map, Out};

// The one envelope: container coordinates, for every byte that belongs to no
// member.
const ENVELOPE: u32 = 0;

// The most an entry with no data of its own may declare or leave before the
// next header: it is kept in memory as envelope, to be handed back. A
// directory's or an empty file's is a few bytes.
const ENVELOPE_LIMIT: u64 = 1 << 20;

// Its facts are all of it but its bids, which a restart makes again: the
// directory or how far the walk got, the bytes it kept and what it said.
#[derive(Default, Serialize, Deserialize)]
pub struct Zip {
    // The names bound that name a volume of a set, and every volume bound.
    names: BTreeMap<u32, VolumeName>,
    bound: BTreeSet<u32>,
    // The disk the symbolic last volume is, once its end record said, and
    // its length until then: the geometry is by disk.
    last_disk: Option<u32>,
    last_length: Option<u64>,
    // The symbolic last volume opened with a local header while it was the
    // only volume bound: it is a whole archive, disk 0, and streams from its
    // front. A numbered volume bound beside it says otherwise.
    #[serde(default)]
    opens_alone: bool,
    geometry: Geometry,
    kept: Kept,
    map: Option<Map>,
    // The map a directory read again gives, while the bytes it moves are
    // asked for again under the one that placed them; it takes over at the
    // next input.
    next: Option<Map>,
    // Reading the local headers from the front, not the directory.
    walking: bool,
    // Container ranges the directory read needs: the tail, the zip64
    // records, the directory itself.
    directory: Vec<ByteRange>,
    // A walk short of the directory found where it is and bid for it, from
    // bytes that stand as they did: nothing more is read of it until the
    // walk is there. Said and forgotten within one delivery.
    #[serde(skip)]
    located: bool,
    // The bytes the map was built on, by range and checksum; none once any
    // of them changed under a map held against its directory, until the
    // directory is read again.
    basis: basis::Basis,
    members: Vec<Out>,
    grid: Grid,
    // Container ranges wanted ahead of the normal order.
    bids: bids::Bids,
    damage_said: HashSet<(u64, u64, u32)>,
    // Whether the container's tail was looked at for a recovery set.
    #[serde(default)]
    recovery_said: bool,
    #[serde(skip)]
    candidates: Vec<Zeroizing<String>>,
    #[serde(skip)]
    asked: bool,
    // Something changed since the object last looked.
    stale: bool,
    // The object gave its container up; it says nothing more.
    gone: bool,
    // Ciphertext waiting for its keys to run over it away from the loop.
    #[serde(default)]
    held: Vec<held::Held>,
    // Moved at every look at what changed and wherever a directory read
    // again takes over. Whatever moves the geometry, the last disk or the
    // ranges kept asks for that look, and while one is due no number is
    // reported. Only a store with no map reports one: once a map stands,
    // what `place` reads moves with what its members say, so the store is
    // asked every time.
    #[serde(skip)]
    placed: Placed,
    // What its entries may number.
    #[serde(skip)]
    budget: Budget,
}

impl Durable for Zip {
    // 4: the grid shelved by chunk of blocks, kept apart from the bytes.
    // 5: a sealed value encodes as nothing, numbered by its owner's walk.
    // 6: every entry keeps one record's header until the other agrees.
    // 7: what each entry's member is said as, and the map a directory read
    //    again gives, until it takes over.
    const VERSION: u16 = 8;

    fn parts(&self, take: &mut Take) -> Result<(), PartsFault> {
        self.grid.parts(take)
    }

    fn restore_parts(&mut self, give: &mut Give) -> Result<(), PartsFault> {
        self.grid.restore_parts(give)
    }

    // A member said is an entry of the map, and every entry's member is one,
    // as is every member something is held for.
    fn impossible(&self) -> Option<Impossible> {
        let sound = |map: &Map| {
            map.members.iter().all(|entry| *entry < map.entries.len())
                && map
                    .entries
                    .iter()
                    .filter_map(|entry| entry.member)
                    .all(|member| map.members.get(member.0 as usize).is_some())
                && map.entries.iter().all(|entry| {
                    entry.cipher.as_ref().is_none_or(|cipher| {
                        cipher.sound(entry.length)
                            && entry.data.is_none_or(|data| {
                                data >= crypto::HEADER && data - crypto::HEADER >= entry.header
                            })
                    })
                })
        };
        let mapped = self.map.as_ref().map_or(self.members.is_empty(), |map| {
            map.members.len() == self.members.len() && sound(map)
        });
        let next = self
            .next
            .as_ref()
            .is_none_or(|next| self.map.is_some() && sound(next));
        (!mapped || !next || !self.kept.sound() || !self.held_sound())
            .then_some(Impossible::ZipMembers)
    }
}

impl Zip {
    pub fn new() -> Self {
        Self::default()
    }

    // Held to what `budget` grants.
    pub fn within(mut self, budget: Budget) -> Self {
        self.budget = budget;
        self
    }

    // The disk the directory ends: the one named last, or the only one
    // when the first names no set.
    fn last(&self) -> Option<VolumeIndex> {
        match self.names.iter().find(|(_, name)| name.is_last()) {
            Some((&LAST, _)) => self.disk(VolumeIndex(LAST)),
            Some((index, _)) => Some(VolumeIndex(*index)),
            None => {
                (self.bound.contains(&0) && !self.names.contains_key(&0)).then_some(VolumeIndex(0))
            }
        }
    }

    fn total(&self) -> Option<u64> {
        self.geometry.total(self.last()?)
    }

    // The disk a bound volume is: its own number, or for the symbolic last
    // the disk its end record said, or disk 0 when it opened alone.
    fn disk(&self, volume: VolumeIndex) -> Option<VolumeIndex> {
        match volume.0 {
            LAST => self
                .last_disk
                .or(self.opens_alone.then_some(0))
                .map(VolumeIndex),
            _ => Some(volume),
        }
    }

    // The bound volume a disk is.
    fn volume(&self, disk: VolumeIndex) -> VolumeIndex {
        match self.disk(VolumeIndex(LAST)) {
            Some(last) if last == disk && self.bound.contains(&LAST) => VolumeIndex(LAST),
            _ => disk,
        }
    }

    // Where the symbolic last volume's disk is decided, from what it has
    // delivered. Alone and opening with a local header, it is a whole
    // archive at disk 0, so it streams from its front; otherwise its end
    // record says. A numbered volume bound beside one that opened alone is
    // a spanned set whose last disk starts at an entry, which the store
    // has mapped as disk 0: it gives the set to the engine, which reads the
    // bound volumes in their order.
    fn decide_last(
        &mut self,
        delivery: &Delivery<'_>,
        read: &mut dyn FnMut(&Placement, &mut Vec<u8>) -> bool,
        out: &mut Vec<Emit>,
    ) {
        if self.opens_alone {
            if self.bound.iter().any(|volume| *volume != LAST) {
                self.give_up(Emit::NeedsEngine(Why::Unsupported), out);
            } else {
                self.walk_encrypted_front(delivery, read);
            }
            return;
        }
        if delivery.volume.0 != LAST || self.last_disk.is_some() {
            return;
        }
        let alone = self.bound.iter().all(|volume| *volume == LAST);
        let signature = ByteRange::new(0, 4);
        if alone
            && read_through(signature, delivery, read)
                .is_some_and(|front| front == records::LOCAL.to_le_bytes())
        {
            self.opens_alone = true;
            if let Some(length) = self.last_length {
                self.geometry.set(VolumeIndex(0), length);
            }
            self.stale = true;
            self.walk_encrypted_front(delivery, read);
            return;
        }
        self.resolve_last(delivery, read, out);
    }

    // A bounded ZipCrypto entry starts from the front, as the download
    // arrives, whether or not its length is known yet: its keys run from
    // its first byte, so nothing else lets it decipher alongside. The
    // directory, bid for at the tail, holds the walk to account once both
    // are in. Other fronts keep waiting for their directory, which can
    // supply extents absent from local headers without a premature refusal.
    fn walk_encrypted_front(
        &mut self,
        delivery: &Delivery<'_>,
        read: &mut dyn FnMut(&Placement, &mut Vec<u8>) -> bool,
    ) {
        if self.walking || self.map.is_some() {
            return;
        }
        let Some(fixed) = read_through(ByteRange::at(0, records::LOCAL_LEN), delivery, read) else {
            return;
        };
        let Some(length) = records::local_len(&fixed) else {
            return;
        };
        let Some(bytes) = read_through(ByteRange::at(0, length), delivery, read) else {
            return;
        };
        let Some(header) = records::local(&bytes) else {
            return;
        };
        if header.encrypted()
            && (!header.deferred() || header.compressed > 0)
            && refusal(&header).is_none()
        {
            self.walking = true;
            self.stale = true;
        }
    }

    fn global(&self, volume: VolumeIndex, range: ByteRange) -> Option<ByteRange> {
        let base = self.geometry.base(self.disk(volume)?)?;
        Some(range.shift(base as i64))
    }

    fn to_volumes(&self, range: ByteRange, out: &mut Vec<(VolumeIndex, ByteRange)>) {
        let start = out.len();
        self.geometry.to_volumes(range, out);
        for (volume, _) in &mut out[start..] {
            *volume = self.volume(*volume);
        }
    }

    // Learn the symbolic last volume's disk from the end record in its own
    // tail. Every byte of it is held by the owner until then, since it has
    // no place in the container, so the tail is read back through the owner
    // where this delivery does not carry it.
    fn resolve_last(
        &mut self,
        delivery: &Delivery<'_>,
        read: &mut dyn FnMut(&Placement, &mut Vec<u8>) -> bool,
        out: &mut Vec<Emit>,
    ) {
        let Some(length) = self.last_length else {
            return;
        };
        let tail = ByteRange::new(
            length.saturating_sub(records::TAIL + records::LOCATOR_LEN),
            length,
        );
        let Some(bytes) = read_through(tail, delivery, read) else {
            return;
        };
        let Some(end) = records::find_end(&bytes) else {
            return;
        };
        // A saturated disk number is in the zip64 locator, as the count of
        // disks, just ahead of the end record.
        let disk = match end.this_disk {
            disk if disk != u32::from(u16::MAX) => Some(disk),
            _ => usize::try_from(end.at)
                .ok()
                .and_then(|at| at.checked_sub(records::LOCATOR_LEN as usize))
                .and_then(|at| {
                    records::locator(&bytes[at..])?;
                    records::u32_at(&bytes, at + 16)?.checked_sub(1)
                }),
        };
        // A numbered volume at or past the last disk is not of this set.
        let Some(disk) = disk.filter(|disk| {
            self.bound
                .iter()
                .all(|volume| *volume == LAST || volume < disk)
        }) else {
            return self.give_up(Emit::NeedsEngine(Why::Unsupported), out);
        };
        self.last_disk = Some(disk);
        self.geometry.set(VolumeIndex(disk), length);
        if !self.geometry.fits() {
            return self.give_up(Emit::NeedsEngine(Why::Unsupported), out);
        }
        self.stale = true;
    }

    fn give_up(&mut self, emit: Emit, out: &mut Vec<Emit>) {
        self.gone = true;
        out.push(emit);
    }

    // Keep a range, and bid for it unless it comes in the normal order.
    fn want(&mut self, range: ByteRange, bid: bool) {
        self.kept.want(range);
        if bid && !range.is_empty() {
            self.bids.bid(range, Weight::FIRST);
        }
    }

    // A range failed to parse: say so once for each version of its bytes,
    // then wait for a repair to deliver it again.
    fn say_damaged(&mut self, range: ByteRange, out: &mut Vec<Emit>) {
        let crc = self.kept.read(range).map_or(0, crc32);
        if !self.damage_said.insert((range.start, range.end, crc)) {
            return;
        }
        let mut pieces = Vec::new();
        self.to_volumes(range, &mut pieces);
        out.extend(
            pieces
                .into_iter()
                .map(|(volume, range)| Emit::Damaged { volume, range }),
        );
    }

    // Look again at everything, after anything changed.
    fn settle(&mut self, out: &mut Vec<Emit>) {
        if self.gone || !std::mem::take(&mut self.stale) {
            return;
        }
        self.placed.moved();
        self.find_recovery(out);
        // A map not yet held against its directory reads it: a walk's
        // gathers it as it comes and is checked once the walk reaches it;
        // one the walk left reads its entries from it.
        if self.walking {
            self.walk(out);
        }
        let unchecked = self.map.as_ref().is_none_or(|map| !map.checked);
        if !self.gone && (unchecked || self.rereading()) {
            self.read_directory(out);
        }
        if !self.walking && self.map.as_ref().is_some_and(|map| map.checked) && !self.gone {
            self.read_locals(out);
        }
        if let (Some(end), Some(total)) = (self.map.as_ref().and_then(|map| map.end), self.total())
        {
            self.kept.want(ByteRange::new(end.min(total), total));
        }
    }

    // Read the local headers from the front from now on: nothing above can
    // bring the directory forward, or it will never arrive.
    fn start_walking(&mut self, out: &mut Vec<Emit>) {
        if self.walking || self.map.is_some() {
            return;
        }
        self.walking = true;
        self.stale = true;
        self.settle(out);
    }

    // A changed directory or local header: the map stands until the
    // directory is read again, and the store moves what it routed then. A
    // walk that has not reached the directory has nothing to read again: it
    // gives its container up.
    fn rebuild_if_changed(&mut self, range: ByteRange, out: &mut Vec<Emit>) {
        let Some(map) = &self.map else {
            return;
        };
        // Only the ranges the part absorbed meets can have changed: `basis`
        // says why.
        let changed = self.basis.changed(&self.kept, range);
        if changed != Some(true) {
            return;
        }
        if !map.checked {
            return self.give_up(Emit::NeedsEngine(Why::Unmapped), out);
        }
        self.basis.clear();
    }

    // Whether the range is one the directory read needs, before a map held
    // against it.
    fn is_directory(&self, range: ByteRange) -> bool {
        self.map.as_ref().is_none_or(|map| !map.checked)
            && self
                .directory
                .iter()
                .any(|wanted| wanted.intersect(range).is_some())
    }

    // Whether a delivery reaches nothing ahead of its members but what is
    // kept: a map stands with none waiting to take over, nothing is to be
    // looked at again, and where the last disk is is not being decided.
    fn only_routes(&self, delivery: &Delivery<'_>) -> bool {
        let deciding = if self.opens_alone {
            self.bound.iter().any(|volume| *volume != LAST)
        } else {
            delivery.volume.0 == LAST && self.last_disk.is_none()
        };
        self.map.is_some() && self.next.is_none() && !self.stale && !deciding
    }
}

impl Object for Zip {
    fn kind(&self) -> Kind {
        Kind::Zip
    }

    // Stored entries take their bytes as they arrive, until a compressed or
    // unmapped one gives the archive to an engine.
    fn passes_on(&self) -> bool {
        !self.gone
    }

    // An entry whose stored bytes stream into its member, not enciphered.
    fn verbatim(&self, member: MemberId) -> bool {
        self.map
            .as_ref()
            .and_then(|map| map.entry(member))
            .is_some_and(|entry| entry.streams && entry.cipher.is_none())
    }

    fn deliver(
        &mut self,
        delivery: Delivery<'_>,
        read: &mut dyn FnMut(&Placement, &mut Vec<u8>) -> bool,
        out: &mut Vec<Emit>,
    ) {
        #[cfg(any(test, feature = "test-support"))]
        counting::delivered(delivery.bytes.len());
        if self.gone {
            return;
        }
        // What the object holds is heard before anything that could change
        // what it rests on. A delivery that only routes member bytes waits
        // behind it, for the pool: route hears a member's held parts first
        // where one of the member's own cannot wait.
        if self.holds_any() && !self.only_routes(&delivery) {
            self.run_held(Some(&mut *read), out);
        }
        self.install(out);
        self.decide_last(&delivery, read, out);
        if self.gone {
            return;
        }
        // A volume with no place yet has its bytes held until it has one.
        let Some(range) = self.global(delivery.volume, delivery.range()) else {
            return;
        };
        if range.is_empty() {
            return;
        }
        // Absorbing can make the object want more of this very delivery: the
        // tail names the directory, the directory names the local headers.
        // The first round holds the whole delivery against what is kept;
        // after it only what was wanted since is, as the rest would be kept
        // as it is. That part runs from the first range wanted to the last.
        // The walk wants its next header, near where it stands, and the few
        // ranges far from it, the end records and the directory, are each
        // wanted once, so few rounds span much of a delivery however many
        // headers it brings.
        let kept = self.under_pending(range, delivery.bytes);
        let mut part = range;
        self.located = false;
        loop {
            let generation = self.kept.generation();
            let bytes =
                &kept[(part.start - range.start) as usize..(part.end - range.start) as usize];
            #[cfg(test)]
            looked::spanned(part.len());
            // What the delivery changes of what is kept can move the map or
            // its keys: what is held is heard first.
            if self.holds_any() && self.kept.absorbs(part, bytes, delivery.provenance) {
                self.run_held(Some(&mut *read), out);
            }
            if self.kept.absorb(part, bytes, delivery.provenance).is_some() {
                self.stale = true;
                let moved = |wanted: &ByteRange| wanted.intersect(part).is_some();
                self.located &= !self.directory.iter().any(moved);
                if let Some(map) = &mut self.map {
                    map.reopen(part);
                }
                self.rebuild_if_changed(part, out);
            }
            self.settle(out);
            self.open_entries(out);
            if self.gone {
                return;
            }
            if self.kept.generation() == generation {
                break;
            }
            part = match self.kept.wanted_in(range) {
                Some(wanted) => wanted,
                // A walk that left for the directory asked for another look,
                // which takes nothing more of the delivery.
                None if self.stale => ByteRange::new(range.start, range.start),
                None => break,
            };
        }
        self.located = false;
        self.route(range, delivery.bytes, delivery.provenance, read, out);
    }

    fn volume_closed(&mut self, _volume: VolumeIndex, out: &mut Vec<Emit>) {
        if !self.gone {
            self.run_held_first(out);
            self.install(out);
        }
        self.stale = true;
        self.settle(out);
    }

    fn volume_lost(&mut self, volume: VolumeIndex, range: ByteRange, out: &mut Vec<Emit>) {
        if self.gone {
            return;
        }
        self.run_held_first(out);
        self.install(out);
        let Some(range) = self.global(volume, range) else {
            return;
        };
        if self.is_directory(range) {
            match (&self.map, self.walking) {
                (None, _) => return self.start_walking(out),
                // A walk that left for the directory has no way on without
                // it.
                (Some(_), false) => {
                    return self.give_up(Emit::NeedsEngine(Why::UnboundedEntry), out);
                }
                // A walk still on reads the rest from the front.
                (Some(_), true) => {}
            }
        }
        // A header that will never arrive leaves its entry's bytes nowhere.
        if self.lost_header(range) {
            self.give_up(Emit::Refuse(Why::Unrepairable), out);
        }
    }

    fn member_refuted(&mut self, member: MemberId, out: &mut Vec<Emit>) {
        self.refuted(member, out);
    }

    // Nothing more will arrive. A member still damaged, or one named and
    // never placed, leaves the archive unread.
    fn quiet(&mut self, standing: &dyn Standing, out: &mut Vec<Emit>) {
        if self.gone {
            return;
        }
        self.run_held_first(out);
        self.install(out);
        if let Some(why) = crate::quiet::damaged(standing)
            .or_else(|| {
                self.map
                    .as_ref()
                    .filter(|map| {
                        map.entries
                            .iter()
                            .filter(|entry| entry.member.is_some())
                            .any(|entry| {
                                entry
                                    .cipher
                                    .as_ref()
                                    .is_some_and(|cipher| cipher.open.is_none())
                            })
                    })
                    .map(|_| Why::Encrypted)
            })
            .or_else(|| crate::quiet::unplaced(standing, None))
        {
            self.give_up(Emit::Refuse(why), out);
        }
    }

    fn wants(&self, out: &mut Vec<Seek>) {
        if self.gone {
            return;
        }
        let mut pieces = Vec::new();
        for (range, weight) in self.bids.iter() {
            // A range in hand is wanted no more.
            if self.kept.read(*range).is_some() {
                continue;
            }
            pieces.clear();
            self.to_volumes(*range, &mut pieces);
            for (volume, range) in &pieces {
                // Only volumes bound so far can be bid: a seek into one not
                // yet claimed would be answered as unseekable.
                if self.bound.contains(&volume.0) {
                    out.push(Seek::data(*volume, *range, *weight));
                }
            }
        }
    }

    // A range brought forward, or one not located yet and asked for again
    // next round, is waited for.
    fn pulled(&mut self, seek: Seek, pull: Pull, out: &mut Vec<Emit>) {
        if self.gone {
            return;
        }
        self.run_held_first(out);
        self.install(out);
        if matches!(pull, Pull::Moved(_) | Pull::Unlocated) {
            return;
        }
        let Some(range) = self.global(seek.volume, seek.range) else {
            return;
        };
        // The directory is at the tail and nothing above brings it forward,
        // or it is gone: the local headers say what they can from the front.
        if self.is_directory(range) {
            self.start_walking(out);
        }
    }

    // Each member the bytes reached forgets what was said of them and is
    // open until they are said again.
    fn unposted(&mut self, volume: VolumeIndex, range: ByteRange) {
        let mut placements = Vec::new();
        self.locate(volume, range, &mut placements);
        if let (Some(global), Some(map)) = (self.global(volume, range), &mut self.map) {
            for (index, entry) in map.entries.iter_mut().enumerate() {
                if let (Some(span), Some(member)) = (entry.span(), entry.member)
                    && let Some(part) = span.intersect(global)
                    && let Some(cipher) = &mut entry.cipher
                {
                    let from = part.start - span.start;
                    cipher.unposted(from);
                    map.to_open.insert(index);
                    let said = &mut self.members[member.0 as usize];
                    said.coverage.erase(ByteRange::new(from, entry.length));
                    said.closed = false;
                    said.damaged = false;
                }
            }
        }
        crate::said::unposted(&placements, &mut self.members, |out| {
            (&mut out.coverage, &mut out.closed)
        });
    }

    // A cipher member's plaintext after the range was made under keys the
    // range fed, so forgetting the range forgets it all, through the end of
    // what the member has said.
    fn uncovers(
        &self,
        volume: VolumeIndex,
        range: ByteRange,
        out: &mut Vec<(VolumeIndex, ByteRange)>,
    ) {
        out.push((volume, range));
        let (Some(global), Some(map)) = (self.global(volume, range), &self.map) else {
            return;
        };
        for entry in &map.entries {
            let (Some(span), Some(member), Some(_)) = (entry.span(), entry.member, &entry.cipher)
            else {
                continue;
            };
            let Some(part) = span.intersect(global) else {
                continue;
            };
            let after = ByteRange::new(part.end - span.start, entry.length);
            let Some(end) = self.members[member.0 as usize]
                .coverage
                .overlapping(after)
                .map(|run| run.range.end.min(entry.length))
                .max()
                .filter(|end| *end > after.start)
            else {
                continue;
            };
            self.to_volumes(ByteRange::new(part.end, span.start + end), out);
        }
    }

    fn locate(&self, volume: VolumeIndex, range: ByteRange, out: &mut Vec<Placement>) {
        self.place(volume, range, out);
    }

    fn placement(&self) -> Option<u64> {
        (self.map.is_none() && self.next.is_none() && !self.stale).then(|| self.placed.number())
    }

    fn posted(
        &self,
        volume: VolumeIndex,
        range: ByteRange,
        read: &mut dyn FnMut(&Placement, &mut Vec<u8>) -> bool,
        into: &mut Vec<u8>,
    ) -> bool {
        self.posted_over(&[(volume, range)])
            .posted(volume, range, read, into)
    }

    fn posting(&self, ranges: &[(VolumeIndex, ByteRange)]) -> Box<dyn weaver_graph::Posting> {
        Box::new(self.posted_over(ranges))
    }

    fn extent(&self, member: MemberId, range: ByteRange, out: &mut Vec<Extent>) -> Located {
        self.member_extent(member, range, out)
    }

    fn sized(&mut self, volume: VolumeIndex, length: u64, out: &mut Vec<Emit>) {
        // A length heard again, with no map waiting to take over, changes
        // nothing what is held rests on: it waits for the pool.
        let news = self.next.is_some()
            || match self.disk(volume) {
                Some(disk) => !self.geometry.knows(disk, length),
                None => self.last_length != Some(length),
            };
        if !self.gone && news {
            self.run_held_first(out);
            self.install(out);
        }
        let Some(disk) = self.disk(volume) else {
            self.last_length = Some(length);
            return;
        };
        if self.geometry.set(disk, length) {
            // Lengths that do not add up place no volume past them.
            if !self.gone && !self.geometry.fits() {
                return self.give_up(Emit::NeedsEngine(Why::Unsupported), out);
            }
            self.stale = true;
            self.settle(out);
        }
    }

    fn offer_password(&mut self, secret: &str, out: &mut Vec<Emit>) {
        self.run_held_first(out);
        self.asked = false;
        if !self
            .candidates
            .iter()
            .any(|candidate| candidate.as_str() == secret)
        {
            self.candidates.push(Zeroizing::new(secret.to_owned()));
            self.retry_doubted(out);
        }
        if let Some(map) = &mut self.map {
            map.to_open.append(&mut map.locked);
        }
        self.open_entries(out);
    }

    fn envelope(&self, envelope: u32, range: ByteRange) -> Option<bytes::Bytes> {
        if envelope != ENVELOPE {
            return None;
        }
        self.kept.read(range).map(bytes::Bytes::copy_from_slice)
    }

    fn bound(&mut self, volume: VolumeIndex, name: &str, _front: &[u8], _length: Option<u64>) {
        let first = self.names.values().next();
        if let Some(parsed) = ZipFormat::parse(name)
            && first.is_none_or(|first| first.same_set(&parsed))
        {
            self.names.insert(volume.0, parsed);
        }
        self.bound.insert(volume.0);
        self.stale = true;
    }

    // The name a recovery set gave the volume is the set's numbering now.
    fn renamed(&mut self, volume: VolumeIndex, name: &str, _out: &mut Vec<Emit>) {
        self.names.remove(&volume.0);
        let first = self.names.values().next();
        if let Some(parsed) = ZipFormat::parse(name)
            && first.is_none_or(|first| first.same_set(&parsed))
        {
            self.names.insert(volume.0, parsed);
        }
    }

    fn claim(
        &mut self,
        name: &str,
        _first_bytes: weaver_graph::Clean<'_>,
        _length: Option<u64>,
    ) -> Claim {
        self.volume_of(name).into_iter().collect()
    }

    fn facts(&self) -> Facts {
        Facts::of(Kind::Zip, self)
    }

    // A member's keys running over held ciphertext: the slowest thing the
    // object does, done away from the loop.
    fn work_due(&self) -> bool {
        !self.gone && (self.held_ready() || self.kept_due())
    }

    fn work(&mut self, out: &mut Vec<Emit>) {
        self.run_held(None, out);
        self.emit_kept_encrypted(&mut |_, _| false, out);
    }
}

impl Zip {
    // The place a volume's name gives it in the set.
    fn volume_of(&self, name: &str) -> Option<VolumeIndex> {
        let candidate = ZipFormat::parse(name)?;
        // The member that founds the store binds at its own name's index,
        // the `.zip` at the symbolic last.
        if self.bound.is_empty() {
            return Some(VolumeIndex(candidate.index()));
        }
        // A store founded by its `.zip` has no first volume's name yet.
        let first = self.names.values().next()?;
        let index = first
            .same_set(&candidate)
            .then(|| candidate.slot(&self.names))??;
        let before_last = index == LAST || self.last_disk.is_none_or(|last| index < last);
        before_last.then_some(VolumeIndex(index))
    }
}

// `range` of the delivery's volume: the delivery's own bytes where it
// carries them, the rest read through the owner.
fn read_through(
    range: ByteRange,
    delivery: &Delivery<'_>,
    read: &mut dyn FnMut(&Placement, &mut Vec<u8>) -> bool,
) -> Option<Vec<u8>> {
    let carried = delivery.range().intersect(range);
    let mut bytes = Vec::new();
    let mut read_held = |range: ByteRange, bytes: &mut Vec<u8>| {
        range.is_empty() || read(&Placement::Held { range }, bytes)
    };
    match carried {
        Some(carried) => {
            if !read_held(ByteRange::new(range.start, carried.start), &mut bytes) {
                return None;
            }
            let from = (carried.start - delivery.offset) as usize;
            bytes.extend_from_slice(&delivery.bytes[from..from + carried.len() as usize]);
            read_held(ByteRange::new(carried.end, range.end), &mut bytes).then_some(bytes)
        }
        None => read_held(range, &mut bytes).then_some(bytes),
    }
}

// Why the store cannot stream an entry, if it cannot. Nothing to stream is
// never a reason.
fn refusal(header: &records::Header) -> Option<Why> {
    if header.shape != records::Shape::File || (header.length == 0 && !header.encrypted()) {
        return None;
    }
    if header.aes.is_some() || header.method == 99 || header.flags & (1 << 6) != 0 {
        Some(Why::Unsupported)
    } else if !header.stored() {
        Some(Why::Compressed)
    } else {
        (header.length.checked_add(if header.encrypted() {
            crypto::HEADER
        } else {
            0
        }) != Some(header.compressed))
        .then_some(Why::Unsupported)
    }
}
