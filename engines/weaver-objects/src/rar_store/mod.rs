// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The RAR store: a RAR4 or RAR5 set, one volume or many, streamed into its
// members as its bytes arrive, in any order, with no engine and no file of
// its own. Every volume's headers are walked by unrar-rs from its front, so
// nothing is ever wanted from a tail, and unrar-rs's stored layout links
// them into members: a stored file maps straight to its member, piece by
// piece across the volumes it spans; an AES file maps through the cipher
// once a password opens it. Anything compressed or solid goes to an engine.
//
// The object is pure: no I/O, no threads, no files. Bytes it cannot place yet
// are held by its owner, who hands them back once the headers place them.

pub(crate) mod claim;
pub(crate) mod facts;
mod gaps;
mod image;
mod layout;
mod lock;
pub(crate) mod made;
mod order;
mod place;
mod record;
mod walk;

#[cfg(test)]
pub(crate) mod tests;
// A small RAR writer, for this crate's tests and other crates' (never in a
// product build).
#[cfg(any(test, feature = "test-support"))]
#[path = "tests/writer.rs"]
pub mod writer;

use std::collections::{BTreeMap, BTreeSet, HashSet, btree_map};
use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use unrar_rs::{ArchiveFormat, EncryptedStore};
use weaver_graph::{
    ByteRange, Claim, Coverage, Delivery, Emit, Extent, Kind, Located, MemberId, Object, Placement,
    Posting, Provenance, Pull, Seek, Standing, VolumeIndex, Weight, Why,
};
use zeroize::Zeroizing;

use crate::beside::Beside;
use crate::crypt::{Cbc, Chain, Padding};
use crate::engine::SetName;
use crate::grid::crc32;
use crate::kept::Kept;
use crate::keys::Keys;
use crate::placed::Placed;
use crate::rar_engine::naming;
use crate::runs::CrcRuns;
pub(crate) use walk::data_end;
use walk::{Step, Walk};

// How many volumes past the one being read are bid for. A solid set never
// streams here, so only the non-solid window applies. The RAR engine bids
// as far ahead for the tails that state its volumes' places.
pub(crate) const WINDOW: u32 = 8;

// How many looks one delivery is given a header at a time before the rest of
// it is read at once: more than the few headers most deliveries hold take.
const LOOKS_BY_HEADER: usize = 16;

// One volume as the store holds it: everything it read of it, the headers
// walked and the bytes kept for that, which is what travels with the member
// when the store gives the volume back.
pub(crate) struct Volume {
    name: Option<String>,
    // Where the name puts the volume in its set's numbering, read once as
    // the name is given.
    numbered: Option<naming::VolumeName>,
    // The name it was first given, as posted, and where that puts it: a
    // recovery set may rename it, and its siblings still posted under the
    // same numbering are this set's all the same.
    posted: Option<String>,
    posted_numbered: Option<naming::VolumeName>,
    // Where the set's headers put a volume held on trust, against what its
    // name says, with the stamp of the headers that put it there: it
    // outranks the name while those headers stand (`order`).
    ordered: Option<(VolumeIndex, u64)>,
    length: Option<u64>,
    closed: bool,
    kept: Kept,
    walk: Walk,
    // What the volume's front stated when it was bound, before any of its
    // bytes reached the walk: what places a sibling beside it meanwhile.
    front: Option<unrar_rs::RarVolumeFacts>,
    // Cleared at touch, before a walk, and when a damaged delivery wants
    // more header bytes. Payload-only arrivals reuse the encoded metadata.
    facts: std::sync::Mutex<Option<weaver_graph::Sealed<facts::VolumeFacts>>>,
}

impl Volume {
    fn new() -> Self {
        Self {
            name: None,
            numbered: None,
            posted: None,
            posted_numbered: None,
            ordered: None,
            length: None,
            closed: false,
            kept: Kept::default(),
            walk: Walk::default(),
            front: None,
            facts: std::sync::Mutex::new(None),
        }
    }

    fn invalidate_facts(&mut self) {
        *self
            .facts
            .get_mut()
            .unwrap_or_else(|error| error.into_inner()) = None;
    }

    // Keep nothing in `window` of the data of the members from `member` on:
    // it is placed by the headers, as data no look ever kept is.
    fn let_data_go(&mut self, window: ByteRange, member: usize) {
        let read = self.walk.blocks.get(member..).unwrap_or_default();
        let mut data: Vec<ByteRange> = read
            .iter()
            .filter_map(|block| block.data.intersect(window))
            .collect();
        data.sort_unstable_by_key(|data| data.start);
        self.kept.let_go(&data);
        self.invalidate_facts();
    }

    // What the volume's headers have stated so far: what its walk read once
    // that says whether it is one of a set, before then what its front
    // stated. A walk stopped short of the main header, as one at enciphered
    // headers with no password is, has stated nothing yet.
    fn stated(&self) -> Option<&unrar_rs::RarVolumeFacts> {
        self.walk
            .facts
            .as_ref()
            .filter(|_| self.walk.in_set().is_some())
            .or(self.front.as_ref())
    }

    // Whether what the volume's headers have stated says it is not at
    // `index`. The one judgement of a volume's place: where the store
    // claims a volume, holds one, and gives one back, so it never claims a
    // volume where it would give it back.
    fn misplaced(&self, index: VolumeIndex) -> bool {
        self.stated()
            .is_some_and(|facts| claim::misplaced(index, facts))
    }

    // The place the set's headers put this volume, while the headers they
    // read stand.
    fn ordered(&self) -> Option<VolumeIndex> {
        self.ordered
            .filter(|(_, stamp)| *stamp == self.walk.stamp)
            .map(|(at, _)| at)
    }

    fn name_as(&mut self, name: &str) {
        self.numbered = numbering(name);
        self.name = Some(name.to_owned());
        if self.posted.is_none() {
            self.posted = Some(name.to_owned());
            self.posted_numbered = self.numbered.clone();
        }
    }

    // Where each name the volume carried puts it: the one it has now and
    // the one it was posted under.
    fn numberings(&self) -> impl Iterator<Item = &naming::VolumeName> {
        self.numbered.iter().chain(self.posted_numbered.iter())
    }

    fn posted_as(&mut self, name: &str) {
        self.posted_numbered = numbering(name);
        self.posted = Some(name.to_owned());
    }
}

// The numberings the names of the volumes held carry, each with how many
// names carry it: filed as a volume's names change, so a claim asks whether
// any volume is numbered, and whether its name is in a numbering held, by
// lookup.
#[derive(Default)]
struct Numberings {
    filed: BTreeMap<VolumeIndex, Vec<naming::VolumeName>>,
    sets: BTreeMap<naming::SetKey, usize>,
}

impl Numberings {
    // File the names `found` carries at `index` now, or none for a volume
    // no longer held.
    fn file(&mut self, index: VolumeIndex, found: Option<&Volume>) {
        let now = || found.into_iter().flat_map(Volume::numberings);
        if self
            .filed
            .get(&index)
            .map_or(&[][..], Vec::as_slice)
            .iter()
            .eq(now())
        {
            return;
        }
        for name in self.filed.remove(&index).unwrap_or_default() {
            if let btree_map::Entry::Occupied(mut held) = self.sets.entry(name.set_key()) {
                *held.get_mut() -= 1;
                if *held.get() == 0 {
                    held.remove();
                }
            }
        }
        let now: Vec<naming::VolumeName> = now().cloned().collect();
        for name in &now {
            *self.sets.entry(name.set_key()).or_default() += 1;
        }
        if !now.is_empty() {
            self.filed.insert(index, now);
        }
    }

    // Whether any volume held carries a numbered name.
    fn any(&self) -> bool {
        !self.sets.is_empty()
    }

    // Whether a volume held carries a name of `wanted`'s numbering.
    fn holds(&self, wanted: &naming::VolumeName) -> bool {
        self.sets.contains_key(&wanted.set_key())
    }
}

// A name's place in its set's numbering.
fn numbering(name: &str) -> Option<naming::VolumeName> {
    #[cfg(test)]
    counts::bump(|counts| counts.names += 1);
    naming::parse(name)
}

// Where the volumes read in a format are filed.
fn shelf(format: ArchiveFormat) -> usize {
    match format {
        ArchiveFormat::Rar14 => 0,
        ArchiveFormat::Rar4 => 1,
        ArchiveFormat::Rar5 => 2,
    }
}

// What a test counts of the store's work, on its own thread: the volumes
// walked and how many walks, layouts begun from the first volume, and bound
// names read for their numbering.
#[cfg(test)]
mod counts {
    use std::cell::RefCell;
    use std::collections::BTreeSet;

    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    pub(crate) struct Counts {
        pub(crate) walked: BTreeSet<u32>,
        pub(crate) walks: usize,
        pub(crate) layouts: usize,
        pub(crate) names: usize,
        // Volumes the layout was asked to take, each with the stamp of the
        // facts it was asked on, and how often it was not asked since its
        // answer was known.
        pub(crate) asked: Vec<(u32, u64)>,
        pub(crate) known: usize,
        // Layouts laid again short of a volume they refuted.
        pub(crate) cut: usize,
        // Runs of volumes held on trust laid in their headers' order.
        pub(crate) orders: usize,
        // Places a placement by links read of those filed beside the
        // volumes held.
        pub(crate) beside: usize,
        // What one look costs: layouts synced, entries compared with the
        // layout's members, members visited for their verdict, rebuilds of
        // the piece map, entries looked at for a key, members in the facts
        // each walk read, members a layout was handed, and volumes looked
        // at for a recovery record.
        pub(crate) syncs: usize,
        pub(crate) compared: usize,
        pub(crate) visited: usize,
        pub(crate) remaps: usize,
        pub(crate) keyed: usize,
        pub(crate) read_members: usize,
        // Members and services a walk filed to look them up by.
        pub(crate) filed: usize,
        pub(crate) laid_members: usize,
        pub(crate) recovery_looked: usize,
        // Headers looked at to find a part by where its data starts, and
        // made entries whose window was worked out.
        pub(crate) parts_compared: usize,
        pub(crate) windows_filed: usize,
    }

    thread_local! {
        static COUNTS: RefCell<Counts> = RefCell::default();
        static WHOLE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    // Whether a layout is handed a volume's whole facts every time, as it
    // was before it took what changed: a test hands the same volumes both
    // ways and compares the layouts.
    pub(crate) fn whole() -> bool {
        WHOLE.with(std::cell::Cell::get)
    }

    pub(crate) fn set_whole(whole: bool) {
        WHOLE.with(|cell| cell.set(whole));
    }

    pub(crate) fn bump(count: impl FnOnce(&mut Counts)) {
        COUNTS.with(|cell| count(&mut cell.borrow_mut()));
    }

    // What was counted since the last take.
    pub(crate) fn take() -> Counts {
        COUNTS.with(RefCell::take)
    }
}

// A file's cipher, by what the object knows of its key. A sealed one was
// open before a restart: it keeps the cipher blocks it held, which are on
// no disk, and waits, as a locked one does, for the password that keys it
// again. An open one is shared with the postings handed out of the store,
// and written on its own copy once one is out.
enum Lock {
    Plain,
    Locked,
    Open(Arc<Cbc>),
    Sealed(Box<Chain>),
}

// Where a piece is filed among its volume's: by where its data starts, then
// by entry and piece.
fn piece_order(entries: &[Entry], id: usize, at: usize) -> (u64, usize, usize) {
    let start = entries
        .get(id)
        .and_then(|entry| entry.pieces.get(at))
        .map_or(u64::MAX, |piece| piece.data.start);
    (start, id, at)
}

// One volume's part of a file: its data area there and where it starts in
// the file's packed stream.
struct Piece {
    volume: VolumeIndex,
    data: ByteRange,
    at: u64,
    // The CRC of this part's packed bytes, which every part but the last
    // carries in place of the file's, and whether it is keyed.
    crc: Option<u32>,
    uses_mac: bool,
    after: bool,
}

// What has been said for one member: what of it was placed, which an open
// cipher reads as what came out of it, and the plaintext its cipher stream
// carries past it, which no member holds. Shared, as an open cipher is.
#[derive(Clone, Default)]
struct Out {
    coverage: Coverage,
    closed: bool,
    padding: Padding,
}

struct Entry {
    // The name as the headers spell it, which every part repeats.
    name: String,
    length: Option<u64>,
    crc: Option<u32>,
    uses_mac: bool,
    store: Option<EncryptedStore>,
    pieces: Vec<Piece>,
    complete: bool,
    lock: Lock,
    hash_key: Option<Zeroizing<[u8; 32]>>,
    // The candidate that keyed the file when nothing proved it: on trial,
    // a whole-file checksum that fails on verified bytes condemns it.
    trial: Option<usize>,
    // What the file's bytes were when a checksum condemned the candidate on
    // trial over them, by offset: bytes a repair rewrites since were
    // posted wrong, and the checksum that condemned it may have failed on
    // them and not on a wrong key.
    condemned_on: Coverage,
    out: Arc<Out>,
    // The plaintext's runs for the whole-file CRC, and every part's packed
    // runs, by piece, for its own.
    plain_runs: CrcRuns,
    parts: BTreeMap<usize, CrcRuns>,
    // A member the store's run makes, compressed in a set that is not
    // solid beside members the store streams: its data is the envelope's,
    // and its bytes, checksum and close are the run's (`made`).
    made: bool,
    // A slot whose member was retracted where it stood, its id kept for the
    // member the layout lays there next: it holds no piece and is said to
    // nothing until that member is announced into it.
    waiting: bool,
}

impl Entry {
    // The slot a member retracted where it stood leaves: its name, and
    // nothing of its bytes.
    fn waiting(name: String) -> Self {
        Self {
            name,
            length: None,
            crc: None,
            uses_mac: false,
            store: None,
            pieces: Vec::new(),
            complete: false,
            lock: Lock::Plain,
            hash_key: None,
            trial: None,
            condemned_on: Coverage::new(),
            out: Arc::default(),
            plain_runs: CrcRuns::default(),
            parts: BTreeMap::new(),
            made: false,
            waiting: true,
        }
    }

    // The part of the file whose packed stream holds all of `stream`: a
    // range the entry has not taken a part for yet is no member's bytes.
    fn piece_of(&self, stream: ByteRange) -> Option<usize> {
        let piece = self
            .pieces
            .partition_point(|piece| piece.at <= stream.start)
            .checked_sub(1)?;
        let found = &self.pieces[piece];
        (stream.end <= found.at + found.data.len()).then_some(piece)
    }

    // The bytes the parts taken so far carry: the pieces run on from the
    // member's start, each where the one before ends, so the last ends
    // where they all do.
    fn packed(&self) -> u64 {
        self.pieces
            .last()
            .map_or(0, |piece| piece.at + piece.data.len())
    }

    // The member's length: what the header said, or, once the last part is
    // in, what the parts add up to when the header left the size unknown or
    // stated more. unrar writes a stored member until its last part ends
    // (CmdExtract::UnstoreFile, extract.cpp), so a member whose first part
    // overstates its size is the bytes its parts carry, which its CRC must
    // prove before the store closes it there. An enciphered member's parts
    // carry its padding past the size, which is the member's.
    fn plain_len(&self) -> Option<u64> {
        match (self.length, self.complete) {
            (Some(length), true) => Some(length.min(self.packed())),
            (length, complete) => length.or_else(|| complete.then(|| self.packed())),
        }
    }

    // Whether the store places bytes of the member itself, in the step they
    // arrive: a file it streams, not one its run makes, a directory, an
    // empty file or a retracted slot.
    fn streams(&self) -> bool {
        !self.made && !self.waiting && self.length != Some(0)
    }

    // Whether the member's parts, all in, carry fewer bytes than the size
    // its header states: it ends where they do only once its CRC proves it.
    // A made member's parts are packed, and say nothing of its size.
    fn short(&self) -> bool {
        !self.made
            && self
                .length
                .zip(self.plain_len())
                .is_some_and(|(stated, carried)| carried < stated)
    }

    // Whether the store is the one to judge the member's whole checksum: a
    // keyed one is not the member's CRC32, so it is stated to nothing below,
    // which checks the CRC32 it is stated.
    fn judges_its_checksum(&self) -> bool {
        self.uses_mac
    }

    // Whether a repair rewriting `stream` rewrites bytes a candidate was
    // condemned over as they were posted.
    fn rewrites_condemned(&self, stream: ByteRange) -> bool {
        self.condemned_on
            .overlapping(stream)
            .any(|run| run.provenance != Provenance::Repaired)
    }
}

// A file a condemned candidate keyed, as it stood: what reads its parts
// back as they were posted, and the parts not yet posted again.
struct Condemned {
    cbc: Arc<Cbc>,
    out: Arc<Out>,
    parts: BTreeSet<VolumeIndex>,
}

// A password offered.
struct Candidate {
    secret: Zeroizing<String>,
    headers_wrong: bool,
    // A file it keyed on trial failed its checksum on verified bytes. Not
    // kept: a restart offers the candidate again and keys it on trial, and
    // condemning it once more costs one more reading of its bytes.
    files_wrong: bool,
    // Something verified under it besides the headers: a key it derived
    // passed the check value its header carries, or a file's checksum passed
    // under a key it keyed on trial (`RarStore::proven`). Not kept, as
    // `files_wrong` is not.
    proven: bool,
}

// What a look changed of what `place` reads beyond the volumes it walked.
#[derive(Default)]
enum ReadsMoved {
    #[default]
    Nothing,
    Volumes(BTreeSet<VolumeIndex>),
    All,
}

impl ReadsMoved {
    // What `place` reads of `volume` changed.
    fn at(&mut self, volume: VolumeIndex) {
        match self {
            Self::Nothing => *self = Self::Volumes(BTreeSet::from([volume])),
            Self::Volumes(volumes) => {
                volumes.insert(volume);
            }
            Self::All => {}
        }
    }

    // What `place` reads of any volume changed.
    fn all(&mut self) {
        *self = Self::All;
    }

    // Whether `volume` is said moved.
    #[cfg(test)]
    fn covers(&self, volume: VolumeIndex) -> bool {
        match self {
            Self::Nothing => false,
            Self::Volumes(volumes) => volumes.contains(&volume),
            Self::All => true,
        }
    }
}

pub struct RarStore {
    // The process's derivations, shared by every walk, check and key.
    keys: Arc<Keys>,
    volumes: BTreeMap<VolumeIndex, Volume>,
    // Volumes said to be given back, until the tree takes them.
    giving: BTreeMap<VolumeIndex, Volume>,
    // The volumes held, here or in `giving`, that no stored entry's piece
    // lies in: none of their bytes went to a member's file, so they can go
    // back to be claimed elsewhere. A made entry's pieces leave a volume
    // here, since its bytes stay in the envelope. Filed where a volume comes
    // or goes and where pieces do, so no question about one scans pieces.
    unmapped: BTreeSet<VolumeIndex>,
    // The entries the store's run makes, filed as entries come and go, so
    // the question scans no entry.
    made: BTreeSet<usize>,
    // How many entries the store streams itself (`Entry::streams`), counted
    // where `made` is filed, so whether it passes bytes on scans no entry.
    streamed: usize,
    // The slots retracted where they stood, waiting for the member the
    // layout lays there: filed where `made` is.
    waiting: BTreeSet<usize>,
    // The window each made entry's decode holds, by entry, and how many
    // hold each window: filed where the made entries are, so the run's
    // reserve reads the widest without a scan.
    windows: BTreeMap<usize, u64>,
    widest: BTreeMap<u64, usize>,
    // The volumes held that are bound and not yet closed: more of them is
    // still to come. Filed where a volume is named, closes, comes or goes,
    // so asking whether everything bound has closed scans no volume.
    open: BTreeSet<VolumeIndex>,
    // Every entry's pieces by the volume they lie in, as (entry, piece),
    // filed where `unmapped` is, so finding a volume's parts scans no other
    // volume's pieces. Each volume's are filed in the order their data
    // starts, then entry and piece (`piece_order`), so the parts in a range
    // are found by where it starts.
    pieces_in: BTreeMap<VolumeIndex, Vec<(usize, usize)>>,
    // The entries locked or sealed, filed wherever an entry's lock changes
    // and where `pieces_in` is, so opening files scans no open or plain one.
    locked: BTreeSet<usize>,
    // The volumes to look at again: walk their headers, hold them to the
    // layout, say their recovery records. Filed wherever something a walk
    // or the layout reads of a volume changes, so a look visits only them.
    dirty: BTreeSet<VolumeIndex>,
    // What the walks of the volumes held say of the set: the volumes whose
    // headers say no volume follows them, and the volumes whose headers
    // were read in each format. Filed as a volume is walked, comes or goes.
    lasts: BTreeSet<VolumeIndex>,
    // The places a held volume's headers ran on into, or ran in from, while
    // nothing was held there: each said once, so siblings are asked once.
    wanted: BTreeSet<VolumeIndex>,
    formats: [BTreeSet<VolumeIndex>; 3],
    // Where the volumes held stand as they place the next, and the
    // numberings their names carry: filed as a volume is walked, named,
    // comes or goes, so a claim reads neither off every volume held.
    beside: Beside,
    numberings: Numberings,
    // The layout kept: extended past its tail as volumes are read, laid
    // afresh only where a volume it holds changed what it said.
    layout: Option<layout::Laid>,
    // The volume just past the kept layout that the layout refuted where it
    // is held on trust, with the stamp of the headers it was refuted on: not
    // laid there again until those headers change or the layout is laid
    // afresh.
    refuted: Option<(VolumeIndex, u64)>,
    // The job went quiet with a place refuted and nothing to order the
    // volumes otherwise: the volumes held on trust stand where they are
    // held, and a chain closing there short of its member's size is laid
    // at the bytes its parts carry. Not kept: a restore reads it again
    // from a member laid whole short of its size (`facts::restored`).
    trusting: bool,
    // Each place whose volume and the one after it are held the wrong way
    // round by their headers, filed as volumes are touched: nothing is
    // mapped from the first until the job is quiet and the set is ordered.
    inversions: BTreeSet<u32>,
    entries: Vec<Entry>,
    candidates: Vec<Candidate>,
    // The candidate the job offered last, one offered before among them: a
    // run decodes under it, as the engine's run takes the latest offer.
    offered: Option<usize>,
    // The candidate that opened the headers.
    headers_open: Option<usize>,
    asked: bool,
    // The candidate on trial a checksum condemned during this delivery.
    wrong_key: Option<usize>,
    // A repair rewrote bytes of a file no candidate keys that a candidate
    // was condemned over as they were posted, since the job was last quiet.
    rewritten: bool,
    // Files a condemned candidate keyed, with the cipher and record they
    // stood under, until every part of them has been posted again: their
    // bytes read back as they were posted.
    condemned: BTreeMap<usize, Condemned>,
    damage_said: HashSet<(VolumeIndex, u64, u64, u32)>,
    recovery_said: BTreeSet<(VolumeIndex, u64)>,
    gaps_said: gaps::Gaps,
    // The files may open now: a password, a cipher or a condemned key
    // changed.
    stale: bool,
    // The object gave its set up; it says nothing more.
    gone: bool,
    // A run over its made members was started: what the tree marks refuted
    // since is that run's finding, not only the store's own walk's.
    started: bool,
    // Moved wherever anything `place` reads may change: for one volume
    // where only what `place` reads of that volume changed (a volume
    // touched, its kept bytes wanted anew, a condemned file's part in it
    // posted again, a look that walked it), store-wide where what it reads
    // across volumes did (`reads_moved`, a condemned key). Data that only
    // passes through moves nothing.
    placed: Placed,
    // What a look changed of what `place` reads beyond the volumes it
    // walked: the layout, the entries' pieces, kinds, lengths or locks, for
    // the volumes named, or for every one.
    reads_moved: ReadsMoved,
    // The keys a file needs of a candidate that the cache holds no answer
    // for, as (candidate, entry): derived away from the loop while the
    // store is lent out, and the files open once it is back.
    derive_due: BTreeSet<(usize, usize)>,
    // What the pool derived for them, until the files take it: the
    // process's cache is shared and may drop an entry before then.
    derived: BTreeMap<(usize, usize), lock::Derived>,
    // The volumes whose enciphered headers wait on a candidate's check, with
    // what their headers say of the encryption: checked away from the loop
    // while the store is lent out, as file keys are, and walked again once
    // it is back.
    headers_due: BTreeMap<VolumeIndex, unrar_rs::RarVolumeHeaderEncryption>,
}

impl Default for RarStore {
    fn default() -> Self {
        Self::new()
    }
}

impl RarStore {
    pub fn new() -> Self {
        Self::with_keys(Keys::global())
    }

    // With a key cache of its own, so a test counts its own derivations.
    pub fn with_keys(keys: Arc<Keys>) -> Self {
        Self {
            keys,
            volumes: BTreeMap::new(),
            giving: BTreeMap::new(),
            unmapped: BTreeSet::new(),
            made: BTreeSet::new(),
            streamed: 0,
            waiting: BTreeSet::new(),
            windows: BTreeMap::new(),
            widest: BTreeMap::new(),
            open: BTreeSet::new(),
            pieces_in: BTreeMap::new(),
            locked: BTreeSet::new(),
            dirty: BTreeSet::new(),
            lasts: BTreeSet::new(),
            wanted: BTreeSet::new(),
            formats: Default::default(),
            beside: Beside::default(),
            numberings: Numberings::default(),
            layout: None,
            refuted: None,
            trusting: false,
            inversions: BTreeSet::new(),
            entries: Vec::new(),
            candidates: Vec::new(),
            offered: None,
            headers_open: None,
            asked: false,
            wrong_key: None,
            rewritten: false,
            condemned: BTreeMap::new(),
            damage_said: HashSet::new(),
            recovery_said: BTreeSet::new(),
            gaps_said: gaps::Gaps::default(),
            stale: false,
            gone: false,
            started: false,
            placed: Placed::default(),
            reads_moved: ReadsMoved::Nothing,
            derive_due: BTreeSet::new(),
            derived: BTreeMap::new(),
            headers_due: BTreeMap::new(),
        }
    }

    // Something `place` reads may have changed, for any volume.
    fn moved(&mut self) {
        self.placed.moved();
    }

    // Something `place` reads of `volume` alone may have changed.
    fn moved_at(&mut self, volume: VolumeIndex) {
        self.placed.moved_at(volume);
    }

    // A volume newly held lies under no piece: a layout maps only volumes
    // held, and one leaves only once nothing maps it. Its headers are walked
    // at the next look.
    fn volume(&mut self, volume: VolumeIndex) -> &mut Volume {
        match self.volumes.entry(volume) {
            btree_map::Entry::Occupied(found) => found.into_mut(),
            btree_map::Entry::Vacant(place) => {
                if !self.giving.contains_key(&volume) {
                    self.unmapped.insert(volume);
                }
                self.dirty.insert(volume);
                place.insert(Volume::new())
            }
        }
    }

    // File whether a volume is bound and still open, as it stands now: said
    // wherever its name, its close or its being held changes.
    fn file_open(&mut self, volume: VolumeIndex) {
        let open = self
            .volumes
            .get(&volume)
            .is_some_and(|found| found.name.is_some() && !found.closed);
        match open {
            true => self.open.insert(volume),
            false => self.open.remove(&volume),
        };
    }

    // Something the walk or the layout reads of a volume changed, or the
    // volume came or went: look at it again.
    fn touch(&mut self, volume: VolumeIndex) {
        if let Some(found) = self.volumes.get_mut(&volume) {
            found.invalidate_facts();
        }
        self.file_place(volume);
        self.dirty.insert(volume);
        self.moved_at(volume);
    }

    // File what places a volume beside the others, as it stands now:
    // whether it is held there for the next to go beside, and the
    // numberings its names carry. A volume no longer held places nothing.
    fn file_place(&mut self, volume: VolumeIndex) {
        let found = self.volumes.get(&volume);
        let held = found.is_some_and(|found| claim::holds(volume, found));
        self.beside.file(volume.0, held);
        self.numberings.file(volume, found);
    }

    // File what a volume's walk says of the set, as it stands now: whether
    // no volume follows it, and the format its headers were read in. A
    // volume no longer held says nothing.
    fn file(&mut self, volume: VolumeIndex) {
        self.file_place(volume);
        let walk = self.volumes.get(&volume).map(|found| &found.walk);
        match walk.is_some_and(Walk::is_last) {
            true => self.lasts.insert(volume),
            false => self.lasts.remove(&volume),
        };
        let format = walk
            .and_then(|walk| walk.facts.as_ref())
            .map(|facts| shelf(facts.archive_format()));
        for (at, held) in self.formats.iter_mut().enumerate() {
            match format == Some(at) {
                true => held.insert(volume),
                false => held.remove(&volume),
            };
        }
    }

    // Whether a volume held was read in a format other than `format`.
    fn holds_other_than(&self, format: ArchiveFormat) -> bool {
        let ours = shelf(format);
        self.formats
            .iter()
            .enumerate()
            .any(|(at, held)| at != ours && !held.is_empty())
    }

    // The volumes no piece lies in, and the entries locked, from every entry
    // again: where pieces went, at a retraction or a restore.
    fn remap(&mut self) {
        #[cfg(test)]
        counts::bump(|counts| counts.remaps += 1);
        self.pieces_in.clear();
        self.locked.clear();
        self.made.clear();
        self.waiting.clear();
        self.streamed = self.entries.iter().filter(|entry| entry.streams()).count();
        for (id, entry) in self.entries.iter().enumerate() {
            if entry.made {
                self.made.insert(id);
            }
            if entry.waiting {
                self.waiting.insert(id);
            }
            if matches!(entry.lock, Lock::Locked | Lock::Sealed(_)) {
                self.locked.insert(id);
            }
            for (at, piece) in entry.pieces.iter().enumerate() {
                self.pieces_in
                    .entry(piece.volume)
                    .or_default()
                    .push((id, at));
            }
        }
        for pieces in self.pieces_in.values_mut() {
            pieces.sort_unstable_by_key(|&(id, at)| piece_order(&self.entries, id, at));
        }
        let mapped: BTreeSet<VolumeIndex> = self
            .entries
            .iter()
            .filter(|entry| !entry.made)
            .flat_map(|entry| entry.pieces.iter().map(|piece| piece.volume))
            .collect();
        self.unmapped = self
            .volumes
            .keys()
            .chain(self.giving.keys())
            .filter(|volume| !mapped.contains(volume))
            .copied()
            .collect();
        self.file_windows(0);
    }

    // The volumes held say others exist that the store was never given: the
    // first is missing, a number between two held is missing, or the last
    // held one's end record says a volume follows it, or its last file
    // header says the file goes on in the next.
    fn scattered(&self) -> bool {
        self.last_held()
            .is_some_and(|(from_first, _, last)| !from_first || last.walk.followed())
    }

    // The volume after the last held, when the volumes are held from the
    // first with none between them missing, and the last one's end record
    // says a volume follows it, or its last file header says the file goes
    // on in the next: the volume the set lacks, as unrar names the volume
    // it cannot open.
    fn lacks(&self) -> Option<u32> {
        let (from_first, index, last) = self.last_held()?;
        index
            .0
            .checked_add(1)
            .filter(|_| from_first && last.walk.followed())
    }

    // Whether the volumes held run from the first with none between them
    // missing, and the last held, with its place.
    fn last_held(&self) -> Option<(bool, VolumeIndex, &Volume)> {
        let mut held = self
            .volumes
            .iter()
            .filter(|(_, volume)| volume.name.is_some());
        let count = held.clone().count() as u64;
        let (index, volume) = held.next_back()?;
        Some((count == u64::from(index.0) + 1, *index, volume))
    }

    fn give_up(&mut self, emit: Emit, out: &mut Vec<Emit>) {
        self.gone = true;
        out.push(emit);
    }

    // A range failed its checksum: say so once for each version of its
    // bytes, then wait for a repair to deliver it again.
    fn say_damaged(
        &mut self,
        volume: VolumeIndex,
        range: ByteRange,
        crc: u32,
        out: &mut Vec<Emit>,
    ) {
        if self
            .damage_said
            .insert((volume, range.start, range.end, crc))
        {
            out.push(Emit::Damaged { volume, range });
        }
    }

    // Look again at what changed: the volumes touched, and the files when a
    // key changed. What the store kept in its envelope and its map places
    // elsewhere now is no longer its own, and is said so ahead of any giving
    // up, past `fresh`, a volume range being delivered, which is placed
    // afresh. Only a volume whose headers moved can say so, of the bytes
    // they newly reach.
    fn settle(&mut self, fresh: Option<(VolumeIndex, ByteRange)>, out: &mut Vec<Emit>) {
        if self.gone || (!self.stale && self.dirty.is_empty()) {
            return;
        }
        let mut reached = BTreeMap::new();
        while !self.gone && (std::mem::take(&mut self.stale) | !self.dirty.is_empty()) {
            // The walks, the layout and the keys change only here.
            let touched = std::mem::take(&mut self.dirty);
            self.walk(&touched, &mut reached, out);
            // The layout holds to every volume touched so far, those the
            // walks gave back or touched again included.
            let touched: BTreeSet<VolumeIndex> = touched.union(&self.dirty).copied().collect();
            self.file_inversions(&touched);
            self.say_records_unheaded(&touched, out);
            if !self.gone {
                self.sync(&touched, out);
            }
            if !self.gone {
                self.open_files(out);
            }
            // A look moves the volumes it walked; one that changed what
            // `place` reads across volumes moves store-wide.
            match std::mem::take(&mut self.reads_moved) {
                ReadsMoved::All => self.moved(),
                ReadsMoved::Nothing => {
                    for &volume in &touched {
                        self.moved_at(volume);
                    }
                }
                ReadsMoved::Volumes(volumes) => {
                    for volume in touched.union(&volumes) {
                        self.moved_at(*volume);
                    }
                }
            }
        }
        let mut unkept = Vec::new();
        for (volume, from) in reached {
            self.unkept(volume, from, fresh, &mut unkept);
        }
        let last = self.gone.then(|| out.pop()).flatten();
        out.extend(unkept);
        out.extend(last);
    }

    // Walk the headers of the volumes touched as far as their bytes go,
    // noting for each one whose headers moved how far they reached before.
    // A volume nothing touched reads as it did.
    fn walk(
        &mut self,
        touched: &BTreeSet<VolumeIndex>,
        reached: &mut BTreeMap<VolumeIndex, u64>,
        out: &mut Vec<Emit>,
    ) {
        for &volume in touched {
            let password = self.header_password();
            let Some(found) = self.volumes.get_mut(&volume) else {
                continue;
            };
            #[cfg(test)]
            counts::bump(|counts| {
                counts.walks += 1;
                counts.walked.insert(volume.0);
            });
            let before = found.walk.reach().unwrap_or(0);
            // Password changes can schedule a walk without touching the
            // volume. The walk can change parsed facts or wanted ranges.
            found.invalidate_facts();
            let step = found.walk.step(
                &mut found.kept,
                found.length,
                password.as_deref().map(String::as_str),
                self.keys.kdf(),
                found.closed,
            );
            self.file(volume);
            let kept = &self.volumes[&volume].kept;
            match step {
                Step::Walked { moved, damaged } => {
                    // Said once per volume per settle, however many steps
                    // of its walk moved.
                    if moved && let btree_map::Entry::Vacant(entry) = reached.entry(volume) {
                        entry.insert(before);
                        out.push(Emit::HeadersMoved(volume));
                    }
                    if let Some(range) = damaged {
                        let crc = kept.read(range).map_or(0, crc32);
                        self.say_damaged(volume, range, crc, out);
                    }
                }
                Step::Locked(encryption) => self.open_headers(volume, &encryption, out),
                Step::Broken(range) => {
                    if kept.verified(range) {
                        return self.give_up(Emit::NeedsEngine(Why::Unsupported), out);
                    }
                    let crc = kept.read(range).map_or(0, crc32);
                    self.say_damaged(volume, range, crc, out);
                }
                Step::Refuse(emit) => return self.give_up(emit, out),
            }
            if self.gone {
                return;
            }
            self.give_back_misplaced(volume, out);
            self.give_back_misfits(volume, out);
            self.want_beside(volume, out);
        }
        self.give_back_past_last(out);
    }

    // A volume read to its close whose own headers say it is not where the
    // store holds it was claimed on too little: its front said nothing that
    // placed it, and a founding put it first. It goes back to its namespace
    // with everything read of it, to be claimed where it belongs. Only at
    // its close, so nothing of it is still on its way here. What travels is
    // the walk as far as it got: a password that came after the close lets
    // it through no further than the main header, and the headers below
    // wait for the next owner to want them.
    // The store never mapped any of it, since the layout stops at a volume
    // its headers do not place. The volume held first is the one the store
    // was founded on, and every other was taken as a volume of the set it
    // begins: when that one proves to be no set's first, the store was
    // never that set, and each volume it took goes back with it, read to its
    // close, for the store that holds their first volume to claim.
    fn give_back_misplaced(&mut self, volume: VolumeIndex, out: &mut Vec<Emit>) {
        let misplaced = self
            .volumes
            .get(&volume)
            .is_some_and(|found| found.closed && found.misplaced(volume));
        if !misplaced {
            return;
        }
        let going: Vec<VolumeIndex> = match volume == VolumeIndex(0) {
            true => self
                .volumes
                .iter()
                .filter(|(_, found)| found.closed)
                .map(|(index, _)| *index)
                .collect(),
            false => vec![volume],
        };
        self.give_back_held(going, out);
    }

    // A volume whose headers moved meets the volumes beside it again: one
    // of a pair that cannot sit side by side, beside nothing that ties it
    // there while the other is tied, goes back at its close, as a misplaced
    // one does, whichever of them came first. Only the two places beside
    // the volume are read.
    fn give_back_misfits(&mut self, volume: VolumeIndex, out: &mut Vec<Emit>) {
        let going: Vec<VolumeIndex> = claim::misfits(volume, &self.volumes)
            .into_iter()
            .filter(|index| self.volumes.get(index).is_some_and(|found| found.closed))
            .collect();
        if !going.is_empty() {
            self.give_back_held(going, out);
        }
    }

    // A volume whose headers run on into the place after it, or in from the
    // place before it, while nothing is held there, says that place is the
    // store's: a sibling holding a volume there it may carry lets it go to
    // the store, which takes it where its claim places it. Each place is said
    // once; only the two places beside the volume are read.
    fn want_beside(&mut self, volume: VolumeIndex, out: &mut Vec<Emit>) {
        let Some(found) = self.volumes.get(&volume) else {
            return;
        };
        let last = self.last();
        let places = claim::beside(volume, found, last);
        for place in places.into_iter().flatten() {
            if !self.volumes.contains_key(&place) && self.wanted.insert(place) {
                out.push(Emit::Wants(place));
            }
        }
    }

    // A set ends at the volume whose headers say no volume follows it. A
    // volume held past it was claimed on a number every set states alike:
    // it goes back at its close, as a misplaced one does, for the store
    // whose set it is to claim. One whose headers put it before that volume,
    // held there on trust, is the set's, and is placed when the set is
    // ordered at quiet.
    fn give_back_past_last(&mut self, out: &mut Vec<Emit>) {
        let Some(last) = self.last() else {
            return;
        };
        let going: Vec<VolumeIndex> = self
            .volumes
            .range((Bound::Excluded(last), Bound::Unbounded))
            .filter(|(_, found)| {
                found.closed && !found.stated().is_some_and(|facts| self.before_last(facts))
            })
            .map(|(index, _)| *index)
            .collect();
        if !going.is_empty() {
            self.give_back_held(going, out);
        }
    }

    // Every volume the store gives back goes through here. One the layout
    // already placed a stored member's pieces in stays, whichever path
    // asked: its bytes went to that member's file, its kept bytes no longer
    // hold them, and the tree, handed it, would refuse its member with those
    // bytes lost, the store founded again on the same bytes would give it
    // back again, and nothing would change between the rounds. It is the
    // store's, as any volume its stored members read is. One only made
    // members' pieces lie in stays too when the store's own reading of the
    // headers asks, as at a misfit while a repair is half delivered: the
    // run reads it where it is. Only a name that places it elsewhere sends
    // it back (`give_back_named`).
    fn give_back_held(&mut self, going: Vec<VolumeIndex>, out: &mut Vec<Emit>) {
        let going = going
            .into_iter()
            .filter(|index| !self.pieces_in.contains_key(index))
            .collect();
        self.give_back_named(going, out);
    }

    // A volume its name now places elsewhere goes back even when made
    // members' pieces lie in it: they kept every byte in its envelope, as
    // the engine's volumes do, and it goes back as they do. The look that
    // follows finds it gone from the store and retracts what the run made
    // of it. One a stored member's pieces lie in still stays.
    fn give_back_named(&mut self, going: Vec<VolumeIndex>, out: &mut Vec<Emit>) {
        for index in going {
            if !self.unmapped.contains(&index) {
                continue;
            }
            if let Some(found) = self.volumes.remove(&index) {
                self.giving.insert(index, found);
                out.push(Emit::GiveBack(index));
            }
            self.file(index);
            self.file_open(index);
            self.touch(index);
        }
    }

    // A volume the store can give back with what it parsed of it: none of
    // its bytes went to a stored member's file, nothing ties it to a held
    // neighbour at the place it states, unless the store already said it
    // gives it back, and what it kept may travel.
    fn giveable(&self, volume: VolumeIndex) -> Option<&(dyn std::any::Any + Send + Sync)> {
        if !self.unmapped.contains(&volume)
            || (!self.giving.contains_key(&volume) && claim::tied(volume, &self.volumes))
        {
            return None;
        }
        let held = self
            .giving
            .get(&volume)
            .or_else(|| self.volumes.get(&volume))?;
        (held.kept.len() <= claim::CARRIED).then_some(held)
    }

    // Everything bound has closed: nothing more will arrive.
    fn finished(&self) -> bool {
        self.open.is_empty()
    }

    // The last volume, once some volume's headers say it is.
    fn last(&self) -> Option<VolumeIndex> {
        self.lasts.first().copied()
    }

    // Numbered volumes that never came, once everything else has: damaged
    // whole, at the length every volume but the last shares. A volume held
    // with no name may place bytes, so it is said alone; the runs between
    // the volumes held hold nothing and are each said once, as a gap. The
    // cost is that of the volumes held, never of the last one's number. A
    // place said a gap while nothing was held there marks nothing then
    // (the tree marks only bound volumes), and a volume held there later is
    // no gap: nothing said of it before damages it or hides it.
    fn say_gaps(&mut self, out: &mut Vec<Emit>) {
        let Some(last) = self.last().filter(|_| self.finished()) else {
            return;
        };
        let Some(length) = self
            .volumes
            .iter()
            .filter(|(index, volume)| **index != last && volume.closed)
            .find_map(|(_, volume)| volume.length)
        else {
            return;
        };
        let range = ByteRange::new(0, length);
        // A volume said to be given back arrived and is only moving: it is
        // held here until the tree takes it, and no gap or damage is its.
        let mut held: Vec<(u32, bool)> = self
            .volumes
            .range(..last)
            .map(|(index, found)| (index.0, found.name.is_none()))
            .chain(self.giving.range(..last).map(|(index, _)| (index.0, false)))
            .collect();
        held.sort_unstable();
        let mut next = 0;
        for (index, nameless) in held {
            self.say_gap(next, index, range, out);
            if nameless {
                for _ in self.gaps_said.say(index, index + 1) {
                    out.push(Emit::Damaged {
                        volume: VolumeIndex(index),
                        range,
                    });
                }
            }
            next = index + 1;
        }
        self.say_gap(next, last.0, range, out);
    }

    // The volumes from `first` up to `end`, none of them held, as gaps:
    // only the parts not said before.
    fn say_gap(&mut self, first: u32, end: u32, range: ByteRange, out: &mut Vec<Emit>) {
        for (first, end) in self.gaps_said.say(first, end) {
            out.push(Emit::Gap {
                first: VolumeIndex(first),
                end: VolumeIndex(end),
                range,
            });
        }
    }
}

impl Object for RarStore {
    fn kind(&self) -> Kind {
        Kind::RarStore
    }

    // Stored members take their bytes as they arrive, until I give the set
    // to an engine or up. Before any member is laid, any may be one; once
    // members are laid, only while one of them is streamed here: a set
    // whose laid members are all made by its run keeps its volumes' bytes
    // for that run, and none goes on in the step. A later header that lays
    // the first streamed member makes the answer true from then on; the
    // step that lays it was armed under the old answer and goes without
    // the prepay on the members' volume.
    fn passes_on(&self) -> bool {
        !self.gone && (self.entries.is_empty() || self.streamed > 0)
    }

    fn facts(&self) -> weaver_graph::Facts {
        facts::of(self)
    }

    // A header check, or a file key the cache has no answer for: a key
    // derivation is the slowest thing the store does, done away from the
    // loop.
    fn work_due(&self) -> bool {
        !self.gone && (!self.headers_due.is_empty() || !self.derive_due.is_empty())
    }

    fn work(&mut self, out: &mut Vec<Emit>) {
        self.work_until(&AtomicBool::new(false), out);
    }

    // Stopped between two checks or file keys, the store says nothing more:
    // the checks and keys it did not begin stay due.
    fn work_until(&mut self, stop: &AtomicBool, out: &mut Vec<Emit>) {
        if !self.check_headers_due(stop, out) || self.gone {
            return;
        }
        if self.derive_due(stop) {
            self.settle(None, out);
        }
    }

    fn deliver(
        &mut self,
        delivery: Delivery<'_>,
        read: &mut dyn FnMut(&Placement, &mut Vec<u8>) -> bool,
        out: &mut Vec<Emit>,
    ) {
        if delivery.bytes.is_empty() {
            return;
        }
        let volume = delivery.volume;
        let range = delivery.range();
        // Absorbing can make the object want more of this very delivery: a
        // header's first bytes name its size. Each look costs as much as the
        // set has grown to, so a delivery packed with headers has the rest of
        // it kept after a few looks and read in one, and the members' data
        // kept with it let go again.
        let mut looks = 0;
        let mut widened: Option<(u64, usize)> = None;
        loop {
            looks += 1;
            let found = self.volume(volume);
            let generation = found.kept.generation();
            if let Some(at) = found
                .kept
                .absorb(range, delivery.bytes, delivery.provenance)
            {
                found.walk.changed_from(at);
                self.touch(volume);
            }
            self.settle(Some((volume, range)), out);
            if self.gone {
                // The delivery that made the store give its set up still
                // reaches the members announced before it, so what the
                // store answers for those bytes is where they went. Giving
                // up stays its last word, after which nothing is heard.
                let last = out.pop();
                self.route(
                    volume,
                    range,
                    delivery.bytes,
                    delivery.provenance,
                    read,
                    out,
                );
                out.extend(last);
                return;
            }
            // A damaged delivery over the walk's next bytes is kept whole, so
            // it is said once and its repair is seen.
            let found = self.volume(volume);
            if delivery.provenance.is_damaged() && !found.closed {
                let hole = found.walk.hole(&found.kept, false);
                if range.contains(hole) {
                    let wanted = found.kept.generation();
                    found.kept.want(ByteRange::new(hole, range.end));
                    if found.kept.generation() != wanted {
                        found.invalidate_facts();
                    }
                }
            }
            if found.kept.generation() == generation {
                break;
            }
            if looks >= LOOKS_BY_HEADER && widened.is_none() && !delivery.provenance.is_damaged() {
                let hole = found.walk.hole(&found.kept, found.closed);
                if range.contains(hole) {
                    widened = Some((hole, found.walk.blocks.len()));
                    found.kept.want(ByteRange::new(hole, range.end));
                    found.invalidate_facts();
                }
            }
            // A range wanted anew is the store's own now, not held.
            self.moved_at(volume);
        }
        if let Some((from, read_before)) = widened
            && let Some(found) = self.volumes.get_mut(&volume)
        {
            found.let_data_go(ByteRange::new(from, range.end), read_before);
            self.moved_at(volume);
        }
        self.route(
            volume,
            range,
            delivery.bytes,
            delivery.provenance,
            read,
            out,
        );
        if let Some(candidate) = self.wrong_key.take() {
            self.condemn(candidate, out);
            // The files it keyed are locked again: the next candidate opens
            // them, or the store asks for one.
            self.settle(None, out);
        }
    }

    fn volume_closed(&mut self, volume: VolumeIndex, out: &mut Vec<Emit>) {
        // A volume adopted closed was walked to its close already.
        let found = self.volume(volume);
        if !std::mem::replace(&mut found.closed, true) {
            self.file_open(volume);
            self.touch(volume);
        }
        self.settle(None, out);
        if self.gone {
            return;
        }
        self.say_gaps(out);
    }

    fn member_refuted(&mut self, member: MemberId, out: &mut Vec<Emit>) {
        self.refuted(member, out);
    }

    fn volume_lost(&mut self, volume: VolumeIndex, range: ByteRange, out: &mut Vec<Emit>) {
        let Some(found) = self.volumes.get(&volume) else {
            return;
        };
        let hole = found.walk.hole(&found.kept, found.closed);
        if found.walk.ended || !range.contains(hole) {
            return;
        }
        // The next header will never come, and nothing past it can be read:
        // the set's own first bytes, when it is the first volume's main
        // header. A loss that runs to the volume's end leaves nothing past
        // it to read.
        let why = if volume == VolumeIndex(0) && found.walk.at_main_header(hole) {
            Why::FirstBytesLost
        } else if found.length.is_some_and(|length| range.end >= length) {
            return;
        } else {
            Why::Unrepairable
        };
        self.give_up(Emit::Refuse(why), out);
    }

    // Nothing more will arrive. A set below the root whose volumes say
    // others exist, none of them beside it, gives its volumes up to be
    // lifted to the namespace above (`Why::Scattered`). A set whose first
    // volume never came has lost its first bytes: no header says what any volume after it holds.
    // Otherwise a member still damaged, a password still asked for, or a
    // member named and never placed leaves the set unread. A repair that
    // rewrote bytes a candidate was condemned over first has every candidate
    // tried again on them, once the repair is done: nothing reads them again
    // while it still writes.
    fn quiet(&mut self, standing: &dyn Standing, out: &mut Vec<Emit>) {
        if std::mem::take(&mut self.rewritten) {
            self.acquit(out);
            self.settle(None, out);
            return;
        }
        // Volumes held the wrong way round take their places now, and the
        // set is judged once they are claimed there.
        if self.order_at_quiet(out) {
            return;
        }
        // Nothing orders the volumes otherwise: those held on trust stand
        // where they are held. A place the layout stops at, refuted only
        // for a chain closing there short of its member's size, is laid
        // now; one refuted again is judged as it was.
        let stops = self.refuted.is_some_and(|(at, stamp)| {
            self.laid_through() == Some(at.0)
                && self
                    .volumes
                    .get(&at)
                    .is_some_and(|found| found.walk.stamp == stamp)
        });
        if !self.trusting && stops {
            self.trusting = true;
            let refuted = self.refuted.take();
            self.stale = true;
            self.settle(None, out);
            if self.refuted != refuted {
                return;
            }
        }
        if standing.liftable() && self.scattered() {
            self.give_up(Emit::Refuse(Why::Scattered), out);
            return;
        }
        let first = self.volumes.get(&VolumeIndex(0));
        let why = match first.is_none_or(|found| found.name.is_none()) {
            true => Some(Why::FirstBytesLost),
            false => crate::quiet::damaged(standing)
                // My run found bad what proof above found whole: it cannot
                // read a member it makes, as the engine's run cannot. With
                // no run started, what is refuted is the store's own walk's
                // finding, which a repair answers.
                .or_else(|| {
                    (self.started && standing.refuted() && !standing.lost())
                        .then_some(Why::InvalidArchive)
                })
                .or_else(|| self.shut())
                // My run asked for a password for a member it makes, and
                // none it was offered opened it: the set is shut by it, as
                // a set an engine runs is.
                .or_else(|| (self.started && standing.asking()).then_some(Why::Encrypted))
                .or_else(|| crate::quiet::unplaced(standing, self.lacks())),
        };
        if let Some(why) = why {
            self.give_up(Emit::Refuse(why), out);
        }
    }

    fn wants(&self, out: &mut Vec<Seek>) {
        // The first volume not read to its end.
        let reading = (0..)
            .find(|index| {
                self.volumes
                    .get(&VolumeIndex(*index))
                    .is_none_or(|found| !found.walk.ended)
            })
            .unwrap_or(0);
        for distance in 1..=WINDOW {
            let volume = VolumeIndex(reading + distance);
            let Some(found) = self.volumes.get(&volume) else {
                continue;
            };
            let (true, Some(length), false) = (found.name.is_some(), found.length, found.closed)
            else {
                continue;
            };
            out.push(Seek::data(
                volume,
                ByteRange::new(0, length),
                Weight(distance),
            ));
        }
    }

    fn pulled(&mut self, _seek: Seek, _pull: Pull, _out: &mut Vec<Emit>) {
        // The bids only bring volumes forward; one that cannot be brought
        // forward arrives in the normal order, which the store reads anyway.
    }

    fn locate(&self, volume: VolumeIndex, range: ByteRange, out: &mut Vec<Placement>) {
        self.place(volume, range, out);
    }

    fn placement(&self) -> Option<u64> {
        Some(self.placed.number())
    }

    fn placement_moves(&self, since: u64) -> weaver_graph::PlacementMoves {
        self.placed.since(since)
    }

    fn extent(&self, member: MemberId, range: ByteRange, out: &mut Vec<Extent>) -> Located {
        self.member_extent(member, range, out)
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

    fn posting(&self, ranges: &[(VolumeIndex, ByteRange)]) -> Box<dyn Posting> {
        Box::new(self.posted_over(ranges))
    }

    fn unposted(&mut self, volume: VolumeIndex, range: ByteRange) {
        self.unsay(volume, range);
    }

    // A file's plaintext runs, as its facts keep them from version 5 on:
    // only those its bytes verified, each CRC32 the bytes had as they came.
    // A restart folds them for the file's own check rather than read it.
    fn vouched(&self, member: MemberId, out: &mut Vec<(ByteRange, u32)>) {
        let Some(entry) = self.entries.get(member.0 as usize) else {
            return;
        };
        out.extend(
            entry
                .plain_runs
                .kept()
                .into_iter()
                .filter(|&(_, _, _, verified)| verified)
                .map(|(start, len, crc, _)| (ByteRange::at(start, len), crc)),
        );
    }

    // A stored file not enciphered, whose CRC is plain: its bytes are its
    // volumes' bytes as they lie.
    fn verbatim(&self, member: MemberId) -> bool {
        self.entries
            .get(member.0 as usize)
            .is_some_and(|entry| entry.store.is_none() && !entry.uses_mac)
    }

    fn sized(&mut self, volume: VolumeIndex, length: u64, out: &mut Vec<Emit>) {
        // A length said anew is the producer's word now: the volume is
        // walked again against it.
        let found = self.volume(volume);
        if found.length == Some(length) {
            return;
        }
        found.length = Some(length);
        self.touch(volume);
        self.settle(None, out);
    }

    fn offer_password(&mut self, secret: &str, out: &mut Vec<Emit>) {
        // The offer answers the question the store asked: a candidate that
        // opens nothing leaves it free to ask for the next one.
        self.asked = false;
        self.offered = Some(self.candidate(secret));
        self.dirty.extend(self.volumes.keys().copied());
        self.stale = true;
        self.settle(None, out);
    }

    fn envelope(&self, envelope: u32, range: ByteRange) -> Option<bytes::Bytes> {
        self.volumes
            .get(&VolumeIndex(envelope))?
            .kept
            .read(range)
            .map(bytes::Bytes::copy_from_slice)
    }

    fn bound(&mut self, volume: VolumeIndex, name: &str, front: &[u8], _length: Option<u64>) {
        let facts = self.front_facts(front);
        let bound = self.volume(volume);
        bound.name_as(name);
        bound.front = facts;
        self.file_open(volume);
        self.touch(volume);
    }

    fn engine_volume(&self, volume: VolumeIndex) -> Option<weaver_graph::Carried> {
        let held = self.volumes.get(&volume)?;
        Some(Box::new(crate::engine::CarriedVolume {
            front: held.stated().cloned(),
            ended: held.walk.ended,
            length: held.length,
            window: held.stated().and_then(crate::rar_engine::window),
        }))
    }

    // A mixed set's run, once the set's members are known (`made.rs`).
    fn engine(&self) -> Option<&dyn weaver_graph::Engine> {
        self.runs().then_some(self as &dyn weaver_graph::Engine)
    }

    fn engine_mut(&mut self) -> Option<&mut dyn weaver_graph::Engine> {
        self.runs().then_some(self as &mut dyn weaver_graph::Engine)
    }

    // The place the volume's headers or name give it, held or not: whether
    // it takes it is the tree's to judge. A member offered by the bytes
    // past its hole has no headers to give one.
    fn claim(&mut self, name: &str, clean: weaver_graph::Clean<'_>, _length: Option<u64>) -> Claim {
        match clean.at {
            0 => self.claim_told(name, clean.front(), clean.tail),
            _ => self.claim_past_hole(name),
        }
    }

    // A volume contributes to no member yet and can travel with all the
    // parse it owns. This is also the guard on a transfer the tree asks for.
    // A volume tied to a held neighbour at the place it states stays
    // with that neighbour: it is that set's, however its place was taken.
    // One a made member's pieces lie in feeds the run, as an engine's volume
    // does, and travels to no sibling; it can still go back.
    fn carried(&self, volume: VolumeIndex) -> Option<&(dyn std::any::Any + Send + Sync)> {
        if self.pieces_in.contains_key(&volume) {
            return None;
        }
        self.giveable(volume)
    }

    fn carriable(&self, out: &mut Vec<VolumeIndex>) {
        out.extend(
            self.unmapped
                .iter()
                .copied()
                .filter(|volume| self.carried(*volume).is_some()),
        );
    }

    fn give_back(&mut self, volume: VolumeIndex) -> Option<weaver_graph::Carried> {
        // One a made member's pieces lie in goes only once the store said
        // it gives it back.
        if !self.giving.contains_key(&volume) && self.pieces_in.contains_key(&volume) {
            return None;
        }
        self.giveable(volume)?;
        let given = self
            .giving
            .remove(&volume)
            .or_else(|| self.volumes.remove(&volume));
        if !self.volumes.contains_key(&volume) && !self.giving.contains_key(&volume) {
            self.unmapped.remove(&volume);
        }
        self.file(volume);
        self.file_open(volume);
        self.touch(volume);
        given.map(|volume| Box::new(volume) as weaver_graph::Carried)
    }

    // A volume links alone placed: no layout maps it, so it goes as it is.
    fn provisional(
        &self,
        volume: VolumeIndex,
        name: &str,
        first_bytes: &[u8],
        carried: Option<&weaver_graph::Carried>,
    ) -> bool {
        let Some(holder) = self.volumes.get(&volume) else {
            return false;
        };
        let given = carried.and_then(|carried| carried.downcast_ref::<Volume>());
        self.yields(volume, holder, name, first_bytes, given)
    }

    fn reclaim(
        &self,
        name: &str,
        front: &[u8],
        length: Option<u64>,
        carried: &(dyn std::any::Any + Send + Sync),
    ) -> Claim {
        self.reclaim_told(name, front, &[], length, carried)
    }

    fn reclaim_told(
        &self,
        name: &str,
        front: &[u8],
        tail: &[u8],
        _length: Option<u64>,
        carried: &(dyn std::any::Any + Send + Sync),
    ) -> Claim {
        match carried.downcast_ref::<Volume>() {
            Some(given) => self.reclaim_volume(name, (front, tail), given),
            None => carried
                .downcast_ref::<crate::engine::CarriedVolume<unrar_rs::RarVolumeFacts>>()
                .map_or_else(Claim::default, |given| {
                    self.reclaim_front(name, (front, tail), given.front.as_ref())
                }),
        }
    }

    // The volume as its giver read it: its headers walked, its bytes kept,
    // its length and close. None of its bytes is read again. No password
    // travels with it: its headers are walked again under this store's own,
    // so headers no password of the store opens ask the job, and every
    // password the store holds is one the job offered it.
    fn adopt(
        &mut self,
        volume: VolumeIndex,
        name: &str,
        front: &[u8],
        length: Option<u64>,
        carried: weaver_graph::Carried,
    ) {
        let Ok(mut held) = carried.downcast::<Volume>() else {
            return self.bound(volume, name, front, length);
        };
        held.name_as(name);
        *self.volume(volume) = *held;
        self.file(volume);
        self.file_open(volume);
        self.touch(volume);
    }

    fn renamed(&mut self, volume: VolumeIndex, name: &str, out: &mut Vec<Emit>) {
        let Some(found) = self.volumes.get_mut(&volume) else {
            return;
        };
        found.name_as(name);
        // Finishing a RAR4 walk need not reveal an ordinal. A corrected
        // name then places it more precisely than the links that held it;
        // only a position the headers actually state outranks that name.
        let stated = found.stated().is_some_and(claim::states_position);
        let misplaced = found
            .numbered
            .as_ref()
            .is_some_and(|named| named.index() != volume.0)
            && !stated
            && found.ordered() != Some(volume);
        // The name is what settles a volume its headers do not place, and
        // what it settles is said now, as a length said anew is: a
        // checkpoint before the next delivery records the name, and a
        // restore reads it again as said already.
        self.file_open(volume);
        self.touch(volume);
        if misplaced && self.giveable(volume).is_some() {
            self.give_back_named(vec![volume], out);
        }
        self.settle(None, out);
    }

    fn refused(&mut self) {
        self.gone = true;
    }
}
