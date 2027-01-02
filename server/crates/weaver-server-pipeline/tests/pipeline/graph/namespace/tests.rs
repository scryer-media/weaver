// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Mutex;
use weaver_server_db::persistence::store_fault::{SqlCause, StoreFault};
use weaver_server_disk::operations::disk::volume::LoopSite;
use weaver_server_disk::store::Location;

use weaver_graph::holds::{HoldBudgets, ScratchHold};

use crate::pipeline::graph::checkpoint::HoldRecord;
use weaver_graph::recovery::{
    MemberAccess, Recovery, RepairOperation, RepairOutcome, SliceVerdict,
};
use weaver_graph::{
    Delivery, Emit, Extent, Kind, Located, Object, ObjectId, Pull, RecoveryKind, Seek,
};

use super::hooks::*;
use super::*;
use crate::pipeline::graph::lines::Lines;

mod again;
mod article_hashes;
mod disk_start;
mod held_release;
mod read_back;
mod recovery;
mod recovery_contracts;
mod refusal;
mod release_kept;
mod replay;
mod split;
mod store_proof;
mod streams;
mod threads;
mod verification;
mod windows;
thread_local! {
    static STORE_DELIVERIES: std::cell::RefCell<Option<Vec<(ByteRange, Provenance)>>> = const { std::cell::RefCell::new(None) };
    // Each delivery the pretend 7z store heard, with the CRC32 its bytes
    // came proven by, when every byte of them was.
    static LATE_HEARD: std::cell::RefCell<Vec<(ByteRange, Option<u64>)>> = const { std::cell::RefCell::new(Vec::new()) };
}

const SIGNATURE: &[u8] = b"Rar!\x1a\x07\x00";
const HEADER: u64 = SIGNATURE.len() as u64;

// A pretend store with one volume: a seven-byte header kept as envelope 0,
// then one member, "inner.bin" unless built with another name, of the
// length it is built with, to the end. The word RETRACT anywhere in a
// delivery takes the member back.
struct Store {
    announced: bool,
    name: &'static str,
    length: u64,
    checksum_on_repair: Option<u32>,
}

impl Object for Store {
    // It keeps no record of what it said of its posted bytes.
    fn unposted(&mut self, _: weaver_graph::VolumeIndex, _: weaver_graph::ByteRange) {}

    fn kind(&self) -> Kind {
        Kind::RarStore
    }

    fn deliver(
        &mut self,
        delivery: Delivery<'_>,
        _: &mut dyn FnMut(&weaver_graph::Placement, &mut Vec<u8>) -> bool,
        out: &mut Vec<Emit>,
    ) {
        STORE_DELIVERIES.with_borrow_mut(|seen| {
            if let Some(seen) = seen {
                seen.push((delivery.range(), delivery.provenance));
            }
        });
        if delivery
            .bytes
            .array_windows::<7>()
            .any(|window| window == b"RETRACT")
        {
            out.push(Emit::Retract(MemberId(0)));
            return;
        }
        if !self.announced {
            self.announced = true;
            out.push(Emit::Member {
                member: MemberId(0),
                name: self.name.into(),
                length: Some(self.length),
            });
        }
        if delivery.provenance == Provenance::Repaired
            && let Some(crc32) = self.checksum_on_repair.take()
        {
            out.push(Emit::Checksum {
                member: MemberId(0),
                crc32,
            });
        }
        let skip = HEADER
            .saturating_sub(delivery.offset)
            .min(delivery.bytes.len() as u64);
        if skip < delivery.bytes.len() as u64 {
            out.push(Emit::Bytes {
                member: MemberId(0),
                offset: delivery.offset + skip - HEADER,
                bytes: Bytes::copy_from_slice(&delivery.bytes[skip as usize..]).into(),
                provenance: delivery.provenance,
            });
        }
    }

    fn volume_closed(&mut self, _: VolumeIndex, _: &mut Vec<Emit>) {}
    fn volume_lost(&mut self, _: VolumeIndex, _: ByteRange, _: &mut Vec<Emit>) {}
    fn wants(&self, _: &mut Vec<Seek>) {}
    fn pulled(&mut self, _: Seek, _: Pull, _: &mut Vec<Emit>) {}

    fn locate(&self, _: VolumeIndex, range: ByteRange, out: &mut Vec<Placement>) {
        if let Some(header) = range.intersect(ByteRange::new(0, HEADER)) {
            out.push(Placement::Envelope {
                envelope: 0,
                range: header,
            });
        }
        if let Some(body) = range.intersect(ByteRange::new(HEADER, u64::MAX)) {
            out.push(Placement::Member {
                member: MemberId(0),
                range: body.shift(-(HEADER as i64)),
            });
        }
    }

    fn extent(&self, member: MemberId, range: ByteRange, out: &mut Vec<Extent>) -> Located {
        if member != MemberId(0) {
            return Located::Never;
        }
        if let Some(range) = range.intersect(ByteRange::new(0, self.length)) {
            out.push(Extent {
                volume: VolumeIndex(0),
                range: range.shift(HEADER as i64),
            });
        }
        Located::Whole
    }

    fn envelope(&self, _: u32, _: ByteRange) -> Option<Bytes> {
        None
    }
}

// A 7z signature header: the magic, format version 0.4, the start header's
// CRC, and a start header of zeros the CRC covers. The sniffer reads the
// whole 32 bytes and checks that CRC before it names the kind.
fn seven_z() -> [u8; 32] {
    let mut header = [0u8; 32];
    header[..8].copy_from_slice(b"7z\xbc\xaf\x27\x1c\x00\x04");
    let crc = crc32(&header[12..]);
    header[8..12].copy_from_slice(&crc.to_le_bytes());
    header
}
const MAP: &[u8] = b"MAP";
// The pretend 7z lays out as signature, body, map: the map at the end says
// where the body's member lies.
fn body() -> ByteRange {
    ByteRange::at(seven_z().len() as u64, 5)
}

fn map_at() -> ByteRange {
    ByteRange::at(body().end, MAP.len() as u64)
}

// A pretend store whose map comes last: until the map arrives the body has
// no place and is held; once it has, the body is "inner.bin".
struct Late {
    mapped: bool,
    // Its placement numbers: this one while unmapped, the next once mapped.
    number: u64,
}

static LATE_NUMBERS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl Late {
    fn new() -> Self {
        let number = LATE_NUMBERS.fetch_add(2, std::sync::atomic::Ordering::Relaxed);
        Self {
            mapped: false,
            number,
        }
    }
}

impl Object for Late {
    // It keeps no record of what it said of its posted bytes.
    fn unposted(&mut self, _: weaver_graph::VolumeIndex, _: weaver_graph::ByteRange) {}

    fn kind(&self) -> Kind {
        Kind::SevenZipStore
    }

    fn deliver(
        &mut self,
        delivery: Delivery<'_>,
        _: &mut dyn FnMut(&weaver_graph::Placement, &mut Vec<u8>) -> bool,
        out: &mut Vec<Emit>,
    ) {
        let range = ByteRange::at(delivery.offset, delivery.bytes.len() as u64);
        let crc32 = weaver_graph::Algorithm::Crc32;
        let proven = delivery
            .bytes
            .proven(crc32)
            .then(|| delivery.bytes.digest(crc32).value);
        LATE_HEARD.with_borrow_mut(|heard| heard.push((range, proven)));
        if !self.mapped && range.intersect(map_at()) == Some(map_at()) {
            self.mapped = true;
            out.push(Emit::Member {
                member: MemberId(0),
                name: "inner.bin".into(),
                length: Some(body().len()),
            });
        }
        if let Some(part) = range.intersect(body()).filter(|_| self.mapped) {
            let start = (part.start - delivery.offset) as usize;
            out.push(Emit::Bytes {
                member: MemberId(0),
                offset: part.start - body().start,
                bytes: Bytes::copy_from_slice(&delivery.bytes[start..start + part.len() as usize])
                    .into(),
                provenance: delivery.provenance,
            });
        }
    }

    fn volume_closed(&mut self, _: VolumeIndex, _: &mut Vec<Emit>) {}
    fn volume_lost(&mut self, _: VolumeIndex, _: ByteRange, _: &mut Vec<Emit>) {}
    fn wants(&self, _: &mut Vec<Seek>) {}
    fn pulled(&mut self, _: Seek, _: Pull, _: &mut Vec<Emit>) {}

    fn placement(&self) -> Option<u64> {
        Some(self.number + u64::from(self.mapped))
    }

    fn locate(&self, _: VolumeIndex, range: ByteRange, out: &mut Vec<Placement>) {
        if let Some(header) = range.intersect(ByteRange::new(0, body().start)) {
            out.push(Placement::Envelope {
                envelope: 0,
                range: header,
            });
        }
        if let Some(part) = range.intersect(body()) {
            out.push(if self.mapped {
                Placement::Member {
                    member: MemberId(0),
                    range: part.shift(-(body().start as i64)),
                }
            } else {
                Placement::Held { range: part }
            });
        }
        if let Some(map) = range.intersect(ByteRange::new(body().end, u64::MAX)) {
            out.push(Placement::Envelope {
                envelope: 0,
                range: map,
            });
        }
    }

    fn extent(&self, _: MemberId, _: ByteRange, _: &mut Vec<Extent>) -> Located {
        Located::Never
    }

    fn envelope(&self, _: u32, _: ByteRange) -> Option<Bytes> {
        None
    }
}

// A pretend 7z that keeps its volume whole, every byte in envelope 0 at the
// volume's own offset, as an engine keeps its volumes. It says nothing; it
// only hears each delivery, as `WHOLE_HEARD` records.
struct Whole;

thread_local! {
    static WHOLE_HEARD: std::cell::RefCell<Vec<(ByteRange, Provenance)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

impl Object for Whole {
    fn unposted(&mut self, _: weaver_graph::VolumeIndex, _: weaver_graph::ByteRange) {}

    fn kind(&self) -> Kind {
        Kind::SevenZipStore
    }

    fn deliver(
        &mut self,
        delivery: Delivery<'_>,
        _: &mut dyn FnMut(&weaver_graph::Placement, &mut Vec<u8>) -> bool,
        _: &mut Vec<Emit>,
    ) {
        let range = ByteRange::at(delivery.offset, delivery.bytes.len() as u64);
        WHOLE_HEARD.with_borrow_mut(|heard| heard.push((range, delivery.provenance)));
    }

    fn volume_closed(&mut self, _: VolumeIndex, _: &mut Vec<Emit>) {}
    fn volume_lost(&mut self, _: VolumeIndex, _: ByteRange, _: &mut Vec<Emit>) {}
    fn wants(&self, _: &mut Vec<Seek>) {}
    fn pulled(&mut self, _: Seek, _: Pull, _: &mut Vec<Emit>) {}

    fn locate(&self, _: VolumeIndex, range: ByteRange, out: &mut Vec<Placement>) {
        out.push(Placement::Envelope { envelope: 0, range });
    }

    fn extent(&self, _: MemberId, _: ByteRange, _: &mut Vec<Extent>) -> Located {
        Located::Never
    }

    fn envelope(&self, _: u32, _: ByteRange) -> Option<Bytes> {
        None
    }
}

// Builds the pretend store, and the pretend recovery set with the job's
// record of what it was fed and the fix it makes when asked to repair.
struct Build {
    par: Arc<Mutex<Seen>>,
    fix: Option<Fix>,
    inner: u64,
    inner_name: &'static str,
    checksum_on_repair: Option<u32>,
    heard: Arc<Mutex<Vec<u64>>>,
    // A 7z is `Whole` rather than `Late`.
    whole: bool,
}

impl Builder for Build {
    fn build(&mut self, kind: Kind, _: ObjectId) -> Option<Box<dyn Object>> {
        match kind {
            Kind::RarStore => Some(Box::new(Store {
                announced: false,
                name: self.inner_name,
                length: self.inner,
                checksum_on_repair: self.checksum_on_repair,
            })),
            Kind::SevenZipStore if self.whole => Some(Box::new(Whole)),
            Kind::SevenZipStore => Some(Box::new(Late::new())),
            Kind::Xz => Some(Box::new(streams::Decoded::new(Arc::clone(&self.heard)))),
            Kind::Par2 => Some(Box::new(Par {
                volume: None,
                others: Vec::new(),
                fixing: None,
                fix: self.fix,
                seen: Arc::clone(&self.par),
                last: None,
                due: false,
                described: false,
                newly: Vec::new(),
            })),
            _ => None,
        }
    }

    fn read(
        &self,
        _: &weaver_graph::Tree,
        _: weaver_graph::NodeId,
        _: weaver_graph::VolumeIndex,
        _: &weaver_graph::Placement,
        _: &mut Vec<u8>,
    ) -> bool {
        false
    }
}

// The source's segments: one per delivered range, with a checksum the
// source vouches for.
const SOURCE_CRC: u32 = 0x5eed_c0de;

struct Source;

impl Segments for Source {
    fn segments_for(&self, node: NodeId, _: VolumeIndex, range: ByteRange, out: &mut Vec<Segment>) {
        // As the article root: its checksums are of the root's bytes only.
        if node != NodeId::ROOT {
            return;
        }
        out.push(Segment {
            range,
            crc32: SOURCE_CRC,
            verified: true,
        });
    }
}

// What the pretend set does with a fix it set aside.
#[derive(Clone, Copy)]
enum SetAside {
    Kept,
    Left,
}

// What the pretend recovery set saw: its evidence, and what it read when
// asked to repair, and what happens between its two reads.
#[derive(Default)]
struct Seen {
    report_error: bool,
    // Whether it sets its fix aside first, and what becomes of that.
    aside: Option<SetAside>,
    proof: Option<ByteRange>,
    fed: Vec<Segment>,
    read: Option<Vec<u8>>,
    volume: Option<Vec<u8>>,
    between: Option<Box<dyn FnMut() + Send>>,
    // What of its volume it asks to hear again once restored.
    again: Option<ByteRange>,
    // Whether it says it is a PAR3 set rather than a PAR2 one.
    par3: bool,
    // Whether the member it fixes was withheld from it when it repaired.
    withheld: Option<bool>,
    // Whether it says when a bind is due: its volume's bytes past the
    // front describe the obfuscated member, and only they leave a bind
    // something to do. Otherwise a bind is always due, and it recognises
    // the member by its bytes alone.
    gated: bool,
    // Where each of its volume's deliveries it took began, and how many
    // binds reached it, while gated.
    took: Vec<u64>,
    binds: usize,
    // What the decoder's hashes it was handed came to: the member, the
    // range, and the value the hash carried.
    hashed: Vec<(MemberId, ByteRange, u64)>,
}

// The repair the pretend set makes: read the named member, write a fix.
#[derive(Clone, Copy)]
struct Fix {
    name: &'static str,
    read: ByteRange,
    fix: (u64, &'static [u8]),
}

// A recovery object the tree holds as a node: bound to its own member, it
// covers the members beside it except any called `other.*`, keeps its own
// bytes in its member's file, and recognises a member by what has arrived
// of it, renaming it.
//
// Its front is a whole PAR2 packet header, which the sniffer reads before
// it names the kind: magic, a packet length of 64, and the hash, set id and
// type fields, which nothing here reads.
const PAR2_SIGNATURE: &[u8] = &{
    let mut header = [0u8; 64];
    let magic = *b"PAR2\0PKT\x40";
    let mut at = 0;
    while at < magic.len() {
        header[at] = magic[at];
        at += 1;
    }
    header
};

struct Par {
    volume: Option<MemberId>,
    others: Vec<MemberId>,
    fixing: Option<MemberId>,
    fix: Option<Fix>,
    seen: Arc<Mutex<Seen>>,
    // What its last repair came to, until a bind changes what it covers.
    last: Option<RepairOutcome>,
    // While gated: whether what it took since its last bind leaves the bind
    // something to do, and whether its volume described the members yet.
    due: bool,
    described: bool,
    // The members its last bind came to cover, by their names then.
    newly: Vec<(MemberId, String)>,
}

impl Object for Par {
    // It keeps no record of what it said of its posted bytes.
    fn unposted(&mut self, _: weaver_graph::VolumeIndex, _: weaver_graph::ByteRange) {}

    fn kind(&self) -> Kind {
        match self.seen.lock().unwrap().par3 {
            true => Kind::Par3,
            false => Kind::Par2,
        }
    }

    fn deliver(
        &mut self,
        delivery: Delivery<'_>,
        _: &mut dyn FnMut(&weaver_graph::Placement, &mut Vec<u8>) -> bool,
        _: &mut Vec<Emit>,
    ) {
        let mut seen = self.seen.lock().unwrap();
        if seen.gated {
            seen.took.push(delivery.offset);
            if delivery.offset >= FIRST_BYTES as u64 && !self.described {
                self.described = true;
                self.due = true;
            }
        }
    }
    fn volume_closed(&mut self, _: VolumeIndex, _: &mut Vec<Emit>) {}
    fn volume_lost(&mut self, _: VolumeIndex, _: ByteRange, _: &mut Vec<Emit>) {}
    fn wants(&self, _: &mut Vec<Seek>) {}
    fn pulled(&mut self, _: Seek, _: Pull, _: &mut Vec<Emit>) {}

    fn restored(&mut self, out: &mut Vec<Emit>) {
        if let Some(range) = self.seen.lock().unwrap().again {
            out.push(Emit::Again {
                volume: VolumeIndex(0),
                range,
            });
        }
    }

    fn locate(&self, _: VolumeIndex, range: ByteRange, out: &mut Vec<Placement>) {
        out.push(Placement::Envelope { envelope: 0, range });
    }

    fn extent(&self, _: MemberId, _: ByteRange, _: &mut Vec<Extent>) -> Located {
        Located::Never
    }

    fn envelope(&self, _: u32, _: ByteRange) -> Option<Bytes> {
        None
    }

    fn recovery(&self) -> Option<&dyn Recovery> {
        Some(self)
    }

    fn recovery_mut(&mut self) -> Option<&mut dyn Recovery> {
        Some(self)
    }
}

impl Recovery for Par {
    fn rebuilds(&self) -> bool {
        true
    }

    fn carried_inside(&self) -> bool {
        false
    }

    fn outgrows_recovery(&self) -> bool {
        self.seen.lock().unwrap().par3
    }

    fn bind_due(&self) -> bool {
        !self.seen.lock().unwrap().gated || self.due
    }

    fn bind(&mut self, namespace: &mut weaver_graph::Namespace, renamed: &mut Vec<MemberId>) {
        let gated = {
            let mut seen = self.seen.lock().unwrap();
            seen.binds += usize::from(seen.gated);
            seen.gated
        };
        self.due = false;
        let described = !gated || self.described;
        let covered = (self.volume, self.others.clone());
        self.volume = namespace.find_by_name("set.par2").map(|own| own.id);
        self.fixing = self
            .fix
            .and_then(|fix| namespace.find_by_name(fix.name))
            .map(|member| member.id);
        let recognised: Vec<MemberId> = namespace
            .members()
            .filter(|member| {
                described && member.name == "3f9a.bin" && member.coverage.bytes_covered() > 0
            })
            .map(|member| member.id)
            .collect();
        // What it does not describe, and the obfuscated member until its
        // bytes say what it is. The walk reports each member it comes to
        // cover, by its name before the renames below.
        let (was_volume, was_others) = (covered.0, &covered.1);
        let mut others = Vec::new();
        self.newly.clear();
        for member in namespace.members() {
            let other = (member.name.starts_with("other.") || member.name == "3f9a.bin")
                && !recognised.contains(&member.id);
            if other {
                others.push(member.id);
            }
            let was =
                was_volume.is_some_and(|own| own != member.id) && !was_others.contains(&member.id);
            let now = self.volume.is_some_and(|own| own != member.id) && !other;
            if now && !was {
                self.newly.push((member.id, member.name.clone()));
            }
        }
        self.others = others;
        for member in recognised {
            namespace.rename(member, "show.mkv");
            renamed.push(member);
        }
        if covered != (self.volume, self.others.clone()) {
            self.last = None;
        }
    }

    fn take_newly(&mut self, out: &mut Vec<(MemberId, String)>) {
        out.append(&mut self.newly);
    }

    fn covers(&self, member: MemberId) -> bool {
        self.volume.is_some_and(|own| own != member) && !self.others.contains(&member)
    }

    // Bound, it describes every member but its own and the others.
    fn covers_some(&self) -> bool {
        self.volume.is_some()
    }

    fn feed(&mut self, _: MemberId, segments: &[Segment]) {
        self.seen.lock().unwrap().fed.extend_from_slice(segments);
    }

    fn hashed(&mut self, member: MemberId, range: ByteRange, hashed: weaver_graph::Hashed) {
        let value = hashed.take::<u64>().expect("the pretend set's own hash");
        self.seen
            .lock()
            .unwrap()
            .hashed
            .push((member, range, value));
    }

    fn verdicts(&self, _: MemberId, _: &mut Vec<SliceVerdict>) {}
    fn wants(&self, _: &mut Vec<Seek>) {}

    fn repair(&mut self, access: &mut dyn MemberAccess, _: weaver_graph::Budget) -> RepairOutcome {
        let outcome = self.ruled(access);
        self.last = Some(outcome);
        outcome
    }

    fn outcome(&self) -> Option<RepairOutcome> {
        self.last
    }

    fn proves(&self, _: MemberId, length: u64) -> ByteRange {
        self.seen
            .lock()
            .unwrap()
            .proof
            .unwrap_or(ByteRange::new(0, length))
    }
}

impl Par {
    fn ruled(&mut self, access: &mut dyn MemberAccess) -> RepairOutcome {
        if self.seen.lock().unwrap().report_error {
            #[derive(Debug)]
            struct Injected(std::io::Error);
            impl std::fmt::Display for Injected {
                fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("injected reconstruction failure")
                }
            }
            impl std::error::Error for Injected {
                fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                    Some(&self.0)
                }
            }
            let error = Injected(std::io::Error::other("injected storage cause"));
            access.repair_error(RepairOperation::Execute, "set-a", &error);
        }
        let mut volume = Vec::new();
        let span = ByteRange::new(0, PAR2_SIGNATURE.len() as u64);
        if access.read_volume(VolumeIndex(0), span, &mut volume) {
            self.seen.lock().unwrap().volume = Some(volume);
        }
        if let Some(between) = self.seen.lock().unwrap().between.as_mut() {
            between();
        }
        let (Some(fix), Some(member)) = (self.fix, self.fixing) else {
            return RepairOutcome::Clean;
        };
        let withheld = access.withheld(member);
        self.seen.lock().unwrap().withheld = Some(withheld);
        if withheld {
            return RepairOutcome::Impossible {
                damaged: 1,
                reachable: 1,
            };
        }
        let mut bytes = Vec::new();
        if access.read(member, fix.read, &mut bytes) {
            self.seen.lock().unwrap().read = Some(bytes);
        }
        let short = RepairOutcome::Impossible {
            damaged: 1,
            reachable: 1,
        };
        let (at, bytes) = fix.fix;
        let held = self.seen.lock().unwrap().aside;
        let Some(held) = held else {
            access.write_repaired(member, at, bytes);
            return RepairOutcome::Repaired { slices: 1 };
        };
        let length = bytes.len() as u64;
        let Some(aside) = access.set_aside(length) else {
            return short;
        };
        if !access.write_aside(&aside, 0, bytes) {
            return RepairOutcome::Waiting;
        }
        let mut back = Vec::new();
        assert!(access.read_aside(&aside, ByteRange::new(0, length), &mut back));
        assert_eq!(back, bytes);
        match held {
            SetAside::Kept => {
                access.keep_aside(aside, member, length);
                RepairOutcome::Repaired { slices: 1 }
            }
            SetAside::Left => short,
        }
    }
}

const PLENTY: HoldBudgets = HoldBudgets {
    resident_limit: u64::MAX,
    scratch_total: u64::MAX,
    scratch_ceiling: u64::MAX,
    disk_reserve: 0,
};

struct Job {
    dir: tempfile::TempDir,
    tree: Tree,
    writer: NamespaceWriter,
    accountant: Arc<HoldsAccountant>,
    par: Arc<Mutex<Seen>>,
    fix: Option<Fix>,
    // The length and name of the member the pretend store holds.
    inner: u64,
    inner_name: &'static str,
    checksum_on_repair: Option<u32>,
    // What every pretend stream had been delivered each time it heard its
    // volume closed.
    heard: Arc<Mutex<Vec<u64>>>,
    whole: bool,
    out: Vec<Effect>,
}

impl Job {
    fn new(budgets: HoldBudgets) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let accountant = Arc::new(HoldsAccountant::new(budgets));
        let mut writer = NamespaceWriter::new(
            1,
            weaver_server_disk::store::Location::local(dir.path().to_path_buf()),
            Arc::clone(&accountant),
            CapacityReader::unknown(),
        );
        // These tests drive how the moves run once they may: the job here
        // has reached its delivery.
        writer.deliver_names();
        Self {
            dir,
            tree: Tree::new(),
            writer,
            accountant,
            par: Arc::new(Mutex::new(Seen::default())),
            fix: None,
            inner: 5,
            inner_name: "inner.bin",
            checksum_on_repair: None,
            heard: Arc::default(),
            whole: false,
            out: Vec::new(),
        }
    }

    // A recovery set at the root, bound before anything else arrives.
    fn with_set(mut self, fix: Option<Fix>) -> Self {
        self.fix = fix;
        let set = self.member("set.par2", None);
        self.send(set, 0, PAR2_SIGNATURE, Provenance::Fresh);
        self
    }

    fn member(&mut self, name: &str, length: Option<u64>) -> MemberId {
        let member = self.tree.announce_root(name, length, &mut Vec::new());
        let mut build = self.build();
        self.writer
            .announced(
                &mut self.tree,
                &mut build,
                &Source,
                NodeId::ROOT,
                member,
                &mut self.out,
            )
            .expect("announce");
        member
    }

    fn send(&mut self, member: MemberId, offset: u64, bytes: &[u8], provenance: Provenance) {
        self.send_to(NodeId::ROOT, member, offset, bytes, provenance);
    }

    fn send_to(
        &mut self,
        node: NodeId,
        member: MemberId,
        offset: u64,
        bytes: &[u8],
        provenance: Provenance,
    ) {
        let arrival = Arrival {
            node,
            member,
            offset,
            bytes: Bytes::copy_from_slice(bytes).into(),
            provenance,
        };
        let mut build = self.build();
        self.writer
            .deliver(&mut self.tree, &mut build, &Source, arrival, &mut self.out)
            .expect("deliver");
    }

    fn close(&mut self, member: MemberId) {
        let mut build = self.build();
        self.writer
            .close(
                &mut self.tree,
                &mut build,
                &Source,
                NodeId::ROOT,
                member,
                &mut self.out,
            )
            .expect("close");
    }

    fn build(&self) -> Build {
        Build {
            par: Arc::clone(&self.par),
            fix: self.fix,
            inner: self.inner,
            inner_name: self.inner_name,
            checksum_on_repair: self.checksum_on_repair,
            heard: Arc::clone(&self.heard),
            whole: self.whole,
        }
    }

    // Where the member's bytes past the holds budgets lie.
    fn spill(&self, member: MemberId) -> std::path::PathBuf {
        self.dir
            .path()
            .join(super::spill_name(NodeId::ROOT, member))
    }

    fn file(&self, name: &str) -> Vec<u8> {
        std::fs::read(self.dir.path().join(name)).expect("leaf file")
    }

    // Commit checkpoints as the write lane would, until no move waits: each
    // records what is wanted, and its commit runs the moves it covers and
    // frees the names they left.
    fn commit(&mut self) {
        self.writer.deliver_names();
        while self.writer.moves_waiting() {
            let stamp = self.writer.committed + 1;
            self.writer.recorded(stamp);
            self.writer
                .commit_moves(&mut self.tree, stamp)
                .expect("moves");
        }
    }

    fn root(&self) -> &weaver_graph::Namespace {
        self.tree.namespace(NodeId::ROOT).expect("root")
    }

    fn is_open(&self, node: NodeId, member: MemberId) -> bool {
        self.writer.files[&node].leaves[&member].is_open()
    }

    // Run each repair that went out, here, and hand it back as its return
    // through the mail would. What each set came to, in the order lent.
    fn run_lent(&mut self, build: &mut dyn Builder, lent: Inline) -> Vec<(NodeId, RepairOutcome)> {
        let mut ruled = Vec::new();
        for loan in lent.0 {
            let returned = loan.run(weaver_graph::Budget::default(), &Default::default());
            ruled.extend(returned.outcome.map(|outcome| (returned.set, outcome)));
            self.writer
                .returned(
                    &mut self.tree,
                    build,
                    &Source,
                    &weaver_objects::Objects::default(),
                    returned,
                    &mut self.out,
                )
                .expect("returned");
        }
        ruled
    }

    // Repair the sets now, due or not.
    fn repair(
        &mut self,
        build: &mut dyn Builder,
        node: NodeId,
        due: &[NodeId],
    ) -> Vec<(NodeId, RepairOutcome)> {
        let mut lent = Inline::default();
        self.writer
            .repair(&mut self.tree, node, due, &mut lent)
            .expect("lent");
        self.run_lent(build, lent)
    }
}

// What goes out, kept for the test to run: every due set at once.
#[derive(Default)]
struct Inline(Vec<Loan>);

impl Lender for Inline {
    fn admit(&mut self) -> bool {
        true
    }

    fn lend(&mut self, loan: Loan) {
        self.0.push(loan);
    }
}

#[test]
fn bytes_before_the_member_is_decided_are_held_then_replayed_to_its_leaf() {
    let mut job = Job::new(PLENTY);
    let member = job.member("notes.bin", Some(11));
    // "Ra" could still be a RAR signature; the bytes after it say nothing
    // until the front does.
    job.send(member, 0, b"Ra", Provenance::Fresh);
    job.send(member, 6, b"world", Provenance::Fresh);
    assert!(job.tree.is_undecided(NodeId::ROOT, member));
    assert_eq!(job.writer.held_bytes(NodeId::ROOT), 7);
    assert!(!job.dir.path().join("notes.bin").exists());

    job.send(member, 2, b"ws, ", Provenance::Fresh);
    assert!(!job.tree.is_undecided(NodeId::ROOT, member));
    assert_eq!(job.writer.held_bytes(NodeId::ROOT), 0);
    assert_eq!(job.accountant.usage().resident, 0);
    assert_eq!(job.file("notes.bin"), b"Raws, world");
}

// Every article routes through the writer, so the effects of each one land
// in the room the writer keeps: empty between deliveries, its buffer reused
// by the next, and the bytes still reach the file in order.
#[test]
fn routed_deliveries_reuse_the_writer_s_effect_room() {
    let mut job = Job::new(PLENTY);
    let member = job.member("notes.bin", Some(11));
    job.send(member, 0, b"Raws", Provenance::Fresh);
    assert!(!job.tree.is_undecided(NodeId::ROOT, member));
    job.send(member, 4, b", wor", Provenance::Fresh);
    assert!(job.writer.effects.is_empty());
    let room = (job.writer.effects.as_ptr(), job.writer.effects.capacity());
    assert!(room.1 > 0, "a routed delivery left its buffer in the room");

    job.send(member, 9, b"ld", Provenance::Fresh);
    assert!(job.writer.effects.is_empty());
    assert_eq!(
        (job.writer.effects.as_ptr(), job.writer.effects.capacity()),
        room,
        "the next delivery reuses the room rather than a list of its own"
    );
    job.close(member);
    assert_eq!(job.file("notes.bin"), b"Raws, world");
}

// Members whose holds run past every budget are given up by none of them:
// each stays undecided, its bytes held in its spill file, and nothing is
// refused or given back.
#[test]
fn members_past_the_holds_are_held_and_given_up_by_none() {
    let mut job = Job::new(HoldBudgets {
        resident_limit: 4,
        scratch_total: 0,
        scratch_ceiling: 0,
        disk_reserve: 0,
    });
    let first = job.member("pack.r00", None);
    let second = job.member("pack.r01", None);
    for member in [first, second] {
        job.send(member, 0, b"Ra", Provenance::Fresh);
        job.send(member, 10, b"tail..", Provenance::Fresh);
        assert_eq!(job.writer.refused(NodeId::ROOT, member), None);
        assert!(job.tree.is_undecided(NodeId::ROOT, member));
        assert!(job.spill(member).is_file());
    }
    assert!(job.writer.take_given_back().is_empty());
    assert!(
        !job.out
            .iter()
            .any(|effect| matches!(effect, Effect::Refused { .. }))
    );
}

// An undecided member whose bytes spill before its first article comes
// gets every byte back, at its offset, once it is decided: the file is
// byte-identical, the spill file is let go, and no budget counted it.
#[test]
fn an_undecided_member_spilled_before_its_first_article_is_byte_identical() {
    let mut job = Job::new(HoldBudgets {
        resident_limit: 0,
        scratch_total: 0,
        scratch_ceiling: 0,
        disk_reserve: 0,
    });
    let member = job.member("notes.bin", None);
    job.send(member, 10, b"tail..", Provenance::Fresh);
    assert!(job.spill(member).is_file());
    assert_eq!(job.accountant.usage().resident, 0);
    assert_eq!(job.accountant.usage().scratch, 0);
    job.send(member, 2, b"r! mid.", Provenance::Fresh);
    job.send(member, 0, b"Ra", Provenance::Fresh);
    assert_eq!(job.writer.refused(NodeId::ROOT, member), None);
    job.close(member);
    assert_eq!(job.file("notes.bin"), b"Rar! mid.\0tail..");
    assert_eq!(job.writer.refused(NodeId::ROOT, member), None);
    // Nothing is held. The spill file keeps its bytes until a checkpoint
    // taken since commits, which names none of them, and is emptied then;
    // it stays the member's until its namespace goes.
    assert_eq!(job.writer.files[&NodeId::ROOT].holds.total_held(), 0);
    assert_eq!(
        std::fs::metadata(job.spill(member)).expect("spill").len(),
        16
    );
    commit_checkpoint(&mut job);
    assert_eq!(
        std::fs::metadata(job.spill(member)).expect("spill").len(),
        0
    );
}

// A checkpoint is taken of the job as it stands, and commits.
fn commit_checkpoint(job: &mut Job) {
    let stamp = job.writer.committed + 1;
    job.writer.recorded(stamp);
    job.writer
        .commit_moves(&mut job.tree, stamp)
        .expect("commit");
}

#[test]
fn held_bytes_paged_to_scratch_come_back_intact() {
    let mut job = Job::new(HoldBudgets {
        resident_limit: 2,
        ..PLENTY
    });
    let member = job.member("notes.bin", None);
    job.send(member, 0, b"Ra", Provenance::Fresh);
    job.send(member, 4, b"back", Provenance::Fresh);
    assert_eq!(job.accountant.usage().scratch, 4);
    job.send(member, 2, b"rx", Provenance::Fresh);
    job.close(member);
    assert_eq!(job.file("notes.bin"), b"Rarxback");
    assert_eq!(job.accountant.usage().scratch, 0);
}

// A hold paged to scratch under pressure is not a record: its span is
// reused once nothing lives on scratch, so only a stop's page-out, after
// which nothing is held again, is written down.
#[test]
fn holds_paged_out_under_pressure_are_not_recorded_before_a_stop() {
    let mut job = Job::new(HoldBudgets {
        resident_limit: 4,
        scratch_total: u64::MAX,
        scratch_ceiling: u64::MAX,
        disk_reserve: 0,
    });
    let member = job.member("notes.bin", Some(11));
    job.send(member, 0, b"Ra", Provenance::Fresh);
    job.send(member, 6, b"world", Provenance::Fresh);
    assert_eq!(job.accountant.usage().scratch, 5);
    assert!(job.writer.hold_records(NodeId::ROOT).is_empty());

    job.writer.page_out_holds().expect("page out");
    assert_eq!(job.writer.hold_records(NodeId::ROOT).len(), 2);
}

#[test]
fn holds_paged_out_at_a_stop_read_back_in_a_writer_rebuilt_from_their_records() {
    let mut job = Job::new(PLENTY);
    let member = job.member("notes.bin", Some(11));
    job.send(member, 0, b"Ra", Provenance::Fresh);
    job.send(member, 6, b"world", Provenance::Fresh);
    assert_eq!(job.accountant.usage().resident, 7);

    job.writer.page_out_holds().expect("page out");
    assert_eq!(job.accountant.usage().resident, 0);
    assert_eq!(job.accountant.usage().scratch, 7);
    let records: Vec<HoldRecord> = job
        .writer
        .hold_records(NodeId::ROOT)
        .into_iter()
        .map(|(held, on_file)| HoldRecord {
            node: NodeId::ROOT,
            held,
            on_file,
        })
        .collect();
    assert_eq!(records.len(), 2);

    // The process goes away; its scratch file stays.
    let writer = std::mem::replace(
        &mut job.writer,
        NamespaceWriter::new(
            1,
            weaver_server_disk::store::Location::local(job.dir.path().to_path_buf()),
            Arc::clone(&job.accountant),
            CapacityReader::unknown(),
        ),
    );
    drop(writer);
    assert_eq!(job.accountant.usage().scratch, 0);

    job.writer
        .restore_holds(&job.tree, &records)
        .expect("restore holds");
    assert_eq!(job.accountant.usage().scratch, 7);
    let mut bytes = Vec::new();
    assert!(job.writer.access(&job.tree, LoopSite::ReadOn).read_at(
        NodeId::ROOT,
        member,
        ByteRange::new(6, 11),
        &mut bytes
    ));
    assert_eq!(bytes, b"world");
    bytes.clear();
    assert!(job.writer.access(&job.tree, LoopSite::ReadOn).read_at(
        NodeId::ROOT,
        member,
        ByteRange::new(0, 2),
        &mut bytes
    ));
    assert_eq!(bytes, b"Ra");

    // And they go down as any hold does once the member is decided.
    job.send(member, 2, b"ws, ", Provenance::Fresh);
    assert_eq!(job.file("notes.bin"), b"Raws, world");
    assert_eq!(job.accountant.usage().scratch, 0);
}

#[test]
fn a_hold_record_past_its_scratch_file_is_not_adopted() {
    let mut job = Job::new(PLENTY);
    let member = job.member("notes.bin", Some(11));
    let records = [HoldRecord {
        node: NodeId::ROOT,
        held: ScratchHold {
            volume: VolumeIndex(member.0),
            range: ByteRange::new(6, 11),
            scratch_offset: 0,
        },
        on_file: false,
    }];
    job.writer
        .restore_holds(&job.tree, &records)
        .expect("restore holds");
    assert_eq!(job.accountant.usage().scratch, 0);
    let mut bytes = Vec::new();
    assert!(!job.writer.access(&job.tree, LoopSite::ReadOn).read_at(
        NodeId::ROOT,
        member,
        ByteRange::new(6, 11),
        &mut bytes
    ));
}

// Each budget a hold can run past. Memory past its limit pages to scratch;
// scratch past any of its budgets spills to the member's file.
const PAST: [(&str, HoldBudgets); 4] = [
    (
        "resident_limit",
        HoldBudgets {
            resident_limit: 0,
            ..PLENTY
        },
    ),
    (
        "scratch_total",
        HoldBudgets {
            resident_limit: 0,
            scratch_total: 0,
            ..PLENTY
        },
    ),
    (
        "scratch_ceiling",
        HoldBudgets {
            resident_limit: 0,
            scratch_ceiling: 0,
            ..PLENTY
        },
    ),
    (
        "disk_reserve",
        HoldBudgets {
            resident_limit: 0,
            disk_reserve: u64::MAX,
            ..PLENTY
        },
    ),
];

// Nothing of the namespace is held, on scratch or on file, and no budget
// counts anything.
fn nothing_held(job: &Job, budget: &str) {
    let files = &job.writer.files[&NodeId::ROOT];
    assert_eq!(files.holds.total_held(), 0, "{budget}");
    // Each spill file holds nothing the ledger holds, and is empty or is
    // emptied at the next commit.
    for (member, spill) in &files.spills {
        assert!(files.spills_empty.contains(member), "{budget}");
        assert!(
            spill.len(LoopSite::LeafWrite).expect("spill length") == 0
                || job
                    .writer
                    .spills_emptying
                    .contains_key(&(NodeId::ROOT, *member)),
            "{budget}"
        );
    }
    assert_eq!(job.accountant.usage().resident, 0, "{budget}");
    assert_eq!(job.accountant.usage().scratch, 0, "{budget}");
}

// A member not yet decided, past each budget: it stays undecided, and once
// its front decides it every byte reaches its file.
#[test]
fn an_undecided_member_past_each_budget_is_written_whole() {
    for (budget, budgets) in PAST {
        let mut job = Job::new(budgets);
        let member = job.member("notes.bin", None);
        job.send(member, 10, b"tail..", Provenance::Fresh);
        job.send(member, 2, b"r! mid.", Provenance::Fresh);
        assert!(job.tree.is_undecided(NodeId::ROOT, member), "{budget}");
        assert_eq!(
            job.spill(member).is_file(),
            budget != "resident_limit",
            "{budget}"
        );
        assert_eq!(job.accountant.usage().resident, 0, "{budget}");

        job.send(member, 0, b"Ra", Provenance::Fresh);
        job.close(member);
        assert_eq!(job.writer.refused(NodeId::ROOT, member), None, "{budget}");
        assert_eq!(job.file("notes.bin"), b"Rar! mid.\0tail..", "{budget}");
        nothing_held(&job, budget);
    }
}

// A member bound to a store that has not yet placed its bytes, past each
// budget: it stays bound, and once the store's map places them the member
// below gets every byte.
#[test]
fn a_bound_member_past_each_budget_reaches_the_member_below_whole() {
    for (budget, budgets) in PAST {
        let mut job = Job::new(budgets);
        let member = job.member("a.7z", Some(map_at().end));
        let mut front = seven_z().to_vec();
        front.extend_from_slice(b"hello");
        job.send(member, 0, &front, Provenance::Fresh);
        assert!(!job.tree.is_undecided(NodeId::ROOT, member), "{budget}");
        assert!(
            job.tree.child_of(NodeId::ROOT, member).is_some(),
            "{budget}"
        );
        assert_eq!(
            job.writer.held_bytes(NodeId::ROOT),
            body().len(),
            "{budget}"
        );
        assert_eq!(
            job.spill(member).is_file(),
            budget != "resident_limit",
            "{budget}"
        );

        job.send(member, map_at().start, MAP, Provenance::Fresh);
        assert_eq!(job.writer.refused(NodeId::ROOT, member), None, "{budget}");
        assert_eq!(job.file("inner.bin"), b"hello", "{budget}");
        nothing_held(&job, budget);
    }
}

// Two jobs share the budgets. The first fills them, and the second's holds
// go to its member's file; neither job loses a byte, and what the first
// holds stays where it is.
#[test]
fn a_job_whose_holds_find_the_budgets_full_spills_and_the_first_keeps_its_own() {
    let budgets = HoldBudgets {
        resident_limit: 0,
        scratch_total: 6,
        scratch_ceiling: u64::MAX,
        disk_reserve: 0,
    };
    let mut first = Job::new(budgets);
    let mut second = Job::new(budgets);
    second.accountant = Arc::clone(&first.accountant);
    second.writer = NamespaceWriter::new(
        2,
        weaver_server_disk::store::Location::local(second.dir.path().to_path_buf()),
        Arc::clone(&first.accountant),
        CapacityReader::unknown(),
    );

    let early = first.member("notes.bin", None);
    first.send(early, 10, b"tail..", Provenance::Fresh);
    assert!(!first.spill(early).is_file());
    assert_eq!(first.accountant.usage().scratch, 6);

    let late = second.member("notes.bin", None);
    second.send(late, 10, b"other.", Provenance::Fresh);
    assert!(second.spill(late).is_file());
    assert_eq!(first.accountant.usage().scratch, 6);

    second.send(late, 0, b"Rar! two.\0", Provenance::Fresh);
    second.close(late);
    assert_eq!(second.file("notes.bin"), b"Rar! two.\0other.");
    assert_eq!(second.writer.refused(NodeId::ROOT, late), None);

    // The first job's hold never moved.
    assert!(!first.spill(early).is_file());
    assert_eq!(first.accountant.usage().scratch, 6);
    first.send(early, 0, b"Rar! one.\0", Provenance::Fresh);
    first.close(early);
    assert_eq!(first.file("notes.bin"), b"Rar! one.\0tail..");
    assert_eq!(first.writer.refused(NodeId::ROOT, early), None);
    nothing_held(&first, "first");
    nothing_held(&second, "second");
}

// Holds paged to scratch and holds on file at a stop come back in a process
// whose ceiling is now lower than what the scratch file holds: what scratch
// cannot take goes to the member's file, and the member is written whole
// with nothing fetched again.
#[test]
fn holds_restored_under_a_lower_ceiling_come_back_on_file() {
    let mut job = Job::new(HoldBudgets {
        resident_limit: 0,
        scratch_ceiling: 6,
        ..PLENTY
    });
    let member = job.member("notes.bin", None);
    job.send(member, 10, b"tail..", Provenance::Fresh);
    job.send(member, 2, b"r! mid.", Provenance::Fresh);
    assert_eq!(job.accountant.usage().scratch, 6);
    assert!(job.spill(member).is_file());

    job.writer.page_out_holds().expect("page out");
    let records: Vec<HoldRecord> = job
        .writer
        .hold_records(NodeId::ROOT)
        .into_iter()
        .map(|(held, on_file)| HoldRecord {
            node: NodeId::ROOT,
            held,
            on_file,
        })
        .collect();
    assert_eq!(
        records
            .iter()
            .map(|record| record.on_file)
            .collect::<Vec<_>>(),
        vec![false, true],
        "{records:?}"
    );

    // The process goes away; its scratch and spill files stay. The next
    // has no scratch room at all.
    let lower = Arc::new(HoldsAccountant::new(HoldBudgets {
        resident_limit: 0,
        scratch_ceiling: 0,
        ..PLENTY
    }));
    job.accountant = Arc::clone(&lower);
    drop(std::mem::replace(
        &mut job.writer,
        NamespaceWriter::new(
            1,
            weaver_server_disk::store::Location::local(job.dir.path().to_path_buf()),
            lower,
            CapacityReader::unknown(),
        ),
    ));
    job.writer
        .restore_holds(&job.tree, &records)
        .expect("restore holds");
    assert_eq!(job.accountant.usage().scratch, 0);
    assert_eq!(job.writer.held_bytes(NodeId::ROOT), 13);
    assert!(job.writer.files[&NodeId::ROOT].spills.contains_key(&member));
    for (range, held) in [
        (ByteRange::new(10, 16), &b"tail.."[..]),
        (ByteRange::new(2, 9), b"r! mid."),
    ] {
        let mut bytes = Vec::new();
        assert!(job.writer.access(&job.tree, LoopSite::ReadOn).read_at(
            NodeId::ROOT,
            member,
            range,
            &mut bytes
        ));
        assert_eq!(bytes, held);
    }

    job.send(member, 0, b"Ra", Provenance::Fresh);
    job.close(member);
    assert_eq!(job.file("notes.bin"), b"Rar! mid.\0tail..");
    nothing_held(&job, "restored");
}

// What the writer's holds at `node` say to a checkpoint, as its rows.
fn hold_rows(job: &Job, node: NodeId) -> Vec<HoldRecord> {
    job.writer
        .hold_records(node)
        .into_iter()
        .map(|(held, on_file)| HoldRecord {
            node,
            held,
            on_file,
        })
        .collect()
}

// The process goes away, its files stay, and a new writer under
// `accountant` is restored from `records`.
fn restarted(job: &mut Job, accountant: Arc<HoldsAccountant>, records: &[HoldRecord]) {
    job.accountant = Arc::clone(&accountant);
    drop(std::mem::replace(
        &mut job.writer,
        NamespaceWriter::new(
            1,
            weaver_server_disk::store::Location::local(job.dir.path().to_path_buf()),
            accountant,
            CapacityReader::unknown(),
        ),
    ));
    job.writer
        .restore_holds(&job.tree, records)
        .expect("a restore never fails for a hold");
}

// A job stopped twice in a row: the holds the first stop paged to scratch
// are restored there, so the second stop has nothing in RAM to page out. It
// is still the stop that makes a checkpoint record them, so it marks their
// namespace, and the checkpoint after it reads the same rows again.
#[test]
fn a_second_stop_marks_a_namespace_whose_holds_are_already_on_scratch() {
    let mut job = Job::new(PLENTY);
    let member = job.member("notes.bin", Some(11));
    job.send(member, 0, b"Ra", Provenance::Fresh);
    job.send(member, 6, b"world", Provenance::Fresh);
    job.writer.page_out_holds().expect("page out");
    let records = hold_rows(&job, NodeId::ROOT);
    assert_eq!(records.len(), 2);

    let accountant = Arc::clone(&job.accountant);
    restarted(&mut job, accountant, &records);
    assert_eq!(job.accountant.usage().resident, 0);
    assert_eq!(job.accountant.usage().scratch, 7);
    assert!(hold_rows(&job, NodeId::ROOT).is_empty());

    let before = job.writer.files_generation();
    job.writer.page_out_holds().expect("page out");
    assert_eq!(
        job.writer.files_changed_since(before).collect::<Vec<_>>(),
        vec![NodeId::ROOT],
        "the stop changed what the namespace's holds say to a checkpoint"
    );
    assert_eq!(hold_rows(&job, NodeId::ROOT), records);
}

fn read_at(job: &Job, node: NodeId, member: MemberId, range: ByteRange) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    job.writer
        .access(&job.tree, LoopSite::ReadOn)
        .read_at(node, member, range, &mut bytes)
        .then_some(bytes)
}

const NO_ROOM: HoldBudgets = HoldBudgets {
    resident_limit: 0,
    scratch_total: 0,
    scratch_ceiling: 0,
    disk_reserve: 0,
};

// A member of a store spills while undecided, is taken back, and comes
// again before any checkpoint commits. Its spill file is one file all
// along: the second spill waits for a commit, the commit after it leaves
// the file standing, its bytes read back byte for byte, and a restore from
// that checkpoint adopts them.
#[test]
fn a_member_that_spills_again_after_a_release_keeps_its_spill_file_through_a_commit() {
    let mut job = Job::new(NO_ROOM);
    let (_, child) = bound_store(&mut job);
    let late = MemberId(5);
    let spill = job.dir.path().join(super::spill_name(child, late));
    let bytes = |offset: u64, text: &'static [u8]| Emit::Bytes {
        member: late,
        offset,
        bytes: Bytes::from_static(text).into(),
        provenance: Provenance::Fresh,
    };
    let announce = || Emit::Member {
        member: late,
        name: "late.bin".into(),
        length: Some(16),
    };
    store_says(&mut job, child, vec![announce(), bytes(10, b"first.")]);
    assert!(job.tree.is_undecided(child, late));
    assert_eq!(
        std::fs::read(&spill).expect("spilled"),
        b"\0\0\0\0\0\0\0\0\0\0first."
    );

    // Taken back: what it held is let go. Its spill file waits for a commit
    // to be emptied, and none comes first.
    store_says(&mut job, child, vec![Emit::Retract(late)]);
    assert_eq!(job.writer.held_bytes(child), 0);
    assert_eq!(std::fs::metadata(&spill).expect("not gone").len(), 16);

    // Said again, its bytes stay in RAM past the budgets while the file
    // holds what a committed checkpoint may name there; once a checkpoint
    // commits, a stop spills them, and its checkpoint commits.
    store_says(&mut job, child, vec![announce(), bytes(10, b"again.")]);
    assert!(job.tree.is_undecided(child, late));
    assert_eq!(job.accountant.usage().resident, 6);
    assert_eq!(
        std::fs::read(&spill).expect("kept"),
        b"\0\0\0\0\0\0\0\0\0\0first."
    );
    commit_checkpoint(&mut job);
    job.writer.page_out_holds().expect("page out");
    assert_eq!(job.accountant.usage().resident, 0);
    let records = hold_rows(&job, child);
    assert_eq!(
        records
            .iter()
            .map(|record| (record.held.range, record.on_file))
            .collect::<Vec<_>>(),
        vec![(ByteRange::new(10, 16), true)]
    );
    commit_checkpoint(&mut job);
    job.commit();
    assert!(spill.is_file());
    assert_eq!(
        read_at(&job, child, late, ByteRange::new(10, 16)).as_deref(),
        Some(&b"again."[..])
    );

    // A restore from that checkpoint reads the second spill back.
    let accountant = Arc::new(HoldsAccountant::new(NO_ROOM));
    restarted(&mut job, accountant, &records);
    assert_eq!(job.writer.held_bytes(child), 6);
    assert_eq!(
        read_at(&job, child, late, ByteRange::new(10, 16)).as_deref(),
        Some(&b"again."[..])
    );
    store_says(
        &mut job,
        child,
        vec![bytes(0, b"0123456789"), Emit::MemberClosed(late)],
    );
    assert!(!job.tree.is_undecided(child, late));
    // Its file has it whole, and nothing is held for it any more.
    assert_eq!(job.writer.held_bytes(child), 0);
    assert_eq!(
        read_at(&job, child, late, ByteRange::new(0, 16)).as_deref(),
        Some(&b"0123456789again."[..])
    );
}

// A spill file keeps the bytes a committed checkpoint names on file until a
// later checkpoint commits. The member spills, a checkpoint naming that hold
// commits, the member is taken back, and it spills again further on before
// another commits. The process dies there: a restore from the committed
// checkpoint reads the first spill's bytes where its row says, never zeros.
#[test]
fn a_released_spill_keeps_what_the_committed_checkpoint_names_until_the_next_commit() {
    let mut job = Job::new(NO_ROOM);
    let (_, child) = bound_store(&mut job);
    let late = MemberId(5);
    let spill = job.dir.path().join(super::spill_name(child, late));
    let bytes = |offset: u64, text: &'static [u8]| Emit::Bytes {
        member: late,
        offset,
        bytes: Bytes::from_static(text).into(),
        provenance: Provenance::Fresh,
    };
    let announce = || Emit::Member {
        member: late,
        name: "late.bin".into(),
        length: Some(32),
    };
    store_says(&mut job, child, vec![announce(), bytes(10, b"first.")]);
    // A stop's checkpoint names the hold on file, and commits; the restart
    // adopts it, and until the restored job's first checkpoint commits the
    // database still names it.
    job.writer.page_out_holds().expect("page out");
    let committed = hold_rows(&job, child);
    assert_eq!(
        committed
            .iter()
            .map(|record| (record.held.range, record.on_file))
            .collect::<Vec<_>>(),
        vec![(ByteRange::new(10, 16), true)]
    );
    commit_checkpoint(&mut job);
    restarted(
        &mut job,
        Arc::new(HoldsAccountant::new(NO_ROOM)),
        &committed,
    );
    assert_eq!(job.writer.held_bytes(child), 6);

    store_says(&mut job, child, vec![Emit::Retract(late)]);
    store_says(&mut job, child, vec![announce(), bytes(20, b"again.")]);
    assert_eq!(
        std::fs::read(&spill).expect("spilled"),
        [&[0u8; 10][..], b"first.", &[0; 4], b"again."].concat()
    );

    // Killed before another checkpoint commits.
    restarted(
        &mut job,
        Arc::new(HoldsAccountant::new(NO_ROOM)),
        &committed,
    );
    assert_eq!(job.writer.held_bytes(child), 6);
    assert_eq!(
        read_at(&job, child, late, ByteRange::new(10, 16)).as_deref(),
        Some(&b"first."[..])
    );
}

// A member started over brings different bytes to offsets its spill file
// already holds. A checkpoint naming the first spill there commits, the
// member is taken back and its new bytes come before another commits: they
// wait in RAM, and the file keeps what the committed row names. The process
// dies there: a restore from the committed checkpoint reads the first
// spill's bytes, never the new ones. Once a checkpoint commits, the new
// bytes spill where the old were.
#[test]
fn a_member_started_over_writes_nothing_a_committed_row_names_until_the_next_commit() {
    let mut job = Job::new(NO_ROOM);
    let (_, child) = bound_store(&mut job);
    let late = MemberId(5);
    let spill = job.dir.path().join(super::spill_name(child, late));
    let bytes = |offset: u64, text: &'static [u8]| Emit::Bytes {
        member: late,
        offset,
        bytes: Bytes::from_static(text).into(),
        provenance: Provenance::Fresh,
    };
    let announce = || Emit::Member {
        member: late,
        name: "late.bin".into(),
        length: Some(16),
    };
    store_says(&mut job, child, vec![announce(), bytes(10, b"first.")]);
    job.writer.page_out_holds().expect("page out");
    let committed = hold_rows(&job, child);
    commit_checkpoint(&mut job);
    restarted(
        &mut job,
        Arc::new(HoldsAccountant::new(NO_ROOM)),
        &committed,
    );
    assert_eq!(job.writer.held_bytes(child), 6);

    store_says(&mut job, child, vec![Emit::Retract(late)]);
    store_says(&mut job, child, vec![announce(), bytes(10, b"again.")]);
    assert_eq!(job.writer.held_bytes(child), 6);
    assert_eq!(job.accountant.usage().resident, 6);
    assert_eq!(
        read_at(&job, child, late, ByteRange::new(10, 16)).as_deref(),
        Some(&b"again."[..])
    );
    assert_eq!(
        std::fs::read(&spill).expect("kept"),
        b"\0\0\0\0\0\0\0\0\0\0first."
    );
    // A stop before the commit keeps the new bytes off the file too.
    job.writer.page_out_holds().expect("page out");
    assert_eq!(
        std::fs::read(&spill).expect("kept"),
        b"\0\0\0\0\0\0\0\0\0\0first."
    );

    // Killed before another checkpoint commits.
    restarted(
        &mut job,
        Arc::new(HoldsAccountant::new(NO_ROOM)),
        &committed,
    );
    assert_eq!(
        read_at(&job, child, late, ByteRange::new(10, 16)).as_deref(),
        Some(&b"first."[..])
    );
}

// Bytes kept off a spill file for a member started over spill there once a
// checkpoint commits: the commit empties the file, and the next stop
// writes them where the old were.
#[test]
fn a_member_started_over_spills_again_once_a_checkpoint_commits() {
    let mut job = Job::new(NO_ROOM);
    let (_, child) = bound_store(&mut job);
    let late = MemberId(5);
    let spill = job.dir.path().join(super::spill_name(child, late));
    let bytes = |offset: u64, text: &'static [u8]| Emit::Bytes {
        member: late,
        offset,
        bytes: Bytes::from_static(text).into(),
        provenance: Provenance::Fresh,
    };
    let announce = || Emit::Member {
        member: late,
        name: "late.bin".into(),
        length: Some(16),
    };
    store_says(&mut job, child, vec![announce(), bytes(10, b"first.")]);
    store_says(&mut job, child, vec![Emit::Retract(late)]);
    store_says(&mut job, child, vec![announce(), bytes(10, b"again.")]);
    assert_eq!(job.accountant.usage().resident, 6);

    commit_checkpoint(&mut job);
    assert_eq!(std::fs::metadata(&spill).expect("kept").len(), 0);
    job.writer.page_out_holds().expect("page out");
    assert_eq!(job.accountant.usage().resident, 0);
    assert_eq!(
        std::fs::read(&spill).expect("spilled"),
        b"\0\0\0\0\0\0\0\0\0\0again."
    );
}

// The scratch file keeps every byte a committed checkpoint's rows name
// until a later checkpoint commits. A stop's checkpoint names one member's
// bytes on scratch and commits; the restart adopts them, the member is
// taken back and another member pages out before another commit. The
// process dies there: a restore from the committed checkpoint reads the
// first member's bytes where its row says, never the second's.
#[test]
fn scratch_a_committed_row_names_is_not_reused_before_the_next_commit() {
    let budgets = HoldBudgets {
        resident_limit: 0,
        ..PLENTY
    };
    let mut job = Job::new(budgets);
    let (_, child) = bound_store(&mut job);
    let (late, other) = (MemberId(5), MemberId(6));
    let scratch = job.dir.path().join(super::scratch_name(child));
    let bytes = |member: MemberId, offset: u64, text: &'static [u8]| Emit::Bytes {
        member,
        offset,
        bytes: Bytes::from_static(text).into(),
        provenance: Provenance::Fresh,
    };
    let announce = |member: MemberId, name: &str| Emit::Member {
        member,
        name: name.into(),
        length: Some(16),
    };
    store_says(
        &mut job,
        child,
        vec![announce(late, "late.bin"), bytes(late, 10, b"first.")],
    );
    job.writer.page_out_holds().expect("page out");
    let committed = hold_rows(&job, child);
    assert_eq!(
        committed
            .iter()
            .map(|record| (record.held.scratch_offset, record.on_file))
            .collect::<Vec<_>>(),
        vec![(0, false)]
    );
    commit_checkpoint(&mut job);
    restarted(
        &mut job,
        Arc::new(HoldsAccountant::new(budgets)),
        &committed,
    );
    assert_eq!(job.accountant.usage().scratch, 6);

    // Taken back, nothing lives on scratch; another member pages out.
    store_says(
        &mut job,
        child,
        vec![Emit::Retract(late), announce(late, "late.bin")],
    );
    assert_eq!(job.accountant.usage().scratch, 0);
    store_says(
        &mut job,
        child,
        vec![announce(other, "other.bin"), bytes(other, 10, b"other.")],
    );
    assert_eq!(job.accountant.usage().scratch, 6);
    assert_eq!(&std::fs::read(&scratch).expect("scratch")[..6], b"first.");

    // Killed before another checkpoint commits.
    restarted(
        &mut job,
        Arc::new(HoldsAccountant::new(budgets)),
        &committed,
    );
    assert_eq!(
        read_at(&job, child, late, ByteRange::new(10, 16)).as_deref(),
        Some(&b"first."[..])
    );
}

// Scratch offsets start over once a checkpoint that names none of the file
// commits, and not before.
#[test]
fn scratch_offsets_start_over_only_once_a_checkpoint_naming_none_commits() {
    let mut job = Job::new(HoldBudgets {
        resident_limit: 0,
        ..PLENTY
    });
    let member = job.member("notes.bin", Some(11));
    job.send(member, 6, b"world", Provenance::Fresh);
    let extent = |job: &Job| job.writer.files[&NodeId::ROOT].holds.scratch_extent();
    assert_eq!(extent(&job), 5);
    job.send(member, 0, b"hello ", Provenance::Fresh);
    assert_eq!(job.file("notes.bin"), b"hello world");
    assert_eq!(job.accountant.usage().scratch, 0);
    assert_eq!(extent(&job), 5);

    let stamp = job.writer.committed + 1;
    job.writer.recorded(stamp);
    assert_eq!(extent(&job), 5);
    assert!(job.writer.awaits_commit());
    assert!(job.writer.awaited() >= stamp);
    job.writer
        .commit_moves(&mut job.tree, stamp)
        .expect("commit");
    assert_eq!(extent(&job), 0);
    assert!(job.writer.scratch_rewinding.is_empty());
}

// A restore whose scratch rows the budgets now refuse adopts none of them
// on scratch, yet the file stays as left: the first page-out after it
// lands past every byte the rows name, so a restore from that checkpoint
// still reads them.
#[test]
fn a_scratch_file_no_hold_came_back_to_keeps_what_its_rows_name() {
    let budgets = HoldBudgets {
        resident_limit: 0,
        ..PLENTY
    };
    let mut job = Job::new(budgets);
    let (_, child) = bound_store(&mut job);
    let (late, other) = (MemberId(5), MemberId(6));
    let scratch = job.dir.path().join(super::scratch_name(child));
    let bytes = |member: MemberId, offset: u64, text: &'static [u8]| Emit::Bytes {
        member,
        offset,
        bytes: Bytes::from_static(text).into(),
        provenance: Provenance::Fresh,
    };
    let announce = |member: MemberId, name: &str| Emit::Member {
        member,
        name: name.into(),
        length: Some(16),
    };
    store_says(
        &mut job,
        child,
        vec![announce(late, "late.bin"), bytes(late, 10, b"first.")],
    );
    job.writer.page_out_holds().expect("page out");
    let committed = hold_rows(&job, child);
    commit_checkpoint(&mut job);

    // The next process's ceiling refuses the row on scratch: it moves to
    // the member's spill file, and nothing comes back on scratch.
    let lower = HoldBudgets {
        resident_limit: 0,
        scratch_ceiling: 4,
        ..PLENTY
    };
    restarted(&mut job, Arc::new(HoldsAccountant::new(lower)), &committed);
    assert_eq!(job.accountant.usage().scratch, 0);
    assert!(job.writer.files[&child].spills.contains_key(&late));
    store_says(
        &mut job,
        child,
        vec![announce(other, "other.bin"), bytes(other, 10, b"oth")],
    );
    assert_eq!(job.accountant.usage().scratch, 3);
    assert_eq!(std::fs::read(&scratch).expect("scratch"), b"first.oth");

    restarted(
        &mut job,
        Arc::new(HoldsAccountant::new(budgets)),
        &committed,
    );
    assert_eq!(
        read_at(&job, child, late, ByteRange::new(10, 16)).as_deref(),
        Some(&b"first."[..])
    );
}

// A member whose bytes spill past every budget, more of it than one read
// back takes, is written to its file a read at a time: no read from its
// spill file takes more than `READ_BACK` into memory, however much spilled.
#[test]
fn spilled_bytes_reach_their_file_a_bounded_read_at_a_time() {
    let mut job = Job::new(NO_ROOM);
    let tail = payload(3 * READ_BACK as usize + 5);
    let length = 10 + tail.len() as u64;
    let member = job.member("notes.bin", Some(length));
    job.send(member, 10, &tail, Provenance::Fresh);
    assert_eq!(
        std::fs::metadata(job.spill(member)).expect("spilled").len(),
        length
    );

    SPILL_READ_MOST.set(0);
    job.send(member, 0, b"0123456789", Provenance::Fresh);
    assert!(!job.tree.is_undecided(NodeId::ROOT, member));
    assert_eq!(SPILL_READ_MOST.get(), READ_BACK);
    let mut whole = b"0123456789".to_vec();
    whole.extend_from_slice(&tail);
    assert!(job.file("notes.bin") == whole, "byte-identical");
    nothing_held(&job, "released");
}

fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|at| (at * 31 % 251) as u8).collect()
}

// A restart under a disk with no room past its reserve: a hold on scratch
// the budgets now refuse cannot move to its member's spill file within the
// reserve, so it is not adopted and its article comes again. A hold whose
// move fails is not either. Neither fails the restore.
#[test]
fn a_restored_hold_that_cannot_be_kept_is_fetched_again_and_the_restore_stands() {
    for case in ["no room past the reserve", "the move fails"] {
        let mut job = Job::new(HoldBudgets {
            resident_limit: 0,
            ..PLENTY
        });
        let member = job.member("notes.bin", None);
        job.send(member, 10, b"tail..", Provenance::Fresh);
        job.writer.page_out_holds().expect("page out");
        let records = hold_rows(&job, NodeId::ROOT);
        assert_eq!(
            records
                .iter()
                .map(|record| record.on_file)
                .collect::<Vec<_>>(),
            vec![false],
            "{case}"
        );
        let budgets = if case == "the move fails" {
            // Something that is no file sits where its spill file would.
            std::fs::create_dir_all(job.spill(member)).expect("a directory in the way");
            NO_ROOM
        } else {
            HoldBudgets {
                disk_reserve: u64::MAX,
                ..NO_ROOM
            }
        };
        restarted(&mut job, Arc::new(HoldsAccountant::new(budgets)), &records);
        assert_eq!(job.writer.held_bytes(NodeId::ROOT), 0, "{case}");
        assert_eq!(job.accountant.usage().scratch, 0, "{case}");
        assert_eq!(
            read_at(&job, NodeId::ROOT, member, ByteRange::new(10, 16)),
            None,
            "{case}"
        );
    }
}

// A member an older build refused because its holds ran past their budgets
// is taken back: the refusal was never a ruling on its bytes, so the store
// that owned it is asked again and the member below comes out whole.
#[test]
fn a_member_refused_for_its_holds_is_reopened_and_delivered() {
    let mut job = Job::new(PLENTY);
    let (member, child) = bound_store(&mut job);
    store_says(&mut job, child, vec![Emit::Refuse(Why::HoldsBreached)]);
    assert_eq!(
        job.writer.refused(NodeId::ROOT, member),
        Some(Why::HoldsBreached)
    );

    let mut build = job.build();
    job.writer
        .lift_hold_refusals(&mut job.tree, &mut build, &Source, &mut job.out)
        .expect("lift");
    assert_eq!(job.writer.refused(NodeId::ROOT, member), None);
    assert!(job.tree.child_of(NodeId::ROOT, member).is_some());
    assert_eq!(job.file("inner.bin"), b"hello");
}

#[test]
fn two_members_that_want_one_name_are_both_written() {
    let mut job = Job::new(PLENTY);
    let first = job.member("subs.srt", Some(5));
    let second = job.member("subs.srt", Some(6));
    job.send(first, 0, b"first", Provenance::Fresh);
    job.send(second, 0, b"second", Provenance::Fresh);
    assert_eq!(job.file("subs.srt"), b"first");
    assert_eq!(job.file("subs (1).srt"), b"second");
    assert!(job.root().get(first).unwrap().is_complete());
    assert!(job.root().get(second).unwrap().is_complete());
}

// Every member wants one name and takes the next suffix; then a member that
// outranks them all takes the name, and each moves on one suffix, the last
// first. Each move waits for the commit that frees the name the one after it
// left, so the chain takes a checkpoint per member, and each pass of the
// moves reads the files once however many moves wait: the files read grow
// with the members times the checkpoints, never times the moves weighed too.
#[test]
fn a_chain_of_moves_reads_the_files_once_per_pass() {
    const N: usize = 300;
    let mut job = Job::new(PLENTY);
    let top = job.member("other.txt", Some(1));
    job.send(top, 0, b"t", Provenance::Fresh);
    let members: Vec<MemberId> = (0..N)
        .map(|k| {
            let member = job.member("beacon.txt", Some(1));
            job.send(member, 0, &[k as u8], Provenance::Fresh);
            member
        })
        .collect();
    let mut build = job.build();
    job.writer
        .rename(&mut job.tree, &mut build, NodeId::ROOT, top, "beacon.txt")
        .unwrap();
    let before = super::moves::TALLY.with(std::cell::Cell::get);
    let mut checkpoints = 0;
    while job.writer.moves_waiting() {
        let stamp = job.writer.committed + 1;
        job.writer.recorded(stamp);
        job.writer
            .commit_moves(&mut job.tree, stamp)
            .expect("moves");
        checkpoints += 1;
    }
    let after = super::moves::TALLY.with(std::cell::Cell::get);
    assert_eq!(after.moves - before.moves, N as u64 + 1);
    assert_eq!(checkpoints, N + 2);
    let weighed = after.weighed - before.weighed;
    assert!(
        weighed <= ((checkpoints + 1) * (N + 1)) as u64,
        "{weighed} files read over {checkpoints} checkpoints"
    );
    assert_eq!(job.file("beacon.txt"), b"t");
    for (k, member) in members.iter().enumerate() {
        let name = format!("beacon ({}).txt", k + 1);
        assert_eq!(job.root().get(*member).unwrap().output_name, name);
        assert_eq!(job.file(&name), [k as u8]);
    }
}

#[test]
fn a_member_closes_exactly_when_covered_at_its_length() {
    let mut job = Job::new(PLENTY);
    let member = job.member("video.mkv", Some(9));
    job.send(member, 0, b"abc", Provenance::Fresh);
    assert!(job.is_open(NodeId::ROOT, member));
    // The file starts at its declared length exactly where its filesystem
    // makes a hole of the rest, and is as long as its bytes where not.
    let length = std::fs::metadata(job.dir.path().join("video.mkv"))
        .unwrap()
        .len();
    let sized = weaver_server_disk::pipeline::graph::sparse::sizes_files_in(&Location::local(
        job.dir.path(),
    ));
    assert_eq!(length, if sized { 9 } else { 3 });
    job.send(member, 6, b"end", Provenance::Fresh);
    assert!(job.is_open(NodeId::ROOT, member));
    job.send(member, 3, b"mid", Provenance::Fresh);
    assert!(!job.is_open(NodeId::ROOT, member));
    assert_eq!(job.file("video.mkv"), b"abcmidend");
}

// A member whose object states a CRC32 for its bytes is checked when it
// closes: bytes that each arrived good but together fail the stated
// checksum are damage on the whole member, and bytes that match it stay
// clean.
#[test]
fn a_member_failing_its_stated_checksum_is_damaged_when_it_closes() {
    for (sent, damaged) in [(&b"abcmidend"[..], false), (&b"abcmixend"[..], true)] {
        let mut job = Job::new(PLENTY);
        let member = job.member("video.mkv", Some(9));
        job.tree
            .namespace_mut(NodeId::ROOT)
            .and_then(|namespace| namespace.get_mut(member))
            .expect("the announced member")
            .crc32 = Some(crc32(b"abcmidend"));
        job.send(member, 0, sent, Provenance::Fresh);
        job.close(member);
        assert!(!job.is_open(NodeId::ROOT, member));
        let expected = if damaged {
            vec![(member, ByteRange::new(0, 9))]
        } else {
            Vec::new()
        };
        assert_eq!(
            job.root().damaged_ranges().collect::<Vec<_>>(),
            expected,
            "sent {:?}",
            String::from_utf8_lossy(sent)
        );
    }
}

// The tree's coverage and the leaf on disk agree: a run the coverage records
// that the file no longer gives back ends the replay with the file's error.
#[test]
fn replaying_a_leaf_whose_file_is_gone_ends_in_the_leaf_error() {
    let mut job = Job::new(PLENTY);
    let member = job.member("video.mkv", Some(5));
    job.send(member, 0, b"bytes", Provenance::Fresh);
    assert!(!job.is_open(NodeId::ROOT, member));
    std::fs::remove_file(job.dir.path().join("video.mkv")).expect("remove the leaf");

    let mut build = job.build();
    let replayed = job.writer.replay_file(
        &mut job.tree,
        &mut build,
        &Source,
        NodeId::ROOT,
        member,
        None,
        &mut job.out,
    );
    assert!(
        matches!(&replayed, Err(WriteError::Leaf(LeafError::Io { source, .. })) if source.kind() == std::io::ErrorKind::NotFound),
        "{replayed:?}"
    );
}

// A range held as damage may never have arrived: a lost tail past what the
// file holds is no read, and the replay hands down what the file has.
#[test]
fn replaying_a_leaf_whose_lost_tail_was_never_written_replays_what_it_holds() {
    let mut job = Job::new(PLENTY);
    let member = job.member("video.mkv", None);
    job.send(member, 0, b"bytes", Provenance::Fresh);
    let mut effects = Vec::new();
    job.tree.damage(
        NodeId::ROOT,
        VolumeIndex(member.0),
        ByteRange::new(5, 15),
        &mut effects,
    );
    let mut build = job.build();
    job.writer
        .apply_all(&mut job.tree, &mut build, &Source, effects, &mut job.out)
        .expect("apply the loss");
    assert_eq!(
        std::fs::metadata(job.dir.path().join("video.mkv"))
            .unwrap()
            .len(),
        5,
        "a member of unknown length is only as long as what arrived"
    );

    let replayed = job.writer.replay_file(
        &mut job.tree,
        &mut build,
        &Source,
        NodeId::ROOT,
        member,
        None,
        &mut job.out,
    );
    assert!(replayed.is_ok(), "{replayed:?}");
    assert_eq!(job.file("video.mkv"), b"bytes");
}

#[test]
fn a_member_of_unknown_length_is_sized_when_it_closes() {
    let mut job = Job::new(PLENTY);
    let member = job.member("post.uu", None);
    job.send(member, 0, b"abc", Provenance::Fresh);
    job.send(member, 3, b"def", Provenance::Fresh);
    job.close(member);
    assert_eq!(job.root().get(member).unwrap().length, Some(6));
    assert_eq!(job.file("post.uu"), b"abcdef");
}

#[test]
fn directory_members_and_empty_members_exist_once_announced() {
    let mut job = Job::new(PLENTY);
    let extras = job.member("extras/", Some(0));
    job.member("empty.txt", Some(0));
    let nested = job.member("extras/inner.txt", Some(2));
    job.send(nested, 0, b"hi", Provenance::Fresh);
    assert!(job.dir.path().join("extras").is_dir());
    job.close(extras);
    assert!(job.dir.path().join("extras").is_dir());
    assert_eq!(job.file("empty.txt"), b"");
    assert_eq!(job.file("extras/inner.txt"), b"hi");
}

// A store that learns its map last: the body arrives first and has no
// place, so it is held for the volume; the map announces the member, and
// what was held goes down again to reach it.
#[test]
fn bytes_held_before_a_store_knows_its_map_reach_the_member_once_it_does() {
    let mut job = Job::new(PLENTY);
    let member = job.member("a.7z", Some(map_at().end));
    let mut front = seven_z().to_vec();
    front.extend_from_slice(b"hello");
    job.send(member, 0, &front, Provenance::Fresh);
    assert!(!job.tree.is_undecided(NodeId::ROOT, member));
    assert_eq!(job.writer.held_bytes(NodeId::ROOT), body().len());
    assert!(!job.dir.path().join("inner.bin").exists());

    job.send(member, map_at().start, MAP, Provenance::Fresh);
    assert_eq!(job.writer.held_bytes(NodeId::ROOT), 0);
    assert_eq!(job.accountant.usage().resident, 0);
    assert_eq!(job.file("inner.bin"), b"hello");

    // The volume reads back whole through the object's placements.
    let access = job.writer.access(&job.tree, LoopSite::ReadOn);
    let mut posted = Vec::new();
    assert!(access.read_at(
        NodeId::ROOT,
        member,
        ByteRange::new(0, map_at().end),
        &mut posted
    ));
    let mut whole = front;
    whole.extend_from_slice(MAP);
    assert_eq!(posted, whole);
}

// Held bytes go down again with the checksum the source took of them when
// they came, whether they stayed in memory or were paged to scratch and
// read back: the object below is handed them proven, as a first delivery
// is, and hashes nothing of them again.
#[test]
fn held_bytes_go_down_again_with_the_source_s_checksums() {
    for resident_limit in [u64::MAX, 2] {
        let mut job = Job::new(HoldBudgets {
            resident_limit,
            ..PLENTY
        });
        let member = job.member("a.7z", Some(map_at().end));
        let mut front = seven_z().to_vec();
        front.extend_from_slice(b"hello");
        job.send(member, 0, &front, Provenance::Fresh);
        assert_eq!(job.writer.held_bytes(NodeId::ROOT), body().len());
        let paged = job.accountant.usage().scratch;
        assert_eq!(paged > 0, resident_limit == 2, "limit {resident_limit}");
        LATE_HEARD.with_borrow_mut(Vec::clear);

        job.send(member, map_at().start, MAP, Provenance::Fresh);

        assert_eq!(job.writer.held_bytes(NodeId::ROOT), 0);
        assert_eq!(job.file("inner.bin"), b"hello");
        let replayed: Vec<_> = LATE_HEARD
            .with_borrow(Clone::clone)
            .into_iter()
            .filter(|(range, _)| *range == body())
            .collect();
        assert_eq!(
            replayed,
            vec![(body(), Some(u64::from(SOURCE_CRC)))],
            "limit {resident_limit}: the held body comes back proven by the source"
        );
    }
}

// A pass over the holds asks only the volumes that hold bytes: of six
// hundred members and two stores waiting on their maps, each store is asked
// once its bytes are held, a delivery to a plain member asks neither again,
// and each map then releases its own.
#[test]
fn a_pass_over_the_holds_asks_only_the_volumes_that_hold_bytes() {
    let mut job = Job::new(PLENTY);
    let plain: Vec<MemberId> = (0..600)
        .map(|index| job.member(&format!("f{index}.bin"), Some(4)))
        .collect();
    let stores = [
        job.member("a.7z", Some(map_at().end)),
        job.member("b.7z", Some(map_at().end)),
    ];
    let mut front = seven_z().to_vec();
    front.extend_from_slice(b"hello");
    RELEASE_ASKED.set(0);
    for store in stores {
        job.send(store, 0, &front, Provenance::Fresh);
    }
    // Each store's first hold has it asked once, by the pass after it.
    assert_eq!(RELEASE_ASKED.get(), stores.len());
    assert_eq!(job.writer.held_bytes(NodeId::ROOT), 2 * body().len());
    RELEASE_ASKED.set(0);
    RELEASE_VISITED.set(0);

    job.send(plain[0], 0, b"data", Provenance::Fresh);

    // A settled volume is not visited again: nothing moved for either store.
    assert_eq!(RELEASE_ASKED.get(), 0);
    assert_eq!(RELEASE_VISITED.get(), 0);
    assert_eq!(job.writer.held_bytes(NodeId::ROOT), 2 * body().len());
    job.send(stores[0], map_at().start, MAP, Provenance::Fresh);
    assert_eq!(job.writer.held_bytes(NodeId::ROOT), body().len());
    job.send(stores[1], map_at().start, MAP, Provenance::Fresh);
    assert_eq!(job.writer.held_bytes(NodeId::ROOT), 0);
}

// A pass asks a store where its held bytes go only once the store's
// placement number moved: deliveries that move nothing locate nothing, and
// the map that moves it releases the body, written as it came.
#[test]
fn a_pass_locates_held_bytes_only_once_their_object_s_map_moved() {
    let mut job = Job::new(PLENTY);
    let plain: Vec<MemberId> = (0..20)
        .map(|index| job.member(&format!("f{index}.bin"), Some(4)))
        .collect();
    let store = job.member("a.7z", Some(map_at().end));
    let mut front = seven_z().to_vec();
    front.extend_from_slice(b"hello");
    job.send(store, 0, &front, Provenance::Fresh);
    assert_eq!(job.writer.held_bytes(NodeId::ROOT), body().len());
    job.send(plain[0], 0, b"data", Provenance::Fresh);
    RELEASE_ASKED.set(0);
    RELEASE_LOCATED.set(0);
    RELEASE_VISITED.set(0);

    for member in &plain[1..] {
        job.send(*member, 0, b"data", Provenance::Fresh);
    }

    // A settled volume is not visited again: the store's number did not
    // move, so no pass asks it.
    assert_eq!(RELEASE_ASKED.get(), 0, "a settled store is not asked again");
    assert_eq!(RELEASE_VISITED.get(), 0);
    assert_eq!(RELEASE_LOCATED.get(), 0, "and locates nothing");
    assert_eq!(job.writer.held_bytes(NodeId::ROOT), body().len());
    job.send(store, map_at().start, MAP, Provenance::Fresh);
    assert_eq!(
        RELEASE_LOCATED.get(),
        1,
        "the map moved it: the body is located"
    );
    assert_eq!(RELEASE_VISITED.get(), 1, "the moved store, once");
    assert_eq!(RELEASE_ASKED.get(), 1);
    assert_eq!(job.writer.held_bytes(NodeId::ROOT), 0);
    assert_eq!(job.file("inner.bin"), b"hello");
}

// The ledger confines every name to the working dir: a name that would
// climb out is written under the part of it that stays inside.
#[test]
fn a_name_that_would_escape_the_working_dir_is_confined() {
    let mut job = Job::new(PLENTY);
    let member = job
        .tree
        .announce_root("../escape.txt", Some(2), &mut Vec::new());
    job.send(member, 0, b"no", Provenance::Fresh);
    assert_eq!(job.file("escape.txt"), b"no");
}

#[test]
fn a_rename_moves_the_file_and_the_name_allocation() {
    let mut job = Job::new(PLENTY);
    let member = job.member("3f9a.bin", Some(4));
    job.send(member, 0, b"data", Provenance::Fresh);
    let mut build = job.build();
    let renamed = job
        .writer
        .rename(
            &mut job.tree,
            &mut build,
            NodeId::ROOT,
            member,
            "show.part01.rar",
        )
        .expect("rename");
    assert_eq!(renamed, "show.part01.rar");
    // The file stays where it sat until a checkpoint records the name.
    assert_eq!(job.file("3f9a.bin"), b"data");
    job.commit();
    assert_eq!(job.file("show.part01.rar"), b"data");
    assert!(!job.dir.path().join("3f9a.bin").exists());
    let next = job.member("3f9a.bin", None);
    assert_eq!(job.root().get(next).unwrap().output_name, "3f9a.bin");
}

// A member renamed and then discarded before its file moved leaves its old
// name once the checkpoint that says the file is gone has committed: the
// member kept off the name meanwhile takes it. The file itself stays where
// the database names it until then, so a restore from the checkpoint before
// finds it.
#[test]
fn a_name_a_discarded_file_sat_at_is_free_once_its_checkpoint_commits() {
    let mut job = Job::new(PLENTY);
    let member = job.member("3f9a.bin", Some(4));
    job.send(member, 0, b"data", Provenance::Fresh);
    let mut build = job.build();
    job.writer
        .rename(&mut job.tree, &mut build, NodeId::ROOT, member, "show.mkv")
        .expect("rename");
    let leaf = job
        .writer
        .files_mut(NodeId::ROOT)
        .leaves
        .remove(&member)
        .expect("leaf");
    job.writer.discard(leaf).expect("discard");
    assert_eq!(job.file("3f9a.bin"), b"data");
    let next = job.member("3f9a.bin", None);
    assert_eq!(job.root().get(next).unwrap().output_name, "3f9a (1).bin");
    job.commit();
    assert!(!job.dir.path().join("3f9a.bin").exists());
    assert_eq!(job.root().get(next).unwrap().output_name, "3f9a.bin");
    assert!(!job.writer.moves_waiting());
}

// A file none of whose bytes were written was never made, so discarding it
// leaves nothing to go: a file made at its path before the checkpoint
// commits, such as the envelope of the volume's next holder, is a newer one
// and stays once it does.
#[test]
fn a_discarded_leaf_with_no_file_takes_no_newer_file_at_its_path() {
    let mut job = Job::new(PLENTY);
    let name = crate::pipeline::graph::envelope::envelope_name(NodeId(2), 1);
    let leaf = Leaf::at(&Location::local(job.dir.path()), &name);
    job.writer.discard(leaf).expect("discard");
    let path = job.dir.path().join(&name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"next").unwrap();
    job.commit();
    assert_eq!(std::fs::read(&path).unwrap(), b"next");
}

// The other order: the newer file is at the path before the leaf that never
// made one is discarded. The path holding a file says nothing of the leaf.
#[test]
fn a_discarded_leaf_with_no_file_leaves_a_newer_file_already_at_its_path() {
    let mut job = Job::new(PLENTY);
    let name = crate::pipeline::graph::envelope::envelope_name(NodeId(2), 1);
    let leaf = Leaf::at(&Location::local(job.dir.path()), &name);
    let path = job.dir.path().join(&name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"next").unwrap();
    job.writer.discard(leaf).expect("discard");
    job.commit();
    assert_eq!(std::fs::read(&path).unwrap(), b"next");
}

#[test]
fn a_new_repair_leaf_cannot_outlive_its_uncommitted_name_during_a_move() {
    let mut job = Job::new(PLENTY);
    let donor = job.member("b.bin", Some(5));
    job.send(donor, 0, b"alpha", Provenance::Fresh);
    let mut build = job.build();
    job.writer
        .rename(&mut job.tree, &mut build, NodeId::ROOT, donor, "a.bin")
        .unwrap();
    let repair = job.member("b.bin", Some(5));
    assert_eq!(job.root().get(repair).unwrap().output_name, "b (1).bin");
    let recorded_repair = job.root().get(repair).unwrap().clone();
    let donor_file = job.writer.file_state(NodeId::ROOT, donor);
    let repair_file = job.writer.file_state(NodeId::ROOT, repair);
    assert!(donor_file.has_file);
    assert_eq!(donor_file.on_disk.as_deref(), Some("b.bin"));
    assert!(!repair_file.has_file);
    job.writer.recorded(1);

    // Repair returns after this checkpoint was captured. Its first file
    // must stay unpublished until a checkpoint also records its ownership.
    job.send(repair, 0, b"bravo", Provenance::Repaired);
    assert!(job.writer.commit_moves(&mut job.tree, 1).unwrap());
    assert_eq!(job.file("a.bin"), b"alpha");
    assert!(
        !job.dir.path().join("b (1).bin").exists(),
        "a crash must not strand a repair at an uncommitted temporary name"
    );

    // Restore exactly the captured member and file facts. The newer repair
    // bytes are not adopted; the recorded donor is found after its move.
    *job.tree
        .namespace_mut(NodeId::ROOT)
        .unwrap()
        .get_mut(repair)
        .unwrap() = recorded_repair;
    job.tree.rebuild_names();
    job.writer = NamespaceWriter::new(
        1,
        weaver_server_disk::store::Location::local(job.dir.path().to_path_buf()),
        Arc::clone(&job.accountant),
        CapacityReader::unknown(),
    );
    job.writer
        .restore_file(&job.tree, NodeId::ROOT, donor, &donor_file, &Unsourced)
        .unwrap();
    job.writer
        .restore_file(&job.tree, NodeId::ROOT, repair, &repair_file, &Unsourced)
        .unwrap();
    for (node, member, name) in job.writer.waiting() {
        job.tree.leaving(node, member, &name);
    }
    let mut settled = Vec::new();
    job.tree.settle_names(&mut settled);
    job.writer.moved(&mut job.tree, &settled).unwrap();
    let mut uncommitted = Vec::new();
    assert!(
        !job.writer
            .read_posted(&job.tree, repair, ByteRange::new(0, 5), &mut uncommitted)
    );
    job.send(repair, 0, b"bravo", Provenance::Repaired);
    job.commit();
    assert_eq!(job.file("a.bin"), b"alpha");
    assert_eq!(job.file("b.bin"), b"bravo");
    assert!(!job.dir.path().join("b (1).bin").exists());
}

#[test]
fn a_new_repair_leaf_waits_while_only_a_vacated_name_is_uncommitted() {
    let mut job = Job::new(PLENTY);
    let donor = job.member("b.bin", Some(5));
    job.send(donor, 0, b"alpha", Provenance::Fresh);
    let mut build = job.build();
    job.writer
        .rename(&mut job.tree, &mut build, NodeId::ROOT, donor, "a.bin")
        .unwrap();
    job.writer.recorded(1);
    assert!(job.writer.commit_moves(&mut job.tree, 1).unwrap());
    assert!(job.writer.moves.is_empty());
    assert!(!job.writer.left.is_empty());

    let repair = job.member("b.bin", Some(5));
    assert_eq!(job.root().get(repair).unwrap().output_name, "b (1).bin");
    job.send(repair, 0, b"bravo", Provenance::Repaired);
    assert!(!job.dir.path().join("b (1).bin").exists());
    let pending = job.writer.file_state(NodeId::ROOT, repair);
    assert!(pending.has_file);
    let pending_name = format!(
        "{}/graph-waiting-0-{}",
        weaver_graph::names::INTERNAL_DIR,
        repair.0
    );
    assert_eq!(pending.on_disk.as_deref(), Some(pending_name.as_str()));
    job.commit();
    assert_eq!(job.file("a.bin"), b"alpha");
    assert_eq!(job.file("b.bin"), b"bravo");
    assert!(!job.dir.path().join("b (1).bin").exists());
}

#[test]
fn a_committed_leaf_move_rejects_an_unowned_destination() {
    let mut job = Job::new(PLENTY);
    let member = job.member("source.bin", Some(5));
    job.send(member, 0, b"owned", Provenance::Fresh);
    let mut build = job.build();
    job.writer
        .rename(
            &mut job.tree,
            &mut build,
            NodeId::ROOT,
            member,
            "target.bin",
        )
        .expect("rename intent");
    job.writer.recorded(2);
    std::fs::write(job.dir.path().join("target.bin"), b"unrelated").unwrap();
    assert!(!job.writer.commit_moves(&mut job.tree, 1).unwrap());
    let error = job.writer.commit_moves(&mut job.tree, 2).unwrap_err();
    assert!(
        matches!(error, WriteError::Leaf(LeafError::Io { source, .. }) if source.kind() == std::io::ErrorKind::AlreadyExists)
    );
    assert_eq!(job.file("source.bin"), b"owned");
    assert_eq!(job.file("target.bin"), b"unrelated");
    assert_eq!(
        job.writer.waiting(),
        vec![(NodeId::ROOT, member, "source.bin".into())]
    );
    assert_eq!(job.root().get(member).unwrap().output_name, "target.bin");
    // Removing the obstruction is an explicit storage repair. The failed
    // move kept the same recorded source and intent for a later retry.
    std::fs::remove_file(job.dir.path().join("target.bin")).unwrap();
    assert!(job.writer.commit_moves(&mut job.tree, 2).unwrap());
    assert_eq!(job.file("target.bin"), b"owned");
}

#[test]
fn an_exclusive_leaf_move_preserves_case_only_renaming() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(directory.path().join("BEACON.BIN"), b"owned").unwrap();
    let mut leaf = Leaf::found(&Location::local(directory.path()), "BEACON.BIN").unwrap();
    // The name ledger intentionally keeps an already-equivalent spelling.
    // Exercise the filesystem operation with an actual leaf move intent.
    leaf.intend("beacon.bin");
    assert_eq!(leaf.move_on().unwrap(), Some("BEACON.BIN".into()));
    assert_eq!(
        std::fs::read(directory.path().join("beacon.bin")).unwrap(),
        b"owned"
    );
    let names: Vec<_> = std::fs::read_dir(directory.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert!(names.iter().any(|name| name == "beacon.bin"));
    assert!(!names.iter().any(|name| name == "BEACON.BIN"));
}

// One file wants the name another still sits at, and the checkpoint that
// says the other leaves it comes later: the earlier commit moves nothing
// onto the name, the later one moves the other file off it, and the first
// moves on only once the checkpoint that records that move has committed.
// No file lands on bytes still written under the name, whatever the file
// system folds.
#[test]
fn a_file_waits_off_a_name_another_file_still_sits_at() {
    let mut job = Job::new(PLENTY);
    let (first, second) = (MemberId(1), MemberId(2));
    for (member, name, bytes) in [(first, "x.bin", b"alpha"), (second, "y.bin", b"bravo")] {
        std::fs::write(job.dir.path().join(name), bytes).expect("file");
        let leaf = Leaf::found(&Location::local(job.dir.path()), name).unwrap();
        job.writer
            .files_mut(NodeId::ROOT)
            .leaves
            .insert(member, leaf);
    }
    job.writer.intend(NodeId::ROOT, first, "y.bin");
    job.writer.recorded(1);
    job.writer.intend(NodeId::ROOT, second, "z.bin");
    job.writer.recorded(2);

    let moved = job.writer.commit_moves(&mut job.tree, 1).expect("commit");
    assert!(!moved);
    assert_eq!(job.file("x.bin"), b"alpha");
    assert_eq!(job.file("y.bin"), b"bravo");

    let moved = job.writer.commit_moves(&mut job.tree, 2).expect("commit");
    assert!(moved);
    assert_eq!(job.file("z.bin"), b"bravo");
    assert_eq!(job.file("x.bin"), b"alpha");
    assert!(!job.dir.path().join("y.bin").exists());

    job.commit();
    assert_eq!(job.file("y.bin"), b"alpha");
    assert_eq!(job.file("z.bin"), b"bravo");
    assert!(!job.dir.path().join("x.bin").exists());
}

#[test]
fn delivery_releases_partial_and_retired_files_without_changing_their_bytes() {
    let mut job = Job::new(PLENTY);
    let member = job.member("partial.bin", Some(10));
    job.send(member, 0, b"front", Provenance::Fresh);
    let mut retired = Leaf::at(&Location::local(job.dir.path()), "retired.bin");
    retired
        .write(LoopSite::LeafWrite, 0, b"old", None, false)
        .unwrap();
    job.writer.discard(retired).unwrap();
    let mut scratch = Leaf::at(&Location::local(job.dir.path()), ".weaver-chunks/scratch");
    scratch
        .write(LoopSite::LeafWrite, 0, b"held", None, false)
        .unwrap();
    job.writer.files_mut(NodeId::ROOT).scratch = Some(scratch);
    assert_eq!(job.writer.open_files().len(), 3);
    let partial = job.file("partial.bin");
    job.writer.release_handles();
    assert!(job.writer.open_files().is_empty());
    assert_eq!(job.file("partial.bin"), partial);
    assert_eq!(job.file("retired.bin"), b"old");
    assert_eq!(job.file(".weaver-chunks/scratch"), b"held");
    assert_eq!(job.root().get(member).unwrap().coverage.bytes_covered(), 5);
    // Releasing the handle does not bypass the checkpoint that owns removal.
    job.commit();
    assert!(!job.dir.path().join("retired.bin").exists());
    assert_eq!(job.file("partial.bin"), partial);
}

// Whether the member's file waits under the internal directory.
fn waits(job: &Job, member: MemberId) -> bool {
    job.writer.files[&NodeId::ROOT].leaves[&member]
        .name()
        .starts_with(weaver_graph::names::INTERNAL_DIR)
}

// A move waiting for one member holds the names it involves, never the
// rest: a member whose name nothing holds opens its file there at once.
#[test]
fn a_free_name_opens_at_once_while_another_members_move_waits() {
    let mut job = Job::new(PLENTY);
    let first = job.member("3f9a.bin", Some(5));
    job.send(first, 0, b"alpha", Provenance::Fresh);
    let mut build = job.build();
    job.writer
        .rename(&mut job.tree, &mut build, NodeId::ROOT, first, "show.mkv")
        .expect("rename");
    assert!(job.writer.moves_waiting());
    let second = job.member("extra.bin", Some(5));
    job.send(second, 0, b"bravo", Provenance::Fresh);
    assert!(!waits(&job, second));
    assert_eq!(job.file("extra.bin"), b"bravo");
    assert_eq!(job.writer.file_state(NodeId::ROOT, second).on_disk, None);
    job.commit();
    assert_eq!(job.file("show.mkv"), b"alpha");
    assert_eq!(job.file("extra.bin"), b"bravo");
    assert!(!job.dir.path().join("3f9a.bin").exists());
}

// The name a waiting move wants is that member's: a file for another member
// at that name waits off it, and once the move has run both files stand
// where they belong, neither written over.
#[test]
fn a_name_a_waiting_move_wants_is_held_for_it() {
    let mut job = Job::new(PLENTY);
    let (first, second) = (MemberId(1), MemberId(2));
    std::fs::write(job.dir.path().join("x.bin"), b"alpha").expect("file");
    job.writer
        .files_mut(NodeId::ROOT)
        .leaves
        .insert(first, Leaf::at(&Location::local(job.dir.path()), "x.bin"));
    job.writer.intend(NodeId::ROOT, first, "y.bin");
    let leaf = job.writer.new_leaf(
        (NodeId::ROOT, second),
        "y.bin",
        false,
        &weaver_server_disk::store::Location::local(job.dir.path()),
    );
    job.writer
        .files_mut(NodeId::ROOT)
        .leaves
        .insert(second, leaf);
    assert!(waits(&job, second));
    assert_eq!(
        job.writer.files[&NodeId::ROOT].leaves[&second].wants(),
        Some("y.bin")
    );
}

// A name a file left stays shut until the checkpoint recording it left has
// committed, and so does every name that runs through it as a directory.
#[test]
fn a_left_name_and_the_names_under_it_stay_shut_until_recorded() {
    let mut job = Job::new(PLENTY);
    let first = MemberId(1);
    std::fs::write(job.dir.path().join("box"), b"alpha").expect("file");
    job.writer.files_mut(NodeId::ROOT).leaves.insert(
        first,
        Leaf::found(&Location::local(job.dir.path()), "box").unwrap(),
    );
    job.writer.intend(NodeId::ROOT, first, "crate.bin");
    job.writer.recorded(1);
    assert!(job.writer.commit_moves(&mut job.tree, 1).expect("commit"));
    assert_eq!(job.file("crate.bin"), b"alpha");
    assert!(job.writer.moves.is_empty());
    for (member, name) in [(MemberId(2), "box"), (MemberId(3), "box/inner.bin")] {
        let leaf = job.writer.new_leaf(
            (NodeId::ROOT, member),
            name,
            false,
            &weaver_server_disk::store::Location::local(job.dir.path()),
        );
        assert!(
            leaf.name().starts_with(weaver_graph::names::INTERNAL_DIR),
            "{name}"
        );
    }
    job.writer.recorded(2);
    assert!(job.writer.commit_moves(&mut job.tree, 2).expect("commit"));
    assert!(!job.writer.moves_waiting());
    for (member, name) in [(MemberId(4), "box"), (MemberId(5), "box/inner.bin")] {
        let leaf = job.writer.new_leaf(
            (NodeId::ROOT, member),
            name,
            false,
            &weaver_server_disk::store::Location::local(job.dir.path()),
        );
        assert_eq!(leaf.name(), name);
    }
}

// A member renamed twice before its file moved: the database still gives
// it the first new name, as the one its file waits for, until a checkpoint
// saying otherwise commits. A file for another member given that name
// meanwhile waits off it, so a restore from the earlier checkpoint finds
// nothing in the way of the move it holds to.
#[test]
fn a_name_the_database_still_gives_a_renamed_member_stays_shut() {
    let mut job = Job::new(PLENTY);
    let first = job.member("3f9a.bin", Some(5));
    job.send(first, 0, b"alpha", Provenance::Fresh);
    let mut build = job.build();
    job.writer
        .rename(&mut job.tree, &mut build, NodeId::ROOT, first, "x.bin")
        .expect("rename");
    job.writer.recorded(1);
    job.writer
        .rename(&mut job.tree, &mut build, NodeId::ROOT, first, "y.bin")
        .expect("rename");
    let second = job.member("x.bin", Some(5));
    assert_eq!(job.root().get(second).unwrap().output_name, "x.bin");
    job.send(second, 0, b"bravo", Provenance::Fresh);
    assert!(!job.dir.path().join("x.bin").exists());
    assert!(waits(&job, second));
    job.commit();
    assert_eq!(job.file("y.bin"), b"alpha");
    assert_eq!(job.file("x.bin"), b"bravo");
    assert!(!job.dir.path().join("3f9a.bin").exists());
}

// A file opened at its name while another member's move waits, then the
// job stops before the checkpoint covering that move commits. Restored from
// the checkpoint, each member's bytes are where the database gives them:
// the new file at its name, the waiting one where it sat, and the move then
// runs over nothing.
#[test]
fn a_restore_finds_a_file_opened_while_a_move_waited_at_its_name() {
    let mut job = Job::new(PLENTY);
    let first = job.member("3f9a.bin", Some(5));
    job.send(first, 0, b"alpha", Provenance::Fresh);
    let mut build = job.build();
    job.writer
        .rename(&mut job.tree, &mut build, NodeId::ROOT, first, "show.mkv")
        .expect("rename");
    let second = job.member("extra.bin", Some(5));
    job.send(second, 0, b"bravo", Provenance::Fresh);
    let first_file = job.writer.file_state(NodeId::ROOT, first);
    let second_file = job.writer.file_state(NodeId::ROOT, second);
    assert_eq!(first_file.on_disk.as_deref(), Some("3f9a.bin"));
    assert_eq!(second_file.on_disk, None);
    job.writer.recorded(1);

    job.writer = NamespaceWriter::new(
        1,
        weaver_server_disk::store::Location::local(job.dir.path().to_path_buf()),
        Arc::clone(&job.accountant),
        CapacityReader::unknown(),
    );
    job.writer
        .restore_file(&job.tree, NodeId::ROOT, first, &first_file, &Unsourced)
        .unwrap();
    job.writer
        .restore_file(&job.tree, NodeId::ROOT, second, &second_file, &Unsourced)
        .unwrap();
    for (member, name, bytes) in [
        (first, "3f9a.bin", b"alpha"),
        (second, "extra.bin", b"bravo"),
    ] {
        assert_eq!(job.writer.files[&NodeId::ROOT].leaves[&member].name(), name);
        let mut read = Vec::new();
        assert!(
            job.writer
                .read_posted(&job.tree, member, ByteRange::new(0, 5), &mut read)
        );
        assert_eq!(read, bytes);
    }
    assert_eq!(
        job.writer.files[&NodeId::ROOT].leaves[&first].wants(),
        Some("show.mkv")
    );
    job.commit();
    assert_eq!(job.file("show.mkv"), b"alpha");
    assert_eq!(job.file("extra.bin"), b"bravo");
    assert!(!job.dir.path().join("3f9a.bin").exists());
}

#[test]
fn damaged_bytes_are_written_and_marked_and_a_repair_overwrites_them() {
    let mut job = Job::new(PLENTY).with_set(Some(Fix {
        name: "video.mkv",
        read: ByteRange::new(0, 8),
        fix: (2, b"OK"),
    }));
    let member = job.member("video.mkv", Some(8));
    job.send(member, 0, b"go", Provenance::Fresh);
    job.send(member, 2, b"XX", Provenance::Damaged);
    job.send(member, 4, b"good", Provenance::Fresh);
    assert_eq!(job.file("video.mkv"), b"goXXgood");
    assert!(!job.root().is_clean());
    assert_eq!(
        job.root().damaged_ranges().collect::<Vec<_>>(),
        vec![(member, ByteRange::new(2, 4))]
    );

    let mut build = job.build();
    let due = job.tree.recovery_nodes(NodeId::ROOT);
    let outcomes = job.repair(&mut build, NodeId::ROOT, &due);
    let outcomes: Vec<RepairOutcome> = outcomes.into_iter().map(|(_, outcome)| outcome).collect();
    assert_eq!(outcomes, vec![RepairOutcome::Repaired { slices: 1 }]);
    let seen = job.par.lock().unwrap();
    assert_eq!(seen.read.as_deref(), Some(&b"goXXgood"[..]));
    assert_eq!(
        seen.volume.as_deref(),
        Some(PAR2_SIGNATURE),
        "the set reads its own volume back from its member's file"
    );
    drop(seen);
    assert_eq!(job.writer.read_backs(), 1);
    assert_eq!(job.file("set.par2"), PAR2_SIGNATURE);
    assert_eq!(job.file("video.mkv"), b"goOKgood");
    let coverage = &job.root().get(member).unwrap().coverage;
    assert!(coverage.is_clean());
    assert!(
        coverage
            .overlapping(ByteRange::new(2, 4))
            .all(|run| run.provenance == Provenance::Repaired)
    );
}

#[test]
fn the_segment_feed_is_evidence_unless_the_bytes_are_damage() {
    let mut job = Job::new(PLENTY).with_set(None);
    let member = job.member("video.mkv", Some(12));
    let uncovered = job.member("other.mkv", Some(2));
    job.send(member, 0, b"fresh", Provenance::Fresh);
    job.send(member, 5, b"bad", Provenance::Damaged);
    job.send(member, 8, b"good", Provenance::Repaired);
    job.send(uncovered, 0, b"no", Provenance::Fresh);
    assert_eq!(
        job.par.lock().unwrap().fed,
        vec![
            Segment {
                range: ByteRange::new(0, 5),
                crc32: SOURCE_CRC,
                verified: true,
            },
            Segment {
                range: ByteRange::new(5, 8),
                crc32: crc32(b"bad"),
                verified: false,
            },
            Segment {
                range: ByteRange::new(8, 12),
                crc32: crc32(b"good"),
                verified: true,
            },
        ]
    );
}

// The first three bytes of the signature leave the member undecided; the
// rest binds it to the store, and the held front goes down after it.
fn bound_store(job: &mut Job) -> (MemberId, NodeId) {
    bound_store_at(job, "pack.bin")
}

fn bound_store_at(job: &mut Job, name: &str) -> (MemberId, NodeId) {
    let member = job.member(name, None);
    job.send(member, 0, &SIGNATURE[..3], Provenance::Fresh);
    let mut rest = SIGNATURE[3..].to_vec();
    rest.extend_from_slice(b"hello");
    job.send(member, 3, &rest, Provenance::Fresh);
    let (child, _) = job
        .tree
        .child_of(NodeId::ROOT, member)
        .expect("bound to the store");
    (member, child)
}

#[test]
fn a_bound_member_reads_back_through_its_envelope_and_its_child() {
    let mut job = Job::new(PLENTY);
    let (member, child) = bound_store(&mut job);
    assert_eq!(job.writer.held_bytes(NodeId::ROOT), 0);
    assert_eq!(job.file("inner.bin"), b"hello");
    assert!(!job.dir.path().join("pack.bin").exists());

    let access = job.writer.access(&job.tree, LoopSite::ReadOn);
    let mut posted = Vec::new();
    assert!(access.read_at(NodeId::ROOT, member, ByteRange::new(0, 12), &mut posted));
    assert_eq!(posted, [SIGNATURE, b"hello"].concat());

    let mut inner = Vec::new();
    assert!(access.read_at(child, MemberId(0), ByteRange::new(1, 4), &mut inner));
    assert_eq!(inner, b"ell");

    let mut beyond = vec![1u8];
    assert!(!access.read_at(NodeId::ROOT, member, ByteRange::new(10, 20), &mut beyond));
    assert_eq!(
        beyond,
        vec![1u8],
        "a failed read leaves the buffer as it was"
    );
}

// Bytes kept in an envelope that the store's map now places elsewhere, more
// of them than one read back takes, are read back from the envelope a
// `READ_BACK` at a time and held for the member byte for byte, in RAM or in
// its spill file at their own offsets.
#[test]
fn unkept_envelope_bytes_are_read_back_a_bounded_piece_at_a_time() {
    for (budgets, case) in [(PLENTY, "in RAM"), (NO_ROOM, "spilled")] {
        let mut job = Job::new(budgets);
        let (member, child) = bound_store(&mut job);
        let (_, volume) = job.tree.child_of(NodeId::ROOT, member).expect("bound");
        let kept = payload(3 * READ_BACK as usize + 5);
        let range = ByteRange::at(4096, kept.len() as u64);
        job.writer
            .envelopes
            .keep(child, volume.0, range.start, &kept, Provenance::Fresh)
            .expect("kept");

        crate::pipeline::graph::envelope::READ_MOST.set(0);
        job.writer
            .unkept(
                (NodeId::ROOT, member, child),
                (range, volume.0, range.start),
            )
            .expect("unkept");
        assert_eq!(
            crate::pipeline::graph::envelope::READ_MOST.get(),
            READ_BACK,
            "{case}"
        );

        let holds = &job.writer.files[&NodeId::ROOT].holds;
        assert_eq!(
            holds.held_in(held_volume(member), range).len(),
            4,
            "{case}: one hold a piece"
        );
        let held: Vec<u8> = match case {
            "in RAM" => holds
                .peek(held_volume(member), range)
                .into_iter()
                .flat_map(|taken| match taken.location {
                    weaver_graph::holds::Location::Ram(bytes) => bytes.to_vec(),
                    other => panic!("{case}: held at {other:?}"),
                })
                .collect(),
            _ => std::fs::read(job.spill(member)).expect("spill file")
                [range.start as usize..range.end as usize]
                .to_vec(),
        };
        assert!(held == kept, "{case}: byte-identical");
    }
}

// Unkept bytes of a range not every byte of which the envelope kept are
// not read at all, and nothing is held.
#[test]
fn unkept_bytes_the_envelope_never_kept_are_not_held() {
    let mut job = Job::new(PLENTY);
    let (member, child) = bound_store(&mut job);
    let (_, volume) = job.tree.child_of(NodeId::ROOT, member).expect("bound");
    let kept = payload(2 * READ_BACK as usize);
    job.writer
        .envelopes
        .keep(child, volume.0, 4096, &kept, Provenance::Fresh)
        .expect("kept");
    let range = ByteRange::at(4096, kept.len() as u64 + 1);

    crate::pipeline::graph::envelope::READ_MOST.set(0);
    job.writer
        .unkept(
            (NodeId::ROOT, member, child),
            (range, volume.0, range.start),
        )
        .expect("unkept");
    assert_eq!(crate::pipeline::graph::envelope::READ_MOST.get(), 0);
    let holds = &job.writer.files[&NodeId::ROOT].holds;
    assert!(holds.held_in(held_volume(member), range).is_empty());
}

#[test]
fn an_envelope_on_disk_reads_through_the_root_only_after_its_ownership_is_restored() {
    let mut job = Job::new(PLENTY);
    let (member, child) = bound_store(&mut job);
    let kept = job.writer.envelopes.records(child);
    assert_eq!(kept.len(), 1);
    let file = job.writer.file_state(child, MemberId(0));
    job.writer = NamespaceWriter::new(
        1,
        weaver_server_disk::store::Location::local(job.dir.path().to_path_buf()),
        Arc::clone(&job.accountant),
        CapacityReader::unknown(),
    );
    job.writer
        .restore_file(&job.tree, child, MemberId(0), &file, &Unsourced)
        .unwrap();

    let mut posted = Vec::new();
    assert!(
        !job.writer
            .read_posted(&job.tree, member, ByteRange::new(0, 7), &mut posted),
        "an existing envelope without committed ownership is not adopted"
    );
    job.writer.restore_kept(&kept[0]).unwrap();
    assert!(
        job.writer
            .read_posted(&job.tree, member, ByteRange::new(0, 12), &mut posted)
    );
    assert_eq!(posted, [SIGNATURE, b"hello"].concat());
}

#[test]
fn a_deleted_output_does_not_hide_the_surviving_committed_envelope() {
    let mut job = Job::new(PLENTY);
    let (member, child) = bound_store(&mut job);
    let kept = job.writer.envelopes.records(child);
    let file = job.writer.file_state(child, MemberId(0));
    job.writer = NamespaceWriter::new(
        1,
        weaver_server_disk::store::Location::local(job.dir.path().to_path_buf()),
        Arc::clone(&job.accountant),
        CapacityReader::unknown(),
    );
    std::fs::remove_file(job.dir.path().join("inner.bin")).unwrap();
    job.writer.restore_kept(&kept[0]).unwrap();
    job.writer
        .restore_file(&job.tree, child, MemberId(0), &file, &Unsourced)
        .unwrap();

    let mut posted = Vec::new();
    assert!(
        job.writer
            .read_posted(&job.tree, member, ByteRange::new(0, 7), &mut posted)
    );
    assert_eq!(posted, SIGNATURE);
    let mut missing = Vec::new();
    assert!(
        !job.writer
            .read_posted(&job.tree, member, ByteRange::new(7, 12), &mut missing)
    );
}

// A return can happen while the complete source still awaits handover.
// Its recorded coverage, not its allocated length, describes retained bytes.
#[test]
fn give_back_retains_the_unreplayed_leaf_without_adopting_sparse_holes() {
    for (sparse, restored) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut job = Job::new(PLENTY);
        let member = job.member("pack.bin", Some(12));
        job.send(member, 0, SIGNATURE, Provenance::Fresh);
        let owner = job.tree.child_of(NodeId::ROOT, member).unwrap();
        let source = [SIGNATURE, b"hello"].concat();
        let (offset, bytes) = if sparse {
            (10, &source[10..])
        } else {
            (0, &source[..])
        };
        job.writer
            .write_file(
                &mut job.tree,
                (NodeId::ROOT, member),
                offset,
                &bytes.to_vec().into(),
                LoopSite::LeafWrite,
            )
            .unwrap();
        let original = job.writer.files[&NodeId::ROOT].leaves[&member]
            .location()
            .to_path_buf();
        let record = job
            .tree
            .namespace_mut(NodeId::ROOT)
            .unwrap()
            .get_mut(member)
            .unwrap();
        record
            .coverage
            .write(ByteRange::new(offset, 12), Provenance::Fresh);
        record.closed = !sparse;
        if restored {
            let state = job.writer.file_state(NodeId::ROOT, member);
            job.writer
                .restore_file(&job.tree, NodeId::ROOT, member, &state, &Unsourced)
                .unwrap();
            assert_eq!(
                job.writer.files[&NodeId::ROOT].leaves[&member]
                    .folded(12, weaver_graph::Algorithm::Crc32),
                None
            );
        }

        job.writer
            .given_back(&mut job.tree, (NodeId::ROOT, member), owner)
            .unwrap();

        let record = job
            .tree
            .namespace(NodeId::ROOT)
            .unwrap()
            .get(member)
            .unwrap();
        assert!(record.coverage.covered(ByteRange::new(0, HEADER)));
        assert!(record.coverage.covered(ByteRange::new(10, 12)));
        assert_eq!(record.coverage.covered(ByteRange::new(HEADER, 10)), !sparse);
        assert_eq!(record.closed, !sparse);
        let leaf = &job.writer.files[&NodeId::ROOT].leaves[&member];
        assert_eq!(
            *leaf.location(),
            original,
            "handover keeps the recorded source"
        );
        let mut actual = Vec::new();
        leaf.read(LoopSite::LeafWrite, 0, 12, &mut actual).unwrap();
        assert_eq!(&actual[..HEADER as usize], SIGNATURE);
        assert_eq!(&actual[10..], &source[10..]);
        if !sparse {
            assert_eq!(actual, source);
        }
    }
}

#[test]
fn give_back_does_not_retain_a_truncated_leaf_tail() {
    let mut job = Job::new(PLENTY);
    let member = job.member("pack.bin", Some(12));
    job.send(member, 0, SIGNATURE, Provenance::Fresh);
    let owner = job.tree.child_of(NodeId::ROOT, member).unwrap();
    job.writer
        .write_file(
            &mut job.tree,
            (NodeId::ROOT, member),
            0,
            &[SIGNATURE, b"hello"].concat().into(),
            LoopSite::LeafWrite,
        )
        .unwrap();
    let leaf = job
        .writer
        .files_mut(NodeId::ROOT)
        .leaves
        .get_mut(&member)
        .unwrap();
    leaf.close(LoopSite::LeafWrite, 12, false).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(leaf.location())
        .unwrap()
        .set_len(9)
        .unwrap();
    let record = job
        .tree
        .namespace_mut(NodeId::ROOT)
        .unwrap()
        .get_mut(member)
        .unwrap();
    record
        .coverage
        .write(ByteRange::new(0, 12), Provenance::Fresh);
    record.closed = true;

    job.writer
        .given_back(&mut job.tree, (NodeId::ROOT, member), owner)
        .unwrap();

    let record = job
        .tree
        .namespace(NodeId::ROOT)
        .unwrap()
        .get(member)
        .unwrap();
    assert!(record.coverage.covered(ByteRange::new(0, 9)));
    assert!(!record.coverage.covered(ByteRange::new(9, 12)));
    assert!(!record.closed);
}

#[test]
fn give_back_reports_a_missing_recorded_leaf_without_discarding_the_source_record() {
    let mut job = Job::new(PLENTY);
    let member = job.member("pack.bin", Some(12));
    job.send(member, 0, SIGNATURE, Provenance::Fresh);
    let owner = job.tree.child_of(NodeId::ROOT, member).unwrap();
    job.writer
        .write_file(
            &mut job.tree,
            (NodeId::ROOT, member),
            0,
            &[SIGNATURE, b"hello"].concat().into(),
            LoopSite::LeafWrite,
        )
        .unwrap();
    let leaf = job
        .writer
        .files_mut(NodeId::ROOT)
        .leaves
        .get_mut(&member)
        .unwrap();
    leaf.close(LoopSite::LeafWrite, 12, false).unwrap();
    std::fs::remove_file(leaf.location()).unwrap();

    assert!(
        job.writer
            .given_back(&mut job.tree, (NodeId::ROOT, member), owner)
            .is_err()
    );
    assert!(job.writer.files[&NodeId::ROOT].leaves.contains_key(&member));
}

// A restore brings an envelope back as far as its file reaches, and the
// member's coverage as far as what arrived. Given back after that, the
// envelope is the member's file, and what it lacks is not in hand: the
// coverage gives it up to come again, so replaying the file reads only
// what the file holds.
#[test]
fn a_member_given_back_after_a_restore_holds_only_what_its_envelope_kept() {
    let mut job = Job::new(PLENTY);
    let member = job.member("pack.bin", None);
    job.send(member, 0, SIGNATURE, Provenance::Fresh);
    let (child, volume) = job
        .tree
        .child_of(NodeId::ROOT, member)
        .expect("bound to the store");
    let kept = job.writer.envelopes.records(child);
    assert_eq!(kept.len(), 1);
    job.writer = NamespaceWriter::new(
        1,
        weaver_server_disk::store::Location::local(job.dir.path().to_path_buf()),
        Arc::clone(&job.accountant),
        CapacityReader::unknown(),
    );
    let envelope = job
        .dir
        .path()
        .join(crate::pipeline::graph::envelope::envelope_name(
            child,
            kept[0].envelope,
        ));
    std::fs::OpenOptions::new()
        .write(true)
        .open(&envelope)
        .and_then(|file| file.set_len(3))
        .expect("the crash left three bytes");
    job.writer.restore_kept(&kept[0]).unwrap();

    let mut build = job.build();
    job.writer
        .said(
            &mut job.tree,
            &mut build,
            &Source,
            child,
            Emit::GiveBack(volume),
            &mut job.out,
        )
        .expect("give back");
    let replayed = job.writer.replay_file(
        &mut job.tree,
        &mut build,
        &Source,
        NodeId::ROOT,
        member,
        None,
        &mut job.out,
    );
    assert!(replayed.is_ok(), "{replayed:?}");
    let coverage = &job
        .tree
        .namespace(NodeId::ROOT)
        .and_then(|namespace| namespace.get(member))
        .expect("the member")
        .coverage;
    assert!(coverage.covered(ByteRange::new(0, 3)));
    assert!(!coverage.covered(ByteRange::new(3, 4)), "{coverage:?}");
    let access = job.writer.access(&job.tree, LoopSite::ReadOn);
    let mut posted = Vec::new();
    assert!(access.read_at(NodeId::ROOT, member, ByteRange::new(0, 3), &mut posted));
    assert_eq!(posted, &SIGNATURE[..3]);
    assert!(!access.read_at(NodeId::ROOT, member, ByteRange::new(3, 4), &mut posted));
}

// A retracted member has no file: what comes back is written anew, under
// the name it keeps. The file it had stays where the last checkpoint names
// it until the one that says it is gone commits.
#[test]
fn a_retraction_discards_the_leaf_and_keeps_its_name_for_what_comes_back() {
    let mut job = Job::new(PLENTY);
    let (member, child) = bound_store(&mut job);
    job.send(member, 12, b"RETRACT", Provenance::Fresh);
    assert!(job.out.contains(&Effect::Retracted {
        node: child,
        member: MemberId(0),
        made: false,
    }));
    assert!(job.dir.path().join("inner.bin").exists());
    job.commit();
    assert!(!job.dir.path().join("inner.bin").exists());
    let inner = job.tree.namespace(child).unwrap().get(MemberId(0)).unwrap();
    assert_eq!(inner.output_name, "inner.bin");
    assert_eq!(inner.coverage.bytes_covered(), 0);
}

// The store closed "inner.bin" whole and had "open.bin" part written when it
// gave up. The volume is written out as posted, the closed member stays
// delivered beside it, and the open one's file is gone: the volume stands
// for it, and the member stays only buried.
#[test]
fn a_refusal_keeps_the_member_it_closed_and_replaces_the_open_one_with_the_volume() {
    let mut job = Job::new(PLENTY);
    let (member, child) = bound_store(&mut job);
    let mut build = job.build();
    for emit in [
        Emit::MemberClosed(MemberId(0)),
        Emit::Member {
            member: MemberId(1),
            name: "open.bin".into(),
            length: Some(4),
        },
        Emit::Bytes {
            member: MemberId(1),
            offset: 0,
            bytes: Bytes::from_static(b"ab").into(),
            provenance: Provenance::Fresh,
        },
    ] {
        job.writer
            .said(
                &mut job.tree,
                &mut build,
                &Source,
                child,
                emit,
                &mut job.out,
            )
            .expect("said");
    }
    assert!(job.file("open.bin").starts_with(b"ab"));
    job.writer
        .said(
            &mut job.tree,
            &mut build,
            &Source,
            child,
            Emit::Refuse(Why::Compressed),
            &mut job.out,
        )
        .expect("refuse");
    assert_eq!(job.file("pack.bin"), [SIGNATURE, b"hello"].concat());
    assert_eq!(job.file("inner.bin"), b"hello");
    // The open member's file goes once the checkpoint that says so commits.
    assert!(job.dir.path().join("open.bin").exists());
    job.commit();
    assert!(!job.dir.path().join("open.bin").exists());
    assert!(job.tree.buried(child));
    let kept = job.tree.namespace(child).expect("what it closed stays");
    assert!(kept.get(MemberId(0)).is_some_and(|inner| inner.is_whole()));
    // The open member stays only buried, with no file: the tree's word
    // that the store left it open.
    assert!(job.tree.buried_member(child, MemberId(1)));
    assert!(job.tree.left_open(NodeId::ROOT, member));
    assert_eq!(
        job.writer
            .files(child)
            .map(|(id, _)| id)
            .collect::<Vec<_>>(),
        [MemberId(0)]
    );
    assert!(job.root().get(member).unwrap().is_leaf());
}

// A store that gave up is gone, and its envelopes with it, but their files
// stay until the checkpoint that records it gone has committed. Until then
// the checkpoint the database holds names them, and a crash comes back to
// it with the bytes they hold still on disk.
#[test]
fn a_gone_stores_envelope_file_stays_until_the_checkpoint_saying_so_commits() {
    let mut job = Job::new(PLENTY);
    let (_, child) = bound_store(&mut job);
    let kept = job.writer.envelopes.records(child);
    assert_eq!(kept.len(), 1);
    let envelope = job.dir.path().join(kept[0].file.clone().unwrap_or_else(|| {
        crate::pipeline::graph::envelope::envelope_name(child, kept[0].envelope)
    }));
    assert!(envelope.exists());
    // The checkpoint that names the envelope has committed.
    job.writer.recorded(1);
    job.writer.commit_moves(&mut job.tree, 1).expect("commit");
    let mut build = job.build();
    job.writer
        .said(
            &mut job.tree,
            &mut build,
            &Source,
            child,
            Emit::Refuse(Why::Compressed),
            &mut job.out,
        )
        .expect("refuse");
    assert!(job.tree.buried(child));
    assert!(job.writer.envelopes.records(child).is_empty());
    assert!(
        envelope.exists(),
        "no checkpoint has said the store is gone"
    );
    assert!(job.writer.awaits_commit());
    job.writer.recorded(2);
    job.writer.commit_moves(&mut job.tree, 1).expect("commit");
    assert!(
        envelope.exists(),
        "the committed checkpoint still names the envelope"
    );
    job.writer.commit_moves(&mut job.tree, 2).expect("commit");
    assert!(!envelope.exists());
    assert!(!job.writer.awaits_commit());
}

// A store gives its one volume back and goes. The volume's envelope is the
// member's file again; what else the store kept goes with the store, and its
// file stays until the checkpoint that records it gone has committed, not
// until something else in the job is refused or the job ends.
#[test]
fn a_store_gone_with_a_volume_given_back_leaves_no_other_envelope() {
    let mut job = Job::new(PLENTY);
    let member = job.member("pack.bin", None);
    job.send(member, 0, SIGNATURE, Provenance::Fresh);
    let (child, volume) = job
        .tree
        .child_of(NodeId::ROOT, member)
        .expect("bound to the store");
    job.writer
        .envelopes
        .keep(child, 7, 0, b"other volume", Provenance::Fresh)
        .expect("kept");
    let other = job
        .dir
        .path()
        .join(crate::pipeline::graph::envelope::envelope_name(child, 7));
    assert!(other.exists());
    assert_eq!(job.writer.envelopes.records(child).len(), 2);

    let mut build = job.build();
    job.writer
        .said(
            &mut job.tree,
            &mut build,
            &Source,
            child,
            Emit::GiveBack(volume),
            &mut job.out,
        )
        .expect("give back");
    assert!(job.tree.buried(child));
    assert!(job.writer.envelopes.records(child).is_empty());
    assert!(other.exists(), "no checkpoint has said the store is gone");
    job.commit();
    assert!(!other.exists());
    assert_eq!(job.file("pack.bin"), SIGNATURE);
}

// A root member recognised as the name a store's member was written under
// takes it, since it sits higher; the store's file moves aside on disk and
// keeps its bytes.
#[test]
fn a_shallower_member_that_claims_a_written_name_moves_the_deeper_file_aside() {
    let mut job = Job::new(PLENTY);
    let (_, child) = bound_store(&mut job);
    assert_eq!(job.file("inner.bin"), b"hello");
    let member = job.member("3f9a.bin", Some(4));
    job.send(member, 0, b"data", Provenance::Fresh);
    let mut build = job.build();
    let renamed = job
        .writer
        .rename(&mut job.tree, &mut build, NodeId::ROOT, member, "INNER.bin")
        .expect("rename");
    assert_eq!(renamed, "INNER.bin");
    let inner = job.tree.namespace(child).unwrap().get(MemberId(0)).unwrap();
    assert_eq!(inner.output_name, "inner (1).bin");
    job.commit();
    assert_eq!(job.file("INNER.bin"), b"data");
    assert_eq!(job.file("inner (1).bin"), b"hello");
    assert!(!job.dir.path().join("3f9a.bin").exists());
}

// The store says each of `emits` of its namespace, in order.
fn store_says(job: &mut Job, child: NodeId, emits: Vec<Emit>) {
    let mut build = job.build();
    for emit in emits {
        job.writer
            .said(
                &mut job.tree,
                &mut build,
                &Source,
                child,
                emit,
                &mut job.out,
            )
            .expect("said");
    }
}

// A whole member of the store: announced, written and closed.
fn store_file(member: u32, name: &str, bytes: &'static [u8]) -> Vec<Emit> {
    vec![
        Emit::Member {
            member: MemberId(member),
            name: name.into(),
            length: Some(bytes.len() as u64),
        },
        Emit::Bytes {
            member: MemberId(member),
            offset: 0,
            bytes: Bytes::from_static(bytes).into(),
            provenance: Provenance::Fresh,
        },
        Emit::MemberClosed(MemberId(member)),
    ]
}

// Two stores side by side: the first ranks higher, so its names win.
fn two_stores(job: &mut Job) -> (NodeId, NodeId) {
    let (_, higher) = bound_store(job);
    let (_, lower) = bound_store_at(job, "pack2.bin");
    (higher, lower)
}

fn directory(member: u32, name: &str) -> Vec<Emit> {
    vec![
        Emit::Member {
            member: MemberId(member),
            name: name.into(),
            length: Some(0),
        },
        Emit::MemberClosed(MemberId(member)),
    ]
}

// The lower store wrote its file "folder"; the higher one then names the
// directory "folder/" and a file in it. The file moves aside, and the
// directory and what goes in it wait for that move instead of being made
// over the file.
#[test]
fn a_directory_named_over_a_written_file_waits_for_the_file_to_move() {
    let mut job = Job::new(PLENTY);
    let (higher, lower) = two_stores(&mut job);
    store_says(&mut job, lower, store_file(1, "folder", b"data"));
    assert_eq!(job.file("folder"), b"data");
    let mut emits = directory(1, "folder/");
    emits.extend(store_file(2, "folder/b.bin", b"hi"));
    store_says(&mut job, higher, emits);
    job.commit();
    let file = job.tree.namespace(lower).unwrap().get(MemberId(1)).unwrap();
    assert_eq!(file.output_name, "folder (1)");
    assert_eq!(job.file("folder (1)"), b"data");
    assert!(job.dir.path().join("folder").is_dir());
    assert_eq!(job.file("folder/b.bin"), b"hi");
}

// Two archives hold one directory, and the lower one wrote it and a file
// in it first. The directory is shared: neither moves, so the file stays
// where its name says.
#[test]
fn a_directory_two_archives_hold_is_shared_and_never_moves() {
    let mut job = Job::new(PLENTY);
    let (higher, lower) = two_stores(&mut job);
    let mut emits = directory(1, "folder/");
    emits.extend(store_file(2, "folder/b.bin", b"data"));
    store_says(&mut job, lower, emits);
    store_says(&mut job, higher, directory(1, "folder/"));
    job.commit();
    for node in [higher, lower] {
        let namespace = job.tree.namespace(node).unwrap();
        assert_eq!(namespace.get(MemberId(1)).unwrap().output_name, "folder/");
    }
    assert_eq!(job.file("folder/b.bin"), b"data");
    assert!(!job.dir.path().join("folder (1)").exists());
}

// One archive holds a file "folder", another "folder/b.bin" and no entry
// for the directory. Both cannot be on disk; the file moves aside, and
// both are written.
#[test]
fn a_file_and_a_path_through_its_name_are_both_written() {
    let mut job = Job::new(PLENTY);
    let (higher, lower) = two_stores(&mut job);
    store_says(&mut job, higher, store_file(1, "folder", b"data"));
    store_says(&mut job, lower, store_file(1, "folder/b.bin", b"hi"));
    job.commit();
    let file = job
        .tree
        .namespace(higher)
        .unwrap()
        .get(MemberId(1))
        .unwrap();
    assert_eq!(file.output_name, "folder (1)");
    assert_eq!(job.file("folder (1)"), b"data");
    assert_eq!(job.file("folder/b.bin"), b"hi");
}

// A repaired header takes back a directory the store had announced. The
// directory goes once the checkpoint that stops naming it commits, unless
// another archive still holds it or something is still in it.
#[test]
fn a_retracted_directory_goes_unless_something_still_holds_it() {
    let mut job = Job::new(PLENTY);
    let (higher, lower) = two_stores(&mut job);
    let mut emits = directory(1, "alone/");
    emits.extend(directory(2, "shared/"));
    emits.extend(directory(3, "full/"));
    emits.extend(store_file(4, "full/kept.bin", b"kept"));
    store_says(&mut job, lower, emits);
    store_says(&mut job, higher, directory(1, "shared/"));
    job.commit();
    store_says(
        &mut job,
        lower,
        [1, 2, 3]
            .map(|member| Emit::Retract(MemberId(member)))
            .to_vec(),
    );
    job.commit();
    assert!(!job.dir.path().join("alone").exists());
    assert!(job.dir.path().join("shared").is_dir());
    assert_eq!(job.file("full/kept.bin"), b"kept");
}

// Commit until no move waits, returning the first commit error instead of
// panicking, so the test can say what the job would see.
fn commit_or_error(job: &mut Job) -> Result<(), WriteError> {
    while job.writer.moves_waiting() {
        let stamp = job.writer.committed + 1;
        job.writer.recorded(stamp);
        job.writer.commit_moves(&mut job.tree, stamp)?;
    }
    Ok(())
}

// A file "folder" in the higher archive moved aside for the lower archive's
// "folder/b.bin" (no directory entry). The lower archive then gives up while
// b.bin is still open: its name is released, so the file takes "folder"
// back. b.bin goes at the commit, but the implicit directory "folder" it
// made stays, so the take-back rename meets an empty directory.
#[test]
fn a_file_takes_back_a_name_an_implicit_directory_held() {
    let mut job = Job::new(PLENTY);
    let (higher, lower) = two_stores(&mut job);
    store_says(&mut job, higher, store_file(1, "folder", b"data"));
    store_says(
        &mut job,
        lower,
        vec![
            Emit::Member {
                member: MemberId(1),
                name: "folder/b.bin".into(),
                length: Some(4),
            },
            Emit::Bytes {
                member: MemberId(1),
                offset: 0,
                bytes: Bytes::from_static(b"hi").into(),
                provenance: Provenance::Fresh,
            },
        ],
    );
    commit_or_error(&mut job).expect("first commit");
    assert_eq!(job.file("folder (1)"), b"data");
    assert!(job.dir.path().join("folder/b.bin").exists());
    store_says(&mut job, lower, vec![Emit::Refuse(Why::Compressed)]);
    let committed = commit_or_error(&mut job);
    let file = job
        .tree
        .namespace(higher)
        .unwrap()
        .get(MemberId(1))
        .unwrap()
        .output_name
        .clone();
    assert!(
        committed.is_ok(),
        "take-back commit failed: {committed:?}; ledger name {file:?}; folder is_dir={}",
        job.dir.path().join("folder").is_dir()
    );
    assert_eq!(job.file(&file), b"data");
}

#[test]
fn a_recovery_object_in_the_tree_is_fed_and_its_renames_move_the_file() {
    let mut job = Job::new(PLENTY);
    let set = job.member("set.par2", None);
    job.send(set, 0, PAR2_SIGNATURE, Provenance::Fresh);
    assert!(job.tree.child_of(NodeId::ROOT, set).is_some());
    assert!(
        job.par.lock().unwrap().fed.is_empty(),
        "its own bytes are not evidence"
    );

    assert_eq!(job.file("set.par2"), PAR2_SIGNATURE);

    let member = job.member("3f9a.bin", Some(8));
    job.send(member, 0, b"data", Provenance::Fresh);
    assert_eq!(
        job.par.lock().unwrap().fed,
        vec![Segment {
            range: ByteRange::new(0, 4),
            crc32: SOURCE_CRC,
            verified: true,
        }]
    );

    // The member's front changed, so the object matched again and
    // recognised the member by what has arrived of it.
    assert_eq!(job.root().get(member).unwrap().output_name, "show.mkv");
    job.send(member, 4, b"more", Provenance::Fresh);
    job.commit();
    assert!(!job.dir.path().join("3f9a.bin").exists());
    assert_eq!(job.file("show.mkv"), b"datamore");
}

#[test]
fn segments_that_arrived_before_the_set_are_fed_when_it_covers_the_member() {
    let mut job = Job::new(PLENTY);
    let member = job.member("video.mkv", Some(12));
    job.send(member, 0, b"fresh", Provenance::Fresh);
    job.send(member, 5, b"bad", Provenance::Damaged);
    job.send(member, 8, b"good", Provenance::Repaired);
    assert!(job.par.lock().unwrap().fed.is_empty());

    let set = job.member("set.par2", None);
    job.send(set, 0, PAR2_SIGNATURE, Provenance::Fresh);
    assert_eq!(
        job.par.lock().unwrap().fed,
        vec![
            Segment {
                range: ByteRange::new(0, 5),
                crc32: SOURCE_CRC,
                verified: true,
            },
            Segment {
                range: ByteRange::new(5, 8),
                crc32: SOURCE_CRC,
                verified: false,
            },
        ],
        "a repaired run is not the source's bytes, so it gives nothing"
    );
}

#[test]
fn dropping_the_writer_gives_its_holds_back() {
    let mut job = Job::new(PLENTY);
    let member = job.member("notes.bin", None);
    job.send(member, 0, b"Ra", Provenance::Fresh);
    assert_eq!(job.accountant.usage().resident, 2);
    let Job {
        writer, accountant, ..
    } = job;
    drop(writer);
    assert_eq!(accountant.usage().resident, 0);
    assert_eq!(accountant.usage().namespaces, 0);
}

// Below the root an object's bytes reach the object under it as its emits,
// never through the root's path, and what that object cannot place yet is
// held for its volume in the namespace above it all the same.
#[test]
fn bytes_held_below_the_root_reach_their_member_once_its_store_knows_its_map() {
    let mut job = Job::new(PLENTY);
    job.inner = map_at().end;
    // Named as the 7z it is, so it opens below the root as it streams.
    job.inner_name = "inner.7z";
    let member = job.member("pack.bin", Some(HEADER + map_at().end));
    let mut front = SIGNATURE.to_vec();
    front.extend_from_slice(&seven_z());
    front.extend_from_slice(b"hello");
    job.send(member, 0, &front, Provenance::Fresh);
    let (store, _) = job.tree.child_of(NodeId::ROOT, member).expect("a store");
    let (late, _) = job.tree.child_of(store, MemberId(0)).expect("a 7z inside");
    assert_eq!(job.writer.held_bytes(store), body().len());

    job.send(member, HEADER + map_at().start, MAP, Provenance::Fresh);
    assert_eq!(job.writer.held_bytes(store), 0);
    assert_eq!(job.accountant.usage().resident, 0);
    let access = job.writer.access(&job.tree, LoopSite::ReadOn);
    let mut inner = Vec::new();
    assert!(access.read_at(
        late,
        MemberId(0),
        body().shift(-(body().start as i64)),
        &mut inner
    ));
    assert_eq!(inner, b"hello");
}

// A held volume's answer goes when its holds do, and every answer of a
// namespace goes with the namespace: the body held below the root is
// asked once, and its answer is kept by volume and by object; once its
// store's map places it, nothing is kept. Held again and its store
// refuted, its namespace goes, and its answers with it.
#[test]
fn the_answers_kept_for_held_volumes_go_with_their_holds_and_their_namespace() {
    let held = |job: &mut Job| {
        job.inner = map_at().end;
        job.inner_name = "inner.7z";
        let member = job.member("pack.bin", Some(HEADER + map_at().end));
        let mut front = SIGNATURE.to_vec();
        front.extend_from_slice(&seven_z());
        front.extend_from_slice(b"hello");
        job.send(member, 0, &front, Provenance::Fresh);
        let (store, _) = job.tree.child_of(NodeId::ROOT, member).expect("a store");
        assert_eq!(job.writer.held_bytes(store), body().len());
        (member, store)
    };
    let mut job = Job::new(PLENTY);
    let (member, store) = held(&mut job);
    assert_eq!(job.writer.asked_sizes(), (1, 1));
    job.send(member, HEADER + map_at().start, MAP, Provenance::Fresh);
    assert_eq!(job.writer.held_bytes(store), 0);
    assert_eq!(job.writer.asked_sizes(), (0, 0), "emptied");

    let mut job = Job::new(PLENTY);
    let (member, store) = held(&mut job);
    store_says(&mut job, store, vec![Emit::Refuted]);
    assert!(job.tree.namespace(store).is_none());
    assert!(!job.writer.files.contains_key(&store), "the namespace goes");
    // Its member founds a store again, which holds the body again: only that
    // store's answer is kept.
    let (again, _) = job
        .tree
        .child_of(NodeId::ROOT, member)
        .expect("a store again");
    assert_ne!(again, store);
    assert_eq!(job.writer.held_bytes(again), body().len());
    assert_eq!(job.writer.asked_sizes(), (1, 1), "pruned");
}

// A source with no checksums for what it delivers, as for every namespace
// below the root.
struct Unsourced;

impl Segments for Unsourced {
    fn segments_for(&self, _: NodeId, _: VolumeIndex, _: ByteRange, _: &mut Vec<Segment>) {}
}

#[test]
fn bytes_the_source_has_no_checksums_for_are_checked_as_they_are_in_hand() {
    let mut job = Job::new(PLENTY).with_set(None);
    let member = job.member("video.mkv", Some(8));
    for (offset, bytes, provenance) in [
        (0, &b"fresh"[..], Provenance::Fresh),
        (5, &b"bad"[..], Provenance::Damaged),
    ] {
        let arrival = Arrival {
            node: NodeId::ROOT,
            member,
            offset,
            bytes: Bytes::copy_from_slice(bytes).into(),
            provenance,
        };
        let mut build = job.build();
        job.writer
            .deliver(&mut job.tree, &mut build, &Unsourced, arrival, &mut job.out)
            .expect("deliver");
    }
    assert_eq!(
        job.par.lock().unwrap().fed,
        vec![
            Segment {
                range: ByteRange::new(0, 5),
                crc32: crc32(b"fresh"),
                verified: true,
            },
            Segment {
                range: ByteRange::new(5, 8),
                crc32: crc32(b"bad"),
                verified: false,
            },
        ]
    );
}

// A binding is said once, by the object's node and kind, over the member's
// name, at the member's depth.
#[test]
fn a_store_bound_over_a_member_logs_object_bound() {
    let (lines, _guard) = Lines::capture();
    let mut job = Job::new(PLENTY);
    let (_, child) = bound_store(&mut job);
    assert_eq!(
        lines.of("object bound"),
        [format!(
            "object bound job_id=1 node={} kind=rar_store over=pack.bin depth=0",
            child.0
        )]
    );
}

// A member given back is said once, with the object that gave it back and
// why. Holds past a budget give nothing back: the spill is said once per
// budget, with how far that budget stands.
#[test]
fn a_member_given_back_logs_object_refused() {
    let (lines, _guard) = Lines::capture();
    let mut job = Job::new(PLENTY);
    let (_, child) = bound_store(&mut job);
    let mut build = job.build();
    job.writer
        .said(
            &mut job.tree,
            &mut build,
            &Source,
            child,
            Emit::Refuse(Why::Compressed),
            &mut job.out,
        )
        .expect("refuse");
    assert_eq!(
        lines.of("object refused"),
        ["object refused job_id=1 node=0 kind=rar_store member=pack.bin why=compressed"]
    );

    let (lines, _guard) = Lines::capture();
    let mut job = Job::new(HoldBudgets {
        resident_limit: 4,
        scratch_total: 0,
        scratch_ceiling: 0,
        disk_reserve: 0,
    });
    let member = job.member("notes.bin", None);
    job.send(member, 0, b"Ra", Provenance::Fresh);
    job.send(member, 10, b"tail..", Provenance::Fresh);
    job.send(member, 2, b"r! mid.", Provenance::Fresh);
    job.send(member, 20, b"later", Provenance::Fresh);
    assert!(lines.of("object refused").is_empty());
    assert_eq!(
        lines.of("holds spilled"),
        ["holds spilled job_id=1 node=0 member=0 budget=scratch_ceiling held=0 limit=0"]
    );
}

#[test]
fn a_listing_over_the_entry_limit_fails_the_job() {
    use crate::pipeline::extraction::ExtractionRejectionReason;
    let mut job = Job::new(PLENTY);
    let (_, child) = bound_store(&mut job);
    let mut build = job.build();
    let refused = job.writer.said(
        &mut job.tree,
        &mut build,
        &Source,
        child,
        Emit::Refuse(Why::TooMany {
            entries: 6,
            limit: 5,
        }),
        &mut job.out,
    );
    assert!(refused.is_err());
    let refusal = job.writer.refusal().expect("refused");
    assert_eq!(refusal.reason(), ExtractionRejectionReason::Entries);
}

// Every reason an object can give a member back for reaches the job's
// events, with the member and the archive that gave it back; the same
// reason again says nothing new. A volume refused as scattered is not
// given back: it moves to the namespace above (`Why::gives_back`), and
// says nothing. One of too many entries fails the job instead, as the
// job's entry limit does (`a_listing_over_the_entry_limit_fails_the_job`).
#[test]
fn every_reason_a_member_is_given_back_for_is_noted_once() {
    let given_back = crate::pipeline::graph::checkpoint::REASONS
        .into_iter()
        .filter(|why| !matches!(why, Why::TooMany { .. }));
    for why in given_back {
        let mut job = Job::new(PLENTY);
        let (_, child) = bound_store(&mut job);
        for _ in 0..2 {
            let mut build = job.build();
            job.writer
                .said(
                    &mut job.tree,
                    &mut build,
                    &Source,
                    child,
                    Emit::Refuse(why),
                    &mut job.out,
                )
                .expect("refuse");
        }
        let noted: &[super::GivenBack] = &[super::GivenBack {
            member: "pack.bin".to_string(),
            container: "rar_store".to_string(),
            why,
        }];
        assert_eq!(
            job.writer.take_given_back(),
            if why.gives_back() { noted } else { &[] },
            "{why:?}"
        );
        assert!(job.writer.take_given_back().is_empty(), "{why:?}");
    }
}

// A set binding a member by what its bytes told it is said once, as the
// name the set describes it by.
#[test]
fn a_set_binding_a_member_by_content_logs_recovery_bound() {
    let (lines, _guard) = Lines::capture();
    let mut job = Job::new(PLENTY);
    let set = job.member("set.par2", None);
    job.send(set, 0, PAR2_SIGNATURE, Provenance::Fresh);
    let (node, _) = job.tree.child_of(NodeId::ROOT, set).expect("the set");
    let member = job.member("3f9a.bin", Some(8));
    job.send(member, 0, b"data", Provenance::Fresh);
    job.send(member, 4, b"more", Provenance::Fresh);
    assert_eq!(
        lines.of("recovery bound"),
        [format!(
            "recovery bound job_id=1 node={} kind=par2 set=set.par2 member=3f9a.bin \
             as=show.mkv by=content",
            node.0
        )]
    );
}

// The deadline counts the time a decoder executes, never the wall clock: a
// job that sat queued past it extracts its first bytes, and a stored
// member whose bytes come straight from the posts writes on however long
// they take to come. Once a decoder has executed past it, the next write
// of what objects produced is refused, worded as the deadline.
#[tokio::test(start_paused = true)]
async fn the_deadline_counts_only_the_time_a_decoder_executes() {
    use crate::pipeline::extraction::{ExtractionLimits, ExtractionRejectionReason};
    use crate::post_processing::model::PostProcessingSettings;

    const DEADLINE: u64 = 60;
    let limits = ExtractionLimits {
        max_job_bytes: u64::MAX,
        max_member_bytes: u64::MAX,
        max_entries: u64::MAX,
        max_ratio: u64::MAX,
        ratio_floor_bytes: u64::MAX,
        max_seconds: DEADLINE,
        min_free_bytes: 0,
        max_memory_bytes: u64::MAX,
    };
    let policy = PostProcessingSettings {
        unacceptable_extensions: Vec::new(),
        ..PostProcessingSettings::default()
    };
    let mut job = Job::new(PLENTY);
    job.inner = 10;
    job.writer = job.writer.capped(Caps::new(
        Arc::new(limits),
        crate::pipeline::graph::limits::known_policy(policy),
        Vec::new(),
    ));
    let past = std::time::Duration::from_secs(DEADLINE + 1);

    tokio::time::advance(past).await;
    let plain = job.member("notes.bin", Some(5));
    job.send(plain, 0, b"plain", Provenance::Fresh);
    assert_eq!(job.file("notes.bin"), b"plain");

    let store = job.member("show.rar", None);
    let mut front = SIGNATURE.to_vec();
    front.extend_from_slice(b"hello");
    job.send(store, 0, &front, Provenance::Fresh);
    assert!(job.tree.child_of(NodeId::ROOT, store).is_some());
    assert!(job.writer.refusal().is_none());
    assert_eq!(job.file("inner.bin")[..5], *b"hello");

    // The stored member's bytes keep coming, past the deadline twice over.
    tokio::time::advance(past).await;
    let arrival = |offset: u64, bytes: &'static [u8]| Arrival {
        node: NodeId::ROOT,
        member: store,
        offset,
        bytes: Bytes::from_static(bytes).into(),
        provenance: Provenance::Fresh,
    };
    let mut build = job.build();
    let written = job.writer.deliver(
        &mut job.tree,
        &mut build,
        &Source,
        arrival(front.len() as u64, b"wor"),
        &mut job.out,
    );
    assert!(written.is_ok());
    assert!(job.writer.refusal().is_none());

    // A decoder that waits is not decoding; one that executes past the
    // deadline is.
    let decoding = job.writer.decode_clock().decoding();
    {
        let _waiting = decoding.wait();
        tokio::time::advance(past).await;
    }
    // A run that decodes on and writes nothing is held to it too.
    let (inner, _) = job.tree.child_of(NodeId::ROOT, store).expect("the archive");
    let decodes_on = |job: &mut Job| {
        let mut build = job.build();
        job.writer.said(
            &mut job.tree,
            &mut build,
            &Source,
            inner,
            Emit::Passed { bytes: 1 },
            &mut job.out,
        )
    };
    assert!(decodes_on(&mut job).is_ok());
    tokio::time::advance(past).await;
    drop(decoding);
    assert!(decodes_on(&mut job).is_err());
    let mut build = job.build();
    let refused = job.writer.deliver(
        &mut job.tree,
        &mut build,
        &Source,
        arrival(front.len() as u64 + 3, b"ld"),
        &mut job.out,
    );
    assert!(refused.is_err());
    let refusal = job.writer.refusal().expect("refused");
    assert_eq!(refusal.reason(), ExtractionRejectionReason::Deadline);
    assert_eq!(
        refusal.job_failure_reason(),
        format!(
            "WEAVER_EXTRACTION_REJECTED[deadline]: extraction exceeded the {DEADLINE} second deadline"
        )
    );
}

// What a run decodes of no member counts toward the job's output with what
// is written, and a run that starts over counts it once.
#[tokio::test]
async fn bytes_decoded_of_no_member_count_toward_the_output_limit_once() {
    use crate::pipeline::extraction::{ExtractionLimits, ExtractionRejectionReason};
    use crate::post_processing::model::PostProcessingSettings;

    let mut limits = ExtractionLimits::unbounded();
    limits.max_ratio = 1;
    limits.ratio_floor_bytes = 100;
    let policy = PostProcessingSettings {
        unacceptable_extensions: Vec::new(),
        ..PostProcessingSettings::default()
    };
    let mut job = Job::new(PLENTY);
    job.writer = job.writer.capped(Caps::new(
        Arc::new(limits),
        crate::pipeline::graph::limits::known_policy(policy),
        Vec::new(),
    ));
    let store = job.member("show.rar", None);
    job.send(store, 0, SIGNATURE, Provenance::Fresh);
    let (run, _) = job.tree.child_of(NodeId::ROOT, store).expect("the archive");
    let passed = |job: &mut Job, bytes: u64| {
        let mut build = job.build();
        job.writer.said(
            &mut job.tree,
            &mut build,
            &Source,
            run,
            Emit::Passed { bytes },
            &mut job.out,
        )
    };
    job.writer.run_starts(run);
    assert!(passed(&mut job, 60).is_ok());
    job.writer.run_starts(run);
    assert!(passed(&mut job, 60).is_ok());
    assert!(passed(&mut job, 40).is_ok());
    assert!(passed(&mut job, 1).is_err());
    let refusal = job.writer.refusal().expect("refused");
    assert_eq!(refusal.reason(), ExtractionRejectionReason::Ratio);
}

// Time the job spends paused is not extraction: a decoder that executes
// past the deadline while the job is paused leaves it writing on once it
// resumes.
#[tokio::test(start_paused = true)]
async fn the_deadline_does_not_run_while_the_job_is_paused() {
    use crate::pipeline::extraction::ExtractionLimits;
    use crate::post_processing::model::PostProcessingSettings;

    const DEADLINE: u64 = 60;
    let limits = ExtractionLimits {
        max_job_bytes: u64::MAX,
        max_member_bytes: u64::MAX,
        max_entries: u64::MAX,
        max_ratio: u64::MAX,
        ratio_floor_bytes: u64::MAX,
        max_seconds: DEADLINE,
        min_free_bytes: 0,
        max_memory_bytes: u64::MAX,
    };
    let policy = PostProcessingSettings {
        unacceptable_extensions: Vec::new(),
        ..PostProcessingSettings::default()
    };
    let mut job = Job::new(PLENTY);
    job.inner = 10;
    job.writer = job.writer.capped(Caps::new(
        Arc::new(limits),
        crate::pipeline::graph::limits::known_policy(policy),
        Vec::new(),
    ));

    let store = job.member("show.rar", None);
    let mut front = SIGNATURE.to_vec();
    front.extend_from_slice(b"hello");
    job.send(store, 0, &front, Provenance::Fresh);
    assert!(job.writer.refusal().is_none());

    let decoding = job.writer.decode_clock().decoding();
    job.writer.hold_clock(true);
    tokio::time::advance(std::time::Duration::from_secs(DEADLINE + 1)).await;
    job.writer.hold_clock(false);
    drop(decoding);
    let arrival = Arrival {
        node: NodeId::ROOT,
        member: store,
        offset: front.len() as u64,
        bytes: Bytes::from_static(b"world").into(),
        provenance: Provenance::Fresh,
    };
    let mut build = job.build();
    let written = job
        .writer
        .deliver(&mut job.tree, &mut build, &Source, arrival, &mut job.out);
    assert!(written.is_ok());
    assert!(job.writer.refusal().is_none());
}

// Limits nothing here comes near, but for the disk reserve.
fn reserve_limits(min_free_bytes: u64) -> crate::pipeline::extraction::ExtractionLimits {
    crate::pipeline::extraction::ExtractionLimits {
        max_job_bytes: u64::MAX,
        max_member_bytes: u64::MAX,
        max_entries: u64::MAX,
        max_ratio: u64::MAX,
        ratio_floor_bytes: u64::MAX,
        max_seconds: u64::MAX,
        min_free_bytes,
        max_memory_bytes: u64::MAX,
    }
}

// A read of the policy that fails is no breach: the names placed while it
// fails wait, and are judged when a read succeeds, refused or not.
#[test]
fn names_placed_while_the_policy_is_unreadable_are_judged_once_it_reads() {
    use crate::pipeline::extraction::ExtractionRejectionReason;
    use crate::post_processing::model::PostProcessingSettings;
    use std::sync::atomic::{AtomicBool, Ordering};

    let readable = Arc::new(AtomicBool::new(false));
    let read: crate::pipeline::graph::limits::PolicyRead = {
        let readable = Arc::clone(&readable);
        Arc::new(move || {
            if readable.load(Ordering::SeqCst) {
                Ok(Arc::new(PostProcessingSettings {
                    unacceptable_extensions: vec!["exe".into()],
                    unwanted_extension_action:
                        crate::post_processing::model::UnwantedExtensionAction::FailJob,
                    ..PostProcessingSettings::default()
                }))
            } else {
                Err(crate::StateError::Database(StoreFault::Injected {
                    cause: SqlCause::Busy,
                    words: "database is locked",
                }))
            }
        })
    };
    let mut job = Job::new(PLENTY);
    job.writer = job
        .writer
        .capped(Caps::new(Arc::new(reserve_limits(0)), read, Vec::new()));
    let allowed = job.member("notes.bin", Some(5));
    job.member("beacon.exe", Some(5));
    assert!(job.writer.refusal().is_none());
    job.send(allowed, 0, b"notes", Provenance::Fresh);
    assert_eq!(job.file("notes.bin"), b"notes");

    let unread = job.writer.learn_policy();
    assert_eq!(
        unread.map_err(|error| error.to_string()),
        Err(
            "The Unacceptable extensions setting could not be read: database error: database is locked"
                .into()
        )
    );
    assert!(job.writer.refusal().is_none());

    readable.store(true, Ordering::SeqCst);
    assert!(job.writer.learn_policy().is_ok());
    let refusal = job.writer.refusal().expect("the waiting name is refused");
    assert_eq!(refusal.reason(), ExtractionRejectionReason::ContentPolicy);
    assert_eq!(
        refusal.job_failure_reason(),
        "unwanted extension '.exe' in 'beacon.exe'"
    );
}

// The tree opens nothing while the job's policy cannot be read: a member
// whose bytes say it is a store waits, undecided, its bytes in its own file,
// and is asked again once a read succeeds. Then a name the policy lists is
// never opened, and one it does not list opens as its bytes say.
#[test]
fn nothing_opens_until_the_policy_reads_and_then_only_what_it_does_not_list() {
    use crate::post_processing::model::{PostProcessingSettings, UnwantedExtensionAction};
    use std::sync::atomic::{AtomicBool, Ordering};

    for listed in [true, false] {
        let readable = Arc::new(AtomicBool::new(false));
        let read: crate::pipeline::graph::limits::PolicyRead = {
            let readable = Arc::clone(&readable);
            Arc::new(move || {
                if readable.load(Ordering::SeqCst) {
                    Ok(Arc::new(PostProcessingSettings {
                        unacceptable_extensions: if listed {
                            vec!["exe".into()]
                        } else {
                            Vec::new()
                        },
                        unwanted_extension_action: UnwantedExtensionAction::DeleteFiles,
                        ..PostProcessingSettings::default()
                    }))
                } else {
                    Err(crate::StateError::Database(StoreFault::Injected {
                        cause: SqlCause::Busy,
                        words: "database is locked",
                    }))
                }
            })
        };
        let mut job = Job::new(PLENTY);
        job.writer = job
            .writer
            .capped(Caps::new(Arc::new(reserve_limits(0)), read, Vec::new()));
        job.tree.never_open(job.writer.never_opens());

        let mut bytes = SIGNATURE.to_vec();
        bytes.extend_from_slice(b"hello");
        let setup = job.member("setup.exe", Some(bytes.len() as u64));
        job.send(setup, 0, &bytes, Provenance::Fresh);
        job.close(setup);
        assert!(
            job.tree.child_of(NodeId::ROOT, setup).is_none(),
            "listed: {listed}"
        );
        assert!(
            job.tree.is_undecided(NodeId::ROOT, setup),
            "listed: {listed}"
        );
        assert_eq!(job.file("setup.exe"), bytes, "listed: {listed}");

        // Still unread: asking again opens nothing.
        assert!(job.writer.learn_policy().is_err());
        let mut build = job.build();
        job.writer
            .rule_known(&mut job.tree, &mut build, &Source, &mut job.out)
            .expect("nothing to ask");
        assert!(
            job.tree.child_of(NodeId::ROOT, setup).is_none(),
            "listed: {listed}"
        );

        readable.store(true, Ordering::SeqCst);
        assert!(job.writer.learn_policy().is_ok());
        let mut build = job.build();
        job.writer
            .rule_known(&mut job.tree, &mut build, &Source, &mut job.out)
            .expect("asked again");
        assert!(job.writer.refusal().is_none(), "listed: {listed}");
        if listed {
            assert!(job.tree.child_of(NodeId::ROOT, setup).is_none());
            assert!(!job.tree.is_undecided(NodeId::ROOT, setup));
            assert_eq!(job.file("setup.exe"), bytes);
        } else {
            assert!(job.tree.child_of(NodeId::ROOT, setup).is_some());
            assert_eq!(job.file("inner.bin")[..5], *b"hello");
        }
    }
}

const MIB: u64 = 1024 * 1024;

// A disk with what `free` holds free, of `size` bytes, each read a fresh
// reading, or the last good one held across a failed probe while `stale`
// is set.
fn disk(
    free: &Arc<std::sync::atomic::AtomicU64>,
    size: u64,
    stale: &Arc<std::sync::atomic::AtomicBool>,
) -> CapacityReader {
    use weaver_server_disk::operations::disk::{Capacity, CapacityReading};

    let (free, stale) = (Arc::clone(free), Arc::clone(stale));
    CapacityReader::from_fn(move || {
        Capacity::Known(CapacityReading {
            available_bytes: free.load(std::sync::atomic::Ordering::SeqCst),
            total_bytes: size,
            sampled_at: std::time::Instant::now(),
            stale: stale.load(std::sync::atomic::Ordering::SeqCst),
        })
    })
}

// A job that delivers into its own folder on the disk `reader` reads,
// held to a reserve of `reserve`, whose pretend store holds a member of
// `inner` bytes.
fn on_disk(reader: &CapacityReader, reserve: u64, inner: u64) -> Job {
    let mut job = Job::new(PLENTY);
    job.inner = inner;
    let dir = job.dir.path().to_path_buf();
    job.writer = job
        .writer
        .capped(Caps::new(
            Arc::new(reserve_limits(reserve)),
            crate::pipeline::graph::limits::known_policy(Default::default()),
            Vec::new(),
        ))
        .delivering_to(
            weaver_server_disk::store::Location::local(dir),
            reader.clone(),
        );
    job
}

// The first bytes of a pretend store called `name`, the first `HELLO` of
// its member's with them, delivered: as many as tell the member is a file.
const HELLO: u64 = 4096;

fn hello(job: &mut Job, name: &str) {
    let store = job.member(name, None);
    let mut front = SIGNATURE.to_vec();
    front.resize(SIGNATURE.len() + HELLO as usize, b'h');
    job.send(store, 0, &front, Provenance::Fresh);
}

// A write that would leave less than the reserve free lands all the same,
// and the job is not refused: it waits for room, and goes on once a reading
// shows room for all it still owes the disk, and not before.
#[test]
fn a_write_past_the_disk_reserve_lands_and_the_job_waits_for_room() {
    let free = Arc::new(std::sync::atomic::AtomicU64::new(1536 * MIB));
    let stale = Arc::default();
    let reader = disk(&free, 100 * 1024 * MIB, &stale);
    let mut job = on_disk(&reader, 2048 * MIB, 2 * HELLO);

    hello(&mut job, "show.rar");
    assert!(
        job.writer.refusal().is_none(),
        "the reserve refuses nothing"
    );
    assert_eq!(
        job.file("inner.bin")[..HELLO as usize],
        [b'h'; HELLO as usize],
        "the write landed"
    );
    assert!(job.writer.disk_held(), "the job waits for room");
    assert_eq!(reader.ledger().promised(), 0, "a waiting job holds no room");

    // The rest of the member is still to come: the disk must have room for
    // it above the reserve.
    free.store(2048 * MIB + HELLO - 1, std::sync::atomic::Ordering::SeqCst);
    assert!(!job.writer.wake_disk(), "a byte short of room for the rest");
    assert!(job.writer.disk_held());
    free.store(2048 * MIB + HELLO, std::sync::atomic::Ordering::SeqCst);
    assert!(job.writer.wake_disk(), "room for all it owes wakes it");
    assert!(!job.writer.disk_held());
    assert_eq!(
        reader.ledger().promised(),
        HELLO,
        "what it owes is promised again"
    );
}

// A member takes its whole length at its first write, and its file fills
// as its bytes land. What it took stays promised across readings until it
// lands: on 1.5 GiB free with 512 MiB kept, two 900 MiB members of one job
// do not both fit, though the disk still reads 1.5 GiB free when the second
// starts. The second waits.
#[test]
fn a_member_s_untaken_length_stays_promised_across_readings() {
    let free = Arc::new(std::sync::atomic::AtomicU64::new(1536 * MIB));
    let stale = Arc::default();
    let reader = disk(&free, 100 * 1024 * MIB, &stale);
    let mut job = on_disk(&reader, 512 * MIB, 900 * MIB);

    hello(&mut job, "first.rar");
    assert!(!job.writer.disk_held(), "the first fits");
    assert!(reader.ledger().promised() >= 900 * MIB - HELLO);
    // Every read is a new reading, and the sparse file still holds only
    // what landed of it.
    hello(&mut job, "second.rar");
    assert!(job.writer.refusal().is_none());
    assert!(
        job.writer.disk_held(),
        "the second does not fit beside the first"
    );

    free.store(1536 * MIB + 900 * MIB, std::sync::atomic::Ordering::SeqCst);
    assert!(job.writer.wake_disk(), "room for both wakes it");
    assert_eq!(
        reader.ledger().promised(),
        2 * (900 * MIB - HELLO),
        "all the job owes is promised"
    );
}

// Two jobs on one disk spend one ledger: what one promised the other cannot
// take. On 1.5 GiB free with 512 MiB kept, two jobs of 600 MiB each do not
// both fit; the second waits, and wakes once the first ends and gives back
// what it promised.
#[test]
fn two_jobs_on_one_disk_cannot_both_spend_the_same_room() {
    let free = Arc::new(std::sync::atomic::AtomicU64::new(1536 * MIB));
    let stale = Arc::default();
    let reader = disk(&free, 100 * 1024 * MIB, &stale);
    let mut first = on_disk(&reader, 512 * MIB, 600 * MIB);
    let mut second = on_disk(&reader, 512 * MIB, 600 * MIB);

    hello(&mut first, "first.rar");
    assert!(!first.writer.disk_held());
    hello(&mut second, "second.rar");
    assert!(second.writer.refusal().is_none());
    assert!(
        second.writer.disk_held(),
        "the first job's promise is not free"
    );
    assert!(!second.writer.wake_disk(), "nothing changed");

    drop(first);
    assert_eq!(
        reader.ledger().promised(),
        0,
        "the first gave back all it promised"
    );
    assert!(second.writer.wake_disk(), "its room is free again");
    assert_eq!(reader.ledger().promised(), 600 * MIB - HELLO);
}

// A stale reading is the last good one, held across a failed probe: as
// with no reading at all, it begins no wait, whatever it shows. A job a
// good reading held stays held across a stale one, and only a good reading
// with room wakes it. With no reading at all nothing is checked.
#[test]
fn a_stale_reading_begins_no_wait_and_never_wakes_a_job() {
    let free = Arc::new(std::sync::atomic::AtomicU64::new(1536 * MIB));
    let stale = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let reader = disk(&free, 100 * 1024 * MIB, &stale);
    let mut unchecked = on_disk(&reader, 2048 * MIB, 2 * HELLO);
    hello(&mut unchecked, "show.rar");
    assert!(
        !unchecked.writer.disk_held(),
        "a stale reading under the reserve begins no wait"
    );

    stale.store(false, std::sync::atomic::Ordering::SeqCst);
    let mut job = on_disk(&reader, 2048 * MIB, 2 * HELLO);
    hello(&mut job, "show.rar");
    assert!(
        job.writer.disk_held(),
        "a good reading under the reserve holds the write"
    );
    stale.store(true, std::sync::atomic::Ordering::SeqCst);
    free.store(4096 * MIB, std::sync::atomic::Ordering::SeqCst);
    assert!(!job.writer.wake_disk(), "a stale reading wakes nothing");
    assert!(job.writer.disk_held(), "the job waits on");
    stale.store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(job.writer.wake_disk(), "a good reading with room does");

    let mut unread = on_disk(&CapacityReader::unknown(), 2048 * MIB, 2 * HELLO);
    hello(&mut unread, "show.rar");
    assert!(!unread.writer.disk_held(), "no reading checks nothing");
}

// A job held to a reserve of `RESERVE`, whose disk of `size` bytes has
// what `free` holds free each time it is read, with the pretend set, PAR3
// or PAR2, and its fix.
const RESERVE: u64 = 1 << 30;

fn reserved(free: &Arc<std::sync::atomic::AtomicU64>, size: u64, par3: bool, fix: Fix) -> Job {
    let reader = disk(free, size, &Arc::default());
    let mut job = on_disk(&reader, RESERVE, 5);
    job.par.lock().unwrap().par3 = par3;
    // The job started with its set's bytes promised, as a started job is:
    // they land on that promise, and only the repair's own writes are
    // judged.
    posting(&mut job, PAR2_SIGNATURE.len() as u64);
    job.with_set(Some(fix))
}

// The job's start promised `bytes` more of posts on the disk it delivers
// to, the only one these jobs read, as a start does: on the ledger, and in
// the writer, which its posts draw on.
fn posting(job: &mut Job, bytes: u64) {
    job.writer.output_free_disk.ledger().promise(bytes);
    job.writer.start_with_posted(0, bytes);
}

// How many of the repair's staged outputs are left in the job's folder.
fn staged(job: &Job) -> usize {
    let internal = job.dir.path().join(weaver_graph::names::INTERNAL_DIR);
    std::fs::read_dir(&internal)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| entry.file_name().to_string_lossy().ends_with(".repaired"))
        .count()
}

// A PAR3 set that describes a post none of whose bytes arrived does not go
// out while the disk has no room for the declared length above the reserve:
// the job is not refused, it waits for room, and the set goes out to
// rebuild the post once a reading shows room. A length a disk of its size
// could never hold above the reserve is withheld: the set goes out told the
// post is withheld, and reads and writes nothing of it. A PAR2 set is not
// judged, and rebuilds the post whatever the disk holds.
#[test]
fn a_rebuild_waits_for_room_and_one_the_disk_could_never_hold_is_withheld() {
    const DECLARED: u64 = 4 << 40;
    // Whether the set, PAR3 or not, on a disk of a size with what free,
    // goes out at first, and whether it goes out withholding the post.
    for (par3, size, free, goes, withheld) in [
        (true, u64::MAX, 1 << 40, false, false),
        (true, u64::MAX, DECLARED + RESERVE - 1, false, false),
        (true, u64::MAX, DECLARED + RESERVE, true, false),
        (
            true,
            DECLARED + RESERVE - 1,
            DECLARED + RESERVE - 1,
            true,
            true,
        ),
        (false, u64::MAX, 1 << 40, true, false),
    ] {
        let free = Arc::new(std::sync::atomic::AtomicU64::new(free));
        let mut job = reserved(
            &free,
            size,
            par3,
            Fix {
                name: "video.mkv",
                read: ByteRange::new(0, 8),
                fix: (0, b"OK"),
            },
        );
        job.member("video.mkv", Some(DECLARED));
        assert!(job.writer.refusal().is_none());

        let due = job.tree.recovery_nodes(NodeId::ROOT);
        let mut lent = Inline::default();
        job.writer
            .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
            .unwrap();
        assert!(job.writer.refusal().is_none(), "the job is not refused");
        assert_eq!(
            lent.0.len(),
            usize::from(goes),
            "par3 {par3}, free {free:?}"
        );
        assert_eq!(
            job.writer.disk_held(),
            !goes,
            "the job waits while the set does"
        );
        if !goes {
            assert!(!job.writer.wake_disk(), "nothing changed");
            free.store(DECLARED + RESERVE, std::sync::atomic::Ordering::SeqCst);
            assert!(job.writer.wake_disk(), "room for the rebuild wakes it");
            job.writer
                .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
                .unwrap();
            assert_eq!(lent.0.len(), 1, "the set goes out once there is room");
            assert!(!job.writer.disk_held());
        }
        let returned = lent
            .0
            .pop()
            .unwrap()
            .run(weaver_graph::Budget::default(), &Default::default());
        let seen = job.par.lock().unwrap();
        assert_eq!(seen.withheld, Some(withheld), "par3 {par3}, size {size}");
        if withheld {
            assert!(seen.read.is_none(), "nothing is read");
            assert_eq!(staged(&job), 0, "nothing is written");
        }
        drop(seen);
        if withheld {
            let mut build = job.build();
            let result = job.writer.returned(
                &mut job.tree,
                &mut build,
                &Source,
                &weaver_objects::Objects::default(),
                returned,
                &mut job.out,
            );
            assert!(result.is_ok());
            assert!(job.writer.refusal().is_none());
            assert!(!job.dir.path().join("video.mkv").exists());
            assert_eq!(staged(&job), 0);
        }
    }
}

// A PAR3 set due to rebuild a post none of whose bytes arrived holds the
// job for the post's length. The post then arrives whole: the set has
// nothing to rebuild, so the job no longer waits for those bytes, and,
// owing nothing else, wakes whatever the disk reads.
#[test]
fn a_post_that_arrives_while_its_rebuild_waits_is_no_longer_waited_for() {
    const DECLARED: u64 = 8;
    let free = Arc::new(std::sync::atomic::AtomicU64::new(RESERVE + DECLARED - 1));
    let mut job = reserved(
        &free,
        u64::MAX,
        true,
        Fix {
            name: "video.mkv",
            read: ByteRange::new(0, 8),
            fix: (0, b"OK"),
        },
    );
    let video = job.member("video.mkv", Some(DECLARED));
    posting(&mut job, DECLARED);
    let due = job.tree.recovery_nodes(NodeId::ROOT);
    let mut lent = Inline::default();
    let rechecks = || super::recovery::HELD_RECHECKS.with(std::cell::Cell::get);
    let before = rechecks();
    job.writer
        .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
        .unwrap();
    assert!(lent.0.is_empty(), "the set waits for room");
    assert!(job.writer.disk_held());
    assert_eq!(job.writer.wanted(), DECLARED, "for the post's length");
    assert!(!job.writer.wake_idle(), "it wants room for the rebuild");
    assert_eq!(rechecks() - before, 0, "the hold began as the set would go");

    // The first walk while it waits asks once; walks with nothing changed
    // after it ask nothing again, and want the same.
    let promised = |job: &Job| {
        job.writer.free_disk.ledger().promised() + job.writer.output_free_disk.ledger().promised()
    };
    let promised_before = promised(&job);
    for _ in 0..3 {
        job.writer
            .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
            .unwrap();
    }
    assert_eq!(rechecks() - before, 1, "nothing it rests on changed");
    assert_eq!(job.writer.wanted(), DECLARED);
    assert_eq!(
        promised(&job),
        promised_before,
        "nothing promised or given back"
    );
    assert!(lent.0.is_empty());

    job.send(video, 0, b"VIDEOMKV", Provenance::Fresh);
    job.writer
        .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
        .unwrap();
    assert_eq!(rechecks() - before, 2, "the post arrived: asked again");
    assert!(lent.0.is_empty(), "no repair goes out while the job waits");
    assert_eq!(
        job.writer.wanted(),
        0,
        "the post arrived: nothing to rebuild"
    );
    assert!(job.writer.disk_held(), "the job waits until it is woken");
    assert!(job.writer.owes_nothing(), "the post's write landed");
    assert!(job.writer.wake_idle(), "owing nothing, it wakes");
    assert!(!job.writer.disk_held());
}

// Two posts none of whose bytes arrived, each of which a disk of its size
// could hold alone but not both: the smaller is rebuilt and the larger is
// withheld, so the set goes out at once and the job never waits for a sum
// the disk could not hold however much is freed.
#[test]
fn of_rebuilds_a_disk_could_never_hold_together_the_smallest_are_rebuilt() {
    const SIZE: u64 = 100 << 30;
    for (fixing, withheld) in [("small.mkv", false), ("large.mkv", true)] {
        let free = Arc::new(std::sync::atomic::AtomicU64::new(SIZE));
        let mut job = reserved(
            &free,
            SIZE,
            true,
            Fix {
                name: fixing,
                read: ByteRange::new(0, 8),
                fix: (0, b"OK"),
            },
        );
        job.member("large.mkv", Some(SIZE / 10 * 6));
        job.member("small.mkv", Some(SIZE / 10 * 5));

        let due = job.tree.recovery_nodes(NodeId::ROOT);
        let mut lent = Inline::default();
        job.writer
            .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
            .unwrap();
        assert_eq!(lent.0.len(), 1, "the set goes out without waiting");
        assert!(!job.writer.disk_held(), "the job does not wait");
        lent.0
            .pop()
            .unwrap()
            .run(weaver_graph::Budget::default(), &Default::default());
        assert_eq!(job.par.lock().unwrap().withheld, Some(withheld), "{fixing}");
    }
}

// What a PAR3 set will write into a post none of whose bytes arrived is
// promised before the set goes out, so its return lands whatever the disk
// reads by then, and the job does not wait for it. A repair of a post that
// arrived writes over room the post already holds, and a PAR2 set's rebuild
// is not judged: each lands with less than the reserve free, before and
// after.
#[test]
fn a_repair_into_the_posts_is_promised_its_room_before_it_goes_out() {
    for (par3, arrived, (before, after)) in [
        (true, false, (4 * RESERVE, RESERVE + 7)),
        (true, false, (4 * RESERVE, RESERVE / 2)),
        (true, true, (RESERVE / 2, RESERVE / 2)),
        (false, false, (RESERVE / 2, RESERVE / 2)),
    ] {
        let free = Arc::new(std::sync::atomic::AtomicU64::new(before));
        let fix = match arrived {
            true => (2, &b"OK"[..]),
            false => (0, &b"goOKgood"[..]),
        };
        let mut job = reserved(
            &free,
            u64::MAX,
            par3,
            Fix {
                name: "video.mkv",
                read: ByteRange::new(0, 8),
                fix,
            },
        );
        let member = job.member("video.mkv", Some(8));
        posting(&mut job, 8);
        if arrived {
            job.send(member, 0, b"go", Provenance::Fresh);
            job.send(member, 2, b"XX", Provenance::Damaged);
            job.send(member, 4, b"good", Provenance::Fresh);
        } else {
            job.send(member, 0, &[0; 8], Provenance::Lost);
        }
        assert!(job.writer.refusal().is_none(), "the posts are not charged");

        let mut build = job.build();
        let due = job.tree.recovery_nodes(NodeId::ROOT);
        let mut lent = Inline::default();
        job.writer
            .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
            .unwrap();
        let returned = lent
            .0
            .pop()
            .unwrap()
            .run(weaver_graph::Budget::default(), &Default::default());
        free.store(after, std::sync::atomic::Ordering::SeqCst);
        let result = job.writer.returned(
            &mut job.tree,
            &mut build,
            &Source,
            &weaver_objects::Objects::default(),
            returned,
            &mut job.out,
        );
        assert_eq!(
            result.unwrap(),
            crate::pipeline::graph::namespace::Tailed::Done(Some(1))
        );
        assert!(job.writer.refusal().is_none());
        assert!(
            !job.writer.disk_held(),
            "its room was promised before: par3 {par3}, arrived {arrived}, free {before} then {after}"
        );
        assert_eq!(job.file("video.mkv"), b"goOKgood");
    }
}

// The stated checksum is checked whatever shape the writes left the fold
// in: a write over bytes already written forgets the run it overlapped, so
// the fold no longer spans the member, and the file is read back instead.
// Bytes rewritten wrong are damage; bytes rewritten the same stay clean.
#[test]
fn a_member_failing_its_stated_checksum_is_damaged_when_a_rewrite_broke_the_fold() {
    for (again, damaged) in [(&b"midend"[..], false), (&b"mixend"[..], true)] {
        let mut job = Job::new(PLENTY);
        let member = job.member("video.mkv", Some(9));
        job.tree
            .namespace_mut(NodeId::ROOT)
            .and_then(|namespace| namespace.get_mut(member))
            .expect("the announced member")
            .crc32 = Some(crc32(b"abcmidend"));
        job.send(member, 0, b"abcmi", Provenance::Fresh);
        job.send(member, 3, again, Provenance::Fresh);
        job.close(member);
        assert!(!job.is_open(NodeId::ROOT, member));
        let expected = if damaged {
            vec![(member, ByteRange::new(0, 9))]
        } else {
            Vec::new()
        };
        assert_eq!(
            job.root().damaged_ranges().collect::<Vec<_>>(),
            expected,
            "rewrote {:?}",
            String::from_utf8_lossy(again)
        );
    }
}
#[test]
fn same_path_rewrite_invalidates_repair_loan() {
    let mut job = Job::new(PLENTY).with_set(Some(Fix {
        name: "payload.bin",
        read: ByteRange::new(0, 32768),
        fix: (20000, b"OK"),
    }));
    let member = job.member("payload.bin", Some(32768));
    job.send(member, 0, &vec![0x6d; 32768], Provenance::Fresh);
    let mut lent = Inline::default();
    let due = job.tree.recovery_nodes(NodeId::ROOT);
    job.writer
        .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
        .unwrap();
    assert_eq!(lent.0.len(), 1);
    let returned = lent
        .0
        .pop()
        .unwrap()
        .run(weaver_graph::Budget::default(), &Default::default());
    assert!(
        !job.writer.moved_since(&job.tree, &returned),
        "unchanged input retains the loan"
    );
    let before = job.writer.files[&NodeId::ROOT].leaves[&member].revision();
    job.send(member, 20000, b"new", Provenance::Fresh);
    assert_ne!(
        job.writer.files[&NodeId::ROOT].leaves[&member].revision(),
        before
    );
    assert_eq!(&job.file("payload.bin")[20000..20003], b"new");
    assert!(job.writer.moved_since(&job.tree, &returned));
    let mut build = job.build();
    let error = job
        .writer
        .returned(
            &mut job.tree,
            &mut build,
            &Source,
            &weaver_objects::Objects::default(),
            returned,
            &mut job.out,
        )
        .unwrap_err();
    assert!(matches!(error, WriteError::StaleRecovery { .. }));
    assert_eq!(
        &job.file("payload.bin")[20000..20003],
        b"new",
        "stale writes cannot publish without reconstruction"
    );
}

#[test]
fn rejected_damage_does_not_change_recovery_evidence() {
    let mut job = Job::new(PLENTY).with_set(None);
    let member = job.member("payload.bin", Some(8));
    job.send(member, 0, b"repaired", Provenance::Repaired);
    let fed = job.par.lock().unwrap().fed.len();
    job.send(member, 2, b"BAD", Provenance::Damaged);
    assert_eq!(job.file("payload.bin"), b"repaired");
    assert_eq!(job.par.lock().unwrap().fed.len(), fed);
}

#[test]
fn clipping_source_evidence_does_not_upgrade_verification() {
    struct Unverified;
    impl Segments for Unverified {
        fn segments_for(&self, _: NodeId, _: VolumeIndex, _: ByteRange, out: &mut Vec<Segment>) {
            out.push(Segment {
                range: ByteRange::new(0, 8),
                crc32: 0,
                verified: false,
            });
        }
    }
    let mut job = Job::new(PLENTY).with_set(None);
    let member = job.member("payload.bin", Some(8));
    let mut build = job.build();
    let arrival = Arrival {
        node: NodeId::ROOT,
        member,
        offset: 2,
        bytes: Bytes::from_static(b"data").into(),
        provenance: Provenance::Fresh,
    };
    job.writer
        .deliver(
            &mut job.tree,
            &mut build,
            &Unverified,
            arrival,
            &mut job.out,
        )
        .unwrap();
    let seen = job.par.lock().unwrap();
    assert_eq!(
        seen.fed.last(),
        Some(&Segment {
            range: ByteRange::new(2, 6),
            crc32: crc32(b"data"),
            verified: false,
        })
    );
}

#[test]
fn unrelated_candidate_and_shared_scratch_activity_do_not_invalidate_repair_loan() {
    for resident_limit in [u64::MAX, 0] {
        let mut job = Job::new(HoldBudgets {
            resident_limit,
            ..PLENTY
        })
        .with_set(Some(Fix {
            name: "payload.bin",
            read: ByteRange::new(0, 32768),
            fix: (20000, b"OK"),
        }));
        let member = job.member("payload.bin", Some(32768));
        let other = job.member("other.pending", Some(32768));
        job.send(member, 0, &vec![0x6d; 32768], Provenance::Fresh);
        job.send(other, 20000, b"old", Provenance::Fresh);
        let before = job.writer.files[&NodeId::ROOT].leaves[&member].revision();
        let mut lent = Inline::default();
        let due = job.tree.recovery_nodes(NodeId::ROOT);
        job.writer
            .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
            .unwrap();
        let returned = lent
            .0
            .pop()
            .unwrap()
            .run(weaver_graph::Budget::default(), &Default::default());
        job.writer
            .keep_held(
                NodeId::ROOT,
                other,
                25000,
                Bytes::from_static(b"held").into(),
            )
            .unwrap();
        job.send(other, 20000, b"new", Provenance::Fresh);
        assert_eq!(
            job.writer.files[&NodeId::ROOT].leaves[&member].revision(),
            before
        );
        assert!(
            !job.writer.moved_since(&job.tree, &returned),
            "unconsumed candidate activity cannot stale the repair"
        );
    }
}

#[test]
fn replacement_of_a_borrowed_hold_invalidates_repair_loan() {
    for resident_limit in [u64::MAX, 0] {
        let mut job = Job::new(HoldBudgets {
            resident_limit,
            ..PLENTY
        })
        .with_set(Some(Fix {
            name: "payload.bin",
            read: ByteRange::new(0, 8),
            fix: (2, b"OK"),
        }));
        let member = job.member("payload.bin", Some(8));
        job.writer
            .keep_held(
                NodeId::ROOT,
                member,
                0,
                Bytes::from_static(b"original").into(),
            )
            .unwrap();
        job.tree
            .namespace_mut(NodeId::ROOT)
            .unwrap()
            .get_mut(member)
            .unwrap()
            .coverage
            .write(ByteRange::new(0, 8), Provenance::Fresh);
        let mut lent = Inline::default();
        let due = job.tree.recovery_nodes(NodeId::ROOT);
        job.writer
            .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
            .unwrap();
        let returned = lent
            .0
            .pop()
            .unwrap()
            .run(weaver_graph::Budget::default(), &Default::default());
        assert_eq!(
            job.par.lock().unwrap().read.as_deref(),
            Some(b"original".as_slice())
        );
        assert!(!job.writer.moved_since(&job.tree, &returned));
        job.writer
            .keep_held(NodeId::ROOT, member, 2, Bytes::from_static(b"new").into())
            .unwrap();
        assert!(
            job.writer.moved_since(&job.tree, &returned),
            "borrowed RAM and scratch sources keep their own identities"
        );
    }
}

// A repair lent over a namespace that also holds a large backlog for an
// open member the set does not cover. Lending reads nothing held, in memory
// or on scratch: the loan takes where the held bytes are. The repair reads
// only what it asks for, there, and sees the same bytes; the backlog stays
// held as it was, and the repair applies.
#[test]
fn a_lent_repair_reads_held_bytes_in_place_and_nothing_it_does_not_ask_for() {
    use crate::pipeline::graph::leaf::counting;
    for resident_limit in [u64::MAX, 0] {
        let mut job = Job::new(HoldBudgets {
            resident_limit,
            ..PLENTY
        })
        .with_set(Some(Fix {
            name: "payload.bin",
            read: ByteRange::new(0, 8),
            fix: (2, b"OK"),
        }));
        let member = job.member("payload.bin", Some(8));
        let other = job.member("other.pending", None);
        let backlog = payload(3 * READ_BACK as usize + 5);
        job.writer
            .keep_held(NodeId::ROOT, other, 0, Bytes::from(backlog.clone()).into())
            .unwrap();
        job.writer
            .keep_held(
                NodeId::ROOT,
                member,
                0,
                Bytes::from_static(b"original").into(),
            )
            .unwrap();
        job.tree
            .namespace_mut(NodeId::ROOT)
            .unwrap()
            .get_mut(member)
            .unwrap()
            .coverage
            .write(ByteRange::new(0, 8), Provenance::Fresh);
        let held = backlog.len() as u64 + 8;
        let paged = resident_limit == 0;
        assert_eq!(job.writer.held_bytes(NodeId::ROOT), held);
        assert_eq!(job.accountant.usage().scratch, if paged { held } else { 0 });

        let (before, _) = counting::so_far();
        let mut lent = Inline::default();
        let due = job.tree.recovery_nodes(NodeId::ROOT);
        job.writer
            .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
            .unwrap();
        assert_eq!(
            counting::so_far().0 - before,
            0,
            "limit {resident_limit}: lending reads nothing held"
        );

        SCRATCH_READ_MOST.set(0);
        let returned = lent
            .0
            .pop()
            .unwrap()
            .run(weaver_graph::Budget::default(), &Default::default());
        assert_eq!(
            job.par.lock().unwrap().read.as_deref(),
            Some(b"original".as_slice())
        );
        assert_eq!(SCRATCH_READ_MOST.get(), if paged { 8 } else { 0 });
        assert_eq!(
            counting::so_far().0 - before,
            PAR2_SIGNATURE.len() as u64 + if paged { 8 } else { 0 },
            "limit {resident_limit}: the repair reads its volume and what it asked for"
        );
        assert!(!job.writer.moved_since(&job.tree, &returned));
        assert_eq!(job.writer.held_bytes(NodeId::ROOT), held);
        let mut backlog_back = Vec::new();
        assert!(job.writer.access(&job.tree, LoopSite::ReadOn).read_at(
            NodeId::ROOT,
            other,
            ByteRange::at(0, backlog.len() as u64),
            &mut backlog_back
        ));
        assert!(backlog_back == backlog, "the backlog is held byte for byte");
        let mut build = job.build();
        job.writer
            .returned(
                &mut job.tree,
                &mut build,
                &Source,
                &weaver_objects::Objects::default(),
                returned,
                &mut job.out,
            )
            .expect("returned");
    }
}

// A restored set asks to hear again what arrived of its volume past the
// front, which is held for the volume on scratch. Lending its rewalk reads
// nothing held: the rewalk reads the bytes on scratch in place, and the
// piece stands while the hold it read is as lent. Once that hold is
// replaced, the same piece no longer stands, and is fetched again.
#[test]
fn a_rewalk_reads_scratch_in_place_and_its_piece_stands_while_the_hold_does() {
    use crate::pipeline::graph::leaf::counting;
    let mut job = Job::new(HoldBudgets {
        resident_limit: 0,
        ..PLENTY
    })
    .with_set(None);
    let volume = job.root().find_by_name("set.par2").expect("the set").id;
    let tail = ByteRange::at(PAR2_SIGNATURE.len() as u64, 8);
    job.writer
        .keep_held(
            NodeId::ROOT,
            volume,
            tail.start,
            Bytes::from_static(b"recovery").into(),
        )
        .unwrap();
    job.tree
        .namespace_mut(NodeId::ROOT)
        .unwrap()
        .get_mut(volume)
        .unwrap()
        .coverage
        .write(tail, Provenance::Fresh);
    assert_eq!(job.accountant.usage().scratch, tail.len());
    job.par.lock().unwrap().again = Some(tail);
    let mut build = job.build();
    let mut effects = Vec::new();
    job.tree.restored(&mut build, &mut effects);
    let [set] = job.tree.rewalks()[..] else {
        panic!("one rewalk owed: {:?}", job.tree.rewalks());
    };

    let (before, _) = counting::so_far();
    let loan = job
        .writer
        .lend_rewalk(&mut job.tree, set)
        .unwrap()
        .expect("a rewalk");
    assert_eq!(
        counting::so_far().0 - before,
        0,
        "lending reads nothing held"
    );
    SCRATCH_READ_MOST.set(0);
    let mut pieces = Vec::new();
    let whole = loan.run(&Default::default(), &mut |volume, piece, scratch| {
        pieces.push((volume, piece, scratch));
        true
    });
    assert!(whole);
    assert_eq!(SCRATCH_READ_MOST.get(), tail.len(), "read on scratch");
    let [(VolumeIndex(0), Ok(posted), scratch)] = &pieces[..] else {
        panic!("one piece of the volume read back");
    };
    assert_eq!(posted.offset, tail.start);
    assert_eq!(posted.bytes.as_ref(), b"recovery");
    assert!(job.writer.scratch_stands(scratch), "the hold is as lent");

    job.writer
        .keep_held(
            NodeId::ROOT,
            volume,
            tail.start,
            Bytes::from_static(b"replaced").into(),
        )
        .unwrap();
    assert!(
        !job.writer.scratch_stands(scratch),
        "the hold the piece read was replaced"
    );
}

// A hold on scratch the repair read is replaced while the repair is out,
// before it reads it. The span it was lent stays as it was, since scratch is
// written again only once nothing lives there, so it reads what it was lent;
// its ruling is taken back on return, and nothing it rebuilt is applied.
#[test]
fn a_scratch_hold_replaced_while_its_repair_is_out_takes_the_repair_back() {
    let mut job = Job::new(HoldBudgets {
        resident_limit: 0,
        ..PLENTY
    })
    .with_set(Some(Fix {
        name: "payload.bin",
        read: ByteRange::new(0, 8),
        fix: (2, b"OK"),
    }));
    let member = job.member("payload.bin", Some(8));
    job.writer
        .keep_held(
            NodeId::ROOT,
            member,
            0,
            Bytes::from_static(b"original").into(),
        )
        .unwrap();
    job.tree
        .namespace_mut(NodeId::ROOT)
        .unwrap()
        .get_mut(member)
        .unwrap()
        .coverage
        .write(ByteRange::new(0, 8), Provenance::Fresh);
    let mut lent = Inline::default();
    let due = job.tree.recovery_nodes(NodeId::ROOT);
    job.writer
        .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
        .unwrap();
    job.writer
        .keep_held(
            NodeId::ROOT,
            member,
            0,
            Bytes::from_static(b"replaced").into(),
        )
        .unwrap();
    let returned = lent
        .0
        .pop()
        .unwrap()
        .run(weaver_graph::Budget::default(), &Default::default());
    assert_eq!(
        job.par.lock().unwrap().read.as_deref(),
        Some(b"original".as_slice())
    );
    assert!(job.writer.moved_since(&job.tree, &returned));
    let mut build = job.build();
    let error = job
        .writer
        .returned(
            &mut job.tree,
            &mut build,
            &Source,
            &weaver_objects::Objects::default(),
            returned,
            &mut job.out,
        )
        .unwrap_err();
    assert!(matches!(error, WriteError::StaleRecovery { .. }));
    let mut now = Vec::new();
    assert!(job.writer.access(&job.tree, LoopSite::ReadOn).read_at(
        NodeId::ROOT,
        member,
        ByteRange::new(0, 8),
        &mut now
    ));
    assert_eq!(now, b"replaced");
}

#[test]
fn a_returned_ruling_stands_on_the_ranges_it_read_and_only_those() {
    for resident_limit in [u64::MAX, 0] {
        let mut job = Job::new(HoldBudgets {
            resident_limit,
            ..PLENTY
        })
        .with_set(Some(Fix {
            name: "payload.bin",
            read: ByteRange::new(0, 8),
            fix: (2, b"OK"),
        }));
        let member = job.member("payload.bin", Some(16));
        let arrive = |job: &mut Job, offset: u64, bytes: &'static [u8]| {
            job.writer
                .keep_held(
                    NodeId::ROOT,
                    member,
                    offset,
                    Bytes::from_static(bytes).into(),
                )
                .unwrap();
            job.tree
                .namespace_mut(NodeId::ROOT)
                .unwrap()
                .get_mut(member)
                .unwrap()
                .coverage
                .write(
                    ByteRange::new(offset, offset + bytes.len() as u64),
                    Provenance::Fresh,
                );
        };
        arrive(&mut job, 0, b"original");
        let mut lent = Inline::default();
        let due = job.tree.recovery_nodes(NodeId::ROOT);
        job.writer
            .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
            .unwrap();
        let returned = lent
            .0
            .pop()
            .unwrap()
            .run(weaver_graph::Budget::default(), &Default::default());
        assert_eq!(
            job.par.lock().unwrap().read.as_deref(),
            Some(b"original".as_slice())
        );
        arrive(&mut job, 8, b"and more");
        assert!(
            !job.writer.moved_since(&job.tree, &returned),
            "bytes past what the repair read leave its ruling standing"
        );
        arrive(&mut job, 2, b"new");
        assert!(
            job.writer.moved_since(&job.tree, &returned),
            "a hold replaced inside what the repair read takes its ruling back"
        );
    }
}

// The file a repair read is written again past what it read while the
// repair is out: its ruling stands. A byte it read written again, or said
// again with another provenance, takes the ruling back.
#[test]
fn a_returned_ruling_stands_while_its_file_changes_past_what_it_read() {
    for rewritten in [true, false] {
        let mut job = Job::new(PLENTY).with_set(Some(Fix {
            name: "payload.bin",
            read: ByteRange::new(0, 8),
            fix: (2, b"OK"),
        }));
        let member = job.member("payload.bin", Some(16));
        job.send(member, 0, b"original and mor", Provenance::Fresh);
        let mut lent = Inline::default();
        let due = job.tree.recovery_nodes(NodeId::ROOT);
        job.writer
            .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
            .unwrap();
        let returned = lent
            .0
            .pop()
            .unwrap()
            .run(weaver_graph::Budget::default(), &Default::default());
        let write = |job: &mut Job, offset: u64, bytes: &[u8]| {
            job.writer
                .write_file(
                    &mut job.tree,
                    (NodeId::ROOT, member),
                    offset,
                    &bytes.to_vec().into(),
                    LoopSite::LeafWrite,
                )
                .unwrap();
        };
        write(&mut job, 8, b"AND MORE");
        assert_eq!(job.file("payload.bin"), b"originalAND MORE");
        assert!(
            !job.writer.moved_since(&job.tree, &returned),
            "bytes past what the repair read leave its ruling standing"
        );
        if rewritten {
            write(&mut job, 4, b"new");
        } else {
            job.tree
                .namespace_mut(NodeId::ROOT)
                .unwrap()
                .get_mut(member)
                .unwrap()
                .coverage
                .write(ByteRange::new(4, 7), Provenance::Repaired);
        }
        assert!(
            job.writer.moved_since(&job.tree, &returned),
            "rewritten={rewritten}: a byte the repair read changed takes its ruling back"
        );
    }
}

// A member's file is written while a repair is out, past what it read and
// inside it, and again once its return is taken back. A repair is told a
// byte it read moved and one it did not read did not, and one lent after
// earlier writes, its fix among them, is not told they moved.
#[test]
fn a_repair_is_told_only_of_writes_to_what_it_read_since_it_was_lent() {
    let mut job = Job::new(PLENTY).with_set(Some(Fix {
        name: "payload.bin",
        read: ByteRange::new(0, 8),
        fix: (2, b"OK"),
    }));
    let member = job.member("payload.bin", Some(16));
    job.send(member, 0, b"original and mor", Provenance::Fresh);
    let lend = |job: &mut Job| {
        let mut lent = Inline::default();
        let due = job.tree.recovery_nodes(NodeId::ROOT);
        job.writer
            .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
            .unwrap();
        lent.0
            .pop()
            .unwrap()
            .run(weaver_graph::Budget::default(), &Default::default())
    };
    // What the loop writes into a member a repair reads while it is out,
    // as the writer writes it (bytes said of the member wait for the set's
    // return).
    let write = |job: &mut Job, offset: u64, bytes: &[u8]| {
        job.writer
            .write_file(
                &mut job.tree,
                (NodeId::ROOT, member),
                offset,
                &bytes.to_vec().into(),
                LoopSite::LeafWrite,
            )
            .unwrap();
    };

    job.send(member, 4, b"INAL", Provenance::Repaired);
    assert_eq!(job.file("payload.bin"), b"origINAL and mor");

    let returned = lend(&mut job);
    write(&mut job, 13, b"MOR");
    assert_eq!(job.file("payload.bin"), b"origINAL and MOR");
    assert!(
        !job.writer.moved_since(&job.tree, &returned),
        "a byte the repair did not read moved nothing"
    );
    let mut build = job.build();
    job.writer
        .returned(
            &mut job.tree,
            &mut build,
            &Source,
            &weaver_objects::Objects::default(),
            returned,
            &mut job.out,
        )
        .unwrap();
    // Its fix went down through the writer.
    assert_eq!(job.file("payload.bin"), b"orOKINAL and MOR");

    let returned = lend(&mut job);
    assert!(
        !job.writer.moved_since(&job.tree, &returned),
        "writes before the lend are not moves"
    );
    write(&mut job, 6, b"!");
    assert!(
        job.writer.moved_since(&job.tree, &returned),
        "a byte the repair read moved"
    );
}

#[test]
fn worker_diagnostics_are_published_only_for_current_acknowledgment() {
    use crate::pipeline::graph::hardware::Shutdown;
    use std::sync::atomic::{AtomicBool, Ordering};
    for mode in 0..3 {
        let mut job = Job::new(PLENTY).with_set(Some(Fix {
            name: "payload.bin",
            read: ByteRange::new(0, 32768),
            fix: (20000, b"OK"),
        }));
        let member = job.member("payload.bin", Some(32768));
        job.send(member, 0, &vec![0x6d; 32768], Provenance::Fresh);
        job.par.lock().unwrap().report_error = true;
        let stop = Arc::new(AtomicBool::new(false));
        if mode == 2 {
            let stop = Arc::clone(&stop);
            job.par.lock().unwrap().between =
                Some(Box::new(move || stop.store(true, Ordering::Release)));
        }
        let mut lent = Inline::default();
        let due = job.tree.recovery_nodes(NodeId::ROOT);
        job.writer
            .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
            .unwrap();
        let returned = lent
            .0
            .pop()
            .unwrap()
            .run(weaver_graph::Budget::default(), &Shutdown::of(stop));
        assert_eq!(
            returned.diagnostics.len(),
            1,
            "the worker captured the injected error"
        );
        if mode == 1 {
            job.send(member, 20000, b"new", Provenance::Fresh);
        }
        let mut build = job.build();
        let result = job.writer.returned(
            &mut job.tree,
            &mut build,
            &Source,
            &weaver_objects::Objects::default(),
            returned,
            &mut job.out,
        );
        if mode == 1 {
            assert!(matches!(result, Err(WriteError::StaleRecovery { .. })));
        } else {
            result.unwrap();
        }
        if mode == 0 {
            let [diagnostic] = job.writer.diagnostics.as_slice() else {
                panic!("one accepted diagnostic");
            };
            assert_eq!(diagnostic.operation, RepairOperation::Execute);
            assert_eq!(diagnostic.context, "set-a");
            assert_eq!(diagnostic.error, "injected reconstruction failure");
            assert_eq!(diagnostic.causes, ["injected storage cause"]);
        } else {
            assert!(
                job.writer.diagnostics.is_empty(),
                "stale or stopped work cannot log a current failure"
            );
        }
    }
}

// The only file under the implicit directory "folder" is renamed out of it
// (a recovery object names the member): nothing goes, so remove_left never
// sees the directory. The file "folder (1)" takes "folder" back and meets
// the empty directory left behind.
#[test]
fn a_file_takes_back_a_name_a_renamed_file_left_as_an_empty_directory() {
    let mut job = Job::new(PLENTY);
    let (higher, lower) = two_stores(&mut job);
    store_says(&mut job, higher, store_file(1, "folder", b"data"));
    store_says(&mut job, lower, store_file(1, "folder/b.bin", b"hi"));
    commit_or_error(&mut job).expect("first commit");
    assert_eq!(job.file("folder (1)"), b"data");
    let mut build = job.build();
    let renamed = job
        .writer
        .rename(&mut job.tree, &mut build, lower, MemberId(1), "other.bin")
        .expect("rename");
    assert_eq!(renamed, "other.bin");
    let committed = commit_or_error(&mut job);
    let file = job
        .tree
        .namespace(higher)
        .unwrap()
        .get(MemberId(1))
        .unwrap()
        .output_name
        .clone();
    assert!(
        committed.is_ok(),
        "take-back commit failed: {committed:?}; ledger name {file:?}; folder is_dir={}",
        job.dir.path().join("folder").is_dir()
    );
    assert_eq!(job.file(&file), b"data");
    assert_eq!(job.file("other.bin"), b"hi");
}

// One archive gives up while the other still has an open file in the
// shared implicit directory: the directory and that file stay.
#[test]
fn a_give_up_keeps_a_directory_another_archives_open_file_sits_in() {
    let mut job = Job::new(PLENTY);
    let (higher, lower) = two_stores(&mut job);
    let open = |member: u32, name: &str, bytes: &'static [u8]| {
        vec![
            Emit::Member {
                member: MemberId(member),
                name: name.into(),
                length: Some(8),
            },
            Emit::Bytes {
                member: MemberId(member),
                offset: 0,
                bytes: Bytes::from_static(bytes).into(),
                provenance: Provenance::Fresh,
            },
        ]
    };
    store_says(&mut job, higher, open(1, "folder/keep.bin", b"keep"));
    store_says(&mut job, lower, open(1, "folder/sub/b.bin", b"gone"));
    commit_or_error(&mut job).expect("first commit");
    store_says(&mut job, lower, vec![Emit::Refuse(Why::Compressed)]);
    commit_or_error(&mut job).expect("give-up commit");
    assert!(!job.dir.path().join("folder/sub").exists());
    assert!(job.file("folder/keep.bin").starts_with(b"keep"));
    // The still-open file writes on into the kept directory.
    store_says(
        &mut job,
        higher,
        vec![Emit::Bytes {
            member: MemberId(1),
            offset: 4,
            bytes: Bytes::from_static(b"more").into(),
            provenance: Provenance::Fresh,
        }],
    );
    assert_eq!(job.file("folder/keep.bin"), b"keepmore");
}

// A give-up empties "Folder/x" while the other archive holds the directory
// member "folder/" (other case): on a case-folding disk that is one
// directory, and it stays.
#[test]
fn a_give_up_keeps_a_directory_held_under_another_case() {
    let mut job = Job::new(PLENTY);
    let (higher, lower) = two_stores(&mut job);
    store_says(&mut job, higher, directory(1, "folder/"));
    store_says(
        &mut job,
        lower,
        vec![
            Emit::Member {
                member: MemberId(1),
                name: "Folder/x.bin".into(),
                length: Some(4),
            },
            Emit::Bytes {
                member: MemberId(1),
                offset: 0,
                bytes: Bytes::from_static(b"hi").into(),
                provenance: Provenance::Fresh,
            },
        ],
    );
    commit_or_error(&mut job).expect("first commit");
    store_says(&mut job, lower, vec![Emit::Refuse(Why::Compressed)]);
    commit_or_error(&mut job).expect("give-up commit");
    assert!(job.dir.path().join("folder").is_dir());
}

// A member whose name the file system refuses is skipped, and its damage
// is applied as a failed checksum's is: the owner hears it once, over the
// whole member, and the bytes that come after it raise nothing more.
#[test]
fn a_refused_name_reaches_the_owner_as_damage_once() {
    let mut job = Job::new(PLENTY);
    // One part of 300 bytes, past the 255 a part may hold.
    let name = format!("{}.bin", "a".repeat(296));
    let member = job.member(&name, Some(8));
    job.send(member, 0, b"abcd", Provenance::Fresh);
    job.send(member, 4, b"efgh", Provenance::Fresh);
    job.close(member);
    assert!(job.writer.unnamable(NodeId::ROOT, member));
    let whole = ByteRange::new(0, 8);
    let damaged: Vec<&Effect> = job
        .out
        .iter()
        .filter(|effect| matches!(effect, Effect::Damaged { member: of, .. } if *of == member))
        .collect();
    assert!(
        matches!(damaged[..], [Effect::Damaged { node, range, .. }]
            if *node == NodeId::ROOT && *range == whole),
        "{damaged:?}"
    );
    assert!(job.root().get(member).unwrap().coverage.damaged(whole));
    assert_eq!(std::fs::read_dir(job.dir.path()).unwrap().count(), 0);
}

// A member whose name was refused, then recognised under a name the file
// system takes and rebuilt there, is a file on disk: it is no longer
// marked, and the delivery counts it whole. A member still under its
// refused name stays marked and is no usable file.
#[test]
fn a_refused_name_recognised_and_rebuilt_is_a_usable_file() {
    // The set rebuilds the member once it is known by the name it gave it.
    let mut job = Job::new(PLENTY).with_set(Some(Fix {
        name: "show.mkv",
        read: ByteRange::new(0, 8),
        fix: (0, b"abcdefgh"),
    }));
    // Parts of 300 bytes, past the 255 a part may hold.
    let rebuilt = job.member(&format!("{}.mkv", "a".repeat(296)), Some(8));
    let stays = job.member(&format!("{}.mkv", "b".repeat(296)), Some(4));
    job.send(rebuilt, 0, b"abcdefgh", Provenance::Fresh);
    job.send(stays, 0, b"wxyz", Provenance::Fresh);
    assert!(job.writer.unnamable(NodeId::ROOT, rebuilt));
    assert!(job.writer.unnamable(NodeId::ROOT, stays));
    let mut build = job.build();
    job.writer
        .rename(&mut job.tree, &mut build, NodeId::ROOT, rebuilt, "show.mkv")
        .expect("rename");
    job.commit();
    // A member the set does not cover, announced so the set binds again
    // and finds the member under its new name.
    let other = job.member("other.nfo", Some(4));
    // A set proves only bytes it read, and the refused member has none.
    job.par.lock().unwrap().proof = Some(ByteRange::new(0, 0));
    let mut build = job.build();
    let due = job.tree.recovery_nodes(NodeId::ROOT);
    let outcomes: Vec<RepairOutcome> = job
        .repair(&mut build, NodeId::ROOT, &due)
        .into_iter()
        .map(|(_, outcome)| outcome)
        .collect();
    assert_eq!(outcomes, vec![RepairOutcome::Repaired { slices: 1 }]);
    assert_eq!(job.file("show.mkv"), b"abcdefgh");
    assert!(job.root().get(rebuilt).unwrap().coverage.is_clean());
    assert!(!job.writer.unnamable(NodeId::ROOT, rebuilt));
    assert!(job.writer.unnamable(NodeId::ROOT, stays));
    // Read as the job's ruling reads it: a refused name is no usable file.
    let delivery = crate::pipeline::graph::status::Delivery::read(
        &job.tree,
        |member| member != other,
        |_| false,
        |_, _| crate::pipeline::graph::status::Described::Otherwise,
        |node, member| job.writer.refused(node, member),
        |node, member| job.writer.unnamable(node, member),
        |_| crate::pipeline::graph::status::Unarrived::Short,
    );
    assert_eq!(delivery.whole, ["show.mkv"], "{delivery:?}");
    assert_eq!(
        delivery.status(None),
        crate::jobs::model::JobStatus::Partial,
        "{delivery:?}"
    );
}

// One run of a set lent while its volume's bytes arrive: the recovery-volume
// articles counted, and those found with a bind due.
fn lent_volume_bytes(stopped: bool) -> [usize; 2] {
    use super::recovery::{VOLUME_ARTICLES, VOLUME_BINDS_DUE};
    for counter in [&VOLUME_ARTICLES, &VOLUME_BINDS_DUE] {
        counter.with(|count| count.set(0));
    }
    let job = Job::new(PLENTY);
    job.par.lock().unwrap().gated = true;
    let mut job = job.with_set(None);
    let hidden = job.member("3f9a.bin", Some(4));
    job.send(hidden, 0, b"data", Provenance::Fresh);
    let name = |job: &Job| job.root().get(hidden).expect("member").name.to_string();
    let volume = job.root().find_by_name("set.par2").expect("volume").id;
    let due = job.tree.recovery_nodes(NodeId::ROOT);
    let [set] = due[..] else {
        panic!("one set: {due:?}");
    };
    assert!(!job.tree.bind_due(set));
    assert_eq!(name(&job), "3f9a.bin", "nothing described it yet");

    let mut lent = Inline::default();
    job.writer
        .repair(&mut job.tree, NodeId::ROOT, &due, &mut lent)
        .expect("lent");
    assert!(job.tree.lent(set));
    // The bytes that describe the member arrive while the set is out: the
    // set does not take them, and no bind is due, as none could reach it.
    let past = FIRST_BYTES as u64;
    job.send(volume, past, b"more", Provenance::Fresh);
    assert!(!job.tree.bind_due(set), "a lent set is not due");
    assert!(!job.par.lock().unwrap().took.contains(&past), "queued");
    assert_eq!(name(&job), "3f9a.bin");
    let mut build = job.build();
    if stopped {
        // The shutdown began before the repair ran: it comes back stopped.
        let shutdown = crate::pipeline::graph::hardware::Shutdown::of(Arc::new(
            std::sync::atomic::AtomicBool::new(true),
        ));
        for loan in lent.0 {
            let returned = loan.run(weaver_graph::Budget::default(), &shutdown);
            assert!(returned.stopped());
            job.writer
                .returned(
                    &mut job.tree,
                    &mut build,
                    &Source,
                    &weaver_objects::Objects::default(),
                    returned,
                    &mut job.out,
                )
                .expect("returned");
        }
    } else {
        job.run_lent(&mut build, lent);
    }
    assert!(!job.tree.lent(set));
    assert!(
        job.par.lock().unwrap().took.contains(&past),
        "the queued delivery is heard at take-back"
    );
    if stopped {
        // The stopped return binds nothing: what the queued delivery left
        // is due, and the next recovery-volume article binds it.
        assert!(job.tree.bind_due(set));
        assert_eq!(name(&job), "3f9a.bin");
        job.send(volume, past + 4, b"next", Provenance::Fresh);
    }
    assert!(!job.tree.bind_due(set), "the bind took what was due");
    assert_eq!(name(&job), "show.mkv");
    [&VOLUME_ARTICLES, &VOLUME_BINDS_DUE].map(|counter| counter.with(std::cell::Cell::get))
}

// A set's volume bytes heard while the set is lent for a repair are taken at
// its return, and the return's bind names what they described.
#[test]
fn volume_bytes_heard_while_the_set_is_lent_bind_at_its_return() {
    assert_eq!(
        lent_volume_bytes(false),
        [1, 0],
        "the lent article bound nothing"
    );
}

// A stopped return binds nothing, so what its queued deliveries left stays
// due, and the next recovery-volume article binds it.
#[test]
fn volume_bytes_heard_while_a_stopped_set_is_lent_bind_at_the_next_article() {
    assert_eq!(
        lent_volume_bytes(true),
        [2, 1],
        "only the article after the return bound"
    );
}
