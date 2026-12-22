// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Test support: generated payloads, recovery sets made by the creators, an
// in-memory namespace face that counts its reads, and segment cutting the
// way a namespace cuts them.

mod audit;
#[cfg(unix)]
pub(crate) mod measure;
pub(crate) mod replay;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use weaver_graph::recovery::{Aside, MemberAccess, SharedRead};
use weaver_graph::{
    Beside, ByteRange, Delivery, Emit, MemberId, Namespace, Object, ObjectId, Placement,
    Provenance, Segment, Standing, VolumeIndex,
};

use crate::grid::crc32;

// A quiet job's record of an object whose members all stand whole and
// placed, beside members no object owns: each by name, front and length.
pub(crate) struct Quiet<'a>(pub(crate) Vec<(&'a str, &'a [u8], u64)>);

impl Standing for Quiet<'_> {
    fn damaged(&self) -> bool {
        false
    }
    fn unplaced(&self) -> bool {
        false
    }
    fn lost(&self) -> bool {
        false
    }
    fn asking(&self) -> bool {
        false
    }
    fn beside(&self) -> Vec<Beside<'_>> {
        self.0
            .iter()
            .map(|(name, front, length)| Beside {
                name,
                front,
                length: Some(*length),
                carried: None,
            })
            .collect()
    }
}

// Deterministic bytes, distinct per seed.
pub(crate) fn payload(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
    (0..len)
        .map(|_| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) as u8
        })
        .collect()
}

// Ranges an owner holds, each with the placement number it was last asked
// under and what the store answered then.
#[derive(Default)]
pub(crate) struct Asked(Vec<(VolumeIndex, ByteRange, Option<u64>, Vec<Placement>)>);

impl Asked {
    pub(crate) fn hold(&mut self, object: &dyn Object, volume: VolumeIndex, range: ByteRange) {
        let mut placements = Vec::new();
        object.locate(volume, range, &mut placements);
        self.0.push((volume, range, object.placement(), placements));
    }

    // Every range located again, as an owner that asks after every
    // delivery does, against the answer an owner that asks only once the
    // number moved keeps: they must agree. How many asks the number saved.
    pub(crate) fn compare(&mut self, object: &dyn Object) -> usize {
        let number = object.placement();
        let mut saved = 0;
        for (volume, range, asked, kept) in &mut self.0 {
            let mut placements = Vec::new();
            object.locate(*volume, *range, &mut placements);
            if number.is_some() && number == *asked {
                assert_eq!(
                    placements, *kept,
                    "{range:?} of {volume:?} under {number:?}"
                );
                saved += 1;
            } else {
                *asked = number;
                *kept = placements;
            }
        }
        saved
    }

    // Whether no range reaches a member yet.
    pub(crate) fn unplaced(&self) -> bool {
        self.0.iter().all(|(_, _, _, placements)| {
            placements
                .iter()
                .all(|placement| !matches!(placement, Placement::Member { .. }))
        })
    }
}

// What a zip64 end record and its locator say, as `zip64_end` writes them.
pub(crate) struct Zip64 {
    // Where the locator says the zip64 record is, within its disk.
    pub(crate) record: u64,
    pub(crate) size: u64,
    pub(crate) offset: u64,
}

// The last volume of a zip ended by zip64 records: its end record replaced
// by a zip64 record, its locator and a saturated end record, with `edit`
// changing what they say from what the end record said.
pub(crate) fn zip64_end(last: &mut Vec<u8>, disks: u32, edit: impl FnOnce(&mut Zip64)) {
    use crate::zip::records::{END, END64, END64_LEN, LOCATOR, find_end};
    let end = find_end(last).unwrap();
    last.truncate(end.at as usize);
    let mut said = Zip64 {
        record: last.len() as u64,
        size: end.size,
        offset: end.offset,
    };
    edit(&mut said);
    last.extend(END64.to_le_bytes());
    last.extend((END64_LEN - 12).to_le_bytes());
    last.extend([45, 0, 45, 0]);
    last.extend(end.this_disk.to_le_bytes());
    last.extend(end.directory_disk.to_le_bytes());
    last.extend(end.entries.to_le_bytes());
    last.extend(end.entries.to_le_bytes());
    last.extend(said.size.to_le_bytes());
    last.extend(said.offset.to_le_bytes());
    last.extend(LOCATOR.to_le_bytes());
    last.extend(end.this_disk.to_le_bytes());
    last.extend(said.record.to_le_bytes());
    last.extend(disks.to_le_bytes());
    last.extend(END.to_le_bytes());
    last.extend([0xff; 16]);
    last.extend(0u16.to_le_bytes());
}

// A whole zip cloaked: the directory entry named `from` renamed `to`, a
// name of the same length, while its local header keeps the old one.
pub(crate) fn cloak(archive: &mut [u8], from: &str, to: &str) {
    use crate::zip::records::{CENTRAL_LEN, directory, find_end};
    assert_eq!(from.len(), to.len());
    let end = find_end(archive).unwrap();
    let start = end.offset as usize;
    let entries = directory(&archive[start..start + end.size as usize], end.entries).unwrap();
    let entry = entries
        .iter()
        .find(|entry| entry.header.name == from)
        .unwrap();
    let name = start + entry.span.start + CENTRAL_LEN;
    archive[name..name + to.len()].copy_from_slice(to.as_bytes());
}

// A PAR2 set over `files`, made by par2-rs's creator: the index first, then
// the recovery volumes.
pub(crate) fn par2_set(
    stem: &str,
    files: &[(&str, &[u8])],
    block: u64,
    recovery: u32,
    volumes: u32,
) -> Vec<(String, Vec<u8>)> {
    par2_set_from(stem, files, block, 0, recovery, volumes)
}

// The same, its recovery blocks numbered from `first`.
pub(crate) fn par2_set_from(
    stem: &str,
    files: &[(&str, &[u8])],
    block: u64,
    first: u32,
    recovery: u32,
    volumes: u32,
) -> Vec<(String, Vec<u8>)> {
    created(stem, files, block, first, recovery, volumes, false)
}

// The same set, every volume carrying the extension packet that indexes its
// slices and recovery blocks by a second hash, as par2-rs's creator writes
// it.
pub(crate) fn par2_set_indexed(
    stem: &str,
    files: &[(&str, &[u8])],
    block: u64,
    recovery: u32,
    volumes: u32,
) -> Vec<(String, Vec<u8>)> {
    created(stem, files, block, 0, recovery, volumes, true)
}

fn created(
    stem: &str,
    files: &[(&str, &[u8])],
    block: u64,
    first: u32,
    recovery: u32,
    volumes: u32,
    indexed: bool,
) -> Vec<(String, Vec<u8>)> {
    use par2_rs::create::{BlockSizing, Par2Creator, Par2CreatorOptions, RecoveryAmount};

    let dir = tempfile::tempdir().unwrap();
    let inputs = write_inputs(dir.path(), files);
    let mut options = Par2CreatorOptions::with_output(
        dir.path().join(format!("{stem}.par2")),
        Some(dir.path().to_path_buf()),
        inputs,
    );
    options.block_sizing = BlockSizing::Bytes(block);
    options.recovery_amount = RecoveryAmount::Count(recovery);
    options.volume_count = Some(volumes);
    options.first_exponent = first;
    let creator = Par2Creator::new(options);
    let plan = creator.plan().unwrap();
    let created = if indexed {
        creator.create_blake3(&plan).unwrap().0
    } else {
        creator.create(&plan).unwrap()
    };
    read_outputs(&created.output_paths)
}

// A PAR3 set over `files`, made by par3-rs's creator.
pub(crate) fn par3_set(
    stem: &str,
    files: &[(&str, &[u8])],
    block: u64,
    recovery: u64,
) -> Vec<(String, Vec<u8>)> {
    use par3_rs::create::{CreateOptions, InputSpec, RecoveryAmount, create};

    let dir = tempfile::tempdir().unwrap();
    let inputs: Vec<_> = files
        .iter()
        .map(|(name, _)| std::path::PathBuf::from(name))
        .collect();
    write_inputs(dir.path(), files);
    let report = create(
        &InputSpec::new(dir.path(), &inputs),
        &dir.path().join(format!("{stem}.par3")),
        &CreateOptions::default()
            .with_block_size(block)
            .with_recovery(RecoveryAmount::Blocks(recovery)),
    )
    .unwrap();
    read_outputs(&report.files_written)
}

fn write_inputs(dir: &Path, files: &[(&str, &[u8])]) -> Vec<std::path::PathBuf> {
    files
        .iter()
        .map(|(name, bytes)| {
            let path = dir.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, bytes).unwrap();
            path
        })
        .collect()
}

fn read_outputs(paths: &[std::path::PathBuf]) -> Vec<(String, Vec<u8>)> {
    let mut outputs: Vec<_> = paths
        .iter()
        .map(|path| {
            (
                path.file_name().unwrap().to_str().unwrap().to_owned(),
                std::fs::read(path).unwrap(),
            )
        })
        .collect();
    // The index, the one without a `.vol`, first.
    outputs.sort_by_key(|(name, _)| (name.contains(".vol"), name.clone()));
    outputs
}

// Segments of `bytes` at `offset`, cut wherever an article of `article`
// bytes ends and wherever a block of `block` bytes ends: what a namespace
// hands its recovery objects.
pub(crate) fn segments(
    offset: u64,
    bytes: &[u8],
    article: u64,
    block: u64,
    verified: bool,
) -> Vec<Segment> {
    let end = offset + bytes.len() as u64;
    let mut cuts: Vec<u64> = (offset..end)
        .filter(|at| *at > offset && (at.is_multiple_of(article) || at.is_multiple_of(block)))
        .collect();
    cuts.push(end);
    let mut start = offset;
    cuts.into_iter()
        .map(|cut| {
            let range = ByteRange::new(start, cut);
            let piece = &bytes[(start - offset) as usize..(cut - offset) as usize];
            start = cut;
            Segment {
                range,
                crc32: crc32(piece),
                verified,
            }
        })
        .collect()
}

// A namespace's face toward its recovery objects, over bytes in memory.
// Repaired bytes land at once, so a test reads the result straight back.
#[derive(Default)]
pub(crate) struct Store {
    pub(crate) members: BTreeMap<MemberId, Vec<u8>>,
    pub(crate) volumes: BTreeMap<VolumeIndex, Vec<u8>>,
    // Ranges of members that never arrived, in offset order: a read across
    // one fails, as the namespace's would, and a repair over one fills it.
    pub(crate) holes: BTreeMap<MemberId, Vec<ByteRange>>,
    // Volumes an article of which failed its own check.
    pub(crate) damaged_volumes: BTreeSet<VolumeIndex>,
    pub(crate) reads: usize,
    // The bytes of members read back.
    pub(crate) read_bytes: u64,
    pub(crate) volume_reads: usize,
    // The bytes of volumes read back.
    pub(crate) volume_read_bytes: u64,
    pub(crate) writes: usize,
    // What repairs set aside, for a namespace that keeps it: none keeps
    // nothing.
    pub(crate) aside: Option<Vec<u8>>,
    // How many writes set aside are taken before one is refused, and every
    // one after it: none refuses none.
    pub(crate) aside_takes: Option<usize>,
    // Whether what was set aside reads back.
    pub(crate) aside_unread: bool,
    // How many bytes the repairs said they write in all.
    pub(crate) will_write: u64,
    // Members the namespace has no room to rebuild.
    pub(crate) withheld: BTreeSet<MemberId>,
    // Members another set ruled clean as they stand.
    pub(crate) vouched: BTreeSet<MemberId>,
    // Reads made, and bytes read, through the handles `shared` gave out.
    pub(crate) shared: Arc<(AtomicUsize, AtomicU64)>,
    // The ranges repairs said they proved bad and could not rebuild.
    pub(crate) found: Vec<(MemberId, ByteRange)>,
    // Readahead advice asked for, here and through the shared handles.
    pub(crate) advised: Arc<AtomicU64>,
}

// A member's bytes as `Store::shared` hands them out.
struct SharedBytes {
    bytes: Vec<u8>,
    ranges: Vec<ByteRange>,
    counts: Arc<(AtomicUsize, AtomicU64)>,
    advised: Arc<AtomicU64>,
}

impl SharedRead for SharedBytes {
    fn read_at(&self, offset: u64, into: &mut [u8]) -> bool {
        let wanted = ByteRange::at(offset, into.len() as u64);
        if !self.ranges.iter().any(|range| range.covers(wanted)) {
            return false;
        }
        let Some(piece) = self.bytes.get(wanted.start as usize..wanted.end as usize) else {
            return false;
        };
        self.counts.0.fetch_add(1, Ordering::Relaxed);
        self.counts
            .1
            .fetch_add(piece.len() as u64, Ordering::Relaxed);
        into.copy_from_slice(piece);
        true
    }

    fn advise(&self, offset: u64, len: u64) -> bool {
        let wanted = ByteRange::at(offset, len);
        let taken = self.ranges.iter().any(|range| range.covers(wanted));
        if taken {
            self.advised.fetch_add(1, Ordering::Relaxed);
        }
        taken
    }
}

impl MemberAccess for Store {
    // A handle over a copy of the member's bytes, when none of `ranges`
    // reaches a hole.
    fn shared(&mut self, member: MemberId, ranges: &[ByteRange]) -> Option<Box<dyn SharedRead>> {
        let bytes = self.members.get(&member)?;
        let holes = self.holes.get(&member).map_or(&[][..], Vec::as_slice);
        if ranges
            .iter()
            .any(|range| holes.iter().any(|hole| hole.intersect(*range).is_some()))
        {
            return None;
        }
        Some(Box::new(SharedBytes {
            bytes: bytes.clone(),
            ranges: ranges.to_vec(),
            counts: Arc::clone(&self.shared),
            advised: Arc::clone(&self.advised),
        }))
    }

    // Advice for bytes of the member that arrived is taken.
    fn advise(&self, member: MemberId, range: ByteRange) -> bool {
        let holes = self.holes.get(&member).map_or(&[][..], Vec::as_slice);
        let taken = self.members.contains_key(&member)
            && !holes.iter().any(|hole| hole.intersect(range).is_some());
        if taken {
            self.advised.fetch_add(1, Ordering::Relaxed);
        }
        taken
    }

    fn withheld(&self, member: MemberId) -> bool {
        self.withheld.contains(&member)
    }

    fn vouched(&self, member: MemberId) -> bool {
        self.vouched.contains(&member)
    }

    fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
        self.reads += 1;
        let Some(bytes) = self.members.get(&member) else {
            return false;
        };
        let holes = self.holes.get(&member).map_or(&[][..], Vec::as_slice);
        if holes.iter().any(|hole| hole.intersect(range).is_some()) {
            return false;
        }
        match bytes.get(range.start as usize..range.end as usize) {
            Some(piece) => {
                self.read_bytes += piece.len() as u64;
                into.extend_from_slice(piece);
                true
            }
            None => false,
        }
    }

    fn found_damaged(&mut self, member: MemberId, range: ByteRange) {
        self.found.push((member, range));
    }

    fn set_aside(&mut self, length: u64) -> Option<Aside> {
        let kept = self.aside.as_mut()?;
        let region = ByteRange::at(kept.len() as u64, length);
        kept.resize(region.end as usize, 0);
        Some(Aside::over(region))
    }

    fn write_aside(&mut self, aside: &Aside, offset: u64, bytes: &[u8]) -> bool {
        match &mut self.aside_takes {
            Some(0) => return false,
            Some(left) => *left -= 1,
            None => {}
        }
        let at = aside.within(ByteRange::at(offset, bytes.len() as u64));
        let (Some(at), Some(kept)) = (at, self.aside.as_mut()) else {
            return false;
        };
        kept[at.start as usize..at.end as usize].copy_from_slice(bytes);
        true
    }

    fn read_aside(&mut self, aside: &Aside, range: ByteRange, into: &mut Vec<u8>) -> bool {
        let (Some(at), Some(kept), false) =
            (aside.within(range), self.aside.as_ref(), self.aside_unread)
        else {
            return false;
        };
        into.extend_from_slice(&kept[at.start as usize..at.end as usize]);
        true
    }

    fn keep_aside(&mut self, aside: Aside, member: MemberId, length: u64) {
        let at = aside.within(ByteRange::new(0, length));
        if let (Some(at), Some(kept)) = (at, self.aside.as_ref()) {
            let bytes = kept[at.start as usize..at.end as usize].to_vec();
            self.write_repaired(member, 0, &bytes);
        }
    }

    fn will_write(&mut self, bytes: u64) {
        self.will_write += bytes;
    }

    fn write_repaired(&mut self, member: MemberId, offset: u64, bytes: &[u8]) {
        self.writes += 1;
        let written = ByteRange::at(offset, bytes.len() as u64);
        if let Some(holes) = self.holes.get_mut(&member) {
            holes.retain(|hole| hole.intersect(written).is_none());
        }
        if let Some(found) = self.members.get_mut(&member) {
            let start = offset as usize;
            if found.len() < start + bytes.len() {
                found.resize(start + bytes.len(), 0);
            }
            found[start..start + bytes.len()].copy_from_slice(bytes);
        }
    }

    fn length(&self, member: MemberId) -> Option<u64> {
        self.members.get(&member).map(|bytes| bytes.len() as u64)
    }

    fn arrived(&self, member: MemberId, range: ByteRange, out: &mut Vec<ByteRange>) {
        let mut start = range.start;
        for hole in self.holes.get(&member).map_or(&[][..], Vec::as_slice) {
            let Some(cut) = hole.intersect(range) else {
                continue;
            };
            if cut.start > start {
                out.push(ByteRange::new(start, cut.start));
            }
            start = start.max(cut.end);
        }
        if start < range.end {
            out.push(ByteRange::new(start, range.end));
        }
    }

    fn volume_damaged(&self, volume: VolumeIndex, _range: ByteRange) -> bool {
        self.damaged_volumes.contains(&volume)
    }

    fn read_volume(&mut self, volume: VolumeIndex, range: ByteRange, into: &mut Vec<u8>) -> bool {
        self.volume_reads += 1;
        let Some(bytes) = self.volumes.get(&volume) else {
            return false;
        };
        let end = (range.end.min(bytes.len() as u64)) as usize;
        match bytes.get(range.start as usize..end) {
            Some(piece) => {
                self.volume_read_bytes += piece.len() as u64;
                into.extend_from_slice(piece);
                true
            }
            None => false,
        }
    }
}

// A namespace with a recovery object beside its members, the way the tree
// sets one up: the first recovery file builds the object, later ones are
// claimed as its volumes.
pub(crate) struct Job<O> {
    pub(crate) namespace: Namespace,
    pub(crate) store: Store,
    pub(crate) object: O,
    pub(crate) own: ObjectId,
}

impl<O: Object> Job<O> {
    pub(crate) fn new(object: O, own: ObjectId) -> Self {
        Self {
            namespace: Namespace::new(),
            store: Store::default(),
            object,
            own,
        }
    }

    // A member whose every byte arrived fresh.
    pub(crate) fn member(&mut self, name: &str, bytes: &[u8]) -> MemberId {
        let member = self.namespace.announce(name, Some(bytes.len() as u64));
        self.arrive(member, 0, bytes, Provenance::Fresh);
        self.store.members.insert(member, bytes.to_vec());
        member
    }

    pub(crate) fn arrive(
        &mut self,
        member: MemberId,
        offset: u64,
        bytes: &[u8],
        provenance: Provenance,
    ) {
        if let Some(record) = self.namespace.get_mut(member) {
            record
                .coverage
                .write(ByteRange::at(offset, bytes.len() as u64), provenance);
        }
        self.namespace
            .keep_first_bytes(member, offset, bytes, provenance);
    }

    // A volume named but not yet arrived, claimed and bound as the tree
    // would: the object says where it goes, and `None` on the first makes
    // it the first.
    pub(crate) fn name(&mut self, name: &str, bytes: &[u8]) -> VolumeIndex {
        let (front, length) = (&bytes[..bytes.len().min(64)], Some(bytes.len() as u64));
        let claimed = self.object.claim(name, (front).into(), length);
        let volume = match claimed[..] {
            [volume] => volume,
            [] if self.store.volumes.is_empty() => VolumeIndex(0),
            _ => panic!("claimed"),
        };
        self.object.bound(volume, name, front, length);
        self.store.volumes.insert(volume, bytes.to_vec());
        volume
    }

    // A recovery file, named and then delivered.
    // Delivered in pieces of `chunk` bytes, in the order `order` gives.
    pub(crate) fn volume(
        &mut self,
        name: &str,
        bytes: &[u8],
        chunk: usize,
        reverse: bool,
    ) -> VolumeIndex {
        let member = self.namespace.announce(name, Some(bytes.len() as u64));
        self.arrive(member, 0, bytes, Provenance::Fresh);
        self.namespace.bind(member, self.own);
        let volume = self.name(name, bytes);
        let mut pieces: Vec<(usize, &[u8])> = bytes
            .chunks(chunk)
            .enumerate()
            .map(|(at, piece)| (at * chunk, piece))
            .collect();
        if reverse {
            pieces.reverse();
        }
        let mut out = Vec::new();
        let length = bytes.len() as u64;
        for (offset, piece) in pieces {
            self.object.sized(volume, length, &mut out);
            self.deliver(volume, offset as u64, piece, &mut out);
            self.again(volume, bytes, &mut out);
        }
        self.object.sized(volume, length, &mut out);
        self.object.volume_reached(volume, length, &mut out);
        self.object.volume_closed(volume, &mut out);
        self.again(volume, bytes, &mut out);
        volume
    }

    fn deliver(&mut self, volume: VolumeIndex, offset: u64, bytes: &[u8], out: &mut Vec<Emit>) {
        self.object.deliver(
            Delivery {
                volume,
                offset,
                bytes: &weaver_graph::Evidenced::from(bytes.to_vec()),
                provenance: Provenance::Fresh,
            },
            &mut |_, _| false,
            out,
        );
    }

    // What the object asked for again of its volume comes again from
    // `bytes`, as the tree reads it back: forgotten first, then delivered.
    fn again(&mut self, volume: VolumeIndex, bytes: &[u8], out: &mut Vec<Emit>) {
        while let Some(at) = out
            .iter()
            .position(|emit| matches!(emit, Emit::Again { .. }))
        {
            let Emit::Again {
                volume: asked,
                range,
            } = out.remove(at)
            else {
                unreachable!();
            };
            if asked != volume {
                continue;
            }
            self.object.unposted(volume, range);
            let piece = &bytes[range.start as usize..range.end as usize];
            self.deliver(volume, range.start, piece, out);
        }
    }
}

// A plain ustar archive of `files`, each a regular file.
fn tar_of(files: &[(&str, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    for (name, data) in files {
        let mut header = vec![0u8; 512];
        header[..name.len()].copy_from_slice(name.as_bytes());
        header[100..108].copy_from_slice(b"0000644\0");
        header[108..116].copy_from_slice(b"0001750\0");
        header[116..124].copy_from_slice(b"0001750\0");
        header[124..136].copy_from_slice(format!("{:011o}\0", data.len()).as_bytes());
        header[136..148].copy_from_slice(b"14712345670\0");
        header[156] = b'0';
        header[257..265].copy_from_slice(b"ustar\x0000");
        header[148..156].fill(b' ');
        let sum: u64 = header.iter().map(|&byte| u64::from(byte)).sum();
        header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        out.extend_from_slice(&header);
        out.extend_from_slice(data);
        out.resize(out.len().div_ceil(512) * 512, 0);
    }
    out.resize(out.len() + 1024, 0);
    out
}

// Recovery volumes posted at the root beside the file they describe and a
// tar holding another file of that name: the tree, the set's node, the
// root's file, the tar's member at the root, the tar's namespace and its
// file there.
pub(crate) struct Moving {
    pub(crate) tree: weaver_graph::Tree,
    pub(crate) set: weaver_graph::NodeId,
    pub(crate) posted: MemberId,
    pub(crate) tar: MemberId,
    pub(crate) store: weaver_graph::NodeId,
    pub(crate) moved: MemberId,
}

// `volumes` and `name` posted at the root, then a tar holding `fillers`
// small files ahead of its own `name`: each filler takes a member id in the
// tar's namespace, so its `name` can be given the id of the root's.
pub(crate) fn set_beside_tar(
    volumes: &[(String, Vec<u8>)],
    name: &str,
    payload: &[u8],
    fillers: usize,
) -> Moving {
    let mut tree = weaver_graph::Tree::new();
    let mut set = None;
    for (volume, bytes) in volumes {
        let member = post(&mut tree, volume, bytes);
        set = Some(
            tree.child_of(weaver_graph::NodeId::ROOT, member)
                .expect("a set volume")
                .0,
        );
    }
    let set = set.expect("a set");
    let posted = post(&mut tree, name, payload);
    let names: Vec<String> = (0..fillers).map(|at| format!("filler{at}.txt")).collect();
    let mut files: Vec<(&str, &[u8])> = names
        .iter()
        .map(|filler| (filler.as_str(), &b"filler"[..]))
        .collect();
    files.push((name, payload));
    let tar = post(&mut tree, "files.tar", &tar_of(&files));
    let store = tree
        .child_of(weaver_graph::NodeId::ROOT, tar)
        .expect("a tar store")
        .0;
    let moved = tree
        .namespace(store)
        .expect("the tar's namespace")
        .members()
        .find(|member| member.name == name)
        .expect("the tar's member")
        .id;
    Moving {
        tree,
        set,
        posted,
        tar,
        store,
        moved,
    }
}

// A whole file posted at the root, handed over to what it founded, and
// closed.
fn post(tree: &mut weaver_graph::Tree, name: &str, bytes: &[u8]) -> MemberId {
    use weaver_graph::{NodeId, Posted};
    let mut effects = Vec::new();
    let member = tree.announce_root(name, Some(bytes.len() as u64), &mut effects);
    tree.deliver(
        NodeId::ROOT,
        member,
        Posted {
            offset: 0,
            bytes: bytes::Bytes::copy_from_slice(bytes).into(),
            provenance: Provenance::Fresh,
        },
        &mut crate::Objects::default(),
        &mut effects,
    );
    tree.handed_over(
        NodeId::ROOT,
        member,
        &mut crate::Objects::default(),
        &mut effects,
    );
    tree.close(
        NodeId::ROOT,
        member,
        &mut crate::Objects::default(),
        &mut effects,
    );
    member
}

impl Moving {
    // Bind the set where it is homed, that namespace first raised to the
    // generation `at` by marking `mark`, when it is short of it: the
    // generation the bind began at.
    pub(crate) fn bind_at(&mut self, at: u64, mark: MemberId) -> u64 {
        self.tree
            .with_recovery(self.set, |recovery, namespace| {
                while namespace.generation() < at {
                    namespace.mark(mark);
                }
                let seen = namespace.generation();
                recovery.bind(namespace, &mut Vec::new());
                seen
            })
            .expect("bound")
    }

    pub(crate) fn covered(&self) -> Vec<MemberId> {
        let mut covered = Vec::new();
        self.tree
            .recovery(self.set)
            .expect("a recovery object")
            .covered_members(&mut covered);
        covered
    }

    // The set binds at the root, at the generation the tar's namespace is
    // at, then moves into the tar's namespace, out on loan when `lent`, and
    // binds there at the generation the root was at as its bind began.
    pub(crate) fn bind_then_move(&mut self, lent: bool) {
        let at = self
            .tree
            .namespace(self.store)
            .expect("the tar's namespace")
            .generation();
        let seen = self.bind_at(at, self.posted);
        assert_eq!(self.covered(), vec![self.posted], "bound at the root");
        let object = lent.then(|| self.tree.lend(self.set).expect("lent"));
        self.tree.move_recovery(self.set, self.store);
        assert_eq!(self.tree.home(self.set), Some(self.store));
        if let Some(object) = object {
            self.tree.take_back(
                self.set,
                object,
                &mut crate::Objects::default(),
                &mut Vec::new(),
            );
        }
        let moved = self.moved;
        assert_eq!(self.bind_at(seen, moved), seen, "the generations meet");
    }

    // The tar starts over at the root: its namespace goes, and the set is
    // homed at the root again.
    pub(crate) fn retract_tar(&mut self) {
        self.tree.emitted(
            weaver_graph::NodeId::ROOT,
            vec![Emit::Retract(self.tar)],
            &mut crate::Objects::default(),
            &mut Vec::new(),
        );
        assert_eq!(self.tree.home(self.set), Some(weaver_graph::NodeId::ROOT));
    }
}
