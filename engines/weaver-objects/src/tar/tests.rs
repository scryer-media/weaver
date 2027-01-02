// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

mod facts;

use std::collections::BTreeMap;

use weaver_graph::{
    ByteRange, Coverage, Delivery, Emit, Extent, Located, MemberId, Object, Placement, Provenance,
    VolumeIndex, Why,
};

use super::Tar;
use crate::testing::{Quiet, payload};

const BLOCK: usize = 512;

#[derive(Clone, Copy)]
enum Dialect {
    Ustar,
    Gnu,
    PrePosix,
}

// One header: name, size, type, and the magic of its dialect, its checksum
// summed over the rest.
fn header(name: &str, prefix: &str, size: u64, typeflag: u8, dialect: Dialect) -> Vec<u8> {
    let mut header = vec![0u8; BLOCK];
    let name = name.as_bytes();
    header[..name.len().min(100)].copy_from_slice(&name[..name.len().min(100)]);
    header[100..108].copy_from_slice(b"0000644\0");
    header[108..116].copy_from_slice(b"0001750\0");
    header[116..124].copy_from_slice(b"0001750\0");
    header[124..136].copy_from_slice(format!("{size:011o}\0").as_bytes());
    header[136..148].copy_from_slice(b"14712345670\0");
    header[156] = typeflag;
    match dialect {
        Dialect::Ustar => {
            header[257..265].copy_from_slice(b"ustar\x0000");
            header[345..345 + prefix.len()].copy_from_slice(prefix.as_bytes());
        }
        Dialect::Gnu => header[257..265].copy_from_slice(b"ustar  \0"),
        Dialect::PrePosix => {}
    }
    seal(&mut header);
    header
}

fn seal(header: &mut [u8]) {
    header[148..156].fill(b' ');
    let sum: u64 = header.iter().map(|&byte| u64::from(byte)).sum();
    header[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
}

// A tar written entry by entry, remembering where each header starts.
#[derive(Default)]
struct Writer {
    bytes: Vec<u8>,
    headers: Vec<usize>,
    data: Vec<usize>,
}

impl Writer {
    fn raw(&mut self, header: Vec<u8>, data: &[u8]) {
        self.bytes.extend_from_slice(&header);
        self.bytes.extend_from_slice(data);
        let padding = data.len().div_ceil(BLOCK) * BLOCK - data.len();
        self.bytes.resize(self.bytes.len() + padding, 0);
    }

    fn entry(&mut self, header: Vec<u8>, data: &[u8]) {
        self.headers.push(self.bytes.len());
        self.data.push(self.bytes.len() + BLOCK);
        self.raw(header, data);
    }

    fn file(&mut self, name: &str, data: &[u8]) {
        self.entry(
            header(name, "", data.len() as u64, b'0', Dialect::Ustar),
            data,
        );
    }

    fn pax(&mut self, path: &str, data: &[u8]) {
        let start = self.bytes.len();
        let record = pax_record("path", path);
        self.raw(
            header(
                "PaxHeaders/x",
                "",
                record.len() as u64,
                b'x',
                Dialect::Ustar,
            ),
            &record,
        );
        self.entry(
            header("short.bin", "", data.len() as u64, b'0', Dialect::Ustar),
            data,
        );
        *self.headers.last_mut().unwrap() = start;
    }

    fn gnu_long(&mut self, name: &str, data: &[u8]) {
        let start = self.bytes.len();
        let mut long = name.as_bytes().to_vec();
        long.push(0);
        self.raw(
            header("././@LongLink", "", long.len() as u64, b'L', Dialect::Gnu),
            &long,
        );
        self.entry(
            header(&name[..100], "", data.len() as u64, b'0', Dialect::Gnu),
            data,
        );
        *self.headers.last_mut().unwrap() = start;
    }

    // The two zero blocks, then a record's worth of zeros, as GNU tar pads.
    fn finish(mut self) -> Self {
        self.bytes.resize(self.bytes.len() + 2 * BLOCK, 0);
        let record = 10_240;
        self.bytes
            .resize(self.bytes.len().div_ceil(record) * record, 0);
        self
    }
}

fn pax_record(key: &str, value: &str) -> Vec<u8> {
    let body = format!(" {key}={value}\n");
    let mut length = body.len() + 1;
    while length.to_string().len() + body.len() != length {
        length = length.to_string().len() + body.len();
    }
    format!("{length}{body}").into_bytes()
}

fn long_path() -> String {
    format!("deep/{}/gamma.bin", "x".repeat(120))
}

fn long_name() -> String {
    format!("long/{}.bin", "y".repeat(110))
}

// Every dialect, a directory, an empty file, a link, and a size in base-256.
fn mixed() -> Writer {
    let mut writer = Writer::default();
    writer.file("alpha.bin", &payload(1, 1_000));
    writer.entry(header("deep/", "", 0, b'5', Dialect::Ustar), &[]);
    writer.entry(
        header("beta.bin", "deep", 5_000, b'0', Dialect::Ustar),
        &payload(2, 5_000),
    );
    writer.file("empty.bin", &[]);
    writer.pax(&long_path(), &payload(3, 700));
    writer.gnu_long(&long_name(), &payload(4, 513));
    writer.entry(header("link.bin", "", 0, b'2', Dialect::Ustar), &[]);
    writer.entry(
        header("old.bin", "", 300, 0, Dialect::PrePosix),
        &payload(5, 300),
    );
    let mut big = header("big.bin", "", 0, b'0', Dialect::Gnu);
    big[124..136].fill(0);
    big[124] = 0x80;
    big[134..136].copy_from_slice(&600u16.to_be_bytes());
    seal(&mut big);
    writer.entry(big, &payload(6, 600));
    writer.finish()
}

fn mixed_files() -> Vec<(String, Vec<u8>)> {
    vec![
        ("alpha.bin".into(), payload(1, 1_000)),
        ("deep/".into(), Vec::new()),
        ("deep/beta.bin".into(), payload(2, 5_000)),
        ("empty.bin".into(), Vec::new()),
        (long_path(), payload(3, 700)),
        (long_name(), payload(4, 513)),
        ("old.bin".into(), payload(5, 300)),
        ("big.bin".into(), payload(6, 600)),
    ]
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Got {
    name: String,
    length: Option<u64>,
    bytes: Vec<u8>,
    closed: bool,
}

// The tar's owner, in miniature: it delivers the volume's bytes, holds what
// the tar cannot place yet and hands it back once it can, and writes members
// the way a namespace does.
struct Owner {
    tar: Tar,
    volume: Vec<u8>,
    members: BTreeMap<u32, Got>,
    coverage: BTreeMap<u32, Coverage>,
    // Every emit but members and their bytes.
    said: Vec<Emit>,
    held: Vec<(ByteRange, Provenance, Vec<u8>)>,
    // The envelope bytes put away as they were placed, and which.
    shelf: Vec<u8>,
    shelved: Coverage,
    // How often the tar asked for bytes again.
    asked: usize,
    next: u32,
}

impl Owner {
    fn new(volume: Vec<u8>) -> Self {
        let mut owner = Self {
            tar: Tar::new(),
            volume,
            members: BTreeMap::new(),
            coverage: BTreeMap::new(),
            said: Vec::new(),
            held: Vec::new(),
            shelf: Vec::new(),
            shelved: Coverage::new(),
            asked: 0,
            next: 0,
        };
        let mut out = Vec::new();
        owner
            .tar
            .sized(VolumeIndex(0), owner.volume.len() as u64, &mut out);
        owner.apply(out);
        owner
    }

    fn deliver(&mut self, range: ByteRange) {
        self.deliver_as(range, Provenance::Fresh, None);
    }

    fn deliver_as(&mut self, range: ByteRange, provenance: Provenance, bytes: Option<&[u8]>) {
        let bytes = bytes
            .unwrap_or(&self.volume[range.start as usize..range.end as usize])
            .to_vec();
        self.push(range, provenance, bytes);
        self.settle();
    }

    fn push(&mut self, range: ByteRange, provenance: Provenance, bytes: Vec<u8>) {
        let mut out = Vec::new();
        self.tar.deliver(
            Delivery {
                volume: VolumeIndex(0),
                offset: range.start,
                bytes: &weaver_graph::Evidenced::from(bytes.to_vec()),
                provenance,
            },
            &mut |_, _| false,
            &mut out,
        );
        let again: Vec<ByteRange> = out
            .iter()
            .filter_map(|emit| match emit {
                Emit::Again { range, .. } => Some(*range),
                _ => None,
            })
            .collect();
        out.retain(|emit| !matches!(emit, Emit::Again { .. }));
        self.apply(out);
        self.place(range, provenance, &bytes);
        for range in again {
            self.again(range);
        }
    }

    // Bytes the tar asks for again, as the tree says them: read back from
    // where they went, forgotten, then delivered.
    fn again(&mut self, range: ByteRange) {
        self.asked += 1;
        let bytes = self.read_back(range).expect("what arrived reads back");
        self.tar.unposted(VolumeIndex(0), range);
        self.push(range, Provenance::Fresh, bytes);
    }

    fn place(&mut self, range: ByteRange, provenance: Provenance, bytes: &[u8]) {
        let mut placements = Vec::new();
        self.tar.locate(VolumeIndex(0), range, &mut placements);
        let mut at = range.start;
        for placement in &placements {
            assert!(!placement.is_empty(), "no empty pieces");
            if let Placement::Held { range: held } = placement {
                assert_eq!(held.start, at, "held pieces are in volume order");
                let from = (held.start - range.start) as usize;
                let piece = bytes[from..from + held.len() as usize].to_vec();
                self.held.push((*held, provenance, piece));
            }
            if let Placement::Envelope { range: part, .. } = placement {
                assert_eq!(part.start, at, "envelope pieces are in volume order");
                let from = (part.start - range.start) as usize;
                let end = part.end as usize;
                self.shelf.resize(self.shelf.len().max(end), 0);
                self.shelf[part.start as usize..end]
                    .copy_from_slice(&bytes[from..from + part.len() as usize]);
                self.shelved.write(*part, provenance);
            }
            at += placement.len();
        }
        assert_eq!(at, range.end, "locate accounts for every byte");
    }

    // Hand held bytes back until the tar places no more of them.
    fn settle(&mut self) {
        loop {
            let mut changed = false;
            for (range, provenance, bytes) in std::mem::take(&mut self.held) {
                let mut placements = Vec::new();
                self.tar.locate(VolumeIndex(0), range, &mut placements);
                if placements
                    .iter()
                    .all(|placement| matches!(placement, Placement::Held { .. }))
                {
                    self.held.push((range, provenance, bytes));
                } else {
                    changed = true;
                    self.push(range, provenance, bytes);
                }
            }
            if !changed {
                break;
            }
        }
    }

    fn pieces(&self, frame: usize) -> Vec<ByteRange> {
        let length = self.volume.len() as u64;
        (0..length)
            .step_by(frame)
            .map(|start| ByteRange::new(start, (start + frame as u64).min(length)))
            .collect()
    }

    fn close(&mut self) {
        let mut out = Vec::new();
        self.tar.volume_closed(VolumeIndex(0), &mut out);
        self.apply(out);
    }

    fn whole(&mut self, frame: usize) {
        for piece in self.pieces(frame) {
            self.deliver(piece);
        }
        self.close();
    }

    fn apply(&mut self, out: Vec<Emit>) {
        for emit in out {
            match emit {
                Emit::Member {
                    member,
                    name,
                    length,
                } => {
                    assert_eq!(member.0, self.next, "members are announced in id order");
                    self.next += 1;
                    self.members.insert(
                        member.0,
                        Got {
                            name,
                            length,
                            ..Got::default()
                        },
                    );
                    self.coverage.insert(member.0, Coverage::new());
                }
                Emit::Bytes {
                    member,
                    offset,
                    bytes,
                    provenance,
                } => {
                    let got = self.members.get_mut(&member.0).expect("announced first");
                    let end = offset as usize + bytes.len();
                    assert!(
                        got.length.is_some_and(|length| end as u64 <= length),
                        "bytes within the member"
                    );
                    if got.bytes.len() < end {
                        got.bytes.resize(end, 0);
                    }
                    got.bytes[offset as usize..end].copy_from_slice(&bytes);
                    self.coverage
                        .get_mut(&member.0)
                        .unwrap()
                        .write(ByteRange::at(offset, bytes.len() as u64), provenance);
                }
                Emit::MemberClosed(member) => {
                    let got = self.members.get_mut(&member.0).expect("announced first");
                    assert!(!got.closed, "closed once");
                    let length = got.length.unwrap();
                    assert!(self.coverage[&member.0].covered(ByteRange::new(0, length)));
                    got.closed = true;
                }
                Emit::Retract(member) => {
                    self.members.remove(&member.0);
                    self.coverage.remove(&member.0);
                    self.next = self.next.min(member.0);
                    self.said.push(Emit::Retract(member));
                }
                other => self.said.push(other),
            }
        }
    }

    fn files(&self) -> Vec<(String, Vec<u8>)> {
        self.members
            .values()
            .map(|got| {
                assert!(got.closed, "{} closed", got.name);
                assert_eq!(got.length, Some(got.bytes.len() as u64), "{}", got.name);
                (got.name.clone(), got.bytes.clone())
            })
            .collect()
    }

    // The volume rebuilt from the members and the envelope put away.
    fn posted(&self) -> Option<Vec<u8>> {
        self.read_back(ByteRange::new(0, self.volume.len() as u64))
    }

    fn read_back(&self, range: ByteRange) -> Option<Vec<u8>> {
        let mut read = |placement: &Placement, into: &mut Vec<u8>| -> bool {
            match placement {
                Placement::Member { member, range } => {
                    let Some(got) = self.members.get(&member.0) else {
                        return false;
                    };
                    into.extend_from_slice(&got.bytes[range.start as usize..range.end as usize]);
                    true
                }
                Placement::Envelope { range, .. } => {
                    if !self.shelved.covered(*range) {
                        return false;
                    }
                    let shelved = &self.shelf[range.start as usize..range.end as usize];
                    // What the tar kept of it is the same.
                    if let Some(kept) = self.tar.envelope(0, *range) {
                        assert_eq!(kept, shelved);
                    }
                    into.extend_from_slice(shelved);
                    true
                }
                Placement::Held { .. } => false,
            }
        };
        let mut into = Vec::new();
        self.tar
            .posted(VolumeIndex(0), range, &mut read, &mut into)
            .then_some(into)
    }
}

fn clean(owner: &Owner) {
    assert!(owner.said.is_empty(), "unexpected {:?}", owner.said);
    assert!(owner.held.is_empty(), "nothing left held");
}

#[test]
fn every_dialect_streams_whole_in_frames_of_any_size() {
    let archive = mixed().bytes;
    for frame in [archive.len(), 4096, 1] {
        let mut owner = Owner::new(archive.clone());
        owner.whole(frame);
        clean(&owner);
        assert_eq!(owner.files(), mixed_files(), "frames of {frame}");
        assert_eq!(owner.posted().as_deref(), Some(archive.as_slice()));
    }
}

// A GNU sparse entry whose map runs on into an extension block, and a
// multi-volume continuation: neither is a file, so both stay envelope and
// the walk finds the regular entry behind them.
#[test]
fn sparse_and_continued_entries_are_not_extracted() {
    let mut writer = Writer::default();
    let mut sparse = header("holes.bin", "", 1_024, b'S', Dialect::Gnu);
    sparse[482] = 1;
    seal(&mut sparse);
    let mut extension = vec![0u8; BLOCK];
    extension[..12].copy_from_slice(b"00000004000\0");
    extension[12..24].copy_from_slice(b"00000002000\0");
    extension[504] = 0;
    extension.extend_from_slice(&payload(7, 1_024));
    writer.raw(sparse, &extension);
    writer.raw(
        header("part.bin", "", 600, b'M', Dialect::Gnu),
        &payload(8, 600),
    );
    writer.file("after.bin", &payload(9, 800));
    let archive = writer.finish().bytes;
    let mut owner = Owner::new(archive.clone());
    owner.whole(4096);
    clean(&owner);
    assert_eq!(
        owner.files(),
        vec![("after.bin".to_owned(), payload(9, 800))]
    );
    assert_eq!(owner.posted().as_deref(), Some(archive.as_slice()));
}

// A pax sparse entry is a regular header behind pax records carrying GNU's
// sparse keys: its data is packed extents, in the 1.0 format behind a map
// its size counts. Neither shape is a file: both stay envelope and the walk
// finds the regular entry behind them.
#[test]
fn pax_sparse_entries_are_not_extracted() {
    let mut writer = Writer::default();
    // 0.1: the map in the records, the data the packed extents alone.
    let mut records = pax_record("GNU.sparse.size", "4096");
    records.extend(pax_record("GNU.sparse.numblocks", "2"));
    records.extend(pax_record("GNU.sparse.map", "0,512,2048,512"));
    records.extend(pax_record("path", "holes-0.1.bin"));
    writer.raw(
        header(
            "PaxHeaders/holes",
            "",
            records.len() as u64,
            b'x',
            Dialect::Ustar,
        ),
        &records,
    );
    writer.raw(
        header("holes-0.1.bin", "", 1_024, b'0', Dialect::Ustar),
        &payload(7, 1_024),
    );
    // 1.0: the map at the front of the data, padded to a block.
    let mut records = pax_record("GNU.sparse.major", "1");
    records.extend(pax_record("GNU.sparse.minor", "0"));
    records.extend(pax_record("GNU.sparse.name", "holes-1.0.bin"));
    records.extend(pax_record("GNU.sparse.realsize", "4096"));
    writer.raw(
        header(
            "PaxHeaders/holes",
            "",
            records.len() as u64,
            b'x',
            Dialect::Ustar,
        ),
        &records,
    );
    let mut data = b"2\n0\n512\n2048\n512\n".to_vec();
    data.resize(BLOCK, 0);
    data.extend_from_slice(&payload(8, 1_024));
    writer.raw(
        header(
            "GNUSparseFile.0/holes-1.0.bin",
            "",
            data.len() as u64,
            b'0',
            Dialect::Ustar,
        ),
        &data,
    );
    writer.file("after.bin", &payload(9, 800));
    let archive = writer.finish().bytes;
    for frame in [archive.len(), 4096, 1] {
        let mut owner = Owner::new(archive.clone());
        owner.whole(frame);
        clean(&owner);
        assert_eq!(
            owner.files(),
            vec![("after.bin".to_owned(), payload(9, 800))],
            "frames of {frame}"
        );
        assert_eq!(owner.posted().as_deref(), Some(archive.as_slice()));
    }
}

#[test]
fn bytes_that_arrive_before_their_headers_are_held_until_the_walk_reaches_them() {
    let archive = mixed().bytes;
    let mut owner = Owner::new(archive.clone());
    let mut pieces = owner.pieces(4096);
    pieces.reverse();
    // The front last but one, so most of the archive waits on it.
    let front = pieces.pop().unwrap();
    for piece in pieces {
        owner.deliver(piece);
    }
    assert!(owner.members.is_empty());
    assert!(!owner.held.is_empty());
    owner.deliver(front);
    owner.close();
    clean(&owner);
    assert_eq!(owner.files(), mixed_files());
    assert_eq!(owner.posted().as_deref(), Some(archive.as_slice()));
}

// The header's own checksum speaks of the walk, not of the volume: the walk
// holds there, marks nothing, and reads on when a repair delivers the
// header again.
#[test]
fn a_header_whose_checksum_fails_holds_the_walk_until_it_is_repaired() {
    let writer = mixed();
    let at = writer.headers[2];
    let mut bad = writer.bytes.clone();
    bad[at + 3] ^= 0x20;
    let mut owner = Owner::new(writer.bytes.clone());
    let header = ByteRange::at(at as u64, BLOCK as u64);
    for piece in owner.pieces(4096) {
        let bytes = bad[piece.start as usize..piece.end as usize].to_vec();
        owner.deliver_as(piece, Provenance::Damaged, Some(&bytes));
    }
    owner.close();
    assert!(owner.said.is_empty(), "{:?}", owner.said);
    assert_eq!(owner.members.len(), 2, "only the entries before it");
    let repaired = writer.bytes[at..at + BLOCK].to_vec();
    owner.deliver_as(header, Provenance::Repaired, Some(&repaired));
    clean(&owner);
    assert_eq!(owner.files(), mixed_files());
}

#[test]
fn a_repair_of_a_header_already_read_retracts_from_that_entry_on() {
    let writer = mixed();
    // A wrong name that still sums right: the walk believes it.
    let at = writer.headers[2];
    let mut wrong = writer.bytes.clone();
    wrong[at + 1] = b'x';
    seal(&mut wrong[at..at + BLOCK]);
    let mut owner = Owner::new(wrong);
    owner.whole(4096);
    clean(&owner);
    assert_eq!(owner.members[&2].name, "deep/bxta.bin");
    let header = ByteRange::at(at as u64, BLOCK as u64);
    let repaired = writer.bytes[at..at + BLOCK].to_vec();
    owner.deliver_as(header, Provenance::Repaired, Some(&repaired));
    let retracted: Vec<u32> = owner
        .said
        .iter()
        .map(|emit| match emit {
            Emit::Retract(member) => member.0,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(
        retracted,
        (2..mixed_files().len() as u32).collect::<Vec<_>>()
    );
    assert_eq!(owner.members[&2].name, "deep/beta.bin");
    // The retracted members' data comes again, as the owner re-reads it.
    owner.said.clear();
    owner.volume = writer.bytes.clone();
    owner.whole(4096);
    clean(&owner);
    assert_eq!(owner.files(), mixed_files());
}

// The missing tail of a volume that ends inside an entry speaks of the walk,
// not of the volume: it marks nothing, and the archive is refused once
// nothing more will arrive.
#[test]
fn a_volume_that_closes_inside_an_entry_refuses_the_archive_once_quiet() {
    let writer = mixed();
    let data = writer.data[2];
    let cut = data + 1_234;
    let mut owner = Owner::new(writer.bytes[..cut].to_vec());
    owner.whole(4096);
    assert!(owner.said.is_empty(), "{:?}", owner.said);
    let beta = &owner.members[&2];
    assert_eq!(beta.name, "deep/beta.bin");
    assert!(!beta.closed);
    assert!(owner.members[&0].closed);
    let mut out = Vec::new();
    owner.tar.quiet(&Quiet(Vec::new()), &mut out);
    assert_eq!(out, [Emit::Refuse(Why::Unrepairable)]);
}

#[test]
fn an_archive_that_ends_at_an_entry_boundary_without_its_end_blocks_is_whole() {
    let mut writer = Writer::default();
    writer.file("alpha.bin", &payload(1, 1_000));
    writer.file("beta.bin", &payload(2, 512));
    let mut owner = Owner::new(writer.bytes.clone());
    owner.whole(1000);
    clean(&owner);
    assert_eq!(owner.files().len(), 2);
}

#[test]
fn a_header_that_will_never_arrive_refuses_the_archive() {
    let writer = mixed();
    let at = writer.headers[3] as u64;
    let mut owner = Owner::new(writer.bytes.clone());
    owner.deliver(ByteRange::new(0, at));
    let mut out = Vec::new();
    owner
        .tar
        .volume_lost(VolumeIndex(0), ByteRange::at(at, 100), &mut out);
    assert_eq!(out, [Emit::Refuse(Why::Unrepairable)]);
}

// A loss told again, as a quiet job tells every loss each time it settles,
// is the one the archive holds: it is held once.
#[test]
fn a_loss_told_again_is_held_once() {
    let writer = mixed();
    let at = writer.data[2] as u64;
    let mut owner = Owner::new(writer.bytes.clone());
    owner.deliver(ByteRange::new(0, at));
    let mut out = Vec::new();
    owner
        .tar
        .volume_lost(VolumeIndex(0), ByteRange::at(at, 100), &mut out);
    owner
        .tar
        .volume_lost(VolumeIndex(0), ByteRange::at(at, 100), &mut out);
    owner
        .tar
        .volume_lost(VolumeIndex(0), ByteRange::at(at + 20, 50), &mut out);
    assert_eq!(
        Vec::from(owner.tar.lost.clone()),
        vec![ByteRange::at(at, 100)]
    );
    assert!(out.is_empty());
}

#[test]
fn a_members_bytes_lie_where_its_entry_put_them() {
    let writer = mixed();
    let mut owner = Owner::new(writer.bytes.clone());
    owner.whole(writer.bytes.len());
    let mut extents = Vec::new();
    owner.tar.extent(
        weaver_graph::MemberId(2),
        ByteRange::new(100, 200),
        &mut extents,
    );
    let data = writer.data[2] as u64;
    assert_eq!(
        extents,
        [weaver_graph::Extent {
            volume: VolumeIndex(0),
            range: ByteRange::new(data + 100, data + 200)
        }]
    );
    assert!(owner.tar.reads_in_order());
}

// A member's bytes are raw runs of the archive, so a seek into a member the
// walk has not reached is not located yet, the same seek once its header is
// read lies where the entry put it, and only a range past the entry's data
// is never located.
#[test]
fn a_seek_into_a_member_the_walk_has_not_reached_is_located_once_it_has() {
    let writer = mixed();
    let mut owner = Owner::new(writer.bytes.clone());
    owner.deliver(ByteRange::new(0, writer.headers[2] as u64));
    let beta = MemberId(2);
    let mut extents = Vec::new();
    assert_eq!(
        owner
            .tar
            .extent(beta, ByteRange::new(100, 200), &mut extents),
        Located::NotYet
    );
    assert!(extents.is_empty());
    owner.whole(4096);
    clean(&owner);
    let data = writer.data[2] as u64;
    assert_eq!(
        owner
            .tar
            .extent(beta, ByteRange::new(100, 200), &mut extents),
        Located::Whole
    );
    assert_eq!(
        extents,
        [Extent {
            volume: VolumeIndex(0),
            range: ByteRange::new(data + 100, data + 200)
        }]
    );
    extents.clear();
    assert_eq!(
        owner
            .tar
            .extent(beta, ByteRange::new(5_000, 5_100), &mut extents),
        Located::Never
    );
    assert!(extents.is_empty());
}

// An archive under a compressed stream is the stream's decoded member, and a
// decoded member never lies in the volumes.
#[test]
fn a_seek_under_a_compressed_stream_is_unseekable() {
    let stream = crate::stream::GzipStream::new();
    let mut extents = Vec::new();
    assert_eq!(
        stream.extent(MemberId(0), ByteRange::new(0, 100), &mut extents),
        Located::Never
    );
    assert!(extents.is_empty());
}

// An empty file and the two end blocks, its volume said to run on to a
// length nothing posted reaches, whether that length is said before or after
// the bytes: the archive ends whole, and the tar holds no more than arrived.
#[test]
fn a_stated_length_far_past_the_end_blocks_holds_only_the_bytes_that_arrived() {
    let mut writer = Writer::default();
    writer.file("empty.bin", &[]);
    writer.bytes.resize(writer.bytes.len() + 2 * BLOCK, 0);
    let archive = writer.bytes;
    let delivered = archive.len();
    for stated in [u64::MAX, 500 << 30] {
        for before in [true, false] {
            for frame in [delivered, BLOCK, 1] {
                let mut owner = Owner::new(archive.clone());
                let mut out = Vec::new();
                if before {
                    owner.tar.sized(VolumeIndex(0), stated, &mut out);
                }
                owner.whole(frame);
                if !before {
                    owner.tar.sized(VolumeIndex(0), stated, &mut out);
                }
                owner.apply(out);
                clean(&owner);
                assert_eq!(owner.files(), [("empty.bin".to_string(), Vec::new())]);
                assert_eq!(owner.posted().as_deref(), Some(archive.as_slice()));
                let (held, allocated) = owner.tar.kept.held();
                assert_eq!(held, delivered, "{stated} {before} {frame}");
                assert!(allocated <= 2 * delivered, "{allocated} {stated} {frame}");
            }
        }
    }
}

// Zeros far past the record GNU tar pads to, and bytes that are not zero
// after the end blocks, are envelope the owner puts away: the volume reads
// back whole, and the tar holds the header, the padding and the end blocks.
#[test]
fn long_zero_padding_and_bytes_after_the_end_blocks_are_not_kept() {
    let mut zeros = Writer::default();
    zeros.file("alpha.bin", &payload(1, 1_000));
    let mut zeros = zeros.finish();
    zeros.bytes.resize(zeros.bytes.len() + (4 << 20), 0);
    let mut trailing = Writer::default();
    trailing.file("alpha.bin", &payload(1, 1_000));
    let mut trailing = trailing.finish();
    trailing.bytes.extend_from_slice(&payload(7, 70_000));
    for archive in [zeros.bytes, trailing.bytes] {
        for frame in [archive.len(), 65_536, 4_096] {
            let mut owner = Owner::new(archive.clone());
            owner.whole(frame);
            clean(&owner);
            assert_eq!(
                owner.files(),
                [("alpha.bin".to_string(), payload(1, 1_000))]
            );
            assert_eq!(owner.posted().as_deref(), Some(archive.as_slice()));
            let (held, allocated) = owner.tar.kept.held();
            assert_eq!(held, BLOCK + 24 + 2 * BLOCK, "frames of {frame}");
            assert!(allocated <= 2 * held, "{allocated} frames of {frame}");
        }
    }
}

// The end blocks in the first article, a volume said to be 8 GiB, and an
// article near its end: the tar holds what the walk read, and not the
// distance between, whether the length is said before the bytes or after.
#[test]
fn an_article_far_past_the_end_blocks_costs_nothing_to_hold() {
    const LENGTH: u64 = 8 << 30;
    let mut writer = Writer::default();
    writer.file("alpha.bin", &payload(1, 1_000));
    let archive = writer.finish().bytes;
    for before in [true, false] {
        let mut tar = Tar::new();
        let mut out = Vec::new();
        if before {
            tar.sized(VolumeIndex(0), LENGTH, &mut out);
        }
        let far = payload(8, 1_024);
        for (offset, bytes) in [(0, &archive), (LENGTH - 2_048, &far)] {
            if offset > 0 && !before {
                tar.sized(VolumeIndex(0), LENGTH, &mut out);
            }
            tar.deliver(
                Delivery {
                    volume: VolumeIndex(0),
                    offset,
                    bytes: &weaver_graph::Evidenced::from(bytes.clone()),
                    provenance: Provenance::Fresh,
                },
                &mut |_, _| false,
                &mut out,
            );
        }
        assert!(
            matches!(out.last(), Some(Emit::MemberClosed(MemberId(0)))),
            "{out:?}"
        );
        assert!(tar.end.is_some());
        let mut placements = Vec::new();
        let range = ByteRange::at(LENGTH - 2_048, 1_024);
        tar.locate(VolumeIndex(0), range, &mut placements);
        assert_eq!(placements, [Placement::Envelope { envelope: 0, range }]);
        let (held, allocated) = tar.kept.held();
        assert_eq!(held, BLOCK + 24 + 2 * BLOCK);
        assert!(allocated < 1 << 20, "{allocated}");
        tar.quiet(&Quiet(Vec::new()), &mut Vec::new());
        assert!(!tar.gone);
    }
}

// Two zero blocks where an entry's header should be end the walk there. When
// a repair brings the header back, the bytes past it come again, and every
// entry behind it streams: also when the tar was checkpointed in between.
#[test]
fn a_repair_that_undoes_the_end_blocks_reads_the_entries_behind_them() {
    let mut writer = Writer::default();
    writer.file("alpha.bin", &payload(1, 1_000));
    let mut beta = vec![0u8; 700];
    beta.extend(payload(2, 3_000));
    writer.file("beta.bin", &beta);
    writer.file("gamma.bin", &payload(3, 900));
    let at = writer.headers[1];
    let writer = writer.finish();
    let mut damaged = writer.bytes.clone();
    damaged[at..at + BLOCK].fill(0);
    let mut owner = Owner::new(damaged);
    owner.whole(4_096);
    clean(&owner);
    assert_eq!(owner.members.len(), 1);
    assert_eq!(owner.asked, 0);

    let repaired = writer.bytes[at..at + BLOCK].to_vec();
    // What the tar says of the repair before the bytes past the end come.
    {
        let mut tar: Tar = owner.tar.facts().read(weaver_graph::Kind::Tar).unwrap();
        let mut out = Vec::new();
        tar.deliver(
            Delivery {
                volume: VolumeIndex(0),
                offset: at as u64,
                bytes: &weaver_graph::Evidenced::from(repaired.clone()),
                provenance: Provenance::Repaired,
            },
            &mut |_, _| false,
            &mut out,
        );
        let past = ByteRange::new((at + BLOCK) as u64, writer.bytes.len() as u64);
        assert_eq!(
            out,
            [Emit::Again {
                volume: VolumeIndex(0),
                range: past
            }]
        );
        let mut restored: Tar = tar.facts().read(weaver_graph::Kind::Tar).unwrap();
        let mut again = Vec::new();
        restored.restored(&mut again);
        assert_eq!(again, out);
        // Unanswered, the archive is not taken for whole.
        let mut quiet = Vec::new();
        restored.quiet(&Quiet(Vec::new()), &mut quiet);
        assert_eq!(quiet, [Emit::Refuse(Why::Unrepairable)]);
    }

    let header = ByteRange::at(at as u64, BLOCK as u64);
    owner.deliver_as(header, Provenance::Repaired, Some(&repaired));
    clean(&owner);
    assert_eq!(owner.asked, 1);
    assert_eq!(
        owner.files(),
        [
            ("alpha.bin".to_string(), payload(1, 1_000)),
            ("beta.bin".to_string(), beta),
            ("gamma.bin".to_string(), payload(3, 900)),
        ]
    );
    assert_eq!(owner.posted().as_deref(), Some(writer.bytes.as_slice()));
    let mut out = Vec::new();
    owner.tar.quiet(&Quiet(Vec::new()), &mut out);
    assert!(out.is_empty(), "{out:?}");
}

// A GNU sparse entry whose packed data is just over the 1 MiB an
// entry that is not a file may keep refuses the archive once, cleanly; at
// exactly 1 MiB it is envelope and the file behind it streams.
#[test]
fn a_sparse_entry_just_past_the_envelope_limit_refuses_once() {
    for (size, refused) in [(1usize << 20, false), ((1 << 20) + 1, true)] {
        let mut writer = Writer::default();
        writer.raw(
            header("holes.bin", "", size as u64, b'S', Dialect::Gnu),
            &payload(7, size),
        );
        writer.file("after.bin", &payload(9, 800));
        let archive = writer.finish().bytes;
        let mut owner = Owner::new(archive.clone());
        owner.whole(64 * 1024);
        if refused {
            assert_eq!(owner.said, [Emit::Refuse(Why::Unsupported)], "{size}");
        } else {
            clean(&owner);
            assert_eq!(
                owner.files(),
                vec![("after.bin".to_owned(), payload(9, 800))]
            );
            assert_eq!(owner.posted().as_deref(), Some(archive.as_slice()));
        }
    }
}

// A size in the base-256 form, which says any `u64`.
fn sized_wide(name: &str, size: u64, typeflag: u8) -> Vec<u8> {
    let mut wide = header(name, "", 0, typeflag, Dialect::Gnu);
    wide[124..136].fill(0);
    wide[124] = 0x80;
    wide[128..136].copy_from_slice(&size.to_be_bytes());
    seal(&mut wide);
    wide
}

// An entry whose size, or whose padding, or whose next header lies past what
// a position can say is refused as an unreadable size is.
#[test]
fn an_entry_sized_past_any_position_is_refused() {
    for (size, typeflag, announced) in [
        (u64::MAX, b'0', false),
        // The data ends in reach, and its padding does not.
        (u64::MAX - 512, b'0', false),
        // Data and padding end in reach, and no header fits after them.
        (u64::MAX - 1_023, b'0', true),
        (u64::MAX, b'S', false),
        (u64::MAX, b'x', false),
        (u64::MAX, b'5', false),
    ] {
        let mut writer = Writer::default();
        writer.raw(sized_wide("vast.bin", size, typeflag), &payload(1, 600));
        let mut owner = Owner::new(writer.finish().bytes);
        owner.whole(4096);
        assert_eq!(
            owner.said,
            [Emit::Refuse(Why::Unsupported)],
            "{size} {typeflag}"
        );
        assert_eq!(owner.members.is_empty(), !announced, "{size} {typeflag}");
    }
}

// Headers read at the last positions there are: one that does not fit there,
// and each kind whose next block does not.
#[test]
fn a_header_whose_next_block_lies_past_any_position_is_unsupported() {
    let last = u64::MAX - 1_023;
    let mut sparse = header("holes.bin", "", 0, b'S', Dialect::Gnu);
    sparse[482] = 1;
    seal(&mut sparse);
    for block in [
        vec![0; BLOCK],
        header("PaxHeaders/x", "", 10, b'x', Dialect::Ustar),
        sparse,
    ] {
        let mut kept = crate::kept::Kept::default();
        let range = ByteRange::at(last, BLOCK as u64);
        kept.want(range);
        kept.absorb(range, &block, Provenance::Fresh);
        assert!(matches!(
            super::header::read(&kept, last, &mut None),
            super::header::Read::Unsupported
        ));
        assert!(matches!(
            super::header::read(&kept, last + BLOCK as u64, &mut None),
            super::header::Read::Unsupported
        ));
        assert!(!super::header::is_zero_block(&kept, last + BLOCK as u64));
    }
}

// A name set behind a long chain of extension headers, each delivered on its
// own and then all in one delivery: every header block is looked at a fixed
// number of times however many stand before it, and the name still holds.
#[test]
fn a_chain_of_extension_headers_is_read_once() {
    const CHAIN: usize = 2_000;
    for piece in [BLOCK, usize::MAX] {
        let mut writer = Writer::default();
        let named = pax_record("path", "named.bin");
        writer.raw(
            header("PaxHeaders/x", "", named.len() as u64, b'x', Dialect::Ustar),
            &named,
        );
        for _ in 0..CHAIN {
            writer.raw(header("PaxHeaders/g", "", 0, b'g', Dialect::Ustar), &[]);
        }
        writer.file("short.bin", &payload(3, 100));
        let mut owner = Owner::new(writer.finish().bytes);
        let (looked, compared) = (
            super::header::looked::count(),
            crate::kept::compared::count(),
        );
        owner.whole(piece.min(owner.volume.len()));
        let looked = super::header::looked::count() - looked;
        let compared = crate::kept::compared::count() - compared;
        assert_eq!(owner.members[&0].name, "named.bin");
        assert!(
            looked < 6 * CHAIN,
            "{piece}: {looked} header blocks looked at"
        );
        let length = owner.volume.len() as u64;
        assert!(
            compared < 4 * length,
            "{piece}: {compared} bytes of {length}"
        );
    }
}

// A repair of a header the chain was read past is seen: the chain is read
// again from the entry's start.
#[test]
fn a_repaired_extension_header_is_read_again() {
    let mut writer = Writer::default();
    writer.pax("right.bin", &payload(3, 100));
    let volume = writer.finish().bytes;
    let mut wrong = volume.clone();
    let record = volume
        .windows(5)
        .position(|window| window == b"right")
        .unwrap();
    wrong[record..record + 5].copy_from_slice(b"wrong");
    let mut owner = Owner::new(volume);
    let chain = ByteRange::new(0, 2 * BLOCK as u64);
    owner.deliver_as(chain, Provenance::Damaged, Some(&wrong[..2 * BLOCK]));
    owner.deliver_as(chain, Provenance::Repaired, None);
    owner.whole(4096);
    assert_eq!(owner.members[&0].name, "right.bin");
}

// Many empty entries in one delivery, none of them a file: what was kept for
// those before is not held against the delivery again for each one after.
#[test]
fn skipped_entries_in_one_delivery_cost_their_own_bytes() {
    const ENTRIES: usize = 2_000;
    let mut writer = Writer::default();
    for _ in 0..ENTRIES {
        writer.raw(header("gone", "", 0, b'2', Dialect::Ustar), &[]);
    }
    writer.file("kept.bin", &payload(3, 100));
    let mut owner = Owner::new(writer.finish().bytes);
    let compared = crate::kept::compared::count();
    owner.whole(owner.volume.len());
    let compared = crate::kept::compared::count() - compared;
    assert_eq!(owner.members[&0].name, "kept.bin");
    let length = owner.volume.len() as u64;
    assert!(compared < 4 * length, "{compared} bytes of {length}");
}

// What a tar granted `budget` says of a volume, besides its members.
fn said_within(volume: Vec<u8>, budget: weaver_graph::Budget) -> Vec<Emit> {
    let mut owner = Owner::new(volume);
    owner.tar = std::mem::take(&mut owner.tar).within(budget);
    owner.deliver(ByteRange::new(0, owner.volume.len() as u64));
    owner.said
}

fn refused(said: &[Emit]) -> Option<Why> {
    said.iter().find_map(|emit| match emit {
        Emit::Refuse(why) => Some(*why),
        _ => None,
    })
}

// Links are no members, and count as the entries they are.
fn links(count: usize) -> Vec<u8> {
    let mut writer = Writer::default();
    for index in 0..count {
        let name = format!("link{index}");
        writer.entry(header(&name, "", 0, b'2', Dialect::Ustar), &[]);
    }
    writer.finish().bytes
}

#[test]
fn a_tar_of_more_entries_than_allowed_is_refused() {
    let allowed = |limit| weaver_graph::Budget {
        entries: Some(limit),
        ..Default::default()
    };
    assert_eq!(refused(&said_within(links(6), allowed(6))), None);
    assert_eq!(
        refused(&said_within(links(6), allowed(5))),
        Some(Why::TooMany {
            entries: 6,
            limit: 5
        })
    );
}

// What its headers and the extensions ahead of them take is no part of the
// memory granted to decode with.
#[test]
fn a_tar_is_read_whatever_memory_is_granted() {
    let mut chained = Writer::default();
    for _ in 0..8 {
        let long = vec![b'y'; 4 * BLOCK];
        chained.raw(
            header("././@LongLink", "", long.len() as u64, b'L', Dialect::Gnu),
            &long,
        );
    }
    chained.file("last.bin", &payload(1, 100));
    let chained = chained.finish().bytes;
    let granted = weaver_graph::Budget {
        memory_bytes: Some(1),
        ..Default::default()
    };
    for volume in [links(40), chained] {
        let said = said_within(volume, granted.clone());
        assert_eq!(refused(&said), None);
    }
}

// An entry read whole stands as one stretch of header that came one way and
// one run of its member: nothing but bytes that come apart makes a map.
#[test]
fn an_entry_read_whole_is_held_without_a_map() {
    let mut writer = Writer::default();
    for index in 0..40 {
        writer.file(&format!("ember{index}.bin"), b"ember");
    }
    let writer = writer.finish();
    let maps = |owner: &Owner| {
        let members = owner.tar.members.iter();
        let mapped = members.filter(|member| member.coverage.mapped()).count();
        (owner.tar.kept.mapped(), mapped)
    };
    let mut owner = Owner::new(writer.bytes.clone());
    owner.whole(writer.bytes.len());
    assert_eq!(owner.members.len(), 40);
    assert!(owner.tar.members.iter().all(|member| member.closed));
    assert_eq!(maps(&owner), (0, 0));
    // The first member's bytes with their middle last.
    let (data, end) = (writer.data[0] as u64, writer.bytes.len() as u64);
    let mut owner = Owner::new(writer.bytes);
    for part in [0..data + 1, data + 2..end, data + 1..data + 2] {
        owner.deliver(ByteRange::new(part.start, part.end));
    }
    owner.close();
    assert_eq!(owner.members.len(), 40);
    assert_eq!(maps(&owner).1, 1);
}
