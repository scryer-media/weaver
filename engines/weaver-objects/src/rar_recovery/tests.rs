// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_graph::Provenance;

use super::*;
use crate::grid::crc32;
use crate::testing::{Job, payload};

const OWN: ObjectId = ObjectId(9);

// A RAR5 recovery volume's header and no parity, so no volume a restore can
// use: the counts, its row, and a table of the data volumes' sizes when
// `sizes` names them, each with the CRC32 of the volume `data` makes at that
// size.
fn rev5(data: u16, rec: u16, row: u16, sizes: &[u64]) -> Vec<u8> {
    let mut raw = vec![1u8];
    raw.extend_from_slice(&data.to_le_bytes());
    raw.extend_from_slice(&rec.to_le_bytes());
    raw.extend_from_slice(&row.to_le_bytes());
    raw.extend_from_slice(&0u32.to_le_bytes());
    for size in sizes {
        raw.extend_from_slice(&size.to_le_bytes());
        raw.extend_from_slice(&crc32(&payload(5, *size as usize)).to_le_bytes());
    }
    let size = (raw.len() as u32).to_le_bytes();
    let mut rev = REV5_SIGN.to_vec();
    rev.extend_from_slice(&crc32(&[size.as_slice(), raw.as_slice()].concat()).to_le_bytes());
    rev.extend_from_slice(&size);
    rev.extend_from_slice(&raw);
    rev.extend_from_slice(&[0x5A; 40]);
    rev
}

// A RAR3 recovery volume as wide as its data volumes: parity, the footer in
// place of its last seven bytes.
fn rev3(data: u8, width: usize) -> Vec<u8> {
    let mut rev = payload(3, width - RAR3_FOOTER);
    rev.extend_from_slice(&[data - 1, 0, 0]);
    let crc = crc32(&rev);
    rev.extend_from_slice(&crc.to_le_bytes());
    rev
}

fn job() -> Job<RarRecovery> {
    Job::new(RarRecovery::new(OWN), OWN)
}

// A recovery volume as the tree hands one over: claimed, bound, sized,
// delivered in articles, closed.
fn rev(job: &mut Job<RarRecovery>, name: &str, bytes: &[u8]) -> Option<VolumeIndex> {
    let volume = arriving(job, name, bytes)?;
    job.object.volume_closed(volume, &mut Vec::new());
    Some(volume)
}

// A recovery volume every byte of which has arrived, not yet closed.
fn arriving(job: &mut Job<RarRecovery>, name: &str, bytes: &[u8]) -> Option<VolumeIndex> {
    let front = &bytes[..bytes.len().min(64)];
    let volume = match job.object.claim(name, (front).into(), None)[..] {
        [volume] => volume,
        [] if job.store.volumes.is_empty() => VolumeIndex(0),
        _ => return None,
    };
    let member = job.namespace.announce(name, Some(bytes.len() as u64));
    job.arrive(member, 0, bytes, Provenance::Fresh);
    job.namespace.bind(member, OWN);
    job.object.bound(volume, name, front, None);
    job.store.volumes.insert(volume, bytes.to_vec());
    let mut out = Vec::new();
    job.object.sized(volume, bytes.len() as u64, &mut out);
    for (at, piece) in bytes.chunks(16).enumerate() {
        job.object.deliver(
            Delivery {
                volume,
                offset: (at * 16) as u64,
                bytes: &weaver_graph::Evidenced::from(piece.to_vec()),
                provenance: Provenance::Fresh,
            },
            &mut |_, _| false,
            &mut out,
        );
    }
    Some(volume)
}

fn data(job: &mut Job<RarRecovery>, name: &str) -> MemberId {
    volume(job, name, &payload(5, 300))
}

// A data volume every byte of which arrived clean, closed.
fn volume(job: &mut Job<RarRecovery>, name: &str, bytes: &[u8]) -> MemberId {
    let member = job.member(name, bytes);
    job.namespace.get_mut(member).expect("announced").closed = true;
    member
}

fn bind(job: &mut Job<RarRecovery>) {
    job.object.bind(&mut job.namespace, &mut Vec::new());
}

fn ruled(job: &mut Job<RarRecovery>, outcome: RepairOutcome) {
    job.object.last = Some(Last {
        ruling: Ruling::Reached(outcome),
        judged: BTreeMap::new(),
    });
}

fn verdict(job: &Job<RarRecovery>, member: MemberId) -> Vec<SliceVerdict> {
    let mut verdicts = Vec::new();
    job.object.verdicts(member, &mut verdicts);
    verdicts
}

// A RAR 1.5 to 4.x header of `kind` and `flags` around `body`, under its
// CRC16.
fn rar4_block(kind: u8, flags: u16, body: &[u8]) -> Vec<u8> {
    let mut header = vec![0, 0, kind];
    header.extend_from_slice(&flags.to_le_bytes());
    header.extend_from_slice(&((7 + body.len()) as u16).to_le_bytes());
    header.extend_from_slice(body);
    let crc = (crc32(&header[2..]) & 0xffff) as u16;
    header[..2].copy_from_slice(&crc.to_le_bytes());
    header
}

// What a volume's end-of-archive header holds, by the RAR that wrote it.
#[derive(Clone, Copy)]
enum End {
    // RAR 3.0: nothing, so the volume ends in the header's own seven bytes.
    Bare,
    // RAR 3.1 to 3.3: the CRC32 of every byte before it, then seven zero
    // bytes kept for a recovery volume's footer.
    Reserved,
    // RAR 3.4 on: the volume's number between the two.
    Numbered(u16),
}

fn rar4_volume(part: &[u8], number: u16, last: bool) -> Vec<u8> {
    rar4_volume_ending(part, End::Numbered(number), last)
}

// A stored RAR 1.5 to 4.x volume of one member's `part`, every header under
// its CRC16.
fn rar4_volume_ending(part: &[u8], end: End, last: bool) -> Vec<u8> {
    let name = b"lantern.bin";
    let mut file = Vec::new();
    file.extend_from_slice(&(part.len() as u32).to_le_bytes());
    file.extend_from_slice(&(part.len() as u32).to_le_bytes());
    file.push(3);
    file.extend_from_slice(&crc32(part).to_le_bytes());
    file.extend_from_slice(&0u32.to_le_bytes());
    file.extend_from_slice(&[29, 0x30]);
    file.extend_from_slice(&(name.len() as u16).to_le_bytes());
    file.extend_from_slice(&0o644u32.to_le_bytes());
    file.extend_from_slice(name);
    let mut volume = b"Rar!\x1a\x07\x00".to_vec();
    // A volume, named by part.
    volume.extend(rar4_block(0x73, 0x0001 | 0x0010, &[0; 6]));
    volume.extend(rar4_block(0x74, 0x8000, &file));
    volume.extend_from_slice(part);
    let crc = crc32(&volume).to_le_bytes();
    let next = if last { 0x4000 } else { 0x4001 };
    volume.extend(match end {
        End::Bare => rar4_block(0x7b, next, &[]),
        End::Reserved => {
            let body = [&crc[..], &[0; RAR3_FOOTER]].concat();
            rar4_block(0x7b, 0x0002 | 0x0004 | next, &body)
        }
        End::Numbered(number) => {
            let body = [&crc[..], &number.to_le_bytes(), &[0; RAR3_FOOTER]].concat();
            rar4_block(0x7b, 0x0002 | 0x0004 | 0x0008 | next, &body)
        }
    });
    volume
}

// Four RAR 3.0 volumes, the last short of the others.
fn rar30_volumes() -> Vec<Vec<u8>> {
    (0..4)
        .map(|at| {
            let part = payload(at + 1, if at == 3 { 90 } else { 200 });
            rar4_volume_ending(&part, End::Bare, at == 3)
        })
        .collect()
}

fn rar30_name(place: usize) -> String {
    format!("lantern.part4_2_{place}.rev")
}

// The two recovery volumes RAR 3.0 writes beside `volumes`: parity from the
// first byte to the last. Each column of bytes is divided by the generator
// (x + 2)(x + 4) = x^2 + 6x + 8 over GF(2^8) under 0x11d, and the remainder is
// the column's two parity bytes, the high one first.
fn rar30_revs(volumes: &[Vec<u8>]) -> [Vec<u8>; 2] {
    let double = |byte: u8| (byte << 1) ^ if byte & 0x80 != 0 { 0x1d } else { 0 };
    let width = volumes.iter().map(Vec::len).max().unwrap_or(0);
    let mut revs = [Vec::new(), Vec::new()];
    for at in 0..width {
        let (mut high, mut low) = (0, 0);
        for volume in volumes {
            let by = volume.get(at).copied().unwrap_or(0) ^ high;
            let (two, four) = (double(by), double(double(by)));
            (high, low) = (low ^ four ^ two, double(four));
        }
        revs[0].push(high);
        revs[1].push(low);
    }
    revs
}

// The one RAR3 recovery volume of `volumes`, which are as long as each
// other: the Reed-Solomon parity of each byte across them, which for one
// parity byte is the bytes folded by `x -> 2x` in GF(2^8) under 0x11d, the
// footer in place of the parity of the zeros every volume keeps for it.
fn rar3_rev(volumes: &[Vec<u8>]) -> Vec<u8> {
    let double = |byte: u8| (byte << 1) ^ if byte & 0x80 != 0 { 0x1d } else { 0 };
    let width = volumes[0].len();
    let mut rev: Vec<u8> = (0..width - RAR3_FOOTER)
        .map(|at| {
            volumes
                .iter()
                .fold(0, |parity, volume| double(volume[at] ^ parity))
        })
        .collect();
    rev.extend_from_slice(&[volumes.len() as u8 - 1, 0, 0]);
    let crc = crc32(&rev);
    rev.extend_from_slice(&crc.to_le_bytes());
    rev
}

fn rar4_volumes() -> Vec<Vec<u8>> {
    (0..3)
        .map(|at| rar4_volume(&payload(at + 1, 200), at as u16, at == 2))
        .collect()
}

fn rar4_name(at: usize) -> String {
    format!("lantern.part0{}.rar", at + 1)
}

// Three RAR4 data volumes, as long as each other, beside their one RAR3
// recovery volume.
fn rar4_set(job: &mut Job<RarRecovery>) -> Vec<MemberId> {
    let volumes = rar4_volumes();
    rev(job, "lantern.part1.rev", &rar3_rev(&volumes));
    volumes
        .iter()
        .enumerate()
        .map(|(at, bytes)| volume(job, &rar4_name(at), bytes))
        .collect()
}

// Every article of a member, cut as a post carries it, its CRC32 verified.
fn fed(job: &mut Job<RarRecovery>, member: MemberId) {
    let bytes = job.store.members[&member].clone();
    job.object
        .feed(member, &crate::testing::segments(0, &bytes, 64, 64, true));
}

#[test]
fn copies_of_a_recovery_row_cover_one_volume_even_across_deliveries() {
    let mut job = job();
    let first = rev5(3, 2, 3, &[300, 300, 120]);
    rev(&mut job, "lantern.part1.rev", &first).unwrap();
    let copy = arriving(&mut job, "lantern.part2.rev", &first).unwrap();
    assert_eq!(job.object.available(true), 1);
    job.object.volume_closed(copy, &mut Vec::new());
    assert_eq!(job.object.usable(), 1);
    let other = arriving(&mut job, "lantern.part3.rev", &rev5(3, 2, 4, &[])).unwrap();
    assert_eq!(job.object.available(true), 2);
    assert_eq!(job.object.usable(), 1);
    job.object.volume_closed(other, &mut Vec::new());
    assert_eq!(job.object.usable(), 2);
    assert!(job.object.revs.iter().all(|rev| rev.row.get().is_some()));

    let saved = rmp_serde::to_vec(&job.object).unwrap();
    let restored: RarRecovery = rmp_serde::from_slice(&saved).unwrap();
    assert!(restored.revs.iter().all(|rev| rev.row.get().is_none()));
    assert_eq!(restored.usable(), 2);
    assert!(restored.revs.iter().all(|rev| rev.row.get().is_some()));
    assert_eq!(saved, rmp_serde::to_vec(&restored).unwrap());
}

#[test]
fn a_rar5_header_reads_once_its_front_is_whole() {
    let bytes = rev5(3, 1, 3, &[300, 300, 120]);
    let Read::Short(needed) = header::rar5(&bytes[..10]) else {
        panic!("a sign alone is short");
    };
    assert_eq!(needed, 16);
    let Read::Short(needed) = header::rar5(&bytes[..16]) else {
        panic!("a prefix alone is short");
    };
    let Read::Header(read) = header::rar5(&bytes[..needed]) else {
        panic!("the whole header reads");
    };
    assert_eq!((read.data_count, read.rec_count), (3, 1));
    assert_eq!(read.sizes, vec![300, 300, 120]);
    let mut torn = bytes.clone();
    torn[17] ^= 1;
    assert!(matches!(header::rar5(&torn), Read::Not));
    assert!(matches!(header::rar5(b"Rar!\x1a\x07\x01\x00"), Read::Not));
}

// Bound on its sign alone, then handed the whole volume at once: the front
// learns the header's length partway through that delivery and takes the
// rest of the header from it, so the header reads however the bytes were cut.
#[test]
fn a_rar5_header_reads_from_one_delivery_past_a_front_bound_short() {
    let mut job = job();
    let bytes = rev5(3, 1, 3, &[300, 300, 120]);
    let volume = VolumeIndex(0);
    job.object
        .bound(volume, "silver.part1.rev", &bytes[..8], None);
    job.object.deliver(
        Delivery {
            volume,
            offset: 0,
            bytes: &weaver_graph::Evidenced::from(bytes.to_vec()),
            provenance: Provenance::Fresh,
        },
        &mut |_, _| false,
        &mut Vec::new(),
    );
    let read = job.object.header().expect("the header reads");
    assert_eq!(read.sizes, vec![300, 300, 120]);
}

// What states a RAR 3.0 recovery volume, and the count of data volumes it
// states of the set bound.
fn counted(object: &RarRecovery) -> Option<u32> {
    match object.revs[0].source(object.bound_stem().as_ref()) {
        Source::Name(Some(named)) => Some(named.data),
        Source::Name(None) | Source::Header | Source::Footer => None,
    }
}

#[test]
fn what_states_a_recovery_volume_follows_its_front_its_name_and_the_set_bound() {
    let mut job = job();
    let volume = rev(&mut job, "b713_2_1.rev", &payload(3, 200)).unwrap();
    assert_eq!(job.object.revs[0].source(None), Source::Name(None));

    // The set's name says where the count starts.
    data(&mut job, "b7.part1.rar");
    bind(&mut job);
    assert_eq!(job.object.bound_stem().as_deref(), Some("b7"));
    assert_eq!(counted(&job.object), Some(13));
    data(&mut job, "b71.part1.rar");
    bind(&mut job);
    assert_eq!(job.object.bound_stem().as_deref(), Some("b71"));
    assert_eq!(counted(&job.object), Some(3));

    job.object.renamed(volume, "b714_2_1.rev", &mut Vec::new());
    assert_eq!(counted(&job.object), Some(4));

    // A front still too short to tell is a header's to come.
    let mut rev = Rev {
        name: "b713_2_1.rev".to_owned(),
        ..Rev::new()
    };
    assert_eq!(rev.source(None), Source::Header);
    rev.take(0, &payload(3, 64), false);
    assert_eq!(rev.source(None), Source::Name(None));
}

#[test]
fn a_rar3_footer_gives_the_set_and_its_width() {
    let bytes = rev3(4, 250);
    let footer: [u8; RAR3_FOOTER] = *bytes[bytes.len() - RAR3_FOOTER..].as_array().unwrap();
    let read = header::rar3(&footer, bytes.len() as u64).expect("a footer");
    assert_eq!((read.data_count, read.rec_count), (4, 1));
    assert_eq!(read.sizes, vec![250; 4]);
}

#[test]
fn recovery_volumes_of_one_set_are_claimed_and_another_sets_are_not() {
    let mut job = job();
    let sizes = [300, 300, 300];
    assert_eq!(
        rev(&mut job, "lantern.part1.rev", &rev5(3, 2, 3, &sizes)),
        Some(VolumeIndex(0))
    );
    assert_eq!(
        rev(&mut job, "Lantern.part2.REV", &rev5(3, 2, 4, &[])),
        Some(VolumeIndex(1))
    );
    assert_eq!(
        rev(&mut job, "beacon.part1.rev", &rev5(3, 1, 3, &sizes)),
        None
    );
    assert_eq!(
        job.object
            .claim("lantern.part2.rar", (b"Rar!\x1a\x07\x01\x00").into(), None),
        Vec::<VolumeIndex>::new()
    );
}

#[test]
fn the_set_binds_by_its_naming_and_names_the_volumes_no_member_carries() {
    let mut job = job();
    rev(
        &mut job,
        "lantern.part1.rev",
        &rev5(4, 2, 4, &[300, 300, 300, 90]),
    );
    let first = data(&mut job, "lantern.part01.rar");
    let third = data(&mut job, "lantern.part03.rar");
    let stray = data(&mut job, "beacon.part02.rar");
    bind(&mut job);
    assert!(job.object.covers(first) && job.object.covers(third));
    assert!(!job.object.covers(stray));
    let mut absent = Vec::new();
    job.object.absent(&mut absent);
    assert_eq!(
        absent,
        vec![
            ("lantern.part02.rar".to_owned(), 300),
            ("lantern.part04.rar".to_owned(), 90)
        ]
    );
}

#[test]
fn rev_clean_is_revoked_when_bound_source_loses_coverage() {
    let mut job = job();
    rev(
        &mut job,
        "lantern.part1.rev",
        &rev5(3, 1, 3, &[300, 300, 300]),
    );
    let first = data(&mut job, "lantern.part01.rar");
    data(&mut job, "lantern.part02.rar");
    data(&mut job, "lantern.part03.rar");
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    bind(&mut job);
    assert_eq!(
        job.object.outcome(),
        Some(RepairOutcome::Clean),
        "stable input retains its proof"
    );
    job.namespace
        .get_mut(first)
        .unwrap()
        .coverage
        .write(ByteRange::new(32, 64), Provenance::Damaged);
    bind(&mut job);
    assert_eq!(
        job.object.outcome(),
        None,
        "same member IDs cannot preserve a proof after coverage loss"
    );
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 1
        }
    );
}

// A data volume whose grid went past its run bound, then fed again in
// order, is judged as a volume fed only in order is: the set rules alike,
// and reads back alike, whether the volume is whole or changed.
#[test]
fn a_volume_past_its_run_bound_fed_again_in_order_is_judged_as_any() {
    const SIZE: u64 = 9000;
    let whole = payload(5, SIZE as usize);
    let mut changed = whole.clone();
    changed[4000] ^= 0x5a;
    for bytes in [&whole, &changed] {
        let ruled = |dropped: bool| {
            let mut job = job();
            rev(
                &mut job,
                "lantern.part1.rev",
                &rev5(3, 1, 3, &[SIZE, SIZE, SIZE]),
            );
            let first = volume(&mut job, "lantern.part01.rar", bytes);
            volume(&mut job, "lantern.part02.rar", &whole);
            volume(&mut job, "lantern.part03.rar", &whole);
            bind(&mut job);
            if dropped {
                for at in 0..=4096 {
                    job.object.feed(
                        first,
                        &[Segment {
                            range: ByteRange::at(at * 2, 1),
                            crc32: 0,
                            verified: true,
                        }],
                    );
                }
                assert!(job.object.grid.dropped(first, WHOLE));
            }
            for member in job.object.bound.values().copied().collect::<Vec<_>>() {
                fed(&mut job, member);
            }
            let outcome = job
                .object
                .repair(&mut job.store, weaver_graph::Budget::default());
            (verdict(&job, first), outcome, job.store.reads)
        };
        assert_eq!(ruled(true), ruled(false));
    }
}

#[test]
fn a_set_rules_on_how_many_volumes_are_missing_against_its_recovery_volumes() {
    let mut job = job();
    rev(
        &mut job,
        "lantern.part1.rev",
        &rev5(3, 1, 3, &[300, 300, 300]),
    );
    for name in [
        "lantern.part01.rar",
        "lantern.part02.rar",
        "lantern.part03.rar",
    ] {
        data(&mut job, name);
    }
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );

    let mut job = self::job();
    rev(
        &mut job,
        "lantern.part1.rev",
        &rev5(3, 1, 3, &[300, 300, 300]),
    );
    let whole = data(&mut job, "lantern.part01.rar");
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 2,
            reachable: 1
        }
    );
    let mut verdicts = Vec::new();
    job.object.verdicts(whole, &mut verdicts);
    assert_eq!(verdicts, vec![SliceVerdict::Intact]);
}

// Every article of a RAR5 set's volumes came clean, but one volume was
// changed before it was posted: its CRC32 is not its table row's, so it is
// not whole, and the set rules a restore of it, which this namespace, keeping
// no files, cannot run.
#[test]
fn a_rar5_volume_that_arrived_whole_is_judged_by_its_table_row() {
    let mut job = job();
    rev(
        &mut job,
        "lantern.part1.rev",
        &rev5(3, 1, 3, &[300, 300, 300]),
    );
    let first = data(&mut job, "lantern.part01.rar");
    let changed = data(&mut job, "lantern.part02.rar");
    data(&mut job, "lantern.part03.rar");
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    assert!(job.store.reads > 0, "a clean set read its volumes back");

    job.store.members.get_mut(&changed).unwrap()[150] ^= 0x01;
    job.object.last = None;
    assert!(job.namespace.get(changed).unwrap().is_whole());
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 0
        }
    );
    assert_eq!(verdict(&job, changed), vec![SliceVerdict::Damaged]);
    assert_eq!(verdict(&job, first), vec![SliceVerdict::Intact]);
}

// The same for a RAR 1.5 to 4.x set, whose recovery volumes state no
// checksum of the data volumes: each volume is held to the CRC32 its own
// end-of-archive header states of the bytes before it.
#[test]
fn a_rar4_volume_that_arrived_whole_is_judged_by_its_end_header() {
    let mut job = job();
    let volumes = rar4_set(&mut job);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    assert!(job.store.reads > 0, "a clean set read its volumes back");

    let changed = volumes[1];
    let bytes = job.store.members.get_mut(&changed).unwrap();
    let inside = bytes.len() - 11 - 100;
    bytes[inside] ^= 0x01;
    job.object.last = None;
    assert!(job.namespace.get(changed).unwrap().is_whole());
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 1
        }
    );
    assert_eq!(verdict(&job, changed), vec![SliceVerdict::Damaged]);
    assert_eq!(verdict(&job, volumes[0]), vec![SliceVerdict::Intact]);
}

// A RAR4 volume whose headers do not hold, a CRC16 among them, is no more
// whole than one whose data changed.
#[test]
fn a_rar4_volume_whose_header_fails_its_crc16_is_not_whole() {
    let mut job = job();
    let volumes = rar4_set(&mut job);
    bind(&mut job);
    let changed = volumes[2];
    // The main header's reserved bytes, under its CRC16 only.
    job.store.members.get_mut(&changed).unwrap()[7 + 8] ^= 0x01;
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 1
        }
    );
    assert_eq!(verdict(&job, changed), vec![SliceVerdict::Damaged]);
}

// The header walk's verdict on `bytes`, read back with no fold to speak for
// them.
fn sound_rar4(bytes: &[u8]) -> Option<bool> {
    let mut read = |range: ByteRange, into: &mut Vec<u8>| {
        into.extend_from_slice(&bytes[range.start as usize..range.end as usize]);
        true
    };
    let mut buffer = Vec::new();
    check::Volume::new(&mut read, bytes.len() as u64, None, &mut buffer).sound_rar4()
}

// A RAR4 signature and main header, then a file header of `size` bytes with
// the LARGE flag stating `packed` as its packed size, then `tail` bytes.
fn rar4_large(size: usize, packed: u64, tail: usize) -> Vec<u8> {
    let mut body = vec![0; size - 7];
    body[..4].copy_from_slice(&(packed as u32).to_le_bytes());
    body[25..29].copy_from_slice(&((packed >> 32) as u32).to_le_bytes());
    let mut volume = b"Rar!\x1a\x07\x00".to_vec();
    volume.extend(rar4_block(0x73, 0, &[0; 6]));
    volume.extend(rar4_block(0x74, 0x0100, &body));
    volume.extend(vec![0; tail]);
    volume
}

// A file header whose size and packed size sum to exactly 2^64 names itself
// as the next header: the walk ends there instead of reading it forever.
#[test]
fn a_rar4_header_whose_sizes_sum_past_64_bits_to_itself_is_not_sound() {
    assert_eq!(
        sound_rar4(&rar4_large(36, 0xffff_ffff_ffff_ffdc, 0)),
        Some(false)
    );
}

// A sum that wraps to any other small span is refused the same way.
#[test]
fn a_rar4_header_whose_sizes_sum_past_64_bits_is_not_sound() {
    for span in [1, 7, 36] {
        let packed = 0u64.wrapping_sub(36).wrapping_add(span);
        assert_eq!(sound_rar4(&rar4_large(36, packed, 64)), Some(false));
    }
}

// A header past the next one's offset, by a sum that fits 64 bits only
// before it is added to where the header stands.
#[test]
fn a_rar4_header_whose_next_offset_passes_64_bits_is_not_sound() {
    assert_eq!(
        sound_rar4(&rar4_large(36, u64::MAX - 36 - 5, 0)),
        Some(false)
    );
}

// Any other header's data area, stated in 32 bits, that reaches past the
// volume's end.
#[test]
fn a_rar4_data_area_past_the_volume_is_not_sound() {
    let mut volume = b"Rar!\x1a\x07\x00".to_vec();
    volume.extend(rar4_block(0x73, 0, &[0; 6]));
    volume.extend(rar4_block(0x75, 0x8000, &u32::MAX.to_le_bytes()));
    volume.extend(vec![0; 64]);
    assert_eq!(sound_rar4(&volume), Some(false));
}

// A well-formed volume walks through to its end header as before, and one
// whose packed data changed does not hold to that header's CRC32.
#[test]
fn a_well_formed_rar4_volume_walks_to_its_end_header() {
    let mut volume = rar4_volume(&payload(1, 200), 0, true);
    assert_eq!(sound_rar4(&volume), Some(true));
    let inside = volume.len() - 11 - 100;
    volume[inside] ^= 0x01;
    assert_eq!(sound_rar4(&volume), Some(false));
    assert_eq!(sound_rar4(b"not a rar volume"), None);
}

// Every article of a RAR5 set's volumes arrived with its CRC32 verified: the
// articles' CRC32s, folded over each volume, are its table row's, and the
// set rules clean without reading a byte back.
#[test]
fn a_rar5_set_whose_articles_all_verified_rules_clean_reading_nothing_back() {
    let mut job = job();
    rev(
        &mut job,
        "lantern.part1.rev",
        &rev5(3, 1, 3, &[300, 300, 300]),
    );
    let members: Vec<MemberId> = (1..=3)
        .map(|at| data(&mut job, &format!("lantern.part0{at}.rar")))
        .collect();
    bind(&mut job);
    for member in &members {
        fed(&mut job, *member);
    }
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    assert_eq!((job.store.reads, job.store.read_bytes), (0, 0));

    // A volume changed before it was posted carries articles whose CRC32s
    // fold to another: refuted the same way, still unread.
    let mut job = self::job();
    rev(
        &mut job,
        "lantern.part1.rev",
        &rev5(3, 1, 3, &[300, 300, 300]),
    );
    let mut changed = payload(5, 300);
    changed[150] ^= 0x01;
    let members = [
        data(&mut job, "lantern.part01.rar"),
        volume(&mut job, "lantern.part02.rar", &changed),
        data(&mut job, "lantern.part03.rar"),
    ];
    bind(&mut job);
    for member in &members {
        fed(&mut job, *member);
    }
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 0
        }
    );
    assert_eq!(verdict(&job, members[1]), vec![SliceVerdict::Damaged]);
    assert_eq!((job.store.reads, job.store.read_bytes), (0, 0));
}

// The same for a RAR 1.5 to 4.x set: the fold proves the end header's CRC32
// through the few bytes from that header on, so only the headers are read.
#[test]
fn a_rar4_set_whose_articles_all_verified_reads_back_only_its_headers() {
    let mut job = job();
    let members = rar4_set(&mut job);
    bind(&mut job);
    for member in &members {
        fed(&mut job, *member);
    }
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    // Each volume's headers twice over at most: every byte but its member's.
    let headers = members.len() as u64 * (job.store.members[&members[0]].len() as u64 - 200);
    assert!(
        job.store.read_bytes <= 2 * headers,
        "read {} bytes back, the headers are {headers}",
        job.store.read_bytes
    );
}

// A volume whose bytes the grid holds no fold of is read back once: a set
// that came up short and rules again keeps what it judged of every volume.
#[test]
fn a_volume_read_back_once_is_not_read_again_when_the_set_rules_again() {
    let mut job = job();
    rev(&mut job, "lantern.part1.rev", &rev5(4, 2, 4, &[300; 4]));
    let proven = data(&mut job, "lantern.part01.rar");
    data(&mut job, "lantern.part02.rar");
    bind(&mut job);
    fed(&mut job, proven);
    let second = arriving(&mut job, "lantern.part2.rev", &rev5(4, 2, 5, &[]));
    let second = second.expect("claimed");
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    assert_eq!((job.store.reads, job.store.read_bytes), (1, 300));
    job.object.volume_closed(second, &mut Vec::new());
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 2,
            reachable: 0
        }
    );
    assert_eq!((job.store.reads, job.store.read_bytes), (1, 300));
}

// A RAR4 set one of whose volumes never arrived, in a namespace that keeps
// what a repair sets aside.
fn rar4_restore(job: &mut Job<RarRecovery>) -> (Vec<u8>, MemberId) {
    job.store.aside = Some(Vec::new());
    let volumes = rar4_volumes();
    rev(job, "lantern.part1.rev", &rar3_rev(&volumes));
    volume(job, &rar4_name(0), &volumes[0]);
    volume(job, &rar4_name(2), &volumes[2]);
    let lost = job
        .namespace
        .announce(&rar4_name(1), Some(volumes[1].len() as u64));
    job.namespace.get_mut(lost).expect("announced").closed = true;
    (volumes[1].clone(), lost)
}

// The restore rebuilds the volume, which is judged again from where it was
// set aside and, whole, kept. No other volume is copied: what is set aside
// is the one rebuilt.
#[test]
fn a_rebuilt_volume_is_judged_again_from_what_was_rebuilt() {
    let mut job = job();
    let (bytes, lost) = rar4_restore(&mut job);
    job.store.members.insert(lost, vec![0; bytes.len()]);
    job.store
        .holes
        .insert(lost, vec![ByteRange::new(0, bytes.len() as u64)]);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 1 }
    );
    assert_eq!(job.store.members[&lost], bytes);
    assert_eq!(verdict(&job, lost), vec![SliceVerdict::Intact]);
    let aside = job.store.aside.as_ref().expect("kept").len();
    assert_eq!(aside, rar3_rev(&rar4_volumes()).len());
    // Set aside, then taken by the member.
    assert_eq!(job.store.will_write, (aside + bytes.len()) as u64);
}

// The one absent volume of a RAR4 set beside `revs`, each by its name: what
// the repair came to, and whether the volume landed as it was written.
fn repaired_beside(revs: &[(&str, &[u8])]) -> (RepairOutcome, bool) {
    rebuilt_second(&rar4_volumes(), revs)
}

// The second of `volumes` absent, the others in, beside `revs`.
fn rebuilt_second(volumes: &[Vec<u8>], revs: &[(&str, &[u8])]) -> (RepairOutcome, bool) {
    let mut job = job();
    job.store.aside = Some(Vec::new());
    let lost = second_lost(&mut job, volumes, revs);
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    (outcome, job.store.members[&lost] == volumes[1])
}

// `revs` and every one of `volumes` but the second bound, the second a
// member none of which came.
fn second_lost(
    job: &mut Job<RarRecovery>,
    volumes: &[Vec<u8>],
    revs: &[(&str, &[u8])],
) -> MemberId {
    for (name, bytes) in revs {
        rev(job, name, bytes).expect("a volume of the set");
    }
    let length = volumes[1].len();
    let mut lost = None;
    for (at, bytes) in volumes.iter().enumerate() {
        if at != 1 {
            volume(job, &rar4_name(at), bytes);
            continue;
        }
        let member = job.namespace.announce(&rar4_name(at), Some(length as u64));
        job.namespace.get_mut(member).expect("announced").closed = true;
        lost = Some(member);
    }
    let lost = lost.expect("a second volume");
    job.store.members.insert(lost, vec![0; length]);
    job.store
        .holes
        .insert(lost, vec![ByteRange::new(0, length as u64)]);
    bind(job);
    lost
}

// Beside a set's own recovery volume, one whose footer counts another set:
// passed over when its CRC32 fails, and when it holds the two are no one set.
#[test]
fn a_recovery_volume_of_another_set_is_passed_over_only_when_it_is_torn() {
    let good = rar3_rev(&rar4_volumes());
    let footer = good.len() - RAR3_FOOTER;
    let mut torn = good.clone();
    torn[footer] += 1;
    let mut other = torn.clone();
    let crc = crc32(&other[..other.len() - 4]).to_le_bytes();
    let end = other.len() - 4;
    other[end..].copy_from_slice(&crc);
    let (first, second) = ("lantern.part1.rev", "lantern.part2.rev");
    assert_eq!(
        repaired_beside(&[(first, &good), (second, &torn)]),
        (RepairOutcome::Repaired { slices: 1 }, true)
    );
    let (outcome, landed) = repaired_beside(&[(first, &good), (second, &other)]);
    assert!(
        matches!(outcome, RepairOutcome::Impossible { .. }),
        "{outcome:?}"
    );
    assert!(!landed);
}

// The one RAR5 recovery volume of `volumes`: a header that numbers it after
// them, with each one's size and CRC32, and the Reed-Solomon parity of each
// 16-bit word across them, a volume's factor the inverse of its number
// folded with the recovery volume's in GF(2^16) under 0x1100b.
fn rar5_rev(volumes: &[Vec<u8>]) -> Vec<u8> {
    fn times(mut left: u32, mut right: u32) -> u32 {
        let mut product = 0;
        while right != 0 {
            if right & 1 != 0 {
                product ^= left;
            }
            left <<= 1;
            if left & 0x1_0000 != 0 {
                left ^= 0x1_100b;
            }
            right >>= 1;
        }
        product
    }
    // The element to the power 2^16 - 2.
    fn inverse(of: u32) -> u32 {
        let mut square = of;
        let mut inverse = 1;
        for _ in 1..16 {
            square = times(square, square);
            inverse = times(inverse, square);
        }
        inverse
    }
    let row = volumes.len() as u32;
    let width = volumes.iter().map(Vec::len).max().expect("a volume");
    let mut parity = Vec::new();
    for at in (0..width).step_by(2) {
        let word = volumes
            .iter()
            .zip(0u32..)
            .fold(0, |word, (volume, column)| {
                let byte = |at: usize| u32::from(volume.get(at).copied().unwrap_or(0));
                word ^ times(inverse(row ^ column), byte(at) | byte(at + 1) << 8)
            });
        parity.extend_from_slice(&(word as u16).to_le_bytes());
    }
    let mut raw = vec![1u8];
    raw.extend_from_slice(&(row as u16).to_le_bytes());
    raw.extend_from_slice(&1u16.to_le_bytes());
    raw.extend_from_slice(&(row as u16).to_le_bytes());
    raw.extend_from_slice(&crc32(&parity).to_le_bytes());
    for volume in volumes {
        raw.extend_from_slice(&(volume.len() as u64).to_le_bytes());
        raw.extend_from_slice(&crc32(volume).to_le_bytes());
    }
    let mut sized = (raw.len() as u32).to_le_bytes().to_vec();
    sized.extend_from_slice(&raw);
    let mut rev = REV5_SIGN.to_vec();
    rev.extend_from_slice(&crc32(&sized).to_le_bytes());
    rev.extend_from_slice(&sized);
    rev.extend_from_slice(&parity);
    rev
}

// Copies of one recovery volume, by its row or by its footer, under names of
// their own or one: the first that has the checksum it states is used,
// wherever it stands among them, and none that fails it counts.
#[test]
fn of_copies_of_a_recovery_volume_the_first_that_passes_its_checksum_is_used() {
    let rar3 = rar4_volumes();
    let rar5: Vec<Vec<u8>> = (0..3).map(|at| payload(at + 1, 300)).collect();
    let (first, second) = ("lantern.part1.rev", "lantern.part2.rev");
    let rebuilt = (RepairOutcome::Repaired { slices: 1 }, true);
    let not = (
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 0,
        },
        false,
    );
    for (volumes, good) in [(&rar3, rar3_rev(&rar3)), (&rar5, rar5_rev(&rar5))] {
        let mut torn = good.clone();
        let at = torn.len() - RAR3_FOOTER - 5;
        torn[at] ^= 0x40;
        let beside = |revs: &[(&str, &[u8])]| rebuilt_second(volumes, revs);
        assert_eq!(beside(&[(first, &good)]), rebuilt);
        for second in [first, second] {
            assert_eq!(beside(&[(first, &good), (second, &good)]), rebuilt);
            assert_eq!(beside(&[(first, &torn), (second, &good)]), rebuilt);
            assert_eq!(beside(&[(first, &good), (second, &torn)]), rebuilt);
            assert_eq!(beside(&[(first, &torn), (second, &torn)]), not);
        }
    }
}

// The two recovery volumes of `volumes`, each ending in a footer that states
// its place.
fn footed_revs(volumes: &[Vec<u8>]) -> [Vec<u8>; 2] {
    let mut position = 0;
    rar30_revs(volumes).map(|mut rev| {
        rev.truncate(rev.len() - RAR3_FOOTER);
        rev.extend_from_slice(&[volumes.len() as u8 - 1, 1, position]);
        position += 1;
        let crc = crc32(&rev);
        rev.extend_from_slice(&crc.to_le_bytes());
        rev
    })
}

fn repair(job: &mut Job<RarRecovery>) -> RepairOutcome {
    job.object
        .repair(&mut job.store, weaver_graph::Budget::default())
}

// Three RAR3 volumes, the ones at `lost` never come, beside the recovery
// volumes in hand.
fn footed_job(revs: &[&[u8]], lost: &[usize]) -> (Job<RarRecovery>, Vec<MemberId>) {
    let mut job = job();
    job.store.aside = Some(Vec::new());
    for (at, bytes) in revs.iter().enumerate() {
        rev(&mut job, &format!("lantern.part{}.rev", at + 1), bytes).expect("of the set");
    }
    let mut gone = Vec::new();
    for (at, bytes) in rar4_volumes().iter().enumerate() {
        if !lost.contains(&at) {
            volume(&mut job, &rar4_name(at), bytes);
            continue;
        }
        let length = bytes.len() as u64;
        let member = job.namespace.announce(&rar4_name(at), Some(length));
        job.namespace.get_mut(member).expect("announced").closed = true;
        job.store.members.insert(member, vec![0; bytes.len()]);
        job.store
            .holes
            .insert(member, vec![ByteRange::new(0, length)]);
        gone.push(member);
    }
    bind(&mut job);
    (job, gone)
}

// Two volumes are gone and two copies of one recovery volume are in hand:
// they count once, so the set waits for the other and is rebuilt with it.
#[test]
fn copies_of_a_rar3_recovery_volume_count_once_by_the_place_they_state() {
    let [one, two] = footed_revs(&rar4_volumes());
    let (mut job, gone) = footed_job(&[&one, &one], &[0, 2]);
    let other = arriving(&mut job, "lantern.part3.rev", &two).expect("of the set");
    assert_eq!(job.object.usable(), 1);
    assert_eq!(job.object.available(true), 2);
    assert_eq!(repair(&mut job), RepairOutcome::Waiting);
    assert!(wants(&job.object).contains(&Seek::recovery(
        other,
        ByteRange::new(0, u64::MAX),
        Weight::FIRST
    )));
    job.object.volume_closed(other, &mut Vec::new());
    assert_eq!(repair(&mut job), RepairOutcome::Repaired { slices: 2 });
    let volumes = rar4_volumes();
    assert!(job.store.members[&gone[0]] == volumes[0]);
    assert!(job.store.members[&gone[1]] == volumes[2]);
}

// A recovery volume that ends in no footer states no place, so it counts as
// one of its own until a restore finds nothing to use it for.
#[test]
fn a_rar3_recovery_volume_of_no_known_place_counts_as_its_own_until_a_restore_fails() {
    let [one, _] = footed_revs(&rar4_volumes());
    let mut blank = one.clone();
    let footer = blank.len() - RAR3_FOOTER;
    blank[footer..].fill(0xff);
    let (mut job, _) = footed_job(&[&one, &blank], &[0, 2]);
    assert_eq!(job.object.usable(), 2);
    assert_eq!(
        repair(&mut job),
        RepairOutcome::Impossible {
            damaged: 2,
            reachable: 1
        }
    );
    assert_eq!(job.object.usable(), 1);
}

// The recovery volume in hand is torn: the restore comes to nothing, the
// volume counts no more, and the set waits for the one still to come, a copy
// of it or another, which rebuilds the volume. Nothing of the finding is
// kept: a set restored from its facts counts the torn volume again, is due,
// and finds the same.
#[test]
fn a_torn_recovery_volume_is_set_aside_for_the_next_and_judged_again_after_a_restart() {
    let [one, two] = footed_revs(&rar4_volumes());
    let mut torn = one.clone();
    torn[60] ^= 0x40;
    for next in [&one, &two] {
        for restarted in [false, true] {
            let (mut job, gone) = footed_job(&[&torn], &[1]);
            let coming = arriving(&mut job, "lantern.part2.rev", next).expect("of the set");
            assert_eq!(job.object.usable(), 1);
            assert_eq!(repair(&mut job), RepairOutcome::Waiting);
            assert_eq!(job.object.usable(), 0);
            assert_eq!(job.object.outcome(), Some(RepairOutcome::Waiting));
            if restarted {
                let kept = rmp_serde::to_vec(&job.object).unwrap();
                job.object = rmp_serde::from_slice(&kept).unwrap();
                bind(&mut job);
                assert_eq!(job.object.usable(), 1);
                assert_eq!(job.object.outcome(), None);
                assert_eq!(repair(&mut job), RepairOutcome::Waiting);
                assert_eq!(job.object.usable(), 0);
            }
            assert!(wants(&job.object).contains(&Seek::recovery(
                coming,
                ByteRange::new(0, u64::MAX),
                Weight::FIRST
            )));
            job.object.volume_closed(coming, &mut Vec::new());
            assert_eq!(job.object.outcome(), None);
            assert_eq!(repair(&mut job), RepairOutcome::Repaired { slices: 1 });
            assert!(job.store.members[&gone[0]] == rar4_volumes()[1]);
        }
    }
}

// The first recovery volume's footer was torn before it was posted and counts
// five data volumes too many. It says nothing of the set: the others do.
#[test]
fn a_torn_footer_that_counts_too_many_volumes_does_not_describe_the_set() {
    let [one, two] = footed_revs(&rar4_volumes());
    let mut torn = one.clone();
    let footer = torn.len() - RAR3_FOOTER;
    torn[footer] += 5;
    for (revs, lost) in [
        (&[&torn[..], &two][..], &[1][..]),
        (&[&torn, &one, &two], &[0, 2]),
    ] {
        let (mut job, gone) = footed_job(revs, lost);
        let outcome = repair(&mut job);
        let slices = lost.len() as u64;
        assert_eq!(
            outcome,
            RepairOutcome::Repaired { slices },
            "{} bytes of the recovery volumes read",
            job.store.volume_read_bytes
        );
        for (at, member) in lost.iter().zip(&gone) {
            assert!(job.store.members[member] == rar4_volumes()[*at]);
        }
    }
}

// Footers that agree describe the set as they are: nothing of a recovery
// volume is read before the set is ruled short, and none is judged.
#[test]
fn footers_that_agree_are_not_read_to_count_the_set() {
    let [one, two] = footed_revs(&rar4_volumes());
    let (mut job, _) = footed_job(&[&one, &two], &[0, 1, 2]);
    assert_eq!(
        repair(&mut job),
        RepairOutcome::Impossible {
            damaged: 3,
            reachable: 2
        }
    );
    assert_eq!(job.store.volume_read_bytes, 0);
}

// Footers that disagree have each volume in hand judged once, though the set
// is ruled again on the same bytes.
#[test]
fn footers_that_disagree_are_judged_once() {
    let [one, two] = footed_revs(&rar4_volumes());
    let mut torn = one.clone();
    let footer = torn.len() - RAR3_FOOTER;
    torn[footer] += 5;
    let (mut job, _) = footed_job(&[&torn, &one, &two], &[0, 1, 2]);
    let short = RepairOutcome::Impossible {
        damaged: 3,
        reachable: 2,
    };
    assert_eq!(repair(&mut job), short);
    let read = job.store.volume_read_bytes;
    assert!(read > 0 && read <= (torn.len() + one.len() + two.len()) as u64);
    assert_eq!(repair(&mut job), short);
    assert_eq!(job.store.volume_read_bytes, read);
}

// While another recovery volume has yet to state the set, no volume that one
// footer alone counts is named; once every footer agrees, the missing one is.
#[test]
fn a_volume_one_footer_counts_is_named_only_once_the_others_are_read() {
    let [one, two] = footed_revs(&rar4_volumes());
    let mut job = job();
    rev(&mut job, "lantern.part1.rev", &one).expect("of the set");
    let front = &two[..64.min(two.len())];
    let [other] = job.object.claim("lantern.part2.rev", front.into(), None)[..] else {
        panic!("of the set");
    };
    job.object.bound(other, "lantern.part2.rev", front, None);
    for at in [0, 2] {
        volume(&mut job, &rar4_name(at), &rar4_volumes()[at]);
    }
    bind(&mut job);
    let named = |job: &Job<RarRecovery>| {
        let mut out = Vec::new();
        job.object.absent(&mut out);
        out.into_iter().map(|(name, _)| name).collect::<Vec<_>>()
    };
    assert_eq!(named(&job), Vec::<String>::new());
    job.object.sized(other, two.len() as u64, &mut Vec::new());
    job.object.deliver(
        Delivery {
            volume: other,
            offset: 0,
            bytes: &weaver_graph::Evidenced::from(two.clone()),
            provenance: Provenance::Fresh,
        },
        &mut |_, _| false,
        &mut Vec::new(),
    );
    assert_eq!(named(&job), [rar4_name(1)]);
}

// Every copy is torn. In hand together or coming one after another, each is
// read for at most one restore and one judgment, and the set is impossible.
// Asked again it reads none of them.
#[test]
fn a_set_of_torn_copies_alone_is_impossible_after_reading_each_a_bounded_number_of_times() {
    const COPIES: usize = 5;
    let mut torn = footed_revs(&rar4_volumes())[0].clone();
    torn[60] ^= 0x40;
    let impossible = RepairOutcome::Impossible {
        damaged: 1,
        reachable: 0,
    };
    let bound = (2 * COPIES * torn.len()) as u64;

    let (mut together, _) = footed_job(&[torn.as_slice(); COPIES], &[1]);
    assert_eq!(repair(&mut together), impossible);

    let (mut apart, _) = footed_job(&[&torn], &[1]);
    let coming: Vec<VolumeIndex> = (2..=COPIES)
        .map(|at| arriving(&mut apart, &format!("lantern.part{at}.rev"), &torn).expect("a copy"))
        .collect();
    for volume in coming {
        assert_eq!(repair(&mut apart), RepairOutcome::Waiting);
        assert_eq!(apart.object.outcome(), Some(RepairOutcome::Waiting));
        apart.object.volume_closed(volume, &mut Vec::new());
        assert_eq!(apart.object.outcome(), None);
    }
    assert_eq!(repair(&mut apart), impossible);

    for mut job in [together, apart] {
        let read = job.store.volume_read_bytes;
        assert!(read <= bound, "read {read} bytes, {bound} at most");
        assert_eq!(job.store.writes, 0);
        job.object.last = None;
        assert_eq!(repair(&mut job), impossible);
        assert_eq!(job.store.volume_read_bytes, read);
    }
}

// Bytes that arrive for a volume set aside have it judged again.
#[test]
fn a_torn_recovery_volume_whose_bytes_arrive_again_is_judged_again() {
    let [one, two] = footed_revs(&rar4_volumes());
    let mut torn = one.clone();
    torn[60] ^= 0x40;
    let (mut job, _) = footed_job(&[&torn], &[1]);
    arriving(&mut job, "lantern.part2.rev", &two).expect("of the set");
    assert_eq!(repair(&mut job), RepairOutcome::Waiting);
    job.store.volumes.insert(VolumeIndex(0), one.clone());
    job.object.deliver(
        Delivery {
            volume: VolumeIndex(0),
            offset: 48,
            bytes: &weaver_graph::Evidenced::from(one[48..64].to_vec()),
            provenance: Provenance::Fresh,
        },
        &mut |_, _| false,
        &mut Vec::new(),
    );
    assert_eq!(job.object.outcome(), None);
    assert_eq!(repair(&mut job), RepairOutcome::Repaired { slices: 1 });
}

// A RAR 3.0 recovery volume states no checksum. One an article of which
// failed its own is passed by while another can come, and is used once none
// can: its bytes may be whole all the same.
#[test]
fn a_rar_3_0_volume_with_a_damaged_article_is_used_only_when_nothing_else_can_come() {
    let volumes = rar30_volumes();
    let parity = rar30_revs(&volumes);
    let mut wrong = parity[0].clone();
    wrong[60] ^= 0x40;
    // Whole under a wrong article checksum, or not: the other comes.
    for held in [&parity[0], &wrong] {
        let (mut job, gone) = rar30_job(&[1], &[1], false);
        job.store.volumes.insert(VolumeIndex(0), held.clone());
        job.store.damaged_volumes.insert(VolumeIndex(0));
        bind(&mut job);
        let other = arriving(&mut job, &rar30_name(2), &parity[1]).expect("of the set");
        assert_eq!(repair(&mut job), RepairOutcome::Waiting);
        assert_eq!(job.object.outcome(), Some(RepairOutcome::Waiting));
        job.object.volume_closed(other, &mut Vec::new());
        assert_eq!(repair(&mut job), RepairOutcome::Repaired { slices: 1 });
        assert!(job.store.members[&gone[0]] == volumes[1]);
    }
    // The other never comes whole: the damaged one is all there is.
    for (held, rebuilt) in [(&parity[0], true), (&wrong, false)] {
        let (mut job, gone) = rar30_job(&[1], &[1], false);
        job.store.volumes.insert(VolumeIndex(0), held.clone());
        job.store.damaged_volumes.insert(VolumeIndex(0));
        bind(&mut job);
        let other = arriving(&mut job, &rar30_name(2), &parity[1]).expect("of the set");
        assert_eq!(repair(&mut job), RepairOutcome::Waiting);
        job.object
            .volume_lost(other, ByteRange::new(0, 16), &mut Vec::new());
        job.object.volume_closed(other, &mut Vec::new());
        assert_eq!(job.object.outcome(), None);
        let outcome = repair(&mut job);
        assert_eq!(
            matches!(outcome, RepairOutcome::Repaired { .. }),
            rebuilt,
            "{outcome:?}"
        );
        assert_eq!(job.store.members[&gone[0]] == volumes[1], rebuilt);
    }
}

// A RAR 3.0 volume no article of which failed, but whose bytes are not what
// RAR wrote: nothing tells it from a good one, and the set is impossible.
#[test]
fn a_rar_3_0_volume_that_arrived_clean_but_wrong_leaves_the_set_impossible() {
    let (mut job, _) = rar30_job(&[1], &[1], false);
    job.store.volumes.get_mut(&VolumeIndex(0)).expect("in hand")[60] ^= 0x40;
    bind(&mut job);
    assert_eq!(
        repair(&mut job),
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 1
        }
    );
    assert_eq!(job.store.writes, 0);
}

// What RAR 3.0 set the recovery volumes `revs`, by their places, rebuild:
// four data volumes but the ones at `lost`, each of those a member none of
// which came, and none at all when `unposted`.
fn rar30_job(revs: &[usize], lost: &[usize], unposted: bool) -> (Job<RarRecovery>, Vec<MemberId>) {
    let volumes = rar30_volumes();
    let parity = rar30_revs(&volumes);
    let mut job = job();
    job.store.aside = Some(Vec::new());
    for place in revs {
        rev(&mut job, &rar30_name(*place), &parity[place - 1]).expect("a volume of the set");
    }
    let mut gone = Vec::new();
    for (at, bytes) in volumes.iter().enumerate() {
        if !lost.contains(&at) {
            volume(&mut job, &rar4_name(at), bytes);
        } else if !unposted {
            let length = bytes.len() as u64;
            let member = job.namespace.announce(&rar4_name(at), Some(length));
            job.namespace.get_mut(member).expect("announced").closed = true;
            job.store.members.insert(member, vec![0; bytes.len()]);
            job.store
                .holes
                .insert(member, vec![ByteRange::new(0, length)]);
            gone.push(member);
        }
    }
    (job, gone)
}

fn lets_go(object: &RarRecovery) -> bool {
    let mut out = Vec::new();
    object.let_refuted_go(true, &mut out);
    out.contains(&Emit::Refuted)
}

fn counts(object: &RarRecovery) -> Option<(u32, u32)> {
    object
        .header()
        .map(|header| (header.data_count, header.rec_count))
}

// A RAR 3.0 recovery volume states nothing: its name gives the counts and
// its place, and its last bytes are parity like the rest. Read as a footer,
// the first one's give counts no set has, and the second's a set of
// twenty-eight. Neither is read: the set is the four the names count.
#[test]
fn a_rar_3_0_set_is_what_its_recovery_volumes_names_state() {
    let parity = rar30_revs(&rar30_volumes());
    let tail = |rev: &[u8]| *rev.last_chunk::<RAR3_FOOTER>().expect("a tail");
    assert_eq!(tail(&parity[0]), [0x9e, 0xb6, 0xcf, 0x89, 0xfd, 0x98, 0]);
    assert_eq!(tail(&parity[1]), [0x1b, 0xdd, 0x44, 0x37, 0x41, 0x85, 0]);
    assert_eq!(Footer::of(&tail(&parity[0])), None);
    assert_eq!(
        Footer::of(&tail(&parity[1])).map(|footer| footer.data_count),
        Some(28)
    );

    let whole = rar30_volumes();
    for revs in [&[1][..], &[2], &[1, 2]] {
        for lost in [&[][..], &[1], &[3], &[0, 2]] {
            let (mut job, gone) = rar30_job(revs, lost, false);
            let case = format!("{revs:?} {lost:?}");
            assert!(!lets_go(&job.object), "{case}: before a set is bound");
            bind(&mut job);
            assert!(!lets_go(&job.object), "{case}");
            assert_eq!(counts(&job.object), Some((4, 2)), "{case}");
            assert_eq!(job.object.slots(), 4, "{case}");
            let mut absent = Vec::new();
            job.object.absent(&mut absent);
            assert_eq!(absent, [], "{case}");
            let outcome = job
                .object
                .repair(&mut job.store, weaver_graph::Budget::default());
            let (damaged, reachable) = (lost.len() as u64, revs.len() as u64);
            let expected = match damaged {
                0 => RepairOutcome::Clean,
                _ if damaged > reachable => RepairOutcome::Impossible { damaged, reachable },
                slices => RepairOutcome::Repaired { slices },
            };
            assert_eq!(outcome, expected, "{case}");
            if damaged <= reachable {
                for (at, member) in lost.iter().zip(&gone) {
                    assert!(
                        job.store.members[member] == whole[*at],
                        "{case}: volume {at}"
                    );
                }
            }
        }
    }
}

// The last volume was never posted and no member carries it: the names alone
// say the set has it.
#[test]
fn a_rar_3_0_set_names_the_last_volume_no_member_carries() {
    for revs in [[1], [2]] {
        let (mut job, _) = rar30_job(&revs, &[3], true);
        bind(&mut job);
        assert_eq!(job.object.slots(), 4);
        let mut absent = Vec::new();
        job.object.absent(&mut absent);
        let width = rar30_volumes()[0].len() as u64;
        assert_eq!(absent, [(rar4_name(3), width)]);
    }
}

// Before a set is bound its own name is not known, so neither is where the
// data count starts: a name of three numbers counts nothing, is refuted by
// nothing, and has no footer to fetch.
#[test]
fn a_rar_3_0_name_says_nothing_until_a_set_is_bound() {
    let parity = rar30_revs(&rar30_volumes());
    for place in [1, 2] {
        let mut job = job();
        let volume = sampled(&mut job, &rar30_name(place), &parity[place - 1]);
        let deferred = vec![Seek::deferred(volume, ByteRange::new(0, u64::MAX))];
        assert_eq!(wants(&job.object), deferred);
        assert_eq!(counts(&job.object), None);
        assert_eq!(job.object.slots(), 0);
        data(&mut job, "lantern.part01.rar");
        bind(&mut job);
        assert_eq!(wants(&job.object), deferred);
        assert_eq!(counts(&job.object), Some((4, 2)));
    }
}

// A set called `take_1_2_3` numbers its first recovery volume
// `take_1_2_31.rev`, which reads as three numbers until the set is bound:
// its own name then leaves one number, and the volume ends in a footer.
#[test]
fn a_set_whose_own_name_ends_in_numbers_is_read_by_its_footer_once_bound() {
    let volumes = rar4_volumes();
    let mut job = job();
    job.store.aside = Some(Vec::new());
    rev(&mut job, "take_1_2_31.rev", &rar3_rev(&volumes)).expect("the first volume of the set");
    assert_eq!(counts(&job.object), None);
    volume(&mut job, "take_1_2_3.rar", &volumes[0]);
    volume(&mut job, "take_1_2_3.r01", &volumes[2]);
    let length = volumes[1].len();
    let lost = job
        .namespace
        .announce("take_1_2_3.r00", Some(length as u64));
    job.namespace.get_mut(lost).expect("announced").closed = true;
    job.store.members.insert(lost, vec![0; length]);
    job.store
        .holes
        .insert(lost, vec![ByteRange::new(0, length as u64)]);
    bind(&mut job);
    assert_eq!(counts(&job.object), Some((3, 1)));
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 1 }
    );
    assert!(job.store.members[&lost] == volumes[1]);
}

// RAR 3.1 to 3.3 keep the footer's seven bytes in each data volume but state
// no volume number: their recovery volumes end in a footer, and are read by
// it as any later set's.
#[test]
fn a_rar_3_1_set_is_read_by_its_footer() {
    let volumes: Vec<Vec<u8>> = (0..3)
        .map(|at| rar4_volume_ending(&payload(at + 1, 200), End::Reserved, at == 2))
        .collect();
    let good = rar3_rev(&volumes);
    assert_eq!(
        rebuilt_second(&volumes, &[("lantern.part1.rev", &good)]),
        (RepairOutcome::Repaired { slices: 1 }, true)
    );
    let mut job = job();
    second_lost(&mut job, &volumes, &[("lantern.part1.rev", &good)]);
    assert_eq!(counts(&job.object), Some((3, 1)));
    let mut none = good;
    let footer = none.len() - RAR3_FOOTER;
    none[footer..footer + 2].fill(0xff);
    let mut job = self::job();
    second_lost(&mut job, &volumes, &[("lantern.part1.rev", &none)]);
    assert!(lets_go(&job.object), "a footer no set has refutes it");
}

// The same restore over volumes past the 1 MiB one is judged in: every
// piece of the rebuilt volume lands, and its member takes it once.
#[test]
fn a_rebuilt_volume_past_one_chunk_is_kept_whole() {
    let mut job = job();
    job.store.aside = Some(Vec::new());
    let part = 2 * (1 << 20) + 4099;
    let volumes: Vec<Vec<u8>> = (0..3)
        .map(|at| rar4_volume(&payload(at + 41, part), at as u16, at == 2))
        .collect();
    rev(&mut job, "lantern.part1.rev", &rar3_rev(&volumes));
    volume(&mut job, &rar4_name(0), &volumes[0]);
    volume(&mut job, &rar4_name(2), &volumes[2]);
    let lost = job
        .namespace
        .announce(&rar4_name(1), Some(volumes[1].len() as u64));
    job.namespace.get_mut(lost).expect("announced").closed = true;
    job.store.members.insert(lost, vec![0; volumes[1].len()]);
    job.store
        .holes
        .insert(lost, vec![ByteRange::new(0, volumes[1].len() as u64)]);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 1 }
    );
    assert!(job.store.members[&lost] == volumes[1], "rebuilt bytes");
    assert_eq!(job.store.writes, 1);
    assert_eq!(verdict(&job, lost), vec![SliceVerdict::Intact]);
}

// The restore rebuilds the volume, but its member, which has no length, takes
// none of it: nothing was written, and the volume is still not whole.
#[test]
fn a_restore_that_writes_nothing_leaves_a_volume_that_is_not_whole_unsound() {
    let mut job = job();
    let (_, lost) = rar4_restore(&mut job);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 1
        }
    );
    assert_eq!(job.store.writes, 0);
    assert_eq!(verdict(&job, lost), vec![SliceVerdict::Damaged]);
}

// A write set aside that the namespace refuses, the first or a later one:
// the repair rules nothing on the set, neither short nor unread, and no
// member takes a byte. What the refusal was is the namespace's to say.
#[test]
fn a_refused_write_set_aside_rules_nothing_and_changes_no_member() {
    // Too little for the volume in one piece.
    let budget = weaver_graph::Budget {
        memory_bytes: Some(1 << 20),
        ..Default::default()
    };
    let part = 2 * (1 << 20) + 4099;
    let volumes: Vec<Vec<u8>> = (0..3)
        .map(|at| rar4_volume(&payload(at + 41, part), at as u16, at == 2))
        .collect();
    let rev = rar3_rev(&volumes);
    for takes in [0, 1] {
        let mut job = job();
        job.store.aside = Some(Vec::new());
        job.store.aside_takes = Some(takes);
        let lost = second_lost(&mut job, &volumes, &[("lantern.part1.rev", &rev)]);
        assert_eq!(
            job.object.repair(&mut job.store, budget.clone()),
            RepairOutcome::Waiting,
            "{takes} taken"
        );
        assert_eq!(job.store.aside_takes, Some(0));
        assert_eq!(job.store.writes, 0);
        assert!(job.store.members[&lost].iter().all(|byte| *byte == 0));
    }
}

// A rebuilt volume that does not read back is not kept. A RAR5 one, which
// its set holds a checksum for, is not whole. A RAR3 one gives no first byte
// to say what checksum it carries, so the set rules on nothing.
#[test]
fn a_rebuilt_volume_that_does_not_read_back_is_not_kept() {
    let rar3 = rar4_volumes();
    let rar5: Vec<Vec<u8>> = (0..3).map(|at| payload(at + 1, 300)).collect();
    let short = RepairOutcome::Impossible {
        damaged: 1,
        reachable: 1,
    };
    for (volumes, rev, ruling) in [
        (&rar3, rar3_rev(&rar3), RepairOutcome::Unread),
        (&rar5, rar5_rev(&rar5), short),
    ] {
        let mut job = job();
        job.store.aside = Some(Vec::new());
        job.store.aside_unread = true;
        let lost = second_lost(&mut job, volumes, &[("lantern.part1.rev", &rev)]);
        assert_eq!(
            job.object
                .repair(&mut job.store, weaver_graph::Budget::default()),
            ruling
        );
        assert_eq!(job.store.writes, 0);
        assert!(job.store.members[&lost].iter().all(|byte| *byte == 0));
    }
}

// A volume in hand that the namespace will not read holds nothing for the
// restore: a set it leaves short rebuilds nothing.
#[test]
fn a_volume_the_namespace_refuses_to_read_rebuilds_nothing() {
    let mut job = job();
    job.store.aside = Some(Vec::new());
    let volumes = rar4_volumes();
    second_lost(
        &mut job,
        &volumes,
        &[("lantern.part1.rev", &rar3_rev(&volumes))],
    );
    job.store.volumes.clear();
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 0
        }
    );
    assert_eq!(job.store.aside, Some(Vec::new()));
    assert_eq!(job.store.writes, 0);
}

// The restore spends what the run was granted.
#[test]
fn a_restore_takes_its_memory_and_threads_from_the_budget() {
    let budget = weaver_graph::Budget {
        memory_bytes: Some(3 << 20),
        threads: 2,
        ..Default::default()
    };
    let options = restore::options(&budget);
    assert_eq!((options.memory_bytes, options.workers), (3 << 20, 2));
}

// A footer's third byte is the volume's own place, from zero; one past the
// count it states is no footer.
#[test]
fn a_footer_gives_a_recovery_volume_its_place() {
    let footer = |data, rec, at| Footer::of(&[data, rec, at, 0, 0, 0, 0]);
    assert_eq!(
        footer(2, 1, 1),
        Some(Footer {
            data_count: 3,
            rec_count: 2,
            position: 1
        })
    );
    assert_eq!(footer(2, 1, 2), None);
    assert_eq!(footer(253, 1, 0), None);
}

#[test]
fn acknowledged_rev_growth_retains_repaired_proof_but_later_loss_revokes_it() {
    let mut job = job();
    rev(&mut job, "lantern.part1.rev", &rev5(2, 1, 2, &[300, 300]));
    let first = data(&mut job, "lantern.part01.rar");
    data(&mut job, "lantern.part02.rar");
    job.namespace
        .get_mut(first)
        .unwrap()
        .coverage
        .write(ByteRange::new(32, 64), Provenance::Damaged);
    bind(&mut job);
    let repaired = RepairOutcome::Repaired { slices: 1 };
    ruled(&mut job, repaired);
    let segment = Segment {
        range: ByteRange::new(32, 64),
        crc32: 0,
        verified: true,
    };
    job.object.feed_proven(first, &[segment]);
    job.namespace
        .get_mut(first)
        .unwrap()
        .coverage
        .write(segment.range, Provenance::Repaired);
    bind(&mut job);
    assert_eq!(job.object.outcome(), Some(repaired));
    bind(&mut job);
    job.object.feed(first, &[segment]);
    assert_eq!(
        job.object.outcome(),
        Some(repaired),
        "stable binding and unchanged replay stay settled"
    );
    job.namespace
        .get_mut(first)
        .unwrap()
        .coverage
        .write(segment.range, Provenance::Damaged);
    bind(&mut job);
    assert_eq!(job.object.outcome(), None);
}

#[test]
fn damaged_replayed_source_revokes_restored_rev_proof() {
    let mut job = job();
    rev(&mut job, "lantern.part1.rev", &rev5(2, 1, 2, &[300, 300]));
    let first = data(&mut job, "lantern.part01.rar");
    data(&mut job, "lantern.part02.rar");
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    let mut restored: RarRecovery = job.object.facts().read(Kind::RarRecovery).unwrap();
    job.namespace
        .get_mut(first)
        .unwrap()
        .coverage
        .write(ByteRange::new(32, 64), Provenance::Damaged);
    restored.bind(&mut job.namespace, &mut Vec::new());
    assert_eq!(restored.outcome(), None);
    assert_eq!(
        restored.repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 1
        }
    );
}

// A data volume none of whose bytes came, booked longer than the size the
// RAR5 table gives, takes the table's size once the set has repaired it,
// and keeps its name. Before the repair it keeps what was booked.
#[test]
fn a_repaired_volume_booked_longer_than_its_table_size_takes_that_size() {
    let mut job = job();
    rev(&mut job, "lantern.part1.rev", &rev5(2, 1, 2, &[300, 250]));
    data(&mut job, "lantern.part01.rar");
    let lost = job.namespace.announce("lantern.part02.rar", Some(400));
    job.namespace.get_mut(lost).expect("announced").closed = true;
    bind(&mut job);
    assert_eq!(job.namespace.get(lost).unwrap().length, Some(400));
    ruled(&mut job, RepairOutcome::Repaired { slices: 1 });
    bind(&mut job);
    let record = job.namespace.get(lost).unwrap();
    assert_eq!(record.name, "lantern.part02.rar");
    assert_eq!(record.length, Some(250));
}

// A data volume that arrived whole and clean but longer than the size the
// RAR5 table gives keeps what arrived until the set rules on it; once the
// set rules it clean, the volume is the table's size and is listed as
// settled, as par2 rebuilds a file of another size at its described size.
#[test]
fn a_volume_arrived_longer_than_its_table_size_takes_that_size_once_ruled_clean() {
    let mut job = job();
    rev(&mut job, "lantern.part1.rev", &rev5(2, 1, 2, &[300, 250]));
    data(&mut job, "lantern.part01.rar");
    let long = job.namespace.announce("lantern.part02.rar", Some(400));
    job.arrive(long, 0, &payload(6, 400), Provenance::Fresh);
    job.namespace.get_mut(long).expect("announced").closed = true;
    let mut renamed = Vec::new();
    job.object.bind(&mut job.namespace, &mut renamed);
    assert_eq!(job.namespace.get(long).unwrap().length, Some(400));
    assert!(renamed.is_empty());
    ruled(&mut job, RepairOutcome::Clean);
    job.object.bind(&mut job.namespace, &mut renamed);
    let record = job.namespace.get(long).unwrap();
    assert_eq!(record.name, "lantern.part02.rar");
    assert_eq!(record.length, Some(250));
    assert_eq!(renamed, vec![long]);
}

// A RAR3 footer describes every data volume but the last as the recovery
// volume's width: a repaired volume booked longer takes that width, while
// the last, which falls short of the width, keeps what was booked.
#[test]
fn a_repaired_rar3_volume_booked_longer_than_the_width_takes_it_but_the_last() {
    let mut job = job();
    rev(&mut job, "lantern.part1.rev", &rev3(3, 300));
    data(&mut job, "lantern.part01.rar");
    let booked = |job: &mut Job<RarRecovery>, name: &str| {
        let member = job.namespace.announce(name, Some(400));
        job.namespace.get_mut(member).expect("announced").closed = true;
        member
    };
    let middle = booked(&mut job, "lantern.part02.rar");
    let last = booked(&mut job, "lantern.part03.rar");
    ruled(&mut job, RepairOutcome::Repaired { slices: 2 });
    bind(&mut job);
    let record = job.namespace.get(middle).unwrap();
    assert_eq!(record.name, "lantern.part02.rar");
    assert_eq!(record.length, Some(300));
    assert_eq!(job.namespace.get(last).unwrap().length, Some(400));
}

// A set short of recovery volumes waits while the one it needs arrives, and
// is due again in the step that one closes: no repair between.
#[test]
fn a_short_set_waits_until_the_volumes_it_needs_are_in_hand() {
    let mut job = job();
    rev(
        &mut job,
        "lantern.part1.rev",
        &rev5(3, 2, 3, &[300, 300, 300]),
    );
    data(&mut job, "lantern.part01.rar");
    bind(&mut job);
    let second = arriving(&mut job, "lantern.part2.rev", &rev5(3, 2, 4, &[]));
    let second = second.expect("claimed");
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    assert_eq!(job.object.outcome(), Some(RepairOutcome::Waiting));
    job.object.volume_closed(second, &mut Vec::new());
    assert_eq!(job.object.outcome(), None);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 2,
            reachable: 0
        }
    );
}

// A namespace that keeps nothing a repair sets aside: the restore has
// nowhere to rebuild a volume it has yet to judge.
#[test]
fn a_set_that_could_rebuild_with_nothing_set_aside_is_impossible() {
    let mut job = job();
    rar4_restore(&mut job);
    job.store.aside = None;
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 1
        }
    );
}

#[test]
fn a_set_survives_a_restart() {
    let mut job = job();
    rev(&mut job, "lantern.part1.rev", &rev5(2, 1, 2, &[300, 300]));
    data(&mut job, "lantern.part01.rar");
    bind(&mut job);
    let back =
        crate::restore(&job.object.facts(), weaver_graph::Budget::default()).expect("restores");
    assert_eq!(back.kind(), Kind::RarRecovery);
    let mut absent = Vec::new();
    back.recovery().expect("a recovery").absent(&mut absent);
    assert_eq!(absent, vec![("lantern.part02.rar".to_owned(), 300)]);
}

// A recovery volume whose front was handed over, the rest still to come.
fn sampled(job: &mut Job<RarRecovery>, name: &str, bytes: &[u8]) -> VolumeIndex {
    let front = &bytes[..bytes.len().min(64)];
    let volume = match job.object.claim(name, (front).into(), None)[..] {
        [volume] => volume,
        _ => VolumeIndex(0),
    };
    job.object.bound(volume, name, front, None);
    job.object
        .sized(volume, bytes.len() as u64, &mut Vec::new());
    volume
}

fn wants(object: &RarRecovery) -> Vec<Seek> {
    let mut out = Vec::new();
    Recovery::wants(object, &mut out);
    out
}

// Its front told what it is; the rest waits until the set is short.
#[test]
fn a_sampled_recovery_volume_is_deferred_while_nothing_is_short() {
    let mut job = job();
    let bytes = rev5(3, 2, 3, &[300, 300, 300]);
    let volume = sampled(&mut job, "lantern.part1.rev", &bytes);
    assert_eq!(
        wants(&job.object),
        vec![Seek::deferred(volume, ByteRange::new(0, u64::MAX))]
    );
}

// A data volume is gone: as many recovery volumes as the set is short of
// are wanted whole, now, and the rest stay deferred.
#[test]
fn a_lost_data_volume_raises_as_many_recovery_volumes_as_it_needs() {
    let mut job = job();
    let sizes = [300, 300, 300];
    let first = sampled(&mut job, "lantern.part1.rev", &rev5(3, 2, 3, &sizes));
    let second = sampled(&mut job, "lantern.part2.rev", &rev5(3, 2, 4, &[]));
    data(&mut job, "lantern.part01.rar");
    data(&mut job, "lantern.part02.rar");
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    assert_eq!(
        wants(&job.object),
        vec![
            Seek::recovery(first, ByteRange::new(0, u64::MAX), Weight::FIRST),
            Seek::deferred(second, ByteRange::new(0, u64::MAX)),
        ]
    );
}

// Two data volumes are gone and one row is in hand. A copy of that row
// covers neither, so the volume of the other row is wanted, though the copy
// comes before it; with no other row to come the copy is wanted, and the
// set is ruled on once it is in.
#[test]
fn a_copy_of_a_row_in_hand_is_wanted_only_after_every_new_row() {
    let whole = ByteRange::new(0, u64::MAX);
    let sizes = [300, 300, 300];
    let row = rev5(3, 2, 3, &sizes);
    for other_row in [true, false] {
        let mut job = job();
        rev(&mut job, "lantern.part1.rev", &row).unwrap();
        let copy = sampled(&mut job, "lantern.part2.rev", &row);
        let other =
            other_row.then(|| sampled(&mut job, "lantern.part3.rev", &rev5(3, 2, 4, &sizes)));
        data(&mut job, "lantern.part01.rar");
        bind(&mut job);
        let repair = |job: &mut Job<RarRecovery>| {
            job.object
                .repair(&mut job.store, weaver_graph::Budget::default())
        };
        assert_eq!(repair(&mut job), RepairOutcome::Waiting);
        let expected = match other {
            Some(other) => vec![
                Seek::deferred(copy, whole),
                Seek::recovery(other, whole, Weight::FIRST),
            ],
            None => vec![Seek::recovery(copy, whole, Weight::FIRST)],
        };
        assert_eq!(wants(&job.object), expected);
        if other.is_none() {
            job.object.volume_closed(copy, &mut Vec::new());
            assert_eq!(
                repair(&mut job),
                RepairOutcome::Impossible {
                    damaged: 2,
                    reachable: 1
                }
            );
        }
    }
}

// A RAR3 recovery volume says what it is at its end: the footer is wanted
// now, and the bytes between the front and it wait.
#[test]
fn a_rar3_recovery_volume_wants_its_footer_and_defers_the_rest() {
    let mut job = job();
    let bytes = rev3(3, 250);
    let volume = sampled(&mut job, "lantern.part1.rev", &bytes);
    let footer = (250 - RAR3_FOOTER) as u64;
    assert_eq!(
        wants(&job.object),
        vec![
            Seek::recovery(volume, ByteRange::new(footer, 250), Weight::FIRST),
            Seek::deferred(volume, ByteRange::new(0, footer)),
        ]
    );
}

// Nothing of the deferral is kept: the object a restart rebuilds defers the
// same bytes from what it parsed.
#[test]
fn a_deferral_is_said_again_after_a_restart() {
    let mut job = job();
    let bytes = rev5(3, 2, 3, &[300, 300, 300]);
    sampled(&mut job, "lantern.part1.rev", &bytes);
    let back =
        crate::restore(&job.object.facts(), weaver_graph::Budget::default()).expect("restores");
    let mut again = Vec::new();
    back.wants(&mut again);
    assert_eq!(again, wants(&job.object));
}

#[test]
fn repaired_data_reopens_an_impossible_volume_recovery() {
    let mut job = job();
    rev(&mut job, "lantern.part1.rev", &rev5(2, 1, 2, &[300, 300]));
    let member = data(&mut job, "lantern.part01.rar");
    bind(&mut job);
    let impossible = RepairOutcome::Impossible {
        damaged: 1,
        reachable: 0,
    };
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        impossible
    );
    let mut segment = Segment {
        range: ByteRange::new(0, 16),
        crc32: 0,
        verified: false,
    };
    job.object.feed(member, &[segment]);
    assert_eq!(job.object.outcome(), Some(impossible));
    segment.verified = true;
    job.object.feed(MemberId(u32::MAX), &[segment]);
    assert_eq!(job.object.outcome(), Some(impossible));
    job.object.feed(member, &[segment]);
    assert_eq!(job.object.outcome(), None);
    for ruling in [RepairOutcome::Clean, RepairOutcome::Repaired { slices: 1 }] {
        ruled(&mut job, ruling);
        job.object.feed(member, &[segment]);
        assert_eq!(job.object.outcome(), Some(ruling));
    }
}

// A data volume posted twice, the posting listed first lost whole: the set
// binds the posting that arrived, and nothing is missing.
#[test]
fn a_volume_posted_twice_binds_the_posting_that_arrived() {
    let mut job = job();
    rev(
        &mut job,
        "lantern.part1.rev",
        &rev5(3, 1, 3, &[300, 300, 300]),
    );
    let lost = job.namespace.announce("lantern.part2.rar", Some(300));
    job.namespace.get_mut(lost).expect("announced").closed = true;
    Recovery::refused(&mut job.object, lost, ByteRange::new(0, 300));
    data(&mut job, "lantern.part01.rar");
    let second = data(&mut job, "lantern.part02.rar");
    data(&mut job, "lantern.part03.rar");
    bind(&mut job);
    assert!(job.object.covers(second));
    assert!(!job.object.covers(lost));
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
}

// Of `VOLUMES` data volumes bound, the first `REPOSTED` lost whole and
// posted again whole: a bind takes the second postings, and forgets what
// the grid held of each first posting it no longer binds, keeping the
// grid of each volume it still binds.
#[test]
fn a_bind_forgets_the_grid_of_each_volume_it_no_longer_binds() {
    const VOLUMES: u16 = 8;
    const REPOSTED: u16 = 3;
    let mut job = job();
    let sizes = [300; VOLUMES as usize];
    rev(
        &mut job,
        "lantern.part1.rev",
        &rev5(VOLUMES, 1, VOLUMES, &sizes),
    );
    let name = |at: u16| format!("lantern.part{:02}.rar", at + 1);
    let mut first = Vec::new();
    for at in 0..VOLUMES {
        let member = if at < REPOSTED {
            let lost = job.namespace.announce(&name(at), Some(300));
            job.namespace.get_mut(lost).expect("announced").closed = true;
            lost
        } else {
            data(&mut job, &name(at))
        };
        first.push(member);
    }
    bind(&mut job);
    assert!(first.iter().all(|member| job.object.covers(*member)));
    let segment = Segment {
        range: ByteRange::new(0, 300),
        crc32: 0,
        verified: true,
    };
    for member in &first {
        job.object.grid.offer(*member, WHOLE, &segment);
    }
    let again: Vec<MemberId> = (0..REPOSTED).map(|at| data(&mut job, &name(at))).collect();
    bind(&mut job);
    let held = |job: &Job<RarRecovery>, members: &[MemberId]| {
        members
            .iter()
            .filter(|member| !job.object.grid.sizes(**member).is_empty())
            .count()
    };
    assert_eq!(
        held(&job, &first[..REPOSTED as usize]),
        0,
        "each first posting is forgotten"
    );
    assert_eq!(
        held(&job, &first[REPOSTED as usize..]),
        (VOLUMES - REPOSTED) as usize,
        "each volume still bound keeps its grid"
    );
    assert!(again.iter().all(|member| job.object.covers(*member)));
    assert!(
        !first[..REPOSTED as usize]
            .iter()
            .any(|member| job.object.covers(*member))
    );
}

// A data volume a range of which will never come asks, before the set has
// ruled, for the one recovery volume it needs, the one a ruling short of it
// would raise, and leaves the rest deferred. Nothing refused, nothing asked.
#[test]
fn a_refused_data_volume_raises_its_recovery_volume_before_any_ruling() {
    let mut job = job();
    let sizes = [300, 300, 300];
    let first = sampled(&mut job, "lantern.part1.rev", &rev5(3, 2, 3, &sizes));
    let second = sampled(&mut job, "lantern.part2.rev", &rev5(3, 2, 4, &[]));
    data(&mut job, "lantern.part01.rar");
    let lost = data(&mut job, "lantern.part02.rar");
    data(&mut job, "lantern.part03.rar");
    bind(&mut job);
    let deferred = vec![
        Seek::deferred(first, ByteRange::new(0, u64::MAX)),
        Seek::deferred(second, ByteRange::new(0, u64::MAX)),
    ];
    assert_eq!(wants(&job.object), deferred);
    Recovery::refused(&mut job.object, lost, ByteRange::new(0, 100));
    Recovery::refused(&mut job.object, lost, ByteRange::new(100, 200));
    assert_eq!(
        wants(&job.object),
        vec![
            Seek::recovery(first, ByteRange::new(0, u64::MAX), Weight::FIRST),
            Seek::deferred(second, ByteRange::new(0, u64::MAX)),
        ]
    );
    // A ruling takes over from the refusals: a set ruled whole asks for
    // nothing more.
    ruled(&mut job, RepairOutcome::Repaired { slices: 1 });
    assert_eq!(wants(&job.object), deferred);
}

// More data volumes refused than recovery volumes can come: the set rules
// impossible as it did, and asks for none of them.
#[test]
fn refusals_past_every_recovery_volume_ask_for_nothing() {
    let mut job = job();
    let sizes = [300, 300, 300];
    let first = sampled(&mut job, "lantern.part1.rev", &rev5(3, 2, 3, &sizes));
    let second = sampled(&mut job, "lantern.part2.rev", &rev5(3, 2, 4, &[]));
    for name in [
        "lantern.part01.rar",
        "lantern.part02.rar",
        "lantern.part03.rar",
    ] {
        let member = data(&mut job, name);
        Recovery::refused(&mut job.object, member, ByteRange::new(0, 100));
    }
    bind(&mut job);
    assert_eq!(
        wants(&job.object),
        vec![
            Seek::deferred(first, ByteRange::new(0, u64::MAX)),
            Seek::deferred(second, ByteRange::new(0, u64::MAX)),
        ]
    );
    assert_eq!(
        job.object.outcome(),
        Some(RepairOutcome::Impossible {
            damaged: 3,
            reachable: 2
        })
    );
}

// The rest of a sampled recovery volume arrives and it closes.
fn rest(job: &mut Job<RarRecovery>, volume: VolumeIndex, name: &str, bytes: &[u8]) {
    let member = job.namespace.announce(name, Some(bytes.len() as u64));
    job.arrive(member, 0, bytes, Provenance::Fresh);
    job.namespace.bind(member, OWN);
    job.store.volumes.insert(volume, bytes.to_vec());
    let mut out = Vec::new();
    job.object.deliver(
        Delivery {
            volume,
            offset: 64,
            bytes: &weaver_graph::Evidenced::from(bytes[64..].to_vec()),
            provenance: Provenance::Fresh,
        },
        &mut |_, _| false,
        &mut out,
    );
    job.object.volume_closed(volume, &mut out);
}

// A data volume refused while the set downloads raises its recovery volume
// whole before any ruling; with it in hand the first ruling restores the
// volume: one repair, no ruling short of it.
#[test]
fn a_refused_data_volume_is_restored_by_the_first_repair() {
    let mut job = job();
    job.store.aside = Some(Vec::new());
    let volumes = rar4_volumes();
    let rev_bytes = rar3_rev(&volumes);
    let rev = sampled(&mut job, "lantern.part1.rev", &rev_bytes);
    volume(&mut job, &rar4_name(0), &volumes[0]);
    volume(&mut job, &rar4_name(2), &volumes[2]);
    let lost = job
        .namespace
        .announce(&rar4_name(1), Some(volumes[1].len() as u64));
    job.store.members.insert(lost, vec![0; volumes[1].len()]);
    bind(&mut job);
    let whole = Seek::recovery(rev, ByteRange::new(0, u64::MAX), Weight::FIRST);
    assert!(!wants(&job.object).contains(&whole), "nothing refused");
    Recovery::refused(&mut job.object, lost, ByteRange::new(64, 128));
    assert!(wants(&job.object).contains(&whole));
    rest(&mut job, rev, "lantern.part1.rev", &rev_bytes);
    job.namespace.get_mut(lost).expect("announced").closed = true;
    job.store.holes.insert(lost, vec![ByteRange::new(64, 128)]);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 1 }
    );
    assert_eq!(job.store.members[&lost], volumes[1]);
}

// A data volume refused in two ranges whose other bytes came damaged as
// well is one volume missing: it raises one recovery volume, not two.
#[test]
fn a_refused_volume_that_also_came_damaged_raises_one_recovery_volume() {
    let mut job = job();
    let sizes = [300, 300, 300];
    let first = sampled(&mut job, "lantern.part1.rev", &rev5(3, 2, 3, &sizes));
    let second = sampled(&mut job, "lantern.part2.rev", &rev5(3, 2, 4, &[]));
    data(&mut job, "lantern.part01.rar");
    let lost = data(&mut job, "lantern.part02.rar");
    data(&mut job, "lantern.part03.rar");
    job.namespace
        .get_mut(lost)
        .unwrap()
        .coverage
        .write(ByteRange::new(200, 240), Provenance::Damaged);
    bind(&mut job);
    Recovery::refused(&mut job.object, lost, ByteRange::new(0, 100));
    Recovery::refused(&mut job.object, lost, ByteRange::new(50, 150));
    assert_eq!(job.object.refused_bound, 1);
    assert_eq!(
        wants(&job.object),
        vec![
            Seek::recovery(first, ByteRange::new(0, u64::MAX), Weight::FIRST),
            Seek::deferred(second, ByteRange::new(0, u64::MAX)),
        ]
    );
}

// A RAR set proves a data volume only by its checksum at a ruling, so a
// volume whose bytes came damaged raises nothing while the set downloads;
// the ruling short of it raises its recovery volume, as before.
#[test]
fn damaged_bytes_raise_no_recovery_volume_before_a_ruling() {
    let mut job = job();
    let sizes = [300, 300, 300];
    let first = sampled(&mut job, "lantern.part1.rev", &rev5(3, 2, 3, &sizes));
    let second = sampled(&mut job, "lantern.part2.rev", &rev5(3, 2, 4, &[]));
    data(&mut job, "lantern.part01.rar");
    let damaged = data(&mut job, "lantern.part02.rar");
    data(&mut job, "lantern.part03.rar");
    job.store.members.get_mut(&damaged).unwrap()[10] ^= 1;
    job.namespace
        .get_mut(damaged)
        .unwrap()
        .coverage
        .write(ByteRange::new(0, 64), Provenance::Damaged);
    bind(&mut job);
    let deferred = vec![
        Seek::deferred(first, ByteRange::new(0, u64::MAX)),
        Seek::deferred(second, ByteRange::new(0, u64::MAX)),
    ];
    assert_eq!(wants(&job.object), deferred);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    assert_eq!(
        wants(&job.object),
        vec![
            Seek::recovery(first, ByteRange::new(0, u64::MAX), Weight::FIRST),
            Seek::deferred(second, ByteRange::new(0, u64::MAX)),
        ]
    );
}

// A recovery volume of noise: the last seven bytes read as a RAR3 footer
// when `footer` gives counts a set could have.
fn noise_rev(seed: u64, footer: [u8; 3]) -> Vec<u8> {
    let mut rev = payload(seed, 1024 - RAR3_FOOTER);
    rev.extend_from_slice(&footer);
    rev.extend_from_slice(&[0xAB, 0xCD, 0xEF, 0x01]);
    rev
}

// Sixty-four recovery volumes of noise beside an archive none of their names
// covers. One footer reads as a RAR3 set of twenty-one data volumes. The set
// covers no data volume, so it rules on nothing, and says the same whether
// it ruled before that footer arrived or after.
#[test]
fn a_set_that_covers_no_data_volume_rules_on_nothing_whenever_its_footers_arrive() {
    const COUNT: u64 = 64;
    const LOOKALIKE: u64 = 27;
    let footer = |index: u64| {
        if index == LOOKALIKE {
            [20, 63, 0]
        } else {
            [0xFF, 0xFF, 0xFF]
        }
    };

    // Ruled before any recovery volume's footer arrived.
    let mut early = job();
    volume(&mut early, "archive.rar", &payload(5, 300));
    for index in 0..COUNT {
        let name = format!("stem-{index:02}.rev");
        let bytes = noise_rev(index, footer(index));
        let front = &bytes[..64];
        let volume = match early.object.claim(&name, (front).into(), None)[..] {
            [volume] => volume,
            [] if early.store.volumes.is_empty() => VolumeIndex(0),
            _ => panic!("{name} is a volume of the set"),
        };
        let member = early.namespace.announce(&name, Some(bytes.len() as u64));
        early.namespace.bind(member, OWN);
        early.object.bound(volume, &name, front, None);
        early.store.volumes.insert(volume, bytes);
    }
    bind(&mut early);
    assert!(early.object.header().is_none(), "no footer is in yet");
    let before = early
        .object
        .repair(&mut early.store, weaver_graph::Budget::default());

    // Ruled once every recovery volume is in, the lookalike footer with it.
    let mut late = job();
    volume(&mut late, "archive.rar", &payload(5, 300));
    for index in 0..COUNT {
        rev(
            &mut late,
            &format!("stem-{index:02}.rev"),
            &noise_rev(index, footer(index)),
        )
        .expect("a volume of the set");
    }
    bind(&mut late);
    assert_eq!(
        late.object.header().map(|header| header.data_count),
        Some(21),
        "the lookalike footer reads as a RAR3 set"
    );
    assert!(late.object.bound.is_empty(), "{:?}", late.object.bound);
    assert_eq!(late.object.slots(), 0);
    let after = late
        .object
        .repair(&mut late.store, weaver_graph::Budget::default());

    assert_eq!(before, RepairOutcome::Unread);
    assert_eq!(after, before);
    assert_eq!(late.object.outcome(), Some(RepairOutcome::Unread));
    assert_eq!(early.object.outcome(), Some(RepairOutcome::Unread));
}

// A set its ruling refutes lists no member, under a coverage version it has
// not said before, so an index of what it covers drops what it listed.
#[test]
fn a_refuted_set_lists_nothing_under_a_new_coverage_version() {
    // Bound by its table under no name, over volumes of the size it gives
    // that are another set's.
    let mut job = job();
    rev(&mut job, "a8f3c1d2", &rev5(3, 1, 3, &[300, 300, 300]))
        .expect("the first volume of the set");
    for at in 1..=3 {
        volume(&mut job, &format!("beacon.part0{at}.rar"), &payload(7, 300));
    }
    bind(&mut job);
    let listed = |object: &RarRecovery| {
        let mut out = Vec::new();
        object.covered_members(&mut out);
        out
    };
    let before = (listed(&job.object), job.object.coverage_version());
    assert!(!before.0.is_empty(), "the set lists what it is bound over");
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    assert_eq!(outcome, RepairOutcome::Unread);
    assert!(job.object.refuted());
    let after = (listed(&job.object), job.object.coverage_version());
    assert_eq!(after.0, []);
    assert_ne!(after.1, before.1);
}

// A RAR3 footer counts the volumes of a set that covers one: one data volume
// in, a footer naming three, and the two absent ones are missing.
#[test]
fn a_rar3_footer_counts_the_volumes_of_a_set_that_covers_one() {
    let mut job = job();
    rev(&mut job, "lantern.part1.rev", &rev3(3, 300));
    data(&mut job, "lantern.part01.rar");
    bind(&mut job);
    assert_eq!(job.object.slots(), 3);
}

// A set kept before the sets passed over were kept restores as passing over
// none, and one kept before an unnamed RAR3 volume was told apart restores
// as named and proving nothing: its encoding is the same array without the
// last fields.
#[test]
fn a_set_kept_without_the_sets_passed_over_restores_passing_over_none() {
    let fresh = rmp_serde::to_vec(&RarRecovery::new(OWN)).unwrap();
    let fields = fresh[0] & 0x0f;
    assert_eq!(fresh[0] & 0xf0, 0x90, "a fixed array of fields");
    assert_eq!(
        &fresh[fresh.len() - 3..],
        &[0x80, 0xc2, 0xc0],
        "the empty map of sets passed over, named, proving no set"
    );
    for dropped in [2u8, 3] {
        let mut kept = vec![0x90 | (fields - dropped)];
        kept.extend_from_slice(&fresh[1..fresh.len() - dropped as usize]);

        let restored: RarRecovery = rmp_serde::from_slice(&kept).unwrap();
        assert!(restored.passed.is_empty());
        assert!(!restored.unnamed);
        assert_eq!(restored.proven, None);
        assert_eq!(restored.id, OWN);
    }

    let mut passing = RarRecovery::new(OWN);
    passing
        .passed
        .insert("amber.coast".to_owned(), BTreeSet::from([MemberId(3)]));
    let again: RarRecovery = rmp_serde::from_slice(&rmp_serde::to_vec(&passing).unwrap()).unwrap();
    assert_eq!(again.passed, passing.passed);
}
