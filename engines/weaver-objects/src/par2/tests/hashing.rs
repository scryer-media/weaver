// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A member's articles hashed as they are decoded rule its slices against
// the set's BLAKE3 index: articles that straddle the slices are ruled with
// no read of the member, articles that each lie inside one slice stop the
// hashing, a damaged article leaves its own slices to the checksums, a
// restart reads back only what was not ruled, and bytes fed again
// otherwise lose what was ruled of them.

use std::sync::atomic::Ordering;

use weaver_graph::recovery::RepairOutcome;
use weaver_graph::{Budget, ByteRange, MemberId, Object, ObjectId, Recovery};

use super::super::Par2;
use super::super::facts::par2;
use crate::testing::{Job, par2_set_indexed, payload, segments};

const OWN: ObjectId = ObjectId(13);
const BLOCK: u64 = 512;
// Articles that straddle the set's slices.
const ARTICLE: usize = 700;
const LENGTH: usize = 9_000;

fn job(files: &[(String, Vec<u8>)]) -> Job<Par2> {
    let mut job = Job::new(Par2::new(OWN), OWN);
    for (name, bytes) in files {
        job.volume(name, bytes, ARTICLE, false);
    }
    job
}

fn bind(job: &mut Job<Par2>) {
    let mut renamed = Vec::new();
    job.object.bind(&mut job.namespace, &mut renamed);
}

fn set(seed: u64) -> (Vec<u8>, Vec<(String, Vec<u8>)>) {
    let body = payload(seed, LENGTH);
    let files = par2_set_indexed("set", &[("member.bin", &body)], BLOCK, 4, 1);
    (body, files)
}

// One article fed as the pipeline feeds it: hashed where it is decoded,
// then fed, its checksums cut at the slices when `cut`, then its hash
// handed over when it passed its CRC.
fn article(
    job: &mut Job<Par2>,
    member: MemberId,
    offset: usize,
    bytes: &[u8],
    verified: bool,
    cut: bool,
) {
    let hashed = job
        .object
        .hashing(member)
        .map(|hashing| hashing.hash(offset as u64, bytes));
    let block = if cut { BLOCK } else { u64::MAX };
    let pieces = segments(offset as u64, bytes, ARTICLE as u64, block, verified);
    job.object.feed(member, &pieces);
    if verified && let Some(hashed) = hashed {
        let range = ByteRange::at(offset as u64, bytes.len() as u64);
        job.object.hashed(member, range, hashed);
    }
}

// Each article of `body`, verified but those `damaged` names, none cut at
// the slices; hashed only when `hash`.
fn download(job: &mut Job<Par2>, member: MemberId, body: &[u8], damaged: &[usize], hash: bool) {
    for (index, bytes) in body.chunks(ARTICLE).enumerate() {
        let verified = !damaged.contains(&index);
        if hash {
            article(job, member, index * ARTICLE, bytes, verified, false);
        } else {
            let pieces = segments(
                (index * ARTICLE) as u64,
                bytes,
                ARTICLE as u64,
                u64::MAX,
                verified,
            );
            job.object.feed(member, &pieces);
        }
    }
}

// What the member's hashes ruled of each slice, with what is owed a hash
// given up, as a repair sees it.
fn ruled(job: &mut Job<Par2>, member: MemberId) -> Vec<Option<bool>> {
    job.object.hashers.settle();
    let key = *job.object.sets.keys().next().expect("one set");
    let ruled = job.object.hashers.ruled(&key, member).expect("ruled");
    (0..ruled.slices())
        .map(|slice| ruled.verdict(slice))
        .collect()
}

// Every slice but `open` ruled intact.
fn intact_but(slices: usize, open: std::ops::Range<usize>) -> Vec<Option<bool>> {
    (0..slices)
        .map(|slice| (!open.contains(&slice)).then_some(true))
        .collect()
}

// What a repair came to: the outcome, the damage it found, the member as
// left and the member bytes it read.
type Repaired = (RepairOutcome, Vec<(MemberId, ByteRange)>, Vec<u8>, u64);

fn repair(job: &mut Job<Par2>, member: MemberId) -> Repaired {
    let outcome = job.object.repair(&mut job.store, Budget::default());
    (
        outcome,
        job.store.found.clone(),
        job.store.members[&member].clone(),
        job.store.read_bytes,
    )
}

#[test]
fn a_straddling_download_is_ruled_clean_with_no_member_read() {
    let (body, files) = set(41);
    let mut job = job(&files);
    let member = job.member("member.bin", &body);
    bind(&mut job);
    assert_ne!(job.object.hashing_version(), 0);
    download(&mut job, member, &body, &[], true);
    let repaired = repair(&mut job, member);
    assert_eq!(repaired.0, RepairOutcome::Clean);
    assert_eq!(repaired.3, 0);
    assert_eq!(job.store.reads, 0);
    // Without the hashes the same download is read back.
    let mut read = self::job(&files);
    let member = read.member("member.bin", &body);
    bind(&mut read);
    download(&mut read, member, &body, &[], false);
    let readback = repair(&mut read, member);
    assert_eq!(readback.0, RepairOutcome::Clean);
    assert!(readback.3 > 0);
}

// Articles cut at the slices are proven by their checksums: the hasher
// stands off after the first and no check is made. One that straddles
// turns it on for good, and the object's hashing version moves for
// neither.
#[test]
fn a_tiled_download_stops_hashing_after_its_first_article() {
    let (body, files) = set(42);
    let mut job = job(&files);
    let member = job.member("member.bin", &body);
    bind(&mut job);
    let version = job.object.hashing_version();
    let hasher = job.object.hashers.hasher(member).expect("hashed");
    // Articles of one slice each.
    for (index, bytes) in body.chunks(BLOCK as usize).enumerate() {
        article(&mut job, member, index * BLOCK as usize, bytes, true, true);
    }
    assert_eq!(hasher.calls.load(Ordering::Relaxed), 1);
    assert!(!job.object.hashers.made(member));
    assert_eq!(job.object.hashing_version(), version);
    // One that straddles turns it on, and its check is made at the first
    // hash after it.
    article(&mut job, member, 300, &body[300..1_000], true, false);
    assert!(!job.object.hashers.made(member));
    article(&mut job, member, 1_000, &body[1_000..1_700], true, false);
    assert_eq!(hasher.calls.load(Ordering::Relaxed), 2);
    assert!(job.object.hashers.made(member));
    // Articles of one slice each are hashed from then on.
    article(&mut job, member, 2_048, &body[2_048..2_560], true, true);
    assert_eq!(hasher.calls.load(Ordering::Relaxed), 3);
    assert_eq!(job.object.hashing_version(), version);
    assert_eq!(repair(&mut job, member).0, RepairOutcome::Clean);
}

// Slices four articles long, the articles offset by half of one: every
// fourth article straddles a slice. The hasher stands off from the first
// until the first that straddles, and every article after it is hashed and
// rules the slices it was fed.
#[test]
fn the_first_straddle_turns_hashing_on_for_good() {
    const SHORT: usize = BLOCK as usize / 4;
    let (body, files) = set(48);
    let mut job = job(&files);
    let member = job.member("member.bin", &body);
    bind(&mut job);
    let hasher = job.object.hashers.hasher(member).expect("hashed");
    let mut starts = vec![0];
    starts.extend((SHORT / 2..LENGTH).step_by(SHORT));
    let mut straddled = None;
    for (at, &start) in starts.iter().enumerate() {
        let end = starts.get(at + 1).copied().unwrap_or(LENGTH);
        let bytes = &body[start..end];
        let hashed = job
            .object
            .hashing(member)
            .map(|hashing| hashing.hash(start as u64, bytes));
        let pieces = segments(start as u64, bytes, u64::MAX, u64::MAX, true);
        job.object.feed(member, &pieces);
        if let Some(hashed) = hashed {
            let range = ByteRange::new(start as u64, end as u64);
            job.object.hashed(member, range, hashed);
        }
        if straddled.is_none() && start as u64 / BLOCK != (end as u64 - 1) / BLOCK {
            straddled = Some(at);
        }
    }
    // The fifth article, 448..576, straddled first: it was decoded while
    // the hasher stood off, so slices 0 and 1 stay open.
    assert_eq!(straddled, Some(4));
    let after = starts.len() - 5;
    assert_eq!(hasher.calls.load(Ordering::Relaxed), 1 + after);
    let slices = LENGTH.div_ceil(BLOCK as usize);
    assert_eq!(ruled(&mut job, member), intact_but(slices, 0..2));
}

// An article decoded in several pieces is hashed piece by piece: the
// pieces taken in order rule its slices, and a piece that does not start
// where what is owed a hash starts is refused, leaving what it brings
// open.
#[test]
fn an_article_hashed_in_pieces_is_taken_in_order() {
    let (body, files) = set(49);
    let pieced = |in_order: bool| {
        let mut job = job(&files);
        let member = job.member("member.bin", &body);
        bind(&mut job);
        let hashing = job.object.hashing(member).expect("hashed");
        let bytes = &body[..2_100];
        let pieces: Vec<(ByteRange, _)> = [0..700, 700..1_400, 1_400..2_100]
            .into_iter()
            .map(|range| {
                let hashed = hashing.hash(range.start as u64, &bytes[range.clone()]);
                (ByteRange::new(range.start as u64, range.end as u64), hashed)
            })
            .collect();
        let segments = segments(0, bytes, 2_100, u64::MAX, true);
        job.object.feed(member, &segments);
        let mut pieces = pieces;
        if !in_order {
            pieces.swap(0, 1);
        }
        for (range, hashed) in pieces {
            job.object.hashed(member, range, hashed);
        }
        ruled(&mut job, member)
    };
    let slices = LENGTH.div_ceil(BLOCK as usize);
    // Bytes 0..2100: slices 0..=3 ruled, slice 4 (2048..2560) not all fed.
    assert_eq!(pieced(true), intact_but(slices, 4..slices));
    // The second piece first: it is refused, the first is taken, and the
    // third, no longer where what is owed starts, is refused too.
    assert_eq!(pieced(false), intact_but(slices, 1..slices));
}

// A damaged article is never hashed: its own slices are left to the
// checksums and every other slice is ruled intact, and the repair finds
// and mends what a readback does.
#[test]
fn a_damaged_article_leaves_exactly_its_slices_open() {
    let (body, files) = set(43);
    let mut held = body.clone();
    // The fifth article, bytes 2800..3500, failed its CRC: slices 5 and 6.
    held[3_000] ^= 0x5a;
    let repaired = |hash: bool| {
        let mut job = job(&files);
        let member = job.member("member.bin", &held);
        bind(&mut job);
        download(&mut job, member, &held, &[4], hash);
        let slices = hash.then(|| ruled(&mut job, member));
        let repaired = repair(&mut job, member);
        (slices, repaired.0, repaired.1, repaired.2)
    };
    let hashed = repaired(true);
    let read = repaired(false);
    let slices = LENGTH.div_ceil(BLOCK as usize);
    assert_eq!(hashed.0, Some(intact_but(slices, 5..7)));
    assert!(
        matches!(hashed.1, RepairOutcome::Repaired { .. }),
        "{:?}",
        hashed.1
    );
    assert_eq!(
        (&hashed.1, &hashed.2, &hashed.3),
        (&read.1, &read.2, &read.3)
    );
    assert_eq!(hashed.3, body);
}

// A checkpoint keeps what was ruled: the restored object reads back only
// the slices no hash ruled.
#[test]
fn a_restart_reads_back_only_the_open_slices() {
    let (body, files) = set(44);
    let mut job = job(&files);
    let member = job.member("member.bin", &body);
    bind(&mut job);
    let articles: Vec<&[u8]> = body.chunks(ARTICLE).collect();
    for (index, bytes) in articles.iter().enumerate() {
        // The ninth article, bytes 5600..6300, passed its CRC but was never
        // hashed: slices 10..=12 stay open.
        let hash = index != 8;
        if hash {
            article(&mut job, member, index * ARTICLE, bytes, true, false);
        } else {
            let pieces = segments(
                (index * ARTICLE) as u64,
                bytes,
                ARTICLE as u64,
                u64::MAX,
                true,
            );
            job.object.feed(member, &pieces);
        }
    }
    let facts = job.object.facts();
    let mut restored = self::job(&files);
    let member_again = restored.member("member.bin", &body);
    assert_eq!(member_again, member);
    restored.object = par2(&facts).expect("restores");
    let repaired = repair(&mut restored, member);
    assert_eq!(repaired.0, RepairOutcome::Clean);
    // Slices 10, 11 and 12, at 5120..6656.
    assert_eq!(repaired.3, 3 * BLOCK);
    // The restored object writes the same rulings.
    let again = par2(&facts).expect("restores");
    assert_eq!(again.facts(), facts);
}

// Bytes fed again otherwise, with no hash after them, lose what was ruled
// of their slices, which a repair then reads back; the version does not
// move.
#[test]
fn bytes_fed_again_otherwise_lose_their_rulings() {
    let (body, files) = set(45);
    let mut job = job(&files);
    let member = job.member("member.bin", &body);
    bind(&mut job);
    download(&mut job, member, &body, &[], true);
    let slices = LENGTH.div_ceil(BLOCK as usize);
    assert_eq!(ruled(&mut job, member), intact_but(slices, 0..0));
    let version = job.object.hashing_version();
    let mut changed = body.clone();
    changed[100] ^= 0x01;
    job.store.members.insert(member, changed.clone());
    // The first article again, verified, its hash never handed over.
    let pieces = segments(0, &changed[..ARTICLE], ARTICLE as u64, u64::MAX, true);
    job.object.feed(member, &pieces);
    assert_eq!(job.object.hashing_version(), version);
    assert_eq!(ruled(&mut job, member), intact_but(slices, 0..2));
    let repaired = repair(&mut job, member);
    assert_eq!(repaired.0, RepairOutcome::Repaired { slices: 1 });
    assert_eq!(repaired.2, body);
}

#[test]
fn hashed_rulings_match_the_readback() {
    let (body, files) = set(46);
    let mut held = body.clone();
    held[6_500] ^= 0x10;
    let ruled = |hash: bool| {
        let mut job = job(&files);
        let member = job.member("member.bin", &held);
        bind(&mut job);
        download(&mut job, member, &held, &[], hash);
        let slices = hash.then(|| self::ruled(&mut job, member));
        let repaired = repair(&mut job, member);
        let reads = (job.store.reads, repaired.3);
        ((repaired.0, repaired.1, repaired.2), slices, reads)
    };
    let (hashed, slices, reads) = ruled(true);
    let (read, ..) = ruled(false);
    assert_eq!(hashed, read);
    assert_eq!(hashed.2, body);
    // Slice 12, 6144..6656, ruled damaged by its hash, is no verdict: the
    // check reads it back, and only it, and the rebuild reads each other
    // slice once.
    let slices_of = LENGTH.div_ceil(BLOCK as usize);
    let mut expected = intact_but(slices_of, 0..0);
    expected[12] = Some(false);
    assert_eq!(slices, Some(expected));
    assert_eq!(reads, (slices_of, LENGTH as u64));
}

// More of a set arriving reads its index again: the member's check goes
// on with what it ruled, and the version does not move.
#[test]
fn a_set_read_again_keeps_its_checks() {
    let (body, files) = set(47);
    let mut job = Job::new(Par2::new(OWN), OWN);
    let (index, volumes) = files.split_first().expect("an index");
    job.volume(&index.0, &index.1, ARTICLE, false);
    let member = job.member("member.bin", &body);
    bind(&mut job);
    let version = job.object.hashing_version();
    assert_ne!(version, 0);
    // A bind with nothing changed weighs no member.
    let weighed = job.object.hashers.weighed;
    bind(&mut job);
    assert_eq!(job.object.hashers.weighed, weighed);
    let half = body.len() / ARTICLE / 2 * ARTICLE;
    download(&mut job, member, &body[..half], &[], true);
    let before = ruled(&mut job, member);
    assert!(before.iter().any(Option::is_some));
    for (name, bytes) in volumes {
        job.volume(name, bytes, ARTICLE, false);
    }
    bind(&mut job);
    // The set read again weighs its own member, once a volume.
    assert!(job.object.hashers.weighed - weighed <= volumes.len());
    assert_eq!(job.object.hashing_version(), version);
    assert_eq!(ruled(&mut job, member), before);
    for (index, bytes) in body[half..].chunks(ARTICLE).enumerate() {
        article(&mut job, member, half + index * ARTICLE, bytes, true, false);
    }
    let slices = LENGTH.div_ceil(BLOCK as usize);
    assert_eq!(ruled(&mut job, member), intact_but(slices, 0..0));
    let repaired = repair(&mut job, member);
    assert_eq!((repaired.0, repaired.3), (RepairOutcome::Clean, 0));
}
