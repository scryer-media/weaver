// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A member's articles hashed as they are decoded rule its extents: a clean
// download is ruled with no read of the member, a damaged or lost article
// costs a read of its own extents only, a lost one none, bytes said
// again otherwise are ruled as they now are, bytes fed with no hash are
// read back, and a restart reads back only what was not ruled.

use par3_rs::evidence::ExtentVerdict;
use weaver_graph::recovery::{RepairOutcome, Segment};
use weaver_graph::{Budget, ByteRange, Delivery, MemberId, Object, ObjectId, Provenance, Recovery};

use super::super::Par3;
use crate::testing::{Job, par3_set, payload};

const OWN: ObjectId = ObjectId(11);
const BLOCK: u64 = 1024;
// Articles that straddle the set's blocks.
const ARTICLE: usize = 700;

fn job(files: &[(String, Vec<u8>)]) -> Job<Par3> {
    let mut job = Job::new(Par3::new(OWN), OWN);
    for (name, bytes) in files {
        job.volume(name, bytes, 700, false);
    }
    job
}

fn bind(job: &mut Job<Par3>) {
    let mut renamed = Vec::new();
    job.object.bind(&mut job.namespace, &mut renamed);
}

// Each article of `body` fed as a segment, verified unless `unhashed`
// names it, and with `hash` each verified one handed over hashed right
// after, as the pipeline does for a fresh article whose CRC passed.
fn download(job: &mut Job<Par3>, member: MemberId, body: &[u8], unhashed: &[usize], hash: bool) {
    for (index, article) in body.chunks(ARTICLE).enumerate() {
        let offset = (index * ARTICLE) as u64;
        let range = ByteRange::at(offset, article.len() as u64);
        let verified = !unhashed.contains(&index);
        job.object.feed(
            member,
            &[Segment {
                range,
                crc32: crate::grid::crc32(article),
                verified,
            }],
        );
        if verified && hash {
            let hashing = job.object.hashing(member).expect("the member is hashed");
            let hashed = hashing.hash(offset, article);
            job.object.hashed(member, range, hashed);
        }
    }
}

fn set(name: &str, seed: u64) -> (Vec<u8>, Vec<(String, Vec<u8>)>) {
    let body = payload(seed, 9_000);
    let files = par3_set(name, &[("member.bin", &body)], BLOCK, 4);
    (body, files)
}

#[test]
fn a_clean_download_is_ruled_clean_with_no_member_read() {
    let (body, files) = set("clean", 31);
    let mut job = job(&files);
    let member = job.member("member.bin", &body);
    bind(&mut job);
    assert_ne!(job.object.hashing_version(), 0);
    download(&mut job, member, &body, &[], true);
    assert_eq!(job.object.hashers.accepted, body.len().div_ceil(ARTICLE));
    assert_eq!(
        job.object.repair(&mut job.store, Budget::default()),
        RepairOutcome::Clean
    );
    assert_eq!(job.store.reads, 0);
    assert_eq!(job.store.read_bytes, 0);
}

// The same set repaired from `held`, with `hole` never arrived, after a
// download whose articles all passed their CRC but those `unhashed` names,
// hashed or not: the outcome, the member as left, and the member bytes
// read back.
fn repaired(
    files: &[(String, Vec<u8>)],
    (body, held): (&[u8], &[u8]),
    (hole, unhashed): (Option<ByteRange>, &[usize]),
    hash: bool,
) -> (RepairOutcome, Vec<u8>, u64) {
    let mut job = job(files);
    let member = job.member("member.bin", held);
    job.store
        .holes
        .extend(hole.map(|hole| (member, vec![hole])));
    bind(&mut job);
    download(&mut job, member, body, unhashed, hash);
    let outcome = job.object.repair(&mut job.store, Budget::default());
    (
        outcome,
        job.store.members[&member].clone(),
        job.store.read_bytes,
    )
}

#[test]
fn a_damaged_article_names_its_own_blocks() {
    let (body, files) = set("damaged", 32);
    // The fifth article, bytes 2800..3500, arrived damaged: its CRC failed,
    // so it was never hashed, and its bytes lie on disk as they came.
    let mut held = body.clone();
    held[3_000] ^= 0x5a;
    let hashed = repaired(&files, (&body, &held), (None, &[4]), true);
    let read = repaired(&files, (&body, &held), (None, &[4]), false);
    assert!(
        matches!(hashed.0, RepairOutcome::Repaired { .. }),
        "{:?}",
        hashed.0
    );
    assert_eq!(hashed.0, read.0);
    assert_eq!(hashed.1, body);
    // The rebuild reads alike; the check read only the blocks the article
    // touches, 2048..4096, where the readback read the whole member.
    assert_eq!(read.2 - hashed.2, body.len() as u64 - 2 * BLOCK);
}

#[test]
fn a_lost_article_names_its_blocks_without_a_read() {
    let (body, files) = set("lost", 33);
    let hole = ByteRange::new(2_800, 3_500);
    let hashed = repaired(&files, (&body, &body), (Some(hole), &[4]), true);
    let read = repaired(&files, (&body, &body), (Some(hole), &[4]), false);
    assert!(
        matches!(hashed.0, RepairOutcome::Repaired { .. }),
        "{:?}",
        hashed.0
    );
    assert_eq!(hashed.0, read.0);
    assert_eq!(hashed.1, body);
    // The check read nothing: every extent was ruled or never arrived whole.
    assert_eq!(read.2 - hashed.2, body.len() as u64 - hole.len());
}

// Accepted bytes are what the member holds now: an article said again
// otherwise, and hashed again, sets back what the first one ruled, and the
// member keeps its verifier and its hasher.
#[test]
fn bytes_said_again_otherwise_are_ruled_as_they_now_are() {
    let (body, files) = set("again", 34);
    let mut job = job(&files);
    let member = job.member("member.bin", &body);
    bind(&mut job);
    download(&mut job, member, &body, &[], true);
    let version = job.object.hashing_version();
    // The same bytes again rule the same.
    download(&mut job, member, &body, &[], true);
    let mut changed = body.clone();
    changed[100] ^= 0x01;
    job.store.members.insert(member, changed.clone());
    let article = &changed[..ARTICLE];
    let range = ByteRange::at(0, ARTICLE as u64);
    job.object.feed(
        member,
        &[Segment {
            range,
            crc32: crate::grid::crc32(article),
            verified: true,
        }],
    );
    let hashing = job.object.hashing(member).expect("still hashed");
    job.object.hashed(member, range, hashing.hash(0, article));
    assert_eq!(job.object.hashing_version(), version);
    let outcome = job.object.repair(&mut job.store, Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { .. }),
        "{outcome:?}"
    );
    assert_eq!(job.store.members[&member], body);
}

#[test]
fn hashed_rulings_match_the_readback() {
    let (body, files) = set("oracle", 35);
    let mut held = body.clone();
    held[6_500] ^= 0x10;
    let ruled = |hash: bool| {
        let mut job = job(&files);
        let member = job.member("member.bin", &held);
        bind(&mut job);
        download(&mut job, member, &held, &[], hash);
        let outcome = job.object.repair(&mut job.store, Budget::default());
        (
            outcome,
            job.store.found.clone(),
            job.store.members[&member].clone(),
        )
    };
    let hashed = ruled(true);
    let read = ruled(false);
    assert_eq!(hashed, read);
    assert_eq!(hashed.2, body);
}

// An article fed again with no hash after it is forgotten: the extent it
// touches, ruled intact before, is read back at the ruling, and only it.
#[test]
fn bytes_fed_again_with_no_hash_are_read_back() {
    let (body, files) = set("forgotten", 36);
    let mut job = job(&files);
    let member = job.member("member.bin", &body);
    bind(&mut job);
    download(&mut job, member, &body, &[], true);
    let id = super::super::hashing::set_id(&job.object.front_sets()[0]);
    let all = job.object.hashers.ruled(member, &id, 0).expect("ruled");
    assert!(all.iter().all(|verdict| verdict == ExtentVerdict::Intact));
    let mut changed = body.clone();
    changed[100] ^= 0x01;
    job.store.members.insert(member, changed.clone());
    let article = &changed[..ARTICLE];
    job.object.feed(
        member,
        &[Segment {
            range: ByteRange::at(0, ARTICLE as u64),
            crc32: crate::grid::crc32(article),
            verified: true,
        }],
    );
    let ruled = job.object.hashers.ruled(member, &id, 0).expect("ruled");
    assert_eq!(ruled.get(0), Some(ExtentVerdict::Unknown));
    assert!(
        ruled
            .iter()
            .skip(1)
            .all(|verdict| verdict == ExtentVerdict::Intact)
    );
    let outcome = job.object.repair(&mut job.store, Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { .. }),
        "{outcome:?}"
    );
    assert_eq!(job.store.members[&member], body);
}

// An article decoded in several pieces is taken piece by piece in order;
// a piece that does not start where what is owed a hash starts is refused.
#[test]
fn an_article_hashed_in_pieces_is_taken_in_order() {
    let (body, files) = set("pieces", 37);
    let pieced = |in_order: bool| {
        let mut job = job(&files);
        let member = job.member("member.bin", &body);
        bind(&mut job);
        let hashing = job.object.hashing(member).expect("hashed");
        let bytes = &body[..2_048];
        let mut pieces: Vec<_> = [0..1_000, 1_000..2_048]
            .into_iter()
            .map(|range| {
                let hashed = hashing.hash(range.start as u64, &bytes[range.clone()]);
                (ByteRange::new(range.start as u64, range.end as u64), hashed)
            })
            .collect();
        job.object.feed(
            member,
            &[Segment {
                range: ByteRange::new(0, 2_048),
                crc32: crate::grid::crc32(bytes),
                verified: true,
            }],
        );
        if !in_order {
            pieces.reverse();
        }
        for (range, hashed) in pieces {
            job.object.hashed(member, range, hashed);
        }
        let id = super::super::hashing::set_id(&job.object.front_sets()[0]);
        let ruled = job.object.hashers.ruled(member, &id, 0);
        ruled.map(|ruled| ruled.iter().take(2).collect::<Vec<_>>())
    };
    assert_eq!(
        pieced(true),
        Some(vec![ExtentVerdict::Intact, ExtentVerdict::Intact])
    );
    // The second piece first is refused. The first is taken and completes
    // no extent, and what the second brought is forgotten at the ruling.
    assert_eq!(
        pieced(false),
        Some(vec![ExtentVerdict::Unknown, ExtentVerdict::Unknown])
    );
}

// A checkpoint keeps what was ruled: the restored object reads back only
// the extents no hash ruled, and writes the same rulings again.
#[test]
fn a_restart_reads_back_only_the_unruled_extents() {
    let (body, files) = set("restart", 38);
    let mut job = job(&files);
    let member = job.member("member.bin", &body);
    bind(&mut job);
    // The fifth article, 2800..3500, passed its CRC but was never hashed:
    // extents 2 and 3, 2048..4096, stay unknown.
    for (index, article) in body.chunks(ARTICLE).enumerate() {
        let offset = (index * ARTICLE) as u64;
        let range = ByteRange::at(offset, article.len() as u64);
        job.object.feed(
            member,
            &[Segment {
                range,
                crc32: crate::grid::crc32(article),
                verified: true,
            }],
        );
        if index != 4 {
            let hashing = job.object.hashing(member).expect("hashed");
            job.object
                .hashed(member, range, hashing.hash(offset, article));
        }
    }
    let facts = job.object.facts();
    job.object = super::super::facts::par3(&facts).expect("restores");
    // The restored object reads its sets from the volumes again.
    for (&volume, bytes) in &job.store.volumes {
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
        job.object.volume_closed(volume, &mut Vec::new());
    }
    bind(&mut job);
    assert_eq!(job.object.facts(), facts);
    let outcome = job.object.repair(&mut job.store, Budget::default());
    assert_eq!(outcome, RepairOutcome::Clean);
    assert_eq!(job.store.read_bytes, 2 * BLOCK);
}

// A bind with nothing changed weighs no path.
#[test]
fn a_bind_that_moved_nothing_weighs_nothing() {
    let (body, files) = set("unchanged", 39);
    let mut job = job(&files);
    let member = job.member("member.bin", &body);
    bind(&mut job);
    assert!(job.object.hashing(member).is_some());
    let weighed = job.object.hashers.weighed;
    let version = job.object.hashing_version();
    bind(&mut job);
    bind(&mut job);
    assert_eq!(job.object.hashers.weighed, weighed);
    assert_eq!(job.object.hashing_version(), version);
}
