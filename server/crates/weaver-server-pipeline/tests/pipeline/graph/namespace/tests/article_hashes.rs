// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What the decoder hashed of an article reaches the set that wanted it
// once, right after the set is fed those bytes, and only when they are
// placed fresh where they were hashed.

use super::*;
use crate::pipeline::ArticleHashes;
use weaver_graph::Hashed;

// The article `bytes` at `offset`, hashed for the root's one set as the
// pretend value `value`.
fn hashes(job: &Job, member: MemberId, offset: u64, bytes: &[u8], value: u64) -> ArticleHashes {
    let set = job.tree.recovery_nodes(NodeId::ROOT)[0];
    let range = ByteRange::at(offset, bytes.len() as u64);
    ArticleHashes {
        offset,
        len: bytes.len() as u64,
        results: vec![(set, member, range, Hashed::new(value))],
    }
}

fn send_hashed(
    job: &mut Job,
    member: MemberId,
    at: u64,
    hashed: ArticleHashes,
    bytes: &[u8],
    provenance: Provenance,
) {
    job.writer
        .hashed_arrival(member, (!hashed.is_empty()).then(|| Box::new(hashed)));
    job.send(member, at, bytes, provenance);
    job.writer.hashed_arrival_done();
}

fn heard(job: &Job) -> Vec<(MemberId, ByteRange, u64)> {
    job.par.lock().unwrap().hashed.clone()
}

#[test]
fn a_fresh_article_hands_its_hash_to_its_set_once() {
    let mut job = Job::new(PLENTY).with_set(None);
    let member = job.member("video.mkv", Some(12));
    let hashed = hashes(&job, member, 0, b"fresh", 7);
    send_hashed(&mut job, member, 0, hashed, b"fresh", Provenance::Fresh);
    // A later article that brought no hash hands nothing.
    job.send(member, 5, b"more", Provenance::Fresh);
    assert_eq!(heard(&job), vec![(member, ByteRange::new(0, 5), 7)]);
    assert_eq!(job.par.lock().unwrap().fed.len(), 2);
}

#[test]
fn damaged_repaired_or_misplaced_bytes_hand_no_hash() {
    let mut job = Job::new(PLENTY).with_set(None);
    let member = job.member("video.mkv", Some(16));
    let damaged = hashes(&job, member, 0, b"bad", 1);
    send_hashed(&mut job, member, 0, damaged, b"bad", Provenance::Damaged);
    let repaired = hashes(&job, member, 3, b"fix", 2);
    send_hashed(&mut job, member, 3, repaired, b"fix", Provenance::Repaired);
    // Hashed as if at 7, placed at 6.
    let moved = hashes(&job, member, 7, b"late", 3);
    send_hashed(&mut job, member, 6, moved, b"late", Provenance::Fresh);
    // Hashed over fewer bytes than were placed.
    let short = hashes(&job, member, 10, b"sh", 4);
    send_hashed(&mut job, member, 10, short, b"shrt", Provenance::Fresh);
    assert!(heard(&job).is_empty());
    assert_eq!(
        job.par.lock().unwrap().fed.len(),
        4,
        "every arrival is still fed"
    );
}

#[test]
fn a_member_the_set_does_not_cover_hands_no_hash() {
    let mut job = Job::new(PLENTY).with_set(None);
    let uncovered = job.member("other.mkv", Some(2));
    let hashed = hashes(&job, uncovered, 0, b"no", 5);
    send_hashed(&mut job, uncovered, 0, hashed, b"no", Provenance::Fresh);
    assert!(heard(&job).is_empty());
}

#[test]
fn a_hash_meant_for_another_member_is_not_handed() {
    let mut job = Job::new(PLENTY).with_set(None);
    let member = job.member("video.mkv", Some(5));
    let other = job.member("extra.mkv", Some(5));
    let hashed = hashes(&job, other, 0, b"fresh", 6);
    send_hashed(&mut job, member, 0, hashed, b"fresh", Provenance::Fresh);
    assert!(heard(&job).is_empty());
}
