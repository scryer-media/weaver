// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The job keeps its root sets' hashers by posted file, and asks a set
// again only where it visits that set: a set whose answer moves has its own
// entries made again and no other set's, and a restored job has its
// hashers before any article. An article decoded in several pieces is
// handed to its set piece after piece.

use std::sync::Arc;

use weaver_graph::holds::{HoldBudgets, HoldsAccountant};
use weaver_graph::{MemberId, NodeId};

use super::verification_tests::rows;
use super::{Caps, GraphJob, Pending, RootFile, Storage};
use crate::pipeline::graph::checkpoint;
use crate::pipeline::graph::engine::echo::Echoes;
use crate::pipeline::graph::engine::{DecodePool, RunMail, Runs};
use crate::pipeline::graph::namespace::NamespaceWriter;
use crate::pipeline::graph::root::tests::{decoded, file};
use crate::pipeline::graph::status::RepairSlots;
use crate::pipeline::tests::engines::harness::{
    ARTICLE, Post, par2_set_indexed, par3_set, payload,
};
use weaver_server_disk::operations::disk::CapacityReader;

// Two plain files, each with a PAR3 set of its own, which the root's one
// PAR3 object holds: the root's volumes 0 and 1 are the files, 2 and 3 the
// sets' indexes.
const A: u32 = 0;
const B: u32 = 1;
const A_INDEX: u32 = 2;
const B_INDEX: u32 = 3;

struct Two {
    job: GraphJob,
    files: Vec<RootFile>,
    indexes: [Post; 2],
    _directory: tempfile::TempDir,
}

fn sizes(post: &Post) -> Vec<u32> {
    post.articles(ARTICLE)
        .map(|bytes| bytes.len() as u32)
        .collect()
}

fn accountant() -> Arc<HoldsAccountant> {
    Arc::new(HoldsAccountant::new(HoldBudgets {
        resident_limit: u64::MAX,
        scratch_total: u64::MAX,
        scratch_ceiling: u64::MAX,
        disk_reserve: 0,
    }))
}

fn intake(job: &mut GraphJob, volume: u32, post: &Post) {
    let length = post.bytes.len() as u64;
    for (ordinal, bytes) in post.articles(ARTICLE).enumerate() {
        let offset = (ordinal * post.article(ARTICLE)) as u64;
        job.intake(
            decoded(volume, ordinal as u32, offset, bytes, Some(length)),
            &mut RepairSlots::default(),
            0,
        )
        .unwrap();
    }
}

// The same, `a.bin`'s set a PAR2 one carrying its BLAKE3 index when
// `par2`: the root then holds a PAR2 object and a PAR3 one.
fn two() -> Two {
    with(false)
}

fn with(par2: bool) -> Two {
    made(par2.then_some(ARTICLE as u64))
}

// `with`, `a.bin`'s set a PAR2 one of slices `slice` long when given.
fn made(par2: Option<u64>) -> Two {
    let a = payload(3 * ARTICLE, 61);
    let b = payload(3 * ARTICLE, 62);
    let a_set = match par2 {
        Some(slice) => par2_set_indexed("a", &[("a.bin", &a)], slice, 1),
        None => par3_set("a", &[("a.bin", &a)], 1),
    };
    let b_set = par3_set("b", &[("b.bin", &b)], 1);
    let [a_index, ..] = <[Post; 2]>::try_from(a_set).ok().unwrap();
    let [b_index, ..] = <[Post; 2]>::try_from(b_set).ok().unwrap();
    let article = ARTICLE as u32;
    let files = vec![
        file("a.bin", &[article; 3]),
        file("b.bin", &[article; 3]),
        file(&a_index.name, &sizes(&a_index)),
        file(&b_index.name, &sizes(&b_index)),
    ];
    let directory = tempfile::tempdir().unwrap();
    let writer = NamespaceWriter::new(
        1,
        weaver_server_disk::store::Location::local(directory.path().to_owned()),
        accountant(),
        CapacityReader::unknown(),
    );
    let runs = Runs::new(1, 0, RunMail::default().sender(), DecodePool::unbounded());
    let job = GraphJob::new(
        &files,
        Box::new(Echoes {
            volumes: 1,
            ..Default::default()
        }),
        writer,
        runs,
        u32::MAX,
    );
    Two {
        job,
        files,
        indexes: [a_index, b_index],
        _directory: directory,
    }
}

fn set_of(job: &GraphJob, file: u32) -> NodeId {
    let hashers = job.hashers_of(file).expect("the file is hashed");
    assert_eq!(hashers.len(), 1);
    assert_eq!(hashers[0].1, MemberId(file));
    hashers[0].0
}

// A set that comes to hash its members makes their entries and leaves the
// entries of every other set as they were.
#[test]
fn a_set_that_moves_replaces_only_its_own_entries() {
    let Two {
        mut job, indexes, ..
    } = with(true);
    intake(&mut job, A_INDEX, &indexes[0]);
    let a = job.hashers_of(A).expect("the PAR2 set hashes a.bin");
    assert!(job.hashers_of(B).is_none());
    intake(&mut job, B_INDEX, &indexes[1]);
    let b = job.hashers_of(B).expect("the PAR3 set hashes b.bin");
    assert!(Arc::ptr_eq(&a, &job.hashers_of(A).unwrap()));
    assert_ne!(set_of(&job, A), set_of(&job, B));
    assert!(Arc::ptr_eq(&b, &job.hashers_of(B).unwrap()));
}

// A job restored from its checkpoint holds its sets' hashers once their
// indexes are read back, before it takes in any article.
#[tokio::test]
async fn a_restored_job_has_its_hashers_before_any_article() {
    let Two {
        mut job,
        files,
        indexes,
        _directory: directory,
    } = two();
    intake(&mut job, A_INDEX, &indexes[0]);
    intake(&mut job, B_INDEX, &indexes[1]);
    assert!(job.hashers_of(A).is_some() && job.hashers_of(B).is_some());
    let checkpoint = Pending::default();
    assert!(checkpoint.put(&job, Vec::new()));
    let snapshot = checkpoint::snapshot(&rows(checkpoint.take().0.unwrap())).unwrap();
    drop(job);
    let mut mail = RunMail::default();
    let mut restored = GraphJob::restore(
        &snapshot,
        &files,
        1,
        Storage {
            working_dir: weaver_server_disk::store::Location::local(directory.path().to_owned()),
            output: None,
            accountant: accountant(),
            decode: DecodePool::unbounded(),
            free_disk: CapacityReader::unknown(),
            slots: 1,
            mail: mail.sender(),
            passwords: Vec::new(),
            caps: Caps::unbounded(),
            nesting: u32::MAX,
            hardware: Default::default(),
            metrics: None,
            data_dir: None,
            window_ledger: Default::default(),
            disk: None,
        },
        0,
    )
    .unwrap()
    .job;
    // The sets come back from their indexes read back off disk; no article
    // of either file is taken in.
    let mut slots = RepairSlots::default();
    restored.lend(&mut slots, 1).unwrap();
    while restored.hashers_of(A).is_none() || restored.hashers_of(B).is_none() {
        let said = mail.recv().await.unwrap();
        restored.run_said(said, &mut slots, 1).unwrap();
    }
    assert_eq!(set_of(&restored, A), set_of(&restored, B));
}

// An article decoded in several batches is hashed batch by batch where it
// is decoded, and its set takes the batches in the order they were hashed:
// three such articles over slices that straddle them rule every slice, and
// the set's hasher stands down. Handed in another order, the set refuses
// what does not start where it is owed, and its slices stay open.
#[test]
fn an_article_decoded_in_batches_rules_its_slices() {
    use crate::pipeline::{
        DecodeResult, DecodedChunk, HashingSnapshot, SegmentEncoding, YencLayoutAssertions,
        hash_decoded,
    };
    use weaver_server_base::jobs::ids::{JobId, NzbFileId, SegmentId};

    const SLICE: u64 = 48;
    let a = payload(3 * ARTICLE, 61);
    let ruled = |in_order: bool| {
        let Two {
            mut job, indexes, ..
        } = made(Some(SLICE));
        intake(&mut job, A_INDEX, &indexes[0]);
        let entries = job.hashers_of(A).expect("the PAR2 set hashes a.bin");
        let hashing = entries[0].2.clone();
        for (ordinal, bytes) in a.chunks(ARTICLE).enumerate() {
            let offset = (ordinal * ARTICLE) as u64;
            let mut snapshot = HashingSnapshot::default();
            snapshot.insert(A, job.hashers_of(A).expect("hashed"));
            let (front, back) = bytes.split_at(20);
            let data = DecodedChunk::from(vec![Box::<[u8]>::from(front), Box::<[u8]>::from(back)]);
            assert!(matches!(data, DecodedChunk::Batches { .. }));
            let mut result = DecodeResult {
                segment_id: SegmentId {
                    file_id: NzbFileId {
                        job_id: JobId(1),
                        file_index: A,
                    },
                    segment_number: ordinal as u32,
                },
                raw_size: bytes.len() as u64,
                encoding: SegmentEncoding::Yenc,
                yenc_layout: YencLayoutAssertions {
                    file_size: a.len() as u64,
                    part: Some(ordinal as u32 + 1),
                    total: Some(3),
                    begin: Some(offset + 1),
                    end: Some(offset + bytes.len() as u64),
                },
                crc_valid: true,
                truncation_suspected: false,
                part_crc_verified: true,
                part_crc: 0,
                expected_file_crc: None,
                data,
                yenc_name: String::new(),
                checkpoint_plan: weaver_yenc::CheckpointPlan::None,
                segments: Vec::new(),
                hashed: Default::default(),
            };
            hash_decoded(&snapshot, &mut result);
            let mut hashed = result.hashed.expect("hashed");
            assert_eq!(hashed.results.len(), 2);
            if !in_order {
                hashed.results.reverse();
            }
            // The decoder's checksum of the whole article, as it makes one
            // before it knows the set's slices.
            let mut article = decoded(A, ordinal as u32, offset, bytes, Some(a.len() as u64));
            article.segments = vec![weaver_graph::Segment {
                range: weaver_graph::ByteRange::at(offset, bytes.len() as u64),
                crc32: par2_rs::checksum::crc32(bytes),
                verified: true,
            }];
            job.intake_hashed(article, Some(hashed), &mut RepairSlots::default(), 0)
                .unwrap();
        }
        // A member whose every slice is ruled hashes nothing more.
        hashing.hash(0, &a[..8]).is_empty()
    };
    assert!(ruled(true));
    assert!(!ruled(false));
}
