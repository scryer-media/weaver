// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The recovery volumes a set wants are raised by row, per cohort, for
// damage as for refusals. A set of 128 blocks dealt round two FFT cohorts,
// with 15 rows of recovery cut into volumes of 1, 2, 4 and 8 rows: each row
// brings one recovery block to each cohort.

use std::sync::Arc;

use par3_rs::creation::{CreationCodec, CreationOptions, CreationPlan, CreationSource};
use par3_rs::source::{MemorySourceAccess, SourceId};
use par3_rs::{PacketType, ScanLimits};
use weaver_graph::recovery::RepairOutcome;
use weaver_graph::{Budget, ByteRange, Object, Provenance, Recovery, VolumeIndex};

use super::{bind, deliver, now, par3_downloading};
use crate::par3::Par3;
use crate::testing::{Job, payload};

const BLOCK: u64 = 64;
const BLOCKS: u64 = 128;

// The set over one.bin: FFT of two cohorts, 30 recovery blocks, the index
// first.
pub(super) fn two_cohorts(body: &[u8]) -> Vec<(String, Vec<u8>)> {
    let mut access = MemorySourceAccess::default();
    access.insert(SourceId(1), 1, body.to_vec().into());
    let sources = [CreationSource {
        name: "one.bin".into(),
        source: SourceId(1),
    }];
    let options = CreationOptions {
        block_size: BLOCK,
        codec: CreationCodec::Fft {
            capacity_log2: 5,
            interleave: 1,
        },
        recovery_count: 30,
        ..CreationOptions::default()
    };
    let plan = CreationPlan::build(Arc::new(access), &sources, options).unwrap();
    assert_eq!(plan.requirements().cohorts, 2);
    let out = tempfile::tempdir().unwrap();
    let written = plan.execute(&out.path().join("raise"), out.path()).unwrap();
    let mut outputs: Vec<(String, Vec<u8>)> = written
        .iter()
        .map(|path| {
            (
                path.file_name().unwrap().to_str().unwrap().to_owned(),
                std::fs::read(path).unwrap(),
            )
        })
        .collect();
    outputs.sort_by_key(|(name, _)| (name != "raise.par3", name.clone()));
    outputs
}

// The rows each raised volume's name says it carries, smallest first.
fn raised_rows(job: &Job<Par3>) -> Vec<u64> {
    let mut rows: Vec<u64> = now(job)
        .iter()
        .map(|volume| job.object.volumes[volume.0 as usize].named_rows.unwrap())
        .collect();
    rows.sort_unstable();
    rows
}

// The volume whose name says it carries `rows` rows, and its bytes.
pub(super) fn volume_of(
    job: &Job<Par3>,
    volumes: &[VolumeIndex],
    files: &[(String, Vec<u8>)],
    rows: u64,
) -> (VolumeIndex, Vec<u8>) {
    let at = volumes
        .iter()
        .position(|volume| job.object.volumes[volume.0 as usize].named_rows == Some(rows))
        .unwrap();
    (volumes[at], files[at + 1].1.clone())
}

// The rest of the volume past its head, but for `hole`; then it closes.
pub(super) fn bring_but(job: &mut Job<Par3>, volume: VolumeIndex, bytes: &[u8], hole: ByteRange) {
    let len = bytes.len() as u64;
    for span in [
        ByteRange::new(64, hole.start.max(64)),
        ByteRange::new(hole.end.max(64), len),
    ] {
        if !span.is_empty() {
            deliver(job, volume, bytes, span);
        }
    }
    job.object.volume_closed(volume, &mut Vec::new());
}

// The job, its member, the set's volumes, its files and the member's true
// bytes.
pub(super) type Damaged = (
    Job<Par3>,
    weaver_graph::MemberId,
    Vec<VolumeIndex>,
    Vec<(String, Vec<u8>)>,
    Vec<u8>,
);

// The set with every volume's head in hand, and one.bin arriving whole but
// for `damaged`, whose blocks came wrong.
pub(super) fn damaged(damaged: &[u64]) -> Damaged {
    let one = payload(81, (BLOCKS * BLOCK) as usize);
    let files = two_cohorts(&one);
    assert_eq!(files.len(), 5, "{:?}", names(&files));
    let (mut job, member, volumes) = par3_downloading(&one, &files, ByteRange::new(0, 0));
    let mut wrong = one.clone();
    for block in damaged {
        let at = (block * BLOCK + 9) as usize;
        wrong[at] ^= 0x42;
        job.arrive(
            member,
            at as u64 - 9,
            &wrong[at - 9..at + 1],
            Provenance::Damaged,
        );
    }
    job.store.members.insert(member, wrong);
    bind(&mut job);
    (job, member, volumes, files, one)
}

fn names(files: &[(String, Vec<u8>)]) -> Vec<&str> {
    files.iter().map(|(name, _)| name.as_str()).collect()
}

// Blocks 10 and 12, both of the first cohort, came damaged: the first
// repair waits, two rows short, and raises the volume of two rows only;
// with it in hand the next rebuilds both.
#[test]
fn two_damaged_blocks_of_one_cohort_raise_the_volume_of_two_rows() {
    let (mut job, member, volumes, files, one) = damaged(&[10, 12]);
    assert!(now(&job).is_empty(), "nothing raised before a repair");
    let outcome = job.object.repair(&mut job.store, Budget::default());
    assert_eq!(outcome, RepairOutcome::Waiting);
    assert_eq!(raised_rows(&job), [2]);
    let (volume, bytes) = volume_of(&job, &volumes, &files, 2);
    bring_but(&mut job, volume, &bytes, ByteRange::new(0, 0));
    assert_eq!(
        job.object.repair(&mut job.store, Budget::default()),
        RepairOutcome::Repaired { slices: 2 }
    );
    assert!(job.store.members[&member] == one);
    assert!(now(&job).is_empty(), "a rebuilt set asks for no more");
}

// The volume of two rows arrives with a hole over its first recovery
// block, of the first cohort: that cohort holds one block for its two lost,
// so the set still waits, and raises the volume of one row only.
#[test]
fn a_hole_over_a_raised_volumes_first_block_raises_one_row_more() {
    let (mut job, member, volumes, files, one) = damaged(&[10, 12]);
    assert_eq!(
        job.object.repair(&mut job.store, Budget::default()),
        RepairOutcome::Waiting
    );
    let (volume, bytes) = volume_of(&job, &volumes, &files, 2);
    let first = par3_rs::scan_packets_with_limits(&bytes, &ScanLimits::default())
        .unwrap()
        .into_iter()
        .find(|(_, packet)| packet.packet_type() == PacketType::RecoveryData)
        .map(|(at, _)| at)
        .unwrap();
    bring_but(&mut job, volume, &bytes, ByteRange::at(first + 80, 16));
    assert_eq!(
        job.object.repair(&mut job.store, Budget::default()),
        RepairOutcome::Waiting
    );
    assert_eq!(raised_rows(&job), [1]);
    let (volume, bytes) = volume_of(&job, &volumes, &files, 1);
    bring_but(&mut job, volume, &bytes, ByteRange::new(0, 0));
    assert_eq!(
        job.object.repair(&mut job.store, Budget::default()),
        RepairOutcome::Repaired { slices: 2 }
    );
    assert!(job.store.members[&member] == one);
}

// Twenty blocks refused, ten in each cohort, need ten rows of the fifteen
// the volumes bring: not impossible, and the volumes of four and eight rows
// are raised before any repair; with them the first repair rebuilds all.
#[test]
fn twenty_refused_blocks_over_two_cohorts_raise_ten_rows() {
    let one = payload(82, (BLOCKS * BLOCK) as usize);
    let files = two_cohorts(&one);
    let lost = ByteRange::new(40 * BLOCK, 60 * BLOCK);
    let (mut job, member, volumes) = par3_downloading(&one, &files, lost);
    Recovery::refused(&mut job.object, member, lost);
    assert_eq!(job.object.refused_blocks, 20);
    assert_eq!(job.object.refused_rows, 10);
    assert!(
        !matches!(job.object.outcome(), Some(RepairOutcome::Impossible { .. })),
        "{:?}",
        job.object.outcome()
    );
    assert_eq!(raised_rows(&job), [4, 8]);
    for rows in [4, 8] {
        let (volume, bytes) = volume_of(&job, &volumes, &files, rows);
        bring_but(&mut job, volume, &bytes, ByteRange::new(0, 0));
    }
    assert_eq!(
        job.object.repair(&mut job.store, Budget::default()),
        RepairOutcome::Repaired { slices: 20 }
    );
    assert!(job.store.members[&member] == one);
}
