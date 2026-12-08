// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a repair holds and reads stays with what it needs: an FFT decode
// runs within the memory granted, a cohort reads as many recovery blocks as
// it lost, only intact extents an unproven one names are held for copying,
// and a scan holds one copy of a description however many a volume repeats.

use std::sync::Arc;

use par3_rs::ScanLimits;
use par3_rs::creation::{CreationCodec, CreationOptions, CreationPlan, CreationSource};
use par3_rs::source::{MemorySourceAccess, SourceId};
use weaver_graph::recovery::{MemberAccess, RepairOutcome};
use weaver_graph::{Budget, ByteRange, MemberId, ObjectId, Recovery, VolumeIndex};

use super::super::rebuild::{DECODED, HELD};
use super::super::volumes::{self, SCAN_PEAK};
use super::super::{MAX_SETS, Par3};
use crate::par3::columns::WHOLE;
use crate::testing::{Job, Store, par3_set, payload};

const OWN: ObjectId = ObjectId(11);
const MIB: u64 = 1 << 20;

// The set the creator makes over `files` with `codec`, blocks of `block`
// bytes and `recovery` recovery blocks, the index first.
fn made(
    stem: &str,
    files: &[(&str, &[u8])],
    block: u64,
    codec: CreationCodec,
    recovery: Option<u64>,
) -> Vec<(String, Vec<u8>)> {
    let mut access = MemorySourceAccess::default();
    let mut sources = Vec::new();
    for (index, (name, bytes)) in files.iter().enumerate() {
        let source = SourceId(index as u64 + 1);
        access.insert(source, 1, bytes.to_vec().into());
        sources.push(CreationSource {
            name: (*name).into(),
            source,
        });
    }
    let options = CreationOptions {
        block_size: block,
        codec,
        recovery_count: recovery.unwrap_or(0),
        ..CreationOptions::default()
    };
    let access = Arc::new(access);
    let plan = match recovery {
        Some(_) => CreationPlan::build(access, &sources, options),
        None => CreationPlan::build_with_recovery_percent(access, &sources, options, 10),
    }
    .unwrap();
    let out = tempfile::tempdir().unwrap();
    let written = plan.execute(&out.path().join(stem), out.path()).unwrap();
    let mut outputs: Vec<(String, Vec<u8>)> = written
        .iter()
        .map(|path| {
            (
                path.file_name().unwrap().to_str().unwrap().to_owned(),
                std::fs::read(path).unwrap(),
            )
        })
        .collect();
    outputs.sort_by_key(|(name, _)| (name != &format!("{stem}.par3"), name.clone()));
    outputs
}

// The namespace, with the bytes read of the volumes counted.
struct Counted {
    store: Store,
    volume_bytes: u64,
}

impl MemberAccess for Counted {
    fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
        self.store.read(member, range, into)
    }
    fn write_repaired(&mut self, member: MemberId, offset: u64, bytes: &[u8]) {
        self.store.write_repaired(member, offset, bytes);
    }
    fn length(&self, member: MemberId) -> Option<u64> {
        self.store.length(member)
    }
    fn arrived(&self, member: MemberId, range: ByteRange, out: &mut Vec<ByteRange>) {
        self.store.arrived(member, range, out);
    }
    fn read_volume(&mut self, volume: VolumeIndex, range: ByteRange, into: &mut Vec<u8>) -> bool {
        self.volume_bytes += range.len();
        self.store.read_volume(volume, range, into)
    }
}

// Sixteen blocks of a mebibyte under one FFT cohort of sixteen recovery
// blocks; the member arrives with `damaged` blocks wrong, and is repaired
// by whole blocks under `budget`. The outcome and the bytes read of the
// volumes.
fn fft_repair(damaged: &[u64], budget: Budget) -> (RepairOutcome, u64) {
    let body = payload(91, (16 * MIB) as usize);
    let fft = CreationCodec::Fft {
        capacity_log2: 4,
        interleave: 0,
    };
    let files = made("grant", &[("grant.bin", &body)], MIB, fft, Some(16));
    let mut job = Job::new(Par3::new(OWN), OWN);
    for (name, bytes) in &files {
        job.volume(name, bytes, 64 << 10, false);
    }
    let mut wrong = body.clone();
    for block in damaged {
        wrong[(block * MIB + 5) as usize] ^= 0x42;
    }
    let member = job.member("grant.bin", &wrong);
    job.object.bind(&mut job.namespace, &mut Vec::new());
    let mut counted = Counted {
        store: std::mem::take(&mut job.store),
        volume_bytes: 0,
    };
    WHOLE.with(|only| only.set(true));
    DECODED.with(|decoded| decoded.set(None));
    let outcome = job.object.repair(&mut counted, budget);
    WHOLE.with(|only| only.set(false));
    assert_eq!(counted.store.members[&member], body);
    (outcome, counted.volume_bytes)
}

// Under a grant far narrower than a block, the FFT decode still rebuilds,
// its stripes narrowed, and its budget is the grant and never passed it.
#[test]
fn an_fft_decode_runs_within_the_memory_granted() {
    let grant = 256 << 10;
    let budget = Budget {
        memory_bytes: Some(grant),
        ..Budget::default()
    };
    let (outcome, _) = fft_repair(&[2, 9], budget);
    assert_eq!(outcome, RepairOutcome::Repaired { slices: 2 });
    let (limit, peak) = DECODED.with(std::cell::Cell::get).unwrap();
    assert_eq!(limit as u64, grant);
    assert!(peak > 0 && peak as u64 <= grant, "{peak}");
}

// Two blocks lost in a cohort of sixteen recovery blocks read two of them,
// not the sixteen: each is read whole to authenticate and again as the
// decoder takes it, so what the damaged repair reads past the clean one is
// under five blocks' worth.
#[test]
fn an_fft_cohort_reads_as_many_recovery_blocks_as_it_lost() {
    let (clean, scanned) = fft_repair(&[], Budget::default());
    assert_eq!(clean, RepairOutcome::Clean);
    let (outcome, read) = fft_repair(&[2, 9], Budget::default());
    assert_eq!(outcome, RepairOutcome::Repaired { slices: 2 });
    let spent = read - scanned;
    assert!((2 * MIB..5 * MIB).contains(&spent), "{spent}");
}

// One damaged block of many: the intact extents are not held for copying,
// since none carries the damaged block's bytes.
#[test]
fn only_intact_extents_an_unproven_one_names_are_held() {
    let block = 1024;
    let body = payload(92, 64 * block);
    let files = par3_set("held", &[("held.bin", &body)], block as u64, 2);
    let mut job = Job::new(Par3::new(OWN), OWN);
    for (name, bytes) in &files {
        job.volume(name, bytes, 64 << 10, false);
    }
    let mut wrong = body.clone();
    wrong[7 * block + 3] ^= 0x42;
    let member = job.member("held.bin", &wrong);
    job.object.bind(&mut job.namespace, &mut Vec::new());
    HELD.with(|held| held.set(usize::MAX));
    let outcome = job.object.repair(&mut job.store, Budget::default());
    assert_eq!(outcome, RepairOutcome::Repaired { slices: 1 });
    assert_eq!(job.store.members[&member], body);
    assert_eq!(HELD.with(std::cell::Cell::get), 0);
}

// The most a read of the volume holds of what it scanned.
fn scan_peak(store: &mut Store, volume: VolumeIndex) -> usize {
    let len = store.volumes[&volume].len() as u64;
    let spans = vec![(volume, ByteRange::new(0, len))];
    let read = volumes::read(spans, ScanLimits::default(), MAX_SETS, store);
    assert_eq!(read.sets.len(), 1);
    SCAN_PEAK.with(std::cell::Cell::get)
}

// A span of eight copies of the index holds one copy of its description:
// at most what a span of one copy and as many bytes of nothing beside it
// holds, the scanner's own buffers being the same for both, and two copies
// more.
#[test]
fn a_span_of_many_description_copies_holds_one() {
    let block = 64;
    let body = payload(93, 4_000 * block);
    let files = made(
        "copies",
        &[("copies.bin", &body)],
        block as u64,
        CreationCodec::FftAuto,
        None,
    );
    let index = &files[0].1;
    let mut store = Store::default();
    store.volumes.insert(VolumeIndex(0), index.repeat(8));
    let mut once = index.clone();
    once.resize(8 * index.len(), 0);
    store.volumes.insert(VolumeIndex(1), once);
    let many = scan_peak(&mut store, VolumeIndex(0));
    let one = scan_peak(&mut store, VolumeIndex(1));
    assert!(many <= one + 2 * index.len(), "{many} {one}");
}
