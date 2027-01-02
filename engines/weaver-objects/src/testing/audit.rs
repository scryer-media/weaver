// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The calls one verification of a clean set and one repair make on the
// namespace, by kind: member reads, the files those reads would open (one
// each time the reads move to another member, as the namespace keeps one
// open), the handles handed out (each a file opened), recovery volume
// reads, writes, length lookups and readahead advice. Each format, on flash
// and on a spinning disk, inside a pool of four.

use std::cell::Cell;

use weaver_graph::recovery::{
    Aside, MemberAccess, RepairOperation, RepairOutcome, RepairStep, SharedRead,
};
use weaver_graph::{Budget, ByteRange, MemberId, Object, ObjectId, Recovery, Storage, VolumeIndex};

use super::{Job, Store, par2_set, par3_set, payload};

#[derive(Default, Debug)]
struct Calls {
    reads: u64,
    read_bytes: u64,
    opens: u64,
    handles: u64,
    volume_reads: u64,
    volume_bytes: u64,
    writes: u64,
    write_bytes: u64,
    lengths: Cell<u64>,
    advised: Cell<u64>,
}

struct Counting<'a> {
    store: &'a mut Store,
    calls: Calls,
    open: Option<MemberId>,
}

impl MemberAccess for Counting<'_> {
    fn repair_error(
        &mut self,
        operation: RepairOperation,
        context: &str,
        error: &dyn std::error::Error,
    ) {
        self.store.repair_error(operation, context, error);
    }

    fn read(&mut self, member: MemberId, range: ByteRange, into: &mut Vec<u8>) -> bool {
        self.calls.reads += 1;
        self.calls.read_bytes += range.len();
        if self.open != Some(member) {
            self.open = Some(member);
            self.calls.opens += 1;
        }
        self.store.read(member, range, into)
    }

    fn write_repaired(&mut self, member: MemberId, offset: u64, bytes: &[u8]) {
        self.calls.writes += 1;
        self.calls.write_bytes += bytes.len() as u64;
        self.store.write_repaired(member, offset, bytes);
    }

    fn found_damaged(&mut self, member: MemberId, range: ByteRange) {
        self.store.found_damaged(member, range);
    }

    fn length(&self, member: MemberId) -> Option<u64> {
        self.calls.lengths.set(self.calls.lengths.get() + 1);
        self.store.length(member)
    }

    fn withheld(&self, member: MemberId) -> bool {
        self.store.withheld(member)
    }

    fn arrived(&self, member: MemberId, range: ByteRange, out: &mut Vec<ByteRange>) {
        self.store.arrived(member, range, out);
    }

    fn set_aside(&mut self, length: u64) -> Option<Aside> {
        self.store.set_aside(length)
    }

    fn write_aside(&mut self, aside: &Aside, offset: u64, bytes: &[u8]) -> bool {
        self.store.write_aside(aside, offset, bytes)
    }

    fn read_aside(&mut self, aside: &Aside, range: ByteRange, into: &mut Vec<u8>) -> bool {
        self.store.read_aside(aside, range, into)
    }

    fn keep_aside(&mut self, aside: Aside, member: MemberId, length: u64) {
        self.store.keep_aside(aside, member, length);
    }

    fn will_write(&mut self, bytes: u64) {
        self.store.will_write(bytes);
    }

    fn read_volume(&mut self, volume: VolumeIndex, range: ByteRange, into: &mut Vec<u8>) -> bool {
        self.calls.volume_reads += 1;
        self.calls.volume_bytes += range.len();
        self.store.read_volume(volume, range, into)
    }

    fn planned(&mut self, steps: &[(RepairStep, std::time::Duration)]) {
        self.store.planned(steps);
    }

    fn shared(&mut self, member: MemberId, ranges: &[ByteRange]) -> Option<Box<dyn SharedRead>> {
        let handle = self.store.shared(member, ranges);
        if handle.is_some() {
            self.calls.handles += 1;
        }
        handle
    }

    fn advise(&self, member: MemberId, range: ByteRange) -> bool {
        self.calls.advised.set(self.calls.advised.get() + 1);
        self.store.advise(member, range)
    }
}

const MIB: usize = 1 << 20;
const FILES: usize = 8;

fn originals() -> Vec<(String, Vec<u8>)> {
    (0..FILES)
        .map(|file| {
            (
                format!("m{file}.bin"),
                payload(60 + file as u64, 2 * MIB + 77),
            )
        })
        .collect()
}

fn audit<O: Object + Recovery>(
    label: &str,
    mut job: Job<O>,
    flip: &[(usize, usize)],
    storage: Storage,
) {
    let mut members = Vec::new();
    for (index, (name, bytes)) in originals().iter().enumerate() {
        let mut bytes = bytes.clone();
        for &(file, at) in flip {
            if file == index {
                bytes[at] ^= 0x5a;
            }
        }
        members.push(job.member(name, &bytes));
    }
    job.object.bind(&mut job.namespace, &mut Vec::new());
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(4)
        .build()
        .unwrap();
    let budget = Budget {
        memory_bytes: Some(128 << 20),
        threads: 4,
        storage,
        ..Budget::default()
    };
    let shared_before = job
        .store
        .shared
        .0
        .load(std::sync::atomic::Ordering::Relaxed);
    let mut counting = Counting {
        store: &mut job.store,
        calls: Calls::default(),
        open: None,
    };
    let outcome = pool.install(|| job.object.repair(&mut counting, budget));
    let calls = counting.calls;
    let shared_reads = job
        .store
        .shared
        .0
        .load(std::sync::atomic::Ordering::Relaxed)
        - shared_before;
    let shared_bytes = job
        .store
        .shared
        .1
        .load(std::sync::atomic::Ordering::Relaxed);
    if flip.is_empty() {
        assert_eq!(outcome, RepairOutcome::Clean, "{label}");
    } else {
        assert!(
            matches!(outcome, RepairOutcome::Repaired { .. }),
            "{label}: {outcome:?}"
        );
    }
    println!(
        "{label} {storage:?}: {outcome:?}; member reads {} of {} B, opens {}, handles {} \
         (reads {shared_reads} of {shared_bytes} B), volume reads {} of {} B, writes {} of {} B, \
         lengths {}, advised {}",
        calls.reads,
        calls.read_bytes,
        calls.opens,
        calls.handles,
        calls.volume_reads,
        calls.volume_bytes,
        calls.writes,
        calls.write_bytes,
        calls.lengths.get(),
        calls.advised.get(),
    );
}

fn named(originals: &[(String, Vec<u8>)]) -> Vec<(&str, &[u8])> {
    originals
        .iter()
        .map(|(name, bytes)| (name.as_str(), bytes.as_slice()))
        .collect()
}

fn par2_job() -> Job<crate::par2::Par2> {
    let originals = originals();
    let files = par2_set("set", &named(&originals), 64 << 10, 16, 1);
    let mut job = Job::new(crate::par2::Par2::new(ObjectId(7)), ObjectId(7));
    for (name, bytes) in &files {
        job.volume(name, bytes, 700, false);
    }
    job
}

fn par3_job() -> Job<crate::par3::Par3> {
    par3_job_of(64 << 10)
}

fn par3_job_of(block: u64) -> Job<crate::par3::Par3> {
    let originals = originals();
    let files = par3_set("set", &named(&originals), block, 16);
    let mut job = Job::new(crate::par3::Par3::new(ObjectId(11)), ObjectId(11));
    for (name, bytes) in &files {
        job.volume(name, bytes, 700, false);
    }
    job
}

const DAMAGE: [(usize, usize); 2] = [(1, 100_000), (5, 1_500_000)];

#[test]
#[ignore = "audit: prints the namespace calls of one verify and one repair"]
fn calls_of_one_verify_and_one_repair() {
    for storage in [Storage::Flash, Storage::Rotating] {
        audit("par2 verify", par2_job(), &[], storage);
        audit("par2 repair", par2_job(), &DAMAGE, storage);
        audit("par3 verify", par3_job(), &[], storage);
        audit("par3 repair", par3_job(), &DAMAGE, storage);
        audit("par3 1 MiB verify", par3_job_of(1 << 20), &[], storage);
        audit("par3 1 MiB repair", par3_job_of(1 << 20), &DAMAGE, storage);
    }
}
