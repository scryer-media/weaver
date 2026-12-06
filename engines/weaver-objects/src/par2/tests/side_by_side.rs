// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// On flash, inside a pool, a set's members are checked side by side, a
// member to a worker; on a spinning disk, one at a time in file order. Both
// read the same bytes and come to the same outcome.

use std::sync::atomic::Ordering;

use super::*;
use crate::par2::repair::{SIDE, WORKERS};

const KIB: usize = 1 << 10;

#[derive(Debug, PartialEq)]
struct Checked {
    outcome: RepairOutcome,
    bytes: Vec<Vec<u8>>,
    writes: usize,
    read_bytes: u64,
    side: usize,
    workers: usize,
    advised: u64,
}

fn run(recovery: u32, storage: weaver_graph::Storage) -> Checked {
    run_in(recovery, storage, 512 << 20, 4)
}

// The same, the repair granted `memory` bytes inside a pool of `threads`.
fn run_in(recovery: u32, storage: weaver_graph::Storage, memory: u64, threads: usize) -> Checked {
    let originals = [
        ("a.bin", payload(41, 260 * KIB + 11)),
        ("b.bin", payload(42, 120 * KIB)),
        ("c.bin", payload(43, 300 * KIB + 900)),
        ("d.bin", payload(44, 70 * KIB)),
    ];
    let named: Vec<(&str, &[u8])> = originals
        .iter()
        .map(|(name, bytes)| (*name, bytes.as_slice()))
        .collect();
    let files = par2_set("set", &named, 4 * KIB as u64, recovery, 1);
    let mut job = job(&files);
    let mut members = Vec::new();
    for (name, bytes) in &originals {
        let mut arrived = bytes.clone();
        match *name {
            "a.bin" => arrived[100 * KIB + 3] ^= 0x5a,
            "c.bin" => arrived[200 * KIB] ^= 0x11,
            _ => {}
        }
        members.push(job.member(name, &arrived));
    }
    bind(&mut job);
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .unwrap();
    let budget = weaver_graph::Budget {
        storage,
        memory_bytes: Some(memory),
        ..weaver_graph::Budget::default()
    };
    let (outcome, side, workers) = pool.install(|| {
        SIDE.with(|side| side.set(0));
        WORKERS.with(|workers| workers.set(0));
        let outcome = job.object.repair(&mut job.store, budget);
        (
            outcome,
            SIDE.with(std::cell::Cell::get),
            WORKERS.with(std::cell::Cell::get),
        )
    });
    let shared = job.store.shared.1.load(Ordering::Relaxed);
    Checked {
        outcome,
        bytes: members
            .iter()
            .map(|member| job.store.members[member].clone())
            .collect(),
        writes: job.store.writes,
        read_bytes: job.store.read_bytes + shared,
        side,
        workers,
        advised: job.store.advised.load(Ordering::Relaxed),
    }
}

#[test]
fn members_checked_side_by_side_on_flash_repair_as_one_at_a_time() {
    for recovery in [8, 1] {
        let alone = run(recovery, weaver_graph::Storage::Rotating);
        let side = run(recovery, weaver_graph::Storage::Flash);
        assert_eq!(alone.side, 0);
        assert_eq!(side.side, 4, "every member side by side");
        // Flash is never asked to read ahead. These members are one span
        // each, too short for par2-rs to read one ahead on a spinning disk.
        assert_eq!((side.advised, alone.advised), (0, 0));
        assert_eq!(side.outcome, alone.outcome);
        assert!(side.bytes == alone.bytes);
        assert_eq!(
            (side.writes, side.read_bytes),
            (alone.writes, alone.read_bytes)
        );
        if recovery == 8 {
            assert!(
                matches!(alone.outcome, RepairOutcome::Repaired { .. }),
                "{:?}",
                alone.outcome
            );
        } else {
            assert!(
                matches!(alone.outcome, RepairOutcome::Impossible { .. }),
                "{:?}",
                alone.outcome
            );
        }
    }
}

// Each hardware profile's repair grant, inside a pool of seventeen: the
// members are checked side by side on as many workers as a quarter of the
// grant holds the staging of, two at the 128 MiB tier rather than one, and
// the repair comes to what checking them one at a time does.
#[test]
fn a_small_grant_narrows_the_check_to_the_workers_it_holds() {
    const STAGED: u64 = 16 << 20;
    let alone = run_in(8, weaver_graph::Storage::Rotating, 128 << 20, 17);
    for (grant, chosen) in [(128u64 << 20, 2), (512 << 20, 4), (1 << 30, 4)] {
        let side = run_in(8, weaver_graph::Storage::Flash, grant, 17);
        assert_eq!((side.side, side.workers), (4, chosen), "{grant}");
        assert!(side.workers as u64 * STAGED <= grant / 4, "{grant}");
        assert_eq!(side.outcome, alone.outcome, "{grant}");
        assert!(side.bytes == alone.bytes, "{grant}");
        assert_eq!(
            (side.writes, side.read_bytes),
            (alone.writes, alone.read_bytes),
            "{grant}"
        );
    }
}
