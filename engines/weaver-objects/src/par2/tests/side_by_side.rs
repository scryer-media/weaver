// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// On flash, inside a pool, a set's members are checked side by side, a
// member to a worker; on a spinning disk, one at a time in file order. Both
// read the same bytes and come to the same outcome.

use std::sync::atomic::Ordering;

use super::*;
use crate::par2::repair::SIDE;

const KIB: usize = 1 << 10;

#[derive(Debug, PartialEq)]
struct Checked {
    outcome: RepairOutcome,
    bytes: Vec<Vec<u8>>,
    writes: usize,
    read_bytes: u64,
    side: usize,
}

fn run(recovery: u32, storage: weaver_graph::Storage) -> Checked {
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
        .num_threads(4)
        .build()
        .unwrap();
    let budget = weaver_graph::Budget {
        storage,
        memory_bytes: Some(512 << 20),
        ..weaver_graph::Budget::default()
    };
    let (outcome, side) = pool.install(|| {
        SIDE.with(|side| side.set(0));
        let outcome = job.object.repair(&mut job.store, budget);
        (outcome, SIDE.with(std::cell::Cell::get))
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
    }
}

#[test]
fn members_checked_side_by_side_on_flash_repair_as_one_at_a_time() {
    for recovery in [8, 1] {
        let alone = run(recovery, weaver_graph::Storage::Rotating);
        let side = run(recovery, weaver_graph::Storage::Flash);
        assert_eq!(alone.side, 0);
        assert_eq!(side.side, 4, "every member side by side");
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
