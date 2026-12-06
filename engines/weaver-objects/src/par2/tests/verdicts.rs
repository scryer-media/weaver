// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The verdicts a repair comes to, reading the members as they arrived,
// are those par2-rs's own verification of the same files on disk comes
// to: whether anything is damaged, how many slices, and whether the
// recovery blocks reach them. With and without the extension that indexes
// the slices by a second hash.

use par2_rs::{DiskFileAccess, FileStatus, Par2FileSet, Repairability, verify_all};

use super::*;
use crate::testing::par2_set_indexed;

const KIB: usize = 1 << 10;
const SLICE: u64 = 4 * KIB as u64;

// How each member arrived: whole, with bytes flipped, or not at all.
#[derive(Clone, Copy)]
enum Arrival {
    Whole,
    Flipped(&'static [usize]),
    Lost,
}

fn originals() -> [(&'static str, Vec<u8>); 4] {
    [
        ("a.bin", payload(51, 260 * KIB + 11)),
        ("b.bin", payload(52, 120 * KIB)),
        ("c.bin", payload(53, 300 * KIB + 900)),
        ("d.bin", payload(54, 70 * KIB)),
    ]
}

fn arrived(bytes: &[u8], arrival: Arrival) -> Option<Vec<u8>> {
    match arrival {
        Arrival::Whole => Some(bytes.to_vec()),
        Arrival::Flipped(at) => {
            let mut bytes = bytes.to_vec();
            for &at in at {
                bytes[at] ^= 0x5a;
            }
            Some(bytes)
        }
        Arrival::Lost => None,
    }
}

// What the repair comes to: the outcome, and the members' bytes after it.
fn repaired(files: &[(String, Vec<u8>)], arrivals: &[Arrival; 4]) -> (RepairOutcome, Vec<Vec<u8>>) {
    let mut job = job(files);
    let mut members = Vec::new();
    for ((name, bytes), arrival) in originals().iter().zip(arrivals) {
        members.push(match arrived(bytes, *arrival) {
            Some(bytes) => job.member(name, &bytes),
            None => {
                let member = job.namespace.announce(name, Some(bytes.len() as u64));
                job.store.members.insert(member, Vec::new());
                member
            }
        });
    }
    bind(&mut job);
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    let bytes = members
        .iter()
        .map(|member| job.store.members[member].clone())
        .collect();
    (outcome, bytes)
}

// What par2-rs's verification of the files written to disk comes to: the
// damaged slices, and the repairability.
fn verified(files: &[(String, Vec<u8>)], arrivals: &[Arrival; 4]) -> (u32, Repairability) {
    let dir = tempfile::tempdir().unwrap();
    for ((name, bytes), arrival) in originals().iter().zip(arrivals) {
        if let Some(bytes) = arrived(bytes, *arrival) {
            std::fs::write(dir.path().join(name), bytes).unwrap();
        }
    }
    let volumes: Vec<&[u8]> = files.iter().map(|(_, bytes)| bytes.as_slice()).collect();
    let set = Par2FileSet::from_files(&volumes).unwrap();
    let access = DiskFileAccess::new(dir.path().to_path_buf(), &set);
    let result = verify_all(&set, &access);
    let damaged = result
        .files
        .iter()
        .map(|file| match file.status {
            FileStatus::Complete | FileStatus::Renamed(_) => 0,
            FileStatus::Damaged(slices) => slices,
            FileStatus::Missing => file.missing_slice_count,
        })
        .sum();
    (damaged, result.repairable)
}

#[test]
fn a_repair_rules_as_par2_rs_verification_of_the_files_on_disk() {
    let scenarios: [(u32, [Arrival; 4]); 6] = [
        (8, [Arrival::Whole; 4]),
        (
            8,
            [
                Arrival::Flipped(&[100 * KIB + 3]),
                Arrival::Whole,
                Arrival::Whole,
                Arrival::Whole,
            ],
        ),
        (
            8,
            [
                Arrival::Flipped(&[3, 200 * KIB]),
                Arrival::Whole,
                Arrival::Flipped(&[300 * KIB]),
                Arrival::Whole,
            ],
        ),
        (
            8,
            [
                Arrival::Whole,
                Arrival::Whole,
                Arrival::Whole,
                Arrival::Lost,
            ],
        ),
        (
            24,
            [
                Arrival::Whole,
                Arrival::Whole,
                Arrival::Whole,
                Arrival::Lost,
            ],
        ),
        (
            24,
            [
                Arrival::Flipped(&[0]),
                Arrival::Lost,
                Arrival::Whole,
                Arrival::Whole,
            ],
        ),
    ];
    let originals = originals();
    let named: Vec<(&str, &[u8])> = originals
        .iter()
        .map(|(name, bytes)| (*name, bytes.as_slice()))
        .collect();
    for indexed in [false, true] {
        for (recovery, arrivals) in &scenarios {
            let files = if indexed {
                par2_set_indexed("set", &named, SLICE, *recovery, 1)
            } else {
                par2_set("set", &named, SLICE, *recovery, 1)
            };
            let case = format!("indexed {indexed}, recovery {recovery}");
            let (outcome, bytes) = repaired(&files, arrivals);
            let (damaged, repairable) = verified(&files, arrivals);
            match (&outcome, &repairable) {
                (RepairOutcome::Clean, Repairability::NotNeeded) => {
                    assert_eq!(damaged, 0, "{case}")
                }
                (
                    RepairOutcome::Repaired { slices },
                    Repairability::Repairable { blocks_needed, .. },
                ) => {
                    assert_eq!(*slices, u64::from(*blocks_needed), "{case}");
                    assert_eq!(*blocks_needed, damaged, "{case}");
                    for (bytes, (_, original)) in bytes.iter().zip(&originals) {
                        assert!(bytes == original, "{case}");
                    }
                }
                (
                    RepairOutcome::Impossible {
                        damaged: slices,
                        reachable,
                    },
                    Repairability::Insufficient {
                        blocks_needed,
                        blocks_available,
                        ..
                    },
                ) => {
                    assert_eq!(*slices, u64::from(*blocks_needed), "{case}");
                    assert_eq!(*blocks_needed, damaged, "{case}");
                    assert_eq!(*reachable, u64::from(*blocks_available), "{case}");
                }
                other => panic!("{case}: {other:?}"),
            }
        }
    }
}
