// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

mod binding;
mod bounded;
mod cohorts;
mod columns;
mod elimination;
mod facts;
mod fronts;
mod grant;
mod hashing;
mod indexes;
#[cfg(unix)]
mod measure;
mod past_hole;
mod raise;
mod readback;
mod rebuild_absent;
mod recovery_contracts;
mod refused;
mod scans;

#[test]
fn changed_source_invalidates_both_par3_rulings() {
    use weaver_graph::recovery::Segment;
    let body = payload(103, 9_001);
    let files = par3_set("generation", &[("member.bin", &body)], BLOCK, 3);
    let mut job = job(&files);
    let member = job.member("member.bin", &body);
    bind(&mut job);
    let evidence = |bytes: &[u8]| {
        [Segment {
            range: ByteRange::new(0, bytes.len() as u64),
            crc32: crate::grid::crc32(bytes),
            verified: true,
        }]
    };
    job.object.feed(member, &evidence(&body));
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    assert!(!job.object.settled.is_empty());
    job.object.feed(member, &evidence(&body));
    assert_eq!(job.object.outcome(), Some(RepairOutcome::Clean));
    let mut changed = body.clone();
    changed[5_000] ^= 0x42;
    job.arrive(member, 0, &changed, Provenance::Fresh);
    job.store.members.insert(member, changed.clone());
    job.object.feed(member, &evidence(&changed));
    bind(&mut job);
    assert!(job.object.settled.is_empty());
    assert_ne!(job.object.outcome(), Some(RepairOutcome::Clean));
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { .. }),
        "{outcome:?}"
    );
    assert_eq!(job.store.members[&member], body);
    job.object.feed_proven(member, &evidence(&body));
    assert_eq!(
        job.object.outcome(),
        Some(outcome),
        "acknowledged repair retains its proof"
    );
}

use weaver_graph::recovery::RepairOutcome;
use weaver_graph::{
    ByteRange, Delivery, MemberId, Object, ObjectId, Provenance, Recovery, Seek, VolumeIndex,
};

use super::Par3;
use crate::testing::{Job, par3_set, payload};

const OWN: ObjectId = ObjectId(11);
const BLOCK: u64 = 1024;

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

// Recovery blocks the rulings so far found reachable.
fn reachable(object: &Par3) -> u64 {
    let mut sets = Vec::new();
    object.sets(&mut sets);
    sets.iter().map(|set| set.blocks_reachable).sum()
}

#[test]
fn par3_verifies_a_clean_member() {
    let one = payload(1, 9000);
    let two = payload(2, 4000);
    let files = par3_set("set", &[("one.bin", &one), ("two.bin", &two)], BLOCK, 3);
    assert!(files.len() >= 2);
    let mut job = job(&files);
    let first = job.member("one.bin", &one);
    let second = job.member("two.bin", &two);
    bind(&mut job);
    assert!(job.object.covers(first) && job.object.covers(second));
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Clean
    );
    assert!(reachable(&job.object) >= 3);
    assert_eq!(job.store.writes, 0);
}

#[test]
fn par3_repairs_one_damaged_member() {
    let one = payload(3, 9000);
    let two = payload(4, 4000);
    let files = par3_set("set", &[("one.bin", &one), ("two.bin", &two)], BLOCK, 3);
    let mut job = job(&files);
    let mut wrong = one.clone();
    wrong[5000] ^= 0x42;
    let first = job.member("one.bin", &wrong);
    job.arrive(first, 4900, &wrong[4900..5100], Provenance::Damaged);
    let second = job.member("two.bin", &two);
    bind(&mut job);
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { slices } if slices >= 1),
        "{outcome:?}"
    );
    assert!(job.store.members[&first] == one);
    assert!(job.store.members[&second] == two);
}

// Inside a pool of four, a member is verified in reads of a mebibyte for
// each thread, its hashing spread over the pool; outside one, a mebibyte
// at a time. Either way the same bytes are read back and the member
// repairs alike.
#[test]
fn a_member_verified_inside_a_pool_reads_wider_and_repairs_alike() {
    const MIB: usize = 1 << 20;
    let one = payload(17, 6 * MIB + 3000);
    let files = par3_set("set", &[("one.bin", &one)], 64 * BLOCK, 2);
    let mut wrong = one.clone();
    wrong[5 * MIB + 17] ^= 0x42;
    let repaired = |pool: Option<&rayon::ThreadPool>| {
        let mut job = job(&files);
        let member = job.member("one.bin", &wrong);
        bind(&mut job);
        let mut repair = || {
            job.object
                .repair(&mut job.store, weaver_graph::Budget::default())
        };
        let outcome = match pool {
            Some(pool) => pool.install(repair),
            None => repair(),
        };
        assert!(job.store.members[&member] == one);
        (outcome, job.store.reads, job.store.read_bytes)
    };
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(4)
        .build()
        .unwrap();
    let (alone, alone_reads, alone_bytes) = repaired(None);
    let (pooled, pooled_reads, pooled_bytes) = repaired(Some(&pool));
    assert!(matches!(alone, RepairOutcome::Repaired { .. }), "{alone:?}");
    assert_eq!(pooled, alone);
    assert_eq!(pooled_bytes, alone_bytes);
    assert!(pooled_reads < alone_reads, "{pooled_reads} {alone_reads}");
}

// On flash, inside a pool, a set's members are verified side by side
// through handles that read from any thread; on any other storage, one at a
// time through the access, in file order. Both read the same bytes, once
// each, and come to the same outcome, the same ranges proved bad and the
// same members, whether the set repairs or cannot.
#[test]
fn members_verified_side_by_side_on_flash_repair_as_one_at_a_time() {
    const KIB: usize = 1 << 10;
    let originals = [
        ("a.bin", payload(31, 2600 * KIB + 11)),
        ("b.bin", payload(32, 1200 * KIB)),
        ("c.bin", payload(33, 3 * 1024 * KIB + 900)),
        ("d.bin", payload(34, 700 * KIB)),
    ];
    let named: Vec<(&str, &[u8])> = originals
        .iter()
        .map(|(name, bytes)| (*name, bytes.as_slice()))
        .collect();
    let run = |recovery: u64, storage: weaver_graph::Storage| {
        let files = par3_set("set", &named, 64 * BLOCK, recovery);
        let mut job = job(&files);
        let mut members = Vec::new();
        for (name, bytes) in &originals {
            let mut arrived = bytes.clone();
            match *name {
                "a.bin" => arrived[100 * KIB + 3] ^= 0x5a,
                "c.bin" => arrived[2000 * KIB] ^= 0x11,
                _ => {}
            }
            members.push(job.member(name, &arrived));
        }
        // Part of b.bin never came.
        let hole = ByteRange::new(300 * BLOCK, 340 * BLOCK);
        job.store.holes.insert(members[1], vec![hole]);
        bind(&mut job);
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let budget = weaver_graph::Budget {
            storage,
            ..weaver_graph::Budget::default()
        };
        let outcome = pool.install(|| job.object.repair(&mut job.store, budget));
        let shared = &job.store.shared;
        let shared_reads = shared.0.load(std::sync::atomic::Ordering::Relaxed);
        let shared_bytes = shared.1.load(std::sync::atomic::Ordering::Relaxed);
        let bytes: Vec<Vec<u8>> = members
            .iter()
            .map(|member| job.store.members[member].clone())
            .collect();
        let mut found = job.store.found.clone();
        found.sort_by_key(|(member, range)| (*member, range.start, range.end));
        (
            outcome,
            bytes,
            found,
            job.store.writes,
            job.store.will_write,
            job.store.read_bytes + shared_bytes,
            shared_reads,
        )
    };
    for recovery in [6, 2] {
        let alone = run(recovery, weaver_graph::Storage::Rotating);
        let side = run(recovery, weaver_graph::Storage::Flash);
        assert_eq!(alone.6, 0, "nothing is shared off flash");
        assert!(side.6 > 0, "flash verifies through the shared handles");
        assert_eq!(side.0, alone.0);
        assert!(side.1 == alone.1);
        assert_eq!(side.2, alone.2);
        assert_eq!((side.3, side.4, side.5), (alone.3, alone.4, alone.5));
        if recovery == 6 {
            assert!(
                matches!(alone.0, RepairOutcome::Repaired { .. }),
                "{:?}",
                alone.0
            );
            for (bytes, (_, original)) in alone.1.iter().zip(&originals) {
                assert!(bytes == original);
            }
        } else {
            assert!(
                matches!(alone.0, RepairOutcome::Impossible { .. }),
                "{:?}",
                alone.0
            );
            assert!(!alone.2.is_empty());
        }
    }
}

// On a rotating disk a member verified one window at a time has the storage
// asked to read each next window ahead, through the file its reads opened;
// anywhere else none is asked. The outcome and the reads are the same.
#[test]
fn a_rotating_disk_reads_each_next_window_ahead() {
    const KIB: usize = 1 << 10;
    let data = payload(35, 3 * 1024 * KIB + 900);
    let run = |storage: weaver_graph::Storage| {
        let files = par3_set("set", &[("one.bin", &data)], 64 * BLOCK, 2);
        let mut job = job(&files);
        job.member("one.bin", &data);
        bind(&mut job);
        let budget = weaver_graph::Budget {
            storage,
            ..weaver_graph::Budget::default()
        };
        // Outside a pool a window is one read of 1 MiB.
        let outcome = job.object.repair(&mut job.store, budget);
        let advised = job.store.advised.load(std::sync::atomic::Ordering::Relaxed);
        (outcome, job.store.reads, job.store.read_bytes, advised)
    };
    let rotating = run(weaver_graph::Storage::Rotating);
    assert_eq!(rotating.0, RepairOutcome::Clean);
    // Four windows, the last three asked for ahead.
    assert_eq!(rotating.3, 3);
    for storage in [weaver_graph::Storage::Flash, weaver_graph::Storage::Unknown] {
        let other = run(storage);
        assert_eq!(other.3, 0);
        assert_eq!(
            (other.0, other.1, other.2),
            (rotating.0, rotating.1, rotating.2)
        );
    }
}

// A member none of whose bytes came, booked at more than the described
// length for the articles it lost, is rebuilt at the described length and
// takes it, keeping its name.
#[test]
fn a_repaired_member_booked_longer_than_described_takes_the_described_length() {
    let data = payload(5, 2000);
    let files = par3_set("set", &[("one.bin", &data)], BLOCK, 3);
    let mut job = job(&files);
    let booked = data.len() as u64 + 300;
    let member = job.namespace.announce("one.bin", Some(booked));
    job.store.members.insert(member, Vec::new());
    bind(&mut job);
    assert!(job.object.covers(member));
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { .. }),
        "{outcome:?}"
    );
    bind(&mut job);
    let record = job.namespace.get(member).unwrap();
    assert_eq!(record.name, "one.bin");
    assert_eq!(record.length, Some(data.len() as u64));
}

// A member that arrived with its bytes shifted along by three, so three
// longer than described, is rebuilt, and the bind after recognises it at
// the described length.
#[test]
fn a_repaired_member_longer_than_described_is_recognised_at_its_length() {
    let data = payload(6, 3000);
    let files = par3_set("set", &[("one.bin", &data)], BLOCK, 3);
    let mut job = job(&files);
    let mut shifted = vec![0x9b, 0x7d, 0x1f];
    shifted.extend_from_slice(&data);
    let member = job.member("one.bin", &shifted);
    bind(&mut job);
    assert!(job.object.covers(member));
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { .. }),
        "{outcome:?}"
    );
    let mut renamed = Vec::new();
    job.object.bind(&mut job.namespace, &mut renamed);
    assert_eq!(renamed, vec![member]);
    let record = job.namespace.get(member).unwrap();
    assert_eq!(record.name, "one.bin");
    assert_eq!(record.length, Some(data.len() as u64));
    assert!(record.is_complete());
}

// A set short of recovery waits while its volume's bytes arrive, and is due
// again in the step the volume closes, its blocks in hand: no repair between.
#[test]
fn par3_short_of_blocks_waits_until_a_volume_is_in_hand() {
    let one = payload(31, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 3);
    let mut job = job(&files[..1]);
    let (name, bytes) = &files[1];
    let volume = job.name(name, bytes);
    let mut wrong = one.clone();
    wrong[5000] ^= 0x42;
    let member = job.member("one.bin", &wrong);
    job.arrive(member, 4900, &wrong[4900..5100], Provenance::Damaged);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    let mut out = Vec::new();
    for (index, piece) in bytes.chunks(700).enumerate() {
        job.object.deliver(
            Delivery {
                volume,
                offset: index as u64 * 700,
                bytes: &weaver_graph::Evidenced::from(piece.to_vec()),
                provenance: Provenance::Fresh,
            },
            &mut |_, _| false,
            &mut out,
        );
        assert_eq!(job.object.outcome(), Some(RepairOutcome::Waiting));
    }
    job.object.volume_closed(volume, &mut out);
    assert_eq!(job.object.outcome(), None);
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { slices } if slices >= 1),
        "{outcome:?}"
    );
    assert_eq!(job.object.outcome(), Some(outcome));
    assert!(job.store.members[&member] == one);
}

// The head of each file of a set arrives before any damage: a volume named
// for recovery blocks, whose head holds only the index it repeats, defers
// the rest of itself; the index, which carries none, defers nothing.
#[test]
fn a_recovery_volume_whose_head_holds_only_the_index_is_deferred() {
    const HEAD: u64 = 64;
    let one = payload(41, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 2);
    let mut job = Job::new(Par3::new(OWN), OWN);
    let mut volumes = Vec::new();
    for (name, bytes) in &files {
        let volume = job.name(name, bytes);
        job.object.deliver(
            Delivery {
                volume,
                offset: 0,
                bytes: &weaver_graph::Evidenced::from(bytes[..HEAD as usize].to_vec()),
                provenance: Provenance::Fresh,
            },
            &mut |_, _| false,
            &mut Vec::new(),
        );
        volumes.push(volume);
    }
    job.member("one.bin", &one);
    bind(&mut job);
    let mut out = Vec::new();
    Recovery::wants(&job.object, &mut out);
    let expected: Vec<Seek> = files
        .iter()
        .zip(&volumes)
        .filter(|((name, _), _)| name.contains(".vol"))
        .map(|(_, volume)| Seek::deferred(*volume, ByteRange::new(HEAD, u64::MAX)))
        .collect();
    assert!(!expected.is_empty());
    assert_eq!(out, expected);
}

// The PAR3 file with every packet of the given type left out: an index
// posted without its file packets, which ride in the volumes instead.
fn without_packets(bytes: &[u8], kind: &[u8; 8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut at = 0;
    while at + 48 <= bytes.len() {
        let length = u64::from_le_bytes(*bytes[at + 24..at + 32].as_array().unwrap()) as usize;
        if bytes[at + 40..at + 48] != kind[..] {
            out.extend_from_slice(&bytes[at..at + length]);
        }
        at += length;
    }
    out
}

const FILE: &[u8; 8] = b"PAR FIL\0";

fn asked(job: &Job<Par3>) -> Vec<VolumeIndex> {
    let mut seeks = Vec::new();
    Recovery::wants(&job.object, &mut seeks);
    seeks
        .iter()
        .filter(|seek| seek.purpose == weaver_graph::Purpose::Recovery)
        .map(|seek| seek.volume)
        .collect()
}

// An index whose file packets are left out reads as no set. The object
// reads a volume for them only once the namespace shows damage they may
// cover; on a whole post it checks nothing and asks for nothing.
#[test]
fn an_undescribed_object_asks_for_a_volume_only_once_damage_shows() {
    for damaged in [false, true] {
        let one = payload(61, 9000);
        let files = par3_set("set", &[("one.bin", &one)], BLOCK, 3);
        let mut job = Job::new(Par3::new(OWN), OWN);
        job.volume(&files[0].0, &without_packets(&files[0].1, FILE), 700, false);
        let volume = job.name(&files[1].0, &files[1].1);
        let mut wrong = one.clone();
        if damaged {
            wrong[5000] ^= 0x42;
        }
        let member = job.member("one.bin", &wrong);
        if damaged {
            job.arrive(member, 4900, &wrong[4900..5100], Provenance::Damaged);
        }
        bind(&mut job);
        let outcome = job
            .object
            .repair(&mut job.store, weaver_graph::Budget::default());
        if damaged {
            assert_eq!(outcome, RepairOutcome::Waiting);
            assert_eq!(asked(&job), vec![volume]);
            continue;
        }
        assert_eq!(outcome, RepairOutcome::Unread);
        assert!(asked(&job).is_empty());
        // Damage that shows after it ruled so makes it due again.
        Recovery::refused(&mut job.object, member, ByteRange::new(0, 700));
        assert_eq!(job.object.outcome(), None);
        assert_eq!(
            job.object
                .repair(&mut job.store, weaver_graph::Budget::default()),
            RepairOutcome::Waiting
        );
        assert_eq!(asked(&job), vec![volume]);
    }
}

// An object that read no set, with no volume left to describe one, ruled
// it checked nothing. A volume bound after reopens it: the file packets
// may be in it, and the repair the damage wants follows once it is in.
#[test]
fn a_volume_bound_after_an_unread_ruling_reopens_the_object() {
    let one = payload(62, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 3);
    let mut job = Job::new(Par3::new(OWN), OWN);
    job.volume(&files[0].0, &without_packets(&files[0].1, FILE), 700, false);
    let mut wrong = one.clone();
    wrong[5000] ^= 0x42;
    let member = job.member("one.bin", &wrong);
    job.arrive(member, 4900, &wrong[4900..5100], Provenance::Damaged);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Unread
    );
    assert_eq!(job.object.outcome(), Some(RepairOutcome::Unread));
    let (name, bytes) = &files[1];
    let volume = job.name(name, bytes);
    assert_eq!(job.object.outcome(), None);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    assert_eq!(asked(&job), vec![volume]);
    deliver(
        &mut job,
        volume,
        bytes,
        ByteRange::new(0, bytes.len() as u64),
    );
    job.object.volume_closed(volume, &mut Vec::new());
    assert_eq!(job.object.outcome(), None);
    bind(&mut job);
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { slices } if slices >= 1),
        "{outcome:?}"
    );
    assert!(job.store.members[&member] == one);
}

#[test]
fn par3_short_of_blocks_is_impossible() {
    let one = payload(5, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 1);
    let mut job = job(&files);
    let mut wrong = one.clone();
    for at in [100, 3000, 7000] {
        wrong[at] ^= 0x42;
    }
    job.member("one.bin", &wrong);
    bind(&mut job);
    assert!(matches!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 3,
            reachable: 1
        }
    ));
}

// Where the first recovery block's bytes lie in a volume: a recovery data
// packet ends in its block, and its length sits 24 bytes into its 48-byte
// header, whose type is the last eight.
fn first_block(volume: &[u8]) -> ByteRange {
    let found = volume
        .array_windows::<8>()
        .position(|window| window == b"PAR REC\x00")
        .expect("the volume carries a recovery block");
    let start = found - 40;
    let length = u64::from_le_bytes(*volume[start + 24..start + 32].as_array().unwrap());
    let end = start as u64 + length;
    ByteRange::new(end - BLOCK, end)
}

#[test]
fn a_hole_in_a_volume_costs_only_the_blocks_it_cuts() {
    let one = payload(6, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 3);
    assert!(files.len() >= 2);
    let (volume, before) = files.split_last().expect("an index and a volume");
    let mut job = job(before);
    let block = first_block(&volume.1);
    let hole = ByteRange::new(block.start + 100, block.start + 200);
    let at = job.name(&volume.0, &volume.1);
    let mut out = Vec::new();
    for range in [
        ByteRange::new(0, hole.start),
        ByteRange::new(hole.end, volume.1.len() as u64),
    ] {
        job.object.deliver(
            Delivery {
                volume: at,
                offset: range.start,
                bytes: &weaver_graph::Evidenced::from(
                    volume.1[range.start as usize..range.end as usize].to_vec(),
                ),
                provenance: Provenance::Fresh,
            },
            &mut |_, _| false,
            &mut out,
        );
    }
    job.object.volume_lost(at, hole, &mut out);
    job.object.volume_closed(at, &mut out);
    let mut wrong = one.clone();
    wrong[5000] ^= 0x42;
    let first = job.member("one.bin", &wrong);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 1 }
    );
    assert_eq!(reachable(&job.object), 2);
    assert!(job.store.members[&first] == one);
    // The block it rebuilt is counted twice: staged, then placed into the
    // member while the staged output still stands.
    assert_eq!(job.store.will_write, 2 * BLOCK);
}

// Two lost blocks need two syndromes and two rebuilt blocks, a block of
// scratch and a 2x2 matrix: over 5 KiB at full width. Under a 1 KiB limit
// the decoder takes a stripe of each block at a time, and under a limit
// with no room for even one symbol it is refused rather than run.
#[test]
fn a_repair_larger_than_the_memory_limit_rebuilds_a_stripe_at_a_time() {
    let one = payload(16, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 3);
    let mut wrong = one.clone();
    for at in [1500, 6500] {
        wrong[at] ^= 0x42;
    }
    let mut job = job(&files);
    job.object.memory_limit = 1024;
    let member = job.member("one.bin", &wrong);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 2 }
    );
    assert!(job.store.members[&member] == one);
    assert!(job.store.writes > 2, "{} writes", job.store.writes);

    let mut job = self::job(&files);
    job.object.memory_limit = 4;
    job.member("one.bin", &wrong);
    bind(&mut job);
    assert!(matches!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible { damaged: 2, .. }
    ));
}

// The memory a repair is granted is its one limit, above the object's own
// allowance as well as below it, as for PAR2: the allowance is what it
// holds to only when it is granted none.
#[test]
fn a_repair_holds_to_the_memory_it_was_granted_not_the_objects_own() {
    let one = payload(16, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 3);
    let mut wrong = one.clone();
    for at in [1500, 6500] {
        wrong[at] ^= 0x42;
    }
    let repaired = |own: u64, granted: Option<u64>| {
        let mut job = job(&files);
        job.object.memory_limit = own;
        let member = job.member("one.bin", &wrong);
        bind(&mut job);
        let budget = weaver_graph::Budget {
            memory_bytes: granted,
            threads: 1,
            ..Default::default()
        };
        let outcome = job.object.repair(&mut job.store, budget);
        (outcome, job.store.members[&member] == one)
    };
    assert_eq!(
        repaired(4, Some(1024)),
        (RepairOutcome::Repaired { slices: 2 }, true)
    );
    assert!(matches!(
        repaired(1 << 30, Some(4)).0,
        RepairOutcome::Impossible { damaged: 2, .. }
    ));
    assert!(matches!(
        repaired(4, None).0,
        RepairOutcome::Impossible { damaged: 2, .. }
    ));
}

// Bind, repair, then bind again, as the namespace does once a repair has
// read its members back; what the second bind renamed.
fn identify(job: &mut Job<Par3>) -> (RepairOutcome, Vec<MemberId>) {
    bind(job);
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    let mut renamed = Vec::new();
    job.object.bind(&mut job.namespace, &mut renamed);
    (outcome, renamed)
}

fn name_of(job: &Job<Par3>, member: MemberId) -> &str {
    &job.namespace.get(member).expect("a member").name
}

#[test]
fn a_member_under_a_hex_name_is_bound_by_content_and_renamed() {
    let one = payload(7, 9000);
    let two = payload(8, 4000);
    let files = par3_set("set", &[("one.bin", &one), ("two.bin", &two)], BLOCK, 3);
    let mut job = job(&files);
    let hidden = job.member("3f9a0c71e25b84d6", &one);
    let named = job.member("two.bin", &two);
    bind(&mut job);
    assert!(!job.object.covers(hidden) && job.object.covers(named));
    let (outcome, renamed) = identify(&mut job);
    assert_eq!(outcome, RepairOutcome::Clean);
    assert_eq!(renamed, vec![hidden]);
    assert_eq!(name_of(&job, hidden), "one.bin");
    assert!(job.object.covers(hidden));
    assert_eq!(job.object.outcome(), Some(RepairOutcome::Clean));
    // Bound by its name now, to the same description.
    let mut again = Vec::new();
    job.object.bind(&mut job.namespace, &mut again);
    assert!(again.is_empty() && job.object.covers(hidden));
    assert_eq!(job.object.outcome(), Some(RepairOutcome::Clean));
}

#[test]
fn two_hidden_members_of_one_length_are_told_apart_by_their_bytes() {
    let one = payload(9, 6000);
    let two = payload(10, 6000);
    let files = par3_set("set", &[("one.bin", &one), ("two.bin", &two)], BLOCK, 3);
    let mut job = job(&files);
    let first = job.member("a07d5e19c4b26f83", &two);
    let second = job.member("e81b6d3f0a4c9725", &one);
    let (outcome, mut renamed) = identify(&mut job);
    assert_eq!(outcome, RepairOutcome::Clean);
    renamed.sort();
    assert_eq!(renamed, vec![first, second]);
    assert_eq!(name_of(&job, first), "two.bin");
    assert_eq!(name_of(&job, second), "one.bin");
}

#[test]
fn a_damaged_hidden_member_is_repaired_and_renamed() {
    let one = payload(11, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 3);
    let mut job = job(&files);
    let mut wrong = one.clone();
    wrong[5000] ^= 0x42;
    let hidden = job.member("5b84d63f9a0c71e2", &wrong);
    job.arrive(hidden, 4900, &wrong[4900..5100], Provenance::Damaged);
    let (outcome, renamed) = identify(&mut job);
    assert_eq!(outcome, RepairOutcome::Repaired { slices: 1 });
    assert_eq!(renamed, vec![hidden]);
    assert_eq!(name_of(&job, hidden), "one.bin");
    assert!(job.store.members[&hidden] == one);
}

// A set made over a folder describes its files by their paths below it.
// Posted under those paths, each arrives under one flat name, its
// separators made `_`, which neither the path nor the bare name answers to.
// Every byte arrived intact, so each is known by its content, takes the
// described path, folders and all, and the set is clean.
#[test]
fn members_described_under_folders_are_bound_by_content_and_take_their_paths() {
    let large = payload(31, 9000);
    let readme = payload(32, 4000);
    let files = par3_set(
        "set",
        &[
            ("set/big/large.log", &large),
            ("set/docs/deeper/nested/readme.txt", &readme),
        ],
        BLOCK,
        3,
    );
    let mut job = job(&files);
    let first = job.member("set_big_large.log", &large);
    let second = job.member("set_docs_deeper_nested_readme.txt", &readme);
    bind(&mut job);
    assert!(!job.object.covers(first) && !job.object.covers(second));
    let (outcome, mut renamed) = identify(&mut job);
    assert_eq!(outcome, RepairOutcome::Clean);
    renamed.sort();
    assert_eq!(renamed, vec![first, second]);
    assert_eq!(name_of(&job, first), "set/big/large.log");
    assert_eq!(name_of(&job, second), "set/docs/deeper/nested/readme.txt");
    assert!(job.object.covers(first) && job.object.covers(second));
    assert_eq!(job.object.outcome(), Some(RepairOutcome::Clean));
    assert_eq!(job.store.members[&first], large);
    assert_eq!(job.store.members[&second], readme);
    assert_eq!(job.store.writes, 0);
}

// One file posted under two folders arrives as two members of one content
// under flat names. Each takes one of the two paths, none takes both, and
// the set is clean.
#[test]
fn identical_files_in_two_folders_take_one_path_each() {
    let body = payload(33, 6000);
    let files = par3_set(
        "set",
        &[("set/a/readme.txt", &body), ("set/b/readme.txt", &body)],
        BLOCK,
        3,
    );
    let mut job = job(&files);
    let first = job.member("set_a_readme.txt", &body);
    let second = job.member("set_b_readme.txt", &body);
    let (outcome, mut renamed) = identify(&mut job);
    assert_eq!(outcome, RepairOutcome::Clean);
    renamed.sort();
    assert_eq!(renamed, vec![first, second]);
    let mut names = vec![name_of(&job, first), name_of(&job, second)];
    names.sort_unstable();
    assert_eq!(names, ["set/a/readme.txt", "set/b/readme.txt"]);
    assert!(job.object.covers(first) && job.object.covers(second));
    let mut absent = Vec::new();
    Recovery::absent(&job.object, &mut absent);
    assert!(absent.is_empty(), "{absent:?}");
    // Bound by their names now, to the same paths.
    let mut again = Vec::new();
    job.object.bind(&mut job.namespace, &mut again);
    assert!(again.is_empty());
    assert_eq!(job.object.outcome(), Some(RepairOutcome::Clean));
}

// Of two members of one content, the one that arrived under the bare name
// of one of its paths is bound to that path by name and takes the whole
// path, folders and all; the other takes the path left by content.
#[test]
fn a_member_under_a_bare_name_takes_its_whole_path_beside_an_identical_one() {
    let body = payload(34, 6000);
    let files = par3_set(
        "set",
        &[("set/a/readme.txt", &body), ("set/b/notes.txt", &body)],
        BLOCK,
        3,
    );
    let mut job = job(&files);
    let flat = job.member("set_a_readme.txt", &body);
    let named = job.member("notes.txt", &body);
    let mut renamed = Vec::new();
    job.object.bind(&mut job.namespace, &mut renamed);
    assert_eq!(renamed, vec![named]);
    assert_eq!(name_of(&job, named), "set/b/notes.txt");
    assert!(job.object.covers(named) && !job.object.covers(flat));
    let (outcome, renamed) = identify(&mut job);
    assert_eq!(outcome, RepairOutcome::Clean);
    assert_eq!(renamed, vec![flat]);
    assert_eq!(name_of(&job, named), "set/b/notes.txt");
    assert_eq!(name_of(&job, flat), "set/a/readme.txt");
    assert_eq!(job.store.members[&named], body);
    assert!(job.object.covers(named) && job.object.covers(flat));
    let mut absent = Vec::new();
    Recovery::absent(&job.object, &mut absent);
    assert!(absent.is_empty(), "{absent:?}");
}

// One member for two paths of its content takes one of them; the other is
// absent, as a file no member carries is.
#[test]
fn one_member_for_two_identical_paths_leaves_one_absent() {
    let body = payload(35, 6000);
    let files = par3_set(
        "set",
        &[("set/a/readme.txt", &body), ("set/b/readme.txt", &body)],
        BLOCK,
        3,
    );
    let mut job = job(&files);
    let only = job.member("set_a_readme.txt", &body);
    let (_, renamed) = identify(&mut job);
    assert_eq!(renamed, vec![only]);
    let taken = name_of(&job, only).to_owned();
    assert!(
        ["set/a/readme.txt", "set/b/readme.txt"].contains(&taken.as_str()),
        "{taken}"
    );
    assert!(job.object.covers(only));
    let mut absent = Vec::new();
    Recovery::absent(&job.object, &mut absent);
    assert_eq!(absent.len(), 1, "{absent:?}");
    assert_ne!(absent[0].0, taken);
    assert_eq!(absent[0].1, body.len() as u64);
}

// A bare name two folders share answers to neither path: the member under
// it is not bound by name, and its content says which file it is.
#[test]
fn a_bare_name_two_folders_share_binds_by_content_not_by_name() {
    let first = payload(36, 6000);
    let second = payload(37, 6000);
    let files = par3_set(
        "set",
        &[("set/a/readme.txt", &first), ("set/b/readme.txt", &second)],
        BLOCK,
        3,
    );
    let mut job = job(&files);
    let member = job.member("readme.txt", &second);
    bind(&mut job);
    assert!(!job.object.covers(member));
    let (_, renamed) = identify(&mut job);
    assert_eq!(renamed, vec![member]);
    assert_eq!(name_of(&job, member), "set/b/readme.txt");
    assert!(job.object.covers(member));
    let mut absent = Vec::new();
    Recovery::absent(&job.object, &mut absent);
    assert_eq!(absent, vec![("set/a/readme.txt".to_owned(), 6000)]);
}

// Under a bare name two folders share, one member of a content both files
// hold takes one path, and a second member of it takes the other. No
// member carries both.
#[test]
fn identical_files_under_a_shared_bare_name_take_one_path_each() {
    let body = payload(38, 6000);
    let files = par3_set(
        "set",
        &[("set/a/readme.txt", &body), ("set/b/readme.txt", &body)],
        BLOCK,
        3,
    );
    let mut job = job(&files);
    let bare = job.member("readme.txt", &body);
    bind(&mut job);
    assert!(!job.object.covers(bare));
    let (_, renamed) = identify(&mut job);
    assert_eq!(renamed, vec![bare]);
    let taken = name_of(&job, bare).to_owned();
    assert!(
        ["set/a/readme.txt", "set/b/readme.txt"].contains(&taken.as_str()),
        "{taken}"
    );
    let mut absent = Vec::new();
    Recovery::absent(&job.object, &mut absent);
    assert_eq!(absent.len(), 1, "{absent:?}");
    assert_ne!(absent[0].0, taken);

    let mut job = self::job(&files);
    let bare = job.member("readme.txt", &body);
    let flat = job.member("set_b_readme.txt", &body);
    let (outcome, mut renamed) = identify(&mut job);
    assert_eq!(outcome, RepairOutcome::Clean);
    renamed.sort();
    assert_eq!(renamed, vec![bare, flat]);
    let mut names = vec![name_of(&job, bare), name_of(&job, flat)];
    names.sort_unstable();
    assert_eq!(names, ["set/a/readme.txt", "set/b/readme.txt"]);
    let mut absent = Vec::new();
    Recovery::absent(&job.object, &mut absent);
    assert!(absent.is_empty(), "{absent:?}");
}

// A member whose name is one file's whole path binds that file by name,
// even when another file under a folder shares the name as its bare name.
#[test]
fn a_whole_path_binds_by_name_beside_a_folder_sharing_its_bare_name() {
    let top = payload(39, 6000);
    let nested = payload(40, 4000);
    let files = par3_set(
        "set",
        &[("readme.txt", &top), ("set/a/readme.txt", &nested)],
        BLOCK,
        3,
    );
    let mut job = job(&files);
    let named = job.member("readme.txt", &top);
    let flat = job.member("set_a_readme.txt", &nested);
    bind(&mut job);
    assert!(job.object.covers(named) && !job.object.covers(flat));
    let (outcome, renamed) = identify(&mut job);
    assert_eq!(outcome, RepairOutcome::Clean);
    assert_eq!(renamed, vec![flat]);
    assert_eq!(name_of(&job, named), "readme.txt");
    assert_eq!(name_of(&job, flat), "set/a/readme.txt");
}

// A member that arrived under a described path through folders is bound by
// that path and keeps the name it arrived under; nothing renames it.
#[test]
fn a_member_under_its_whole_path_through_folders_keeps_its_name() {
    let body = payload(41, 6000);
    let other = payload(42, 4000);
    let files = par3_set(
        "set",
        &[("set/b/notes.txt", &body), ("set/a/other.bin", &other)],
        BLOCK,
        3,
    );
    let mut job = job(&files);
    let named = job.member("set/b/notes.txt", &body);
    let also = job.member("set/a/other.bin", &other);
    let mut renamed = Vec::new();
    job.object.bind(&mut job.namespace, &mut renamed);
    assert!(renamed.is_empty(), "{renamed:?}");
    assert!(job.object.covers(named) && job.object.covers(also));
    let (outcome, renamed) = identify(&mut job);
    assert_eq!(outcome, RepairOutcome::Clean);
    assert!(renamed.is_empty(), "{renamed:?}");
    assert_eq!(name_of(&job, named), "set/b/notes.txt");
    assert_eq!(name_of(&job, also), "set/a/other.bin");
}

#[test]
fn a_member_whose_bytes_match_nothing_stays_unbound() {
    let one = payload(12, 9000);
    let two = payload(13, 4000);
    let files = par3_set("set", &[("one.bin", &one), ("two.bin", &two)], BLOCK, 3);
    let mut job = job(&files);
    let named = job.member("two.bin", &two);
    let stranger = job.member("c4b26f83a07d5e19", &payload(14, 9000));
    let (_, renamed) = identify(&mut job);
    assert!(renamed.is_empty());
    assert!(!job.object.covers(stranger) && job.object.covers(named));
    assert_eq!(name_of(&job, stranger), "c4b26f83a07d5e19");
}

#[test]
fn a_hidden_member_still_arriving_holds_the_set_without_asking_for_recovery() {
    let one = payload(15, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 3);
    let mut job = job(&files);
    let hidden = job
        .namespace
        .announce("9725e81b6d3f0a4c", Some(one.len() as u64));
    job.arrive(hidden, 0, &one[..4000], Provenance::Fresh);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    let mut wants = Vec::new();
    Recovery::wants(&job.object, &mut wants);
    assert!(wants.is_empty(), "{wants:?}");
    job.arrive(hidden, 4000, &one[4000..], Provenance::Fresh);
    job.store.members.insert(hidden, one.clone());
    bind(&mut job);
    assert_eq!(
        job.object.outcome(),
        None,
        "a member that completed may be bound"
    );
    let (outcome, renamed) = identify(&mut job);
    assert_eq!(outcome, RepairOutcome::Clean);
    assert_eq!(renamed, vec![hidden]);
}

// Where each matrix packet lies in a volume: its type is the last eight
// bytes of its 48-byte header, and its length sits 24 bytes in.
fn matrix_packets(volume: &[u8]) -> Vec<ByteRange> {
    volume
        .array_windows::<8>()
        .enumerate()
        .filter(|(_, window)| *window == b"PAR CAU\x00")
        .map(|(found, _)| {
            let start = found - 40;
            let length = u64::from_le_bytes(*volume[start + 24..start + 32].as_array().unwrap());
            ByteRange::at(start as u64, length)
        })
        .collect()
}

// Deliver the volume's bytes outside `holes`, which are ascending.
fn deliver_around(job: &mut Job<Par3>, volume: VolumeIndex, bytes: &[u8], holes: &[ByteRange]) {
    let mut at = 0;
    let mut spans = Vec::new();
    for hole in holes {
        spans.push(ByteRange::new(at, hole.start));
        at = hole.end;
    }
    spans.push(ByteRange::new(at, bytes.len() as u64));
    for span in spans.into_iter().filter(|span| !span.is_empty()) {
        deliver(job, volume, bytes, span);
    }
}

fn deliver(job: &mut Job<Par3>, volume: VolumeIndex, bytes: &[u8], range: ByteRange) {
    job.object.deliver(
        Delivery {
            volume,
            offset: range.start,
            bytes: &weaver_graph::Evidenced::from(
                bytes[range.start as usize..range.end as usize].to_vec(),
            ),
            provenance: Provenance::Fresh,
        },
        &mut |_, _| false,
        &mut Vec::new(),
    );
}

// Every volume repeats the matrix packet. The copies are one packet, so the
// set has one matrix, and the blocks of every volume are computed with it:
// all of them are spent.
#[test]
fn a_matrix_packet_repeated_across_volumes_is_one_matrix_and_every_block_is_usable() {
    let one = payload(51, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 3);
    let carrying = files
        .iter()
        .filter(|(_, bytes)| !matrix_packets(bytes).is_empty())
        .count();
    assert!(carrying >= 2, "{carrying} volumes carry the matrix");
    let mut packets = Vec::new();
    for (_, bytes) in &files {
        super::scan(bytes, &mut packets);
    }
    let sets = super::sets(packets);
    assert_eq!(sets.len(), 1);
    assert_eq!(sets[0].matrix_packets().len(), 1);
    let mut job = job(&files);
    let mut wrong = one.clone();
    for at in [100, 3000, 7000] {
        wrong[at] ^= 0x42;
    }
    let member = job.member("one.bin", &wrong);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 3 }
    );
    assert_eq!(reachable(&job.object), 3);
    assert!(job.store.members[&member] == one);
}

// The recovery blocks are in while every copy of the matrix they were
// computed with is still to come: the set waits for it, and rules only once
// it arrives, or once every copy is lost.
#[test]
fn recovery_blocks_ahead_of_their_matrix_wait_until_it_arrives_or_is_lost() {
    let one = payload(52, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 3);
    let mut wrong = one.clone();
    wrong[5000] ^= 0x42;
    let start = |job: &mut Job<Par3>| {
        let volumes: Vec<(VolumeIndex, Vec<ByteRange>)> = files
            .iter()
            .map(|(name, bytes)| {
                let volume = job.name(name, bytes);
                let holes = matrix_packets(bytes);
                deliver_around(job, volume, bytes, &holes);
                (volume, holes)
            })
            .collect();
        let member = job.member("one.bin", &wrong);
        bind(job);
        (volumes, member)
    };

    let mut job = job(&[]);
    let (volumes, member) = start(&mut job);
    let sets = job.object.front_sets();
    assert!(sets[0].matrix_packets().is_empty() && !sets[0].recovery_blocks().is_empty());
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    // Every volume but the last closes over its lost copy; the last copy
    // is still to come.
    let (last, before) = volumes.split_last().unwrap();
    for (volume, holes) in before {
        for hole in holes {
            job.object.volume_lost(*volume, *hole, &mut Vec::new());
        }
        job.object.volume_closed(*volume, &mut Vec::new());
    }
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    let (volume, holes) = last;
    let bytes = &files.last().unwrap().1;
    for hole in holes {
        deliver(&mut job, *volume, bytes, *hole);
    }
    job.object.volume_closed(*volume, &mut Vec::new());
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 1 }
    );
    assert!(job.store.members[&member] == one);

    let mut job = self::job(&[]);
    let (volumes, _) = start(&mut job);
    for (volume, holes) in &volumes {
        for hole in holes {
            job.object.volume_lost(*volume, *hole, &mut Vec::new());
        }
        job.object.volume_closed(*volume, &mut Vec::new());
    }
    assert!(matches!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Impossible {
            damaged: 1,
            reachable: 0
        }
    ));
}

// With the index gone, no volume head describes a set: while damage shows,
// the object waits and asks for the whole of one volume, which carries the
// description ahead of its blocks, and once that volume is in it repairs.
#[test]
fn an_undescribed_set_asks_for_one_volume_and_rules_once_it_is_in() {
    const HEAD: usize = 64;
    let one = payload(51, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 3);
    let volumes: Vec<_> = files
        .iter()
        .filter(|(name, _)| name.contains(".vol"))
        .collect();
    assert!(!volumes.is_empty());
    let mut job = Job::new(Par3::new(OWN), OWN);
    let mut named = Vec::new();
    for (name, bytes) in &volumes {
        let volume = job.name(name, bytes);
        deliver(&mut job, volume, bytes, ByteRange::new(0, HEAD as u64));
        named.push((volume, bytes));
    }
    let mut wrong = one.clone();
    wrong[5000] ^= 0x42;
    let member = job.member("one.bin", &wrong);
    job.arrive(member, 4900, &wrong[4900..5100], Provenance::Damaged);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    let mut out = Vec::new();
    Recovery::wants(&job.object, &mut out);
    let asked: Vec<&Seek> = out
        .iter()
        .filter(|seek| {
            seek.purpose == weaver_graph::Purpose::Recovery && seek.when == weaver_graph::When::Now
        })
        .collect();
    assert_eq!(asked.len(), 1, "{out:?}");
    let volume = asked[0].volume;
    assert_eq!(asked[0].weight, weaver_graph::Weight::FIRST);
    let bytes = named
        .iter()
        .find(|(at, _)| *at == volume)
        .map(|(_, bytes)| *bytes)
        .expect("the asked volume is one of the set's");
    deliver(
        &mut job,
        volume,
        bytes,
        ByteRange::new(HEAD as u64, bytes.len() as u64),
    );
    job.object.volume_closed(volume, &mut Vec::new());
    bind(&mut job);
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { slices } if slices >= 1),
        "{outcome:?}"
    );
    assert!(job.store.members[&member] == one);
}

// A member with a hole read through what arrived: the hole leaves unknown
// only the block it falls in, so one recovery block rebuilds it.
#[test]
fn a_hole_in_a_member_leaves_unknown_only_the_block_it_touches() {
    let one = payload(52, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 1);
    let mut job = job(&files);
    let mut wrong = one.clone();
    let hole = ByteRange::new(5000, 5100);
    wrong[hole.start as usize..hole.end as usize].fill(0);
    let first = job.member("one.bin", &wrong);
    job.store.holes.insert(first, vec![hole]);
    bind(&mut job);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 1 }
    );
    assert!(job.store.members[&first] == one);
}

// A file refused whole beside another the set describes with the same
// bytes: every block of it is held, so it costs no recovery block, and the
// rebuild copies it from the file that holds it.
#[test]
fn a_file_refused_whole_is_copied_from_the_file_holding_its_blocks() {
    let data = payload(71, 9000);
    let files = par3_set(
        "set",
        &[("first.bin", &data), ("again.bin", &data)],
        BLOCK,
        1,
    );
    let mut job = job(&files);
    let first = job.member("first.bin", &data);
    let again = job.namespace.announce("again.bin", Some(data.len() as u64));
    job.store.members.insert(again, vec![0; data.len()]);
    Recovery::refused(&mut job.object, again, ByteRange::new(0, data.len() as u64));
    bind(&mut job);
    assert!(job.object.covers(again));
    let outcome = job
        .object
        .repair(&mut job.store, weaver_graph::Budget::default());
    assert!(
        matches!(outcome, RepairOutcome::Repaired { .. }),
        "{outcome:?}"
    );
    assert!(job.store.members[&again] == data);
    assert!(job.store.members[&first] == data);
}

// The index whole and each recovery volume's head in hand, the member
// arriving but for `lost`, whose bytes the store holds as zeros.
fn par3_downloading(
    one: &[u8],
    files: &[(String, Vec<u8>)],
    lost: ByteRange,
) -> (Job<Par3>, MemberId, Vec<VolumeIndex>) {
    const HEAD: usize = 64;
    let mut job = job(&files[..1]);
    let mut volumes = Vec::new();
    for (name, bytes) in &files[1..] {
        let volume = job.name(name, bytes);
        job.object.deliver(
            Delivery {
                volume,
                offset: 0,
                bytes: &weaver_graph::Evidenced::from(bytes[..HEAD].to_vec()),
                provenance: Provenance::Fresh,
            },
            &mut |_, _| false,
            &mut Vec::new(),
        );
        volumes.push(volume);
    }
    let member = job.namespace.announce("one.bin", Some(one.len() as u64));
    let mut held = one.to_vec();
    held[lost.as_range().start as usize..lost.end as usize].fill(0);
    job.store.members.insert(member, held);
    job.arrive(member, 0, &one[..lost.start as usize], Provenance::Fresh);
    job.arrive(
        member,
        lost.end,
        &one[lost.end as usize..],
        Provenance::Fresh,
    );
    bind(&mut job);
    (job, member, volumes)
}

fn now(job: &Job<Par3>) -> Vec<VolumeIndex> {
    let mut seeks = Vec::new();
    Recovery::wants(&job.object, &mut seeks);
    seeks
        .iter()
        .filter(|seek| seek.when == weaver_graph::When::Now)
        .map(|seek| seek.volume)
        .collect()
}

// The blocks the raised volumes' names say they bring.
fn named(job: &Job<Par3>, raised: &[VolumeIndex]) -> Vec<u64> {
    raised
        .iter()
        .map(|volume| job.object.volumes[volume.0 as usize].named_rows.unwrap())
        .collect()
}

// Exactly enough: the raised volumes bring `needed` blocks, and without the
// largest of them they would not.
fn assert_exactly_enough(job: &Job<Par3>, raised: &[VolumeIndex], needed: u64) {
    let named = named(job, raised);
    let total: u64 = named.iter().sum();
    let largest = named.iter().copied().max().unwrap_or(0);
    assert!(total >= needed, "{named:?} short of {needed}");
    assert!(total - largest < needed, "{named:?} past {needed}");
}

// Brings the rest of every raised volume and closes it.
fn bring(
    job: &mut Job<Par3>,
    raised: &[VolumeIndex],
    volumes: &[VolumeIndex],
    files: &[(String, Vec<u8>)],
) {
    for (volume, (_, bytes)) in volumes.iter().zip(&files[1..]) {
        if !raised.contains(volume) {
            continue;
        }
        deliver(job, *volume, bytes, ByteRange::new(64, bytes.len() as u64));
        job.object.volume_closed(*volume, &mut Vec::new());
    }
}

// Whole blocks that will never come raise, before any repair, the fewest
// recovery volumes that bring as many blocks, smallest first, and leave the
// others parked; with them in hand the first repair rebuilds, and the
// object asks for nothing more. Nothing refused, nothing raised.
#[test]
fn refused_blocks_raise_the_recovery_volumes_before_the_first_repair() {
    let one = payload(71, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 7);
    let lost = ByteRange::new(2 * BLOCK, 4 * BLOCK);

    let (mut job, member, volumes) = par3_downloading(&one, &files, lost);
    assert!(volumes.len() > 2, "{} volumes", volumes.len());
    assert!(now(&job).is_empty(), "nothing refused, nothing raised");
    Recovery::refused(&mut job.object, member, lost);
    assert_eq!(job.object.refused_blocks, 2);
    let early = now(&job);
    assert_exactly_enough(&job, &early, 2);
    assert!(
        early.len() < volumes.len(),
        "a recovery volume stays parked"
    );
    bring(&mut job, &early, &volumes, &files);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 2 }
    );
    assert!(job.store.members[&member] == one);
    assert!(now(&job).is_empty(), "a rebuilt object asks for no more");
}

// A block one of whose articles was refused and another came damaged is one
// block: the refusals count it once, overlapping refusals of it too, and the
// one block raised rebuilds it in the first repair.
#[test]
fn a_refused_block_that_also_came_damaged_is_counted_once() {
    let one = payload(73, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 7);
    let half = BLOCK / 2;
    let lost = ByteRange::new(2 * BLOCK, 2 * BLOCK + half);
    let (mut job, member, volumes) = par3_downloading(&one, &files, lost);
    let mut wrong = one.clone();
    let at = (2 * BLOCK + half + 10) as usize;
    wrong[at] ^= 0x42;
    job.store.members.get_mut(&member).unwrap()[at] = wrong[at];
    job.arrive(
        member,
        at as u64 - 10,
        &wrong[at - 10..at + 10],
        Provenance::Damaged,
    );
    Recovery::refused(&mut job.object, member, lost);
    Recovery::refused(
        &mut job.object,
        member,
        ByteRange::new(2 * BLOCK + 8, 2 * BLOCK + half),
    );
    assert_eq!(job.object.refused_blocks, 1);
    let early = now(&job);
    assert_exactly_enough(&job, &early, 1);
    bring(&mut job, &early, &volumes, &files);
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Repaired { slices: 1 }
    );
    assert!(job.store.members[&member] == one);
}

// PAR3 proves a block only by reading it back, so bytes that came damaged
// raise no volume while the payload downloads: the first repair finds them
// and asks, as before. Refusals are the only early path.
#[test]
fn damaged_bytes_raise_no_volume_before_a_repair_reads_them() {
    let one = payload(74, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 7);
    let (mut job, member, _) = par3_downloading(&one, &files, ByteRange::new(0, 0));
    let mut wrong = one.clone();
    wrong[5000] ^= 0x42;
    job.store.members.insert(member, wrong.clone());
    job.arrive(member, 4900, &wrong[4900..5100], Provenance::Damaged);
    assert!(now(&job).is_empty());
    assert_eq!(
        job.object
            .repair(&mut job.store, weaver_graph::Budget::default()),
        RepairOutcome::Waiting
    );
    assert!(!now(&job).is_empty());
}

// More blocks refused than every volume can bring: the object rules
// impossible as it did, and raises nothing.
#[test]
fn refused_blocks_past_every_volume_raise_nothing() {
    let one = payload(72, 9000);
    let files = par3_set("set", &[("one.bin", &one)], BLOCK, 3);
    let lost = ByteRange::new(0, 8 * BLOCK);
    let (mut job, member, _) = par3_downloading(&one, &files, lost);
    Recovery::refused(&mut job.object, member, lost);
    assert!(now(&job).is_empty());
    assert!(matches!(
        job.object.outcome(),
        Some(RepairOutcome::Impossible { .. })
    ));
}

// A repair works in the memory its grant names, whatever the profile that
// sized it, and in its own 128 MiB only when it is granted none, as PAR2.
#[test]
fn a_repair_works_in_the_memory_its_grant_names() {
    let object = Par3::new(OWN);
    for granted in [32 << 20, 128 << 20, 512 << 20, 1 << 30] {
        let budget = weaver_graph::Budget {
            memory_bytes: Some(granted),
            ..weaver_graph::Budget::default()
        };
        assert_eq!(object.workspace(&budget), granted);
    }
    assert_eq!(
        object.workspace(&weaver_graph::Budget::default()),
        super::REPAIR_MEMORY_LIMIT
    );
    assert_eq!(super::REPAIR_MEMORY_LIMIT, 128 << 20);
}
