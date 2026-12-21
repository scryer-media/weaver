// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Repair by columns: the bytes no article vouched for are the damage, and
// par3-rs's repair session rebuilds only those columns where its plan says
// that needs fewer blocks or costs less than rebuilding whole blocks.

use super::*;
use crate::par3::columns::{COLUMNS, PLANS, STALE, TRIED, WHOLE};
use crate::testing::segments;

const ARTICLE: u64 = 700;

// What one repair came to, and what it cost the namespace.
#[derive(Debug, PartialEq)]
struct Repair {
    outcome: RepairOutcome,
    columns: bool,
    // Repairs by columns run, whether or not one finished, and their plans.
    tried: u32,
    plans: u32,
    reads: usize,
    read_bytes: u64,
    volume_reads: usize,
    writes: usize,
}

// A payload of `blocks` blocks, the articles `lost` never came and every
// other one vouched for by its checksum, with every recovery volume of
// `recovery` blocks in hand. `flipped` bytes arrived wrong in articles
// that vouched for them anyway, as when the poster's copy was bad.
fn lost_articles(
    blocks: u64,
    recovery: u64,
    lost: &[u64],
    flipped: &[u64],
) -> (Job<Par3>, MemberId, Vec<u8>) {
    let data = payload(73, (blocks * BLOCK) as usize);
    let files = par3_set("set", &[("payload.bin", &data)], BLOCK, recovery);
    lost_articles_of(data, &files, lost, flipped)
}

// `lost_articles` of the payload `data`, with the volumes `files` in hand.
fn lost_articles_of(
    data: Vec<u8>,
    files: &[(String, Vec<u8>)],
    lost: &[u64],
    flipped: &[u64],
) -> (Job<Par3>, MemberId, Vec<u8>) {
    let length = data.len() as u64;
    let mut job = job(files);
    let member = job.namespace.announce("payload.bin", Some(length));
    let mut held = data.clone();
    for at in flipped {
        held[*at as usize] ^= 0x5A;
    }
    let holes: Vec<ByteRange> = lost
        .iter()
        .map(|article| ByteRange::new(article * ARTICLE, ((article + 1) * ARTICLE).min(length)))
        .collect();
    for hole in &holes {
        held[hole.start as usize..hole.end as usize].fill(0);
    }
    job.store.members.insert(member, held.clone());
    let arrived: Vec<ByteRange> = (0..length.div_ceil(ARTICLE))
        .filter(|article| !lost.contains(article))
        .map(|article| ByteRange::new(article * ARTICLE, ((article + 1) * ARTICLE).min(length)))
        .collect();
    for range in &arrived {
        let bytes = &held[range.start as usize..range.end as usize];
        job.arrive(member, range.start, bytes, Provenance::Fresh);
    }
    bind(&mut job);
    for range in &arrived {
        let bytes = &held[range.start as usize..range.end as usize];
        job.object
            .feed(member, &segments(range.start, bytes, ARTICLE, BLOCK, true));
    }
    job.store.holes.insert(member, holes);
    job.store.reads = 0;
    job.store.read_bytes = 0;
    job.store.volume_reads = 0;
    job.store.writes = 0;
    (job, member, data)
}

fn repair(job: &mut Job<Par3>, memory: Option<u64>, whole: bool) -> Repair {
    WHOLE.with(|only| only.set(whole));
    COLUMNS.with(|done| done.set(None));
    TRIED.with(|tried| tried.set(0));
    PLANS.with(|plans| plans.set(0));
    let budget = weaver_graph::Budget {
        memory_bytes: memory,
        ..weaver_graph::Budget::default()
    };
    let outcome = job.object.repair(&mut job.store, budget);
    WHOLE.with(|only| only.set(false));
    Repair {
        outcome,
        columns: COLUMNS.with(std::cell::Cell::get).is_some(),
        tried: TRIED.with(std::cell::Cell::get),
        plans: PLANS.with(std::cell::Cell::get),
        reads: job.store.reads,
        read_bytes: job.store.read_bytes,
        volume_reads: job.store.volume_reads,
        writes: job.store.writes,
    }
}

// One lost article damages two blocks at columns that do not meet: one
// recovery block rebuilds them by columns, where whole blocks would need
// two.
#[test]
fn one_block_rebuilds_two_damaged_blocks_by_columns() {
    let (mut job, member, data) = lost_articles(8, 1, &[2], &[]);
    let repaired = repair(&mut job, None, false);
    assert!(
        matches!(repaired.outcome, RepairOutcome::Repaired { .. }),
        "{repaired:?}"
    );
    assert!(repaired.columns, "{repaired:?}");
    assert_eq!(job.store.members[&member], data);

    let (mut job, _, _) = lost_articles(8, 1, &[2], &[]);
    let whole = repair(&mut job, None, true);
    assert!(
        matches!(whole.outcome, RepairOutcome::Impossible { .. }),
        "{whole:?}"
    );
    eprintln!("columns {repaired:?}, whole {whole:?}");
}

// With blocks enough for either, the repair the plan picks writes the
// same bytes as whole-block repair and comes to the same outcome. By
// columns it writes only what the lost articles held. Blocks this small
// make each read call dear, so the plan takes whole blocks for most.
#[test]
fn columns_and_whole_blocks_write_the_same_bytes() {
    for (lost, by_columns) in [
        (&[2u64][..], None),
        (&[2, 9], None),
        (&[2, 3, 4], None),
        (&[2, 3, 4, 5, 6, 7], None),
    ] {
        let (mut by_plan, member, data) = lost_articles(24, 8, lost, &[]);
        let planned = repair(&mut by_plan, None, false);
        let (mut by_blocks, _, _) = lost_articles(24, 8, lost, &[]);
        let whole = repair(&mut by_blocks, None, true);
        assert_eq!(by_plan.store.members[&member], data, "{lost:?}");
        assert_eq!(by_blocks.store.members[&member], data, "{lost:?}");
        assert_eq!(planned.outcome, whole.outcome, "{lost:?}");
        assert!(!whole.columns && whole.tried == 0);
        if let Some(by_columns) = by_columns {
            assert_eq!(planned.columns, by_columns, "{lost:?}");
        }
        if planned.columns {
            assert!(whole.writes > planned.writes, "{lost:?}: {whole:?}");
        }
        eprintln!("{lost:?}: planned {planned:?}, whole {whole:?}");
    }
}

// Damage the articles could not see, a byte they vouched for that came
// wrong, is located to no range: the repair by columns finds it when its
// rebuilt extent fails its fingerprint, writes nothing, and the whole-block
// repair the set falls back to rebuilds every damaged block exactly.
#[test]
fn damage_the_articles_missed_falls_back_to_whole_blocks() {
    // Article 2 is lost, touching blocks 1 and 2, and block 1 carries a
    // flipped byte in the part of it an article vouched for.
    let flipped = BLOCK + 100;
    let (mut job, member, data) = lost_articles(8, 4, &[2], &[flipped]);
    let repaired = repair(&mut job, None, false);
    assert!(
        matches!(repaired.outcome, RepairOutcome::Repaired { .. }),
        "{repaired:?}"
    );
    assert_eq!(
        (repaired.tried, repaired.columns),
        (1, false),
        "{repaired:?}"
    );
    assert_eq!(job.store.members[&member], data);
}

// Blocks that failed with every byte vouched for are damaged whole, and
// rebuild exactly whichever repair the plan picks.
#[test]
fn whole_damaged_blocks_rebuild_exactly() {
    let (mut job, member, data) = lost_articles(8, 4, &[], &[3 * BLOCK + 17, 6 * BLOCK]);
    let repaired = repair(&mut job, None, false);
    assert_eq!(repaired.outcome, RepairOutcome::Repaired { slices: 2 });
    assert_eq!(job.store.members[&member], data);
}

// Under a grant far smaller than the default, the repair by columns still
// rebuilds the payload exactly. Below what the session's own metadata
// takes, it runs no repair by columns, and one block is too few for whole
// blocks.
#[test]
fn columns_rebuild_exactly_under_a_small_grant() {
    let (mut job, _, _) = lost_articles(8, 1, &[2], &[]);
    let refused = repair(&mut job, Some(32 << 10), false);
    assert!(
        matches!(refused.outcome, RepairOutcome::Impossible { .. }),
        "{refused:?}"
    );
    assert_eq!(
        (refused.tried, refused.columns, refused.writes),
        (1, false, 0)
    );
    for memory in [128 << 10, 256 << 10, 1 << 20] {
        let (mut job, member, data) = lost_articles(8, 1, &[2], &[]);
        let repaired = repair(&mut job, Some(memory), false);
        assert!(
            matches!(repaired.outcome, RepairOutcome::Repaired { .. }),
            "{memory}: {repaired:?}"
        );
        assert!(repaired.columns, "{memory}");
        assert_eq!(job.store.members[&member], data, "{memory}");
    }
}

// What a repair of a lost article reads of the volumes beyond what the scan
// of the same set reads when nothing is lost: the reads, and their bytes.
fn spent(recovery: u64, whole: bool) -> (Repair, usize, u64) {
    let (mut job, _, _) = lost_articles(24, recovery, &[], &[]);
    assert_eq!(repair(&mut job, None, false).outcome, RepairOutcome::Clean);
    let scan = (job.store.volume_reads, job.store.volume_read_bytes);
    let (mut job, member, data) = lost_articles(24, recovery, &[2], &[]);
    let repaired = repair(&mut job, None, whole);
    assert!(
        matches!(repaired.outcome, RepairOutcome::Repaired { .. }),
        "{repaired:?}"
    );
    assert_eq!(job.store.members[&member], data);
    let reads = job.store.volume_reads - scan.0;
    let bytes = job.store.volume_read_bytes - scan.1;
    (repaired, reads, bytes)
}

// The recovery blocks are read back only as a repair spends them, each once,
// by the read that authenticates it: with eight in hand and the two blocks
// a lost article touches to rebuild whole, the repair reads two packets and
// nothing of the other six.
#[test]
fn only_the_spent_recovery_blocks_are_read() {
    for whole in [true, false] {
        let (repaired, reads, bytes) = spent(8, whole);
        assert!(!repaired.columns, "{repaired:?}");
        assert_eq!(reads, 2, "{repaired:?}");
        // Two whole packets: each a block and its header.
        assert_eq!(bytes % 2, 0);
        assert!((BLOCK + 1..BLOCK + 256).contains(&(bytes / 2)), "{bytes}");
    }
}

// A recovery block whose bytes changed in the volume after the scan admitted
// it fails the read that authenticates it as the repair spends it: the set
// leaves it out, spends another in its place, and rebuilds exactly. The one
// bad read is the only read beyond the blocks spent.
#[test]
fn a_spent_block_that_does_not_authenticate_is_replaced() {
    let scan_reads = {
        let (mut job, _, _) = lost_articles(24, 8, &[], &[]);
        repair(&mut job, None, true);
        job.store.volume_reads
    };
    let (mut job, member, data) = lost_articles(24, 8, &[2], &[]);
    let mut spoiled = 0;
    for bytes in job.store.volumes.values_mut() {
        let at = bytes
            .windows(8)
            .position(|window| window == b"PAR REC\0")
            .map(|at| at - 40);
        if let Some(at) = at {
            // Well inside the block's bytes, past the packet's fields.
            bytes[at + 48 + 64 + 300] ^= 0x5A;
            spoiled += 1;
        }
    }
    assert!(spoiled > 0);
    let repaired = repair(&mut job, None, true);
    assert!(
        matches!(repaired.outcome, RepairOutcome::Repaired { .. }),
        "{repaired:?}"
    );
    assert_eq!(job.store.members[&member], data);
    let reads = job.store.volume_reads - scan_reads;
    assert!(reads > 2, "a bad block was spent and replaced: {reads}");
    assert!(reads <= 2 + spoiled, "{reads} reads, {spoiled} spoiled");
}

// A set most of whose recovery blocks changed after the scan admitted them
// rebuilds exactly from the few that did not, as one with a single bad
// block does, and settles its blocks a bounded number of times: not once
// for each bad block.
#[test]
fn many_blocks_that_do_not_authenticate_are_left_out_together() {
    use crate::par3::volumes::SETTLED;
    let (mut job, member, data) = lost_articles(24, 40, &[2], &[]);
    // Every recovery block but the last two, in the order the volumes hold
    // them.
    let mut places = Vec::new();
    for (volume, bytes) in &job.store.volumes {
        let found = bytes
            .windows(8)
            .enumerate()
            .filter(|(_, window)| *window == b"PAR REC\0")
            .map(|(at, _)| (*volume, at - 40));
        places.extend(found);
    }
    assert_eq!(places.len(), 40);
    let spoiled = places.len() - 2;
    for (volume, at) in &places[..spoiled] {
        job.store.volumes.get_mut(volume).unwrap()[at + 48 + 64 + 300] ^= 0x5A;
    }
    let before = SETTLED.with(std::cell::Cell::get);
    let repaired = repair(&mut job, None, true);
    let settled = SETTLED.with(std::cell::Cell::get) - before;
    assert!(
        matches!(repaired.outcome, RepairOutcome::Repaired { .. }),
        "{repaired:?}"
    );
    assert_eq!(job.store.members[&member], data);
    assert!(settled < 16, "{settled} for {spoiled} bad blocks");
}

// One recovery block is enough only by columns, and it was posted twice: the
// copy the repair by columns is handed does not authenticate, so the copies
// are authenticated and the columns repaired from the one that does,
// whichever of the two it is.
#[test]
fn columns_are_repaired_from_the_copy_of_a_block_that_authenticates() {
    for bad in 0..2 {
        let data = payload(73, (8 * BLOCK) as usize);
        let mut files = par3_set("set", &[("payload.bin", &data)], BLOCK, 1);
        let again: Vec<(String, Vec<u8>)> = files
            .iter()
            .filter(|(_, bytes)| bytes.windows(8).any(|window| window == b"PAR REC\0"))
            .map(|(name, bytes)| (format!("again.{name}"), bytes.clone()))
            .collect();
        files.extend(again);
        let (mut job, member, data) = lost_articles_of(data, &files, &[2], &[]);
        let mut places = Vec::new();
        for (volume, bytes) in &job.store.volumes {
            let found = bytes
                .windows(8)
                .position(|window| window == b"PAR REC\0")
                .map(|at| (*volume, at - 40));
            places.extend(found);
        }
        assert_eq!(places.len(), 2);
        let (volume, at) = places[bad];
        job.store.volumes.get_mut(&volume).unwrap()[at + 48 + 64 + 300] ^= 0x5A;
        let repaired = repair(&mut job, None, false);
        assert!(
            matches!(repaired.outcome, RepairOutcome::Repaired { .. }),
            "copy {bad} bad: {repaired:?}"
        );
        assert!(repaired.columns, "copy {bad} bad: {repaired:?}");
        assert_eq!(job.store.members[&member], data, "copy {bad} bad");
    }
}

// A member that changed after the plan was made is planned again, and the
// second plan rebuilds it.
#[test]
fn a_member_changed_since_the_plan_is_planned_again() {
    let (mut job, member, data) = lost_articles(8, 1, &[2], &[]);
    STALE.with(|stale| stale.set(true));
    let repaired = repair(&mut job, None, false);
    assert!(repaired.columns, "{repaired:?}");
    assert_eq!(repaired.plans, 2, "{repaired:?}");
    assert_eq!(job.store.members[&member], data);
}

// A set whose every file another set already ruled clean as it stands rules
// clean as well and reads no member back; its ruling says it read nothing.
// Without that word it reads the member back to rule.
#[test]
fn a_set_another_set_vouched_for_reads_nothing_back() {
    let ruled = |job: &Job<Par3>| {
        let mut sets = Vec::new();
        job.object.sets(&mut sets);
        sets.iter()
            .map(|set| (set.outcome, set.read))
            .collect::<Vec<_>>()
    };
    let (mut job, member, _) = lost_articles(8, 1, &[], &[]);
    job.store.vouched.insert(member);
    let vouched = repair(&mut job, None, false);
    assert_eq!(vouched.outcome, RepairOutcome::Clean, "{vouched:?}");
    assert_eq!((vouched.reads, vouched.read_bytes), (0, 0), "{vouched:?}");
    assert_eq!(ruled(&job), [(Some(RepairOutcome::Clean), false)]);

    let (mut job, _, _) = lost_articles(8, 1, &[], &[]);
    let own = repair(&mut job, None, false);
    assert_eq!(own.outcome, RepairOutcome::Clean, "{own:?}");
    assert!(own.reads > 0, "{own:?}");
    assert_eq!(ruled(&job), [(Some(RepairOutcome::Clean), true)]);
}
