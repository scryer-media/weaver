// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Repair by columns: the bytes no article vouched for are the damage, and
// par2-rs rebuilds only those columns where its plan says that needs fewer
// blocks or costs less than rebuilding whole slices.

use super::*;
use crate::par2::repair::{COLUMNS, TRIED, WHOLE};

// What one repair came to, and what it cost the namespace.
#[derive(Debug, PartialEq)]
struct Repair {
    outcome: RepairOutcome,
    columns: bool,
    // Column repairs run, whether or not one finished.
    tried: u32,
    reads: usize,
    read_bytes: u64,
    writes: usize,
}

// A payload of `slices` slices, the articles `lost` never came and every
// other one vouched for by its checksum, with every recovery volume of
// `recovery` blocks in hand. `flipped` bytes arrived wrong in articles
// that vouched for them anyway, as when the poster's copy was bad.
fn lost_articles(
    slices: u64,
    recovery: u32,
    lost: &[u64],
    flipped: &[u64],
) -> (Job<Par2>, MemberId, Vec<u8>) {
    let data = payload(71, (slices * BLOCK) as usize);
    let length = data.len() as u64;
    let files = par2_set("set", &[("payload.bin", &data)], BLOCK, recovery, 1);
    let mut job = job(&files);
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
    job.store.writes = 0;
    (job, member, data)
}

fn repair(job: &mut Job<Par2>, memory: Option<u64>, whole: bool) -> Repair {
    WHOLE.with(|only| only.set(whole));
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
        reads: job.store.reads,
        read_bytes: job.store.read_bytes,
        writes: job.store.writes,
    }
}

// Two lost articles damage four slices, but no column of them is more
// than three slices deep: three blocks rebuild them by columns, where whole
// slices would need four.
#[test]
fn three_blocks_rebuild_four_damaged_slices_by_columns() {
    let (mut job, member, data) = lost_articles(16, 3, &[2, 3], &[]);
    let repaired = repair(&mut job, None, false);
    assert_eq!(repaired.outcome, RepairOutcome::Repaired { slices: 4 });
    assert!(repaired.columns);
    assert_eq!(job.store.members[&member], data);

    let (mut job, _, _) = lost_articles(16, 3, &[2, 3], &[]);
    let whole = repair(&mut job, None, true);
    assert!(
        matches!(whole.outcome, RepairOutcome::Impossible { .. }),
        "{whole:?}"
    );
}

// With blocks enough for either, the repair the plan picks writes the
// same bytes as whole-slice repair and comes to the same outcome. By
// columns it writes one range per lost article rather than every slice
// they touch, and reads the damaged slices whole to check them; where
// the lost articles overlap at a column as deep as the slices they span,
// the plan takes whole slices.
#[test]
fn columns_and_whole_slices_write_the_same_bytes() {
    for (lost, by_columns) in [(&[2u64][..], true), (&[2, 9], true), (&[2, 3, 4], false)] {
        let (mut by_plan, member, data) = lost_articles(24, 8, lost, &[]);
        let planned = repair(&mut by_plan, None, false);
        let (mut by_slices, _, _) = lost_articles(24, 8, lost, &[]);
        let whole = repair(&mut by_slices, None, true);
        assert_eq!(by_plan.store.members[&member], data, "{lost:?}");
        assert_eq!(by_slices.store.members[&member], data, "{lost:?}");
        assert_eq!(planned.outcome, whole.outcome, "{lost:?}");
        assert!(!whole.columns && whole.tried == 0);
        assert_eq!(planned.columns, by_columns, "{lost:?}");
        if by_columns {
            assert_eq!(planned.writes, lost.len(), "{lost:?}");
            assert!(whole.writes > planned.writes, "{lost:?}: {whole:?}");
        } else {
            assert_eq!(planned, whole, "{lost:?}");
        }
    }
}

// Damage the articles could not see, a byte they vouched for that came
// wrong, is located to no range: the repair by columns finds it when its
// rebuilt slice fails, writes nothing, and the whole-slice repair the set
// falls back to rebuilds every damaged slice exactly.
#[test]
fn damage_the_articles_missed_falls_back_to_whole_slices() {
    // Article 2 is lost, touching slices 2 to 4, and slice 2 carries a
    // flipped byte in the part of it an article vouched for.
    let flipped = 2 * BLOCK + 100;
    let (mut job, member, data) = lost_articles(16, 8, &[2], &[flipped]);
    let repaired = repair(&mut job, None, false);
    assert!(
        matches!(repaired.outcome, RepairOutcome::Repaired { .. }),
        "{repaired:?}"
    );
    assert_eq!((repaired.tried, repaired.columns), (1, false));
    assert_eq!(job.store.members[&member], data);
}

// Slices that failed with every byte vouched for are damaged whole: the
// plan prices whole slices no dearer, and the set rebuilds them so.
#[test]
fn whole_damaged_slices_are_rebuilt_as_whole_slices() {
    let (mut job, member, data) = lost_articles(16, 4, &[], &[3 * BLOCK + 17, 7 * BLOCK]);
    let repaired = repair(&mut job, None, false);
    assert_eq!(repaired.outcome, RepairOutcome::Repaired { slices: 2 });
    assert!(!repaired.columns);
    assert_eq!(job.store.members[&member], data);
}

// Under a grant far smaller than the default, the repair by columns still
// rebuilds the payload exactly.
#[test]
fn columns_rebuild_exactly_under_a_small_grant() {
    for memory in [64 << 10, 256 << 10, 1 << 20] {
        let (mut job, member, data) = lost_articles(16, 3, &[2, 3], &[]);
        let repaired = repair(&mut job, Some(memory), false);
        assert_eq!(
            repaired.outcome,
            RepairOutcome::Repaired { slices: 4 },
            "{memory}"
        );
        assert!(repaired.columns, "{memory}");
        assert_eq!(job.store.members[&member], data, "{memory}");
    }
}
