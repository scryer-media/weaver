// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Sets as posting makes them: one block per article whatever the input's
// size, FFT chosen by the creator, ten percent recovery. Past what one FFT
// cohort holds, the creator deals the blocks round several cohorts. Blocks
// here are tiny so tens of thousands of them stay quick.

use std::sync::Arc;

use par3_rs::creation::{CreationCodec, CreationOptions, CreationPlan, CreationSource};
use par3_rs::source::{MemorySourceAccess, SourceId};
use weaver_graph::recovery::RepairOutcome;
use weaver_graph::{Budget, ObjectId, Provenance, Recovery};

use super::super::Par3;
use crate::par3::columns::{COLUMNS, WHOLE};
use crate::testing::{Job, payload};

const OWN: ObjectId = ObjectId(11);
const BLOCK: u64 = 64;
const PERCENT: u32 = 10;

// The set over `files` the creator makes with FFT chosen for the blocks,
// `PERCENT` recovery, the index first; and the cohorts it dealt them round.
fn fft_auto(stem: &str, files: &[(&str, &[u8])]) -> (Vec<(String, Vec<u8>)>, u64) {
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
    // The creator sets aside a kibibyte of its plan for every block, past
    // its default allowance once a set holds more than 65,536 blocks.
    let mut options = CreationOptions {
        block_size: BLOCK,
        codec: CreationCodec::FftAuto,
        ..CreationOptions::default()
    };
    options.execution.retained_bytes = 256 << 20;
    let plan =
        CreationPlan::build_with_recovery_percent(Arc::new(access), &sources, options, PERCENT)
            .unwrap();
    let cohorts = plan.requirements().cohorts;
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
    (outputs, cohorts)
}

// A member of `blocks` blocks, its set, and the member arriving with every
// block of `damaged` wrong and marked damaged: the set binds it, finds the
// damage, and rebuilds every damaged block, by columns as a repair first
// tries and by whole blocks alike.
fn repairs_damage_spread_over_cohorts(blocks: u64, cohorts: u64, damaged: &[u64]) {
    let body = payload(blocks, (blocks * BLOCK) as usize);
    let (files, made) = fft_auto("big", &[("big.bin", &body)]);
    assert_eq!(made, cohorts, "cohorts for {blocks} blocks");
    let mut spread: Vec<u64> = damaged.iter().map(|block| block % cohorts).collect();
    spread.sort_unstable();
    spread.dedup();
    assert_eq!(spread.len() as u64, cohorts, "damage in every cohort");
    for whole in [false, true] {
        WHOLE.with(|only| only.set(whole));
        COLUMNS.with(|done| done.set(None));
        repairs(&files, &body, blocks, damaged);
        let by_columns = COLUMNS.with(std::cell::Cell::get).is_some();
        WHOLE.with(|only| only.set(false));
        assert_eq!(by_columns, !whole, "repaired by columns");
    }
}

fn repairs(files: &[(String, Vec<u8>)], body: &[u8], blocks: u64, damaged: &[u64]) {
    let mut job = Job::new(Par3::new(OWN), OWN);
    for (name, bytes) in files {
        job.volume(name, bytes, 64 << 10, false);
    }
    let mut wrong = body.to_vec();
    for block in damaged {
        wrong[(block * BLOCK + 7) as usize] ^= 0x5a;
    }
    let member = job.member("big.bin", &wrong);
    for block in damaged {
        let at = (block * BLOCK) as usize;
        job.arrive(
            member,
            at as u64,
            &wrong[at..at + BLOCK as usize],
            Provenance::Damaged,
        );
    }
    let mut renamed = Vec::new();
    job.object.bind(&mut job.namespace, &mut renamed);
    assert!(job.object.covers(member));
    let outcome = job.object.repair(&mut job.store, Budget::default());
    assert_eq!(
        outcome,
        RepairOutcome::Repaired {
            slices: damaged.len() as u64
        }
    );
    let mut sets = Vec::new();
    job.object.sets(&mut sets);
    assert_eq!(sets.len(), 1);
    assert_eq!(sets[0].damaged_slices, damaged.len() as u64);
    assert!(
        sets[0].blocks_reachable >= blocks * u64::from(PERCENT) / 100,
        "{}",
        sets[0].blocks_reachable
    );
    assert!(job.store.members[&member] == body);
}

// Forty thousand blocks and ten percent recovery fit one cohort: the
// creator deals them round none.
#[test]
fn forty_thousand_blocks_under_fft_auto_repair_damage_spread_through_the_set() {
    repairs_damage_spread_over_cohorts(40_000, 1, &[3, 4, 19_999, 20_000, 39_998]);
}

// Seventy thousand blocks and ten percent recovery are dealt round two
// cohorts: damage in both, at both ends and the middle, is rebuilt.
#[test]
fn seventy_thousand_blocks_under_fft_auto_repair_damage_in_both_cohorts() {
    repairs_damage_spread_over_cohorts(70_000, 2, &[3, 4, 35_001, 35_002, 69_998, 69_999]);
}
