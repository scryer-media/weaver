// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a plan will take before it runs: the articles it posts and the
// staging its recovery set needs. Recovery files are not written until the
// job runs, so both are estimates from the PAR2 shape, made a little over
// the PAR2 packet sizes so the staging need is not under what is written.

use weaver_posting::{FileParts, JobPlan, Par2Shape};

// A PAR2 packet's header.
const PACKET_HEADER: u64 = 64;
// Main packet body before its file ids, and per file id.
const MAIN_BODY: u64 = 12;
const MAIN_PER_FILE: u64 = 16;
// File description body before the name.
const DESCRIPTION_BODY: u64 = 56;
// File verification body before its entries, and per block entry.
const VERIFICATION_BODY: u64 = 16;
const VERIFICATION_PER_BLOCK: u64 = 20;
// A recovery slice packet's body before the slice.
const RECOVERY_BODY: u64 = 4;
// The creator packet, with room for its text.
const CREATOR: u64 = 128;

// The bytes of the packets every PAR2 file of the set carries: main, a
// description and a verification packet per file, and the creator.
fn critical_bytes(plan: &JobPlan, shape: &Par2Shape) -> u64 {
    let files = plan.files.len() as u64;
    let names: u64 = plan
        .files
        .iter()
        .map(|file| (file.name.len() as u64).div_ceil(4) * 4)
        .sum();
    PACKET_HEADER
        + MAIN_BODY
        + MAIN_PER_FILE * files
        + files * (2 * PACKET_HEADER + DESCRIPTION_BODY + VERIFICATION_BODY)
        + names
        + VERIFICATION_PER_BLOCK * u64::from(shape.input_blocks)
        + CREATOR
}

// The size of each recovery file a plan's PAR2 set will have: the index,
// then each volume.
fn recovery_sizes(plan: &JobPlan) -> Vec<u64> {
    let Some(shape) = &plan.par2 else {
        return Vec::new();
    };
    let critical = critical_bytes(plan, shape);
    let slice = PACKET_HEADER + RECOVERY_BODY + shape.slice_bytes;
    std::iter::once(critical)
        .chain(
            shape
                .volumes
                .iter()
                .map(|&blocks| critical + u64::from(blocks) * slice),
        )
        .collect()
}

// What a plan is: payload bytes and articles, recovery bytes and articles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PlanSize {
    pub files: usize,
    pub payload_bytes: u64,
    pub payload_articles: u64,
    pub recovery_bytes: u64,
    pub recovery_articles: u64,
}

impl PlanSize {
    pub fn of(plan: &JobPlan) -> Self {
        let article = plan.settings.article_bytes;
        let parts =
            |size: u64| FileParts::new(size, article).map_or(0, |parts| u64::from(parts.count()));
        let recovery = recovery_sizes(plan);
        Self {
            files: plan.files.len(),
            payload_bytes: plan.files.iter().map(|file| file.size).sum(),
            payload_articles: plan.files.iter().map(|file| parts(file.size)).sum(),
            recovery_bytes: recovery.iter().sum(),
            recovery_articles: recovery.iter().map(|&size| parts(size)).sum(),
        }
    }

    pub fn articles(&self) -> u64 {
        self.payload_articles + self.recovery_articles
    }

    pub fn bytes(&self) -> u64 {
        self.payload_bytes + self.recovery_bytes
    }

    // What staging must hold for the run: the recovery set.
    pub fn staging_bytes(&self) -> u64 {
        self.recovery_bytes
    }
}
