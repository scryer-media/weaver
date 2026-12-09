// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a plan will take before it runs: the articles it posts and the
// staging its archive and recovery sets need. Neither is written until the
// job runs, so both are estimates from each set's shape, made a little over
// the packet sizes so the staging need is not under what is written.

use weaver_posting::{FileParts, JobPlan, Par2Shape, par3_peak_bytes};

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

// The names and sizes of the files a plan posts: its inputs, or in 7z mode
// the one archive, at its estimate.
fn posted(plan: &JobPlan) -> Vec<(&str, u64)> {
    match &plan.archive {
        Some(archive) => vec![(archive.name.as_str(), archive.estimate_bytes)],
        None => plan
            .files
            .iter()
            .map(|file| (file.name.as_str(), file.size))
            .collect(),
    }
}

// The bytes of the packets every PAR2 file of the set carries: main, a
// description and a verification packet per file, and the creator.
fn critical_bytes(posted: &[(&str, u64)], shape: &Par2Shape) -> u64 {
    let files = posted.len() as u64;
    let names: u64 = posted
        .iter()
        .map(|(name, _)| (name.len() as u64).div_ceil(4) * 4)
        .sum();
    PACKET_HEADER
        + MAIN_BODY
        + MAIN_PER_FILE * files
        + files * (2 * PACKET_HEADER + DESCRIPTION_BODY + VERIFICATION_BODY)
        + names
        + VERIFICATION_PER_BLOCK * u64::from(shape.input_blocks)
        + CREATOR
}

// The size of each recovery file a plan's sets will have, the PAR2 index
// then each volume, then the PAR3 index then each volume; and the most
// staging holds of them while they are written.
fn recovery_sizes(plan: &JobPlan, posted: &[(&str, u64)]) -> (Vec<u64>, u64) {
    let mut sizes = Vec::new();
    if let Some(shape) = &plan.par2 {
        let critical = critical_bytes(posted, shape);
        let slice = PACKET_HEADER + RECOVERY_BODY + shape.slice_bytes;
        sizes.push(critical);
        sizes.extend(
            shape
                .volumes
                .iter()
                .map(|&blocks| critical + u64::from(blocks) * slice),
        );
    }
    let mut staged: u64 = sizes.iter().sum();
    if let (Some(shape), Some(par3)) = (&plan.par3, plan.par3_sizes()) {
        staged += par3_peak_bytes(shape, &par3);
        sizes.extend(par3);
    }
    (sizes, staged)
}

// What a plan is: payload bytes and articles, recovery bytes and articles.
// In 7z mode the payload is the archive's estimate, which is also staged; a
// compressing codec's estimate is the uncompressed size, an upper bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PlanSize {
    pub files: usize,
    pub payload_bytes: u64,
    pub payload_articles: u64,
    pub recovery_bytes: u64,
    pub recovery_articles: u64,
    pub archive_bytes: u64,
    // The most staging holds of the recovery sets while they are made: the
    // PAR2 files, then the PAR3 set at its peak, spool included.
    pub recovery_staging_bytes: u64,
}

impl PlanSize {
    pub fn of(plan: &JobPlan) -> Self {
        let article = plan.settings.article_bytes;
        let parts =
            |size: u64| FileParts::new(size, article).map_or(0, |parts| u64::from(parts.count()));
        let posted = posted(plan);
        let (recovery, recovery_staging_bytes) = recovery_sizes(plan, &posted);
        Self {
            files: plan.files.len(),
            payload_bytes: posted.iter().map(|&(_, size)| size).sum(),
            payload_articles: posted.iter().map(|&(_, size)| parts(size)).sum(),
            recovery_bytes: recovery.iter().sum(),
            recovery_articles: recovery.iter().map(|&size| parts(size)).sum(),
            archive_bytes: plan
                .archive
                .as_ref()
                .map_or(0, |archive| archive.estimate_bytes),
            recovery_staging_bytes,
        }
    }

    pub fn articles(&self) -> u64 {
        self.payload_articles + self.recovery_articles
    }

    pub fn bytes(&self) -> u64 {
        self.payload_bytes + self.recovery_bytes
    }

    // What staging must hold for the run: the archive and the recovery sets
    // at their peak.
    pub fn staging_bytes(&self) -> u64 {
        self.archive_bytes + self.recovery_staging_bytes
    }
}
