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

// The bytes of the critical packets of the set: main, and a description
// and a verification packet per file. The index file carries them once; a
// volume carries them as often as `critical_copies` says.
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
}

// How many times a PAR2 volume of `blocks` recovery blocks repeats the
// critical packets, as par2-rs writes it: the bit length of `blocks`, at
// least once.
fn critical_copies(blocks: u32) -> u64 {
    u64::from(u32::BITS - blocks.leading_zeros()).max(1)
}

// The size of each recovery file a plan's sets will have, the PAR2 index
// then each volume, then the PAR3 index then each volume; and the most
// staging holds of them while they are written.
fn recovery_sizes(plan: &JobPlan, posted: &[(&str, u64)]) -> (Vec<u64>, u64) {
    let mut sizes = Vec::new();
    if let Some(shape) = &plan.par2 {
        let critical = critical_bytes(posted, shape);
        let slice = PACKET_HEADER + RECOVERY_BODY + shape.slice_bytes;
        sizes.push(critical + CREATOR);
        sizes.extend(shape.volumes.iter().map(|&blocks| {
            critical_copies(blocks) * critical + CREATOR + u64::from(blocks) * slice
        }));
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

#[cfg(test)]
mod tests {
    use weaver_posting::recovery::{Par2Request, create_par2};
    use weaver_posting::{
        IdentityPlan, JobSeed, JobSettings, MIN_ARTICLE_BYTES, Obfuscation, PostCancel, Recovery,
        plan_job,
    };

    use super::*;

    // A plan over `files` of the given sizes, PAR2 only, with
    // `recovery_blocks` recovery blocks in the volumes par2-rs lays out.
    fn plan(root: &std::path::Path, sizes: &[u64], volumes: &[u32]) -> JobPlan {
        for (index, &size) in sizes.iter().enumerate() {
            let bytes: Vec<u8> = (0..size).map(|at| (at * 31 + index as u64) as u8).collect();
            std::fs::write(root.join(format!("input {index}.bin")), bytes).unwrap();
        }
        let identity = IdentityPlan {
            seed: JobSeed([9; 32]),
            obfuscation: Obfuscation::None,
            from: "poster <poster@example.invalid>".into(),
            domain: Some("example.invalid".into()),
        };
        let mut settings = JobSettings::new(identity, vec!["alt.binaries.test".into()], 0, 1);
        settings.article_bytes = MIN_ARTICLE_BYTES;
        settings.recovery = Recovery::Par2;
        let mut plan = plan_job("set", root, &[root.to_path_buf()], settings).unwrap();
        let shape = plan.par2.as_mut().unwrap();
        shape.recovery_blocks = volumes.iter().sum();
        shape.volumes = volumes.to_vec();
        plan
    }

    // A PAR3-only plan's recovery figure is the sizes of the PAR3 set the
    // plan holds, so the files it states carry the recovery count creation
    // is given: the PAR2 rule's recovery bytes, in article-sized blocks.
    #[test]
    fn a_par3_plan_states_the_recovery_count_it_creates() {
        let root = tempfile::tempdir().unwrap();
        let sizes = [900_000_u64, 3 * MIN_ARTICLE_BYTES + 17, 70_000];
        let mut plan = plan(root.path(), &sizes, &[1]);
        plan.settings.recovery = Recovery::Par3;
        let plan = plan_job(
            "set",
            root.path(),
            &[root.path().to_path_buf()],
            plan.settings,
        )
        .unwrap();
        assert_eq!(plan.par2, None);
        let shape = plan.par3.clone().unwrap();
        let par2 = weaver_posting::par2_shape(&sizes, MIN_ARTICLE_BYTES).unwrap();
        let wanted =
            (u64::from(par2.recovery_blocks) * par2.slice_bytes).div_ceil(MIN_ARTICLE_BYTES);
        assert_eq!(
            shape.recovery_blocks,
            wanted.div_ceil(shape.cohorts) * shape.cohorts
        );
        let files = plan.par3_sizes().unwrap();
        assert_eq!(files.len(), 1 + shape.volumes().len());
        let size = PlanSize::of(&plan);
        assert_eq!(size.recovery_bytes, files.iter().sum::<u64>());
        let packet = shape.cohorts * (48 + 40 + shape.block_bytes);
        let rows: u64 = files[1..]
            .iter()
            .map(|&file| (file - files[0]) / packet)
            .sum();
        assert_eq!(rows * shape.cohorts, shape.recovery_blocks);
    }

    // The estimate of each PAR2 file of a set is at least what par2-rs
    // writes, for volumes of 1, 2, 4, 8 and more blocks, which repeat the
    // critical packets one to four and more times.
    #[test]
    fn the_par2_estimate_is_at_least_what_par2_rs_writes_at_every_volume_size() {
        for (sizes, volumes) in [
            (&[200_000_u64][..], &[1_u32][..]),
            (&[200_000, 3_000, 1][..], &[1, 2][..]),
            (&[200_000, 70_000][..], &[1, 2, 4][..]),
            (&[400_000, 5, 90_000, 17][..], &[1, 2, 4, 8][..]),
            (&[900_000][..], &[1, 2, 4, 8, 16, 3][..]),
        ] {
            let root = tempfile::tempdir().unwrap();
            let staging = tempfile::tempdir().unwrap();
            let plan = plan(root.path(), sizes, volumes);
            let (estimate, _) = recovery_sizes(&plan, &posted(&plan));
            let shape = plan.par2.clone().unwrap();
            let written = create_par2(
                &plan.files,
                &Par2Request {
                    staging: staging.path(),
                    stem: "set",
                    shape: &shape,
                    memory_limit: 16 * 1024 * 1024,
                    progress: None,
                },
                &PostCancel::new(),
                &mut |_| {},
            )
            .unwrap();
            // Both the index first, then the volumes fewest blocks first.
            let mut estimate_volumes = estimate[1..].to_vec();
            estimate_volumes.sort();
            let estimated = std::iter::once(estimate[0]).chain(estimate_volumes);
            assert_eq!(written.len(), estimate.len(), "volumes {volumes:?}");
            for (file, estimated) in written.iter().zip(estimated) {
                assert!(
                    estimated >= file.size,
                    "{}: estimated {estimated}, written {} (volumes {volumes:?})",
                    file.name,
                    file.size
                );
            }
        }
    }
}
