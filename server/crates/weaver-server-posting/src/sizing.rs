// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a plan will take before it runs: the articles it posts and the
// staging its archive and recovery sets need. Neither is written until the
// job runs, so both are estimates from each set's shape, made a little over
// the packet sizes so the staging need is not under what is written.

use std::path::Path;

use weaver_posting::{
    CutStyle, FileParts, JobPlan, Par2Shape, PostCheckpoint, par2_names, par3_names,
    par3_peak_bytes,
};
use weaver_server_disk::store::{Disk, Location, Stat};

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
// staging holds of each set while it is written, PAR2 then PAR3.
fn recovery_sizes(plan: &JobPlan, posted: &[(&str, u64)]) -> (Vec<u64>, [u64; 2]) {
    let mut sizes = Vec::new();
    if let Some(shape) = &plan.par2 {
        let critical = critical_bytes(posted, shape);
        let slice = PACKET_HEADER + RECOVERY_BODY + shape.slice_bytes;
        // The BLAKE3 index, once in every file of the set, counted as if it
        // is written: par2-rs leaves it out of a set it does not cover.
        let index = shape.blake3_index_bytes(posted.len());
        sizes.push(critical + CREATOR + index);
        sizes.extend(shape.volumes.iter().map(|&blocks| {
            critical_copies(blocks) * critical + CREATOR + index + u64::from(blocks) * slice
        }));
    }
    let mut staged = [sizes.iter().sum(), 0];
    if let (Some(shape), Some(par3)) = (&plan.par3, plan.par3_sizes()) {
        staged[1] = par3_peak_bytes(shape, &par3);
        sizes.extend(par3);
    }
    (sizes, staged)
}

// The articles a plan's PAR2 files take, `sizes` their estimates: the index,
// then each volume, cut as the plan cuts them. A volume's recovery packets
// are taken as evenly spread over it, its small packets between them.
fn par2_articles(plan: &JobPlan, shape: &Par2Shape, sizes: &[u64]) -> u64 {
    let article = plan.settings.article_bytes;
    let slice = PACKET_HEADER + RECOVERY_BODY + shape.slice_bytes;
    let blocks = std::iter::once(0).chain(shape.volumes.iter().copied());
    sizes
        .iter()
        .zip(blocks)
        .map(|(&size, blocks)| {
            let parts = match plan.settings.par2_cut {
                CutStyle::Fixed => FileParts::new(size, article),
                CutStyle::Par2PacketAligned => {
                    let blocks = u64::from(blocks);
                    let small = size.saturating_sub(blocks * slice);
                    let starts: Vec<u64> = (0..blocks)
                        .map(|block| block * slice + small * block / blocks)
                        .collect();
                    FileParts::par2_aligned(size, article, &starts)
                }
            };
            parts.map_or(0, |parts| u64::from(parts.count()))
        })
        .sum()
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
        let (recovery, staged) = recovery_sizes(plan, &posted);
        let par2_files = plan
            .par2
            .as_ref()
            .map_or(0, |shape| 1 + shape.volumes.len());
        let (par2, par3) = recovery.split_at(par2_files);
        let par2_articles = plan
            .par2
            .as_ref()
            .map_or(0, |shape| par2_articles(plan, shape, par2));
        Self {
            files: plan.files.len(),
            payload_bytes: posted.iter().map(|&(_, size)| size).sum(),
            payload_articles: posted.iter().map(|&(_, size)| parts(size)).sum(),
            recovery_bytes: recovery.iter().sum(),
            recovery_articles: par2_articles + par3.iter().map(|&size| parts(size)).sum::<u64>(),
            archive_bytes: plan
                .archive
                .as_ref()
                .map_or(0, |archive| archive.estimate_bytes),
            recovery_staging_bytes: staged.iter().sum(),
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

// What staging must still take for a run of `plan` that carries on from
// `checkpoint` over the job's own folder `dir`. A part the checkpoint lists
// whole and that is there at its size is read again, not written; what is
// there of any other is carried on or deleted before it is written again,
// so its bytes are the run's to use either way.
pub fn staging_left(plan: &JobPlan, checkpoint: Option<&PostCheckpoint>, dir: &Path) -> u64 {
    let listed = checkpoint.map_or(&[][..], |checkpoint| &checkpoint.staging);
    let left = |names: &[String], most: u64| {
        let (mut whole, mut held) = (true, 0u64);
        for name in names {
            let found = Disk::local()
                .stat_entry_blocking(&Location::local(dir.join(name)))
                .ok()
                .filter(Stat::is_plain_file);
            whole &= found.as_ref().is_some_and(|found| {
                listed
                    .iter()
                    .any(|file| &file.name == name && file.size == found.len)
            });
            held = held.saturating_add(found.as_ref().map_or(0, on_disk));
        }
        if whole { 0 } else { most.saturating_sub(held) }
    };
    let (_, [par2, par3]) = recovery_sizes(plan, &posted(plan));
    let archive = plan.archive.as_ref().map_or(0, |archive| {
        left(std::slice::from_ref(&archive.name), archive.estimate_bytes)
    });
    let par2 = plan
        .par2
        .as_ref()
        .map_or(0, |shape| left(&par2_names(&plan.name, shape), par2));
    let par3 = plan
        .par3
        .as_ref()
        .map_or(0, |shape| left(&par3_names(&plan.name, shape), par3));
    archive + par2 + par3
}

// The bytes of a file its disk holds: an archive is set to its whole length
// before its members are written, and the part not yet written takes no
// room where the filesystem keeps it as a hole.
// The bytes the files under staging folder `dir` take on disk, its own
// folders' included; a folder that is not there holds none. Links are not
// followed.
pub(crate) fn held_on_disk(dir: &Path) -> u64 {
    let disk = Disk::local();
    let Ok(entries) = disk.list_blocking(&Location::local(dir)) else {
        return 0;
    };
    entries
        .flatten()
        .filter_map(|entry| {
            let found = entry.stat_blocking().ok()?;
            if found.is_folder() {
                Some(held_on_disk(&dir.join(entry.name())))
            } else {
                found.is_plain_file().then(|| on_disk(&found))
            }
        })
        .sum()
}

fn on_disk(found: &Stat) -> u64 {
    found
        .allocated
        .map_or(found.len, |allocated| found.len.min(allocated))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use weaver_posting::recovery::{Par2Request, create_par2};

    use weaver_posting::{
        IdentityPlan, JobSeed, JobSettings, MIN_ARTICLE_BYTES, Obfuscation, PostCancel, Recovery,
        RecoveryFile, SourceFiles,
    };

    use super::*;
    use crate::sources::{JobFolder, StagingFolder};

    // The job of all that is in `root`.
    fn plan_job(root: &Path, settings: JobSettings) -> JobPlan {
        weaver_posting::plan_job("set", &JobFolder::new(root), &["".into()], settings).unwrap()
    }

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
        let mut plan = plan_job(root, settings);
        let shape = plan.par2.as_mut().unwrap();
        shape.recovery_blocks = volumes.iter().sum();
        shape.volumes = volumes.to_vec();
        plan
    }

    // A PAR3-only plan's recovery figure is the sizes of the PAR3 set the
    // plan holds, so the files it states carry the recovery count creation
    // is given: the recovery percentage of its article-sized blocks.
    #[test]
    fn a_par3_plan_states_the_recovery_count_it_creates() {
        let root = tempfile::tempdir().unwrap();
        let sizes = [900_000_u64, 3 * MIN_ARTICLE_BYTES + 17, 70_000];
        let mut plan = plan(root.path(), &sizes, &[1]);
        plan.settings.recovery = Recovery::Par3;
        let plan = plan_job(root.path(), plan.settings);
        assert_eq!(plan.par2, None);
        let shape = plan.par3.clone().unwrap();
        let wanted = (shape.input_blocks * u64::from(plan.settings.recovery_percent))
            .div_ceil(100)
            .max(1);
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
            let source: Arc<dyn SourceFiles> = Arc::new(JobFolder::new(root.path()));
            let written = create_par2(
                &plan.files,
                &Par2Request {
                    source: &source,
                    staging: &StagingFolder::new(staging.path()),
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

    // The PAR2 articles a plan states are the ones a run cuts: a recovery
    // block takes its slice's articles in the aligned cut, and each file is
    // cut by size alone in the fixed one.
    #[test]
    fn the_par2_article_count_follows_the_plans_cut() {
        let root = tempfile::tempdir().unwrap();
        let mut plan = plan(root.path(), &[200_000, 70_000], &[1, 2, 4]);
        assert_eq!(plan.settings.par2_cut, CutStyle::Par2PacketAligned);
        assert_eq!(PlanSize::of(&plan).recovery_articles, 1 + 1 + 2 + 4);
        plan.settings.par2_cut = CutStyle::Fixed;
        assert_eq!(PlanSize::of(&plan).recovery_articles, 1 + 2 + 3 + 5);
    }

    // What staging holds of a set is not asked for again: a set listed and
    // there whole needs nothing, one cut short needs what is not there, and
    // one whose files are gone needs all of it.
    #[test]
    fn staging_left_counts_what_the_job_holds() {
        let root = tempfile::tempdir().unwrap();
        let plan = plan(root.path(), &[200_000, 70_000], &[1, 2, 4]);
        let whole = PlanSize::of(&plan).staging_bytes();
        let staging = tempfile::tempdir().unwrap();
        let dir = staging.path();
        assert_eq!(staging_left(&plan, None, dir), whole);

        let names = par2_names(&plan.name, plan.par2.as_ref().unwrap());
        let mut checkpoint = PostCheckpoint::default();
        for name in &names {
            std::fs::write(dir.join(name), vec![1; 4096]).unwrap();
            checkpoint.staging.push(RecoveryFile {
                name: name.clone(),
                size: 4096,
                blake3: [0; 32],
                par2_blake3_pin: None,
            });
        }
        assert_eq!(staging_left(&plan, Some(&checkpoint), dir), 0);
        // Not listed, the set is written again, over its own room.
        let held: u64 = names
            .iter()
            .map(|name| {
                let at = Location::local(dir.join(name));
                on_disk(&Disk::local().stat_blocking(&at).unwrap())
            })
            .sum();
        assert_eq!(staging_left(&plan, None, dir), whole.saturating_sub(held));
        for name in &names {
            std::fs::remove_file(dir.join(name)).unwrap();
        }
        assert_eq!(staging_left(&plan, Some(&checkpoint), dir), whole);
    }
}
