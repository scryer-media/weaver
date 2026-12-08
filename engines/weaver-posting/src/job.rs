// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A whole posting job in direct mode: plan, PAR2 into staging, post the
// payload and the recovery files as one set, check, and the NZB that names
// them all.
//
// The plan walks the inputs and sizes the PAR2 set; it reads no file. A run
// first confirms every input still has the size and modified time the plan
// recorded, writes the PAR2 set into the staging folder, posts every file
// through `post_files`, and confirms the inputs once more before the NZB is
// handed back. Whatever the end (posted, failed or cancelled), the files the
// run made in staging are deleted by the list it kept. Everything runs on
// the caller's thread and the driver's own threads; nothing here is async.

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;

use par2_rs::ProgressCallback;
use thiserror::Error;

use crate::buffer::PostingBuffer;
use crate::cancel::PostCancel;
use crate::clock::Clock;
use crate::driver::{
    DEFAULT_CHECK_DELAY, DEFAULT_LINE_LENGTH, PostFile, PostJob, PostJobError, PostLimits,
    PostProgress, PostedJob, post_files,
};
use crate::geometry::DEFAULT_ARTICLE_BYTES;
use crate::identity::IdentityPlan;
use crate::lanes::PostingLanes;
use crate::par2_sizing::{Par2Shape, Par2SizingError, par2_shape};
use crate::recovery::{Par2Request, RecoveryError, StagedFile, create_par2};
use crate::staging::Staging;
use crate::walk::{FileTime, WalkError, WalkedFile, walk_inputs};

// What protects the payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recovery {
    None,
    Par2,
}

// Everything about a job but its inputs.
#[derive(Debug, Clone)]
pub struct JobSettings {
    pub article_bytes: u64,
    pub line_length: usize,
    pub identity: IdentityPlan,
    pub groups: Vec<String>,
    pub date_unix: u64,
    pub lane_count: usize,
    pub check: bool,
    pub check_delay: Duration,
    pub limits: PostLimits,
    pub recovery: Recovery,
}

impl JobSettings {
    pub fn new(
        identity: IdentityPlan,
        groups: Vec<String>,
        date_unix: u64,
        lane_count: usize,
    ) -> Self {
        Self {
            article_bytes: DEFAULT_ARTICLE_BYTES,
            line_length: DEFAULT_LINE_LENGTH,
            identity,
            groups,
            date_unix,
            lane_count,
            check: true,
            check_delay: DEFAULT_CHECK_DELAY,
            limits: PostLimits::default(),
            recovery: Recovery::Par2,
        }
    }
}

// A job fixed before anything is read: its files, their sizes and modified
// times, and its PAR2 shape.
#[derive(Debug, Clone)]
pub struct JobPlan {
    // Names the PAR2 set: `{name}.par2`.
    pub name: String,
    pub base: PathBuf,
    pub files: Vec<WalkedFile>,
    // Not posted: PAR2 cannot describe them.
    pub empty_files: Vec<String>,
    pub empty_dirs: Vec<String>,
    pub par2: Option<Par2Shape>,
    pub settings: JobSettings,
}

// The job report: articles delivered, bytes sent, failed tries, reposts, and
// the time the run took on its clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct JobReport {
    pub articles: u64,
    pub bytes: u64,
    pub failures: u64,
    pub reposts: u64,
    pub elapsed: Duration,
}

#[derive(Debug, Error)]
pub enum JobError {
    #[error("the job's name {0:?} cannot name a file")]
    Name(String),
    #[error(transparent)]
    Walk(#[from] WalkError),
    #[error("the job has no file with bytes")]
    NoFiles,
    #[error("PAR2: {0}")]
    Sizing(#[from] Par2SizingError),
    #[error("{name} changed since the job was planned")]
    InputChanged { name: String },
    #[error("{name}: {source}")]
    InputUnreadable {
        name: String,
        source: std::io::Error,
    },
    #[error("staging: {0}")]
    Staging(std::io::Error),
    #[error(transparent)]
    Recovery(RecoveryError),
    #[error(transparent)]
    Post(PostJobError),
    #[error("cancelled")]
    Cancelled,
}

// Walk `inputs` (files and folders inside `base`) and size the job.
pub fn plan_job(
    name: &str,
    base: &Path,
    inputs: &[PathBuf],
    settings: JobSettings,
) -> Result<JobPlan, JobError> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name.contains(['/', '\\'])
        || name.chars().any(char::is_control)
    {
        return Err(JobError::Name(name.to_owned()));
    }
    let walked = walk_inputs(base, inputs)?;
    if walked.files.is_empty() {
        return Err(JobError::NoFiles);
    }
    let par2 = match settings.recovery {
        Recovery::None => None,
        Recovery::Par2 => {
            let sizes: Vec<u64> = walked.files.iter().map(|file| file.size).collect();
            Some(par2_shape(&sizes, settings.article_bytes)?)
        }
    };
    Ok(JobPlan {
        name: name.to_owned(),
        base: base.to_path_buf(),
        files: walked.files,
        empty_files: walked.empty_files,
        empty_dirs: walked.empty_dirs,
        par2,
        settings,
    })
}

// Where a run puts its files, and how much memory PAR2 creation may take.
pub struct RunOptions {
    pub staging: PathBuf,
    // The budget `par2-rs` sizes its forward-processing buffers to.
    pub par2_memory_limit: usize,
    pub par2_progress: Option<ProgressCallback>,
}

// What a run is given to post with.
pub struct JobContext<'a, L, C> {
    pub lanes: &'a L,
    pub clock: &'a C,
    pub buffer: &'a PostingBuffer,
    pub progress: &'a PostProgress,
    pub cancel: &'a PostCancel,
}

pub struct JobRun {
    pub outcome: Result<PostedJob, JobError>,
    pub report: JobReport,
}

// Run `plan` to its end.
pub fn run_job<L: PostingLanes, C: Clock>(
    plan: &JobPlan,
    options: &RunOptions,
    context: &JobContext<'_, L, C>,
) -> JobRun {
    let started = context.clock.now();
    let outcome = run(plan, options, context);
    let progress = context.progress;
    JobRun {
        outcome,
        report: JobReport {
            articles: progress.parts_delivered.load(Ordering::Acquire),
            bytes: progress.bytes_posted.load(Ordering::Acquire),
            failures: progress.failures.load(Ordering::Acquire),
            reposts: progress.reposts.load(Ordering::Acquire),
            elapsed: context.clock.now().saturating_sub(started),
        },
    }
}

fn run<L: PostingLanes, C: Clock>(
    plan: &JobPlan,
    options: &RunOptions,
    context: &JobContext<'_, L, C>,
) -> Result<PostedJob, JobError> {
    confirm_inputs(plan)?;
    let mut staging = Staging::open(&options.staging).map_err(JobError::Staging)?;
    let recovery = match &plan.par2 {
        None => Vec::new(),
        Some(shape) => {
            let request = Par2Request {
                staging: staging.dir(),
                stem: &plan.name,
                shape,
                memory_limit: options.par2_memory_limit,
                progress: options.par2_progress.clone(),
            };
            match create_par2(&plan.files, &request, context.cancel) {
                Ok(made) => {
                    for file in &made {
                        staging.made(file.path.clone());
                    }
                    made
                }
                Err(RecoveryError::Cancelled) => return Err(JobError::Cancelled),
                Err(error) => return Err(JobError::Recovery(error)),
            }
        }
    };

    let job = post_job(plan, &recovery);
    let posted = post_files(
        &job,
        context.lanes,
        context.clock,
        context.buffer,
        context.progress,
        context.cancel,
    );
    let posted = match posted {
        Ok(posted) => posted,
        Err(PostJobError::Cancelled) => return Err(JobError::Cancelled),
        Err(PostJobError::SizeChanged { name, .. }) => return Err(JobError::InputChanged { name }),
        Err(error) => return Err(JobError::Post(error)),
    };
    confirm_inputs(plan)?;
    staging.delete_made().map_err(JobError::Staging)?;
    Ok(posted)
}

// The driver's job: the payload in path order, then the PAR2 index, then
// the volumes by size.
fn post_job(plan: &JobPlan, recovery: &[StagedFile]) -> PostJob {
    let settings = &plan.settings;
    let files = plan
        .files
        .iter()
        .map(|file| PostFile {
            path: file.path.clone(),
            name: file.name.clone(),
            size: file.size,
        })
        .chain(recovery.iter().map(|file| PostFile {
            path: file.path.clone(),
            name: file.name.clone(),
            size: file.size,
        }))
        .collect();
    PostJob {
        files,
        article_bytes: settings.article_bytes,
        line_length: settings.line_length,
        identity: settings.identity.clone(),
        groups: settings.groups.clone(),
        date_unix: settings.date_unix,
        lane_count: settings.lane_count,
        check: settings.check,
        check_delay: settings.check_delay,
        limits: settings.limits,
    }
}

// Every input still has the size and modified time the plan recorded.
fn confirm_inputs(plan: &JobPlan) -> Result<(), JobError> {
    for file in &plan.files {
        let metadata =
            std::fs::metadata(&file.path).map_err(|source| JobError::InputUnreadable {
                name: file.name.clone(),
                source,
            })?;
        let modified = metadata
            .modified()
            .map_err(|source| JobError::InputUnreadable {
                name: file.name.clone(),
                source,
            })?;
        if metadata.len() != file.size || FileTime::of(modified) != file.modified {
            return Err(JobError::InputChanged {
                name: file.name.clone(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
