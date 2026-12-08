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
// run made in staging are deleted by the list it kept, except that a plan
// which keeps staging leaves them after a cancel. A run given a sink hands
// it the job's resume state as it goes; a run given that state's progress
// takes up where it stood. Everything runs on the caller's thread and the
// driver's own threads; nothing here is async.

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use par2_rs::ProgressCallback;
use thiserror::Error;

use crate::buffer::PostingBuffer;
use crate::cancel::PostCancel;
use crate::clock::Clock;
use crate::driver::{
    DEFAULT_CHECK_DELAY, DEFAULT_CHECKPOINT_INTERVAL, DEFAULT_CHECKPOINT_WINDOW,
    DEFAULT_LINE_LENGTH, PostCheckpoint, PostFile, PostJob, PostJobError, PostLimits, PostProgress,
    PostResume, PostedJob, post_files_resumable,
};
use crate::geometry::{DEFAULT_ARTICLE_BYTES, MAX_ARTICLE_BYTES, MIN_ARTICLE_BYTES};
use crate::identity::IdentityPlan;
use crate::lanes::PostingLanes;
use crate::par2_sizing::{Par2Shape, Par2SizingError, par2_shape};
use crate::recovery::{Par2Request, RecoveryError, StagedFile, create_par2, hash_file};
use crate::resume::{RecoveryFile, ResumeProgress, ResumeState};
use crate::staging::Staging;
use crate::walk::{FileTime, WalkError, WalkedFile, walk_inputs};
use weaver_nntp::post_article::{MAX_HEADER_LINE_OCTETS, MAX_LINE_LENGTH, MIN_LINE_LENGTH};

// What protects the payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recovery {
    None,
    Par2,
}

// Everything about a job but its inputs.
#[derive(Debug, Clone, PartialEq, Eq)]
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
    // A cancelled run leaves the recovery files it staged, and a resumed
    // run posts them as they are. Otherwise a cancel deletes them, and a
    // resumed run writes them again.
    pub keep_staging: bool,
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
            keep_staging: false,
        }
    }
}

// Why a job's settings cannot post.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SettingsError {
    #[error("article size {0} is outside {MIN_ARTICLE_BYTES}..={MAX_ARTICLE_BYTES} bytes")]
    ArticleBytes(u64),
    #[error("line length {0} is outside {MIN_LINE_LENGTH}..={MAX_LINE_LENGTH}")]
    LineLength(usize),
    #[error("the job has no lane")]
    NoLanes,
    #[error("the job names no newsgroup")]
    NoGroups,
    #[error("newsgroup {0:?} is empty or holds a comma, whitespace or a control character")]
    Group(String),
    #[error("the Newsgroups line is over {MAX_HEADER_LINE_OCTETS} octets")]
    GroupsTooLong,
    #[error(
        "the From value is empty, over {MAX_HEADER_LINE_OCTETS} octets, or holds a CR, LF or NUL"
    )]
    From,
    #[error(
        "the Message-ID domain is empty or holds whitespace, a bracket, an @ or a control character"
    )]
    Domain,
}

impl SettingsError {
    // What was refused, for a caller that names it without the value.
    pub fn what(&self) -> &'static str {
        match self {
            Self::ArticleBytes(_) => "an article size",
            Self::LineLength(_) => "a line length",
            Self::NoLanes => "a lane count",
            Self::NoGroups | Self::Group(_) | Self::GroupsTooLong => "a newsgroup",
            Self::From => "a From value",
            Self::Domain => "a Message-ID domain",
        }
    }
}

// Whether `settings` can post: every article of a job planned with them
// passes the article checks for its size, line length, lanes and headers.
pub fn validate_settings(settings: &JobSettings) -> Result<(), SettingsError> {
    if !(MIN_ARTICLE_BYTES..=MAX_ARTICLE_BYTES).contains(&settings.article_bytes) {
        return Err(SettingsError::ArticleBytes(settings.article_bytes));
    }
    if !(MIN_LINE_LENGTH..=MAX_LINE_LENGTH).contains(&settings.line_length) {
        return Err(SettingsError::LineLength(settings.line_length));
    }
    if settings.lane_count == 0 {
        return Err(SettingsError::NoLanes);
    }
    if settings.groups.is_empty() {
        return Err(SettingsError::NoGroups);
    }
    for group in &settings.groups {
        if group.is_empty()
            || group
                .chars()
                .any(|c| c == ',' || c.is_whitespace() || c.is_control())
        {
            return Err(SettingsError::Group(group.clone()));
        }
    }
    // "Newsgroups: " then the groups joined by commas.
    let groups_line = "Newsgroups: ".len()
        + settings.groups.iter().map(String::len).sum::<usize>()
        + settings.groups.len()
        - 1;
    if groups_line > MAX_HEADER_LINE_OCTETS {
        return Err(SettingsError::GroupsTooLong);
    }
    let from = &settings.identity.from;
    if from.is_empty()
        || "From: ".len() + from.len() > MAX_HEADER_LINE_OCTETS
        || from.bytes().any(|byte| matches!(byte, b'\r' | b'\n' | 0))
    {
        return Err(SettingsError::From);
    }
    if let Some(domain) = &settings.identity.domain
        && (domain.is_empty()
            || domain.chars().any(|c| {
                c.is_whitespace() || c.is_control() || matches!(c, '<' | '>' | '@' | '[' | ']')
            }))
    {
        return Err(SettingsError::Domain);
    }
    Ok(())
}

// Whether `name` can name a job: its PAR2 set, staging folder and NZB.
pub fn check_job_name(name: &str) -> bool {
    !(name.is_empty()
        || name == "."
        || name == ".."
        || name.contains(['/', '\\'])
        || name.chars().any(char::is_control))
}

// A job fixed before anything is read: its files, their sizes and modified
// times, and its PAR2 shape.
#[derive(Debug, Clone, PartialEq, Eq)]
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
    Settings(#[from] SettingsError),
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
    // A recovery file written again for a resumed run is not the one its
    // state records; nothing of it is posted.
    #[error("the recovery file {name} written again differs from the one recorded")]
    RecoveryChanged { name: String },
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
    if !check_job_name(name) {
        return Err(JobError::Name(name.to_owned()));
    }
    validate_settings(&settings)?;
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

// Called with the job's resume state as it moves on, at a bounded rate.
pub type ResumeSink = Arc<dyn Fn(&ResumeState) + Send + Sync>;

// Where a run puts its files, how much memory PAR2 creation may take, and
// where it resumes from and saves to.
pub struct RunOptions {
    pub staging: PathBuf,
    // The budget `par2-rs` sizes its forward-processing buffers to.
    pub par2_memory_limit: usize,
    pub par2_progress: Option<ProgressCallback>,
    // The progress of the last resume state a sink was given, for a run of
    // that state's plan.
    pub resume_from: Option<ResumeProgress>,
    pub resume_sink: Option<ResumeSink>,
    // See `PostResume`.
    pub checkpoint_window: u32,
    pub checkpoint_interval: Duration,
}

impl RunOptions {
    pub fn new(staging: PathBuf, par2_memory_limit: usize) -> Self {
        Self {
            staging,
            par2_memory_limit,
            par2_progress: None,
            resume_from: None,
            resume_sink: None,
            checkpoint_window: DEFAULT_CHECKPOINT_WINDOW,
            checkpoint_interval: DEFAULT_CHECKPOINT_INTERVAL,
        }
    }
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
    match run_staged(plan, options, context, &mut staging) {
        Ok(posted) => {
            staging.delete_made().map_err(JobError::Staging)?;
            Ok(posted)
        }
        Err(JobError::Cancelled) if plan.settings.keep_staging => {
            staging.keep();
            Err(JobError::Cancelled)
        }
        // Dropping the staging deletes what the run made.
        Err(error) => Err(error),
    }
}

fn run_staged<L: PostingLanes, C: Clock>(
    plan: &JobPlan,
    options: &RunOptions,
    context: &JobContext<'_, L, C>,
    staging: &mut Staging,
) -> Result<PostedJob, JobError> {
    let prior = options.resume_from.as_ref();
    // The state the sink is given: the plan before anything is made, the
    // recovery files once they are, then each checkpoint the driver saves.
    let state = options.resume_sink.as_ref().map(|sink| {
        let state = ResumeState {
            plan: plan.clone(),
            progress: prior.cloned().unwrap_or_default(),
        };
        sink(&state);
        (Mutex::new(state), sink)
    });
    let recovery = match &plan.par2 {
        None => Vec::new(),
        Some(shape) => staged_recovery(
            plan,
            shape,
            options,
            prior.and_then(|prior| prior.recovery.as_deref()),
            staging,
            context.cancel,
        )?,
    };
    if let (Some((state, sink)), Some(_)) = (&state, &plan.par2) {
        let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
        let listed: Vec<RecoveryFile> = recovery
            .iter()
            .map(|file| RecoveryFile {
                name: file.name.clone(),
                size: file.size,
                blake3: file.blake3,
            })
            .collect();
        if state.progress.recovery.as_ref() != Some(&listed) {
            state.progress.recovery = Some(listed);
            sink(&state);
        }
    }
    let save = |checkpoint: PostCheckpoint| {
        if let Some((state, sink)) = &state {
            let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
            state.progress.posting = Some(checkpoint);
            sink(&state);
        }
    };

    let job = post_job(plan, &recovery);
    let posted = post_files_resumable(
        &job,
        context.lanes,
        context.clock,
        context.buffer,
        context.progress,
        context.cancel,
        PostResume {
            prior: prior.and_then(|prior| prior.posting.as_ref()),
            sink: state
                .is_some()
                .then_some(&save as &(dyn Fn(PostCheckpoint) + Sync)),
            window: options.checkpoint_window,
            interval: options.checkpoint_interval,
        },
    );
    let posted = match posted {
        Ok(posted) => posted,
        Err(PostJobError::Cancelled) => return Err(JobError::Cancelled),
        Err(PostJobError::SizeChanged { name, .. }) => return Err(JobError::InputChanged { name }),
        Err(error) => return Err(JobError::Post(error)),
    };
    confirm_inputs(plan)?;
    Ok(posted)
}

// The PAR2 set in staging: the files a resumed run's state lists when the
// plan keeps staging and each is there at its size and hash, else written
// again. Files the state lists are the job's own, so a set written again
// first deletes them, and must come out as the state lists it: some of it
// may be posted already.
fn staged_recovery(
    plan: &JobPlan,
    shape: &Par2Shape,
    options: &RunOptions,
    listed: Option<&[RecoveryFile]>,
    staging: &mut Staging,
    cancel: &PostCancel,
) -> Result<Vec<StagedFile>, JobError> {
    if let Some(listed) = listed {
        for file in listed {
            staging.made(staging.dir().join(&file.name));
        }
        if plan.settings.keep_staging
            && let Some(kept) = kept_recovery(staging.dir(), listed)
        {
            return Ok(kept);
        }
        staging.delete_made().map_err(JobError::Staging)?;
    }
    let dir = staging.dir().to_path_buf();
    let request = Par2Request {
        staging: &dir,
        stem: &plan.name,
        shape,
        memory_limit: options.par2_memory_limit,
        progress: options.par2_progress.clone(),
    };
    let made = create_par2(&plan.files, &request, cancel, &mut |path| {
        staging.made(path.to_path_buf());
    });
    let made = match made {
        Ok(made) => made,
        // A set cut short is never listed in a resume state, so it is
        // deleted now rather than kept: a resumed run writes it again.
        Err(RecoveryError::Cancelled) => {
            staging.delete_made().map_err(JobError::Staging)?;
            return Err(JobError::Cancelled);
        }
        Err(error) => return Err(JobError::Recovery(error)),
    };
    if let Some(listed) = listed {
        let differs =
            (0..listed.len().max(made.len())).find_map(|at| match (listed.get(at), made.get(at)) {
                (Some(was), Some(now))
                    if was.name == now.name && was.size == now.size && was.blake3 == now.blake3 =>
                {
                    None
                }
                (Some(was), _) => Some(was.name.clone()),
                (None, Some(now)) => Some(now.name.clone()),
                (None, None) => None,
            });
        if let Some(name) = differs {
            return Err(JobError::RecoveryChanged { name });
        }
    }
    Ok(made)
}

// The listed files, when each is in `dir` at its size and hash.
fn kept_recovery(dir: &Path, listed: &[RecoveryFile]) -> Option<Vec<StagedFile>> {
    listed
        .iter()
        .map(|file| {
            let path = dir.join(&file.name);
            let found = std::fs::symlink_metadata(&path).ok()?;
            if !found.is_file() || found.len() != file.size {
                return None;
            }
            (hash_file(&path).ok()? == file.blake3).then(|| StagedFile {
                path,
                name: file.name.clone(),
                size: file.size,
                blake3: file.blake3,
            })
        })
        .collect()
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
        title: Some(plan.name.clone()),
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
