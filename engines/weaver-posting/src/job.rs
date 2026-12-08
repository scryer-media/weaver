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

use crate::archive::{
    ArchiveError, ArchiveInputs, MAX_LZMA2_LEVEL, MAX_ZSTD_LEVEL, MIN_ZSTD_LEVEL, Packaging,
    SevenZCodec, SevenZSettings, archive_estimate, archive_name, write_archive,
};
use crate::buffer::PostingBuffer;
use crate::cancel::PostCancel;
use crate::clock::Clock;
use crate::driver::{
    CheckpointSink, DEFAULT_CHECK_DELAY, DEFAULT_CHECKPOINT_INTERVAL, DEFAULT_CHECKPOINT_WINDOW,
    DEFAULT_LINE_LENGTH, PostCheckpoint, PostFile, PostJob, PostJobError, PostLimits, PostProgress,
    PostResume, PostedJob, post_files_resumable,
};
use crate::geometry::{DEFAULT_ARTICLE_BYTES, MAX_ARTICLE_BYTES, MIN_ARTICLE_BYTES};
use crate::identity::IdentityPlan;
use crate::lanes::PostingLanes;
use crate::par2_sizing::{Par2Shape, Par2SizingError, par2_shape};
use crate::recovery::{
    Par2Request, Par3Request, RecoveryError, StagedFile, create_par2, create_par3, hash_file,
    par3_memory_bytes,
};
use crate::resume::{RecoveryFile, ResumeProgress, ResumeState};
use crate::staging::Staging;
use crate::walk::{FileTime, WalkError, WalkedFile, walk_inputs};
use weaver_nntp::post_article::{MAX_HEADER_LINE_OCTETS, MAX_LINE_LENGTH, MIN_LINE_LENGTH};

// What protects the payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recovery {
    None,
    Par2,
    Par3,
    Par2AndPar3,
}

impl Recovery {
    pub fn par2(self) -> bool {
        matches!(self, Self::Par2 | Self::Par2AndPar3)
    }

    pub fn par3(self) -> bool {
        matches!(self, Self::Par3 | Self::Par2AndPar3)
    }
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
    // A cancelled run leaves the archive and recovery files it staged, and
    // a resumed run posts them as they are. Otherwise a cancel deletes them,
    // and a resumed run writes them again.
    pub keep_staging: bool,
    pub packaging: Packaging,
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
            packaging: Packaging::Direct,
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
        "the From value is empty, over {MAX_HEADER_LINE_OCTETS} octets, or holds a control character"
    )]
    From,
    #[error(
        "the Message-ID domain is empty, over {MAX_DOMAIN_BYTES} bytes, or holds whitespace, a bracket, an @ or a control character"
    )]
    Domain,
    #[error(
        "compression level {0} is outside 0..={MAX_LZMA2_LEVEL} for LZMA2 or {MIN_ZSTD_LEVEL}..={MAX_ZSTD_LEVEL} for Zstandard"
    )]
    Level(u8),
    #[error("the check delay {0:?} is over {MAX_CHECK_DELAY:?}")]
    CheckDelay(Duration),
    #[error("the recheck delay {0:?} is over {MAX_CHECK_DELAY:?}")]
    RecheckDelay(Duration),
    #[error("the busy retry {0:?} is over {MAX_BUSY_RETRY:?}")]
    BusyRetry(Duration),
    #[error("{0} resends is over {MAX_TRIES}")]
    Resends(u32),
    #[error("{0} check tries is over {MAX_TRIES}")]
    CheckTries(u32),
}

// The longest wait before an article is checked, or checked again.
pub const MAX_CHECK_DELAY: Duration = Duration::from_secs(60 * 60);

// The longest wait for a lane before asking again.
pub const MAX_BUSY_RETRY: Duration = Duration::from_secs(10 * 60);

// The most resends, and the most checks, one article is given.
pub const MAX_TRIES: u32 = 100;

// The longest Message-ID domain.
pub const MAX_DOMAIN_BYTES: usize = 255;

// The longest job name.
pub const MAX_JOB_NAME_BYTES: usize = 200;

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
            Self::Level(_) => "a compression level",
            Self::CheckDelay(_) => "a check delay",
            Self::RecheckDelay(_) => "a recheck delay",
            Self::BusyRetry(_) => "a busy retry",
            Self::Resends(_) => "a resend count",
            Self::CheckTries(_) => "a check try count",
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
        || from.chars().any(char::is_control)
    {
        return Err(SettingsError::From);
    }
    if let Some(domain) = &settings.identity.domain
        && (domain.is_empty()
            || domain.len() > MAX_DOMAIN_BYTES
            || domain.chars().any(|c| {
                c.is_whitespace() || c.is_control() || matches!(c, '<' | '>' | '@' | '[' | ']')
            }))
    {
        return Err(SettingsError::Domain);
    }
    if let Packaging::SevenZ(SevenZSettings { codec, .. }) = settings.packaging {
        match codec {
            SevenZCodec::Store => {}
            SevenZCodec::Lzma2 { level } if level <= MAX_LZMA2_LEVEL => {}
            SevenZCodec::Zstd { level } if (MIN_ZSTD_LEVEL..=MAX_ZSTD_LEVEL).contains(&level) => {}
            SevenZCodec::Lzma2 { level } | SevenZCodec::Zstd { level } => {
                return Err(SettingsError::Level(level));
            }
        }
    }
    if settings.check_delay > MAX_CHECK_DELAY {
        return Err(SettingsError::CheckDelay(settings.check_delay));
    }
    let limits = &settings.limits;
    if limits.recheck_delay > MAX_CHECK_DELAY {
        return Err(SettingsError::RecheckDelay(limits.recheck_delay));
    }
    if limits.busy_retry > MAX_BUSY_RETRY {
        return Err(SettingsError::BusyRetry(limits.busy_retry));
    }
    if limits.resends > MAX_TRIES {
        return Err(SettingsError::Resends(limits.resends));
    }
    if limits.check_tries > MAX_TRIES {
        return Err(SettingsError::CheckTries(limits.check_tries));
    }
    Ok(())
}

// Whether `name` can name a job: its PAR2 set, staging folder and NZB, on
// any platform the files may land on.
pub fn check_job_name(name: &str) -> bool {
    !(name.is_empty()
        || name.len() > MAX_JOB_NAME_BYTES
        || name == "."
        || name == ".."
        || name.contains(['/', '\\', '<', '>', ':', '"', '|', '?', '*'])
        || name.chars().any(char::is_control)
        || name.ends_with(['.', ' '])
        || windows_device_name(name))
}

// Whether `name`, before its first dot, is a name Windows keeps for a
// device, in any case: CON, PRN, AUX, NUL, COM1 to COM9 or LPT1 to LPT9.
fn windows_device_name(name: &str) -> bool {
    let stem = name.split('.').next().unwrap_or(name);
    let stem = stem.to_ascii_uppercase();
    match stem.as_str() {
        "CON" | "PRN" | "AUX" | "NUL" => true,
        _ => {
            let bytes = stem.as_bytes();
            bytes.len() == 4
                && (stem.starts_with("COM") || stem.starts_with("LPT"))
                && (b'1'..=b'9').contains(&bytes[3])
        }
    }
}

// A job fixed before anything is read: its files, their sizes and modified
// times, and its PAR2 shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobPlan {
    // Names the PAR2 set, `{name}.par2`, and in 7z mode the archive,
    // `{name}.7z`.
    pub name: String,
    pub base: PathBuf,
    pub files: Vec<WalkedFile>,
    // In direct mode not posted, as no article can carry them: recorded in
    // the PAR3 set when there is one, else left out. In 7z mode entries of
    // the archive.
    pub empty_files: Vec<String>,
    pub empty_dirs: Vec<String>,
    // In 7z mode, the archive that is posted in place of the files.
    pub archive: Option<PlannedArchive>,
    // The recovery shape over the files, or in 7z mode over an archive of
    // the estimated size: the PAR2 set's, and the PAR3 set takes the same
    // slice and recovery count. A run sizes the 7z set again over the
    // archive it wrote.
    pub par2: Option<Par2Shape>,
    pub settings: JobSettings,
}

impl JobPlan {
    // Whether the empty files and folders are posted, as archive entries.
    pub fn packs_empty_entries(&self) -> bool {
        self.archive.is_some()
    }

    // Whether the empty files and folders are recorded in the PAR3 set, so
    // a repair makes them: in direct mode with PAR3.
    pub fn par3_records_empty_entries(&self) -> bool {
        self.archive.is_none() && self.settings.recovery.par3()
    }

    // The bytes PAR3 creation will hold, when the job makes a PAR3 set. In
    // 7z mode it is over the archive's estimate, an upper bound.
    pub fn par3_memory_bytes(&self) -> Option<u64> {
        self.par2
            .as_ref()
            .filter(|_| self.settings.recovery.par3())
            .map(par3_memory_bytes)
    }

    // The bytes the archive's LZMA2 coder holds, when the job writes one
    // with LZMA2.
    pub fn lzma2_memory_bytes(&self) -> Option<u64> {
        match &self.settings.packaging {
            Packaging::SevenZ(sevenz) => crate::archive::lzma2_memory_bytes(sevenz.codec),
            Packaging::Direct => None,
        }
    }
}

// The archive a 7z-mode job posts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedArchive {
    pub name: String,
    // The most bytes it can take; see `archive_estimate`.
    pub estimate_bytes: u64,
}

// The archive `settings` make of these inputs, if they make one.
pub(crate) fn planned_archive(
    name: &str,
    inputs: ArchiveInputs<'_>,
    settings: &JobSettings,
) -> Option<PlannedArchive> {
    match &settings.packaging {
        Packaging::Direct => None,
        Packaging::SevenZ(sevenz) => Some(PlannedArchive {
            name: archive_name(name),
            estimate_bytes: archive_estimate(inputs, sevenz),
        }),
    }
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
    #[error("archive: {0}")]
    Archive(ArchiveError),
    // An archive written again for a resumed run is not the one its state
    // records; nothing of it is posted.
    #[error("the archive {name} written again differs from the one recorded")]
    ArchiveChanged { name: String },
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
    let archive = planned_archive(
        name,
        ArchiveInputs {
            files: &walked.files,
            empty_files: &walked.empty_files,
            empty_dirs: &walked.empty_dirs,
        },
        &settings,
    );
    let par2 = match settings.recovery {
        Recovery::None => None,
        Recovery::Par2 | Recovery::Par3 | Recovery::Par2AndPar3 => {
            let sizes: Vec<u64> = match &archive {
                Some(archive) => vec![archive.estimate_bytes],
                None => walked.files.iter().map(|file| file.size).collect(),
            };
            Some(par2_shape(&sizes, settings.article_bytes)?)
        }
    };
    Ok(JobPlan {
        name: name.to_owned(),
        base: base.to_path_buf(),
        files: walked.files,
        empty_files: walked.empty_files,
        empty_dirs: walked.empty_dirs,
        archive,
        par2,
        settings,
    })
}

// Called with the job's resume state as it moves on, at a bounded rate.
// Returns why a state could not be saved; see `PostResume::sink` for what a
// failed save means to the run.
pub type ResumeSink = Arc<dyn Fn(&ResumeState) -> Result<(), String> + Send + Sync>;

// Called with an input's index once the archive has read all of it.
pub type ArchiveProgress = Arc<dyn Fn(usize) + Send + Sync>;

// Where a run puts its files, how much memory PAR2 creation may take, and
// where it resumes from and saves to.
pub struct RunOptions {
    pub staging: PathBuf,
    // The budget `par2-rs` sizes its forward-processing buffers to, and
    // the most `par3-rs` may hold for its recovery blocks.
    pub par2_memory_limit: usize,
    pub par2_progress: Option<ProgressCallback>,
    // Told each input's index once the archive has read all of it.
    pub archive_progress: Option<ArchiveProgress>,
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
            archive_progress: None,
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
    // A save before the driver's may fail without harm: nothing is offered
    // before the driver's first save, which carries all of it.
    let state = options.resume_sink.as_ref().map(|sink| {
        let state = ResumeState {
            plan: plan.clone(),
            progress: prior.cloned().unwrap_or_default(),
        };
        let _ = sink(&state);
        (Mutex::new(state), sink)
    });
    // In 7z mode the archive is the payload, and the recovery set is sized
    // over the archive as written.
    let archive = match &plan.settings.packaging {
        Packaging::Direct => None,
        Packaging::SevenZ(sevenz) => Some(staged_archive(
            plan,
            sevenz,
            options,
            prior.and_then(|prior| prior.archive.as_ref()),
            staging,
            context.cancel,
        )?),
    };
    if let (Some((state, sink)), Some(archive)) = (&state, &archive) {
        let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
        let listed = listed_file(archive);
        if state.progress.archive.as_ref() != Some(&listed) {
            state.progress.archive = Some(listed);
            let _ = sink(&state);
        }
    }
    let archive_input = archive.as_ref().map(|archive| WalkedFile {
        path: archive.path.clone(),
        name: archive.name.clone(),
        size: archive.size,
        modified: FileTime { secs: 0, nanos: 0 },
    });
    let payload = archive_input
        .as_ref()
        .map_or(plan.files.as_slice(), std::slice::from_ref);
    let shape = match (&plan.par2, &archive) {
        (Some(_), Some(archive)) => Some(par2_shape(&[archive.size], plan.settings.article_bytes)?),
        (shape, _) => shape.clone(),
    };
    let recovery = match &shape {
        None => Vec::new(),
        Some(shape) => staged_recovery(
            plan,
            payload,
            shape,
            options,
            prior.and_then(|prior| prior.recovery.as_deref()),
            staging,
            context.cancel,
        )?,
    };
    if let (Some((state, sink)), Some(_)) = (&state, &shape) {
        let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
        let listed: Vec<RecoveryFile> = recovery.iter().map(listed_file).collect();
        if state.progress.recovery.as_ref() != Some(&listed) {
            state.progress.recovery = Some(listed);
            let _ = sink(&state);
        }
    }
    let save = |checkpoint: PostCheckpoint| {
        let Some((state, sink)) = &state else {
            return Ok(());
        };
        let mut state = state.lock().unwrap_or_else(PoisonError::into_inner);
        state.progress.posting = Some(checkpoint);
        sink(&state)
    };

    let job = post_job(plan, payload, &recovery);
    let posted = post_files_resumable(
        &job,
        context.lanes,
        context.clock,
        context.buffer,
        context.progress,
        context.cancel,
        PostResume {
            prior: prior.and_then(|prior| prior.posting.as_ref()),
            sink: state.is_some().then_some(&save as &CheckpointSink<'_>),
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

// The recovery sets in staging, PAR2 then PAR3 as the job asks: the files
// a resumed run's state lists when the
// plan keeps staging and each is there at its size and hash, else written
// again. Files the state lists are the job's own, so a set written again
// first deletes them, and must come out as the state lists it: some of it
// may be posted already.
fn staged_recovery(
    plan: &JobPlan,
    payload: &[WalkedFile],
    shape: &Par2Shape,
    options: &RunOptions,
    listed: Option<&[RecoveryFile]>,
    staging: &mut Staging,
    cancel: &PostCancel,
) -> Result<Vec<StagedFile>, JobError> {
    // Only the recovery files are deleted here: an archive staged before
    // them stays.
    if let Some(listed) = listed {
        let paths: Vec<PathBuf> = listed
            .iter()
            .map(|file| staging.dir().join(&file.name))
            .collect();
        for path in &paths {
            staging.made(path.clone());
        }
        if plan.settings.keep_staging
            && let Some(kept) = kept_recovery(staging.dir(), listed)
        {
            return Ok(kept);
        }
        staging.delete_some(&paths).map_err(JobError::Staging)?;
    }
    let dir = staging.dir().to_path_buf();
    let recovery = plan.settings.recovery;
    let mut made = Vec::new();
    let mut written = Vec::new();
    if recovery.par2() {
        let request = Par2Request {
            staging: &dir,
            stem: &plan.name,
            shape,
            memory_limit: options.par2_memory_limit,
            progress: options.par2_progress.clone(),
        };
        let par2 = create_par2(payload, &request, cancel, &mut |path| {
            staging.made(path.to_path_buf());
            written.push(path.to_path_buf());
        });
        made = recovery_made(par2, staging, &written)?;
    }
    if recovery.par3() {
        // In direct mode the PAR3 set records the empty files and folders;
        // in 7z mode they are in the archive it covers.
        let (empty_files, empty_dirs) = if plan.archive.is_some() {
            (&[][..], &[][..])
        } else {
            (plan.empty_files.as_slice(), plan.empty_dirs.as_slice())
        };
        let request = Par3Request {
            staging: &dir,
            stem: &plan.name,
            shape,
            memory_limit: u64::try_from(options.par2_memory_limit).unwrap_or(u64::MAX),
        };
        let par3 = create_par3(
            payload,
            empty_files,
            empty_dirs,
            &request,
            cancel,
            &mut |path| {
                staging.made(path.to_path_buf());
                written.push(path.to_path_buf());
            },
        );
        made.extend(recovery_made(par3, staging, &written)?);
    }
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

// One recovery set's outcome. A set cut short is never listed in a resume
// state, so what the run wrote of the recovery is deleted now rather than
// kept: a resumed run writes it again.
fn recovery_made(
    made: Result<Vec<StagedFile>, RecoveryError>,
    staging: &mut Staging,
    written: &[PathBuf],
) -> Result<Vec<StagedFile>, JobError> {
    match made {
        Ok(made) => Ok(made),
        Err(RecoveryError::Cancelled) => {
            staging.delete_some(written).map_err(JobError::Staging)?;
            Err(JobError::Cancelled)
        }
        Err(error) => Err(JobError::Recovery(error)),
    }
}

// The archive in staging: the one a resumed run's state lists when the plan
// keeps staging and it is there at its size and hash, else written again.
// It is in the staging list before its first byte is written. One written
// again must come out as the state lists it: some of it may be posted
// already.
fn staged_archive(
    plan: &JobPlan,
    sevenz: &SevenZSettings,
    options: &RunOptions,
    listed: Option<&RecoveryFile>,
    staging: &mut Staging,
    cancel: &PostCancel,
) -> Result<StagedFile, JobError> {
    let name = archive_name(&plan.name);
    let path = staging.dir().join(&name);
    if let Some(listed) = listed
        && listed.name != name
    {
        return Err(JobError::ArchiveChanged { name });
    }
    staging.made(path.clone());
    if let Some(listed) = listed
        && plan.settings.keep_staging
        && let Some(kept) = kept_recovery(staging.dir(), std::slice::from_ref(listed))
    {
        return Ok(kept.into_iter().next().expect("one file listed"));
    }
    let progress = options.archive_progress.clone();
    let written = write_archive(
        &path,
        ArchiveInputs {
            files: &plan.files,
            empty_files: &plan.empty_files,
            empty_dirs: &plan.empty_dirs,
        },
        sevenz,
        cancel,
        &|index| {
            if let Some(progress) = &progress {
                progress(index);
            }
        },
    );
    match written {
        Ok(()) => {}
        // An archive cut short is never listed in a resume state, so it is
        // deleted now rather than kept: a resumed run writes it again.
        Err(ArchiveError::Cancelled) => {
            staging
                .delete_some(std::slice::from_ref(&path))
                .map_err(JobError::Staging)?;
            return Err(JobError::Cancelled);
        }
        Err(ArchiveError::InputChanged { name }) => return Err(JobError::InputChanged { name }),
        Err(error) => return Err(JobError::Archive(error)),
    }
    let size = std::fs::metadata(&path).map_err(JobError::Staging)?.len();
    if cancel.is_cancelled() {
        staging
            .delete_some(std::slice::from_ref(&path))
            .map_err(JobError::Staging)?;
        return Err(JobError::Cancelled);
    }
    let blake3 = hash_file(&path).map_err(JobError::Staging)?;
    if let Some(listed) = listed
        && (listed.size != size || listed.blake3 != blake3)
    {
        return Err(JobError::ArchiveChanged { name });
    }
    Ok(StagedFile {
        path,
        name,
        size,
        blake3,
    })
}

// A staged file as a resume state lists it.
fn listed_file(file: &StagedFile) -> RecoveryFile {
    RecoveryFile {
        name: file.name.clone(),
        size: file.size,
        blake3: file.blake3,
    }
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

// The driver's job: the payload (the files in path order, or the archive),
// then the PAR2 index and its volumes by size, then the PAR3 index and its
// volumes by size.
fn post_job(plan: &JobPlan, payload: &[WalkedFile], recovery: &[StagedFile]) -> PostJob {
    let settings = &plan.settings;
    let files = payload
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

// Every input is still a regular file, not a link, with the size and
// modified time the plan recorded, and every empty file is still empty.
fn confirm_inputs(plan: &JobPlan) -> Result<(), JobError> {
    for file in &plan.files {
        let metadata =
            std::fs::symlink_metadata(&file.path).map_err(|source| JobError::InputUnreadable {
                name: file.name.clone(),
                source,
            })?;
        if !metadata.file_type().is_file() {
            return Err(JobError::InputChanged {
                name: file.name.clone(),
            });
        }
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
    // An empty file is recorded by name alone, so it must still be empty.
    for name in &plan.empty_files {
        let metadata = std::fs::symlink_metadata(plan.base.join(name)).map_err(|source| {
            JobError::InputUnreadable {
                name: name.clone(),
                source,
            }
        })?;
        if !metadata.file_type().is_file() || metadata.len() != 0 {
            return Err(JobError::InputChanged { name: name.clone() });
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
