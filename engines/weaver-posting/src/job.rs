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
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use par2_rs::ProgressCallback;
use thiserror::Error;

pub use crate::archive::PlannedArchive;
use crate::archive::{
    ArchiveError, ArchiveInputs, ArchivePassword, Packaging, aes_options, member_decisions,
    planned_archive,
};
use crate::buffer::PostingBuffer;
use crate::cancel::PostCancel;
use crate::clock::Clock;
use crate::driver::{
    CheckpointSink, DEFAULT_CHECK_DELAY, DEFAULT_CHECKPOINT_INTERVAL, DEFAULT_CHECKPOINT_WINDOW,
    DEFAULT_LINE_LENGTH, Feed, Gate, Halt, PipelineWorker, PostCheckpoint, PostFile, PostJob,
    PostJobError, PostLimits, PostProgress, PostResume, PostedJob, Run, SaveFault, mark_incomplete,
    pipeline_worker,
};
use crate::files::{EntryKind, SourceFiles, StagingFiles};
use crate::geometry::{CutStyle, DEFAULT_ARTICLE_BYTES, MAX_ARTICLE_BYTES, MIN_ARTICLE_BYTES};
use crate::identity::IdentityPlan;
use crate::lanes::PostingLanes;
use crate::names::{Lines, Renames, Rules, name_walked};
use crate::par2_layout::{ScanError, recovery_starts};
use crate::par2_sizing::{
    DEFAULT_RECOVERY_PERCENT, MAX_RECOVERY_PERCENT, MIN_RECOVERY_PERCENT, Par2Shape,
    Par2SizingError, par2_shape,
};
use crate::par3_sizing::{
    Par3Shape, Par3SizingError, par3_file_sizes, par3_input_blocks, par3_metadata_bound, par3_shape,
};
use crate::recovery::{
    Par2Request, Par3Request, RecoveryError, StagedFile, create_par2, create_par3, hash_file,
    par2_names, par3_memory_bytes, par3_names,
};
use crate::resume::RecoveryFile;
use crate::sevenz::{ArchiveWork, sevenz_payload};
use crate::staging::Staging;
use crate::walk::{FileTime, LeftOut, WalkError, WalkedFile, walk_inputs};
use par3_rs::creation::CreationShape;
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
    // How the PAR2 files the job makes are cut into articles.
    pub par2_cut: CutStyle,
    pub line_length: usize,
    pub identity: IdentityPlan,
    pub groups: Vec<String>,
    pub date_unix: u64,
    pub lane_count: usize,
    pub check: bool,
    pub check_delay: Duration,
    pub limits: PostLimits,
    pub recovery: Recovery,
    // The recovery blocks of each set, as a percentage of its input blocks.
    pub recovery_percent: u32,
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
            par2_cut: CutStyle::Par2PacketAligned,
            line_length: DEFAULT_LINE_LENGTH,
            identity,
            groups,
            date_unix,
            lane_count,
            check: true,
            check_delay: DEFAULT_CHECK_DELAY,
            limits: PostLimits::default(),
            recovery: Recovery::Par2,
            recovery_percent: DEFAULT_RECOVERY_PERCENT,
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
    #[error("recovery {0}% is outside {MIN_RECOVERY_PERCENT}..={MAX_RECOVERY_PERCENT}%")]
    RecoveryPercent(u32),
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

// The setting a refusal is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SettingPart {
    #[error("an article size")]
    ArticleBytes,
    #[error("a line length")]
    LineLength,
    #[error("a recovery percentage")]
    RecoveryPercent,
    #[error("a lane count")]
    Lanes,
    #[error("a newsgroup")]
    Newsgroup,
    #[error("a From value")]
    From,
    #[error("a Message-ID domain")]
    Domain,
    #[error("a check delay")]
    CheckDelay,
    #[error("a recheck delay")]
    RecheckDelay,
    #[error("a busy retry")]
    BusyRetry,
    #[error("a resend count")]
    Resends,
    #[error("a check try count")]
    CheckTries,
}

impl SettingsError {
    // What was refused, for a caller that names it without the value.
    pub fn part(&self) -> SettingPart {
        match self {
            Self::ArticleBytes(_) => SettingPart::ArticleBytes,
            Self::LineLength(_) => SettingPart::LineLength,
            Self::RecoveryPercent(_) => SettingPart::RecoveryPercent,
            Self::NoLanes => SettingPart::Lanes,
            Self::NoGroups | Self::Group(_) | Self::GroupsTooLong => SettingPart::Newsgroup,
            Self::From => SettingPart::From,
            Self::Domain => SettingPart::Domain,
            Self::CheckDelay(_) => SettingPart::CheckDelay,
            Self::RecheckDelay(_) => SettingPart::RecheckDelay,
            Self::BusyRetry(_) => SettingPart::BusyRetry,
            Self::Resends(_) => SettingPart::Resends,
            Self::CheckTries(_) => SettingPart::CheckTries,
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
    if !(MIN_RECOVERY_PERCENT..=MAX_RECOVERY_PERCENT).contains(&settings.recovery_percent) {
        return Err(SettingsError::RecoveryPercent(settings.recovery_percent));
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
    // The folder the inputs are in, as the source gave it: saved and shown,
    // never opened. Every path below it is relative to it.
    pub base: PathBuf,
    pub files: Vec<WalkedFile>,
    // In direct mode not posted, as no article can carry them: recorded in
    // the PAR3 set when there is one, else left out. In 7z mode entries of
    // the archive.
    pub empty_files: Vec<String>,
    // Where each of `empty_files` is read from.
    pub empty_paths: Vec<PathBuf>,
    pub empty_dirs: Vec<String>,
    // The entries named otherwise than they were read; never worked out
    // again once planned.
    pub renames: Renames,
    // The operating system's own entries the walk left out. Shown when the
    // job is planned and not saved: a resumed plan has none.
    pub left_out: LeftOut,
    // In 7z mode, the archive that is posted in place of the files.
    pub archive: Option<PlannedArchive>,
    // Each recovery set's shape over the files, or in 7z mode over an
    // archive of the estimated size, when the job makes that set. A run
    // counts a 7z set's input blocks again over the archive it wrote,
    // keeping the planned recovery count, and for PAR3 the planned geometry
    // and so the planned names.
    pub par2: Option<Par2Shape>,
    pub par3: Option<Par3Shape>,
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

    // Whether the job has entries in folders below its inputs: their
    // folders are carried only by its recovery sets or its archive, as
    // files are posted under their bare names.
    pub fn files_in_folders(&self) -> bool {
        !self.empty_dirs.is_empty()
            || self.files.iter().any(|file| file.name.contains('/'))
            || self.empty_files.iter().any(|name| name.contains('/'))
    }

    // Whether the job has entries in folders and nothing carries the
    // folders: no PAR2, PAR3 or archive. A download is a flat set of files.
    pub fn folders_not_carried(&self) -> bool {
        self.files_in_folders()
            && self.archive.is_none()
            && self.par2.is_none()
            && self.par3.is_none()
    }

    // The least memory limit PAR3 creation makes the job's set in, written
    // in `staging` within `memory_limit`, when the job makes a PAR3 set:
    // `par3-rs`'s figure from the set's counts, read before any source is.
    // In 7z mode it is over the archive's estimate, an upper bound.
    pub fn par3_memory_bytes(
        &self,
        staging: &Path,
        memory_limit: usize,
    ) -> Result<Option<u64>, RecoveryError> {
        let Some(shape) = self.par3.as_ref() else {
            return Ok(None);
        };
        par3_memory_bytes(
            shape,
            self.par3_counts(shape.block_bytes),
            staging,
            &self.name,
            memory_limit,
        )
        .map(Some)
    }

    // The counts of the PAR3 set's inputs: its sources, their blocks of
    // `block_bytes` (each source's own, rounded up), the bytes of their
    // names and of the empty folders' names, and each folder it describes
    // once. In 7z mode the archive at its estimate.
    fn par3_counts(&self, block_bytes: u64) -> CreationShape {
        let block = block_bytes.max(1);
        if let Some(archive) = &self.archive {
            return CreationShape::new(
                1,
                archive.estimate_bytes.div_ceil(block),
                archive.name.len() as u64,
            );
        }
        let names = || {
            self.files
                .iter()
                .map(|file| file.name.as_str())
                .chain(self.empty_files.iter().map(String::as_str))
        };
        let input_blocks = self
            .files
            .iter()
            .map(|file| file.size.div_ceil(block))
            .sum();
        let name_bytes = names()
            .chain(self.empty_dirs.iter().map(String::as_str))
            .map(|name| name.len() as u64)
            .sum();
        let mut folders = std::collections::HashSet::new();
        for name in names() {
            folders.extend(name.match_indices('/').map(|(at, _)| &name[..at]));
        }
        for name in &self.empty_dirs {
            folders.extend(name.match_indices('/').map(|(at, _)| &name[..at]));
            folders.insert(name.as_str());
        }
        CreationShape::new(
            (self.files.len() + self.empty_files.len()) as u64,
            input_blocks,
            name_bytes,
        )
        .with_directories(folders.len() as u64)
    }

    // The size of each file of the job's PAR3 set, the index then each
    // volume, when it makes one: `par3-rs`'s layout with one metadata copy
    // a file, over a bound of that copy's bytes. In 7z mode over the
    // archive's estimate.
    pub fn par3_sizes(&self) -> Option<Vec<u64>> {
        let shape = self.par3.as_ref()?;
        let metadata = match &self.archive {
            Some(archive) => par3_metadata_bound([archive.name.as_str()], shape.input_blocks),
            None => par3_metadata_bound(
                self.files
                    .iter()
                    .map(|file| file.name.as_str())
                    .chain(self.empty_files.iter().map(String::as_str))
                    .chain(self.empty_dirs.iter().map(String::as_str)),
                shape.input_blocks,
            ),
        };
        Some(par3_file_sizes(shape, metadata))
    }

    // The bytes the archive's LZMA2 coder holds for its largest compressed
    // member, when the job compresses one.
    pub fn lzma2_memory_bytes(&self) -> Option<u64> {
        self.archive
            .as_ref()
            .and_then(|archive| crate::archive::lzma2_memory_bytes(archive, &self.files))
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
    #[error("PAR3: {0}")]
    Par3Sizing(#[from] Par3SizingError),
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
    // The plan's archive is encrypted, and the run was given no password.
    #[error("the archive is encrypted and the run has no password")]
    PasswordMissing,
}

// Walk `inputs` (files and folders below `source`) and size the job. In 7z
// mode with compression on, the head of each file is read to decide how it
// is coded; otherwise nothing is read.
pub fn plan_job(
    name: &str,
    source: &dyn SourceFiles,
    inputs: &[PathBuf],
    settings: JobSettings,
) -> Result<JobPlan, JobError> {
    if !check_job_name(name) {
        return Err(JobError::Name(name.to_owned()));
    }
    validate_settings(&settings)?;
    let mut walked = walk_inputs(source, inputs)?;
    if walked.files.is_empty() {
        return Err(JobError::NoFiles);
    }
    // The names are made once, here, for the job's settings (see `names`):
    // in 7z mode before the archive is planned over them, in direct mode
    // once the recovery shapes, which depend on sizes alone, give the count
    // of files a subject shows.
    let (archive, par2, par3, renames) = match settings.packaging {
        Packaging::SevenZ(sevenz) => {
            let renames = name_walked(&mut walked, Rules::BASIC);
            // In 7z mode with compression on, each member's head is read
            // here, to decide whether it is stored.
            let stored =
                member_decisions(source, &walked.files, sevenz).map_err(JobError::Archive)?;
            let archive = planned_archive(
                name,
                ArchiveInputs {
                    files: &walked.files,
                    empty_files: &walked.empty_files,
                    empty_dirs: &walked.empty_dirs,
                },
                stored,
                &settings.identity.seed,
                sevenz.encrypt,
            );
            let (par2, par3) = recovery_shapes(&[archive.estimate_bytes], &settings)?;
            (Some(archive), par2, par3, renames)
        }
        Packaging::Direct => {
            let sizes: Vec<u64> = walked.files.iter().map(|file| file.size).collect();
            let (par2, par3) = recovery_shapes(&sizes, &settings)?;
            // The payload's posted names are kept apart from these.
            let mut recovery = par2
                .as_ref()
                .map(|shape| par2_names(name, shape))
                .unwrap_or_default();
            if let Some(shape) = &par3 {
                recovery.extend(par3_names(name, shape));
            }
            let total_files =
                u32::try_from(walked.files.len() + recovery.len()).unwrap_or(u32::MAX);
            let renames = name_walked(
                &mut walked,
                Rules {
                    par3: settings.recovery.par3(),
                    lines: Some(Lines {
                        identity: &settings.identity,
                        article_bytes: settings.article_bytes,
                        line_length: settings.line_length,
                        total_files,
                        recovery: &recovery,
                    }),
                },
            );
            (None, par2, par3, renames)
        }
    };
    Ok(JobPlan {
        name: name.to_owned(),
        base: source.base().to_path_buf(),
        files: walked.files,
        empty_files: walked.empty_files,
        empty_paths: walked.empty_paths,
        empty_dirs: walked.empty_dirs,
        archive,
        par2,
        par3,
        renames,
        left_out: walked.left_out,
        settings,
    })
}

// The recovery shapes over payload files of `sizes`.
fn recovery_shapes(
    sizes: &[u64],
    settings: &JobSettings,
) -> Result<(Option<Par2Shape>, Option<Par3Shape>), JobError> {
    let par2 = settings
        .recovery
        .par2()
        .then(|| par2_shape(sizes, settings.article_bytes, settings.recovery_percent))
        .transpose()?;
    let par3 = settings
        .recovery
        .par3()
        .then(|| par3_shape(sizes, settings.article_bytes, settings.recovery_percent))
        .transpose()?;
    Ok((par2, par3))
}

// Called with the job's checkpoint as it moves on, at a bounded rate and
// only when it changed. Returns why it could not be saved; see
// `PostResume::sink` for what a failed save means to the run.
pub type ResumeSink = Arc<dyn Fn(&PostCheckpoint) -> Result<(), SaveFault> + Send + Sync>;

// Called with an input's index once the archive has read all of it.
pub type ArchiveProgress = Arc<dyn Fn(usize) + Send + Sync>;

// Where a run puts its files, how much memory PAR2 creation may take, and
// where it resumes from and saves to.
pub struct RunOptions {
    pub staging: Arc<dyn StagingFiles>,
    // The budget `par2-rs` sizes its forward-processing buffers to, and
    // the budget `par3-rs` plans and writes in.
    pub par2_memory_limit: usize,
    // Told PAR2 creation's progress, and PAR3 creation's in the same shape.
    pub par2_progress: Option<ProgressCallback>,
    // Told each input's index once the archive has read all of it.
    pub archive_progress: Option<ArchiveProgress>,
    // The last checkpoint a sink was given, for a run of the same plan.
    pub resume_from: Option<PostCheckpoint>,
    pub resume_sink: Option<ResumeSink>,
    // See `PostResume`.
    pub checkpoint_window: u32,
    pub checkpoint_interval: Duration,
    // The password an encrypted archive is written under. A plan whose
    // archive is encrypted does not run without one.
    pub archive_password: Option<ArchivePassword>,
}

impl RunOptions {
    pub fn new(staging: Arc<dyn StagingFiles>, par2_memory_limit: usize) -> Self {
        Self {
            staging,
            par2_memory_limit,
            par2_progress: None,
            archive_progress: None,
            resume_from: None,
            resume_sink: None,
            checkpoint_window: DEFAULT_CHECKPOINT_WINDOW,
            checkpoint_interval: DEFAULT_CHECKPOINT_INTERVAL,
            archive_password: None,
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
    // When the run failed after a server accepted some of its articles: the
    // NZB of the accepted parts, its head marked with `INCOMPLETE_META`.
    // Never set on a cancel, for a job held for its servers, or for a job
    // that succeeded.
    pub failed_nzb: Option<Vec<u8>>,
    // The articles `failed_nzb` lists: what a failed job counts as posted.
    pub failed_articles: u64,
}

// Run `plan` to its end, its inputs read from `source`, the folder it was
// planned over.
pub fn run_job<L: PostingLanes, C: Clock>(
    plan: &JobPlan,
    source: &Arc<dyn SourceFiles>,
    options: &RunOptions,
    context: &JobContext<'_, L, C>,
) -> JobRun {
    let started = context.clock.now();
    let mut failed_nzb = None;
    let outcome = run(plan, source, options, context, &mut failed_nzb);
    if matches!(
        outcome,
        Ok(_) | Err(JobError::Cancelled | JobError::Post(PostJobError::ServersRefused { .. }))
    ) {
        failed_nzb = None;
    }
    let progress = context.progress;
    let failed_articles = failed_nzb.as_deref().map_or(0, crate::driver::nzb_articles);
    JobRun {
        outcome,
        failed_nzb,
        failed_articles,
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
    source: &Arc<dyn SourceFiles>,
    options: &RunOptions,
    context: &JobContext<'_, L, C>,
    failed_nzb: &mut Option<Vec<u8>>,
) -> Result<PostedJob, JobError> {
    confirm_inputs(plan, &**source)?;
    let mut staging = Staging::open(&*options.staging).map_err(JobError::Staging)?;
    match run_staged(plan, source, options, context, &mut staging, failed_nzb) {
        Ok(posted) => {
            if let Err(error) = staging.delete_made() {
                *failed_nzb = mark_incomplete(&posted.nzb);
                return Err(JobError::Staging(error));
            }
            Ok(posted)
        }
        Err(JobError::Cancelled) if plan.settings.keep_staging => {
            staging.keep();
            Err(JobError::Cancelled)
        }
        // Held until a server takes it, or paused because its state could
        // not be saved: resumed, it posts what it staged.
        Err(
            error @ JobError::Post(
                PostJobError::ServersRefused { .. } | PostJobError::StateSaveFailed(_),
            ),
        ) if plan.settings.keep_staging => {
            staging.keep();
            Err(error)
        }
        // Dropping the staging deletes what the run made.
        Err(error) => Err(error),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SetKind {
    Par2,
    Par3,
}

// One recovery set: its kind, and the names its files are posted under,
// known before it is made.
pub(crate) struct RecoverySet {
    kind: SetKind,
    pub(crate) names: Vec<String>,
}

// The job's recovery sets, PAR2 then PAR3 as it asks.
pub(crate) fn recovery_sets(plan: &JobPlan) -> Vec<RecoverySet> {
    let mut sets = Vec::new();
    if let Some(shape) = &plan.par2 {
        sets.push(RecoverySet {
            kind: SetKind::Par2,
            names: par2_names(&plan.name, shape),
        });
    }
    if let Some(shape) = &plan.par3 {
        sets.push(RecoverySet {
            kind: SetKind::Par3,
            names: par3_names(&plan.name, shape),
        });
    }
    sets
}

// The payload posts from the start: a pipeline worker per part of the job
// (the payload, then each recovery set), all started together. A recovery
// worker makes its set once the payload's inputs are complete, while the
// payload posts; PAR3 waits for PAR2 when the job makes both, so one set is
// made at a time.
fn run_staged<L: PostingLanes, C: Clock>(
    plan: &JobPlan,
    source: &Arc<dyn SourceFiles>,
    options: &RunOptions,
    context: &JobContext<'_, L, C>,
    staging: &mut Staging<'_>,
    failed_nzb: &mut Option<Vec<u8>>,
) -> Result<PostedJob, JobError> {
    let prior = options.resume_from.as_ref();
    let sets = recovery_sets(plan);
    // An encrypted archive's coder, made once for the run so its key is
    // derived once; the NZB names the password only when asked to.
    let password = match &plan.archive {
        Some(archive) if archive.encrypted => Some(
            options
                .archive_password
                .as_ref()
                .ok_or(JobError::PasswordMissing)?,
        ),
        _ => None,
    };
    let aes = plan
        .archive
        .as_ref()
        .zip(password)
        .map(|(archive, password)| aes_options(archive, &password.text));
    let aes = aes.as_ref();
    let mut job = post_job(plan, &sets);
    job.nzb_password = password
        .filter(|password| password.in_nzb)
        .map(|password| password.text.clone());
    let payload_files = match &plan.archive {
        Some(_) => 1,
        None => plan.files.len(),
    };
    let mut owners = vec![0u32; payload_files];
    for (at, set) in sets.iter().enumerate() {
        owners.extend(std::iter::repeat_n(at as u32 + 1, set.names.len()));
    }
    let save = |checkpoint: PostCheckpoint| match &options.resume_sink {
        Some(sink) => sink(&checkpoint),
        None => Ok(()),
    };
    let files: &dyn StagingFiles = staging.files();
    let staging = Mutex::new(staging);
    let staging = &staging;
    // The archive once whole, in 7z mode: what the recovery sets cover.
    let archive_file = OnceLock::new();
    let archive_file = &archive_file;
    let mut workers: Vec<PipelineWorker<'_, '_, C, JobError>> = Vec::with_capacity(sets.len() + 1);
    match &plan.archive {
        Some(archive) => workers.push(pipeline_worker(move |feed| {
            sevenz_payload(
                feed,
                ArchiveWork {
                    plan,
                    source: &**source,
                    archive,
                    files,
                    staging,
                    prior,
                    saves: options.resume_sink.is_some(),
                    interval: options.checkpoint_interval,
                    progress: options.archive_progress.clone(),
                    written: archive_file,
                    aes,
                },
            )
        })),
        None => workers.push(pipeline_worker(move |feed| {
            direct_payload(feed, plan, &**source)
        })),
    }
    let mut first = payload_files as u32;
    for (at, set) in sets.iter().enumerate() {
        let listed = listed_set(prior, set);
        let after_par2 = at > 0 && set.kind == SetKind::Par3;
        let set_first = first;
        first += set.names.len() as u32;
        workers.push(pipeline_worker(move |feed| {
            recovery_worker(
                feed,
                RecoveryWork {
                    plan,
                    source,
                    options,
                    set,
                    first: set_first,
                    listed: listed.as_deref(),
                    files,
                    staging,
                    after_par2,
                    archive_file,
                },
            )
        }));
    }
    let run = Run {
        job: &job,
        lanes: context.lanes,
        clock: context.clock,
        buffer: context.buffer,
        progress: context.progress,
        cancel: context.cancel,
        resume: PostResume {
            prior,
            sink: options
                .resume_sink
                .is_some()
                .then_some(&save as &CheckpointSink<'_>),
            window: options.checkpoint_window,
            interval: options.checkpoint_interval,
        },
    };
    let posted = match run.post_keeping_accepted(&owners, workers, Some(failed_nzb)) {
        Ok(posted) => posted,
        Err(Halt::Worker(error)) => return Err(error),
        Err(Halt::Post(error)) => return Err(post_error(error)),
    };
    if let Err(error) = confirm_inputs(plan, &**source) {
        *failed_nzb = mark_incomplete(&posted.nzb);
        return Err(error);
    }
    Ok(posted)
}

fn post_error(error: PostJobError) -> JobError {
    match error {
        PostJobError::Cancelled => JobError::Cancelled,
        PostJobError::SizeChanged { name, .. } | PostJobError::PartChanged { name, .. } => {
            JobError::InputChanged { name }
        }
        error => JobError::Post(error),
    }
}

// The payload worker in direct mode: the payload's inputs are the plan's
// files, complete from the start, and it posts them in plan order.
fn direct_payload<'a, C: Clock>(
    feed: &Feed<'_, 'a, C>,
    plan: &JobPlan,
    source: &'a dyn SourceFiles,
) -> Result<(), JobError> {
    feed.raise(Gate::PayloadInputs);
    // The files are on disk already.
    feed.written(u64::MAX);
    for (index, file) in plan.files.iter().enumerate() {
        if !feed
            .open(index as u32, source, &file.path, file.size)
            .map_err(post_error)?
        {
            return Ok(());
        }
    }
    feed.post();
    Ok(())
}

// What a recovery worker is given.
struct RecoveryWork<'a, 'b, 'f, 's> {
    plan: &'a JobPlan,
    source: &'a Arc<dyn SourceFiles>,
    options: &'a RunOptions,
    set: &'a RecoverySet,
    // The job's index of the set's first file.
    first: u32,
    // The set as the checkpoint the run resumed from lists it.
    listed: Option<&'a [RecoveryFile]>,
    // Where the set is written.
    files: &'b dyn StagingFiles,
    staging: &'a Mutex<&'s mut Staging<'f>>,
    // Wait for the PAR2 set to be made first.
    after_par2: bool,
    // In 7z mode, the archive the set covers, once it is whole.
    archive_file: &'a OnceLock<WalkedFile>,
}

fn recovery_worker<'b, C: Clock>(
    feed: &Feed<'_, 'b, C>,
    work: RecoveryWork<'_, 'b, '_, '_>,
) -> Result<(), JobError> {
    if !feed.wait(Gate::PayloadInputs) || (work.after_par2 && !feed.wait(Gate::Par2Made)) {
        return Ok(());
    }
    let made = staged_set(&work, feed.cancel())?;
    if work.set.kind == SetKind::Par2 {
        feed.raise(Gate::Par2Made);
    }
    feed.staged(made.iter().map(listed_file).collect());
    // The set is made whole before any of it is shipped.
    feed.written(u64::MAX);
    for (offset, file) in made.iter().enumerate() {
        let index = work.first + offset as u32;
        let name = Path::new(&file.name);
        let cut = work.plan.settings.par2_cut;
        let opened = match aligned_starts(work.files, work.set.kind, cut, file)? {
            Some(starts) => feed.open_par2(index, work.files, name, file.size, &starts),
            None => feed.open(index, work.files, name, file.size),
        };
        if !opened.map_err(post_error)? {
            return Ok(());
        }
    }
    feed.post();
    Ok(())
}

// Where the recovery packets of `file` start, when its articles are cut at
// them; none when it takes the fixed cut: by the job's settings, as a PAR3
// file, or as one that does not read as whole PAR2 packets. The file is
// there at its listed hash, so a resumed run finds the same. A read that
// fails is no layout, and fails the job.
fn aligned_starts(
    files: &dyn StagingFiles,
    kind: SetKind,
    cut: CutStyle,
    file: &StagedFile,
) -> Result<Option<Vec<u64>>, JobError> {
    match (kind, cut) {
        (SetKind::Par3, _) | (SetKind::Par2, CutStyle::Fixed) => Ok(None),
        (SetKind::Par2, CutStyle::Par2PacketAligned) => {
            let name = Path::new(&file.name);
            match recovery_starts(files, name, file.size) {
                Ok(starts) => Ok(Some(starts)),
                Err(ScanError::Layout(_)) => Ok(None),
                Err(ScanError::Read(source)) => Err(JobError::Recovery(RecoveryError::Read {
                    path: files.path(name),
                    source,
                })),
            }
        }
    }
}

// The files of `set` the checkpoint lists, in the set's order; none when
// it lists none of them.
fn listed_set(prior: Option<&PostCheckpoint>, set: &RecoverySet) -> Option<Vec<RecoveryFile>> {
    let staged = &prior?.staging;
    let listed: Vec<RecoveryFile> = set
        .names
        .iter()
        .filter_map(|name| staged.iter().find(|file| &file.name == name).cloned())
        .collect();
    (!listed.is_empty()).then_some(listed)
}

fn lock<'g, 's, 'f>(
    staging: &'g Mutex<&'s mut Staging<'f>>,
) -> std::sync::MutexGuard<'g, &'s mut Staging<'f>> {
    staging.lock().unwrap_or_else(PoisonError::into_inner)
}

// A recovery set in staging: the files the checkpoint lists when the plan
// keeps staging and each is there at its size and hash, else written again.
// Files the checkpoint lists are the job's own, so a set written again
// first deletes them, and must come out as the checkpoint lists it: some of
// it may be posted already. A set must come out under the names the job
// declared for it.
fn staged_set(
    work: &RecoveryWork<'_, '_, '_, '_>,
    cancel: &PostCancel,
) -> Result<Vec<StagedFile>, JobError> {
    let plan = work.plan;
    if let Some(listed) = work.listed {
        let mut staging = lock(work.staging);
        for file in listed {
            staging.made(PathBuf::from(&file.name));
        }
        drop(staging);
        if plan.settings.keep_staging
            && listed.len() == work.set.names.len()
            && let Some(kept) = kept_recovery(work.files, listed)
        {
            return Ok(kept);
        }
    }
    // The set is written again: what is in the staging folder under one of
    // its names goes first, listed or not. A stop can land after a set is
    // made and before a save lists it, and the folder is the job's own.
    let declared: Vec<PathBuf> = work
        .set
        .names
        .iter()
        .filter(|name| one_name(name))
        .map(PathBuf::from)
        .collect();
    let mut staging = lock(work.staging);
    for name in &declared {
        staging.made(name.clone());
    }
    staging.delete_some(&declared).map_err(JobError::Staging)?;
    drop(staging);
    // In 7z mode the set covers the archive as written, in as many blocks as
    // it takes; the recovery blocks stay as planned over its estimate.
    let archive_only;
    // It is read from staging, the plan's files from the source.
    let archive_from: Arc<dyn SourceFiles>;
    let source = match work.archive_file.get() {
        Some(_) => {
            archive_from = work.options.staging.clone();
            &archive_from
        }
        None => work.source,
    };
    let (files, empty_files, empty_paths, empty_dirs, archive_size): SetInputs<'_> =
        match work.archive_file.get() {
            Some(archive) => {
                archive_only = [archive.clone()];
                (&archive_only, &[], &[], &[], Some(archive.size))
            }
            None => (
                &plan.files,
                &plan.empty_files,
                &plan.empty_paths,
                &plan.empty_dirs,
                None,
            ),
        };
    let mut written = Vec::new();
    let mut made_one = |name: &Path| {
        lock(work.staging).made(name.to_path_buf());
        written.push(name.to_path_buf());
    };
    let made = match work.set.kind {
        SetKind::Par2 => {
            let planned = plan.par2.as_ref().expect("a PAR2 set has a shape");
            let shape = match archive_size {
                Some(size) => Par2Shape {
                    input_blocks: u32::try_from(size.div_ceil(planned.slice_bytes.max(1)))
                        .unwrap_or(u32::MAX),
                    ..planned.clone()
                },
                None => planned.clone(),
            };
            let request = Par2Request {
                source,
                staging: work.files,
                stem: &plan.name,
                shape: &shape,
                memory_limit: work.options.par2_memory_limit,
                progress: work.options.par2_progress.clone(),
            };
            create_par2(files, &request, cancel, &mut made_one)
        }
        SetKind::Par3 => {
            let planned = plan.par3.as_ref().expect("a PAR3 set has a shape");
            let shape = match archive_size {
                // The planned geometry over the archive's own blocks: the
                // names and recovery count stay as planned over the upper
                // bound. An archive past that bound fails as a plan error.
                Some(size) => planned.over(par3_input_blocks(&[size], planned.block_bytes))?,
                None => planned.clone(),
            };
            let request = Par3Request {
                source,
                staging: work.files,
                stem: &plan.name,
                shape: &shape,
                memory_limit: work.options.par2_memory_limit,
                progress: work.options.par2_progress.clone(),
            };
            create_par3(
                files,
                empty_files,
                empty_paths,
                empty_dirs,
                &request,
                cancel,
                &mut made_one,
            )
        }
    };
    let made = match made {
        Ok(made) => made,
        // A set cut short is never listed in a checkpoint, so what the run
        // wrote of it is deleted now rather than kept: a resumed run writes
        // it again.
        Err(RecoveryError::Cancelled) => {
            lock(work.staging)
                .delete_some(&written)
                .map_err(JobError::Staging)?;
            return Err(JobError::Cancelled);
        }
        Err(error) => return Err(JobError::Recovery(error)),
    };
    // The set may come out in another order than the names were declared
    // in; each file goes to its declared place.
    let mut found: Vec<&str> = made.iter().map(|file| file.name.as_str()).collect();
    found.sort_unstable();
    let mut expected: Vec<&str> = work.set.names.iter().map(String::as_str).collect();
    expected.sort_unstable();
    if found != expected {
        return Err(JobError::Recovery(RecoveryError::Names {
            expected: work.set.names.clone(),
            found: made.iter().map(|file| file.name.clone()).collect(),
        }));
    }
    let mut made = made;
    made.sort_by_key(|file| work.set.names.iter().position(|name| *name == file.name));
    if let Some(listed) = work.listed {
        let differs = listed.iter().find(|was| {
            !made.iter().any(|now| {
                now.name == was.name
                    && now.size == was.size
                    && now.blake3 == was.blake3
                    && now.par2_blake3_pin == was.par2_blake3_pin
            })
        });
        if let Some(was) = differs {
            return Err(JobError::RecoveryChanged {
                name: was.name.clone(),
            });
        }
    }
    Ok(made)
}

// Whether `name` is one plain file name, so it names a file in the folder
// it is joined to and nowhere else.
fn one_name(name: &str) -> bool {
    let mut parts = Path::new(name).components();
    matches!(parts.next(), Some(std::path::Component::Normal(_))) && parts.next().is_none()
}

// A staged file as a resume state lists it.
fn listed_file(file: &StagedFile) -> RecoveryFile {
    RecoveryFile {
        name: file.name.clone(),
        size: file.size,
        blake3: file.blake3,
        par2_blake3_pin: file.par2_blake3_pin,
    }
}

// The listed files, when each is in staging at its size and hash.
fn kept_recovery(files: &dyn StagingFiles, listed: &[RecoveryFile]) -> Option<Vec<StagedFile>> {
    listed
        .iter()
        .map(|file| {
            let name = Path::new(&file.name);
            let found = files.look(name).ok()?;
            if found.kind != EntryKind::File || found.len != file.size {
                return None;
            }
            (hash_file(files, name).ok()? == file.blake3).then(|| StagedFile {
                name: file.name.clone(),
                size: file.size,
                blake3: file.blake3,
                par2_blake3_pin: file.par2_blake3_pin,
            })
        })
        .collect()
}

// The driver's job: the payload files in path order (in 7z mode the
// archive), then the PAR2 index
// and its volumes by size, then the PAR3 index and its volumes by size. A
// recovery file's size is set when its worker opens it, once it is made.
fn post_job(plan: &JobPlan, sets: &[RecoverySet]) -> PostJob {
    let settings = &plan.settings;
    let payload: Vec<PostFile> = match &plan.archive {
        // Its size is set when its worker opens it, once it is sized.
        Some(archive) => vec![PostFile {
            path: PathBuf::from(&archive.name),
            name: archive.name.clone(),
            size: 0,
        }],
        None => plan
            .files
            .iter()
            .map(|file| PostFile {
                path: file.path.clone(),
                name: file.posted.clone(),
                size: file.size,
            })
            .collect(),
    };
    let files = payload
        .into_iter()
        .chain(sets.iter().flat_map(|set| {
            set.names.iter().map(|name| PostFile {
                path: PathBuf::from(name),
                name: name.clone(),
                size: 0,
            })
        }))
        .collect();
    PostJob {
        files,
        article_bytes: settings.article_bytes,
        par2_cut: match &plan.par2 {
            Some(_) => settings.par2_cut,
            None => CutStyle::Fixed,
        },
        line_length: settings.line_length,
        identity: settings.identity.clone(),
        groups: settings.groups.clone(),
        title: Some(plan.name.clone()),
        date_unix: settings.date_unix,
        lane_count: settings.lane_count,
        check: settings.check,
        check_delay: settings.check_delay,
        limits: settings.limits,
        nzb_password: None,
    }
}

// Every input is still a regular file, not a link, with the size and
// modified time the plan recorded, and every empty file is still empty.
fn confirm_inputs(plan: &JobPlan, source: &dyn SourceFiles) -> Result<(), JobError> {
    let unreadable = |name: &str, source| JobError::InputUnreadable {
        name: name.to_owned(),
        source,
    };
    let changed = |name: &str| {
        Err(JobError::InputChanged {
            name: name.to_owned(),
        })
    };
    let paths: Vec<&Path> = plan
        .files
        .iter()
        .map(|file| file.path.as_path())
        .chain(plan.empty_paths.iter().map(PathBuf::as_path))
        .collect();
    let mut looks = source.look_many(&paths);
    let mut look = || {
        looks
            .next()
            .expect("a source answers for each name it is asked of")
    };
    for file in &plan.files {
        let entry = look().map_err(|source| unreadable(&file.name, source))?;
        if entry.kind != EntryKind::File {
            return changed(&file.name);
        }
        let modified = entry
            .modified()
            .map_err(|source| unreadable(&file.name, source))?;
        if entry.len != file.size || FileTime::of(modified) != file.modified {
            return changed(&file.name);
        }
    }
    // An empty file is recorded by name alone, so it must still be empty.
    for (name, _) in plan.empty_files.iter().zip(&plan.empty_paths) {
        let entry = look().map_err(|source| unreadable(name, source))?;
        if entry.kind != EntryKind::File || entry.len != 0 {
            return changed(name);
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;

/// What a recovery set covers: the files, the empty files with their read
/// paths, the empty folders, and the archive's size in 7z mode.
type SetInputs<'a> = (
    &'a [WalkedFile],
    &'a [String],
    &'a [PathBuf],
    &'a [String],
    Option<u64>,
);
