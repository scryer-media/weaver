// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A posting job: how files split into articles, how the PAR2 set is sized,
// the names and ids each article goes out under, which parts are done, the driver that posts a
// set of files and writes their NZB, and the whole job around it: the walk
// of its inputs, in 7z mode their archive, its PAR2 set in staging, the run,
// and the state a stopped job resumes from. Every read and write of a file happens on the caller's
// thread or the driver's own; time is read only through the clock a run is
// given, and nothing here draws randomness.

pub mod archive;
#[cfg(any(test, feature = "bench-support"))]
pub mod bench;
pub mod buffer;
pub mod cancel;
pub mod clock;
pub mod delivered;
pub mod driver;
pub mod files;
pub mod geometry;
pub mod holds;
pub mod identity;
pub mod job;
pub mod lanes;
pub mod names;
pub mod par2_layout;
pub mod par2_sizing;
pub mod par3_sizing;
pub mod recovery;
pub mod resume;
pub mod send_limits;
mod sevenz;
pub mod sniff;
mod staging;
pub mod walk;

pub use archive::{
    ArchiveCheckpoint, ArchiveError, ArchivePassword, LZMA2_LEVEL, Lzma2Plan, Packaging,
    SavedBlock, SavedEntry, SavedProgress, SavedWriter, SevenZSettings, archive_name,
    lzma2_block_bytes, lzma2_plan,
};
pub use buffer::{OverBudget, PostingBuffer, Reservation};
pub use cancel::{PostCancel, StopSignal, Stopped};
pub use clock::{Clock, SystemClock, Woken};
pub use delivered::{DeliveredDecodeError, DeliveredParts};
pub use driver::{
    CheckpointMisfit, CheckpointSink, DEFAULT_CHECK_DELAY, DEFAULT_CHECKPOINT_INTERVAL,
    DEFAULT_CHECKPOINT_WINDOW, DEFAULT_LINE_LENGTH, DeliveredFile, FailedTry, FileCheckpoint,
    MAX_REPLY_TEXT_CHARS, MAX_SAVE_FAILURES, PartException, PartFailure, PostCheckpoint,
    PostFailureReason, PostFile, PostJob, PostJobError, PostLimits, PostProgress, PostResume,
    PostStage, PostedJob, READ_CHUNK_BYTES, SaveFault, ServerRefusal, TryFault, WholeFileHashes,
    article_reservation_bytes, post_files, post_files_resumable, reply_text,
};
pub use files::{
    Entry, EntryKind, FileId, ListedEntry, Listing, Looks, MoveError, SourceFault, SourceFile,
    SourceFiles, StagingFiles, WritableFile,
};
pub use geometry::{
    CutStyle, DEFAULT_ARTICLE_BYTES, FileParts, GeometryError, MAX_ARTICLE_BYTES, MIN_ARTICLE_BYTES,
};
pub use holds::{LaneHolds, PostHold, PostHoldCode};
pub use identity::{ArticleIdentity, FileRef, IdentityPlan, JobSeed, Obfuscation};
pub use job::{
    ArchiveProgress, JobContext, JobError, JobPlan, JobReport, JobRun, JobSettings, MAX_BUSY_RETRY,
    MAX_CHECK_DELAY, MAX_DOMAIN_BYTES, MAX_JOB_NAME_BYTES, MAX_TRIES, PlannedArchive, Recovery,
    ResumeSink, RunOptions, SettingPart, SettingsError, check_job_name, plan_job, run_job,
    validate_settings,
};
pub use lanes::{NoLane, PoolLanes, PostingLanes, StopReply};
pub use names::{
    LISTED_HEAD_BYTES, LISTED_TAIL_BYTES, MAX_LISTED_NAME_BYTES, MAX_LISTED_RENAMES, Rename,
    RenameReason, RenameReasons, Renames,
};
pub use par2_sizing::{
    DEFAULT_RECOVERY_PERCENT, MAX_INPUT_BLOCKS, MAX_RECOVERY_PERCENT, MIN_RECOVERY_PERCENT,
    Par2Shape, Par2SizingError, TARGET_INPUT_BLOCKS, par2_shape, recovery_blocks,
};
pub use par3_sizing::{
    GeometryRefusal, Par3Shape, Par3SizingError, par3_file_sizes, par3_input_blocks,
    par3_metadata_bound, par3_peak_bytes, par3_shape, par3_shape_for,
};
pub use recovery::{
    PAR3_WORK_DIR, RecoveryError, StagedFile, par2_names, par3_memory_bytes, par3_names,
};
pub use resume::{
    CHECKPOINT_FORMAT_VERSION, CHECKPOINT_FORMATS_READ, MAX_RESUME_BYTES, PLAN_FORMAT_VERSION,
    PLAN_FORMATS_READ, RecoveryFile, ResumeError, SavedKind, ValueFault, decode_plan, encode_plan,
    plan_renames,
};
pub use walk::{
    FileTime, LeftOut, MAX_JOB_FILES, MAX_LISTED_LEFT_OUT, NameError, WalkError, Walked,
    WalkedFile, check_job_size, check_name, is_os_metadata, walk_inputs,
};
