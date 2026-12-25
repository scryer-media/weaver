// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::ids::{JobId, NzbFileId, SegmentId, ServerId};
use crate::jobs::job_failure::JobFailure;
use weaver_model::files::FileRole;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerAttemptOutcome {
    Success,
    NotFound,
    AuthenticationFailure,
    TransientFailure,
    PermanentFailure,
}

// Pipeline events emitted by the scheduler and consumed by the state journal,
// API subscriptions, and internal scheduler logic.
//
// These events form the heartbeat of the byte pipeline. Each event represents
// a state transition that downstream consumers can react to.
#[derive(Debug, Clone)]
pub enum PipelineEvent {
    // ---- Job lifecycle ----
    // A new job was created from an NZB submission.
    JobCreated {
        job_id: JobId,
        name: String,
        total_files: u32,
        total_bytes: u64,
    },

    // Job was paused by the user.
    JobPaused {
        job_id: JobId,
    },

    // Job was resumed by the user.
    JobResumed {
        job_id: JobId,
    },

    // Job was cancelled by the user.
    JobCancelled {
        job_id: JobId,
    },

    // All downloads paused globally.
    GlobalPaused,

    // All downloads resumed globally.
    GlobalResumed,

    // All files downloaded, verified, and extracted.
    JobCompleted {
        job_id: JobId,
    },

    // Job failed permanently.
    JobFailed {
        job_id: JobId,
        failure: JobFailure,
    },

    // ---- Download stage ----
    // A segment was queued for download.
    SegmentQueued {
        segment_id: SegmentId,
        byte_estimate: u32,
    },

    // Raw article data received from NNTP.
    ArticleDownloaded {
        segment_id: SegmentId,
        raw_size: u32,
    },

    // A single server attempt made while fetching an article.
    ServerAttempt {
        segment_id: SegmentId,
        server_id: ServerId,
        attempt: u32,
        retry_count: u32,
        // The request's time on its connection as the download lane timed
        // it, a not-found answer included; never time spent in the pipeline.
        latency_ms: u64,
        outcome: ServerAttemptOutcome,
        error: Option<String>,
        is_recovery: bool,
    },

    // A job started an active article download pass.
    DownloadStarted {
        job_id: JobId,
    },

    // A job finished an active article download pass.
    DownloadFinished {
        job_id: JobId,
        finalization_pending: bool,
    },

    // A job fully drained the post-download decode/write pipeline.
    DownloadPipelineDrained {
        job_id: JobId,
    },

    // Article not found on any configured server.
    ArticleNotFound {
        segment_id: SegmentId,
    },

    // A failed segment was scheduled for retry with backoff.
    SegmentRetryScheduled {
        segment_id: SegmentId,
        attempt: u32,
        delay_secs: f64,
    },

    // A segment permanently failed after exhausting all retries.
    SegmentFailedPermanent {
        segment_id: SegmentId,
        error: String,
    },

    // ---- Decode stage ----
    // yEnc decode completed.
    SegmentDecoded {
        segment_id: SegmentId,
        decoded_size: u32,
        file_offset: u64,
        crc_valid: bool,
    },

    // yEnc decode failed for a segment.
    SegmentDecodeFailed {
        segment_id: SegmentId,
        error: String,
    },

    // ---- Assembly stage ----
    // Decoded segment data committed to disk.
    SegmentCommitted {
        segment_id: SegmentId,
    },

    // All segments for a file have been received and committed.
    FileComplete {
        file_id: NzbFileId,
        filename: String,
        total_bytes: u64,
    },

    // Some segments for a file could not be retrieved.
    FileMissing {
        file_id: NzbFileId,
        filename: String,
        missing_segments: u32,
    },

    // ---- Verification stage ----
    // File verification started.
    VerificationStarted {
        file_id: NzbFileId,
    },

    // File verification completed.
    VerificationComplete {
        file_id: NzbFileId,
        status: FileVerifyStatus,
    },

    // PAR2 metadata was parsed, enabling verification.
    Par2MetadataLoaded {
        job_id: JobId,
    },

    // Job-level PAR2 verification started.
    JobVerificationStarted {
        job_id: JobId,
    },

    // Job-level PAR2 verification completed.
    JobVerificationComplete {
        job_id: JobId,
        passed: bool,
    },

    // A settled native PAR3 assessment verified the described protected data
    // or established that it remains incomplete.
    Par3VerificationComplete {
        job_id: JobId,
        passed: bool,
    },

    // Updated repair confidence after verification.
    RepairConfidenceUpdated {
        job_id: JobId,
        damaged_slices: u32,
        recovery_blocks_available: u32,
        repairable: bool,
    },

    // ---- Repair stage ----
    // Recovery repair started.
    RepairStarted {
        job_id: JobId,
    },

    // Recovery repair completed.
    RepairComplete {
        job_id: JobId,
        slices_repaired: u32,
    },

    // Embedded protection was replaced after verified repair; the original
    // carrier could not be restored byte for byte.
    EmbeddedProtectionReplaced {
        job_id: JobId,
        blocks_repaired: u64,
    },

    // Recovery repair failed. It is said as the job ends, so it carries the
    // moment its repair stopped running, epoch milliseconds, for the job's
    // timeline to record it at; none when the job's repair ended in an
    // earlier run of the process.
    RepairFailed {
        job_id: JobId,
        error: String,
        ended_at_ms: Option<i64>,
    },

    // ---- Extraction stage ----
    // Archive extraction is ready to begin.
    ExtractionReady {
        job_id: JobId,
    },

    // A specific archive member started extraction work.
    ExtractionMemberStarted {
        job_id: JobId,
        set_name: String,
        member: String,
    },

    // A specific archive member is blocked waiting for another RAR volume.
    ExtractionMemberWaitingStarted {
        job_id: JobId,
        set_name: String,
        member: String,
        volume_index: usize,
    },

    // A specific archive member resumed after a blocking volume wait.
    ExtractionMemberWaitingFinished {
        job_id: JobId,
        set_name: String,
        member: String,
        volume_index: usize,
    },

    // A specific archive member started append/concat finalization.
    ExtractionMemberAppendStarted {
        job_id: JobId,
        set_name: String,
        member: String,
    },

    // A specific archive member finished append/concat finalization.
    ExtractionMemberAppendFinished {
        job_id: JobId,
        set_name: String,
        member: String,
    },

    // Progress on extracting a single archive member.
    ExtractionProgress {
        job_id: JobId,
        member: String,
        bytes_written: u64,
        total_bytes: u64,
    },

    // A specific archive member finished extraction successfully.
    ExtractionMemberFinished {
        job_id: JobId,
        set_name: String,
        member: String,
    },

    // A specific archive member failed extraction or CRC validation.
    ExtractionMemberFailed {
        job_id: JobId,
        set_name: String,
        member: String,
        error: String,
    },

    // All archive members extracted.
    ExtractionComplete {
        job_id: JobId,
    },

    // Extraction failed.
    ExtractionFailed {
        job_id: JobId,
        error: String,
    },

    // An archive was given up on as an archive for one of its members, which
    // is delivered or withheld as its bytes stand. `container` is the kind
    // of archive that gave it back, empty when none held it; `reason` is the
    // reason's stable label, such as `compressed`.
    ArchiveDemoted {
        job_id: JobId,
        member: String,
        container: String,
        reason: String,
    },

    // A recovery set the job ended with that bound no file, said once when
    // the job is done. `set` is what carries it; `reason` is the reason's
    // stable label, such as `undescribed`.
    RecoverySetUnused {
        job_id: JobId,
        set: String,
        reason: String,
    },

    // A file a checksum listing names whose bytes have another CRC32 than
    // the listing states, said once when the job is done. It changes
    // nothing of the job: a listing only notes. `file` is the file's name,
    // `listing` the listing's.
    SfvMismatch {
        job_id: JobId,
        file: String,
        listing: String,
    },

    // A failed job's delivery that could not all go back from its staging
    // directory to its working directory: what is left stays staged, the
    // job's for as long as it has a record.
    StagedDeliveryLeft {
        job_id: JobId,
        left: StagedLeft,
    },

    // ---- File classification (discovered during download) ----
    // A file's role was identified or updated.
    FileClassified {
        file_id: NzbFileId,
        role: FileRole,
    },

    // Final move from intermediate to complete has started.
    MoveToCompleteStarted {
        job_id: JobId,
    },

    // Final move from intermediate to complete finished successfully.
    MoveToCompleteFinished {
        job_id: JobId,
    },

    // Final move stopped with at least one usable file in complete: the job
    // ends in part, for this failure.
    MoveToCompleteFailed {
        job_id: JobId,
        failure: JobFailure,
    },

    // Runtime-only phase progress or download wait metadata changed for a job.
    PhaseProgressUpdated {
        job_id: JobId,
    },
}

// What a job's history and its log say of a recovery set that bound no
// file, from its name and the reason's label.
pub fn recovery_set_unused_message(set: &str, reason: &str) -> String {
    let why = match reason {
        "no_set" => "no recovery set was found in it",
        "undescribed" => "its index never arrived whole",
        "unreadable" => "its index could not be read",
        "too_large" => "too many packets to read",
        "unmatched" => "no file fits its descriptions",
        _ => "of an unnamed reason",
    };
    format!("recovery set {set} was not used: {why}")
}

// Why a failed job's delivery is left in its staging directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagedLeft {
    // Other files hold the names of this many staged entries.
    NamesTaken { entries: u32 },
    // The staging directory could not be read, or an entry not moved.
    MoveFailed,
}

// What a job's history says of a delivery left in its staging directory.
pub fn staged_delivery_left_message(left: StagedLeft) -> String {
    match left {
        StagedLeft::NamesTaken { entries: 1 } => {
            "1 delivered entry stays in the staging folder: its name is taken in the working folder"
                .to_string()
        }
        StagedLeft::NamesTaken { entries } => format!(
            "{entries} delivered entries stay in the staging folder: their names are taken in the working folder"
        ),
        StagedLeft::MoveFailed => {
            "delivered files stay in the staging folder: they could not be moved to the working folder"
                .to_string()
        }
    }
}

// What a job's history and its log say of a file whose CRC32 disagrees
// with a checksum listing's.
pub fn sfv_mismatch_message(file: &str, listing: &str) -> String {
    format!("{file} does not match its CRC32 in {listing}")
}

// Result of verifying a file against PAR2 checksums.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileVerifyStatus {
    // All slices verified successfully.
    Intact,
    // Some slices failed verification.
    Damaged { bad_slices: u32, total_slices: u32 },
    // File is completely missing.
    Missing,
    // No PAR2 metadata available for this file.
    Unverifiable,
}

#[cfg(test)]
mod tests;
