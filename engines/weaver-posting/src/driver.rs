// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Post a set of files that can be read again from disk, check every article
// is there, and write the NZB that names them.
//
// `lane_count` threads each own at most one posting lane. A thread takes the
// next part, reads it from its file in chunks at their offsets, and encodes
// and sends each chunk as it is read: no article is ever whole in memory. A
// part's CRC32 and BLAKE3 pieces are recorded the first time the whole part
// is read. A file's last part carries the whole file's CRC32 on its `=yend`
// line, so it is offered only once every other part of the file has its CRC
// recorded. A posted article is checked with STAT once the check delay has
// passed, and counts as delivered only when the check finds it; a job that
// does not check counts it delivered at its 240. A thread with no part to
// post takes the checks that are due.
//
// A job that saves checkpoints hands its sink, at a bounded rate, which
// parts are delivered, which went out under an id other than their first,
// and a mark: no part at or past it, counting the job's parts file by file,
// has been offered. A part is offered only below the mark the sink last
// saw, and a part is posted under a new id only once the sink has seen it.
// A run that starts from a checkpoint posts no delivered part again: it
// reads each to recompute its hashes and article size, and asks the server
// with STAT about each part below the mark that was not delivered, posting
// only the ones it does not hold.
//
// A file can instead be streamed: its parts arrive once, in order, from a
// producer on a thread of its own, which runs at most a part per lane ahead
// of the next part offered. Each streamed part's raw bytes are held from its
// arrival until it is delivered with its hashes recorded, so a repost reads
// them again; see `held`.

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use blake3_scryer_media::Piece;
use thiserror::Error;
use weaver_nntp::pool::ServerId;
use weaver_nntp::post_article::{
    MAX_LINE_LENGTH, MIN_LINE_LENGTH, PostArticleError, PostHeaders, PostPart, write_head,
    write_tail,
};
use weaver_nntp::{BlockingPostLane, NntpError, PostDisposition, PostFailure, PostPoint, Posted};
use weaver_nzb::{
    Nzb, NzbCheckFault, NzbError, NzbFile, NzbMeta, NzbSegment, PostedFile, PostedManifest,
    PostedPart, check_posted_nzb, file_hash_tags, write_nzb,
};
use weaver_yenc::crc::Crc32;
use weaver_yenc::{BodyEncoder, crc32_combine};

use crate::buffer::{OverBudget, PostingBuffer, Reservation};
use crate::cancel::{PostCancel, StopSignal};
use crate::clock::Clock;
use crate::collector::{CollectorError, FileHashCollector};
use crate::delivered::DeliveredParts;
use crate::geometry::{DEFAULT_ARTICLE_BYTES, FileParts, GeometryError};
use crate::holds::{LaneHolds, PostHold, PostHoldCode};
use crate::identity::{FileRef, IdentityPlan};
use crate::lanes::{NoLane, PostingLanes};
use crate::walk::open_walked;

mod held;

use held::{Held, PartReader, ScratchSpan, Streams};

// Bytes of a file read, hashed, encoded and sent at a time.
pub const READ_CHUNK_BYTES: usize = 64 * 1024;

// The yEnc line length articles are encoded at.
pub const DEFAULT_LINE_LENGTH: usize = 128;

// How long after a post its article is first checked.
pub const DEFAULT_CHECK_DELAY: Duration = Duration::from_secs(5);

// Room past a chunk's encoding for the end of a body and its `=yend` line.
const TAIL_BYTES: usize = 256;

// Most due checks sent on a lane together, as one pipelined batch.
const CHECK_BATCH: usize = 64;

// How far past the next part in order a checkpoint moves the mark.
pub const DEFAULT_CHECKPOINT_WINDOW: u32 = 1024;

// The most often a checkpoint is saved for deliveries alone.
pub const DEFAULT_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(30);

// How long a server's new lanes wait after its first connection fault in a
// row. Each fault after it doubles the wait, up to `REDIAL_CAP`.
pub const REDIAL_FIRST: Duration = Duration::from_secs(1);
pub const REDIAL_CAP: Duration = Duration::from_secs(60);

// A connection fault this soon after the server's last counted one counts
// with it: lanes that drop together move the wait once.
pub const FAULT_MERGE_WINDOW: Duration = Duration::from_secs(1);

// A server with connection faults that has accepted no article for this
// long, counted from the last it accepted or else from its first fault,
// holds the job's waiting lanes with `PostHoldCode::ServerUnreachable`.
pub const UNREACHABLE_AFTER: Duration = Duration::from_secs(5 * 60);

// Connections lost after some of an article's body was sent, under one
// Message-ID, before the article goes out under its next one.
pub const BODY_DROPS_PER_ID: u32 = 5;

// New Message-IDs an article is given for lost connections before it fails
// with `PartFailure::ConnectionDrops`.
pub const BODY_DROP_REPOSTS: u32 = 3;

// Where a job stood when it was last saved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostCheckpoint {
    // Parts are counted over the job's files in order. No part at or past
    // the mark has been offered.
    pub mark: u64,
    pub files: Vec<FileCheckpoint>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileCheckpoint {
    pub delivered: DeliveredParts,
    // By part: each part whose id is not its first try's.
    pub exceptions: Vec<PartException>,
    // When a server first accepted one of the file's articles, in Unix
    // seconds: the file's NZB date.
    pub first_accepted: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartException {
    // 0-based.
    pub part: u32,
    // The try whose seed-derived id the part goes out under.
    pub attempt: u32,
    // The id the server filed the part under, when it named its own.
    pub server_id: Option<String>,
}

// Saves a checkpoint, or says why it could not.
pub type CheckpointSink<'a> = dyn Fn(PostCheckpoint) -> Result<(), String> + Sync + 'a;

// Failed saves in a row that stop a job.
pub const MAX_SAVE_FAILURES: u32 = 3;

// What a run starts from, and where it saves.
#[derive(Clone, Copy)]
pub struct PostResume<'a> {
    pub prior: Option<&'a PostCheckpoint>,
    // Saves a checkpoint. A save that fails counts as not made: the mark
    // stays, reposts stay held, and the save is tried again at the next
    // save window. `MAX_SAVE_FAILURES` failures in a row stop the job with
    // `PostJobError::StateSaveFailed`.
    pub sink: Option<&'a CheckpointSink<'a>>,
    // A save moves the mark this many parts past the next part in order,
    // and is made again once half of them are taken.
    pub window: u32,
    // With deliveries not yet saved, a save at least this often.
    pub interval: Duration,
}

impl PostResume<'_> {
    pub const NONE: PostResume<'static> = PostResume {
        prior: None,
        sink: None,
        window: DEFAULT_CHECKPOINT_WINDOW,
        interval: DEFAULT_CHECKPOINT_INTERVAL,
    };
}

// One file to post: where it is read from, the name it is posted under, and
// its size, which must still be its size on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostFile {
    pub path: PathBuf,
    pub name: String,
    pub size: u64,
}

// Where a file's parts are read from.
pub enum PartSource {
    // From the file at its path, at each part's offsets, as often as a part
    // is needed. Nothing is held.
    Reread,
    // Once, in order, from a producer that gives exactly the file's size in
    // bytes. Each part is held until it passes. The file's path is not read.
    Stream(Box<dyn Read + Send>),
}

// Where streamed parts the posting buffer has no room for are held.
pub struct ScratchPlan<'a> {
    // The job's staging folder.
    pub dir: PathBuf,
    // A scratch file takes parts until the next would pass this; at least
    // one article.
    pub roll_bytes: u64,
    // The disk booked for scratch: as many scratch files as fit in it are
    // in use at once, at least one. With none free, the producer waits for
    // checks to let one go.
    pub booked_bytes: u64,
    // Told each scratch file's path before its first byte is written.
    pub made: Option<&'a (dyn Fn(&Path) + Sync)>,
}

// How often an article is tried before the job fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PostLimits {
    // A 441 is tried again this many times under the same Message-ID.
    pub rejected_retries: u32,
    // Then the article is posted this many times under a new Message-ID.
    pub rejected_reposts: u32,
    // Checks before a posted article counts as missing.
    pub check_tries: u32,
    // The wait between checks.
    pub recheck_delay: Duration,
    // A missing article is posted this many times under a new Message-ID.
    pub missing_reposts: u32,
    // An article is sent again under its id this many times after a server
    // answer: a reply that asks for it again, or a check that does not find
    // it after its reply was lost. A check is taken again as often after an
    // answer that is not its findings. A connection lost before any of the
    // article's body was sent, or under a check, counts against no article;
    // the server's new lanes back off instead. One lost after some of the
    // body was sent counts against `BODY_DROPS_PER_ID` and
    // `BODY_DROP_REPOSTS`, not here.
    pub resends: u32,
    // With no lane to be had, a thread asks again after this long, or as
    // soon as another thread gives one back.
    pub busy_retry: Duration,
}

impl PostLimits {
    // The last try an article may go out under: one new id for each repost
    // a rejection, a miss or lost connections allow.
    pub fn max_attempt(&self) -> u32 {
        self.rejected_reposts
            .saturating_add(self.missing_reposts)
            .saturating_add(BODY_DROP_REPOSTS)
    }
}

impl Default for PostLimits {
    fn default() -> Self {
        Self {
            rejected_retries: 1,
            rejected_reposts: 1,
            check_tries: 2,
            recheck_delay: Duration::from_secs(30),
            missing_reposts: 1,
            resends: 5,
            busy_retry: Duration::from_secs(15),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PostJob {
    pub files: Vec<PostFile>,
    pub article_bytes: u64,
    pub line_length: usize,
    // Message-IDs, subjects, names and From, from the job's seed.
    pub identity: IdentityPlan,
    pub groups: Vec<String>,
    // The NZB's `title` head meta.
    pub title: Option<String>,
    // The `Date` of every article. A file's NZB date is when a server first
    // accepted one of its articles, on the run's clock.
    pub date_unix: u64,
    pub lane_count: usize,
    // Check every posted article with STAT before it counts as delivered.
    // Without checks a part is delivered when its 240 arrives, and a lost
    // reply is sent again rather than asked about.
    pub check: bool,
    pub check_delay: Duration,
    pub limits: PostLimits,
}

impl PostJob {
    pub fn new(
        files: Vec<PostFile>,
        identity: IdentityPlan,
        groups: Vec<String>,
        date_unix: u64,
        lane_count: usize,
    ) -> Self {
        Self {
            files,
            article_bytes: DEFAULT_ARTICLE_BYTES,
            line_length: DEFAULT_LINE_LENGTH,
            identity,
            groups,
            title: None,
            date_unix,
            lane_count,
            check: true,
            check_delay: DEFAULT_CHECK_DELAY,
            limits: PostLimits::default(),
        }
    }
}

// A running job's counts, read by whoever watches it.
#[derive(Debug, Default)]
pub struct PostProgress {
    pub parts_posted: AtomicU64,
    pub parts_delivered: AtomicU64,
    pub bytes_posted: AtomicU64,
    // Tries of an article that did not deliver it: a refusal (441), a send
    // or reply lost with its connection, or a check that did not find it.
    pub failures: AtomicU64,
    // Posts of a part under a Message-ID after its first.
    pub reposts: AtomicU64,
    // Articles a check found, earlier runs included.
    pub checked: AtomicU64,
    // Every article is sent and checks remain.
    pub checking: AtomicBool,
    // What holds the job's lanes, while something does.
    pub holds: LaneHolds,
    // Raw bytes of streamed parts held in the posting buffer until they
    // pass.
    pub held_bytes: AtomicU64,
    // Bytes of streamed parts in scratch files not yet deleted.
    pub scratch_bytes: AtomicU64,
}

// One posted file: per part, the Message-ID the check found and the bytes
// of the article; and the whole file's hashes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveredFile {
    pub name: String,
    pub message_ids: Vec<String>,
    pub encoded_bytes: Vec<u32>,
    pub crc32: u32,
    pub blake3: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostedJob {
    pub files: Vec<DeliveredFile>,
    pub nzb: Vec<u8>,
}

// Why an article was given up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartFailure {
    // The server refused it (441) every time it was tried.
    Rejected(String),
    // Checks never found it.
    Missing,
    // Its connection failed under it every time it was sent.
    Resends(String),
    // The connection failed under its check every time it was checked.
    Unchecked(String),
    // The connection was lost after some of its body was sent
    // `BODY_DROPS_PER_ID` times under each of its Message-IDs, the last of
    // `BODY_DROP_REPOSTS` new ones included.
    ConnectionDrops(String),
}

#[derive(Debug, Error)]
pub enum PostJobError {
    #[error("the job has no file")]
    NoFiles,
    #[error("the job has no lane")]
    NoLanes,
    #[error("line length {0} is outside {MIN_LINE_LENGTH}..={MAX_LINE_LENGTH}")]
    LineLength(usize),
    #[error("{name}: {source}")]
    Geometry { name: String, source: GeometryError },
    #[error("{name}: {source}")]
    Open {
        name: String,
        source: std::io::Error,
    },
    #[error("{name} is {found} bytes on disk, not {expected}")]
    SizeChanged {
        name: String,
        expected: u64,
        found: u64,
    },
    #[error("reading {name}: {source}")]
    Read {
        name: String,
        source: std::io::Error,
    },
    #[error("part {part} of {name}: {source}")]
    Article {
        name: String,
        part: u32,
        source: PostArticleError,
    },
    #[error(transparent)]
    Buffer(OverBudget),
    #[error("the server stopped the job ({disposition:?}): {message}")]
    Stopped {
        disposition: PostDisposition,
        message: String,
    },
    #[error("part {part} of {name} was not delivered: {why:?}")]
    PartFailed {
        name: String,
        part: u32,
        why: PartFailure,
    },
    #[error("{name}: {source}")]
    Hashes {
        name: String,
        source: CollectorError,
    },
    #[error("cancelled")]
    Cancelled,
    #[error("the NZB could not be written: {0}")]
    NzbUnwritable(NzbError),
    #[error("the written NZB does not describe the post: {} faults", .0.len())]
    NzbFaults(Vec<NzbCheckFault>),
    #[error("the checkpoint does not fit the job: {0}")]
    Checkpoint(String),
    #[error("the part sources do not fit the job: {0}")]
    Sources(String),
    #[error("scratch: {0}")]
    Scratch(std::io::Error),
    #[error("the job's state could not be saved: {0}")]
    StateSaveFailed(String),
}

// The bytes one lane's scratch takes from the posting buffer: one chunk read
// from disk and the most a chunk's encoding, with the end of its article,
// can take. A line length an article may not have is refused: past
// `MAX_LINE_LENGTH` an escape at a line's end could carry it over 998 octets.
pub fn lane_scratch_bytes(line_length: usize) -> Result<u64, PostJobError> {
    if !(MIN_LINE_LENGTH..=MAX_LINE_LENGTH).contains(&line_length) {
        return Err(PostJobError::LineLength(line_length));
    }
    let encoder =
        BodyEncoder::new(line_length).map_err(|_| PostJobError::LineLength(line_length))?;
    Ok((READ_CHUNK_BYTES + output_bytes(&encoder)) as u64)
}

fn output_bytes(encoder: &BodyEncoder) -> usize {
    encoder.max_output(READ_CHUNK_BYTES) + TAIL_BYTES
}

// Post `job`'s files on lanes from `lanes`, and write their NZB. The NZB is
// returned only when `check_posted_nzb` finds no fault in it. A cancel ends
// every wait at once; an article being sent is finished and recorded, and
// nothing new starts. An article whose write waits for its egress's upload
// rate is cut there instead: its lane is dropped, and it is not recorded.
//
// The lanes' scratch is reserved from `buffer` here, as one reservation: at
// least one lane's worth, waited for, and as many more of the job's lanes as
// fit now. Only the lanes that fit are started.
pub fn post_files<L: PostingLanes, C: Clock>(
    job: &PostJob,
    lanes: &L,
    clock: &C,
    buffer: &PostingBuffer,
    progress: &PostProgress,
    cancel: &PostCancel,
) -> Result<PostedJob, PostJobError> {
    post_files_resumable(
        job,
        lanes,
        clock,
        buffer,
        progress,
        cancel,
        PostResume::NONE,
    )
}

// `post_files`, starting from `resume.prior` and saving to `resume.sink`.
pub fn post_files_resumable<L: PostingLanes, C: Clock>(
    job: &PostJob,
    lanes: &L,
    clock: &C,
    buffer: &PostingBuffer,
    progress: &PostProgress,
    cancel: &PostCancel,
    resume: PostResume<'_>,
) -> Result<PostedJob, PostJobError> {
    post_files_sourced(
        job,
        lanes,
        clock,
        buffer,
        progress,
        cancel,
        resume,
        Vec::new(),
        None,
    )
}

// `post_files_resumable`, with each file's parts read from its source in
// `sources`, one per file; with none given, every file is read again from
// disk. A job with a streamed file needs `scratch`; scratch files an earlier
// run left in its folder are deleted first, and every scratch file the run
// makes is deleted when it ends, whatever the end.
#[expect(
    clippy::too_many_arguments,
    reason = "the job's run takes each shared part on its own"
)]
pub fn post_files_sourced<L: PostingLanes, C: Clock>(
    job: &PostJob,
    lanes: &L,
    clock: &C,
    buffer: &PostingBuffer,
    progress: &PostProgress,
    cancel: &PostCancel,
    resume: PostResume<'_>,
    sources: Vec<PartSource>,
    scratch_plan: Option<ScratchPlan<'_>>,
) -> Result<PostedJob, PostJobError> {
    if job.files.is_empty() {
        return Err(PostJobError::NoFiles);
    }
    if job.lane_count == 0 {
        return Err(PostJobError::NoLanes);
    }
    let scratch = lane_scratch_bytes(job.line_length)?;
    if scratch > buffer.budget() {
        return Err(PostJobError::Buffer(OverBudget {
            asked: scratch,
            budget: buffer.budget(),
        }));
    }
    if !sources.is_empty() && sources.len() != job.files.len() {
        return Err(PostJobError::Sources(format!(
            "{} sources for {} files",
            sources.len(),
            job.files.len()
        )));
    }
    let mut streamed = vec![false; job.files.len()];
    let mut producers: Vec<(u32, Box<dyn Read + Send>)> = Vec::new();
    for (index, source) in sources.into_iter().enumerate() {
        if let PartSource::Stream(reader) = source {
            streamed[index] = true;
            producers.push((index as u32, reader));
        }
    }
    if !producers.is_empty() {
        let Some(plan) = &scratch_plan else {
            return Err(PostJobError::Sources(
                "a streamed file needs a scratch plan".into(),
            ));
        };
        if plan.roll_bytes < job.article_bytes || plan.booked_bytes < plan.roll_bytes {
            return Err(PostJobError::Sources(format!(
                "a scratch file of {} bytes in a booking of {} does not hold an article of {}",
                plan.roll_bytes, plan.booked_bytes, job.article_bytes
            )));
        }
        held::clear_leftovers(&plan.dir).map_err(PostJobError::Scratch)?;
    }
    let mut files = Vec::with_capacity(job.files.len());
    let mut starts = Vec::with_capacity(job.files.len());
    let mut total = 0u64;
    for (file, &streamed) in job.files.iter().zip(&streamed) {
        let parts = FileParts::new(file.size, job.article_bytes).map_err(|source| {
            PostJobError::Geometry {
                name: file.name.clone(),
                source,
            }
        })?;
        if !streamed {
            // Read only through the open handle, which `open_walked` checks;
            // a link here is refused before it is opened.
            let metadata =
                std::fs::symlink_metadata(&file.path).map_err(|source| PostJobError::Open {
                    name: file.name.clone(),
                    source,
                })?;
            if !metadata.file_type().is_file() {
                return Err(PostJobError::Open {
                    name: file.name.clone(),
                    source: std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "not a regular file",
                    ),
                });
            }
            let found = metadata.len();
            if found != file.size {
                return Err(PostJobError::SizeChanged {
                    name: file.name.clone(),
                    expected: file.size,
                    found,
                });
            }
        }
        starts.push(total);
        total += u64::from(parts.count());
        files.push(FileState::new(parts));
    }
    let (delivered, mark, checks_now) = match resume.prior {
        Some(prior) => apply_checkpoint(job, &mut files, &starts, total, prior)?,
        None => (0, 0, VecDeque::new()),
    };
    progress
        .parts_delivered
        .fetch_add(delivered, Ordering::AcqRel);
    // A job's settings do not change between runs: with checks on, a part
    // an earlier run delivered was found by a check.
    if job.check {
        progress.checked.fetch_add(delivered, Ordering::AcqRel);
    }
    let unchecked = checks_now.len() as u64;
    let saves = resume.sink.is_some();

    let signal = Arc::new(StopSignal::new());
    let shared = Arc::new(Shared {
        state: Mutex::new(State {
            next_file: 0,
            next_part: 0,
            ready: VecDeque::new(),
            checks_now,
            checks: VecDeque::new(),
            rechecks: VecDeque::new(),
            files,
            starts,
            delivered,
            unchecked,
            hashed: 0,
            total,
            stop: None,
            signal: Arc::clone(&signal),
            lane_returns: 0,
            redials: Vec::new(),
            streams: Streams::new(&streamed),
            save: SaveState {
                enabled: saves,
                mark: if saves { mark } else { u64::MAX },
                window: u64::from(resume.window.max(2)),
                interval: resume.interval,
                saving: false,
                blocked: false,
                dirty: false,
                last: clock.now(),
                held: Vec::new(),
                failures: 0,
            },
        }),
        woken: Condvar::new(),
        signal,
    });
    let weak = Arc::downgrade(&shared);
    clock.on_move(Arc::new(move || {
        if let Some(shared) = weak.upgrade() {
            let _held = shared.lock();
            shared.woken.notify_all();
        }
    }));
    let weak = Arc::downgrade(&shared);
    let on_cancel = cancel.on_cancel(Arc::new(move || {
        if let Some(shared) = weak.upgrade() {
            let _held = shared.lock();
            shared.signal.stop();
            shared.woken.notify_all();
        }
    }));
    if cancel.is_cancelled() {
        shared.signal.stop();
    }

    let mut reservation = buffer.reserve(scratch).map_err(PostJobError::Buffer)?;
    let mut lane_count = 1;
    while lane_count < job.lane_count && reservation.try_grow(scratch) {
        lane_count += 1;
    }
    // Streamed parts held in the buffer, and the producer's one chunk.
    let producer_chunk = if producers.is_empty() {
        0
    } else {
        READ_CHUNK_BYTES as u64
    };
    let held = Mutex::new(
        buffer
            .reserve(producer_chunk)
            .map_err(PostJobError::Buffer)?,
    );
    let run = Run {
        job,
        lanes,
        clock,
        progress,
        cancel,
        sink: resume.sink,
        shared: &shared,
        output_capacity: (scratch as usize) - READ_CHUNK_BYTES,
        held: &held,
        hand_off: lane_count as u64,
        servers: lanes.servers(),
    };
    std::thread::scope(|scope| {
        if saves {
            scope.spawn(|| run.save_thread());
        }
        if let Some(plan) = scratch_plan.as_ref().filter(|_| !producers.is_empty()) {
            let run = &run;
            scope.spawn(move || run.produce(producers, plan));
        }
        for _ in 0..lane_count {
            scope.spawn(|| run.lane_thread());
        }
    });
    drop(reservation);
    drop(on_cancel);
    {
        // The job's own scratch files; a failure to delete one leaves it to
        // the staging list and to the next run's clean-up.
        let mut state = shared.lock();
        let _ = state.streams.clear();
        drop(state);
        drop(held);
        progress.held_bytes.store(0, Ordering::Release);
        progress.scratch_bytes.store(0, Ordering::Release);
    }

    let (stop, files, done) = {
        let mut state = shared.lock();
        (
            state.stop.take(),
            std::mem::take(&mut state.files),
            state.delivered == state.total && state.hashed == state.total,
        )
    };
    if let Some(stop) = stop {
        return Err(stop);
    }
    if !done {
        return Err(PostJobError::Cancelled);
    }
    finish_job(job, files)
}

// Take a checkpoint in: its delivered parts with their ids, the tries each
// part is on, and a STAT for each part below its mark it does not hold.
// Returns the parts delivered, the mark, and those checks.
fn apply_checkpoint(
    job: &PostJob,
    files: &mut [FileState],
    starts: &[u64],
    total: u64,
    prior: &PostCheckpoint,
) -> Result<(u64, u64, VecDeque<Check>), PostJobError> {
    if prior.files.len() != files.len() {
        return Err(PostJobError::Checkpoint(format!(
            "{} files, the job has {}",
            prior.files.len(),
            files.len()
        )));
    }
    if prior.mark > total {
        return Err(PostJobError::Checkpoint(format!(
            "mark {} past the job's {total} parts",
            prior.mark
        )));
    }
    let total_files = u32::try_from(job.files.len()).unwrap_or(u32::MAX);
    let mut delivered = 0u64;
    let mut checks = VecDeque::new();
    for (index, ((state, saved), posted)) in files
        .iter_mut()
        .zip(&prior.files)
        .zip(&job.files)
        .enumerate()
    {
        let count = state.parts.count();
        if saved.delivered.parts() != count {
            return Err(PostJobError::Checkpoint(format!(
                "{} has {count} parts, the checkpoint {}",
                posted.name,
                saved.delivered.parts()
            )));
        }
        for exception in &saved.exceptions {
            if exception.part >= count {
                return Err(PostJobError::Checkpoint(format!(
                    "part {} of {} is past its {count}",
                    exception.part + 1,
                    posted.name
                )));
            }
            if exception.attempt > job.limits.max_attempt() {
                return Err(PostJobError::Checkpoint(format!(
                    "part {} of {} is on try {}, past the job's reposts",
                    exception.part + 1,
                    posted.name,
                    exception.attempt
                )));
            }
            if exception.attempt > 0 {
                state.attempts.insert(exception.part, exception.attempt);
            }
            if let Some(id) = &exception.server_id {
                state.server_ids.insert(exception.part, id.clone());
            }
        }
        let reference = FileRef {
            index: index as u32,
            total_files,
            real_name: &posted.name,
            parts: count,
            file_size: posted.size,
        };
        let start = starts[index];
        for part in 0..count {
            let attempt = state.attempt(part);
            let id = || match state.server_ids.get(&part) {
                Some(id) => id.clone(),
                None => job.identity.article(&reference, part, attempt).message_id,
            };
            if saved.delivered.get(part) {
                state.message_ids[part as usize] = id();
                delivered += 1;
            } else if start + u64::from(part) < prior.mark {
                // Offered, perhaps: asked about before it is posted.
                checks.push_back(Check {
                    post: Post {
                        file: index as u32,
                        part,
                        attempt,
                        tries: Tries::default(),
                    },
                    kind: CheckKind::Resume,
                    message_id: id(),
                    encoded_bytes: 0,
                    try_number: 1,
                    due: Duration::ZERO,
                    lane_failures: 0,
                    rejection: None,
                });
                state.routed.set(part);
                if count > 1 && part + 1 == count {
                    state.last_awaiting = true;
                }
            }
        }
        state.delivered = saved.delivered.clone();
        state.first_accepted = saved.first_accepted;
    }
    Ok((delivered, prior.mark, checks))
}

// The delivered files, their NZB, and the check that it describes them.
fn finish_job(job: &PostJob, files: Vec<FileState>) -> Result<PostedJob, PostJobError> {
    let total_files = u32::try_from(job.files.len()).unwrap_or(u32::MAX);
    let mut delivered = Vec::with_capacity(files.len());
    // Each file's poster: the From of its first article.
    let mut posters = Vec::with_capacity(files.len());
    let mut dates = Vec::with_capacity(files.len());
    for (index, (file, state)) in job.files.iter().zip(files).enumerate() {
        dates.push(state.first_accepted.unwrap_or(job.date_unix));
        let reference = FileRef {
            index: u32::try_from(index).unwrap_or(u32::MAX),
            total_files,
            real_name: &file.name,
            parts: state.parts.count(),
            file_size: file.size,
        };
        posters.push(job.identity.article(&reference, 0, state.attempt(0)).from);
        let hashes = state
            .hashes
            .finish()
            .map_err(|source| PostJobError::Hashes {
                name: file.name.clone(),
                source,
            })?;
        delivered.push(DeliveredFile {
            name: file.name.clone(),
            message_ids: state.message_ids,
            encoded_bytes: state.encoded_bytes,
            crc32: hashes.crc32,
            blake3: hashes.blake3,
        });
    }

    let hash_entries: Vec<(&str, u32, [u8; 32])> = delivered
        .iter()
        .map(|file| (file.name.as_str(), file.crc32, file.blake3))
        .collect();
    let nzb = Nzb {
        meta: NzbMeta {
            title: job.title.clone(),
            tags: file_hash_tags(&hash_entries),
            ..NzbMeta::default()
        },
        files: job
            .files
            .iter()
            .zip(&delivered)
            .zip(posters.into_iter().zip(dates))
            .enumerate()
            .map(|(index, ((file, posted), (poster, date)))| {
                let reference = FileRef {
                    index: u32::try_from(index).unwrap_or(u32::MAX),
                    total_files,
                    real_name: &file.name,
                    parts: u32::try_from(posted.message_ids.len()).unwrap_or(u32::MAX),
                    file_size: file.size,
                };
                NzbFile {
                    poster,
                    subject: job.identity.nzb_subject(&reference),
                    date,
                    groups: job.groups.clone(),
                    segments: posted
                        .message_ids
                        .iter()
                        .zip(&posted.encoded_bytes)
                        .enumerate()
                        .map(|(part, (id, &bytes))| NzbSegment {
                            number: u32::try_from(part + 1).unwrap_or(u32::MAX),
                            bytes,
                            message_ids: vec![id.clone()],
                        })
                        .collect(),
                }
            })
            .collect(),
    };
    let manifest = PostedManifest {
        files: job
            .files
            .iter()
            .zip(&delivered)
            .map(|(file, posted)| PostedFile {
                name: file.name.clone(),
                size: file.size,
                article_size: job.article_bytes,
                crc32: posted.crc32,
                blake3: posted.blake3,
                parts: posted
                    .message_ids
                    .iter()
                    .zip(&posted.encoded_bytes)
                    .map(|(id, &encoded_bytes)| PostedPart::Delivered {
                        message_ids: vec![id.clone()],
                        encoded_bytes,
                    })
                    .collect(),
            })
            .collect(),
        groups: job.groups.clone(),
        password_in_nzb: None,
    };
    let bytes = write_nzb(&nzb).map_err(PostJobError::NzbUnwritable)?;
    let faults = check_posted_nzb(&bytes, &manifest);
    if !faults.is_empty() {
        return Err(PostJobError::NzbFaults(faults));
    }
    Ok(PostedJob {
        files: delivered,
        nzb: bytes,
    })
}

struct Shared {
    state: Mutex<State>,
    woken: Condvar,
    // Set on a cancel or a stop; ends a wait in the posting route's line.
    signal: Arc<StopSignal>,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

// How often a part has been tried, carried with it from try to try.
#[derive(Debug, Clone, Copy, Default)]
struct Tries {
    resends: u32,
    rejected: u32,
    rejected_reposts: u32,
    missing_reposts: u32,
    // Connections lost after some of the body was sent, under the part's
    // current id.
    body_drops: u32,
    // New ids the part was given for those.
    body_drop_reposts: u32,
    // The reply to a post under the part's current id was lost, so a 441
    // to it may be the server holding that post: asked with STAT first.
    reply_lost: bool,
}

// A part to post, under the Message-ID of `attempt`.
#[derive(Debug, Clone, Copy)]
struct Post {
    file: u32,
    part: u32,
    attempt: u32,
    tries: Tries,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CheckKind {
    // The check of a posted article, due a while after its post.
    Delivery,
    // The reply to a post was lost: is the article there before it is sent
    // again?
    BeforeResend,
    // A part below a checkpoint's mark, not delivered: was it posted before
    // the run stopped?
    Resume,
    // A post under an id whose earlier reply was lost was refused (441):
    // is the article there from the earlier post?
    AfterRejection,
}

#[derive(Debug, Clone)]
struct Check {
    post: Post,
    kind: CheckKind,
    message_id: String,
    encoded_bytes: u32,
    // 1-based check of the article.
    try_number: u32,
    due: Duration,
    // How often the lane failed under this check.
    lane_failures: u32,
    // For `AfterRejection`, the server's refusal.
    rejection: Option<String>,
}

struct FileState {
    parts: FileParts,
    hashes: FileHashCollector,
    // Parts whose CRC32 and pieces are recorded.
    hashed: DeliveredParts,
    // How many parts before the last have their CRC32 recorded.
    hashed_before_last: u32,
    delivered: DeliveredParts,
    message_ids: Vec<String>,
    encoded_bytes: Vec<u32>,
    // The try of each part past its first, and the id the server filed a
    // part under when it named its own: few, so kept by part.
    attempts: HashMap<u32, u32>,
    server_ids: HashMap<u32, String>,
    // Parts a checkpoint's STAT decides: never taken in order.
    routed: DeliveredParts,
    // The last part waits for its STAT.
    last_awaiting: bool,
    // The last part of several is queued.
    last_released: bool,
    // See `FileCheckpoint::first_accepted`.
    first_accepted: Option<u64>,
}

impl FileState {
    fn new(parts: FileParts) -> Self {
        let count = parts.count();
        Self {
            parts,
            hashes: FileHashCollector::new(parts),
            hashed: DeliveredParts::new(count),
            hashed_before_last: 0,
            delivered: DeliveredParts::new(count),
            message_ids: vec![String::new(); count as usize],
            encoded_bytes: vec![0; count as usize],
            attempts: HashMap::new(),
            server_ids: HashMap::new(),
            routed: DeliveredParts::new(count),
            last_awaiting: false,
            last_released: false,
            first_accepted: None,
        }
    }

    // A server accepted one of the file's articles at `at`, in Unix seconds.
    // Returns whether that is the file's first.
    fn accepted(&mut self, at: u64) -> bool {
        let first = self.first_accepted.is_none();
        if first {
            self.first_accepted = Some(at);
        }
        first
    }

    fn attempt(&self, part: u32) -> u32 {
        self.attempts.get(&part).copied().unwrap_or(0)
    }

    fn is_last_of_several(&self, part: u32) -> bool {
        let count = self.parts.count();
        count > 1 && part + 1 == count
    }

    fn checkpoint(&self) -> FileCheckpoint {
        let mut parts: Vec<u32> = self
            .attempts
            .keys()
            .chain(self.server_ids.keys())
            .copied()
            .collect();
        parts.sort_unstable();
        parts.dedup();
        FileCheckpoint {
            delivered: self.delivered.clone(),
            exceptions: parts
                .into_iter()
                .map(|part| PartException {
                    part,
                    attempt: self.attempt(part),
                    server_id: self.server_ids.get(&part).cloned(),
                })
                .collect(),
            first_accepted: self.first_accepted,
        }
    }
}

// Checkpoint saving.
struct SaveState {
    enabled: bool,
    // No part at or past this is offered; the sink has seen it.
    mark: u64,
    window: u64,
    interval: Duration,
    // A thread is handing a checkpoint to the sink.
    saving: bool,
    // A part waits for the mark to move.
    blocked: bool,
    // Deliveries or ids the sink has not seen.
    dirty: bool,
    // When the last checkpoint was taken.
    last: Duration,
    // Parts to post under a new id once the sink has seen it.
    held: Vec<Post>,
    // Saves failed in a row. After a failure the next save waits for the
    // interval from the last try.
    failures: u32,
}

// One server's connection faults in a row, and when its next new lane may be
// dialled.
#[derive(Debug, Clone, Copy, Default)]
struct Redial {
    faults: u32,
    not_before: Option<Duration>,
    // When the last fault that counted happened.
    last_counted: Option<Duration>,
    // When the first fault in the row happened.
    first_fault: Option<Duration>,
    // When the server last accepted an article; kept when the row ends.
    last_accepted: Option<Duration>,
}

impl Redial {
    // When the server's faults make it unreachable, if it has any.
    fn unreachable_at(&self) -> Option<Duration> {
        if self.faults == 0 {
            return None;
        }
        self.last_accepted
            .or(self.first_fault)
            .map(|since| since.saturating_add(UNREACHABLE_AFTER))
    }
}

// Whether `error` is the connection failing, not the server answering.
fn connection_fault(error: &NntpError) -> bool {
    matches!(
        error,
        NntpError::Route(_)
            | NntpError::Io(_)
            | NntpError::Tls(_)
            | NntpError::Timeout
            | NntpError::ConnectionClosed
            | NntpError::ServerDisconnectedMidBody
            | NntpError::TruncatedMultilineBody
            | NntpError::SoftTimeout(_)
    )
}

// The wait before a new lane after `faults` connection faults in a row.
fn redial_delay(faults: u32) -> Duration {
    let doublings = faults.saturating_sub(1).min(31);
    REDIAL_FIRST.saturating_mul(1 << doublings).min(REDIAL_CAP)
}

struct State {
    // The next part before a file's last to post, in file order.
    next_file: usize,
    next_part: u32,
    // Parts to post before the next one in order: tries again, and last
    // parts whose file's other parts all have their CRC32.
    ready: VecDeque<Post>,
    // Checks before a resend, taken at once.
    checks_now: VecDeque<Check>,
    // First checks and later ones, each in the order they fall due.
    checks: VecDeque<Check>,
    rechecks: VecDeque<Check>,
    files: Vec<FileState>,
    // Each file's first part, counted over the job.
    starts: Vec<u64>,
    delivered: u64,
    // Parts sent and not yet delivered that only a check can decide: those
    // a server took, and those a checkpoint's STAT is deciding.
    unchecked: u64,
    // Parts whose CRC32 and pieces are recorded.
    hashed: u64,
    total: u64,
    stop: Option<PostJobError>,
    // Set when the job stops, so a wait for a lane ends with it.
    signal: Arc<StopSignal>,
    // Bumped each time a thread gives a lane back or discards one.
    lane_returns: u64,
    // Each server's redial backoff, by its pool index.
    redials: Vec<Redial>,
    // Streamed files' parts: which have arrived, and where each is held.
    streams: Streams,
    save: SaveState,
}

impl State {
    fn finished(&self) -> bool {
        self.stop.is_some() || (self.delivered == self.total && self.hashed == self.total)
    }

    // Every part is sent and only checks remain.
    fn note_checking(&self, progress: &PostProgress) {
        let checking = self.unchecked > 0 && self.delivered + self.unchecked == self.total;
        progress.checking.store(checking, Ordering::Release);
    }

    fn ordinal(&self, post: &Post) -> u64 {
        self.starts[post.file as usize] + u64::from(post.part)
    }

    // A streamed part delivered with its hashes recorded has passed: its
    // held bytes are let go.
    fn passed(&mut self, file: u32, part: u32) {
        if !self.streams.streamed(file) {
            return;
        }
        let state = &self.files[file as usize];
        if !(state.delivered.get(part) && state.hashed.get(part)) {
            return;
        }
        let ordinal = self.starts[file as usize] + u64::from(part);
        if let Err(error) = self.streams.release(ordinal) {
            self.stop_with(PostJobError::Scratch(error));
        }
    }

    // The next part in order, counted over the job.
    fn frontier(&self) -> u64 {
        self.starts
            .get(self.next_file)
            .map_or(self.total, |start| start + u64::from(self.next_part))
    }

    fn save_due(&self, now: Duration) -> bool {
        let save = &self.save;
        save.enabled
            && !save.saving
            && self.stop.is_none()
            && (save.failures == 0 || now >= save.last.saturating_add(save.interval))
            && (!save.held.is_empty()
                || (save.mark < self.total
                    && (save.blocked || self.frontier() + save.window / 2 >= save.mark))
                || (save.dirty && now >= save.last.saturating_add(save.interval)))
    }

    // When a save for deliveries alone, or the try after a failed save,
    // falls due, if one is waiting.
    fn save_deadline(&self) -> Option<Duration> {
        let save = &self.save;
        (save.enabled && (save.dirty || save.failures > 0) && !save.saving)
            .then(|| save.last.saturating_add(save.interval))
    }

    // A checkpoint for the sink, its mark moved a window past the next part
    // in order, and the parts it lets go out under new ids.
    fn take_checkpoint(&mut self, now: Duration) -> (PostCheckpoint, Vec<Post>) {
        let mark = (self.frontier() + self.save.window)
            .min(self.total)
            .max(self.save.mark);
        self.save.saving = true;
        self.save.dirty = false;
        self.save.last = now;
        let checkpoint = PostCheckpoint {
            mark,
            files: self.files.iter().map(FileState::checkpoint).collect(),
        };
        (checkpoint, std::mem::take(&mut self.save.held))
    }

    // The sink has seen a checkpoint with `mark` and the tries of `held`.
    fn saved(&mut self, mark: u64, held: Vec<Post>) {
        self.save.saving = false;
        self.save.blocked = false;
        self.save.failures = 0;
        self.save.mark = self.save.mark.max(mark);
        for post in held.into_iter().rev() {
            self.ready.push_front(post);
        }
    }

    // The sink could not save a checkpoint: nothing it held counts as seen.
    // The mark stays, `held` waits for the next save, and what the save
    // carried is still to be saved. Too many failures in a row stop the job.
    fn save_failed(&mut self, held: Vec<Post>, error: String) {
        let save = &mut self.save;
        save.saving = false;
        save.dirty = true;
        save.failures += 1;
        let later = std::mem::replace(&mut save.held, held);
        save.held.extend(later);
        if save.failures >= MAX_SAVE_FAILURES {
            self.stop_with(PostJobError::StateSaveFailed(error));
        }
    }

    // `post` goes out again under its next id: at once, or when a job that
    // saves has saved that id.
    fn repost(&mut self, post: Post) {
        let file = &mut self.files[post.file as usize];
        file.attempts.insert(post.part, post.attempt);
        file.server_ids.remove(&post.part);
        if self.save.enabled {
            self.save.held.push(post);
        } else {
            self.ready.push_front(post);
        }
    }

    // Queue file `index`'s last part once every part before it has its
    // CRC32 and no STAT is deciding it.
    fn release_last(&mut self, index: usize) {
        let file = &mut self.files[index];
        let count = file.parts.count();
        if count > 1
            && !file.last_released
            && !file.last_awaiting
            && file.hashed_before_last == count - 1
        {
            file.last_released = true;
            let part = count - 1;
            let attempt = file.attempt(part);
            self.ready.push_back(Post {
                file: index as u32,
                part,
                attempt,
                tries: Tries::default(),
            });
        }
    }

    // A checkpoint's STAT answered for `check`'s part.
    fn settle_resume(&mut self, check: &Check, found: bool, progress: &PostProgress, at: u64) {
        let index = check.post.file as usize;
        let last = self.files[index].is_last_of_several(check.post.part);
        if last {
            self.files[index].last_awaiting = false;
        }
        self.unchecked = self.unchecked.saturating_sub(1);
        if found {
            if self.deliver(check, progress, at) {
                progress.checked.fetch_add(1, Ordering::AcqRel);
            }
        } else if !last {
            self.ready.push_back(check.post);
        }
        if last {
            self.release_last(index);
        }
    }

    fn stop_with(&mut self, error: PostJobError) {
        if self.stop.is_none() {
            self.stop = Some(error);
        }
        self.signal.stop();
    }

    fn redial(&self, server: ServerId) -> Redial {
        self.redials.get(server.0).copied().unwrap_or_default()
    }

    fn redial_mut(&mut self, server: ServerId) -> &mut Redial {
        if self.redials.len() <= server.0 {
            self.redials.resize(server.0 + 1, Redial::default());
        }
        &mut self.redials[server.0]
    }

    // A connection to `server` failed at `now`: its next new lane waits. A
    // fault within `FAULT_MERGE_WINDOW` of the last counted one changes
    // nothing.
    fn connection_faulted(&mut self, server: ServerId, now: Duration) {
        let redial = self.redial_mut(server);
        if redial
            .last_counted
            .is_some_and(|last| now < last.saturating_add(FAULT_MERGE_WINDOW))
        {
            return;
        }
        redial.faults = redial.faults.saturating_add(1);
        redial.not_before = Some(now.saturating_add(redial_delay(redial.faults)));
        redial.last_counted = Some(now);
        redial.first_fault.get_or_insert(now);
    }

    // `server` accepted an article or answered a check: its backoff ends.
    fn server_answered(&mut self, server: ServerId) {
        if let Some(redial) = self.redials.get_mut(server.0) {
            *redial = Redial {
                last_accepted: redial.last_accepted,
                ..Redial::default()
            };
        }
    }

    // `server` accepted an article at `now`.
    fn server_accepted(&mut self, server: ServerId, now: Duration) {
        self.server_answered(server);
        self.redial_mut(server).last_accepted = Some(now);
    }

    // When a lane that waits for `servers` at `now` is held as unreachable:
    // the first time one of the servers it waits on is. See `redial_wait`.
    fn unreachable_at(&self, servers: &[ServerId], now: Duration) -> Option<Duration> {
        let waited = |redial: &Redial| redial.not_before.is_some_and(|at| at > now);
        if servers.is_empty() {
            return self
                .redials
                .iter()
                .filter(|redial| waited(redial))
                .filter_map(Redial::unreachable_at)
                .min();
        }
        servers
            .iter()
            .map(|&server| self.redial(server))
            .filter(waited)
            .filter_map(|redial| redial.unreachable_at())
            .min()
    }

    // A connection was lost after some of `post`'s body was sent: it goes
    // again under its id, under its next id after `BODY_DROPS_PER_ID` such
    // losses, and fails once `BODY_DROP_REPOSTS` new ids have had as many.
    fn body_dropped(
        &mut self,
        job: &PostJob,
        mut post: Post,
        error: String,
        progress: &PostProgress,
    ) {
        post.tries.body_drops += 1;
        if post.tries.body_drops < BODY_DROPS_PER_ID {
            self.ready.push_front(post);
            return;
        }
        match next_attempt(job, &post) {
            Some(attempt) if post.tries.body_drop_reposts < BODY_DROP_REPOSTS => {
                post.tries.body_drop_reposts += 1;
                post.tries.body_drops = 0;
                post.attempt = attempt;
                post.tries.reply_lost = false;
                progress.reposts.fetch_add(1, Ordering::AcqRel);
                self.repost(post);
            }
            _ => self.fail(job, post, PartFailure::ConnectionDrops(error)),
        }
    }

    fn backing_off(&self, server: ServerId, now: Duration) -> bool {
        self.redial(server).not_before.is_some_and(|at| at > now)
    }

    // Until when a new lane waits at `now`, if it does. With `servers`
    // named, it waits only while every one of them is backing off, until the
    // first of them may be dialled; with none named, while any server is,
    // until the last may be.
    fn redial_wait(&self, servers: &[ServerId], now: Duration) -> Option<Duration> {
        if servers.is_empty() {
            return self
                .redials
                .iter()
                .filter_map(|redial| redial.not_before.filter(|&at| at > now))
                .max();
        }
        let mut soonest: Option<Duration> = None;
        for &server in servers {
            let at = self.redial(server).not_before.filter(|&at| at > now)?;
            soonest = Some(soonest.map_or(at, |soonest| soonest.min(at)));
        }
        soonest
    }

    // The next part to post: a part waiting to be tried again or released,
    // or else the next part in file order. A file's last part is never
    // taken in order; it is released once its file's other parts have their
    // CRC32, except in a file of one part, which is taken at once.
    //
    // A part at or past the saved mark waits for a save to move it. A
    // streamed part that has not arrived waits for it, the parts after it
    // in order with it.
    fn take_post(&mut self) -> Option<Post> {
        while let Some(post) = self.ready.front() {
            if !self.streams.available(post.file, post.part) {
                let post = self.ready.pop_front().expect("at the front");
                let ordinal = self.ordinal(&post);
                self.streams.wait(ordinal, post);
                continue;
            }
            if self.ordinal(post) >= self.save.mark {
                self.save.blocked = true;
                return None;
            }
            return self.ready.pop_front();
        }
        while let Some(file) = self.files.get(self.next_file) {
            let count = file.parts.count();
            let in_order = if count == 1 { 1 } else { count - 1 };
            if self.next_part < in_order {
                let part = self.next_part;
                if file.routed.get(part) {
                    self.next_part += 1;
                    continue;
                }
                if !self.streams.available(self.next_file as u32, part) {
                    return None;
                }
                if self.starts[self.next_file] + u64::from(part) >= self.save.mark {
                    self.save.blocked = true;
                    return None;
                }
                let post = Post {
                    file: self.next_file as u32,
                    part,
                    attempt: file.attempt(part),
                    tries: Tries::default(),
                };
                self.next_part += 1;
                return Some(post);
            }
            self.next_file += 1;
            self.next_part = 0;
        }
        None
    }

    // Checks to send now: checks before a resend first, then those due.
    fn take_checks(&mut self, now: Duration) -> Vec<Check> {
        let mut taken = Vec::new();
        while taken.len() < CHECK_BATCH {
            let next = if !self.checks_now.is_empty() {
                self.checks_now.pop_front()
            } else if self.checks.front().is_some_and(|check| check.due <= now) {
                self.checks.pop_front()
            } else if self.rechecks.front().is_some_and(|check| check.due <= now) {
                self.rechecks.pop_front()
            } else {
                None
            };
            match next {
                Some(check) => taken.push(check),
                None => break,
            }
        }
        taken
    }

    fn next_due(&self) -> Option<Duration> {
        let first = self.checks.front().map(|check| check.due);
        let later = self.rechecks.front().map(|check| check.due);
        match (first, later) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    // A part delivered without being read whole in this run is queued to be
    // read for its hashes and article size; a last part of several is
    // queued by its release. A file with no acceptance on record, its
    // article accepted in a run that did not save it, takes `at`.
    // Returns whether the part was not delivered before.
    fn deliver(&mut self, check: &Check, progress: &PostProgress, at: u64) -> bool {
        let part = check.post.part;
        let file = &mut self.files[check.post.file as usize];
        if file.accepted(at) {
            self.save.dirty = true;
        }
        if file.delivered.set(part) {
            file.message_ids[part as usize] = check.message_id.clone();
            file.encoded_bytes[part as usize] = check.encoded_bytes;
            let read =
                !file.hashed.get(part) && (!file.is_last_of_several(part) || file.last_released);
            self.delivered += 1;
            self.save.dirty = true;
            progress.parts_delivered.fetch_add(1, Ordering::AcqRel);
            if read {
                self.ready.push_back(Post {
                    tries: Tries::default(),
                    ..check.post
                });
            }
            self.passed(check.post.file, part);
            return true;
        }
        false
    }

    fn fail(&mut self, job: &PostJob, post: Post, why: PartFailure) {
        self.stop_with(PostJobError::PartFailed {
            name: job.files[post.file as usize].name.clone(),
            part: post.part + 1,
            why,
        });
    }

    // The server refused `post` (441): tried again under the same id, then
    // under new ids, as the limits allow, else the part fails.
    fn rejected(&mut self, job: &PostJob, mut post: Post, error: String, progress: &PostProgress) {
        if post.tries.rejected < job.limits.rejected_retries {
            post.tries.rejected += 1;
            self.ready.push_front(post);
            return;
        }
        match next_attempt(job, &post) {
            Some(attempt) if post.tries.rejected_reposts < job.limits.rejected_reposts => {
                post.tries.rejected_reposts += 1;
                post.attempt = attempt;
                post.tries.reply_lost = false;
                progress.reposts.fetch_add(1, Ordering::AcqRel);
                self.repost(post);
            }
            _ => self.fail(job, post, PartFailure::Rejected(error)),
        }
    }

    // Send `post` again under the same Message-ID, if its resends allow.
    fn resend(&mut self, job: &PostJob, mut post: Post, error: String) {
        post.tries.resends += 1;
        if post.tries.resends > job.limits.resends {
            self.fail(job, post, PartFailure::Resends(error));
        } else {
            self.ready.push_front(post);
        }
    }
}

// What a thread does next.
enum Work {
    Post {
        post: Post,
        parts: FileParts,
        // Record the part's CRC32 and pieces as it is read.
        hash: bool,
        // For a last part of several, the CRC32 of the parts before it.
        before_last: Option<u32>,
        // A streamed part's bytes.
        held: Option<Held>,
    },
    // Read a delivered part for its hashes and article size; nothing is
    // sent.
    Measure {
        post: Post,
        parts: FileParts,
        before_last: Option<u32>,
        held: Option<Held>,
    },
    Checks(Vec<Check>),
    Exit,
}

// Why a thread has no lane for its work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NoLaneNow {
    // The job is stopped.
    Stopped,
    // Wait for a lane to come back, or for the retry time.
    Busy,
    // The posting route has no leg up: wait for one, held.
    RouteDown,
    // Ask again at once.
    Again,
    // Every server a lane may come from is backing off after connection
    // faults: wait until one may be dialled.
    BackingOff,
}

// What came of one offer of a part.
enum Sent {
    // The article went out, and this is the server's answer.
    Answered {
        message_id: String,
        encoded_bytes: u32,
        // The lane took at least one write of the article's body.
        body_sent: bool,
        result: Result<Posted, PostFailure>,
    },
    // The article was read and encoded without a lane: its size.
    Measured {
        encoded_bytes: u32,
    },
    // The job cannot go on: a read or the article's own values failed.
    Stopped(PostJobError),
}

// Why an article stopped part way.
enum Halt {
    // Sending it failed.
    Failed(PostFailure),
    // The job cannot go on.
    Stopped(PostJobError),
}

struct Run<'a, 'b, L, C> {
    job: &'a PostJob,
    lanes: &'a L,
    clock: &'a C,
    progress: &'a PostProgress,
    cancel: &'a PostCancel,
    sink: Option<&'a CheckpointSink<'a>>,
    shared: &'a Shared,
    // The encoded output a lane's scratch has room for.
    output_capacity: usize,
    // The buffer bytes streamed parts are held in.
    held: &'a Mutex<Reservation<'b>>,
    // How many parts the producer may run ahead of the next one offered.
    hand_off: u64,
    // The servers lanes come from, when the lanes name them.
    servers: Vec<ServerId>,
}

// One lane thread's buffers, allocated once and used for every part.
struct Scratch {
    input: Vec<u8>,
    output: Vec<u8>,
    // The BLAKE3 pieces of the part being read, drained when recorded.
    pieces: Vec<Piece>,
    // The file last read, kept open for its next part.
    open: Option<(u32, File)>,
}

impl<L: PostingLanes, C: Clock> Run<'_, '_, L, C> {
    fn lane_thread(&self) {
        let mut scratch = Scratch {
            input: vec![0; READ_CHUNK_BYTES],
            output: Vec::with_capacity(self.output_capacity),
            pieces: Vec::with_capacity(
                (self.job.article_bytes / READ_CHUNK_BYTES as u64) as usize + 1,
            ),
            open: None,
        };
        let mut lane: Option<BlockingPostLane> = None;
        loop {
            match self.next_work() {
                Work::Exit => break,
                Work::Post {
                    post,
                    parts,
                    hash,
                    before_last,
                    held: held_bytes,
                } => {
                    let lane_held = match self.ensure_lane(&mut lane) {
                        Ok(held) => held,
                        Err(none) => {
                            // Handed back first, so a thread with a lane
                            // takes it while this one waits.
                            self.shared.lock().ready.push_front(post);
                            self.shared.woken.notify_all();
                            self.after_no_lane(none);
                            continue;
                        }
                    };
                    let server = lane_held.server_id();
                    if !self.admit_upload(lane_held) {
                        // The job stopped while the lane was held.
                        self.shared.lock().ready.push_front(post);
                        self.shared.woken.notify_all();
                        continue;
                    }
                    let sent = {
                        let _sending = self.progress.holds.sending();
                        let article = PartWork {
                            post,
                            parts,
                            hash,
                            before_last,
                            held: held_bytes.as_ref(),
                        };
                        self.send_part(Some(lane_held), &mut scratch, article)
                    };
                    self.settle_post(&mut lane, server, post, sent);
                }
                Work::Measure {
                    post,
                    parts,
                    before_last,
                    held,
                } => {
                    let article = PartWork {
                        post,
                        parts,
                        hash: true,
                        before_last,
                        held: held.as_ref(),
                    };
                    let sent = self.send_part(None, &mut scratch, article);
                    let mut state = self.shared.lock();
                    match sent {
                        Sent::Measured { encoded_bytes } => {
                            state.files[post.file as usize].encoded_bytes[post.part as usize] =
                                encoded_bytes;
                        }
                        Sent::Stopped(error) => state.stop_with(error),
                        Sent::Answered { .. } => unreachable!("nothing was sent"),
                    }
                    drop(state);
                    self.shared.woken.notify_all();
                }
                Work::Checks(checks) => {
                    let held = match self.ensure_lane(&mut lane) {
                        Ok(held) => held,
                        Err(none) => {
                            let mut state = self.shared.lock();
                            for check in checks.into_iter().rev() {
                                state.checks_now.push_front(check);
                            }
                            drop(state);
                            self.shared.woken.notify_all();
                            self.after_no_lane(none);
                            continue;
                        }
                    };
                    let ids: Vec<String> = checks
                        .iter()
                        .map(|check| check.message_id.clone())
                        .collect();
                    let server = held.server_id();
                    match held.check_posted(&ids) {
                        Ok(found) => self.settle_checks(server, checks, &found),
                        Err(error) => {
                            self.discard(&mut lane);
                            self.check_lane_failed(server, checks, &error);
                        }
                    }
                }
            }
        }
        if let Some(lane) = lane.take() {
            self.lanes.give_back(lane);
            self.lane_returned();
        }
    }

    // The lane failed under a batch of checks: each is taken again first.
    // A lost connection counts against no check and backs the server off;
    // after an answer that is not the findings, a check whose lane has
    // failed under it more than the resends allow fails its part.
    fn check_lane_failed(&self, server: ServerId, checks: Vec<Check>, error: &NntpError) {
        let job = self.job;
        let fault = connection_fault(error);
        let mut state = self.shared.lock();
        if fault {
            state.connection_faulted(server, self.clock.now());
        }
        for mut check in checks.into_iter().rev() {
            if !fault {
                check.lane_failures += 1;
            }
            if check.lane_failures > job.limits.resends {
                state.fail(job, check.post, PartFailure::Unchecked(error.to_string()));
            } else {
                state.checks_now.push_front(check);
            }
        }
        drop(state);
        self.shared.woken.notify_all();
    }

    // Wait for the next thing to do: a part to post, else checks that are
    // due, else the next check's time or a change.
    fn next_work(&self) -> Work {
        let mut state = self.shared.lock();
        loop {
            if state.finished() || self.cancel.is_cancelled() {
                return Work::Exit;
            }
            let now = self.clock.now();
            let due = state.save_due(now);
            let taken = state.take_post();
            // A part taken, or one held at the mark, can make a save due:
            // the save thread hears of it.
            if !due && state.save_due(now) {
                self.shared.woken.notify_all();
            }
            if let Some(post) = taken {
                if state.streams.any {
                    // The producer may run a part further ahead.
                    self.shared.woken.notify_all();
                }
                let file = &state.files[post.file as usize];
                if file.delivered.get(post.part) && file.hashed.get(post.part) {
                    continue;
                }
                let held = if state.streams.streamed(post.file) {
                    let ordinal = state.ordinal(&post);
                    match state.streams.get(ordinal) {
                        Some(held) => Some(held),
                        None => {
                            let name = self.job.files[post.file as usize].name.clone();
                            state.stop_with(PostJobError::Sources(format!(
                                "part {} of {name} is not held",
                                post.part + 1
                            )));
                            self.shared.woken.notify_all();
                            return Work::Exit;
                        }
                    }
                } else {
                    None
                };
                let file = &state.files[post.file as usize];
                let count = file.parts.count();
                let hashed = file.hashed.get(post.part);
                let before_last = (count > 1 && post.part + 1 == count).then(|| {
                    let (folded, crc) = file.hashes.folded_crc32();
                    debug_assert_eq!(folded, count - 1);
                    crc
                });
                if file.delivered.get(post.part) {
                    return Work::Measure {
                        post,
                        parts: file.parts,
                        before_last,
                        held,
                    };
                }
                return Work::Post {
                    post,
                    parts: file.parts,
                    hash: !hashed,
                    before_last,
                    held,
                };
            }
            let checks = state.take_checks(now);
            if !checks.is_empty() {
                return Work::Checks(checks);
            }
            let deadline = state.next_due();
            state = self.clock.wait(&self.shared.woken, state, deadline);
        }
    }

    // The job's saves, on a thread of their own: no lane thread holds its
    // connection while the sink writes. A part posted under a new id, or
    // offered past the mark, still waits until the sink has seen it.
    fn save_thread(&self) {
        let Some(sink) = self.sink else {
            return;
        };
        let mut state = self.shared.lock();
        loop {
            if state.finished() || self.cancel.is_cancelled() {
                return;
            }
            let now = self.clock.now();
            if state.save_due(now) {
                let (checkpoint, held) = state.take_checkpoint(now);
                drop(state);
                let mark = checkpoint.mark;
                let result = sink(checkpoint);
                state = self.shared.lock();
                match result {
                    Ok(()) => state.saved(mark, held),
                    Err(error) => state.save_failed(held, error),
                }
                self.shared.woken.notify_all();
                continue;
            }
            let deadline = state.save_deadline();
            state = self.clock.wait(&self.shared.woken, state, deadline);
        }
    }

    // This thread's lane, opened if it has none. A new lane comes only from
    // a server that is not backing off.
    fn ensure_lane<'l>(
        &self,
        lane: &'l mut Option<BlockingPostLane>,
    ) -> Result<&'l mut BlockingPostLane, NoLaneNow> {
        if lane.is_none() {
            let clear = {
                let state = self.shared.lock();
                let now = self.clock.now();
                if state.redial_wait(&self.servers, now).is_some() {
                    return Err(NoLaneNow::BackingOff);
                }
                let backing_off = self
                    .servers
                    .iter()
                    .any(|&server| state.backing_off(server, now));
                backing_off.then(|| {
                    self.servers
                        .iter()
                        .copied()
                        .filter(|&server| !state.backing_off(server, now))
                        .collect::<Vec<_>>()
                })
            };
            let acquired = match &clear {
                Some(servers) => self.lanes.acquire_from(servers, &self.shared.signal),
                None => self.lanes.acquire(&self.shared.signal),
            };
            match acquired {
                Ok(acquired) => *lane = Some(acquired),
                Err(NoLane::Stop {
                    disposition,
                    message,
                }) => {
                    self.shared.lock().stop_with(PostJobError::Stopped {
                        disposition,
                        message,
                    });
                    self.shared.woken.notify_all();
                    return Err(NoLaneNow::Stopped);
                }
                Err(NoLane::Busy) => return Err(NoLaneNow::Busy),
                Err(NoLane::RouteDown) => return Err(NoLaneNow::RouteDown),
                Err(NoLane::Contended) => return Err(NoLaneNow::Again),
                Err(NoLane::Ended) => return Err(NoLaneNow::Stopped),
            }
        }
        Ok(lane.as_mut().expect("opened above"))
    }

    // Whether the lane may start an article on its egress. While its quota
    // or a zero limit holds it, the lane waits for the egress's limits to
    // change, with nothing polled and nothing written, and the job reports
    // the hold. False when the job stopped first.
    fn admit_upload(&self, lane: &BlockingPostLane) -> bool {
        let mut holding = None;
        loop {
            // Armed before the question, so a change between the two wakes
            // the wait.
            let change = lane.upload_change();
            let hold = match lane.upload_admitted() {
                Ok(()) => return true,
                Err(hold) => PostHold::from(hold),
            };
            let Some(change) = change else {
                return true;
            };
            match &holding {
                None => holding = Some(self.progress.holds.hold(hold)),
                Some(holding) => holding.set(hold),
            }
            if !lane.wait_upload_change(change, self.shared.signal.stopped()) {
                return false;
            }
        }
    }

    // After the work is handed back: a busy server is waited for, a
    // contended pick is tried again at once. A route with no leg up holds
    // the lane, reported, until a leg comes back or the job stops.
    fn after_no_lane(&self, none: NoLaneNow) {
        match none {
            NoLaneNow::Busy => self.wait_busy(),
            NoLaneNow::RouteDown => {
                let _held = self.progress.holds.hold(PostHold {
                    code: PostHoldCode::RouteDown,
                    egress: None,
                });
                if !self.lanes.wait_route_up(&self.shared.signal) {
                    self.wait_busy();
                }
            }
            NoLaneNow::BackingOff => self.wait_redial(),
            NoLaneNow::Stopped | NoLaneNow::Again => {}
        }
    }

    // Wait until a server a new lane may come from is past its backoff, or
    // the job ends. Once a server it waits on is unreachable, the lane is
    // held, reported, for the rest of the wait.
    fn wait_redial(&self) {
        let mut holding = None;
        let mut state = self.shared.lock();
        while !state.finished() && !self.cancel.is_cancelled() {
            let now = self.clock.now();
            let Some(until) = state.redial_wait(&self.servers, now) else {
                return;
            };
            let unreachable = state.unreachable_at(&self.servers, now);
            if holding.is_none() && unreachable.is_some_and(|at| at <= now) {
                holding = Some(self.progress.holds.hold(PostHold {
                    code: PostHoldCode::ServerUnreachable,
                    egress: None,
                }));
            }
            let deadline = match unreachable {
                Some(at) if at > now => until.min(at),
                _ => until,
            };
            state = self.clock.wait(&self.shared.woken, state, Some(deadline));
        }
    }

    // No lane now: wait until another thread gives one back, the job ends,
    // or the retry time comes.
    fn wait_busy(&self) {
        let mut state = self.shared.lock();
        let returns = state.lane_returns;
        let deadline = self.clock.now().saturating_add(self.job.limits.busy_retry);
        while !state.finished()
            && state.lane_returns == returns
            && self.clock.now() < deadline
            && !self.cancel.is_cancelled()
        {
            state = self.clock.wait(&self.shared.woken, state, Some(deadline));
        }
    }

    fn discard(&self, lane: &mut Option<BlockingPostLane>) {
        if let Some(lane) = lane.take() {
            self.lanes.discard(lane);
            self.lane_returned();
        }
    }

    fn lane_returned(&self) {
        self.shared.lock().lane_returns += 1;
        self.shared.woken.notify_all();
    }

    // Offer one part and send it as it is read: head, the body chunk by
    // chunk, and the tail. Without a lane the article is read and encoded
    // the same way, and only its size is kept.
    fn send_part(
        &self,
        lane: Option<&mut BlockingPostLane>,
        scratch: &mut Scratch,
        work: PartWork<'_>,
    ) -> Sent {
        let PartWork {
            post,
            parts,
            hash,
            before_last,
            held,
        } = work;
        let job = self.job;
        let file = &job.files[post.file as usize];
        let count = parts.count();
        let range = parts.range(post.part);
        let len = range.end - range.start;
        let reference = FileRef {
            index: post.file,
            total_files: u32::try_from(job.files.len()).unwrap_or(u32::MAX),
            real_name: &file.name,
            parts: count,
            file_size: file.size,
        };
        let identity = job.identity.article(&reference, post.part, post.attempt);
        let headers = PostHeaders {
            from: &identity.from,
            newsgroups: &job.groups,
            subject: &identity.subject,
            message_id: &identity.message_id,
            date_unix: job.date_unix,
        };
        let part = PostPart {
            name: &identity.yenc_name,
            file_size: file.size,
            part: post.part + 1,
            total_parts: count,
            begin: range.start,
            line_length: job.line_length,
            file_crc32: None,
        };
        // The head is built before the POST, so a refused value never leaves
        // the server inside an article.
        let output = &mut scratch.output;
        output.clear();
        if let Err(source) = write_head(&headers, &part, len, output) {
            return Sent::Stopped(PostJobError::Article {
                name: file.name.clone(),
                part: post.part + 1,
                source,
            });
        }
        let reader = match held {
            Some(Held::Memory(bytes)) => PartReader::Memory(bytes),
            Some(Held::Scratch { roll, offset, .. }) => PartReader::Scratch(roll, *offset),
            None => match open_file(&mut scratch.open, post.file, file) {
                Ok(reader) => PartReader::File(reader),
                Err(error) => return Sent::Stopped(error),
            },
        };
        let article = Article {
            file,
            part: &part,
            range,
            hash,
            before_last,
            line_length: job.line_length,
        };
        let mut buffers = Buffers {
            input: &mut scratch.input,
            output,
            pieces: &mut scratch.pieces,
        };

        let Some(lane) = lane else {
            return match stream_article(&mut buffers, &reader, &article, &mut |_| Ok(())) {
                Ok((sent, pcrc32)) => {
                    self.record_hashes(post, pcrc32, buffers.pieces);
                    Sent::Measured {
                        encoded_bytes: u32::try_from(sent).unwrap_or(u32::MAX),
                    }
                }
                Err(Halt::Stopped(error)) => Sent::Stopped(error),
                Err(Halt::Failed(_)) => unreachable!("nothing was sent"),
            };
        };
        let mut in_flight = match lane.begin_post_until(len, self.shared.signal.upload()) {
            Ok(in_flight) => in_flight,
            Err(failure) => {
                return Sent::Answered {
                    message_id: identity.message_id,
                    encoded_bytes: 0,
                    body_sent: false,
                    result: Err(failure),
                };
            }
        };
        let progress = self.progress;
        // The first write is the head; each write after it that the lane
        // took carried some of the body.
        let mut writes = 0u64;
        let streamed = stream_article(&mut buffers, &reader, &article, &mut |bytes| {
            in_flight.write(bytes)?;
            writes += 1;
            progress
                .bytes_posted
                .fetch_add(bytes.len() as u64, Ordering::AcqRel);
            Ok(())
        });
        let body_sent = writes > 1;
        match streamed {
            Ok((sent, pcrc32)) => {
                // The whole part was read: its CRC32 and pieces are recorded
                // now, whatever the server answers.
                if hash {
                    self.record_hashes(post, pcrc32, buffers.pieces);
                }
                Sent::Answered {
                    message_id: identity.message_id,
                    encoded_bytes: u32::try_from(sent).unwrap_or(u32::MAX),
                    body_sent,
                    result: in_flight.finish(),
                }
            }
            Err(Halt::Failed(failure)) => Sent::Answered {
                message_id: identity.message_id,
                encoded_bytes: 0,
                body_sent,
                result: Err(failure),
            },
            Err(Halt::Stopped(error)) => {
                // The lane is left inside the article and is lost with it.
                drop(in_flight);
                Sent::Stopped(error)
            }
        }
    }

    fn record_hashes(&self, post: Post, pcrc32: u32, pieces: &mut Vec<Piece>) {
        let mut state = self.shared.lock();
        let file = &mut state.files[post.file as usize];
        if !file.hashed.set(post.part) {
            return;
        }
        state.hashed += 1;
        let file = &mut state.files[post.file as usize];
        let recorded = file
            .hashes
            .record_crc(post.part, pcrc32)
            .and_then(|()| file.hashes.record_part_pieces(post.part, pieces));
        if let Err(source) = recorded {
            let name = self.job.files[post.file as usize].name.clone();
            state.stop_with(PostJobError::Hashes { name, source });
            drop(state);
            self.shared.woken.notify_all();
            return;
        }
        let count = file.parts.count();
        let mut wake = false;
        if count > 1 && post.part + 1 < count {
            file.hashed_before_last += 1;
            if file.hashed_before_last == count - 1 {
                // Every part before the last has its CRC32: the last part
                // can carry the file's.
                state.release_last(post.file as usize);
                wake = true;
            }
        }
        if state.streams.streamed(post.file) {
            state.passed(post.file, post.part);
            self.give_back(&mut state);
            wake = true;
        }
        drop(state);
        if wake {
            self.shared.woken.notify_all();
        }
    }

    // Give the buffer back the bytes of parts that passed, and show what is
    // held.
    fn give_back(&self, state: &mut State) {
        if !state.streams.any {
            return;
        }
        let freed = state.streams.take_freed();
        if freed > 0 {
            self.held
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .shrink(freed);
        }
        self.progress
            .held_bytes
            .store(state.streams.held_bytes, Ordering::Release);
        self.progress
            .scratch_bytes
            .store(state.streams.scratch_bytes, Ordering::Release);
    }

    // The producer: each streamed file's parts in order, each held in the
    // buffer when it has room, else in scratch, at most `hand_off` parts
    // ahead of the next part offered. With neither room nor a scratch file
    // to be had, it waits for a part to pass.
    fn produce(&self, producers: Vec<(u32, Box<dyn Read + Send>)>, plan: &ScratchPlan<'_>) {
        let mut chunk = vec![0; READ_CHUNK_BYTES];
        for (index, mut reader) in producers {
            if let Err(error) = self.produce_file(index, reader.as_mut(), plan, &mut chunk) {
                self.shared.lock().stop_with(error);
                self.shared.woken.notify_all();
                return;
            }
        }
        let mut state = self.shared.lock();
        if let Err(error) = state.streams.finish() {
            state.stop_with(PostJobError::Scratch(error));
        }
        self.give_back(&mut state);
        drop(state);
        self.shared.woken.notify_all();
    }

    fn produce_file(
        &self,
        index: u32,
        reader: &mut dyn Read,
        plan: &ScratchPlan<'_>,
        chunk: &mut [u8],
    ) -> Result<(), PostJobError> {
        let file = &self.job.files[index as usize];
        let read_error = |source| PostJobError::Read {
            name: file.name.clone(),
            source,
        };
        let (parts, start) = {
            let state = self.shared.lock();
            (
                state.files[index as usize].parts,
                state.starts[index as usize],
            )
        };
        for part in 0..parts.count() {
            let range = parts.range(part);
            let len = range.end - range.start;
            let ordinal = start + u64::from(part);
            let mut state = self.shared.lock();
            let place = loop {
                if state.finished() || self.cancel.is_cancelled() {
                    return Ok(());
                }
                if ordinal < state.frontier() + self.hand_off {
                    let fits = self
                        .held
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .try_grow(len);
                    if fits {
                        break Place::Memory;
                    }
                    let span = state
                        .streams
                        .place_scratch(len, plan)
                        .map_err(PostJobError::Scratch)?;
                    if let Some(span) = span {
                        self.give_back(&mut state);
                        break Place::Scratch(span);
                    }
                }
                state = self.clock.wait(&self.shared.woken, state, None);
            };
            drop(state);
            let held = match place {
                Place::Memory => {
                    let mut bytes = vec![0; len as usize];
                    reader.read_exact(&mut bytes).map_err(read_error)?;
                    Held::Memory(Arc::new(bytes))
                }
                Place::Scratch(span) => {
                    let mut done = 0u64;
                    while done < len {
                        let take = (len - done).min(chunk.len() as u64) as usize;
                        let piece = &mut chunk[..take];
                        reader.read_exact(piece).map_err(read_error)?;
                        held::write_at(&span.roll, piece, span.offset + done)
                            .map_err(PostJobError::Scratch)?;
                        done += take as u64;
                    }
                    Held::Scratch {
                        roll_id: span.roll_id,
                        roll: span.roll,
                        offset: span.offset,
                    }
                }
            };
            let mut state = self.shared.lock();
            if let Some(post) = state.streams.arrive(index, ordinal, held) {
                state.ready.push_front(post);
            }
            self.give_back(&mut state);
            drop(state);
            self.shared.woken.notify_all();
        }
        // The producer gives the file's size and no more.
        let mut past = [0; 1];
        loop {
            match reader.read(&mut past) {
                Ok(0) => return Ok(()),
                Ok(_) => {
                    return Err(read_error(std::io::Error::other(
                        "the stream gives more bytes than the file's size",
                    )));
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) => return Err(read_error(error)),
            }
        }
    }

    fn settle_post(
        &self,
        lane: &mut Option<BlockingPostLane>,
        server: ServerId,
        post: Post,
        sent: Sent,
    ) {
        let (message_id, encoded_bytes, body_sent, result) = match sent {
            Sent::Answered {
                message_id,
                encoded_bytes,
                body_sent,
                result,
            } => (message_id, encoded_bytes, body_sent, result),
            Sent::Measured { .. } => unreachable!("a part sent on a lane is answered"),
            Sent::Stopped(error) => {
                if lane.as_ref().is_some_and(|lane| !lane.is_healthy()) {
                    self.discard(lane);
                }
                self.shared.lock().stop_with(error);
                self.shared.woken.notify_all();
                return;
            }
        };
        let job = self.job;
        let failure = match result {
            Ok(posted) => {
                self.progress.parts_posted.fetch_add(1, Ordering::AcqRel);
                let at = self.clock.unix_time().as_secs();
                let mut state = self.shared.lock();
                state.server_accepted(server, self.clock.now());
                if state.files[post.file as usize].accepted(at) {
                    state.save.dirty = true;
                }
                // The server may file the article under an id of its own:
                // that is the one checked and written to the NZB.
                let message_id = match posted.server_message_id {
                    Some(server_id) if server_id != message_id => {
                        state.files[post.file as usize]
                            .server_ids
                            .insert(post.part, server_id.clone());
                        state.save.dirty = true;
                        server_id
                    }
                    _ => message_id,
                };
                let due = self.clock.now().saturating_add(job.check_delay);
                let check = Check {
                    post,
                    kind: CheckKind::Delivery,
                    message_id,
                    encoded_bytes,
                    try_number: 1,
                    due,
                    lane_failures: 0,
                    rejection: None,
                };
                if job.check {
                    state.checks.push_back(check);
                    state.unchecked += 1;
                    state.note_checking(self.progress);
                } else {
                    state.deliver(&check, self.progress, at);
                    self.give_back(&mut state);
                }
                drop(state);
                self.shared.woken.notify_all();
                return;
            }
            Err(failure) => failure,
        };
        if matches!(failure.error, NntpError::Stopped) {
            // The job stopped while the article was paced: it was cut off
            // and its lane is lost with it. The part was not sent; a resumed
            // run posts it under the same id.
            self.discard(lane);
            let mut state = self.shared.lock();
            state.ready.push_front(post);
            drop(state);
            self.shared.woken.notify_all();
            return;
        }
        self.progress.failures.fetch_add(1, Ordering::AcqRel);
        let verdict = failure.verdict();
        if !verdict.keep_connection {
            self.discard(lane);
        }
        let error = failure.error.to_string();
        if verdict.disposition == PostDisposition::WaitForConnectionRoom {
            // Room is waited for in the posting route's line when the
            // failure names it; else the lane that is opened next waits as
            // any lane does.
            self.lanes
                .wait_for_room(&failure.error, &self.shared.signal);
        }
        let mut state = self.shared.lock();
        match verdict.disposition {
            // The connection failed before the article or while it was
            // sent: the server said nothing of it, and its new lanes back
            // off. Lost before any of the body, the article goes again as
            // it was; after some of it, the loss counts against the article.
            PostDisposition::ResendSameId
                if failure.point != PostPoint::AwaitingReply
                    && connection_fault(&failure.error) =>
            {
                state.connection_faulted(server, self.clock.now());
                if body_sent {
                    state.body_dropped(job, post, error, self.progress);
                } else {
                    state.ready.push_front(post);
                }
            }
            PostDisposition::ResendSameId => state.resend(job, post, error),
            PostDisposition::WaitForConnectionRoom if failure.point != PostPoint::AwaitingReply => {
                state.resend(job, post, error)
            }
            // The reply was lost: one check before it is sent again, whether
            // or not the job checks its posts.
            PostDisposition::CheckBeforeResend | PostDisposition::WaitForConnectionRoom => {
                state.checks_now.push_back(Check {
                    post,
                    kind: CheckKind::BeforeResend,
                    message_id,
                    encoded_bytes,
                    try_number: 1,
                    due: Duration::ZERO,
                    lane_failures: 0,
                    rejection: None,
                });
            }
            // A 441 to an id whose earlier post lost its reply may mean the
            // server holds that post: asked first.
            PostDisposition::Rejected if post.tries.reply_lost => {
                state.checks_now.push_back(Check {
                    post,
                    kind: CheckKind::AfterRejection,
                    message_id,
                    encoded_bytes,
                    try_number: 1,
                    due: Duration::ZERO,
                    lane_failures: 0,
                    rejection: Some(error),
                });
            }
            PostDisposition::Rejected => state.rejected(job, post, error, self.progress),
            PostDisposition::ServerRefusesPosting
            | PostDisposition::ServerConfiguration
            | PostDisposition::WaitForCredentials => {
                state.stop_with(PostJobError::Stopped {
                    disposition: verdict.disposition,
                    message: error,
                });
            }
        }
        drop(state);
        self.shared.woken.notify_all();
    }

    fn settle_checks(&self, server: ServerId, checks: Vec<Check>, found: &[bool]) {
        let job = self.job;
        let now = self.clock.now();
        let at = self.clock.unix_time().as_secs();
        let mut state = self.shared.lock();
        state.server_answered(server);
        for (check, &found) in checks.into_iter().zip(found) {
            match (check.kind, found) {
                (CheckKind::Delivery, true) => {
                    state.unchecked = state.unchecked.saturating_sub(1);
                    if state.deliver(&check, self.progress, at) {
                        self.progress.checked.fetch_add(1, Ordering::AcqRel);
                    }
                }
                (CheckKind::BeforeResend | CheckKind::AfterRejection, true) => {
                    // The post whose reply was lost arrived.
                    self.progress.parts_posted.fetch_add(1, Ordering::AcqRel);
                    if state.deliver(&check, self.progress, at) {
                        self.progress.checked.fetch_add(1, Ordering::AcqRel);
                    }
                }
                (CheckKind::BeforeResend, false) => {
                    let mut post = check.post;
                    post.tries.reply_lost = true;
                    state.resend(job, post, "the reply to the post was lost".into());
                }
                (CheckKind::AfterRejection, false) => {
                    let error = check.rejection.unwrap_or_default();
                    state.rejected(job, check.post, error, self.progress);
                }
                (CheckKind::Resume, found) => {
                    state.settle_resume(&check, found, self.progress, at);
                }
                (CheckKind::Delivery, false) if check.try_number < job.limits.check_tries => {
                    self.progress.failures.fetch_add(1, Ordering::AcqRel);
                    state.rechecks.push_back(Check {
                        try_number: check.try_number + 1,
                        due: now.saturating_add(job.limits.recheck_delay),
                        lane_failures: 0,
                        ..check
                    });
                }
                (CheckKind::Delivery, false) => {
                    self.progress.failures.fetch_add(1, Ordering::AcqRel);
                    state.unchecked = state.unchecked.saturating_sub(1);
                    let mut post = check.post;
                    match next_attempt(job, &post) {
                        Some(attempt)
                            if post.tries.missing_reposts < job.limits.missing_reposts =>
                        {
                            post.tries.missing_reposts += 1;
                            post.attempt = attempt;
                            post.tries.reply_lost = false;
                            self.progress.reposts.fetch_add(1, Ordering::AcqRel);
                            state.repost(post);
                        }
                        _ => state.fail(job, post, PartFailure::Missing),
                    }
                }
            }
        }
        state.note_checking(self.progress);
        self.give_back(&mut state);
        drop(state);
        self.shared.woken.notify_all();
    }
}

// One part for a thread to read, and post or measure.
struct PartWork<'h> {
    post: Post,
    parts: FileParts,
    hash: bool,
    before_last: Option<u32>,
    held: Option<&'h Held>,
}

// Where a streamed part is put while it waits to pass.
enum Place {
    Memory,
    Scratch(ScratchSpan),
}

// One article to stream.
struct Article<'a> {
    file: &'a PostFile,
    part: &'a PostPart<'a>,
    range: std::ops::Range<u64>,
    // Keep the BLAKE3 pieces of what is read.
    hash: bool,
    // For a last part of several, the CRC32 of the parts before it.
    before_last: Option<u32>,
    line_length: usize,
}

// A lane thread's buffers; `output` holds the article's head on the way in.
struct Buffers<'a> {
    input: &'a mut [u8],
    output: &'a mut Vec<u8>,
    pieces: &'a mut Vec<Piece>,
}

// Hand `write` the head in `buffers.output`, then the body as each chunk is
// read and encoded, then the tail. Returns the bytes written and the part's
// CRC32.
fn stream_article(
    buffers: &mut Buffers<'_>,
    reader: &PartReader<'_>,
    article: &Article<'_>,
    write: &mut dyn FnMut(&[u8]) -> Result<(), PostFailure>,
) -> Result<(u64, u32), Halt> {
    let file = article.file;
    let range = article.range.clone();
    let len = range.end - range.start;
    let output = &mut *buffers.output;
    write(output).map_err(Halt::Failed)?;
    let mut sent = output.len() as u64;

    let mut encoder = BodyEncoder::new(article.line_length).expect("checked at the job's start");
    let mut crc = Crc32::new();
    buffers.pieces.clear();
    let mut at = range.start;
    while at < range.end {
        let take = (range.end - at).min(READ_CHUNK_BYTES as u64) as usize;
        let chunk = &mut buffers.input[..take];
        reader.read(chunk, at, range.start).map_err(|source| {
            Halt::Stopped(PostJobError::Read {
                name: file.name.clone(),
                source,
            })
        })?;
        let end = at + take as u64;
        crc.update(chunk);
        if article.hash {
            buffers.pieces.push(Piece::new(at, chunk, end == file.size));
        }
        output.clear();
        encoder
            .encode(chunk, output)
            .expect("the line length was checked");
        if end == range.end {
            encoder.finish(output).expect("the line length was checked");
            let pcrc32 = crc.clone().finalize();
            let file_crc32 = article
                .before_last
                .map(|before| crc32_combine(before, pcrc32, len));
            write_tail(article.part, pcrc32, len, file_crc32, output).map_err(|source| {
                Halt::Stopped(PostJobError::Article {
                    name: file.name.clone(),
                    part: article.part.part,
                    source,
                })
            })?;
        }
        write(output).map_err(Halt::Failed)?;
        sent += output.len() as u64;
        at = end;
    }
    Ok((sent, crc.finalize()))
}

// The try after `post`'s, unless it would pass the last try the job's
// reposts allow.
fn next_attempt(job: &PostJob, post: &Post) -> Option<u32> {
    post.attempt
        .checked_add(1)
        .filter(|&attempt| attempt <= job.limits.max_attempt())
}

fn open_file<'f>(
    open: &'f mut Option<(u32, File)>,
    index: u32,
    file: &PostFile,
) -> Result<&'f File, PostJobError> {
    if open.as_ref().is_none_or(|(at, _)| *at != index) {
        let opened = open_walked(&file.path, file.size).map_err(|source| PostJobError::Open {
            name: file.name.clone(),
            source,
        })?;
        *open = Some((index, opened));
    }
    Ok(&open.as_ref().expect("opened above").1)
}

// Fill `buf` from `file` at `offset`, without moving a shared position.
#[cfg(unix)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

#[cfg(windows)]
fn read_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    while !buf.is_empty() {
        match std::os::windows::fs::FileExt::seek_read(file, buf, offset) {
            Ok(0) => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => {
                buf = &mut buf[read..];
                offset += read as u64;
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

// The loopback server, clock and harness here are shared with the job's
// tests.
#[cfg(test)]
pub(crate) mod tests;
