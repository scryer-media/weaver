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

use std::collections::VecDeque;
use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use blake3_scryer_media::Piece;
use thiserror::Error;
use weaver_nntp::post_article::{
    MAX_LINE_LENGTH, MIN_LINE_LENGTH, PostArticleError, PostHeaders, PostPart, write_head,
    write_tail,
};
use weaver_nntp::{BlockingPostLane, PostDisposition, PostFailure, PostPoint, Posted};
use weaver_nzb::{
    Nzb, NzbCheckFault, NzbError, NzbFile, NzbMeta, NzbSegment, PostedFile, PostedManifest,
    PostedPart, check_posted_nzb, file_hash_tags, write_nzb,
};
use weaver_yenc::crc::Crc32;
use weaver_yenc::{BodyEncoder, crc32_combine};

use crate::buffer::{OverBudget, PostingBuffer};
use crate::cancel::{PostCancel, StopSignal};
use crate::clock::Clock;
use crate::collector::{CollectorError, FileHashCollector};
use crate::delivered::DeliveredParts;
use crate::geometry::{DEFAULT_ARTICLE_BYTES, FileParts, GeometryError};
use crate::identity::{FileRef, IdentityPlan};
use crate::lanes::{NoLane, PostingLanes};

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

// One file to post: where it is read from, the name it is posted under, and
// its size, which must still be its size on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostFile {
    pub path: PathBuf,
    pub name: String,
    pub size: u64,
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
    // An article whose connection failed under it is sent again this many
    // times.
    pub resends: u32,
    // With no lane to be had, a thread asks again after this long, or as
    // soon as another thread gives one back.
    pub busy_retry: Duration,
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
    // The `Date` of every article and the date of every NZB file.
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
// nothing new starts.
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
    let mut files = Vec::with_capacity(job.files.len());
    let mut total = 0u64;
    for file in &job.files {
        let parts = FileParts::new(file.size, job.article_bytes).map_err(|source| {
            PostJobError::Geometry {
                name: file.name.clone(),
                source,
            }
        })?;
        let found = std::fs::metadata(&file.path)
            .map_err(|source| PostJobError::Open {
                name: file.name.clone(),
                source,
            })?
            .len();
        if found != file.size {
            return Err(PostJobError::SizeChanged {
                name: file.name.clone(),
                expected: file.size,
                found,
            });
        }
        total += u64::from(parts.count());
        files.push(FileState::new(parts));
    }

    let signal = Arc::new(StopSignal::new());
    let shared = Arc::new(Shared {
        state: Mutex::new(State {
            next_file: 0,
            next_part: 0,
            ready: VecDeque::new(),
            checks_now: VecDeque::new(),
            checks: VecDeque::new(),
            rechecks: VecDeque::new(),
            files,
            delivered: 0,
            total,
            stop: None,
            signal: Arc::clone(&signal),
            lane_returns: 0,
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
    let run = Run {
        job,
        lanes,
        clock,
        progress,
        cancel,
        shared: &shared,
        output_capacity: (scratch as usize) - READ_CHUNK_BYTES,
    };
    std::thread::scope(|scope| {
        for _ in 0..lane_count {
            scope.spawn(|| run.lane_thread());
        }
    });
    drop(reservation);
    drop(on_cancel);

    let (stop, files, delivered, total) = {
        let mut state = shared.lock();
        (
            state.stop.take(),
            std::mem::take(&mut state.files),
            state.delivered,
            state.total,
        )
    };
    if let Some(stop) = stop {
        return Err(stop);
    }
    if delivered < total {
        return Err(PostJobError::Cancelled);
    }
    finish_job(job, files)
}

// The delivered files, their NZB, and the check that it describes them.
fn finish_job(job: &PostJob, files: Vec<FileState>) -> Result<PostedJob, PostJobError> {
    let mut delivered = Vec::with_capacity(files.len());
    for (file, state) in job.files.iter().zip(files) {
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

    let total_files = u32::try_from(job.files.len()).unwrap_or(u32::MAX);
    let hash_entries: Vec<(&str, u32, [u8; 32])> = delivered
        .iter()
        .map(|file| (file.name.as_str(), file.crc32, file.blake3))
        .collect();
    let nzb = Nzb {
        meta: NzbMeta {
            tags: file_hash_tags(&hash_entries),
            ..NzbMeta::default()
        },
        files: job
            .files
            .iter()
            .zip(&delivered)
            .enumerate()
            .map(|(index, (file, posted))| {
                let reference = FileRef {
                    index: u32::try_from(index).unwrap_or(u32::MAX),
                    total_files,
                    real_name: &file.name,
                    parts: u32::try_from(posted.message_ids.len()).unwrap_or(u32::MAX),
                    file_size: file.size,
                };
                NzbFile {
                    poster: job.identity.from.clone(),
                    subject: job.identity.nzb_subject(&reference),
                    date: job.date_unix,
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
        }
    }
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
    delivered: u64,
    total: u64,
    stop: Option<PostJobError>,
    // Set when the job stops, so a wait for a lane ends with it.
    signal: Arc<StopSignal>,
    // Bumped each time a thread gives a lane back or discards one.
    lane_returns: u64,
}

impl State {
    fn finished(&self) -> bool {
        self.stop.is_some() || self.delivered == self.total
    }

    fn stop_with(&mut self, error: PostJobError) {
        if self.stop.is_none() {
            self.stop = Some(error);
        }
        self.signal.stop();
    }

    // The next part to post: a part waiting to be tried again or released,
    // or else the next part in file order. A file's last part is never
    // taken in order; it is released once its file's other parts have their
    // CRC32, except in a file of one part, which is taken at once.
    fn take_post(&mut self) -> Option<Post> {
        if let Some(post) = self.ready.pop_front() {
            return Some(post);
        }
        while let Some(file) = self.files.get(self.next_file) {
            let count = file.parts.count();
            let in_order = if count == 1 { 1 } else { count - 1 };
            if self.next_part < in_order {
                let post = Post {
                    file: self.next_file as u32,
                    part: self.next_part,
                    attempt: 0,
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

    fn deliver(&mut self, check: &Check, progress: &PostProgress) {
        let file = &mut self.files[check.post.file as usize];
        if file.delivered.set(check.post.part) {
            file.message_ids[check.post.part as usize] = check.message_id.clone();
            file.encoded_bytes[check.post.part as usize] = check.encoded_bytes;
            self.delivered += 1;
            progress.parts_delivered.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn fail(&mut self, job: &PostJob, post: Post, why: PartFailure) {
        self.stop_with(PostJobError::PartFailed {
            name: job.files[post.file as usize].name.clone(),
            part: post.part + 1,
            why,
        });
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
    // Ask again at once.
    Again,
}

// What came of one offer of a part.
enum Sent {
    // The article went out, and this is the server's answer.
    Answered {
        message_id: String,
        encoded_bytes: u32,
        result: Result<Posted, PostFailure>,
    },
    // The job cannot go on: a read or the article's own values failed.
    Stopped(PostJobError),
}

struct Run<'a, L, C> {
    job: &'a PostJob,
    lanes: &'a L,
    clock: &'a C,
    progress: &'a PostProgress,
    cancel: &'a PostCancel,
    shared: &'a Shared,
    // The encoded output a lane's scratch has room for.
    output_capacity: usize,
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

impl<L: PostingLanes, C: Clock> Run<'_, L, C> {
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
                } => {
                    let held = match self.ensure_lane(&mut lane) {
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
                    let sent = self.send_part(held, &mut scratch, post, parts, hash, before_last);
                    self.settle_post(&mut lane, post, sent);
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
                    match held.check_posted(&ids) {
                        Ok(found) => self.settle_checks(checks, &found),
                        Err(error) => {
                            self.discard(&mut lane);
                            self.check_lane_failed(checks, &error.to_string());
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

    // The lane failed under a batch of checks: each is taken again first,
    // unless its lane has failed under it more than the resends allow.
    fn check_lane_failed(&self, checks: Vec<Check>, error: &str) {
        let job = self.job;
        let mut state = self.shared.lock();
        for mut check in checks.into_iter().rev() {
            check.lane_failures += 1;
            if check.lane_failures > job.limits.resends {
                state.fail(job, check.post, PartFailure::Unchecked(error.to_owned()));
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
            if let Some(post) = state.take_post() {
                let file = &state.files[post.file as usize];
                let count = file.parts.count();
                let before_last = (count > 1 && post.part + 1 == count).then(|| {
                    let (folded, crc) = file.hashes.folded_crc32();
                    debug_assert_eq!(folded, count - 1);
                    crc
                });
                return Work::Post {
                    post,
                    parts: file.parts,
                    hash: !file.hashed.get(post.part),
                    before_last,
                };
            }
            let checks = state.take_checks(self.clock.now());
            if !checks.is_empty() {
                return Work::Checks(checks);
            }
            let deadline = state.next_due();
            state = self.clock.wait(&self.shared.woken, state, deadline);
        }
    }

    // This thread's lane, opened if it has none.
    fn ensure_lane<'l>(
        &self,
        lane: &'l mut Option<BlockingPostLane>,
    ) -> Result<&'l mut BlockingPostLane, NoLaneNow> {
        if lane.is_none() {
            match self.lanes.acquire(&self.shared.signal) {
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
                Err(NoLane::Contended) => return Err(NoLaneNow::Again),
                Err(NoLane::Ended) => return Err(NoLaneNow::Stopped),
            }
        }
        Ok(lane.as_mut().expect("opened above"))
    }

    // After the work is handed back: a busy server is waited for, a
    // contended pick is tried again at once.
    fn after_no_lane(&self, none: NoLaneNow) {
        if none == NoLaneNow::Busy {
            self.wait_busy();
        }
    }

    // No lane now: wait until another thread gives one back, the job ends,
    // or the retry time comes.
    fn wait_busy(&self) {
        let mut state = self.shared.lock();
        let returns = state.lane_returns;
        let deadline = self.clock.now() + self.job.limits.busy_retry;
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
    // chunk, and the tail.
    fn send_part(
        &self,
        lane: &mut BlockingPostLane,
        scratch: &mut Scratch,
        post: Post,
        parts: FileParts,
        hash: bool,
        before_last: Option<u32>,
    ) -> Sent {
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
        let article_error = |source| {
            Sent::Stopped(PostJobError::Article {
                name: file.name.clone(),
                part: post.part + 1,
                source,
            })
        };

        // The head is built before the POST, so a refused value never leaves
        // the server inside an article.
        let output = &mut scratch.output;
        output.clear();
        if let Err(source) = write_head(&headers, &part, len, output) {
            return article_error(source);
        }
        let reader = match open_file(&mut scratch.open, post.file, file) {
            Ok(reader) => reader,
            Err(error) => return Sent::Stopped(error),
        };

        let mut in_flight = match lane.begin_post(len) {
            Ok(in_flight) => in_flight,
            Err(failure) => {
                return Sent::Answered {
                    message_id: identity.message_id,
                    encoded_bytes: 0,
                    result: Err(failure),
                };
            }
        };
        let mut sent = output.len() as u64;
        if let Err(failure) = in_flight.write(output) {
            return Sent::Answered {
                message_id: identity.message_id,
                encoded_bytes: 0,
                result: Err(failure),
            };
        }
        self.progress
            .bytes_posted
            .fetch_add(output.len() as u64, Ordering::AcqRel);

        let mut encoder = BodyEncoder::new(job.line_length).expect("checked at the job's start");
        let mut crc = Crc32::new();
        scratch.pieces.clear();
        let mut at = range.start;
        while at < range.end {
            let take = (range.end - at).min(READ_CHUNK_BYTES as u64) as usize;
            let chunk = &mut scratch.input[..take];
            if let Err(source) = read_at(reader, chunk, at) {
                // The lane is left inside the article and is lost with it.
                drop(in_flight);
                return Sent::Stopped(PostJobError::Read {
                    name: file.name.clone(),
                    source,
                });
            }
            let end = at + take as u64;
            crc.update(chunk);
            if hash {
                scratch.pieces.push(Piece::new(at, chunk, end == file.size));
            }
            output.clear();
            encoder
                .encode(chunk, output)
                .expect("the line length was checked");
            if end == range.end {
                encoder.finish(output).expect("the line length was checked");
                let pcrc32 = crc.clone().finalize();
                let file_crc32 = before_last.map(|before| crc32_combine(before, pcrc32, len));
                if let Err(source) = write_tail(&part, pcrc32, len, file_crc32, output) {
                    drop(in_flight);
                    return article_error(source);
                }
            }
            if let Err(failure) = in_flight.write(output) {
                return Sent::Answered {
                    message_id: identity.message_id,
                    encoded_bytes: 0,
                    result: Err(failure),
                };
            }
            sent += output.len() as u64;
            self.progress
                .bytes_posted
                .fetch_add(output.len() as u64, Ordering::AcqRel);
            at = end;
        }

        // The whole part was read: its CRC32 and pieces are recorded now,
        // whatever the server answers.
        if hash {
            self.record_hashes(post, crc.finalize(), &mut scratch.pieces);
        }
        Sent::Answered {
            message_id: identity.message_id,
            encoded_bytes: u32::try_from(sent).unwrap_or(u32::MAX),
            result: in_flight.finish(),
        }
    }

    fn record_hashes(&self, post: Post, pcrc32: u32, pieces: &mut Vec<Piece>) {
        let mut state = self.shared.lock();
        let file = &mut state.files[post.file as usize];
        if !file.hashed.set(post.part) {
            return;
        }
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
        if count > 1 && post.part + 1 < count {
            file.hashed_before_last += 1;
            if file.hashed_before_last == count - 1 {
                // Every part before the last has its CRC32: the last part
                // can carry the file's.
                state.ready.push_back(Post {
                    file: post.file,
                    part: count - 1,
                    attempt: 0,
                    tries: Tries::default(),
                });
                drop(state);
                self.shared.woken.notify_all();
            }
        }
    }

    fn settle_post(&self, lane: &mut Option<BlockingPostLane>, post: Post, sent: Sent) {
        let (message_id, encoded_bytes, result) = match sent {
            Sent::Answered {
                message_id,
                encoded_bytes,
                result,
            } => (message_id, encoded_bytes, result),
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
                let mut state = self.shared.lock();
                // The server may file the article under an id of its own:
                // that is the one checked and written to the NZB.
                let message_id = posted.server_message_id.unwrap_or(message_id);
                let due = self.clock.now() + job.check_delay;
                let check = Check {
                    post,
                    kind: CheckKind::Delivery,
                    message_id,
                    encoded_bytes,
                    try_number: 1,
                    due,
                    lane_failures: 0,
                };
                if job.check {
                    state.checks.push_back(check);
                } else {
                    state.deliver(&check, self.progress);
                }
                drop(state);
                self.shared.woken.notify_all();
                return;
            }
            Err(failure) => failure,
        };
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
            PostDisposition::ResendSameId => state.resend(job, post, error),
            PostDisposition::WaitForConnectionRoom if failure.point != PostPoint::AwaitingReply => {
                state.resend(job, post, error)
            }
            PostDisposition::CheckBeforeResend | PostDisposition::WaitForConnectionRoom
                if !job.check =>
            {
                state.resend(job, post, error)
            }
            PostDisposition::CheckBeforeResend | PostDisposition::WaitForConnectionRoom => {
                state.checks_now.push_back(Check {
                    post,
                    kind: CheckKind::BeforeResend,
                    message_id,
                    encoded_bytes,
                    try_number: 1,
                    due: Duration::ZERO,
                    lane_failures: 0,
                });
            }
            PostDisposition::Rejected => {
                let mut post = post;
                if post.tries.rejected < job.limits.rejected_retries {
                    post.tries.rejected += 1;
                    state.ready.push_front(post);
                } else if post.tries.rejected_reposts < job.limits.rejected_reposts {
                    post.tries.rejected_reposts += 1;
                    post.attempt += 1;
                    self.progress.reposts.fetch_add(1, Ordering::AcqRel);
                    state.ready.push_front(post);
                } else {
                    state.fail(job, post, PartFailure::Rejected(error));
                }
            }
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

    fn settle_checks(&self, checks: Vec<Check>, found: &[bool]) {
        let job = self.job;
        let now = self.clock.now();
        let mut state = self.shared.lock();
        for (check, &found) in checks.into_iter().zip(found) {
            match (check.kind, found) {
                (CheckKind::Delivery, true) => state.deliver(&check, self.progress),
                (CheckKind::BeforeResend, true) => {
                    // The post whose reply was lost arrived.
                    self.progress.parts_posted.fetch_add(1, Ordering::AcqRel);
                    state.deliver(&check, self.progress);
                }
                (CheckKind::BeforeResend, false) => {
                    state.resend(job, check.post, "the reply to the post was lost".into());
                }
                (CheckKind::Delivery, false) if check.try_number < job.limits.check_tries => {
                    self.progress.failures.fetch_add(1, Ordering::AcqRel);
                    state.rechecks.push_back(Check {
                        try_number: check.try_number + 1,
                        due: now + job.limits.recheck_delay,
                        lane_failures: 0,
                        ..check
                    });
                }
                (CheckKind::Delivery, false) => {
                    self.progress.failures.fetch_add(1, Ordering::AcqRel);
                    let mut post = check.post;
                    if post.tries.missing_reposts < job.limits.missing_reposts {
                        post.tries.missing_reposts += 1;
                        post.attempt += 1;
                        self.progress.reposts.fetch_add(1, Ordering::AcqRel);
                        state.ready.push_front(post);
                    } else {
                        state.fail(job, post, PartFailure::Missing);
                    }
                }
            }
        }
        drop(state);
        self.shared.woken.notify_all();
    }
}

fn open_file<'f>(
    open: &'f mut Option<(u32, File)>,
    index: u32,
    file: &PostFile,
) -> Result<&'f File, PostJobError> {
    if open.as_ref().is_none_or(|(at, _)| *at != index) {
        let opened = File::open(&file.path).map_err(|source| PostJobError::Open {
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
