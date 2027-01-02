// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Post a set of files, check every article is there, and write the NZB that
// names them.
//
// Pipeline workers own the job's files: each reads its files, hashes them in
// order, and ships each part to the article encoder. The encoder makes the
// part's yEnc body on the calling thread and puts it on the ready stack,
// whose articles hold their bytes reserved from the posting buffer until a
// posting worker has sent them, whatever the answer. A posting worker owns at
// most one posting lane: it takes the next ready article, adds its headers,
// sends it, and reports the answer to the ledger; with no article ready it
// takes the checks that are due. It never reads a file.
//
// The ledger is the one record of every posted file and part: which parts
// are delivered, which went out under an id other than their first, which
// wait to be sent again. Every failure of an article comes back to it, and
// it decides: the same id again, the next id, a check first, or the part
// fails and stops the job. A part sent again goes back to the pipeline
// worker that owns its file, which reads it again; nothing else reads it.
//
// A posted article is checked with STAT once the check delay has passed, and
// counts as delivered only when the check finds it; a job that does not
// check counts it delivered at its 240.
//
// A job that saves checkpoints hands its sink, at a bounded rate, each
// file's delivered parts, its parts that went out under an id other than
// their first, its whole-file hashes once read, and its mark: no part of the
// file at or past it has been shipped. A part is shipped only below the mark
// the sink last saw, and a part is posted under a new id only once the sink
// has seen it. A run that starts from a checkpoint posts no delivered part
// again: it reads each to rebuild its file's hashes and its article size,
// and asks the server with STAT about each part below its file's mark that
// was not delivered, posting only the ones it does not hold.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use thiserror::Error;
use weaver_nntp::NntpError;
use weaver_nntp::post_article::{MAX_LINE_LENGTH, MIN_LINE_LENGTH, PostArticleError};
use weaver_nntp::transfer::StableServerId;
use weaver_nzb::{
    INCOMPLETE_META, INCOMPLETE_META_VALUE, Nzb, NzbCheckFault, NzbError, NzbFile, NzbMeta,
    NzbSegment, PostedFile, PostedManifest, PostedPart, check_nzb_well_formed, check_posted_nzb,
    file_hash_tags, par2_pin_tags, parse_nzb, write_nzb,
};
use weaver_yenc::BodyEncoder;

use crate::archive::ArchiveCheckpoint;
use crate::buffer::{OverBudget, PostingBuffer};
use crate::cancel::PostCancel;
use crate::clock::Clock;
use crate::delivered::DeliveredParts;
use crate::files::SourceFiles;
use crate::geometry::{CutStyle, DEFAULT_ARTICLE_BYTES, GeometryError};
use crate::holds::LaneHolds;
use crate::identity::{FileRef, IdentityPlan};
use crate::lanes::PostingLanes;
use crate::resume::RecoveryFile;
use crate::send_limits::send_limits;

mod checkpoint;
mod encoder;
mod ledger;
mod pipeline;
mod poster;
#[cfg(test)]
pub(crate) mod read_log;
mod stack;

pub(crate) use ledger::Claim;
pub(crate) use ledger::FinishedFile;
pub(crate) use pipeline::{Feed, Gate};

use encoder::Encoder;
use ledger::{Ended, Ledger};

// Bytes of a part encoded and sent at a time.
pub const READ_CHUNK_BYTES: usize = 64 * 1024;

// The yEnc line length articles are encoded at.
pub const DEFAULT_LINE_LENGTH: usize = 128;

// How long after a post its article is first checked.
pub const DEFAULT_CHECK_DELAY: Duration = Duration::from_secs(5);

// Room past a body's encoding for its end and its `=yend` line.
const TAIL_BYTES: usize = 256;

// Room for an article's `=ybegin` and `=ypart` lines, past its yEnc name.
const YBEGIN_BYTES: usize = 160;

// Most due checks sent on a lane together, as one pipelined batch.
const CHECK_BATCH: usize = 64;

// The article's terminating ".\r\n", which the lane writes after its body.
const ARTICLE_TERMINATOR_BYTES: usize = 3;

// An NZB segment's `bytes` for an article whose yEnc text, from `=ybegin`
// through its `=yend` line, is `yenc_len` long: that text and the article's
// terminator, its headers left out.
pub(crate) fn segment_bytes(yenc_len: usize) -> u64 {
    (yenc_len + ARTICLE_TERMINATOR_BYTES) as u64
}

// How far past the next part in order a checkpoint moves a mark.
pub const DEFAULT_CHECKPOINT_WINDOW: u32 = 1024;

// The most often a checkpoint is saved for deliveries alone.
pub const DEFAULT_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(30);

// How long a job keeps its lanes once it has nothing to send, no article to
// come from a pipeline worker and no check due. Work that comes within it
// goes out on a lane still open; past it every lane is given back, so its
// connection is free for downloads while the job waits.
pub const IDLE_LANE_HOLD: Duration = Duration::from_secs(2);

// Where a job stood when it was last saved.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PostCheckpoint {
    // The files the job made in staging: each once it is whole.
    pub staging: Vec<RecoveryFile>,
    // One per posted file, in the job's order. A file not yet opened has a
    // bitmap of no parts.
    pub files: Vec<FileCheckpoint>,
    // In 7z mode, how far the archive is written, until it is whole.
    pub archive: Option<ArchiveCheckpoint>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileCheckpoint {
    pub delivered: DeliveredParts,
    // By part: each part whose id is not its first try's.
    pub exceptions: Vec<PartException>,
    // When a server first accepted one of the file's articles, in Unix
    // seconds: the file's NZB date.
    pub first_accepted: Option<u64>,
    // No part at or past it has been shipped.
    pub mark: u32,
    // The whole file's hashes, once it has been read whole.
    pub hashes: Option<WholeFileHashes>,
    // By part, ascending: each part a server accepted that still owes its
    // check, and the server that accepted it, which alone is asked.
    pub owed: Vec<(u32, StableServerId)>,
}

impl FileCheckpoint {
    // A file not yet opened.
    pub fn unopened() -> Self {
        Self {
            delivered: DeliveredParts::new(0),
            exceptions: Vec::new(),
            first_accepted: None,
            mark: 0,
            hashes: None,
            owed: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WholeFileHashes {
    pub crc32: u32,
    pub blake3: [u8; 32],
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

// Why a job's state could not be saved. The sink that failed logs what the
// encoder or the store said.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SaveFault {
    #[error("the state could not be encoded")]
    Encode,
    #[error("the state could not be written")]
    Write,
}

// Saves a checkpoint, or says why it could not.
pub type CheckpointSink<'a> = dyn Fn(PostCheckpoint) -> Result<(), SaveFault> + Sync + 'a;

// Failed saves in a row that stop a job.
pub const MAX_SAVE_FAILURES: u32 = 3;

// What a run starts from, and where it saves.
#[derive(Clone, Copy)]
pub struct PostResume<'a> {
    pub prior: Option<&'a PostCheckpoint>,
    // Saves a checkpoint. A save that fails counts as not made: the marks
    // stay, reposts stay held, and the save is tried again at the next save
    // window. `MAX_SAVE_FAILURES` failures in a row stop the job with
    // `PostJobError::StateSaveFailed`.
    pub sink: Option<&'a CheckpointSink<'a>>,
    // A save moves a worker's mark this many parts past its next part in
    // order, and is made again once half of them are taken.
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

// One file to post: where it is read from, below the folder it is in, the name it is posted under, and
// its size, which must still be its size on disk. A file a pipeline worker
// makes during the run is named here, and its path and size are the ones
// the worker opens it with.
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
    // An article is sent again under its id this many times after a server
    // answer that asks for it again. A connection lost before any of the
    // article's body was sent, and a check that gets no findings, count
    // against no article; the server's new lanes back off instead. A lost
    // send (a
    // connection lost after some of the body was sent, or a lost reply a
    // check does not find) counts against `SendLimits::lost_sends_per_id` and
    // `SendLimits::lost_send_reposts`, not here.
    pub resends: u32,
    // With no lane to be had, a worker asks again after this long, or as
    // soon as another worker gives one back.
    pub busy_retry: Duration,
}

impl PostLimits {
    // The last try an article may go out under: one new id for each repost
    // a rejection, a miss or lost connections allow.
    pub fn max_attempt(&self) -> u32 {
        self.rejected_reposts
            .saturating_add(self.missing_reposts)
            .saturating_add(send_limits().lost_send_reposts)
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
    // How the PAR2 files the job makes itself are cut: `Fixed` for a job that
    // makes none.
    pub par2_cut: CutStyle,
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
    // The NZB's `password` head meta: the archive's password, when the job
    // asked for it there.
    pub nzb_password: Option<String>,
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
            par2_cut: CutStyle::Fixed,
            line_length: DEFAULT_LINE_LENGTH,
            identity,
            groups,
            title: None,
            date_unix,
            lane_count,
            check: true,
            check_delay: DEFAULT_CHECK_DELAY,
            limits: PostLimits::default(),
            nzb_password: None,
        }
    }

    // The most bytes one of the job's articles carries.
    pub(crate) fn largest_part(&self) -> u64 {
        self.par2_cut.largest_part(self.article_bytes)
    }
}

// A running job's counts, read by whoever watches it.
#[derive(Debug, Default)]
pub struct PostProgress {
    pub parts_posted: AtomicU64,
    pub parts_delivered: AtomicU64,
    // Distinct parts a server accepted, earlier runs included: delivered, or
    // accepted and not since found missing. A part posted again counts once.
    pub parts_accepted: AtomicU64,
    // The job's bytes and articles as posted, once every one of its files is
    // open and so sized: an archive and recovery files at their real sizes.
    // Zero until then.
    pub job_bytes: AtomicU64,
    pub job_articles: AtomicU64,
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

// What one failed try, or one refusal by a server, came back with.
#[derive(Debug, Clone, Error)]
pub enum TryFault {
    // The server's own line, its text as `reply_text` keeps it: one error
    // stands for several codes.
    #[error("{}", reply_line(*.code, .text))]
    Reply { code: u16, text: String },
    // A line that did not read as a reply. The error may quote all of it, so
    // it is shown as `reply_text` keeps a text.
    #[error("{}", reply_text(&.0.to_string()))]
    Unreadable(Arc<NntpError>),
    #[error("the reply to the post was lost")]
    ReplyLost,
    #[error("{0}")]
    Nntp(Arc<NntpError>),
}

// Why an article was given up.
#[derive(Debug, Clone)]
pub enum PartFailure {
    // The server refused it (441) every time it was tried.
    Rejected(TryFault),
    // Checks never found it.
    Missing,
    // Its connection failed under it every time it was sent.
    Resends(TryFault),
    // A send was lost (its connection after some of the body, or its reply
    // with no check finding it) `SendLimits::lost_sends_per_id` times under each of its
    // Message-IDs, the last of `SendLimits::lost_send_reposts` new ones included.
    ConnectionDrops(TryFault),
    // As `ConnectionDrops`, but the server answered the last send with an
    // error rather than losing it: its reply, code and text, or what was
    // wrong with an answer that could not be read.
    ServerErrors(TryFault),
}

// Why the part failed, for the operator.
impl std::fmt::Display for PartFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rejected(error) => write!(f, "the server refused it: {error}"),
            Self::Missing => f.write_str("checks did not find it on the server"),
            Self::Resends(error) => write!(f, "it was sent too many times, last: {error}"),
            Self::ConnectionDrops(error) => {
                write!(f, "its connection was lost too many times, last: {error}")
            }
            Self::ServerErrors(error) => {
                write!(f, "the server answered with too many errors, last: {error}")
            }
        }
    }
}

// Why a post failed. The code is what callers store and show; it never
// changes once released.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostFailureReason {
    // The server refused the article.
    Rejected,
    // No check found it on the server.
    CheckNeverFound,
    // It was sent too many times.
    ResendsExhausted,
    // Its connection was lost too many times.
    LostSendsExhausted,
    // The server answered with too many errors.
    ServerErrorsExhausted,
    PlanInvalid,
    InputChanged,
    InputUnreadable,
    ArticleUnbuildable,
    BufferExhausted,
    ServerRefused,
    NotPermitted,
    Cancelled,
    NzbUnwritable,
    NzbFaults,
    CheckpointMismatch,
    StateSaveFailed,
}

impl PostFailureReason {
    pub const ALL: [Self; 17] = [
        Self::Rejected,
        Self::CheckNeverFound,
        Self::ResendsExhausted,
        Self::LostSendsExhausted,
        Self::ServerErrorsExhausted,
        Self::PlanInvalid,
        Self::InputChanged,
        Self::InputUnreadable,
        Self::ArticleUnbuildable,
        Self::BufferExhausted,
        Self::ServerRefused,
        Self::NotPermitted,
        Self::Cancelled,
        Self::NzbUnwritable,
        Self::NzbFaults,
        Self::CheckpointMismatch,
        Self::StateSaveFailed,
    ];

    pub const fn code(self) -> &'static str {
        match self {
            Self::Rejected => "REJECTED",
            Self::CheckNeverFound => "CHECK_NEVER_FOUND",
            Self::ResendsExhausted => "RESENDS_EXHAUSTED",
            Self::LostSendsExhausted => "LOST_SENDS_EXHAUSTED",
            Self::ServerErrorsExhausted => "SERVER_ERRORS_EXHAUSTED",
            Self::PlanInvalid => "PLAN_INVALID",
            Self::InputChanged => "INPUT_CHANGED",
            Self::InputUnreadable => "INPUT_UNREADABLE",
            Self::ArticleUnbuildable => "ARTICLE_UNBUILDABLE",
            Self::BufferExhausted => "BUFFER_EXHAUSTED",
            Self::ServerRefused => "SERVER_REFUSED",
            Self::NotPermitted => "NOT_PERMITTED",
            Self::Cancelled => "CANCELLED",
            Self::NzbUnwritable => "NZB_UNWRITABLE",
            Self::NzbFaults => "NZB_FAULTS",
            Self::CheckpointMismatch => "CHECKPOINT_MISMATCH",
            Self::StateSaveFailed => "STATE_SAVE_FAILED",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|reason| reason.code() == code)
    }
}

impl PartFailure {
    // Why the part failed.
    pub fn reason(&self) -> PostFailureReason {
        match self {
            Self::Rejected(_) => PostFailureReason::Rejected,
            Self::Missing => PostFailureReason::CheckNeverFound,
            Self::Resends(_) => PostFailureReason::ResendsExhausted,
            Self::ConnectionDrops(_) => PostFailureReason::LostSendsExhausted,
            Self::ServerErrors(_) => PostFailureReason::ServerErrorsExhausted,
        }
    }
}

// Where a part's last try stood when it went wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostStage {
    // Opening the connection.
    Dial,
    // Logging in.
    Login,
    // The POST, before the article.
    AtPost,
    // Sending the article.
    Sending,
    // Waiting for the reply to the article.
    AwaitingReply,
    // Checking for the article (STAT, then HEAD).
    Check,
}

impl PostStage {
    pub const ALL: [Self; 6] = [
        Self::Dial,
        Self::Login,
        Self::AtPost,
        Self::Sending,
        Self::AwaitingReply,
        Self::Check,
    ];

    pub fn from_code(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|stage| stage.code() == code)
    }

    // The stage as a stable code.
    pub const fn code(self) -> &'static str {
        match self {
            Self::Dial => "DIAL",
            Self::Login => "LOGIN",
            Self::AtPost => "AT_POST",
            Self::Sending => "SENDING",
            Self::AwaitingReply => "AWAITING_REPLY",
            Self::Check => "CHECK",
        }
    }
}

// The most characters of a server's reply kept with a failed part.
pub const MAX_REPLY_TEXT_CHARS: usize = 200;

// A server's reply text as kept with a failed part: control characters
// removed, at most `MAX_REPLY_TEXT_CHARS` characters.
pub fn reply_text(text: &str) -> String {
    text.chars()
        .filter(|c| !c.is_control())
        .take(MAX_REPLY_TEXT_CHARS)
        .collect()
}

// A server's reply as it is quoted in an error's text: its own code and text.
fn reply_line(code: u16, text: &str) -> String {
    format!("{code} {}", reply_text(text)).trim_end().to_owned()
}

// The last try of a part that failed: where it went and what came back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedTry {
    // The host of the server it went to, when it went to one.
    pub server: Option<String>,
    // The Message-ID it went under; none for a try of no article (a login
    // the server refused).
    pub message_id: Option<String>,
    pub stage: PostStage,
    // The server's last reply to it, code and text (see `reply_text`).
    pub reply: Option<(u16, String)>,
    // POSTs of the part in this run, and the Message-IDs it has had; none
    // for a try of no article.
    pub sends: Option<u32>,
    pub ids: Option<u32>,
}

// Why every server a job may post to will not take it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerRefusal {
    // A server refused the account or its login.
    Account,
    // A server does not allow posting (440, 500 or 483).
    NotPermitted,
}

impl std::fmt::Display for ServerRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Account => "the account or its login",
            Self::NotPermitted => "posting not permitted",
        })
    }
}

// Where a saved checkpoint does not describe the job it is resumed for.
// Parts are counted from zero here and from one in the text.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CheckpointMisfit {
    #[error("{saved} files, the job has {job}")]
    Files { saved: usize, job: usize },
    #[error("{name} has {count} parts, the checkpoint {saved}")]
    Parts {
        name: String,
        count: u32,
        saved: u32,
    },
    #[error("mark {mark} past the {count} parts of {name}")]
    Mark { name: String, count: u32, mark: u32 },
    #[error("part {} of {name} is past its {count}", u64::from(*.part) + 1)]
    ExceptionPart { name: String, count: u32, part: u32 },
    #[error("part {} of {name} is on try {attempt}, past the job's reposts", u64::from(*.part) + 1)]
    Attempt {
        name: String,
        part: u32,
        attempt: u32,
    },
    #[error("part {} of {name} owes a check past its {count}", u64::from(*.part) + 1)]
    OwedPart { name: String, count: u32, part: u32 },
    // The file changed since the run that saved the checkpoint.
    #[error("{name} does not hash as it did when it was posted")]
    Hash { name: String },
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
    // A part read again to be sent again is not what was first sent.
    #[error("part {part} of {name} changed since it was first sent")]
    PartChanged { name: String, part: u32 },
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
    // Every server the job may post to refused it: the job is held, its
    // state kept, until the servers change or it is resumed.
    #[error("every server refused the job ({refusal}): {why}")]
    ServersRefused {
        refusal: ServerRefusal,
        why: TryFault,
        // Where the last refusal came, and what the server said, when it
        // answered.
        at: Option<Box<FailedTry>>,
    },
    #[error("part {part} of {name} was not delivered: {why}")]
    PartFailed {
        name: String,
        part: u32,
        why: PartFailure,
        // Its last try, when it had one.
        at: Option<Box<FailedTry>>,
    },
    #[error("cancelled")]
    Cancelled,
    #[error("the NZB could not be written: {0}")]
    NzbUnwritable(NzbError),
    #[error("the written NZB does not describe the post: {} faults", .0.len())]
    NzbFaults(Vec<NzbCheckFault>),
    #[error("the checkpoint does not fit the job: {0}")]
    Checkpoint(CheckpointMisfit),
    #[error("the job's state could not be saved: {0}")]
    StateSaveFailed(SaveFault),
}

impl PostJobError {
    // Why the post ended, as a stable code: what a caller decides on beside
    // the job's error code.
    pub fn reason(&self) -> PostFailureReason {
        match self {
            Self::PartFailed { why, .. } => why.reason(),
            Self::NoFiles | Self::NoLanes | Self::LineLength(_) | Self::Geometry { .. } => {
                PostFailureReason::PlanInvalid
            }
            Self::SizeChanged { .. } | Self::PartChanged { .. } => PostFailureReason::InputChanged,
            Self::Open { .. } | Self::Read { .. } => PostFailureReason::InputUnreadable,
            Self::Article { .. } => PostFailureReason::ArticleUnbuildable,
            Self::Buffer(_) => PostFailureReason::BufferExhausted,
            Self::ServersRefused {
                refusal: ServerRefusal::Account,
                ..
            } => PostFailureReason::ServerRefused,
            Self::ServersRefused {
                refusal: ServerRefusal::NotPermitted,
                ..
            } => PostFailureReason::NotPermitted,
            Self::Cancelled => PostFailureReason::Cancelled,
            Self::NzbUnwritable(_) => PostFailureReason::NzbUnwritable,
            Self::NzbFaults(_) => PostFailureReason::NzbFaults,
            Self::Checkpoint(_) => PostFailureReason::CheckpointMismatch,
            Self::StateSaveFailed(_) => PostFailureReason::StateSaveFailed,
        }
    }

    // The last try of the part that was not delivered, when it had one; for
    // servers that refused the job, where the last refusal came.
    pub fn failed_try(&self) -> Option<&FailedTry> {
        match self {
            Self::PartFailed { at, .. } | Self::ServersRefused { at, .. } => at.as_deref(),
            _ => None,
        }
    }
}

// The bytes one article of `article_bytes` takes from the posting buffer
// while it waits to be sent and is sent: the most its encoding, with its
// `=ybegin` and `=yend` lines and a yEnc name of `name_bytes`, can take. A
// line length an article may not have is refused: past `MAX_LINE_LENGTH` an
// escape at a line's end could carry it over 998 octets.
pub fn article_reservation_bytes(
    article_bytes: u64,
    line_length: usize,
    name_bytes: usize,
) -> Result<u64, PostJobError> {
    if !(MIN_LINE_LENGTH..=MAX_LINE_LENGTH).contains(&line_length) {
        return Err(PostJobError::LineLength(line_length));
    }
    let encoder =
        BodyEncoder::new(line_length).map_err(|_| PostJobError::LineLength(line_length))?;
    let raw = usize::try_from(article_bytes).unwrap_or(usize::MAX);
    Ok((YBEGIN_BYTES + name_bytes + encoder.max_output(raw) + TAIL_BYTES) as u64)
}

// The yEnc name bytes an article reservation is counted for at a job's
// start: the longest of its names, and at least a derived name's.
fn longest_name(job: &PostJob) -> usize {
    job.files
        .iter()
        .map(|file| file.name.len())
        .max()
        .unwrap_or(0)
        .max(64)
}

// What is posted: a job, and the folder its files are below.
#[derive(Clone, Copy)]
pub struct PostInput<'a> {
    pub job: &'a PostJob,
    pub source: &'a dyn SourceFiles,
}

// Post `input`'s files on lanes from `lanes`, and write their NZB. The NZB is
// returned only when `check_posted_nzb` finds no fault in it. A cancel ends
// every wait at once; an article being sent is finished and recorded, and
// nothing new starts. An article whose write waits for its egress's upload
// rate is cut there instead: its lane is dropped, and it is not recorded.
//
// Articles are reserved from `buffer` from when they are encoded until they
// have been sent. No more posting workers are started than the buffer holds
// articles.
pub fn post_files<L: PostingLanes, C: Clock>(
    input: PostInput<'_>,
    lanes: &L,
    clock: &C,
    buffer: &PostingBuffer,
    progress: &PostProgress,
    cancel: &PostCancel,
) -> Result<PostedJob, PostJobError> {
    post_files_resumable(
        input,
        lanes,
        clock,
        buffer,
        progress,
        cancel,
        PostResume::NONE,
    )
}

// `post_files`, starting from `resume.prior` and saving to `resume.sink`.
// One pipeline worker reads every file, in order.
pub fn post_files_resumable<'a, L: PostingLanes, C: Clock>(
    input: PostInput<'a>,
    lanes: &'a L,
    clock: &'a C,
    buffer: &'a PostingBuffer,
    progress: &'a PostProgress,
    cancel: &'a PostCancel,
    resume: PostResume<'a>,
) -> Result<PostedJob, PostJobError> {
    let PostInput { job, source } = input;
    let owners = vec![0; job.files.len()];
    let files = &job.files;
    let worker = move |feed: &Feed<'_, 'a, C>| -> Result<(), PostJobError> {
        feed.written(u64::MAX);
        for (index, file) in files.iter().enumerate() {
            if !feed.open(index as u32, source, &file.path, file.size)? {
                return Ok(());
            }
        }
        feed.post();
        Ok(())
    };
    let run = Run {
        job,
        lanes,
        clock,
        buffer,
        progress,
        cancel,
        resume,
    };
    match run.post(&owners, vec![Box::new(worker)]) {
        Ok(posted) => Ok(posted),
        Err(Halt::Post(error) | Halt::Worker(error)) => Err(error),
    }
}

// What a run is given.
pub(crate) struct Run<'a, L, C> {
    pub(crate) job: &'a PostJob,
    pub(crate) lanes: &'a L,
    pub(crate) clock: &'a C,
    pub(crate) buffer: &'a PostingBuffer,
    pub(crate) progress: &'a PostProgress,
    pub(crate) cancel: &'a PostCancel,
    pub(crate) resume: PostResume<'a>,
}

// Why a run ended short.
#[derive(Debug)]
pub(crate) enum Halt<E> {
    Post(PostJobError),
    // A pipeline worker failed first.
    Worker(E),
}

// A pipeline worker: given its feed, it opens its files, ships them, and
// returns once they are delivered, or the job stopped.
pub(crate) type PipelineWorker<'s, 'b, C, E> =
    Box<dyn FnOnce(&Feed<'_, 'b, C>) -> Result<(), E> + Send + 's>;

// `work` as a pipeline worker of a run lent its files for `'b`.
pub(crate) fn pipeline_worker<'s, 'b, C, E>(
    work: impl FnOnce(&Feed<'_, 'b, C>) -> Result<(), E> + Send + 's,
) -> PipelineWorker<'s, 'b, C, E> {
    Box::new(work)
}

impl<'a, L: PostingLanes, C: Clock> Run<'a, L, C> {
    // Post the job's files: file `i` belongs to the pipeline worker
    // `owners[i]`, one of `workers`. The ledger, the posting workers and the
    // pipeline workers start together. A worker's error stops the job, and
    // is returned unless the job stopped on its own first.
    pub(crate) fn post<'s, E: Send>(
        &self,
        owners: &[u32],
        workers: Vec<PipelineWorker<'s, 'a, C, E>>,
    ) -> Result<PostedJob, Halt<E>> {
        self.post_keeping_accepted(owners, workers, None)
    }

    // `post`, and when the run fails on a part or a worker after a server
    // accepted some of its articles, or its NZB fails its checks, the NZB of
    // what was accepted into `accepted`: see `accepted_nzb`.
    pub(crate) fn post_keeping_accepted<'s, E: Send>(
        &self,
        owners: &[u32],
        workers: Vec<PipelineWorker<'s, 'a, C, E>>,
        mut accepted: Option<&mut Option<Vec<u8>>>,
    ) -> Result<PostedJob, Halt<E>> {
        let job = self.job;
        if job.files.is_empty() {
            return Err(Halt::Post(PostJobError::NoFiles));
        }
        if job.lane_count == 0 {
            return Err(Halt::Post(PostJobError::NoLanes));
        }
        let per_article =
            article_reservation_bytes(job.largest_part(), job.line_length, longest_name(job))
                .map_err(Halt::Post)?;
        let budget = self.buffer.budget();
        if per_article > budget {
            return Err(Halt::Post(PostJobError::Buffer(OverBudget {
                asked: per_article,
                budget,
            })));
        }
        if let Some(prior) = self.resume.prior
            && prior.files.len() != job.files.len()
        {
            return Err(Halt::Post(PostJobError::Checkpoint(
                CheckpointMisfit::Files {
                    saved: prior.files.len(),
                    job: job.files.len(),
                },
            )));
        }
        let posting_workers = usize::try_from(budget / per_article)
            .map_or(job.lane_count, |fit| fit.clamp(1, job.lane_count));

        // The run's own cancel: the caller's cancel, or the job stopping,
        // ends every wait, recovery creation included.
        let inner = PostCancel::new();
        let ledger = Ledger::new(self, owners, workers.len());
        ledger
            .shared
            .lock()
            .set_servers(self.lanes.servers(), &self.lanes.stable_ids());
        let weak = Arc::downgrade(&ledger.shared);
        self.clock.on_move(Arc::new(move || {
            if let Some(shared) = weak.upgrade() {
                shared.wake();
            }
        }));
        let weak = Arc::downgrade(&ledger.shared);
        self.lanes.on_change(Arc::new(move || {
            if let Some(shared) = weak.upgrade() {
                shared.wake();
            }
        }));
        let weak = Arc::downgrade(&ledger.shared);
        let on_cancel = self.cancel.on_cancel(Arc::new(move || {
            if let Some(shared) = weak.upgrade() {
                shared.cancelled();
            }
        }));
        if self.cancel.is_cancelled() {
            ledger.shared.cancelled();
        }
        let encoder = Encoder::new(self.buffer, job.line_length, &ledger);
        let worker_error: Mutex<Option<E>> = Mutex::new(None);
        std::thread::scope(|scope| {
            if self.resume.sink.is_some() {
                scope.spawn(|| ledger.save_thread(self));
            }
            for _ in 0..posting_workers {
                scope.spawn(|| poster::posting_worker(self, &ledger));
            }
            for (owner, work) in workers.into_iter().enumerate() {
                let feed = Feed::new(
                    job,
                    self.clock,
                    self.progress,
                    &ledger,
                    &encoder,
                    owner as u32,
                    &inner,
                );
                let worker_error = &worker_error;
                let ledger = &ledger;
                scope.spawn(move || {
                    if let Err(error) = work(&feed) {
                        let mut slot = worker_error.lock().unwrap_or_else(PoisonError::into_inner);
                        if slot.is_none() {
                            *slot = Some(error);
                        }
                        drop(slot);
                        ledger.worker_failed();
                    }
                });
            }
            // Wait for the end, then end every wait: the buffer's, the
            // recovery's and the lanes'.
            ledger.wait_finished(self);
            inner.cancel();
            self.buffer.wake_waiters();
        });
        drop(on_cancel);
        // Every lane is done: the job is held no more.
        self.progress.holds.ended();
        let worker_error = worker_error
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        let shared = Arc::clone(&ledger.shared);
        let ended = ledger.into_finished();
        // A job held for its servers resumes and writes the whole NZB.
        let failed = match &ended {
            Err(Ended::Stopped(PostJobError::ServersRefused { .. })) => false,
            Err(Ended::Stopped(_) | Ended::WorkerFailed) => true,
            _ => false,
        };
        if let (Some(slot), true) = (accepted.as_deref_mut(), failed) {
            *slot = self.accepted_nzb(&shared.lock());
        }
        match ended {
            Ok(files) => {
                let pins = staged_pins(&shared.lock().staging);
                self.finish(files, &pins, accepted).map_err(Halt::Post)
            }
            Err(Ended::Stopped(error)) => Err(Halt::Post(error)),
            Err(Ended::WorkerFailed) => match worker_error {
                Some(error) => Err(Halt::Worker(error)),
                None => Err(Halt::Post(PostJobError::Cancelled)),
            },
            Err(Ended::Cancelled) => Err(Halt::Post(PostJobError::Cancelled)),
        }
    }

    // The NZB of a run that failed: each opened file's parts a server
    // accepted, whether or not a check has found them yet, under the id it
    // accepted, whose article size is known. A part a check found missing is
    // left out. A part an earlier run delivered whose article this run has
    // not read again has no size, and is left out, as is a part an earlier
    // run sent that this run's check has not answered: the checkpoint keeps
    // neither size. The head carries `INCOMPLETE_META` first, then the
    // whole-file hashes of every listed file whose hashes are known: read
    // whole by this run, or, for a file this run has not read again, as the
    // checkpoint it resumed from holds them. A PAR2 index file listed with
    // its hashes also carries its BLAKE3 index pin, after them. `None` when
    // nothing qualifies, or the document is not well formed.
    fn accepted_nzb(&self, state: &ledger::State) -> Option<Vec<u8>> {
        let job = self.job;
        let total_files = u32::try_from(job.files.len()).unwrap_or(u32::MAX);
        let pins = staged_pins(&state.staging);
        let mut nzb_files = Vec::new();
        let mut hash_entries = Vec::new();
        let mut pin_entries = Vec::new();
        for (index, (file, held)) in job.files.iter().zip(&state.files).enumerate() {
            let Some(opened) = held.opened.as_ref() else {
                continue;
            };
            let reference = FileRef {
                index: u32::try_from(index).unwrap_or(u32::MAX),
                total_files,
                real_name: &file.name,
                parts: opened.parts.count(),
                file_size: opened.parts.file_size(),
            };
            let segments: Vec<NzbSegment> = (0..opened.parts.count())
                .filter_map(|part| {
                    let bytes = opened.encoded_bytes.get(part as usize).copied()?;
                    if !(opened.delivered.get(part) || opened.accepted.get(part)) || bytes == 0 {
                        return None;
                    }
                    let message_id = match held.server_ids.get(&part) {
                        Some(id) => id.clone(),
                        None => {
                            job.identity
                                .article(&reference, part, held.attempt(part))
                                .message_id
                        }
                    };
                    Some(NzbSegment {
                        number: part + 1,
                        bytes,
                        message_ids: vec![message_id],
                    })
                })
                .collect();
            if segments.is_empty() {
                continue;
            }
            let known = held
                .hashes
                .or_else(|| held.prior.as_ref().and_then(|prior| prior.hashes));
            if let Some(hashes) = known {
                hash_entries.push((file.name.as_str(), hashes.crc32, hashes.blake3));
                if let Some((_, pin)) = pins.iter().find(|(name, _)| *name == file.name) {
                    pin_entries.push((file.name.as_str(), *pin));
                }
            }
            nzb_files.push(NzbFile {
                poster: job.identity.article(&reference, 0, held.attempt(0)).from,
                subject: job.identity.nzb_subject(&reference),
                date: held.first_accepted.unwrap_or(job.date_unix),
                groups: job.groups.clone(),
                segments,
            });
        }
        if nzb_files.is_empty() {
            return None;
        }
        let mut tags = file_hash_tags(&hash_entries);
        tags.extend(par2_pin_tags(&pin_entries));
        incomplete_nzb(Nzb {
            meta: NzbMeta {
                title: job.title.clone(),
                tags,
                password: job.nzb_password.clone(),
                ..NzbMeta::default()
            },
            files: nzb_files,
        })
    }

    // The delivered files, their NZB, and the check that it describes them.
    // `pins` are the BLAKE3 index pins of the PAR2 index files the job made,
    // by name; the head carries each after the whole-file hashes. An NZB that
    // fails the check goes to `accepted`, marked incomplete, when it is well
    // formed.
    fn finish(
        &self,
        files: Vec<FinishedFile>,
        pins: &[(String, [u8; 32])],
        accepted: Option<&mut Option<Vec<u8>>>,
    ) -> Result<PostedJob, PostJobError> {
        let job = self.job;
        let total_files = u32::try_from(job.files.len()).unwrap_or(u32::MAX);
        let mut delivered = Vec::with_capacity(files.len());
        let mut nzb_files = Vec::with_capacity(files.len());
        let mut manifest = Vec::with_capacity(files.len());
        for (index, (file, done)) in job.files.iter().zip(files).enumerate() {
            let parts = done.parts.count();
            let reference = FileRef {
                index: u32::try_from(index).unwrap_or(u32::MAX),
                total_files,
                real_name: &file.name,
                parts,
                file_size: done.parts.file_size(),
            };
            // Each file's poster: the From of its first article.
            let poster = job.identity.article(&reference, 0, done.attempt(0)).from;
            let message_ids: Vec<String> = (0..parts)
                .map(|part| done.message_id(job, &reference, part))
                .collect();
            nzb_files.push(NzbFile {
                poster,
                subject: job.identity.nzb_subject(&reference),
                date: done.first_accepted.unwrap_or(job.date_unix),
                groups: job.groups.clone(),
                segments: message_ids
                    .iter()
                    .zip(&done.encoded_bytes)
                    .enumerate()
                    .map(|(part, (id, &bytes))| NzbSegment {
                        number: u32::try_from(part + 1).unwrap_or(u32::MAX),
                        bytes,
                        message_ids: vec![id.clone()],
                    })
                    .collect(),
            });
            manifest.push(PostedFile {
                name: file.name.clone(),
                size: done.parts.file_size(),
                cut: done.parts.posted_cut(),
                crc32: done.hashes.crc32,
                blake3: done.hashes.blake3,
                par2_blake3_pin: pins
                    .iter()
                    .find(|(name, _)| *name == file.name)
                    .map(|&(_, pin)| pin),
                parts: message_ids
                    .iter()
                    .zip(&done.encoded_bytes)
                    .map(|(id, &encoded_bytes)| PostedPart::Delivered {
                        message_ids: vec![id.clone()],
                        encoded_bytes,
                    })
                    .collect(),
            });
            delivered.push(DeliveredFile {
                name: file.name.clone(),
                message_ids,
                encoded_bytes: done.encoded_bytes,
                crc32: done.hashes.crc32,
                blake3: done.hashes.blake3,
            });
        }
        let hash_entries: Vec<(&str, u32, [u8; 32])> = delivered
            .iter()
            .map(|file| (file.name.as_str(), file.crc32, file.blake3))
            .collect();
        let pin_entries: Vec<(&str, [u8; 32])> = manifest
            .iter()
            .filter_map(|file| Some((file.name.as_str(), file.par2_blake3_pin?)))
            .collect();
        let mut tags = file_hash_tags(&hash_entries);
        tags.extend(par2_pin_tags(&pin_entries));
        let nzb = Nzb {
            meta: NzbMeta {
                title: job.title.clone(),
                tags,
                password: job.nzb_password.clone(),
                ..NzbMeta::default()
            },
            files: nzb_files,
        };
        let manifest = PostedManifest {
            files: manifest,
            groups: job.groups.clone(),
            password_in_nzb: job.nzb_password.clone(),
        };
        let bytes = write_nzb(&nzb).map_err(PostJobError::NzbUnwritable)?;
        let faults = check_posted_nzb(&bytes, &manifest);
        if !faults.is_empty() {
            if let Some(slot) = accepted {
                *slot = incomplete_nzb(nzb);
            }
            return Err(PostJobError::NzbFaults(faults));
        }
        Ok(PostedJob {
            files: delivered,
            nzb: bytes,
        })
    }
}

// The BLAKE3 index pins of the files the job made in staging, by name: one
// for a PAR2 set written with the index, none otherwise.
fn staged_pins(staging: &[RecoveryFile]) -> Vec<(String, [u8; 32])> {
    staging
        .iter()
        .filter_map(|file| Some((file.name.clone(), file.par2_blake3_pin?)))
        .collect()
}

// `nzb` written as a failed job's NZB: `INCOMPLETE_META` as the head's first
// tag, once. `None` when it cannot be written or is not well formed.
fn incomplete_nzb(mut nzb: Nzb) -> Option<Vec<u8>> {
    nzb.meta.tags.retain(|(key, _)| key != INCOMPLETE_META);
    nzb.meta.tags.insert(
        0,
        (INCOMPLETE_META.to_owned(), INCOMPLETE_META_VALUE.to_owned()),
    );
    let bytes = write_nzb(&nzb).ok()?;
    check_nzb_well_formed(&bytes).is_empty().then_some(bytes)
}

// A complete NZB, `bytes`, written again as a failed job's NZB: for a job
// whose every article was accepted but which failed after its NZB was made.
pub(crate) fn mark_incomplete(bytes: &[u8]) -> Option<Vec<u8>> {
    incomplete_nzb(parse_nzb(bytes).ok()?)
}

// The articles an NZB, `bytes`, lists: its segments, over its files.
pub(crate) fn nzb_articles(bytes: &[u8]) -> u64 {
    parse_nzb(bytes).map_or(0, |nzb| {
        nzb.files
            .iter()
            .map(|file| file.segments.len() as u64)
            .sum()
    })
}

// The loopback server, clock and harness here are shared with the job's
// tests.
#[cfg(test)]
pub(crate) mod tests;
