// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The ledger: one record of every file the job posts, declared up front in
// the job's order, and of every part: shipped, delivered, waiting to be
// shipped again by its owner, or failed for good, which stops the job. Every
// answer about an article comes here, and the rules below decide what
// follows. The ready stack and the checks waiting for a lane live under the
// same lock, so a posting worker waits on one thing.

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use weaver_nntp::plan_timing::timing;
use weaver_nntp::pool::ServerId;
use weaver_nntp::transfer::StableServerId;
use weaver_nntp::upload::UploadWatch;
use weaver_nntp::{NntpError, PostDisposition, PostFailure, PostPoint, PostVerdict};

use super::checkpoint::SaveState;
use super::stack::{ReadyArticle, Stack};
use super::{
    CHECK_BATCH, FailedTry, FileCheckpoint, IDLE_LANE_HOLD, PartFailure, PostJob, PostJobError,
    PostProgress, PostStage, Run, ServerRefusal, WholeFileHashes, reply_line, reply_text,
};
use crate::archive::ArchiveCheckpoint;
use crate::buffer::Reservation;
use crate::cancel::StopSignal;
use crate::clock::{Clock, Woken};
use crate::delivered::DeliveredParts;
use crate::geometry::FileParts;
use crate::holds::{PostHold, PostHoldCode};
use crate::identity::FileRef;
use crate::lanes::PostingLanes;
use crate::resume::RecoveryFile;
use crate::send_limits::send_limits;

// How often a part has been tried, carried with it from try to try.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Tries {
    pub(super) resends: u32,
    pub(super) rejected: u32,
    pub(super) rejected_reposts: u32,
    pub(super) missing_reposts: u32,
    // Sends lost under the part's current id: a connection lost after some
    // of the body was sent, or a lost reply a check did not find.
    pub(super) lost_sends: u32,
    // New ids the part was given for those.
    pub(super) lost_send_reposts: u32,
    // The reply to a post under the part's current id was lost, so a 441
    // to it may be the server holding that post: asked with STAT first.
    pub(super) reply_lost: bool,
    // POSTs of the part in this run, answered or not.
    pub(super) sends: u32,
}

// A part to ship, under the Message-ID of `attempt`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Post {
    pub(crate) file: u32,
    pub(crate) part: u32,
    pub(crate) attempt: u32,
    pub(super) tries: Tries,
    // The part's CRC32 as this run first read it, once it was encoded: a
    // resend reads the part again and must find the same bytes.
    pub(super) read_crc32: Option<u32>,
}

impl Post {
    pub(super) fn first(file: u32, part: u32, attempt: u32) -> Self {
        Self {
            file,
            part,
            attempt,
            tries: Tries::default(),
            read_crc32: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CheckKind {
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
    // The article was refused after it was sent (441 or 437): is it there
    // under the id it was refused under, before it is sent again under that
    // id or a new one?
    BeforeNewId,
}

// What went wrong with a post, kept with the check made before it is acted
// on: the error, the stage it came at, the server's reply, when it gave
// one, and whether it answered at all (see `At`).
#[derive(Debug, Clone)]
pub(super) struct Cause {
    pub(super) error: String,
    pub(super) stage: PostStage,
    pub(super) reply: Option<(u16, String)>,
    pub(super) answered: bool,
}

#[derive(Debug, Clone)]
pub(super) struct Check {
    pub(super) post: Post,
    pub(super) kind: CheckKind,
    // The server that took the post, and the only one the check is asked
    // of; none for a checkpoint's part, which any server may be asked about.
    pub(super) server: Option<StableServerId>,
    pub(super) message_id: String,
    pub(super) encoded_bytes: u32,
    // 1-based check of the article.
    pub(super) try_number: u32,
    pub(super) due: Duration,
    // For `BeforeResend`, what came of the post; for `AfterRejection` and
    // `BeforeNewId`, the server's refusal.
    pub(super) cause: Option<Box<Cause>>,
}

// The checks one server is to answer, or any server (`server` none), each
// kind in the order it falls due.
#[derive(Debug, Clone, Default)]
pub(super) struct ServerChecks {
    server: Option<StableServerId>,
    // Taken at once: before a resend or a new id, a checkpoint's, and those
    // a lane failed under.
    now: VecDeque<Check>,
    // First checks and later ones.
    first: VecDeque<Check>,
    later: VecDeque<Check>,
    // Posting workers holding a lane on the server that wait for work.
    waiting: u32,
}

impl ServerChecks {
    fn due(&self, now: Duration) -> bool {
        !self.now.is_empty()
            || self.first.front().is_some_and(|check| check.due <= now)
            || self.later.front().is_some_and(|check| check.due <= now)
    }

    fn next_due(&self) -> Option<Duration> {
        let first = self.first.front().map(|check| check.due);
        let later = self.later.front().map(|check| check.due);
        match (first, later) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    fn is_empty(&self) -> bool {
        self.now.is_empty() && self.first.is_empty() && self.later.is_empty()
    }

    // Up to `room` checks due at `now`, into `taken`: those to take at once
    // first.
    fn take_due(&mut self, now: Duration, room: usize, taken: &mut Vec<Check>) {
        while taken.len() < room {
            let next = if !self.now.is_empty() {
                self.now.pop_front()
            } else if self.first.front().is_some_and(|check| check.due <= now) {
                self.first.pop_front()
            } else if self.later.front().is_some_and(|check| check.due <= now) {
                self.later.pop_front()
            } else {
                None
            };
            match next {
                Some(check) => taken.push(check),
                None => break,
            }
        }
    }
}

// A server set aside after it refused the job.
#[derive(Debug, Clone, Copy)]
pub(super) struct SetAside {
    refusal: ServerRefusal,
    // Until when; none for the rest of the run.
    until: Option<Duration>,
}

impl SetAside {
    // The hold a lane waiting on the server shows.
    fn code(self) -> PostHoldCode {
        match self.refusal {
            ServerRefusal::NotPermitted => PostHoldCode::PostingNotPermitted,
            ServerRefusal::Account => PostHoldCode::ServerRefused,
        }
    }
}

// A posting worker's lane: the server's pool index and its stable id.
#[derive(Debug, Clone, Copy)]
pub(super) struct LaneOn {
    pub(super) server: ServerId,
    pub(super) stable: StableServerId,
}

// Where a try of a part stood when it went wrong: what a failure of the
// part on it reports.
#[derive(Debug, Clone, Copy)]
pub(super) struct At<'s> {
    pub(super) server: ServerId,
    pub(super) message_id: &'s str,
    pub(super) stage: PostStage,
    pub(super) reply: Option<(u16, &'s str)>,
    // The server answered: `reply` holds what it said, or nothing when the
    // answer could not be read.
    pub(super) answered: bool,
}

impl<'s> At<'s> {
    fn check(server: ServerId, check: &'s Check) -> Self {
        Self {
            server,
            message_id: &check.message_id,
            stage: PostStage::Check,
            reply: None,
            answered: false,
        }
    }

    // A check that did not find the article: what came of the post (the
    // server's refusal, or its answer to the post) is what failed it.
    fn caused(server: ServerId, check: &'s Check) -> Self {
        match &check.cause {
            Some(cause) => Self {
                server,
                message_id: &check.message_id,
                stage: cause.stage,
                reply: cause
                    .reply
                    .as_ref()
                    .map(|(code, text)| (*code, text.as_str())),
                answered: cause.answered,
            },
            None => Self::check(server, check),
        }
    }
}

impl Cause {
    fn of(error: String, at: &At<'_>) -> Box<Self> {
        Box::new(Self {
            error,
            stage: at.stage,
            reply: at.reply.map(|(code, text)| (code, reply_text(text))),
            answered: at.answered,
        })
    }
}

// The stage a post failure at `point` was at.
fn stage_of(point: PostPoint) -> PostStage {
    match point {
        PostPoint::BeforeArticle => PostStage::AtPost,
        PostPoint::Sending => PostStage::Sending,
        PostPoint::AwaitingReply => PostStage::AwaitingReply,
    }
}

// The refusal a server's answer `disposition` is, when it refuses the job.
pub(super) fn refusal_of(disposition: PostDisposition) -> Option<ServerRefusal> {
    match disposition {
        PostDisposition::WaitForCredentials => Some(ServerRefusal::Account),
        PostDisposition::ServerRefusesPosting | PostDisposition::ServerConfiguration => {
            Some(ServerRefusal::NotPermitted)
        }
        _ => None,
    }
}

// What a pipeline worker does next.
pub(super) enum Task {
    // Read the part and ship it again. A last part of several carries its
    // file's CRC32.
    Resend {
        post: Post,
        parts: FileParts,
        file_crc32: Option<u32>,
    },
    // The next part in order: read it into the file's hashes, and ship it,
    // or only measure its article when it is delivered or a STAT decides it.
    Fresh {
        post: Post,
        parts: FileParts,
        ship: bool,
    },
    // Every part of the worker's files is delivered, or the job stopped.
    Done,
}

// What a posting worker does next.
pub(super) enum Work {
    Post(ReadyArticle),
    // Checks to ask: on the worker's lane, or for a worker with none, on a
    // lane of `dial` when they are one server's.
    Checks {
        checks: Vec<Check>,
        dial: Option<ServerId>,
    },
    // The worker's idle hold ended with nothing ready: it gives its lane
    // back.
    Idle,
    Exit,
}

// A file once its owner has opened it.
pub(super) struct Opened {
    pub(super) parts: FileParts,
    // The file's first part, counted over its owner's opened parts.
    pub(super) start: u64,
    pub(super) delivered: DeliveredParts,
    // Parts a checkpoint's STAT decides: read, but not shipped in order.
    pub(super) routed: DeliveredParts,
    // Parts a server accepted under the try on record, in this run,
    // whether or not a check has found them since; a part a check finds
    // missing leaves it. For a failed job's NZB.
    pub(super) accepted: DeliveredParts,
    pub(super) encoded_bytes: Vec<u32>,
}

pub(super) struct FileState {
    pub(super) owner: u32,
    pub(super) opened: Option<Opened>,
    // The checkpoint the run started from, until the file is opened.
    pub(super) prior: Option<FileCheckpoint>,
    // The try of each part past its first, and the id the server filed a
    // part under when it named its own: few, so kept by part.
    pub(super) attempts: HashMap<u32, u32>,
    pub(super) server_ids: HashMap<u32, String>,
    // Each part a server accepted that still owes its check, and that
    // server: see `FileCheckpoint::owed`.
    pub(super) owed: HashMap<u32, StableServerId>,
    // See `FileCheckpoint::first_accepted`.
    pub(super) first_accepted: Option<u64>,
    // Once the owner has read the whole file.
    pub(super) hashes: Option<WholeFileHashes>,
}

impl FileState {
    // A server accepted one of the file's articles at `at`, in Unix seconds.
    // Returns whether that is the file's first.
    fn accepted(&mut self, at: u64) -> bool {
        let first = self.first_accepted.is_none();
        if first {
            self.first_accepted = Some(at);
        }
        first
    }

    pub(super) fn attempt(&self, part: u32) -> u32 {
        self.attempts.get(&part).copied().unwrap_or(0)
    }

    fn is_last_of_several(&self, part: u32) -> bool {
        self.opened.as_ref().is_some_and(|opened| {
            let count = opened.parts.count();
            count > 1 && part + 1 == count
        })
    }
}

// One pipeline worker's place in the ledger.
pub(super) struct Owner {
    // Its files, in the job's order.
    pub(super) files: Vec<u32>,
    // How many of them it has opened, in order.
    pub(super) opened: usize,
    // Parts to read and ship again, before any fresh part.
    pub(super) resends: VecDeque<Post>,
    // Last parts to ship again once their file's CRC32 is known.
    waiting_last: Vec<Post>,
    // The next part in order: the file at `files[cursor]`, part `part`.
    cursor: usize,
    part: u32,
    // Parts of its opened files, and of those delivered.
    pub(super) total: u64,
    delivered: u64,
    // Its files read whole.
    hashed: usize,
    // No part at or past it, counted over its opened parts, is shipped;
    // the sink has seen it.
    pub(super) mark: u64,
    // A part waits for the mark to move.
    pub(super) blocked: bool,
    // No part at or past it, counted over its opened parts, is read: the
    // owner has not written it yet. See `Ledger::written`.
    pub(super) written: u64,
    // One past the furthest part, counted over its opened parts, the owner
    // shipped out of order with `claim`.
    ahead: u64,
    // Its worker holds a task from `next_task` and has not asked again.
    in_task: bool,
}

// What `State::claim` says of one part a worker would ship out of order.
pub(crate) enum Claim {
    // Ship it under this try.
    Ship(Post),
    // Delivered, or a checkpoint's STAT decides it: not shipped, only
    // measured under this try.
    Skip(Post),
    // At or past its owner's mark: not shipped until a save moves the mark.
    NotYet,
}

// The job's lanes on one server, and what it knows of the server's
// refusals before it is set aside.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct OnServer {
    // The job's lanes open on the server.
    live: u32,
    // The server refused the job on one connection and has taken no article
    // nor answered a check since: it is in doubt, not set aside. `true` once
    // no lane of it was left and one redial was allowed, whose refusal sets
    // it aside.
    doubt: Option<bool>,
    // That one redial has been dialled and has not yet ended: no other new
    // lane is dialled to the server until its refusal or answer.
    redial_out: bool,
}

// One server's connection faults in a row, and when its next new lane may be
// dialled.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Redial {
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
            .map(|since| since.saturating_add(timing().post_unreachable_after))
    }
}

// Whether `error` is the connection failing, not the server answering.
pub(super) fn connection_fault(error: &NntpError) -> bool {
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
pub(super) fn redial_delay(faults: u32) -> Duration {
    let doublings = faults.saturating_sub(1).min(31);
    let timing = timing();
    timing
        .post_redial_first
        .saturating_mul(1 << doublings)
        .min(timing.post_redial_cap)
}

// The try after `post`'s, unless it would pass the last try the job's
// reposts allow.
pub(super) fn next_attempt(job: &PostJob, post: &Post) -> Option<u32> {
    post.attempt
        .checked_add(1)
        .filter(|&attempt| attempt <= job.limits.max_attempt())
}

pub(super) struct State {
    pub(super) files: Vec<FileState>,
    pub(super) owners: Vec<Owner>,
    pub(super) ready: Stack,
    // The checks waiting, by the server to answer them: one entry per
    // server, and one for checks any server may answer. A few entries.
    checks: Vec<ServerChecks>,
    // Parts of the opened files, and of those delivered.
    pub(super) total: u64,
    delivered: u64,
    // Bytes of the opened files.
    bytes: u64,
    // Parts sent and not yet delivered that only a check can decide: those
    // a server took, and those a checkpoint's STAT is deciding.
    unchecked: u64,
    // Files opened, and files read whole.
    opened: usize,
    hashed: usize,
    pub(super) stop: Option<PostJobError>,
    // A pipeline worker failed: its error is the run's.
    worker_failed: bool,
    // The caller cancelled the run before it stopped on its own: whatever
    // fails after the cancel, the run ends cancelled.
    cancelled: bool,
    // Set when the job stops, so a wait for a lane ends with it.
    pub(super) signal: Arc<StopSignal>,
    // Set when the job stops or its lanes switch: every wait for a lane,
    // for room or for an egress ends on it. A new one comes with each
    // switch.
    pub(super) lane_signal: Arc<StopSignal>,
    // The lanes switch to new settings: no new article or check goes out,
    // and every lane goes back once its work is booked.
    pub(super) switching: bool,
    // Lanes held by posting workers, and lanes being opened.
    pub(super) lanes_open: u32,
    // Bumped each time a worker gives a lane back or discards one.
    pub(super) lane_returns: u64,
    // The last time the job was seen with something to send, or with an
    // article still to come: see `State::active`. A lane goes back only
    // once the job has had nothing since for `IDLE_LANE_HOLD`.
    busy_at: Duration,
    // Whether the job was active when last looked at.
    was_active: bool,
    // Posting workers holding a lane that wait in `next_work` for work. A
    // worker with no lane takes work only while there is none, so work goes
    // to a lane that is open before a new one is dialled.
    lanes_waiting: u32,
    // Posting workers with no lane that wait in `next_work` for work: one
    // of them dials a server whose checks are due.
    free_waiting: u32,
    // Workers with no lane dialling one for an article they handed back
    // first: no more dial for articles than there are articles ready.
    pub(super) article_dials: usize,
    // What the job knows of each server's egress, by its pool index, from
    // the last lane it opened there: `Some(None)` when that lane's route
    // meters no upload. A worker with no lane reads a hold here instead of
    // dialling to learn of it.
    watches: Vec<Option<Option<UploadWatch>>>,
    // Each server's redial backoff, by its pool index.
    redials: Vec<Redial>,
    // The servers lanes come from, when the lanes name them; see
    // `PostingLanes::servers`.
    servers: Vec<ServerId>,
    // Each server that refused the job in this run, and how, by its pool
    // index: set aside for `quiet` after its first refusal, for the rest of
    // the run after its second. With the last refusal's words, and where it
    // came.
    refused: Vec<Option<SetAside>>,
    // The job's lanes on each server, and its doubts of each, by its pool
    // index.
    on_servers: Vec<OnServer>,
    refusal_message: String,
    refusal_at: Option<Box<FailedTry>>,
    quiet: Duration,
    // Each server's host and stable id, by its pool index, from the last
    // lane the job opened there: the host is named in a failed part's
    // report, and the id is what a check names the server it is for by.
    hosts: Vec<Option<Arc<str>>>,
    stables: Vec<Option<StableServerId>>,
    pub(super) save: SaveState,
    // The files made in staging, as each is whole.
    pub(super) staging: Vec<RecoveryFile>,
    // Signals raised between pipeline workers; see `Gate`.
    pub(super) gates: u32,
    // How far the 7z archive is written, for the next checkpoint.
    pub(super) archive: Option<ArchiveCheckpoint>,
}

pub(super) struct Shared {
    state: Mutex<State>,
    pub(super) woken: Woken,
    // Set on a cancel, a stop or the end; ends a wait in the posting route's
    // line, and every wait of the run.
    pub(super) signal: Arc<StopSignal>,
    // Bumped by each switch of the lanes, once the new ones may be opened.
    pub(super) lanes_switched: AtomicU64,
}

impl Shared {
    pub(super) fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn wake(&self) {
        let _held = self.lock();
        self.woken.notify_all();
    }

    // The caller cancelled the run.
    pub(super) fn cancelled(&self) {
        let mut state = self.lock();
        if state.stop.is_none() && !state.worker_failed {
            state.cancelled = true;
        }
        self.signal.stop();
        self.woken.notify_all();
    }

    // The run is stopping, or has ended.
    pub(super) fn halted(&self) -> bool {
        self.signal.is_stopped()
    }
}

// Why a run ended short.
pub(super) enum Ended {
    Stopped(PostJobError),
    WorkerFailed,
    Cancelled,
}

pub(super) struct Ledger<'b> {
    pub(super) shared: Arc<Shared>,
    // The buffer bytes of every encoded article not yet sent.
    pool: Mutex<Reservation<'b>>,
}

// A delivered file, for its NZB.
pub(crate) struct FinishedFile {
    pub(crate) parts: u32,
    pub(crate) size: u64,
    pub(crate) encoded_bytes: Vec<u32>,
    pub(crate) first_accepted: Option<u64>,
    pub(crate) hashes: WholeFileHashes,
    attempts: HashMap<u32, u32>,
    server_ids: HashMap<u32, String>,
}

impl FinishedFile {
    pub(crate) fn attempt(&self, part: u32) -> u32 {
        self.attempts.get(&part).copied().unwrap_or(0)
    }

    // The id the check found the part under.
    pub(crate) fn message_id(&self, job: &PostJob, file: &FileRef, part: u32) -> String {
        match self.server_ids.get(&part) {
            Some(id) => id.clone(),
            None => {
                job.identity
                    .article(file, part, self.attempt(part))
                    .message_id
            }
        }
    }
}

impl<'b> Ledger<'b> {
    pub(super) fn new<L, C: Clock>(
        run: &Run<'b, L, C>,
        owners: &[u32],
        owner_count: usize,
    ) -> Self {
        let job = run.job;
        let saves = run.resume.sink.is_some();
        let prior = run.resume.prior;
        let mut owned: Vec<Owner> = (0..owner_count)
            .map(|_| Owner {
                files: Vec::new(),
                opened: 0,
                resends: VecDeque::new(),
                waiting_last: Vec::new(),
                cursor: 0,
                part: 0,
                total: 0,
                delivered: 0,
                hashed: 0,
                mark: if saves { 0 } else { u64::MAX },
                blocked: false,
                written: 0,
                ahead: 0,
                in_task: false,
            })
            .collect();
        let files = (0..job.files.len())
            .map(|index| {
                let owner = owners.get(index).copied().unwrap_or(0);
                if let Some(slot) = owned.get_mut(owner as usize) {
                    slot.files.push(index as u32);
                }
                FileState {
                    owner,
                    opened: None,
                    prior: prior.and_then(|prior| prior.files.get(index).cloned()),
                    attempts: HashMap::new(),
                    server_ids: HashMap::new(),
                    owed: HashMap::new(),
                    first_accepted: None,
                    hashes: None,
                }
            })
            .collect::<Vec<FileState>>();
        // What earlier runs delivered is held from the start.
        let prior_delivered: u64 = files
            .iter()
            .filter_map(|file| file.prior.as_ref())
            .map(|prior| u64::from(prior.delivered.count()))
            .sum();
        run.progress
            .parts_accepted
            .fetch_add(prior_delivered, Ordering::AcqRel);
        let signal = Arc::new(StopSignal::new());
        let state = State {
            files,
            owners: owned,
            ready: Stack::default(),
            checks: Vec::new(),
            total: 0,
            delivered: 0,
            bytes: 0,
            unchecked: 0,
            opened: 0,
            hashed: 0,
            stop: None,
            worker_failed: false,
            cancelled: false,
            lane_signal: signal.child(),
            signal: Arc::clone(&signal),
            switching: false,
            lanes_open: 0,
            lane_returns: 0,
            busy_at: run.clock.now(),
            was_active: true,
            lanes_waiting: 0,
            free_waiting: 0,
            article_dials: 0,
            watches: Vec::new(),
            redials: Vec::new(),
            servers: Vec::new(),
            refused: Vec::new(),
            on_servers: Vec::new(),
            refusal_message: String::new(),
            refusal_at: None,
            // The pool's own quiet time after a refused login.
            quiet: timing().login_refusal_cooldown,
            hosts: Vec::new(),
            stables: Vec::new(),
            save: SaveState::new(saves, &run.resume, run.clock.now()),
            staging: prior.map(|prior| prior.staging.clone()).unwrap_or_default(),
            gates: 0,
            archive: prior.and_then(|prior| prior.archive.clone()),
        };
        Self {
            shared: Arc::new(Shared {
                state: Mutex::new(state),
                woken: Woken::new(),
                signal,
                lanes_switched: AtomicU64::new(0),
            }),
            pool: Mutex::new(run.buffer.empty()),
        }
    }

    // An encoded article joins the ready stack, its bytes in the pool. One
    // that arrives once the job is stopping is let go.
    pub(super) fn push_ready(&self, reservation: Reservation<'b>, article: ReadyArticle) {
        if self.shared.halted() {
            return;
        }
        self.pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .merge(reservation);
        self.shared.lock().ready.push(article);
        self.shared.woken.notify_all();
    }

    // An article is sent, whatever the answer: its bytes go back.
    pub(super) fn release(&self, reserved: u64) {
        self.pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .shrink(reserved);
    }

    // A pipeline worker failed: the job stops, and that worker's error is
    // the run's.
    pub(super) fn worker_failed(&self) {
        let mut state = self.shared.lock();
        if state.stop.is_none() && !state.cancelled {
            state.worker_failed = true;
        }
        state.signal.stop();
        drop(state);
        self.shared.woken.notify_all();
    }

    // Wait until the job is done, stopped or cancelled; then stop every
    // wait of the run. Meanwhile, switch the lanes each time the settings
    // they come from call for it.
    pub(super) fn wait_finished<L: PostingLanes, C: Clock>(&self, run: &Run<'_, L, C>) {
        let shared = &self.shared;
        let mut state = shared.lock();
        while !state.finished() && !shared.halted() {
            if state.switching {
                if state.lanes_open == 0 && state.saved_for_switch() {
                    drop(state);
                    self.switch_lanes(run);
                    state = shared.lock();
                    continue;
                }
            // Asked under the lock: a change rung after it wakes the wait,
            // and no worker takes work between the answer and the switch.
            } else if run.lanes.changed() && run.lanes.switch_due() {
                state.begin_switch();
                shared.woken.notify_all();
                continue;
            }
            state = run.clock.wait(&shared.woken, state, None);
        }
        state.signal.stop();
        drop(state);
        shared.woken.notify_all();
    }

    // With every lane given back and the switch saved: the lanes take the
    // settings in force now, and new lanes may open.
    fn switch_lanes<L: PostingLanes, C: Clock>(&self, run: &Run<'_, L, C>) {
        let moved = run.lanes.switch();
        let servers = run.lanes.servers();
        let known = run.lanes.stable_ids();
        let shared = &self.shared;
        let mut state = shared.lock();
        state.redials = remap(std::mem::take(&mut state.redials), &moved);
        // A server that refused the job, and is the same server after the
        // switch, is still set aside for the run.
        state.refused = remap(std::mem::take(&mut state.refused), &moved);
        state.hosts = remap(std::mem::take(&mut state.hosts), &moved);
        state.stables = remap(std::mem::take(&mut state.stables), &moved);
        state.set_servers(servers, &known);
        let at = run.clock.unix_time().as_secs();
        state.settle_gone_checks(run.progress, at);
        state.watches.clear();
        state.lane_signal = shared.signal.child();
        state.switching = false;
        shared.lanes_switched.fetch_add(1, Ordering::AcqRel);
        drop(state);
        shared.woken.notify_all();
    }

    // The delivered files, or why the job ended short: whichever of a stop,
    // a pipeline worker's failure or the caller's cancel came first.
    pub(super) fn into_finished(self) -> Result<Vec<FinishedFile>, Ended> {
        let mut state = self.shared.lock();
        if let Some(stop) = state.stop.take() {
            return Err(Ended::Stopped(stop));
        }
        if state.worker_failed {
            return Err(Ended::WorkerFailed);
        }
        if !state.done() {
            return Err(Ended::Cancelled);
        }
        let files = std::mem::take(&mut state.files);
        Ok(files
            .into_iter()
            .map(|file| {
                let opened = file.opened.expect("a done job opened every file");
                FinishedFile {
                    parts: opened.parts.count(),
                    size: opened.parts.file_size(),
                    encoded_bytes: opened.encoded_bytes,
                    first_accepted: file.first_accepted,
                    hashes: file.hashes.expect("a done job read every file"),
                    attempts: file.attempts,
                    server_ids: file.server_ids,
                }
            })
            .collect())
    }

    // `owner` has written its input up to part `through`, counted over its
    // opened parts: its worker reads parts below it. A worker whose input is
    // on disk before it ships marks it all written.
    pub(super) fn written(&self, owner: u32, through: u64) {
        let mut state = self.shared.lock();
        let owner = &mut state.owners[owner as usize];
        if through > owner.written {
            owner.written = through;
            drop(state);
            self.shared.woken.notify_all();
        }
    }

    // Open file `index` for its owner at `size`: its geometry, and what the
    // checkpoint the run started from holds of it.
    pub(super) fn open(
        &self,
        job: &PostJob,
        progress: &PostProgress,
        index: u32,
        size: u64,
    ) -> Result<(), PostJobError> {
        let name = &job.files[index as usize].name;
        let parts =
            FileParts::new(size, job.article_bytes).map_err(|source| PostJobError::Geometry {
                name: name.clone(),
                source,
            })?;
        let result = self.shared.lock().open(job, progress, index, parts);
        self.shared.woken.notify_all();
        result
    }
}

impl State {
    pub(super) fn finished(&self) -> bool {
        self.stop.is_some() || self.worker_failed || self.done()
    }

    // Every file is opened, delivered and read whole.
    fn done(&self) -> bool {
        self.opened == self.files.len()
            && self.delivered == self.total
            && self.hashed == self.files.len()
    }

    // Every part is sent and only checks remain.
    fn note_checking(&self, progress: &PostProgress) {
        let checking = self.opened == self.files.len()
            && self.unchecked > 0
            && self.delivered + self.unchecked == self.total;
        progress.checking.store(checking, Ordering::Release);
    }

    // An article can still come from a pipeline worker: one is reading or
    // encoding a part, has a part to read again, or has not yet read every
    // part of its files in order; or a part waits for a save before it goes
    // out under a new id. Constant in the job's size: a few owners.
    fn producing(&self) -> bool {
        !self.save.held.is_empty()
            || self.owners.iter().any(|owner| {
                owner.in_task
                    || owner.cursor < owner.files.len()
                    || !owner.resends.is_empty()
                    || !owner.waiting_last.is_empty()
            })
    }

    // A check is due now that a lane may be had for: one whose server is
    // backing off or set aside waits for it, and is not work until then.
    fn checks_due(&self, now: Duration) -> bool {
        self.checks
            .iter()
            .any(|queue| queue.due(now) && self.queue_block(queue, now).is_none())
    }

    // No check waits, of any server.
    #[cfg(test)]
    pub(super) fn no_checks(&self) -> bool {
        self.checks.iter().all(ServerChecks::is_empty)
    }

    // The pool index of the server `stable` names, from the lanes the job
    // opened there.
    fn dial_of(&self, stable: StableServerId) -> Option<ServerId> {
        self.stables
            .iter()
            .position(|known| *known == Some(stable))
            .map(ServerId)
    }

    fn stable_of(&self, server: ServerId) -> Option<StableServerId> {
        self.stables.get(server.0).copied().flatten()
    }

    // What holds a queue's checks at `now`, and until when: its server
    // backing off or set aside. Checks any server may answer, and those of
    // lanes that name no server, are held by nothing here.
    fn queue_block(
        &self,
        queue: &ServerChecks,
        now: Duration,
    ) -> Option<(PostHoldCode, Option<Duration>)> {
        let stable = queue.server?;
        if self.servers.is_empty() {
            return None;
        }
        self.dial_block(self.dial_of(stable)?, now)
    }

    // What holds a new lane on `server` at `now`, and until when it holds
    // (none: for the rest of the run): its refusal of the job, or its
    // backoff, which shows as unreachable once it has been.
    pub(super) fn dial_block(
        &self,
        server: ServerId,
        now: Duration,
    ) -> Option<(PostHoldCode, Option<Duration>)> {
        if let Some(aside) = self.set_aside(server, now) {
            return Some((aside.code(), aside.until));
        }
        let redial = self.redial(server);
        let until = redial.not_before.filter(|&at| at > now)?;
        match redial.unreachable_at() {
            Some(at) if at <= now => Some((PostHoldCode::ServerUnreachable, Some(until))),
            Some(at) => Some((PostHoldCode::ServerBackingOff, Some(until.min(at)))),
            None => Some((PostHoldCode::ServerBackingOff, Some(until))),
        }
    }

    fn queue_mut(&mut self, server: Option<StableServerId>) -> &mut ServerChecks {
        let at = match self.checks.iter().position(|queue| queue.server == server) {
            Some(at) => at,
            None => {
                self.checks.push(ServerChecks {
                    server,
                    ..ServerChecks::default()
                });
                self.checks.len() - 1
            }
        };
        &mut self.checks[at]
    }

    // A check to take at once, behind those already waiting.
    fn check_now(&mut self, check: Check) {
        self.queue_mut(check.server).now.push_back(check);
    }

    // Checks taken and not asked: each is taken again first, by its server.
    pub(super) fn checks_back(&mut self, checks: Vec<Check>) {
        for check in checks.into_iter().rev() {
            self.queue_mut(check.server).now.push_front(check);
        }
    }

    // After a switch of the lanes: the checks of a server lanes no longer
    // come from cannot be asked of it, and no other server is asked them. A
    // post it took, in this run or one a checkpoint says it took, is
    // delivered on its 240, unchecked; one whose reply was lost, or that it
    // refused, goes out again as it was.
    fn settle_gone_checks(&mut self, progress: &PostProgress, at: u64) {
        if self.servers.is_empty() {
            return;
        }
        let mut gone = Vec::new();
        let mut index = 0;
        while index < self.checks.len() {
            let queue = &self.checks[index];
            match queue.server {
                Some(stable) if self.dial_of(stable).is_none() => {
                    let queue = self.checks.swap_remove(index);
                    gone.extend(queue.now);
                    gone.extend(queue.first);
                    gone.extend(queue.later);
                }
                _ => index += 1,
            }
        }
        for check in gone {
            match check.kind {
                // A checkpoint's check sits in a server's queue only when
                // that server accepted the article: delivered too.
                CheckKind::Delivery | CheckKind::Resume => {
                    self.unchecked = self.unchecked.saturating_sub(1);
                    self.deliver(&check, progress, at);
                }
                CheckKind::BeforeResend | CheckKind::AfterRejection | CheckKind::BeforeNewId => {
                    self.send_again(check.post);
                }
            }
        }
        self.note_checking(progress);
    }

    // Whether the job has something to send at `now`, or an article still
    // to come. Each look that finds it so, and the first that finds it not,
    // moves `busy_at` to `now`: the idle hold runs from the moment the job
    // was last seen with work.
    pub(super) fn active(&mut self, now: Duration) -> bool {
        let active = self.ready.has_any() || self.checks_due(now) || self.producing();
        if active || self.was_active {
            self.busy_at = self.busy_at.max(now);
        }
        self.was_active = active;
        active
    }

    // A lane did work at `now`: an article or a batch of checks was sent and
    // answered, or failed.
    pub(super) fn worked(&mut self, now: Duration) {
        self.busy_at = self.busy_at.max(now);
    }

    // When a lane held with nothing to do goes back.
    pub(super) fn idle_at(&self) -> Duration {
        self.busy_at.saturating_add(IDLE_LANE_HOLD)
    }

    // A lane opened on `server`: what the job knows of its egress.
    pub(super) fn note_watch(&mut self, server: ServerId, watch: Option<UploadWatch>) {
        if self.watches.len() <= server.0 {
            self.watches.resize(server.0 + 1, None);
        }
        self.watches[server.0] = Some(watch);
    }

    // For a worker with no lane that would dial one of `servers`: a watch on
    // each of their egresses, when the job knows every one of them and each
    // is metered. None when a dial must learn one, or may find an egress
    // that meters nothing; always none when the lanes name no servers.
    pub(super) fn known_watches(&self, servers: &[ServerId]) -> Option<Vec<UploadWatch>> {
        if servers.is_empty() {
            return None;
        }
        servers
            .iter()
            .map(|server| self.watches.get(server.0).cloned().flatten().flatten())
            .collect()
    }

    fn open(
        &mut self,
        job: &PostJob,
        progress: &PostProgress,
        index: u32,
        parts: FileParts,
    ) -> Result<(), PostJobError> {
        let name = &job.files[index as usize].name;
        let owner_index = self.files[index as usize].owner as usize;
        let owner = &self.owners[owner_index];
        if owner.files.get(owner.opened) != Some(&index) {
            return Err(PostJobError::Open {
                name: name.clone(),
                source: std::io::Error::other("opened out of its owner's order"),
            });
        }
        let count = parts.count();
        let start = owner.total;
        // Where a check owed by the server `stable` names goes: to it, while
        // the job may post to it (always, when the lanes name no servers);
        // nowhere (`Err`) once it may not; to any server (`None`) when the
        // lanes do not say which servers they are.
        let route = {
            let named = !self.servers.is_empty();
            let known = self
                .servers
                .iter()
                .all(|&server| self.stable_of(server).is_some());
            let stables = self.stables.clone();
            move |stable: StableServerId| -> Result<Option<StableServerId>, ()> {
                if !named || stables.contains(&Some(stable)) {
                    Ok(Some(stable))
                } else if known {
                    Err(())
                } else {
                    Ok(None)
                }
            }
        };
        let file = &mut self.files[index as usize];
        let mut opened = Opened {
            parts,
            start,
            delivered: DeliveredParts::new(count),
            routed: DeliveredParts::new(count),
            accepted: DeliveredParts::new(count),
            encoded_bytes: vec![0; count as usize],
        };
        let mut checks = Vec::new();
        // Owed checks of a server the job may no longer post to.
        let mut gone = Vec::new();
        let mut mark = None;
        let mut saved_hashes = None;
        if let Some(saved) = file
            .prior
            .take()
            .filter(|saved| saved.delivered.parts() > 0)
        {
            if saved.delivered.parts() != count {
                return Err(PostJobError::Checkpoint(format!(
                    "{name} has {count} parts, the checkpoint {}",
                    saved.delivered.parts()
                )));
            }
            if saved.mark > count {
                return Err(PostJobError::Checkpoint(format!(
                    "mark {} past the {count} parts of {name}",
                    saved.mark
                )));
            }
            for exception in &saved.exceptions {
                if exception.part >= count {
                    return Err(PostJobError::Checkpoint(format!(
                        "part {} of {name} is past its {count}",
                        exception.part + 1,
                    )));
                }
                if exception.attempt > job.limits.max_attempt() {
                    return Err(PostJobError::Checkpoint(format!(
                        "part {} of {name} is on try {}, past the job's reposts",
                        exception.part + 1,
                        exception.attempt
                    )));
                }
                if exception.attempt > 0 {
                    file.attempts.insert(exception.part, exception.attempt);
                }
                if let Some(id) = &exception.server_id {
                    file.server_ids.insert(exception.part, id.clone());
                }
            }
            for &(part, stable) in &saved.owed {
                if part >= count {
                    return Err(PostJobError::Checkpoint(format!(
                        "part {} of {name} owes a check past its {count}",
                        part + 1,
                    )));
                }
                if !saved.delivered.get(part) {
                    file.owed.insert(part, stable);
                }
            }
            let reference = FileRef {
                index,
                total_files: u32::try_from(job.files.len()).unwrap_or(u32::MAX),
                real_name: name,
                parts: count,
                file_size: parts.file_size(),
            };
            let mut from = 0;
            while let Some(part) = saved
                .delivered
                .next_missing(from)
                .filter(|&part| part < saved.mark)
            {
                from = part + 1;
                // Shipped, perhaps: asked about before it is shipped again.
                let attempt = file.attempt(part);
                let message_id = match file.server_ids.get(&part) {
                    Some(id) => id.clone(),
                    None => job.identity.article(&reference, part, attempt).message_id,
                };
                // An article a server accepted is asked of that server
                // alone; one a server the job no longer posts to took is
                // delivered unchecked, as at a switch of the lanes.
                let routed = file.owed.get(&part).map(|&stable| route(stable));
                let server = routed.and_then(|routed| routed.ok().flatten());
                let check = Check {
                    post: Post::first(index, part, attempt),
                    kind: CheckKind::Resume,
                    server,
                    message_id,
                    encoded_bytes: 0,
                    try_number: 1,
                    due: Duration::ZERO,
                    cause: None,
                };
                match routed {
                    Some(Err(())) => gone.push(check),
                    _ => checks.push(check),
                }
                opened.routed.set(part);
            }
            opened.delivered = saved.delivered;
            file.first_accepted = saved.first_accepted;
            saved_hashes = saved.hashes;
            mark = Some(start + u64::from(saved.mark));
        }
        let delivered = u64::from(opened.delivered.count());
        file.opened = Some(opened);
        // The hashes the checkpoint holds are checked against the ones read
        // again; until then the file has none.
        file.prior = saved_hashes.map(|hashes| FileCheckpoint {
            hashes: Some(hashes),
            ..FileCheckpoint::unopened()
        });
        let owner = &mut self.owners[owner_index];
        owner.opened += 1;
        owner.total += u64::from(count);
        owner.delivered += delivered;
        if let Some(mark) = mark
            && owner.mark != u64::MAX
        {
            owner.mark = owner.mark.max(mark);
        }
        self.opened += 1;
        self.total += u64::from(count);
        self.bytes += parts.file_size();
        self.delivered += delivered;
        if self.opened == self.files.len() {
            progress.job_bytes.store(self.bytes, Ordering::Release);
            progress.job_articles.store(self.total, Ordering::Release);
        }
        self.unchecked += checks.len() as u64;
        for check in checks {
            self.check_now(check);
        }
        progress
            .parts_delivered
            .fetch_add(delivered, Ordering::AcqRel);
        // A job's settings do not change between runs: with checks on, a part
        // an earlier run delivered was found by a check.
        if job.check {
            progress.checked.fetch_add(delivered, Ordering::AcqRel);
        }
        let at = self.files[index as usize].first_accepted.unwrap_or(0);
        for check in gone {
            self.deliver(&check, progress, at);
        }
        Ok(())
    }

    // The owner of file `index` has read it whole.
    pub(super) fn hashed(&mut self, job: &PostJob, index: u32, hashes: WholeFileHashes) {
        let file = &mut self.files[index as usize];
        if file.hashes.is_some() {
            return;
        }
        let saved = file.prior.take().and_then(|prior| prior.hashes);
        if saved.is_some_and(|saved| saved != hashes) {
            self.stop_with(PostJobError::Checkpoint(format!(
                "{} does not hash as it did when it was posted",
                job.files[index as usize].name
            )));
            return;
        }
        file.hashes = Some(hashes);
        let owner = &mut self.owners[file.owner as usize];
        owner.hashed += 1;
        let mut at = 0;
        while at < owner.waiting_last.len() {
            if owner.waiting_last[at].file == index {
                let post = owner.waiting_last.swap_remove(at);
                owner.resends.push_front(post);
            } else {
                at += 1;
            }
        }
        self.hashed += 1;
        self.save.dirty = true;
    }

    // The article of a part read without being shipped measures `bytes`.
    pub(super) fn measured(&mut self, post: &Post, bytes: u32) {
        if let Some(opened) = self.files[post.file as usize].opened.as_mut() {
            let slot = &mut opened.encoded_bytes[post.part as usize];
            if *slot == 0 {
                *slot = bytes;
            }
        }
    }

    // The next thing for `owner`'s pipeline worker: a part to ship again
    // first, then the next part in order.
    pub(super) fn take_task(&mut self, owner: u32) -> Option<Task> {
        let index = owner as usize;
        while let Some(post) = self.owners[index].resends.pop_front() {
            let file = &self.files[post.file as usize];
            let Some(opened) = file.opened.as_ref() else {
                continue;
            };
            if opened.delivered.get(post.part) {
                continue;
            }
            let parts = opened.parts;
            let file_crc32 = if file.is_last_of_several(post.part) {
                match file.hashes {
                    Some(hashes) => Some(hashes.crc32),
                    None => {
                        self.owners[index].waiting_last.push(post);
                        continue;
                    }
                }
            } else {
                None
            };
            return Some(Task::Resend {
                post,
                parts,
                file_crc32,
            });
        }
        loop {
            let owner = &mut self.owners[index];
            if owner.cursor >= owner.opened {
                return None;
            }
            let file_index = owner.files[owner.cursor];
            let file = &self.files[file_index as usize];
            let opened = file.opened.as_ref().expect("below the owner's opened");
            let count = opened.parts.count();
            if owner.part >= count {
                owner.cursor += 1;
                owner.part = 0;
                continue;
            }
            let part = owner.part;
            if opened.start + u64::from(part) >= owner.written {
                return None;
            }
            let ship = !opened.delivered.get(part) && !opened.routed.get(part);
            if ship && opened.start + u64::from(part) >= owner.mark {
                owner.blocked = true;
                return None;
            }
            owner.part += 1;
            return Some(Task::Fresh {
                post: Post::first(file_index, part, file.attempt(part)),
                parts: opened.parts,
                ship,
            });
        }
    }

    // Part `part` of file `index`, which `owner` would ship before its turn
    // in order. A part it may ship counts toward the owner's frontier, so
    // saves move its mark past it. A part held at the mark counts too: the
    // parts before it may all be skipped as delivered, and the next save
    // must reach it.
    pub(super) fn claim(&mut self, owner: u32, index: u32, part: u32) -> Claim {
        let file = &self.files[index as usize];
        let Some(opened) = file.opened.as_ref() else {
            return Claim::NotYet;
        };
        let post = Post::first(index, part, file.attempt(part));
        if opened.delivered.get(part) || opened.routed.get(part) {
            return Claim::Skip(post);
        }
        let at = opened.start + u64::from(part);
        let owner = &mut self.owners[owner as usize];
        if at >= owner.mark {
            owner.blocked = true;
            owner.ahead = owner.ahead.max(at);
            return Claim::NotYet;
        }
        owner.ahead = owner.ahead.max(at + 1);
        Claim::Ship(post)
    }

    // `owner` read file `index` whole, out of order: its hashes are known
    // and none of its parts is read in order again. Only its resends remain.
    pub(super) fn read_out_of_order(
        &mut self,
        job: &PostJob,
        owner: u32,
        index: u32,
        hashes: WholeFileHashes,
    ) {
        self.hashed(job, index, hashes);
        let owner = &mut self.owners[owner as usize];
        if owner.files.get(owner.cursor) == Some(&index) {
            owner.cursor += 1;
            owner.part = 0;
        }
    }

    // Every part of `owner`'s files is read, and delivered.
    pub(super) fn owner_done(&self, owner: u32) -> bool {
        let owner = &self.owners[owner as usize];
        owner.opened == owner.files.len()
            && owner.hashed == owner.files.len()
            && owner.delivered == owner.total
    }

    // The next part in order of `owner`, counted over its opened parts.
    pub(super) fn frontier(&self, owner: &Owner) -> u64 {
        let in_order = match owner.files.get(owner.cursor) {
            Some(&index) if owner.cursor < owner.opened => self.files[index as usize]
                .opened
                .as_ref()
                .map_or(owner.total, |opened| opened.start + u64::from(owner.part)),
            _ => owner.total,
        };
        in_order.max(owner.ahead)
    }

    // `post` is shipped again by its owner, before its fresh parts.
    pub(super) fn send_again(&mut self, post: Post) {
        let owner = self.files[post.file as usize].owner as usize;
        self.owners[owner].resends.push_front(post);
    }

    // `post` goes out again under its next id: at once, or when a job that
    // saves has saved that id.
    fn repost(&mut self, post: Post, progress: &PostProgress) {
        let file = &mut self.files[post.file as usize];
        file.attempts.insert(post.part, post.attempt);
        file.server_ids.remove(&post.part);
        file.owed.remove(&post.part);
        if let Some(opened) = file.opened.as_mut() {
            unaccept(opened, post.part, progress);
        }
        if self.save.enabled {
            self.save.held.push(post);
        } else {
            self.send_again(post);
        }
    }

    // A checkpoint's STAT answered for `check`'s part.
    fn settle_resume(&mut self, check: &Check, found: bool, progress: &PostProgress, at: u64) {
        self.unchecked = self.unchecked.saturating_sub(1);
        if found {
            if self.deliver(check, progress, at) {
                progress.checked.fetch_add(1, Ordering::AcqRel);
            }
        } else {
            let file = &mut self.files[check.post.file as usize];
            file.owed.remove(&check.post.part);
            let owner = file.owner as usize;
            self.owners[owner].resends.push_back(check.post);
        }
    }

    // The lanes switch: no new lane opens, and every wait for one ends.
    fn begin_switch(&mut self) {
        self.switching = true;
        self.lane_signal.stop();
        if self.save.enabled {
            self.save.force = true;
        }
    }

    pub(super) fn stop_with(&mut self, error: PostJobError) {
        if self.stop.is_none() && !self.worker_failed && !self.cancelled {
            self.stop = Some(error);
        }
        self.signal.stop();
    }

    // The servers lanes come from, when the lanes name them.
    pub(super) fn set_servers(
        &mut self,
        servers: Vec<ServerId>,
        stables: &[(ServerId, StableServerId)],
    ) {
        self.servers = servers;
        for &(server, stable) in stables {
            self.know_stable(server, stable);
        }
    }

    // `server` refused the job as `refusal` at `now`, in `message`, `at`
    // where it came when that is known. Its first refusal sets it aside for
    // the quiet time, after which it is tried once more; a refusal after
    // that sets it aside for the rest of the run. A refusal while it is set
    // aside changes nothing (lanes dialled together refuse together). Once
    // every server lanes come from (the one server, when the lanes name
    // none) is set aside for the rest of the run, the job stops, to be held:
    // `ServerRefusal::NotPermitted` when every refusal was one, else
    // `ServerRefusal::Account`. While some are only quiet, the job waits.
    //
    // A server is set aside only when the refusal is what it says to every
    // connection: a first refusal while another lane of the job on it is
    // open leaves it in doubt, its live lanes working on and its backoff
    // stepped, so no lane replaces the refused one until that passes; one
    // with no lane left allows one redial at once. A refusal once no lane is
    // left and that redial was made sets it aside. An article it takes or a
    // check it answers ends the doubt.
    pub(super) fn refuse(
        &mut self,
        server: ServerId,
        refusal: ServerRefusal,
        message: String,
        at: Option<Box<FailedTry>>,
        now: Duration,
    ) {
        if self.refused.len() <= server.0 {
            self.refused.resize(server.0 + 1, None);
        }
        self.on_server_mut(server).redial_out = false;
        if self.refused[server.0].is_none() {
            let on = self.on_server_now(server);
            let redialled = on.doubt == Some(true);
            if on.live > 0 || !redialled {
                self.refusal_message = message;
                self.refusal_at = at;
                if on.live > 0 {
                    self.on_server_mut(server).doubt = Some(redialled);
                    self.connection_faulted(server, now);
                } else {
                    self.on_server_mut(server).doubt = Some(true);
                    self.redial_mut(server).not_before = None;
                }
                return;
            }
        }
        self.on_server_mut(server).doubt = None;
        let until = match self.refused[server.0] {
            None => Some(now.saturating_add(self.quiet)),
            Some(aside) if aside.until.is_some_and(|until| until > now) => aside.until,
            Some(_) => None,
        };
        self.refused[server.0] = Some(SetAside { refusal, until });
        self.refusal_message = message;
        self.refusal_at = at;
        self.stop_if_all_refused(now);
    }

    // The servers the job is held by: every server lanes come from (any
    // server, when they name none) that has refused it.
    fn set_asides(&self) -> Vec<SetAside> {
        if self.servers.is_empty() {
            self.refused.iter().flatten().copied().collect()
        } else {
            self.servers
                .iter()
                .filter_map(|server| self.refused.get(server.0).copied().flatten())
                .collect()
        }
    }

    // With every server set aside for the rest of the run, the job stops,
    // to be held.
    fn stop_if_all_refused(&mut self, now: Duration) {
        if !self.servers.is_empty() && !self.usable(&self.servers, now).is_empty() {
            return;
        }
        let asides = self.set_asides();
        if asides.is_empty() || asides.iter().any(|aside| aside.until.is_some()) {
            return;
        }
        self.stop_refused(&asides);
    }

    fn stop_refused(&mut self, asides: &[SetAside]) {
        let refusal = if asides
            .iter()
            .all(|aside| aside.refusal == ServerRefusal::NotPermitted)
        {
            ServerRefusal::NotPermitted
        } else {
            ServerRefusal::Account
        };
        let message = std::mem::take(&mut self.refusal_message);
        let at = self.refusal_at.take();
        self.stop_with(PostJobError::ServersRefused {
            refusal,
            message,
            at,
        });
    }

    fn on_server_mut(&mut self, server: ServerId) -> &mut OnServer {
        if self.on_servers.len() <= server.0 {
            self.on_servers.resize(server.0 + 1, OnServer::default());
        }
        &mut self.on_servers[server.0]
    }

    fn on_server_now(&self, server: ServerId) -> OnServer {
        self.on_servers.get(server.0).copied().unwrap_or_default()
    }

    // A lane of the job opened on `server`.
    pub(super) fn lane_up(&mut self, server: ServerId) {
        self.on_server_mut(server).live += 1;
    }

    // A lane of the job on `server` closed or went back.
    pub(super) fn lane_down(&mut self, server: ServerId) {
        let on = self.on_server_mut(server);
        on.live = on.live.saturating_sub(1);
    }

    // Whether `server` refused the job on one connection and is in doubt.
    pub(super) fn doubted(&self, server: ServerId) -> bool {
        self.on_server_now(server).doubt.is_some()
    }

    // Whether the one redial of `server`, in doubt with no lane left, has
    // been dialled and has not ended.
    pub(super) fn redial_out(&self, server: ServerId) -> bool {
        let on = self.on_server_now(server);
        on.doubt == Some(true) && on.redial_out
    }

    // Whether a new lane from `servers` (any server, when none is named)
    // waits for a redial that is out: every one of them has one out, or,
    // with none named, any server has.
    pub(super) fn waits_for_redial(&self, servers: &[ServerId]) -> bool {
        if servers.is_empty() {
            (0..self.on_servers.len()).any(|index| self.redial_out(ServerId(index)))
        } else {
            servers.iter().all(|&server| self.redial_out(server))
        }
    }

    // A new lane is about to be dialled from `servers` (any server, when
    // none is named): each of them owed its one redial now has it out. The
    // servers it was taken for.
    pub(super) fn take_redials(&mut self, servers: &[ServerId]) -> Vec<ServerId> {
        let owed = |on: &OnServer| on.doubt == Some(true) && !on.redial_out && on.live == 0;
        let taken: Vec<ServerId> = if servers.is_empty() {
            (0..self.on_servers.len())
                .map(ServerId)
                .filter(|&server| owed(&self.on_server_now(server)))
                .collect()
        } else {
            servers
                .iter()
                .copied()
                .filter(|&server| owed(&self.on_server_now(server)))
                .collect()
        };
        for &server in &taken {
            self.on_server_mut(server).redial_out = true;
        }
        taken
    }

    // The dial `taken` was out for ended without a lane of, or a refusal
    // from, each of them but `kept`: each may be redialled again.
    pub(super) fn give_back_redials(&mut self, taken: &[ServerId], kept: Option<ServerId>) {
        for &server in taken {
            if Some(server) != kept {
                self.on_server_mut(server).redial_out = false;
            }
        }
    }

    // The pool dials `server` no new lane after a refused login, as the one
    // redial of a server in doubt with no lane left found at `now`: the
    // refusal is the server's to every connection, and it is set aside.
    // Returns whether it was.
    pub(super) fn pool_refuses(&mut self, server: ServerId, now: Duration) -> bool {
        let on = self.on_server_now(server);
        if on.doubt != Some(true) || on.live > 0 {
            return false;
        }
        let message = std::mem::take(&mut self.refusal_message);
        let at = self.refusal_at.take();
        self.refuse(server, ServerRefusal::Account, message, at, now);
        true
    }

    // How `server` is set aside at `now`, if it is.
    fn set_aside(&self, server: ServerId, now: Duration) -> Option<SetAside> {
        self.refused
            .get(server.0)
            .copied()
            .flatten()
            .filter(|aside| aside.until.is_none_or(|until| until > now))
    }

    // When every server a lane may come from is set aside at `now`: the
    // hold it shows (`PostHoldCode::PostingNotPermitted` when every one was
    // that refusal, else `PostHoldCode::ServerRefused`), and when the first
    // of them is tried again. None when one is usable, and when every one
    // is set aside for the rest of the run (the job then stops).
    pub(super) fn refusal_wait(
        &self,
        servers: &[ServerId],
        now: Duration,
    ) -> Option<(PostHoldCode, Duration)> {
        let asides: Vec<SetAside> = if servers.is_empty() {
            self.refused
                .iter()
                .flatten()
                .copied()
                .filter(|aside| aside.until.is_none_or(|until| until > now))
                .collect()
        } else {
            let asides: Vec<SetAside> = servers
                .iter()
                .filter_map(|&server| self.set_aside(server, now))
                .collect();
            if asides.len() < servers.len() {
                return None;
            }
            asides
        };
        let until = asides.iter().filter_map(|aside| aside.until).min()?;
        let code = if asides
            .iter()
            .all(|aside| aside.refusal == ServerRefusal::NotPermitted)
        {
            PostHoldCode::PostingNotPermitted
        } else {
            PostHoldCode::ServerRefused
        };
        Some((code, until))
    }

    // Those of `servers` not set aside at `now`.
    pub(super) fn usable(&self, servers: &[ServerId], now: Duration) -> Vec<ServerId> {
        servers
            .iter()
            .copied()
            .filter(|&server| self.set_aside(server, now).is_none())
            .collect()
    }

    // `server` is at `host`.
    pub(super) fn note_host(&mut self, server: ServerId, host: &str) {
        if self.hosts.len() <= server.0 {
            self.hosts.resize(server.0 + 1, None);
        }
        let slot = &mut self.hosts[server.0];
        if slot.as_deref() != Some(host) {
            *slot = Some(Arc::from(host));
        }
    }

    // A lane opened on `server`, at `host`, the server `stable` names.
    pub(super) fn note_lane(&mut self, server: ServerId, host: &str, stable: StableServerId) {
        self.note_host(server, host);
        self.know_stable(server, stable);
    }

    // `server` is the server `stable` names.
    fn know_stable(&mut self, server: ServerId, stable: StableServerId) {
        if self.stables.len() <= server.0 {
            self.stables.resize(server.0 + 1, None);
        }
        // A stable id names one server: one another index held before a
        // rebuild moved it is its own no longer.
        for (index, known) in self.stables.iter_mut().enumerate() {
            if index != server.0 && *known == Some(stable) {
                *known = None;
            }
        }
        self.stables[server.0] = Some(stable);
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
    // fault within `post_fault_merge_window` of the last counted one changes
    // nothing.
    pub(super) fn connection_faulted(&mut self, server: ServerId, now: Duration) {
        let redial = self.redial_mut(server);
        if redial
            .last_counted
            .is_some_and(|last| now < last.saturating_add(timing().post_fault_merge_window))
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
        if let Some(on) = self.on_servers.get_mut(server.0) {
            on.doubt = None;
            on.redial_out = false;
        }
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
    pub(super) fn unreachable_at(&self, servers: &[ServerId], now: Duration) -> Option<Duration> {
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

    // A send of `post` was lost: its connection went after some of the body
    // was sent, or its reply was lost and a check did not find it. Whatever
    // the cause, it goes again under its id, under its next id after
    // `SendLimits::lost_sends_per_id` lost sends under one id, and fails once
    // `SendLimits::lost_send_reposts` new ids have had as many: as the server's errors
    // when it answered the last send, readably or not, else as lost.
    fn send_lost(
        &mut self,
        job: &PostJob,
        mut post: Post,
        at: At<'_>,
        error: String,
        progress: &PostProgress,
    ) {
        let limits = send_limits();
        post.tries.lost_sends += 1;
        if post.tries.lost_sends < limits.lost_sends_per_id.get() {
            self.send_again(post);
            return;
        }
        match next_attempt(job, &post) {
            Some(attempt) if post.tries.lost_send_reposts < limits.lost_send_reposts => {
                post.tries.lost_send_reposts += 1;
                post.tries.lost_sends = 0;
                post.attempt = attempt;
                post.tries.reply_lost = false;
                progress.reposts.fetch_add(1, Ordering::AcqRel);
                self.repost(post, progress);
            }
            _ => {
                let why = if at.answered {
                    PartFailure::ServerErrors(error)
                } else {
                    PartFailure::ConnectionDrops(error)
                };
                self.fail(job, post, why, at);
            }
        }
    }

    // When the first of `servers` backing off at `now` may be dialled again;
    // none when none of them is backing off.
    pub(super) fn backoff_ends(&self, servers: &[ServerId], now: Duration) -> Option<Duration> {
        servers
            .iter()
            .filter_map(|&server| self.redial(server).not_before.filter(|&at| at > now))
            .min()
    }

    pub(super) fn backing_off(&self, server: ServerId, now: Duration) -> bool {
        self.redial(server).not_before.is_some_and(|at| at > now)
    }

    // Until when a new lane waits at `now`, if it does. With `servers`
    // named, it waits only while every one of them is backing off, until the
    // first of them may be dialled; with none named, while any server is,
    // until the last may be.
    pub(super) fn redial_wait(&self, servers: &[ServerId], now: Duration) -> Option<Duration> {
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

    // A batch of checks due at `now` for a lane on the server `stable`
    // names: its own, then those any server may answer. With lanes that
    // name no server, any server's.
    fn take_checks(&mut self, stable: Option<StableServerId>, now: Duration) -> Vec<Check> {
        let any_server = self.servers.is_empty();
        let mut taken = Vec::new();
        for pass in [Some(stable), None] {
            for queue in &mut self.checks {
                let take = match pass {
                    Some(stable) => stable.is_some() && queue.server == stable,
                    None => queue.server.is_none() || any_server,
                };
                if take {
                    queue.take_due(now, CHECK_BATCH, &mut taken);
                }
            }
        }
        taken
    }

    // For a worker with no lane: a batch of one server's checks due at
    // `now`, and the server to dial for them, when no lane on it waits for
    // work and it may be dialled.
    fn take_server_checks(&mut self, now: Duration) -> Option<(Vec<Check>, ServerId)> {
        if self.servers.is_empty() {
            return None;
        }
        let (stable, server) = self.checks.iter().find_map(|queue| {
            let stable = queue.server?;
            if queue.waiting > 0 || !queue.due(now) {
                return None;
            }
            let server = self.dial_of(stable)?;
            (self.servers.contains(&server) && self.dial_block(server, now).is_none())
                .then_some((stable, server))
        })?;
        let checks = self.take_checks(Some(stable), now);
        (!checks.is_empty()).then_some((checks, server))
    }

    // What holds the checks due at `now` whose server may not be dialled,
    // and when the first such hold changes (none: never in this run).
    fn held_checks(&self, now: Duration) -> Option<(PostHoldCode, Option<Duration>)> {
        let mut held: Option<(PostHoldCode, Option<Duration>)> = None;
        for queue in &self.checks {
            if !queue.due(now) {
                continue;
            }
            let Some((code, until)) = self.queue_block(queue, now) else {
                continue;
            };
            held = Some(match held {
                None => (code, until),
                Some((first, earlier)) => (
                    first,
                    match (earlier, until) {
                        (Some(a), Some(b)) => Some(a.min(b)),
                        (a, b) => a.or(b),
                    },
                ),
            });
        }
        held
    }

    // Nothing is left to do but checks of servers set aside for the rest of
    // the run: nothing ready, nothing to come, and no other check.
    fn only_refused_checks_left(&self, now: Duration) -> bool {
        !self.ready.has_any()
            && !self.producing()
            && self.checks.iter().any(|queue| !queue.is_empty())
            && self.checks.iter().all(|queue| {
                queue.is_empty() || matches!(self.queue_block(queue, now), Some((_, None)))
            })
    }

    // When the next check falls due that a lane may be had for.
    fn next_due(&self, now: Duration) -> Option<Duration> {
        self.checks
            .iter()
            .filter(|queue| self.queue_block(queue, now).is_none())
            .filter_map(ServerChecks::next_due)
            .min()
    }

    // A file with no acceptance on record, its article accepted in a run
    // that did not save it, takes `at`. Returns whether the part was not
    // delivered before.
    fn deliver(&mut self, check: &Check, progress: &PostProgress, at: u64) -> bool {
        let part = check.post.part;
        let file = &mut self.files[check.post.file as usize];
        if file.accepted(at) {
            self.save.dirty = true;
        }
        file.owed.remove(&part);
        let owner = file.owner as usize;
        let Some(opened) = file.opened.as_mut() else {
            return false;
        };
        if !opened.delivered.set(part) {
            return false;
        }
        if !opened.accepted.get(part) {
            progress.parts_accepted.fetch_add(1, Ordering::AcqRel);
        }
        if check.encoded_bytes > 0 {
            opened.encoded_bytes[part as usize] = check.encoded_bytes;
        }
        self.delivered += 1;
        self.owners[owner].delivered += 1;
        self.save.dirty = true;
        progress.parts_delivered.fetch_add(1, Ordering::AcqRel);
        true
    }

    // `post` failed for good on its try `at`: the job stops, with where the
    // try went and what came back.
    fn fail(&mut self, job: &PostJob, post: Post, why: PartFailure, at: At<'_>) {
        let failed = self.failed_try(Some(&post), &at);
        self.stop_with(PostJobError::PartFailed {
            name: job.files[post.file as usize].name.clone(),
            part: post.part + 1,
            why,
            at: Some(failed),
        });
    }

    // The report of a try `at`, of `post` when it was one's.
    pub(super) fn failed_try(&self, post: Option<&Post>, at: &At<'_>) -> Box<FailedTry> {
        let server = self
            .hosts
            .get(at.server.0)
            .and_then(Option::as_deref)
            .map(str::to_owned);
        Box::new(FailedTry {
            server,
            message_id: post.map(|_| at.message_id.to_owned()),
            stage: at.stage,
            reply: at.reply.map(|(code, text)| (code, reply_text(text))),
            sends: post.map(|post| post.tries.sends),
            ids: post.map(|post| post.attempt.saturating_add(1)),
        })
    }

    // The server refused `post` (441, or 437 to the article) on its try
    // `at`: tried again under the same id, then under new ids, as the
    // limits allow, else the part fails. Refused after the article was sent
    // (`check_first`, with its size), the article is first looked for under
    // the id it was refused under before it goes out under a new one.
    fn rejected(
        &mut self,
        job: &PostJob,
        mut post: Post,
        at: At<'_>,
        error: String,
        check_first: Option<u32>,
        progress: &PostProgress,
    ) {
        // Refused after it was sent, the article is looked for under the id
        // it was refused under before anything is sent again: the server
        // may hold it.
        if let Some(encoded_bytes) = check_first
            && (post.tries.rejected < job.limits.rejected_retries
                || (next_attempt(job, &post).is_some()
                    && post.tries.rejected_reposts < job.limits.rejected_reposts))
        {
            self.check_now(Check {
                post,
                kind: CheckKind::BeforeNewId,
                server: self.stable_of(at.server),
                message_id: at.message_id.to_owned(),
                encoded_bytes,
                try_number: 1,
                due: Duration::ZERO,
                cause: Some(Cause::of(error, &at)),
            });
            return;
        }
        if post.tries.rejected < job.limits.rejected_retries {
            post.tries.rejected += 1;
            self.send_again(post);
            return;
        }
        match next_attempt(job, &post) {
            Some(attempt) if post.tries.rejected_reposts < job.limits.rejected_reposts => {
                post.tries.rejected_reposts += 1;
                post.attempt = attempt;
                post.tries.reply_lost = false;
                progress.reposts.fetch_add(1, Ordering::AcqRel);
                self.repost(post, progress);
            }
            _ => self.fail(job, post, PartFailure::Rejected(error), at),
        }
    }

    // Send `post` again under the same Message-ID, if its resends allow.
    fn resend(&mut self, job: &PostJob, mut post: Post, error: String, at: At<'_>) {
        post.tries.resends += 1;
        if post.tries.resends > job.limits.resends {
            self.fail(job, post, PartFailure::Resends(error), at);
        } else {
            self.send_again(post);
        }
    }

    // A server took `post` at `now` (`at` in Unix seconds), under
    // `message_id` or an id of its own.
    #[expect(
        clippy::too_many_arguments,
        reason = "the answer to one article, with its place and time"
    )]
    pub(super) fn settle_accepted(
        &mut self,
        job: &PostJob,
        progress: &PostProgress,
        server: ServerId,
        post: Post,
        message_id: String,
        server_message_id: Option<String>,
        encoded_bytes: u32,
        now: Duration,
        at: u64,
    ) {
        let mut post = post;
        post.tries.sends = post.tries.sends.saturating_add(1);
        progress.parts_posted.fetch_add(1, Ordering::AcqRel);
        self.server_accepted(server, now);
        if self.files[post.file as usize].accepted(at) {
            self.save.dirty = true;
        }
        // The server may file the article under an id of its own: that is
        // the one checked and written to the NZB.
        let message_id = match server_message_id {
            Some(server_id) if server_id != message_id => {
                self.files[post.file as usize]
                    .server_ids
                    .insert(post.part, server_id.clone());
                self.save.dirty = true;
                server_id
            }
            _ => message_id,
        };
        // Listed in a failed job's NZB from here, at the size it was sent.
        if let Some(opened) = self.files[post.file as usize].opened.as_mut() {
            if opened.accepted.set(post.part) && !opened.delivered.get(post.part) {
                progress.parts_accepted.fetch_add(1, Ordering::AcqRel);
            }
            if encoded_bytes > 0 {
                opened.encoded_bytes[post.part as usize] = encoded_bytes;
            }
        }
        let check = Check {
            post,
            kind: CheckKind::Delivery,
            server: self.stable_of(server),
            message_id,
            encoded_bytes,
            try_number: 1,
            due: now.saturating_add(job.check_delay),
            cause: None,
        };
        if job.check {
            if let Some(stable) = check.server {
                self.files[post.file as usize]
                    .owed
                    .insert(post.part, stable);
                self.save.dirty = true;
            }
            self.queue_mut(check.server).first.push_back(check);
            self.unchecked += 1;
            self.note_checking(progress);
        } else {
            self.deliver(&check, progress, at);
        }
    }

    // A try of `post` failed with `disposition`; see `PostFailure::verdict`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the answer to one article, with its place and time"
    )]
    pub(super) fn settle_failed(
        &mut self,
        job: &PostJob,
        progress: &PostProgress,
        server: ServerId,
        post: Post,
        message_id: String,
        encoded_bytes: u32,
        body_sent: bool,
        failure: (&PostFailure, PostVerdict),
        now: Duration,
    ) {
        let (failure, verdict) = failure;
        let (nntp_error, point) = (&failure.error, failure.point);
        let mut post = post;
        post.tries.sends = post.tries.sends.saturating_add(1);
        let disposition = verdict.disposition;
        let error = match (&failure.reply, nntp_error) {
            // What failed it is the server's own line: one error stands for
            // several codes.
            (Some((code, text)), _) => reply_line(*code, text),
            // It may quote the whole line the server sent.
            (None, NntpError::MalformedResponse(_)) => reply_text(&nntp_error.to_string()),
            (None, other) => other.to_string(),
        };
        let at = At {
            server,
            message_id: &message_id,
            stage: stage_of(point),
            reply: failure
                .reply
                .as_ref()
                .map(|(code, text)| (*code, text.as_str())),
            answered: failure.reply.is_some()
                || matches!(nntp_error, NntpError::MalformedResponse(_)),
        };
        // The server refuses the job (its account, or posting): it is set
        // aside (see `refuse`), and the article goes to another server,
        // counted against nothing.
        if let Some(refusal) = refusal_of(disposition) {
            let failed = self.failed_try(Some(&post), &at);
            self.send_again(post);
            self.refuse(server, refusal, error, Some(failed), now);
            return;
        }
        match disposition {
            // The connection's route went away under the article: it says
            // nothing of the server or the article. The server does not back
            // off, and the article goes again as it was, counted against
            // nothing; the lanes wait for the route as any lane does.
            PostDisposition::ResendSameId
                if verdict.route_lost && point != PostPoint::AwaitingReply =>
            {
                self.send_again(post);
            }
            // The connection failed before the article or while it was
            // sent: the server said nothing of it, and its new lanes back
            // off. Lost before any of the body, the article goes again as
            // it was; after some of it, the loss counts against the article.
            PostDisposition::ResendSameId
                if point != PostPoint::AwaitingReply && connection_fault(nntp_error) =>
            {
                self.connection_faulted(server, now);
                if body_sent {
                    self.send_lost(job, post, at, error, progress);
                } else {
                    self.send_again(post);
                }
            }
            // The server turned the POST away before the article (for want
            // of room, or for its own trouble): it said nothing of the
            // article, which goes again as it was, counted against nothing,
            // and the server's new lanes back off.
            PostDisposition::ResendSameId | PostDisposition::WaitForConnectionRoom
                if point == PostPoint::BeforeArticle =>
            {
                self.connection_faulted(server, now);
                self.send_again(post);
            }
            // The server failed the article while it was sent, its
            // connection still up: the article goes again, counted against
            // its resends, and the server's new lanes back off.
            PostDisposition::ResendSameId => {
                self.connection_faulted(server, now);
                self.resend(job, post, error, at);
            }
            PostDisposition::WaitForConnectionRoom if point != PostPoint::AwaitingReply => {
                self.connection_faulted(server, now);
                self.resend(job, post, error, at);
            }
            // The reply was lost, or was not the server taking it: one check
            // before it is sent again, whether or not the job checks its
            // posts, asked of the server it went to. The server's new lanes
            // back off, unless the route went away under the reply.
            PostDisposition::CheckBeforeResend | PostDisposition::WaitForConnectionRoom => {
                if !verdict.route_lost {
                    self.connection_faulted(server, now);
                }
                let cause = Cause::of(error, &at);
                self.check_now(Check {
                    post,
                    kind: CheckKind::BeforeResend,
                    server: self.stable_of(server),
                    message_id,
                    encoded_bytes,
                    try_number: 1,
                    due: Duration::ZERO,
                    cause: Some(cause),
                });
            }
            // A 441 to an id whose earlier post lost its reply may mean the
            // server holds that post: asked first.
            PostDisposition::Rejected if post.tries.reply_lost => {
                let cause = Cause::of(error, &at);
                self.check_now(Check {
                    post,
                    kind: CheckKind::AfterRejection,
                    server: self.stable_of(server),
                    message_id,
                    encoded_bytes,
                    try_number: 1,
                    due: Duration::ZERO,
                    cause: Some(cause),
                });
            }
            // Refused after the article was sent, it is looked for before it
            // goes out under a new id; refused at the POST, it was not sent.
            PostDisposition::Rejected => {
                let check_first = (point == PostPoint::AwaitingReply).then_some(encoded_bytes);
                self.rejected(job, post, at, error, check_first, progress);
            }
            // Taken above.
            PostDisposition::ServerRefusesPosting
            | PostDisposition::ServerConfiguration
            | PostDisposition::WaitForCredentials => {}
        }
    }

    // A server answered a batch of checks.
    #[expect(
        clippy::too_many_arguments,
        reason = "the answer to one batch, with its place and time"
    )]
    pub(super) fn settle_checks(
        &mut self,
        job: &PostJob,
        progress: &PostProgress,
        server: ServerId,
        checks: Vec<Check>,
        answers: (&[bool], &[weaver_nntp::blocking::CheckMiss]),
        now: Duration,
        at: u64,
    ) {
        let (found, misses) = answers;
        // A server that finds what it took has its backoff end; one that
        // finds nothing has not shown it takes posts again.
        if found.contains(&true) {
            self.server_answered(server);
        }
        for (index, (check, &found)) in checks.into_iter().zip(found).enumerate() {
            match (check.kind, found) {
                (CheckKind::Delivery, true) => {
                    self.unchecked = self.unchecked.saturating_sub(1);
                    if self.deliver(&check, progress, at) {
                        progress.checked.fetch_add(1, Ordering::AcqRel);
                    }
                }
                (
                    CheckKind::BeforeResend | CheckKind::AfterRejection | CheckKind::BeforeNewId,
                    true,
                ) => {
                    // The post whose reply was lost, or that the server
                    // refused, arrived.
                    progress.parts_posted.fetch_add(1, Ordering::AcqRel);
                    if self.deliver(&check, progress, at) {
                        progress.checked.fetch_add(1, Ordering::AcqRel);
                    }
                }
                // The send is lost: it counts against the article as a body
                // cut while it was sent does. What the server answered to
                // the post, when it answered, is what a failure reports.
                (CheckKind::BeforeResend, false) => {
                    let mut post = check.post;
                    post.tries.reply_lost = true;
                    let error = match check.cause.as_deref() {
                        Some(cause) if cause.answered => cause.error.clone(),
                        _ => "the reply to the post was lost".into(),
                    };
                    self.send_lost(job, post, At::caused(server, &check), error, progress);
                }
                // Not there: the refusal stands, and the part goes on as
                // refused: sent again, or under a new id.
                (CheckKind::AfterRejection | CheckKind::BeforeNewId, false) => {
                    let error = check
                        .cause
                        .as_ref()
                        .map(|cause| cause.error.clone())
                        .unwrap_or_default();
                    self.rejected(
                        job,
                        check.post,
                        At::caused(server, &check),
                        error,
                        None,
                        progress,
                    );
                }
                (CheckKind::Resume, found) => {
                    self.settle_resume(&check, found, progress, at);
                }
                (CheckKind::Delivery, false) if check.try_number < job.limits.check_tries => {
                    progress.failures.fetch_add(1, Ordering::AcqRel);
                    let recheck = Check {
                        try_number: check.try_number + 1,
                        due: now.saturating_add(job.limits.recheck_delay),
                        ..check
                    };
                    self.queue_mut(recheck.server).later.push_back(recheck);
                }
                (CheckKind::Delivery, false) => {
                    progress.failures.fetch_add(1, Ordering::AcqRel);
                    self.unchecked = self.unchecked.saturating_sub(1);
                    let mut post = check.post;
                    // Found missing: no longer listed as accepted.
                    let file = &mut self.files[post.file as usize];
                    file.owed.remove(&post.part);
                    if let Some(opened) = file.opened.as_mut() {
                        unaccept(opened, post.part, progress);
                    }
                    match next_attempt(job, &post) {
                        Some(attempt)
                            if post.tries.missing_reposts < job.limits.missing_reposts =>
                        {
                            post.tries.missing_reposts += 1;
                            post.attempt = attempt;
                            post.tries.reply_lost = false;
                            progress.reposts.fetch_add(1, Ordering::AcqRel);
                            self.repost(post, progress);
                        }
                        _ => {
                            // The failure carries the server's answer to the
                            // last check.
                            let mut failed_at = At::check(server, &check);
                            failed_at.reply = misses
                                .get(index)
                                .and_then(Option::as_ref)
                                .map(|(code, text)| (*code, text.as_str()));
                            self.fail(job, post, PartFailure::Missing, failed_at);
                        }
                    }
                }
            }
        }
        self.note_checking(progress);
    }

    // The lane failed under a batch of checks, or the server answered with
    // something other than its findings: no check is answered. Each is
    // taken again first, by its own server, counted against nothing, and
    // the server's new lanes back off. Only a server that says it does not
    // have an article (430) makes a miss.
    pub(super) fn check_lane_failed(
        &mut self,
        server: ServerId,
        checks: Vec<Check>,
        now: Duration,
    ) {
        self.connection_faulted(server, now);
        self.checks_back(checks);
    }
}

// The next task for `owner`'s pipeline worker, waited for.
pub(super) fn next_task<C: Clock>(shared: &Shared, clock: &C, owner: u32) -> Task {
    let mut state = shared.lock();
    state.owners[owner as usize].in_task = false;
    loop {
        if state.finished() || shared.halted() {
            return Task::Done;
        }
        let now = clock.now();
        let due = state.save_due(now);
        let task = state.take_task(owner);
        // A part held at the mark can make a save due: the save thread
        // hears of it.
        if !due && state.save_due(now) {
            shared.woken.notify_all();
        }
        if let Some(task) = task {
            state.owners[owner as usize].in_task = true;
            return task;
        }
        if state.owner_done(owner) {
            return Task::Done;
        }
        // The last article to come may have just gone: the idle hold of
        // the lanes runs from here, and they hear of it.
        if state.was_active && !state.active(now) {
            shared.woken.notify_all();
        }
        state = clock.wait(&shared.woken, state, None);
    }
}

// The next thing for a posting worker: checks that are due, else a ready
// article, else the next check's time or a change.
//
// Work goes to a worker holding a lane first: a worker with none (`lane`
// none) takes work only while no worker holding one waits here, so a lane
// is dialled only for work no open lane is free to take. A check goes only
// to a lane on the server that took its post: a worker with no lane takes a
// server's checks while no lane on that server waits here and the server
// may be dialled, and dials that server for them. With no such worker
// waiting, a worker holding a lane with nothing of its own to do gives it
// back and dials that server instead. While it may not (it is
// backing off, or set aside), its checks wait, and a worker with nothing
// else to do shows the hold that server causes.
//
// Whether a lane is idle is the job's, not the worker's: a worker holding a
// lane is told `Idle` only once the job has had nothing to send, no article
// to come and no check due for `IDLE_LANE_HOLD` (see `State::active`). Every
// worker holding a lane is then told so at the same time. A lane on a server
// backing off is told `Idle` at once: its next send waits for the backoff;
// one on a server in doubt after a refusal (see `State::refuse`) works on.
pub(super) fn next_work<L: PostingLanes, C: Clock>(
    run: &Run<'_, L, C>,
    shared: &Shared,
    lane: Option<LaneOn>,
) -> Work {
    let mut state = shared.lock();
    let mut counted = false;
    let mut holding = None;
    let work = loop {
        if state.finished() || shared.halted() {
            break Work::Exit;
        }
        // While the lanes switch, a lane goes back and nothing goes out.
        if state.switching {
            if lane.is_some() {
                break Work::Idle;
            }
            state = run.clock.wait(&shared.woken, state, None);
            continue;
        }
        let now = run.clock.now();
        let active = state.active(now);
        if let Some(on) = lane {
            // A lane on a server in doubt after a refusal on another of its
            // connections works on: the backoff holds only new lanes.
            if state.backing_off(on.server, now) && !state.doubted(on.server) {
                break Work::Idle;
            }
            // Checks that are due go before the next article: a batch at a
            // time, so they never wait for the articles to drain.
            let checks = state.take_checks(Some(on.stable), now);
            if !checks.is_empty() {
                break Work::Checks { checks, dial: None };
            }
            if let Some(article) = state.ready.take() {
                break Work::Post(article);
            }
            if !active && now >= state.idle_at() {
                break Work::Idle;
            }
            // Another server's checks are due and no worker with no lane
            // waits to dial it: this one does, its lane going back first.
            if state.free_waiting == 0
                && let Some((checks, server)) = state.take_server_checks(now)
            {
                break Work::Checks {
                    checks,
                    dial: Some(server),
                };
            }
        } else {
            if state.lanes_waiting == 0 {
                let checks = state.take_checks(None, now);
                if !checks.is_empty() {
                    break Work::Checks { checks, dial: None };
                }
            }
            if let Some((checks, server)) = state.take_server_checks(now) {
                break Work::Checks {
                    checks,
                    dial: Some(server),
                };
            }
            if state.lanes_waiting == 0
                && state.ready.len() > state.article_dials
                && let Some(article) = state.ready.take()
            {
                state.article_dials += 1;
                break Work::Post(article);
            }
        }
        if !counted {
            match lane {
                Some(on) => {
                    state.lanes_waiting += 1;
                    state.queue_mut(Some(on.stable)).waiting += 1;
                }
                None => state.free_waiting += 1,
            }
            counted = true;
        }
        // A check due now is one a worker with no lane leaves to a worker
        // holding one: it waits to be told the work is still there.
        let mut deadline = state.next_due(now).filter(|&due| due > now);
        if lane.is_some() && !active {
            let idle_at = state.idle_at();
            deadline = Some(deadline.map_or(idle_at, |due| due.min(idle_at)));
        }
        // Checks held by their server: shown, and looked at again when
        // their server's hold changes.
        if lane.is_none() {
            match state.held_checks(now) {
                Some((code, until)) => {
                    if !active && state.only_refused_checks_left(now) {
                        let asides = state.set_asides();
                        state.stop_refused(&asides);
                        continue;
                    }
                    let hold = PostHold::of(code);
                    match &holding {
                        None => holding = Some(run.progress.holds.hold(hold)),
                        Some(holding) => holding.set(hold),
                    }
                    if let Some(until) = until {
                        deadline = Some(deadline.map_or(until, |due| due.min(until)));
                    }
                }
                None => holding = None,
            }
        }
        state = run.clock.wait(&shared.woken, state, deadline);
    };
    if counted && lane.is_none() {
        state.free_waiting -= 1;
    }
    if counted && let Some(on) = lane {
        state.lanes_waiting -= 1;
        state.queue_mut(Some(on.stable)).waiting -= 1;
        // A worker with no lane that left work for this one looks again.
        let now = run.clock.now();
        if state.ready.has_any() || state.checks_due(now) {
            drop(state);
            shared.woken.notify_all();
        }
    }
    work
}

// A file is read through its path only as `open_walked` checks it.
pub(super) fn check_regular(name: &str, path: &Path, size: u64) -> Result<(), PostJobError> {
    // Read only through the open handle, which `open_walked` checks; a link
    // here is refused before it is opened.
    let metadata = std::fs::symlink_metadata(path).map_err(|source| PostJobError::Open {
        name: name.to_owned(),
        source,
    })?;
    if !metadata.file_type().is_file() {
        return Err(PostJobError::Open {
            name: name.to_owned(),
            source: std::io::Error::new(std::io::ErrorKind::InvalidData, "not a regular file"),
        });
    }
    let found = metadata.len();
    if found != size {
        return Err(PostJobError::SizeChanged {
            name: name.to_owned(),
            expected: size,
            found,
        });
    }
    Ok(())
}

// What is kept by each server's pool index, by its index after a switch of
// the lanes moved it (see `PostingLanes::switch`); a server lanes no longer
// come from is dropped.
fn remap<T: Clone + Default>(by_server: Vec<T>, moved: &[Option<ServerId>]) -> Vec<T> {
    let mut remapped = Vec::new();
    for (old, kept) in by_server.into_iter().enumerate() {
        if let Some(Some(new)) = moved.get(old) {
            if remapped.len() <= new.0 {
                remapped.resize(new.0 + 1, T::default());
            }
            remapped[new.0] = kept;
        }
    }
    remapped
}

// `part` is no longer accepted: found missing, or posted again under a new
// id. Counted out unless it was delivered.
fn unaccept(opened: &mut Opened, part: u32, progress: &PostProgress) {
    if opened.accepted.clear(part) && !opened.delivered.get(part) {
        progress.parts_accepted.fetch_sub(1, Ordering::AcqRel);
    }
}
