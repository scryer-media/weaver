// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A torrent's state as consumers see it, read off what the session reports
//! and what holds it back, and its seeding goal.

use crate::jobs::wait_reason::WaitCode;
pub use weaver_server_torrent_store::torrents::status::*;
use weaver_torrent::{FetchPhase, TorrentStats, TorrentStatsState};

use std::num::NonZeroU32;

use crate::jobs::JobId;
use crate::jobs::handle::HoldTarget;
use crate::jobs::{HoldOrigin, HoldOwner, HoldSet};
use crate::settings::TorrentLimit;
use crate::torrents::service::cause::{EngineFault, RestoreHeld};
use crate::torrents::service::fault::Shared;
use crate::torrents::sessions::{RouteDetail, RouteFailure, TorrentRouteReason};
use crate::torrents::store::LinkedFault;
use crate::torrents::{KeptIntent, TorrentIntent, TorrentState};

/// A reason the service gives a torrent's state itself, carried typed, never
/// as words: the API sends it as an enum for the web to put in words, the
/// support bundle and the torrent's job row by its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stated {
    /// Kept from starting for room on its disk, as a usenet job waits.
    DiskSpace,
    /// Kept from starting by a disk that never holds what it has left to
    /// fetch, as a usenet job is.
    DiskTooSmall,
    /// A write found no room: it fetches nothing and keeps seeding.
    DiskFull,
    /// Stopped once its seeding goal was met.
    GoalMet,
    /// Held in the queue by a hold from this origin.
    Held(HoldOrigin),
    /// Fetching its metadata, asking for peers where this phase asks.
    Fetching(FetchPhase),
    /// Writing nothing until it is known whether another torrent lists its
    /// files: it fetches nothing and keeps seeding.
    ListersUnknown,
    /// Stopped, as the bytes of a file it wants could not be copied out of
    /// its side store. It has words beside it: that, and the error while it
    /// is held.
    CopyFailed,
    /// Stopped for files that are another torrent's too, which it may not
    /// write. It has words beside it: what became of them.
    Linked(LinkedFault),
    /// Stopped, as its save folder leads to another place than when its
    /// files were written there, until it is rechecked.
    FolderChanged,
}

/// The words beside [`Stated::CopyFailed`].
pub const COPY_FAILED: &str = "could not copy a file's bytes out of the side store";

impl Stated {
    pub const ALL: [Self; 16] = [
        Self::DiskSpace,
        Self::DiskTooSmall,
        Self::DiskFull,
        Self::GoalMet,
        Self::Held(HoldOrigin::Manual),
        Self::Held(HoldOrigin::Scheduled),
        Self::Held(HoldOrigin::SpeedTest),
        Self::Held(HoldOrigin::Wifi),
        Self::Fetching(FetchPhase::Trackers),
        Self::Fetching(FetchPhase::Discovery),
        Self::Fetching(FetchPhase::Waiting),
        Self::ListersUnknown,
        Self::CopyFailed,
        Self::Linked(LinkedFault::Write),
        Self::Linked(LinkedFault::ListedByAnother { other: JobId(0) }),
        Self::FolderChanged,
    ];

    /// The wait its torrent's job gives: a wait for room and a hold are what
    /// a usenet job waiting for the same gives.
    pub const fn wait(self) -> WaitCode {
        match self {
            Self::DiskSpace => WaitCode::DiskSpace,
            Self::DiskTooSmall => WaitCode::DiskTooSmall,
            Self::DiskFull => WaitCode::DiskFull,
            Self::GoalMet => WaitCode::GoalMet,
            Self::Held(origin) => WaitCode::Held(origin),
            Self::Fetching(FetchPhase::Trackers) => WaitCode::FetchTrackers,
            Self::Fetching(FetchPhase::Discovery) => WaitCode::FetchDiscovery,
            Self::Fetching(FetchPhase::Waiting) => WaitCode::FetchWaiting,
            Self::ListersUnknown => WaitCode::ListersUnknown,
            Self::CopyFailed => WaitCode::CopyFailed,
            Self::Linked(LinkedFault::Write | LinkedFault::Changed { .. }) => WaitCode::LinkedFiles,
            Self::Linked(LinkedFault::ListedByAnother { .. }) => WaitCode::ListedFiles,
            Self::FolderChanged => WaitCode::FolderChanged,
        }
    }

    /// Its key in the support bundle.
    pub const fn key(self) -> &'static str {
        self.wait().as_str()
    }
}

// Its key names it whole: two reasons with one key are one reason.
impl std::hash::Hash for Stated {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.key().hash(state);
    }
}

/// Why a torrent is held out of every session for its files, its pieces kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilesHeld {
    /// Not one of the files its pieces are in was there when it was loaded:
    /// it is held stopped until a start, a recheck or a move looks again.
    Missing,
    /// Its save folder leads elsewhere than when its files were written
    /// there: it is held stopped until a recheck.
    FolderChanged,
}

/// Why a check reads a torrent's pieces back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckCause {
    /// Weaver's own: as it joins its session, or after its files changed.
    Joining,
    /// A recheck was asked for.
    Asked,
    /// The recheck asked for has read them all, and what it found is yet to
    /// be judged.
    Unjudged,
}

/// What the session says of a torrent.
#[derive(Debug, Clone, PartialEq)]
pub enum Engine {
    /// Not in a session.
    Absent,
    /// In a session, starting from what was saved; no check reads pieces.
    Starting,
    /// Reading every piece back.
    Checking,
    Live {
        finished: bool,
        peers: u32,
        /// A write found no room: it fetches nothing and keeps seeding.
        upload_mode: bool,
    },
    Paused {
        finished: bool,
    },
    /// An SSL torrent with no identity to present: it runs nowhere.
    NeedsCertificate,
    Error(EngineFault),
    /// Stopped for files that are another torrent's too, which it may not
    /// write.
    Linked(LinkedFault),
}

impl Engine {
    /// Running in its session past any check: neither starting, checking,
    /// paused nor stopped.
    pub fn running(&self) -> bool {
        matches!(self, Self::Live { .. })
    }

    /// Every piece it wants is had (libtorrent `torrent::is_finished`).
    pub fn finished(&self) -> bool {
        matches!(
            self,
            Self::Live { finished: true, .. } | Self::Paused { finished: true }
        )
    }

    pub fn of(stats: &TorrentStats) -> Self {
        match &stats.state {
            TorrentStatsState::Initializing { checking: true, .. } => Self::Checking,
            TorrentStatsState::Initializing {
                checking: false, ..
            } => Self::Starting,
            TorrentStatsState::Live => Self::Live {
                finished: stats.finished,
                peers: stats
                    .live
                    .as_ref()
                    .map_or(0, |live| live.snapshot.peer_stats.live),
                upload_mode: stats.live.as_ref().is_some_and(|live| live.upload_mode),
            },
            TorrentStatsState::Paused => Self::Paused {
                finished: stats.finished,
            },
            TorrentStatsState::NeedsCertificate => Self::NeedsCertificate,
            TorrentStatsState::Error => Self::Error(
                stats
                    .error
                    .clone()
                    .map_or(EngineFault::Unsaid, EngineFault::Session),
            ),
        }
    }
}

/// A torrent seeds once it is complete or once it has every piece it wants,
/// whichever files it leaves out (qBittorrent `TorrentImpl::isFinished`).
pub fn seeding(complete: bool, engine: &Engine) -> bool {
    complete || engine.finished()
}

/// Why a torrent has no session to run in.
#[derive(Debug, Clone, PartialEq)]
pub enum Held {
    /// Its route is down, for the reason given.
    RouteDown(RouteFailure),
    /// Every session there can be is in use by other routes.
    SessionLimit,
    /// Its route's session could not be built.
    Session(RouteFailure),
}

impl Held {
    /// Torrents are off. That stops every torrent; a route opening queues
    /// it, and any other hold stalls it.
    pub fn off(&self) -> bool {
        matches!(self, Self::RouteDown(failure) if failure.reason == TorrentRouteReason::TorrentsDisabled)
    }

    // The state of one a hold other than torrents being off keeps waiting.
    fn waiting(&self) -> TorrentState {
        if self.reason() == TorrentRouteReason::Opening {
            // In no session yet, as one with no session waits for one.
            TorrentState::Queued
        } else {
            TorrentState::Stalled
        }
    }

    fn reason(&self) -> TorrentRouteReason {
        match self {
            Self::RouteDown(failure) | Self::Session(failure) => failure.reason,
            Self::SessionLimit => TorrentRouteReason::SessionLimit,
        }
    }

    // The diagnostic behind the hold's reason, when it has one: why the
    // session could not be built, or why the leg is down. Torrents being
    // off has none: a stop with words is a failure.
    fn diagnostic(&self) -> Option<RouteDetail> {
        if self.off() {
            return None;
        }
        match self {
            Self::RouteDown(failure) | Self::Session(failure) => failure
                .detail
                .clone()
                .filter(|detail| !detail.to_string().is_empty()),
            Self::SessionLimit => None,
        }
    }
}

/// What went wrong with a torrent, shown in its own words.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum Fault {
    #[error("{0}")]
    Engine(EngineFault),
    #[error("{0}")]
    RestoreHeld(RestoreHeld),
    /// It seeds from its download folder: it did not move once complete.
    #[error("{0}")]
    MoveFailed(super::service::ActionError),
}

/// What a torrent says of its state beside its reason. The words are made
/// where they are shown.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum TorrentDetail {
    #[error("{0}")]
    Fault(Fault),
    /// The diagnostic behind the hold of its route.
    #[error("{0}")]
    Route(RouteDetail),
    #[error("{0}")]
    Linked(LinkedFault),
    /// `LinkedFault::ListedByAnother`, with the other torrent by its name,
    /// where a person reads it.
    #[error(
        "the torrent \"{name}\" has one of the files to be written, and nothing is written to it"
    )]
    ListedByAnother { name: String },
    /// The words beside [`Stated::CopyFailed`], and the error while it is
    /// held.
    #[error("{}", COPY_FAILED)]
    CopyFailed,
    #[error("{}: {}", COPY_FAILED, .0)]
    CopyFailedWith(Shared<std::io::Error>),
}

#[cfg(any(test, feature = "test-support"))]
impl TorrentDetail {
    /// A detail that says `words`.
    pub fn said(words: &'static str) -> std::sync::Arc<Self> {
        use crate::torrents::service::ActionError;
        use crate::torrents::service::cause::InvalidCause;
        std::sync::Arc::new(Self::Fault(Fault::MoveFailed(ActionError::Invalid(
            InvalidCause::Test(words),
        ))))
    }
}

/// Why a torrent is in its state: its fault, or, while its route holds it,
/// by the route's reason and the diagnostic behind it.
#[derive(Debug, Clone, PartialEq)]
pub enum Why {
    Said(Fault),
    /// A reason the service states itself.
    Stated(Stated),
    Route(TorrentRouteReason, Option<RouteDetail>),
}

/// A torrent's reason taken apart for its view.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WhyParts {
    /// Its fault, or the route's diagnostic, or a linked file's fault or a
    /// failed copy; no other stated reason's.
    pub detail: Option<TorrentDetail>,
    pub stated: Option<Stated>,
    pub route_reason: Option<TorrentRouteReason>,
}

impl Why {
    pub fn split(why: Option<Self>) -> WhyParts {
        match why {
            Some(Self::Said(fault)) => WhyParts {
                detail: Some(TorrentDetail::Fault(fault)),
                ..WhyParts::default()
            },
            Some(Self::Stated(stated)) => WhyParts {
                detail: match stated {
                    Stated::Linked(fault) => Some(TorrentDetail::Linked(fault)),
                    Stated::CopyFailed => Some(TorrentDetail::CopyFailed),
                    Stated::DiskSpace
                    | Stated::DiskTooSmall
                    | Stated::DiskFull
                    | Stated::GoalMet
                    | Stated::Held(_)
                    | Stated::Fetching(_)
                    | Stated::ListersUnknown
                    | Stated::FolderChanged => None,
                },
                stated: Some(stated),
                ..WhyParts::default()
            },
            Some(Self::Route(reason, diagnostic)) => WhyParts {
                detail: diagnostic.map(TorrentDetail::Route),
                stated: None,
                route_reason: Some(reason),
            },
            None => WhyParts::default(),
        }
    }
}

impl From<Stated> for Why {
    fn from(stated: Stated) -> Self {
        Self::Stated(stated)
    }
}

impl From<EngineFault> for Why {
    fn from(fault: EngineFault) -> Self {
        Self::Said(Fault::Engine(fault))
    }
}

impl From<RestoreHeld> for Why {
    fn from(held: RestoreHeld) -> Self {
        Self::Said(Fault::RestoreHeld(held))
    }
}

/// What stopped a torrent, for a reader that decides by it: set by
/// `project`, and only beside `TorrentState::Stopped`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StopCause {
    /// It was asked to stop.
    Asked,
    /// Its seeding goal was met.
    GoalMet,
    /// Torrents are off: it goes on once they are on.
    TorrentsOff,
    /// A wind-down stopped it: it goes on once torrents are on.
    WoundDown,
    /// The bytes of a file it wants could not be copied out of its side
    /// store.
    CopyFailed,
    /// It was asked to stop, and its restore is held for a fault.
    RestoreHeld,
    /// An error of its own or its session's stopped it.
    Error,
    /// Files that are another torrent's too, which it may not write.
    Linked,
    /// Its save folder leads elsewhere than when its files were written.
    FolderChanged,
}

/// What a torrent shows: its state, the reason behind it when there is one
/// to give, and what stopped it while it is stopped.
#[derive(Debug, Clone, PartialEq)]
pub struct Projected {
    pub state: TorrentState,
    pub why: Option<Why>,
    pub stopped: Option<StopCause>,
}

impl Projected {
    fn new(state: TorrentState, why: Option<Why>) -> Self {
        Self {
            state,
            why,
            stopped: None,
        }
    }

    fn stopped(cause: StopCause, why: Option<Why>) -> Self {
        Self {
            state: TorrentState::Stopped,
            why,
            stopped: Some(cause),
        }
    }
}

/// Everything a torrent's state is read from.
#[derive(Debug, Clone, PartialEq)]
pub struct Observed {
    pub engine: Engine,
    /// Why its pieces are read back, while they are.
    pub check: CheckCause,
    pub has_metadata: bool,
    /// Where its metadata fetch asks for peers, while one runs.
    pub fetch: Option<FetchPhase>,
    pub complete: bool,
    /// What the operator asked, or what else stopped or paused it.
    pub kept: KeptIntent,
    /// Held back by the download queue.
    pub queued: bool,
    /// Who holds it stopped, while a hold does.
    pub paused_by: Option<HoldOrigin>,
    pub held: Option<Held>,
    /// Its directory is being moved; it goes on from the new one.
    pub moving: bool,
    /// Why its restore is held, while it is: one a crash holds keeps the
    /// torrent paused, or stopped, until a resume.
    pub restore_held: Option<RestoreHeld>,
    /// Why it did not move to its save folder once complete: it seeds from
    /// its download folder until a start moves it.
    pub move_failed: Option<super::service::ActionError>,
    /// Why it is held out of every session for its files.
    pub files_held: Option<FilesHeld>,
    /// It waits for room on its disk, as a usenet job held for disk space
    /// does: in upload mode, seeding, until room is made.
    pub disk_space: bool,
    /// It writes nothing until it is known who else lists its files.
    pub listers_unknown: bool,
    /// The disk it waits on never holds what it has left to fetch.
    pub disk_too_small: bool,
    /// Its seeding goal is met, as the goal check reads it now
    /// ([`stopped_goal_met`]): only then is a stopped seed stopped by it.
    pub goal_met: bool,
}

impl Observed {
    fn seeding(&self) -> bool {
        seeding(self.complete, &self.engine)
    }

    /// Whether every piece it wants is had where it is: complete as its
    /// state reads it ([`seeding`]), with no check running, which lets go
    /// of its pieces until it ends, and not held for its files. A complete
    /// torrent keeps when it completed through both, until the check finds
    /// a file it wants short.
    pub fn has_wanted(&self) -> bool {
        self.seeding() && !matches!(self.engine, Engine::Checking) && self.files_held.is_none()
    }

    // Its stop while a fault holds its restore.
    fn restore_stop(&self) -> Option<Projected> {
        let held = self.restore_held.clone()?;
        Some(Projected::stopped(
            StopCause::RestoreHeld,
            Some(held.into()),
        ))
    }

    // Its stop with nothing wrong, by `cause` unless its goal is met.
    fn stopped(&self, cause: StopCause) -> Projected {
        if let Some(held) = self.restore_stop() {
            return held;
        }
        if self.seeding() && self.goal_met {
            return Projected::stopped(StopCause::GoalMet, Some(Stated::GoalMet.into()));
        }
        Projected::stopped(cause, None)
    }

    // Why it waits for its disk: for room, or for a disk that holds it.
    fn disk_stated(&self) -> Stated {
        if self.disk_too_small {
            Stated::DiskTooSmall
        } else {
            Stated::DiskSpace
        }
    }
}

/// Whether a stopped torrent's seeding goal is met, as the goal check reads
/// it now. A stop ends the unbroken run a consecutive seed-time goal
/// counts, so for a torrent its goal stopped that goal reads every second
/// seeded: the run it was met in is over, not undone. One a wind-down
/// stopped (`wound_down`) is read as the wind-down's resume reads it.
pub fn stopped_goal_met(
    policy: &crate::settings::Seeding,
    counters: &crate::torrents::TorrentCounters,
    held_bytes: u64,
    now_ms: i64,
    wound_down: bool,
) -> bool {
    let mut policy = *policy;
    if !wound_down {
        policy.seed_time_counting = crate::settings::SeedTimeCounting::Cumulative;
    }
    goal_left(&policy, counters, held_bytes, now_ms).is_none()
}

/// The state, the reason behind it when there is one to give, and what
/// stopped it.
pub fn project(seen: &Observed) -> Projected {
    // A torrent starting from what was saved shows that before anything
    // else, a move or a stop included (qBittorrent
    // `TorrentImpl::updateState`, torrentimpl.cpp:1291-1293, decides
    // CheckingResumeData first), except for a recheck asked for: nothing
    // saved vouches for it, so its check starts from nothing.
    let rechecking = match seen.check {
        CheckCause::Joining => false,
        CheckCause::Asked => matches!(seen.engine, Engine::Starting | Engine::Checking),
        CheckCause::Unjudged => true,
    };
    if matches!(seen.engine, Engine::Starting) && !rechecking {
        return Projected::new(TorrentState::CheckingResumeData, None);
    }
    // A move shows next: the torrent's files are on their way, whatever
    // else the engine is doing with them (qBittorrent
    // `TorrentImpl::updateState` decides Moving before Checking).
    if seen.moving {
        return Projected::new(TorrentState::Moving, None);
    }
    // Files not there show next, whatever the torrent was asked to be
    // (qBittorrent `TorrentImpl::updateState` decides MissingFiles after
    // Moving and before anything else, torrentimpl.cpp:1299-1301), and so
    // does a folder that leads elsewhere.
    match seen.files_held {
        Some(FilesHeld::Missing) => return Projected::new(TorrentState::FilesMissing, None),
        Some(FilesHeld::FolderChanged) => {
            return Projected::stopped(
                StopCause::FolderChanged,
                Some(Stated::FolderChanged.into()),
            );
        }
        None => {}
    }
    // A recheck asked for shows until it is judged, also on a paused or
    // stopped torrent: qBittorrent `TorrentImpl::forceRecheck` starts a stopped one
    // with the stop condition FilesChecked (torrentimpl.cpp:1744-1749), so
    // it is stopped again only once its files are checked.
    if rechecking {
        return Projected::new(TorrentState::CheckingFiles, None);
    }
    match seen.kept {
        KeptIntent::Intent(TorrentIntent::Paused) | KeptIntent::AwaitingCheck => {
            return Projected::new(
                TorrentState::Paused,
                seen.restore_held.clone().map(Why::from),
            );
        }
        KeptIntent::Intent(TorrentIntent::Stopped) => {
            return seen.stopped(StopCause::Asked);
        }
        KeptIntent::WoundDown => return seen.stopped(StopCause::WoundDown),
        // A fault, whether or not the torrent completed or met its goal.
        KeptIntent::CopyFailed => {
            return seen.restore_stop().unwrap_or_else(|| {
                Projected::stopped(StopCause::CopyFailed, Some(Stated::CopyFailed.into()))
            });
        }
        KeptIntent::Intent(TorrentIntent::Resumed) => {}
    }
    // Any other check shows while it runs, past whatever holds the torrent
    // in the queue (qBittorrent `TorrentImpl::updateState` decides Checking
    // before Queued, and only for a torrent that is not stopped; one stopped
    // that is rechecked was started for it, above).
    if matches!(seen.engine, Engine::Checking) {
        return Projected::new(TorrentState::CheckingFiles, None);
    }
    // A hold on the queue leaves the torrent as it was asked to be, and
    // holds it in the queue, as it does any other job; the hold says whose.
    if let Some(origin) = seen.paused_by {
        return Projected::new(TorrentState::Queued, Some(Stated::Held(origin).into()));
    }
    if let Some(held) = &seen.held {
        let why = Some(Why::Route(held.reason(), held.diagnostic()));
        // Off stops it; any other hold leaves it waiting.
        return if held.off() {
            Projected::stopped(StopCause::TorrentsOff, why)
        } else {
            Projected::new(held.waiting(), why)
        };
    }
    if !seen.has_metadata {
        return Projected::new(
            TorrentState::FetchingMetadata,
            seen.fetch.map(|phase| Stated::Fetching(phase).into()),
        );
    }
    if seen.queued {
        return Projected::new(TorrentState::Queued, None);
    }
    // Kept from starting for room on its disk, it waits in the queue and
    // says so as a usenet job does. Waiting in upload mode is told below.
    if seen.disk_space && !matches!(seen.engine, Engine::Live { .. }) {
        return Projected::new(TorrentState::Queued, Some(seen.disk_stated().into()));
    }
    match &seen.engine {
        // In no session yet: it waits for one to take it.
        Engine::Absent => Projected::new(TorrentState::Queued, None),
        Engine::Starting => Projected::new(TorrentState::CheckingResumeData, None),
        Engine::Checking => Projected::new(TorrentState::CheckingFiles, None),
        // A torrent seeds whatever its unpacking came to.
        Engine::Live { .. } | Engine::Paused { .. } if seen.seeding() => {
            let why = seen
                .move_failed
                .as_ref()
                .map(|error| Why::Said(Fault::MoveFailed(error.clone())));
            Projected::new(TorrentState::Seeding, why)
        }
        // Waiting for room, it says so as a usenet job does.
        Engine::Live {
            upload_mode: true, ..
        } if seen.disk_space => {
            Projected::new(TorrentState::Stalled, Some(seen.disk_stated().into()))
        }
        Engine::Live {
            upload_mode: true, ..
        } if seen.listers_unknown => {
            Projected::new(TorrentState::Stalled, Some(Stated::ListersUnknown.into()))
        }
        Engine::Live {
            upload_mode: true, ..
        } => Projected::new(TorrentState::Stalled, Some(Stated::DiskFull.into())),
        Engine::Live { peers: 0, .. } => Projected::new(TorrentState::Stalled, None),
        Engine::Live { .. } => Projected::new(TorrentState::Downloading, None),
        Engine::Paused { .. } => Projected::new(TorrentState::Paused, None),
        Engine::NeedsCertificate => Projected::new(TorrentState::NeedsCertificate, None),
        Engine::Error(error) => Projected::stopped(StopCause::Error, Some(error.clone().into())),
        Engine::Linked(fault) => {
            Projected::stopped(StopCause::Linked, Some(Stated::Linked(*fault).into()))
        }
    }
}

/// A torrent as the download queue sees it, in the order it was added.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Queued {
    pub job_id: JobId,
    /// Complete or finished: it seeds, and fetches nothing.
    pub seeding: bool,
    pub forced: bool,
    pub paused: bool,
    /// Under a tracker rule that never pauses, still downloading or with
    /// its seeding goal to meet.
    pub runs_through_schedule: bool,
    /// Running, its download rate stayed under the slow threshold for the
    /// whole timer, while slow torrents take no slot (libtorrent
    /// `torrent::is_inactive` under `dont_count_slow_torrents`).
    pub slow: bool,
}

impl Queued {
    /// The torrent as the holds are asked about it.
    pub fn target(&self) -> HoldTarget {
        HoldTarget {
            owner: HoldOwner::Class(crate::torrents::CLASS),
            complete: self.seeding,
            runs_through_schedule: self.runs_through_schedule,
        }
    }
}

/// Each torrent's turn, in queue order, starting from `slots`: of those no
/// hold stops, every forced, seeding or slow one runs, and as many of the
/// rest that are not paused as `slots` holds. Only a torrent still
/// downloading, and not slow, takes a slot; each one still downloading
/// takes a rank. With them, the queue's end as the walk left it.
pub fn turns(torrents: &[Queued], mut slots: Slots, holds: &HoldSet) -> (Vec<Turn>, Slots) {
    let turns = torrents
        .iter()
        .map(|torrent| slots.take(torrent, holds))
        .collect();
    (turns, slots)
}

/// A torrent's turn in the queue: whether it runs, and its place among
/// the torrents still downloading.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Turn {
    pub active: bool,
    pub rank: Option<u32>,
}

/// A walk down the queue: the download slots still free and the ranks
/// given. A torrent's turn depends only on those before it, so the walk's
/// end is all a torrent added after them needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slots {
    // `None` while the limit is unlimited.
    left: Option<u32>,
    ranked: u32,
}

impl Slots {
    /// The slots `max_active` gives an empty queue.
    pub fn new(max_active: TorrentLimit) -> Self {
        Self {
            left: max_active.count().map(NonZeroU32::get),
            ranked: 0,
        }
    }

    /// No slot at all: only forced and seeding torrents run.
    pub fn none() -> Self {
        Self {
            left: Some(0),
            ranked: 0,
        }
    }

    /// The turn of `torrent`, next in the queue.
    pub fn take(&mut self, torrent: &Queued, holds: &HoldSet) -> Turn {
        let rank = (!torrent.seeding).then(|| {
            self.ranked += 1;
            self.ranked
        });
        Turn {
            active: self.admit(torrent, holds),
            rank,
        }
    }

    // Whether `torrent` runs: taking a slot if it is still downloading,
    // not forced and not slow. A slow torrent runs on beside the limit
    // (libtorrent `session_impl::recalculate_auto_managed_torrents`).
    fn admit(&mut self, torrent: &Queued, holds: &HoldSet) -> bool {
        if holds.reason_for(torrent.target()).is_some() {
            return false;
        }
        if torrent.forced || torrent.seeding {
            return true;
        }
        if torrent.paused {
            return false;
        }
        if torrent.slow {
            return true;
        }
        match &mut self.left {
            None => true,
            Some(0) => false,
            Some(left) => {
                *left -= 1;
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::proxies::LegDown;

    fn session(words: &str) -> EngineFault {
        EngineFault::Session(weaver_torrent::TorrentFault::Stopped(std::sync::Arc::new(
            anyhow::Error::msg(words.to_owned()),
        )))
    }

    // Each detail reads as it did when a view carried it as words.
    #[test]
    fn each_detail_keeps_its_released_words() {
        for (detail, words) in [
            (
                TorrentDetail::Fault(Fault::Engine(session("disk gone"))),
                "disk gone",
            ),
            (
                TorrentDetail::Route(RouteDetail::Down(LegDown::said("tunnel gone"))),
                "tunnel gone",
            ),
            (
                TorrentDetail::ListedByAnother {
                    name: "other".to_owned(),
                },
                "the torrent \"other\" has one of the files to be written, \
                 and nothing is written to it",
            ),
            (
                TorrentDetail::CopyFailed,
                "could not copy a file's bytes out of the side store",
            ),
            (
                TorrentDetail::CopyFailedWith(std::io::Error::other("disk gone").into()),
                "could not copy a file's bytes out of the side store: disk gone",
            ),
        ] {
            assert_eq!(detail.to_string(), words);
        }
    }

    // What a torrent shows, without what stopped it.
    fn project(seen: &Observed) -> (TorrentState, Option<Why>) {
        let shown = super::project(seen);
        assert_eq!(
            shown.stopped.is_some(),
            shown.state == TorrentState::Stopped
        );
        (shown.state, shown.why)
    }

    // Each cause of a stop, from what makes it.
    #[test]
    fn a_stop_names_its_cause() {
        let held = Some(RestoreHeld::Crashed(
            weaver_server_base::runtime::panic_trap::Crash {
                message: "lantern".to_owned(),
            },
        ));
        let asked = Observed {
            kept: KeptIntent::Intent(TorrentIntent::Stopped),
            ..seen(Engine::Paused { finished: true })
        };
        let wound = Observed {
            kept: KeptIntent::WoundDown,
            ..asked.clone()
        };
        let copy_failed = Observed {
            kept: KeptIntent::CopyFailed,
            ..asked.clone()
        };
        let off = Some(Held::RouteDown(TorrentRouteReason::TorrentsDisabled.into()));
        for (observed, cause) in [
            (asked.clone(), Some(StopCause::Asked)),
            (
                Observed {
                    goal_met: true,
                    ..asked.clone()
                },
                Some(StopCause::GoalMet),
            ),
            (
                Observed {
                    goal_met: true,
                    restore_held: held.clone(),
                    ..asked.clone()
                },
                Some(StopCause::RestoreHeld),
            ),
            // The one it was asked for stands while torrents are off.
            (
                Observed {
                    held: off.clone(),
                    ..asked.clone()
                },
                Some(StopCause::Asked),
            ),
            // So does a wind-down's, which is no one's asking.
            (wound.clone(), Some(StopCause::WoundDown)),
            (
                Observed {
                    held: off.clone(),
                    ..wound.clone()
                },
                Some(StopCause::WoundDown),
            ),
            (
                Observed {
                    goal_met: true,
                    ..wound
                },
                Some(StopCause::GoalMet),
            ),
            // A failed copy is a fault, complete, its goal met or torrents
            // off; a fault that holds its restore is told first.
            (copy_failed.clone(), Some(StopCause::CopyFailed)),
            (
                Observed {
                    complete: true,
                    goal_met: true,
                    held: off.clone(),
                    ..copy_failed.clone()
                },
                Some(StopCause::CopyFailed),
            ),
            (
                Observed {
                    restore_held: held.clone(),
                    ..copy_failed
                },
                Some(StopCause::RestoreHeld),
            ),
            (
                Observed {
                    held: off.clone(),
                    ..seen(Engine::Absent)
                },
                Some(StopCause::TorrentsOff),
            ),
            (
                Observed {
                    held: off,
                    kept: KeptIntent::Intent(TorrentIntent::Paused),
                    ..seen(Engine::Absent)
                },
                None,
            ),
            (
                Observed {
                    held: Some(Held::SessionLimit),
                    ..seen(Engine::Absent)
                },
                None,
            ),
            (
                seen(Engine::Error(session("disk gone"))),
                Some(StopCause::Error),
            ),
            (
                seen(Engine::Linked(LinkedFault::Write)),
                Some(StopCause::Linked),
            ),
        ] {
            assert_eq!(super::project(&observed).stopped, cause, "{observed:?}");
        }
    }

    // The torrents the queue lets run.
    fn active(torrents: &[Queued], max_active: u32, holds: &HoldSet) -> BTreeSet<JobId> {
        let slots = NonZeroU32::new(max_active)
            .map_or_else(Slots::none, |count| Slots::new(TorrentLimit::Count(count)));
        let (turns, _) = turns(torrents, slots, holds);
        torrents
            .iter()
            .zip(turns)
            .filter(|(_, turn)| turn.active)
            .map(|(torrent, _)| torrent.job_id)
            .collect()
    }

    fn seen(engine: Engine) -> Observed {
        Observed {
            engine,
            check: CheckCause::Joining,
            has_metadata: true,
            fetch: None,
            complete: false,
            kept: KeptIntent::Intent(TorrentIntent::Resumed),
            queued: false,
            paused_by: None,
            held: None,
            moving: false,
            restore_held: None,
            move_failed: None,
            files_held: None,
            disk_space: false,
            listers_unknown: false,
            disk_too_small: false,
            goal_met: false,
        }
    }

    // Each reason the service states has a key of its own, one a usenet
    // job waiting for the same gives, and reaches the view typed, with no
    // words beside it but what is wrong with the linked files, or that a
    // copy failed.
    #[test]
    fn a_stated_reason_keeps_its_key_and_reaches_the_view_without_words() {
        assert_eq!(
            Stated::ALL.map(Stated::key),
            [
                "disk_space",
                "disk_too_small",
                "disk_full",
                "goal_met",
                "paused",
                "scheduled",
                "speed test",
                "wifi",
                "fetch_trackers",
                "fetch_discovery",
                "fetch_waiting",
                "listers_unknown",
                "copy_failed",
                "linked_files",
                "listed_files",
                "folder_changed",
            ]
        );
        assert_eq!(
            Stated::DiskSpace.key(),
            crate::jobs::wait_reason::WaitCode::DiskSpace.as_str()
        );
        assert_eq!(
            Stated::DiskTooSmall.key(),
            crate::jobs::wait_reason::WaitCode::DiskTooSmall.as_str()
        );
        for origin in [
            HoldOrigin::Manual,
            HoldOrigin::Scheduled,
            HoldOrigin::SpeedTest,
            HoldOrigin::Wifi,
        ] {
            assert_eq!(Stated::Held(origin).key(), origin.reason());
        }
        let keys: std::collections::HashSet<_> = Stated::ALL.map(Stated::key).into();
        assert_eq!(keys.len(), Stated::ALL.len());
        assert_eq!(TORRENTS_OFF, "torrents are off");
        for stated in Stated::ALL {
            assert_eq!(
                Why::split(Some(stated.into())),
                WhyParts {
                    detail: match stated {
                        Stated::Linked(fault) => Some(TorrentDetail::Linked(fault)),
                        Stated::CopyFailed => Some(TorrentDetail::CopyFailed),
                        _ => None,
                    },
                    stated: Some(stated),
                    route_reason: None,
                }
            );
        }
        // Words that read like a stated reason's key are free words.
        assert_eq!(
            Why::split(Some(session(Stated::GoalMet.key()).into())),
            WhyParts {
                detail: Some(TorrentDetail::Fault(Fault::Engine(session("goal_met")))),
                ..WhyParts::default()
            }
        );
    }

    // Whatever it was asked to be, and whatever its session says.
    #[test]
    fn a_torrent_whose_folder_leads_elsewhere_is_stopped_and_says_so() {
        for kept in [
            KeptIntent::Intent(TorrentIntent::Resumed),
            KeptIntent::Intent(TorrentIntent::Paused),
            KeptIntent::Intent(TorrentIntent::Stopped),
            KeptIntent::WoundDown,
        ] {
            let observed = Observed {
                files_held: Some(FilesHeld::FolderChanged),
                kept,
                ..seen(Engine::Absent)
            };
            assert_eq!(
                super::project(&observed),
                Projected {
                    state: TorrentState::Stopped,
                    why: Some(Why::Stated(Stated::FolderChanged)),
                    stopped: Some(StopCause::FolderChanged),
                }
            );
            assert!(!observed.has_wanted());
        }
    }

    // A torrent whose files were not there when it was loaded says so,
    // paused, stopped, complete or held; a move or a start from what was
    // saved shows first.
    #[test]
    fn a_torrent_whose_files_are_missing_says_so() {
        let missing = |engine| Observed {
            files_held: Some(FilesHeld::Missing),
            ..seen(engine)
        };
        for observed in [
            missing(Engine::Absent),
            Observed {
                complete: true,
                ..missing(Engine::Absent)
            },
            Observed {
                kept: KeptIntent::Intent(TorrentIntent::Paused),
                ..missing(Engine::Absent)
            },
            Observed {
                kept: KeptIntent::Intent(TorrentIntent::Stopped),
                complete: true,
                ..missing(Engine::Absent)
            },
            Observed {
                queued: true,
                paused_by: Some(HoldOrigin::Manual),
                ..missing(Engine::Absent)
            },
        ] {
            assert_eq!(
                project(&observed),
                (TorrentState::FilesMissing, None),
                "{observed:?}"
            );
        }
        assert_eq!(
            project(&Observed {
                moving: true,
                ..missing(Engine::Absent)
            }),
            (TorrentState::Moving, None)
        );
        assert_eq!(
            project(&missing(Engine::Starting)),
            (TorrentState::CheckingResumeData, None)
        );
    }

    // A magnet fetching its metadata says where it asks for peers.
    #[test]
    fn a_fetch_names_where_it_asks_for_peers() {
        for phase in [
            FetchPhase::Trackers,
            FetchPhase::Discovery,
            FetchPhase::Waiting,
        ] {
            assert_eq!(
                project(&Observed {
                    has_metadata: false,
                    fetch: Some(phase),
                    ..seen(Engine::Absent)
                }),
                (
                    TorrentState::FetchingMetadata,
                    Some(Stated::Fetching(phase).into())
                )
            );
        }
    }

    // An SSL torrent with no certificate to present says so, complete or
    // not, until its rule gives one; asked to stop, it stops.
    #[test]
    fn an_ssl_torrent_without_a_certificate_needs_one() {
        assert_eq!(
            project(&seen(Engine::NeedsCertificate)),
            (TorrentState::NeedsCertificate, None)
        );
        assert_eq!(
            project(&Observed {
                complete: true,
                ..seen(Engine::NeedsCertificate)
            }),
            (TorrentState::NeedsCertificate, None)
        );
        assert_eq!(
            project(&Observed {
                kept: KeptIntent::Intent(TorrentIntent::Paused),
                ..seen(Engine::NeedsCertificate)
            }),
            (TorrentState::Paused, None)
        );
    }

    // A torrent starting from what was saved says so before anything else,
    // as qBittorrent decides CheckingResumeData first
    // (torrentimpl.cpp:1291-1293). One in no session yet is queued.
    #[test]
    fn a_starting_torrent_checks_its_resume_data_before_anything_else() {
        let starting = seen(Engine::Starting);
        for observed in [
            starting.clone(),
            Observed {
                moving: true,
                ..starting.clone()
            },
            Observed {
                kept: KeptIntent::Intent(TorrentIntent::Stopped),
                complete: true,
                ..starting.clone()
            },
            Observed {
                kept: KeptIntent::Intent(TorrentIntent::Paused),
                ..starting.clone()
            },
            Observed {
                paused_by: Some(HoldOrigin::Scheduled),
                ..starting.clone()
            },
            Observed {
                queued: true,
                has_metadata: false,
                ..starting.clone()
            },
        ] {
            assert_eq!(
                project(&observed),
                (TorrentState::CheckingResumeData, None),
                "{observed:?}"
            );
        }
        assert_eq!(project(&seen(Engine::Absent)), (TorrentState::Queued, None));
        assert_eq!(
            project(&Observed {
                queued: true,
                ..seen(Engine::Absent)
            }),
            (TorrentState::Queued, None)
        );
    }

    // A torrent past its saved state and waiting its turn to hash reads as
    // checking its files, with nothing hashed yet, and follows the rules of
    // a check; only one still loading what was saved checks its resume data.
    #[test]
    fn a_torrent_waiting_its_turn_to_hash_checks_its_files() {
        let initializing = |checking| TorrentStats {
            state: TorrentStatsState::Initializing {
                paused: false,
                checking,
            },
            file_progress: vec![0],
            error: None,
            progress_bytes: 0,
            uploaded_bytes: 0,
            total_bytes: 8192,
            finished: false,
            live: None,
        };
        let waiting = seen(Engine::of(&initializing(true)));
        assert_eq!(project(&waiting), (TorrentState::CheckingFiles, None));
        assert_eq!(
            project(&Observed {
                queued: true,
                ..waiting.clone()
            }),
            (TorrentState::CheckingFiles, None)
        );
        assert_eq!(
            project(&Observed {
                kept: KeptIntent::Intent(TorrentIntent::Paused),
                ..waiting
            }),
            (TorrentState::Paused, None)
        );
        assert_eq!(
            project(&seen(Engine::of(&initializing(false)))),
            (TorrentState::CheckingResumeData, None)
        );
    }

    // A recheck asked for shows until it is judged, whatever was asked of the
    // torrent (qBittorrent `TorrentImpl::forceRecheck` starts a stopped one
    // until its files are checked); any other check of one paused or stopped
    // leaves it so. A move and files not there show before both.
    #[test]
    fn a_recheck_asked_for_shows_on_a_paused_or_stopped_torrent() {
        let checked = |kept, check| Observed {
            kept,
            check,
            ..seen(Engine::Checking)
        };
        for (kept, joining) in [
            (
                KeptIntent::Intent(TorrentIntent::Resumed),
                TorrentState::CheckingFiles,
            ),
            (
                KeptIntent::Intent(TorrentIntent::Paused),
                TorrentState::Paused,
            ),
            (
                KeptIntent::Intent(TorrentIntent::Stopped),
                TorrentState::Stopped,
            ),
            (KeptIntent::AwaitingCheck, TorrentState::Paused),
            (KeptIntent::WoundDown, TorrentState::Stopped),
            (KeptIntent::CopyFailed, TorrentState::Stopped),
        ] {
            assert_eq!(
                project(&checked(kept, CheckCause::Joining)).0,
                joining,
                "{kept:?}"
            );
            let asked = checked(kept, CheckCause::Asked);
            assert_eq!(
                project(&asked),
                (TorrentState::CheckingFiles, None),
                "{kept:?}"
            );
            for (first, state) in [
                (
                    Observed {
                        engine: Engine::Starting,
                        ..asked.clone()
                    },
                    TorrentState::CheckingFiles,
                ),
                (
                    Observed {
                        check: CheckCause::Unjudged,
                        engine: Engine::Paused { finished: true },
                        ..asked.clone()
                    },
                    TorrentState::CheckingFiles,
                ),
                (
                    Observed {
                        moving: true,
                        ..asked.clone()
                    },
                    TorrentState::Moving,
                ),
                (
                    Observed {
                        files_held: Some(FilesHeld::Missing),
                        ..asked.clone()
                    },
                    TorrentState::FilesMissing,
                ),
            ] {
                assert_eq!(project(&first).0, state, "{kept:?}");
            }
            // One stopped before its end leaves it as it was asked to be.
            assert_eq!(
                project(&Observed {
                    engine: Engine::Paused { finished: false },
                    ..asked
                }),
                project(&Observed {
                    kept,
                    ..seen(Engine::Paused { finished: false })
                }),
                "{kept:?}"
            );
        }
    }

    // A torrent whose directory is on the move says so, whatever its
    // session is doing.
    #[test]
    fn a_moving_torrent_shows_as_moving() {
        let moving = |engine| Observed {
            moving: true,
            ..seen(engine)
        };
        assert_eq!(
            project(&moving(Engine::Live {
                finished: false,
                peers: 3,
                upload_mode: false
            })),
            (TorrentState::Moving, None)
        );
        assert_eq!(
            project(&moving(Engine::Checking)),
            (TorrentState::Moving, None)
        );
        assert_eq!(
            project(&Observed {
                kept: KeptIntent::Intent(TorrentIntent::Paused),
                ..moving(Engine::Paused { finished: false })
            }),
            (TorrentState::Moving, None)
        );
    }

    #[test]
    fn the_state_follows_the_session_and_what_holds_it() {
        let live = Engine::Live {
            finished: false,
            peers: 3,
            upload_mode: false,
        };
        assert_eq!(
            project(&seen(live.clone())),
            (TorrentState::Downloading, None)
        );
        assert_eq!(
            project(&seen(Engine::Live {
                finished: false,
                peers: 0,
                upload_mode: false,
            })),
            (TorrentState::Stalled, None)
        );
        assert_eq!(
            project(&seen(Engine::Starting)),
            (TorrentState::CheckingResumeData, None)
        );
        assert_eq!(project(&seen(Engine::Absent)), (TorrentState::Queued, None));
        assert_eq!(
            project(&seen(Engine::Checking)),
            (TorrentState::CheckingFiles, None)
        );
        // A check shows while it runs, past what holds the torrent in the
        // queue; a paused or stopped torrent checked as it joins its session
        // is still paused or stopped.
        assert_eq!(
            project(&Observed {
                kept: KeptIntent::Intent(TorrentIntent::Paused),
                ..seen(Engine::Checking)
            }),
            (TorrentState::Paused, None)
        );
        assert_eq!(
            project(&Observed {
                kept: KeptIntent::Intent(TorrentIntent::Stopped),
                complete: true,
                goal_met: true,
                ..seen(Engine::Checking)
            }),
            (TorrentState::Stopped, Some(Stated::GoalMet.into()))
        );
        for held in [
            Observed {
                queued: true,
                ..seen(Engine::Checking)
            },
            Observed {
                paused_by: Some(HoldOrigin::Manual),
                ..seen(Engine::Checking)
            },
        ] {
            assert_eq!(project(&held), (TorrentState::CheckingFiles, None));
        }
        assert_eq!(
            project(&Observed {
                complete: true,
                ..seen(live.clone())
            }),
            (TorrentState::Seeding, None)
        );
        assert_eq!(
            project(&Observed {
                has_metadata: false,
                ..seen(Engine::Absent)
            }),
            (TorrentState::FetchingMetadata, None)
        );
        assert_eq!(
            project(&Observed {
                queued: true,
                ..seen(Engine::Paused { finished: false })
            }),
            (TorrentState::Queued, None)
        );
        // A hold outranks what else holds a torrent, a complete torrent it
        // stops waits in the queue, not seeding, and the hold says whose it
        // is.
        assert_eq!(
            project(&Observed {
                paused_by: Some(HoldOrigin::SpeedTest),
                complete: true,
                held: Some(Held::RouteDown(RouteFailure::leg_down(LegDown::said("")))),
                ..seen(Engine::Paused { finished: true })
            }),
            (
                TorrentState::Queued,
                Some(Stated::Held(HoldOrigin::SpeedTest).into())
            )
        );
        assert_eq!(
            project(&Observed {
                kept: KeptIntent::Intent(TorrentIntent::Paused),
                held: Some(Held::RouteDown(RouteFailure::leg_down(LegDown::said("")))),
                ..seen(live.clone())
            }),
            (TorrentState::Paused, None)
        );
        assert_eq!(
            project(&Observed {
                complete: true,
                held: Some(Held::RouteDown(RouteFailure::leg_down(LegDown::said("")))),
                ..seen(Engine::Absent)
            }),
            (
                TorrentState::Stalled,
                Some(Why::Route(TorrentRouteReason::LegDown, None))
            )
        );
        assert_eq!(
            project(&Observed {
                held: Some(Held::RouteDown(RouteFailure::leg_down(LegDown::said(
                    "tunnel gone"
                )))),
                ..seen(Engine::Absent)
            }),
            (
                TorrentState::Stalled,
                Some(Why::Route(
                    TorrentRouteReason::LegDown,
                    Some(RouteDetail::Down(LegDown::said("tunnel gone")))
                ))
            )
        );
        // A full disk: the session fetches nothing and keeps seeding.
        assert_eq!(
            project(&seen(Engine::Live {
                finished: false,
                peers: 3,
                upload_mode: true,
            })),
            (TorrentState::Stalled, Some(Stated::DiskFull.into()))
        );
        // Not a full disk but who else lists its files is what it waits for.
        assert_eq!(
            project(&Observed {
                listers_unknown: true,
                ..seen(Engine::Live {
                    finished: false,
                    peers: 3,
                    upload_mode: true,
                })
            }),
            (TorrentState::Stalled, Some(Stated::ListersUnknown.into()))
        );
        // Waiting for room on its disk, it says so as a usenet job held for
        // disk space does.
        assert_eq!(
            project(&Observed {
                disk_space: true,
                ..seen(Engine::Live {
                    finished: false,
                    peers: 3,
                    upload_mode: true,
                })
            }),
            (TorrentState::Stalled, Some(Stated::DiskSpace.into()))
        );
        // Kept from starting for room on its disk, it waits in the queue.
        assert_eq!(
            project(&Observed {
                disk_space: true,
                ..seen(Engine::Paused { finished: false })
            }),
            (TorrentState::Queued, Some(Stated::DiskSpace.into()))
        );
        // Kept from starting by a disk that never holds it, it says so, as
        // a usenet job does, waiting or seeding.
        assert_eq!(
            project(&Observed {
                disk_space: true,
                disk_too_small: true,
                ..seen(Engine::Paused { finished: false })
            }),
            (TorrentState::Queued, Some(Stated::DiskTooSmall.into()))
        );
        assert_eq!(
            project(&Observed {
                disk_space: true,
                disk_too_small: true,
                ..seen(Engine::Live {
                    finished: false,
                    peers: 3,
                    upload_mode: true,
                })
            }),
            (TorrentState::Stalled, Some(Stated::DiskTooSmall.into()))
        );
        assert_eq!(
            project(&Observed {
                complete: true,
                kept: KeptIntent::Intent(TorrentIntent::Stopped),
                goal_met: true,
                ..seen(live.clone())
            }),
            (TorrentState::Stopped, Some(Stated::GoalMet.into()))
        );
        // A stopped seed whose goal the check does not find met, as one a
        // wind-down stopped, says nothing of a goal.
        assert_eq!(
            project(&Observed {
                complete: true,
                kept: KeptIntent::Intent(TorrentIntent::Stopped),
                ..seen(live.clone())
            }),
            (TorrentState::Stopped, None)
        );
        // An engine error on a complete torrent is the error, never the goal.
        assert_eq!(
            project(&Observed {
                complete: true,
                ..seen(Engine::Error(session("disk gone")))
            }),
            (TorrentState::Stopped, Some(session("disk gone").into()))
        );
        assert_eq!(
            project(&Observed {
                kept: KeptIntent::Intent(TorrentIntent::Stopped),
                ..seen(live)
            }),
            (TorrentState::Stopped, None)
        );
    }

    // A torrent with every piece it wants seeds, whichever files it leaves
    // out and whether or not its job is complete; wanting a file it lacks
    // takes it back to downloading.
    #[test]
    fn a_finished_torrent_seeds_until_it_wants_more() {
        let live = |finished, peers| Engine::Live {
            finished,
            peers,
            upload_mode: false,
        };
        assert_eq!(project(&seen(live(true, 0))), (TorrentState::Seeding, None));
        assert_eq!(project(&seen(live(true, 3))), (TorrentState::Seeding, None));
        assert_eq!(
            project(&seen(Engine::Paused { finished: true })),
            (TorrentState::Seeding, None)
        );
        assert_eq!(
            project(&seen(live(false, 0))),
            (TorrentState::Stalled, None)
        );
        assert_eq!(
            project(&seen(live(false, 3))),
            (TorrentState::Downloading, None)
        );
        // Stopped once seeding with its goal met, it says so; stopped short
        // of seeding, or with the goal unmet, it does not.
        let stopped = |engine| Observed {
            kept: KeptIntent::Intent(TorrentIntent::Stopped),
            goal_met: true,
            ..seen(engine)
        };
        assert_eq!(
            project(&stopped(Engine::Paused { finished: true })),
            (TorrentState::Stopped, Some(Stated::GoalMet.into()))
        );
        assert_eq!(
            project(&Observed {
                goal_met: false,
                ..stopped(Engine::Paused { finished: true })
            }),
            (TorrentState::Stopped, None)
        );
        assert_eq!(
            project(&stopped(Engine::Paused { finished: false })),
            (TorrentState::Stopped, None)
        );
        // Asked to pause, it is paused; an engine error is the error.
        assert_eq!(
            project(&Observed {
                kept: KeptIntent::Intent(TorrentIntent::Paused),
                ..seen(live(true, 3))
            }),
            (TorrentState::Paused, None)
        );
        assert_eq!(
            project(&seen(Engine::Error(session("disk gone")))),
            (TorrentState::Stopped, Some(session("disk gone").into()))
        );
    }

    #[test]
    fn a_torrent_with_no_session_says_why() {
        assert_eq!(
            project(&Observed {
                held: Some(Held::SessionLimit),
                ..seen(Engine::Absent)
            }),
            (
                TorrentState::Stalled,
                Some(Why::Route(TorrentRouteReason::SessionLimit, None))
            )
        );
        assert_eq!(
            project(&Observed {
                complete: true,
                held: Some(Held::SessionLimit),
                ..seen(Engine::Absent)
            }),
            (
                TorrentState::Stalled,
                Some(Why::Route(TorrentRouteReason::SessionLimit, None))
            )
        );
        assert_eq!(
            project(&Observed {
                held: Some(Held::Session(RouteFailure::with_detail(
                    crate::torrents::sessions::TorrentRouteReason::ListenPortUnavailable,
                    crate::torrents::sessions::RouteDetail::Down(LegDown::said(
                        "no listening port"
                    ))
                ))),
                ..seen(Engine::Absent)
            }),
            (
                TorrentState::Stalled,
                Some(Why::Route(
                    TorrentRouteReason::ListenPortUnavailable,
                    Some(RouteDetail::Down(LegDown::said("no listening port")))
                ))
            )
        );
        assert_eq!(
            project(&Observed {
                complete: true,
                held: Some(Held::RouteDown(TorrentRouteReason::TorrentsDisabled.into())),
                ..seen(Engine::Absent)
            }),
            (
                TorrentState::Stopped,
                Some(Why::Route(TorrentRouteReason::TorrentsDisabled, None))
            )
        );
        // Waiting on its route's session to open, it is queued for it.
        assert_eq!(
            project(&Observed {
                held: Some(Held::Session(crate::torrents::sessions::OPENING)),
                ..seen(Engine::Absent)
            }),
            (
                TorrentState::Queued,
                Some(Why::Route(TorrentRouteReason::Opening, None))
            )
        );
    }

    #[test]
    fn the_queue_runs_forced_and_complete_torrents_beside_its_limit() {
        let torrent = |id, seeding, forced, paused| Queued {
            job_id: JobId(id),
            seeding,
            forced,
            paused,
            runs_through_schedule: false,
            slow: false,
        };
        let torrents = [
            torrent(1, true, false, false),
            torrent(2, false, false, true),
            torrent(3, false, false, false),
            torrent(4, false, true, false),
            torrent(5, false, false, false),
            torrent(6, false, false, false),
        ];
        let ids = |hold: Option<crate::jobs::Hold>| {
            let mut holds = HoldSet::default();
            if let Some(hold) = hold {
                holds.hold(hold);
            }
            active(&torrents, 2, &holds)
                .into_iter()
                .map(|id| id.0)
                .collect::<Vec<_>>()
        };
        let hold = |scope, owner| {
            Some(crate::jobs::Hold {
                origin: HoldOrigin::Manual,
                scope,
                owner,
            })
        };
        use crate::jobs::HoldScope;
        assert_eq!(ids(None), [1, 3, 4, 5]);
        // A pause stops every download, forced ones too, and leaves the
        // complete ones seeding; pausing everything stops those too, and a
        // hold over the torrents alone stops them as one over the queue does.
        assert_eq!(ids(hold(HoldScope::Downloads, HoldOwner::All)), [1]);
        assert!(ids(hold(HoldScope::Everything, HoldOwner::All)).is_empty());
        assert!(
            ids(hold(
                HoldScope::Everything,
                HoldOwner::Class(crate::torrents::CLASS)
            ))
            .is_empty()
        );
        assert_eq!(eta_seconds(1000, 300), Some(4));
        assert_eq!(eta_seconds(1000, 0), None);
    }

    // The limit counts the torrents still downloading: however many are
    // complete, forced or paused, the first `max_active` of the rest run,
    // no slot runs none of them, and no limit runs them all.
    #[test]
    fn only_downloading_torrents_take_a_slot() {
        let torrent = |id, seeding| Queued {
            job_id: JobId(id),
            seeding,
            forced: false,
            paused: false,
            runs_through_schedule: false,
            slow: false,
        };
        let torrents = [
            torrent(1, true),
            torrent(2, true),
            torrent(3, false),
            torrent(4, true),
            torrent(5, false),
            torrent(6, false),
        ];
        let ids = |max_active| {
            active(&torrents, max_active, &HoldSet::default())
                .into_iter()
                .map(|id| id.0)
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(0), [1, 2, 4]);
        assert_eq!(ids(1), [1, 2, 3, 4]);
        assert_eq!(ids(2), [1, 2, 3, 4, 5]);
        assert_eq!(ids(9), [1, 2, 3, 4, 5, 6]);
        let (unlimited, _) = turns(
            &torrents,
            Slots::new(TorrentLimit::Unlimited),
            &HoldSet::default(),
        );
        assert!(unlimited.iter().all(|turn| turn.active));
    }

    // Only a torrent running in its session past any check can be slow:
    // not one starting, checking its files, paused or stopped.
    #[test]
    fn only_a_live_engine_runs() {
        assert!(
            Engine::Live {
                finished: false,
                peers: 0,
                upload_mode: false
            }
            .running()
        );
        for engine in [
            Engine::Absent,
            Engine::Starting,
            Engine::Checking,
            Engine::Paused { finished: false },
            Engine::NeedsCertificate,
            Engine::Error(session("gone")),
        ] {
            assert!(!engine.running(), "{engine:?}");
        }
    }

    // A slow torrent runs on and takes no slot, so the next one waiting
    // starts; it still takes its rank. Paused, it runs no more than any.
    #[test]
    fn a_slow_torrent_runs_beside_the_limit() {
        let torrent = |id, slow, paused| Queued {
            job_id: JobId(id),
            seeding: false,
            forced: false,
            paused,
            runs_through_schedule: false,
            slow,
        };
        let walk = |torrents: &[Queued]| {
            let (turns, _) = turns(
                torrents,
                Slots::new(TorrentLimit::Count(NonZeroU32::new(1).unwrap())),
                &HoldSet::default(),
            );
            turns
                .iter()
                .map(|turn| (turn.active, turn.rank))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            walk(&[torrent(1, false, false), torrent(2, false, false)]),
            [(true, Some(1)), (false, Some(2))]
        );
        assert_eq!(
            walk(&[torrent(1, true, false), torrent(2, false, false)]),
            [(true, Some(1)), (true, Some(2))]
        );
        assert_eq!(
            walk(&[torrent(1, true, true), torrent(2, false, false)]),
            [(false, Some(1)), (true, Some(2))]
        );
        // Recovered, it counts again and the walk in queue order decides.
        assert_eq!(
            walk(&[
                torrent(1, false, false),
                torrent(2, true, false),
                torrent(3, false, false)
            ]),
            [(true, Some(1)), (true, Some(2)), (false, Some(3))]
        );
    }

    // With no torrent slow, as when slow torrents are counted, the walk
    // gives every turn the walk before slow torrents gave, over seeded
    // queues of every mix, limit and hold.
    #[test]
    fn with_no_slow_torrent_the_turns_are_the_walk_before_it() {
        use crate::jobs::{Hold, HoldScope};

        // The walk as it was before slow torrents.
        fn before(torrents: &[Queued], mut left: Option<u32>, holds: &HoldSet) -> Vec<Turn> {
            let mut ranked = 0;
            torrents
                .iter()
                .map(|torrent| {
                    let rank = (!torrent.seeding).then(|| {
                        ranked += 1;
                        ranked
                    });
                    let active = if holds.reason_for(torrent.target()).is_some() {
                        false
                    } else if torrent.forced || torrent.seeding {
                        true
                    } else if torrent.paused {
                        false
                    } else {
                        match &mut left {
                            None => true,
                            Some(0) => false,
                            Some(left) => {
                                *left -= 1;
                                true
                            }
                        }
                    };
                    Turn { active, rank }
                })
                .collect()
        }
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let holds = [HoldSet::default(), {
            let mut holds = HoldSet::default();
            holds.hold(Hold {
                origin: HoldOrigin::Scheduled,
                scope: HoldScope::Everything,
                owner: HoldOwner::Class(crate::torrents::CLASS),
            });
            holds
        }];
        for _ in 0..500 {
            let torrents: Vec<Queued> = (0..next() % 40)
                .map(|id| {
                    let bits = next();
                    Queued {
                        job_id: JobId(id),
                        seeding: bits & 1 != 0,
                        forced: bits & 6 == 6,
                        paused: bits & 24 == 24,
                        runs_through_schedule: bits & 32 != 0,
                        slow: false,
                    }
                })
                .collect();
            let limit = next() % 12;
            for holds in &holds {
                for max_active in [
                    TorrentLimit::Unlimited,
                    TorrentLimit::Count(NonZeroU32::new(limit as u32 + 1).unwrap()),
                ] {
                    let (now, _) = turns(&torrents, Slots::new(max_active), holds);
                    let left = max_active.count().map(NonZeroU32::get);
                    assert_eq!(now, before(&torrents, left, holds));
                }
                let (none, _) = turns(&torrents, Slots::none(), holds);
                assert_eq!(none, before(&torrents, Some(0), holds));
            }
        }
    }

    // The schedule's torrent pause leaves a torrent that seeds through it;
    // the operator's pause, a speed test's and a pause of the downloads
    // reach it as they reach any other.
    #[test]
    fn a_torrent_that_seeds_through_the_schedule_runs_through_its_holds_alone() {
        use crate::jobs::{Hold, HoldScope};

        let held = |origin, scope, owner| {
            let mut holds = HoldSet::default();
            holds.hold(Hold {
                origin,
                scope,
                owner,
            });
            holds
        };
        let through = Queued {
            job_id: JobId(1),
            seeding: true,
            forced: false,
            paused: false,
            runs_through_schedule: true,
            slow: false,
        };
        let plain = Queued {
            job_id: JobId(2),
            runs_through_schedule: false,
            ..through
        };
        let window = held(
            HoldOrigin::Scheduled,
            HoldScope::Everything,
            HoldOwner::Class(crate::torrents::CLASS),
        );
        assert_eq!(
            active(&[through, plain], 3, &window),
            BTreeSet::from([JobId(1)])
        );
        assert!(window.spares(through.target()));
        assert!(!window.spares(plain.target()));
        assert_eq!(
            window.reason_for(plain.target()),
            Some(HoldOrigin::Scheduled)
        );
        let everything = held(HoldOrigin::Scheduled, HoldScope::Everything, HoldOwner::All);
        assert_eq!(everything.reason_for(through.target()), None);

        for holds in [
            held(
                HoldOrigin::Manual,
                HoldScope::Everything,
                HoldOwner::Class(crate::torrents::CLASS),
            ),
            held(HoldOrigin::SpeedTest, HoldScope::Everything, HoldOwner::All),
        ] {
            assert!(active(&[through], 3, &holds).is_empty());
            assert!(!holds.spares(through.target()));
        }
        // Nothing to spare when no hold reaches it.
        let downloads = held(HoldOrigin::Scheduled, HoldScope::Downloads, HoldOwner::All);
        assert!(!downloads.spares(through.target()));
        assert!(!HoldSet::default().spares(through.target()));
    }
}
