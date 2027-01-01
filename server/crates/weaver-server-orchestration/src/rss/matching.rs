// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An item a `Match` rule takes, or a source gives for a torrent held here,
// or another program announces: its .torrent is fetched once and handed to
// the torrents to be a cross-seed of one held here, or nothing. No text here
// carries the item's link or guid: either may hold a passkey.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use reqwest::{StatusCode, Url};
use tokio::sync::broadcast;
use tokio::time::Instant;

use super::holding::{decided, settled, tell};
use super::owned::owned;
use super::searching::{SEARCHED_FOR_SECS, SearchSourceFault, rung};
use super::service::{ItemFault, NotAdded, RequestFault, RssService};
use crate::ingest::{Kind, TorrentFetchError, classify};
use crate::jobs::JobId;
use crate::jobs::class::{
    AddRefusal, CrossSeedAsker, CrossSeedCame, CrossSeedWait, RefusalReason, Route,
};
use crate::jobs::model::Protocol;
use crate::proxies::{BodyError, FetchFailure, read_body};
use crate::rss::model::{FeedItem, MATCHED_METAINFO_RETENTION_SECS, RSS_SEEN_RETENTION_SECS};
use crate::rss::persistence::guid_hash;
use crate::settings::model::CrossSeedingRefusal;
use crate::torrents::cross_seed::Reached;
use crate::torrents::file_index::{SizeLeeway, TorrentFileIndexQueries};
use crate::torrents::model::CrossSeedOrigin;
use crate::torrents::snatches::{
    CrossSeedSnatches, Jitter, KeptMetainfo, MAX_TORRENT_FILE_BYTES, Skip, Snatch, SnatchDecision,
    SnatchKey, SnatchState, UndecidedFrom,
};
use crate::torrents::usenet_sources::UsenetSourceQueries;
use crate::{Database, RssFeedRow, StateError};

const HOUR_SECS: i64 = 60 * 60;
const DAY_SECS: i64 = 24 * HOUR_SECS;

// The rows of items not decided that one read takes.
const UNDECIDED_PAGE: usize = 100;

/// How long an item nothing came of yet waits to be looked at again, by how
/// often it was, but for its jitter; and each time after those.
pub(super) const WAITS_SECS: [i64; 3] = [15 * 60, HOUR_SECS, 6 * HOUR_SECS];
pub(super) const LAST_WAIT_SECS: i64 = DAY_SECS;

/// The items remembered one by one while they wait. Those past it are all
/// looked at again together.
pub(super) const MOST_HELD: usize = 4096;
const OVER_WAIT_SECS: i64 = 6 * HOUR_SECS;
// The least time between two looks at those, whatever comes.
const OVER_EVERY_SECS: i64 = 15 * 60;

/// The wait after `tries` that came to nothing.
pub(super) fn wait_after(tries: u32) -> i64 {
    let wait = usize::try_from(tries)
        .ok()
        .and_then(|tries| WAITS_SECS.get(tries));
    wait.copied().unwrap_or(LAST_WAIT_SECS)
}

// When an item first looked at at `first_at` is looked at again after `now`,
// each wait counted from the one before; None once it was long enough.
fn next_look(first_at: i64, now: i64, jitter: Jitter) -> Option<i64> {
    let mut at = first_at.min(now);
    let over = at.saturating_add(SEARCHED_FOR_SECS);
    let mut tries = 0;
    while at < over {
        let wait = wait_after(tries);
        if at.saturating_add(wait) > now {
            return Some(at.saturating_add(jitter.on(wait))).filter(|next| *next <= over);
        }
        at = at.saturating_add(wait);
        tries += 1;
    }
    None
}

// What the worker that makes cross-seeds of matched items goes by. The items
// themselves are rows; this only says that there are some, and from when, and
// what each of those looked at before waits for.
pub(super) struct Matched {
    undecided: std::sync::Mutex<Waiting>,
    rung: tokio::sync::Notify,
    // Held while the items are gone through.
    pass: tokio::sync::Mutex<()>,
}

// Waits are measured on the clock that only goes on: one set back or forward
// neither holds an item nor brings them all at once.
struct Waiting {
    // The time of the oldest row to go through.
    since: Option<i64>,
    held: HashMap<SnatchKey, Held>,
    // The time of the oldest row that is not held for want of room, and when
    // they are gone through again.
    over: Option<(i64, Instant)>,
    // When they last were.
    over_at: Option<Instant>,
    // How often something shared came: one looked at meanwhile may have
    // missed it.
    came: u64,
}

// An item looked at that nothing came of yet.
struct Held {
    at: i64,
    tries: u32,
    due: Instant,
    // The torrents that have to change before anything can.
    on: Vec<JobId>,
    on_shared: SharedOnes,
    reached: Reached,
}

// What every item that waits for it waits for together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shared {
    Route,
    // The files of the torrents stored before there was an index are in it.
    Index,
}

// Which of those an item waits for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct SharedOnes {
    route: bool,
    index: bool,
}

impl SharedOnes {
    const fn any(self) -> bool {
        self.route || self.index
    }

    const fn has(self, one: Shared) -> bool {
        match one {
            Shared::Route => self.route,
            Shared::Index => self.index,
        }
    }
}

impl Matched {
    // An earlier run may have left items of any age.
    pub(super) fn new() -> Self {
        Self {
            undecided: std::sync::Mutex::new(Waiting {
                since: Some(i64::MIN),
                held: HashMap::new(),
                over: None,
                over_at: None,
                came: 0,
            }),
            rung: tokio::sync::Notify::new(),
            pass: tokio::sync::Mutex::new(()),
        }
    }

    fn undecided(&self) -> std::sync::MutexGuard<'_, Waiting> {
        self.undecided
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Waiting {
    fn add(&mut self, at: i64) {
        self.since = Some(self.since.map_or(at, |since| since.min(at)));
    }

    // When the next of those that wait is to be looked at again.
    fn due(&self) -> Option<Instant> {
        let held = self.held.values().map(|held| held.due);
        held.chain(self.over.map(|(_, due)| due)).min()
    }

    // Those to look at again at `now`, the oldest first.
    fn take_due(&mut self, now: Instant) -> Vec<(i64, SnatchKey)> {
        if let Some((since, _)) = self.over.take_if(|(_, due)| *due <= now) {
            self.over_at = Some(now);
            self.add(since);
        }
        let mut due: Vec<_> = self
            .held
            .iter()
            .filter(|(_, held)| held.due <= now)
            .map(|(key, held)| (held.at, *key))
            .collect();
        due.sort_unstable_by_key(|(at, _)| *at);
        due
    }

    // Nothing came of `key` yet, which waits for `on`.
    fn put_off(&mut self, key: SnatchKey, at: i64, now: Instant, why: Later, jitter: Jitter) {
        let missed = why.seen != self.came;
        let was = self.held.get(&key).map(|held| held.tries);
        if was.is_none() && self.held.len() >= MOST_HELD {
            let (since, due) = self.over.unwrap_or((at, now + secs(OVER_WAIT_SECS)));
            self.over = Some((since.min(at), due));
            if missed {
                self.over_due(now);
            }
            return;
        }
        let tries = was.unwrap_or(0);
        let missed = missed && why.on_shared.any();
        let held = Held {
            at,
            tries: tries.saturating_add(1),
            due: if missed {
                now
            } else {
                now + secs(jitter.on(wait_after(tries)))
            },
            on: why.on,
            on_shared: why.on_shared,
            reached: why.reached,
        };
        self.held.insert(key, held);
    }

    // What those not held wait for is not known: anything that comes may be
    // it. They may be any number, so whatever comes has them gone through
    // only so often.
    fn over_due(&mut self, now: Instant) {
        let next = self.over_at.map(|at| at + secs(OVER_EVERY_SECS));
        if let Some((_, due)) = &mut self.over {
            *due = (*due).min(next.map_or(now, |next| next.max(now)));
        }
    }

    // What `shared` is came: whoever waits for it is looked at now.
    fn shared_came(&mut self, shared: Shared, now: Instant) {
        self.came = self.came.wrapping_add(1);
        self.over_due(now);
        let held = self.held.values_mut();
        for held in held.filter(|held| held.on_shared.has(shared)) {
            held.due = now;
        }
    }

    // `sources` changed: whoever waits for one, or was refused of one, is
    // looked at now. None when which did is not known: all are looked at, and
    // nothing any was refused of stands, as each may be of one that changed.
    fn changed(&mut self, sources: Option<&HashSet<JobId>>, now: Instant) {
        self.over_due(now);
        for held in self.held.values_mut() {
            let Some(sources) = sources else {
                held.due = now;
                held.reached = Reached::default();
                continue;
            };
            let refused: Vec<_> = held
                .reached
                .sources()
                .filter(|source| sources.contains(source))
                .collect();
            if !refused.is_empty() || held.on.iter().any(|source| sources.contains(source)) {
                held.due = now;
            }
            for source in refused {
                held.reached.forget(source);
            }
        }
    }
}

// What an item nothing came of yet waits for, but the time.
#[derive(Default)]
struct Later {
    on: Vec<JobId>,
    on_shared: SharedOnes,
    // How often something shared had come when it was looked at.
    seen: u64,
    reached: Reached,
}

// Whether `cause` is a route that is down.
const fn waits_for_route(cause: CrossSeedWait) -> bool {
    match cause {
        CrossSeedWait::NoNetwork => true,
        CrossSeedWait::Indexing
        | CrossSeedWait::Removing
        | CrossSeedWait::SourceNotRestored
        | CrossSeedWait::SourceHeld
        | CrossSeedWait::SourceIncomplete
        | CrossSeedWait::SourceUnchecked
        | CrossSeedWait::SourceUnread
        | CrossSeedWait::NotPlaced
        | CrossSeedWait::Store
        | CrossSeedWait::Stopped => false,
    }
}

fn secs(wait: i64) -> Duration {
    Duration::from_secs(wait.unsigned_abs())
}

// Why nothing came of an item yet.
enum Undecided {
    // Torrents take no new ones now.
    Off,
    // The torrents that may have its files, or what it needs, are not ready.
    NotYet(CrossSeedWait, Later),
    // The class refused to look at it.
    Refused(AddRefusal),
    Store(StateError),
}

impl std::fmt::Display for Undecided {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Off => f.write_str("torrents take no new torrents now"),
            Self::NotYet(cause, _) => cause.fmt(f),
            Self::Refused(refusal) => f.write_str(&refusal.text),
            Self::Store(error) => error.fmt(f),
        }
    }
}

impl From<AddRefusal> for Undecided {
    fn from(refusal: AddRefusal) -> Self {
        match refusal.reason {
            RefusalReason::Off | RefusalReason::Unavailable | RefusalReason::NotRunning => {
                Self::Off
            }
            RefusalReason::Duplicate(_)
            | RefusalReason::Removing
            | RefusalReason::FilesLeaving
            | RefusalReason::NoIntake
            | RefusalReason::Invalid
            | RefusalReason::Refused
            | RefusalReason::NoNetwork
            | RefusalReason::State => Self::Refused(refusal),
        }
    }
}

/// Why a request got no .torrent. No text of it names more of a link than
/// its scheme, host and port.
#[derive(Debug)]
pub enum FetchFault {
    /// The feed's URL, or the item's, is none.
    Url,
    /// There is nothing to route it with.
    NoRoute,
    /// Torrents fetch none now.
    Refused(AddRefusal),
    /// Cross-seeding was turned off since it was announced.
    NoCrossSeeding(CrossSeedingRefusal),
    Transport(FetchFailure),
    Status(StatusCode),
    Broken(BodyError),
    Torrent(TorrentFetchError),
    Search(SearchSourceFault),
    /// It was fetched, and could not be stored.
    Unkept(StateError),
}

impl FetchFault {
    // Whether nothing was sent, for want of a route or of what it is sent
    // with: it may be sent once there is one.
    fn never_left(&self) -> bool {
        match self {
            Self::NoRoute | Self::Refused(_) | Self::NoCrossSeeding(_) => true,
            Self::Transport(failure) => failure.never_left(),
            Self::Torrent(error) => error.never_left(),
            // A source's says so itself: see `Unanswered`.
            Self::Url | Self::Status(_) | Self::Broken(_) | Self::Search(_) | Self::Unkept(_) => {
                false
            }
        }
    }
}

impl From<RequestFault> for FetchFault {
    fn from(fault: RequestFault) -> Self {
        match fault {
            RequestFault::Url(_) => Self::Url,
            RequestFault::NoRoute => Self::NoRoute,
            RequestFault::Transport(failure) => Self::Transport(failure),
        }
    }
}

impl std::fmt::Display for FetchFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Url => f.write_str("its link is not a URL"),
            Self::NoRoute => f.write_str("it has no route"),
            Self::Refused(refusal) => f.write_str(&refusal.text),
            Self::NoCrossSeeding(refused) => refused.fmt(f),
            Self::Transport(failure) => failure.fmt(f),
            Self::Status(status) => write!(f, "HTTP {status}"),
            Self::Broken(error) => error.fmt(f),
            Self::Torrent(error) => error.fmt(f),
            Self::Search(fault) => fault.fmt(f),
            Self::Unkept(error) => write!(f, "it could not be stored: {error}"),
        }
    }
}

/// What came of a link instead of its bytes.
#[derive(Debug)]
pub(super) enum BodyFailure {
    /// Nothing was sent, or the source asked to be left alone: it counts as
    /// no request.
    Unsent(FetchFault),
    /// The request got no .torrent, and another may.
    Failed(FetchFault),
    TooLarge(BodyError),
    /// It leads to what no request can fetch, a magnet link or the like.
    NotATorrent,
}

impl From<FetchFault> for BodyFailure {
    fn from(fault: FetchFault) -> Self {
        if fault.never_left() {
            Self::Unsent(fault)
        } else {
            Self::Failed(fault)
        }
    }
}

/// Why nothing came of an item to match, now or for good.
#[derive(Debug)]
pub enum Unmatched {
    /// Cross-seeding is off, or not in this build: nothing was asked for.
    NoCrossSeeding(CrossSeedingRefusal),
    Cancelled,
    /// Its class takes no new ones now, or is not running.
    Refused(AddRefusal),
    /// It links to no .torrent.
    NoTorrent,
    NoSize,
    /// What its link gives is none.
    NotATorrent,
    TooLarge(BodyError),
    NoSizeAlike,
    AskedBefore,
    /// It waits to be asked for again, or to be looked at again, or is being
    /// fetched.
    NotYet,
    /// The fetch never left: it is made again, and was not counted.
    Unsent(FetchFault),
    /// The fetch failed, and is made again from this time on.
    Unfetched {
        fault: FetchFault,
        next_at: i64,
    },
    /// The fetch failed, and was the last.
    GaveUp(FetchFault),
    Store(StateError),
}

impl std::fmt::Display for Unmatched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NoCrossSeeding(refused) => return refused.fmt(f),
            Self::Cancelled => "scheduled RSS sync cancelled",
            Self::Refused(refusal) => &refusal.text,
            Self::NoTorrent => "the item links to no .torrent to match",
            Self::NoSize => "the item says no size to match by",
            Self::NotATorrent => "the item's link gives no .torrent",
            Self::TooLarge(error) => return error.fmt(f),
            Self::NoSizeAlike => "no complete torrent here is of about the item's size",
            Self::AskedBefore => "the item's .torrent was asked for before",
            Self::NotYet => "the item's .torrent is not to be asked for again yet",
            Self::Unsent(fault) | Self::Unfetched { fault, .. } => {
                return write!(f, "failed to fetch an item to match: {fault}");
            }
            Self::GaveUp(fault) => {
                return write!(
                    f,
                    "failed to fetch an item to match: {fault}; it is not asked for again"
                );
            }
            Self::Store(error) => return error.fmt(f),
        })
    }
}

impl From<CrossSeedingRefusal> for Unmatched {
    fn from(refused: CrossSeedingRefusal) -> Self {
        Self::NoCrossSeeding(refused)
    }
}

impl From<StateError> for Unmatched {
    fn from(error: StateError) -> Self {
        Self::Store(error)
    }
}

impl From<AddRefusal> for Unmatched {
    fn from(refusal: AddRefusal) -> Self {
        Self::Refused(refusal)
    }
}

// What a sync says of an item of its feed.
impl From<Unmatched> for NotAdded {
    fn from(why: Unmatched) -> Self {
        match why {
            Unmatched::Refused(refusal) => refusal.into(),
            Unmatched::NoCrossSeeding(_)
            | Unmatched::NoTorrent
            | Unmatched::NoSize
            | Unmatched::NotATorrent
            | Unmatched::TooLarge(_)
            | Unmatched::NoSizeAlike
            | Unmatched::AskedBefore => Self::Ignored(Box::new(ItemFault::Unmatched(why))),
            Unmatched::NotYet => Self::NotYet,
            Unmatched::Unsent(_) | Unmatched::Unfetched { .. } => {
                Self::Unfetched(Box::new(ItemFault::Unmatched(why)))
            }
            Unmatched::Cancelled | Unmatched::GaveUp(_) | Unmatched::Store(_) => {
                Self::Failed(Box::new(ItemFault::Unmatched(why)))
            }
        }
    }
}

impl RssService {
    // An item's .torrent is fetched and kept, and handed to the worker that
    // makes a cross-seed of it: a proof may read whole files, and the feeds
    // do not wait for that.
    pub(super) async fn match_item_cancellable(
        &self,
        feed: &RssFeedRow,
        item: &FeedItem,
        cancellation: &crate::bandwidth::schedule::ScheduleCancellation,
    ) -> Result<(), Unmatched> {
        self.may_cross_seed().await?;
        let classes = self.inner.handle.state().classes();
        match classes.route_to(Some(Protocol::Torrent))? {
            Route::Class(intake) => intake.takes_new()?,
            Route::Pipeline => return Err(AddRefusal::no_intake(Protocol::Torrent).into()),
        }
        let key = SnatchKey {
            origin: CrossSeedOrigin::Feed,
            origin_id: feed.id,
            guid_hash: guid_hash(&item.item_id),
        };
        // Held until what came of it is written.
        let Some(_held) = self.inner.held.take(key) else {
            return Err(Unmatched::NotYet);
        };
        let now = self.now();
        let (url, size) = match fetchable(item) {
            Ok((url, size)) => (url.to_owned(), size),
            Err(no) => {
                let skip = Skip {
                    decision: no.decision(),
                    at: now,
                    next: None,
                };
                self.ask(move |db| db.skip_snatch(key, skip, now)).await?;
                return Err(no.into());
            }
        };
        let jitter = self.jitter();
        let sources = self.cross_seed_sources().await;
        match self
            .ask(move |db| turn_of(db, key, (size, sources), now, jitter))
            .await?
        {
            Turn::Fetch => {
                // Cut short, the row stays as being fetched, and is one of a
                // fetch that failed once it is looked at again: the tracker
                // may have served it.
                let fetched = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(Unmatched::Cancelled),
                    fetched = self.torrent_body(feed, &url) => fetched,
                };
                self.keep_fetched(key, fetched).await?;
                self.hand_over(now);
                Ok(())
            }
            // The worker has it: from this run, or from its start.
            Turn::Kept => Ok(()),
            Turn::NotYet => Err(Unmatched::NotYet),
            Turn::Asked => Err(Unmatched::AskedBefore),
            Turn::NoSizeAlike => Err(Unmatched::NoSizeAlike),
        }
    }

    // Keeps what came of an item's link, whoever gave the item: its .torrent
    // for the worker, or that there is none.
    pub(super) async fn keep_fetched(
        &self,
        key: SnatchKey,
        fetched: Result<Vec<u8>, BodyFailure>,
    ) -> Result<(), Unmatched> {
        let (now, jitter) = (self.now(), self.jitter());
        // One that may be fetched again.
        let failed = async |fault| match self
            .ask(move |db| {
                let next = db.fail_snatch(key, now, jitter)?;
                if next.is_none() {
                    tell(db, key, SnatchDecision::FetchFailed, None, None);
                }
                Ok(next)
            })
            .await
        {
            Ok(Some(next_at)) => Unmatched::Unfetched { fault, next_at },
            Ok(None) => Unmatched::GaveUp(fault),
            Err(error) => Unmatched::Store(error),
        };
        let (decision, why) = match fetched {
            Ok(body) if classify(&body) == Kind::Metainfo => {
                return match self.ask(move |db| db.keep_snatch(key, &body, now)).await {
                    Ok(()) => Ok(()),
                    Err(error) => Err(failed(FetchFault::Unkept(error)).await),
                };
            }
            Ok(_) | Err(BodyFailure::NotATorrent) => {
                (SnatchDecision::NotATorrent, Unmatched::NotATorrent)
            }
            Err(BodyFailure::TooLarge(error)) => {
                (SnatchDecision::TooLarge, Unmatched::TooLarge(error))
            }
            Err(BodyFailure::Unsent(fault)) => {
                self.ask(move |db| db.unsent_snatch(key, now)).await?;
                return Err(Unmatched::Unsent(fault));
            }
            Err(BodyFailure::Failed(fault)) => return Err(failed(fault).await),
        };
        self.ask(move |db| decided(db, key, decision, None, None))
            .await?;
        Err(why)
    }

    // Fetched on the feed's route, as any item of it is.
    async fn torrent_body(&self, feed: &RssFeedRow, url: &str) -> Result<Vec<u8>, BodyFailure> {
        let response = self
            .request_on_feed_route(feed, url, false)
            .await
            .map_err(FetchFault::from)?;
        if !response.status().is_success() {
            return Err(FetchFault::Status(response.status()).into());
        }
        read_body(response, MAX_TORRENT_FILE_BYTES as u64)
            .await
            .map_err(|error| match error {
                BodyError::TooLarge { .. } => BodyFailure::TooLarge(error),
                BodyError::Broken => FetchFault::Broken(error).into(),
            })
    }

    // Notes that an item fetched at `at` waits to be made a cross-seed.
    pub(super) fn hand_over(&self, at: i64) {
        self.inner.matched.undecided().add(at);
        self.inner.matched.rung.notify_one();
    }

    // Whoever waits for `sources`, or for any with None, is looked at again.
    pub(super) fn sources_changed(&self, sources: Option<&HashSet<JobId>>) {
        let now = Instant::now();
        self.inner.matched.undecided().changed(sources, now);
    }

    fn shared_came(&self, shared: Shared) {
        let now = Instant::now();
        self.inner.matched.undecided().shared_came(shared, now);
        self.inner.matched.rung.notify_one();
    }

    /// A route was saved: what waits for one is gone on with.
    pub fn routes_changed(&self) {
        self.shared_came(Shared::Route);
        self.announced_routes_changed();
    }

    /// The files of the torrents stored before there was an index are in it:
    /// what waits for that is gone on with.
    pub fn files_indexed(&self) {
        self.shared_came(Shared::Index);
    }

    /// Cross-seeding was turned on or off: what waited while it was off is
    /// gone on with, and the searches go by it.
    pub fn cross_seeding_changed(&self) {
        self.inner.matched.rung.notify_one();
        self.announced_routes_changed();
        self.search_changed();
    }

    // Refuses unless cross-seeding is on.
    pub(super) async fn may_cross_seed(&self) -> Result<(), CrossSeedingRefusal> {
        let config = self.inner.config.read().await;
        config.torrent.cross_seeding.required()
    }

    // Whether a cross-seed may be made now: torrents take new ones too.
    pub(super) async fn makes_cross_seeds(&self) -> bool {
        self.may_cross_seed().await.is_ok() && self.torrents_take_new()
    }

    pub(super) async fn cross_seed_sources(&self) -> Sources {
        let config = self.inner.config.read().await;
        Sources {
            usenet: config.torrent.cross_seeds_usenet_jobs(),
            leeway: SizeLeeway::of(&config.torrent),
        }
    }

    pub(super) fn torrents_take_new(&self) -> bool {
        let classes = self.inner.handle.state().classes();
        match classes.route_to(Some(Protocol::Torrent)) {
            Ok(Route::Class(intake)) => intake.takes_new().is_ok(),
            Ok(Route::Pipeline) | Err(_) => false,
        }
    }

    // The one worker that makes cross-seeds of the items fetched to be
    // matched: those an earlier run left, then those it is rung for, and
    // those that wait once what they wait for is there or their time is.
    pub(super) async fn run_matched_worker(&self) {
        // Heard from before the first look, so that nothing one waits for is
        // missed. One begun again goes through all there are.
        self.inner.matched.undecided().add(i64::MIN);
        let (mut ready, mut taking) = (None, None);
        let mut pruned_at = None;
        loop {
            if ready.is_none() {
                ready = self.torrent_intake(|intake| intake.ready());
            }
            if taking.is_none() {
                taking = self.torrent_intake(|intake| intake.taking());
            }
            if let Some(taking) = &mut taking {
                taking.borrow_and_update();
            }
            // What waited too long is ended, whoever else is there to do it.
            let now = self.now();
            if pruned_at.is_none_or(|at| !(at..at + DAY_SECS).contains(&now)) {
                self.prune_matched().await;
                pruned_at = Some(now);
            }
            self.decide_matched().await;
            // Off, they are looked at once torrents and cross-seeding are on.
            let due = self
                .makes_cross_seeds()
                .await
                .then(|| self.inner.matched.undecided().due())
                .flatten();
            tokio::select! {
                () = self.inner.matched.rung.notified() => {}
                () = rung(&mut taking) => {}
                sources = made_ready(&mut ready) => self.sources_changed(sources.as_ref()),
                () = async {
                    match due {
                        Some(due) => tokio::time::sleep_until(due).await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
        }
    }

    /// Hands each item fetched and not decided to the torrents, one after
    /// another, the oldest first: those that waited and are due, then those
    /// not looked at yet. With none it reads nothing.
    pub async fn decide_matched(&self) {
        let _pass = self.inner.matched.pass.lock().await;
        // What was fetched before is left as it is, until it is pruned.
        if !self.makes_cross_seeds().await {
            return;
        }
        let (due, since) = {
            let mut undecided = self.inner.matched.undecided();
            (undecided.take_due(Instant::now()), undecided.since.take())
        };
        for (at, key) in due {
            if !self.look_at(key, at).await {
                if let Some(since) = since {
                    self.inner.matched.undecided().add(since);
                }
                return;
            }
        }
        let Some(since) = since else {
            return;
        };
        // One older has no .torrent kept.
        let kept_since = self.now() - MATCHED_METAINFO_RETENTION_SECS;
        let mut from = UndecidedFrom::At(since.max(kept_since));
        loop {
            let at = from.at();
            let read = self
                .ask(move |db| db.undecided_snatches(from, UNDECIDED_PAGE))
                .await;
            let page = match read {
                Ok(page) => page,
                Err(error) => {
                    tracing::warn!(%error, "the items fetched to be matched could not be read");
                    let due = Instant::now() + secs(self.jitter().on(wait_after(0)));
                    let mut undecided = self.inner.matched.undecided();
                    undecided.over = Some(
                        undecided
                            .over
                            .map_or((at, due), |(since, was)| (since.min(at), was.min(due))),
                    );
                    return;
                }
            };
            for row in &page.rows {
                // Looked at before, and not to be yet.
                if self.inner.matched.undecided().held.contains_key(&row.key) {
                    continue;
                }
                if !self.look_at(row.key, row.at).await {
                    self.inner.matched.undecided().add(row.at);
                    return;
                }
            }
            match page.next {
                Some(next) => from = next,
                None => return,
            }
        }
    }

    // Hands an item to the torrents, and remembers what it waits for when
    // nothing came of it; false when they take none now.
    async fn look_at(&self, key: SnatchKey, at: i64) -> bool {
        let (reached, seen) = {
            let undecided = self.inner.matched.undecided();
            let held = undecided.held.get(&key);
            (held.map(|held| held.reached.clone()), undecided.came)
        };
        let first = reached.is_none();
        let service = self.clone();
        // A task of its own: one that panics costs its item alone.
        let decided =
            owned(async move { service.decide(key, reached.unwrap_or_default()).await }).await;
        let (origin, origin_id) = (key.origin.code(), key.origin_id);
        let later = match decided {
            Ok(Ok(())) => {
                self.inner.matched.undecided().held.remove(&key);
                return true;
            }
            Ok(Err(Undecided::Off)) => return false,
            Ok(Err(why)) => {
                // What it waits for is told of once.
                if first {
                    tracing::warn!(origin, origin_id, %why, "an item could not be matched yet");
                }
                match why {
                    Undecided::NotYet(_, later) => later,
                    Undecided::Refused(refusal) => Later {
                        on_shared: SharedOnes {
                            route: refusal.reason == RefusalReason::NoNetwork,
                            index: false,
                        },
                        ..Later::default()
                    },
                    Undecided::Off | Undecided::Store(_) => Later::default(),
                }
            }
            Err(error) => {
                tracing::error!(origin, origin_id, %error, "the match of an item did not finish");
                Later::default()
            }
        };
        let (now, later) = (Instant::now(), Later { seen, ..later });
        let jitter = self.jitter();
        self.inner
            .matched
            .undecided()
            .put_off(key, at, now, later, jitter);
        true
    }

    async fn decide(&self, key: SnatchKey, reached: Reached) -> Result<(), Undecided> {
        let kept = self
            .ask(move |db| db.snatch_metainfo(key))
            .await
            .map_err(Undecided::Store)?;
        let metainfo = match kept {
            KeptMetainfo::Open(metainfo) => metainfo,
            // Pruned, or gone with what gave it.
            KeptMetainfo::Gone => return Ok(()),
            // No other key comes: it is over.
            KeptMetainfo::Sealed => {
                return self
                    .ask(move |db| decided(db, key, SnatchDecision::Unreadable, None, None))
                    .await
                    .map_err(Undecided::Store);
            }
        };
        let classes = self.inner.handle.state().classes();
        let intake = match classes.route_to(Some(Protocol::Torrent))? {
            Route::Class(intake) => intake,
            Route::Pipeline => return Err(AddRefusal::no_intake(Protocol::Torrent).into()),
        };
        let asker = match key.origin {
            CrossSeedOrigin::Feed => CrossSeedAsker::feed(key.origin_id),
            CrossSeedOrigin::Search => CrossSeedAsker::search(key.origin_id),
            CrossSeedOrigin::Announce => CrossSeedAsker::ANNOUNCE,
            // What the operator hands over is not fetched, and has no row.
            CrossSeedOrigin::Operator => CrossSeedAsker::OPERATOR,
        }
        .for_item(key);
        let answer = intake.cross_seed(metainfo, asker, reached).await?;
        let decision = match answer.came {
            // Written with the torrent.
            CrossSeedCame::Made(_) => return Ok(()),
            CrossSeedCame::Refused(decision) | CrossSeedCame::Would(decision) => decision,
            CrossSeedCame::Waits {
                cause,
                on,
                on_index,
            } => {
                let later = Later {
                    on,
                    on_shared: SharedOnes {
                        route: waits_for_route(cause),
                        index: on_index,
                    },
                    reached: answer.reached,
                    ..Later::default()
                };
                return Err(Undecided::NotYet(cause, later));
            }
        };
        let (hashes, source) = (answer.hashes, answer.source);
        self.ask(move |db| decided(db, key, decision, hashes, source))
            .await
            .map_err(Undecided::Store)
    }

    // What items were matched is kept only so long. With none past
    // it this is three indexed reads, no write.
    pub(super) async fn prune_matched(&self) {
        let now = self.now();
        let pruned = self
            .ask(move |db| {
                db.prune_snatches(
                    now - MATCHED_METAINFO_RETENTION_SECS,
                    now - RSS_SEEN_RETENTION_SECS,
                )
            })
            .await;
        if let Err(error) = pruned {
            tracing::warn!(%error, "old records of matched items were not removed");
        }
    }

    pub(super) async fn ask<R: Send + 'static>(
        &self,
        ask: impl FnOnce(&Database) -> Result<R, StateError> + Send + 'static,
    ) -> Result<R, StateError> {
        let db = self.inner.db.clone();
        tokio::task::spawn_blocking(move || ask(&db))
            .await
            .map_err(StateError::TaskEnded)?
    }
}

// The torrents that became ready since the last look, all those there are
// now; None when some were missed, and it may be any.
async fn made_ready(ready: &mut Option<broadcast::Receiver<JobId>>) -> Option<HashSet<JobId>> {
    use broadcast::error::{RecvError, TryRecvError};
    let Some(receiver) = ready else {
        return std::future::pending().await;
    };
    let mut sources = match receiver.recv().await {
        Ok(source) => HashSet::from([source]),
        Err(RecvError::Lagged(_)) => return None,
        Err(RecvError::Closed) => {
            *ready = None;
            return std::future::pending().await;
        }
    };
    loop {
        match receiver.try_recv() {
            Ok(source) => {
                sources.insert(source);
            }
            Err(TryRecvError::Lagged(_)) => return None,
            Err(TryRecvError::Empty | TryRecvError::Closed) => return Some(sources),
        }
    }
}

// What a cross-seed may be made of, as the settings say.
#[derive(Clone, Copy)]
pub(super) struct Sources {
    // Whether a finished Usenet job may be, as a torrent may.
    pub(super) usenet: bool,
    pub(super) leeway: SizeLeeway,
}

// What is to be done of an item now.
pub(super) enum Turn {
    // Its row says it is being fetched: it is this caller's to fetch.
    Fetch,
    // Fetched, and nothing came of it yet.
    Kept,
    // The wait for its next fetch, or for the next look at it, is not over.
    NotYet,
    Asked,
    NoSizeAlike,
}

// What is to be done of an item the caller holds. Nothing is written of one
// that is not to be fetched now, but when a fetch of it was cut short, and
// each time none here is of its size: it is looked at again, as one may be
// once it is whole. Of a size here is a torrent, and with `Sources::usenet` a
// finished Usenet job.
fn turn_of(
    db: &Database,
    key: SnatchKey,
    (size, sources): (u64, Sources),
    now: i64,
    jitter: Jitter,
) -> Result<Turn, StateError> {
    let was = settled(db, key, jitter)?;
    if let Some(turn) = was.as_ref().and_then(|was| turn_of_seen(was, now)) {
        return Ok(turn);
    }
    let size = sources.leeway.about(size);
    if !db.holds_torrent_of_about(size)?
        && !(sources.usenet && db.holds_usenet_job_of_about(size)?)
    {
        let first_at = was
            .filter(|was| was.state == SnatchState::Skipped)
            .map_or(now, |was| was.at);
        let skip = Skip {
            decision: SnatchDecision::NoSizeAlike,
            at: first_at,
            next: next_look(first_at, now, jitter),
        };
        db.skip_snatch(key, skip, now)?;
        return Ok(match skip.next {
            Some(_) => Turn::NotYet,
            None => Turn::NoSizeAlike,
        });
    }
    Ok(match db.begin_snatch(key, now)? {
        None => Turn::Fetch,
        Some(_) => Turn::Asked,
    })
}

// What is to be done of an item with a row; None for one to be fetched again.
pub(super) fn turn_of_seen(was: &Snatch, now: i64) -> Option<Turn> {
    if was.due(now) {
        return None;
    }
    Some(match (was.state, was.decision) {
        (SnatchState::Failed, _) => Turn::NotYet,
        (SnatchState::Skipped, _) if was.next_attempt_at.is_some() => Turn::NotYet,
        (SnatchState::Fetched, None) => Turn::Kept,
        (SnatchState::Fetched, Some(_))
        | (
            SnatchState::Fetching
            | SnatchState::GaveUp
            | SnatchState::Skipped
            | SnatchState::Unknown,
            _,
        ) => Turn::Asked,
    })
}

/// Why an item's .torrent is not worth asking for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NotFetchable {
    NoTorrent,
    NoSize,
}

impl NotFetchable {
    const fn decision(self) -> SnatchDecision {
        match self {
            Self::NoTorrent => SnatchDecision::NotATorrent,
            Self::NoSize => SnatchDecision::NoSize,
        }
    }
}

impl From<NotFetchable> for Unmatched {
    fn from(no: NotFetchable) -> Self {
        match no {
            NotFetchable::NoTorrent => Self::NoTorrent,
            NotFetchable::NoSize => Self::NoSize,
        }
    }
}

// The link of an item whose .torrent is worth asking for, and the size the
// item says.
pub(super) fn fetchable(item: &FeedItem) -> Result<(&str, u64), NotFetchable> {
    let url = item
        .download_url
        .as_deref()
        .ok_or(NotFetchable::NoTorrent)?;
    if matches!(classify(url.as_bytes()), Kind::Magnet(_)) || item.declared == Some(Protocol::Nzb) {
        return Err(NotFetchable::NoTorrent);
    }
    match item.size_bytes {
        Some(size) if size > 0 => Ok((url, size)),
        _ => Err(NotFetchable::NoSize),
    }
}

// The same of a search's result, whose link is one a request can be made of:
// one that is not http or https is no .torrent's.
pub(super) fn requestable(item: &FeedItem) -> Result<(Url, u64), NotFetchable> {
    let (url, size) = fetchable(item)?;
    match Url::parse(url) {
        Ok(url) if weaver_server_base::UrlScheme::of(url.scheme()).is_http() => Ok((url, size)),
        Ok(_) | Err(_) => Err(NotFetchable::NoTorrent),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(at: usize) -> SnatchKey {
        let mut guid_hash = [0; 32];
        guid_hash[..8].copy_from_slice(&at.to_be_bytes());
        SnatchKey {
            origin: CrossSeedOrigin::Feed,
            origin_id: 1,
            guid_hash,
        }
    }

    // Looked at again after each wait, a day apart in the end, until two
    // weeks after the first look; a look made late does not put off the next.
    #[test]
    fn a_look_comes_after_each_wait_for_two_weeks() {
        let first = 1_000;
        let mut now = first;
        for wait in WAITS_SECS.into_iter().chain([LAST_WAIT_SECS; 13]) {
            let next = next_look(first, now, Jitter::NONE).unwrap();
            assert_eq!(next, now + wait);
            assert_eq!(next_look(first, next - 1, Jitter::NONE), Some(next));
            assert_eq!(
                next_look(first, now, Jitter::MOST),
                Some(now + wait + wait / 10).filter(|at| *at <= first + SEARCHED_FOR_SECS)
            );
            now = next;
        }
        assert_eq!(next_look(first, now, Jitter::NONE), None);
        assert_eq!(next_look(first, i64::MAX, Jitter::NONE), None);
    }

    // What nothing came of waits as long as its jitter says.
    #[tokio::test]
    async fn an_item_put_off_waits_with_its_jitter() {
        let matched = Matched::new();
        let mut waiting = matched.undecided();
        let now = Instant::now();
        for (at, jitter) in [(0, Jitter::NONE), (1, Jitter::MOST)] {
            waiting.put_off(key(at), 5, now, Later::default(), jitter);
            let due = waiting.held[&key(at)].due;
            assert_eq!(due, now + secs(jitter.on(WAITS_SECS[0])));
        }
    }

    // What those past the most held wait for is not known, so whatever comes
    // has them looked at, but only so often.
    #[tokio::test]
    async fn those_not_held_are_looked_at_with_whatever_comes() {
        let other = HashSet::from([JobId(1)]);
        type Comes<'a> = &'a dyn Fn(&mut Waiting, Instant);
        let comes: [Comes<'_>; 4] = [
            &|waiting, now| waiting.shared_came(Shared::Route, now),
            &|waiting, now| waiting.shared_came(Shared::Index, now),
            &|waiting, now| waiting.changed(Some(&other), now),
            &|waiting, now| waiting.changed(None, now),
        ];
        for comes in comes {
            let matched = Matched::new();
            let mut waiting = matched.undecided();
            waiting.since = None;
            let now = Instant::now();
            for at in 0..=MOST_HELD {
                waiting.put_off(key(at), 5, now, Later::default(), Jitter::NONE);
            }
            assert_eq!(waiting.held.len(), MOST_HELD);
            waiting.take_due(now);
            assert_eq!(waiting.since, None);
            comes(&mut waiting, now);
            waiting.take_due(now);
            assert_eq!(waiting.since.take(), Some(5));
            // Looked at, and put off once more.
            let again = now + secs(60);
            waiting.put_off(key(MOST_HELD), 5, again, Later::default(), Jitter::NONE);
            comes(&mut waiting, again);
            waiting.take_due(again);
            assert_eq!(waiting.since, None);
            comes(&mut waiting, again);
            waiting.take_due(now + secs(OVER_EVERY_SECS - 1));
            assert_eq!(waiting.since, None);
            waiting.take_due(now + secs(OVER_EVERY_SECS));
            assert_eq!(waiting.since, Some(5));
        }
    }
}
