// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An item a `Match` rule takes, or an indexer gives for a torrent held here,
// or another program announces: its .torrent is fetched once and handed to
// the torrents to be a cross-seed of one held here, or nothing. No text here carries the item's link or guid:
// either may hold a passkey.

use super::service::{NotAdded, RssService};
use crate::ingest::{Kind, classify};
use crate::jobs::class::{AddRefusal, CrossSeedAsker, RefusalReason, Route};
use crate::jobs::model::Protocol;
use crate::proxies::{BodyError, read_bounded_body};
use crate::rss::model::{FeedItem, MATCHED_METAINFO_RETENTION_SECS, RSS_SEEN_RETENTION_SECS};
use crate::rss::persistence::guid_hash;
use crate::torrents::file_index::TorrentFileIndexQueries;
use crate::torrents::model::CrossSeedOrigin;
use crate::torrents::snatches::{
    CrossSeedSnatches, MAX_TORRENT_FILE_BYTES, Snatch, SnatchDecision, SnatchKey, SnatchState,
    UndecidedFrom,
};
use crate::{Database, RssFeedRow, StateError};

const CANCELLED: &str = "scheduled RSS sync cancelled";

// The rows of items not decided that one read takes.
const UNDECIDED_PAGE: usize = 100;

// How long an item that could not be decided waits to be handed over again:
// each time may read all of its files.
pub(super) const UNDECIDED_WAIT_SECS: i64 = 15 * 60;

// What the worker that makes cross-seeds of matched items goes by. The items
// themselves are rows; this only says that there are some, and from when.
pub(super) struct Matched {
    undecided: std::sync::Mutex<Waiting>,
    rung: tokio::sync::Notify,
    // Held while the items are gone through.
    pass: tokio::sync::Mutex<()>,
}

struct Waiting {
    // The time of the oldest row to go through.
    since: Option<i64>,
    // The same of those that could not be decided, and when they are to be
    // gone through again.
    later: Option<(i64, i64)>,
}

impl Matched {
    // An earlier run may have left items of any age.
    pub(super) fn new() -> Self {
        Self {
            undecided: std::sync::Mutex::new(Waiting {
                since: Some(i64::MIN),
                later: None,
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

    fn put_off(&mut self, at: i64, due: i64) {
        self.later = Some(match self.later {
            Some((since, due)) => (since.min(at), due),
            None => (at, due),
        });
    }

    // When those that could not be decided are to be gone through again.
    fn due(&self) -> Option<i64> {
        self.later.map(|(_, due)| due)
    }

    // Whether there is any to go through at `now`.
    fn take_up(&mut self, now: i64) -> bool {
        if let Some((since, _)) = self.later.take_if(|(_, due)| *due <= now) {
            self.add(since);
        }
        self.since.is_some()
    }
}

// Why nothing came of an item yet.
enum Undecided {
    // Torrents take no new ones now.
    Off,
    Failed(String),
}

impl From<AddRefusal> for Undecided {
    fn from(refusal: AddRefusal) -> Self {
        match refusal.reason {
            RefusalReason::Off | RefusalReason::Unavailable => Self::Off,
            RefusalReason::Duplicate(_)
            | RefusalReason::Removing
            | RefusalReason::NotRunning
            | RefusalReason::NoIntake
            | RefusalReason::Invalid
            | RefusalReason::Refused
            | RefusalReason::NoNetwork
            | RefusalReason::State => Self::Failed(refusal.text),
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
    ) -> Result<(), NotAdded> {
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
        let now = self.now();
        let (url, size) = match fetchable(item) {
            Ok((url, size)) => (url.to_owned(), size),
            Err((decision, why)) => {
                self.snatches(move |db| db.skip_snatch(key, decision, now))
                    .await?;
                return Err(NotAdded::Ignored(why.to_owned()));
            }
        };
        match self.snatches(move |db| turn_of(db, key, size, now)).await? {
            Turn::Fetch => {
                // Cut short, the row stays as being fetched: the tracker may
                // have served it.
                let fetched = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(CANCELLED.to_owned().into()),
                    fetched = self.torrent_body(feed, &url) => fetched,
                };
                self.keep_fetched(key, fetched).await?;
                self.hand_over(now);
                Ok(())
            }
            // The worker has it: from this run, or from its start.
            Turn::Kept => Ok(()),
            Turn::NotYet => Err(NotAdded::NotYet),
            Turn::Asked => Err(NotAdded::Ignored(
                "the item's .torrent was asked for before".to_owned(),
            )),
            Turn::NoSizeAlike => Err(NotAdded::Ignored(
                "no complete torrent here is of about the item's size".to_owned(),
            )),
        }
    }

    // Keeps what came of an item's link, whoever gave the item: its .torrent
    // for the worker, or that there is none.
    pub(super) async fn keep_fetched(
        &self,
        key: SnatchKey,
        fetched: Result<Vec<u8>, BodyFailure>,
    ) -> Result<(), NotAdded> {
        let (decision, why) = match fetched {
            Ok(body) if classify(&body) == Kind::Metainfo => {
                let now = self.now();
                return self
                    .snatches(move |db| db.keep_snatch(key, &body, now))
                    .await;
            }
            Ok(_) => (
                SnatchDecision::NotATorrent,
                "the item's link gives no .torrent".to_owned(),
            ),
            Err(BodyFailure::TooLarge(error)) => (SnatchDecision::TooLarge, error.to_string()),
            Err(BodyFailure::Fetch(why)) => {
                let now = self.now();
                let next = self.snatches(move |db| db.fail_snatch(key, now)).await?;
                let why = format!("failed to fetch an item to match: {why}");
                return Err(match next {
                    Some(_) => NotAdded::Unfetched(why),
                    None => NotAdded::Failed(format!("{why}; it is not asked for again")),
                });
            }
        };
        self.snatches(move |db| db.decide_snatch(key, decision, None))
            .await?;
        Err(NotAdded::Ignored(why))
    }

    // Fetched on the feed's route, as any item of it is.
    async fn torrent_body(&self, feed: &RssFeedRow, url: &str) -> Result<Vec<u8>, BodyFailure> {
        let response = self
            .send_rss_request(feed, url, false)
            .await
            .map_err(|error| BodyFailure::Fetch(error.to_string()))?;
        if !response.status().is_success() {
            return Err(BodyFailure::Fetch(format!("HTTP {}", response.status())));
        }
        read_bounded_body(response, MAX_TORRENT_FILE_BYTES as u64)
            .await
            .map_err(|error| match error {
                BodyError::TooLarge { .. } => BodyFailure::TooLarge(error),
                BodyError::Broken => BodyFailure::Fetch(error.to_string()),
            })
    }

    // Notes that an item fetched at `at` waits to be made a cross-seed.
    pub(super) fn hand_over(&self, at: i64) {
        self.inner.matched.undecided().add(at);
        self.inner.matched.rung.notify_one();
    }

    // Rings the worker for what it could not decide before and may now: at
    // each sync, so that it needs no timer of its own.
    pub(super) fn ring_matched(&self) {
        if self.inner.matched.undecided().take_up(self.now()) && self.torrents_take_new() {
            self.inner.matched.rung.notify_one();
        }
    }

    // When the worker is next to be rung for what it could not decide.
    pub(super) fn matched_due(&self) -> Option<i64> {
        self.inner.matched.undecided().due()
    }

    pub(super) fn torrents_take_new(&self) -> bool {
        let classes = self.inner.handle.state().classes();
        match classes.route_to(Some(Protocol::Torrent)) {
            Ok(Route::Class(intake)) => intake.takes_new().is_ok(),
            Ok(Route::Pipeline) | Err(_) => false,
        }
    }

    // The one worker that makes cross-seeds of the items fetched to be
    // matched: those an earlier run left, then those it is rung for.
    pub(super) async fn run_matched_worker(&self) {
        loop {
            self.decide_matched().await;
            self.inner.matched.rung.notified().await;
        }
    }

    /// Hands each item fetched and not decided to the torrents, one after
    /// another, the oldest first. With none waiting it reads nothing.
    pub async fn decide_matched(&self) {
        let _pass = self.inner.matched.pass.lock().await;
        let Some(since) = self.inner.matched.undecided().since.take() else {
            return;
        };
        if !self.torrents_take_new() {
            self.inner.matched.undecided().add(since);
            return;
        }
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
                    self.put_off(at);
                    return;
                }
            };
            for row in &page.rows {
                let (service, key) = (self.clone(), row.key);
                // A task of its own: one that panics costs its item alone.
                let decided = tokio::spawn(async move { service.decide(key).await }).await;
                match decided {
                    Ok(Ok(())) => {}
                    Ok(Err(Undecided::Off)) => {
                        self.inner.matched.undecided().add(row.at);
                        return;
                    }
                    Ok(Err(Undecided::Failed(error))) => {
                        tracing::warn!(origin = key.origin.code(), origin_id = key.origin_id, %error, "an item could not be matched yet");
                        self.put_off(row.at);
                    }
                    Err(error) => {
                        tracing::error!(origin = key.origin.code(), origin_id = key.origin_id, %error, "the match of an item did not finish");
                        self.put_off(row.at);
                    }
                }
            }
            match page.next {
                Some(next) => from = next,
                None => return,
            }
        }
    }

    fn put_off(&self, at: i64) {
        let due = self.now() + UNDECIDED_WAIT_SECS;
        self.inner.matched.undecided().put_off(at, due);
    }

    async fn decide(&self, key: SnatchKey) -> Result<(), Undecided> {
        let failed = |error: StateError| Undecided::Failed(error.to_string());
        // Pruned, or gone with what gave it.
        let Some(metainfo) = self
            .ask(move |db| db.snatch_metainfo(key))
            .await
            .map_err(failed)?
        else {
            return Ok(());
        };
        let classes = self.inner.handle.state().classes();
        let intake = match classes.route_to(Some(Protocol::Torrent))? {
            Route::Class(intake) => intake,
            Route::Pipeline => return Err(AddRefusal::no_intake(Protocol::Torrent).into()),
        };
        let asker = match key.origin {
            CrossSeedOrigin::Feed => CrossSeedAsker::feed(key.origin_id),
            CrossSeedOrigin::Indexer => CrossSeedAsker::indexer(key.origin_id),
            CrossSeedOrigin::Announce => CrossSeedAsker::ANNOUNCE,
            // What the operator hands over is not fetched, and has no row.
            CrossSeedOrigin::Operator => CrossSeedAsker::OPERATOR,
        };
        let answer = intake.cross_seed(metainfo, asker).await?;
        let decision = match &answer.added {
            Ok(made) => made.decision,
            Err(refused) => refused.decision,
        };
        let hashes = answer.hashes;
        self.ask(move |db| db.decide_snatch(key, decision, hashes))
            .await
            .map_err(failed)
    }

    // What items were matched is kept only so long. With none past
    // it this is two indexed reads, no write.
    pub(super) async fn prune_matched(&self) {
        let now = self.now();
        let pruned = self
            .snatches(move |db| {
                db.prune_snatches(
                    now - MATCHED_METAINFO_RETENTION_SECS,
                    now - RSS_SEEN_RETENTION_SECS,
                )
            })
            .await;
        if let Err(NotAdded::Failed(error)) = pruned {
            tracing::warn!(%error, "old records of matched items were not removed");
        }
    }

    async fn snatches<R: Send + 'static>(
        &self,
        ask: impl FnOnce(&Database) -> Result<R, StateError> + Send + 'static,
    ) -> Result<R, NotAdded> {
        self.ask(ask)
            .await
            .map_err(|error| NotAdded::Failed(error.to_string()))
    }

    pub(super) async fn ask<R: Send + 'static>(
        &self,
        ask: impl FnOnce(&Database) -> Result<R, StateError> + Send + 'static,
    ) -> Result<R, StateError> {
        let db = self.inner.db.clone();
        tokio::task::spawn_blocking(move || ask(&db))
            .await
            .map_err(|error| StateError::Database(error.to_string()))?
    }
}

pub(super) enum BodyFailure {
    // The request got no .torrent, and another may.
    Fetch(String),
    TooLarge(BodyError),
}

// What is to be done of an item now.
pub(super) enum Turn {
    // Its row says it is being fetched: it is this caller's to fetch.
    Fetch,
    // Fetched, and nothing came of it yet.
    Kept,
    // Its last fetch failed, and the wait for the next is not over.
    NotYet,
    Asked,
    NoSizeAlike,
}

// Nothing is written of an item that is not to be fetched now, but the first
// time that none here is of its size.
fn turn_of(db: &Database, key: SnatchKey, size: u64, now: i64) -> Result<Turn, StateError> {
    if let Some(turn) = db.snatch(key)?.and_then(|was| turn_of_seen(&was, now)) {
        return Ok(turn);
    }
    if !db.holds_torrent_of_about(size)? {
        db.skip_snatch(key, SnatchDecision::NoSizeAlike, now)?;
        return Ok(Turn::NoSizeAlike);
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

// The link of an item whose .torrent is worth asking for, and the size the
// item says.
pub(super) fn fetchable(item: &FeedItem) -> Result<(&str, u64), (SnatchDecision, &'static str)> {
    let no_torrent = (
        SnatchDecision::NotATorrent,
        "the item links to no .torrent to match",
    );
    let url = item.download_url.as_deref().ok_or(no_torrent)?;
    if matches!(classify(url.as_bytes()), Kind::Magnet(_)) || item.declared == Some(Protocol::Nzb) {
        return Err(no_torrent);
    }
    match item.size_bytes {
        Some(size) if size > 0 => Ok((url, size)),
        _ => Err((SnatchDecision::NoSize, "the item says no size to match by")),
    }
}
