// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// An item a `Match` rule takes: its .torrent is fetched once and handed to
// the torrents to be a cross-seed of one held here, or nothing. No text here
// carries the item's link or guid: either may hold a passkey.

use super::service::{NotAdded, RssService};
use crate::ingest::{Kind, classify};
use crate::jobs::class::{AddRefusal, ClassIntake, CrossSeedAsker, Route};
use crate::jobs::model::Protocol;
use crate::proxies::{BodyError, read_bounded_body};
use crate::rss::model::{FeedItem, MATCHED_METAINFO_RETENTION_SECS, RSS_SEEN_RETENTION_SECS};
use crate::rss::persistence::guid_hash;
use crate::torrents::file_index::TorrentFileIndexQueries;
use crate::torrents::model::CrossSeedOrigin;
use crate::torrents::snatches::{
    CrossSeedSnatches, MAX_TORRENT_FILE_BYTES, SnatchDecision, SnatchKey, SnatchState,
};
use crate::{Database, RssFeedRow, StateError};

const CANCELLED: &str = "scheduled RSS sync cancelled";

impl RssService {
    // The job an item was added as, a cross-seed of a torrent held here.
    // The work on files is the torrents' own, off this turn; items wait for
    // it one after another, in the feed's order.
    pub(super) async fn match_item_cancellable(
        &self,
        feed: &RssFeedRow,
        item: &FeedItem,
        cancellation: &crate::bandwidth::schedule::ScheduleCancellation,
    ) -> Result<u64, NotAdded> {
        let classes = self.inner.handle.state().classes();
        let intake = match classes.route_to(Some(Protocol::Torrent))? {
            Route::Class(intake) => intake,
            Route::Pipeline => return Err(AddRefusal::no_intake(Protocol::Torrent).into()),
        };
        intake.takes_new()?;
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
        let metainfo = match self.snatches(move |db| turn_of(db, key, size, now)).await? {
            Turn::Fetch => self.fetch_metainfo(feed, &url, key, cancellation).await?,
            Turn::Kept(metainfo) => metainfo,
            Turn::NotYet => return Err(NotAdded::NotYet),
            Turn::Asked => {
                return Err(NotAdded::Ignored(
                    "the item's .torrent was asked for before".to_owned(),
                ));
            }
            Turn::NoSizeAlike => {
                return Err(NotAdded::Ignored(
                    "no complete torrent here is of about the item's size".to_owned(),
                ));
            }
        };
        self.cross_seed(intake, metainfo, key, cancellation).await
    }

    // The .torrent at `url`, fetched on the feed's route as any item of it
    // is, and kept. Cut short, the row stays as being fetched: the tracker
    // may have served it.
    async fn fetch_metainfo(
        &self,
        feed: &RssFeedRow,
        url: &str,
        key: SnatchKey,
        cancellation: &crate::bandwidth::schedule::ScheduleCancellation,
    ) -> Result<Vec<u8>, NotAdded> {
        let fetched = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(CANCELLED.to_owned().into()),
            fetched = self.torrent_body(feed, url) => fetched,
        };
        let (decision, why) = match fetched {
            Ok(body) if classify(&body) == Kind::Metainfo => {
                let now = self.now();
                return self
                    .snatches(move |db| db.keep_snatch(key, &body, now).map(|()| body))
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

    async fn cross_seed(
        &self,
        intake: &dyn ClassIntake,
        metainfo: Vec<u8>,
        key: SnatchKey,
        cancellation: &crate::bandwidth::schedule::ScheduleCancellation,
    ) -> Result<u64, NotAdded> {
        let answer = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(CANCELLED.to_owned().into()),
            answer = intake.cross_seed(metainfo, CrossSeedAsker::feed(key.origin_id)) => answer?,
        };
        let decision = match &answer.added {
            Ok(_) => SnatchDecision::Added,
            Err(refused) => refused.decision,
        };
        let hashes = answer.hashes;
        self.snatches(move |db| db.decide_snatch(key, decision, hashes))
            .await?;
        match answer.added {
            Ok(job_id) => Ok(job_id.0),
            Err(refused) => Err(NotAdded::Ignored(refused.text)),
        }
    }

    // What feeds' items were matched is kept only so long. With none past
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
            tracing::warn!(%error, "old records of matched RSS items were not removed");
        }
    }

    async fn snatches<R: Send + 'static>(
        &self,
        ask: impl FnOnce(&Database) -> Result<R, StateError> + Send + 'static,
    ) -> Result<R, NotAdded> {
        let db = self.inner.db.clone();
        tokio::task::spawn_blocking(move || ask(&db))
            .await
            .map_err(|error| NotAdded::Failed(error.to_string()))?
            .map_err(|error| NotAdded::Failed(error.to_string()))
    }
}

enum BodyFailure {
    // The request got no .torrent, and another may.
    Fetch(String),
    TooLarge(BodyError),
}

// What is to be done of an item now.
enum Turn {
    // Its row says it is being fetched: it is this caller's to fetch.
    Fetch,
    // Fetched, and cut short before anything came of it.
    Kept(Vec<u8>),
    // Its last fetch failed, and the wait for the next is not over.
    NotYet,
    Asked,
    NoSizeAlike,
}

// Nothing is written of an item that is not to be fetched now, but the first
// time that none here is of its size.
fn turn_of(db: &Database, key: SnatchKey, size: u64, now: i64) -> Result<Turn, StateError> {
    if let Some(was) = db.snatch(key)?.filter(|was| !was.due(now)) {
        return Ok(match (was.state, was.decision) {
            (SnatchState::Failed, _) => Turn::NotYet,
            (SnatchState::Fetched, None) => {
                db.snatch_metainfo(key)?.map_or(Turn::Asked, Turn::Kept)
            }
            (SnatchState::Fetched, Some(_))
            | (
                SnatchState::Fetching
                | SnatchState::GaveUp
                | SnatchState::Skipped
                | SnatchState::Unknown,
                _,
            ) => Turn::Asked,
        });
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

// The link of an item whose .torrent is worth asking for, and the size the
// item says.
fn fetchable(item: &FeedItem) -> Result<(&str, u64), (SnatchDecision, &'static str)> {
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
