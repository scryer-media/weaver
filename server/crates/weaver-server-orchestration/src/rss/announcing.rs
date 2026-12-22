// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A release another program announces, to be a cross-seed of a torrent held
// here. Its name says whether any here may be it, so that a tracker is asked
// only for a .torrent worth having; whoever announced it is answered before
// it is fetched. From there it goes the way of a feed's item. Its link and
// cookie are held in memory until the fetch, and are in no text here.

use reqwest::Url;
use tokio::sync::mpsc;

use super::matching::BodyFailure;
use super::service::{NotAdded, RssService};
use crate::StateError;
use crate::ingest::TorrentFetchError;
use crate::jobs::class::{ClassIntake, Route};
use crate::jobs::model::Protocol;
use crate::rss::persistence::announce_hash;
use crate::torrents::model::CrossSeedOrigin;
use crate::torrents::snatches::{
    CrossSeedSnatches, Snatch, SnatchDecision, SnatchKey, SnatchState,
};
use crate::torrents::title_key::TorrentTitleQueries;

// The announces that wait to be fetched.
pub(super) const MAX_WAITING: usize = 64;
// The most fetched at once: one tracker that does not answer holds up no
// other.
const FETCHES: usize = 4;

/// A release announced.
pub struct Announcement {
    pub name: String,
    pub link: Url,
    /// What the program that announces it calls its tracker.
    pub tracker: String,
    /// Which release of the tracker's it is; its link when it says none.
    pub guid: String,
    /// What the link is asked for with.
    pub cookie: Option<String>,
    pub size: Option<u64>,
}

/// What an announced release is answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Announced {
    /// It is a torrent here: a cross-seed made of it, or one there was.
    Here,
    /// It is to be made one, or is not settled yet.
    Taken,
    /// Nothing comes of it.
    Nothing,
}

/// Why an announce was not looked at: it may be made again.
#[derive(Debug, thiserror::Error)]
pub enum AnnounceRefusal {
    #[error("torrents take no new torrents now")]
    Off,
    #[error("too many announced releases wait to be fetched")]
    Full,
    #[error(transparent)]
    State(#[from] StateError),
}

// One whose row says it is being fetched.
struct Waiting {
    key: SnatchKey,
    // The time of its row.
    at: i64,
    link: Url,
    cookie: Option<String>,
}

pub(super) struct Announcing {
    queue: mpsc::Sender<Waiting>,
    waiting: tokio::sync::Mutex<mpsc::Receiver<Waiting>>,
}

impl Announcing {
    pub(super) fn new() -> Self {
        let (queue, waiting) = mpsc::channel(MAX_WAITING);
        Self {
            queue,
            waiting: tokio::sync::Mutex::new(waiting),
        }
    }
}

impl RssService {
    /// Takes a release announced, or says why nothing comes of it. Waits on
    /// no fetch.
    pub async fn announce(&self, release: Announcement) -> Result<Announced, AnnounceRefusal> {
        if !self.torrents_take_new() {
            return Err(AnnounceRefusal::Off);
        }
        let key = SnatchKey {
            origin: CrossSeedOrigin::Announce,
            origin_id: 0,
            guid_hash: announce_hash(&release.tracker, &release.guid),
        };
        let at = self.now();
        let queue = self.inner.announcing.queue.clone();
        // One task to its end, whether or not the caller waits for it: a row
        // that says it is being fetched is one that is.
        self.ask(move |db| {
            if db
                .torrents_titled(&release.name, release.size, 1)?
                .is_empty()
            {
                return Ok(Ok(Announced::Nothing));
            }
            if let Some(was) = db.snatch(key)?.filter(|was| !was.due(at)) {
                return Ok(Ok(answer_of(&was)));
            }
            let Ok(place) = queue.try_reserve_owned() else {
                return Ok(Err(AnnounceRefusal::Full));
            };
            // Begun by the same announce made twice at once.
            if let Some(was) = db.begin_snatch(key, at)? {
                return Ok(Ok(answer_of(&was)));
            }
            place.send(Waiting {
                key,
                at,
                link: release.link,
                cookie: release.cookie,
            });
            Ok(Ok(Announced::Taken))
        })
        .await?
    }

    // Fetches what is announced, and hands it to the worker that makes
    // cross-seeds.
    pub(super) async fn run_announced(&self) {
        let lane = || async {
            loop {
                self.fetch_announced().await;
            }
        };
        let lanes: [_; FETCHES] = std::array::from_fn(|_| lane());
        let [a, b, c, d] = lanes;
        tokio::join!(a, b, c, d);
    }

    /// Fetches the next one announced, once there is any, and leaves it for
    /// [`Self::decide_matched`].
    pub async fn fetch_announced(&self) {
        let next = self.inner.announcing.waiting.lock().await.recv().await;
        let Some(next) = next else {
            // The queue is the service's own, and is as old as it is.
            return std::future::pending().await;
        };
        let place = origin_of(&next.link);
        let service = self.clone();
        // A task of its own: one that panics costs its release alone.
        match tokio::spawn(async move { service.fetch_waiting(next).await }).await {
            Ok(Ok(()) | Err(NotAdded::NotYet)) => {}
            Ok(Err(
                NotAdded::Ignored(why)
                | NotAdded::Waiting(why)
                | NotAdded::Unfetched(why)
                | NotAdded::Failed(why),
            )) => {
                tracing::warn!(from = %place, %why, "no .torrent came of an announced release");
            }
            Err(error) => {
                tracing::error!(from = %place, %error, "the fetch of an announced release did not finish");
            }
        }
    }

    async fn fetch_waiting(&self, next: Waiting) -> Result<(), NotAdded> {
        let fetched = self
            .announced_torrent(&next.link, next.cookie.as_deref())
            .await;
        self.keep_fetched(next.key, fetched).await?;
        self.hand_over(next.at);
        Ok(())
    }

    // Fetched as the torrent would be were its link added.
    async fn announced_torrent(
        &self,
        link: &Url,
        cookie: Option<&str>,
    ) -> Result<Vec<u8>, BodyFailure> {
        let failed = |why: &str| BodyFailure::Fetch(why.to_owned());
        let proxies = self
            .inner
            .handle
            .proxy_runtime()
            .ok_or_else(|| failed("it has no route"))?;
        let classes = self.inner.handle.state().classes();
        let intake: &dyn ClassIntake = match classes.route_to(Some(Protocol::Torrent)) {
            Ok(Route::Class(intake)) => intake,
            Ok(Route::Pipeline) => return Err(failed("torrents are not running")),
            Err(refusal) => return Err(BodyFailure::Fetch(refusal.text)),
        };
        match intake.fetch(&proxies, link, cookie).await {
            Ok(Ok(body)) => Ok(body),
            Ok(Err(TorrentFetchError::TooLarge(error))) => Err(BodyFailure::TooLarge(error)),
            Ok(Err(
                error @ (TorrentFetchError::RouteDown(_)
                | TorrentFetchError::Scheme
                | TorrentFetchError::Fetch(_)
                | TorrentFetchError::Status(_)
                | TorrentFetchError::Broken(_)
                | TorrentFetchError::Empty),
            )) => Err(BodyFailure::Fetch(error.to_string())),
            Err(refusal) => Err(BodyFailure::Fetch(refusal.text)),
        }
    }
}

// What is said of a release announced before, and not to be fetched now.
fn answer_of(was: &Snatch) -> Announced {
    match was.state {
        SnatchState::Fetching | SnatchState::Failed => Announced::Taken,
        SnatchState::GaveUp | SnatchState::Skipped | SnatchState::Unknown => Announced::Nothing,
        SnatchState::Fetched => match was.decision {
            None => Announced::Taken,
            Some(
                SnatchDecision::Added
                | SnatchDecision::AddedPartly
                | SnatchDecision::AddedWaiting
                | SnatchDecision::AlreadyHeld,
            ) => Announced::Here,
            Some(
                SnatchDecision::NoSizeAlike
                | SnatchDecision::NothingAlike
                | SnatchDecision::NoMatch
                | SnatchDecision::TooMuchMissing
                | SnatchDecision::NotProven
                | SnatchDecision::NotPlaced
                | SnatchDecision::PathTaken
                | SnatchDecision::SharedPiece
                | SnatchDecision::NotAdmitted
                | SnatchDecision::FetchFailed
                | SnatchDecision::NotATorrent
                | SnatchDecision::TooLarge
                | SnatchDecision::NoSize
                | SnatchDecision::Expired
                | SnatchDecision::Unknown,
            ) => Announced::Nothing,
        },
    }
}

// The scheme, host and port of `link`: all of it that may be told.
fn origin_of(link: &Url) -> String {
    link.origin().ascii_serialization()
}
