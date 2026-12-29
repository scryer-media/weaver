// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A release another program announces, to be a cross-seed of a torrent held
// here. Its name says whether any here may be it, so that a tracker is asked
// only for a .torrent worth having; whoever announced it is answered before
// it is fetched. From there it goes the way of a feed's item. Its link and
// cookie are held in memory until the fetch, and are in no text here.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use reqwest::Url;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use super::holding::{Holding, retaken};
use super::matching::{BodyFailure, FetchFault, Sources, Unmatched, wait_after};
use super::owned::owned;
use super::service::RssService;
use crate::ingest::TorrentFetchError;
use crate::jobs::class::{AddRefusal, ClassIntake, Route};
use crate::jobs::model::Protocol;
use crate::rss::model::MATCHED_METAINFO_RETENTION_SECS;
use crate::rss::persistence::announce_hash;
use crate::settings::model::CrossSeedingRefusal;
use crate::torrents::model::CrossSeedOrigin;
use crate::torrents::snatches::{
    CrossSeedSnatches, FETCH_WAITS_SECS, Jitter, Snatch, SnatchDecision, SnatchKey, SnatchState,
};
use crate::torrents::title_key::TorrentTitleQueries;
use crate::torrents::usenet_sources::UsenetSourceQueries;
use crate::{Database, StateError};

// The announces that wait to be fetched.
pub(super) const MAX_WAITING: usize = 64;
// The most fetched at once: one tracker that does not answer holds up no
// other.
const FETCHES: usize = 4;
// Those held until they are fetched again. With as many, another announced is
// refused; those taken by then are held all the same.
pub(super) const MAX_PARKED: usize = 64;
// The most of those places the releases of one host hold, so that a tracker
// that does not answer leaves room for the others. With as many, another of
// its releases is refused; those taken by then are held without a place.
pub(super) const MAX_PARKED_OF_HOST: usize = 16;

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
    /// Not until cross-seeding is on, and never in a build without it.
    #[error(transparent)]
    NoCrossSeeding(#[from] CrossSeedingRefusal),
    #[error("torrents take no new torrents now")]
    Off,
    #[error("too many announced releases wait to be fetched")]
    Full,
    #[error(transparent)]
    State(#[from] StateError),
}

// One whose row says it is being fetched, or that is parked.
struct Waiting {
    held: Holding,
    // The time of its row, once that says so.
    at: i64,
    link: Url,
    cookie: Option<String>,
    // When it was announced, and how often its fetch has not left since.
    announced: Instant,
    unsent: u32,
}

// One to be fetched again, and when, on the clock that only goes on: one set
// back or forward neither holds it nor brings it at once.
struct Parked {
    due: Instant,
    why: Again,
    next: Waiting,
}

// What a release announced is called, and how large it is said to be.
#[derive(Clone)]
struct Title {
    name: String,
    size: Option<u64>,
}

// Why a release is fetched later.
enum Again {
    // Those here that it may be are not whole. It was looked at this often
    // since it was announced, and is fetched only once one of them is.
    NotWhole { title: Title, looks: u32 },
    // Its fetch did not leave: a route saved may let it.
    Unsent,
    // It failed: its row says when the next may be.
    Failed,
    // Its row could not be read or written, or what came of its fetch not be
    // kept.
    Store,
}

fn secs(wait: i64) -> Duration {
    Duration::from_secs(wait.max(0).unsigned_abs())
}

// The wait from `now` to `next_at`, a row's time: never longer than a row
// ever says, whatever became of the clock it goes by.
fn until(next_at: i64, now: i64) -> i64 {
    let longest = FETCH_WAITS_SECS.into_iter().max().unwrap_or_default();
    next_at
        .saturating_sub(now)
        .clamp(0, Jitter::MOST.on(longest))
}

// How long one waits for a store that does not answer.
pub(super) const STORE_WAIT_SECS: i64 = 60;

pub(super) struct Announcing {
    queue: mpsc::Sender<Waiting>,
    waiting: tokio::sync::Mutex<mpsc::Receiver<Waiting>>,
    parked: Mutex<Vec<Parked>>,
    // Rung when one is parked, or a route was saved.
    rung: watch::Sender<()>,
}

impl Announcing {
    pub(super) fn new() -> Self {
        let (queue, waiting) = mpsc::channel(MAX_WAITING);
        Self {
            queue,
            waiting: tokio::sync::Mutex::new(waiting),
            parked: Mutex::default(),
            rung: watch::Sender::new(()),
        }
    }

    fn parked(&self) -> std::sync::MutexGuard<'_, Vec<Parked>> {
        self.parked.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn is_due(&self, at: Instant) -> bool {
        self.parked().iter().any(|parked| parked.due <= at)
    }

    // The first of those due at `at`, held here no more.
    fn take_due(&self, at: Instant) -> Option<Parked> {
        let mut parked = self.parked();
        let due = parked.iter().enumerate().filter(|(_, one)| one.due <= at);
        let (first, _) = due.min_by_key(|(_, one)| one.due)?;
        Some(parked.remove(first))
    }

    // Whether one more of `link`'s host has no place among those held.
    pub(super) fn full(&self, link: &Url) -> bool {
        full(&self.parked(), link)
    }
}

// Whether one more of `link`'s host has no place among `parked`.
fn full(parked: &[Parked], link: &Url) -> bool {
    let mut held = HashMap::new();
    for host in parked.iter().filter_map(|one| one.next.link.host_str()) {
        *held.entry(host).or_insert(0) += 1;
    }
    let of_host = link.host_str().and_then(|host| held.get(host)).copied();
    let places: usize = held.values().map(|of| MAX_PARKED_OF_HOST.min(*of)).sum();
    places >= MAX_PARKED || of_host.is_some_and(|of| of >= MAX_PARKED_OF_HOST)
}

impl RssService {
    /// Takes a release announced, or says why nothing comes of it. Waits on
    /// no fetch.
    pub async fn announce(&self, release: Announcement) -> Result<Announced, AnnounceRefusal> {
        self.may_cross_seed().await?;
        if !self.torrents_take_new() {
            return Err(AnnounceRefusal::Off);
        }
        let key = SnatchKey {
            origin: CrossSeedOrigin::Announce,
            origin_id: 0,
            guid_hash: announce_hash(&release.tracker, &release.guid),
        };
        let at = self.now();
        let sources = self.cross_seed_sources().await;
        let (service, announced) = (self.clone(), Instant::now());
        // One task to its end, whether or not the caller waits for it: a row
        // that says it is being fetched is one that is, in this process.
        self.ask(move |db| {
            let Announcing { queue, .. } = &service.inner.announcing;
            let title = Title {
                name: release.name,
                size: release.size,
            };
            let whole = title.whole(db, sources)?;
            if !whole && !title.unfinished(db, sources)? {
                return Ok(Ok(Announced::Nothing));
            }
            let Some(held) = service.inner.held.take(key) else {
                return Ok(Ok(Announced::Taken));
            };
            let was = db.snatch(key)?;
            // Nobody has the link of one an earlier run was to fetch, or
            // whose answer could not be kept, but who announces it now.
            let left = was
                .as_ref()
                .is_some_and(|was| was.state == SnatchState::Fetching);
            if let Some(was) = was.filter(|was| !left && !was.due(at)) {
                return Ok(Ok(answer_of(&was)));
            }
            let next = Waiting {
                held,
                at,
                link: release.link,
                cookie: release.cookie,
                announced,
                unsent: 0,
            };
            if !whole {
                let why = Again::NotWhole { title, looks: 0 };
                return Ok(if service.park_new(next, why) {
                    Ok(Announced::Taken)
                } else {
                    Err(AnnounceRefusal::Full)
                });
            }
            let full = service.inner.announcing.full(&next.link);
            let Some(place) = queue.try_reserve().ok().filter(|_| !full) else {
                return Ok(Err(AnnounceRefusal::Full));
            };
            if left {
                // It may have been asked for: this counts as once more.
                if !retaken(db, key, at)? {
                    return Ok(Ok(Announced::Nothing));
                }
            } else if let Some(was) = db.begin_snatch(key, at)? {
                return Ok(Ok(answer_of(&was)));
            }
            place.send(next);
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
        tokio::join!(a, b, c, d, self.run_parked());
    }

    // Queues again those to be fetched again, once their wait is over; those
    // whose fetch did not leave, once a route is saved, or torrents or
    // cross-seeding are on again.
    async fn run_parked(&self) {
        let mut rung = self.inner.announcing.rung.subscribe();
        let mut taking = None;
        loop {
            rung.borrow_and_update();
            if taking.is_none() {
                taking = self.torrent_intake(|intake| intake.taking());
            }
            if let Some(taking) = &mut taking {
                taking.borrow_and_update();
            }
            let due = if self.makes_cross_seeds().await {
                self.unpark().await;
                let parked = self.inner.announcing.parked();
                parked.iter().map(|parked| parked.due).min()
            } else {
                None
            };
            tokio::select! {
                _ = rung.changed() => {}
                () = super::searching::rung(&mut taking) => self.announced_routes_changed(),
                () = async {
                    match due {
                        Some(due) => tokio::time::sleep_until(due).await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
        }
    }

    // Queues those parked that are due, the first due first. Each is among
    // those held, and counts there, until it has a place in the queue. One
    // that may not be begun now is let go: its row says why.
    pub(super) async fn unpark(&self) {
        let (now, at) = (self.now(), Instant::now());
        let announcing = &self.inner.announcing;
        while announcing.is_due(at) {
            let Ok(place) = announcing.queue.reserve().await else {
                return;
            };
            let Some(Parked { mut next, why, .. }) = announcing.take_due(at) else {
                return;
            };
            let key = next.held.key;
            next.at = now;
            let title = match &why {
                Again::NotWhole { title, .. } => Some(title.clone()),
                Again::Unsent | Again::Failed | Again::Store => None,
            };
            let sources = self.cross_seed_sources().await;
            let begun = self.ask(move |db| {
                if let Some(title) = title
                    && !title.whole(db, sources)?
                {
                    return Ok(if title.unfinished(db, sources)? {
                        Unparked::NotWhole
                    } else {
                        Unparked::Over
                    });
                }
                let begun = match db.begin_snatch(key, now)? {
                    None => true,
                    // Begun before by a write whose answer was lost, or
                    // fetched and not kept: nobody else fetches what is held
                    // here.
                    Some(was) if was.state == SnatchState::Fetching => retaken(db, key, now)?,
                    // Its wait is over, and the clock its row goes by was
                    // set back since.
                    Some(was) if was.state == SnatchState::Failed => match was.next_attempt_at {
                        Some(next_at) => db.begin_snatch(key, next_at)?.is_none(),
                        None => false,
                    },
                    Some(_) => false,
                };
                Ok(if begun {
                    Unparked::Begun
                } else {
                    Unparked::Over
                })
            });
            match (begun.await, why) {
                (Ok(Unparked::Begun), _) => place.send(next),
                (Ok(Unparked::NotWhole), Again::NotWhole { title, looks }) => {
                    let looks = looks.saturating_add(1);
                    let wait = self.jitter().on(wait_after(looks));
                    self.park(next, wait, Again::NotWhole { title, looks });
                }
                (Ok(Unparked::Over | Unparked::NotWhole), _) => {}
                (Err(error), why) => {
                    tracing::warn!(from = %origin_of(&next.link), %error, "an announced release could not be taken up again yet");
                    let why = match why {
                        Again::NotWhole { .. } => why,
                        Again::Unsent | Again::Failed | Again::Store => Again::Store,
                    };
                    self.park(next, STORE_WAIT_SECS, why);
                }
            }
        }
    }

    // Holds one announced now until it is looked at again. False when there
    // is no place for it.
    fn park_new(&self, next: Waiting, why: Again) -> bool {
        let due = next.announced + secs(self.jitter().on(wait_after(0)));
        let mut parked = self.inner.announcing.parked();
        if full(&parked, &next.link) {
            return false;
        }
        parked.push(Parked { due, why, next });
        drop(parked);
        self.inner.announcing.rung.send_replace(());
        true
    }

    // Holds one until it is fetched again, after `wait` seconds; one
    // announced so long ago that what it gives would not be kept is let go.
    fn park(&self, next: Waiting, wait: i64, why: Again) {
        let due = Instant::now() + secs(wait);
        if due - next.announced > secs(MATCHED_METAINFO_RETENTION_SECS) {
            tracing::warn!(from = %origin_of(&next.link), "an announced release is not asked for any more until it is announced again");
            return;
        }
        let parked = Parked { due, why, next };
        self.inner.announcing.parked().push(parked);
        self.inner.announcing.rung.send_replace(());
    }

    // What waits for a route, or for cross-seeding to be on, is fetched now.
    pub(super) fn announced_routes_changed(&self) {
        let now = Instant::now();
        let mut parked = self.inner.announcing.parked();
        for parked in parked
            .iter_mut()
            .filter(|one| matches!(one.why, Again::Unsent))
        {
            parked.due = parked.due.min(now);
        }
        drop(parked);
        self.inner.announcing.rung.send_replace(());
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
        match owned(async move { service.fetch_waiting(next).await }).await {
            Ok(Ok(())) => {}
            Ok(Err(why)) => {
                tracing::warn!(from = %place, %why, "no .torrent came of an announced release");
            }
            Err(error) => {
                tracing::error!(from = %place, %error, "the fetch of an announced release did not finish");
            }
        }
    }

    async fn fetch_waiting(&self, mut next: Waiting) -> Result<(), Unmatched> {
        // Turned off since, nothing is asked for: it waits until it is on.
        let fetched = match self.may_cross_seed().await {
            Ok(()) => {
                self.announced_torrent(&next.link, next.cookie.as_deref())
                    .await
            }
            Err(refused) => Err(FetchFault::NoCrossSeeding(refused).into()),
        };
        match self.keep_fetched(next.held.key, fetched).await {
            Ok(()) => {
                self.hand_over(next.at);
                Ok(())
            }
            Err(why) => {
                match why {
                    Unmatched::Unsent(_) => {
                        let wait = self.jitter().on(wait_after(next.unsent));
                        next.unsent = next.unsent.saturating_add(1);
                        self.park(next, wait, Again::Unsent);
                    }
                    Unmatched::Unfetched { next_at, .. } => {
                        self.park(next, until(next_at, self.now()), Again::Failed);
                    }
                    // Its row says it is being fetched still. It is asked
                    // for again as if it had been cut short: that counts.
                    Unmatched::Store(_) => self.park(next, STORE_WAIT_SECS, Again::Store),
                    Unmatched::NoCrossSeeding(_)
                    | Unmatched::Cancelled
                    | Unmatched::Refused(_)
                    | Unmatched::NoTorrent
                    | Unmatched::NoSize
                    | Unmatched::NotATorrent
                    | Unmatched::TooLarge(_)
                    | Unmatched::NoSizeAlike
                    | Unmatched::AskedBefore
                    | Unmatched::NotYet
                    | Unmatched::GaveUp(_) => {}
                }
                Err(why)
            }
        }
    }

    // Fetched as the torrent would be were its link added.
    async fn announced_torrent(
        &self,
        link: &Url,
        cookie: Option<&str>,
    ) -> Result<Vec<u8>, BodyFailure> {
        let refused = |refusal| BodyFailure::from(FetchFault::Refused(refusal));
        let proxies = self
            .inner
            .handle
            .proxy_runtime()
            .ok_or(FetchFault::NoRoute)?;
        let classes = self.inner.handle.state().classes();
        let intake: &dyn ClassIntake = match classes.route_to(Some(Protocol::Torrent)) {
            Ok(Route::Class(intake)) => intake,
            Ok(Route::Pipeline) => {
                return Err(refused(AddRefusal::not_running(Protocol::Torrent)));
            }
            Err(refusal) => return Err(refused(refusal)),
        };
        match intake.fetch(&proxies, link, cookie).await {
            Ok(Ok(body)) => Ok(body),
            Ok(Err(TorrentFetchError::TooLarge(error))) => Err(BodyFailure::TooLarge(error)),
            Ok(Err(
                error @ (TorrentFetchError::RouteDown(_)
                | TorrentFetchError::Address(_)
                | TorrentFetchError::Scheme
                | TorrentFetchError::Fetch(_)
                | TorrentFetchError::Status(_)
                | TorrentFetchError::Broken(_)
                | TorrentFetchError::Empty),
            )) => Err(FetchFault::Torrent(error).into()),
            Err(refusal) => Err(refused(refusal)),
        }
    }
}

// What a parked release came to once its wait was over.
enum Unparked {
    // Its row says it is being fetched: it is to be.
    Begun,
    // Those it may be are not whole still.
    NotWhole,
    // It is not to be fetched: its row says why, or none here may be it.
    Over,
}

impl Title {
    // Whether a torrent here that is whole may be it, or with
    // `Sources::usenet` a finished Usenet job.
    fn whole(&self, db: &Database, sources: Sources) -> Result<bool, StateError> {
        let size = self.size.map(|size| sources.leeway.about(size));
        let titled = db.torrents_titled(&self.name, size, 1)?;
        Ok(!titled.is_empty() || (sources.usenet && db.usenet_job_titled(&self.name, size)?))
    }

    // The same of one whose download did not end yet.
    fn unfinished(&self, db: &Database, sources: Sources) -> Result<bool, StateError> {
        let size = self.size.map(|size| sources.leeway.about(size));
        db.unfinished_torrent_titled(&self.name, size)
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
                SnatchDecision::WouldAdd
                | SnatchDecision::WouldAddPartly
                | SnatchDecision::WouldAddWaiting
                | SnatchDecision::NoSizeAlike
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
                | SnatchDecision::Unreadable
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
