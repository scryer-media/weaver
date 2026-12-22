// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The indexers searched for cross-seeds of the torrents held here: each once
// its download ends, and once a day those due again. What a search finds goes
// where a feed's matched items go. Everything is asked on the cross-seed
// search route.
//
// A request's address holds the indexer's key and names a torrent, and a
// result's link or guid may hold a passkey: no text here carries any of them,
// nor anything an indexer or a transport says of one.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use reqwest::{StatusCode, Url};
use tokio::sync::{Notify, broadcast, watch};
use tokio::task::JoinSet;

use super::matching::{BodyFailure, fetchable, turn_of_seen};
use super::service::RssService;

use crate::jobs::JobId;
use crate::jobs::class::{ClassIntake, FinishedTorrent, Route};
use crate::jobs::model::Protocol;
use crate::proxies::{
    BodyError, Consumer, FetchFailureKind, FetchOptions, read_bounded_body, routed_fetch,
};
use crate::rss::persistence::guid_hash;
use crate::rss::torznab::{
    AnswerFault, SearchItem, caps_request, parse_caps, parse_results, search_query, search_request,
};
use crate::torrents::file_index::is_about;
use crate::torrents::indexers::{
    ApiKey, CrossSeedIndexers, Indexer, IndexerCaps, IndexerState, SearchAgain, SearchedPlace,
    Searchee,
};
use crate::torrents::model::CrossSeedOrigin;
use crate::torrents::snatches::{CrossSeedSnatches, MAX_TORRENT_FILE_BYTES, SnatchKey};
use crate::{Database, StateError};

const DAY_SECS: i64 = 24 * 60 * 60;
/// Between two searches of one indexer.
pub(super) const SEARCH_SPACING_SECS: i64 = 30;
/// The most torrents one sweep searches for.
pub(super) const SWEEP_SEARCHEES: usize = 400;
/// Between the starts of two sweeps.
pub(super) const SWEEP_EVERY_SECS: i64 = DAY_SECS;
/// How long a torrent searched for is not searched for again.
pub(super) const SEARCH_AGAIN_SECS: i64 = 3 * DAY_SECS;
/// How long after its first search a torrent is searched for.
pub(super) const SEARCHED_FOR_SECS: i64 = 14 * DAY_SECS;
/// How long an indexer that says it was asked too much, and not for how long,
/// is not asked anything.
pub(super) const SNOOZE_SECS: i64 = 60 * 60;
/// The longest it is not, whatever it says.
pub(super) const MAX_SNOOZE_SECS: i64 = 30 * DAY_SECS;
/// How long what an indexer says it answers is gone by.
pub(super) const CAPS_KEPT_SECS: i64 = 7 * DAY_SECS;
const SEARCH_TIMEOUT: Duration = Duration::from_secs(2 * 60);
const FETCH_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_SEARCH_BYTES: u64 = 16 * 1024 * 1024;
const MAX_CAPS_BYTES: u64 = 1024 * 1024;
/// The most .torrent files one search fetches.
pub(super) const MAX_FETCHES: usize = 20;
/// Searches in a row that fail before a sweep of an indexer ends.
const MAX_FAILURES: u32 = 3;
/// How long a search waits for a route that is closed or down.
const NO_ROUTE_WAIT_SECS: i64 = 15 * 60;
/// The same for one that is being changed.
const ROUTE_CHANGE_WAIT_SECS: i64 = 30;
/// How long a search waits for a store that does not answer.
const STORE_WAIT_SECS: i64 = 60;
// Rows of torrents to search for that one read takes.
const PAGE: usize = 50;
// Ended downloads held for one indexer; a sweep finds the others.
const FINISHED_HELD: usize = 1024;

/// Why an indexer gave no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexerFault {
    /// There is none of that id.
    Gone,
    /// Its stored key does not open.
    KeySealed,
    /// It asked not to be asked anything before this time.
    Snoozed(i64),
    /// It said that too much was asked of it, now.
    RateLimited,
    /// The cross-seed search route is closed or down.
    NoRoute,
    RoutesChanging,
    Resolve,
    AddressRefused,
    Tls,
    TimedOut,
    /// It could not be reached, or broke off.
    Connection,
    /// Its URL, or one it redirects to, is not one to ask.
    Url,
    /// The key is wrong, or may not do this.
    Unauthorized,
    /// It answered with this HTTP status.
    Status(u16),
    TooLarge,
    TooMany,
    Malformed,
    /// It answered with an error of its own.
    Refused,
    /// It answers no search.
    NoSearch,
    /// The store did not answer.
    Store,
}

impl std::fmt::Display for IndexerFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Gone => "there is no such indexer",
            Self::KeySealed => "its stored API key does not open with this instance's key",
            Self::Snoozed(_) => "it asked not to be asked anything for now",
            Self::RateLimited => "it said that too much was asked of it",
            Self::NoRoute => "the cross-seed search route is closed or down",
            Self::RoutesChanging => "the routes are being changed",
            Self::Resolve => "its name does not resolve",
            Self::AddressRefused => "its address is not allowed",
            Self::Tls => "TLS with it failed",
            Self::TimedOut => "it did not answer in time",
            Self::Connection => "the connection to it failed",
            Self::Url => "its URL is not one that can be asked",
            Self::Unauthorized => "it does not take the API key",
            Self::Status(status) => return write!(f, "it answered HTTP {status}"),
            Self::TooLarge => "its answer is too large",
            Self::TooMany => "its answer lists too many results",
            Self::Malformed => "its answer is not one of an indexer",
            Self::Refused => "it refused the request",
            Self::NoSearch => "it answers no search",
            Self::Store => "the database did not answer",
        })
    }
}

impl IndexerFault {
    // How long a search waits when it was not the indexer's to answer.
    const fn stalls(self) -> Option<i64> {
        match self {
            Self::NoRoute => Some(NO_ROUTE_WAIT_SECS),
            Self::RoutesChanging => Some(ROUTE_CHANGE_WAIT_SECS),
            Self::Store => Some(STORE_WAIT_SECS),
            // Until its snooze ends, which its state says.
            Self::RateLimited | Self::Snoozed(_) => Some(0),
            Self::Gone
            | Self::KeySealed
            | Self::Resolve
            | Self::AddressRefused
            | Self::Tls
            | Self::TimedOut
            | Self::Connection
            | Self::Url
            | Self::Unauthorized
            | Self::Status(_)
            | Self::TooLarge
            | Self::TooMany
            | Self::Malformed
            | Self::Refused
            | Self::NoSearch => None,
        }
    }
}

impl From<FetchFailureKind> for IndexerFault {
    fn from(kind: FetchFailureKind) -> Self {
        match kind {
            FetchFailureKind::NoRoute => Self::NoRoute,
            FetchFailureKind::RoutesChanging => Self::RoutesChanging,
            FetchFailureKind::Resolve => Self::Resolve,
            FetchFailureKind::AddressRefused => Self::AddressRefused,
            FetchFailureKind::Tls => Self::Tls,
            FetchFailureKind::TimedOut => Self::TimedOut,
            FetchFailureKind::Refused | FetchFailureKind::Connection => Self::Connection,
            FetchFailureKind::Url | FetchFailureKind::Redirect => Self::Url,
        }
    }
}

impl From<AnswerFault> for IndexerFault {
    fn from(fault: AnswerFault) -> Self {
        match fault {
            AnswerFault::Malformed => Self::Malformed,
            AnswerFault::TooMany => Self::TooMany,
            AnswerFault::Unauthorized => Self::Unauthorized,
            AnswerFault::RateLimited => Self::RateLimited,
            AnswerFault::Refused => Self::Refused,
        }
    }
}

impl From<StateError> for IndexerFault {
    fn from(error: StateError) -> Self {
        tracing::warn!(%error, "the cross-seed search could not read or write its records");
        Self::Store
    }
}

// What the searches go by.
pub(super) struct Searching {
    // Rung when an indexer, the setting or the route changed.
    changed: watch::Sender<()>,
    lanes: std::sync::Mutex<BTreeMap<u32, Lane>>,
}

impl Searching {
    pub(super) fn new() -> Self {
        Self {
            changed: watch::Sender::new(()),
            lanes: std::sync::Mutex::default(),
        }
    }

    fn lanes(&self) -> std::sync::MutexGuard<'_, BTreeMap<u32, Lane>> {
        self.lanes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Runs `with` on the lane of indexer `id`; nothing for one with none.
    fn lane<R>(&self, id: u32, with: impl FnOnce(&mut Lane) -> R) -> Option<R> {
        self.lanes().get_mut(&id).map(with)
    }
}

// The searches of one indexer: one after another, never two at once.
#[derive(Default)]
struct Lane {
    // Torrents whose download ended, searched for before a sweep's.
    finished: VecDeque<JobId>,
    rung: Arc<Notify>,
    // When the next search may be made.
    next_at: i64,
    sweep: Option<Sweep>,
    // Searches that failed in a row.
    failures: u32,
    // Why no search can be made, and when one is tried again.
    stalled: Option<(IndexerFault, i64)>,
}

struct Sweep {
    left: usize,
    phase: Phase,
    page: VecDeque<Searchee>,
}

// Where the next page of a sweep begins.
#[derive(Clone, Copy)]
enum Phase {
    // With the torrents never searched for, past this one.
    Never(Option<JobId>),
    // With those searched for before, past this row.
    Again(Option<SearchedPlace>),
    Over,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Of {
    Finished,
    Sweep,
}

/// What a lane's turn came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Step {
    /// A torrent was searched for, whatever came of it.
    Searched,
    /// There is nothing to do before this time; None for not before something
    /// changes.
    Wait(Option<i64>),
}

// How a search ended that did not fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Search {
    Whole,
    // Something changed before all its results were gone through.
    Cut,
}

const fn again(now: i64) -> SearchAgain {
    SearchAgain {
        last_by: now - SEARCH_AGAIN_SECS,
        first_from: now - SEARCHED_FOR_SECS,
    }
}

// How long an answer asks not to be asked again: its `Retry-After`, in
// seconds or as a date.
fn retry_after(response: &reqwest::Response, now: i64) -> Option<i64> {
    let value = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim();
    let secs = match value.parse::<u64>() {
        Ok(secs) => i64::try_from(secs).unwrap_or(i64::MAX),
        Err(_) => chrono::DateTime::parse_from_rfc2822(value)
            .ok()?
            .timestamp()
            .saturating_sub(now),
    };
    Some(secs.clamp(1, MAX_SNOOZE_SECS))
}

impl RssService {
    /// An indexer, whether they are searched, or the route they are searched
    /// on changed: the searches go by it from now on.
    pub fn search_changed(&self) {
        self.inner.searching.changed.send_replace(());
    }

    // Searches the indexers while that is enabled, there is one enabled and
    // torrents take new ones. Else it waits for one of those to change, with
    // no timer.
    pub(super) async fn run_searches(&self) {
        let mut changed = self.inner.searching.changed.subscribe();
        let mut finished = None;
        loop {
            changed.borrow_and_update();
            let mut taking = self.torrent_intake(|intake| intake.taking());
            if let Some(taking) = &mut taking {
                taking.borrow_and_update();
            }
            let indexers = match self.searched_indexers().await {
                Ok(indexers) => indexers,
                Err(_) => {
                    tokio::select! {
                        _ = changed.changed() => {}
                        () = tokio::time::sleep(secs(STORE_WAIT_SECS)) => {}
                    }
                    continue;
                }
            };
            if indexers.is_empty() {
                finished = None;
                tokio::select! {
                    _ = changed.changed() => {}
                    () = rung(&mut taking) => {}
                }
                continue;
            }
            if finished.is_none() {
                finished = self.torrent_intake(|intake| intake.finished());
            }
            let stop = watch::Sender::new(false);
            let mut lanes = JoinSet::new();
            for indexer in indexers {
                lanes.spawn(self.clone().run_lane(indexer, stop.subscribe()));
            }
            loop {
                tokio::select! {
                    _ = changed.changed() => break,
                    () = rung(&mut taking) => break,
                    job_id = ended(&mut finished) => self.search_for(job_id),
                }
            }
            // A search under way is finished: what it was answered is spent.
            stop.send_replace(true);
            while lanes.join_next().await.is_some() {}
        }
    }

    fn torrent_intake<R>(&self, ask: impl FnOnce(&dyn ClassIntake) -> Option<R>) -> Option<R> {
        match self
            .inner
            .handle
            .state()
            .classes()
            .route_to(Some(Protocol::Torrent))
        {
            Ok(Route::Class(intake)) => ask(intake),
            Ok(Route::Pipeline) | Err(_) => None,
        }
    }

    // The indexers to search now, each with a lane: none while searching is
    // off, and then none is read.
    pub(super) async fn searched_indexers(&self) -> Result<Vec<Indexer>, IndexerFault> {
        let enabled = self.inner.config.read().await.torrent.cross_seed_search;
        if !enabled || !self.torrents_take_new() {
            return Ok(Vec::new());
        }
        let kept = self
            .ask(|db| {
                db.cross_seed_indexers()?
                    .into_iter()
                    .filter(|indexer| indexer.enabled)
                    .map(|indexer| {
                        let last = db.last_cross_seed_search(indexer.id)?;
                        Ok((indexer, last))
                    })
                    .collect::<Result<Vec<_>, StateError>>()
            })
            .await?;
        let mut lanes = self.inner.searching.lanes();
        let ids: HashSet<_> = kept.iter().map(|(indexer, _)| indexer.id).collect();
        lanes.retain(|id, _| ids.contains(id));
        Ok(kept
            .into_iter()
            .map(|(indexer, last)| {
                let lane = lanes.entry(indexer.id).or_insert_with(|| Lane {
                    next_at: last.map_or(i64::MIN, |last| last + SEARCH_SPACING_SECS),
                    ..Lane::default()
                });
                lane.stalled = None;
                indexer
            })
            .collect())
    }

    // Puts a torrent whose download ended before the others on every indexer.
    pub(super) fn search_for(&self, job_id: JobId) {
        for lane in self.inner.searching.lanes().values_mut() {
            if lane.finished.len() < FINISHED_HELD && !lane.finished.contains(&job_id) {
                lane.finished.push_back(job_id);
                lane.rung.notify_one();
            }
        }
    }

    async fn run_lane(self, indexer: Indexer, mut stop: watch::Receiver<bool>) {
        let id = indexer.id;
        let Some(rung) = self.inner.searching.lane(id, |lane| Arc::clone(&lane.rung)) else {
            return;
        };
        while !*stop.borrow() {
            let (service, asked, stopped) = (self.clone(), indexer.clone(), stop.clone());
            // A task of its own: one that panics costs its search alone.
            let step = tokio::spawn(async move { service.lane_step(&asked, &stopped).await }).await;
            let until = match step {
                Ok(Step::Searched) => continue,
                Ok(Step::Wait(until)) => until,
                // What it panicked with may name what was asked: not told.
                Err(_) => {
                    tracing::error!(indexer_id = id, "a cross-seed search did not finish");
                    Some(self.now() + SEARCH_SPACING_SECS)
                }
            };
            // What the worker could not decide waits for a sync, and there
            // may be no feed.
            self.ring_matched();
            let until = until.into_iter().chain(self.matched_due()).min();
            tokio::select! {
                _ = stop.wait_for(|stop| *stop) => {}
                () = rung.notified() => {}
                () = async {
                    match until {
                        Some(until) => tokio::time::sleep(secs((until - self.now()).max(1))).await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
        }
    }

    // The next search of `indexer`, when one may be made now.
    pub(super) async fn lane_step(&self, indexer: &Indexer, stop: &watch::Receiver<bool>) -> Step {
        let id = indexer.id;
        if !self.torrents_take_new() {
            return Step::Wait(None);
        }
        let now = self.now();
        let Ok(state) = self.indexer_state(id).await else {
            return Step::Wait(Some(now + STORE_WAIT_SECS));
        };
        let sweep_at = state
            .swept_at
            // One in the future is of a clock since set back.
            .filter(|at| *at <= now)
            .map_or(now, |at| at + SWEEP_EVERY_SECS);
        let ready = self.inner.searching.lane(id, |lane| {
            let ready = [
                Some(lane.next_at),
                lane.stalled.map(|(_, until)| until),
                state.snoozed_until,
            ];
            let ready = ready.into_iter().flatten().max().unwrap_or(now);
            let waits = !lane.finished.is_empty() || lane.sweep.is_some();
            (ready, waits)
        });
        let Some((ready, waits)) = ready else {
            return Step::Wait(None);
        };
        if now < ready {
            return Step::Wait(Some(if waits { ready } else { ready.max(sweep_at) }));
        }
        let (searchee, from) = match self.next_searchee(id, now, sweep_at).await {
            Ok(Some(next)) => next,
            Ok(None) => {
                return Step::Wait(Some(if now < sweep_at {
                    sweep_at
                } else {
                    now + SWEEP_EVERY_SECS
                }));
            }
            Err(_) => return Step::Wait(Some(now + STORE_WAIT_SECS)),
        };
        self.inner
            .searching
            .lane(id, |lane| lane.next_at = now + SEARCH_SPACING_SECS);
        let came = self.search(indexer, state, &searchee, stop).await;
        self.settle(id, searchee, from, came).await;
        Step::Searched
    }

    // The next torrent to search for on indexer `id`: one whose download
    // ended, then one of the sweep, which begins once it is due.
    async fn next_searchee(
        &self,
        id: u32,
        now: i64,
        sweep_at: i64,
    ) -> Result<Option<(Searchee, Of)>, IndexerFault> {
        let searching = &self.inner.searching;
        while let Some(job_id) = searching
            .lane(id, |lane| lane.finished.pop_front())
            .flatten()
        {
            if let Some(searchee) = self.searchee(id, job_id, now).await? {
                return Ok(Some((searchee, Of::Finished)));
            }
        }
        if searching.lane(id, |lane| lane.sweep.is_none()) == Some(true) {
            if now < sweep_at {
                return Ok(None);
            }
            self.ask(move |db| db.begin_cross_seed_sweep(id, now))
                .await?;
            searching.lane(id, |lane| {
                lane.failures = 0;
                lane.sweep = Some(Sweep {
                    left: SWEEP_SEARCHEES,
                    phase: Phase::Never(None),
                    page: VecDeque::new(),
                });
            });
            // No feed may be there to have it done.
            self.prune_matched().await;
        }
        loop {
            let next = searching.lane(id, |lane| {
                let sweep = lane.sweep.as_mut()?;
                if sweep.left == 0 {
                    return None;
                }
                Some((sweep.page.pop_front(), sweep.phase))
            });
            match next.flatten() {
                Some((Some(searchee), _)) => {
                    // The page may be hours old.
                    if let Some(searchee) = self.searchee(id, searchee.job_id, now).await? {
                        searching.lane(id, |lane| {
                            if let Some(sweep) = &mut lane.sweep {
                                sweep.left -= 1;
                            }
                        });
                        return Ok(Some((searchee, Of::Sweep)));
                    }
                }
                Some((None, Phase::Over)) | None => {
                    searching.lane(id, |lane| lane.sweep = None);
                    return Ok(None);
                }
                Some((None, phase)) => {
                    let (page, phase) = self.page(id, phase, now).await?;
                    searching.lane(id, |lane| {
                        if let Some(sweep) = &mut lane.sweep {
                            (sweep.page, sweep.phase) = (page, phase);
                        }
                    });
                }
            }
        }
    }

    async fn searchee(
        &self,
        id: u32,
        job_id: JobId,
        now: i64,
    ) -> Result<Option<Searchee>, IndexerFault> {
        Ok(self
            .ask(move |db| db.cross_seed_searchee(id, job_id, again(now)))
            .await?)
    }

    // The page of a sweep that `phase` says, and what follows it.
    async fn page(
        &self,
        id: u32,
        phase: Phase,
        now: i64,
    ) -> Result<(VecDeque<Searchee>, Phase), IndexerFault> {
        Ok(match phase {
            Phase::Never(after) => {
                let page = self
                    .ask(move |db| db.cross_seed_never_searched(id, after, PAGE))
                    .await?;
                let next = match page.last() {
                    Some(last) if page.len() == PAGE => Phase::Never(Some(last.job_id)),
                    _ => Phase::Again(None),
                };
                (page.into(), next)
            }
            Phase::Again(after) => {
                let page = self
                    .ask(move |db| db.cross_seed_search_again(id, again(now), after, PAGE))
                    .await?;
                let next = match page.last() {
                    Some((place, _)) if page.len() == PAGE => Phase::Again(Some(*place)),
                    _ => Phase::Over,
                };
                (
                    page.into_iter().map(|(_, searchee)| searchee).collect(),
                    next,
                )
            }
            Phase::Over => (VecDeque::new(), Phase::Over),
        })
    }

    // Notes what came of a search. One an indexer answered is of record; one
    // it was not the indexer's to answer is made again.
    async fn settle(
        &self,
        id: u32,
        searchee: Searchee,
        from: Of,
        came: Result<Search, IndexerFault>,
    ) {
        let now = self.now();
        let job_id = searchee.job_id;
        let came = match came {
            Ok(Search::Whole) => self
                .ask(move |db| db.note_cross_seed_search(id, job_id, now))
                .await
                .map(|()| Search::Whole)
                .map_err(IndexerFault::from),
            other => other,
        };
        let told = self.inner.searching.lane(id, |lane| {
            lane.next_at = now + SEARCH_SPACING_SECS;
            let put_back = |lane: &mut Lane| match from {
                Of::Finished => lane.finished.push_front(job_id),
                Of::Sweep => {
                    if let Some(sweep) = &mut lane.sweep {
                        sweep.left += 1;
                        sweep.page.push_front(searchee);
                    }
                }
            };
            let was = lane.stalled.take().map(|(fault, _)| fault);
            match came {
                Ok(Search::Whole) => lane.failures = 0,
                Ok(Search::Cut) => put_back(lane),
                Err(fault) => {
                    if let Some(wait) = fault.stalls() {
                        put_back(lane);
                        lane.stalled = Some((fault, now + wait));
                    } else {
                        lane.failures += 1;
                        if lane.failures >= MAX_FAILURES {
                            lane.failures = 0;
                            lane.sweep = None;
                        }
                    }
                    // A route that stays closed is told of once.
                    return (was != Some(fault)).then_some(fault);
                }
            }
            None
        });
        if let Some(fault) = told.flatten() {
            tracing::warn!(indexer_id = id, error = %fault, "an indexer could not be searched");
        }
    }

    // Searches `indexer` for `searchee`, and hands what it finds of its size
    // to the worker.
    pub(super) async fn search(
        &self,
        indexer: &Indexer,
        state: IndexerState,
        searchee: &Searchee,
        stop: &watch::Receiver<bool>,
    ) -> Result<Search, IndexerFault> {
        let id = indexer.id;
        let caps = match state.caps {
            Some((at, caps)) if (0..CAPS_KEPT_SECS).contains(&(self.now() - at)) => caps,
            _ => self.read_caps(indexer).await?,
        };
        if !caps.search {
            return Err(IndexerFault::NoSearch);
        }
        // A name that says nothing is not searched for.
        let Some(query) = search_query(&searchee.name, caps) else {
            return Ok(Search::Whole);
        };
        let url = search_request(&indexer.url, key_of(indexer)?, &indexer.categories, &query)
            .ok_or(IndexerFault::Url)?;
        let body = self
            .answer(id, &url, SEARCH_TIMEOUT, MAX_SEARCH_BYTES)
            .await?;
        let results = blocking(move || parse_results(&body)).await?;
        let results = self.told(id, results).await?;
        let found = results.len();
        let wanted = self.wanted(id, searchee.total, results).await?;
        tracing::debug!(
            indexer_id = id,
            job_id = searchee.job_id.0,
            found,
            wanted = wanted.len(),
            "an indexer was searched for cross-seeds"
        );
        for (key, url) in wanted {
            if *stop.borrow() {
                return Ok(Search::Cut);
            }
            let now = self.now();
            let begun = self
                .ask(move |db| {
                    // Nothing is written of one removed since.
                    if db.cross_seed_indexer(id)?.is_none() {
                        return Ok(None);
                    }
                    db.begin_snatch(key, now).map(|was| Some(was.is_none()))
                })
                .await?;
            match begun {
                None => return Err(IndexerFault::Gone),
                Some(false) => continue,
                Some(true) => {}
            }
            let fetched = self
                .answer(id, &url, FETCH_TIMEOUT, MAX_TORRENT_FILE_BYTES as u64)
                .await;
            let fault = fetched.as_ref().err().copied();
            let kept = self
                .keep_fetched(
                    key,
                    fetched.map_err(|fault| match fault {
                        IndexerFault::TooLarge => BodyFailure::TooLarge(BodyError::TooLarge {
                            limit: MAX_TORRENT_FILE_BYTES as u64,
                        }),
                        fault => BodyFailure::Fetch(fault.to_string()),
                    }),
                )
                .await;
            if kept.is_ok() {
                self.hand_over(now);
            }
            if let Some(fault) = fault.filter(|fault| fault.stalls().is_some()) {
                return Err(fault);
            }
        }
        Ok(Search::Whole)
    }

    // The results worth fetching: each a .torrent of about `total` bytes,
    // not held here, and not asked for before, or to be asked for again.
    async fn wanted(
        &self,
        id: u32,
        total: u64,
        results: Vec<SearchItem>,
    ) -> Result<Vec<(SnatchKey, Url)>, IndexerFault> {
        let now = self.now();
        Ok(self
            .ask(move |db| {
                let mut seen = HashSet::new();
                let mut alike: Vec<_> = results
                    .iter()
                    .filter_map(|result| {
                        let (url, size) = fetchable(&result.item).ok()?;
                        let url = Url::parse(url).ok()?;
                        let guid = guid_hash(&result.item.item_id);
                        (is_about(total, size) && seen.insert(guid))
                            .then_some((guid, result.v1, url))
                    })
                    .collect();
                let hashes: Vec<_> = alike.iter().filter_map(|(_, v1, _)| *v1).collect();
                let held = db.held_v1_hashes(&hashes)?;
                alike.retain(|(_, v1, _)| v1.is_none_or(|v1| !held.contains(&v1)));
                let guids: Vec<_> = alike.iter().map(|(guid, ..)| *guid).collect();
                let rows = db.snatches_of(CrossSeedOrigin::Indexer, id, &guids)?;
                Ok(alike
                    .into_iter()
                    .filter(|(guid, ..)| {
                        rows.get(guid)
                            .is_none_or(|was| turn_of_seen(was, now).is_none())
                    })
                    .take(MAX_FETCHES)
                    .map(|(guid_hash, _, url)| {
                        let key = SnatchKey {
                            origin: CrossSeedOrigin::Indexer,
                            origin_id: id,
                            guid_hash,
                        };
                        (key, url)
                    })
                    .collect())
            })
            .await?)
    }

    /// Asks indexer `id` what it answers, on the cross-seed search route,
    /// and keeps it.
    pub async fn test_indexer(&self, id: u32) -> Result<IndexerCaps, IndexerFault> {
        let indexer = self
            .ask(move |db| db.cross_seed_indexer(id))
            .await?
            .ok_or(IndexerFault::Gone)?;
        let state = self.indexer_state(id).await?;
        if let Some(until) = state.snoozed_until.filter(|until| *until > self.now()) {
            return Err(IndexerFault::Snoozed(until));
        }
        let caps = self.read_caps(&indexer).await?;
        if !caps.search {
            return Err(IndexerFault::NoSearch);
        }
        Ok(caps)
    }

    async fn indexer_state(&self, id: u32) -> Result<IndexerState, IndexerFault> {
        Ok(self.ask(move |db| db.cross_seed_indexer_state(id)).await?)
    }

    async fn read_caps(&self, indexer: &Indexer) -> Result<IndexerCaps, IndexerFault> {
        let id = indexer.id;
        let url = caps_request(&indexer.url, key_of(indexer)?).ok_or(IndexerFault::Url)?;
        let body = self.answer(id, &url, FETCH_TIMEOUT, MAX_CAPS_BYTES).await?;
        let caps = blocking(move || parse_caps(&body)).await?;
        let caps = self.told(id, caps).await?;
        let now = self.now();
        self.ask(move |db| db.keep_cross_seed_caps(id, caps, now))
            .await?;
        Ok(caps)
    }

    // What `url` answers, asked on the cross-seed search route and no other.
    async fn answer(
        &self,
        id: u32,
        url: &Url,
        timeout: Duration,
        most: u64,
    ) -> Result<Vec<u8>, IndexerFault> {
        let runtime = self
            .inner
            .handle
            .proxy_runtime()
            .ok_or(IndexerFault::NoRoute)?;
        let options = FetchOptions {
            label: "cross-seed search",
            timeout,
            redirects: super::service::MAX_RSS_REDIRECTS,
            user_agent: "weaver-rss/0.1",
            https_only: false,
            allow_private_network: self.inner.security.rss_allow_private_network,
        };
        let response = routed_fetch(
            &runtime,
            Consumer::CrossSeedSearch,
            url,
            &options,
            |request, _, _| request,
        )
        .await
        .map_err(|failure| IndexerFault::from(failure.kind))?;
        let status = response.status();
        if !status.is_success() {
            let now = self.now();
            let asked = retry_after(&response, now);
            if status == StatusCode::TOO_MANY_REQUESTS || asked.is_some() {
                self.snooze(id, now + asked.unwrap_or(SNOOZE_SECS)).await?;
                return Err(IndexerFault::RateLimited);
            }
            return Err(match status {
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => IndexerFault::Unauthorized,
                status => IndexerFault::Status(status.as_u16()),
            });
        }
        read_bounded_body(response, most)
            .await
            .map_err(|error| match error {
                BodyError::TooLarge { .. } => IndexerFault::TooLarge,
                BodyError::Broken => IndexerFault::Connection,
            })
    }

    // What an answer's text came to: one that says too much was asked of the
    // indexer snoozes it, as its HTTP status would.
    async fn told<T>(&self, id: u32, read: Result<T, AnswerFault>) -> Result<T, IndexerFault> {
        if matches!(read, Err(AnswerFault::RateLimited)) {
            self.snooze(id, self.now() + SNOOZE_SECS).await?;
        }
        Ok(read?)
    }

    async fn snooze(&self, id: u32, until: i64) -> Result<(), IndexerFault> {
        Ok(self
            .ask(move |db: &Database| db.snooze_cross_seed_indexer(id, until))
            .await?)
    }
}

fn key_of(indexer: &Indexer) -> Result<Option<&str>, IndexerFault> {
    match &indexer.api_key {
        ApiKey::None => Ok(None),
        ApiKey::Open(key) => Ok(Some(key)),
        ApiKey::Sealed => Err(IndexerFault::KeySealed),
    }
}

fn secs(secs: i64) -> Duration {
    Duration::from_secs(u64::try_from(secs).unwrap_or(0))
}

// Reads an answer off the runtime: it may be of many megabytes.
async fn blocking<T: Send + 'static>(
    read: impl FnOnce() -> T + Send + 'static,
) -> Result<T, IndexerFault> {
    tokio::task::spawn_blocking(read)
        .await
        .map_err(|_| IndexerFault::Malformed)
}

// Ends when `watched` is rung; never for none, or one that can ring no more.
async fn rung(watched: &mut Option<watch::Receiver<bool>>) {
    if let Some(receiver) = watched
        && receiver.changed().await.is_ok()
    {
        return;
    }
    *watched = None;
    std::future::pending().await
}

// The next torrent whose download ended. Those lost by falling behind are a
// sweep's to find.
async fn ended(finished: &mut Option<broadcast::Receiver<FinishedTorrent>>) -> JobId {
    while let Some(receiver) = finished {
        match receiver.recv().await {
            Ok(torrent) => return torrent.job_id,
            Err(broadcast::error::RecvError::Lagged(_)) => {}
            Err(broadcast::error::RecvError::Closed) => *finished = None,
        }
    }
    std::future::pending().await
}
