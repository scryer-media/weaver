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

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use reqwest::{StatusCode, Url};
use tokio::sync::{Notify, broadcast, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

use super::matching::{BodyFailure, FetchFault, fetchable, turn_of_seen};
use super::service::RssService;

use crate::ingest::busy_host::{BusyHost, Host, MAX_SNOOZE_SECS, SNOOZE_SECS, asked_to_wait};
use crate::jobs::JobId;
use crate::jobs::class::{ClassIntake, FinishedTorrent, Route};
use crate::jobs::model::Protocol;
use crate::proxies::{
    BodyError, Consumer, FetchFailureKind, FetchOptions, read_bounded_body, routed_fetch,
};
use crate::rss::persistence::guid_hash;
use crate::rss::torznab::{
    AnswerFault, SearchItem, caps_request, parse_caps, parse_results, search_request, search_words,
};
use crate::torrents::file_index::is_about;
use crate::torrents::indexers::{
    ApiKey, AskedIndexer, CrossSeedIndexers, Indexer, IndexerCaps, IndexerState, SearchAgain,
    SearchedPlace, Searchee,
};
use crate::torrents::model::CrossSeedOrigin;
use crate::torrents::snatches::{
    BegunSnatch, CrossSeedSnatches, MAX_TORRENT_FILE_BYTES, SnatchKey,
};
use crate::{Database, StateError};

const DAY_SECS: i64 = 24 * 60 * 60;
/// Between two requests to one indexer, whatever they are for.
pub(super) const SEARCH_SPACING_SECS: i64 = 30;
/// The most torrents one sweep searches for.
pub(super) const SWEEP_SEARCHEES: usize = 400;
/// Between the starts of two sweeps.
pub(super) const SWEEP_EVERY_SECS: i64 = DAY_SECS;
/// How long a torrent searched for is not searched for again.
pub(super) const SEARCH_AGAIN_SECS: i64 = 3 * DAY_SECS;
/// How long after its first search a torrent is searched for.
pub(super) const SEARCHED_FOR_SECS: i64 = 14 * DAY_SECS;
/// The most hosts asked too much remembered: past it the one that ends first goes.
pub(super) const MOST_BUSY: usize = 256;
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
    /// Its answer could not be gone through: that ended in a fault of
    /// Weaver's own.
    Unread,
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
            Self::Unread => "its answer could not be gone through",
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
            | Self::Unread
            | Self::Refused
            | Self::NoSearch => None,
        }
    }

    // Whether, as what came of a search, it is of what was searched for: the
    // indexer answered, and would the same again.
    const fn is_of_the_search(self) -> bool {
        match self {
            Self::Status(_)
            | Self::TooLarge
            | Self::TooMany
            | Self::Malformed
            | Self::Unread
            | Self::Refused => true,
            Self::Gone
            | Self::KeySealed
            | Self::Snoozed(_)
            | Self::RateLimited
            | Self::NoRoute
            | Self::RoutesChanging
            | Self::Resolve
            | Self::AddressRefused
            | Self::Tls
            | Self::TimedOut
            | Self::Connection
            | Self::Url
            | Self::Unauthorized
            | Self::NoSearch
            | Self::Store => false,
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

// Why a request got no answer to go by.
struct Unanswered {
    fault: IndexerFault,
    request: Request,
    // Whether it was sent on, and is what another host said.
    elsewhere: bool,
}

// What a request with no answer to go by comes to.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Request {
    // It never left: it counts as none.
    Unsent,
    // It may have been sent: it counts.
    Made,
    // A host other than the indexer's own was asked for a .torrent, and is to
    // be left alone for now: it counts as none, and is made again.
    PutOff,
}

impl From<IndexerFault> for Unanswered {
    fn from(fault: IndexerFault) -> Self {
        Self {
            fault,
            request: Request::Made,
            elsewhere: false,
        }
    }
}

impl From<StateError> for Unanswered {
    fn from(error: StateError) -> Self {
        IndexerFault::from(error).into()
    }
}

impl From<Unanswered> for IndexerFault {
    fn from(unanswered: Unanswered) -> Self {
        unanswered.fault
    }
}

// What a request was answered, and whether it was sent on to a host that is
// not the indexer's.
struct Told {
    body: Vec<u8>,
    elsewhere: bool,
}

// What a request to an indexer is for.
#[derive(Clone, Copy)]
enum For {
    Caps,
    Search,
    Torrent,
}

impl For {
    const fn timeout(self) -> Duration {
        match self {
            Self::Search => SEARCH_TIMEOUT,
            Self::Caps | Self::Torrent => FETCH_TIMEOUT,
        }
    }

    // The most bytes of an answer.
    const fn most(self) -> u64 {
        match self {
            Self::Caps => MAX_CAPS_BYTES,
            Self::Search => MAX_SEARCH_BYTES,
            Self::Torrent => MAX_TORRENT_FILE_BYTES as u64,
        }
    }

    // Whether `url` is `indexer`'s own to answer. A .torrent is one's at its
    // port too: another there is asked, and held, apart from it.
    fn is_own(self, indexer: &Indexer, url: &Url) -> bool {
        match self {
            Self::Caps | Self::Search => url.host_str() == host_of(indexer).as_deref(),
            Self::Torrent => {
                Url::parse(&indexer.url).is_ok_and(|own| Host::of(&own) == Host::of(url))
            }
        }
    }
}

// What became of a result, or of all a search found, with no fault that ends
// the search.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Came {
    Over,
    // A host is to be left alone, and was not asked or said so itself: the
    // torrent is searched for again to find what it has.
    ForLater,
}

impl Came {
    // This, and then `next`.
    const fn and(self, next: Self) -> Self {
        match (self, next) {
            (Self::Over, Self::Over) => Self::Over,
            (Self::ForLater, _) | (_, Self::ForLater) => Self::ForLater,
        }
    }
}

// What a search found: what is left to be fetched from the indexer itself,
// and what became of the rest.
pub(super) struct Found {
    pub(super) left: VecDeque<Wanted>,
    came: Came,
}

// How a search ended that found nothing out: `answered` when the search
// itself was put to the indexer and `fault` is what came of it.
pub(super) struct Failed {
    pub(super) fault: IndexerFault,
    answered: bool,
}

impl From<IndexerFault> for Failed {
    fn from(fault: IndexerFault) -> Self {
        Self {
            fault,
            answered: false,
        }
    }
}

// What the searches go by.
pub(super) struct Searching {
    // Rung when an indexer, the setting or the route changed.
    changed: watch::Sender<()>,
    lanes: std::sync::Mutex<BTreeMap<u32, Lane>>,
    // When each indexer may next be asked anything, for one asked lately.
    gates: std::sync::Mutex<BTreeMap<u32, i64>>,
    // The hosts that said, asked for a .torrent, that too much was asked of
    // them, and until when nobody asks them for one: no search, feed or
    // announce. An indexer's own, asked for its results, is not among them:
    // its snooze says as much of it alone. Time that only goes on: a clock
    // set back holds none longer.
    busy: std::sync::Mutex<HashMap<Host, Instant>>,
    // Held while an indexer is tried out: one at a time.
    testing: tokio::sync::Mutex<()>,
}

impl Searching {
    pub(super) fn new() -> Self {
        Self {
            changed: watch::Sender::new(()),
            lanes: std::sync::Mutex::default(),
            gates: std::sync::Mutex::default(),
            busy: std::sync::Mutex::default(),
            testing: tokio::sync::Mutex::new(()),
        }
    }

    // Takes the next request to indexer `id`, when one may be made now: it is
    // looked at and taken as one, so of two that ask one has it.
    fn take_gate(&self, id: u32, now: i64) -> Gate {
        let mut gates = self.gates.lock().unwrap_or_else(PoisonError::into_inner);
        gates.retain(|_, at| *at > now);
        // One later than the time between two is of a clock since set back.
        let next = now + SEARCH_SPACING_SECS;
        match gates.get_mut(&id) {
            Some(at) => {
                *at = (*at).min(next);
                Gate::Closed { until: *at }
            }
            None => {
                gates.insert(id, next);
                Gate::Taken { until: next }
            }
        }
    }

    // Whether the operator tries an indexer out: that goes before a search.
    fn tests(&self) -> bool {
        self.testing.try_lock().is_err()
    }

    // Indexer `id` is asked nothing before `until`.
    fn close_gate(&self, id: u32, until: i64) {
        let mut gates = self.gates.lock().unwrap_or_else(PoisonError::into_inner);
        let at = gates.entry(id).or_insert(until);
        *at = (*at).max(until);
    }

    // Gives back a request that was not made, taken until `until`.
    fn open_gate(&self, id: u32, until: i64) {
        let mut gates = self.gates.lock().unwrap_or_else(PoisonError::into_inner);
        if gates.get(&id) == Some(&until) {
            gates.remove(&id);
        }
    }

    // `host` is asked for no .torrent before `until`.
    pub(super) fn note_busy(&self, host: Host, until: Instant) {
        let mut busy = self.busy.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        busy.retain(|_, until| *until > now);
        if let Some(was) = busy.get_mut(&host) {
            *was = until.max(*was);
            return;
        }
        if busy.len() >= MOST_BUSY {
            let first = busy.iter().min_by_key(|(_, until)| **until);
            if let Some(first) = first.map(|(host, _)| host.clone()) {
                busy.remove(&first);
            }
        }
        busy.insert(host, until);
    }

    // For how many seconds more `host` is asked for no .torrent; None when
    // it may be asked.
    pub(super) fn busy_for(&self, host: &Host) -> Option<i64> {
        let busy = self.busy.lock().unwrap_or_else(PoisonError::into_inner);
        let left = busy.get(host)?.checked_duration_since(Instant::now())?;
        let secs = left.as_secs() + u64::from(left.subsec_nanos() > 0);
        i64::try_from(secs).ok().filter(|secs| *secs > 0)
    }

    fn lanes(&self) -> std::sync::MutexGuard<'_, BTreeMap<u32, Lane>> {
        self.lanes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Runs `with` on the lane of indexer `id`; nothing for one with none.
    fn lane<R>(&self, id: u32, with: impl FnOnce(&mut Lane) -> R) -> Option<R> {
        self.lanes().get_mut(&id).map(with)
    }
}

// Whether a request to an indexer may be made now.
#[derive(Clone, Copy)]
enum Gate {
    // It may, by who has this: no other before `until`.
    Taken { until: i64 },
    // Not before `until`.
    Closed { until: i64 },
}

// The turn to ask an indexer something. It ends with this, however that comes
// about: nothing else is asked for a while when a request may have left, and
// else the next that asks has it.
pub(super) struct Turn<'a> {
    service: &'a RssService,
    id: u32,
    until: i64,
    // Whether a request was made, and whether one may have left.
    tried: bool,
    left: bool,
}

impl<'a> Turn<'a> {
    // The one to ask indexer `id`, taken until `until`.
    pub(super) const fn new(service: &'a RssService, id: u32, until: i64) -> Self {
        Self {
            service,
            id,
            until,
            tried: false,
            left: false,
        }
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let searching = &self.service.inner.searching;
        if self.left {
            searching.close_gate(self.id, self.service.now() + SEARCH_SPACING_SECS);
        } else {
            searching.open_gate(self.id, self.until);
        }
    }
}

// The searches of one indexer: one after another, never two at once.
#[derive(Default)]
struct Lane {
    // The address and key it goes by.
    asked: Option<AskedIndexer>,
    // Torrents whose download ended, searched for before a sweep's.
    finished: VecDeque<JobId>,
    rung: Arc<Notify>,
    // The search whose results are not all fetched yet.
    under: Option<Under>,
    sweep: Option<Sweep>,
    // Searches that failed in a row.
    failures: u32,
    // Why no search can be made, and when one is tried again.
    stalled: Option<(IndexerFault, i64)>,
}

// A search that was answered, and the results still to fetch from the
// indexer itself. Its links are held here and nowhere else: a restart
// searches again.
struct Under {
    searchee: Searchee,
    from: Of,
    left: VecDeque<Wanted>,
    came: Came,
}

// A result worth fetching.
pub(super) type Wanted = ([u8; 32], Url);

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

impl Lane {
    // `searchee` is searched for again before any other of its kind.
    fn put_back(&mut self, searchee: Searchee, from: Of) {
        match from {
            Of::Finished => {
                if !self.finished.contains(&searchee.job_id) {
                    self.finished.push_front(searchee.job_id);
                }
            }
            Of::Sweep => {
                if let Some(sweep) = &mut self.sweep {
                    sweep.left += 1;
                    sweep.page.push_front(searchee);
                }
            }
        }
    }
}

/// What a lane's turn came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Step {
    /// The next is looked at at once: the indexer was asked something,
    /// whatever came of it, or there was nothing to ask it.
    Asked,
    /// There is nothing to do before this time; None for not before something
    /// changes.
    Wait(Option<i64>),
}

const fn again(now: i64) -> SearchAgain {
    SearchAgain {
        last_by: now - SEARCH_AGAIN_SECS,
        first_from: now - SEARCHED_FOR_SECS,
    }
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

    pub(super) fn torrent_intake<R>(
        &self,
        ask: impl FnOnce(&dyn ClassIntake) -> Option<R>,
    ) -> Option<R> {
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
        let now = self.now();
        let searching = &self.inner.searching;
        let mut lanes = searching.lanes();
        let ids: HashSet<_> = kept.iter().map(|(indexer, _)| indexer.id).collect();
        lanes.retain(|id, _| ids.contains(id));
        Ok(kept
            .into_iter()
            .map(|(indexer, last)| {
                let lane = lanes.entry(indexer.id).or_insert_with(|| {
                    // One searched just before a restart. A time to come is
                    // of a clock since set back.
                    if let Some(last) = last {
                        searching.close_gate(indexer.id, last.min(now) + SEARCH_SPACING_SECS);
                    }
                    Lane::default()
                });
                lane.stalled = None;
                // What was found where it is asked no more is not fetched.
                if lane.asked.replace(indexer.asked()) != Some(indexer.asked())
                    && let Some(under) = lane.under.take()
                {
                    lane.put_back(under.searchee, under.from);
                }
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
                Ok(Step::Asked) => continue,
                Ok(Step::Wait(until)) => until,
                // What it panicked with may name what was asked: not told.
                Err(_) => {
                    tracing::error!(indexer_id = id, "a cross-seed search did not finish");
                    Some(self.now() + SEARCH_SPACING_SECS)
                }
            };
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

    // Asks `indexer` the next thing it is to be asked, when it may be now.
    pub(super) async fn lane_step(&self, indexer: &Indexer, stop: &watch::Receiver<bool>) -> Step {
        if !self.torrents_take_new() {
            return Step::Wait(None);
        }
        let searching = &self.inner.searching;
        let (id, now) = (indexer.id, self.now());
        if searching.tests() {
            return Step::Wait(Some(now + SEARCH_SPACING_SECS));
        }
        // Taken before anything is read.
        let turn = self.take_turn(id, now);
        self.step_with(indexer, stop, now, turn).await
    }

    // The turn to ask indexer `id` something, or until when there is none.
    fn take_turn(&self, id: u32, now: i64) -> Result<Turn<'_>, i64> {
        match self.inner.searching.take_gate(id, now) {
            Gate::Taken { until } => Ok(Turn::new(self, id, until)),
            Gate::Closed { until } => Err(until),
        }
    }

    async fn step_with(
        &self,
        indexer: &Indexer,
        stop: &watch::Receiver<bool>,
        now: i64,
        turn: Result<Turn<'_>, i64>,
    ) -> Step {
        let id = indexer.id;
        let read = async {
            let state = self.indexer_state(id).await?;
            let snoozed = self.snoozed(indexer, &state, now).await?;
            Ok::<_, IndexerFault>((state, snoozed))
        };
        let Ok((state, snoozed_until)) = read.await else {
            return Step::Wait(Some(now + STORE_WAIT_SECS));
        };
        let sweep_at = state
            .swept_at
            // One in the future is of a clock since set back: the sweep is
            // due, and says when it began anew.
            .filter(|at| *at <= now)
            .map_or(now, |at| at + SWEEP_EVERY_SECS);
        let searching = &self.inner.searching;
        let closed_until = turn.as_ref().err().copied();
        let ready = searching.lane(id, |lane| {
            if let Some((_, until)) = &mut lane.stalled {
                *until = (*until).min(now + NO_ROUTE_WAIT_SECS);
            }
            let stalled = lane.stalled.map(|(_, until)| until);
            let ready = [closed_until, stalled, snoozed_until];
            let ready = ready.into_iter().flatten().max().unwrap_or(now);
            let waits = !lane.finished.is_empty() || lane.sweep.is_some() || lane.under.is_some();
            (ready, waits)
        });
        let Some((ready, waits)) = ready else {
            return Step::Wait(None);
        };
        if now < ready {
            return Step::Wait(Some(if waits { ready } else { ready.max(sweep_at) }));
        }
        let mut turn = match turn {
            Ok(turn) => turn,
            Err(until) => return Step::Wait(Some(until)),
        };
        if let Some(under) = searching.lane(id, |lane| lane.under.take()).flatten() {
            let failed = self.fetch_next(indexer, under, &mut turn).await;
            return self.stepped(&turn, failed);
        }
        let (searchee, from) = match self.next_searchee(indexer, now, sweep_at).await {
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
        let caps = match state.caps {
            Some((at, caps)) if (0..CAPS_KEPT_SECS).contains(&(now - at)) => caps,
            // What it answers is a request of its own: the search is the next.
            _ => {
                let failed = match self.read_caps(indexer, &mut turn).await {
                    Ok(_) => {
                        searching.lane(id, |lane| lane.put_back(searchee, from));
                        false
                    }
                    Err(unanswered) => {
                        let failed = Failed::from(unanswered.fault);
                        self.settle(indexer, searchee, from, Err(failed)).await
                    }
                };
                return self.stepped(&turn, failed);
            }
        };
        let came = self.search(indexer, caps, &searchee, stop, &mut turn).await;
        let failed = match came {
            Ok(Found { left, came }) if !left.is_empty() => {
                let under = Under {
                    searchee,
                    from,
                    left,
                    came,
                };
                searching.lane(id, |lane| lane.under = Some(under));
                false
            }
            came => {
                let came = came.map(|found| found.came);
                self.settle(indexer, searchee, from, came).await
            }
        };
        self.stepped(&turn, failed)
    }

    // What a step came to. One that failed, or whose request did not leave,
    // has given its turn back, and is not followed at once by the next: that
    // may well end the same way.
    fn stepped(&self, turn: &Turn<'_>, failed: bool) -> Step {
        if turn.left || !(failed || turn.tried) {
            Step::Asked
        } else {
            Step::Wait(Some(self.now() + SEARCH_SPACING_SECS))
        }
    }

    // Fetches the next result of a search from the indexer itself. The
    // search is over with the last. Whether it failed.
    async fn fetch_next(&self, indexer: &Indexer, mut under: Under, turn: &mut Turn<'_>) -> bool {
        let searching = &self.inner.searching;
        let came = match under.left.pop_front() {
            Some(wanted) => self.fetch_result(indexer, wanted, turn).await,
            None => Ok(Came::Over),
        };
        let came = came.map(|came| under.came.and(came));
        if let Ok(came) = came
            && !under.left.is_empty()
        {
            under.came = came;
            searching.lane(indexer.id, |lane| lane.under = Some(under));
            return false;
        }
        let came = came.map_err(Failed::from);
        self.settle(indexer, under.searchee, under.from, came).await
    }

    // Until when `indexer` asked not to be asked anything, once that is past
    // what it may ask for: such a time is of a clock since set back, and is
    // written anew.
    async fn snoozed(
        &self,
        indexer: &Indexer,
        state: &IndexerState,
        now: i64,
    ) -> Result<Option<i64>, IndexerFault> {
        let most = now + MAX_SNOOZE_SECS;
        match state.snoozed_until {
            Some(until) if until > most => {
                self.snooze(indexer, most).await?;
                Ok(Some(most))
            }
            until => Ok(until),
        }
    }

    // The next torrent to search for on indexer `id`: one whose download
    // ended, then one of the sweep, which begins once it is due.
    async fn next_searchee(
        &self,
        indexer: &Indexer,
        now: i64,
        sweep_at: i64,
    ) -> Result<Option<(Searchee, Of)>, IndexerFault> {
        let (id, asked) = (indexer.id, indexer.asked());
        let searching = &self.inner.searching;
        while let Some(job_id) = searching
            .lane(id, |lane| lane.finished.front().copied())
            .flatten()
        {
            // Taken off once it is read: a read that fails loses none.
            let searchee = self.searchee(id, job_id, now).await?;
            searching.lane(id, |lane| lane.finished.pop_front());
            if let Some(searchee) = searchee {
                return Ok(Some((searchee, Of::Finished)));
            }
        }
        if searching.lane(id, |lane| lane.sweep.is_none()) == Some(true) {
            if now < sweep_at {
                return Ok(None);
            }
            self.ask(move |db| db.begin_cross_seed_sweep(asked, now))
                .await?;
            searching.lane(id, |lane| {
                lane.failures = 0;
                lane.sweep = Some(Sweep {
                    left: SWEEP_SEARCHEES,
                    phase: Phase::Never(None),
                    page: VecDeque::new(),
                });
            });
        }
        loop {
            let next = searching.lane(id, |lane| {
                let sweep = lane.sweep.as_mut()?;
                if sweep.left == 0 {
                    return None;
                }
                Some((sweep.page.front().map(|next| next.job_id), sweep.phase))
            });
            match next.flatten() {
                Some((Some(job_id), _)) => {
                    // The page may be hours old.
                    let searchee = self.searchee(id, job_id, now).await?;
                    searching.lane(id, |lane| {
                        if let Some(sweep) = &mut lane.sweep {
                            sweep.page.pop_front();
                            sweep.left -= usize::from(searchee.is_some());
                        }
                    });
                    if let Some(searchee) = searchee {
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

    // Notes what came of a search. One an indexer answered is of record,
    // whatever it said; one it was not the indexer's to answer, or that left
    // a result for later, is made again.
    // Whether it failed.
    async fn settle(
        &self,
        indexer: &Indexer,
        searchee: Searchee,
        from: Of,
        came: Result<Came, Failed>,
    ) -> bool {
        let (id, asked) = (indexer.id, indexer.asked());
        let now = self.now();
        let job_id = searchee.job_id;
        let noted = match &came {
            Ok(Came::Over) => true,
            Ok(Came::ForLater) => false,
            Err(failed) => failed.answered && failed.fault.is_of_the_search(),
        };
        let mut came = came.map_err(|failed| failed.fault);
        if noted
            && let Err(error) = self
                .ask(move |db| db.note_cross_seed_search(asked, job_id, now))
                .await
        {
            came = Err(error.into());
        }
        let failed = came.is_err();
        let told = self.inner.searching.lane(id, |lane| {
            let was = lane.stalled.take().map(|(fault, _)| fault);
            let fault = match came {
                Ok(Came::Over | Came::ForLater) => {
                    lane.failures = 0;
                    return None;
                }
                // Edited since, or gone: its next lane goes on with it.
                Err(IndexerFault::Gone) => {
                    lane.put_back(searchee, from);
                    return None;
                }
                Err(fault) => fault,
            };
            if let Some(wait) = fault.stalls() {
                lane.put_back(searchee, from);
                lane.stalled = Some((fault, now + wait));
            } else {
                lane.failures += 1;
                if lane.failures >= MAX_FAILURES {
                    lane.failures = 0;
                    lane.sweep = None;
                }
            }
            // A route that stays closed is told of once.
            (was != Some(fault)).then_some(fault)
        });
        if let Some(fault) = told.flatten() {
            tracing::warn!(indexer_id = id, error = %fault, "an indexer could not be searched");
        }
        failed
    }

    // Searches `indexer` for `searchee`, and hands what it finds of its size
    // to the worker. What is to be fetched from the indexer itself is left to
    // the caller: each is one more request to it.
    pub(super) async fn search(
        &self,
        indexer: &Indexer,
        caps: IndexerCaps,
        searchee: &Searchee,
        stop: &watch::Receiver<bool>,
        turn: &mut Turn<'_>,
    ) -> Result<Found, Failed> {
        let id = indexer.id;
        if !caps.search {
            return Err(IndexerFault::NoSearch.into());
        }
        // A name that says nothing is not searched for.
        let Some(words) = search_words(&searchee.name) else {
            return Ok(Found {
                left: VecDeque::new(),
                came: Came::Over,
            });
        };
        let url = search_request(&indexer.url, key_of(indexer)?, &indexer.categories, &words)
            .ok_or(IndexerFault::Url)?;
        let Told { body, elsewhere } = self
            .answer(indexer, &url, For::Search, turn)
            .await
            .map_err(|unanswered| Failed {
                fault: unanswered.fault,
                answered: !unanswered.elsewhere,
            })?;
        // A fault of another host's answer says nothing of the indexer.
        let answered = |fault| Failed {
            fault,
            answered: !elsewhere,
        };
        let results = blocking(move || parse_results(&body))
            .await
            .map_err(answered)?;
        let results = self
            .told(indexer, elsewhere, results)
            .await
            .map_err(answered)?;
        let found = results.len();
        let wanted = self.wanted(id, searchee.total, results).await?;
        tracing::debug!(
            indexer_id = id,
            job_id = searchee.job_id.0,
            found,
            wanted = wanted.len(),
            "an indexer was searched for cross-seeds"
        );
        let own = host_of(indexer);
        let (mut left, others): (VecDeque<_>, VecDeque<_>) = wanted
            .into_iter()
            .partition(|(_, url)| url.host_str() == own.as_deref());
        let mut came = Came::Over;
        for wanted in others {
            if *stop.borrow() {
                left.push_back(wanted);
                continue;
            }
            came = came.and(self.fetch_result(indexer, wanted, turn).await?);
        }
        Ok(Found { left, came })
    }

    // Fetches a result of `indexer`, once, and hands it to the worker. An
    // error is one that ends the search: whatever else is wrong with a result
    // is that result's own.
    async fn fetch_result(
        &self,
        indexer: &Indexer,
        (guid_hash, url): Wanted,
        turn: &mut Turn<'_>,
    ) -> Result<Came, IndexerFault> {
        if !For::Torrent.is_own(indexer, &url) && self.link_busy_for(&url).is_some() {
            return Ok(Came::ForLater);
        }
        let asked = indexer.asked();
        let now = self.now();
        let begun = self
            .ask(move |db| db.begin_indexer_snatch(asked, guid_hash, now))
            .await?;
        match begun {
            BegunSnatch::Begun => {}
            BegunSnatch::Not => return Ok(Came::Over),
            BegunSnatch::Changed => return Err(IndexerFault::Gone),
        }
        let key = SnatchKey {
            origin: CrossSeedOrigin::Indexer,
            origin_id: indexer.id,
            guid_hash,
        };
        let fetched = self
            .answer(indexer, &url, For::Torrent, turn)
            .await
            .map(|told| told.body);
        let unanswered = fetched.as_ref().err();
        let fault = unanswered.map(|unanswered| unanswered.fault);
        let came = match unanswered.map(|unanswered| unanswered.request) {
            Some(Request::PutOff) => Came::ForLater,
            None | Some(Request::Unsent | Request::Made) => Came::Over,
        };
        let fetched = fetched.map_err(|Unanswered { fault, request, .. }| match fault {
            IndexerFault::TooLarge => BodyFailure::TooLarge(BodyError::TooLarge {
                limit: MAX_TORRENT_FILE_BYTES as u64,
            }),
            fault => match request {
                Request::Made => BodyFailure::Failed(FetchFault::Indexer(fault)),
                Request::Unsent | Request::PutOff => {
                    BodyFailure::Unsent(FetchFault::Indexer(fault))
                }
            },
        });
        if self.keep_fetched(key, fetched).await.is_ok() {
            self.hand_over(now);
        }
        match fault.filter(|fault| fault.stalls().is_some()) {
            Some(fault) => Err(fault),
            None => Ok(came),
        }
    }

    // The results worth fetching: each a .torrent of about `total` bytes,
    // not held here, and not asked for before, or to be asked for again.
    async fn wanted(
        &self,
        id: u32,
        total: u64,
        results: Vec<SearchItem>,
    ) -> Result<Vec<Wanted>, IndexerFault> {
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
                    .map(|(guid_hash, _, url)| (guid_hash, url))
                    .collect())
            })
            .await?)
    }

    /// Asks indexer `id` what it answers, on the cross-seed search route,
    /// and keeps it. It waits for its turn, as any request to the indexer.
    pub async fn test_indexer(&self, id: u32) -> Result<IndexerCaps, IndexerFault> {
        let indexer = self
            .ask(move |db| db.cross_seed_indexer(id))
            .await?
            .ok_or(IndexerFault::Gone)?;
        let _one = self.inner.searching.testing.lock().await;
        let mut turn = loop {
            let now = self.now();
            match self.take_turn(id, now) {
                Ok(turn) => break turn,
                Err(until) => tokio::time::sleep(secs(until - now)).await,
            }
        };
        let state = self.indexer_state(id).await?;
        let snoozed = self.snoozed(&indexer, &state, self.now()).await?;
        if let Some(until) = snoozed.filter(|until| *until > self.now()) {
            return Err(IndexerFault::Snoozed(until));
        }
        let caps = self.read_caps(&indexer, &mut turn).await?;
        if !caps.search {
            return Err(IndexerFault::NoSearch);
        }
        Ok(caps)
    }

    async fn indexer_state(&self, id: u32) -> Result<IndexerState, IndexerFault> {
        Ok(self.ask(move |db| db.cross_seed_indexer_state(id)).await?)
    }

    async fn read_caps(
        &self,
        indexer: &Indexer,
        turn: &mut Turn<'_>,
    ) -> Result<IndexerCaps, Unanswered> {
        let url = caps_request(&indexer.url, key_of(indexer)?).ok_or(IndexerFault::Url)?;
        let Told { body, elsewhere } = self.answer(indexer, &url, For::Caps, turn).await?;
        let caps = blocking(move || parse_caps(&body)).await?;
        let caps = self.told(indexer, elsewhere, caps).await?;
        let (asked, now) = (indexer.asked(), self.now());
        self.ask(move |db| db.keep_cross_seed_caps(asked, caps, now))
            .await?;
        Ok(caps)
    }

    // What `url` answers, asked on the cross-seed search route and no other,
    // in `turn`. That too much was asked is of the host that says so and no
    // other: the indexer's own, or one the request was sent on to.
    async fn answer(
        &self,
        indexer: &Indexer,
        url: &Url,
        asked: For,
        turn: &mut Turn<'_>,
    ) -> Result<Told, Unanswered> {
        let unsent = |fault| Unanswered {
            fault,
            request: Request::Unsent,
            elsewhere: false,
        };
        let runtime = self.inner.handle.proxy_runtime();
        let runtime = runtime.ok_or_else(|| unsent(IndexerFault::NoRoute))?;
        let options = FetchOptions {
            label: "cross-seed search",
            timeout: asked.timeout(),
            redirects: super::service::MAX_RSS_REDIRECTS,
            user_agent: "weaver-rss/0.1",
            https_only: false,
            allow_private_network: self.inner.security.rss_allow_private_network,
        };
        // From here on it may leave, whether or not its end is waited for.
        let left_before = std::mem::replace(&mut turn.left, true);
        turn.tried = true;
        let fetched = routed_fetch(
            &runtime,
            Consumer::CrossSeedSearch,
            url,
            &options,
            |request, _, _| request,
        )
        .await;
        let response = match fetched {
            Ok(response) => response,
            Err(failure) if failure.never_left() => {
                turn.left = left_before;
                return Err(unsent(failure.kind.into()));
            }
            Err(failure) => return Err(IndexerFault::from(failure.kind).into()),
        };
        let elsewhere = !asked.is_own(indexer, response.url());
        let failed = |fault| Unanswered {
            fault,
            request: Request::Made,
            elsewhere,
        };
        let status = response.status();
        if !status.is_success() {
            let now = self.now();
            let mut request = Request::Made;
            if let Some(wait) = asked_to_wait(&response, now) {
                if !elsewhere {
                    self.snooze(indexer, now + wait).await?;
                    return Err(IndexerFault::RateLimited.into());
                }
                match asked {
                    For::Torrent => {
                        if let Some(busy) = BusyHost::of(&response, now) {
                            self.host_is_busy(busy);
                            request = Request::PutOff;
                        }
                    }
                    For::Caps | For::Search => {}
                }
            }
            let fault = match status {
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => IndexerFault::Unauthorized,
                status => IndexerFault::Status(status.as_u16()),
            };
            return Err(Unanswered {
                fault,
                request,
                elsewhere,
            });
        }
        match read_bounded_body(response, asked.most()).await {
            Ok(body) => Ok(Told { body, elsewhere }),
            Err(BodyError::TooLarge { .. }) => Err(failed(IndexerFault::TooLarge)),
            Err(BodyError::Broken) => Err(failed(IndexerFault::Connection)),
        }
    }

    // Nobody asks the host for a .torrent for as long as it said.
    pub(super) fn host_is_busy(&self, BusyHost { host, secs: wait }: BusyHost) {
        let until = Instant::now() + secs(wait);
        self.inner.searching.note_busy(host, until);
    }

    // For how many seconds more the host of `link` is asked for no .torrent.
    pub(super) fn link_busy_for(&self, link: &Url) -> Option<i64> {
        self.inner.searching.busy_for(&Host::of(link)?)
    }

    // What an answer's text came to: one that says too much was asked holds
    // off the indexer, as its HTTP status would, when it is the indexer's.
    async fn told<T>(
        &self,
        indexer: &Indexer,
        elsewhere: bool,
        read: Result<T, AnswerFault>,
    ) -> Result<T, IndexerFault> {
        match (read, elsewhere) {
            (Err(AnswerFault::RateLimited), false) => {
                self.snooze(indexer, self.now() + SNOOZE_SECS).await?;
                Err(IndexerFault::RateLimited)
            }
            // Not the indexer's to say: its searches are not held for it.
            (Err(AnswerFault::RateLimited), true) => Err(IndexerFault::Refused),
            (read, _) => Ok(read?),
        }
    }

    async fn snooze(&self, indexer: &Indexer, until: i64) -> Result<(), IndexerFault> {
        let asked = indexer.asked();
        Ok(self
            .ask(move |db: &Database| db.snooze_cross_seed_indexer(asked, until))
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

// The host `indexer` is asked at.
fn host_of(indexer: &Indexer) -> Option<String> {
    Url::parse(&indexer.url).ok()?.host_str().map(str::to_owned)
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
        .map_err(|_| IndexerFault::Unread)
}

// Ends when `watched` is rung; never for none, or one that can ring no more.
pub(super) async fn rung(watched: &mut Option<watch::Receiver<bool>>) {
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

#[cfg(test)]
mod tests {
    use super::*;

    // Of two that ask at once one has the request; given back, the next has
    // it, and what was closed meanwhile stays closed.
    #[test]
    fn a_request_is_taken_by_one() {
        let searching = Searching::new();
        let next = 100 + SEARCH_SPACING_SECS;
        let taken = |id, now| match searching.take_gate(id, now) {
            Gate::Taken { until } => Ok(until),
            Gate::Closed { until } => Err(until),
        };
        assert_eq!(taken(1, 100), Ok(next));
        assert_eq!(taken(1, 100), Err(next));
        assert_eq!(taken(2, 100), Ok(next));
        searching.open_gate(1, next);
        assert_eq!(taken(1, 100), Ok(next));
        searching.close_gate(1, next + 1);
        searching.open_gate(1, next);
        assert_eq!(taken(1, next), Err(next + 1));
        assert_eq!(taken(1, next + 1), Ok(next + 1 + SEARCH_SPACING_SECS));
    }
}
