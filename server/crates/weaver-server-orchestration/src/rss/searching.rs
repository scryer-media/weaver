// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The search sources, asked for cross-seeds of the torrents held here, for
// each once its download ends, and once a day of the torrents and the finished
// Usenet jobs that are due. What a search finds goes where a feed's matched
// items go. Everything is asked on the cross-seed search route.
//
// A request may hold the source's secret in any part of it and names what is
// searched for, and a result's link or guid may hold a passkey: no text here
// carries any of them, nor anything a source or a transport says of one.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use reqwest::{StatusCode, Url};
use tokio::sync::{Notify, broadcast, watch};
use tokio::task::JoinSet;

use super::holding::settled;
use super::matching::{BodyFailure, FetchFault, requestable, turn_of_seen};
use super::owned::owned;
use super::service::RssService;

use crate::jobs::JobId;
use crate::jobs::class::{ClassIntake, FinishedTorrent, Route};
use crate::jobs::model::Protocol;
use crate::proxies::{
    BodyError, Consumer, FetchFailureKind, FetchOptions, read_body, routed_request,
};
use crate::rss::persistence::guid_hash;
use crate::rss::search_feed::{AnswerFault, SaidHash, SearchItem, parse_results};
use crate::rss::search_request::{
    FillFault, RequestTemplate, SearchRequest, headers_hold_key, linked_secrets, search_words,
};
use crate::settings::model::{CrossSeedingRefusal, SearchingRefusal, TorrentConfig};
use crate::torrents::model::{CrossSeedOrigin, CrossSeedSourceKind};
use crate::torrents::search_sources::{
    AskedSource, CrossSeedSearchSources, SearchAgain, SearchFault, SearchParts, SearchSource,
    SearchSourceState, SearchedPlace, Searchee, SourceSecret,
};
use crate::torrents::snatches::{
    BegunSnatch, CrossSeedSnatches, MAX_TORRENT_FILE_BYTES, SnatchKey,
};
use crate::{Database, StateError};
use weaver_server_base::date_text;
use weaver_server_secrets::{PostProcessingSecretsQueries, SecretId, SecretValues};

const DAY_SECS: i64 = 24 * 60 * 60;

/// How often one source is searched, and for what: the same for each, and no
/// setting changes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchTimings {
    pub spacing_secs: u32,
    pub sweep_searchees: u32,
    pub sweep_every_secs: u32,
    pub search_again_days: u32,
    pub searched_for_days: u32,
}

/// Those in force, each named where it is used below.
pub const SEARCH_TIMINGS: SearchTimings = SearchTimings {
    spacing_secs: 30,
    sweep_searchees: 400,
    sweep_every_secs: DAY_SECS as u32,
    search_again_days: 3,
    searched_for_days: 14,
};

/// Between two requests to one source, whatever they are for.
pub(super) const SEARCH_SPACING_SECS: i64 = SEARCH_TIMINGS.spacing_secs as i64;
/// The most one sweep searches for, torrents and Usenet jobs together.
pub(super) const SWEEP_SEARCHEES: usize = SEARCH_TIMINGS.sweep_searchees as usize;
/// Between the starts of two sweeps.
pub(super) const SWEEP_EVERY_SECS: i64 = SEARCH_TIMINGS.sweep_every_secs as i64;
/// How long a torrent searched for is not searched for again.
pub(super) const SEARCH_AGAIN_SECS: i64 = SEARCH_TIMINGS.search_again_days as i64 * DAY_SECS;
/// How long after its first search a torrent is searched for.
pub(super) const SEARCHED_FOR_SECS: i64 = SEARCH_TIMINGS.searched_for_days as i64 * DAY_SECS;
/// How long a source that says it was asked too much, and not for how long,
/// is not asked anything.
pub(super) const SNOOZE_SECS: i64 = 60 * 60;
/// The longest it is not, whatever it says.
pub(super) const MAX_SNOOZE_SECS: i64 = 30 * DAY_SECS;
const SEARCH_TIMEOUT: Duration = Duration::from_secs(2 * 60);
const FETCH_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_SEARCH_BYTES: u64 = 16 * 1024 * 1024;
/// What a source is searched for when it is tried out.
pub(super) const TEST_WORDS: &str = "test";
/// The most .torrent files one search fetches.
pub(super) const MAX_FETCHES: usize = 20;
/// Searches in a row that fail before a sweep of a source ends.
const MAX_FAILURES: u32 = 3;
/// How long a search waits for a route that is closed or down.
const NO_ROUTE_WAIT_SECS: i64 = 15 * 60;
/// The same for one that is being changed.
const ROUTE_CHANGE_WAIT_SECS: i64 = 30;
/// How long a search waits for a store that does not answer.
const STORE_WAIT_SECS: i64 = 60;
// Rows of torrents to search for that one read takes.
const PAGE: usize = 50;
// Ended downloads held for one source; a sweep finds the others.
const FINISHED_HELD: usize = 1024;

/// What came of asking that the sources be searched now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchNow {
    /// This build has no cross-seeding, or no search sources.
    NotInBuild,
    /// Cross-seeding is off.
    CrossSeedingOff,
    /// The next sweep of the sources begins, or one is under way.
    Started,
    /// Searching is off.
    Off,
    /// Torrents take no new ones.
    TorrentsOff,
    /// No source is enabled.
    NoSource,
    /// The job asked for is none that is searched for.
    NotSearchedFor,
    /// It was searched for lately, or for long enough, on every source.
    NotDue,
}

/// Why a source gave no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchSourceFault {
    /// Cross-seeding is off, or this build has none, or no search sources:
    /// nothing was asked.
    MayNot(SearchingRefusal),
    /// There is none of that id.
    Gone,
    /// Its stored secret, or a named one it links, does not open.
    SecretSealed,
    /// Its request holds a secret, and none is stored, or links a named one
    /// that is gone.
    SecretMissing,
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
    /// Its request, or an address it redirects to, is not one to make.
    Url,
    /// It, or an address it redirects to, is an I2P host, and the route
    /// does not end at an I2P proxy.
    I2pHostOffI2p,
    /// The route ends at an I2P proxy, and it, or an address it redirects
    /// to, is no I2P host.
    OtherHostOnI2p,
    /// It, or an address it redirects to, is an I2P host asked over https.
    HttpsOnI2p,
    /// The secret is wrong, or may not do this.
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
    /// The store did not answer.
    Store,
}

impl std::fmt::Display for SearchSourceFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::MayNot(refused) => return refused.fmt(f),
            Self::Gone => "there is no such search source",
            Self::SecretSealed => "its stored secret does not open with this instance's key",
            Self::SecretMissing => "its request holds a secret, and none is stored",
            Self::Snoozed(_) => "it asked not to be asked anything for now",
            Self::RateLimited => "it said that too much was asked of it",
            Self::NoRoute => "the cross-seed search route is closed or down",
            Self::RoutesChanging => "the routes are being changed",
            Self::Resolve => "its name does not resolve",
            Self::AddressRefused => "its address is not allowed",
            Self::Tls => "TLS with it failed",
            Self::TimedOut => "it did not answer in time",
            Self::Connection => "the connection to it failed",
            Self::Url => "its request is not one that can be made",
            Self::I2pHostOffI2p => "it is on I2P, which the route does not reach",
            Self::OtherHostOnI2p => "the route reaches only I2P hosts, and it is none",
            Self::HttpsOnI2p => "an I2P host is asked over http, not https",
            Self::Unauthorized => "it does not take the secret",
            Self::Status(status) => return write!(f, "it answered HTTP {status}"),
            Self::TooLarge => "its answer is too large",
            Self::TooMany => "its answer lists too many results",
            Self::Malformed => "its answer is not a feed",
            Self::Unread => "its answer could not be gone through",
            Self::Refused => "it refused the request",
            Self::Store => "the database did not answer",
        })
    }
}

impl SearchSourceFault {
    // How long a search waits when it was not the source's to answer.
    const fn stalls(self) -> Option<i64> {
        match self {
            Self::NoRoute => Some(NO_ROUTE_WAIT_SECS),
            Self::RoutesChanging => Some(ROUTE_CHANGE_WAIT_SECS),
            Self::Store => Some(STORE_WAIT_SECS),
            // Until its snooze ends, which its state says.
            Self::RateLimited | Self::Snoozed(_) => Some(0),
            Self::MayNot(_)
            | Self::Gone
            | Self::SecretSealed
            | Self::SecretMissing
            | Self::Resolve
            | Self::AddressRefused
            | Self::Tls
            | Self::TimedOut
            | Self::Connection
            | Self::Url
            | Self::I2pHostOffI2p
            | Self::OtherHostOnI2p
            | Self::HttpsOnI2p
            | Self::Unauthorized
            | Self::Status(_)
            | Self::TooLarge
            | Self::TooMany
            | Self::Malformed
            | Self::Unread
            | Self::Refused => None,
        }
    }

    // What of it is kept of the source; None for what says nothing of it.
    const fn kept(self) -> Option<SearchFault> {
        Some(match self {
            Self::MayNot(_) | Self::Gone | Self::Snoozed(_) | Self::Store => return None,
            Self::SecretSealed => SearchFault::SecretSealed,
            Self::SecretMissing => SearchFault::SecretMissing,
            Self::RateLimited => SearchFault::RateLimited,
            Self::NoRoute => SearchFault::NoRoute,
            Self::RoutesChanging => SearchFault::RoutesChanging,
            Self::Resolve => SearchFault::Resolve,
            Self::AddressRefused => SearchFault::AddressRefused,
            Self::Tls => SearchFault::Tls,
            Self::TimedOut => SearchFault::TimedOut,
            Self::Connection => SearchFault::Connection,
            Self::Url => SearchFault::Url,
            Self::I2pHostOffI2p => SearchFault::I2pHostOffI2p,
            Self::OtherHostOnI2p => SearchFault::OtherHostOnI2p,
            Self::HttpsOnI2p => SearchFault::HttpsOnI2p,
            Self::Unauthorized => SearchFault::Unauthorized,
            Self::Status(status) => SearchFault::Status(Some(status)),
            Self::TooLarge => SearchFault::TooLarge,
            Self::TooMany => SearchFault::TooMany,
            Self::Malformed => SearchFault::Malformed,
            Self::Unread => SearchFault::Unread,
            Self::Refused => SearchFault::Refused,
        })
    }

    // Whether, as what came of a search, it is of what was searched for: the
    // source answered, and would the same again.
    const fn is_of_the_search(self) -> bool {
        match self {
            Self::Status(_)
            | Self::TooLarge
            | Self::TooMany
            | Self::Malformed
            | Self::Unread
            | Self::Refused => true,
            Self::MayNot(_)
            | Self::Gone
            | Self::SecretSealed
            | Self::SecretMissing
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
            | Self::I2pHostOffI2p
            | Self::OtherHostOnI2p
            | Self::HttpsOnI2p
            | Self::Unauthorized
            | Self::Store => false,
        }
    }
}

impl From<FetchFailureKind> for SearchSourceFault {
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
            FetchFailureKind::I2pHostOffI2p => Self::I2pHostOffI2p,
            FetchFailureKind::OtherHostOnI2p => Self::OtherHostOnI2p,
            FetchFailureKind::HttpsOnI2p => Self::HttpsOnI2p,
        }
    }
}

impl From<AnswerFault> for SearchSourceFault {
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

impl From<FillFault> for SearchSourceFault {
    fn from(fault: FillFault) -> Self {
        match fault {
            FillFault::NoSecret | FillFault::LinkedGone => Self::SecretMissing,
            FillFault::LinkedSealed => Self::SecretSealed,
            FillFault::Unusable => Self::Url,
        }
    }
}

impl From<StateError> for SearchSourceFault {
    fn from(error: StateError) -> Self {
        tracing::warn!(%error, "the cross-seed search could not read or write its records");
        Self::Store
    }
}

// Why a request got no answer to go by.
struct Unanswered {
    fault: SearchSourceFault,
    // Whether it counts as a request for what was asked: not when it never
    // left, nor when the source is to be left alone and it is made again.
    counts: bool,
    // Whether it was sent on, and is what another host said.
    elsewhere: bool,
    // Whether it was sent on to an address that is neither http nor https.
    other_scheme: bool,
}

impl From<SearchSourceFault> for Unanswered {
    fn from(fault: SearchSourceFault) -> Self {
        Self {
            fault,
            counts: true,
            elsewhere: false,
            other_scheme: false,
        }
    }
}

impl From<StateError> for Unanswered {
    fn from(error: StateError) -> Self {
        SearchSourceFault::from(error).into()
    }
}

impl From<Unanswered> for SearchSourceFault {
    fn from(unanswered: Unanswered) -> Self {
        unanswered.fault
    }
}

// What a request was answered, and whether by a host not the source's.
struct Told {
    body: Vec<u8>,
    elsewhere: bool,
}

// What a source is asked.
#[derive(Clone, Copy)]
enum Asked<'a> {
    // A search, as its request template says.
    Search(&'a SearchRequest),
    // The .torrent of a result, by its link: with the template's headers
    // where the source itself is asked for it, and nothing of them elsewhere.
    Torrent(&'a SearchRequest),
}

impl<'a> Asked<'a> {
    const fn request(self) -> &'a SearchRequest {
        match self {
            Self::Search(request) | Self::Torrent(request) => request,
        }
    }

    const fn timeout(self) -> Duration {
        match self {
            Self::Search(_) => SEARCH_TIMEOUT,
            Self::Torrent(_) => FETCH_TIMEOUT,
        }
    }

    // The most bytes of an answer.
    const fn most(self) -> u64 {
        match self {
            Self::Search(_) => MAX_SEARCH_BYTES,
            Self::Torrent(_) => MAX_TORRENT_FILE_BYTES as u64,
        }
    }
}

// How a search ended that found nothing out: `answered` when the search
// itself was put to the source and `fault` is what came of it.
pub(super) struct Failed {
    pub(super) fault: SearchSourceFault,
    answered: bool,
}

impl From<SearchSourceFault> for Failed {
    fn from(fault: SearchSourceFault) -> Self {
        Self {
            fault,
            answered: false,
        }
    }
}

// What the searches go by.
pub(super) struct Searching {
    // Rung when a source, the setting or the route changed.
    changed: watch::Sender<()>,
    lanes: std::sync::Mutex<BTreeMap<u32, Lane>>,
    // When each source may next be asked anything, for one asked lately.
    gates: std::sync::Mutex<BTreeMap<u32, i64>>,
    // Held while a source is tried out: one at a time.
    testing: tokio::sync::Mutex<()>,
}

impl Searching {
    pub(super) fn new() -> Self {
        Self {
            changed: watch::Sender::new(()),
            lanes: std::sync::Mutex::default(),
            gates: std::sync::Mutex::default(),
            testing: tokio::sync::Mutex::new(()),
        }
    }

    // Takes the next request to source `id`, when one may be made now: it is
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

    // Whether the operator tries a source out: that goes before a search.
    fn tests(&self) -> bool {
        self.testing.try_lock().is_err()
    }

    // Source `id` is asked nothing before `until`.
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

    fn lanes(&self) -> std::sync::MutexGuard<'_, BTreeMap<u32, Lane>> {
        self.lanes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Runs `with` on the lane of source `id`; nothing for one with none.
    fn lane<R>(&self, id: u32, with: impl FnOnce(&mut Lane) -> R) -> Option<R> {
        self.lanes().get_mut(&id).map(with)
    }
}

// Whether a request to a source may be made now.
#[derive(Clone, Copy)]
enum Gate {
    // It may, by who has this: no other before `until`.
    Taken { until: i64 },
    // Not before `until`.
    Closed { until: i64 },
}

// The turn to ask a source something. It ends with this, however that comes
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
    // The one to ask source `id`, taken until `until`.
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

// The searches of one source: one after another, never two at once.
#[derive(Default)]
struct Lane {
    // The request and secret it goes by.
    asked: Option<AskedSource>,
    // Torrents whose download ended and what a rule asked for, searched for
    // before a sweep's and without one.
    finished: VecDeque<Subject>,
    rung: Arc<Notify>,
    // The search whose results are not all fetched yet.
    under: Option<Under>,
    sweep: Option<Sweep>,
    // The operator asked for a sweep before it is due.
    sweep_now: bool,
    // Those the operator asked for, searched for before a sweep's others.
    asked_for: VecDeque<Subject>,
    // Searches that failed in a row.
    failures: u32,
    // Why no search can be made, and when one is tried again.
    stalled: Option<(SearchSourceFault, i64)>,
}

// What a sweep may search for.
type Subject = (CrossSeedSourceKind, JobId);

// A search that was answered, and the results still to fetch from the
// source itself. Its links are held here and nowhere else: a restart
// searches again.
struct Under {
    searchee: Searchee,
    from: Of,
    left: VecDeque<Wanted>,
    all: All,
}

// What a search found: the results still to fetch from the source itself.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Found {
    pub(super) left: VecDeque<Wanted>,
    pub(super) all: All,
}

// Whether every result worth fetching is among those a search fetches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum All {
    Taken,
    // It had more than one search fetches: the next one finds them.
    Left,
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
    // With those never searched for, past this one.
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
    // A sweep begins as soon as the source may be asked, if none is under way
    // that may still ask it something, and `first` goes before its others.
    fn sweep_now(&mut self, first: Option<Subject>) {
        self.sweep_now = self.sweep.as_ref().is_none_or(|sweep| sweep.left == 0);
        if let Some(first) = first
            && self.asked_for.len() < FINISHED_HELD
            && !self.asked_for.contains(&first)
        {
            self.asked_for.push_back(first);
        }
        self.rung.notify_one();
    }

    // `asked` are searched for with no sweep, as far as there is room for
    // them.
    fn search_first(&mut self, asked: impl IntoIterator<Item = Subject>) {
        let mut held: HashSet<Subject> = self.finished.iter().copied().collect();
        for subject in asked {
            if held.len() >= FINISHED_HELD {
                break;
            }
            if held.insert(subject) {
                self.finished.push_back(subject);
            }
        }
        self.rung.notify_one();
    }

    // `searchee` is searched for again before any other of its kind.
    fn put_back(&mut self, searchee: Searchee, from: Of) {
        match from {
            Of::Finished => {
                let subject = (searchee.kind, searchee.job_id);
                if !self.finished.contains(&subject) {
                    self.finished.push_front(subject);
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
    /// The next is looked at at once: the source was asked something,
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
        Err(_) => {
            date_text::unix_seconds(date_text::parse_rfc2822(value).ok()?).saturating_sub(now)
        }
    };
    Some(secs.clamp(1, MAX_SNOOZE_SECS))
}

impl RssService {
    /// A source, whether they are searched, or the route they are searched
    /// on changed: the searches go by it from now on.
    pub fn search_changed(&self) {
        self.inner.searching.changed.send_replace(());
    }

    /// Has the sources searched now, `job_id` before others: a sweep of each
    /// begins as soon as it may be asked something, and what was searched for
    /// lately is not again. It is asked of the searches, and not waited for.
    pub async fn search_cross_seeds_now(
        &self,
        job_id: Option<JobId>,
    ) -> Result<SearchNow, StateError> {
        let settings = self.inner.config.read().await.torrent.clone();
        let mut ids = match self.sources_to_search(&settings).await? {
            Ok(ids) => ids,
            Err(refused) => return Ok(refused),
        };
        let first = match job_id {
            None => None,
            Some(job_id) => {
                let since = again(self.now());
                let due = self
                    .ask(move |db| db.cross_seed_search_due_on(job_id, since))
                    .await?;
                let due = due.filter(|due| match due.kind {
                    CrossSeedSourceKind::Torrent => true,
                    CrossSeedSourceKind::Usenet => settings.cross_seeds_usenet_jobs(),
                });
                let Some(due) = due else {
                    return Ok(SearchNow::NotSearchedFor);
                };
                ids.retain(|id| due.sources.contains(id));
                if ids.is_empty() {
                    return Ok(SearchNow::NotDue);
                }
                Some((due.kind, job_id))
            }
        };
        let mut lanes = self.inner.searching.lanes();
        for (_, lane) in lanes.iter_mut().filter(|(id, _)| ids.contains(id)) {
            lane.sweep_now(first);
        }
        Ok(SearchNow::Started)
    }

    /// Has every source search for `jobs` before any sweep and without one,
    /// with no read of any of them here: a source passes over one that is not
    /// searched for, or was lately, when its turn comes. It is asked of the
    /// searches, and not waited for.
    pub async fn search_cross_seeds_for(
        &self,
        jobs: &[(CrossSeedSourceKind, JobId)],
    ) -> Result<SearchNow, StateError> {
        let settings = self.inner.config.read().await.torrent.clone();
        let ids = match self.sources_to_search(&settings).await? {
            Ok(ids) => ids,
            Err(refused) => return Ok(refused),
        };
        let usenet = settings.cross_seeds_usenet_jobs();
        let asked = || {
            jobs.iter().copied().filter(move |(kind, _)| match kind {
                CrossSeedSourceKind::Torrent => true,
                CrossSeedSourceKind::Usenet => usenet,
            })
        };
        if asked().next().is_none() {
            return Ok(SearchNow::NotSearchedFor);
        }
        let mut lanes = self.inner.searching.lanes();
        for (_, lane) in lanes.iter_mut().filter(|(id, _)| ids.contains(id)) {
            lane.search_first(asked());
        }
        Ok(SearchNow::Started)
    }

    // The sources a search asked for now goes to, or why none is made.
    async fn sources_to_search(
        &self,
        settings: &TorrentConfig,
    ) -> Result<Result<BTreeSet<u32>, SearchNow>, StateError> {
        match settings.may_search() {
            Ok(()) => {}
            Err(SearchingRefusal::CrossSeeding(CrossSeedingRefusal::Off)) => {
                return Ok(Err(SearchNow::CrossSeedingOff));
            }
            Err(
                SearchingRefusal::CrossSeeding(CrossSeedingRefusal::LeftOut)
                | SearchingRefusal::SearchSources(_),
            ) => return Ok(Err(SearchNow::NotInBuild)),
        }
        if !settings.cross_seed_search {
            return Ok(Err(SearchNow::Off));
        }
        if !self.torrents_take_new() {
            return Ok(Err(SearchNow::TorrentsOff));
        }
        let ids: BTreeSet<_> = self
            .searched_sources()
            .await?
            .iter()
            .map(|source| source.id)
            .collect();
        Ok(if ids.is_empty() {
            Err(SearchNow::NoSource)
        } else {
            Ok(ids)
        })
    }

    // Searches the sources while that is enabled, there is one enabled and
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
            let sources = match self.searched_sources().await {
                Ok(sources) => sources,
                Err(error) => {
                    tracing::warn!(%error, "the search sources could not be read");
                    tokio::select! {
                        _ = changed.changed() => {}
                        () = tokio::time::sleep(secs(STORE_WAIT_SECS)) => {}
                    }
                    continue;
                }
            };
            if sources.is_empty() {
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
            for source in sources {
                lanes.spawn(self.clone().run_lane(source, stop.subscribe()));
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

    // The sources to search now, each with a lane: none while searching is
    // off, and then none is read.
    pub(super) async fn searched_sources(&self) -> Result<Vec<SearchSource>, StateError> {
        let enabled = self.inner.config.read().await.torrent.cross_seed_search;
        if !enabled || !self.torrents_take_new() {
            return Ok(Vec::new());
        }
        let kept = self
            .ask(|db| {
                let mut sources = db.cross_seed_search_sources()?;
                sources.retain(|source| source.enabled);
                if sources.is_empty() {
                    return Ok(Vec::new());
                }
                let last = db.last_cross_seed_searches()?;
                Ok(sources
                    .into_iter()
                    .map(|source| {
                        let last = last.get(&source.id).copied();
                        (source, last)
                    })
                    .collect::<Vec<_>>())
            })
            .await?;
        let now = self.now();
        let searching = &self.inner.searching;
        let mut lanes = searching.lanes();
        let ids: HashSet<_> = kept.iter().map(|(source, _)| source.id).collect();
        lanes.retain(|id, _| ids.contains(id));
        Ok(kept
            .into_iter()
            .map(|(source, last)| {
                let lane = lanes.entry(source.id).or_insert_with(|| {
                    // One searched just before a restart. A time to come is
                    // of a clock since set back.
                    if let Some(last) = last {
                        searching.close_gate(source.id, last.min(now) + SEARCH_SPACING_SECS);
                    }
                    Lane::default()
                });
                lane.stalled = None;
                // What was found where it is asked no more is not fetched.
                if lane.asked.replace(source.asked()) != Some(source.asked())
                    && let Some(under) = lane.under.take()
                {
                    lane.put_back(under.searchee, under.from);
                }
                source
            })
            .collect())
    }

    // Puts a torrent whose download ended before the others on every source.
    pub(super) fn search_for(&self, job_id: JobId) {
        for lane in self.inner.searching.lanes().values_mut() {
            let subject = (CrossSeedSourceKind::Torrent, job_id);
            if lane.finished.len() < FINISHED_HELD && !lane.finished.contains(&subject) {
                lane.finished.push_back(subject);
                lane.rung.notify_one();
            }
        }
    }

    async fn run_lane(self, source: SearchSource, mut stop: watch::Receiver<bool>) {
        let id = source.id;
        let Some(rung) = self.inner.searching.lane(id, |lane| Arc::clone(&lane.rung)) else {
            return;
        };
        while !*stop.borrow() {
            let (service, asked, stopped) = (self.clone(), source.clone(), stop.clone());
            // A task of its own: one that panics costs its search alone.
            let step = owned(async move { service.lane_step(&asked, &stopped).await }).await;
            let until = match step {
                Ok(Step::Asked) => continue,
                Ok(Step::Wait(until)) => until,
                // What it panicked with may name what was asked: not told.
                Err(_) => {
                    tracing::error!(search_source_id = id, "a cross-seed search did not finish");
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

    // Asks `source` the next thing it is to be asked, when it may be now.
    pub(super) async fn lane_step(
        &self,
        source: &SearchSource,
        stop: &watch::Receiver<bool>,
    ) -> Step {
        if !self.torrents_take_new() {
            return Step::Wait(None);
        }
        let searching = &self.inner.searching;
        let (id, now) = (source.id, self.now());
        if searching.tests() {
            return Step::Wait(Some(now + SEARCH_SPACING_SECS));
        }
        // Taken before anything is read.
        let turn = self.take_turn(id, now);
        self.step_with(source, stop, now, turn).await
    }

    // The turn to ask source `id` something, or until when there is none.
    fn take_turn(&self, id: u32, now: i64) -> Result<Turn<'_>, i64> {
        match self.inner.searching.take_gate(id, now) {
            Gate::Taken { until } => Ok(Turn::new(self, id, until)),
            Gate::Closed { until } => Err(until),
        }
    }

    async fn step_with(
        &self,
        source: &SearchSource,
        stop: &watch::Receiver<bool>,
        now: i64,
        turn: Result<Turn<'_>, i64>,
    ) -> Step {
        let id = source.id;
        let read = async {
            let state = self.source_state(id).await?;
            let snoozed = self.snoozed(source, &state, now).await?;
            Ok::<_, SearchSourceFault>((state, snoozed))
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
            let waits = !lane.finished.is_empty()
                || lane.sweep.is_some()
                || lane.sweep_now
                || lane.under.is_some();
            (ready, waits, lane.sweep_now)
        });
        let Some((ready, waits, sweep_now)) = ready else {
            return Step::Wait(None);
        };
        let sweep_at = if sweep_now { now } else { sweep_at };
        if now < ready {
            return Step::Wait(Some(if waits { ready } else { ready.max(sweep_at) }));
        }
        let mut turn = match turn {
            Ok(turn) => turn,
            Err(until) => return Step::Wait(Some(until)),
        };
        // One that is of no use now is dropped, and is searched for again.
        let usenet = self.cross_seed_sources().await.usenet;
        if let Some(under) = searching
            .lane(id, |lane| lane.under.take())
            .flatten()
            .filter(|under| usenet || under.searchee.kind == CrossSeedSourceKind::Torrent)
        {
            let failed = self.fetch_next(source, under, &mut turn).await;
            return self.stepped(&turn, failed);
        }
        let (searchee, from) = match self.next_searchee(source, usenet, now, sweep_at).await {
            Ok(Some(next)) => next,
            // Asked for as the one under way ended.
            Ok(None) if searching.lane(id, |lane| lane.sweep_now) == Some(true) => {
                return Step::Asked;
            }
            Ok(None) => {
                return Step::Wait(Some(if now < sweep_at {
                    sweep_at
                } else {
                    now + SWEEP_EVERY_SECS
                }));
            }
            Err(_) => return Step::Wait(Some(now + STORE_WAIT_SECS)),
        };
        let came = self.search(source, &searchee, stop, &mut turn).await;
        let failed = match came {
            Ok(Found { left, all }) if !left.is_empty() => {
                let under = Under {
                    searchee,
                    from,
                    left,
                    all,
                };
                searching.lane(id, |lane| lane.under = Some(under));
                false
            }
            came => {
                self.settle(source, searchee, from, came.map(|found| found.all))
                    .await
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

    // Fetches the next result of a search from the source itself. The
    // search is over with the last. Whether it failed.
    async fn fetch_next(
        &self,
        source: &SearchSource,
        mut under: Under,
        turn: &mut Turn<'_>,
    ) -> bool {
        let searching = &self.inner.searching;
        let came = match under.left.pop_front() {
            Some(wanted) => self.fetch_result(source, wanted, turn).await,
            None => Ok(()),
        };
        if came.is_ok() && !under.left.is_empty() {
            searching.lane(source.id, |lane| lane.under = Some(under));
            return false;
        }
        let came = came.map(|()| under.all).map_err(Failed::from);
        self.settle(source, under.searchee, under.from, came).await
    }

    // Until when `source` asked not to be asked anything, once that is past
    // what it may ask for: such a time is of a clock since set back, and is
    // written anew.
    async fn snoozed(
        &self,
        source: &SearchSource,
        state: &SearchSourceState,
        now: i64,
    ) -> Result<Option<i64>, SearchSourceFault> {
        let most = now + MAX_SNOOZE_SECS;
        match state.snoozed_until {
            Some(until) if until > most => {
                self.snooze(source, most).await?;
                Ok(Some(most))
            }
            until => Ok(until),
        }
    }

    // The next to search for on source `id`: a torrent whose download ended
    // or what a rule asked for, then one of the sweep, which begins once it is due, with those the
    // operator asked for, and is of finished Usenet jobs too with `usenet`.
    async fn next_searchee(
        &self,
        source: &SearchSource,
        usenet: bool,
        now: i64,
        sweep_at: i64,
    ) -> Result<Option<(Searchee, Of)>, SearchSourceFault> {
        let (id, asked) = (source.id, source.asked());
        let searching = &self.inner.searching;
        while let Some((kind, job_id)) = searching
            .lane(id, |lane| lane.finished.front().copied())
            .flatten()
        {
            // Taken off once it is read: a read that fails loses none.
            let searchee = if usenet || kind == CrossSeedSourceKind::Torrent {
                self.searchee(id, kind, job_id, now).await?
            } else {
                None
            };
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
                lane.sweep_now = false;
                lane.sweep = Some(Sweep {
                    left: SWEEP_SEARCHEES,
                    phase: Phase::Never(None),
                    page: VecDeque::new(),
                });
            });
        }
        loop {
            let next = searching.lane(id, |lane| {
                let sweep = lane.sweep.as_ref()?;
                if sweep.left == 0 {
                    return None;
                }
                let paged = sweep.page.front().map(|next| (next.kind, next.job_id));
                Some((lane.asked_for.front().copied().or(paged), sweep.phase))
            });
            match next.flatten() {
                Some((Some((kind, job_id)), _)) => {
                    // The page may be hours old.
                    let searchee = if usenet || kind == CrossSeedSourceKind::Torrent {
                        self.searchee(id, kind, job_id, now).await?
                    } else {
                        None
                    };
                    searching.lane(id, |lane| {
                        if let Some(sweep) = &mut lane.sweep {
                            if lane.asked_for.front() == Some(&(kind, job_id)) {
                                lane.asked_for.pop_front();
                            } else {
                                sweep.page.pop_front();
                            }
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
                    let (page, phase) = self.page(id, usenet, phase, now).await?;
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
        kind: CrossSeedSourceKind,
        job_id: JobId,
        now: i64,
    ) -> Result<Option<Searchee>, SearchSourceFault> {
        Ok(self
            .ask(move |db| db.cross_seed_searchee(id, kind, job_id, again(now)))
            .await?)
    }

    // The page of a sweep that `phase` says, and what follows it.
    async fn page(
        &self,
        id: u32,
        usenet: bool,
        phase: Phase,
        now: i64,
    ) -> Result<(VecDeque<Searchee>, Phase), SearchSourceFault> {
        Ok(match phase {
            Phase::Never(after) => {
                let page = self
                    .ask(move |db| db.cross_seed_never_searched(id, usenet, after, PAGE))
                    .await?;
                let next = match page.last() {
                    Some(last) if page.len() == PAGE => Phase::Never(Some(last.job_id)),
                    _ => Phase::Again(None),
                };
                (page.into(), next)
            }
            Phase::Again(after) => {
                let page = self
                    .ask(move |db| db.cross_seed_search_again(id, usenet, again(now), after, PAGE))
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

    // Notes what came of a search. One a source answered is of record,
    // whatever it said; one it was not the source's to answer is made again,
    // and so is one with more to fetch than was. Whether it failed.
    async fn settle(
        &self,
        source: &SearchSource,
        searchee: Searchee,
        from: Of,
        came: Result<All, Failed>,
    ) -> bool {
        let (id, asked) = (source.id, source.asked());
        let now = self.now();
        let (kind, job_id) = (searchee.kind, searchee.job_id);
        let noted = match &came {
            Ok(All::Taken) => true,
            Ok(All::Left) => false,
            Err(failed) => failed.answered && failed.fault.is_of_the_search(),
        };
        let mut came = came.map(drop).map_err(|failed| failed.fault);
        if let Err(fault) = came {
            self.note_fault(source, fault).await;
        }
        if noted
            && let Err(error) = self
                .ask(move |db| db.note_cross_seed_search(asked, kind, job_id, now))
                .await
        {
            came = Err(error.into());
        }
        let failed = came.is_err();
        let told = self.inner.searching.lane(id, |lane| {
            let was = lane.stalled.take().map(|(fault, _)| fault);
            let fault = match came {
                Ok(()) => {
                    lane.failures = 0;
                    return None;
                }
                // Edited since, or gone: its next lane goes on with it.
                Err(SearchSourceFault::Gone) => {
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
            tracing::warn!(search_source_id = id, error = %fault, "a search source could not be searched");
        }
        failed
    }

    // Keeps why `source` gave no answer, for the operator to see.
    async fn note_fault(&self, source: &SearchSource, fault: SearchSourceFault) {
        let Some(fault) = fault.kept() else {
            return;
        };
        let (id, asked, now) = (source.id, source.asked(), self.now());
        if let Err(error) = self
            .ask(move |db| db.note_cross_seed_search_fault(asked, fault, now))
            .await
        {
            tracing::warn!(search_source_id = id, %error, "why a search source gave no answer could not be kept");
        }
    }

    // Searches `source` for `searchee`, and hands what it finds of its size
    // to the worker. What is to be fetched from the source itself is left to
    // the caller: each is one more request to it.
    pub(super) async fn search(
        &self,
        source: &SearchSource,
        searchee: &Searchee,
        stop: &watch::Receiver<bool>,
        turn: &mut Turn<'_>,
    ) -> Result<Found, Failed> {
        let id = source.id;
        // A name that says nothing is not searched for.
        let Some(words) = search_words(&searchee.name) else {
            return Ok(Found {
                left: VecDeque::new(),
                all: All::Taken,
            });
        };
        let request = self.request_of(source, &words).await?;
        let Told { body, elsewhere } = self
            .answer(source, Asked::Search(&request), turn)
            .await
            .map_err(|unanswered| Failed {
                fault: unanswered.fault,
                answered: !unanswered.elsewhere,
            })?;
        // A fault of another host's answer says nothing of the source.
        let answered = |fault| Failed {
            fault,
            answered: !elsewhere,
        };
        let results = blocking(move || parse_results(&body))
            .await
            .map_err(answered)?;
        let results = self
            .told(source, elsewhere, results)
            .await
            .map_err(answered)?;
        let found = results.len();
        let (wanted, all) = self.wanted(id, searchee.total, results).await?;
        tracing::debug!(
            search_source_id = id,
            job_id = searchee.job_id.0,
            found,
            wanted = wanted.len(),
            "a search source was searched for cross-seeds"
        );
        let own = host_of(source);
        let (mut left, others): (VecDeque<_>, VecDeque<_>) = wanted
            .into_iter()
            .partition(|(_, url)| url.host_str() == own.as_deref());
        for wanted in others {
            if *stop.borrow() {
                left.push_back(wanted);
                continue;
            }
            self.fetch_result(source, wanted, turn).await?;
        }
        Ok(Found { left, all })
    }

    // Fetches a result of `source`, once, and hands it to the worker. An
    // error is one that ends the search: whatever else is wrong with a result
    // is that result's own.
    async fn fetch_result(
        &self,
        source: &SearchSource,
        (guid_hash, url): Wanted,
        turn: &mut Turn<'_>,
    ) -> Result<(), SearchSourceFault> {
        let key = SnatchKey {
            origin: CrossSeedOrigin::Search,
            origin_id: source.id,
            guid_hash,
        };
        // Held until what came of it is written.
        let Some(_held) = self.inner.held.take(key) else {
            return Ok(());
        };
        let request = self.torrent_request(source, url).await?;
        let asked = source.asked();
        let (now, jitter) = (self.now(), self.jitter());
        let begun = self
            .ask(move |db| {
                settled(db, key, jitter)?;
                db.begin_search_snatch(asked, guid_hash, now)
            })
            .await?;
        match begun {
            BegunSnatch::Begun => {}
            BegunSnatch::Not => return Ok(()),
            BegunSnatch::Changed => return Err(SearchSourceFault::Gone),
        }
        let fetched = self
            .answer(source, Asked::Torrent(&request), turn)
            .await
            .map(|told| told.body);
        let fault = fetched.as_ref().err().map(|unanswered| unanswered.fault);
        let fetched = fetched.map_err(|unanswered| match unanswered.fault {
            // The result's own, and it leads there however often it is asked.
            _ if unanswered.other_scheme => BodyFailure::NotATorrent,
            SearchSourceFault::TooLarge => BodyFailure::TooLarge(BodyError::TooLarge {
                limit: MAX_TORRENT_FILE_BYTES as u64,
            }),
            fault if unanswered.counts => BodyFailure::Failed(FetchFault::Search(fault)),
            fault => BodyFailure::Unsent(FetchFault::Search(fault)),
        });
        if self.keep_fetched(key, fetched).await.is_ok() {
            self.hand_over(now);
        }
        match fault.filter(|fault| fault.stalls().is_some()) {
            Some(fault) => Err(fault),
            None => Ok(()),
        }
    }

    // The results worth fetching: each a .torrent of about `total` bytes,
    // not held here, and not asked for before, or to be asked for again. Only
    // so many of them, and whether that is all.
    async fn wanted(
        &self,
        id: u32,
        total: u64,
        results: Vec<SearchItem>,
    ) -> Result<(Vec<Wanted>, All), SearchSourceFault> {
        let now = self.now();
        let fetched = self.inner.held.clone();
        let leeway = self.cross_seed_sources().await.leeway;
        Ok(self
            .ask(move |db| {
                let mut seen = HashSet::new();
                let mut alike: Vec<_> = results
                    .iter()
                    .filter_map(|result| {
                        let (url, size) = requestable(&result.item).ok()?;
                        let guid = guid_hash(&result.item.item_id);
                        (leeway.about(size).is_of(total) && seen.insert(guid)).then_some((
                            guid,
                            result.hash,
                            url,
                        ))
                    })
                    .collect();
                let (mut short, mut v2) = (Vec::new(), Vec::new());
                for hash in alike.iter().filter_map(|(_, hash, _)| *hash) {
                    match hash {
                        SaidHash::Short(hash) => short.push(hash),
                        SaidHash::V2(hash) => v2.push(hash),
                    }
                }
                let (short, v2) = (db.held_short_hashes(&short)?, db.held_v2_hashes(&v2)?);
                alike.retain(|(_, hash, _)| match hash {
                    None => true,
                    Some(SaidHash::Short(hash)) => !short.contains(hash),
                    Some(SaidHash::V2(hash)) => !v2.contains(hash),
                });
                let guids: Vec<_> = alike.iter().map(|(guid, ..)| *guid).collect();
                let rows = db.snatches_of(CrossSeedOrigin::Search, id, &guids)?;
                let key = |guid_hash| SnatchKey {
                    origin: CrossSeedOrigin::Search,
                    origin_id: id,
                    guid_hash,
                };
                let mut wanted: Vec<_> = alike
                    .into_iter()
                    .filter(|(guid, ..)| {
                        rows.get(guid).is_none_or(|was| {
                            turn_of_seen(was, now).is_none()
                                || (was.left_due(now) && !fetched.has(&key(*guid)))
                        })
                    })
                    .map(|(guid_hash, _, url)| (guid_hash, url))
                    .collect();
                // Those never asked for first: what one search leaves is not
                // left again for others that failed.
                wanted.sort_by_key(|(guid_hash, _)| rows.contains_key(guid_hash));
                let all = if wanted.len() > MAX_FETCHES {
                    All::Left
                } else {
                    All::Taken
                };
                wanted.truncate(MAX_FETCHES);
                Ok((wanted, all))
            })
            .await?)
    }

    /// Tries source `id` out: one search for a word that is no torrent's, on
    /// the cross-seed search route, and how many results it had. It waits for
    /// its turn, as any request to the source. Nothing it finds is fetched.
    pub async fn test_source(&self, id: u32) -> Result<usize, SearchSourceFault> {
        let may = self.inner.config.read().await.torrent.may_search();
        may.map_err(SearchSourceFault::MayNot)?;
        let _one = self.inner.searching.testing.lock().await;
        let mut turn = loop {
            let now = self.now();
            match self.take_turn(id, now) {
                Ok(turn) => break turn,
                Err(until) => tokio::time::sleep(secs(until - now)).await,
            }
        };
        // Read once its turn came: it may have been edited meanwhile.
        let source = self
            .ask(move |db| db.cross_seed_search_source(id))
            .await?
            .ok_or(SearchSourceFault::Gone)?;
        let state = self.source_state(id).await?;
        let snoozed = self.snoozed(&source, &state, self.now()).await?;
        if let Some(until) = snoozed.filter(|until| *until > self.now()) {
            return Err(SearchSourceFault::Snoozed(until));
        }
        let found = self.try_out(&source, &mut turn).await;
        if let Err(fault) = found {
            self.note_fault(&source, fault).await;
        }
        found
    }

    async fn try_out(
        &self,
        source: &SearchSource,
        turn: &mut Turn<'_>,
    ) -> Result<usize, SearchSourceFault> {
        let request = self.request_of(source, TEST_WORDS).await?;
        let Told { body, elsewhere } = self.answer(source, Asked::Search(&request), turn).await?;
        let results = blocking(move || parse_results(&body)).await?;
        Ok(self.told(source, elsewhere, results).await?.len())
    }

    async fn source_state(&self, id: u32) -> Result<SearchSourceState, SearchSourceFault> {
        Ok(self
            .ask(move |db| db.cross_seed_search_source_state(id))
            .await?)
    }

    // The request that searches `source` for `words`. Its headers and body
    // are read as it is made: a source edited since it was read is gone by.
    pub(super) async fn request_of(
        &self,
        source: &SearchSource,
        words: &str,
    ) -> Result<SearchRequest, SearchSourceFault> {
        let parts = self.parts_of(source).await?;
        let template = RequestTemplate {
            method: source.method,
            url: &source.url,
            headers: &parts.headers,
            body: parts.body.as_deref(),
        };
        let secret = secret_of(source, template.holds_key())?;
        let linked = self.linked_values(template.linked_secrets()).await?;
        Ok(template.fill(words, secret, &linked)?)
    }

    // The request for the .torrent at `url`, a result of `source`. Only the
    // source itself is handed its headers, which may hold its secret.
    async fn torrent_request(
        &self,
        source: &SearchSource,
        url: Url,
    ) -> Result<SearchRequest, SearchSourceFault> {
        if !is_at(source, &url) {
            return Ok(SearchRequest::plain(url));
        }
        let headers = self.parts_of(source).await?.headers;
        let secret = secret_of(source, headers_hold_key(&headers))?;
        let ids = headers
            .iter()
            .flat_map(|header| linked_secrets(&header.value));
        let linked = self.linked_values(ids.collect()).await?;
        Ok(SearchRequest::with_headers(url, &headers, secret, &linked)?)
    }

    // What the named secrets of `ids` hold as a request is made: one read, and
    // none for a request that links none.
    async fn linked_values(&self, ids: Vec<SecretId>) -> Result<SecretValues, SearchSourceFault> {
        if ids.is_empty() {
            return Ok(SecretValues::default());
        }
        Ok(self.ask(move |db| db.secret_values(&ids)).await?)
    }

    // The headers and the body `source` is asked with, while it is as it was
    // read.
    async fn parts_of(&self, source: &SearchSource) -> Result<SearchParts, SearchSourceFault> {
        let id = source.id;
        self.ask(move |db| db.cross_seed_search_parts(&[id]))
            .await?
            .remove(&id)
            .filter(|parts| parts.generation == source.generation)
            .ok_or(SearchSourceFault::Gone)
    }

    // What `asked` is answered, on the cross-seed search route and no other,
    // in `turn`. A source is left alone when its own host says too much was
    // asked, or whoever is asked for a .torrent it found does.
    async fn answer(
        &self,
        source: &SearchSource,
        asked: Asked<'_>,
        turn: &mut Turn<'_>,
    ) -> Result<Told, Unanswered> {
        let unsent = |fault| Unanswered {
            fault,
            counts: false,
            elsewhere: false,
            other_scheme: false,
        };
        let runtime = self.inner.handle.proxy_runtime();
        let runtime = runtime.ok_or_else(|| unsent(SearchSourceFault::NoRoute))?;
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
        let route = Consumer::CrossSeedSearch;
        let SearchRequest { url, first } = asked.request();
        let fetched = routed_request(&runtime, route, url, &options, first).await;
        let response = match fetched {
            Ok(response) => response,
            Err(failure) if failure.never_left() => {
                turn.left = left_before;
                return Err(unsent(failure.kind.into()));
            }
            Err(failure) => {
                return Err(Unanswered {
                    other_scheme: failure.of_other_scheme(),
                    ..SearchSourceFault::from(failure.kind).into()
                });
            }
        };
        let elsewhere = response.url().host_str() != host_of(source).as_deref();
        let failed = |fault| Unanswered {
            elsewhere,
            ..Unanswered::from(fault)
        };
        let status = response.status();
        if !status.is_success() {
            let now = self.now();
            let wait = retry_after(&response, now);
            if status == StatusCode::TOO_MANY_REQUESTS || wait.is_some() {
                let snoozes = match asked {
                    Asked::Torrent(_) => true,
                    Asked::Search(_) => !elsewhere,
                };
                if snoozes {
                    self.snooze(source, now + wait.unwrap_or(SNOOZE_SECS))
                        .await?;
                    return Err(Unanswered {
                        counts: false,
                        ..SearchSourceFault::RateLimited.into()
                    });
                }
            }
            return Err(failed(match status {
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => SearchSourceFault::Unauthorized,
                status => SearchSourceFault::Status(status.as_u16()),
            }));
        }
        match read_body(response, asked.most()).await {
            Ok(body) => Ok(Told { body, elsewhere }),
            Err(BodyError::TooLarge { .. }) => Err(failed(SearchSourceFault::TooLarge)),
            Err(BodyError::Broken) => Err(failed(SearchSourceFault::Connection)),
        }
    }

    // What an answer's text came to: one that says too much was asked holds
    // off the source, as its HTTP status would, when it is the source's.
    async fn told<T>(
        &self,
        source: &SearchSource,
        elsewhere: bool,
        read: Result<T, AnswerFault>,
    ) -> Result<T, SearchSourceFault> {
        match (read, elsewhere) {
            (Err(AnswerFault::RateLimited), false) => {
                self.snooze(source, self.now() + SNOOZE_SECS).await?;
                Err(SearchSourceFault::RateLimited)
            }
            // Not the source's to say: its searches are not held for it.
            (Err(AnswerFault::RateLimited), true) => Err(SearchSourceFault::Refused),
            (read, _) => Ok(read?),
        }
    }

    async fn snooze(&self, source: &SearchSource, until: i64) -> Result<(), SearchSourceFault> {
        let asked = source.asked();
        Ok(self
            .ask(move |db: &Database| db.snooze_cross_seed_search_source(asked, until))
            .await?)
    }
}

// The host `source` is asked at, which no placeholder is part of.
fn host_of(source: &SearchSource) -> Option<String> {
    Url::parse(&source.url).ok()?.host_str().map(str::to_owned)
}

// Whether `url` is at the scheme, the host and the port `source` is asked at.
fn is_at(source: &SearchSource, url: &Url) -> bool {
    Url::parse(&source.url).is_ok_and(|asked| {
        asked.scheme() == url.scheme()
            && asked.host_str() == url.host_str()
            && asked.port_or_known_default() == url.port_or_known_default()
    })
}

// The secret of `source`, for a request it `is_part` of or not.
fn secret_of(source: &SearchSource, is_part: bool) -> Result<Option<&str>, SearchSourceFault> {
    match &source.secret {
        SourceSecret::None => Ok(None),
        SourceSecret::Open(secret) => Ok(Some(secret.as_str())),
        SourceSecret::Sealed if is_part => Err(SearchSourceFault::SecretSealed),
        SourceSecret::Sealed => Ok(None),
    }
}

fn secs(secs: i64) -> Duration {
    Duration::from_secs(u64::try_from(secs).unwrap_or(0))
}

// Reads an answer off the runtime: it may be of many megabytes.
async fn blocking<T: Send + 'static>(
    read: impl FnOnce() -> T + Send + 'static,
) -> Result<T, SearchSourceFault> {
    tokio::task::spawn_blocking(read)
        .await
        .map_err(|_| SearchSourceFault::Unread)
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

    // The source's own headers, the secret in them, go with a .torrent only to
    // the scheme, the host and the port it is asked at.
    #[tokio::test]
    async fn a_result_at_another_scheme_is_asked_without_the_sources_headers() {
        use crate::torrents::search_sources::{
            SearchHeader, SearchMethod, SearchSourceEdit, SecretEdit,
        };

        let temp = tempfile::tempdir().unwrap();
        let db = Database::open_in_memory().unwrap();
        let service = super::super::service::test_fixture::build_service(temp.path(), db.clone());
        for (id, asked, result, handed) in [
            (
                1,
                "https://files.test:8443",
                "http://files.test:8443",
                false,
            ),
            (
                2,
                "http://files.test:8443",
                "https://files.test:8443",
                false,
            ),
            (3, "https://files.test", "https://files.test:443", true),
            (4, "http://files.test:8080", "http://files.test:8080", true),
            (5, "https://files.test", "https://files.test:8443", false),
            (6, "https://files.test", "https://other.test", false),
        ] {
            db.add_cross_seed_search_source(SearchSourceEdit {
                name: format!("Source {id}"),
                enabled: true,
                method: SearchMethod::Get,
                url: format!("{asked}/api?q={{query}}"),
                headers: vec![SearchHeader {
                    name: "X-Key".to_owned(),
                    value: "{key}".to_owned(),
                }],
                body: None,
                secret: SecretEdit::Set("s0urcesecret".to_owned()),
                needs_secret: true,
                linked: Vec::new(),
            })
            .unwrap();
            let source = db.cross_seed_search_source(id).unwrap().unwrap();
            let url = Url::parse(&format!("{result}/get/1.torrent")).unwrap();
            let Ok(request) = service.torrent_request(&source, url).await else {
                panic!("a request is made for {result}");
            };
            let key = request.first.headers.get("x-key");
            assert_eq!(key.is_some(), handed, "{asked} {result}");
        }
    }
}
