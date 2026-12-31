// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;
use std::time::Duration;

use reqwest::StatusCode;
#[cfg(test)]
use reqwest::header::{ETAG, IF_NONE_MATCH};
use tokio::sync::Mutex;
use tracing::warn;
use weaver_server_secrets::LinkFault;

#[cfg(test)]
use crate::RssRuleAction;
use crate::SchedulerHandle;
use crate::history::attributes::AttributeLimit;
use crate::ingest::{Kind, SubmissionOptions, classify, submit_nzb_bytes_with_options};
use crate::jobs::class::{AddRefusal, ClassIntake, RefusalReason, Route, Submission};
use crate::jobs::{CallerScopedIdempotency, SubmissionOrigin};
use crate::proxies::{
    BodyError, Consumer, FetchFailure, FetchFailureKind, FetchOptions, read_body, routed_fetch,
};
use crate::rss::FeedFetchFault;
use crate::rss::feed_secrets::RssFeedSecretsQueries;
use crate::rss::matching::Unmatched;
use crate::rss::model::{
    FeedFault, FeedItem, apply_basic_auth, build_submission_metadata, unix_now_secs,
};
#[cfg(test)]
use crate::rss::model::{compile_rules, evaluate_item, parse_feed_items};
use crate::settings::SharedConfig;
use crate::settings::model::RssFeedsLeftOut;
use crate::torrents::snatches::Jitter;
use crate::{Database, RssFeedRow, RssRuleRow, RssSeenDecision, RssSeenItemRow};
use weaver_server_base::security::RuntimeSecurityConfig;

pub(super) const MAX_RSS_REDIRECTS: usize = 10;
pub(super) const MAX_RSS_FEED_BODY_BYTES: u64 = 16 * 1024 * 1024;

/// What went wrong in a sync, as its report lists it.
#[derive(Debug, Clone, thiserror::Error)]
pub enum SyncFault {
    /// An item a rule took made no job.
    #[error("{0}")]
    Item(Arc<ItemFault>),
    /// The feed itself was not read: in that feed's own report.
    #[error("{0}")]
    Feed(Arc<RssServiceError>),
    /// The same, in the report over every feed.
    #[error("{feed}: {fault}")]
    OfFeed {
        feed: String,
        fault: Arc<RssServiceError>,
    },
}

#[derive(Debug, Clone, Default)]
pub struct RssFeedSyncReport {
    pub feed_id: u32,
    pub feed_name: String,
    pub items_fetched: u32,
    pub items_new: u32,
    pub items_accepted: u32,
    pub items_submitted: u32,
    pub items_ignored: u32,
    pub errors: Vec<SyncFault>,
}

impl RssFeedSyncReport {
    /// Why the feed was not read; none when it was.
    pub fn fault(&self) -> Option<FeedFetchFault> {
        self.errors.iter().find_map(|fault| match fault {
            SyncFault::Feed(fault) | SyncFault::OfFeed { fault, .. } => Some(fault.fetch_fault()),
            SyncFault::Item(_) => None,
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct RssSyncReport {
    pub feeds_polled: u32,
    pub items_fetched: u32,
    pub items_new: u32,
    pub items_accepted: u32,
    pub items_submitted: u32,
    pub items_ignored: u32,
    pub errors: Vec<SyncFault>,
    pub feed_results: Vec<RssFeedSyncReport>,
}

#[derive(Debug, Clone)]
pub enum DueSyncOutcome {
    SkippedActiveSync,
    NoFeedsDue,
    Completed(RssSyncReport),
}

#[derive(Debug, thiserror::Error)]
pub enum RssServiceError {
    #[error("feed {0} not found")]
    FeedNotFound(u32),
    #[error("feed parse error: {0}")]
    Parse(FeedUnread),
    #[error("HTTP error: {0}")]
    Http(FeedUnfetched),
    // The proxy routes were mid-reload: not a feed failure.
    #[error("{}", crate::proxies::ROUTES_CHANGING)]
    RoutesChanging,
    /// This build has no RSS feeds: nothing was asked for.
    #[error(transparent)]
    NotInBuild(#[from] RssFeedsLeftOut),
}

/// Why what a feed answered did not read.
#[derive(Debug, thiserror::Error)]
pub enum FeedUnread {
    /// The feed did not come through its scripts.
    #[error("{0}")]
    Script(Box<crate::post_processing::feed::FeedScriptFault>),
    #[error("{0}")]
    Xml(#[from] FeedFault),
}

/// Why a feed was not fetched, or what came of it not kept.
#[derive(Debug, thiserror::Error)]
pub enum FeedUnfetched {
    /// The task that reads the store ended before it answered.
    #[error("{0}")]
    Task(#[from] tokio::task::JoinError),
    #[error("{0}")]
    Store(#[from] crate::StateError),
    #[error("feed returned HTTP {0}")]
    PreviewStatus(StatusCode),
    #[error("feed {feed_id} returned HTTP {status}")]
    Status { feed_id: u32, status: StatusCode },
    #[error("{0}")]
    Url(UrlFault),
    /// Its URL or its password links a named secret it cannot be asked with.
    #[error("{0}")]
    Secret(#[from] LinkFault),
    #[error("RSS request has no route")]
    NoRoute,
    #[error("{0}")]
    Transport(FetchFailure),
    #[error("{0}")]
    Body(#[from] BodyError),
}

impl RssServiceError {
    /// Why a feed was not read, by its cause.
    pub fn fetch_fault(&self) -> FeedFetchFault {
        match self {
            Self::RoutesChanging => FeedFetchFault::RoutesChanging,
            Self::Http(unfetched) => unfetched.fetch_fault(),
            Self::Parse(FeedUnread::Script(_)) => FeedFetchFault::Script,
            Self::Parse(FeedUnread::Xml(_)) => FeedFetchFault::NotAFeed,
            // Neither is a poll's failure: no feed keeps one.
            Self::FeedNotFound(_) | Self::NotInBuild(_) => FeedFetchFault::Unknown,
        }
    }
}

impl FeedUnfetched {
    fn fetch_fault(&self) -> FeedFetchFault {
        match self {
            Self::Transport(failure) => fault_of(failure.kind),
            Self::NoRoute => FeedFetchFault::NoRoute,
            Self::Url(_) => FeedFetchFault::Url,
            Self::Task(_) | Self::Store(_) => FeedFetchFault::Storage,
            Self::PreviewStatus(_) | Self::Status { .. } => FeedFetchFault::HttpStatus,
            Self::Secret(_) => FeedFetchFault::Secret,
            Self::Body(_) => FeedFetchFault::Unread,
        }
    }
}

// The one way from a fetch's failure to what a feed keeps of it.
fn fault_of(kind: FetchFailureKind) -> FeedFetchFault {
    match kind {
        FetchFailureKind::NoRoute => FeedFetchFault::NoRoute,
        FetchFailureKind::RoutesChanging => FeedFetchFault::RoutesChanging,
        FetchFailureKind::Resolve => FeedFetchFault::Resolve,
        FetchFailureKind::AddressRefused => FeedFetchFault::AddressRefused,
        FetchFailureKind::Tls => FeedFetchFault::Tls,
        FetchFailureKind::TimedOut => FeedFetchFault::TimedOut,
        FetchFailureKind::Refused | FetchFailureKind::Connection => FeedFetchFault::Connection,
        FetchFailureKind::Url | FetchFailureKind::Redirect => FeedFetchFault::Url,
        FetchFailureKind::I2pHostOffI2p => FeedFetchFault::I2pHostOffI2p,
        FetchFailureKind::OtherHostOnI2p => FeedFetchFault::OtherHostOnI2p,
        FetchFailureKind::HttpsOnI2p => FeedFetchFault::HttpsOnI2p,
    }
}

/// Why a text is no URL.
pub type UrlFault = <reqwest::Url as std::str::FromStr>::Err;

impl From<tokio::task::JoinError> for RssServiceError {
    fn from(error: tokio::task::JoinError) -> Self {
        Self::Http(error.into())
    }
}

impl From<crate::StateError> for RssServiceError {
    fn from(error: crate::StateError) -> Self {
        Self::Http(error.into())
    }
}

impl From<BodyError> for RssServiceError {
    fn from(error: BodyError) -> Self {
        Self::Http(error.into())
    }
}

impl From<FeedFault> for RssServiceError {
    fn from(fault: FeedFault) -> Self {
        Self::Parse(fault.into())
    }
}

// Why a request on a feed's route got no answer.
#[derive(Debug)]
pub(super) enum RequestFault {
    // The feed's URL, or the one asked for, is none.
    Url(UrlFault),
    NoRoute,
    Transport(FetchFailure),
}

impl From<RequestFault> for RssServiceError {
    fn from(fault: RequestFault) -> Self {
        match fault {
            RequestFault::Transport(failure)
                if failure.kind == crate::proxies::FetchFailureKind::RoutesChanging =>
            {
                Self::RoutesChanging
            }
            RequestFault::Url(error) => Self::Http(FeedUnfetched::Url(error)),
            RequestFault::NoRoute => Self::Http(FeedUnfetched::NoRoute),
            RequestFault::Transport(failure) => Self::Http(FeedUnfetched::Transport(failure)),
        }
    }
}

/// Why an item made no job.
#[derive(Debug, thiserror::Error)]
pub enum ItemFault {
    // Its class refused it.
    #[error("{0}")]
    Refused(AddRefusal),
    // Nothing came of matching it to a torrent here.
    #[error("{0}")]
    Unmatched(Unmatched),
    #[error("accepted item has no download URL")]
    Unlinked,
    #[error("the item's attributes are refused: {0}")]
    Attributes(AttributeLimit),
    #[error("scheduled RSS sync cancelled")]
    Cancelled,
    #[error("failed to fetch item: {0}")]
    Fetch(RssServiceError),
    #[error("failed to fetch item: HTTP {0}")]
    Status(StatusCode),
    #[error("failed to read item body: {0}")]
    Body(BodyError),
    #[error("invalid NZB: {0}")]
    Nzb(weaver_nzb::NzbError),
    // Its link and id were not sealed.
    #[error("{0}")]
    Seal(crate::StateError),
    #[error("{0}")]
    Submit(crate::ingest::SubmitNzbError),
}

// Why an accepted item made no job: one already holds it, its class takes
// no new jobs now, or it failed.
#[derive(Debug)]
pub(super) enum NotAdded {
    Ignored(Box<ItemFault>),
    // Held, not seen, with the class's word on why: judged anew once its
    // class takes new jobs.
    Waiting(AddRefusal),
    // Its file did not come, and is to be asked for again.
    Unfetched(Box<ItemFault>),
    // Its file did not come before, and is not to be asked for again yet.
    NotYet,
    Failed(Box<ItemFault>),
}

impl From<AddRefusal> for NotAdded {
    fn from(refusal: AddRefusal) -> Self {
        match refusal.reason {
            RefusalReason::Duplicate(_) | RefusalReason::Removing => {
                Self::Ignored(Box::new(ItemFault::Refused(refusal)))
            }
            RefusalReason::Off | RefusalReason::Unavailable => Self::Waiting(refusal),
            RefusalReason::NotRunning
            | RefusalReason::NoIntake
            | RefusalReason::Invalid
            | RefusalReason::Refused
            | RefusalReason::FilesLeaving
            | RefusalReason::NoNetwork
            | RefusalReason::State => Self::Failed(Box::new(ItemFault::Refused(refusal))),
        }
    }
}

impl From<ItemFault> for NotAdded {
    fn from(fault: ItemFault) -> Self {
        Self::Failed(Box::new(fault))
    }
}

// With no random bytes to be had, a wait is the longest it may be.
fn drawn_jitter() -> Jitter {
    let mut draw = [0; 4];
    getrandom::fill(&mut draw).map_or(Jitter::MOST, |()| Jitter::of(u32::from_ne_bytes(draw)))
}

#[derive(Clone)]
pub struct RssService {
    pub inner: Arc<RssServiceInner>,
}

pub struct RssServiceInner {
    pub(super) db: Database,
    pub handle: SchedulerHandle,
    pub(super) config: SharedConfig,
    pub(super) security: RuntimeSecurityConfig,
    pub(super) sync_lock: Mutex<()>,
    // Rung when a sync of every feed is asked for.
    pub(super) sync_asked: tokio::sync::Notify,
    pub(super) scheduled_paused: tokio::sync::watch::Sender<bool>,
    pub(super) matched: super::matching::Matched,
    pub(super) searching: super::searching::Searching,
    pub(super) announcing: super::announcing::Announcing,
    // The items fetched to be matched, or to be, by this process.
    pub(super) held: super::holding::HeldKeys,
    // Drawn anew for each wait.
    jitter: fn() -> Jitter,
    #[cfg(test)]
    clock_origin: tokio::time::Instant,
    // What the clock had run by itself when this service began.
    #[cfg(test)]
    clock_ran: std::time::Duration,
    #[cfg(test)]
    pub(super) clock_epoch: std::sync::atomic::AtomicI64,
    // Full feed rows the due-sync path has loaded.
    #[cfg(test)]
    pub(super) full_feed_loads: std::sync::atomic::AtomicU64,
}

impl RssService {
    pub fn set_scheduled_paused(&self, paused: bool) {
        self.inner.scheduled_paused.send_if_modified(|value| {
            if *value == paused {
                return false;
            }
            *value = paused;
            true
        });
    }

    // Whether any class the feeds' items go to takes new jobs now.
    pub(super) fn classes_take_new(&self) -> bool {
        self.inner
            .handle
            .state()
            .classes()
            .iter()
            .filter_map(|class| class.intake())
            .any(|intake| intake.takes_new().is_ok())
    }

    pub fn is_scheduled_paused(&self) -> bool {
        *self.inner.scheduled_paused.borrow()
    }

    // Wall-clock seconds, so a host suspend or clock change is seen.
    #[cfg(not(test))]
    pub(super) fn now(&self) -> i64 {
        unix_now_secs()
    }

    // Unit tests move the clock themselves: it reads only what a test
    // advanced it by and what a wait took while it was held, never the time
    // the test took to run.
    #[cfg(test)]
    pub(super) fn now(&self) -> i64 {
        let epoch = &self.inner.clock_epoch;
        let ran = test_clock::ran().saturating_sub(self.inner.clock_ran);
        let moved = self.inner.clock_origin.elapsed().saturating_sub(ran);
        epoch
            .load(std::sync::atomic::Ordering::Relaxed)
            .saturating_add(moved.as_secs().try_into().unwrap_or(i64::MAX))
    }

    pub(super) fn jitter(&self) -> Jitter {
        (self.inner.jitter)()
    }

    pub fn new(handle: SchedulerHandle, config: SharedConfig, db: Database) -> Self {
        Self::new_with_security(
            handle,
            config,
            db,
            RuntimeSecurityConfig::from_env_or_default_for_tests(),
            drawn_jitter,
        )
    }

    fn new_with_security(
        handle: SchedulerHandle,
        config: SharedConfig,
        db: Database,
        security: RuntimeSecurityConfig,
        jitter: fn() -> Jitter,
    ) -> Self {
        Self {
            inner: Arc::new(RssServiceInner {
                db,
                handle,
                config,
                security,
                sync_lock: Mutex::new(()),
                sync_asked: tokio::sync::Notify::new(),
                scheduled_paused: tokio::sync::watch::channel(false).0,
                matched: super::matching::Matched::new(),
                searching: super::searching::Searching::new(),
                announcing: super::announcing::Announcing::new(),
                held: super::holding::HeldKeys::default(),
                jitter,
                #[cfg(test)]
                clock_origin: tokio::time::Instant::now(),
                #[cfg(test)]
                clock_ran: test_clock::ran(),
                #[cfg(test)]
                clock_epoch: unix_now_secs().into(),
                #[cfg(test)]
                full_feed_loads: std::sync::atomic::AtomicU64::new(0),
            }),
        }
    }

    // An accepted item's job. A magnet goes to its class as it is; anything
    // else is fetched on the feed's route, and its bytes say which class it
    // goes to, or that it is an NZB.
    pub(super) async fn accept_item_cancellable(
        &self,
        feed: &RssFeedRow,
        rule: &RssRuleRow,
        item: &FeedItem,
        cancellation: &crate::bandwidth::schedule::ScheduleCancellation,
    ) -> Result<u64, NotAdded> {
        let Some(download_url) = item.download_url.clone() else {
            return Err(ItemFault::Unlinked.into());
        };
        let category = self.category(feed, rule).await;
        let metadata =
            build_submission_metadata(feed, rule, item).map_err(ItemFault::Attributes)?;

        let classes = self.inner.handle.state().classes();
        let (kind, body, supplied_password_candidates) = match classify(download_url.as_bytes()) {
            kind @ Kind::Magnet(_) => (kind, Vec::new(), Vec::new()),
            _ => {
                // A link whose declared type names a class is not fetched
                // while that class would refuse it: it waits unfetched while
                // the class takes no new jobs, and is fetched once it does;
                // with no such class running it fails as its bytes would.
                if let Some(declared) = item.declared {
                    let refused = match classes.route_to(Some(declared)) {
                        Ok(Route::Class(intake)) => intake.takes_new().err(),
                        Ok(Route::Pipeline) => None,
                        Err(refusal) => Some(refusal),
                    };
                    if let Some(refusal) = refused {
                        return Err(refusal.into());
                    }
                }
                let response = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(ItemFault::Cancelled.into()),
                    result = self.send_rss_request(feed, &download_url, false) => result.map_err(ItemFault::Fetch)?,
                };
                if !response.status().is_success() {
                    return Err(ItemFault::Status(response.status()).into());
                }
                let supplied_password_candidates =
                    crate::ingest::header_archive_password_candidates(
                        crate::ingest::dnzb_header_passwords(response.headers())
                            .iter()
                            .map(String::as_str),
                    );
                let body = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(ItemFault::Cancelled.into()),
                    result = read_body(response, self.inner.security.nzb_decompressed_limit_bytes) => result.map_err(ItemFault::Body)?,
                };
                (classify(&body), body, supplied_password_candidates)
            }
        };
        if cancellation.is_cancelled() {
            return Err(ItemFault::Cancelled.into());
        }
        match classes.route(&kind)? {
            Route::Class(intake) => {
                let mut submission = Submission::of(kind, body);
                submission.category = category;
                // A torrent keeps neither the item's link nor its id, which
                // is often the link: a private tracker's carries the
                // passkey, the metadata is kept in the clear and shown with
                // the job's history, and nothing reads either back.
                submission.metadata = metadata
                    .into_iter()
                    .filter(|(key, _)| {
                        !crate::torrents::sealed::RSS_LINK_KEYS.contains(&key.as_str())
                    })
                    .collect();
                self.add_to_class(intake, submission).await
            }
            Route::Pipeline => {
                let nzb = body;
                weaver_nzb::parse_nzb(&nzb).map_err(ItemFault::Nzb)?;
                // A usenet job keeps the item's link and id sealed: only an
                // admin reads them back, through `rss_link_attributes`.
                let mut metadata = metadata;
                crate::torrents::sealed::seal_rss_link_metadata(
                    self.inner.db.sealing_key(),
                    &mut metadata,
                )
                .map_err(ItemFault::Seal)?;
                // Submission owns durable writes. Once started it must finish before shutdown.
                // The item is named by its seen key, never by its id: the id
                // is often the link, which carries the passkey.
                let idempotency = CallerScopedIdempotency::new(
                    format!(
                        "{}{}",
                        crate::rss::persistence::RSS_IDEMPOTENCY_SCOPE,
                        feed.id
                    ),
                    crate::rss::persistence::seen_item_key(crate::rss::persistence::SeenId::Id(
                        &item.item_id,
                    )),
                );
                let submitted = submit_nzb_bytes_with_options(
                    &self.inner.db,
                    &self.inner.handle,
                    &self.inner.config,
                    &nzb,
                    Some(format!("{}.nzb", item.title)),
                    None,
                    category,
                    metadata,
                    SubmissionOptions {
                        origin: SubmissionOrigin::Rss,
                        idempotency,
                        supplied_password_candidates,
                        ..SubmissionOptions::default()
                    },
                )
                .await
                .map_err(ItemFault::Submit)?;
                Ok(submitted.job_id.0)
            }
        }
    }

    // The rule's category, else the feed's, as a configured category names it.
    async fn category(&self, feed: &RssFeedRow, rule: &RssRuleRow) -> Option<String> {
        let raw_category = rule
            .category_override
            .clone()
            .or_else(|| feed.default_category.clone())?;
        let cfg = self.inner.config.read().await;
        if cfg.categories.is_empty() {
            return Some(raw_category);
        }
        let canonical =
            weaver_server_settings::categories::resolve_category(&cfg.categories, &raw_category);
        if canonical.is_none() {
            warn!(
                feed = %feed.name,
                category = %raw_category,
                "RSS category not found, submitting without category"
            );
        }
        canonical
    }

    // An item another class takes goes to it with the item's category,
    // whose route it takes. One the class already holds is left to it.
    async fn add_to_class(
        &self,
        intake: &dyn ClassIntake,
        submission: Submission,
    ) -> Result<u64, NotAdded> {
        Ok(intake.add(submission).await?.0)
    }

    pub(super) async fn fetch_feed_response(
        &self,
        feed: &RssFeedRow,
    ) -> Result<reqwest::Response, RssServiceError> {
        self.send_rss_request(feed, &feed.url, true).await
    }

    pub(super) async fn send_rss_request(
        &self,
        feed: &RssFeedRow,
        url: &str,
        conditional: bool,
    ) -> Result<reqwest::Response, RssServiceError> {
        Ok(self.request_on_feed_route(feed, url, conditional).await?)
    }

    // `feed` as it is asked for, holding what the secrets it links hold: it is
    // not to be stored or written to a log.
    pub(super) async fn filled_feed(
        &self,
        feed: RssFeedRow,
    ) -> Result<RssFeedRow, RssServiceError> {
        let (db, id) = (self.inner.db.clone(), feed.id);
        let credentials = tokio::task::spawn_blocking(move || db.rss_feed_credentials(id))
            .await??
            .ok_or(RssServiceError::FeedNotFound(id))?;
        credentials
            .fill(feed)
            .map_err(|fault| RssServiceError::Http(fault.into()))
    }

    // One request on the route of `feed`, by what it came to.
    pub(super) async fn request_on_feed_route(
        &self,
        feed: &RssFeedRow,
        url: &str,
        conditional: bool,
    ) -> Result<reqwest::Response, RequestFault> {
        let feed_url = reqwest::Url::parse(&feed.url).map_err(RequestFault::Url)?;
        let url = reqwest::Url::parse(url).map_err(RequestFault::Url)?;
        let runtime = self
            .inner
            .handle
            .proxy_runtime()
            .ok_or(RequestFault::NoRoute)?;
        let options = FetchOptions {
            label: "RSS",
            timeout: Duration::from_secs(120),
            redirects: MAX_RSS_REDIRECTS,
            user_agent: "weaver-rss/0.1",
            https_only: false,
            allow_private_network: self.inner.security.rss_allow_private_network,
        };
        routed_fetch(
            &runtime,
            Consumer::Rss(feed.id),
            &url,
            &options,
            |mut request, hop_url, hop| {
                if same_rss_origin(hop_url, &feed_url) {
                    request = apply_basic_auth(request, feed);
                }
                if conditional && hop == 0 {
                    if let Some(etag) = &feed.etag {
                        request = request.header(reqwest::header::IF_NONE_MATCH, etag);
                    }
                    if let Some(modified) = &feed.last_modified {
                        request = request.header(reqwest::header::IF_MODIFIED_SINCE, modified);
                    }
                }
                request
            },
        )
        .await
        .map_err(RequestFault::Transport)
    }

    // The seen row of `item`, written with the rest of its poll's.
    pub(super) fn seen_row(
        feed_id: u32,
        item: &FeedItem,
        decision: RssSeenDecision,
        job_id: Option<u64>,
        error: Option<&str>,
    ) -> RssSeenItemRow {
        RssSeenItemRow {
            feed_id,
            item_id: item.item_id.clone(),
            item_title: item.title.clone(),
            published_at: item.published_at,
            size_bytes: item.size_bytes,
            decision,
            seen_at: crate::rss::model::unix_now_secs(),
            job_id,
            item_url: item
                .download_url
                .clone()
                .or_else(|| item.display_url.clone()),
            error: error.map(str::to_string),
        }
    }
}

pub(super) fn same_rss_origin(request_url: &reqwest::Url, feed_url: &reqwest::Url) -> bool {
    request_url.scheme() == feed_url.scheme()
        && request_url
            .host_str()
            .zip(feed_url.host_str())
            .is_some_and(|(request_host, feed_host)| request_host.eq_ignore_ascii_case(feed_host))
        && request_url.port_or_known_default() == feed_url.port_or_known_default()
}

// The clock of the unit tests. Tokio's clock runs by itself whenever a test
// has not held it, so that the test's sockets and store are waited for; how
// long it ran so is kept here and taken out of what a service reads.
#[cfg(test)]
pub(super) mod test_clock {
    use std::cell::Cell;
    use std::time::Duration;

    use tokio::time::Instant;

    #[derive(Clone, Copy)]
    enum Clock {
        // Runs by itself since then.
        Running(Instant),
        Held,
    }

    thread_local! {
        static CLOCK: Cell<Option<Clock>> = const { Cell::new(None) };
        static RAN: Cell<Duration> = const { Cell::new(Duration::ZERO) };
    }

    // How long the clock has run by itself on this thread. A thread that was
    // told nothing takes it as running from its first reading.
    pub(in crate::rss) fn ran() -> Duration {
        let clock = CLOCK.get().unwrap_or_else(|| {
            let clock = Clock::Running(Instant::now());
            CLOCK.set(Some(clock));
            clock
        });
        match clock {
            Clock::Running(since) => RAN.get().saturating_add(since.elapsed()),
            Clock::Held => RAN.get(),
        }
    }

    // A test that starts with the clock held says so before anything reads it.
    pub(in crate::rss) fn held_from_start() {
        CLOCK.set(Some(Clock::Held));
    }

    pub(in crate::rss) fn hold() {
        RAN.set(ran());
        CLOCK.set(Some(Clock::Held));
        tokio::time::pause();
    }

    pub(in crate::rss) fn release() {
        tokio::time::resume();
        CLOCK.set(Some(Clock::Running(Instant::now())));
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod test_fixture;
#[cfg(test)]
mod tests;
