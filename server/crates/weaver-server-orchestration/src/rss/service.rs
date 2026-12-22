// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;
use std::time::Duration;

#[cfg(test)]
use reqwest::header::{ETAG, IF_NONE_MATCH};
use tokio::sync::Mutex;
use tracing::warn;

#[cfg(test)]
use crate::RssRuleAction;
use crate::SchedulerHandle;
use crate::ingest::busy_host::BusyHost;
use crate::ingest::{Kind, SubmissionOptions, classify, submit_nzb_bytes_with_options};
use crate::jobs::class::{AddRefusal, ClassIntake, RefusalReason, Route, Submission};
use crate::jobs::model::Protocol;
use crate::jobs::{CallerScopedIdempotency, SubmissionOrigin};
use crate::proxies::{Consumer, FetchOptions, read_body, routed_fetch};
use crate::rss::matching::FetchFault;
use crate::rss::model::{FeedItem, apply_basic_auth, build_submission_metadata, unix_now_secs};
#[cfg(test)]
use crate::rss::model::{compile_rules, evaluate_item, parse_feed_items};
use crate::settings::SharedConfig;
use crate::{Database, RssFeedRow, RssRuleRow, RssSeenDecision, RssSeenItemRow};
use weaver_server_base::security::RuntimeSecurityConfig;

pub(super) const MAX_RSS_REDIRECTS: usize = 10;
pub(super) const MAX_RSS_FEED_BODY_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, Default)]
pub struct RssFeedSyncReport {
    pub feed_id: u32,
    pub feed_name: String,
    pub items_fetched: u32,
    pub items_new: u32,
    pub items_accepted: u32,
    pub items_submitted: u32,
    pub items_ignored: u32,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, Default)]
pub struct RssSyncReport {
    pub feeds_polled: u32,
    pub items_fetched: u32,
    pub items_new: u32,
    pub items_accepted: u32,
    pub items_submitted: u32,
    pub items_ignored: u32,
    pub errors: Vec<String>,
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
    Parse(String),
    #[error("HTTP error: {0}")]
    Http(String),
    // The proxy routes were mid-reload: not a feed failure.
    #[error("{}", crate::proxies::ROUTES_CHANGING)]
    RoutesChanging,
}

// Why an accepted item made no job: one already holds it, its class takes
// no new jobs now, or it failed.
#[derive(Debug)]
pub(super) enum NotAdded {
    Ignored(String),
    // Held, not seen, with the class's word on why: judged anew once its
    // class takes new jobs.
    Waiting(String),
    // Its file did not come, and is to be asked for again.
    Unfetched(String),
    // Its file is not to be asked for yet: it did not come before, or its
    // host asked to be left alone for now.
    NotYet,
    Failed(String),
}

impl From<AddRefusal> for NotAdded {
    fn from(refusal: AddRefusal) -> Self {
        match refusal.reason {
            RefusalReason::Duplicate(_) | RefusalReason::Removing => Self::Ignored(refusal.text),
            RefusalReason::Off | RefusalReason::Unavailable => Self::Waiting(refusal.text),
            RefusalReason::NotRunning
            | RefusalReason::NoIntake
            | RefusalReason::Invalid
            | RefusalReason::Refused
            | RefusalReason::FilesLeaving
            | RefusalReason::NoNetwork
            | RefusalReason::State => Self::Failed(refusal.text),
        }
    }
}

impl From<String> for NotAdded {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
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
    pub(super) scheduled_paused: tokio::sync::watch::Sender<bool>,
    pub(super) matched: super::matching::Matched,
    pub(super) searching: super::searching::Searching,
    pub(super) announcing: super::announcing::Announcing,
    #[cfg(test)]
    clock_origin: tokio::time::Instant,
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

    // Unit tests drive the poller with tokio's paused clock.
    #[cfg(test)]
    pub(super) fn now(&self) -> i64 {
        let epoch = &self.inner.clock_epoch;
        epoch
            .load(std::sync::atomic::Ordering::Relaxed)
            .saturating_add(
                self.inner
                    .clock_origin
                    .elapsed()
                    .as_secs()
                    .try_into()
                    .unwrap_or(i64::MAX),
            )
    }

    pub fn new(handle: SchedulerHandle, config: SharedConfig, db: Database) -> Self {
        Self::new_with_security(
            handle,
            config,
            db,
            RuntimeSecurityConfig::from_env_or_default_for_tests(),
        )
    }

    fn new_with_security(
        handle: SchedulerHandle,
        config: SharedConfig,
        db: Database,
        security: RuntimeSecurityConfig,
    ) -> Self {
        Self {
            inner: Arc::new(RssServiceInner {
                db,
                handle,
                config,
                security,
                sync_lock: Mutex::new(()),
                scheduled_paused: tokio::sync::watch::channel(false).0,
                matched: super::matching::Matched::new(),
                searching: super::searching::Searching::new(),
                announcing: super::announcing::Announcing::new(),
                #[cfg(test)]
                clock_origin: tokio::time::Instant::now(),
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
            return Err("accepted item has no download URL".to_string().into());
        };
        let category = self.category(feed, rule).await;
        let metadata = build_submission_metadata(feed, rule, item)
            .map_err(|limit| format!("the item's attributes are refused: {limit}"))?;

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
                let torrent = item.declared == Some(Protocol::Torrent);
                let busy = |url: reqwest::Url| self.link_busy_for(&url).is_some();
                if torrent && reqwest::Url::parse(&download_url).is_ok_and(busy) {
                    return Err(NotAdded::NotYet);
                }
                let response = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err("scheduled RSS sync cancelled".to_string().into()),
                    result = self.send_rss_request(feed, &download_url, false) => result.map_err(|e| format!("failed to fetch item: {e}"))?,
                };
                if !response.status().is_success() {
                    if let Some(busy) = BusyHost::of(&response, self.now()).filter(|_| torrent) {
                        self.host_is_busy(busy);
                        return Err(NotAdded::NotYet);
                    }
                    return Err(format!("failed to fetch item: HTTP {}", response.status()).into());
                }
                let supplied_password_candidates =
                    crate::ingest::header_archive_password_candidates(
                        crate::ingest::dnzb_header_passwords(response.headers())
                            .iter()
                            .map(String::as_str),
                    );
                let body = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err("scheduled RSS sync cancelled".to_string().into()),
                    result = read_body(response, self.inner.security.nzb_decompressed_limit_bytes) => result.map_err(|e| format!("failed to read item body: {e}"))?,
                };
                (classify(&body), body, supplied_password_candidates)
            }
        };
        if cancellation.is_cancelled() {
            return Err("scheduled RSS sync cancelled".to_string().into());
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
                weaver_nzb::parse_nzb(&nzb).map_err(|e| format!("invalid NZB: {e}"))?;
                // A usenet job keeps the item's link and id sealed: only an
                // admin reads them back, through `rss_link_attributes`.
                let mut metadata = metadata;
                crate::torrents::sealed::seal_rss_link_metadata(
                    self.inner.db.sealing_key(),
                    &mut metadata,
                )
                .map_err(|e| e.to_string())?;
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
                .map_err(|e| e.to_string())?;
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
        for url in [&feed.url, url] {
            reqwest::Url::parse(url).map_err(|e| RssServiceError::Http(e.to_string()))?;
        }
        self.request_on_feed_route(feed, url, conditional)
            .await
            .map_err(|fault| match fault {
                FetchFault::NoRoute => RssServiceError::Http("RSS request has no route".into()),
                FetchFault::Transport(failure)
                    if failure.kind == crate::proxies::FetchFailureKind::RoutesChanging =>
                {
                    RssServiceError::RoutesChanging
                }
                FetchFault::Transport(failure) => RssServiceError::Http(failure.message),
                fault @ (FetchFault::Url
                | FetchFault::Refused(_)
                | FetchFault::Status(_)
                | FetchFault::Broken(_)
                | FetchFault::Torrent(_)
                | FetchFault::Indexer(_)) => RssServiceError::Http(fault.to_string()),
            })
    }

    // One request on the route of `feed`, by what it came to.
    pub(super) async fn request_on_feed_route(
        &self,
        feed: &RssFeedRow,
        url: &str,
        conditional: bool,
    ) -> Result<reqwest::Response, FetchFault> {
        let feed_url = reqwest::Url::parse(&feed.url).map_err(|_| FetchFault::Url)?;
        let url = reqwest::Url::parse(url).map_err(|_| FetchFault::Url)?;
        let runtime = self
            .inner
            .handle
            .proxy_runtime()
            .ok_or(FetchFault::NoRoute)?;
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
        .map_err(FetchFault::Transport)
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

#[cfg(any(test, feature = "test-support"))]
pub mod test_fixture;
#[cfg(test)]
mod tests;
