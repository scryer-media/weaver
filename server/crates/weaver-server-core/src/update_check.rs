// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Background release checker.
//
// Polls the project's public GitHub releases API on a conservative cadence and
// publishes the result through a [`tokio::sync::watch`] channel so the GraphQL
// query and subscription can both read the same state without re-fetching.
//
// Design rules this module holds to:
//
// * The loop is hours-scale with a jittered startup delay. A deployment fleet
//   that all restarts at once must not turn into a synchronised burst against
//   the API, and a failing check must never degrade into a tight retry loop.
// * Conditional requests (`If-None-Match`) and `Retry-After` are honoured, so
//   the steady state costs an unmetered `304` rather than a rate-limit unit.
// * Errors never clear the last good result. A network blip sets `last_error`
//   and leaves the previously discovered release in place.
// * Only stable releases count. Drafts, prereleases, and semver-prerelease
//   tags are ignored, and `update_available` is set only when the discovered
//   version is strictly greater than the running one.

use crate::settings::persistence::SettingsPersistenceQueries;
use crate::settings::queries::SettingsQueries;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::persistence::Database;
use crate::proxies::{
    BodyError, Consumer, FetchFailure, FetchOptions, ProxyRuntime, read_body, routed_fetch,
};
use crate::script_runtimes::ScriptRuntimes;

// Releases API for this project's public repository.
//
// `.../releases/latest` is GitHub's "latest stable" resource: it already
// excludes drafts and prereleases. The draft/prerelease and semver-prerelease
// filters below are kept anyway so a hand-published release cannot surprise
// users of a stable build.
const GITHUB_LATEST_RELEASE_ENDPOINT: &str =
    "https://api.github.com/repos/scryer-media/weaver/releases/latest";

// Release tags are cut as `weaver-v{version}` by `cargo xtask release`.
const RELEASE_TAG_PREFIX: &str = "weaver-v";

// Turns the release check off entirely when set to `0`.
const ENV_UPDATE_CHECK: &str = "WEAVER_UPDATE_CHECK";

// Why this process does not poll for releases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChecksOffReason {
    // The operator set `WEAVER_UPDATE_CHECK=0`.
    TurnedOffByEnvironment,
    // The platform updates Weaver another way. On Android the app package is
    // updated by the store or by hand, never prompted from inside Weaver.
    NotOfferedOnPlatform,
}

impl ChecksOffReason {
    // What the status reports while the check is off, so a deployment that
    // never polls is distinguishable from one whose polls keep failing.
    fn notice(self) -> &'static str {
        match self {
            Self::TurnedOffByEnvironment => {
                "release checks are turned off by WEAVER_UPDATE_CHECK=0"
            }
            Self::NotOfferedOnPlatform => "release checks are not offered on this platform",
        }
    }
}

// Why the last check learned nothing new.
#[derive(Debug, Clone, thiserror::Error)]
pub enum UpdateCheckFault {
    #[error("{}", .0.notice())]
    Off(ChecksOffReason),
    #[error("release API rate limit reached")]
    RateLimited,
    #[error("{0}")]
    Endpoint(Arc<dyn std::error::Error + Send + Sync>),
    #[error(transparent)]
    Fetch(FetchFailure),
    #[error("release API returned HTTP {0}")]
    Status(reqwest::StatusCode),
    #[error("release API {0}")]
    Body(BodyError),
    #[error("invalid release API response: {0}")]
    Answer(Arc<weaver_json::JsonError>),
}

// Whether a process may poll for releases, from whether it runs on Android
// and the value of `WEAVER_UPDATE_CHECK`. `None` means checks run.
fn release_checks_off(is_android: bool, env_value: Option<&str>) -> Option<ChecksOffReason> {
    if is_android {
        return Some(ChecksOffReason::NotOfferedOnPlatform);
    }
    env_value
        .is_some_and(|value| value == "0" || value.eq_ignore_ascii_case("false"))
        .then_some(ChecksOffReason::TurnedOffByEnvironment)
}

// Whether this process may poll for releases at all. Read once, at startup:
// an operator who turns the check off expects it to stay off for the run.
fn release_checks_off_here() -> Option<ChecksOffReason> {
    release_checks_off(
        cfg!(target_os = "android"),
        std::env::var(ENV_UPDATE_CHECK).ok().as_deref(),
    )
}

// Settings key holding the JSON-encoded [`PersistedUpdateState`].
const UPDATE_CHECK_SETTING_KEY: &str = "update_check_state";

// Steady-state gap between checks.
const CHECK_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

// Floor applied to every computed wait. Guarantees that no combination of
// `Retry-After`, clock movement, or arithmetic can produce a tight loop.
const MIN_CHECK_INTERVAL: Duration = Duration::from_secs(15 * 60);

// Ceiling applied to a server-provided `Retry-After`.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(24 * 60 * 60);

// Delay before the first check, so startup is never blocked on the network and
// a fleet restart does not stampede the API.
const STARTUP_DELAY: Duration = Duration::from_secs(30);

// Upper bound of the random jitter added to the startup delay.
const STARTUP_JITTER: Duration = Duration::from_secs(4 * 60);

// Per-request timeout.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);

// Cap on the response body we are willing to buffer from the API.
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

// Snapshot of what the checker currently knows about available releases.
#[derive(Debug, Clone)]
pub struct UpdateStatus {
    pub current_version: String,
    pub latest_version: Option<String>,
    pub update_available: bool,
    pub release_url: Option<String>,
    pub published_at_epoch_ms: Option<i64>,
    pub checking: bool,
    pub last_checked_at_epoch_ms: Option<i64>,
    pub last_successful_check_at_epoch_ms: Option<i64>,
    pub last_error: Option<UpdateCheckFault>,
}

impl UpdateStatus {
    fn initial(current_version: String) -> Self {
        Self {
            current_version,
            latest_version: None,
            update_available: false,
            release_url: None,
            published_at_epoch_ms: None,
            checking: false,
            last_checked_at_epoch_ms: None,
            last_successful_check_at_epoch_ms: None,
            last_error: None,
        }
    }
}

// The subset of [`UpdateStatus`] that survives a restart.
//
// Transient fields (`checking`, `last_error`) are deliberately excluded, and
// `update_available` is recomputed against the running binary on load so an
// upgraded install does not come back up still advertising the version it now
// runs. The conditional-request validator rides along so a restart revalidates
// with a `304` instead of spending a fresh rate-limit unit.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct PersistedUpdateState {
    #[serde(default)]
    latest_version: Option<String>,
    #[serde(default)]
    release_url: Option<String>,
    #[serde(default)]
    published_at_epoch_ms: Option<i64>,
    #[serde(default)]
    last_successful_check_at_epoch_ms: Option<i64>,
    #[serde(default)]
    etag: Option<String>,
}

// What a single fetch attempt produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FetchOutcome {
    // The cached validator still matches; nothing about the release changed.
    NotModified,
    // A fresh representation. `release` is `None` when the repository has no
    // stable release yet, or the newest one is a draft/prerelease.
    Fetched {
        release: Option<ReleaseInfo>,
        etag: Option<String>,
    },
    // The API asked us to back off.
    RateLimited {
        retry_after: Option<Duration>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReleaseInfo {
    pub(crate) version: String,
    pub(crate) url: Option<String>,
    pub(crate) published_at_epoch_ms: Option<i64>,
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

// Indirection over the network call so tests can drive the state machine
// deterministically under a paused clock without touching the network.
pub(crate) trait ReleaseFetcher: Send + Sync + 'static {
    fn fetch_latest<'a>(
        &'a self,
        etag: Option<&'a str>,
    ) -> BoxFuture<'a, Result<FetchOutcome, UpdateCheckFault>>;
}

#[derive(Clone)]
pub struct UpdateCheckService {
    inner: Arc<UpdateCheckInner>,
}

struct UpdateCheckInner {
    db: Database,
    fetcher: Arc<dyn ReleaseFetcher>,
    status: watch::Sender<UpdateStatus>,
    // Conditional-request validator from the last successful fetch.
    etag: std::sync::Mutex<Option<String>>,
    // Why this process does not poll, or `None` when it does.
    off: Option<ChecksOffReason>,
    // Held for the length of one check, so the background loop and an
    // operator's "check now" never fetch at the same time.
    check_lock: tokio::sync::Mutex<()>,
    // Until when the release API has asked us to back off. An operator's
    // check is refused inside this window; the background loop already
    // sleeps through it.
    backoff_until: std::sync::Mutex<Option<tokio::time::Instant>>,
    // How many passes the background loop has completed.
    ticks: watch::Sender<u64>,
}

impl UpdateCheckService {
    // Checks over Default outbound, and fails closed with it: a route that
    // carries nothing hides a release.
    pub fn new(db: Database, proxies: Arc<ProxyRuntime>) -> Self {
        let fetcher = GithubReleaseFetcher {
            proxies,
            endpoint: GITHUB_LATEST_RELEASE_ENDPOINT.to_string(),
        };
        Self::with_fetcher(db, Arc::new(fetcher))
    }

    pub(crate) fn with_fetcher(db: Database, fetcher: Arc<dyn ReleaseFetcher>) -> Self {
        Self::with_fetcher_off(db, fetcher, release_checks_off_here())
    }

    // `false` stands for the operator's `WEAVER_UPDATE_CHECK=0`.
    #[cfg(test)]
    pub(crate) fn with_fetcher_enabled(
        db: Database,
        fetcher: Arc<dyn ReleaseFetcher>,
        enabled: bool,
    ) -> Self {
        let off = (!enabled).then_some(ChecksOffReason::TurnedOffByEnvironment);
        Self::with_fetcher_off(db, fetcher, off)
    }

    pub(crate) fn with_fetcher_off(
        db: Database,
        fetcher: Arc<dyn ReleaseFetcher>,
        off: Option<ChecksOffReason>,
    ) -> Self {
        let current_version = env!("CARGO_PKG_VERSION").to_string();
        // Where release checks are not offered, a release an earlier version's
        // check recorded is not offered either.
        let persisted = match off {
            Some(ChecksOffReason::NotOfferedOnPlatform) => None,
            Some(ChecksOffReason::TurnedOffByEnvironment) | None => load_persisted_state(&db),
        };
        let mut status = UpdateStatus::initial(current_version);
        let mut etag = None;

        if let Some(persisted) = persisted {
            etag = persisted.etag;
            status.release_url = persisted.release_url;
            status.published_at_epoch_ms = persisted.published_at_epoch_ms;
            status.last_successful_check_at_epoch_ms = persisted.last_successful_check_at_epoch_ms;
            // Recomputed rather than restored: the running binary may now be
            // newer than whatever the last session recorded.
            status.update_available =
                is_newer_than_current(persisted.latest_version.as_deref(), &status.current_version);
            status.latest_version = persisted.latest_version;
        }

        if let Some(reason) = off {
            status.checking = false;
            status.last_error = Some(UpdateCheckFault::Off(reason));
        }

        let (tx, _rx) = watch::channel(status);
        Self {
            inner: Arc::new(UpdateCheckInner {
                db,
                fetcher,
                status: tx,
                etag: std::sync::Mutex::new(etag),
                off,
                check_lock: tokio::sync::Mutex::new(()),
                backoff_until: std::sync::Mutex::new(None),
                ticks: watch::channel(0).0,
            }),
        }
    }

    // Current snapshot, as served by the `updateStatus` query.
    pub fn status(&self) -> UpdateStatus {
        self.inner.status.borrow().clone()
    }

    // Receiver seeded with the current snapshot, so a new subscriber sees the
    // state immediately instead of waiting for the next transition.
    pub fn subscribe(&self) -> watch::Receiver<UpdateStatus> {
        self.inner.status.subscribe()
    }

    // Whether this process polls for releases at all.
    //
    // An operator who turned the check off gets nothing that exists only to
    // serve it — no release polling, and no upgrade-related network traffic.
    pub fn enabled(&self) -> bool {
        self.inner.off.is_none()
    }

    // Changes after every pass of the background loop, whatever it found, for
    // work that runs on the same schedule. A check that is off never ticks.
    pub fn ticks(&self) -> watch::Receiver<u64> {
        self.inner.ticks.subscribe()
    }

    // Checks on a schedule, and with each check has `runtimes` look for
    // updates of the script toolchains it installed.
    pub fn start_background_loop(&self, runtimes: Option<ScriptRuntimes>) -> JoinHandle<()> {
        let service = self.clone();
        tokio::spawn(async move {
            if let Some(reason) = service.inner.off {
                tracing::info!("{}", reason.notice());
                return;
            }
            tokio::time::sleep(startup_delay()).await;
            loop {
                let wait = match service.run_check().await {
                    Ok(retry_after) => retry_after.unwrap_or(CHECK_INTERVAL),
                    Err(error) => {
                        debug!(error = %error, "release check failed");
                        CHECK_INTERVAL
                    }
                };
                if let Some(runtimes) = &runtimes {
                    runtimes.check().await;
                }
                service.inner.ticks.send_modify(|ticks| *ticks += 1);
                tokio::time::sleep(wait.clamp(MIN_CHECK_INTERVAL, MAX_RETRY_AFTER)).await;
            }
        })
    }

    // Check now, on an operator's request, and return what the check found.
    //
    // One extra check, not a reset of the cadence: the background loop keeps
    // its own schedule. It fetches nothing while the release API has asked us
    // to back off, and a request that arrives while a check is already
    // running waits for that check rather than starting a second one. Either
    // way the caller gets the current status, whose `last_error` says why
    // nothing new was learned.
    pub async fn check_now(&self) -> UpdateStatus {
        if self.enabled() && !self.backing_off() {
            match self.inner.check_lock.try_lock() {
                Ok(_guard) => {
                    if let Err(error) = self.check_once().await {
                        debug!(error = %error, "requested release check failed");
                    }
                }
                Err(_) => drop(self.inner.check_lock.lock().await),
            }
        }
        self.status()
    }

    // Whether the release API's last answer asked us to wait, and that wait
    // has not run out yet.
    fn backing_off(&self) -> bool {
        self.backoff_remaining().is_some()
    }

    // How much of the release API's requested wait is left, if any.
    fn backoff_remaining(&self) -> Option<Duration> {
        self.inner
            .backoff_until
            .lock()
            .expect("update-check backoff poisoned")
            .and_then(|until| until.checked_duration_since(tokio::time::Instant::now()))
            .filter(|remaining| !remaining.is_zero())
    }

    // Run one check. Returns the server-requested backoff, if any.
    //
    // While an earlier answer — from this loop or from an operator's check —
    // asked us to back off, nothing is fetched and the rest of that wait is
    // returned instead.
    //
    // The `Err` arm reports the fetch failure to the caller for logging; the
    // failure has already been folded into the published status by then.
    pub(crate) async fn run_check(&self) -> Result<Option<Duration>, UpdateCheckFault> {
        if !self.enabled() {
            return Ok(None);
        }
        let _guard = self.inner.check_lock.lock().await;
        if let Some(remaining) = self.backoff_remaining() {
            return Ok(Some(remaining));
        }
        self.check_once().await
    }

    // One fetch and the status transition it produces. Callers hold
    // `check_lock`.
    async fn check_once(&self) -> Result<Option<Duration>, UpdateCheckFault> {
        self.publish(|status| status.checking = true);

        let etag = self
            .inner
            .etag
            .lock()
            .expect("update-check etag poisoned")
            .clone();
        let result = self.inner.fetcher.fetch_latest(etag.as_deref()).await;
        let now = epoch_ms_now();

        match result {
            Ok(FetchOutcome::NotModified) => {
                self.publish(|status| {
                    status.checking = false;
                    status.last_checked_at_epoch_ms = Some(now);
                    status.last_successful_check_at_epoch_ms = Some(now);
                    status.last_error = None;
                });
                self.persist();
                Ok(None)
            }
            Ok(FetchOutcome::Fetched { release, etag }) => {
                if let Some(etag) = etag {
                    *self.inner.etag.lock().expect("update-check etag poisoned") = Some(etag);
                }
                self.publish(|status| {
                    status.checking = false;
                    status.last_checked_at_epoch_ms = Some(now);
                    status.last_successful_check_at_epoch_ms = Some(now);
                    status.last_error = None;
                    match &release {
                        Some(release) => {
                            status.update_available = is_newer_than_current(
                                Some(&release.version),
                                &status.current_version,
                            );
                            status.latest_version = Some(release.version.clone());
                            status.release_url = release.url.clone();
                            status.published_at_epoch_ms = release.published_at_epoch_ms;
                        }
                        None => {
                            // A repository with no stable release yet. Report
                            // "nothing newer" without inventing a version.
                            status.update_available = false;
                            status.latest_version = None;
                            status.release_url = None;
                            status.published_at_epoch_ms = None;
                        }
                    }
                });
                self.persist();
                Ok(None)
            }
            Ok(FetchOutcome::RateLimited { retry_after }) => {
                // Rate limiting is not a state-invalidating error: the last good
                // release survives, we simply record when we tried and back off.
                let wait = retry_after
                    .unwrap_or(CHECK_INTERVAL)
                    .clamp(MIN_CHECK_INTERVAL, MAX_RETRY_AFTER);
                *self
                    .inner
                    .backoff_until
                    .lock()
                    .expect("update-check backoff poisoned") =
                    Some(tokio::time::Instant::now() + wait);
                self.publish(|status| {
                    status.checking = false;
                    status.last_checked_at_epoch_ms = Some(now);
                    status.last_error = Some(UpdateCheckFault::RateLimited);
                });
                Ok(retry_after)
            }
            Err(error) => {
                // Everything discovered previously stays exactly as it was.
                self.publish(|status| {
                    status.checking = false;
                    status.last_checked_at_epoch_ms = Some(now);
                    status.last_error = Some(error.clone());
                });
                Err(error)
            }
        }
    }

    // Apply a transition and publish it to every subscriber.
    fn publish(&self, mutate: impl FnOnce(&mut UpdateStatus)) {
        self.inner.status.send_modify(mutate);
    }

    fn persist(&self) {
        let status = self.inner.status.borrow().clone();
        let state = PersistedUpdateState {
            latest_version: status.latest_version,
            release_url: status.release_url,
            published_at_epoch_ms: status.published_at_epoch_ms,
            last_successful_check_at_epoch_ms: status.last_successful_check_at_epoch_ms,
            etag: self
                .inner
                .etag
                .lock()
                .expect("update-check etag poisoned")
                .clone(),
        };
        let Ok(encoded) = weaver_json::to_string(&state) else {
            return;
        };
        // Best-effort: a settings-write failure must not take down the loop or
        // discard the in-memory result.
        if let Err(error) = self
            .inner
            .db
            .set_setting(UPDATE_CHECK_SETTING_KEY, &encoded)
        {
            warn!(error = %error, "failed to persist release-check state");
        }
    }
}

fn load_persisted_state(db: &Database) -> Option<PersistedUpdateState> {
    match db.get_setting(UPDATE_CHECK_SETTING_KEY) {
        Ok(Some(raw)) => match weaver_json::from_str(&raw) {
            Ok(state) => Some(state),
            Err(error) => {
                warn!(error = %error, "ignoring unreadable persisted release-check state");
                None
            }
        },
        Ok(None) => None,
        Err(error) => {
            warn!(error = %error, "failed to read persisted release-check state");
            None
        }
    }
}

// Startup delay with jitter derived from the wall clock, so co-starting
// instances spread their first request instead of firing together.
fn startup_delay() -> Duration {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    let jitter = u64::from(nanos) % STARTUP_JITTER.as_secs().max(1);
    STARTUP_DELAY + Duration::from_secs(jitter)
}

fn epoch_ms_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

// The release tag that carries `version`'s assets.
//
// The in-application upgrade needs the tag, not just the version: every release
// asset URL is built from it. One function so the tag the upgrade asks for and
// the tag the release was cut as cannot drift apart.
pub fn release_tag_for_version(version: &str) -> String {
    format!("{RELEASE_TAG_PREFIX}{version}")
}

// Parse a release tag into a comparable stable version.
//
// Returns `None` for tags that are not semver, and for semver prereleases
// (`0.9.0-rc.1`) — a stable build must never be nudged onto a prerelease.
pub(crate) fn parse_stable_version(tag: &str) -> Option<semver::Version> {
    let trimmed = tag.trim();
    let stripped = trimmed
        .strip_prefix(RELEASE_TAG_PREFIX)
        .or_else(|| trimmed.strip_prefix('v'))
        .unwrap_or(trimmed);
    let version = semver::Version::parse(stripped).ok()?;
    if version.pre.is_empty() {
        Some(version)
    } else {
        None
    }
}

// `true` only when `candidate` parses as a stable release strictly newer than
// the running build. An unparseable candidate is never "newer".
pub(crate) fn is_newer_than_current(candidate: Option<&str>, current_version: &str) -> bool {
    let Some(candidate) = candidate.and_then(parse_stable_version) else {
        return false;
    };
    let Some(current) = parse_stable_version(current_version) else {
        return false;
    };
    candidate > current
}

// [`ReleaseFetcher`] pointed at the public GitHub API.
struct GithubReleaseFetcher {
    proxies: Arc<ProxyRuntime>,
    endpoint: String,
}

impl ReleaseFetcher for GithubReleaseFetcher {
    fn fetch_latest<'a>(
        &'a self,
        etag: Option<&'a str>,
    ) -> BoxFuture<'a, Result<FetchOutcome, UpdateCheckFault>> {
        Box::pin(async move {
            let url = reqwest::Url::parse(&self.endpoint)
                .map_err(|error| UpdateCheckFault::Endpoint(Arc::new(error)))?;
            let options = FetchOptions {
                label: "Release check",
                timeout: REQUEST_TIMEOUT,
                redirects: 5,
                user_agent: concat!("weaver/", env!("CARGO_PKG_VERSION")),
                https_only: false,
                allow_private_network: self.proxies.allow_private_network(),
            };
            let response = routed_fetch(
                &self.proxies,
                Consumer::Outbound,
                &url,
                &options,
                |request, _, _| {
                    let request = request
                        .header(reqwest::header::ACCEPT, "application/vnd.github+json")
                        .header("X-GitHub-Api-Version", "2022-11-28");
                    match etag {
                        Some(etag) => request.header(reqwest::header::IF_NONE_MATCH, etag),
                        None => request,
                    }
                },
            )
            .await
            .map_err(UpdateCheckFault::Fetch)?;
            let status = response.status();

            if status == reqwest::StatusCode::NOT_MODIFIED {
                return Ok(FetchOutcome::NotModified);
            }
            if is_rate_limited(&response) {
                return Ok(FetchOutcome::RateLimited {
                    retry_after: retry_after_from_headers(response.headers()),
                });
            }
            if !status.is_success() {
                return Err(UpdateCheckFault::Status(status));
            }

            let etag = response
                .headers()
                .get(reqwest::header::ETAG)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            let body = read_body(response, MAX_RESPONSE_BYTES as u64)
                .await
                .map_err(UpdateCheckFault::Body)?;
            let release = parse_release_payload(&body)?;
            Ok(FetchOutcome::Fetched { release, etag })
        })
    }
}

// GitHub signals an exhausted quota as `403`/`429` with `x-ratelimit-remaining: 0`.
fn is_rate_limited(response: &reqwest::Response) -> bool {
    if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return true;
    }
    response.status() == reqwest::StatusCode::FORBIDDEN
        && response
            .headers()
            .get("x-ratelimit-remaining")
            .and_then(|value| value.to_str().ok())
            .map(|value| value.trim() == "0")
            .unwrap_or(false)
}

// `Retry-After` is either delta-seconds or an HTTP-date; both forms are
// accepted, and GitHub's `x-ratelimit-reset` epoch is used as a fallback.
pub(crate) fn retry_after_from_headers(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    if let Some(value) = headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
    {
        let value = value.trim();
        if let Ok(seconds) = value.parse::<u64>() {
            return Some(Duration::from_secs(seconds).min(MAX_RETRY_AFTER));
        }
        if let Ok(when) = httpdate::parse_http_date(value) {
            return Some(
                when.duration_since(SystemTime::now())
                    .unwrap_or_default()
                    .min(MAX_RETRY_AFTER),
            );
        }
    }

    let reset = headers
        .get("x-ratelimit-reset")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse::<u64>().ok())?;
    let reset_at = UNIX_EPOCH + Duration::from_secs(reset);
    Some(
        reset_at
            .duration_since(SystemTime::now())
            .unwrap_or_default()
            .min(MAX_RETRY_AFTER),
    )
}

// Extract the stable release from a `releases/latest` payload.
//
// `Ok(None)` means "the payload is valid but describes nothing we would offer"
// — a draft, a prerelease, or a tag that is not stable semver.
pub(crate) fn parse_release_payload(body: &[u8]) -> Result<Option<ReleaseInfo>, UpdateCheckFault> {
    let payload: weaver_json::Value =
        weaver_json::from_slice(body).map_err(|error| UpdateCheckFault::Answer(Arc::new(error)))?;

    if payload
        .get("draft")
        .and_then(weaver_json::Value::as_bool)
        .unwrap_or(false)
        || payload
            .get("prerelease")
            .and_then(weaver_json::Value::as_bool)
            .unwrap_or(false)
    {
        return Ok(None);
    }

    let Some(tag) = payload.get("tag_name").and_then(weaver_json::Value::as_str) else {
        return Ok(None);
    };
    let Some(version) = parse_stable_version(tag) else {
        return Ok(None);
    };

    let url = payload
        .get("html_url")
        .and_then(weaver_json::Value::as_str)
        .map(str::to_string);
    let published_at_epoch_ms = payload
        .get("published_at")
        .and_then(weaver_json::Value::as_str)
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
        .map(|value| value.timestamp_millis());

    Ok(Some(ReleaseInfo {
        version: version.to_string(),
        url,
        published_at_epoch_ms,
    }))
}

#[cfg(test)]
mod tests;
