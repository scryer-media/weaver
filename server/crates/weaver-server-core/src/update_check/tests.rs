// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

// Definitely newer than any version this project will ship from this branch.
const FUTURE_VERSION: &str = "99.0.0";
// Definitely older than the running build.
const ANCIENT_VERSION: &str = "0.0.1";

// Scripted [`ReleaseFetcher`]: hands back queued outcomes in order, repeating
// the last one once the script is exhausted, and records what it was called
// with. No socket is ever opened.
struct ScriptedFetcher {
    outcomes: Mutex<VecDeque<Result<FetchOutcome, UpdateCheckFault>>>,
    last: Mutex<Result<FetchOutcome, UpdateCheckFault>>,
    calls: AtomicUsize,
    observed_etags: Mutex<Vec<Option<String>>>,
}

impl ScriptedFetcher {
    fn new(outcomes: Vec<Result<FetchOutcome, UpdateCheckFault>>) -> Arc<Self> {
        let last = outcomes
            .last()
            .cloned()
            .unwrap_or(Ok(FetchOutcome::NotModified));
        Arc::new(Self {
            outcomes: Mutex::new(outcomes.into()),
            last: Mutex::new(last),
            calls: AtomicUsize::new(0),
            observed_etags: Mutex::new(Vec::new()),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn observed_etags(&self) -> Vec<Option<String>> {
        self.observed_etags.lock().unwrap().clone()
    }
}

impl ReleaseFetcher for ScriptedFetcher {
    fn fetch_latest<'a>(
        &'a self,
        etag: Option<&'a str>,
    ) -> BoxFuture<'a, Result<FetchOutcome, UpdateCheckFault>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.observed_etags
            .lock()
            .unwrap()
            .push(etag.map(str::to_string));
        let next = self.outcomes.lock().unwrap().pop_front();
        let outcome = match next {
            Some(outcome) => {
                *self.last.lock().unwrap() = outcome.clone();
                outcome
            }
            None => self.last.lock().unwrap().clone(),
        };
        Box::pin(async move { outcome })
    }
}

fn fetched(version: &str) -> Result<FetchOutcome, UpdateCheckFault> {
    Ok(FetchOutcome::Fetched {
        release: Some(ReleaseInfo {
            version: version.to_string(),
            url: Some(format!(
                "https://github.com/scryer-media/weaver/releases/tag/weaver-v{version}"
            )),
            published_at_epoch_ms: Some(1_700_000_000_000),
        }),
        etag: Some(format!("\"etag-{version}\"")),
    })
}

fn service_with(
    outcomes: Vec<Result<FetchOutcome, UpdateCheckFault>>,
) -> (UpdateCheckService, Arc<ScriptedFetcher>) {
    let db = Database::open_in_memory().expect("in-memory database");
    let fetcher = ScriptedFetcher::new(outcomes);
    let service = UpdateCheckService::with_fetcher(db, fetcher.clone());
    (service, fetcher)
}

// --- version comparison -------------------------------------------------

#[test]
fn stable_tags_parse_with_and_without_release_prefix() {
    assert_eq!(
        parse_stable_version("weaver-v1.2.3"),
        Some(semver::Version::new(1, 2, 3))
    );
    assert_eq!(
        parse_stable_version("v1.2.3"),
        Some(semver::Version::new(1, 2, 3))
    );
    assert_eq!(
        parse_stable_version("1.2.3"),
        Some(semver::Version::new(1, 2, 3))
    );
    assert_eq!(parse_stable_version("not-a-version"), None);
}

#[test]
fn prerelease_tags_are_never_stable_versions() {
    assert_eq!(parse_stable_version("weaver-v1.2.3-rc.1"), None);
    assert_eq!(parse_stable_version("weaver-v1.2.3-beta"), None);
    // Build metadata is not a prerelease and stays eligible.
    assert!(parse_stable_version("weaver-v1.2.3+build.7").is_some());
}

#[test]
fn only_strictly_newer_stable_versions_count_as_updates() {
    assert!(is_newer_than_current(Some("weaver-v1.2.4"), "1.2.3"));
    assert!(is_newer_than_current(Some("weaver-v2.0.0"), "1.9.9"));
    assert!(!is_newer_than_current(Some("weaver-v1.2.3"), "1.2.3"));
    assert!(!is_newer_than_current(Some("weaver-v1.2.2"), "1.2.3"));
    // A newer prerelease must not trigger an update on a stable build.
    assert!(!is_newer_than_current(Some("weaver-v1.3.0-rc.1"), "1.2.3"));
    assert!(!is_newer_than_current(None, "1.2.3"));
    assert!(!is_newer_than_current(Some("garbage"), "1.2.3"));
}

// --- payload parsing ----------------------------------------------------

#[test]
fn release_payload_yields_version_url_and_publish_time() {
    let body = br#"{
        "tag_name": "weaver-v1.4.0",
        "html_url": "https://github.com/scryer-media/weaver/releases/tag/weaver-v1.4.0",
        "published_at": "2026-01-02T03:04:05Z",
        "draft": false,
        "prerelease": false
    }"#;
    let release = parse_release_payload(body)
        .expect("parses")
        .expect("stable");
    assert_eq!(release.version, "1.4.0");
    assert_eq!(
        release.url.as_deref(),
        Some("https://github.com/scryer-media/weaver/releases/tag/weaver-v1.4.0")
    );
    assert_eq!(release.published_at_epoch_ms, Some(1_767_323_045_000));
}

#[test]
fn draft_and_prerelease_payloads_are_ignored() {
    let draft = br#"{"tag_name": "weaver-v1.4.0", "draft": true, "prerelease": false}"#;
    assert_eq!(parse_release_payload(draft).expect("parses"), None);

    let prerelease = br#"{"tag_name": "weaver-v1.4.0", "draft": false, "prerelease": true}"#;
    assert_eq!(parse_release_payload(prerelease).expect("parses"), None);

    let pre_tag = br#"{"tag_name": "weaver-v1.4.0-rc.1", "draft": false, "prerelease": false}"#;
    assert_eq!(parse_release_payload(pre_tag).expect("parses"), None);

    assert!(parse_release_payload(b"not json").is_err());
}

// --- retry-after --------------------------------------------------------

#[test]
fn retry_after_accepts_delta_seconds_and_http_dates() {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(reqwest::header::RETRY_AFTER, "120".parse().unwrap());
    assert_eq!(
        retry_after_from_headers(&headers),
        Some(Duration::from_secs(120))
    );

    // HTTP-date form: httpdate parses it and we take the remaining delta.
    let when = SystemTime::now() + Duration::from_secs(600);
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::RETRY_AFTER,
        httpdate::fmt_http_date(when).parse().unwrap(),
    );
    let parsed = retry_after_from_headers(&headers).expect("http-date retry-after");
    assert!(
        parsed > Duration::from_secs(540) && parsed <= Duration::from_secs(600),
        "unexpected retry-after {parsed:?}"
    );

    // A past date clamps to zero rather than underflowing.
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::RETRY_AFTER,
        httpdate::fmt_http_date(SystemTime::now() - Duration::from_secs(600))
            .parse()
            .unwrap(),
    );
    assert_eq!(retry_after_from_headers(&headers), Some(Duration::ZERO));

    // Falls back to GitHub's reset epoch when Retry-After is absent.
    let reset = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 300;
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert("x-ratelimit-reset", reset.to_string().parse().unwrap());
    assert!(
        retry_after_from_headers(&headers).expect("reset fallback") <= Duration::from_secs(300)
    );

    assert_eq!(
        retry_after_from_headers(&reqwest::header::HeaderMap::new()),
        None
    );
}

// --- watch-channel semantics --------------------------------------------

#[tokio::test(start_paused = true)]
async fn subscriber_sees_initial_snapshot_before_any_change() {
    let (service, _fetcher) = service_with(vec![fetched(FUTURE_VERSION)]);

    let receiver = service.subscribe();
    let initial = receiver.borrow().clone();
    assert_eq!(initial.current_version, env!("CARGO_PKG_VERSION"));
    assert!(!initial.update_available);
    assert_eq!(initial.latest_version, None);
    assert!(!initial.checking);
    assert_eq!(format!("{initial:?}"), format!("{:?}", service.status()));
}

#[tokio::test(start_paused = true)]
async fn every_transition_is_published_to_subscribers() {
    let (service, _fetcher) = service_with(vec![fetched(FUTURE_VERSION)]);
    let mut receiver = service.subscribe();

    service.run_check().await.expect("check succeeds");

    assert!(receiver.changed().await.is_ok());
    let status = receiver.borrow_and_update().clone();
    assert!(status.update_available);
    assert_eq!(status.latest_version.as_deref(), Some(FUTURE_VERSION));
    assert!(!status.checking, "checking must be cleared once settled");
}

// --- check outcomes -----------------------------------------------------

#[tokio::test(start_paused = true)]
async fn newer_stable_release_sets_update_available() {
    let (service, _fetcher) = service_with(vec![fetched(FUTURE_VERSION)]);

    service.run_check().await.expect("check succeeds");

    let status = service.status();
    assert!(status.update_available);
    assert_eq!(status.latest_version.as_deref(), Some(FUTURE_VERSION));
    assert!(status.release_url.is_some());
    assert_eq!(status.published_at_epoch_ms, Some(1_700_000_000_000));
    assert!(status.last_error.is_none());
    assert!(status.last_successful_check_at_epoch_ms.is_some());
}

#[tokio::test(start_paused = true)]
async fn older_release_does_not_set_update_available() {
    let (service, _fetcher) = service_with(vec![fetched(ANCIENT_VERSION)]);

    service.run_check().await.expect("check succeeds");

    let status = service.status();
    assert!(!status.update_available);
    assert_eq!(status.latest_version.as_deref(), Some(ANCIENT_VERSION));
}

#[tokio::test(start_paused = true)]
async fn fetch_error_preserves_the_last_good_result() {
    let (service, _fetcher) = service_with(vec![
        fetched(FUTURE_VERSION),
        Err(UpdateCheckFault::Body(BodyError::Broken)),
    ]);

    service.run_check().await.expect("first check succeeds");
    let good = service.status();
    let first_success_at = good.last_successful_check_at_epoch_ms;

    service.run_check().await.expect_err("second check fails");

    let after_failure = service.status();
    assert_eq!(
        after_failure
            .last_error
            .as_ref()
            .map(|fault| fault.to_string())
            .as_deref(),
        Some("release API body read failed")
    );
    // Everything discovered by the good check is untouched.
    assert_eq!(after_failure.latest_version, good.latest_version);
    assert_eq!(after_failure.update_available, good.update_available);
    assert_eq!(after_failure.release_url, good.release_url);
    assert_eq!(
        after_failure.published_at_epoch_ms,
        good.published_at_epoch_ms
    );
    assert_eq!(
        after_failure.last_successful_check_at_epoch_ms, first_success_at,
        "a failure must not advance the last-successful marker"
    );
    assert!(!after_failure.checking);
}

#[tokio::test(start_paused = true)]
async fn rate_limit_backs_off_without_discarding_state() {
    let (service, _fetcher) = service_with(vec![
        fetched(FUTURE_VERSION),
        Ok(FetchOutcome::RateLimited {
            retry_after: Some(Duration::from_secs(1800)),
        }),
    ]);

    service.run_check().await.expect("first check succeeds");
    let retry_after = service
        .run_check()
        .await
        .expect("rate limit is not an error");

    assert_eq!(retry_after, Some(Duration::from_secs(1800)));
    let status = service.status();
    assert_eq!(status.latest_version.as_deref(), Some(FUTURE_VERSION));
    assert!(status.update_available);
    assert!(status.last_error.is_some());
}

#[tokio::test(start_paused = true)]
async fn not_modified_refreshes_timestamps_and_reuses_the_etag() {
    let (service, fetcher) =
        service_with(vec![fetched(FUTURE_VERSION), Ok(FetchOutcome::NotModified)]);

    service.run_check().await.expect("first check succeeds");
    service.run_check().await.expect("revalidation succeeds");

    let observed = fetcher.observed_etags();
    assert_eq!(observed[0], None, "first check has no validator yet");
    assert_eq!(
        observed[1].as_deref(),
        Some(format!("\"etag-{FUTURE_VERSION}\"").as_str()),
        "the stored validator must be replayed as If-None-Match"
    );

    let status = service.status();
    assert_eq!(status.latest_version.as_deref(), Some(FUTURE_VERSION));
    assert!(status.last_error.is_none());
    assert!(status.last_successful_check_at_epoch_ms.is_some());
}

// --- persistence --------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn last_good_result_survives_a_restart() {
    let db = Database::open_in_memory().expect("in-memory database");
    let service = UpdateCheckService::with_fetcher(
        db.clone(),
        ScriptedFetcher::new(vec![fetched(FUTURE_VERSION)]),
    );
    service.run_check().await.expect("check succeeds");

    // A fresh service over the same database is the restart.
    let restarted = UpdateCheckService::with_fetcher(
        db.clone(),
        ScriptedFetcher::new(vec![Ok(FetchOutcome::NotModified)]),
    );
    let status = restarted.status();
    assert_eq!(status.latest_version.as_deref(), Some(FUTURE_VERSION));
    assert!(status.update_available);
    assert!(status.release_url.is_some());
    assert!(status.last_successful_check_at_epoch_ms.is_some());
    assert!(
        status.last_error.is_none() && !status.checking,
        "transient fields must not be restored"
    );

    // The persisted validator is replayed, so the first post-restart request is
    // conditional.
    restarted.run_check().await.expect("revalidation succeeds");
}

#[tokio::test(start_paused = true)]
async fn a_release_no_longer_newer_than_the_build_clears_update_available() {
    let db = Database::open_in_memory().expect("in-memory database");
    // Persist a state whose recorded release is older than the running build,
    // as it would be after the user upgrades into that release.
    let stale = store::Found {
        latest_version: Some(ANCIENT_VERSION.into()),
        release_url: Some(
            "https://github.com/scryer-media/weaver/releases/tag/weaver-v0.0.1".into(),
        ),
        published_at_epoch_ms: Some(1_700_000_000_000),
        last_successful_check_at_epoch_ms: Some(1_700_000_000_000),
        etag: Some("\"stale\"".into()),
    };
    store::save(&db, stale).expect("seed persisted state");

    let service = UpdateCheckService::with_fetcher(
        db,
        ScriptedFetcher::new(vec![Ok(FetchOutcome::NotModified)]),
    );

    let status = service.status();
    assert_eq!(status.latest_version.as_deref(), Some(ANCIENT_VERSION));
    assert!(
        !status.update_available,
        "update_available is recomputed against the running binary on load"
    );
}

// --- loop scheduling ----------------------------------------------------
//
// The startup delay carries jitter, so every check has an *interval* of valid
// firing times rather than a single instant. These tests assert against the
// bounds of those intervals — anchored to absolute deadlines from a fixed
// origin, never to cumulative relative sleeps — so a wide or narrow jitter draw
// cannot flip the result.

// Margin used to step just inside or just past a bound.
const MARGIN: Duration = Duration::from_secs(2);

// Earliest and latest instant at which check `n` (1-based) can fire, given a
// steady-state gap of `gap` between checks.
fn check_window(n: u32, gap: Duration) -> (Duration, Duration) {
    let earliest = STARTUP_DELAY + gap * (n - 1);
    let latest = STARTUP_DELAY + STARTUP_JITTER + gap * (n - 1);
    (earliest, latest)
}

#[tokio::test(start_paused = true)]
async fn background_loop_waits_out_the_startup_delay_then_repeats_on_the_interval() {
    let (service, fetcher) = service_with(vec![Ok(FetchOutcome::NotModified)]);

    let origin = tokio::time::Instant::now();
    let task = service.start_background_loop(None);

    // Nothing fires before the startup delay elapses.
    let (first_earliest, first_latest) = check_window(1, CHECK_INTERVAL);
    tokio::time::sleep_until(origin + first_earliest - MARGIN).await;
    assert_eq!(
        fetcher.calls(),
        0,
        "startup delay must gate the first check"
    );

    // Past the delay plus the maximum jitter, exactly one check has run.
    tokio::time::sleep_until(origin + first_latest + MARGIN).await;
    assert_eq!(fetcher.calls(), 1);

    // The steady-state cadence is CHECK_INTERVAL, not a tight loop: nothing
    // extra fires before the second window opens.
    let (second_earliest, second_latest) = check_window(2, CHECK_INTERVAL);
    tokio::time::sleep_until(origin + second_earliest - MARGIN).await;
    assert_eq!(fetcher.calls(), 1, "loop must not re-check early");

    tokio::time::sleep_until(origin + second_latest + MARGIN).await;
    assert_eq!(fetcher.calls(), 2);

    let (third_earliest, third_latest) = check_window(3, CHECK_INTERVAL);
    tokio::time::sleep_until(origin + third_earliest - MARGIN).await;
    assert_eq!(fetcher.calls(), 2, "cadence must hold across iterations");

    tokio::time::sleep_until(origin + third_latest + MARGIN).await;
    assert_eq!(fetcher.calls(), 3);

    task.abort();
}

// Counts what the toolchains' publishers are asked, and answers nothing.
#[derive(Default)]
struct CountedListings(AtomicUsize);

#[async_trait::async_trait]
impl crate::script_runtimes::Source for CountedListings {
    async fn listing(
        &self,
        _: &str,
        _: u64,
    ) -> Result<Vec<u8>, crate::script_runtimes::FetchError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(crate::script_runtimes::FetchError::Status(503))
    }
    async fn archive(
        &self,
        _: &str,
    ) -> Result<Box<dyn crate::script_runtimes::Archive>, crate::script_runtimes::FetchError> {
        unreachable!("nothing is listed")
    }
}

#[tokio::test(start_paused = true)]
async fn each_scheduled_check_looks_for_updates_of_the_installed_toolchains() {
    use crate::script_runtimes::{Arch, Libc, Platform, RUNTIMES_DIR, Runtime, ScriptRuntimes};

    let data = tempfile::tempdir().unwrap();
    let go = data.path().join(RUNTIMES_DIR).join("go");
    std::fs::create_dir_all(go.join("1.27.4/bin")).unwrap();
    std::fs::write(go.join("1.27.4/bin/go"), "").unwrap();
    std::fs::write(go.join("current"), "1.27.4\n").unwrap();

    let (service, _) = service_with(vec![Err(UpdateCheckFault::Body(BodyError::Broken))]);
    let listings = Arc::new(CountedListings::default());
    let db = Database::open_in_memory().unwrap();
    let platform = Platform::Linux(Arch::X86_64, Libc::Musl);
    let runtimes = ScriptRuntimes::open(
        data.path(),
        platform,
        listings.clone(),
        Arc::new(weaver_server_db::persistence::connection::Database::clone(
            &db,
        )),
    )
    .unwrap();
    runtimes.set_auto_update(Runtime::Go, true).await.unwrap();

    let origin = tokio::time::Instant::now();
    let task = service.start_background_loop(Some(runtimes));
    for n in 1..=3 {
        let (earliest, latest) = check_window(n, CHECK_INTERVAL);
        tokio::time::sleep_until(origin + earliest - MARGIN).await;
        assert_eq!(listings.0.load(Ordering::SeqCst), n as usize - 1);
        tokio::time::sleep_until(origin + latest + MARGIN).await;
        assert_eq!(listings.0.load(Ordering::SeqCst), n as usize);
    }
    task.abort();

    // What the operator chose is kept.
    let reopened = ScriptRuntimes::open(
        data.path(),
        platform,
        listings,
        Arc::new(weaver_server_db::persistence::connection::Database::clone(
            &db,
        )),
    )
    .unwrap();
    assert!(reopened.states()[1].auto_update);
}

#[tokio::test(start_paused = true)]
async fn a_failing_check_still_waits_a_full_interval() {
    let (service, fetcher) = service_with(vec![Err(UpdateCheckFault::Body(BodyError::Broken))]);

    let origin = tokio::time::Instant::now();
    let task = service.start_background_loop(None);

    let (_, first_latest) = check_window(1, CHECK_INTERVAL);
    tokio::time::sleep_until(origin + first_latest + MARGIN).await;
    assert_eq!(fetcher.calls(), 1);

    // A failure must never degrade into a retry storm.
    let (second_earliest, second_latest) = check_window(2, CHECK_INTERVAL);
    tokio::time::sleep_until(origin + second_earliest - MARGIN).await;
    assert_eq!(fetcher.calls(), 1, "failures must not tighten the loop");

    tokio::time::sleep_until(origin + second_latest + MARGIN).await;
    assert_eq!(fetcher.calls(), 2);

    task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_short_retry_after_is_floored_to_the_minimum_interval() {
    let (service, fetcher) = service_with(vec![Ok(FetchOutcome::RateLimited {
        retry_after: Some(Duration::from_secs(1)),
    })]);

    let origin = tokio::time::Instant::now();
    let task = service.start_background_loop(None);

    let (_, first_latest) = check_window(1, MIN_CHECK_INTERVAL);
    tokio::time::sleep_until(origin + first_latest + MARGIN).await;
    assert_eq!(fetcher.calls(), 1);

    // A one-second Retry-After must not be honoured literally: the next check
    // is held back to the floor, not the value the server asked for.
    let (second_earliest, second_latest) = check_window(2, MIN_CHECK_INTERVAL);
    tokio::time::sleep_until(origin + second_earliest - MARGIN).await;
    assert_eq!(fetcher.calls(), 1, "retry-after must be floored");

    tokio::time::sleep_until(origin + second_latest + MARGIN).await;
    assert_eq!(fetcher.calls(), 2);

    task.abort();
}

#[test]
fn startup_delay_always_falls_inside_the_jitter_window() {
    for _ in 0..64 {
        let delay = startup_delay();
        assert!(delay >= STARTUP_DELAY);
        assert!(delay < STARTUP_DELAY + STARTUP_JITTER);
    }
}

#[tokio::test(start_paused = true)]
async fn a_disabled_check_never_polls_and_says_so() {
    let db = Database::open_in_memory().expect("in-memory database");
    let fetcher = ScriptedFetcher::new(vec![fetched(FUTURE_VERSION)]);
    let service = UpdateCheckService::with_fetcher_enabled(db, fetcher.clone(), false);

    assert_eq!(
        service
            .status()
            .last_error
            .map(|fault| fault.to_string())
            .as_deref(),
        Some(ChecksOffReason::TurnedOffByEnvironment.notice())
    );
    assert!(!service.status().checking);

    let ticks = service.ticks();
    let task = service.start_background_loop(None);
    tokio::time::advance(CHECK_INTERVAL * 4).await;
    assert!(service.run_check().await.unwrap().is_none());

    assert_eq!(fetcher.calls(), 0, "a disabled check opens no request");
    assert!(
        !ticks.has_changed().unwrap(),
        "a disabled check never ticks"
    );
    assert!(!service.status().update_available);
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn every_background_pass_ticks_whatever_it_found() {
    let (service, fetcher) = enabled_service_with(vec![
        Err(UpdateCheckFault::Body(BodyError::Broken)),
        Ok(FetchOutcome::RateLimited { retry_after: None }),
        Ok(FetchOutcome::NotModified),
    ]);
    let mut ticks = service.ticks();
    // An operator's check is not a pass of the loop.
    service.check_now().await;
    assert!(!ticks.has_changed().unwrap());

    let task = service.start_background_loop(None);
    for pass in 1..=2 {
        ticks.changed().await.unwrap();
        assert_eq!(*ticks.borrow_and_update(), pass);
        assert_eq!(fetcher.calls() as u64, pass + 1);
    }
    task.abort();
}

// --- operator-requested checks ------------------------------------------

fn enabled_service_with(
    outcomes: Vec<Result<FetchOutcome, UpdateCheckFault>>,
) -> (UpdateCheckService, Arc<ScriptedFetcher>) {
    let db = Database::open_in_memory().expect("in-memory database");
    let fetcher = ScriptedFetcher::new(outcomes);
    let service = UpdateCheckService::with_fetcher_enabled(db, fetcher.clone(), true);
    (service, fetcher)
}

#[tokio::test(start_paused = true)]
async fn check_now_fetches_and_returns_what_it_found() {
    let (service, fetcher) = enabled_service_with(vec![fetched(FUTURE_VERSION)]);

    let status = service.check_now().await;

    assert_eq!(fetcher.calls(), 1);
    assert_eq!(status.latest_version.as_deref(), Some(FUTURE_VERSION));
    assert!(status.update_available);
    assert!(!status.checking);
    assert_eq!(format!("{status:?}"), format!("{:?}", service.status()));
}

#[tokio::test(start_paused = true)]
async fn check_now_waits_out_a_rate_limit_backoff() {
    let (service, fetcher) = enabled_service_with(vec![
        Ok(FetchOutcome::RateLimited {
            retry_after: Some(Duration::from_secs(1800)),
        }),
        fetched(FUTURE_VERSION),
    ]);

    service
        .run_check()
        .await
        .expect("rate limit is not an error");
    let during = service.check_now().await;
    assert_eq!(fetcher.calls(), 1, "no fetch inside the backoff window");
    assert_eq!(
        during
            .last_error
            .as_ref()
            .map(|fault| fault.to_string())
            .as_deref(),
        Some("release API rate limit reached")
    );

    tokio::time::advance(Duration::from_secs(1800)).await;
    let after = service.check_now().await;
    assert_eq!(fetcher.calls(), 2);
    assert_eq!(after.latest_version.as_deref(), Some(FUTURE_VERSION));
    assert!(after.last_error.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_background_check_honours_a_backoff_an_operator_check_received() {
    let (service, fetcher) = enabled_service_with(vec![
        Ok(FetchOutcome::RateLimited {
            retry_after: Some(Duration::from_secs(24 * 3600)),
        }),
        fetched(FUTURE_VERSION),
    ]);

    service.check_now().await;
    assert_eq!(fetcher.calls(), 1);

    tokio::time::advance(Duration::from_secs(3600)).await;
    let wait = service
        .run_check()
        .await
        .expect("a held-back check is not an error");
    assert_eq!(fetcher.calls(), 1, "no fetch inside the backoff window");
    assert_eq!(wait, Some(Duration::from_secs(23 * 3600)));

    tokio::time::advance(Duration::from_secs(23 * 3600)).await;
    service.run_check().await.expect("check after the backoff");
    assert_eq!(fetcher.calls(), 2);
    assert_eq!(
        service.status().latest_version.as_deref(),
        Some(FUTURE_VERSION)
    );
}

#[tokio::test(start_paused = true)]
async fn check_now_never_polls_when_checks_are_off() {
    let db = Database::open_in_memory().expect("in-memory database");
    let fetcher = ScriptedFetcher::new(vec![fetched(FUTURE_VERSION)]);
    let service = UpdateCheckService::with_fetcher_enabled(db, fetcher.clone(), false);

    let status = service.check_now().await;

    assert_eq!(fetcher.calls(), 0);
    assert_eq!(
        status
            .last_error
            .as_ref()
            .map(|fault| fault.to_string())
            .as_deref(),
        Some(ChecksOffReason::TurnedOffByEnvironment.notice())
    );
}

// --- where checks are off -----------------------------------------------

#[test]
fn checks_run_unless_the_environment_or_the_platform_turns_them_off() {
    assert_eq!(release_checks_off(false, None), None);
    assert_eq!(release_checks_off(false, Some("1")), None);
    assert_eq!(release_checks_off(false, Some("true")), None);
    for value in ["0", "false", "FALSE"] {
        assert_eq!(
            release_checks_off(false, Some(value)),
            Some(ChecksOffReason::TurnedOffByEnvironment)
        );
    }
    for value in [None, Some("1"), Some("0")] {
        assert_eq!(
            release_checks_off(true, value),
            Some(ChecksOffReason::NotOfferedOnPlatform),
            "Android never checks, whatever the environment says"
        );
    }
}

#[test]
fn each_reason_has_its_own_notice() {
    assert_eq!(
        ChecksOffReason::TurnedOffByEnvironment.notice(),
        "release checks are turned off by WEAVER_UPDATE_CHECK=0"
    );
    assert_ne!(
        ChecksOffReason::NotOfferedOnPlatform.notice(),
        ChecksOffReason::TurnedOffByEnvironment.notice()
    );
}

#[tokio::test(start_paused = true)]
async fn where_checks_are_not_offered_nothing_polls_and_no_stored_release_shows() {
    let db = Database::open_in_memory().expect("in-memory database");
    // A release an earlier version's check recorded.
    let recorded = store::Found {
        latest_version: Some(FUTURE_VERSION.into()),
        release_url: Some(
            "https://github.com/scryer-media/weaver/releases/tag/weaver-v99.0.0".into(),
        ),
        published_at_epoch_ms: Some(1_700_000_000_000),
        last_successful_check_at_epoch_ms: Some(1_700_000_000_000),
        etag: Some("\"recorded\"".into()),
    };
    store::save(&db, recorded).expect("seed persisted state");
    let fetcher = ScriptedFetcher::new(vec![fetched(FUTURE_VERSION)]);
    let service = UpdateCheckService::with_fetcher_off(
        db,
        fetcher.clone(),
        Some(ChecksOffReason::NotOfferedOnPlatform),
    );

    let status = service.status();
    assert!(!service.enabled());
    assert!(!status.update_available);
    assert!(status.latest_version.is_none());
    assert!(status.release_url.is_none());
    assert_eq!(
        status
            .last_error
            .as_ref()
            .map(|fault| fault.to_string())
            .as_deref(),
        Some(ChecksOffReason::NotOfferedOnPlatform.notice())
    );

    let task = service.start_background_loop(None);
    tokio::time::advance(CHECK_INTERVAL * 4).await;
    assert!(service.run_check().await.unwrap().is_none());
    let checked = service.check_now().await;

    assert_eq!(
        fetcher.calls(),
        0,
        "no request at start-up, on the loop or on request"
    );
    assert!(!checked.update_available);
    assert!(checked.release_url.is_none());
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn turned_off_by_the_environment_still_shows_the_stored_release() {
    let db = Database::open_in_memory().expect("in-memory database");
    let recorded = store::Found {
        latest_version: Some(FUTURE_VERSION.into()),
        release_url: Some(
            "https://github.com/scryer-media/weaver/releases/tag/weaver-v99.0.0".into(),
        ),
        ..Default::default()
    };
    store::save(&db, recorded).expect("seed persisted state");
    let service = UpdateCheckService::with_fetcher_off(
        db,
        ScriptedFetcher::new(vec![fetched(FUTURE_VERSION)]),
        Some(ChecksOffReason::TurnedOffByEnvironment),
    );

    let status = service.status();
    assert!(status.update_available);
    assert!(status.release_url.is_some());
}

#[tokio::test]
async fn a_text_past_its_bound_is_not_kept_and_costs_the_rest_nothing() {
    let db = Database::open_in_memory().expect("in-memory database");
    assert!(store::load(&db).is_none());
    let found = store::Found {
        latest_version: Some(FUTURE_VERSION.into()),
        etag: Some("e".repeat(4096)),
        published_at_epoch_ms: Some(5),
        ..Default::default()
    };
    store::save(&db, found).expect("the rest is saved");
    let kept = store::load(&db).expect("a row");
    assert_eq!(kept.latest_version.as_deref(), Some(FUTURE_VERSION));
    assert_eq!(kept.published_at_epoch_ms, Some(5));
    assert_eq!(kept.etag, None);
}

// --- the fetch over Default outbound -------------------------------------

const RELEASE_PAYLOAD: &str = r#"{
    "tag_name": "weaver-v1.4.0",
    "html_url": "https://github.com/scryer-media/weaver/releases/tag/weaver-v1.4.0",
    "published_at": "2026-01-02T03:04:05Z",
    "draft": false,
    "prerelease": false
}"#;

type Hosts = Arc<Mutex<Vec<String>>>;

// Serves the release payload, and logs each request's Host.
async fn release_origin() -> (std::net::SocketAddr, Hosts, tokio::task::JoinHandle<()>) {
    let hosts: Hosts = Arc::default();
    let log = hosts.clone();
    let app = axum::Router::new().route(
        "/releases/latest",
        axum::routing::get(move |headers: axum::http::HeaderMap| {
            let log = log.clone();
            async move {
                let host = headers[axum::http::header::HOST].to_str().unwrap();
                log.lock().unwrap().push(host.to_owned());
                RELEASE_PAYLOAD
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (addr, hosts, task)
}

async fn connect_proxy(
    mapping: std::collections::HashMap<(String, u16), std::net::SocketAddr>,
) -> weaver_tunnel::test_support::proxy::ProxyServerDouble {
    weaver_tunnel::test_support::proxy::ProxyServerDouble::start(
        weaver_tunnel::transport::TransportKind::HttpConnect,
        None,
        mapping,
    )
    .await
}

#[tokio::test]
async fn the_release_check_goes_through_the_outbound_proxy() {
    let (origin, hosts, task) = release_origin().await;
    let proxy = connect_proxy([(("release.invalid".to_owned(), 80), origin)].into()).await;
    let runtime = crate::proxies::outbound_only_through(
        crate::proxies::ProxyKind::HttpConnect,
        proxy.addr.port(),
    );
    let fetcher = GithubReleaseFetcher {
        proxies: runtime.clone(),
        endpoint: "http://release.invalid/releases/latest".into(),
    };
    let outcome = fetcher.fetch_latest(None).await.unwrap();
    let FetchOutcome::Fetched {
        release: Some(release),
        ..
    } = outcome
    else {
        panic!("{outcome:?}");
    };
    assert_eq!(release.version, "1.4.0");
    assert_eq!(
        proxy.targets.lock().unwrap().clone(),
        [("release.invalid".to_owned(), 80)]
    );
    assert_eq!(hosts.lock().unwrap().clone(), ["release.invalid"]);
    runtime.stop_all().await;
    task.abort();
}

// A release check that cannot go the way its route says reports nothing
// rather than leave Weaver directly.
#[tokio::test]
async fn the_release_check_fails_closed_when_the_outbound_proxy_fails() {
    let (origin, hosts, task) = release_origin().await;
    let proxy = connect_proxy(Default::default()).await;
    let runtime = crate::proxies::outbound_only_through(
        crate::proxies::ProxyKind::HttpConnect,
        proxy.addr.port(),
    );
    let fetcher = GithubReleaseFetcher {
        proxies: runtime.clone(),
        endpoint: format!("http://localhost:{}/releases/latest", origin.port()),
    };
    let error = fetcher.fetch_latest(None).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "Release check request failed on all permitted routes"
    );
    assert_eq!(
        proxy.targets.lock().unwrap().clone(),
        [("localhost".to_owned(), origin.port())]
    );
    assert!(hosts.lock().unwrap().is_empty());
    runtime.stop_all().await;
    task.abort();
}
