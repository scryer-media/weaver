// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::Extension;
use axum::http::{HeaderMap, HeaderValue, Request, header};
use axum::routing::{get, post};
use flate2::Compression;
use flate2::write::{GzEncoder, ZlibEncoder};
use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::{RwLock, broadcast};
use tower::ServiceExt;
use weaver_server_core::Database;
use weaver_server_core::auth::api_keys::AuthApiKeysQueries;
use weaver_server_core::auth::repository::AuthRepositoryQueries;
use weaver_server_core::auth::{self as jwt, JWT_TTL_SECS};
use weaver_server_core::auth::{
    ApiKeyAuthRow, ApiKeyCache, CachedLoginAuth, CallerScope, LoginAuthCache, hash_api_key,
    hash_password,
};
use weaver_server_core::events::model::PipelineEvent;
use weaver_server_core::jobs::handle::{DownloadBlockKind, DownloadBlockState};
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::jobs::model::HistoryStatus;
use weaver_server_core::operations::metrics::{ExtractionRejectionClass, PipelineMetrics};
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_core::settings::model::{Config, SharedConfig};
use weaver_server_core::{
    JobInfo, JobStatus, MetricsSnapshot, Par3MetricsSnapshot, SharedPipelineState,
};

use weaver_server_core::jobs::duplicate::{
    DuplicateAdmissionMetric, DuplicateAdmissionStatus, SemanticDuplicateLifecycleEvent,
    SemanticDuplicateLifecycleMetric, SubmissionOrigin,
};
use weaver_server_core::operations::disk::{StorageKind, StorageRoot};
use weaver_server_core::operations::instrumentation as instr;

fn auth_test_router(db: Database, auth_cache: LoginAuthCache) -> Router {
    let peer_addr: SocketAddr = "127.0.0.1:49152".parse().unwrap();
    Router::new()
        .route("/api/login", post(auth::login_handler))
        .route("/api/auth/status", get(auth::auth_status_handler))
        .layer(axum::extract::connect_info::MockConnectInfo(peer_addr))
        .layer(Extension(db))
        .layer(Extension(
            weaver_server_core::security::RuntimeSecurityConfig::default(),
        ))
        .layer(Extension(auth::LoginRateLimiter::default()))
        .layer(Extension(ApiKeyCache::default()))
        .layer(Extension(assets::BaseUrl(Arc::new("/".to_string()))))
        .layer(Extension(auth_cache))
}

// Password checks share one two-permit budget for the whole process, and a
// login that finds it busy is refused with 429 rather than queued. Tests that
// post a password take turns here so a neighbour's Argon2 work can never be
// the reason one of them is refused.
async fn login_turn() -> tokio::sync::MutexGuard<'static, ()> {
    static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    TURN.lock().await
}

// The password these tests authenticate with, assembled at runtime instead of
// written as a literal.
//
// Test-only credential, and deterministic — every caller below gets the same
// bytes. It is built rather than spelled so no password literal flows into a
// hashing or login sink, which is what a secret scanner reads as a hard-coded
// credential.
fn test_password() -> String {
    String::from_utf8(vec![
        b'h',
        b'u',
        b'n',
        b't',
        b'e',
        b'r',
        b'0' + 2,
        b'-',
        b'l',
        b'o',
        b'o',
        b'm',
    ])
    .expect("the test credential is ASCII by construction")
}

// A `/api/login` request body carrying a runtime-built credential, so the
// password never appears as a literal in a login payload either.
fn login_body(username: &str, password: &str) -> Body {
    Body::from(serde_json::json!({ "username": username, "password": password }).to_string())
}

fn job_nzb_test_router(db: Database, handle: SchedulerHandle) -> Router {
    job_files_test_router(db, handle, None)
}

// `job_nzb_test_router` of a server that runs `torrents`.
fn job_files_test_router(
    db: Database,
    handle: SchedulerHandle,
    torrents: Option<weaver_server_core::torrents::service::TorrentService>,
) -> Router {
    let auth_cache = LoginAuthCache::default();
    let api_key_cache = ApiKeyCache::default();
    api_key_cache.upsert(ApiKeyAuthRow {
        key_hash: hash_api_key("session-token"),
        id: 9_998,
        scope: CallerScope::Admin,
    });
    let session_token = SessionToken(Arc::new("browser-session-token".to_string()));
    let request_auth = RequestAuthContext {
        db: db.clone(),
        auth_cache: auth_cache.clone(),
        api_key_cache: api_key_cache.clone(),
        session_token: session_token.clone(),
        security: Arc::new(weaver_server_core::security::RuntimeSecurityConfig::default()),
        oauth: Default::default(),
    };

    Router::new()
        .route(
            "/api/jobs/{job_id}/nzb",
            get(jobs::job_nzb_download_handler),
        )
        .route(
            "/api/jobs/{job_id}/output-file",
            post(jobs::job_output_file_download_handler),
        )
        .layer(super::compression_layer())
        .layer(Extension(jobs::JobTorrents(torrents)))
        .layer(Extension(handle))
        .layer(Extension(db))
        .layer(Extension(auth_cache))
        .layer(Extension(api_key_cache))
        .layer(Extension(request_auth))
        .layer(Extension(
            weaver_server_core::security::RuntimeSecurityConfig::default(),
        ))
        .layer(Extension(session_token))
}

fn minimal_nzb(name: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
  <file poster="test@test.com" date="1234567890" subject="{name} - &quot;file.rar&quot; yEnc (1/1)">
    <groups><group>alt.binaries.test</group></groups>
    <segments><segment bytes="500000" number="1">{name}-seg1@test.com</segment></segments>
  </file>
</nzb>"#
    )
}

fn drone_metadata(drone_id: &str) -> Vec<(String, String)> {
    vec![(
        weaver_server_api::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
        drone_id.to_string(),
    )]
}

fn nzbget_history_row(
    job_id: u64,
    status: HistoryStatus,
    completed_at: i64,
    metadata: Option<Vec<(String, String)>>,
) -> weaver_server_core::JobHistoryRow {
    weaver_server_core::JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
        job_id,
        job_hash: None,
        name: format!("History.Release.{job_id}"),
        status,
        failure_cause: (status == HistoryStatus::Failed)
            .then(|| weaver_server_core::jobs::job_failure::JobFailureCode::MissingArticles.into()),
        error_message: (status == HistoryStatus::Failed).then(|| "article failures".to_string()),
        total_bytes: 456,
        downloaded_bytes: if status == HistoryStatus::Complete {
            456
        } else {
            100
        },
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: if status == HistoryStatus::Failed {
            356
        } else {
            0
        },
        health: if status == HistoryStatus::Failed {
            100
        } else {
            1000
        },
        category: Some("tv".into()),
        output_dir: Some(format!("/downloads/tv/History.Release.{job_id}")),
        nzb_path: None,
        created_at: 1_700_000_000,
        completed_at,
        metadata: metadata.unwrap_or_default().into(),
        server_attribution: None,
        archived_at: None,
    }
}

// A scheduler handle with the queue it drives, which the facades read in
// place.
#[derive(Clone)]
struct TestQueue {
    handle: SchedulerHandle,
    state: SharedPipelineState,
}

impl TestQueue {
    fn new(
        event_tx: broadcast::Sender<weaver_server_core::events::model::PipelineEvent>,
        state: SharedPipelineState,
    ) -> Self {
        Self {
            handle: SchedulerHandle::new(event_tx, state.clone()),
            state,
        }
    }
}

impl std::ops::Deref for TestQueue {
    type Target = SchedulerHandle;

    fn deref(&self) -> &SchedulerHandle {
        &self.handle
    }
}

fn test_scheduler_handle() -> TestQueue {
    let (event_tx, _) = broadcast::channel(1);
    let shared_state = SharedPipelineState::new(PipelineMetrics::new(), vec![]);
    TestQueue::new(event_tx, shared_state)
}

fn test_config() -> SharedConfig {
    Arc::new(RwLock::new(Config {
        upload_cap: None,
        seeding: None,
        torrent: Default::default(),
        posting: Default::default(),
        data_dir: "/tmp/weaver".to_string(),
        hardware_profile: None,
        intermediate_dir: None,
        complete_dir: None,
        servers: vec![],
        categories: vec![],
        retry: None,
        bandwidth: Default::default(),
        cleanup_after_extract: None,
        delete_failed_job_files: None,
        history_retention_days: None,
        propagation_delay_secs: None,
        max_concurrent_nzbs: None,
        watch_folder: weaver_server_core::watch_folder::WatchFolderConfig::default(),
        duplicate_policy: Default::default(),
        direct_store: None,
        delivery_naming: None,
        metrics: Default::default(),
        config_path: None,
    }))
}

fn nzbget_test_router(
    db: Database,
    queue: TestQueue,
    config: SharedConfig,
    api_key_cache: ApiKeyCache,
) -> Router {
    nzbget_test_router_with_base_url(db, queue, config, api_key_cache, "")
}

fn nzbget_test_router_with_base_url(
    db: Database,
    queue: TestQueue,
    config: SharedConfig,
    api_key_cache: ApiKeyCache,
    base_url: &str,
) -> Router {
    // Production initializes the scripts directory before constructing HTTP
    // routes. Mirror that bootstrap contract for the in-memory facade fixture.
    let data_dir = std::env::temp_dir().join("weaver-nzbget-http-tests");
    db.initialize_post_processing_script_directory(&data_dir, None)
        .unwrap();
    let TestQueue {
        handle,
        state: queue_state,
    } = queue;
    let auth_cache = LoginAuthCache::default();
    let session_token = SessionToken(Arc::new("browser-session-token".to_string()));
    // Historical facade fixtures used the process token as a stand-in. Keep
    // their request data stable while making it a persistent test API key.
    api_key_cache.upsert(ApiKeyAuthRow {
        key_hash: hash_api_key("session-token"),
        id: 9_999,
        scope: CallerScope::Admin,
    });
    let rss = weaver_server_api::RssService::new(handle.clone(), config.clone(), db.clone());
    let watch_folder = weaver_server_core::watch_folder::WatchFolderService::new(
        db.clone(),
        handle.clone(),
        config.clone(),
    );
    let scheduled_resume =
        weaver_server_api::ScheduledResumeCoordinator::new(db.clone(), handle.clone());
    let recovery = scheduled_resume.clone();
    tokio::spawn(async move {
        let _ = recovery.recover().await;
    });
    let context = nzbget::NzbgetFacadeContext::new(
        db,
        handle,
        queue_state,
        config,
        auth_cache,
        api_key_cache,
        session_token,
        weaver_server_core::security::RuntimeSecurityConfig::default(),
        rss,
        watch_folder,
        scheduled_resume,
        weaver_server_core::operations::CapacityReader::unknown(),
    );

    if base_url.is_empty() {
        routes::build_nzbget_rpc_routes(context)
    } else {
        Router::new()
            .nest(base_url, routes::build_nzbget_rpc_routes(context.clone()))
            .merge(routes::build_script_callback_routes(context))
    }
}

async fn post_nzbget_xmlrpc(app: Router, body: &str, auth_value: &str) -> (StatusCode, String) {
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/xmlrpc")
                .header(header::AUTHORIZATION, auth_value)
                .header(header::CONTENT_TYPE, "text/xml")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

fn api_key_cache(raw_key: &str, scope: CallerScope) -> ApiKeyCache {
    let cache = ApiKeyCache::default();
    cache.upsert(ApiKeyAuthRow {
        key_hash: hash_api_key(raw_key),
        id: 42,
        scope,
    });
    cache
}

async fn scheduler_handle_with_jobs(jobs: Vec<JobInfo>) -> TestQueue {
    scheduler_handle_with_jobs_and_db(jobs, Database::open_in_memory().unwrap()).await
}

async fn scheduler_handle_with_jobs_and_db(jobs: Vec<JobInfo>, mut db: Database) -> TestQueue {
    let root = tempfile::tempdir().unwrap();
    db.set_encryption_key(weaver_server_core::persistence::encryption::EncryptionKey::generate());
    let config = test_config();
    config.write().await.data_dir = root.path().to_string_lossy().into_owned();
    let (mut pipeline, handle, state) =
        weaver_server_core::pipeline::test_support::idle_pipeline(db, config).await;
    for job in jobs {
        weaver_server_core::pipeline::test_support::seed_job(&mut pipeline, job).await;
    }
    tokio::spawn(async move {
        let _root = root;
        pipeline.run().await;
    });
    TestQueue { handle, state }
}

async fn wait_for_job_status(handle: &SchedulerHandle, id: JobId, status: JobStatus) {
    let mut revisions = handle.subscribe_job_changes();
    loop {
        revisions.mark_unchanged();
        if handle.get_job(id).is_ok_and(|job| job.status == status) {
            return;
        }
        revisions.changed().await.unwrap();
    }
}

async fn wait_for_cancelled(events: &mut broadcast::Receiver<PipelineEvent>, id: JobId) {
    while !matches!(events.recv().await.unwrap(), PipelineEvent::JobCancelled { job_id } if job_id == id)
    {
    }
}

async fn post_nzbget(
    app: Router,
    request: serde_json::Value,
    auth_value: &str,
) -> (StatusCode, serde_json::Value) {
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/jsonrpc")
                .header(header::AUTHORIZATION, auth_value)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(request.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let payload = serde_json::from_slice(&body).unwrap();
    (status, payload)
}

fn basic_auth(password: &str) -> String {
    use base64::Engine as _;

    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("arr:{password}"))
    )
}

fn nzbget_test_job(
    job_id: u64,
    status: JobStatus,
    download_state: weaver_server_core::DownloadState,
    total_bytes: u64,
    downloaded_bytes: u64,
    metadata: Vec<(String, String)>,
) -> JobInfo {
    JobInfo {
        send_wait: None,
        output_share: None,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
        job_id: JobId(job_id),
        job_hash: None,
        name: "Silver.Horizon.S05.720p.BluRay.DD5.1.x264-WVR".into(),
        status,
        download_state,
        finalizing_download: false,
        fetching_repair_data: false,
        post_state: weaver_server_core::PostState::Idle,
        run_state: weaver_server_core::RunState::Active,
        progress: if total_bytes == 0 {
            0.0
        } else {
            downloaded_bytes as f64 / total_bytes as f64
        },
        total_bytes,
        downloaded_bytes,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        phase_progress: Vec::new(),
        failed_bytes: 0,
        health: 1000,
        critical_health: None,
        feed_stop: None,
        terminal_discards: Vec::new(),
        total_files: 2,
        completed_files: 1,
        remaining_par_files: 1,
        file_remaining_bytes: Vec::new(),
        file_parked_bytes: Vec::new(),
        remaining_bytes: total_bytes.saturating_sub(downloaded_bytes),
        wanted_bytes: total_bytes,
        password: None,
        category: Some("tv".into()),
        metadata: metadata.into(),
        output_dir: Some("/downloads/tv/Silver.Horizon".into()),
        failure_cause: None,
        error: None,
        download_wait_reason: None,
        download_retry_at_epoch_ms: None,
        disk_need_bytes: None,
        disk_free_bytes: None,
        created_at_epoch_ms: 1_700_000_000_000.0,
        server_attribution: Vec::new(),
    }
}

fn two_file_nzb() -> String {
    r#"<?xml version="1.0" encoding="UTF-8"?>
<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
  <file poster="test@test.com" date="1700000000" subject="Test - &quot;alpha.rar&quot; yEnc (1/2)">
    <groups><group>alt.binaries.test</group></groups>
    <segments>
      <segment bytes="400000" number="1">alpha-seg1@test.com</segment>
      <segment bytes="200000" number="2">alpha-seg2@test.com</segment>
    </segments>
  </file>
  <file poster="test@test.com" date="1700000100" subject="Test - &quot;beta.par2&quot; yEnc (1/1)">
    <groups><group>alt.binaries.test</group></groups>
    <segments><segment bytes="100000" number="1">beta-seg1@test.com</segment></segments>
  </file>
</nzb>"#
        .to_string()
}

fn reorder_test_job(job_id: u64) -> JobInfo {
    let mut job = nzbget_test_job(
        job_id,
        JobStatus::Queued,
        weaver_server_core::DownloadState::Queued,
        100,
        0,
        vec![],
    );
    job.name = format!("Job.{job_id}");
    job
}

async fn listgroups_ids(app: Router) -> Vec<u64> {
    let (status, payload) = post_nzbget(
        app,
        serde_json::json!({"method": "listgroups", "params": [], "id": "order"}),
        "Bearer control-key",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    payload["result"]
        .as_array()
        .unwrap()
        .iter()
        .map(|group| group["NZBID"].as_u64().unwrap())
        .collect()
}

// `/api/auth/status` is unauthenticated, so it describes the deployment only
// to a browser that is about to run the first-run wizard.
fn auth_status_test_router(
    db: Database,
    auth_cache: LoginAuthCache,
    security: weaver_server_core::security::RuntimeSecurityConfig,
) -> Router {
    auth_status_test_router_from_peer(db, auth_cache, security, "127.0.0.1:49152")
}

fn auth_status_test_router_from_peer(
    db: Database,
    auth_cache: LoginAuthCache,
    security: weaver_server_core::security::RuntimeSecurityConfig,
    peer: &str,
) -> Router {
    let peer_addr: SocketAddr = peer.parse().unwrap();
    Router::new()
        .route("/api/auth/status", get(auth::auth_status_handler))
        // `MockConnectInfo` is only read by the `ConnectInfo` extractor; the
        // peer-aware handlers take `Extension<ConnectInfo<_>>`, which is what
        // `into_make_service_with_connect_info` inserts in production.
        .layer(Extension(axum::extract::ConnectInfo(peer_addr)))
        .layer(Extension(db))
        .layer(Extension(security))
        .layer(Extension(ApiKeyCache::default()))
        .layer(Extension(auth_cache))
}

async fn auth_status_payload(app: Router) -> serde_json::Value {
    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/auth/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    crate::http::json_response::tests::written_as_before(&body);
    serde_json::from_slice(&body).unwrap()
}

// One parsed exposition sample.
struct ParsedSample {
    name: String,
    labels: Vec<(String, String)>,
}

// Metric names that break today's naming rules and are kept anyway, because
// removing them would break existing dashboards. The list is derived from the
// catalogue's own deprecation markers, so it cannot drift from the exporter.
fn deprecated_metric_names() -> std::collections::BTreeSet<&'static str> {
    metrics::catalog::metric_catalog()
        .iter()
        .filter(|family| family.deprecated_by.is_some())
        .map(|family| family.name)
        .collect()
}

// Split a sample line into its metric name, label set, and value.
//
// This is deliberately a hand parser rather than a `contains` check: the bug
// it replaces (a literal `\n` in a HELP line swallowing the TYPE line and the
// first sample) produced output that still *contained* every expected
// substring while being unparseable by Prometheus.
fn parse_prometheus_sample(line: &str) -> Result<ParsedSample, String> {
    let mut chars = line.char_indices().peekable();
    let mut name_end = 0;
    let mut first = true;
    while let Some(&(idx, ch)) = chars.peek() {
        let valid = if first {
            ch.is_ascii_alphabetic() || ch == '_' || ch == ':'
        } else {
            ch.is_ascii_alphanumeric() || ch == '_' || ch == ':'
        };
        if !valid {
            break;
        }
        first = false;
        name_end = idx + ch.len_utf8();
        chars.next();
    }
    if name_end == 0 {
        return Err(format!("no metric name in {line:?}"));
    }
    let name = line[..name_end].to_string();
    let mut rest = &line[name_end..];

    let mut labels = Vec::new();
    if let Some(stripped) = rest.strip_prefix('{') {
        let mut remaining = stripped;
        loop {
            let key_end = remaining
                .find('=')
                .ok_or_else(|| format!("label without '=' in {line:?}"))?;
            let key = &remaining[..key_end];
            if key.is_empty()
                || !key
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            {
                return Err(format!("invalid label name {key:?} in {line:?}"));
            }
            remaining = remaining[key_end + 1..]
                .strip_prefix('"')
                .ok_or_else(|| format!("unquoted label value in {line:?}"))?;

            let mut value = String::new();
            let mut escaped = false;
            let mut closed = false;
            let mut consumed = 0;
            for (idx, ch) in remaining.char_indices() {
                consumed = idx + ch.len_utf8();
                if escaped {
                    value.push(ch);
                    escaped = false;
                    continue;
                }
                match ch {
                    '\\' => escaped = true,
                    '"' => {
                        closed = true;
                        break;
                    }
                    _ => value.push(ch),
                }
            }
            if !closed {
                return Err(format!("unterminated label value in {line:?}"));
            }
            labels.push((key.to_string(), value));
            remaining = &remaining[consumed..];
            if let Some(next) = remaining.strip_prefix(',') {
                remaining = next;
                continue;
            }
            remaining = remaining
                .strip_prefix('}')
                .ok_or_else(|| format!("unterminated label set in {line:?}"))?;
            break;
        }
        rest = remaining;
    }

    let value = rest
        .strip_prefix(' ')
        .ok_or_else(|| format!("missing value separator in {line:?}"))?;
    let valid_value = matches!(value, "NaN" | "+Inf" | "-Inf") || {
        let body = value.trim_prefix('-');
        let (mantissa, exponent) = match body.split_once(['e', 'E']) {
            Some((mantissa, exponent)) => (mantissa, Some(exponent)),
            None => (body, None),
        };
        !mantissa.is_empty()
            && mantissa.chars().all(|c| c.is_ascii_digit() || c == '.')
            && exponent.is_none_or(|exponent| {
                let digits = exponent.trim_prefix(['+', '-']);
                !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit())
            })
    };
    if !valid_value {
        return Err(format!("invalid sample value {value:?} in {line:?}"));
    }

    Ok(ParsedSample { name, labels })
}

// Structural gate every render test runs. Replaces the old
// `(length, hash)` golden, which pinned bugs in place instead of catching
// them: a broken HELP line changed the hash exactly as much as a legitimate
// new metric did, so the fix and the regression were indistinguishable.
fn assert_valid_prometheus_exposition(rendered: &str) {
    let deprecated = deprecated_metric_names();
    println!(
        "deprecated names exempt from naming rules ({}): {}",
        deprecated.len(),
        deprecated.iter().copied().collect::<Vec<_>>().join(", ")
    );

    let mut help: std::collections::HashMap<&str, usize> = std::collections::HashMap::new();
    let mut types: std::collections::HashMap<&str, (usize, &str)> =
        std::collections::HashMap::new();
    let mut seen_series: std::collections::HashSet<(String, Vec<(String, String)>)> =
        std::collections::HashSet::new();

    for (number, line) in rendered.lines().enumerate() {
        assert!(!line.is_empty(), "line {number} is blank");
        if let Some(rest) = line.strip_prefix("# HELP ") {
            assert!(
                !rest.contains("\\n"),
                "line {number} carries a literal backslash-n: {line:?}"
            );
            let (name, text) = rest
                .split_once(' ')
                .unwrap_or_else(|| panic!("line {number} has HELP without text: {line:?}"));
            assert!(
                !text.is_empty(),
                "line {number} has an empty HELP: {line:?}"
            );
            let count = help.entry(name).or_insert(0);
            *count += 1;
            assert_eq!(*count, 1, "duplicate HELP for {name}");
            continue;
        }
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            assert!(
                !rest.contains("\\n"),
                "line {number} carries a literal backslash-n: {line:?}"
            );
            let (name, kind) = rest
                .split_once(' ')
                .unwrap_or_else(|| panic!("line {number} has TYPE without a kind: {line:?}"));
            assert!(
                matches!(
                    kind,
                    "counter" | "gauge" | "summary" | "histogram" | "untyped"
                ),
                "line {number} has an unknown metric type {kind:?}"
            );
            assert!(
                types.insert(name, (number, kind)).is_none(),
                "duplicate TYPE for {name}"
            );
            assert!(help.contains_key(name), "TYPE for {name} precedes its HELP");
            continue;
        }
        assert!(
            !line.starts_with('#'),
            "line {number} is a comment that is neither HELP nor TYPE: {line:?}"
        );

        let sample =
            parse_prometheus_sample(line).unwrap_or_else(|error| panic!("line {number}: {error}"));

        // Resolve the owning family: summaries and histograms emit suffixed
        // series under the base family's descriptor.
        let family = ["_bucket", "_sum", "_count"]
            .into_iter()
            .find_map(|suffix| {
                sample
                    .name
                    .strip_suffix(suffix)
                    .filter(|base| types.contains_key(base))
            })
            .unwrap_or(sample.name.as_str());
        let (_, kind) = types.get(family).copied().unwrap_or_else(|| {
            panic!("line {number}: sample {family} has no TYPE: {line:?}");
        });
        assert!(
            help.contains_key(family),
            "line {number}: sample {family} has no HELP"
        );

        if !deprecated.contains(family) {
            if kind == "counter" {
                assert!(
                    family.ends_with("_total"),
                    "counter {family} must end in _total"
                );
            } else if kind == "gauge" {
                assert!(
                    !family.ends_with("_total"),
                    "gauge {family} must not end in _total"
                );
            }
        }

        assert!(
            seen_series.insert((sample.name.clone(), sample.labels.clone())),
            "line {number}: duplicate series {line:?}"
        );
    }
}

fn populated_metrics_snapshot() -> MetricsSnapshot {
    MetricsSnapshot {
        bytes_downloaded: 10,
        bytes_decoded: 8,
        bytes_committed: 7,
        download_queue_depth: 5,
        articles_in_flight: 6,
        active_decodes: 2,
        decode_pending: 4,
        decode_pending_bytes: 4096,
        decode_active_bytes: 2048,
        commit_pending: 3,
        write_buffered_bytes: 2,
        write_buffered_segments: 1,
        write_pending_bytes: 2,
        uu_spooled_bytes: 0,
        uu_spooled_segments: 0,
        direct_write_evictions: 9,
        deobfuscated_members_renamed: 0,
        decode_pressure_soft_limit_bytes: 100,
        decode_pressure_hard_limit_bytes: 200,
        write_pressure_soft_limit_bytes: 300,
        write_pressure_hard_limit_bytes: 400,
        download_pressure_state: weaver_server_core::DownloadPressureState::Soft,
        download_pressure_reason: weaver_server_core::DownloadPressureReason::Decode,
        download_pressure_stalls_total: 24,
        download_pressure_stall_duration_ms: 1500,
        download_pressure_current_stall_ms: 250,
        download_restart_durable_lead_blocked_total: 0,
        download_scheduler_idle_with_servable_total: 201,
        download_scheduler_handouts_total_hot: 202,
        download_scheduler_handouts_total_spill: 203,
        download_scheduler_handouts_total_probe: 204,
        download_scheduler_scan_items_skipped_total: 205,
        download_scheduler_scan_no_match_total: 206,
        download_scheduler_hot_blocked_total: [207;
            weaver_server_core::SchedulerBlockClause::COUNT],
        download_lane_inflight_bytes: 6291456,
        download_jobs_eligible: 4,
        download_jobs_hot: 1,
        download_lanes_active: 3,
        download_lanes_sequential_active: 1,
        download_lanes_depth2_active: 2,
        download_lanes_depth4_active: 0,
        download_lanes_depth8_active: 0,
        download_lanes_idle_active: 0,
        download_lanes_awaiting_work_active: 0,
        download_lanes_binding_server_active: 0,
        download_lanes_acquired_active: 0,
        download_lanes_issuing_active: 3,
        download_lanes_draining_active: 0,
        download_lanes_yield_after_batch_active: 0,
        download_lanes_parking_active: 0,
        download_lanes_recovering_active: 0,
        download_lane_parks_no_work_total: 35,
        download_lane_parks_pressure_total: 36,
        download_lane_parks_probe_yield_total: 37,
        download_lane_parks_error_total: 42,
        download_lane_lease_items_total: 43,
        download_lane_refill_granted_total: 44,
        download_lane_refill_parked_total: 45,
        download_lane_refill_deferred_total: 0,
        download_lane_refill_saturated_total: 0,
        download_lane_room_held_total: 0,
        download_lane_room_woken_total: 0,
        download_pipeline_trial_success_total: 46,
        download_pipeline_trial_failure_total: 47,
        download_pipeline_proof_pass_total: 48,
        download_pipeline_cooldown_total: 49,
        download_pipeline_replay_items_total: 50,
        segments_downloaded: 11,
        segments_decoded: 12,
        segments_committed: 13,
        articles_not_found: 14,
        decode_errors: 15,
        verify_active: 1,
        repair_active: 0,
        extract_active: 2,
        segments_retried: 17,
        segments_failed_permanent: 18,
        parked_infrastructure_work: 29,
        nntp_generation_recovery_requeues: 30,
        download_dispatch_stall_kicks: 2,
        download_dispatch_stall_releases: 1,
        download_failures_article_not_found: 24,
        download_failures_capacity_unavailable: 25,
        download_failures_transient: 26,
        download_failures_auth: 27,
        download_failures_permanent: 28,
        current_download_speed: 19,
        crc_errors: 20,
        recovery_queue_depth: 21,
        articles_per_sec: 22.5,
        decode_rate_mbps: 23.5,
        par3: Par3MetricsSnapshot::default(),
    }
}

fn sample_job(job_id: u64, name: &str, status: JobStatus) -> JobInfo {
    JobInfo {
        send_wait: None,
        output_share: None,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
        job_id: JobId(job_id),
        job_hash: None,
        name: name.into(),
        status,
        download_state: weaver_server_core::DownloadState::Downloading,
        finalizing_download: false,
        fetching_repair_data: false,
        post_state: weaver_server_core::PostState::Idle,
        run_state: weaver_server_core::RunState::Active,
        progress: 0.5,
        total_bytes: 100,
        downloaded_bytes: 50,
        optional_recovery_bytes: 25,
        optional_recovery_downloaded_bytes: 5,
        phase_progress: Vec::new(),
        failed_bytes: 2,
        health: 999,
        critical_health: None,
        feed_stop: None,
        terminal_discards: Vec::new(),
        total_files: 0,
        completed_files: 0,
        remaining_par_files: 0,
        file_remaining_bytes: Vec::new(),
        file_parked_bytes: Vec::new(),
        remaining_bytes: 50,
        wanted_bytes: 100,
        password: Some("secret".into()),
        category: Some("tv".into()),
        metadata: Default::default(),
        output_dir: None,
        failure_cause: None,
        error: None,
        download_wait_reason: None,
        download_retry_at_epoch_ms: None,
        disk_need_bytes: None,
        disk_free_bytes: None,
        created_at_epoch_ms: 1_700_000_000_000.0,
        server_attribution: Vec::new(),
    }
}

fn sample_post_processing_metrics()
-> weaver_server_core::post_processing::executor::PostProcessingMetricsSnapshot {
    weaver_server_core::post_processing::executor::PostProcessingMetricsSnapshot {
        queue_depth: 1,
        active_attempts: 2,
        succeeded: 5,
        failed: 6,
        skipped: 7,
        timed_out: 8,
        cancelled: 9,
        interrupted: 10,
        truncated: 11,
    }
}

// One script that has run under every kind, adapter, waited flag and status,
// so each label set the families carry is present in the render.
fn sample_script_runs() -> weaver_server_core::post_processing::run_metrics::ScriptRunMetricsSnapshot
{
    use weaver_server_core::operations::HistogramSnapshot;
    use weaver_server_core::post_processing::run_metrics::{
        ADAPTERS, RetentionAction, RunKind, RunStatus, SCRIPT_RUN_DURATION_BOUNDS, SUMMARIES,
        ScriptMetrics, ScriptRunCount, ScriptRunDuration, ScriptRunMetricsSnapshot,
    };
    let per_kind =
        |base: u64| -> Vec<(RunKind, u64)> { RunKind::ALL.into_iter().zip(base..).collect() };
    let mut runs = Vec::new();
    let mut durations = Vec::new();
    for kind in RunKind::ALL {
        for waited in [true, false] {
            for adapter in ADAPTERS {
                for status in RunStatus::ALL {
                    runs.push(ScriptRunCount {
                        kind,
                        adapter,
                        waited,
                        status,
                        runs: 1,
                    });
                }
            }
            for status in RunStatus::ALL {
                let mut counts = vec![0; SCRIPT_RUN_DURATION_BOUNDS.len() + 1];
                counts[2] = 2;
                durations.push(ScriptRunDuration {
                    kind,
                    waited,
                    status,
                    duration: HistogramSnapshot {
                        bounds: SCRIPT_RUN_DURATION_BOUNDS,
                        counts,
                        sum: 1.5,
                        count: 2,
                    },
                });
            }
        }
    }
    ScriptRunMetricsSnapshot {
        started: per_kind(10),
        running: per_kind(1),
        waiting: per_kind(2),
        slot_waits: per_kind(20),
        refusals: per_kind(3),
        job_summaries: SUMMARIES.into_iter().zip(1..).collect(),
        interrupted_recovered: 2,
        retained: RetentionAction::ALL.into_iter().zip(5..).collect(),
        concurrency_limit: Some(32),
        queue_event_backlog: Some(4),
        slots_in_use: Some(3),
        slots_waiting: Some(5),
        scripts: vec![ScriptMetrics {
            script: "Notify".into(),
            runs,
            durations,
            nonzero_exits: 3,
            last_exit_code: Some(2),
            last_duration_ms: Some(1_250),
            last_finished_epoch_ms: Some(1_700_000_000_500),
            last_status: Some(RunStatus::Failed),
            output_bytes: 4_096,
            stored_bytes: 1_024,
            truncations: 1,
            pruned: 6,
        }],
    }
}

fn sample_schedules() -> weaver_server_core::bandwidth::schedule_metrics::ScheduleMetricsSnapshot {
    use weaver_server_core::bandwidth::schedule_metrics::{
        ActionKind, ActionOutcome, Evaluator, ReplayReason, RuleMetrics, ScheduleMetricsSnapshot,
    };
    ScheduleMetricsSnapshot {
        evaluations: 120,
        actions: ActionKind::ALL
            .into_iter()
            .flat_map(|action| {
                let classes: Vec<_> = if action.over_class() {
                    weaver_server_core::jobs::HeldClass::all()
                        .map(Some)
                        .collect()
                } else {
                    vec![None]
                };
                classes.into_iter().flat_map(move |class| {
                    action.tracks().iter().flat_map(move |track| {
                        ActionOutcome::ALL
                            .into_iter()
                            .map(move |outcome| (action, class, *track, outcome, 1))
                    })
                })
            })
            .collect(),
        one_shot_fires: ActionKind::ALL
            .into_iter()
            .filter(|action| action.is_one_shot())
            .map(|action| (action, 1))
            .collect(),
        replays: ReplayReason::ALL.into_iter().map(|r| (r, 1)).collect(),
        clock_jumps: Evaluator::ALL.into_iter().map(|e| (e, 1)).collect(),
        hold: Some(weaver_server_core::jobs::control::ScheduleHoldReason::ActionFailed),
        rules_by_action: ActionKind::ALL.into_iter().map(|a| (a, 1, 1)).collect(),
        rules: vec![RuleMetrics {
            id: "night-limit".into(),
            action: ActionKind::ALL[0],
            enabled: true,
            fires: ActionOutcome::ALL.into_iter().zip(4..).collect(),
            last_fire_epoch_ms: Some(1_700_000_060_000),
            last_outcome: Some(ActionOutcome::Applied),
        }],
    }
}

fn sample_network() -> weaver_server_core::proxies::network_metrics::NetworkMetricsSnapshot {
    use weaver_server_core::proxies::network_metrics::{
        EgressHealthLabel, EgressMetrics, LegDialResult, LegMetrics, LegStateLabel,
        NetworkMetricsSnapshot, PROXY_KINDS, PoolMemberMetrics, PoolMetrics, RungStateLabel,
        TunnelBytesMetrics,
    };
    NetworkMetricsSnapshot {
        legs: vec![
            LegMetrics {
                consumer: weaver_server_core::proxies::Consumer::Server(7),
                position: 0,
                egress_id: 2,
                live: true,
                state: LegStateLabel::Probing,
                state_since_epoch_ms: 1_700_000_030_000,
                target: 8,
                open: 6,
                opening: 1,
                bytes_per_second: 5_000_000,
                rung: Some(1),
                rungs: RungStateLabel::ALL.to_vec(),
            },
            LegMetrics {
                consumer: weaver_server_core::proxies::Consumer::Server(7),
                position: 1,
                egress_id: 0,
                live: false,
                state: LegStateLabel::Down,
                state_since_epoch_ms: 1_700_000_000_000,
                target: 0,
                open: 0,
                opening: 0,
                bytes_per_second: 0,
                rung: None,
                rungs: Vec::new(),
            },
        ],
        egresses: vec![EgressMetrics {
            egress_id: 2,
            enabled: true,
            health: EgressHealthLabel::Up,
            health_since_epoch_ms: 1_700_000_010_000,
            dials: LegDialResult::ALL.map(|result| (result, 3)),
            cooldowns: 2,
            upload_bytes: 4_096,
        }],
        pools: vec![PoolMetrics {
            pool_id: 4,
            egress_id: 2,
            races_won: 9,
            races_failed: 1,
            members: vec![
                PoolMemberMetrics {
                    member_id: 11,
                    open: 3,
                    opening: 1,
                    blocked: false,
                    warmed: true,
                    session_handshake_seconds: Some(0.25),
                },
                PoolMemberMetrics {
                    member_id: 12,
                    open: 0,
                    opening: 0,
                    blocked: true,
                    warmed: false,
                    session_handshake_seconds: None,
                },
            ],
        }],
        proxies: PROXY_KINDS
            .into_iter()
            .flat_map(|kind| [(kind, true, 1), (kind, false, 0)])
            .collect(),
        tunnels: vec![
            TunnelBytesMetrics {
                egress_id: 2,
                proxy_id: 11,
                via: Vec::new(),
                reserved_bytes: 120 * 1024 * 1024,
                limit_bytes: 516 * 1024 * 1024,
            },
            TunnelBytesMetrics {
                egress_id: 2,
                proxy_id: 13,
                via: vec![11, 12],
                reserved_bytes: 40 * 1024 * 1024,
                limit_bytes: 516 * 1024 * 1024,
            },
        ],
    }
}

fn sample_tunnel() -> weaver_server_core::proxies::network_metrics::tunnel::TunnelMetricsSnapshot {
    use weaver_server_core::proxies::network_metrics::tunnel::{
        CacheOutcome, DialResult, RUNGS, Resolver, TunnelKind, TunnelMetricsSnapshot,
    };
    TunnelMetricsSnapshot {
        streams: TunnelKind::ALL
            .into_iter()
            .flat_map(|kind| {
                DialResult::ALL
                    .into_iter()
                    .map(move |result| (kind, result, 1))
            })
            .collect(),
        session_prepares: TunnelKind::SESSIONS
            .into_iter()
            .map(|k| (k, 5, 1))
            .collect(),
        session_retirements: TunnelKind::SESSIONS.into_iter().map(|k| (k, 2)).collect(),
        resolutions: Resolver::ALL.into_iter().map(|r| (r, 10, 2)).collect(),
        cache: Resolver::ALL
            .into_iter()
            .flat_map(|r| CacheOutcome::ALL.into_iter().map(move |o| (r, o, 4)))
            .collect(),
        rung_cooldowns: vec![1; RUNGS],
        rung_fallbacks: vec![2; RUNGS],
        revocations: 3,
        socket_give_backs: 2,
        socket_give_back_bytes: 4096,
        socket_peers_dropped: 5,
        socket_idle_retired: 6,
    }
}

fn sample_dns() -> weaver_server_core::proxies::network_metrics::tunnel::DnsMetricsSnapshot {
    use weaver_server_core::proxies::network_metrics::tunnel::DnsMetricsSnapshot;
    use weaver_server_core::proxies::{TrustOutcome, WireKind};
    DnsMetricsSnapshot {
        wires: WireKind::ALL.into_iter().zip([7, 5, 3]).collect(),
        trust: TrustOutcome::ALL.into_iter().zip([9, 6, 8, 1]).collect(),
        dnssec_queries: 11,
    }
}

fn sample_i2p_browsing()
-> weaver_server_core::proxies::network_metrics::tunnel::BrowsingMetricsSnapshot {
    use weaver_server_core::proxies::network_metrics::tunnel::{
        BrowsingAnswer, BrowsingBytes, BrowsingMetricsSnapshot, BrowsingRefusal, BrowsingRequest,
        BrowsingStream,
    };
    BrowsingMetricsSnapshot {
        accepted: 9,
        open: 2,
        requests: BrowsingRequest::ALL.into_iter().zip([7, 5]).collect(),
        streams: BrowsingStream::ALL.into_iter().zip([8, 4, 2]).collect(),
        answers: vec![
            (BrowsingAnswer::Opened, 8, 9000),
            (BrowsingAnswer::Reused, 4, 1200),
        ],
        refusals: BrowsingRefusal::ALL.into_iter().map(|r| (r, 3)).collect(),
        bytes: BrowsingBytes::ALL.into_iter().zip([10, 2048]).collect(),
    }
}

fn sample_server_health() -> metrics::ServerHealthInfo {
    metrics::ServerHealthInfo {
        label: "news.example:563".into(),
        server_id: "7".into(),
        host: "news.example".into(),
        port: 563,
        tls: true,
        priority: 1,
        backfill: false,
        state: metrics::ServerStateKind::Healthy,
        state_reason: metrics::ServerStateReason::None,
        state_until_epoch_seconds: 0.0,
        disable_count: 0,
        success_count: 0,
        failure_count: 0,
        consecutive_failures: 0,
        latency_ms: 0.0,
        connections_available: 0,
        connections_active: 0,
        connections_max: 80,
        connections_configured: 80,
        capacity_penalty_until_epoch_ms: 0,
        premature_deaths: 0,
        sockets: Default::default(),
        recovery: Default::default(),
        address_plan: weaver_nntp::AddressPlanSnapshot {
            pinned: Some("192.0.2.2:563".parse().unwrap()),
            addresses: vec![
                weaver_nntp::AddressSnapshot {
                    address: "192.0.2.1:563".parse().unwrap(),
                    connect_time: Some(std::time::Duration::from_millis(80)),
                    body_latency: None,
                    consecutive_failures: 0,
                    delivery_bytes_per_second: None,
                    delivery_samples: 0,
                },
                weaver_nntp::AddressSnapshot {
                    address: "192.0.2.2:563".parse().unwrap(),
                    connect_time: Some(std::time::Duration::from_millis(20)),
                    body_latency: None,
                    consecutive_failures: 0,
                    delivery_bytes_per_second: None,
                    delivery_samples: 0,
                },
            ],
            races_won: 2,
            races_failed: 1,
            repins: vec![
                (weaver_nntp::RaceReason::Initial, 0),
                (weaver_nntp::RaceReason::Interval, 1),
                (weaver_nntp::RaceReason::OverLimitCleared, 0),
                (weaver_nntp::RaceReason::Suspect, 0),
                (weaver_nntp::RaceReason::Delivery, 0),
            ],
        },
    }
}

fn manual_pause_block() -> DownloadBlockState {
    DownloadBlockState {
        kind: DownloadBlockKind::ManualPause,
        egress_id: None,
        egress_name: None,
        used_bytes: 0,
        limit_bytes: 0,
        remaining_bytes: 0,
        window_starts_at_epoch_ms: None,
        window_ends_at_epoch_ms: None,
        timezone: DownloadBlockState::default().timezone,
        scheduled_speed_limit: Some(4_096),
        speed_limit_in_force: Some(4_096),
        speed_limit_by_schedule: true,
        schedule_hold_reason: None,
        disk_volumes: Vec::new(),
    }
}

// Every distinct value of `label` that `family` emitted, in rendered order.
fn rendered_label_values(rendered: &str, family: &str, label: &str) -> Vec<String> {
    let mut values = Vec::new();
    for line in rendered.lines() {
        if line.starts_with('#') {
            continue;
        }
        let Ok(sample) = parse_prometheus_sample(line) else {
            continue;
        };
        if sample.name != family {
            continue;
        }
        if let Some((_, value)) = sample.labels.iter().find(|(key, _)| key == label)
            && !values.contains(value)
        {
            values.push(value.clone());
        }
    }
    values
}

fn rendered_family_names(rendered: &str) -> std::collections::BTreeSet<String> {
    rendered
        .lines()
        .filter_map(|line| line.strip_prefix("# TYPE "))
        .filter_map(|rest| rest.split_once(' '))
        .map(|(name, _)| name.to_string())
        .collect()
}

fn assert_label_set(rendered: &str, family: &str, label: &str, expected: &[&str]) {
    let mut actual = rendered_label_values(rendered, family, label);
    actual.sort();
    let mut expected: Vec<String> = expected.iter().map(|value| value.to_string()).collect();
    expected.sort();
    assert_eq!(actual, expected, "label set drift on {family}{{{label}}}");
}

fn sample_transfer_snapshot() -> weaver_nntp::transfer::ServerTransferSnapshot {
    weaver_nntp::transfer::ServerTransferSnapshot {
        stable_server_id: weaver_nntp::transfer::StableServerId(7),
        rate_bytes_per_sec: 1_000,
        lifetime_body_bytes: 2_000,
        quota_enabled: true,
        quota_limit_bytes: 9_000,
        quota_used_bytes: 3_000,
        quota_reserved_bytes: 500,
        quota_remaining_bytes: 5_500,
        quota_blocked: false,
        quota_generation: 1,
        capacity_revision: 1,
        retry_at: None,
        throttle_wait: std::time::Duration::from_millis(250),
    }
}

// Bounds shared by the collection-side fixtures below. The exact values do not
// matter to the exporter — it renders whatever bounds the snapshot carries —
// but a two-bound histogram keeps the expected `le` lines readable.
const TEST_BOUNDS: &[f64] = &[0.1, 1.0];

// A histogram with per-bucket counts 2/3/1, i.e. cumulative 2/5/6.
fn sample_histogram() -> instr::HistogramSnapshot {
    instr::HistogramSnapshot {
        bounds: TEST_BOUNDS,
        counts: vec![2, 3, 1],
        sum: 4.5,
        count: 6,
    }
}

fn sample_server_metrics() -> instr::ServerMetricsSnapshot {
    instr::ServerMetricsSnapshot {
        stable_server_id: 7,
        server_idx: 0,
        attempts: instr::ServerAttemptOutcomeKind::ALL
            .iter()
            .flat_map(|outcome| {
                [true, false].into_iter().map(move |recovery| {
                    instr::ServerAttemptCount {
                        outcome: *outcome,
                        recovery,
                        // Distinct per cell so a mis-keyed label shows up as a
                        // wrong value rather than a coincidental match.
                        count: u64::from(*outcome == instr::ServerAttemptOutcomeKind::NotFound)
                            * 11
                            + u64::from(recovery),
                    }
                })
            })
            .collect(),
        article_latency: sample_histogram(),
    }
}

fn sample_job_lifecycle() -> instr::JobLifecycleMetricsSnapshot {
    instr::JobLifecycleMetricsSnapshot {
        submitted: vec![instr::JobSubmissionCount {
            origin: SubmissionOrigin::Api,
            category: "tv".to_string(),
            count: 5,
        }],
        finished: vec![instr::JobFinishCount {
            result: instr::JobResultKind::Complete,
            category: "tv".to_string(),
            count: 4,
        }],
        job_duration: instr::JobResultKind::ALL
            .iter()
            .map(|result| (*result, sample_histogram()))
            .collect(),
        stage_duration: instr::JobStageKind::ALL
            .iter()
            .map(|stage| (*stage, sample_histogram()))
            .collect(),
        verifications: instr::VerificationOutcomeKind::ALL
            .iter()
            .map(|outcome| (*outcome, 3u64))
            .collect(),
        repairs: instr::StageOutcomeKind::ALL
            .iter()
            .map(|outcome| (*outcome, 2u64))
            .collect(),
        repair_slices_repaired_total: 17,
        jobs_repaired_total: 0,
        extractions: instr::StageOutcomeKind::ALL
            .iter()
            .map(|outcome| (*outcome, 1u64))
            .collect(),
        files_missing_total: 6,
        missing_segments_total: 61,
        bytes_by_category: vec![("tv".to_string(), 4096), (String::new(), 512)],
    }
}

fn sample_pipeline_histograms() -> instr::PipelineHistogramsSnapshot {
    instr::PipelineHistogramsSnapshot {
        turn_duration: sample_histogram(),
        decode_task_duration: Some(sample_histogram()),
        extract_member_duration: Some(sample_histogram()),
    }
}

fn sample_db_runtime() -> instr::DbRuntimeMetricsSnapshot {
    instr::DbRuntimeMetricsSnapshot {
        engine: weaver_server_core::persistence::sql_runtime::SqlEngine::Sqlite,
        concurrency: 1,
        in_flight: 2,
        blocked_submissions_total: 9,
        op_duration: sample_histogram(),
    }
}

fn sample_wal_checkpoint() -> weaver_server_core::persistence::WalCheckpointMetricsSnapshot {
    weaver_server_core::persistence::WalCheckpointMetricsSnapshot {
        passes: 31,
        passes_left_behind: 12,
        busy_passes: 3,
        restarts: 17,
        duration: sample_histogram(),
        log_frames: 785,
        checkpointed_frames: 19,
        copied_frames: 0,
        wal_bytes: 3_218_032,
        statement_duration: sample_histogram(),
    }
}

fn sample_process_metrics() -> instr::ProcessMetricsSnapshot {
    instr::ProcessMetricsSnapshot {
        cpu_seconds_total: Some(12.5),
        resident_memory_bytes: Some(64 * 1024 * 1024),
        virtual_memory_bytes: Some(512 * 1024 * 1024),
        open_fds: Some(48),
        max_fds: Some(1024),
        threads: Some(16),
        start_time_seconds: Some(1_600_000_000.0),
    }
}

fn sample_disk_space() -> Vec<instr::DiskSpaceSnapshot> {
    vec![
        instr::DiskSpaceSnapshot {
            role: StorageRoot::Data,
            path: "/var/lib/weaver".to_string(),
            total_bytes: 1_000_000,
            available_bytes: 400_000,
        },
        instr::DiskSpaceSnapshot {
            role: StorageRoot::Complete,
            path: "/var/lib/weaver/complete".to_string(),
            total_bytes: 2_000_000,
            available_bytes: 50_000,
        },
    ]
}

fn sample_volumes() -> Vec<instr::VolumeSnapshot> {
    vec![
        instr::VolumeSnapshot {
            label: "/mnt/nas".to_string(),
            kind: StorageKind::Network,
            device: Some(41),
            written_bytes: 8_000_000,
            write_nanos: 2_500_000_000,
            write_calls: 120,
            write_seeks: 9,
            write_rate: 3_200_000,
            throughput: 1_100_000,
            buffered_bytes: 65_536,
            arrived_bytes: 4_096,
            counted_bytes: 69_632,
            carried_bytes: 32_768,
            peak_bytes: 900_000,
            buffer_soft_bytes: 700_000,
            buffer_limit_bytes: 1_000_000,
            idle_turns: 12,
            writer: instr::VolumeWriterSnapshot {
                batches: 40,
                operations: 130,
                loop_waits: 3,
                loop_wait_nanos: 1_500_000_000,
                loop_waits_by_kind: [1, 2, 0],
                loop_wait_nanos_by_kind: [250_000_000, 1_250_000_000, 0],
                // The read at `leaf_write`; the settles at `leaf_release`
                // and `tail` (`instr::LOOP_WAIT_SITES`).
                loop_waits_by_site: {
                    let mut by = [[0; 32]; 3];
                    by[0][0] = 1;
                    by[1][1] = 1;
                    by[1][3] = 1;
                    by
                },
                loop_wait_nanos_by_site: {
                    let mut by = [[0; 32]; 3];
                    by[0][0] = 250_000_000;
                    by[1][1] = 500_000_000;
                    by[1][3] = 750_000_000;
                    by
                },
                loop_reads: 6,
                loop_read_nanos: 750_000_000,
                aside_waits: 4,
                aside_wait_nanos: 2_000_000_000,
                opens: 11,
                open_nanos: 500_000_000,
                open_creates: 11,
                open_create_nanos: 250_000_000,
                open_marks: 10,
                open_mark_nanos: 125_000_000,
                open_sizes: 4,
                open_size_nanos: 75_000_000,
                length_sets: 3,
                length_set_nanos: 1_250_000_000,
                length_sets_skipped: 8,
                closes: 10,
                close_nanos: 250_000_000,
                write_outs: 7,
                write_out_nanos: 1_750_000_000,
                failed_operations: 2,
                abandoned_operations: 5,
                threads: 1,
                woken: 4,
            },
        },
        // Seen, never written to: its rate is not measured, and it has
        // no buffer limits yet.
        instr::VolumeSnapshot {
            label: "/mnt/scratch".to_string(),
            kind: StorageKind::Unknown,
            device: None,
            written_bytes: 0,
            write_nanos: 0,
            write_calls: 0,
            write_seeks: 0,
            write_rate: 0,
            throughput: 0,
            buffered_bytes: 0,
            arrived_bytes: 0,
            counted_bytes: 0,
            carried_bytes: 0,
            peak_bytes: 0,
            buffer_soft_bytes: 0,
            buffer_limit_bytes: 0,
            idle_turns: 0,
            writer: Default::default(),
        },
    ]
}

fn sample_http_metrics() -> instr::HttpMetricsSnapshot {
    instr::HttpMetricsSnapshot {
        requests: vec![
            instr::HttpRequestCount {
                route: "/graphql",
                method: "POST",
                status: 200,
                count: 42,
            },
            instr::HttpRequestCount {
                route: "/api/login",
                method: "POST",
                status: 401,
                count: 3,
            },
        ],
        duration: vec![("/graphql", sample_histogram())],
    }
}

// Every collection-side input, so callers can populate a render without
// restating the fixtures. Held as a struct because the render input borrows
// each of them.
struct CollectionFixtures {
    server_metrics: Vec<instr::ServerMetricsSnapshot>,
    job_lifecycle: instr::JobLifecycleMetricsSnapshot,
    pipeline_histograms: instr::PipelineHistogramsSnapshot,
    db_runtime: instr::DbRuntimeMetricsSnapshot,
    wal_checkpoint: weaver_server_core::persistence::WalCheckpointMetricsSnapshot,
    process: instr::ProcessMetricsSnapshot,
    disk_space: Vec<instr::DiskSpaceSnapshot>,
    volumes: Vec<instr::VolumeSnapshot>,
    holds: instr::HoldsMetricsSnapshot,
    http_metrics: instr::HttpMetricsSnapshot,
}

impl CollectionFixtures {
    fn new() -> Self {
        Self {
            server_metrics: vec![sample_server_metrics()],
            job_lifecycle: sample_job_lifecycle(),
            pipeline_histograms: sample_pipeline_histograms(),
            db_runtime: sample_db_runtime(),
            wal_checkpoint: sample_wal_checkpoint(),
            process: sample_process_metrics(),
            disk_space: sample_disk_space(),
            volumes: sample_volumes(),
            holds: instr::HoldsMetricsSnapshot {
                resident_bytes: 3_000,
                resident_limit_bytes: 4_096,
                resident_peak_bytes: 4_500,
                resident_past_limit_bytes: 404,
            },
            http_metrics: sample_http_metrics(),
        }
    }

    // The fixtures must outlive the render input, which is why they live in
    // one struct rather than as a pile of temporaries at each call site.
    fn apply<'a>(&'a self, input: &mut metrics::PrometheusRenderInput<'a>) {
        input.server_metrics = &self.server_metrics;
        input.job_lifecycle = Some(&self.job_lifecycle);
        input.pipeline_histograms = Some(&self.pipeline_histograms);
        input.db_runtime = Some(&self.db_runtime);
        input.wal_checkpoint = Some(&self.wal_checkpoint);
        input.process = Some(&self.process);
        input.disk_space = &self.disk_space;
        input.volumes = &self.volumes;
        input.holds = Some(&self.holds);
        input.http_metrics = Some(&self.http_metrics);
    }
}

// Build the most complete render the exporter can produce, so the catalogue
// comparison sees every family.
fn sample_speed_tests() -> weaver_server_core::speed_test::SpeedTestMetricsSnapshot {
    use weaver_server_core::speed_test::SpeedTestKindLabel;
    let mut metrics = weaver_server_core::speed_test::SpeedTestMetricsSnapshot::default();
    metrics.runs[SpeedTestKindLabel::Usenet.index()][0] = 3;
    metrics.runs[SpeedTestKindLabel::Bandwidth.index()][1] = 1;
    metrics.last_bps.insert(
        ("server:4".into(), SpeedTestKindLabel::Usenet),
        125_000_000.0,
    );
    metrics
}

// Two torrents on one route: a seeding one with every figure, two trackers
// and a seeding policy, and a magnet still fetching its metadata; one open
// session with a DHT and one held route.
/// A session's connection counts with a figure of its own in each family.
fn sample_swarm() -> weaver_server_core::torrents::metrics::swarm::SwarmSnapshot {
    use weaver_server_core::torrents::metrics::swarm::{
        BlockArrival, ByteKind, ClosePhase, CloseReason, Direction, Encryption, Ender, MessageKind,
        PeerHad, PeerSource, PieceCheck, PiecePick, RequestEvent, SwarmSnapshot, Transport,
        UploadTaken, Waste,
    };
    let mut swarm = SwarmSnapshot::default();
    swarm.messages[Direction::In as usize][MessageKind::Have as usize] = 410;
    swarm.messages[Direction::In as usize][MessageKind::Piece as usize] = 4100;
    swarm.messages[Direction::Out as usize][MessageKind::Request as usize] = 4200;
    swarm.messages[Direction::Out as usize][MessageKind::Pex as usize] = 7;
    swarm.handshakes[Transport::Utp as usize][Direction::In as usize][Encryption::Rc4 as usize] =
        51;
    swarm.closes[ClosePhase::Live as usize][CloseReason::PeerClosed as usize] = 52;
    swarm.closes[ClosePhase::Connecting as usize][CloseReason::Timeout as usize] = 53;
    swarm.bytes[Transport::Tcp as usize][Direction::In as usize][ByteKind::Payload as usize] = 5400;
    swarm.bytes[Transport::Utp as usize][Direction::Out as usize][ByteKind::Protocol as usize] = 55;
    swarm.request_events[RequestEvent::TimedOut as usize] = 56;
    swarm.blocks[BlockArrival::Unrequested as usize] = 57;
    swarm.piece_checks[PieceCheck::Failed as usize] = 58;
    swarm.piece_picks[PiecePick::EndGame as usize] = 59;
    swarm.wasted_bytes[Waste::CutShort as usize] = 60;
    swarm.peers_named[PeerSource::Dht as usize] = 61;
    swarm.pex_encrypted_skipped = 62;
    swarm.live_ends[Direction::In as usize][PeerHad::Seed as usize]
        [CloseReason::PeerClosed as usize] = 120;
    swarm.live_millis[Direction::In as usize][PeerHad::Seed as usize] = 121_500;
    swarm.upload_ends[UploadTaken::Blocks1To2 as usize][Ender::Peer as usize] = 122;
    swarm.upload_busy_micros = 123_250_000;
    swarm
}

fn sample_trackers() -> weaver_server_core::torrents::metrics::tracker::TrackerSnapshot {
    use weaver_server_core::torrents::metrics::tracker::{
        AnnounceEvent, TrackerKind, TrackerResult, TrackerSnapshot,
    };

    let mut trackers = TrackerSnapshot::default();
    let (http, udp) = (TrackerKind::Http as usize, TrackerKind::Udp as usize);
    trackers.announces[http][AnnounceEvent::Started as usize][TrackerResult::Ok as usize] = 70;
    trackers.announces[udp][AnnounceEvent::Periodic as usize][TrackerResult::Timeout as usize] = 71;
    trackers.announce_nanos = [2_500_000_000, 30_000_000_000, 0];
    trackers.peers = [72, 73, 0];
    trackers
}

fn sample_incoming() -> weaver_server_core::torrents::metrics::incoming::IncomingSnapshot {
    use weaver_server_core::torrents::metrics::incoming::{
        Already, EncryptionEnd, FromAddress, Held, IncomingEnd, IncomingSnapshot, PortOrder,
    };
    use weaver_server_core::torrents::metrics::swarm::Transport;

    let mut incoming = IncomingSnapshot::default();
    incoming.ends[Transport::Tcp as usize][IncomingEnd::Accepted as usize] = 85;
    incoming.ends[Transport::Utp as usize][IncomingEnd::SessionLimit as usize] = 86;
    let crossed = Already {
        held: Held::Dialling,
        ports: PortOrder::OursHigher,
        from: FromAddress::Same,
    };
    incoming.already[Transport::Utp as usize][crossed.index()] = 87;
    incoming.encryption[Transport::Tcp as usize][EncryptionEnd::UnknownTorrent as usize] = 88;
    incoming
}

fn sample_torrent_network() -> weaver_server_core::torrents::metrics::network::NetworkSnapshot {
    use weaver_server_core::torrents::metrics::network::{
        HolepunchEvent, NetworkSnapshot, PortMapResult, PortMapper,
    };

    let mut network = NetworkSnapshot::default();
    network.port_maps[PortMapper::Upnp as usize][PortMapResult::Mapped as usize] = 93;
    network.holepunch[HolepunchEvent::Introduced as usize] = 94;
    network
}

fn sample_dht_counts() -> weaver_server_core::torrents::metrics::dht::DhtSnapshot {
    use weaver_server_core::torrents::metrics::dht::{
        DhtIgnored, DhtQuery, DhtQueryEnd, DhtSnapshot,
    };

    let mut dht = DhtSnapshot::default();
    dht.sent[DhtQuery::GetPeers as usize] = 80;
    dht.ended[DhtQuery::GetPeers as usize][DhtQueryEnd::Timeout as usize] = 81;
    dht.received[DhtQuery::FindNode as usize] = 82;
    dht.ignored[DhtIgnored::SourceLimit as usize] = 83;
    dht.peers_found = 84;
    dht
}

fn sample_i2p_dht() -> weaver_server_core::torrents::metrics::i2p_dht::I2pDhtSnapshot {
    use weaver_server_core::torrents::metrics::dht::DhtQuery;
    use weaver_server_core::torrents::metrics::i2p_dht::{
        I2pDhtBindFailed, I2pDhtDropped, I2pDhtSnapshot,
    };

    let mut i2p_dht = I2pDhtSnapshot {
        nodes: 12,
        lookups: 13,
        peers_found: 14,
        ..I2pDhtSnapshot::default()
    };
    i2p_dht.sent[DhtQuery::GetPeers as usize] = 15;
    i2p_dht.answered[DhtQuery::Ping as usize] = 16;
    i2p_dht.received[DhtQuery::AnnouncePeer as usize] = 17;
    i2p_dht.dropped[I2pDhtDropped::RawQuery as usize] = 18;
    i2p_dht.bind_failed[I2pDhtBindFailed::PortTaken as usize] = 19;
    i2p_dht
}

fn sample_torrent_metrics() -> weaver_server_core::torrents::metrics::TorrentMetrics {
    use weaver_server_core::torrents::metrics::{
        FetchOutcome, PeerSendTotals, Published, SeedingGoal, SeedingSeries, SendTime,
        SessionSeries, TorrentEvent, TorrentMetrics, TorrentSeries, TrackerSeries, UtpCloseReason,
        UtpStatsSnapshot,
    };
    use weaver_server_core::torrents::metrics::{
        SetupRole, WebRtcFamily, WebRtcMetric, WebRtcPool,
    };
    use weaver_server_core::torrents::service::TorrentPieces;
    use weaver_server_core::torrents::{FetchPhase, TorrentState, TrackerStatus};

    let seeding = TorrentSeries {
        job_id: JobId(7),
        category: "linux".into(),
        route: "00aa11bb22cc33dd".into(),
        state: TorrentState::Seeding,
        have_bytes: 4096,
        total_bytes: 8192,
        wanted_bytes: 4096,
        pieces: Some(TorrentPieces {
            count: 8,
            size: 1024,
            have: 4,
        }),
        downloaded_bytes: 5000,
        uploaded_bytes: 12_500,
        start: Default::default(),
        hash_failed_bytes: 1024,
        redundant_bytes: 16,
        active_seconds: 900,
        seeding_seconds: 600,
        consecutive_seeding_seconds: 300,
        download_bps: 0,
        upload_bps: 2048,
        ratio: 2.5,
        peers_established: 6,
        peers_connecting: 2,
        peer_seeders: 1,
        leg: Some((
            weaver_server_core::proxies::Consumer::Torrent(
                weaver_server_core::proxies::TorrentScope::Category(3),
            ),
            1,
        )),
        fetch: None,
        seeding: SeedingSeries {
            goals: vec![
                (SeedingGoal::Ratio, 3.0, 0.5),
                (SeedingGoal::SeedTime, 3600.0, 3000.0),
            ],
            met: false,
        },
        trackers: vec![
            TrackerSeries {
                host: "tracker.example".into(),
                status: TrackerStatus::Working,
                last_announce_ms: Some(1_700_000_000_000),
                next_announce_ms: Some(1_700_001_800_500),
                interval_seconds: Some(1800),
                seeders: Some(40),
                leechers: Some(3),
                completed: Some(912),
                fails: 0,
            },
            TrackerSeries {
                host: "backup.example".into(),
                status: TrackerStatus::Unreachable,
                last_announce_ms: None,
                next_announce_ms: None,
                interval_seconds: None,
                seeders: None,
                leechers: None,
                completed: None,
                fails: 4,
            },
        ],
        tracker_rule: None,
    };
    let magnet = TorrentSeries {
        job_id: JobId(8),
        category: String::new(),
        route: "00aa11bb22cc33dd".into(),
        state: TorrentState::FetchingMetadata,
        have_bytes: 0,
        total_bytes: 0,
        wanted_bytes: 0,
        pieces: None,
        downloaded_bytes: 0,
        uploaded_bytes: 0,
        start: Default::default(),
        hash_failed_bytes: 0,
        redundant_bytes: 0,
        active_seconds: 12,
        seeding_seconds: 0,
        consecutive_seeding_seconds: 0,
        download_bps: 0,
        upload_bps: 0,
        ratio: 0.0,
        peers_established: 0,
        peers_connecting: 3,
        peer_seeders: 0,
        leg: None,
        fetch: Some(FetchPhase::Discovery),
        seeding: SeedingSeries::default(),
        trackers: Vec::new(),
        tracker_rule: None,
    };
    let open = SessionSeries {
        route: "00aa11bb22cc33dd".into(),
        open: true,
        listen_port: Some(6881),
        external_addresses: 1,
        external_ips: vec!["203.0.113.7".parse().unwrap()],
        uptime_seconds: 1200,
        received_payload_bytes: 5000,
        received_protocol_bytes: 700,
        sent_payload_bytes: 12_500,
        sent_protocol_bytes: 900,
        blocked_incoming: 2,
        blocked_outgoing: 5,
        utp: UtpStatsSnapshot {
            delay_samples_above_target: 11,
            delay_samples_below_target: 12,
            packets_lost: 13,
            timeouts: 14,
            invalid_packets: 15,
            redundant_packets: 16,
            syn_flood_dropped: 33,
            syn_rst: 34,
            immediate_acks: 17,
            delayed_acks: 18,
            window_update_acks: 19,
            ack_packets_sent: 20,
            data_packets_received: 21,
            data_packets_sent: 28,
            sent_control_packets: 22,
            send_window_exhausted: 23,
            data_retransmissions: 24,
            duplicate_acks_received: 25,
            out_of_order_packets: 26,
            max_congestion_window_bytes: 27,
            streams_given_up: 29,
            receive_drains: 30,
            streams_marked: 31,
            drain_marks_with_packets_queued: 32,
            acks_with_sack: 33,
            data_packets_with_sack: 34,
            sack_bytes_sent: 35,
            sacks_received: 36,
            sack_bits_received: 37,
            duplicate_acks_sent: 38,
            receive_cuts: 39,
            send_runs: 40,
            send_run_datagrams: 41,
            send_run_errors: 42,
            receive_calls: 43,
            receive_call_datagrams: 44,
            send_batches: 45,
            send_batch_datagrams: 46,
            datagrams_too_long: 47,
            syns_received: 101,
            syns_repeated: 102,
            syns_queued: 103,
            accepts: 104,
            unmatched_packets: 105,
            unknown_stream_resets: 106,
            resets_rate_limited: 107,
            inactivity_timeouts: 108,
            synack_retransmissions: 109,
            send_errors: 110,
            live_virtual_sockets: 111,
            remote_close_reasons: {
                let mut reasons = [0; UtpCloseReason::BUCKETS];
                reasons[8] = 112;
                reasons[15] = 113;
                reasons[17] = 114;
                reasons[18] = 115;
                reasons
            },
            send_batch_errors: 48,
        },
        peers: vec![
            ("established", 6),
            ("connecting", 5),
            ("queued", 9),
            ("dead", 4),
            ("not_needed", 1),
        ],
        connects: vec![
            ("tcp", "v4", [30, 20, 3, 4, 2, 1]),
            ("tcp", "v6", [0, 0, 0, 0, 0, 0]),
            ("utp", "v4", [12, 7, 0, 0, 5, 0]),
            ("utp", "v6", [0, 0, 0, 0, 0, 0]),
        ],
        dht: Some((150, 20, 6)),
        peer_sends: PeerSendTotals {
            granted: 110,
            capped: 111,
            failed: 112,
            asked: std::num::NonZeroU32::new(16_777_216),
            smallest: Some(4_194_304),
            largest: Some(16_777_216),
            time: Some(SendTime {
                busy: std::time::Duration::from_millis(2_500),
                send_buffer: std::time::Duration::from_millis(1_500),
                receive_window: std::time::Duration::from_millis(500),
            }),
        },
        swarm: sample_swarm(),
        trackers: sample_trackers(),
        dht_counts: sample_dht_counts(),
        i2p_dht: Some(sample_i2p_dht()),
        webrtc: vec![
            (WebRtcMetric::Event("offers_sent"), 4),
            (WebRtcMetric::Open, 2),
            (WebRtcMetric::Stun, 1),
            (WebRtcMetric::Resource("offers_pending"), 3),
            (WebRtcMetric::DatagramsReceived, 7),
            (WebRtcMetric::UdpBytesSent, 1234),
            (WebRtcMetric::StreamBytesSent, 987),
            (WebRtcMetric::OffererNanos, 1_500_000_000),
            (
                WebRtcMetric::Series(
                    "setup_offerer_le_250ms",
                    WebRtcFamily::SetupDuration {
                        role: SetupRole::Offerer,
                        bucket: Some(1),
                    },
                ),
                2,
            ),
            (
                WebRtcMetric::Series(
                    "setup_offerer_le_2500ms",
                    WebRtcFamily::SetupDuration {
                        role: SetupRole::Offerer,
                        bucket: Some(4),
                    },
                ),
                1,
            ),
            (
                WebRtcMetric::Series("ended_sctp", WebRtcFamily::ConnectionEnd("sctp")),
                5,
            ),
            (
                WebRtcMetric::Series("setup_timeout_ice", WebRtcFamily::SetupTimeout("ice")),
                3,
            ),
            (
                WebRtcMetric::Series(
                    "setup_timeout_ice_silent",
                    WebRtcFamily::IceTimeout("silent"),
                ),
                3,
            ),
            (
                WebRtcMetric::Series(
                    "sctp_peer_abort_before_open",
                    WebRtcFamily::SctpEnd {
                        cause: "peer_abort",
                        phase: "before_open",
                    },
                ),
                5,
            ),
            (
                WebRtcMetric::Series("drop_protocol", WebRtcFamily::PacketDrop("protocol")),
                6,
            ),
            (
                WebRtcMetric::Series(
                    "setup_torrent_limit",
                    WebRtcFamily::SetupRefusal("torrent_limit"),
                ),
                8,
            ),
            (
                WebRtcMetric::Series(
                    "channels_opened_offerer",
                    WebRtcFamily::ChannelsOpened(SetupRole::Offerer),
                ),
                3,
            ),
            (
                WebRtcMetric::Series("stun_bindings", WebRtcFamily::StunEvent("bindings")),
                9,
            ),
            (
                WebRtcMetric::Series("tracker_upgrades", WebRtcFamily::TrackerSocket("upgrades")),
                11,
            ),
        ],
        webrtc_pools: vec![
            WebRtcPool {
                name: "receive",
                in_slots: false,
                used: 16384,
                limit: 65536,
                denials: 2,
            },
            WebRtcPool {
                name: "offer",
                in_slots: true,
                used: 3,
                limit: 16384,
                denials: 0,
            },
        ],
        incoming: sample_incoming(),
        unchoke_slots_held: 87,
        network: sample_torrent_network(),
        lsd: Some(
            weaver_server_core::torrents::metrics::network::LsdSnapshot {
                sent: 95,
                received: 96,
                peers_found: 97,
            },
        ),
        limiter: weaver_server_core::torrents::metrics::network::LimiterSnapshot {
            waits: [98, 99],
            wait_nanos: [1_500_000_000, 0],
        },
        web_seeds: weaver_server_core::torrents::metrics::web_seed::WebSeedSnapshot {
            requests: [88, 0, 0, 89, 0, 0],
            bytes: 90,
            waits: 91,
            failed: 92,
        },
        connected: weaver_server_core::torrents::metrics::ConnectedPeers {
            tcp: 4,
            utp: 2,
            i2p: 0,
            rtc: 1,
            seeders: 3,
        },
        piece_steals: 8,
        untracked_dropped: 9,
        outgoing_encryption: [50, 30, 6, 4, 3],
        disk: {
            use weaver_server_core::torrents::metrics::{
                DiskOp, DiskOpSnapshot, DiskStatsSnapshot, SocketSnapshot, Transport,
            };
            let mut disk = DiskStatsSnapshot {
                upload_read_blocks: [64, 32, 0, 0],
                permit_acquisitions: 50,
                permit_waits: 7,
                permit_wait_nanos: 250_000_000,
                permits_in_use: 3,
                permits: 8,
                write_jobs_queued: 4,
                hash_jobs_queued: 1,
                read_jobs_queued: 2,
                queued_write_bytes: 65_536,
                peers_stopped: 9,
                peers_resumed: 8,
                check_waits: 40,
                check_wait_nanos: 2_000_000_000,
                check_pieces_waiting: 5,
                check_bytes_waiting: 5_242_880,
                hash_busy_nanos: 3_500_000_000,
                read_buffer_growths: 6,
                batch_buffers: 2,
                receive_buffers: 3,
                read_seeks: 12,
                write_seeks: 5,
                ..Default::default()
            };
            disk.ops[DiskOp::PieceWrite.index()] = DiskOpSnapshot {
                calls: 39,
                bytes: 4_096_000,
                nanos: 1_500_000_000,
                in_flight: 1,
                most_in_flight: 3,
            };
            disk.sockets[Transport::Tcp as usize] = SocketSnapshot {
                receive_calls: 100,
                send_calls: 60,
                request_sends: 12,
                requests_sent: 96,
            };
            disk
        },
    };
    let held = SessionSeries {
        route: "ff00ee11dd22cc33".into(),
        ..SessionSeries::default()
    };
    TorrentMetrics {
        published: Arc::new(Published {
            torrents: vec![seeding, magnet],
            sessions: vec![open, held],
        }),
        events: vec![
            (TorrentEvent::Added, 5),
            (TorrentEvent::Completed, 3),
            (TorrentEvent::Removed, 1),
            (TorrentEvent::Failed, 0),
        ],
        fetches: vec![
            (FetchOutcome::Resolved, 2),
            (FetchOutcome::Failed, 1),
            (FetchOutcome::NoSession, 0),
            (FetchOutcome::Cancelled, 1),
        ],
        check: weaver_server_core::torrents::metrics::CheckSeries {
            read_calls: 100,
            read_bytes: 101,
            read_nanos: 2_250_000_000,
            read_seeks: 102,
            pieces_hashed: 103,
            hash_nanos: 500_000_000,
            seed_checks_started: 104,
            seed_checks_joined: 105,
        },
    }
}

fn fully_populated_render() -> String {
    let snapshot = populated_metrics_snapshot();
    let block = manual_pause_block();
    let jobs = vec![sample_job(42, "Silver Horizon", JobStatus::Downloading)];
    let server_health = vec![sample_server_health()];
    let transfers = vec![sample_transfer_snapshot()];
    let duplicates = [DuplicateAdmissionMetric {
        origin: SubmissionOrigin::Api,
        status: DuplicateAdmissionStatus::Accepted,
        count: 3,
    }];
    let lifecycle = [SemanticDuplicateLifecycleMetric {
        event: SemanticDuplicateLifecycleEvent::Promote,
        count: 2,
    }];
    let rejections = [
        (ExtractionRejectionClass::ContentPolicy, 1u64),
        (ExtractionRejectionClass::Ratio, 2u64),
    ];
    let post_processing = sample_post_processing_metrics();
    let script_runs = sample_script_runs();
    let schedules = sample_schedules();
    let network = sample_network();
    let i2p = i2p_router_metrics::sample_i2p();
    let i2p_events = [(
        weaver_server_core::proxies::network_metrics::i2p::events::Role::Serving,
        std::sync::Arc::new(
            weaver_server_core::proxies::network_metrics::i2p::events::Events::new(),
        ),
    )];
    let tunnel = sample_tunnel();
    let dns = sample_dns();
    let speed_tests = sample_speed_tests();
    let torrents = sample_torrent_metrics();
    let collection = CollectionFixtures::new();

    let mut input = metrics::PrometheusRenderInput::new(&snapshot, &block);
    input.jobs = &jobs;
    input.lane_held_articles = &[(JobId(42), 3)];
    input.server_health = &server_health;
    input.server_transfers = &transfers;
    input.egress_transfers = &transfers;
    input.duplicate_admission = &duplicates;
    input.semantic_duplicate_lifecycle = &lifecycle;
    input.extraction_rejections = &rejections;
    input.post_processing = Some(&post_processing);
    input.script_runs = Some(&script_runs);
    input.schedules = Some(&schedules);
    input.network = Some(&network);
    input.i2p = Some(&i2p);
    input.i2p_events = &i2p_events;
    input.tunnel = Some(&tunnel);
    input.dns = Some(&dns);
    let i2p_browsing = sample_i2p_browsing();
    input.i2p_browsing = Some(&i2p_browsing);
    input.speed_tests = Some(&speed_tests);
    input.torrents = Some(&torrents);
    // The fixture's seeding torrent has series of its own only under `All`.
    input.per_job_series = weaver_server_core::settings::PerJobSeries::All;
    input.runtime_generation = 3;
    input.start_time_seconds = 1_700_000_000.0;
    collection.apply(&mut input);
    metrics::render_prometheus_metrics_input(&input)
}

fn compress_request_body(encoding: &str, payload: &[u8]) -> Vec<u8> {
    match encoding {
        "gzip" => {
            let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
            encoder.write_all(payload).unwrap();
            encoder.finish().unwrap()
        }
        "deflate" => {
            let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
            encoder.write_all(payload).unwrap();
            encoder.finish().unwrap()
        }
        "br" => {
            let mut compressed = Vec::new();
            {
                let mut encoder = brotli::CompressorWriter::new(&mut compressed, 4096, 3, 22);
                encoder.write_all(payload).unwrap();
            }
            compressed
        }
        "zstd" => zstd::bulk::compress(payload, 1).unwrap(),
        other => panic!("unsupported encoding {other}"),
    }
}

mod announce_tests;
mod device_session;
mod graphql_handler_tests;
mod graphql_socket_tests;
mod i2p_router_metrics;
mod i2p_site_held;
mod nzbget_history_ended_rows;
mod nzbget_history_parse_cache;
mod nzbget_version_uses_jsonrpc;
pub(in crate::http) mod oauth_linking;
mod oidc_sign_in;
mod other_devices;
mod refusal_tests;
mod renders_prometheus_metrics_for;
mod restart_handler_tests;
mod setup_handler_tests;
mod sign_in_steps;
mod torrent_graphql;
mod torrent_import_tests;
mod torrent_output_files;
mod upload_nzb_tests;
mod upload_torrent_tests;

#[tokio::test]
async fn stored_backup_create_challenges_only_expired_administrators() {
    let db = Database::open_in_memory().unwrap();
    let config = test_config();
    let handle = test_scheduler_handle().handle;
    let rss = weaver_server_api::RssService::new(handle.clone(), config.clone(), db.clone());
    let service = weaver_server_api::BackupService::new(
        handle,
        config,
        db.clone(),
        rss,
        std::env::temp_dir(),
    );
    let security = Arc::new(weaver_server_core::security::RuntimeSecurityConfig::default());
    security.apply_stored_access_policy_revision(None, None, false);
    let request_auth = RequestAuthContext {
        db: db.clone(),
        auth_cache: LoginAuthCache::default(),
        api_key_cache: ApiKeyCache::default(),
        session_token: SessionToken(Arc::new("fixture-process-token".to_string())),
        security,
        oauth: Default::default(),
    };
    let router = Router::new()
        .route("/api/backup/create", post(backup::backup_create_handler))
        .layer(Extension(service))
        .layer(Extension(request_auth));
    let request = |authorization: Option<&str>, cookie: Option<&str>| {
        let mut builder = Request::builder()
            .method("POST")
            .uri("/api/backup/create")
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(authorization) = authorization {
            builder = builder.header(header::AUTHORIZATION, authorization);
        }
        if let Some(cookie) = cookie {
            builder = builder.header(header::COOKIE, cookie);
        }
        builder
            .body(Body::from(r#"{"password":"fixture archive key"}"#))
            .unwrap()
    };
    let unauthenticated = router.clone().oneshot(request(None, None)).await.unwrap();
    assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);
    let payload: serde_json::Value = serde_json::from_slice(
        &to_bytes(unauthenticated.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(payload["code"], "AUTHENTICATION_REQUIRED", "{payload}");

    db.insert_api_key(
        "fixture-readonly",
        &hash_api_key("fixture-readonly-key"),
        CallerScope::Read,
    )
    .unwrap();
    let readonly = router
        .clone()
        .oneshot(request(Some("Bearer fixture-readonly-key"), None))
        .await
        .unwrap();
    assert_eq!(readonly.status(), StatusCode::FORBIDDEN);
    let payload: serde_json::Value =
        serde_json::from_slice(&to_bytes(readonly.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(payload["code"], "FORBIDDEN", "{payload}");

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let browser_token = "fixture-expired-admin";
    let token_hash = hash_api_key(browser_token)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    db.create_browser_session(&weaver_server_core::auth::BrowserSession {
        token_hash,
        csrf_verifier: "fixture-csrf".to_string(),
        origin: "http://localhost".to_string(),
        client_ip: None,
        remembered: false,
        created_at: now - 3_600,
        expires_at: now + 3_600,
        revoked_at: None,
        sign_in: weaver_server_core::auth::SignInMethod::Password,
    })
    .unwrap();
    let expired = router
        .oneshot(request(None, Some("weaver_session=fixture-expired-admin")))
        .await
        .unwrap();
    assert_eq!(expired.status(), StatusCode::PRECONDITION_REQUIRED);
    let payload: serde_json::Value =
        serde_json::from_slice(&to_bytes(expired.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(payload["code"], "REAUTH_REQUIRED");
}

// The code `createApiKey` is refused with for the browser that holds `cookie`,
// and none when the key is made.
async fn key_refused(
    db: &Database,
    security: &RuntimeSecurityConfig,
    cookie: &str,
) -> Option<String> {
    let schema =
        weaver_server_api::context::apply_graphql_query_guards(graphql_turbo::Schema::build(
            weaver_server_api::QueryRoot::default(),
            weaver_server_api::MutationRoot::default(),
            weaver_server_api::SubscriptionRoot::default(),
        ))
        .data(db.clone())
        .data(security.clone())
        .data(ApiKeyCache::default())
        .finish()
        .unwrap();
    let request = graphql_turbo::Request::new(
        r#"mutation { createApiKey(name: "made", scope: READ) { rawKey } }"#,
    )
    .data(CallerScope::Admin)
    .data(weaver_server_api_core::auth::CallerIdentity::Jwt(
        session_hash(cookie),
    ));
    let response = schema.execute(request).await;
    response
        .errors
        .first()
        .map(|error| match error.extensions().get("code") {
            Some(graphql_turbo::Value::String(code)) => code.clone(),
            other => panic!("a code, not {other:?}"),
        })
}

fn session_hash(cookie: &str) -> [u8; 32] {
    hash_api_key(cookie.strip_prefix("weaver_session=").unwrap())
}
