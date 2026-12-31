// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What SABnzbd 5.2's clients read, asked as they ask it.
//!
//! Each request names the client site that sends it. `api.py` lines are
//! SABnzbd's at the tag 5.2.0RC4.

mod add;
mod config;
mod history;
mod ids;
mod paging;
mod queue_actions;
mod queue_list;
mod refusals;
mod version_auth;

use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::RwLock;
use tower::ServiceExt;

use weaver_server_core::auth::{
    ApiKeyAuthRow, ApiKeyCache, CallerScope, LoginAuthCache, hash_api_key,
};
use weaver_server_core::categories::CategoryConfig;
use weaver_server_core::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::jobs::model::HistoryStatus;
use weaver_server_core::pipeline::test_support::{idle_pipeline, seed_job};
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_core::security::RuntimeSecurityConfig;
use weaver_server_core::servers::ServerConfig;
use weaver_server_core::settings::model::{Config, SharedConfig};
use weaver_server_core::watch_folder::WatchFolderService;
use weaver_server_core::{
    Database, JobHistoryRow, JobInfo, JobStatus, SchedulerHandle,
    runtime_lanes_from_status_snapshot,
};

use super::*;

const CONTROL: &str = "facade-control-key";
const READER: &str = "facade-read-key";
const MIB: u64 = 1024 * 1024;

// The keys the queue and the full status share (`build_header`,
// api.py:2055-2125).
const HEADER: &[&str] = &[
    "version",
    "paused",
    "pause_int",
    "paused_all",
    "diskspace1",
    "diskspace2",
    "diskspace1_norm",
    "diskspace2_norm",
    "diskspacetotal1",
    "diskspacetotal2",
    "speedlimit",
    "speedlimit_abs",
    "have_warnings",
    "finishaction",
    "quota",
    "have_quota",
    "left_quota",
    "cache_art",
    "cache_size",
];

// What a facade is seeded with.
#[derive(Default)]
struct Seed {
    jobs: Vec<JobInfo>,
    history: Vec<JobHistoryRow>,
    categories: Vec<CategoryConfig>,
    servers: Vec<ServerConfig>,
    base_url: &'static str,
}

struct Rig {
    app: Router,
    db: Database,
    handle: SchedulerHandle,
    complete_dir: String,
}

async fn empty_rig() -> Rig {
    rig(Seed::default()).await
}

// The facade as the server builds it, over one database and one running
// pipeline that has no news server.
async fn rig(seed: Seed) -> Rig {
    let root = tempfile::tempdir().unwrap();
    let complete_dir = root.path().join("complete").to_string_lossy().into_owned();
    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(weaver_server_core::persistence::encryption::EncryptionKey::generate());
    db.initialize_post_processing_script_directory(root.path(), None)
        .unwrap();
    for row in &seed.history {
        db.insert_job_history(row).unwrap();
    }
    let config: SharedConfig = Arc::new(RwLock::new(Config {
        upload_cap: None,
        seeding: None,
        torrent: Default::default(),
        posting: Default::default(),
        data_dir: root.path().to_string_lossy().into_owned(),
        hardware_profile: None,
        intermediate_dir: None,
        complete_dir: Some(complete_dir.clone()),
        servers: seed.servers,
        categories: seed.categories,
        retry: None,
        bandwidth: Default::default(),
        cleanup_after_extract: None,
        delete_failed_job_files: None,
        history_retention_days: None,
        propagation_delay_secs: None,
        max_concurrent_nzbs: None,
        watch_folder: Default::default(),
        duplicate_policy: Default::default(),
        direct_store: None,
        delivery_naming: None,
        metrics: Default::default(),
        config_path: None,
    }));
    let (mut pipeline, handle, state) = idle_pipeline(db.clone(), config.clone()).await;
    for job in seed.jobs {
        seed_job(&mut pipeline, job).await;
    }
    tokio::spawn(async move {
        // The folders live as long as the pipeline that works in them.
        let _root = root;
        pipeline.run().await;
    });

    let keys = ApiKeyCache::default();
    for (id, key, scope) in [
        (1, CONTROL, CallerScope::Control),
        (2, READER, CallerScope::Read),
    ] {
        keys.upsert(ApiKeyAuthRow {
            key_hash: hash_api_key(key),
            id,
            scope,
        });
    }
    let context = SabnzbdFacadeContext::new(
        db.clone(),
        handle.clone(),
        state,
        config.clone(),
        LoginAuthCache::default(),
        keys,
        super::super::SessionToken(Arc::new("browser-session-token".to_owned())),
        RuntimeSecurityConfig::default(),
        weaver_server_api::RssService::new(handle.clone(), config.clone(), db.clone()),
        WatchFolderService::new(db.clone(), handle.clone(), config),
        weaver_server_api::ScheduledResumeCoordinator::new(db.clone(), handle.clone()),
        weaver_server_core::operations::CapacityReader::unknown(),
        Api::V5_2,
    );
    let routes = build_sabnzbd_routes(context);
    let app = if seed.base_url.is_empty() {
        routes
    } else {
        Router::new().nest(seed.base_url, routes)
    };
    Rig {
        app,
        db,
        handle,
        complete_dir,
    }
}

struct Reply {
    status: StatusCode,
    content_type: String,
    body: String,
}

impl Reply {
    // The JSON of a request SABnzbd answered: always under 200 (`report`,
    // api.py:1322-1371).
    fn json(&self) -> Value {
        assert_eq!(self.status, StatusCode::OK, "{}", self.body);
        assert!(
            self.content_type.starts_with("application/json"),
            "{}",
            self.content_type
        );
        serde_json::from_str(&self.body).unwrap()
    }
}

fn encoded(params: &[(&str, &str)]) -> String {
    reqwest::Url::parse_with_params("http://weaver.test/", params)
        .unwrap()
        .query()
        .unwrap_or_default()
        .to_owned()
}

impl Rig {
    async fn send(&self, request: Request<Body>) -> Reply {
        let response = self.app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .map(|value| value.to_str().unwrap().to_owned())
            .unwrap_or_default();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        crate::http::json_response::tests::written_as_before(&body);
        Reply {
            status,
            content_type,
            body: String::from_utf8(body.to_vec()).unwrap(),
        }
    }

    // `path` with `params` in the query, exactly as given.
    async fn get(&self, path: &str, params: &[(&str, &str)]) -> Reply {
        let request = Request::builder()
            .uri(format!("{path}?{}", encoded(params)))
            .body(Body::empty())
            .unwrap();
        self.send(request).await
    }

    async fn post_form(&self, path: &str, params: &[(&str, &str)]) -> Reply {
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::from(encoded(params)))
            .unwrap();
        self.send(request).await
    }

    // A file upload: `query` in the address, `fields` as text parts, and the
    // file last, as (field, file name, bytes).
    async fn upload(
        &self,
        query: &[(&str, &str)],
        fields: &[(&str, &str)],
        file: Option<(&str, &str, &str)>,
    ) -> Reply {
        const BOUNDARY: &str = "weaver-test-boundary";
        let mut body = String::new();
        for (name, value) in fields {
            body.push_str(&format!(
                "--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n"
            ));
        }
        if let Some((field, filename, bytes)) = file {
            body.push_str(&format!(
                "--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"{field}\"; \
                 filename=\"{filename}\"\r\nContent-Type: application/x-nzb\r\n\r\n{bytes}\r\n"
            ));
        }
        body.push_str(&format!("--{BOUNDARY}--\r\n"));
        let request = Request::builder()
            .method("POST")
            .uri(format!("/api?{}", encoded(query)))
            .header(
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={BOUNDARY}"),
            )
            .body(Body::from(body))
            .unwrap();
        self.send(request).await
    }

    // `mode` as the Arr apps send it with a key that may control the queue.
    async fn call(&self, mode: &str, params: &[(&str, &str)]) -> Value {
        self.call_as(CONTROL, mode, params).await.json()
    }

    async fn call_as(&self, key: &str, mode: &str, params: &[(&str, &str)]) -> Reply {
        let mut query = vec![("mode", mode)];
        query.extend_from_slice(params);
        query.extend([("apikey", key), ("output", "json")]);
        self.get("/api", &query).await
    }

    async fn queue(&self, params: &[(&str, &str)]) -> Value {
        self.call("queue", params).await["queue"].take()
    }

    async fn history(&self, params: &[(&str, &str)]) -> Value {
        self.call("history", params).await["history"].take()
    }

    // Wait until the queue's `id` passes `done`.
    async fn job_when(&self, id: u64, done: impl Fn(&JobInfo) -> bool) -> JobInfo {
        let mut revisions = self.handle.subscribe_job_changes();
        loop {
            revisions.mark_unchanged();
            if let Ok(job) = self.handle.get_job(JobId(id))
                && done(&job)
            {
                return job;
            }
            revisions.changed().await.unwrap();
        }
    }

    // Wait until the queue no longer holds `id`.
    async fn job_gone(&self, id: u64) {
        let mut revisions = self.handle.subscribe_job_changes();
        loop {
            revisions.mark_unchanged();
            if !self.handle.queued_job_ids().contains(&JobId(id)) {
                return;
            }
            revisions.changed().await.unwrap();
        }
    }
}

fn nzo(id: u64) -> String {
    format!("SABnzbd_nzo_{id}")
}

// The Weaver job a `SABnzbd_nzo_` id names.
fn job_of(nzo_id: &Value) -> u64 {
    nzo_id
        .as_str()
        .and_then(|id| id.strip_prefix("SABnzbd_nzo_"))
        .and_then(|id| id.parse().ok())
        .unwrap_or_else(|| panic!("{nzo_id} names no Weaver job"))
}

fn slots(listing: &Value) -> &[Value] {
    listing["slots"].as_array().expect("a slots list")
}

fn slot_ids(listing: &Value) -> Vec<u64> {
    slots(listing)
        .iter()
        .map(|slot| job_of(&slot["nzo_id"]))
        .collect()
}

fn sorted_slot_ids(listing: &Value) -> Vec<u64> {
    let mut ids = slot_ids(listing);
    ids.sort_unstable();
    ids
}

fn assert_has_keys(object: &Value, keys: &[&str]) {
    let object = object.as_object().expect("an object");
    let missing: Vec<_> = keys
        .iter()
        .filter(|key| !object.contains_key(**key))
        .collect();
    assert!(missing.is_empty(), "missing {missing:?}");
}

// SABnzbd's answer to a call it could not act on (`report`, api.py:1322).
#[track_caller]
fn assert_error(reply: &Value, message: &str) {
    assert_eq!(reply, &json!({ "status": false, "error": message }));
}

fn category(name: &str) -> CategoryConfig {
    serde_json::from_value(json!({ "name": name })).unwrap()
}

// A job of 100 MiB, 25 of them downloaded, in `status`.
fn job(id: u64, status: JobStatus) -> JobInfo {
    let (download_state, post_state, run_state) = runtime_lanes_from_status_snapshot(&status);
    let error = match &status {
        JobStatus::Failed { error } => Some(error.to_string()),
        _ => None,
    };
    let failure_cause = match &status {
        JobStatus::Failed { error } => Some(error.code()),
        JobStatus::Partial => {
            Some(weaver_server_core::jobs::job_failure::JobFailureCode::ArchiveUnreadable)
        }
        _ => None,
    };
    JobInfo {
        protocol: weaver_server_core::Protocol::Nzb,
        job_id: JobId(id),
        job_hash: None,
        name: format!("Queue.Release.{id}"),
        status,
        download_state,
        finalizing_download: false,
        fetching_repair_data: false,
        post_state,
        run_state,
        progress: 0.25,
        total_bytes: 100 * MIB,
        downloaded_bytes: 25 * MIB,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        phase_progress: Vec::new(),
        failed_bytes: 0,
        health: 1000,
        critical_health: None,
        feed_stop: None,
        terminal_discards: Vec::new(),
        total_files: 1,
        completed_files: 0,
        remaining_par_files: 0,
        file_remaining_bytes: Vec::new(),
        file_parked_bytes: Vec::new(),
        remaining_bytes: 75 * MIB,
        wanted_bytes: 100 * MIB,
        password: None,
        category: Some("tv".into()),
        metadata: Vec::new().into(),
        output_dir: None,
        output_share: None,
        failure: None,
        send_wait: None,
        failure_cause,
        error,
        download_wait_reason: None,
        download_retry_at_epoch_ms: None,
        disk_need_bytes: None,
        disk_free_bytes: None,
        created_at_epoch_ms: 1_700_000_000_000.0 + id as f64 * 1000.0,
        server_attribution: Vec::new(),
    }
}

// A finished job, finished `id` seconds after the first.
fn finished(id: u64, status: HistoryStatus) -> JobHistoryRow {
    let complete = status == HistoryStatus::Complete;
    let failed = status == HistoryStatus::Failed;
    JobHistoryRow {
        protocol: weaver_server_core::Protocol::Nzb,
        job_id: id,
        job_hash: None,
        name: format!("History.Release.{id}"),
        status,
        failure_cause: (status == HistoryStatus::Failed)
            .then(|| weaver_server_core::jobs::job_failure::JobFailureCode::MissingArticles.into()),
        error_message: failed.then(|| "article failures".to_owned()),
        total_bytes: 456,
        downloaded_bytes: if complete { 456 } else { 100 },
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: if failed { 356 } else { 0 },
        health: if failed { 100 } else { 1000 },
        category: Some("tv".into()),
        output_dir: Some(format!("/downloads/tv/History.Release.{id}")),
        nzb_path: None,
        created_at: 1_700_000_000,
        completed_at: 1_700_001_000 + id as i64,
        metadata: Vec::new().into(),
        server_attribution: None,
        archived_at: None,
        output_share: None,
        failure: None,
    }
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

// The statuses the Arr apps can read: any other word fails their whole
// reply. Sonarr and Radarr SabnzbdDownloadStatus.cs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
enum SabStatus {
    Grabbing,
    Queued,
    Paused,
    Checking,
    Downloading,
    QuickCheck,
    Verifying,
    Repairing,
    Fetching,
    Extracting,
    Moving,
    Running,
    Completed,
    Failed,
    Deleted,
    Propagating,
}

fn status_of(slot: &Value) -> SabStatus {
    serde_json::from_value(slot["status"].clone())
        .unwrap_or_else(|error| panic!("an Arr app cannot read this status: {error}"))
}

// What the Arr apps make of a slot (`DownloadItemStatus`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ArrStatus {
    Queued,
    Paused,
    Downloading,
    Completed,
    Failed,
    Warning,
    // The slot is passed over.
    Skipped,
}

// Sonarr Sabnzbd.cs GetQueue, L55-106; Radarr the same.
fn arr_queue_status(queue: &Value, slot: &Value) -> ArrStatus {
    let status = status_of(slot);
    let held = queue["paused"] == true && slot["priority"] != "Force";
    match status {
        SabStatus::Deleted => ArrStatus::Skipped,
        _ if held => ArrStatus::Paused,
        SabStatus::Paused => ArrStatus::Paused,
        SabStatus::Queued | SabStatus::Grabbing | SabStatus::Propagating => ArrStatus::Queued,
        SabStatus::Checking
        | SabStatus::Downloading
        | SabStatus::QuickCheck
        | SabStatus::Verifying
        | SabStatus::Repairing
        | SabStatus::Fetching
        | SabStatus::Extracting
        | SabStatus::Moving
        | SabStatus::Running
        | SabStatus::Completed
        | SabStatus::Failed => ArrStatus::Downloading,
    }
}

// Sonarr Sabnzbd.cs GetHistory, L108-182; Radarr the same.
fn arr_history_status(slot: &Value) -> ArrStatus {
    match status_of(slot) {
        SabStatus::Deleted => ArrStatus::Skipped,
        SabStatus::Failed
            if slot["fail_message"] == "Unpacking failed, write error or disk is full?" =>
        {
            ArrStatus::Warning
        }
        SabStatus::Failed => ArrStatus::Failed,
        SabStatus::Completed => ArrStatus::Completed,
        SabStatus::Grabbing
        | SabStatus::Queued
        | SabStatus::Paused
        | SabStatus::Checking
        | SabStatus::Downloading
        | SabStatus::QuickCheck
        | SabStatus::Verifying
        | SabStatus::Repairing
        | SabStatus::Fetching
        | SabStatus::Extracting
        | SabStatus::Moving
        | SabStatus::Running
        | SabStatus::Propagating => ArrStatus::Downloading,
    }
}
