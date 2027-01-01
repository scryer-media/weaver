// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use weaver_server_core::categories::queries::CategoriesQueries;
use weaver_server_core::persistence::WriteLabel;
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_core::rss::RssPersistenceQueries;
use weaver_server_core::rss::RssQueries;
use weaver_server_core::settings::repository::SettingsRepositoryQueries;
use weaver_server_core::settings::service::SettingsServiceQueries;
use weaver_server_core::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use weaver_server_core::torrents::queries::TorrentsQueries;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use tokio::sync::{RwLock, broadcast};
use tower::ServiceExt;
use weaver_json::{Value, json};

use weaver_server_core::auth::{
    ApiKeyAuthRow, ApiKeyCache, CallerScope, LoginAuthCache, hash_api_key,
};
use weaver_server_core::clock::SystemClock;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::operations::metrics::PipelineMetrics;
use weaver_server_core::post_processing::model::PostProcessingSettings;
use weaver_server_core::proxies::BodyError;
use weaver_server_core::proxies::{
    EgressBinding, LegPath, ResolvedBy, RoutingPolicy, SYSTEM_EGRESS_ID, TorrentScope,
};
use weaver_server_core::settings::model::{Config, SharedConfig};
use weaver_server_core::settings::{
    BlocklistSource, Leaf, Seeding, SeedingGoalMode, SeedingPolicy, TorrentConfig, TorrentLimit,
};
use weaver_server_core::torrents::identity::IDENTITY;
use weaver_server_core::torrents::leg_fault::{BlocklistFetchFault, LegFault};
use weaver_server_core::torrents::net::LegKind;
use weaver_server_core::torrents::service::{JobEnv, TorrentService, TorrentSettings, TorrentView};
use weaver_server_core::torrents::sessions::{
    IpRanges, OpenLeg, RouteKey, RoutePlan, Routes, SessionEnv, Sessions,
};
use weaver_server_core::torrents::{
    TorrentAvailability, TorrentFile, TorrentSource, TorrentState, status,
};
use weaver_server_core::watch_folder::WatchFolderService;
use weaver_server_core::{Database, SchedulerHandle, SharedPipelineState};

use super::*;

const ADMIN: &str = "facade-admin-key";
const READER: &str = "facade-read-key";

// A route that opens no session: nothing here reaches a network. It plans
// down unless `up`, which lets a URL be fetched over its leg.
#[derive(Default)]
struct Offline {
    up: bool,
    stream_only: Option<TorrentScope>,
}

impl Routes for Offline {
    fn plan(&self, scope: TorrentScope) -> RoutePlan {
        RoutePlan::new(
            scope,
            RoutingPolicy::default(),
            SYSTEM_EGRESS_ID,
            vec![weaver_server_core::torrents::sessions::ExitPlan {
                position: 0,
                kind: if self.stream_only == Some(scope) {
                    LegKind::Ladder
                } else {
                    LegKind::System
                },
                key: RouteKey::of(SYSTEM_EGRESS_ID, &EgressBinding::System, &LegPath::Direct),
                names: Some(ResolvedBy::Host),
                down: (!self.up).then(|| {
                    weaver_server_core::torrents::sessions::RouteFailure::leg_down(
                        weaver_server_core::proxies::LegDown::said("offline"),
                    )
                }),
                members: Vec::new(),
            }],
        )
    }

    fn leg_down(
        &self,
        _: &RoutePlan,
    ) -> Option<weaver_server_core::torrents::sessions::RouteFailure> {
        (!self.up).then(|| {
            weaver_server_core::torrents::sessions::RouteFailure::leg_down(
                weaver_server_core::proxies::LegDown::said("offline"),
            )
        })
    }

    fn open<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _: &'life1 RoutePlan,
        _: usize,
    ) -> Pin<Box<dyn Future<Output = Result<OpenLeg, LegFault>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async {
            Err(LegFault::Route(
                weaver_server_core::proxies::LegDown::said("offline").into(),
            ))
        })
    }

    fn fetch_blocklist<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _: &'life1 reqwest::Url,
    ) -> Pin<Box<dyn Future<Output = Result<IpRanges, BlocklistFetchFault>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async { Err(BlocklistFetchFault::Body(BodyError::Broken)) })
    }
}

// A scheduler with no pipeline behind it: bandwidth changes and holds are
// written to its queue, where the facade reads them back.
fn scheduler() -> SchedulerHandle {
    let (event_tx, _) = broadcast::channel(1);
    SchedulerHandle::new(
        event_tx,
        SharedPipelineState::new(PipelineMetrics::new(), vec![]),
    )
}

fn config(complete_dir: &std::path::Path) -> SharedConfig {
    Arc::new(RwLock::new(Config {
        upload_cap: None,
        seeding: None,
        posting: Default::default(),
        torrent: TorrentConfig {
            enabled: true,
            ..TorrentConfig::default()
        },
        data_dir: complete_dir.to_string_lossy().into_owned(),
        hardware_profile: None,
        intermediate_dir: None,
        complete_dir: Some(complete_dir.to_string_lossy().into_owned()),
        delete_failed_job_files: None,
        history_retention_days: None,
        servers: vec![],
        categories: vec![],
        retry: None,
        bandwidth: Default::default(),
        cleanup_after_extract: None,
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

struct Rig {
    app: Router,
    context: TorrentFacadeContext,
    db: Database,
    config: SharedConfig,
    keys: ApiKeyCache,
    _dir: tempfile::TempDir,
}

async fn rig_with(torrents_on: bool) -> Rig {
    rig_from(torrents_on, RuntimeSecurityConfig::default(), scheduler()).await
}

async fn rig_from(
    torrents_on: bool,
    security: RuntimeSecurityConfig,
    handle: SchedulerHandle,
) -> Rig {
    rig_on(
        torrents_on,
        security,
        handle,
        Offline::default(),
        Api::LATEST,
    )
    .await
}

// A rig that answers as the client of `api`.
async fn rig_as(api: Api) -> Rig {
    rig_on(
        true,
        RuntimeSecurityConfig::default(),
        scheduler(),
        Offline::default(),
        api,
    )
    .await
}

async fn rig_on(
    torrents_on: bool,
    security: RuntimeSecurityConfig,
    handle: SchedulerHandle,
    routes: Offline,
    api: Api,
) -> Rig {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let torrents = if torrents_on {
        let torrents = client(&db, dir.path(), routes);
        torrents.start().await.unwrap();
        torrents.publish_to(handle.clone());
        Some(torrents)
    } else {
        None
    };
    rig_around(dir, db, torrents, None, security, handle, api)
}

// A torrent client over `db`, its files under `dir`, not yet started.
fn client(db: &Database, dir: &std::path::Path, routes: Offline) -> TorrentService {
    let sessions = Sessions::new(
        Arc::new(routes),
        SessionEnv {
            root: dir.join("sessions"),
        },
        db.clone(),
    );
    TorrentService::new(
        db.clone(),
        sessions,
        TorrentSettings {
            upload_cap: None,
            complete_dir: dir.join("complete"),
            categories: Default::default(),
            seeding: None,
            torrent: TorrentConfig {
                enabled: true,
                ..TorrentConfig::default()
            },
        },
        JobEnv::unbounded(),
        Arc::new(SystemClock),
    )
}

// The facade over `db` and the torrent client given.
fn rig_around(
    dir: tempfile::TempDir,
    db: Database,
    torrents: Option<TorrentService>,
    torrent_create: Option<TorrentCreateService>,
    security: RuntimeSecurityConfig,
    handle: SchedulerHandle,
    api: Api,
) -> Rig {
    let complete = dir.path().join("complete");
    let config = config(&complete);
    let keys = ApiKeyCache::default();
    for (id, key, scope) in [
        (1, ADMIN, CallerScope::Admin),
        (2, READER, CallerScope::Read),
    ] {
        keys.upsert(ApiKeyAuthRow {
            key_hash: hash_api_key(key),
            id,
            scope,
        });
    }
    if let Some(torrents) = &torrents {
        torrents.make_categories_in(config.clone());
    }
    let context = TorrentFacadeContext::new(
        db.clone(),
        handle.clone(),
        weaver_server_api::ScheduledResumeCoordinator::new(db.clone(), handle.clone()),
        config.clone(),
        LoginAuthCache::default(),
        keys.clone(),
        super::super::SessionToken(Arc::new("browser-session-token".to_owned())),
        security,
        WatchFolderService::new(db.clone(), handle.clone(), config.clone()),
        torrents,
        torrent_create,
        RssService::new(handle, config.clone(), db.clone()),
        api,
        None,
    );
    Rig {
        app: build_torrent_facade_routes(TorrentAvailability::AVAILABLE, context.clone())
            .layer(Extension(LoginRateLimiter::default())),
        context,
        db,
        config,
        keys,
        _dir: dir,
    }
}

async fn rig() -> Rig {
    rig_with(true).await
}

// `before`'s server started again over the torrents it kept, the load of
// them held before its first page: the facade answers, and none is read.
async fn rig_loading(before: Rig) -> (Rig, TorrentService) {
    let Rig {
        context, db, _dir, ..
    } = before;
    context.inner.torrents.as_ref().unwrap().stop().await;
    let handle = scheduler();
    let torrents = client(&db, _dir.path(), Offline::default());
    torrents.hold_load(true);
    torrents.start_loading().await.unwrap();
    torrents.publish_to(handle.clone());
    let rig = rig_around(
        _dir,
        db,
        Some(torrents.clone()),
        None,
        RuntimeSecurityConfig::default(),
        handle,
        Api::LATEST,
    );
    (rig, torrents)
}

struct Reply {
    status: StatusCode,
    cookie: Option<String>,
    body: String,
}

impl Reply {
    fn json(&self) -> Value {
        weaver_json::from_str(&self.body).unwrap_or_else(|_| panic!("not JSON: {}", self.body))
    }
}

impl Rig {
    async fn send(&self, request: Request<Body>) -> Reply {
        let response = self.app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let cookie = response
            .headers()
            .get(header::SET_COOKIE)
            .map(|value| value.to_str().unwrap().to_owned());
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        crate::http::json_response::tests::written_as_before(&body);
        Reply {
            status,
            cookie,
            body: String::from_utf8(body.to_vec()).unwrap(),
        }
    }

    async fn get(&self, path: &str) -> Reply {
        self.send(
            Request::get(path)
                .header("x-api-key", ADMIN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
    }

    async fn post(&self, path: &str, form: &str) -> Reply {
        self.post_as(path, form, ADMIN).await
    }

    // The status of a `setPreferences` of `json`.
    async fn set_preferences(&self, json: &str) -> StatusCode {
        self.post(
            "/api/v2/app/setPreferences",
            &format!("json={}", url_encode(json)),
        )
        .await
        .status
    }

    async fn post_as(&self, path: &str, form: &str, key: &str) -> Reply {
        self.send(
            Request::post(path)
                .header(header::AUTHORIZATION, format!("Bearer {key}"))
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::from(form.to_owned()))
                .unwrap(),
        )
        .await
    }

    async fn add_file(&self, metainfo: &[u8], fields: &[(&str, &str)]) -> Reply {
        self.add_file_as(metainfo, fields, ADMIN).await
    }

    async fn add_file_as(&self, metainfo: &[u8], fields: &[(&str, &str)], key: &str) -> Reply {
        let boundary = "facade-boundary";
        let mut body = Vec::new();
        for (name, value) in fields {
            body.extend_from_slice(
                format!(
                    "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n"
                )
                .as_bytes(),
            );
        }
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"torrents\"; filename=\"a.torrent\"\r\nContent-Type: application/x-bittorrent\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(metainfo);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        self.send(
            Request::post("/api/v2/torrents/add")
                .header("x-api-key", key)
                .header(
                    header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(body))
                .unwrap(),
        )
        .await
    }

    async fn torrents(&self) -> Vec<Value> {
        self.get("/api/v2/torrents/info")
            .await
            .json()
            .as_array()
            .unwrap()
            .clone()
    }
}

fn bstr(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(format!("{}:", bytes.len()).as_bytes());
    out.extend_from_slice(bytes);
}

// A one-file torrent's metainfo.
fn metainfo(name: &str, length: usize, private: bool) -> Vec<u8> {
    // No content is ever fetched, so the piece hashes only need the right length.
    let pieces = vec![0u8; length.div_ceil(1024) * 20];
    let mut info = b"d".to_vec();
    bstr(&mut info, b"length");
    info.extend_from_slice(format!("i{length}e").as_bytes());
    bstr(&mut info, b"name");
    bstr(&mut info, name.as_bytes());
    bstr(&mut info, b"piece length");
    info.extend_from_slice(b"i1024e");
    bstr(&mut info, b"pieces");
    bstr(&mut info, &pieces);
    if private {
        bstr(&mut info, b"private");
        info.extend_from_slice(b"i1e");
    }
    info.push(b'e');
    let mut out = b"d".to_vec();
    bstr(&mut out, b"info");
    out.extend_from_slice(&info);
    out.push(b'e');
    out
}

// A torrent of `count` files `f0.bin`, `f1.bin`, ... of 1500 bytes each in
// a folder `name`.
fn metainfo_of_files(name: &str, count: usize) -> Vec<u8> {
    let length = 1500;
    let pieces = vec![0u8; (count * length).div_ceil(1024) * 20];
    let mut info = b"d".to_vec();
    bstr(&mut info, b"files");
    info.push(b'l');
    for index in 0..count {
        info.push(b'd');
        bstr(&mut info, b"length");
        info.extend_from_slice(format!("i{length}e").as_bytes());
        bstr(&mut info, b"path");
        info.push(b'l');
        bstr(&mut info, format!("f{index}.bin").as_bytes());
        info.extend_from_slice(b"ee");
    }
    info.push(b'e');
    bstr(&mut info, b"name");
    bstr(&mut info, name.as_bytes());
    bstr(&mut info, b"piece length");
    info.extend_from_slice(b"i1024e");
    bstr(&mut info, b"pieces");
    bstr(&mut info, &pieces);
    info.push(b'e');
    let mut out = b"d".to_vec();
    bstr(&mut out, b"info");
    out.extend_from_slice(&info);
    out.push(b'e');
    out
}

fn view(state: TorrentState) -> TorrentView {
    TorrentView {
        job_id: JobId(1),
        name: "a".into(),
        original_name: "a".into(),
        single_file: None,
        infohash: "AB".repeat(20),
        infohash_v1: Some("ab".repeat(20)),
        infohash_v2: None,
        version: None,
        magnet: format!("magnet:?xt=urn:btih:{}", "ab".repeat(20)),
        source: TorrentSource::Metainfo,
        state,
        detail: None,
        stated: None,
        stop_cause: None,
        disk_need_bytes: None,
        disk_free_bytes: None,
        route_reason: None,
        paused_by: None,
        category: None,
        cross_seed: None,
        scope: TorrentScope::Default,
        private: false,
        forced: false,
        progress: 0.5,
        check_progress: None,
        total_bytes: 10,
        have_bytes: 5,
        wanted_bytes: 10,
        wanted_have_bytes: 5,
        uploaded_bytes: 0,
        downloaded_bytes: 5,
        run_uploaded_bytes: 0,
        run_downloaded_bytes: 5,
        ratio: 0.0,
        download_bps: 0,
        upload_bps: 0,
        upload_limit: None,
        download_limit: None,
        eta_seconds: None,
        peers: 0,
        seeds: 0,
        leechers: 0,
        max_peers: 100,
        swarm_seeds: None,
        swarm_leechers: None,
        reannounce_seconds: None,
        active_seconds: 0,
        seeding_seconds: 0,
        consecutive_seeding_seconds: 0,
        download_avg_bps: 0,
        upload_avg_bps: 0,
        wasted_bytes: 0,
        last_seen_complete_ms: None,
        last_activity_ms: None,
        pieces: None,
        created_by: None,
        created_at_ms: None,
        comment: None,
        added_at_ms: 1_700_000_000_000,
        completed_at_ms: None,
        storage_dir: Some("/complete/tv/a".into()),
        files_dir: None,
        move_to: None,
        queue_position: None,
        seeding_left: None,
        seeding_goals: Vec::new(),
        seeding_goal_met: false,
        seeding_override: None,
        seeding_policy: Seeding::default(),
        seeding_levels: Default::default(),
        tracker_rule: None,
        tracker_rule_id: None,
        upload_cap: None,
        unpack: true,
        unpack_override: None,
        unpack_end: None,
        content_ready: false,
        route: None,
        files: Vec::new(),
        sequential: false,
        first_last_piece_first: false,
        super_seeding: false,
        file_have: Vec::new(),
        trackers: Vec::new(),
        metadata: Default::default(),
        tags: Vec::new(),
        clock: Default::default(),
    }
}

// Each tracker status reads as the client's number for it, with the
// tracker's own counts and message, and who named it.
#[test]
fn a_trackers_status_reads_as_the_clients_number() {
    let tracker = |status: TrackerStatus| TorrentTracker {
        tier: 1,
        url: "http://tracker.invalid/announce".into(),
        named_by: weaver_server_core::torrents::NamedBy::Torrent,
        status,
        updating: false,
        last_announce_ms: None,
        next_announce_ms: None,
        min_announce_ms: None,
        message: None,
        i2p_cause: None,
        seeders: None,
        leechers: None,
        downloaded: None,
        peers: None,
        fails: 0,
        resolved_by: None,
    };
    let numbers: Vec<Value> = [
        TrackerStatus::Disabled,
        TrackerStatus::NotContacted,
        TrackerStatus::Working,
        TrackerStatus::NotWorking,
        TrackerStatus::TrackerError,
        TrackerStatus::Unreachable,
        // libtorrent fails it with `unsupported_url_protocol`.
        TrackerStatus::Unsupported,
    ]
    .into_iter()
    .map(|status| tracker_json(&tracker(status), CallerScope::Admin, Api::LATEST)["status"].clone())
    .collect();
    assert_eq!(numbers, [0, 1, 2, 4, 5, 6, 4]);
    // Before 5.2 a failed tracker is only not working.
    let numbers: Vec<Value> = [TrackerStatus::TrackerError, TrackerStatus::Unreachable]
        .into_iter()
        .map(|status| {
            tracker_json(&tracker(status), CallerScope::Admin, Api::V5_1)["status"].clone()
        })
        .collect();
    assert_eq!(numbers, [4, 4]);

    let working = tracker_json(
        &TorrentTracker {
            updating: true,
            seeders: Some(3),
            leechers: Some(5),
            downloaded: Some(9),
            peers: Some(7),
            next_announce_ms: Some(1_800_500),
            min_announce_ms: Some(30_000),
            resolved_by: Some(ResolvedBy::Proxy),
            ..tracker(TrackerStatus::Working)
        },
        CallerScope::Admin,
        Api::LATEST,
    );
    assert_eq!(
        working,
        weaver_json::json!({
            "url": "http://tracker.invalid/announce",
            "tier": 1,
            "source": "TORRENT",
            "updating": true,
            "status": 2,
            "msg": "",
            "num_peers": 7,
            "num_seeds": 3,
            "num_leeches": 5,
            "num_downloaded": 9,
            "next_announce": 1_800,
            "min_announce": 30,
            "endpoints": [],
            "resolved_by": "PROXY",
        })
    );
    let failed = tracker_json(
        &TorrentTracker {
            message: Some("refused".into()),
            ..tracker(TrackerStatus::NotWorking)
        },
        CallerScope::Admin,
        Api::LATEST,
    );
    assert_eq!(
        (
            &failed["status"],
            &failed["num_seeds"],
            &failed["msg"],
            &failed["resolved_by"]
        ),
        (
            &Value::from(4),
            &Value::from(-1),
            &Value::from("refused"),
            &Value::Null
        )
    );
    let added = tracker_json(
        &TorrentTracker {
            named_by: weaver_server_core::torrents::NamedBy::Operator,
            ..tracker(TrackerStatus::Working)
        },
        CallerScope::Admin,
        Api::LATEST,
    );
    assert_eq!(added["source"], "OPERATOR");
}

#[test]
fn every_weaver_state_maps_to_one_client_state() {
    let done = Some(1_700_000_100_000);
    let cases: Vec<(TorrentView, &str)> = vec![
        (view(TorrentState::Queued), "queuedDL"),
        (
            TorrentView {
                completed_at_ms: done,
                ..view(TorrentState::Queued)
            },
            "queuedUP",
        ),
        (view(TorrentState::FetchingMetadata), "metaDL"),
        (view(TorrentState::CheckingResumeData), "checkingResumeData"),
        (
            TorrentView {
                completed_at_ms: done,
                ..view(TorrentState::CheckingResumeData)
            },
            "checkingResumeData",
        ),
        (view(TorrentState::CheckingFiles), "checkingDL"),
        (
            TorrentView {
                completed_at_ms: done,
                ..view(TorrentState::CheckingFiles)
            },
            "checkingUP",
        ),
        (view(TorrentState::Downloading), "downloading"),
        (
            TorrentView {
                forced: true,
                ..view(TorrentState::Downloading)
            },
            "forcedDL",
        ),
        (view(TorrentState::Stalled), "stalledDL"),
        (
            TorrentView {
                completed_at_ms: done,
                ..view(TorrentState::Stalled)
            },
            "stalledUP",
        ),
        (
            TorrentView {
                completed_at_ms: done,
                upload_bps: 9,
                ..view(TorrentState::Seeding)
            },
            "uploading",
        ),
        (
            TorrentView {
                completed_at_ms: done,
                ..view(TorrentState::Seeding)
            },
            "stalledUP",
        ),
        (
            TorrentView {
                completed_at_ms: done,
                forced: true,
                ..view(TorrentState::Seeding)
            },
            "forcedUP",
        ),
        (view(TorrentState::Paused), "stoppedDL"),
        (
            TorrentView {
                completed_at_ms: done,
                ..view(TorrentState::Paused)
            },
            "stoppedUP",
        ),
        (
            TorrentView {
                completed_at_ms: done,
                stated: Some(status::Stated::GoalMet),
                stop_cause: Some(status::StopCause::GoalMet),
                ..view(TorrentState::Stopped)
            },
            "stoppedUP",
        ),
        (
            TorrentView {
                detail: Some(status::TorrentDetail::said("disk failed")),
                stop_cause: Some(status::StopCause::Error),
                ..view(TorrentState::Stopped)
            },
            "error",
        ),
        // A seed Weaver holds is queued, never stopped: the schedule's hold,
        // a speed test's, and a stop that is neither an error nor a met goal
        // (a wind-down, torrents off). The user's own hold is stopped.
        (
            TorrentView {
                completed_at_ms: done,
                paused_by: Some(HoldOrigin::Scheduled),
                ..view(TorrentState::Queued)
            },
            "queuedUP",
        ),
        (
            TorrentView {
                completed_at_ms: done,
                paused_by: Some(HoldOrigin::SpeedTest),
                ..view(TorrentState::Queued)
            },
            "queuedUP",
        ),
        (
            TorrentView {
                paused_by: Some(HoldOrigin::Manual),
                ..view(TorrentState::Queued)
            },
            "stoppedDL",
        ),
        (
            TorrentView {
                completed_at_ms: done,
                paused_by: Some(HoldOrigin::Manual),
                ..view(TorrentState::Queued)
            },
            "stoppedUP",
        ),
        (
            TorrentView {
                completed_at_ms: done,
                stop_cause: Some(status::StopCause::TorrentsOff),
                ..view(TorrentState::Stopped)
            },
            "queuedUP",
        ),
        (
            TorrentView {
                stop_cause: Some(status::StopCause::TorrentsOff),
                ..view(TorrentState::Stopped)
            },
            "queuedDL",
        ),
        (
            TorrentView {
                stop_cause: Some(status::StopCause::Asked),
                ..view(TorrentState::Stopped)
            },
            "queuedDL",
        ),
        (
            TorrentView {
                completed_at_ms: done,
                stop_cause: Some(status::StopCause::WoundDown),
                ..view(TorrentState::Stopped)
            },
            "queuedUP",
        ),
        (
            TorrentView {
                stop_cause: Some(status::StopCause::WoundDown),
                ..view(TorrentState::Stopped)
            },
            "queuedDL",
        ),
        // A failed copy is a fault, complete or not.
        (
            TorrentView {
                stated: Some(status::Stated::CopyFailed),
                stop_cause: Some(status::StopCause::CopyFailed),
                ..view(TorrentState::Stopped)
            },
            "error",
        ),
        (
            TorrentView {
                completed_at_ms: done,
                stated: Some(status::Stated::CopyFailed),
                stop_cause: Some(status::StopCause::CopyFailed),
                ..view(TorrentState::Stopped)
            },
            "error",
        ),
        // So is a save folder that leads elsewhere.
        (
            TorrentView {
                completed_at_ms: done,
                stated: Some(status::Stated::FolderChanged),
                stop_cause: Some(status::StopCause::FolderChanged),
                ..view(TorrentState::Stopped)
            },
            "error",
        ),
    ];
    for (view, expected) in cases {
        assert_eq!(state(&view), expected, "{:?}", view.state);
    }
}

// The status filters a client of qBittorrent's asks with. Any other name
// filters nothing, as `all` does.
#[test]
fn each_status_filter_keeps_its_name() {
    use StatusFilter as F;
    for (name, filter) in [
        ("downloading", F::Downloading),
        ("seeding", F::Seeding),
        ("completed", F::Completed),
        ("stopped", F::Stopped),
        ("running", F::Running),
        ("active", F::Active),
        ("inactive", F::Inactive),
        ("stalled", F::Stalled),
        ("stalled_uploading", F::StalledUploading),
        ("stalled_downloading", F::StalledDownloading),
        ("checking", F::Checking),
        ("moving", F::Moving),
        ("errored", F::Errored),
    ] {
        assert_eq!(F::named(name), Some(filter), "{name}");
    }
    for name in ["", "all", "paused", "Downloading", "unheard_of"] {
        assert_eq!(F::named(name), None, "{name}");
        assert!(wanted(&view(TorrentState::Downloading), F::named(name)));
    }
}

// The state strings a client of qBittorrent's reads.
#[test]
fn each_client_state_keeps_its_wire_string() {
    for (state, wire) in [
        (ClientState::StoppedDownload, "stoppedDL"),
        (ClientState::StoppedUpload, "stoppedUP"),
        (ClientState::QueuedDownload, "queuedDL"),
        (ClientState::QueuedUpload, "queuedUP"),
        (ClientState::FetchingMetadata, "metaDL"),
        (ClientState::CheckingResumeData, "checkingResumeData"),
        (ClientState::CheckingDownload, "checkingDL"),
        (ClientState::CheckingUpload, "checkingUP"),
        (ClientState::ForcedDownload, "forcedDL"),
        (ClientState::Downloading, "downloading"),
        (ClientState::StalledDownload, "stalledDL"),
        (ClientState::StalledUpload, "stalledUP"),
        (ClientState::ForcedUpload, "forcedUP"),
        (ClientState::Uploading, "uploading"),
        (ClientState::Moving, "moving"),
        (ClientState::MissingFiles, "missingFiles"),
        (ClientState::Error, "error"),
    ] {
        assert_eq!(state.wire(), wire, "{state:?}");
    }
}

// A torrent held for its files missing reads as missingFiles, complete or
// not (qBittorrent serialize_torrent.cpp:50), and passes the errored filter
// and the running one, as it is not stopped (qBittorrent torrentfilter.cpp
// and `TorrentImpl::isErrored`, torrentimpl.cpp:1257-1261).
#[test]
fn a_torrent_missing_its_files_reads_as_missing_files() {
    let missing = view(TorrentState::FilesMissing);
    let complete = TorrentView {
        completed_at_ms: Some(1),
        ..view(TorrentState::FilesMissing)
    };
    for view in [&missing, &complete] {
        assert_eq!(state(view), "missingFiles");
        assert!(wanted(view, StatusFilter::named("errored")));
        assert!(wanted(view, StatusFilter::named("running")));
        for filter in [
            "downloading",
            "seeding",
            "completed",
            "stopped",
            "stalled",
            "checking",
            "moving",
        ] {
            assert!(!wanted(view, StatusFilter::named(filter)), "{filter}");
        }
    }
}

// A torrent checking its resume data passes the checking filter alone of
// the state filters (qBittorrent torrentfilter.cpp:186-190); a queued one
// still reads as queued.
#[test]
fn a_starting_torrent_passes_the_checking_filter() {
    let starting = view(TorrentState::CheckingResumeData);
    assert!(wanted(&starting, StatusFilter::named("checking")));
    for filter in [
        "downloading",
        "seeding",
        "completed",
        "stopped",
        "stalled",
        "moving",
        "errored",
    ] {
        assert!(!wanted(&starting, StatusFilter::named(filter)), "{filter}");
    }
    assert!(wanted(&starting, StatusFilter::named("running")));
    let queued = view(TorrentState::Queued);
    assert_eq!(state(&queued), "queuedDL");
    assert!(!wanted(&queued, StatusFilter::named("checking")));
}

// qBittorrent `TorrentImpl::progress` (torrentimpl.cpp:927-947): while a
// torrent is checked, its progress is how far the check has read, not the
// pieces in hand; otherwise it is the pieces in hand.
#[test]
fn a_checked_torrent_reads_as_far_as_its_check_has_read() {
    let mut checking = view(TorrentState::CheckingFiles);
    checking.progress = 1.0;
    checking.check_progress = Some(0.25);
    assert_eq!(progress(&checking), 0.25);
    let mut seeding = view(TorrentState::Seeding);
    seeding.progress = 1.0;
    assert_eq!(progress(&seeding), 1.0);
}

fn file(index: u32, path: &str) -> TorrentFile {
    TorrentFile {
        index,
        path: path.into(),
        length: 5,
        priority: weaver_server_core::torrents::FilePriority::Normal,
        original: None,
    }
}

#[test]
fn content_path_is_the_output_and_save_path_holds_it() {
    let info = info(&view(TorrentState::Downloading), CallerScope::Admin);
    assert_eq!(info["content_path"], "/complete/tv/a");
    assert_eq!(info["save_path"], "/complete/tv");
    assert_eq!(info["hash"], "ab".repeat(20));
    assert_eq!(info["eta"], ETA_UNKNOWN);
    assert_eq!(info["added_on"], 1_700_000_000);
    assert_eq!(info["completion_on"], -1);
}

// libtorrent's `all_time_*` and `total_payload_*`: the totals are the
// torrent's whole life, the session counters this run's alone.
#[test]
fn session_counters_are_this_runs_and_the_totals_all_time() {
    let resumed = TorrentView {
        uploaded_bytes: 9000,
        downloaded_bytes: 7000,
        run_uploaded_bytes: 300,
        run_downloaded_bytes: 0,
        ..view(TorrentState::Seeding)
    };
    let info = info(&resumed, CallerScope::Admin);
    assert_eq!(
        [
            &info["uploaded"],
            &info["downloaded"],
            &info["uploaded_session"],
            &info["downloaded_session"]
        ],
        [&json!(9000), &json!(7000), &json!(300), &json!(0)]
    );
}

#[test]
fn a_one_file_torrent_reads_as_its_file_and_a_folder_as_its_folder() {
    let one = TorrentView {
        name: "a.mkv".into(),
        storage_dir: Some("/complete/tv/a".into()),
        files: vec![file(0, "a.mkv")],
        single_file: Some("a.mkv".into()),
        ..view(TorrentState::Seeding)
    };
    let info_one = info(&one, CallerScope::Admin);
    // The file's name joined to its folder as the platform joins them.
    let joined = Path::new("/complete/tv/a").join("a.mkv");
    assert_eq!(info_one["content_path"], joined.to_string_lossy().as_ref());
    assert_eq!(info_one["save_path"], "/complete/tv/a");

    // Shown by another name, or with its file renamed, it is still its
    // file: by its layout, not by any name.
    let renamed = TorrentView {
        name: "Shown".into(),
        single_file: Some("b.mkv".into()),
        files: vec![file(0, "b.mkv")],
        ..one.clone()
    };
    let info_renamed = info(&renamed, CallerScope::Admin);
    let joined = Path::new("/complete/tv/a").join("b.mkv");
    assert_eq!(
        info_renamed["content_path"],
        joined.to_string_lossy().as_ref()
    );
    assert_eq!(info_renamed["save_path"], "/complete/tv/a");

    // A folder that holds one file is still a folder.
    for files in [
        vec![file(0, "a.mkv")],
        vec![file(0, "a.mkv"), file(1, "a.nfo")],
    ] {
        let folder = TorrentView {
            name: "Folder".into(),
            storage_dir: Some("/complete/tv/Folder".into()),
            files,
            ..view(TorrentState::Seeding)
        };
        let info = info(&folder, CallerScope::Admin);
        assert_eq!(info["content_path"], "/complete/tv/Folder");
        assert_eq!(info["save_path"], "/complete/tv");
    }
}

#[test]
fn a_magnet_name_shapes_no_path_before_weaver_places_it() {
    let magnet = TorrentView {
        name: "../../x".into(),
        source: TorrentSource::Magnet,
        storage_dir: None,
        ..view(TorrentState::FetchingMetadata)
    };
    let info = info(&magnet, CallerScope::Admin);
    assert_eq!(info["content_path"], "");
    assert_eq!(info["save_path"], "");
    assert_eq!(info["name"], "../../x");
}

// qBittorrent `addAction` and `SessionImpl::addTorrent`: a save path is
// read only with automatic management off, `seedMode` and the older
// `skip_checking` both skip the check, and `root_folder` stands in for a
// missing `contentLayout`.
#[test]
fn an_add_reads_where_the_files_are_and_how_they_are_laid_out() {
    let params = |fields: &[(&str, &str)]| Params {
        fields: fields
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect(),
        files: Vec::new(),
    };

    assert_eq!(placement(&params(&[])), Placement::default());
    let placed = placement(&params(&[
        ("savepath", "/data/seed"),
        ("autoTMM", "false"),
        ("skip_checking", "true"),
        ("root_folder", "false"),
    ]));
    assert_eq!(
        placed,
        Placement {
            save_path: Some("/data/seed".into()),
            layout: Some(ContentLayout::NoSubfolder),
            seed_mode: true,
            ..Placement::default()
        }
    );
    let placed = placement(&params(&[
        ("savepath", "/data/seed"),
        ("seedMode", "true"),
        ("contentLayout", "Subfolder"),
        ("root_folder", "false"),
        ("downloadPath", "/data/incomplete"),
        ("useDownloadPath", "true"),
    ]));
    assert_eq!(
        placed,
        Placement {
            no_download_path: false,
            save_path: Some("/data/seed".into()),
            layout: Some(ContentLayout::Subfolder),
            download_path: Some("/data/incomplete".into()),
            seed_mode: true,
        }
    );
    // Managed, the category decides where the files go.
    let managed = placement(&params(&[("savepath", "/data/seed"), ("autoTMM", "true")]));
    assert_eq!(managed.save_path, None);
    // A download path switched off, or a layout this client does not name,
    // falls back as qBittorrent does.
    let placed = placement(&params(&[
        ("downloadPath", "/data/incomplete"),
        ("useDownloadPath", "false"),
        ("contentLayout", "Sideways"),
    ]));
    assert_eq!(
        (placed.download_path, placed.layout),
        (None, Some(ContentLayout::Original))
    );
}

// A torrent's own share limits read `-2` for each it inherits, `-1` for
// one it switched off and its value for one it set; the limits in force
// read beside them.
#[test]
fn share_limits_report_the_torrents_own_and_those_in_force() {
    let policy = Seeding {
        ratio_goal: Some(2.0),
        seed_time_goal_minutes: Some(60),
        ..Seeding::default()
    };
    let global = info(
        &TorrentView {
            seeding_policy: policy,
            ..view(TorrentState::Seeding)
        },
        CallerScope::Admin,
    );
    assert_eq!(global["ratio_limit"], -2);
    assert_eq!(global["seeding_time_limit"], -2);
    assert_eq!(global["max_ratio"], 2.0);
    assert_eq!(global["max_seeding_time"], 60);
    assert_eq!(global["max_inactive_seeding_time"], -1);
    assert_eq!(global["share_limits_mode"], "Default");
    let own = info(
        &TorrentView {
            seeding_policy: Seeding {
                inactive_goal_minutes: None,
                ..policy
            },
            seeding_override: Some(SeedingPolicy {
                ratio_goal: Leaf::Set(2.0),
                inactive_goal_minutes: Leaf::Off,
                mode: Leaf::Set(SeedingGoalMode::All),
                ..SeedingPolicy::default()
            }),
            ..view(TorrentState::Seeding)
        },
        CallerScope::Admin,
    );
    assert_eq!(own["ratio_limit"], 2.0);
    assert_eq!(own["seeding_time_limit"], -2);
    assert_eq!(own["inactive_seeding_time_limit"], -1);
    assert_eq!(own["share_limits_mode"], "MatchAll");
    assert_eq!(own["share_limit_action"], "Default");
    assert_eq!(own["max_seeding_time"], 60);
    // Not yet complete: no time seeding, and last active when added.
    assert_eq!(own["seeding_time"], 0);
    assert_eq!(own["last_activity"], 1_700_000_000);
    // A goal a tracker rule or category puts in force reads as its number,
    // `-1` where it puts none, never `-2`: `-2` would send a client to the
    // global preference, which is not the limit in force.
    let ruled = info(
        &TorrentView {
            seeding_policy: Seeding {
                ratio_goal: Some(2.0),
                seed_time_goal_minutes: None,
                inactive_goal_minutes: Some(30),
                ..Seeding::default()
            },
            seeding_levels: weaver_server_core::torrents::service::SeedingLevels {
                ratio_goal: Level::TrackerRule,
                seed_time_goal_minutes: Level::TrackerRule,
                inactive_goal_minutes: Level::Category,
                ..Default::default()
            },
            ..view(TorrentState::Seeding)
        },
        CallerScope::Admin,
    );
    assert_eq!(ruled["ratio_limit"], 2.0);
    assert_eq!(ruled["seeding_time_limit"], -1);
    assert_eq!(ruled["inactive_seeding_time_limit"], 30);
    assert_eq!(ruled["max_ratio"], 2.0);
    assert_eq!(ruled["max_seeding_time"], -1);
    assert_eq!(ruled["max_inactive_seeding_time"], 30);
}

// Sonarr's qBittorrent removal check, as its source has it
// (QBittorrent.cs:283-288, 712-760): the torrent must be `pausedUP` or
// `stoppedUP`, and past its seed limit, which is the torrent's own
// `ratio_limit` when it is zero or more, else the global `max_ratio` when it
// is `-2`; the same for the seeding time limit. Sonarr reads the seeding
// time from the torrent's properties; here it is the row's.
fn arr_removes(row: &Value, preferences: &Value) -> bool {
    let removable_state = matches!(row["state"].as_str(), Some("pausedUP" | "stoppedUP"));
    removable_state && arr_has_reached_seed_limit(row, preferences)
}

fn arr_has_reached_seed_limit(row: &Value, preferences: &Value) -> bool {
    let number = |value: &Value| value.as_f64().unwrap();
    let ratio = number(&row["ratio"]);
    let ratio_limit = number(&row["ratio_limit"]);
    if ratio_limit >= 0.0 {
        if ratio_limit - ratio <= 0.001 {
            return true;
        }
    } else if ratio_limit == -2.0
        && preferences["max_ratio_enabled"] == true
        && number(&preferences["max_ratio"]) - ratio <= 0.001
    {
        return true;
    }
    let time_limit = number(&row["seeding_time_limit"]);
    let seconds = if time_limit >= 0.0 {
        Some(time_limit * 60.0)
    } else if time_limit == -2.0 && preferences["max_seeding_time_enabled"] == true {
        Some(number(&preferences["max_seeding_time"]) * 60.0)
    } else {
        None
    };
    seconds.is_some_and(|limit| number(&row["seeding_time"]) >= limit)
}

// A seed held by the schedule at ratio 1.2, under a global goal of 1.0 and
// a tracker rule's goal of 2.0, is not one Sonarr removes: it reads as
// queued, with the rule's 2.0 as its limit. Once it meets 2.0 and stops, it
// is. A goal of 1.0 an Arr set on the torrent itself, under the rule's 2.0,
// is met at 1.0.
#[test]
fn an_arr_removes_a_seed_only_once_the_limit_in_force_is_met() {
    let shared = config(Path::new("/complete"));
    let mut settings = shared.try_write().unwrap();
    settings.seeding = Some(SeedingPolicy {
        ratio_goal: Leaf::Set(1.0),
        ..SeedingPolicy::default()
    });
    let preferences = preferences(&settings, false);
    assert_eq!(preferences["max_ratio"], 1.0);
    let ruled = |state: TorrentState, ratio: f64| TorrentView {
        ratio,
        completed_at_ms: Some(1_700_000_100_000),
        seeding_policy: Seeding {
            ratio_goal: Some(2.0),
            ..Seeding::default()
        },
        seeding_levels: weaver_server_core::torrents::service::SeedingLevels {
            ratio_goal: Level::TrackerRule,
            ..Default::default()
        },
        ..view(state)
    };
    let row = |view: &TorrentView| info(view, CallerScope::Admin);

    let held = TorrentView {
        paused_by: Some(weaver_server_core::jobs::HoldOrigin::Scheduled),
        ..ruled(TorrentState::Queued, 1.2)
    };
    assert_eq!(row(&held)["state"], "queuedUP");
    assert_eq!(row(&held)["ratio_limit"], 2.0);
    assert!(!arr_removes(&row(&held), &preferences));
    // A seed Weaver stopped for a reason of its own reads as queued too.
    assert!(!arr_removes(
        &row(&ruled(TorrentState::Stopped, 1.2)),
        &preferences
    ));
    // One the user stopped short of the rule's goal is stopped, not removed.
    let paused = ruled(TorrentState::Paused, 1.2);
    assert_eq!(row(&paused)["state"], "stoppedUP");
    assert!(!arr_removes(&row(&paused), &preferences));

    let met = TorrentView {
        stated: Some(status::Stated::GoalMet),
        stop_cause: Some(status::StopCause::GoalMet),
        ..ruled(TorrentState::Stopped, 2.0)
    };
    assert_eq!(row(&met)["state"], "stoppedUP");
    assert!(arr_removes(&row(&met), &preferences));

    let own = TorrentView {
        stated: Some(status::Stated::GoalMet),
        stop_cause: Some(status::StopCause::GoalMet),
        seeding_override: Some(SeedingPolicy {
            ratio_goal: Leaf::Set(1.0),
            ..SeedingPolicy::default()
        }),
        seeding_policy: Seeding {
            ratio_goal: Some(1.0),
            ..Seeding::default()
        },
        seeding_levels: weaver_server_core::torrents::service::SeedingLevels {
            ratio_goal: Level::Torrent,
            ..Default::default()
        },
        ..ruled(TorrentState::Stopped, 1.0)
    };
    assert_eq!(row(&own)["ratio_limit"], 1.0);
    assert!(arr_removes(&row(&own), &preferences));
}

// Every time a torrent row carries, in qBittorrent's unit: points in time
// in seconds since the epoch (-1 for none), durations in seconds, share
// limits in minutes, and `eta` in seconds with 8640000 for unknown
// (serialize_torrent.cpp:102-108, 150-186; torrentimpl.cpp:1030-1058,
// 1403-1456).
#[test]
fn every_time_a_row_carries_is_in_the_clients_unit() {
    let now = 1_700_001_000;
    let seeding = TorrentView {
        active_seconds: 9_000,
        seeding_seconds: 7_200,
        consecutive_seeding_seconds: 600,
        reannounce_seconds: Some(30),
        added_at_ms: 1_700_000_000_000,
        completed_at_ms: Some(1_700_000_100_000),
        last_seen_complete_ms: Some(1_700_000_200_999),
        created_at_ms: Some(1_600_000_000_000),
        last_activity_ms: Some(1_700_000_500_000),
        uploaded_bytes: 6,
        seeding_policy: Seeding {
            ratio_goal: Some(1.1),
            seed_time_goal_minutes: Some(180),
            inactive_goal_minutes: Some(30),
            mode: SeedingGoalMode::All,
            ..Seeding::default()
        },
        ..view(TorrentState::Seeding)
    };
    let row: Map = steady_fields(&seeding, CallerScope::Admin)
        .into_iter()
        .chain(clock_fields(&seeding, now))
        .map(|(name, value)| (name.to_owned(), value))
        .collect();
    for (field, expected) in [
        ("added_on", json!(1_700_000_000)),
        ("completion_on", json!(1_700_000_100)),
        ("seen_complete", json!(1_700_000_200)),
        ("creation_date", json!(1_600_000_000)),
        ("last_activity", json!(1_700_000_500)),
        ("time_active", json!(9_000)),
        // The seconds complete, not the seconds since completion.
        ("seeding_time", json!(7_200)),
        ("reannounce", json!(30)),
        ("seeding_time_limit", json!(-2)),
        ("max_seeding_time", json!(180)),
        ("max_inactive_seeding_time", json!(30)),
        ("max_ratio", json!(1.1)),
        // MatchAll: the last goal to fall, the seed time 3600 s on.
        ("eta", json!(3_600)),
    ] {
        assert_eq!(row[field], expected, "{field}");
    }

    // The seed-time goal counting the current run reads that run.
    let consecutive = TorrentView {
        seeding_policy: Seeding {
            seed_time_counting: SeedTimeCounting::Consecutive,
            mode: SeedingGoalMode::Any,
            ..seeding.seeding_policy
        },
        ..seeding.clone()
    };
    let clock = clock_fields(&consecutive, now);
    let field = |name: &str| {
        clock
            .iter()
            .find(|(key, _)| *key == name)
            .unwrap()
            .1
            .clone()
    };
    assert_eq!(field("seeding_time"), json!(600));
    // MatchAny: the soonest, the ratio already met.
    assert_eq!(field("eta"), json!(0));

    // Never active: last active when added.
    let idle = TorrentView {
        last_activity_ms: None,
        completed_at_ms: None,
        ..view(TorrentState::Downloading)
    };
    let clock = clock_fields(&idle, now);
    assert_eq!(clock[5], ("last_activity", json!(1_700_000_000)));
    assert_eq!(clock[4], ("seeding_time", json!(0)));

    // Downloading: the wanted bytes left at the download speed; stopped,
    // unknown.
    let downloading = TorrentView {
        wanted_bytes: 1_000,
        wanted_have_bytes: 400,
        download_bps: 100,
        ..view(TorrentState::Downloading)
    };
    assert_eq!(clock_fields(&downloading, now)[0], ("eta", json!(6)));
    let stopped = TorrentView {
        state: TorrentState::Paused,
        ..downloading
    };
    assert_eq!(clock_fields(&stopped, now)[0], ("eta", json!(ETA_UNKNOWN)));
}

// `tracker` names the tracker that last answered, else the first one
// listed, else nothing; a caller that only reads gets it redacted.
#[test]
fn the_current_tracker_is_the_one_that_last_answered() {
    let tracker = |url: &str, status: TrackerStatus, last: Option<i64>| TorrentTracker {
        tier: 0,
        url: url.into(),
        named_by: weaver_server_core::torrents::NamedBy::Torrent,
        status,
        updating: false,
        last_announce_ms: last,
        next_announce_ms: None,
        min_announce_ms: None,
        message: None,
        i2p_cause: None,
        seeders: None,
        leechers: None,
        downloaded: None,
        peers: None,
        fails: 0,
        resolved_by: None,
    };
    let current = |trackers: Vec<TorrentTracker>, scope| {
        info(
            &TorrentView {
                trackers,
                ..view(TorrentState::Seeding)
            },
            scope,
        )["tracker"]
            .clone()
    };
    let (a, b, c) = (
        "http://a.invalid/announce?pk=1",
        "http://b.invalid/pk/announce",
        "http://c.invalid/announce",
    );
    assert_eq!(
        current(
            vec![
                tracker(a, TrackerStatus::Working, Some(1_000)),
                tracker(b, TrackerStatus::Working, Some(2_000)),
                tracker(c, TrackerStatus::NotWorking, Some(3_000)),
            ],
            CallerScope::Admin,
        ),
        b
    );
    assert_eq!(
        current(
            vec![
                tracker(a, TrackerStatus::NotContacted, None),
                tracker(c, TrackerStatus::TrackerError, Some(3_000)),
            ],
            CallerScope::Admin,
        ),
        a
    );
    assert_eq!(current(Vec::new(), CallerScope::Admin), "");
    assert_eq!(
        current(
            vec![tracker(b, TrackerStatus::Working, Some(2_000))],
            CallerScope::Read,
        ),
        "http://b.invalid:80/…"
    );
}

#[tokio::test]
async fn an_unauthenticated_probe_is_forbidden_never_missing() {
    let rig = rig().await;
    for path in [
        "/api/v2/app/webapiVersion",
        "/api/v2/torrents/info",
        "/api/v2/nope/nope",
    ] {
        let reply = rig
            .send(Request::get(path).body(Body::empty()).unwrap())
            .await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN, "{path}");
    }
}

#[tokio::test]
async fn login_issues_a_cookie_that_logout_ends() {
    let rig = rig().await;
    let login = |password: &str| {
        Request::post("/api/v2/auth/login")
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::from(format!("username=any&password={password}")))
            .unwrap()
    };
    let failed = rig.send(login("wrong")).await;
    assert_eq!(
        (failed.status, failed.body.as_str()),
        (StatusCode::OK, "Fails.")
    );
    assert!(failed.cookie.is_none());

    let signed_in = rig.send(login(ADMIN)).await;
    assert_eq!(
        (signed_in.status, signed_in.body.as_str()),
        (StatusCode::OK, "Ok.")
    );
    let cookie = signed_in.cookie.unwrap();
    let sid = cookie.split(';').next().unwrap().to_owned();
    assert!(sid.starts_with("SID="));

    let with_cookie = |path: &str| {
        Request::get(path)
            .header(header::COOKIE, sid.clone())
            .body(Body::empty())
            .unwrap()
    };
    let version = rig.send(with_cookie("/api/v2/app/webapiVersion")).await;
    assert_eq!(
        (version.status, version.body.as_str()),
        (StatusCode::OK, Api::LATEST.version().as_str())
    );
    let app = rig.send(with_cookie("/api/v2/app/version")).await;
    assert_eq!(app.body, "v5.3.0");

    let mut logout = with_cookie("/api/v2/auth/logout");
    *logout.method_mut() = Method::POST;
    rig.send(logout).await;
    let after = rig.send(with_cookie("/api/v2/app/webapiVersion")).await;
    assert_eq!(after.status, StatusCode::FORBIDDEN);
}

fn login_from(peer: [u8; 4], username: &str, password: &str) -> Request<Body> {
    let mut request = Request::post("/api/v2/auth/login")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(format!(
            "username={username}&password={password}"
        )))
        .unwrap();
    request
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::from((peer, 40_000))));
    request
}

#[tokio::test]
async fn repeated_failed_logins_from_one_client_are_throttled() {
    let rig = rig().await;
    let client = [198, 51, 100, 7];
    for _ in 0..super::super::auth::LOGIN_MAX_FAILURES {
        let failed = rig.send(login_from(client, "any", "wrong")).await;
        assert_eq!(
            (failed.status, failed.body.as_str()),
            (StatusCode::OK, "Fails.")
        );
    }

    // Throttled before the key is checked: even the right key is refused,
    // as qBittorrent refuses a banned address.
    let throttled = rig.send(login_from(client, "any", ADMIN)).await;
    assert_eq!(
        (throttled.status, throttled.body.as_str()),
        (
            StatusCode::FORBIDDEN,
            "Your IP address has been banned after too many failed authentication attempts."
        )
    );
    assert!(throttled.cookie.is_none());

    // Another client, under another name, is not held back.
    let other = rig
        .send(login_from([198, 51, 100, 8], "other", ADMIN))
        .await;
    assert_eq!(other.status, StatusCode::OK);
}

#[tokio::test]
async fn a_successful_login_clears_the_failures_counted_against_it() {
    let rig = rig().await;
    let client = [203, 0, 113, 5];
    let below_limit = super::super::auth::LOGIN_MAX_FAILURES - 1;
    for _ in 0..below_limit {
        assert_eq!(
            rig.send(login_from(client, "any", "wrong")).await.body,
            "Fails."
        );
    }
    assert_eq!(
        rig.send(login_from(client, "any", ADMIN)).await.status,
        StatusCode::OK
    );

    // Had the success not cleared the count, these would reach the limit.
    for _ in 0..below_limit {
        assert_eq!(
            rig.send(login_from(client, "any", "wrong")).await.body,
            "Fails."
        );
    }
    let signed_in = rig.send(login_from(client, "any", ADMIN)).await;
    assert_eq!(signed_in.status, StatusCode::OK);
    assert!(signed_in.cookie.is_some());
}

// A login answers 200 either way, its body saying which, under every
// version: the answer every Sonarr and Radarr reads.
#[tokio::test]
async fn a_login_answers_in_its_body_before_5_2() {
    let rig = rig_as(Api::V5_1).await;
    let failed = rig.send(login_from([203, 0, 113, 9], "any", "wrong")).await;
    assert_eq!(
        (failed.status, failed.body.as_str()),
        (StatusCode::OK, "Fails.")
    );
    let signed_in = rig.send(login_from([203, 0, 113, 9], "any", ADMIN)).await;
    assert_eq!(
        (signed_in.status, signed_in.body.as_str()),
        (StatusCode::OK, "Ok.")
    );
    assert!(signed_in.cookie.is_some());
}

// Sonarr v3 probes the API without credentials, logs in, and takes any
// answer but a body of exactly "Ok." as a refused login.
#[tokio::test]
async fn sonarr_v3_logs_in_and_reads_with_its_cookie() {
    let rig = rig().await;
    let probe = rig
        .send(
            Request::get("/api/v2/app/webapiVersion")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(probe.status, StatusCode::FORBIDDEN);

    let signed_in = rig.send(login_from([192, 0, 2, 3], "sonarr", ADMIN)).await;
    assert_eq!(
        (signed_in.status, signed_in.body.as_str()),
        (StatusCode::OK, "Ok.")
    );
    let cookie = signed_in.cookie.unwrap();
    let sid = cookie.split(';').next().unwrap().to_owned();
    let version = rig
        .send(
            Request::get("/api/v2/app/webapiVersion")
                .header(header::COOKIE, sid)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(
        (version.status, version.body.as_str()),
        (StatusCode::OK, Api::LATEST.version().as_str())
    );
}

#[tokio::test]
async fn basic_auth_carries_the_key_and_a_read_key_cannot_change_anything() {
    let rig = rig().await;
    let basic = format!("Basic {}", BASE64_STANDARD.encode(format!("x:{READER}")));
    let read = rig
        .send(
            Request::get("/api/v2/torrents/info")
                .header(header::AUTHORIZATION, basic)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!((read.status, read.body.as_str()), (StatusCode::OK, "[]"));
    let refused = rig
        .post_as("/api/v2/torrents/stop", "hashes=all", READER)
        .await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_added_torrent_is_listed_with_its_paths_and_state() {
    let rig = rig().await;
    let added = rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    assert_eq!(added.status, StatusCode::OK);
    let counts = added.json();
    assert_eq!(
        (
            &counts["success_count"],
            &counts["failure_count"],
            &counts["pending_count"]
        ),
        (&json!(1), &json!(0), &json!(0))
    );

    let torrents = rig.torrents().await;
    assert_eq!(torrents.len(), 1);
    let torrent = &torrents[0];
    let hash = torrent["hash"].as_str().unwrap();
    assert_eq!(hash.len(), 40);
    assert_eq!(hash, hash.to_ascii_lowercase());
    assert_eq!(torrent["name"], "one.mkv");
    assert_eq!(torrent["size"], 3000);
    // Its route is down.
    assert_eq!(torrent["state"], "stalledDL");
    // One file: the content is the file, in the folder weaver made for it.
    let content = PathBuf::from(torrent["content_path"].as_str().unwrap());
    assert_eq!(content.file_name().unwrap(), "one.mkv");
    assert_eq!(
        content.parent().unwrap(),
        Path::new(torrent["save_path"].as_str().unwrap())
    );
    assert_eq!(
        Path::new(torrent["save_path"].as_str().unwrap())
            .file_name()
            .unwrap(),
        "one"
    );

    let properties = rig
        .get(&format!("/api/v2/torrents/properties?hash={hash}"))
        .await
        .json();
    assert_eq!(properties["total_size"], 3000);
    assert_eq!(properties["save_path"], torrent["save_path"]);
    // Three pieces of 1 KiB, none in hand; a route that is down runs
    // nothing, wastes nothing and has seen no complete copy.
    assert_eq!(
        [
            &properties["pieces_num"],
            &properties["piece_size"],
            &properties["pieces_have"],
        ],
        [&json!(3), &json!(1024), &json!(0)]
    );
    assert_eq!(
        [
            &properties["time_elapsed"],
            &properties["total_wasted"],
            &properties["last_seen"],
            &properties["dl_speed_avg"],
            &properties["up_speed_avg"],
        ],
        // No time active, so no average (qBittorrent `propertiesAction`).
        [&json!(0), &json!(0), &json!(-1), &json!(-1), &json!(-1)]
    );
    assert_eq!(
        properties["nb_connections_limit"],
        TorrentConfig::default().max_peers_total
    );
    // The metainfo names no maker, date or comment.
    assert_eq!(
        [
            &properties["created_by"],
            &properties["creation_date"],
            &properties["comment"],
        ],
        [&json!(""), &json!(-1), &json!("")]
    );
    let files = rig
        .get(&format!("/api/v2/torrents/files?hash={hash}"))
        .await
        .json();
    assert_eq!(files[0]["name"], "one.mkv");
    assert_eq!(files[0]["size"], 3000);
    // The public torrent has all three peer sources enabled on this route.
    let trackers = rig
        .get(&format!("/api/v2/torrents/trackers?hash={hash}"))
        .await
        .json();
    let sticky = |url: &str, status: u8| {
        json!({
            "url": url, "tier": -1, "msg": "", "status": status, "num_peers": 0,
            "num_downloaded": 0, "num_seeds": 0, "num_leeches": 0,
        })
    };
    assert_eq!(
        trackers,
        json!([
            sticky("** [DHT] **", 2),
            sticky("** [PeX] **", 2),
            sticky("** [LSD] **", 2),
        ])
    );
    let missing = rig
        .get(&format!("/api/v2/torrents/files?hash={}", "0".repeat(40)))
        .await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);

    let filtered = rig
        .get(&format!(
            "/api/v2/torrents/info?hashes={hash}&filter=stalled"
        ))
        .await;
    assert_eq!(filtered.json().as_array().unwrap().len(), 1);
    let none = rig.get("/api/v2/torrents/info?filter=completed").await;
    assert_eq!(none.json(), Value::Array(Vec::new()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_dht_row_follows_the_torrents_rule_before_its_category() {
    use weaver_server_core::categories::CategoryConfig;
    use weaver_server_core::settings::model::TrackerRule;

    let rig = rig_on(
        true,
        RuntimeSecurityConfig::default(),
        scheduler(),
        Offline {
            stream_only: Some(TorrentScope::TrackerRule(1)),
            ..Default::default()
        },
        Api::LATEST,
    )
    .await;
    let torrents = rig.context.inner.torrents.as_ref().unwrap();
    torrents
        .set_settings(TorrentSettings {
            upload_cap: None,
            complete_dir: rig._dir.path().join("complete"),
            categories: vec![CategoryConfig {
                share_dest: None,
                incomplete: Default::default(),
                content_layout: None,
                upload_cap: Default::default(),
                id: 7,
                name: "tv".into(),
                dest_dir: None,
                aliases: String::new(),
                seeding: None,
                torrent_route: true,
                unpack: None,
            }]
            .into(),
            seeding: None,
            torrent: TorrentConfig {
                enabled: true,
                ..TorrentConfig::default()
            },
        })
        .await;
    let mut rule = rig
        .db
        .insert_tracker_rule(
            &TrackerRule {
                transports: Default::default(),
                bound: None,
                archive_passwords: Default::default(),
                id: 0,
                name: "tracker.test".into(),
                host_patterns: vec!["tracker.test".into()],
                seeding: None,
                never_pause: false,
                unpack: None,
                client: None,
                torrent_route: true,
                dht: None,
                webrtc: None,
                pex: None,
                lsd: None,
                encryption: None,
                upload_cap: Default::default(),
                forced: false,
                ssl: None,
            },
            0,
        )
        .unwrap();
    assert_eq!(rule.id, 1);
    torrents.reload_tracker_rules().await.unwrap();
    let tracker = "http://tracker.test/announce";
    let mut bytes = format!("d8:announce{}:{tracker}", tracker.len()).into_bytes();
    bytes.extend_from_slice(&metainfo("ruled.mkv", 3000, false)[1..]);
    let added = rig
        .add_file(&bytes, &[("category", "tv"), ("stopped", "true")])
        .await;
    assert_eq!(added.status, StatusCode::OK);
    let listed = rig.torrents().await;
    let hash = listed[0]["hash"].as_str().unwrap();
    let path = format!("/api/v2/torrents/trackers?hash={hash}");
    assert!(torrents.carries_dht(TorrentScope::Category(7)).await);
    let trackers = rig.get(&path).await.json();
    assert_eq!(trackers[0]["url"], "** [DHT] **");
    assert_eq!(trackers[0]["status"], 0);

    rule.torrent_route = false;
    rig.db.update_tracker_rule(&rule, 0).unwrap();
    torrents.reload_tracker_rules().await.unwrap();
    let trackers = rig.get(&path).await.json();
    assert_eq!(trackers[0]["status"], 2);
}

// The DHT, peer exchange and local discovery switches are set through the
// preferences, read back as saved, and turn each torrent's row off. The DHT
// reads as what the route carries: none while it is off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_peer_source_switches_round_trip_and_turn_their_rows_off() {
    let rig = rig().await;
    let added = rig
        .add_file(&metainfo("plain.mkv", 3000, false), &[("stopped", "true")])
        .await;
    assert_eq!(added.status, StatusCode::OK);
    let listed = rig.torrents().await;
    let hash = listed[0]["hash"].as_str().unwrap();
    let path = format!("/api/v2/torrents/trackers?hash={hash}");
    let read = || async {
        let preferences = rig.get("/api/v2/app/preferences").await.json();
        let trackers = rig.get(&path).await.json();
        let saved = rig.config.read().await.torrent.clone();
        (
            [
                preferences["dht"].clone(),
                preferences["pex"].clone(),
                preferences["lsd"].clone(),
            ],
            [
                trackers[0]["status"].clone(),
                trackers[1]["status"].clone(),
                trackers[2]["status"].clone(),
            ],
            (saved.dht, saved.pex, saved.lsd),
        )
    };
    let rows = |dht: u8, pex: u8, lsd: u8| [json!(dht), json!(pex), json!(lsd)];
    let flags = |dht: bool, pex: bool, lsd: bool| [json!(dht), json!(pex), json!(lsd)];

    assert_eq!(
        read().await,
        (flags(true, true, true), rows(2, 2, 2), (true, true, true))
    );
    for (json, expected) in [
        (
            r#"{"dht":false}"#,
            (flags(false, true, true), rows(0, 2, 2), (false, true, true)),
        ),
        (
            r#"{"pex":false,"lsd":false}"#,
            (
                flags(false, false, false),
                rows(0, 0, 0),
                (false, false, false),
            ),
        ),
        (
            r#"{"dht":true,"pex":true,"lsd":true}"#,
            (flags(true, true, true), rows(2, 2, 2), (true, true, true)),
        ),
    ] {
        assert_eq!(rig.set_preferences(json).await, StatusCode::OK, "{json}");
        assert_eq!(read().await, expected, "{json}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_url_is_fetched_with_the_cookie_and_read_for_what_it_is() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // One server that answers each request with the next body, and hands
    // back the requests it read.
    async fn serve(bodies: Vec<Vec<u8>>) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for body in bodies {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buf = [0_u8; 1024];
                while !request
                    .array_windows::<4>()
                    .any(|window| window == b"\r\n\r\n")
                {
                    let read = stream.read(&mut buf).await.unwrap();
                    if read == 0 {
                        break;
                    }
                    request.extend_from_slice(&buf[..read]);
                }
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(head.as_bytes()).await.unwrap();
                stream.write_all(&body).await.unwrap();
                requests.push(String::from_utf8_lossy(&request).to_ascii_lowercase());
            }
            requests
        });
        (format!("http%3A%2F%2F{addr}%2Fa.torrent"), server)
    }

    let handle = scheduler();
    handle.set_proxy_runtime(
        weaver_server_core::proxies::ProxyRuntime::new(
            Database::open_in_memory().unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap(),
    );
    let rig = rig_on(
        true,
        RuntimeSecurityConfig::default(),
        handle,
        Offline {
            up: true,
            ..Default::default()
        },
        Api::LATEST,
    )
    .await;

    let (url, server) = serve(vec![metainfo("fetched.mkv", 4096, false)]).await;
    let added = rig
        .post(
            "/api/v2/torrents/add",
            &format!("urls={url}&cookie=uid%3D1%3B%20pass%3D2"),
        )
        .await;
    assert_eq!(added.status, StatusCode::OK);
    assert_eq!(added.json()["success_count"], 1);
    let requests = server.await.unwrap();
    assert!(
        requests[0].contains("cookie: uid=1; pass=2"),
        "{requests:?}"
    );
    let listed = rig.torrents().await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["name"], "fetched.mkv");

    // A body that is not a torrent is refused for what it is, without the
    // url's key, and the cookie went with its request only.
    let (url, server) = serve(vec![b"<?xml version=\"1.0\"?><nzb/>".to_vec()]).await;
    let refused = rig
        .post(
            "/api/v2/torrents/add",
            &format!("urls={url}%3Fapikey%3Dadd5ecret"),
        )
        .await;
    assert_eq!(refused.status, StatusCode::CONFLICT);
    assert!(
        refused.body.ends_with("is not a torrent") && !refused.body.contains("5ecret"),
        "{}",
        refused.body
    );
    let requests = server.await.unwrap();
    assert!(!requests[0].contains("cookie:"), "{requests:?}");

    // A file is read for what it holds, whatever it is called.
    let not_torrent = rig.add_file(b"<nzb/>", &[]).await;
    assert_eq!(not_torrent.status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(rig.torrents().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_duplicate_fails_and_a_refusal_conflicts() {
    let rig = rig().await;
    let bytes = metainfo("one.mkv", 3000, false);
    assert_eq!(rig.add_file(&bytes, &[]).await.json()["success_count"], 1);
    // A torrent already added is a failure, and none added conflicts.
    let again = rig.add_file(&bytes, &[]).await;
    assert_eq!(again.status, StatusCode::CONFLICT);

    rig.db
        .save_post_processing_settings(&PostProcessingSettings {
            unacceptable_extensions: vec!["iso".into()],
            ..PostProcessingSettings::default()
        })
        .unwrap();
    // A torrent of only unwanted files is added with nothing wanted, as
    // qBittorrent's filename filter skips every matching file
    // (`applyFilenameFilter`); one named after an executable is refused.
    let unwanted = rig.add_file(&metainfo("disc.iso", 2000, false), &[]).await;
    assert_eq!(unwanted.json()["success_count"], 1, "{}", unwanted.body);
    let refused = rig.add_file(&metainfo("setup.exe", 2000, false), &[]).await;
    assert_eq!(refused.status, StatusCode::CONFLICT);
    assert!(
        refused.body.contains("is an executable"),
        "{}",
        refused.body
    );

    // A magnet is added whatever its route's state, as qBittorrent adds one
    // at once (the rig's route is down, so it is held), and the same hash
    // in base32 is then the duplicate, not a parse error.
    let magnet = rig
        .post(
            "/api/v2/torrents/add",
            "urls=magnet%3A%3Fxt%3Durn%3Abtih%3A0123456789abcdef0123456789abcdef01234567",
        )
        .await;
    assert_eq!(magnet.json()["success_count"], 1, "{}", magnet.body);
    let base32 = rig
        .post(
            "/api/v2/torrents/add",
            "urls=magnet%3A%3Fxt%3Durn%3Abtih%3AAERUKZ4JVPG66AJDIVTYTK6N54ASGRLH",
        )
        .await;
    assert_eq!(base32.status, StatusCode::CONFLICT);
    assert!(base32.body.contains("already added"), "{}", base32.body);
    assert_eq!(rig.torrents().await.len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_start_and_force_change_the_state() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[("stopped", "true")])
        .await;
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    assert_eq!(rig.torrents().await[0]["state"], "stoppedDL");

    assert_eq!(
        rig.post("/api/v2/torrents/start", &format!("hashes={hash}"))
            .await
            .status,
        StatusCode::OK
    );
    assert_ne!(rig.torrents().await[0]["state"], "stoppedDL");
    rig.post("/api/v2/torrents/stop", &format!("hashes={hash}"))
        .await;
    assert_eq!(rig.torrents().await[0]["state"], "stoppedDL");
    rig.post("/api/v2/torrents/start", &format!("hashes={hash}"))
        .await;
    rig.post(
        "/api/v2/torrents/setForceStart",
        &format!("hashes={hash}&value=true"),
    )
    .await;
    assert_eq!(rig.torrents().await[0]["force_start"], true);
}

// The priority actions move torrents in the download queue, as qBittorrent's
// do with queueing on, and never force one; each torrent reports its place.
// What Sonarr and Radarr send, old releases included: `pause` and
// `resume` from before 5.0, a delete that keeps the data without
// `deleteFiles`, and share limits without an inactive limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_actions_older_arr_clients_send_are_taken() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();

    let paused = rig
        .post("/api/v2/torrents/pause", &format!("hashes={hash}"))
        .await;
    assert_eq!(paused.status, StatusCode::OK);
    assert_eq!(rig.torrents().await[0]["state"], "stoppedDL");
    let resumed = rig
        .post("/api/v2/torrents/resume", &format!("hashes={hash}"))
        .await;
    assert_eq!(resumed.status, StatusCode::OK);
    assert_ne!(rig.torrents().await[0]["state"], "stoppedDL");

    let limits = rig
        .post(
            "/api/v2/torrents/setShareLimits",
            &format!("hashes={hash}&ratioLimit=1.5&seedingTimeLimit=90"),
        )
        .await;
    assert_eq!(limits.status, StatusCode::OK);
    let torrent = &rig.torrents().await[0];
    assert_eq!(torrent["ratio_limit"], 1.5);
    assert_eq!(torrent["seeding_time_limit"], 90);
    assert_eq!(torrent["inactive_seeding_time_limit"], -2);

    let removed = rig
        .post("/api/v2/torrents/delete", &format!("hashes={hash}"))
        .await;
    assert_eq!(removed.status, StatusCode::OK);
    assert!(rig.torrents().await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_priority_actions_move_a_torrent_in_the_queue() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    rig.add_file(&metainfo("two.mkv", 3000, false), &[]).await;
    let hash_of = |rows: &[Value], name: &str| {
        rows.iter().find(|row| row["name"] == name).unwrap()["hash"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let rows = rig.torrents().await;
    let (one, two) = (hash_of(&rows, "one.mkv"), hash_of(&rows, "two.mkv"));
    let places = || async {
        let rows = rig.torrents().await;
        let place = |name: &str| {
            let row = rows.iter().find(|row| row["name"] == name).unwrap();
            assert_eq!(row["force_start"], false, "{name}");
            row["priority"].as_i64().unwrap()
        };
        (place("one.mkv"), place("two.mkv"))
    };
    assert_eq!(places().await, (1, 2));

    let act = |action: &'static str, hash: String| {
        let rig = &rig;
        async move {
            rig.post(
                &format!("/api/v2/torrents/{action}"),
                &format!("hashes={hash}"),
            )
            .await
            .status
        }
    };
    assert_eq!(act("topPrio", two.clone()).await, StatusCode::OK);
    assert_eq!(places().await, (2, 1));
    assert_eq!(act("bottomPrio", two.clone()).await, StatusCode::OK);
    assert_eq!(places().await, (1, 2));
    assert_eq!(act("increasePrio", two.clone()).await, StatusCode::OK);
    assert_eq!(places().await, (2, 1));
    assert_eq!(act("decreasePrio", two).await, StatusCode::OK);
    assert_eq!(places().await, (1, 2));
    assert_eq!(act("increasePrio", one).await, StatusCode::OK);
    assert_eq!(places().await, (1, 2));

    let preferences = rig.get("/api/v2/app/preferences").await.json();
    assert_eq!(preferences["queueing_enabled"], true);
}

// An add with `addToTopOfQueue` takes the top of the queue; one without it,
// or with a value that is not a boolean, goes to the bottom, as qBittorrent's
// `isAddTorrentToQueueTop` default leaves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_add_to_the_top_of_the_queue_takes_the_first_place() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    rig.add_file(
        &metainfo("two.mkv", 3000, false),
        &[("addToTopOfQueue", "true")],
    )
    .await;
    rig.add_file(
        &metainfo("three.mkv", 3000, false),
        &[("addToTopOfQueue", "yes")],
    )
    .await;
    rig.add_file(
        &metainfo("four.mkv", 3000, false),
        &[("addToTopOfQueue", "false")],
    )
    .await;
    let rows = rig.torrents().await;
    let place = |name: &str| {
        rows.iter().find(|row| row["name"] == name).unwrap()["priority"]
            .as_i64()
            .unwrap()
    };
    assert_eq!(
        [
            place("two.mkv"),
            place("one.mkv"),
            place("three.mkv"),
            place("four.mkv")
        ],
        [1, 2, 3, 4]
    );
    let preferences = rig.get("/api/v2/app/preferences").await.json();
    assert_eq!(preferences["add_to_top_of_queue"], false);
}

// A relative `savepath` is under the default save path, as qBittorrent
// `SessionImpl::initLoadTorrentParams` takes one, and reads back absolute.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_relative_save_path_is_under_the_default_save_path() {
    let rig = rig().await;
    rig.add_file(
        &metainfo("one.mkv", 3000, false),
        &[("savepath", "shows"), ("contentLayout", "NoSubfolder")],
    )
    .await;
    let complete = PathBuf::from(rig.config.read().await.complete_dir());
    let torrent = &rig.torrents().await[0];
    assert_eq!(
        Path::new(torrent["save_path"].as_str().unwrap()),
        complete.join("shows")
    );
    assert_eq!(
        Path::new(torrent["content_path"].as_str().unwrap()),
        complete.join("shows/one.mkv")
    );
}

// qBittorrent's `torrents/recheck` reaches the service's recheck for each
// torrent it names: an unknown hash is skipped, and a torrent the offline
// rig holds in no session has nothing to check it, which conflicts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recheck_reaches_each_named_torrent() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let unknown = rig
        .post(
            "/api/v2/torrents/recheck",
            &format!("hashes={}", "0".repeat(40)),
        )
        .await;
    assert_eq!(unknown.status, StatusCode::OK);
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let held = rig
        .post("/api/v2/torrents/recheck", &format!("hashes={hash}"))
        .await;
    assert_eq!(
        (held.status, held.body.as_str()),
        (
            StatusCode::CONFLICT,
            "the torrent is in no session to check it"
        )
    );
}

// Pausing every torrent is one hold, not a pause of each: a torrent's own
// pause stands under it and outlasts it, and the hold writes no torrent's
// intent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pausing_all_is_one_hold_over_each_torrents_own_pause() {
    use weaver_server_core::jobs::{HoldOrigin, HoldOwner};
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    rig.add_file(&metainfo("two.mkv", 4000, false), &[]).await;
    let queue = rig.context.inner.handle.state().clone();
    let held = || {
        queue.holds().held_by(
            HoldOrigin::Manual,
            HoldOwner::Class(weaver_server_core::torrents::CLASS),
        )
    };
    let named = |torrents: &[Value], name: &str, field: &str| {
        torrents
            .iter()
            .find(|torrent| torrent["name"] == name)
            .unwrap()[field]
            .as_str()
            .unwrap()
            .to_owned()
    };
    // Send `form` to `path` and wait for the torrents to show whether each
    // is stopped.
    let send = |path: &'static str, form: String, stopped: (bool, bool)| {
        let rig = &rig;
        let mut published = queue.subscribe_job_changes();
        published.borrow_and_update();
        async move {
            assert_eq!(rig.post(path, &form).await.status, StatusCode::OK);
            loop {
                let listed = rig.torrents().await;
                let shown = (
                    named(&listed, "one.mkv", "state") == "stoppedDL",
                    named(&listed, "two.mkv", "state") == "stoppedDL",
                );
                if shown == stopped {
                    break;
                }
                published.changed().await.unwrap();
            }
        }
    };
    let one = named(&rig.torrents().await, "one.mkv", "hash");

    // A stop of one hash is that torrent's own and sets no hold.
    send(
        "/api/v2/torrents/stop",
        format!("hashes={one}"),
        (true, false),
    )
    .await;
    assert!(!held());

    send(
        "/api/v2/torrents/stop",
        "hashes=all".to_owned(),
        (true, true),
    )
    .await;
    assert!(held());
    // The torrent stopped on its own stays stopped once the hold lifts.
    send(
        "/api/v2/torrents/start",
        "hashes=all".to_owned(),
        (true, false),
    )
    .await;
    assert!(!held());
    let two = named(&rig.torrents().await, "two.mkv", "hash");
    for (hash, intent) in [
        (
            one,
            weaver_server_core::torrents::model::TorrentIntent::Paused,
        ),
        (
            two,
            weaver_server_core::torrents::model::TorrentIntent::Resumed,
        ),
    ] {
        let job_id = rig
            .context
            .by_hash(&hash)
            .await
            .ok()
            .flatten()
            .unwrap()
            .job_id;
        assert_eq!(
            rig.db.get_torrent(job_id).unwrap().unwrap().intent(),
            intent
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_client_deletes_a_private_torrent_short_of_its_goal() {
    let rig = rig().await;
    rig.add_file(&metainfo("p.bin", 2000, true), &[]).await;
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    // qBittorrent's `torrents/delete` never refuses.
    let removed = rig
        .post(
            "/api/v2/torrents/delete",
            &format!("hashes={hash}&deleteFiles=false"),
        )
        .await;
    assert_eq!(removed.status, StatusCode::OK);
    assert!(rig.torrents().await.is_empty());
}

// A deletion with files takes the torrent's own, and one without leaves
// them. While two torrents list one file, as when a tool adds the second at
// the first's save path, its rename is a conflict, and it goes with the
// last of them deleted with files.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_two_torrents_list_goes_with_the_last() {
    let rig = rig().await;
    let save = PathBuf::from(rig.config.read().await.complete_dir()).join("shows");
    let file = save.join("one.mkv");
    let fields = [
        ("savepath", "shows"),
        ("contentLayout", "NoSubfolder"),
        ("skip_checking", "true"),
        ("paused", "true"),
    ];
    // The hash of the one torrent not among `known`.
    let hash_beside = async |known: &[&str]| {
        let rows = rig.torrents().await;
        let hashes = rows.iter().map(|row| row["hash"].as_str().unwrap());
        let mut new = hashes.filter(|hash| !known.contains(hash));
        new.next().unwrap().to_owned()
    };
    let delete = async |hash: &str, files: bool| {
        let removed = rig
            .post(
                "/api/v2/torrents/delete",
                &format!("hashes={hash}&deleteFiles={files}"),
            )
            .await;
        assert_eq!(removed.status, StatusCode::OK);
        let rows = rig.torrents().await;
        assert!(rows.iter().all(|row| row["hash"] != hash));
    };

    // Alone: kept without files, taken with them.
    for with_files in [false, true] {
        rig.add_file(&metainfo("one.mkv", 3000, false), &fields)
            .await;
        let alone = hash_beside(&[]).await;
        std::fs::create_dir_all(&save).unwrap();
        std::fs::write(&file, vec![0; 3000]).unwrap();
        delete(&alone, with_files).await;
        assert_eq!(file.exists(), !with_files);
        let _ = std::fs::remove_file(&file);
    }

    rig.add_file(&metainfo("one.mkv", 3000, false), &fields)
        .await;
    let first = hash_beside(&[]).await;
    std::fs::create_dir_all(&save).unwrap();
    std::fs::write(&file, vec![0; 3000]).unwrap();
    rig.add_file(&metainfo("one.mkv", 3000, true), &fields)
        .await;
    let second = hash_beside(&[&first]).await;
    let renamed = rig
        .post(
            "/api/v2/torrents/renameFile",
            &format!("hash={first}&oldPath=one.mkv&newPath=two.mkv"),
        )
        .await;
    assert_eq!(renamed.status, StatusCode::CONFLICT, "{}", renamed.body);
    assert!(file.exists());
    delete(&first, true).await;
    assert!(file.exists());
    delete(&second, true).await;
    assert!(!file.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn categories_are_created_listed_and_assigned() {
    let rig = rig().await;
    assert_eq!(
        rig.post("/api/v2/torrents/createCategory", "category=tv")
            .await
            .status,
        StatusCode::OK
    );
    let conflict = rig
        .post("/api/v2/torrents/createCategory", "category=TV")
        .await;
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    let invalid = rig
        .post("/api/v2/torrents/createCategory", "category=a/b")
        .await;
    assert_eq!(
        (invalid.status, invalid.body.as_str()),
        (StatusCode::CONFLICT, "Incorrect category name")
    );

    let categories = rig.get("/api/v2/torrents/categories").await.json();
    let complete = rig.config.read().await.complete_dir();
    assert_eq!(categories["tv"]["name"], "tv");
    assert_eq!(
        categories["tv"]["savePath"],
        PathBuf::from(&complete)
            .join("tv")
            .to_string_lossy()
            .as_ref()
    );

    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let moved = rig
        .post(
            "/api/v2/torrents/setCategory",
            &format!("hashes={hash}&category=tv"),
        )
        .await;
    assert_eq!(moved.status, StatusCode::OK);
    let listed = rig.get("/api/v2/torrents/info?category=tv").await.json();
    assert_eq!(listed[0]["category"], "tv");
    let unknown = rig
        .post(
            "/api/v2/torrents/setCategory",
            &format!("hashes={hash}&category=films"),
        )
        .await;
    assert_eq!(unknown.status, StatusCode::CONFLICT);
}

// qBittorrent `SessionImpl::addTorrent_impl` (sessionimpl.cpp:2853-2857): an
// add that names a category there is none of makes it, with no folder of its
// own, and the torrent is in it; a name that cannot be a category adds the
// torrent with none. A torrent file and a magnet alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_add_in_a_category_there_is_none_of_makes_it() {
    let rig = rig().await;
    let added = rig
        .add_file(&metainfo("one.mkv", 3000, false), &[("category", "films")])
        .await;
    assert_eq!(added.status, StatusCode::OK, "{}", added.body);
    let magnet = rig
        .post(
            "/api/v2/torrents/add",
            "urls=magnet%3A%3Fxt%3Durn%3Abtih%3A0123456789abcdef0123456789abcdef01234567\
             &category=docs",
        )
        .await;
    assert_eq!(magnet.json()["success_count"], 1, "{}", magnet.body);
    // The same name in another letter case is the category made, not a
    // second one.
    let again = rig
        .add_file(&metainfo("two.mkv", 3000, false), &[("category", "FILMS")])
        .await;
    assert_eq!(again.status, StatusCode::OK, "{}", again.body);
    let invalid = rig
        .add_file(&metainfo("three.mkv", 3000, false), &[("category", "a/b")])
        .await;
    assert_eq!(invalid.status, StatusCode::OK, "{}", invalid.body);

    let categories = rig.get("/api/v2/torrents/categories").await.json();
    let mut names: Vec<&String> = categories.as_object().unwrap().keys().collect();
    names.sort();
    assert_eq!(names, ["docs", "films"]);
    let complete = rig.config.read().await.complete_dir();
    assert_eq!(
        categories["films"]["savePath"],
        PathBuf::from(&complete)
            .join("films")
            .to_string_lossy()
            .as_ref()
    );
    let stored = rig.db.list_categories().unwrap();
    assert_eq!(stored.len(), 2);
    assert!(stored.iter().all(|category| category.dest_dir.is_none()));

    let mut held: Vec<(String, String)> = rig
        .torrents()
        .await
        .iter()
        .map(|torrent| {
            (
                torrent["name"].as_str().unwrap().to_owned(),
                torrent["category"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    held.sort();
    assert_eq!(
        held,
        [
            (
                "0123456789abcdef0123456789abcdef01234567".to_owned(),
                "docs".to_owned()
            ),
            ("one.mkv".to_owned(), "films".to_owned()),
            ("three.mkv".to_owned(), String::new()),
            ("two.mkv".to_owned(), "films".to_owned()),
        ]
    );
}

// A control key's add in a category there is none of makes it as an admin
// key's does, at the default save folder, which the key may save at.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_control_keys_add_makes_its_new_category_too() {
    let (rig, complete, _tv) = rig_with_a_control_key().await;
    let added = rig
        .add_file_as(
            &metainfo("one.mkv", 3000, false),
            &[("category", "films")],
            CONTROLLER,
        )
        .await;
    assert_eq!(added.status, StatusCode::OK, "{}", added.body);
    let listed = rig.torrents().await;
    assert_eq!(listed[0]["category"], "films");
    let saved = PathBuf::from(listed[0]["save_path"].as_str().unwrap());
    assert!(saved.starts_with(complete.join("films")), "{saved:?}");
}

// qBittorrent `TorrentsController::setLocationAction`: the torrent moves
// under the location and is listed there; an empty location is a bad
// request, and one no directory can be made under is a conflict.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_location_moves_the_torrent_under_the_location() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let elsewhere = rig._dir.path().join("elsewhere");
    let moved = rig
        .post(
            "/api/v2/torrents/setLocation",
            &format!("hashes=all&location={}", elsewhere.to_string_lossy()),
        )
        .await;
    assert_eq!(moved.status, StatusCode::OK);
    let listed = rig.torrents().await;
    let content = PathBuf::from(listed[0]["content_path"].as_str().unwrap());
    assert!(content.starts_with(&elsewhere));
    assert!(content.parent().unwrap().is_dir());

    let empty = rig
        .post("/api/v2/torrents/setLocation", "hashes=all&location=%20")
        .await;
    assert_eq!(empty.status, StatusCode::BAD_REQUEST);
    let file = rig._dir.path().join("a-file");
    std::fs::write(&file, b"").unwrap();
    let unmakeable = rig
        .post(
            "/api/v2/torrents/setLocation",
            &format!(
                "hashes=all&location={}",
                file.join("under").to_string_lossy()
            ),
        )
        .await;
    assert_eq!(unmakeable.status, StatusCode::CONFLICT);
    let listed = rig.torrents().await;
    assert_eq!(
        PathBuf::from(listed[0]["content_path"].as_str().unwrap()),
        content
    );
}

// qBittorrent `renameAction` and `addAction`'s `rename`: the torrent is
// listed by the name given it, trimmed, a line break in a rename a space;
// an empty name is a conflict, a missing one a bad request, and an
// unknown torrent not found. Its files keep their names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rename_shows_the_torrent_by_its_new_name() {
    let rig = rig().await;
    let added = rig
        .add_file(
            &metainfo("one.mkv", 3000, false),
            &[("rename", "  Given\nname ")],
        )
        .await;
    assert_eq!(added.status, StatusCode::OK);
    let listed = rig.torrents().await;
    assert_eq!(listed[0]["name"], "Given\nname");
    let hash = listed[0]["hash"].as_str().unwrap().to_owned();
    let content = listed[0]["content_path"].clone();

    let renamed = rig
        .post(
            "/api/v2/torrents/rename",
            &format!("hash={hash}&name=%20Shown%0Aby%20"),
        )
        .await;
    assert_eq!(renamed.status, StatusCode::OK);
    let listed = rig.torrents().await;
    assert_eq!(listed[0]["name"], "Shown by");
    assert_eq!(listed[0]["content_path"], content);
    let files = rig
        .get(&format!("/api/v2/torrents/files?hash={hash}"))
        .await
        .json();
    assert_eq!(files[0]["name"], "one.mkv");

    let empty = rig
        .post("/api/v2/torrents/rename", &format!("hash={hash}&name=%20"))
        .await;
    assert_eq!(
        (empty.status, empty.body.as_str()),
        (StatusCode::CONFLICT, "Incorrect torrent name")
    );
    let missing = rig
        .post("/api/v2/torrents/rename", &format!("hash={hash}"))
        .await;
    assert_eq!(
        (missing.status, missing.body.as_str()),
        (StatusCode::BAD_REQUEST, "Missing required parameters: name")
    );
    let unknown = rig
        .post(
            "/api/v2/torrents/rename",
            &format!("hash={}&name=x", "0".repeat(40)),
        )
        .await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
    assert_eq!(rig.torrents().await[0]["name"], "Shown by");
}

// qBittorrent `renameFileAction` and `renameFolderAction`: a torrent with
// a folder of its own lists each file under that folder, as qBittorrent's
// `filePath` does, and takes paths in that form. An inner rename lists the
// file at its new path; the folder named alone is renamed where it is and
// every file lists under its new name. A path not under the folder, a new
// path under another, and a name that is no name are conflicts, each with
// qBittorrent's message, and change nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn renames_take_and_list_paths_under_the_torrents_folder() {
    let rig = rig().await;
    let added = rig.add_file(&metainfo_of_files("Pack", 2), &[]).await;
    assert_eq!(added.status, StatusCode::OK);
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let names = async || {
        rig.get(&format!("/api/v2/torrents/files?hash={hash}"))
            .await
            .json()
            .as_array()
            .unwrap()
            .iter()
            .map(|file| file["name"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let rename = async |action: &str, old: &str, new: &str| {
        rig.post(
            &format!("/api/v2/torrents/{action}"),
            &format!(
                "hash={hash}&oldPath={}&newPath={}",
                url_encode(old),
                url_encode(new)
            ),
        )
        .await
    };
    assert_eq!(names().await, ["Pack/f0.bin", "Pack/f1.bin"]);
    let content = PathBuf::from(rig.torrents().await[0]["content_path"].as_str().unwrap());
    assert_eq!(content.file_name().unwrap(), "Pack");

    let renamed = rename("renameFile", "Pack/f0.bin", "Pack/Sub/a.bin").await;
    assert_eq!(renamed.status, StatusCode::OK, "{}", renamed.body);
    assert_eq!(names().await, ["Pack/Sub/a.bin", "Pack/f1.bin"]);
    let renamed = rename("renameFolder", "Pack/Sub", "Pack/Deeper").await;
    assert_eq!(renamed.status, StatusCode::OK, "{}", renamed.body);
    assert_eq!(names().await, ["Pack/Deeper/a.bin", "Pack/f1.bin"]);

    for (action, old, new, why) in [
        (
            "renameFile",
            "f1.bin",
            "Pack/b.bin",
            "No such file: 'f1.bin'.",
        ),
        (
            "renameFile",
            "Pack/x.bin",
            "Pack/b.bin",
            "No such file: 'Pack/x.bin'.",
        ),
        (
            "renameFile",
            "Pack/f1.bin",
            "Other/b.bin",
            "The new path is invalid: 'Other/b.bin'.",
        ),
        (
            "renameFile",
            "Pack/f1.bin",
            "Pack/..",
            "File name has invalid characters",
        ),
        (
            "renameFolder",
            "Deeper",
            "Pack/Else",
            "No such folder: 'Deeper'.",
        ),
        (
            "renameFolder",
            "Pack/Deeper",
            "Other/Else",
            "The new path is invalid: 'Other/Else'.",
        ),
        (
            "renameFolder",
            "Pack/Deeper",
            "Pack/",
            "Folder name has invalid characters",
        ),
        (
            "renameFolder",
            "Pack",
            "Pack 2/Inner",
            "The new path is invalid: 'Pack 2/Inner'.",
        ),
    ] {
        let refused = rename(action, old, new).await;
        assert_eq!(
            (refused.status, refused.body.as_str()),
            (StatusCode::CONFLICT, why),
            "{action} {old} {new}"
        );
    }
    let taken = rename("renameFile", "Pack/f1.bin", "Pack/Deeper/a.bin").await;
    assert_eq!(taken.status, StatusCode::CONFLICT);
    assert!(
        !taken.body.contains(&*content.to_string_lossy()),
        "{}",
        taken.body
    );
    assert_eq!(names().await, ["Pack/Deeper/a.bin", "Pack/f1.bin"]);

    let missing = rig
        .post("/api/v2/torrents/renameFile", &format!("hash={hash}"))
        .await;
    assert_eq!(
        (missing.status, missing.body.as_str()),
        (
            StatusCode::BAD_REQUEST,
            "Missing required parameters: oldPath, newPath"
        )
    );
    let unknown = rig
        .post(
            "/api/v2/torrents/renameFolder",
            &format!("hash={}&oldPath=Pack&newPath=Other", "0".repeat(40)),
        )
        .await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);

    let renamed = rename("renameFolder", "Pack", "Pack 2").await;
    assert_eq!(renamed.status, StatusCode::OK, "{}", renamed.body);
    assert_eq!(names().await, ["Pack 2/Deeper/a.bin", "Pack 2/f1.bin"]);
    let listed = rig.torrents().await;
    assert_eq!(
        PathBuf::from(listed[0]["content_path"].as_str().unwrap()),
        content.with_file_name("Pack 2")
    );
    assert_eq!(listed[0]["name"], "Pack");
    let renamed = rename("renameFile", "Pack 2/f1.bin", "Pack 2/b.bin").await;
    assert_eq!(renamed.status, StatusCode::OK, "{}", renamed.body);
    assert_eq!(names().await, ["Pack 2/Deeper/a.bin", "Pack 2/b.bin"]);
    let gone = rename("renameFile", "Pack/Deeper/a.bin", "Pack 2/a.bin").await;
    assert_eq!(gone.body, "No such file: 'Pack/Deeper/a.bin'.");
}

// A torrent of one file has no folder of its own: its file is listed by
// its name alone, renamed by it, and no folder of it can be renamed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_of_one_file_lists_and_renames_it_by_its_name() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let renamed = rig
        .post(
            "/api/v2/torrents/renameFile",
            &format!("hash={hash}&oldPath=one.mkv&newPath=two.mkv"),
        )
        .await;
    assert_eq!(renamed.status, StatusCode::OK, "{}", renamed.body);
    let files = rig
        .get(&format!("/api/v2/torrents/files?hash={hash}"))
        .await
        .json();
    assert_eq!(files[0]["name"], "two.mkv");
    let listed = rig.torrents().await;
    assert!(
        listed[0]["content_path"]
            .as_str()
            .unwrap()
            .ends_with("two.mkv"),
        "{}",
        listed[0]["content_path"]
    );
    let folder = rig
        .post(
            "/api/v2/torrents/renameFolder",
            &format!("hash={hash}&oldPath=one&newPath=other"),
        )
        .await;
    assert_eq!(
        (folder.status, folder.body.as_str()),
        (StatusCode::CONFLICT, "No such folder: 'one'.")
    );
}

// A key that only controls, as a qBittorrent client such as Sonarr holds.
const CONTROLLER: &str = "facade-control-key";

// The rig with a control key, and a category `tv` whose folder is outside
// the default save folder.
async fn rig_with_a_control_key() -> (Rig, PathBuf, PathBuf) {
    let rig = rig().await;
    rig.keys.upsert(ApiKeyAuthRow {
        key_hash: hash_api_key(CONTROLLER),
        id: 3,
        scope: CallerScope::Control,
    });
    let complete = PathBuf::from(rig.config.read().await.complete_dir());
    let tv = rig._dir.path().join("media").join("tv");
    let created = rig
        .post(
            "/api/v2/torrents/createCategory",
            &format!("category=tv&savePath={}", url_encode(&tv.to_string_lossy())),
        )
        .await;
    assert_eq!(created.status, StatusCode::OK);
    (rig, complete, tv)
}

// An add a control key may not save where it names is refused before any
// of its URLs is fetched: the host is never reached. An add that may be
// saved fetches as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_add_refused_for_its_save_folder_fetches_no_url() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let handle = scheduler();
    handle.set_proxy_runtime(
        weaver_server_core::proxies::ProxyRuntime::new(
            Database::open_in_memory().unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap(),
    );
    let rig = rig_on(
        true,
        RuntimeSecurityConfig::default(),
        handle,
        Offline {
            up: true,
            ..Default::default()
        },
        Api::LATEST,
    )
    .await;
    rig.keys.upsert(ApiKeyAuthRow {
        key_hash: hash_api_key(CONTROLLER),
        id: 3,
        scope: CallerScope::Control,
    });
    let complete = PathBuf::from(rig.config.read().await.complete_dir());
    let elsewhere = rig._dir.path().join("elsewhere");
    let path = |path: &Path| url_encode(&path.to_string_lossy());

    // A server that counts each connection made to it, and answers every
    // request with a torrent.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http%3A%2F%2F{}%2Fa.torrent",
        listener.local_addr().unwrap()
    );
    let reached = Arc::new(AtomicUsize::new(0));
    let server = tokio::spawn({
        let reached = reached.clone();
        async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                reached.fetch_add(1, Ordering::SeqCst);
                let mut request = Vec::new();
                let mut buf = [0_u8; 1024];
                while !request
                    .array_windows::<4>()
                    .any(|window| window == b"\r\n\r\n")
                {
                    let read = stream.read(&mut buf).await.unwrap();
                    if read == 0 {
                        break;
                    }
                    request.extend_from_slice(&buf[..read]);
                }
                let body = metainfo("fetched.mkv", 4096, false);
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(head.as_bytes()).await.unwrap();
                stream.write_all(&body).await.unwrap();
            }
        }
    });

    for form in [
        format!("urls={url}&savepath={}", path(&elsewhere)),
        // Not absolute, and out of the save folder by `..`.
        format!("urls={url}&savepath=..%2Felsewhere"),
        format!("urls={url}&savepath=shows&downloadPath=..%2F..%2Felsewhere"),
        // A category that is not there does not let the path by.
        format!("urls={url}&category=nosuch&savepath={}", path(&elsewhere)),
        format!(
            "urls={url}&savepath={}&downloadPath={}",
            path(&complete.join("shows")),
            path(&elsewhere)
        ),
    ] {
        let refused = rig.post_as("/api/v2/torrents/add", &form, CONTROLLER).await;
        assert_eq!(
            (refused.status, refused.body.as_str()),
            (StatusCode::FORBIDDEN, "Forbidden"),
            "{form}"
        );
        assert_eq!(reached.load(Ordering::SeqCst), 0, "{form}");
    }
    // An add refused for its place makes none of the category it names.
    assert!(rig.torrents().await.is_empty());
    assert!(
        !rig.config
            .read()
            .await
            .categories
            .iter()
            .any(|category| category.name == "nosuch")
    );

    let added = rig
        .post_as(
            "/api/v2/torrents/add",
            &format!("urls={url}&savepath={}", path(&complete.join("shows"))),
            CONTROLLER,
        )
        .await;
    assert_eq!(added.status, StatusCode::OK);
    assert_eq!(reached.load(Ordering::SeqCst), 1);
    assert_eq!(rig.torrents().await[0]["name"], "fetched.mkv");
    server.abort();
}

// Operator ruling, 2026-11-16 (PR 129 question 2): a control key saves a
// torrent it adds only at or under the default save folder or a category's
// folder; elsewhere, or by `..` out of one, it is forbidden and nothing is
// added. An admin key saves anywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_control_key_adds_only_under_the_save_folders() {
    let (rig, complete, tv) = rig_with_a_control_key().await;
    let elsewhere = rig._dir.path().join("elsewhere");
    let path = |path: &Path| path.to_string_lossy().into_owned();
    let saved = |hash_name: &'static str| {
        let rig = &rig;
        async move {
            let listed = rig.torrents().await;
            let torrent = listed
                .iter()
                .find(|torrent| torrent["name"] == hash_name)
                .unwrap();
            PathBuf::from(torrent["save_path"].as_str().unwrap())
        }
    };

    let under_default = complete.join("shows");
    let added = rig
        .add_file_as(
            &metainfo("default.mkv", 3000, false),
            &[("savepath", &path(&under_default))],
            CONTROLLER,
        )
        .await;
    assert_eq!(added.status, StatusCode::OK);
    assert_eq!(saved("default.mkv").await, under_default);

    let relative = rig
        .add_file_as(
            &metainfo("relative.mkv", 3000, false),
            &[("savepath", "shows")],
            CONTROLLER,
        )
        .await;
    assert_eq!(relative.status, StatusCode::OK);
    assert_eq!(saved("relative.mkv").await, complete.join("shows"));

    let under_category = tv.join("Show");
    let added = rig
        .add_file_as(
            &metainfo("category.mkv", 3000, false),
            &[("savepath", &path(&under_category))],
            CONTROLLER,
        )
        .await;
    assert_eq!(added.status, StatusCode::OK);
    assert_eq!(saved("category.mkv").await, under_category);

    let escape = complete.join("..").join("elsewhere");
    for fields in [
        vec![("savepath", path(&elsewhere))],
        vec![("savepath", path(&escape))],
        vec![
            ("savepath", path(&under_default)),
            ("downloadPath", path(&elsewhere)),
        ],
    ] {
        let fields: Vec<(&str, &str)> = fields
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        let refused = rig
            .add_file_as(&metainfo("refused.mkv", 3000, false), &fields, CONTROLLER)
            .await;
        assert_eq!(
            (refused.status, refused.body.as_str()),
            (StatusCode::FORBIDDEN, "Forbidden"),
            "{fields:?}"
        );
    }
    assert_eq!(rig.torrents().await.len(), 3);
    assert!(!elsewhere.exists());

    let added = rig
        .add_file(
            &metainfo("admin.mkv", 3000, false),
            &[("savepath", &path(&elsewhere))],
        )
        .await;
    assert_eq!(added.status, StatusCode::OK);
    assert_eq!(saved("admin.mkv").await, elsewhere);
}

// Operator ruling, 2026-11-16 (PR 129 question 2): a control key moves a
// torrent only to a folder at or under the default save folder or a
// category's folder, by `setLocation` or `setSavePath`; elsewhere it is
// forbidden and nothing moves. An admin key moves it anywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_control_key_moves_only_under_the_save_folders() {
    let (rig, complete, tv) = rig_with_a_control_key().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let content =
        || async { PathBuf::from(rig.torrents().await[0]["content_path"].as_str().unwrap()) };
    let set_location = |location: PathBuf, key: &'static str| {
        let (rig, hash) = (&rig, &hash);
        async move {
            rig.post_as(
                "/api/v2/torrents/setLocation",
                &format!(
                    "hashes={hash}&location={}",
                    url_encode(&location.to_string_lossy())
                ),
                key,
            )
            .await
        }
    };
    let set_save_path = |path: PathBuf, key: &'static str| {
        let (rig, hash) = (&rig, &hash);
        async move {
            rig.post_as(
                "/api/v2/torrents/setSavePath",
                &format!("id={hash}&path={}", url_encode(&path.to_string_lossy())),
                key,
            )
            .await
        }
    };

    let under_default = complete.join("moved");
    assert_eq!(
        set_location(under_default.clone(), CONTROLLER).await.status,
        StatusCode::OK
    );
    assert!(content().await.starts_with(&under_default));
    let under_category = tv.join("Show");
    assert_eq!(
        set_save_path(under_category.clone(), CONTROLLER)
            .await
            .status,
        StatusCode::OK
    );
    let there = content().await;
    assert!(there.starts_with(&under_category));

    let elsewhere = rig._dir.path().join("elsewhere");
    for refused in [
        set_location(elsewhere.clone(), CONTROLLER).await,
        set_save_path(elsewhere.clone(), CONTROLLER).await,
        set_location(tv.join("..").join("elsewhere"), CONTROLLER).await,
    ] {
        assert_eq!(
            (refused.status, refused.body.as_str()),
            (StatusCode::FORBIDDEN, "Forbidden")
        );
    }
    assert_eq!(content().await, there);
    assert!(!elsewhere.exists());

    assert_eq!(
        set_location(elsewhere.clone(), ADMIN).await.status,
        StatusCode::OK
    );
    assert!(content().await.starts_with(&elsewhere));
}

// A location given to a torrent still downloading in its incomplete folder,
// by `setLocation` or `setSavePath`, is the save path every read answers
// with at once, and moves nothing. A refused one changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_location_given_while_downloading_is_the_save_path_and_moves_nothing() {
    let rig = rig().await;
    let service = rig.context.inner.torrents.clone().unwrap();
    let mut settings = service.settings();
    settings.torrent.incomplete_dir = Some(rig._dir.path().join("incomplete"));
    service.set_settings(settings).await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let before = rig.torrents().await[0].clone();
    let hash = before["hash"].as_str().unwrap().to_owned();
    let content = Path::new(before["content_path"].as_str().unwrap());
    assert!(content.starts_with(rig._dir.path().join("incomplete")));

    for (path, form) in [
        (
            "/api/v2/torrents/setLocation",
            format!("hashes={hash}&location="),
        ),
        ("/api/v2/torrents/setSavePath", format!("id={hash}&path=")),
    ] {
        let refused = rig.post(path, &format!("{form}elsewhere")).await;
        assert_eq!(refused.status, StatusCode::CONFLICT, "{path}");
    }
    assert_eq!(rig.torrents().await[0]["save_path"], before["save_path"]);

    for (path, form, name) in [
        (
            "/api/v2/torrents/setLocation",
            format!("hashes={hash}&location="),
            "first",
        ),
        (
            "/api/v2/torrents/setSavePath",
            format!("id={hash}&path="),
            "second",
        ),
    ] {
        let to = rig._dir.path().join(name);
        let answered = rig
            .post(
                path,
                &format!("{form}{}", url_encode(&to.to_string_lossy())),
            )
            .await;
        assert_eq!(answered.status, StatusCode::OK, "{path}");
        let shown = rig.torrents().await[0].clone();
        assert_eq!(shown["save_path"].as_str(), to.to_str(), "{path}");
        assert_eq!(shown["content_path"], before["content_path"], "{path}");
        let properties = rig
            .get(&format!("/api/v2/torrents/properties?hash={hash}"))
            .await
            .json();
        assert_eq!(properties["save_path"], shown["save_path"], "{path}");
    }
}

#[tokio::test]
async fn the_stun_server_is_read_by_every_key_and_set_by_a_control_key() {
    let rig = rig().await;
    with_control_key(&rig);
    let form = format!(
        "json={}",
        url_encode(r#"{"webtorrent_stun_server":"relay.example:3478"}"#)
    );
    let reply = rig
        .post_as("/api/v2/app/setPreferences", &form, CONTROLLER)
        .await;
    assert_eq!(reply.status, StatusCode::OK);
    for key in [READER, CONTROLLER, ADMIN] {
        let reply = rig
            .send(
                Request::get("/api/v2/app/preferences")
                    .header("x-api-key", key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
        assert_eq!(reply.json()["webtorrent_stun_server"], "relay.example:3478");
    }
}

// qBittorrent `torrent_content_layout`. Unset reads as `Subfolder`, and that
// name written back leaves it unset; a layout set is saved and read back.
#[tokio::test]
async fn the_content_layout_is_read_and_set_as_qbittorrent_names_it() {
    let rig = rig().await;
    let layout = || async {
        rig.get("/api/v2/app/preferences").await.json()["torrent_content_layout"].clone()
    };
    assert_eq!(layout().await, "Subfolder");
    assert_eq!(
        rig.set_preferences(r#"{"torrent_content_layout":"Subfolder"}"#)
            .await,
        StatusCode::OK
    );
    assert_eq!(rig.db.load_config().unwrap().torrent.content_layout, None);
    assert_eq!(
        rig.set_preferences(r#"{"torrent_content_layout":"NoSubfolder"}"#)
            .await,
        StatusCode::OK
    );
    assert_eq!(
        rig.db.load_config().unwrap().torrent.content_layout,
        Some(ContentLayout::NoSubfolder)
    );
    assert_eq!(
        rig.config.read().await.torrent.content_layout,
        Some(ContentLayout::NoSubfolder)
    );
    assert_eq!(layout().await, "NoSubfolder");
    assert_eq!(
        rig.set_preferences(r#"{"torrent_content_layout":"Flat"}"#)
            .await,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(layout().await, "NoSubfolder");
}

// qBittorrent's `temp_path_enabled` and `temp_path` are the folder added
// torrents download in: read as saved, set by an admin key, turned off as
// none, and refused relative or turned on with no path. A lesser key may
// write back what it read, and no more. An add with `useDownloadPath` false
// downloads where it stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_incomplete_folder_is_qbittorrents_temp_path() {
    let (rig, complete, _tv) = rig_with_a_control_key().await;
    let incomplete = rig._dir.path().join("incomplete");
    let read = || async {
        let preferences = rig.get("/api/v2/app/preferences").await.json();
        (
            preferences["temp_path_enabled"].clone(),
            preferences["temp_path"].clone(),
        )
    };
    assert_eq!(read().await, (json!(false), json!("")));
    assert_eq!(
        rig.set_preferences(r#"{"temp_path_enabled":true}"#).await,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        rig.set_preferences(r#"{"temp_path_enabled":true,"temp_path":"incomplete"}"#)
            .await,
        StatusCode::BAD_REQUEST
    );
    let set = json!({
        "temp_path_enabled": true,
        "temp_path": incomplete.to_string_lossy(),
    })
    .to_string();
    assert_eq!(rig.set_preferences(&set).await, StatusCode::OK);
    assert_eq!(
        rig.db.load_config().unwrap().torrent.incomplete_dir,
        Some(incomplete.clone())
    );
    assert_eq!(
        read().await,
        (json!(true), json!(incomplete.to_string_lossy()))
    );
    let as_control = |json: &str| {
        let form = format!("json={}", url_encode(json));
        let rig = &rig;
        async move {
            rig.post_as("/api/v2/app/setPreferences", &form, CONTROLLER)
                .await
        }
    };
    assert_eq!(as_control(&set).await.status, StatusCode::OK);
    assert_eq!(
        as_control(r#"{"temp_path_enabled":false}"#).await.status,
        StatusCode::FORBIDDEN
    );

    let kept = rig
        .add_file(
            &metainfo("kept.mkv", 3000, false),
            &[("useDownloadPath", "false")],
        )
        .await;
    assert_eq!(kept.status, StatusCode::OK, "{}", kept.body);
    let fetched = rig
        .add_file(&metainfo("fetched.mkv", 3000, false), &[])
        .await;
    assert_eq!(fetched.status, StatusCode::OK, "{}", fetched.body);
    let listed = rig.torrents().await;
    let path = |name: &str, path: &str| {
        let torrent = listed
            .iter()
            .find(|torrent| torrent["name"] == name)
            .unwrap();
        PathBuf::from(torrent[path].as_str().unwrap())
    };
    // Its files are in the temp path; its save path is where they go.
    for (name, folder) in [("kept.mkv", &complete), ("fetched.mkv", &incomplete)] {
        let (saved, content) = (path(name, "save_path"), path(name, "content_path"));
        assert!(saved.starts_with(&complete), "{listed:?}");
        assert!(content.starts_with(folder), "{listed:?}");
    }

    assert_eq!(
        rig.set_preferences(r#"{"temp_path_enabled":false,"temp_path":""}"#)
            .await,
        StatusCode::OK
    );
    assert_eq!(rig.db.load_config().unwrap().torrent.incomplete_dir, None);
    assert_eq!(read().await, (json!(false), json!("")));
}

// A category may save to a share that answers, given whole or below the
// complete folder, and its folder is listed as one here is. Folders torrents
// download in are on this machine.
#[tokio::test]
async fn a_category_saves_to_a_share_and_downloads_here() {
    let share = weaver_server_disk::store::test_shares::TestShare::installed(1 << 20);
    let rig = rig().await;
    let tv = share.root().join("tv");
    let text = url_encode(&tv.to_string());
    let make = |form: String| {
        let rig = &rig;
        async move { rig.post("/api/v2/torrents/createCategory", &form).await }
    };
    let made = make(format!("category=tv&savePath={text}")).await;
    assert_eq!(made.status, StatusCode::OK, "{}", made.body);
    rig.config.write().await.complete_dir = Some(share.root().to_string());
    let made = make("category=films&savePath=kept%2Ffilms".to_owned()).await;
    assert_eq!(made.status, StatusCode::OK, "{}", made.body);
    let categories = rig.get("/api/v2/torrents/categories").await.json();
    assert_eq!(categories["tv"]["savePath"], tv.to_string());
    assert_eq!(
        categories["films"]["savePath"],
        share.root().join("kept").join("films").to_string()
    );

    for refused in [
        "savePath=%2Fsmb%2Fother%2FMedia".to_owned(),
        "savePath=%2Fsmb%2Fnas".to_owned(),
        format!("downloadPathEnabled=true&downloadPath={text}"),
    ] {
        assert_eq!(
            make(format!("category=docs&{refused}")).await.status,
            StatusCode::BAD_REQUEST,
            "{refused}"
        );
        let edited = rig
            .post(
                "/api/v2/torrents/editCategory",
                &format!("category=tv&{refused}"),
            )
            .await;
        assert_eq!(edited.status, StatusCode::BAD_REQUEST, "{refused}");
    }
    let preferences = json!({ "temp_path_enabled": true, "temp_path": tv.to_string() });
    assert_eq!(
        rig.set_preferences(&preferences.to_string()).await,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        rig.get("/api/v2/torrents/categories").await.json(),
        categories
    );

    let below = tv.clone();
    Disk::local()
        .run(move |disk| {
            disk.create_dir_all_blocking(&below.join("Show"))?;
            disk.write_blocking(&below.join("one.mkv"), b"x")
        })
        .await
        .unwrap();
    let listed = rig
        .get(&format!("/api/v2/app/getDirectoryContent?dirPath={text}"))
        .await;
    assert_eq!(listed.status, StatusCode::OK, "{}", listed.body);
    let mut listed: Vec<String> = weaver_json::from_value(listed.json()).unwrap();
    listed.sort();
    assert_eq!(
        listed,
        [tv.join("Show").to_string(), tv.join("one.mkv").to_string()]
    );
}

// qBittorrent `createCategory` and `editCategory` take a category's download
// path as `downloadPathEnabled` and `downloadPath`, and `categories` lists
// it as `download_path` as qBittorrent's `CategoryOptions::toJSON` does:
// null where it takes the global one, false where it is off, and the path as
// given where it is on, empty for a folder named for the category. A
// relative path is kept as given, one that leaves the global folder or a
// value that is not a boolean is refused, an empty `downloadPathEnabled` is
// the global one, and naming neither keeps it. Each reads back from the
// store as it was saved.
#[tokio::test]
async fn a_categorys_download_path_is_created_edited_and_listed() {
    let rig = rig().await;
    let folder = rig._dir.path().join("tv-incomplete");
    let folder_text = folder.to_string_lossy().into_owned();
    let created = rig
        .post(
            "/api/v2/torrents/createCategory",
            &format!(
                "category=tv&downloadPathEnabled=true&downloadPath={}",
                url_encode(&folder_text)
            ),
        )
        .await;
    assert_eq!(created.status, StatusCode::OK, "{}", created.body);
    let listed = || async {
        rig.get("/api/v2/torrents/categories").await.json()["tv"]["download_path"].clone()
    };
    let stored = || {
        rig.db.load_config().unwrap().categories[0]
            .incomplete
            .clone()
    };
    assert_eq!(listed().await, json!(folder_text));
    assert_eq!(stored(), IncompleteFolder::Folder(folder_text.clone()));
    let edit = |form: &str| {
        let form = format!("category=tv{form}");
        let rig = &rig;
        async move { rig.post("/api/v2/torrents/editCategory", &form).await }
    };
    assert_eq!(edit("&savePath=").await.status, StatusCode::OK);
    assert_eq!(listed().await, json!(folder_text));
    assert_eq!(
        edit("&downloadPathEnabled=true&downloadPath=shows%2Fhd")
            .await
            .status,
        StatusCode::OK
    );
    assert_eq!(listed().await, json!("shows/hd"));
    assert_eq!(stored(), IncompleteFolder::Folder("shows/hd".into()));
    let escaping = edit("&downloadPathEnabled=true&downloadPath=..%2Foutside").await;
    assert_eq!(
        escaping.status,
        StatusCode::BAD_REQUEST,
        "{}",
        escaping.body
    );
    assert_eq!(listed().await, json!("shows/hd"), "a refused edit keeps it");
    assert_eq!(
        edit("&downloadPathEnabled=true&downloadPath=").await.status,
        StatusCode::OK
    );
    assert_eq!(listed().await, json!(""));
    assert_eq!(stored(), IncompleteFolder::Named);
    assert_eq!(
        edit("&downloadPathEnabled=true").await.status,
        StatusCode::OK
    );
    assert_eq!(listed().await, json!(""), "enabled with no path is named");
    assert_eq!(
        edit(&format!(
            "&downloadPathEnabled=true&downloadPath={}",
            url_encode(&folder_text)
        ))
        .await
        .status,
        StatusCode::OK
    );
    assert_eq!(listed().await, json!(folder_text));
    assert_eq!(
        edit("&downloadPathEnabled=false").await.status,
        StatusCode::OK
    );
    assert_eq!(listed().await, json!(false));
    assert_eq!(stored(), IncompleteFolder::Off);
    assert_eq!(edit("&savePath=").await.status, StatusCode::OK);
    assert_eq!(listed().await, json!(false), "naming neither keeps it off");
    assert_eq!(
        edit("&downloadPathEnabled=maybe").await.status,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(listed().await, json!(false));
    assert_eq!(edit("&downloadPathEnabled=").await.status, StatusCode::OK);
    assert_eq!(listed().await, Value::Null);
    assert_eq!(stored(), IncompleteFolder::Inherit);
    let off = rig
        .post(
            "/api/v2/torrents/createCategory",
            "category=films&downloadPathEnabled=false",
        )
        .await;
    assert_eq!(off.status, StatusCode::OK, "{}", off.body);
    assert_eq!(
        rig.get("/api/v2/torrents/categories").await.json()["films"]["download_path"],
        json!(false)
    );
}

// qBittorrent's slow torrent keys: off, 2 KiB/s and 60 seconds until
// set; the upload threshold reads as qBittorrent's default and a write of
// it is taken and kept nowhere; a negative value is refused whole.
#[tokio::test]
async fn slow_torrent_preferences_read_and_apply_in_qbittorrents_units() {
    let rig = rig().await;
    let before = rig.get("/api/v2/app/preferences").await.json();
    assert_eq!(
        [
            &before["dont_count_slow_torrents"],
            &before["slow_torrent_dl_rate_threshold"],
            &before["slow_torrent_ul_rate_threshold"],
            &before["slow_torrent_inactive_timer"],
        ],
        [&json!(false), &json!(2), &json!(2), &json!(60)]
    );
    let json = r#"{"dont_count_slow_torrents":true,"slow_torrent_dl_rate_threshold":8,"slow_torrent_ul_rate_threshold":40,"slow_torrent_inactive_timer":120}"#;
    assert_eq!(rig.set_preferences(json).await, StatusCode::OK);
    let saved = rig.config.read().await.torrent.clone();
    assert_eq!(
        (
            saved.dont_count_slow_torrents,
            saved.slow_download_rate_kib,
            saved.slow_inactive_secs
        ),
        (true, 8, 120)
    );
    let after = rig.get("/api/v2/app/preferences").await.json();
    assert_eq!(
        [
            &after["dont_count_slow_torrents"],
            &after["slow_torrent_dl_rate_threshold"],
            &after["slow_torrent_ul_rate_threshold"],
            &after["slow_torrent_inactive_timer"],
        ],
        [&json!(true), &json!(8), &json!(2), &json!(120)]
    );
    for refused in [
        r#"{"slow_torrent_dl_rate_threshold":-1}"#,
        r#"{"slow_torrent_inactive_timer":-1}"#,
        r#"{"slow_torrent_ul_rate_threshold":-1,"dont_count_slow_torrents":false}"#,
    ] {
        assert_eq!(
            rig.set_preferences(refused).await,
            StatusCode::BAD_REQUEST,
            "{refused}"
        );
    }
    assert_eq!(rig.config.read().await.torrent, saved);
}

#[tokio::test]
async fn preferences_read_and_apply_the_mapped_keys() {
    let rig = rig().await;
    let before = rig.get("/api/v2/app/preferences").await.json();
    assert_eq!(before["temp_path_enabled"], false);
    assert_eq!(before["dl_limit"], 0);
    assert_eq!(before["encryption"], 0);
    assert_eq!(before["max_active_downloads"], 20);
    assert_eq!(
        before["max_connec_per_torrent"],
        TorrentConfig::default().max_peers_total
    );
    assert_eq!(before["max_connec"], 200);
    assert_eq!(before["max_uploads"], 8);
    assert_eq!(before["connection_speed"], 30);
    assert_eq!(before["socket_send_buffer_size"], 0);
    assert_eq!(before["enable_multi_connections_from_same_ip"], false);
    assert_eq!(before["bittorrent_protocol"], 0);
    assert_eq!(
        before["dht_bootstrap_nodes"],
        "dht.transmissionbt.com:6881,dht.libtorrent.org:25401"
    );
    assert_eq!(
        before["webtorrent_stun_server"],
        "stun.cloudflare.com:3478,stun.l.google.com:19302,global.stun.twilio.com:3478"
    );
    assert!(before.get("webrtc").is_none());
    assert_eq!(before["ip_filter_enabled"], false);
    assert_eq!(before["ip_filter_path"], "");
    assert_eq!(before["stop_tracker_timeout"], 5);
    assert_eq!(before["banned_IPs"], "");
    assert_eq!(before["ip_filter_trackers"], false);
    assert_eq!(before["block_peers_on_privileged_ports"], false);

    let json = r#"{"dl_limit":1048576,"up_limit":2048,"max_active_downloads":7,"listen_port":1}"#;
    let set = rig
        .post(
            "/api/v2/app/setPreferences",
            &format!("json={}", url_encode(json)),
        )
        .await;
    assert_eq!(set.status, StatusCode::OK);
    let after = rig.get("/api/v2/app/preferences").await.json();
    assert_eq!(after["dl_limit"], 1_048_576);
    assert_eq!(after["up_limit"], 2048);
    assert_eq!(after["max_active_downloads"], 7);
    assert_eq!(after["listen_port"], before["listen_port"]);

    let json = r#"{"max_connec":400,"max_connec_per_torrent":80,"max_uploads":12,"connection_speed":50,"socket_send_buffer_size":1048576,"enable_multi_connections_from_same_ip":true,"bittorrent_protocol":0,"webtorrent_stun_server":"stun.example:3478","dht_bootstrap_nodes":" router.example:6881 ","ip_filter_enabled":true,"ip_filter_path":"/var/lib/weaver/level1.p2p","stop_tracker_timeout":0}"#;
    assert_eq!(rig.set_preferences(json).await, StatusCode::OK);
    let after = rig.get("/api/v2/app/preferences").await.json();
    assert_eq!(
        [
            &after["max_connec"],
            &after["max_connec_per_torrent"],
            &after["max_uploads"],
            &after["connection_speed"],
            &after["stop_tracker_timeout"],
            &after["bittorrent_protocol"],
        ],
        [
            &json!(400),
            &json!(80),
            &json!(12),
            &json!(50),
            &json!(0),
            &json!(0)
        ]
    );
    assert_eq!(after["enable_multi_connections_from_same_ip"], true);
    assert_eq!(after["socket_send_buffer_size"], 1_048_576);
    assert_eq!(after["dht_bootstrap_nodes"], "router.example:6881");
    assert_eq!(after["webtorrent_stun_server"], "stun.example:3478");
    assert_eq!(after["ip_filter_enabled"], true);
    assert_eq!(after["ip_filter_path"], "/var/lib/weaver/level1.p2p");
    let saved = rig.config.read().await.torrent.clone();
    assert_eq!(
        saved.transports,
        weaver_server_core::settings::PeerTransports::default()
    );

    // qBittorrent's 0, 1 and 2 set both, TCP alone and uTP alone, and read
    // back as set. The preferred transports have no field there and are
    // kept as they were through the round trip; the dials use the one left
    // on meanwhile.
    {
        use weaver_server_core::settings::{PeerTransport, PeerTransports};
        let transports = |tcp, utp, downloading, seeding| PeerTransports {
            tcp,
            utp,
            prefer_downloading: downloading,
            prefer_seeding: seeding,
        };
        let (tcp, utp) = (PeerTransport::Tcp, PeerTransport::Utp);
        let before = rig.config.read().await.torrent.transports;
        assert_eq!(before, transports(true, true, tcp, utp));
        for (protocol, expected, effective) in [
            (2, transports(false, true, tcp, utp), (utp, utp)),
            (0, transports(true, true, tcp, utp), (tcp, utp)),
            (1, transports(true, false, tcp, utp), (tcp, tcp)),
            (0, transports(true, true, tcp, utp), (tcp, utp)),
        ] {
            assert_eq!(
                rig.set_preferences(&format!(r#"{{"bittorrent_protocol":{protocol}}}"#))
                    .await,
                StatusCode::OK
            );
            let after = rig.get("/api/v2/app/preferences").await.json();
            assert_eq!(after["bittorrent_protocol"], protocol);
            let saved = rig.config.read().await.torrent.transports;
            assert_eq!(saved, expected);
            let used = saved.effective();
            assert_eq!((used.prefer_downloading, used.prefer_seeding), effective);
        }
        assert_eq!(rig.config.read().await.torrent.transports, before);
        assert_ne!(
            rig.set_preferences(r#"{"bittorrent_protocol":3}"#).await,
            StatusCode::OK
        );
        assert_eq!(rig.config.read().await.torrent.transports, before);
    }

    // Zero or less is no limit for active downloads, connections and upload
    // slots, and a negative stop tracker timeout is none.
    for downloads in [0, -1] {
        rig.config.write().await.torrent.max_active_downloads =
            TorrentLimit::Count(std::num::NonZeroU32::new(2).unwrap());
        let json = format!(
            r#"{{"max_active_downloads":{downloads},"max_connec":-1,"max_uploads":0,"stop_tracker_timeout":-1}}"#
        );
        assert_eq!(rig.set_preferences(&json).await, StatusCode::OK);
        let after = rig.get("/api/v2/app/preferences").await.json();
        assert_eq!(after["max_active_downloads"], -1);
        assert_eq!(after["max_connec"], -1);
        assert_eq!(after["max_uploads"], -1);
        assert_eq!(after["stop_tracker_timeout"], 0);
        let saved = rig.config.read().await.torrent.clone();
        assert_eq!(saved.max_active_downloads, TorrentLimit::Unlimited);
        assert_eq!(saved.connections_limit, TorrentLimit::Unlimited);
        assert_eq!(saved.unchoke_slots_limit, TorrentLimit::Unlimited);
    }
    let saved = rig.config.read().await.torrent.clone();

    for invalid in [
        r#"{"webtorrent_stun_server":42}"#,
        r#"{"webtorrent_stun_server":"stun://host:3478"}"#,
    ] {
        assert_eq!(rig.set_preferences(invalid).await, StatusCode::BAD_REQUEST);
        assert_eq!(rig.config.read().await.torrent, saved);
    }
    assert_eq!(
        rig.set_preferences(r#"{"webtorrent_stun_server":""}"#)
            .await,
        StatusCode::OK
    );
    assert!(rig.config.read().await.torrent.stun_server.is_empty());
    let saved = rig.config.read().await.torrent.clone();

    // Every other count is one at least, and a request with one that is not
    // takes nothing.
    for key in ["max_connec_per_torrent", "connection_speed"] {
        for value in [0, -1] {
            let json = format!(r#"{{"{key}":{value},"dl_limit":4096,"max_uploads":3}}"#);
            assert_eq!(
                rig.set_preferences(&json).await,
                StatusCode::BAD_REQUEST,
                "{json}"
            );
            assert_eq!(rig.config.read().await.torrent, saved, "{json}");
            assert_eq!(
                rig.config.read().await.bandwidth.download_bps,
                Some(1_048_576)
            );
        }
    }

    // The switch and the path are two settings: either is taken alone, in
    // either order, and a switched off filter keeps its path.
    assert_eq!(
        rig.set_preferences(r#"{"ip_filter_enabled":false}"#).await,
        StatusCode::OK
    );
    let off = rig.config.read().await.torrent.clone();
    assert!(!off.blocklist_enabled);
    assert_eq!(off.blocklist.as_deref(), Some("/var/lib/weaver/level1.p2p"));
    let after = rig.get("/api/v2/app/preferences").await.json();
    assert_eq!(after["ip_filter_path"], "/var/lib/weaver/level1.p2p");

    assert_eq!(
        rig.set_preferences(r#"{"ip_filter_path":"/var/lib/weaver/level2.p2p"}"#)
            .await,
        StatusCode::OK
    );
    let path = rig.config.read().await.torrent.clone();
    assert!(!path.blocklist_enabled);
    assert_eq!(
        path.blocklist.as_deref(),
        Some("/var/lib/weaver/level2.p2p")
    );

    assert_eq!(
        rig.set_preferences(r#"{"ip_filter_enabled":true}"#).await,
        StatusCode::OK
    );
    let on = rig.config.read().await.torrent.clone();
    assert!(on.blocklist_enabled);
    assert_eq!(on.blocklist.as_deref(), Some("/var/lib/weaver/level2.p2p"));

    // The banned addresses are one a line, blank lines skipped, kept in one
    // form and sorted (`SessionImpl::setBannedIPs`); an entry that names no
    // address refuses the request.
    let json = r#"{"banned_IPs":"192.0.2.7\n\n10.0.0.0/24\n","ip_filter_trackers":true,"block_peers_on_privileged_ports":true}"#;
    assert_eq!(rig.set_preferences(json).await, StatusCode::OK);
    let after = rig.get("/api/v2/app/preferences").await.json();
    assert_eq!(after["banned_IPs"], "10.0.0.0 - 10.0.0.255\n192.0.2.7");
    assert_eq!(after["ip_filter_trackers"], true);
    assert_eq!(after["block_peers_on_privileged_ports"], true);
    let banned = rig.config.read().await.torrent.clone();
    assert!(banned.filter_trackers && banned.block_privileged_ports);
    assert_eq!(rig.db.load_config().unwrap().torrent, banned);
    let json = r#"{"banned_IPs":"192.0.2.8\nlists.example"}"#;
    assert_eq!(rig.set_preferences(json).await, StatusCode::BAD_REQUEST);
    assert_eq!(rig.config.read().await.torrent, banned);

    // A Windows path is a path, not a URL of scheme `c`.
    let json = r#"{"ip_filter_path":"C:\\lists\\level1.p2p"}"#;
    assert_eq!(rig.set_preferences(json).await, StatusCode::OK);
    let windows = rig.config.read().await.torrent.clone();
    assert_eq!(windows.blocklist.as_deref(), Some(r"C:\lists\level1.p2p"));
    assert_eq!(
        windows.blocklist_source(),
        Some(BlocklistSource::File(r"C:\lists\level1.p2p".into()))
    );

    let path = rig.get("/api/v2/app/defaultSavePath").await;
    assert_eq!(path.body, rig.config.read().await.complete_dir());
    let build = rig.get("/api/v2/app/buildInfo").await.json();
    assert_eq!(build["bitness"], 64);
}

fn url_encode(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_' => (byte as char).to_string(),
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

// `sync/maindata` answers by response id as qBittorrent's `SyncController`
// does: whole while the client's id is unknown, else only what changed since
// the state that id stands for, each client by its own ids.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn maindata_sends_changes_from_the_id_the_client_holds() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let first = rig.get("/api/v2/sync/maindata").await.json();
    assert_eq!(first["rid"], 1);
    assert_eq!(first["full_update"], true);
    let torrents = first["torrents"].as_object().unwrap();
    assert_eq!(torrents.len(), 1);
    let (hash, torrent) = torrents.iter().next().unwrap();
    let hash = hash.clone();
    assert_eq!(hash.len(), 40);
    assert_eq!(torrent["name"], "one.mkv");
    assert_eq!(torrent["force_start"], false);
    assert!(torrent.get("hash").is_none());
    assert_eq!(first["server_state"]["connection_status"], "connected");
    // No tags: an empty key is left out.
    assert!(first.get("tags").is_none());

    // Sending the id back: only the torrent's changed keys.
    rig.post(
        "/api/v2/torrents/setForceStart",
        &format!("hashes={hash}&value=true"),
    )
    .await;
    let second = rig.get("/api/v2/sync/maindata?rid=1").await.json();
    assert_eq!(second["rid"], 2);
    assert!(second.get("full_update").is_none(), "{second}");
    let changed = &second["torrents"][&hash];
    assert_eq!(changed["force_start"], true);
    assert!(changed.get("name").is_none(), "{changed}");
    assert!(second["server_state"].get("connection_status").is_none());

    // The same id again, as after a lost response: the changes since the
    // state it stands for, again.
    let again = rig.get("/api/v2/sync/maindata?rid=1").await.json();
    assert_eq!(again["rid"], 3);
    assert!(again.get("full_update").is_none());
    assert_eq!(again["torrents"][&hash]["force_start"], true);

    // Another client holds nothing, whatever id it sends.
    let other = rig
        .send(
            Request::get("/api/v2/sync/maindata?rid=3")
                .header("x-api-key", READER)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .json();
    assert_eq!(other["rid"], 1);
    assert_eq!(other["full_update"], true);

    // An id the client was never sent: whole.
    let unknown = rig.get("/api/v2/sync/maindata?rid=999").await.json();
    assert_eq!(unknown["rid"], 4);
    assert_eq!(unknown["full_update"], true);
    assert_eq!(unknown["torrents"][&hash]["name"], "one.mkv");

    // A removed torrent: its hash under `torrents_removed`.
    let removed = rig
        .post(
            "/api/v2/torrents/delete",
            &format!("hashes={hash}&deleteFiles=false"),
        )
        .await;
    assert_eq!(removed.status, StatusCode::OK);
    let gone = rig.get("/api/v2/sync/maindata?rid=4").await.json();
    assert_eq!(gone["rid"], 5);
    assert!(gone.get("full_update").is_none());
    assert_eq!(gone["torrents_removed"], json!([hash]));
    assert!(gone.get("torrents").is_none());

    // A fresh request starts over whole.
    let fresh = rig.get("/api/v2/sync/maindata").await.json();
    assert_eq!(fresh["full_update"], true);
    assert!(fresh.get("torrents").is_none());

    let transfer = rig.get("/api/v2/transfer/info").await.json();
    assert_eq!(transfer["dl_info_speed"], 0);
    assert_eq!(transfer["dl_rate_limit"], 0);
}

// A `sync/maindata` poll builds a torrent's row only when its view moved:
// none for a poll where no view moved, and one, sending that torrent's
// changed key, after one torrent changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn maindata_builds_only_the_rows_whose_view_moved() {
    let rig = rig().await;
    for index in 0..50 {
        rig.add_file(&metainfo(&format!("{index}.mkv"), 3000, false), &[])
            .await;
    }
    let rows = || rig.context.inner.maindata_rows.load(Ordering::Relaxed);
    let first = rig.get("/api/v2/sync/maindata").await.json();
    assert_eq!(first["torrents"].as_object().unwrap().len(), 50);
    assert_eq!(rows(), 50);
    // Each poll sends the id it was given back, until one finds no view moved.
    let mut rid = first["rid"].as_u64().unwrap();
    loop {
        let mark = rows();
        let poll = rig
            .get(&format!("/api/v2/sync/maindata?rid={rid}"))
            .await
            .json();
        assert!(poll.get("full_update").is_none(), "{poll}");
        rid = poll["rid"].as_u64().unwrap();
        if rows() == mark {
            break;
        }
    }
    let mark = rows();
    let quiet = rig
        .get(&format!("/api/v2/sync/maindata?rid={rid}"))
        .await
        .json();
    rid = quiet["rid"].as_u64().unwrap();
    assert_eq!(rows(), mark);

    let hash = first["torrents"]
        .as_object()
        .unwrap()
        .iter()
        .find(|(_, torrent)| torrent["name"] == "7.mkv")
        .map(|(hash, _)| hash.clone())
        .unwrap();
    rig.post(
        "/api/v2/torrents/setForceStart",
        &format!("hashes={hash}&value=true"),
    )
    .await;
    let moved = rig
        .get(&format!("/api/v2/sync/maindata?rid={rid}"))
        .await
        .json();
    assert_eq!(rows(), mark + 1);
    assert_eq!(moved["torrents"][&hash]["force_start"], true, "{moved}");
    assert!(moved["torrents"][&hash].get("name").is_none(), "{moved}");
}

// qBittorrent `SyncController` sends a torrent whose `super_seeding` changed
// in the next incremental answer, with that key, and no other torrent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn maindata_sends_a_super_seeding_change_for_that_torrent_alone() {
    let rig = rig().await;
    for index in 0..3 {
        rig.add_file(&metainfo(&format!("{index}.mkv"), 3000, false), &[])
            .await;
    }
    let rows = || rig.context.inner.maindata_rows.load(Ordering::Relaxed);
    let first = rig.get("/api/v2/sync/maindata").await.json();
    assert_eq!(first["torrents"].as_object().unwrap().len(), 3);
    // Polled until one finds no view moved.
    let mut rid = first["rid"].as_u64().unwrap();
    loop {
        let mark = rows();
        let poll = rig
            .get(&format!("/api/v2/sync/maindata?rid={rid}"))
            .await
            .json();
        rid = poll["rid"].as_u64().unwrap();
        if rows() == mark {
            break;
        }
    }

    let hash = first["torrents"]
        .as_object()
        .unwrap()
        .iter()
        .find(|(_, torrent)| torrent["name"] == "1.mkv")
        .map(|(hash, _)| hash.clone())
        .unwrap();
    assert_eq!(first["torrents"][&hash]["super_seeding"], false);
    let set = rig
        .post(
            "/api/v2/torrents/setSuperSeeding",
            &format!("hashes={hash}&value=true"),
        )
        .await;
    assert_eq!(set.status, StatusCode::OK);
    let moved = rig
        .get(&format!("/api/v2/sync/maindata?rid={rid}"))
        .await
        .json();
    let torrents = moved["torrents"].as_object().unwrap();
    assert_eq!(torrents.keys().collect::<Vec<_>>(), [&hash], "{moved}");
    assert_eq!(torrents[&hash]["super_seeding"], true, "{moved}");
}

// A login session is a `sync/maindata` client of its own: its ids run apart
// from those of the API key it was issued for, and logging out forgets its
// state, so the next session starts whole from id 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_login_session_keeps_its_own_maindata_ids_until_logout() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let sid_of = |reply: Reply| {
        let cookie = reply.cookie.unwrap();
        cookie.split(';').next().unwrap().to_owned()
    };
    let sid = sid_of(rig.send(login(ADMIN)).await);
    let with = |sid: &str, path: &str| {
        Request::get(path)
            .header(header::COOKIE, sid)
            .body(Body::empty())
            .unwrap()
    };
    let first = rig.send(with(&sid, "/api/v2/sync/maindata")).await.json();
    assert_eq!(
        (first["rid"].clone(), first["full_update"].clone()),
        (json!(1), json!(true))
    );
    let second = rig
        .send(with(&sid, "/api/v2/sync/maindata?rid=1"))
        .await
        .json();
    assert_eq!(second["rid"], 2);
    assert!(second.get("full_update").is_none(), "{second}");

    // The key it was issued for starts whole at 1, and leaves the session's
    // ids where they were.
    let by_key = rig.get("/api/v2/sync/maindata?rid=2").await.json();
    assert_eq!(
        (by_key["rid"].clone(), by_key["full_update"].clone()),
        (json!(1), json!(true))
    );
    let third = rig
        .send(with(&sid, "/api/v2/sync/maindata?rid=2"))
        .await
        .json();
    assert_eq!(third["rid"], 3);
    assert!(third.get("full_update").is_none(), "{third}");

    let session = SyncClient::Session(sid.trim_start_matches("SID=").to_owned());
    assert!(rig.context.sync().holds(&session));
    let mut logout = with(&sid, "/api/v2/auth/logout");
    *logout.method_mut() = Method::POST;
    rig.send(logout).await;
    assert!(!rig.context.sync().holds(&session));

    let fresh = sid_of(rig.send(login(ADMIN)).await);
    let next = rig
        .send(with(&fresh, "/api/v2/sync/maindata?rid=3"))
        .await
        .json();
    assert_eq!(
        (next["rid"].clone(), next["full_update"].clone()),
        (json!(1), json!(true))
    );
}

// A torrent's limit set and then cleared: the change carries the key with
// qBittorrent's reading of no limit, 0 (`serialize_torrent.cpp`, from
// `TorrentImpl::cleanLimitValue`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn maindata_sends_a_cleared_limit_as_no_limit() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let first = rig.get("/api/v2/sync/maindata").await.json();
    let hash = first["torrents"]
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    assert_eq!(first["torrents"][&hash]["up_limit"], 0);
    rig.post(
        "/api/v2/torrents/setUploadLimit",
        &format!("hashes={hash}&limit=65536"),
    )
    .await;
    let set = rig.get("/api/v2/sync/maindata?rid=1").await.json();
    assert_eq!(set["torrents"][&hash]["up_limit"], 65_536, "{set}");
    rig.post(
        "/api/v2/torrents/setUploadLimit",
        &format!("hashes={hash}&limit=0"),
    )
    .await;
    let cleared = rig.get("/api/v2/sync/maindata?rid=2").await.json();
    assert_eq!(cleared["torrents"][&hash]["up_limit"], 0, "{cleared}");
}

// A client on changes keeps a field it is not sent, so a limit closed or
// opened again is sent as everything: the closed limit's key is absent, the
// opened one's is back. A limit moved between two numbers stays a change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_limit_closed_or_opened_sends_the_whole_state() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let torrents = rig.context.inner.torrents.as_ref().unwrap();
    let job_id = torrents.torrents(None).await[0].job_id;
    let first = rig.get("/api/v2/sync/maindata").await.json();
    let hash = first["torrents"]
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    let next = |answer: &Value| answer["rid"].as_u64().unwrap();
    let mut rid = next(&first);
    let mut limit = async |bps: u64| {
        torrents
            .set_rate_limits(job_id, Some(Some(bps)), None)
            .await
            .unwrap();
        let answer = rig
            .get(&format!("/api/v2/sync/maindata?rid={rid}"))
            .await
            .json();
        rid = next(&answer);
        answer
    };

    let set = limit(500_000).await;
    assert!(set.get("full_update").is_none(), "{set}");
    assert_eq!(set["torrents"][&hash]["up_limit"], 500_000, "{set}");

    let closed = limit(0).await;
    assert_eq!(closed["full_update"], true, "{closed}");
    assert!(
        closed["torrents"][&hash].get("up_limit").is_none(),
        "{closed}"
    );
    assert_eq!(closed["torrents"][&hash]["dl_limit"], 0, "{closed}");

    let opened = limit(65_536).await;
    assert_eq!(opened["full_update"], true, "{opened}");
    assert_eq!(opened["torrents"][&hash]["up_limit"], 65_536, "{opened}");

    let moved = limit(100_000).await;
    assert!(moved.get("full_update").is_none(), "{moved}");
    assert_eq!(moved["torrents"][&hash]["up_limit"], 100_000, "{moved}");
}

#[tokio::test]
async fn without_a_torrent_client_the_lists_are_empty_and_adds_conflict() {
    // A server that has torrents whose client did not start: the settings
    // say on, the facade is mounted, and no client was built.
    let rig = rig_with(false).await;
    assert!(rig.config.read().await.torrent.enabled);
    assert!(rig.torrents().await.is_empty());
    let added = rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    assert_eq!(added.status, StatusCode::CONFLICT);
    assert_eq!(added.body, "torrents are not enabled");
    assert_eq!(
        rig.post("/api/v2/torrents/stop", "hashes=all").await.status,
        StatusCode::OK
    );
}

// A server without torrents mounts no facade: every `/api/v2` request is
// answered as one to an unknown path, so no client logs in, passes its
// connection test or adds, and nothing is written.
#[tokio::test]
async fn a_server_without_torrents_mounts_no_facade_and_writes_nothing() {
    let mut rig = rig_with(false).await;
    rig.app = build_torrent_facade_routes(TorrentAvailability::UNAVAILABLE, rig.context.clone())
        .layer(Extension(LoginRateLimiter::default()));
    let unknown = rig.get("/no/such/path").await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
    let before = rig.config.read().await.clone();
    let holds = rig.context.inner.handle.state().holds();

    for path in ["/api/v2/app/version", "/api/v2/torrents/info"] {
        let reply = rig.get(path).await;
        assert_eq!(
            (reply.status, reply.body.as_str()),
            (unknown.status, unknown.body.as_str()),
            "{path}"
        );
    }
    let login = rig
        .send(
            Request::post("/api/v2/auth/login")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::from("username=admin&password=secret"))
                .unwrap(),
        )
        .await;
    assert_eq!(login.status, unknown.status);
    assert_eq!(login.cookie, None);
    let added = rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    assert_eq!(
        (added.status, added.body.as_str()),
        (unknown.status, unknown.body.as_str())
    );
    // What the mounted facade would write: a setting, the hold, a category.
    assert_eq!(
        rig.set_preferences(r#"{"listen_port":51413,"max_connec":7}"#)
            .await,
        unknown.status
    );
    for (path, form) in [
        ("/api/v2/torrents/stop", "hashes=all"),
        ("/api/v2/torrents/createCategory", "category=tv"),
    ] {
        assert_eq!(rig.post(path, form).await.status, unknown.status, "{path}");
    }
    let after = rig.config.read().await.clone();
    assert_eq!(after.torrent, before.torrent);
    assert_eq!(after.categories.len(), before.categories.len());
    assert!(rig.db.list_categories().unwrap().is_empty());
    assert_eq!(rig.context.inner.handle.state().holds(), holds);
}

// A body that counts every read of it.
struct Counted(Arc<AtomicUsize>);

impl tokio::io::AsyncRead for Counted {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        _: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        std::task::Poll::Ready(Ok(()))
    }
}

fn counted_add(reads: &Arc<AtomicUsize>, key: Option<&str>) -> Request<Body> {
    let mut request = Request::post("/api/v2/torrents/add")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
    if let Some(key) = key {
        request = request.header("x-api-key", key);
    }
    request
        .body(Body::from_stream(tokio_util::io::ReaderStream::new(
            Counted(Arc::clone(reads)),
        )))
        .unwrap()
}

#[tokio::test]
async fn a_caller_is_refused_before_its_body_is_read() {
    let rig = rig().await;
    let reads = Arc::new(AtomicUsize::new(0));
    for key in [None, Some(READER)] {
        let refused = rig.send(counted_add(&reads, key)).await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN, "{key:?}");
    }
    assert_eq!(reads.load(Ordering::SeqCst), 0);

    let read = rig.send(counted_add(&reads, Some(ADMIN))).await;
    assert_eq!(read.status, StatusCode::BAD_REQUEST);
    assert!(reads.load(Ordering::SeqCst) > 0);
}

fn login(password: &str) -> Request<Body> {
    Request::post("/api/v2/auth/login")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(format!("username=any&password={password}")))
        .unwrap()
}

fn version_with(cookie: &str, key: Option<&str>) -> Request<Body> {
    let mut request = Request::get("/api/v2/app/webapiVersion").header(header::COOKIE, cookie);
    if let Some(key) = key {
        request = request.header("x-api-key", key);
    }
    request.body(Body::empty()).unwrap()
}

#[tokio::test]
async fn a_session_keeps_no_key_and_an_unknown_cookie_falls_through() {
    let mut security = RuntimeSecurityConfig::default();
    security.secure_cookies = true;
    let rig = rig_from(true, security, scheduler()).await;
    let cookie = rig.send(login(ADMIN)).await.cookie.unwrap();
    assert!(cookie.contains("; Secure"), "{cookie}");
    let sid = cookie.split(';').next().unwrap().to_owned();
    let stored: Vec<[u8; 32]> = rig
        .context
        .sessions()
        .keys
        .values()
        .map(|(_, key_hash)| *key_hash)
        .collect();
    assert_eq!(stored, vec![hash_api_key(ADMIN)]);

    let unknown = rig.send(version_with("SID=unknown", Some(READER))).await;
    assert_eq!(unknown.status, StatusCode::OK);
    let alone = rig.send(version_with("SID=unknown", None)).await;
    assert_eq!(alone.status, StatusCode::FORBIDDEN);

    assert_eq!(
        rig.send(version_with(&sid, None)).await.status,
        StatusCode::OK
    );
    rig.keys.remove_by_id(1);
    let revoked = rig.send(version_with(&sid, None)).await;
    assert_eq!(revoked.status, StatusCode::FORBIDDEN);
    assert!(rig.context.sessions().keys.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn share_limits_are_set_on_add_and_after() {
    let rig = rig().await;
    rig.add_file(
        &metainfo("one.mkv", 3000, false),
        &[("ratioLimit", "2"), ("seedingTimeLimit", "60")],
    )
    .await;
    let torrent = &rig.torrents().await[0];
    assert_eq!(torrent["ratio_limit"], 2.0);
    assert_eq!(torrent["seeding_time_limit"], 60);
    // Not given, so inherited.
    assert_eq!(torrent["inactive_seeding_time_limit"], -2);
    let hash = torrent["hash"].as_str().unwrap().to_owned();
    let limits = |form: &str| format!("hashes={hash}&{form}");

    let inherit = rig
        .post(
            "/api/v2/torrents/setShareLimits",
            &limits("ratioLimit=-2&seedingTimeLimit=-2&inactiveSeedingTimeLimit=-2"),
        )
        .await;
    assert_eq!(inherit.status, StatusCode::OK);
    assert_eq!(rig.torrents().await[0]["ratio_limit"], -2);

    // No goal where none is inherited.
    rig.post(
        "/api/v2/torrents/setShareLimits",
        &limits("ratioLimit=-1&seedingTimeLimit=30&inactiveSeedingTimeLimit=-2"),
    )
    .await;
    let torrent = &rig.torrents().await[0];
    assert_eq!(torrent["ratio_limit"], -1);
    assert_eq!(torrent["seeding_time_limit"], 30);

    rig.config.write().await.seeding = Some(
        SeedingPolicy {
            ratio_goal: Leaf::Set(1.0),
            seed_time_goal_minutes: Leaf::Set(90),
            inactive_goal_minutes: Leaf::Set(45),
            ..SeedingPolicy::default()
        }
        .at_global(),
    );
    // The torrents learn of the setting the way the server hands it on.
    let settings = TorrentSettings::of(&*rig.config.read().await);
    rig.context
        .inner
        .torrents
        .as_ref()
        .unwrap()
        .set_settings(settings)
        .await;
    // `-1` drops the goal the level above sets, on every limit; `-2` takes
    // it.
    let dropped = rig
        .post(
            "/api/v2/torrents/setShareLimits",
            &limits("ratioLimit=-1&seedingTimeLimit=-1&inactiveSeedingTimeLimit=-1"),
        )
        .await;
    assert_eq!(dropped.status, StatusCode::OK);
    let torrent = &rig.torrents().await[0];
    for (own, in_force) in [
        ("ratio_limit", "max_ratio"),
        ("seeding_time_limit", "max_seeding_time"),
        ("inactive_seeding_time_limit", "max_inactive_seeding_time"),
    ] {
        assert_eq!(torrent[own], -1, "{own}");
        assert_eq!(torrent[in_force], -1, "{in_force}");
    }
    rig.post(
        "/api/v2/torrents/setShareLimits",
        &limits("ratioLimit=-2&seedingTimeLimit=-2&inactiveSeedingTimeLimit=-2"),
    )
    .await;
    let torrent = &rig.torrents().await[0];
    assert_eq!(
        [
            &torrent["ratio_limit"],
            &torrent["seeding_time_limit"],
            &torrent["inactive_seeding_time_limit"],
        ],
        [&json!(-2), &json!(-2), &json!(-2)]
    );
    assert_eq!(
        [
            &torrent["max_ratio"],
            &torrent["max_seeding_time"],
            &torrent["max_inactive_seeding_time"],
        ],
        [&json!(1.0), &json!(90), &json!(45)]
    );
    // Any other negative limit is none (qBittorrent
    // `TorrentImpl::setShareLimits`, torrentimpl.cpp:1065-1073).
    let below = rig
        .post(
            "/api/v2/torrents/setShareLimits",
            &limits("ratioLimit=-3&seedingTimeLimit=-7&inactiveSeedingTimeLimit=-2"),
        )
        .await;
    assert_eq!(below.status, StatusCode::OK);
    let torrent = &rig.torrents().await[0];
    assert_eq!(
        [
            &torrent["ratio_limit"],
            &torrent["seeding_time_limit"],
            &torrent["max_ratio"],
            &torrent["max_seeding_time"],
        ],
        [&json!(-1), &json!(-1), &json!(-1), &json!(-1)]
    );
}

// Share limits cleared to the client's "use global" leave the torrent no
// terms of its own: it seeds to the global goal, mode and action, never
// with no goal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cleared_share_limits_inherit_the_global_policy() {
    use weaver_server_core::settings::{Level, SeedingAction};

    let rig = rig().await;
    let global = SeedingPolicy {
        ratio_goal: Leaf::Set(1.0),
        mode: Leaf::Set(SeedingGoalMode::All),
        action: Leaf::Set(SeedingAction::Remove),
        ..SeedingPolicy::default()
    }
    .at_global();
    rig.config.write().await.seeding = Some(global);
    let torrents = rig.context.inner.torrents.as_ref().unwrap();
    torrents
        .set_settings(TorrentSettings::of(&*rig.config.read().await))
        .await;
    rig.add_file(
        &metainfo("one.mkv", 3000, false),
        &[("ratioLimit", "2"), ("shareLimitAction", "Stop")],
    )
    .await;
    let view = torrents.torrents(None).await.remove(0);
    assert_eq!(view.seeding_levels.ratio_goal, Level::Torrent);
    assert_eq!(view.seeding_levels.action, Level::Torrent);
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();

    let cleared = rig
        .post(
            "/api/v2/torrents/setShareLimits",
            &format!(
                "hashes={hash}&ratioLimit=-2&seedingTimeLimit=-2&inactiveSeedingTimeLimit=-2\
                 &shareLimitsMode=Default&shareLimitAction=Default"
            ),
        )
        .await;
    assert_eq!(cleared.status, StatusCode::OK);
    let view = torrents.torrents(None).await.remove(0);
    assert_eq!(view.seeding_override, None);
    assert_eq!(view.seeding_levels.ratio_goal, Level::Global);
    assert_eq!(view.seeding_levels.action, Level::Global);
    assert_eq!(
        view.seeding_policy,
        Seeding {
            ratio_goal: Some(1.0),
            mode: SeedingGoalMode::All,
            action: SeedingAction::Remove,
            ..Seeding::default()
        }
    );
    assert_eq!(rig.torrents().await[0]["ratio_limit"], -2);
}

// qBittorrent's `EnableSuperSeeding` share action is a torrent's own, read
// back in qBittorrent's spelling; set as the global action, the preferences
// read it as 2.
#[tokio::test]
async fn the_super_seed_share_action_is_set_and_read_back() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let set = rig
        .post(
            "/api/v2/torrents/setShareLimits",
            &format!(
                "hashes={hash}&ratioLimit=2&seedingTimeLimit=-2&inactiveSeedingTimeLimit=-2\
                 &shareLimitAction=EnableSuperSeeding"
            ),
        )
        .await;
    assert_eq!(set.status, StatusCode::OK, "{}", set.body);
    let torrents = rig.context.inner.torrents.as_ref().unwrap();
    let view = torrents.torrents(None).await.remove(0);
    assert_eq!(view.seeding_policy.action, SeedingAction::SuperSeed);
    assert_eq!(view.seeding_levels.action, Level::Torrent);
    assert_eq!(
        rig.torrents().await[0]["share_limit_action"],
        "EnableSuperSeeding"
    );

    rig.config.write().await.seeding = Some(
        SeedingPolicy {
            action: Leaf::Set(SeedingAction::SuperSeed),
            ..SeedingPolicy::default()
        }
        .at_global(),
    );
    let preferences = rig.get("/api/v2/app/preferences").await.json();
    assert_eq!(preferences["max_ratio_act"], 2);
}

// Each limit is set alone and read back as the client reads it: 0 and any
// negative number are no limit, which the list and the map read as 0 and
// the properties as -1; a hash no torrent has reads -1.
#[tokio::test]
async fn a_torrents_rate_limits_are_set_and_read_back() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    rig.add_file(&metainfo("two.mkv", 3000, false), &[]).await;
    let mut hashes: Vec<String> = rig
        .torrents()
        .await
        .iter()
        .map(|torrent| torrent["hash"].as_str().unwrap().to_owned())
        .collect();
    hashes.sort();
    let (one, two) = (hashes[0].clone(), hashes[1].clone());
    let row =
        |rows: Vec<Value>, hash: &str| rows.into_iter().find(|row| row["hash"] == hash).unwrap();
    let missing = "cd".repeat(20);

    let first = row(rig.torrents().await, &one);
    assert_eq!(
        (first["up_limit"].clone(), first["dl_limit"].clone()),
        (json!(0), json!(0))
    );

    let set = rig
        .post(
            "/api/v2/torrents/setUploadLimit",
            &format!("hashes={one}&limit=65536"),
        )
        .await;
    assert_eq!(set.status, StatusCode::OK);
    rig.post(
        "/api/v2/torrents/setDownloadLimit",
        &format!("hashes={one}|{two}&limit=1048576"),
    )
    .await;
    let first = row(rig.torrents().await, &one);
    assert_eq!(first["up_limit"], 65_536);
    assert_eq!(first["dl_limit"], 1_048_576);
    let second = row(rig.torrents().await, &two);
    assert_eq!(second["up_limit"], 0);
    assert_eq!(second["dl_limit"], 1_048_576);

    // The map is keyed by each hash as it was sent.
    let upper = one.to_ascii_uppercase();
    let upload = rig
        .post(
            "/api/v2/torrents/uploadLimit",
            &format!("hashes={upper}|{two}|{missing}"),
        )
        .await
        .json();
    assert_eq!(
        upload,
        json!({ (&upper): 65_536, (&two): 0, (&missing): -1 })
    );
    let download = rig
        .post("/api/v2/torrents/downloadLimit", "hashes=all")
        .await
        .json();
    assert_eq!(download, json!({ (&one): 1_048_576, (&two): 1_048_576 }));

    let properties = rig
        .get(&format!("/api/v2/torrents/properties?hash={two}"))
        .await
        .json();
    assert_eq!(properties["up_limit"], -1);
    assert_eq!(properties["dl_limit"], 1_048_576);

    // 0 and -1 are both no limit, and `all` reaches every torrent.
    rig.post("/api/v2/torrents/setDownloadLimit", "hashes=all&limit=0")
        .await;
    rig.post(
        "/api/v2/torrents/setUploadLimit",
        &format!("hashes={one}&limit=-1"),
    )
    .await;
    let all = rig
        .post("/api/v2/torrents/downloadLimit", "hashes=all")
        .await
        .json();
    assert_eq!(all, json!({ (&one): 0, (&two): 0 }));
    let properties = rig
        .get(&format!("/api/v2/torrents/properties?hash={one}"))
        .await
        .json();
    assert_eq!(
        (
            properties["up_limit"].clone(),
            properties["dl_limit"].clone()
        ),
        (json!(-1), json!(-1))
    );

    let invalid = rig
        .post(
            "/api/v2/torrents/setUploadLimit",
            &format!("hashes={one}&limit=fast"),
        )
        .await;
    assert_eq!(invalid.status, StatusCode::BAD_REQUEST);
}

// An add's upLimit and dlLimit are the added torrent's own limits from the
// start, kept on its row; 0 and any negative number are no limit, and a
// limit that is not a number refuses the add.
#[tokio::test]
async fn an_adds_rate_limits_are_the_torrents_own() {
    let rig = rig().await;
    let added = rig
        .add_file(
            &metainfo("one.mkv", 3000, false),
            &[("upLimit", "65536"), ("dlLimit", "1048576")],
        )
        .await;
    assert_eq!(added.status, StatusCode::OK);
    rig.add_file(
        &metainfo("two.mkv", 3000, false),
        &[("upLimit", "0"), ("dlLimit", "-1")],
    )
    .await;
    let refused = rig
        .add_file(&metainfo("three.mkv", 3000, false), &[("upLimit", "fast")])
        .await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);

    let rows = rig.torrents().await;
    assert_eq!(rows.len(), 2);
    let limits = |name: &str| {
        let row = rows.iter().find(|row| row["name"] == name).unwrap();
        (row["up_limit"].clone(), row["dl_limit"].clone())
    };
    assert_eq!(limits("one.mkv"), (json!(65_536), json!(1_048_576)));
    assert_eq!(limits("two.mkv"), (json!(0), json!(0)));

    let torrents = rig.context.inner.torrents.as_ref().unwrap();
    let stored: Vec<_> = torrents
        .torrents(None)
        .await
        .iter()
        .map(|view| {
            let record = rig
                .context
                .inner
                .db
                .get_torrent(view.job_id)
                .unwrap()
                .unwrap();
            (
                view.name.clone(),
                record.upload_limit,
                record.download_limit,
            )
        })
        .collect();
    assert!(stored.contains(&("one.mkv".into(), Some(65_536), Some(1_048_576))));
    assert!(stored.contains(&("two.mkv".into(), None, None)));
}

// A torrent held closed has no reading the client knows: its field and its
// entry are left out, never read as no limit.
#[tokio::test]
async fn a_closed_torrent_limit_is_never_read_as_no_limit() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let torrents = rig.context.inner.torrents.as_ref().unwrap();
    let job_id = torrents.torrents(None).await[0].job_id;
    torrents
        .set_rate_limits(job_id, Some(Some(0)), None)
        .await
        .unwrap();
    let row = &rig.torrents().await[0];
    assert!(row.get("up_limit").is_none());
    assert_eq!(row["dl_limit"], 0);
    let hash = row["hash"].as_str().unwrap().to_owned();
    let upload = rig
        .post("/api/v2/torrents/uploadLimit", &format!("hashes={hash}"))
        .await
        .json();
    assert_eq!(upload, json!({}));
    let properties = rig
        .get(&format!("/api/v2/torrents/properties?hash={hash}"))
        .await
        .json();
    assert!(properties.get("up_limit").is_none());
    assert_eq!(properties["dl_limit"], -1);
}

// The per-hash limit map is keyed by each hash as sent, mixed case and
// padding matched, a duplicate kept once, -1 for a missing hash, and a
// closed limit left out.
#[test]
fn the_limit_map_is_keyed_by_each_hash_as_sent() {
    let views: Vec<TorrentView> = (0..300u32)
        .map(|n| {
            let mut view = view(TorrentState::Queued);
            view.job_id = JobId(u64::from(n) + 1);
            view.infohash = format!("{n:040X}");
            view.upload_limit = match n % 3 {
                0 => None,
                1 => Some(0),
                _ => Some(u64::from(n) * 1024),
            };
            view
        })
        .collect();
    let reading = |view: &TorrentView| client_limit(view.upload_limit, 0);
    let mut sent: Vec<String> = (0..300u32)
        .flat_map(|n| {
            let hash = format!("{n:040X}");
            [hash.to_ascii_lowercase(), format!(" {hash} ")]
        })
        .collect();
    sent.push(format!("{:040X}", 2));
    sent.push(format!("{:040X}", 2));
    sent.push("cd".repeat(20));
    sent.push(String::new());
    let sent = sent.join("|");

    let limits = limits_by_sent_hash(&sent, &views, reading);
    // 600 hashes sent, the 200 with a closed limit left out, the duplicate
    // kept once, and the missing and empty hashes.
    assert_eq!(limits.len(), 402);
    assert_eq!(limits[&format!("{:040x}", 2)], 2048);
    assert_eq!(limits[&format!(" {:040X} ", 2)], 2048);
    assert_eq!(limits[&format!(" {:040X} ", 299)], 299 * 1024);
    assert_eq!(limits[&format!("{:040x}", 299)], 299 * 1024);
    assert_eq!(limits[&"cd".repeat(20)], -1);
    assert_eq!(limits[""], -1);
    assert!(!limits.contains_key(&format!("{:040x}", 1)));
    assert!(!limits.contains_key(&format!(" {:040X} ", 1)));
    assert_eq!(limits[&format!("{:040x}", 3)], 0);
}

// Tags as qBittorrent's `TorrentsController` keeps them: taken on `add`,
// shown joined by ", ", filtered on by `tag` (the empty tag is untagged),
// and changed by the tag actions. A tag put on no torrent is not made.
#[tokio::test]
async fn a_torrent_keeps_the_tags_a_client_gives_it() {
    let rig = rig().await;
    let tagged = rig
        .add_file(
            &metainfo("one.mkv", 3000, false),
            &[("tags", "tv, hd,,a,b")],
        )
        .await;
    assert_eq!(tagged.status, StatusCode::OK);
    rig.add_file(&metainfo("two.mkv", 3000, false), &[]).await;
    let rig = &rig;
    let info = |query: &'static str| async move {
        rig.get(&format!("/api/v2/torrents/info{query}"))
            .await
            .json()
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row["name"].as_str().unwrap().to_owned(),
                    row["tags"].as_str().unwrap().to_owned(),
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        info("?tag=tv").await,
        [("one.mkv".to_owned(), "a, b, hd, tv".to_owned())]
    );
    assert_eq!(info("?tag=").await, [("two.mkv".to_owned(), String::new())]);
    assert!(info("?tag=nope").await.is_empty());
    assert_eq!(
        rig.get("/api/v2/torrents/tags").await.json(),
        json!(["a", "b", "hd", "tv"])
    );

    let one = rig
        .torrents()
        .await
        .into_iter()
        .find(|row| row["name"] == "one.mkv")
        .unwrap();
    let hash = one["hash"].as_str().unwrap().to_owned();
    let two = rig
        .torrents()
        .await
        .into_iter()
        .find(|row| row["name"] == "two.mkv")
        .unwrap();
    let other = two["hash"].as_str().unwrap().to_owned();
    for (action, form) in [
        ("createTags", "tags=kept,".to_owned()),
        ("deleteTags", "tags=a,b".to_owned()),
        ("addTags", format!("hashes={other}&tags=hd")),
        ("removeTags", format!("hashes={hash}&tags=tv")),
        (
            "addTags",
            "hashes=0000000000000000000000000000000000000000&tags=ghost".to_owned(),
        ),
    ] {
        let reply = rig.post(&format!("/api/v2/torrents/{action}"), &form).await;
        assert_eq!(reply.status, StatusCode::OK, "{action}");
    }
    assert_eq!(
        rig.get("/api/v2/torrents/tags").await.json(),
        json!(["hd", "kept", "tv"])
    );
    assert_eq!(
        info("?tag=hd").await,
        [
            ("one.mkv".to_owned(), "hd".to_owned()),
            ("two.mkv".to_owned(), "hd".to_owned())
        ]
    );

    let set = rig
        .post(
            "/api/v2/torrents/setTags",
            &format!("hashes={hash}&tags=new"),
        )
        .await;
    assert!(set.status.is_success(), "{}", set.status);
    let cleared = rig
        .post("/api/v2/torrents/removeTags", &format!("hashes={other}"))
        .await;
    assert_eq!(cleared.status, StatusCode::OK);
    assert_eq!(
        info("").await,
        [
            ("one.mkv".to_owned(), "new".to_owned()),
            ("two.mkv".to_owned(), String::new())
        ]
    );
    let main = rig.get("/api/v2/sync/maindata").await.json();
    assert_eq!(main["tags"], json!(["hd", "kept", "new", "tv"]));
}

#[tokio::test]
async fn the_stub_endpoints_answer_and_a_url_must_be_a_magnet() {
    let rig = rig().await;
    assert_eq!(
        rig.get("/api/v2/log/main").await.json(),
        Value::Array(Vec::new())
    );
    let url = rig
        .post(
            "/api/v2/torrents/add",
            "urls=http%3A%2F%2F127.0.0.1%2Fa.torrent",
        )
        .await;
    assert_eq!(
        (url.status, url.body.as_str()),
        (StatusCode::CONFLICT, "torrent request has no route")
    );
    assert!(rig.torrents().await.is_empty());
    // The offline rig's route is a system leg, which carries DHT.
    let preferences = rig.get("/api/v2/app/preferences").await.json();
    assert_eq!(preferences["dht"], true);
}

#[tokio::test]
async fn a_cap_of_nothing_is_never_read_as_no_limit() {
    let rig = rig().await;
    rig.config.write().await.bandwidth = Bandwidth {
        download_bps: Some(0),
        upload_bps: None,
        split: None,
    };
    rig.context.inner.handle.state().set_bandwidth_split(
        weaver_server_core::bandwidth::SplitState {
            cap: Some(0),
            rates: weaver_server_core::bandwidth::SplitRates {
                usenet: Some(0),
                torrent: Some(0),
            },
            ..Default::default()
        },
    );
    let preferences = rig.get("/api/v2/app/preferences").await.json();
    assert!(preferences.get("dl_limit").is_none());
    assert_eq!(preferences["up_limit"], 0);
    let transfer = rig.get("/api/v2/transfer/info").await.json();
    assert!(transfer.get("dl_rate_limit").is_none());
    assert_eq!(transfer["up_rate_limit"], 0);
}

// The global download limit closed or opened is sent as everything, as a
// torrent's is: the closed limit's key is absent, the opened one's is back,
// and a limit moved between two numbers stays a change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_global_limit_closed_or_opened_sends_the_whole_state() {
    let rig = rig().await;
    let hold_torrents_to = |bps: u64| {
        rig.context.inner.handle.state().set_bandwidth_split(
            weaver_server_core::bandwidth::SplitState {
                cap: Some(bps),
                rates: weaver_server_core::bandwidth::SplitRates {
                    usenet: Some(bps),
                    torrent: Some(bps),
                },
                ..Default::default()
            },
        );
    };
    hold_torrents_to(5_000_000);
    let first = rig.get("/api/v2/sync/maindata").await.json();
    assert_eq!(first["server_state"]["dl_rate_limit"], 5_000_000, "{first}");
    let mut rid = first["rid"].as_u64().unwrap();
    let mut poll = async |bps: u64| {
        hold_torrents_to(bps);
        let answer = rig
            .get(&format!("/api/v2/sync/maindata?rid={rid}"))
            .await
            .json();
        rid = answer["rid"].as_u64().unwrap();
        answer
    };

    let closed = poll(0).await;
    assert_eq!(closed["full_update"], true, "{closed}");
    assert!(
        closed["server_state"].get("dl_rate_limit").is_none(),
        "{closed}"
    );

    let opened = poll(65_536).await;
    assert_eq!(opened["full_update"], true, "{opened}");
    assert_eq!(opened["server_state"]["dl_rate_limit"], 65_536, "{opened}");

    let moved = poll(100_000).await;
    assert!(moved.get("full_update").is_none(), "{moved}");
    assert_eq!(moved["server_state"]["dl_rate_limit"], 100_000, "{moved}");
}

#[test]
fn a_peer_id_reads_as_its_first_eight_bytes() {
    assert_eq!(peer_id_client(&[0; 20]), "");
    let mut id = *b"-qB4650-abcdefghijkl";
    assert_eq!(peer_id_client(&id), "-qB4650-");
    id[3] = 0x01;
    assert_eq!(peer_id_client(&id), "Unknown");
}

// qBittorrent `SyncController::torrentPeersAction` and
// `PeerInfo::determineFlags`: a peer as the listing shows it, its letters
// in qBittorrent's order.
#[test]
fn a_listed_peer_shows_its_letters_connection_and_contribution() {
    let peer_id = IDENTITY.identity().peer_id;
    let peer = PeerInfo {
        addr: "203.0.113.1:6881".parse::<SocketAddr>().unwrap().into(),
        client: "Weaver 1.0".to_owned(),
        peer_id,
        connection: ConnectionKind::Utp,
        outgoing: false,
        encryption: Encryption::HeaderOnly,
        flags: weaver_server_core::torrents::PeerFlags {
            interesting: true,
            remote_interested: true,
            optimistic_unchoke: true,
            holepunched: true,
            ..Default::default()
        },
        sources: [
            PeerSourceFlag::Dht,
            PeerSourceFlag::Pex,
            PeerSourceFlag::Lsd,
        ]
        .into_iter()
        .collect(),
        pieces: 2,
        progress: 0.5,
        download_rate: 10,
        upload_rate: 20,
        downloaded: 30,
        uploaded: 250,
    };
    let listed = peer_json(&peer, 1000);
    assert_eq!(listed["flags"], "D U O I H X L e P h");
    let described = listed["flags_desc"].as_str().unwrap();
    assert_eq!(described.lines().count(), 10);
    assert_eq!(
        described.lines().next(),
        Some("D = interested, unchoked by the peer")
    );
    assert_eq!(listed["connection"], "μTP");
    // 250 bytes of the 500 the peer has came from us.
    assert_eq!(listed["contribution"], 0.5);
    assert_eq!(
        listed["peer_id_client"],
        peer_id_client(&peer_id.0).as_str()
    );
    assert_eq!(listed["client"], "Weaver 1.0");
    assert_eq!(
        (listed["ip"].as_str(), listed["port"].as_u64()),
        (Some("203.0.113.1"), Some(6881))
    );
    assert_eq!(
        (listed["dl_speed"].as_u64(), listed["up_speed"].as_u64()),
        (Some(10), Some(20))
    );

    // Choked both ways, outgoing, over TCP, plaintext, named by a tracker:
    // only what qBittorrent marks.
    let quiet = PeerInfo {
        connection: ConnectionKind::Tcp,
        outgoing: true,
        encryption: Encryption::Rc4,
        flags: weaver_server_core::torrents::PeerFlags {
            choked: true,
            remote_choked: true,
            snubbed: true,
            ..Default::default()
        },
        sources: PeerSourceFlag::Tracker.into(),
        uploaded: 0,
        ..peer
    };
    let listed = peer_json(&quiet, 1000);
    assert_eq!(listed["flags"], "S E");
    assert_eq!(listed["connection"], "BT");
    assert_eq!(listed["contribution"], 0.0);

    // A peer on I2P has no address: its destination is under `i2p_dest`,
    // and `ip`, `port` and `host_name` are left out (qBittorrent
    // `SyncController::torrentPeersAction`).
    let on_i2p = PeerInfo {
        addr: weaver_server_core::torrents::PeerAddress::I2p(
            weaver_server_core::torrents::DestHash::new([0; 32]),
        ),
        connection: ConnectionKind::I2p,
        ..quiet
    };
    let listed = peer_json(&on_i2p, 1000);
    let name = format!("{}.b32.i2p", "a".repeat(52));
    assert_eq!(listed["i2p_dest"], name.as_str());
    for absent in ["ip", "port", "host_name"] {
        assert!(listed.get(absent).is_none(), "{absent}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peers_are_listed_by_hash_and_a_ban_reaches_every_torrent() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    rig.add_file(&metainfo("two.mkv", 3000, false), &[]).await;
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();

    let listed = rig
        .get(&format!("/api/v2/sync/torrentPeers?hash={hash}&rid=0"))
        .await
        .json();
    assert_eq!(listed["full_update"], true);
    assert_eq!(listed["peers"], weaver_json::json!({}));
    assert_eq!(
        rig.get("/api/v2/sync/torrentPeers?hash=00").await.status,
        StatusCode::NOT_FOUND
    );

    let banned = rig
        .post(
            "/api/v2/transfer/banPeers",
            "peers=127.0.0.3%3A6881%7C%5B%3A%3A1%5D%3A6881%7Cnonsense",
        )
        .await;
    assert_eq!(banned.status, StatusCode::OK);
    let views = rig.context.views().await.ok().unwrap();
    assert_eq!(views.len(), 2);
    for job in views.iter().map(|view| view.job_id) {
        let banned: Vec<String> = rig
            .db
            .torrent_peers(job)
            .unwrap()
            .banned
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(banned, ["127.0.0.3", "::1"], "torrent {job:?}");
    }
    // Each joins the banned addresses every session filters, once
    // (`SessionImpl::banIP`).
    assert_eq!(
        rig.post("/api/v2/transfer/banPeers", "peers=127.0.0.3%3A51413")
            .await
            .status,
        StatusCode::OK
    );
    let torrent = rig.config.read().await.torrent.clone();
    assert_eq!(torrent.banned_ips, ["127.0.0.3", "::1"]);
    assert_eq!(rig.db.load_config().unwrap().torrent, torrent);
    let preferences = rig.get("/api/v2/app/preferences").await.json();
    assert_eq!(preferences["banned_IPs"], "127.0.0.3\n::1");
    assert_eq!(
        rig.post("/api/v2/transfer/banPeers", "").await.status,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        rig.post_as("/api/v2/transfer/banPeers", "peers=127.0.0.3%3A1", READER)
            .await
            .status,
        StatusCode::FORBIDDEN
    );
}

// `torrents/addPeers` hands IP socket addresses to each torrent named and
// answers, by hash, how many each took and how many of those named it did
// not: a private torrent takes none. A host name is no peer, a call past
// the bound is refused, and one naming no valid peer is refused as
// qBittorrent refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peers_are_added_by_hand_and_a_private_torrent_takes_none() {
    use weaver_server_core::torrents::service::trackers::MAX_OPERATOR_PEERS;

    let rig = rig().await;
    rig.add_file(&metainfo("open.mkv", 3000, false), &[]).await;
    rig.add_file(&metainfo("closed.mkv", 3000, true), &[]).await;
    let listed = rig.torrents().await;
    let hash_of = |private: bool| -> String {
        listed.iter().find(|row| row["private"] == private).unwrap()["hash"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let (open, closed) = (hash_of(false), hash_of(true));

    // Three named: two addresses and a host name, which is not looked up.
    let added = rig
        .post(
            "/api/v2/torrents/addPeers",
            &format!(
                "hashes={open}%7C{closed}&peers=10.0.0.9%3A6881%7C%5B%3A%3A9%5D%3A6881%7Cpeer.example%3A6881"
            ),
        )
        .await;
    assert_eq!(added.status, StatusCode::OK);
    let answer = added.json();
    assert_eq!(
        answer[&closed],
        weaver_json::json!({"added": 0, "failed": 3})
    );
    let took = answer[&open]["added"].as_u64().unwrap();
    assert!(took <= 2, "{answer}");
    assert_eq!(answer[&open]["failed"].as_u64().unwrap(), 3 - took);
    assert_eq!(answer.as_object().unwrap().len(), 2);

    let none = rig
        .post(
            "/api/v2/torrents/addPeers",
            &format!("hashes={open}&peers=peer.example%3A6881%7C10.0.0.9"),
        )
        .await;
    assert_eq!(
        (none.status, none.body.as_str()),
        (StatusCode::BAD_REQUEST, "No valid peers were specified")
    );
    let past: Vec<String> = (0..=MAX_OPERATOR_PEERS)
        .map(|n| format!("10.0.{}.{}%3A6881", n / 250, n % 250 + 1))
        .collect();
    let refused = rig
        .post(
            "/api/v2/torrents/addPeers",
            &format!("hashes={open}&peers={}", past.join("%7C")),
        )
        .await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        rig.post_as(
            "/api/v2/torrents/addPeers",
            &format!("hashes={open}&peers=10.0.0.9%3A6881"),
            READER
        )
        .await
        .status,
        StatusCode::FORBIDDEN
    );
}

// `torrents/removeCategories` removes each category named, one a line,
// from the settings and the database; a name Weaver does not have is
// skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn categories_named_are_removed_and_unknown_ones_skipped() {
    let rig = rig().await;
    for name in ["tv", "movies", "music"] {
        assert_eq!(
            rig.post(
                "/api/v2/torrents/createCategory",
                &format!("category={name}")
            )
            .await
            .status,
            StatusCode::OK
        );
    }
    let removed = rig
        .post(
            "/api/v2/torrents/removeCategories",
            "categories=tv%0Anowhere%0Amusic",
        )
        .await;
    assert_eq!(removed.status, StatusCode::OK);
    let listed = rig.get("/api/v2/torrents/categories").await.json();
    let names: Vec<&String> = listed.as_object().unwrap().keys().collect();
    assert_eq!(names, ["movies"]);
    let saved: Vec<String> = rig
        .db
        .load_config()
        .unwrap()
        .categories
        .into_iter()
        .map(|category| category.name)
        .collect();
    assert_eq!(saved, ["movies"]);
    assert_eq!(
        rig.post("/api/v2/torrents/removeCategories", "categories=nowhere")
            .await
            .status,
        StatusCode::OK
    );
    assert_eq!(
        rig.post_as(
            "/api/v2/torrents/removeCategories",
            "categories=movies",
            READER
        )
        .await
        .status,
        StatusCode::FORBIDDEN
    );
}

// A ban that would hold more addresses the operator banned on a torrent
// than it may is refused as refused input is, 400 with the reason, before
// anything is banned: on no torrent, and not in the session-wide list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ban_past_the_operators_bound_is_refused_whole() {
    use weaver_server_core::torrents::saved_peers::MAX_OPERATOR_BANS;

    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    rig.add_file(&metainfo("two.mkv", 3000, false), &[]).await;
    let views = rig.context.views().await.ok().unwrap();
    let jobs: Vec<_> = views.iter().map(|view| view.job_id).collect();
    let ip = |n: usize| -> std::net::IpAddr {
        std::net::Ipv4Addr::from(0x0a00_0000 + u32::try_from(n).unwrap()).into()
    };
    let held: Vec<std::net::IpAddr> = (0..MAX_OPERATOR_BANS).map(ip).collect();
    let torrents = rig.context.inner.torrents.as_ref().unwrap();
    torrents.ban_peers(jobs[0], &held).await.unwrap();

    let refused = rig
        .post("/api/v2/transfer/banPeers", "peers=192.0.2.1%3A6881")
        .await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);
    assert!(
        refused.body.contains(&MAX_OPERATOR_BANS.to_string()),
        "{}",
        refused.body
    );
    assert_eq!(
        rig.db.torrent_peers(jobs[0]).unwrap().banned.len(),
        MAX_OPERATOR_BANS
    );
    assert!(rig.db.torrent_peers(jobs[1]).unwrap().banned.is_empty());
    assert!(rig.config.read().await.torrent.banned_ips.is_empty());
}

// A ban saved while `WEAVER_TORRENT_PORT` pins the listen port saves the
// banned addresses and leaves the saved port as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ban_while_the_listen_port_is_pinned_leaves_the_saved_port() {
    use weaver_server_core::settings::persistence::SettingsPersistenceQueries;
    use weaver_server_core::settings::queries::SettingsQueries;
    let rig = rig().await;
    rig.db.set_setting("torrent.base_port", "6881").unwrap();
    {
        let mut config = rig.config.write().await;
        config.torrent.base_port = 51_413;
        config.torrent.base_port_pinned = true;
    }
    assert_eq!(
        rig.post("/api/v2/transfer/banPeers", "peers=127.0.0.3%3A6881")
            .await
            .status,
        StatusCode::OK
    );
    let torrent = rig.config.read().await.torrent.clone();
    assert_eq!(torrent.banned_ips, ["127.0.0.3"]);
    assert_eq!(
        (torrent.base_port, torrent.base_port_pinned),
        (51_413, true)
    );
    assert_eq!(
        rig.db.get_setting("torrent.base_port").unwrap().as_deref(),
        Some("6881")
    );
    assert_eq!(
        rig.db.load_config().unwrap().torrent.banned_ips,
        ["127.0.0.3"]
    );
}

// A file's level reads as the client's number and back; the client's other
// numbers are no level (qBittorrent `downloadpriority.h`).
#[test]
fn a_files_level_reads_as_the_clients_number_and_back() {
    use weaver_server_core::torrents::FilePriority::*;
    for (level, number) in [(Ignored, 0), (Normal, 1), (High, 6), (Maximum, 7)] {
        assert_eq!(qbt_priority(level), number);
        assert_eq!(level_of(&number.to_string()), Some(level));
    }
    for number in ["2", "4", "8", "-1", "", "high"] {
        assert_eq!(level_of(number), None, "{number:?}");
    }
}

// What a torrent's unpacking placed is listed after the torrent's own files,
// numbered on after them, its name and length with all of it in hand and no
// piece range, level or availability; a failed unpacking placed nothing and
// lists nothing more. However the unpacking came out, the torrent's state
// reads as a torrent's with nothing to unpack: seeding, stalled or uploading,
// and stopped when it is paused, never an error.
#[test]
fn unpacked_files_list_after_the_torrents_own_and_never_touch_its_state() {
    use weaver_server_core::torrents::service::TorrentPieces;
    use weaver_server_core::torrents::{FilePriority, UnpackEnd, UnpackResult, UnpackedFile};
    let mut seeding = view(TorrentState::Seeding);
    seeding.files = vec![TorrentFile {
        index: 0,
        path: "set/set.rar".into(),
        length: 100,
        priority: FilePriority::Normal,
        original: None,
    }];
    seeding.file_have = vec![100];
    seeding.pieces = Some(TorrentPieces {
        count: 1,
        size: 16_384,
        have: 1,
    });
    seeding.completed_at_ms = Some(1_700_000_000_000);
    let unpacked = [UnpackedFile {
        name: "set/clip.mkv".into(),
        length: 90,
    }];
    // Both listed under the torrent's own folder, `a`.
    let listed = listing(&seeding, &unpacked, 0..2);
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0]["name"], "a/set/set.rar");
    assert_eq!(listed[0]["is_seed"], true);
    assert_eq!(
        listed[1],
        json!({"index": 1, "name": "a/set/clip.mkv", "size": 90, "progress": 1})
    );
    // Placed in a folder it shares, it has no folder of its own to list
    // them under.
    let shared = TorrentView {
        files_dir: Some("/complete/tv".into()),
        ..seeding.clone()
    };
    let listed = listing(&shared, &unpacked, 0..2);
    assert_eq!(listed[0]["name"], "set/set.rar");
    assert_eq!(listed[1]["name"], "set/clip.mkv");
    // Asked for by index, in the order asked.
    let asked = listing(&seeding, &unpacked, [1, 0]);
    assert_eq!(
        asked
            .iter()
            .map(|file| file["index"].clone())
            .collect::<Vec<_>>(),
        [json!(1), json!(0)]
    );
    assert_eq!(asked[0]["is_seed"], true);
    // A failed unpacking placed nothing: the torrent's own files only.
    let own = listing(&seeding, &[], 0..1);
    assert_eq!(own.len(), 1);
    assert_eq!(own, file_list(&seeding, 0..1));

    let end = |result, why: Option<&str>| UnpackEnd {
        result,
        why: why.map(str::to_owned),
        cause: None,
    };
    for end in [
        end(UnpackResult::Whole, None),
        end(UnpackResult::Part, Some("damaged: notes.txt")),
        end(UnpackResult::Failed, Some("missing a volume")),
        end(
            UnpackResult::Refused,
            Some("x.exe has an unwanted extension"),
        ),
    ] {
        let mut ended = seeding.clone();
        ended.unpack_end = Some(end.clone());
        assert_eq!(state(&ended), "stalledUP", "{end:?}");
        ended.upload_bps = 1;
        assert_eq!(state(&ended), "uploading", "{end:?}");
        ended.state = TorrentState::Paused;
        assert_eq!(state(&ended), "stoppedUP", "{end:?}");
    }
}

// filePrio sets the named files' level, which files reports; the two
// toggles flip each named torrent, which info and properties report.
#[tokio::test(start_paused = true)]
async fn file_levels_and_picking_toggles_are_set_and_reported() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let level = async || {
        rig.get(&format!("/api/v2/torrents/files?hash={hash}"))
            .await
            .json()[0]["priority"]
            .clone()
    };
    let picking = async || {
        let info = rig.torrents().await[0].clone();
        (info["seq_dl"].clone(), info["f_l_piece_prio"].clone())
    };
    assert_eq!(level().await, 1);
    assert_eq!(picking().await, (json!(false), json!(false)));

    for number in [6, 7, 0, 1] {
        let set = rig
            .post(
                "/api/v2/torrents/filePrio",
                &format!("hash={hash}&id=0&priority={number}"),
            )
            .await;
        assert_eq!(set.status, StatusCode::OK);
        assert_eq!(level().await, number);
    }
    let refused = [
        (
            format!("hash={hash}&id=0&priority=2"),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("hash={hash}&id=0|x&priority=6"),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!("hash={hash}&id=0|1&priority=6"),
            StatusCode::CONFLICT,
        ),
        (
            format!("hash={hash}&id=-1&priority=6"),
            StatusCode::CONFLICT,
        ),
        ("id=0&priority=6".to_owned(), StatusCode::BAD_REQUEST),
        (
            format!("hash={}&id=0&priority=6", "0".repeat(40)),
            StatusCode::NOT_FOUND,
        ),
    ];
    for (form, status) in refused {
        assert_eq!(
            rig.post("/api/v2/torrents/filePrio", &form).await.status,
            status,
            "{form}"
        );
    }
    // Nothing refused changed the level.
    assert_eq!(level().await, 1);
    let read = rig
        .post_as(
            "/api/v2/torrents/filePrio",
            &format!("hash={hash}&id=0&priority=6"),
            READER,
        )
        .await;
    assert_eq!(read.status, StatusCode::FORBIDDEN);

    rig.post(
        "/api/v2/torrents/toggleSequentialDownload",
        &format!("hashes={hash}"),
    )
    .await;
    assert_eq!(picking().await, (json!(true), json!(false)));
    rig.post(
        "/api/v2/torrents/toggleFirstLastPiecePrio",
        &format!("hashes={hash}"),
    )
    .await;
    assert_eq!(picking().await, (json!(true), json!(true)));
    rig.post(
        "/api/v2/torrents/toggleSequentialDownload",
        &format!("hashes={hash}"),
    )
    .await;
    assert_eq!(picking().await, (json!(false), json!(true)));

    // qBittorrent `setSuperSeedingAction`: `value` sets it on each torrent
    // named, and `super_seeding` reads it back.
    let super_seeding = async || rig.torrents().await[0]["super_seeding"].clone();
    assert_eq!(super_seeding().await, json!(false));
    let set = rig
        .post(
            "/api/v2/torrents/setSuperSeeding",
            &format!("hashes={hash}&value=true"),
        )
        .await;
    assert_eq!(set.status, StatusCode::OK);
    assert_eq!(super_seeding().await, json!(true));
    let read = rig
        .post_as(
            "/api/v2/torrents/setSuperSeeding",
            &format!("hashes={hash}&value=false"),
            READER,
        )
        .await;
    assert_eq!(read.status, StatusCode::FORBIDDEN);
    assert_eq!(super_seeding().await, json!(true));
    rig.post(
        "/api/v2/torrents/setSuperSeeding",
        &format!("hashes={hash}&value=false"),
    )
    .await;
    assert_eq!(super_seeding().await, json!(false));
}

// A torrent whose every file is set to priority 0 has every piece it wants
// and reads as finished, with a completion time; a file wanted again that it
// lacks takes it back to a downloading state, its completion time gone
// (qBittorrent `handleTorrentFinished` on the `torrent_finished_alert`;
// `prioritizeFiles`, and libtorrent `resume_download` clearing
// `m_completed_time`).
#[tokio::test(start_paused = true)]
async fn a_torrent_that_wants_nothing_reads_finished_until_it_wants_a_file() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let service = rig.context.inner.torrents.as_ref().unwrap();
    let snapshot = service.snapshot();
    let mut revision = snapshot.subscribe();
    let set = |number: u8| {
        let rig = &rig;
        let hash = hash.clone();
        async move {
            let set = rig
                .post(
                    "/api/v2/torrents/filePrio",
                    &format!("hash={hash}&id=0&priority={number}"),
                )
                .await;
            assert_eq!(set.status, StatusCode::OK);
        }
    };
    let row = async || rig.torrents().await[0].clone();
    assert_eq!(row().await["completion_on"], -1);

    set(0).await;
    loop {
        revision.borrow_and_update();
        let (_, rows) = snapshot.every();
        if rows[0].view.completed_at_ms.is_some() {
            break;
        }
        revision.changed().await.unwrap();
    }
    let done = row().await;
    assert!(done["completion_on"].as_i64().unwrap() > 0, "{done}");
    assert!(done["state"].as_str().unwrap().ends_with("UP"), "{done}");
    assert_eq!(done["amount_left"], 0, "{done}");

    set(1).await;
    loop {
        revision.borrow_and_update();
        let (_, rows) = snapshot.every();
        if rows[0].view.completed_at_ms.is_none() && rows[0].view.wanted_bytes == 3000 {
            break;
        }
        revision.changed().await.unwrap();
    }
    let again = row().await;
    assert_eq!(again["completion_on"], -1, "{again}");
    assert!(again["state"].as_str().unwrap().ends_with("DL"), "{again}");
    assert_eq!(again["amount_left"], 3000, "{again}");
}

// Trackers are added by tier, edited, removed and reannounced to by hash,
// as qBittorrent's endpoints take them, and an edit naming a tracker the
// torrent lacks or one it has already conflicts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trackers_are_added_edited_removed_and_reannounced() {
    let rig = rig().await;
    let added = rig.add_file(&metainfo("one.mkv", 3000, true), &[]).await;
    assert_eq!(added.status, StatusCode::OK);
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let listed = || async {
        let rows = rig
            .get(&format!("/api/v2/torrents/trackers?hash={hash}"))
            .await
            .json();
        rows.as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row["tier"].as_i64().unwrap(),
                    row["url"].as_str().unwrap().to_owned(),
                    row["status"].as_u64().unwrap(),
                    row["msg"].as_str().unwrap().to_owned(),
                )
            })
            .collect::<Vec<_>>()
    };
    let a = "http://a.invalid/announce";
    let b = "udp://b.invalid:80";
    let c = "http://c.invalid/announce";

    // A blank line starts the next tier.
    let reply = rig
        .post(
            "/api/v2/torrents/addTrackers",
            &format!(
                "hash={hash}&urls={}",
                url_encode(&format!("{a}\n{b}\n\n{c}\n"))
            ),
        )
        .await;
    assert_eq!(reply.status, StatusCode::NO_CONTENT);
    let private = "This torrent is private".to_owned();
    let row = |tier: i64, url: &str| (tier, url.to_owned(), 1, String::new());
    assert_eq!(
        listed().await,
        [
            (-1, "** [DHT] **".into(), 0, private.clone()),
            (-1, "** [PeX] **".into(), 0, private.clone()),
            (-1, "** [LSD] **".into(), 0, private.clone()),
            row(0, a),
            row(0, b),
            row(1, c),
        ]
    );

    let edit = |form: String| {
        let rig = &rig;
        async move { rig.post("/api/v2/torrents/editTracker", &form).await }
    };
    let missing = edit(format!(
        "hash={hash}&url={}&newUrl={}",
        url_encode("http://d.invalid/announce"),
        url_encode("http://e.invalid/announce")
    ))
    .await;
    assert_eq!(
        (missing.status, missing.body.as_str()),
        (StatusCode::CONFLICT, "Tracker not found")
    );
    let taken = edit(format!(
        "hash={hash}&url={}&newUrl={}",
        url_encode(a),
        url_encode(c)
    ))
    .await;
    assert_eq!(
        (taken.status, taken.body.as_str()),
        (StatusCode::CONFLICT, "New tracker URL already exists")
    );
    let invalid = edit(format!("hash={hash}&url={}&newUrl=nothing", url_encode(a))).await;
    assert_eq!(invalid.status, StatusCode::BAD_REQUEST);
    let bare = edit(format!("hash={hash}&url={}", url_encode(a))).await;
    assert_eq!(bare.status, StatusCode::BAD_REQUEST);
    let unknown = edit(format!(
        "hash={}&url={}&tier=2",
        "0".repeat(40),
        url_encode(a)
    ))
    .await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
    let moved = edit(format!(
        "hash={hash}&url={}&newUrl={}&tier=3",
        url_encode(a),
        url_encode("http://d.invalid/announce")
    ))
    .await;
    assert_eq!(moved.status, StatusCode::NO_CONTENT);
    assert_eq!(
        listed().await[3..],
        [row(0, b), row(1, c), row(3, "http://d.invalid/announce")]
    );

    // `urls` parts may be percent-encoded once more.
    let removed = rig
        .post(
            "/api/v2/torrents/removeTrackers",
            &format!(
                "hash=*&urls={}",
                url_encode(&format!("{}|{c}", url_encode(b)))
            ),
        )
        .await;
    assert_eq!(removed.status, StatusCode::NO_CONTENT);
    assert_eq!(listed().await[3..], [row(3, "http://d.invalid/announce")]);

    for form in [
        format!("hashes={hash}"),
        "hashes=all".to_owned(),
        format!(
            "hashes={hash}|{}&urls={}",
            "0".repeat(40),
            url_encode("http://d.invalid/announce")
        ),
    ] {
        let reply = rig.post("/api/v2/torrents/reannounce", &form).await;
        assert_eq!(reply.status, StatusCode::OK, "{form}");
    }

    // A key that reads cannot change trackers.
    let refused = rig
        .post_as(
            "/api/v2/torrents/removeTrackers",
            &format!("hash={hash}&urls={}", url_encode(a)),
            READER,
        )
        .await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn a_read_key_sees_no_trackers_passkey() {
    const PRIVATE: &str = "https://tracker.invalid:8443/0123passkey/announce?pk=s3cret";
    let rig = rig().await;
    let added = rig.add_file(&metainfo("one.mkv", 3000, true), &[]).await;
    assert_eq!(added.status, StatusCode::OK);
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let reply = rig
        .post(
            "/api/v2/torrents/addTrackers",
            &format!("hash={hash}&urls={}", url_encode(PRIVATE)),
        )
        .await;
    assert_eq!(reply.status, StatusCode::NO_CONTENT);
    let urls = |key: &'static str| {
        let (rig, hash) = (&rig, &hash);
        async move {
            let rows = rig
                .send(
                    Request::get(format!("/api/v2/torrents/trackers?hash={hash}"))
                        .header("x-api-key", key)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .json();
            rows.as_array().unwrap()[3..]
                .iter()
                .map(|row| row["url"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(urls(READER).await, ["https://tracker.invalid:8443/…"]);
    assert_eq!(urls(ADMIN).await, [PRIVATE]);
}

// Adds a key that controls but is not an Admin.
fn with_control_key(rig: &Rig) {
    rig.keys.upsert(ApiKeyAuthRow {
        key_hash: hash_api_key(CONTROLLER),
        id: 3,
        scope: CallerScope::Control,
    });
}

// The exported metainfo carries its trackers' URLs as added, so only a key
// that controls may have it.
#[tokio::test]
async fn only_a_key_that_controls_exports_the_metainfo() {
    const ANNOUNCE: &[u8] = b"https://tracker.invalid/announce?passkey=export5ecret";
    let rig = rig().await;
    with_control_key(&rig);
    let plain = metainfo("one.mkv", 3000, true);
    let mut torrent = b"d".to_vec();
    bstr(&mut torrent, b"announce");
    bstr(&mut torrent, ANNOUNCE);
    torrent.extend_from_slice(&plain[1..]);
    assert_eq!(rig.add_file(&torrent, &[]).await.status, StatusCode::OK);
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let export = |key: &'static str| {
        let (rig, hash) = (&rig, &hash);
        async move {
            rig.send(
                Request::get(format!("/api/v2/torrents/export?hash={hash}"))
                    .header("x-api-key", key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
        }
    };
    let refused = export(READER).await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
    assert!(!refused.body.contains("export5ecret"));
    for key in [CONTROLLER, ADMIN] {
        let exported = export(key).await;
        assert_eq!(exported.status, StatusCode::OK, "{key}");
        assert_eq!(exported.body.as_bytes(), torrent, "{key}");
    }
}

// A web seed's URL can carry a secret only an Admin may read: a key that
// controls exports the metainfo with its web seeds' user names, passwords
// and queries taken out, and every other byte as added, its trackers'
// passkeys among them.
#[tokio::test]
async fn only_an_admin_exports_the_web_seeds_secrets() {
    const ANNOUNCE: &[u8] = b"https://tracker.invalid/announce?passkey=tracker5ecret";
    let rig = rig().await;
    with_control_key(&rig);
    let plain = metainfo("one.mkv", 3000, false);
    let info = &plain[1..plain.len() - 1];
    let torrent = |http_seed: &[u8], url_list: &[&[u8]]| {
        let mut torrent = b"d".to_vec();
        bstr(&mut torrent, b"announce");
        bstr(&mut torrent, ANNOUNCE);
        bstr(&mut torrent, b"httpseeds");
        bstr(&mut torrent, http_seed);
        torrent.extend_from_slice(info);
        bstr(&mut torrent, b"url-list");
        torrent.push(b'l');
        for url in url_list {
            bstr(&mut torrent, url);
        }
        torrent.extend_from_slice(b"ee");
        torrent
    };
    let added = torrent(
        b"http://seed.invalid:8080/seed?key=http5ecret",
        &[
            b"https://user:pw5ecret@seed.invalid/files/?token=list5ecret#part",
            b"not a url",
            b"https://other.invalid/set/",
        ],
    );
    let redacted = torrent(
        b"http://seed.invalid:8080/seed",
        &[
            b"https://seed.invalid/files/",
            b"https://other.invalid/set/",
        ],
    );
    assert_eq!(rig.add_file(&added, &[]).await.status, StatusCode::OK);
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let export = |key: &'static str| {
        let (rig, hash) = (&rig, &hash);
        async move {
            rig.send(
                Request::get(format!("/api/v2/torrents/export?hash={hash}"))
                    .header("x-api-key", key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
        }
    };
    let controlled = export(CONTROLLER).await;
    assert_eq!(controlled.status, StatusCode::OK);
    assert_eq!(controlled.body.as_bytes(), redacted);
    let admin = export(ADMIN).await;
    assert_eq!(admin.status, StatusCode::OK);
    assert_eq!(admin.body.as_bytes(), added);
}

// A torrent's web seeds as `torrents/webseeds` lists them to `key`.
async fn web_seeds_as(rig: &Rig, hash: &str, key: &str) -> Vec<String> {
    let reply = rig
        .send(
            Request::get(format!("/api/v2/torrents/webseeds?hash={hash}"))
                .header("x-api-key", key)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    reply
        .json()
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["url"].as_str().unwrap().to_owned())
        .collect()
}

// Web seeds are listed, added, edited and removed by hash, as qBittorrent's
// endpoints take them: `urls` split on `|` with the empty parts left out,
// each URL percent-decoded and checked, the file's own seeds listed first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn web_seeds_are_listed_added_edited_and_removed() {
    const OWN: &str = "https://own.invalid/files/";
    let rig = rig().await;
    let plain = metainfo("one.mkv", 3000, false);
    let mut torrent = plain[..plain.len() - 1].to_vec();
    bstr(&mut torrent, b"url-list");
    bstr(&mut torrent, OWN.as_bytes());
    torrent.push(b'e');
    assert_eq!(rig.add_file(&torrent, &[]).await.status, StatusCode::OK);
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let listed = || web_seeds_as(&rig, &hash, ADMIN);
    assert_eq!(listed().await, [OWN]);

    let a = "http://a.invalid/one.mkv";
    let b = "ftp://b.invalid/one.mkv";
    let c = "https://c.invalid/one.mkv";
    let post = |action: &str, form: String| {
        let (rig, path) = (&rig, format!("/api/v2/torrents/{action}"));
        async move { rig.post(&path, &form).await }
    };
    let added = post(
        "addWebSeeds",
        format!("hash={hash}&urls={}", url_encode(&format!("|{a}||{b}|"))),
    )
    .await;
    assert_eq!(added.status, StatusCode::NO_CONTENT, "{}", added.body);
    assert_eq!(listed().await, [OWN, a, b]);

    // A part may be percent-encoded once more.
    let again = post(
        "addWebSeeds",
        format!("hash={hash}&urls={}", url_encode(&url_encode(a))),
    )
    .await;
    assert_eq!(again.status, StatusCode::NO_CONTENT);
    assert_eq!(listed().await, [OWN, a, b]);

    let scheme = post(
        "addWebSeeds",
        format!(
            "hash={hash}&urls={}",
            url_encode(&format!("{c}|udp://d.invalid:80"))
        ),
    )
    .await;
    assert_eq!(
        (scheme.status, scheme.body.as_str()),
        (
            StatusCode::BAD_REQUEST,
            "URL scheme must be one of [http, https, ftp]"
        )
    );
    let invalid = post(
        "addWebSeeds",
        format!("hash={hash}&urls={}", url_encode("not a url")),
    )
    .await;
    assert_eq!(
        (invalid.status, invalid.body.as_str()),
        (StatusCode::BAD_REQUEST, "\"not a url\" is not a valid URL")
    );
    // Nothing of a refused list is added.
    assert_eq!(listed().await, [OWN, a, b]);

    let edit = |orig: &str, new: &str| {
        post(
            "editWebSeed",
            format!(
                "hash={hash}&origUrl={}&newUrl={}",
                url_encode(orig),
                url_encode(new)
            ),
        )
    };
    let missing = edit(c, a).await;
    assert_eq!(
        (missing.status, missing.body.as_str()),
        (
            StatusCode::CONFLICT,
            "\"https://c.invalid/one.mkv\" is not an existing URL"
        )
    );
    // As qBittorrent's edit, a removal then an add: the new URL goes last.
    let edited = edit(a, c).await;
    assert_eq!(edited.status, StatusCode::NO_CONTENT, "{}", edited.body);
    assert_eq!(listed().await, [OWN, b, c]);
    let bad = edit(c, "gopher://e.invalid/").await;
    assert_eq!(bad.status, StatusCode::BAD_REQUEST);
    let bare = post(
        "editWebSeed",
        format!("hash={hash}&origUrl={}", url_encode(c)),
    )
    .await;
    assert_eq!(bare.status, StatusCode::BAD_REQUEST);

    let removed = post(
        "removeWebSeeds",
        format!("hash={hash}&urls={}", url_encode(&format!("{OWN}|{b}"))),
    )
    .await;
    assert_eq!(removed.status, StatusCode::NO_CONTENT);
    assert_eq!(listed().await, [c]);
    let bad = post(
        "removeWebSeeds",
        format!("hash={hash}&urls={}", url_encode("ws://f.invalid/")),
    )
    .await;
    assert_eq!(bad.status, StatusCode::BAD_REQUEST);

    let unknown = "0".repeat(40);
    let not_found = rig
        .get(&format!("/api/v2/torrents/webseeds?hash={unknown}"))
        .await;
    assert_eq!(not_found.status, StatusCode::NOT_FOUND);
    for (action, form) in [
        (
            "addWebSeeds",
            format!("hash={unknown}&urls={}", url_encode(a)),
        ),
        (
            "removeWebSeeds",
            format!("hash={unknown}&urls={}", url_encode(a)),
        ),
        (
            "editWebSeed",
            format!(
                "hash={unknown}&origUrl={}&newUrl={}",
                url_encode(a),
                url_encode(c)
            ),
        ),
    ] {
        assert_eq!(
            post(action, form).await.status,
            StatusCode::NOT_FOUND,
            "{action}"
        );
    }
    for action in ["addWebSeeds", "removeWebSeeds"] {
        let bare = post(action, format!("hash={hash}")).await;
        assert_eq!(bare.status, StatusCode::BAD_REQUEST, "{action}");
    }
}

// A web seed's user name, password, query and fragment are listed to an
// Admin key only; a Control or Read key gets the URL without them, and a
// seed with no URL to show is left out. A Read key changes none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_an_admin_lists_a_web_seeds_secrets() {
    const SECRET: &str = "https://user:pw5ecret@seed.invalid/files/?token=list5ecret#part";
    let rig = rig().await;
    with_control_key(&rig);
    assert_eq!(
        rig.add_file(&metainfo("one.mkv", 3000, false), &[])
            .await
            .status,
        StatusCode::OK
    );
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let added = rig
        .post_as(
            "/api/v2/torrents/addWebSeeds",
            &format!("hash={hash}&urls={}", url_encode(SECRET)),
            CONTROLLER,
        )
        .await;
    assert_eq!(added.status, StatusCode::NO_CONTENT, "{}", added.body);

    assert_eq!(web_seeds_as(&rig, &hash, ADMIN).await, [SECRET]);
    for key in [CONTROLLER, READER] {
        assert_eq!(
            web_seeds_as(&rig, &hash, key).await,
            ["https://seed.invalid/files/"],
            "{key}"
        );
    }
    let refused = rig
        .post_as(
            "/api/v2/torrents/removeWebSeeds",
            &format!("hash={hash}&urls={}", url_encode(SECRET)),
            READER,
        )
        .await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
    assert_eq!(web_seeds_as(&rig, &hash, ADMIN).await, [SECRET]);
}

// Bytes after the root dictionary, which the add ignored, do not stop a key
// that controls from exporting the metainfo: they follow the redacted
// dictionary unchanged, and the export adds again as the same torrent.
#[tokio::test]
async fn a_metainfo_with_bytes_after_it_exports_them_unchanged() {
    let first = rig().await;
    with_control_key(&first);
    let plain = metainfo("one.mkv", 3000, false);
    let info = &plain[1..plain.len() - 1];
    let torrent = |url: &[u8]| {
        let mut torrent = b"d".to_vec();
        torrent.extend_from_slice(info);
        bstr(&mut torrent, b"url-list");
        bstr(&mut torrent, url);
        torrent.push(b'e');
        torrent
    };
    let mut added = torrent(b"https://seed.invalid/files/?token=list5ecret");
    added.push(b'\n');
    let mut redacted = torrent(b"https://seed.invalid/files/");
    redacted.push(b'\n');
    assert_eq!(first.add_file(&added, &[]).await.status, StatusCode::OK);
    let hash = first.torrents().await[0]["hash"]
        .as_str()
        .unwrap()
        .to_owned();
    let exported = first
        .send(
            Request::get(format!("/api/v2/torrents/export?hash={hash}"))
                .header("x-api-key", CONTROLLER)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(exported.status, StatusCode::OK);
    assert_eq!(exported.body.as_bytes(), redacted);

    let again = rig().await;
    assert_eq!(
        again.add_file(exported.body.as_bytes(), &[]).await.status,
        StatusCode::OK
    );
    assert_eq!(again.torrents().await[0]["hash"].as_str(), Some(&*hash));
}

// A request with the login cookie that changes anything must come from a
// page of this listener, whatever its method; one that only reads, or one
// carrying its key, need not.
#[tokio::test]
async fn a_cookie_changes_nothing_from_another_origin() {
    let rig = rig().await;
    let cookie = rig.send(login(ADMIN)).await.cookie.unwrap();
    let sid = cookie.split(';').next().unwrap().to_owned();
    let send = |path: &'static str,
                credential: (&'static str, String),
                headers: &[(&'static str, &'static str)]| {
        // A change is sent as a POST, a read as a GET.
        let method = if path.contains("/info") {
            Method::GET
        } else {
            Method::POST
        };
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, "weaver.test:8080")
            .header(credential.0, credential.1);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let rig = &rig;
        let request = request.body(Body::empty()).unwrap();
        async move { rig.send(request).await.status }
    };
    let by_cookie = || (header::COOKIE.as_str(), sid.clone());
    let pause = "/api/v2/torrents/stop?hashes=all";
    let read = "/api/v2/torrents/info";
    // A path, the headers sent with it, and the status it gets.
    type Case<'a> = (&'a str, &'a [(&'a str, &'a str)], StatusCode);
    let cases: [Case; 9] = [
        (
            pause,
            &[("sec-fetch-site", "cross-site")],
            StatusCode::FORBIDDEN,
        ),
        (
            pause,
            &[("sec-fetch-site", "same-site")],
            StatusCode::FORBIDDEN,
        ),
        (pause, &[("sec-fetch-site", "same-origin")], StatusCode::OK),
        (pause, &[("sec-fetch-site", "none")], StatusCode::OK),
        (
            pause,
            &[("origin", "http://elsewhere.test:8080")],
            StatusCode::FORBIDDEN,
        ),
        (
            pause,
            &[("referer", "http://weaver.test:9090/page")],
            StatusCode::FORBIDDEN,
        ),
        (
            pause,
            &[("origin", "http://weaver.test:8080")],
            StatusCode::OK,
        ),
        (
            pause,
            &[("referer", "http://weaver.test:8080/page")],
            StatusCode::OK,
        ),
        (read, &[("sec-fetch-site", "cross-site")], StatusCode::OK),
    ];
    for (path, headers, status) in cases {
        assert_eq!(
            send(path, by_cookie(), headers).await,
            status,
            "{path} {headers:?}"
        );
    }
    // An automation client sends none of them.
    assert_eq!(send(pause, by_cookie(), &[]).await, StatusCode::OK);
    // A change sent as a GET, which a page can send without any of them,
    // is refused whatever it carries.
    for headers in [&[][..], &[("sec-fetch-site", "same-origin")][..]] {
        let request = Request::get(pause)
            .header(header::HOST, "weaver.test:8080")
            .header(header::COOKIE, sid.clone());
        let request = headers.iter().fold(request, |request, (name, value)| {
            request.header(*name, *value)
        });
        assert_eq!(
            rig.send(request.body(Body::empty()).unwrap()).await.status,
            StatusCode::METHOD_NOT_ALLOWED,
            "{headers:?}"
        );
    }
    // A key is no cookie a page can borrow.
    let by_key = || ("x-api-key", ADMIN.to_owned());
    assert_eq!(
        send(pause, by_key(), &[("sec-fetch-site", "cross-site")]).await,
        StatusCode::OK
    );
    assert_eq!(
        send(pause, by_key(), &[("origin", "http://elsewhere.test:8080")]).await,
        StatusCode::OK
    );
    // Nor does another page end the session.
    let logout = "/api/v2/auth/logout";
    assert_eq!(
        send(logout, by_cookie(), &[("sec-fetch-site", "cross-site")]).await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(send(read, by_cookie(), &[]).await, StatusCode::OK);
    assert_eq!(
        send(logout, by_cookie(), &[("sec-fetch-site", "same-origin")]).await,
        StatusCode::OK
    );
    assert_eq!(send(read, by_cookie(), &[]).await, StatusCode::FORBIDDEN);
}

// Each 5.x line answers as its own client where a later API changed the
// answer: a no-result action's status, an add's body, an unknown action's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_release_line_answers_as_its_client() {
    for (api, version, counts, no_result, unknown) in [
        (Api::V5_0, "2.11.2", false, StatusCode::OK, "Not Found"),
        (Api::V5_1, "2.11.4", false, StatusCode::OK, "Not Found"),
        (
            Api::V5_2,
            "2.15.1",
            true,
            StatusCode::NO_CONTENT,
            "Endpoint does not exist",
        ),
        (
            Api::V5_3,
            "2.16.2",
            true,
            StatusCode::NO_CONTENT,
            "Endpoint does not exist",
        ),
    ] {
        let rig = rig_as(api).await;
        assert_eq!(rig.get("/api/v2/app/webapiVersion").await.body, version);

        let bytes = metainfo("one.mkv", 3000, false);
        let added = rig.add_file(&bytes, &[]).await;
        let again = rig.add_file(&bytes, &[]).await;
        if counts {
            assert_eq!(added.json()["success_count"], 1, "{version}");
            assert_eq!(again.status, StatusCode::CONFLICT, "{version}");
        } else {
            assert_eq!(
                [
                    (added.status, added.body.as_str()),
                    (again.status, again.body.as_str())
                ],
                [(StatusCode::OK, "Ok."), (StatusCode::OK, "Fails.")],
                "{version}"
            );
        }

        let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
        let tracker = rig
            .post(
                "/api/v2/torrents/addTrackers",
                &format!(
                    "hash={hash}&urls={}",
                    url_encode("http://a.invalid/announce")
                ),
            )
            .await;
        assert_eq!(tracker.status, no_result, "{version}");

        let missing = rig.get("/api/v2/torrents/nope").await;
        assert_eq!(
            (missing.status, missing.body.as_str()),
            (StatusCode::NOT_FOUND, unknown),
            "{version}"
        );
    }
}

// `sync/maindata` carries each torrent's announce flags and the session's
// state, which follows the hold over every torrent.
// The server state's network fields read the open sessions as published:
// the DHT nodes of every routing table, and the first external address of
// each family in route order. A held session says nothing.
#[test]
fn the_server_state_reads_the_open_sessions_network() {
    let session = |route: &str, open: bool, dht, ips: &[&str]| SessionSeries {
        route: route.into(),
        open,
        dht,
        external_ips: ips.iter().map(|ip| ip.parse().unwrap()).collect(),
        ..SessionSeries::default()
    };
    let sessions = [
        session("00", false, Some((500, 500, 0)), &["198.51.100.9"]),
        session("01", true, Some((150, 20, 6)), &["2001:db8::7"]),
        session("02", true, None, &["203.0.113.7", "2001:db8::8"]),
        session("03", true, Some((30, 0, 1)), &["203.0.113.8"]),
    ];
    let state = transfer(&RowSums::default(), &sessions, None, None);
    assert_eq!(state["dht_nodes"], 200);
    assert_eq!(state["last_external_address_v4"], "203.0.113.7");
    assert_eq!(state["last_external_address_v6"], "2001:db8::7");

    let state = transfer(&RowSums::default(), &sessions[..1], None, None);
    assert_eq!(state["dht_nodes"], 0);
    assert_eq!(state["last_external_address_v4"], "");
    assert_eq!(state["last_external_address_v6"], "");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn maindata_carries_the_announce_flags_and_the_session_state() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let data = rig.get("/api/v2/sync/maindata").await.json();
    let torrent = data["torrents"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap();
    for key in [
        "has_tracker_warning",
        "has_tracker_error",
        "has_other_announce_error",
    ] {
        assert_eq!(torrent[key], false, "{key}");
    }
    let state = &data["server_state"];
    assert_eq!(state["session_state"], false);
    assert_eq!(state["global_ratio"], "-");
    assert_eq!(state["alltime_ul"], 0);
    assert_eq!(state["last_external_address_v4"], "");
    assert_eq!(state["use_subcategories"], false);
    assert!(state["free_space_on_disk"].as_i64().is_some());

    let paused = rig.post("/api/v2/transfer/pauseSession", "").await;
    assert_eq!(paused.status, StatusCode::NO_CONTENT);
    let data = rig.get("/api/v2/sync/maindata").await.json();
    assert_eq!(data["server_state"]["session_state"], true);
}

// Weaver's feeds read as the client's: flat, each at the path of its name.
#[tokio::test]
async fn rss_feeds_are_added_listed_renamed_and_removed() {
    let rig = rig().await;
    let url = "http://feeds.invalid/a.xml";
    let add = |path: &'static str| {
        let rig = &rig;
        async move {
            rig.post(
                "/api/v2/rss/addFeed",
                &format!("url={}&path={path}", url_encode(url)),
            )
            .await
        }
    };
    assert_eq!(add("one").await.status, StatusCode::OK);
    let again = add("two").await;
    assert_eq!(
        (again.status, again.body.as_str()),
        (
            StatusCode::CONFLICT,
            "RSS feed with given URL already exists: http://feeds.invalid:80/…."
        )
    );
    let nested = rig
        .post(
            "/api/v2/rss/addFeed",
            &format!(
                "url={}&path=a%5Cb",
                url_encode("http://feeds.invalid/b.xml")
            ),
        )
        .await;
    assert_eq!(
        (nested.status, nested.body.as_str()),
        (
            StatusCode::CONFLICT,
            "RSS folders is not available in Weaver"
        )
    );

    let items = rig.get("/api/v2/rss/items").await.json();
    assert_eq!(
        items,
        json!({ "one": {
            "uid": "{00000000-0000-0000-0000-000000000001}",
            "url": url,
            "refreshInterval": 900,
        }})
    );
    let every = rig
        .post(
            "/api/v2/rss/setFeedRefreshInterval",
            "path=one&refreshInterval=60",
        )
        .await;
    assert_eq!(every.status, StatusCode::NO_CONTENT);

    let moved = rig
        .post("/api/v2/rss/moveItem", "itemPath=one&destPath=renamed")
        .await;
    assert_eq!(moved.status, StatusCode::OK);
    let items = rig.get("/api/v2/rss/items?withData=true").await.json();
    assert_eq!(items["renamed"]["refreshInterval"], 60);
    assert_eq!(items["renamed"]["title"], "renamed");
    assert_eq!(items["renamed"]["articles"], json!([]));

    let root = rig.post("/api/v2/rss/removeItem", "path=").await;
    assert_eq!(
        (root.status, root.body.as_str()),
        (StatusCode::CONFLICT, "Cannot delete root folder.")
    );
    let removed = rig.post("/api/v2/rss/removeItem", "path=renamed").await;
    assert_eq!(removed.status, StatusCode::OK);
    assert_eq!(rig.get("/api/v2/rss/items").await.json(), json!({}));
}

// A build without RSS feeds takes no change to one and still lists those
// stored.
#[tokio::test]
async fn a_build_without_rss_feeds_only_lists_them() {
    let mut db = Database::open_in_memory().unwrap();
    db.insert_rss_feed(&weaver_server_core::RssFeedRow {
        scripts: Vec::new(),
        id: 1,
        name: "one".into(),
        url: "http://feeds.invalid/a.xml".into(),
        enabled: true,
        poll_interval_secs: 900,
        username: None,
        password: None,
        default_category: None,
        default_metadata: vec![],
        etag: None,
        last_modified: None,
        last_polled_at: None,
        last_success_at: None,
        last_error: None,
        last_fault: None,
        consecutive_failures: 0,
    })
    .unwrap();
    db.set_rss_feeds(weaver_server_core::settings::model::RssFeeds::LeftOut);
    let rig = rig_around(
        tempfile::tempdir().unwrap(),
        db,
        None,
        None,
        RuntimeSecurityConfig::default(),
        scheduler(),
        Api::LATEST,
    );
    let stored = rig.get("/api/v2/rss/items").await.json();
    assert_eq!(stored["one"]["url"], "http://feeds.invalid/a.xml");
    let url = url_encode("http://feeds.invalid/b.xml");
    for (action, body) in [
        ("addFeed", format!("url={url}&path=two")),
        ("setFeedURL", format!("url={url}&path=one")),
        (
            "setFeedRefreshInterval",
            "path=one&refreshInterval=60".to_owned(),
        ),
        ("moveItem", "itemPath=one&destPath=two".to_owned()),
        ("refreshItem", "itemPath=one".to_owned()),
        ("removeItem", "path=one".to_owned()),
    ] {
        let refused = rig.post(&format!("/api/v2/rss/{action}"), &body).await;
        assert_eq!(
            (refused.status, refused.body.as_str()),
            (StatusCode::CONFLICT, "RSS feeds is not available in Weaver"),
            "{action}"
        );
    }
    assert_eq!(rig.get("/api/v2/rss/items").await.json(), stored);
}

// Each feed's articles are the 50 it saw last, as a read of that feed
// alone gives them.
#[tokio::test]
async fn rss_articles_are_each_feeds_last_fifty() {
    let rig = rig().await;
    for (name, url) in [
        ("one", "http://feeds.invalid/one.xml"),
        ("two", "http://feeds.invalid/two.xml"),
        ("three", "http://feeds.invalid/three.xml"),
    ] {
        let added = rig
            .post(
                "/api/v2/rss/addFeed",
                &format!("url={}&path={name}", url_encode(url)),
            )
            .await;
        assert_eq!(added.status, StatusCode::OK);
    }
    let feeds = rig.db.list_rss_feeds().unwrap();
    for (feed, count) in feeds.iter().zip([53usize, 2, 0]) {
        for item in 0..count {
            let id = (item * 7) % count;
            rig.db
                .insert_rss_seen_item(&weaver_server_core::RssSeenItemRow {
                    feed_id: feed.id,
                    item_id: format!("{}-{id:03}", feed.name),
                    item_title: format!("{} {id}", feed.name),
                    published_at: None,
                    size_bytes: None,
                    decision: weaver_server_core::RssSeenDecision::Accepted,
                    seen_at: 1_700_000_000 + (item / 10) as i64,
                    job_id: None,
                    item_url: Some(format!("http://feeds.invalid/{id}.torrent")),
                    error: None,
                })
                .unwrap();
        }
    }
    let items = rig.get("/api/v2/rss/items?withData=true").await.json();
    for feed in &feeds {
        let alone: Vec<String> = rig
            .db
            .list_rss_seen_items(Some(feed.id), Some(50))
            .unwrap()
            .into_iter()
            .map(|item| item.item_id)
            .collect();
        let shown: Vec<String> = items[&feed.name]["articles"]
            .as_array()
            .unwrap()
            .iter()
            .map(|article| article["id"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(shown, alone, "{}", feed.name);
    }
    assert_eq!(items["one"]["articles"].as_array().unwrap().len(), 50);
}

// A feed's or a blocklist's URL can carry a passkey: a key that is not an
// Admin sees the feed's scheme, host and port, an Admin sees it whole. A
// blocklist's URL is hidden from a key that only reads. A blocklist path
// reads as it is.
#[tokio::test]
async fn a_read_key_sees_no_feed_or_blocklist_passkey() {
    const FEED: &str = "https://user:pw@feeds.invalid/rss?passkey=feed5ecret";
    const LIST: &str = "https://lists.invalid:8443/level1.gz?token=list5ecret";
    const PATH: &str = "/var/lib/weaver/level1.p2p";
    const PREFERENCES: &str = "/api/v2/app/preferences";
    let rig = rig().await;
    with_control_key(&rig);
    let added = rig
        .post(
            "/api/v2/rss/addFeed",
            &format!("url={}&path=one", url_encode(FEED)),
        )
        .await;
    assert_eq!(added.status, StatusCode::OK);
    let read = |path: &'static str, key: &'static str| {
        let rig = &rig;
        async move {
            rig.send(
                Request::get(path)
                    .header("x-api-key", key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
        }
    };
    for path in ["/api/v2/rss/items", "/api/v2/rss/items?withData=true"] {
        for key in [READER, CONTROLLER] {
            let shown = read(path, key).await;
            assert!(!shown.body.contains("5ecret"), "{path} {key}");
            assert_eq!(shown.json()["one"]["url"], "https://feeds.invalid:443/…");
        }
        assert_eq!(read(path, ADMIN).await.json()["one"]["url"], FEED);
    }
    let reader = read(PREFERENCES, READER).await.json();
    let admin = read(PREFERENCES, ADMIN).await.json();
    assert_eq!(reader, admin);

    let json = format!(r#"{{"ip_filter_path":"{LIST}"}}"#);
    assert_eq!(rig.set_preferences(&json).await, StatusCode::OK);
    let reader = read(PREFERENCES, READER).await;
    assert!(!reader.body.contains("5ecret"));
    let mut reader = reader.json();
    assert_eq!(reader["ip_filter_path"], "https://lists.invalid:8443/…");
    let mut admin = read(PREFERENCES, ADMIN).await.json();
    assert_eq!(admin["ip_filter_path"], LIST);
    // Nothing else differs.
    reader.get_mut("ip_filter_path").unwrap().take();
    admin.get_mut("ip_filter_path").unwrap().take();
    assert_eq!(reader, admin);

    let json = format!(r#"{{"ip_filter_path":"{PATH}"}}"#);
    assert_eq!(rig.set_preferences(&json).await, StatusCode::OK);
    assert_eq!(
        read(PREFERENCES, READER).await.json()["ip_filter_path"],
        PATH
    );
}

// A blocklist address that links a secret is an Admin's: only an Admin key
// names one or reads the name, none reads the value, and a lesser key that
// writes back what it read changes nothing.
#[tokio::test]
async fn a_blocklist_secret_is_an_admin_keys() {
    const PREFERENCES: &str = "/api/v2/app/preferences";
    const NAMED: &str = "https://lists.invalid/level1.gz?token={secret:Token}";
    let rig = rig().await;
    with_control_key(&rig);
    let token = rig.db.create_secret("Token", "list5ecret").unwrap().id;
    let set = async |path: &str, key: &str| {
        let json = url_encode(&json!({ "ip_filter_path": path }).to_string());
        rig.post_as("/api/v2/app/setPreferences", &format!("json={json}"), key)
            .await
    };
    let path = async |key: &str| {
        let read = rig
            .send(
                Request::get(PREFERENCES)
                    .header("x-api-key", key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
        assert!(!read.body.contains("5ecret") && !read.body.contains(&token));
        read.json()["ip_filter_path"].clone()
    };
    let saved = async || rig.config.read().await.torrent.blocklist.clone();

    assert_eq!(set(NAMED, CONTROLLER).await.status, StatusCode::FORBIDDEN);
    let unknown = "https://lists.invalid/{secret:Nobody}";
    assert_eq!(set(unknown, ADMIN).await.status, StatusCode::BAD_REQUEST);
    assert_eq!(saved().await, None);

    assert_eq!(set(NAMED, ADMIN).await.status, StatusCode::OK);
    let stored = format!("https://lists.invalid/level1.gz?token={{secret:{token}}}");
    assert_eq!(saved().await.as_ref(), Some(&stored));
    assert_eq!(path(ADMIN).await, NAMED);
    let redacted = path(CONTROLLER).await;
    assert_eq!(redacted, "https://lists.invalid:443/…");
    assert_eq!(path(READER).await, redacted);

    assert_eq!(
        set(redacted.as_str().unwrap(), CONTROLLER).await.status,
        StatusCode::OK
    );
    assert_eq!(saved().await, Some(stored));
    assert!(rig.db.delete_secret(&token).is_err());
}

// The blocklist's address or path is an Admin's to change and, where it is a
// URL, to read whole. A lesser key that writes back what it read changes
// nothing and is not refused.
#[tokio::test]
async fn the_blocklist_address_is_an_admin_keys() {
    const PREFERENCES: &str = "/api/v2/app/preferences";
    const LIST: &str = "https://lists.invalid:8443/level1.gz?token=list5ecret";
    const OTHER: &str = "https://other.invalid/level1.gz";
    const PATH: &str = "/var/lib/weaver/level1.p2p";
    let rig = rig().await;
    with_control_key(&rig);
    let set = async |path: &str, key: &str| {
        let json = url_encode(&json!({ "ip_filter_path": path }).to_string());
        rig.post_as("/api/v2/app/setPreferences", &format!("json={json}"), key)
            .await
            .status
    };
    let path = async |key: &str| {
        let read = rig
            .send(
                Request::get(PREFERENCES)
                    .header("x-api-key", key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
        read.json()["ip_filter_path"].clone()
    };
    let saved = async || rig.config.read().await.torrent.blocklist.clone();

    // None is saved yet: a lesser key sets none.
    assert_eq!(set(LIST, CONTROLLER).await, StatusCode::FORBIDDEN);
    assert_eq!(set(PATH, CONTROLLER).await, StatusCode::FORBIDDEN);
    assert_eq!(saved().await, None);

    assert_eq!(set(LIST, ADMIN).await, StatusCode::OK);
    assert_eq!(path(ADMIN).await, LIST);
    let redacted = path(CONTROLLER).await;
    assert_eq!(redacted, "https://lists.invalid:8443/…");
    assert_eq!(path(READER).await, redacted);
    assert_eq!(
        set(redacted.as_str().unwrap(), CONTROLLER).await,
        StatusCode::OK
    );
    assert_eq!(saved().await.as_deref(), Some(LIST));
    for other in [OTHER, PATH] {
        assert_eq!(set(other, CONTROLLER).await, StatusCode::FORBIDDEN);
        assert_eq!(saved().await.as_deref(), Some(LIST));
    }

    // A path reads as it is, and is no more a lesser key's to change.
    assert_eq!(set(PATH, ADMIN).await, StatusCode::OK);
    assert_eq!(path(CONTROLLER).await, PATH);
    assert_eq!(set(PATH, CONTROLLER).await, StatusCode::OK);
    assert_eq!(set(OTHER, CONTROLLER).await, StatusCode::FORBIDDEN);
    assert_eq!(saved().await.as_deref(), Some(PATH));
}

// A feed added without a path is named by its url's scheme, host and port,
// a second of that host by its id too, and no refusal repeats a url's key.
#[tokio::test]
async fn a_feed_name_and_refusal_carry_no_url_key() {
    const ONE: &str = "https://feeds.invalid/rss?apikey=one5ecret";
    const TWO: &str = "https://feeds.invalid/rss?apikey=two5ecret";
    let rig = rig().await;
    let add = |url: &'static str| {
        let rig = &rig;
        async move {
            rig.post(
                "/api/v2/rss/addFeed",
                &format!("url={}&path=", url_encode(url)),
            )
            .await
        }
    };
    assert_eq!(add(ONE).await.status, StatusCode::OK);
    assert_eq!(add(TWO).await.status, StatusCode::OK);
    let names: Vec<String> = rig
        .db
        .list_rss_feeds()
        .unwrap()
        .into_iter()
        .map(|feed| feed.name)
        .collect();
    assert_eq!(
        names,
        [
            "https://feeds.invalid:443/…",
            "https://feeds.invalid:443/… (2)"
        ]
    );
    let again = add(ONE).await;
    assert_eq!(again.status, StatusCode::CONFLICT);
    assert!(!again.body.contains("5ecret"), "{}", again.body);
    let invalid = add("https://feeds.invalid:bad/rss?apikey=bad5ecret").await;
    assert_eq!(
        (invalid.status, invalid.body.as_str()),
        (StatusCode::CONFLICT, "Invalid RSS feed URL: ….")
    );
}

// An article's link is its download link, which can carry a site's key
// or a tracker's passkey: a key that is not an Admin sees its scheme, host
// and port, and of a magnet only its scheme. An Admin sees it whole.
#[tokio::test]
async fn a_read_key_sees_no_article_link_passkey() {
    const FILES: &str = "https://files.invalid/api?t=get&id=1&apikey=item5ecret";
    const MAGNET: &str = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567\
        &tr=https%3A%2F%2Ftracker.invalid%2Fmagnet5ecret%2Fannounce";
    const PATH: &str = "/api/v2/rss/items?withData=true";
    let rig = rig().await;
    with_control_key(&rig);
    let added = rig
        .post(
            "/api/v2/rss/addFeed",
            &format!("url={}&path=one", url_encode("https://feeds.invalid/rss")),
        )
        .await;
    assert_eq!(added.status, StatusCode::OK);
    let feed = rig.db.list_rss_feeds().unwrap().remove(0);
    for (seen_at, (item_id, url)) in [("files", FILES), ("magnet", MAGNET)]
        .into_iter()
        .enumerate()
    {
        rig.db
            .insert_rss_seen_item(&weaver_server_core::RssSeenItemRow {
                feed_id: feed.id,
                item_id: item_id.to_owned(),
                item_title: item_id.to_owned(),
                published_at: None,
                size_bytes: None,
                decision: weaver_server_core::RssSeenDecision::Accepted,
                seen_at: 1_700_000_000 + seen_at as i64,
                job_id: None,
                item_url: Some(url.to_owned()),
                error: None,
            })
            .unwrap();
    }
    let read = |key: &'static str| {
        let rig = &rig;
        async move {
            rig.send(
                Request::get(PATH)
                    .header("x-api-key", key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
        }
    };
    let id = |item_id: &str| rig.db.rss_seen_item_key(item_id);
    let links = |body: &Value| -> Vec<(String, Value, Value)> {
        body["one"]["articles"]
            .as_array()
            .unwrap()
            .iter()
            .map(|article| {
                (
                    article["id"].as_str().unwrap().to_owned(),
                    article["torrentURL"].clone(),
                    article["link"].clone(),
                )
            })
            .collect()
    };

    for key in [READER, CONTROLLER] {
        let reader = read(key).await;
        assert!(!reader.body.contains("5ecret"), "{key} {}", reader.body);
        assert!(!reader.body.contains("tr="), "{key} {}", reader.body);
        // An article's id is its keyed digest: a feed often gives the
        // link as the id.
        assert!(!reader.body.contains("\"id\":\"files\""), "{key}");
        let shown: std::collections::BTreeMap<String, (Value, Value)> = links(&reader.json())
            .into_iter()
            .map(|(id, url, link)| (id, (url, link)))
            .collect();
        assert_eq!(
            shown,
            [
                (
                    id("files"),
                    (
                        json!("https://files.invalid:443/…"),
                        json!("https://files.invalid:443/…"),
                    ),
                ),
                (id("magnet"), (json!("magnet:…"), json!("magnet:…"))),
            ]
            .into(),
            "{key}"
        );
    }

    let admin = read(ADMIN).await;
    let shown: std::collections::BTreeMap<String, (Value, Value)> = links(&admin.json())
        .into_iter()
        .map(|(id, url, link)| (id, (url, link)))
        .collect();
    assert_eq!(
        shown,
        [
            (id("files"), (json!(FILES), json!(FILES))),
            (id("magnet"), (json!(MAGNET), json!(MAGNET))),
        ]
        .into()
    );
}

// The client's RSS rule reads a read key may call are not offered, so they
// carry no link or URL to either key.
#[tokio::test]
async fn rss_rule_reads_carry_no_link() {
    let rig = rig().await;
    for path in [
        "/api/v2/rss/rules",
        "/api/v2/rss/matchingArticles?ruleName=any",
        "/api/v2/rss/exportRules",
    ] {
        for key in [READER, ADMIN] {
            let answer = rig
                .send(
                    Request::get(path)
                        .header("x-api-key", key)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await;
            assert_ne!(answer.status, StatusCode::OK, "{path}");
            assert!(!answer.body.contains("://"), "{path}: {}", answer.body);
        }
    }
}

// A category's save path and share limits are set where it is created and
// edited, and read back as the client reads them.
#[tokio::test]
async fn a_categorys_options_are_set_and_read_back() {
    let rig = rig().await;
    // A whole path as the platform writes one: with no drive, Windows reads
    // it against the drive of the complete folder.
    let (sent, saved) = if cfg!(windows) {
        ("C%3A%2Fmedia%2Ftv", "C:/media/tv")
    } else {
        ("%2Fmedia%2Ftv", "/media/tv")
    };
    let created = rig
        .post(
            "/api/v2/torrents/createCategory",
            &format!("category=tv&savePath={sent}&ratioLimit=2&shareLimitAction=Stop"),
        )
        .await;
    assert_eq!(created.status, StatusCode::OK);
    let tv = &rig.get("/api/v2/torrents/categories").await.json()["tv"];
    assert_eq!(tv["savePath"], saved);
    assert_eq!(tv["ratio_limit"], 2.0);
    assert_eq!(tv["seeding_time_limit"], -2);
    assert_eq!(tv["share_limit_action"], "Stop");

    let edited = rig
        .post("/api/v2/torrents/editCategory", "category=tv&ratioLimit=-2")
        .await;
    assert_eq!(edited.status, StatusCode::OK);
    let tv = &rig.get("/api/v2/torrents/categories").await.json()["tv"];
    assert_eq!(tv["ratio_limit"], -2);
    assert_eq!(tv["savePath"], saved);

    let missing = rig
        .post("/api/v2/torrents/editCategory", "category=film")
        .await;
    assert_eq!(
        (missing.status, missing.body.as_str()),
        (StatusCode::NOT_FOUND, "Category does not exist")
    );
}

// `torrents/info` reads its hashes, category, privacy and page from the
// torrents' records and builds the views it sends alone: each answer is the
// rows of the whole list, filtered, sorted and paged as the client asks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn torrents_info_filters_and_pages_as_the_whole_list() {
    let rig = rig().await;
    rig.post("/api/v2/torrents/createCategory", "category=tv")
        .await;
    for index in 0..45 {
        let category = if index % 2 == 0 { "tv" } else { "" };
        let tags = if index % 5 == 0 { "hd" } else { "" };
        rig.add_file(
            &metainfo(&format!("{index:02}.mkv"), 3000, index % 3 == 0),
            &[("stopped", "true"), ("category", category), ("tags", tags)],
        )
        .await;
    }
    // A row without the fields that move with the clock alone.
    let steady = |rows: Value| -> Vec<Value> {
        rows.as_array()
            .unwrap()
            .iter()
            .cloned()
            .map(|mut row| {
                for key in [
                    "eta",
                    "popularity",
                    "seen_complete",
                    "time_active",
                    "seeding_time",
                    "last_activity",
                    "reannounce",
                ] {
                    row.as_object_mut().unwrap().remove(key);
                }
                row
            })
            .collect()
    };
    // Each torrent past checking what was saved of it, so that no read
    // below sees one torrent checking that another read saw stopped.
    let service = rig.context.inner.torrents.as_ref().unwrap();
    let snapshot = service.snapshot();
    let mut revision = snapshot.subscribe();
    loop {
        revision.borrow_and_update();
        let (_, rows) = snapshot.every();
        if rows.len() == 45
            && rows
                .iter()
                .all(|row| row.view.state != TorrentState::CheckingResumeData)
        {
            break;
        }
        revision.changed().await.unwrap();
    }
    let all = steady(rig.get("/api/v2/torrents/info").await.json());
    assert_eq!(all.len(), 45);
    let hashes: Vec<String> = all
        .iter()
        .step_by(4)
        .map(|row| row["hash"].as_str().unwrap().to_uppercase())
        .collect();
    let named = format!("{}|nothex|{}", hashes.join("|"), "ab".repeat(20));
    let is_named = |row: &Value| {
        hashes
            .iter()
            .any(|hash| hash.eq_ignore_ascii_case(row["hash"].as_str().unwrap()))
    };
    let page = |rows: Vec<Value>, offset: usize, limit: usize| -> Vec<Value> {
        rows.into_iter().skip(offset).take(limit).collect()
    };
    let only = |keep: &dyn Fn(&Value) -> bool| -> Vec<Value> {
        all.iter().filter(|row| keep(row)).cloned().collect()
    };
    let cases: Vec<(String, Vec<Value>)> = vec![
        (format!("hashes={named}"), only(&is_named)),
        ("limit=7&offset=5".into(), page(all.clone(), 5, 7)),
        ("offset=-4".into(), page(all.clone(), 41, 45)),
        ("offset=60&limit=3".into(), Vec::new()),
        ("limit=-1&offset=40".into(), page(all.clone(), 40, 45)),
        (
            "category=TV&private=true&limit=3&offset=1".into(),
            page(
                only(&|row| row["category"] == "tv" && row["private"] == true),
                1,
                3,
            ),
        ),
        (
            format!("hashes={named}&category="),
            only(&|row| is_named(row) && row["category"] == ""),
        ),
        ("filter=all&limit=5".into(), page(all.clone(), 0, 5)),
        (
            "filter=stopped&limit=5&offset=2".into(),
            page(
                only(&|row| matches!(row["state"].as_str(), Some("stoppedDL" | "stoppedUP"))),
                2,
                5,
            ),
        ),
        (
            "tag=hd&private=false".into(),
            only(&|row| row["tags"] == "hd" && row["private"] == false),
        ),
        (
            "sort=added_on&limit=6&offset=3".into(),
            page(all.clone(), 3, 6),
        ),
        (
            format!("hashes={named}&limit=2&offset=1"),
            page(only(&is_named), 1, 2),
        ),
        ("offset=-50&limit=2".into(), page(all.clone(), 0, 2)),
        ("sort=name&reverse=true&limit=4".into(), {
            let mut sorted = all.clone();
            sorted.reverse();
            page(sorted, 0, 4)
        }),
    ];
    for (query, old) in cases {
        let rows = steady(
            rig.get(&format!("/api/v2/torrents/info?{query}"))
                .await
                .json(),
        );
        assert_eq!(rows, old, "{query}");
    }
    // The names were given in the order the torrents were added.
    assert_eq!(all[0]["name"], "00.mkv");
    assert_eq!(all[44]["name"], "44.mkv");
}

// A group the client does not have, and an action a group of its does not,
// each answer the client's own words.
#[tokio::test]
async fn an_endpoint_the_client_does_not_have_answers_in_its_words() {
    let rig = rig().await;
    for (path, body) in [
        ("/api/v2/nosuch/version", "Not Found"),
        ("/api/v2/App/version", "Not Found"),
        ("/api/v2/app/nosuch", "Endpoint does not exist"),
        ("/api/v2/torrents/Info", "Endpoint does not exist"),
    ] {
        let reply = rig.get(path).await;
        assert_eq!(reply.status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(reply.body, body, "{path}");
    }
}

// A form and a multipart body give their fields, by a content type of any
// case; a body of another type gives none.
#[tokio::test]
async fn a_body_gives_its_fields_by_its_content_type() {
    let rig = rig().await;
    let part = "--b\r\nContent-Disposition: form-data; name=\"tags\"\r\n\r\npart\r\n--b--\r\n";
    for (content_type, body, tags) in [
        ("text/plain", "tags=plain", "[]"),
        (
            "application/x-www-form-urlencoded; charset=UTF-8",
            "tags=form",
            r#"["form"]"#,
        ),
        (
            "Multipart/Form-Data; boundary=b",
            part,
            r#"["form","part"]"#,
        ),
    ] {
        rig.send(
            Request::post("/api/v2/torrents/createTags")
                .header("x-api-key", ADMIN)
                .header(header::CONTENT_TYPE, content_type)
                .body(Body::from(body))
                .unwrap(),
        )
        .await;
        let made = rig.get("/api/v2/torrents/tags").await;
        assert_eq!(made.body, tags, "{content_type}");
    }
}

#[test]
fn a_feed_article_date_is_written_with_a_numeric_utc_offset() {
    assert_eq!(
        super::article_date(1_767_323_045),
        "Fri, 2 Jan 2026 03:04:05 +0000"
    );
    assert_eq!(super::article_date(i64::MAX), "");
}

mod creator;
mod cross_seed_tools;
mod rows;

// Every action qBittorrent 5.3.0 takes only as a POST
// (`WebApplication::m_allowedMethod`, src/webui/webapplication.h:153-238).
const POST_ONLY_IN_THE_CLIENT: [(&str, &str); 85] = [
    ("app", "deleteAPIKey"),
    ("app", "rotateAPIKey"),
    ("app", "sendTestEmail"),
    ("app", "setCookies"),
    ("app", "setPreferences"),
    ("app", "shutdown"),
    ("auth", "login"),
    ("auth", "logout"),
    ("clientdata", "store"),
    ("rss", "addFeed"),
    ("rss", "addFolder"),
    ("rss", "cloneRule"),
    ("rss", "importRules"),
    ("rss", "markAsRead"),
    ("rss", "moveItem"),
    ("rss", "refreshItem"),
    ("rss", "removeItem"),
    ("rss", "removeRule"),
    ("rss", "renameRule"),
    ("rss", "setFeedRefreshInterval"),
    ("rss", "setFeedURL"),
    ("rss", "setRule"),
    ("search", "delete"),
    ("search", "downloadTorrent"),
    ("search", "enablePlugin"),
    ("search", "installPlugin"),
    ("search", "start"),
    ("search", "stop"),
    ("search", "uninstallPlugin"),
    ("search", "updatePlugins"),
    ("torrentcreator", "addTask"),
    ("torrentcreator", "deleteTask"),
    ("torrents", "add"),
    ("torrents", "addPeers"),
    ("torrents", "addTags"),
    ("torrents", "addTrackers"),
    ("torrents", "addWebSeeds"),
    ("torrents", "bottomPrio"),
    ("torrents", "createCategory"),
    ("torrents", "createTags"),
    ("torrents", "decreasePrio"),
    ("torrents", "delete"),
    ("torrents", "deleteTags"),
    ("torrents", "editCategory"),
    ("torrents", "editTracker"),
    ("torrents", "editWebSeed"),
    ("torrents", "fetchMetadata"),
    ("torrents", "filePrio"),
    ("torrents", "increasePrio"),
    ("torrents", "parseMetadata"),
    ("torrents", "reannounce"),
    ("torrents", "recheck"),
    ("torrents", "removeCategories"),
    ("torrents", "removeTags"),
    ("torrents", "removeTrackers"),
    ("torrents", "removeWebSeeds"),
    ("torrents", "rename"),
    ("torrents", "renameFile"),
    ("torrents", "renameFolder"),
    ("torrents", "setAutoManagement"),
    ("torrents", "setCategory"),
    ("torrents", "setComment"),
    ("torrents", "setDownloadLimit"),
    ("torrents", "setDownloadPath"),
    ("torrents", "setForceStart"),
    ("torrents", "setLocation"),
    ("torrents", "setSavePath"),
    ("torrents", "setShareLimits"),
    ("torrents", "setSSLParameters"),
    ("torrents", "setSuperSeeding"),
    ("torrents", "setTags"),
    ("torrents", "setUploadLimit"),
    ("torrents", "start"),
    ("torrents", "stop"),
    ("torrents", "toggleFirstLastPiecePrio"),
    ("torrents", "toggleSequentialDownload"),
    ("torrents", "topPrio"),
    ("transfer", "banPeers"),
    ("transfer", "pauseSession"),
    ("transfer", "resumeSession"),
    ("transfer", "setDownloadLimit"),
    ("transfer", "setSpeedLimits"),
    ("transfer", "setSpeedLimitsMode"),
    ("transfer", "setUploadLimit"),
    ("transfer", "toggleSpeedLimitsMode"),
];

// A change is taken only as a POST: any other method is refused before the
// change is made, as the client refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_by_any_method_but_post_is_not_allowed() {
    let rig = rig().await;
    rig.add_file(&metainfo("one.mkv", 3000, false), &[]).await;
    let hash = rig.torrents().await[0]["hash"].as_str().unwrap().to_owned();
    let state = |torrents: Vec<Value>| torrents[0]["state"].clone();
    let before = state(rig.torrents().await);
    assert_ne!(before, "stoppedDL");
    for (group, action) in POST_ONLY_IN_THE_CLIENT {
        for method in [Method::GET, Method::HEAD, Method::PUT, Method::DELETE] {
            let path = format!("/api/v2/{group}/{action}?hashes={hash}");
            let reply = rig
                .send(
                    Request::builder()
                        .method(method.clone())
                        .uri(&path)
                        .header("x-api-key", ADMIN)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await;
            assert_eq!(
                reply.status,
                StatusCode::METHOD_NOT_ALLOWED,
                "{method} {path}"
            );
        }
    }
    assert_eq!(state(rig.torrents().await), before);
    // The same change sent as a POST is made.
    assert_eq!(
        rig.post("/api/v2/torrents/stop", &format!("hashes={hash}"))
            .await
            .status,
        StatusCode::OK
    );
    assert_eq!(state(rig.torrents().await), "stoppedDL");
}

// A read is taken as a GET, a POST or a HEAD, and nothing else.
#[tokio::test]
async fn a_read_takes_get_post_or_head() {
    let rig = rig().await;
    let path = "/api/v2/app/version";
    for (method, status) in [
        (Method::GET, StatusCode::OK),
        (Method::POST, StatusCode::OK),
        (Method::HEAD, StatusCode::OK),
        (Method::PUT, StatusCode::METHOD_NOT_ALLOWED),
        (Method::DELETE, StatusCode::METHOD_NOT_ALLOWED),
        (Method::PATCH, StatusCode::METHOD_NOT_ALLOWED),
    ] {
        let reply = rig
            .send(
                Request::builder()
                    .method(method.clone())
                    .uri(path)
                    .header("x-api-key", ADMIN)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
        assert_eq!(reply.status, status, "{method}");
    }
}

// While the stored torrents are still being read at start, an answer or an
// action over every torrent is 503, never some of them as all; one that
// names its torrents, or takes a page of the list, is answered from the
// table, and reads only the torrents it names. An add to the top of the
// queue made meanwhile is at the top once the last is in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn answers_over_every_torrent_wait_for_the_load() {
    let before = rig().await;
    for name in ["one.mkv", "two.mkv", "three.mkv"] {
        let added = before.add_file(&metainfo(name, 3000, false), &[]).await;
        assert_eq!(added.status, StatusCode::OK);
    }
    let rows = before.torrents().await;
    let hash = |name: &str| {
        rows.iter().find(|row| row["name"] == name).unwrap()["hash"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let (one, two) = (hash("one.mkv"), hash("two.mkv"));
    let (rig, torrents) = rig_loading(before).await;

    // Every torrent, or more than a page of them: not yet.
    for path in [
        "/api/v2/torrents/info",
        "/api/v2/torrents/info?category=films",
        "/api/v2/torrents/info?filter=downloading",
        "/api/v2/torrents/info?limit=501",
        "/api/v2/torrents/info?offset=1",
        "/api/v2/torrents/count",
        "/api/v2/sync/maindata",
        "/api/v2/sync/maindata?rid=1",
        "/api/v2/transfer/info",
        "/api/v2/torrents/uploadLimit?hashes=all",
    ] {
        let reply = rig.get(path).await;
        assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert!(reply.body.contains("loading"), "{path}: {}", reply.body);
    }
    for (path, form) in [
        ("/api/v2/torrents/delete", "hashes=all&deleteFiles=false"),
        ("/api/v2/torrents/setForceStart", "hashes=all&value=true"),
        ("/api/v2/torrents/recheck", "hashes=all"),
        ("/api/v2/torrents/reannounce", "hashes=all"),
        ("/api/v2/torrents/topPrio", "hashes=all"),
        ("/api/v2/torrents/setCategory", "hashes=all&category="),
        ("/api/v2/torrents/setUploadLimit", "hashes=all&limit=1024"),
        ("/api/v2/transfer/banPeers", "peers=127.0.0.3%3A6881"),
    ] {
        let reply = rig.post(path, form).await;
        assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
    }
    // A stop or a start of them all is one hold over the torrents, here
    // or not: it needs none of them.
    for action in ["stop", "start"] {
        assert_eq!(
            rig.post(&format!("/api/v2/torrents/{action}"), "hashes=all")
                .await
                .status,
            StatusCode::OK
        );
    }
    // None of them read a torrent, and none was acted on.
    assert_eq!(torrents.count().await, 0);
    assert_eq!(rig.db.list_torrents().unwrap().len(), 3);

    // A torrent named is read, that one alone, and acted on.
    let named = rig
        .get(&format!("/api/v2/torrents/info?hashes={one}"))
        .await;
    assert_eq!(named.status, StatusCode::OK);
    let named = named.json();
    assert_eq!(named.as_array().unwrap().len(), 1);
    assert_eq!(named[0]["name"], "one.mkv");
    assert_eq!(torrents.count().await, 1);
    assert_eq!(
        rig.get(&format!("/api/v2/torrents/properties?hash={one}"))
            .await
            .status,
        StatusCode::OK
    );
    assert_eq!(
        rig.post("/api/v2/torrents/stop", &format!("hashes={one}"))
            .await
            .status,
        StatusCode::OK
    );
    // A page of the list reads the torrents it shows.
    let paged = rig.get("/api/v2/torrents/info?limit=2").await;
    assert_eq!(paged.status, StatusCode::OK);
    let paged = paged.json();
    let names: Vec<&str> = paged
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["one.mkv", "two.mkv"]);
    assert_eq!(names.len(), torrents.count().await);
    // A move, and an add to the top, asked for now.
    assert_eq!(
        rig.post("/api/v2/torrents/topPrio", &format!("hashes={two}"))
            .await
            .status,
        StatusCode::OK
    );
    let added = rig
        .add_file(
            &metainfo("four.mkv", 3000, false),
            &[("addToTopOfQueue", "true")],
        )
        .await;
    assert_eq!(added.status, StatusCode::OK);

    torrents.hold_load(false);
    torrents.loaded().await;
    assert_eq!(rig.get("/api/v2/torrents/count").await.body, "4");
    assert_eq!(
        rig.get("/api/v2/sync/maindata").await.status,
        StatusCode::OK
    );
    assert_eq!(
        rig.get("/api/v2/transfer/info").await.status,
        StatusCode::OK
    );
    let rows = rig.torrents().await;
    let mut order: Vec<(i64, &str)> = rows
        .iter()
        .map(|row| {
            (
                row["priority"].as_i64().unwrap(),
                row["name"].as_str().unwrap(),
            )
        })
        .collect();
    order.sort_unstable();
    // The stopped one keeps its place among those still downloading.
    assert_eq!(
        order.iter().map(|(_, name)| *name).collect::<Vec<_>>(),
        ["four.mkv", "two.mkv", "one.mkv", "three.mkv"]
    );
    assert_eq!(
        rig.post("/api/v2/torrents/stop", "hashes=all").await.status,
        StatusCode::OK
    );
}

// Stopping or starting every torrent here ends a timed pause of them set in
// Weaver, so its deadline lifts nothing later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_torrent_stopped_or_started_here_ends_a_timed_pause() {
    use weaver_server_core::jobs::{HoldOrigin, HoldOwner};
    let rig = rig().await;
    let class = weaver_server_core::torrents::CLASS;
    let coordinator = &rig.context.inner.scheduled_resume;
    let in_an_hour = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3600;
    for (path, held) in [
        ("/api/v2/torrents/start", false),
        ("/api/v2/torrents/stop", true),
        ("/api/v2/transfer/resumeSession", false),
        ("/api/v2/transfer/pauseSession", true),
    ] {
        coordinator
            .pause_class_until(class, in_an_hour)
            .await
            .unwrap();
        let body = if path.contains("/torrents/") {
            "hashes=all"
        } else {
            ""
        };
        let status = rig.post(path, body).await.status;
        assert!(status.is_success(), "{path}: {status}");
        assert_eq!(coordinator.class_resume_at(class).await, 0, "{path}");
        assert_eq!(
            rig.context
                .inner
                .handle
                .state()
                .holds()
                .held_by(HoldOrigin::Manual, HoldOwner::Class(class)),
            held,
            "{path}"
        );
    }
}

#[tokio::test]
async fn preferences_and_bans_rollback_combined_preferences_on_failure() {
    use weaver_server_core::persistence::sql_runtime::SqlRuntime;
    let rig = rig().await;
    let before = rig.db.load_config().unwrap();
    let config = rig.config.read().await.clone();
    let store = rig.db.datastore();
    SqlRuntime::run_in_transaction(&store, WriteLabel::Test, |tx| {
        Box::pin(async move {
            tx.execute(
                "CREATE TRIGGER reject_share_limit BEFORE INSERT ON settings
                 WHEN NEW.key LIKE 'seeding.%'
                 BEGIN SELECT RAISE(ABORT, 'refused'); END",
                &[],
            )
            .await
        })
    })
    .await
    .unwrap();
    let status = rig
        .set_preferences(r#"{"webtorrent_stun_server":"","max_ratio":1.5,"dl_limit":6789}"#)
        .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let disk = rig.db.load_config().unwrap();
    assert_eq!(disk.torrent, before.torrent);
    assert_eq!(disk.bandwidth, before.bandwidth);
    assert_eq!(disk.seeding, before.seeding);
    let live = rig.config.read().await;
    assert_eq!(live.torrent, config.torrent);
    assert_eq!(live.bandwidth, config.bandwidth);
    assert_eq!(live.seeding, config.seeding);
}

#[tokio::test]
async fn preferences_and_bans_keep_config_readable_while_persisting() {
    let rig = rig().await;
    // Hold the same mutation guard GraphQL holds between its commit and publication.
    let updating = weaver_server_core::settings::service::SETTINGS_MUTATION_GUARD
        .lock()
        .await;
    let snapshot = rig.config.read().await;
    let mut changed = snapshot.torrent.clone();
    changed.webrtc = !changed.webrtc;
    rig.db.save_torrent_config(&changed).unwrap();
    let ips = ["192.0.2.10".parse().unwrap()];
    let mut banning = std::pin::pin!(ban_session_wide(&rig.context, &ips));
    std::future::poll_fn(|cx| {
        assert!(banning.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert!(
        rig.config.try_read().is_ok(),
        "queued a write before saving"
    );
    drop(snapshot);
    rig.config.write().await.torrent = changed.clone();
    drop(updating);
    banning.await.unwrap();
    assert_eq!(
        rig.set_preferences(r#"{"webtorrent_stun_server":""}"#)
            .await,
        StatusCode::OK
    );
    let disk = rig.db.load_config().unwrap().torrent;
    assert_eq!(disk.webrtc, changed.webrtc);
    assert!(disk.banned_ips.contains(&ips[0].to_string()));
    assert!(disk.stun_server.is_empty());
    assert_eq!(rig.config.read().await.torrent.banned_ips, disk.banned_ips);
}

// A refused seeding policy answers in the settings' own words.
#[test]
fn a_refused_seeding_policy_keeps_its_released_words() {
    for (fault, words) in [
        (
            SeedingPolicyFault::NeverOff,
            "a seeding mode, action and seed-time counting are set or inherited, never off",
        ),
        (
            SeedingPolicyFault::Ratio,
            "a ratio goal must be zero or more",
        ),
    ] {
        assert_eq!(PreferenceRefused::Seeding(fault).to_string(), words);
    }
}

// The global share limits are written as qBittorrent's `setPreferences`
// takes them and read back as written; a goal switched off, or negative, is
// none, and an action past 3 is stop. Several keys land together or not at
// all, and a key with no setting changes nothing. Only an admin key may
// name them: a control key that names one is refused whole, rates included,
// and keeps the rest of `setPreferences`.
#[tokio::test]
async fn preferences_write_the_global_share_limits() {
    let (rig, _, _) = rig_with_a_control_key().await;
    let read = |key: &'static str| {
        let rig = &rig;
        async move { rig.get("/api/v2/app/preferences").await.json()[key].clone() }
    };
    for (json, key, expected) in [
        (r#"{"max_ratio":1.5}"#, "max_ratio", json!(1.5)),
        (r#"{"max_ratio_enabled":true}"#, "max_ratio", json!(1.5)),
        (
            r#"{"max_ratio_enabled":false}"#,
            "max_ratio_enabled",
            json!(false),
        ),
        (r#"{"max_ratio":-3}"#, "max_ratio", json!(-1.0)),
        (r#"{"max_ratio":0}"#, "max_ratio_enabled", json!(true)),
        (r#"{"max_seeding_time":90}"#, "max_seeding_time", json!(90)),
        (
            r#"{"max_seeding_time_enabled":false}"#,
            "max_seeding_time",
            json!(-1),
        ),
        (
            r#"{"max_seeding_time":-7}"#,
            "max_seeding_time_enabled",
            json!(false),
        ),
        (
            r#"{"max_inactive_seeding_time":30}"#,
            "max_inactive_seeding_time",
            json!(30),
        ),
        (
            r#"{"max_inactive_seeding_time_enabled":false}"#,
            "max_inactive_seeding_time",
            json!(-1),
        ),
        (
            r#"{"share_limits_mode":"MatchAll"}"#,
            "share_limits_mode",
            json!("MatchAll"),
        ),
        (
            r#"{"share_limits_mode":"Default"}"#,
            "share_limits_mode",
            json!("MatchAny"),
        ),
        (r#"{"max_ratio_act":1}"#, "max_ratio_act", json!(1)),
        (r#"{"max_ratio_act":2}"#, "max_ratio_act", json!(2)),
        (r#"{"max_ratio_act":3}"#, "max_ratio_act", json!(3)),
        (r#"{"max_ratio_act":9}"#, "max_ratio_act", json!(0)),
    ] {
        assert_eq!(rig.set_preferences(json).await, StatusCode::OK, "{json}");
        assert_eq!(read(key).await, expected, "{json}");
    }
    // Saved, and in force for torrents.
    let saved = rig.config.read().await.seeding;
    assert_eq!(rig.db.load_config().unwrap().seeding, saved);
    let torrents = rig.context.inner.torrents.as_ref().unwrap();
    assert_eq!(torrents.settings().seeding, saved);

    // All of them at once.
    let all = r#"{"max_ratio_enabled":true,"max_ratio":2.5,"max_seeding_time_enabled":true,"max_seeding_time":60,"max_inactive_seeding_time_enabled":true,"max_inactive_seeding_time":15,"share_limits_mode":"MatchAll","max_ratio_act":2}"#;
    assert_eq!(rig.set_preferences(all).await, StatusCode::OK);
    let written = rig.config.read().await.seeding.unwrap();
    assert_eq!(
        written,
        SeedingPolicy {
            ratio_goal: Leaf::Set(2.5),
            seed_time_goal_minutes: Leaf::Set(60),
            inactive_goal_minutes: Leaf::Set(15),
            mode: Leaf::Set(SeedingGoalMode::All),
            action: Leaf::Set(SeedingAction::SuperSeed),
            ..written
        }
    );
    assert_eq!(rig.db.load_config().unwrap().seeding, Some(written));

    // A key with no setting here changes nothing.
    assert_eq!(
        rig.set_preferences(r#"{"max_active_uploads":3}"#).await,
        StatusCode::OK
    );
    assert_eq!(rig.config.read().await.seeding, Some(written));
    assert_eq!(rig.db.load_config().unwrap().seeding, Some(written));

    // One value not a number refuses the request: nothing of it is taken.
    let bandwidth = rig.config.read().await.bandwidth;
    assert_eq!(
        rig.set_preferences(r#"{"max_ratio_act":0,"max_ratio":"lots","dl_limit":4096}"#)
            .await,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(rig.config.read().await.seeding, Some(written));
    assert_eq!(rig.config.read().await.bandwidth, bandwidth);

    let rates = rig.config.read().await.bandwidth;
    for json in [
        r#"{"max_ratio":9}"#,
        r#"{"max_ratio_act":2,"dl_limit":8192}"#,
        r#"{"share_limits_mode":"MatchAll","up_limit":8192}"#,
        r#"{"max_inactive_seeding_time_enabled":true,"dl_limit":8192}"#,
    ] {
        let form = format!("json={}", url_encode(json));
        for key in [READER, CONTROLLER] {
            let refused = rig.post_as("/api/v2/app/setPreferences", &form, key).await;
            assert_eq!(refused.status, StatusCode::FORBIDDEN, "{json}");
        }
        assert_eq!(rig.config.read().await.seeding, Some(written), "{json}");
        assert_eq!(rig.config.read().await.bandwidth, rates, "{json}");
        assert_eq!(
            rig.db.load_config().unwrap().seeding,
            Some(written),
            "{json}"
        );
    }
    let form = format!("json={}", url_encode(r#"{"dl_limit":8192}"#));
    let taken = rig
        .post_as("/api/v2/app/setPreferences", &form, CONTROLLER)
        .await;
    assert_eq!(taken.status, StatusCode::OK);
    assert_eq!(read("dl_limit").await, json!(8192));
    assert_eq!(rig.config.read().await.seeding, Some(written));
}

// qBittorrent's `encryption` reads 0 for allowed and preferred, 1 for
// require and 2 for disabled; setting 0 keeps allowed or preferred and
// sets allowed over the other two, and any other value is refused.
#[tokio::test]
async fn encryption_maps_to_qbittorrents_three_modes_both_ways() {
    let rig = rig().await;
    for (set, read) in [
        (TorrentEncryption::Allowed, 0),
        (TorrentEncryption::Preferred, 0),
        (TorrentEncryption::Require, 1),
        (TorrentEncryption::Disabled, 2),
    ] {
        rig.config.write().await.torrent.encryption = set;
        let prefs = rig.get("/api/v2/app/preferences").await.json();
        assert_eq!(prefs["encryption"], read, "{set:?}");
    }

    let changes = |mode: Value| {
        let mut changes = Map::new();
        changes.insert("encryption".to_owned(), mode);
        changes
    };
    for (from, mode, to) in [
        (TorrentEncryption::Allowed, 0, TorrentEncryption::Allowed),
        (
            TorrentEncryption::Preferred,
            0,
            TorrentEncryption::Preferred,
        ),
        (TorrentEncryption::Require, 0, TorrentEncryption::Allowed),
        (TorrentEncryption::Disabled, 0, TorrentEncryption::Allowed),
        (TorrentEncryption::Preferred, 1, TorrentEncryption::Require),
        (TorrentEncryption::Preferred, 2, TorrentEncryption::Disabled),
        (TorrentEncryption::Allowed, 1, TorrentEncryption::Require),
        (TorrentEncryption::Allowed, 2, TorrentEncryption::Disabled),
    ] {
        let current = TorrentConfig {
            encryption: from,
            ..TorrentConfig::default()
        };
        let changed = torrent_preferences(&current, &changes(json!(mode))).unwrap();
        assert_eq!(changed.encryption, to, "{from:?} set {mode}");
    }
    for refused in [json!(3), json!(-1), json!("0")] {
        assert!(
            torrent_preferences(&TorrentConfig::default(), &changes(refused.clone())).is_err(),
            "{refused}"
        );
    }

    // Through the route: 0 keeps preferred, 1 saves require, then 0 allowed.
    rig.config.write().await.torrent.encryption = TorrentEncryption::Preferred;
    assert_eq!(
        rig.set_preferences(r#"{"encryption":0}"#).await,
        StatusCode::OK
    );
    assert_eq!(
        rig.config.read().await.torrent.encryption,
        TorrentEncryption::Preferred
    );
    assert_eq!(
        rig.set_preferences(r#"{"encryption":1}"#).await,
        StatusCode::OK
    );
    assert_eq!(
        rig.config.read().await.torrent.encryption,
        TorrentEncryption::Require
    );
    assert_eq!(
        rig.set_preferences(r#"{"encryption":0}"#).await,
        StatusCode::OK
    );
    assert_eq!(
        rig.config.read().await.torrent.encryption,
        TorrentEncryption::Allowed
    );
}

// A magnet link of exactly `bytes` bytes naming `hash`, padded with a key
// its reader passes over.
fn magnet_of_length(hash: &str, bytes: usize) -> String {
    let head = format!("magnet:?xt=urn:btih:{hash}&dn=long&x.pad=");
    format!("{head}{}", "a".repeat(bytes - head.len()))
}

// A magnet link past the submission text bound fails its add as invalid,
// naming the bound, given as a url or as a file, never read as a file that
// is no torrent; one at the bound is added.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_past_the_text_bound_fails_its_add() {
    use weaver_server_core::ingest::classify::SUBMISSION_TEXT_LIMIT_BYTES;
    let rig = rig().await;
    let bound = SUBMISSION_TEXT_LIMIT_BYTES.to_string();
    let over = magnet_of_length(&"bc".repeat(20), SUBMISSION_TEXT_LIMIT_BYTES + 1);
    let refused = rig
        .post(
            "/api/v2/torrents/add",
            &format!("urls={}", url_encode(&over)),
        )
        .await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{}", refused.body);
    assert!(refused.body.contains(&bound), "{}", refused.body);
    let refused = rig.add_file(over.as_bytes(), &[]).await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{}", refused.body);
    assert!(refused.body.contains(&bound), "{}", refused.body);
    assert!(rig.torrents().await.is_empty());

    let at = magnet_of_length(&"ab".repeat(20), SUBMISSION_TEXT_LIMIT_BYTES);
    let taken = rig
        .post("/api/v2/torrents/add", &format!("urls={}", url_encode(&at)))
        .await;
    assert_eq!(taken.json()["success_count"], 1, "{}", taken.body);
    let file = magnet_of_length(&"cd".repeat(20), SUBMISSION_TEXT_LIMIT_BYTES);
    let taken = rig.add_file(file.as_bytes(), &[]).await;
    assert_eq!(taken.json()["success_count"], 1, "{}", taken.body);
    assert_eq!(rig.torrents().await.len(), 2);
}
mod cross_seeds;
