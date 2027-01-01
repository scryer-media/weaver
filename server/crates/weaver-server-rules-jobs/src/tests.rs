// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use weaver_rules::job::{JobFact, JobField, Unmeasured};
use weaver_rules::{Observation, Reads, Scalar};
use weaver_server_composition::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use weaver_server_composition::proxies::{
    BodyError, EgressBinding, LegPath, ResolvedBy, RoutingPolicy, SYSTEM_EGRESS_ID, TorrentScope,
};
use weaver_server_composition::{Database, JobHistoryRow, PipelineMetrics};
use weaver_server_jobs::jobs::JobId;
use weaver_server_jobs::jobs::control::JobInfo;
use weaver_server_jobs::jobs::model::{DownloadState, JobStatus, PostState, Protocol, RunState};
use weaver_server_pipeline::SharedPipelineState;
use weaver_server_posting::{PostingEnv, PostingService};
use weaver_server_posting_store::{
    NewUploadJob, TorrentJobFormat, TorrentOptions, TorrentTexts, UploadKind,
};
use weaver_server_rules::{Changed, FactMask, JobFacts};
use weaver_server_settings::settings::model::TorrentConfig;
use weaver_server_torrent_create::{TorrentCreateEnv, TorrentCreateService};
use weaver_server_torrents::torrents::leg_fault::{BlocklistFetchFault, LegFault};
use weaver_server_torrents::torrents::net::LegKind;
use weaver_server_torrents::torrents::service::intake::{AddRequest, AddSource};
use weaver_server_torrents::torrents::service::{JobEnv, TorrentService, TorrentSettings};
use weaver_server_torrents::torrents::sessions::{
    ExitPlan, IpRanges, OpenLeg, RouteFailure, RouteKey, RoutePlan, Routes, SessionEnv, Sessions,
};

use crate::Uploads;

mod actions;
mod clock;
mod facts;
mod news;
mod places;
mod queue;
#[cfg(unix)]
mod scripts;
mod torrents;
mod uploads;

// Re-executed as the real supervisor by the script tests.
#[cfg(unix)]
#[test]
fn post_processing_supervisor_child() {
    weaver_server_composition::post_processing::events::post_processing_supervisor_child_for_test();
}

// A route that is always down: nothing in these tests reaches a network.
struct Offline;

fn offline() -> RouteFailure {
    RouteFailure::leg_down(weaver_server_composition::proxies::LegDown::said("offline"))
}

#[async_trait::async_trait]
impl Routes for Offline {
    fn plan(&self, scope: TorrentScope) -> RoutePlan {
        RoutePlan::new(
            scope,
            RoutingPolicy::default(),
            SYSTEM_EGRESS_ID,
            vec![ExitPlan {
                position: 0,
                kind: LegKind::System,
                key: RouteKey::of(SYSTEM_EGRESS_ID, &EgressBinding::System, &LegPath::Direct),
                names: Some(ResolvedBy::Host),
                down: Some(offline()),
                members: Vec::new(),
            }],
        )
    }

    fn leg_down(&self, _: &RoutePlan) -> Option<RouteFailure> {
        Some(offline())
    }

    async fn open(&self, _: &RoutePlan, _: usize) -> Result<OpenLeg, LegFault> {
        Err(LegFault::Route(
            weaver_server_composition::proxies::LegDown::said("offline").into(),
        ))
    }

    async fn fetch_blocklist(&self, _: &url::Url) -> Result<IpRanges, BlocklistFetchFault> {
        Err(BlocklistFetchFault::Body(BodyError::Broken))
    }
}

struct Rig {
    db: Database,
    torrents: TorrentService,
    _dir: tempfile::TempDir,
}

// The real torrent service over a database of its own, its tick not started:
// a row moves only when a test or a call moves it.
async fn rig() -> Rig {
    let db = Database::open_in_memory().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let sessions = Sessions::new(
        Arc::new(Offline),
        SessionEnv {
            root: dir.path().join("sessions"),
        },
        db.clone(),
    );
    let torrents = TorrentService::new(
        db.clone(),
        sessions,
        TorrentSettings {
            upload_cap: None,
            complete_dir: dir.path().join("complete"),
            categories: Default::default(),
            seeding: None,
            torrent: TorrentConfig {
                enabled: true,
                ..TorrentConfig::default()
            },
        },
        JobEnv::unbounded(),
        Arc::new(weaver_server_composition::clock::SystemClock),
    );
    torrents.open().await.unwrap();
    Rig {
        db,
        torrents,
        _dir: dir,
    }
}

impl Rig {
    async fn add(&self, name: &str) -> JobId {
        self.torrents
            .add(AddRequest {
                source: AddSource::Metainfo(metainfo(name)),
                category: None,
                policy_override: None,
                paused: false,
                forced: false,
                unpack: None,
                metadata: Vec::new(),
                upload_limit: None,
                download_limit: None,
                placement: Default::default(),
                tags: Vec::new(),
            })
            .await
            .unwrap()
    }
}

// The services that keep the upload jobs, over no news server and no torrent
// client, once neither has a job left to look for: one written to the store
// beside them is not run.
async fn uploads(db: &Database, dir: &std::path::Path, on: bool) -> Uploads {
    let env = PostingEnv::new(dir.join("intermediate"), dir.into(), Arc::new(|| None));
    let mut made = TorrentCreateEnv::new(dir.into());
    made.activity = env.activity.clone();
    let posting = PostingService::start(db.clone(), env, on).await;
    if on {
        let mut looks = posting.looks();
        looks.wait_for(|looks| *looks > 0).await.unwrap();
    }
    let creator = TorrentCreateService::start(db.clone(), made, None).await;
    Uploads {
        posting,
        creator: Some(creator),
    }
}

fn new_upload(kind: UploadKind, name: &str) -> NewUploadJob {
    NewUploadJob {
        kind,
        name: name.to_owned(),
        created_at: 1_767_000_000_000,
        profile_name: None,
        base_dir: "/data/files".to_owned(),
        total_bytes: 1000,
        total_articles: 8,
        staging_bytes: 0,
        plan_format: 2,
        plan: vec![0],
        tags: Vec::new(),
        servers: Vec::new(),
        password: None,
    }
}

impl Uploads {
    // Written to the store alone, which tells no one.
    fn post(&self, name: &str) -> JobId {
        let job = new_upload(UploadKind::Usenet, name);
        JobId(self.posting.store().create(job).unwrap())
    }

    fn make(&self, name: &str) -> JobId {
        self.make_in(name, "/data/files")
    }

    fn make_in(&self, name: &str, base_dir: &str) -> JobId {
        let options = TorrentOptions {
            source_path: "/data/files".to_owned(),
            format: TorrentJobFormat::V1,
            piece_length: 16384,
            requested_piece_length: 0,
            total_pieces: 8,
            private: true,
            ignore_dotfiles: false,
            start_seeding: false,
        };
        let mut job = new_upload(UploadKind::Torrent, name);
        job.base_dir = base_dir.to_owned();
        let store = self.posting.store();
        JobId(
            store
                .create_torrent(job, options, TorrentTexts::default())
                .unwrap(),
        )
    }
}

fn bstr(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(format!("{}:", bytes.len()).as_bytes());
    out.extend_from_slice(bytes);
}

// A one-file torrent's metainfo. Its content is never fetched, so its hash
// only needs the right length. Its tracker's address holds a key.
fn metainfo(name: &str) -> Vec<u8> {
    let mut out = b"d".to_vec();
    bstr(&mut out, b"announce");
    bstr(&mut out, b"http://tracker.test/SECRETKEY/announce");
    bstr(&mut out, b"info");
    out.push(b'd');
    bstr(&mut out, b"length");
    out.extend_from_slice(b"i1000e");
    bstr(&mut out, b"name");
    bstr(&mut out, name.as_bytes());
    bstr(&mut out, b"piece length");
    out.extend_from_slice(b"i1024e");
    bstr(&mut out, b"pieces");
    bstr(&mut out, &[0; 20]);
    out.extend_from_slice(b"ee");
    out
}

fn info(id: u64) -> JobInfo {
    JobInfo {
        protocol: Protocol::Nzb,
        job_id: JobId(id),
        job_hash: None,
        name: format!("job {id}"),
        failure_cause: None,
        error: None,
        download_wait_reason: None,
        download_retry_at_epoch_ms: None,
        status: JobStatus::Downloading,
        download_state: DownloadState::Downloading,
        finalizing_download: false,
        fetching_repair_data: false,
        post_state: PostState::Idle,
        run_state: RunState::Active,
        progress: 0.25,
        total_bytes: 1000,
        downloaded_bytes: 250,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        phase_progress: Vec::new(),
        failed_bytes: 7,
        health: 990,
        critical_health: None,
        feed_stop: None,
        terminal_discards: Vec::new(),
        total_files: 4,
        completed_files: 1,
        remaining_par_files: 2,
        file_remaining_bytes: Vec::new(),
        file_parked_bytes: Vec::new(),
        remaining_bytes: 600,
        wanted_bytes: 800,
        password: Some("hidden".to_owned()),
        category: Some("tv".to_owned()),
        metadata: Default::default(),
        output_dir: Some("/data/job".to_owned()),
        output_share: None,
        failure: None,
        send_wait: None,
        server_attribution: Vec::new(),
        disk_need_bytes: None,
        disk_free_bytes: None,
        created_at_epoch_ms: 0.0,
    }
}

fn queue_of(ids: impl IntoIterator<Item = u64>) -> SharedPipelineState {
    SharedPipelineState::new(PipelineMetrics::new(), ids.into_iter().map(info).collect())
}

// A row that makes `id` a job tags are kept for.
fn known_to_tags(db: &Database, id: u64) {
    db.insert_job_history(&JobHistoryRow {
        protocol: Protocol::Nzb,
        job_id: id,
        job_hash: None,
        name: format!("job {id}"),
        status: weaver_server_jobs::jobs::model::HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 10,
        downloaded_bytes: 10,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: None,
        nzb_path: None,
        created_at: 1_767_000_000,
        completed_at: 1_767_000_090,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
        output_share: None,
        failure: None,
    })
    .unwrap();
}

fn ids(jobs: &[JobFacts]) -> Vec<u64> {
    jobs.iter().map(|job| job.id.0).collect()
}

fn gone(changed: &Changed) -> Vec<u64> {
    changed.removed.iter().map(|id| id.0).collect()
}

const NOT_READ: Value = Observation::Unknown(Unmeasured::NotRead);

type Value = Observation<Scalar, Unmeasured>;

// The set that asks for one fact alone.
fn only(fact: JobFact) -> FactMask {
    FactMask::of(&Reads {
        fields: [].into(),
        facts: [fact].into(),
    })
}

// The set that asks for one field alone.
fn only_field(field: JobField) -> FactMask {
    FactMask::of(&Reads {
        fields: [field].into(),
        facts: [].into(),
    })
}

// That `job`, read for `fact` alone, holds `value` of it.
#[track_caller]
fn assert_fact(job: &JobFacts, fact: JobFact, value: Value) {
    let mut expected = JobFacts::new(job.id);
    expected.fact(fact, value);
    assert_eq!(format!("{job:?}"), format!("{expected:?}"), "{fact:?}");
}
