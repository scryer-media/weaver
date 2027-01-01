// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_disk::store::Location;

use weaver_server_base::clock::SystemClock;
use weaver_server_base::jobs::ids::JobId;
use weaver_server_composition::Database;
use weaver_server_composition::tags::TagsQueries;
use weaver_server_disk::operations::disk::{DiskSpace, StorageCapacity};
use weaver_server_posting::UploadActivity;
use weaver_server_posting_store::{
    NewUploadJob, TextsUnreadable, TorrentList, TorrentOptions, TorrentTexts, UploadJobRow,
    UploadKind, UploadStatus,
};
use weaver_server_settings::settings::model::TorrentConfig;
use weaver_server_torrent_store::torrents::model::ContentLayout;
use weaver_server_torrent_store::torrents::queries::TorrentsQueries;
use weaver_server_torrent_store::torrents::{metainfo, sealed};
use weaver_server_torrents::torrents::service::{JobEnv, TorrentService, TorrentSettings};
use weaver_server_torrents::torrents::sessions::fakes::{FakeRoutes, env};
use weaver_server_torrents::torrents::sessions::{Routes, Sessions};
use weaver_torrent::create::{self, HashRun, TorrentFormat, TorrentMeta};
use weaver_torrent::storage::ReadTurns;

use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime};

use super::service::*;
use super::snapshot;
use super::{TorrentCode, TorrentCreateEnv, TorrentCreateService, torrent_path};

// Named with no link in its path, as the source of a saved job is.
fn temp() -> tempfile::TempDir {
    tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap()
}

struct Rig {
    db: Database,
    dir: tempfile::TempDir,
    torrents: Option<TorrentService>,
    service: TorrentCreateService,
    activity: UploadActivity,
}

impl Rig {
    // The source folder `name`, holding two files.
    fn source(&self, name: &str) -> PathBuf {
        let root = self.dir.path().join("media").join(name);
        std::fs::create_dir_all(root.join("sub")).unwrap();
        std::fs::write(root.join("a.bin"), vec![7u8; 40_000]).unwrap();
        std::fs::write(root.join("sub/b.bin"), vec![9u8; 70_000]).unwrap();
        root
    }

    // Turn the torrent client on or off, as saving the setting does.
    async fn switch_torrents(&self, enabled: bool) {
        let settings = TorrentSettings {
            upload_cap: None,
            complete_dir: self.dir.path().join("complete"),
            categories: Default::default(),
            seeding: None,
            torrent: TorrentConfig {
                enabled,
                ..TorrentConfig::default()
            },
        };
        self.torrents.as_ref().unwrap().set_settings(settings).await;
    }

    fn row(&self, id: u64) -> UploadJobRow {
        self.service.store().job(id).unwrap().unwrap()
    }

    // Job `id` once settled: woken by the service's changes, no polling.
    async fn settled(&self, id: u64) -> UploadJobRow {
        let mut changes = self.service.subscribe();
        loop {
            let row = self.row(id);
            if row.status.settled() {
                return row;
            }
            changes.changed().await.unwrap();
        }
    }

    // Job `id` once at `status`: woken by the service's changes.
    async fn at(&self, id: u64, status: UploadStatus) -> UploadJobRow {
        let mut changes = self.service.subscribe();
        loop {
            let row = self.row(id);
            if row.status == status {
                return row;
            }
            changes.changed().await.unwrap();
        }
    }

    // Once job `id` is gone: woken by the service's changes.
    async fn gone(&self, id: u64) {
        let mut changes = self.service.subscribe();
        while self.service.store().job(id).unwrap().is_some() {
            changes.changed().await.unwrap();
        }
    }

    // The .torrent files the service keeps, partial ones included.
    fn torrent_files(&self) -> Vec<PathBuf> {
        let folder = torrent_path(&self.dir.path().join("data"), 0)
            .parent()
            .unwrap()
            .to_path_buf();
        match std::fs::read_dir(folder) {
            Ok(entries) => entries.map(|entry| entry.unwrap().path()).collect(),
            Err(_) => Vec::new(),
        }
    }

    // Job `id` once the runner has looked at the queue with it at `status`.
    async fn looked_at(&self, id: u64, status: UploadStatus) -> UploadJobRow {
        let mut looks = self.service.looks();
        loop {
            let row = self.row(id);
            if row.status == status {
                return row;
            }
            looks.changed().await.unwrap();
        }
    }
}

// A torrent client whose sessions reach no one, on or off, and the service
// over it.
async fn rig(torrents_on: bool) -> Rig {
    rig_held(torrents_on, None).await
}

// The same, its runs held at a test's gate.
async fn rig_held(torrents_on: bool, hold: Option<Arc<dyn Fn(RunPoint) + Send + Sync>>) -> Rig {
    rig_on(torrents_on, hold, None).await
}

// The same, its hashes taking the read turns of `capacity`'s volumes.
async fn rig_on(
    torrents_on: bool,
    hold: Option<Arc<dyn Fn(RunPoint) + Send + Sync>>,
    capacity: Option<Arc<StorageCapacity>>,
) -> Rig {
    let db = Database::open_in_memory().unwrap();
    let dir = temp();
    let torrents = if torrents_on {
        let routes = Arc::new(FakeRoutes::default());
        let sessions = Sessions::new(
            routes as Arc<dyn Routes>,
            env(&dir.path().join("sessions")),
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
            Arc::new(SystemClock),
        );
        torrents.start().await.unwrap();
        Some(torrents)
    } else {
        None
    };
    let mut env = TorrentCreateEnv::new(dir.path().join("data"));
    env.hold = hold;
    env.capacity = capacity;
    let activity = UploadActivity::default();
    env.activity = activity.clone();
    let service = TorrentCreateService::start(db.clone(), env, torrents.clone()).await;
    Rig {
        db,
        dir,
        torrents,
        service,
        activity,
    }
}

// A gate that holds a run at one point: `reached` hears the run come to
// it, and the run waits there until `release` is sent or dropped.
struct Gate {
    reached: tokio::sync::mpsc::UnboundedReceiver<RunPoint>,
    release: std::sync::mpsc::Sender<()>,
}

fn gate(at: RunPoint) -> (Gate, Arc<dyn Fn(RunPoint) + Send + Sync>) {
    let (reached_tx, reached) = tokio::sync::mpsc::unbounded_channel();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    let hold = Arc::new(move |point: RunPoint| {
        if point == at {
            let _ = reached_tx.send(point);
            let _ = release_rx.lock().unwrap().recv();
        }
    });
    (Gate { reached, release }, hold)
}

// Every file under `root`, by path, with its bytes.
fn tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut folders = vec![root.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(&folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                folders.push(path);
            } else {
                files.insert(path.clone(), std::fs::read(&path).unwrap());
            }
        }
    }
    files
}

// A torrent job written to the store as a run of an earlier start left it,
// its saved listing `plan`.
fn stored_job(
    store: &weaver_server_posting_store::PostingStore<Database>,
    source: &Path,
    plan: Vec<u8>,
) -> u64 {
    stored_job_as(store, source, snapshot::SNAPSHOT_FORMAT, plan)
}

// The same, its state saved under `plan_format`.
fn stored_job_as(
    store: &weaver_server_posting_store::PostingStore<Database>,
    source: &Path,
    plan_format: u16,
    plan: Vec<u8>,
) -> u64 {
    store
        .create_torrent(
            NewUploadJob {
                kind: UploadKind::Torrent,
                name: "Stored".into(),
                created_at: 1,
                profile_name: None,
                base_dir: String::new(),
                total_bytes: 110_000,
                total_articles: 7,
                staging_bytes: 0,
                plan_format,
                plan,
                tags: Vec::new(),
                servers: Vec::new(),
                password: None,
            },
            TorrentOptions {
                source_path: source.to_string_lossy().into_owned(),
                format: job_format(TorrentFormat::Hybrid),
                piece_length: 16384,
                requested_piece_length: 0,
                total_pieces: 7,
                private: false,
                ignore_dotfiles: false,
                start_seeding: true,
            },
            Default::default(),
        )
        .unwrap()
}

fn request(source: &Path) -> TorrentRequest {
    TorrentRequest {
        piece_length: Some(16384),
        ..TorrentRequest::new(source.to_path_buf())
    }
}

// The torrent of `source` the engine makes with `meta`, at `piece`.
fn engine_torrent(source: &Path, piece: u32, meta: &TorrentMeta) -> Vec<u8> {
    let listing = create::list_source(source, false).unwrap();
    let plan = create::plan(&listing, TorrentFormat::Hybrid, Some(piece)).unwrap();
    let progress = AtomicU64::new(0);
    let stop = create::Stop::new();
    let hashes = create::hash(
        &listing,
        &plan,
        &HashRun {
            threads: 1,
            reads: create::SourceReads::AtOnce,
            read_turns: ReadTurns::private(),
            progress: &progress,
            stop: &stop,
            hints: &create::NoHints,
        },
    )
    .unwrap();
    create::finish(&listing, &plan, meta, &hashes)
        .unwrap()
        .torrent_bytes()
        .to_vec()
}

#[tokio::test]
async fn a_job_is_made_and_seeded_where_its_source_lies() {
    let rig = rig(true).await;
    let source = rig.source("Show.S01");
    let job = rig
        .service
        .create(TorrentRequest {
            tags: vec!["tv".into(), "mine".into()],
            ..request(&source)
        })
        .await
        .unwrap();
    assert_eq!(job.kind, UploadKind::Torrent);
    assert_eq!(job.name, "Show.S01");

    let row = rig.settled(job.id).await;
    assert_eq!(row.status, UploadStatus::Created, "{row:?}");
    assert_eq!(row.error_code, None);
    let torrent = rig.service.store().torrent(job.id).unwrap().unwrap();
    let made = torrent.made.clone().unwrap();
    assert!(made.info_hash_v1.is_some() && made.info_hash_v2.is_some());
    let (name, bytes) = rig.service.torrent_file(job.id).await.unwrap();
    assert_eq!(name, "Show.S01.torrent");
    assert!(metainfo::parse(&bytes).is_ok());

    // Seeded in seed mode, in place: the files as the torrent lists them,
    // under the source's folder.
    let seed = JobId(torrent.seed_job_id.unwrap());
    let record = rig.db.get_torrent(seed).unwrap().unwrap();
    assert!(record.seed_mode);
    assert_eq!(
        record.save_path.as_deref(),
        Some(source.parent().unwrap().to_str().unwrap())
    );
    assert_eq!(record.content_layout, Some(ContentLayout::Original));
    // The job's tags go to the seeding torrent.
    let mut tags = rig.db.job_tags(seed).unwrap();
    tags.sort();
    assert_eq!(tags, ["mine", "tv"]);
}

#[tokio::test]
async fn a_job_that_does_not_seed_is_created_alone() {
    let rig = rig(true).await;
    let source = rig.source("Alone");
    let job = rig
        .service
        .create(TorrentRequest {
            start_seeding: false,
            ..request(&source)
        })
        .await
        .unwrap();
    let row = rig.settled(job.id).await;
    assert_eq!(row.status, UploadStatus::Created);
    let torrent = rig.service.store().torrent(job.id).unwrap().unwrap();
    assert!(torrent.made.is_some());
    assert_eq!(torrent.seed_job_id, None);
}

#[tokio::test]
async fn a_made_torrent_is_kept_sealed_and_downloads_as_made() {
    let rig = rig(true).await;
    let source = rig.source("Sealed");
    let tracker = "https://tracker.invalid/announce/passkey-0123456789abcdef";
    let seed = "https://seed.invalid/files/token-fedcba9876543210/";
    let job = rig
        .service
        .create(TorrentRequest {
            start_seeding: false,
            trackers: vec![vec![tracker.into()]],
            web_seeds: vec![seed.into()],
            ..request(&source)
        })
        .await
        .unwrap();
    assert_eq!(rig.settled(job.id).await.status, UploadStatus::Created);
    let made = rig
        .service
        .store()
        .torrent(job.id)
        .unwrap()
        .unwrap()
        .made
        .unwrap();

    let kept = std::fs::read(&made.path).unwrap();
    assert!(sealed::is_sealed(&kept));
    let contains = |needle: &str| kept.windows(needle.len()).any(|at| at == needle.as_bytes());
    assert!(!contains("passkey-0123456789abcdef") && !contains("token-fedcba9876543210"));

    let (_, bytes) = rig.service.torrent_file(job.id).await.unwrap();
    let parsed = metainfo::parse(&bytes).unwrap();
    assert_eq!(
        parsed.trackers.first().map(|t| t.url.as_str()),
        Some(tracker)
    );
    assert!(bytes.windows(seed.len()).any(|at| at == seed.as_bytes()));
    // The length the job records is the .torrent's, as a download serves
    // it, not the sealed file's.
    assert_eq!(made.len, bytes.len() as u64);
    assert_ne!(made.len, kept.len() as u64);
}

#[tokio::test]
async fn a_tracker_listed_again_keeps_its_first_place() {
    let rig = rig(true).await;
    let source = rig.source("Repeated");
    let (a, b, c) = (
        "https://a.invalid/announce".to_owned(),
        "https://b.invalid/announce".to_owned(),
        "udp://c.invalid:6969".to_owned(),
    );
    let job = rig
        .service
        .create(TorrentRequest {
            start_seeding: false,
            trackers: vec![
                vec![a.clone(), b.clone()],
                vec![a.clone(), c.clone()],
                vec![b.clone()],
            ],
            ..request(&source)
        })
        .await
        .unwrap();
    let texts = rig
        .service
        .store()
        .torrent_texts_of(job.id)
        .unwrap()
        .unwrap();
    assert_eq!(texts.trackers, vec![vec![a, b], vec![c]]);
}

#[tokio::test]
async fn a_seeding_add_that_fails_leaves_the_job_created() {
    let rig = rig(true).await;
    let source = rig.source("Twice");
    let first = rig.service.create(request(&source)).await.unwrap();
    assert_eq!(rig.settled(first.id).await.error_code, None);
    // The same data and options make the same info hash: the client
    // already seeds it.
    let second = rig.service.create(request(&source)).await.unwrap();
    let row = rig.settled(second.id).await;
    assert_eq!(row.status, UploadStatus::Created);
    assert_eq!(
        row.error_code.as_ref().map(|code| code.as_str()),
        Some(TorrentCode::SeedFailed.as_str())
    );
    let torrent = rig.service.store().torrent(second.id).unwrap().unwrap();
    assert!(torrent.made.is_some());
    assert_eq!(torrent.seed_job_id, None);
}

#[tokio::test]
async fn a_preview_lays_out_pieces_and_a_bad_piece_size_is_refused() {
    let rig = rig(true).await;
    let source = rig.source("Small");
    let pieces = rig
        .service
        .plan(TorrentRequest {
            piece_length: Some(16384),
            format: TorrentFormat::V1,
            ..request(&source)
        })
        .await
        .map(|preview| preview.pieces);
    assert_eq!(pieces.unwrap(), 7);
    let refused = rig
        .service
        .create(TorrentRequest {
            piece_length: Some(20000),
            ..request(&source)
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Some(TorrentCode::InvalidPieceSize));
}

// Torrents are on, and the server has no uploads: no torrent is made, and one
// left queued by another server is not hashed.
#[tokio::test]
async fn a_server_without_uploads_makes_no_torrent() {
    let rig = rig(true).await;
    let source = rig.source("None");
    rig.service.shutdown().await;
    let listing = create::list_source(&source, false).unwrap();
    let left = stored_job(rig.service.store(), &source, snapshot::encode(&listing));
    let mut env = TorrentCreateEnv::new(rig.dir.path().join("data"));
    env.activity = UploadActivity::new(false);
    let service = TorrentCreateService::start(rig.db.clone(), env, rig.torrents.clone()).await;
    let rig = Rig { service, ..rig };
    let refusals = [
        rig.service.create(request(&source)).await.unwrap_err(),
        rig.service.plan(request(&source)).await.unwrap_err(),
        rig.service
            .add_tracker_copy(left, Vec::new())
            .await
            .unwrap_err(),
    ];
    for refusal in refusals {
        assert_eq!(refusal.code(), Some(TorrentCode::UploadsUnavailable));
    }
    rig.service
        .looks()
        .wait_for(|looks| *looks >= 1)
        .await
        .unwrap();
    assert_eq!(rig.row(left).status, UploadStatus::Queued);
    rig.service.remove(left).await.unwrap();
    rig.service.shutdown().await;
}

#[tokio::test]
async fn with_torrents_off_jobs_wait_and_are_refused_a_start() {
    let rig = rig(false).await;
    let source = rig.source("Off");
    let refused = rig.service.create(request(&source)).await.unwrap_err();
    assert_eq!(refused.code(), Some(TorrentCode::TorrentsDisabled));

    // A job a run was under way for, and a queued one, written as an
    // earlier run left them.
    let store = rig.service.store();
    let listing = create::list_source(&source, false).unwrap();
    let new_job = || stored_job(store, &source, snapshot::encode(&listing));
    let interrupted = new_job();
    assert!(store.begin(interrupted, 2).unwrap());
    let queued = new_job();
    rig.service.shutdown().await;
    let restarted = TorrentCreateService::start(
        rig.db.clone(),
        TorrentCreateEnv::new(rig.dir.path().join("data")),
        None,
    )
    .await;
    let rig = Rig {
        service: restarted,
        ..rig
    };
    assert_eq!(
        rig.looked_at(interrupted, UploadStatus::Queued)
            .await
            .status,
        UploadStatus::Queued
    );
    // An idle runner writes nothing.
    let writes = rig.service.store().writes();
    rig.looked_at(queued, UploadStatus::Queued).await;
    assert_eq!(rig.service.store().writes(), writes);

    rig.service.pause(queued).await.unwrap();
    assert_eq!(rig.row(queued).status, UploadStatus::Paused);
    let refused = rig.service.resume(queued).await.unwrap_err();
    assert_eq!(refused.code(), Some(TorrentCode::TorrentsDisabled));
    rig.service.cancel(queued).await.unwrap();
    assert_eq!(rig.row(queued).status, UploadStatus::Cancelled);
    rig.service.remove(queued).await.unwrap();
    assert!(rig.service.store().job(queued).unwrap().is_none());
    assert!(rig.service.store().torrent(queued).unwrap().is_none());
    let _ = rig.torrents;
}

#[test]
fn a_source_that_changed_since_the_job_was_made_is_refused() {
    let dir = temp();
    let root = dir.path().join("src");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("a.bin"), vec![1u8; 30_000]).unwrap();
    let listing = create::list_source(&root, false).unwrap();
    let state = weaver_server_posting_store::SavedState {
        plan_format: i64::from(snapshot::SNAPSHOT_FORMAT),
        plan: snapshot::encode(&listing),
        checkpoint: None,
    };
    std::fs::write(root.join("a.bin"), vec![1u8; 30_001]).unwrap();
    let live = LiveJob::new(1, 16384);
    let options = TorrentOptions {
        source_path: root.to_string_lossy().into_owned(),
        format: job_format(TorrentFormat::Hybrid),
        piece_length: 16384,
        requested_piece_length: 0,
        total_pieces: 2,
        private: false,
        ignore_dotfiles: false,
        start_seeding: false,
    };
    let kept = snapshot::decode(state.plan_format, &state.plan).unwrap();
    let texts = TorrentTexts::default();
    let error = make(&options, &texts, Some(kept), &live, None, 1, 0).unwrap_err();
    assert_eq!(error.code(), create::CreateErrorCode::SourceChanged);
}

// The source's folder replaced by a link to one whose files have the same
// names, lengths and change times, before the run and between its listing and
// its reads: nothing of that folder is hashed.
#[cfg(unix)]
#[test]
fn a_source_replaced_by_a_link_is_not_hashed() {
    let dir = temp();
    let (root, other) = (dir.path().join("src"), dir.path().join("private"));
    let changed = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
    for (folder, byte) in [(&root, 1u8), (&other, 2)] {
        std::fs::create_dir_all(folder).unwrap();
        std::fs::write(folder.join("a.bin"), vec![byte; 30_000]).unwrap();
        let file = std::fs::File::options()
            .write(true)
            .open(folder.join("a.bin"))
            .unwrap();
        file.set_modified(changed).unwrap();
    }
    let kept = snapshot::of(&create::list_source(&root, false).unwrap());
    let held = HeldSource::open(&root).unwrap();
    std::fs::rename(&root, dir.path().join("moved")).unwrap();
    std::os::unix::fs::symlink(&other, &root).unwrap();
    let file = create::ReadHints::open(&held, &root.join("a.bin")).unwrap();
    assert_eq!(std::io::read_to_string(file).unwrap().as_bytes()[0], 1);

    let options = TorrentOptions {
        source_path: root.to_string_lossy().into_owned(),
        format: job_format(TorrentFormat::Hybrid),
        piece_length: 16384,
        requested_piece_length: 0,
        total_pieces: 2,
        private: false,
        ignore_dotfiles: false,
        start_seeding: true,
    };
    let live = LiveJob::new(1, 16384);
    let error = make(
        &options,
        &TorrentTexts::default(),
        Some(kept),
        &live,
        None,
        1,
        0,
    );
    assert_eq!(
        error.unwrap_err().code(),
        create::CreateErrorCode::SourceChanged
    );
}

#[tokio::test]
async fn a_trackers_copy_of_the_same_data_seeds_in_place_of_the_made_one() {
    let rig = rig(true).await;
    let source = rig.source("Copy");
    let job = rig.service.create(request(&source)).await.unwrap();
    rig.settled(job.id).await;
    let made_seed = rig
        .service
        .store()
        .torrent(job.id)
        .unwrap()
        .unwrap()
        .seed_job_id
        .unwrap();

    // The tracker's source key gives the copy its own info hash.
    let copy = engine_torrent(
        &source,
        16384,
        &TorrentMeta {
            source: Some("TRK".into()),
            ..TorrentMeta::default()
        },
    );
    let outcome = rig.service.add_tracker_copy(job.id, copy).await.unwrap();
    let TrackerCopyOutcome::Replaced(added) = outcome else {
        panic!("{outcome:?}");
    };
    let record = rig.db.get_torrent(added).unwrap().unwrap();
    assert!(record.seed_mode);
    assert!(rig.db.get_torrent(JobId(made_seed)).unwrap().is_none());
    assert!(source.join("a.bin").exists() && source.join("sub/b.bin").exists());
    let torrent = rig.service.store().torrent(job.id).unwrap().unwrap();
    assert_eq!(torrent.seed_job_id, Some(added.0));
}

#[tokio::test]
async fn a_trackers_copy_with_the_same_info_hash_adds_its_trackers() {
    let rig = rig(true).await;
    let source = rig.source("Same");
    let job = rig.service.create(request(&source)).await.unwrap();
    rig.settled(job.id).await;
    let seed = rig
        .service
        .store()
        .torrent(job.id)
        .unwrap()
        .unwrap()
        .seed_job_id
        .unwrap();
    let copy = engine_torrent(
        &source,
        16384,
        &TorrentMeta {
            trackers: vec![vec!["https://tracker.invalid/announce".into()]],
            web_seeds: vec!["https://seed.invalid/files".into()],
            ..TorrentMeta::default()
        },
    );
    let outcome = rig.service.add_tracker_copy(job.id, copy).await.unwrap();
    assert_eq!(outcome, TrackerCopyOutcome::AlreadySeeding(JobId(seed)));
    let trackers = rig
        .torrents
        .as_ref()
        .unwrap()
        .trackers(JobId(seed))
        .await
        .unwrap();
    assert!(
        trackers
            .iter()
            .any(|tracker| tracker.url == "https://tracker.invalid/announce")
    );
    // Its web seeds join too, kept in the stored metainfo as a session reads
    // them: a folder's seed ends in `/`.
    let stored = rig.db.get_torrent(JobId(seed)).unwrap().unwrap();
    let metainfo = stored.metainfo.unwrap();
    let meta = weaver_torrent::torrent_from_bytes(&metainfo).unwrap();
    let seeds: Vec<String> = meta
        .web_seeds(true)
        .into_iter()
        .map(|seed| seed.url)
        .collect();
    assert_eq!(seeds, ["https://seed.invalid/files/"]);
    // They are the copy's, named by the tracker's file: none is kept as the
    // operator's.
    assert_eq!(
        rig.db.torrent_operator_web_seed_rows(JobId(seed)).unwrap(),
        0
    );
}

// A tracker's copy that describes other data is refused: nothing is added,
// the made torrent seeds on, and the source is not touched.
#[tokio::test]
async fn a_trackers_copy_of_other_data_is_refused_and_nothing_changes() {
    let rig = rig(true).await;
    let source = rig.source("Other");
    let job = rig.service.create(request(&source)).await.unwrap();
    rig.settled(job.id).await;
    let before = rig.service.store().torrent(job.id).unwrap().unwrap();
    let seed = JobId(before.seed_job_id.unwrap());
    let seeding = rig.db.list_torrents().unwrap();
    let files = tree(&source);

    let copy = engine_torrent(&source, 32768, &TorrentMeta::default());
    let refused = rig
        .service
        .add_tracker_copy(job.id, copy)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Some(TorrentCode::CopyDifferent));
    assert_eq!(
        refused.to_string(),
        format!(
            "the file does not describe the same data as the torrent job {} made",
            job.id
        )
    );

    let ids = |records: &[weaver_server_torrent_store::torrents::model::TorrentRecord]| {
        records
            .iter()
            .map(|record| record.job_id)
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&rig.db.list_torrents().unwrap()), ids(&seeding));
    assert!(rig.db.get_torrent(seed).unwrap().unwrap().seed_mode);
    assert_eq!(
        rig.service.store().torrent(job.id).unwrap().unwrap(),
        before
    );
    let row = rig.row(job.id);
    assert_eq!((row.status, row.error_code), (UploadStatus::Created, None));
    assert_eq!(tree(&source), files);
}

// A job whose saved listing cannot be read back fails with its own code,
// and the runner goes on to the next job.
#[tokio::test]
async fn a_job_whose_saved_listing_is_unreadable_fails_and_the_next_runs() {
    let rig = rig(true).await;
    let source = rig.source("Unreadable");
    let broken = stored_job(rig.service.store(), &source, b"not a listing".to_vec());
    // A listing saved in the retired JSON format is not read either.
    let old_source = rig.source("Old");
    let old = stored_job_as(
        rig.service.store(),
        &old_source,
        1,
        br#"[{"path":["Old","a.bin"],"length":1,"modified_ms":null}]"#.to_vec(),
    );
    let other = rig.source("Next");
    // Making a job rings the runner, which takes the oldest first.
    let next = rig.service.create(request(&other)).await.unwrap();

    let row = rig.settled(old).await;
    assert_eq!(
        (
            row.status,
            row.error_code.as_ref().map(|code| code.as_str())
        ),
        (
            UploadStatus::Failed,
            Some(TorrentCode::StateUnreadable.as_str())
        )
    );
    let row = rig.settled(broken).await;
    assert_eq!(row.status, UploadStatus::Failed);
    assert_eq!(
        row.error_code.as_ref().map(|code| code.as_str()),
        Some(TorrentCode::StateUnreadable.as_str())
    );
    assert!(
        rig.service
            .store()
            .torrent(broken)
            .unwrap()
            .unwrap()
            .made
            .is_none()
    );
    assert_eq!(rig.settled(next.id).await.status, UploadStatus::Created);
}

// A job whose saved trackers do not decode fails with the same code, and
// the runner goes on to the next job.
#[tokio::test]
async fn a_job_whose_saved_trackers_are_unreadable_fails_and_the_next_runs() {
    let rig = rig(true).await;
    let source = rig.source("Trackers");
    let broken = stored_job(rig.service.store(), &source, b"never read".to_vec());
    let datastore = rig.db.datastore();
    rig.db
        .run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
                Box::pin(async move {
                    tx.execute(
                        "UPDATE upload_torrent_texts SET trackers = {} WHERE job_id = {}",
                        &[
                            SqlArg::Text("not a list".to_owned()),
                            SqlArg::I64(i64::try_from(broken).unwrap()),
                        ],
                    )
                    .await
                })
            })
            .await
        })
        .unwrap();
    let other = rig.source("Next");
    // Making a job rings the runner, which takes the oldest first.
    let next = rig.service.create(request(&other)).await.unwrap();

    let row = rig.settled(broken).await;
    assert_eq!(
        (
            row.status,
            row.error_code.as_ref().map(|code| code.as_str())
        ),
        (
            UploadStatus::Failed,
            Some(TorrentCode::StateUnreadable.as_str())
        )
    );
    assert_eq!(rig.settled(next.id).await.status, UploadStatus::Created);
}

// So does one whose saved trackers or web seeds do not open.
#[tokio::test]
async fn a_job_whose_saved_urls_cannot_be_opened_fails_and_the_next_runs() {
    let rig = rig(true).await;
    let source = rig.source("Sealed");
    let store = rig.service.store();
    let broken = [
        (
            TorrentList::Trackers,
            "UPDATE upload_torrent_texts SET trackers = {} WHERE job_id = {}",
        ),
        (
            TorrentList::WebSeeds,
            "UPDATE upload_torrent_texts SET web_seeds = {} WHERE job_id = {}",
        ),
    ]
    .map(|(list, spoil)| {
        let id = stored_job(store, &source, b"never read".to_vec());
        let datastore = rig.db.datastore();
        rig.db
            .run_sql_blocking(async move {
                SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
                    Box::pin(async move {
                        tx.execute(
                            spoil,
                            &[
                                SqlArg::Text("enc:v1:corrupted".to_owned()),
                                SqlArg::I64(i64::try_from(id).unwrap()),
                            ],
                        )
                        .await
                    })
                })
                .await
            })
            .unwrap();
        assert!(matches!(
            store.torrent_texts_read(id).unwrap(),
            Some(Err(TextsUnreadable::Sealed { list: unopened, .. })) if unopened == list
        ));
        id
    });
    let other = rig.source("Next");
    // Making a job rings the runner, which takes the oldest first.
    let next = rig.service.create(request(&other)).await.unwrap();

    for id in broken {
        let row = rig.settled(id).await;
        assert_eq!(row.status, UploadStatus::Failed);
        assert_eq!(row.error_code, Some(TorrentCode::StateUnreadable.into()));
    }
    assert_eq!(rig.settled(next.id).await.status, UploadStatus::Created);
}

// A shutdown that comes once a job is picked, before it is registered as
// running, starts nothing: the job stays queued for the next start.
#[tokio::test]
async fn a_job_picked_as_the_service_stops_is_not_started() {
    let (mut gate, hold) = gate(RunPoint::Picked);
    let rig = rig_held(true, Some(hold)).await;
    let source = rig.source("Stopping");
    let job = rig.service.create(request(&source)).await.unwrap();
    gate.reached.recv().await.unwrap();

    let mut stopping = std::pin::pin!(rig.service.shutdown());
    tokio::select! {
        biased;
        () = &mut stopping => panic!("the runner is held"),
        () = std::future::ready(()) => {}
    }
    gate.release.send(()).unwrap();
    stopping.await;

    let row = rig.row(job.id);
    assert_eq!(row.status, UploadStatus::Queued);
    assert_eq!(row.started_at, None);
    assert_eq!(rig.torrent_files(), Vec::<PathBuf>::new());
}

// The same when torrents go off: the job waits queued until they are on.
#[tokio::test]
async fn a_job_picked_as_torrents_go_off_is_not_started() {
    let (mut gate, hold) = gate(RunPoint::Picked);
    let rig = rig_held(true, Some(hold)).await;
    let source = rig.source("SwitchedOff");
    let job = rig.service.create(request(&source)).await.unwrap();
    gate.reached.recv().await.unwrap();

    rig.switch_torrents(false).await;
    let mut looks = rig.service.looks();
    gate.release.send(()).unwrap();
    looks.changed().await.unwrap();
    let row = rig.row(job.id);
    assert_eq!(row.status, UploadStatus::Queued);
    assert_eq!(row.started_at, None);

    drop(gate);
    rig.switch_torrents(true).await;
    let row = rig.settled(job.id).await;
    assert_eq!(row.status, UploadStatus::Created, "{:?}", row.error_text);
}

// A run is registered in the same look that starts it: held before its
// hashing, the job is preparing and running, a remove is refused, and a
// pause stops it. It waits paused, nothing hashed is kept and no .torrent
// is left.
#[tokio::test]
async fn a_job_paused_while_hashing_waits_paused_with_nothing_made() {
    let (mut gate, hold) = gate(RunPoint::Hashing);
    let rig = rig_held(true, Some(hold)).await;
    let source = rig.source("Paused");
    let job = rig.service.create(request(&source)).await.unwrap();
    gate.reached.recv().await.unwrap();
    assert_eq!(rig.row(job.id).status, UploadStatus::Preparing);
    assert!(rig.service.hashed_pieces(job.id).is_some());
    let refused = rig.service.remove(job.id).await.unwrap_err();
    assert_eq!(refused.code(), Some(TorrentCode::JobState));

    rig.service.pause(job.id).await.unwrap();
    gate.release.send(()).unwrap();
    let row = rig.at(job.id, UploadStatus::Paused).await;
    assert_eq!(row.error_code, None);
    assert_eq!(rig.service.hashed_pieces(job.id), None, "the run ended");
    assert!(
        rig.service
            .store()
            .torrent(job.id)
            .unwrap()
            .unwrap()
            .made
            .is_none()
    );
    assert_eq!(rig.torrent_files(), Vec::<PathBuf>::new());
    assert!(rig.db.list_torrents().unwrap().is_empty());
}

// A job whose hash waits for a read turn of its volume, every turn held
// until what is given back with it is dropped.
async fn waiting_for_a_turn() -> (Rig, UploadJobRow, tokio::sync::OwnedSemaphorePermit) {
    let dir = temp();
    let capacity = Arc::new(StorageCapacity::with_probe(
        [
            Location::local(dir.path().join("a")),
            Location::local(dir.path().join("b")),
            Location::local(dir.path().join("c")),
        ],
        Duration::from_secs(365 * 24 * 60 * 60),
        Arc::new(|_| {
            Ok(DiskSpace {
                total_bytes: 1 << 40,
                available_bytes: 1 << 40,
            })
        }),
    ));
    let (mut gate, hold) = gate(RunPoint::Hashing);
    let rig = rig_on(true, Some(hold), Some(Arc::clone(&capacity))).await;
    let source = rig.source("Waiting");
    // The volume the hash takes its turns on, read now so the run finds
    // the same one; every one of its turns held.
    let volume = capacity.read_volume(&Location::local(&source));
    let reads = capacity.volume_reads(&volume);
    let turns = Arc::clone(reads.turns());
    let all = u32::try_from(turns.available_permits()).unwrap();
    let held = turns.acquire_many_owned(all).await.unwrap();

    let job = rig.service.create(request(&source)).await.unwrap();
    gate.reached.recv().await.unwrap();
    gate.release.send(()).unwrap();
    (rig, job, held)
}

// A job whose hash waits for a read turn of its volume, every turn held
// elsewhere, is paused all the same: the pause wakes the wait, and the job
// waits paused with nothing made.
#[tokio::test]
async fn a_job_waiting_for_a_read_turn_is_paused() {
    let (rig, job, _held) = waiting_for_a_turn().await;
    rig.service.pause(job.id).await.unwrap();
    let row = rig.at(job.id, UploadStatus::Paused).await;
    assert_eq!(row.error_code, None);
    assert_eq!(rig.service.hashed_pieces(job.id), None, "the run ended");
    assert_eq!(rig.torrent_files(), Vec::<PathBuf>::new());
}

// Torrents going off stop the run under way though the client has no
// torrent: its job goes back to the queue, and runs once they are on.
#[tokio::test]
async fn torrents_going_off_stop_a_run_and_coming_on_start_it_again() {
    let (rig, job, held) = waiting_for_a_turn().await;
    assert!(rig.db.list_torrents().unwrap().is_empty());
    rig.switch_torrents(false).await;
    let row = rig.at(job.id, UploadStatus::Queued).await;
    assert_eq!(row.error_code, None);

    drop(held);
    rig.switch_torrents(true).await;
    let row = rig.settled(job.id).await;
    assert_eq!(row.status, UploadStatus::Created, "{:?}", row.error_text);
}

// A job deleted while hashing goes with anything it made; the source stays
// as it was.
#[tokio::test]
async fn a_job_deleted_while_hashing_goes_and_the_source_stays() {
    let (mut gate, hold) = gate(RunPoint::Hashing);
    let rig = rig_held(true, Some(hold)).await;
    let source = rig.source("Deleted");
    let files = tree(&source);
    let job = rig.service.create(request(&source)).await.unwrap();
    gate.reached.recv().await.unwrap();

    rig.service.delete(job.id).await.unwrap();
    gate.release.send(()).unwrap();
    rig.gone(job.id).await;
    assert!(rig.service.store().torrent(job.id).unwrap().is_none());
    assert_eq!(rig.service.hashed_pieces(job.id), None);
    assert_eq!(rig.torrent_files(), Vec::<PathBuf>::new());
    assert!(rig.db.list_torrents().unwrap().is_empty());
    assert_eq!(tree(&source), files);
}

// A delete that comes once the hashing is done, while the seeding is
// added, is not lost: the job goes once the add is written, with its
// .torrent, and the source stays as it was.
#[tokio::test]
async fn a_job_deleted_while_its_seeding_is_added_goes() {
    let (mut gate, hold) = gate(RunPoint::Seeding);
    let rig = rig_held(true, Some(hold)).await;
    let source = rig.source("Late");
    let files = tree(&source);
    let job = rig.service.create(request(&source)).await.unwrap();
    gate.reached.recv().await.unwrap();
    assert_eq!(rig.row(job.id).status, UploadStatus::Preparing);
    assert_eq!(rig.torrent_files().len(), 1, "the .torrent is written");

    rig.service.delete(job.id).await.unwrap();
    gate.release.send(()).unwrap();
    rig.gone(job.id).await;
    assert!(rig.service.store().torrent(job.id).unwrap().is_none());
    assert_eq!(rig.service.hashed_pieces(job.id), None);
    assert_eq!(rig.torrent_files(), Vec::<PathBuf>::new());
    assert_eq!(tree(&source), files);
}

// A pause or cancel while the seeding is added is refused and records
// nothing: the job settles created.
#[tokio::test]
async fn a_pause_while_the_seeding_is_added_is_refused_and_the_job_is_created() {
    let (mut gate, hold) = gate(RunPoint::Seeding);
    let rig = rig_held(true, Some(hold)).await;
    let source = rig.source("Refused");
    let job = rig.service.create(request(&source)).await.unwrap();
    gate.reached.recv().await.unwrap();

    let paused = rig.service.pause(job.id).await.unwrap_err();
    assert_eq!(paused.code(), Some(TorrentCode::JobState));
    let cancelled = rig.service.cancel(job.id).await.unwrap_err();
    assert_eq!(cancelled.code(), Some(TorrentCode::JobState));
    gate.release.send(()).unwrap();
    let row = rig.settled(job.id).await;
    assert_eq!((row.status, row.error_code), (UploadStatus::Created, None));
    let torrent = rig.service.store().torrent(job.id).unwrap().unwrap();
    assert!(torrent.made.is_some() && torrent.seed_job_id.is_some());
}

// A refused pause leaves no stop behind: a delete after it still removes
// the job.
#[tokio::test]
async fn a_refused_pause_does_not_block_a_later_delete() {
    let (mut gate, hold) = gate(RunPoint::Seeding);
    let rig = rig_held(true, Some(hold)).await;
    let source = rig.source("Then");
    let job = rig.service.create(request(&source)).await.unwrap();
    gate.reached.recv().await.unwrap();

    let paused = rig.service.pause(job.id).await.unwrap_err();
    assert_eq!(paused.code(), Some(TorrentCode::JobState));
    rig.service.delete(job.id).await.unwrap();
    gate.release.send(()).unwrap();
    rig.gone(job.id).await;
    assert!(rig.service.store().torrent(job.id).unwrap().is_none());
    assert_eq!(rig.torrent_files(), Vec::<PathBuf>::new());
}

// Whether a torrent job is left, and whether one runs, are kept for upload
// presence, and only torrent jobs count: no usenet presence moves.
#[tokio::test]
async fn torrent_jobs_are_kept_for_upload_presence() {
    let (mut gate, hold) = gate(RunPoint::Hashing);
    let rig = rig_held(true, Some(hold)).await;
    let activity = rig.activity.clone();
    assert_eq!(activity.presence(), Default::default());
    let source = rig.source("Present");
    let job = rig.service.create(request(&source)).await.unwrap();
    gate.reached.recv().await.unwrap();
    let presence = activity.presence();
    assert!(presence.torrent_jobs && presence.torrent_running);
    assert!(!presence.jobs && !presence.running);
    gate.release.send(()).unwrap();
    rig.settled(job.id).await;
    assert!(!activity.presence().torrent_running, "the run ended");
    rig.service.remove(job.id).await.unwrap();
    assert_eq!(activity.presence(), Default::default());
}

// The first job, kept as failed, counts as a torrent job at once: its
// failure shows though nothing else changes after it.
#[tokio::test]
async fn a_job_kept_as_failed_counts_for_upload_presence() {
    let rig = rig(true).await;
    let (missing, activity) = (rig.dir.path().join("missing"), rig.activity.clone());
    assert!(!activity.presence().torrent_jobs);
    let error = (TorrentCode::SourceUnreadable, "it is not there".to_owned());
    let row = rig
        .service
        .create_failed(request(&missing), error)
        .await
        .unwrap();
    assert_eq!(row.status, UploadStatus::Failed);
    assert!(activity.presence().torrent_jobs);
}

// A queued job cancelled while another runs and others stay leaves the
// presence as it was and moves the revision once, so a reader of the list
// knows to read it again.
#[tokio::test]
async fn cancelling_one_of_several_jobs_moves_the_revision() {
    let (mut gate, hold) = gate(RunPoint::Hashing);
    let rig = rig_held(true, Some(hold)).await;
    let running = rig
        .service
        .create(request(&rig.source("First")))
        .await
        .unwrap();
    gate.reached.recv().await.unwrap();
    let queued = rig
        .service
        .create(request(&rig.source("Second")))
        .await
        .unwrap();
    let activity = rig.activity.clone();
    let (presence, revision) = (activity.presence(), activity.revision());
    rig.service.cancel(queued.id).await.unwrap();
    assert_eq!(activity.presence(), presence);
    assert_eq!(activity.revision(), revision + 1);
    gate.release.send(()).unwrap();
    rig.settled(running.id).await;
}

// Every thread reads at once only on a volume known to be solid-state; any
// other, and a source on no known volume, is read in order by one reader.
#[test]
fn only_a_solid_state_volume_is_read_at_once() {
    use weaver_server_disk::operations::disk::StorageKind;
    use weaver_torrent::create::SourceReads;

    use crate::service::source_reads;

    assert_eq!(source_reads(Some(StorageKind::Solid)), SourceReads::AtOnce);
    for kind in [
        Some(StorageKind::Rotational),
        Some(StorageKind::Network),
        Some(StorageKind::Unknown),
        None,
    ] {
        assert_eq!(source_reads(kind), SourceReads::InOrder, "{kind:?}");
    }
}

// A saved listing is 40 bytes whatever the tree, reads back as itself,
// and differs when a file's name, length or change time does.
#[test]
fn a_saved_listing_is_fixed_size_and_tells_a_change() {
    let dir = temp();
    let root = dir.path().join("Tree");
    std::fs::create_dir_all(root.join("sub")).unwrap();
    for index in 0..2000 {
        std::fs::write(root.join("sub").join(format!("file-{index:05}.bin")), [1]).unwrap();
    }
    let listing = create::list_source(&root, false).unwrap();
    let bytes = snapshot::encode(&listing);
    assert_eq!(bytes.len(), 40);
    let format = i64::from(snapshot::SNAPSHOT_FORMAT);
    assert_eq!(snapshot::decode(format, &bytes), Ok(snapshot::of(&listing)));
    assert!(snapshot::decode(format, &bytes[..39]).is_err());
    assert!(snapshot::decode(1, &bytes).is_err());

    let mut renamed = listing.clone();
    renamed.files[0].path[1].push('x');
    let mut longer = listing.clone();
    longer.files[0].length += 1;
    let mut touched = listing.clone();
    touched.files[0].modified_ms = touched.files[0].modified_ms.map(|ms| ms + 1).or(Some(1));
    for changed in [renamed, longer, touched] {
        assert_ne!(snapshot::of(&changed), snapshot::of(&listing));
    }
}

// A tracker or web seed that is not a URL is named by its place in its
// list, never by its text, which may hold a passkey.
#[tokio::test]
async fn a_url_that_does_not_parse_is_refused_by_its_place() {
    let rig = rig(true).await;
    let source = rig.source("Show");
    let refused = |trackers: Vec<Vec<String>>, web_seeds: Vec<String>| {
        let mut request = request(&source);
        request.trackers = trackers;
        request.web_seeds = web_seeds;
        let service = rig.service.clone();
        async move { service.plan(request).await.unwrap_err().to_string() }
    };
    let good = "udp://tracker.invalid:1337/announce".to_owned();
    let message = refused(
        vec![vec![good.clone()], vec!["my.tracker/abcdef".into()]],
        Vec::new(),
    )
    .await;
    assert!(message.contains("tracker 2 is not a URL"), "{message}");
    assert!(!message.contains("abcdef"), "{message}");
    let message = refused(vec![vec![good]], vec!["files".into()]).await;
    assert!(message.contains("web seed 1 is not a URL"), "{message}");
    rig.service.shutdown().await;
}

// Every code reads back from the row that holds it, none shares its text
// with another, and one from another version is no code.
#[test]
fn each_code_reads_back_as_itself() {
    for code in TorrentCode::ALL.iter().copied() {
        assert_eq!(TorrentCode::from_stored(code.as_str()), Some(code));
    }
    assert_eq!(TorrentCode::from_stored("TORRENT_LATER"), None);
    assert_eq!(TorrentCode::TorrentsDisabled.as_str(), "TORRENTS_DISABLED");
}
