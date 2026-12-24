// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The files a torrent's job lists and gives out: its own, whatever else is in
// the folder they are in.

use std::path::Path;

use weaver_server_core::clock::SystemClock;
use weaver_server_core::settings::TorrentConfig;
use weaver_server_core::torrents::service::import::{
    ImportAdd, ImportContent, ImportFinal, ImportPriority,
};
use weaver_server_core::torrents::service::{JobEnv, TorrentService, TorrentSettings};
use weaver_server_core::torrents::sessions::{SessionEnv, Sessions, fakes};

use super::torrent_graphql::{endpoint_over, graphql};
use super::torrent_import_tests::{info, torrent};
use super::*;

// Torrents whose sessions reach loopback alone, so the files of each are
// checked.
async fn started(dir: &Path, db: &Database) -> TorrentService {
    let routes = Arc::new(fakes::FakeRoutes::default());
    fakes::listening_on_loopback(&routes);
    let torrents = TorrentService::new(
        db.clone(),
        Sessions::new(
            routes,
            SessionEnv {
                root: dir.join("sessions"),
            },
            db.clone(),
        ),
        TorrentSettings {
            upload_cap: None,
            complete_dir: dir.join("complete"),
            categories: Default::default(),
            seeding: None,
            torrent: TorrentConfig {
                enabled: true,
                dht: false,
                lsd: false,
                ..fakes::any_port()
            },
        },
        JobEnv::unbounded(),
        Arc::new(SystemClock),
    );
    torrents.start().await.unwrap();
    torrents
}

// Resolves once the first check of `job_id` found its file whole: the queue
// has the job again after it.
async fn checked(torrents: &TorrentService, handle: &SchedulerHandle, job_id: u64) {
    let mut changes = handle.subscribe_job_changes();
    loop {
        changes.borrow_and_update();
        if torrents.output_totals(JobId(job_id)).await.unwrap().0 == 1 {
            return;
        }
        changes.changed().await.unwrap();
    }
}

// A torrent of the one file `name`, finished by another client in `dir`.
async fn brought(torrents: &TorrentService, dir: &Path, name: &str, data: &[u8]) -> u64 {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join(name), data).unwrap();
    let add = ImportAdd {
        content: ImportContent::Metainfo {
            bytes: torrent(&info(name, data)).into(),
            names: vec![None],
            priorities: vec![ImportPriority::Normal],
        },
        files_dir: Some(weaver_server_disk::store::Location::local(dir)),
        final_dir: ImportFinal::InPlace,
        name: None,
        category_id: None,
        tags: Vec::new(),
        trackers: Vec::new(),
        web_seeds: Vec::new(),
        seeding: Default::default(),
        upload_limit: None,
        download_limit: None,
        sequential: false,
        first_last_piece_first: false,
        super_seeding: false,
        forced: false,
        totals: Default::default(),
        added_at_ms: Some(1_700_000_000_000),
        completed_at_ms: Some(1_700_000_100_000),
    };
    torrents.import(add).await.unwrap().0
}

// The paths and sizes a job lists, with its totals.
async fn listed(app: &Router, job_id: u64) -> (Vec<(String, u64)>, u64, u64) {
    let answer = graphql(
        app,
        &format!(
            "{{ jobOutputFiles(jobId: {job_id}) {{ totalCount totalBytes archived nextCursor files {{ path sizeBytes }} }} }}"
        ),
    )
    .await;
    assert_eq!(answer.get("errors"), None, "{answer}");
    let page = &answer["data"]["jobOutputFiles"];
    assert_eq!(page["archived"], false, "{answer}");
    assert_eq!(page["nextCursor"], serde_json::Value::Null);
    let files = page["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|file| {
            (
                file["path"].as_str().unwrap().to_owned(),
                file["sizeBytes"].as_u64().unwrap(),
            )
        })
        .collect();
    (
        files,
        page["totalCount"].as_u64().unwrap(),
        page["totalBytes"].as_u64().unwrap(),
    )
}

async fn downloaded(app: &Router, job_id: u64, path: &str) -> (StatusCode, Bytes) {
    let response = app
        .clone()
        .oneshot(
            Request::post(format!("/api/jobs/{job_id}/output-file"))
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .header(header::AUTHORIZATION, "Bearer session-token")
                .body(Body::from(format!("path={path}")))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    (
        status,
        to_bytes(response.into_body(), usize::MAX).await.unwrap(),
    )
}

// Two torrents and a file of nobody's in one folder, and a torrent alone in
// its own: each job lists its own file and gives out that one alone, while it
// is in the queue and once it is in history.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrents_job_lists_and_gives_out_its_own_files_alone() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let torrents = started(dir.path(), &db).await;
    let queue = test_scheduler_handle();
    let handle = queue.handle.clone();
    torrents.publish_to(handle.clone());
    let app = endpoint_over(dir.path(), db.clone(), torrents.clone(), queue).await;
    let files = job_files_test_router(db, handle.clone(), Some(torrents.clone()));

    let (shared, own) = (dir.path().join("shared"), dir.path().join("own"));
    let first = brought(&torrents, &shared, "first.mkv", &[1; 20_000]).await;
    let second = brought(&torrents, &shared, "second.mkv", &[2; 300]).await;
    let alone = brought(&torrents, &own, "alone.mkv", &[3; 400]).await;
    for job_id in [first, second, alone] {
        checked(&torrents, &handle, job_id).await;
    }
    std::fs::write(shared.join("foreign.mkv"), b"nobody's").unwrap();
    let jobs = [
        (first, &shared, "first.mkv", vec![1u8; 20_000]),
        (second, &shared, "second.mkv", vec![2; 300]),
        (alone, &own, "alone.mkv", vec![3; 400]),
    ];

    for in_history in [false, true] {
        if in_history {
            for (job_id, ..) in &jobs {
                torrents.remove(JobId(*job_id), false).await.unwrap();
                let mut changes = handle.subscribe_job_changes();
                changes
                    .wait_for(|_| {
                        let queued = handle.queue_jobs();
                        queued.iter().all(|job| job.job_id != JobId(*job_id))
                    })
                    .await
                    .unwrap();
            }
        }
        for (job_id, folder, name, data) in &jobs {
            let path = folder.join(name).to_string_lossy().into_owned();
            let size = data.len() as u64;
            assert_eq!(
                listed(&app, *job_id).await,
                (vec![(path.clone(), size)], 1, size),
                "in history: {in_history}"
            );
            for asked in [path.as_str(), name] {
                let (status, body) = downloaded(&files, *job_id, asked).await;
                assert_eq!(status, StatusCode::OK, "{asked}, in history: {in_history}");
                assert_eq!(body, data);
            }
            let others = ["first.mkv", "second.mkv", "foreign.mkv"];
            for other in others.iter().filter(|other| *other != name) {
                let there = shared.join(other).to_string_lossy().into_owned();
                let up = format!("../shared/{other}");
                for asked in [there.as_str(), other, up.as_str()] {
                    let (status, _) = downloaded(&files, *job_id, asked).await;
                    assert_eq!(
                        status,
                        StatusCode::NOT_FOUND,
                        "{asked}, in history: {in_history}"
                    );
                }
            }
            let (status, _) = downloaded(&files, *job_id, "").await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
        }
    }
    torrents.stop().await;
}
