// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_core::posting::store::{UploadJobRow, UploadStatus};
use weaver_server_core::torrent_create::TorrentCreateEnv;

use super::*;

// The rig with a torrent creation service, a control key, and a folder
// `show` of one file in its complete folder.
async fn rig_creating() -> (Rig, TorrentCreateService, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let handle = scheduler();
    let torrents = client(&db, dir.path(), Offline::default());
    torrents.start().await.unwrap();
    torrents.publish_to(handle.clone());
    let creator = TorrentCreateService::start(
        db.clone(),
        TorrentCreateEnv::new(dir.path().join("data")),
        Some(torrents.clone()),
    )
    .await;
    let complete = dir.path().join("complete");
    let show = complete.join("show");
    std::fs::create_dir_all(&show).unwrap();
    std::fs::write(show.join("episode.mkv"), vec![7u8; 100_000]).unwrap();
    let rig = rig_around(
        dir,
        db,
        Some(torrents),
        Some(creator.clone()),
        RuntimeSecurityConfig::default(),
        handle,
        Api::LATEST,
    );
    rig.keys.upsert(ApiKeyAuthRow {
        key_hash: hash_api_key(CONTROLLER),
        id: 3,
        scope: CallerScope::Control,
    });
    (rig, creator, complete)
}

// Job `id` once settled: woken by the service's changes, no polling.
async fn settled(creator: &TorrentCreateService, id: u64) -> UploadJobRow {
    let mut changes = creator.subscribe();
    loop {
        let store = creator.store().clone();
        let row = tokio::task::spawn_blocking(move || store.job(id))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if row.status.settled() {
            return row;
        }
        changes.changed().await.unwrap();
    }
}

fn source_form(path: &Path, more: &str) -> String {
    format!("sourcePath={}{more}", url_encode(&path.to_string_lossy()))
}

// A task is added, listed while it runs or waits, listed Finished once
// made, its .torrent read by a key that controls and refused to one that
// only reads, and deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_is_made_listed_read_and_deleted() {
    let (rig, creator, complete) = rig_creating().await;
    let added = rig
        .post_as(
            "/api/v2/torrentcreator/addTask",
            &source_form(&complete.join("show"), "&startSeeding=false&format=v1"),
            CONTROLLER,
        )
        .await;
    assert_eq!(added.status, StatusCode::OK, "{}", added.body);
    let id = added.json()["taskID"].as_str().unwrap().to_owned();
    let made = settled(&creator, id.parse().unwrap()).await;
    assert_eq!(made.status, UploadStatus::Created);

    let status = rig
        .get(&format!("/api/v2/torrentcreator/status?taskID={id}"))
        .await;
    assert_eq!(status.status, StatusCode::OK);
    let task = &status.json()[0];
    assert_eq!(task["taskID"], id.as_str());
    assert_eq!(task["status"], "Finished");
    assert_eq!(task["format"], "v1");
    assert_eq!(task["ignoreDotfiles"], true);
    assert_eq!(task["private"], false);
    assert!(task["timeFinished"].as_i64().is_some());
    assert!(task.get("progress").is_none());
    let store = creator.store().clone();
    let job = made.id;
    let made_piece = tokio::task::spawn_blocking(move || store.torrent(job))
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .options
        .piece_length;
    assert_eq!(task["pieceSize"], made_piece, "a made task has its size");
    let listed = rig.get("/api/v2/torrentcreator/status").await.json();
    assert_eq!(listed.as_array().unwrap().len(), 1);

    let read = rig
        .send(
            Request::get(format!("/api/v2/torrentcreator/torrentFile?taskID={id}"))
                .header("x-api-key", READER)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(read.status, StatusCode::FORBIDDEN);
    let file = rig
        .app
        .clone()
        .oneshot(
            Request::get(format!("/api/v2/torrentcreator/torrentFile?taskID={id}"))
                .header("x-api-key", CONTROLLER)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(file.status(), StatusCode::OK);
    assert_eq!(
        file.headers()[header::CONTENT_TYPE],
        "application/x-bittorrent"
    );
    let bytes = to_bytes(file.into_body(), usize::MAX).await.unwrap();
    let made = creator.torrent_file(id.parse().unwrap()).await.unwrap().1;
    assert_eq!(bytes, made);

    let deleted = rig
        .post_as(
            "/api/v2/torrentcreator/deleteTask",
            &format!("taskID={id}"),
            CONTROLLER,
        )
        .await;
    assert_eq!(deleted.status, StatusCode::OK);
    let gone = rig
        .get(&format!("/api/v2/torrentcreator/status?taskID={id}"))
        .await;
    assert_eq!(gone.status, StatusCode::NOT_FOUND);
    creator.shutdown().await;
}

// Weaver keeps the .torrent itself: a `torrentFilePath` is refused, and no
// task is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_file_path_is_refused() {
    let (rig, creator, complete) = rig_creating().await;
    let refused = rig
        .post_as(
            "/api/v2/torrentcreator/addTask",
            &source_form(
                &complete.join("show"),
                &format!(
                    "&torrentFilePath={}",
                    url_encode(&complete.join("show.torrent").to_string_lossy())
                ),
            ),
            CONTROLLER,
        )
        .await;
    assert_eq!(
        (refused.status, refused.body.as_str()),
        (StatusCode::BAD_REQUEST, "torrentFilePath is not supported")
    );
    let listed = rig.get("/api/v2/torrentcreator/status").await.json();
    assert_eq!(listed, json!([]));
    creator.shutdown().await;
}

// A control key may make a torrent only of what lies inside a folder it
// may place downloads in, and not of such a folder itself, whose save path
// would lie outside.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_control_key_makes_torrents_only_inside_its_folders() {
    let (rig, creator, complete) = rig_creating().await;
    let outside = rig._dir.path().join("elsewhere");
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("file.bin"), b"data").unwrap();
    for source in [outside.clone(), complete.clone()] {
        let refused = rig
            .post_as(
                "/api/v2/torrentcreator/addTask",
                &source_form(&source, ""),
                CONTROLLER,
            )
            .await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN, "{source:?}");
    }
    let listed = rig.get("/api/v2/torrentcreator/status").await.json();
    assert_eq!(listed, json!([]));
    creator.shutdown().await;
}

// A key that only reads sees a task's trackers as scheme, host and port,
// its web seeds without their secrets, and the tiers as qBittorrent keeps
// them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_hides_tracker_and_web_seed_secrets_from_a_reader() {
    let (rig, creator, complete) = rig_creating().await;
    let trackers = url_encode("https://one.test/announce/PASSKEY||https://two.test/a?pk=SECRET");
    let seeds = url_encode("https://user:pw@seed.test/files?token=SECRET");
    let added = rig
        .post_as(
            "/api/v2/torrentcreator/addTask",
            &source_form(
                &complete.join("show"),
                &format!("&startSeeding=false&trackers={trackers}&urlSeeds={seeds}"),
            ),
            CONTROLLER,
        )
        .await;
    assert_eq!(added.status, StatusCode::OK, "{}", added.body);
    let id = added.json()["taskID"].as_str().unwrap().to_owned();
    let as_reader = rig
        .send(
            Request::get(format!("/api/v2/torrentcreator/status?taskID={id}"))
                .header("x-api-key", READER)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(as_reader.status, StatusCode::OK);
    let task = &as_reader.json()[0];
    assert!(!as_reader.body.contains("PASSKEY"), "{}", as_reader.body);
    assert!(!as_reader.body.contains("SECRET"), "{}", as_reader.body);
    assert_eq!(task["trackers"].as_array().unwrap().len(), 3);
    assert_eq!(task["trackers"][1], "");
    assert_eq!(task["urlSeeds"], json!(["https://seed.test/files"]));
    let as_admin = rig
        .get(&format!("/api/v2/torrentcreator/status?taskID={id}"))
        .await;
    assert!(as_admin.body.contains("PASSKEY"));
    settled(&creator, id.parse().unwrap()).await;
    creator.shutdown().await;
}

// The `torrentFile` answer's status, and its body as text.
async fn file_answer(rig: &Rig, id: &str) -> (StatusCode, String) {
    let file = rig
        .app
        .clone()
        .oneshot(
            Request::get(format!("/api/v2/torrentcreator/torrentFile?taskID={id}"))
                .header("x-api-key", CONTROLLER)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = file.status();
    let body = to_bytes(file.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8_lossy(&body).into_owned())
}

// A .torrent made whose seeding was not added is a failed task, as
// qBittorrent reports one, and its file is refused; Weaver's own job stays
// created.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_whose_seeding_failed_is_listed_failed() {
    let (rig, creator, complete) = rig_creating().await;
    let mut ids = Vec::new();
    // The same data twice: the client already seeds the second one's hash.
    for _ in 0..2 {
        let added = rig
            .post_as(
                "/api/v2/torrentcreator/addTask",
                &source_form(&complete.join("show"), "&startSeeding=true"),
                CONTROLLER,
            )
            .await;
        assert_eq!(added.status, StatusCode::OK, "{}", added.body);
        let id = added.json()["taskID"].as_str().unwrap().to_owned();
        settled(&creator, id.parse().unwrap()).await;
        ids.push(id);
    }
    let row = settled(&creator, ids[1].parse().unwrap()).await;
    assert_eq!(row.status, UploadStatus::Created);
    assert_eq!(
        row.error_code.as_ref().map(|code| code.as_str()),
        Some("TORRENT_SEED_FAILED")
    );

    let status = rig
        .get(&format!("/api/v2/torrentcreator/status?taskID={}", ids[1]))
        .await
        .json();
    assert_eq!(status[0]["status"], "Failed");
    assert_eq!(status[0]["errorMessage"], "Failed to start seeding.");
    assert_eq!(
        file_answer(&rig, &ids[1]).await,
        (StatusCode::CONFLICT, "Torrent creation failed.".to_owned())
    );
    let first = rig
        .get(&format!("/api/v2/torrentcreator/status?taskID={}", ids[0]))
        .await
        .json();
    assert_eq!(first[0]["status"], "Finished");
    assert!(first[0].get("errorMessage").is_none());
    assert_eq!(file_answer(&rig, &ids[0]).await.0, StatusCode::OK);
    creator.shutdown().await;
}

// What qBittorrent's task finds only when it runs makes a failed task, with
// the piece size as asked; a source outside the folders stays refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_time_refusal_is_a_failed_task() {
    let (rig, creator, complete) = rig_creating().await;
    let bad_piece = rig
        .post_as(
            "/api/v2/torrentcreator/addTask",
            &source_form(&complete.join("show"), "&pieceSize=20000"),
            CONTROLLER,
        )
        .await;
    assert_eq!(bad_piece.status, StatusCode::OK, "{}", bad_piece.body);
    let bad_piece = bad_piece.json()["taskID"].as_str().unwrap().to_owned();
    let missing = rig
        .post_as(
            "/api/v2/torrentcreator/addTask",
            &source_form(&complete.join("gone"), ""),
            CONTROLLER,
        )
        .await;
    assert_eq!(missing.status, StatusCode::OK, "{}", missing.body);
    let missing = missing.json()["taskID"].as_str().unwrap().to_owned();
    let outside = rig._dir.path().join("elsewhere").join("gone");
    let refused = rig
        .post_as(
            "/api/v2/torrentcreator/addTask",
            &source_form(&outside, ""),
            CONTROLLER,
        )
        .await;
    assert_ne!(refused.status, StatusCode::OK, "{}", refused.body);

    for (id, piece_size) in [(&bad_piece, 20000), (&missing, 0)] {
        let row = settled(&creator, id.parse().unwrap()).await;
        assert_eq!(row.status, UploadStatus::Failed);
        let task = rig
            .get(&format!("/api/v2/torrentcreator/status?taskID={id}"))
            .await
            .json();
        assert_eq!(task[0]["status"], "Failed");
        assert_eq!(task[0]["pieceSize"], piece_size);
        assert_eq!(
            task[0]["errorMessage"].as_str(),
            row.error_text.as_deref(),
            "{task}"
        );
        assert_eq!(
            file_answer(&rig, id).await,
            (StatusCode::CONFLICT, "Torrent creation failed.".to_owned())
        );
    }
    let listed = rig.get("/api/v2/torrentcreator/status").await.json();
    let listed: Vec<&str> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|task| task["taskID"].as_str().unwrap())
        .collect();
    assert_eq!(listed, vec![bad_piece.as_str(), missing.as_str()]);
    creator.shutdown().await;
}
