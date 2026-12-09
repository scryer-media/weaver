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
        scope: "control".to_owned(),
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
    format!(
        "sourcePath={}{more}",
        url_encode(&path.to_string_lossy())
    )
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
    assert!(task["timeFinished"].is_i64());
    assert!(task.get("progress").is_none());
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
