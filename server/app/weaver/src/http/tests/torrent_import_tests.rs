// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A qBittorrent's torrents brought over by its saved files.

use std::path::Path;
use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll};

use sha1::{Digest, Sha1};
use tokio::io::{AsyncRead, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio_util::io::ReaderStream;
use weaver_server_core::torrents::queries::TorrentsQueries;
use weaver_server_core::torrents::service::TorrentService;

use super::*;

const CONTROL_KEY: &str = "import-control-key";
const ADMIN_KEY: &str = "import-admin-key";
const PASSKEY: &str = "f00dfacecafe";
const BOUNDARY: &str = "weaver-test-boundary";
const TORRENT: &str = "/api/import/qbittorrent/torrent";
const QUEUE: &str = "/api/import/qbittorrent/queue";

fn router(db: Database, torrents: Option<TorrentService>) -> Router {
    let api_key_cache = ApiKeyCache::default();
    for (id, key, scope) in [
        (9_981, CONTROL_KEY, CallerScope::Control),
        (9_982, ADMIN_KEY, CallerScope::Admin),
    ] {
        api_key_cache.upsert(ApiKeyAuthRow {
            key_hash: hash_api_key(key),
            id,
            scope,
        });
    }
    routes::build_torrent_import_routes(torrent_import::TorrentImports::new(torrents)).layer(
        Extension(RequestAuthContext {
            db,
            auth_cache: LoginAuthCache::default(),
            api_key_cache,
            session_token: SessionToken(Arc::new("browser-session-token".to_string())),
            security: Arc::new(weaver_server_core::security::RuntimeSecurityConfig::default()),
            oauth: Default::default(),
        }),
    )
}

fn form(parts: &[(&str, &[u8])]) -> Vec<u8> {
    let mut body = Vec::new();
    for (name, bytes) in parts {
        body.extend_from_slice(
            format!("--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n")
                .as_bytes(),
        );
        body.extend_from_slice(bytes);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{BOUNDARY}--\r\n").as_bytes());
    body
}

fn posted(path: &str, key: &str, body: Body) -> Request<Body> {
    Request::post(path)
        .header(header::AUTHORIZATION, format!("Bearer {key}"))
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={BOUNDARY}"),
        )
        .body(body)
        .unwrap()
}

// The answer to `parts`: its status, its JSON, and its text.
async fn sent(
    app: &Router,
    path: &str,
    parts: &[(&str, &[u8])],
) -> (StatusCode, serde_json::Value, String) {
    let request = posted(path, ADMIN_KEY, Body::from(form(parts)));
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    crate::http::json_response::tests::written_as_before(&bytes);
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    (status, serde_json::from_str(&text).unwrap(), text)
}

fn bstr(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(format!("{}:", bytes.len()).as_bytes());
    out.extend_from_slice(bytes);
}

pub(super) fn info(name: &str, data: &[u8]) -> Vec<u8> {
    let mut info = b"d".to_vec();
    bstr(&mut info, b"length");
    info.extend_from_slice(format!("i{}e", data.len()).as_bytes());
    bstr(&mut info, b"name");
    bstr(&mut info, name.as_bytes());
    bstr(&mut info, b"piece length");
    info.extend_from_slice(b"i16384e");
    bstr(&mut info, b"pieces");
    let pieces: Vec<u8> = data
        .chunks(16_384)
        .flat_map(|piece| Sha1::digest(piece).to_vec())
        .collect();
    bstr(&mut info, &pieces);
    info.push(b'e');
    info
}

pub(super) fn torrent(info: &[u8]) -> Vec<u8> {
    [b"d4:info", info, b"e"].concat()
}

// What qBittorrent saves beside a torrent of `hash`, finished under
// `/downloads/tv`, its file on disk as `mapped` when that is given.
fn resume(hash: &[u8], mapped: Option<&str>) -> Vec<u8> {
    resume_at(hash, mapped, 1_600_000_100, None)
}

// The same, `completed` in seconds, with the download and the save path it was
// given.
fn resume_at(
    hash: &[u8],
    mapped: Option<&str>,
    completed: u64,
    paths: Option<(&str, &str)>,
) -> Vec<u8> {
    let mut out = b"d".to_vec();
    bstr(&mut out, b"completed_time");
    out.extend_from_slice(format!("i{completed}e").as_bytes());
    bstr(&mut out, b"file-format");
    bstr(&mut out, b"libtorrent resume file");
    bstr(&mut out, b"file-version");
    out.extend_from_slice(b"i2e");
    bstr(&mut out, b"info-hash");
    bstr(&mut out, hash);
    if let Some(mapped) = mapped {
        bstr(&mut out, b"mapped_files");
        out.push(b'l');
        bstr(&mut out, mapped.as_bytes());
        out.push(b'e');
    }
    bstr(&mut out, b"qBt-category");
    bstr(&mut out, b"nowhere");
    if let Some((download, save)) = paths {
        bstr(&mut out, b"qBt-downloadPath");
        bstr(&mut out, download.as_bytes());
        bstr(&mut out, b"qBt-savePath");
        bstr(&mut out, save.as_bytes());
    }
    bstr(&mut out, b"save_path");
    bstr(&mut out, b"/downloads/tv");
    bstr(&mut out, b"trackers");
    out.extend_from_slice(b"ll");
    bstr(
        &mut out,
        format!("https://tracker.example.test/{PASSKEY}/announce").as_bytes(),
    );
    out.extend_from_slice(b"ee");
    out.push(b'e');
    out
}

fn asked(mode: &str, to: &Path) -> Vec<u8> {
    serde_json::json!({
        "mode": mode,
        "pathMap": [{ "from": "/downloads/tv", "to": to.to_string_lossy() }],
    })
    .to_string()
    .into_bytes()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_saved_torrent_is_previewed_then_brought_over_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let torrents = torrent_graphql::started(dir.path(), &db, None).await;
    let app = router(db, Some(torrents.clone()));
    let data = vec![5u8; 20_000];
    let here = dir.path().join("here");
    std::fs::create_dir(&here).unwrap();
    std::fs::write(here.join("one.mkv.!qB"), &data).unwrap();
    let info = info("one.mkv", &data);
    let hash = Sha1::digest(&info);
    let (torrent, resume) = (torrent(&info), resume(&hash, Some("one.mkv.!qB")));
    let parts = |request| -> [(&'static str, Vec<u8>); 3] {
        [
            ("request", request),
            ("resume", resume.clone()),
            ("torrent", torrent.clone()),
        ]
    };
    let send = async |mode| {
        let parts = parts(asked(mode, &here));
        let parts = parts
            .each_ref()
            .map(|(name, bytes)| (*name, bytes.as_slice()));
        let (status, answer, text) = sent(&app, TORRENT, &parts).await;
        assert_eq!(status, StatusCode::OK, "{text}");
        assert!(!text.contains(PASSKEY) && !text.contains("tracker.example"));
        answer
    };

    let id: String = hash.iter().map(|byte| format!("{byte:02x}")).collect();
    let preview = send("preview").await;
    assert_eq!(
        preview,
        serde_json::json!({
            "id": id,
            "name": "one.mkv",
            "infoHashV1": id,
            "infoHashV2": null,
            "sizeBytes": 20_000,
            "sourcePath": "/downloads/tv",
            "mappedPath": here.to_string_lossy(),
            "pathState": "USABLE",
            "autoManaged": true,
            "finalState": "NOT_KNOWN",
            "finalSourcePath": null,
            "finalMappedPath": null,
            "filesTotal": 1,
            "filesFound": 1,
            "unfinishedNames": 1,
            "category": "nowhere",
            "categoryKnown": false,
            "tags": [],
            "wasRunning": true,
            "private": false,
            "hasMetadata": true,
            "alreadyHere": false,
            "goal": null,
            "outcome": null,
            "refusal": null,
            "jobId": null,
        })
    );
    assert!(here.join("one.mkv.!qB").exists());

    let added = send("apply").await;
    assert_eq!(added["outcome"], "ADDED");
    assert_eq!(std::fs::read(here.join("one.mkv")).unwrap(), data);
    assert!(!here.join("one.mkv.!qB").exists());

    let again = send("apply").await;
    assert_eq!(again["outcome"], "ALREADY_HERE");
    assert_eq!(again["alreadyHere"], true);
    assert_eq!(again["refusal"], serde_json::Value::Null);
    assert_eq!(again["jobId"], added["jobId"]);
    assert!(again["jobId"].is_u64());
    torrents.stop().await;
}

// One in its download path or in another folder, finished or not, is told with
// the save path it goes to, and its row has that move. One in its save path
// already stays where it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_goes_to_its_save_path() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let torrents = torrent_graphql::started(dir.path(), &db, None).await;
    let app = router(db.clone(), Some(torrents.clone()));
    let here = dir.path().join("here");
    let done = dir.path().join("done");
    std::fs::create_dir(&here).unwrap();
    let null = serde_json::Value::Null;
    let send =
        async |mode: &str, whole: &[(&str, &Path)], name: &str, completed, download, save| {
            let info = info(name, &[7; 20_000]);
            let mapped = format!("{name}.!qB");
            let map: Vec<_> = whole
                .iter()
                .map(|(from, to)| serde_json::json!({ "from": from, "to": to.to_string_lossy() }))
                .collect();
            let request = serde_json::json!({ "mode": mode, "pathMap": map }).to_string();
            let resume = resume_at(
                &Sha1::digest(&info),
                Some(&mapped),
                completed,
                Some((download, save)),
            );
            let parts: [(&str, &[u8]); 3] = [
                ("request", request.as_bytes()),
                ("resume", &resume),
                ("torrent", &torrent(&info)),
            ];
            let (status, answer, text) = sent(&app, TORRENT, &parts).await;
            assert_eq!(status, StatusCode::OK, "{text}");
            answer
        };
    // None of its pieces is there.
    for name in ["one.mkv", "two.mkv", "three.mkv", "four.mkv", "five.mkv"] {
        std::fs::write(here.join(format!("{name}.!qB")), [0; 20_000]).unwrap();
    }
    let at = "/downloads/tv";
    let files_only: &[(&str, &Path)] = &[(at, &here)];
    let both: &[(&str, &Path)] = &[(at, &here), ("/done", &done)];

    // A path that climbs is none the map names.
    for save in ["/done/tv", "/done/../etc"] {
        let map = if save == "/done/tv" { files_only } else { both };
        for (mode, outcome) in [("preview", null.clone()), ("apply", "REFUSED".into())] {
            let answer = send(mode, map, "one.mkv", 0, at, save).await;
            assert_eq!(answer["pathState"], "USABLE");
            assert_eq!(answer["finalSourcePath"], save);
            assert_eq!(answer["finalMappedPath"], null);
            assert_eq!(answer["refusal"], "FINAL_NOT_MAPPED");
            assert_eq!(answer["outcome"], outcome);
            assert_eq!(answer["jobId"], null);
        }
        assert!(here.join("one.mkv.!qB").exists());
    }

    let last = done.join("tv").to_string_lossy().into_owned();
    let preview = send("preview", both, "one.mkv", 0, at, "/done/tv").await;
    assert_eq!(preview["autoManaged"], false);
    assert_eq!(preview["finalState"], "MOVES");
    assert_eq!(preview["finalSourcePath"], "/done/tv");
    assert_eq!(preview["finalMappedPath"], last);
    assert_eq!(preview["refusal"], null);

    for (name, completed, download, save, moves_to) in [
        ("one.mkv", 0, at, "/done/tv", Some(last.clone())),
        ("two.mkv", 1_600_000_100, at, "/done/tv", Some(last.clone())),
        ("three.mkv", 0, "/elsewhere", at, None),
        ("four.mkv", 0, "/elsewhere", "/done/tv", Some(last)),
        ("five.mkv", 1_600_000_100, "/elsewhere", at, None),
    ] {
        let answer = send("apply", both, name, completed, download, save).await;
        assert_eq!(answer["outcome"], "ADDED", "{name}");
        let state = if moves_to.is_some() { "MOVES" } else { "STAYS" };
        assert_eq!(answer["finalState"], state, "{name}");
        assert_eq!(answer["finalSourcePath"].is_null(), moves_to.is_none());
        let job_id = JobId(answer["jobId"].as_u64().unwrap());
        let record = db.get_torrent(job_id).unwrap().unwrap();
        assert_eq!(record.move_to, moves_to, "{name}");
        assert_eq!(
            record.files_dir.as_deref(),
            Some(here.to_string_lossy().as_ref())
        );
        assert!(here.join(name).exists());
    }
    assert!(!done.exists());
    torrents.stop().await;
}

// One that is managed automatically goes where qBittorrent's
// settings put it, and stays where it is when the request does not say.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_automatically_managed_torrent_goes_where_the_settings_put_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let torrents = torrent_graphql::started(dir.path(), &db, None).await;
    let app = router(db.clone(), Some(torrents.clone()));
    let (here, done) = (dir.path().join("here"), dir.path().join("done"));
    std::fs::create_dir(&here).unwrap();
    let map = serde_json::json!([
        { "from": "/downloads/tv", "to": here.to_string_lossy() },
        { "from": "/done", "to": done.to_string_lossy() },
    ]);
    let uncategorized = |resume: Vec<u8>| -> Vec<u8> {
        let (with, without) = (b"7:nowhere", b"0:");
        let at = resume.windows(with.len()).position(|part| part == with);
        let (before, after) = resume.split_at(at.unwrap());
        [before, without, &after[with.len()..]].concat()
    };
    let paths = |path: Option<&str>| {
        serde_json::json!({
            "defaultSavePath": "/done/all",
            "categories": [{ "name": "nowhere", "savePath": path }],
        })
    };
    let listed_nowhere = serde_json::json!({ "defaultSavePath": "/done/all" });
    let none = serde_json::Value::Null;
    for (name, save_paths, category, to) in [
        ("one.mkv", none.clone(), true, None),
        ("two.mkv", listed_nowhere.clone(), true, None),
        ("three.mkv", paths(Some("/done/cat")), true, Some("cat")),
        ("four.mkv", paths(None), true, Some("all/nowhere")),
        ("five.mkv", listed_nowhere, false, Some("all")),
    ] {
        std::fs::write(here.join(name), [0; 20_000]).unwrap();
        let info = info(name, &[7; 20_000]);
        let resume = resume_at(&Sha1::digest(&info), None, 0, None);
        let resume = if category {
            resume
        } else {
            uncategorized(resume)
        };
        let torrent = torrent(&info);
        let send = async |mode: &str| {
            let request =
                serde_json::json!({ "mode": mode, "pathMap": &map, "savePaths": &save_paths })
                    .to_string();
            let parts: [(&str, &[u8]); 3] = [
                ("request", request.as_bytes()),
                ("resume", &resume),
                ("torrent", &torrent),
            ];
            let (status, answer, text) = sent(&app, TORRENT, &parts).await;
            assert_eq!(status, StatusCode::OK, "{text}");
            answer
        };
        let state = if to.is_some() { "MOVES" } else { "NOT_KNOWN" };
        let from = to.map(|to| format!("/done/{to}"));
        let to = to.map(|to| {
            let dir = to.split('/').fold(done.clone(), |dir, part| dir.join(part));
            dir.to_string_lossy().into_owned()
        });
        let preview = send("preview").await;
        assert_eq!(preview["autoManaged"], true, "{name}");
        assert_eq!(preview["finalState"], state, "{name}");
        assert_eq!(preview["finalSourcePath"], serde_json::json!(from));
        assert_eq!(preview["finalMappedPath"], serde_json::json!(to));
        assert_eq!(preview["refusal"], none, "{name}");
        let added = send("apply").await;
        assert_eq!(added["outcome"], "ADDED", "{name}");
        let job_id = JobId(added["jobId"].as_u64().unwrap());
        let record = db.get_torrent(job_id).unwrap().unwrap();
        assert_eq!(record.move_to, to, "{name}");
    }
    torrents.stop().await;
}

// The name an operator gave a torrent in qBittorrent is the one it is previewed
// by and the one it has here. Its files keep theirs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_given_in_qbittorrent_is_the_torrents_name() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let torrents = torrent_graphql::started(dir.path(), &db, None).await;
    let app = router(db.clone(), Some(torrents.clone()));
    let here = dir.path().join("here");
    std::fs::create_dir(&here).unwrap();
    let data = vec![5u8; 20_000];
    std::fs::write(here.join("one.mkv"), &data).unwrap();
    let info = info("one.mkv", &data);
    let resume = resume(&Sha1::digest(&info), None);
    let category = b"7:nowhere";
    let at = resume
        .windows(category.len())
        .position(|part| part == category);
    let (before, after) = resume.split_at(at.unwrap() + category.len());
    let resume = [before, b"8:qBt-name12:My Own Name.", after].concat();
    let torrent = torrent(&info);
    let mut answers = Vec::new();
    for mode in ["preview", "apply"] {
        let request = asked(mode, &here);
        let parts: [(&str, &[u8]); 3] = [
            ("request", &request),
            ("resume", &resume),
            ("torrent", &torrent),
        ];
        let (status, answer, text) = sent(&app, TORRENT, &parts).await;
        assert_eq!(status, StatusCode::OK, "{text}");
        assert_eq!(answer["name"], "My Own Name.", "{mode}");
        answers.push(answer);
    }
    let job_id = JobId(answers[1]["jobId"].as_u64().unwrap());
    let view = torrents.torrent(job_id).await.unwrap();
    assert_eq!(view.name, "My Own Name.");
    assert_eq!(view.original_name, "one.mkv");
    let record = db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(record.custom_name.as_deref(), Some("My Own Name."));
    assert_eq!(std::fs::read(here.join("one.mkv")).unwrap(), data);
    assert_eq!(std::fs::read_dir(&here).unwrap().count(), 1);
    torrents.stop().await;
}

// A magnet without metadata has no size, and a path no pair names is not
// mapped: it is told so before anything is added.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_without_metadata_and_an_unmapped_path_answer_null() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let torrents = torrent_graphql::started(dir.path(), &db, None).await;
    let app = router(db, Some(torrents.clone()));
    let resume = resume(&[9; 20], None);
    let request = br#"{"mode":"apply"}"#;
    let (status, answer, _) =
        sent(&app, TORRENT, &[("request", request), ("resume", &resume)]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(answer["hasMetadata"], false);
    assert_eq!(answer["sizeBytes"], serde_json::Value::Null);
    assert_eq!(answer["mappedPath"], serde_json::Value::Null);
    assert_eq!(answer["pathState"], "NOT_MAPPED");
    assert_eq!(answer["outcome"], "REFUSED");
    assert_eq!(answer["refusal"], "NOT_MAPPED");
    torrents.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_that_cannot_be_read_is_answered_by_code() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let torrents = torrent_graphql::started(dir.path(), &db, None).await;
    let app = router(db.clone(), Some(torrents.clone()));
    let request = asked("preview", dir.path());
    let resume = resume(&[9; 20], None);
    let long = vec![b' '; 256 * 1024 + 1];
    let other = torrent(&info("one.mkv", b"one"));
    let bad = StatusCode::BAD_REQUEST;
    let categories: Vec<_> = (0..513)
        .map(|n| serde_json::json!({ "name": n.to_string() }))
        .collect();
    let many = serde_json::json!({ "mode": "preview", "savePaths": { "categories": categories } })
        .to_string();
    type Parts<'a> = &'a [(&'a str, &'a [u8])];
    let cases: [(Parts, StatusCode, serde_json::Value); 7] = [
        (
            &[("request", &long)],
            StatusCode::PAYLOAD_TOO_LARGE,
            serde_json::json!({ "code": "TORRENT_IMPORT_TOO_LARGE" }),
        ),
        (
            &[("request", &request)],
            bad,
            serde_json::json!({ "code": "TORRENT_IMPORT_BAD_REQUEST" }),
        ),
        (
            &[("request", b"{}"), ("resume", &resume)],
            bad,
            serde_json::json!({ "code": "TORRENT_IMPORT_BAD_REQUEST" }),
        ),
        (
            &[("request", many.as_bytes()), ("resume", &resume)],
            bad,
            serde_json::json!({ "code": "TORRENT_IMPORT_BAD_REQUEST" }),
        ),
        (
            &[("request", &request), ("surprise", b"")],
            bad,
            serde_json::json!({ "code": "TORRENT_IMPORT_BAD_REQUEST" }),
        ),
        (
            &[("request", &request), ("resume", b"not bencode")],
            bad,
            serde_json::json!({ "code": "TORRENT_IMPORT_INVALID", "reason": "NOT_BENCODE" }),
        ),
        (
            &[
                ("request", &request),
                ("resume", &resume),
                ("torrent", &other),
            ],
            bad,
            serde_json::json!({ "code": "TORRENT_IMPORT_INVALID", "reason": "INFO_HASH_MISMATCH" }),
        ),
    ];
    for (parts, status, answer) in cases {
        let (was, body, _) = sent(&app, TORRENT, parts).await;
        assert_eq!((was, body), (status, answer));
    }
    torrents.stop().await;

    let off = router(db, None);
    let (status, body, _) = sent(&off, TORRENT, &[("request", &request)]).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body, serde_json::json!({ "code": "TORRENTS_DISABLED" }));
}

#[tokio::test]
async fn the_queue_is_answered_in_its_order() {
    let app = router(Database::open_in_memory().unwrap(), None);
    let (first, second) = ("AB".repeat(20), "01".repeat(20));
    let queue = format!("{first}\n{second}\n{first}\n");
    let (status, body, _) = sent(&app, QUEUE, &[("queue", queue.as_bytes())]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        serde_json::json!({ "ids": ["ab".repeat(20), second] })
    );

    // Past the part's own limit, and past that of the whole body.
    for over in [4_800_001, 5_000_000] {
        let (status, body, _) = sent(&app, QUEUE, &[("queue", &vec![b'\n'; over])]).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            body,
            serde_json::json!({ "code": "TORRENT_IMPORT_TOO_LARGE" })
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Heard {
    Began(usize),
    Ended(usize),
}

// A body the test writes, which says when it is first asked for and when it
// is read out.
struct Watched {
    of: usize,
    began: bool,
    // The bytes still to be read.
    left: usize,
    read: DuplexStream,
    heard: Arc<Mutex<Vec<Heard>>>,
    moved: tokio::sync::watch::Sender<usize>,
}

impl Watched {
    fn tell(&self, heard: Heard) {
        self.heard.lock().unwrap().push(heard);
        self.moved.send_modify(|moved| *moved += 1);
    }
}

impl AsyncRead for Watched {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if !std::mem::replace(&mut self.began, true) {
            self.tell(Heard::Began(self.of));
        }
        let before = buffer.filled().len();
        let read = Pin::new(&mut self.read).poll_read(cx, buffer);
        let taken = buffer.filled().len() - before;
        self.left -= taken;
        if taken > 0 && self.left == 0 {
            self.tell(Heard::Ended(self.of));
        }
        read
    }
}

struct Bodies {
    heard: Arc<Mutex<Vec<Heard>>>,
    moved: tokio::sync::watch::Sender<usize>,
}

impl Bodies {
    fn new() -> Self {
        Self {
            heard: Arc::default(),
            moved: tokio::sync::watch::channel(0).0,
        }
    }

    fn body(&self, of: usize, length: usize) -> (Body, DuplexStream) {
        let (write, read) = tokio::io::duplex(1 << 16);
        let watched = Watched {
            of,
            began: false,
            left: length,
            read,
            heard: Arc::clone(&self.heard),
            moved: self.moved.clone(),
        };
        (Body::from_stream(ReaderStream::new(watched)), write)
    }

    fn heard(&self) -> Vec<Heard> {
        self.heard.lock().unwrap().clone()
    }

    async fn began(&self, of: usize) {
        let mut moved = self.moved.subscribe();
        moved
            .wait_for(|_| self.heard().contains(&Heard::Began(of)))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_key_that_is_not_an_admins_is_refused_before_its_body_is_read() {
    let app = router(Database::open_in_memory().unwrap(), None);
    let bodies = Bodies::new();
    for (of, path) in [TORRENT, QUEUE].into_iter().enumerate() {
        let (body, _write) = bodies.body(of, 1);
        let response = app
            .clone()
            .oneshot(posted(path, CONTROL_KEY, body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }
    assert_eq!(bodies.heard(), []);
}

// Two at once hold their files in memory. A third's body is not asked for
// until one of them is read out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_third_import_waits_for_one_of_two_under_way() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let torrents = torrent_graphql::started(dir.path(), &db, None).await;
    let app = router(db, Some(torrents.clone()));
    let bodies = Bodies::new();
    let whole = form(&[
        ("request", &asked("preview", dir.path())),
        ("resume", &resume(&[9; 20], None)),
    ]);
    let send = |of| {
        let (body, write) = bodies.body(of, whole.len());
        (app.clone().oneshot(posted(TORRENT, ADMIN_KEY, body)), write)
    };
    let mut writes = Vec::new();
    let mut under_way = Vec::new();
    for of in 0..2 {
        let (answer, write) = send(of);
        under_way.push(tokio::spawn(answer));
        writes.push(write);
        bodies.began(of).await;
    }
    let (third, write) = send(2);
    writes.push(write);
    let mut third = Box::pin(third);
    let waits = std::future::poll_fn(|cx| Poll::Ready(third.as_mut().poll(cx).is_pending())).await;
    assert!(waits);
    assert!(!bodies.heard().contains(&Heard::Began(2)));
    under_way.push(tokio::spawn(third));

    for mut write in writes {
        write.write_all(&whole).await.unwrap();
        write.shutdown().await.unwrap();
    }
    for answer in under_way {
        assert_eq!(answer.await.unwrap().unwrap().status(), StatusCode::OK);
    }
    let heard = bodies.heard();
    let at = |what| heard.iter().position(|heard| *heard == what).unwrap();
    assert!(at(Heard::Ended(0)).min(at(Heard::Ended(1))) < at(Heard::Began(2)));
    torrents.stop().await;
}
