// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_server_core::posting::store::{
    MadeTorrent, NewUploadJob, PostingStore, Settle, TorrentJobFormat, TorrentOptions,
    UploadCounters, UploadKind, UploadStatus,
};

const READ_KEY: &str = "torrent-read-key";
const CONTROL_KEY: &str = "torrent-control-key";
const ADMIN_KEY: &str = "torrent-admin-key";

// A root dictionary with a web seed that carries a user, a password and a
// query, and an info dictionary.
const MADE: &[u8] = b"d8:url-listl36:https://u:p@seed.test/f?token=SECRETe4:infod4:name4:showee";

fn upload_torrent_router(db: Database) -> Router {
    let api_key_cache = ApiKeyCache::default();
    for (id, key, scope) in [
        (9_991, READ_KEY, CallerScope::Read),
        (9_992, CONTROL_KEY, CallerScope::Control),
        (9_993, ADMIN_KEY, CallerScope::Admin),
    ] {
        api_key_cache.upsert(ApiKeyAuthRow {
            key_hash: hash_api_key(key),
            id,
            scope,
        });
    }
    let request_auth = RequestAuthContext {
        db,
        auth_cache: LoginAuthCache::default(),
        api_key_cache,
        session_token: SessionToken(Arc::new("browser-session-token".to_string())),
        security: Arc::new(weaver_server_core::security::RuntimeSecurityConfig::default()),
        oauth: Default::default(),
    };
    Router::new()
        .route(
            "/api/uploads/{job_id}/torrent",
            get(jobs::upload_torrent_download_handler),
        )
        .layer(Extension(request_auth))
}

async fn get_torrent(app: Router, uri: &str, key: Option<&str>) -> axum::response::Response {
    let mut request = Request::builder().method("GET").uri(uri);
    if let Some(key) = key {
        request = request.header(header::AUTHORIZATION, format!("Bearer {key}"));
    }
    app.oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

// A created torrent job whose .torrent `made` is kept at `path` as `kept`:
// the record holds the .torrent's length and the kept file's hash.
fn created_job(
    store: &PostingStore<Database>,
    path: &std::path::Path,
    made: &[u8],
    kept: &[u8],
) -> u64 {
    let id = store
        .create_torrent(
            NewUploadJob {
                kind: UploadKind::Torrent,
                name: "show".to_owned(),
                created_at: 0,
                profile_name: None,
                base_dir: "/in".to_owned(),
                total_bytes: 1,
                total_articles: 1,
                staging_bytes: 0,
                plan_format: 1,
                plan: vec![0],
                tags: Vec::new(),
                servers: Vec::new(),
                password: None,
            },
            TorrentOptions {
                source_path: "/in/show".to_owned(),
                format: TorrentJobFormat::Hybrid,
                piece_length: 16_384,
                requested_piece_length: 0,
                total_pieces: 1,
                private: false,
                ignore_dotfiles: false,
                start_seeding: false,
            },
            Default::default(),
        )
        .unwrap();
    store
        .settle_torrent(
            id,
            Settle {
                status: UploadStatus::Created,
                settled_at: 1,
                counters: UploadCounters::default(),
                totals: None,
                failure: None,
                error: None,
                nzb: None,
            },
            Some(MadeTorrent {
                path: path.to_string_lossy().into_owned(),
                len: made.len() as u64,
                blake3: *blake3::hash(kept).as_bytes(),
                info_hash_v1: None,
                info_hash_v2: None,
            }),
            None,
        )
        .unwrap();
    id
}

// A made .torrent names its trackers: a key that only reads is refused. A
// control key has it with its web seeds' secrets taken out, an admin key
// whole, both opened from the sealed file kept on disk; a file that no
// longer matches its record is refused.
#[tokio::test]
async fn a_made_torrent_is_read_with_a_control_key() {
    let db = Database::open_in_memory().unwrap();
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("1.torrent");
    let sealed = weaver_server_core::persistence::encryption::encrypt_bytes(
        db.encryption_key().unwrap(),
        MADE,
    )
    .unwrap();
    std::fs::write(&path, &sealed).unwrap();
    let store = PostingStore::new(db.clone());
    let id = created_job(&store, &path, MADE, &sealed);
    let app = upload_torrent_router(db);
    let uri = format!("/api/uploads/{id}/torrent");

    let response = get_torrent(app.clone(), &uri, Some(READ_KEY)).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    let response = get_torrent(app.clone(), &uri, Some(CONTROL_KEY)).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_DISPOSITION)
            .and_then(|value| value.to_str().ok()),
        Some("attachment; filename=\"show.torrent\"")
    );
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let stripped = weaver_server_core::torrents::without_web_seed_secrets(MADE).unwrap();
    assert_eq!(body.as_ref(), stripped.as_slice());
    assert!(
        body.windows(18)
            .any(|window| window == b"https://seed.test/")
    );
    assert!(!body.windows(6).any(|window| window == b"SECRET"));

    let response = get_torrent(app.clone(), &uri, Some(ADMIN_KEY)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(body.as_ref(), MADE);

    std::fs::write(&path, b"d4:infod4:name4:showee").unwrap();
    let response = get_torrent(app.clone(), &uri, Some(ADMIN_KEY)).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let response = get_torrent(
        app,
        &format!("/api/uploads/{}/torrent", id + 1),
        Some(ADMIN_KEY),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}
