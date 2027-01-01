// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_server_core::posting::store::{
    NewUploadJob, PostingCode, PostingStore, Settle, UploadCounters, UploadKind, UploadStatus,
};

const READ_KEY: &str = "upload-read-key";

fn upload_nzb_router(db: Database) -> Router {
    let api_key_cache = ApiKeyCache::default();
    api_key_cache.upsert(ApiKeyAuthRow {
        key_hash: hash_api_key(READ_KEY),
        id: 9_997,
        scope: CallerScope::Read,
    });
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
            "/api/uploads/{job_id}/nzb",
            get(jobs::upload_nzb_download_handler),
        )
        .layer(Extension(request_auth))
}

async fn get_nzb(app: Router, uri: &str, key: Option<&str>) -> axum::response::Response {
    let mut request = Request::builder().method("GET").uri(uri);
    if let Some(key) = key {
        request = request.header(header::AUTHORIZATION, format!("Bearer {key}"));
    }
    app.oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

// A posted job's NZB: a READ key gets the bytes whose BLAKE3 the row holds,
// named as a download's NZB is; no key is refused; an unknown id is not
// found.
#[tokio::test]
async fn a_posted_jobs_nzb_is_read_with_a_read_key() {
    let db = Database::open_in_memory().unwrap();
    let folder = tempfile::tempdir().unwrap();
    let nzb = minimal_nzb("posted");
    let path = folder.path().join("posted.nzb");
    std::fs::write(&path, &nzb).unwrap();
    let hash = *blake3::hash(nzb.as_bytes()).as_bytes();
    let store = PostingStore::new(db.clone());
    let id = store
        .create(NewUploadJob {
            kind: UploadKind::Usenet,
            name: "Show/S01: \"posted\"".to_owned(),
            created_at: 0,
            profile_name: None,
            base_dir: "/in".to_owned(),
            total_bytes: 1,
            total_articles: 1,
            staging_bytes: 0,
            plan_format: 2,
            plan: vec![0],
            tags: Vec::new(),
            servers: Vec::new(),
            password: None,
        })
        .unwrap();
    store
        .settle(
            id,
            Settle {
                status: UploadStatus::Posted,
                settled_at: 1,
                counters: UploadCounters::default(),
                totals: None,
                error: None,
                failure: None,
                nzb: Some((path.to_string_lossy().into_owned(), nzb.len() as u64, hash)),
            },
        )
        .unwrap();
    let row = store.job(id).unwrap().unwrap();
    let app = upload_nzb_router(db);
    let uri = format!("/api/uploads/{id}/nzb");

    let response = get_nzb(app.clone(), &uri, Some(READ_KEY)).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_DISPOSITION)
            .and_then(|value| value.to_str().ok()),
        Some("attachment; filename=\"Show_S01_ _posted_.nzb\"")
    );
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(Some(*blake3::hash(&body).as_bytes()), row.nzb_blake3);

    let response = get_nzb(app.clone(), &uri, None).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let response = get_nzb(app, &format!("/api/uploads/{}/nzb", id + 1), Some(READ_KEY)).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

// A failed job's NZB, of only the articles accepted before it failed, is
// served under the `.failed.nzb` name, its bytes as written.
#[tokio::test]
async fn a_failed_jobs_nzb_is_served_under_the_failed_name() {
    let db = Database::open_in_memory().unwrap();
    let folder = tempfile::tempdir().unwrap();
    let nzb = minimal_nzb("failed");
    let path = folder.path().join("1.failed.nzb");
    std::fs::write(&path, &nzb).unwrap();
    let hash = *blake3::hash(nzb.as_bytes()).as_bytes();
    let store = PostingStore::new(db.clone());
    let id = store
        .create(NewUploadJob {
            kind: UploadKind::Usenet,
            name: "Show.S01".to_owned(),
            created_at: 0,
            profile_name: None,
            base_dir: "/in".to_owned(),
            total_bytes: 1,
            total_articles: 2,
            staging_bytes: 0,
            plan_format: 2,
            plan: vec![0],
            tags: Vec::new(),
            servers: Vec::new(),
            password: None,
        })
        .unwrap();
    store
        .settle(
            id,
            Settle {
                status: UploadStatus::Failed,
                settled_at: 1,
                counters: UploadCounters::default(),
                totals: None,
                error: Some((PostingCode::PostFailed.into(), "refused".to_owned())),
                failure: None,
                nzb: Some((path.to_string_lossy().into_owned(), nzb.len() as u64, hash)),
            },
        )
        .unwrap();
    let app = upload_nzb_router(db);
    let response = get_nzb(app, &format!("/api/uploads/{id}/nzb"), Some(READ_KEY)).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_DISPOSITION)
            .and_then(|value| value.to_str().ok()),
        Some("attachment; filename=\"Show.S01.failed.nzb\"")
    );
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(body.as_ref(), nzb.as_bytes());
}
