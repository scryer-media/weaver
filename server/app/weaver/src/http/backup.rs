// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::{path::PathBuf, sync::Arc};

use axum::body::Body;
use axum::extract::{
    ConnectInfo, DefaultBodyLimit, Extension, FromRequestParts, Multipart, Path,
    multipart::{Field, MultipartError},
};
use axum::http::{HeaderMap, StatusCode, header, request::Parts};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use serde::Deserialize;
use std::net::SocketAddr;
use tokio_util::io::ReaderStream;
use tower_http::limit::RequestBodyLimitLayer;

use weaver_server_api::{
    BackupService, BackupStatus, CategoryRemapInput, RestoreOptions, backup_error_status_code,
};
use weaver_server_core::Database;
use weaver_server_core::auth::{ApiKeyCache, LoginAuthCache};
use weaver_server_core::security::RuntimeSecurityConfig;
use weaver_server_disk::store::{Disk, DiskFile, DiskStream, Location, OpenMode};

use crate::http::json_response::JsonResponse;
use weaver_server_api::refusal_code::RefusalCode;

struct BackupDownload {
    file: DiskStream,
    _temporary_directory: Option<tempfile::TempDir>,
}

impl tokio::io::AsyncRead for BackupDownload {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.file).poll_read(cx, buffer)
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct BackupExportRequest {
    password: Option<String>,
}

pub(super) struct BackupHandlerState {
    db: Database,
    auth_cache: LoginAuthCache,
    api_key_cache: ApiKeyCache,
    backup: BackupService,
    session_token: Arc<String>,
    security: RuntimeSecurityConfig,
}

impl<S> FromRequestParts<S> for BackupHandlerState
where
    S: Send + Sync,
{
    type Rejection = StatusCode;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let Extension(db) = Extension::<Database>::from_request_parts(parts, state)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let Extension(auth_cache) = Extension::<LoginAuthCache>::from_request_parts(parts, state)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let Extension(api_key_cache) = Extension::<ApiKeyCache>::from_request_parts(parts, state)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let Extension(backup) = Extension::<BackupService>::from_request_parts(parts, state)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let Extension(super::SessionToken(session_token)) =
            Extension::<super::SessionToken>::from_request_parts(parts, state)
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let Extension(security) =
            Extension::<RuntimeSecurityConfig>::from_request_parts(parts, state)
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        Ok(Self {
            db,
            auth_cache,
            api_key_cache,
            backup,
            session_token,
            security,
        })
    }
}

async fn require_admin(
    db: &Database,
    auth_cache: &LoginAuthCache,
    api_key_cache: &ApiKeyCache,
    session_token: &str,
    security: &RuntimeSecurityConfig,
    peer: Option<SocketAddr>,
    headers: &HeaderMap,
) -> Result<(), super::Refused> {
    let scope = super::auth::resolve_scope(
        db,
        auth_cache,
        api_key_cache,
        session_token,
        security,
        super::auth::BrowserSessionPolicy::TrustedPeer(peer),
        headers,
    )
    .await
    .map_err(super::Refused::Caller)?;
    if scope.is_admin() {
        Ok(())
    } else {
        Err(super::Refused::Scope)
    }
}

pub(super) async fn backup_status_handler(
    Extension(backup): Extension<BackupService>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
) -> Response {
    if let Err(refused) = require_admin(
        &request_auth.db,
        &request_auth.auth_cache,
        &request_auth.api_key_cache,
        request_auth.session_token.0.as_str(),
        &request_auth.security,
        peer.map(|Extension(ConnectInfo(peer))| peer),
        &headers,
    )
    .await
    {
        return super::refusal_response(refused, &headers);
    }
    match backup.status().await {
        Ok(status) => JsonResponse::<BackupStatus>(status).into_response(),
        Err(_) => super::coded_status_response(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

// A refused backup request: the coded refusal, or `REAUTH_REQUIRED` when the
// administrator's password check is due.
fn backup_auth_error(refused: super::Refused, headers: &HeaderMap) -> Response {
    if refused == super::Refused::Caller(StatusCode::PRECONDITION_REQUIRED) {
        return super::coded_error_response(
            StatusCode::PRECONDITION_REQUIRED,
            RefusalCode::ReauthRequired,
            "recent password verification required",
        );
    }
    super::refusal_response(refused, headers)
}

pub(super) async fn backup_export_handler(
    Extension(backup): Extension<BackupService>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Json(body): Json<BackupExportRequest>,
) -> Response {
    if let Err(refused) = super::auth::require_fresh_admin(
        &request_auth,
        peer.map(|Extension(ConnectInfo(peer))| peer),
        &headers,
    )
    .await
    {
        return backup_auth_error(refused, &headers);
    }
    match backup.create_backup(body.password).await {
        Ok(artifact) => {
            let (filename, path, temporary_directory) = artifact.into_parts();
            match Disk::local()
                .open(Location::local(path), OpenMode::Read)
                .await
            {
                Ok(file) => (
                    [
                        (header::CONTENT_TYPE, "application/octet-stream".to_string()),
                        (
                            header::CONTENT_DISPOSITION,
                            format!("attachment; filename=\"{filename}\""),
                        ),
                    ],
                    Body::from_stream(ReaderStream::new(BackupDownload {
                        file: file.stream(),
                        _temporary_directory: temporary_directory,
                    })),
                )
                    .into_response(),
                Err(error) => super::status_error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("failed to open backup artifact: {error}"),
                ),
            }
        }
        Err(error) => {
            super::status_error_response(backup_error_status_code(&error), &error.to_string())
        }
    }
}

pub(super) async fn backup_create_handler(
    Extension(backup): Extension<BackupService>,
    Extension(auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Json(body): Json<BackupExportRequest>,
) -> Response {
    if let Err(refused) = super::auth::require_fresh_admin(
        &auth,
        peer.map(|Extension(ConnectInfo(peer))| peer),
        &headers,
    )
    .await
    {
        return backup_auth_error(refused, &headers);
    }
    match backup.create_stored_backup(body.password).await {
        Ok(info) => (StatusCode::ACCEPTED, JsonResponse(info)).into_response(),
        Err(error) => {
            super::status_error_response(backup_error_status_code(&error), &error.to_string())
        }
    }
}

pub(super) async fn backup_download_handler(
    Extension(backup): Extension<BackupService>,
    Extension(auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Path(filename): Path<String>,
) -> Response {
    if let Err(refused) = require_admin(
        &auth.db,
        &auth.auth_cache,
        &auth.api_key_cache,
        auth.session_token.0.as_str(),
        &auth.security,
        peer.map(|Extension(ConnectInfo(peer))| peer),
        &headers,
    )
    .await
    {
        return backup_auth_error(refused, &headers);
    }
    let token = headers
        .get("x-weaver-backup-token")
        .and_then(|value| value.to_str().ok());
    if !match token {
        Some(token) => backup.consume_download_token(&filename, token).await,
        None => false,
    } {
        return super::coded_error_response(
            StatusCode::FORBIDDEN,
            RefusalCode::Forbidden,
            "a valid backup download token is required",
        );
    }
    match backup.backup_artifact(&filename).await {
        Ok(artifact) => {
            let (filename, path, temporary_directory) = artifact.into_parts();
            match Disk::local()
                .open(Location::local(path), OpenMode::Read)
                .await
            {
                Ok(file) => (
                    [
                        (header::CONTENT_TYPE, "application/octet-stream".to_string()),
                        (
                            header::CONTENT_DISPOSITION,
                            format!("attachment; filename=\"{filename}\""),
                        ),
                        (header::CACHE_CONTROL, "no-store".into()),
                    ],
                    Body::from_stream(ReaderStream::new(BackupDownload {
                        file: file.stream(),
                        _temporary_directory: temporary_directory,
                    })),
                )
                    .into_response(),
                Err(error) => super::status_error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &error.to_string(),
                ),
            }
        }
        Err(error) => {
            super::status_error_response(backup_error_status_code(&error), &error.to_string())
        }
    }
}

pub(super) async fn backup_delete_handler(
    Extension(backup): Extension<BackupService>,
    Extension(auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Path(filename): Path<String>,
) -> Response {
    if let Err(refused) = super::auth::require_fresh_admin(
        &auth,
        peer.map(|Extension(ConnectInfo(peer))| peer),
        &headers,
    )
    .await
    {
        return backup_auth_error(refused, &headers);
    }
    match backup.delete_backup(&filename).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => super::coded_status_response(StatusCode::NOT_FOUND),
        Err(error) => {
            super::status_error_response(backup_error_status_code(&error), &error.to_string())
        }
    }
}

pub(super) async fn backup_inspect_handler(
    BackupHandlerState {
        db,
        auth_cache,
        api_key_cache,
        backup,
        session_token,
        security,
    }: BackupHandlerState,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    multipart: Multipart,
) -> Response {
    let request_auth = super::RequestAuthContext {
        db: db.clone(),
        auth_cache: auth_cache.clone(),
        api_key_cache: api_key_cache.clone(),
        session_token: super::SessionToken(session_token.clone()),
        security: Arc::new(security.clone()),
        oauth: Default::default(),
    };
    if let Err(refused) = super::auth::require_fresh_admin(
        &request_auth,
        peer.map(|Extension(ConnectInfo(peer))| peer),
        &headers,
    )
    .await
    {
        return backup_auth_error(refused, &headers);
    }
    match parse_backup_upload(multipart, security.backup_upload_limit_bytes).await {
        Ok(upload) => {
            let target_data_dir = upload
                .data_dir
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(PathBuf::from);
            let result = match target_data_dir {
                Some(target_data_dir) => {
                    backup
                        .inspect_backup_for_target(
                            &upload.file_path,
                            upload.password,
                            &target_data_dir,
                        )
                        .await
                }
                None => {
                    backup
                        .inspect_backup(&upload.file_path, upload.password)
                        .await
                }
            };
            match result {
                Ok(result) => JsonResponse(result).into_response(),
                Err(error) => super::status_error_response(
                    backup_error_status_code(&error),
                    &error.to_string(),
                ),
            }
        }
        Err((status, message)) => super::status_error_response(status, &message),
    }
}

pub(super) async fn backup_restore_handler(
    BackupHandlerState {
        db,
        auth_cache,
        api_key_cache,
        backup,
        session_token,
        security,
    }: BackupHandlerState,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    multipart: Multipart,
) -> Response {
    let request_auth = super::RequestAuthContext {
        db: db.clone(),
        auth_cache: auth_cache.clone(),
        api_key_cache: api_key_cache.clone(),
        session_token: super::SessionToken(session_token.clone()),
        security: Arc::new(security.clone()),
        oauth: Default::default(),
    };
    if let Err(refused) = super::auth::require_fresh_admin(
        &request_auth,
        peer.map(|Extension(ConnectInfo(peer))| peer),
        &headers,
    )
    .await
    {
        return backup_auth_error(refused, &headers);
    }
    match parse_backup_upload(multipart, security.backup_upload_limit_bytes).await {
        Ok(upload) => {
            let options = RestoreOptions {
                data_dir: upload.data_dir.unwrap_or_default(),
                intermediate_dir: upload.intermediate_dir,
                complete_dir: upload.complete_dir,
                category_remaps: upload.category_remaps,
            };
            if options.data_dir.trim().is_empty() {
                return super::status_error_response(
                    StatusCode::BAD_REQUEST,
                    "data_dir is required",
                );
            }
            match backup
                .restore_backup(&upload.file_path, upload.password, options)
                .await
            {
                Ok(report) => JsonResponse(report).into_response(),
                Err(error) => super::status_error_response(
                    backup_error_status_code(&error),
                    &error.to_string(),
                ),
            }
        }
        Err((status, message)) => super::status_error_response(status, &message),
    }
}

struct ParsedBackupUpload {
    _temp_dir: tempfile::TempDir,
    file_path: PathBuf,
    password: Option<String>,
    data_dir: Option<String>,
    intermediate_dir: Option<String>,
    complete_dir: Option<String>,
    category_remaps: Vec<CategoryRemapInput>,
}

// Routes that take a backup upload of up to `limit` bytes. The extractor's own
// limit is off: this one stands for it, and a body past it is then an error
// the extractor names as too large.
pub(super) fn upload_routes(routes: Router, limit: usize) -> Router {
    routes
        .route_layer(DefaultBodyLimit::disable())
        .route_layer(RequestBodyLimitLayer::new(limit))
}

fn multipart_error_response(error: MultipartError) -> (StatusCode, String) {
    (error.status(), error.body_text())
}

struct MultipartByteLimiter {
    consumed: u64,
    limit: u64,
}

const MAX_BACKUP_TEXT_FIELD_BYTES: usize = 1024 * 1024;
pub(super) const BACKUP_MULTIPART_METADATA_LIMIT_BYTES: usize = 5 * MAX_BACKUP_TEXT_FIELD_BYTES;
pub(super) const BACKUP_MULTIPART_ENVELOPE_ALLOWANCE_BYTES: usize =
    BACKUP_MULTIPART_METADATA_LIMIT_BYTES + 1024 * 1024;

impl MultipartByteLimiter {
    fn new(limit: u64) -> Self {
        Self { consumed: 0, limit }
    }

    fn consume(&mut self, len: usize) -> Result<(), (StatusCode, String)> {
        self.consumed = self.consumed.saturating_add(len as u64);
        if self.consumed > self.limit {
            return Err((
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("backup upload exceeds {} bytes", self.limit),
            ));
        }
        Ok(())
    }
}

async fn read_field_bytes_limited(
    mut field: Field<'_>,
    limiter: &mut MultipartByteLimiter,
) -> Result<Vec<u8>, (StatusCode, String)> {
    let mut bytes = Vec::new();
    while let Some(chunk) = field.chunk().await.map_err(multipart_error_response)? {
        limiter.consume(chunk.len())?;
        if bytes.len().saturating_add(chunk.len()) > MAX_BACKUP_TEXT_FIELD_BYTES {
            return Err((
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("backup text field exceeds {MAX_BACKUP_TEXT_FIELD_BYTES} bytes"),
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

async fn read_text_field_limited(
    field: Field<'_>,
    limiter: &mut MultipartByteLimiter,
) -> Result<String, (StatusCode, String)> {
    let bytes = read_field_bytes_limited(field, limiter).await?;
    String::from_utf8(bytes).map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))
}

async fn drain_field_limited(
    mut field: Field<'_>,
    limiter: &mut MultipartByteLimiter,
) -> Result<(), (StatusCode, String)> {
    while let Some(chunk) = field.chunk().await.map_err(multipart_error_response)? {
        limiter.consume(chunk.len())?;
    }
    Ok(())
}

// How much of an uploaded backup is gathered before it is written, so its
// chunks do not each wait for a thread that may block.
const BACKUP_UPLOAD_WRITE_BYTES: usize = 1024 * 1024;

// `gathered` written after the `written` bytes before it, and given back
// empty for the next.
async fn write_gathered(
    dest: &Arc<DiskFile>,
    written: &mut u64,
    mut gathered: Vec<u8>,
) -> Result<Vec<u8>, (StatusCode, String)> {
    if gathered.is_empty() {
        return Ok(gathered);
    }
    let (dest, at) = (Arc::clone(dest), *written);
    *written += gathered.len() as u64;
    Disk::local()
        .run(move |_| {
            dest.write_all_at(at, &gathered)?;
            gathered.clear();
            Ok(gathered)
        })
        .await
        .map_err(super::internal_upload_err)
}

async fn parse_backup_upload(
    mut multipart: Multipart,
    upload_limit_bytes: u64,
) -> Result<ParsedBackupUpload, (StatusCode, String)> {
    let temp_dir = weaver_server_core::operations::backup::create_backup_temp_dir()
        .map_err(super::internal_upload_err)?;
    let file_path = temp_dir.path().join("upload.bin");
    let mut saw_file = false;
    let mut password = None;
    let mut data_dir = None;
    let mut intermediate_dir = None;
    let mut complete_dir = None;
    let mut category_remaps = Vec::new();
    let mut file_limiter = MultipartByteLimiter::new(upload_limit_bytes);
    let mut metadata_limiter =
        MultipartByteLimiter::new(BACKUP_MULTIPART_METADATA_LIMIT_BYTES as u64);

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(multipart_error_response)?
    {
        let name = field.name().unwrap_or_default().to_string();
        match name.as_str() {
            "file" => {
                if saw_file {
                    return Err((
                        StatusCode::BAD_REQUEST,
                        "file may only be provided once".into(),
                    ));
                }
                saw_file = true;
                let dest = Disk::local()
                    .open(Location::local(file_path.as_path()), OpenMode::Replace)
                    .await
                    .map_err(super::internal_upload_err)?;
                let dest = Arc::new(dest);
                let mut written = 0;
                let mut gathered = Vec::with_capacity(BACKUP_UPLOAD_WRITE_BYTES);
                let mut field = field;
                while let Some(chunk) = field.chunk().await.map_err(multipart_error_response)? {
                    file_limiter.consume(chunk.len())?;
                    if gathered.len() + chunk.len() > BACKUP_UPLOAD_WRITE_BYTES {
                        gathered = write_gathered(&dest, &mut written, gathered).await?;
                    }
                    gathered.extend_from_slice(&chunk);
                }
                write_gathered(&dest, &mut written, gathered).await?;
            }
            "password" => {
                password = Some(read_text_field_limited(field, &mut metadata_limiter).await?);
            }
            "data_dir" => {
                data_dir = Some(read_text_field_limited(field, &mut metadata_limiter).await?);
            }
            "intermediate_dir" => {
                intermediate_dir =
                    Some(read_text_field_limited(field, &mut metadata_limiter).await?);
            }
            "complete_dir" => {
                complete_dir = Some(read_text_field_limited(field, &mut metadata_limiter).await?);
            }
            #[cfg_attr(
                dylint_lib = "direct_json",
                allow(direct_json, reason = "the caller is told serde_json's error")
            )]
            "category_remaps" => {
                let raw = read_text_field_limited(field, &mut metadata_limiter).await?;
                category_remaps = serde_json::from_str(&raw)
                    .map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
            }
            _ => drain_field_limited(field, &mut metadata_limiter).await?,
        }
    }

    if !saw_file {
        return Err((StatusCode::BAD_REQUEST, "file is required".into()));
    }

    Ok(ParsedBackupUpload {
        _temp_dir: temp_dir,
        file_path,
        password,
        data_dir,
        intermediate_dir,
        complete_dir,
        category_remaps,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::extract::FromRequest;
    use axum::http::{Request, header};
    use axum::routing::post;
    use tower::ServiceExt;

    #[tokio::test]
    async fn temporary_backup_download_is_cleaned_after_completion_or_disconnect() {
        for complete in [true, false] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("backup.enc");
            std::fs::write(&path, b"encrypted backup").unwrap();
            let file = Disk::local()
                .open(Location::local(path.as_path()), OpenMode::Read)
                .await
                .unwrap()
                .stream();
            let body =
                Body::from_stream(tokio_util::io::ReaderStream::new(super::BackupDownload {
                    file,
                    _temporary_directory: Some(directory),
                }));
            assert!(path.exists());
            if complete {
                assert_eq!(
                    axum::body::to_bytes(body, usize::MAX).await.unwrap(),
                    "encrypted backup"
                );
            } else {
                drop(body);
            }
            assert!(!path.exists());
        }
    }

    fn push_part(body: &mut Vec<u8>, boundary: &str, name: &str, bytes: &[u8]) {
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        body.extend_from_slice(
            format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n").as_bytes(),
        );
        body.extend_from_slice(bytes);
        body.extend_from_slice(b"\r\n");
    }

    fn multipart_request_from_parts(parts: &[(&str, &[u8])]) -> Request<Body> {
        let boundary = "weaver-test-boundary";
        let mut body = Vec::new();
        for (name, bytes) in parts {
            push_part(&mut body, boundary, name, bytes);
        }
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
        Request::builder()
            .method("POST")
            .uri("/backup")
            .header(
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(Body::from(body))
            .unwrap()
    }

    async fn multipart_from_parts(parts: &[(&str, &[u8])]) -> Multipart {
        let request = multipart_request_from_parts(parts);
        Multipart::from_request(request, &()).await.unwrap()
    }

    async fn parse_upload_err(
        multipart: Multipart,
        upload_limit_bytes: u64,
    ) -> (StatusCode, String) {
        match parse_backup_upload(multipart, upload_limit_bytes).await {
            Ok(_) => panic!("backup upload unexpectedly succeeded"),
            Err(error) => error,
        }
    }

    #[tokio::test]
    async fn backup_file_limit_does_not_consume_restore_metadata() {
        let multipart = multipart_from_parts(&[("file", b"abcde"), ("password", b"secret")]).await;

        let upload = parse_backup_upload(multipart, 5).await.unwrap();
        assert_eq!(std::fs::read(upload.file_path).unwrap(), b"abcde");
        assert_eq!(upload.password.as_deref(), Some("secret"));
    }

    // Chunks of any size, one of them more than is gathered at once, land in
    // the file in order.
    #[tokio::test]
    async fn a_backup_uploaded_in_many_chunks_is_written_whole() {
        let bytes: Vec<u8> = (0..BACKUP_UPLOAD_WRITE_BYTES * 7 / 4)
            .map(|at| (at % 251) as u8)
            .collect();
        let boundary = "weaver-test-boundary";
        let mut body = Vec::new();
        push_part(&mut body, boundary, "file", &bytes);
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
        let mut body = bytes::Bytes::from(body);
        let mut chunks = Vec::new();
        for size in [
            BACKUP_UPLOAD_WRITE_BYTES / 3,
            1,
            BACKUP_UPLOAD_WRITE_BYTES + 5,
            4096,
        ] {
            chunks.push(Ok::<_, std::io::Error>(body.split_to(size)));
        }
        chunks.push(Ok(body));
        let request = Request::builder()
            .method("POST")
            .header(
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(Body::from_stream(
                graphql_turbo::futures_util::stream::iter(chunks),
            ))
            .unwrap();
        let multipart = Multipart::from_request(request, &()).await.unwrap();

        let upload = parse_backup_upload(multipart, u64::MAX).await.unwrap();

        assert!(std::fs::read(upload.file_path).unwrap() == bytes);
    }

    #[tokio::test]
    async fn backup_upload_limit_applies_to_the_backup_file() {
        let multipart = multipart_from_parts(&[("file", b"abcdef"), ("password", b"x")]).await;

        let (status, message) = parse_upload_err(multipart, 5).await;

        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert!(message.contains("backup upload exceeds 5 bytes"));
    }

    #[test]
    fn backup_upload_bounds_aggregate_metadata() {
        let mut limiter = MultipartByteLimiter::new(5);
        limiter.consume(3).unwrap();
        let (status, message) = limiter.consume(3).unwrap_err();

        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert!(message.contains("backup upload exceeds 5 bytes"));
    }

    #[tokio::test]
    async fn backup_upload_bounds_individual_text_fields() {
        let oversized = vec![b'x'; MAX_BACKUP_TEXT_FIELD_BYTES + 1];
        let multipart = multipart_from_parts(&[("password", oversized.as_slice())]).await;

        let (status, message) = parse_upload_err(multipart, u64::MAX).await;

        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert!(message.contains("backup text field exceeds"));
    }

    #[tokio::test]
    async fn backup_upload_rejects_duplicate_file_parts() {
        let multipart = multipart_from_parts(&[("file", b"one"), ("file", b"two")]).await;

        let (status, message) = parse_upload_err(multipart, 64).await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(message.contains("file may only be provided once"));
    }

    #[tokio::test]
    async fn backup_upload_route_body_limit_rejects_before_multipart_parse() {
        async fn parses_multipart(multipart: Multipart) -> StatusCode {
            match parse_backup_upload(multipart, 1024).await {
                Ok(_) => StatusCode::OK,
                Err((status, _)) => status,
            }
        }

        let app = upload_routes(Router::new().route("/backup", post(parses_multipart)), 8);
        let response = app
            .oneshot(multipart_request_from_parts(&[("file", b"abc")]))
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn backup_upload_route_accepts_a_file_at_the_configured_limit_with_metadata() {
        async fn parses_multipart(multipart: Multipart) -> StatusCode {
            match parse_backup_upload(multipart, 5).await {
                Ok(_) => StatusCode::OK,
                Err((status, _)) => status,
            }
        }

        let request_limit = 5_usize.saturating_add(BACKUP_MULTIPART_ENVELOPE_ALLOWANCE_BYTES);
        let app = upload_routes(
            Router::new().route("/backup", post(parses_multipart)),
            request_limit,
        );
        let response = app
            .oneshot(multipart_request_from_parts(&[
                ("file", b"abcde"),
                ("password", b"secret"),
                ("data_dir", b"/tmp/weaver"),
            ]))
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn backup_upload_route_takes_a_file_larger_than_the_extractors_own_limit() {
        const FILE_BYTES: usize = 3 * 1024 * 1024;
        async fn parses_multipart(multipart: Multipart) -> StatusCode {
            match parse_backup_upload(multipart, FILE_BYTES as u64).await {
                Ok(_) => StatusCode::OK,
                Err((status, _)) => status,
            }
        }

        let file = vec![b'x'; FILE_BYTES];
        let app = upload_routes(
            Router::new().route("/backup", post(parses_multipart)),
            FILE_BYTES + BACKUP_MULTIPART_ENVELOPE_ALLOWANCE_BYTES,
        );
        let response = app
            .oneshot(multipart_request_from_parts(&[("file", file.as_slice())]))
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }
}
