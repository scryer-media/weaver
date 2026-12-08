// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::{Path as FsPath, PathBuf};
use weaver_server_core::history::queries::HistoryQueries;
use weaver_server_core::jobs::queries::JobsQueries;

use axum::Form;
use axum::body::Body;
use axum::extract::{ConnectInfo, Extension, Path, Query};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use std::net::SocketAddr;
use tokio_util::io::ReaderStream;

use weaver_server_core::Database;
use weaver_server_core::SchedulerHandle;
use weaver_server_core::auth::{ApiKeyCache, LoginAuthCache};
use weaver_server_core::ingest::{decode_persisted_nzb_bytes, original_release_title};
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::security::RuntimeSecurityConfig;
use weaver_server_core::settings::SharedConfig;

const INTERNAL_OUTPUT_MARKER_NAME: &str = ".weaver-job-dir";

async fn require_read(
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
    if scope.can_read() {
        Ok(())
    } else {
        Err(super::Refused::Scope)
    }
}

struct JobNzbDownload {
    nzb_zstd: Option<Vec<u8>>,
    title: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct JobOutputFileDownloadRequest {
    path: String,
}

pub(super) async fn job_nzb_download_handler(
    Path(job_id): Path<u64>,
    Extension(handle): Extension<SchedulerHandle>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
) -> Response {
    if let Err(refused) = require_read(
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

    let job = match load_job_nzb_download(&request_auth.db, &handle, job_id).await {
        Ok(Some(job)) => job,
        Ok(None) => return super::coded_status_response(StatusCode::NOT_FOUND),
        Err(status) => return super::coded_status_response(status),
    };

    match load_uncompressed_nzb_bytes(job.nzb_zstd).await {
        Ok(bytes) => {
            let content_length = bytes.len().to_string();
            (
                [
                    (header::CONTENT_TYPE, "application/x-nzb".to_string()),
                    (
                        header::CONTENT_DISPOSITION,
                        format!("attachment; filename=\"{}\"", download_filename(&job.title)),
                    ),
                    (header::CONTENT_LENGTH, content_length),
                ],
                bytes,
            )
        }
        .into_response(),
        Err(status) => super::coded_status_response(status),
    }
}

// A posting job's NZB, streamed from its file, under the same READ scope as
// a download's NZB. Not found while posting is off, for a job with no NZB,
// and for one that is gone.
pub(super) async fn posting_nzb_download_handler(
    Path(job_id): Path<u64>,
    Extension(config): Extension<SharedConfig>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
) -> Response {
    if let Err(refused) = require_read(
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
    if !config.read().await.posting.enabled {
        return super::coded_status_response(StatusCode::NOT_FOUND);
    }
    let db = request_auth.db.clone();
    let row = match tokio::task::spawn_blocking(move || {
        weaver_server_core::posting::store::PostingStore::new(db).job(job_id)
    })
    .await
    {
        Ok(Ok(row)) => row,
        _ => return super::coded_status_response(StatusCode::INTERNAL_SERVER_ERROR),
    };
    let Some((name, path)) = row.and_then(|row| Some((row.name, row.nzb_path?))) else {
        return super::coded_status_response(StatusCode::NOT_FOUND);
    };
    let file = match tokio::fs::File::open(&path).await {
        Ok(file) => file,
        Err(error) => return super::coded_status_response(io_status(error)),
    };
    let length = match file.metadata().await {
        Ok(metadata) => metadata.len(),
        Err(error) => return super::coded_status_response(io_status(error)),
    };
    (
        [
            (header::CONTENT_TYPE, "application/x-nzb".to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{}\"", download_filename(&name)),
            ),
            (header::CONTENT_LENGTH, length.to_string()),
        ],
        Body::from_stream(ReaderStream::new(file)),
    )
        .into_response()
}

// The browser's own download of an output file: a plain navigation, so the
// bytes stream to disk instead of through a blob the tab has to hold. A GET
// carries no CSRF header, which is why the form POST below still exists for
// callers that already send one.
pub(super) async fn job_output_file_download_get_handler(
    Path(job_id): Path<u64>,
    Extension(handle): Extension<SchedulerHandle>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Query(request): Query<JobOutputFileDownloadRequest>,
) -> Response {
    job_output_file_download(job_id, handle, request_auth, peer, headers, request).await
}

pub(super) async fn job_output_file_download_handler(
    Path(job_id): Path<u64>,
    Extension(handle): Extension<SchedulerHandle>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Form(request): Form<JobOutputFileDownloadRequest>,
) -> Response {
    job_output_file_download(job_id, handle, request_auth, peer, headers, request).await
}

async fn job_output_file_download(
    job_id: u64,
    handle: SchedulerHandle,
    request_auth: super::RequestAuthContext,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    request: JobOutputFileDownloadRequest,
) -> Response {
    if let Err(refused) = require_read(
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

    let output_dir = match load_job_output_dir(&request_auth.db, &handle, job_id).await {
        Ok(Some(path)) => path,
        Ok(None) => return super::coded_status_response(StatusCode::NOT_FOUND),
        Err(status) => return super::coded_status_response(status),
    };

    let resolved_path = match resolve_output_file_path(&output_dir, &request.path).await {
        Ok(path) => path,
        Err(status) => return super::coded_status_response(status),
    };

    match stream_output_file(resolved_path).await {
        Ok(response) => response,
        Err(status) => super::coded_status_response(status),
    }
}

async fn load_job_nzb_download(
    db: &Database,
    handle: &SchedulerHandle,
    job_id: u64,
) -> Result<Option<JobNzbDownload>, StatusCode> {
    if let Ok(info) = handle.get_job(JobId(job_id)) {
        let db = db.clone();
        let recovered =
            tokio::task::spawn_blocking(move || db.load_active_job_persisted_nzb(JobId(job_id)))
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if let Some((_, nzb_zstd)) = recovered {
            return Ok(Some(JobNzbDownload {
                nzb_zstd,
                title: original_release_title(&info.name, &info.metadata),
            }));
        }
    }

    let db = db.clone();
    let history = tokio::task::spawn_blocking(move || {
        let row = db.get_job_history(job_id)?;
        let nzb = db.load_history_job_persisted_nzb(job_id)?;
        Ok::<_, weaver_server_core::StateError>((row, nzb))
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let Some(row) = history.0 else {
        return Ok(None);
    };
    let Some((_, nzb_zstd)) = history.1 else {
        return Ok(None);
    };
    let metadata = row
        .metadata
        .as_deref()
        .and_then(|value| serde_json::from_str::<Vec<(String, String)>>(value).ok())
        .unwrap_or_default();

    Ok(Some(JobNzbDownload {
        nzb_zstd,
        title: original_release_title(&row.name, &metadata),
    }))
}

async fn load_job_output_dir(
    db: &Database,
    handle: &SchedulerHandle,
    job_id: u64,
) -> Result<Option<PathBuf>, StatusCode> {
    if let Ok(info) = handle.get_job(JobId(job_id))
        && let Some(output_dir) = info.output_dir
    {
        return Ok(Some(PathBuf::from(output_dir)));
    }

    let db = db.clone();
    let history = tokio::task::spawn_blocking(move || db.get_job_history(job_id))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(history.and_then(|row| row.output_dir).map(PathBuf::from))
}

async fn resolve_output_file_path(
    output_dir: &FsPath,
    requested_path: &str,
) -> Result<PathBuf, StatusCode> {
    let requested_path = requested_path.trim();
    if requested_path.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }

    let canonical_output_dir = tokio::fs::canonicalize(output_dir)
        .await
        .map_err(io_status)?;
    let requested_path = PathBuf::from(requested_path);
    let candidate = if requested_path.is_absolute() {
        requested_path
    } else {
        canonical_output_dir.join(requested_path)
    };
    let canonical_candidate = tokio::fs::canonicalize(candidate)
        .await
        .map_err(io_status)?;

    if !canonical_candidate.starts_with(&canonical_output_dir) {
        return Err(StatusCode::NOT_FOUND);
    }

    let Some(file_name) = canonical_candidate
        .file_name()
        .and_then(|value| value.to_str())
    else {
        return Err(StatusCode::NOT_FOUND);
    };
    if file_name == INTERNAL_OUTPUT_MARKER_NAME {
        return Err(StatusCode::NOT_FOUND);
    }

    let metadata = tokio::fs::metadata(&canonical_candidate)
        .await
        .map_err(io_status)?;
    if !metadata.is_file() {
        return Err(StatusCode::NOT_FOUND);
    }

    Ok(canonical_candidate)
}

async fn stream_output_file(path: PathBuf) -> Result<Response, StatusCode> {
    let file = tokio::fs::File::open(&path).await.map_err(io_status)?;
    let metadata = file.metadata().await.map_err(io_status)?;
    let content_type = mime_guess::from_path(&path)
        .first_or_octet_stream()
        .essence_str()
        .to_string();
    let filename = download_filename_for_path(&path);
    let body = Body::from_stream(ReaderStream::new(file));

    Ok((
        [
            (header::CONTENT_TYPE, content_type),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{filename}\""),
            ),
            (header::CONTENT_LENGTH, metadata.len().to_string()),
        ],
        body,
    )
        .into_response())
}

async fn load_uncompressed_nzb_bytes(nzb_zstd: Option<Vec<u8>>) -> Result<Vec<u8>, StatusCode> {
    tokio::task::spawn_blocking(move || {
        let Some(nzb_zstd) = nzb_zstd else {
            return Err(StatusCode::NOT_FOUND);
        };
        decode_persisted_nzb_bytes(&nzb_zstd).map_err(io_status)
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}

fn io_status(error: std::io::Error) -> StatusCode {
    if error.kind() == std::io::ErrorKind::NotFound {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    }
}

fn download_filename(title: &str) -> String {
    let trimmed = title
        .trim()
        .trim_end_matches(".nzb")
        .trim_end_matches(".NZB");
    let safe = trimmed
        .chars()
        .map(|ch| match ch {
            '"' | '\\' | '/' | ':' | '*' | '?' | '<' | '>' | '|' | '\r' | '\n' => '_',
            _ => ch,
        })
        .collect::<String>();
    let base = safe.trim();
    if base.is_empty() {
        "job.nzb".to_string()
    } else {
        format!("{base}.nzb")
    }
}

fn download_filename_for_path(path: &FsPath) -> String {
    let name = path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("download.bin");
    let safe = name
        .chars()
        .map(|ch| match ch {
            '"' | '\\' | '/' | ':' | '*' | '?' | '<' | '>' | '|' | '\r' | '\n' => '_',
            _ => ch,
        })
        .collect::<String>();
    let trimmed = safe.trim();
    if trimmed.is_empty() {
        "download.bin".to_string()
    } else {
        trimmed.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn download_filename_preserves_release_name_and_appends_suffix() {
        assert_eq!(
            download_filename("Silver.Horizon.S05.720p.BluRay"),
            "Silver.Horizon.S05.720p.BluRay.nzb"
        );
        assert_eq!(download_filename("already.nzb"), "already.nzb");
        assert_eq!(download_filename("  "), "job.nzb");
    }

    #[test]
    fn download_filename_for_path_uses_basename() {
        assert_eq!(
            download_filename_for_path(FsPath::new("/downloads/episode-01.mkv")),
            "episode-01.mkv"
        );
    }
}
