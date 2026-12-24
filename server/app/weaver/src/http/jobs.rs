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
use weaver_server_core::jobs::model::Protocol;
use weaver_server_core::security::RuntimeSecurityConfig;
use weaver_server_core::torrents::file_paths::path_hash;
use weaver_server_core::torrents::persistence::TorrentsPersistenceTorrentHistoryListsInternalQueries;
use weaver_server_core::torrents::service::{ActionError, TorrentService};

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
                        format!(
                            "attachment; filename=\"{}\"",
                            download_filename(&job.title, job_id)
                        ),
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

// An upload job's NZB, streamed from its file, under the same READ scope as
// a download's NZB, and named as one is. A failed job's NZB, of only the
// articles accepted before it failed, is named with `.failed.nzb`. A job's
// NZB is read while posting is off too, as its row is. Not found for a job
// with no NZB and for one that is gone.
pub(super) async fn upload_nzb_download_handler(
    Path(job_id): Path<u64>,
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
    let db = request_auth.db.clone();
    let row = match tokio::task::spawn_blocking(move || {
        weaver_server_core::posting::store::PostingStore::new(db).job(job_id)
    })
    .await
    {
        Ok(Ok(row)) => row,
        _ => return super::coded_status_response(StatusCode::INTERNAL_SERVER_ERROR),
    };
    let Some((name, path, incomplete)) = row.and_then(|row| {
        let incomplete = row.nzb_incomplete();
        Some((row.name, row.nzb_path?, incomplete))
    }) else {
        return super::coded_status_response(StatusCode::NOT_FOUND);
    };
    let suffix = if incomplete {
        weaver_server_core::posting::FAILED_NZB_SUFFIX
    } else {
        NZB_SUFFIX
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
                format!(
                    "attachment; filename=\"{}\"",
                    download_filename_with(&name, job_id, suffix)
                ),
            ),
            (header::CONTENT_LENGTH, length.to_string()),
        ],
        Body::from_stream(ReaderStream::new(file)),
    )
        .into_response()
}

// A torrent job's .torrent, read whole and checked against the length and
// hash the job recorded, under CONTROL scope: a made torrent names its
// trackers, which only a caller that may change trackers reads. A caller
// below ADMIN gets its web seeds without user names, passwords, queries and
// fragments, as the torrent export gives them. Read while torrents are off
// too, as its row is. Not found for a job with no .torrent and for one that
// is gone.
pub(super) async fn upload_torrent_download_handler(
    Path(job_id): Path<u64>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
) -> Response {
    let scope = match super::auth::resolve_scope(
        &request_auth.db,
        &request_auth.auth_cache,
        &request_auth.api_key_cache,
        request_auth.session_token.0.as_str(),
        &request_auth.security,
        super::auth::BrowserSessionPolicy::TrustedPeer(
            peer.map(|Extension(ConnectInfo(peer))| peer),
        ),
        &headers,
    )
    .await
    {
        Ok(scope) if scope.can_control() => scope,
        Ok(_) => return super::refusal_response(super::Refused::Scope, &headers),
        Err(refused) => return super::refusal_response(super::Refused::Caller(refused), &headers),
    };
    let db = request_auth.db.clone();
    let admin = scope.is_admin();
    let read = tokio::task::spawn_blocking(move || {
        let store = weaver_server_core::posting::store::PostingStore::new(db);
        let Some(row) = store
            .job(job_id)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        else {
            return Err(StatusCode::NOT_FOUND);
        };
        let made = store
            .torrent(job_id)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .and_then(|torrent| torrent.made)
            .ok_or(StatusCode::NOT_FOUND)?;
        let bytes = weaver_server_core::torrent_create::read_made_torrent(store.database(), &made)
            .map_err(|error| match error {
                weaver_server_core::torrent_create::MadeUnreadable::Io(error) => io_status(error),
                weaver_server_core::torrent_create::MadeUnreadable::Refused(_) => {
                    StatusCode::CONFLICT
                }
            })?;
        let bytes = if admin {
            bytes
        } else {
            weaver_server_core::torrents::without_web_seed_secrets(&bytes)
                .ok_or(StatusCode::CONFLICT)?
        };
        Ok((row.name, bytes))
    })
    .await;
    let (name, bytes) = match read {
        Ok(Ok(read)) => read,
        Ok(Err(status)) => return super::coded_status_response(status),
        Err(_) => return super::coded_status_response(StatusCode::INTERNAL_SERVER_ERROR),
    };
    (
        [
            (header::CONTENT_TYPE, "application/x-bittorrent".to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!(
                    "attachment; filename=\"{}\"",
                    download_filename_with(&name, job_id, ".torrent")
                ),
            ),
            (header::CONTENT_LENGTH, bytes.len().to_string()),
        ],
        bytes,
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
    Extension(JobTorrents(torrents)): Extension<JobTorrents>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Query(request): Query<JobOutputFileDownloadRequest>,
) -> Response {
    job_output_file_download(
        job_id,
        handle,
        torrents,
        request_auth,
        peer,
        headers,
        request,
    )
    .await
}

pub(super) async fn job_output_file_download_handler(
    Path(job_id): Path<u64>,
    Extension(handle): Extension<SchedulerHandle>,
    Extension(JobTorrents(torrents)): Extension<JobTorrents>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    peer: Option<Extension<ConnectInfo<SocketAddr>>>,
    headers: HeaderMap,
    Form(request): Form<JobOutputFileDownloadRequest>,
) -> Response {
    job_output_file_download(
        job_id,
        handle,
        torrents,
        request_auth,
        peer,
        headers,
        request,
    )
    .await
}

async fn job_output_file_download(
    job_id: u64,
    handle: SchedulerHandle,
    torrents: Option<TorrentService>,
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

    let requested = request.path.trim();
    let output = match load_job_output(
        &request_auth.db,
        &handle,
        torrents.as_ref(),
        job_id,
        requested,
    )
    .await
    {
        Ok(Some(output)) => output,
        Ok(None) => return super::coded_status_response(StatusCode::NOT_FOUND),
        Err(status) => return super::coded_status_response(status),
    };

    let resolved = match &output {
        JobOutput::Folder(dir) => resolve_output_file_path(dir, requested).await,
        JobOutput::TorrentFile { root, name } => resolve_torrent_file_path(root, name).await,
    };
    let resolved_path = match resolved {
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
    Ok(Some(JobNzbDownload {
        nzb_zstd,
        title: original_release_title(&row.name, &row.metadata),
    }))
}

/// The torrents a download asks for a torrent's own files; none when the
/// torrent service is not running.
#[derive(Clone)]
pub(super) struct JobTorrents(pub(super) Option<TorrentService>);

// What a job's file is served from.
enum JobOutput {
    // An NZB job's output folder: any file in it.
    Folder(PathBuf),
    // One file of a torrent's, by its name under the folder its files are
    // in, which may hold others' files too.
    TorrentFile { root: PathBuf, name: String },
}

// Where the file `requested` of the job is: None when there is no such job,
// and for a path that is no file of a torrent's.
async fn load_job_output(
    db: &Database,
    handle: &SchedulerHandle,
    torrents: Option<&TorrentService>,
    job_id: u64,
    requested: &str,
) -> Result<Option<JobOutput>, StatusCode> {
    if let Ok(info) = handle.get_job(JobId(job_id)) {
        match info.protocol {
            Protocol::Torrent => {
                if requested.is_empty() {
                    return Err(StatusCode::BAD_REQUEST);
                }
                if let Some(torrents) = torrents {
                    match torrents
                        .listed_file(JobId(job_id), requested.to_owned())
                        .await
                    {
                        Ok(found) => return Ok(found.map(torrent_file)),
                        // Gone to history since the queue was read.
                        Err(ActionError::NotFound(_)) => {}
                        Err(_) => return Err(StatusCode::INTERNAL_SERVER_ERROR),
                    }
                }
            }
            Protocol::Nzb => {
                if let Some(output_dir) = info.output_dir {
                    return Ok(Some(JobOutput::Folder(PathBuf::from(output_dir))));
                }
            }
        }
    }

    let history = db.clone();
    let entry = tokio::task::spawn_blocking(move || history.job_history_output(job_id))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let Some(entry) = entry else {
        return Ok(None);
    };
    match entry.protocol {
        Protocol::Torrent => {
            if requested.is_empty() {
                return Err(StatusCode::BAD_REQUEST);
            }
            let (db, requested) = (db.clone(), requested.to_owned());
            let found = tokio::task::spawn_blocking(move || {
                db.history_file_named(JobId(job_id), &requested)
            })
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            Ok(found.map(torrent_file))
        }
        Protocol::Nzb => Ok(entry
            .output_dir
            .map(|dir| JobOutput::Folder(PathBuf::from(dir)))),
    }
}

fn torrent_file((root, name): (PathBuf, String)) -> JobOutput {
    JobOutput::TorrentFile { root, name }
}

// The path of a torrent's file, held to its folder as any output file is. A
// link at its name leads to another file, which is not the torrent's.
async fn resolve_torrent_file_path(root: &FsPath, name: &str) -> Result<PathBuf, StatusCode> {
    let path = resolve_output_file_path(root, name).await?;
    let listed = tokio::fs::canonicalize(root)
        .await
        .map_err(io_status)?
        .join(name);
    if path_hash(&path) != path_hash(&listed) {
        return Err(StatusCode::NOT_FOUND);
    }
    Ok(path)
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

// The most bytes a downloaded NZB's file name takes, its `.nzb` included.
const MAX_DOWNLOAD_FILENAME_BYTES: usize = 200;

// A job's NZB file name for a Content-Disposition header: quotes, slashes,
// backslashes and the other characters a file name cannot hold become `_`,
// any other control character is dropped, and the name is cut to
// `MAX_DOWNLOAD_FILENAME_BYTES` on a character boundary. A name with nothing
// left is the job's id.
const NZB_SUFFIX: &str = ".nzb";

fn download_filename(title: &str, job_id: u64) -> String {
    download_filename_with(title, job_id, NZB_SUFFIX)
}

// `download_filename` ending in `suffix`, which the length cap leaves whole.
fn download_filename_with(title: &str, job_id: u64, suffix: &str) -> String {
    let trimmed = title
        .trim()
        .trim_end_matches(".nzb")
        .trim_end_matches(".NZB");
    let safe = trimmed
        .chars()
        .filter_map(|ch| match ch {
            '"' | '\\' | '/' | ':' | '*' | '?' | '<' | '>' | '|' | '\r' | '\n' => Some('_'),
            ch if ch.is_control() => None,
            _ => Some(ch),
        })
        .collect::<String>();
    let mut base = safe.trim();
    let room = MAX_DOWNLOAD_FILENAME_BYTES - suffix.len();
    if base.len() > room {
        let mut end = room;
        while !base.is_char_boundary(end) {
            end -= 1;
        }
        base = base[..end].trim_end();
    }
    if base.is_empty() {
        format!("job-{job_id}{suffix}")
    } else {
        format!("{base}{suffix}")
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
            download_filename("Silver.Horizon.S05.720p.BluRay", 1),
            "Silver.Horizon.S05.720p.BluRay.nzb"
        );
        assert_eq!(download_filename("already.nzb", 1), "already.nzb");
        assert_eq!(download_filename("  ", 7), "job-7.nzb");
    }

    // The rule before control characters and the length cap, kept to show
    // that a name neither touches comes out byte for byte as it did.
    fn old_download_filename(title: &str) -> String {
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

    #[test]
    fn download_filename_keeps_names_that_need_no_change() {
        for title in [
            "Silver.Horizon.S05.720p.BluRay",
            "already.nzb",
            "Shouty.NZB",
            "  padded name  ",
            "a \"quoted\" / slashed \\ name: *?<>|",
            "line\r\nbreak",
            "Ünïcödé 名前 ✓",
            &"x".repeat(196),
        ] {
            assert_eq!(
                download_filename(title, 1),
                old_download_filename(title),
                "{title:?}"
            );
        }
    }

    #[test]
    fn download_filename_drops_controls_and_caps_the_length() {
        assert_eq!(download_filename("a\u{0}b\u{7}c\td\u{1b}", 1), "abcd.nzb");
        assert_eq!(download_filename("\u{0}\u{1}", 9), "job-9.nzb");
        let long = download_filename(&"y".repeat(500), 1);
        assert_eq!(long.len(), 200);
        assert!(long.ends_with(".nzb"));
        // A cut never splits a character.
        let wide = download_filename(&"名".repeat(100), 1);
        assert!(wide.len() <= 200);
        assert_eq!(wide, format!("{}.nzb", "名".repeat(65)));
    }

    #[test]
    fn a_failed_nzb_is_named_with_its_suffix_kept_whole() {
        assert_eq!(
            download_filename_with("Show.S01", 1, ".failed.nzb"),
            "Show.S01.failed.nzb"
        );
        assert_eq!(
            download_filename_with("Show.S01.nzb", 1, ".failed.nzb"),
            "Show.S01.failed.nzb"
        );
        assert_eq!(
            download_filename_with(" ", 4, ".failed.nzb"),
            "job-4.failed.nzb"
        );
        let long = download_filename_with(&"y".repeat(500), 1, ".failed.nzb");
        assert_eq!(long.len(), 200);
        assert!(long.ends_with(".failed.nzb"));
    }

    #[test]
    fn download_filename_for_path_uses_basename() {
        assert_eq!(
            download_filename_for_path(FsPath::new("/downloads/episode-01.mkv")),
            "episode-01.mkv"
        );
    }
}
