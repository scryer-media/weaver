// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::Path as FsPath;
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
use weaver_server_core::SharedPipelineState;
use weaver_server_core::auth::{ApiKeyCache, LoginAuthCache};
use weaver_server_core::ingest::{decode_persisted_nzb_bytes, original_release_title};
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::jobs::model::Protocol;
use weaver_server_core::pipeline::queue::destination_roots;
use weaver_server_core::security::RuntimeSecurityConfig;
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::torrents::file_paths::path_hash;
use weaver_server_core::torrents::persistence::TorrentsPersistenceTorrentHistoryListsInternalQueries;
use weaver_server_core::torrents::service::{ActionError, TorrentService};
use weaver_server_disk::operations::disk::beneath::{self, BeneathError};
use weaver_server_disk::operations::disk::{StorageCapacity, Unanswered};
use weaver_server_disk::store::{self, Disk, DiskFile, Location, OpenMode};

const INTERNAL_OUTPUT_MARKER_NAME: &str = ".weaver-job-dir";

// Whether the caller of a route that serves a file may read.
pub(super) async fn require_read(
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
    state: Option<Extension<SharedPipelineState>>,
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
    let storage = state.and_then(|Extension(state)| state.storage_capacity());
    let at = Location::local(path);
    let opened = StorageCapacity::request_read(storage.as_deref(), at.clone(), move || {
        open_sized(Disk::local(), &at)
    });
    let (file, length) = match opened.await {
        Ok(Ok(opened)) => opened,
        Ok(Err(error)) => return super::coded_status_response(io_status(error.into())),
        Err(unanswered) => return Unsent::Unanswered(unanswered).into_response(),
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
        Body::from_stream(ReaderStream::new(file.stream())),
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
    state: Option<Extension<SharedPipelineState>>,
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
    let recorded = tokio::task::spawn_blocking(move || {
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
        Ok((row.name, made, store))
    })
    .await;
    let (name, made, store) = match recorded {
        Ok(Ok(recorded)) => recorded,
        Ok(Err(status)) => return super::coded_status_response(status),
        Err(_) => return super::coded_status_response(StatusCode::INTERNAL_SERVER_ERROR),
    };
    let storage = state.and_then(|Extension(state)| state.storage_capacity());
    let at = Location::local(&made.path);
    let read = StorageCapacity::request_read(storage.as_deref(), at, move || {
        let bytes = weaver_server_core::torrent_create::read_made_torrent(store.database(), &made)
            .map_err(|error| match error {
                weaver_server_core::torrent_create::MadeUnreadable::Io(error) => io_status(error),
                weaver_server_core::torrent_create::MadeUnreadable::Refused(_) => {
                    StatusCode::CONFLICT
                }
            })?;
        if admin {
            return Ok(bytes);
        }
        weaver_server_core::torrents::without_web_seed_secrets(&bytes).ok_or(StatusCode::CONFLICT)
    });
    let bytes = match read.await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(status)) => return super::coded_status_response(status),
        Err(unanswered) => return Unsent::Unanswered(unanswered).into_response(),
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

// Where a request comes from, and what it carries.
type Caller = (Option<Extension<ConnectInfo<SocketAddr>>>, HeaderMap);

// The browser's own download of an output file: a plain navigation, so the
// bytes stream to disk instead of through a blob the tab has to hold. A GET
// carries no CSRF header, which is why the form POST below still exists for
// callers that already send one.
#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one thing the request is asked for"
)]
pub(super) async fn job_output_file_download_get_handler(
    Path(job_id): Path<u64>,
    Extension(handle): Extension<SchedulerHandle>,
    state: Option<Extension<SharedPipelineState>>,
    config: Option<Extension<SharedConfig>>,
    Extension(JobTorrents(torrents)): Extension<JobTorrents>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    caller: Caller,
    Query(request): Query<JobOutputFileDownloadRequest>,
) -> Response {
    job_output_file_download(
        job_id,
        handle,
        state,
        config,
        torrents,
        request_auth,
        caller,
        request,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one thing the request is asked for"
)]
pub(super) async fn job_output_file_download_handler(
    Path(job_id): Path<u64>,
    Extension(handle): Extension<SchedulerHandle>,
    state: Option<Extension<SharedPipelineState>>,
    config: Option<Extension<SharedConfig>>,
    Extension(JobTorrents(torrents)): Extension<JobTorrents>,
    Extension(request_auth): Extension<super::RequestAuthContext>,
    caller: Caller,
    Form(request): Form<JobOutputFileDownloadRequest>,
) -> Response {
    job_output_file_download(
        job_id,
        handle,
        state,
        config,
        torrents,
        request_auth,
        caller,
        request,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "what the two handlers extract, handed on"
)]
async fn job_output_file_download(
    job_id: u64,
    handle: SchedulerHandle,
    state: Option<Extension<SharedPipelineState>>,
    config: Option<Extension<SharedConfig>>,
    torrents: Option<TorrentService>,
    request_auth: super::RequestAuthContext,
    caller: Caller,
    request: JobOutputFileDownloadRequest,
) -> Response {
    let (peer, headers) = caller;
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

    let storage = state.and_then(|Extension(state)| state.storage_capacity());
    let requested = request.path.trim();
    let sent = async {
        let output = load_job_output(
            &request_auth.db,
            &handle,
            torrents.as_ref(),
            storage.as_deref(),
            job_id,
            requested,
        )
        .await?
        .ok_or(StatusCode::NOT_FOUND)?;
        let roots = match &config {
            Some(Extension(config)) => {
                let config = config.read().await;
                destination_roots(
                    &Location::from_text(&config.complete_dir()),
                    &config.categories,
                )
            }
            None => Vec::new(),
        };
        send_output_file(storage.as_deref(), output, roots, requested).await
    };
    sent.await.unwrap_or_else(IntoResponse::into_response)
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
    Folder(Location),
    // One file of a torrent's, by its name under the folder its files are
    // in, which may hold others' files too.
    TorrentFile { root: Location, name: String },
}

// Where the file `requested` of the job is: None when there is no such job,
// and for a path that is no file of a torrent's.
async fn load_job_output(
    db: &Database,
    handle: &SchedulerHandle,
    torrents: Option<&TorrentService>,
    storage: Option<&StorageCapacity>,
    job_id: u64,
    requested: &str,
) -> Result<Option<JobOutput>, Unsent> {
    if let Ok(info) = handle.get_job(JobId(job_id)) {
        match info.protocol {
            Protocol::Torrent => {
                if requested.is_empty() {
                    return Err(StatusCode::BAD_REQUEST.into());
                }
                if let Some(torrents) = torrents {
                    match torrents
                        .listed_file(JobId(job_id), requested.to_owned())
                        .await
                    {
                        Ok(found) => return Ok(found.map(torrent_file)),
                        // Gone to history since the queue was read.
                        Err(ActionError::NotFound(_)) => {}
                        Err(ActionError::Unanswered(why)) => return Err(Unsent::Unanswered(why)),
                        Err(_) => return Err(StatusCode::INTERNAL_SERVER_ERROR.into()),
                    }
                }
            }
            Protocol::Nzb => {
                if let Some(output_dir) = info.output_dir {
                    return Ok(Some(JobOutput::Folder(Location::from_text(&output_dir))));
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
                return Err(StatusCode::BAD_REQUEST.into());
            }
            let (db, requested) = (db.clone(), requested.to_owned());
            // The name is looked up as the folder's storage spells it.
            let at = Location::from_text(entry.output_dir.as_deref().unwrap_or_default());
            let found = StorageCapacity::request_read(storage, at, move || {
                db.history_file_named(JobId(job_id), &requested)
            })
            .await
            .map_err(Unsent::Unanswered)?
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            Ok(found.map(torrent_file))
        }
        Protocol::Nzb => Ok(entry
            .output_dir
            .map(|dir| JobOutput::Folder(Location::from_text(&dir)))),
    }
}

fn torrent_file((root, name): (Location, String)) -> JobOutput {
    JobOutput::TorrentFile { root, name }
}

// Why a file is not sent.
enum Unsent {
    Refused(StatusCode),
    // Its storage did not answer, which says nothing of the file.
    Unanswered(Unanswered),
}

impl From<StatusCode> for Unsent {
    fn from(status: StatusCode) -> Self {
        Self::Refused(status)
    }
}

impl IntoResponse for Unsent {
    fn into_response(self) -> Response {
        match self {
            Self::Refused(status) => super::coded_status_response(status),
            Self::Unanswered(unanswered) => super::coded_error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                unanswered.into(),
                &unanswered.to_string(),
            ),
        }
    }
}

// The output file a request names, found in its job's folder and opened, and
// its length. A torrent's file is held to its folder as any output file is.
//
// The bytes come from the job's own folder, held open with no link followed
// from the one of `roots` it is in, and the file is opened from there the
// same way: a folder or a file replaced by a link since, or between the
// checks here and the open, is not read through.
fn open_output_file(
    disk: &Disk,
    output: &JobOutput,
    roots: &[Location],
    requested_path: &str,
) -> Result<(Location, DiskFile, u64), StatusCode> {
    let (output_dir, requested_path) = match output {
        JobOutput::Folder(dir) => (dir, requested_path),
        JobOutput::TorrentFile { root, name } => (root, name.as_str()),
    };
    let status = |error: store::DiskError| io_status(error.into());
    let canonical_output_dir = disk.canonicalize_blocking(output_dir).map_err(status)?;
    // The whole of it, as the listings show it, or its name in the folder.
    let whole = Location::from_text(requested_path);
    let is_whole = match whole.local_path() {
        Some(path) => path.is_absolute(),
        None => true,
    };
    let candidate = match is_whole {
        true => whole,
        false => canonical_output_dir.join(requested_path),
    };
    // A share resolves no `..` and no link: a name that does not read back as a
    // place on it is nowhere in the folder.
    if candidate.share_key().is_some() && Location::parse(&candidate.to_string()).is_err() {
        return Err(StatusCode::NOT_FOUND);
    }
    let canonical_candidate = disk.canonicalize_blocking(&candidate).map_err(status)?;

    if !canonical_candidate.lies_in(&canonical_output_dir) {
        return Err(StatusCode::NOT_FOUND);
    }
    // A link at the name of a torrent's file leads to another file, which is
    // not the torrent's.
    if let JobOutput::TorrentFile { name, .. } = output
        && path_hash(&canonical_candidate) != path_hash(&canonical_output_dir.join(name))
    {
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

    let Some(name) = canonical_candidate.strip_prefix(&canonical_output_dir) else {
        return Err(StatusCode::NOT_FOUND);
    };
    let held = match output {
        JobOutput::Folder(dir) => beneath::recorded_folder(roots, dir),
        // The folder the torrent's store reads the file under.
        JobOutput::TorrentFile { root, .. } => disk.folder_blocking(root).map_err(Into::into),
    }
    .map_err(|refused| match refused {
        BeneathError::Outside { .. } | BeneathError::NotUnder { .. } => StatusCode::NOT_FOUND,
        BeneathError::Io(error) => io_status(error),
    })?;
    let file = held.open_under(&name).map_err(|error| {
        // A link put there since is refused, and is no file of the job's.
        match disk.stat_entry_blocking(&canonical_candidate) {
            Ok(found) if found.is_plain_file() => status(error),
            Ok(_) | Err(_) => StatusCode::NOT_FOUND,
        }
    })?;
    let found = file.stat().map_err(status)?;
    if !found.is_plain_file() {
        return Err(StatusCode::NOT_FOUND);
    }
    Ok((canonical_candidate, file, found.len))
}

// The file at `at`, open to be read, and its length.
fn open_sized(disk: &Disk, at: &Location) -> store::Result<(DiskFile, u64)> {
    let file = disk.open_blocking(at, OpenMode::Read)?;
    let length = file.len()?;
    Ok((file, length))
}

async fn send_output_file(
    storage: Option<&StorageCapacity>,
    output: JobOutput,
    roots: Vec<Location>,
    requested_path: &str,
) -> Result<Response, Unsent> {
    let requested_path = requested_path.trim().to_string();
    if requested_path.is_empty() {
        return Err(StatusCode::BAD_REQUEST.into());
    }
    let folder = match &output {
        JobOutput::Folder(dir) | JobOutput::TorrentFile { root: dir, .. } => dir.clone(),
    };
    let (at, file, length) = StorageCapacity::request_read(storage, folder, move || {
        open_output_file(Disk::local(), &output, &roots, &requested_path)
    })
    .await
    .map_err(Unsent::Unanswered)??;
    let name = FsPath::new(at.file_name().unwrap_or_default());
    let content_type = mime_guess::from_path(name)
        .first_or_octet_stream()
        .essence_str()
        .to_string();
    let filename = download_filename_for_path(name);
    let body = Body::from_stream(ReaderStream::new(file.stream()));

    Ok((
        [
            (header::CONTENT_TYPE, content_type),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{filename}\""),
            ),
            (header::CONTENT_LENGTH, length.to_string()),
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
