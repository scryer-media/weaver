// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The `torrentcreator` group (qBittorrent `TorrentCreatorController`),
//! answered from Weaver's torrent upload jobs: a task is a torrent job, and
//! its `taskID` the job's id.

use std::path::PathBuf;
use weaver_server_core::posting::store::UploadErrorCode;

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use weaver_json::{Map, Value, json};
use weaver_server_api::posting::SourceRefusal;
use weaver_server_core::auth::CallerScope;
use weaver_server_core::posting::store::{
    MAX_TORRENT_TASKS, StoreError, TorrentJobFormat, TorrentTexts, UploadJobRow, UploadKind,
    UploadStatus, UploadTorrentRow,
};
use weaver_server_core::torrent_create::{
    CreateError, TorrentCode, TorrentCreateError, TorrentCreateService, TorrentFormat,
    TorrentRequest, code_of,
};
use weaver_server_core::torrents::{
    redacted_tracker_url, web_seed_without_secrets, without_web_seed_secrets,
};

use super::answer::{Answer, Feature};
use super::{
    Params, TorrentCreatorAction, TorrentFacadeContext, internal, ok, percent_decoded, require,
    text,
};
use crate::http::json_response::JsonResponse;

/// qBittorrent's text for a task whose .torrent was made but whose seeding
/// could not be added (`TorrentCreationTask`).
const SEEDING_FAILED: &str = "Failed to start seeding.";

pub(super) async fn torrent_creator(
    ctx: &TorrentFacadeContext,
    action: TorrentCreatorAction,
    params: &Params,
    scope: CallerScope,
) -> Response {
    let Some(creator) = ctx.inner.torrent_create.as_ref() else {
        return super::unavailable(Feature::TorrentCreation);
    };
    match action {
        TorrentCreatorAction::AddTask => add_task(ctx, creator, params, scope).await,
        TorrentCreatorAction::Status => status(creator, params, scope).await,
        TorrentCreatorAction::TorrentFile => torrent_file(creator, params, scope).await,
        TorrentCreatorAction::DeleteTask => delete_task(creator, params).await,
    }
}

// A `|`-separated list whose parts a client may percent-encode
// (`parseUrls`). An empty part starts the next tracker tier.
fn tiers(list: &str) -> Vec<Vec<String>> {
    let mut tiers: Vec<Vec<String>> = vec![Vec::new()];
    for part in list.split('|') {
        let url = percent_decoded(part).trim().to_owned();
        match tiers.last_mut() {
            Some(tier) if !url.is_empty() => tier.push(url),
            _ => tiers.push(Vec::new()),
        }
    }
    tiers.retain(|tier| !tier.is_empty());
    tiers
}

fn task_id(params: &Params) -> Option<u64> {
    params.get("taskID")?.trim().parse().ok()
}

// qBittorrent `addTaskAction`, its defaults kept: dot files ignored, hybrid,
// the piece size chosen when `pieceSize` is 0 or absent, and seeding when
// no `torrentFilePath` is given. Weaver keeps the .torrent itself, so a
// `torrentFilePath` is refused.
async fn add_task(
    ctx: &TorrentFacadeContext,
    creator: &TorrentCreateService,
    params: &Params,
    scope: CallerScope,
) -> Response {
    if let Err(response) = require(params, &["sourcePath"]) {
        return *response;
    }
    if params
        .get("torrentFilePath")
        .is_some_and(|path| !path.trim().is_empty())
    {
        return Answer::CreatorFilePath.response();
    }
    let raw = params.get("sourcePath").unwrap_or_default();
    let (source, missing) = match weaver_server_api::posting::placed_torrent_source(
        scope,
        &ctx.inner.config,
        raw,
    )
    .await
    {
        Ok(source) => (source, None),
        // Inside the allowed folders, a missing source is found by the run,
        // as qBittorrent's is.
        Err(refusal @ SourceRefusal::Missing) => {
            (PathBuf::from(raw.trim()), Some(refusal.message()))
        }
        Err(refusal @ (SourceRefusal::Outside | SourceRefusal::AllowedFolder)) => {
            return text(StatusCode::FORBIDDEN, refusal.message());
        }
        Err(refusal @ SourceRefusal::CheckFailed) => return internal(refusal.message()),
        Err(
            refusal @ (SourceRefusal::NotPlain
            | SourceRefusal::NoFolder
            | SourceRefusal::MissingOutside),
        ) => return text(StatusCode::BAD_REQUEST, refusal.message()),
    };
    let mut request = TorrentRequest::new(source);
    request.format = match params.get("format").map(str::to_ascii_lowercase).as_deref() {
        Some("v1") => TorrentFormat::V1,
        Some("v2") => TorrentFormat::V2,
        _ => TorrentFormat::Hybrid,
    };
    request.piece_length = params
        .get("pieceSize")
        .and_then(|size| size.trim().parse::<u32>().ok())
        .filter(|size| *size > 0);
    request.private = params.flag_value("private").unwrap_or(false);
    request.ignore_dotfiles = params.flag_value("ignoreDotfiles").unwrap_or(true);
    request.start_seeding = params.flag_value("startSeeding").unwrap_or(true);
    request.trackers = tiers(params.get("trackers").unwrap_or_default());
    request.web_seeds = tiers(params.get("urlSeeds").unwrap_or_default())
        .into_iter()
        .flatten()
        .collect();
    request.comment = params
        .get("comment")
        .filter(|text| !text.is_empty())
        .map(str::to_owned);
    request.source = params
        .get("source")
        .filter(|text| !text.is_empty())
        .map(str::to_owned);
    let created = match missing {
        Some(message) => {
            let error = (TorrentCode::SourceUnreadable, message.to_owned());
            creator.create_failed(request, error).await
        }
        None => match creator.create(request.clone()).await {
            // What qBittorrent's task finds only once it runs is a failed
            // task here too, kept as any failed job is.
            Err(TorrentCreateError::Refused(error)) if found_by_the_run(&error) => {
                let error = (code_of(&error), error.to_string());
                creator.create_failed(request, error).await
            }
            created => created,
        },
    };
    match created {
        Ok(row) => JsonResponse(json!({ "taskID": row.id.to_string() })).into_response(),
        Err(error) => refused(error),
    }
}

// A refusal qBittorrent's `addTask` does not make: its task takes the job
// and fails when it runs.
fn found_by_the_run(error: &CreateError) -> bool {
    matches!(
        error,
        CreateError::InvalidPieceLength(_)
            | CreateError::TooManyPieces { .. }
            | CreateError::NoFiles
            | CreateError::AllFiltered
            | CreateError::ZeroSize
    )
}

// qBittorrent's view of a job: made, but its seeding was not added, is a
// failed task. Weaver keeps such a job created.
fn seeding_failed(row: &UploadJobRow) -> bool {
    row.status == UploadStatus::Created
        && row.error_code == Some(UploadErrorCode::Torrent(TorrentCode::SeedFailed))
}

fn refused(error: TorrentCreateError) -> Response {
    match error {
        TorrentCreateError::JobNotFound(_) | TorrentCreateError::NotTorrent(_) => {
            super::not_found()
        }
        TorrentCreateError::Store(_)
        | TorrentCreateError::State(_)
        | TorrentCreateError::Task(_) => internal(error),
        error => text(StatusCode::CONFLICT, error.to_string()),
    }
}

// qBittorrent `statusAction`: one task, or every task in its
// `ByCompletion` order, at most `MAX_TORRENT_TASKS`
// (`PostingStore::torrent_tasks`). A tracker URL is whole only to a caller
// that may change trackers, and a web seed keeps its secrets only for an
// admin.
async fn status(creator: &TorrentCreateService, params: &Params, scope: CallerScope) -> Response {
    let one = match params.get("taskID").filter(|id| !id.is_empty()) {
        Some(_) => match task_id(params) {
            Some(id) => Some(id),
            None => return super::not_found(),
        },
        None => None,
    };
    let store = creator.store().clone();
    let read = tokio::task::spawn_blocking(move || {
        let rows = match one {
            Some(id) => store
                .job(id)
                .map_err(StoreError::from)?
                .filter(|row| row.kind == UploadKind::Torrent)
                .into_iter()
                .collect(),
            None => store
                .torrent_tasks(MAX_TORRENT_TASKS)
                .map_err(StoreError::from)?,
        };
        // The page's rows and their text by key, one read each.
        let ids: Vec<u64> = rows.iter().map(|row| row.id).collect();
        let torrents = store.torrents(&ids).map_err(StoreError::from)?;
        let texts = store.torrent_texts(&ids).map_err(StoreError::from)?;
        Ok::<_, StoreError>((rows, torrents, texts))
    })
    .await;
    let (rows, torrents, mut texts) = match read {
        Ok(Ok(read)) => read,
        Ok(Err(error)) => return internal(error),
        Err(error) => return internal(error),
    };
    if one.is_some() && rows.is_empty() {
        return super::not_found();
    }
    let mut torrents: std::collections::HashMap<u64, UploadTorrentRow> = torrents
        .into_iter()
        .map(|torrent| (torrent.job_id, torrent))
        .collect();
    let ids: Vec<u64> = rows.iter().map(|row| row.id).collect();
    let hashed = creator.hashed_pieces_of(&ids);
    let tasks: Vec<Value> = rows
        .into_iter()
        .zip(hashed)
        .filter_map(|(row, hashed)| {
            let torrent = torrents.remove(&row.id)?;
            let texts = texts.remove(&row.id).unwrap_or_default();
            Some(task(&row, &torrent, &texts, hashed, scope))
        })
        .collect();
    JsonResponse(Value::Array(tasks)).into_response()
}

fn task(
    row: &UploadJobRow,
    torrent: &UploadTorrentRow,
    texts: &TorrentTexts,
    hashed: Option<u64>,
    scope: CallerScope,
) -> Value {
    let options = &torrent.options;
    let seeding_failed = seeding_failed(row);
    let format = match options.format {
        TorrentJobFormat::V1 => "v1",
        TorrentJobFormat::V2 => "v2",
        TorrentJobFormat::Hybrid => "hybrid",
    };
    let state = match row.status {
        UploadStatus::Preparing => "Running",
        UploadStatus::Created if seeding_failed => "Failed",
        UploadStatus::Created => "Finished",
        UploadStatus::Failed | UploadStatus::Cancelled => "Failed",
        UploadStatus::Queued
        | UploadStatus::Posting
        | UploadStatus::Checking
        | UploadStatus::Paused
        | UploadStatus::Held
        | UploadStatus::Posted => "Queued",
    };
    let mut task = Map::new();
    task.insert("taskID", json!(row.id.to_string()));
    task.insert("sourcePath", json!(options.source_path));
    // As asked (0 for automatic) until the .torrent is made, as
    // qBittorrent's task reports its parameters; then the size it has.
    let piece_size = match row.status {
        UploadStatus::Created => options.piece_length,
        UploadStatus::Queued
        | UploadStatus::Preparing
        | UploadStatus::Posting
        | UploadStatus::Checking
        | UploadStatus::Paused
        | UploadStatus::Held
        | UploadStatus::Posted
        | UploadStatus::Failed
        | UploadStatus::Cancelled => options.requested_piece_length,
    };
    task.insert("pieceSize", json!(piece_size));
    task.insert("ignoreDotfiles", json!(options.ignore_dotfiles));
    task.insert("private", json!(options.private));
    task.insert("timeAdded", json!(row.created_at / 1000));
    task.insert("format", json!(format));
    task.insert("status", json!(state));
    if let Some(comment) = texts.comment.as_deref().filter(|text| !text.is_empty()) {
        task.insert("comment", json!(comment));
    }
    if let Some(source) = texts.source.as_deref().filter(|text| !text.is_empty()) {
        task.insert("source", json!(source));
    }
    if !texts.trackers.is_empty() {
        // Tiers as qBittorrent keeps them: an empty entry between two.
        let mut trackers: Vec<String> = Vec::new();
        for tier in &texts.trackers {
            if !trackers.is_empty() {
                trackers.push(String::new());
            }
            trackers.extend(tier.iter().map(|url| match scope.can_control() {
                true => url.clone(),
                false => redacted_tracker_url(url),
            }));
        }
        task.insert("trackers", json!(trackers));
    }
    if !texts.web_seeds.is_empty() {
        let seeds: Vec<String> = match scope.is_admin() {
            true => texts.web_seeds.clone(),
            false => texts
                .web_seeds
                .iter()
                .filter_map(|url| web_seed_without_secrets(url))
                .collect(),
        };
        task.insert("urlSeeds", json!(seeds));
    }
    if let Some(started) = row.started_at {
        task.insert("timeStarted", json!(started / 1000));
    }
    if let Some(settled) = row.settled_at {
        task.insert("timeFinished", json!(settled / 1000));
    }
    match row.status {
        UploadStatus::Created if seeding_failed => {
            task.insert("errorMessage", json!(SEEDING_FAILED));
        }
        UploadStatus::Failed | UploadStatus::Cancelled => {
            let message = row
                .error_text
                .clone()
                .unwrap_or_else(|| "Torrent creation was cancelled.".to_owned());
            task.insert("errorMessage", json!(message));
        }
        UploadStatus::Preparing => {
            let total = options.total_pieces.max(1);
            let percent = hashed.unwrap_or(0).saturating_mul(100) / total;
            task.insert("progress", json!(percent.min(100)));
        }
        UploadStatus::Queued
        | UploadStatus::Posting
        | UploadStatus::Checking
        | UploadStatus::Paused
        | UploadStatus::Held
        | UploadStatus::Posted
        | UploadStatus::Created => {}
    }
    Value::Object(task)
}

// qBittorrent `torrentFileAction`: the made .torrent, named after the job.
// A caller below admin has its web seeds without their secrets, as
// `torrents/export` gives them.
async fn torrent_file(
    creator: &TorrentCreateService,
    params: &Params,
    scope: CallerScope,
) -> Response {
    if let Err(response) = require(params, &["taskID"]) {
        return *response;
    }
    let Some(id) = task_id(params) else {
        return super::not_found();
    };
    let store = creator.store().clone();
    let row = match tokio::task::spawn_blocking(move || store.job(id)).await {
        Ok(Ok(Some(row))) if row.kind == UploadKind::Torrent => row,
        Ok(Ok(_)) => return super::not_found(),
        Ok(Err(error)) => return internal(error),
        Err(error) => return internal(error),
    };
    match row.status {
        UploadStatus::Created if !seeding_failed(&row) => {}
        UploadStatus::Created | UploadStatus::Failed | UploadStatus::Cancelled => {
            return Answer::CreationFailed.response();
        }
        UploadStatus::Queued
        | UploadStatus::Preparing
        | UploadStatus::Posting
        | UploadStatus::Checking
        | UploadStatus::Paused
        | UploadStatus::Held
        | UploadStatus::Posted => {
            return Answer::CreationUnfinished.response();
        }
    }
    let (name, bytes) = match creator.torrent_file(id).await {
        Ok(file) => file,
        Err(error) => return refused(error),
    };
    let bytes = if scope.is_admin() {
        bytes
    } else {
        let read = tokio::task::spawn_blocking(move || without_web_seed_secrets(&bytes));
        match read.await.ok().flatten() {
            Some(bytes) => bytes::Bytes::from(bytes),
            None => return Answer::CreationUnread.response(),
        }
    };
    let name: String = name
        .chars()
        .filter(|c| {
            !matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') && !c.is_control()
        })
        .collect();
    let mut response = (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/x-bittorrent")],
        bytes,
    )
        .into_response();
    if let Ok(value) = HeaderValue::from_str(&format!("attachment; filename=\"{name}\"")) {
        response
            .headers_mut()
            .insert(header::CONTENT_DISPOSITION, value);
    }
    response
}

// qBittorrent `deleteTaskAction`: the task goes whatever its state; a run
// under way stops first.
async fn delete_task(creator: &TorrentCreateService, params: &Params) -> Response {
    if let Err(response) = require(params, &["taskID"]) {
        return *response;
    }
    let Some(id) = task_id(params) else {
        return super::not_found();
    };
    match creator.delete(id).await {
        Ok(()) => ok(),
        Err(error) => refused(error),
    }
}
