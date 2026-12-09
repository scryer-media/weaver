// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The `torrentcreator` group (qBittorrent `TorrentCreatorController`),
//! answered from Weaver's torrent upload jobs: a task is a torrent job, and
//! its `taskID` the job's id.

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value, json};
use weaver_server_core::auth::CallerScope;
use weaver_server_core::posting::store::{
    StoreError, TorrentJobFormat, UploadJobRow, UploadKind, UploadStatus, UploadTorrentRow,
};
use weaver_server_core::torrent_create::{
    TorrentCreateError, TorrentCreateService, TorrentFormat, TorrentRequest,
};
use weaver_server_core::torrents::{
    redacted_tracker_url, web_seed_without_secrets, without_web_seed_secrets,
};

use super::{Params, TorrentFacadeContext, internal, ok, percent_decoded, require, text};

/// The most tasks `status` lists without a `taskID`: the newest torrent
/// jobs, oldest of them first.
pub(super) const STATUS_TASKS: usize = 200;

pub(super) async fn torrent_creator(
    ctx: &TorrentFacadeContext,
    action: &str,
    params: &Params,
    scope: CallerScope,
) -> Response {
    let Some(creator) = ctx.inner.torrent_create.as_ref() else {
        return super::unavailable("Torrent creation");
    };
    match action {
        "addTask" => add_task(ctx, creator, params, scope).await,
        "status" => status(creator, params, scope).await,
        "torrentFile" => torrent_file(creator, params, scope).await,
        "deleteTask" => delete_task(creator, params).await,
        _ => ctx.api().no_action(),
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
        return text(StatusCode::BAD_REQUEST, "torrentFilePath is not supported");
    }
    let raw = params.get("sourcePath").unwrap_or_default();
    let source = match weaver_server_api::posting::placed_torrent_source(
        scope,
        &ctx.inner.config,
        raw,
    )
    .await
    {
        Ok(source) => source,
        Err(("FORBIDDEN", message)) => return text(StatusCode::FORBIDDEN, message),
        Err(("INTERNAL", message)) => return internal(message),
        Err((_, message)) => return text(StatusCode::BAD_REQUEST, message),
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
    match creator.create(request).await {
        Ok(row) => axum::Json(json!({ "taskID": row.id.to_string() })).into_response(),
        Err(error) => refused(error),
    }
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

// qBittorrent `statusAction`: one task, or the newest `STATUS_TASKS`.
// A tracker URL is whole only to a caller that may change trackers, and a
// web seed keeps its secrets only for an admin.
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
        let mut rows = match one {
            Some(id) => store
                .job(id)
                .map_err(StoreError::from)?
                .filter(|row| row.kind == UploadKind::Torrent)
                .into_iter()
                .collect(),
            None => store
                .list_of(Some(UploadKind::Torrent), None, None, STATUS_TASKS)
                .map_err(StoreError::from)?,
        };
        rows.reverse();
        let ids: Vec<u64> = rows.iter().map(|row| row.id).collect();
        let torrents = store.torrents(&ids).map_err(StoreError::from)?;
        Ok::<_, StoreError>((rows, torrents))
    })
    .await;
    let (rows, torrents) = match read {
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
            Some(task(&row, &torrent, hashed, scope))
        })
        .collect();
    axum::Json(Value::Array(tasks)).into_response()
}

fn task(
    row: &UploadJobRow,
    torrent: &UploadTorrentRow,
    hashed: Option<u64>,
    scope: CallerScope,
) -> Value {
    let options = &torrent.options;
    let format = match options.format {
        TorrentJobFormat::V1 => "v1",
        TorrentJobFormat::V2 => "v2",
        TorrentJobFormat::Hybrid => "hybrid",
    };
    let state = match row.status {
        UploadStatus::Preparing => "Running",
        UploadStatus::Created => "Finished",
        UploadStatus::Failed | UploadStatus::Cancelled => "Failed",
        _ => "Queued",
    };
    let mut task = Map::new();
    task.insert("taskID".into(), json!(row.id.to_string()));
    task.insert("sourcePath".into(), json!(options.source_path));
    task.insert("pieceSize".into(), json!(options.piece_length));
    task.insert("ignoreDotfiles".into(), json!(options.ignore_dotfiles));
    task.insert("private".into(), json!(options.private));
    task.insert("timeAdded".into(), json!(row.created_at / 1000));
    task.insert("format".into(), json!(format));
    task.insert("status".into(), json!(state));
    if let Some(comment) = options.comment.as_deref().filter(|text| !text.is_empty()) {
        task.insert("comment".into(), json!(comment));
    }
    if let Some(source) = options.source.as_deref().filter(|text| !text.is_empty()) {
        task.insert("source".into(), json!(source));
    }
    if !options.trackers.is_empty() {
        // Tiers as qBittorrent keeps them: an empty entry between two.
        let mut trackers: Vec<String> = Vec::new();
        for tier in &options.trackers {
            if !trackers.is_empty() {
                trackers.push(String::new());
            }
            trackers.extend(tier.iter().map(|url| match scope.can_control() {
                true => url.clone(),
                false => redacted_tracker_url(url),
            }));
        }
        task.insert("trackers".into(), json!(trackers));
    }
    if !options.web_seeds.is_empty() {
        let seeds: Vec<String> = match scope.is_admin() {
            true => options.web_seeds.clone(),
            false => options
                .web_seeds
                .iter()
                .filter_map(|url| web_seed_without_secrets(url))
                .collect(),
        };
        task.insert("urlSeeds".into(), json!(seeds));
    }
    if let Some(started) = row.started_at {
        task.insert("timeStarted".into(), json!(started / 1000));
    }
    if let Some(settled) = row.settled_at {
        task.insert("timeFinished".into(), json!(settled / 1000));
    }
    match row.status {
        UploadStatus::Failed | UploadStatus::Cancelled => {
            let message = row
                .error_text
                .clone()
                .unwrap_or_else(|| "Torrent creation was cancelled.".to_owned());
            task.insert("errorMessage".into(), json!(message));
        }
        UploadStatus::Preparing => {
            let total = options.total_pieces.max(1);
            let percent = hashed.unwrap_or(0).saturating_mul(100) / total;
            task.insert("progress".into(), json!(percent.min(100)));
        }
        _ => {}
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
        UploadStatus::Created => {}
        UploadStatus::Failed | UploadStatus::Cancelled => {
            return text(StatusCode::CONFLICT, "Torrent creation failed.");
        }
        _ => {
            return text(
                StatusCode::CONFLICT,
                "Torrent creation is still unfinished.",
            );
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
            None => return text(StatusCode::CONFLICT, "the .torrent could not be read"),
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
