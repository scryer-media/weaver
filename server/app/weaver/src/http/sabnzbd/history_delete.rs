// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! `mode=history&name=delete`. An archived job leaves this facade's list and
//! stays in Weaver's history, as the NZBGet facade's `HistoryDelete` has it;
//! `archive=0` erases it, as `HistoryFinalDelete` does. Neither removes
//! files.

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

use axum::response::Response;
use weaver_server_core::history::nzbget_state::HistoryNzbgetStateQueries;
use weaver_server_core::history::queries::HistoryQueries;
use weaver_server_core::jobs::model::HistoryStatus;
use weaver_server_core::{HISTORY_DELETE_BATCH_SIZE, HistoryFilter, JobId, Protocol};

use super::SabnzbdFacadeContext;
use super::history::shown_rows;
use super::reply::{self, ApiError};
use super::request::Params;
use super::status::{Past, Place, place_of_view};
use super::{edit, ids};

// Rows read at a time when jobs are named by how they ended.
const PAGE: u32 = 500;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum How {
    Archive,
    Erase,
}

pub(super) async fn delete(
    ctx: &SabnzbdFacadeContext,
    params: &Params,
) -> Result<Response, ApiError> {
    let value = params.filled("value").ok_or(ApiError::MissingValue)?;
    let how = if params.get("archive") == Some("0") {
        How::Erase
    } else {
        How::Archive
    };
    let search = params.filled("search").map(str::to_lowercase);
    match ended_as(value) {
        Some(statuses) => every(ctx, &statuses, search, how).await?,
        None => {
            let jobs = ids::named(value)?
                .into_iter()
                .filter_map(ids::parse)
                .collect();
            named(ctx, jobs, how).await?;
        }
    }
    Ok(reply::done())
}

// The kept statuses the words `all`, `failed` and `completed` stand for.
fn ended_as(value: &str) -> Option<Vec<HistoryStatus>> {
    let ends = match value.to_ascii_lowercase().as_str() {
        "all" => vec![Past::Failed, Past::Completed],
        "failed" => vec![Past::Failed],
        "completed" => vec![Past::Completed],
        _ => return None,
    };
    Some(ends.into_iter().flat_map(Past::kept).copied().collect())
}

// A job still being worked on is ended, as a delete from the queue ends one.
async fn named(
    ctx: &SabnzbdFacadeContext,
    jobs: BTreeSet<JobId>,
    how: How,
) -> Result<(), ApiError> {
    let working: BTreeSet<_> = ctx.queue.read_queue(|inner| {
        jobs.iter()
            .filter_map(|id| inner.row(*id))
            .filter(|row| {
                let view = row.view(&inner.globals);
                view.job().protocol == Protocol::Nzb
                    && matches!(place_of_view(&view), Place::Working(_))
            })
            .map(|row| row.id)
            .collect()
    });
    let ids = jobs.difference(&working).map(|id| id.0).collect::<Vec<_>>();
    edit::cancel(ctx, working).await?;
    if ids.is_empty() {
        return Ok(());
    }
    // Only a usenet job is this list's to delete.
    let kept = ctx
        .read_history(move |db| {
            db.list_job_history(&HistoryFilter {
                item_ids: Some(ids),
                protocol: Some(Protocol::Nzb),
                ..HistoryFilter::default()
            })
        })
        .await?;
    remove(ctx, kept.into_iter().map(|row| row.job_id).collect(), how).await?;
    Ok(())
}

async fn every(
    ctx: &SabnzbdFacadeContext,
    statuses: &[HistoryStatus],
    search: Option<String>,
    how: How,
) -> Result<(), ApiError> {
    let mut left = 0;
    loop {
        let filter = HistoryFilter {
            name_contains: search.clone(),
            limit: Some(PAGE),
            offset: Some(left),
            ..shown_rows(statuses)
        };
        let ids: Vec<_> = ctx
            .read_history(move |db| db.list_job_history(&filter))
            .await?
            .into_iter()
            .map(|row| row.job_id)
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
        let found = ids.len();
        let removed = remove(ctx, ids, how).await?;
        // A row that would not go is stepped over.
        left += u32::try_from(found.saturating_sub(removed)).unwrap_or(u32::MAX);
    }
}

// Takes the rows out of the list and gives how many went.
async fn remove(ctx: &SabnzbdFacadeContext, ids: Vec<u64>, how: How) -> Result<usize, ApiError> {
    if ids.is_empty() {
        return Ok(0);
    }
    let removed = match how {
        How::Archive => {
            let count = ctx
                .read_history(move |db| db.archive_nzbget_history(&ids))
                .await?;
            usize::try_from(count).unwrap_or(usize::MAX)
        }
        How::Erase => {
            let mut removed = 0;
            for batch in ids.chunks(HISTORY_DELETE_BATCH_SIZE) {
                let jobs = batch.iter().copied().map(JobId).collect();
                let outcome = ctx
                    .handle
                    .delete_history_batch(jobs, false)
                    .await
                    .map_err(|error| {
                        tracing::warn!(target: "weaver::sabnzbd_facade", %error, "history delete failed");
                        ApiError::HistoryUnavailable
                    })?;
                for (id, error) in &outcome.refused {
                    tracing::warn!(target: "weaver::sabnzbd_facade", job_id = id.0, %error, "history delete refused");
                }
                removed += outcome.deleted.len();
            }
            removed
        }
    };
    ctx.history_edits.fetch_add(1, Ordering::Relaxed);
    Ok(removed)
}
