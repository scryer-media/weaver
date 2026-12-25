// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The calls that change the queue. Each is handed to the scheduler as any
//! other client's is.

use std::collections::BTreeSet;

use axum::response::Response;
use weaver_json::{Value, json};
use weaver_server_api::PRIORITY_ATTRIBUTE_KEY;
use weaver_server_core::jobs::handle::CancellationOrigin;
use weaver_server_core::{FieldUpdate, JobId, JobInfo, JobUpdate, Protocol, SchedulerError};

use super::SabnzbdFacadeContext;
use super::filter::{self, Filter};
use super::ids;
use super::priority::{Asked, Priority};
use super::reply::{self, ApiError};
use super::request::Params;
use super::status::{Place, Waiting, place_of_view};
use crate::http::facade_shared::{
    SUBMITTED_CATEGORY_FOR_KEY, SUBMITTED_CATEGORY_KEY, record_submitted_category,
};

// The jobs `names` name that are in the queue as this facade lists it.
fn queued(
    ctx: &SabnzbdFacadeContext,
    names: &[&str],
    takes: impl Fn(&JobInfo, Waiting) -> bool,
) -> BTreeSet<JobId> {
    ctx.queue.read_queue(|inner| {
        names
            .iter()
            .filter_map(|name| inner.row(ids::parse(name)?))
            .filter(|row| {
                let view = row.view(&inner.globals);
                let job = view.job();
                job.protocol == Protocol::Nzb
                    && matches!(place_of_view(&view), Place::Queue(status) if takes(job, status))
            })
            .map(|row| row.id)
            .collect()
    })
}

// Every job of the queue that `filter` takes.
fn every(ctx: &SabnzbdFacadeContext, filter: &Filter) -> BTreeSet<JobId> {
    ctx.queue.read_queue(|inner| {
        inner
            .jobs
            .iter()
            .filter(|row| {
                let view = row.view(&inner.globals);
                view.job().protocol == Protocol::Nzb
                    && matches!(place_of_view(&view), Place::Queue(_))
                    && filter.takes(view.job())
            })
            .map(|row| row.id)
            .collect()
    })
}

fn refused(what: &'static str, error: &SchedulerError) {
    tracing::warn!(target: "weaver::sabnzbd_facade", %error, what, "queue change refused");
}

pub(super) async fn delete(
    ctx: &SabnzbdFacadeContext,
    params: &Params,
) -> Result<Response, ApiError> {
    let value = params.filled("value").ok_or(ApiError::MissingValue)?;
    let jobs = if value.eq_ignore_ascii_case("all") {
        let filter = Filter {
            search: params.filled("search").map(str::to_lowercase),
            ..Filter::default()
        };
        every(ctx, &filter)
    } else {
        queued(ctx, &ids::named(value)?, |_, _| true)
    };
    let removed = cancel(ctx, jobs).await?;
    Ok(reply::data(json!({
        "status": !removed.is_empty(),
        "nzo_ids": removed.into_iter().map(ids::show).collect::<Vec<_>>(),
    })))
}

// Ends `jobs` as a client's delete does and gives those that ended.
pub(super) async fn cancel(
    ctx: &SabnzbdFacadeContext,
    jobs: BTreeSet<JobId>,
) -> Result<Vec<JobId>, ApiError> {
    if jobs.is_empty() {
        return Ok(Vec::new());
    }
    let outcome = ctx
        .handle
        .cancel_jobs(jobs, CancellationOrigin::User)
        .await
        .map_err(|error| {
            refused("delete", &error);
            ApiError::QueueUnavailable
        })?;
    Ok(outcome
        .into_iter()
        .filter_map(|(id, result)| match result {
            Ok(()) => Some(id),
            Err(error) => {
                refused("delete", &error);
                None
            }
        })
        .collect())
}

// `name=pause` and `name=resume`. SABnzbd names every id it was given as
// handled, one it does not know too.
pub(super) async fn hold(
    ctx: &SabnzbdFacadeContext,
    params: &Params,
    paused: bool,
) -> Result<Response, ApiError> {
    let names = ids::named(params.get("value").unwrap_or_default())?;
    if names.is_empty() {
        return Ok(reply::data(json!({ "status": false, "nzo_ids": false })));
    }
    set_held(ctx, queued(ctx, &names, |_, _| true), paused).await;
    Ok(reply::data(json!({ "status": true, "nzo_ids": names })))
}

async fn set_held(ctx: &SabnzbdFacadeContext, jobs: BTreeSet<JobId>, paused: bool) {
    for error in ctx
        .handle
        .set_jobs_paused(jobs, paused)
        .await
        .into_values()
        .filter_map(Result::err)
    {
        refused(if paused { "pause" } else { "resume" }, &error);
    }
}

async fn update(
    ctx: &SabnzbdFacadeContext,
    what: &'static str,
    jobs: BTreeSet<JobId>,
    change: &JobUpdate,
) -> usize {
    ctx.handle
        .update_jobs(jobs.into_iter().map(|id| (id, change.clone())))
        .await
        .into_values()
        .filter(|result| match result {
            Ok(()) => true,
            Err(error) => {
                refused(what, error);
                false
            }
        })
        .count()
}

// Answers the place of the last job named, -1 when it is not in the queue.
pub(super) async fn priority(
    ctx: &SabnzbdFacadeContext,
    params: &Params,
) -> Result<Response, ApiError> {
    let names = ids::named(params.get("value").unwrap_or_default())?;
    let number = params
        .filled("value2")
        .filter(|_| !names.is_empty())
        .ok_or(ApiError::MissingSecondValue)?
        .parse()
        .map_err(|_| ApiError::NotAnInteger)?;
    let jobs = queued(ctx, &names, |_, _| true);
    match Asked::of_number(number) {
        Some(Asked::Paused) => set_held(ctx, jobs, true).await,
        // Weaver has no way to end a download early and process what came.
        Some(Asked::Stop) | None => return Ok(position(-1)),
        Some(
            asked @ (Asked::Repair
            | Asked::Force
            | Asked::High
            | Asked::Normal
            | Asked::Low
            | Asked::Default),
        ) => {
            let level = asked.level();
            // SABnzbd resumes a paused job whose priority changes.
            let resumed = queued(ctx, &names, |job, status| {
                status == Waiting::Paused && Priority::of_job(&job.metadata) != level
            });
            let change = JobUpdate {
                metadata_edits: vec![(
                    PRIORITY_ATTRIBUTE_KEY.to_string(),
                    Some(level.stored().to_string()),
                )],
                ..JobUpdate::default()
            };
            update(ctx, "priority", jobs, &change).await;
            set_held(ctx, resumed, false).await;
        }
    }
    let last = names.last().and_then(|name| ids::parse(name));
    Ok(position(
        last.and_then(|id| place_in_queue(ctx, id))
            .map_or(-1, |place| i64::try_from(place).unwrap_or(i64::MAX)),
    ))
}

fn position(place: i64) -> Response {
    reply::data(json!({ "position": place }))
}

fn place_in_queue(ctx: &SabnzbdFacadeContext, id: JobId) -> Option<usize> {
    ctx.queue.read_queue(|inner| {
        inner
            .jobs
            .iter()
            .filter(|row| {
                let view = row.view(&inner.globals);
                view.job().protocol == Protocol::Nzb
                    && matches!(place_of_view(&view), Place::Queue(_))
            })
            .position(|row| row.id == id)
    })
}

pub(super) async fn category(
    ctx: &SabnzbdFacadeContext,
    params: &Params,
) -> Result<Response, ApiError> {
    let names = ids::named(params.get("value").unwrap_or_default())?;
    let asked = params
        .filled("value2")
        .filter(|_| !names.is_empty())
        .ok_or(ApiError::MissingValue)?;
    let asked = filter::category(Some(asked));
    let Ok(resolved) =
        weaver_server_core::ingest::resolve_submission_category(&ctx.config, asked).await
    else {
        return Ok(reply::data(json!({ "status": false })));
    };
    let mut label = Vec::new();
    record_submitted_category(&mut label, asked, resolved.as_deref());
    let change = JobUpdate {
        category: resolved.map_or(FieldUpdate::Clear, FieldUpdate::Set),
        metadata_edits: [SUBMITTED_CATEGORY_KEY, SUBMITTED_CATEGORY_FOR_KEY]
            .into_iter()
            .map(|key| {
                let value = label
                    .iter()
                    .find(|(kept, _)| kept == key)
                    .map(|(_, value)| value.clone());
                (key.to_string(), value)
            })
            .collect(),
        ..JobUpdate::default()
    };
    let changed = update(ctx, "category", queued(ctx, &names, |_, _| true), &change).await;
    Ok(reply::data(json!({ "status": changed > 0 })))
}

// `mode=pause` and `mode=resume`, the whole queue. Either ends a timed pause.
pub(super) async fn hold_all(
    ctx: &SabnzbdFacadeContext,
    paused: bool,
) -> Result<Response, ApiError> {
    let result = if paused {
        ctx.scheduled_resume.pause_all().await
    } else {
        ctx.scheduled_resume.resume_all().await
    };
    result.map_err(|error| {
        tracing::warn!(target: "weaver::sabnzbd_facade", %error, paused, "queue change refused");
        ApiError::QueueUnavailable
    })?;
    Ok(reply::done())
}

// Downloads an ended job again. It keeps its id.
pub(super) async fn retry(
    ctx: &SabnzbdFacadeContext,
    params: &Params,
) -> Result<Response, ApiError> {
    let id = params
        .filled("value")
        .and_then(ids::parse)
        .ok_or(ApiError::NoSuchItem)?;
    if !is_usenet(ctx, id).await? {
        return Err(ApiError::NoSuchItem);
    }
    let password = params.filled("password").map(str::to_string);
    match ctx.handle.redownload_job_with_password(id, password).await {
        Ok(()) => Ok(reply::data(json!({
            "status": true,
            "nzo_id": Value::String(ids::show(id)),
        }))),
        // It is still, or again, in the queue, or gone.
        Err(
            SchedulerError::JobNotFound(..)
            | SchedulerError::JobExists(..)
            | SchedulerError::Conflict(..),
        ) => Err(ApiError::NoSuchItem),
        Err(error) => {
            refused("retry", &error);
            Err(ApiError::QueueUnavailable)
        }
    }
}

// Whether `id` is an ended usenet job.
async fn is_usenet(ctx: &SabnzbdFacadeContext, id: JobId) -> Result<bool, ApiError> {
    use weaver_server_core::history::queries::HistoryQueries as _;

    ctx.read_history(move |db| db.job_history_output(id.0))
        .await
        .map(|row| row.is_some_and(|row| row.protocol == Protocol::Nzb))
}
