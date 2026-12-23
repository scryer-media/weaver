// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! `mode=history`: the jobs in the work after their download, then every
//! ended one, newest first, a page at a time.

use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::Ordering;

use axum::response::Response;
use serde_json::{Value, json};
use weaver_server_core::history::nzbget_state::{HistoryNzbgetStateQueries, NzbgetHistoryState};
use weaver_server_core::history::queries::HistoryQueries;
use weaver_server_core::history::timeline::HistoryTimelineQueries;
use weaver_server_core::jobs::model::HistoryStatus;
use weaver_server_core::pipeline::queue::{HistoryList, QueueInner};
use weaver_server_core::{
    Database, HistoryFilter, JobHistoryRow, JobId, JobInfo, Protocol, StateError,
};

use super::SabnzbdFacadeContext;
use super::filter::{Filter, shown_name};
use super::format::{now_secs, to_units};
use super::ids;
use super::reply::{self, ApiError};
use super::request::Params;
use super::status::{Past, Place, fail_message, place_of_job, place_of_view};
use crate::http::facade_shared::{
    HISTORY_STAGE_KINDS, ended_queue_jobs, failure_kind_for, history_timings, implied_failure_kind,
    reported_category,
};

// Most rows one page has, as the NZBGet facade's `history` lists at most. A
// call that names no limit gets this many.
const MAX_PAGE: usize = 1000;

// The largest whole number every JSON reader keeps exact.
const MAX_EXACT: u64 = (1 << 53) - 1;

#[derive(Clone)]
struct Asked {
    filter: Filter,
    statuses: Option<Vec<Past>>,
    start: usize,
    limit: usize,
}

impl Asked {
    async fn of(ctx: &SabnzbdFacadeContext, params: &Params) -> Self {
        let statuses = if params.flag("failed_only") {
            Some(vec![Past::Failed])
        } else {
            params
                .filled("status")
                .map(|words| ids::comma_list(words).filter_map(Past::of_word).collect())
        };
        Self {
            filter: Filter::of(params, &ctx.config).await,
            statuses,
            start: params.count("start"),
            limit: match params.count("limit") {
                0 => MAX_PAGE,
                limit => limit.min(MAX_PAGE),
            },
        }
    }

    fn takes(&self, job: &JobInfo, status: Past) -> bool {
        self.statuses
            .as_ref()
            .is_none_or(|wanted| wanted.contains(&status))
            && self.filter.takes(job)
    }

    // The kept rows it takes, none when no kept row can match.
    fn kept(&self) -> Option<HistoryFilter> {
        let statuses = match &self.statuses {
            Some(wanted) => wanted
                .iter()
                .flat_map(|status| status.kept())
                .copied()
                .collect::<Vec<_>>(),
            None => HistoryStatus::ALL
                .into_iter()
                .filter(|status| Past::of_ended(*status).is_some())
                .collect(),
        };
        let nothing =
            statuses.is_empty() || self.filter.ids.as_ref().is_some_and(HashSet::is_empty);
        (!nothing).then(|| HistoryFilter {
            item_ids: self
                .filter
                .ids
                .as_ref()
                .map(|wanted| wanted.iter().map(|id| id.0).collect()),
            categories_any: self
                .filter
                .categories
                .as_ref()
                .map(|wanted| wanted.iter().cloned().collect()),
            name_contains: self.filter.search.clone(),
            ..shown_rows(&statuses)
        })
    }
}

// The kept rows this facade shows of the jobs that ended as one of
// `statuses`: a row a client archived is left out.
pub(super) fn shown_rows(statuses: &[HistoryStatus]) -> HistoryFilter {
    HistoryFilter {
        statuses: Some(
            statuses
                .iter()
                .map(|status| status.as_str().to_string())
                .collect(),
        ),
        protocol: Some(Protocol::Nzb),
        nzbget_shown_only: true,
        ..HistoryFilter::default()
    }
}

// The queue's part of the list, read under one hold of its lock.
struct Live {
    // The jobs on the page still being worked on, in queue order.
    working: Vec<JobInfo>,
    working_matched: usize,
    // The jobs that ended and may have no kept row yet: those the queue still
    // lists, and the latest it let go. A job can be in both.
    ended: Vec<JobInfo>,
    recent: HistoryList,
}

fn live(inner: &QueueInner, recent: HistoryList, asked: &Asked) -> Live {
    let mut found = Live {
        working: Vec::new(),
        working_matched: 0,
        ended: ended_queue_jobs(inner),
        recent,
    };
    for row in &inner.jobs {
        let view = row.view(&inner.globals);
        let Place::Working(status) = place_of_view(&view) else {
            continue;
        };
        if view.job().protocol != Protocol::Nzb || !asked.takes(view.job(), status) {
            continue;
        }
        if found.working_matched >= asked.start && found.working.len() < asked.limit {
            found.working.push(view.list_info());
        }
        found.working_matched += 1;
    }
    found
}

// The kept part of the list, and what the queue's part needs of the database.
struct Kept {
    unkept: Vec<JobInfo>,
    unkept_matched: usize,
    rows: Vec<JobHistoryRow>,
    matched: usize,
    states: HashMap<u64, NzbgetHistoryState>,
    bounds: HashMap<u64, Vec<(String, i64, i64)>>,
    // Every row this facade shows, whatever was asked.
    shown: u32,
}

fn kept(db: &Database, asked: &Asked, live: &Live) -> Result<Kept, StateError> {
    let Live {
        working,
        working_matched,
        ended,
        recent,
    } = live;
    let mut seen = HashSet::new();
    // Bounded: the pipeline holds a fixed number of ended jobs at most.
    let ended: Vec<_> = ended
        .iter()
        .chain(recent.iter())
        .filter(|job| job.protocol == Protocol::Nzb && seen.insert(job.job_id))
        .collect();
    let ended_ids: Vec<_> = ended.iter().map(|job| job.job_id.0).collect();
    let with_row: HashSet<_> = if ended_ids.is_empty() {
        HashSet::new()
    } else {
        db.job_history_ids_among(&ended_ids)?.into_iter().collect()
    };
    let unkept: Vec<_> = ended
        .into_iter()
        .filter(|job| {
            !with_row.contains(&job.job_id.0)
                && matches!(place_of_job(job), Place::Ended(status) if asked.takes(job, status))
        })
        .collect();
    let unkept_matched = unkept.len();
    let not_kept = unkept.iter().map(|job| job.job_id.0).collect::<Vec<_>>();
    let unkept: Vec<_> = unkept
        .into_iter()
        .skip(asked.start.saturating_sub(*working_matched))
        .take(asked.limit - working.len())
        .cloned()
        .collect();
    let room = asked.limit - working.len() - unkept.len();
    let before = working_matched + unkept_matched;
    let (rows, matched) = match asked.kept() {
        Some(filter) => {
            // A row written since the check above is one of those jobs.
            let filter = HistoryFilter {
                item_ids_not_in: (!not_kept.is_empty()).then_some(not_kept),
                ..filter
            };
            let matched = db.count_job_history(&filter)?;
            let rows = if room == 0 {
                Vec::new()
            } else {
                db.list_job_history(&HistoryFilter {
                    attributes: true,
                    limit: Some(u32::try_from(room).unwrap_or(u32::MAX)),
                    offset: Some(
                        u32::try_from(asked.start.saturating_sub(before)).unwrap_or(u32::MAX),
                    ),
                    ..filter
                })?
            };
            (rows, matched as usize)
        }
        None => (Vec::new(), 0),
    };
    let row_ids: Vec<_> = rows.iter().map(|row| row.job_id).collect();
    let states = if row_ids.is_empty() {
        HashMap::new()
    } else {
        db.nzbget_history_states(&row_ids)?
    };
    let page: Vec<_> = working
        .iter()
        .map(|job| job.job_id.0)
        .chain(unkept.iter().map(|job| job.job_id.0))
        .chain(row_ids)
        .collect();
    let bounds = if page.is_empty() {
        HashMap::new()
    } else {
        db.get_job_event_stage_bounds(&page, HISTORY_STAGE_KINDS)?
    };
    let shown = count_shown(db)?;
    Ok(Kept {
        unkept,
        unkept_matched,
        rows,
        matched,
        states,
        bounds,
        shown,
    })
}

fn count_shown(db: &Database) -> Result<u32, StateError> {
    db.count_job_history(&shown_rows(&[
        HistoryStatus::Complete,
        HistoryStatus::Partial,
        HistoryStatus::Failed,
    ]))
}

// A number that changes when the list may have. Weaver keeps no count of
// history edits, so it is drawn from what does change with them: the queue's
// revision, the rows shown, this facade's own edits, and when it started.
fn stamp(ctx: &SabnzbdFacadeContext, revision: u64, shown: u32) -> u64 {
    let mut hasher = DefaultHasher::new();
    revision.hash(&mut hasher);
    shown.hash(&mut hasher);
    ctx.history_edits.load(Ordering::Relaxed).hash(&mut hasher);
    ctx.started_secs.hash(&mut hasher);
    // Never 0, which a client that has no number yet sends.
    (hasher.finish() & MAX_EXACT).max(1)
}

struct Slot<'a> {
    id: JobId,
    name: &'a str,
    metadata: &'a [(String, String)],
    category: Option<&'a str>,
    status: Past,
    storage: &'a str,
    fail_message: String,
    bytes: u64,
    downloaded: u64,
    completed: i64,
    added: i64,
    // The job is still in the queue's hands.
    working: bool,
}

impl Slot<'_> {
    fn into_value(self, bounds: &HashMap<u64, Vec<(String, i64, i64)>>) -> Value {
        let timings = history_timings(bounds.get(&self.id.0));
        let name = shown_name(self.name, self.metadata);
        let category = reported_category(self.category, self.metadata);
        json!({
            "completed": self.completed,
            "nzb_name": format!("{name}.nzb"),
            "name": name,
            "category": if category.is_empty() { "*" } else { category.as_str() },
            "pp": "D",
            "script": "None",
            "report": "",
            "url": "",
            "status": self.status.word(),
            "nzo_id": ids::show(self.id),
            "storage": self.storage,
            "path": self.storage,
            "script_line": "",
            "download_time": timings.download_sec,
            "postproc_time": if self.working { 0 } else { timings.post_total_sec },
            "stage_log": [],
            "downloaded": self.downloaded,
            "fail_message": self.fail_message,
            "url_info": "",
            "bytes": self.bytes,
            "size": to_units(self.bytes, "B"),
            "duplicate_key": "",
            "md5sum": "",
            "password": "",
            "action_line": "",
            "loaded": self.working,
            "retry": self.status == Past::Failed,
            "archive": false,
            "time_added": self.added,
        })
    }
}

// The slot of a job of the queue: being worked on, or ended with no kept row.
fn live_slot(job: &JobInfo, now: i64) -> Option<Slot<'_>> {
    let (status, working) = match place_of_job(job) {
        Place::Working(status) => (status, true),
        Place::Ended(status) => (status, false),
        Place::Queue(_) => return None,
    };
    let kind = failure_kind_for(
        status == Past::Failed,
        implied_failure_kind(job),
        job.error.as_deref(),
        job.health,
    );
    Some(Slot {
        id: job.job_id,
        name: &job.name,
        metadata: &job.metadata,
        category: job.category.as_deref(),
        status,
        // Nothing is there to import before the job is delivered.
        storage: match &job.output_dir {
            Some(folder) if !working => folder,
            _ => "",
        },
        fail_message: kind
            .map_or_else(String::new, |kind| fail_message(kind, job.error.as_deref())),
        bytes: job.total_bytes,
        downloaded: job.downloaded_bytes,
        completed: now,
        added: (job.created_at_epoch_ms / 1000.0) as i64,
        working,
    })
}

fn kept_slot<'a>(row: &'a JobHistoryRow, state: Option<&NzbgetHistoryState>) -> Option<Slot<'a>> {
    let status = Past::of_ended(HistoryStatus::parse(&row.status)?)?;
    let kind = failure_kind_for(
        status == Past::Failed,
        state.and_then(|state| state.failure_kind),
        row.error_message.as_deref(),
        row.health,
    );
    Some(Slot {
        id: JobId(row.job_id),
        name: &row.name,
        metadata: &row.metadata,
        category: row.category.as_deref(),
        status,
        storage: row.output_dir.as_deref().unwrap_or_default(),
        fail_message: kind.map_or_else(String::new, |kind| {
            fail_message(kind, row.error_message.as_deref())
        }),
        bytes: row.total_bytes,
        downloaded: row.downloaded_bytes,
        completed: row.completed_at,
        added: row.created_at,
        working: false,
    })
}

pub(super) async fn list(
    ctx: &SabnzbdFacadeContext,
    params: &Params,
) -> Result<Response, ApiError> {
    // Read before the list, so a change made meanwhile is seen as one next.
    let revision = ctx.queue.queue_revision();
    let last = params.number("last_history_update");
    if last != 0 {
        let shown = ctx.read_history(count_shown).await?;
        if u64::try_from(last) == Ok(stamp(ctx, revision, shown)) {
            return Ok(reply::data(json!({ "history": false })));
        }
    }
    let asked = Asked::of(ctx, params).await;
    // The archived rows alone cannot be asked for, so that list is empty.
    let archive = params.flag("archive");
    let found = if archive {
        None
    } else {
        let live = ctx
            .queue
            .read_queue(|inner| live(inner, ctx.queue.history_rows(), &asked));
        let found = ctx
            .read_history(move |db| kept(db, &asked, &live).map(|kept| (live, kept)))
            .await?;
        Some(found)
    };
    let now = i64::try_from(now_secs()).unwrap_or(i64::MAX);
    let (slots, working_matched, matched, shown) = match found {
        Some((live, kept)) => {
            let slots: Vec<_> = live
                .working
                .iter()
                .chain(&kept.unkept)
                .filter_map(|job| live_slot(job, now))
                .chain(
                    kept.rows
                        .iter()
                        .filter_map(|row| kept_slot(row, kept.states.get(&row.job_id))),
                )
                .map(|slot| slot.into_value(&kept.bounds))
                .collect();
            let matched = live.working_matched + kept.unkept_matched + kept.matched;
            (slots, live.working_matched, matched, kept.shown)
        }
        None => (Vec::new(), 0, 0, ctx.read_history(count_shown).await?),
    };
    // Weaver keeps no sum of bytes by day, week or month under this list.
    Ok(reply::data(json!({
        "history": {
            "total_size": to_units(0, ""),
            "month_size": to_units(0, ""),
            "week_size": to_units(0, ""),
            "day_size": to_units(0, ""),
            "slots": slots,
            "ppslots": working_matched,
            "noofslots": matched,
            "last_history_update": stamp(ctx, revision, shown),
            "version": ctx.api.version(),
        }
    })))
}
