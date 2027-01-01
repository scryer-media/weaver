// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_core::history::queries::{HistoryQueries, SentFileAt, SentFiles};
use weaver_server_core::jobs::duplicate_persistence::JobsDuplicatePersistenceAdmitDuplicateSubmissionQueries;
use weaver_server_core::jobs::share_send::OutputShare;
use weaver_server_core::shares::DEFAULT_SMB_PORT;

use crate::jobs::paging::{PageRead, PageWants, read_row};
use crate::jobs::types::{
    JobOutputResult, QueuePage, QueueSnapshot, queue_item_from_job, queue_summary,
};
use graphql_turbo::{Context, Object, Result};
use weaver_server_api_core::auth::{ReadGuard, graphql_error};
use weaver_server_api_core::observability::{
    request_read, spawn_blocking_with, state_error, unanswered_error, with_timed_config_read,
};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_types::jobs::types::{
    CompletedFile, CompletedFilesPage, DuplicateIdentitySnapshotInfo, DuplicateSummaryInfo,
    GlobalQueueState, Job, JobOutcome, JobOutputFile, JobOutputSource, JobStatusGql,
    OutputFilesCursor, PreparedQueueFilter, QueueFilterInput, QueueItem, QueuePageInput,
    QueueSummary, decode_offset_cursor, decode_output_files_cursor, encode_output_files_cursor,
    load_duplicate_summaries_chunked, metrics_from_snapshot,
};
use weaver_server_api_types::resolve::queue::global_queue_state;
use weaver_server_core::settings::SharedConfig;
use weaver_server_core::{Database, SchedulerHandle};
use weaver_server_disk::store::{Cause, Disk, Location};

// The most rows `queueItems` and `jobs` return when the caller names a size.
const QUEUE_LIST_MAX_FIRST: usize = 10_000;

#[derive(Default)]
pub struct JobsQuery;

#[Object]
impl JobsQuery {
    /// A report on a queued or finished job's NZB and how the job went, with
    /// every name, path, host and password left out so it can be shared.
    #[graphql(guard = "ReadGuard")]
    async fn job_support_report(
        &self,
        ctx: &Context<'_>,
        job_id: u64,
    ) -> Result<crate::jobs::support_report::SupportReport> {
        crate::jobs::support_report::resolve_job_support_report(ctx, job_id).await
    }

    /// Public queue facade for active or in-flight items.
    #[graphql(guard = "ReadGuard")]
    async fn queue_items(
        &self,
        ctx: &Context<'_>,
        filter: Option<QueueFilterInput>,
        first: Option<u32>,
        after: Option<String>,
    ) -> Result<Vec<QueueItem>> {
        let offset = decode_offset_cursor(after.as_deref())
            .map_err(|refused| graphql_error(RefusalCode::CursorInvalid, refused.to_string()))?;
        // A caller that names no size gets every matching row, as it always
        // has; one that does is held to the largest page.
        let limit = first.map_or(usize::MAX, |first| {
            (first as usize).min(QUEUE_LIST_MAX_FIRST)
        });
        let prepared_filter = PreparedQueueFilter::new(filter.as_ref());

        let mut items: Vec<QueueItem> = crate::jobs::paging::read_listing(
            ctx.data::<weaver_server_core::SharedPipelineState>()?,
            prepared_filter.as_ref(),
            offset,
            limit,
        )
        .iter()
        .map(queue_item_from_job)
        .collect();
        if QueueItemField::DiskWrite.asked(&ctx.look_ahead()) {
            crate::jobs::types::attach_disk_writes(
                ctx.data::<weaver_server_core::SharedPipelineState>()?,
                &mut items,
            );
        }
        if QueueItemField::DuplicateSummary.asked(&ctx.look_ahead()) {
            attach_duplicate_summaries(ctx.data::<Database>()?.clone(), &mut items).await?;
        }
        if QueueItemField::Torrent.asked(&ctx.look_ahead()) {
            weaver_server_api_types::resolve::torrents::QueueTorrentRows::share(&mut items);
        }
        Ok(items)
    }
    /// Server-paginated queue rows for the interactive queue table.
    #[graphql(guard = "ReadGuard")]
    async fn queue_page(&self, ctx: &Context<'_>, input: QueuePageInput) -> Result<QueuePage> {
        let mut page = build_queue_page(
            ctx.data::<SchedulerHandle>()?,
            ctx.data::<weaver_server_core::SharedPipelineState>()?,
            ctx.data::<crate::jobs::replay::QueueEventReplay>()?,
            ctx.data::<Database>()?.clone(),
            &input,
            page_wants(ctx),
            &mut DuplicateSummaryCache::default(),
        )
        .await?;
        if items_ask(ctx, QueueItemField::Torrent) {
            weaver_server_api_types::resolve::torrents::QueueTorrentRows::share(&mut page.items);
        }
        Ok(page)
    }
    /// Public queue facade for one active item.
    #[graphql(guard = "ReadGuard")]
    async fn queue_item(&self, ctx: &Context<'_>, id: u64) -> Result<Option<QueueItem>> {
        let state = ctx.data::<weaver_server_core::SharedPipelineState>()?;
        let Some(info) = read_row(state, weaver_server_core::jobs::ids::JobId(id)) else {
            return Ok(None);
        };
        let mut item = queue_item_from_job(&info);
        attach_duplicate_summaries(
            ctx.data::<Database>()?.clone(),
            std::slice::from_mut(&mut item),
        )
        .await?;
        Ok(Some(item))
    }
    /// Summary of the active queue and live throughput.
    #[graphql(guard = "ReadGuard")]
    async fn queue_summary(&self, ctx: &Context<'_>) -> Result<QueueSummary> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let state = ctx.data::<weaver_server_core::SharedPipelineState>()?;
        Ok(weaver_server_api_shared::queue::summary(
            state,
            &handle.get_metrics(),
        ))
    }
    /// Atomic queue bootstrap snapshot for initial page load and reconnect polling.
    #[graphql(guard = "ReadGuard")]
    async fn queue_snapshot(
        &self,
        ctx: &Context<'_>,
        filter: Option<QueueFilterInput>,
    ) -> Result<QueueSnapshot> {
        let handle = ctx.data::<SchedulerHandle>()?.clone();
        let config = ctx.data::<SharedConfig>()?;
        let replay = ctx.data::<crate::jobs::replay::QueueEventReplay>()?.clone();
        let prepared_filter = PreparedQueueFilter::new(filter.as_ref());

        let mut items: Vec<QueueItem> = crate::jobs::paging::read_listing(
            ctx.data::<weaver_server_core::SharedPipelineState>()?,
            prepared_filter.as_ref(),
            0,
            usize::MAX,
        )
        .iter()
        .map(queue_item_from_job)
        .collect();
        if items_ask(ctx, QueueItemField::DiskWrite) {
            crate::jobs::types::attach_disk_writes(
                ctx.data::<weaver_server_core::SharedPipelineState>()?,
                &mut items,
            );
        }
        if items_ask(ctx, QueueItemField::DuplicateSummary) {
            attach_duplicate_summaries(ctx.data::<Database>()?.clone(), &mut items).await?;
        }
        if items_ask(ctx, QueueItemField::Torrent) {
            weaver_server_api_types::resolve::torrents::QueueTorrentRows::share(&mut items);
        }
        let metrics = handle.get_metrics();
        let latest_cursor = replay.latest_cursor().await;
        let max_download_speed = with_timed_config_read(
            config,
            "jobs.query.queue_snapshot.max_download_speed",
            |cfg| cfg.bandwidth.download_bps,
        )
        .await;

        Ok(QueueSnapshot {
            summary: queue_summary(&items, &metrics),
            metrics: metrics_from_snapshot(&metrics),
            global_state: global_queue_state(
                &handle.state().holds(),
                &handle.get_download_block(),
                max_download_speed,
            ),
            items,
            latest_cursor,
            generated_at: chrono::Utc::now(),
        })
    }
    /// Current global queue state facade.
    #[graphql(guard = "ReadGuard")]
    async fn global_queue_state(&self, ctx: &Context<'_>) -> Result<GlobalQueueState> {
        let handle = ctx.data::<SchedulerHandle>()?;
        let config = ctx.data::<SharedConfig>()?;
        let max_download_speed = with_timed_config_read(
            config,
            "jobs.query.global_queue_state.max_download_speed",
            |cfg| cfg.bandwidth.download_bps,
        )
        .await;
        Ok(global_queue_state(
            &handle.state().holds(),
            &handle.get_download_block(),
            max_download_speed,
        ))
    }
    /// Compatibility cursor for the live-only `queueEvents` stream.
    #[graphql(guard = "ReadGuard")]
    async fn latest_queue_cursor(&self, ctx: &Context<'_>) -> Result<String> {
        let replay = ctx.data::<crate::jobs::replay::QueueEventReplay>()?.clone();
        Ok(replay.latest_cursor().await)
    }
    /// List jobs, optionally filtered by status, category, or metadata key.
    /// Supports pagination via `limit` and `offset`.
    #[graphql(guard = "ReadGuard")]
    // Each GraphQL argument is a resolver parameter.
    #[allow(clippy::too_many_arguments)]
    async fn jobs(
        &self,
        ctx: &Context<'_>,
        status: Option<Vec<JobStatusGql>>,
        category: Option<String>,
        has_metadata_key: Option<String>,
        tag: Option<String>,
        limit: Option<u32>,
        offset: Option<u32>,
    ) -> Result<Vec<Job>> {
        let state = ctx.data::<weaver_server_core::SharedPipelineState>()?;
        let filter = JobFilter {
            status,
            category,
            has_metadata_key,
            tag: JobFilter::tag(ctx, tag).await?,
        };
        let offset = offset.unwrap_or(0) as usize;
        let limit = limit.map_or(usize::MAX, |limit| {
            (limit as usize).min(QUEUE_LIST_MAX_FIRST)
        });
        let history = state.history_rows();
        // Only the jobs on the page are copied; the rest are matched in place.
        let (mut infos, queued_matches) = state.read_queue(|inner| {
            let mut infos = Vec::new();
            let mut matched = 0usize;
            for row in &inner.jobs {
                let view = row.view(&inner.globals);
                if !filter.matches(view.status(), view.job()) {
                    continue;
                }
                if matched >= offset && infos.len() < limit {
                    infos.push(row.info(&inner.globals));
                }
                matched += 1;
            }
            (infos, matched)
        });
        let room = limit - infos.len();
        infos.extend(
            history
                .iter()
                .filter(|info| filter.matches(&info.status, info))
                .skip(offset.saturating_sub(queued_matches))
                .take(room)
                .cloned(),
        );
        Ok(infos.iter().map(Job::from).collect())
    }
    /// Count jobs matching the given filters (same filters as `jobs`).
    #[graphql(guard = "ReadGuard")]
    async fn job_count(
        &self,
        ctx: &Context<'_>,
        status: Option<Vec<JobStatusGql>>,
        category: Option<String>,
        has_metadata_key: Option<String>,
        tag: Option<String>,
    ) -> Result<u32> {
        let state = ctx.data::<weaver_server_core::SharedPipelineState>()?;
        let filter = JobFilter {
            status,
            category,
            has_metadata_key,
            tag: JobFilter::tag(ctx, tag).await?,
        };
        let history = state.history_rows();
        let count = state.read_queue(|inner| {
            inner
                .jobs
                .iter()
                .filter(|row| {
                    let view = row.view(&inner.globals);
                    filter.matches(view.status(), view.job())
                })
                .count()
        }) + history
            .iter()
            .filter(|info| filter.matches(&info.status, info))
            .count();
        Ok(count as u32)
    }
    /// Get a specific job by ID.
    #[graphql(guard = "ReadGuard")]
    async fn job(&self, ctx: &Context<'_>, id: u64) -> Result<Option<Job>> {
        let handle = ctx.data::<SchedulerHandle>()?;
        match handle.get_job(weaver_server_core::jobs::ids::JobId(id)) {
            Ok(info) => Ok(Some(Job::from(&info))),
            Err(weaver_server_core::SchedulerError::JobNotFound(_)) => Ok(None),
            Err(e) => Err(weaver_server_api_core::observability::scheduler_error(e)),
        }
    }
    /// Durable duplicate identity and semantic candidate state for a queue,
    /// history, or job-detail item. Parked source material is never exposed.
    #[graphql(guard = "ReadGuard")]
    async fn duplicate_snapshot(
        &self,
        ctx: &Context<'_>,
        id: u64,
    ) -> Result<Option<DuplicateIdentitySnapshotInfo>> {
        let db = ctx.data::<Database>()?.clone();
        let snapshot = spawn_blocking_with(
            move || db.duplicate_snapshot(weaver_server_core::jobs::ids::JobId(id)),
            state_error,
        )
        .await?;
        let Some(snapshot) = snapshot else {
            return Ok(None);
        };

        let db = ctx.data::<Database>()?.clone();
        let semantic = spawn_blocking_with(
            move || db.semantic_candidate_snapshot(weaver_server_core::jobs::ids::JobId(id)),
            state_error,
        )
        .await?;
        Ok(Some(DuplicateIdentitySnapshotInfo::from_parts(
            &snapshot,
            semantic.as_ref(),
        )))
    }
    /// List one page of the files in a job's output directory, in file name
    /// order, with the totals of all of them. A job sent to an SMB share
    /// lists what it put there, in path order, and `outputDir` is its folder
    /// on the share, as `//host/share/path`. Once the entry was archived,
    /// the list is the record kept of its files and `archived` is true.
    #[graphql(guard = "ReadGuard")]
    async fn job_output_files(
        &self,
        ctx: &Context<'_>,
        job_id: u64,
        #[graphql(desc = "Files per page: 100 when absent, at most 1000.")] first: Option<u32>,
        #[graphql(desc = "The `nextCursor` of the page before.")] after: Option<String>,
    ) -> Result<Option<JobOutputResult>> {
        let cursor = decode_output_files_cursor(after.as_deref())
            .map_err(|refused| graphql_error(RefusalCode::CursorInvalid, refused.to_string()))?;
        let offset = cursor.offset;
        let limit = first
            .unwrap_or(JOB_OUTPUT_FILES_DEFAULT_FIRST)
            .min(JOB_OUTPUT_FILES_MAX_FIRST) as usize;
        let id = weaver_server_core::jobs::ids::JobId(job_id);
        // A job in the queue lists its live directory; a finished one reads
        // what its history entry says of its files. A torrent lists its own
        // files in either: its folder may hold others' too.
        let state = ctx.data::<weaver_server_core::SharedPipelineState>()?;
        let output_dir = if let Some(info) = read_row(state, id) {
            if info.protocol == weaver_server_core::Protocol::Torrent {
                return live_torrent_output_files(ctx, id, &cursor, limit).await;
            }
            info.output_dir
        } else {
            let db = ctx.data::<Database>()?.clone();
            let entry = spawn_blocking_with(
                move || {
                    db.list_job_history_file_states(&[id])
                        .map(|mut states| states.remove(&id))
                },
                state_error,
            )
            .await?;
            match entry {
                Some(entry) if entry.archived_at.is_some() => {
                    let on_share = entry.output_share.is_some();
                    let Some(output_dir) = entry
                        .output_share
                        .as_ref()
                        .map(share_location)
                        .or(entry.output_dir)
                    else {
                        return Ok(None);
                    };
                    let total_count = entry.archived_file_count.unwrap_or(0);
                    // The record keeps at most a capped number of files while
                    // the totals count them all: more remain only if the
                    // record holds the next one.
                    let mut next_cursor = next_output_cursor(offset, limit, total_count);
                    if next_cursor.is_some() {
                        let db = ctx.data::<Database>()?.clone();
                        let next = offset.saturating_add(limit) as u64;
                        let kept = spawn_blocking_with(
                            move || db.has_archived_history_file(job_id, next),
                            state_error,
                        )
                        .await?;
                        if !kept {
                            next_cursor = None;
                        }
                    }
                    return Ok(Some(JobOutputResult {
                        output_dir,
                        total_bytes: entry.archived_file_bytes.unwrap_or(0),
                        total_count,
                        archived: true,
                        on_share,
                        next_cursor,
                        source: JobOutputSource::Archived {
                            job_id,
                            offset: offset as u64,
                            limit,
                        },
                    }));
                }
                Some(entry) if entry.protocol == weaver_server_core::Protocol::Torrent => {
                    return history_torrent_output_files(ctx, job_id, &cursor, limit).await;
                }
                Some(entry) => {
                    if let Some(share) = &entry.output_share
                        && let Some(page) =
                            sent_output_files(ctx, job_id, share, &cursor, limit).await?
                    {
                        return Ok(Some(page));
                    }
                    entry.output_dir
                }
                // Not yet written to history: what the pipeline holds.
                None => match ctx.data::<SchedulerHandle>()?.get_job(id) {
                    Ok(info) if info.protocol == weaver_server_core::Protocol::Torrent => {
                        return live_torrent_output_files(ctx, id, &cursor, limit).await;
                    }
                    Ok(info) => info.output_dir,
                    Err(weaver_server_core::SchedulerError::JobNotFound(_)) => None,
                    Err(e) => {
                        return Err(weaver_server_api_core::observability::scheduler_error(e));
                    }
                },
            }
        };
        let Some(output_dir) = output_dir else {
            return Ok(None);
        };

        let dir_path = Location::from_text(&output_dir);
        let result = request_read(ctx, dir_path.clone(), move || {
            list_output_files(&dir_path, &cursor, limit)
        })
        .await??;
        Ok(Some(result))
    }
    /// One page of the files a finished job delivered whole, in path order:
    /// every file in its output folder except those it left damaged,
    /// unrepaired, withheld or unchecked. A complete job lists every file,
    /// a partial one the files it delivered whole, a failed one none. A
    /// torrent lists, from its own file list, the files it wanted and has
    /// whole and what its unpacking placed beside them, under the folder its
    /// files are in, in the order the torrent lists them; its cursor is a
    /// place in that list. A job sent to an SMB share lists what it put
    /// there, under its folder on the share, by the rules for its outcome.
    /// Null while the job has not finished or is not known, for a partial
    /// job whose history does not record which files it left not whole, and
    /// for a torrent whose history does not record its files. Once the entry
    /// was archived, or its folder on this machine is gone, the page is
    /// empty.
    #[graphql(guard = "ReadGuard")]
    async fn completed_files(
        &self,
        ctx: &Context<'_>,
        job_id: u64,
        #[graphql(desc = "Files per page: 1000 when absent, at most 5000.")] first: Option<u32>,
        #[graphql(desc = "The `nextCursor` of the page before.")] after: Option<String>,
    ) -> Result<Option<CompletedFilesPage>> {
        let limit = first
            .unwrap_or(COMPLETED_FILES_DEFAULT_FIRST)
            .min(COMPLETED_FILES_MAX_FIRST) as usize;
        let id = weaver_server_core::jobs::ids::JobId(job_id);
        let state = ctx.data::<weaver_server_core::SharedPipelineState>()?;
        // An NZB job still in the queue has finished nothing; a torrent
        // still there has once it completes.
        if let Some(info) = read_row(state, id) {
            if info.protocol != weaver_server_core::Protocol::Torrent {
                return Ok(None);
            }
            return live_torrent_completed_files(ctx, id, after.as_deref(), limit).await;
        }
        let db = ctx.data::<Database>()?.clone();
        let Some(entry) =
            spawn_blocking_with(move || db.job_history_output(job_id), state_error).await?
        else {
            return Ok(None);
        };
        let outcome = JobOutcome::of_history(entry.status);
        let Some(output_dir) = entry.output_dir else {
            return Ok(None);
        };
        if outcome == JobOutcome::Failed || entry.archived_at.is_some() {
            return Ok(Some(CompletedFilesPage {
                output_dir,
                outcome,
                files: Vec::new(),
                next_cursor: None,
            }));
        }
        if entry.protocol == weaver_server_core::Protocol::Torrent {
            let db = ctx.data::<Database>()?.clone();
            return history_torrent_completed_files(
                ctx,
                db,
                job_id,
                outcome,
                after.as_deref(),
                limit,
            )
            .await;
        }
        // A partial job archived without the list, or before it was kept,
        // cannot tell its whole files from the rest.
        if outcome == JobOutcome::Partial {
            let db = ctx.data::<Database>()?.clone();
            let recorded = spawn_blocking_with(
                move || db.history_incomplete_files_recorded(job_id),
                state_error,
            )
            .await?;
            if !recorded {
                return Ok(None);
            }
        }
        if let Some(share) = &entry.output_share {
            let db = ctx.data::<Database>()?.clone();
            let listed = spawn_blocking_with(
                move || db.list_sent_files(job_id, SentFiles::All, 0, 1),
                state_error,
            )
            .await?;
            // One sent before its files were listed is read as a job whose
            // files stayed here.
            if !listed.is_empty() {
                let from = completed_from(after.as_deref())?;
                let db = ctx.data::<Database>()?.clone();
                let rows = spawn_blocking_with(
                    move || {
                        db.list_sent_files(job_id, SentFiles::Whole, from, limit.saturating_add(1))
                    },
                    state_error,
                )
                .await?;
                return Ok(Some(sent_completed_files(share, outcome, rows, limit)));
            }
        }
        let db = ctx.data::<Database>()?.clone();
        let root = Location::from_text(&output_dir);
        let page = request_read(ctx, root.clone(), move || {
            weaver_server_core::history::completed_files::completed_files_page(
                &root,
                after.as_deref(),
                limit,
                |batch| {
                    db.incomplete_history_files_among(job_id, batch)
                        .map_err(std::io::Error::other)
                },
            )
        })
        .await?
        .map_err(|e| {
            graphql_error(
                RefusalCode::Internal,
                format!("failed to read directory: {e}"),
            )
        })?;
        let next_cursor = page
            .more
            .then(|| page.files.last().map(|file| file.rel_path.clone()))
            .flatten();
        let root = Location::from_text(&output_dir);
        let files = page
            .files
            .into_iter()
            .map(|file| completed_file(&root, file.rel_path, file.size_bytes))
            .collect();
        Ok(Some(CompletedFilesPage {
            output_dir,
            outcome,
            files,
            next_cursor,
        }))
    }
}

// Where a page of completed files starts in the kept list of a torrent's files,
// or of a sent job's: the list has a fixed order, and its cursor is the place
// in it of the last file of the page before.
fn completed_from(after: Option<&str>) -> Result<u64> {
    match after {
        None => Ok(0),
        Some(text) => text
            .parse::<u64>()
            .map(|at| at.saturating_add(1))
            .map_err(|_| {
                graphql_error(
                    RefusalCode::InvalidInput,
                    "after is not a cursor of this job's files",
                )
            }),
    }
}

// Where on a share a job's files are, as one path: the server with its port
// where that is not the usual one, the share, and the job's folder.
fn share_location(share: &OutputShare) -> String {
    let host = match share.port {
        Some(port) if port != DEFAULT_SMB_PORT => {
            if share.host.contains(':') {
                format!("[{}]:{port}", share.host)
            } else {
                format!("{}:{port}", share.host)
            }
        }
        Some(_) | None => share.host.clone(),
    };
    let mut location = format!("//{host}/{}", share.share);
    if !share.path.is_empty() {
        location.push('/');
        location.push_str(&share.path);
    }
    location
}

// The last part of a "/"-separated path.
fn last_name(rel: &str) -> String {
    rel.rsplit('/').next().unwrap_or_default().to_owned()
}

// The page of what a job put on its share, without a look at the share: `None`
// when nothing is listed for the job.
async fn sent_output_files(
    ctx: &Context<'_>,
    job_id: u64,
    share: &OutputShare,
    cursor: &OutputFilesCursor,
    limit: usize,
) -> Result<Option<JobOutputResult>> {
    let db = ctx.data::<Database>()?.clone();
    let Some(totals) =
        spawn_blocking_with(move || db.sent_file_totals(job_id), state_error).await?
    else {
        return Ok(None);
    };
    if cursor.after.is_some() {
        return Err(graphql_error(
            RefusalCode::CursorInvalid,
            "cursor is not a place in this job's list; list it again from the start",
        ));
    }
    Ok(Some(JobOutputResult {
        output_dir: share_location(share),
        total_bytes: totals.bytes,
        total_count: totals.count,
        archived: false,
        on_share: true,
        next_cursor: next_output_cursor(cursor.offset, limit, totals.count),
        source: JobOutputSource::Sent {
            job_id,
            offset: cursor.offset as u64,
            limit,
        },
    }))
}

// The page of a sent job's whole files. One row past the page says that
// another follows it.
fn sent_completed_files(
    share: &OutputShare,
    outcome: JobOutcome,
    mut rows: Vec<SentFileAt>,
    limit: usize,
) -> CompletedFilesPage {
    let output_dir = share_location(share);
    let more = rows.len() > limit;
    rows.truncate(limit);
    let next_cursor = more
        .then(|| rows.last().map(|row| row.at.to_string()))
        .flatten();
    let files = rows
        .into_iter()
        .map(|SentFileAt { file, .. }| CompletedFile {
            name: last_name(&file.rel_path),
            path: format!("{output_dir}/{}", file.rel_path),
            relative_path: file.rel_path,
            size_bytes: file.size_bytes,
        })
        .collect();
    CompletedFilesPage {
        output_dir,
        outcome,
        files,
        next_cursor,
    }
}

// The place of `rel`, a path a record keeps, under `root`. Joined a part at
// a time, so the path is written as the host writes one.
fn under(root: &Location, rel: &str) -> Location {
    rel.split('/').fold(root.clone(), |at, part| at.join(part))
}

// One completed file, at `rel` under `root`.
fn completed_file(root: &Location, rel: String, size_bytes: u64) -> CompletedFile {
    let path = under(root, &rel);
    CompletedFile {
        name: path
            .file_name()
            .map_or_default(|name| name.to_string_lossy().into_owned()),
        path: path.to_string(),
        relative_path: rel,
        size_bytes,
    }
}

// A torrent in the queue's completed files, from its own file list: null
// until it has completed and is done unpacking, and while it is leaving for
// history.
async fn live_torrent_completed_files(
    ctx: &Context<'_>,
    id: weaver_server_core::jobs::ids::JobId,
    after: Option<&str>,
    limit: usize,
) -> Result<Option<CompletedFilesPage>> {
    let from = completed_from(after)?;
    let Some(service) = ctx.data_opt::<weaver_server_core::torrents::service::TorrentService>()
    else {
        return Ok(None);
    };
    let page = match service.completed_files(id, from, limit).await {
        Ok(Some(page)) => page,
        Ok(None) | Err(weaver_server_core::torrents::service::ActionError::NotFound(_)) => {
            return Ok(None);
        }
        Err(weaver_server_core::torrents::service::ActionError::Unanswered(unanswered)) => {
            return Err(unanswered_error(unanswered));
        }
        Err(error) => return Err(graphql_error(RefusalCode::Internal, error.to_string())),
    };
    let root = Location::from_text(&page.root.to_string_lossy());
    let files = page
        .files
        .into_iter()
        .map(|(_, rel, size)| completed_file(&root, rel, size))
        .collect();
    Ok(Some(CompletedFilesPage {
        output_dir: root.to_string(),
        outcome: JobOutcome::Complete,
        files,
        next_cursor: page.next.map(|at| at.to_string()),
    }))
}

// A torrent's completed files from its history entry's list, each looked at
// on disk off the runtime and left out once it is gone: null when the entry
// came without the list.
async fn history_torrent_completed_files(
    ctx: &Context<'_>,
    db: Database,
    job_id: u64,
    outcome: JobOutcome,
    after: Option<&str>,
    limit: usize,
) -> Result<Option<CompletedFilesPage>> {
    let from = completed_from(after)?;
    let Some(listed) = spawn_blocking_with(
        move || db.history_completed_files_page(job_id, from, limit.saturating_add(1)),
        state_error,
    )
    .await?
    else {
        return Ok(None);
    };
    let mut rows = listed.files;
    let more = rows.len() > limit;
    rows.truncate(limit);
    let next_cursor = more
        .then(|| rows.last().map(|(at, _)| at.to_string()))
        .flatten();
    let root = Location::from_text(&listed.root);
    let disk = Disk::local();
    let files = request_read(ctx, root.clone(), move || {
        rows.into_iter()
            .filter_map(|(_, rel)| {
                let stat = disk.stat_entry_blocking(&root.join(&rel)).ok()?;
                stat.is_plain_file()
                    .then(|| completed_file(&root, rel, stat.len))
            })
            .collect()
    })
    .await?;
    Ok(Some(CompletedFilesPage {
        output_dir: listed.root,
        outcome,
        files,
        next_cursor,
    }))
}

// Where a page of a torrent's output files starts, by its place in the
// torrent's own list. A cursor that names a file on disk is none of these.
fn torrent_output_from(cursor: &OutputFilesCursor) -> Result<u64> {
    if cursor.after.is_some() {
        return Err(graphql_error(
            RefusalCode::CursorInvalid,
            "cursor is not a place in this torrent's list; list it again from the start",
        ));
    }
    Ok(cursor.offset as u64)
}

// The page of a torrent's output files that ends at place `last`, when
// another follows it.
fn torrent_output_page(
    root: &Location,
    files: Vec<(String, u64)>,
    (total_count, total_bytes): (u64, u64),
    last: Option<u64>,
) -> JobOutputResult {
    let files = files
        .into_iter()
        .map(|(rel, size_bytes)| {
            let file = completed_file(root, rel, size_bytes);
            JobOutputFile {
                name: file.name,
                path: file.path,
                size_bytes: file.size_bytes,
            }
        })
        .collect();
    JobOutputResult {
        output_dir: root.to_string(),
        total_bytes,
        total_count,
        archived: false,
        on_share: false,
        next_cursor: last.map(|at| {
            encode_output_files_cursor(&OutputFilesCursor {
                offset: usize::try_from(at.saturating_add(1)).unwrap_or(usize::MAX),
                after: None,
            })
        }),
        source: JobOutputSource::Disk(files),
    }
}

// What a job's output is totalled for.
weaver_server_api_core::selected_field::selected_fields! {
    JobOutputTotalsField of "JobOutputResult" {
        TotalCount => "totalCount",
        TotalBytes => "totalBytes",
    }
}

fn wants_output_totals(ctx: &Context<'_>) -> bool {
    JobOutputTotalsField::any_asked(&ctx.look_ahead())
}

// A torrent in the queue's output files, from its own file list: those it
// has whole so far, then what its unpacking placed. No folder is read: the
// one its files are in may hold others'. Null when the torrent is not there
// or has no folder yet.
async fn live_torrent_output_files(
    ctx: &Context<'_>,
    id: weaver_server_core::jobs::ids::JobId,
    cursor: &OutputFilesCursor,
    limit: usize,
) -> Result<Option<JobOutputResult>> {
    use weaver_server_core::torrents::service::{ActionError, TorrentService};
    let from = torrent_output_from(cursor)?;
    let Some(service) = ctx.data_opt::<TorrentService>() else {
        return Ok(None);
    };
    let read = async {
        let page = service.output_files(id, from, limit).await?;
        let totals = if wants_output_totals(ctx) {
            service.output_totals(id).await?
        } else {
            (0, 0)
        };
        Ok::<_, ActionError>((page, totals))
    };
    let (page, totals) = match read.await {
        Ok(read) => read,
        Err(ActionError::NotFound(_)) => return Ok(None),
        Err(ActionError::Unanswered(why)) => return Err(unanswered_error(why)),
        Err(error) => return Err(graphql_error(RefusalCode::Internal, error.to_string())),
    };
    if page.root.as_os_str().is_empty() {
        return Ok(None);
    }
    let files = page
        .files
        .into_iter()
        .map(|(_, rel, size)| (rel, size))
        .collect();
    let last = page.next.filter(|_| limit > 0);
    let root = Location::from_text(&page.root.to_string_lossy());
    Ok(Some(torrent_output_page(&root, files, totals, last)))
}

// A finished torrent's output files, from its history entry's list, each
// looked at on disk and left out once it is gone: null when the entry came
// without the list. The totals read the list a chunk at a time, and only
// when they are asked for.
async fn history_torrent_output_files(
    ctx: &Context<'_>,
    job_id: u64,
    cursor: &OutputFilesCursor,
    limit: usize,
) -> Result<Option<JobOutputResult>> {
    let from = torrent_output_from(cursor)?;
    let totals = wants_output_totals(ctx);
    let db = ctx.data::<Database>()?.clone();
    let Some(mut listed) = spawn_blocking_with(
        {
            let db = db.clone();
            move || db.history_completed_files_page(job_id, from, limit.saturating_add(1))
        },
        state_error,
    )
    .await?
    else {
        return Ok(None);
    };
    let more = listed.files.len() > limit;
    listed.files.truncate(limit);
    let last = listed.files.last().map(|(at, _)| *at).filter(|_| more);
    let root = Location::from_text(&listed.root);
    let folder = root.clone();
    let (files, counted) = request_read(ctx, root.clone(), move || {
        let disk = Disk::local();
        let length = |rel: &str| {
            let stat = disk.stat_entry_blocking(&folder.join(rel)).ok()?;
            stat.is_plain_file().then_some(stat.len)
        };
        let files = listed
            .files
            .into_iter()
            .filter_map(|(_, rel)| length(&rel).map(|size| (rel, size)))
            .collect();
        let (mut count, mut bytes) = (0u64, 0u64);
        let mut at = totals.then_some(0);
        while let Some(start) = at {
            let chunk = db
                .history_completed_files_page(job_id, start, OUTPUT_TOTALS_CHUNK)?
                .map_or_default(|listed| listed.files);
            for size in chunk.iter().filter_map(|(_, rel)| length(rel)) {
                count += 1;
                bytes = bytes.saturating_add(size);
            }
            at = chunk
                .last()
                .filter(|_| chunk.len() == OUTPUT_TOTALS_CHUNK)
                .map(|(last, _)| last.saturating_add(1));
        }
        Ok::<_, weaver_server_core::StateError>((files, (count, bytes)))
    })
    .await?
    .map_err(state_error)?;
    Ok(Some(torrent_output_page(&root, files, counted, last)))
}

// The rows of a finished torrent's list its totals read at a time.
const OUTPUT_TOTALS_CHUNK: usize = 5000;

// The page `jobOutputFiles` returns when the caller names no size, and the
// largest it returns when one does.
const JOB_OUTPUT_FILES_DEFAULT_FIRST: u32 = 100;
const JOB_OUTPUT_FILES_MAX_FIRST: u32 = 1000;

// The page `completedFiles` returns when the caller names no size, and the
// largest it returns when one does.
const COMPLETED_FILES_DEFAULT_FIRST: u32 = 1000;
const COMPLETED_FILES_MAX_FIRST: u32 = 5000;

fn next_output_cursor(offset: usize, limit: usize, total: u64) -> Option<String> {
    let next = offset.saturating_add(limit);
    (limit > 0 && (next as u64) < total).then(|| {
        encode_output_files_cursor(&OutputFilesCursor {
            offset: next,
            after: None,
        })
    })
}

#[graphql_turbo::ComplexObject]
impl JobOutputResult {
    /// This page of the files, in file name order; in path order for a job
    /// sent to an SMB share.
    async fn files(&self, ctx: &Context<'_>) -> Result<Vec<JobOutputFile>> {
        match &self.source {
            JobOutputSource::Disk(files) => Ok(files.clone()),
            JobOutputSource::Sent {
                job_id,
                offset,
                limit,
            } => {
                let db = ctx.data::<Database>()?.clone();
                let (job_id, offset, limit) = (*job_id, *offset, *limit);
                let rows = spawn_blocking_with(
                    move || db.list_sent_files(job_id, SentFiles::All, offset, limit),
                    state_error,
                )
                .await?;
                Ok(rows
                    .into_iter()
                    .map(|SentFileAt { file, .. }| JobOutputFile {
                        name: last_name(&file.rel_path),
                        path: format!("{}/{}", self.output_dir, file.rel_path),
                        size_bytes: file.size_bytes,
                    })
                    .collect())
            }
            JobOutputSource::Archived {
                job_id,
                offset,
                limit,
            } => {
                let db = ctx.data::<Database>()?.clone();
                let (job_id, offset, limit) = (*job_id, *offset, *limit);
                let rows = spawn_blocking_with(
                    move || db.list_archived_history_files(job_id, offset, limit),
                    state_error,
                )
                .await?;
                let root = Location::from_text(&self.output_dir);
                Ok(rows
                    .into_iter()
                    .map(|(rel_path, size_bytes)| {
                        let path = under(&root, &rel_path);
                        JobOutputFile {
                            name: path
                                .file_name()
                                .map_or_default(|name| name.to_string_lossy().into_owned()),
                            path: path.to_string(),
                            size_bytes,
                        }
                    })
                    .collect())
            }
        }
    }
}

// One page of the files on disk under `dir`, after the file the cursor
// names, in file name order, with the totals of every file. The walk keeps
// only this page's files, however deep the page. A cursor that names only a
// position past the first file is refused here: keeping every file before
// it is the unbounded read paging exists to avoid. Symbolic links are
// skipped, as the record an archive keeps skips them, so the list reads the
// same before and after an archive.
fn list_output_files(
    dir: &Location,
    cursor: &OutputFilesCursor,
    limit: usize,
) -> Result<JobOutputResult> {
    let offset = cursor.offset;
    if cursor.after.is_none() && offset > 0 {
        return Err(graphql_error(
            RefusalCode::CursorInvalid,
            "cursor does not name a file of this folder; list it again from the start",
        ));
    }
    let output_dir = dir.to_string();

    let unread = |error: &dyn std::fmt::Display| {
        graphql_error(
            RefusalCode::Internal,
            format!("failed to read directory: {error}"),
        )
    };
    let there = match Disk::local().stat_blocking(dir) {
        Ok(found) => found.is_folder(),
        // A folder on a share that cannot be reached is not an empty one.
        Err(error) if matches!(error.cause(), Cause::Offline | Cause::Unsupported) => {
            return Err(unread(&error));
        }
        Err(_) => false,
    };
    if !there {
        return Ok(JobOutputResult {
            output_dir,
            total_bytes: 0,
            total_count: 0,
            archived: false,
            on_share: false,
            next_cursor: None,
            source: JobOutputSource::Disk(Vec::new()),
        });
    }

    let page = weaver_server_core::history::output_files::list_output_files_after(
        dir,
        cursor.after.as_ref(),
        limit,
    )
    .map_err(|error| unread(&error))?;
    // A next page exists when the walk found a file after this page's last,
    // whatever moved before it since the first page.
    let listing = page.listing;
    let next = offset.saturating_add(listing.files.len());
    let next_cursor = page.last.filter(|_| page.more).map(|last| {
        encode_output_files_cursor(&OutputFilesCursor {
            offset: next,
            after: Some(last),
        })
    });
    let files = listing
        .files
        .into_iter()
        .map(|file| JobOutputFile {
            path: dir.join(&file.rel_path).to_string(),
            name: file.name,
            size_bytes: file.size_bytes,
        })
        .collect();

    Ok(JobOutputResult {
        output_dir,
        total_bytes: listing.total_bytes,
        total_count: listing.total_count,
        archived: false,
        on_share: false,
        next_cursor,
        source: JobOutputSource::Disk(files),
    })
}

// What a queue item is read for beside its own row.
weaver_server_api_core::selected_field::selected_fields! {
    QueueItemField of "QueueItem" {
        DiskWrite => "diskWrite",
        DuplicateSummary => "duplicateSummary",
        Torrent => "torrent",
    }
}

// What a queue page plans its rows for.
weaver_server_api_core::selected_field::selected_fields! {
    QueuePageField of "QueuePage" {
        Items => "items",
        EtaThrough => "etaThrough",
    }
}

// What a queue snapshot is read for.
weaver_server_api_core::selected_field::selected_fields! {
    QueueSnapshotField of "QueueSnapshot" {
        Items => "items",
    }
}

// Whether a queue snapshot's items are asked for `field`.
pub(crate) fn items_ask(ctx: &Context<'_>, field: QueueItemField) -> bool {
    field.asked(&QueueSnapshotField::Items.within(&ctx.look_ahead()))
}

/// What a page request selects beyond the counts: a selection that names no
/// row field (the screen-wide totals) is planned without any row.
pub(crate) fn page_wants(ctx: &Context<'_>) -> PageWants {
    let fields = ctx.look_ahead();
    PageWants {
        rows: QueuePageField::any_asked(&fields),
        disk_write: QueueItemField::DiskWrite.asked(&QueuePageField::Items.within(&fields)),
    }
}

/// The duplicate summaries a page answer last read, kept while the queue
/// revision they were read at stands. A job's summary changes only with the
/// queue (an add, a removal or a retirement moves the revision), so a push
/// at the same revision reads nothing, and a page with no rows never reads.
#[derive(Default)]
pub(crate) struct DuplicateSummaryCache {
    revision: Option<u64>,
    by_id: std::collections::HashMap<u64, Option<DuplicateSummaryInfo>>,
    reads: u32,
}

impl DuplicateSummaryCache {
    pub(crate) async fn attach(
        &mut self,
        db: Database,
        revision: u64,
        items: &mut [QueueItem],
    ) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        if self.revision != Some(revision) {
            self.by_id.clear();
            self.revision = Some(revision);
        }
        let missing = items
            .iter()
            .filter(|item| !self.by_id.contains_key(&item.id))
            .map(|item| weaver_server_core::jobs::ids::JobId(item.id))
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            self.reads += 1;
            let wanted = missing.clone();
            let summaries = spawn_blocking_with(
                move || load_duplicate_summaries_chunked(&db, wanted),
                state_error,
            )
            .await?;
            for id in missing {
                self.by_id.insert(
                    id.0,
                    summaries.get(&id).map(DuplicateSummaryInfo::from_summary),
                );
            }
        }
        for item in items {
            item.duplicate_summary = self.by_id.get(&item.id).cloned().flatten();
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn reads(&self) -> u32 {
        self.reads
    }
}

/// One queue page: the rows `input` asks for, and the counts and totals
/// over every row it matches.
pub(crate) async fn build_queue_page(
    handle: &SchedulerHandle,
    state: &weaver_server_core::SharedPipelineState,
    replay: &crate::jobs::replay::QueueEventReplay,
    db: Database,
    input: &QueuePageInput,
    wants: PageWants,
    duplicates: &mut DuplicateSummaryCache,
) -> Result<QueuePage> {
    // Capture before reading the scheduler so events produced while this page
    // is assembled remain eligible for replay by queueEvents(after: ...).
    let latest_cursor = replay.latest_cursor().await;
    let PageRead {
        walk,
        plan,
        rows,
        revision,
    } = PageRead::read(
        state,
        input,
        wants,
        weaver_server_api_shared::tags::tags_for(&db, input.tag.as_deref())
            .await?
            .as_deref(),
    );
    let metrics = handle.get_metrics();
    let summary = walk.summary(&metrics);
    let categories = walk.categories();
    drop(walk);
    let mut items = rows.iter().map(queue_item_from_job).collect::<Vec<_>>();
    if wants.disk_write {
        crate::jobs::types::attach_disk_writes(state, &mut items);
    }
    duplicates.attach(db, revision, &mut items).await?;

    Ok(QueuePage {
        items,
        total_count: plan.total_count,
        summary,
        categories,
        category_counts: plan.category_counts,
        protocol_counts: plan.protocol_counts,
        state_counts: plan.state_counts,
        remaining_bytes: plan.remaining_bytes,
        eta_total_bytes: plan.eta_total_bytes,
        eta_downloaded_bytes: plan.eta_downloaded_bytes,
        eta_through: plan.eta_through,
        latest_cursor,
    })
}

async fn attach_duplicate_summaries(db: Database, items: &mut [QueueItem]) -> Result<()> {
    let job_ids = items
        .iter()
        .map(|item| weaver_server_core::jobs::ids::JobId(item.id))
        .collect::<Vec<_>>();
    let summaries = spawn_blocking_with(
        move || load_duplicate_summaries_chunked(&db, job_ids),
        state_error,
    )
    .await?;
    for item in items {
        if let Some(summary) = summaries.get(&weaver_server_core::jobs::ids::JobId(item.id)) {
            item.duplicate_summary = Some(DuplicateSummaryInfo::from_summary(summary));
        }
    }
    Ok(())
}

// The filters `jobs` and `jobCount` share.
struct JobFilter {
    status: Option<Vec<JobStatusGql>>,
    category: Option<String>,
    has_metadata_key: Option<String>,
    // A tag the job carries, the empty one naming jobs with none, with the
    // tags as read for the query.
    tag: Option<(
        String,
        std::sync::Arc<weaver_server_core::tags::TagSnapshot>,
    )>,
}

impl JobFilter {
    async fn tag(
        ctx: &Context<'_>,
        tag: Option<String>,
    ) -> Result<
        Option<(
            String,
            std::sync::Arc<weaver_server_core::tags::TagSnapshot>,
        )>,
    > {
        let tags =
            weaver_server_api_shared::tags::tags_for(ctx.data::<Database>()?, tag.as_deref())
                .await?;
        Ok(tag.zip(tags))
    }

    // `status` is the job's status as published; `job` carries the rest.
    fn matches(
        &self,
        status: &weaver_server_core::JobStatus,
        job: &weaver_server_core::JobInfo,
    ) -> bool {
        if let Some(statuses) = &self.status
            && !statuses.contains(&JobStatusGql::from(status))
        {
            return false;
        }
        if let Some(category) = &self.category
            && job.category.as_ref() != Some(category)
        {
            return false;
        }
        if let Some(key) = &self.has_metadata_key
            && !job.metadata.iter().any(|(k, _)| k == key)
        {
            return false;
        }
        if let Some((tag, tags)) = &self.tag
            && !tags.passes(job.job_id, tag)
        {
            return false;
        }
        true
    }
}
