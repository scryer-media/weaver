// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_api_core::observability::{spawn_blocking_with, state_error};
use weaver_server_api_core::refusal_code::RefusalCode;

use std::collections::HashMap;
use std::sync::Arc;
use weaver_server_core::tags::TagsQueries;

use crate::jobs::query::{QueueItemField, items_ask};
use crate::jobs::types::{
    JobsSnapshot, QueueEvent, QueuePage, QueueSnapshot, matches_queue_event_filter_prepared,
    queue_item_from_job, queue_summary,
};
use graphql_turbo::{Context, Result, Subscription};
use std::time::Duration;
use tokio_stream::{Stream, StreamExt};
use weaver_server_api_core::auth::{AdminGuard, ReadGuard, graphql_error};
use weaver_server_api_types::jobs::types::{
    DuplicateSummaryInfo, Job, PreparedQueueFilter, QueueFilterInput, QueueItem, QueuePageInput,
    decode_event_cursor, load_duplicate_summaries_chunked, metrics_from_snapshot,
};
use weaver_server_api_types::resolve::queue::global_queue_state;
use weaver_server_api_types::system::types::{DownloadBlock, Metrics};
use weaver_server_core::jobs::handle::{HoldOwner, HoldSet};
use weaver_server_core::{Database, SchedulerHandle};

#[derive(Default)]
pub struct JobsSubscription;

#[Subscription]
impl JobsSubscription {
    /// Subscribe to real-time job state snapshots.
    ///
    /// Pushes a full snapshot when the job list or the global pause changes,
    /// at most once per second however fast the queue moves. Also ticks every
    /// 2s so speed gauges stay fresh; a tick that finds the jobs, metrics,
    /// pause and block state unchanged sends nothing.
    #[graphql(guard = "AdminGuard")]
    async fn job_updates(&self, ctx: &Context<'_>) -> Result<impl Stream<Item = JobsSnapshot>> {
        let handle = ctx.data::<SchedulerHandle>()?.clone();
        let throttled = Box::pin(snapshot_triggers(
            &handle,
            ctx.data::<Database>()?,
            FULL_SNAPSHOT_PERIOD,
        ));

        let mut last_state: Option<SnapshotState> = None;
        let stream = throttled.filter_map(move |trigger| {
            let state = SnapshotState::capture(&handle);
            let unchanged = last_state.as_ref() == Some(&state);
            if matches!(trigger, SnapshotTrigger::Heartbeat) && unchanged {
                return None;
            }
            let jobs = handle.list_jobs().iter().map(Job::from).collect();
            let metrics = Metrics::from(&state.metrics);
            let is_paused = state.holds.stops(HoldOwner::All, false);
            let download_block = DownloadBlock::from(&state.download_block);
            last_state = Some(state);

            Some(JobsSnapshot {
                jobs,
                metrics,
                is_paused,
                download_block,
            })
        });

        Ok(stream)
    }
    /// Subscribe to the public queue snapshot facade.
    #[graphql(guard = "ReadGuard")]
    async fn queue_snapshots(
        &self,
        ctx: &Context<'_>,
        filter: Option<QueueFilterInput>,
    ) -> Result<impl Stream<Item = Result<QueueSnapshot>>> {
        let handle = ctx.data::<SchedulerHandle>()?.clone();
        let config = ctx
            .data::<weaver_server_core::settings::SharedConfig>()?
            .clone();
        let replay = ctx.data::<crate::jobs::replay::QueueEventReplay>()?.clone();
        let db = ctx.data::<Database>()?.clone();
        let state_handle = ctx
            .data::<weaver_server_core::SharedPipelineState>()?
            .clone();
        let prepared_filter = PreparedQueueFilter::new(filter.as_ref());
        let wants_disk_write = items_ask(ctx, QueueItemField::DiskWrite);
        let wants_torrent = items_ask(ctx, QueueItemField::Torrent);
        let throttled = Box::pin(snapshot_triggers(&handle, &db, FULL_SNAPSHOT_PERIOD));

        let memo = Arc::new(std::sync::Mutex::new(QueueSnapshotMemo::default()));
        let stream = throttled
            .then(move |trigger| {
                let handle = handle.clone();
                let config = config.clone();
                let replay = replay.clone();
                let db = db.clone();
                let prepared_filter = prepared_filter.clone();
                let memo = memo.clone();
                let state_handle = state_handle.clone();
                async move {
                    let state = SnapshotState::capture(&handle);
                    let max_download_speed = config.read().await.bandwidth.download_bps;
                    {
                        let mut memo = memo.lock().expect("queue snapshot memo poisoned");
                        let unchanged = memo.last.as_ref().is_some_and(|(last, speed)| {
                            *last == state && *speed == max_download_speed
                        });
                        if matches!(trigger, SnapshotTrigger::Heartbeat) && unchanged {
                            return None;
                        }
                        memo.last = Some((state.clone(), max_download_speed));
                    }
                    let mut items: Vec<QueueItem> = crate::jobs::paging::read_listing(
                        &state_handle,
                        prepared_filter.as_ref(),
                        0,
                        usize::MAX,
                    )
                    .iter()
                    .map(queue_item_from_job)
                    .collect();
                    if wants_disk_write {
                        crate::jobs::types::attach_disk_writes(&state_handle, &mut items);
                    }
                    if wants_torrent {
                        weaver_server_api_types::resolve::torrents::QueueTorrentRows::share(
                            &mut items,
                        );
                    }
                    let cached = {
                        let memo = memo.lock().expect("queue snapshot memo poisoned");
                        memo.summaries
                            .as_ref()
                            .filter(|(revision, _)| *revision == state.revision)
                            .map(|(_, summaries)| summaries.clone())
                    };
                    let summaries = match cached {
                        Some(summaries) => summaries,
                        None => {
                            // Duplicate summaries follow the job set, so they are
                            // read once per job revision rather than once per
                            // segment-driven snapshot.
                            let summaries = load_duplicate_summary_infos(db, &items).await;
                            let summaries = match summaries {
                                Ok(summaries) => Arc::new(summaries),
                                Err(error) => return Some(Err(error)),
                            };
                            memo.lock().expect("queue snapshot memo poisoned").summaries =
                                Some((state.revision, summaries.clone()));
                            summaries
                        }
                    };
                    for item in &mut items {
                        if let Some(summary) = summaries.get(&item.id) {
                            item.duplicate_summary = Some(summary.clone());
                        }
                    }
                    let latest_cursor = replay.latest_cursor().await;
                    // Read the gauges after the awaits above, so the snapshot
                    // carries the speeds published as it goes out.
                    let metrics = &handle.get_metrics();
                    Some(Ok(QueueSnapshot {
                        summary: queue_summary(&items, metrics),
                        metrics: metrics_from_snapshot(metrics),
                        global_state: global_queue_state(
                            &state.holds,
                            &state.download_block,
                            max_download_speed,
                        ),
                        items,
                        latest_cursor,
                        generated_at: jiff::Timestamp::now(),
                    }))
                }
            })
            .filter_map(|snapshot| snapshot);

        Ok(ending_at_an_error(stream))
    }
    /// Subscribe to one queue page: the page `input` names, sent at once and
    /// again when the queue, the global pause or the speeds move, at most
    /// twice a second. Only that page's rows travel, never the whole queue.
    #[graphql(guard = "ReadGuard")]
    async fn queue_page_updates(
        &self,
        ctx: &Context<'_>,
        input: QueuePageInput,
    ) -> Result<impl Stream<Item = Result<QueuePage>>> {
        let handle = ctx.data::<SchedulerHandle>()?.clone();
        let state = ctx
            .data::<weaver_server_core::SharedPipelineState>()?
            .clone();
        let replay = ctx.data::<crate::jobs::replay::QueueEventReplay>()?.clone();
        let db = ctx.data::<Database>()?.clone();
        let wants = crate::jobs::query::page_wants(ctx);
        let wants_torrent = items_ask(ctx, QueueItemField::Torrent);
        let mut triggers = Box::pin(snapshot_triggers(&handle, &db, PAGE_UPDATE_PERIOD));
        Ok(ending_at_an_error(async_stream::stream! {
            // What a page shows beyond its rows' revision: the live speed in
            // its summary, the global pause its row states read, and the tags
            // its rows show and its filter reads, and which rows wait on
            // which disk. The disk figures are not here: they move on the
            // live metrics, not the page. A wake that moves none of it sends
            // nothing.
            let mut last: Option<(u64, u64, bool, u64, u64)> = None;
            let mut duplicates = crate::jobs::query::DuplicateSummaryCache::default();
            while triggers.next().await.is_some() {
                let captured = (
                    handle.job_revision(),
                    handle.get_metrics().current_download_speed,
                    handle.is_globally_paused(),
                    db.tag_revision(),
                    handle.disk_rows_revision(),
                );
                if last == Some(captured) {
                    continue;
                }
                last = Some(captured);
                let mut page = crate::jobs::query::build_queue_page(
                    &handle, &state, &replay, db.clone(), &input, wants, &mut duplicates,
                ).await;
                if wants_torrent && let Ok(page) = &mut page {
                    weaver_server_api_types::resolve::torrents::QueueTorrentRows::share(&mut page.items);
                }
                yield page;
            }
        }))
    }
    /// Subscribe to live public queue events.
    ///
    /// Replays recent in-memory queue events after `after`, then continues
    /// streaming live events from the same bounded replay buffer.
    #[graphql(guard = "ReadGuard")]
    async fn queue_events(
        &self,
        ctx: &Context<'_>,
        after: Option<String>,
        filter: Option<QueueFilterInput>,
    ) -> Result<impl Stream<Item = Result<QueueEvent>>> {
        let after = decode_event_cursor(after.as_deref())
            .map_err(|refused| graphql_error(RefusalCode::CursorInvalid, refused.to_string()))?;
        let replay = ctx.data::<crate::jobs::replay::QueueEventReplay>()?.clone();
        let db = ctx.data::<Database>()?.clone();
        let rx = replay.subscribe();
        let initial = replay
            .replay_after(after)
            .await
            .map_err(|error| graphql_error(RefusalCode::CursorExpired, error.to_string()))?;
        Ok(queue_event_stream(replay, rx, db, after, filter, initial))
    }
}

// The items of `stream` through its first error, which ends it: a subscriber
// that is told of an error reads its state again and subscribes again.
fn ending_at_an_error<T>(stream: impl Stream<Item = Result<T>>) -> impl Stream<Item = Result<T>> {
    async_stream::stream! {
        tokio::pin!(stream);
        while let Some(item) = stream.next().await {
            let failed = item.is_err();
            yield item;
            if failed {
                break;
            }
        }
    }
}

// The events after `after`: the `initial` replay, then each live event. A
// subscriber that falls behind is caught up from the replay buffer. One that
// fell further behind than the buffer holds gets the CURSOR_EXPIRED error
// that opening with a position too old gets, and the stream ends: it reads
// its state again and subscribes again.
fn queue_event_stream(
    replay: crate::jobs::replay::QueueEventReplay,
    mut rx: tokio::sync::broadcast::Receiver<crate::jobs::replay::ReplayNotification>,
    db: Database,
    after: Option<i64>,
    filter: Option<QueueFilterInput>,
    initial: Vec<crate::jobs::replay::ReplayNotification>,
) -> impl Stream<Item = Result<QueueEvent>> {
    ending_at_an_error(async_stream::stream! {
        let mut last_seen = after.unwrap_or(0);
        let prepared_filter = PreparedQueueFilter::new(filter.as_ref());

        for notification in initial {
            if notification.id <= last_seen {
                continue;
            }
            last_seen = notification.id;
            if matches_queue_event_filter_prepared(&notification.event, prepared_filter.as_ref()) {
                yield enrich_queue_event(db.clone(), notification.event).await;
            }
        }

        loop {
            match rx.recv().await {
                Ok(notification) => {
                    if notification.id <= last_seen {
                        continue;
                    }
                    last_seen = notification.id;
                    if matches_queue_event_filter_prepared(&notification.event, prepared_filter.as_ref()) {
                        yield enrich_queue_event(db.clone(), notification.event).await;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    tracing::debug!(
                        skipped,
                        "queue event subscription lagged; replaying from bounded buffer"
                    );
                    let notifications = match replay.replay_after(Some(last_seen)).await {
                        Ok(notifications) => notifications,
                        Err(error) => {
                            tracing::warn!(
                                error = %error,
                                "queue event subscription cursor expired while recovering from lag; the subscription ends with the error"
                            );
                            yield Err(graphql_error(RefusalCode::CursorExpired, error.to_string()));
                            break;
                        }
                    };
                    for notification in notifications {
                        if notification.id <= last_seen {
                            continue;
                        }
                        last_seen = notification.id;
                        if matches_queue_event_filter_prepared(&notification.event, prepared_filter.as_ref()) {
                            yield enrich_queue_event(db.clone(), notification.event).await;
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    })
}

async fn load_duplicate_summary_infos(
    db: Database,
    items: &[QueueItem],
) -> Result<HashMap<u64, DuplicateSummaryInfo>> {
    let job_ids = items
        .iter()
        .map(|item| weaver_server_core::jobs::ids::JobId(item.id))
        .collect::<Vec<_>>();
    let summaries = spawn_blocking_with(
        move || load_duplicate_summaries_chunked(&db, job_ids),
        state_error,
    )
    .await?;
    Ok(summaries
        .iter()
        .map(|(job_id, summary)| (job_id.0, DuplicateSummaryInfo::from_summary(summary)))
        .collect())
}

async fn attach_duplicate_summaries(db: Database, items: &mut [QueueItem]) -> Result<()> {
    let summaries = load_duplicate_summary_infos(db, items).await?;
    for item in items {
        if let Some(summary) = summaries.get(&item.id) {
            // Preserve an event's already-enriched summary if the current
            // lookup has no row, rather than replacing a client badge with
            // null during a transient/replayed state transition.
            item.duplicate_summary = Some(summary.clone());
        }
    }
    Ok(())
}

// What a heartbeat compares against the last snapshot it sent: a tick that
// finds all of it unchanged has nothing new to tell the client.
#[derive(Clone, PartialEq)]
struct SnapshotState {
    revision: u64,
    metrics: weaver_server_core::operations::metrics::MetricsSnapshot,
    holds: HoldSet,
    download_block: weaver_server_core::jobs::handle::DownloadBlockState,
}

impl SnapshotState {
    fn capture(handle: &SchedulerHandle) -> Self {
        Self {
            revision: handle.job_revision(),
            metrics: handle.get_metrics(),
            holds: handle.state().holds(),
            download_block: handle.get_download_block(),
        }
    }
}

#[derive(Default)]
struct QueueSnapshotMemo {
    last: Option<(SnapshotState, Option<u64>)>,
    summaries: Option<(u64, Arc<HashMap<u64, DuplicateSummaryInfo>>)>,
}

async fn enrich_queue_event(db: Database, mut event: QueueEvent) -> Result<QueueEvent> {
    if let Some(item) = event.item.as_mut() {
        // Queue events represent one item each, so this is a single bounded
        // lookup rather than an N+1 list resolver.
        attach_duplicate_summaries(db, std::slice::from_mut(item)).await?;
    }
    Ok(event)
}

#[derive(Clone, Copy)]
enum SnapshotTrigger {
    ItemsChanged,
    Heartbeat,
}

const SNAPSHOT_HEARTBEAT: Duration = Duration::from_secs(2);
/// The fastest a whole-queue snapshot is rebuilt for one subscriber.
const FULL_SNAPSHOT_PERIOD: Duration = Duration::from_secs(1);
/// The fastest one subscriber's page is rebuilt.
const PAGE_UPDATE_PERIOD: Duration = Duration::from_millis(500);

/// What wakes a snapshot subscriber: the published job list moving, the
/// global pause flipping, the tags changing, which job waits on which disk
/// changing (not the disk figures), or the heartbeat. Everything that moves within one
/// `period` folds into one trigger, so a subscriber builds at most one answer
/// per period however fast the queue publishes. The first trigger fires at
/// once.
fn snapshot_triggers(
    handle: &SchedulerHandle,
    db: &Database,
    period: Duration,
) -> impl Stream<Item = SnapshotTrigger> + Send + use<> {
    use tokio::sync::broadcast::error::RecvError;
    use weaver_server_core::events::model::PipelineEvent;

    let mut changes = handle.subscribe_job_changes();
    let mut events = handle.subscribe_events();
    let mut tags = db.subscribe_tag_changes();
    let mut disk_rows = handle.subscribe_disk_rows();
    async_stream::stream! {
        changes.borrow_and_update();
        tags.borrow_and_update();
        disk_rows.borrow_and_update();
        yield SnapshotTrigger::ItemsChanged;
        let mut last_sent = tokio::time::Instant::now();
        let mut heartbeat = tokio::time::interval_at(
            last_sent + SNAPSHOT_HEARTBEAT,
            SNAPSHOT_HEARTBEAT,
        );
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let trigger = tokio::select! {
                changed = changes.changed() => match changed {
                    Ok(()) => SnapshotTrigger::ItemsChanged,
                    Err(_) => break,
                },
                changed = tags.changed() => match changed {
                    Ok(()) => SnapshotTrigger::ItemsChanged,
                    Err(_) => break,
                },
                changed = disk_rows.changed() => match changed {
                    Ok(()) => SnapshotTrigger::ItemsChanged,
                    Err(_) => break,
                },
                event = events.recv() => match event {
                    Ok(PipelineEvent::GlobalPaused | PipelineEvent::GlobalResumed)
                    | Err(RecvError::Lagged(_)) => SnapshotTrigger::ItemsChanged,
                    Ok(_) => continue,
                    Err(RecvError::Closed) => break,
                },
                _ = heartbeat.tick() => SnapshotTrigger::Heartbeat,
            };
            // Hold until a period has passed since the last answer; every
            // publish in between is read by the one answer that follows.
            tokio::time::sleep_until(last_sent + period).await;
            changes.borrow_and_update();
            tags.borrow_and_update();
            disk_rows.borrow_and_update();
            last_sent = tokio::time::Instant::now();
            yield trigger;
        }
    }
}

#[cfg(test)]
mod lag_tests {
    use super::*;
    use crate::jobs::replay::QueueEventReplay;
    use crate::jobs::types::PersistedQueueEvent;
    use weaver_server_api_types::jobs::types::QueueEventKind;

    fn removed(id: u64) -> PersistedQueueEvent {
        PersistedQueueEvent {
            occurred_at_ms: 0,
            kind: QueueEventKind::ItemRemoved,
            item_id: Some(id),
            item: None,
            state: None,
            previous_state: None,
            attention: None,
            global_state: None,
        }
    }

    // A subscriber that fell further behind than the buffer holds is told
    // with CURSOR_EXPIRED, and that is the end of the stream: no event still
    // held follows it.
    #[tokio::test]
    async fn a_subscriber_past_the_buffer_is_told_and_the_stream_ends() {
        let replay = QueueEventReplay::new(4);
        let rx = replay.subscribe();
        let db = Database::open_in_memory().unwrap();
        let stream = queue_event_stream(replay.clone(), rx, db, None, None, Vec::new());
        // More events than the channel and the buffer hold, all before the
        // subscriber reads one.
        for id in 1..=300 {
            replay.append(removed(id)).await;
        }
        let mut stream = Box::pin(stream);

        let first = stream.next().await.expect("an item");
        let error = first.expect_err("the gap is reported");
        assert_eq!(
            error.extensions().get("code"),
            Some(&graphql_turbo::Value::from("CURSOR_EXPIRED"))
        );
        assert!(stream.next().await.is_none());
    }

    // What a failed read of a snapshot, a page or an event comes to: its
    // error is the last item, and the source is not asked for another.
    #[tokio::test]
    async fn nothing_is_read_after_the_first_error() {
        let mut asked = 0;
        let source = tokio_stream::iter([Ok(1), Err(graphql_turbo::Error::new("failed")), Ok(3)])
            .map(|item| {
                asked += 1;
                item
            });
        let items = ending_at_an_error(source).collect::<Vec<_>>().await;
        assert_eq!(items.len(), 2);
        assert!(matches!(items[0], Ok(1)));
        assert!(items[1].is_err());
        assert_eq!(asked, 2);
    }
}
