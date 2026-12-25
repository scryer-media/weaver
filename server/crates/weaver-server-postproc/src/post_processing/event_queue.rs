// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The one point a raised event is admitted at, and the queue of the calls
// its handlers asked for. What only scripts have, holding a job, being
// cancelled with it and being deleted with it, is not here.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::error::ScriptStoreFault;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, SqlTx, max_rows_for_tx};
use weaver_server_settings::tags::TagsQueries;

use super::database::PostprocDatabase;
use super::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use super::handlers::{
    CallPayload, ClaimedCall, ClaimedWork, DeliveryId, EventHandler, HandlerKind, HandlerTarget,
    RaisedEvent, RunEnd, WebhookId, handlers,
};
use super::model::{QueueEvent, ScriptEventLabel};
use super::settings::PostProcessingSettingsQueries;

// How far a queued call has come, as `script_event_queue.state` stores it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CallState {
    Queued,
    Started,
    Done,
    // A script the process ended under. It is never run again.
    Interrupted,
}

impl CallState {
    pub(super) const ALL: [Self; 4] = [Self::Queued, Self::Started, Self::Done, Self::Interrupted];

    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Started => "started",
            Self::Done => "done",
            Self::Interrupted => "interrupted",
        }
    }

    // `None` for a word no release stores.
    pub(super) fn from_stored(stored: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|state| state.as_str() == stored)
    }

    pub(super) const fn is_over(self) -> bool {
        match self {
            Self::Queued | Self::Started => false,
            Self::Done | Self::Interrupted => true,
        }
    }
}

// How an event is admitted.
#[derive(Clone, Copy)]
pub(super) enum AdmissionRule {
    // As a site raises it: scripts run only for a job Weaver still has, and
    // an end its owner numbers is told once for each occurrence.
    Raised {
        occurrence: Option<i64>,
    },
    // Queued as it is.
    #[cfg(any(test, feature = "test-support"))]
    Unchecked,
}

// What an event's admission came to.
pub(super) struct Admission {
    // The run its scripts were given, which a job may wait for.
    pub script_run: Result<Option<String>, StateError>,
    // Whether the queue has something to do for it.
    pub queued: bool,
}

// A call to be queued.
#[derive(Clone)]
enum PlannedCall {
    // Told to no receiver, so its row has no delivery id.
    Scripts,
    Delivery { webhook: WebhookId, id: DeliveryId },
}

impl PlannedCall {
    fn new(
        target: HandlerTarget,
        draw: impl FnOnce() -> Result<DeliveryId, StateError>,
    ) -> Result<Self, StateError> {
        Ok(match target {
            HandlerTarget::Scripts => Self::Scripts,
            HandlerTarget::Webhook(webhook) => Self::Delivery {
                webhook,
                id: draw()?,
            },
        })
    }

    fn target(&self) -> HandlerTarget {
        match self {
            Self::Scripts => HandlerTarget::Scripts,
            Self::Delivery { webhook, .. } => HandlerTarget::Webhook(*webhook),
        }
    }

    // The stored `delivery_id`.
    fn delivery_id(&self) -> Option<&DeliveryId> {
        match self {
            Self::Scripts => None,
            Self::Delivery { id, .. } => Some(id),
        }
    }
}

// One handler's calls for an event, before they are stored.
#[derive(Clone)]
struct PlannedCalls {
    kind: HandlerKind,
    calls: Vec<PlannedCall>,
    // None when no target wants the call.
    payload: Option<Arc<CallPayload>>,
    owed_limit: Option<u32>,
}

#[derive(Default)]
struct StoredCalls {
    script_run: Option<String>,
    queued: bool,
    overflowed: Vec<HandlerTarget>,
}

enum Plan {
    Calls(PlannedCalls),
    // The job's scripts already have a run for this end.
    ToldScripts(String),
}

// Ask every handler what it wants called for `raised`, and queue it. Runs
// off the async runtime. A handler other than scripts that cannot answer
// costs only its own calls.
pub(super) fn admit_event<D: PostprocDatabase>(
    db: &D,
    mut raised: RaisedEvent,
    now_ms: i64,
    rule: AdmissionRule,
) -> Admission {
    let mut admission = Admission {
        script_run: Ok(None),
        queued: false,
    };
    let ScriptEventLabel::Queue(event) = raised.context.event else {
        admission.script_run = Err(StateError::from(ScriptStoreFault::NotDurable));
        return admission;
    };
    let handlers = handlers(db);
    if handlers
        .iter()
        .any(|handler| handler.kind() != HandlerKind::Script && handler.possible())
        && let Some(job) = &mut raised.facts.job
    {
        match db.job_tags(JobId(job.job_id)) {
            Ok(tags) => job.tags = tags,
            Err(error) => {
                tracing::warn!(job_id = job.job_id, %error, "could not read the tags a queue event tells of");
            }
        }
    }
    let raised = &raised;
    let mut planned = Vec::new();
    for handler in &handlers {
        match plan(db, handler.as_ref(), raised, event, rule) {
            Ok(Plan::Calls(calls)) if calls.calls.is_empty() => {}
            Ok(Plan::Calls(calls)) => planned.push(calls),
            Ok(Plan::ToldScripts(run_id)) => admission.script_run = Ok(Some(run_id)),
            Err(error) => match handler.kind() {
                HandlerKind::Script => admission.script_run = Err(error),
                HandlerKind::Webhook => {
                    tracing::warn!(event = event.as_str(), handler = handler.kind().as_str(), %error, "a handler could not take a queue event");
                }
            },
        }
    }
    if !planned.is_empty() {
        match store(db, raised, event, planned, now_ms, rule) {
            Ok(stored) => {
                if let Some(run_id) = stored.script_run {
                    db.script_runtime().started();
                    admission.script_run = Ok(Some(run_id));
                }
                admission.queued = stored.queued;
                record_overflow(&handlers, raised, &stored.overflowed, now_ms);
            }
            Err(error) => admission.script_run = Err(error),
        }
    }
    admission.queued |= matches!(admission.script_run, Ok(Some(_)));
    admission
}

fn plan<D: PostprocDatabase>(
    db: &D,
    handler: &dyn EventHandler,
    raised: &RaisedEvent,
    event: QueueEvent,
    rule: AdmissionRule,
) -> Result<Plan, StateError> {
    if handler.kind() == HandlerKind::Script
        && let AdmissionRule::Raised {
            occurrence: Some(occurrence),
        } = rule
        && let Some(job_id) = raised.context.job_id
        && let Some((run_id, latest)) = db.latest_download_end(job_id, event)?
        && u64::try_from(occurrence).is_ok_and(|occurrence| occurrence <= latest)
    {
        return Ok(Plan::ToldScripts(run_id));
    }
    let targets = handler.targets(raised)?;
    let payload = if targets.is_empty() {
        None
    } else {
        Some(Arc::new(handler.payload(raised)?))
    };
    Ok(Plan::Calls(PlannedCalls {
        kind: handler.kind(),
        // Drawn ahead of the transaction, which may run more than once.
        calls: targets
            .into_iter()
            .map(|target| PlannedCall::new(target, DeliveryId::draw))
            .collect::<Result<_, _>>()?,
        payload,
        owed_limit: handler.owed_limit(),
    }))
}

fn record_overflow(
    handlers: &[Arc<dyn EventHandler>],
    raised: &RaisedEvent,
    overflowed: &[HandlerTarget],
    now_ms: i64,
) {
    for target in overflowed {
        for handler in handlers
            .iter()
            .filter(|handler| handler.kind() == target.kind())
        {
            if let Err(error) = handler.overflowed(*target, raised, now_ms) {
                tracing::warn!(handler = handler.kind().as_str(), %error, "could not record a dropped queue event");
            }
        }
    }
}

fn store<D: PostprocDatabase>(
    db: &D,
    raised: &RaisedEvent,
    event: QueueEvent,
    planned: Vec<PlannedCalls>,
    now_ms: i64,
    rule: AdmissionRule,
) -> Result<StoredCalls, StateError> {
    // A file's event is told again only once this many seconds have passed.
    let interval = match event {
        QueueEvent::FileDownloaded => Some(
            db.post_processing_settings()?
                .event_scripts
                .file_downloaded_event_interval,
        ),
        _ => None,
    };
    if interval.is_some_and(|interval| interval < 0) {
        return Ok(StoredCalls::default());
    }
    let told_since = interval.map(|interval| match interval {
        0 => i64::MAX,
        interval => now_ms.saturating_sub(interval.saturating_mul(1000)),
    });
    let job_id = raised.context.job_id.map(|id| id as i64);
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::AdmitQueueEvent, |tx| {
            let planned = planned.clone();
            Box::pin(async move {
                let lock = match tx {
                    SqlTx::Postgres(_) => {
                        "SELECT next_seq FROM script_output_state WHERE singleton = 1 FOR UPDATE"
                    }
                    SqlTx::Sqlite(_) => {
                        "SELECT next_seq FROM script_output_state WHERE singleton = 1"
                    }
                };
                tx.fetch_optional(lock, &[])
                    .await?
                    .ok_or_else(sequence_missing)?;
                let mut stored = StoredCalls::default();
                let mut calls = Vec::new();
                for plan in planned {
                    let Some(payload) = plan.payload.clone() else {
                        continue;
                    };
                    if plan.kind == HandlerKind::Script
                        && matches!(rule, AdmissionRule::Raised { .. })
                        && let Some(job_id) = job_id
                        && !job_is_known(tx, job_id).await?
                    {
                        continue;
                    }
                    let told = told(tx, plan.kind, job_id, event, told_since, rule).await?;
                    let full = full_targets(tx, &plan).await?;
                    for call in plan.calls {
                        let target = call.target();
                        if told.contains(&target.id()) {
                            continue;
                        }
                        if target.id().is_some_and(|id| full.contains(&id)) {
                            stored.overflowed.push(target);
                            continue;
                        }
                        calls.push((call, payload.clone()));
                    }
                }
                if calls.is_empty() {
                    return Ok(stored);
                }
                stored.queued = true;
                let last = tx
                    .fetch_optional(
                        "UPDATE script_output_state SET next_seq = next_seq + {} WHERE singleton = 1 RETURNING next_seq",
                        &[SqlArg::I64(calls.len() as i64)],
                    )
                    .await?
                    .ok_or_else(sequence_missing)?
                    .i64("next_seq")?;
                // A download's end drops the job's scripts still queued, all
                // but those of the other names of that same end.
                if event.downloaded()
                    && calls
                        .iter()
                        .any(|(call, _)| call.target().kind() == HandlerKind::Script)
                {
                    tx.execute(
                        "DELETE FROM script_event_queue WHERE handler = 'script' AND job_id IS NOT DISTINCT FROM {} AND state = 'queued' AND (event = {} OR event NOT IN ('NZB_DOWNLOADED', 'TORRENT_DOWNLOADED', 'JOB_DOWNLOADED'))",
                        &[SqlArg::OptI64(job_id), SqlArg::Text(event.as_str().into())],
                    )
                    .await?;
                }
                let occurrence = match rule {
                    AdmissionRule::Raised { occurrence } => occurrence.unwrap_or(UNNUMBERED),
                    #[cfg(any(test, feature = "test-support"))]
                    AdmissionRule::Unchecked => 0,
                };
                let mut seq = last - calls.len() as i64;
                const COLUMNS: usize = 12;
                for chunk in calls.chunks(max_rows_for_tx(tx, COLUMNS)) {
                    let rows = vec!["({}, {}, {}, {}, {}, 'queued', {}, {}, {}, {}, {}, {}, {})"; chunk.len()]
                        .join(", ");
                    let mut args = Vec::with_capacity(chunk.len() * COLUMNS);
                    for (call, payload) in chunk {
                        seq += 1;
                        let target = call.target();
                        let run_id = target.kind().run_id(seq);
                        if target.kind() == HandlerKind::Script {
                            stored.script_run = Some(run_id.clone());
                        }
                        let (context, facts) = match payload.as_ref() {
                            CallPayload::Context(context) => (context.clone(), None),
                            CallPayload::Facts(facts) => (String::new(), Some(facts.clone())),
                        };
                        args.extend([
                            SqlArg::Text(run_id),
                            SqlArg::OptI64(job_id),
                            SqlArg::Text(event.as_str().into()),
                            SqlArg::I32(event as i32),
                            SqlArg::I64(seq),
                            SqlArg::Text(context),
                            SqlArg::OptBytes(facts),
                            SqlArg::I64(now_ms),
                            SqlArg::I64(occurrence),
                            SqlArg::Text(target.kind().as_str().into()),
                            SqlArg::OptI64(target.id()),
                            SqlArg::OptText(call.delivery_id().map(|id| id.as_str().into())),
                        ]);
                    }
                    tx.execute(
                        &format!(
                            "INSERT INTO script_event_queue (run_id, job_id, event, priority, seq, state, payload, facts, created_at, occurrence, handler, handler_id, delivery_id) VALUES {rows}"
                        ),
                        &args,
                    )
                    .await?;
                }
                Ok(stored)
            })
        })
        .await
    })
}

// The stored occurrence of an event its owner does not number.
const UNNUMBERED: i64 = -1;

fn sequence_missing() -> StateError {
    StateError::from(ScriptStoreFault::NoSequence)
}

// Whether the job is in the queue or in history.
async fn job_is_known(tx: &mut SqlTx<'_>, job_id: i64) -> Result<bool, StateError> {
    Ok(tx
        .fetch_optional(
            "SELECT job_id FROM active_jobs WHERE job_id = {} UNION ALL SELECT job_id FROM torrents WHERE job_id = {} UNION ALL SELECT job_id FROM job_history WHERE job_id = {} LIMIT 1",
            &[
                SqlArg::I64(job_id),
                SqlArg::I64(job_id),
                SqlArg::I64(job_id),
            ],
        )
        .await?
        .is_some())
}

// The targets of `kind`, by stored id, that need no call for this event: one
// is queued or was told within the interval, for a file, or that numbered end
// was told already.
async fn told(
    tx: &mut SqlTx<'_>,
    kind: HandlerKind,
    job_id: Option<i64>,
    event: QueueEvent,
    told_since: Option<i64>,
    rule: AdmissionRule,
) -> Result<HashSet<Option<i64>>, StateError> {
    let mut args = vec![
        SqlArg::Text(kind.as_str().into()),
        SqlArg::Text(event.as_str().into()),
    ];
    let asked = if let Some(told_since) = told_since {
        args.push(SqlArg::I64(told_since));
        "(state = 'queued' OR created_at > {})"
    } else {
        match rule {
            AdmissionRule::Raised {
                occurrence: Some(occurrence),
            } => {
                args.push(SqlArg::I64(occurrence));
                "occurrence >= {}"
            }
            AdmissionRule::Raised { occurrence: None } => return Ok(HashSet::new()),
            #[cfg(any(test, feature = "test-support"))]
            AdmissionRule::Unchecked => return Ok(HashSet::new()),
        }
    };
    // An equality, which both engines answer from the job's index.
    let of_job = match job_id {
        Some(job_id) => {
            args.push(SqlArg::I64(job_id));
            "job_id = {}"
        }
        None => "job_id IS NULL",
    };
    tx.fetch_all(
        &format!(
            "SELECT DISTINCT handler_id FROM script_event_queue WHERE handler = {{}} AND event = {{}} AND {asked} AND {of_job}"
        ),
        &args,
    )
    .await?
    .iter()
    .map(|row| row.opt_i64("handler_id"))
    .collect()
}

// The targets of `plan` that have as many calls waiting as one may.
async fn full_targets(tx: &mut SqlTx<'_>, plan: &PlannedCalls) -> Result<HashSet<i64>, StateError> {
    let mut full = HashSet::new();
    let Some(limit) = plan.owed_limit else {
        return Ok(full);
    };
    let ids = plan
        .calls
        .iter()
        .filter_map(|call| call.target().id())
        .collect::<Vec<_>>();
    // Two binds beside the ids.
    let rows = max_rows_for_tx(tx, 1).saturating_sub(2).max(1);
    for chunk in ids.chunks(rows) {
        let placeholders = vec!["{}"; chunk.len()].join(", ");
        let mut args = vec![SqlArg::Text(plan.kind.as_str().into())];
        args.extend(chunk.iter().copied().map(SqlArg::I64));
        args.push(SqlArg::I64(i64::from(limit)));
        for row in tx
            .fetch_all(
                &format!(
                    "SELECT handler_id FROM script_event_queue WHERE handler = {{}} AND state IN ('queued', 'started') AND handler_id IN ({placeholders}) GROUP BY handler_id HAVING COUNT(*) >= {{}}"
                ),
                &args,
            )
            .await?
        {
            full.insert(row.i64("handler_id")?);
        }
    }
    Ok(full)
}

// What a look for a handler's next call found.
pub(super) enum Claim<T> {
    Ready(T),
    // Nothing until this time, in milliseconds.
    DueAt(i64),
    Idle,
}

// The first queued call of each webhook with none under way, the longest
// waiting of those due first. Each webhook's calls are made in the order
// they were raised, so one that waits to be tried again holds the ones
// behind it and no other webhook's.
const NEXT_DELIVERY: &str = "WITH RECURSIVE owing(id) AS (
    SELECT MIN(handler_id) FROM script_event_queue WHERE handler = {} AND state = 'queued'
    UNION ALL
    SELECT (SELECT MIN(later.handler_id) FROM script_event_queue later
            WHERE later.handler = {} AND later.state = 'queued' AND later.handler_id > owing.id)
    FROM owing WHERE owing.id IS NOT NULL
)
SELECT queued.run_id, queued.delivery_id, queued.job_id, queued.event, queued.handler_id, queued.facts,
    queued.attempts, queued.created_at, queued.due_at
FROM owing JOIN script_event_queue queued ON queued.seq = (
    SELECT MIN(first.seq) FROM script_event_queue first
    WHERE first.handler = {} AND first.state = 'queued' AND first.handler_id = owing.id
)
WHERE NOT EXISTS (
    SELECT 1 FROM script_event_queue started
    WHERE started.handler = {} AND started.state = 'started' AND started.handler_id = owing.id
)
ORDER BY CASE WHEN queued.due_at <= {} THEN 0 ELSE queued.due_at END, queued.seq
LIMIT 1";

// Take the next delivery that is due. Nothing is written when none is.
pub(super) fn claim_delivery<D: PostprocDatabase>(
    db: &D,
    now_ms: i64,
) -> Result<Claim<ClaimedCall>, StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        let kind = SqlArg::Text(HandlerKind::Webhook.as_str().into());
        loop {
            let Some(row) = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                NEXT_DELIVERY,
                &[
                    kind.clone(),
                    kind.clone(),
                    kind.clone(),
                    kind.clone(),
                    SqlArg::I64(now_ms),
                ],
            )
            .await?
            else {
                return Ok(Claim::Idle);
            };
            let due_at = row.i64("due_at")?;
            if due_at > now_ms {
                return Ok(Claim::DueAt(due_at));
            }
            let run_id = row.text("run_id")?;
            let name = row.text("event")?;
            let (Some(event), Some(id)) = (
                QueueEvent::from_name(&name),
                row.opt_text("delivery_id")?.map(DeliveryId::stored),
            ) else {
                tracing::warn!(%run_id, event = %name, "a queued delivery has no id, or names an event this version does not raise");
                SqlRuntime::execute(
                    datastore.write_exec(),
                    "DELETE FROM script_event_queue WHERE run_id = {}",
                    &[SqlArg::Text(run_id)],
                )
                .await?;
                continue;
            };
            // Only the queue's one coordinator claims, so a row that is no
            // longer queued was deleted with its webhook.
            let claimed = SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE script_event_queue SET state = 'started' WHERE run_id = {} AND state = 'queued'",
                &[SqlArg::Text(run_id.clone())],
            )
            .await?;
            if claimed == 0 {
                continue;
            }
            return Ok(Claim::Ready(ClaimedCall {
                run_id,
                job_id: row.opt_i64("job_id")?.map(|id| id as u64),
                event,
                work: ClaimedWork::Delivery {
                    id,
                    webhook: WebhookId(row.i64("handler_id")?),
                    facts: row.opt_bytes("facts")?.unwrap_or_default(),
                    attempts: u32::try_from(row.i32("attempts")?).unwrap_or_default(),
                    raised_at_ms: row.i64("created_at")?,
                },
            }));
        }
    })
}

// Deliveries that ended with their row still saying they are under way,
// because the write that says so failed. The coordinator writes them again
// before it takes another call.
pub(super) type Unsettled = BTreeMap<String, RunEnd>;

// Record how a delivery ended. One kept for later goes back in the queue. A
// finished one's row is deleted, except that the last one told of a file or
// of a numbered end stays, without its payload, while its job does: it is
// what says that has been told.
pub(super) fn settle_delivery<D: PostprocDatabase>(
    db: &D,
    run_id: &str,
    end: RunEnd,
) -> Result<(), StateError> {
    let datastore = db.datastore();
    let settled = run_id.to_string();
    let result = db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::SettleDelivery, |tx| {
            let run_id = settled.clone();
            Box::pin(async move {
                match end {
                    RunEnd::Retry(retry) => {
                        tx.execute(
                            "UPDATE script_event_queue SET state = 'queued', due_at = {}, attempts = {}, cause = {}, status_code = {} WHERE run_id = {}",
                            &[
                                SqlArg::I64(retry.due_at_ms),
                                SqlArg::I32(i32::try_from(retry.attempts).unwrap_or(i32::MAX)),
                                SqlArg::Text(retry.cause.as_str().into()),
                                SqlArg::OptI32(retry.status_code.map(i32::from)),
                                SqlArg::Text(run_id),
                            ],
                        )
                        .await?;
                    }
                    RunEnd::Finished => finish_delivery(tx, run_id).await?,
                }
                Ok(())
            })
        })
        .await
    });
    let mut unsettled = db
        .script_runtime()
        .unsettled
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    match &result {
        Ok(()) => unsettled.remove(run_id),
        Err(_) => unsettled.insert(run_id.into(), end),
    };
    result
}

async fn finish_delivery(tx: &mut SqlTx<'_>, run_id: String) -> Result<(), StateError> {
    // The lock a job's deletion takes too, so the job cannot go between the
    // look for it and the write.
    tx.execute(
        "UPDATE script_output_state SET next_seq = next_seq WHERE singleton = 1",
        &[],
    )
    .await?;
    let Some(row) = tx
        .fetch_optional(
            "SELECT job_id, event, handler, handler_id, seq, occurrence FROM script_event_queue WHERE run_id = {}",
            &[SqlArg::Text(run_id.clone())],
        )
        .await?
    else {
        return Ok(());
    };
    let event = row.text("event")?;
    let numbered = row.i64("occurrence")? != UNNUMBERED;
    let remember = match QueueEvent::from_name(&event) {
        Some(QueueEvent::FileDownloaded) => true,
        Some(QueueEvent::JobFinished) => numbered,
        Some(event) => event.downloaded(),
        None => false,
    };
    let remembered = match row.opt_i64("job_id")? {
        Some(job_id) if remember => job_is_known(tx, job_id).await?.then_some(job_id),
        _ => None,
    };
    let Some(job_id) = remembered else {
        tx.execute(
            "DELETE FROM script_event_queue WHERE run_id = {}",
            &[SqlArg::Text(run_id)],
        )
        .await?;
        return Ok(());
    };
    tx.execute(
        "UPDATE script_event_queue SET state = 'done', payload = '', facts = NULL, delivery_id = NULL WHERE run_id = {}",
        &[SqlArg::Text(run_id)],
    )
    .await?;
    tx.execute(
        "DELETE FROM script_event_queue WHERE job_id = {} AND event = {} AND state = 'done' AND handler = {} AND handler_id = {} AND seq < {}",
        &[
            SqlArg::I64(job_id),
            SqlArg::Text(event),
            SqlArg::Text(row.text("handler")?),
            SqlArg::I64(row.i64("handler_id")?),
            SqlArg::I64(row.i64("seq")?),
        ],
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // No id, no delivery: the event is not queued for the webhook. A script's
    // call draws none.
    #[test]
    fn a_delivery_without_an_id_is_not_planned() {
        let failed = || DeliveryId::draw_from(|_| Err(getrandom::Error::UNEXPECTED));
        assert!(matches!(
            PlannedCall::new(HandlerTarget::Webhook(WebhookId(1)), failed),
            Err(StateError::NoRandomBytes(_))
        ));
        let scripts = PlannedCall::new(HandlerTarget::Scripts, failed).unwrap();
        assert_eq!(scripts.delivery_id(), None);
    }

    // The words are stored, so they are pinned; a word no release stored is
    // no state.
    #[test]
    fn a_calls_state_is_stored_and_read_by_one_word() {
        let words = CallState::ALL.map(CallState::as_str);
        assert_eq!(words, ["queued", "started", "done", "interrupted"]);
        for state in CallState::ALL {
            assert_eq!(CallState::from_stored(state.as_str()), Some(state));
        }
        assert_eq!(CallState::from_stored("finished"), None);
        assert_eq!(
            CallState::ALL.map(CallState::is_over),
            [false, false, true, true]
        );
    }
}
