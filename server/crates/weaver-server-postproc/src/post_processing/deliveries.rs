// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What became of the events told to webhooks. The rows live beside the
// scripts' in the results table, in one order, and no script reader sees them.

use std::collections::HashMap;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::error::ScriptStoreFault;

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime, SqlTx};

use super::database::PostprocDatabase;
use super::handlers::{HandlerKind, WebhookId};
use super::model::{QueueEvent, ScriptEventLabel};

fn error(error: impl Into<weaver_server_db::persistence::StoreFault>) -> StateError {
    StateError::Database(error.into())
}

// How a delivery ended for good.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub enum DeliveryOutcome {
    Delivered,
    Failed,
    // It was never queued: too many were waiting for the webhook.
    Dropped,
}

impl DeliveryOutcome {
    const ALL: [Self; 3] = [Self::Delivered, Self::Failed, Self::Dropped];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Delivered => "delivered",
            Self::Failed => "failed",
            Self::Dropped => "dropped",
        }
    }

    pub fn from_persisted(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|outcome| outcome.as_str() == value)
    }
}

// Why a try, or a whole delivery, came to nothing.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub enum DeliveryCause {
    // The receiver answered with a status that is not a success.
    HttpStatus,
    NoRoute,
    RoutesChanging,
    NameUnresolved,
    AddressRefused,
    Tls,
    TimedOut,
    Connection,
    BadAddress,
    // An I2P address, on a route that does not end at an I2P proxy.
    I2pHostOffI2p,
    // Any other address, on a route that does.
    OtherHostOnI2p,
    // An I2P address over https.
    HttpsOnI2p,
    MessageTooLong,
    SecretUnreadable,
    // A linked secret holds what cannot stand where it is linked.
    SecretUnusable,
    QueueFull,
    // It was owed longer than a delivery may be.
    Expired,
    // Weaver itself could not get as far as sending.
    Internal,
}

impl DeliveryCause {
    const ALL: [Self; 18] = [
        Self::HttpStatus,
        Self::NoRoute,
        Self::RoutesChanging,
        Self::NameUnresolved,
        Self::AddressRefused,
        Self::Tls,
        Self::TimedOut,
        Self::Connection,
        Self::BadAddress,
        Self::I2pHostOffI2p,
        Self::OtherHostOnI2p,
        Self::HttpsOnI2p,
        Self::MessageTooLong,
        Self::SecretUnreadable,
        Self::SecretUnusable,
        Self::QueueFull,
        Self::Expired,
        Self::Internal,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::HttpStatus => "http_status",
            Self::NoRoute => "no_route",
            Self::RoutesChanging => "routes_changing",
            Self::NameUnresolved => "name_unresolved",
            Self::AddressRefused => "address_refused",
            Self::Tls => "tls",
            Self::TimedOut => "timed_out",
            Self::Connection => "connection",
            Self::BadAddress => "bad_address",
            Self::I2pHostOffI2p => "i2p_host_off_i2p",
            Self::OtherHostOnI2p => "other_host_on_i2p",
            Self::HttpsOnI2p => "https_on_i2p",
            Self::MessageTooLong => "message_too_long",
            Self::SecretUnreadable => "secret_unreadable",
            Self::SecretUnusable => "secret_unusable",
            Self::QueueFull => "queue_full",
            Self::Expired => "expired",
            Self::Internal => "internal",
        }
    }

    pub fn from_persisted(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|cause| cause.as_str() == value)
    }

    // Whether it says the route could carry nothing, not that a try failed.
    pub fn is_route(self) -> bool {
        match self {
            Self::NoRoute | Self::RoutesChanging => true,
            Self::HttpStatus
            | Self::NameUnresolved
            | Self::AddressRefused
            | Self::Tls
            | Self::TimedOut
            | Self::Connection
            | Self::BadAddress
            | Self::I2pHostOffI2p
            | Self::OtherHostOnI2p
            | Self::HttpsOnI2p
            | Self::MessageTooLong
            | Self::SecretUnreadable
            | Self::SecretUnusable
            | Self::QueueFull
            | Self::Expired
            | Self::Internal => false,
        }
    }
}

// What became of one event for one webhook.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DeliveryResult {
    // The id the receiver was given.
    pub id: String,
    pub webhook: WebhookId,
    // The webhook's name when it was recorded.
    pub name: String,
    pub job_id: Option<u64>,
    pub event: QueueEvent,
    pub outcome: DeliveryOutcome,
    // Why it was not delivered; none for one that was.
    pub cause: Option<DeliveryCause>,
    // The receiver's last answer, when it gave one.
    pub status_code: Option<u16>,
    pub attempts: u32,
    // How long the last try took.
    pub duration_ms: Option<u64>,
    pub finished_at_epoch_ms: i64,
}

// One recorded delivery, at its place in the order results were recorded.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RecordedDelivery {
    pub seq: i64,
    pub result: DeliveryResult,
}

// How many results are kept for each webhook.
pub const DELIVERIES_KEPT: u32 = 200;
// How many past that one insert deletes.
const DELIVERIES_PRUNED_AT_ONCE: u32 = 256;
// How long a delivery whose handler could not say how it ended waits.
pub(super) const HANDLER_FAULT_DELAY_MS: i64 = 60_000;

pub trait DeliveryResultQueries {
    fn record_delivery(&self, result: &DeliveryResult) -> Result<(), StateError>;
    fn deliveries(
        &self,
        webhook: WebhookId,
        before: Option<i64>,
        limit: u32,
    ) -> Result<Vec<RecordedDelivery>, StateError>;
    fn delivery_log(
        &self,
        webhook: WebhookId,
        before: Option<i64>,
        limit: u32,
    ) -> Result<Vec<LoggedDelivery>, StateError>;
    fn last_deliveries(
        &self,
        webhooks: &[WebhookId],
    ) -> Result<HashMap<WebhookId, LoggedDelivery>, StateError>;
}

// Where a delivery stands: ended, or still owed.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub enum DeliveryState {
    // Not tried yet.
    Waiting,
    // Its route could not carry the last try.
    WaitingForRoute,
    // A try failed, and another is to come.
    Retrying,
    Ended(DeliveryOutcome),
}

// One line of a webhook's log.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct LoggedDelivery {
    // Its place in the log. An owed one is given a new place as it ends.
    pub seq: i64,
    // When it was raised while it is owed, and when it ended after.
    pub at_epoch_ms: i64,
    pub event: QueueEvent,
    pub state: DeliveryState,
    pub cause: Option<DeliveryCause>,
    pub status_code: Option<u16>,
    pub attempts: u32,
    pub duration_ms: Option<u64>,
}

// The most lines one read of a log returns.
pub const DELIVERY_LOG_PAGE: u32 = 200;

impl<D: PostprocDatabase> DeliveryResultQueries for D {
    // Record how a delivery ended, and drop the webhook's oldest results
    // past the number kept.
    fn record_delivery(&self, result: &DeliveryResult) -> Result<(), StateError> {
        let datastore = self.datastore();
        let result = result.clone();
        let job_id = result
            .job_id
            .map(i64::try_from)
            .transpose()
            .map_err(error)?;
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::RecordDelivery, |tx| {
                let result = result.clone();
                Box::pin(async move {
                    let kind = HandlerKind::Webhook.as_str();
                    // The sequence is the lock a webhook's removal takes too,
                    // so no result is left behind one that is gone.
                    let seq = tx
                        .fetch_optional(
                            "UPDATE script_output_state SET next_seq = next_seq + 1 WHERE singleton = 1 RETURNING next_seq",
                            &[],
                        )
                        .await?
                        .ok_or(ScriptStoreFault::NoOutputState)?
                        .i64("next_seq")?;
                    if tx
                        .fetch_optional(
                            "SELECT id FROM webhooks WHERE id = {}",
                            &[SqlArg::I64(result.webhook.0)],
                        )
                        .await?
                        .is_none()
                    {
                        return Ok(());
                    }
                    // One result for an id: a delivery recorded just before
                    // its end was not written to the queue is recorded again.
                    tx.execute(
                        "INSERT INTO script_outputs (id, job_id, event, script, status, seq, raw_bytes, truncated, output, stored_bytes, result_json, created_at, handler, handler_id, cause, status_code, attempts, duration_ms) VALUES ({}, {}, {}, {}, {}, {}, 0, {}, {}, 0, '', {}, {}, {}, {}, {}, {}, {}) ON CONFLICT (id) DO UPDATE SET status = excluded.status, seq = excluded.seq, created_at = excluded.created_at, cause = excluded.cause, status_code = excluded.status_code, attempts = excluded.attempts, duration_ms = excluded.duration_ms",
                        &[
                            SqlArg::Text(result.id),
                            SqlArg::OptI64(job_id),
                            SqlArg::Text(ScriptEventLabel::Queue(result.event).to_string()),
                            SqlArg::Text(result.name),
                            SqlArg::Text(result.outcome.as_str().into()),
                            SqlArg::I64(seq),
                            SqlArg::Bool(false),
                            SqlArg::Bytes(Vec::new()),
                            SqlArg::I64(result.finished_at_epoch_ms),
                            SqlArg::Text(kind.into()),
                            SqlArg::I64(result.webhook.0),
                            SqlArg::OptText(result.cause.map(|cause| cause.as_str().into())),
                            SqlArg::OptI32(result.status_code.map(i32::from)),
                            SqlArg::I32(i32::try_from(result.attempts).unwrap_or(i32::MAX)),
                            SqlArg::OptI64(
                                result
                                    .duration_ms
                                    .map(|ms| i64::try_from(ms).unwrap_or(i64::MAX)),
                            ),
                        ],
                    )
                    .await?;
                    tx.execute(
                        "DELETE FROM script_outputs WHERE id IN (SELECT id FROM script_outputs WHERE handler = {} AND handler_id = {} ORDER BY seq DESC LIMIT {} OFFSET {})",
                        &[
                            SqlArg::Text(kind.into()),
                            SqlArg::I64(result.webhook.0),
                            SqlArg::I64(i64::from(DELIVERIES_PRUNED_AT_ONCE)),
                            SqlArg::I64(i64::from(DELIVERIES_KEPT)),
                        ],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
        })
    }

    // A webhook's results, latest first. `before` continues a listing below
    // the `seq` of the last one already returned.
    fn deliveries(
        &self,
        webhook: WebhookId,
        before: Option<i64>,
        limit: u32,
    ) -> Result<Vec<RecordedDelivery>, StateError> {
        let datastore = self.datastore();
        let limit = limit.min(DELIVERIES_KEPT);
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, seq, job_id, event, script, status, cause, status_code, attempts, duration_ms, created_at FROM script_outputs WHERE handler = {} AND handler_id = {} AND seq < {} ORDER BY seq DESC LIMIT {}",
                &[
                    SqlArg::Text(HandlerKind::Webhook.as_str().into()),
                    SqlArg::I64(webhook.0),
                    SqlArg::I64(before.unwrap_or(i64::MAX)),
                    SqlArg::I64(i64::from(limit)),
                ],
            )
            .await?
            .iter()
            .map(|row| delivery_from_row(row, webhook))
            .collect()
        })
    }

    // What a webhook is owed and what it was sent, in one order, latest
    // first. `before` continues below the `seq` of the last one returned.
    fn delivery_log(
        &self,
        webhook: WebhookId,
        before: Option<i64>,
        limit: u32,
    ) -> Result<Vec<LoggedDelivery>, StateError> {
        let datastore = self.datastore();
        let limit = SqlArg::I64(i64::from(limit.min(DELIVERY_LOG_PAGE)));
        let below = SqlArg::I64(before.unwrap_or(i64::MAX));
        let kind = SqlArg::Text(HandlerKind::Webhook.as_str().into());
        self.run_sql_blocking_read(async move {
            let id = SqlArg::I64(webhook.0);
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                &format!(
                    "SELECT {LOGGED} FROM (SELECT {QUEUED}, seq, created_at FROM script_event_queue WHERE handler = {{}} AND state = 'queued' AND handler_id = {{}} AND seq < {{}} ORDER BY seq DESC LIMIT {{}}) queued
                     UNION ALL SELECT {LOGGED} FROM (SELECT {QUEUED}, seq, created_at FROM script_event_queue WHERE handler = {{}} AND state = 'started' AND handler_id = {{}} AND seq < {{}} ORDER BY seq DESC LIMIT {{}}) started
                     UNION ALL SELECT {LOGGED} FROM (SELECT {FINISHED}, seq, created_at FROM script_outputs WHERE handler = {{}} AND handler_id = {{}} AND seq < {{}} ORDER BY seq DESC LIMIT {{}}) finished
                     ORDER BY seq DESC LIMIT {{}}"
                ),
                &[
                    kind.clone(),
                    id.clone(),
                    below.clone(),
                    limit.clone(),
                    kind.clone(),
                    id.clone(),
                    below.clone(),
                    limit.clone(),
                    kind,
                    id,
                    below,
                    limit.clone(),
                    limit,
                ],
            )
            .await?
            .iter()
            .map(logged_from_row)
            .collect()
        })
    }

    // How each webhook's latest delivery went: the one owed that was tried,
    // which holds the ones behind it, or else the last that ended.
    fn last_deliveries(
        &self,
        webhooks: &[WebhookId],
    ) -> Result<HashMap<WebhookId, LoggedDelivery>, StateError> {
        let datastore = self.datastore();
        let webhooks = webhooks.to_vec();
        self.run_sql_blocking_read(async move {
            let kind = SqlArg::Text(HandlerKind::Webhook.as_str().into());
            let mut last = HashMap::new();
            // The ended ones first, so that an owed one takes their place.
            for (columns, table, order) in [
                (FINISHED, "script_outputs", "ORDER BY seq DESC"),
                (
                    QUEUED,
                    "script_event_queue",
                    "AND state = 'queued' ORDER BY seq",
                ),
            ] {
                let each = format!(
                    "SELECT * FROM (SELECT {columns}, seq, created_at, handler_id FROM {table} WHERE handler = {{}} AND handler_id = {{}} {order} LIMIT 1) latest"
                );
                for chunk in webhooks.chunks(SELECTS_AT_ONCE) {
                    let args = chunk
                        .iter()
                        .flat_map(|webhook| [kind.clone(), SqlArg::I64(webhook.0)])
                        .collect::<Vec<_>>();
                    for row in SqlRuntime::fetch_all(
                        datastore.read_exec(),
                        &vec![each.as_str(); chunk.len()].join(" UNION ALL "),
                        &args,
                    )
                    .await?
                    {
                        let logged = logged_from_row(&row)?;
                        if logged.state != DeliveryState::Waiting {
                            last.insert(WebhookId(row.i64("handler_id")?), logged);
                        }
                    }
                }
            }
            Ok(last)
        })
    }
}

// How many webhooks one statement reads the latest delivery of: a compound
// select has a bounded number of parts.
const SELECTS_AT_ONCE: usize = 100;
// What a log line is read from, whichever table it is in.
const LOGGED: &str = "event, outcome, cause, status_code, attempts, duration_ms, seq, created_at";
const QUEUED: &str = "event, CAST(NULL AS TEXT) AS outcome, cause, status_code, attempts, CAST(NULL AS BIGINT) AS duration_ms";
const FINISHED: &str = "event, status AS outcome, cause, status_code, attempts, duration_ms";

// Delete what is owed to `webhook`, for one that is turned off or removed.
// The caller holds the sequence lock.
pub async fn drop_owed_tx(tx: &mut SqlTx<'_>, webhook: WebhookId) -> Result<(), StateError> {
    tx.execute(
        "DELETE FROM script_event_queue WHERE handler = {} AND state IN ('queued', 'started') AND handler_id = {}",
        &[
            SqlArg::Text(HandlerKind::Webhook.as_str().into()),
            SqlArg::I64(webhook.0),
        ],
    )
    .await?;
    Ok(())
}

// Delete everything recorded of `webhook`, for one that is removed. The
// caller holds the sequence lock.
pub async fn forget_webhook_tx(tx: &mut SqlTx<'_>, webhook: WebhookId) -> Result<(), StateError> {
    drop_owed_tx(tx, webhook).await?;
    for sql in [
        "DELETE FROM script_event_queue WHERE handler = {} AND state = 'done' AND handler_id = {}",
        "DELETE FROM script_outputs WHERE handler = {} AND handler_id = {}",
    ] {
        tx.execute(
            sql,
            &[
                SqlArg::Text(HandlerKind::Webhook.as_str().into()),
                SqlArg::I64(webhook.0),
            ],
        )
        .await?;
    }
    Ok(())
}

// The lock that orders a webhook's removal, its results and the queue.
pub async fn lock_sequence_tx(tx: &mut SqlTx<'_>) -> Result<(), StateError> {
    tx.execute(
        "UPDATE script_output_state SET next_seq = next_seq WHERE singleton = 1",
        &[],
    )
    .await?;
    Ok(())
}

fn cause_of(row: &SqlRow) -> Result<Option<DeliveryCause>, StateError> {
    row.opt_text("cause")?
        .map(|cause| {
            DeliveryCause::from_persisted(&cause)
                .ok_or_else(|| ScriptStoreFault::DeliveryCause.into())
        })
        .transpose()
}

fn logged_from_row(row: &SqlRow) -> Result<LoggedDelivery, StateError> {
    let label = row.text("event")?;
    // A result names its event as a script's does.
    let event = ScriptEventLabel::parse(&label)
        .and_then(|label| label.queue_event())
        .or_else(|| QueueEvent::from_name(&label))
        .ok_or(ScriptStoreFault::DeliveryEvent)?;
    let cause = cause_of(row)?;
    let state = match row.opt_text("outcome")? {
        Some(outcome) => DeliveryState::Ended(
            DeliveryOutcome::from_persisted(&outcome).ok_or(ScriptStoreFault::DeliveryOutcome)?,
        ),
        None => match cause {
            None => DeliveryState::Waiting,
            Some(cause) if cause.is_route() => DeliveryState::WaitingForRoute,
            Some(_) => DeliveryState::Retrying,
        },
    };
    Ok(LoggedDelivery {
        seq: row.i64("seq")?,
        at_epoch_ms: row.i64("created_at")?,
        event,
        state,
        cause,
        status_code: row
            .opt_i32("status_code")?
            .map(u16::try_from)
            .transpose()
            .map_err(error)?,
        attempts: u32::try_from(row.i32("attempts")?).map_err(error)?,
        duration_ms: row
            .opt_i64("duration_ms")?
            .map(u64::try_from)
            .transpose()
            .map_err(error)?,
    })
}

fn delivery_from_row(row: &SqlRow, webhook: WebhookId) -> Result<RecordedDelivery, StateError> {
    let label = row.text("event")?;
    let event = ScriptEventLabel::parse(&label)
        .and_then(|label| label.queue_event())
        .ok_or(ScriptStoreFault::DeliveryEvent)?;
    let outcome = DeliveryOutcome::from_persisted(&row.text("status")?)
        .ok_or(ScriptStoreFault::DeliveryOutcome)?;
    Ok(RecordedDelivery {
        seq: row.i64("seq")?,
        result: DeliveryResult {
            id: row.text("id")?,
            webhook,
            name: row.text("script")?,
            job_id: row
                .opt_i64("job_id")?
                .map(u64::try_from)
                .transpose()
                .map_err(error)?,
            event,
            outcome,
            cause: cause_of(row)?,
            status_code: row
                .opt_i32("status_code")?
                .map(u16::try_from)
                .transpose()
                .map_err(error)?,
            attempts: u32::try_from(row.i32("attempts")?).map_err(error)?,
            duration_ms: row
                .opt_i64("duration_ms")?
                .map(u64::try_from)
                .transpose()
                .map_err(error)?,
            finished_at_epoch_ms: row.i64("created_at")?,
        },
    })
}
