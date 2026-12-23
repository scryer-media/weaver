// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What became of the events told to webhooks. The rows live beside the
// scripts' in the results table, in one order, and no script reader sees them.

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime};

use super::database::PostprocDatabase;
use super::handlers::{HandlerKind, WebhookId};
use super::model::{QueueEvent, ScriptEventLabel};

fn error(error: impl std::fmt::Display) -> StateError {
    StateError::Database(error.to_string())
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
    MessageTooLong,
    SecretUnreadable,
    QueueFull,
    // It was owed longer than a delivery may be.
    Expired,
    // Weaver itself could not get as far as sending.
    Internal,
}

impl DeliveryCause {
    const ALL: [Self; 14] = [
        Self::HttpStatus,
        Self::NoRoute,
        Self::RoutesChanging,
        Self::NameUnresolved,
        Self::AddressRefused,
        Self::Tls,
        Self::TimedOut,
        Self::Connection,
        Self::BadAddress,
        Self::MessageTooLong,
        Self::SecretUnreadable,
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
            Self::MessageTooLong => "message_too_long",
            Self::SecretUnreadable => "secret_unreadable",
            Self::QueueFull => "queue_full",
            Self::Expired => "expired",
            Self::Internal => "internal",
        }
    }

    pub fn from_persisted(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|cause| cause.as_str() == value)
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

pub trait DeliveryResultQueries {
    fn record_delivery(&self, result: &DeliveryResult) -> Result<(), StateError>;
    fn deliveries(
        &self,
        webhook: WebhookId,
        before: Option<i64>,
        limit: u32,
    ) -> Result<Vec<RecordedDelivery>, StateError>;
}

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
            SqlRuntime::run_in_transaction(&datastore, "record_delivery", |tx| {
                let result = result.clone();
                Box::pin(async move {
                    let kind = HandlerKind::Webhook.as_str();
                    let seq = tx
                        .fetch_optional(
                            "UPDATE script_output_state SET next_seq = next_seq + 1 WHERE singleton = 1 RETURNING next_seq",
                            &[],
                        )
                        .await?
                        .ok_or_else(|| error("script output state is missing"))?
                        .i64("next_seq")?;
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
}

fn delivery_from_row(row: &SqlRow, webhook: WebhookId) -> Result<RecordedDelivery, StateError> {
    let label = row.text("event")?;
    let event = label
        .strip_prefix("queue:")
        .and_then(QueueEvent::from_name)
        .ok_or_else(|| error("a recorded delivery names no known event"))?;
    let outcome = DeliveryOutcome::from_persisted(&row.text("status")?)
        .ok_or_else(|| error("a recorded delivery has no known outcome"))?;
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
            cause: row
                .opt_text("cause")?
                .map(|cause| {
                    DeliveryCause::from_persisted(&cause)
                        .ok_or_else(|| error("a recorded delivery has no known cause"))
                })
                .transpose()?,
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
