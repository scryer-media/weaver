// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The queue's handler that sends webhooks.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use weaver_server_db::persistence::StateError;
use weaver_server_net_runtime::proxies::ProxyRuntime;
use weaver_server_postproc::post_processing::database::PostprocDatabase;
use weaver_server_postproc::post_processing::deliveries::{
    DeliveryCause, DeliveryOutcome, DeliveryResult, DeliveryResultQueries,
};
use weaver_server_postproc::post_processing::facts::{EventFacts, EventMessage};
use weaver_server_postproc::post_processing::handlers::{
    CallPayload, ClaimedCall, ClaimedWork, DeliveryId, EventHandler, HandlerFuture, HandlerKind,
    HandlerTarget, RaisedEvent, Retry, RunEnd, WebhookId, queue_now_ms,
};
use weaver_server_postproc::post_processing::model::{QueueEvent, ScriptEventLabel};

use crate::bounds::{
    DELIVERIES_AT_ONCE, MAX_ATTEMPTS, MAX_OWED, MAX_OWED_FOR, RETRY_AFTER, ROUTE_RETRY_AFTER,
};
use crate::model::Webhook;
use crate::sender::{Tried, send};
use crate::store::{self, Subscriptions};

pub(crate) struct WebhookHandler<D> {
    pub db: D,
    pub proxies: Arc<ProxyRuntime>,
    // Whom each event goes to, kept in step with the rows by the service.
    subscriptions: Mutex<Arc<Subscriptions>>,
}

impl<D: PostprocDatabase> WebhookHandler<D> {
    pub(crate) fn new(db: D, proxies: Arc<ProxyRuntime>) -> Result<Self, StateError> {
        let subscriptions = Mutex::new(Arc::new(store::subscriptions(&db)?));
        Ok(Self {
            db,
            proxies,
            subscriptions,
        })
    }

    // Read whom each event goes to again, after a webhook was changed.
    pub(crate) fn refresh(&self) -> Result<(), StateError> {
        let read = Arc::new(store::subscriptions(&self.db)?);
        *self
            .subscriptions
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = read;
        Ok(())
    }

    fn subscriptions(&self) -> Arc<Subscriptions> {
        self.subscriptions
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }
}

// The event `raised` is, when it is one of the queue's.
fn queue_event(raised: &RaisedEvent) -> Option<QueueEvent> {
    match raised.context.event {
        ScriptEventLabel::Queue(event) => Some(event),
        ScriptEventLabel::PostProcessing
        | ScriptEventLabel::Scan
        | ScriptEventLabel::Scheduler(_)
        | ScriptEventLabel::Feed(_)
        | ScriptEventLabel::Rule => None,
    }
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

// Tells the log's rows of dropped events apart: they were never queued, so
// they have no delivery id.
fn random_id() -> Result<String, StateError> {
    let mut bytes = [0_u8; 8];
    getrandom::fill(&mut bytes).map_err(StateError::NoRandomBytes)?;
    Ok(format!("{:016x}", u64::from_be_bytes(bytes)))
}

pub(crate) async fn blocking<T: Send + 'static>(
    task: impl FnOnce() -> Result<T, StateError> + Send + 'static,
) -> Result<T, StateError> {
    tokio::task::spawn_blocking(task)
        .await
        .map_err(|error| StateError::Database(error.to_string()))?
}

impl<D: PostprocDatabase> EventHandler for WebhookHandler<D> {
    fn kind(&self) -> HandlerKind {
        HandlerKind::Webhook
    }

    fn possible(&self) -> bool {
        !self.subscriptions().by_event.is_empty()
    }

    fn targets(&self, raised: &RaisedEvent) -> Result<Vec<HandlerTarget>, StateError> {
        let subscriptions = self.subscriptions();
        Ok(queue_event(raised)
            .and_then(|event| subscriptions.by_event.get(&event))
            .into_iter()
            .flatten()
            .map(|webhook| HandlerTarget::Webhook(*webhook))
            .collect())
    }

    fn payload(&self, raised: &RaisedEvent) -> Result<CallPayload, StateError> {
        raised
            .facts
            .stored()
            .map(CallPayload::Facts)
            .map_err(|error| StateError::Database(error.to_string()))
    }

    fn owed_limit(&self) -> Option<u32> {
        Some(MAX_OWED)
    }

    fn overflowed(
        &self,
        target: HandlerTarget,
        raised: &RaisedEvent,
        now_ms: i64,
    ) -> Result<(), StateError> {
        let (HandlerTarget::Webhook(webhook), Some(event)) = (target, queue_event(raised)) else {
            return Ok(());
        };
        let Some(name) = self.subscriptions().names.get(&webhook).cloned() else {
            return Ok(());
        };
        self.db.record_delivery(&DeliveryResult {
            id: format!("webhook-dropped-{}-{}", webhook.0, random_id()?),
            webhook,
            name,
            job_id: raised.context.job_id,
            event,
            outcome: DeliveryOutcome::Dropped,
            cause: Some(DeliveryCause::QueueFull),
            status_code: None,
            attempts: 0,
            duration_ms: None,
            finished_at_epoch_ms: now_ms,
        })
    }

    fn concurrency(&self) -> Result<usize, StateError> {
        Ok(DELIVERIES_AT_ONCE)
    }

    fn run(&self, call: ClaimedCall) -> HandlerFuture<Result<RunEnd, StateError>> {
        let (db, proxies) = (self.db.clone(), self.proxies.clone());
        Box::pin(async move {
            let ClaimedWork::Delivery {
                id,
                webhook,
                facts,
                attempts,
                raised_at_ms,
            } = call.work
            else {
                return Ok(RunEnd::Finished);
            };
            let owed = Owed {
                id,
                job_id: call.job_id,
                event: call.event,
                facts,
                attempts,
                raised_at_ms,
            };
            deliver(db, proxies, webhook, owed).await
        })
    }
}

// One event owed to a webhook.
struct Owed {
    id: DeliveryId,
    job_id: Option<u64>,
    event: QueueEvent,
    facts: Vec<u8>,
    attempts: u32,
    raised_at_ms: i64,
}

async fn deliver<D: PostprocDatabase>(
    db: D,
    proxies: Arc<ProxyRuntime>,
    id: WebhookId,
    owed: Owed,
) -> Result<RunEnd, StateError> {
    let read = db.clone();
    // Turned off or removed as this was claimed: it is sent nothing.
    let Some(webhook) = blocking(move || store::webhook(&read, id))
        .await?
        .filter(|webhook| webhook.enabled)
    else {
        return Ok(RunEnd::Finished);
    };
    let now_ms = queue_now_ms(&db);
    if now_ms.saturating_sub(owed.raised_at_ms) > millis(MAX_OWED_FOR) {
        let expired = Tried::Failed {
            cause: DeliveryCause::Expired,
            status: None,
        };
        return end(db, webhook, owed, expired, None).await;
    }
    let told = EventFacts::read_stored(&owed.facts)
        .ok()
        .and_then(|facts| facts.told().ok());
    let Some(told) = told else {
        let unreadable = Tried::Failed {
            cause: DeliveryCause::Internal,
            status: None,
        };
        return end(db, webhook, owed, unreadable, None).await;
    };
    let message = EventMessage {
        event: owed.event,
        raised_at_ms: owed.raised_at_ms,
        delivery_id: owed.id.as_str(),
        facts: &told,
    };
    let (tried, took) = send(&proxies, &webhook, &message, now_ms).await;
    end(db, webhook, owed, tried, Some(took)).await
}

// Put the delivery off, or record how it ended. `took` is none where nothing
// was tried.
async fn end<D: PostprocDatabase>(
    db: D,
    webhook: Webhook,
    owed: Owed,
    tried: Tried,
    took: Option<Duration>,
) -> Result<RunEnd, StateError> {
    let now_ms = queue_now_ms(&db);
    let attempts = match tried {
        Tried::RouteDown(_) => owed.attempts,
        Tried::Delivered(_) | Tried::Again { .. } | Tried::Failed { .. } => {
            owed.attempts.saturating_add(u32::from(took.is_some()))
        }
    };
    let (outcome, cause, status) = match tried {
        Tried::RouteDown(cause) => {
            return Ok(RunEnd::Retry(Retry {
                due_at_ms: now_ms.saturating_add(millis(ROUTE_RETRY_AFTER)),
                attempts,
                cause,
                status_code: None,
            }));
        }
        Tried::Delivered(status) => (DeliveryOutcome::Delivered, None, Some(status)),
        Tried::Failed { cause, status } => (DeliveryOutcome::Failed, Some(cause), status),
        Tried::Again {
            cause,
            status,
            after,
        } => {
            let next = usize::try_from(attempts)
                .ok()
                .and_then(|attempts| RETRY_AFTER.get(attempts.saturating_sub(1)));
            if let Some(wait) = next.filter(|_| attempts < MAX_ATTEMPTS) {
                let wait = after.map_or(*wait, |after| after.max(*wait));
                return Ok(RunEnd::Retry(Retry {
                    due_at_ms: now_ms.saturating_add(millis(wait)),
                    attempts,
                    cause,
                    status_code: status.map(|status| status.as_u16()),
                }));
            }
            (DeliveryOutcome::Failed, Some(cause), status)
        }
    };
    if let Some(cause) = cause {
        tracing::warn!(
            webhook = webhook.id.0,
            destination = %webhook.destination,
            event = owed.event.as_str(),
            cause = cause.as_str(),
            status = status.map(|status| status.as_u16()),
            attempts,
            "a webhook was not delivered"
        );
    }
    let result = DeliveryResult {
        id: owed.id.as_str().into(),
        webhook: webhook.id,
        name: webhook.name,
        job_id: owed.job_id,
        event: owed.event,
        outcome,
        cause,
        status_code: status.map(|status| status.as_u16()),
        attempts,
        duration_ms: took.map(|took| u64::try_from(took.as_millis()).unwrap_or(u64::MAX)),
        finished_at_epoch_ms: now_ms,
    };
    blocking(move || db.record_delivery(&result)).await?;
    Ok(RunEnd::Finished)
}
