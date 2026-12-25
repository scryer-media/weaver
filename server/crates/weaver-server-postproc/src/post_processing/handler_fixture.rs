// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A handler that wants every event and tells a test what each one said.

use std::sync::Arc;

use serde_json::Value;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use weaver_server_db::persistence::StateError;

use super::database::PostprocDatabase;
use super::facts::EventFacts;
use super::handlers::{
    CallPayload, ClaimedCall, ClaimedWork, EventHandler, HandlerFuture, HandlerInstallation,
    HandlerKind, HandlerTarget, RaisedEvent, RunEnd, WebhookId, install_handler,
};
use super::model::QueueEvent;

#[derive(Debug, Clone, PartialEq)]
pub struct ToldEvent {
    pub event: QueueEvent,
    pub job_id: Option<u64>,
    pub facts: Value,
}

// Every event raised from here on, in the order its call ran.
pub struct ToldEvents {
    events: UnboundedReceiver<ToldEvent>,
    _installed: HandlerInstallation,
}

impl ToldEvents {
    pub fn of<D: PostprocDatabase>(db: &D) -> Self {
        let (told, events) = unbounded_channel();
        Self {
            events,
            _installed: install_handler(db, Arc::new(TellingHandler { told })),
        }
    }

    pub async fn next(&mut self) -> ToldEvent {
        self.events.recv().await.expect("the handler is installed")
    }

    // The next `event`, past any other.
    pub async fn next_of(&mut self, event: QueueEvent) -> ToldEvent {
        loop {
            let told = self.next().await;
            if told.event == event {
                return told;
            }
        }
    }
}

struct TellingHandler {
    told: UnboundedSender<ToldEvent>,
}

impl EventHandler for TellingHandler {
    fn kind(&self) -> HandlerKind {
        HandlerKind::Webhook
    }
    fn possible(&self) -> bool {
        true
    }
    fn targets(&self, _raised: &RaisedEvent) -> Result<Vec<HandlerTarget>, StateError> {
        Ok(vec![HandlerTarget::Webhook(WebhookId(1))])
    }
    fn payload(&self, raised: &RaisedEvent) -> Result<CallPayload, StateError> {
        let stored = raised.facts.stored().expect("facts can be stored");
        Ok(CallPayload::Facts(stored))
    }
    fn owed_limit(&self) -> Option<u32> {
        None
    }
    fn overflowed(
        &self,
        _target: HandlerTarget,
        _raised: &RaisedEvent,
        _now_ms: i64,
    ) -> Result<(), StateError> {
        Ok(())
    }
    fn concurrency(&self) -> Result<usize, StateError> {
        Ok(1)
    }
    fn run(&self, call: ClaimedCall) -> HandlerFuture<Result<RunEnd, StateError>> {
        if let ClaimedWork::Delivery { facts, .. } = &call.work {
            let facts = EventFacts::read_stored(facts).expect("facts are stored whole");
            let told = facts.told().expect("facts are plain values");
            // A test that is over hears no more.
            let _ = self.told.send(ToldEvent {
                event: call.event,
                job_id: call.job_id,
                facts: serde_json::to_value(told).expect("facts are plain values"),
            });
        }
        Box::pin(std::future::ready(Ok(RunEnd::Finished)))
    }
}
