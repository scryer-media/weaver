// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Webhooks: what an operator saved, and the handler that sends each event
// they asked for. The queue raises, orders, claims and retries; nothing here
// knows where an event comes from, and nothing here dials: a request goes out
// on the route the webhook names, through `routed_send`.

pub mod bounds;
mod check;
mod handler;
mod links;
pub mod model;
pub mod refusal;
mod sample;
mod sender;
mod service;
mod store;

pub use model::{
    ContentType, Credential, HeaderEdit, Method, SecretEdit, SecretSlot, StoredSecret, Webhook,
    WebhookEdit, WebhookHeader, WebhookIdentity, WebhookName, WebhookRoute, WebhookSummary,
};
pub use refusal::{
    BasicField, HeaderProblem, HeaderReason, TemplateField, TemplateProblem, TemplateProblemCode,
    WebhookRefusal, WebhookRefusalCode,
};
pub use service::{
    PreparedWebhook, Preview, RouteChoice, Saved, TestResult, WebhookService, new_signing_secret,
};
pub use store::webhook_identities;
pub use weaver_server_postproc::post_processing::deliveries::{
    DeliveryCause, DeliveryOutcome, DeliveryState, LoggedDelivery,
};
pub use weaver_server_postproc::post_processing::facts::{FactKind, fact_names};
pub use weaver_server_postproc::post_processing::handlers::WebhookId;
pub use weaver_server_postproc::post_processing::model::QueueEvent;
