// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What the API does with webhooks. Every change to one is made here, so that
// whom each event goes to never falls behind the rows.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use weaver_server_db::persistence::StateError;
use weaver_server_net_runtime::proxies::ProxyRuntime;
use weaver_server_postproc::post_processing::database::PostprocDatabase;
use weaver_server_postproc::post_processing::deliveries::{
    DeliveryCause, DeliveryResultQueries, LoggedDelivery,
};
use weaver_server_postproc::post_processing::facts::EventMessage;
use weaver_server_postproc::post_processing::handlers::{
    DeliveryId, HandlerInstallation, WebhookId, install_handler, queue_now_ms,
};
use weaver_server_postproc::post_processing::model::QueueEvent;
use weaver_server_secrets::{
    PostProcessingSecretsQueries, SecretId, directs_secret, moved, placeholder,
};
use weaver_server_webhook_message::signature::ENCODED_SECRET_PREFIX;
use weaver_server_webhook_message::{RenderError, SecretText, Secrets, TemplateError};

use crate::bounds::{MAX_BODY_BYTES, MAX_SENT_ADDRESS_BYTES};
use crate::check::{CheckedEdit, body_escape, offered, template};
use crate::handler::{WebhookHandler, blocking};
use crate::links::{IN_TEMPLATE, LinkedEdit, LinkedTemplate, links_after, shown, sql};
use crate::model::{
    ContentType, StoredSecret, Webhook, WebhookEdit, WebhookName, WebhookRoute, WebhookSummary,
};
use crate::refusal::{TemplateField, TemplateProblem, TemplateProblemCode, WebhookRefusal};
use crate::sender::{Told, Tried, send};
use crate::{sample, store};

// What a preview shows for the id each delivery is given.
const SAMPLE_DELIVERY_ID: &str = "msg_0123456789abcdef0123456789abcdef";

// A new signing secret, as a webhook is given one: 32 bytes. Kept nowhere.
pub fn new_signing_secret() -> Result<String, StateError> {
    signing_secret_from(getrandom::fill)
}

fn signing_secret_from(
    source: impl FnOnce(&mut [u8]) -> Result<(), getrandom::Error>,
) -> Result<String, StateError> {
    let mut key = [0_u8; 32];
    source(&mut key).map_err(StateError::NoRandomBytes)?;
    Ok(format!("{ENCODED_SECRET_PREFIX}{}", STANDARD.encode(key)))
}

// A route a webhook may take.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteChoice {
    pub route: WebhookRoute,
    // The feed's name, for a feed's route.
    pub feed_name: Option<String>,
}

// What a template to be tried out is for.
#[derive(Debug, Clone)]
pub struct Preview {
    pub field: TemplateField,
    pub template: String,
    pub content_type: ContentType,
    // A fact none of them has is unknown.
    pub events: Vec<QueueEvent>,
    // The event whose sample fills it.
    pub sample: QueueEvent,
}

// What a preview shows for each secret, by the secret's id.
struct Named(HashMap<String, String>);

impl Secrets for Named {
    fn secret(&self, id: &str) -> Option<SecretText<'_>> {
        self.0.get(id).map(|text| SecretText::Shown(text))
    }
}

// An edit that could be saved as the webhooks stood when it was prepared.
pub struct PreparedWebhook {
    id: Option<WebhookId>,
    edit: WebhookEdit,
    directs_secret: bool,
}

// What came of saving a prepared edit.
pub enum Saved {
    Saved(WebhookId),
    // The webhook changed since the edit was prepared, and saved over what it
    // is now only who may change secrets may save it. Nothing was saved.
    NeedsFreshAdmin(Box<PreparedWebhook>),
}

impl PreparedWebhook {
    // Whether only who may change secrets may save it: it links a secret the
    // webhook does not link yet, or has one sent to another scheme, host or
    // port than the webhook is sent to.
    pub fn needs_fresh_admin(&self) -> bool {
        self.directs_secret
    }
}

// How a test went: delivered when there is no cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TestResult {
    pub cause: Option<DeliveryCause>,
    pub status_code: Option<u16>,
    pub duration_ms: u64,
}

// Webhooks, sent for as long as this is held.
pub struct WebhookService<D: PostprocDatabase> {
    handler: Arc<WebhookHandler<D>>,
    // Held from what a change is judged on to the read that follows its write.
    changing: Mutex<()>,
    _installed: HandlerInstallation,
}

impl<D: PostprocDatabase> WebhookService<D> {
    // Start sending the saved webhooks. Blocks on the database.
    pub fn start(db: D, proxies: Arc<ProxyRuntime>) -> Result<Self, StateError> {
        let handler = Arc::new(WebhookHandler::new(db.clone(), proxies)?);
        let installed = install_handler(&db, handler.clone());
        Ok(Self {
            handler,
            changing: Mutex::new(()),
            _installed: installed,
        })
    }

    fn db(&self) -> &D {
        &self.handler.db
    }

    // The events a webhook may be sent for.
    pub fn events() -> impl Iterator<Item = QueueEvent> {
        QueueEvent::ALL.into_iter().filter(|event| offered(*event))
    }

    // The webhooks past `after`, in the order they were added.
    pub fn list(&self, after: Option<i64>, limit: u32) -> Result<Vec<WebhookSummary>, StateError> {
        store::summaries(self.db(), after, limit)
    }

    pub fn names(&self) -> Result<Vec<WebhookName>, StateError> {
        store::names(self.db())
    }

    // A webhook as the operator edits it: its address and its body name the
    // secrets they link.
    pub fn webhook(&self, id: WebhookId) -> Result<Option<Webhook>, StateError> {
        Ok(store::webhook(self.db(), id)?.map(|mut webhook| {
            let address = match &webhook.address {
                StoredSecret::Open(address) => StoredSecret::Open(shown(&webhook, address)),
                StoredSecret::None => StoredSecret::None,
                StoredSecret::Sealed => StoredSecret::Sealed,
            };
            let body = webhook
                .body_template
                .as_ref()
                .map(|body| shown(&webhook, body));
            webhook.address = address;
            webhook.body_template = body;
            webhook
        }))
    }

    pub fn summary(&self, id: WebhookId) -> Result<WebhookSummary, StateError> {
        store::summaries(self.db(), Some(id.0.saturating_sub(1)), 1)?
            .pop()
            .filter(|webhook| webhook.id == id)
            .ok_or_else(|| WebhookRefusal::NotFound.into())
    }

    // What a webhook is owed and was sent, latest first, below `before`.
    pub fn deliveries(
        &self,
        id: WebhookId,
        before: Option<i64>,
        limit: u32,
    ) -> Result<Vec<LoggedDelivery>, StateError> {
        self.db().delivery_log(id, before, limit)
    }

    pub fn last_deliveries(
        &self,
        ids: &[WebhookId],
    ) -> Result<HashMap<WebhookId, LoggedDelivery>, StateError> {
        self.db().last_deliveries(ids)
    }

    pub fn routes(&self) -> Result<Vec<RouteChoice>, StateError> {
        let own =
            [WebhookRoute::Outbound, WebhookRoute::CrossSeedSearch].map(|route| RouteChoice {
                route,
                feed_name: None,
            });
        Ok(own
            .into_iter()
            .chain(
                store::feeds(self.db())?
                    .into_iter()
                    .map(|(id, name)| RouteChoice {
                        route: WebhookRoute::RssFeed(id),
                        feed_name: Some(name),
                    }),
            )
            .collect())
    }

    // `edit` as it would be saved, as a new webhook or over the one of `id`,
    // or what is wrong with it.
    pub fn prepare(
        &self,
        id: Option<WebhookId>,
        edit: WebhookEdit,
    ) -> Result<PreparedWebhook, StateError> {
        let (_, directs_secret) = self.checked(id, edit.clone())?;
        Ok(PreparedWebhook {
            id,
            edit,
            directs_secret,
        })
    }

    // `edit` checked against the webhooks as they stand, and whether it
    // directs a secret: see `PreparedWebhook::needs_fresh_admin`.
    fn checked(
        &self,
        id: Option<WebhookId>,
        edit: WebhookEdit,
    ) -> Result<(CheckedEdit, bool), StateError> {
        let stored = match id {
            Some(id) => Some(store::webhook(self.db(), id)?.ok_or(WebhookRefusal::NotFound)?),
            None => None,
        };
        let linked = LinkedEdit::of(self.db(), edit)?;
        let feed_known = store::feed_known(self.db(), linked.edit.route)?;
        let values = linked.whole_values(self.db())?;
        let checked = linked.checked(
            feed_known,
            &|name| {
                stored.as_ref().is_some_and(|stored| {
                    stored
                        .headers
                        .iter()
                        .any(|header| header.name.eq_ignore_ascii_case(name))
                })
            },
            &values,
        )?;
        let before: Vec<_> = stored
            .iter()
            .flat_map(|stored| &stored.secrets)
            .map(|linked| SecretId::new(&linked.id))
            .collect();
        let elsewhere = stored
            .as_ref()
            .is_none_or(|stored| moved(&stored.destination, &checked.destination));
        let after = links_after(&checked, stored.as_ref());
        let directs_secret = directs_secret(&before, &after, elsewhere);
        Ok((checked, directs_secret))
    }

    // The edit is judged again over the webhook as it is now, with no other
    // change let in before it is written.
    pub fn save(&self, prepared: PreparedWebhook) -> Result<Saved, StateError> {
        let _changing = self.change();
        let (checked, directs_secret) = self.checked(prepared.id, prepared.edit.clone())?;
        if directs_secret && !prepared.directs_secret {
            return Ok(Saved::NeedsFreshAdmin(Box::new(PreparedWebhook {
                directs_secret,
                ..prepared
            })));
        }
        self.write(prepared.id, checked).map(Saved::Saved)
    }

    // Under `change`.
    fn write(&self, id: Option<WebhookId>, checked: CheckedEdit) -> Result<WebhookId, StateError> {
        let now_ms = queue_now_ms(self.db());
        let id = match id {
            Some(id) => store::update(self.db(), id, checked, now_ms).map(|()| id),
            None => store::add(self.db(), checked, now_ms),
        }?;
        self.handler.refresh()?;
        Ok(id)
    }

    fn change(&self) -> MutexGuard<'_, ()> {
        self.changing
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn changing<T>(&self, change: impl FnOnce() -> Result<T, StateError>) -> Result<T, StateError> {
        let _changing = self.change();
        let changed = change()?;
        self.handler.refresh()?;
        Ok(changed)
    }

    pub fn add(&self, edit: WebhookEdit) -> Result<WebhookId, StateError> {
        let _changing = self.change();
        self.write(None, self.checked(None, edit)?.0)
    }

    pub fn update(&self, id: WebhookId, edit: WebhookEdit) -> Result<(), StateError> {
        let _changing = self.change();
        self.write(Some(id), self.checked(Some(id), edit)?.0)
            .map(drop)
    }

    pub fn set_enabled(&self, id: WebhookId, enabled: bool) -> Result<(), StateError> {
        let now_ms = queue_now_ms(self.db());
        self.changing(|| store::set_enabled(self.db(), id, enabled, now_ms))
    }

    pub fn remove(&self, id: WebhookId) -> Result<(), StateError> {
        self.changing(|| store::remove(self.db(), id))
    }

    // `preview` filled from its sample event, or what is wrong with it. A
    // secret stands in it by its name, never by its value.
    pub fn preview(
        &self,
        preview: &Preview,
    ) -> Result<Result<String, TemplateProblem>, StateError> {
        let names: Vec<_> = placeholder::names(&preview.template, IN_TEMPLATE).collect();
        let named = sql(self.db()).secrets_named(&names)?;
        let linked = match LinkedTemplate::of(preview.template.clone(), &named) {
            Ok(linked) => linked,
            Err(problem) => return Ok(Err(problem)),
        };
        let template = match template(
            preview.field,
            &linked.stored,
            preview.content_type,
            &preview.events,
        ) {
            Ok(template) => template,
            Err(problem) => return Ok(Err(linked.as_written(problem))),
        };
        let named = Named(
            sql(self.db())
                .secret_names(&linked.links)?
                .into_iter()
                .map(|(id, name)| (id.into_string(), format!("{}{name}}}", placeholder::OPEN)))
                .collect(),
        );
        if !offered(preview.sample) {
            return Err(WebhookRefusal::EventNotOffered(preview.sample).into());
        }
        let facts = sample::facts(preview.sample)?;
        let message = EventMessage {
            event: preview.sample,
            raised_at_ms: queue_now_ms(self.db()),
            delivery_id: SAMPLE_DELIVERY_ID,
            facts: &facts,
        };
        let (escape, limit) = match preview.field {
            TemplateField::Address => (
                weaver_server_webhook_message::Escape::Url,
                MAX_SENT_ADDRESS_BYTES,
            ),
            TemplateField::Body => (body_escape(preview.content_type), MAX_BODY_BYTES),
        };
        Ok(template
            .render(&Told(&message), &named, escape, limit)
            .map_err(|error| {
                let problem = |error| TemplateProblem::of(&linked.stored, error);
                linked.as_written(match error {
                    RenderError::TooLong { limit } => problem(TemplateError::TooLong { limit }),
                    // Deleted since its name was read.
                    RenderError::NoSecret { offset } => TemplateProblem {
                        code: TemplateProblemCode::SecretUnknown,
                        offset: Some(offset),
                        limit: None,
                        filter: None,
                        name: None,
                    },
                    RenderError::Template(error) => problem(error),
                })
            }))
    }

    // Send a webhook its sample of `event` now, on its own route, whether or
    // not it is on. One try, which its log does not keep.
    pub async fn test(&self, id: WebhookId, event: QueueEvent) -> Result<TestResult, StateError> {
        if !offered(event) {
            return Err(WebhookRefusal::EventNotOffered(event).into());
        }
        let db = self.db().clone();
        let (webhook, secrets) = blocking(move || store::to_send(&db, id))
            .await?
            .ok_or(WebhookRefusal::NotFound)?;
        let facts = sample::facts(event)?;
        let delivery_id = DeliveryId::draw()?;
        let now_ms = queue_now_ms(self.db());
        let message = EventMessage {
            event,
            raised_at_ms: now_ms,
            delivery_id: delivery_id.as_str(),
            facts: &facts,
        };
        let (tried, took) = send(&self.handler.proxies, &webhook, &secrets, &message, now_ms).await;
        let (cause, status) = match tried {
            Tried::Delivered(status) => (None, Some(status)),
            Tried::RouteDown(cause) => (Some(cause), None),
            Tried::Again { cause, status, .. } | Tried::Failed { cause, status } => {
                (Some(cause), status)
            }
        };
        Ok(TestResult {
            cause,
            status_code: status.map(|status| status.as_u16()),
            duration_ms: u64::try_from(took.as_millis()).unwrap_or(u64::MAX),
        })
    }
}

#[cfg(test)]
mod tests {
    use weaver_server_webhook_message::SigningKey;

    use super::*;

    #[test]
    fn a_new_secret_is_all_that_was_drawn_or_nothing() {
        let secret = signing_secret_from(|key| {
            key.fill(0xff);
            Ok(())
        })
        .unwrap();
        assert_eq!(secret, "whsec_//////////////////////////////////////////8=");
        assert!(SigningKey::of(&secret).is_ok());
        assert!(matches!(
            signing_secret_from(|_| Err(getrandom::Error::UNEXPECTED)),
            Err(StateError::NoRandomBytes(_))
        ));
    }
}
