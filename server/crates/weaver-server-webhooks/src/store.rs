// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The saved webhooks. Reads name their columns: only what sends a webhook or
// edits it opens its secrets.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::store_fault::WebhookColumn;

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::encryption::{EncryptionKey, decrypt_value, seal_value};
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRow, SqlRuntime, SqlTx, is_foreign_key_violation, max_rows_for_tx,
};
use weaver_server_postproc::post_processing::database::PostprocDatabase;
use weaver_server_postproc::post_processing::deliveries::{
    drop_owed_tx, forget_webhook_tx, lock_sequence_tx,
};
use weaver_server_postproc::post_processing::handlers::WebhookId;
use weaver_server_postproc::post_processing::model::QueueEvent;

use weaver_server_secrets::store::secrets_exist_tx;
use weaver_server_secrets::{
    PostProcessingSecretsQueries, SecretId, SecretRef, SecretValues, placeholder,
};

use crate::bounds::{MAX_ROUTES_OFFERED, MAX_WEBHOOKS};
use crate::check::CheckedEdit;
use crate::links::{IN_HEADER, sql};
use crate::model::{
    ContentType, Credential, HeaderEdit, Method, SecretEdit, SecretSlot, StoredSecret, Webhook,
    WebhookEdit, WebhookHeader, WebhookIdentity, WebhookName, WebhookRoute, WebhookSummary,
};
use crate::refusal::WebhookRefusal;

// The id last given to a webhook, in the settings table: one that is removed
// leaves its id, which its deliveries go by, to no other.
const LAST_ID_KEY: &str = "webhooks_last_id";

fn corrupt(what: WebhookColumn) -> StateError {
    what.into()
}

fn seal(key: Option<&EncryptionKey>, secret: &str) -> Result<String, StateError> {
    let key = key
        .filter(|key| !key.is_ephemeral())
        .ok_or(WebhookRefusal::KeyNotKept)?;
    Ok(seal_value(key, secret)?)
}

fn open(key: Option<&EncryptionKey>, stored: Option<String>) -> StoredSecret {
    match stored {
        None => StoredSecret::None,
        Some(stored) => key
            .and_then(|key| decrypt_value(key, &stored).ok())
            .map_or(StoredSecret::Sealed, StoredSecret::Open),
    }
}

// What an edit writes over a secret, sealed: none leaves it.
#[derive(Clone)]
enum SealedEdit {
    Keep,
    Write(Option<String>),
}

impl SealedEdit {
    fn of(key: Option<&EncryptionKey>, edit: &SecretEdit) -> Result<Self, StateError> {
        Ok(match edit {
            SecretEdit::Keep => Self::Keep,
            // The row that links it is all there is of a linked one.
            SecretEdit::Clear | SecretEdit::Link(_) => Self::Write(None),
            SecretEdit::Set(secret) => Self::Write(Some(seal(key, secret)?)),
        })
    }

    fn keeps(&self) -> bool {
        match self {
            Self::Keep => true,
            Self::Write(_) => false,
        }
    }
}

// An edit with everything in it that is secret sealed.
#[derive(Clone)]
struct SealedWebhook {
    edit: WebhookEdit,
    destination: String,
    address: String,
    password: SealedEdit,
    signing_secret: SealedEdit,
    links: BTreeSet<(SecretSlot, SecretId)>,
}

impl SealedWebhook {
    fn of(key: Option<&EncryptionKey>, checked: CheckedEdit) -> Result<Self, StateError> {
        let CheckedEdit {
            mut edit,
            destination,
            links,
        } = checked;
        for header in &mut edit.headers {
            if let Some(value) = &mut header.value {
                *value = seal(key, value)?;
            }
        }
        Ok(Self {
            address: seal(key, &std::mem::take(&mut edit.address))?,
            password: SealedEdit::of(
                key,
                &std::mem::replace(&mut edit.password, SecretEdit::Keep),
            )?,
            signing_secret: SealedEdit::of(
                key,
                &std::mem::replace(&mut edit.signing_secret, SecretEdit::Keep),
            )?,
            edit,
            destination,
            links: links.into_iter().collect(),
        })
    }

    // The columns an edit always writes, in the order of `COLUMNS`.
    fn args(&self) -> Vec<SqlArg> {
        vec![
            SqlArg::Text(self.edit.name.clone()),
            SqlArg::I64(i64::from(self.edit.enabled)),
            SqlArg::Text(self.edit.method.as_str().into()),
            SqlArg::Text(self.address.clone()),
            SqlArg::Text(self.destination.clone()),
            SqlArg::Text(self.edit.route.kind().as_str().into()),
            SqlArg::OptI64(self.edit.route.feed().map(i64::from)),
            SqlArg::Text(self.edit.content_type.as_str().into()),
            SqlArg::OptText(self.edit.body_template.clone()),
            SqlArg::OptText(self.edit.username.clone()),
        ]
    }
}

// Whom each event is sent to, by the id and name of each enabled webhook.
#[derive(Debug, Default)]
pub(crate) struct Subscriptions {
    pub by_event: HashMap<QueueEvent, Vec<WebhookId>>,
    pub names: HashMap<WebhookId, String>,
}

pub(crate) fn subscriptions<D: PostprocDatabase>(db: &D) -> Result<Subscriptions, StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        let mut subscriptions = Subscriptions::default();
        for row in SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT webhooks.id AS id, webhooks.name AS name, webhook_events.event AS event FROM webhooks JOIN webhook_events ON webhook_events.webhook_id = webhooks.id WHERE webhooks.enabled = 1 ORDER BY webhooks.id",
            &[],
        )
        .await?
        {
            let id = WebhookId(row.i64("id")?);
            // An event this version does not know is not raised either.
            if let Some(event) = QueueEvent::from_name(&row.text("event")?) {
                subscriptions.by_event.entry(event).or_default().push(id);
            }
            subscriptions.names.insert(id, row.text("name")?);
        }
        Ok(subscriptions)
    })
}

fn events_of(rows: &[SqlRow]) -> Result<BTreeMap<i64, Vec<QueueEvent>>, StateError> {
    let mut events = BTreeMap::<i64, Vec<QueueEvent>>::new();
    for row in rows {
        if let Some(event) = QueueEvent::from_name(&row.text("event")?) {
            events
                .entry(row.i64("webhook_id")?)
                .or_default()
                .push(event);
        }
    }
    for events in events.values_mut() {
        events.sort_by_key(|event| *event as i32);
    }
    Ok(events)
}

// The webhooks past `after`, in the order they were added.
pub(crate) fn summaries<D: PostprocDatabase>(
    db: &D,
    after: Option<i64>,
    limit: u32,
) -> Result<Vec<WebhookSummary>, StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        let page = [
            SqlArg::I64(after.unwrap_or(0)),
            SqlArg::I64(i64::from(limit)),
        ];
        let rows = SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT id, name, enabled, destination FROM webhooks WHERE id > {} ORDER BY id LIMIT {}",
            &page,
        )
        .await?;
        let mut events = events_of(
            &SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT webhook_id, event FROM webhook_events WHERE webhook_id IN (SELECT id FROM webhooks WHERE id > {} ORDER BY id LIMIT {})",
                &page,
            )
            .await?,
        )?;
        rows.iter()
            .map(|row| {
                let id = row.i64("id")?;
                Ok(WebhookSummary {
                    id: WebhookId(id),
                    name: row.text("name")?,
                    enabled: row.i64("enabled")? != 0,
                    destination: row.text("destination")?,
                    events: events.remove(&id).unwrap_or_default(),
                })
            })
            .collect()
    })
}

pub(crate) fn names<D: PostprocDatabase>(db: &D) -> Result<Vec<WebhookName>, StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT id, name FROM webhooks ORDER BY id LIMIT {}",
            &[SqlArg::I64(i64::from(MAX_WEBHOOKS))],
        )
        .await?
        .iter()
        .map(|row| {
            Ok(WebhookName {
                id: WebhookId(row.i64("id")?),
                name: row.text("name")?,
            })
        })
        .collect()
    })
}

// What of every webhook diagnostics must not say.
pub fn webhook_identities<D: PostprocDatabase>(db: &D) -> Result<Vec<WebhookIdentity>, StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT id, name, destination, username FROM webhooks ORDER BY id LIMIT {}",
            &[SqlArg::I64(i64::from(MAX_WEBHOOKS))],
        )
        .await?
        .iter()
        .map(|row| {
            Ok(WebhookIdentity {
                id: WebhookId(row.i64("id")?),
                name: row.text("name")?,
                destination: row.text("destination")?,
                username: row.opt_text("username")?,
            })
        })
        .collect()
    })
}

pub(crate) fn webhook<D: PostprocDatabase>(
    db: &D,
    id: WebhookId,
) -> Result<Option<Webhook>, StateError> {
    let datastore = db.datastore();
    let key = db.encryption_key().cloned();
    db.run_sql_blocking_read(async move {
        let key = key.as_ref();
        let arg = [SqlArg::I64(id.0)];
        let Some(row) = SqlRuntime::fetch_optional(
            datastore.read_exec(),
            "SELECT name, enabled, method, address, destination, route_kind, route_feed, content_type, body_template, username, password, signing_secret FROM webhooks WHERE id = {}",
            &arg,
        )
        .await?
        else {
            return Ok(None);
        };
        let headers = SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT name, value FROM webhook_headers WHERE webhook_id = {} ORDER BY position",
            &arg,
        )
        .await?;
        let mut events = events_of(
            &SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT webhook_id, event FROM webhook_events WHERE webhook_id = {}",
                &arg,
            )
            .await?,
        )?;
        let mut secrets = BTreeMap::new();
        let mut whole = BTreeMap::new();
        for row in SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT webhook_secrets.slot AS slot, secrets.id AS id, secrets.name AS name FROM webhook_secrets JOIN secrets ON secrets.id = webhook_secrets.secret_id WHERE webhook_secrets.webhook_id = {}",
            &arg,
        )
        .await?
        {
            let slot = slot_of(&row)?;
            let secret = SecretRef {
                id: row.text("id")?,
                name: row.text("name")?,
            };
            whole.insert(slot, secret.clone());
            secrets.insert(secret.id.clone(), secret);
        }
        let mut credential = |slot, stored| match whole.remove(&slot) {
            Some(secret) => Credential::Linked(secret),
            None => Credential::Typed(open(key, stored)),
        };
        let feed = row
            .opt_i64("route_feed")?
            .map(u32::try_from)
            .transpose()
            .map_err(|_| corrupt(WebhookColumn::Feed))?;
        Ok(Some(Webhook {
            id,
            name: row.text("name")?,
            enabled: row.i64("enabled")? != 0,
            events: events.remove(&id.0).unwrap_or_default(),
            method: Method::from_persisted(&row.text("method")?).ok_or_else(|| corrupt(WebhookColumn::Method))?,
            address: open(key, Some(row.text("address")?)),
            destination: row.text("destination")?,
            route: WebhookRoute::from_persisted(&row.text("route_kind")?, feed)
                .ok_or_else(|| corrupt(WebhookColumn::Route))?,
            content_type: ContentType::from_persisted(&row.text("content_type")?)
                .ok_or_else(|| corrupt(WebhookColumn::ContentType))?,
            body_template: row.opt_text("body_template")?,
            headers: headers
                .iter()
                .map(|row| {
                    Ok(WebhookHeader {
                        name: row.text("name")?,
                        value: open(key, Some(row.text("value")?)),
                    })
                })
                .collect::<Result<_, StateError>>()?,
            username: row.opt_text("username")?,
            password: credential(SecretSlot::Password, row.opt_text("password")?),
            signing_secret: credential(SecretSlot::Signing, row.opt_text("signing_secret")?),
            secrets: secrets.into_values().collect(),
        }))
    })
}

fn slot_of(row: &SqlRow) -> Result<SecretSlot, StateError> {
    SecretSlot::from_persisted(&row.text("slot")?).ok_or_else(|| corrupt(WebhookColumn::SecretSlot))
}

// A webhook with what the secrets it links hold.
pub(crate) fn to_send<D: PostprocDatabase>(
    db: &D,
    id: WebhookId,
) -> Result<Option<(Webhook, SecretValues)>, StateError> {
    let Some(webhook) = webhook(db, id)? else {
        return Ok(None);
    };
    let ids: Vec<_> = webhook
        .secrets
        .iter()
        .map(|secret| SecretId::new(secret.id.as_str()))
        .collect();
    let values = sql(db).secret_values(&ids)?;
    Ok(Some((webhook, values)))
}

// Whether the feed whose route a webhook takes exists; true for another kind
// of route.
pub(crate) fn feed_known<D: PostprocDatabase>(
    db: &D,
    route: WebhookRoute,
) -> Result<bool, StateError> {
    let Some(feed) = route.feed() else {
        return Ok(true);
    };
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        Ok(SqlRuntime::fetch_optional(
            datastore.read_exec(),
            FEED_SQL,
            &[SqlArg::I64(i64::from(feed))],
        )
        .await?
        .is_some())
    })
}

const FEED_SQL: &str = "SELECT id FROM rss_feeds WHERE id = {}";

// The feeds whose route a webhook may take, by name.
pub(crate) fn feeds<D: PostprocDatabase>(db: &D) -> Result<Vec<(u32, String)>, StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT id, name FROM rss_feeds ORDER BY name, id LIMIT {}",
            &[SqlArg::I64(i64::from(MAX_ROUTES_OFFERED))],
        )
        .await?
        .iter()
        .map(|row| {
            let id = u32::try_from(row.i64("id")?).map_err(|_| corrupt(WebhookColumn::Feed))?;
            Ok((id, row.text("name")?))
        })
        .collect()
    })
}

// The feed is looked for under the lock its deletion takes, so none is
// deleted between the look and the write.
async fn require_feed(tx: &mut SqlTx<'_>, route: WebhookRoute) -> Result<(), StateError> {
    if let Some(feed) = route.feed()
        && tx
            .fetch_optional(FEED_SQL, &[SqlArg::I64(i64::from(feed))])
            .await?
            .is_none()
    {
        return Err(WebhookRefusal::RouteUnknown.into());
    }
    Ok(())
}

// The secrets a webhook links, in place of those stored. `kept_headers` are
// the sealed values of the headers the edit kept.
async fn write_links(
    tx: &mut SqlTx<'_>,
    id: i64,
    key: Option<&EncryptionKey>,
    edit: &SealedWebhook,
    kept_headers: &[String],
) -> Result<(), StateError> {
    let mut stored = BTreeSet::new();
    for row in tx
        .fetch_all(
            "SELECT slot, secret_id FROM webhook_secrets WHERE webhook_id = {}",
            &[SqlArg::I64(id)],
        )
        .await?
    {
        stored.insert((slot_of(&row)?, SecretId::new(row.text("secret_id")?)));
    }
    let mut links = edit.links.clone();
    let mut keeps_headers = false;
    for sealed in kept_headers {
        match open(key, Some(sealed.clone())) {
            StoredSecret::Open(value) => links.extend(
                placeholder::ids(&value, IN_HEADER).map(|secret| (SecretSlot::Header, secret)),
            ),
            // What it links cannot be read out of it.
            StoredSecret::Sealed => keeps_headers = true,
            StoredSecret::None => {}
        }
    }
    links.extend(
        stored
            .iter()
            .filter(|(slot, _)| match slot {
                SecretSlot::Address | SecretSlot::Body => false,
                SecretSlot::Header => keeps_headers,
                SecretSlot::Password => edit.password.keeps(),
                SecretSlot::Signing => edit.signing_secret.keeps(),
            })
            .cloned(),
    );
    if links == stored {
        return Ok(());
    }
    for (slot, secret) in links.difference(&stored) {
        if !secrets_exist_tx(tx, &[secret.as_str().to_owned()]).await? {
            return Err(WebhookRefusal::SecretUnknown(*slot).into());
        }
    }
    tx.execute(
        "DELETE FROM webhook_secrets WHERE webhook_id = {}",
        &[SqlArg::I64(id)],
    )
    .await?;
    let links: Vec<_> = links.into_iter().collect();
    for links in links.chunks(max_rows_for_tx(tx, 3)) {
        let rows = vec!["({}, {}, {})"; links.len()].join(", ");
        let args: Vec<_> = links
            .iter()
            .flat_map(|(slot, secret)| {
                [
                    SqlArg::I64(id),
                    SqlArg::Text(slot.as_str().into()),
                    SqlArg::Text(secret.as_str().into()),
                ]
            })
            .collect();
        tx.execute(
            &format!("INSERT INTO webhook_secrets (webhook_id, slot, secret_id) VALUES {rows}"),
            &args,
        )
        .await
        .map_err(|error| match links.first() {
            // One was deleted since it was looked for.
            Some((slot, _)) if is_foreign_key_violation(&error) => {
                WebhookRefusal::SecretUnknown(*slot).into()
            }
            Some(_) | None => error,
        })?;
    }
    Ok(())
}

// The headers and events of an edit, in place of those stored. A header with
// no value takes the one stored under its name: those taken are returned.
async fn write_lists(
    tx: &mut SqlTx<'_>,
    id: i64,
    headers: Vec<HeaderEdit>,
    events: Vec<QueueEvent>,
) -> Result<Vec<String>, StateError> {
    let mut stored = HashMap::new();
    for row in tx
        .fetch_all(
            "SELECT name, value FROM webhook_headers WHERE webhook_id = {}",
            &[SqlArg::I64(id)],
        )
        .await?
    {
        stored.insert(row.text("name")?.to_ascii_lowercase(), row.text("value")?);
    }
    for table in ["webhook_headers", "webhook_events"] {
        tx.execute(
            &format!("DELETE FROM {table} WHERE webhook_id = {{}}"),
            &[SqlArg::I64(id)],
        )
        .await?;
    }
    let mut kept = Vec::new();
    // Both lists are bounded far below what one statement may bind.
    if !headers.is_empty() {
        let rows = vec!["({}, {}, {}, {})"; headers.len()].join(", ");
        let mut args = Vec::with_capacity(headers.len() * 4);
        for (position, header) in headers.into_iter().enumerate() {
            let value = match header.value {
                Some(value) => value,
                None => {
                    let value = stored
                        .remove(&header.name.to_ascii_lowercase())
                        .ok_or_else(|| {
                            WebhookRefusal::HeaderInvalid(crate::refusal::HeaderProblem::at(
                                position,
                                crate::refusal::HeaderReason::ValueMissing,
                            ))
                        })?;
                    kept.push(value.clone());
                    value
                }
            };
            args.extend([
                SqlArg::I64(id),
                SqlArg::I64(position as i64),
                SqlArg::Text(header.name),
                SqlArg::Text(value),
            ]);
        }
        tx.execute(
            &format!(
                "INSERT INTO webhook_headers (webhook_id, position, name, value) VALUES {rows}"
            ),
            &args,
        )
        .await?;
    }
    let rows = vec!["({}, {})"; events.len()].join(", ");
    let args = events
        .into_iter()
        .flat_map(|event| [SqlArg::I64(id), SqlArg::Text(event.as_str().into())])
        .collect::<Vec<_>>();
    tx.execute(
        &format!("INSERT INTO webhook_events (webhook_id, event) VALUES {rows}"),
        &args,
    )
    .await?;
    Ok(kept)
}

pub(crate) fn add<D: PostprocDatabase>(
    db: &D,
    checked: CheckedEdit,
    now_ms: i64,
) -> Result<WebhookId, StateError> {
    let key = db.encryption_key().cloned();
    let new = SealedWebhook::of(key.as_ref(), checked)?;
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::AddWebhook, |tx| {
            let (new, key) = (new.clone(), key.clone());
            Box::pin(async move {
                lock_sequence_tx(tx).await?;
                let (kept, last) = match tx
                    .fetch_optional("SELECT COUNT(*) AS kept, MAX(id) AS last FROM webhooks", &[])
                    .await?
                {
                    Some(row) => (row.i64("kept")?, row.opt_i64("last")?.unwrap_or(0)),
                    None => (0, 0),
                };
                if kept >= i64::from(MAX_WEBHOOKS) {
                    return Err(WebhookRefusal::LimitReached.into());
                }
                require_feed(tx, new.edit.route).await?;
                let given = tx
                    .fetch_optional(
                        "SELECT value FROM settings WHERE key = {}",
                        &[SqlArg::Text(LAST_ID_KEY.into())],
                    )
                    .await?
                    .map(|row| row.text("value")?.parse::<i64>().map_err(|_| corrupt(WebhookColumn::Id)))
                    .transpose()?
                    .unwrap_or(0);
                let id = last.max(given).saturating_add(1);
                tx.execute(
                    "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                    &[
                        SqlArg::Text(LAST_ID_KEY.into()),
                        SqlArg::Text(id.to_string()),
                    ],
                )
                .await?;
                let written = |edit: &SealedEdit| match edit {
                    SealedEdit::Keep => None,
                    SealedEdit::Write(sealed) => sealed.clone(),
                };
                let mut args = new.args();
                args.extend([
                    SqlArg::OptText(written(&new.password)),
                    SqlArg::OptText(written(&new.signing_secret)),
                    SqlArg::I64(now_ms),
                    SqlArg::I64(now_ms),
                    SqlArg::I64(id),
                ]);
                tx.execute(
                    "INSERT INTO webhooks (name, enabled, method, address, destination, route_kind, route_feed, content_type, body_template, username, password, signing_secret, created_at, updated_at, id) VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
                    &args,
                )
                .await?;
                let kept =
                    write_lists(tx, id, new.edit.headers.clone(), new.edit.events.clone()).await?;
                write_links(tx, id, key.as_ref(), &new, &kept).await?;
                Ok(WebhookId(id))
            })
        })
        .await
    })
}

// Fails with `NotFound` for one that is gone.
pub(crate) fn update<D: PostprocDatabase>(
    db: &D,
    id: WebhookId,
    checked: CheckedEdit,
    now_ms: i64,
) -> Result<(), StateError> {
    let key = db.encryption_key().cloned();
    let edit = SealedWebhook::of(key.as_ref(), checked)?;
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::UpdateWebhook, |tx| {
            let (edit, key) = (edit.clone(), key.clone());
            Box::pin(async move {
                lock_sequence_tx(tx).await?;
                require_feed(tx, edit.edit.route).await?;
                let mut args = edit.args();
                args.push(SqlArg::I64(now_ms));
                let mut sets = String::new();
                for (column, sealed) in [
                    ("password", &edit.password),
                    ("signing_secret", &edit.signing_secret),
                ] {
                    if let SealedEdit::Write(sealed) = sealed {
                        sets.push_str(&format!(", {column} = {{}}"));
                        args.push(SqlArg::OptText(sealed.clone()));
                    }
                }
                args.push(SqlArg::I64(id.0));
                let changed = tx
                    .execute(
                        &format!(
                            "UPDATE webhooks SET name = {{}}, enabled = {{}}, method = {{}}, address = {{}}, destination = {{}}, route_kind = {{}}, route_feed = {{}}, content_type = {{}}, body_template = {{}}, username = {{}}, updated_at = {{}}{sets} WHERE id = {{}}"
                        ),
                        &args,
                    )
                    .await?;
                if changed == 0 {
                    return Err(WebhookRefusal::NotFound.into());
                }
                let kept =
                    write_lists(tx, id.0, edit.edit.headers.clone(), edit.edit.events.clone())
                        .await?;
                write_links(tx, id.0, key.as_ref(), &edit, &kept).await?;
                if !edit.edit.enabled {
                    drop_owed_tx(tx, id).await?;
                }
                Ok(())
            })
        })
        .await
    })
}

// Turn a webhook on or off. What one that is turned off was owed is dropped:
// it is sent nothing more. Fails with `NotFound` for one that is gone.
pub(crate) fn set_enabled<D: PostprocDatabase>(
    db: &D,
    id: WebhookId,
    enabled: bool,
    now_ms: i64,
) -> Result<(), StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::EnableWebhook, |tx| {
            Box::pin(async move {
                lock_sequence_tx(tx).await?;
                let changed = tx
                    .execute(
                        "UPDATE webhooks SET enabled = {}, updated_at = {} WHERE id = {}",
                        &[
                            SqlArg::I64(i64::from(enabled)),
                            SqlArg::I64(now_ms),
                            SqlArg::I64(id.0),
                        ],
                    )
                    .await?;
                if changed == 0 {
                    return Err(WebhookRefusal::NotFound.into());
                }
                if !enabled {
                    drop_owed_tx(tx, id).await?;
                }
                Ok(())
            })
        })
        .await
    })
}

// Remove a webhook, with what it is owed and what is recorded of it. Fails
// with `NotFound` for one that is gone.
pub(crate) fn remove<D: PostprocDatabase>(db: &D, id: WebhookId) -> Result<(), StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::RemoveWebhook, |tx| {
            Box::pin(async move {
                lock_sequence_tx(tx).await?;
                let removed = tx
                    .execute("DELETE FROM webhooks WHERE id = {}", &[SqlArg::I64(id.0)])
                    .await?;
                if removed == 0 {
                    return Err(WebhookRefusal::NotFound.into());
                }
                forget_webhook_tx(tx, id).await
            })
        })
        .await
    })
}
