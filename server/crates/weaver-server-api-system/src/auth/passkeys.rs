// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Error, Json, Result, SimpleObject, Value};
use weaver_server_core::Database;
use weaver_server_core::auth::passkeys::{RegisterPublicKeyCredential, RelyingParty};
use weaver_server_core::auth::{PasskeyError, PasskeyRefusal, Passkeys, StoredPasskey};
use weaver_server_core::security::RuntimeSecurityConfig;

use weaver_server_api_core::auth::{graphql_error, internal_error, invalid_input};
use weaver_server_api_core::observability::{spawn_blocking_with, state_error};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_types::auth::types::BrowserOrigin;

const PASSKEYS_PAGE_DEFAULT: u32 = 50;
const PASSKEYS_PAGE_MAX: u32 = 200;

/// A passkey that signs in on one host.
#[derive(Debug, Clone, SimpleObject)]
pub struct Passkey {
    pub id: i64,
    pub name: String,
    /// The host it signs in on.
    pub host: String,
    /// When it was added, in milliseconds since 1970.
    pub added_at: f64,
    /// When it last signed in, in milliseconds since 1970.
    pub last_used_at: Option<f64>,
}

/// A passkey that waits for the browser's authenticator.
#[derive(Clone, SimpleObject)]
pub struct PasskeyRegistration {
    /// Sent back with the authenticator's answer, within five minutes.
    pub ceremony: String,
    /// The browser's `navigator.credentials.create` options, bytes in
    /// base64url.
    pub options: Json<Value>,
}

impl From<StoredPasskey> for Passkey {
    fn from(passkey: StoredPasskey) -> Self {
        Self {
            id: passkey.id,
            name: passkey.name,
            host: passkey.rp_id,
            added_at: passkey.created_at as f64 * 1000.0,
            last_used_at: passkey.last_used_at.map(|at| at as f64 * 1000.0),
        }
    }
}

pub(crate) async fn list(
    ctx: &Context<'_>,
    limit: Option<u32>,
    offset: Option<u32>,
) -> Result<Vec<Passkey>> {
    let limit = limit
        .unwrap_or(PASSKEYS_PAGE_DEFAULT)
        .clamp(1, PASSKEYS_PAGE_MAX);
    let offset = offset.unwrap_or(0);
    let passkeys = run(ctx, move |passkeys, db| passkeys.list(db, limit, offset)).await?;
    Ok(passkeys.into_iter().map(Into::into).collect())
}

pub(crate) fn available(ctx: &Context<'_>) -> bool {
    page(ctx).is_ok()
}

pub(crate) async fn start_registration(ctx: &Context<'_>) -> Result<PasskeyRegistration> {
    let origin = page(ctx).map_err(|error| refusal(error.into()))?;
    let started = run(ctx, move |passkeys, db| {
        passkeys.start_registration(db, &origin)
    })
    .await?;
    Ok(PasskeyRegistration {
        ceremony: started.ceremony.expose().to_owned(),
        options: Json(
            graphql_turbo::to_value(&started.options)
                .map_err(|_| internal_error("the passkey options could not be written"))?,
        ),
    })
}

pub(crate) async fn finish_registration(
    ctx: &Context<'_>,
    ceremony: String,
    credential: Value,
    name: String,
) -> Result<Passkey> {
    let origin = page(ctx).map_err(|error| refusal(error.into()))?;
    let credential: RegisterPublicKeyCredential = graphql_turbo::from_value(credential)
        .map_err(|_| invalid_input("the passkey answer cannot be read"))?;
    let added = run(ctx, move |passkeys, db| {
        passkeys.finish_registration(db, &origin, &ceremony, &credential, &name)
    })
    .await?;
    tracing::info!(passkey_id = added.id, "passkey added");
    Ok(added.into())
}

pub(crate) async fn rename(ctx: &Context<'_>, id: i64, name: String) -> Result<Passkey> {
    let renamed = run(ctx, move |passkeys, db| passkeys.rename(db, id, &name)).await?;
    tracing::info!(passkey_id = id, "passkey renamed");
    Ok(renamed.into())
}

pub(crate) async fn remove(ctx: &Context<'_>, id: i64) -> Result<bool> {
    let removed = run(ctx, move |passkeys, db| passkeys.remove(db, id)).await?;
    if removed {
        tracing::info!(passkey_id = id, "passkey removed");
    }
    Ok(removed)
}

// The origin of the page that asks, where that page can make a passkey that
// signs in here.
fn page(ctx: &Context<'_>) -> Result<String, PasskeyRefusal> {
    if !ctx
        .data_opt::<RuntimeSecurityConfig>()
        .is_some_and(RuntimeSecurityConfig::authenticated_access_mode)
    {
        return Err(PasskeyRefusal::NotAvailable);
    }
    ctx.data_opt::<BrowserOrigin>()
        .and_then(|origin| origin.0.clone())
        .filter(|origin| RelyingParty::from_origin(origin).is_some())
        .ok_or(PasskeyRefusal::OriginUnsupported)
}

async fn run<T: Send + 'static>(
    ctx: &Context<'_>,
    work: impl FnOnce(&Passkeys, &Database) -> Result<T, PasskeyError> + Send + 'static,
) -> Result<T> {
    let passkeys = ctx.data::<Passkeys>()?.clone();
    let db = ctx.data::<Database>()?.clone();
    spawn_blocking_with(move || work(&passkeys, &db), refusal).await
}

fn refusal(error: PasskeyError) -> Error {
    match error {
        PasskeyError::Refused(refusal) => {
            if let PasskeyRefusal::Rejected(reason) = refusal {
                tracing::info!(%reason, "passkey refused");
            }
            graphql_error(RefusalCode::Passkey(refusal.code()), refusal.message())
        }
        PasskeyError::Storage(error) => state_error(error),
        PasskeyError::Random => internal_error(error.to_string()),
    }
}
