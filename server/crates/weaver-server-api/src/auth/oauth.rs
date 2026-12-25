// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use async_graphql::{Context, Error, Result, SimpleObject};
use weaver_server_core::Database;
use weaver_server_core::auth::oauth_server::{
    ClientRefusal, OauthServer, registered_client, uri_host,
};
use weaver_server_core::auth::{ConnectedApp, OauthQueries, OauthScope};

use crate::auth::types::ApiKeyScope;
use crate::auth::{graphql_error, internal_error};
use crate::observability::{spawn_blocking_with, state_error};
use crate::refusal_code::RefusalCode;

const CONNECTED_APPS_PAGE_DEFAULT: u32 = 50;
const CONNECTED_APPS_PAGE_MAX: u32 = 200;

/// An app linked with OAuth.
#[derive(Debug, Clone, SimpleObject)]
pub struct OauthConnectedApp {
    pub grant_id: i64,
    /// The name the app registered.
    pub client_name: String,
    /// The host the app is answered at.
    pub redirect_host: String,
    pub scope: ApiKeyScope,
    /// When the app was linked, in milliseconds since 1970.
    pub linked_at: f64,
    /// When the app last renewed its access, in milliseconds since 1970.
    pub last_used_at: f64,
}

/// A registered app that asks to be linked.
#[derive(Debug, Clone, SimpleObject)]
pub struct OauthClient {
    /// The name the app registered.
    pub name: String,
}

impl From<OauthScope> for ApiKeyScope {
    fn from(scope: OauthScope) -> Self {
        match scope {
            OauthScope::Read => Self::Read,
            OauthScope::Control => Self::Control,
            OauthScope::Admin => Self::Admin,
        }
    }
}

impl From<ConnectedApp> for OauthConnectedApp {
    fn from(app: ConnectedApp) -> Self {
        Self {
            grant_id: app.grant_id,
            client_name: app.client_name,
            redirect_host: uri_host(&app.redirect_uri),
            scope: app.scope.into(),
            linked_at: app.created_at as f64 * 1000.0,
            last_used_at: app.last_used_at as f64 * 1000.0,
        }
    }
}

pub(crate) async fn connected_apps(
    ctx: &Context<'_>,
    limit: Option<u32>,
    offset: Option<u32>,
) -> Result<Vec<OauthConnectedApp>> {
    let limit = limit
        .unwrap_or(CONNECTED_APPS_PAGE_DEFAULT)
        .clamp(1, CONNECTED_APPS_PAGE_MAX);
    let offset = offset.unwrap_or(0);
    let apps = ctx
        .data::<OauthServer>()?
        .connected_apps(ctx.data::<Database>()?, limit, offset)
        .await
        .map_err(|failure| internal_error(failure.to_string()))?;
    Ok(apps.into_iter().map(Into::into).collect())
}

pub(crate) async fn client(
    ctx: &Context<'_>,
    client_id: String,
    redirect_uri: String,
) -> Result<OauthClient> {
    let client = registered_client(
        ctx.data::<Database>()?,
        Some(&client_id),
        Some(&redirect_uri),
    )
    .await
    .map_err(refusal)?;
    Ok(OauthClient { name: client.name })
}

pub(crate) async fn revoke(ctx: &Context<'_>, grant_id: i64) -> Result<bool> {
    let db = ctx.data::<Database>()?.clone();
    let revoked = spawn_blocking_with(move || db.delete_oauth_grant(grant_id), state_error).await?;
    if revoked {
        tracing::info!(grant_id, "linked app removed");
    }
    Ok(revoked)
}

fn refusal(refusal: ClientRefusal) -> Error {
    match refusal {
        ClientRefusal::UnknownClient => {
            graphql_error(RefusalCode::OauthClientUnknown, refusal.to_string())
        }
        ClientRefusal::RedirectMismatch => {
            graphql_error(RefusalCode::OauthRedirectMismatch, refusal.to_string())
        }
        ClientRefusal::Failed(_) => internal_error(refusal.to_string()),
    }
}
