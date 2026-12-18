// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Admin-only controls for the shared built-in router. Route edits and
//! router changes serialize validation and refresh. A relay can drain
//! independently of unrelated proxy edits.

mod accepted;
mod settings;
mod status;
#[cfg(test)]
mod tests;

use super::{AdminGuard, runtime};
use crate::auth::{graphql_error, invalid_input};
use accepted::{
    I2pBootstrap, I2pBootstrapInput, I2pNameInput, I2pNamesPage,
    list::{I2pListPreview, Parsed},
};
use async_graphql::{Context, Object, Result};
use settings::{I2pRouterSettings, I2pRouterSettingsInput};
use status::I2pRouterStatus;
use std::{
    io,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use weaver_i2p_router::{UnixSeconds, recovery::Clear};
use weaver_server_core::proxies::{ProxyRuntime, network_runtime::router::public_endpoint};
use weaver_server_db::persistence::i2p as store;

fn unavailable(_: io::Error) -> async_graphql::Error {
    graphql_error("I2P_STORAGE", "I2P router storage is unavailable.")
}

fn rejected(_: io::Error) -> async_graphql::Error {
    invalid_input(
        "The I2P settings are incompatible with the saved route, DNS profile or relay endpoint.",
    )
}

fn now() -> Result<UnixSeconds> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|t| UnixSeconds(t.as_secs()))
        .map_err(|_| graphql_error("INTERNAL", "Cannot read the current time."))
}

// Admit one task before detaching its lifetime from the request. A client
// disconnect can cancel a queued edit but cannot strand a committed one.
async fn mutate<F>(
    runtime: Arc<ProxyRuntime>,
    apply: impl FnOnce(Arc<ProxyRuntime>) -> F + Send + 'static,
) -> Result<bool>
where
    F: Future<Output = Result<()>> + Send + 'static,
{
    let guard = runtime
        .network
        .lock_i2p_mutations()
        .await
        .ok_or_else(|| graphql_error("CONFLICT", "I2P router runtime is stopping."))?;
    tokio::spawn(async move {
        let _guard = guard;
        apply(runtime.clone()).await?;
        // A previous refresh may have failed after a successful commit.
        // Check even unchanged edits, using the latest saved proxy graph.
        if runtime.network.i2p_reload_pending() {
            let _routes = runtime.mutations.lock().await;
            if runtime.network.i2p_reload_pending() {
                runtime
                    .reload()
                    .await
                    .map_err(|error| graphql_error("INTERNAL", error))?;
            }
        }
        Ok(true)
    })
    .await
    .map_err(|_| graphql_error("INTERNAL", "I2P router update interrupted."))?
}

// A connection failure at COMMIT can leave the write durable despite the
// error. Retire the old state and leave a refresh pending even if a retry
// will see an unchanged value. Validation failures did not commit.
async fn write_result<T>(runtime: &ProxyRuntime, result: io::Result<T>) -> io::Result<T> {
    if result
        .as_ref()
        .is_err_and(|e| e.kind() != io::ErrorKind::InvalidData)
    {
        runtime.network.restart_i2p().await;
    }
    result
}

async fn apply_list_change(
    runtime: &ProxyRuntime,
    change: io::Result<store::ListChange>,
) -> Result<()> {
    let change = write_result(runtime, change).await.map_err(unavailable)?;
    match change {
        store::ListChange::Unchanged => {}
        store::ListChange::Names(edits) if runtime.network.apply_i2p_names(&edits).await => {}
        // A table inconsistent with durable storage must be rebuilt.
        store::ListChange::Names(_) | store::ListChange::Bootstrap => {
            runtime.network.restart_i2p().await;
        }
    }
    Ok(())
}

async fn save_list(
    ctx: &Context<'_>,
    accepted: store::Bootstrap,
    names: Vec<store::Name>,
    upload: Option<Vec<u8>>,
) -> Result<bool> {
    mutate(runtime(ctx)?, move |runtime| async move {
        let guard = runtime.mutations.lock().await;
        let db = runtime.network.i2p_store().map_err(unavailable)?;
        if accepted
            .sources
            .iter()
            .any(|s| s.kind == store::SourceKind::Https)
        {
            let settings = db.settings().await.map_err(unavailable)?;
            if settings.dns_profile_id.is_none() {
                return Err(invalid_input(
                    "Save an I2P DNS profile before accepting HTTPS bootstrap sources.",
                ));
            }
            runtime
                .network
                .validate_i2p_settings(&settings)
                .map_err(rejected)?;
        }
        let change = db.accept_with_upload(&accepted, names, upload).await;
        drop(guard);
        if change
            .as_ref()
            .is_err_and(|e| e.kind() == io::ErrorKind::InvalidData)
        {
            return Err(invalid_input("The list would exceed the 1,000-name limit."));
        }
        apply_list_change(&runtime, change).await
    })
    .await
}

#[derive(Default)]
pub(super) struct I2pQuery;

#[Object]
impl I2pQuery {
    #[graphql(name = "i2pRouterSettings", guard = "AdminGuard")]
    async fn router_settings(&self, ctx: &Context<'_>) -> Result<I2pRouterSettings> {
        let runtime = runtime(ctx)?;
        let store = runtime.network.i2p_store().map_err(unavailable)?;
        let saved = store.settings().await.map_err(unavailable)?;
        let policy = runtime.network.i2p_allowance();
        let effective = saved.with_allowance(policy);
        // Automatic network limits follow a lower manual memory budget. The
        // memory toggle itself always offers the unmodified profile budget.
        let mut profile = store::Settings::default()
            .with_allowance(policy.with_memory(effective.router.memory_mib))
            .router;
        profile.memory_mib = policy.memory_mib;
        Ok(I2pRouterSettings::new(effective, profile))
    }

    #[graphql(name = "i2pRouterStatus", guard = "AdminGuard")]
    async fn router_status(&self, ctx: &Context<'_>) -> Result<I2pRouterStatus> {
        let fields = ctx.look_ahead();
        let details = if [
            "state",
            "reason",
            "outboundOnly",
            "counters",
            "sourceIssues",
        ]
        .iter()
        .any(|key| fields.field(key).exists())
        {
            runtime(ctx)?.network.i2p_diagnostics()
        } else {
            // The proxy editor asks only about platform support.
            (weaver_i2p_router::driver::State::Off, None)
        };
        Ok(I2pRouterStatus::new(
            details,
            fields.field("counters").exists(),
            fields.field("sourceIssues").exists(),
        ))
    }

    #[graphql(name = "i2pBootstrap", guard = "AdminGuard")]
    async fn bootstrap(&self, ctx: &Context<'_>) -> Result<I2pBootstrap> {
        let store = runtime(ctx)?.network.i2p_store().map_err(unavailable)?;
        let fields = ctx.look_ahead();
        let signers = fields.field("signers");
        let value = store
            .bootstrap_fields(
                fields.field("sources").exists(),
                fields.field("su3Sha256").exists(),
                signers.exists().then(|| store::SignerFields {
                    name: signers.field("name").exists(),
                    modulus: signers.field("modulusBase64").exists(),
                    added_at: signers.field("addedAt").exists(),
                }),
            )
            .await
            .map_err(unavailable)?;
        Ok(value.into())
    }

    #[graphql(name = "i2pNames", guard = "AdminGuard")]
    async fn names(
        &self,
        ctx: &Context<'_>,
        after: Option<String>,
        #[graphql(default = 32, validator(minimum = 1, maximum = 64))] limit: u32,
    ) -> Result<I2pNamesPage> {
        accepted::read_names(ctx, after, limit).await
    }

    /// Inspect a locally supplied JSON list. No host is contacted and no
    /// changes are saved. The operator must verify the source of the list.
    #[graphql(name = "previewI2pList", guard = "AdminGuard")]
    async fn preview_list(&self, json: String) -> Result<I2pListPreview> {
        Ok(Parsed::read(json, now()?).await?.preview())
    }
}

#[derive(Default)]
pub(super) struct I2pMutation;

#[Object]
impl I2pMutation {
    /// Download and authenticate Weaver's proposal. No list is accepted
    /// until the operator previews and confirms the exact bytes.
    #[graphql(name = "fetchI2pList", guard = "AdminGuard")]
    async fn fetch_list(&self, ctx: &Context<'_>) -> Result<String> {
        use weaver_server_core::i2p_starter::{self, Failure};
        let runtime = runtime(ctx)?;
        i2p_starter::fetch(&runtime)
            .await
            .map_err(|reason| match reason {
                Failure::Download => graphql_error(
                    "I2P_LIST_FETCH",
                    "Cannot download the I2P list and signature on the outbound route.",
                ),
                Failure::Signature => graphql_error(
                    "I2P_LIST_SIGNATURE",
                    "The I2P list signature could not be verified.",
                ),
                Failure::Encoding => invalid_input("The I2P list must be UTF-8."),
            })
    }

    #[graphql(name = "saveI2pRouterSettings", guard = "AdminGuard")]
    async fn save_settings(
        &self,
        ctx: &Context<'_>,
        input: I2pRouterSettingsInput,
    ) -> Result<bool> {
        mutate(runtime(ctx)?, move |runtime| async move {
            let guard = runtime.mutations.lock().await;
            let db = runtime.network.i2p_store().map_err(unavailable)?;
            let current = db.settings().await.map_err(unavailable)?;
            let Some(value) = input.apply(current, || runtime.network.i2p_route_key())? else {
                return Ok(());
            };
            if value
                .public_endpoint
                .is_some_and(|(_, addr)| !public_endpoint(addr))
            {
                return Err(invalid_input(
                    "Enter a public I2P endpoint with an unprivileged port.",
                ));
            }
            runtime
                .network
                .validate_i2p_settings(&value)
                .map_err(rejected)?;
            if value.dns_profile_id.is_none()
                && db.has_https_sources().await.map_err(unavailable)?
            {
                return Err(invalid_input(
                    "Remove HTTPS bootstrap sources before clearing I2P DNS.",
                ));
            }
            let saved = db.save_settings(&value).await;
            drop(guard);
            write_result(&runtime, saved).await.map_err(unavailable)?;
            if !runtime.network.apply_i2p_limits(current, value).await {
                runtime.network.restart_i2p().await;
            }
            Ok(())
        })
        .await
    }

    #[graphql(name = "replaceI2pBootstrap", guard = "AdminGuard")]
    async fn replace_bootstrap(&self, ctx: &Context<'_>, input: I2pBootstrapInput) -> Result<bool> {
        save_list(ctx, input.accepted(now()?)?, Vec::new(), None).await
    }

    /// Replace trusted sources and signers and update the listed names.
    /// The digest must match the preview exactly. Other names are kept.
    #[graphql(name = "acceptI2pList", guard = "AdminGuard")]
    async fn accept_list(
        &self,
        ctx: &Context<'_>,
        json: String,
        sha256: String,
        trusted: bool,
    ) -> Result<bool> {
        let (accepted, names, upload) = Parsed::read(json, now()?)
            .await?
            .confirm(&sha256, trusted)?;
        save_list(ctx, accepted, names, upload).await
    }

    #[graphql(name = "setI2pName", guard = "AdminGuard")]
    async fn set_name(&self, ctx: &Context<'_>, input: I2pNameInput) -> Result<bool> {
        let entry = input.entry()?;
        mutate(runtime(ctx)?, move |runtime| async move {
            let db = runtime.network.i2p_store().map_err(unavailable)?;
            let change = db.set_name(&entry).await;
            apply_list_change(&runtime, change).await
        })
        .await
    }

    #[graphql(name = "removeI2pName", guard = "AdminGuard")]
    async fn remove_name(&self, ctx: &Context<'_>, name: String) -> Result<bool> {
        let name = accepted::canonical(&name)?;
        mutate(runtime(ctx)?, move |runtime| async move {
            let db = runtime.network.i2p_store().map_err(unavailable)?;
            let change = db.remove_name(&name).await;
            apply_list_change(&runtime, change).await
        })
        .await
    }

    #[graphql(name = "clearI2pHistory", guard = "AdminGuard")]
    async fn clear_history(&self, ctx: &Context<'_>) -> Result<bool> {
        clear(ctx, Clear::History).await
    }

    #[graphql(name = "clearI2pRouters", guard = "AdminGuard")]
    async fn clear_routers(&self, ctx: &Context<'_>) -> Result<bool> {
        clear(ctx, Clear::Routers).await
    }

    #[graphql(name = "resetI2pIdentity", guard = "AdminGuard")]
    async fn reset_identity(&self, ctx: &Context<'_>) -> Result<bool> {
        mutate(runtime(ctx)?, |runtime| async move {
            runtime
                .network
                .reset_i2p_identity()
                .await
                .map_err(unavailable)
        })
        .await
    }
}

async fn clear(ctx: &Context<'_>, what: Clear) -> Result<bool> {
    mutate(runtime(ctx)?, move |runtime| async move {
        runtime.network.reset_i2p(what).await.map_err(unavailable)
    })
    .await
}
