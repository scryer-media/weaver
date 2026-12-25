// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Admin-only controls for the shared built-in router. Route edits and
//! router changes serialize validation and refresh. A change answers once
//! saved; stopping or updating the router follows in the background, and
//! a relay can drain independently of unrelated proxy edits.

pub(crate) mod accepted;
mod settings;
mod signed_list;
mod status;
#[cfg(test)]
mod tests;

use super::{AdminGuard, runtime};
use crate::auth::{graphql_error, invalid_input};
use crate::observability::refusal_error;
use crate::refusal_code::RefusalCode;
use accepted::{
    I2pBootstrap, I2pBootstrapInput, I2pNameInput, I2pNamesPage,
    list::{I2pListPreview, Parsed},
};
use async_graphql::{Context, Object, Result};
use settings::{I2pRouterSettings, I2pRouterSettingsInput};
use signed_list::I2pFetchedList;
use status::I2pRouterStatus;
use std::{
    pin::Pin,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::TryAcquireError;
use weaver_i2p_router::{UnixSeconds, recovery::Clear};
use weaver_server_core::i2p_starter::StarterListService;
use weaver_server_core::proxies::{
    I2pRouteMismatch, I2pSettingsRefusal, NetworkRefusal, ProxyRuntime,
    network_runtime::router::public_endpoint,
};
use weaver_server_db::persistence::i2p as store;

// A store fault or a list's I/O error: either way the storage did not answer.
fn unavailable<E>(_: E) -> async_graphql::Error {
    graphql_error(
        RefusalCode::I2pStorage,
        "I2P router storage is unavailable.",
    )
}

// A refusal the validator names by its code is reported under that code,
// and a path that does not fit the built-in router by its cause.
fn rejected(refusal: I2pSettingsRefusal) -> async_graphql::Error {
    match refusal {
        I2pSettingsRefusal::Refused(refusal) => refusal_error(refusal),
        I2pSettingsRefusal::Mismatch(mismatch) => route_mismatch(mismatch),
        I2pSettingsRefusal::Invalid => invalid_input(
            "The I2P settings are incompatible with the saved route, DNS profile or relay endpoint.",
        ),
    }
}

// The stable reason a caller decides on, beside the error's code.
crate::wire_word::wire_words! {
    I2pReason {
        NoPath => "I2P_ROUTE_NO_PATH",
        PathsDiffer => "I2P_ROUTE_PATHS_DIFFER",
        DiscoveryNeedsDirectPath => "I2P_ROUTE_DISCOVERY_NEEDS_DIRECT_PATH",
        ListenPortDiffers => "I2P_ROUTE_LISTEN_PORT_DIFFERS",
        EndpointNotPublic => "I2P_ROUTE_ENDPOINT_NOT_PUBLIC",
        PathDisabled => "I2P_ROUTE_PATH_DISABLED",
        ExitUnfit => "I2P_ROUTE_EXIT_UNFIT",
        DnsProfileUnfit => "I2P_ROUTE_DNS_PROFILE_UNFIT",
        EndpointMissing => "I2P_ROUTE_ENDPOINT_MISSING",
        EndpointStale => "I2P_ROUTE_ENDPOINT_STALE",
        FamilyDiffers => "I2P_ROUTE_FAMILY_DIFFERS",
        Firewalled => "I2P_ROUTE_FIREWALLED",
        ChangeInProgress => "I2P_CHANGE_IN_PROGRESS",
        Stopping => "I2P_STOPPING",
        NameInvalid => "I2P_NAME_INVALID",
        DestinationInvalid => "I2P_DESTINATION_INVALID",
    }
}

impl From<I2pRouteMismatch> for I2pReason {
    fn from(cause: I2pRouteMismatch) -> Self {
        match cause {
            I2pRouteMismatch::NoPath => Self::NoPath,
            I2pRouteMismatch::PathsDiffer => Self::PathsDiffer,
            I2pRouteMismatch::DiscoveryNeedsDirectPath => Self::DiscoveryNeedsDirectPath,
            I2pRouteMismatch::ListenPortDiffers => Self::ListenPortDiffers,
            I2pRouteMismatch::EndpointNotPublic => Self::EndpointNotPublic,
            I2pRouteMismatch::PathDisabled => Self::PathDisabled,
            I2pRouteMismatch::ExitUnfit => Self::ExitUnfit,
            I2pRouteMismatch::DnsProfileUnfit => Self::DnsProfileUnfit,
            I2pRouteMismatch::EndpointMissing => Self::EndpointMissing,
            I2pRouteMismatch::EndpointStale => Self::EndpointStale,
            I2pRouteMismatch::FamilyDiffers => Self::FamilyDiffers,
            I2pRouteMismatch::Firewalled => Self::Firewalled,
        }
    }
}

/// `INVALID_INPUT` for a path that does not fit the built-in router, with
/// its cause under `reason`.
fn route_mismatch(cause: I2pRouteMismatch) -> async_graphql::Error {
    use async_graphql::ErrorExtensions;
    let message = match cause {
        I2pRouteMismatch::NoPath => "No saved route ends in an enabled built-in I2P proxy.",
        I2pRouteMismatch::PathsDiffer => {
            "Every built-in I2P proxy must be reached by the same path."
        }
        I2pRouteMismatch::DiscoveryNeedsDirectPath => {
            "Finding the public endpoint needs a direct path on an enabled egress."
        }
        I2pRouteMismatch::ListenPortDiffers => {
            "On a direct path, the listen port must be the public endpoint's port."
        }
        I2pRouteMismatch::EndpointNotPublic => {
            "The public endpoint must be a public address with an unprivileged port."
        }
        I2pRouteMismatch::PathDisabled => {
            "The built-in I2P path's egress or a proxy on it is turned off or gone."
        }
        I2pRouteMismatch::ExitUnfit => {
            "The built-in I2P path's last proxy cannot carry the public endpoint."
        }
        I2pRouteMismatch::DnsProfileUnfit => {
            "The I2P router's DNS profile cannot find the proxies' addresses."
        }
        I2pRouteMismatch::EndpointMissing => "A published relay needs a public endpoint.",
        I2pRouteMismatch::EndpointStale => "The public endpoint was saved for another path.",
        I2pRouteMismatch::FamilyDiffers => {
            "The public endpoint's address family is not the relay's."
        }
        I2pRouteMismatch::Firewalled => "A firewalled router cannot publish a relay.",
    };
    invalid_input(message)
        .extend_with(|_, extensions| extensions.set("reason", I2pReason::from(cause)))
}

fn now() -> Result<UnixSeconds> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|t| UnixSeconds(t.as_secs()))
        .map_err(|_| graphql_error(RefusalCode::Internal, "Cannot read the current time."))
}

/// Why a change was refused with `CONFLICT`, given under `reason`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Busy {
    /// Another change is still applying.
    ChangeInProgress,
    /// The router runtime is shutting down.
    Stopping,
}

impl From<TryAcquireError> for Busy {
    fn from(error: TryAcquireError) -> Self {
        match error {
            TryAcquireError::NoPermits => Self::ChangeInProgress,
            TryAcquireError::Closed => Self::Stopping,
        }
    }
}

impl Busy {
    const fn reason(self) -> I2pReason {
        match self {
            Self::ChangeInProgress => I2pReason::ChangeInProgress,
            Self::Stopping => I2pReason::Stopping,
        }
    }

    fn into_graphql(self) -> async_graphql::Error {
        use async_graphql::ErrorExtensions;
        let message = match self {
            Self::ChangeInProgress => "An I2P router change is still in progress.",
            Self::Stopping => "I2P router runtime is stopping.",
        };
        graphql_error(RefusalCode::Conflict, message)
            .extend_with(|_, extensions| extensions.set("reason", self.reason()))
    }
}

/// Router work a change leaves to run after it has answered.
type Followup = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The answer for the caller, and the router work left after it.
struct Saved(Result<()>, Option<Followup>);

impl Saved {
    fn done() -> Self {
        Self(Ok(()), None)
    }
    fn then(work: impl Future<Output = ()> + Send + 'static) -> Self {
        Self(Ok(()), Some(Box::pin(work)))
    }
}

fn restart(runtime: &Arc<ProxyRuntime>) -> Followup {
    let runtime = runtime.clone();
    Box::pin(async move { runtime.network.restart_i2p().await })
}

// Answer once the change is validated and saved. Stopping or updating the
// router, and the route refresh after it, run in the background under the
// mutation permit, so a second change meanwhile is refused with CONFLICT.
// The save itself is detached from the request: a client disconnect
// cannot strand a committed edit without its follow-up.
async fn mutate<F>(
    runtime: Arc<ProxyRuntime>,
    persist: impl FnOnce(Arc<ProxyRuntime>) -> F + Send + 'static,
) -> Result<bool>
where
    F: Future<Output = Result<Saved>> + Send + 'static,
{
    let guard = runtime
        .network
        .try_lock_i2p_mutations()
        .map_err(|busy| Busy::from(busy).into_graphql())?;
    tokio::spawn(async move {
        let Saved(answer, next) = persist(runtime.clone())
            .await
            .unwrap_or_else(|error| Saved(Err(error), None));
        // A previous refresh may have failed after a successful commit.
        // Check even unchanged edits, using the latest saved proxy graph.
        if next.is_some() || runtime.network.i2p_reload_pending() {
            tokio::spawn(async move {
                let _guard = guard;
                if let Some(next) = next {
                    next.await;
                }
                refresh(&runtime).await;
            });
        }
        answer.map(|()| true)
    })
    .await
    .map_err(|_| graphql_error(RefusalCode::Internal, "I2P router update interrupted."))?
}

async fn refresh(runtime: &ProxyRuntime) {
    if runtime.network.i2p_reload_pending() {
        let _routes = runtime.mutations.lock().await;
        if runtime.network.i2p_reload_pending() && runtime.reload().await.is_err() {
            // The refresh stays pending; the next change or reload retries it.
            tracing::warn!("route refresh after an I2P router change failed");
        }
    }
}

// A connection failure at COMMIT can leave the write durable despite the
// error. Retire the old state and leave a refresh pending even if a retry
// will see an unchanged value. Validation failures did not commit.
fn write_result<T>(
    runtime: &Arc<ProxyRuntime>,
    result: store::I2pResult<T>,
) -> (store::I2pResult<T>, Option<Followup>) {
    let retire = result
        .as_ref()
        .is_err_and(|fault| !fault.wrote_nothing())
        .then(|| restart(runtime));
    (result, retire)
}

fn apply_list_change(
    runtime: &Arc<ProxyRuntime>,
    change: store::I2pResult<store::ListChange>,
) -> Saved {
    let change = match write_result(runtime, change) {
        (Ok(change), _) => change,
        (Err(error), retire) => return Saved(Err(unavailable(error)), retire),
    };
    match change {
        store::ListChange::Unchanged => Saved::done(),
        store::ListChange::Names(edits) => {
            let runtime = runtime.clone();
            Saved::then(async move {
                // A table inconsistent with durable storage must be rebuilt.
                if !runtime.network.apply_i2p_names(&edits).await {
                    runtime.network.restart_i2p().await;
                }
            })
        }
        store::ListChange::Bootstrap => Saved(Ok(()), Some(restart(runtime))),
    }
}

async fn save_list(
    ctx: &Context<'_>,
    mut accepted: store::Bootstrap,
    names: Vec<store::Name>,
    upload: Option<Vec<u8>>,
) -> Result<bool> {
    mutate(runtime(ctx)?, move |runtime| async move {
        let guard = runtime.mutations.lock().await;
        let db = runtime.network.i2p_store().map_err(unavailable)?;
        if accepted
            .sources
            .iter()
            .any(|s| s.kind == store::SourceKind::Https && s.operator.is_none())
        {
            let saved = db.source_operators().await.map_err(unavailable)?;
            accepted::list::keep_operators(&mut accepted, &saved);
        }
        if accepted
            .sources
            .iter()
            .any(|s| s.kind == store::SourceKind::Https)
        {
            let settings = db.settings().await.map_err(unavailable)?;
            if settings.dns_profile_id.is_none() {
                return Err(refusal_error(NetworkRefusal::I2pBootstrapDnsRequired));
            }
            runtime
                .network
                .validate_i2p_settings(&settings)
                .map_err(rejected)?;
        }
        let change = db.accept_with_upload(&accepted, names, upload).await;
        drop(guard);
        if change.as_ref().is_err_and(|fault| fault.wrote_nothing()) {
            return Err(invalid_input("The list would exceed the 1,000-name limit."));
        }
        Ok(apply_list_change(&runtime, change))
    })
    .await
}

// What the router's status is read for beside the router itself.
crate::selected_field::selected_fields! {
    I2pRouterStatusField of "I2pRouterStatus" {
        ChangePending => "changePending",
    }
}

// What the router is asked for its own state for.
crate::selected_field::selected_fields! {
    I2pRouterDetailField of "I2pRouterStatus" {
        State => "state",
        Reason => "reason",
        OutboundOnly => "outboundOnly",
        Counters => "counters",
        SourceIssues => "sourceIssues",
    }
}

// What the bootstrap list is read for.
crate::selected_field::selected_fields! {
    I2pBootstrapField of "I2pBootstrap" {
        Sources => "sources",
        Su3Sha256 => "su3Sha256",
        Signers => "signers",
    }
}

// What a bootstrap signer is read for.
crate::selected_field::selected_fields! {
    I2pSignerField of "I2pSigner" {
        Name => "name",
        ModulusBase64 => "modulusBase64",
        AddedAt => "addedAt",
    }
}

// What a list preview compares the stored names for.
crate::selected_field::selected_fields! {
    I2pListPreviewField of "I2pListPreview" {
        NameChanges => "nameChanges",
    }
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
        let mut effective = saved.with_allowance(policy);
        // Automatic network limits follow a lower manual memory budget. The
        // memory toggle itself always offers the profile's own ask.
        let mut profile = store::Settings::default()
            .with_allowance(policy.with_memory(effective.router.memory_mib))
            .router;
        profile.memory_mib = policy.profile_mib;
        // The settings read the ask; the status has the ceiling in force.
        effective.router.memory_mib = if saved.automatic.memory {
            policy.profile_mib
        } else {
            saved.router.memory_mib
        };
        Ok(I2pRouterSettings::new(effective, profile))
    }

    #[graphql(name = "i2pRouterStatus", guard = "AdminGuard")]
    async fn router_status(&self, ctx: &Context<'_>) -> Result<I2pRouterStatus> {
        let fields = ctx.look_ahead();
        let change_pending = I2pRouterStatusField::ChangePending.asked(&fields)
            && runtime(ctx)?.network.i2p_change_pending();
        let details = if I2pRouterDetailField::any_asked(&fields) {
            runtime(ctx)?.network.i2p_diagnostics()
        } else {
            // The proxy editor asks only about platform support.
            (weaver_i2p_router::driver::State::Off, None)
        };
        Ok(I2pRouterStatus::new(
            details,
            change_pending,
            I2pRouterDetailField::Counters.asked(&fields),
            I2pRouterDetailField::SourceIssues.asked(&fields),
        ))
    }

    #[graphql(name = "i2pBootstrap", guard = "AdminGuard")]
    async fn bootstrap(&self, ctx: &Context<'_>) -> Result<I2pBootstrap> {
        let store = runtime(ctx)?.network.i2p_store().map_err(unavailable)?;
        let fields = ctx.look_ahead();
        let signers = I2pBootstrapField::Signers.within(&fields);
        let value = store
            .bootstrap_fields(
                I2pBootstrapField::Sources.asked(&fields),
                I2pBootstrapField::Su3Sha256.asked(&fields),
                signers.exists().then(|| store::SignerFields {
                    name: I2pSignerField::Name.asked(&signers),
                    modulus: I2pSignerField::ModulusBase64.asked(&signers),
                    added_at: I2pSignerField::AddedAt.asked(&signers),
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

    /// The starter list built into this release: the reseed hosts and SU3
    /// signers i2pd ships. No host is contacted and nothing is trusted until
    /// the operator previews and accepts these exact bytes.
    #[graphql(name = "proposedI2pList", guard = "AdminGuard")]
    async fn proposed_list(&self) -> &'static str {
        weaver_server_core::i2p_starter::PROPOSED
    }

    /// The newest signed starter list downloaded and authenticated since
    /// Weaver started, if any. No host is contacted and nothing is trusted
    /// until the operator previews and accepts these exact bytes.
    #[graphql(name = "i2pSignedList", guard = "AdminGuard")]
    async fn signed_list(&self, ctx: &Context<'_>) -> Result<Option<I2pFetchedList>> {
        let latest = ctx.data::<StarterListService>()?.latest();
        Ok(latest.map(|list| list.as_ref().into()))
    }

    /// Inspect a locally supplied JSON list. No host is contacted and no
    /// changes are saved. The operator must verify the source of the list.
    #[graphql(name = "previewI2pList", guard = "AdminGuard")]
    async fn preview_list(&self, ctx: &Context<'_>, json: String) -> Result<I2pListPreview> {
        let parsed = Parsed::read(json, now()?).await?;
        let changes = if I2pListPreviewField::NameChanges.asked(&ctx.look_ahead()) {
            let db = runtime(ctx)?.network.i2p_store().map_err(unavailable)?;
            Some(db.list_changes(parsed.names()).await.map_err(unavailable)?)
        } else {
            None
        };
        Ok(parsed.preview(changes))
    }
}

#[derive(Default)]
pub(super) struct I2pMutation;

#[Object]
impl I2pMutation {
    /// Download and authenticate the signed starter list through the outbound
    /// route. Nothing is accepted until the operator previews and confirms
    /// these exact bytes. A list older than one verified before is refused.
    #[graphql(name = "fetchI2pList", guard = "AdminGuard")]
    async fn fetch_list(&self, ctx: &Context<'_>) -> Result<I2pFetchedList> {
        let list = ctx.data::<StarterListService>()?.fetch_now().await;
        Ok(list.map_err(signed_list::refused)?.as_ref().into())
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
                return Ok(Saved::done());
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
            if let (Err(error), retire) = write_result(&runtime, saved) {
                return Ok(Saved(Err(unavailable(error)), retire));
            }
            let next = runtime.clone();
            Ok(Saved::then(async move {
                if !next.network.apply_i2p_limits(current, value).await {
                    next.network.restart_i2p().await;
                }
            }))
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
        let entry = input.entry()?.into_entry();
        mutate(runtime(ctx)?, move |runtime| async move {
            let db = runtime.network.i2p_store().map_err(unavailable)?;
            let change = db.set_name(&entry).await;
            Ok(apply_list_change(&runtime, change))
        })
        .await
    }

    #[graphql(name = "removeI2pName", guard = "AdminGuard")]
    async fn remove_name(&self, ctx: &Context<'_>, name: String) -> Result<bool> {
        let name = accepted::canonical(&name)?;
        mutate(runtime(ctx)?, move |runtime| async move {
            let db = runtime.network.i2p_store().map_err(unavailable)?;
            let change = db.remove_name(&name).await;
            Ok(apply_list_change(&runtime, change))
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
        reset(ctx, None).await
    }
}

// The router stops before its storage is cleared, so the whole operation
// runs in the background. A failure leaves the router blocked on storage,
// which the status query reports, until the same operation succeeds.
async fn clear(ctx: &Context<'_>, what: Clear) -> Result<bool> {
    reset(ctx, Some(what)).await
}

async fn reset(ctx: &Context<'_>, what: Option<Clear>) -> Result<bool> {
    mutate(runtime(ctx)?, move |runtime| async move {
        Ok(Saved::then(async move {
            let network = &runtime.network;
            let done = match what {
                Some(what) => network.reset_i2p(what).await,
                None => network.reset_i2p_identity().await,
            };
            if done.is_err() {
                tracing::warn!("built-in I2P router reset failed");
            }
        }))
    })
    .await
}
