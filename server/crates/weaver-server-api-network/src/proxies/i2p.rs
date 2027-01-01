// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Admin-only controls for the shared built-in router. Route edits and
//! router changes serialize validation and refresh. A change answers once
//! saved; stopping or updating the router follows in the background, and
//! a relay can drain independently of unrelated proxy edits.

pub mod browsing;
pub mod names;
pub(crate) mod page_look;
mod settings;
pub(crate) mod site_pass;
mod starter_list;
mod status;
#[cfg(test)]
mod tests;

use browsing::{
    I2pAddressBookPage, I2pBrowsing, I2pBrowsingInput, I2pBrowsingLogin, I2pBrowsingSaved,
    I2pSiteScriptsChoice,
};
use graphql_turbo::{Context, Object, Result, Subscription};
use names::{I2pNameInput, I2pNamesPage};
use page_look::{I2pColorScheme, I2pSiteColors};
use settings::{I2pRouterSettings, I2pRouterSettingsInput};
use site_pass::{I2pSiteHeld, I2pSitePage, I2pSitePass};
use starter_list::{I2pListSettingsInput, I2pStarterList};
use status::I2pRouterStatus;
use std::{
    pin::Pin,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::TryAcquireError;
use tokio_stream::Stream;
use weaver_i2p_router::{UnixSeconds, recovery::Clear};
use weaver_server_api_core::auth::AdminGuard;
use weaver_server_api_core::auth::{ControlGuard, graphql_error, invalid_input};
use weaver_server_api_core::observability::refusal_error;
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_shared::routes::runtime;
use weaver_server_api_types::torrents::types::SubmitTorrentResultGql;
use weaver_server_core::proxies::{
    I2pRouteMismatch, I2pSettingsRefusal, ProxyRuntime, i2p_list::List,
    network_runtime::router::public_endpoint,
};
use weaver_server_core::update_check::UpdateCheckService;
use weaver_server_db::persistence::i2p as store;

// A store fault or a list's I/O error: either way the storage did not answer.
fn unavailable<E>(_: E) -> graphql_turbo::Error {
    graphql_error(
        RefusalCode::I2pStorage,
        "I2P router storage is unavailable.",
    )
}

// A refusal the validator names by its code is reported under that code,
// and a path that does not fit the built-in router by its cause.
fn rejected(refusal: I2pSettingsRefusal) -> graphql_turbo::Error {
    match refusal {
        I2pSettingsRefusal::Refused(refusal) => refusal_error(refusal),
        I2pSettingsRefusal::Mismatch(mismatch) => route_mismatch(mismatch),
        I2pSettingsRefusal::Invalid => invalid_input(
            "The I2P settings are incompatible with the saved route, DNS profile or relay endpoint.",
        ),
    }
}

// The stable reason a caller decides on, beside the error's code.
weaver_server_api_core::wire_word::wire_words! {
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
        BrowsingOff => "I2P_BROWSING_OFF",
        FavoritesFull => "I2P_FAVORITES_FULL",
        SiteScriptsNotChosen => "I2P_SITE_SCRIPTS_NOT_CHOSEN",
        BrowsingBindNotOffered => "I2P_BROWSING_BIND_NOT_OFFERED",
        NameInvalid => "I2P_NAME_INVALID",
        DestinationInvalid => "I2P_DESTINATION_INVALID",
        ListTooLarge => "I2P_LIST_TOO_LARGE",
        ListMalformed => "I2P_LIST_MALFORMED",
        ListVersionUnsupported => "I2P_LIST_VERSION_UNSUPPORTED",
        ListIncomplete => "I2P_LIST_INCOMPLETE",
        ListSignerInvalid => "I2P_LIST_SIGNER_INVALID",
        ListSourceInvalid => "I2P_LIST_SOURCE_INVALID",
        ListUploadInvalid => "I2P_LIST_UPLOAD_INVALID",
        ListUploadUnsigned => "I2P_LIST_UPLOAD_UNSIGNED",
        ListNameRepeated => "I2P_LIST_NAME_REPEATED",
        ListNamesFull => "I2P_LIST_NAMES_FULL",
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
fn route_mismatch(cause: I2pRouteMismatch) -> graphql_turbo::Error {
    use graphql_turbo::ErrorExtensions;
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

    fn into_graphql(self) -> graphql_turbo::Error {
        use graphql_turbo::ErrorExtensions;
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
struct Saved<T = ()>(Result<T>, Option<Followup>);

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

async fn mutate<F>(
    runtime: Arc<ProxyRuntime>,
    persist: impl FnOnce(Arc<ProxyRuntime>) -> F + Send + 'static,
) -> Result<bool>
where
    F: Future<Output = Result<Saved>> + Send + 'static,
{
    mutate_for(runtime, persist).await.map(|()| true)
}

// Answer once the change is validated and saved. Stopping or updating the
// router, and the route refresh after it, run in the background under the
// mutation permit, so a second change meanwhile is refused with CONFLICT.
// The save itself is detached from the request: a client disconnect
// cannot strand a committed edit without its follow-up.
async fn mutate_for<T, F>(
    runtime: Arc<ProxyRuntime>,
    persist: impl FnOnce(Arc<ProxyRuntime>) -> F + Send + 'static,
) -> Result<T>
where
    T: Send + 'static,
    F: Future<Output = Result<Saved<T>>> + Send + 'static,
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
        answer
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
        change @ (store::ListChange::Names(_)
        | store::ListChange::ListedNames
        | store::ListChange::Bootstrap) => {
            let runtime = runtime.clone();
            Saved::then(async move { runtime.network.apply_i2p_change(change).await })
        }
    }
}

// Replace the operator's own list, or remove it with an empty one.
async fn save_own_list(ctx: &Context<'_>, list: Option<List>) -> Result<bool> {
    let List {
        bootstrap,
        names,
        upload,
    } = list.unwrap_or_else(|| List {
        bootstrap: store::Bootstrap::default(),
        names: Vec::new(),
        upload: None,
    });
    mutate(runtime(ctx)?, move |runtime| async move {
        let db = runtime.network.i2p_store().map_err(unavailable)?;
        let change = db.replace_own_list(&bootstrap, names, upload).await;
        if matches!(change, Err(store::I2pFault::NamesFull)) {
            use graphql_turbo::ErrorExtensions;
            return Err(invalid_input("The list would exceed the 1,000-name limit.")
                .extend_with(|_, extensions| extensions.set("reason", I2pReason::ListNamesFull)));
        }
        Ok(apply_list_change(&runtime, change))
    })
    .await
}

// What the running router is asked for beside the saved settings.
weaver_server_api_core::selected_field::selected_fields! {
    I2pRouterSettingsField of "I2pRouterSettings" {
        BoundPort => "boundPort",
    }
}

// What the router's status is read for beside the router itself.
weaver_server_api_core::selected_field::selected_fields! {
    I2pRouterStatusField of "I2pRouterStatus" {
        ChangePending => "changePending",
    }
}

// What the router is asked for its own state for.
weaver_server_api_core::selected_field::selected_fields! {
    I2pRouterDetailField of "I2pRouterStatus" {
        State => "state",
        Reason => "reason",
        OutboundOnly => "outboundOnly",
        Counters => "counters",
        SourceIssues => "sourceIssues",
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
        let bound_port = if I2pRouterSettingsField::BoundPort.asked(&ctx.look_ahead()) {
            let (_, running) = runtime.network.i2p_diagnostics();
            running.and_then(|router| router.bound_port)
        } else {
            None
        };
        Ok(I2pRouterSettings::new(effective, profile, bound_port))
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

    /// The starter list in effect. No host is contacted.
    #[graphql(name = "i2pStarterList", guard = "AdminGuard")]
    async fn starter_list(&self, ctx: &Context<'_>) -> Result<I2pStarterList> {
        let runtime = runtime(ctx)?;
        let store = runtime.network.i2p_store().map_err(unavailable)?;
        let lists = runtime.network.i2p_lists();
        let list = lists.effective(&store).await.map_err(unavailable)?;
        let offered = ctx.data::<UpdateCheckService>()?.enabled();
        Ok(I2pStarterList::new(lists, list, offered))
    }

    #[graphql(name = "i2pNames", guard = "AdminGuard")]
    async fn names(
        &self,
        ctx: &Context<'_>,
        after: Option<String>,
        #[graphql(default = 32, validator(minimum = 1, maximum = 64))] limit: u32,
    ) -> Result<I2pNamesPage> {
        names::read_names(ctx, after, limit).await
    }

    /// Browsing I2P sites as saved, and what its proxy port is doing. A build
    /// without it answers as one that has it off.
    #[graphql(name = "i2pBrowsing", guard = "AdminGuard")]
    async fn browsing(&self, ctx: &Context<'_>) -> Result<I2pBrowsing> {
        browsing::read(ctx).await
    }

    /// The I2P sites whose name has `filter` in it, or all of them: the
    /// favourites, in the address book or not, and then the rest of the book,
    /// each part in order of name. With `favorites` the favourites alone. The
    /// `first` (50 when not given, at most 200) past `after`. Empty while
    /// browsing is off.
    #[graphql(name = "i2pAddressBook", guard = "AdminGuard")]
    async fn address_book(
        &self,
        ctx: &Context<'_>,
        filter: Option<String>,
        first: Option<u32>,
        after: Option<String>,
        #[graphql(default)] favorites: bool,
    ) -> Result<I2pAddressBookPage> {
        browsing::book(ctx, filter, first, after, favorites).await
    }

    /// Whether the I2P site at `host` is a favourite. Refused with CONFLICT
    /// while browsing is off.
    #[graphql(name = "i2pSiteFavorite", guard = "AdminGuard")]
    async fn site_favorite(&self, ctx: &Context<'_>, host: String) -> Result<bool> {
        browsing::is_favorite(ctx, &host).await
    }

    /// What was chosen for the scripts of the I2P site at `host`, which
    /// `setI2pSiteScripts` sets. Refused with CONFLICT while browsing is off.
    #[graphql(name = "i2pSiteScriptsChoice", guard = "AdminGuard")]
    async fn site_scripts_choice(
        &self,
        ctx: &Context<'_>,
        host: String,
    ) -> Result<I2pSiteScriptsChoice> {
        browsing::scripts_choice(ctx, &host).await
    }

    /// The torrents a page of the site at `host`, shown in a frame of the
    /// web, led the caller to, the oldest first. Each is held for 2 minutes
    /// and at most 4 at once, until it is added or dropped. For a signed-in
    /// browser alone.
    #[graphql(name = "i2pSiteHeld", guard = "ControlGuard")]
    async fn site_held(&self, ctx: &Context<'_>, host: String) -> Result<Vec<I2pSiteHeld>> {
        site_pass::held(ctx, &host)
    }

    /// The page that the frame `openI2pSite` let the caller show the site at
    /// `host` in, in `tab`, is on. Absent without a pass to the site there.
    /// For a signed-in browser alone, and refused with CONFLICT while
    /// browsing is off.
    #[graphql(name = "i2pSitePage", guard = "AdminGuard")]
    async fn site_page(
        &self,
        ctx: &Context<'_>,
        host: String,
        #[graphql(default = 0)] tab: i32,
    ) -> Result<Option<I2pSitePage>> {
        site_pass::page(ctx, &host, tab).await
    }
}

#[derive(Default)]
pub struct I2pSubscription;

#[Subscription]
impl I2pSubscription {
    /// Subscribe to the pages that the frame `openI2pSite` let the caller
    /// show the site at `host` in, in `tab`, sets out for: how many so far,
    /// each time it does, before the site is asked, and again once a page of
    /// the site's begins to arrive. One that falls behind is told the last
    /// alone. It ends with the pass, and at once without one.
    /// For a signed-in browser alone, and refused with CONFLICT while
    /// browsing is off.
    #[graphql(name = "i2pSiteTransitions", guard = "AdminGuard")]
    async fn site_transitions(
        &self,
        ctx: &Context<'_>,
        host: String,
        #[graphql(default = 0)] tab: i32,
    ) -> Result<impl Stream<Item = site_pass::I2pSiteTransition> + use<>> {
        site_pass::follow(ctx, &host, tab).await
    }
}

#[derive(Default)]
pub(super) struct I2pMutation;

#[Object]
impl I2pMutation {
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

    /// Whether the signed starter list is kept current, and whether it is
    /// used at all. A newer list is looked for with the next release check.
    #[graphql(name = "saveI2pListSettings", guard = "AdminGuard")]
    async fn save_list_settings(
        &self,
        ctx: &Context<'_>,
        input: I2pListSettingsInput,
    ) -> Result<bool> {
        mutate(runtime(ctx)?, move |runtime| async move {
            let db = runtime.network.i2p_store().map_err(unavailable)?;
            let saved = db.list_settings().await.map_err(unavailable)?;
            let next = input.over(saved);
            if next == saved {
                return Ok(Saved::done());
            }
            let change = db.save_list_settings(next).await.map(|()| {
                if next.built_in_disabled == saved.built_in_disabled {
                    store::ListChange::Unchanged
                } else {
                    store::ListChange::Bootstrap
                }
            });
            Ok(apply_list_change(&runtime, change))
        })
        .await
    }

    /// Set the operator's own list, in the v1 list format, in place of the
    /// one before. It adds to the built-in list, and is used where both have
    /// an entry. Names set or removed one by one are kept.
    #[graphql(name = "setI2pOwnList", guard = "AdminGuard")]
    async fn set_own_list(&self, ctx: &Context<'_>, json: String) -> Result<bool> {
        let now = now()?;
        let list = tokio::task::spawn_blocking(move || List::parse(json.as_bytes(), now))
            .await
            .map_err(|_| graphql_error(RefusalCode::Internal, "I2P list check interrupted."))?
            .map_err(starter_list::refused)?;
        save_own_list(ctx, Some(list)).await
    }

    /// Remove the operator's own list and the names only it gave.
    #[graphql(name = "removeI2pOwnList", guard = "AdminGuard")]
    async fn remove_own_list(&self, ctx: &Context<'_>) -> Result<bool> {
        save_own_list(ctx, None).await
    }

    #[graphql(name = "setI2pName", guard = "AdminGuard")]
    async fn set_name(&self, ctx: &Context<'_>, input: I2pNameInput) -> Result<bool> {
        let entry = input.entry()?;
        mutate(runtime(ctx)?, move |runtime| async move {
            let db = runtime.network.i2p_store().map_err(unavailable)?;
            let change = db.set_name(entry).await;
            Ok(apply_list_change(&runtime, change))
        })
        .await
    }

    #[graphql(name = "removeI2pName", guard = "AdminGuard")]
    async fn remove_name(&self, ctx: &Context<'_>, name: String) -> Result<bool> {
        let name = names::canonical(&name)?;
        mutate(runtime(ctx)?, move |runtime| async move {
            let db = runtime.network.i2p_store().map_err(unavailable)?;
            let lists = runtime.network.i2p_lists();
            let change = lists.remove_name(&db, &name).await;
            Ok(apply_list_change(&runtime, change))
        })
        .await
    }

    /// Whether I2P sites can be browsed through a proxy port, and where that
    /// listens. The first save that enables it makes the login of browsers on
    /// other hosts, and is the only answer with that password. Enabling it
    /// fetches the address book, disabling it empties that.
    #[graphql(name = "saveI2pBrowsing", guard = "AdminGuard")]
    async fn save_browsing(
        &self,
        ctx: &Context<'_>,
        input: I2pBrowsingInput,
    ) -> Result<I2pBrowsingSaved> {
        browsing::save(ctx, input).await
    }

    /// Replace the password browsers on other hosts give. The one before
    /// stops working, and connections made with it end.
    #[graphql(name = "newI2pBrowsingPassword", guard = "AdminGuard")]
    async fn new_browsing_password(&self, ctx: &Context<'_>) -> Result<I2pBrowsingLogin> {
        browsing::new_password(ctx).await
    }

    /// A pass that shows an I2P site in a frame of the web. Asked for again,
    /// it is the same one while that lasts. Each `tab`, from 0 to 7, has its
    /// own. A session has at most 16: one more ends the one it left unused
    /// the longest. Its pages are shown in `colors`, brought to `scheme` where
    /// those are not the site's own: asked for with others, the pass ends and
    /// another is given. For a signed-in browser alone, and refused with
    /// CONFLICT while browsing is off, or while nothing is chosen for the
    /// site's scripts: the reason is then I2P_SITE_SCRIPTS_NOT_CHOSEN.
    #[graphql(name = "openI2pSite", guard = "AdminGuard")]
    async fn open_site(
        &self,
        ctx: &Context<'_>,
        host: String,
        #[graphql(default = 0)] tab: i32,
        #[graphql(default)] colors: I2pSiteColors,
        #[graphql(default)] scheme: I2pColorScheme,
    ) -> Result<I2pSitePass> {
        site_pass::open(ctx, &host, tab, colors, scheme).await
    }

    /// Mark that the frame `openI2pSite` let the caller show the site at
    /// `host` in, in `tab`, next goes back or forward to the page at `at`, its
    /// path and query. Weaver then answers with the copy it keeps of that page
    /// and the site is not asked. It holds for the next page of the frame
    /// alone. False, with nothing marked, where no copy is kept or there is no
    /// pass. `at` is at most 2048 bytes. For a signed-in browser alone, and
    /// refused with CONFLICT while browsing is off.
    #[graphql(name = "revisitI2pSitePage", guard = "AdminGuard")]
    async fn revisit_site_page(
        &self,
        ctx: &Context<'_>,
        host: String,
        #[graphql(default = 0)] tab: i32,
        at: String,
    ) -> Result<bool> {
        site_pass::revisit(ctx, &host, tab, &at).await
    }

    /// Add a torrent `i2pSiteHeld` lists, as `submitTorrent` adds one given
    /// its source and `category` alone. Refused with NOT_FOUND once it is
    /// held no longer, and for one held for another session.
    #[graphql(name = "addI2pSiteHeld", guard = "ControlGuard")]
    async fn add_site_held(
        &self,
        ctx: &Context<'_>,
        id: String,
        category: Option<String>,
    ) -> Result<SubmitTorrentResultGql> {
        site_pass::add_held(ctx, &id, category).await
    }

    /// Hold a torrent `i2pSiteHeld` lists no longer. Refused with NOT_FOUND
    /// as `addI2pSiteHeld` is.
    #[graphql(name = "dropI2pSiteHeld", guard = "ControlGuard")]
    async fn drop_site_held(&self, ctx: &Context<'_>, id: String) -> Result<bool> {
        site_pass::drop_held(ctx, &id)
    }

    /// Look for a newer address book now, on the outbound route.
    /// `i2pAddressBook` tells when that has ended, and how. Refused with
    /// CONFLICT while browsing is off.
    #[graphql(name = "updateI2pAddressBook", guard = "AdminGuard")]
    async fn update_address_book(&self, ctx: &Context<'_>) -> Result<bool> {
        browsing::update_book(ctx).await
    }

    /// Mark the I2P site at `name`, any host under `.i2p`, as a favourite, or
    /// no longer. `i2pAddressBook` gives favourites first, and one the address
    /// book does not have for as long as it is a favourite. A new book keeps
    /// them. Refused with INVALID_INPUT past 256 favourites.
    #[graphql(name = "setI2pSiteFavorite", guard = "AdminGuard")]
    async fn set_site_favorite(
        &self,
        ctx: &Context<'_>,
        name: String,
        favorite: bool,
    ) -> Result<bool> {
        browsing::set_favorite(ctx, &name, favorite).await
    }

    /// Choose whether the I2P site at `host`, in the address book or not, runs
    /// its scripts where `openI2pSite` shows it. Until then that opens none.
    /// Every pass to it ends, and with it each torrent held for it:
    /// `openI2pSite` gives one that follows. The choice for the last 4096
    /// sites set is held.
    #[graphql(name = "setI2pSiteScripts", guard = "AdminGuard")]
    async fn set_site_scripts(
        &self,
        ctx: &Context<'_>,
        host: String,
        scripts: bool,
    ) -> Result<bool> {
        site_pass::set_scripts(ctx, &host, scripts).await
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
