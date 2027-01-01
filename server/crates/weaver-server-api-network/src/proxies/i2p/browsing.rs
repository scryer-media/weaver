// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Browsing I2P sites: the operator's choices, the login their browsers
//! give, and the address book.

use super::*;
use chrono::{DateTime, Utc};
use graphql_turbo::{Enum, InputObject, SimpleObject};
use std::num::NonZeroU16;
use weaver_server_api_shared::torrents::left_out;
use weaver_server_core::auth::{hash_api_key, new_browsing_password, new_browsing_username};
use weaver_server_core::proxies::browsing_proxy::{CHECK_HOST, site_host};
use weaver_server_core::proxies::network_runtime::{
    BrowsingBindFault, BrowsingListener, BrowsingUnrouted,
};

/// The most characters a filter of the address book has.
const MAX_FILTER: usize = 255;
const DEFAULT_PAGE: usize = 50;

/// Browsing I2P sites through a proxy port of Weaver's own.
#[derive(SimpleObject)]
#[graphql(name = "I2pBrowsing")]
pub(super) struct I2pBrowsing {
    enabled: bool,
    port: u16,
    bind: I2pBrowsingBind,
    /// What `bind` can be on this install, its own choice first.
    bind_choices: Vec<I2pBrowsingBind>,
    /// What a browser on another host signs in as. Null until browsing is
    /// first enabled.
    username: Option<String>,
    listener: I2pBrowsingListener,
    /// Why the port could not be listened on, with `FAILED`.
    bind_fault: Option<I2pBrowsingBindFault>,
    /// Why there is no route to browse on. Null while there is one.
    unrouted: Option<I2pBrowsingUnrouted>,
    /// The host a page asks over `http` to find whether its browser uses the
    /// proxy, which answers it with 204. It is found nowhere else.
    check_host: &'static str,
}

/// The interfaces the browser proxy listens on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "I2pBrowsingBind")]
enum I2pBrowsingBind {
    /// This host alone.
    Loopback,
    AllInterfaces,
}

#[derive(Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "I2pBrowsingListener")]
enum I2pBrowsingListener {
    /// Browsing is off, or has no route.
    Off,
    Listening,
    /// The port could not be listened on. It is tried again.
    Failed,
}

#[derive(Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "I2pBrowsingBindFault")]
enum I2pBrowsingBindFault {
    PortInUse,
    /// The system does not let Weaver listen on the port.
    NotPermitted,
    Other,
}

#[derive(Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "I2pBrowsingUnrouted")]
enum I2pBrowsingUnrouted {
    /// No saved route ends in an enabled built-in I2P proxy.
    NoPath,
    /// Saved routes reach built-in I2P proxies by different paths.
    PathsDiffer,
}

/// What was chosen for a site's scripts.
#[derive(Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "I2pSiteScriptsChoice")]
pub(super) enum I2pSiteScriptsChoice {
    /// Nothing. `openI2pSite` opens the site once something is.
    NotChosen,
    On,
    Off,
}

impl From<store::SiteScriptsChoice> for I2pSiteScriptsChoice {
    fn from(choice: store::SiteScriptsChoice) -> Self {
        match choice {
            store::SiteScriptsChoice::NotChosen => Self::NotChosen,
            store::SiteScriptsChoice::On => Self::On,
            store::SiteScriptsChoice::Off => Self::Off,
        }
    }
}

/// A setting left out stays as it is.
#[derive(InputObject)]
#[graphql(name = "I2pBrowsingInput")]
pub(super) struct I2pBrowsingInput {
    enabled: Option<bool>,
    /// 1 to 65535.
    port: Option<i32>,
    bind: Option<I2pBrowsingBind>,
}

/// The login of a browser on another host.
#[derive(SimpleObject)]
#[graphql(name = "I2pBrowsingLogin")]
pub(super) struct I2pBrowsingLogin {
    username: String,
    /// Shown this once: only its hash is kept.
    password: String,
}

#[derive(SimpleObject)]
#[graphql(name = "I2pBrowsingSaved")]
pub(super) struct I2pBrowsingSaved {
    /// The login made with browsing first enabled. Null on any other save.
    login: Option<I2pBrowsingLogin>,
}

/// A page of the sites known by name, and which address book is held.
#[derive(SimpleObject)]
#[graphql(name = "I2pAddressBookPage")]
pub(super) struct I2pAddressBookPage {
    items: Vec<I2pAddressBookName>,
    /// The `after` of the next page. Null on the last.
    next_after: Option<String>,
    /// The release held. Null while there is none.
    release: Option<u32>,
    fetched_at: Option<DateTime<Utc>>,
    /// Whether an update that was asked for has not ended yet.
    updating: bool,
    /// Why the last update gave no book. Null once one succeeds.
    update_failure: Option<starter_list::I2pListUpdateFailure>,
}

#[derive(SimpleObject)]
#[graphql(name = "I2pAddressBookName")]
struct I2pAddressBookName {
    name: String,
    /// What the site's `.b32.i2p` name has before that ending. Null for an
    /// `OWN` site whose `name` is no such name.
    b32: Option<String>,
    /// Whether the operator marked it as a favourite.
    favorite: bool,
    source: I2pAddressBookSource,
    /// Where Weaver serves the site's icon, beneath its base URL. Null until
    /// one is saved as the site is shown.
    icon: Option<String>,
}

// What a listed site is read for beside its row.
weaver_server_api_core::selected_field::selected_fields! {
    I2pAddressBookNameField of "I2pAddressBookName" {
        Icon => "icon",
    }
}

/// Where a listed I2P site is from.
#[derive(Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "I2pAddressBookSource")]
enum I2pAddressBookSource {
    /// The address book.
    Book,
    /// The operator: a favourite the address book does not have.
    Own,
}

impl From<store::SiteSource> for I2pAddressBookSource {
    fn from(source: store::SiteSource) -> Self {
        match source {
            store::SiteSource::Book => Self::Book,
            store::SiteSource::Own => Self::Own,
        }
    }
}

// What a page of the book is read for.
weaver_server_api_core::selected_field::selected_fields! {
    I2pAddressBookPageField of "I2pAddressBookPage" {
        Items => "items",
        NextAfter => "nextAfter",
        Release => "release",
        FetchedAt => "fetchedAt",
    }
}

impl From<store::BrowsingBind> for I2pBrowsingBind {
    fn from(bind: store::BrowsingBind) -> Self {
        match bind {
            store::BrowsingBind::Loopback => Self::Loopback,
            store::BrowsingBind::AllInterfaces => Self::AllInterfaces,
        }
    }
}

impl From<I2pBrowsingBind> for store::BrowsingBind {
    fn from(bind: I2pBrowsingBind) -> Self {
        match bind {
            I2pBrowsingBind::Loopback => Self::Loopback,
            I2pBrowsingBind::AllInterfaces => Self::AllInterfaces,
        }
    }
}

impl From<BrowsingBindFault> for I2pBrowsingBindFault {
    fn from(fault: BrowsingBindFault) -> Self {
        match fault {
            BrowsingBindFault::PortInUse => Self::PortInUse,
            BrowsingBindFault::NotPermitted => Self::NotPermitted,
            BrowsingBindFault::Other => Self::Other,
        }
    }
}

impl From<BrowsingUnrouted> for I2pBrowsingUnrouted {
    fn from(cause: BrowsingUnrouted) -> Self {
        match cause {
            BrowsingUnrouted::NoPath => Self::NoPath,
            BrowsingUnrouted::PathsDiffer => Self::PathsDiffer,
        }
    }
}

impl I2pBrowsingInput {
    fn over(
        self,
        saved: &store::BrowsingSettings,
        offered: &[store::BrowsingBind],
    ) -> Result<store::BrowsingSettings> {
        let port = match self.port {
            None => saved.port,
            Some(port) => u16::try_from(port)
                .ok()
                .and_then(NonZeroU16::new)
                .ok_or_else(|| invalid_input("The port is 1 to 65535."))?,
        };
        let bind = match self.bind.map(Into::into) {
            None => saved.bind,
            Some(bind) if offered.contains(&bind) => bind,
            Some(_) => {
                use graphql_turbo::ErrorExtensions;
                return Err(
                    invalid_input("This install does not offer that `bind`.").extend_with(
                        |_, extensions| extensions.set("reason", I2pReason::BrowsingBindNotOffered),
                    ),
                );
            }
        };
        Ok(store::BrowsingSettings {
            enabled: self.enabled.unwrap_or(saved.enabled),
            port,
            bind,
            login: saved.login.clone(),
        })
    }
}

pub(super) fn no_randomness<E>(_: E) -> graphql_turbo::Error {
    graphql_error(
        RefusalCode::Internal,
        "The system gave no randomness for a password.",
    )
}

// A login with a new password, for `username` or a new one.
fn made(username: Option<String>) -> Result<(store::BrowsingLogin, I2pBrowsingLogin)> {
    let username = match username {
        Some(username) => username,
        None => new_browsing_username().map_err(no_randomness)?,
    };
    let password = new_browsing_password().map_err(no_randomness)?;
    let kept = store::BrowsingLogin {
        username: username.clone(),
        password_hash: hash_api_key(&password),
    };
    Ok((kept, I2pBrowsingLogin { username, password }))
}

// Refuses, in a build without browsing, what changes or fetches any of it.
pub(super) fn require_browsing(ctx: &Context<'_>) -> Result<Arc<ProxyRuntime>> {
    ctx.data::<weaver_server_core::Database>()?
        .i2p_browsing()
        .required()
        .map_err(left_out)?;
    runtime(ctx)
}

// Refuses what needs browsing turned on while it is off.
pub(super) async fn require_on(runtime: &ProxyRuntime) -> Result<()> {
    let settings = runtime.network.i2p_browsing_store().settings().await;
    if !settings.map_err(unavailable)?.enabled {
        use graphql_turbo::ErrorExtensions;
        return Err(graphql_error(RefusalCode::Conflict, "I2P browsing is off.")
            .extend_with(|_, extensions| extensions.set("reason", I2pReason::BrowsingOff)));
    }
    Ok(())
}

pub(super) async fn read(ctx: &Context<'_>) -> Result<I2pBrowsing> {
    let runtime = runtime(ctx)?;
    let network = &runtime.network;
    let settings = network.i2p_browsing_settings().await.map_err(unavailable)?;
    let (listener, bind_fault) = match *network.i2p_browsing().listener().borrow() {
        BrowsingListener::Off => (I2pBrowsingListener::Off, None),
        BrowsingListener::Listening => (I2pBrowsingListener::Listening, None),
        BrowsingListener::Failed(fault) => (I2pBrowsingListener::Failed, Some(fault.into())),
    };
    Ok(I2pBrowsing {
        enabled: settings.enabled,
        port: settings.port.get(),
        bind: settings.bind.into(),
        bind_choices: network
            .i2p_browsing_binds()
            .iter()
            .map(|bind| (*bind).into())
            .collect(),
        username: settings.login.map(|login| login.username),
        listener,
        bind_fault,
        unrouted: network.i2p_browsing_routed().err().map(Into::into),
        check_host: CHECK_HOST,
    })
}

pub(super) async fn save(ctx: &Context<'_>, input: I2pBrowsingInput) -> Result<I2pBrowsingSaved> {
    let passes = ctx.data::<site_pass::I2pSitePasses>()?.clone();
    mutate_for(require_browsing(ctx)?, move |runtime| async move {
        let saved = runtime.network.i2p_browsing_store().settings().await;
        let saved = saved.map_err(unavailable)?;
        let mut next = input.over(&saved, runtime.network.i2p_browsing_binds())?;
        let mut login = None;
        if next.enabled && next.login.is_none() {
            let (kept, shown) = made(None)?;
            next.login = Some(kept);
            login = Some(shown);
        }
        if next == saved {
            return Ok(Saved(Ok(I2pBrowsingSaved { login: None }), None));
        }
        let on = next.enabled;
        let Saved(done, work) = store_settings(&runtime, saved.enabled, next).await;
        if !on {
            passes.end_all();
        }
        if done.is_ok() && login.is_some() {
            tracing::info!("I2P browsing login created");
        }
        Ok(Saved(done.map(|()| I2pBrowsingSaved { login }), work))
    })
    .await
}

pub(super) async fn new_password(ctx: &Context<'_>) -> Result<I2pBrowsingLogin> {
    mutate_for(require_browsing(ctx)?, move |runtime| async move {
        let saved = runtime.network.i2p_browsing_store().settings().await;
        let mut next = saved.map_err(unavailable)?;
        let (kept, shown) = made(next.login.take().map(|login| login.username))?;
        next.login = Some(kept);
        let Saved(done, work) = store_settings(&runtime, next.enabled, next).await;
        if done.is_ok() {
            tracing::info!("I2P browsing password replaced");
        }
        Ok(Saved(done.map(|()| shown), work))
    })
    .await
}

// Save `next`, and leave the listener, the route and the address book to
// follow it.
async fn store_settings(
    runtime: &Arc<ProxyRuntime>,
    was_enabled: bool,
    next: store::BrowsingSettings,
) -> Saved {
    let done = runtime
        .network
        .i2p_browsing_store()
        .save_settings(&next)
        .await;
    if let Err(fault) = &done
        && fault.wrote_nothing()
    {
        return Saved(done.map_err(unavailable), None);
    }
    // The write may stand even where the answer to it was lost: what runs
    // reads the settings again either way.
    let browsing = Arc::clone(runtime.network.i2p_browsing());
    let rerouted = next.enabled != was_enabled;
    if done.is_ok() {
        tracing::info!(
            enabled = next.enabled,
            port = next.port,
            bind = ?runtime.network.i2p_browsing_bind(next.bind),
            "I2P browsing settings saved"
        );
        if rerouted {
            browsing.note_book(None);
            if next.enabled {
                browsing.want_book();
            }
        }
    }
    let runtime = Arc::clone(runtime);
    let work: Followup = Box::pin(async move {
        // Browsing's route is there only while it is on.
        if rerouted {
            let _routes = runtime.mutations.lock().await;
            if runtime.reload().await.is_err() {
                tracing::warn!("route refresh after an I2P browsing change failed");
            }
        }
        browsing.settings_saved();
    });
    Saved(done.map_err(unavailable), Some(work))
}

pub(super) async fn update_book(ctx: &Context<'_>) -> Result<bool> {
    let runtime = require_browsing(ctx)?;
    require_on(&runtime).await?;
    runtime.network.i2p_browsing().want_book();
    Ok(true)
}

// `host` as a site's is written, or refused as no such.
fn site(host: &str) -> Result<String> {
    site_host(host).ok_or_else(|| names::refused(store::NameRefusal::Name))
}

pub(super) async fn is_favorite(ctx: &Context<'_>, host: &str) -> Result<bool> {
    let runtime = require_browsing(ctx)?;
    require_on(&runtime).await?;
    let host = site(host)?;
    let book = runtime.network.i2p_browsing_store();
    book.is_favorite(&host).await.map_err(unavailable)
}

pub(super) async fn scripts_choice(ctx: &Context<'_>, host: &str) -> Result<I2pSiteScriptsChoice> {
    let runtime = require_browsing(ctx)?;
    require_on(&runtime).await?;
    let host = site(host)?;
    let store = runtime.network.i2p_browsing_store();
    let choice = store.site_scripts(&host).await.map_err(unavailable)?;
    Ok(choice.into())
}

pub(super) async fn set_favorite(ctx: &Context<'_>, name: &str, favorite: bool) -> Result<bool> {
    let runtime = require_browsing(ctx)?;
    let name = site(name)?;
    let book = runtime.network.i2p_browsing_store();
    let set = book.set_favorite(&name, favorite, now()?).await;
    match set.map_err(unavailable)? {
        store::SetFavorite::Saved => {
            tracing::info!(favorite, "I2P site favourite saved");
            Ok(true)
        }
        store::SetFavorite::Full => {
            use graphql_turbo::ErrorExtensions;
            let message = format!(
                "At most {} sites are favourites.",
                store::MAX_SITE_FAVORITES
            );
            Err(invalid_input(message)
                .extend_with(|_, extensions| extensions.set("reason", I2pReason::FavoritesFull)))
        }
    }
}

pub(super) async fn book(
    ctx: &Context<'_>,
    filter: Option<String>,
    first: Option<u32>,
    after: Option<String>,
    favorites: bool,
) -> Result<I2pAddressBookPage> {
    use I2pAddressBookPageField as Field;
    let filter = filter.map(|filter| filter.trim().to_owned());
    if filter.as_ref().is_some_and(|f| f.len() > MAX_FILTER) {
        return Err(invalid_input("The filter is at most 255 characters."));
    }
    // A name of the book can be longer than a host is.
    let after = after
        .map(|after| site_host(&after).map_or_else(|| names::canonical(&after), Ok))
        .transpose()?;
    let limit = first.map_or(DEFAULT_PAGE, |first| first as usize);
    let limit = limit.min(store::MAX_BOOK_PAGE);
    let sites = if favorites {
        store::BookSites::Favorites
    } else {
        store::BookSites::All
    };
    let runtime = runtime(ctx)?;
    let network = &runtime.network;
    let built = network.i2p_browsing_built();
    let book = network.i2p_browsing_store();
    let fields = ctx.look_ahead();
    let page =
        if built && limit > 0 && (Field::Items.asked(&fields) || Field::NextAfter.asked(&fields)) {
            book.book_page(sites, filter.as_deref(), after.as_deref(), limit)
                .await
                .map_err(unavailable)?
        } else {
            weaver_i2p_router::Page {
                rows: Vec::new(),
                more: false,
            }
        };
    let held = if built && (Field::Release.asked(&fields) || Field::FetchedAt.asked(&fields)) {
        book.book_release().await.map_err(unavailable)?
    } else {
        None
    };
    let items = Field::Items.within(&fields);
    let icons = if I2pAddressBookNameField::Icon.asked(&items) {
        let names: Vec<&str> = page.rows.iter().map(|site| site.name.as_str()).collect();
        book.site_icons_saved(&names).await.map_err(unavailable)?
    } else {
        Default::default()
    };
    let icon = |name: &str| {
        let saved = icons.get(name)?;
        Some(format!("/i2p/icon/{name}?v={}", saved.0))
    };
    let next_after = page.rows.last().filter(|_| page.more);
    Ok(I2pAddressBookPage {
        next_after: next_after.map(|site| site.name.clone()),
        items: page
            .rows
            .into_iter()
            .map(|site| I2pAddressBookName {
                icon: icon(&site.name),
                name: site.name,
                b32: site.b32,
                favorite: site.favorite,
                source: site.source.into(),
            })
            .collect(),
        release: held.map(|held| held.release.get()),
        fetched_at: held.and_then(|held| {
            let seconds = i64::try_from(held.fetched_at.0).ok()?;
            DateTime::from_timestamp(seconds, 0)
        }),
        updating: network.i2p_browsing().book_updating(),
        update_failure: network.i2p_browsing().book_failure().map(Into::into),
    })
}
