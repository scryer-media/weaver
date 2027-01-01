// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, InputObject, MaybeUndefined, Object, Result, SimpleObject};
use weaver_server_api_core::auth::AdminGuard;
use weaver_server_api_core::observability::{refusal_error, spawn_blocking_db};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_shared::routes::{refresh, runtime};
use weaver_server_core::proxies::ProxiesPersistenceQueries;
use weaver_server_core::{
    Database, SchedulerHandle,
    proxies::{self, NetworkRefusal, ProxyProfile},
};

/// I2P: the tunnels the router builds. Out-of-range values are refused.
#[derive(Clone, Copy, Debug, InputObject)]
#[graphql(name = "I2pTunnelsInput")]
pub struct I2pTunnelsInput {
    #[graphql(default = 3)]
    pub inbound_quantity: u8,
    #[graphql(default = 3)]
    pub outbound_quantity: u8,
    #[graphql(default = 3)]
    pub inbound_length: u8,
    #[graphql(default = 3)]
    pub outbound_length: u8,
    #[graphql(default)]
    pub inbound_length_variance: i8,
    #[graphql(default)]
    pub outbound_length_variance: i8,
}
impl From<I2pTunnelsInput> for proxies::I2pTunnels {
    fn from(t: I2pTunnelsInput) -> Self {
        Self {
            inbound_quantity: t.inbound_quantity,
            outbound_quantity: t.outbound_quantity,
            inbound_length: t.inbound_length,
            outbound_length: t.outbound_length,
            inbound_length_variance: t.inbound_length_variance,
            outbound_length_variance: t.outbound_length_variance,
        }
    }
}

#[derive(InputObject)]
pub struct ProxyProfileInput {
    pub name: String,
    pub kind: ProxyKind,
    pub enabled: bool,
    pub host: String,
    pub port: u16,
    /// WireGuard only: the tunnel's own DNS servers, as IPs. Omitted keeps
    /// the saved list; a new proxy starts with none.
    pub dns_servers: Option<Vec<String>>,
    #[graphql(default)]
    pub tunnel_addresses: Vec<String>,
    pub peer_public_key: Option<String>,
    #[graphql(default = 1280)]
    pub mtu: u16,
    pub keepalive_seconds: Option<u16>,
    #[graphql(default = 30)]
    pub timeout_seconds: u32,
    #[graphql(default)]
    pub natpmp: bool,
    pub forwarded_port: Option<u16>,
    /// I2P only: the tunnels the router builds. Omitted keeps the saved
    /// ones; a new proxy starts with the defaults.
    #[graphql(name = "i2p")]
    pub i2p: Option<I2pTunnelsInput>,
    /// Which router the I2P proxy uses. Omit to keep the saved mode.
    /// A new proxy defaults to EXTERNAL.
    #[graphql(name = "i2pMode")]
    pub i2p_mode: Option<I2pMode>,
    pub username: MaybeUndefined<String>,
    pub password: MaybeUndefined<String>,
    pub private_key: MaybeUndefined<String>,
    pub passphrase: MaybeUndefined<String>,
    pub preshared_key: MaybeUndefined<String>,
    /// The DNS profile that finds the proxy's own address: 0, System, or a
    /// PROXY_NAME profile. Absent is 0 on create and keeps the saved one on
    /// update.
    pub dns_profile_id: Option<u32>,
}
fn secret_update(target: &mut Option<String>, value: MaybeUndefined<String>) {
    match value {
        MaybeUndefined::Undefined => {}
        MaybeUndefined::Null => *target = None,
        MaybeUndefined::Value(value) => *target = (!value.is_empty()).then_some(value),
    }
}
impl ProxyProfileInput {
    fn profile(self, id: u32, existing: Option<&ProxyProfile>) -> Result<ProxyProfile> {
        if existing.is_some_and(|p| p.kind != self.kind.into()) {
            return Err(refusal_error(NetworkRefusal::ProxyKindImmutable));
        }
        if matches!(self.kind, ProxyKind::Ssh)
            && matches!(&self.password, MaybeUndefined::Value(password) if !password.is_empty())
        {
            return Err(refusal_error(NetworkRefusal::ProxySshPasswordUnsupported));
        }
        let mut secrets = existing.map_or_default(|p| p.secrets.clone());
        secret_update(&mut secrets.username, self.username);
        secret_update(&mut secrets.password, self.password);
        secret_update(&mut secrets.private_key, self.private_key);
        secret_update(&mut secrets.passphrase, self.passphrase);
        secret_update(&mut secrets.preshared_key, self.preshared_key);
        let dns_servers = match (self.dns_servers, existing) {
            (Some(servers), _) => servers
                .iter()
                .map(|server| server.trim().parse::<std::net::IpAddr>())
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| refusal_error(NetworkRefusal::ProxyDnsServerInvalid))?,
            (None, Some(existing)) => existing.dns_servers.clone(),
            (None, None) => Vec::new(),
        };
        let mut profile = ProxyProfile {
            id,
            name: self.name.trim().into(),
            kind: self.kind.into(),
            enabled: self.enabled,
            host: self.host.trim().trim_matches(['[', ']']).into(),
            port: self.port,
            dns_servers,
            tunnel_addresses: self.tunnel_addresses,
            peer_public_key: self.peer_public_key,
            mtu: self.mtu,
            keepalive_seconds: self.keepalive_seconds,
            timeout_seconds: self.timeout_seconds,
            host_key_fingerprint: existing.and_then(|p| p.host_key_fingerprint.clone()),
            // Only a WireGuard tunnel takes a forwarded port; with NAT-PMP the
            // gateway picks it.
            natpmp: self.kind == ProxyKind::WireGuard && self.natpmp,
            forwarded_port: self
                .forwarded_port
                .filter(|port| *port != 0 && self.kind == ProxyKind::WireGuard && !self.natpmp),
            // Only an I2P proxy keeps tunnel settings.
            i2p: (self.kind == ProxyKind::I2p).then(|| {
                self.i2p
                    .map(Into::into)
                    .or(existing.and_then(|p| p.i2p))
                    .unwrap_or_default()
            }),
            // Only an I2P proxy has a router mode.
            i2p_mode: match self.kind {
                ProxyKind::I2p => self
                    .i2p_mode
                    .map(Into::into)
                    .or(existing.map(|p| p.i2p_mode))
                    .unwrap_or_default(),
                ProxyKind::HttpConnect
                | ProxyKind::Http3Connect
                | ProxyKind::Socks5
                | ProxyKind::Ssh
                | ProxyKind::WireGuard => proxies::I2pMode::External,
            },
            revision: 0,
            dns_profile_id: self
                .dns_profile_id
                .or(existing.map(|p| p.dns_profile_id))
                .unwrap_or(proxies::SYSTEM_DNS_PROFILE_ID),
            registered_dns_servers: existing.and_then(|p| p.registered_dns_servers.clone()),
            secrets,
        };
        profile.revision = profile.saved_revision(existing).ok_or_else(|| {
            weaver_server_api_core::auth::graphql_error(
                RefusalCode::Internal,
                "proxy revision exhausted",
            )
        })?;
        profile.validate().map_err(refusal_error)?;
        Ok(profile)
    }
}

// Refuse a posting route the operator may not save, by its code, as
// `draft_route` refuses a download route. Nothing is built or dialled.
pub(crate) fn validate_posting_route(
    ctx: &Context<'_>,
    change: &weaver_server_core::servers::persistence::PostingRouteChange,
) -> Result<()> {
    use weaver_server_core::servers::persistence::PostingRouteChange;
    let PostingRouteChange::Save(policy) = change else {
        return Ok(());
    };
    runtime(ctx)?
        .network
        .validate_policy(policy)
        .map_err(refusal_error)
}

// Take a saved change to proxy `profile`: the routes reload, and the usenet
// servers' connections are rebuilt only when a server's route goes through
// the proxy. A proxy no server route names feeds no usenet connection.
fn refresh_profile<'a>(
    ctx: &'a Context<'_>,
    profile: u32,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(async move {
        refresh(ctx).await?;
        let handle = ctx.data::<SchedulerHandle>()?;
        let feeds_servers = handle
            .proxy_runtime()
            .is_some_and(|runtime| runtime.network.feeds_servers(profile));
        if feeds_servers && handle.server_transfer_policy().is_some() {
            weaver_server_core::runtime::rebuild_nntp_from_config(ctx.data()?, handle)
                .await
                .map_err(weaver_server_api_core::observability::scheduler_error)?;
        }
        Ok(())
    })
}

pub mod i2p;
pub use i2p::I2pSubscription;
pub use i2p::page_look::{I2pColorScheme, I2pSiteColors, PageColors, PageLook};
pub use i2p::site_pass::{
    I2pSitePage, I2pSitePasses, KeptPage, MAX_HOLDER_PASSES, MAX_KEPT_BYTES, MAX_KEPT_PAGE_BYTES,
    MAX_KEPT_PAGES, MAX_SITE_HELD, MAX_SITE_HELD_BYTES, MAX_SITE_PASSES, PageIcon, PassHolder,
    SITE_HELD_FOR, SITE_PASS_IDLE, SiteTab,
};

use weaver_server_api_types::proxies::{I2pMode, PathTestCode, ProxyKind, ProxyProfileGql};

#[derive(Default, graphql_turbo::MergedObject)]
pub struct ProxiesQuery(ProfilesQuery, i2p::I2pQuery);

#[derive(Default)]
struct ProfilesQuery;
#[Object]
impl ProfilesQuery {
    #[graphql(guard = "AdminGuard")]
    async fn proxy_profiles(&self, ctx: &Context<'_>) -> Result<Vec<ProxyProfileGql>> {
        let db = ctx.data::<Database>()?.clone();
        Ok(
            spawn_blocking_db("proxies.list", move || db.list_proxy_profiles())
                .await?
                .into_iter()
                .map(Into::into)
                .collect(),
        )
    }
}

#[derive(SimpleObject)]
pub struct ProxyTestResult {
    pub success: bool,
    pub code: PathTestCode,
    // The outcome in English, for a client with no sentence for its code.
    pub message: String,
    // The values the client's sentence for the code may name.
    pub params: graphql_turbo::Json<weaver_json::Map>,
}

#[derive(Default, graphql_turbo::MergedObject)]
pub struct ProxiesMutation(ProfilesMutation, i2p::I2pMutation);

/// The route and the DNS profile the operator confirms when the built-in I2P
/// router is enabled for the first time.
#[derive(InputObject)]
pub struct I2pFirstEnableInput {
    /// The egress the router leaves on.
    pub egress_id: u32,
    /// The proxies the router is reached through, outermost first. Empty is
    /// the egress itself.
    pub proxy_ids: Vec<u32>,
    /// Who answers the router's own lookups. 0 is System.
    pub dns_profile_id: u32,
}

impl From<I2pFirstEnableInput> for proxies::I2pFirstEnable {
    fn from(input: I2pFirstEnableInput) -> Self {
        Self {
            egress_id: input.egress_id,
            proxy_ids: input.proxy_ids,
            dns_profile_id: input.dns_profile_id,
        }
    }
}

#[derive(Default)]
struct ProfilesMutation;
#[Object]
impl ProfilesMutation {
    /// Save a proxy. The first built-in I2P router enabled needs
    /// `i2pFirstEnable`, and is refused with I2P_ROUTE_AND_DNS_UNCONFIRMED
    /// without it.
    #[graphql(guard = "AdminGuard")]
    async fn save_proxy_profile(
        &self,
        ctx: &Context<'_>,
        id: Option<u32>,
        input: ProxyProfileInput,
        i2p_first_enable: Option<I2pFirstEnableInput>,
    ) -> Result<ProxyProfileGql> {
        let runtime = runtime(ctx)?;
        let _guard = runtime.mutations.lock().await;
        let db = ctx.data::<Database>()?.clone();
        let read_db = db.clone();
        let profiles =
            spawn_blocking_db("proxies.load", move || read_db.list_proxy_profiles()).await?;
        let existing = id
            .map(|id| {
                profiles
                    .iter()
                    .find(|p| p.id == id)
                    .ok_or_else(|| refusal_error(NetworkRefusal::ProxyNotFound))
            })
            .transpose()?;
        if id.is_none() && profiles.len() >= 128 {
            return Err(refusal_error(NetworkRefusal::ProxyLimitReached));
        }
        let id = id.unwrap_or(
            profiles
                .iter()
                .map(|p| p.id)
                .max()
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| {
                    weaver_server_api_core::auth::graphql_error(
                        RefusalCode::Internal,
                        "proxy IDs exhausted",
                    )
                })?,
        );
        let profile = input.profile(id, existing)?;
        // A save that changes nothing keeps the revision, and everything
        // built from the profile is keyed by it: nothing is rebuilt. The DNS
        // profile the proxy selects is no part of the revision: a change of
        // it alone reloads the names, and every session and connection
        // stays.
        let unchanged = existing.is_some_and(|existing| existing.revision == profile.revision);
        let first_enable = i2p_first_enable.map(proxies::I2pFirstEnable::from);
        if first_enable.is_some()
            && !(profile.enabled && profile.i2p_mode == proxies::I2pMode::BuiltIn)
        {
            return Err(weaver_server_api_core::auth::graphql_error(
                RefusalCode::InvalidInput,
                "i2pFirstEnable is for an enabled built-in I2P router",
            ));
        }
        let routed = first_enable.is_some();
        let profile = spawn_blocking_db("proxies.save", move || match &first_enable {
            Some(confirmed) => db.save_first_i2p_router(&profile, confirmed),
            None => db.save_proxy_profile(&profile),
        })
        .await?;
        let renamed =
            existing.is_some_and(|existing| existing.dns_profile_id != profile.dns_profile_id);
        if !unchanged {
            refresh_profile(ctx, id).await?;
        } else if renamed || routed {
            refresh(ctx).await?;
        }
        // Turning I2P on for the first time adds a tracker rule, which the
        // torrents take once its route is loaded.
        if (!unchanged || routed) && profile.kind == proxies::ProxyKind::I2p && profile.enabled {
            weaver_server_api_shared::torrents::reload_tracker_rules(ctx).await?;
        }
        Ok(profile.into())
    }
    // Refused while a pool or a route still uses the proxy, naming them all,
    // unless the caller says what becomes of them: `replaceWith` puts another
    // proxy in its place, and `takeOut` takes it out of each. Neither changes
    // whether a route may go direct, and neither leaves a route with no proxy.
    #[graphql(guard = "AdminGuard")]
    async fn delete_proxy_profile(
        &self,
        ctx: &Context<'_>,
        id: u32,
        replace_with: Option<u32>,
        #[graphql(default = false)] take_out: bool,
    ) -> Result<bool> {
        let removal = match (replace_with, take_out) {
            (Some(_), true) => {
                return Err(weaver_server_api_core::auth::graphql_error(
                    RefusalCode::InvalidInput,
                    "replaceWith and takeOut cannot be given together",
                ));
            }
            (Some(with), false) => proxies::ProxyRemoval::Replaced(with),
            (None, true) => proxies::ProxyRemoval::TakenOut,
            (None, false) => proxies::ProxyRemoval::Refused,
        };
        let runtime = runtime(ctx)?;
        let _guard = runtime.mutations.lock().await;
        let db = ctx.data::<Database>()?.clone();
        let moved = spawn_blocking_db("proxies.delete", move || {
            db.remove_proxy_profile(id, removal)
        })
        .await?;
        // The reload ends each usenet connection that went through the proxy,
        // and its server dials its route as it is now.
        crate::networking::routes_saved(ctx, &moved).await?;
        Ok(true)
    }
    #[graphql(guard = "AdminGuard")]
    async fn reset_proxy_host_key(&self, ctx: &Context<'_>, id: u32) -> Result<ProxyProfileGql> {
        let runtime = runtime(ctx)?;
        let _guard = runtime.mutations.lock().await;
        let db = ctx.data::<Database>()?.clone();
        let read_db = db.clone();
        let mut profile = spawn_blocking_db("proxies.load", move || read_db.list_proxy_profiles())
            .await?
            .into_iter()
            .find(|p| p.id == id)
            .ok_or_else(|| refusal_error(NetworkRefusal::ProxyNotFound))?;
        if profile.kind != proxies::ProxyKind::Ssh {
            return Err(refusal_error(NetworkRefusal::ProxyHostKeyNotSsh));
        }
        profile.host_key_fingerprint = None;
        profile.revision = profile.revision.checked_add(1).ok_or_else(|| {
            weaver_server_api_core::auth::graphql_error(
                RefusalCode::Internal,
                "proxy revision exhausted",
            )
        })?;
        let saved = profile.clone();
        let profile = spawn_blocking_db("proxies.reset_trust", move || {
            db.reset_proxy_host_key(&saved)
        })
        .await?;
        refresh_profile(ctx, id).await?;
        Ok(profile.into())
    }
    // A test names the route it goes through; this one names none, so it is
    // refused.
    #[graphql(
        guard = "AdminGuard",
        deprecation = "Use testVia with the route the proxy is tested through."
    )]
    async fn test_proxy_profile(&self, id: u32) -> Result<ProxyTestResult> {
        let _ = id;
        Err(refusal_error(NetworkRefusal::TestNeedsRoute))
    }
}
