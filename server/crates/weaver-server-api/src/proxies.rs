// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::networking::LegState;
use crate::refusal_code::RefusalCode;
use crate::{
    auth::AdminGuard,
    observability::{refusal_error, spawn_blocking_db},
};
use graphql_turbo::{
    ComplexObject, Context, Enum, InputObject, MaybeUndefined, Object, Result, SimpleObject,
};
use std::{sync::Arc, time::Duration};
use weaver_server_core::proxies::ProxiesPersistenceQueries;
use weaver_server_core::{
    Database, SchedulerHandle,
    proxies::{self, Consumer, NetworkRefusal, ProxyProfile, ProxyRuntime, RoutingPolicy},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "ProxyKind")]
pub enum ProxyKind {
    HttpConnect,
    #[graphql(name = "HTTP3_CONNECT")]
    Http3Connect,
    #[graphql(name = "SOCKS5")]
    Socks5,
    Ssh,
    WireGuard,
    #[graphql(name = "I2P")]
    I2p,
}
impl From<ProxyKind> for proxies::ProxyKind {
    fn from(v: ProxyKind) -> Self {
        match v {
            ProxyKind::HttpConnect => Self::HttpConnect,
            ProxyKind::Http3Connect => Self::Http3Connect,
            ProxyKind::Socks5 => Self::Socks5,
            ProxyKind::Ssh => Self::Ssh,
            ProxyKind::WireGuard => Self::WireGuard,
            ProxyKind::I2p => Self::I2p,
        }
    }
}
impl From<proxies::ProxyKind> for ProxyKind {
    fn from(v: proxies::ProxyKind) -> Self {
        match v {
            proxies::ProxyKind::HttpConnect => Self::HttpConnect,
            proxies::ProxyKind::Http3Connect => Self::Http3Connect,
            proxies::ProxyKind::Socks5 => Self::Socks5,
            proxies::ProxyKind::Ssh => Self::Ssh,
            proxies::ProxyKind::WireGuard => Self::WireGuard,
            proxies::ProxyKind::I2p => Self::I2p,
        }
    }
}

#[derive(Clone, Debug, InputObject)]
pub struct RoutingPolicyInput {
    pub proxy_ids: Vec<u32>,
    pub allow_direct: bool,
}
impl From<RoutingPolicyInput> for RoutingPolicy {
    fn from(v: RoutingPolicyInput) -> Self {
        Self {
            proxy_ids: v.proxy_ids,
            allow_direct: v.allow_direct,
            ..Default::default()
        }
    }
}
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "RoutingPolicy")]
pub struct RoutingPolicyGql {
    pub proxy_ids: Vec<u32>,
    pub allow_direct: bool,
}
impl From<RoutingPolicy> for RoutingPolicyGql {
    fn from(v: RoutingPolicy) -> Self {
        Self {
            proxy_ids: v.proxy_ids,
            allow_direct: v.allow_direct,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum RoutingState {
    Idle,
    Proxy,
    Direct,
    Blocked,
}
#[derive(SimpleObject)]
pub struct RoutingFailure {
    pub proxy_id: u32,
    // The failure in English, for a client with no sentence for its code.
    pub message: String,
    pub code: String,
    // The values the client's sentence for the code may name.
    pub params: graphql_turbo::Json<weaver_json::Map>,
}
impl RoutingFailure {
    fn new(proxy_id: u32, fault: &proxies::ProxyFault) -> Self {
        Self {
            proxy_id,
            message: fault.to_string(),
            code: fault.code().into(),
            params: graphql_turbo::Json(proxies::fault_params(fault)),
        }
    }
}
#[derive(SimpleObject)]
pub struct RoutingStatus {
    pub legs: Vec<crate::networking::NetworkLegFlow>,
    pub state: RoutingState,
    pub selected_proxy_id: Option<u32>,
    pub failures: Vec<RoutingFailure>,
}

/// I2P: which router a proxy uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "I2pMode")]
pub enum I2pMode {
    /// A router the operator runs, at the proxy's host and port.
    External,
    /// Weaver's own router. Leave the host empty and set port to zero.
    BuiltIn,
}
impl From<I2pMode> for proxies::I2pMode {
    fn from(v: I2pMode) -> Self {
        match v {
            I2pMode::External => Self::External,
            I2pMode::BuiltIn => Self::BuiltIn,
        }
    }
}
impl From<proxies::I2pMode> for I2pMode {
    fn from(v: proxies::I2pMode) -> Self {
        match v {
            proxies::I2pMode::External => Self::External,
            proxies::I2pMode::BuiltIn => Self::BuiltIn,
        }
    }
}

/// I2P: the tunnels the router builds for the leg's session.
#[derive(Clone, Copy, PartialEq, Eq, SimpleObject)]
#[graphql(name = "I2pTunnels")]
pub struct I2pTunnelsGql {
    pub inbound_quantity: u8,
    pub outbound_quantity: u8,
    pub inbound_length: u8,
    pub outbound_length: u8,
    pub inbound_length_variance: i8,
    pub outbound_length_variance: i8,
}
impl From<proxies::I2pTunnels> for I2pTunnelsGql {
    fn from(t: proxies::I2pTunnels) -> Self {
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

#[derive(Clone, PartialEq, SimpleObject)]
#[graphql(name = "ProxyProfile")]
pub struct ProxyProfileGql {
    pub id: u32,
    pub name: String,
    pub kind: ProxyKind,
    pub enabled: bool,
    pub host: String,
    pub port: u16,
    /// WireGuard: the tunnel's own DNS servers, asked in plain through the
    /// tunnel when a route's DNS profile has the proxy answer.
    pub dns_servers: Vec<String>,
    pub tunnel_addresses: Vec<String>,
    pub peer_public_key: Option<String>,
    pub tunnel_public_key: Option<String>,
    pub mtu: u16,
    pub keepalive_seconds: Option<u16>,
    pub timeout_seconds: u32,
    pub host_key_fingerprint: Option<String>,
    /// WireGuard: the gateway forwards a port over NAT-PMP.
    pub natpmp: bool,
    /// WireGuard: the port the provider forwards, always the same one.
    pub forwarded_port: Option<u16>,
    /// I2P: the tunnels the router builds. Null for every other kind.
    #[graphql(name = "i2p")]
    pub i2p: Option<I2pTunnelsGql>,
    /// I2P: which router the proxy uses. Null for every other kind.
    #[graphql(name = "i2pMode")]
    pub i2p_mode: Option<I2pMode>,
    pub has_username: bool,
    pub has_password: bool,
    pub has_private_key: bool,
    pub has_passphrase: bool,
    pub has_preshared_key: bool,
    /// The DNS profile that finds this proxy's own address when it is a
    /// name: 0, the built-in System profile, or a PROXY_NAME profile.
    pub dns_profile_id: u32,
}
impl From<ProxyProfile> for ProxyProfileGql {
    fn from(p: ProxyProfile) -> Self {
        let tunnel_public_key = if p.kind == proxies::ProxyKind::WireGuard {
            p.wireguard_spec().ok().map(|s| s.public_key())
        } else {
            None
        };
        let i2p = p.i2p_tunnels().map(Into::into);
        Self {
            id: p.id,
            name: p.name,
            kind: p.kind.into(),
            enabled: p.enabled,
            host: p.host,
            port: p.port,
            dns_servers: p.dns_servers.iter().map(ToString::to_string).collect(),
            tunnel_addresses: p.tunnel_addresses,
            peer_public_key: p.peer_public_key,
            tunnel_public_key,
            mtu: p.mtu,
            keepalive_seconds: p.keepalive_seconds,
            timeout_seconds: p.timeout_seconds,
            host_key_fingerprint: p.host_key_fingerprint,
            natpmp: p.natpmp,
            forwarded_port: p.forwarded_port,
            i2p,
            i2p_mode: (p.kind == proxies::ProxyKind::I2p).then(|| p.i2p_mode.into()),
            has_username: p.secrets.username.is_some(),
            has_password: p.secrets.password.is_some(),
            has_private_key: p.secrets.private_key.is_some(),
            has_passphrase: p.secrets.passphrase.is_some(),
            has_preshared_key: p.secrets.preshared_key.is_some(),
            dns_profile_id: p.dns_profile_id,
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
            secrets,
        };
        profile.revision = profile.saved_revision(existing).ok_or_else(|| {
            crate::auth::graphql_error(RefusalCode::Internal, "proxy revision exhausted")
        })?;
        profile.validate().map_err(refusal_error)?;
        Ok(profile)
    }
}

pub(crate) fn runtime(ctx: &Context<'_>) -> Result<Arc<ProxyRuntime>> {
    ctx.data::<SchedulerHandle>()?
        .proxy_runtime()
        .ok_or_else(|| {
            crate::auth::graphql_error(RefusalCode::Internal, "proxy runtime unavailable")
        })
}
pub(crate) fn draft_route(
    ctx: &Context<'_>,
    consumer: Consumer,
    input: Option<RoutingPolicy>,
) -> Result<Arc<proxies::DraftNetworkRoute>> {
    let runtime = runtime(ctx)?;
    let policy = input.unwrap_or_else(|| runtime.policy(consumer));
    // A route the operator may not save is refused by its code; a draft that
    // cannot be built for any other reason answers the code of its kind.
    runtime
        .network
        .validate_policy(&policy)
        .map_err(refusal_error)?;
    runtime
        .network
        .draft_route(consumer, policy, Duration::from_secs(30))
        .map_err(route_error)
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

// A route that could not be built, worded as it stands, under the code of
// its kind.
pub(crate) fn route_error(error: proxies::RouteError) -> graphql_turbo::Error {
    use proxies::RouteError;
    let message = error.to_string();
    match error {
        RouteError::Refused(refusal) => refusal_error(refusal),
        RouteError::Missing(_) | RouteError::ConsumerGone => {
            crate::auth::graphql_error(RefusalCode::NotFound, message)
        }
        RouteError::Invalid(_) | RouteError::NoFetches(_) => {
            crate::auth::graphql_error(RefusalCode::InvalidInput, message)
        }
        RouteError::Changing
        | RouteError::Stopped
        | RouteError::Full
        | RouteError::Allocation(_)
        | RouteError::MemberUnusable { .. }
        | RouteError::LegDown(_) => crate::auth::graphql_error(RefusalCode::Conflict, message),
        RouteError::Fault(_) => crate::auth::graphql_error(RefusalCode::Internal, message),
    }
}

#[cfg(test)]
mod route_error_tests {
    use super::*;
    use proxies::RouteError;

    // Each kind of route failure answers with its code and its sentence.
    #[test]
    fn each_route_failure_carries_the_code_of_its_kind() {
        let refusal = proxies::NetworkRefusal::PoolGone;
        let refused = route_error(RouteError::Refused(refusal.clone()));
        let direct = refusal_error(refusal);
        assert_eq!(refused.message, direct.message);
        assert_eq!(refused.extensions(), direct.extensions());
        let cases = [
            (
                RouteError::Missing(proxies::MissingPart::Proxy),
                "NOT_FOUND",
            ),
            (RouteError::ConsumerGone, "NOT_FOUND"),
            (
                RouteError::Invalid(proxies::HopInvalid::Http3NotFirst),
                "INVALID_INPUT",
            ),
            (RouteError::Changing, "CONFLICT"),
            (RouteError::Stopped, "CONFLICT"),
            (RouteError::Full, "CONFLICT"),
            (RouteError::MemberUnusable { proxy: 4, pool: 2 }, "CONFLICT"),
            (
                RouteError::LegDown(proxies::LegDown::QuotaReached),
                "CONFLICT",
            ),
            (
                RouteError::NoFetches(proxies::FetchlessRoute::Share),
                "INVALID_INPUT",
            ),
            (
                RouteError::Fault(proxies::RouteFault::Bridge(
                    proxies::BridgeFault::Credentials,
                )),
                "INTERNAL",
            ),
        ];
        for (error, code) in cases {
            let message = error.to_string();
            let refused = route_error(error);
            assert_eq!(refused.message, message);
            assert_eq!(
                refused.extensions().get("code"),
                Some(&graphql_turbo::Value::from(code))
            );
        }
    }
}
pub(crate) fn refresh<'a>(
    ctx: &'a Context<'_>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(async move { reload_routes(ctx.data::<SchedulerHandle>()?).await })
}

// Reload the routes from what is saved, when the server runs them.
pub(crate) async fn reload_routes(handle: &SchedulerHandle) -> Result<()> {
    if let Some(runtime) = handle.proxy_runtime() {
        runtime.reload().await.map_err(|error| {
            crate::auth::graphql_error(RefusalCode::Internal, error.to_string())
        })?;
    }
    Ok(())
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
                .map_err(crate::observability::scheduler_error)?;
        }
        Ok(())
    })
}

pub(crate) mod i2p;
pub use i2p::I2pSubscription;
pub use i2p::page_look::{I2pColorScheme, I2pSiteColors, PageColors, PageLook};
pub use i2p::site_pass::{
    I2pSitePage, I2pSitePasses, KeptPage, MAX_HOLDER_PASSES, MAX_KEPT_BYTES, MAX_KEPT_PAGE_BYTES,
    MAX_KEPT_PAGES, MAX_SITE_HELD, MAX_SITE_HELD_BYTES, MAX_SITE_PASSES, PageIcon, PassHolder,
    SITE_HELD_FOR, SITE_PASS_IDLE, SiteTab,
};

#[derive(Default, graphql_turbo::MergedObject)]
pub(crate) struct ProxiesQuery(ProfilesQuery, i2p::I2pQuery);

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
    pub code: String,
    // The outcome in English, for a client with no sentence for its code.
    pub message: String,
    // The values the client's sentence for the code may name.
    pub params: graphql_turbo::Json<weaver_json::Map>,
}

#[derive(Default, graphql_turbo::MergedObject)]
pub(crate) struct ProxiesMutation(ProfilesMutation, i2p::I2pMutation);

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
                    crate::auth::graphql_error(RefusalCode::Internal, "proxy IDs exhausted")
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
            return Err(crate::auth::graphql_error(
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
            crate::torrents::reload_tracker_rules(ctx).await?;
        }
        Ok(profile.into())
    }
    #[graphql(guard = "AdminGuard")]
    async fn delete_proxy_profile(&self, ctx: &Context<'_>, id: u32) -> Result<bool> {
        let runtime = runtime(ctx)?;
        let _guard = runtime.mutations.lock().await;
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_db("proxies.delete", move || db.delete_proxy_profile(id)).await?;
        refresh_profile(ctx, id).await?;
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
            crate::auth::graphql_error(RefusalCode::Internal, "proxy revision exhausted")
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

async fn policy_for(ctx: &Context<'_>, consumer: Consumer) -> Result<RoutingPolicyGql> {
    let db = ctx.data::<Database>()?.clone();
    Ok(
        spawn_blocking_db("proxies.routing", move || db.proxy_routing_policy(consumer))
            .await?
            .into(),
    )
}
pub(crate) fn status_for(ctx: &Context<'_>, consumer: Consumer) -> Result<RoutingStatus> {
    let legs = ctx
        .data::<SchedulerHandle>()?
        .proxy_runtime()
        .map_or_default(|runtime| {
            crate::networking::flow(&runtime)
                .legs
                .into_iter()
                .filter(|leg| leg.consumer == consumer.key())
                .collect::<Vec<_>>()
        });
    let status = match ctx.data::<SchedulerHandle>()?.proxy_runtime() {
        Some(runtime) => runtime
            .route(consumer, Duration::from_secs(30))
            .map_err(route_error)?
            .status(),
        None => proxies::RoutingStatus::default(),
    };
    let active = legs.iter().find(|leg| leg.state == LegState::Up);
    let selected_proxy_id = active.map_or(status.selected_proxy_id, |leg| leg.selected_proxy_id);
    let state = if let Some(leg) = active {
        if leg.selected_proxy_id.is_some() {
            RoutingState::Proxy
        } else {
            RoutingState::Direct
        }
    } else if !legs.is_empty()
        && legs
            .iter()
            .all(|leg| matches!(leg.state, LegState::Down | LegState::Blocked))
    {
        RoutingState::Blocked
    } else {
        match status.state {
            proxies::RouteState::Idle => RoutingState::Idle,
            proxies::RouteState::Proxy => RoutingState::Proxy,
            proxies::RouteState::Direct => RoutingState::Direct,
            proxies::RouteState::Blocked => RoutingState::Blocked,
        }
    };
    Ok(RoutingStatus {
        legs,
        state,
        selected_proxy_id,
        failures: status
            .failures
            .into_iter()
            .map(|(proxy_id, fault)| RoutingFailure::new(proxy_id, &fault))
            .collect(),
    })
}
// Server `id`'s saved posting route, `None` when it has none.
async fn saved_posting_policy(
    ctx: &Context<'_>,
    id: u32,
) -> Result<Option<proxies::RoutingPolicy>> {
    let db = ctx.data::<Database>()?.clone();
    spawn_blocking_db("network.posting_route", move || {
        db.saved_routing_policy(Consumer::Post(id))
    })
    .await
}
async fn posting_route_for(
    ctx: &Context<'_>,
    id: u32,
) -> Result<Option<crate::networking::RouteGql>> {
    Ok(saved_posting_policy(ctx, id).await?.map(Into::into))
}
async fn posting_policy_for(ctx: &Context<'_>, id: u32) -> Result<Option<RoutingPolicyGql>> {
    Ok(saved_posting_policy(ctx, id).await?.map(Into::into))
}
// The posting route's state, once the routes in force hold it; `None` while
// the server posts on its download route.
fn posting_status_for(ctx: &Context<'_>, id: u32) -> Result<Option<RoutingStatus>> {
    let consumer = Consumer::Post(id);
    let routed = ctx
        .data::<SchedulerHandle>()?
        .proxy_runtime()
        .is_some_and(|runtime| runtime.routes_consumer(consumer));
    if !routed {
        return Ok(None);
    }
    status_for(ctx, consumer).map(Some)
}
#[ComplexObject]
impl crate::servers::types::Server {
    async fn route(&self, ctx: &Context<'_>) -> Result<crate::networking::RouteGql> {
        let db = ctx.data::<Database>()?.clone();
        let id = self.id;
        Ok(spawn_blocking_db("network.consumer_route", move || {
            db.proxy_routing_policy(Consumer::Server(id))
        })
        .await?
        .into())
    }
    #[graphql(deprecation = "Use route for the full route; routing is the first-leg projection.")]
    async fn routing(&self, ctx: &Context<'_>) -> Result<RoutingPolicyGql> {
        policy_for(ctx, Consumer::Server(self.id)).await
    }
    async fn routing_status(&self, ctx: &Context<'_>) -> Result<RoutingStatus> {
        status_for(ctx, Consumer::Server(self.id))
    }
    /// The route the server's posts leave on, or null when it posts on its
    /// download route.
    async fn posting_route(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Option<crate::networking::RouteGql>> {
        posting_route_for(ctx, self.id).await
    }
    #[graphql(
        deprecation = "Use postingRoute for the full route; postingRouting is the first-leg projection."
    )]
    async fn posting_routing(&self, ctx: &Context<'_>) -> Result<Option<RoutingPolicyGql>> {
        posting_policy_for(ctx, self.id).await
    }
    /// The posting route's state, or null when the server posts on its
    /// download route.
    async fn posting_routing_status(&self, ctx: &Context<'_>) -> Result<Option<RoutingStatus>> {
        posting_status_for(ctx, self.id)
    }
}
#[ComplexObject]
impl crate::rss::types::RssFeed {
    async fn route(&self, ctx: &Context<'_>) -> Result<crate::networking::RouteGql> {
        let db = ctx.data::<Database>()?.clone();
        let id = self.id;
        Ok(spawn_blocking_db("network.consumer_route", move || {
            db.proxy_routing_policy(Consumer::Rss(id))
        })
        .await?
        .into())
    }
    #[graphql(deprecation = "Use route for the full route; routing is the first-leg projection.")]
    async fn routing(&self, ctx: &Context<'_>) -> Result<RoutingPolicyGql> {
        policy_for(ctx, Consumer::Rss(self.id)).await
    }
    async fn routing_status(&self, ctx: &Context<'_>) -> Result<RoutingStatus> {
        status_for(ctx, Consumer::Rss(self.id))
    }
}

#[ComplexObject]
impl crate::servers::types::ServerDetails {
    async fn route(&self, ctx: &Context<'_>) -> Result<crate::networking::RouteGql> {
        let db = ctx.data::<Database>()?.clone();
        let id = self.id;
        Ok(spawn_blocking_db("network.consumer_route", move || {
            db.proxy_routing_policy(Consumer::Server(id))
        })
        .await?
        .into())
    }
    #[graphql(deprecation = "Use route for the full route; routing is the first-leg projection.")]
    async fn routing(&self, ctx: &Context<'_>) -> Result<RoutingPolicyGql> {
        policy_for(ctx, Consumer::Server(self.id)).await
    }
    async fn routing_status(&self, ctx: &Context<'_>) -> Result<RoutingStatus> {
        status_for(ctx, Consumer::Server(self.id))
    }
    /// The route the server's posts leave on, or null when it posts on its
    /// download route.
    async fn posting_route(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Option<crate::networking::RouteGql>> {
        posting_route_for(ctx, self.id).await
    }
    #[graphql(
        deprecation = "Use postingRoute for the full route; postingRouting is the first-leg projection."
    )]
    async fn posting_routing(&self, ctx: &Context<'_>) -> Result<Option<RoutingPolicyGql>> {
        posting_policy_for(ctx, self.id).await
    }
    /// The posting route's state, or null when the server posts on its
    /// download route.
    async fn posting_routing_status(&self, ctx: &Context<'_>) -> Result<Option<RoutingStatus>> {
        posting_status_for(ctx, self.id)
    }
}
