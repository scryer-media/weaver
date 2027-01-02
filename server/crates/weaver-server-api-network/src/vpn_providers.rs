// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Linked VPN provider accounts: the providers Weaver knows, the accounts the
// operator linked, their server lists, and proxies made from their servers.
// Every field and mutation is ADMIN only. No answer carries an account's
// session, its tunnel's keys, or anything typed to sign in.

use graphql_turbo::{ComplexObject, Context, Enum, InputObject, Object, Result, SimpleObject};
use weaver_server_api_core::auth::AdminGuard;
use weaver_server_api_core::observability::{refusal_error, spawn_blocking_db, state_error};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_types::proxies::ProxyProfileGql;
use weaver_server_core::Database;
use weaver_server_core::proxies::NetworkRefusal;
use weaver_server_core::vpn_accounts::{
    self as vpn, AccountTunnel, BuiltinProvider, ProviderDescriptor, ProviderServer, ServerFilter,
    ServerFilterKind, SignInKind, SignInRequest, SignInStep, TunnelSource, VerificationAnswer,
    VerificationKind, VerificationMethod, VerificationMethodId, VpnAccount, VpnAccountState,
    VpnAccountsService, VpnProviderRefusal, VpnProvidersPersistenceQueries,
    persistence::ServerAttribute,
};

// The providers Weaver ships, by their stable ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum VpnProviderId {
    #[graphql(name = "AIRVPN")]
    AirVpn,
    #[graphql(name = "FASTESTVPN")]
    FastestVpn,
    #[graphql(name = "IVPN")]
    Ivpn,
    #[graphql(name = "MULLVAD")]
    Mullvad,
    #[graphql(name = "NORDVPN")]
    NordVpn,
    #[graphql(name = "PIA")]
    Pia,
    #[graphql(name = "PROTONVPN")]
    ProtonVpn,
    #[graphql(name = "SURFSHARK")]
    Surfshark,
    #[graphql(name = "WINDSCRIBE")]
    Windscribe,
}
impl From<VpnProviderId> for BuiltinProvider {
    fn from(v: VpnProviderId) -> Self {
        match v {
            VpnProviderId::AirVpn => Self::AirVpn,
            VpnProviderId::FastestVpn => Self::FastestVpn,
            VpnProviderId::Ivpn => Self::Ivpn,
            VpnProviderId::Mullvad => Self::Mullvad,
            VpnProviderId::NordVpn => Self::NordVpn,
            VpnProviderId::Pia => Self::Pia,
            VpnProviderId::ProtonVpn => Self::ProtonVpn,
            VpnProviderId::Surfshark => Self::Surfshark,
            VpnProviderId::Windscribe => Self::Windscribe,
        }
    }
}
impl From<BuiltinProvider> for VpnProviderId {
    fn from(v: BuiltinProvider) -> Self {
        match v {
            BuiltinProvider::AirVpn => Self::AirVpn,
            BuiltinProvider::FastestVpn => Self::FastestVpn,
            BuiltinProvider::Ivpn => Self::Ivpn,
            BuiltinProvider::Mullvad => Self::Mullvad,
            BuiltinProvider::NordVpn => Self::NordVpn,
            BuiltinProvider::Pia => Self::Pia,
            BuiltinProvider::ProtonVpn => Self::ProtonVpn,
            BuiltinProvider::Surfshark => Self::Surfshark,
            BuiltinProvider::Windscribe => Self::Windscribe,
        }
    }
}

/// What a check that a person is signing in asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum VpnVerificationKind {
    Captcha,
    Email,
    /// A check Weaver does not know. It is answered as any other.
    Other,
}
impl From<VerificationKind> for VpnVerificationKind {
    fn from(v: VerificationKind) -> Self {
        match v {
            VerificationKind::Captcha => Self::Captcha,
            VerificationKind::Email => Self::Email,
            VerificationKind::Other => Self::Other,
        }
    }
}

/// A check the provider offers.
#[derive(SimpleObject)]
pub struct VpnVerificationOption {
    /// The provider's own word for it, which `verificationKind` takes.
    pub method: String,
    pub kind: VpnVerificationKind,
}
impl From<VerificationMethod> for VpnVerificationOption {
    fn from(v: VerificationMethod) -> Self {
        Self {
            method: v.id.into_string(),
            kind: v.kind.into(),
        }
    }
}

// What an account signs in to its provider with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum VpnSignInKind {
    None,
    // An email and password, and a two-factor code when the account has one.
    EmailPassword,
    // A username the provider issued, and a password.
    UsernamePassword,
}
impl From<SignInKind> for VpnSignInKind {
    fn from(v: SignInKind) -> Self {
        match v {
            SignInKind::None => Self::None,
            SignInKind::EmailPassword => Self::EmailPassword,
            SignInKind::UsernamePassword => Self::UsernamePassword,
        }
    }
}

// Where the key and addresses of a proxy made from a provider's server come
// from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum VpnTunnelSource {
    // The WireGuard configuration given when linking.
    Configuration,
    // The server: Weaver registers a key of its own for each proxy, and a
    // new one when the account refreshes.
    Registered,
}
impl From<TunnelSource> for VpnTunnelSource {
    fn from(v: TunnelSource) -> Self {
        match v {
            TunnelSource::Configuration => Self::Configuration,
            TunnelSource::Registered => Self::Registered,
        }
    }
}

// The ways a provider's server list can be narrowed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum VpnServerFilterKind {
    Country,
    Region,
    City,
    Name,
    Isp,
    Category,
    PortForward,
    Free,
    SecureCore,
    Tor,
    Stream,
    Owned,
    Dedicated,
}
impl From<ServerFilterKind> for VpnServerFilterKind {
    fn from(v: ServerFilterKind) -> Self {
        use ServerFilterKind as K;
        match v {
            K::Country => Self::Country,
            K::Region => Self::Region,
            K::City => Self::City,
            K::Name => Self::Name,
            K::Isp => Self::Isp,
            K::Category => Self::Category,
            K::PortForward => Self::PortForward,
            K::Free => Self::Free,
            K::SecureCore => Self::SecureCore,
            K::Tor => Self::Tor,
            K::Stream => Self::Stream,
            K::Owned => Self::Owned,
            K::Dedicated => Self::Dedicated,
        }
    }
}

// The text attributes whose values the picker offers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum VpnServerAttribute {
    Region,
    City,
    Isp,
    Category,
}
impl From<VpnServerAttribute> for ServerAttribute {
    fn from(v: VpnServerAttribute) -> Self {
        match v {
            VpnServerAttribute::Region => Self::Region,
            VpnServerAttribute::City => Self::City,
            VpnServerAttribute::Isp => Self::Isp,
            VpnServerAttribute::Category => Self::Category,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum VpnAccountStateGql {
    Linked,
    // The provider rejected the session: the list no longer refreshes until
    // the account signs in again.
    NeedsSignIn,
}
impl From<VpnAccountState> for VpnAccountStateGql {
    fn from(v: VpnAccountState) -> Self {
        match v {
            VpnAccountState::Linked => Self::Linked,
            VpnAccountState::NeedsSignIn => Self::NeedsSignIn,
        }
    }
}

#[derive(Clone, Debug, SimpleObject)]
pub struct VpnProvider {
    pub id: VpnProviderId,
    pub name: String,
    pub sign_in: VpnSignInKind,
    pub tunnel_source: VpnTunnelSource,
    pub filters: Vec<VpnServerFilterKind>,
    /// The WireGuard port a server's proxy dials.
    pub default_port: u16,
}

#[derive(Clone, Debug, SimpleObject)]
#[graphql(complex, name = "VpnProviderAccount")]
pub struct VpnProviderAccountGql {
    pub id: u32,
    pub provider: VpnProviderId,
    pub label: String,
    pub state: VpnAccountStateGql,
    /// When the stored server list last changed.
    pub servers_changed_at_epoch_ms: Option<f64>,
    pub created_at_epoch_ms: f64,
}
#[ComplexObject]
impl VpnProviderAccountGql {
    /// When the list was last read from the provider, since the server
    /// started; none before the first read.
    async fn last_refreshed_at_epoch_ms(&self, ctx: &Context<'_>) -> Result<Option<f64>> {
        Ok(service(ctx)?.last_refreshed_ms(self.id).map(|ms| ms as f64))
    }
}
fn account_gql(account: VpnAccount) -> VpnProviderAccountGql {
    VpnProviderAccountGql {
        id: account.id,
        provider: account.provider.into(),
        label: account.label,
        state: account.state.into(),
        servers_changed_at_epoch_ms: account.servers_fetched_at_ms.map(|ms| ms as f64),
        created_at_epoch_ms: account.created_at_ms as f64,
    }
}

#[derive(Clone, Debug, SimpleObject)]
pub struct VpnServer {
    /// What a proxy made from the server dials: its IPv4 address, or its
    /// hostname where the provider lists no address. For a provider whose
    /// tunnel source is REGISTERED it is the id of a region, and the proxy
    /// dials the server of it that took the key. Unique in its account.
    pub endpoint: String,
    pub hostname: String,
    pub name: String,
    pub country_code: String,
    pub country: String,
    pub region: String,
    pub city: String,
    pub isp: String,
    pub port: u16,
    pub categories: Vec<String>,
    pub port_forward: bool,
    pub free: bool,
    pub secure_core: bool,
    pub tor: bool,
    pub stream: bool,
    pub owned: bool,
    pub dedicated: bool,
}
fn server_gql(server: ProviderServer, port: u16) -> VpnServer {
    VpnServer {
        endpoint: server.endpoint(),
        name: server.display_name().to_owned(),
        hostname: server.hostname,
        country_code: server.country_code,
        country: server.country,
        region: server.region,
        city: server.city,
        isp: server.isp,
        port,
        categories: server.categories,
        port_forward: server.port_forward,
        free: server.free,
        secure_core: server.secure_core,
        tor: server.tor,
        stream: server.stream,
        owned: server.owned,
        dedicated: server.dedicated,
    }
}

// One page of an account's servers. `items` is read and `total` is counted
// only when asked.
#[derive(SimpleObject)]
#[graphql(complex)]
pub struct VpnServerPage {
    pub items: Vec<VpnServer>,
    pub limit: u32,
    pub offset: u32,
    #[graphql(skip)]
    account_id: u32,
    #[graphql(skip)]
    filter: ServerFilter,
}
#[ComplexObject]
impl VpnServerPage {
    /// How many servers match the filter.
    async fn total(&self, ctx: &Context<'_>) -> Result<u64> {
        let db = ctx.data::<Database>()?.clone();
        let account_id = self.account_id;
        let filter = self.filter.clone();
        spawn_blocking_db("vpn.servers.count", move || {
            db.count_vpn_servers(account_id, &filter)
        })
        .await
    }
}

#[derive(Clone, Debug, SimpleObject)]
pub struct VpnServerCountry {
    pub name: String,
    pub code: String,
    pub servers: u64,
}

#[derive(Clone, Debug, SimpleObject)]
pub struct VpnServerAttributeValue {
    pub value: String,
    pub servers: u64,
}

// A proxy made from an account's server.
#[derive(Clone, Debug, SimpleObject)]
pub struct VpnProxyLink {
    pub proxy_id: u32,
    pub account_id: u32,
    pub endpoint: String,
    /// The listed server's name; none once the provider stopped listing it.
    pub server_name: Option<String>,
    /// False when the provider no longer lists the server.
    pub listed: bool,
}

#[derive(Default, InputObject)]
pub struct VpnServerFilterInput {
    pub country: Option<String>,
    pub region: Option<String>,
    pub city: Option<String>,
    /// Matches part of the server's name or hostname, ignoring case.
    pub name: Option<String>,
    pub isp: Option<String>,
    pub category: Option<String>,
    pub port_forward: Option<bool>,
    pub free: Option<bool>,
    pub secure_core: Option<bool>,
    pub tor: Option<bool>,
    pub stream: Option<bool>,
    pub owned: Option<bool>,
    pub dedicated: Option<bool>,
}
impl From<VpnServerFilterInput> for ServerFilter {
    fn from(v: VpnServerFilterInput) -> Self {
        let text = |value: Option<String>| {
            value
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        Self {
            country: text(v.country),
            region: text(v.region),
            city: text(v.city),
            name: text(v.name),
            isp: text(v.isp),
            category: text(v.category),
            port_forward: v.port_forward,
            free: v.free,
            secure_core: v.secure_core,
            tor: v.tor,
            stream: v.stream,
            owned: v.owned,
            dedicated: v.dedicated,
        }
    }
}

// The tunnel of the provider's pasted WireGuard configuration. Its values
// win over the provider's defaults.
#[derive(InputObject)]
pub struct VpnTunnelInput {
    pub private_key: String,
    pub preshared_key: Option<String>,
    #[graphql(default)]
    pub tunnel_addresses: Vec<String>,
    /// As IPs.
    #[graphql(default)]
    pub dns_servers: Vec<String>,
    pub mtu: Option<u16>,
    pub keepalive_seconds: Option<u16>,
    /// The configuration asked the gateway to forward a port over NAT-PMP.
    #[graphql(default)]
    pub natpmp: bool,
}
impl VpnTunnelInput {
    fn tunnel(self) -> Result<AccountTunnel> {
        let dns_servers = self
            .dns_servers
            .iter()
            .map(|server| server.trim().parse::<std::net::IpAddr>())
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| refusal_error(NetworkRefusal::ProxyDnsServerInvalid))?;
        Ok(AccountTunnel {
            private_key: self.private_key.trim().to_owned(),
            preshared_key: self
                .preshared_key
                .map(|key| key.trim().to_owned())
                .filter(|key| !key.is_empty()),
            tunnel_addresses: self
                .tunnel_addresses
                .iter()
                .map(|address| address.trim().to_owned())
                .filter(|address| !address.is_empty())
                .collect(),
            dns_servers,
            mtu: self.mtu,
            keepalive_seconds: self.keepalive_seconds,
            natpmp: self.natpmp,
        })
    }
}

// What the operator typed to sign in, for providers with a sign-in. Used for
// this one attempt and never stored.
#[derive(InputObject)]
pub struct VpnSignInInput {
    /// The username, where the provider's sign-in is USERNAME_PASSWORD.
    #[graphql(deprecation = "Use username.")]
    pub email: Option<String>,
    /// The account's email or username at the provider, as its sign-in asks.
    /// Given in place of `email`, never with it.
    pub username: Option<String>,
    pub password: Option<String>,
    /// The six-digit two-factor code, when the provider asked for one.
    pub totp: Option<String>,
    /// The token the provider's verification page produced, and the kind of
    /// check it was, when the provider asked for a verification.
    pub verification_token: Option<String>,
    pub verification_kind: Option<String>,
}
impl VpnSignInInput {
    fn request(self) -> Result<SignInRequest> {
        let given = |name: Option<String>| {
            name.map(|name| name.trim().to_owned())
                .filter(|name| !name.is_empty())
        };
        let username = match (given(self.username), given(self.email)) {
            (Some(_), Some(_)) => {
                return Err(refusal_error(VpnProviderRefusal::SignInNameConflict));
            }
            (Some(name), None) | (None, Some(name)) => name,
            (None, None) => return Err(refusal_error(VpnProviderRefusal::CredentialsMissing)),
        };
        let password = self.password.unwrap_or_default();
        if password.is_empty() {
            return Err(refusal_error(VpnProviderRefusal::CredentialsMissing));
        }
        let verification = match (self.verification_token, self.verification_kind) {
            (Some(token), Some(word)) if !token.is_empty() && !word.is_empty() => {
                Some(VerificationAnswer {
                    token,
                    method: VerificationMethodId::new(word),
                })
            }
            (None, None) => None,
            _ => return Err(refusal_error(VpnProviderRefusal::VerificationInvalid)),
        };
        Ok(SignInRequest {
            username,
            password,
            totp: self
                .totp
                .map(|code| code.trim().to_owned())
                .filter(|code| !code.is_empty()),
            verification,
        })
    }
}

#[derive(InputObject)]
pub struct LinkVpnProviderAccountInput {
    pub provider: VpnProviderId,
    /// Defaults to the provider's name.
    pub label: Option<String>,
    /// Required by, and only taken for, a provider whose tunnel source is
    /// CONFIGURATION.
    pub tunnel: Option<VpnTunnelInput>,
    /// Required by, and only taken for, a provider with a sign-in.
    pub sign_in: Option<VpnSignInInput>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum VpnSignInStatus {
    Done,
    // The account has a second factor: the same request again with `totp`.
    TotpRequired,
    // The provider wants a verification at `verificationUrl` first: the same
    // request again with its token and kind.
    VerificationRequired,
}

#[derive(SimpleObject)]
pub struct VpnSignInResult {
    pub status: VpnSignInStatus,
    pub account: Option<VpnProviderAccountGql>,
    pub verification_url: Option<String>,
    pub verification_token: Option<String>,
    pub verification_methods: Vec<String>,
    /// The checks of `verificationMethods`, each with what it asks for.
    pub verification_options: Vec<VpnVerificationOption>,
}
fn sign_in_result(step: SignInStep) -> VpnSignInResult {
    let empty = |status| VpnSignInResult {
        status,
        account: None,
        verification_url: None,
        verification_token: None,
        verification_methods: Vec::new(),
        verification_options: Vec::new(),
    };
    match step {
        SignInStep::Done(account) => VpnSignInResult {
            account: Some(account_gql(account)),
            ..empty(VpnSignInStatus::Done)
        },
        SignInStep::TotpRequired => empty(VpnSignInStatus::TotpRequired),
        SignInStep::VerificationRequired {
            url,
            token,
            methods,
        } => VpnSignInResult {
            verification_url: Some(url),
            verification_token: Some(token),
            verification_methods: methods
                .iter()
                .map(|method| method.id.as_str().to_owned())
                .collect(),
            verification_options: methods.into_iter().map(Into::into).collect(),
            ..empty(VpnSignInStatus::VerificationRequired)
        },
    }
}

#[derive(SimpleObject)]
pub struct VpnRefreshResult {
    pub account: VpnProviderAccountGql,
    /// Whether the stored list changed.
    pub changed: bool,
    /// The proxies saved again because their server moved or changed key, or
    /// because they were given a new key of their own.
    pub updated_proxy_ids: Vec<u32>,
}

fn service(ctx: &Context<'_>) -> Result<VpnAccountsService> {
    ctx.data::<Option<VpnAccountsService>>()
        .ok()
        .and_then(Clone::clone)
        .ok_or_else(|| {
            weaver_server_api_core::auth::graphql_error(
                RefusalCode::Internal,
                "VPN accounts unavailable",
            )
        })
}

fn descriptor_gql(descriptor: &ProviderDescriptor) -> VpnProvider {
    VpnProvider {
        id: descriptor.id.into(),
        name: descriptor.name.to_owned(),
        sign_in: descriptor.sign_in.into(),
        tunnel_source: descriptor.tunnel.into(),
        filters: descriptor.filters.iter().map(|k| (*k).into()).collect(),
        default_port: descriptor.wireguard.port,
    }
}

// The account and its provider's descriptor; a missing account is refused.
async fn account_descriptor(
    ctx: &Context<'_>,
    account_id: u32,
) -> Result<(VpnAccount, &'static ProviderDescriptor)> {
    let service = service(ctx)?;
    let db = ctx.data::<Database>()?.clone();
    let account = spawn_blocking_db("vpn.accounts.get", move || db.vpn_account(account_id))
        .await?
        .ok_or_else(|| refusal_error(VpnProviderRefusal::AccountNotFound))?;
    let descriptor = service
        .registry()
        .require(account.provider)
        .map_err(refusal_error)?
        .descriptor();
    Ok((account, descriptor))
}

weaver_server_api_core::selected_field::selected_fields! {
    VpnServerPageField of "VpnServerPage" {
        Items => "items",
    }
}

#[derive(Default)]
pub struct VpnProvidersQuery;
#[Object]
impl VpnProvidersQuery {
    /// The VPN providers an account can be linked with.
    #[graphql(guard = "AdminGuard")]
    async fn vpn_providers(&self, ctx: &Context<'_>) -> Result<Vec<VpnProvider>> {
        Ok(service(ctx)?
            .registry()
            .all()
            .map(|provider| descriptor_gql(provider.descriptor()))
            .collect())
    }

    #[graphql(guard = "AdminGuard")]
    async fn vpn_provider_accounts(&self, ctx: &Context<'_>) -> Result<Vec<VpnProviderAccountGql>> {
        let db = ctx.data::<Database>()?.clone();
        Ok(
            spawn_blocking_db("vpn.accounts.list", move || db.list_vpn_accounts())
                .await?
                .into_iter()
                .map(account_gql)
                .collect(),
        )
    }

    /// One page of an account's servers, ordered by country, city and name.
    #[graphql(guard = "AdminGuard")]
    async fn vpn_provider_servers(
        &self,
        ctx: &Context<'_>,
        account_id: u32,
        filter: Option<VpnServerFilterInput>,
        limit: Option<u32>,
        #[graphql(default)] offset: u32,
    ) -> Result<VpnServerPage> {
        let (_, descriptor) = account_descriptor(ctx, account_id).await?;
        let filter: ServerFilter = filter.unwrap_or_default().into();
        vpn::check_filter(descriptor, &filter).map_err(refusal_error)?;
        let limit = limit
            .unwrap_or(vpn::VPN_SERVER_PAGE_DEFAULT)
            .clamp(1, vpn::VPN_SERVER_PAGE_MAX);
        // The page is read only when its servers are asked for.
        let items = if VpnServerPageField::Items.asked(&ctx.look_ahead()) {
            let db = ctx.data::<Database>()?.clone();
            let read = filter.clone();
            let port = descriptor.wireguard.port;
            spawn_blocking_db("vpn.servers.list", move || {
                db.list_vpn_servers(account_id, &read, limit, offset)
            })
            .await?
            .into_iter()
            .map(|server| server_gql(server, port))
            .collect()
        } else {
            Vec::new()
        };
        Ok(VpnServerPage {
            items,
            limit,
            offset,
            account_id,
            filter,
        })
    }

    /// The countries an account's servers are in.
    #[graphql(guard = "AdminGuard")]
    async fn vpn_server_countries(
        &self,
        ctx: &Context<'_>,
        account_id: u32,
    ) -> Result<Vec<VpnServerCountry>> {
        let db = ctx.data::<Database>()?.clone();
        Ok(spawn_blocking_db("vpn.servers.countries", move || {
            db.vpn_server_countries(account_id)
        })
        .await?
        .into_iter()
        .map(|c| VpnServerCountry {
            name: c.name,
            code: c.code,
            servers: c.servers,
        })
        .collect())
    }

    /// The values of a text attribute among an account's servers, within
    /// one country when one is given.
    #[graphql(guard = "AdminGuard")]
    async fn vpn_server_attribute_values(
        &self,
        ctx: &Context<'_>,
        account_id: u32,
        attribute: VpnServerAttribute,
        country: Option<String>,
    ) -> Result<Vec<VpnServerAttributeValue>> {
        let country = country
            .map(|c| c.trim().to_owned())
            .filter(|c| !c.is_empty());
        if country
            .as_ref()
            .is_some_and(|c| c.chars().count() > vpn::MAX_VPN_SERVER_TEXT_FILTER)
        {
            return Err(refusal_error(VpnProviderRefusal::FilterLength));
        }
        let db = ctx.data::<Database>()?.clone();
        Ok(spawn_blocking_db("vpn.servers.values", move || {
            db.vpn_server_attribute_values(account_id, attribute.into(), country.as_deref())
        })
        .await?
        .into_iter()
        .map(|v| VpnServerAttributeValue {
            value: v.value,
            servers: v.servers,
        })
        .collect())
    }

    /// The proxies made from an account's servers, or from any account's.
    #[graphql(guard = "AdminGuard")]
    async fn vpn_proxy_links(
        &self,
        ctx: &Context<'_>,
        account_id: Option<u32>,
    ) -> Result<Vec<VpnProxyLink>> {
        let db = ctx.data::<Database>()?.clone();
        Ok(
            spawn_blocking_db("vpn.proxy_links", move || db.vpn_proxy_links(account_id))
                .await?
                .into_iter()
                .map(|link| VpnProxyLink {
                    listed: link.server_name.is_some(),
                    proxy_id: link.proxy_id,
                    account_id: link.account_id,
                    endpoint: link.endpoint,
                    server_name: link.server_name,
                })
                .collect(),
        )
    }
}

#[derive(Default)]
pub struct VpnProvidersMutation;
#[Object]
impl VpnProvidersMutation {
    /// Links an account: its provider's server list is read before the
    /// account is kept.
    #[graphql(guard = "AdminGuard")]
    async fn link_vpn_provider_account(
        &self,
        ctx: &Context<'_>,
        input: LinkVpnProviderAccountInput,
    ) -> Result<VpnSignInResult> {
        let service = service(ctx)?;
        let provider = BuiltinProvider::from(input.provider);
        let tunnel = input.tunnel.map(VpnTunnelInput::tunnel).transpose()?;
        let sign_in = input.sign_in.map(VpnSignInInput::request).transpose()?;
        let label = input.label.unwrap_or_default();
        let step = service
            .link(provider, &label, tunnel, sign_in)
            .await
            .map_err(state_error)?;
        Ok(sign_in_result(step))
    }

    /// Signs an account in again, then reads its list.
    #[graphql(guard = "AdminGuard")]
    async fn sign_in_vpn_provider_account(
        &self,
        ctx: &Context<'_>,
        account_id: u32,
        sign_in: VpnSignInInput,
    ) -> Result<VpnSignInResult> {
        let service = service(ctx)?;
        let request = sign_in.request()?;
        let step = service
            .sign_in_again(account_id, request)
            .await
            .map_err(state_error)?;
        Ok(sign_in_result(step))
    }

    /// Reads an account's list again now, and gives each of its proxies a new
    /// key where the provider's tunnel source is REGISTERED.
    #[graphql(guard = "AdminGuard")]
    async fn refresh_vpn_provider_account(
        &self,
        ctx: &Context<'_>,
        account_id: u32,
    ) -> Result<VpnRefreshResult> {
        let report = service(ctx)?
            .refresh(account_id)
            .await
            .map_err(state_error)?;
        Ok(VpnRefreshResult {
            account: account_gql(report.account),
            changed: report.changed,
            updated_proxy_ids: report.updated_proxies,
        })
    }

    /// Unlinks an account. Proxies made from its servers stay.
    #[graphql(guard = "AdminGuard")]
    async fn unlink_vpn_provider_account(
        &self,
        ctx: &Context<'_>,
        account_id: u32,
    ) -> Result<bool> {
        service(ctx)?
            .unlink(account_id)
            .await
            .map_err(state_error)?;
        Ok(true)
    }

    /// Makes one WireGuard proxy per chosen server of the account.
    #[graphql(guard = "AdminGuard")]
    async fn create_proxies_from_vpn_servers(
        &self,
        ctx: &Context<'_>,
        account_id: u32,
        endpoints: Vec<String>,
    ) -> Result<Vec<ProxyProfileGql>> {
        Ok(service(ctx)?
            .create_proxies(account_id, endpoints)
            .await
            .map_err(state_error)?
            .into_iter()
            .map(Into::into)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A check Weaver does not know is offered in the provider's word, and
    // that word in an answer is the one the provider is sent.
    #[test]
    fn an_unlisted_check_is_offered_and_answered_in_the_providers_word() {
        let offered = sign_in_result(SignInStep::VerificationRequired {
            url: "https://verify.example.invalid/".into(),
            token: "asked".into(),
            methods: vec![VerificationMethod {
                id: VerificationMethodId::new("Palm Reading".into()),
                kind: VerificationKind::Other,
            }],
        });
        assert_eq!(offered.verification_methods, ["Palm Reading"]);
        let [option] = offered.verification_options.as_slice() else {
            panic!("one check is offered");
        };
        assert_eq!(option.method, "Palm Reading");
        assert_eq!(option.kind, VpnVerificationKind::Other);
        let request = VpnSignInInput {
            email: None,
            username: Some("a@example.invalid".into()),
            password: Some("p".into()),
            totp: None,
            verification_token: Some("answer".into()),
            verification_kind: Some(option.method.clone()),
        }
        .request()
        .unwrap_or_else(|_| panic!("the answer is taken"));
        let answer = request.verification.expect("an answer");
        assert_eq!(answer.token, "answer");
        assert_eq!(answer.method.as_str(), "Palm Reading");
    }

    // Either name signs in, one at a time.
    #[test]
    fn a_sign_in_takes_an_email_or_a_username_and_not_both() {
        let request = |email: Option<&str>, username: Option<&str>| {
            VpnSignInInput {
                email: email.map(Into::into),
                username: username.map(Into::into),
                password: Some("p".into()),
                totp: None,
                verification_token: None,
                verification_kind: None,
            }
            .request()
        };
        for (email, username, name) in [
            (Some("a@example.invalid"), None, "a@example.invalid"),
            (Some(" p0000000 "), None, "p0000000"),
            (None, Some("p0000000"), "p0000000"),
            (None, Some("a@example.invalid"), "a@example.invalid"),
            (Some(""), Some("p0000000"), "p0000000"),
        ] {
            let taken = request(email, username).unwrap_or_else(|_| panic!("{name} signs in"));
            assert_eq!(taken.username, name);
        }
        for (email, username, code, message) in [
            (
                Some("a@example.invalid"),
                Some("p0000000"),
                "VPN_SIGN_IN_NAME_CONFLICT",
                "give the account's email or its username, not both",
            ),
            (
                None,
                None,
                "VPN_SIGN_IN_CREDENTIALS_MISSING",
                "the account's email or username, and password, are required",
            ),
        ] {
            let refused = request(email, username).err().expect("refused");
            assert_eq!(refused.message, message);
            assert_eq!(
                refused.extensions().get("code"),
                Some(&graphql_turbo::Value::from(code))
            );
        }
    }
}
