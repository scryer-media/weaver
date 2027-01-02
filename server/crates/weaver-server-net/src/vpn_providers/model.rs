// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::proxies::{ProxyKind, ProxyProfile, ProxySecrets, SYSTEM_DNS_PROFILE_ID};
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

// The providers Weaver ships.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BuiltinProvider {
    AirVpn,
    FastestVpn,
    Ivpn,
    Mullvad,
    NordVpn,
    Pia,
    ProtonVpn,
    Surfshark,
    Windscribe,
}

impl BuiltinProvider {
    pub const ALL: [Self; 9] = [
        Self::AirVpn,
        Self::FastestVpn,
        Self::Ivpn,
        Self::Mullvad,
        Self::NordVpn,
        Self::Pia,
        Self::ProtonVpn,
        Self::Surfshark,
        Self::Windscribe,
    ];

    // The id stored with each account.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AirVpn => "airvpn",
            Self::FastestVpn => "fastestvpn",
            Self::Ivpn => "ivpn",
            Self::Mullvad => "mullvad",
            Self::NordVpn => "nordvpn",
            Self::Pia => "pia",
            Self::ProtonVpn => "protonvpn",
            Self::Surfshark => "surfshark",
            Self::Windscribe => "windscribe",
        }
    }
    // The provider a stored id names.
    pub fn parse(id: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|provider| provider.as_str() == id)
    }
}

// Whether an account's session still opens the provider's server list.
// One the provider rejected stays "needs sign-in" until the operator signs
// in again; its list is not refreshed meanwhile. An account whose provider
// has no sign-in is always linked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VpnAccountState {
    Linked,
    NeedsSignIn,
}

impl VpnAccountState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Linked => "linked",
            Self::NeedsSignIn => "needs_sign_in",
        }
    }
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "linked" => Some(Self::Linked),
            "needs_sign_in" => Some(Self::NeedsSignIn),
            _ => None,
        }
    }
}

// The most accounts one instance links.
pub const MAX_VPN_ACCOUNTS: usize = 16;
// The longest label an account takes.
pub const MAX_VPN_ACCOUNT_LABEL: usize = 128;

// A linked account as everything but its own sign-in sees it: no secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VpnAccount {
    pub id: u32,
    pub provider: BuiltinProvider,
    pub label: String,
    pub state: VpnAccountState,
    pub servers_fetched_at_ms: Option<i64>,
    pub created_at_ms: i64,
}

// The provider's encoding of a session. A stored session of a format not
// listed does not deserialize, so its account signs in again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionFormat {
    #[serde(rename = "protonvpn-session-v1")]
    ProtonVpnV1,
    #[serde(rename = "pia-session-v1")]
    PiaV1,
}

// What a provider's API takes in place of the password, in the provider's
// own format. Weaver stores it sealed and hands it back to the provider that
// made it; nothing else reads it. Never logged, never returned by the API.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionBlob {
    pub format: SessionFormat,
    pub data: serde_json::Value,
}

impl std::fmt::Debug for SessionBlob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SessionBlob({:?}, [REDACTED])", self.format)
    }
}

// The tunnel settings of the WireGuard configuration the operator pasted
// when linking, used for every proxy made from the account's servers.
// Settings the configuration leaves out come from the provider's defaults.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountTunnel {
    pub private_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preshared_key: Option<String>,
    #[serde(default)]
    pub tunnel_addresses: Vec<String>,
    #[serde(default)]
    pub dns_servers: Vec<IpAddr>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mtu: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keepalive_seconds: Option<u16>,
    // The configuration said the provider forwards a port over NAT-PMP.
    #[serde(default)]
    pub natpmp: bool,
}

impl std::fmt::Debug for AccountTunnel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AccountTunnel([REDACTED])")
    }
}

// The format an account's tunnel is sealed in.
pub const ACCOUNT_TUNNEL_FORMAT: u32 = 1;

#[derive(Serialize, Deserialize)]
struct SealedTunnel<T> {
    format: u32,
    // Null for an account that holds none. Always written: a value without
    // it is damaged.
    #[serde(deserialize_with = "Option::deserialize")]
    #[serde(bound(deserialize = "T: Deserialize<'de>"))]
    tunnel: Option<T>,
}

// A sealed tunnel of a format this build does not read, or a damaged one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TunnelUnreadable;

// What the account row seals: the account's tunnel, or that it holds none,
// tagged with the format.
pub fn account_tunnel_to_sealed_json(tunnel: Option<&AccountTunnel>) -> String {
    weaver_json::to_string(&SealedTunnel {
        format: ACCOUNT_TUNNEL_FORMAT,
        tunnel,
    })
    .expect("a tunnel serializes")
}

// The account's tunnel as sealed; none for an account that holds none.
pub fn account_tunnel_from_sealed_json(
    json: &str,
) -> Result<Option<AccountTunnel>, TunnelUnreadable> {
    weaver_json::from_str::<SealedTunnel<AccountTunnel>>(json)
        .ok()
        .filter(|sealed| sealed.format == ACCOUNT_TUNNEL_FORMAT)
        .map(|sealed| sealed.tunnel)
        .ok_or(TunnelUnreadable)
}

impl AccountTunnel {
    // Refuses a tunnel no proxy could be made from: the checks a proxy save
    // makes, run on a proxy to a stand-in server.
    pub fn validate(
        &self,
        defaults: &WireGuardDefaults,
    ) -> Result<(), crate::proxies::NetworkRefusal> {
        const STAND_IN_PEER: &str = "xTIBA5rboUvnH4htodjb6e697QjLERt1NAB4mZqp8Dg=";
        const OTHER_STAND_IN_PEER: &str = "HIgo9xNzJMWLKASShiTqIybxZ0U3wGLiUeJ1PKf8ykw=";
        let mut server = ProviderServer::stand_in();
        server.public_key = STAND_IN_PEER.into();
        let profile = proxy_from_server(1, "check".into(), &server, self, defaults);
        match profile.validate() {
            // The stand-in peer may be this key's own: try the other.
            Err(_) => {
                server.public_key = OTHER_STAND_IN_PEER.into();
                proxy_from_server(1, "check".into(), &server, self, defaults).validate()
            }
            ok => ok,
        }
    }
}

// A tunnel to one server, for a key Weaver made and registered there. The
// server says the rest: its own key, and the address it gave the tunnel.
#[derive(Clone, PartialEq, Eq)]
pub struct RegisteredTunnel {
    pub private_key: String,
    // The server's address: what the proxy dials.
    pub host: String,
    pub port: u16,
    pub peer_public_key: String,
    pub tunnel_addresses: Vec<String>,
    pub dns_servers: Vec<IpAddr>,
}

impl std::fmt::Debug for RegisteredTunnel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RegisteredTunnel({}, [REDACTED])", self.host)
    }
}

impl RegisteredTunnel {
    // A WireGuard proxy of this tunnel, with the editor's defaults.
    pub fn into_proxy(self, id: u32, name: String) -> ProxyProfile {
        let mut profile = wireguard_proxy(id, name);
        self.apply(&mut profile);
        profile
    }
    // Puts the tunnel on `profile`. Its DNS servers replace those the last
    // registration gave. Others stay, as the operator may have chosen them;
    // so do any on a profile that does not know what the last one gave.
    pub fn apply(self, profile: &mut ProxyProfile) {
        profile.host = self.host;
        profile.port = self.port;
        profile.peer_public_key = Some(self.peer_public_key);
        profile.tunnel_addresses = self.tunnel_addresses;
        if profile.dns_servers.is_empty()
            || profile.registered_dns_servers.as_ref() == Some(&profile.dns_servers)
        {
            profile.dns_servers.clone_from(&self.dns_servers);
        }
        profile.registered_dns_servers = Some(self.dns_servers);
        profile.secrets.private_key = Some(self.private_key);
        profile.secrets.preshared_key = None;
    }
}

// Whether `text` is a WireGuard key: 32 bytes in standard base64.
pub fn is_wireguard_key(text: &str) -> bool {
    weaver_tunnel::parse_key(text.trim()).is_ok()
}

// One WireGuard server a provider lists, in the one shape every provider's
// list is turned into. Keyed within its account by `endpoint`: the entry
// IPv4 address where the provider gives one, otherwise the hostname, which
// the proxy then names as its host and resolves when it dials. Where the
// provider's tunnels are registered, a row is a region: its hostname is the
// region's id and it has no key, and registering a key picks the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderServer {
    pub entry_ipv4: Option<Ipv4Addr>,
    pub entry_ipv6: Option<Ipv6Addr>,
    pub hostname: String,
    pub name: String,
    pub country_code: String,
    pub country: String,
    pub region: String,
    pub city: String,
    pub isp: String,
    pub public_key: String,
    // Groups the provider puts the server in, such as "P2P".
    pub categories: Vec<String>,
    pub port_forward: bool,
    pub free: bool,
    pub secure_core: bool,
    pub tor: bool,
    pub stream: bool,
    pub owned: bool,
    pub dedicated: bool,
}

impl ProviderServer {
    // What the server's proxy dials, and its key in the account's list.
    pub fn endpoint(&self) -> String {
        match self.entry_ipv4 {
            Some(ip) => ip.to_string(),
            None => self.hostname.clone(),
        }
    }
    // The name the picker and a new proxy show.
    pub fn display_name(&self) -> &str {
        if self.name.is_empty() {
            &self.hostname
        } else {
            &self.name
        }
    }
    fn stand_in() -> Self {
        Self {
            entry_ipv4: Some(Ipv4Addr::new(192, 0, 2, 1)),
            entry_ipv6: None,
            hostname: String::new(),
            name: String::new(),
            country_code: String::new(),
            country: String::new(),
            region: String::new(),
            city: String::new(),
            isp: String::new(),
            public_key: String::new(),
            categories: Vec::new(),
            port_forward: false,
            free: false,
            secure_core: false,
            tor: false,
            stream: false,
            owned: false,
            dedicated: false,
        }
    }
}

// The longest text a server field keeps; a longer one is cut.
pub const MAX_SERVER_TEXT: usize = 256;
// The most categories a server keeps.
pub const MAX_SERVER_CATEGORIES: usize = 16;
// The most servers one account's list keeps. Larger lists are cut, in the
// provider's order.
pub const MAX_SERVERS_PER_ACCOUNT: usize = 50_000;

// A name for a whole server list: equal lists, in any order, have equal
// digests. A refresh compares it with the stored one and writes nothing when
// they match. Not a security check.
pub fn server_list_digest(servers: &[ProviderServer]) -> String {
    use sha1::{Digest, Sha1};
    let mut sorted: Vec<(String, &ProviderServer)> = servers
        .iter()
        .map(|server| (server.endpoint(), server))
        .collect();
    sorted.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let mut hasher = Sha1::new();
    let mut field = |value: &str| {
        hasher.update((value.len() as u64).to_le_bytes());
        hasher.update(value.as_bytes());
    };
    for (endpoint, server) in &sorted {
        let ipv4 = server
            .entry_ipv4
            .map(|ip| ip.to_string())
            .unwrap_or_default();
        let ipv6 = server
            .entry_ipv6
            .map(|ip| ip.to_string())
            .unwrap_or_default();
        for value in [
            endpoint.as_str(),
            &ipv4,
            &ipv6,
            &server.hostname,
            &server.name,
            &server.country_code,
            &server.country,
            &server.region,
            &server.city,
            &server.isp,
            &server.public_key,
        ] {
            field(value);
        }
        let mut categories: Vec<&str> = server.categories.iter().map(String::as_str).collect();
        categories.sort_unstable();
        field(&categories.len().to_string());
        for category in categories {
            field(category);
        }
        field(
            &[
                server.port_forward,
                server.free,
                server.secure_core,
                server.tor,
                server.stream,
                server.owned,
                server.dedicated,
            ]
            .map(|flag| if flag { '1' } else { '0' })
            .iter()
            .collect::<String>(),
        );
    }
    hex::encode(hasher.finalize())
}

// The ways the server picker narrows a list. A provider declares the ones
// its list carries; the picker offers only those.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ServerFilterKind {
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

// What the server picker narrows a list to. Every set field must match; the
// name matches as a substring of the server's name or hostname, ignoring
// case.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServerFilter {
    pub country: Option<String>,
    pub region: Option<String>,
    pub city: Option<String>,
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

impl ServerFilter {
    // The kinds of filter this one sets.
    pub fn kinds(&self) -> Vec<ServerFilterKind> {
        use ServerFilterKind as K;
        [
            (K::Country, self.country.is_some()),
            (K::Region, self.region.is_some()),
            (K::City, self.city.is_some()),
            (K::Name, self.name.is_some()),
            (K::Isp, self.isp.is_some()),
            (K::Category, self.category.is_some()),
            (K::PortForward, self.port_forward.is_some()),
            (K::Free, self.free.is_some()),
            (K::SecureCore, self.secure_core.is_some()),
            (K::Tor, self.tor.is_some()),
            (K::Stream, self.stream.is_some()),
            (K::Owned, self.owned.is_some()),
            (K::Dedicated, self.dedicated.is_some()),
        ]
        .into_iter()
        .filter_map(|(kind, set)| set.then_some(kind))
        .collect()
    }
}

// One page of the picker, unless the caller asks for fewer.
pub const VPN_SERVER_PAGE_DEFAULT: u32 = 50;
pub const VPN_SERVER_PAGE_MAX: u32 = 200;
// The most values one option list of the picker returns (countries, or the
// regions, cities, ISPs or categories to choose from).
pub const MAX_VPN_SERVER_OPTIONS: usize = 2000;
// The longest text filter taken.
pub const MAX_VPN_SERVER_TEXT_FILTER: usize = 128;
// The most servers one request turns into proxies.
pub const MAX_VPN_SERVERS_PER_CREATE: usize = 32;

// What linking an account with a provider asks of the operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignInKind {
    // Nothing: the server list is public.
    None,
    // An email and password, and a two-factor code when the account has
    // one; the provider may ask for a verification first.
    EmailPassword,
    // A username the provider issued, and a password.
    UsernamePassword,
}

// Where the key and addresses of a proxy made from a provider's server come
// from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TunnelSource {
    // The WireGuard configuration the operator pasted when linking.
    Configuration,
    // The server itself: Weaver makes a key for each proxy and registers it
    // there. A server may forget a key, so the operator's refresh registers
    // a new one, and so does a proxy that fails.
    Registered,
}

// The WireGuard settings a provider gives every server, used where neither
// the server nor the pasted configuration names its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireGuardDefaults {
    pub port: u16,
    pub tunnel_addresses: &'static [&'static str],
    pub dns_servers: &'static [IpAddr],
}

// A provider as the operator and the picker see it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderDescriptor {
    pub id: BuiltinProvider,
    pub name: &'static str,
    pub sign_in: SignInKind,
    pub tunnel: TunnelSource,
    pub filters: &'static [ServerFilterKind],
    pub wireguard: WireGuardDefaults,
}

// The defaults the proxy editor gives a WireGuard proxy made from a pasted
// configuration that names none of its own.
const EDITOR_MTU: u16 = 1280;
const EDITOR_KEEPALIVE_SECONDS: u16 = 25;
const EDITOR_TIMEOUT_SECONDS: u32 = 30;

// The editor's WireGuard proxy, before a tunnel is put on it.
fn wireguard_proxy(id: u32, name: String) -> ProxyProfile {
    ProxyProfile {
        id,
        name,
        kind: ProxyKind::WireGuard,
        enabled: true,
        host: String::new(),
        port: 0,
        dns_servers: Vec::new(),
        tunnel_addresses: Vec::new(),
        peer_public_key: None,
        mtu: EDITOR_MTU,
        keepalive_seconds: Some(EDITOR_KEEPALIVE_SECONDS),
        timeout_seconds: EDITOR_TIMEOUT_SECONDS,
        host_key_fingerprint: None,
        revision: 1,
        natpmp: false,
        forwarded_port: None,
        i2p: None,
        i2p_mode: Default::default(),
        dns_profile_id: SYSTEM_DNS_PROFILE_ID,
        registered_dns_servers: None,
        secrets: ProxySecrets::default(),
    }
}

// A WireGuard proxy profile reaching `server` with the account's tunnel.
// The pasted configuration's settings come first, the provider's defaults
// fill what it lacks, and the editor's defaults the rest. The gateway
// forwards a port over NAT-PMP only where the server forwards ports and the
// configuration asked for it.
pub fn proxy_from_server(
    id: u32,
    name: String,
    server: &ProviderServer,
    tunnel: &AccountTunnel,
    defaults: &WireGuardDefaults,
) -> ProxyProfile {
    let tunnel_addresses = if tunnel.tunnel_addresses.is_empty() {
        defaults
            .tunnel_addresses
            .iter()
            .map(|a| (*a).to_owned())
            .collect()
    } else {
        tunnel.tunnel_addresses.clone()
    };
    let dns_servers = if tunnel.dns_servers.is_empty() {
        defaults.dns_servers.to_vec()
    } else {
        tunnel.dns_servers.clone()
    };
    let editor = wireguard_proxy(id, name);
    ProxyProfile {
        host: server.endpoint(),
        port: defaults.port,
        dns_servers,
        tunnel_addresses,
        peer_public_key: Some(server.public_key.clone()),
        mtu: tunnel.mtu.unwrap_or(editor.mtu),
        keepalive_seconds: tunnel.keepalive_seconds.or(editor.keepalive_seconds),
        natpmp: server.port_forward && tunnel.natpmp,
        secrets: ProxySecrets {
            private_key: Some(tunnel.private_key.clone()),
            preshared_key: tunnel.preshared_key.clone(),
            ..ProxySecrets::default()
        },
        ..editor
    }
}

// `base` made unique among `taken` by a counter, within the 128 characters a
// proxy name takes.
pub fn unique_proxy_name<'a>(base: &str, taken: impl Iterator<Item = &'a str> + Clone) -> String {
    let base: String = base.trim().chars().take(120).collect();
    let base = if base.is_empty() {
        "VPN server".to_owned()
    } else {
        base
    };
    let free = |candidate: &str| taken.clone().all(|name| name != candidate);
    if free(&base) {
        return base;
    }
    (2u32..)
        .map(|n| format!("{base} ({n})"))
        .find(|candidate| free(candidate))
        .expect("a free name")
}

#[cfg(test)]
#[path = "model_tests.rs"]
mod tests;
