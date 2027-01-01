// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Enum, InputObject, SimpleObject};
use weaver_server_core::proxies;
use weaver_server_core::proxies::{ProxyProfile, RoutingPolicy};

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

// The two enums that name a proxy's failure, from one list of them: what every
// reported failure is, and what a tested path came to, whose passes stand
// beside the same failures.
macro_rules! proxy_fault_codes {
    ($($(#[$meta:meta])* $variant:ident,)*) => {
        /// Which failure a proxy came to.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
        #[graphql(name = "ProxyFaultCode")]
        pub enum ProxyFaultCodeGql {
            $($(#[$meta])* $variant,)*
        }

        impl From<proxies::ProxyFaultCode> for ProxyFaultCodeGql {
            fn from(code: proxies::ProxyFaultCode) -> Self {
                match code {
                    $(proxies::ProxyFaultCode::$variant => Self::$variant,)*
                }
            }
        }

        /// What testing one path came to: how far one that passed got, or which
        /// failure stopped it.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
        pub enum PathTestCode {
            /// Passed: the tunnel came up.
            Connected,
            /// Passed: the proxy carried a connection to a DNS server it
            /// resolves with.
            Forwarded,
            /// Passed: the proxy's endpoint answered; nothing was asked of it.
            Reachable,
            $($(#[$meta])* $variant,)*
        }

        impl From<proxies::ProxyFaultCode> for PathTestCode {
            fn from(code: proxies::ProxyFaultCode) -> Self {
                match code {
                    $(proxies::ProxyFaultCode::$variant => Self::$variant,)*
                }
            }
        }
    };
}

proxy_fault_codes! {
    NameNotResolved,
    ConnectionRefused,
    HostUnreachable,
    NetworkUnreachable,
    NoRouteVia,
    ConnectionClosed,
    TimedOut,
    UdpTimedOut,
    EgressUnusable,
    #[graphql(name = "NOT_A_PROXY")]
    NotAProxy,
    AuthRequired,
    AuthUnsupported,
    CredentialsRejected,
    CredentialsInvalid,
    ClosedDuringSignIn,
    ConnectRefused,
    DestinationRefused,
    DestinationUnreachable,
    DestinationTimedOut,
    DestinationForbidden,
    SshKeyMissing,
    SshKeyPassphrase,
    #[graphql(name = "SSH_KEY_NOT_ED25519")]
    SshKeyNotEd25519,
    SshKeyUnreadable,
    SshHostKeyChanged,
    SshKeyRejected,
    SshHandshakeFailed,
    SshForwardingRefused,
    #[graphql(name = "WIREGUARD_KEY_INVALID")]
    WireGuardKeyInvalid,
    #[graphql(name = "WIREGUARD_PEER_IS_SELF")]
    WireGuardPeerIsSelf,
    #[graphql(name = "WIREGUARD_NO_DNS")]
    WireGuardNoDns,
    #[graphql(name = "WIREGUARD_NO_HANDSHAKE")]
    WireGuardNoHandshake,
    #[graphql(name = "WIREGUARD_FAILED")]
    WireGuardFailed,
    #[graphql(name = "HTTP3_TLS")]
    Http3Tls,
    #[graphql(name = "HTTP3_HANDSHAKE_FAILED")]
    Http3HandshakeFailed,
    #[graphql(name = "HTTP3_FAILED")]
    Http3Failed,
    #[graphql(name = "I2P_BRIDGE_UNREACHABLE")]
    I2pBridgeUnreachable,
    #[graphql(name = "I2P_SESSION_CREATING")]
    I2pSessionCreating,
    #[graphql(name = "I2P_SESSION_FAILED")]
    I2pSessionFailed,
    #[graphql(name = "I2P_BUILTIN_UNAVAILABLE")]
    I2pBuiltinUnavailable,
    ProxyUnavailable,
    StreamFailed,
    TestNeedsDns,
    Other,
}

impl From<proxies::ProxyTestPass> for PathTestCode {
    fn from(pass: proxies::ProxyTestPass) -> Self {
        match pass {
            proxies::ProxyTestPass::Connected => Self::Connected,
            proxies::ProxyTestPass::Forwarded => Self::Forwarded,
            proxies::ProxyTestPass::Reachable => Self::Reachable,
        }
    }
}

#[derive(SimpleObject)]
pub struct RoutingFailure {
    pub proxy_id: u32,
    // The failure in English, for a client with no sentence for its code.
    pub message: String,
    pub code: ProxyFaultCodeGql,
    // The values the client's sentence for the code may name.
    pub params: graphql_turbo::Json<weaver_json::Map>,
}

impl RoutingFailure {
    pub(crate) fn new(proxy_id: u32, fault: &proxies::ProxyFault) -> Self {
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

#[cfg(test)]
mod tests {
    use super::*;
    use graphql_turbo::resolver_utils::EnumType;

    // A client reads the same word for a failure wherever it is named.
    #[test]
    fn every_proxy_fault_keeps_its_code_in_the_schema() {
        for code in proxies::ProxyFaultCode::ALL {
            assert_eq!(ProxyFaultCodeGql::from(code).name(), code.as_str());
            assert_eq!(PathTestCode::from(code).name(), code.as_str());
        }
    }
}
