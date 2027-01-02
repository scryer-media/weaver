// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why a proxy failed, as a stable code and the values its sentence names.
// The web words each code itself; `Display` is the English for logs and for
// a web build that has no sentence for the code.
//
// `classify` reads the tunnel error type by variant, Weaver's own failures
// through `HopFault` and the operating system's by error number and kind. A
// fault with no sentence of its own carries its cause, typed, and the words
// are made from it where the fault is shown.
use std::{fmt, io, sync::Arc, time::Duration};

use proxy_tunnels::{SshKeyAlgorithm, SshKeyFault};

use crate::{
    HopFault, TunnelError,
    error::{
        ChannelRefusal, ConfigFault, ConnectCause, DialCause, EngineFault, HostFault, Http3Cause,
        NameFault, SessionFault, WireGuardCause,
    },
    pipe::{DialError, HostLookupFailed, NoRouteVia, ResolutionFailed, ResolveTimedOut, Skip},
    resolution::Replicate,
    transport::{Reply, Said},
};

#[cfg(test)]
#[path = "fault_tests.rs"]
mod tests;

// A value a fault's sentence may name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Param {
    Text(String),
    Number(u64),
}

// The protocol a proxy was expected to answer in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProxyProtocol {
    Socks5,
    Http,
    Http3,
}

impl ProxyProtocol {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Socks5 => "SOCKS5",
            Self::Http => "HTTP",
            Self::Http3 => "HTTP/3",
        }
    }
}

impl fmt::Display for ProxyProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

// Which fault a [`ProxyFault`] is, without its values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ProxyFaultCode {
    NameNotResolved,
    ConnectionRefused,
    HostUnreachable,
    NetworkUnreachable,
    NoRouteVia,
    ConnectionClosed,
    TimedOut,
    UdpTimedOut,
    EgressUnusable,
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
    SshKeyNotEd25519,
    SshKeyUnreadable,
    SshHostKeyChanged,
    SshKeyRejected,
    SshHandshakeFailed,
    SshForwardingRefused,
    WireGuardKeyInvalid,
    WireGuardPeerIsSelf,
    WireGuardNoDns,
    WireGuardNoHandshake,
    WireGuardFailed,
    Http3Tls,
    Http3HandshakeFailed,
    Http3Failed,
    I2pBridgeUnreachable,
    I2pSessionCreating,
    I2pSessionFailed,
    I2pBuiltinUnavailable,
    ProxyUnavailable,
    StreamFailed,
    TestNeedsDns,
    Other,
}

impl ProxyFaultCode {
    pub const ALL: [Self; 44] = [
        Self::NameNotResolved,
        Self::ConnectionRefused,
        Self::HostUnreachable,
        Self::NetworkUnreachable,
        Self::NoRouteVia,
        Self::ConnectionClosed,
        Self::TimedOut,
        Self::UdpTimedOut,
        Self::EgressUnusable,
        Self::NotAProxy,
        Self::AuthRequired,
        Self::AuthUnsupported,
        Self::CredentialsRejected,
        Self::CredentialsInvalid,
        Self::ClosedDuringSignIn,
        Self::ConnectRefused,
        Self::DestinationRefused,
        Self::DestinationUnreachable,
        Self::DestinationTimedOut,
        Self::DestinationForbidden,
        Self::SshKeyMissing,
        Self::SshKeyPassphrase,
        Self::SshKeyNotEd25519,
        Self::SshKeyUnreadable,
        Self::SshHostKeyChanged,
        Self::SshKeyRejected,
        Self::SshHandshakeFailed,
        Self::SshForwardingRefused,
        Self::WireGuardKeyInvalid,
        Self::WireGuardPeerIsSelf,
        Self::WireGuardNoDns,
        Self::WireGuardNoHandshake,
        Self::WireGuardFailed,
        Self::Http3Tls,
        Self::Http3HandshakeFailed,
        Self::Http3Failed,
        Self::I2pBridgeUnreachable,
        Self::I2pSessionCreating,
        Self::I2pSessionFailed,
        Self::I2pBuiltinUnavailable,
        Self::ProxyUnavailable,
        Self::StreamFailed,
        Self::TestNeedsDns,
        Self::Other,
    ];

    // The code as it is released: in the API, the web's sentences and logs.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NameNotResolved => "NAME_NOT_RESOLVED",
            Self::ConnectionRefused => "CONNECTION_REFUSED",
            Self::HostUnreachable => "HOST_UNREACHABLE",
            Self::NetworkUnreachable => "NETWORK_UNREACHABLE",
            Self::NoRouteVia => "NO_ROUTE_VIA",
            Self::ConnectionClosed => "CONNECTION_CLOSED",
            Self::TimedOut => "TIMED_OUT",
            Self::UdpTimedOut => "UDP_TIMED_OUT",
            Self::EgressUnusable => "EGRESS_UNUSABLE",
            Self::NotAProxy => "NOT_A_PROXY",
            Self::AuthRequired => "AUTH_REQUIRED",
            Self::AuthUnsupported => "AUTH_UNSUPPORTED",
            Self::CredentialsRejected => "CREDENTIALS_REJECTED",
            Self::CredentialsInvalid => "CREDENTIALS_INVALID",
            Self::ClosedDuringSignIn => "CLOSED_DURING_SIGN_IN",
            Self::ConnectRefused => "CONNECT_REFUSED",
            Self::DestinationRefused => "DESTINATION_REFUSED",
            Self::DestinationUnreachable => "DESTINATION_UNREACHABLE",
            Self::DestinationTimedOut => "DESTINATION_TIMED_OUT",
            Self::DestinationForbidden => "DESTINATION_FORBIDDEN",
            Self::SshKeyMissing => "SSH_KEY_MISSING",
            Self::SshKeyPassphrase => "SSH_KEY_PASSPHRASE",
            Self::SshKeyNotEd25519 => "SSH_KEY_NOT_ED25519",
            Self::SshKeyUnreadable => "SSH_KEY_UNREADABLE",
            Self::SshHostKeyChanged => "SSH_HOST_KEY_CHANGED",
            Self::SshKeyRejected => "SSH_KEY_REJECTED",
            Self::SshHandshakeFailed => "SSH_HANDSHAKE_FAILED",
            Self::SshForwardingRefused => "SSH_FORWARDING_REFUSED",
            Self::WireGuardKeyInvalid => "WIREGUARD_KEY_INVALID",
            Self::WireGuardPeerIsSelf => "WIREGUARD_PEER_IS_SELF",
            Self::WireGuardNoDns => "WIREGUARD_NO_DNS",
            Self::WireGuardNoHandshake => "WIREGUARD_NO_HANDSHAKE",
            Self::WireGuardFailed => "WIREGUARD_FAILED",
            Self::Http3Tls => "HTTP3_TLS",
            Self::Http3HandshakeFailed => "HTTP3_HANDSHAKE_FAILED",
            Self::Http3Failed => "HTTP3_FAILED",
            Self::I2pBridgeUnreachable => "I2P_BRIDGE_UNREACHABLE",
            Self::I2pSessionCreating => "I2P_SESSION_CREATING",
            Self::I2pSessionFailed => "I2P_SESSION_FAILED",
            Self::I2pBuiltinUnavailable => "I2P_BUILTIN_UNAVAILABLE",
            Self::ProxyUnavailable => "PROXY_UNAVAILABLE",
            Self::StreamFailed => "STREAM_FAILED",
            Self::TestNeedsDns => "TEST_NEEDS_DNS",
            Self::Other => "OTHER",
        }
    }
}

impl fmt::Display for ProxyFaultCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProxyFault {
    // The endpoint, and the network on the way to it.
    NameNotResolved,
    ConnectionRefused,
    HostUnreachable,
    NetworkUnreachable,
    NoRouteVia { via: String },
    ConnectionClosed,
    TimedOut { seconds: u64 },
    UdpTimedOut { seconds: u64 },
    EgressUnusable { cause: IoCause },

    // What a proxy answered.
    NotAProxy { protocol: ProxyProtocol },
    AuthRequired,
    AuthUnsupported,
    CredentialsRejected,
    CredentialsInvalid,
    ClosedDuringSignIn,
    ConnectRefused { status: u16 },
    DestinationRefused { target: String },
    DestinationUnreachable { target: String, reply: Unopened },
    DestinationTimedOut { target: String },
    DestinationForbidden { target: String },

    // SSH.
    SshKeyMissing,
    SshKeyPassphrase,
    // Neither Ed25519 nor ssh-mldsa44-ed25519. The name predates ML-DSA and
    // stays, as its code is released.
    SshKeyNotEd25519 { algorithm: Option<SshKeyAlgorithm> },
    SshKeyUnreadable { cause: SshKeyFault },
    SshHostKeyChanged { expected: String, actual: String },
    SshKeyRejected { username: String },
    SshHandshakeFailed { cause: ConnectCause },
    SshForwardingRefused { target: String },

    // WireGuard.
    WireGuardKeyInvalid,
    WireGuardPeerIsSelf,
    WireGuardNoDns,
    WireGuardNoHandshake { seconds: u64, public_key: String },
    // A tunnel that was up, and whose peer answers no new handshake. Shown
    // as `WireGuardFailed` is.
    WireGuardPeerSilent { seconds: u64 },
    WireGuardFailed { cause: WireGuardCause },

    // HTTP/3.
    Http3Tls,
    Http3HandshakeFailed,
    Http3Failed { cause: Http3Cause },

    // I2P.
    I2pBridgeUnreachable,
    I2pSessionCreating,
    I2pSessionFailed,
    // An I2P proxy in Built-in mode: this Weaver has no router of its own.
    I2pBuiltinUnavailable,

    // Weaver's own routing.
    ProxyUnavailable,
    StreamFailed,
    TestNeedsDns,

    // What the tunnel beneath a hop said of itself, passed up by the hop it
    // carries. Shown as what it carries is. `beneath` builds it.
    Beneath(Box<ProxyFault>),

    // Anything else, in the type it came in.
    Other { cause: Box<OtherCause> },
}

// An I/O failure a fault was made from. Two are equal when the system gave
// both the same kind and number, and they say the same.
#[derive(Clone, Debug)]
pub struct IoCause(Arc<io::Error>);

impl IoCause {
    fn of(error: &io::Error) -> Self {
        Self(Arc::new(error.replicate()))
    }
}

impl From<io::Error> for IoCause {
    fn from(error: io::Error) -> Self {
        Self(Arc::new(error))
    }
}

impl fmt::Display for IoCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl PartialEq for IoCause {
    fn eq(&self, other: &Self) -> bool {
        self.0.kind() == other.0.kind()
            && self.0.raw_os_error() == other.0.raw_os_error()
            && same_words(&self.0, &other.0)
    }
}

impl Eq for IoCause {}

// Why a destination could not be reached through a proxy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Unopened {
    // What a stream proxy answered.
    #[error("{0}")]
    Proxy(Reply),
    // What an engine's tunnel said.
    #[error("{0}")]
    Tunnel(DialCause),
}

// What a fault with no code of its own was.
#[derive(Clone, Debug, thiserror::Error)]
pub enum OtherCause {
    #[error("{0}")]
    Tunnel(TunnelError),
    #[error("{0}")]
    Engine(EngineFault),
    #[error("{0}")]
    Configuration(ConfigFault),
    // A failure an embedding carried through the engine: Weaver's own, or a
    // consumer's refusal.
    #[error("{0}")]
    Host(HostFault),
    #[error("{}", .0.text())]
    Said(Said),
    #[error("{0}")]
    Io(IoCause),
    #[error("{0}")]
    Skipped(Skip),
    // A dial refused before anything was sent, or for want of room.
    #[error("{0}")]
    Dial(Arc<DialError>),
}

impl OtherCause {
    // A consumer's own refusal, in its own type.
    pub fn refused(refusal: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Host(HostFault::new(refusal))
    }
}

// The errors carried have no equality of their own: two are equal when they
// are of one kind and say the same.
impl PartialEq for OtherCause {
    fn eq(&self, other: &Self) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other) && same_words(self, other)
    }
}

impl Eq for OtherCause {}

fn same_words(ours: &impl fmt::Display, theirs: &impl fmt::Display) -> bool {
    ours.to_string() == theirs.to_string()
}

impl From<OtherCause> for ProxyFault {
    fn from(cause: OtherCause) -> Self {
        Self::Other {
            cause: Box::new(cause),
        }
    }
}

impl ProxyFault {
    // Whether the fault is the egress's own: no route leaves by it, or it
    // cannot be used at all, so the proxy beyond it was never tried.
    pub fn is_egress_own(&self) -> bool {
        match self {
            Self::Beneath(carried) => carried.is_egress_own(),
            fault => matches!(fault, Self::NoRouteVia { .. } | Self::EgressUnusable { .. }),
        }
    }
    // Whether the proxy's server kept quiet to the key the proxy shows it,
    // which another key may mend. What the tunnel beneath said of itself is
    // about that tunnel's key, not this one's.
    pub fn key_unanswered(&self) -> bool {
        match self {
            Self::WireGuardNoHandshake { .. } | Self::WireGuardPeerSilent { .. } => true,
            Self::NameNotResolved
            | Self::ConnectionRefused
            | Self::HostUnreachable
            | Self::NetworkUnreachable
            | Self::NoRouteVia { .. }
            | Self::ConnectionClosed
            | Self::TimedOut { .. }
            | Self::UdpTimedOut { .. }
            | Self::EgressUnusable { .. }
            | Self::NotAProxy { .. }
            | Self::AuthRequired
            | Self::AuthUnsupported
            | Self::CredentialsRejected
            | Self::CredentialsInvalid
            | Self::ClosedDuringSignIn
            | Self::ConnectRefused { .. }
            | Self::DestinationRefused { .. }
            | Self::DestinationUnreachable { .. }
            | Self::DestinationTimedOut { .. }
            | Self::DestinationForbidden { .. }
            | Self::SshKeyMissing
            | Self::SshKeyPassphrase
            | Self::SshKeyNotEd25519 { .. }
            | Self::SshKeyUnreadable { .. }
            | Self::SshHostKeyChanged { .. }
            | Self::SshKeyRejected { .. }
            | Self::SshHandshakeFailed { .. }
            | Self::SshForwardingRefused { .. }
            | Self::WireGuardKeyInvalid
            | Self::WireGuardPeerIsSelf
            | Self::WireGuardNoDns
            | Self::WireGuardFailed { .. }
            | Self::Http3Tls
            | Self::Http3HandshakeFailed
            | Self::Http3Failed { .. }
            | Self::I2pBridgeUnreachable
            | Self::I2pSessionCreating
            | Self::I2pSessionFailed
            | Self::I2pBuiltinUnavailable
            | Self::ProxyUnavailable
            | Self::StreamFailed
            | Self::TestNeedsDns
            | Self::Beneath(_)
            | Self::Other { .. } => false,
        }
    }
    // `self` as the hop above passes it up. Words alone name no tunnel, and
    // what was passed up already stays as it is.
    fn beneath(self) -> Self {
        match self {
            fault @ (Self::Other { .. } | Self::Beneath(_)) => fault,
            fault => Self::Beneath(Box::new(fault)),
        }
    }
    pub fn code(&self) -> ProxyFaultCode {
        match self {
            Self::NameNotResolved => ProxyFaultCode::NameNotResolved,
            Self::ConnectionRefused => ProxyFaultCode::ConnectionRefused,
            Self::HostUnreachable => ProxyFaultCode::HostUnreachable,
            Self::NetworkUnreachable => ProxyFaultCode::NetworkUnreachable,
            Self::NoRouteVia { .. } => ProxyFaultCode::NoRouteVia,
            Self::ConnectionClosed => ProxyFaultCode::ConnectionClosed,
            Self::TimedOut { .. } => ProxyFaultCode::TimedOut,
            Self::UdpTimedOut { .. } => ProxyFaultCode::UdpTimedOut,
            Self::EgressUnusable { .. } => ProxyFaultCode::EgressUnusable,
            Self::NotAProxy { .. } => ProxyFaultCode::NotAProxy,
            Self::AuthRequired => ProxyFaultCode::AuthRequired,
            Self::AuthUnsupported => ProxyFaultCode::AuthUnsupported,
            Self::CredentialsRejected => ProxyFaultCode::CredentialsRejected,
            Self::CredentialsInvalid => ProxyFaultCode::CredentialsInvalid,
            Self::ClosedDuringSignIn => ProxyFaultCode::ClosedDuringSignIn,
            Self::ConnectRefused { .. } => ProxyFaultCode::ConnectRefused,
            Self::DestinationRefused { .. } => ProxyFaultCode::DestinationRefused,
            Self::DestinationUnreachable { .. } => ProxyFaultCode::DestinationUnreachable,
            Self::DestinationTimedOut { .. } => ProxyFaultCode::DestinationTimedOut,
            Self::DestinationForbidden { .. } => ProxyFaultCode::DestinationForbidden,
            Self::SshKeyMissing => ProxyFaultCode::SshKeyMissing,
            Self::SshKeyPassphrase => ProxyFaultCode::SshKeyPassphrase,
            Self::SshKeyNotEd25519 { .. } => ProxyFaultCode::SshKeyNotEd25519,
            Self::SshKeyUnreadable { .. } => ProxyFaultCode::SshKeyUnreadable,
            Self::SshHostKeyChanged { .. } => ProxyFaultCode::SshHostKeyChanged,
            Self::SshKeyRejected { .. } => ProxyFaultCode::SshKeyRejected,
            Self::SshHandshakeFailed { .. } => ProxyFaultCode::SshHandshakeFailed,
            Self::SshForwardingRefused { .. } => ProxyFaultCode::SshForwardingRefused,
            Self::WireGuardKeyInvalid => ProxyFaultCode::WireGuardKeyInvalid,
            Self::WireGuardPeerIsSelf => ProxyFaultCode::WireGuardPeerIsSelf,
            Self::WireGuardNoDns => ProxyFaultCode::WireGuardNoDns,
            Self::WireGuardNoHandshake { .. } => ProxyFaultCode::WireGuardNoHandshake,
            Self::WireGuardPeerSilent { .. } | Self::WireGuardFailed { .. } => {
                ProxyFaultCode::WireGuardFailed
            }
            Self::Http3Tls => ProxyFaultCode::Http3Tls,
            Self::Http3HandshakeFailed => ProxyFaultCode::Http3HandshakeFailed,
            Self::Http3Failed { .. } => ProxyFaultCode::Http3Failed,
            Self::I2pBridgeUnreachable => ProxyFaultCode::I2pBridgeUnreachable,
            Self::I2pSessionCreating => ProxyFaultCode::I2pSessionCreating,
            Self::I2pSessionFailed => ProxyFaultCode::I2pSessionFailed,
            Self::I2pBuiltinUnavailable => ProxyFaultCode::I2pBuiltinUnavailable,
            Self::ProxyUnavailable => ProxyFaultCode::ProxyUnavailable,
            Self::StreamFailed => ProxyFaultCode::StreamFailed,
            Self::TestNeedsDns => ProxyFaultCode::TestNeedsDns,
            Self::Beneath(carried) => carried.code(),
            Self::Other { .. } => ProxyFaultCode::Other,
        }
    }

    // The values the sentence for the code may name, by the names the web's
    // sentences use.
    pub fn params(&self) -> Vec<(&'static str, Param)> {
        let text = |value: &str| Param::Text(value.to_owned());
        let words = |cause: &dyn fmt::Display| Param::Text(cause.to_string());
        match self {
            Self::NoRouteVia { via } => vec![("via", text(via))],
            Self::TimedOut { seconds } | Self::UdpTimedOut { seconds } => {
                vec![("seconds", Param::Number(*seconds))]
            }
            Self::EgressUnusable { cause } => vec![("detail", words(cause))],
            Self::SshKeyUnreadable { cause } => vec![("detail", words(cause))],
            Self::SshHandshakeFailed { cause } => vec![("detail", words(cause))],
            Self::WireGuardFailed { cause } => vec![("detail", words(cause))],
            Self::Http3Failed { cause } => vec![("detail", words(cause))],
            Self::Other { cause } => vec![("detail", words(cause))],
            Self::WireGuardPeerSilent { seconds } => {
                vec![("detail", Param::Text(peer_silent(*seconds)))]
            }
            Self::Beneath(carried) => carried.params(),
            Self::NotAProxy { protocol } => vec![("protocol", text(protocol.as_str()))],
            Self::ConnectRefused { status } => vec![("status", Param::Number(u64::from(*status)))],
            Self::DestinationRefused { target }
            | Self::DestinationTimedOut { target }
            | Self::DestinationForbidden { target }
            | Self::SshForwardingRefused { target } => vec![("target", text(target))],
            Self::DestinationUnreachable { target, reply } => {
                vec![("target", text(target)), ("reply", words(reply))]
            }
            // The name SSH gives the algorithm. One the key library knows
            // only by name has none to show.
            Self::SshKeyNotEd25519 { algorithm } => match algorithm {
                None | Some(SshKeyAlgorithm::Other) => Vec::new(),
                Some(named) => vec![("algorithm", text(&named.to_string()))],
            },
            Self::SshHostKeyChanged { expected, actual } => {
                vec![("expected", text(expected)), ("actual", text(actual))]
            }
            Self::SshKeyRejected { username } => vec![("username", text(username))],
            Self::WireGuardNoHandshake {
                seconds,
                public_key,
            } => vec![
                ("seconds", Param::Number(*seconds)),
                ("publicKey", text(public_key)),
            ],
            Self::NameNotResolved
            | Self::ConnectionRefused
            | Self::HostUnreachable
            | Self::NetworkUnreachable
            | Self::ConnectionClosed
            | Self::AuthRequired
            | Self::AuthUnsupported
            | Self::CredentialsRejected
            | Self::CredentialsInvalid
            | Self::ClosedDuringSignIn
            | Self::SshKeyMissing
            | Self::SshKeyPassphrase
            | Self::WireGuardKeyInvalid
            | Self::WireGuardPeerIsSelf
            | Self::WireGuardNoDns
            | Self::Http3Tls
            | Self::Http3HandshakeFailed
            | Self::I2pBridgeUnreachable
            | Self::I2pSessionCreating
            | Self::I2pSessionFailed
            | Self::I2pBuiltinUnavailable
            | Self::ProxyUnavailable
            | Self::StreamFailed
            | Self::TestNeedsDns => Vec::new(),
        }
    }
}

// Each sentence leaves out what the place showing it already names: a
// proxy's row shows its host and port, a hop on the flow shows its name.
impl fmt::Display for ProxyFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NameNotResolved => {
                f.write_str("The host name did not resolve. Check its spelling and the DNS servers.")
            }
            Self::ConnectionRefused => f.write_str(
                "The connection was refused. Check the port and that the proxy is running.",
            ),
            Self::HostUnreachable => f.write_str(
                "The host is unreachable. Check the address and the network path to it.",
            ),
            Self::NetworkUnreachable => f.write_str(
                "The network is unreachable. Check this machine's network connection.",
            ),
            Self::NoRouteVia { via } => write!(
                f,
                "No route through {via}. Check that interface's network connection."
            ),
            Self::ConnectionClosed => f.write_str(
                "The connection closed before the proxy answered. Check the proxy type and port.",
            ),
            Self::TimedOut { seconds } => write!(
                f,
                "No answer within {seconds} seconds. Check the address, the port and any firewall."
            ),
            Self::UdpTimedOut { seconds } => write!(
                f,
                "No answer over UDP within {seconds} seconds. Check the address, the port and that the firewall lets UDP through."
            ),
            Self::EgressUnusable { .. } => f.write_str(
                "The egress interface could not be used. Check that it is up and has an address.",
            ),
            Self::NotAProxy { protocol } => write!(
                f,
                "The server did not answer with the {protocol} proxy protocol. Check the proxy type and port."
            ),
            Self::AuthRequired => f.write_str("The proxy requires a username and password."),
            Self::AuthUnsupported => {
                f.write_str("The proxy does not accept a username and password. Remove them.")
            }
            Self::CredentialsRejected => {
                f.write_str("The proxy rejected the username or password.")
            }
            Self::CredentialsInvalid => f.write_str(
                "SOCKS5 needs a username of 1 to 255 bytes and a password of at most 255 bytes.",
            ),
            Self::ClosedDuringSignIn => f.write_str(
                "The proxy closed the connection during sign-in. Check the username and password.",
            ),
            Self::ConnectRefused { status } => {
                write!(f, "The proxy refused the connection with HTTP {status}.")
            }
            Self::DestinationRefused { target } => write!(f, "{target} refused the connection."),
            Self::DestinationUnreachable { target, reply } => {
                write!(f, "{target} could not be reached ({reply}).")
            }
            Self::DestinationTimedOut { target } => write!(f, "{target} did not answer in time."),
            Self::DestinationForbidden { target } => write!(
                f,
                "The proxy's rules do not allow connections to {target}."
            ),
            Self::SshKeyMissing => f.write_str("SSH needs an Ed25519 or ML-DSA private key."),
            Self::SshKeyPassphrase => {
                f.write_str("The private key is passphrase-protected. Enter its passphrase.")
            }
            Self::SshKeyNotEd25519 { .. } => f.write_str(
                "The private key is not Ed25519 or ML-DSA. Generate one with ssh-keygen -t mldsa44-ed25519 (OpenSSH 10.6 or newer) or ssh-keygen -t ed25519.",
            ),
            Self::SshKeyUnreadable { .. } => f.write_str(
                "The private key could not be read. Paste the whole key, including its BEGIN and END lines.",
            ),
            Self::SshHostKeyChanged { .. } => f.write_str(
                "The server's host key changed. Verify the server, then forget the old host key.",
            ),
            Self::SshKeyRejected { username } => write!(
                f,
                "The server did not accept the private key for {username}. Check its authorized_keys."
            ),
            Self::SshHandshakeFailed { cause } => write!(f, "The SSH handshake failed: {cause}"),
            Self::SshForwardingRefused { target } => write!(
                f,
                "The SSH server refused to forward to {target}. Allow TCP forwarding for this user."
            ),
            Self::WireGuardKeyInvalid => f.write_str(
                "A WireGuard key is not valid. Paste each key exactly as wg prints it.",
            ),
            Self::WireGuardPeerIsSelf => f.write_str(
                "The peer public key is this tunnel's own. Use the server's public key.",
            ),
            Self::WireGuardNoDns => f.write_str(
                "The tunnel has no DNS server. Add the DNS line from its configuration, or use IP addresses.",
            ),
            Self::WireGuardNoHandshake {
                seconds,
                public_key,
            } => write!(
                f,
                "No handshake within {seconds} seconds. Check the endpoint, and that the server's peer list has public key {public_key}."
            ),
            Self::WireGuardPeerSilent { seconds } => write!(
                f,
                "The WireGuard tunnel could not start: {}",
                peer_silent(*seconds)
            ),
            Self::WireGuardFailed { cause } => {
                write!(f, "The WireGuard tunnel could not start: {cause}")
            }
            Self::Http3Tls => f.write_str(
                "TLS with the proxy failed. Check the host name and the proxy's certificate.",
            ),
            Self::Http3HandshakeFailed => f.write_str(
                "The QUIC handshake failed. Check the port and that the proxy serves HTTP/3.",
            ),
            Self::Http3Failed { cause } => write!(f, "HTTP/3 to the proxy failed: {cause}"),
            Self::I2pBridgeUnreachable => f.write_str(
                "The I2P router's SAM bridge could not be reached. Check that the router is running and its SAM bridge listens on this port.",
            ),
            Self::I2pSessionCreating => f.write_str(
                "The I2P router is still building the session's tunnels. This can take a few minutes.",
            ),
            Self::I2pSessionFailed => {
                f.write_str("The I2P router's SAM bridge refused or ended the session.")
            }
            Self::I2pBuiltinUnavailable => {
                f.write_str("This Weaver has no built-in I2P router. Use an external router.")
            }
            Self::ProxyUnavailable => f.write_str("The proxy is disabled or could not be set up."),
            Self::StreamFailed => {
                f.write_str("The connection through the proxy failed after it opened.")
            }
            Self::TestNeedsDns => f.write_str(
                "Testing an HTTP/3 proxy needs a host and port, or DNS servers it resolves with.",
            ),
            Self::Beneath(carried) => carried.fmt(f),
            Self::Other { cause } => cause.fmt(f),
        }
    }
}

// The engine's words for a peer that answers no new handshake.
fn peer_silent(seconds: u64) -> String {
    WireGuardCause::PeerSilent { seconds }.to_string()
}

// A host and port as a person types them: an IPv6 address goes in brackets,
// and an I2P destination by its kind, never its name.
pub fn authority(host: &str, port: u16) -> String {
    let host = crate::i2p::shown(host);
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

// Whole seconds, rounded up, so a wait is never reported shorter than it was.
pub fn seconds(wait: Duration) -> u64 {
    (wait.as_secs() + u64::from(wait.subsec_nanos() > 0)).max(1)
}

// Windows sockets' name lookup errors, which have no `io::ErrorKind`.
const WINDOWS_NAME_ERRORS: std::ops::RangeInclusive<i32> = 11001..=11004;

// What `error` came to, for a hop or a proxy given `wait` to answer.
pub fn classify(error: &TunnelError, wait: Duration) -> ProxyFault {
    match error {
        TunnelError::Configuration(fault) => configuration(fault, wait),
        TunnelError::HostKeyMismatch {
            expected, actual, ..
        } => ProxyFault::SshHostKeyChanged {
            expected: expected.clone(),
            actual: actual.clone(),
        },
        TunnelError::Connect { cause, .. } => connect(cause, wait),
        TunnelError::Auth { username, .. } => ProxyFault::SshKeyRejected {
            username: username.clone(),
        },
        TunnelError::Dial { host, port, cause } => dial(authority(host, *port), *cause),
        TunnelError::WireGuardConnect { cause, .. } => wireguard(cause, wait),
        TunnelError::Http3Connect { cause, .. } => http3(*cause, wait),
        TunnelError::Http3Tls { .. } => ProxyFault::Http3Tls,
        TunnelError::Http3ProxyStatus { status: 407 } => ProxyFault::CredentialsRejected,
        TunnelError::Http3ProxyStatus { status } => ProxyFault::ConnectRefused { status: *status },
        // The SSH engine's remote commands and remote forwards, which Weaver
        // never asks for, are reported in the engine's own words.
        TunnelError::AtCapacity { .. }
        | TunnelError::ExecRefused { .. }
        | TunnelError::ForwardRefused { .. }
        | TunnelError::ChannelClosed { .. }
        | TunnelError::ConnectionLost { .. }
        | TunnelError::RemoteExitStatus { .. }
        | TunnelError::RemoteExitSignal { .. } => OtherCause::Tunnel(error.clone()).into(),
        TunnelError::Engine(fault) => engine(fault, wait),
    }
}

// What an I/O failure came to: the typed failure it carries, else the
// system's error number, else its kind.
pub fn from_io(error: &io::Error, wait: Duration) -> ProxyFault {
    if let Some(inner) = error.get_ref() {
        if let Some(tunnel) = inner.downcast_ref::<TunnelError>() {
            return classify(tunnel, wait);
        }
        if let Some(own) = inner.downcast_ref::<HopFault>() {
            return hop(own, || HostFault::new(own.replicate()), wait);
        }
        if inner.is::<ResolutionFailed>()
            || inner.is::<ResolveTimedOut>()
            || inner.is::<HostLookupFailed>()
        {
            return ProxyFault::NameNotResolved;
        }
        if let Some(NoRouteVia { via, .. }) = inner.downcast_ref() {
            return ProxyFault::NoRouteVia { via: via.clone() };
        }
    }
    error
        .raw_os_error()
        .and_then(|code| from_os_error(code, wait))
        .or_else(|| from_kind(error.kind(), wait))
        .unwrap_or_else(|| OtherCause::Io(IoCause::of(error)).into())
}

impl DialError {
    // What this failure came to, for a stage given `wait` to answer.
    pub fn fault(&self, wait: Duration) -> ProxyFault {
        match self {
            Self::Skipped(reason) => OtherCause::Skipped(reason.clone()).into(),
            Self::AtCapacity(_)
            | Self::SessionBudget
            | Self::I2pNameOffI2p { .. }
            | Self::NotAnI2pName { .. } => OtherCause::Dial(Arc::new(self.replicate())).into(),
            Self::Bind(error) => ProxyFault::EgressUnusable {
                cause: IoCause::of(error),
            },
            Self::Egress(error) | Self::Destination(error) | Self::Refused(error) => {
                from_io(error, wait)
            }
            Self::Hop { source, .. } | Self::Fatal(source) => classify(source, wait),
            Self::I2p(fault) => i2p_fault(fault),
            Self::Timeout { .. } => ProxyFault::TimedOut {
                seconds: seconds(wait),
            },
        }
    }
}

// What an I2P leg's router answered, as the leg's state shows it.
fn i2p_fault(fault: &weaver_i2p_proto::session::Fault) -> ProxyFault {
    use weaver_i2p_proto::session::{Fault, RouterFault};
    match fault {
        Fault::Unreached(_) => ProxyFault::HostUnreachable,
        Fault::Name(_) => ProxyFault::NameNotResolved,
        Fault::NotReady => ProxyFault::I2pSessionCreating,
        Fault::Router(RouterFault::Unreachable) => ProxyFault::I2pBridgeUnreachable,
        Fault::Router(
            RouterFault::Sam(_) | RouterFault::Protocol(_) | RouterFault::Transport(_),
        )
        | Fault::NoSession(_)
        | Fault::Lost(_)
        | Fault::Busy(_)
        | Fault::Settings
        | Fault::Random => ProxyFault::I2pSessionFailed,
        Fault::Unsupported(_) | Fault::DatagramTooLarge { .. } => ProxyFault::StreamFailed,
    }
}

// What one of Weaver's own failures came to. `carried` is it as an error to
// keep, for one with no code of its own.
fn hop(fault: &HopFault, carried: impl FnOnce() -> HostFault, wait: Duration) -> ProxyFault {
    match fault {
        HopFault::Said(said) => match said {
            Said::SocksClosed | Said::SocksConnectClosed | Said::HttpConnectClosed => {
                ProxyFault::ConnectionClosed
            }
            Said::NotSocks | Said::SocksReplyInvalid => ProxyFault::NotAProxy {
                protocol: ProxyProtocol::Socks5,
            },
            Said::HttpHeadersTooLarge | Said::HttpResponseInvalid => ProxyFault::NotAProxy {
                protocol: ProxyProtocol::Http,
            },
            Said::SocksAuthRequired | Said::HttpAuthRequired => ProxyFault::AuthRequired,
            Said::SocksMethodRejected => ProxyFault::AuthUnsupported,
            Said::SocksCredentialLength => ProxyFault::CredentialsInvalid,
            Said::SocksAuthClosed => ProxyFault::ClosedDuringSignIn,
            Said::SocksCredentialsRejected | Said::HttpCredentialsRejected => {
                ProxyFault::CredentialsRejected
            }
            Said::InvalidDestination | Said::InvalidConnectDestination | Said::SocketSetup => {
                OtherCause::Said(*said).into()
            }
        },
        HopFault::SocketSetup { .. } => OtherCause::Said(Said::SocketSetup).into(),
        HopFault::ProxyUnreachable { target, reply, .. }
        | HopFault::HopBefore { target, reply } => reached(target.clone(), *reply),
        HopFault::Unanswered { .. } | HopFault::DestinationTimedOut(_) => ProxyFault::TimedOut {
            seconds: seconds(wait),
        },
        HopFault::Rejected {
            target,
            status: 403,
        } => ProxyFault::DestinationForbidden {
            target: target.clone(),
        },
        HopFault::Rejected { status, .. } => ProxyFault::ConnectRefused { status: *status },
        HopFault::DnsInvalid
        | HopFault::DnsUnresolved
        | HopFault::DnsNotValidated
        | HopFault::EndpointHandedOn { .. }
        | HopFault::EndpointName { .. } => ProxyFault::NameNotResolved,
        HopFault::I2pBridgeUnreachable { .. } => ProxyFault::I2pBridgeUnreachable,
        HopFault::I2pSessionCreating { .. } => ProxyFault::I2pSessionCreating,
        HopFault::I2pSessionFailed { .. } | HopFault::I2pSessionNotUp { .. } => {
            ProxyFault::I2pSessionFailed
        }
        HopFault::I2pRetryLater { last, .. } => match last {
            Some(last) => classify(last, wait),
            None => ProxyFault::I2pSessionFailed,
        },
        HopFault::Dial(error) => dialled_beneath(error, wait),
        HopFault::DialShared(error) => dialled_beneath(error, wait),
        HopFault::Io(error) => from_io(error, wait),
        HopFault::NoDnsServers
        | HopFault::MayNotBlock
        | HopFault::CannotResolve(_)
        | HopFault::CannotAccept(_)
        | HopFault::CannotCarryDatagrams(_)
        | HopFault::Revoked
        | HopFault::TrustRejected
        | HopFault::BridgeCredentials
        | HopFault::BridgeBind
        | HopFault::BridgeConfigure
        | HopFault::BridgeAddress
        | HopFault::StageSaid(_)
        | HopFault::I2pSessionShutDown { .. }
        | HopFault::I2pNoDatagrams
        | HopFault::I2pBuiltIn(_)
        | HopFault::I2pOption { .. }
        | HopFault::Random
        | HopFault::PoolBlocked
        | HopFault::TrustUnavailable
        | HopFault::TrustNotPersisted
        | HopFault::StarterSourceUnavailable
        | HopFault::RouterListenerUnavailable
        | HopFault::DestinationNotAllowed { .. }
        | HopFault::PortInUse(_)
        | HopFault::Above(_) => OtherCause::Host(carried()).into(),
    }
}

// What a dial made beneath and carried whole came to. One that names a hop
// is that hop's.
fn dialled_beneath(error: &DialError, wait: Duration) -> ProxyFault {
    match error {
        DialError::Hop { source, .. } => classify(source, wait).beneath(),
        error => error.fault(wait),
    }
}

// What a failure an embedding carried through the engine came to: Weaver's
// own, read by variant, else its words.
fn host(fault: &HostFault, wait: Duration) -> ProxyFault {
    match fault.downcast_ref::<HopFault>() {
        Some(own) => hop(own, || fault.clone(), wait),
        None => OtherCause::Host(fault.clone()).into(),
    }
}

// What a proxy's answer about reaching `target` came to.
fn reached(target: String, reply: Reply) -> ProxyFault {
    match reply {
        Reply::Socks(5) => ProxyFault::DestinationRefused { target },
        Reply::Socks(2) => ProxyFault::DestinationForbidden { target },
        Reply::Http(504) | Reply::Silent => ProxyFault::DestinationTimedOut { target },
        Reply::Socks(_) | Reply::Http(_) => ProxyFault::DestinationUnreachable {
            target,
            reply: Unopened::Proxy(reply),
        },
    }
}

fn timed_out(wait: Duration) -> ProxyFault {
    ProxyFault::TimedOut {
        seconds: seconds(wait),
    }
}

fn engine(fault: &EngineFault, wait: Duration) -> ProxyFault {
    let said = || ProxyFault::from(OtherCause::Engine(fault.clone()));
    match fault {
        EngineFault::Host(own) => host(own, wait),
        EngineFault::Ssh(session) => session_fault(*session, wait).unwrap_or_else(said),
        EngineFault::Socket(kind)
        | EngineFault::Runtime(kind)
        | EngineFault::FrontBind(kind)
        | EngineFault::FrontPrepare(kind)
        | EngineFault::FrontAddress(kind)
        | EngineFault::Thread { kind, .. } => from_kind(*kind, wait).unwrap_or_else(said),
        EngineFault::Stopped
        | EngineFault::ProviderStopped
        | EngineFault::Retired
        | EngineFault::NoRuntime
        | EngineFault::NoVerifiedHostKey
        | EngineFault::UdpBind { .. }
        | EngineFault::Listen { .. }
        | EngineFault::ListenPortTaken { .. }
        | EngineFault::NoListenPort
        | EngineFault::UdpPortTaken { .. }
        | EngineFault::NoUdpPort => said(),
    }
}

// What an SSH session's failure came to, when it is the transport's.
fn session_fault(fault: SessionFault, wait: Duration) -> Option<ProxyFault> {
    match fault {
        SessionFault::TimedOut => Some(timed_out(wait)),
        SessionFault::Io(kind) => from_kind(kind, wait),
        SessionFault::Disconnected
        | SessionFault::Version
        | SessionFault::NoCommonAlgorithm
        | SessionFault::KeyExchange
        | SessionFault::ServerSignature
        | SessionFault::Decryption
        | SessionFault::Protocol => None,
    }
}

fn connect(cause: &ConnectCause, wait: Duration) -> ProxyFault {
    let handshake = || ProxyFault::SshHandshakeFailed {
        cause: cause.clone(),
    };
    match cause {
        ConnectCause::Io { kind, code } => code
            .and_then(|code| from_os_error(code, wait))
            .or_else(|| from_kind(*kind, wait))
            .unwrap_or_else(handshake),
        ConnectCause::HandshakeTimedOut => timed_out(wait),
        ConnectCause::Session(session) => session_fault(*session, wait).unwrap_or_else(handshake),
        // What the path to the server answered, when it says more than its
        // own words.
        ConnectCause::Beneath(beneath) => match classify(beneath, wait) {
            ProxyFault::Other { .. } => handshake(),
            fault => fault.beneath(),
        },
    }
}

fn configuration(fault: &ConfigFault, wait: Duration) -> ProxyFault {
    match fault {
        ConfigFault::SshKeyMissing => ProxyFault::SshKeyMissing,
        ConfigFault::SshKeyPassphrase => ProxyFault::SshKeyPassphrase,
        ConfigFault::SshKeyUnsupported { algorithm } => ProxyFault::SshKeyNotEd25519 {
            algorithm: *algorithm,
        },
        ConfigFault::SshKeyUnreadable { fault } => ProxyFault::SshKeyUnreadable { cause: *fault },
        ConfigFault::Key { .. } => ProxyFault::WireGuardKeyInvalid,
        ConfigFault::PeerIsSelf => ProxyFault::WireGuardPeerIsSelf,
        ConfigFault::NoDns => ProxyFault::WireGuardNoDns,
        ConfigFault::Host(own) => host(own, wait),
        ConfigFault::SocksCredentialLength
        | ConfigFault::LocalhostThroughTunnel
        | ConfigFault::CarrierMtu { .. }
        | ConfigFault::Address { .. }
        | ConfigFault::NoEndpointHost
        | ConfigFault::NoEndpointPort
        | ConfigFault::NoAddress
        | ConfigFault::Mtu { .. }
        | ConfigFault::NoPrivateKey
        | ConfigFault::NoPeerKey
        | ConfigFault::PowerShell { .. }
        | ConfigFault::CommandEmpty
        | ConfigFault::SignalUnnamed
        | ConfigFault::CommandNul
        | ConfigFault::ProgramQuote
        | ConfigFault::CommandLineBreak
        | ConfigFault::Http3TrustEmpty
        | ConfigFault::Http3Tls13
        | ConfigFault::Http3TlsConfig
        | ConfigFault::Http3Request
        | ConfigFault::Http3Credentials
        | ConfigFault::Http3Timeout
        | ConfigFault::Http3Endpoint
        | ConfigFault::Http3Authority => OtherCause::Configuration(fault.clone()).into(),
    }
}

fn dial(target: String, cause: DialCause) -> ProxyFault {
    match cause {
        DialCause::ChannelRefused(ChannelRefusal::AdministrativelyProhibited) => {
            ProxyFault::SshForwardingRefused { target }
        }
        DialCause::Name(
            NameFault::NoAddress
            | NameFault::Unknown
            | NameFault::Unanswered
            | NameFault::SlotTimedOut
            | NameFault::ResolverStopped
            | NameFault::Invalid
            | NameFault::TooLong,
        )
        | DialCause::NoUsableAddress => ProxyFault::NameNotResolved,
        DialCause::Refused => ProxyFault::DestinationRefused { target },
        DialCause::DestinationSilent
        | DialCause::ChannelSilent
        | DialCause::TunnelSilent
        | DialCause::ConnectSilent => ProxyFault::DestinationTimedOut { target },
        DialCause::ChannelRefused(
            ChannelRefusal::ConnectFailed
            | ChannelRefusal::UnknownChannelType
            | ChannelRefusal::ResourceShortage
            | ChannelRefusal::Other(_),
        )
        | DialCause::Session(_)
        | DialCause::Unaddressable
        | DialCause::Unreachable
        | DialCause::NoSocket
        | DialCause::Name(NameFault::TooManyQueries) => ProxyFault::DestinationUnreachable {
            target,
            reply: Unopened::Tunnel(cause),
        },
    }
}

fn wireguard(cause: &WireGuardCause, wait: Duration) -> ProxyFault {
    let failed = || ProxyFault::WireGuardFailed {
        cause: cause.clone(),
    };
    match cause {
        WireGuardCause::NoHandshake {
            seconds,
            public_key,
        } => ProxyFault::WireGuardNoHandshake {
            seconds: *seconds,
            public_key: public_key.clone(),
        },
        // A carrier's failure, when it says more than its own words.
        WireGuardCause::Carrier(beneath) => match classify(beneath, wait) {
            ProxyFault::Other { .. } => failed(),
            fault => fault.beneath(),
        },
        WireGuardCause::EndpointNoAddress
        | WireGuardCause::EndpointResolveTimedOut
        | WireGuardCause::EndpointUnresolved { .. }
        | WireGuardCause::EndpointUnresolvedBeneath(_) => ProxyFault::NameNotResolved,
        WireGuardCause::Bind(kind) => from_kind(*kind, wait).unwrap_or_else(failed),
        WireGuardCause::PeerSilent { seconds } => {
            ProxyFault::WireGuardPeerSilent { seconds: *seconds }
        }
        WireGuardCause::StillComingUp
        | WireGuardCause::StackStopped
        | WireGuardCause::NoResolver
        | WireGuardCause::BindAbandoned => failed(),
    }
}

// Whether `error` is the HTTP/3 engine's deadline for a whole dial, which
// runs out the same way on a proxy that never answers and on a destination
// the proxy is still waiting for.
pub(crate) fn is_http3_dial_deadline(error: &TunnelError) -> bool {
    matches!(
        error,
        TunnelError::Http3Connect {
            cause: Http3Cause::Deadline,
            ..
        }
    )
}

fn http3(cause: Http3Cause, wait: Duration) -> ProxyFault {
    match cause {
        Http3Cause::EndpointLookupFailed | Http3Cause::EndpointNoAddress => {
            ProxyFault::NameNotResolved
        }
        Http3Cause::Deadline | Http3Cause::AttemptDeadline => ProxyFault::UdpTimedOut {
            seconds: seconds(wait),
        },
        Http3Cause::Handshake | Http3Cause::Initialization => ProxyFault::Http3HandshakeFailed,
        Http3Cause::Response => ProxyFault::NotAProxy {
            protocol: ProxyProtocol::Http3,
        },
        Http3Cause::NoResolver
        | Http3Cause::Bind
        | Http3Cause::Endpoint
        | Http3Cause::EndpointConfiguration
        | Http3Cause::Stopped
        | Http3Cause::NoStream => ProxyFault::Http3Failed { cause },
    }
}

fn from_os_error(code: i32, wait: Duration) -> Option<ProxyFault> {
    if WINDOWS_NAME_ERRORS.contains(&code) {
        return Some(ProxyFault::NameNotResolved);
    }
    from_kind(io::Error::from_raw_os_error(code).kind(), wait)
}

fn from_kind(kind: io::ErrorKind, wait: Duration) -> Option<ProxyFault> {
    use io::ErrorKind as Kind;
    Some(match kind {
        Kind::ConnectionRefused => ProxyFault::ConnectionRefused,
        Kind::HostUnreachable => ProxyFault::HostUnreachable,
        Kind::NetworkUnreachable | Kind::NetworkDown => ProxyFault::NetworkUnreachable,
        Kind::TimedOut => ProxyFault::TimedOut {
            seconds: seconds(wait),
        },
        Kind::ConnectionReset
        | Kind::ConnectionAborted
        | Kind::BrokenPipe
        | Kind::UnexpectedEof => ProxyFault::ConnectionClosed,
        _ => return None,
    })
}
