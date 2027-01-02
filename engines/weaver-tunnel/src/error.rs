// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub use proxy_tunnels::{
    AuthCause, ChannelRefusal, ConfigFault, ConnectCause, DialCause, EngineFault, HostFault,
    Http3Cause, NameFault, SessionFault, TunnelError, WireGuardCause,
};

use crate::{
    pipe::DialError,
    resolution::Replicate,
    transport::{Reply, Said},
};

// Which stream proxy answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ProxyProtocol {
    #[error("SOCKS")]
    Socks,
    #[error("HTTP")]
    Http,
}

// What a dial from an egress was waiting for when its time ran out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DestinationWait {
    // The connect to one of the destination's addresses.
    #[error("destination connect")]
    Connect,
    // The lookup of the destination's name and the connects after it.
    #[error("destination resolution or connect")]
    ResolutionOrConnect,
}

// Why a bridge, its streams or a consumer's sockets hand out no connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum NotHandedOut {
    #[error("proxy route was revoked")]
    RouteRevoked,
    #[error("consumer route revoked")]
    ConsumerRevoked,
    #[error("proxy connection timed out")]
    TimedOut,
    #[error("too many direct tunnel connections")]
    TooManyStreams,
    #[error("too many bridge connections")]
    TooManyBridged,
    #[error("consumer socket limit reached")]
    TooManySockets,
}

// A failure Weaver's own hops, lookups and bridges raise. The engine's
// error type carries it whole, and `fault` reads it back by variant: no
// reader ever parses what one of these says.
#[derive(Debug, thiserror::Error)]
pub enum HopFault {
    #[error("{}", .0.text())]
    Said(Said),
    // The proxy's sockets could not be set up, for this reason.
    #[error("{}: {source}", Said::SocketSetup.text())]
    SocketSetup {
        #[source]
        source: std::io::Error,
    },
    // A proxy answered that it could not reach the destination asked for.
    #[error("{protocol} proxy could not connect to {target}: {reply}")]
    ProxyUnreachable {
        protocol: ProxyProtocol,
        target: String,
        reply: Reply,
    },
    // The hop before a proxy could not reach that proxy's endpoint.
    #[error("the hop before it could not reach {target}: {reply}")]
    HopBefore { target: String, reply: Reply },
    // A destination that did not answer in time through proxy `proxy`;
    // `target` is shown as `fault::authority` shows it.
    #[error("{target} did not answer in time through proxy {proxy}")]
    Unanswered { target: String, proxy: u32 },
    // A dial from an egress whose time ran out while it waited for this.
    #[error("{0} timed out")]
    DestinationTimedOut(DestinationWait),
    // A blocking lookup through listed servers asked from a thread that may
    // not block.
    #[error("a blocking lookup through listed servers was asked from a thread that may not block")]
    MayNotBlock,
    #[error("HTTP proxy rejected CONNECT to {target} with HTTP {status}")]
    Rejected { target: String, status: u16 },
    #[error("{}", crate::dns::INVALID)]
    DnsInvalid,
    #[error("{}", crate::dns::UNRESOLVED)]
    DnsUnresolved,
    #[error("{}", crate::dns::NOT_VALIDATED)]
    DnsNotValidated,
    #[error("no DNS servers to ask")]
    NoDnsServers,
    #[error("proxy {0} cannot resolve names")]
    CannotResolve(u32),
    #[error("proxy {0} cannot accept connections")]
    CannotAccept(u32),
    #[error("proxy {0} cannot carry datagrams")]
    CannotCarryDatagrams(u32),
    #[error("the leg was revoked")]
    Revoked,
    #[error("persisted trust rejected")]
    TrustRejected,
    #[error("invalid bridge credentials")]
    BridgeCredentials,
    #[error("could not bind proxy bridge")]
    BridgeBind,
    #[error("could not configure proxy bridge")]
    BridgeConfigure,
    #[error("could not read proxy bridge address")]
    BridgeAddress,
    // A dial beneath this one failed; its own failure, whole.
    #[error("{0}")]
    Dial(#[source] Box<DialError>),
    // A socket beneath this one failed; its own failure, whole.
    #[error("{0}")]
    Io(#[source] std::io::Error),
    // A DNS stage's failure to dial its server. The stage keeps the failure
    // itself, which is what its callers get; this copy is shown in the
    // lookup's account and no cause is read from it.
    #[error("{0}")]
    StageSaid(Box<DialError>),
    // A name an endpoint's resolver hands on and so cannot resolve.
    #[error("{host}: {hop} hands names on and resolves none")]
    EndpointHandedOn { host: String, hop: String },
    // An endpoint's name that did not resolve, for this reason.
    #[error("{host}: {source}")]
    EndpointName {
        host: String,
        #[source]
        source: Box<DialError>,
    },
    // An I2P leg could not reach its router's SAM bridge; `source` is what
    // the path to the bridge answered.
    #[error("{leg}: {}{}", crate::i2p::BRIDGE_UNREACHABLE, said(.source))]
    I2pBridgeUnreachable {
        leg: String,
        source: Option<Box<TunnelError>>,
    },
    // The router is still building the session's tunnels.
    #[error("{}{}", prefix(.leg), crate::i2p::SESSION_CREATING)]
    I2pSessionCreating { leg: Option<String> },
    // The bridge or the session on it failed, for this reason.
    #[error("{leg}: {}: {fault}", crate::i2p::SESSION_FAILED)]
    I2pSessionFailed {
        leg: String,
        fault: weaver_i2p_proto::session::Fault,
    },
    #[error("{leg}: {}: it is not up", crate::i2p::SESSION_FAILED)]
    I2pSessionNotUp { leg: String },
    #[error("{leg}: the I2P session was shut down")]
    I2pSessionShutDown { leg: String },
    // A session that failed is not asked for again yet; `last` is how it
    // failed.
    #[error("{}; the next attempt is in {seconds}s", last_said(.leg, .last))]
    I2pRetryLater {
        leg: String,
        last: Option<Box<TunnelError>>,
        seconds: u64,
    },
    #[error("an I2P leg carries no datagrams")]
    I2pNoDatagrams,
    // The built-in router or its leg could not serve the request.
    #[error("{0}")]
    I2pBuiltIn(crate::i2p::BuiltInFault),
    #[error("I2P tunnel {name} {value} is outside {min}..={max}")]
    I2pOption {
        name: &'static str,
        value: i32,
        min: i64,
        max: i64,
    },
    #[error("OS random source unavailable")]
    Random,
    #[error("all pool members are blocked")]
    PoolBlocked,
    #[error("SSH profile trust changed or is unavailable")]
    TrustUnavailable,
    #[error("could not persist SSH host-key trust")]
    TrustNotPersisted,
    #[error("starter source unavailable")]
    StarterSourceUnavailable,
    #[error("router listener unavailable")]
    RouterListenerUnavailable,
    #[error("{label} destination address is not allowed")]
    DestinationNotAllowed { label: String },
    #[error("port {0} is in use")]
    PortInUse(u16),
    // A dial beneath failed, and its holder keeps the failure as well.
    #[error("{0}")]
    DialShared(std::sync::Arc<DialError>),
    // A consumer above this crate refused or failed, in its own type.
    #[error("{0}")]
    Above(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl HopFault {
    // This failure as the engine's error.
    pub fn engine(self) -> TunnelError {
        TunnelError::Engine(EngineFault::Host(HostFault::new(self)))
    }
    // This failure as a setting the engine refuses.
    pub fn configuration(self) -> TunnelError {
        TunnelError::Configuration(ConfigFault::Host(HostFault::new(self)))
    }
    // Weaver's own failure inside `error`, when it carries one.
    pub fn of(error: &TunnelError) -> Option<&Self> {
        match error {
            TunnelError::Engine(EngineFault::Host(host))
            | TunnelError::Configuration(ConfigFault::Host(host)) => host.downcast_ref(),
            _ => None,
        }
    }
}

impl Replicate for HopFault {
    fn replicate(&self) -> Self {
        match self {
            Self::Said(said) => Self::Said(*said),
            Self::SocketSetup { source } => Self::SocketSetup {
                source: source.replicate(),
            },
            Self::ProxyUnreachable {
                protocol,
                target,
                reply,
            } => Self::ProxyUnreachable {
                protocol: *protocol,
                target: target.clone(),
                reply: *reply,
            },
            Self::HopBefore { target, reply } => Self::HopBefore {
                target: target.clone(),
                reply: *reply,
            },
            Self::Unanswered { target, proxy } => Self::Unanswered {
                target: target.clone(),
                proxy: *proxy,
            },
            Self::DestinationTimedOut(wait) => Self::DestinationTimedOut(*wait),
            Self::MayNotBlock => Self::MayNotBlock,
            Self::Rejected { target, status } => Self::Rejected {
                target: target.clone(),
                status: *status,
            },
            Self::DnsInvalid => Self::DnsInvalid,
            Self::DnsUnresolved => Self::DnsUnresolved,
            Self::DnsNotValidated => Self::DnsNotValidated,
            Self::NoDnsServers => Self::NoDnsServers,
            Self::CannotResolve(proxy) => Self::CannotResolve(*proxy),
            Self::CannotAccept(proxy) => Self::CannotAccept(*proxy),
            Self::CannotCarryDatagrams(proxy) => Self::CannotCarryDatagrams(*proxy),
            Self::Revoked => Self::Revoked,
            Self::TrustRejected => Self::TrustRejected,
            Self::BridgeCredentials => Self::BridgeCredentials,
            Self::BridgeBind => Self::BridgeBind,
            Self::BridgeConfigure => Self::BridgeConfigure,
            Self::BridgeAddress => Self::BridgeAddress,
            Self::Dial(source) => Self::Dial(Box::new(source.replicate())),
            Self::Io(source) => Self::Io(source.replicate()),
            Self::StageSaid(source) => Self::StageSaid(Box::new(source.replicate())),
            Self::EndpointHandedOn { host, hop } => Self::EndpointHandedOn {
                host: host.clone(),
                hop: hop.clone(),
            },
            Self::EndpointName { host, source } => Self::EndpointName {
                host: host.clone(),
                source: Box::new(source.replicate()),
            },
            Self::I2pBridgeUnreachable { leg, source } => Self::I2pBridgeUnreachable {
                leg: leg.clone(),
                source: source.clone(),
            },
            Self::I2pSessionCreating { leg } => Self::I2pSessionCreating { leg: leg.clone() },
            Self::I2pSessionFailed { leg, fault } => Self::I2pSessionFailed {
                leg: leg.clone(),
                fault: *fault,
            },
            Self::I2pSessionNotUp { leg } => Self::I2pSessionNotUp { leg: leg.clone() },
            Self::I2pSessionShutDown { leg } => Self::I2pSessionShutDown { leg: leg.clone() },
            Self::I2pRetryLater { leg, last, seconds } => Self::I2pRetryLater {
                leg: leg.clone(),
                last: last.clone(),
                seconds: *seconds,
            },
            Self::I2pNoDatagrams => Self::I2pNoDatagrams,
            Self::I2pBuiltIn(fault) => Self::I2pBuiltIn(*fault),
            Self::I2pOption {
                name,
                value,
                min,
                max,
            } => Self::I2pOption {
                name,
                value: *value,
                min: *min,
                max: *max,
            },
            Self::Random => Self::Random,
            Self::PoolBlocked => Self::PoolBlocked,
            Self::TrustUnavailable => Self::TrustUnavailable,
            Self::TrustNotPersisted => Self::TrustNotPersisted,
            Self::StarterSourceUnavailable => Self::StarterSourceUnavailable,
            Self::RouterListenerUnavailable => Self::RouterListenerUnavailable,
            Self::DestinationNotAllowed { label } => Self::DestinationNotAllowed {
                label: label.clone(),
            },
            Self::PortInUse(port) => Self::PortInUse(*port),
            Self::DialShared(source) => Self::DialShared(source.clone()),
            // The consumer's own type is known only to the consumer.
            Self::Above(source) => Self::Above(source.to_string().into()),
        }
    }
}

impl From<DialError> for HopFault {
    fn from(error: DialError) -> Self {
        Self::Dial(Box::new(error))
    }
}

impl From<std::io::Error> for HopFault {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

// `error` in Weaver's own words when it carries them, without the engine's
// prefix.
pub(crate) fn own_words(error: &TunnelError) -> String {
    match HopFault::of(error) {
        Some(own) => own.to_string(),
        None => error.to_string(),
    }
}

fn said(source: &Option<Box<TunnelError>>) -> String {
    source
        .as_deref()
        .map(|source| format!(": {}", own_words(source)))
        .unwrap_or_default()
}

fn prefix(leg: &Option<String>) -> String {
    leg.as_deref()
        .map(|leg| format!("{leg}: "))
        .unwrap_or_default()
}

fn last_said(leg: &str, last: &Option<Box<TunnelError>>) -> String {
    match last.as_deref() {
        Some(last) => own_words(last),
        None => format!("{leg}: {}", crate::i2p::SESSION_FAILED),
    }
}

// An engine failure that says `text` and carries nothing more, for a
// fixture that stands in for a hop.
#[cfg(any(test, feature = "test-support"))]
pub fn saying(text: impl Into<String>) -> TunnelError {
    HopFault::Above(text.into().into()).engine()
}
