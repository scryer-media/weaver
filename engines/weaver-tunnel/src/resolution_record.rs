// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How the names a test dial named were resolved.
//
// A test runs its dial inside a recording, and every lookup on that dial's
// path notes what it did into it: who was asked, what came back, whether
// the answer was held, and which address was connected. Only a recording
// collects notes. Every other dial runs outside one, so its notes go
// nowhere and it looks up nothing it would not have looked up anyway.
//
// The recording is a task-local of the test's own task. Lookups reach it
// from code with no handle to pass one along: a hop's naming, the shared
// caches, the DNS client, and the tunnel engines' callbacks. A lookup made
// in another task does not reach it; the paths a test dials make theirs in
// the task that dials.
use crate::{
    HopFault, TunnelError,
    dns::{DnsServer, Trust, WireKind},
    error::{ConnectCause, DialCause, Http3Cause, NameFault, WireGuardCause},
    pipe::{DialError, HostLookupFailed, ResolutionFailed, ResolveTimedOut},
};
use std::{
    collections::HashMap,
    future::Future,
    io,
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex},
};

#[cfg(test)]
#[path = "resolution_record_tests.rs"]
mod tests;

tokio::task_local! {
    static RECORDING: Arc<Recording>;
}

// Who resolved a name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ResolvedBy {
    // The name is an address; nothing was asked.
    Literal,
    // This machine's own DNS.
    Host,
    // DNS servers Weaver asked from the route's egress.
    Servers,
    // The proxy was handed the name and resolved it.
    Proxy,
    // DNS servers asked through the proxy.
    ProxyServers,
}

// Why a lookup found no address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LookupFailure {
    NoSuchName,
    NoAddress,
    TimedOut,
    // The server answered that it could not resolve the name.
    ServerFailure,
    // No server answered at all.
    NoReply,
    // The answer failed DNSSEC validation.
    Bogus,
    // The server returns no DNSSEC records, so nothing can be validated.
    DnssecUnavailable,
    // The TLS handshake or certificate check with the server failed.
    TlsFailed,
    Other,
}

impl LookupFailure {
    pub fn code(self) -> &'static str {
        match self {
            Self::NoSuchName => "NO_SUCH_NAME",
            Self::NoAddress => "NO_ADDRESS",
            Self::TimedOut => "TIMED_OUT",
            Self::ServerFailure => "SERVER_FAILURE",
            Self::NoReply => "NO_REPLY",
            Self::Bogus => "BOGUS",
            Self::DnssecUnavailable => "DNSSEC_UNAVAILABLE",
            Self::TlsFailed => "TLS_FAILED",
            Self::Other => "OTHER",
        }
    }
}

// A failed lookup, with what the resolver said.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LookupError {
    pub failure: LookupFailure,
    pub detail: String,
}

// How the answer from listed servers was judged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TrustOutcome {
    // Taken as the server sent it.
    AsSent,
    // Weaver checked its DNSSEC signatures and they held.
    Validated,
    // The zone is not signed, so there was nothing to check.
    Unsigned,
    // Refused, as its DNSSEC signatures failed Weaver's check.
    Bogus,
}

impl TrustOutcome {
    pub const ALL: [Self; 4] = [Self::AsSent, Self::Validated, Self::Unsigned, Self::Bogus];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::AsSent => "as_sent",
            Self::Validated => "validated",
            Self::Unsigned => "unsigned",
            Self::Bogus => "bogus",
        }
    }
}

// How the name a dial ended at was resolved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostResolution {
    pub host: String,
    pub by: ResolvedBy,
    // The proxy that resolved the name, or that the servers were asked
    // through.
    pub proxy: Option<u32>,
    // The DNS servers asked.
    pub servers: Vec<IpAddr>,
    // The wire of the server that answered, or when that is not known the
    // first listed server's. None when no servers were asked.
    pub wire: Option<WireKind>,
    // The listed server whose answer was used. None when no server
    // answered, or none was asked. When every server said the name has no
    // address, the first is named.
    pub answered_by: Option<IpAddr>,
    // How the servers' answer was judged. None when no servers were asked,
    // or when no answer came to judge, whatever the naming's trust.
    pub trust: Option<TrustOutcome>,
    // What the name resolved to; none when a proxy resolved it.
    pub addresses: Vec<IpAddr>,
    // Whether the answer was one Weaver held from an earlier lookup.
    pub cached: bool,
    // The address connected to, when Weaver knows it.
    pub connected: Option<IpAddr>,
    pub error: Option<LookupError>,
}

// The listed server an answer came from, and the wire it was asked over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Answerer {
    pub(crate) address: IpAddr,
    pub(crate) wire: WireKind,
}

impl Answerer {
    pub(crate) fn of(server: &DnsServer) -> Self {
        Self {
            address: server.address.ip(),
            wire: server.wire.kind(),
        }
    }
}

// Who a name is asked of.
#[derive(Clone, Debug)]
pub(crate) struct Asker {
    by: ResolvedBy,
    proxy: Option<u32>,
    servers: Vec<IpAddr>,
    wire: Option<WireKind>,
    // None when no servers are asked.
    trust: Option<Trust>,
}

impl Asker {
    fn asking(by: ResolvedBy, proxy: Option<u32>, servers: &[DnsServer], trust: Trust) -> Self {
        Self {
            by,
            proxy,
            servers: servers.iter().map(|server| server.address.ip()).collect(),
            wire: servers.first().map(|server| server.wire.kind()),
            trust: servers.first().map(|_| trust),
        }
    }
    pub(crate) fn host() -> Self {
        Self::asking(ResolvedBy::Host, None, &[], Trust::AsSent)
    }
    pub(crate) fn servers(servers: &[DnsServer], trust: Trust) -> Self {
        Self::asking(ResolvedBy::Servers, None, servers, trust)
    }
    pub(crate) fn proxy(proxy: u32) -> Self {
        Self::asking(ResolvedBy::Proxy, Some(proxy), &[], Trust::AsSent)
    }
    pub(crate) fn proxy_servers(proxy: u32, servers: &[DnsServer], trust: Trust) -> Self {
        Self::asking(ResolvedBy::ProxyServers, Some(proxy), servers, trust)
    }
}

// What was noted of one name. The first note of each kind stands: the
// innermost lookup notes its answer before the callers above it see one.
#[derive(Clone, Default)]
struct Entry {
    asker: Option<Asker>,
    cached: Option<bool>,
    answer: Option<Result<Vec<IpAddr>, LookupError>>,
    connected: Option<IpAddr>,
    // The server whose answer was used.
    from: Option<Answerer>,
    // How the servers' answer was judged, by the lookup that asked them.
    judged: Option<TrustOutcome>,
}

// A datagram socket a tunnel engine bound to reach its peer.
#[derive(Clone)]
struct Bound {
    peer: SocketAddr,
    // Whether the engine asked the tunnel beneath for the peer's address,
    // rather than this machine's DNS.
    carried: bool,
}

#[derive(Default)]
pub struct Recording {
    names: Mutex<HashMap<String, Entry>>,
    bound: Mutex<Vec<Bound>>,
}

impl Recording {
    // Runs `dial` with this recording collecting its notes.
    pub async fn scope<F: Future>(self: &Arc<Self>, dial: F) -> F::Output {
        RECORDING.scope(self.clone(), dial).await
    }

    // The recording this task's lookups note into, when there is one, for
    // a stage that dials in a task of its own to carry along.
    pub fn current() -> Option<Arc<Self>> {
        RECORDING.try_with(Arc::clone).ok()
    }

    // Takes `other`'s notes. A note this recording already holds stands.
    pub fn adopt(&self, other: &Self) {
        let names = std::mem::take(&mut *other.names.lock().expect("resolution recording"));
        let bound = std::mem::take(&mut *other.bound.lock().expect("resolution recording"));
        self.merge(names, bound);
    }

    // Takes a copy of `other`'s notes, which keeps them. A note this
    // recording already holds stands.
    fn copy(&self, other: &Self) {
        let names = other.names.lock().expect("resolution recording").clone();
        let bound = other.bound.lock().expect("resolution recording").clone();
        self.merge(names, bound);
    }

    fn merge(&self, taken: HashMap<String, Entry>, bound: Vec<Bound>) {
        let mut names = self.names.lock().expect("resolution recording");
        for (host, note) in taken {
            let entry = names.entry(host).or_default();
            if entry.asker.is_none() {
                entry.asker = note.asker;
            }
            entry.cached = entry.cached.or(note.cached);
            if entry.answer.is_none() {
                entry.answer = note.answer;
            }
            entry.connected = entry.connected.or(note.connected);
            entry.from = entry.from.or(note.from);
            entry.judged = entry.judged.or(note.judged);
        }
        drop(names);
        self.bound
            .lock()
            .expect("resolution recording")
            .extend(bound);
    }

    // How `host` was resolved for a dial to it at `port`, as far as the
    // notes tell. `failure` is how the dial failed, when it did, which
    // names a lookup no note recorded. `None` when nothing tells.
    pub fn finish(
        &self,
        host: &str,
        port: u16,
        failure: Option<&DialError>,
    ) -> Option<HostResolution> {
        let names = self.names.lock().expect("resolution recording");
        let bound = self.bound.lock().expect("resolution recording");
        let bare = host.trim_start_matches('[').trim_end_matches(']');
        if let Ok(ip) = bare.parse::<IpAddr>() {
            let connected = names
                .get(&key(bare))
                .and_then(|entry| entry.connected)
                .or_else(|| {
                    bound
                        .iter()
                        .rev()
                        .find(|bound| bound.peer == SocketAddr::new(ip, port))
                        .map(|bound| bound.peer.ip())
                });
            return Some(HostResolution {
                host: host.to_owned(),
                by: ResolvedBy::Literal,
                proxy: None,
                servers: Vec::new(),
                wire: None,
                answered_by: None,
                trust: None,
                addresses: vec![ip],
                cached: false,
                connected,
                error: None,
            });
        }
        let entry = names.get(&key(host));
        if let Some((entry, asker)) = entry.and_then(|entry| Some((entry, entry.asker.as_ref()?))) {
            let (addresses, error) = match (&entry.answer, asker.by) {
                (_, ResolvedBy::Proxy) => (Vec::new(), None),
                (Some(Ok(addresses)), _) => (addresses.clone(), None),
                (Some(Err(error)), _) => (Vec::new(), Some(error.clone())),
                // The dial gave up while the lookup was still out.
                (None, _) => (
                    Vec::new(),
                    Some(LookupError {
                        failure: LookupFailure::TimedOut,
                        detail: crate::pipe::ResolveTimedOut {
                            host: crate::i2p::shown(host),
                        }
                        .to_string(),
                    }),
                ),
            };
            let connected = entry.connected.or_else(|| {
                bound
                    .iter()
                    .rev()
                    .find(|bound| bound.peer.port() == port && addresses.contains(&bound.peer.ip()))
                    .map(|bound| bound.peer.ip())
            });
            return Some(HostResolution {
                host: host.to_owned(),
                by: asker.by,
                proxy: asker.proxy,
                servers: asker.servers.clone(),
                wire: entry.from.map(|from| from.wire).or(asker.wire),
                answered_by: entry.from.map(|from| from.address),
                trust: asker.trust.and(entry.judged),
                addresses,
                cached: entry.cached.unwrap_or(false),
                connected,
                error,
            });
        }
        // A WireGuard engine that is the first hop resolves its endpoint
        // with this machine's DNS itself, and binds a socket to the first
        // address it finds.
        if let Some(bound) = bound
            .iter()
            .rev()
            .find(|bound| !bound.carried && bound.peer.port() == port)
        {
            return Some(HostResolution {
                host: host.to_owned(),
                by: ResolvedBy::Host,
                proxy: None,
                servers: Vec::new(),
                wire: None,
                answered_by: None,
                trust: None,
                addresses: vec![bound.peer.ip()],
                cached: false,
                connected: Some(bound.peer.ip()),
                error: None,
            });
        }
        let error = endpoint_failure(failure?)?;
        Some(HostResolution {
            host: host.to_owned(),
            by: ResolvedBy::Host,
            proxy: None,
            servers: Vec::new(),
            wire: None,
            answered_by: None,
            trust: None,
            addresses: Vec::new(),
            cached: false,
            connected: None,
            error: Some(error),
        })
    }
}

// Why one lookup found no address, as the resolvers on its path said it,
// kept beside the error the lookup returns: a caller reads the failure as
// a value, never from the error's words. Its notes reach the recording the
// task runs in as well, when there is one, so a test dial records the same.
#[derive(Default)]
pub struct Explained(Arc<Recording>);

impl Explained {
    // Runs `lookup` noting into this. Whether it ends or is dropped, the
    // notes are then copied to the recording the task runs in, if any.
    pub async fn scope<F: Future>(&self, lookup: F) -> F::Output {
        let _hand_on = HandOn {
            from: &self.0,
            to: Recording::current(),
        };
        self.0.scope(lookup).await
    }

    // Why the lookup of `host` found no address. None when it found one,
    // when a proxy was handed the name, or when nothing asked for it. A
    // lookup still out when its caller gave up timed out.
    pub fn failure(&self, host: &str) -> Option<LookupFailure> {
        let names = self.0.names.lock().expect("resolution recording");
        let entry = names.get(&key(host))?;
        match &entry.answer {
            Some(Ok(_)) => None,
            Some(Err(error)) => Some(error.failure),
            None => entry
                .asker
                .as_ref()
                .filter(|asker| asker.by != ResolvedBy::Proxy)
                .map(|_| LookupFailure::TimedOut),
        }
    }
}

struct HandOn<'a> {
    from: &'a Recording,
    to: Option<Arc<Recording>>,
}

impl Drop for HandOn<'_> {
    fn drop(&mut self) {
        if let Some(to) = &self.to {
            to.copy(self.from);
        }
    }
}

// What a WireGuard engine's own failed lookup of its endpoint came to,
// when `error` is one, however deep a carrier put it.
fn endpoint_failure(error: &DialError) -> Option<LookupError> {
    fn within(error: &TunnelError) -> Option<LookupError> {
        match error {
            TunnelError::WireGuardConnect { cause, .. } => match cause {
                WireGuardCause::EndpointUnresolved(said) => Some(LookupError {
                    failure: said
                        .downcast_ref::<io::Error>()
                        .map_or(LookupFailure::Other, LookupCause::lookup_failure),
                    detail: said.to_string(),
                }),
                WireGuardCause::EndpointResolveTimedOut => Some(LookupError {
                    failure: LookupFailure::TimedOut,
                    detail: cause.to_string(),
                }),
                WireGuardCause::EndpointNoAddress => Some(LookupError {
                    failure: LookupFailure::NoAddress,
                    detail: cause.to_string(),
                }),
                WireGuardCause::Carrier(beneath)
                | WireGuardCause::EndpointUnresolvedBeneath(beneath) => within(beneath),
                WireGuardCause::NoHandshake { .. }
                | WireGuardCause::PeerSilent { .. }
                | WireGuardCause::StillComingUp
                | WireGuardCause::StackStopped
                | WireGuardCause::NoResolver
                | WireGuardCause::Bind(_)
                | WireGuardCause::BindAbandoned => None,
            },
            TunnelError::Connect {
                cause: ConnectCause::Beneath(beneath),
                ..
            } => within(beneath),
            _ => match HopFault::of(error)? {
                HopFault::Dial(beneath) => endpoint_failure(beneath),
                HopFault::DialShared(beneath) => endpoint_failure(beneath),
                _ => None,
            },
        }
    }
    match error {
        DialError::Hop { source, .. } | DialError::Fatal(source) => within(source),
        DialError::Destination(error)
        | DialError::Egress(error)
        | DialError::Refused(error)
        | DialError::Bind(error) => within(error.get_ref()?.downcast_ref()?),
        DialError::Skipped(_)
        | DialError::AtCapacity(_)
        | DialError::SessionBudget
        | DialError::I2p(_)
        | DialError::I2pNameOffI2p { .. }
        | DialError::NotAnI2pName { .. }
        | DialError::Timeout { .. } => None,
    }
}

// Why a lookup failed, read from the failure's own type.
pub(crate) trait LookupCause: std::fmt::Display {
    fn lookup_failure(&self) -> LookupFailure;
}

impl LookupCause for io::Error {
    fn lookup_failure(&self) -> LookupFailure {
        if let Some(inner) = self.get_ref() {
            if let Some(host) = inner.downcast_ref::<HostLookupFailed>() {
                return host.failure;
            }
            if inner.is::<ResolveTimedOut>() {
                return LookupFailure::TimedOut;
            }
            if inner.is::<ResolutionFailed>() {
                return LookupFailure::NoAddress;
            }
            if let Some(tunnel) = inner.downcast_ref::<TunnelError>() {
                return tunnel.lookup_failure();
            }
            if let Some(own) = inner.downcast_ref::<HopFault>() {
                return own.lookup_failure();
            }
        }
        match (self.raw_os_error(), self.kind()) {
            // Windows sockets' lookup errors, which have no kind.
            (Some(11001), _) => LookupFailure::NoSuchName,
            (Some(11004), _) => LookupFailure::NoAddress,
            (Some(11002 | 11003), _) => LookupFailure::ServerFailure,
            (_, io::ErrorKind::TimedOut) => LookupFailure::TimedOut,
            _ => LookupFailure::Other,
        }
    }
}

impl LookupCause for DialError {
    fn lookup_failure(&self) -> LookupFailure {
        match self {
            Self::Destination(error)
            | Self::Egress(error)
            | Self::Refused(error)
            | Self::Bind(error) => error.lookup_failure(),
            Self::Hop { source, .. } | Self::Fatal(source) => source.lookup_failure(),
            Self::Timeout { .. } => LookupFailure::TimedOut,
            Self::Skipped(_)
            | Self::AtCapacity(_)
            | Self::SessionBudget
            | Self::I2p(_)
            | Self::I2pNameOffI2p { .. }
            | Self::NotAnI2pName { .. } => LookupFailure::Other,
        }
    }
}

impl LookupCause for HopFault {
    fn lookup_failure(&self) -> LookupFailure {
        match self {
            Self::Dial(error) | Self::EndpointName { source: error, .. } => error.lookup_failure(),
            Self::DialShared(error) => error.lookup_failure(),
            Self::Io(error) => error.lookup_failure(),
            Self::DestinationTimedOut(_) | Self::Unanswered { .. } => LookupFailure::TimedOut,
            Self::Said(_)
            | Self::SocketSetup { .. }
            | Self::ProxyUnreachable { .. }
            | Self::HopBefore { .. }
            | Self::MayNotBlock
            | Self::Rejected { .. }
            | Self::DnsInvalid
            | Self::DnsUnresolved
            | Self::DnsNotValidated
            | Self::NoDnsServers
            | Self::CannotResolve(_)
            | Self::CannotAccept(_)
            | Self::CannotCarryDatagrams(_)
            | Self::Revoked
            | Self::TrustRejected
            | Self::BridgeCredentials
            | Self::BridgeBind
            | Self::BridgeConfigure
            | Self::BridgeAddress
            | Self::StageSaid(_)
            | Self::EndpointHandedOn { .. }
            | Self::I2pBridgeUnreachable { .. }
            | Self::I2pSessionCreating { .. }
            | Self::I2pSessionFailed { .. }
            | Self::I2pSessionNotUp { .. }
            | Self::I2pSessionShutDown { .. }
            | Self::I2pRetryLater { .. }
            | Self::I2pNoDatagrams
            | Self::I2pBuiltIn(_)
            | Self::I2pOption { .. }
            | Self::Random
            | Self::PoolBlocked
            | Self::TrustUnavailable
            | Self::TrustNotPersisted
            | Self::StarterSourceUnavailable
            | Self::RouterListenerUnavailable
            | Self::DestinationNotAllowed { .. }
            | Self::PortInUse(_)
            | Self::Above(_) => LookupFailure::Other,
        }
    }
}

impl LookupCause for TunnelError {
    fn lookup_failure(&self) -> LookupFailure {
        match self {
            Self::Dial { cause, .. } => dial_failure(*cause),
            Self::WireGuardConnect { cause, .. } => match cause {
                WireGuardCause::EndpointNoAddress => LookupFailure::NoAddress,
                WireGuardCause::EndpointResolveTimedOut => LookupFailure::TimedOut,
                WireGuardCause::EndpointUnresolved(said) => said
                    .downcast_ref::<io::Error>()
                    .map_or(LookupFailure::Other, LookupCause::lookup_failure),
                WireGuardCause::Carrier(beneath)
                | WireGuardCause::EndpointUnresolvedBeneath(beneath) => beneath.lookup_failure(),
                WireGuardCause::NoHandshake { .. }
                | WireGuardCause::PeerSilent { .. }
                | WireGuardCause::StillComingUp
                | WireGuardCause::StackStopped
                | WireGuardCause::NoResolver
                | WireGuardCause::Bind(_)
                | WireGuardCause::BindAbandoned => LookupFailure::Other,
            },
            Self::Connect { cause, .. } => match cause {
                ConnectCause::HandshakeTimedOut
                | ConnectCause::Io {
                    kind: io::ErrorKind::TimedOut,
                    ..
                } => LookupFailure::TimedOut,
                ConnectCause::Beneath(beneath) => beneath.lookup_failure(),
                ConnectCause::Io { .. } | ConnectCause::Session(_) => LookupFailure::Other,
            },
            Self::Http3Connect {
                cause:
                    Http3Cause::Deadline | Http3Cause::AttemptDeadline | Http3Cause::Initialization,
                ..
            } => LookupFailure::TimedOut,
            Self::Configuration(_)
            | Self::HostKeyMismatch { .. }
            | Self::Auth { .. }
            | Self::Http3Connect { .. }
            | Self::Http3Tls { .. }
            | Self::Http3ProxyStatus { .. }
            | Self::AtCapacity { .. }
            | Self::Engine(_)
            | Self::ExecRefused { .. }
            | Self::ForwardRefused { .. }
            | Self::ChannelClosed { .. }
            | Self::ConnectionLost { .. }
            | Self::RemoteExitStatus { .. }
            | Self::RemoteExitSignal { .. } => {
                HopFault::of(self).map_or(LookupFailure::Other, LookupCause::lookup_failure)
            }
        }
    }
}

// Why a lookup through a tunnel failed, by the dial's cause.
fn dial_failure(cause: DialCause) -> LookupFailure {
    match cause {
        DialCause::Name(NameFault::NoAddress) | DialCause::NoUsableAddress => {
            LookupFailure::NoAddress
        }
        DialCause::Name(NameFault::Unanswered | NameFault::SlotTimedOut)
        | DialCause::DestinationSilent
        | DialCause::ChannelSilent
        | DialCause::TunnelSilent
        | DialCause::ConnectSilent => LookupFailure::TimedOut,
        DialCause::Name(
            NameFault::Unknown
            | NameFault::ResolverStopped
            | NameFault::TooManyQueries
            | NameFault::Invalid
            | NameFault::TooLong,
        )
        | DialCause::ChannelRefused(_)
        | DialCause::Session(_)
        | DialCause::Unaddressable
        | DialCause::Unreachable
        | DialCause::NoSocket
        | DialCause::Refused => LookupFailure::Other,
    }
}

// The phrases this machine's resolver says each failure with, on each
// system. Matched without regard to case, in this order.
const NO_SUCH_NAME: [&str; 5] = [
    "not known",
    "no such host",
    "does not resolve",
    "nxdomain",
    "(os error 11001)",
];
const NO_ADDRESS: [&str; 8] = [
    "no address associated",
    "returned no address",
    "resolved to no address",
    "no usable address",
    "no address resolved",
    "could not resolve to any address",
    "nodata",
    "(os error 11004)",
];
const SERVER_FAILURE: [&str; 7] = [
    "temporary failure",
    "try again",
    "non-recoverable",
    "servfail",
    "refused",
    "(os error 11002)",
    "(os error 11003)",
];
const TIMED_OUT: [&str; 3] = ["timed out", "in time", "deadline exceeded"];

// Why the host's resolver failed, by what it said: `HostLookupFailed` asks
// once, and nothing else reads a failure's words.
pub(crate) fn host_said(text: &str) -> LookupFailure {
    let text = text.to_ascii_lowercase();
    let said = |phrases: &[&str]| phrases.iter().any(|phrase| text.contains(phrase));
    if said(&NO_SUCH_NAME) {
        LookupFailure::NoSuchName
    } else if said(&NO_ADDRESS) {
        LookupFailure::NoAddress
    } else if said(&SERVER_FAILURE) {
        LookupFailure::ServerFailure
    } else if said(&TIMED_OUT) {
        LookupFailure::TimedOut
    } else {
        LookupFailure::Other
    }
}

fn key(host: &str) -> String {
    host.trim_end_matches('.').to_ascii_lowercase()
}

// Notes into the recording, when there is one.
fn note(host: &str, write: impl FnOnce(&mut Entry)) {
    let _ = RECORDING.try_with(|recording| {
        let mut names = recording.names.lock().expect("resolution recording");
        write(names.entry(key(host)).or_default());
    });
}

// `host` is about to be asked of `asker`.
pub(crate) fn asking(host: &str, asker: impl FnOnce() -> Asker) {
    note(host, |entry| {
        if entry.asker.is_none() {
            entry.asker = Some(asker());
        }
    });
}

// Whether the answer for `host` was one held from before.
pub(crate) fn cached(host: &str, held: bool) {
    note(host, |entry| {
        entry.cached.get_or_insert(held);
    });
}

// The servers asked for `host` came to an answer judged `trust`, from
// `from` when a server answered.
pub(crate) fn answered(host: &str, from: Option<Answerer>, trust: TrustOutcome) {
    note(host, |entry| {
        entry.from = entry.from.or(from);
        entry.judged.get_or_insert(trust);
    });
}

pub(crate) fn found(host: &str, addresses: &[IpAddr]) {
    note(host, |entry| {
        entry.answer.get_or_insert_with(|| Ok(addresses.to_vec()));
    });
}

pub(crate) fn failed(host: &str, failure: LookupFailure, detail: impl FnOnce() -> String) {
    note(host, |entry| {
        entry.answer.get_or_insert_with(|| {
            Err(LookupError {
                failure,
                detail: detail(),
            })
        });
    });
}

// What a WireGuard tunnel's own resolver says for every answer without an
// address: the name does not exist, the server failed or refused, the name
// has no address of the families asked, or no server replied in time.
pub(crate) const TUNNEL_NO_ADDRESS_SAID: &str = "the tunnel's DNS servers gave no address; \
     the tunnel does not say whether the name does not exist, a server failed, or none replied";

// `host`'s lookup through a WireGuard tunnel's own resolver failed, saying
// `detail`.
pub(crate) fn tunnel_failed(host: &str, cause: DialCause) {
    // The tunnel's resolver cannot tell a missing name from a name with no
    // address of the family asked for.
    if cause == DialCause::Name(NameFault::Unknown) {
        return failed(host, LookupFailure::Other, || {
            TUNNEL_NO_ADDRESS_SAID.to_owned()
        });
    }
    failed(host, dial_failure(cause), || cause.to_string());
}

// `host`'s lookup failed, saying `error`.
pub(crate) fn failed_saying(host: &str, error: &dyn LookupCause) {
    note(host, |entry| {
        entry.answer.get_or_insert_with(|| {
            Err(LookupError {
                failure: error.lookup_failure(),
                detail: error.to_string(),
            })
        });
    });
}

// A dial to `host` connected to `ip`.
pub(crate) fn connected(host: &str, ip: IpAddr) {
    note(host, |entry| {
        entry.connected.get_or_insert(ip);
    });
}

// A tunnel engine bound a socket to reach `peer`.
pub(crate) fn bound(peer: SocketAddr, carried: bool) {
    let _ = RECORDING.try_with(|recording| {
        recording
            .bound
            .lock()
            .expect("resolution recording")
            .push(Bound { peer, carried });
    });
}
