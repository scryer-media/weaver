// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    time::Duration,
};

use crate::core::hash_id::Id20;
use anyhow::bail;
use futures::TryFutureExt;
use tokio::io::AsyncWriteExt;
use tracing::debug;

use crate::{
    Error, PeerConnectionOptions, Result,
    meter::Meter,
    mse::{self, Encryption, EncryptionPolicy},
    network::{SocketFactory, UtpSocket},
    peer_connection::with_timeout,
    peer_handle::{Network, PeerHandle},
    ssl::SslTorrent,
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite},
};

/// What a connection to a peer is made under once its stream is open.
#[derive(Clone, Copy)]
pub(crate) enum Guard<'a> {
    /// Message stream encryption, as the policy says.
    Mse(EncryptionPolicy),
    /// TLS under an SSL torrent's CA, with our identity under it.
    Tls(&'a SslTorrent),
}

mod dial;
mod kind;
pub(crate) use dial::PeerTransport;
pub(crate) use dial::Tally;
pub(crate) use dial::TcpWants;
pub(crate) use dial::UtpRebind;
use dial::{DialPlan, Fresh, Noting, TcpDialer, UtpDialer};
pub use kind::{ByKind, Capabilities, ConnectionKind, Names};

/// An open connection to a peer, as its transport hands it over, dialed or
/// accepted: the bytes each way, the peer at the remote end, what the
/// connection guarantees, and the thread the transport runs on when it has
/// one of its own. The writing half is `W`: the transport's own, then
/// whatever the connection's guard made of it.
pub(crate) struct Link<W = BoxAsyncWrite> {
    pub kind: ConnectionKind,
    /// The peer at the remote end: its address over TCP and uTP, and a peer
    /// of the session's peer book over a transport whose peers have none.
    /// Its address, when it has one, is `peer.addr()`.
    pub peer: PeerHandle,
    pub read: BoxAsyncReadVectored,
    pub write: W,
    /// The thread the transport runs on, when it has one of its own (a uTP
    /// stream's): the connection's task moves there.
    pub home: Option<tokio::runtime::Handle>,
    /// Its kind's, until a transport whose links differ fills its own.
    pub caps: Capabilities,
    /// Only data channels arrive already bound to a torrent and an offerer.
    pub rtc: Option<crate::rtc::Offer>,
}

impl Link {
    /// A link over `kind` to `peer`, with its kind's capabilities.
    pub fn new(
        kind: ConnectionKind,
        peer: impl Into<PeerHandle>,
        read: BoxAsyncReadVectored,
        write: BoxAsyncWrite,
        home: Option<tokio::runtime::Handle>,
    ) -> Self {
        Self {
            kind,
            peer: peer.into(),
            read,
            write,
            home,
            caps: *kind.capabilities(),
            rtc: None,
        }
    }
}

/// The transports an outgoing connection to a peer may go over, and what
/// its record knows of its uTP. Under [`DialOrder::TcpFirst`] the record's
/// knowledge changes nothing: every peer but a holepunched one is dialed
/// over TCP first, and uTP too when TCP has not connected within a second.
/// Under [`DialOrder::UtpFirst`] it picks the plan, as libtorrent's
/// `torrent_peer::supports_utp` and `confirmed_supports_utp` do.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transports {
    /// Either; the peer is assumed to support uTP (libtorrent
    /// `supports_utp`, true from the start).
    #[default]
    Any,
    /// Either; a uTP connect to the peer failed and none ever opened
    /// (`supports_utp` and `confirmed_supports_utp` false): uTP first dials
    /// it over TCP alone.
    UtpFailed,
    /// Either; a uTP connect to the peer opened before and it is not
    /// assumed to support uTP since (`confirmed_supports_utp` alone): uTP
    /// first dials it over uTP alone.
    UtpConfirmed,
    /// uTP alone: a holepunch opened the path to the peer, for UDP only
    /// (libtorrent `bt_peer_connection::on_holepunch` marks the peer
    /// `supports_utp`, and `torrent::connect_to_peer` then dials it through
    /// the uTP socket manager).
    Utp,
}

/// The order in which an outgoing connection to a peer tries TCP and uTP.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DialOrder {
    /// TCP first, and uTP once TCP has not connected within a second, or at
    /// once when it fails.
    #[default]
    TcpFirst,
    /// uTP first, and TCP once uTP fails, as libtorrent 2.0 dials; a peer
    /// whose uTP connect failed is dialed over TCP from then on.
    UtpFirst,
    /// uTP alone, never TCP.
    UtpOnly,
    /// TCP alone, never uTP.
    TcpOnly,
}

/// The order a torrent's outgoing connections dial in while it downloads,
/// and while it seeds: once it holds every piece it wants. A dial takes the
/// one for the torrent's state when it starts.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DialOrders {
    pub downloading: DialOrder,
    pub seeding: DialOrder,
}

impl DialOrders {
    /// `order` in both states.
    pub const fn both(order: DialOrder) -> Self {
        Self {
            downloading: order,
            seeding: order,
        }
    }

    /// The order a dial starting now takes, the torrent `seeding` or not.
    pub const fn pick(self, seeding: bool) -> DialOrder {
        if seeding {
            self.seeding
        } else {
            self.downloading
        }
    }
}

impl DialOrder {
    const fn code(self) -> u8 {
        match self {
            Self::TcpFirst => 0,
            Self::UtpFirst => 1,
            Self::UtpOnly => 2,
            Self::TcpOnly => 3,
        }
    }

    const fn of(code: u8) -> Self {
        match code {
            1 => Self::UtpFirst,
            2 => Self::UtpOnly,
            3 => Self::TcpOnly,
            _ => Self::TcpFirst,
        }
    }
}

/// What a dial learnt of the peer's uTP, for the peer's record: a uTP
/// attempt failed, or a uTP connection opened.
#[derive(Debug, Default)]
pub(crate) struct UtpSeen(AtomicU8);

impl UtpSeen {
    const FAILED: u8 = 1;
    const OPENED: u8 = 2;

    fn failed(&self) {
        let _ = self
            .0
            .compare_exchange(0, Self::FAILED, Ordering::Relaxed, Ordering::Relaxed);
    }

    fn opened(&self) {
        self.0.store(Self::OPENED, Ordering::Relaxed);
    }

    /// `Some(true)` once a uTP connection opened, `Some(false)` when a uTP
    /// attempt failed and none opened, `None` when uTP was not tried or
    /// was dropped unfinished.
    pub fn get(&self) -> Option<bool> {
        match self.0.load(Ordering::Relaxed) {
            Self::OPENED => Some(true),
            Self::FAILED => Some(false),
            _ => None,
        }
    }
}

pub struct ConnectionOptions {
    // TCP outgoing connections are enabled by default
    pub enable_tcp: bool,
    /// `None` uses an existing listening uTP socket. `Some(true)` also
    /// binds an outgoing socket through the session's factory when needed,
    /// and fails the session on a bind failure only when TCP is disabled;
    /// `Some(false)` disables outgoing uTP without changing its listener.
    pub enable_utp: Option<bool>,
    /// With `enable_utp` `Some(true)` and no listening uTP socket, the
    /// outgoing socket is bound by the first dial that goes over uTP, and
    /// not at all while no torrent's dial order lets one.
    pub utp_on_demand: bool,
    pub peer_opts: Option<PeerConnectionOptions>,
}

impl Default for ConnectionOptions {
    fn default() -> Self {
        Self {
            enable_tcp: true,
            enable_utp: None,
            utp_on_demand: false,
            peer_opts: None,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct StreamConnectorArgs {
    pub enable_tcp: bool,
    pub utp_socket: Option<UtpSocket>,
    pub utp_rebind: Option<UtpRebind>,
    pub ipv4_only: bool,
    pub socket_factory: Arc<dyn SocketFactory>,
    pub encryption: EncryptionPolicy,
    /// The session's I2P transport, when its route has an I2P endpoint.
    pub i2p: Option<Arc<crate::i2p::I2pTransport>>,
}

#[cfg(test)]
impl StreamConnectorArgs {
    /// A connector's arguments over `socket_factory`: TCP, no uTP, both
    /// families, no encryption.
    pub(crate) fn over(socket_factory: Arc<dyn SocketFactory>) -> Self {
        Self {
            enable_tcp: true,
            utp_socket: None,
            utp_rebind: None,
            ipv4_only: false,
            socket_factory,
            encryption: EncryptionPolicy::Disabled,
            i2p: None,
        }
    }
}

// Outgoing connection attempts over one transport and family, and how each
// ended: every attempt ends in exactly one of connected (`successes`),
// refused by the peer, timed out, unreachable (no route to the peer's
// network or host), or failed otherwise (`errors`), an attempt dropped
// because the other transport connected first among them.
gen_stats!(SingleStatAtomic SingleStatSnapshot, [
    attempts u64,
    successes u64,
    refused u64,
    timeouts u64,
    unreachable u64,
    errors u64
], []);

// How a failed attempt ended, as its error says.
pub(crate) enum Failure {
    Refused,
    TimedOut,
    Unreachable,
    Other,
}

// Whether `error` says no route reaches the peer's network or host:
// ENETUNREACH and EHOSTUNREACH, or WSAENETUNREACH (10051) and
// WSAEHOSTUNREACH (10065) on Windows, which the standard library maps to
// the same kinds.
fn is_unreachable(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::NetworkUnreachable | std::io::ErrorKind::HostUnreachable
    )
}

pub(crate) trait Failed {
    fn failure(&self) -> Failure;
}

impl Failed for std::io::Error {
    fn failure(&self) -> Failure {
        match self.kind() {
            std::io::ErrorKind::ConnectionRefused => Failure::Refused,
            std::io::ErrorKind::TimedOut => Failure::TimedOut,
            _ if is_unreachable(self) => Failure::Unreachable,
            _ => Failure::Other,
        }
    }
}

// An I2P open: the far side's silence is a timeout, a destination no one
// can reach is unreachable, and the leg's own failures are errors.
impl Failed for weaver_tunnel::pipe::DialError {
    fn failure(&self) -> Failure {
        use weaver_tunnel::i2p::session::{Fault, Unreached};
        use weaver_tunnel::pipe::DialError;
        match self {
            Self::I2p(fault) => match fault {
                Fault::Unreached(Unreached::NoReply | Unreached::Unanswered) => Failure::TimedOut,
                Fault::Unreached(
                    Unreached::NotFound
                    | Unreached::Refused(_)
                    | Unreached::Session
                    | Unreached::Recently(_),
                )
                | Fault::Name(_) => Failure::Unreachable,
                Fault::Unreached(Unreached::NoTunnels)
                | Fault::NotReady
                | Fault::NoSession(_)
                | Fault::Lost(_)
                | Fault::Busy(_)
                | Fault::Settings
                | Fault::Random
                | Fault::Unsupported(_)
                | Fault::DatagramTooLarge { .. }
                | Fault::Router(_) => Failure::Other,
            },
            DialError::Refused(_) => Failure::Refused,
            DialError::Timeout { .. } => Failure::TimedOut,
            DialError::Destination(_)
            | DialError::I2pNameOffI2p { .. }
            | DialError::NotAnI2pName { .. } => Failure::Unreachable,
            DialError::Skipped(_)
            | DialError::AtCapacity(_)
            | DialError::SessionBudget
            | DialError::Bind(_)
            | DialError::Egress(_)
            | DialError::Hop { .. }
            | DialError::Fatal(_) => Failure::Other,
        }
    }
}

impl Failed for weaver_utp::Error {
    fn failure(&self) -> Failure {
        match self {
            // A peer with no uTP listener answers the SYN with a reset.
            weaver_utp::Error::StResetReceived => Failure::Refused,
            weaver_utp::Error::ConnectTimedOut | weaver_utp::Error::TimedOut => Failure::TimedOut,
            // The SYN found no route out.
            weaver_utp::Error::ErrorSendingSyn(error) | weaver_utp::Error::Send(error) => {
                if is_unreachable(error) {
                    Failure::Unreachable
                } else {
                    Failure::Other
                }
            }
            weaver_utp::Error::SynCutShort
            | weaver_utp::Error::ConnectionIdsExhausted
            | weaver_utp::Error::TaskCancelled
            | weaver_utp::Error::Recv(_)
            | weaver_utp::Error::RemoteInactiveForTooLong
            | weaver_utp::Error::BugTooSmallBuffer { .. }
            | weaver_utp::Error::BugInBufferComputations { .. }
            | weaver_utp::Error::BugTruncateFront { .. }
            | weaver_utp::Error::BugAssemblerMissingSlot(_)
            | weaver_utp::Error::BugCantEnqueue
            | weaver_utp::Error::BugRecvInClosed
            | weaver_utp::Error::BugUnexpectedPacketInSynReceived
            | weaver_utp::Error::BugUnreachable
            | weaver_utp::Error::BugInvalidMessageExpectedStDataOrFin
            | weaver_utp::Error::BugOffsetBeyondBufferBounds
            | weaver_utp::Error::BugRequestedLengthExceedsBufferBounds
            | weaver_utp::Error::ZeroPayloadStData
            | weaver_utp::Error::SerializeTooSmallBuffer
            | weaver_utp::Error::ValidateLinkMtuExceedsU16
            | weaver_utp::Error::ValidateMtuTooLow { .. }
            | weaver_utp::Error::MaxRetransmissionsReached
            | weaver_utp::Error::MaxSynAckRetransmissionsReached
            | weaver_utp::Error::FinUnacknowledged
            | weaver_utp::Error::ConnectRefused
            | weaver_utp::Error::DispatcherDead
            | weaver_utp::Error::SocketClosed
            | weaver_utp::Error::SocketDied
            | weaver_utp::Error::WriteAfterShutdown
            | weaver_utp::Error::WriterDropped
            | weaver_utp::Error::BugEmptyPayload
            | weaver_utp::Error::ShutdownWithoutRuntime
            | weaver_utp::Error::ShutdownOwnerGone
            | weaver_utp::Error::Register(_) => Failure::Other,
        }
    }
}

gen_stats!(PerFamilyAtomic PerFamilySnapshot, [], [
    v4 SingleStatAtomic SingleStatSnapshot,
    v6 SingleStatAtomic SingleStatSnapshot
]);
// Outgoing handshakes: how many encrypted ones were tried, how many of
// those ended in a fully encrypted or header-only stream, how many failed,
// how many were dropped before they ended, and how many plaintext ones were
// sent. Every attempt has one of the four ends.
gen_stats!(EncryptionStatsAtomic EncryptionStatsSnapshot, [
    attempts u64,
    rc4 u64,
    header_only u64,
    failures u64,
    cancelled u64,
    plaintext u64
], []);

// An encrypted handshake under way: counted as cancelled if it is dropped
// before it ends, as when its torrent is paused or removed.
struct Unended<'a>(Option<&'a EncryptionStatsAtomic>);

impl Drop for Unended<'_> {
    fn drop(&mut self) {
        if let Some(stats) = self.0.take() {
            stats.cancelled(1);
        }
    }
}
/// Outgoing connections: attempts by kind and family, and handshakes. Only
/// a kind over IP has a family: a link of another kind counts in neither.
#[derive(Debug, Default)]
pub struct ConnectStatsAtomic {
    pub kinds: ByKind<PerFamilyAtomic>,
    pub encryption: EncryptionStatsAtomic,
}

impl ConnectStatsAtomic {
    pub fn snapshot(&self) -> ConnectStatsSnapshot {
        let mut kinds = ByKind::<PerFamilySnapshot>::default();
        for (kind, family) in self.kinds.iter() {
            kinds[kind] = family.snapshot();
        }
        ConnectStatsSnapshot {
            kinds,
            encryption: self.encryption.snapshot(),
        }
    }
}

/// [`ConnectStatsAtomic`] read at one moment. It serializes as each kind
/// under its key, then `encryption`, as when each kind had a field.
#[derive(Debug, Default)]
pub struct ConnectStatsSnapshot {
    pub kinds: ByKind<PerFamilySnapshot>,
    pub encryption: EncryptionStatsSnapshot,
}

impl serde::Serialize for ConnectStatsSnapshot {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let over_ip = || {
            self.kinds
                .iter()
                .filter(|(kind, _)| kind.capabilities().over_ip)
        };
        let mut out = serializer.serialize_struct("ConnectStatsSnapshot", over_ip().count() + 1)?;
        for (kind, family) in over_ip() {
            out.serialize_field(kind.names().key, family)?;
        }
        out.serialize_field("encryption", &self.encryption)?;
        out.end()
    }
}

#[derive(Debug)]
pub(crate) struct StreamConnector {
    tcp: TcpDialer,
    utp: UtpDialer,
    i2p: Option<Arc<crate::i2p::I2pTransport>>,
    stats: ConnectStatsAtomic,
    ipv4_only: bool,
    // The session's encryption, as `policy_code` writes it: a change of the
    // settings moves it while the session runs.
    encryption: AtomicU8,
    // The session's dial orders, downloading and seeding, as
    // `DialOrder::code` writes each: a change of the settings moves them for
    // the dials that start after.
    dial_order: AtomicU8,
    seeding_order: AtomicU8,
}

// An encryption policy as one byte, and back.
const fn policy_code(policy: EncryptionPolicy) -> u8 {
    match policy {
        EncryptionPolicy::Disabled => 0,
        EncryptionPolicy::Allow => 1,
        EncryptionPolicy::Require => 2,
        EncryptionPolicy::Prefer => 3,
    }
}

const fn policy_of(code: u8) -> EncryptionPolicy {
    match code {
        1 => EncryptionPolicy::Allow,
        2 => EncryptionPolicy::Require,
        3 => EncryptionPolicy::Prefer,
        _ => EncryptionPolicy::Disabled,
    }
}

impl StreamConnector {
    pub async fn new(config: StreamConnectorArgs) -> anyhow::Result<Self> {
        if !config.enable_tcp && config.utp_socket.is_none() && config.utp_rebind.is_none() {
            bail!(NoTransport)
        }

        Ok(Self {
            tcp: TcpDialer {
                enabled: config.enable_tcp,
                sockets: Arc::clone(&config.socket_factory),
            },
            utp: UtpDialer {
                socket: tokio::sync::OnceCell::new_with(config.utp_socket),
                rebind: config.utp_rebind,
                sockets: config.socket_factory,
            },
            i2p: config.i2p,
            stats: Default::default(),
            ipv4_only: config.ipv4_only,
            encryption: AtomicU8::new(policy_code(config.encryption)),
            dial_order: AtomicU8::new(DialOrder::TcpFirst.code()),
            seeding_order: AtomicU8::new(DialOrder::TcpFirst.code()),
        })
    }

    /// The orders the session's dials try TCP and uTP in now.
    pub fn dial_orders(&self) -> DialOrders {
        DialOrders {
            downloading: DialOrder::of(self.dial_order.load(Ordering::Relaxed)),
            seeding: DialOrder::of(self.seeding_order.load(Ordering::Relaxed)),
        }
    }

    /// Dial in `orders` from the next dial on: a dial under way keeps its
    /// plan.
    pub fn set_dial_orders(&self, orders: DialOrders) {
        self.dial_order
            .store(orders.downloading.code(), Ordering::Relaxed);
        self.seeding_order
            .store(orders.seeding.code(), Ordering::Relaxed);
    }

    /// The session's encryption, which a connection is made under unless
    /// its torrent names its own.
    pub fn encryption(&self) -> EncryptionPolicy {
        policy_of(self.encryption.load(Ordering::Relaxed))
    }

    /// Make every connection from here on under `policy`, and say so in
    /// every announce: a connection already made keeps what it negotiated.
    pub fn set_encryption(&self, policy: EncryptionPolicy) {
        self.encryption
            .store(policy_code(policy), Ordering::Relaxed);
    }

    /// Connect to a peer over `transports` and send it our BitTorrent
    /// `handshake`: inside TLS under [`Guard::Tls`], else inside the
    /// encrypted handshake when the [`Guard::Mse`] policy says so.
    /// Under [`EncryptionPolicy::Allow`] and [`EncryptionPolicy::Prefer`]
    /// `encrypt` says which, asked once the transport is open with whether a
    /// peer with no handshake completed is tried encrypted: not under Allow,
    /// and under Prefer (libtorrent `bt_peer_connection::on_connected`
    /// chooses there, so a peer we never reach is never asked). An encrypted
    /// handshake that fails ends the connection: the next one to the peer
    /// tries what `encrypt` says then. The returned halves carry the peer's
    /// reply, the meter counts every byte they move, the encryption handshake
    /// and ours included, and the [`Encryption`] says how the handshake went.
    /// The connection comes as the [`Link`] it is: with the peer it reaches
    /// and the thread its transport runs on when it has one of its own, a
    /// uTP stream's. `connect_timeout` and `handshake_timeout` are the
    /// session's; the kind dialled and the kind that connects stretch them
    /// as its [`Capabilities`] say.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn connect_link(
        &self,
        to: PeerHandle,
        transports: Transports,
        guard: Guard<'_>,
        info_hash: &Id20,
        handshake: &[u8],
        encrypt: impl FnOnce(bool, bool) -> bool,
        connect_timeout: Duration,
        handshake_timeout: Duration,
        wants: Option<&TcpWants>,
        seen: &UtpSeen,
        order: Option<DialOrder>,
        caller: weaver_tunnel::i2p::session::Caller,
    ) -> Result<(Link<mse::Outbound>, Meter, Encryption)> {
        // The attempts still running when the time runs out end as timed
        // out: the flag is set before the dial, and with it its attempts, is
        // dropped. TCP behind a failed uTP connect starts the time again.
        let expired = AtomicBool::new(false);
        let started = tokio::sync::Notify::new();
        let connect_timeout = dialled(to).capabilities().connect_timeout(connect_timeout);
        // An I2P stream carries the plain handshake in its first packet: an
        // I2P peer reads the handshake before it answers, and the stream is
        // already encrypted, so it takes no MSE. Under TLS the handshake
        // follows the TLS handshake.
        let first = match guard {
            Guard::Mse(_) if dialled(to) == ConnectionKind::I2p => {
                weaver_tunnel::i2p::session::FirstBytes::new(handshake)
            }
            _ => None,
        };
        let Link {
            kind,
            peer,
            read: r,
            write: w,
            home,
            caps,
            rtc,
        } = {
            let dial = self.dial_noting(
                to,
                transports,
                &expired,
                wants,
                seen,
                &started,
                order,
                caller,
                first.unwrap_or_default(),
            );
            tokio::pin!(dial);
            let deadline = tokio::time::sleep(connect_timeout);
            tokio::pin!(deadline);
            loop {
                tokio::select! {
                    biased;
                    dialed = &mut dial => break dialed?,
                    () = started.notified() => deadline
                        .as_mut()
                        .reset(tokio::time::Instant::now() + connect_timeout),
                    () = &mut deadline => {
                        expired.store(true, Ordering::Relaxed);
                        return Err(Error::ConnectTimeout(crate::ConnectStep::Connecting));
                    }
                }
            }
        };
        if kind == ConnectionKind::Utp {
            seen.opened();
        }
        let rw_timeout = caps.handshake_timeout(handshake_timeout);
        let (meter, r, mut w) = Meter::wrap(r, w);
        let sent_first = first.is_some() && kind == ConnectionKind::I2p;
        if sent_first {
            meter.count_sent(handshake.len());
        }
        let link = |read, write| Link {
            kind,
            peer,
            read,
            write,
            home,
            caps,
            rtc,
        };

        let policy = match guard {
            Guard::Mse(policy) => policy,
            Guard::Tls(ssl) => {
                // The TLS handshake is part of the connect (libtorrent
                // `ssl_stream::async_connect`).
                let (r, mut w) = tokio::time::timeout(rw_timeout, ssl.connect(r, w))
                    .await
                    .map_err(|_| Error::ConnectTimeout(crate::ConnectStep::TlsHandshake))
                    .and_then(|tls| tls.map_err(Error::TlsConnect))
                    .inspect_err(|e| debug!(?to, "TLS handshake failed: {e:#}"))?;
                with_timeout(
                    crate::IoStep::Writing,
                    rw_timeout,
                    w.write_all(handshake).map_err(Error::WriteHandshake),
                )
                .await?;
                return Ok((link(r, w.into()), meter, Encryption::None));
            }
        };

        let stats = &self.stats.encryption;
        // A link its transport already encrypts (a WebRTC data channel, an
        // I2P stream) takes no MSE over it, nor one whose open carried the
        // plain handshake.
        let encrypted = !caps.encrypted
            && !sent_first
            && match policy {
                EncryptionPolicy::Disabled => false,
                EncryptionPolicy::Allow => encrypt(false, caps.plain_first),
                EncryptionPolicy::Prefer => encrypt(!caps.plain_first, caps.plain_first),
                EncryptionPolicy::Require => true,
            };
        if !encrypted {
            stats.plaintext(1);
            if sent_first {
                return Ok((link(r, w.into()), meter, Encryption::None));
            }
            with_timeout(
                crate::IoStep::Writing,
                rw_timeout,
                w.write_all(handshake).map_err(Error::WriteHandshake),
            )
            .await?;
            return Ok((link(r, w.into()), meter, Encryption::None));
        }

        stats.attempts(1);
        let mut unended = Unended(Some(stats));
        let offer = mse::outgoing_offer(policy);
        let established = with_timeout(crate::IoStep::EncryptionHandshake, rw_timeout, async {
            Ok(mse::initiate(r, w, info_hash, offer, policy.prefers_rc4(), handshake).await?)
        })
        .await;
        unended.0 = None;
        let established = established.inspect_err(|e| {
            stats.failures(1);
            debug!(?to, "encrypted handshake failed: {e:#}");
        })?;
        let encryption = established.encryption;
        if encryption == Encryption::Rc4 {
            stats.rc4(1);
        } else {
            stats.header_only(1);
        }
        Ok((
            link(established.reader, established.writer),
            meter,
            encryption,
        ))
    }

    fn get_stat(&self, kind: ConnectionKind, is_v6: bool) -> &SingleStatAtomic {
        let stat = &self.stats.kinds[kind];
        if is_v6 { &stat.v6 } else { &stat.v4 }
    }

    pub fn stats(&self) -> &ConnectStatsAtomic {
        &self.stats
    }

    /// The outgoing uTP socket a dial bound after the session started.
    pub fn rebound_utp(&self) -> Option<&UtpSocket> {
        self.utp.rebound()
    }

    // Open a link to `to` over `transports`, the first step of
    // `connect_link`. An attempt dropped unfinished counts as timed out when
    // `expired` is set by then, and as failed otherwise. The torrent that
    // dials holds its TCP want in `wants`.
    #[cfg(test)]
    async fn dial(
        &self,
        to: PeerHandle,
        transports: Transports,
        expired: &AtomicBool,
        wants: Option<&TcpWants>,
    ) -> Result<Link> {
        let started = tokio::sync::Notify::new();
        self.dial_noting(
            to,
            transports,
            expired,
            wants,
            &UtpSeen::default(),
            &started,
            None,
            weaver_tunnel::i2p::session::Caller::SHARED,
            weaver_tunnel::i2p::session::FirstBytes::NONE,
        )
        .await
    }

    // `dial`, in `order` or else the session's dial order, for `caller`,
    // with a failed uTP attempt noted in `seen`, and `started` told as TCP
    // starts behind a failed uTP attempt. A peer with no address is opened
    // sending `first`.
    #[allow(clippy::too_many_arguments)]
    async fn dial_noting(
        &self,
        to: PeerHandle,
        transports: Transports,
        expired: &AtomicBool,
        wants: Option<&TcpWants>,
        seen: &UtpSeen,
        started: &tokio::sync::Notify,
        order: Option<DialOrder>,
        caller: weaver_tunnel::i2p::session::Caller,
        first: weaver_tunnel::i2p::session::FirstBytes<'_>,
    ) -> Result<Link> {
        let Some(addr) = to.dial_addr() else {
            return self
                .dial_hostless(to, transports, expired, caller, first)
                .await;
        };
        let addr = crate::network::canonical_socket_addr(addr);
        if addr.port() == 0 {
            return Err(Error::Anyhow(DialRefusal::PortZero { addr }.into()));
        }

        if self.ipv4_only && addr.is_ipv6() {
            return Err(Error::Anyhow(DialRefusal::Ipv6Off { addr }.into()));
        }

        let is_v6 = addr.is_ipv6();
        let to = PeerHandle::from(addr);
        let tally = |kind| Tally {
            stat: self.get_stat(kind, is_v6),
            expired,
            caller,
            first: weaver_tunnel::i2p::session::FirstBytes::NONE,
        };
        let utp = Noting {
            inner: &self.utp,
            seen,
        };
        let noted = |kind| match kind {
            ConnectionKind::Tcp => &self.tcp as &dyn PeerTransport,
            ConnectionKind::Utp => &utp,
            ConnectionKind::I2p | ConnectionKind::Rtc => &dial::Absent,
        };
        match plan_of(
            order.unwrap_or(self.dial_orders().downloading),
            transports,
            self.tcp.enabled,
        ) {
            Plan::TcpFirst => {
                dial::race(DialPlan::DEFAULT, noted, tally, to, transports, wants).await
            }
            Plan::UtpFirst => {
                let tcp = Fresh {
                    inner: &self.tcp,
                    started,
                };
                let dialers = |kind| match kind {
                    ConnectionKind::Tcp => &tcp as &dyn PeerTransport,
                    ConnectionKind::Utp => &utp,
                    ConnectionKind::I2p | ConnectionKind::Rtc => &dial::Absent,
                };
                dial::race(DialPlan::UTP_FIRST, dialers, tally, to, transports, wants).await
            }
            Plan::Tcp => dial::race(DialPlan::TCP, noted, tally, to, transports, wants).await,
            Plan::Utp => dial::race(DialPlan::UTP, noted, tally, to, transports, wants).await,
        }
    }

    // A dial to a peer with no address: over the one kind that reaches it,
    // when the session has a transport of that kind. It has no address
    // family, so it counts in none of the connect counts.
    async fn dial_hostless(
        &self,
        to: PeerHandle,
        transports: Transports,
        expired: &AtomicBool,
        caller: weaver_tunnel::i2p::session::Caller,
        first: weaver_tunnel::i2p::session::FirstBytes<'_>,
    ) -> Result<Link> {
        let uncounted = SingleStatAtomic::default();
        dial::race(
            DialPlan::only(dialled(to)),
            |kind| self.transport(kind),
            |_| Tally {
                stat: &uncounted,
                expired,
                caller,
                first,
            },
            to,
            transports,
            None,
        )
        .await
    }

    // The session's transport of `kind`; one it has none of reaches no one.
    fn transport(&self, kind: ConnectionKind) -> &dyn PeerTransport {
        match kind {
            ConnectionKind::Tcp => &self.tcp,
            ConnectionKind::Utp => &self.utp,
            ConnectionKind::I2p => match &self.i2p {
                Some(i2p) => &**i2p,
                None => &dial::Absent,
            },
            ConnectionKind::Rtc => &dial::Absent,
        }
    }

    /// The session's I2P transport, when its route has I2P.
    pub fn i2p(&self) -> Option<&Arc<crate::i2p::I2pTransport>> {
        self.i2p.as_ref()
    }
}

// The kind a dial to `to` starts on: TCP for a peer at an address, whose
// plan may go on to uTP, else the one kind that reaches its network.
const fn dialled(to: PeerHandle) -> ConnectionKind {
    match to.network() {
        Some(Network::I2p) => ConnectionKind::I2p,
        Some(Network::Rtc) => ConnectionKind::Rtc,
        Some(Network::Ip) | None => ConnectionKind::Tcp,
    }
}

// The plan a dial in `order` to a peer whose record says `transports` runs,
// TCP `enabled` or not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Plan {
    TcpFirst,
    UtpFirst,
    Tcp,
    Utp,
}

// libtorrent `torrent::connect_to_peer` (torrent.cpp:7691-7697) dials uTP
// when outgoing TCP is off, or the peer is assumed to support uTP or once
// connected over it, and TCP otherwise; only a peer still assumed to
// support it falls to TCP when the uTP connect fails
// (peer_connection.cpp:4204-4212).
const fn plan_of(order: DialOrder, transports: Transports, tcp: bool) -> Plan {
    match (order, transports) {
        (DialOrder::TcpFirst, _) => Plan::TcpFirst,
        (DialOrder::UtpOnly, _) => Plan::Utp,
        (DialOrder::TcpOnly, _) => Plan::Tcp,
        (DialOrder::UtpFirst, Transports::Any) => Plan::UtpFirst,
        (DialOrder::UtpFirst, Transports::UtpFailed) if tcp => Plan::Tcp,
        (DialOrder::UtpFirst, Transports::UtpFailed) => Plan::UtpFirst,
        (DialOrder::UtpFirst, Transports::UtpConfirmed | Transports::Utp) => Plan::Utp,
    }
}

#[cfg(test)]
mod mapped_endpoint_tests;

/// Neither transport to peers is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("no way to connect to peers, enable TCP or uTP")]
struct NoTransport;

/// Why an address is not dialled.
#[derive(Debug, thiserror::Error)]
enum DialRefusal {
    #[error("invalid peer address (port 0): {addr}")]
    PortZero { addr: SocketAddr },
    #[error("ipv6 disabled, skipping connection to {addr}")]
    Ipv6Off { addr: SocketAddr },
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

    use super::*;
    use crate::network::BoxFuture;
    use crate::peer_info_reader::tests::Dialed;

    // What tests ask of a connector beyond its one product path.
    impl StreamConnector {
        // Whether the outgoing uTP socket is bound.
        pub(crate) fn has_utp(&self) -> bool {
            self.utp.ready()
        }

        /// Connect to the peer at `addr` over `transports`, and send nothing.
        pub(crate) async fn connect(
            &self,
            addr: SocketAddr,
            transports: Transports,
        ) -> Result<(ConnectionKind, BoxAsyncReadVectored, BoxAsyncWrite)> {
            self.dial(
                crate::peer_handle::PeerHandle::from(addr),
                transports,
                &AtomicBool::new(false),
                None,
            )
            .await
            .map(|link| (link.kind, link.read, link.write))
        }

        /// [`StreamConnector::connect_link`], as the parts of the link.
        #[allow(clippy::too_many_arguments)]
        pub(crate) async fn connect_and_send_handshake(
            &self,
            addr: SocketAddr,
            transports: Transports,
            guard: Guard<'_>,
            info_hash: &Id20,
            handshake: &[u8],
            encrypt: impl FnOnce(bool, bool) -> bool,
            connect_timeout: Duration,
            rw_timeout: Duration,
        ) -> Result<(
            ConnectionKind,
            BoxAsyncReadVectored,
            mse::Outbound,
            Meter,
            Encryption,
        )> {
            self.connect_link(
                crate::peer_handle::PeerHandle::from(addr),
                transports,
                guard,
                info_hash,
                handshake,
                encrypt,
                connect_timeout,
                rw_timeout,
                None,
                &UtpSeen::default(),
                None,
                weaver_tunnel::i2p::session::Caller::SHARED,
            )
            .await
            .map(|(link, meter, encryption)| (link.kind, link.read, link.write, meter, encryption))
        }
    }

    async fn loopback_utp() -> UtpSocket {
        crate::listen::bind_utp(
            crate::test_support::socket_factory().as_ref(),
            (Ipv4Addr::LOCALHOST, 0).into(),
            Default::default(),
            crate::udp_options::STREAM_WINDOW,
            None,
        )
        .await
        .unwrap()
    }

    /// A connector that may use TCP, and uTP when `utp` holds.
    async fn connector(utp: bool) -> StreamConnector {
        let sockets = crate::test_support::socket_factory();
        let utp_socket = match utp {
            true => Some(
                crate::listen::bind_utp(
                    sockets.as_ref(),
                    (Ipv4Addr::LOCALHOST, 0).into(),
                    Default::default(),
                    crate::udp_options::STREAM_WINDOW,
                    None,
                )
                .await
                .unwrap(),
            ),
            false => None,
        };
        StreamConnector::new(StreamConnectorArgs {
            enable_tcp: true,
            utp_socket,
            utp_rebind: None,
            ipv4_only: false,
            socket_factory: sockets,
            encryption: EncryptionPolicy::Disabled,
            i2p: None,
        })
        .await
        .unwrap()
    }

    fn tcp_attempts(connector: &StreamConnector) -> u64 {
        connector.stats().kinds[crate::ConnectionKind::Tcp]
            .snapshot()
            .v4
            .attempts
    }

    /// The kernel's sockets on a route that says whether a TCP peer finds a
    /// socket free.
    struct Room {
        sockets: Arc<dyn SocketFactory>,
        tcp: bool,
    }

    impl SocketFactory for Room {
        fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
            self.sockets.i2p()
        }

        fn tcp_room(&self) -> crate::network::TcpRoom {
            if self.tcp {
                crate::network::TcpRoom::Free
            } else {
                crate::network::TcpRoom::Full
            }
        }

        fn connect_tcp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
            self.sockets.connect_tcp(addr)
        }

        fn listen_tcp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<Box<dyn crate::network::StreamListener>>> {
            self.sockets.listen_tcp(addr)
        }

        fn bind_udp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<Arc<dyn crate::network::DatagramSocket>>> {
            self.sockets.bind_udp(addr)
        }

        fn bind_utp<'a>(
            &'a self,
            addr: SocketAddr,
            receive_buffer: usize,
        ) -> BoxFuture<'a, std::io::Result<Arc<dyn crate::network::DatagramSocket>>> {
            self.sockets.bind_utp(addr, receive_buffer)
        }
    }

    /// A connector that may use TCP and uTP, on a route with a TCP socket
    /// free when `tcp` holds.
    async fn connector_with_room(tcp: bool) -> StreamConnector {
        let sockets: Arc<dyn SocketFactory> = Arc::new(Room {
            sockets: crate::test_support::socket_factory(),
            tcp,
        });
        let utp_socket = crate::listen::bind_utp(
            sockets.as_ref(),
            (Ipv4Addr::LOCALHOST, 0).into(),
            Default::default(),
            crate::udp_options::STREAM_WINDOW,
            None,
        )
        .await
        .unwrap();
        StreamConnector::new(StreamConnectorArgs {
            enable_tcp: true,
            utp_socket: Some(utp_socket),
            utp_rebind: None,
            ipv4_only: false,
            socket_factory: sockets,
            encryption: EncryptionPolicy::Disabled,
            i2p: None,
        })
        .await
        .unwrap()
    }

    // A route whose TCP peer share is full sends a peer that may use either
    // transport straight to uTP, with no TCP attempt and no wait for one.
    #[tokio::test]
    async fn a_dial_with_no_tcp_socket_free_goes_straight_to_utp() {
        let connector = connector_with_room(false).await;
        let theirs = loopback_utp().await;
        let (accepted, connected) = tokio::join!(
            theirs.accept(),
            connector.connect(theirs.bind_addr(), Transports::Any)
        );
        accepted.unwrap();
        let (kind, _r, _w) = connected.unwrap();
        assert!(matches!(kind, ConnectionKind::Utp));
        assert_eq!(tcp_attempts(&connector), 0);
    }

    /// The kernel's sockets on a route whose first uTP bind fails, as one
    /// does on a tunnel whose sockets are all held.
    struct FirstBindFails {
        sockets: Arc<dyn SocketFactory>,
        binds: std::sync::atomic::AtomicUsize,
        room: std::sync::atomic::AtomicBool,
    }

    impl SocketFactory for FirstBindFails {
        fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
            self.sockets.i2p()
        }

        fn datagram_room(&self) -> bool {
            self.room.load(Ordering::Relaxed)
        }

        fn connect_tcp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
            self.sockets.connect_tcp(addr)
        }

        fn listen_tcp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<Box<dyn crate::network::StreamListener>>> {
            self.sockets.listen_tcp(addr)
        }

        fn bind_udp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<Arc<dyn crate::network::DatagramSocket>>> {
            self.sockets.bind_udp(addr)
        }

        fn bind_utp<'a>(
            &'a self,
            addr: SocketAddr,
            receive_buffer: usize,
        ) -> BoxFuture<'a, std::io::Result<Arc<dyn crate::network::DatagramSocket>>> {
            if self.binds.fetch_add(1, Ordering::Relaxed) == 0 {
                return Box::pin(async { Err(std::io::Error::other("no socket free")) });
            }
            self.sockets.bind_utp(addr, receive_buffer)
        }
    }

    // An outgoing uTP socket whose bind failed is bound again by the next
    // dial that wants uTP, and kept for every dial after it.
    #[tokio::test]
    async fn a_failed_utp_bind_is_retried_by_the_next_dial_that_wants_utp() {
        let factory = Arc::new(FirstBindFails {
            sockets: crate::test_support::socket_factory(),
            binds: Default::default(),
            room: true.into(),
        });
        let connector = StreamConnector::new(StreamConnectorArgs {
            utp_rebind: Some(UtpRebind {
                address: (Ipv4Addr::LOCALHOST, 0).into(),
                opts: Default::default(),
                receive_buffer: crate::udp_options::STREAM_WINDOW,
                connection_slots: Arc::new(crate::connection_slots::ConnectionSlots::new(
                    8,
                    0,
                    std::num::NonZeroU32::new(10).unwrap(),
                )),
            }),
            ..StreamConnectorArgs::over(factory.clone())
        })
        .await
        .unwrap();
        let theirs = loopback_utp().await;
        let first = connector.connect(theirs.bind_addr(), Transports::Utp).await;
        assert!(matches!(first, Err(Error::ConnectDisabled)));
        assert!(connector.rebound_utp().is_none());
        for _ in 0..2 {
            let (accepted, connected) = tokio::join!(
                theirs.accept(),
                connector.connect(theirs.bind_addr(), Transports::Utp)
            );
            accepted.unwrap();
            assert!(matches!(connected.unwrap().0, ConnectionKind::Utp));
        }
        assert_eq!(factory.binds.load(Ordering::Relaxed), 2);
        assert!(connector.rebound_utp().is_some());
    }

    // A failed uTP bind is tried again only while the route has a datagram
    // socket free, and the connector reports uTP only once it is bound.
    #[tokio::test]
    async fn a_failed_utp_bind_waits_for_a_datagram_socket_free() {
        let factory = Arc::new(FirstBindFails {
            sockets: crate::test_support::socket_factory(),
            binds: Default::default(),
            room: false.into(),
        });
        let connector = StreamConnector::new(StreamConnectorArgs {
            utp_rebind: Some(UtpRebind {
                address: (Ipv4Addr::LOCALHOST, 0).into(),
                opts: Default::default(),
                receive_buffer: crate::udp_options::STREAM_WINDOW,
                connection_slots: Arc::new(crate::connection_slots::ConnectionSlots::new(
                    8,
                    0,
                    std::num::NonZeroU32::new(10).unwrap(),
                )),
            }),
            ..StreamConnectorArgs::over(factory.clone())
        })
        .await
        .unwrap();
        let theirs = loopback_utp().await;
        for _ in 0..2 {
            let refused = connector.connect(theirs.bind_addr(), Transports::Utp).await;
            assert!(matches!(refused, Err(Error::ConnectDisabled)));
        }
        assert_eq!(factory.binds.load(Ordering::Relaxed), 0);
        assert!(!connector.has_utp());

        factory.room.store(true, Ordering::Relaxed);
        // The first bind with room fails as the session's did; the next binds.
        let first = connector.connect(theirs.bind_addr(), Transports::Utp).await;
        assert!(matches!(first, Err(Error::ConnectDisabled)));
        assert!(!connector.has_utp());
        let (accepted, connected) = tokio::join!(
            theirs.accept(),
            connector.connect(theirs.bind_addr(), Transports::Utp)
        );
        accepted.unwrap();
        assert!(matches!(connected.unwrap().0, ConnectionKind::Utp));
        assert!(connector.has_utp());
        assert_eq!(factory.binds.load(Ordering::Relaxed), 2);
    }

    /// The kernel's sockets on a route with a TCP socket free whose every
    /// TCP connect fails the moment it is made.
    struct RefusesTcp(Arc<dyn SocketFactory>);

    impl SocketFactory for RefusesTcp {
        fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
            self.0.i2p()
        }

        fn connect_tcp<'a>(
            &'a self,
            _: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
            Box::pin(async { Err(std::io::ErrorKind::ConnectionRefused.into()) })
        }

        fn listen_tcp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<Box<dyn crate::network::StreamListener>>> {
            self.0.listen_tcp(addr)
        }

        fn bind_udp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<Arc<dyn crate::network::DatagramSocket>>> {
            self.0.bind_udp(addr)
        }

        fn bind_utp<'a>(
            &'a self,
            addr: SocketAddr,
            receive_buffer: usize,
        ) -> BoxFuture<'a, std::io::Result<Arc<dyn crate::network::DatagramSocket>>> {
            self.0.bind_utp(addr, receive_buffer)
        }
    }

    // A TCP connect that fails as soon as it is made starts uTP at once,
    // in the same poll, with no wait for TCP's second.
    #[tokio::test]
    async fn a_tcp_connect_failing_on_its_first_poll_starts_utp_at_once() {
        let sockets: Arc<dyn SocketFactory> =
            Arc::new(RefusesTcp(crate::test_support::socket_factory()));
        let utp_socket = crate::listen::bind_utp(
            sockets.as_ref(),
            (Ipv4Addr::LOCALHOST, 0).into(),
            Default::default(),
            crate::udp_options::STREAM_WINDOW,
            None,
        )
        .await
        .unwrap();
        let connector = StreamConnector::new(StreamConnectorArgs {
            utp_socket: Some(utp_socket),
            ..StreamConnectorArgs::over(sockets)
        })
        .await
        .unwrap();
        let theirs = loopback_utp().await;
        let connect = connector.connect(theirs.bind_addr(), Transports::Any);
        tokio::pin!(connect);
        assert!(futures::poll!(connect.as_mut()).is_pending());
        assert_eq!(tcp_attempts(&connector), 1);
        assert_eq!(
            connector.stats().kinds[crate::ConnectionKind::Utp]
                .snapshot()
                .v4
                .attempts,
            1
        );
        let (accepted, connected) = tokio::join!(theirs.accept(), connect);
        accepted.unwrap();
        assert!(matches!(connected.unwrap().0, ConnectionKind::Utp));
    }

    // Under the share, the same dial tries TCP first.
    #[tokio::test]
    async fn a_dial_with_a_tcp_socket_free_tries_tcp_first() {
        let connector = connector_with_room(true).await;
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let (kind, _r, _w) = connector
            .connect(listener.local_addr().unwrap(), Transports::Any)
            .await
            .unwrap();
        assert!(matches!(kind, ConnectionKind::Tcp));
        assert_eq!(tcp_attempts(&connector), 1);
    }

    // libtorrent `bt_peer_connection::on_holepunch`, `connect`, and
    // `torrent::connect_to_peer`: a peer a holepunch introduced is dialed
    // through the uTP socket alone, with no TCP attempt before it.
    #[tokio::test]
    async fn a_utp_only_connection_dials_utp_and_never_tcp() {
        let connector = connector(true).await;
        let theirs = loopback_utp().await;
        let (accepted, connected) = tokio::join!(
            theirs.accept(),
            connector.connect(theirs.bind_addr(), Transports::Utp)
        );
        accepted.unwrap();
        let (kind, _r, _w) = connected.unwrap();
        assert!(matches!(kind, ConnectionKind::Utp));
        assert_eq!(tcp_attempts(&connector), 0);
        assert_eq!(
            connector.stats().kinds[crate::ConnectionKind::Utp]
                .snapshot()
                .v4
                .successes,
            1
        );
    }

    // Without uTP there is no way to a peer that may be reached over uTP
    // alone: nothing is dialed.
    #[tokio::test]
    async fn a_utp_only_connection_without_utp_dials_nothing() {
        let connector = connector(false).await;
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let res = connector
            .connect(listener.local_addr().unwrap(), Transports::Utp)
            .await;
        assert!(matches!(res, Err(Error::ConnectDisabled)));
        assert_eq!(tcp_attempts(&connector), 0);
    }

    // The plan each order gives each record of a peer: TCP first ignores
    // the record, as today; uTP first follows libtorrent's
    // `torrent::connect_to_peer` (torrent.cpp:7691-7697).
    #[test]
    fn each_order_picks_the_plan_libtorrent_would() {
        use DialOrder::*;
        use Transports::*;
        for transports in [Any, UtpFailed, UtpConfirmed, Utp] {
            for tcp in [true, false] {
                assert_eq!(plan_of(TcpFirst, transports, tcp), Plan::TcpFirst);
            }
        }
        assert_eq!(plan_of(UtpFirst, Any, true), Plan::UtpFirst);
        assert_eq!(plan_of(UtpFirst, UtpFailed, true), Plan::Tcp);
        assert_eq!(plan_of(UtpFirst, UtpConfirmed, true), Plan::Utp);
        assert_eq!(plan_of(UtpFirst, Utp, true), Plan::Utp);
        // Outgoing TCP off: uTP whatever the record says.
        assert_eq!(plan_of(UtpFirst, Any, false), Plan::UtpFirst);
        assert_eq!(plan_of(UtpFirst, UtpFailed, false), Plan::UtpFirst);
        assert_eq!(plan_of(UtpFirst, UtpConfirmed, false), Plan::Utp);
        // uTP only: uTP alone, whatever the record says.
        for transports in [Any, UtpFailed, UtpConfirmed, Utp] {
            for tcp in [true, false] {
                assert_eq!(plan_of(UtpOnly, transports, tcp), Plan::Utp);
                // TCP only: TCP alone, whatever the record says.
                assert_eq!(plan_of(TcpOnly, transports, tcp), Plan::Tcp);
            }
        }
    }

    /// The kernel's sockets, each TCP connect told to the test as it is
    /// made and held until the test lets it through.
    struct Watched {
        sockets: Arc<dyn SocketFactory>,
        tcp: tokio::sync::mpsc::UnboundedSender<SocketAddr>,
        through: Arc<tokio::sync::Semaphore>,
    }

    impl SocketFactory for Watched {
        fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
            self.sockets.i2p()
        }

        fn connect_tcp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
            Box::pin(async move {
                self.tcp.send(addr).unwrap();
                self.through.acquire().await.unwrap().forget();
                self.sockets.connect_tcp(addr).await
            })
        }

        fn listen_tcp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<Box<dyn crate::network::StreamListener>>> {
            self.sockets.listen_tcp(addr)
        }

        fn bind_udp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<Arc<dyn crate::network::DatagramSocket>>> {
            self.sockets.bind_udp(addr)
        }

        fn bind_utp<'a>(
            &'a self,
            addr: SocketAddr,
            receive_buffer: usize,
        ) -> BoxFuture<'a, std::io::Result<Arc<dyn crate::network::DatagramSocket>>> {
            self.sockets.bind_utp(addr, receive_buffer)
        }
    }

    /// A connector dialing in `order`, TCP on when `tcp`, over a watched
    /// route, whose uTP connect gives up after one SYN unanswered for a
    /// moment; the TCP connects it makes, and the gate that lets them
    /// through.
    async fn watched(
        order: DialOrder,
        tcp: bool,
    ) -> (
        StreamConnector,
        tokio::sync::mpsc::UnboundedReceiver<SocketAddr>,
        Arc<tokio::sync::Semaphore>,
    ) {
        watched_within(order, tcp, Duration::from_millis(50)).await
    }

    /// [`watched`], its uTP connect giving up after one SYN unanswered for
    /// `connect_timeout`.
    async fn watched_within(
        order: DialOrder,
        tcp: bool,
        connect_timeout: Duration,
    ) -> (
        StreamConnector,
        tokio::sync::mpsc::UnboundedReceiver<SocketAddr>,
        Arc<tokio::sync::Semaphore>,
    ) {
        let (tx, made) = tokio::sync::mpsc::unbounded_channel();
        let through = Arc::new(tokio::sync::Semaphore::new(0));
        let sockets: Arc<dyn SocketFactory> = Arc::new(Watched {
            sockets: crate::test_support::socket_factory(),
            tcp: tx,
            through: through.clone(),
        });
        let opts = weaver_utp::SocketOpts {
            syn_resends: std::num::NonZeroUsize::new(1),
            connect_timeout: Some(connect_timeout),
            ..Default::default()
        };
        let utp_socket = crate::listen::bind_utp(
            sockets.as_ref(),
            (Ipv4Addr::LOCALHOST, 0).into(),
            opts,
            crate::udp_options::STREAM_WINDOW,
            None,
        )
        .await
        .unwrap();
        let connector = StreamConnector::new(StreamConnectorArgs {
            enable_tcp: tcp,
            utp_socket: Some(utp_socket),
            ..StreamConnectorArgs::over(sockets)
        })
        .await
        .unwrap();
        connector.set_dial_orders(DialOrders::both(order));
        (connector, made, through)
    }

    /// A peer on loopback that listens for TCP, and for uTP on the same
    /// port when `utp` holds.
    async fn peer(utp: bool) -> (tokio::net::TcpListener, Option<UtpSocket>) {
        loop {
            let theirs = loopback_utp().await;
            let port = theirs.bind_addr().port();
            // The port is free for UDP; another test may hold it for TCP.
            if let Ok(listener) = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await {
                return (listener, utp.then_some(theirs));
            }
        }
    }

    fn utp_stat(connector: &StreamConnector) -> SingleStatSnapshot {
        connector.stats().kinds[crate::ConnectionKind::Utp]
            .snapshot()
            .v4
    }

    // uTP first, to a peer that takes both: its uTP socket takes the SYN
    // and the connection, and its TCP listener sees no connect at all. The
    // connect waits as long as the peer takes to answer: a slow runner
    // never turns it into a TCP dial.
    #[tokio::test]
    async fn utp_first_reaches_a_peer_over_utp_and_never_dials_tcp() {
        let (connector, mut made, _through) =
            watched_within(DialOrder::UtpFirst, true, Duration::from_secs(24 * 3600)).await;
        let (listener, theirs) = peer(true).await;
        let theirs = theirs.unwrap();
        let addr = listener.local_addr().unwrap();
        let (seen, expired, started) = (
            UtpSeen::default(),
            AtomicBool::new(false),
            tokio::sync::Notify::new(),
        );
        let (accepted, connected) = tokio::join!(
            theirs.accept(),
            connector.dial_noting(
                crate::peer_handle::PeerHandle::from(addr),
                Transports::Any,
                &expired,
                None,
                &seen,
                &started,
                None,
                weaver_tunnel::i2p::session::Caller::SHARED,
                weaver_tunnel::i2p::session::FirstBytes::NONE,
            )
        );
        assert_eq!(seen.get(), None);
        accepted.unwrap();
        assert_eq!(connected.unwrap().kind, ConnectionKind::Utp);
        assert!(made.try_recv().is_err());
        assert!(futures::poll!(std::pin::pin!(listener.accept())).is_pending());
        assert_eq!(tcp_attempts(&connector), 0);
        assert_eq!(
            (
                utp_stat(&connector).attempts,
                utp_stat(&connector).successes
            ),
            (1, 1)
        );
    }

    // uTP first, to a peer that listens for TCP alone: the uTP connect
    // fails first, and only then is TCP dialed, which the peer takes. The
    // failure is noted for the peer's record, and the next dial to the
    // peer, its record saying so, goes straight to TCP.
    #[tokio::test]
    async fn utp_first_dials_tcp_after_the_utp_connect_fails_and_then_tcp_alone() {
        let (connector, mut made, through) = watched(DialOrder::UtpFirst, true).await;
        let (listener, _) = peer(false).await;
        let addr = listener.local_addr().unwrap();
        let (seen, expired, started) = (
            UtpSeen::default(),
            AtomicBool::new(false),
            tokio::sync::Notify::new(),
        );
        let dial = connector.dial_noting(
            crate::peer_handle::PeerHandle::from(addr),
            Transports::Any,
            &expired,
            None,
            &seen,
            &started,
            None,
            weaver_tunnel::i2p::session::Caller::SHARED,
            weaver_tunnel::i2p::session::FirstBytes::NONE,
        );
        tokio::pin!(dial);
        let dialed = tokio::select! {
            dialed = made.recv() => dialed.unwrap(),
            ended = &mut dial => panic!("the dial ended first: {:?}", ended.map(|l| l.kind)),
        };
        assert_eq!(dialed, addr);
        // TCP was dialed only once uTP's one attempt had failed.
        let utp = utp_stat(&connector);
        assert_eq!((utp.attempts, utp.successes), (1, 0));
        assert_eq!(utp.refused + utp.timeouts + utp.errors, 1);
        assert_eq!(seen.get(), Some(false));
        through.add_permits(1);
        let (accepted, connected) = tokio::join!(listener.accept(), dial);
        accepted.unwrap();
        assert_eq!(connected.unwrap().kind, ConnectionKind::Tcp);

        // The record now says uTP failed: TCP at once, no uTP attempt.
        through.add_permits(1);
        let (accepted, connected) = tokio::join!(
            listener.accept(),
            connector.connect(addr, Transports::UtpFailed)
        );
        accepted.unwrap();
        assert_eq!(connected.unwrap().0, ConnectionKind::Tcp);
        assert_eq!(made.try_recv().unwrap(), addr);
        assert_eq!(utp_stat(&connector).attempts, 1);
    }

    // uTP only (outgoing TCP off): a peer that listens for TCP alone gets
    // the uTP attempt and never a TCP connect, before or after it fails,
    // whatever its record says.
    #[tokio::test]
    async fn utp_only_never_dials_tcp() {
        let (connector, mut made, _through) = watched(DialOrder::UtpFirst, false).await;
        let (listener, _) = peer(false).await;
        let addr = listener.local_addr().unwrap();
        for transports in [Transports::Any, Transports::UtpFailed] {
            let error = connector.connect(addr, transports).await.err().unwrap();
            assert!(matches!(error, Error::UtpConnect(_)), "{error:?}");
        }
        assert!(made.try_recv().is_err());
        assert!(futures::poll!(std::pin::pin!(listener.accept())).is_pending());
        assert_eq!(tcp_attempts(&connector), 0);
        assert_eq!(utp_stat(&connector).attempts, 2);
    }

    // uTP only as a torrent's own order, over a session that dials TCP:
    // the peer sees no TCP connect, whatever its record says.
    #[tokio::test]
    async fn a_dials_own_utp_only_order_never_dials_tcp() {
        let (connector, mut made, through) = watched(DialOrder::TcpFirst, true).await;
        through.add_permits(8);
        let (listener, _) = peer(false).await;
        let addr = listener.local_addr().unwrap();
        for transports in [Transports::Any, Transports::UtpFailed] {
            let (seen, expired, started) = (
                UtpSeen::default(),
                AtomicBool::new(false),
                tokio::sync::Notify::new(),
            );
            let error = connector
                .dial_noting(
                    crate::peer_handle::PeerHandle::from(addr),
                    transports,
                    &expired,
                    None,
                    &seen,
                    &started,
                    Some(DialOrder::UtpOnly),
                    weaver_tunnel::i2p::session::Caller::SHARED,
                    weaver_tunnel::i2p::session::FirstBytes::NONE,
                )
                .await
                .err()
                .unwrap();
            assert!(matches!(error, Error::UtpConnect(_)), "{error:?}");
        }
        assert!(made.try_recv().is_err());
        assert!(futures::poll!(std::pin::pin!(listener.accept())).is_pending());
        assert_eq!(tcp_attempts(&connector), 0);
    }

    // TCP first, the default: a peer that takes both sees TCP's connect
    // first, whatever its record says of uTP.
    #[tokio::test]
    async fn tcp_first_dials_tcp_first_whatever_the_record_says() {
        for transports in [
            Transports::Any,
            Transports::UtpFailed,
            Transports::UtpConfirmed,
        ] {
            let (connector, mut made, through) = watched(DialOrder::TcpFirst, true).await;
            assert_eq!(connector.dial_orders().downloading, DialOrder::TcpFirst);
            let (listener, theirs) = peer(true).await;
            let addr = listener.local_addr().unwrap();
            through.add_permits(1);
            let (accepted, connected) =
                tokio::join!(listener.accept(), connector.connect(addr, transports));
            accepted.unwrap();
            assert_eq!(connected.unwrap().0, ConnectionKind::Tcp);
            assert_eq!(made.try_recv().unwrap(), addr);
            drop(theirs);
        }
    }

    // TCP only: a peer that listens on both sees TCP's connect, and no uTP
    // SYN is sent, whatever its record says of uTP.
    #[tokio::test]
    async fn tcp_only_never_dials_utp() {
        for transports in [
            Transports::Any,
            Transports::UtpFailed,
            Transports::UtpConfirmed,
        ] {
            let (connector, mut made, through) = watched(DialOrder::TcpOnly, true).await;
            let (listener, theirs) = peer(true).await;
            let addr = listener.local_addr().unwrap();
            through.add_permits(1);
            let (accepted, connected) =
                tokio::join!(listener.accept(), connector.connect(addr, transports));
            accepted.unwrap();
            assert_eq!(connected.unwrap().0, ConnectionKind::Tcp);
            assert_eq!(made.try_recv().unwrap(), addr);
            assert_eq!(utp_stat(&connector).attempts, 0);
            let theirs = theirs.unwrap();
            assert!(futures::poll!(std::pin::pin!(theirs.accept())).is_pending());
        }
    }

    // A session that dials uTP only on its own still dials TCP first for a
    // torrent whose order says so, and a dial in the session's order never
    // sends a TCP connect.
    #[tokio::test]
    async fn a_dials_own_tcp_first_order_broadens_a_utp_only_session() {
        let (connector, mut made, through) = watched(DialOrder::UtpOnly, true).await;
        let (listener, theirs) = peer(true).await;
        let addr = listener.local_addr().unwrap();
        through.add_permits(1);
        let (seen, expired, started) = (
            UtpSeen::default(),
            AtomicBool::new(false),
            tokio::sync::Notify::new(),
        );
        let (accepted, dialed) = tokio::join!(
            listener.accept(),
            connector.dial_noting(
                crate::peer_handle::PeerHandle::from(addr),
                Transports::Any,
                &expired,
                None,
                &seen,
                &started,
                Some(DialOrder::TcpFirst),
                weaver_tunnel::i2p::session::Caller::SHARED,
                weaver_tunnel::i2p::session::FirstBytes::NONE,
            )
        );
        accepted.unwrap();
        assert_eq!(dialed.unwrap().kind, ConnectionKind::Tcp);
        assert_eq!(made.try_recv().unwrap(), addr);
        drop(theirs);

        let (listener, _) = peer(false).await;
        let addr = listener.local_addr().unwrap();
        let error = connector
            .connect(addr, Transports::Any)
            .await
            .err()
            .unwrap();
        assert!(matches!(error, Error::UtpConnect(_)), "{error:?}");
        assert!(made.try_recv().is_err());
        assert!(futures::poll!(std::pin::pin!(listener.accept())).is_pending());
    }

    // An outgoing uTP socket left to be bound on demand stays unbound while
    // every dial goes over TCP alone.
    #[tokio::test]
    async fn an_on_demand_utp_socket_is_not_bound_by_tcp_only_dials() {
        let (tx, made) = tokio::sync::mpsc::unbounded_channel();
        let through = Arc::new(tokio::sync::Semaphore::new(1));
        let sockets: Arc<dyn SocketFactory> = Arc::new(Watched {
            sockets: crate::test_support::socket_factory(),
            tcp: tx,
            through,
        });
        let connector = StreamConnector::new(StreamConnectorArgs {
            utp_rebind: Some(UtpRebind {
                address: (Ipv4Addr::LOCALHOST, 0).into(),
                opts: Default::default(),
                receive_buffer: crate::udp_options::STREAM_WINDOW,
                connection_slots: Arc::new(crate::connection_slots::ConnectionSlots::new(
                    8,
                    0,
                    std::num::NonZeroU32::new(10).unwrap(),
                )),
            }),
            ..StreamConnectorArgs::over(sockets)
        })
        .await
        .unwrap();
        connector.set_dial_orders(DialOrders::both(DialOrder::TcpOnly));
        let (listener, _) = peer(false).await;
        let addr = listener.local_addr().unwrap();
        let (accepted, connected) =
            tokio::join!(listener.accept(), connector.connect(addr, Transports::Any));
        accepted.unwrap();
        assert_eq!(connected.unwrap().0, ConnectionKind::Tcp);
        drop(made);
        assert!(!connector.has_utp());
        assert!(connector.rebound_utp().is_none());
    }

    // The connector's TCP dialer hands over a link to the peer dialed, with
    // no home; only a uTP stream brings one.
    #[tokio::test(start_paused = true)]
    async fn a_tcp_link_is_to_the_peer_dialed_and_has_no_home() {
        let (connector, mut dialed) = dialing(EncryptionPolicy::Disabled).await;
        let addr: SocketAddr = (Ipv4Addr::LOCALHOST, 6881).into();
        let link = connector
            .dial(
                crate::peer_handle::PeerHandle::from(addr),
                Transports::Any,
                &AtomicBool::new(false),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            (link.kind, link.peer.addr()),
            (ConnectionKind::Tcp, Some(addr))
        );
        assert!(link.home.is_none());
        assert_eq!(dialed.recv().await.unwrap().0, addr);
    }

    // A data channel has an address but a dial must never try it.
    #[tokio::test(start_paused = true)]
    async fn tcp_and_utp_never_dial_an_i2p_or_rtc_peer() {
        let (connector, mut dialed) = dialing(EncryptionPolicy::Disabled).await;
        let expired = AtomicBool::new(false);
        for peer in [
            PeerHandle::I2p(crate::peer_handle::BookKey::new(0, 0)),
            PeerHandle::Rtc(std::net::SocketAddr::from(([1, 2, 3, 4], 6881)).into()),
        ] {
            for transport in [&connector.tcp as &dyn PeerTransport, &connector.utp] {
                assert!(!transport.may_dial(peer, Transports::Any));
                let tally = Tally {
                    stat: connector.get_stat(ConnectionKind::Tcp, false),
                    expired: &expired,
                    caller: weaver_tunnel::i2p::session::Caller::SHARED,
                    first: weaver_tunnel::i2p::session::FirstBytes::NONE,
                };
                assert!(transport.dial(peer, tally).await.unwrap().is_none());
            }
        }
        assert!(dialed.try_recv().is_err());
        assert_eq!(
            connector
                .get_stat(ConnectionKind::Tcp, false)
                .snapshot()
                .attempts,
            0
        );
    }

    const HANDSHAKE: &[u8] = b"\x13BitTorrent protocol, and the rest";

    /// A connector under `encryption` whose dials reach the test as the far
    /// end of an in-memory stream.
    async fn dialing(
        encryption: EncryptionPolicy,
    ) -> (
        StreamConnector,
        tokio::sync::mpsc::UnboundedReceiver<(SocketAddr, tokio::io::DuplexStream)>,
    ) {
        let (tx, dialed) = tokio::sync::mpsc::unbounded_channel();
        let connector = StreamConnector::new(StreamConnectorArgs {
            enable_tcp: true,
            utp_socket: None,
            utp_rebind: None,
            ipv4_only: false,
            socket_factory: Arc::new(Dialed(tx)),
            encryption,
            i2p: None,
        })
        .await
        .unwrap();
        (connector, dialed)
    }

    async fn send_handshake(
        connector: &StreamConnector,
        encrypt: impl FnOnce(bool, bool) -> bool,
    ) -> Result<bool> {
        connector
            .connect_and_send_handshake(
                (Ipv4Addr::LOCALHOST, 6881).into(),
                Transports::Any,
                Guard::Mse(connector.encryption()),
                &Id20::new([7; 20]),
                HANDSHAKE,
                encrypt,
                Duration::MAX,
                Duration::MAX,
            )
            .await
            .map(|(.., encryption)| encryption.is_encrypted())
    }

    // libtorrent `bt_peer_connection::on_connected`: where encryption is
    // preferred, the peer's `pe_support` says which handshake the
    // connection sends, plaintext here, over the one connection.
    #[tokio::test(start_paused = true)]
    async fn an_allowing_connection_sends_the_handshake_it_is_told_to() {
        use tokio::io::AsyncReadExt;
        let (connector, mut dialed) = dialing(EncryptionPolicy::Allow).await;
        let encrypted = send_handshake(&connector, |_, _| false).await.unwrap();
        assert!(!encrypted);
        let (_, mut theirs) = dialed.recv().await.unwrap();
        let mut got = vec![0u8; HANDSHAKE.len()];
        theirs.read_exact(&mut got).await.unwrap();
        assert_eq!(got, HANDSHAKE);
        assert!(dialed.try_recv().is_err());
        let stats = connector.stats().encryption.snapshot();
        assert_eq!((stats.plaintext, stats.attempts), (1, 0), "{stats:?}");
    }

    // libtorrent `bt_peer_connection::on_connected`: an encrypted handshake
    // the peer refuses ends the connection; the next connection, not this
    // one, tries plaintext.
    #[tokio::test(start_paused = true)]
    async fn a_refused_encrypted_handshake_ends_the_connection_and_opens_no_other() {
        let (connector, mut dialed) = dialing(EncryptionPolicy::Allow).await;
        let refuse = async {
            let (_, theirs) = dialed.recv().await.unwrap();
            drop(theirs);
        };
        let (sent, ()) = tokio::join!(send_handshake(&connector, |_, _| true), refuse);
        assert!(matches!(sent, Err(Error::Mse(_))), "{sent:?}");
        assert!(dialed.try_recv().is_err());
        assert_eq!(tcp_attempts(&connector), 1);
        let stats = connector.stats().encryption.snapshot();
        assert_eq!(
            (stats.attempts, stats.failures, stats.plaintext),
            (1, 1, 0),
            "{stats:?}"
        );
    }

    // An encrypted handshake dropped while it waits for the peer's answer
    // has an end of its own, so the ends sum to the attempts.
    #[tokio::test(start_paused = true)]
    async fn an_encrypted_handshake_dropped_before_it_ends_is_counted_cancelled() {
        use tokio::io::AsyncReadExt;
        let (connector, mut dialed) = dialing(EncryptionPolicy::Require).await;
        // The peer reads the first byte of our key and answers nothing.
        let began = async {
            let (_, mut theirs) = dialed.recv().await.unwrap();
            let mut first = [0u8; 1];
            theirs.read_exact(&mut first).await.unwrap();
            theirs
        };
        tokio::select! {
            biased;
            sent = send_handshake(&connector, |_, _| true) => panic!("it ended: {sent:?}"),
            _theirs = began => {}
        }
        let stats = connector.stats().encryption.snapshot();
        assert_eq!(
            (
                stats.attempts,
                stats.cancelled,
                stats.failures,
                stats.rc4,
                stats.header_only
            ),
            (1, 1, 0, 0, 0),
            "{stats:?}"
        );
    }

    // libtorrent `peer_connection::disconnect` counts a close against the
    // peer only above `normal` severity. An encrypted handshake the peer
    // closes, or leaves silent until the handshake timeout, closes at
    // `normal` (`on_receive_data`, `second_tick`'s `timed_out_no_handshake`)
    // and is no failure. One whose answer holds no verification constant
    // within the padding window closes at `peer_error`
    // (`bt_peer_connection::on_receive_impl`, `invalid_encryption_constant`)
    // and a dial that is refused at `failure` (`connect_failed`): both are.
    #[tokio::test(start_paused = true)]
    async fn an_encrypted_handshake_the_peer_closes_or_leaves_silent_is_no_failure() {
        use tokio::io::AsyncWriteExt;
        let (connector, mut dialed) = dialing(EncryptionPolicy::Allow).await;
        let info_hash = Id20::new([7; 20]);
        let handshake = |rw_timeout| {
            connector.connect_and_send_handshake(
                (Ipv4Addr::LOCALHOST, 6881).into(),
                Transports::Any,
                Guard::Mse(EncryptionPolicy::Allow),
                &info_hash,
                HANDSHAKE,
                |_, _| true,
                Duration::MAX,
                rw_timeout,
            )
        };

        let close = async { drop(dialed.recv().await.unwrap()) };
        let (closed, ()) = tokio::join!(handshake(Duration::MAX), close);
        let closed = closed.err().unwrap();
        assert!(
            matches!(closed, Error::Mse(mse::MseError::Closed { .. })),
            "{closed:?}"
        );
        assert!(!closed.is_failure());

        // The far end is held, and says nothing, until the handshake has
        // timed out.
        let (silent, _held) = tokio::join!(handshake(Duration::from_secs(10)), dialed.recv());
        let silent = silent.err().unwrap();
        assert!(
            matches!(silent, Error::Timeout(crate::IoStep::EncryptionHandshake)),
            "{silent:?}"
        );
        assert!(!silent.is_failure());

        // A public key of 2, then more than the padding window of bytes
        // with no verification constant in them.
        let no_vc = async {
            let (_, mut theirs) = dialed.recv().await.unwrap();
            let mut key = [0u8; 96];
            key[95] = 2;
            theirs.write_all(&key).await.unwrap();
            theirs.write_all(&[0xff; 600]).await.unwrap();
            theirs
        };
        let (unsynced, _theirs) = tokio::join!(handshake(Duration::MAX), no_vc);
        let unsynced = unsynced.err().unwrap();
        assert!(
            matches!(unsynced, Error::Mse(mse::MseError::NotSynchronised { .. })),
            "{unsynced:?}"
        );
        assert!(unsynced.is_failure());

        drop(dialed);
        let refused = handshake(Duration::MAX).await.err().unwrap();
        assert!(matches!(refused, Error::TcpConnect(_)), "{refused:?}");
        assert!(refused.is_failure());
    }

    // Under Allow a peer with no handshake completed is asked about as one
    // tried plain first, and under Prefer as one tried encrypted first.
    #[tokio::test(start_paused = true)]
    async fn allow_and_prefer_ask_with_what_an_untried_peer_starts_with() {
        for (policy, untried) in [
            (EncryptionPolicy::Allow, false),
            (EncryptionPolicy::Prefer, true),
        ] {
            let (connector, _dialed) = dialing(policy).await;
            let mut told = None;
            let sent = send_handshake(&connector, |starts, plain_first| {
                assert!(!plain_first);
                told = Some(starts);
                false
            })
            .await;
            assert!(!sent.unwrap(), "{policy:?}");
            assert_eq!(told, Some(untried), "{policy:?}");
        }
    }

    // libtorrent `bt_peer_connection::on_connected` reads `pe_support`
    // only under `pe_enabled`: `pe_forced` sends the encrypted handshake
    // and `pe_disabled` the plaintext one, whatever the peer showed.
    #[tokio::test(start_paused = true)]
    async fn require_and_disabled_never_ask_which_handshake() {
        let asked = |_, _| panic!("asked which handshake");
        let (connector, mut dialed) = dialing(EncryptionPolicy::Require).await;
        let refuse = async {
            let (_, theirs) = dialed.recv().await.unwrap();
            drop(theirs);
        };
        let (sent, ()) = tokio::join!(send_handshake(&connector, asked), refuse);
        assert!(matches!(sent, Err(Error::Mse(_))), "{sent:?}");
        assert_eq!(connector.stats().encryption.snapshot().attempts, 1);

        let (connector, _dialed) = dialing(EncryptionPolicy::Disabled).await;
        assert!(!send_handshake(&connector, asked).await.unwrap());
        assert_eq!(connector.stats().encryption.snapshot().plaintext, 1);
    }

    // A policy set while the connector runs holds for the next connection
    // it makes: plaintext under the old one, the encrypted handshake under
    // the new.
    #[tokio::test(start_paused = true)]
    async fn the_next_connection_is_made_under_the_encryption_set_last() {
        let (connector, mut dialed) = dialing(EncryptionPolicy::Disabled).await;
        assert!(!send_handshake(&connector, |_, _| false).await.unwrap());
        let _plain = dialed.recv().await.unwrap();

        connector.set_encryption(EncryptionPolicy::Require);
        assert_eq!(connector.encryption(), EncryptionPolicy::Require);
        let refuse = async {
            let (_, theirs) = dialed.recv().await.unwrap();
            drop(theirs);
        };
        let asked = |_, _| panic!("asked which handshake");
        let (sent, ()) = tokio::join!(send_handshake(&connector, asked), refuse);
        assert!(matches!(sent, Err(Error::Mse(_))), "{sent:?}");
        let stats = connector.stats().encryption.snapshot();
        assert_eq!((stats.plaintext, stats.attempts), (1, 1), "{stats:?}");
    }

    // libtorrent `bt_peer_connection::on_connected` runs once the transport
    // is open: a peer we never reach is never asked, so its memory stays.
    #[tokio::test(start_paused = true)]
    async fn a_peer_never_reached_is_never_asked() {
        let (connector, dialed) = dialing(EncryptionPolicy::Allow).await;
        drop(dialed);
        let sent = send_handshake(&connector, |_, _| panic!("asked which handshake")).await;
        assert!(matches!(sent, Err(Error::TcpConnect(_))), "{sent:?}");
    }

    /// Sockets whose TCP connects end as `answer` says: never, when it is
    /// `None`, else with an error of that kind.
    struct Answering {
        sockets: Arc<dyn SocketFactory>,
        answer: Option<std::io::ErrorKind>,
    }

    impl SocketFactory for Answering {
        fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
            self.sockets.i2p()
        }

        // An IPv4 connect ends as `answer` says; this route has no IPv6
        // route, so an IPv6 connect finds none, as the kernel's does.
        fn connect_tcp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
            let answer = self.answer;
            Box::pin(async move {
                if addr.is_ipv6() {
                    return Err(std::io::Error::from_raw_os_error(no_route_os_error()));
                }
                match answer {
                    Some(kind) => Err(std::io::Error::from(kind)),
                    None => std::future::pending().await,
                }
            })
        }

        fn listen_tcp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<Box<dyn crate::network::StreamListener>>> {
            self.sockets.listen_tcp(addr)
        }

        fn bind_udp<'a>(
            &'a self,
            addr: SocketAddr,
        ) -> BoxFuture<'a, std::io::Result<Arc<dyn crate::network::DatagramSocket>>> {
            self.sockets.bind_udp(addr)
        }

        fn bind_utp<'a>(
            &'a self,
            addr: SocketAddr,
            receive_buffer: usize,
        ) -> BoxFuture<'a, std::io::Result<Arc<dyn crate::network::DatagramSocket>>> {
            self.sockets.bind_utp(addr, receive_buffer)
        }
    }

    // The error the kernel gives a connect with no route to the network:
    // ENETUNREACH, or WSAENETUNREACH on Windows.
    #[cfg(unix)]
    fn no_route_os_error() -> i32 {
        nix::errno::Errno::ENETUNREACH as i32
    }
    #[cfg(windows)]
    fn no_route_os_error() -> i32 {
        10051
    }

    // The TCP counts, as attempted, connected, refused, timed out,
    // unreachable and failed otherwise, after one handshake to a peer whose
    // connect ends as `answer` says, under a connect timeout of a minute.
    async fn tcp_ends(answer: Option<std::io::ErrorKind>) -> [u64; 6] {
        connect_ends((Ipv4Addr::LOCALHOST, 6881).into(), answer).await[0]
    }

    // The counts of each transport and family, TCP v4, TCP v6, uTP v4 and
    // uTP v6, after one handshake to `to`.
    async fn connect_ends(to: SocketAddr, answer: Option<std::io::ErrorKind>) -> [[u64; 6]; 4] {
        let connector = StreamConnector::new(StreamConnectorArgs::over(Arc::new(Answering {
            sockets: crate::test_support::socket_factory(),
            answer,
        })))
        .await
        .unwrap();
        let sent = connector
            .connect_and_send_handshake(
                to,
                Transports::Any,
                Guard::Mse(EncryptionPolicy::Disabled),
                &Id20::new([7; 20]),
                HANDSHAKE,
                |_, _| false,
                Duration::from_secs(60),
                Duration::MAX,
            )
            .await;
        assert!(sent.is_err());
        let ends = |kind: crate::ConnectionKind| {
            let s = connector.stats().kinds[kind].snapshot();
            [s.v4, s.v6].map(|f| {
                [
                    f.attempts,
                    f.successes,
                    f.refused,
                    f.timeouts,
                    f.unreachable,
                    f.errors,
                ]
            })
        };
        let [tcp_v4, tcp_v6] = ends(crate::ConnectionKind::Tcp);
        let [utp_v4, utp_v6] = ends(crate::ConnectionKind::Utp);
        [tcp_v4, tcp_v6, utp_v4, utp_v6]
    }

    // Every attempt ends in exactly one counted end: one whose connect
    // timeout runs out counts as timed out, not as nothing.
    #[tokio::test(start_paused = true)]
    async fn an_attempt_that_runs_out_of_time_counts_as_timed_out() {
        assert_eq!(tcp_ends(None).await, [1, 0, 0, 1, 0, 0]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_attempt_the_peer_refuses_counts_as_refused() {
        assert_eq!(
            tcp_ends(Some(std::io::ErrorKind::ConnectionRefused)).await,
            [1, 0, 1, 0, 0, 0]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_attempt_that_fails_otherwise_counts_as_failed() {
        assert_eq!(
            tcp_ends(Some(std::io::ErrorKind::ConnectionReset)).await,
            [1, 0, 0, 0, 0, 1]
        );
    }

    // A dial to an IPv6 peer on a route with no IPv6 route counts once, as
    // unreachable, and under no other end of any transport or family.
    #[tokio::test(start_paused = true)]
    async fn an_attempt_with_no_route_to_its_family_counts_as_unreachable() {
        assert_eq!(
            connect_ends(
                (Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1), 6881).into(),
                Some(std::io::ErrorKind::ConnectionRefused),
            )
            .await,
            [
                [0, 0, 0, 0, 0, 0],
                [1, 0, 0, 0, 1, 0],
                [0, 0, 0, 0, 0, 0],
                [0, 0, 0, 0, 0, 0],
            ]
        );
    }

    // A uTP SYN that finds no route out is unreachable too.
    #[test]
    fn a_utp_syn_with_no_route_out_is_unreachable() {
        let no_route = || std::io::Error::from_raw_os_error(no_route_os_error());
        assert!(matches!(
            weaver_utp::Error::ErrorSendingSyn(no_route().into()).failure(),
            Failure::Unreachable
        ));
        assert!(matches!(
            weaver_utp::Error::Send(
                std::io::Error::from(std::io::ErrorKind::HostUnreachable).into()
            )
            .failure(),
            Failure::Unreachable
        ));
        assert!(matches!(
            weaver_utp::Error::ErrorSendingSyn(
                std::io::Error::from(std::io::ErrorKind::BrokenPipe).into()
            )
            .failure(),
            Failure::Other
        ));
    }

    // A fixed run of counts, each to a kind and a family a seed picks, gives
    // the snapshot it gave when each kind had a field of its own: the same
    // JSON, byte for byte.
    #[tokio::test]
    async fn a_seeded_run_of_connect_counts_gives_the_json_it_always_gave() {
        let connector = connector(false).await;
        let mut seed = 0x5eed_u64;
        let mut next = || {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            seed >> 33
        };
        for _ in 0..200 {
            let kind = ConnectionKind::ALL[(next() % 2) as usize];
            let stat = connector.get_stat(kind, next() % 2 == 1);
            let by = next() % 5 + 1;
            match next() % 5 {
                0 => stat.attempts(by),
                1 => stat.successes(by),
                2 => stat.refused(by),
                3 => stat.timeouts(by),
                _ => stat.errors(by),
            }
        }
        let encryption = &connector.stats().encryption;
        encryption.attempts(6);
        encryption.rc4(3);
        encryption.header_only(1);
        encryption.failures(1);
        encryption.cancelled(1);
        encryption.plaintext(2);
        assert_eq!(
            weaver_json::to_string(&connector.stats().snapshot()).unwrap(),
            concat!(
                r#"{"tcp":{"v4":{"attempts":32,"successes":23,"refused":17,"timeouts":28,"unreachable":0,"errors":54},"#,
                r#""v6":{"attempts":39,"successes":38,"refused":23,"timeouts":29,"unreachable":0,"errors":49}},"#,
                r#""utp":{"v4":{"attempts":29,"successes":39,"refused":29,"timeouts":31,"unreachable":0,"errors":8},"#,
                r#""v6":{"attempts":17,"successes":27,"refused":23,"timeouts":32,"unreachable":0,"errors":37}},"#,
                r#""encryption":{"attempts":6,"rc4":3,"header_only":1,"failures":1,"cancelled":1,"plaintext":2}}"#,
            )
        );
    }
}
