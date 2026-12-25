// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Stream connections that arrive through a WireGuard session.
//
// A session listening inside its tunnel holds the session's activity guard
// and budget permit for as long as the listener lives, as a socket carried
// through it does, so the session is never retired as idle while it listens.
// Each accepted connection holds them too, and reports to its own outcome.
//
// When the tunnel is replaced its stack stops and the listener fails. The
// next accept listens again on the same port inside the new tunnel, so a
// session never keeps a listener on a tunnel that is gone.
//
// A provider that forwards a port to the tunnel decides which port that
// is. A fixed forwarded port is listened on in place of the one asked for.
// A port the gateway forwards over NAT-PMP is asked for once the listener
// is up and kept while it lives; when the gateway forwards another port,
// the listener moves to it, and each outcome is published for the session
// to announce.
use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::{Arc, Mutex as SyncMutex, PoisonError},
};

use tokio::sync::{Mutex, OwnedRwLockReadGuard, watch};

use super::natpmp::{self, NATPMP_PORT};
pub use super::natpmp::{PortMapFault, PortMapping, gateway_of};
use super::{
    ConnectionOutcome, DialError, Dialed, DialedStream, Dialer, OutcomeStream, SessionHop,
    SocketClass, datagram::take_bytes, listener_bytes, stream_bytes,
};
use crate::{TunnelError, endpoint::DatagramSocket, wireguard::WgTcpListener};

/// Connections a listener inside a WireGuard tunnel holds before it accepts
/// them. The tunnel has no listen queue: a listener is a pool of this many
/// sockets on its port, each taking one of the tunnel's sockets for as long
/// as the listener lives.
pub const LISTEN_BACKLOG: usize = 16;

// The tunnel holds a larger backlog to its own bound, so the pool above is
// this many sockets only while it stays within that bound.
const _: () = assert!(LISTEN_BACKLOG <= crate::wireguard::MAX_LISTEN_BACKLOG);

/// How the provider at a WireGuard hop's far end forwards a port to it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PortForwarding {
    /// No port is forwarded: the session listens on the port it asks for.
    #[default]
    None,
    /// The provider forwards this port, always the same one.
    Fixed(u16),
    /// The gateway forwards a port of its choosing over NAT-PMP.
    NatPmp { gateway: Ipv4Addr },
}

// Where stream connections arrive for one hop.
#[async_trait::async_trait]
pub trait Inbound: Send + Sync {
    // Listen on `port` inside the hop's tunnel; 0 takes a free port. The
    // `forwarded` listener, the one peers reach through the port the hop's
    // provider forwards, listens on that port instead when there is one.
    async fn listen(
        &self,
        port: u16,
        forwarded: bool,
    ) -> Result<Box<dyn InboundListener>, TunnelError>;
    // How the hop's provider forwards a port to its listener. Peers outside
    // the tunnel reach the listener only through such a port: with none,
    // nothing they send arrives.
    fn forwarding(&self) -> PortForwarding;
    // A datagram socket on `port` inside the hop's tunnel, where peers reach
    // it through the port the hop's provider forwards. A port another
    // datagram socket of the tunnel holds is refused.
    async fn bind_datagrams(&self, port: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError>;
}

/// Who an accepted connection came from, on a leg whose peers have no
/// socket address. A peer that has one is `Dialed::peer`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerIdentity {
    /// The hash of the peer's I2P destination.
    I2p(crate::i2p::DestHash),
}

#[async_trait::async_trait]
pub trait InboundListener: Send + Sync {
    // The address peers reach inside the tunnel, now.
    fn local_addr(&self) -> SocketAddr;
    async fn accept(&self) -> Result<Dialed, TunnelError>;
    // As `accept`, with the peer's identity where its leg names it other
    // than by address. Every other leg names none.
    async fn accept_identified(&self) -> Result<(Dialed, Option<PeerIdentity>), TunnelError> {
        Ok((self.accept().await?, None))
    }
    // What the gateway last said of the port it forwards, for a listener
    // whose gateway forwards one on request.
    fn mapping(&self) -> Option<watch::Receiver<PortMapping>> {
        None
    }
}

// A ladder's rung's inbound connections, each numbered as that rung's as
// the ladder numbers the rung's dialled ones, so a leg reads one rung
// whichever way its last connection came.
pub(super) struct RungInbound {
    pub(super) inbound: Arc<dyn Inbound>,
    pub(super) rung: usize,
}

#[async_trait::async_trait]
impl Inbound for RungInbound {
    async fn listen(
        &self,
        port: u16,
        forwarded: bool,
    ) -> Result<Box<dyn InboundListener>, TunnelError> {
        Ok(Box::new(RungListener {
            listener: self.inbound.listen(port, forwarded).await?,
            rung: self.rung,
        }))
    }
    fn forwarding(&self) -> PortForwarding {
        self.inbound.forwarding()
    }
    async fn bind_datagrams(&self, port: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        self.inbound.bind_datagrams(port).await
    }
}

struct RungListener {
    listener: Box<dyn InboundListener>,
    rung: usize,
}

// An I2P leg's hop, as its consumer holds it. The hop brings the session up
// before a listener is opened, as its dial does, so the hop's health and
// budget read the session the listener uses; the listener keeps the session
// as the provider counts it. A destination or a hash is dialled through the
// hop as any dial is, held and counted as the hop holds its streams, and
// handed to the router as it is.
pub(super) struct HopI2p {
    pub(super) hop: Arc<SessionHop>,
    pub(super) leg: Arc<dyn crate::i2p::I2pLeg>,
}

#[async_trait::async_trait]
impl crate::i2p::I2pLeg for HopI2p {
    fn session_state(&self) -> watch::Receiver<crate::i2p::SessionState> {
        self.leg.session_state()
    }
    fn capabilities(&self) -> weaver_i2p_proto::session::Capabilities {
        self.leg.capabilities()
    }
    async fn open(
        &self,
        peer: crate::i2p::Peer<'_>,
        port: u16,
        caller: crate::i2p::session::Caller,
        first: crate::i2p::session::FirstBytes<'_>,
    ) -> Result<Dialed, DialError> {
        self.hop
            .dial_i2p(self.leg.open(peer, port, caller, first))
            .await
    }
    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        self.hop.prepare().await.map_err(|error| match error {
            DialError::Hop { source, .. } | DialError::Fatal(source) => source,
            error => crate::HopFault::from(error).engine(),
        })?;
        self.leg.listen().await
    }
    // The hop brings the session up first, as it does for a listener.
    async fn bind_datagrams(
        &self,
        port: u16,
        takes: crate::i2p::session::DatagramKinds,
    ) -> Result<Box<dyn crate::i2p::I2pDatagrams>, DialError> {
        self.hop.prepare().await?;
        self.leg.bind_datagrams(port, takes).await
    }
}

// Peers reach the session's destination, not a port: `port` and
// `forwarded` do not apply, and the leg carries no datagrams.
#[async_trait::async_trait]
impl Inbound for HopI2p {
    async fn listen(
        &self,
        _port: u16,
        _forwarded: bool,
    ) -> Result<Box<dyn InboundListener>, TunnelError> {
        crate::i2p::I2pLeg::listen(self).await
    }
    fn forwarding(&self) -> PortForwarding {
        PortForwarding::None
    }
    async fn bind_datagrams(&self, _port: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        Err(crate::i2p::no_datagrams())
    }
}

#[async_trait::async_trait]
impl InboundListener for RungListener {
    fn local_addr(&self) -> SocketAddr {
        self.listener.local_addr()
    }
    async fn accept(&self) -> Result<Dialed, TunnelError> {
        let mut accepted = self.listener.accept().await?;
        accepted.path.rung = Some(self.rung);
        Ok(accepted)
    }
    async fn accept_identified(&self) -> Result<(Dialed, Option<PeerIdentity>), TunnelError> {
        let (mut accepted, peer) = self.listener.accept_identified().await?;
        accepted.path.rung = Some(self.rung);
        Ok((accepted, peer))
    }
    fn mapping(&self) -> Option<watch::Receiver<PortMapping>> {
        self.listener.mapping()
    }
}

// A ladder's rung's I2P leg: what it opens and accepts is numbered as the
// rung's, and an open tells the ladder how the rung fares, as a dial does.
pub(super) struct RungI2p {
    pub(super) ladder: Arc<super::Fallback>,
    pub(super) leg: Arc<dyn crate::i2p::I2pLeg>,
    pub(super) rung: usize,
}

impl RungI2p {
    fn opened(&self, opened: Result<Dialed, DialError>) -> Result<Dialed, DialError> {
        self.ladder.report_rung(self.rung, opened.as_ref().err());
        let mut opened = opened?;
        opened.path.rung = Some(self.rung);
        Ok(opened)
    }
}

#[async_trait::async_trait]
impl crate::i2p::I2pLeg for RungI2p {
    fn session_state(&self) -> watch::Receiver<crate::i2p::SessionState> {
        self.leg.session_state()
    }
    fn capabilities(&self) -> weaver_i2p_proto::session::Capabilities {
        self.leg.capabilities()
    }
    async fn open(
        &self,
        peer: crate::i2p::Peer<'_>,
        port: u16,
        caller: crate::i2p::session::Caller,
        first: crate::i2p::session::FirstBytes<'_>,
    ) -> Result<Dialed, DialError> {
        self.opened(self.leg.open(peer, port, caller, first).await)
    }
    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        Ok(Box::new(RungListener {
            listener: self.leg.listen().await?,
            rung: self.rung,
        }))
    }
    async fn bind_datagrams(
        &self,
        port: u16,
        takes: crate::i2p::session::DatagramKinds,
    ) -> Result<Box<dyn crate::i2p::I2pDatagrams>, DialError> {
        self.leg.bind_datagrams(port, takes).await
    }
}

pub(super) struct SessionInbound(Arc<SessionHop>);

impl SessionInbound {
    pub(super) fn new(session: Arc<SessionHop>) -> Self {
        Self(session)
    }
}

fn tunnel_error(error: DialError) -> TunnelError {
    match error {
        DialError::Fatal(error) => error,
        error => crate::HopFault::from(error).engine(),
    }
}

// Listen inside the session's tunnel, retiring it when it cannot come up.
// A probe lent another session's tunnel listens in that one, and gets back
// the guard that holds the lender busy.
// The listener holds its backlog's bytes, the torrents', for as long as it
// listens, charged to the lender's tunnel when it listens in one lent. They
// come back the moment it is dropped. A listener that does not fit is the
// tunnel at capacity.
async fn listen_in(session: &SessionHop, port: u16) -> Result<Listened, TunnelError> {
    let Some(provider) = session.resolver.as_ref() else {
        return Err(crate::HopFault::CannotAccept(session.id).engine());
    };
    session.prepare_carrier().await.map_err(tunnel_error)?;
    let (provider, lent, sockets) = match super::identity::claim(session).await {
        Some(lent) => (lent.resolver, Some(lent.activity), lent.sockets),
        None => (provider.clone(), None, session.sockets.clone()),
    };
    let backlog = take_bytes(&sockets, SocketClass::TorrentSession, listener_bytes())?;
    match provider.listen(port, LISTEN_BACKLOG).await {
        Ok(listener) => Ok(Listened {
            listener,
            lent,
            sockets,
            _backlog: backlog,
        }),
        // A full tunnel is working, as it is for a dial: it has room again
        // once a socket closes, so the hop is not blamed and stays up.
        Err(error @ TunnelError::AtCapacity { .. }) => Err(error),
        // A tunnel that could not come up to listen is the hop's fault, as
        // one that could not come up to dial is.
        Err(error) => {
            session.failure.blame(&error, session.timeout);
            session.retire_idle().await;
            Err(error)
        }
    }
}

// A listener up inside a tunnel, the tunnel whose bytes it holds, and the
// guard of the session that lent the tunnel, when one did.
struct Listened {
    listener: WgTcpListener,
    lent: Option<OwnedRwLockReadGuard<()>>,
    sockets: Arc<super::SessionSockets>,
    _backlog: Option<super::SocketPermit>,
}

// A task that ends when its handle is dropped.
struct Abort(tokio::task::JoinHandle<()>);

impl Drop for Abort {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[async_trait::async_trait]
impl Inbound for SessionInbound {
    async fn listen(
        &self,
        port: u16,
        forwarded: bool,
    ) -> Result<Box<dyn InboundListener>, TunnelError> {
        let session = Arc::clone(&self.0);
        let forwarding = if forwarded {
            session.forwarding
        } else {
            PortForwarding::None
        };
        let port = match forwarding {
            PortForwarding::Fixed(forwarded) => forwarded,
            PortForwarding::None | PortForwarding::NatPmp { .. } => port,
        };
        let Listened {
            listener,
            lent,
            sockets,
            _backlog: backlog,
        } = listen_in(&session, port).await?;
        let (activity, capacity) = match lent {
            Some(activity) => (activity, None),
            None => {
                let activity = session.activity.clone().read_owned().await;
                match session.capacity.acquire() {
                    Ok(capacity) => (activity, capacity),
                    Err(error) => {
                        drop(activity);
                        return Err(tunnel_error(error));
                    }
                }
            }
        };
        let (mapping, keeper) = match forwarding {
            PortForwarding::NatPmp { gateway } => {
                let (published, mapping) = watch::channel(PortMapping::default());
                let transport = Arc::new(super::datagram::SessionDatagrams::new(
                    session.clone(),
                    SocketClass::TorrentSession,
                ));
                let keeper = tokio::spawn(natpmp::keep(
                    transport,
                    SocketAddr::new(gateway.into(), NATPMP_PORT),
                    published,
                ));
                (Some(mapping), Some(Abort(keeper)))
            }
            PortForwarding::None | PortForwarding::Fixed(_) => (None, None),
        };
        Ok(Box::new(SessionListener {
            local: SyncMutex::new(listener.local_addr()),
            state: Mutex::new(Listening {
                listener: Some(listener),
                backlog,
                sockets,
                mapping: mapping.clone(),
            }),
            mapping,
            session,
            _keeper: keeper,
            _activity: activity,
            _capacity: capacity,
        }))
    }
    fn forwarding(&self) -> PortForwarding {
        self.0.forwarding
    }
    async fn bind_datagrams(&self, port: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        super::datagram::SessionDatagrams::new(self.0.clone(), SocketClass::TorrentSession)
            .bind_on(port, None)
            .await
    }
}

// A listener inside a session's tunnel, holding that session open.
struct SessionListener {
    session: Arc<SessionHop>,
    // The address it listens on, kept across tunnel replacements.
    local: SyncMutex<SocketAddr>,
    state: Mutex<Listening>,
    mapping: Option<watch::Receiver<PortMapping>>,
    _keeper: Option<Abort>,
    _activity: OwnedRwLockReadGuard<()>,
    _capacity: Option<Arc<super::SessionPermit>>,
}

struct Listening {
    // None once the tunnel it listened in has stopped.
    listener: Option<WgTcpListener>,
    // The listener's backlog bytes, and the tunnel they are charged to.
    backlog: Option<super::SocketPermit>,
    sockets: Arc<super::SessionSockets>,
    // The gateway's word on the port it forwards, watched for a move.
    mapping: Option<watch::Receiver<PortMapping>>,
}

impl SessionListener {
    fn local(&self) -> SocketAddr {
        *self.local.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

// Until `mapping` changes; never, without one.
async fn moved(mapping: &mut Option<watch::Receiver<PortMapping>>) {
    let Some(mapping) = mapping else {
        return std::future::pending().await;
    };
    if mapping.changed().await.is_err() {
        std::future::pending::<()>().await;
    }
}

#[async_trait::async_trait]
impl InboundListener for SessionListener {
    fn local_addr(&self) -> SocketAddr {
        self.local()
    }

    fn mapping(&self) -> Option<watch::Receiver<PortMapping>> {
        self.mapping.clone()
    }

    async fn accept(&self) -> Result<Dialed, TunnelError> {
        let mut state = self.state.lock().await;
        let Listening {
            listener,
            backlog,
            sockets,
            mapping,
        } = &mut *state;
        let (stream, share) = loop {
            // The port the gateway forwards now, else the one listened on.
            let port = mapping
                .as_mut()
                .and_then(|mapping| mapping.borrow_and_update().external_port)
                .unwrap_or_else(|| self.local().port());
            if listener
                .as_ref()
                .is_some_and(|current| current.local_addr().port() != port)
            {
                *listener = None;
            }
            let current = match listener.as_mut() {
                Some(current) => current,
                None => {
                    // The listener already holds the session it listens in
                    // busy. The old backlog's bytes go back before the new
                    // one takes its own.
                    *backlog = None;
                    let fresh = listen_in(&self.session, port).await?;
                    *self.local.lock().unwrap_or_else(PoisonError::into_inner) =
                        fresh.listener.local_addr();
                    *backlog = fresh._backlog;
                    *sockets = fresh.sockets;
                    listener.insert(fresh.listener)
                }
            };
            // Accepting hands a backlog socket to the peer and opens a fresh
            // one in its place, so the stream's bytes are taken before the
            // accept. Without them the listener waits for bytes to come back.
            let share = match take_bytes(sockets, SocketClass::Torrent, stream_bytes(None)) {
                Ok(share) => share,
                Err(TunnelError::AtCapacity { freed, .. }) => {
                    let freed = freed.notify();
                    let wake = freed.notified();
                    tokio::pin!(wake);
                    wake.as_mut().enable();
                    if sockets.has_room(SocketClass::Torrent, stream_bytes(None)) {
                        continue;
                    }
                    tokio::select! {
                        () = wake => {}
                        () = moved(mapping) => {}
                    }
                    continue;
                }
                Err(error) => return Err(error),
            };
            tokio::select! {
                accepted = current.accept() => match accepted {
                    // The accepted socket's tunnel holds its bytes from
                    // here, until it frees the socket, whatever comes next.
                    Ok(stream) => {
                        let mut socket = super::StreamSocket::new(share);
                        socket.hold_in(&stream);
                        break (stream, socket);
                    }
                    // The tunnel stopped: listen again inside its replacement.
                    Err(_) => *listener = None,
                },
                () = moved(mapping) => {}
            }
        };
        drop(state);
        let session = &self.session;
        let peer = stream.peer_addr();
        let local = self.local();
        let activity = session.activity.clone().read_owned().await;
        let capacity = session.capacity.acquire().map_err(tunnel_error)?;
        let outcome = Arc::new(ConnectionOutcome::default());
        let mut path = session.path.clone();
        path.proxies.push(session.id);
        Ok(Dialed {
            stream: DialedStream::Tunnel(Box::new(
                OutcomeStream::new(
                    DialedStream::Tunnel(Box::new(stream)),
                    outcome.clone(),
                    Some(activity),
                    capacity,
                )
                .holding(share),
            )),
            outcome,
            path,
            peer: Some(peer),
            source: Some(local),
            setup: None,
            read_mark: None,
        })
    }
}
