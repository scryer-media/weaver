// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A fresh destination on a specific embedded router. Names, streams
//! and listeners all remain scoped to the same route generation.

use crate::{
    TunnelError, TunnelProvider, TunnelStream,
    endpoint::DatagramSocket,
    i2p::{
        DestHash, Destination, I2pDatagrams, I2pLeg, I2pSessionOptions, LocalSession, Peer,
        SessionState, TunnelShape, base64_decode,
    },
    pipe::{
        DialError, Dialed, DialedStream, Inbound, InboundListener, PeerIdentity, PortForwarding,
    },
};
use async_trait::async_trait;
use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::{Mutex, watch},
    task::JoinHandle,
};
use weaver_i2p_proto::session::{
    Blocked, Caller, Capabilities, DatagramKinds, Fault, FirstBytes, Lost, NameFault,
    NoSessionCause, Received, RouterDownCause, Sender, Table,
};
use weaver_i2p_router::{
    Opened, Stream,
    address::{
        self as router_address, AddressHandle, DatagramPort, Error, Listener, ListenerCause,
        Options, RouterHandle, Shape, Unreached,
    },
    driver::Reason,
    names::{self, Names},
};

#[cfg(test)]
mod tests;

fn shape(value: TunnelShape) -> Shape {
    Shape {
        quantity: value.quantity(),
        length: value.length(),
        variance: value.length_variance(),
    }
}

/// The router's names table, as a leg and its route share it. It does not
/// poison: a panic while it is held leaves it as whole as any other moment,
/// its edits being single inserts and removals.
pub type NamesLock = parking_lot::Mutex<Names>;

/// Where a name the router's table has not is looked for. It is asked within
/// the dial that names it, whose deadline bounds it, and it answers none for
/// a name it does not know or could not look up.
#[async_trait]
pub trait NameLookup: Send + Sync {
    /// The hash `name`, in its canonical form, stands for.
    async fn hash_of(&self, name: &str) -> Option<DestHash>;
}

#[derive(Clone)]
pub struct BuiltInLeg {
    router: RouterHandle,
    names: Arc<NamesLock>,
    beyond: Option<Arc<dyn NameLookup>>,
    options: Options,
    state: watch::Sender<SessionState>,
    life: Arc<Mutex<Life>>,
    shutdown: watch::Sender<bool>,
}

#[derive(Default)]
struct Life {
    generation: u64,
    active: Option<Active>,
}

struct Active {
    address: AddressHandle,
    users: Arc<()>,
    monitor: JoinHandle<()>,
}

impl Drop for Active {
    fn drop(&mut self) {
        self.address.close();
        self.monitor.abort();
    }
}

/// Why the route gave a session on the built-in router no leg.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouterUnavailable {
    /// The session was shut.
    Closed,
    /// The route is stopping, or let the router go.
    Stopped,
    /// The router is not running, and a probe does not start it.
    NotRunning,
    /// Another start holds the router.
    Starting,
    /// The router cannot start, for the reason its state shows.
    Blocked(Reason),
    /// The router failed to start, or to take new settings.
    Failed,
}

impl RouterUnavailable {
    /// What an open on the session answers.
    pub const fn fault(self) -> Fault {
        let down = match self {
            Self::Closed => return Fault::NoSession(NoSessionCause::Shut),
            Self::Starting => return Fault::NotReady,
            Self::Blocked(reason) => match blocked(reason) {
                Some(reason) => RouterDownCause::Blocked(reason),
                None => return Fault::Random,
            },
            Self::Stopped => RouterDownCause::Stopped,
            Self::NotRunning => RouterDownCause::NotRunning,
            Self::Failed => RouterDownCause::Failed,
        };
        Fault::Lost(Lost::RouterDown(down))
    }
}

// Why the router cannot start, as the seam names it; None for a random
// source that failed, which the seam names on its own.
const fn blocked(reason: Reason) -> Option<Blocked> {
    Some(match reason {
        Reason::NeedsSources => Blocked::NeedsSources,
        Reason::NeedsDns => Blocked::NeedsDns,
        Reason::InvalidSources => Blocked::InvalidSources,
        Reason::BootstrapFailed => Blocked::BootstrapFailed,
        Reason::UnreadableIdentity => Blocked::UnreadableIdentity,
        Reason::NoTransport => Blocked::NoTransport,
        Reason::Storage => Blocked::Storage,
        Reason::LocalRecord => Blocked::LocalRecord,
        Reason::RandomUnavailable => return None,
    })
}

impl std::fmt::Display for RouterUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => f.write_str("the built-in I2P session was shut"),
            Self::Stopped => f.write_str("the built-in I2P route is stopping"),
            Self::NotRunning => f.write_str("the built-in I2P router is not running"),
            Self::Starting => f.write_str("the built-in I2P router is starting"),
            Self::Blocked(reason) => {
                f.write_str("the built-in I2P router cannot start: ")?;
                match blocked(*reason) {
                    Some(reason) => write!(f, "{reason}"),
                    None => f.write_str("the random source failed"),
                }
            }
            Self::Failed => f.write_str("the built-in I2P router failed"),
        }
    }
}

/// Why the built-in router's leg could not serve a request: the route gave
/// it no router, the leg has no address to use, or the router answered.
/// No value names a destination, a hash or a name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BuiltInFault {
    /// The route gave the session no router, for this reason.
    #[error("{0}")]
    Unavailable(RouterUnavailable),
    /// The leg was shut down.
    #[error("the built-in I2P leg was shut down")]
    LegClosed,
    /// The leg has no address up: none was opened, or it ended.
    #[error("the built-in I2P leg has no address")]
    NoAddress,
    /// The router opened an address whose destination does not decode.
    #[error("the built-in I2P router opened an address that does not decode")]
    BadDestination,
    /// The router answered this.
    #[error("{0}")]
    Router(Error),
}

impl From<Error> for BuiltInFault {
    fn from(error: Error) -> Self {
        Self::Router(error)
    }
}

impl From<RouterUnavailable> for BuiltInFault {
    fn from(cause: RouterUnavailable) -> Self {
        Self::Unavailable(cause)
    }
}

impl From<BuiltInFault> for TunnelError {
    fn from(fault: BuiltInFault) -> Self {
        crate::HopFault::I2pBuiltIn(fault).engine()
    }
}

impl From<RouterUnavailable> for TunnelError {
    fn from(cause: RouterUnavailable) -> Self {
        BuiltInFault::Unavailable(cause).into()
    }
}

fn engine(fault: impl Into<BuiltInFault>) -> TunnelError {
    fault.into().into()
}

// Why the leg has no address to use.
#[derive(Clone, Copy)]
enum Gone {
    LegClosed,
    NoAddress,
    // The router ended it, and answers this.
    Ended(Error),
}

impl Gone {
    // An open answers that no session is up, and why.
    const fn no_session(self) -> DialError {
        DialError::I2p(Fault::NoSession(match self {
            Self::LegClosed => NoSessionCause::Shut,
            Self::NoAddress => NoSessionCause::NotOpened,
            Self::Ended(_) => NoSessionCause::Ended,
        }))
    }
}

impl From<Gone> for BuiltInFault {
    fn from(gone: Gone) -> Self {
        match gone {
            Gone::LegClosed => Self::LegClosed,
            Gone::NoAddress => Self::NoAddress,
            Gone::Ended(error) => Self::Router(error),
        }
    }
}

// The router's answer, as the seam names it.
fn fault(error: Error) -> Fault {
    match error {
        Error::Down => Fault::Lost(Lost::RouterDown(RouterDownCause::Ended)),
        Error::Closed => Fault::Lost(Lost::Closed),
        Error::Settings => Fault::Settings,
        Error::Busy => Fault::Busy(Table::Address),
        Error::Sessions => Fault::Busy(Table::Sessions),
        Error::Records => Fault::Busy(Table::Records),
        Error::Name(names::Error::Full) => Fault::Busy(Table::Names),
        Error::Unreachable => Fault::Unreached(Unreached::Session),
        Error::Open(cause) => Fault::Unreached(cause),
        Error::Listener(ListenerCause::PortTaken) => Fault::Busy(Table::Ports),
        // Only `listen` and `accept` meet these, and they carry the
        // router's error whole. Both are the address's listening let go:
        // its listener closed, or its streams were let go.
        Error::Listener(ListenerCause::ChannelClosed | ListenerCause::ListenFailed) => {
            Fault::Lost(Lost::Closed)
        }
        Error::Random => Fault::Random,
        Error::Name(names::Error::UnknownName) => Fault::Name(NameFault::Unknown),
        Error::Name(names::Error::Invalid) => Fault::Name(NameFault::Invalid),
    }
}

fn failed(error: Error) -> DialError {
    DialError::I2p(fault(error))
}

// Dropping a pending prepare must leave an observable terminal state.
struct Preparing<'a>(&'a watch::Sender<SessionState>);

impl Drop for Preparing<'_> {
    fn drop(&mut self) {
        self.0.send_if_modified(|current| {
            if *current == SessionState::Creating {
                *current = SessionState::Down;
                true
            } else {
                false
            }
        });
    }
}

// A peer as the router is asked for it: a name is the hash the leg's
// names give it.
enum Named<'a> {
    Hash(DestHash),
    Destination(&'a Destination),
}

impl BuiltInLeg {
    // `peer`, its name checked and looked up in the leg's names. Nothing of
    // the session is asked for, so an unknown name never starts one.
    fn named<'a>(&self, peer: Peer<'a>) -> Result<Named<'a>, DialError> {
        Ok(match peer.checked()? {
            Peer::Hash(hash) => Named::Hash(hash),
            Peer::Destination(destination) => Named::Destination(destination),
            Peer::Name(name) => Named::Hash(
                self.names
                    .lock()
                    .resolve(name)
                    .map_err(|error| failed(error.into()))?,
            ),
        })
    }

    // As `named`, a name the table has not looked for beyond it.
    async fn found<'a>(&self, peer: Peer<'a>) -> Result<Named<'a>, DialError> {
        let peer = peer.checked()?;
        if let (Peer::Name(name), Some(beyond)) = (peer, &self.beyond) {
            let held = self.names.lock().resolve(name);
            if held == Err(names::Error::UnknownName)
                && let Ok(name) = names::normalize(name)
                && let Some(hash) = beyond.hash_of(&name).await
            {
                return Ok(Named::Hash(hash));
            }
        }
        self.named(peer)
    }

    /// A leg whose names are its own to lock.
    #[cfg(any(test, feature = "test-support"))]
    pub fn new(router: RouterHandle, options: I2pSessionOptions) -> Result<Self, TunnelError> {
        let names = Arc::new(NamesLock::new(router.names().map_err(engine)?));
        Ok(Self::with_names(router, options, names))
    }

    pub fn with_names(
        router: RouterHandle,
        options: I2pSessionOptions,
        names: Arc<NamesLock>,
    ) -> Self {
        Self {
            router,
            names,
            beyond: None,
            options: Options {
                inbound: shape(options.inbound),
                outbound: shape(options.outbound),
            },
            state: watch::Sender::new(SessionState::Down),
            life: Arc::new(Mutex::new(Life::default())),
            shutdown: watch::Sender::new(false),
        }
    }

    /// Look for a name of a stream that the table has not in `beyond`. A
    /// datagram's name is the table's alone: its send does not wait.
    pub fn with_lookup(mut self, beyond: Arc<dyn NameLookup>) -> Self {
        self.beyond = Some(beyond);
        self
    }

    async fn current(&self) -> Result<(AddressHandle, Arc<()>), Gone> {
        let life = self.life.lock().await;
        if *self.shutdown.borrow() {
            return Err(Gone::LegClosed);
        }
        let active = life.active.as_ref().ok_or(Gone::NoAddress)?;
        active.address.local().map_err(Gone::Ended)?;
        Ok((active.address.clone(), active.users.clone()))
    }

    async fn stop(&self, only_unused: bool) -> bool {
        let mut life = if only_unused {
            let Ok(life) = self.life.try_lock() else {
                return false;
            };
            life
        } else {
            self.shutdown.send_replace(true);
            self.life.lock().await
        };
        if only_unused
            && life
                .active
                .as_ref()
                .is_some_and(|a| Arc::strong_count(&a.users) > 1)
        {
            return false;
        }
        life.active = None;
        self.state.send_replace(SessionState::Down);
        true
    }
}

#[async_trait]
impl TunnelProvider for BuiltInLeg {
    async fn prepare(&self) -> Result<(), TunnelError> {
        let mut life = self.life.lock().await;
        let mut shutdown = self.shutdown.subscribe();
        if *shutdown.borrow() {
            return Err(engine(BuiltInFault::LegClosed));
        }
        if life
            .active
            .as_ref()
            .is_some_and(|a| a.address.local().is_ok())
        {
            return Ok(());
        }
        life.active = None;
        self.state.send_replace(SessionState::Creating);
        let _preparing = Preparing(&self.state);
        let opened = tokio::select! {
            biased;
            _=shutdown.changed()=>Err(BuiltInFault::LegClosed),
            result=self.router.open_address(self.options)=>result.map_err(BuiltInFault::Router),
        }
        .and_then(|address| {
            let (bytes, _) = address.local()?;
            let destination =
                Destination::from_bytes(bytes).map_err(|_| BuiltInFault::BadDestination)?;
            Ok((address, destination))
        });
        let (address, destination) = opened.map_err(engine)?;
        life.generation += 1;
        let generation = life.generation;
        self.state.send_replace(SessionState::Up(LocalSession {
            generation,
            destination,
        }));
        let state = self.state.clone();
        let observed = address.clone();
        let monitor = tokio::spawn(async move {
            observed.closed().await;
            state.send_if_modified(|current| {
                if matches!(current, SessionState::Up(up) if up.generation == generation) {
                    *current = SessionState::Down;
                    return true;
                }
                false
            });
        });
        life.active = Some(Active {
            address,
            users: Arc::new(()),
            monitor,
        });
        Ok(())
    }

    fn kind(&self) -> Option<crate::metrics::TunnelKind> {
        Some(crate::metrics::TunnelKind::I2p)
    }

    fn unready(&self) -> Option<TunnelError> {
        (*self.state.borrow() == SessionState::Creating)
            .then(|| crate::HopFault::I2pSessionCreating { leg: None }.engine())
    }

    fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
        Some(Arc::new(self.clone()))
    }

    async fn shutdown(&self) {
        self.stop(false).await;
    }

    async fn retire(&self) {
        self.stop(true).await;
    }

    async fn retire_unused(&self) -> bool {
        self.stop(true).await
    }

    // `host` is opened as a peer of the leg: a `.b32.i2p` name by its hash,
    // any other `.i2p` name by the hash the leg's names give it. A host
    // that names no known destination is refused before the router is
    // asked for a session.
    async fn dial(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, TunnelError> {
        let peer = match self
            .found(Peer::of_host(host))
            .await
            .map_err(super::leg::opened_by_host)?
        {
            Named::Hash(hash) => Peer::Hash(hash),
            Named::Destination(destination) => Peer::Destination(destination),
        };
        self.prepare().await?;
        let opened = I2pLeg::open(self, peer, port, Caller::SHARED, FirstBytes::NONE)
            .await
            .map_err(super::leg::opened_by_host)?;
        Ok(opened.stream.into_tunnel())
    }

    fn describe(&self) -> String {
        "embedded I2P".into()
    }
}

#[async_trait]
impl I2pLeg for BuiltInLeg {
    fn session_state(&self) -> watch::Receiver<SessionState> {
        self.state.subscribe()
    }

    fn capabilities(&self) -> Capabilities {
        Self::CAPABILITIES
    }

    async fn open(
        &self,
        peer: Peer<'_>,
        port: u16,
        caller: Caller,
        first: FirstBytes<'_>,
    ) -> Result<Dialed, DialError> {
        let peer = self.found(peer).await?;
        // Without a live address there is no session to open on, whether
        // none was made, the leg ended it or the router did.
        let (address, users) = self.current().await.map_err(Gone::no_session)?;
        let opened = match peer {
            Named::Hash(hash) => address.connect_first(hash, port, caller, first).await,
            Named::Destination(destination) => {
                let bytes = base64_decode(destination.as_base64())
                    .map_err(|_| DialError::I2p(Fault::Name(NameFault::Invalid)))?;
                address.connect(&bytes, port, caller, first).await
            }
        };
        Ok(dialed(opened.map_err(failed)?, users))
    }

    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        let (address, users) = self.current().await.map_err(engine)?;
        let listener = address.listen().await.map_err(engine)?;
        Ok(Box::new(Incoming {
            listener: Mutex::new(listener),
            users,
        }))
    }

    async fn bind_datagrams(
        &self,
        port: u16,
        takes: DatagramKinds,
    ) -> Result<Box<dyn I2pDatagrams>, DialError> {
        if let Some(kind) = takes.beyond(router_address::RECEIVES) {
            return Err(super::unsupported_kind(kind));
        }
        let (address, users) = self.current().await.map_err(Gone::no_session)?;
        let bound = address.bind_datagrams(port, takes).await.map_err(failed)?;
        Ok(Box::new(Datagrams {
            leg: self.clone(),
            port: bound,
            _users: users,
        }))
    }
}

impl BuiltInLeg {
    /// What a session on the built-in router does beyond streams: a bound
    /// port sends raw datagrams, Datagram1, Datagram2 and Datagram3
    /// (proposal 160), and takes raw ones and Datagram1.
    pub const CAPABILITIES: Capabilities = Capabilities {
        sends: router_address::SENDS,
        takes: router_address::RECEIVES,
    };
}

// A datagram port of the leg's address, which holds the session in use.
struct Datagrams {
    leg: BuiltInLeg,
    port: DatagramPort,
    _users: Arc<()>,
}

#[async_trait]
impl I2pDatagrams for Datagrams {
    fn port(&self) -> u16 {
        self.port.port()
    }

    fn send(
        &self,
        peer: Peer<'_>,
        to_port: u16,
        sender: Sender,
        payload: &[u8],
    ) -> Result<DestHash, DialError> {
        if payload.len() > router_address::MAX_PAYLOAD {
            return Err(DialError::I2p(Fault::DatagramTooLarge {
                max: router_address::MAX_PAYLOAD,
            }));
        }
        let hash = match self.leg.named(peer)? {
            Named::Hash(hash) => hash,
            Named::Destination(destination) => destination.hash(),
        };
        let sender = match sender {
            Sender::Raw => router_address::Sender::Raw,
            Sender::Repliable => router_address::Sender::Repliable,
            Sender::Signed => router_address::Sender::Signed,
            Sender::Hashed => router_address::Sender::Hashed,
        };
        self.port
            .send(hash, to_port, sender, payload)
            .map_err(failed)?;
        Ok(hash)
    }

    async fn recv(&self) -> Result<Received, DialError> {
        let received = self.port.recv().await.map_err(failed)?;
        Ok(Received {
            kind: received.kind,
            peer: received.peer,
            from_port: received.from_port,
            payload: received.payload,
        })
    }
}

#[async_trait]
impl Inbound for BuiltInLeg {
    async fn listen(
        &self,
        _port: u16,
        _forwarded: bool,
    ) -> Result<Box<dyn InboundListener>, TunnelError> {
        I2pLeg::listen(self).await
    }

    fn forwarding(&self) -> PortForwarding {
        PortForwarding::None
    }

    async fn bind_datagrams(&self, _port: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        Err(super::no_datagrams())
    }
}

struct Incoming {
    listener: Mutex<Listener>,
    users: Arc<()>,
}

#[async_trait]
impl InboundListener for Incoming {
    fn local_addr(&self) -> SocketAddr {
        SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))
    }

    async fn accept(&self) -> Result<Dialed, TunnelError> {
        self.accept_identified().await.map(|(stream, _)| stream)
    }

    async fn accept_identified(&self) -> Result<(Dialed, Option<PeerIdentity>), TunnelError> {
        let (peer, opened) = self.listener.lock().await.accept().await.map_err(engine)?;
        let identity = PeerIdentity::I2p(peer);
        Ok((dialed(opened, self.users.clone()), Some(identity)))
    }
}

fn dialed(opened: Opened, users: Arc<()>) -> Dialed {
    let Opened { stream, read_mark } = opened;
    Dialed {
        stream: DialedStream::Tunnel(Box::new(Held {
            stream,
            _users: users,
        })),
        outcome: Default::default(),
        path: Default::default(),
        peer: None,
        source: None,
        setup: None,
        read_mark: Some(proxy_tunnels::ReadMark::new(move |bytes| {
            read_mark.set(bytes)
        })),
    }
}

// The listener and every live stream keep the session in use.
struct Held {
    stream: Stream,
    _users: Arc<()>,
}

impl AsyncRead for Held {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Held {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}
