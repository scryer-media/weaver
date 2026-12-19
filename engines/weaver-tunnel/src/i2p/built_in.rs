// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A fresh destination on a specific embedded router. Names, streams
//! and listeners all remain scoped to the same route generation.

use crate::{
    TunnelError, TunnelProvider, TunnelStream,
    endpoint::DatagramSocket,
    i2p::{
        Destination, DestinationHash, I2pLeg, I2pSessionOptions, LocalSession, SessionState,
        TunnelShape, base64_decode,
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
    sync::{Arc, Mutex as SyncMutex},
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::{Mutex, watch},
    task::JoinHandle,
};
use weaver_i2p_router::{
    DestHash, Opened, Stream,
    address::{AddressHandle, Error, Listener, Options, RouterHandle, Shape, Unreached},
    names::Names,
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

#[derive(Clone)]
pub struct BuiltInLeg {
    router: RouterHandle,
    names: Arc<SyncMutex<Names>>,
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

fn engine(error: Error) -> TunnelError {
    TunnelError::Engine(error.to_string())
}

fn failed(error: Error) -> DialError {
    match error {
        Error::Open(Unreached::Unanswered) => DialError::Timeout {
            stage: "I2P stream open".into(),
        },
        Error::Open(
            Unreached::NotFound | Unreached::NoReply | Unreached::Refused(_) | Unreached::NoTunnels,
        )
        | Error::Unreachable
        | Error::Name(_) => DialError::Destination(io::Error::other(error)),
        Error::Down
        | Error::Settings
        | Error::Busy
        | Error::Sessions
        | Error::Records
        | Error::Listener
        | Error::Random => DialError::Egress(io::Error::other(error)),
    }
}

fn refused(error: Error, port: u16) -> TunnelError {
    match error {
        Error::Open(_) | Error::Unreachable | Error::Name(_) => TunnelError::Dial {
            host: "I2P destination".into(),
            port,
            detail: error.to_string(),
        },
        Error::Down
        | Error::Settings
        | Error::Busy
        | Error::Sessions
        | Error::Records
        | Error::Listener
        | Error::Random => engine(error),
    }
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

impl BuiltInLeg {
    pub fn new(router: RouterHandle, options: I2pSessionOptions) -> Result<Self, TunnelError> {
        let names = Arc::new(SyncMutex::new(router.names().map_err(engine)?));
        Ok(Self::with_names(router, options, names))
    }

    pub fn with_names(
        router: RouterHandle,
        options: I2pSessionOptions,
        names: Arc<SyncMutex<Names>>,
    ) -> Self {
        Self {
            router,
            names,
            options: Options {
                inbound: shape(options.inbound),
                outbound: shape(options.outbound),
            },
            state: watch::Sender::new(SessionState::Down),
            life: Arc::new(Mutex::new(Life::default())),
            shutdown: watch::Sender::new(false),
        }
    }

    async fn current(&self) -> Result<(AddressHandle, Arc<()>), Error> {
        let life = self.life.lock().await;
        if *self.shutdown.borrow() {
            return Err(Error::Down);
        }
        let active = life.active.as_ref().ok_or(Error::Down)?;
        active.address.local()?;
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
            return Err(engine(Error::Down));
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
            _=shutdown.changed()=>Err(Error::Down),
            result=self.router.open_address(self.options)=>result,
        }
        .and_then(|address| {
            let (bytes, _) = address.local()?;
            let destination = Destination::from_bytes(bytes).map_err(|_| Error::Down)?;
            Ok((address, destination))
        });
        let (address, destination) = opened.map_err(engine)?;
        life.generation += 1;
        let generation = life.generation;
        self.state.send_replace(SessionState::Up(LocalSession {
            generation,
            destination,
            hybrid_requested: true,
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
            .then(|| TunnelError::Engine(super::SESSION_CREATING.to_owned()))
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

    async fn dial(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, TunnelError> {
        let peer = self
            .names
            .lock()
            .map_err(|_| engine(Error::Down))?
            .resolve(host)
            .map_err(|error| refused(error.into(), port))?;
        self.prepare().await?;
        let (address, users) = self.current().await.map_err(engine)?;
        let stream = address
            .connect_hash(peer, 0)
            .await
            .map_err(|error| refused(error, port))?
            .stream;
        Ok(Box::new(Held {
            stream,
            _users: users,
        }))
    }

    fn describe(&self) -> String {
        "embedded I2P".into()
    }
}

#[async_trait]
impl I2pLeg for BuiltInLeg {
    fn check_tracker_name(&self, host: &str) -> Result<(), super::UnknownTrackerName> {
        if let Ok(names) = self.names.lock()
            && matches!(
                names.resolve(host),
                Err(weaver_i2p_router::names::Error::UnknownName)
            )
        {
            return Err(super::UnknownTrackerName);
        }
        Ok(())
    }

    fn session_state(&self) -> watch::Receiver<SessionState> {
        self.state.subscribe()
    }

    async fn connect(&self, destination: &Destination) -> Result<Dialed, DialError> {
        let (address, users) = self.current().await.map_err(failed)?;
        let bytes = base64_decode(destination.as_base64())
            .map_err(|_| failed(Error::Name(weaver_i2p_router::names::Error::Invalid)))?;
        let opened = address.connect(&bytes, 0).await.map_err(failed)?;
        Ok(dialed(opened, users))
    }

    async fn connect_hash(&self, hash: DestinationHash) -> Result<Dialed, DialError> {
        let (address, users) = self.current().await.map_err(failed)?;
        let opened = address
            .connect_hash(DestHash::new(hash.0), 0)
            .await
            .map_err(failed)?;
        Ok(dialed(opened, users))
    }

    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        let (address, users) = self.current().await.map_err(engine)?;
        let listener = address.listen().await.map_err(engine)?;
        Ok(Box::new(Incoming {
            listener: Mutex::new(listener),
            users,
        }))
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
        let identity = PeerIdentity::I2p(DestinationHash(*peer.as_bytes()));
        Ok((dialed(opened, self.users.clone()), Some(identity)))
    }
}

fn dialed(opened: Opened, users: Arc<()>) -> Dialed {
    let Opened { stream, read_mark } = opened;
    drop(read_mark);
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
