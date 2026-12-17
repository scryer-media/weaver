// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Test-only bridge to the shared leg contract. Session and stream calls
//! cross the same address queues as a route consumer.

use super::{AddressHandle, Error, Listener, Options, RouterHandle, Shape, loopback::Network};
use crate::{DestHash, Stream, budget::Budget, names::Names};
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
use weaver_tunnel::{
    TunnelError, TunnelProvider, TunnelStream,
    i2p::{
        Destination, DestinationHash, I2pLeg, I2pSessionOptions, LocalSession, SessionState,
        TunnelShape, base64_decode,
        contract::{I2pNetwork, LegUnderTest},
    },
    pipe::{DialError, Dialed, DialedStream, InboundListener, PeerIdentity},
};

weaver_tunnel::i2p_leg_contract!(Harness::new());

struct Harness {
    network: Network,
    names: Arc<SyncMutex<Names>>,
}

impl Harness {
    fn new() -> Self {
        let names = Names::new(&Budget::new(64).unwrap()).unwrap();
        Self {
            network: Network::new(),
            names: Arc::new(SyncMutex::new(names)),
        }
    }
}

fn shape(value: TunnelShape) -> Shape {
    Shape {
        quantity: value.quantity(),
        length: value.length(),
        variance: value.length_variance(),
    }
}

fn observed(value: Shape) -> TunnelShape {
    TunnelShape::new(
        value.quantity.into(),
        value.length.into(),
        value.variance.into(),
    )
    .unwrap()
}

#[async_trait]
impl I2pNetwork for Harness {
    fn leg(&self, options: I2pSessionOptions) -> LegUnderTest {
        let route = Arc::new(Leg {
            router: self.network.handle(),
            names: self.names.clone(),
            options: Options {
                inbound: shape(options.inbound),
                outbound: shape(options.outbound),
            },
            state: watch::Sender::new(SessionState::Down),
            life: Arc::new(Mutex::new(Life::default())),
        });
        LegUnderTest {
            leg: route.clone(),
            route,
        }
    }

    fn hold_sessions(&self, hold: bool) {
        self.network.hold_sessions(hold);
    }

    fn set_available(&self, available: bool) {
        self.network.set_available(available);
    }

    fn add_name(&self, name: &str, destination: Destination) {
        self.names
            .lock()
            .unwrap()
            .set(name, DestHash::new(destination.hash().0))
            .unwrap();
    }

    fn sessions_asked(&self) -> Vec<I2pSessionOptions> {
        self.network
            .sessions_asked()
            .into_iter()
            .map(|options| I2pSessionOptions {
                inbound: observed(options.inbound),
                outbound: observed(options.outbound),
            })
            .collect()
    }

    async fn accepting(&self, hash: DestinationHash) {
        self.network.accepting(DestHash::new(hash.0), true).await;
    }

    async fn not_accepting(&self, hash: DestinationHash) {
        self.network.accepting(DestHash::new(hash.0), false).await;
    }

    fn end_sessions(&self) {
        self.network.end_sessions();
    }
}

#[derive(Clone)]
struct Leg {
    router: RouterHandle,
    names: Arc<SyncMutex<Names>>,
    options: Options,
    state: watch::Sender<SessionState>,
    life: Arc<Mutex<Life>>,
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
        self.monitor.abort();
    }
}

fn engine(error: Error) -> TunnelError {
    TunnelError::Engine(error.to_string())
}

fn failed(error: Error) -> DialError {
    match error {
        Error::Unreachable | Error::Name(_) => DialError::Destination(io::Error::other(error)),
        _ => DialError::Egress(io::Error::other(error)),
    }
}

fn refused(error: Error, port: u16) -> TunnelError {
    match error {
        Error::Unreachable | Error::Name(_) => TunnelError::Dial {
            host: "I2P destination".into(),
            port,
            detail: error.to_string(),
        },
        _ => engine(error),
    }
}

impl Leg {
    async fn current(&self) -> Result<(AddressHandle, Arc<()>), Error> {
        let life = self.life.lock().await;
        let active = life.active.as_ref().ok_or(Error::Down)?;
        active.address.local()?;
        Ok((active.address.clone(), active.users.clone()))
    }

    async fn stop(&self, only_unused: bool) -> bool {
        let mut life = self.life.lock().await;
        if only_unused
            && life
                .active
                .as_ref()
                .is_some_and(|a| Arc::strong_count(&a.users) > 1)
        {
            return false;
        }
        if let Some(mut active) = life.active.take() {
            active.monitor.abort();
            let _ = (&mut active.monitor).await;
        }
        self.state.send_replace(SessionState::Down);
        true
    }
}

#[async_trait]
impl TunnelProvider for Leg {
    async fn prepare(&self) -> Result<(), TunnelError> {
        let mut life = self.life.lock().await;
        if life
            .active
            .as_ref()
            .is_some_and(|a| a.address.local().is_ok())
        {
            return Ok(());
        }
        life.active = None;
        self.state.send_replace(SessionState::Creating);
        let opened = self
            .router
            .open_address(self.options)
            .await
            .and_then(|address| {
                let (bytes, _) = address.local()?;
                let destination = Destination::from_bytes(bytes).map_err(|_| Error::Down)?;
                Ok((address, destination))
            });
        let (address, destination) = opened.map_err(|error| {
            self.state.send_replace(SessionState::Down);
            engine(error)
        })?;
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

    fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
        Some(Arc::new(self.clone()))
    }

    async fn shutdown(&self) {
        self.stop(false).await;
    }

    async fn retire(&self) {
        self.stop(false).await;
    }

    async fn retire_unused(&self) -> bool {
        self.stop(true).await
    }

    async fn dial(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, TunnelError> {
        let (address, users) = self.current().await.map_err(engine)?;
        let peer = self
            .names
            .lock()
            .unwrap()
            .resolve(host)
            .map_err(|error| refused(error.into(), port))?;
        let stream = address
            .connect_hash(peer, 0)
            .await
            .map_err(|error| refused(error, port))?;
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
impl I2pLeg for Leg {
    fn session_state(&self) -> watch::Receiver<SessionState> {
        self.state.subscribe()
    }

    async fn connect(&self, destination: &Destination) -> Result<Dialed, DialError> {
        let (address, users) = self.current().await.map_err(failed)?;
        let bytes = base64_decode(destination.as_base64())
            .map_err(|_| failed(Error::Name(crate::names::Error::Invalid)))?;
        let stream = address.connect(&bytes, 0).await.map_err(failed)?;
        Ok(dialed(stream, users))
    }

    async fn connect_hash(&self, hash: DestinationHash) -> Result<Dialed, DialError> {
        let (address, users) = self.current().await.map_err(failed)?;
        let stream = address
            .connect_hash(DestHash::new(hash.0), 0)
            .await
            .map_err(failed)?;
        Ok(dialed(stream, users))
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
        let (peer, stream) = self.listener.lock().await.accept().await.map_err(engine)?;
        let identity = PeerIdentity::I2p(DestinationHash(*peer.as_bytes()));
        Ok((dialed(stream, self.users.clone()), Some(identity)))
    }
}

fn dialed(stream: Stream, users: Arc<()>) -> Dialed {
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
