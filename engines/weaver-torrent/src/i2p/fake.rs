// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! In-process I2P endpoints for tests: each has a destination on one shared
//! fake network, and a connect to another's hash opens an in-memory stream
//! its accept takes. A test sets how long a connect takes, makes the next
//! ones fail, takes a destination away or gives a new one.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::{mpsc, watch};

use weaver_tunnel::TunnelError;
use weaver_tunnel::i2p::session::{Capabilities, Fault, NameFault, Unreached};
use weaver_tunnel::i2p::{Destination, LocalSession, Peer, SessionState};
use weaver_tunnel::pipe::{DialError, Dialed, DialedStream, InboundListener, PeerIdentity};

use crate::network::{DestHash, I2pLeg};
use crate::type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite};

type Halves = (BoxAsyncReadVectored, BoxAsyncWrite);
type Incoming = (tokio::io::DuplexStream, DestHash);

/// The fake network endpoints reach each other on.
#[derive(Default, Clone)]
pub(crate) struct FakeI2p {
    listening: Arc<Mutex<HashMap<DestHash, mpsc::UnboundedSender<Incoming>>>>,
}

/// One endpoint of the network.
pub(crate) struct FakeEndpoint {
    net: FakeI2p,
    seed: u8,
    state: watch::Sender<SessionState>,
    incoming_tx: mpsc::UnboundedSender<Incoming>,
    incoming: Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<Incoming>>>,
    delay: Mutex<Duration>,
    failing: Mutex<usize>,
    // While it holds, a connect waits before it opens a stream.
    gate: watch::Sender<bool>,
    // The connects waiting at the gate.
    at_gate: watch::Sender<usize>,
    /// Connects asked of it.
    pub connects: AtomicUsize,
    /// Links it accepted.
    pub accepted: Arc<AtomicUsize>,
}

impl FakeI2p {
    /// Two endpoints on one network, each with a destination.
    pub fn pair() -> (Arc<FakeEndpoint>, Arc<FakeEndpoint>) {
        let net = Self::default();
        (net.endpoint(1), net.endpoint(2))
    }

    /// An endpoint on the network, its destination at generation 1 made from
    /// `seed`.
    pub fn endpoint(&self, seed: u8) -> Arc<FakeEndpoint> {
        let (incoming_tx, incoming) = mpsc::unbounded_channel();
        let endpoint = Arc::new(FakeEndpoint {
            net: self.clone(),
            seed,
            state: watch::Sender::new(SessionState::Down),
            incoming_tx,
            incoming: Arc::new(tokio::sync::Mutex::new(incoming)),
            delay: Mutex::new(Duration::ZERO),
            failing: Mutex::new(0),
            gate: watch::Sender::new(false),
            at_gate: watch::Sender::new(0),
            connects: AtomicUsize::new(0),
            accepted: Arc::default(),
        });
        endpoint.open(1);
        endpoint
    }
}

impl FakeEndpoint {
    /// The destination of generation `generation`. Its hash begins with
    /// `seed`, so endpoints' hashes order as their seeds do, and each
    /// generation is the next such destination.
    pub fn local_at(seed: u8, generation: u64) -> Destination {
        static MADE: std::sync::OnceLock<Mutex<HashMap<(u8, u64), Destination>>> =
            std::sync::OnceLock::new();
        let made = MADE.get_or_init(Mutex::default);
        if let Some(destination) = made.lock().get(&(seed, generation)) {
            return destination.clone();
        }
        let destination = (0u32..)
            .map(weaver_tunnel::i2p::fixture::destination)
            .filter(|destination| destination.hash().as_bytes()[0] == seed)
            .nth(usize::try_from(generation).expect("a small generation"))
            .expect("a destination for each seed");
        made.lock().insert((seed, generation), destination.clone());
        destination
    }

    /// A destination of generation `generation`, in place of the one it has.
    pub fn open(&self, generation: u64) {
        self.close();
        let destination = Self::local_at(self.seed, generation);
        self.net
            .listening
            .lock()
            .insert(destination.hash(), self.incoming_tx.clone());
        self.state.send_replace(SessionState::Up(LocalSession {
            generation,
            destination,
            hybrid_requested: false,
        }));
    }

    /// No destination: no peer reaches it, and it dials none.
    pub fn close(&self) {
        if let SessionState::Up(old) = self.state.send_replace(SessionState::Down) {
            self.net.listening.lock().remove(&old.destination.hash());
        }
    }

    /// Its destination now.
    pub fn hash(&self) -> Option<DestHash> {
        match &*self.state.borrow() {
            SessionState::Up(session) => Some(session.destination.hash()),
            SessionState::Down | SessionState::Creating => None,
        }
    }

    /// Each connect takes `delay` from now on.
    pub fn set_delay(&self, delay: Duration) {
        *self.delay.lock() = delay;
    }

    /// The next `n` connects are refused.
    pub fn fail_next(&self, n: usize) {
        *self.failing.lock() = n;
    }

    /// Connects wait before they open a stream, until
    /// [`Self::release_connects`].
    pub fn hold_connects(&self) {
        self.gate.send_replace(true);
    }

    /// The connects held go on, and those after do not wait.
    pub fn release_connects(&self) {
        self.gate.send_replace(false);
    }

    /// Resolves once `n` connects wait at the gate.
    pub async fn connects_held(&self, n: usize) {
        let _ = self.at_gate.subscribe().wait_for(|held| *held >= n).await;
    }
}

// A connect waiting at the gate, counted until it goes on or is dropped.
struct AtGate<'a>(&'a watch::Sender<usize>);

impl Drop for AtGate<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|held| *held -= 1);
    }
}

fn dialed(stream: tokio::io::DuplexStream) -> Dialed {
    Dialed {
        stream: DialedStream::Tunnel(Box::new(stream)),
        outcome: Arc::default(),
        path: Default::default(),
        peer: None,
        source: None,
        setup: None,
        read_mark: None,
    }
}

#[async_trait::async_trait]
impl I2pLeg for FakeEndpoint {
    fn session_state(&self) -> watch::Receiver<SessionState> {
        self.state.subscribe()
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }

    async fn open(&self, peer: Peer<'_>, _: u16) -> Result<Dialed, DialError> {
        let to = match peer {
            Peer::Hash(hash) => hash,
            Peer::Destination(destination) => destination.hash(),
            Peer::Name(name) => weaver_tunnel::i2p::hash_of_b32_host(name)
                .ok_or(DialError::I2p(Fault::Name(NameFault::Unknown)))?,
        };
        self.stream_to(to).await.map(dialed)
    }

    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        Ok(Box::new(FakeListener {
            incoming: Arc::clone(&self.incoming),
            accepted: Arc::clone(&self.accepted),
        }))
    }
}

impl FakeEndpoint {
    /// A stream to `to`, as the peer at this endpoint opens one.
    pub async fn connect(&self, to: DestHash) -> Result<Halves, DialError> {
        self.stream_to(to)
            .await
            .map(crate::peer_info_reader::tests::halves)
    }

    /// The next stream a peer opened to this endpoint, with its hash.
    pub async fn accept(&self) -> Option<(Halves, DestHash)> {
        let (stream, from) = self.incoming.lock().await.recv().await?;
        self.accepted.fetch_add(1, Ordering::Relaxed);
        Some((crate::peer_info_reader::tests::halves(stream), from))
    }

    async fn stream_to(&self, to: DestHash) -> Result<tokio::io::DuplexStream, DialError> {
        self.connects.fetch_add(1, Ordering::Relaxed);
        let mut gate = self.gate.subscribe();
        if *gate.borrow_and_update() {
            self.at_gate.send_modify(|held| *held += 1);
            let _at_gate = AtGate(&self.at_gate);
            let _ = gate.wait_for(|held| !held).await;
        }
        let delay = *self.delay.lock();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let refused = {
            let mut failing = self.failing.lock();
            let refused = *failing > 0;
            *failing = failing.saturating_sub(1);
            refused
        };
        if refused {
            return Err(DialError::I2p(Fault::Unreached(Unreached::Unanswered)));
        }
        let Some(from) = self.hash() else {
            return Err(DialError::I2p(Fault::NoSession));
        };
        let Some(theirs) = self.net.listening.lock().get(&to).cloned() else {
            return Err(DialError::I2p(Fault::Unreached(Unreached::NotFound)));
        };
        let (ours, their_end) = tokio::io::duplex(1 << 16);
        theirs
            .send((their_end, from))
            .map_err(|_| DialError::I2p(Fault::Unreached(Unreached::Unanswered)))?;
        Ok(ours)
    }
}

// The endpoint's one queue of incoming streams, as a listener.
struct FakeListener {
    incoming: Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<Incoming>>>,
    accepted: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl InboundListener for FakeListener {
    fn local_addr(&self) -> std::net::SocketAddr {
        std::net::SocketAddr::from(([0, 0, 0, 0], 0))
    }

    async fn accept(&self) -> Result<Dialed, TunnelError> {
        self.accept_identified().await.map(|(dialed, _)| dialed)
    }

    async fn accept_identified(&self) -> Result<(Dialed, Option<PeerIdentity>), TunnelError> {
        let (stream, from) = self
            .incoming
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(|| weaver_tunnel::HopFault::Above("closed".into()).engine())?;
        self.accepted.fetch_add(1, Ordering::Relaxed);
        Ok((dialed(stream), Some(PeerIdentity::I2p(from))))
    }
}
