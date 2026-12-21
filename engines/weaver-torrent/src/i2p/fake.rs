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
use weaver_tunnel::i2p::session::{
    Capabilities, DatagramKind, DatagramKinds, Fault, FirstBytes, NameFault, NoSessionCause,
    Origin, Received, Sender, Unreached,
};
use weaver_tunnel::i2p::{Destination, I2pDatagrams, LocalSession, Peer, SessionState};
use weaver_tunnel::pipe::{DialError, Dialed, DialedStream, InboundListener, PeerIdentity};

use crate::i2p::dht::wire::Carry;
use crate::network::{DestHash, I2pLeg};
use crate::type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite};

type Halves = (BoxAsyncReadVectored, BoxAsyncWrite);
// A stream opened to an endpoint: its far end, whom it is from, and the
// port it was opened to.
type Incoming = (tokio::io::DuplexStream, DestHash, u16);
type Replies = Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<Received>>>;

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
    // Where its bound datagram ports send, and what they receive; none
    // until a test asks for them, and until then a bind is refused.
    datagrams: Mutex<Option<(mpsc::UnboundedSender<SentDatagram>, Replies)>>,
    /// Datagram ports bound on it.
    pub binds: AtomicUsize,
    // Where a DHT node's ports send and what they take; none until a test
    // asks for them, and until then the leg carries no DHT.
    dht: Mutex<Option<DhtWire>>,
    /// Whom each stream it was asked to open was for, in order.
    pub callers: Mutex<Vec<weaver_tunnel::i2p::session::Caller>>,
    /// What each stream it was asked to open sent first, in order. The
    /// stream delivers it to the peer before anything else, as a router
    /// does from its SYN.
    pub firsts: Mutex<Vec<Vec<u8>>>,
}

/// A datagram an endpoint's port sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SentDatagram {
    pub to: DestHash,
    pub from_port: u16,
    pub to_port: u16,
    pub sender: Sender,
    pub payload: Vec<u8>,
}

/// The far side of an endpoint's datagram ports: what they sent, and the
/// raw replies handed to them.
pub(crate) struct FakeDatagrams {
    sent: mpsc::UnboundedReceiver<SentDatagram>,
    replies: mpsc::UnboundedSender<Received>,
}

impl FakeDatagrams {
    /// The next datagram sent.
    pub async fn next(&mut self) -> SentDatagram {
        self.sent.recv().await.expect("the endpoint is kept")
    }

    /// The next datagram sent, if one was.
    pub fn try_next(&mut self) -> Option<SentDatagram> {
        self.sent.try_recv().ok()
    }

    /// A raw datagram to the bound port, from port `from_port` of `from`.
    pub fn reply(&self, from: DestHash, from_port: u16, payload: &[u8]) {
        let _ = self.replies.send(Received {
            kind: weaver_i2p_proto::session::DatagramKind::Raw,
            peer: Origin::Known(from),
            from_port,
            payload: bytes::Bytes::copy_from_slice(payload),
        });
    }
}

/// A datagram a DHT node's ports sent, as the node it went to takes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SentDht {
    pub to: DestHash,
    pub from_port: u16,
    pub to_port: u16,
    pub carry: Carry,
    pub payload: Vec<u8>,
}

impl SentDht {
    /// The I2CP protocol it travels as: 17 repliable, 18 raw.
    pub fn protocol(&self) -> u8 {
        match self.carry {
            Carry::Repliable => 17,
            Carry::Raw => 18,
        }
    }
}

/// The far side of an endpoint's DHT ports: what they sent, and the
/// datagrams handed to them.
pub(crate) struct FakeDht {
    sent: mpsc::UnboundedReceiver<SentDht>,
    refused: mpsc::UnboundedReceiver<SentDht>,
    queries: mpsc::UnboundedSender<Received>,
    replies: mpsc::UnboundedSender<Received>,
    bound: Arc<Mutex<Option<u16>>>,
    refusing: Arc<Mutex<Option<Fault>>>,
    unsent: Arc<Mutex<Option<Fault>>>,
}

// The endpoint's side of the DHT ports: what they send to, the queue of
// each, and the query port bound.
#[derive(Clone)]
struct DhtWire {
    sent: mpsc::UnboundedSender<SentDht>,
    refused: mpsc::UnboundedSender<SentDht>,
    queries: Replies,
    replies: Replies,
    bound: Arc<Mutex<Option<u16>>>,
    /// The router's answer to a bind of the query port, while one is set.
    refusing: Arc<Mutex<Option<Fault>>>,
    /// The router's answer to each send, while one is set.
    unsent: Arc<Mutex<Option<Fault>>>,
}

impl FakeDht {
    /// The next datagram sent.
    pub async fn next(&mut self) -> SentDht {
        self.sent.recv().await.expect("the endpoint is kept")
    }

    /// The next datagram sent, if one was.
    pub fn try_next(&mut self) -> Option<SentDht> {
        self.sent.try_recv().ok()
    }

    /// The next datagram whose send was refused.
    pub async fn next_refused(&mut self) -> SentDht {
        self.refused.recv().await.expect("the endpoint is kept")
    }

    /// The next datagram whose send was refused, if one was.
    pub fn try_next_refused(&mut self) -> Option<SentDht> {
        self.refused.try_recv().ok()
    }

    /// A datagram to the node, from port `from_port` of `from`: a
    /// repliable one to its query port, a raw one to the port after.
    pub fn deliver(&self, from: DestHash, from_port: u16, carry: Carry, payload: &[u8]) {
        self.deliver_from(Origin::Known(from), from_port, carry, payload)
    }

    /// As [`Self::deliver`], from garlic that may name no sender.
    pub fn deliver_from(&self, from: Origin, from_port: u16, carry: Carry, payload: &[u8]) {
        let (port, kind) = match carry {
            Carry::Repliable => (&self.queries, DatagramKind::Datagram1),
            Carry::Raw => (&self.replies, DatagramKind::Raw),
        };
        let _ = port.send(Received {
            kind,
            peer: from,
            from_port,
            payload: bytes::Bytes::copy_from_slice(payload),
        });
    }

    /// Each bind of the query port fails with `fault` from now on, or
    /// binds again for none.
    pub fn refuse_binds(&self, fault: Option<Fault>) {
        *self.refusing.lock() = fault;
    }

    /// Each send from the ports fails with `fault` from now on, or is
    /// sent again for none.
    pub fn refuse_sends(&self, fault: Option<Fault>) {
        *self.unsent.lock() = fault;
    }

    /// The query port bound, while the ports are held.
    pub fn bound(&self) -> Option<u16> {
        *self.bound.lock()
    }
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
            datagrams: Mutex::new(None),
            binds: AtomicUsize::new(0),
            dht: Mutex::new(None),
            callers: Mutex::new(Vec::new()),
            firsts: Mutex::new(Vec::new()),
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

    /// The far side of the datagram ports bound from now on. A port bound
    /// before keeps the far side it had; its reads end once that is
    /// dropped.
    pub fn datagrams(&self) -> FakeDatagrams {
        let (sent_tx, sent) = mpsc::unbounded_channel();
        let (replies, replies_rx) = mpsc::unbounded_channel();
        *self.datagrams.lock() = Some((sent_tx, Arc::new(tokio::sync::Mutex::new(replies_rx))));
        FakeDatagrams { sent, replies }
    }

    /// The far side of the DHT ports bound from now on; from now on the
    /// endpoint carries a DHT, as the built-in router's leg does.
    pub fn dht(&self) -> FakeDht {
        let (sent_tx, sent) = mpsc::unbounded_channel();
        let (refused_tx, refused) = mpsc::unbounded_channel();
        let (queries, queries_rx) = mpsc::unbounded_channel();
        let (replies, replies_rx) = mpsc::unbounded_channel();
        let bound = Arc::new(Mutex::new(None));
        let refusing = Arc::new(Mutex::new(None));
        let unsent = Arc::new(Mutex::new(None));
        *self.dht.lock() = Some(DhtWire {
            sent: sent_tx,
            refused: refused_tx,
            queries: Arc::new(tokio::sync::Mutex::new(queries_rx)),
            replies: Arc::new(tokio::sync::Mutex::new(replies_rx)),
            bound: Arc::clone(&bound),
            refusing: Arc::clone(&refusing),
            unsent: Arc::clone(&unsent),
        });
        FakeDht {
            sent,
            refused,
            queries,
            replies,
            bound,
            refusing,
            unsent,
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
        match *self.dht.lock() {
            Some(_) => weaver_tunnel::i2p::BuiltInLeg::CAPABILITIES,
            None => Capabilities::default(),
        }
    }

    async fn open(
        &self,
        peer: Peer<'_>,
        port: u16,
        caller: weaver_tunnel::i2p::session::Caller,
        first: FirstBytes<'_>,
    ) -> Result<Dialed, DialError> {
        self.callers.lock().push(caller);
        self.firsts.lock().push(first.bytes().to_vec());
        let mut stream = self.stream_to(hash_of(peer)?, port).await?;
        tokio::io::AsyncWriteExt::write_all(&mut stream, first.bytes())
            .await
            .map_err(DialError::Destination)?;
        Ok(dialed(stream))
    }

    // A port taking Datagram1 is a DHT node's query port, and one taking
    // raw just after it the node's reply port; any other port is a UDP
    // tracker's.
    async fn bind_datagrams(
        &self,
        port: u16,
        takes: DatagramKinds,
    ) -> Result<Box<dyn I2pDatagrams>, DialError> {
        if let Some(wire) = self.dht.lock().clone() {
            let query = takes == DatagramKinds::NONE.with(DatagramKind::Datagram1);
            let after = wire
                .bound
                .lock()
                .is_some_and(|bound| bound.checked_add(1) == Some(port));
            if let Some(fault) = *wire.refusing.lock()
                && query
            {
                return Err(DialError::I2p(fault));
            }
            if query || (after && takes == DatagramKinds::NONE.with(DatagramKind::Raw)) {
                return Ok(Box::new(FakeDhtPort::new(wire, port, query)));
            }
        }
        self.binds.fetch_add(1, Ordering::Relaxed);
        let Some((sent, replies)) = self.datagrams.lock().clone() else {
            return Err(weaver_tunnel::i2p::unsupported_datagrams());
        };
        Ok(Box::new(FakePort {
            port,
            sent,
            replies,
        }))
    }

    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        Ok(Box::new(FakeListener {
            incoming: Arc::clone(&self.incoming),
            accepted: Arc::clone(&self.accepted),
        }))
    }
}

// The hash a peer names: a `.b32.i2p` name alone of the names.
fn hash_of(peer: Peer<'_>) -> Result<DestHash, DialError> {
    match peer {
        Peer::Hash(hash) => Ok(hash),
        Peer::Destination(destination) => Ok(destination.hash()),
        Peer::Name(name) => weaver_tunnel::i2p::hash_of_b32_host(name)
            .ok_or(DialError::I2p(Fault::Name(NameFault::Unknown))),
    }
}

// One of a DHT node's ports on an endpoint: the query port, which takes
// Datagram1, or the port after it, which takes raw ones.
struct FakeDhtPort {
    port: u16,
    sent: mpsc::UnboundedSender<SentDht>,
    refused: mpsc::UnboundedSender<SentDht>,
    unsent: Arc<Mutex<Option<Fault>>>,
    takes: Replies,
    // The query port's bound slot, cleared when it is dropped.
    bound: Option<Arc<Mutex<Option<u16>>>>,
}

impl FakeDhtPort {
    fn new(wire: DhtWire, port: u16, query: bool) -> Self {
        if query {
            *wire.bound.lock() = Some(port);
        }
        Self {
            port,
            sent: wire.sent,
            refused: wire.refused,
            unsent: wire.unsent,
            takes: if query { wire.queries } else { wire.replies },
            bound: query.then_some(wire.bound),
        }
    }
}

impl Drop for FakeDhtPort {
    fn drop(&mut self) {
        if let Some(bound) = &self.bound {
            *bound.lock() = None;
        }
    }
}

#[async_trait::async_trait]
impl I2pDatagrams for FakeDhtPort {
    fn port(&self) -> u16 {
        self.port
    }

    fn send(
        &self,
        peer: Peer<'_>,
        to_port: u16,
        sender: Sender,
        payload: &[u8],
    ) -> Result<DestHash, DialError> {
        let to = hash_of(peer)?;
        let carry = match sender {
            Sender::Repliable => Carry::Repliable,
            Sender::Raw => Carry::Raw,
            Sender::Signed | Sender::Hashed => panic!("a DHT node sent {sender:?}"),
        };
        let sent = SentDht {
            to,
            from_port: self.port,
            to_port,
            carry,
            payload: payload.to_vec(),
        };
        if let Some(fault) = *self.unsent.lock() {
            let _ = self.refused.send(sent);
            return Err(DialError::I2p(fault));
        }
        let _ = self.sent.send(sent);
        Ok(to)
    }

    async fn recv(&self) -> Result<Received, DialError> {
        self.takes
            .lock()
            .await
            .recv()
            .await
            .ok_or(DialError::I2p(Fault::NoSession(NoSessionCause::Ended)))
    }
}

// A bound datagram port of an endpoint.
struct FakePort {
    port: u16,
    sent: mpsc::UnboundedSender<SentDatagram>,
    replies: Replies,
}

#[async_trait::async_trait]
impl I2pDatagrams for FakePort {
    fn port(&self) -> u16 {
        self.port
    }

    fn send(
        &self,
        peer: Peer<'_>,
        to_port: u16,
        sender: Sender,
        payload: &[u8],
    ) -> Result<DestHash, DialError> {
        let to = hash_of(peer)?;
        let _ = self.sent.send(SentDatagram {
            to,
            from_port: self.port,
            to_port,
            sender,
            payload: payload.to_vec(),
        });
        Ok(to)
    }

    async fn recv(&self) -> Result<Received, DialError> {
        self.replies
            .lock()
            .await
            .recv()
            .await
            .ok_or(DialError::I2p(Fault::NoSession(NoSessionCause::Ended)))
    }
}

impl FakeEndpoint {
    /// A stream to `to`, as the peer at this endpoint opens one.
    pub async fn connect(&self, to: DestHash) -> Result<Halves, DialError> {
        self.stream_to(to, 0)
            .await
            .map(crate::peer_info_reader::tests::halves)
    }

    /// The next stream a peer opened to this endpoint, with its hash.
    pub async fn accept(&self) -> Option<(Halves, DestHash)> {
        let (stream, from, _) = self.incoming.lock().await.recv().await?;
        self.accepted.fetch_add(1, Ordering::Relaxed);
        Some((crate::peer_info_reader::tests::halves(stream), from))
    }

    /// The next stream opened to this endpoint, whole, with the port it
    /// was opened to.
    pub async fn accept_at(&self) -> Option<(tokio::io::DuplexStream, u16)> {
        let (stream, _, port) = self.incoming.lock().await.recv().await?;
        self.accepted.fetch_add(1, Ordering::Relaxed);
        Some((stream, port))
    }

    async fn stream_to(
        &self,
        to: DestHash,
        port: u16,
    ) -> Result<tokio::io::DuplexStream, DialError> {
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
            return Err(DialError::I2p(Fault::NoSession(NoSessionCause::NotOpened)));
        };
        let Some(theirs) = self.net.listening.lock().get(&to).cloned() else {
            return Err(DialError::I2p(Fault::Unreached(Unreached::NotFound)));
        };
        let (ours, their_end) = tokio::io::duplex(1 << 16);
        theirs
            .send((their_end, from, port))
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
        let (stream, from, _) = self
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
