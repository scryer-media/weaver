// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! All sockets and both clocks are local to a Simulation. A scripted
//! datagram fault below operates on ciphertext, outside the endpoint.

use super::*;
use crate::{
    AddressSource, BoxFuture, Capabilities, FamilyCaps, Listener, MayOpen, ROUTER_INFO_MAX,
    RouteFault, RouteKey, Routed, RouterHash, RouterNet, Stream,
    budget::Budget,
    directory::Verified,
    recovery::tests::test_identity,
    sim::{SimEnv, SimNet, Simulation},
    tcp::{Limits, record::I2P},
};
use base64::Engine;
use bytes::Bytes;
use std::{
    io,
    net::IpAddr,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    task::{Context, Poll, Wake, Waker},
    time::UNIX_EPOCH,
};
use tokio::sync::watch;
use weaver_i2p_proto::{
    i2np::{Header, Message, MessageType},
    noise::X25519,
    record::{LocalAddress, LocalRouterInfo},
    ssu2::packet::Block,
};

const KEY: RouteKey = RouteKey([42; 32]);

impl Link {
    fn queue(&mut self, env: &impl Env, bytes: Bytes) -> Result<()> {
        self.queue_frame(env, &bytes, crate::relay::Priority::Own, None)
    }
}

impl crate::tunnels::sealed::Authenticated for Link {}

/// A link that carries tunnel traffic itself, with no router driver.
impl crate::tunnels::Transport for Link {
    fn generation(&self) -> crate::Generation {
        self.generation()
    }
    fn peer(&self) -> RouterHash {
        self.peer()
    }
    fn enqueue(
        &mut self,
        env: &impl Env,
        wire: Vec<u8>,
    ) -> std::result::Result<(), crate::tunnels::Error> {
        self.enqueue_shared(env, &wire.into())
    }
    fn enqueue_shared(
        &mut self,
        env: &impl Env,
        wire: &Bytes,
    ) -> std::result::Result<(), crate::tunnels::Error> {
        self.queue(env, wire.clone())
            .map_err(|_| crate::tunnels::Error::Full)
    }
}

fn world() -> Simulation {
    Simulation::new(UNIX_EPOCH + Duration::from_secs(1_750_000_000))
}

fn address(host: u8) -> SocketAddr {
    SocketAddr::from(([10, 77, 191, host], 19555))
}

fn caps(addr: SocketAddr, max: u16, inbound: bool) -> FamilyCaps {
    FamilyCaps {
        udp_payload_max: Some(max),
        inbound: inbound.then_some((addr, AddressSource::Forwarded)),
        ..Default::default()
    }
}

#[derive(Default)]
struct Fault {
    fail_send: AtomicBool,
    fail_recv: AtomicBool,
    inject: AtomicBool,
    // Precede every batch with a forged copy of its first datagram.
    forge: AtomicBool,
    rebind: AtomicBool,
    size: AtomicUsize,
    // The OS refuses the next datagram to host 2 at least this long, as
    // too large for its path; zero refuses none.
    oversize: AtomicUsize,
}

struct Network {
    net: SimNet,
    fault: Arc<Fault>,
}

impl RouterNet for Network {
    fn capabilities(&self) -> watch::Receiver<Capabilities> {
        self.net.capabilities()
    }
    fn connect(
        &self,
        to: SocketAddr,
    ) -> BoxFuture<'_, std::result::Result<Routed<Stream>, RouteFault>> {
        self.net.connect(to)
    }
    fn listen(&self) -> BoxFuture<'_, MayOpen<dyn Listener>> {
        self.net.listen()
    }
    fn udp(&self, family: Family) -> BoxFuture<'_, MayOpen<dyn Datagrams>> {
        Box::pin(async move {
            Ok(self.net.udp(family).await?.map(|socket| Routed {
                generation: socket.generation,
                value: Box::new(FaultSocket(socket.value, self.fault.clone()))
                    as Box<dyn Datagrams>,
            }))
        })
    }
}

struct FaultSocket(Box<dyn Datagrams>, Arc<Fault>);

impl Datagrams for FaultSocket {
    fn poll_send(
        &self,
        cx: &mut Context<'_>,
        batch: &[Outgoing<'_>],
    ) -> Poll<std::result::Result<usize, crate::SendError>> {
        if self.1.fail_send.swap(false, Ordering::Relaxed) {
            return Poll::Ready(Err(io::ErrorKind::NetworkUnreachable.into()));
        }
        let least = self.1.oversize.load(Ordering::Relaxed);
        if let Some(at) = batch
            .iter()
            .position(|d| least != 0 && d.to == address(2) && d.payload.len() >= least)
        {
            if at == 0 {
                self.1.oversize.store(0, Ordering::Relaxed);
                return Poll::Ready(Err(crate::SendError::Oversize { sent: 0 }));
            }
            return self.0.poll_send(cx, &batch[..at]);
        }
        if self.1.rebind.load(Ordering::Relaxed) {
            let mut mapped = batch.to_vec();
            for item in &mut mapped {
                if item.to == address(3) {
                    item.to = address(1);
                }
            }
            return self.0.poll_send(cx, &mapped);
        }
        if !self.1.inject.swap(false, Ordering::Relaxed) && !self.1.forge.load(Ordering::Relaxed) {
            return self.0.poll_send(cx, batch);
        }
        let packet = batch[0];
        let mut forged = packet.payload.to_vec();
        // Keep the protected header and both masking samples intact.
        forged[16] ^= 1;
        self.1.size.store(forged.len(), Ordering::Relaxed);
        let group = [
            Outgoing {
                to: packet.to,
                payload: &forged,
            },
            packet,
            packet,
        ];
        assert!(matches!(self.0.poll_send(cx, &group), Poll::Ready(Ok(3))));
        Poll::Ready(Ok(1))
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        into: &mut [&mut [u8]],
        received: &mut [Received],
    ) -> Poll<io::Result<usize>> {
        if self.1.fail_recv.swap(false, Ordering::Relaxed) {
            return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
        }
        let poll = self.0.poll_recv(cx, into, received);
        if let Poll::Ready(Ok(n)) = poll
            && self.1.rebind.load(Ordering::Relaxed)
        {
            for item in &mut received[..n] {
                if item.from == address(1) {
                    item.from = address(3)
                }
            }
        }
        poll
    }
}

// A published SSU2 address for the ordinary token request path. The
// outbound-only client uses the actual hidden record from recovery.
fn published(env: &mut impl Env, addr: SocketAddr) -> (Bytes, X25519, (X25519, [u8; 32])) {
    let mut keys = [[0; 32]; 6];
    for key in &mut keys {
        env.fill(key);
    }
    let [ntcp, ssu, intro, seed, pad, enc] = keys;
    let tcp = X25519::new(&ntcp).unwrap();
    let udp = X25519::new(&ssu).unwrap();
    let tcp_public = I2P.encode(tcp.public_key().unwrap());
    let udp_public = I2P.encode(udp.public_key().unwrap());
    let intro_text = I2P.encode(intro);
    let host = addr.ip().to_string();
    let port = addr.port().to_string();
    let mut buf = [0; ROUTER_INFO_MAX];
    let wire = LocalRouterInfo {
        published_ms: tcp::wall(env).unwrap(),
        encryption_key: &X25519::new(&enc).unwrap().public_key().unwrap(),
        padding: &pad,
        addresses: &[
            LocalAddress {
                cost: 3,
                transport: b"NTCP2",
                options: &[(b"s", tcp_public.as_bytes()), (b"v", b"2")],
            },
            LocalAddress {
                cost: 14,
                transport: b"SSU2",
                options: &[
                    (b"host", host.as_bytes()),
                    (b"i", intro_text.as_bytes()),
                    (b"mtu", b"1500"),
                    (b"port", port.as_bytes()),
                    (b"pq", b"4,3"),
                    (b"s", udp_public.as_bytes()),
                    (b"v", b"2"),
                ],
            },
        ],
        options: &[
            (b"caps", b"LR"),
            (b"netId", b"77"),
            (b"router.version", b"0.9.71"),
        ],
    }
    .sign(&seed, &mut buf)
    .unwrap();
    (Bytes::copy_from_slice(wire), tcp, (udp, intro))
}

struct Node {
    env: SimEnv,
    net: Arc<Network>,
    tcp: Tcp,
    info: Verified,
    keys: (X25519, [u8; 32]),
}

impl Node {
    async fn new(sim: &Simulation, host: u8, max: u16, public: bool) -> Self {
        Self::seeded(sim, host, max, public, u64::from(host)).await
    }

    async fn seeded(sim: &Simulation, host: u8, max: u16, public: bool, seed: u64) -> Self {
        Self::at(sim, address(host), max, public, host != 1, seed).await
    }

    async fn at(
        sim: &Simulation,
        addr: SocketAddr,
        max: u16,
        public: bool,
        inbound: bool,
        seed: u64,
    ) -> Self {
        let mut env = sim.env(seed);
        let net = Arc::new(Network {
            net: sim.router(addr, KEY, caps(addr, max, inbound)),
            fault: Arc::default(),
        });
        let (signed, tcp, keys) = if public {
            published(&mut env, addr)
        } else {
            test_identity(&mut env, &net.capabilities().borrow())
        };
        let info = Verified::parse(signed.clone(), tcp::wall(&env).unwrap()).unwrap();
        let tcp = Tcp::new(
            net.clone(),
            KEY,
            &env,
            Budget::new(64).unwrap(),
            Limits::default(),
            signed,
            tcp,
        )
        .await
        .unwrap();
        Self {
            env,
            net,
            tcp,
            info,
            keys,
        }
    }

    async fn open(self) -> Peer {
        let hub = Hub::open(
            &self.tcp,
            Family::V4,
            8,
            self.info.wire().clone(),
            self.keys,
        )
        .await
        .unwrap()
        .unwrap();
        Peer {
            hub,
            env: self.env,
            info: self.info,
            net: self.net,
        }
    }
}

impl Socket {
    /// Receives one batch and hands it to `accept` as the hub does.
    pub(crate) async fn receive(
        &mut self,
        env: &impl Env,
        accept: impl FnMut(SocketAddr, &mut [u8], &Gates<'_>) -> Option<Gate>,
    ) -> Result<usize> {
        let Ready::Received(count) = self.drive(env, &[], true).await? else {
            return Err(Error::Packet);
        };
        Ok(self.deliver(count, env.now(), accept))
    }
}

struct Peer {
    hub: Hub,
    env: SimEnv,
    info: Verified,
    net: Arc<Network>,
}

impl Peer {
    async fn connected(&mut self) -> Result<(u64, Option<Verified>)> {
        match self.hub.next(&mut self.env).await? {
            Event::Connected { id, inbound } => Ok((id, inbound)),
            Event::Ended { reason, .. } => Err(reason),
            _ => panic!("unexpected event before authentication"),
        }
    }

    async fn message(&mut self, link: u64, expected: &Bytes) {
        let Event::Messages { id, batch } = self.hub.next(&mut self.env).await.unwrap() else {
            panic!("expected data");
        };
        assert_eq!(id, link);
        assert_eq!(batch.len(), 1);
        assert_eq!(&batch[0].bytes, expected);
    }
}

fn message(env: &impl Env, id: u32) -> Bytes {
    sized(env, id, 4096)
}

fn sized(env: &impl Env, id: u32, len: u32) -> Bytes {
    let mut payload = len.to_be_bytes().to_vec();
    payload.resize(len as usize + 4, id as u8);
    Message {
        kind: MessageType::Data,
        id,
        payload: &payload,
        expiration_ms: tcp::wall(env).unwrap() + 60_000,
    }
    .encode(Header::Short, 65535)
    .unwrap()
    .into()
}

#[tokio::test]
async fn a_data_packet_delivered_twice_reaches_the_peer_once() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1472, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1472, true).await.open().await;
    b.hub.allow_incoming(true);
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    a.hub.flush(&mut a.env).await.unwrap();
    let ((left, _), (right, _)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    let first = message(&a.env, 1);
    a.hub
        .writable(left)
        .unwrap()
        .queue(&a.env, first.clone())
        .unwrap();
    // Every packet of the first message arrives twice.
    a.net.net.duplicate_datagrams(usize::MAX);
    a.hub.flush(&mut a.env).await.unwrap();
    a.net.net.duplicate_datagrams(0);
    let before = b.hub.discarded_bytes();
    b.message(right, &first).await;
    let second = message(&a.env, 2);
    a.hub
        .writable(left)
        .unwrap()
        .queue(&a.env, second.clone())
        .unwrap();
    a.hub.flush(&mut a.env).await.unwrap();
    // The next event is the second message, not a copy of the first.
    b.message(right, &second).await;
    assert!(b.hub.discarded_bytes() > before);
    let reply = message(&b.env, 3);
    b.hub
        .writable(right)
        .unwrap()
        .queue(&b.env, reply.clone())
        .unwrap();
    b.hub.flush(&mut b.env).await.unwrap();
    a.message(left, &reply).await;
    assert!(b.hub.link(right).is_ok() && a.hub.link(left).is_ok());
}

#[tokio::test]
async fn published_peer_retries_lost_token_negotiates_and_rejects_forgery_and_replay() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1472, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1472, true).await.open().await;
    b.hub.allow_incoming(true);
    let opening = a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    assert!(matches!(
        a.hub.start_connect(&mut a.env, &b.info, None),
        Err(Error::Full)
    ));
    a.net.net.next_packet(None);
    a.hub.flush(&mut a.env).await.unwrap();
    sim.advance(Duration::from_secs(1));
    let ((left, remote), (right, peer)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    assert_eq!(left, opening);
    assert!(remote.is_none());
    assert_eq!(peer.unwrap().wire(), a.info.wire());
    assert_eq!(a.hub.id(b.info.hash()), Some(left));
    assert_eq!(b.hub.id(a.info.hash()), Some(right));
    assert_eq!(a.hub.link(left).unwrap().observed(), Some(address(1)));
    assert_eq!(a.hub.link(left).unwrap().version(), 4);
    let metrics = &a.hub.link(left).unwrap().shared.metrics;
    assert_eq!(metrics.udp.count(), 1);
    assert_eq!(metrics.resends(), 1);
    assert!(metrics.resend_bytes() > 0);
    // The one resend is the lost handshake packet.
    assert_eq!(metrics.handshake_resends(), (1, metrics.resend_bytes()));
    let framing = metrics.framing().1;
    assert_eq!(b.hub.link(right).unwrap().version(), 4);
    assert_eq!(a.hub.link(left).unwrap().peer(), b.info.hash());
    assert_eq!(b.hub.link(right).unwrap().remote(), address(1));

    let before = b.hub.discarded_bytes();
    let budget = b.hub.link(right).unwrap().shared.budget.clone();
    let pending_ack = budget.used(Class::Links);
    a.net.fault.inject.store(true, Ordering::Relaxed);
    let request = message(&a.env, 1);
    a.hub
        .writable(left)
        .unwrap()
        .queue(&a.env, request.clone())
        .unwrap();
    a.hub.flush(&mut a.env).await.unwrap();
    b.message(right, &request).await;
    // The saved final handshake packet is no longer needed.
    assert!(budget.used(Class::Links) < pending_ack);
    assert!(a.hub.link(left).unwrap().shared.metrics.framing().1 > framing);
    let size = a.net.fault.size.load(Ordering::Relaxed);
    assert!(size > 40);
    assert_eq!(b.hub.discarded_bytes() - before, 2 * size as u64);

    let response = message(&b.env, 2);
    b.hub
        .writable(right)
        .unwrap()
        .queue(&b.env, response.clone())
        .unwrap();
    b.hub.flush(&mut b.env).await.unwrap();
    a.message(left, &response).await;
    // Both arrive in one batch. A command for a dead link cannot reach
    // the driver before the close event.
    b.hub
        .control(&b.env, right, &[Block::RelayTagRequest])
        .unwrap();
    b.hub
        .control(
            &b.env,
            right,
            &[Block::Termination {
                received: 0,
                reason: weaver_i2p_proto::termination::Termination::DataAead,
                data: &[],
            }],
        )
        .unwrap();
    b.hub.flush(&mut b.env).await.unwrap();
    assert!(
        matches!(a.hub.next(&mut a.env).await,Ok(Event::Ended{id,reason:Error::Closed(weaver_i2p_proto::termination::Termination::DataAead)}) if id==left)
    );
    assert!(a.hub.id(b.info.hash()).is_none());
}

#[tokio::test]
async fn unauthenticated_datagrams_leave_an_outbound_handshake_waiting() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1472, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1472, true).await.open().await;
    b.hub.allow_incoming(true);
    // Each Retry and SessionCreated reaches the initiator first as a copy
    // with a corrupted header, from the responder's own endpoint.
    b.net.fault.forge.store(true, Ordering::Relaxed);
    let opening = a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    let ((left, _), (right, _)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    assert_eq!(left, opening);
    assert_eq!(a.hub.id(b.info.hash()), Some(left));
    assert_eq!(b.hub.id(a.info.hash()), Some(right));
}

#[tokio::test]
async fn a_received_termination_is_answered_with_termination_received() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1472, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1472, true).await.open().await;
    b.hub.allow_incoming(true);
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    let ((left, _), (right, _)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    b.hub
        .control(
            &b.env,
            right,
            &[Block::Termination {
                received: 0,
                reason: weaver_i2p_proto::termination::Termination::Normal,
                data: &[],
            }],
        )
        .unwrap();
    b.hub.flush(&mut b.env).await.unwrap();
    assert!(
        matches!(a.hub.next(&mut a.env).await, Ok(Event::Ended { id, reason: Error::Closed(weaver_i2p_proto::termination::Termination::Normal) }) if id == left)
    );
    a.hub.flush(&mut a.env).await.unwrap();
    assert!(
        matches!(b.hub.next(&mut b.env).await, Ok(Event::Ended { id, reason: Error::Closed(weaver_i2p_proto::termination::Termination::Received) }) if id == right)
    );
    // "Termination received" is not answered.
    b.hub.flush(&mut b.env).await.unwrap();
    assert!(a.hub.id(b.info.hash()).is_none());
    assert!(b.hub.id(a.info.hash()).is_none());
}

#[tokio::test]
async fn routers_at_the_smallest_ip_mtu_complete_a_handshake_and_publish_it() {
    let sim = world();
    // An IPv4 path with an IP MTU of 1280 carries 1252-byte payloads; the
    // simulation drops any datagram larger than that.
    let mut a = Node::new(&sim, 1, 1252, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1252, true).await.open().await;
    let published =
        record::endpoint(&b.info, Limit::route(Family::V4, 1252).unwrap(), None).unwrap();
    assert_eq!(published.limit.mtu(), 1280);
    assert_eq!(published.target.version, 3);
    b.hub.allow_incoming(true);
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    let ((left, _), (right, peer)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    assert_eq!(peer.unwrap().hash(), a.info.hash());
    let bytes = message(&b.env, 7);
    b.hub
        .writable(right)
        .unwrap()
        .queue(&b.env, bytes.clone())
        .unwrap();
    b.hub.flush(&mut b.env).await.unwrap();
    a.message(left, &bytes).await;
}

#[tokio::test]
async fn a_new_token_in_session_created_is_held_for_the_next_session() {
    use weaver_i2p_proto::ssu2::{handshake as hs, packet};
    let sim = world();
    let mut a = Node::new(&sim, 1, 1472, false).await.open().await;
    // b answers by hand, as a peer that puts its New Token in Session
    // Created rather than after Session Confirmed.
    let b = Node::new(&sim, 2, 1472, true).await;
    let mut socket = Socket::open(&b.tcp, Family::V4).await.unwrap().unwrap();
    let target = record::endpoint(&b.info, Limit::route(Family::V4, 1472).unwrap(), None)
        .unwrap()
        .target;
    let sec = || (tcp::wall(&b.env).unwrap() / 1000) as u32;
    async fn read(socket: &mut Socket, env: &SimEnv) -> Vec<u8> {
        let mut got = Vec::new();
        socket
            .receive(env, |_, wire, _| {
                if got.is_empty() {
                    got = wire.to_vec();
                }
                Some(Gate::Handshake)
            })
            .await
            .unwrap();
        got
    }
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    let script = async {
        let wire = read(&mut socket, &b.env).await;
        let initial = hs::Initial::parse(&wire, &target).unwrap();
        assert!(initial.ephemeral().is_none());
        let body = packet::encode(&[Block::DateTime(sec()), Block::Address(address(1))]).unwrap();
        let retry = initial.retry(5, 77, &body).unwrap();
        let to = address(1);
        socket
            .send(
                &b.env,
                &[Outgoing {
                    to,
                    payload: &retry,
                }],
            )
            .await
            .unwrap();
        let wire = read(&mut socket, &b.env).await;
        let initial = hs::Initial::parse(&wire, &target).unwrap();
        let reply = initial.accept(&b.keys.0, 77, u64::from(sec())).unwrap();
        let body = packet::encode(&[
            Block::DateTime(sec()),
            Block::Address(address(1)),
            Block::NewToken {
                expires: sec() + 3000,
                token: 0x5eed,
            },
        ])
        .unwrap();
        let (_, created) = reply.created(6, &[9; 32], &body).unwrap();
        socket
            .send(
                &b.env,
                &[Outgoing {
                    to,
                    payload: &created,
                }],
            )
            .await
            .unwrap();
        // Session Confirmed shows a accepted Session Created.
        read(&mut socket, &b.env).await
    };
    assert_eq!(a.hub.held(), 0);
    tokio::select! {
        biased;
        _ = a.connected() => unreachable!("b never acknowledges Session Confirmed"),
        confirmed = script => assert!(!confirmed.is_empty()),
    }
    assert_eq!(a.hub.held(), 1);
}

#[tokio::test]
async fn a_new_token_from_the_last_session_skips_the_token_request() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1472, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1472, true).await.open().await;
    b.hub.allow_incoming(true);
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    let ((left, _), (right, _)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    // b's New Token reaches a ahead of b's message.
    let bytes = message(&b.env, 5);
    b.hub
        .writable(right)
        .unwrap()
        .queue(&b.env, bytes.clone())
        .unwrap();
    b.hub.flush(&mut b.env).await.unwrap();
    a.message(left, &bytes).await;
    a.hub.shutdown(&a.env).await.unwrap();
    assert!(matches!(
        a.hub.next(&mut a.env).await,
        Ok(Event::Ended { .. })
    ));
    assert!(matches!(
        b.hub.next(&mut b.env).await,
        Ok(Event::Ended { .. })
    ));
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    a.hub.flush(&mut a.env).await.unwrap();
    // The first datagram is a Session Request that b admits for key
    // agreement: no Token Request, no Retry.
    b.hub.admit_one(&mut b.env, address(1)).await;
    let ((_, _), (_, peer)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    assert_eq!(peer.unwrap().hash(), a.info.hash());
}

#[tokio::test]
async fn handshake_input_has_its_own_meter_and_never_spends_the_session_meter() {
    use weaver_i2p_proto::ssu2::{handshake as hs, packet};
    let sim = world();
    let mut a = Node::new(&sim, 1, 1360, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1360, true).await.open().await;
    let mut c = Node::new(&sim, 3, 1360, false).await.open().await;
    b.hub.allow_incoming(true);
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    let ((left, _), (right, _)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    // One datagram per message, so a's window never waits on an ACK.
    let small = |env: &SimEnv, id: u32| -> Bytes {
        let mut payload = 96u32.to_be_bytes().to_vec();
        payload.resize(100, id as u8);
        Message {
            kind: MessageType::Data,
            id,
            payload: &payload,
            expiration_ms: tcp::wall(env).unwrap() + 60_000,
        }
        .encode(Header::Short, 65535)
        .unwrap()
        .into()
    };
    // Take a's New Token first, so b reads only what a sends below.
    let first = small(&a.env, 39);
    a.hub
        .writable(left)
        .unwrap()
        .queue(&a.env, first.clone())
        .unwrap();
    a.hub.flush(&mut a.env).await.unwrap();
    b.message(right, &first).await;
    let target = record::endpoint(&b.info, Limit::route(Family::V4, 1360).unwrap(), None).unwrap();
    let request = |n| {
        let body =
            packet::encode(&[Block::DateTime(1_750_000_000), Block::Padding(&[0; 32])]).unwrap();
        Bytes::from(
            hs::token_request(
                &target.target,
                hs::Ids {
                    local: 2,
                    remote: 3,
                },
                n,
                &body,
            )
            .unwrap(),
        )
    };
    let (ours, theirs) = (
        b.hub.link(right).unwrap().shared.clone(),
        a.hub.link(left).unwrap().shared.clone(),
    );
    let handshake = &ours.udp_handshake[0];
    for (n, admitted) in [(1, true), (2, false)] {
        if !admitted {
            // Exhaust the handshake allowance.
            handshake.spent(b.env.now(), 1 << 30);
        }
        let wire = request(n);
        let len = wire.len() as u64;
        c.hub.probe(address(2), wire).unwrap();
        c.hub.flush(&mut c.env).await.unwrap();
        let (session, before, sent, dropped) = (
            ours.input.bytes.load(Ordering::Relaxed),
            handshake.bytes.load(Ordering::Relaxed),
            theirs.output.bytes.load(Ordering::Relaxed),
            b.hub.discarded_bytes(),
        );
        // c's request reaches b ahead of a's message.
        let bytes = small(&a.env, 40 + n);
        a.hub
            .writable(left)
            .unwrap()
            .queue(&a.env, bytes.clone())
            .unwrap();
        a.hub.flush(&mut a.env).await.unwrap();
        b.message(right, &bytes).await;
        assert_eq!(
            ours.input.bytes.load(Ordering::Relaxed) - session,
            theirs.output.bytes.load(Ordering::Relaxed) - sent
        );
        let charged = handshake.bytes.load(Ordering::Relaxed) - before;
        assert_eq!(charged, if admitted { len } else { 0 });
        assert_eq!(
            b.hub.discarded_bytes() - dropped,
            if admitted { 0 } else { len }
        );
    }
}

#[tokio::test]
async fn shutdown_tells_every_peer_the_router_stopped() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1472, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1472, true).await.open().await;
    b.hub.allow_incoming(true);
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    let ((left, _), (right, _)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    a.hub.shutdown(&a.env).await.unwrap();
    assert!(
        matches!(a.hub.next(&mut a.env).await, Ok(Event::Ended { id, reason: Error::Shutdown }) if id == left)
    );
    assert!(
        matches!(b.hub.next(&mut b.env).await, Ok(Event::Ended { id, reason: Error::Closed(weaver_i2p_proto::termination::Termination::Shutdown) }) if id == right)
    );
}

#[tokio::test]
async fn introduced_hidden_peer_uses_smaller_suite_and_revoke_fences_queued_traffic() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1280, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1280, false).await.open().await;
    assert!(matches!(
        a.hub.start_connect(&mut a.env, &b.info, None),
        Err(Error::Endpoint(crate::udp::Unusable::Absent))
    ));
    b.hub.grant(&b.env, address(1), 77).unwrap();
    let opening = a
        .hub
        .start_connect(&mut a.env, &b.info, Some((address(2), 77)))
        .unwrap();
    let ((left, _), (right, peer)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    assert_eq!(left, opening);
    assert_eq!(peer.unwrap().hash(), a.info.hash());
    assert_eq!(a.hub.link(left).unwrap().version(), 3);
    assert_eq!(b.hub.link(right).unwrap().version(), 3);
    assert_eq!(a.hub.link(left).unwrap().limit().bytes(), 1280);
    a.hub
        .writable(left)
        .unwrap()
        .queue(&a.env, message(&a.env, 3))
        .unwrap();
    a.net.net.change(None);
    a.net.net.change(Some((KEY, caps(address(1), 1280, false))));
    assert!(matches!(
        a.hub.flush(&mut a.env).await,
        Err(Error::Route(_))
    ));
    assert!(matches!(a.hub.link(left), Err(Error::Route(_))));
    assert!(matches!(a.hub.writable(left), Err(Error::Route(_))));
}

/// Runs `from`'s hub, and so its sends and resends, until `to` has
/// received `count` messages on `link`.
async fn exchange(from: &mut Peer, to: &mut Peer, link: u64, count: usize) -> Vec<Bytes> {
    let receive = async {
        let mut landed = Vec::new();
        while landed.len() < count {
            if let Event::Messages { id, batch } = to.hub.next(&mut to.env).await.unwrap() {
                assert_eq!(id, link);
                landed.extend(batch.into_iter().map(|m| m.bytes));
            }
        }
        landed
    };
    let send = async {
        loop {
            from.hub.next(&mut from.env).await.unwrap();
        }
    };
    tokio::select! {
        landed = receive => landed,
        () = send => unreachable!(),
    }
}

#[tokio::test]
async fn a_datagram_too_large_for_its_path_lowers_that_link_and_keeps_the_socket() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1472, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1472, true).await.open().await;
    let mut c = Node::new(&sim, 3, 1472, true).await.open().await;
    b.hub.allow_incoming(true);
    c.hub.allow_incoming(true);
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    a.hub.flush(&mut a.env).await.unwrap();
    let ((to_b, _), (from_a, _)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    a.hub.start_connect(&mut a.env, &c.info, None).unwrap();
    a.hub.flush(&mut a.env).await.unwrap();
    let ((to_c, _), (at_c, _)) = tokio::try_join!(a.connected(), c.connected()).unwrap();
    let full = a.hub.link(to_b).unwrap().limit();
    let minimum = full.peer(1280).unwrap();
    assert!(full.bytes() > minimum.bytes());
    assert_eq!(a.hub.link(to_c).unwrap().limit().bytes(), full.bytes());
    // The OS refuses the first of these as too large for its path.
    a.net.fault.oversize.store(400, Ordering::Relaxed);
    let small: Vec<_> = (1..=3).map(|id| sized(&a.env, id, 400)).collect();
    for item in &small {
        a.hub
            .writable(to_b)
            .unwrap()
            .queue(&a.env, item.clone())
            .unwrap();
    }
    a.hub.flush(&mut a.env).await.unwrap();
    assert_eq!(a.hub.link(to_b).unwrap().limit().bytes(), minimum.bytes());
    assert_eq!(a.hub.link(to_c).unwrap().limit().bytes(), full.bytes());
    assert_eq!(a.net.net.bindings().udp, 1);
    // The refused datagram is resent at the minimum and every message
    // lands.
    sim.advance(Duration::from_secs(3));
    let mut landed = exchange(&mut a, &mut b, from_a, small.len()).await;
    landed.sort();
    assert_eq!(landed, small);
    let second = message(&a.env, 4);
    a.hub
        .writable(to_b)
        .unwrap()
        .queue(&a.env, second.clone())
        .unwrap();
    assert_eq!(exchange(&mut a, &mut b, from_a, 1).await, [second]);
    assert_eq!(a.hub.link(to_b).unwrap().limit().bytes(), minimum.bytes());
    // The other link still sends at its own limit on the same socket.
    let third = message(&a.env, 5);
    a.hub
        .writable(to_c)
        .unwrap()
        .queue(&a.env, third.clone())
        .unwrap();
    assert_eq!(exchange(&mut a, &mut c, at_c, 1).await, [third]);
    assert_eq!(a.net.net.bindings().udp, 1);
    assert_eq!(a.hub.link(to_c).unwrap().limit().bytes(), full.bytes());
}

#[tokio::test]
async fn each_queued_datagram_names_the_link_it_was_sealed_for() {
    // The entry grows by the link id alone.
    assert_eq!(
        size_of::<session::Datagram>(),
        size_of::<(SocketAddr, Bytes)>() + size_of::<Option<u64>>()
    );
    let sim = world();
    let mut a = Node::new(&sim, 1, 1472, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1472, true).await.open().await;
    let mut c = Node::new(&sim, 3, 1472, true).await.open().await;
    let d = Node::new(&sim, 4, 1472, true).await.open().await;
    b.hub.allow_incoming(true);
    c.hub.allow_incoming(true);
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    a.hub.flush(&mut a.env).await.unwrap();
    let ((to_b, _), _) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    a.hub.start_connect(&mut a.env, &c.info, None).unwrap();
    a.hub.flush(&mut a.env).await.unwrap();
    let ((to_c, _), _) = tokio::try_join!(a.connected(), c.connected()).unwrap();
    for (id, n) in [(to_b, 1), (to_c, 2)] {
        a.hub
            .writable(id)
            .unwrap()
            .queue(&a.env, message(&a.env, n))
            .unwrap();
    }
    a.hub.start_connect(&mut a.env, &d.info, None).unwrap();
    let queued = a.hub.queued(&mut a.env);
    let named = |to: SocketAddr| -> Vec<_> {
        queued
            .iter()
            .filter(|(at, _)| *at == to)
            .map(|(_, link)| *link)
            .collect()
    };
    assert!(!named(address(2)).is_empty());
    assert!(named(address(2)).iter().all(|&link| link == Some(to_b)));
    assert!(!named(address(3)).is_empty());
    assert!(named(address(3)).iter().all(|&link| link == Some(to_c)));
    // A handshake belongs to no link yet.
    assert!(!named(address(4)).is_empty());
    assert!(named(address(4)).iter().all(Option::is_none));
}

#[tokio::test]
async fn terminal_datagram_errors_release_the_binding_and_require_a_new_socket() {
    let sim = world();
    let a = Node::new(&sim, 1, 1280, false).await;
    let b = Node::new(&sim, 2, 1280, false).await;
    let mut tx = Socket::open(&a.tcp, Family::V4).await.unwrap().unwrap();
    let mut rx = Socket::open(&b.tcp, Family::V4).await.unwrap().unwrap();
    let packet = Outgoing {
        to: address(2),
        payload: &[1; 40],
    };
    a.net.fault.fail_send.store(true, Ordering::Relaxed);
    assert!(matches!(tx.send(&a.env, &[packet]).await, Err(Error::Send)));
    assert_eq!(a.tcp.sent_bytes(), 0);
    assert!(matches!(
        tx.send(&a.env, &[packet]).await,
        Err(Error::Socket)
    ));
    b.net.fault.fail_recv.store(true, Ordering::Relaxed);
    assert!(matches!(
        rx.receive(&b.env, |_, _, _| Some(Gate::Session)).await,
        Err(Error::Socket)
    ));
    assert_eq!(a.net.net.bindings().udp, 0);
    assert_eq!(b.net.net.bindings().udp, 0);
    let generation = tx.generation();
    let mut tx = Socket::open(&a.tcp, Family::V4).await.unwrap().unwrap();
    let mut rx = Socket::open(&b.tcp, Family::V4).await.unwrap().unwrap();
    assert_eq!(tx.generation(), generation);
    let (read, write) = tokio::join!(biased; rx.receive(&b.env,|from,bytes,_|(from==address(1) && bytes==packet.payload).then_some(Gate::Session)),tx.send(&a.env,std::slice::from_ref(&packet)));
    assert_eq!(write.unwrap(), 1);
    assert_eq!(read.unwrap(), 1);
    assert_eq!(a.tcp.sent_bytes(), 40);
    assert_eq!(b.tcp.accepted_bytes(), 40);
}

#[tokio::test]
async fn socket_filters_batches_debits_only_accepted_packets_and_wakes_on_revocation() {
    let sim = world();
    let a = Node::new(&sim, 1, 1280, false).await;
    let b = Node::new(&sim, 2, 1280, false).await;
    let mut sender = Socket::open(&a.tcp, Family::V4).await.unwrap().unwrap();
    let mut receiver = Socket::open(&b.tcp, Family::V4).await.unwrap().unwrap();
    assert!(matches!(
        Socket::open(&b.tcp, Family::V4).await,
        Err(Error::Full)
    ));
    let valid = Outgoing {
        to: address(2),
        payload: &[1; 1280],
    };
    let oversized = Outgoing {
        to: address(2),
        payload: &[2; 1281],
    };
    assert!(matches!(
        sender.send(&a.env, &[valid, oversized]).await,
        Err(Error::Packet)
    ));
    assert_eq!(a.tcp.sent_bytes(), 0);
    let filtered = Outgoing {
        to: address(2),
        payload: &[0; 40],
    };
    assert_eq!(sender.send(&a.env, &[filtered, valid]).await.unwrap(), 2);
    assert_eq!(a.tcp.sent_bytes(), 1320);
    assert_eq!(
        receiver
            .receive(&b.env, |from, wire, _| {
                assert_eq!(from, address(1));
                (wire == valid.payload).then_some(Gate::Session)
            })
            .await
            .unwrap(),
        1
    );
    assert_eq!(b.tcp.shared.metrics.discarded(), 40);
    assert_eq!(b.tcp.accepted_bytes(), 1280);
    struct Signal(AtomicBool);
    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let signal = Arc::new(Signal(AtomicBool::new(false)));
    let waker = Waker::from(signal.clone());
    let mut waiting = std::pin::pin!(receiver.receive(&b.env, |_, _, _| Some(Gate::Session)));
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert!(!signal.0.load(Ordering::Relaxed));
    b.net.net.change(None);
    assert!(signal.0.load(Ordering::Relaxed));
    assert!(matches!(waiting.await, Err(Error::Route(_))));
}

#[tokio::test]
async fn subminimum_payload_and_missing_family_never_open_udp() {
    let sim = world();
    // 1251 bytes is an IPv4 IP MTU of 1279.
    let a = Node::new(&sim, 1, 1251, false).await;
    for family in [Family::V4, Family::V6] {
        assert!(Socket::open(&a.tcp, family).await.unwrap().is_none());
    }
    assert_eq!(a.tcp.shared.budget.used(Class::Links), 0);
}

#[test]
fn mtu_and_negotiation_boundaries_include_the_correct_headers() {
    for (family, overhead) in [(Family::V4, 28), (Family::V6, 48)] {
        // The floor is an IP MTU of 1280, headers included.
        assert!(Limit::route(family, (1279 - overhead) as u16).is_none());
        assert_eq!(
            Limit::route(family, (1280 - overhead) as u16)
                .unwrap()
                .mtu(),
            1280
        );
        let max = Limit::route(family, u16::MAX).unwrap();
        assert_eq!(max.mtu(), 1500);
        assert_eq!(max.bytes(), 1500 - overhead);
        assert_eq!(max.peer(1280).unwrap().bytes(), 1280 - overhead);
        assert!(max.peer(1279).is_err());
        assert!(max.peer(1501).is_err());
        assert_eq!(Limit::route(family, 1289).unwrap().version(b"4,3"), 3);
        assert_eq!(Limit::route(family, 1290).unwrap().version(b"4,3"), 4);
        assert_eq!(max.version(b"14,13"), 2);
    }
}

#[tokio::test]
async fn repeated_challenges_from_one_prefix_leave_room_for_another_without_amplification() {
    use weaver_i2p_proto::ssu2::{handshake as hs, packet};
    let sim = world();
    let mut listener = Node::new(&sim, 2, 1360, true).await.open().await;
    listener.hub.allow_incoming(true);
    let target = record::endpoint(
        &listener.info,
        Limit::route(Family::V4, 1360).unwrap(),
        None,
    )
    .unwrap();
    let request = |n, padding: &[u8]| {
        let body =
            packet::encode(&[Block::DateTime(1_750_000_000), Block::Padding(padding)]).unwrap();
        hs::token_request(
            &target.target,
            hs::Ids {
                local: 2,
                remote: 3,
            },
            n,
            &body,
        )
        .unwrap()
    };
    let mut short = Node::new(&sim, 7, 1360, false).await.open().await;
    short.hub.probe(address(2), request(1, &[]).into()).unwrap();
    short.hub.flush(&mut short.env).await.unwrap();
    let mut sources = Vec::new();
    for host in 3..=6 {
        let mut peer = Node::new(&sim, host, 1360, false).await.open().await;
        for n in 1..=4 {
            peer.hub
                .probe(address(2), request(n, &[0; 32]).into())
                .unwrap();
        }
        peer.hub.flush(&mut peer.env).await.unwrap();
        sources.push(peer);
    }
    // A source outside the busy /24 still gets its Retry.
    let elsewhere = SocketAddr::from(([10, 77, 192, 1], 19555));
    let mut fresh = Node::at(&sim, elsewhere, 1360, false, false, 1)
        .await
        .open()
        .await;
    let id = fresh
        .hub
        .start_connect(&mut fresh.env, &listener.info, None)
        .unwrap();
    let ((opened, _), (_, peer)) =
        tokio::try_join!(fresh.connected(), listener.connected()).unwrap();
    assert_eq!(opened, id);
    assert_eq!(peer.unwrap().hash(), fresh.info.hash());
    assert_eq!(listener.hub.grants(), 0);
    assert_eq!(short.net.net.queued().udp, 0);
    assert_eq!(
        sources
            .iter()
            .map(|p| p.net.net.queued().udp)
            .sum::<usize>(),
        usize::from(session::PREFIX_PER_SECOND)
    );
}

/// The connection IDs `session_request(.., local, ..)` carries, as the
/// responder reads them.
fn seen(local: u64) -> weaver_i2p_proto::ssu2::handshake::Ids {
    weaver_i2p_proto::ssu2::handshake::Ids {
        local: local + 1,
        remote: local,
    }
}

/// A Session Request to `to` offering `token`, with a fresh ephemeral.
fn session_request(env: &mut SimEnv, to: &Verified, local: u64, token: u64) -> Bytes {
    use weaver_i2p_proto::ssu2::{handshake as hs, packet};
    let target = record::endpoint(to, Limit::route(Family::V4, 1360).unwrap(), None).unwrap();
    let sec = env.wall_seconds().unwrap();
    let payload = packet::encode(&[Block::DateTime(sec), Block::Padding(&[0; 16])]).unwrap();
    let mut ephemeral = zeroize::Zeroizing::new([0; 32]);
    env.fill(&mut ephemeral[..]);
    let ids = hs::Ids {
        local,
        remote: local + 1,
    };
    let (_, wire) =
        hs::Initiator::request(&target.target, ids, 1, token, &ephemeral, &payload).unwrap();
    wire.into()
}

#[tokio::test]
async fn a_retry_token_admits_one_session_request() {
    let sim = world();
    let mut b = Node::new(&sim, 2, 1360, true).await.open().await;
    let mut c = Node::new(&sim, 3, 1360, false).await.open().await;
    b.hub.allow_incoming(true);
    let from = address(3);
    let token = b.hub.retry_token(&mut b.env, from, seen(20));
    let first = session_request(&mut c.env, &b.info, 20, token);
    let again = session_request(&mut c.env, &b.info, 20, token);
    assert!(b.hub.admits(&mut b.env, from, first));
    // The same request again, under a new ephemeral, is answered with a
    // Retry naming the same spent token and never reaches key agreement.
    let sent = b.hub.outgoing();
    assert!(!b.hub.admits(&mut b.env, from, again));
    assert_eq!(b.hub.outgoing(), sent + 1);
    assert_eq!(b.hub.retry_token(&mut b.env, from, seen(20)), token);
    // The token answers only the IDs it was minted for.
    let moved = session_request(&mut c.env, &b.info, 22, token);
    assert!(!b.hub.admits(&mut b.env, from, moved));
}

#[tokio::test]
async fn a_retry_token_refused_for_capacity_is_spent_and_the_host_needs_a_new_retry() {
    let sim = world();
    let node = Node::new(&sim, 2, 1360, true).await;
    let slots = node.tcp.shared.udp_inbound.clone();
    let mut b = node.open().await;
    let mut c = Node::new(&sim, 3, 1360, false).await.open().await;
    b.hub.allow_incoming(true);
    let from = address(3);
    // Every inbound handshake slot is taken.
    let held = slots
        .clone()
        .try_acquire_many_owned(u32::try_from(slots.available_permits()).unwrap())
        .unwrap();
    let token = b.hub.retry_token(&mut b.env, from, seen(22));
    let refused = session_request(&mut c.env, &b.info, 22, token);
    assert!(!b.hub.admits(&mut b.env, from, refused));
    drop(held);
    // The capacity is back, but the token was spent when it matched: a
    // replay of the request is answered with a Retry naming the same
    // spent token, not key agreement.
    let sent = b.hub.outgoing();
    let again = session_request(&mut c.env, &b.info, 22, token);
    assert!(!b.hub.admits(&mut b.env, from, again));
    assert_eq!(b.hub.outgoing(), sent + 1);
    assert_eq!(b.hub.retry_token(&mut b.env, from, seen(22)), token);
    // The host's next attempt, under new connection IDs and in the same
    // bucket, is minted a different token, and that one works.
    let fresh = b.hub.retry_token(&mut b.env, from, seen(26));
    assert_ne!(fresh, token);
    let request = session_request(&mut c.env, &b.info, 26, fresh);
    assert!(b.hub.admits(&mut b.env, from, request));
}

#[tokio::test]
async fn a_spent_retry_token_stays_spent_when_the_wall_clock_steps_back() {
    let sim = world();
    let mut b = Node::new(&sim, 2, 1360, true).await.open().await;
    let mut c = Node::new(&sim, 3, 1360, false).await.open().await;
    b.hub.allow_incoming(true);
    let from = address(3);
    let minted = b.env.wall();
    let token = b.hub.retry_token(&mut b.env, from, seen(20));
    let first = session_request(&mut c.env, &b.info, 20, token);
    assert!(b.hub.admits(&mut b.env, from, first));
    // Three 8-second buckets on, a check forgets the spent set of the
    // first.
    sim.advance(Duration::from_secs(24));
    let other = address(4);
    let probe = session_request(&mut c.env, &b.info, 22, 1);
    assert!(!b.hub.admits(&mut b.env, other, probe));
    // The wall clock returns to the bucket the token was minted in.
    sim.set_wall(minted);
    let again = session_request(&mut c.env, &b.info, 20, token);
    assert!(!b.hub.admits(&mut b.env, from, again));
}

#[tokio::test]
async fn a_new_token_admits_once_and_only_from_the_address_it_was_sent_to() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1360, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1360, true).await.open().await;
    let mut c = Node::new(&sim, 3, 1360, false).await.open().await;
    b.hub.allow_incoming(true);
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    tokio::try_join!(a.connected(), b.connected()).unwrap();
    b.hub.flush(&mut b.env).await.unwrap();
    let token = b.hub.session_token(address(1)).unwrap();
    let elsewhere = session_request(&mut c.env, &b.info, 30, token);
    assert!(!b.hub.admits(&mut b.env, address(3), elsewhere));
    let first = session_request(&mut c.env, &b.info, 32, token);
    assert!(b.hub.admits(&mut b.env, address(1), first));
    let again = session_request(&mut c.env, &b.info, 34, token);
    assert!(!b.hub.admits(&mut b.env, address(1), again));
}

#[tokio::test]
async fn a_full_prefix_table_still_sends_a_newcomer_its_retry() {
    use weaver_i2p_proto::ssu2::{handshake as hs, packet};
    let sim = world();
    let mut listener = Node::new(&sim, 2, 1360, true).await.open().await;
    listener.hub.allow_incoming(true);
    let target = record::endpoint(
        &listener.info,
        Limit::route(Family::V4, 1360).unwrap(),
        None,
    )
    .unwrap();
    let request = |n| {
        let body =
            packet::encode(&[Block::DateTime(1_750_000_000), Block::Padding(&[0; 32])]).unwrap();
        Bytes::from(
            hs::token_request(
                &target.target,
                hs::Ids {
                    local: 2,
                    remote: 3,
                },
                n,
                &body,
            )
            .unwrap(),
        )
    };
    // Spoofed sources fill the prefix table within one second.
    let now = listener.env.now();
    for n in 0..session::PREFIXES {
        listener
            .hub
            .track_prefix(IpAddr::from([10, 100 + (n >> 8) as u8, n as u8, 1]), now);
    }
    // A newcomer still gets its Retry, and its prefix still stops at its
    // own count.
    for host in 1..=session::PREFIX_PER_SECOND {
        let newcomer = SocketAddr::from(([10, 77, 192, host], 19555));
        let sent = listener.hub.outgoing();
        listener
            .hub
            .receive_one(&mut listener.env, newcomer, request(u32::from(host)))
            .unwrap();
        assert_eq!(listener.hub.outgoing(), sent + 1);
    }
    let over = SocketAddr::from(([10, 77, 192, 99], 19555));
    let sent = listener.hub.outgoing();
    listener
        .hub
        .receive_one(&mut listener.env, over, request(9))
        .unwrap();
    assert_eq!(listener.hub.outgoing(), sent);
}

// A map keeps its room once flights end, until it uses a quarter or less:
// that room is charged, and given back when the map shrinks.
#[tokio::test]
async fn a_hubs_maps_are_charged_for_the_room_they_keep() {
    let sim = world();
    let node = Node::new(&sim, 2, 1360, true).await;
    let budget = node.tcp.shared.budget.clone();
    let mut listener = node.open().await;
    listener.hub.upkeep_now(&listener.env);
    assert_eq!(listener.hub.storage(), 0);
    let idle = budget.used(Class::Control);
    listener.hub.pend(100, 40);
    listener.hub.upkeep_now(&listener.env);
    let held = listener.hub.storage();
    assert!(held > 0);
    assert_eq!(budget.used(Class::Control), idle + held);
    listener.hub.pend(40, 30);
    listener.hub.upkeep_now(&listener.env);
    assert!(listener.hub.storage() > held);
    listener.hub.pend(30, 0);
    listener.hub.upkeep_now(&listener.env);
    assert_eq!(listener.hub.storage(), 0);
    assert_eq!(budget.used(Class::Control), idle);
}

#[tokio::test]
async fn a_hubs_admission_tables_are_charged_as_they_grow_and_given_back_when_quiet() {
    use weaver_i2p_proto::ssu2::{handshake as hs, packet};
    let sim = world();
    let node = Node::new(&sim, 2, 1360, true).await;
    let budget = node.tcp.shared.budget.clone();
    let mut listener = node.open().await;
    listener.hub.allow_incoming(true);
    listener.hub.upkeep_now(&listener.env);
    assert_eq!(listener.hub.storage(), 0);
    let idle = budget.used(Class::Control);
    let prefix = |n: u32| IpAddr::from([10, 100 + (n >> 8) as u8, n as u8, 1]);
    let now = listener.env.now();
    for n in 0..1024 {
        listener.hub.track_prefix(prefix(n), now);
    }
    listener.hub.upkeep_now(&listener.env);
    let held = listener.hub.storage();
    assert!(held >= 1024 * size_of::<([u8; 8], (std::time::Instant, u8))>());
    assert_eq!(budget.used(Class::Control), idle + held);
    assert!(!listener.hub.short());
    // The counts expire a second after they began, and with them the
    // table: the hub wakes for it and gives it back.
    assert_eq!(
        listener.hub.next_deadline(),
        Some(now + Duration::from_secs(1))
    );
    sim.advance(Duration::from_secs(1));
    listener.hub.upkeep_now(&listener.env);
    assert_eq!(listener.hub.storage(), 0);
    assert_eq!(budget.used(Class::Control), idle);
    assert_eq!(listener.hub.next_deadline(), None);
    // With no Control bytes for what the tables hold, no new handshake
    // begins until the class can cover them again.
    let fill = budget
        .charge(Class::Control, budget.free(Class::Control))
        .unwrap();
    let now = listener.env.now();
    listener.hub.track_prefix(prefix(0), now);
    listener.hub.upkeep_now(&listener.env);
    assert!(listener.hub.short());
    assert_eq!(listener.hub.storage(), 0);
    let from = SocketAddr::from(([10, 77, 192, 1], 19555));
    let request = record::endpoint(
        &listener.info,
        Limit::route(Family::V4, 1360).unwrap(),
        None,
    )
    .unwrap();
    let body = packet::encode(&[Block::DateTime(1_750_000_000), Block::Padding(&[0; 32])]).unwrap();
    let wire = Bytes::from(hs::token_request(&request.target, seen(2), 1, &body).unwrap());
    let sent = listener.hub.outgoing();
    let _ = listener
        .hub
        .receive_one(&mut listener.env, from, wire.clone());
    assert_eq!(listener.hub.outgoing(), sent);
    drop(fill);
    listener.hub.upkeep_now(&listener.env);
    assert!(!listener.hub.short());
    assert!(listener.hub.storage() > 0);
    listener
        .hub
        .receive_one(&mut listener.env, from, wire)
        .unwrap();
    assert_eq!(listener.hub.outgoing(), sent + 1);
}

#[tokio::test]
async fn a_spoofed_retry_flood_neither_starves_a_newcomer_nor_resets_a_victim_prefix() {
    use weaver_i2p_proto::ssu2::{handshake as hs, packet};
    let sim = world();
    let mut listener = Node::new(&sim, 2, 1360, true).await.open().await;
    listener.hub.allow_incoming(true);
    let target = record::endpoint(
        &listener.info,
        Limit::route(Family::V4, 1360).unwrap(),
        None,
    )
    .unwrap();
    let request = |n| {
        let body =
            packet::encode(&[Block::DateTime(1_750_000_000), Block::Padding(&[0; 32])]).unwrap();
        Bytes::from(
            hs::token_request(
                &target.target,
                hs::Ids {
                    local: 2,
                    remote: 3,
                },
                n,
                &body,
            )
            .unwrap(),
        )
    };
    let answered = |hub: &mut Hub, env: &mut SimEnv, from: SocketAddr, n: u32| {
        let sent = hub.outgoing();
        let _ = hub.receive_one(env, from, request(n));
        hub.outgoing() - sent
    };
    // The victim's prefix is sent its count of Retries.
    let victim = |host: u8| SocketAddr::from(([10, 66, 0, host], 19555));
    for host in 1..=session::PREFIX_PER_SECOND {
        let got = answered(
            &mut listener.hub,
            &mut listener.env,
            victim(host),
            host.into(),
        );
        assert_eq!(got, 1);
    }
    // Far more spoofed prefixes than the handshake rate ask in the same
    // second, and every one is answered.
    for n in 0..40u8 {
        let spoofed = SocketAddr::from(([10, 50, n, 1], 19555));
        assert_eq!(
            answered(&mut listener.hub, &mut listener.env, spoofed, n.into()),
            1
        );
    }
    // Spoofed prefixes then fill the table, each at its own limit.
    let now = listener.env.now();
    for n in 0..session::PREFIXES {
        for _ in 0..session::PREFIX_PER_SECOND {
            listener
                .hub
                .track_prefix(IpAddr::from([10, 100 + (n >> 8) as u8, n as u8, 1]), now);
        }
    }
    // The victim's count was not reset to make room.
    assert_eq!(
        answered(&mut listener.hub, &mut listener.env, victim(99), 9),
        0
    );
    // A real newcomer still gets its Retry and completes a handshake.
    let elsewhere = SocketAddr::from(([10, 77, 192, 1], 19555));
    let mut fresh = Node::at(&sim, elsewhere, 1360, false, false, 1)
        .await
        .open()
        .await;
    let id = fresh
        .hub
        .start_connect(&mut fresh.env, &listener.info, None)
        .unwrap();
    let ((opened, _), (_, peer)) =
        tokio::try_join!(fresh.connected(), listener.connected()).unwrap();
    assert_eq!(opened, id);
    assert_eq!(peer.unwrap().hash(), fresh.info.hash());
    assert_eq!(listener.hub.grants(), 0);
}

/// Token Requests from `prefixes` distinct /24s, `each` from every one,
/// padded near the route's size. Returns the bytes sent.
async fn spoofed_token_requests(sim: &Simulation, to: &Verified, prefixes: u8, each: u32) -> u64 {
    use weaver_i2p_proto::ssu2::{handshake as hs, packet};
    let target = record::endpoint(to, Limit::route(Family::V4, 1360).unwrap(), None).unwrap();
    let body =
        packet::encode(&[Block::DateTime(1_750_000_000), Block::Padding(&[0; 1250])]).unwrap();
    let mut sent = 0;
    for p in 0..prefixes {
        let from = SocketAddr::from(([10, 100 + p, 0, 1], 19555));
        let net = sim.router(from, KEY, caps(from, 1360, false));
        let socket = net.udp(Family::V4).await.unwrap().unwrap().value;
        for n in 0..each {
            let ids = hs::Ids {
                local: 2,
                remote: 3,
            };
            let wire = hs::token_request(&target.target, ids, n, &body).unwrap();
            let batch = [Outgoing {
                to: target.addr,
                payload: &wire,
            }];
            std::future::poll_fn(|cx| socket.poll_send(cx, &batch))
                .await
                .unwrap();
            sent += wire.len() as u64;
        }
    }
    sent
}

#[tokio::test]
async fn a_newcomer_holding_an_issued_token_is_answered_while_spoofed_token_requests_hold_the_tokenless_lane()
 {
    use weaver_i2p_proto::ssu2::{handshake as hs, packet};
    for granted in [false, true] {
        let sim = world();
        let mut a = Node::new(&sim, 1, 1360, false).await.open().await;
        let mut b = Node::new(&sim, 2, 1360, true).await.open().await;
        b.hub.allow_incoming(true);
        let token = if granted {
            b.hub.grant(&b.env, address(1), 77).unwrap();
            77
        } else {
            // a's connect draws its connection IDs first.
            let mut next = a.env.fork();
            let mut draw = || {
                let mut bytes = [0; 8];
                next.fill(&mut bytes);
                u64::from_be_bytes(bytes)
            };
            let (local, remote) = (draw(), draw());
            let ids = hs::Ids {
                local: remote,
                remote: local,
            };
            b.hub.retry_token(&mut b.env, address(1), ids)
        };
        // Spoofed Token Requests from sixteen prefixes, more than the
        // tokenless lane's burst, arrive first.
        let flood = spoofed_token_requests(&sim, &b.info, 16, 7).await;
        a.hub
            .start_connect(&mut a.env, &b.info, Some((address(2), token)))
            .unwrap();
        a.hub.flush(&mut a.env).await.unwrap();
        let dropped = b.hub.discarded_bytes();
        while b.net.net.queued().udp > 0 {
            b.hub.receive_gated(&mut b.env).await;
        }
        let now = b.env.now();
        let (handshake, issued) = b.hub.lanes();
        assert!(!handshake.delay(now).is_zero());
        assert!(b.hub.discarded_bytes() > dropped);
        assert!(handshake.bytes.load(Ordering::Relaxed) < flood);
        // a's Session Request spent the other lane and began key
        // agreement; a reads Session Created and the handshake completes.
        let request = issued.bytes.load(Ordering::Relaxed);
        assert!(request > 0);
        assert!(b.hub.agreeing(address(1)));
        let ((_, _), (_, peer)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
        assert_eq!(peer.unwrap().hash(), a.info.hash());
        // Session Confirmed spent the same lane.
        assert!(b.hub.lanes().1.bytes.load(Ordering::Relaxed) > request);

        // A newcomer with no token waits for the tokenless lane, then is
        // sent its Retry: its own prefix is not one the flood counted.
        let target =
            record::endpoint(&b.info, Limit::route(Family::V4, 1360).unwrap(), None).unwrap();
        let ask = |n| {
            let body = packet::encode(&[Block::DateTime(1_750_000_000), Block::Padding(&[0; 32])])
                .unwrap();
            let ids = hs::Ids {
                local: 4,
                remote: 5,
            };
            Bytes::from(hs::token_request(&target.target, ids, n, &body).unwrap())
        };
        let mut c = Node::new(&sim, 3, 1360, false).await.open().await;
        let sent = b.hub.outgoing();
        c.hub.probe(address(2), ask(1)).unwrap();
        c.hub.flush(&mut c.env).await.unwrap();
        b.hub.receive_gated(&mut b.env).await;
        assert_eq!(b.hub.outgoing(), sent);
        let wait = b.hub.lanes().0.delay(b.env.now());
        assert!(!wait.is_zero());
        sim.advance(wait);
        c.hub.probe(address(2), ask(2)).unwrap();
        c.hub.flush(&mut c.env).await.unwrap();
        b.hub.receive_gated(&mut b.env).await;
        assert_eq!(b.hub.outgoing(), sent + 1);
    }
}

#[tokio::test]
async fn forged_tokens_from_a_peers_own_prefix_never_keep_out_its_valid_token() {
    use weaver_i2p_proto::ssu2::{handshake as hs, packet};
    for retry in [false, true] {
        let sim = world();
        let mut b = Node::new(&sim, 2, 1360, true).await.open().await;
        b.hub.allow_incoming(true);
        let target =
            record::endpoint(&b.info, Limit::route(Family::V4, 1360).unwrap(), None).unwrap();
        let body =
            packet::encode(&[Block::DateTime(1_750_000_000), Block::Padding(&[0; 8])]).unwrap();
        // Spoofed Session Requests from the peer's own /24, each with a
        // token this router never issued: more than the prefix's share of
        // checks, enough to spend its handshake and Retry shares too.
        let spoofed = address(9);
        let net = sim.router(spoofed, KEY, caps(spoofed, 1360, false));
        let socket = net.udp(Family::V4).await.unwrap().unwrap().value;
        for n in 0..2 * u32::from(session::TOKEN_CHECKS_PER_SECOND) {
            let ids = hs::Ids {
                local: 2,
                remote: 3,
            };
            let (_, wire) = hs::Initiator::request(
                &target.target,
                ids,
                n,
                0xdead_0000 + u64::from(n),
                &[7; 32],
                &body,
            )
            .unwrap();
            let batch = [Outgoing {
                to: target.addr,
                payload: &wire,
            }];
            std::future::poll_fn(|cx| socket.poll_send(cx, &batch))
                .await
                .unwrap();
        }
        while b.net.net.queued().udp > 0 {
            b.hub.receive_gated(&mut b.env).await;
        }
        // The peer offers a valid token in the same second.
        let honest = address(1);
        let token = if retry {
            b.hub.retry_token(&mut b.env, honest, seen(40))
        } else {
            b.hub.grant(&b.env, honest, 77).unwrap();
            77
        };
        let net = sim.router(honest, KEY, caps(honest, 1360, false));
        let socket = net.udp(Family::V4).await.unwrap().unwrap().value;
        let wire = session_request(&mut b.env, &b.info, 40, token);
        let batch = [Outgoing {
            to: target.addr,
            payload: &wire,
        }];
        std::future::poll_fn(|cx| socket.poll_send(cx, &batch))
            .await
            .unwrap();
        b.hub.receive_gated(&mut b.env).await;
        assert!(b.hub.agreeing(honest), "retry token: {retry}");
    }
}

#[tokio::test]
async fn forged_tokens_from_many_prefixes_never_keep_out_a_valid_token_from_a_quiet_one() {
    use weaver_i2p_proto::ssu2::{handshake as hs, packet};
    let sim = world();
    let mut b = Node::new(&sim, 2, 1360, true).await.open().await;
    b.hub.allow_incoming(true);
    let target = record::endpoint(&b.info, Limit::route(Family::V4, 1360).unwrap(), None).unwrap();
    let body = packet::encode(&[Block::DateTime(1_750_000_000), Block::Padding(&[0; 8])]).unwrap();
    // Spoofed Session Requests, each with a token this router never
    // issued, from many prefixes: more than the token lane admits in one
    // burst, and more than each prefix's share of checks.
    let per_prefix = 3 * usize::from(session::TOKEN_CHECKS_PER_SECOND);
    let mut flood = 0;
    for p in 0..32u8 {
        let from = SocketAddr::from(([10, 120 + p, 0, 1], 19555));
        let net = sim.router(from, KEY, caps(from, 1360, false));
        let socket = net.udp(Family::V4).await.unwrap().unwrap().value;
        for n in 0..per_prefix as u32 {
            let ids = hs::Ids {
                local: 2,
                remote: 3,
            };
            let (_, wire) = hs::Initiator::request(
                &target.target,
                ids,
                n,
                0xdead_0000 + u64::from(n),
                &[7; 32],
                &body,
            )
            .unwrap();
            let batch = [Outgoing {
                to: target.addr,
                payload: &wire,
            }];
            std::future::poll_fn(|cx| socket.poll_send(cx, &batch))
                .await
                .unwrap();
            flood += wire.len();
        }
    }
    // The token lane's burst is a quarter second of its rate.
    assert!(
        flood > crate::udp::HANDSHAKE_KIB as usize * 1024 / 4,
        "{flood}"
    );
    while b.net.net.queued().udp > 0 {
        b.hub.receive_gated(&mut b.env).await;
    }
    // A source on a quiet prefix offers a token it was granted, with no
    // time passing for the flood's meters to recover.
    let quiet = SocketAddr::from(([10, 200, 0, 1], 19555));
    b.hub.grant(&b.env, quiet, 77).unwrap();
    let net = sim.router(quiet, KEY, caps(quiet, 1360, false));
    let socket = net.udp(Family::V4).await.unwrap().unwrap().value;
    let wire = session_request(&mut b.env, &b.info, 40, 77);
    let batch = [Outgoing {
        to: target.addr,
        payload: &wire,
    }];
    std::future::poll_fn(|cx| socket.poll_send(cx, &batch))
        .await
        .unwrap();
    b.hub.receive_gated(&mut b.env).await;
    assert!(b.hub.agreeing(quiet));
}

#[tokio::test]
async fn token_requests_flooding_from_a_few_prefixes_never_keep_a_quiet_prefix_from_its_retry() {
    use weaver_i2p_proto::ssu2::{handshake as hs, packet};
    let sim = world();
    let mut b = Node::new(&sim, 2, 1360, true).await.open().await;
    b.hub.allow_incoming(true);
    let target = record::endpoint(&b.info, Limit::route(Family::V4, 1360).unwrap(), None).unwrap();
    // Four prefixes send Token Requests with no time passing, together
    // past the tokenless lane's burst and its rate for a second. They are
    // received a few at a time, as the socket holds them.
    let padded =
        packet::encode(&[Block::DateTime(1_750_000_000), Block::Padding(&[0; 1250])]).unwrap();
    let mut senders = Vec::new();
    for p in 0..4u8 {
        let from = SocketAddr::from(([10, 100 + p, 0, 1], 19555));
        let net = sim.router(from, KEY, caps(from, 1360, false));
        senders.push((net.udp(Family::V4).await.unwrap().unwrap().value, net));
    }
    let mut flood = 0;
    for round in 0..6u32 {
        for (socket, _) in &senders {
            for n in 0..24 {
                let ids = hs::Ids {
                    local: 2,
                    remote: 3,
                };
                let wire = hs::token_request(&target.target, ids, round * 24 + n, &padded).unwrap();
                let batch = [Outgoing {
                    to: target.addr,
                    payload: &wire,
                }];
                std::future::poll_fn(|cx| socket.poll_send(cx, &batch))
                    .await
                    .unwrap();
                flood += wire.len();
            }
        }
        while b.net.net.queued().udp > 0 {
            b.hub.receive_gated(&mut b.env).await;
        }
    }
    assert!(flood > crate::udp::HANDSHAKE_KIB as usize * 1024, "{flood}");
    // Each prefix spent only its share of the lane, which stays open, and
    // was sent only its prefix's Retry messages.
    let (handshake, _) = b.hub.lanes();
    assert!(handshake.delay(b.env.now()).is_zero());
    let answered = 4 * usize::from(session::PREFIX_PER_SECOND);
    assert_eq!(b.hub.outgoing(), answered);
    // A source on a quiet prefix asks with no time passing, and is sent
    // its Retry.
    let body = packet::encode(&[Block::DateTime(1_750_000_000), Block::Padding(&[0; 32])]).unwrap();
    let ids = hs::Ids {
        local: 4,
        remote: 5,
    };
    let wire = hs::token_request(&target.target, ids, 1, &body).unwrap();
    let quiet = SocketAddr::from(([10, 200, 0, 1], 19555));
    let net = sim.router(quiet, KEY, caps(quiet, 1360, false));
    let socket = net.udp(Family::V4).await.unwrap().unwrap().value;
    let batch = [Outgoing {
        to: target.addr,
        payload: &wire,
    }];
    std::future::poll_fn(|cx| socket.poll_send(cx, &batch))
        .await
        .unwrap();
    b.hub.receive_gated(&mut b.env).await;
    assert_eq!(b.hub.outgoing(), answered + 1);
}

#[tokio::test]
async fn malformed_packets_and_an_abandoned_challenge_do_not_exclude_a_fresh_dial() {
    use weaver_i2p_proto::ssu2::{handshake as hs, packet};
    let sim = world();
    let mut a = Node::new(&sim, 1, 1360, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1360, true).await.open().await;
    b.hub.allow_incoming(true);
    for n in 0..16 {
        a.hub.probe(address(2), Bytes::from(vec![n; 80])).unwrap();
    }
    let target = record::endpoint(&b.info, Limit::route(Family::V4, 1360).unwrap(), None).unwrap();
    let payload =
        packet::encode(&[Block::DateTime(1_750_000_000), Block::Padding(&[0; 32])]).unwrap();
    let old = hs::token_request(
        &target.target,
        hs::Ids {
            local: 2,
            remote: 3,
        },
        4,
        &payload,
    )
    .unwrap();
    a.hub.probe(address(2), old.into()).unwrap();
    let id = a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    let ((opened, _), (_, peer)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    assert_eq!(opened, id);
    assert_eq!(peer.unwrap().hash(), a.info.hash());
    assert!(b.hub.discarded_bytes() >= 16 * 80);
}

#[tokio::test]
async fn cancelled_queued_verification_resumes_while_established_links_make_progress() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1360, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1360, true).await.open().await;
    let mut c = Node::new(&sim, 3, 1360, false).await.open().await;
    b.hub.allow_incoming(true);
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    let ((sender, _), (receiver, _)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    // Take the New Token a sends once its session is installed, so the
    // next datagram b reads is c's request.
    let first = message(&a.env, 90);
    a.hub
        .writable(sender)
        .unwrap()
        .queue(&a.env, first.clone())
        .unwrap();
    a.hub.flush(&mut a.env).await.unwrap();
    b.message(receiver, &first).await;
    b.hub.grant(&b.env, address(3), 77).unwrap();
    c.hub
        .start_connect(&mut c.env, &b.info, Some((address(2), 77)))
        .unwrap();
    let budget = b.hub.link(receiver).unwrap().shared.budget.clone();
    let class = Class::Control;
    // Admission now preserves control headroom. Take it only once the
    // introduced request owns its slot and the worker has yet to run.
    c.hub.flush(&mut c.env).await.unwrap();
    b.hub.admit_one(&mut b.env, address(3)).await;
    // Wait for any previous worker's scratch charge to be released.
    // Only this eight-slot hub, its tables and the new inbound flight
    // stay charged.
    let reserved = HUB_BYTES + b.hub.storage() + 8 * 256 + 32 * 1024;
    let pressure = budget
        .wait(class, budget.limit(class) - reserved)
        .await
        .unwrap();
    {
        let mut inbound = std::pin::pin!(b.hub.next(&mut b.env));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(inbound.as_mut().poll(&mut cx).is_pending());
    }
    // The queued verification holds nothing while it waits; take what is
    // left, so the class is full.
    let rest = budget.charge(class, budget.free(class)).unwrap();
    assert_eq!(budget.used(class), budget.limit(class));
    assert!(budget.charge(class, 1).is_err());
    let bytes = message(&a.env, 91);
    a.hub
        .writable(sender)
        .unwrap()
        .queue(&a.env, bytes.clone())
        .unwrap();
    a.hub.flush(&mut a.env).await.unwrap();
    b.message(receiver, &bytes).await;
    b.hub
        .writable(receiver)
        .unwrap()
        .queue(&b.env, bytes.clone())
        .unwrap();
    b.hub.flush(&mut b.env).await.unwrap();
    a.message(sender, &bytes).await;
    drop((pressure, rest));
    let ((_, peer), _) = tokio::try_join!(b.connected(), c.connected()).unwrap();
    assert_eq!(peer.unwrap().hash(), c.info.hash());
    assert_eq!(b.hub.id(a.info.hash()), Some(receiver));
}

#[tokio::test]
async fn incoming_half_full_leaves_capacity_for_an_outbound_handshake() {
    let sim = world();
    let mut hub = Node::new(&sim, 2, 1360, true).await.open().await;
    hub.hub.allow_incoming(true);
    let mut sessions = Vec::new();
    for host in 3..7 {
        let mut client = Node::new(&sim, host, 1360, false).await.open().await;
        client
            .hub
            .start_connect(&mut client.env, &hub.info, None)
            .unwrap();
        let (_, (_, peer)) = tokio::try_join!(client.connected(), hub.connected()).unwrap();
        assert_eq!(peer.unwrap().hash(), client.info.hash());
        sessions.push(client);
    }
    let mut exit = Node::new(&sim, 7, 1360, true).await.open().await;
    exit.hub.allow_incoming(true);
    let opening = hub
        .hub
        .start_connect(&mut hub.env, &exit.info, None)
        .unwrap();
    let ((id, peer), _) = tokio::try_join!(hub.connected(), exit.connected()).unwrap();
    assert_eq!(id, opening);
    assert!(peer.is_none());
    assert!(sessions.iter().all(|s| hub.hub.id(s.info.hash()).is_some()));
}

#[tokio::test]
async fn authenticated_rebind_replaces_old_endpoint_then_idles_out() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1360, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1360, true).await.open().await;
    let mut moved = Node::seeded(&sim, 3, 1360, false, 1).await.open().await;
    assert_eq!(a.info.hash(), moved.info.hash());
    moved.env = sim.env(55);
    b.hub.allow_incoming(true);
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    let (_, (old, _)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    moved
        .hub
        .start_connect(&mut moved.env, &b.info, None)
        .unwrap();
    let (_, (new, _)) = tokio::try_join!(moved.connected(), async {
        assert!(matches!(b.hub.next(&mut b.env).await,
            Ok(Event::Ended { id, reason: Error::Replaced }) if id == old));
        b.connected().await
    })
    .unwrap();
    assert_eq!(b.hub.id(a.info.hash()), Some(new));
    assert_eq!(b.hub.link(new).unwrap().remote(), address(3));
    // The hub first wakes to give back its expired admission counts.
    let idle = b.env.now() + Duration::from_secs(165);
    while let Some(at) = b.hub.next_deadline().filter(|&at| at < idle) {
        sim.advance(at.saturating_duration_since(b.env.now()));
        b.hub.upkeep_now(&b.env);
    }
    assert_eq!(b.hub.next_deadline(), Some(idle));
    sim.advance(Duration::from_secs(165));
    assert!(matches!(b.hub.next(&mut b.env).await,
        Ok(Event::Ended { id, reason: Error::Idle }) if id == new));
    assert_eq!(b.hub.id(a.info.hash()), None);
    // What is left are the New Tokens issued to the ended links, given
    // back as they expire.
    while let Some(at) = b.hub.next_deadline() {
        sim.advance(at.saturating_duration_since(b.env.now()));
        b.hub.upkeep_now(&b.env);
    }
    assert_eq!(b.hub.storage(), 0);
}

#[tokio::test]
async fn authenticated_migration_requires_path_echo_and_lowers_pmtu_until_validated() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1472, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1472, true).await.open().await;
    b.hub.allow_incoming(true);
    a.hub.start_connect(&mut a.env, &b.info, None).unwrap();
    let ((left, _), (right, _)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    b.net.fault.rebind.store(true, Ordering::Relaxed);
    a.hub
        .control(&a.env, left, &[Block::PathResponse(&[0; 16])])
        .unwrap();
    a.hub.flush(&mut a.env).await.unwrap();
    let pump = |p: &mut Peer| {
        let mut next = std::pin::pin!(p.hub.next(&mut p.env));
        assert!(
            next.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    };
    pump(&mut b);
    assert_eq!(b.hub.link(right).unwrap().remote(), address(1));
    assert_eq!(b.hub.link(right).unwrap().limit().mtu(), 1280);
    pump(&mut a);
    pump(&mut b);
    assert_eq!(b.hub.link(right).unwrap().remote(), address(3));
    // The validated path carries the link's own limit again.
    assert_eq!(b.hub.link(right).unwrap().limit().mtu(), 1500);
    b.hub
        .control(&b.env, right, &[Block::RelayTagRequest])
        .unwrap();
    b.hub.flush(&mut b.env).await.unwrap();
    assert!(matches!(a.hub.next(&mut a.env).await,Ok(Event::Control{id,..}) if id==left));
}
