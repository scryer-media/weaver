// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! All sockets and both clocks are local to a Simulation. A scripted
//! datagram fault below operates on ciphertext, outside the endpoint.

use super::*;
use crate::{
    AddressSource, BoxFuture, Capabilities, FamilyCaps, Listener, MayOpen, ROUTER_INFO_MAX,
    RouteKey, Routed, RouterNet, Stream,
    budget::Budget,
    directory::Verified,
    recovery::test_identity,
    sim::{SimEnv, SimNet, Simulation},
    tcp::{Limits, record::I2P},
};
use base64::Engine;
use bytes::Bytes;
use std::{
    io,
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

fn world() -> Simulation {
    Simulation::new(UNIX_EPOCH + Duration::from_secs(1_750_000_000))
}

fn address(host: u8) -> SocketAddr {
    SocketAddr::from(([10, 77, 191, host], 19555))
}

fn caps(host: u8, max: u16, inbound: bool) -> FamilyCaps {
    FamilyCaps {
        udp_payload_max: Some(max),
        inbound: inbound.then_some((address(host), AddressSource::Forwarded)),
    }
}

#[derive(Default)]
struct Fault {
    fail_send: AtomicBool,
    fail_recv: AtomicBool,
    inject: AtomicBool,
    rebind: AtomicBool,
    size: AtomicUsize,
}

struct Network {
    net: SimNet,
    fault: Arc<Fault>,
}

impl RouterNet for Network {
    fn capabilities(&self) -> watch::Receiver<Capabilities> {
        self.net.capabilities()
    }
    fn connect(&self, to: SocketAddr) -> BoxFuture<'_, io::Result<Routed<Stream>>> {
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
    fn poll_send(&self, cx: &mut Context<'_>, batch: &[Outgoing<'_>]) -> Poll<io::Result<usize>> {
        if self.1.fail_send.swap(false, Ordering::Relaxed) {
            return Poll::Ready(Err(io::ErrorKind::NetworkUnreachable.into()));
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
        if !self.1.inject.swap(false, Ordering::Relaxed) {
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
        let mut env = sim.env(seed);
        let net = Arc::new(Network {
            net: sim.router(address(host), KEY, caps(host, max, host != 1)),
            fault: Arc::default(),
        });
        let (signed, tcp, keys) = if public {
            published(&mut env, address(host))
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
    let mut payload = 4096u32.to_be_bytes().to_vec();
    payload.resize(4100, id as u8);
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
async fn published_peer_retries_lost_token_negotiates_and_rejects_forgery_and_replay() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1472, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1472, true).await.open().await;
    b.hub.allow_incoming(true);
    let opening = a.hub.connect(&mut a.env, &b.info, None).await.unwrap();
    assert!(matches!(
        a.hub.connect(&mut a.env, &b.info, None).await,
        Err(Error::Full)
    ));
    a.net.net.next_packet(None);
    a.hub.flush(&a.env).await.unwrap();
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
    a.hub.flush(&a.env).await.unwrap();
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
    b.hub.flush(&b.env).await.unwrap();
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
                reason: 4,
                data: &[],
            }],
        )
        .unwrap();
    b.hub.flush(&b.env).await.unwrap();
    assert!(
        matches!(a.hub.next(&mut a.env).await,Ok(Event::Ended{id,reason:Error::Closed(4)}) if id==left)
    );
    assert!(a.hub.id(b.info.hash()).is_none());
}

#[tokio::test]
async fn introduced_hidden_peer_uses_smaller_suite_and_revoke_fences_queued_traffic() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1280, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1280, false).await.open().await;
    assert!(matches!(
        a.hub.connect(&mut a.env, &b.info, None).await,
        Err(Error::Address)
    ));
    b.hub.grant(&b.env, address(1), 77).unwrap();
    let opening = a
        .hub
        .connect(&mut a.env, &b.info, Some((address(2), 77)))
        .await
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
    a.net.net.change(Some((KEY, caps(1, 1280, false))));
    assert!(matches!(a.hub.flush(&a.env).await, Err(Error::Route)));
    assert!(matches!(a.hub.link(left), Err(Error::Route)));
    assert!(matches!(a.hub.writable(left), Err(Error::Route)));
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
        rx.receive(&b.env, |_, _| true).await,
        Err(Error::Socket)
    ));
    assert_eq!(a.net.net.bindings().udp, 0);
    assert_eq!(b.net.net.bindings().udp, 0);
    let generation = tx.generation();
    let mut tx = Socket::open(&a.tcp, Family::V4).await.unwrap().unwrap();
    let mut rx = Socket::open(&b.tcp, Family::V4).await.unwrap().unwrap();
    assert_eq!(tx.generation(), generation);
    let (read, write) = tokio::join!(biased; rx.receive(&b.env,|from,bytes|from==address(1) && bytes==packet.payload),tx.send(&a.env,std::slice::from_ref(&packet)));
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
            .receive(&b.env, |from, wire| {
                assert_eq!(from, address(1));
                wire == valid.payload
            })
            .await
            .unwrap(),
        1
    );
    assert_eq!(receiver.discarded_bytes(), 40);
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
    let mut waiting = std::pin::pin!(receiver.receive(&b.env, |_, _| true));
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert!(!signal.0.load(Ordering::Relaxed));
    b.net.net.change(None);
    assert!(signal.0.load(Ordering::Relaxed));
    assert!(matches!(waiting.await, Err(Error::Route)));
}

#[tokio::test]
async fn subminimum_payload_and_missing_family_never_open_udp() {
    let sim = world();
    let a = Node::new(&sim, 1, 1279, false).await;
    for family in [Family::V4, Family::V6] {
        assert!(Socket::open(&a.tcp, family).await.unwrap().is_none());
    }
    assert_eq!(a.tcp.shared.budget.used(Class::Links), 0);
}

#[test]
fn mtu_and_negotiation_boundaries_include_the_correct_headers() {
    for (family, overhead) in [(Family::V4, 28), (Family::V6, 48)] {
        assert!(Limit::route(family, 1279).is_none());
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
async fn repeated_challenges_leave_room_for_a_new_source_without_amplification() {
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
    short.hub.flush(&short.env).await.unwrap();
    let mut sources = Vec::new();
    for host in 3..=6 {
        let mut peer = Node::new(&sim, host, 1360, false).await.open().await;
        for n in 1..=4 {
            peer.hub
                .probe(address(2), request(n, &[0; 32]).into())
                .unwrap();
        }
        peer.hub.flush(&peer.env).await.unwrap();
        sources.push(peer);
    }
    let mut fresh = Node::new(&sim, 1, 1360, false).await.open().await;
    let id = fresh
        .hub
        .connect(&mut fresh.env, &listener.info, None)
        .await
        .unwrap();
    let ((opened, _), (_, peer)) =
        tokio::try_join!(fresh.connected(), listener.connected()).unwrap();
    assert_eq!(opened, id);
    assert_eq!(peer.unwrap().hash(), fresh.info.hash());
    assert_eq!(short.net.net.queued().udp, 0);
    assert_eq!(
        sources
            .iter()
            .map(|p| p.net.net.queued().udp)
            .sum::<usize>(),
        13
    );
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
    let id = a.hub.connect(&mut a.env, &b.info, None).await.unwrap();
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
    a.hub.connect(&mut a.env, &b.info, None).await.unwrap();
    let ((sender, _), (receiver, _)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    b.hub.grant(&b.env, address(3), 77).unwrap();
    c.hub
        .connect(&mut c.env, &b.info, Some((address(2), 77)))
        .await
        .unwrap();
    let budget = b.hub.link(receiver).unwrap().shared.budget.clone();
    let class = Class::Control;
    // Admission now preserves control headroom. Take it only once the
    // introduced request owns its slot and the worker has yet to run.
    c.hub.flush(&c.env).await.unwrap();
    b.hub.admit_one(&mut b.env, address(3)).await;
    // Wait for any previous worker's scratch charge to be released.
    // Only this eight-slot hub and the new inbound flight stay charged.
    let reserved = 512 * 1024 + 8 * 256 + 32 * 1024;
    let pressure = budget
        .wait(class, budget.limit(class) - reserved)
        .await
        .unwrap();
    {
        let mut inbound = std::pin::pin!(b.hub.next(&mut b.env));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(inbound.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(budget.used(class), budget.limit(class));
    assert!(matches!(
        b.hub.worker(|| Ok(())).await,
        Err(Error::Budget(_))
    ));
    let bytes = message(&a.env, 91);
    a.hub
        .writable(sender)
        .unwrap()
        .queue(&a.env, bytes.clone())
        .unwrap();
    a.hub.flush(&a.env).await.unwrap();
    b.message(receiver, &bytes).await;
    b.hub
        .writable(receiver)
        .unwrap()
        .queue(&b.env, bytes.clone())
        .unwrap();
    b.hub.flush(&b.env).await.unwrap();
    a.message(sender, &bytes).await;
    drop(pressure);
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
            .connect(&mut client.env, &hub.info, None)
            .await
            .unwrap();
        let (_, (_, peer)) = tokio::try_join!(client.connected(), hub.connected()).unwrap();
        assert_eq!(peer.unwrap().hash(), client.info.hash());
        sessions.push(client);
    }
    let mut exit = Node::new(&sim, 7, 1360, true).await.open().await;
    exit.hub.allow_incoming(true);
    let opening = hub
        .hub
        .connect(&mut hub.env, &exit.info, None)
        .await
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
    a.hub.connect(&mut a.env, &b.info, None).await.unwrap();
    let (_, (old, _)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    moved
        .hub
        .connect(&mut moved.env, &b.info, None)
        .await
        .unwrap();
    let (_, (new, _)) = tokio::try_join!(moved.connected(), async {
        assert!(matches!(b.hub.next(&mut b.env).await,
            Ok(Event::Ended { id, reason: Error::Replaced }) if id == old));
        b.connected().await
    })
    .unwrap();
    assert_eq!(b.hub.id(a.info.hash()), Some(new));
    assert_eq!(b.hub.link(new).unwrap().remote(), address(3));
    assert_eq!(
        b.hub.next_deadline(),
        Some(b.env.now() + Duration::from_secs(165))
    );
    sim.advance(Duration::from_secs(165));
    assert!(matches!(b.hub.next(&mut b.env).await,
        Ok(Event::Ended { id, reason: Error::Idle }) if id == new));
    assert_eq!(b.hub.id(a.info.hash()), None);
    assert_eq!(b.hub.next_deadline(), None);
}

#[tokio::test]
async fn authenticated_migration_requires_path_echo_and_reduces_pmtu() {
    let sim = world();
    let mut a = Node::new(&sim, 1, 1472, false).await.open().await;
    let mut b = Node::new(&sim, 2, 1472, true).await.open().await;
    b.hub.allow_incoming(true);
    a.hub.connect(&mut a.env, &b.info, None).await.unwrap();
    let ((left, _), (right, _)) = tokio::try_join!(a.connected(), b.connected()).unwrap();
    b.net.fault.rebind.store(true, Ordering::Relaxed);
    a.hub
        .control(&a.env, left, &[Block::PathResponse(&[0; 16])])
        .unwrap();
    a.hub.flush(&a.env).await.unwrap();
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
    b.hub
        .control(&b.env, right, &[Block::RelayTagRequest])
        .unwrap();
    b.hub.flush(&b.env).await.unwrap();
    assert!(matches!(a.hub.next(&mut a.env).await,Ok(Event::Control{id,..}) if id==left));
}
