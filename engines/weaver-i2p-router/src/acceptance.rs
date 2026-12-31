// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Black-box checks at the router's four ports. Every address below is
//! inside a Simulation. The embedding application's address classifier and
//! OS-level socket behavior need their own tests.

use crate::{
    AddressSource, Bootstrap, BootstrapError, BoxFuture, Delta, Env, Family, FamilyCaps,
    Generation, Identity, IdentityError, Page, Prune, RouteFault, RouteKey, Routed, RouterHash,
    RouterNet, RouterStore, SourceId, StoreFault, StoredHistory, StoredRouter, address,
    budget::Budget,
    directory::Verified,
    driver::{self, Router},
    recovery, relay,
    sim::{Counts, SimNet, Simulation},
    tcp::{self, Entropy, Limits},
    tunnels::Owner,
    udp,
};
use bytes::Bytes;
use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Wake, Waker},
    time::{Duration, UNIX_EPOCH},
};
use weaver_i2p_proto::frame::Block;

// Startup without any accepted bootstrap sources or preexisting routers.
#[derive(Default)]
pub(crate) struct Empty(Mutex<Option<Identity>>);

impl Bootstrap for Empty {
    fn sources(&self) -> Vec<SourceId> {
        vec![]
    }
    fn fetch(&self, _: SourceId, _: usize) -> BoxFuture<'_, Result<Routed<Bytes>, BootstrapError>> {
        panic!("unsolicited bootstrap")
    }
}

/// One accepted source. Starting a router, relaying or not, asks it nothing.
struct Unasked;

impl Bootstrap for Unasked {
    fn sources(&self) -> Vec<SourceId> {
        vec![SourceId(1)]
    }
    fn fetch(&self, _: SourceId, _: usize) -> BoxFuture<'_, Result<Routed<Bytes>, BootstrapError>> {
        panic!("unsolicited bootstrap")
    }
}

fn empty_page<T: Send + 'static>() -> BoxFuture<'static, Result<Page<T>, StoreFault>> {
    Box::pin(async {
        Ok(Page {
            rows: vec![],
            more: false,
        })
    })
}

impl RouterStore for Empty {
    fn load_identity(&self) -> BoxFuture<'_, Result<Option<Identity>, IdentityError>> {
        Box::pin(async { Ok(self.0.lock().unwrap().clone()) })
    }
    fn commit_identity<'a>(&'a self, id: &'a Identity) -> BoxFuture<'a, Result<(), StoreFault>> {
        Box::pin(async {
            *self.0.lock().unwrap() = Some(id.clone());
            Ok(())
        })
    }
    fn load_routers(
        &self,
        _: Option<RouterHash>,
        _: usize,
    ) -> BoxFuture<'_, Result<Page<StoredRouter>, StoreFault>> {
        empty_page()
    }
    fn load_router(
        &self,
        _: RouterHash,
    ) -> BoxFuture<'_, Result<Option<StoredRouter>, StoreFault>> {
        Box::pin(async { Ok(None) })
    }
    fn load_history(
        &self,
        _: Option<RouterHash>,
        _: usize,
    ) -> BoxFuture<'_, Result<Page<StoredHistory>, StoreFault>> {
        empty_page()
    }
    fn save(&self, _: Delta) -> BoxFuture<'_, Result<(), StoreFault>> {
        panic!("unexpected write")
    }
    fn prune(&self, _: Prune) -> BoxFuture<'_, Result<bool, StoreFault>> {
        Box::pin(async { Ok(false) })
    }
}

const BOTH: Counts = Counts { tcp: 1, udp: 1 };

fn world() -> Simulation {
    Simulation::new(UNIX_EPOCH + Duration::from_secs(1_800_000_000))
}

fn addr(host: u8) -> SocketAddr {
    SocketAddr::from(([192, 0, 2, host], 12345))
}

fn caps(addr: SocketAddr) -> FamilyCaps {
    FamilyCaps {
        inbound: Some((addr, AddressSource::Forwarded)),
        udp_payload_max: Some(1360),
    }
}

fn route(sim: &Simulation, at: SocketAddr) -> SimNet {
    sim.router(at, RouteKey([7; 32]), caps(at))
}

fn router(net: &SimNet) -> Router {
    Router::new(
        Arc::new(net.clone()),
        Arc::new(Unasked),
        Arc::new(Empty::default()),
        Budget::configured(64).unwrap(),
    )
    .unwrap()
}

// Replay the deterministic identity draw used at startup. The live
// handshake also checks that this really is the listening identity.
fn published(sim: &Simulation, net: &SimNet, seed: u64) -> Verified {
    let mut env = sim.env(seed);
    let (wire, _, _) = recovery::tests::relay_identity(&mut env, &net.capabilities().borrow());
    Verified::parse(wire, tcp::wall(&env).unwrap()).unwrap()
}

#[tokio::test]
async fn a_route_that_admits_one_destination_refuses_every_other_dial_and_datagram() {
    let sim = world();
    let net = route(&sim, addr(1));
    let allowed = route(&sim, addr(2));
    net.allow_only(addr(2));
    let _inbox = allowed.udp(Family::V4).await.unwrap().unwrap();
    let mut owner = router(&net);
    let mut env = sim.env(1);
    let mut client = owner
        .start(&mut env, Limits::default(), false)
        .await
        .unwrap();
    let mut hub = client.udp(Family::V4, 8).await.unwrap().unwrap();

    // The route admits only `addr(2)`. Each other address has a live
    // receiver, so a dial or send that got past the route would succeed
    // and leave evidence even if the handshake failed.
    for (i, to) in [addr(3), addr(4), addr(5)].into_iter().enumerate() {
        let sink = route(&sim, to);
        let _listener = sink.listen().await.unwrap().unwrap();
        let _packets = sink.udp(Family::V4).await.unwrap().unwrap();
        assert_eq!(sink.bindings(), BOTH);
        let peer = published(&sim, &sink, i as u64 + 10);
        let hash = peer.hash();
        hub.start_connect(&mut env, &peer, None).unwrap();
        client.directory().restore(peer).unwrap();
        let entropy = Entropy::draw(&mut env);
        assert!(matches!(
            client.connect(&env, hash, entropy).await,
            Err(driver::Error::Link(tcp::Error::Route(RouteFault::Refused)))
        ));
        // Exercise a mixed batch, including an allowed destination.
        hub.probe(to, Bytes::from_static(&[1; 64])).unwrap();
        hub.probe(addr(2), Bytes::from_static(&[2; 64])).unwrap();
        hub.flush(&mut env).await.unwrap();
        assert_eq!(sink.queued(), Counts::default());
        assert_eq!(allowed.queued().udp, i + 1);
        assert_eq!(
            net.refused(),
            Counts {
                tcp: i + 1,
                udp: 2 * (i + 1)
            }
        );
    }
    // A hidden record has no host. The address supplied with its
    // introduction must go through the same admission check.
    let to = addr(6);
    let sink = route(&sim, to);
    let _packets = sink.udp(Family::V4).await.unwrap().unwrap();
    let (wire, _, _) = recovery::tests::test_identity(&mut env, &sink.capabilities().borrow());
    let peer = Verified::parse(wire, tcp::wall(&env).unwrap()).unwrap();
    let invalid = SocketAddr::new(to.ip(), 0);
    assert!(matches!(
        hub.start_connect(&mut env, &peer, Some((invalid, 77))),
        Err(udp::Error::Endpoint(udp::Unusable::Absent))
    ));
    let before = net.refused().udp;
    hub.start_connect(&mut env, &peer, Some((to, 77))).unwrap();
    hub.flush(&mut env).await.unwrap();
    assert_eq!(net.refused().udp, before + 1);
    assert_eq!(sink.queued().udp, 0);
}

#[tokio::test]
async fn failed_start_drops_partial_listener_and_down_route_stays_closed() {
    let sim = world();
    let net = route(&sim, addr(1));
    let mut env = sim.env(1);
    let mut owner = router(&net);
    // Force the second bind to fail after NTCP2 has started listening.
    let occupied = net.udp(Family::V4).await.unwrap().unwrap();
    assert!(matches!(
        owner
            .start_with_relay(
                &mut env,
                Limits::default(),
                false,
                Some(relay::Options::default())
            )
            .await,
        Err(driver::Error::Datagram(udp::Error::Route(_)))
    ));
    assert_eq!(net.bindings(), Counts { tcp: 0, udp: 1 });
    drop(occupied);
    assert_eq!(net.bindings(), Counts::default());
    net.change(None);
    assert!(matches!(
        owner.start(&mut env, Limits::default(), false).await,
        Err(driver::Error::Route)
    ));
    assert_eq!(net.bindings(), Counts::default());
}

#[tokio::test]
async fn client_only_stays_hidden_on_a_forwarded_route_and_sends_outbound() {
    let sim = world();
    let left = route(&sim, addr(1));
    let right = route(&sim, addr(2));
    let empty = Arc::new(Empty::default());
    let mut configured = driver::Configured::new(
        Arc::new(left.clone()),
        empty.clone(),
        empty,
        driver::Settings::default(),
    )
    .unwrap();
    let mut a = sim.env(1);
    let mut client = configured.activate(&mut a, false).await.unwrap();
    // The provider offers a forwarded address for both transports.
    // Only a saved relay policy can turn it into a listener.
    assert_eq!(left.bindings(), Counts::default());
    assert!(client.relay().unwrap().2.is_none());
    assert!(matches!(client.accept(&a).await, Err(driver::Error::Route)));
    assert!(matches!(
        right.connect(addr(1)).await,
        Err(RouteFault::PeerRefused)
    ));

    let mut b = sim.env(2);
    let mut responder = router(&right);
    let server = responder
        .start_with_relay(
            &mut b,
            Limits::default(),
            false,
            Some(relay::Options::default()),
        )
        .await
        .unwrap();
    let peer = published(&sim, &right, 2);
    assert_eq!(peer.hash(), server.hash());
    client.directory().restore(peer).unwrap();
    let first = Entropy::draw(&mut a);
    let reply = Entropy::draw(&mut b);
    // A dial that fails before it reaches the listener ends the join
    // instead of leaving the accept waiting for a connection.
    let (mut out, mut incoming) =
        tokio::try_join!(client.connect(&a, server.hash(), first), async {
            Ok(server.accept(&b).await?.establish(&b, reply).await?)
        })
        .unwrap();
    // Inspect the signed record actually received by the other peer.
    let record = &incoming.confirmed_record.as_ref().unwrap().0;
    assert_eq!(record.hash(), client.hash());
    let info = record.view();
    assert_eq!(info.options().get(b"caps"), Some(b"HU".as_slice()));
    assert!(
        info.addresses()
            .all(|addr| addr.options.get(b"host").is_none() && addr.options.get(b"port").is_none())
    );
    out.queue(&[Block::DateTime(1_800_000_000)]).unwrap();
    out.flush(&a).await.unwrap();
    assert!(
        incoming
            .receive(&b, |mut blocks| blocks
                .any(|block| matches!(block, Block::DateTime(1_800_000_000))))
            .await
            .unwrap()
    );
    // Nothing here ever makes this router publish its record.
    assert!(!client.relay().unwrap().0.publication_due(a.now()));
    let status = client.diagnostics(Owner::Router);
    assert!(!status.inbound);
    assert!(status.outbound_only);
    let pending = server.diagnostics(Owner::Router);
    assert!(!pending.inbound);
    assert!(!pending.outbound_only);
    assert_eq!((status.tcp_links, status.relayed_tunnels), (1, 0));
    assert_eq!(left.bindings(), Counts::default());
}

#[tokio::test]
async fn edit_cuts_both_authenticated_transports_and_discards_late_completion() {
    let sim = world();
    let left = route(&sim, addr(1));
    let right = route(&sim, addr(2));
    left.allow_only(addr(2));
    right.allow_only(addr(1));
    let mut a = sim.env(1);
    let mut b = sim.env(2);
    let mut initiator = router(&left);
    let mut responder = router(&right);
    let mut client = initiator
        .start(&mut a, Limits::default(), false)
        .await
        .unwrap();
    let mut server = responder
        .start_with_relay(
            &mut b,
            Limits::default(),
            false,
            Some(relay::Options::default()),
        )
        .await
        .unwrap();
    let peer = published(&sim, &right, 2);
    assert_eq!(peer.hash(), server.hash());
    assert_eq!(right.bindings(), BOTH);
    let mut hub = client.udp(Family::V4, 8).await.unwrap().unwrap();
    let id = hub.start_connect(&mut a, &peer, None).unwrap();
    client.directory().restore(peer).unwrap();
    let first = Entropy::draw(&mut a);
    let reply = Entropy::draw(&mut b);
    let (mut out, mut incoming) =
        tokio::try_join!(client.connect(&a, server.hash(), first), async {
            Ok(server.accept(&b).await?.establish(&b, reply).await?)
        })
        .unwrap();
    assert_eq!(incoming.peer(), client.hash());
    assert_eq!(out.peer(), server.hash());
    let server_hub = server.relay().unwrap().2.unwrap();
    async fn connected(hub: &mut udp::Hub, env: &mut impl Env) -> Result<u64, udp::Error> {
        match hub.next(env).await? {
            udp::Event::Connected { id, .. } => Ok(id),
            udp::Event::Ended { reason, .. } => Err(reason),
            _ => panic!("expected authenticated UDP link"),
        }
    }
    let (local, remote) =
        tokio::try_join!(connected(&mut hub, &mut a), connected(server_hub, &mut b)).unwrap();
    assert_eq!(local, id);
    assert_eq!(server_hub.link(remote).unwrap().peer(), client.hash());
    right.next_packet(Some(Duration::from_secs(1)));
    server_hub
        .probe(addr(1), Bytes::from_static(&[3; 64]))
        .unwrap();
    server_hub.flush(&mut b).await.unwrap();
    assert_eq!(left.queued().udp, 1);
    assert_eq!(hub.link(id).unwrap().peer(), server.hash());
    let live = server.diagnostics(Owner::Router);
    assert_eq!((live.tcp_links, live.udp_links), (1, 1));
    assert_eq!(live.bound_port, Some(addr(2).port()));

    // Cut the route inside a worker while a TCP frame, an accepted
    // socket and a UDP datagram still belong to its prior generation.
    let _extra = left.connect(addr(2)).await.unwrap();
    let accepted = server.accept(&b).await.unwrap();
    incoming.queue(&[Block::DateTime(1_800_000_000)]).unwrap();
    let controller = server.reachability(Family::V4).unwrap();
    let cut = right.clone();
    let late = server
        .udp_control(controller, move |_, generation| {
            cut.change(Some((RouteKey([8; 32]), caps(addr(2)))));
            generation
        })
        .await;
    assert!(matches!(
        late,
        Err(driver::Error::Link(tcp::Error::Route(_)))
    ));
    assert_eq!(right.capabilities().borrow().generation, Generation(2));
    assert_eq!(right.bindings(), Counts::default());
    let stale = server.diagnostics(Owner::Router);
    assert_eq!(stale.state, driver::State::RouteDown);
    assert_eq!((stale.tcp_links, stale.udp_links), (0, 0));
    assert_eq!(stale.bound_port, None);
    sim.advance(Duration::from_secs(1));
    assert_eq!(left.queued().udp, 0);
    let entropy = Entropy::draw(&mut b);
    assert!(matches!(
        accepted.establish(&b, entropy).await,
        Err(tcp::Error::Route(_))
    ));
    assert!(matches!(
        incoming.flush(&b).await,
        Err(tcp::Error::Route(_))
    ));
    assert!(
        out.receive(&a, |_| panic!("old frame delivered"))
            .await
            .is_err()
    );
    assert!(matches!(
        server.accept(&b).await,
        Err(driver::Error::Link(tcp::Error::Route(_)))
    ));
    assert!(matches!(server.relay(), Err(driver::Error::Route)));
    assert!(matches!(
        server.udp(Family::V4, 8).await,
        Err(driver::Error::Route)
    ));

    // An old handle's drop must not unbind the replacement generation.
    let _tcp = right.listen().await.unwrap().unwrap();
    let _udp = right.udp(Family::V4).await.unwrap().unwrap();
    drop(server);
    assert_eq!(right.bindings(), BOTH);
    hub.probe(addr(2), Bytes::from_static(&[4; 64])).unwrap();
    left.change(None);
    assert!(matches!(hub.writable(id), Err(udp::Error::Route(_))));
    assert!(matches!(hub.flush(&mut a).await, Err(udp::Error::Route(_))));
    assert!(matches!(hub.next(&mut a).await, Err(udp::Error::Route(_))));
    assert_eq!(right.queued(), Counts::default());
    assert_eq!(left.bindings(), Counts::default());
}

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

impl Wakes {
    fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

#[test]
fn idle_requests_and_listeners_register_no_timers_and_wake_on_revocation() {
    // No Tokio timer driver. Registering even a long idle sleep fails
    // immediately instead of vanishing behind an advance of simulated time.
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let sim = world();
            let left = route(&sim, addr(1));
            let right = route(&sim, addr(2));
            let mut a = sim.env(1);
            let mut b = sim.env(2);
            let mut first = router(&left);
            let mut second = router(&right);
            let mut hidden = first.start(&mut a, Limits::default(), false).await.unwrap();
            let listening = second
                .start_with_relay(
                    &mut b,
                    Limits::default(),
                    false,
                    Some(relay::Options::default()),
                )
                .await
                .unwrap();
            let mut hub = hidden.udp(Family::V4, 8).await.unwrap().unwrap();
            let (_handle, mut requests) = hidden.addresses(1).unwrap();
            let mut udp = Box::pin(hub.next(&mut a));
            let mut tcp = Box::pin(listening.accept(&b));
            let mut open = Box::pin(requests.next(sim.env(3)));
            let counts: [Arc<Wakes>; 3] = std::array::from_fn(|_| Arc::default());
            let wakers = counts.each_ref().map(|w| Waker::from(w.clone()));
            let [mut app_cx, mut tcp_cx, mut udp_cx] = wakers.each_ref().map(Context::from_waker);
            assert!(open.as_mut().poll(&mut app_cx).is_pending());
            assert!(tcp.as_mut().poll(&mut tcp_cx).is_pending());
            assert!(udp.as_mut().poll(&mut udp_cx).is_pending());

            // Drive the hidden router to each actual maintenance deadline.
            // The second router supplies only an idle TCP accept future.
            let clock = sim.env(4);
            let mut save = None;
            for turn in 1..=6 {
                let interval = hidden.next_maintenance().unwrap() - clock.now();
                assert_eq!(interval, Duration::from_secs(600));
                assert!(!hidden.service_maintenance(&clock, clock.now(), false, &mut save, |_| {}));
                sim.advance(interval);
                hidden.timer_woke();
                // A turn signs the hidden record again once it is due, before
                // anything else; that is a signing, never a timer or a write.
                hidden.turn_signs_hidden(&clock, clock.now()).await;
                assert!(hidden.service_maintenance(&clock, clock.now(), false, &mut save, |_| {}));
                assert!(save.is_none(), "idle maintenance submitted a write");
                let stats = hidden.diagnostics(Owner::Router);
                assert_eq!(stats.maintenance_wakeups, turn);
                assert_eq!((stats.sent_bytes, stats.accepted_bytes), (0, 0));
                assert_eq!(counts.each_ref().map(|w| w.count()), [0, 0, 0]);
            }
            assert_eq!(left.queued(), Counts::default());
            assert_eq!(right.queued(), Counts::default());
            left.change(None);
            assert_eq!(counts[1].count(), 0);
            assert!(counts[0].count() > 0 && counts[2].count() > 0);
            right.change(None);
            assert!(counts[1].count() > 0);
            assert!(matches!(open.await, Err(address::Error::Down)));
            assert!(matches!(
                tcp.await,
                Err(driver::Error::Link(tcp::Error::Route(_)))
            ));
            assert!(matches!(udp.await, Err(udp::Error::Route(_))));
        });
}

#[tokio::test]
async fn shutdown_retires_external_hubs_even_when_the_provider_does_not_change() {
    for graceful in [false, true] {
        let sim = world();
        let net = route(&sim, addr(1));
        let mut owner = router(&net);
        let mut env = sim.env(1);
        let run = owner
            .start(&mut env, Limits::default(), false)
            .await
            .unwrap();
        let generation = run.generation();
        let mut hub = run.udp(Family::V4, 8).await.unwrap().unwrap();
        let mut reader = sim.env(2);
        let (result, ()) = tokio::join!(biased; hub.next(&mut reader), async {
            if graceful {
                assert!(matches!(run.shutdown(&env).await.unwrap(), driver::Shutdown::Stopped));
            } else {
                drop(run);
            }
        });
        assert!(matches!(result, Err(udp::Error::Route(_))));
        assert!(matches!(
            hub.flush(&mut env).await,
            Err(udp::Error::Route(_))
        ));
        drop(hub);
        assert_eq!(net.bindings(), Counts::default());
        let restarted = owner
            .start(&mut env, Limits::default(), false)
            .await
            .unwrap();
        assert_eq!(restarted.generation(), generation);
        assert!(restarted.udp(Family::V4, 8).await.unwrap().is_some());
    }
}
