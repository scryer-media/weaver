// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::time::Duration;

use crate::proxies::{LegDown, ProxySecrets, RouteLeg};
use weaver_server_base::clock::{ManualClock, RuntimeClock};

fn interface(id: u32) -> EgressInterface {
    EgressInterface {
        id,
        name: format!("eth-{id}"),
        binding: EgressBinding::Interface {
            name: format!("eth{id}"),
        },
        enabled: true,
        download_bps: None,
        upload_bps: None,
        quota: Default::default(),
    }
}

fn wireguard(id: u32, revision: u64) -> ProxyProfile {
    ProxyProfile {
        dns_profile_id: 0,
        id,
        name: format!("wg-{id}"),
        kind: ProxyKind::WireGuard,
        enabled: true,
        host: "vpn.invalid".into(),
        port: 51820,
        dns_servers: vec![],
        tunnel_addresses: vec![],
        peer_public_key: None,
        mtu: 1420,
        keepalive_seconds: None,
        timeout_seconds: 5,
        host_key_fingerprint: None,
        natpmp: false,
        forwarded_port: None,
        i2p: None,
        i2p_mode: Default::default(),
        revision,
        registered_dns_servers: None,
        secrets: ProxySecrets::default(),
    }
}

fn configured(
    egresses: &[EgressInterface],
    profiles: &[ProxyProfile],
) -> (Arc<RouteHealth>, mpsc::UnboundedReceiver<RouteEvent>) {
    let (health, events, _) = clocked(egresses, profiles, &[], every_path(egresses, profiles));
    (health, events)
}

fn clocked(
    egresses: &[EgressInterface],
    profiles: &[ProxyProfile],
    pools: &[ProxyPool],
    routes: Vec<Route>,
) -> (
    Arc<RouteHealth>,
    mpsc::UnboundedReceiver<RouteEvent>,
    Arc<ManualClock>,
) {
    let clock = Arc::new(ManualClock::default());
    let health = RouteHealth::with_clock(clock.clone());
    configure_with(&health, egresses, profiles, pools, routes);
    let events = health.subscribe();
    (health, events, clock)
}

fn configure(health: &RouteHealth, egresses: &[EgressInterface], profiles: &[ProxyProfile]) {
    let routes = every_path(egresses, profiles);
    configure_with(health, egresses, profiles, &[], routes);
}

// A route on each egress through each proxy alone and atop each other one.
fn every_path(egresses: &[EgressInterface], profiles: &[ProxyProfile]) -> Vec<Route> {
    let mut rungs = Vec::new();
    for top in profiles {
        rungs.push(Rung::Proxy { id: top.id });
        for beneath in profiles.iter().filter(|beneath| beneath.id != top.id) {
            rungs.push(Rung::Chain {
                ids: vec![beneath.id, top.id],
            });
        }
    }
    egresses
        .iter()
        .map(|egress| route(egress.id, rungs.clone()))
        .collect()
}

fn configure_with(
    health: &RouteHealth,
    egresses: &[EgressInterface],
    profiles: &[ProxyProfile],
    pools: &[ProxyPool],
    routes: Vec<Route>,
) {
    health.configure(
        &egresses.iter().map(|e| (e.id, e.clone())).collect(),
        &profiles.iter().map(|p| (p.id, p.clone())).collect(),
        &pools.iter().map(|p| (p.id, p.clone())).collect(),
        routes,
    );
}

fn pool(id: u32, members: &[u32]) -> ProxyPool {
    ProxyPool {
        id,
        name: format!("pool-{id}"),
        kind: ProxyKind::WireGuard,
        member_ids: members.to_vec(),
        enabled: true,
    }
}

// A saved route of one leg on `egress` over `rungs`.
fn route(egress: u32, rungs: Vec<Rung>) -> Route {
    Route {
        legs: vec![RouteLeg {
            egress_id: egress,
            weight: 1,
            path: LegPath::Ladder {
                rungs,
                direct_fallback: false,
            },
        }],
        failover: Default::default(),
    }
}

fn changes(events: &[RouteEvent]) -> Vec<(RouteChange, RouteKind, &str)> {
    events
        .iter()
        .map(|event| (event.change, event.kind, event.name.as_str()))
        .collect()
}

fn down(reason: LegDown) -> EgressHealth {
    EgressHealth::Down(reason)
}

// Everything told so far. Each turn is told as it is seen, so what was
// told is all there is.
fn told(downs: &mut mpsc::UnboundedReceiver<RouteEvent>) -> Vec<RouteEvent> {
    let mut told = Vec::new();
    while let Ok(down) = downs.try_recv() {
        told.push(down);
    }
    told
}

// An interface seen up and then down is told once, with its egress, kind,
// name and reason. Staying down, or a health check that cannot tell, says
// nothing more; up again is told up, and down again after the quiet period
// is told down again.
#[test]
fn an_interface_up_then_down_is_told_once_per_turn() {
    let (health, mut downs) = configured(&[interface(3)], &[]);
    health.egress(3, &EgressHealth::Up);
    health.egress(3, &down(LegDown::InterfaceDown));
    assert_eq!(
        told(&mut downs),
        vec![RouteEvent {
            change: RouteChange::Down,
            egress_id: 3,
            kind: RouteKind::Interface,
            name: "eth-3".into(),
            reason: Some(LegDown::InterfaceDown),
        }]
    );
    health.egress(3, &down(LegDown::InterfaceDown));
    health.egress(3, &down(LegDown::InterfaceMissing));
    health.egress(3, &EgressHealth::Unknown);
    assert_eq!(told(&mut downs), vec![]);
    health.egress(3, &EgressHealth::Up);
    health.egress(3, &EgressHealth::Unknown);
    assert_eq!(
        told(&mut downs),
        vec![RouteEvent {
            change: RouteChange::Up,
            egress_id: 3,
            kind: RouteKind::Interface,
            name: "eth-3".into(),
            reason: None,
        }]
    );
}

// A route down from the start was never up, so nothing is told until it
// has been up.
#[test]
fn a_route_down_at_the_start_is_not_told() {
    let (health, mut downs) = configured(&[interface(3)], &[wireguard(5, 1)]);
    let hop = health.watcher(3, &[], 5, 1);
    health.egress(3, &down(LegDown::InterfaceMissing));
    hop.failing(&ProxyFault::ConnectionClosed);
    assert_eq!(told(&mut downs), vec![]);
    health.egress(3, &EgressHealth::Up);
    health.egress(3, &down(LegDown::InterfaceDown));
    assert_eq!(told(&mut downs).len(), 1);
}

// A disabled or deleted egress, or one whose binding was edited, is not
// told: the edit forgets that it was up.
#[test]
fn a_disabled_deleted_or_edited_egress_is_not_told() {
    let system = EgressInterface {
        binding: EgressBinding::System,
        ..interface(4)
    };
    let (health, mut downs) = configured(&[interface(3), system], &[]);
    health.egress(3, &EgressHealth::Up);
    let mut edited = interface(3);
    edited.binding = EgressBinding::Interface {
        name: "wlan0".into(),
    };
    configure(&health, &[edited.clone()], &[]);
    health.egress(3, &down(LegDown::InterfaceMissing));
    assert_eq!(told(&mut downs), vec![]);

    health.egress(3, &EgressHealth::Up);
    edited.enabled = false;
    configure(&health, &[edited.clone()], &[]);
    health.egress(3, &down(LegDown::EgressDisabled));
    assert_eq!(told(&mut downs), vec![]);

    edited.enabled = true;
    configure(&health, &[edited], &[]);
    health.egress(3, &EgressHealth::Up);
    configure(&health, &[], &[]);
    health.egress(3, &down(LegDown::InterfaceMissing));
    assert_eq!(told(&mut downs), vec![]);
}

// A rename or a rate edit keeps what was seen, and the down names the
// egress as it is now.
#[test]
fn an_egress_renamed_keeps_what_was_seen() {
    let (health, mut downs) = configured(&[interface(3)], &[]);
    health.egress(3, &EgressHealth::Up);
    let renamed = EgressInterface {
        name: "uplink".into(),
        download_bps: Some(1_000),
        ..interface(3)
    };
    configure(&health, &[renamed], &[]);
    health.egress(3, &down(LegDown::InterfaceDown));
    assert_eq!(told(&mut downs)[0].name, "uplink");
}

// A proxy whose hop worked and then failed is told once, as the proxy on
// its egress, with the fault as the reason.
#[test]
fn a_proxy_up_then_down_is_told_once() {
    let (health, mut downs) = configured(&[interface(3)], &[wireguard(5, 1)]);
    let hop = health.watcher(3, &[], 5, 1);
    hop.working();
    hop.failing(&ProxyFault::ConnectionClosed);
    assert_eq!(
        told(&mut downs),
        vec![RouteEvent {
            change: RouteChange::Down,
            egress_id: 3,
            kind: RouteKind::WireGuard,
            name: "wg-5".into(),
            reason: Some(LegDown::ProxyFailing(ProxyFault::ConnectionClosed)),
        }]
    );
    // Another hop of the same proxy on the same egress is the same route.
    let other = health.watcher(3, &[], 5, 1);
    other.failing(&ProxyFault::ConnectionClosed);
    hop.failing(&ProxyFault::ConnectionClosed);
    assert_eq!(told(&mut downs), vec![]);
}

// A proxy the operator disabled, deleted or edited is not told, nor is a
// hop built from its old revision.
#[test]
fn a_disabled_deleted_or_edited_proxy_is_not_told() {
    let (health, mut downs) = configured(&[interface(3)], &[wireguard(5, 1)]);
    let old = health.watcher(3, &[], 5, 1);
    old.working();
    configure(&health, &[interface(3)], &[wireguard(5, 2)]);
    old.failing(&ProxyFault::ConnectionClosed);
    let new = health.watcher(3, &[], 5, 2);
    new.failing(&ProxyFault::ConnectionClosed);
    assert_eq!(told(&mut downs), vec![]);

    new.working();
    let mut disabled = wireguard(5, 2);
    disabled.enabled = false;
    configure(&health, &[interface(3)], &[disabled]);
    new.failing(&ProxyFault::ConnectionClosed);
    assert_eq!(told(&mut downs), vec![]);

    configure(&health, &[interface(3)], &[wireguard(5, 2)]);
    new.working();
    configure(&health, &[interface(3)], &[]);
    new.failing(&ProxyFault::ConnectionClosed);
    assert_eq!(told(&mut downs), vec![]);
}

// A pool with one member down is still up and tells nothing, nor does the
// member, which is used only in the pool. Once every member is down the
// pool is told down once, by its own name; a member back is the pool up.
#[test]
fn a_pool_is_down_only_once_every_member_is() {
    let (health, mut events, _) = clocked(
        &[interface(3)],
        &[wireguard(5, 1), wireguard(6, 1)],
        &[pool(10, &[5, 6])],
        vec![route(3, vec![Rung::Pool { id: 10 }])],
    );
    let first = health.watcher(3, &[], 5, 1);
    let second = health.watcher(3, &[], 6, 1);
    first.working();
    second.working();
    first.failing(&ProxyFault::ConnectionClosed);
    assert_eq!(told(&mut events), vec![]);
    second.failing(&ProxyFault::ConnectionClosed);
    second.failing(&ProxyFault::ConnectionClosed);
    assert_eq!(
        told(&mut events),
        vec![RouteEvent {
            change: RouteChange::Down,
            egress_id: 3,
            kind: RouteKind::Pool,
            name: "pool-10".into(),
            reason: Some(LegDown::PoolFailing {
                member: "wg-6".into(),
                fault: ProxyFault::ConnectionClosed,
            }),
        }]
    );
    first.working();
    assert_eq!(
        changes(&told(&mut events)),
        vec![(RouteChange::Up, RouteKind::Pool, "pool-10")]
    );
}

// A proxy used alone as well as in a pool on the same egress tells as
// itself; so does each proxy of a chain.
#[test]
fn a_proxy_used_alone_or_in_a_chain_tells_as_itself() {
    let (health, mut events, _) = clocked(
        &[interface(3)],
        &[wireguard(5, 1), wireguard(6, 1), wireguard(7, 1)],
        &[pool(10, &[5, 6])],
        vec![
            route(3, vec![Rung::Pool { id: 10 }]),
            route(3, vec![Rung::Proxy { id: 5 }]),
            route(3, vec![Rung::Chain { ids: vec![6, 7] }]),
        ],
    );
    for proxy in [5, 7] {
        let hop = health.watcher(3, &[], proxy, 1);
        hop.working();
        hop.failing(&ProxyFault::ConnectionClosed);
    }
    assert_eq!(
        changes(&told(&mut events)),
        vec![
            (RouteChange::Down, RouteKind::WireGuard, "wg-5"),
            (RouteChange::Down, RouteKind::WireGuard, "wg-7"),
        ]
    );
}

// After a route is told down, a second down inside the quiet period waits,
// and is told when the period ends if the route is still down.
#[test]
fn the_quiet_period_holds_a_second_down() {
    let (health, mut events, clock) = clocked(&[interface(3)], &[], &[], vec![]);
    health.egress(3, &EgressHealth::Up);
    health.egress(3, &down(LegDown::InterfaceDown));
    health.egress(3, &EgressHealth::Up);
    health.egress(3, &down(LegDown::InterfaceDown));
    assert_eq!(
        changes(&told(&mut events)),
        vec![
            (RouteChange::Down, RouteKind::Interface, "eth-3"),
            (RouteChange::Up, RouteKind::Interface, "eth-3"),
        ]
    );
    let due = health.due().expect("a down waits");
    clock.advance(QUIET_PERIOD - Duration::from_secs(1));
    health.settle();
    assert_eq!(told(&mut events), vec![]);
    clock.advance(Duration::from_secs(1));
    assert_eq!(clock.now(), due);
    health.settle();
    assert_eq!(
        changes(&told(&mut events)),
        vec![(RouteChange::Down, RouteKind::Interface, "eth-3")]
    );
    assert_eq!(health.due(), None);
}

// A route flapping down, up, down, up inside the quiet period is told down
// once and up once. Once it holds, the last told matches it: up stays as
// told, and a flap that ends down is told down when the period ends.
#[test]
fn a_flapping_route_is_told_one_down_and_one_up() {
    let (health, mut events, clock) = clocked(&[interface(3)], &[], &[], vec![]);
    health.egress(3, &EgressHealth::Up);
    for _ in 0..2 {
        health.egress(3, &down(LegDown::InterfaceDown));
        health.egress(3, &EgressHealth::Up);
    }
    let flap = vec![
        (RouteChange::Down, RouteKind::Interface, "eth-3"),
        (RouteChange::Up, RouteKind::Interface, "eth-3"),
    ];
    assert_eq!(changes(&told(&mut events)), flap);
    clock.advance(QUIET_PERIOD);
    health.settle();
    assert_eq!(told(&mut events), vec![]);

    for _ in 0..2 {
        health.egress(3, &down(LegDown::InterfaceDown));
        health.egress(3, &EgressHealth::Up);
    }
    health.egress(3, &down(LegDown::InterfaceDown));
    assert_eq!(changes(&told(&mut events)), flap);
    clock.advance(QUIET_PERIOD);
    health.settle();
    assert_eq!(
        changes(&told(&mut events)),
        vec![(RouteChange::Down, RouteKind::Interface, "eth-3")]
    );
}

// While its egress is down a proxy tells nothing, and a fault that is the
// egress's own tells nothing either. Back up, the proxy starts again as
// never seen up; one told down before is told up when it works again.
#[test]
fn a_proxy_is_silent_while_its_egress_is_down() {
    let (health, mut events, _) = clocked(&[interface(3)], &[wireguard(5, 1)], &[], vec![]);
    let hop = health.watcher(3, &[], 5, 1);
    health.egress(3, &EgressHealth::Up);
    hop.working();
    hop.failing(&ProxyFault::NoRouteVia { via: "eth3".into() });
    hop.failing(&ProxyFault::EgressUnusable {
        cause: std::io::Error::other("no such device").into(),
    });
    assert_eq!(told(&mut events), vec![]);

    hop.failing(&ProxyFault::ConnectionClosed);
    health.egress(3, &down(LegDown::InterfaceDown));
    hop.working();
    hop.failing(&ProxyFault::ConnectionClosed);
    assert_eq!(
        changes(&told(&mut events)),
        vec![
            (RouteChange::Down, RouteKind::WireGuard, "wg-5"),
            (RouteChange::Down, RouteKind::Interface, "eth-3"),
        ]
    );

    health.egress(3, &EgressHealth::Up);
    hop.failing(&ProxyFault::ConnectionClosed);
    assert_eq!(
        changes(&told(&mut events)),
        vec![(RouteChange::Up, RouteKind::Interface, "eth-3")]
    );
    hop.working();
    assert_eq!(
        changes(&told(&mut events)),
        vec![(RouteChange::Up, RouteKind::WireGuard, "wg-5")]
    );
}

fn http(id: u32) -> ProxyProfile {
    ProxyProfile {
        name: format!("http-{id}"),
        kind: ProxyKind::HttpConnect,
        ..wireguard(id, 1)
    }
}

// What the stage beneath a test hop does with the hop's next dial to its
// proxy's endpoint.
#[derive(Clone, Copy)]
enum Beneath {
    // The endpoint is an HTTP proxy that takes the CONNECT.
    Answers,
    // The endpoint refuses the connection.
    Refuses,
    // The egress has no route to the endpoint.
    NoRoute,
}

struct Stage {
    next: Mutex<Beneath>,
    far: Mutex<Vec<tokio::io::DuplexStream>>,
}
#[async_trait::async_trait]
impl weaver_tunnel::pipe::Dialer for Stage {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }
    async fn dial(
        &self,
        _: &weaver_tunnel::pipe::Target,
    ) -> Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
        use std::io;
        use tokio::io::AsyncWriteExt;
        use weaver_tunnel::pipe::{DialError, Dialed, DialedStream};
        let next = *self.next.lock().unwrap();
        match next {
            Beneath::Refuses => Err(DialError::Refused(io::Error::from(
                io::ErrorKind::ConnectionRefused,
            ))),
            Beneath::NoRoute => Err(DialError::Egress(io::Error::new(
                io::ErrorKind::NetworkUnreachable,
                weaver_tunnel::pipe::NoRouteVia::new("eth3", "network is unreachable"),
            ))),
            Beneath::Answers => {
                let (near, mut far) = tokio::io::duplex(1024);
                far.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                    .await
                    .unwrap();
                // The far end stays open so the hop can write its request.
                self.far.lock().unwrap().push(far);
                Ok(Dialed {
                    stream: DialedStream::Tunnel(Box::new(near)),
                    outcome: Default::default(),
                    path: Default::default(),
                    peer: None,
                    source: None,
                    setup: None,
                    read_mark: None,
                })
            }
        }
    }
    fn budget(&self) -> Duration {
        Duration::from_secs(5)
    }
    fn describe(&self) -> String {
        "scripted stage".into()
    }
}

// A real HTTP CONNECT hop for proxy `proxy` on egress 3, above the proxies
// `beneath`, telling route health of its turns as a running one does.
struct Hop {
    stage: Arc<Stage>,
    hop: weaver_tunnel::pipe::TransportHop,
}
impl Hop {
    fn new(health: &Arc<RouteHealth>, beneath: &[u32], proxy: u32) -> Self {
        let stage = Arc::new(Stage {
            next: Mutex::new(Beneath::Answers),
            far: Mutex::default(),
        });
        let hop = weaver_tunnel::pipe::TransportHop::new(
            proxy,
            weaver_tunnel::transport::TransportProxy {
                kind: weaver_tunnel::transport::TransportKind::HttpConnect,
                host: "192.0.2.1".into(),
                port: 8080,
                username: None,
                password: None,
            },
            stage.clone(),
            Duration::from_secs(5),
            weaver_tunnel::pipe::Naming::Proxy,
            std::sync::Arc::new(weaver_tunnel::pipe::NamesSlot::new(
                weaver_tunnel::pipe::Names::new(weaver_tunnel::pipe::DnsChoice::System, None),
            )),
            weaver_tunnel::pipe::HopFailure::watched(health.watcher(3, beneath, proxy, 1)),
        );
        Self { stage, hop }
    }
    // Whether a dial through the hop works, with the stage beneath doing
    // `beneath`.
    async fn dial(&self, beneath: Beneath) -> bool {
        use weaver_tunnel::pipe::Dialer;
        *self.stage.next.lock().unwrap() = beneath;
        self.hop
            .dial(&weaver_tunnel::pipe::Target {
                host: "192.0.2.9".into(),
                port: 119,
                purpose: weaver_tunnel::pipe::Purpose::Probe,
                addresses: Vec::new(),
            })
            .await
            .is_ok()
    }
}

// A proxy seen up before its egress went down, and not failing since, is
// told down when it fails once the egress is back, and so is a pool of
// such proxies once every member fails.
#[tokio::test]
async fn a_proxy_failing_after_its_egress_came_back_is_told() {
    let (health, mut events, _) = clocked(
        &[interface(3)],
        &[http(5), http(6), http(7)],
        &[pool(10, &[6, 7])],
        vec![
            route(3, vec![Rung::Proxy { id: 5 }]),
            route(3, vec![Rung::Pool { id: 10 }]),
        ],
    );
    health.egress(3, &EgressHealth::Up);
    let hops = [5, 6, 7].map(|proxy| Hop::new(&health, &[], proxy));
    for hop in &hops {
        assert!(hop.dial(Beneath::Answers).await);
    }
    health.egress(3, &down(LegDown::InterfaceDown));
    health.egress(3, &EgressHealth::Up);
    assert_eq!(
        changes(&told(&mut events)),
        vec![
            (RouteChange::Down, RouteKind::Interface, "eth-3"),
            (RouteChange::Up, RouteKind::Interface, "eth-3"),
        ]
    );
    for hop in &hops {
        assert!(!hop.dial(Beneath::Refuses).await);
    }
    assert_eq!(
        changes(&told(&mut events)),
        vec![
            (RouteChange::Down, RouteKind::HttpConnect, "http-5"),
            (RouteChange::Down, RouteKind::Pool, "pool-10"),
        ]
    );
}

// A dial that fails for the egress tells nothing of the proxy, and the
// proxy's own outage after it is told.
#[tokio::test]
async fn a_proxy_failing_after_a_fault_of_its_egress_is_told() {
    let (health, mut events, _) = clocked(
        &[interface(3)],
        &[http(5)],
        &[],
        vec![route(3, vec![Rung::Proxy { id: 5 }])],
    );
    health.egress(3, &EgressHealth::Up);
    let hop = Hop::new(&health, &[], 5);
    assert!(hop.dial(Beneath::Answers).await);
    assert!(!hop.dial(Beneath::NoRoute).await);
    assert_eq!(told(&mut events), vec![]);
    assert!(!hop.dial(Beneath::Refuses).await);
    assert_eq!(
        changes(&told(&mut events)),
        vec![(RouteChange::Down, RouteKind::HttpConnect, "http-5")]
    );
}

// Proxy 7 used alone and at the top of chain [6, 7] has two hops. One
// failing while the other works leaves it up; once both fail it is down,
// and either working again is it up.
#[tokio::test]
async fn a_proxy_with_two_hops_is_down_only_once_both_fail() {
    let (health, mut events, _) = clocked(
        &[interface(3)],
        &[http(6), http(7)],
        &[],
        vec![
            route(3, vec![Rung::Proxy { id: 7 }]),
            route(3, vec![Rung::Chain { ids: vec![6, 7] }]),
        ],
    );
    let alone = Hop::new(&health, &[], 7);
    let chained = Hop::new(&health, &[6], 7);
    assert!(alone.dial(Beneath::Answers).await);
    assert!(chained.dial(Beneath::Answers).await);
    assert!(!chained.dial(Beneath::Refuses).await);
    assert_eq!(told(&mut events), vec![]);
    assert!(!alone.dial(Beneath::Refuses).await);
    assert_eq!(
        changes(&told(&mut events)),
        vec![(RouteChange::Down, RouteKind::HttpConnect, "http-7")]
    );
    assert!(chained.dial(Beneath::Answers).await);
    assert_eq!(
        changes(&told(&mut events)),
        vec![(RouteChange::Up, RouteKind::HttpConnect, "http-7")]
    );
}

// The follower raises each turn as it is told. A second down inside the
// quiet period wakes it to sleep to the period's end, and is raised then,
// the route still down. It ends once route health is dropped.
#[tokio::test(start_paused = true)]
async fn the_follower_raises_a_held_down_when_the_quiet_period_ends() {
    let health = RouteHealth::with_clock(Arc::new(RuntimeClock::at_unix_ms(0)));
    configure(&health, &[interface(3)], &[]);
    let (sender, mut raised) = mpsc::unbounded_channel();
    let follower = follow_routes(&health, move |event| {
        drop(sender.send(event.clone()));
    });
    let mut next = async || {
        let event = raised.recv().await.expect("a raised route");
        (event.change, event.kind, event.name)
    };
    let started = tokio::time::Instant::now();
    health.egress(3, &EgressHealth::Up);
    health.egress(3, &down(LegDown::InterfaceDown));
    assert_eq!(
        next().await,
        (RouteChange::Down, RouteKind::Interface, "eth-3".into())
    );
    health.egress(3, &EgressHealth::Up);
    assert_eq!(
        next().await,
        (RouteChange::Up, RouteKind::Interface, "eth-3".into())
    );

    health.egress(3, &down(LegDown::InterfaceDown));
    assert_eq!(health.due(), Some((started + QUIET_PERIOD).into_std()));
    assert_eq!(
        next().await,
        (RouteChange::Down, RouteKind::Interface, "eth-3".into())
    );
    assert!(tokio::time::Instant::now() >= started + QUIET_PERIOD);
    assert_eq!(health.due(), None);

    drop(health);
    follower.await.unwrap();
}

// A rung's hop fails now while its last word is a failure said within the
// interval asked about. One that said nothing, that works again, or whose
// failure lapsed, does not.
#[test]
fn a_hop_fails_now_only_while_its_last_failure_is_recent() {
    let interval = Duration::from_secs(60);
    let (health, _, clock) = clocked(
        &[interface(3)],
        &[wireguard(5, 1)],
        &[],
        vec![route(3, vec![Rung::Proxy { id: 5 }])],
    );
    health.egress(3, &EgressHealth::Up);
    assert_eq!(
        health.hops_failing(3, &[&[5]], interval),
        None,
        "said nothing"
    );
    let hop = health.watcher(3, &[], 5, 1);
    hop.failing(&ProxyFault::ConnectionClosed);
    assert_eq!(
        health.hops_failing(3, &[&[5]], interval),
        Some(ProxyFault::ConnectionClosed)
    );
    clock.advance(interval - Duration::from_secs(1));
    assert!(health.hops_failing(3, &[&[5]], interval).is_some());
    clock.advance(Duration::from_secs(1));
    assert_eq!(health.hops_failing(3, &[&[5]], interval), None, "lapsed");
    hop.failing(&ProxyFault::ConnectionClosed);
    assert!(health.hops_failing(3, &[&[5]], interval).is_some());
    hop.working();
    assert_eq!(
        health.hops_failing(3, &[&[5]], interval),
        None,
        "works again"
    );
    // Another egress's hop of the same proxy is another hop.
    hop.failing(&ProxyFault::ConnectionClosed);
    assert_eq!(health.hops_failing(4, &[&[5]], interval), None);
}

// A chain fails now when any of its hops does, keyed as the chain builds
// them: each proxy above the ones beneath it.
#[test]
fn a_chain_fails_now_when_any_of_its_hops_does() {
    let interval = Duration::from_secs(60);
    let (health, _, _) = clocked(
        &[interface(3)],
        &[wireguard(5, 1), wireguard(6, 1)],
        &[],
        vec![route(3, vec![Rung::Chain { ids: vec![5, 6] }])],
    );
    health.egress(3, &EgressHealth::Up);
    let chain: [&[u32]; 2] = [&[5], &[5, 6]];
    health.watcher(3, &[], 5, 1).working();
    assert_eq!(health.hops_failing(3, &chain, interval), None);
    // The top proxy alone is another hop than the top of the chain.
    health
        .watcher(3, &[], 6, 1)
        .failing(&ProxyFault::ConnectionClosed);
    assert_eq!(health.hops_failing(3, &chain, interval), None);
    health
        .watcher(3, &[5], 6, 1)
        .failing(&ProxyFault::ConnectionClosed);
    assert_eq!(
        health.hops_failing(3, &chain, interval),
        Some(ProxyFault::ConnectionClosed)
    );
}

fn no_handshake() -> ProxyFault {
    ProxyFault::WireGuardNoHandshake {
        seconds: 30,
        public_key: "KEY".into(),
    }
}

// A proxy is told while a hop's key goes unanswered and none works. A hop above one
// that fails, or on an egress that is down, says nothing of its own proxy.
#[tokio::test]
async fn a_failing_proxy_is_told_with_whether_it_worked_until_then() {
    let egresses = [interface(1), interface(2)];
    let (health, _events) = configured(&egresses, &[wireguard(4, 1), wireguard(5, 1)]);
    let fault = no_handshake();
    let worked = |id: u32| health.proxies_failing().get(&id).map(|proxy| proxy.worked);
    let alone = health.watcher(1, &[], 4, 1);
    let chained = health.watcher(1, &[5], 4, 1);
    let carrier = health.watcher(1, &[], 5, 1);

    alone.failing(&fault);
    health.failing_told().notified().await;
    assert_eq!(worked(4), Some(false));
    alone.working();
    assert_eq!(worked(4), None);
    alone.failing(&fault);
    assert_eq!(worked(4), Some(true));
    // It works on another path, so its key is good.
    chained.working();
    assert_eq!(worked(4), None);

    configure(&health, &egresses, &[wireguard(4, 2), wireguard(5, 1)]);
    let chained = health.watcher(1, &[5], 4, 2);
    carrier.failing(&fault);
    chained.failing(&fault);
    assert_eq!(worked(4), None);
    assert_eq!(worked(5), Some(false));
    health.egress(1, &down(LegDown::InterfaceDown));
    assert!(health.proxies_failing().is_empty());
}

// A hop that says again that it fails wakes the follower no more, and is
// told as the one failure it is; the reason a test reads stays fresh. Each
// turn from working or unknown wakes it once.
#[test]
fn a_failure_said_again_wakes_nothing() {
    let egresses = [interface(1)];
    let (health, _events) = configured(&egresses, &[wireguard(4, 1), wireguard(5, 1)]);
    let fault = no_handshake();
    let told = health.failing_told();
    let woken = || std::pin::pin!(told.notified()).as_mut().enable();
    let hop = health.watcher(1, &[], 4, 1);
    assert!(!woken());

    hop.failing(&fault);
    assert!(woken());
    let first = health.proxies_failing()[&4];
    for _ in 0..50 {
        // A hop built again for the same path is the same hop.
        health.watcher(1, &[], 4, 1).failing(&fault);
        assert!(!woken());
    }
    assert_eq!(health.proxies_failing()[&4], first);

    hop.working();
    assert!(!woken());
    hop.failing(&fault);
    hop.failing(&fault);
    assert!(woken());
    assert!(!woken());
    assert!(health.proxies_failing()[&4].worked);

    // An edit makes it unknown again.
    configure(&health, &egresses, &[wireguard(4, 2), wireguard(5, 1)]);
    health.watcher(1, &[], 4, 2).failing(&fault);
    assert!(woken());
}

// A failing proxy hidden by the one beneath it, or by its egress, is told
// when what hid it works again: its own next failure would wake nothing.
#[test]
fn a_failing_proxy_is_told_when_what_hid_it_works() {
    let egresses = [interface(1)];
    let (health, _events) = configured(&egresses, &[wireguard(4, 1), wireguard(5, 1)]);
    let fault = no_handshake();
    let told = health.failing_told();
    let woken = || std::pin::pin!(told.notified()).as_mut().enable();
    let carrier = health.watcher(1, &[], 5, 1);
    carrier.failing(&fault);
    health.watcher(1, &[5], 4, 1).failing(&fault);
    assert!(woken());
    assert!(!health.proxies_failing().contains_key(&4));
    carrier.working();
    assert!(woken());
    assert!(health.proxies_failing().contains_key(&4));

    health.egress(1, &down(LegDown::InterfaceDown));
    assert!(health.proxies_failing().is_empty());
    assert!(!woken());
    health.egress(1, &EgressHealth::Up);
    assert!(woken());
    assert!(health.proxies_failing().contains_key(&4));
}

// Only a key that goes unanswered is told. A hop that fails for another
// cause is not, until it fails for that one: then once, and dated from when
// it began to fail.
#[test]
fn only_a_key_that_goes_unanswered_is_told() {
    let egresses = [interface(1)];
    let (health, _events) = configured(&egresses, &[wireguard(4, 1), wireguard(5, 1)]);
    let told = health.failing_told();
    let woken = || std::pin::pin!(told.notified()).as_mut().enable();
    let hop = health.watcher(1, &[], 4, 1);
    let silent = ProxyFault::WireGuardPeerSilent { seconds: 30 };
    hop.working();
    for fault in [
        ProxyFault::NameNotResolved,
        ProxyFault::ConnectionRefused,
        ProxyFault::Beneath(Box::new(no_handshake())),
    ] {
        hop.failing(&fault);
        assert!(!woken(), "{fault:?}");
        assert!(health.proxies_failing().is_empty(), "{fault:?}");
    }
    for _ in 0..2 {
        hop.failing(&silent);
        assert!(woken());
        for _ in 0..50 {
            hop.failing(&silent);
            hop.failing(&no_handshake());
            assert!(!woken());
        }
        assert!(health.proxies_failing()[&4].worked);
        hop.failing(&ProxyFault::NameNotResolved);
        assert!(!woken());
        assert!(health.proxies_failing().is_empty());
    }

    // What is beneath it, or its egress, working again shows nothing when
    // its key is not what goes unanswered.
    let carrier = health.watcher(1, &[], 5, 1);
    carrier.failing(&ProxyFault::ConnectionRefused);
    health
        .watcher(1, &[5], 4, 1)
        .failing(&ProxyFault::ConnectionRefused);
    carrier.working();
    assert!(!woken());
    health.egress(1, &down(LegDown::InterfaceDown));
    health.egress(1, &EgressHealth::Up);
    assert!(!woken());
}

// A proxy that works on one path is hidden whatever its key does on another.
// That path failing shows it, for whichever cause it fails.
#[test]
fn an_unanswered_key_is_told_when_the_path_that_worked_fails() {
    let egresses = [interface(1)];
    let (health, _events) = configured(&egresses, &[wireguard(4, 1), wireguard(5, 1)]);
    let told = health.failing_told();
    let woken = || std::pin::pin!(told.notified()).as_mut().enable();
    let alone = health.watcher(1, &[], 4, 1);
    let chained = health.watcher(1, &[5], 4, 1);
    chained.working();
    alone.failing(&no_handshake());
    assert!(!woken());
    assert!(health.proxies_failing().is_empty());
    chained.failing(&ProxyFault::NameNotResolved);
    assert!(woken());
    assert!(health.proxies_failing().contains_key(&4));
    chained.failing(&ProxyFault::NameNotResolved);
    assert!(!woken());
}

// What worked on a path that cannot be dialled now says nothing of the key:
// not on an egress that is down, and not above a hop that fails.
#[test]
fn a_path_that_cannot_be_dialled_hides_no_failing_proxy() {
    let egresses = [interface(1), interface(2)];
    let (health, _events) = configured(&egresses, &[wireguard(4, 1), wireguard(5, 1)]);
    let told = health.failing_told();
    let woken = || std::pin::pin!(told.notified()).as_mut().enable();
    health.watcher(1, &[], 4, 1).working();
    health.watcher(2, &[], 4, 1).failing(&no_handshake());
    assert!(!woken());
    assert!(health.proxies_failing().is_empty());
    health.egress(1, &down(LegDown::InterfaceDown));
    assert!(woken());
    assert!(health.proxies_failing().contains_key(&4));
    health.egress(1, &EgressHealth::Up);
    assert!(!woken());
    assert!(health.proxies_failing().is_empty());

    let carrier = health.watcher(1, &[], 5, 1);
    health.watcher(1, &[5], 4, 1).working();
    health.watcher(1, &[], 4, 1).failing(&no_handshake());
    assert!(!woken());
    carrier.failing(&ProxyFault::ConnectionRefused);
    assert!(woken());
    assert!(health.proxies_failing().contains_key(&4));
    carrier.working();
    assert!(!woken());
    assert!(health.proxies_failing().is_empty());
}

// A route moved to another egress takes what its proxy said on the first
// with it. A late word from a session still up there hides nothing.
#[test]
fn a_path_no_route_uses_hides_no_failing_proxy() {
    let egresses = [interface(1), interface(2)];
    let profiles = [wireguard(4, 1)];
    let through = |egress| route(egress, vec![Rung::Proxy { id: 4 }]);
    let routes = vec![through(1), through(2)];
    let (health, _events, _) = clocked(&egresses, &profiles, &[], routes);
    let told = health.failing_told();
    let woken = || std::pin::pin!(told.notified()).as_mut().enable();
    let left = health.watcher(1, &[], 4, 1);
    left.working();
    health.watcher(2, &[], 4, 1).failing(&no_handshake());
    assert!(!woken());
    assert!(health.proxies_failing().is_empty());

    configure_with(&health, &egresses, &profiles, &[], vec![through(2)]);
    assert!(woken());
    assert!(health.proxies_failing().contains_key(&4));
    left.working();
    assert!(!woken());
    assert!(health.proxies_failing().contains_key(&4));

    // A route back through the first finds nothing said there before it
    // left.
    configure_with(&health, &egresses, &profiles, &[], vec![through(2)]);
    configure_with(
        &health,
        &egresses,
        &profiles,
        &[],
        vec![through(1), through(2)],
    );
    assert!(health.proxies_failing().contains_key(&4));
}
