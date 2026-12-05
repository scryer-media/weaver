// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Moved from weaver-server-pipeline proxies/runtime/tests.rs: this plans
// through the torrents crate's routes.

use std::sync::Arc;
use std::time::Duration;

use crate::Database;
use crate::proxies::ProxiesNetworkPersistenceQueries;
use crate::proxies::ProxiesPersistenceQueries;
use crate::proxies::*;

// A reload asked for while another runs is answered by a pass that read the
// rows after it was asked: a torrent route saved while a reload holds the
// rows it read before the save is planned from once the second reload
// returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reload_asked_for_during_another_reads_the_rows_again() {
    use crate::proxies::TorrentScope;
    use crate::torrents::sessions::{NetworkRoutes, Routes};

    let db = Database::open_in_memory().unwrap();
    let runtime = ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
    let routes = NetworkRoutes::new(Arc::clone(&runtime), Duration::from_secs(30));
    let absent = db
        .create_egress_interface(&crate::proxies::EgressInterface {
            id: 0,
            name: "absent".into(),
            binding: crate::proxies::EgressBinding::Interface {
                name: "weaverabsent0".into(),
            },
            enabled: true,
            download_bps: None,
            upload_bps: None,
            quota: Default::default(),
        })
        .unwrap();

    let (read_tx, read) = tokio::sync::oneshot::channel();
    let (release, release_rx) = tokio::sync::oneshot::channel();
    *runtime.pause.lock().unwrap() = Some((read_tx, release_rx));
    let first = tokio::spawn({
        let runtime = Arc::clone(&runtime);
        async move { runtime.reload().await }
    });
    // The first reload has read the rows and holds them.
    read.await.unwrap();
    db.save_proxy_routing_policy(
        Consumer::Torrent(TorrentScope::Default),
        &RoutingPolicy {
            legs: vec![RouteLeg {
                egress_id: absent.id,
                weight: 100,
                path: LegPath::Direct,
            }],
            ..Default::default()
        },
    )
    .unwrap();
    let second = tokio::spawn({
        let runtime = Arc::clone(&runtime);
        async move { runtime.reload().await }
    });
    // The second is counted before the first is let go.
    while runtime.reloads.lock().unwrap().asked < 2 {
        tokio::task::yield_now().await;
    }
    release.send(()).unwrap();

    second.await.unwrap().unwrap();
    assert_eq!(routes.plan(TorrentScope::Default).egress_id, absent.id);
    first.await.unwrap().unwrap();
    runtime.network.shutdown().await;
}

// SOCKS5 proxies at the loopback `ports`, saved in order, and the default
// torrent scope routed over a ladder of them, the host after when `direct`.
// Returns the runtime, its routes and the saved profiles.
fn ladder_routes(
    ports: &[u16],
    direct: bool,
) -> (
    Arc<ProxyRuntime>,
    crate::torrents::sessions::NetworkRoutes,
    Vec<ProxyProfile>,
) {
    let db = Database::open_in_memory().unwrap();
    let saved: Vec<ProxyProfile> = (1..)
        .zip(ports)
        .map(|(id, port)| {
            db.save_proxy_profile(&ProxyProfile {
                id,
                name: format!("socks {id}"),
                ..crate::torrents::sessions::tests::loopback_proxy(*port)
            })
            .unwrap()
        })
        .collect();
    db.save_proxy_routing_policy(
        Consumer::Torrent(TorrentScope::Default),
        &RoutingPolicy {
            legs: vec![RouteLeg {
                egress_id: SYSTEM_EGRESS_ID,
                weight: 100,
                path: LegPath::Ladder {
                    rungs: saved
                        .iter()
                        .map(|profile| Rung::Proxy { id: profile.id })
                        .collect(),
                    direct_fallback: direct,
                },
            }],
            ..Default::default()
        },
    )
    .unwrap();
    let runtime = ProxyRuntime::new(db, tokio::runtime::Handle::current()).unwrap();
    let routes = crate::torrents::sessions::NetworkRoutes::new(
        Arc::clone(&runtime),
        Duration::from_secs(30),
    );
    (runtime, routes, saved)
}

// The key of a session on `path` on the system egress.
fn key_of(path: LegPath) -> crate::torrents::sessions::RouteKey {
    crate::torrents::sessions::RouteKey::of(SYSTEM_EGRESS_ID, &EgressBinding::System, &path)
}

// A ladder [A, B] with the host after plans three exits in order: A alone,
// B alone and the host, each keyed as a route of that one rung would be, so
// a session on A is the session a route through A alone runs. The plan
// stands on the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ladder_plans_one_exit_per_rung_and_one_for_the_host() {
    use crate::torrents::sessions::Routes;

    let (runtime, routes, saved) = ladder_routes(&[1, 2], true);
    let plan = routes.plan(TorrentScope::Default);
    let one = |id| LegPath::Ladder {
        rungs: vec![Rung::Proxy { id }],
        direct_fallback: false,
    };
    let keys: Vec<_> = plan.exits.iter().map(|exit| exit.key.clone()).collect();
    assert_eq!(
        keys,
        [
            key_of(one(saved[0].id)),
            key_of(one(saved[1].id)),
            key_of(LegPath::Direct)
        ]
    );
    let positions: Vec<_> = plan.exits.iter().map(|exit| exit.position).collect();
    assert_eq!(positions, [0, 1, 2]);
    assert!(!plan.exits[0].kind.own_sockets() && !plan.exits[1].kind.own_sockets());
    assert!(plan.exits[2].kind.own_sockets());
    assert!(plan.exits.iter().all(|exit| exit.down.is_none()));
    assert_eq!((plan.exit, &plan.key), (0, &keys[0]));
    runtime.network.shutdown().await;
}

// A proxy exit whose hop is failing reads down while another exit is up, and
// the plan stands on the next: [A, B] with A failing plans on B. B failing as
// well, neither reads down, so torrents stay where they are. A route of one
// exit whose hop fails never reads down for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_hop_downs_its_exit_only_while_another_is_up() {
    use crate::torrents::sessions::Routes;
    use weaver_tunnel::fault::ProxyFault;

    let fail = |runtime: &ProxyRuntime, profile: &ProxyProfile| {
        runtime
            .network
            .route_health()
            .unwrap()
            .watcher(SYSTEM_EGRESS_ID, &[], profile.id, profile.revision)
            .failing(&ProxyFault::ConnectionClosed);
    };

    let (runtime, routes, saved) = ladder_routes(&[1, 2], false);
    fail(&runtime, &saved[0]);
    let plan = routes.plan(TorrentScope::Default);
    assert!(plan.exits[0].down.is_some());
    assert!(plan.exits[1].down.is_none());
    assert_eq!((plan.exit, &plan.key), (1, &plan.exits[1].key));
    fail(&runtime, &saved[1]);
    let plan = routes.plan(TorrentScope::Default);
    assert!(plan.exits.iter().all(|exit| exit.down.is_none()));
    assert_eq!(plan.exit, 0);
    runtime.network.shutdown().await;

    let (runtime, routes, saved) = ladder_routes(&[1], false);
    fail(&runtime, &saved[0]);
    let plan = routes.plan(TorrentScope::Default);
    assert_eq!(plan.exits.len(), 1);
    assert!(plan.down.is_none());
    runtime.network.shutdown().await;
}

// A session on the third exit of a three-exit ladder opens that exit's leg,
// and its dials go to that exit's proxy and to no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_on_a_later_exit_opens_its_leg_and_dials_its_proxy() {
    use crate::torrents::sessions::Routes;
    use tokio::io::AsyncReadExt;
    use weaver_tunnel::pipe::{Purpose, Target};

    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let ports: Vec<u16> = listeners
        .iter()
        .map(|listener| listener.local_addr().unwrap().port())
        .collect();
    let (runtime, routes, _) = ladder_routes(&ports, false);
    let plan = routes.plan(TorrentScope::Default);
    let (placed, _) = plan.place(Some(&plan.exits[2].key), None, |_| 0);
    assert_eq!((placed.exit, &placed.key), (2, &plan.exits[2].key));

    let open = routes.open(&placed, 8).await.unwrap();
    let dialer = open.leg.as_ref().unwrap().dialer();
    let dialing = tokio::spawn(async move {
        let _ = dialer
            .dial(&Target {
                host: "192.0.2.1".into(),
                port: 6881,
                purpose: Purpose::Torrent,
                addresses: vec![],
            })
            .await;
    });
    let (mut stream, _) = listeners[2].accept().await.unwrap();
    let mut greeting = [0u8; 1];
    stream.read_exact(&mut greeting).await.unwrap();
    assert_eq!(greeting, [5], "a SOCKS5 greeting");
    dialing.abort();
    drop(stream);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    for listener in &listeners[..2] {
        let accept = std::pin::pin!(listener.accept());
        assert!(
            std::future::Future::poll(accept, &mut cx).is_pending(),
            "an earlier exit's proxy was dialled"
        );
    }
    drop(open);
    runtime.network.shutdown().await;
}
