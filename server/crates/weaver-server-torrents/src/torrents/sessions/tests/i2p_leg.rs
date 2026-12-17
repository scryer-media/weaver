// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::{Arc, atomic::Ordering};

use weaver_tunnel::i2p::fixture::SamBridgeDouble;

use super::{FakeRoutes, any_port, env, ladder, loopback_proxy};
use crate::{
    persistence::Database,
    proxies::{
        Consumer, NetworkRuntime, ProxiesPersistenceQueries, ProxyKind, ProxyProfile, RouteLeg,
        RoutingPolicy, SYSTEM_EGRESS_ID, TorrentScope,
    },
    torrents::{
        identity::IDENTITY,
        net::LegKind,
        sessions::{Routes, Sessions},
    },
};

// A session on an I2P leg opens with no uTP and no datagram socket of the
// leg's: the leg carries none, so the session never asks it for one, and
// nothing about datagrams is said as a fault.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_on_an_i2p_leg_opens_with_no_utp_and_no_datagrams() {
    let bridge = SamBridgeDouble::new();
    let listening = bridge.listen().await;
    let dir = tempfile::tempdir().unwrap();
    let routes = Arc::new(FakeRoutes::default());
    routes.through_legs.store(true, Ordering::SeqCst);
    let db = Database::open_in_memory().unwrap();
    db.save_proxy_profile(&ProxyProfile {
        kind: ProxyKind::I2p,
        timeout_seconds: 300,
        ..loopback_proxy(listening.addr.port())
    })
    .unwrap();
    db.save_proxy_routing_policy(
        Consumer::Torrent(TorrentScope::Default),
        &RoutingPolicy {
            legs: vec![RouteLeg {
                egress_id: SYSTEM_EGRESS_ID,
                weight: 100,
                path: ladder(1),
            }],
            ..Default::default()
        },
    )
    .unwrap();
    let network = NetworkRuntime::new(db, tokio::runtime::Handle::current()).unwrap();
    routes.route(TorrentScope::Default, 1);
    *routes.network.lock().unwrap() = Some(Arc::clone(&network));
    let sessions = Arc::new(Sessions::new(
        routes.clone(),
        env(dir.path()),
        Database::open_in_memory().unwrap(),
    ));
    sessions.set_config(any_port());
    let (lines, _guard) = crate::pipeline::graph::lines::Lines::capture_at(
        "weaver_server_torrents::torrents",
        tracing::Level::DEBUG,
    );
    let plan = routes.plan(TorrentScope::Default);
    assert_eq!(plan.kind, LegKind::Ladder);

    let session = sessions.session(&plan, &IDENTITY.identity()).await.unwrap();

    assert!(!session.listens_utp());
    assert!(!session.uses_utp());
    let view = sessions.view(&plan.key).await.unwrap();
    assert!(!view.utp);
    assert_eq!(view.listen, None);
    assert_eq!(view.held, None);
    let leg = network
        .torrent_leg(
            TorrentScope::Default,
            0,
            1,
            std::time::Duration::from_secs(300),
        )
        .unwrap();
    assert!(leg.i2p().is_some());
    let shape = LegKind::Ladder.shape(Some(&leg.dialer()));
    assert!(!shape.utp && !shape.datagrams && !shape.dht && !shape.listen);
    assert!(lines.of("a route's session could not be opened").is_empty());
    sessions.stop_all().await;
    network.shutdown().await;
}
