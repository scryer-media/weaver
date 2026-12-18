// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Only built as an explicit private-network test. Compile exactly the
//! router's test sources so production stays on its own immutable net ID.
#![forbid(unsafe_code)]
#![recursion_limit = "256"]

#[path = "../../src/lib.rs"]
pub mod router;
pub use router::*;
mod compare;
mod demand;
mod store;

use aws_lc_rs::digest::{SHA1_FOR_LEGACY_USE_ONLY as SHA1, digest};
use std::{sync::Arc, time::Duration};
use tcp::tests::torrent::{
    Peer,
    multi::{self, contract::Harness},
};
use weaver_server_net_runtime::proxies::{PathBridge, network_runtime::torrent::TorrentProvider};
use weaver_server_torrents::torrents::net::{LegKind, LegNames, LegSockets, tracker_client};
use weaver_torrent::{AddTorrent, AddTorrentOptions, Session, SessionOptions};
use weaver_tunnel::{
    i2p::{Destination, SessionState, contract::I2pNetwork},
    pipe::{Dialer, Naming, Purpose, SessionHop},
};

fn metainfo() -> Vec<u8> {
    let mut bytes = b"d8:announce27:http://tracker.i2p/announce4:infod6:lengthi32768e4:name8:lab.data12:piece lengthi16384e6:pieces40:".to_vec();
    for byte in b"AB" {
        bytes.extend_from_slice(digest(&SHA1, &[*byte; 16384]).as_ref());
    }
    bytes.extend_from_slice(b"ee");
    bytes
}

async fn expect(peer: &mut Peer, expected: &str) {
    assert_eq!(peer.line().await, expected);
    eprintln!("SAM {expected}");
}

async fn listen(peer: &mut Peer, mode: &str) {
    peer.command(mode).await;
    expect(peer, "ACCEPTING").await;
}

async fn announced(
    peer: &mut Peer,
    torrent: &weaver_torrent::ManagedTorrent,
    client: &str,
    event: &str,
    left: usize,
) {
    eprintln!("{client} awaiting {event} left={left}");
    expect(peer, &format!("EVENT {event} {left}")).await;
    expect(peer, "OK").await;
    let mut state = torrent.tracker_status().unwrap().subscribe();
    let rows = state
        .wait_for(|rows| rows.len() == 1 && !rows[0].in_flight && rows[0].last.is_some())
        .await
        .unwrap();
    if let Err(error) = &rows[0].last.as_ref().unwrap().result {
        panic!("{client} {event} was not acknowledged: {:?}", error.kind);
    }
    eprintln!("{client} acknowledged {event} left={left}");
}

async fn endpoint(client: &str) -> (Peer, Destination) {
    let mut peer = Peer::start(client).await;
    let ready = peer.line().await;
    let remote = Destination::from_base64(ready.strip_prefix("READY ").unwrap()).unwrap();
    if client == "java" {
        Peer::published(&DestHash::new(remote.hash().0)).await;
    }
    (peer, remote)
}

async fn job(
    handle: address::RouterHandle,
    client: &'static str,
    mut health: tokio::sync::watch::Receiver<driver::Diagnostics>,
) -> DestHash {
    let harness = Harness::new(handle);
    // A resumed seed may immediately redial an old swarm peer. A tracker
    // needs its own destination so that dial cannot consume its HTTP accept.
    let ((mut peer, remote), (mut swarm, seeder)) =
        tokio::join!(endpoint(client), endpoint(client));
    assert!(seeder.hash() != remote.hash());
    harness.add_name("tracker.i2p", remote);
    let options = weaver_tunnel::i2p::I2pSessionOptions::default();
    for shape in [options.inbound, options.outbound] {
        assert!(shape == weaver_tunnel::i2p::TunnelShape::new(3, 3, 0).unwrap());
    }
    let built_in = harness.leg(options);
    let stage: Arc<dyn Dialer> = Arc::new(SessionHop {
        sockets: Default::default(),
        capacity: Default::default(),
        activity: Default::default(),
        id: 1,
        provider: built_in.route.clone(),
        inner: Arc::new(weaver_tunnel::test_support::loopback::egress(
            1,
            Duration::from_secs(30),
        )),
        transport: None,
        path: Default::default(),
        endpoint: None,
        timeout: Duration::from_secs(90),
        naming: Naming::ProxyOnly { suffix: ".i2p" },
        tunnel_dns: Vec::new(),
        resolver: None,
        forwarding: Default::default(),
        failure: Default::default(),
    });
    stage.prepare().await.unwrap();
    let local = match &*built_in.leg.session_state().borrow() {
        SessionState::Up(local) => local.destination.as_base64().to_owned(),
        _ => panic!("session did not prepare"),
    };
    eprintln!("{client} built-in address ready");
    // Both destinations must be up concurrently. Two exploratory paths
    // plus three paths per destination, in each direction.
    health
        .wait_for(|s| s.builds.inbound >= 8 && s.builds.outbound >= 8)
        .await
        .unwrap();
    eprintln!("{client} full pools observed");
    let path = PathBridge::onto(Arc::new(TorrentProvider::new(
        stage.clone(),
        Purpose::TorrentHttp,
    )))
    .unwrap();
    let clients =
        tracker_client(&LegKind::Ladder, stage.clone(), Some(path.clone()), None).unwrap();
    let factory = Arc::new(LegSockets::new(stage.clone(), &LegKind::Ladder));
    let dir = tempfile::tempdir().unwrap();
    let start = || async {
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                dht: None,
                disable_pex: true,
                disable_local_service_discovery: true,
                resolver: Some(Arc::new(LegNames(stage.clone()))),
                http_client: Some(clients.clone()),
                ..SessionOptions::new(factory.clone())
            },
        )
        .await
        .unwrap();
        let torrent = session
            .add_torrent(
                AddTorrent::from_bytes(metainfo()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_handle()
            .unwrap();
        (session, torrent)
    };
    listen(&mut swarm, "SEED").await;
    listen(&mut peer, &format!("ANNOUNCE {}", seeder.as_base64())).await;
    let (session, torrent) = start().await;
    announced(&mut peer, &torrent, client, "started", 32768).await;
    expect(&mut swarm, "OK").await;
    listen(&mut peer, "ANNOUNCE").await;
    torrent.wait_until_completed().await.unwrap();
    announced(&mut peer, &torrent, client, "completed", 0).await;
    let bytes = tokio::fs::read(dir.path().join("lab.data")).await.unwrap();
    assert_eq!(bytes.len(), 32768);
    assert!(bytes[..16384].iter().all(|v| *v == b'A'));
    assert!(bytes[16384..].iter().all(|v| *v == b'B'));
    swarm.command(&format!("FETCH {local}")).await;
    expect(&mut swarm, "OK").await;
    swarm.command("QUIT").await;
    assert!(swarm.child.wait().await.unwrap().success());
    listen(&mut peer, "ANNOUNCE").await;
    session.pause(&torrent).await.unwrap();
    announced(&mut peer, &torrent, client, "stopped", 0).await;
    listen(&mut peer, "ANNOUNCE").await;
    session.unpause(&torrent).await.unwrap();
    announced(&mut peer, &torrent, client, "started", 0).await;
    listen(&mut peer, "ANNOUNCE").await;
    session.stop().await;
    announced(&mut peer, &torrent, client, "stopped", 0).await;
    drop(torrent);
    drop(session);
    listen(&mut peer, "ANNOUNCE").await;
    let (session, torrent) = start().await;
    torrent.wait_until_completed().await.unwrap();
    announced(&mut peer, &torrent, client, "started", 0).await;
    listen(&mut peer, "ANNOUNCE").await;
    session.stop().await;
    announced(&mut peer, &torrent, client, "stopped", 0).await;
    peer.command("QUIT").await;
    assert!(peer.child.wait().await.unwrap().success());
    path.revoke().await;
    built_in.route.shutdown().await;
    DestHash::new(Destination::from_base64(&local).unwrap().hash().0)
}

#[tokio::test]
#[ignore = "only the isolated up-multi lab on network 77"]
async fn private_jobs() {
    assert_eq!(NETWORK, 77);
    let fixture = Arc::new(store::Fixture::open().await);
    let start = || async {
        let net = tokio::task::spawn_blocking(|| {
            let peers = multi::fixtures()
                .map(|(_, endpoint, (net, _))| (endpoint, net))
                .collect();
            multi::private_net(peers, None)
        })
        .await
        .unwrap();
        driver::Configured::new(
            net,
            fixture.clone(),
            fixture.clone(),
            driver::Settings::default(),
        )
        .unwrap()
        .serve(tcp::tests::Lab, fixture.signers())
        .await
        .unwrap()
    };
    let control = start().await;
    let mut state = control.diagnostics();
    let watch = async {
        let mut last = None;
        while state.changed().await.is_ok() {
            let s = state.borrow_and_update();
            let now = (
                s.state,
                s.known_routers,
                s.tcp_links,
                s.builds.success,
                s.builds.rejected,
                s.builds.timeout,
            );
            if last != Some(now) {
                eprintln!("state, known, tcp, built, rejected, expired {now:?}");
                last = Some(now);
            }
        }
        panic!("driver exited during transfer");
    };
    let handle = control.handle();
    let (first, second) = tokio::select! {
        _ = watch => unreachable!(),
        jobs = async {
            tokio::join!(
                job(handle.clone(), "i2pd", control.diagnostics()),
                job(handle.clone(), "java", control.diagnostics())
            )
        } => jobs
    };
    assert!(first != second);
    let snapshot = control.diagnostics().borrow().clone();
    assert_eq!(snapshot.bootstrap.imported, 5);
    assert!(snapshot.builds.success >= 16);
    control.shutdown().await.unwrap();
    let previous = fixture.load_identity().await.unwrap().unwrap();
    assert!(previous.last_shutdown_at.is_some());
    let again = start().await;
    assert!(again.diagnostics().borrow().known_routers >= 5);
    assert!(fixture.load_identity().await.unwrap().unwrap().keys == previous.keys);
    again.shutdown().await.unwrap();
}
