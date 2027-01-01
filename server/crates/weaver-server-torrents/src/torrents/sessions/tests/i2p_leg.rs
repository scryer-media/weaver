// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::{Arc, atomic::Ordering};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weaver_tunnel::i2p::fixture::SamBridgeDouble;
use weaver_tunnel::i2p::{
    B32Host, DestHash, Destination, I2pLeg, I2pSessionOptions, I2pTunnelProvider, SamBridge,
};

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
        sessions::{RoutePlan, Routes, Sessions},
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

// A route of its own for the default scope through the I2P proxy at
// `bridge`, and the sessions over it.
struct I2pSide {
    sessions: Arc<Sessions>,
    network: Arc<NetworkRuntime>,
    session: Arc<weaver_torrent::Session>,
    plan: RoutePlan,
    _dir: tempfile::TempDir,
}

async fn i2p_side(bridge: std::net::SocketAddr) -> I2pSide {
    let dir = tempfile::tempdir().unwrap();
    let routes = Arc::new(FakeRoutes::default());
    routes.through_legs.store(true, Ordering::SeqCst);
    let db = Database::open_in_memory().unwrap();
    db.save_proxy_profile(&ProxyProfile {
        kind: ProxyKind::I2p,
        timeout_seconds: 300,
        ..loopback_proxy(bridge.port())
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
    let plan = routes.plan(TorrentScope::Default);
    let session = sessions.session(&plan, &IDENTITY.identity()).await.unwrap();
    I2pSide {
        sessions,
        network,
        session,
        plan,
        _dir: dir,
    }
}

// A tracker on I2P: it keeps the hash of each destination an announce
// names in `ip=`, and answers each announce with all but the asker's.
fn serve_tracker(
    listener: Box<dyn weaver_tunnel::pipe::InboundListener>,
    announced: Arc<tokio::sync::watch::Sender<Vec<DestHash>>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Ok(accepted) = listener.accept().await {
            let weaver_tunnel::pipe::DialedStream::Tunnel(stream) = accepted.stream else {
                panic!("an I2P stream is a tunnel's");
            };
            let announced = Arc::clone(&announced);
            tokio::spawn(answer_announce(stream, announced));
        }
    })
}

async fn answer_announce(
    mut stream: Box<dyn weaver_tunnel::TunnelStream>,
    announced: Arc<tokio::sync::watch::Sender<Vec<DestHash>>>,
) {
    let mut head = Vec::new();
    let mut buf = [0u8; 4096];
    while !head.ends_with(b"\r\n\r\n") {
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(read) => head.extend_from_slice(&buf[..read]),
        }
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let named = ["?ip=", "&ip="].iter().find_map(|key| {
        let at = head.find(key)? + key.len();
        let value = head[at..].split(['&', ' ']).next()?;
        let bare = value.strip_suffix(".i2p")?;
        Destination::from_base64(bare).ok()
    });
    let asker = named.as_ref().map(Destination::hash);
    if let Some(destination) = named {
        announced.send_if_modified(|all| {
            let new = !all.contains(&destination.hash());
            if new {
                all.push(destination.hash());
            }
            new
        });
    }
    let mut body = b"d8:intervali1800e5:peers".to_vec();
    let peers: Vec<u8> = announced
        .borrow()
        .iter()
        .filter(|hash| Some(**hash) != asker)
        .flat_map(|hash| *hash.as_bytes())
        .collect();
    body.extend_from_slice(format!("{}:", peers.len()).as_bytes());
    body.extend_from_slice(&peers);
    body.push(b'e');
    let mut answer = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    answer.extend_from_slice(&body);
    let _ = stream.write_all(&answer).await;
    let _ = stream.shutdown().await;
}

// How often the host's resolver was asked for any of `names`, from any
// thread or task. Each test here names its trackers and seeds apart from
// every other test's, so the count is its own sessions' alone.
fn host_asked(names: &[String]) -> u64 {
    weaver_tunnel::resolution::host_asked::count(|host| names.iter().any(|name| name == host))
}

// The outgoing connections a session tried over IP, TCP and uTP.
fn ip_attempts(session: &weaver_torrent::Session) -> u64 {
    fn sum(value: &serde_json::Value) -> u64 {
        match value {
            serde_json::Value::Number(number) => number.as_u64().unwrap_or(0),
            serde_json::Value::Object(fields) => fields.values().map(sum).sum(),
            serde_json::Value::Array(items) => items.iter().map(sum).sum(),
            _ => 0,
        }
    }
    let connections = serde_json::to_value(session.stats_snapshot().connections).unwrap();
    ["tcp", "utp"]
        .iter()
        .map(|kind| connections.get(*kind).map_or(0, sum))
        .sum()
}

// Two Weaver sessions, each on its own route through an I2P proxy at the
// same router's SAM bridge. A torrent whose only tracker is a `.i2p` name
// seeds on one and downloads on the other: the tracker is reached by its
// name, handed to the router, the peers meet over I2P alone, and neither
// session dials, listens or looks up anything else.
#[tokio::test(flavor = "multi_thread")]
async fn a_torrent_with_an_i2p_tracker_downloads_between_two_routes_over_i2p() {
    use weaver_torrent::{AddTorrent, AddTorrentOptions, CreateTorrentOptions};
    use weaver_tunnel::TunnelProvider;

    let bridge = SamBridgeDouble::new();
    let (seeder_port, leecher_port) = (bridge.listen().await, bridge.listen().await);

    // The tracker: a session of its own on the router, named swarm-tracker.i2p.
    let tracker = I2pTunnelProvider::new(
        SamBridge {
            host: "127.0.0.1".into(),
            port: 7656,
        },
        I2pSessionOptions::default(),
        bridge.transport(),
    );
    tracker.prepare().await.unwrap();
    bridge.add_name("swarm-tracker.i2p", tracker.local_destination().unwrap());
    let announced = Arc::new(tokio::sync::watch::Sender::new(Vec::new()));
    let serving = serve_tracker(
        I2pLeg::listen(&tracker).await.unwrap(),
        Arc::clone(&announced),
    );

    let content = tempfile::tempdir().unwrap();
    let file = content.path().join("payload.bin");
    let bytes: Vec<u8> = (0..(3 * 16 * 1024 + 777u32))
        .map(|at| (at * 13 % 251) as u8)
        .collect();
    std::fs::write(&file, &bytes).unwrap();
    let created = weaver_torrent::create_torrent(
        weaver_torrent::SourceReads::InOrder,
        &file,
        CreateTorrentOptions {
            format: weaver_torrent::TorrentFormat::V1,
            meta: weaver_torrent::TorrentMeta {
                trackers: vec![vec!["http://swarm-tracker.i2p/announce".into()]],
                ..Default::default()
            },
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &weaver_torrent::spawn_utils::BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let metainfo = created.torrent_bytes();

    let seeder = i2p_side(seeder_port.addr).await;
    let leecher = i2p_side(leecher_port.addr).await;

    let seeding = seeder
        .session
        .add_torrent(
            AddTorrent::from_bytes(metainfo.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(content.path().display().to_string()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    seeding.wait_until_completed().await.unwrap();
    // The seeder's announce reaches the tracker first, so the leecher's
    // answer names it.
    announced
        .subscribe()
        .wait_for(|all| !all.is_empty())
        .await
        .unwrap();

    let fetched = tempfile::tempdir().unwrap();
    let leeching = leecher
        .session
        .add_torrent(
            AddTorrent::from_bytes(metainfo),
            Some(AddTorrentOptions {
                output_folder: Some(fetched.path().display().to_string()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    leeching.wait_until_completed().await.unwrap();

    assert_eq!(
        std::fs::read(fetched.path().join("payload.bin")).unwrap(),
        bytes
    );
    // Two seeds part, so the link is gone by now: what it ran over is read
    // from the bridge below and from the sessions' IP dial counts.
    for side in [&seeder, &leecher] {
        assert_eq!(side.session.listen_addr(), None);
        assert!(side.session.get_dht().is_none());
        assert_eq!(ip_attempts(&side.session), 0);
    }
    // No name it was handed, the tracker's or a peer's, reached the host.
    let mut named: Vec<String> = announced
        .borrow()
        .iter()
        .map(|hash| hash.b32_host())
        .collect();
    named.push("swarm-tracker.i2p".into());
    assert_eq!(host_asked(&named), 0, "{named:?}");
    // Each route reached only the router's SAM bridge, at its own port, and
    // named the tracker to it as `swarm-tracker.i2p`.
    let (seeder_at, leecher_at) = (seeder_port.addr, leecher_port.addr);
    bridge.state(|state| {
        for (host, port) in state.connects() {
            let at = (host.as_str(), *port);
            assert!(
                at == ("127.0.0.1", 7656)
                    || at == ("127.0.0.1", seeder_at.port())
                    || at == ("127.0.0.1", leecher_at.port()),
                "{at:?}"
            );
        }
        let named = state
            .commands()
            .iter()
            .filter(|line| {
                line.starts_with("STREAM CONNECT ")
                    && line.ends_with(" DESTINATION=swarm-tracker.i2p")
            })
            .count();
        assert!(named >= 2, "{named}");
        let peered = state
            .commands()
            .iter()
            .filter(|line| line.starts_with("STREAM CONNECT ") && line.ends_with(".b32.i2p"))
            .count();
        assert!(peered >= 1, "{peered}");
    });

    for side in [seeder, leecher] {
        side.sessions.stop_all().await;
        side.network.shutdown().await;
    }
    serving.abort();
    tracker.shutdown().await;
}

// A torrent added as the torrents service adds one, naming by its route's
// profile, announces to its tracker on I2P over the route's I2P hop and
// takes the tracker's answer: the route's own naming keeps the leg's I2P.
#[tokio::test(flavor = "multi_thread")]
async fn a_torrent_naming_by_its_route_announces_to_its_i2p_tracker() {
    announces_through_the_route(|_| ("route-tracker.i2p".into(), "route-tracker.i2p".into())).await;
}

// A tracker named in its announce URL by its whole destination, as
// `<base64>.i2p`, is asked at that destination, by its hash: a URL's host
// is case folded and a SOCKS5 name holds 255 bytes, so the base64 is put
// as its `.b32.i2p` name when the URL is read.
#[tokio::test(flavor = "multi_thread")]
async fn a_tracker_named_by_its_base64_destination_is_asked_at_it() {
    announces_through_the_route(|tracker| {
        (
            format!("{}.i2p", tracker.as_base64()),
            tracker.hash().b32_host(),
        )
    })
    .await;
}

// A torrent whose one tracker, on the router, is named `host` for its
// destination announces to it over the route's I2P hop, and SAM is asked to
// connect to `asked`.
async fn announces_through_the_route(names: impl FnOnce(&Destination) -> (String, String)) {
    use weaver_torrent::{AddTorrent, AddTorrentOptions, CreateTorrentOptions};
    use weaver_tunnel::TunnelProvider;

    let bridge = SamBridgeDouble::new();
    let port = bridge.listen().await;
    let tracker = I2pTunnelProvider::new(
        SamBridge {
            host: "127.0.0.1".into(),
            port: 7656,
        },
        I2pSessionOptions::default(),
        bridge.transport(),
    );
    tracker.prepare().await.unwrap();
    let destination = tracker.local_destination().unwrap();
    bridge.add_name("route-tracker.i2p", destination.clone());
    let (host, asked) = names(&destination);
    let announced = Arc::new(tokio::sync::watch::Sender::new(Vec::new()));
    let serving = serve_tracker(
        I2pLeg::listen(&tracker).await.unwrap(),
        Arc::clone(&announced),
    );

    let content = tempfile::tempdir().unwrap();
    let file = content.path().join("payload.bin");
    std::fs::write(&file, vec![7u8; 3 * 16 * 1024]).unwrap();
    let created = weaver_torrent::create_torrent(
        weaver_torrent::SourceReads::InOrder,
        &file,
        CreateTorrentOptions {
            format: weaver_torrent::TorrentFormat::V1,
            meta: weaver_torrent::TorrentMeta {
                trackers: vec![vec![format!("http://{host}/announce")]],
                ..Default::default()
            },
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &weaver_torrent::spawn_utils::BlockingSpawner::new(1),
    )
    .await
    .unwrap();

    let side = i2p_side(port.addr).await;
    let names = side.sessions.torrent_names(&side.plan, &side.session).await;
    let fetched = tempfile::tempdir().unwrap();
    let handle = side
        .session
        .add_torrent(
            AddTorrent::from_bytes(created.torrent_bytes()),
            Some(AddTorrentOptions {
                output_folder: Some(fetched.path().display().to_string()),
                naming: Some(names.naming()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    let status = loop {
        if let Some(status) = handle.tracker_status() {
            break status;
        }
        tokio::task::yield_now().await;
    };
    // An announce made before the session's destination is known fails
    // unsent and is made again: the one waited for is the one answered.
    status
        .subscribe()
        .wait_for(|rows| {
            rows.iter()
                .any(|row| row.last.as_ref().is_some_and(|last| last.result.is_ok()))
        })
        .await
        .unwrap();
    assert_eq!(ip_attempts(&side.session), 0);
    assert_eq!(host_asked(std::slice::from_ref(&host)), 0);
    let asked = format!(" DESTINATION={asked}");
    bridge.state(|state| {
        assert!(
            state
                .commands()
                .iter()
                .any(|line| line.starts_with("STREAM CONNECT ") && line.ends_with(&asked))
        );
    });

    side.sessions.stop_all().await;
    side.network.shutdown().await;
    serving.abort();
    tracker.shutdown().await;
}

// A web server on I2P holding `body`: it answers each ranged GET, one per
// connection, and counts them. A GET of `/old.bin` is sent to `moved`.
fn serve_web_seed(
    listener: Box<dyn weaver_tunnel::pipe::InboundListener>,
    body: Arc<[u8]>,
    asked: Arc<std::sync::atomic::AtomicUsize>,
    moved: Option<String>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Ok(accepted) = listener.accept().await {
            let weaver_tunnel::pipe::DialedStream::Tunnel(stream) = accepted.stream else {
                panic!("an I2P stream is a tunnel's");
            };
            tokio::spawn(answer_range(
                stream,
                Arc::clone(&body),
                Arc::clone(&asked),
                moved.clone(),
            ));
        }
    })
}

async fn answer_range(
    mut stream: Box<dyn weaver_tunnel::TunnelStream>,
    body: Arc<[u8]>,
    asked: Arc<std::sync::atomic::AtomicUsize>,
    moved: Option<String>,
) {
    let mut head = Vec::new();
    let mut buf = [0u8; 4096];
    while !head.ends_with(b"\r\n\r\n") {
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(read) => head.extend_from_slice(&buf[..read]),
        }
    }
    if let Some(moved) = moved.filter(|_| head.starts_with(b"GET /old.bin ")) {
        let answer = format!(
            "HTTP/1.1 302 Found\r\nLocation: {moved}\r\nContent-Length: 0\r\n\
             Connection: close\r\n\r\n"
        );
        let _ = stream.write_all(answer.as_bytes()).await;
        let _ = stream.shutdown().await;
        return;
    }
    asked.fetch_add(1, Ordering::SeqCst);
    let head = String::from_utf8_lossy(&head).to_ascii_lowercase();
    let range = head.split("range: bytes=").nth(1).unwrap();
    let (from, to) = range.lines().next().unwrap().split_once('-').unwrap();
    let (from, to): (usize, usize) = (from.parse().unwrap(), to.trim().parse().unwrap());
    let part = &body[from..=to];
    let mut answer = format!(
        "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\n\
         Content-Range: bytes {from}-{to}/{}\r\nConnection: close\r\n\r\n",
        part.len(),
        body.len()
    )
    .into_bytes();
    answer.extend_from_slice(part);
    let _ = stream.write_all(&answer).await;
    let _ = stream.shutdown().await;
}

// A torrent on I2P with no peer downloads whole from its web seed on I2P,
// over its route's I2P hop: the seed is named to the router as it is, and no
// resolver is asked. Its web seed off I2P, listed first, is never reached.
#[tokio::test(flavor = "multi_thread")]
async fn a_torrent_on_i2p_downloads_from_its_web_seed_on_i2p_alone() {
    downloads_from_its_web_seed_on_i2p(
        |_| ("seed-files.i2p".into(), "seed-files.i2p".into()),
        false,
    )
    .await;
}

// A web seed named in its URL by its whole destination, as `<base64>.i2p`,
// is asked at that destination by its hash, as a tracker so named is.
#[tokio::test(flavor = "multi_thread")]
async fn a_web_seed_named_by_its_base64_destination_is_asked_at_it() {
    downloads_from_its_web_seed_on_i2p(
        |site| (format!("{}.i2p", site.as_base64()), site.hash().b32_host()),
        false,
    )
    .await;
}

// A web seed that redirects to a URL naming its whole destination, as
// `<base64>.i2p`, is followed to that destination by its hash.
#[tokio::test(flavor = "multi_thread")]
async fn a_web_seed_redirected_to_a_base64_destination_is_asked_at_it() {
    downloads_from_its_web_seed_on_i2p(
        |site| (format!("{}.i2p", site.as_base64()), site.hash().b32_host()),
        true,
    )
    .await;
}

// A torrent whose web seed on I2P is named `host` for the site's destination
// downloads from it, and SAM is asked to connect to `connect_to`. When
// `moved`, the torrent names the seed `seed-files.i2p`, which sends each GET
// to `host`.
async fn downloads_from_its_web_seed_on_i2p(
    names: impl FnOnce(&Destination) -> (String, String),
    moved: bool,
) {
    use weaver_torrent::{AddTorrent, AddTorrentOptions, CreateTorrentOptions};
    use weaver_tunnel::TunnelProvider;

    const PIECES: usize = 4;
    let bridge = SamBridgeDouble::new();
    let port = bridge.listen().await;
    let site = I2pTunnelProvider::new(
        SamBridge {
            host: "127.0.0.1".into(),
            port: 7656,
        },
        I2pSessionOptions::default(),
        bridge.transport(),
    );
    site.prepare().await.unwrap();
    bridge.add_name("seed-files.i2p", site.local_destination().unwrap());
    let (host, connect_to) = names(&site.local_destination().unwrap());

    let content = tempfile::tempdir().unwrap();
    let file = content.path().join("payload.bin");
    let bytes: Vec<u8> = (0..(3 * 16 * 1024 + 777u32))
        .map(|at| (at * 13 % 251) as u8)
        .collect();
    std::fs::write(&file, &bytes).unwrap();
    let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    // The router refuses a stream no accept waits for, so as many wait as the
    // file has pieces: every request the download makes at once is taken.
    let mut serving = Vec::new();
    for _ in 0..PIECES {
        serving.push(serve_web_seed(
            I2pLeg::listen(&site).await.unwrap(),
            bytes.clone().into(),
            Arc::clone(&asked),
            moved.then(|| format!("http://{host}/payload.bin")),
        ));
    }
    let at = site.local_hash().unwrap();
    bridge
        .wait_for(|state| state.waiting_accepts(at) == PIECES)
        .await;
    let off_i2p = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let off_i2p_url = format!(
        "http://127.0.0.1:{}/payload.bin",
        off_i2p.local_addr().unwrap().port()
    );

    let created = weaver_torrent::create_torrent(
        weaver_torrent::SourceReads::InOrder,
        &file,
        CreateTorrentOptions {
            format: weaver_torrent::TorrentFormat::V1,
            meta: weaver_torrent::TorrentMeta {
                trackers: vec![vec!["http://seed-tracker.i2p/announce".into()]],
                web_seeds: vec![
                    off_i2p_url,
                    if moved {
                        "http://seed-files.i2p/old.bin".to_owned()
                    } else {
                        format!("http://{host}/payload.bin")
                    },
                ],
                ..Default::default()
            },
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &weaver_torrent::spawn_utils::BlockingSpawner::new(1),
    )
    .await
    .unwrap();

    let side = i2p_side(port.addr).await;
    let fetched = tempfile::tempdir().unwrap();
    let handle = side
        .session
        .add_torrent(
            AddTorrent::from_bytes(created.torrent_bytes()),
            Some(AddTorrentOptions {
                output_folder: Some(fetched.path().display().to_string()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_completed().await.unwrap();

    assert_eq!(
        std::fs::read(fetched.path().join("payload.bin")).unwrap(),
        bytes
    );
    assert!(asked.load(Ordering::SeqCst) >= 1);
    assert_eq!(handle.web_seeds().len(), 2);
    assert_eq!(
        host_asked(&["seed-tracker.i2p".into(), "seed-files.i2p".into(), host]),
        0
    );
    // A connection made to the address off I2P would be there to take.
    let waiting = off_i2p.into_std().unwrap().accept();
    assert_eq!(waiting.unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
    let connect_to = format!(" DESTINATION={connect_to}");
    bridge.state(|state| {
        assert!(
            state
                .commands()
                .iter()
                .any(|line| line.starts_with("STREAM CONNECT ") && line.ends_with(&connect_to))
        );
    });

    side.sessions.stop_all().await;
    side.network.shutdown().await;
    for serving in serving {
        serving.abort();
    }
    site.shutdown().await;
}
