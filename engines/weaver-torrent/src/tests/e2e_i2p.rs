// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Two sessions joined by fake I2P endpoints, with a tracker reached by its
//! `.i2p` name through the route: a torrent on I2P downloads over I2P alone,
//! and a torrent off it neither dials nor takes an I2P peer.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::e2e_tracker_announces::{magnet_of, named, read_announce_query, respond, respond_bytes};
use super::embedder_util::{MemoryStorageFactory, TestTorrent};
use crate::core::net::{ClientShape, HttpClients, HttpTarget};
use crate::i2p::dht::codec::{self, Answer, Ask, Body, Query, Tid};
use crate::i2p::dht::id::CompactNode;
use crate::i2p::dht::testing::{answer, enter, query, remote};
use crate::i2p::dht::wire::Carry;
use crate::i2p::fake::{FakeDht, FakeEndpoint, FakeI2p, SentDht};
use crate::network::{
    BoxAsyncReadVectored, BoxAsyncWrite, BoxFuture, DatagramSocket, DestHash, I2pLeg,
    SocketFactory, StreamListener,
};
use crate::peer_protocol::Handshake;
use crate::storage::StorageFactory;
use crate::stream_connect::ConnectionKind;
use crate::{
    AddTorrent, AddTorrentOptions, ListenerMode, ListenerOptions, Session, SessionOptions,
    torrent_state::ManagedTorrentHandle,
};

const TRACKER: &str = "http://tracker.i2p/announce";

/// A route with an I2P endpoint, its TCP and UDP from the kernel on
/// loopback, counting the TCP connections it is asked for.
struct I2pRoute {
    endpoint: Arc<FakeEndpoint>,
    connect_tcp: AtomicUsize,
}

impl SocketFactory for I2pRoute {
    fn connect_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, std::io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
        self.connect_tcp.fetch_add(1, Ordering::SeqCst);
        Box::pin(crate::test_support::tcp(addr))
    }

    fn listen_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, std::io::Result<Box<dyn StreamListener>>> {
        Box::pin(async move { crate::test_support::sockets().listen_tcp(addr).await })
    }

    fn bind_udp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, std::io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(crate::test_support::udp_at(addr))
    }

    fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
        Some(Arc::clone(&self.endpoint) as Arc<dyn I2pLeg>)
    }
}

/// HTTP clients on a route that exits on I2P, whose leg opens each stream
/// at the test's tracker and records every host it was asked for.
struct ToTracker {
    leg: Option<Arc<weaver_tunnel::i2p::http::hosted::Hosted>>,
}

impl ToTracker {
    fn at(tracker: SocketAddr) -> Self {
        Self {
            leg: Some(Arc::new(weaver_tunnel::i2p::http::hosted::Hosted::at(
                tracker,
            ))),
        }
    }

    /// The clients of a route with no I2P.
    fn off_i2p() -> Self {
        Self { leg: None }
    }

    fn asked(&self) -> Vec<String> {
        self.leg
            .iter()
            .flat_map(|leg| leg.asked.lock().clone())
            .map(|(host, ..)| host)
            .collect()
    }
}

impl HttpClients for ToTracker {
    fn client(
        &self,
        _: Option<HttpTarget<'_>>,
        _: &ClientShape,
    ) -> anyhow::Result<reqwest::Client> {
        anyhow::bail!("the route reaches I2P alone, through its leg")
    }

    fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
        self.leg.clone().map(|leg| leg as Arc<dyn I2pLeg>)
    }
}

/// A tracker that answers every announce with `seeder`'s destination hash.
async fn tracker(seeder: DestHash) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut body = b"d8:intervali1800e5:peers32:".to_vec();
    body.extend_from_slice(seeder.as_bytes());
    body.push(b'e');
    let task = tokio::spawn(async move {
        while let Ok((conn, _)) = read_announce_query(&listener).await {
            let _ = respond_bytes(conn, &body).await;
        }
    });
    (addr, task)
}

/// A session over `route`, its trackers spoken to through `clients`,
/// listening on loopback TCP, with no DHT and no local discovery.
async fn session(dir: &TempDir, route: &Arc<I2pRoute>, clients: &Arc<ToTracker>) -> Arc<Session> {
    Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            dht: None,
            persistence: None,
            disable_trackers: false,
            disable_local_service_discovery: true,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            socket_factory: Arc::clone(route) as Arc<dyn SocketFactory>,
            http_client: Some(Arc::clone(clients) as Arc<dyn HttpClients>),
            ..crate::test_support::session_options()
        },
    )
    .await
    .unwrap()
}

/// Adds `torrent` to `session`, held in memory, with `options`.
async fn add(
    session: &Arc<Session>,
    torrent: &TestTorrent,
    storage: &MemoryStorageFactory,
    options: AddTorrentOptions,
) -> ManagedTorrentHandle {
    session
        .add_torrent(
            AddTorrent::from_bytes(torrent.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(storage.clone_box()),
                ..options
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap()
}

/// What a peer that dials `to` from `from` and greets torrent `info_hash`
/// with a plain handshake reads back before the link closes.
async fn greeted(
    from: &FakeEndpoint,
    to: DestHash,
    info_hash: crate::core::hash_id::Id20,
) -> Vec<u8> {
    let (mut read, mut write) = from.connect(to).await.unwrap();
    let mut ours = [0; 68];
    let len = Handshake::new(info_hash, crate::core::hash_id::Id20::new([0xab; 20]))
        .serialize_unchecked_len(&mut ours);
    write.write_all(&ours[..len]).await.unwrap();
    let mut answer = vec![0; 68];
    match read.read_exact(&mut answer).await {
        Ok(_) => answer,
        Err(_) => Vec::new(),
    }
}

// A torrent with a tracker on I2P announces to it through the route by
// name, finds the seeder's destination there, and downloads over I2P with
// no TCP connection made by either side. A torrent off I2P downloads over
// TCP from the same pair of sessions, and an I2P peer that greets it is
// turned away before a byte of ours is written; one that greets the torrent
// on I2P is answered.
#[tokio::test(flavor = "multi_thread")]
async fn a_torrent_on_i2p_downloads_over_i2p_alone() {
    let net = FakeI2p::default();
    let (seeder_end, leecher_end, probe) = (net.endpoint(1), net.endpoint(2), net.endpoint(3));
    let seeder_hash = seeder_end.hash().unwrap();
    let (tracker_addr, tracker_task) = tracker(seeder_hash).await;
    let route = |endpoint: &Arc<FakeEndpoint>| {
        Arc::new(I2pRoute {
            endpoint: Arc::clone(endpoint),
            connect_tcp: AtomicUsize::new(0),
        })
    };
    let clients = || Arc::new(ToTracker::at(tracker_addr));
    let (seeder_route, leecher_route) = (route(&seeder_end), route(&leecher_end));
    let (seeder_clients, leecher_clients) = (clients(), clients());
    let (seeder_dir, leecher_dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let seeder = session(&seeder_dir, &seeder_route, &seeder_clients).await;
    let leecher = session(&leecher_dir, &leecher_route, &leecher_clients).await;

    let on_i2p = TestTorrent::new("e2e_i2p_on", 16 * 1024, 1024)
        .await
        .unwrap();
    let on_i2p_options = || AddTorrentOptions {
        trackers: Some(vec![TRACKER.to_owned()]),
        ..Default::default()
    };
    let held = MemoryStorageFactory::holding(vec![on_i2p.content.clone()]);
    let seeding = add(&seeder, &on_i2p, &held, on_i2p_options()).await;
    seeding.wait_until_completed().await.unwrap();
    let fetched = MemoryStorageFactory::default();
    let leeching = add(&leecher, &on_i2p, &fetched, on_i2p_options()).await;
    leeching.wait_until_completed().await.unwrap();

    assert_eq!(fetched.log.file_contents(0), on_i2p.content);
    assert!(leecher_end.connects.load(Ordering::SeqCst) >= 1);
    assert!(seeder_end.accepted.load(Ordering::SeqCst) >= 1);
    assert_eq!(leecher_route.connect_tcp.load(Ordering::SeqCst), 0);
    assert_eq!(seeder_route.connect_tcp.load(Ordering::SeqCst), 0);
    for clients in [&seeder_clients, &leecher_clients] {
        let asked = clients.asked();
        assert!(!asked.is_empty());
        assert!(asked.iter().all(|host| host == "tracker.i2p"), "{asked:?}");
    }

    let off_i2p = TestTorrent::new("e2e_i2p_off", 16 * 1024, 1024)
        .await
        .unwrap();
    let held = MemoryStorageFactory::holding(vec![off_i2p.content.clone()]);
    let seeding_off = add(&seeder, &off_i2p, &held, AddTorrentOptions::default()).await;
    seeding_off.wait_until_completed().await.unwrap();
    let fetched = MemoryStorageFactory::default();
    let leeching_off = add(
        &leecher,
        &off_i2p,
        &fetched,
        AddTorrentOptions {
            initial_peers: Some(vec![seeder.listen_addr().unwrap()]),
            ..Default::default()
        },
    )
    .await;
    leeching_off.wait_until_completed().await.unwrap();
    assert_eq!(fetched.log.file_contents(0), off_i2p.content);
    assert!(leecher_route.connect_tcp.load(Ordering::SeqCst) >= 1);
    for peer in seeding_off.peers().iter().chain(&leeching_off.peers()) {
        assert_ne!(peer.connection, ConnectionKind::I2p, "{peer:?}");
    }

    assert!(
        greeted(&probe, seeder_hash, seeding_off.info_hash())
            .await
            .is_empty()
    );
    let answer = greeted(&probe, seeder_hash, seeding.info_hash()).await;
    assert!(answer.starts_with(b"\x13BitTorrent protocol"), "{answer:?}");

    seeder.stop().await;
    leecher.stop().await;
    tracker_task.abort();
}

/// A route with no I2P, its TCP and UDP from the kernel on loopback,
/// counting the TCP connections it is asked for.
struct NoI2p {
    connect_tcp: AtomicUsize,
}

impl SocketFactory for NoI2p {
    fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
        None
    }

    fn connect_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, std::io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
        self.connect_tcp.fetch_add(1, Ordering::SeqCst);
        Box::pin(crate::test_support::tcp(addr))
    }

    fn listen_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, std::io::Result<Box<dyn StreamListener>>> {
        Box::pin(async move { crate::test_support::sockets().listen_tcp(addr).await })
    }

    fn bind_udp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, std::io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(crate::test_support::udp_at(addr))
    }
}

// A session's route is fixed for its life (its socket factory, and the I2P
// transport made from it, are read once as the session is built), so a
// torrent moves to another route by moving to another session. A torrent
// on I2P moved to a session whose route has no I2P is still on I2P there:
// it announces to no tracker, its tracker on I2P waiting for a destination
// and its tracker off I2P dropped, and takes and dials no peer at an IP
// address. It never falls back to the clearnet.
#[tokio::test(flavor = "multi_thread")]
async fn a_torrent_on_i2p_moved_to_a_route_without_i2p_reaches_nothing() {
    let route = Arc::new(NoI2p {
        connect_tcp: AtomicUsize::new(0),
    });
    let clients = Arc::new(ToTracker::off_i2p());
    let dir = TempDir::new().unwrap();
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            dht: None,
            persistence: None,
            disable_trackers: false,
            disable_local_service_discovery: true,
            socket_factory: Arc::clone(&route) as Arc<dyn SocketFactory>,
            http_client: Some(Arc::clone(&clients) as Arc<dyn HttpClients>),
            ..crate::test_support::session_options()
        },
    )
    .await
    .unwrap();
    assert!(session.connector.i2p().is_none());

    let torrent = TestTorrent::new("e2e_i2p_moved", 16 * 1024, 1024)
        .await
        .unwrap();
    let peer: SocketAddr = (Ipv4Addr::LOCALHOST, 6881).into();
    // As a move hands a torrent on I2P over: marked, its trackers as they
    // were, one of them off I2P.
    let handle = add(
        &session,
        &torrent,
        &MemoryStorageFactory::default(),
        AddTorrentOptions {
            i2p: true,
            trackers: Some(vec![
                TRACKER.to_owned(),
                "http://clear.test/announce".to_owned(),
            ]),
            initial_peers: Some(vec![peer]),
            ..Default::default()
        },
    )
    .await;
    handle.wait_until_initialized().await.unwrap();
    assert!(handle.is_i2p());

    let mut table = handle.tracker_status().unwrap().subscribe();
    let rows = table
        .wait_for(|rows| rows.iter().any(|r| r.fails > 0))
        .await
        .unwrap()
        .clone();
    assert_eq!(
        rows.iter().map(|r| r.url.as_str()).collect::<Vec<_>>(),
        vec![TRACKER]
    );
    // The route has no I2P, which is not the wait for a destination.
    let error = rows[0].last.as_ref().unwrap().result.as_ref().unwrap_err();
    assert_eq!(
        (error.kind, error.message().as_str()),
        (crate::AnnounceErrorKind::NoI2p, "the route has no I2P")
    );
    assert!(clients.asked().is_empty());
    let live = handle.live().unwrap();
    assert!(live.peer_states().with_peer(peer.into(), |_| ()).is_none());
    assert_eq!(route.connect_tcp.load(Ordering::SeqCst), 0);
    session.stop().await;
}

/// Resolves once `live` holds exactly one connection, live.
async fn one_live_link(live: &crate::torrent_state::TorrentStateLive) {
    let peers = live.peer_states();
    loop {
        let changed = peers.live_changed.notified();
        let placed = live.places_changed.notified();
        tokio::pin!(changed, placed);
        changed.as_mut().enable();
        placed.as_mut().enable();
        if peers.stats().live_i2p == 1 && live.connection_count() == 1 {
            return;
        }
        tokio::select! {
            () = changed => {}
            () = placed => {}
        }
    }
}

// Two sessions that dial each other over I2P at once, both dials held until
// both are in flight, end with one link between them, the same on both
// sides: the dial of the side whose destination is the smaller, which
// refuses the other's dial while its own settles, whichever is taken first.
// Run with the destinations both ways round.
#[tokio::test(flavor = "multi_thread")]
async fn two_sessions_that_dial_each_other_at_once_keep_one_link() {
    for (seed_a, seed_b) in [(1, 2), (2, 1)] {
        let net = FakeI2p::default();
        let (end_a, end_b) = (net.endpoint(seed_a), net.endpoint(seed_b));
        let (hash_a, hash_b) = (end_a.hash().unwrap(), end_b.hash().unwrap());
        let route = |endpoint: &Arc<FakeEndpoint>| {
            Arc::new(I2pRoute {
                endpoint: Arc::clone(endpoint),
                connect_tcp: AtomicUsize::new(0),
            })
        };
        // Each side's tracker names the other side.
        let (tracker_a, task_a) = tracker(hash_b).await;
        let (tracker_b, task_b) = tracker(hash_a).await;
        let clients = |tracker| Arc::new(ToTracker::at(tracker));
        let (dir_a, dir_b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = session(&dir_a, &route(&end_a), &clients(tracker_a)).await;
        let b = session(&dir_b, &route(&end_b), &clients(tracker_b)).await;
        let (smaller, larger) = if hash_a < hash_b {
            (&end_a, &end_b)
        } else {
            (&end_b, &end_a)
        };
        end_a.hold_connects();
        end_b.hold_connects();

        let torrent = TestTorrent::new("e2e_i2p_both_dial", 16 * 1024, 1024)
            .await
            .unwrap();
        let options = || AddTorrentOptions {
            trackers: Some(vec![TRACKER.to_owned()]),
            ..Default::default()
        };
        let (storage_a, storage_b) = (
            MemoryStorageFactory::default(),
            MemoryStorageFactory::default(),
        );
        let on_a = add(&a, &torrent, &storage_a, options()).await;
        let on_b = add(&b, &torrent, &storage_b, options()).await;
        end_a.connects_held(1).await;
        end_b.connects_held(1).await;
        end_a.release_connects();
        end_b.release_connects();

        let (live_small, live_large, small_hash, large_hash, small_session, large_session) =
            if smaller.hash() == Some(hash_a) {
                (
                    on_a.live().unwrap(),
                    on_b.live().unwrap(),
                    hash_a,
                    hash_b,
                    &a,
                    &b,
                )
            } else {
                (
                    on_b.live().unwrap(),
                    on_a.live().unwrap(),
                    hash_b,
                    hash_a,
                    &b,
                    &a,
                )
            };
        one_live_link(&live_small).await;
        one_live_link(&live_large).await;

        let held = |live: &crate::torrent_state::TorrentStateLive, other: DestHash| {
            let handle = live.shared.connector.i2p().unwrap().intern(other).unwrap();
            live.peer_states().with_peer(handle, |p| p.held()).flatten()
        };
        use crate::session_stats::incoming::Held;
        assert_eq!(
            held(&live_small, large_hash),
            Some(Held::Ours),
            "{seed_a} {seed_b}"
        );
        assert_eq!(
            held(&live_large, small_hash),
            Some(Held::Theirs),
            "{seed_a} {seed_b}"
        );
        assert_eq!(smaller.connects.load(Ordering::SeqCst), 1);
        assert_eq!(larger.accepted.load(Ordering::SeqCst), 1);

        small_session.stop().await;
        large_session.stop().await;
        task_a.abort();
        task_b.abort();
    }
}

// An I2P stream is encrypted by I2P, so the connection we make over it
// opens with the plain BitTorrent handshake under every encryption policy,
// Require and Prefer included: a peer that reads the first bytes for the
// protocol string (i2psnark bans a destination whose first bytes are not
// it) reads it on every link we open.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_we_make_over_i2p_opens_with_the_plain_handshake_under_every_policy() {
    use crate::mse::EncryptionPolicy;
    let net = FakeI2p::default();
    let probe = net.endpoint(3);
    let probe_hash = probe.hash().unwrap();
    let (tracker_addr, tracker_task) = tracker(probe_hash).await;
    for (seed, policy) in [
        (4, EncryptionPolicy::Require),
        (5, EncryptionPolicy::Prefer),
        (6, EncryptionPolicy::Allow),
    ] {
        let leecher_end = net.endpoint(seed);
        let route = Arc::new(I2pRoute {
            endpoint: Arc::clone(&leecher_end),
            connect_tcp: AtomicUsize::new(0),
        });
        let clients = Arc::new(ToTracker::at(tracker_addr));
        let dir = TempDir::new().unwrap();
        let leecher = session(&dir, &route, &clients).await;
        leecher.set_encryption(policy);
        let torrent = TestTorrent::new("e2e_i2p_plain_first_bytes", 16 * 1024, 1024)
            .await
            .unwrap();
        let fetched = MemoryStorageFactory::default();
        let _leeching = add(
            &leecher,
            &torrent,
            &fetched,
            AddTorrentOptions {
                trackers: Some(vec![TRACKER.to_owned()]),
                ..Default::default()
            },
        )
        .await;

        // A link a session of an earlier policy made may still be queued.
        let (mut read, _write) = loop {
            let (halves, from) = probe.accept().await.unwrap();
            if Some(from) == leecher_end.hash() {
                break halves;
            }
        };
        let mut first = [0; 20];
        read.read_exact(&mut first).await.unwrap();
        assert_eq!(&first, b"\x13BitTorrent protocol", "{policy:?}");

        leecher.stop().await;
    }
    tracker_task.abort();
}

// Each torrent opens its I2P streams under a caller of its own, the same
// for every open it makes, so the router can share its pending opens
// between torrents.
#[tokio::test(flavor = "multi_thread")]
async fn each_torrent_opens_its_i2p_streams_under_a_caller_of_its_own() {
    use weaver_tunnel::i2p::session::Caller;
    let net = FakeI2p::default();
    let (leecher_end, probe) = (net.endpoint(4), net.endpoint(3));
    let (tracker_addr, tracker_task) = tracker(probe.hash().unwrap()).await;
    let route = Arc::new(I2pRoute {
        endpoint: Arc::clone(&leecher_end),
        connect_tcp: AtomicUsize::new(0),
    });
    let clients = Arc::new(ToTracker::at(tracker_addr));
    let dir = TempDir::new().unwrap();
    let leecher = session(&dir, &route, &clients).await;
    let mut wanted = Vec::new();
    let mut held = Vec::new();
    for name in ["e2e_i2p_caller_a", "e2e_i2p_caller_b"] {
        let torrent = TestTorrent::new(name, 16 * 1024, 1024).await.unwrap();
        let fetched = MemoryStorageFactory::default();
        let handle = add(
            &leecher,
            &torrent,
            &fetched,
            AddTorrentOptions {
                trackers: Some(vec![TRACKER.to_owned()]),
                ..Default::default()
            },
        )
        .await;
        wanted.push(Caller::of_index(handle.id()));
        held.push((handle, fetched, torrent));
    }
    assert_ne!(wanted[0], wanted[1]);

    // Each torrent dials the one peer its tracker names: the probe.
    let mut links = Vec::new();
    while !wanted
        .iter()
        .all(|caller| leecher_end.callers.lock().contains(caller))
    {
        let (halves, _) = probe.accept().await.unwrap();
        links.push(halves);
    }
    let callers = leecher_end.callers.lock().clone();
    assert!(
        callers.iter().all(|caller| wanted.contains(caller)),
        "{callers:?}"
    );
    assert!(!callers.contains(&Caller::SHARED));

    leecher.stop().await;
    tracker_task.abort();
}

/// Whether `sent` is a get_peers for `info_hash`. An explore or a ping is
/// answered as `from` answers it.
fn asks_for(
    far: &FakeDht,
    from: &CompactNode,
    sent: &SentDht,
    info_hash: crate::core::hash_id::Id20,
) -> bool {
    match query(sent) {
        Query::Ping => answer(far, from, sent, &Answer::Pong),
        Query::FindNode { .. } => {
            let none = Answer::Nodes {
                token: None,
                nodes: &[],
            };
            answer(far, from, sent, &none);
        }
        Query::GetPeers {
            info_hash: asked, ..
        } => return asked == info_hash,
        Query::AnnouncePeer { .. } => {}
    }
    false
}

/// Whether our node sent `from` a get_peers for `info_hash` before it
/// answered a ping `from` sends it now.
async fn asked_by_now(
    far: &mut FakeDht,
    from: &CompactNode,
    info_hash: crate::core::hash_id::Id20,
) -> bool {
    let ping = Tid([9; 8]);
    let sent = codec::query(&ping, &from.id, &Ask::Ping);
    far.deliver(from.hash, from.port.get(), Carry::Repliable, &sent);
    let mut asked = false;
    loop {
        let sent = far.next().await;
        let message = codec::decode(&sent.payload).unwrap();
        if matches!(message.body, Body::Response(_)) {
            assert_eq!(message.tid, ping.0);
            return asked;
        }
        asked |= asks_for(far, from, &sent, info_hash);
    }
}

// A magnet on I2P asks its tracker first: while the session has no
// destination the tracker has not been asked, so the fetch goes on to no
// other source, and the I2P DHT is not asked for its peers as the
// destination comes. It is asked once the tracker answered with a failure.
#[tokio::test]
async fn a_magnet_on_i2p_asks_the_dht_nothing_before_its_tracker_was_asked() {
    let endpoint = FakeI2p::default().endpoint(1);
    let mut far = endpoint.dht();
    endpoint.close();
    let route = Arc::new(I2pRoute {
        endpoint: Arc::clone(&endpoint),
        connect_tcp: AtomicUsize::new(0),
    });
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let clients = Arc::new(ToTracker::at(listener.local_addr().unwrap()));
    let dir = TempDir::new().unwrap();
    let session = session(&dir, &route, &clients).await;
    let torrent = TestTorrent::new("e2e_i2p_magnet", 16 * 1024, 1024)
        .await
        .unwrap();
    let info_hash = crate::core::torrent_metainfo::torrent_from_bytes(&torrent.torrent)
        .unwrap()
        .info_hashes
        .v1
        .unwrap();

    let (fetch_tx, fetch_rx) = tokio::sync::oneshot::channel();
    let fetch = tokio::spawn({
        let session = Arc::clone(&session);
        let magnet = magnet_of(&torrent.torrent).unwrap();
        async move {
            let options = AddTorrentOptions {
                list_only: true,
                tracker_tiers: Some(named(vec![vec![TRACKER]])),
                metadata_fetch: Some(fetch_tx),
                ..Default::default()
            };
            session
                .add_torrent(AddTorrent::from_url(magnet), Some(options))
                .await
        }
    });
    let mut view = fetch_rx.await.unwrap();
    let mut table = view.trackers.clone().unwrap().subscribe();
    table
        .wait_for(|rows| rows.iter().any(|r| r.last.is_some()))
        .await
        .unwrap();

    // A lookup that found no node is made again 100 to 140 s later. The
    // destination comes before that, and the clock then passes it with the
    // tracker asked and yet to answer, within the bound of its GET.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(99)).await;
    tokio::time::resume();
    endpoint.open(2);
    let (conn, _) = read_announce_query(&listener).await.unwrap();
    // A lookup of another hash keeps our node running, with a node to ask.
    let dht = Arc::clone(session.connector.i2p().unwrap().dht());
    let mut other = dht.peers(crate::core::hash_id::Id20::new([0x5a; 20]), false, None);
    let other =
        tokio::spawn(async move { while futures::StreamExt::next(&mut other).await.is_some() {} });
    let node = loop {
        if let Some(node) = dht.running() {
            break node;
        }
        tokio::task::yield_now().await;
    };
    let from = remote(1);
    enter(&mut far, &from, node.port()).await;

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(42)).await;
    tokio::time::resume();
    assert!(!asked_by_now(&mut far, &from, info_hash).await);
    assert_eq!(*view.phase.borrow(), crate::FetchPhase::Trackers);

    respond(conn, "d14:failure reason7:refusede").await.unwrap();
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
        .await
        .unwrap();
    loop {
        let sent = far.next().await;
        if asks_for(&far, &from, &sent, info_hash) {
            break;
        }
    }
    fetch.abort();
    other.abort();
    session.stop().await;
}
