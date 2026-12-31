// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::sync::Arc;

use tempfile::TempDir;

use super::tests::{seeding, seeding_with};
use super::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, Session, SessionOptions, TorrentIdOrHash,
};

// Connects to the session and sends a handshake for `handle`'s torrent.
// Returns what the session answers before it closes, up to its own
// 68-byte handshake: empty when it refused the connection.
async fn answer(session: &Session, handle: &super::ManagedTorrentHandle) -> Vec<u8> {
    greet(session, handle.info_hash()).await
}

// Connects to the session and sends a handshake for `info_hash`; returns
// what [`answer`] returns.
async fn greet(session: &Session, info_hash: super::Id20) -> Vec<u8> {
    greet_with(session, info_hash, false).await.1
}

// Connects to the session and sends a handshake for `info_hash`,
// offering v2 when `offer_v2` holds; returns the connection and what
// [`answer`] returns.
async fn greet_with(
    session: &Session,
    info_hash: super::Id20,
    offer_v2: bool,
) -> (
    (
        crate::type_aliases::BoxAsyncReadVectored,
        crate::type_aliases::BoxAsyncWrite,
    ),
    Vec<u8>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (mut read, mut write) = crate::test_support::tcp(session.listen_addr().unwrap())
        .await
        .unwrap();
    let mut handshake = [0u8; 68];
    let len = crate::peer_protocol::Handshake::new(info_hash, super::Id20::new([7; 20]))
        .offering_v2(offer_v2)
        .serialize_unchecked_len(&mut handshake);
    // A refused connection may be closed before or while this is written,
    // and reset after: either way nothing comes back.
    let _ = write.write_all(&handshake[..len]).await;
    let mut answer = Vec::new();
    let _ = (&mut read).take(68).read_to_end(&mut answer).await;
    ((read, write), answer)
}

// Whether a 68-byte handshake answer offers v2.
fn offers_v2(answer: &[u8]) -> bool {
    crate::peer_protocol::Handshake::deserialize(answer)
        .unwrap()
        .0
        .offers_v2()
}

fn is_handshake_for(answer: &[u8], handle: &super::ManagedTorrentHandle) -> bool {
    answer.len() == 68
        && &answer[1..20] == b"BitTorrent protocol"
        && answer[28..48] == handle.info_hashes().v1.unwrap().0
}

// Each incoming connection is kept under its torrent's encryption, the
// session's when the torrent names none: a plaintext one reaches a
// torrent that prefers encryption in a session that requires it, and is
// refused by a torrent that requires it in a session that prefers it.
#[tokio::test]
async fn an_incoming_plaintext_connection_is_judged_by_its_torrents_encryption() {
    use crate::{mse::EncryptionPolicy, peer_connection::PeerConnectionOptions};
    for (session_policy, torrent_policy, kept) in [
        (EncryptionPolicy::Allow, None, true),
        (
            EncryptionPolicy::Allow,
            Some(EncryptionPolicy::Require),
            false,
        ),
        (EncryptionPolicy::Require, None, false),
        (
            EncryptionPolicy::Require,
            Some(EncryptionPolicy::Allow),
            true,
        ),
    ] {
        let dir = crate::tests::test_util::create_default_random_dir_with_torrents(
            1,
            16384,
            Some("torrent_encryption"),
        );
        let torrent = crate::create_torrent(
            crate::SourceReads::AtOnce,
            dir.path(),
            crate::CreateTorrentOptions {
                format: crate::TorrentFormat::V1,
                piece_length: Some(16384),
                ..Default::default()
            },
            &crate::spawn_utils::BlockingSpawner::new(1),
        )
        .await
        .unwrap()
        .torrent_bytes();
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                dht: None,
                persistence: None,
                disable_trackers: true,
                disable_local_service_discovery: true,
                encryption: session_policy,
                listen: Some(crate::ListenerOptions {
                    mode: crate::ListenerMode::TcpOnly,
                    listen_addr: (std::net::Ipv4Addr::LOCALHOST, 0).into(),
                    ..Default::default()
                }),
                ..crate::test_support::session_options()
            },
        )
        .await
        .unwrap();
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(torrent),
                Some(AddTorrentOptions {
                    output_folder: Some(dir.path().to_str().unwrap().to_owned()),
                    overwrite: true,
                    peer_opts: Some(PeerConnectionOptions {
                        encryption: torrent_policy,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_handle()
            .unwrap();
        handle.wait_until_completed().await.unwrap();
        let answer = answer(&session, &handle).await;
        assert_eq!(
            is_handshake_for(&answer, &handle),
            kept,
            "{session_policy:?} {torrent_policy:?}"
        );
        session.stop().await;
    }
}

#[tokio::test]
async fn an_incoming_connection_past_the_session_cap_and_slack_is_closed() {
    let (_dir, session, handle) = seeding_with(1, 0, crate::limits::LimitKind::Unlimited).await;

    // The one place under the cap is taken and there is no slack: the
    // listener closes the connection it accepts without reading the
    // handshake (libtorrent `session_impl::incoming_connection`).
    let held = session.connection_slots.try_open().unwrap();
    assert!(answer(&session, &handle).await.is_empty());

    // Freed, the same connection is taken and answered.
    drop(held);
    assert!(is_handshake_for(&answer(&session, &handle).await, &handle));

    session.stop().await;
}

// A listener that hands out the connections and errors it is given, in
// order, then waits for ever; it counts the accepts asked of it and says
// when it has handed out an error.
struct Scripted {
    accepts: std::sync::Mutex<std::collections::VecDeque<std::io::Result<tokio::io::DuplexStream>>>,
    asked: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    // A scripted failure waits for this before it fails the accept.
    fail_when: std::sync::Arc<tokio::sync::Notify>,
    errored: std::sync::Arc<tokio::sync::Notify>,
    listener: std::sync::Mutex<Option<Box<dyn crate::network::StreamListener>>>,
}

impl crate::network::StreamListener for std::sync::Arc<Scripted> {
    fn local_addr(&self) -> std::net::SocketAddr {
        (std::net::Ipv4Addr::LOCALHOST, 6881).into()
    }

    fn accept<'a>(
        &'a self,
    ) -> crate::network::BoxFuture<
        'a,
        std::io::Result<(
            std::net::SocketAddr,
            crate::network::BoxAsyncReadVectored,
            crate::network::BoxAsyncWrite,
        )>,
    > {
        Box::pin(async move {
            self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let next = self.accepts.lock().unwrap().pop_front();
            if matches!(next, Some(Err(_))) {
                self.fail_when.notified().await;
            }
            match next {
                Some(Ok(stream)) => {
                    let (reader, writer) = crate::peer_info_reader::tests::halves(stream);
                    Ok((
                        (std::net::Ipv4Addr::new(10, 0, 0, 2), 6881).into(),
                        reader,
                        writer,
                    ))
                }
                Some(Err(e)) => {
                    self.errored.notify_one();
                    Err(e)
                }
                None => std::future::pending().await,
            }
        })
    }
}

impl crate::network::SocketFactory for Scripted {
    fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
        None
    }

    fn connect_tcp<'a>(
        &'a self,
        _: std::net::SocketAddr,
    ) -> crate::network::BoxFuture<
        'a,
        std::io::Result<(
            crate::network::BoxAsyncReadVectored,
            crate::network::BoxAsyncWrite,
        )>,
    > {
        Box::pin(async { Err(std::io::ErrorKind::Unsupported.into()) })
    }

    fn listen_tcp<'a>(
        &'a self,
        _: std::net::SocketAddr,
    ) -> crate::network::BoxFuture<'a, std::io::Result<Box<dyn crate::network::StreamListener>>>
    {
        Box::pin(async {
            self.listener
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| std::io::ErrorKind::AddrInUse.into())
        })
    }

    fn bind_udp<'a>(
        &'a self,
        _: std::net::SocketAddr,
    ) -> crate::network::BoxFuture<
        'a,
        std::io::Result<std::sync::Arc<dyn crate::network::DatagramSocket>>,
    > {
        Box::pin(async {
            let kernel = crate::network::KernelSockets::new(None).map_err(std::io::Error::other)?;
            crate::network::SocketFactory::bind_udp(
                &kernel,
                (std::net::Ipv4Addr::LOCALHOST, 0).into(),
            )
            .await
        })
    }
}

// A failed accept (out of descriptors, say) rests the listener, not the
// handshakes it already took: one taken before the failure is answered
// while the listener rests, before it is asked to accept again. The
// accept fails only once the torrent is complete, and the answer comes
// before the clock reaches the end of the rest.
// libtorrent `session_impl::on_accept_connection` likewise goes on with
// its connections after a failed accept.
#[tokio::test(start_paused = true)]
async fn a_failed_accept_rests_the_listener_but_not_the_handshakes_in_hand() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = crate::tests::test_util::create_default_random_dir_with_torrents(
        1,
        16384,
        Some("failed_accept"),
    );
    let torrent = crate::create_torrent(
        crate::SourceReads::AtOnce,
        dir.path(),
        crate::CreateTorrentOptions {
            format: crate::TorrentFormat::V1,
            piece_length: Some(16384),
            ..Default::default()
        },
        &crate::spawn_utils::BlockingSpawner::new(1),
    )
    .await
    .unwrap()
    .torrent_bytes();
    let (ours, mut theirs) = tokio::io::duplex(1 << 16);
    let asked = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let errored = std::sync::Arc::new(tokio::sync::Notify::new());
    let fail_when = std::sync::Arc::new(tokio::sync::Notify::new());
    let scripted = std::sync::Arc::new(Scripted {
        accepts: std::sync::Mutex::new(
            [Ok(ours), Err(std::io::Error::from_raw_os_error(24))].into(),
        ),
        asked: asked.clone(),
        fail_when: fail_when.clone(),
        errored: errored.clone(),
        listener: std::sync::Mutex::new(None),
    });
    let factory = std::sync::Arc::new(Scripted {
        accepts: Default::default(),
        asked: Default::default(),
        fail_when: Default::default(),
        errored: Default::default(),
        listener: std::sync::Mutex::new(Some(Box::new(scripted))),
    });
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            dht: None,
            persistence: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            listen: Some(crate::ListenerOptions {
                mode: crate::ListenerMode::TcpOnly,
                listen_addr: (std::net::Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            socket_factory: factory,
            ..crate::test_support::session_options()
        },
    )
    .await
    .unwrap();
    let errored_once = errored.notified();
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent),
            Some(AddTorrentOptions {
                output_folder: Some(dir.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_completed().await.unwrap();

    // The connection was taken, then the next accept failed.
    fail_when.notify_one();
    errored_once.await;
    let rest_ends = tokio::time::Instant::now() + super::ACCEPT_BACKOFF;
    assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 2);

    // Its handshake is answered with the listener resting.
    let mut handshake = [0u8; 68];
    let len = crate::peer_protocol::Handshake::new(handle.info_hash(), super::Id20::new([7; 20]))
        .serialize_unchecked_len(&mut handshake);
    theirs.write_all(&handshake[..len]).await.unwrap();
    let mut answer = [0u8; 68];
    theirs.read_exact(&mut answer).await.unwrap();
    assert!(is_handshake_for(&answer, &handle));
    assert!(tokio::time::Instant::now() < rest_ends);
    assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 2);

    session.stop().await;
}

// Two connections are taken, then the listener has no more to accept.
// The first asks for a torrent the session does not have and is closed.
// The second, still in hand when that check failed, is answered all the
// same: a failed check does not stop the listener looking at the others.
// libtorrent runs each incoming connection on its own
// (`session_impl::incoming_connection`), so one that fails holds up no
// other.
#[tokio::test(start_paused = true)]
async fn a_failed_incoming_check_does_not_hold_up_the_checks_in_hand() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = crate::tests::test_util::create_default_random_dir_with_torrents(
        1,
        16384,
        Some("failed_check"),
    );
    let torrent = crate::create_torrent(
        crate::SourceReads::AtOnce,
        dir.path(),
        crate::CreateTorrentOptions {
            format: crate::TorrentFormat::V1,
            piece_length: Some(16384),
            ..Default::default()
        },
        &crate::spawn_utils::BlockingSpawner::new(1),
    )
    .await
    .unwrap()
    .torrent_bytes();
    let (stray_ours, mut stray) = tokio::io::duplex(1 << 16);
    let (ours, mut theirs) = tokio::io::duplex(1 << 16);
    let asked = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let scripted = std::sync::Arc::new(Scripted {
        accepts: std::sync::Mutex::new([Ok(stray_ours), Ok(ours)].into()),
        asked: asked.clone(),
        fail_when: Default::default(),
        errored: Default::default(),
        listener: std::sync::Mutex::new(None),
    });
    let factory = std::sync::Arc::new(Scripted {
        accepts: Default::default(),
        asked: Default::default(),
        fail_when: Default::default(),
        errored: Default::default(),
        listener: std::sync::Mutex::new(Some(Box::new(scripted))),
    });
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            dht: None,
            persistence: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            listen: Some(crate::ListenerOptions {
                mode: crate::ListenerMode::TcpOnly,
                listen_addr: (std::net::Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            socket_factory: factory,
            ..crate::test_support::session_options()
        },
    )
    .await
    .unwrap();
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent),
            Some(AddTorrentOptions {
                output_folder: Some(dir.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_completed().await.unwrap();

    // Both connections are in hand: the listener is on its third accept,
    // which never returns.
    while asked.load(std::sync::atomic::Ordering::SeqCst) < 3 {
        tokio::task::yield_now().await;
    }

    // The stray's check fails, and its connection is closed.
    let mut handshake = [0u8; 68];
    let len = crate::peer_protocol::Handshake::new(
        super::Id20::new([0xa3; 20]),
        super::Id20::new([6; 20]),
    )
    .serialize_unchecked_len(&mut handshake);
    stray.write_all(&handshake[..len]).await.unwrap();
    let mut rest = Vec::new();
    let _ = stray.read_to_end(&mut rest).await;
    assert!(rest.is_empty());

    // The other is still answered; no new connection comes to wake the
    // listener.
    let len = crate::peer_protocol::Handshake::new(handle.info_hash(), super::Id20::new([7; 20]))
        .serialize_unchecked_len(&mut handshake);
    theirs.write_all(&handshake[..len]).await.unwrap();
    let mut answer = [0u8; 68];
    theirs.read_exact(&mut answer).await.unwrap();
    assert!(is_handshake_for(&answer, &handle));

    session.stop().await;
}

// Sessions given one SharedLimits draw on one connection budget and
// one turn at hashing files: a connection one opens leaves the other
// none under a cap of one, and a check turn one holds the other waits
// for. A limit set on one is set on both.
#[tokio::test]
async fn sessions_sharing_limits_share_one_budget_and_one_check_turn() {
    let shared = super::SharedLimits::new(
        super::SessionLimits {
            connections_limit: 1,
            unchoke_slots_limit: usize::MAX,
            connection_speed: std::num::NonZeroU32::new(30).unwrap(),
        },
        0,
        1,
    );
    let dir = tempfile::tempdir().unwrap();
    let open = |name: &str| {
        let shared = shared.clone();
        let dir = dir.path().join(name);
        async move {
            Session::new_with_opts(
                dir,
                SessionOptions {
                    dht: None,
                    persistence: None,
                    disable_trackers: true,
                    disable_local_service_discovery: true,
                    listen: None,
                    shared_limits: Some(shared),
                    ..crate::test_support::session_options()
                },
            )
            .await
            .unwrap()
        }
    };
    let (a, b) = (open("a").await, open("b").await);

    let held = a.connection_slots.try_open().unwrap();
    assert!(b.connection_slots.try_open().is_none());
    drop(held);
    assert!(b.connection_slots.try_open().is_some());

    let turn = a.concurrent_initialize_semaphore.try_acquire().unwrap();
    assert!(b.concurrent_initialize_semaphore.try_acquire().is_err());
    drop(turn);

    let mut limits = b.limits();
    limits.connections_limit = 3;
    b.set_limits(limits);
    assert_eq!(a.connection_slots.limit(), 3);

    a.stop().await;
    b.stop().await;
}

// A connection from `addr` the listener took and checked, for the
// torrent of `info_hash`, under a peer id of its own ([`peer_id_of`]);
// and our end of it.
fn incoming(
    addr: &str,
    info_hash: super::Id20,
) -> (super::CheckedIncomingConnection, tokio::io::DuplexStream) {
    let (ours, theirs) = tokio::io::duplex(1 << 16);
    let (reader, writer) = crate::peer_info_reader::tests::halves(ours);
    let addr: std::net::SocketAddr = addr.parse().unwrap();
    let checked = super::CheckedIncomingConnection {
        opened_by_peer: true,
        kind: crate::stream_connect::ConnectionKind::Tcp,
        peer: crate::peer_handle::PeerHandle::from(addr),
        reader,
        writer: writer.into(),
        read_buf: crate::read_buf::ReadBuf::new(),
        handshake: crate::peer_protocol::Handshake::new(info_hash, peer_id_of(addr)),
        encryption: crate::mse::Encryption::None,
        meter: Default::default(),
    };
    (checked, theirs)
}

// The peer id of a test peer at `addr`: one per address, so two peers at
// two addresses are two peers.
fn peer_id_of(addr: std::net::SocketAddr) -> super::Id20 {
    let ip = match addr.ip() {
        std::net::IpAddr::V4(ip) => ip.to_ipv6_mapped(),
        std::net::IpAddr::V6(ip) => ip,
    };
    let mut id = [7; 20];
    id[2..18].copy_from_slice(&ip.octets());
    id[18..].copy_from_slice(&addr.port().to_be_bytes());
    super::Id20::new(id)
}

// libtorrent `session_impl::incoming_connection`: past `connections_limit`
// the session takes up to `connections_slack` more incoming connections.
// Attaching one closes the lowest-ranked connection of the torrent that
// holds the most, when it holds more than the newcomer's own, and the
// newcomer is under the cap in its place (`peer_connection::
// attach_to_torrent`, `session_impl::find_disconnect_candidate_torrent`,
// `torrent::find_lowest_ranking_peer`).
#[tokio::test]
async fn an_incoming_connection_in_the_slack_replaces_one_of_the_fullest_torrent() {
    use crate::torrent_state::AddIncomingPeerResult;
    use tokio::io::AsyncReadExt;

    let (dir, session, fullest) = seeding_with(2, 1, crate::limits::LimitKind::Unlimited).await;
    // Another torrent of the same file, in pieces of another length.
    let other = crate::create_torrent(
        crate::SourceReads::AtOnce,
        dir.path(),
        crate::CreateTorrentOptions {
            format: crate::TorrentFormat::V1,
            piece_length: Some(32768),
            ..Default::default()
        },
        &crate::spawn_utils::BlockingSpawner::new(1),
    )
    .await
    .unwrap()
    .torrent_bytes();
    let other = session
        .add_torrent(
            AddTorrent::from_bytes(other),
            Some(AddTorrentOptions {
                output_folder: Some(dir.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    other.wait_until_completed().await.unwrap();
    tokio::time::pause();
    let (fullest_live, other_live) = (fullest.live().unwrap(), other.live().unwrap());
    let slots = &session.connection_slots;

    // The fullest torrent takes both places under the cap.
    let mut ends = Vec::new();
    for addr in ["127.0.0.1:6881", "127.0.0.2:6881"] {
        let slot = slots.try_accept().unwrap();
        assert!(!slots.exceeds_limit(&slot));
        let (checked, theirs) = incoming(addr, fullest.info_hash());
        let added = fullest_live.add_incoming_peer(checked, slot, None).unwrap();
        assert!(matches!(added, AddIncomingPeerResult::Added));
        ends.push(theirs);
    }

    // The next connection takes the slack's one place.
    let slot = slots.try_accept().unwrap();
    assert!(slots.exceeds_limit(&slot));
    assert!(slots.try_accept().is_none());
    let (checked, _newcomer_end) = incoming("127.0.0.3:6881", other.info_hash());
    let newcomer = checked.peer;
    let added = other_live.add_incoming_peer(checked, slot, None).unwrap();
    assert!(matches!(added, AddIncomingPeerResult::Added));
    session.settle_over_limit(&other_live, newcomer);

    // It holds a place under the cap, the fullest torrent one connection
    // fewer, and the slack's place is free again.
    assert!(!other_live.exceeds_limit(newcomer, slots));
    assert_eq!(fullest_live.connections().0, 1);
    assert_eq!(slots.in_use(), 2);
    assert!(slots.exceeds_limit(&slots.try_accept().unwrap()));
    // Of its two connections, alike in rank, the first by address closed.
    let mut rest = Vec::new();
    ends[0].read_to_end(&mut rest).await.unwrap();

    session.stop().await;
}

#[tokio::test]
async fn an_incoming_connection_to_a_finished_torrent_with_upload_closed_is_refused() {
    let (_dir, session, handle) = seeding(200, crate::limits::LimitKind::Closed).await;
    assert!(answer(&session, &handle).await.is_empty());

    // With its upload open again, the finished torrent takes the peer.
    handle.set_ratelimits(crate::limits::LimitsConfig::default());
    assert!(is_handshake_for(&answer(&session, &handle).await, &handle));

    session.stop().await;
}

// A session listening on loopback that seeds `torrent` from its payload.
async fn seeding_v2(
    torrent: &crate::core::v2_test_torrent::TestTorrent,
) -> (
    TempDir,
    std::sync::Arc<Session>,
    super::ManagedTorrentHandle,
) {
    seeding_v2_under(torrent, crate::mse::EncryptionPolicy::default()).await
}

// As [`seeding_v2`], the session's connections under `encryption`.
async fn seeding_v2_under(
    torrent: &crate::core::v2_test_torrent::TestTorrent,
    encryption: crate::mse::EncryptionPolicy,
) -> (
    TempDir,
    std::sync::Arc<Session>,
    super::ManagedTorrentHandle,
) {
    let dir = TempDir::with_prefix("v2_identity").unwrap();
    for (name, data) in &torrent.files {
        std::fs::write(dir.path().join(name), data).unwrap();
    }
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            dht: None,
            persistence: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            listen: Some(crate::ListenerOptions {
                mode: crate::ListenerMode::TcpOnly,
                listen_addr: (std::net::Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            // A test greets the seed from this host more than once.
            allow_multiple_connections_per_ip: true,
            encryption,
            ..crate::test_support::session_options()
        },
    )
    .await
    .unwrap();
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.torrent_bytes()),
            Some(AddTorrentOptions {
                output_folder: Some(dir.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_completed().await.unwrap();
    (dir, session, handle)
}

fn v2_torrent(hybrid: bool) -> crate::core::v2_test_torrent::TestTorrent {
    use crate::core::v2_test_torrent::{TestTorrent, payload};
    let mut torrent = TestTorrent::new(
        vec![("a", payload(40000, 1)), ("b", payload(9000, 2))],
        16384,
    );
    torrent.hybrid = hybrid;
    torrent
}

// The info hash of a 68-byte handshake answer.
fn answered_hash(answer: &[u8]) -> Option<super::Id20> {
    (answer.len() == 68).then(|| super::Id20::new(*answer[28..48].as_array().unwrap()))
}

#[tokio::test]
async fn a_hybrid_answers_a_peer_with_the_hash_it_greeted_with() {
    // libtorrent session_impl::find_torrent keys a hybrid under v1 and the
    // truncated v2; bt_peer_connection::on_receive_handshake answers a
    // peer greeting with the truncated v2 as a v2 peer.
    let torrent = v2_torrent(true);
    let (_dir, session, handle) = seeding_v2(&torrent).await;
    let hashes = handle.info_hashes();
    let v1 = hashes.v1.unwrap();
    let v2 = hashes.v2.unwrap().truncate_for_dht();
    assert_eq!(handle.info_hash(), v1);

    assert_eq!(answered_hash(&greet(&session, v1).await), Some(v1));
    assert_eq!(answered_hash(&greet(&session, v2).await), Some(v2));
    assert!(greet(&session, super::Id20::new([9; 20])).await.is_empty());

    for id in [v1, v2] {
        assert_eq!(
            session.get(TorrentIdOrHash::Hash(id)).map(|t| t.id()),
            Some(handle.id())
        );
    }
    let again = session
        .add_torrent(AddTorrent::from_bytes(torrent.torrent_bytes()), None)
        .await
        .unwrap();
    assert!(matches!(again, AddTorrentResponse::AlreadyManaged(id, _) if id == handle.id()));

    session.stop().await;
}

// Connects to the session, keys an encrypted stream to `skey` and sends
// a handshake for `greeted` in it; returns what came back of the
// session's handshake, nothing when the connection was closed.
async fn greet_encrypted(session: &Session, skey: super::Id20, greeted: super::Id20) -> Vec<u8> {
    use tokio::io::AsyncReadExt;
    let (read, write) = crate::test_support::tcp(session.listen_addr().unwrap())
        .await
        .unwrap();
    let mut handshake = [0u8; 68];
    let len = crate::peer_protocol::Handshake::new(greeted, super::Id20::new([7; 20]))
        .serialize_unchecked_len(&mut handshake);
    let Ok(mut established) = crate::mse::initiate(
        read,
        write,
        &skey,
        crate::mse::outgoing_offer(crate::mse::EncryptionPolicy::Require),
        false,
        &handshake[..len],
    )
    .await
    else {
        return Vec::new();
    };
    let mut answer = Vec::new();
    let _ = (&mut established.reader)
        .take(68)
        .read_to_end(&mut answer)
        .await;
    answer
}

#[tokio::test]
async fn an_encrypted_connection_greets_only_the_torrent_its_stream_was_keyed_to() {
    // libtorrent bt_peer_connection::on_receive: the stream key attaches
    // the connection to its torrent, and a handshake for another torrent
    // disconnects with invalid_info_hash. A hybrid's two ids name one
    // torrent.
    let (_dir, session, hybrid) =
        seeding_v2_under(&v2_torrent(true), crate::mse::EncryptionPolicy::Allow).await;
    let other_torrent = v2_torrent(false);
    let other_dir = TempDir::with_prefix("v2_other").unwrap();
    for (name, data) in &other_torrent.files {
        std::fs::write(other_dir.path().join(name), data).unwrap();
    }
    let other = session
        .add_torrent(
            AddTorrent::from_bytes(other_torrent.torrent_bytes()),
            Some(AddTorrentOptions {
                output_folder: Some(other_dir.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    other.wait_until_completed().await.unwrap();
    let v1 = hybrid.info_hashes().v1.unwrap();
    let v2 = hybrid.info_hashes().v2.unwrap().truncate_for_dht();
    let other = other.info_hash();

    for (skey, greeted, kept) in [
        (v1, v1, true),
        (v1, v2, true),
        (v2, v1, true),
        (other, other, true),
        (v1, other, false),
        (other, v2, false),
    ] {
        let answer = greet_encrypted(&session, skey, greeted).await;
        assert_eq!(
            answered_hash(&answer),
            kept.then_some(greeted),
            "{skey:?} {greeted:?}"
        );
    }

    session.stop().await;
}

#[tokio::test]
async fn a_handle_gives_its_version_both_hashes_and_its_magnet() {
    // libtorrent `torrent_handle::info_hashes`, `torrent_info::v1`/`v2`
    // and `make_magnet_uri(torrent_handle)`: btih, then btmh, then dn.
    use crate::core::torrent_metainfo::TorrentVersion;
    for (hybrid, version) in [(true, TorrentVersion::Hybrid), (false, TorrentVersion::V2)] {
        let (_dir, session, handle) = seeding_v2(&v2_torrent(hybrid)).await;
        let hashes = handle.info_hashes();
        assert_eq!(hashes.v1.is_some(), hybrid);
        assert_eq!(handle.version(), Some(version));
        let v2 = format!("xt=urn:btmh:1220{}", hashes.v2.unwrap().as_string());
        let expected = match hashes.v1 {
            Some(v1) => format!("magnet:?xt=urn:btih:{}&{v2}&dn=test", v1.as_string()),
            None => format!("magnet:?{v2}&dn=test"),
        };
        let magnet = handle.magnet();
        assert_eq!(magnet.to_string(), expected);
        assert_eq!(magnet.info_hashes(), hashes);
        session.stop().await;
    }
}

#[tokio::test]
async fn a_v2_torrent_goes_by_its_truncated_hash() {
    // libtorrent info_hash_t::get_best and peer_connection::associated_info_hash
    // for a torrent without v1.
    let (_dir, session, handle) = seeding_v2(&v2_torrent(false)).await;
    let hashes = handle.info_hashes();
    assert_eq!(hashes.v1, None);
    let v2 = hashes.v2.unwrap().truncate_for_dht();
    assert_eq!(handle.info_hash(), v2);
    assert_eq!(answered_hash(&greet(&session, v2).await), Some(v2));

    session.stop().await;
}

#[tokio::test]
async fn a_hybrid_moves_a_peer_offering_v2_to_its_v2_hash() {
    // libtorrent bt_peer_connection::on_receive_handshake: an incoming
    // peer setting 0x10 of reserved byte 7 on a hybrid is v2 and is
    // answered with the truncated v2; write_handshake offers the move
    // only to a peer that is not v2.
    let (_dir, session, handle) = seeding_v2(&v2_torrent(true)).await;
    let hashes = handle.info_hashes();
    let v1 = hashes.v1.unwrap();
    let v2 = hashes.v2.unwrap().truncate_for_dht();

    let (_stream, moved) = greet_with(&session, v1, true).await;
    assert_eq!(answered_hash(&moved), Some(v2));
    assert!(!offers_v2(&moved));

    let (_stream, stayed) = greet_with(&session, v1, false).await;
    assert_eq!(answered_hash(&stayed), Some(v1));
    assert!(offers_v2(&stayed));

    session.stop().await;
}

#[tokio::test]
async fn a_v1_torrent_refuses_a_peer_offering_v2() {
    // libtorrent bt_peer_connection::on_receive_handshake: the v2 bit on
    // a torrent without v2 disconnects with invalid_info_hash.
    let (_dir, session, handle) = seeding(200, crate::limits::LimitKind::Unlimited).await;
    let (_stream, refused) = greet_with(&session, handle.info_hash(), true).await;
    assert!(refused.is_empty());
    let (_stream, taken) = greet_with(&session, handle.info_hash(), false).await;
    assert!(is_handshake_for(&taken, &handle));
    assert!(!offers_v2(&taken));

    session.stop().await;
}

#[tokio::test]
async fn a_peer_that_does_not_speak_v2_is_dropped_for_a_hash_request() {
    // libtorrent bt_peer_connection::on_hash_request: a hash message
    // from a peer that is not protocol_v2 disconnects it.
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let torrent = v2_torrent(true);
    let (_dir, session, handle) = seeding_v2(&torrent).await;
    let ((mut read, mut write), answer) =
        greet_with(&session, handle.info_hashes().v1.unwrap(), false).await;
    assert_eq!(answered_hash(&answer), handle.info_hashes().v1);

    let request = crate::peer_protocol::Message::HashRequest(crate::peer_protocol::HashRequest {
        root: crate::core::v2_test_torrent::file_hashes(&torrent.files[0].1, 16384)
            .0
            .unwrap(),
        base: 0,
        index: 0,
        count: 2,
        proof_layers: 0,
    });
    let mut frame = [0u8; 53];
    let len = request.serialize(&mut frame, &Default::default).unwrap();
    write.write_all(&frame[..len]).await.unwrap();

    // The session closes the connection: the read ends.
    let mut rest = Vec::new();
    let _ = read.read_to_end(&mut rest).await;

    session.stop().await;
}

/// A magnet's `x.pe` peers are the torrent's initial peers: with no DHT,
/// trackers or other peers, the link's peer alone supplies the metadata
/// and the content.
#[tokio::test(flavor = "multi_thread")]
async fn a_magnets_peer_supplies_its_metadata_and_content() -> anyhow::Result<()> {
    use crate::{
        core::{magnet::Magnet, torrent_metainfo},
        storage::StorageFactory,
        tests::embedder_util::{MemoryStorageFactory, TestTorrent, isolated_session_opts},
    };
    use anyhow::Context;

    let t = TestTorrent::new("test_magnet_x_pe", 3 * 16384 + 100, 16384).await?;
    let seeder = Session::new_with_opts(t.dir.path().into(), isolated_session_opts(true)).await?;
    seeder
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(t.dir.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?
        .wait_until_completed()
        .await?;
    let seeder_addr = seeder.listen_addr().context("seeder is not listening")?;

    let mut magnet = Magnet::of(
        torrent_metainfo::torrent_from_bytes(&t.torrent)?.info_hashes,
        None,
        Vec::new(),
    );
    magnet.peers.push(seeder_addr);
    let out = TempDir::with_prefix("test_magnet_x_pe_out")?;
    let downloader =
        Session::new_with_opts(out.path().into(), isolated_session_opts(false)).await?;
    let storage = MemoryStorageFactory::default();
    downloader
        .add_torrent(
            AddTorrent::from_url(magnet.to_string()),
            Some(AddTorrentOptions {
                storage_factory: Some(storage.clone_box()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?
        .wait_until_completed()
        .await?;
    assert!(storage.log.file_contents(0) == t.content, "content differs");
    Ok(())
}

// An incoming peer's encryption handshake and BitTorrent handshake end
// at the handshake timeout, whatever the peer timeout (libtorrent
// `peer_connection::second_tick`).
#[tokio::test(start_paused = true)]
async fn an_incoming_peer_that_sends_no_handshake_ends_at_the_handshake_timeout() {
    use crate::{
        mse::EncryptionPolicy,
        peer_connection::{DEFAULT_HANDSHAKE_TIMEOUT, PeerConnectionOptions},
        peer_info_reader::tests::halves,
        stream_connect::ConnectionKind,
    };
    for (encryption, step) in [
        (EncryptionPolicy::Disabled, "error reading handshake"),
        (
            EncryptionPolicy::Require,
            "error in the encryption handshake",
        ),
    ] {
        let dir = TempDir::with_prefix("handshake_timeout").unwrap();
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                dht: None,
                persistence: None,
                disable_trackers: true,
                disable_local_service_discovery: true,
                encryption,
                connect: Some(super::ConnectionOptions {
                    enable_tcp: true,
                    enable_utp: None,
                    utp_on_demand: false,
                    peer_opts: Some(PeerConnectionOptions {
                        read_write_timeout: Some(std::time::Duration::from_secs(120)),
                        ..Default::default()
                    }),
                }),
                ..crate::test_support::session_options()
            },
        )
        .await
        .unwrap();
        let (ours, _theirs) = tokio::io::duplex(1 << 16);
        let (reader, writer) = halves(ours);
        let start = tokio::time::Instant::now();
        let err = session
            .clone()
            .check_incoming_connection(
                "127.0.0.1:6881"
                    .parse::<std::net::SocketAddr>()
                    .unwrap()
                    .into(),
                ConnectionKind::Tcp,
                false,
                reader,
                writer,
            )
            .await
            .err()
            .unwrap();
        assert!(format!("{err:#}").contains(step), "{err:#}");
        assert_eq!(start.elapsed(), DEFAULT_HANDSHAKE_TIMEOUT, "{encryption:?}");
        session.stop().await;
    }
}

// libtorrent `torrent::set_metadata` keeps `m_peer_list`: the list a
// magnet's metadata connections write into is the one the torrent
// connects from for its whole life. Which handshake a peer last completed
// (`torrent_peer::pe_support`), learnt over a metadata connection, is the
// one the torrent's first connection to it sends
// (`bt_peer_connection::on_connected`).
#[tokio::test(start_paused = true)]
async fn memory_a_metadata_connection_leaves_is_read_by_the_torrents_connector_afterwards() {
    use crate::{
        mse::EncryptionPolicy,
        peer_info_reader::tests::{Dialed, MockPeer, metadata},
        storage::StorageFactory,
        tests::embedder_util::{MemoryStorageFactory, isolated_session_opts},
    };

    let (info, hashes) = metadata(10);
    let (tx, mut dials) = tokio::sync::mpsc::unbounded_channel();
    let dir = TempDir::with_prefix("metadata_memory").unwrap();
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            socket_factory: Arc::new(Dialed(tx)),
            encryption: EncryptionPolicy::Allow,
            connect: Some(super::ConnectionOptions {
                enable_tcp: true,
                enable_utp: None,
                utp_on_demand: false,
                peer_opts: None,
            }),
            ..isolated_session_opts(false)
        },
    )
    .await
    .unwrap();
    let add = session.add_torrent(
        AddTorrent::from_url(format!(
            "magnet:?xt=urn:btih:{}",
            hashes.v1.unwrap().as_string()
        )),
        Some(AddTorrentOptions {
            storage_factory: Some(MemoryStorageFactory::default().clone_box()),
            initial_peers: Some(vec!["127.0.0.1:6881".parse().unwrap()]),
            ..Default::default()
        }),
    );
    let peer = async {
        // The peer speaks only the encrypted handshake: the first metadata
        // connection, plain as to any new peer, is refused.
        let (_, stream) = dials.recv().await.unwrap();
        let refused = MockPeer::greet_encrypted(stream, hashes).await;
        assert!(refused.is_err());
        // The next tries the encrypted one and gets the metadata.
        let (_, stream) = dials.recv().await.unwrap();
        let mut fetched = MockPeer::greet_encrypted(stream, hashes).await.unwrap();
        fetched
            .send_extended_handshake(u32::try_from(info.len()).unwrap())
            .await;
        let piece = fetched.next_request().await.unwrap();
        fetched.send_piece(&info, piece).await;
        // The torrent keeps the connection the metadata came over; the
        // peer hangs up, and the torrent connects again, encrypted: plain,
        // it would be refused.
        drop(fetched);
        let (_, stream) = dials.recv().await.unwrap();
        MockPeer::greet_encrypted(stream, hashes).await.map(|_| ())
    };

    let (added, connected) = tokio::join!(add, peer);
    added.unwrap();
    connected.unwrap();
    let stats = session.connector.stats().encryption.snapshot();
    assert_eq!(
        (stats.plaintext, stats.attempts, stats.failures),
        (1, 2, 0),
        "{stats:?}"
    );
    session.stop().await;
}

// The first bytes a new peer receives from us, by policy, as qBittorrent's
// three encryption modes set libtorrent (`pe_enabled`, `pe_forced`,
// `pe_disabled`): the plain BitTorrent handshake where encryption is
// preferred (`torrent_peer::pe_support` starts false) or disabled, the key
// exchange where it is required.
#[tokio::test(start_paused = true)]
async fn a_new_peer_is_sent_the_plain_handshake_first_unless_encryption_is_required() {
    use crate::{
        mse::EncryptionPolicy,
        peer_info_reader::tests::{Dialed, halves, metadata},
        storage::StorageFactory,
        tests::embedder_util::{MemoryStorageFactory, isolated_session_opts},
    };
    use tokio::io::AsyncReadExt;

    const PLAIN: &[u8; 20] = b"\x13BitTorrent protocol";
    let (_, hashes) = metadata(10);
    for (policy, plain) in [
        (EncryptionPolicy::Disabled, true),
        (EncryptionPolicy::Allow, true),
        (EncryptionPolicy::Require, false),
    ] {
        let (tx, mut dials) = tokio::sync::mpsc::unbounded_channel();
        let dir = TempDir::with_prefix("first_bytes").unwrap();
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                socket_factory: Arc::new(Dialed(tx)),
                encryption: policy,
                connect: Some(super::ConnectionOptions {
                    enable_tcp: true,
                    enable_utp: None,
                    utp_on_demand: false,
                    peer_opts: None,
                }),
                ..isolated_session_opts(false)
            },
        )
        .await
        .unwrap();
        let add = session.add_torrent(
            AddTorrent::from_url(format!(
                "magnet:?xt=urn:btih:{}",
                hashes.v1.unwrap().as_string()
            )),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                initial_peers: Some(vec!["127.0.0.1:6881".parse().unwrap()]),
                ..Default::default()
            }),
        );
        let peer = async {
            let (_, stream) = dials.recv().await.unwrap();
            let (mut read, write) = halves(stream);
            let mut first = [0u8; 20];
            read.read_exact(&mut first).await.unwrap();
            (first, read, write)
        };
        let (first, _read, _write) = tokio::select! {
            biased;
            first = peer => first,
            added = add => panic!("{policy:?}: added before a dial: {:?}", added.err()),
        };
        assert_eq!(&first == PLAIN, plain, "{policy:?}");
        session.stop().await;
    }
}

// The add of a magnet for `hashes` in `session`, on its own task, with no
// tracker, DHT or peer to fetch its metadata from: only peers that
// connect to it. Returned once its fetch is registered.
async fn fetching(
    session: &Arc<Session>,
    hashes: crate::core::hash_id::InfoHashes,
    opts: AddTorrentOptions,
) -> tokio::task::JoinHandle<Result<AddTorrentResponse, crate::AddFault>> {
    let magnet = crate::core::magnet::Magnet::of(hashes, None, Vec::new()).to_string();
    let add = tokio::spawn({
        let session = session.clone();
        async move {
            session
                .add_torrent(AddTorrent::from_url(magnet), Some(opts))
                .await
        }
    });
    while session.db.read().fetching_count() == 0 {
        if add.is_finished() {
            let ended = add.await.unwrap().err();
            panic!("the add ended before its fetch began: {ended:?}");
        }
        tokio::task::yield_now().await;
    }
    add
}

// A magnet's add that keeps what it downloads in memory.
fn in_memory() -> AddTorrentOptions {
    use crate::storage::StorageFactory;
    AddTorrentOptions {
        storage_factory: Some(
            crate::tests::embedder_util::MemoryStorageFactory::default().clone_box(),
        ),
        ..Default::default()
    }
}

// Waits until `n` TCP connections to `session` ended their way in as `end`:
// the session counts a refusal once it has closed the connection, so the
// peer may see the close first.
async fn ended_reaches(
    session: &Session,
    end: crate::session_stats::incoming::IncomingEnd,
    n: u64,
) {
    while ended(session, end) < n {
        tokio::task::yield_now().await;
    }
    assert_eq!(ended(session, end), n);
}

// How many TCP connections to `session` ended their way in as `end`.
fn ended(session: &Session, end: crate::session_stats::incoming::IncomingEnd) -> u64 {
    session.stats.incoming.snapshot().ends[crate::session_stats::Transport::Tcp as usize]
        [end as usize]
}

// How many connections peers opened to `session` have ended their way in,
// however they ended.
fn ends(session: &Session) -> u64 {
    session.stats.incoming.snapshot().ends[crate::session_stats::Transport::Tcp as usize]
        .iter()
        .sum()
}

// libtorrent keeps a magnet in the session's torrents from the add
// (`session_impl::add_torrent_impl`), so a peer that connects to it is
// attached (`peer_connection::attach_to_torrent`) and asked for the
// metadata. A downloader with no peer of its own gets the metadata and then
// the content from a seeder that dials it, plain or encrypted, over that one
// connection, which the fetch hands to the torrent.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_dials_a_magnet_being_fetched_supplies_its_metadata_and_content()
-> anyhow::Result<()> {
    use crate::{
        core::torrent_metainfo,
        mse::EncryptionPolicy,
        session_stats::incoming::IncomingEnd,
        storage::StorageFactory,
        tests::embedder_util::{MemoryStorageFactory, TestTorrent, isolated_session_opts},
    };
    use anyhow::Context;

    for encryption in [EncryptionPolicy::Allow, EncryptionPolicy::Require] {
        let t = TestTorrent::new("magnet_dialled", 3 * 16384 + 100, 16384).await?;
        let hashes = torrent_metainfo::torrent_from_bytes(&t.torrent)?.info_hashes;
        let out = TempDir::with_prefix("magnet_dialled_out")?;
        let downloader = Session::new_with_opts(
            out.path().into(),
            SessionOptions {
                encryption,
                ..isolated_session_opts(true)
            },
        )
        .await?;
        let storage = MemoryStorageFactory::default();
        let add = fetching(
            &downloader,
            hashes,
            AddTorrentOptions {
                storage_factory: Some(storage.clone_box()),
                ..Default::default()
            },
        )
        .await;

        let seeder = Session::new_with_opts(
            t.dir.path().into(),
            SessionOptions {
                encryption,
                identity: Some(crate::Identity {
                    peer_id: super::Id20::new([0x5e; 20]),
                    ..Default::default()
                }),
                ..isolated_session_opts(true)
            },
        )
        .await?;
        seeder
            .add_torrent(
                AddTorrent::from_bytes(t.torrent.clone()),
                Some(AddTorrentOptions {
                    output_folder: Some(t.dir.path().to_str().unwrap().to_owned()),
                    overwrite: true,
                    initial_peers: Some(vec![
                        downloader
                            .listen_addr()
                            .context("downloader is not listening")?,
                    ]),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("expected a handle")?
            .wait_until_completed()
            .await?;

        let handle = add.await??.into_handle().context("expected a handle")?;
        // The fetch is released in the step that indexes the torrent.
        {
            let db = downloader.db.read();
            assert_eq!(db.fetching_count(), 0, "{encryption:?}");
            for hash in hashes.ids20() {
                assert!(
                    matches!(db.target_of(hash), Some(super::Target::Torrent(..))),
                    "{encryption:?}"
                );
            }
        }
        handle.wait_until_completed().await?;
        assert!(storage.log.file_contents(0) == t.content, "content differs");
        // The content came over the connection the metadata came over: the
        // downloader took that one and never dialled the seeder.
        assert_eq!(
            ended(&downloader, IncomingEnd::Accepted),
            1,
            "{encryption:?}"
        );
        assert_eq!(ended(&seeder, IncomingEnd::Accepted), 0, "{encryption:?}");
        seeder.stop().await;
        downloader.stop().await;
    }
    Ok(())
}

// Until its metadata says whether the torrent is private, a magnet serves
// a peer that connects to it nothing: its handshake offers no DHT (the
// session has none here), its extended handshake names no metadata size
// and no peer exchange, a metadata request is rejected, and it sends no
// metadata, pieces, PORT or PEX. It asks the peer for the metadata.
#[tokio::test]
async fn an_incoming_peer_is_served_nothing_while_a_magnets_metadata_is_fetched() {
    use crate::{
        buffers::ByteBuf,
        peer_info_reader::tests::metadata,
        peer_protocol::{
            Handshake, Message,
            extended::{
                ExtendedMessage, PeerExtendedMessageIds,
                handshake::ExtendedHandshake,
                ut_metadata::UtMetadata,
                ut_pex::{PexPeerInfo, UtPex},
            },
        },
        read_buf::ReadBuf,
        tests::embedder_util::isolated_session_opts,
    };
    use tokio::io::AsyncWriteExt;

    fn frame(msg: Message<'_>) -> Vec<u8> {
        let mut out = vec![0u8; 1 << 15];
        let len = msg
            .serialize(&mut out, &PeerExtendedMessageIds::my)
            .unwrap();
        out.truncate(len);
        out
    }

    let (info, hashes) = metadata(10);
    let v1 = hashes.v1.unwrap();
    let dir = TempDir::with_prefix("fetch_serves_nothing").unwrap();
    let session = Session::new_with_opts(dir.path().into(), isolated_session_opts(true))
        .await
        .unwrap();
    let add = fetching(&session, hashes, in_memory()).await;

    let (mut read, mut write) = crate::test_support::tcp(session.listen_addr().unwrap())
        .await
        .unwrap();
    let mut handshake = [0u8; 68];
    let len = Handshake::new(v1, super::Id20::new([7; 20])).serialize_unchecked_len(&mut handshake);
    write.write_all(&handshake[..len]).await.unwrap();
    let mut buf = ReadBuf::new();
    let answer = buf
        .read_handshake(&mut read, std::time::Duration::MAX)
        .await
        .unwrap();
    assert_eq!(answer.info_hash, v1);
    assert!(!answer.supports_dht());

    let ours = ExtendedHandshake::<ByteBuf<'static>> {
        metadata_size: Some(u32::try_from(info.len()).unwrap()),
        ..ExtendedHandshake::new()
    };
    write
        .write_all(&frame(Message::Extended(ExtendedMessage::Handshake(ours))))
        .await
        .unwrap();
    write.write_all(&frame(Message::Port(6890))).await.unwrap();
    let pex = UtPex::from_peers(
        std::iter::once(PexPeerInfo {
            flags: 0,
            addr: "127.0.0.9:6881".parse().unwrap(),
        }),
        std::iter::empty(),
    );
    write
        .write_all(&frame(Message::Extended(ExtendedMessage::UtPex(
            pex.as_borrowed(),
        ))))
        .await
        .unwrap();
    write
        .write_all(&frame(Message::Extended(ExtendedMessage::UtMetadata(
            UtMetadata::Request(0),
        ))))
        .await
        .unwrap();

    let (mut extended, mut rejected, mut asked) = (None, false, false);
    let mut served = Vec::new();
    while !(rejected && asked) {
        let msg = buf
            .read_message(
                &mut read,
                std::time::Duration::MAX,
                None,
                &mut crate::read_buf::Unlimited,
            )
            .await
            .unwrap_or_else(|e| panic!("closed: {e:#}; served {served:?}"));
        match msg {
            Message::Extended(ExtendedMessage::Handshake(h)) => {
                extended = Some((h.metadata_size, h.m.ut_pex, h.m.ut_metadata.is_some()));
            }
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Reject(0))) => {
                rejected = true;
            }
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(_))) => {
                asked = true;
            }
            m @ (Message::Bitfield(_)
            | Message::HaveAll
            | Message::Have(_)
            | Message::Piece(_)
            | Message::Port(_)
            | Message::Extended(
                ExtendedMessage::UtPex(_) | ExtendedMessage::UtMetadata(UtMetadata::Data(_)),
            )) => served.push(format!("{m:?}")),
            _ => {}
        }
    }
    assert_eq!(extended, Some((None, None, true)));
    assert!(served.is_empty(), "{served:?}");

    add.abort();
    let _ = add.await;
    session.stop().await;
}

// A hash that names no torrent and no fetch is refused, plain or as the
// key of an encrypted stream; a magnet's hash is answered while its
// metadata is fetched, and refused again once the add is given up.
#[tokio::test]
async fn a_magnets_hash_is_answered_only_while_its_fetch_runs() {
    use crate::{
        peer_info_reader::tests::metadata, session_stats::incoming::IncomingEnd,
        tests::embedder_util::isolated_session_opts,
    };

    let (_, hashes) = metadata(10);
    let v1 = hashes.v1.unwrap();
    let dir = TempDir::with_prefix("fetch_answers").unwrap();
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            encryption: crate::mse::EncryptionPolicy::Allow,
            ..isolated_session_opts(true)
        },
    )
    .await
    .unwrap();

    assert!(greet(&session, v1).await.is_empty());
    assert!(greet_encrypted(&session, v1, v1).await.is_empty());
    ended_reaches(&session, IncomingEnd::UnknownTorrent, 1).await;
    ended_reaches(&session, IncomingEnd::Encryption, 1).await;

    let add = fetching(&session, hashes, in_memory()).await;
    assert_eq!(answered_hash(&greet(&session, v1).await), Some(v1));
    assert_eq!(
        answered_hash(&greet_encrypted(&session, v1, v1).await),
        Some(v1)
    );

    add.abort();
    assert!(add.await.is_err_and(|e| e.is_cancelled()));
    assert_eq!(session.db.read().fetching_count(), 0);
    assert!(greet(&session, v1).await.is_empty());
    assert!(greet_encrypted(&session, v1, v1).await.is_empty());
    ended_reaches(&session, IncomingEnd::UnknownTorrent, 2).await;
    ended_reaches(&session, IncomingEnd::Encryption, 2).await;

    session.stop().await;
}

// A connection to a magnet being fetched takes its place under the
// session's cap like any other: past the cap and its slack it is closed.
#[tokio::test]
async fn a_connection_to_a_magnet_being_fetched_past_the_session_cap_is_closed() {
    use crate::{
        peer_info_reader::tests::metadata, session_stats::incoming::IncomingEnd,
        tests::embedder_util::isolated_session_opts,
    };

    let (_, hashes) = metadata(10);
    let v1 = hashes.v1.unwrap();
    let dir = TempDir::with_prefix("fetch_session_cap").unwrap();
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            connections_limit: 1,
            connections_slack: 0,
            ..isolated_session_opts(true)
        },
    )
    .await
    .unwrap();
    let add = fetching(&session, hashes, in_memory()).await;

    let held = session.connection_slots.try_open().unwrap();
    assert!(greet(&session, v1).await.is_empty());
    assert_eq!(ended(&session, IncomingEnd::SessionLimit), 1);
    drop(held);
    assert_eq!(answered_hash(&greet(&session, v1).await), Some(v1));

    add.abort();
    let _ = add.await;
    session.stop().await;
}

// A fetch takes one connection per address (`peer_list::add_peer`), and
// as many as it dials (`MAX_METADATA_CONNECTIONS`). A second from one
// address is turned away and gives its place under the session's cap back;
// one past the limit takes the place of the connection longest without an
// extended handshake (`MetadataFetch::make_room`), so the fetch still holds
// as many as it dials.
#[tokio::test(start_paused = true)]
async fn a_fetch_takes_one_incoming_connection_per_address_up_to_its_limit() {
    use crate::{
        peer_info_reader::tests::metadata, session_stats::incoming::IncomingEnd,
        tests::embedder_util::isolated_session_opts,
    };

    let (_, hashes) = metadata(10);
    let v1 = hashes.v1.unwrap();
    let dir = TempDir::with_prefix("fetch_limit").unwrap();
    let session = Session::new_with_opts(dir.path().into(), isolated_session_opts(true))
        .await
        .unwrap();
    let add = fetching(&session, hashes, in_memory()).await;
    let Some(super::Target::Fetching(magnet)) = session.db.read().target_of(v1) else {
        panic!("the fetch is not registered");
    };

    let mut ends = Vec::new();
    let mut handed = 0u64;
    let mut hand = |n: usize| {
        let (checked, theirs) = incoming(&format!("10.0.{}.{}:6881", n / 200, n % 200), v1);
        let slot = session.connection_slots.try_accept().unwrap();
        session.hand_to_fetch(&magnet, checked, slot, None);
        ends.push(theirs);
        handed += 1;
        handed
    };
    let taken = |session: &Session| {
        [
            IncomingEnd::Accepted,
            IncomingEnd::AlreadyConnected,
            IncomingEnd::TorrentLimit,
        ]
        .map(|end| ended(session, end))
    };
    async fn counted(session: &Session, n: u64, taken: impl Fn(&Session) -> [u64; 3]) {
        while taken(session).iter().sum::<u64>() < n {
            tokio::task::yield_now().await;
        }
    }

    // A second connection from one address is turned away.
    for n in [0, 0] {
        let handed = hand(n);
        counted(&session, handed, taken).await;
    }
    assert_eq!(taken(&session), [1, 1, 0]);

    for n in 1..128 {
        let handed = hand(n);
        counted(&session, handed, taken).await;
    }
    assert_eq!(taken(&session), [128, 1, 0]);
    let handed = hand(128);
    counted(&session, handed, taken).await;
    assert_eq!(taken(&session), [129, 1, 0]);
    while session.connection_slots.in_use() > 128 {
        tokio::task::yield_now().await;
    }
    assert_eq!(session.connection_slots.in_use(), 128);

    add.abort();
    let _ = add.await;
    session.stop().await;
}

// The listener hands a fetch as many connections as its queue holds; one
// more, or one for a fetch that has ended, is closed.
#[tokio::test]
async fn a_fetch_with_its_queue_full_or_ended_refuses_the_next_connection() {
    use crate::{
        peer_info_reader::tests::metadata, session_stats::incoming::IncomingEnd,
        tests::embedder_util::isolated_session_opts,
    };

    let (_, hashes) = metadata(10);
    let v1 = hashes.v1.unwrap();
    let dir = TempDir::with_prefix("fetch_queue").unwrap();
    let session = Session::new_with_opts(dir.path().into(), isolated_session_opts(false))
        .await
        .unwrap();
    let (tx, rx) = tokio::sync::mpsc::channel(super::FETCH_INCOMING_QUEUE);
    let magnet = super::FetchingMagnet {
        networks: super::Networks::PUBLIC,
        peer_id: super::Id20::new([1; 20]),
        peer_opts: Default::default(),
        incoming: tx,
        end: Default::default(),
    };
    let mut ends = Vec::new();
    let mut hand = |n: usize| {
        let (checked, theirs) = incoming(&format!("10.0.0.{}:6881", n + 1), v1);
        let slot = session.connection_slots.try_accept().unwrap();
        session.hand_to_fetch(&magnet, checked, slot, None);
        ends.push(theirs);
    };

    for n in 0..=super::FETCH_INCOMING_QUEUE {
        hand(n);
    }
    assert_eq!(ended(&session, IncomingEnd::TorrentLimit), 1);
    assert_eq!(
        session.connection_slots.in_use(),
        super::FETCH_INCOMING_QUEUE
    );

    drop(rx);
    assert_eq!(session.connection_slots.in_use(), 0);
    hand(super::FETCH_INCOMING_QUEUE + 1);
    assert_eq!(ended(&session, IncomingEnd::NotLive), 1);
    assert_eq!(session.connection_slots.in_use(), 0);

    session.stop().await;
}

// Today's behaviour of a hybrid's add whose metadata is known (a .torrent)
// against a magnet of it that named one hash. The known add claims both
// hashes, so whichever claims second, the magnet or the known add, is
// refused at its claim, and no magnet grows into the known add's claim.
// A known claim that held only the hash the magnet did not name ends the
// magnet as it grows, whichever hash the magnet named, and the known claim
// is told the hashes of the add it ended.
#[tokio::test]
async fn a_hybrids_known_add_and_its_magnet_today() {
    use super::{Grown, Registered};
    use crate::{
        core::{
            hash_id::InfoHashes,
            v2_test_torrent::{TestTorrent, payload},
        },
        tests::embedder_util::isolated_session_opts,
    };

    let mut torrent = TestTorrent::new(vec![("a", payload(40000, 1))], 16384);
    torrent.hybrid = true;
    let bytes = torrent.torrent_bytes();
    let both = crate::core::torrent_metainfo::torrent_from_bytes(&bytes)
        .unwrap()
        .info_hashes;
    let v1_only = InfoHashes {
        v1: both.v1,
        v2: None,
    };
    let v2_only = InfoHashes {
        v1: None,
        v2: both.v2,
    };
    let dir = TempDir::with_prefix("known_and_magnet").unwrap();
    let session = Session::new_with_opts(dir.path().into(), isolated_session_opts(false))
        .await
        .unwrap();
    let magnet = || {
        let (incoming, _) = tokio::sync::mpsc::channel(1);
        Some(Arc::new(super::FetchingMagnet {
            networks: super::Networks::PUBLIC,
            peer_id: super::Id20::new([1; 20]),
            peer_opts: Default::default(),
            incoming,
            end: Default::default(),
        }))
    };
    let fetch = |registered: Registered| match registered {
        Registered::Fetch(key) => key,
        _ => panic!("not claimed"),
    };

    for (named, other) in [(v1_only, v2_only), (v2_only, v1_only)] {
        // The known add first: the magnet is refused at its claim.
        let mut db = session.db.write();
        let known = fetch(db.claim(both, None, None));
        assert!(matches!(db.claim(named, None, magnet()), Registered::Taken));
        db.release_fetch(known);

        // The magnet first: the known add is refused at its claim.
        let fetching = fetch(db.claim(named, None, magnet()));
        assert!(matches!(db.claim(both, None, None), Registered::Taken));
        db.release_fetch(fetching);

        // A known claim of the other hash alone: the magnet ends as it
        // grows, whichever hash it named.
        let known = fetch(db.claim(other, None, None));
        let fetching = fetch(db.claim(named, None, magnet()));
        assert!(matches!(
            db.grow_claim(fetching, named, both),
            Grown::Ended(super::AddEnded::Duplicate)
        ));
        assert!(!db.fetching.contains_key(&fetching));
        assert_eq!(db.ended_for(known), Some(named));
        db.release_fetch(known);
        assert!(db.fetching.is_empty());
    }

    // The v1 magnet's claim grown onto both hashes: the v2 magnet is told
    // once it is over, which the drop of the add's registration ends.
    let key = {
        let mut db = session.db.write();
        let key = fetch(db.claim(v1_only, None, magnet()));
        assert!(matches!(db.grow_claim(key, v1_only, both), Grown::Claimed));
        key
    };
    let registration = super::FetchRegistration {
        session: Arc::downgrade(&session),
        key: Some(key),
    };
    let held = session.db.write().claim(v2_only, None, magnet());
    let Registered::Held(over) = held else {
        panic!("the v2 magnet does not wait");
    };
    // One naming both hashes names a hash the v1 magnet named.
    let named_both = session.db.write().claim(both, None, magnet());
    assert!(matches!(named_both, Registered::Taken));
    assert!(!over.is_cancelled());
    drop(registration);
    assert!(over.is_cancelled());
    {
        let mut db = session.db.write();
        let key = fetch(db.claim(v2_only, None, magnet()));
        // The v2 magnet's claim grown onto both: the v1 magnet ends at once.
        assert!(matches!(db.grow_claim(key, v2_only, both), Grown::Claimed));
        assert!(matches!(
            db.claim(v1_only, None, magnet()),
            Registered::Ended(super::AddEnded::Duplicate)
        ));
        db.release_fetch(key);
    }
    session.stop().await;
}

/// A session that dials through `dials` with encryption off, so a
/// [`MockPeer`](crate::peer_info_reader::tests::MockPeer) greets in plain.
async fn dialling(
    dir: &TempDir,
) -> (
    Arc<Session>,
    tokio::sync::mpsc::UnboundedReceiver<(std::net::SocketAddr, tokio::io::DuplexStream)>,
) {
    use crate::peer_info_reader::tests::Dialed;
    let (tx, dials) = tokio::sync::mpsc::unbounded_channel();
    (dialling_through(dir, Arc::new(Dialed(tx))).await, dials)
}

/// A session that dials through `factory` with encryption off.
async fn dialling_through(
    dir: &TempDir,
    factory: Arc<dyn crate::network::SocketFactory>,
) -> Arc<Session> {
    use crate::{mse::EncryptionPolicy, tests::embedder_util::isolated_session_opts};
    Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            socket_factory: factory,
            encryption: EncryptionPolicy::Disabled,
            connect: Some(super::ConnectionOptions {
                enable_tcp: true,
                enable_utp: None,
                utp_on_demand: false,
                peer_opts: None,
            }),
            ..isolated_session_opts(false)
        },
    )
    .await
    .unwrap()
}

fn is_extended_handshake(msg: &str) -> bool {
    msg.starts_with("Extended(Handshake(")
}

// The debug text of field `name` in `msg`, an extended handshake's debug
// text: up to the next comma or closing brace.
fn extended_field<'a>(msg: &'a str, name: &str) -> &'a str {
    let key = format!(" {name}: ");
    let at = msg
        .find(&key)
        .unwrap_or_else(|| panic!("no {name} in {msg}"))
        + key.len();
    let rest = &msg[at..];
    rest[..rest.find([',', '}']).unwrap_or(rest.len())].trim()
}

// Before the metadata a fetch tells a peer nothing of what it has or wants:
// no unchoke, interested, bitfield, have, PEX or PORT, only its extended
// handshake and its requests. At the metadata the connection carries on
// under the torrent, with no second BitTorrent handshake: the torrent sends
// its real extended handshake and then what it has (libtorrent
// `bt_peer_connection::on_metadata`), and knows what the peer said during
// the fetch, its bitfield and unchoke, so it asks the peer for a block over
// the same connection. Each byte and message the peer sent is counted once.
#[tokio::test(start_paused = true)]
async fn a_fetch_connection_carries_on_under_the_torrent_with_what_the_peer_said() {
    use crate::{
        buffers::ByteBuf,
        peer_info_reader::tests::{MockPeer, metadata},
        peer_protocol::Message,
        session_stats::swarm::{ByteKind, Direction, MessageKind, Transport},
    };

    let (info, hashes) = metadata(10);
    let dir = TempDir::with_prefix("fetch_carries_on").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let add = session.add_torrent(
        AddTorrent::from_url(format!(
            "magnet:?xt=urn:btih:{}",
            hashes.v1.unwrap().as_string()
        )),
        Some(AddTorrentOptions {
            initial_peers: Some(vec!["127.0.0.1:6881".parse().unwrap()]),
            ..in_memory()
        }),
    );
    let peer = async {
        let (_, stream) = dials.recv().await.unwrap();
        let mut peer = MockPeer::greet(stream, hashes).await;
        peer.send(Message::Bitfield(ByteBuf(&[0x80]))).await;
        peer.send(Message::Unchoke).await;
        peer.send_extended_handshake(u32::try_from(info.len()).unwrap())
            .await;
        let (fetching, piece) = peer.read_until_metadata_request().await;
        peer.send_piece(&info, piece.unwrap()).await;
        let (after, request) = peer.read_until_block_request().await;
        assert!(request.is_some(), "{after:?}");
        (peer, fetching, after)
    };
    let (added, (peer, fetching, after)) = tokio::join!(add, peer);
    added.unwrap();

    // What the fetch sent ends at the torrent's extended handshake.
    let live = after.iter().position(|msg| is_extended_handshake(msg));
    let (fetch_rest, live) = after.split_at(live.expect("no extended handshake after"));
    for msg in fetching.iter().chain(fetch_rest) {
        assert!(
            is_extended_handshake(msg) || msg.starts_with("Extended(UtMetadata(Request"),
            "{msg} before the metadata: {fetching:?} {fetch_rest:?}"
        );
    }
    assert_eq!(
        fetching
            .iter()
            .filter(|msg| is_extended_handshake(msg))
            .count(),
        1,
        "{fetching:?}"
    );
    assert!(live[0].contains("metadata_size: Some("), "{live:?}");
    // A public torrent's handshake keeps ut_metadata at the fetch's id and
    // adds ut_pex, which the fetch did not offer; it names the client as the
    // fetch's did.
    let fetch = fetching
        .iter()
        .find(|msg| is_extended_handshake(msg))
        .unwrap();
    let ut_metadata = format!("Some({})", crate::peer_protocol::MY_EXTENDED_UT_METADATA);
    let ut_pex = format!("Some({})", crate::peer_protocol::MY_EXTENDED_UT_PEX);
    assert_eq!(extended_field(fetch, "ut_metadata"), ut_metadata, "{fetch}");
    assert_eq!(extended_field(fetch, "ut_pex"), "None", "{fetch}");
    assert_eq!(
        extended_field(&live[0], "ut_metadata"),
        ut_metadata,
        "{live:?}"
    );
    assert_eq!(extended_field(&live[0], "ut_pex"), ut_pex, "{live:?}");
    assert_eq!(extended_field(&live[0], "v"), extended_field(fetch, "v"));
    assert!(
        live[1] == "HaveNone" || live[1].starts_with("Bitfield"),
        "{live:?}"
    );
    assert!(live.iter().any(|msg| msg == "Interested"), "{live:?}");
    // No second connection was dialled.
    assert!(dials.try_recv().is_err());

    let sent = peer.sent as u64;
    drop(peer);
    let counted = || session.stats.swarm.snapshot();
    while counted().closes.as_flattened().iter().sum::<u64>() == 0 {
        tokio::task::yield_now().await;
    }
    let counted = counted();
    let received: u64 = Transport::ALL
        .iter()
        .map(|t| {
            let bytes = &counted.bytes[*t as usize][Direction::In as usize];
            bytes[ByteKind::Protocol as usize] + bytes[ByteKind::Payload as usize]
        })
        .sum();
    assert_eq!(received, sent);
    let messages = &counted.messages[Direction::In as usize];
    assert_eq!(messages[MessageKind::Bitfield as usize], 1);
    assert_eq!(messages[MessageKind::Unchoke as usize], 1);
    session.stop().await;
}

// A private torrent's metadata. The bytes and its hashes.
fn private_metadata() -> (bytes::Bytes, crate::core::hash_id::InfoHashes) {
    use crate::core::hash_id::{Id20, InfoHashes};
    use crate::sha1w::{ISha1, Sha1};
    let mut info = b"d6:lengthi1e4:name1:a12:piece lengthi16384e6:pieces20:".to_vec();
    info.extend_from_slice(&[0; 20]);
    info.extend_from_slice(b"7:privatei1ee");
    let mut sha1 = Sha1::new();
    sha1.update(&info);
    let hashes = InfoHashes {
        v1: Some(Id20::new(sha1.finish())),
        v2: None,
    };
    (bytes::Bytes::from(info), hashes)
}

// At the metadata of a private torrent the connections to the peers its
// trackers or the operator named, and those the peers opened, carry on
// under the torrent; one to a peer only found elsewhere (a save's DHT,
// PEX or local discovery peer) is closed. The torrent serves its metadata
// to no peer, before or after.
#[tokio::test(start_paused = true)]
async fn a_private_torrent_keeps_only_named_and_incoming_fetch_connections() {
    use crate::{
        buffers::ByteBuf,
        peer_info_reader::tests::MockPeer,
        peer_protocol::{
            MY_EXTENDED_UT_METADATA, Message,
            extended::{ExtendedMessage, handshake::ExtendedHandshake, ut_metadata::UtMetadata},
        },
    };

    let (info, hashes) = private_metadata();
    let v1 = hashes.v1.unwrap();
    let named: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
    let found: std::net::SocketAddr = "127.0.0.2:6881".parse().unwrap();
    let dir = TempDir::with_prefix("private_hand_over").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let add = fetching(
        &session,
        hashes,
        AddTorrentOptions {
            initial_peers: Some(vec![named, found]),
            found_peers: vec![found],
            ..in_memory()
        },
    )
    .await;
    let Some(super::Target::Fetching(magnet)) = session.db.read().target_of(v1) else {
        panic!("the fetch is not registered");
    };
    let (checked, theirs) = incoming("10.0.0.1:6881", v1);
    let slot = session.connection_slots.try_accept().unwrap();
    session.hand_to_fetch(&magnet, checked, slot, None);
    // Only the named peer gives the metadata: the others speak no
    // ut_metadata.
    let no_ut_metadata = || {
        let mut handshake = ExtendedHandshake::new();
        handshake.m.ut_metadata = None;
        Message::Extended(ExtendedMessage::Handshake(handshake))
    };
    let mut opened = MockPeer::answered(theirs).await;
    opened.send(Message::HaveAll).await;
    opened.send(Message::Unchoke).await;
    opened.send(no_ut_metadata()).await;

    let mut peers = std::collections::HashMap::new();
    for _ in 0..2 {
        let (addr, stream) = dials.recv().await.unwrap();
        let mut peer = MockPeer::greet_as(stream, hashes, peer_id_of(addr)).await;
        peer.send(Message::Bitfield(ByteBuf(&[0x80]))).await;
        peer.send(Message::Unchoke).await;
        if addr == named {
            peer.send_extended_handshake(u32::try_from(info.len()).unwrap())
                .await;
            // It asks for the metadata and is refused.
            peer.send(Message::Extended(ExtendedMessage::UtMetadata(
                UtMetadata::Request(0),
            )))
            .await;
        } else {
            peer.send(no_ut_metadata()).await;
        }
        peers.insert(addr, peer);
    }
    let mut named_peer = peers.remove(&named).unwrap();
    let mut found_peer = peers.remove(&found).unwrap();
    let (before, piece) = named_peer.read_until_metadata_request().await;
    named_peer.send_piece(&info, piece.unwrap()).await;

    // The torrent knows what each kept peer has: it is interested in both.
    let interested = |msg: &Message| matches!(msg, Message::Interested);
    let (after, came) = named_peer.read_until(interested).await;
    assert!(came, "{after:?}");
    let (opened_after, came) = opened.read_until(interested).await;
    assert!(came, "{opened_after:?}");
    let (found_after, came) = found_peer.read_until(interested).await;
    assert!(!came, "{found_after:?}");
    assert!(
        !found_after
            .iter()
            .skip(1)
            .any(|msg| is_extended_handshake(msg)),
        "{found_after:?}"
    );

    for msg in before.iter().chain(&after).chain(&opened_after) {
        assert!(
            !msg.starts_with("Extended(UtMetadata(Data"),
            "metadata served: {msg}"
        );
    }
    assert!(
        before
            .iter()
            .any(|msg| msg.starts_with("Extended(UtMetadata(Reject(0")),
        "{before:?}"
    );
    let handle = add.await.unwrap().unwrap().into_handle().unwrap();

    // A peer that connects once the metadata is in.
    let (checked, theirs) = incoming("10.0.0.2:6881", v1);
    let slot = session.connection_slots.try_accept().unwrap();
    let added = handle
        .live()
        .unwrap()
        .add_incoming_peer(checked, slot, None)
        .unwrap();
    assert!(matches!(
        added,
        crate::torrent_state::AddIncomingPeerResult::Added
    ));
    let mut later = MockPeer::answered(theirs).await;
    later
        .send(Message::Extended(ExtendedMessage::Handshake(
            ExtendedHandshake::new(),
        )))
        .await;

    // Each asks for a piece of the metadata, then for a block of a piece
    // the torrent lacks: the block's Reject comes, and no metadata before
    // it, as the two are answered in order (libtorrent
    // `create_ut_metadata_plugin` adds no ut_metadata to a private torrent
    // with its metadata, so the request is an unknown extended message).
    let block = crate::peer_protocol::Request {
        index: 0,
        begin: 0,
        length: 16384,
    };
    let rejected = |msg: &Message| matches!(msg, Message::Reject(_));
    let mut answered = Vec::new();
    for (n, peer) in [&mut named_peer, &mut opened, &mut later]
        .into_iter()
        .enumerate()
    {
        peer.send(Message::Extended(ExtendedMessage::UtMetadata(
            UtMetadata::Request(0),
        )))
        .await;
        peer.send(Message::Request(block)).await;
        let (sent, came) = peer.read_until(rejected).await;
        assert!(came, "{n}: {sent:?}");
        answered.push(sent);
    }
    for msg in answered.iter().flatten() {
        assert!(!msg.starts_with("Extended(UtMetadata("), "{msg}");
    }

    // The private torrent's extended handshake names no metadata size and
    // no ut_pex (libtorrent `create_ut_metadata_plugin` and
    // `create_ut_pex_plugin` add neither to a private torrent). On a
    // connection the fetch handed over, whose handshake offered ut_metadata,
    // it withdraws it with id 0, as BEP 10 takes a later handshake to add
    // to the one before; a new connection names none.
    let fetch_handshakes = [
        before
            .iter()
            .find(|msg| is_extended_handshake(msg))
            .unwrap(),
        opened_after
            .iter()
            .find(|msg| is_extended_handshake(msg))
            .unwrap(),
    ];
    for fetch in fetch_handshakes {
        assert_eq!(
            extended_field(fetch, "ut_metadata"),
            format!("Some({MY_EXTENDED_UT_METADATA})"),
            "{fetch}"
        );
    }
    for (sent, ut_metadata) in [
        (&after, "Some(0)"),
        (&opened_after, "Some(0)"),
        (&answered[2], "None"),
    ] {
        let live = sent.iter().rev().find(|msg| is_extended_handshake(msg));
        let live = live.unwrap();
        assert_eq!(extended_field(live, "ut_metadata"), ut_metadata, "{live}");
        for absent in ["metadata_size", "ut_pex"] {
            assert_eq!(extended_field(live, absent), "None", "{absent}: {live}");
        }
        // Every handshake names the client as the fetch's did.
        for fetch in fetch_handshakes {
            assert_eq!(extended_field(live, "v"), extended_field(fetch, "v"));
        }
    }
    // The torrent greets a new peer with the peer id the fetch greeted its
    // peers with.
    assert_eq!(later.our_peer_id, named_peer.our_peer_id);
    assert_eq!(later.our_peer_id, found_peer.our_peer_id);
    drop(handle);
    session.stop().await;
}

// A peer that tells the fetch more of what it has than the record holds
// (`FRAME_RECORD_LIMIT`) is not handed over: its connection is closed at the
// metadata, and the torrent dials it again.
#[tokio::test(start_paused = true)]
async fn a_fetch_connection_past_its_frame_record_is_closed_and_its_peer_dialled_again() {
    use crate::{
        peer_info_reader::tests::{MockPeer, metadata},
        peer_protocol::{Message, extended::PeerExtendedMessageIds},
        read_buf::FRAME_RECORD_LIMIT,
    };

    let (info, hashes) = metadata(10);
    let dir = TempDir::with_prefix("fetch_record_full").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let addr: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
    let add = session.add_torrent(
        AddTorrent::from_url(format!(
            "magnet:?xt=urn:btih:{}",
            hashes.v1.unwrap().as_string()
        )),
        Some(AddTorrentOptions {
            initial_peers: Some(vec![addr]),
            ..in_memory()
        }),
    );
    let peer = async {
        let (_, stream) = dials.recv().await.unwrap();
        let mut peer = MockPeer::greet(stream, hashes).await;
        let mut have = [0u8; 9];
        Message::Have(0)
            .serialize(&mut have, &PeerExtendedMessageIds::my)
            .unwrap();
        peer.write_raw(&have.repeat(FRAME_RECORD_LIMIT / 9 + 1))
            .await;
        peer.send_extended_handshake(u32::try_from(info.len()).unwrap())
            .await;
        let piece = peer.next_request().await.unwrap();
        peer.send_piece(&info, piece).await;
        // Closed: nothing more comes.
        assert!(peer.next_request().await.is_none());
        let (again, _stream) = dials.recv().await.unwrap();
        again
    };
    let (added, again) = tokio::join!(add, peer);
    added.unwrap();
    assert_eq!(again, addr);
    session.stop().await;
}

// A stream to the session whose bytes from the session are counted as the
// session's end gives them up: the peer's end, and the count once the
// session has closed its end.
fn metered_stream(
    stream: tokio::io::DuplexStream,
) -> (tokio::io::DuplexStream, tokio::task::JoinHandle<u64>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (ours, theirs) = tokio::io::duplex(1 << 16);
    let (mut from_session, mut to_session) = tokio::io::split(stream);
    let (mut from_peer, mut to_peer) = tokio::io::split(ours);
    let given_up = tokio::spawn(async move {
        let mut buf = vec![0; 1 << 16];
        let mut given_up = 0;
        while let Ok(n @ 1..) = from_session.read(&mut buf).await {
            given_up += n as u64;
            // Once the peer has gone the rest is read and dropped.
            let _ = to_peer.write_all(&buf[..n]).await;
        }
        given_up
    });
    tokio::spawn(async move {
        let _ = tokio::io::copy(&mut from_peer, &mut to_session).await;
        let _ = to_session.shutdown().await;
    });
    (theirs, given_up)
}

// What the session counted as sent, protocol and payload, on every
// transport.
fn counted_sent(session: &Session) -> u64 {
    use crate::session_stats::swarm::{ByteKind, Direction, Transport};
    let counted = session.stats.swarm.snapshot();
    Transport::ALL
        .iter()
        .map(|t| {
            let bytes = &counted.bytes[*t as usize][Direction::Out as usize];
            bytes[ByteKind::Protocol as usize] + bytes[ByteKind::Payload as usize]
        })
        .sum()
}

// Holds every turn of the session's checks, so a torrent's check waits.
async fn holding_checks(session: &Session) -> tokio::sync::OwnedSemaphorePermit {
    let checks = session.concurrent_initialize_semaphore.clone();
    let all = u32::try_from(checks.available_permits()).unwrap();
    checks.acquire_many_owned(all).await.unwrap()
}

// A connection the fetch kept is kept alive while the torrent checks its
// files, on the live schedule (libtorrent `peer_connection::keep_alive`, at
// half the peer timeout, from `second_tick`), and once the files are checked
// the same connection carries the torrent's extended handshake and what it
// has (libtorrent `torrent::files_checked`). Each keepalive is counted once.
#[tokio::test(start_paused = true)]
async fn a_kept_fetch_connection_is_kept_alive_while_its_torrent_checks() {
    use crate::{
        peer_connection::PeerConnectionOptions,
        peer_info_reader::tests::{MockPeer, metadata},
        peer_protocol::Message,
        session_stats::swarm::{Direction, MessageKind},
    };

    let (info, hashes) = metadata(10);
    let dir = TempDir::with_prefix("kept_alive_while_checking").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let held = holding_checks(&session).await;
    let add = session.add_torrent(
        AddTorrent::from_url(format!(
            "magnet:?xt=urn:btih:{}",
            hashes.v1.unwrap().as_string()
        )),
        Some(AddTorrentOptions {
            initial_peers: Some(vec!["127.0.0.1:6881".parse().unwrap()]),
            ..in_memory()
        }),
    );
    let peer = async {
        let (_, stream) = dials.recv().await.unwrap();
        let (stream, pump) = metered_stream(stream);
        let mut peer = MockPeer::greet(stream, hashes).await;
        peer.send_extended_handshake(u32::try_from(info.len()).unwrap())
            .await;
        let (_, piece) = peer.read_until_metadata_request().await;
        peer.send_piece(&info, piece.unwrap()).await;
        (peer, pump)
    };
    let (added, (mut peer, pump)) = tokio::join!(add, peer);
    let handle = added.unwrap().into_handle().unwrap();
    assert!(handle.shared.fetch_connections.is_keeping());

    let interval = PeerConnectionOptions::default()
        .keep_alive_interval_over(crate::stream_connect::ConnectionKind::Tcp);
    let keepalive = |msg: &Message| matches!(msg, Message::KeepAlive);
    let mut at = Vec::new();
    for _ in 0..3 {
        let (sent, came) = peer.read_until(keepalive).await;
        assert!(came, "{sent:?}");
        assert_eq!(sent, ["KeepAlive"]);
        at.push(tokio::time::Instant::now());
    }
    assert_eq!(at[1] - at[0], interval);
    assert_eq!(at[2] - at[1], interval);
    assert!(handle.live().is_none());

    // The check ends: the same connection carries on under the torrent.
    drop(held);
    let (live, came) = peer
        .read_until(|msg| matches!(msg, Message::Extended(_)))
        .await;
    assert!(came, "{live:?}");
    assert!(is_extended_handshake(live.last().unwrap()), "{live:?}");
    assert!(
        live[..live.len() - 1].iter().all(|msg| msg == "KeepAlive"),
        "{live:?}"
    );
    let (after, _) = peer
        .read_until(|msg| matches!(msg, Message::HaveNone | Message::Bitfield(_)))
        .await;
    assert!(
        after
            .last()
            .is_some_and(|msg| msg == "HaveNone" || msg.starts_with("Bitfield")),
        "{after:?}"
    );
    assert!(!handle.shared.fetch_connections.is_keeping());
    let keepalives = at.len() as u64 + live.len() as u64 - 1;

    // Every byte the session sent is counted once, the keepalives written
    // while the torrent checked among them.
    drop(peer);
    while session
        .stats
        .swarm
        .snapshot()
        .closes
        .as_flattened()
        .iter()
        .sum::<u64>()
        == 0
    {
        tokio::task::yield_now().await;
    }
    let reached = pump.await.unwrap();
    assert_eq!(counted_sent(&session), reached);
    let messages = &session.stats.swarm.snapshot().messages[Direction::Out as usize];
    assert_eq!(messages[MessageKind::KeepAlive as usize], keepalives);
    drop(handle);
    session.stop().await;
}

// A kept connection whose peer has gone is closed as its read ends, and
// the others are kept alive as before. Its peer is still the torrent's,
// with no failure counted, and is dialled again once the torrent goes live.
#[tokio::test(start_paused = true)]
async fn a_kept_connection_whose_peer_left_is_dropped_and_dialled_again_live() {
    use crate::{
        buffers::ByteBuf,
        peer_info_reader::tests::{MockPeer, metadata},
        peer_protocol::{
            Message,
            extended::{ExtendedMessage, handshake::ExtendedHandshake},
        },
    };

    let (info, hashes) = metadata(10);
    let named: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
    let other: std::net::SocketAddr = "127.0.0.2:6881".parse().unwrap();
    let dir = TempDir::with_prefix("kept_peer_left").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let held = holding_checks(&session).await;
    let add = fetching(
        &session,
        hashes,
        AddTorrentOptions {
            initial_peers: Some(vec![named, other]),
            ..in_memory()
        },
    )
    .await;
    let mut peers = std::collections::HashMap::new();
    for _ in 0..2 {
        let (addr, stream) = dials.recv().await.unwrap();
        let mut peer = MockPeer::greet_as(stream, hashes, peer_id_of(addr)).await;
        peer.send(Message::Bitfield(ByteBuf(&[0x80]))).await;
        if addr == named {
            peer.send_extended_handshake(u32::try_from(info.len()).unwrap())
                .await;
        } else {
            // It speaks no ut_metadata, and is kept all the same.
            let mut handshake = ExtendedHandshake::new();
            handshake.m.ut_metadata = None;
            peer.send(Message::Extended(ExtendedMessage::Handshake(handshake)))
                .await;
        }
        peers.insert(addr, peer);
    }
    let mut named_peer = peers.remove(&named).unwrap();
    let mut other_peer = peers.remove(&other).unwrap();
    let (_, piece) = named_peer.read_until_metadata_request().await;
    named_peer.send_piece(&info, piece.unwrap()).await;
    let handle = add.await.unwrap().unwrap().into_handle().unwrap();

    let keepalive = |msg: &Message| matches!(msg, Message::KeepAlive);
    for peer in [&mut named_peer, &mut other_peer] {
        let (sent, came) = peer.read_until(keepalive).await;
        assert!(came, "{sent:?}");
    }
    let closed = || {
        session
            .stats
            .swarm
            .snapshot()
            .closes
            .as_flattened()
            .iter()
            .sum::<u64>()
    };
    let closed_before = closed();
    drop(other_peer);
    // The one that left is closed, and the next keepalive reaches the peer
    // still there.
    let (sent, came) = named_peer.read_until(keepalive).await;
    assert!(came, "{sent:?}");
    while closed() == closed_before {
        tokio::task::yield_now().await;
    }
    let (sent, came) = named_peer.read_until(keepalive).await;
    assert!(came, "{sent:?}");
    assert!(dials.try_recv().is_err());

    drop(held);
    let (live, came) = named_peer
        .read_until(|msg| matches!(msg, Message::Extended(_)))
        .await;
    assert!(
        came && is_extended_handshake(live.last().unwrap()),
        "{live:?}"
    );
    let (again, _stream) = dials.recv().await.unwrap();
    assert_eq!(again, other);
    let failcount = handle
        .live()
        .unwrap()
        .peer_states()
        .with_peer(other.into(), |peer| peer.failcount());
    assert_eq!(failcount, Some(0));
    drop(handle);
    session.stop().await;
}

// A torrent whose check ends before the first keepalive is due writes none:
// its connection carries the torrent's extended handshake next, and nothing
// keeps the connections once the torrent is live. A fetch that kept no
// connection runs no task to keep them.
#[tokio::test(start_paused = true)]
async fn no_keepalive_is_written_when_the_check_ends_before_one_is_due() {
    use crate::{
        peer_connection::PeerConnectionOptions,
        peer_info_reader::{
            KeptWhileChecking,
            tests::{MockPeer, metadata},
        },
        peer_protocol::Message,
    };

    assert!(
        !KeptWhileChecking::keeping(Vec::new(), &PeerConnectionOptions::default()).is_keeping()
    );

    let (info, hashes) = metadata(10);
    let dir = TempDir::with_prefix("check_before_keepalive").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let add = session.add_torrent(
        AddTorrent::from_url(format!(
            "magnet:?xt=urn:btih:{}",
            hashes.v1.unwrap().as_string()
        )),
        Some(AddTorrentOptions {
            initial_peers: Some(vec!["127.0.0.1:6881".parse().unwrap()]),
            // Due long after anything else of the torrent's.
            peer_opts: Some(PeerConnectionOptions {
                keep_alive_interval: Some(std::time::Duration::from_secs(24 * 3600)),
                ..Default::default()
            }),
            ..in_memory()
        }),
    );
    let peer = async {
        let (_, stream) = dials.recv().await.unwrap();
        let mut peer = MockPeer::greet(stream, hashes).await;
        peer.send_extended_handshake(u32::try_from(info.len()).unwrap())
            .await;
        let (_, piece) = peer.read_until_metadata_request().await;
        peer.send_piece(&info, piece.unwrap()).await;
        peer
    };
    let (added, mut peer) = tokio::join!(add, peer);
    let handle = added.unwrap().into_handle().unwrap();
    let (live, came) = peer
        .read_until(|msg| matches!(msg, Message::Extended(_)))
        .await;
    assert!(came, "{live:?}");
    assert_eq!(live.len(), 1, "{live:?}");
    assert!(is_extended_handshake(&live[0]), "{live:?}");
    assert!(!handle.shared.fetch_connections.is_keeping());
    drop(handle);
    session.stop().await;
}

// A peer that connects for a magnet whose fetch `session` holds, from
// `addr`; our end of it.
fn hand_to_fetch_from(
    session: &Arc<Session>,
    addr: &str,
    info_hash: super::Id20,
) -> tokio::io::DuplexStream {
    let Some(super::Target::Fetching(magnet)) = session.db.read().target_of(info_hash) else {
        panic!("the fetch is not registered");
    };
    let (checked, theirs) = incoming(addr, info_hash);
    let slot = session.connection_slots.try_accept().unwrap();
    session.hand_to_fetch(&magnet, checked, slot, None);
    theirs
}

// Until `session` has taken `n` connections peers opened.
async fn accepted(session: &Session, n: u64) {
    use crate::session_stats::incoming::IncomingEnd;
    // A count has nothing to wake on: yield between reads.
    while ended(session, IncomingEnd::Accepted) < n {
        tokio::task::yield_now().await;
    }
    assert_eq!(ended(session, IncomingEnd::Accepted), n);
}

// A magnet's torrent goes on with what its fetch held, as libtorrent
// `torrent::set_metadata` keeps the connections: a seeder that dialled the
// downloader during the fetch gives it the content over that connection,
// and one that dials while the metadata hook runs is taken, kept, and gives
// it the content the same way. No seeder takes a connection from the
// downloader.
#[tokio::test(flavor = "multi_thread")]
async fn a_magnet_goes_on_with_its_fetchs_connections_and_those_its_hook_waited_through()
-> anyhow::Result<()> {
    use crate::{
        core::torrent_metainfo,
        session_stats::incoming::IncomingEnd,
        storage::StorageFactory,
        tests::embedder_util::{MemoryStorageFactory, TestTorrent, isolated_session_opts},
    };
    use anyhow::Context;

    let seeding = async |t: &TestTorrent, id: u8, to: std::net::SocketAddr| {
        let seeder = Session::new_with_opts(
            t.dir.path().into(),
            SessionOptions {
                identity: Some(crate::Identity {
                    peer_id: super::Id20::new([id; 20]),
                    ..Default::default()
                }),
                ..isolated_session_opts(true)
            },
        )
        .await?;
        seeder
            .add_torrent(
                AddTorrent::from_bytes(t.torrent.clone()),
                Some(AddTorrentOptions {
                    output_folder: Some(t.dir.path().to_str().unwrap().to_owned()),
                    overwrite: true,
                    initial_peers: Some(vec![to]),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("expected a handle")?
            .wait_until_completed()
            .await?;
        anyhow::Ok(seeder)
    };

    for in_between in [false, true] {
        let t = TestTorrent::new("fetch_left", 3 * 16384 + 100, 16384).await?;
        let hashes = torrent_metainfo::torrent_from_bytes(&t.torrent)?.info_hashes;
        let out = TempDir::with_prefix("fetch_left_out")?;
        // Both seeders dial from the loopback address.
        let downloader = Session::new_with_opts(
            out.path().into(),
            SessionOptions {
                allow_multiple_connections_per_ip: true,
                ..isolated_session_opts(true)
            },
        )
        .await?;
        let to = downloader
            .listen_addr()
            .context("downloader is not listening")?;
        let (hook, learned, answer) = crate::test_support::gated_hook();
        let add = fetching(
            &downloader,
            hashes,
            AddTorrentOptions {
                metadata_hook: Some(hook),
                ..Default::default()
            },
        )
        .await;
        let first = seeding(&t, 0x5e, to).await?;
        learned.await?;
        let mut seeders = vec![first];
        if in_between {
            // Still registered: the peer is taken.
            seeders.push(seeding(&t, 0x5f, to).await?);
            accepted(&downloader, 2).await;
            // The content can come only over the connection taken in
            // between.
            seeders.remove(0).stop().await;
        }

        let storage = MemoryStorageFactory::default();
        let _ = answer.send(Ok(crate::AfterMetadata {
            storage_factory: Some(storage.clone_box()),
            output_folder: out.path().into(),
            ..Default::default()
        }));
        let handle = add.await??.into_handle().context("expected a handle")?;
        assert_eq!(downloader.db.read().fetching_count(), 0);
        handle.wait_until_completed().await?;
        assert!(storage.log.file_contents(0) == t.content, "content differs");
        assert_eq!(
            ended(&downloader, IncomingEnd::Accepted),
            1 + u64::from(in_between),
            "{in_between}"
        );
        for seeder in &seeders {
            assert_eq!(ended(seeder, IncomingEnd::Accepted), 0, "{in_between}");
        }
        for seeder in seeders {
            seeder.stop().await;
        }
        downloader.stop().await;
    }
    Ok(())
}

// While a magnet's metadata hook runs, its fetch keeps its connections
// alive and stays registered: a peer that connects for the magnet then is
// taken and kept alive with them. A hook that fails closes them all, which
// ends the task that kept them and the one that took peers, and releases
// the registration: the hash names nothing.
#[tokio::test(start_paused = true)]
async fn a_magnet_whose_hook_fails_closes_its_connections_and_releases_its_hash() {
    use crate::{
        peer_info_reader::tests::{MockPeer, metadata},
        peer_protocol::Message,
        tests::embedder_util::isolated_session_opts,
    };

    let (info, hashes) = metadata(10);
    let v1 = hashes.v1.unwrap();
    let dir = TempDir::with_prefix("fetch_left_dropped").unwrap();
    let session = Session::new_with_opts(dir.path().into(), isolated_session_opts(true))
        .await
        .unwrap();
    let (hook, learned, answer) = crate::test_support::gated_hook();
    let add = fetching(
        &session,
        hashes,
        AddTorrentOptions {
            metadata_hook: Some(hook),
            ..in_memory()
        },
    )
    .await;
    let mut first = MockPeer::answered(hand_to_fetch_from(&session, "10.0.0.1:6881", v1)).await;
    first
        .send_extended_handshake(u32::try_from(info.len()).unwrap())
        .await;
    let (_, piece) = first.read_until_metadata_request().await;
    first.send_piece(&info, piece.unwrap()).await;
    learned.await.unwrap();
    assert_eq!(session.db.read().fetching_count(), 1);

    let mut later = MockPeer::answered(hand_to_fetch_from(&session, "10.0.0.2:6881", v1)).await;
    let keepalive = |msg: &Message| matches!(msg, Message::KeepAlive);
    for peer in [&mut first, &mut later] {
        let (sent, came) = peer.read_until(keepalive).await;
        assert!(came, "{sent:?}");
    }

    let _ = answer.send(Err(anyhow::anyhow!("refused")));
    assert!(add.await.unwrap().is_err());
    assert_eq!(session.db.read().fetching_count(), 0);
    assert!(session.db.read().target_of(v1).is_none());
    // Closed. The connections lived in the keepalive task, which ends as
    // the last owner of what holds it lets go, the task taking peers being
    // one: both have ended once the connections close.
    for peer in [&mut first, &mut later] {
        let (sent, came) = peer.read_until(|_| false).await;
        assert!(!came);
        assert!(sent.iter().all(|msg| msg == "KeepAlive"), "{sent:?}");
    }
    session.stop().await;
}

// A connection the fetch was still opening as the metadata came in goes
// on (libtorrent `torrent::set_metadata` keeps every connection): it holds
// its place under the session's cap while the hook runs, and once its
// handshake is done it is the torrent's, which asks the peer for what it
// has over it. Its peer is not dialled a second time meanwhile.
#[tokio::test(start_paused = true)]
async fn a_connection_still_opening_at_the_metadata_becomes_the_torrents() {
    use crate::{
        buffers::ByteBuf,
        peer_info_reader::tests::{MockPeer, metadata},
        peer_protocol::Message,
    };

    let (info, hashes) = metadata(10);
    let source: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
    let slow: std::net::SocketAddr = "127.0.0.2:6881".parse().unwrap();
    let dir = TempDir::with_prefix("fetch_opening").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let (hook, learned, answer) = crate::test_support::gated_hook();
    let add = fetching(
        &session,
        hashes,
        AddTorrentOptions {
            metadata_hook: Some(hook),
            initial_peers: Some(vec![source, slow]),
            ..in_memory()
        },
    )
    .await;
    let (mut held, mut source_peer) = (None, None);
    for _ in 0..2 {
        let (addr, stream) = dials.recv().await.unwrap();
        if addr == slow {
            held = Some(stream);
        } else {
            source_peer = Some(MockPeer::greet(stream, hashes).await);
        }
    }
    // The source has none of the content: only the slow peer can give it.
    let mut source_peer = source_peer.unwrap();
    source_peer
        .send_extended_handshake(u32::try_from(info.len()).unwrap())
        .await;
    let (_, piece) = source_peer.read_until_metadata_request().await;
    source_peer.send_piece(&info, piece.unwrap()).await;
    learned.await.unwrap();
    assert_eq!(session.connection_slots.in_use(), 2);

    let _ = answer.send(Ok(crate::AfterMetadata {
        output_folder: dir.path().into(),
        ..Default::default()
    }));
    let handle = add.await.unwrap().unwrap().into_handle().unwrap();
    let live = loop {
        let changed = handle.next_state_change();
        if let Some(live) = handle.live() {
            break live;
        }
        changed.await;
    };
    // The run waits for that connection rather than dialling the peer.
    assert_eq!(
        live.peer_states().with_peer(slow.into(), |peer| peer
            .reconnect_at()
            .is_some_and(|at| at > tokio::time::Instant::now())),
        Some(true)
    );
    assert_eq!(session.connection_slots.in_use(), 2);

    // A peer id of its own: one the source names too would make the two
    // one peer, and one of them closed as the peer ids compare.
    let mut slow_peer = MockPeer::greet_as(
        held.unwrap(),
        hashes,
        crate::core::hash_id::Id20::new([8; 20]),
    )
    .await;
    slow_peer.send(Message::Bitfield(ByteBuf(&[0x80]))).await;
    slow_peer.send(Message::Unchoke).await;
    let (sent, came) = slow_peer
        .read_until(|msg| matches!(msg, Message::Interested))
        .await;
    assert!(came, "{sent:?}");
    // Nothing was dialled a second time.
    assert!(dials.try_recv().is_err());
    drop(handle);
    session.stop().await;
}

// A private magnet's torrent goes on with the connections to the peers its
// trackers or the operator named, and those peers opened, during the fetch
// or while its metadata hook runs. One to a peer found elsewhere closes. The
// torrent's own extended handshake names no metadata size, no ut_metadata
// and no ut_pex, and it serves its metadata to no peer.
#[tokio::test(start_paused = true)]
async fn a_private_magnet_goes_on_with_only_named_and_incoming_connections() {
    use crate::{
        buffers::ByteBuf,
        peer_info_reader::tests::MockPeer,
        peer_protocol::{
            Message,
            extended::{ExtendedMessage, handshake::ExtendedHandshake},
        },
    };

    let (info, hashes) = private_metadata();
    let v1 = hashes.v1.unwrap();
    let named: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
    let found: std::net::SocketAddr = "127.0.0.2:6881".parse().unwrap();
    let dir = TempDir::with_prefix("private_fetch_left").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let options = || AddTorrentOptions {
        initial_peers: Some(vec![named, found]),
        found_peers: vec![found],
        ..in_memory()
    };
    let (hook, learned, answer) = crate::test_support::gated_hook();
    let add = fetching(
        &session,
        hashes,
        AddTorrentOptions {
            metadata_hook: Some(hook),
            ..options()
        },
    )
    .await;
    let no_ut_metadata = || {
        let mut handshake = ExtendedHandshake::new();
        handshake.m.ut_metadata = None;
        Message::Extended(ExtendedMessage::Handshake(handshake))
    };
    let mut opened = MockPeer::answered(hand_to_fetch_from(&session, "10.0.0.1:6881", v1)).await;
    opened.send(Message::HaveAll).await;
    opened.send(Message::Unchoke).await;
    opened.send(no_ut_metadata()).await;

    let mut peers = std::collections::HashMap::new();
    for _ in 0..2 {
        let (addr, stream) = dials.recv().await.unwrap();
        let mut peer = MockPeer::greet_as(stream, hashes, peer_id_of(addr)).await;
        peer.send(Message::Bitfield(ByteBuf(&[0x80]))).await;
        peer.send(Message::Unchoke).await;
        if addr == named {
            peer.send_extended_handshake(u32::try_from(info.len()).unwrap())
                .await;
        } else {
            peer.send(no_ut_metadata()).await;
        }
        peers.insert(addr, peer);
    }
    let mut named_peer = peers.remove(&named).unwrap();
    let mut found_peer = peers.remove(&found).unwrap();
    let (before, piece) = named_peer.read_until_metadata_request().await;
    named_peer.send_piece(&info, piece.unwrap()).await;
    learned.await.unwrap();

    // A peer that connects while the hook runs.
    let mut between = MockPeer::answered(hand_to_fetch_from(&session, "10.0.0.2:6881", v1)).await;
    between.send(Message::HaveAll).await;
    between.send(Message::Unchoke).await;
    between.send(no_ut_metadata()).await;

    let _ = answer.send(Ok(crate::AfterMetadata {
        output_folder: dir.path().into(),
        ..Default::default()
    }));
    let handle = add.await.unwrap().unwrap().into_handle().unwrap();

    let interested = |msg: &Message| matches!(msg, Message::Interested);
    let mut after = Vec::new();
    for peer in [&mut named_peer, &mut opened, &mut between] {
        let (sent, came) = peer.read_until(interested).await;
        assert!(came, "{sent:?}");
        after.push(sent);
    }
    let (found_after, came) = found_peer.read_until(interested).await;
    assert!(!came, "{found_after:?}");

    for msg in before.iter().chain(after.iter().flatten()) {
        assert!(
            !msg.starts_with("Extended(UtMetadata(Data"),
            "metadata served: {msg}"
        );
    }
    // Each connection the fetch handed over withdraws the ut_metadata its
    // fetch offered, with id 0, and names no metadata size or ut_pex.
    for sent in &after {
        let live = sent.iter().rev().find(|msg| is_extended_handshake(msg));
        let live = live.unwrap();
        assert_eq!(extended_field(live, "ut_metadata"), "Some(0)", "{live}");
        for absent in ["metadata_size", "ut_pex"] {
            assert_eq!(extended_field(live, absent), "None", "{absent}: {live}");
        }
    }
    drop(handle);
    session.stop().await;
}

// A torrent from `t` on `session`, downloading into memory, or seeding the
// data `t` holds when `seed`; its run once it is live.
async fn running(
    session: &Arc<Session>,
    t: &crate::tests::embedder_util::TestTorrent,
    seed: bool,
) -> (
    super::ManagedTorrentHandle,
    Arc<crate::torrent_state::TorrentStateLive>,
) {
    let opts = if seed {
        AddTorrentOptions {
            output_folder: Some(t.dir.path().to_str().unwrap().to_owned()),
            overwrite: true,
            ..Default::default()
        }
    } else {
        in_memory()
    };
    let handle = session
        .add_torrent(AddTorrent::from_bytes(t.torrent.clone()), Some(opts))
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    if seed {
        handle.wait_until_completed().await.unwrap();
    }
    let live = loop {
        let changed = handle.next_state_change();
        if let Some(live) = handle.live() {
            break live;
        }
        changed.await;
    };
    (handle, live)
}

// A peer connects to `live`'s torrent from `from`, says it listens on
// `port` when one is given, and sends `bitfield`, which has a piece; its
// end, once the torrent has heard it.
async fn connected_from(
    session: &Session,
    live: &Arc<crate::torrent_state::TorrentStateLive>,
    from: std::net::SocketAddr,
    port: Option<u16>,
    bitfield: u8,
) -> crate::peer_info_reader::tests::MockPeer {
    use crate::{
        buffers::ByteBuf,
        peer_info_reader::tests::MockPeer,
        peer_protocol::{
            Message,
            extended::{ExtendedMessage, handshake::ExtendedHandshake},
        },
    };
    let v1 = live.info_hash();
    let (checked, theirs) = incoming(&from.to_string(), v1);
    let slot = session.connection_slots.try_accept().unwrap();
    let added = live.add_incoming_peer(checked, slot, None).unwrap();
    assert!(matches!(
        added,
        crate::torrent_state::AddIncomingPeerResult::Added
    ));
    let mut peer = MockPeer::answered(theirs).await;
    let mut handshake = ExtendedHandshake::new();
    handshake.p = port.map(u32::from);
    peer.send(Message::Extended(ExtendedMessage::Handshake(handshake)))
        .await;
    peer.send(Message::Bitfield(ByteBuf(&[bitfield]))).await;
    // The bitfield came after the extended handshake: once it is in, so
    // is where the peer said it listens. A torrent that wants nothing of the
    // peer may close the connection on it.
    let peers = live.peer_states();
    let heard = || {
        peers
            .with_peer(from.into(), |peer| {
                peer.get_live()
                    .is_none_or(|live| live.bitfield.count_ones() == bitfield.count_ones() as usize)
            })
            .unwrap_or(true)
    };
    while !heard() {
        tokio::task::yield_now().await;
    }
    peer
}

// The entries of `live`'s list at `ip`.
fn entries_at(
    live: &crate::torrent_state::TorrentStateLive,
    ip: std::net::IpAddr,
) -> Vec<std::net::SocketAddr> {
    use crate::torrent_state::peer::stats::snapshot::{PeerStatsFilter, PeerStatsFilterState};
    let mut at: Vec<std::net::SocketAddr> = live
        .per_peer_stats_snapshot(PeerStatsFilter {
            state: PeerStatsFilterState::All,
        })
        .peers
        .keys()
        .filter_map(|key| key.parse().ok())
        .filter(|addr: &std::net::SocketAddr| addr.ip() == ip)
        .collect();
    at.sort_unstable();
    at
}

// Until the peer at `addr` on `live`'s list is in `state`.
async fn settles(
    live: &crate::torrent_state::TorrentStateLive,
    addr: std::net::SocketAddr,
    state: &str,
) {
    let peers = live.peer_states();
    while peers.with_peer(addr.into(), |peer| peer.get_state().name()) != Some(state) {
        tokio::task::yield_now().await;
    }
}

// libtorrent's peer list holds one entry per address
// (`peer_list::add_peer`, `update_peer_port`): a peer that connected to us
// and said where it listens is the peer a tracker then names there, not a
// second one to dial. Once its connection closes and we still want it, it
// is dialled where it listens after the wait the close started
// (`is_connect_candidate`).
#[tokio::test(start_paused = true)]
async fn a_peer_that_connected_and_is_then_named_is_one_entry_redialled_where_it_listens() {
    use crate::{
        tests::embedder_util::TestTorrent, torrent_state::live::peer::MIN_RECONNECT_TIME,
        type_aliases::PeerSourceFlag,
    };
    let t = TestTorrent::new("one_entry_named", 3 * 16384 + 100, 16384)
        .await
        .unwrap();
    let dir = TempDir::with_prefix("one_entry_named").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let (_handle, live) = running(&session, &t, false).await;
    let from: std::net::SocketAddr = "10.0.0.1:50000".parse().unwrap();
    let listen: std::net::SocketAddr = "10.0.0.1:6881".parse().unwrap();
    let peer = connected_from(&session, &live, from, Some(6881), 0x80).await;

    live.peer_states().add_peer(listen, PeerSourceFlag::Tracker);
    assert_eq!(entries_at(&live, from.ip()), [from]);
    assert_eq!(live.peer_states().connect_candidates(), 0);

    let dropped = tokio::time::Instant::now();
    drop(peer);
    let (dialled, _stream) = dials.recv().await.unwrap();
    assert_eq!(dialled, listen);
    assert!(tokio::time::Instant::now() >= dropped + MIN_RECONNECT_TIME);
    assert_eq!(entries_at(&live, from.ip()), [listen]);
    session.stop().await;
}

// A peer the operator names is handed to the running torrent's own list,
// marked as theirs, and dialled through the torrent's connect path
// (libtorrent `torrent_handle::connect_peer`). A private torrent takes
// none: it takes peers from its trackers alone.
#[tokio::test(start_paused = true)]
async fn an_operator_peer_is_dialled_and_a_private_torrent_takes_none() {
    use crate::{
        create::{CreateTorrentOptions, TorrentMeta, create_torrent},
        spawn_utils::BlockingSpawner,
        tests::embedder_util::TestTorrent,
        type_aliases::PeerSourceFlag,
    };
    let t = TestTorrent::new("operator_peer", 3 * 16384 + 100, 16384)
        .await
        .unwrap();
    let dir = TempDir::with_prefix("operator_peer").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let (handle, live) = running(&session, &t, false).await;
    let named: std::net::SocketAddr = "10.0.0.9:6881".parse().unwrap();
    assert_eq!(handle.add_operator_peers(&[named]), 1);
    let (dialled, _stream) = dials.recv().await.unwrap();
    assert_eq!(dialled, named);
    assert_eq!(
        live.peer_states().with_peer(named.into(), |peer| peer
            .sources()
            .iter()
            .collect::<Vec<_>>()),
        Some(vec![PeerSourceFlag::Operator])
    );

    let private = TestTorrent {
        torrent: create_torrent(
            crate::SourceReads::AtOnce,
            t.dir.path(),
            CreateTorrentOptions {
                format: crate::TorrentFormat::V1,
                piece_length: Some(16384),
                meta: TorrentMeta {
                    private: true,
                    ..Default::default()
                },
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await
        .unwrap()
        .torrent_bytes(),
        dir: TempDir::with_prefix("operator_peer_private").unwrap(),
        content: Vec::new(),
    };
    let (handle, live) = running(&session, &private, false).await;
    assert!(handle.is_private());
    assert_eq!(handle.add_operator_peers(&[named]), 0);
    assert_eq!(live.peer_states().with_peer(named.into(), |_| ()), None);
    session.stop().await;
}

// A peer that connected to us and said where it listens, and that no
// source ever names, is dialled there once its connection has closed and
// the wait the close started has passed, while we still want it, as
// libtorrent's is after `peer_list::update_peer_port`.
#[tokio::test(start_paused = true)]
async fn an_incoming_only_peer_is_redialled_where_it_listens() {
    use crate::{tests::embedder_util::TestTorrent, torrent_state::live::peer::MIN_RECONNECT_TIME};
    let t = TestTorrent::new("one_entry_incoming", 3 * 16384 + 100, 16384)
        .await
        .unwrap();
    let dir = TempDir::with_prefix("one_entry_incoming").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let (_handle, live) = running(&session, &t, false).await;
    let from: std::net::SocketAddr = "10.0.0.1:50000".parse().unwrap();
    let listen: std::net::SocketAddr = "10.0.0.1:6881".parse().unwrap();
    let peer = connected_from(&session, &live, from, Some(6881), 0x80).await;

    let dropped = tokio::time::Instant::now();
    drop(peer);
    let (dialled, _stream) = dials.recv().await.unwrap();
    assert_eq!(dialled, listen);
    assert!(tokio::time::Instant::now() >= dropped + MIN_RECONNECT_TIME);
    session.stop().await;
}

// Not dialled again: a peer that only uploads once we are finished
// (libtorrent `is_connect_candidate`: `(seed || upload_only) &&
// m_finished`), and a peer that never said where it listens.
#[tokio::test(start_paused = true)]
async fn an_incoming_peer_we_do_not_want_or_cannot_dial_is_not_redialled() {
    use crate::{tests::embedder_util::TestTorrent, torrent_state::live::peer::MIN_RECONNECT_TIME};
    for (seed, port, bitfield) in [(true, Some(6881), 0xf0), (false, None, 0x80)] {
        let t = TestTorrent::new("one_entry_unwanted", 3 * 16384 + 100, 16384)
            .await
            .unwrap();
        let dir = TempDir::with_prefix("one_entry_unwanted").unwrap();
        let (session, mut dials) = dialling(&dir).await;
        let (_handle, live) = running(&session, &t, seed).await;
        let from: std::net::SocketAddr = "10.0.0.1:50000".parse().unwrap();
        let peer = connected_from(&session, &live, from, port, bitfield).await;
        drop(peer);
        match port {
            Some(port) => {
                settles(
                    &live,
                    std::net::SocketAddr::new(from.ip(), port),
                    "not needed",
                )
                .await;
            }
            None => settles(&live, from, "dead").await,
        }
        tokio::time::advance(MIN_RECONNECT_TIME * 10).await;
        assert_eq!(live.peer_states().connect_candidates(), 0, "{seed}");
        assert!(dials.try_recv().is_err(), "{seed}");
        assert_eq!(entries_at(&live, from.ip()).len(), 1, "{seed}");
        session.stop().await;
    }
}

// A magnet whose fetch a seeder dialled: in the torrent's run the seeder is
// the one that connected, listed once where it listens, and the downloader
// never dials it.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_dialled_the_fetch_is_one_entry_of_the_run() -> anyhow::Result<()> {
    use crate::{
        core::torrent_metainfo,
        session_stats::incoming::IncomingEnd,
        storage::StorageFactory,
        tests::embedder_util::{MemoryStorageFactory, TestTorrent, isolated_session_opts},
    };
    use anyhow::Context;

    let t = TestTorrent::new("fetch_saved", 3 * 16384 + 100, 16384).await?;
    let hashes = torrent_metainfo::torrent_from_bytes(&t.torrent)?.info_hashes;
    let out = TempDir::with_prefix("fetch_saved_out")?;
    let downloader = Session::new_with_opts(out.path().into(), isolated_session_opts(true)).await?;
    let to = downloader
        .listen_addr()
        .context("downloader is not listening")?;
    let storage = MemoryStorageFactory::default();
    let add = fetching(
        &downloader,
        hashes,
        AddTorrentOptions {
            metadata_hook: Some(crate::test_support::answering_hook(crate::AfterMetadata {
                storage_factory: Some(storage.clone_box()),
                output_folder: out.path().into(),
                ..Default::default()
            })),
            ..Default::default()
        },
    )
    .await;
    let seeder = Session::new_with_opts(
        t.dir.path().into(),
        SessionOptions {
            identity: Some(crate::Identity {
                peer_id: super::Id20::new([0x5e; 20]),
                ..Default::default()
            }),
            // A listener on loopback tells peers where it listens only
            // when an announce port is set; it tells them the port it
            // listens on, whatever the set one is.
            listen: Some(crate::ListenerOptions {
                announce_port: Some(1),
                ..isolated_session_opts(true).listen.unwrap()
            }),
            ..isolated_session_opts(true)
        },
    )
    .await?;
    seeder
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(t.dir.path().to_str().unwrap().to_owned()),
                overwrite: true,
                initial_peers: Some(vec![to]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?
        .wait_until_completed()
        .await?;
    let seeder_listens = seeder.listen_addr().context("seeder is not listening")?;
    let handle = add.await??.into_handle().context("expected a handle")?;
    handle.wait_until_completed().await?;
    let live = handle.live().context("the run is live")?;
    assert!(storage.log.file_contents(0) == t.content, "content differs");
    // The downloader, complete, lets the seeder go, and the seeder's entry
    // moves to where it listens. An entry there still queued or connecting
    // would be a dial: once the one there is neither, the seeder has seen
    // every connection the downloader makes to it. The move takes the entry
    // out and puts it back, so the count is read only once it is there.
    let peers = live.peer_states();
    let considered = || {
        peers
            .with_peer(seeder_listens.into(), |peer| peer.get_state().name())
            .is_some_and(|state| !matches!(state, "queued" | "connecting"))
    };
    // An entry's state has nothing to wake on: yield between reads.
    while !considered() {
        tokio::task::yield_now().await;
    }
    assert_eq!(ends(&seeder), 0, "the downloader dialled the seeder");
    assert_eq!(entries_at(&live, seeder_listens.ip()).len(), 1);
    assert_eq!(ended(&downloader, IncomingEnd::Accepted), 1);
    seeder.stop().await;
    downloader.stop().await;
    Ok(())
}

// Every place under `session`'s cap, held: the torrents' connect loops
// wait for one, and dial no one, while a connection the listener accepts
// still takes a place in the slack.
fn held_open(session: &Session) -> Vec<crate::connection_slots::ConnectionSlot> {
    std::iter::from_fn(|| session.connection_slots.try_open()).collect()
}

// A peer a tracker names where it listens, and that connects to us before
// we dial it, is that one entry once it says where it listens (libtorrent
// `peer_list::new_connection` finds the entry of its address,
// `update_peer_port` keeps it one).
#[tokio::test(start_paused = true)]
async fn a_peer_named_before_it_connects_to_us_is_one_entry() {
    use crate::{tests::embedder_util::TestTorrent, type_aliases::PeerSourceFlag};
    let t = TestTorrent::new("named_first", 3 * 16384 + 100, 16384)
        .await
        .unwrap();
    let dir = TempDir::with_prefix("named_first").unwrap();
    let (session, _dials) = dialling(&dir).await;
    let (_handle, live) = running(&session, &t, false).await;
    let held = held_open(&session);
    let from: std::net::SocketAddr = "10.0.0.1:50000".parse().unwrap();
    let listen: std::net::SocketAddr = "10.0.0.1:6881".parse().unwrap();
    live.peer_states().add_peer(listen, PeerSourceFlag::Tracker);
    assert_eq!(entries_at(&live, from.ip()), [listen]);

    let _peer = connected_from(&session, &live, from, Some(6881), 0x80).await;
    assert_eq!(entries_at(&live, from.ip()), [from]);
    assert_eq!(live.peer_states().connect_candidates(), 0);
    drop(held);
    session.stop().await;
}

// With multiple connections per IP allowed, a peer that connects to us is
// an entry of its own beside the one a tracker named where it listens
// (libtorrent `peer_list::add_peer` and `new_connection` match an entry by
// address and port only).
#[tokio::test(start_paused = true)]
async fn with_multiple_connections_per_ip_a_connected_peer_and_its_listen_address_stay_two() {
    use crate::{tests::embedder_util::TestTorrent, type_aliases::PeerSourceFlag};
    let t = TestTorrent::new("two_per_ip", 3 * 16384 + 100, 16384)
        .await
        .unwrap();
    let dir = TempDir::with_prefix("two_per_ip").unwrap();
    let (session, _dials) = dialling(&dir).await;
    session
        .allow_multiple_connections_per_ip
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let (_handle, live) = running(&session, &t, false).await;
    let held = held_open(&session);
    let from: std::net::SocketAddr = "10.0.0.1:50000".parse().unwrap();
    let listen: std::net::SocketAddr = "10.0.0.1:6881".parse().unwrap();
    live.peer_states().add_peer(listen, PeerSourceFlag::Tracker);
    let peer = connected_from(&session, &live, from, Some(6881), 0x80).await;
    assert_eq!(entries_at(&live, from.ip()), [listen, from]);
    live.peer_states().add_peer(listen, PeerSourceFlag::Dht);
    assert_eq!(entries_at(&live, from.ip()), [listen, from]);

    drop(peer);
    settles(&live, from, "dead").await;
    assert_eq!(entries_at(&live, from.ip()), [listen, from]);
    drop(held);
    session.stop().await;
}

// A peer that answers each keepalive we send with its own, so a silent
// test peer is not timed out; it hangs up when the task is aborted.
fn kept_alive(mut peer: crate::peer_info_reader::tests::MockPeer) -> tokio::task::JoinHandle<()> {
    use crate::peer_protocol::Message;
    tokio::spawn(async move {
        while peer
            .read_until(|msg| matches!(msg, Message::KeepAlive))
            .await
            .1
        {
            peer.send(Message::KeepAlive).await;
        }
    })
}

// The peers at `ip` the next PEX message `peer` reads adds, as text; each
// keepalive before it is answered.
async fn pex_added_at(
    peer: &mut crate::peer_info_reader::tests::MockPeer,
    ip: &str,
) -> Vec<String> {
    pex_added_with_flags_at(peer, ip)
        .await
        .into_iter()
        .map(|(addr, _)| addr)
        .collect()
}

// The peers at `ip` the next PEX message `peer` reads adds, each as text
// with the flags the message gives it; each keepalive before it is
// answered.
async fn pex_added_with_flags_at(
    peer: &mut crate::peer_info_reader::tests::MockPeer,
    ip: &str,
) -> Vec<(String, u8)> {
    use crate::peer_protocol::{Message, extended::ExtendedMessage};
    let pex = loop {
        let (read, came) = peer
            .read_until(|msg| {
                matches!(
                    msg,
                    Message::KeepAlive | Message::Extended(ExtendedMessage::UtPex(_))
                )
            })
            .await;
        assert!(came, "{read:?}");
        let last = read.last().unwrap();
        if last.starts_with("Extended(UtPex(") {
            break last.clone();
        }
        peer.send(Message::KeepAlive).await;
    };
    let added = &pex[pex.find("added: [").unwrap()..pex.find("dropped").unwrap()];
    added
        .split([',', '[', ']'])
        .map(str::trim)
        .filter(|peer| peer.starts_with(&format!("{ip}:")))
        .map(|peer| match peer.split_once(";flags=") {
            Some((addr, flags)) => (addr.to_owned(), flags.parse().unwrap()),
            None => (peer.to_owned(), 0),
        })
        .collect()
}

// Our PEX names a peer once, where it listens, while its connection to
// us is up and after its entry has moved there and been dialled
// (libtorrent `ut_pex_plugin::tick` lists each connection's
// `torrent_peer` at its one address, the port `update_peer_port` gave).
#[tokio::test(start_paused = true)]
async fn pex_names_a_peer_once_where_it_listens_before_and_after_its_entry_moves() {
    use crate::{
        buffers::ByteBuf,
        core::torrent_metainfo,
        peer_info_reader::tests::MockPeer,
        peer_protocol::{
            Message, extended::ExtendedMessage, extended::handshake::ExtendedHandshake,
        },
        tests::embedder_util::TestTorrent,
    };
    let t = TestTorrent::new("pex_once", 3 * 16384 + 100, 16384)
        .await
        .unwrap();
    let hashes = torrent_metainfo::torrent_from_bytes(&t.torrent)
        .unwrap()
        .info_hashes;
    let dir = TempDir::with_prefix("pex_once").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let (_handle, live) = running(&session, &t, false).await;
    let from: std::net::SocketAddr = "10.0.0.1:50000".parse().unwrap();
    let listen: std::net::SocketAddr = "10.0.0.1:6881".parse().unwrap();

    let peer = kept_alive(connected_from(&session, &live, from, Some(6881), 0x80).await);
    let mut told = connected_from(
        &session,
        &live,
        "10.0.0.9:50000".parse().unwrap(),
        None,
        0x80,
    )
    .await;
    assert_eq!(
        pex_added_at(&mut told, "10.0.0.1").await,
        [listen.to_string()]
    );
    drop(told);

    peer.abort();
    let (dialled, stream) = dials.recv().await.unwrap();
    assert_eq!(dialled, listen);
    let mut redialled = MockPeer::greet(stream, hashes).await;
    redialled
        .send(Message::Extended(ExtendedMessage::Handshake(
            ExtendedHandshake::new(),
        )))
        .await;
    redialled.send(Message::Bitfield(ByteBuf(&[0x80]))).await;
    let _redialled = kept_alive(redialled);
    settles(&live, listen, "live").await;
    assert_eq!(entries_at(&live, from.ip()), [listen]);

    let mut told = connected_from(
        &session,
        &live,
        "10.0.0.8:50000".parse().unwrap(),
        None,
        0x80,
    )
    .await;
    assert_eq!(
        pex_added_at(&mut told, "10.0.0.1").await,
        [listen.to_string()]
    );
    session.stop().await;
}

// A connection made for a magnet's fetch and carried on under its torrent
// keeps the encryption its handshake was made with: our PEX tells another
// peer the carried peer takes encrypted connections, and its handshake is
// counted once, by the fetch (libtorrent's metadata connection is the
// torrent's one `bt_peer_connection`: `m_encrypted` is set at its
// handshake, and `ut_pex_plugin::tick` reads `supports_encryption`).
#[tokio::test(start_paused = true)]
async fn a_fetch_connection_carried_to_its_torrent_keeps_its_encryption() {
    use crate::{
        buffers::ByteBuf,
        peer_info_reader::tests::{MockPeer, metadata},
        peer_protocol::{
            Message,
            extended::{ExtendedMessage, handshake::ExtendedHandshake, ut_pex::PEX_ENCRYPTION},
        },
        session_stats::swarm::{Direction, Encryption, Transport},
    };
    let (info, hashes) = metadata(10);
    let v1 = hashes.v1.unwrap();
    let dir = TempDir::with_prefix("fetch_carried_encryption").unwrap();
    // The fetch's own peer is dialled and never answers.
    let (session, _dials) = dialling(&dir).await;
    session.set_encryption(crate::mse::EncryptionPolicy::Allow);
    let add = fetching(
        &session,
        hashes,
        AddTorrentOptions {
            initial_peers: Some(vec!["127.0.0.9:6881".parse().unwrap()]),
            ..in_memory()
        },
    )
    .await;
    let from: std::net::SocketAddr = "10.0.0.1:50000".parse().unwrap();
    let listen: std::net::SocketAddr = "10.0.0.1:6881".parse().unwrap();

    let Some(super::Target::Fetching(magnet)) = session.db.read().target_of(v1) else {
        panic!("the fetch is not registered");
    };
    let (mut checked, theirs) = incoming(&from.to_string(), v1);
    checked.encryption = crate::mse::Encryption::Rc4;
    let slot = session.connection_slots.try_accept().unwrap();
    session.hand_to_fetch(&magnet, checked, slot, None);
    let mut carried = MockPeer::answered(theirs).await;
    carried.send(Message::Bitfield(ByteBuf(&[0x80]))).await;
    carried
        .send_extended_handshake(u32::try_from(info.len()).unwrap())
        .await;
    let (_, piece) = carried.read_until_metadata_request().await;
    carried.send_piece(&info, piece.unwrap()).await;
    let handle = add.await.unwrap().unwrap().into_handle().unwrap();
    let live = loop {
        let changed = handle.next_state_change();
        if let Some(live) = handle.live() {
            break live;
        }
        changed.await;
    };
    // Where it listens, which our PEX names it at.
    let mut listens = ExtendedHandshake::new();
    listens.p = Some(u32::from(listen.port()));
    carried
        .send(Message::Extended(ExtendedMessage::Handshake(listens)))
        .await;
    let peers = live.peer_states();
    while peers.with_peer(from.into(), |peer| peer.outgoing_address) != Some(Some(listen)) {
        tokio::task::yield_now().await;
    }
    let _carried = kept_alive(carried);

    let mut told = connected_from(
        &session,
        &live,
        "10.0.0.9:50000".parse().unwrap(),
        None,
        0x80,
    )
    .await;
    let added = pex_added_with_flags_at(&mut told, "10.0.0.1").await;
    assert_eq!(added.len(), 1, "{added:?}");
    let (at, flags) = &added[0];
    assert_eq!(*at, listen.to_string());
    assert_ne!(flags & PEX_ENCRYPTION, 0, "{added:?}");

    let handshakes = session.stats.swarm.snapshot().handshakes;
    assert_eq!(
        handshakes[Transport::Tcp as usize][Direction::In as usize][Encryption::Rc4 as usize],
        1
    );
    let rc4: u64 = handshakes
        .iter()
        .flatten()
        .map(|by| by[Encryption::Rc4 as usize])
        .sum();
    assert_eq!(rc4, 1);
    session.stop().await;
}

// A peer that connected to us, sent a bad block of a piece and closed is
// listed where it listens before the piece fails its hash check; the record
// of that block names it there, so when the piece later passes from
// another peer, the bad block is its, and it is banned (libtorrent keeps
// the `torrent_peer` of each block, its port changed in place by
// `peer_list::update_peer_port`; `smart_ban_plugin::on_piece_passed`).
#[tokio::test(start_paused = true)]
async fn a_peer_that_moved_where_it_listens_is_blamed_for_the_bad_block_it_sent() {
    use crate::{
        peer_protocol::{Message, Piece},
        tests::embedder_util::TestTorrent,
    };
    let t = TestTorrent::new("moved_blamed", 32768, 32768)
        .await
        .unwrap();
    let dir = TempDir::with_prefix("moved_blamed").unwrap();
    let (session, _dials) = dialling(&dir).await;
    let (handle, live) = running(&session, &t, false).await;
    let from: std::net::SocketAddr = "10.0.0.1:50000".parse().unwrap();
    let listen: std::net::SocketAddr = "10.0.0.1:6881".parse().unwrap();

    let mut liar = connected_from(&session, &live, from, Some(6881), 0x80).await;
    liar.send(Message::Unchoke).await;
    let asked = liar.next_block_request().await.unwrap();
    let bad = vec![0xa5; asked.length as usize];
    liar.send(Message::Piece(Piece::from_data(
        asked.index,
        asked.begin,
        &bad,
    )))
    .await;
    // The connection reads the block before the hang-up after it.
    while live.stats_snapshot().fetched_bytes < u64::from(asked.length) {
        tokio::task::yield_now().await;
    }
    drop(liar);
    while entries_at(&live, from.ip()) != [listen] {
        tokio::task::yield_now().await;
    }

    let content = t.content.clone();
    let mut honest = connected_from(
        &session,
        &live,
        "10.0.0.2:50000".parse().unwrap(),
        None,
        0x80,
    )
    .await;
    honest.send(Message::Unchoke).await;
    let serving = tokio::spawn(async move {
        while let Some(asked) = honest.next_block_request().await {
            let begin = asked.begin as usize;
            let block = &content[begin..begin + asked.length as usize];
            honest
                .send(Message::Piece(Piece::from_data(
                    asked.index,
                    asked.begin,
                    block,
                )))
                .await;
        }
    });
    handle.wait_until_completed().await.unwrap();
    assert!(live.peer_states().is_address_banned(from.ip()));
    assert!(
        !live
            .peer_states()
            .is_address_banned("10.0.0.2".parse().unwrap())
    );
    serving.abort();
    session.stop().await;
}

/// A memory storage whose first read once armed (the read back of a
/// piece's check) waits until released.
#[derive(Clone, Default)]
struct HeldCheckStorage {
    inner: crate::tests::embedder_util::MemoryStorageFactory,
    gate: Arc<HeldCheck>,
}

#[derive(Default)]
struct HeldCheck {
    armed: std::sync::atomic::AtomicBool,
    entered: std::sync::atomic::AtomicBool,
    release: parking_lot::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl HeldCheck {
    /// The next read waits until the returned sender is sent to.
    fn arm(&self) -> std::sync::mpsc::Sender<()> {
        let (release, waits) = std::sync::mpsc::channel();
        *self.release.lock() = Some(waits);
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
        release
    }

    /// Whether the armed read is waiting.
    fn held(&self) -> bool {
        self.entered.load(std::sync::atomic::Ordering::SeqCst)
    }
}

struct HeldCheckFiles {
    inner: Box<dyn crate::storage::TorrentStorage>,
    gate: Arc<HeldCheck>,
}

impl crate::storage::StorageFactory for HeldCheckStorage {
    type Storage = HeldCheckFiles;

    fn create(
        &self,
        shared: &crate::torrent_state::ManagedTorrentShared,
        metadata: &crate::torrent_state::TorrentMetadata,
    ) -> anyhow::Result<HeldCheckFiles> {
        Ok(HeldCheckFiles {
            inner: Box::new(self.inner.create(shared, metadata)?),
            gate: self.gate.clone(),
        })
    }

    fn clone_box(&self) -> crate::storage::BoxStorageFactory {
        use crate::storage::StorageFactoryExt;
        self.clone().boxed()
    }
}

impl crate::storage::TorrentStorage for HeldCheckFiles {
    fn init(
        &mut self,
        shared: &crate::torrent_state::ManagedTorrentShared,
        metadata: &crate::torrent_state::TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.inner.init(shared, metadata)
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        use std::sync::atomic::Ordering;
        if self.gate.armed.swap(false, Ordering::SeqCst) {
            let waits = self.gate.release.lock().take().unwrap();
            self.gate.entered.store(true, Ordering::SeqCst);
            waits.recv().unwrap();
        }
        self.inner.pread_exact(file_id, offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        self.inner.pwrite_all(file_id, offset, buf)
    }

    fn remove_file(&self, file_id: usize, filename: &std::path::Path) -> anyhow::Result<()> {
        self.inner.remove_file(file_id, filename)
    }

    fn remove_directory_if_empty(&self, path: &std::path::Path) -> anyhow::Result<()> {
        self.inner.remove_directory_if_empty(path)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        self.inner.ensure_file_length(file_id, length)
    }

    fn take(&self) -> anyhow::Result<Box<dyn crate::storage::TorrentStorage>> {
        Ok(Box::new(HeldCheckFiles {
            inner: self.inner.take()?,
            gate: self.gate.clone(),
        }))
    }

    fn on_piece_completed(
        &self,
        piece: crate::core::lengths::ValidPieceIndex,
    ) -> anyhow::Result<()> {
        self.inner.on_piece_completed(piece)
    }
}

// A peer that connected to us sends a bad block of the one piece and gives
// the rest back; another peer sends the rest, and the piece is taken for its
// check. The first peer then closes and is listed where it listens while
// the check reads the piece back. The piece fails, and the bad block is
// recorded under the entry that holds that peer now, so when the piece
// passes from the other peer, that peer is banned and its next connection
// to us is refused as banned (libtorrent changes the port of the one
// `torrent_peer` in place, `peer_list::update_peer_port`; the smart ban
// finds a failed block's sender by its address,
// `smart_ban_plugin::on_read_failed_block`).
#[tokio::test(start_paused = true)]
async fn a_peer_that_moved_while_its_piece_was_checked_is_banned_and_refused() {
    use crate::{
        peer_protocol::{Message, Piece},
        storage::StorageFactory,
        tests::embedder_util::TestTorrent,
    };
    let t = TestTorrent::new("moved_while_checked", 32768, 32768)
        .await
        .unwrap();
    let dir = TempDir::with_prefix("moved_while_checked").unwrap();
    let (session, _dials) = dialling(&dir).await;
    let storage = HeldCheckStorage::default();
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(storage.clone_box()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    let live = loop {
        let changed = handle.next_state_change();
        if let Some(live) = handle.live() {
            break live;
        }
        changed.await;
    };
    let from: std::net::SocketAddr = "10.0.0.1:50000".parse().unwrap();
    let listen: std::net::SocketAddr = "10.0.0.1:6881".parse().unwrap();
    let content = t.content.clone();
    let block = move |asked: &crate::peer_protocol::Request| {
        let begin = asked.begin as usize;
        content[begin..begin + asked.length as usize].to_vec()
    };

    let mut liar = connected_from(&session, &live, from, Some(6881), 0x80).await;
    liar.send(Message::Unchoke).await;
    let asked = liar.next_block_request().await.unwrap();
    let bad = vec![0xa5; asked.length as usize];
    liar.send(Message::Piece(Piece::from_data(
        asked.index,
        asked.begin,
        &bad,
    )))
    .await;
    let rest = liar.next_block_request().await.unwrap();
    // The bad block is the piece's before the rest goes back: a block read
    // is written on the disk threads, and the piece given back before that
    // write is marked asks the next peer for it again.
    let received = || {
        let g = live.lock_read("test");
        let chunks = g.get_chunks().unwrap();
        let piece = chunks
            .get_lengths()
            .try_validate_piece_index(asked.index)
            .unwrap();
        !chunks
            .iter_missing_chunks(piece)
            .any(|chunk| chunk.offset == asked.begin)
    };
    while !received() {
        tokio::task::yield_now().await;
    }
    // Choked first, so the rest given back is not asked of it again.
    liar.send(Message::Choke).await;
    liar.send(Message::Reject(rest)).await;
    // The rest went back.
    while live
        .peer_states()
        .with_live(from.into(), |l| l.inflight_requests().count())
        != Some(0)
    {
        tokio::task::yield_now().await;
    }

    let release = storage.gate.arm();
    let mut honest = connected_from(
        &session,
        &live,
        "10.0.0.2:50000".parse().unwrap(),
        None,
        0x80,
    )
    .await;
    honest.send(Message::Unchoke).await;
    let other = honest.next_block_request().await.unwrap();
    assert_eq!(other.begin, rest.begin);
    honest
        .send(Message::Piece(Piece::from_data(
            other.index,
            other.begin,
            &block(&other),
        )))
        .await;
    // The piece is taken for its check, which waits to read it back.
    while !storage.gate.held() {
        tokio::task::yield_now().await;
    }
    drop(liar);
    while entries_at(&live, from.ip()) != [listen] {
        tokio::task::yield_now().await;
    }
    release.send(()).unwrap();

    let serving = tokio::spawn(async move {
        while let Some(asked) = honest.next_block_request().await {
            honest
                .send(Message::Piece(Piece::from_data(
                    asked.index,
                    asked.begin,
                    &block(&asked),
                )))
                .await;
        }
    });
    handle.wait_until_completed().await.unwrap();
    assert!(live.peer_states().is_address_banned(from.ip()));
    assert!(
        !live
            .peer_states()
            .is_address_banned("10.0.0.2".parse().unwrap())
    );

    // Its next connection, from another port, is refused by the torrent
    // that banned it (libtorrent `peer_list::new_connection`).
    let (checked, _theirs) = incoming("10.0.0.1:50001", live.info_hash());
    let slot = session.connection_slots.try_accept().unwrap();
    let added = live.add_incoming_peer(checked, slot, None).unwrap();
    assert!(matches!(
        added,
        crate::torrent_state::AddIncomingPeerResult::Banned
    ));
    serving.abort();
    session.stop().await;
}

// The check ends while a kept connection's keepalive is being written to a
// peer that stopped reading: the torrent goes live at once, on the other
// kept connection, and the one mid-write closes with no failure counted
// (libtorrent writes a keepalive into the connection's send buffer and
// never waits on it: `peer_connection::keep_alive`, `send_buffer`; on
// `torrent::files_checked` each connection is initialized at once).
#[tokio::test(start_paused = true)]
async fn a_check_that_ends_mid_keepalive_goes_live_without_waiting_for_the_write() {
    use crate::peer_info_reader::tests::{MockPeer, StalledDials, metadata};

    let (info, hashes) = metadata(10);
    let dir = TempDir::with_prefix("check_ends_mid_keepalive").unwrap();
    let reading: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
    let stalled: std::net::SocketAddr = "127.0.0.1:6882".parse().unwrap();
    let (tx, mut dials) = tokio::sync::mpsc::unbounded_channel();
    let (stall, stalls) = tokio::sync::watch::channel(false);
    let waiting = Arc::new(tokio::sync::Notify::new());
    let session = dialling_through(
        &dir,
        Arc::new(StalledDials {
            dials: tx,
            stalled,
            stall: stalls,
            waiting: Arc::clone(&waiting),
        }),
    )
    .await;
    let held = holding_checks(&session).await;
    let add = session.add_torrent(
        AddTorrent::from_url(format!(
            "magnet:?xt=urn:btih:{}",
            hashes.v1.unwrap().as_string()
        )),
        Some(AddTorrentOptions {
            initial_peers: Some(vec![reading, stalled]),
            ..in_memory()
        }),
    );
    let peers = async {
        let mut greeted = std::collections::HashMap::new();
        for _ in 0..2 {
            let (addr, stream) = dials.recv().await.unwrap();
            let mut peer = MockPeer::greet_as(stream, hashes, peer_id_of(addr)).await;
            peer.send_extended_handshake(u32::try_from(info.len()).unwrap())
                .await;
            greeted.insert(addr, peer);
        }
        let mut reader = greeted.remove(&reading).unwrap();
        let (_, piece) = reader.read_until_metadata_request().await;
        reader.send_piece(&info, piece.unwrap()).await;
        (reader, greeted.remove(&stalled).unwrap())
    };
    let (added, (mut reader, _stalled_peer)) = tokio::join!(add, peers);
    let handle = added.unwrap().into_handle().unwrap();
    while handle.shared.fetch_connections.len() < 2 {
        tokio::task::yield_now().await;
    }

    stall.send(true).unwrap();
    waiting.notified().await;
    let at = tokio::time::Instant::now();
    drop(held);
    let (live, came) = reader
        .read_until(|msg| matches!(msg, crate::peer_protocol::Message::Extended(_)))
        .await;
    assert!(came, "{live:?}");
    assert!(is_extended_handshake(live.last().unwrap()), "{live:?}");
    assert_eq!(tokio::time::Instant::now(), at);

    let live = handle.live().unwrap();
    assert_eq!(
        live.peer_states()
            .with_peer(stalled.into(), |peer| peer.failcount()),
        Some(0)
    );
    session.stop().await;
}

// A peer at `from` opens a connection to `session`, greets the torrent
// `info_hash` and is refused by the session's checks. Returns every byte
// the peer read before its connection closed.
async fn refused_dial_in(
    session: &Arc<Session>,
    from: std::net::SocketAddr,
    info_hash: super::Id20,
) -> Vec<u8> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (ours, mut theirs) = tokio::io::duplex(1 << 16);
    let mut greeting = [0u8; 68];
    let len = crate::peer_protocol::Handshake::new(info_hash, peer_id_of(from))
        .serialize_unchecked_len(&mut greeting);
    theirs.write_all(&greeting[..len]).await.unwrap();
    let (reader, writer) = crate::peer_info_reader::tests::halves(ours);
    let checked = session
        .clone()
        .check_incoming_connection(
            from.into(),
            crate::stream_connect::ConnectionKind::Tcp,
            false,
            reader,
            writer,
        )
        .await;
    assert!(checked.is_err());
    let mut read = Vec::new();
    theirs.read_to_end(&mut read).await.unwrap();
    read
}

// A magnet's torrent checking its files refuses a peer that connects: no
// byte of our handshake is written, and the connection closes (libtorrent
// `torrent::attach_peer` disconnects it with `torrent_not_ready`). The
// connection its fetch carried is kept alive through the same check and is
// the run's once the files are checked (`torrent::files_checked`).
#[tokio::test(start_paused = true)]
async fn a_peer_that_connects_while_the_torrent_checks_is_refused() {
    use crate::{
        peer_info_reader::tests::{MockPeer, metadata},
        peer_protocol::Message,
        session_stats::incoming::IncomingEnd,
    };

    let (info, hashes) = metadata(10);
    let source: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
    let dir = TempDir::with_prefix("refused_while_checking").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let held = holding_checks(&session).await;
    let add = fetching(
        &session,
        hashes,
        AddTorrentOptions {
            initial_peers: Some(vec![source]),
            ..in_memory()
        },
    )
    .await;
    let (_, stream) = dials.recv().await.unwrap();
    let mut peer = MockPeer::greet(stream, hashes).await;
    peer.send_extended_handshake(u32::try_from(info.len()).unwrap())
        .await;
    let (_, piece) = peer.read_until_metadata_request().await;
    peer.send_piece(&info, piece.unwrap()).await;
    let handle = add.await.unwrap().unwrap().into_handle().unwrap();
    assert!(handle.is_checking());

    let from: std::net::SocketAddr = "10.0.0.1:50000".parse().unwrap();
    let read = refused_dial_in(&session, from, hashes.v1.unwrap()).await;
    assert!(read.is_empty(), "{read:?}");
    assert_eq!(ended(&session, IncomingEnd::NotLive), 1);
    assert_eq!(ended(&session, IncomingEnd::Accepted), 0);
    assert_eq!(handle.shared.fetch_connections.len(), 1);

    let (sent, came) = peer
        .read_until(|msg| matches!(msg, Message::KeepAlive))
        .await;
    assert!(came, "{sent:?}");
    assert!(handle.live().is_none());

    drop(held);
    let (live, came) = peer
        .read_until(|msg| matches!(msg, Message::Extended(_)))
        .await;
    assert!(came, "{live:?}");
    assert!(is_extended_handshake(live.last().unwrap()), "{live:?}");
    assert_eq!(
        handle
            .live()
            .unwrap()
            .peer_states()
            .with_live(source.into(), |_| ()),
        Some(())
    );
    session.stop().await;
}

// A pause during the check closes the connections kept for the run at
// once, and one the fetch was still opening closes as it opens, with no
// keepalive written to either (libtorrent `torrent::do_pause` disconnects
// every connection).
#[tokio::test(start_paused = true)]
async fn a_pause_during_the_check_closes_the_kept_connections() {
    use crate::peer_info_reader::tests::{MockPeer, metadata};

    let (info, hashes) = metadata(10);
    let source: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
    let slow: std::net::SocketAddr = "127.0.0.2:6881".parse().unwrap();
    let dir = TempDir::with_prefix("paused_while_checking").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let _held = holding_checks(&session).await;
    let add = fetching(
        &session,
        hashes,
        AddTorrentOptions {
            initial_peers: Some(vec![source, slow]),
            ..in_memory()
        },
    )
    .await;
    let (mut opening, mut source_peer) = (None, None);
    for _ in 0..2 {
        let (addr, stream) = dials.recv().await.unwrap();
        if addr == slow {
            opening = Some(stream);
        } else {
            source_peer = Some(MockPeer::greet(stream, hashes).await);
        }
    }
    let mut source_peer = source_peer.unwrap();
    source_peer
        .send_extended_handshake(u32::try_from(info.len()).unwrap())
        .await;
    let (_, piece) = source_peer.read_until_metadata_request().await;
    source_peer.send_piece(&info, piece.unwrap()).await;
    let handle = add.await.unwrap().unwrap().into_handle().unwrap();
    assert!(handle.is_checking());
    assert_eq!(handle.shared.fetch_connections.len(), 1);

    // The kept connection is being read.
    let haves = received(&session, crate::session_stats::swarm::MessageKind::Have);
    source_peer
        .send(crate::peer_protocol::Message::Have(0))
        .await;
    while received(&session, crate::session_stats::swarm::MessageKind::Have) == haves {
        tokio::task::yield_now().await;
    }

    session.pause(&handle).await.unwrap();
    let at = tokio::time::Instant::now();
    let (sent, came) = source_peer.read_until(|_| false).await;
    assert!(!came, "{sent:?}");
    assert!(!sent.iter().any(|msg| msg == "KeepAlive"), "{sent:?}");
    assert_eq!(tokio::time::Instant::now(), at);
    assert_eq!(handle.shared.fetch_connections.len(), 0);
    // Nothing reads or writes it any more.
    assert!(!handle.shared.fetch_connections.is_keeping());

    let mut slow_peer = MockPeer::greet(opening.unwrap(), hashes).await;
    let at = tokio::time::Instant::now();
    let (sent, came) = slow_peer.read_until(|_| false).await;
    assert!(!came, "{sent:?}");
    assert!(!sent.iter().any(|msg| msg == "KeepAlive"), "{sent:?}");
    assert_eq!(tokio::time::Instant::now(), at);
    assert_eq!(handle.shared.fetch_connections.len(), 0);
    session.stop().await;
}

// Removing a torrent during its check closes the connections kept for the
// run at once, and one the fetch was still opening closes as it opens, with
// no keepalive written to either (libtorrent `torrent::abort` disconnects
// every connection).
#[tokio::test(start_paused = true)]
async fn removing_a_torrent_during_the_check_closes_the_kept_connections() {
    use crate::peer_info_reader::tests::{MockPeer, metadata};

    let (info, hashes) = metadata(10);
    let source: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
    let slow: std::net::SocketAddr = "127.0.0.2:6881".parse().unwrap();
    let dir = TempDir::with_prefix("removed_while_checking").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let _held = holding_checks(&session).await;
    let add = fetching(
        &session,
        hashes,
        AddTorrentOptions {
            initial_peers: Some(vec![source, slow]),
            ..in_memory()
        },
    )
    .await;
    let (mut opening, mut source_peer) = (None, None);
    for _ in 0..2 {
        let (addr, stream) = dials.recv().await.unwrap();
        if addr == slow {
            opening = Some(stream);
        } else {
            source_peer = Some(MockPeer::greet(stream, hashes).await);
        }
    }
    let mut source_peer = source_peer.unwrap();
    source_peer
        .send_extended_handshake(u32::try_from(info.len()).unwrap())
        .await;
    let (_, piece) = source_peer.read_until_metadata_request().await;
    source_peer.send_piece(&info, piece.unwrap()).await;
    let handle = add.await.unwrap().unwrap().into_handle().unwrap();
    assert!(handle.is_checking());
    assert_eq!(handle.shared.fetch_connections.len(), 1);

    // The kept connection is being read.
    let haves = received(&session, crate::session_stats::swarm::MessageKind::Have);
    source_peer
        .send(crate::peer_protocol::Message::Have(0))
        .await;
    while received(&session, crate::session_stats::swarm::MessageKind::Have) == haves {
        tokio::task::yield_now().await;
    }

    session.delete(handle.id().into(), false).await.unwrap();
    let at = tokio::time::Instant::now();
    let (sent, came) = source_peer.read_until(|_| false).await;
    assert!(!came, "{sent:?}");
    assert!(!sent.iter().any(|msg| msg == "KeepAlive"), "{sent:?}");
    assert_eq!(tokio::time::Instant::now(), at);
    assert_eq!(handle.shared.fetch_connections.len(), 0);
    // Nothing reads or writes it any more.
    assert!(!handle.shared.fetch_connections.is_keeping());

    let mut slow_peer = MockPeer::greet(opening.unwrap(), hashes).await;
    let at = tokio::time::Instant::now();
    let (sent, came) = slow_peer.read_until(|_| false).await;
    assert!(!came, "{sent:?}");
    assert!(!sent.iter().any(|msg| msg == "KeepAlive"), "{sent:?}");
    assert_eq!(tokio::time::Instant::now(), at);
    assert_eq!(handle.shared.fetch_connections.len(), 0);
    session.stop().await;
}

// The peers that connect for a magnet while its metadata hook runs, one
// taken before the torrent is built and one taken as it is, are on the list
// the torrent's first run is founded on, and saved with it, as libtorrent
// `torrent::set_metadata` keeps the peer list. They connect over uTP, from
// the port they listen on, so the list has where to dial them.
#[tokio::test(start_paused = true)]
async fn the_peers_that_connect_while_the_hook_runs_join_the_torrents_list() {
    use crate::peer_info_reader::tests::{MockPeer, metadata};

    let (info, hashes) = metadata(10);
    let v1 = hashes.v1.unwrap();
    let source: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
    let first: std::net::SocketAddr = "10.0.0.1:6881".parse().unwrap();
    let second: std::net::SocketAddr = "10.0.0.2:6881".parse().unwrap();
    let dir = TempDir::with_prefix("late_peers_listed").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let _held = holding_checks(&session).await;
    let (hook, learned, answer) = crate::test_support::gated_hook();
    let add = fetching(
        &session,
        hashes,
        AddTorrentOptions {
            initial_peers: Some(vec![source]),
            metadata_hook: Some(hook),
            ..in_memory()
        },
    )
    .await;
    let over_utp = |from: std::net::SocketAddr| {
        let Some(super::Target::Fetching(magnet)) = session.db.read().target_of(v1) else {
            panic!("the fetch is not registered");
        };
        let (mut checked, theirs) = incoming(&from.to_string(), v1);
        checked.kind = crate::stream_connect::ConnectionKind::Utp;
        let slot = session.connection_slots.try_accept().unwrap();
        session.hand_to_fetch(&magnet, checked, slot, None);
        theirs
    };
    let (_, stream) = dials.recv().await.unwrap();
    let mut source_peer = MockPeer::greet(stream, hashes).await;
    source_peer
        .send_extended_handshake(u32::try_from(info.len()).unwrap())
        .await;
    let (_, piece) = source_peer.read_until_metadata_request().await;
    source_peer.send_piece(&info, piece.unwrap()).await;
    learned.await.unwrap();

    // One connects while the hook runs, and is answered by the fetch.
    let _first_peer = MockPeer::answered(over_utp(first)).await;
    // One connects as the hook returns, before the add goes on: the fetch
    // takes it, before the torrent's build or after it.
    let _ = answer.send(Ok(crate::AfterMetadata {
        output_folder: dir.path().into(),
        ..Default::default()
    }));
    let second_stream = over_utp(second);
    let handle = add.await.unwrap().unwrap().into_handle().unwrap();
    assert!(handle.is_checking());
    let _second_peer = MockPeer::answered(second_stream).await;

    let saved = handle.resume_peers().unwrap();
    for addr in [source, first, second] {
        assert!(saved.peers.contains(&addr), "{addr}: {saved:?}");
    }
    session.stop().await;
}

// A hybrid's magnet that named its v1 hash claims its v2 hash too once its
// metadata is in. While its metadata hook runs, a peer that greets it by
// the v2 hash, in plaintext or in a stream keyed to that hash, passes the
// session's checks, is answered by the fetch under that hash, and is kept
// as any peer that connects then.
#[tokio::test(start_paused = true)]
async fn a_peer_that_greets_a_magnet_by_the_hash_its_claim_grew_to_is_kept() {
    use crate::{
        core::v2_test_torrent::{TestTorrent, payload},
        peer_info_reader::tests::MockPeer,
        tests::embedder_util::isolated_session_opts,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut torrent = TestTorrent::new(
        vec![("a", payload(40000, 1)), ("b", payload(9000, 2))],
        16384,
    );
    torrent.hybrid = true;
    let bytes = torrent.torrent_bytes();
    let parsed = crate::core::torrent_metainfo::torrent_from_bytes(&bytes).unwrap();
    let hashes = parsed.info_hashes;
    let info = bytes::Bytes::copy_from_slice(parsed.info.raw_bytes.as_ref());
    let v1 = hashes.v1.unwrap();
    let v2 = hashes.v2.unwrap().truncate_for_dht();
    let dir = TempDir::with_prefix("grown_claim_greeted").unwrap();
    // The fetch has a peer to dial, which never answers: the peers here
    // connect to it.
    let (dialled, _dials) = tokio::sync::mpsc::unbounded_channel();
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            socket_factory: Arc::new(crate::peer_info_reader::tests::Dialed(dialled)),
            encryption: crate::mse::EncryptionPolicy::Allow,
            connect: Some(super::ConnectionOptions {
                enable_tcp: true,
                enable_utp: None,
                utp_on_demand: false,
                peer_opts: None,
            }),
            ..isolated_session_opts(false)
        },
    )
    .await
    .unwrap();
    let _held = holding_checks(&session).await;
    let (hook, learned, answer) = crate::test_support::gated_hook();
    let add = fetching(
        &session,
        crate::core::hash_id::InfoHashes {
            v1: Some(v1),
            v2: None,
        },
        AddTorrentOptions {
            initial_peers: Some(vec!["127.0.0.1:6881".parse().unwrap()]),
            metadata_hook: Some(hook),
            ..in_memory()
        },
    )
    .await;
    assert!(session.db.read().target_of(v2).is_none());
    let mut source = MockPeer::answered(hand_to_fetch_from(&session, "10.0.0.1:6881", v1)).await;
    source
        .send_extended_handshake(u32::try_from(info.len()).unwrap())
        .await;
    let (_, piece) = source.read_until_metadata_request().await;
    source.send_piece(&info, piece.unwrap()).await;
    learned.await.unwrap();

    // Dials the session from `from` over a stream keyed to `skey` when one
    // is given, greets by the v2 hash, and hands what passed the checks on
    // as the listener does: the hash the answer greets with.
    let dial_in = |from: &'static str, skey: Option<super::Id20>| {
        let session = session.clone();
        async move {
            let from: std::net::SocketAddr = from.parse().unwrap();
            let (ours, theirs) = tokio::io::duplex(1 << 16);
            let (reader, writer) = crate::peer_info_reader::tests::halves(ours);
            // Over uTP, from the port it listens on, so the torrent's list
            // has where to dial it.
            let checking = session.clone().check_incoming_connection(
                from.into(),
                crate::stream_connect::ConnectionKind::Utp,
                false,
                reader,
                writer,
            );
            let mut greeting = [0u8; 68];
            let len = crate::peer_protocol::Handshake::new(v2, peer_id_of(from))
                .serialize_unchecked_len(&mut greeting);
            let greeting = &greeting[..len];
            let (read, mut write) = crate::peer_info_reader::tests::halves(theirs);
            // Our write half stays open while the test holds the connection.
            let (checked, mut read, write): (_, _, Box<dyn Send>) = match skey {
                None => {
                    write.write_all(greeting).await.unwrap();
                    (checking.await, read, Box::new(write))
                }
                Some(skey) => {
                    let (checked, established) = tokio::join!(
                        checking,
                        crate::mse::initiate(
                            read,
                            write,
                            &skey,
                            crate::mse::outgoing_offer(crate::mse::EncryptionPolicy::Require),
                            false,
                            greeting,
                        )
                    );
                    let established = established.unwrap();
                    (checked, established.reader, Box::new(established.writer))
                }
            };
            let (target, checked) = checked.unwrap();
            let slot = session.connection_slots.try_accept().unwrap();
            session.take_incoming(target, checked, slot, None);
            let mut answer = [0u8; 68];
            read.read_exact(&mut answer).await.unwrap();
            let greets = super::Id20::new(answer[28..48].try_into().unwrap());
            ((read, write), greets)
        }
    };
    let (_plain, plain_greets) = dial_in("10.0.0.2:6881", None).await;
    assert_eq!(plain_greets, v2);
    let (_keyed, keyed_greets) = dial_in("10.0.0.3:6881", Some(v2)).await;
    assert_eq!(keyed_greets, v2);

    let _ = answer.send(Ok(crate::AfterMetadata {
        output_folder: dir.path().into(),
        ..Default::default()
    }));
    let handle = add.await.unwrap().unwrap().into_handle().unwrap();
    assert!(handle.is_checking());
    let saved = handle.resume_peers().unwrap();
    for addr in ["10.0.0.2:6881", "10.0.0.3:6881"] {
        let addr: std::net::SocketAddr = addr.parse().unwrap();
        assert!(saved.peers.contains(&addr), "{addr}: {saved:?}");
    }
    session.stop().await;
}

// A connection the fetch kept that the torrent refuses as it goes live, a
// peer banned meanwhile, closes as one the torrent does not allow, and is
// counted once.
#[tokio::test(start_paused = true)]
async fn a_kept_connection_refused_at_go_live_closes_as_not_allowed() {
    use crate::{
        peer_info_reader::tests::{MockPeer, metadata},
        peer_protocol::{
            Message,
            extended::{ExtendedMessage, handshake::ExtendedHandshake},
        },
        session_stats::swarm::CloseReason,
    };

    let (info, hashes) = metadata(10);
    let source: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
    let dir = TempDir::with_prefix("refused_at_go_live").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let held = holding_checks(&session).await;
    let add = fetching(
        &session,
        hashes,
        AddTorrentOptions {
            initial_peers: Some(vec![source]),
            ..in_memory()
        },
    )
    .await;
    let v1 = hashes.v1.unwrap();
    let mut opened = MockPeer::answered(hand_to_fetch_from(&session, "10.0.0.1:6881", v1)).await;
    let mut handshake = ExtendedHandshake::new();
    handshake.m.ut_metadata = None;
    opened
        .send(Message::Extended(ExtendedMessage::Handshake(handshake)))
        .await;
    let (_, stream) = dials.recv().await.unwrap();
    let mut source_peer = MockPeer::greet(stream, hashes).await;
    source_peer
        .send_extended_handshake(u32::try_from(info.len()).unwrap())
        .await;
    let (_, piece) = source_peer.read_until_metadata_request().await;
    source_peer.send_piece(&info, piece.unwrap()).await;
    let handle = add.await.unwrap().unwrap().into_handle().unwrap();
    assert!(handle.is_checking());
    // Both connections are kept for the run, the peer's as its hand-over
    // ends.
    while handle.shared.fetch_connections.len() < 2 {
        tokio::task::yield_now().await;
    }

    handle.ban_peers(&["10.0.0.1".parse().unwrap()]);
    let closes = |reason: CloseReason| -> u64 {
        session
            .stats
            .swarm
            .snapshot()
            .closes
            .iter()
            .map(|phase| phase[reason as usize])
            .sum()
    };
    let closed_before = closes(CloseReason::Closed);
    drop(held);
    let (sent, came) = opened.read_until(|_| false).await;
    assert!(!came, "{sent:?}");
    // A count has nothing to wake on: yield between reads.
    while closes(CloseReason::NotAllowed) == 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(closes(CloseReason::NotAllowed), 1);
    assert_eq!(closes(CloseReason::Closed), closed_before);
    let live = handle.live().unwrap();
    assert_eq!(
        live.peer_states().with_live(source.into(), |_| ()),
        Some(())
    );
    assert_eq!(
        live.peer_states().with_live(
            "10.0.0.1:6881"
                .parse::<std::net::SocketAddr>()
                .unwrap()
                .into(),
            |_| ()
        ),
        None
    );
    session.stop().await;
}

// A connection a magnet's fetch opens holds its place under the session's
// cap from its connect on, as libtorrent counts its metadata connections
// among the session's (`session_impl::num_connections`): with one place, a
// second peer is dialled only once the first connection has ended.
#[tokio::test(start_paused = true)]
async fn a_fetch_connection_holds_a_session_place_from_its_connect() {
    use crate::peer_info_reader::tests::metadata;

    let (_, hashes) = metadata(10);
    let dir = TempDir::with_prefix("fetch_place").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let mut limits = session.limits();
    limits.connections_limit = 1;
    session.set_limits(limits);
    let peers: Vec<std::net::SocketAddr> = vec![
        "10.0.0.1:6881".parse().unwrap(),
        "10.0.0.2:6881".parse().unwrap(),
    ];
    let add = fetching(
        &session,
        hashes,
        AddTorrentOptions {
            initial_peers: Some(peers.clone()),
            ..in_memory()
        },
    )
    .await;
    let (first, stream) = dials.recv().await.unwrap();
    assert_eq!(session.connection_slots.in_use(), 1);
    drop(stream);
    let (second, _stream) = dials.recv().await.unwrap();
    assert_ne!(first, second);
    assert_eq!(session.connection_slots.in_use(), 1);
    add.abort();
    let _ = add.await;
    session.stop().await;
}

// A connection the listener took for a magnet's fetch, handed on once the
// fetch has let go and its torrent stands in its place, is checked as one
// that greets the torrent: a torrent checking its files refuses it, with
// no byte of our handshake written.
#[tokio::test(start_paused = true)]
async fn a_peer_handed_to_a_fetch_that_let_go_is_refused_by_its_checking_torrent() {
    use crate::{session_stats::incoming::IncomingEnd, tests::embedder_util::TestTorrent};
    use tokio::io::AsyncReadExt;
    let t = TestTorrent::new("handed_after_fetch", 32768, 32768)
        .await
        .unwrap();
    let dir = TempDir::with_prefix("handed_after_fetch").unwrap();
    let (session, _dials) = dialling(&dir).await;
    let _held = holding_checks(&session).await;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(t.dir.path().to_str().unwrap().to_owned()),
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    assert!(handle.is_checking());

    let (tx, rx) = tokio::sync::mpsc::channel(super::FETCH_INCOMING_QUEUE);
    drop(rx);
    let magnet = super::FetchingMagnet {
        networks: super::Networks::PUBLIC,
        peer_id: handle.shared.peer_id,
        peer_opts: Default::default(),
        incoming: tx,
        end: Default::default(),
    };
    let (checked, mut theirs) = incoming("10.0.0.1:6881", handle.info_hash());
    let slot = session.connection_slots.try_accept().unwrap();
    session.hand_to_fetch(&magnet, checked, slot, None);
    let mut read = Vec::new();
    theirs.read_to_end(&mut read).await.unwrap();
    assert!(read.is_empty(), "{read:?}");
    assert_eq!(handle.shared.fetch_connections.len(), 0);
    assert_eq!(ended(&session, IncomingEnd::NotLive), 1);
    assert_eq!(ended(&session, IncomingEnd::Accepted), 0);
    drop(handle);
    session.stop().await;
}

// The messages of `kind` the session has read, of every connection.
fn received(session: &Session, kind: crate::session_stats::swarm::MessageKind) -> u64 {
    use crate::session_stats::swarm::Direction;
    session.stats.swarm.snapshot().messages[Direction::In as usize][kind as usize]
}

// The connections that ended live for `reason`, of every connection.
fn closed_live(session: &Session, reason: crate::session_stats::swarm::CloseReason) -> u64 {
    use crate::session_stats::swarm::ClosePhase;
    session.stats.swarm.snapshot().closes[ClosePhase::Live as usize][reason as usize]
}

// A magnet whose one peer, at `source`, gives it its metadata, added to
// check its files while every check is held: its handle, the peer, and the
// connection kept for the run.
async fn checking_with_a_kept_peer(
    session: &Arc<Session>,
    dials: &mut tokio::sync::mpsc::UnboundedReceiver<(
        std::net::SocketAddr,
        tokio::io::DuplexStream,
    )>,
) -> (
    crate::torrent_state::ManagedTorrentHandle,
    crate::peer_info_reader::tests::MockPeer,
) {
    let (info, hashes) = crate::peer_info_reader::tests::metadata(10);
    checking_with_a_kept_peer_of(session, dials, info, hashes).await
}

// As [`checking_with_a_kept_peer`], for the torrent of `info`.
async fn checking_with_a_kept_peer_of(
    session: &Arc<Session>,
    dials: &mut tokio::sync::mpsc::UnboundedReceiver<(
        std::net::SocketAddr,
        tokio::io::DuplexStream,
    )>,
    info: bytes::Bytes,
    hashes: crate::core::hash_id::InfoHashes,
) -> (
    crate::torrent_state::ManagedTorrentHandle,
    crate::peer_info_reader::tests::MockPeer,
) {
    use crate::peer_info_reader::tests::MockPeer;

    let add = fetching(
        session,
        hashes,
        AddTorrentOptions {
            initial_peers: Some(vec!["127.0.0.1:6881".parse().unwrap()]),
            ..in_memory()
        },
    )
    .await;
    let (_, stream) = dials.recv().await.unwrap();
    let mut peer = MockPeer::greet(stream, hashes).await;
    peer.send_extended_handshake(u32::try_from(info.len()).unwrap())
        .await;
    let (_, piece) = peer.read_until_metadata_request().await;
    peer.send_piece(&info, piece.unwrap()).await;
    let handle = add.await.unwrap().unwrap().into_handle().unwrap();
    assert!(handle.is_checking());
    assert_eq!(handle.shared.fetch_connections.len(), 1);
    (handle, peer)
}

// A kept connection is read while its torrent checks its files (libtorrent
// `peer_connection::can_read` reads whatever the torrent's state): what the
// peer sends meanwhile, what it has and its extended handshake, is read and
// counted as it comes, and the torrent's run takes it once the files are
// checked, in the order it was sent, counting none of it again.
#[tokio::test(start_paused = true)]
async fn what_a_kept_peer_sends_during_the_check_reaches_the_run_once_in_order() {
    use crate::{
        buffers::ByteBuf,
        peer_protocol::{
            Message,
            extended::{ExtendedMessage, handshake::ExtendedHandshake},
        },
        session_stats::swarm::MessageKind,
    };

    let source: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
    let dir = TempDir::with_prefix("kept_read_while_checking").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let held = holding_checks(&session).await;
    let (handle, mut peer) = checking_with_a_kept_peer(&session, &mut dials).await;
    let kinds = [
        MessageKind::Bitfield,
        MessageKind::Have,
        MessageKind::ExtendedHandshake,
    ];
    let before = kinds.map(|kind| received(&session, kind));

    // None of the pieces, then the one piece: the run has it only when it
    // takes the two in order.
    peer.send(Message::Bitfield(ByteBuf(&[0x00]))).await;
    peer.send(Message::Have(0)).await;
    let mut handshake = ExtendedHandshake::new();
    handshake.v = Some(ByteBuf(b"Kept 1.0"));
    peer.send(Message::Extended(ExtendedMessage::Handshake(handshake)))
        .await;
    let counted = || kinds.map(|kind| received(&session, kind));
    let once = before.map(|n| n + 1);
    while counted() != once {
        tokio::task::yield_now().await;
    }
    assert!(handle.is_checking());
    assert!(handle.live().is_none());

    drop(held);
    let info = loop {
        let info = handle.live().and_then(|live| {
            live.peer_infos()
                .into_iter()
                .find(|info| info.addr.socket() == Some(source) && info.client == "Kept 1.0")
        });
        if let Some(info) = info {
            break info;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(info.pieces, 1);
    assert_eq!(counted(), once);
    drop(handle);
    session.stop().await;
}

// A kept connection whose peer closes it during the check leaves the set as
// it closes, with no keepalive due, and is counted once as the peer's close.
#[tokio::test(start_paused = true)]
async fn a_kept_connection_closed_during_the_check_leaves_the_set_at_once() {
    use crate::session_stats::swarm::CloseReason;

    let dir = TempDir::with_prefix("kept_closed_while_checking").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let _held = holding_checks(&session).await;
    let (handle, peer) = checking_with_a_kept_peer(&session, &mut dials).await;
    let closed_before = closed_live(&session, CloseReason::PeerClosed);
    let at = tokio::time::Instant::now();

    drop(peer);
    while handle.shared.fetch_connections.len() != 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(tokio::time::Instant::now(), at);
    while closed_live(&session, CloseReason::PeerClosed) == closed_before {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        closed_live(&session, CloseReason::PeerClosed),
        closed_before + 1
    );
    assert!(handle.is_checking());
    drop(handle);
    session.stop().await;
}

// A kept connection whose peer sends more of the frames it keeps than
// their bound during the check is closed, as a hand-over past the
// bound is, and counted once as closed by us.
#[tokio::test(start_paused = true)]
async fn a_kept_peer_that_sends_past_the_frame_bound_is_closed() {
    use crate::session_stats::swarm::CloseReason;

    let dir = TempDir::with_prefix("kept_past_bound").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let _held = holding_checks(&session).await;
    let (handle, mut peer) = checking_with_a_kept_peer(&session, &mut dials).await;
    let closed_before = closed_live(&session, CloseReason::Closed);

    // Haves of piece 0, 9 bytes each, each kept: the last runs past the
    // bound, and is read only once every byte before it is.
    const HAVE: [u8; 9] = [0, 0, 0, 5, 4, 0, 0, 0, 0];
    let haves = HAVE.repeat(crate::read_buf::FRAME_RECORD_LIMIT / HAVE.len() + 1);
    peer.write_raw(&haves).await;
    while handle.shared.fetch_connections.len() != 0 {
        tokio::task::yield_now().await;
    }
    while closed_live(&session, CloseReason::Closed) == closed_before {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        closed_live(&session, CloseReason::Closed),
        closed_before + 1
    );
    let (sent, came) = peer.read_until(|_| false).await;
    assert!(!came, "{sent:?}");
    assert!(handle.is_checking());
    drop(handle);
    session.stop().await;
}

// Two requests and a PEX message a kept peer sends during the check reach
// the run once its files are checked, as they would from the socket: each
// request of the piece it does not hold is rejected, and each frame is
// counted once. Its PEX message names a peer only to a torrent that is not
// private.
async fn requests_and_pex_during_the_check(private: bool) {
    use crate::{
        peer_protocol::{
            Message, Request,
            extended::{
                ExtendedMessage,
                ut_pex::{PexPeerInfo, UtPex},
            },
        },
        session_stats::swarm::{MessageKind, PeerSource},
    };

    let dir = TempDir::with_prefix("kept_requests_while_checking").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let held = holding_checks(&session).await;
    let (info, hashes) = if private {
        private_metadata()
    } else {
        crate::peer_info_reader::tests::metadata(10)
    };
    let (handle, mut peer) = checking_with_a_kept_peer_of(&session, &mut dials, info, hashes).await;
    let named = || session.stats.swarm.snapshot().peers_named[PeerSource::Pex as usize];
    // A PEX message is counted as the run reads it: as PEX where it speaks
    // PEX, else as an extended message it did not offer.
    let pex_read = || {
        (
            received(&session, MessageKind::Pex),
            received(&session, MessageKind::OtherExtended),
        )
    };
    let (requests_before, (pex_before, other_before), named_before) = (
        received(&session, MessageKind::Request),
        pex_read(),
        named(),
    );
    let pex_after = (
        pex_before + u64::from(!private),
        other_before + u64::from(private),
    );

    let block = Request {
        index: 0,
        begin: 0,
        length: 1,
    };
    peer.send(Message::Request(block)).await;
    peer.send(Message::Request(block)).await;
    let pex = UtPex::from_peers(
        std::iter::once(PexPeerInfo {
            flags: 0,
            addr: "127.0.0.2:7000".parse().unwrap(),
        }),
        std::iter::empty(),
    );
    peer.send(Message::Extended(ExtendedMessage::UtPex(pex.as_borrowed())))
        .await;
    let counted = || (received(&session, MessageKind::Request), pex_read());
    while counted() != (requests_before + 2, pex_after) {
        tokio::task::yield_now().await;
    }
    assert!(handle.is_checking());
    assert!(handle.live().is_none());

    drop(held);
    let rejected = |m: &Message| {
        matches!(
            m,
            Message::Reject(Request {
                index: 0,
                begin: 0,
                length: 1
            })
        )
    };
    for _ in 0..2 {
        let (sent, came) = peer.read_until(rejected).await;
        assert!(came, "{sent:?}");
    }
    // A request sent live is answered after the PEX message was taken.
    peer.send(Message::Request(block)).await;
    let (sent, came) = peer.read_until(rejected).await;
    assert!(came, "{sent:?}");
    assert_eq!(counted(), (requests_before + 3, pex_after));
    assert_eq!(named(), named_before + u64::from(!private));
    drop(handle);
    session.stop().await;
}

#[tokio::test(start_paused = true)]
async fn requests_a_kept_peer_sends_during_the_check_are_answered_at_go_live() {
    requests_and_pex_during_the_check(false).await;
}

#[tokio::test(start_paused = true)]
async fn a_kept_peer_of_a_private_torrent_names_no_peer_by_pex_during_the_check() {
    requests_and_pex_during_the_check(true).await;
}

// A peer that connects over TCP while the metadata hook runs, from a port
// it does not listen on, and says during the check where it listens, is on
// the torrent's list there while the check is still held: a save names it
// where it listens (libtorrent `bt_peer_connection::on_extended_handshake`,
// into `peer_list::update_peer_port`).
#[tokio::test(start_paused = true)]
async fn a_kept_incoming_peer_says_during_the_check_where_it_listens() {
    use crate::{
        peer_info_reader::tests::{MockPeer, metadata},
        peer_protocol::{
            Message,
            extended::{ExtendedMessage, handshake::ExtendedHandshake},
        },
    };

    let (info, hashes) = metadata(10);
    let v1 = hashes.v1.unwrap();
    let source: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
    let from: std::net::SocketAddr = "10.0.0.1:50000".parse().unwrap();
    let listen: std::net::SocketAddr = "10.0.0.1:7000".parse().unwrap();
    let dir = TempDir::with_prefix("kept_says_where_it_listens").unwrap();
    let (session, mut dials) = dialling(&dir).await;
    let _held = holding_checks(&session).await;
    let (hook, learned, answer) = crate::test_support::gated_hook();
    let add = fetching(
        &session,
        hashes,
        AddTorrentOptions {
            initial_peers: Some(vec![source]),
            metadata_hook: Some(hook),
            ..in_memory()
        },
    )
    .await;
    let (_, stream) = dials.recv().await.unwrap();
    let mut source_peer = MockPeer::greet(stream, hashes).await;
    source_peer
        .send_extended_handshake(u32::try_from(info.len()).unwrap())
        .await;
    let (_, piece) = source_peer.read_until_metadata_request().await;
    source_peer.send_piece(&info, piece.unwrap()).await;
    learned.await.unwrap();

    // It connects while the hook runs.
    let Some(super::Target::Fetching(magnet)) = session.db.read().target_of(v1) else {
        panic!("the fetch is not registered");
    };
    let (checked, theirs) = incoming(&from.to_string(), v1);
    let slot = session.connection_slots.try_accept().unwrap();
    session.hand_to_fetch(&magnet, checked, slot, None);
    let mut peer = MockPeer::answered(theirs).await;
    let _ = answer.send(Ok(crate::AfterMetadata {
        output_folder: dir.path().into(),
        ..Default::default()
    }));
    let handle = add.await.unwrap().unwrap().into_handle().unwrap();
    assert!(handle.is_checking());
    while handle.shared.fetch_connections.len() < 2 {
        tokio::task::yield_now().await;
    }
    assert!(!handle.resume_peers().unwrap().peers.contains(&listen));

    let mut handshake = ExtendedHandshake::new();
    handshake.p = Some(7000);
    peer.send(Message::Extended(ExtendedMessage::Handshake(handshake)))
        .await;
    while !handle.resume_peers().unwrap().peers.contains(&listen) {
        tokio::task::yield_now().await;
    }
    assert!(handle.is_checking());
    assert!(handle.live().is_none());
    session.stop().await;
}
