// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::{
    io::{self, IoSlice},
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};

use futures::FutureExt;
use tempfile::TempDir;

use crate::{
    ConnectionOptions, Error, ListenerMode, ListenerOptions, Session, SessionOptions,
    network::{
        BoxAsyncReadVectored, BoxAsyncWrite, BoxFuture, DatagramSocket, SocketFactory,
        StreamListener,
    },
    stream_connect::Transports,
};

struct Watched(Arc<dyn DatagramSocket>);

impl DatagramSocket for Watched {
    fn bind_addr(&self) -> SocketAddr {
        self.0.bind_addr()
    }
    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, io::Result<(usize, SocketAddr)>> {
        self.0.recv_from(buf)
    }
    fn send_to<'a>(
        &'a self,
        buf: &'a [u8],
        target: SocketAddr,
    ) -> BoxFuture<'a, io::Result<usize>> {
        self.0.send_to(buf, target)
    }
    fn poll_send_to(
        &self,
        cx: &mut Context<'_>,
        buf: &[u8],
        target: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        self.0.poll_send_to(cx, buf, target)
    }
    fn poll_send_to_vectored(
        &self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
        target: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        self.0.poll_send_to_vectored(cx, bufs, target)
    }
    fn link_mtu(&self) -> Option<u16> {
        self.0.link_mtu()
    }
    fn shutdown(&self) -> BoxFuture<'_, io::Result<()>> {
        self.0.shutdown()
    }
}

struct Bound {
    requested: SocketAddr,
    receive_buffer: usize,
    socket: Weak<Watched>,
}

#[derive(Default)]
struct Factory {
    reject_utp: bool,
    utp_attempts: AtomicUsize,
    tcp_attempts: AtomicUsize,
    listeners: AtomicUsize,
    bound: Mutex<Vec<Bound>>,
}

impl SocketFactory for Factory {
    fn i2p(&self) -> Option<Arc<dyn crate::network::I2pEndpoint>> {
        None
    }

    fn connect_tcp<'a>(
        &'a self,
        _: SocketAddr,
    ) -> BoxFuture<'a, io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
        self.tcp_attempts.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Err(io::ErrorKind::Unsupported.into()) })
    }
    fn listen_tcp<'a>(
        &'a self,
        _: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
        self.listeners.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Err(io::ErrorKind::Unsupported.into()) })
    }
    fn bind_udp<'a>(&'a self, _: SocketAddr) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(async { crate::test_support::udp_at((Ipv4Addr::LOCALHOST, 0).into()).await })
    }
    fn bind_utp<'a>(
        &'a self,
        requested: SocketAddr,
        receive_buffer: usize,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        self.utp_attempts.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            if self.reject_utp {
                return Err(io::ErrorKind::Unsupported.into());
            }
            let inner = crate::test_support::sockets()
                .bind_utp((Ipv4Addr::LOCALHOST, 0).into(), receive_buffer)
                .await?;
            let socket = Arc::new(Watched(inner));
            self.bound.lock().unwrap().push(Bound {
                requested,
                receive_buffer,
                socket: Arc::downgrade(&socket),
            });
            Ok(socket as Arc<dyn DatagramSocket>)
        })
    }
}

fn options(
    factory: &Arc<Factory>,
    enable_utp: Option<bool>,
    listen: bool,
    enable_tcp: bool,
) -> SessionOptions {
    SessionOptions {
        dht: None,
        persistence: None,
        disable_trackers: true,
        disable_local_service_discovery: true,
        ipv4_only: true,
        connections_limit: 4,
        listen: listen.then(|| ListenerOptions {
            mode: ListenerMode::UtpOnly,
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            ..Default::default()
        }),
        connect: Some(ConnectionOptions {
            enable_tcp,
            enable_utp,
            ..Default::default()
        }),
        socket_factory: factory.clone(),
        ..crate::test_support::session_options()
    }
}

#[tokio::test]
async fn explicit_outgoing_utp_owns_one_factory_socket_without_advertising_a_listener()
-> anyhow::Result<()> {
    let directory = TempDir::new()?;
    let factory = Arc::new(Factory::default());
    let session = Session::new_with_opts(
        directory.path().into(),
        options(&factory, Some(true), false, false),
    )
    .await?;
    assert_eq!(factory.utp_attempts.load(Ordering::Relaxed), 1);
    assert_eq!(factory.listeners.load(Ordering::Relaxed), 0);
    assert_eq!(factory.tcp_attempts.load(Ordering::Relaxed), 0);
    assert_eq!(session.listen_addr(), None);
    assert_eq!(session.ssl_listen_addr(), None);
    assert_eq!(session.announce_port(), None);
    assert!(!session.listens_utp());
    assert_eq!(session.utp_sockets.len(), 1);
    let retained = session.utp_sockets[0].0.clone();
    retained.stats().packets_lost.store(4, Ordering::Relaxed);
    assert_eq!(session.stats_snapshot().utp.packets_lost, 4);
    let socket = {
        let bound = factory.bound.lock().unwrap();
        assert_eq!(bound.len(), 1);
        assert_eq!(bound[0].requested, (Ipv4Addr::UNSPECIFIED, 0).into());
        assert_eq!(
            bound[0].receive_buffer,
            crate::udp_options::receive_buffer_for(4)
        );
        bound[0].socket.clone()
    };
    assert!(socket.upgrade().is_some());
    session.stop().await;
    assert!(
        socket.upgrade().is_none(),
        "outgoing transport survived joined stop"
    );
    assert_eq!(retained.stats().snapshot().packets_lost, 4);
    Ok(())
}

#[tokio::test]
async fn legacy_and_disabled_outgoing_utp_do_not_bind_an_unsupported_factory() -> anyhow::Result<()>
{
    for policy in [None, Some(false)] {
        let directory = TempDir::new()?;
        let factory = Arc::new(Factory {
            reject_utp: true,
            ..Default::default()
        });
        let session = Session::new_with_opts(
            directory.path().into(),
            options(&factory, policy, false, true),
        )
        .await?;
        assert_eq!(factory.utp_attempts.load(Ordering::Relaxed), 0);
        assert!(session.utp_sockets.is_empty());
        session.stop().await;
    }
    Ok(())
}

#[tokio::test]
async fn explicit_outgoing_utp_bind_failure_fails_a_session_without_tcp() -> anyhow::Result<()> {
    let directory = TempDir::new()?;
    let factory = Arc::new(Factory {
        reject_utp: true,
        ..Default::default()
    });
    let result = Session::new_with_opts(
        directory.path().into(),
        options(&factory, Some(true), false, false),
    )
    .await;
    assert!(result.is_err());
    assert_eq!(factory.utp_attempts.load(Ordering::Relaxed), 1);
    assert_eq!(factory.tcp_attempts.load(Ordering::Relaxed), 0);
    assert_eq!(factory.listeners.load(Ordering::Relaxed), 0);
    assert!(factory.bound.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn explicit_outgoing_utp_bind_failure_leaves_a_tcp_session_running() -> anyhow::Result<()> {
    let directory = TempDir::new()?;
    let factory = Arc::new(Factory {
        reject_utp: true,
        ..Default::default()
    });
    let session = Session::new_with_opts(
        directory.path().into(),
        options(&factory, Some(true), false, true),
    )
    .await?;
    assert_eq!(factory.utp_attempts.load(Ordering::Relaxed), 1);
    assert!(session.utp_sockets.is_empty());
    assert!(factory.bound.lock().unwrap().is_empty());
    session.stop().await;
    Ok(())
}

#[tokio::test]
async fn disabling_outgoing_utp_keeps_its_incoming_listener() -> anyhow::Result<()> {
    let directory = TempDir::new()?;
    let factory = Arc::new(Factory::default());
    let session = Session::new_with_opts(
        directory.path().into(),
        options(&factory, Some(false), true, true),
    )
    .await?;
    assert!(session.listen_addr().is_some());
    assert!(session.listens_utp());
    assert_eq!(factory.utp_attempts.load(Ordering::Relaxed), 1);
    let result = session
        .connector
        .connect((Ipv4Addr::LOCALHOST, 9).into(), Transports::Utp)
        .await;
    assert!(matches!(result, Err(Error::ConnectDisabled)));
    assert_eq!(
        session.connector.stats().kinds[crate::ConnectionKind::Utp]
            .snapshot()
            .v4
            .attempts,
        0
    );
    assert_eq!(factory.tcp_attempts.load(Ordering::Relaxed), 0);
    session.stop().await;
    Ok(())
}

#[tokio::test]
async fn legacy_and_enabled_outgoing_utp_reuse_the_incoming_socket() -> anyhow::Result<()> {
    for policy in [None, Some(true)] {
        let directory = TempDir::new()?;
        let factory = Arc::new(Factory::default());
        let session = Session::new_with_opts(
            directory.path().into(),
            options(&factory, policy, true, true),
        )
        .await?;
        let peer = crate::test_support::loopback_udp().await;
        let mut connect = Box::pin(session.connector.connect(peer.bind_addr(), Transports::Utp));
        assert!(connect.as_mut().now_or_never().is_none());
        assert_eq!(
            session.connector.stats().kinds[crate::ConnectionKind::Utp]
                .snapshot()
                .v4
                .attempts,
            1
        );
        assert_eq!(factory.utp_attempts.load(Ordering::Relaxed), 1);
        assert_eq!(session.utp_sockets.len(), 1);
        assert_eq!(factory.tcp_attempts.load(Ordering::Relaxed), 0);
        drop(connect);
        session.stop().await;
    }
    Ok(())
}

/// The kernel's sockets, with the uTP sockets bound and TCP connects made
/// through it counted.
#[derive(Default)]
struct Counted {
    utp_binds: AtomicUsize,
    tcp_connects: AtomicUsize,
}

impl SocketFactory for Counted {
    fn i2p(&self) -> Option<Arc<dyn crate::network::I2pEndpoint>> {
        None
    }

    fn connect_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
        self.tcp_connects.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move { crate::test_support::sockets().connect_tcp(addr).await })
    }
    fn listen_tcp<'a>(
        &'a self,
        _: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
        Box::pin(async { Err(io::ErrorKind::Unsupported.into()) })
    }
    fn bind_udp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(async move { crate::test_support::sockets().bind_udp(addr).await })
    }
    fn bind_utp<'a>(
        &'a self,
        _: SocketAddr,
        receive_buffer: usize,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        self.utp_binds.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            crate::test_support::sockets()
                .bind_utp((Ipv4Addr::LOCALHOST, 0).into(), receive_buffer)
                .await
        })
    }
}

// An outgoing uTP socket asked for on demand is not bound with the
// session, and the first dial over uTP binds it through the factory and
// sends its SYN.
#[tokio::test]
async fn an_on_demand_outgoing_utp_socket_is_bound_by_the_first_utp_dial() -> anyhow::Result<()> {
    let directory = TempDir::new()?;
    let factory = Arc::new(Counted::default());
    let session = Session::new_with_opts(
        directory.path().into(),
        SessionOptions {
            dht: None,
            persistence: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            ipv4_only: true,
            connections_limit: 4,
            listen: None,
            connect: Some(ConnectionOptions {
                enable_tcp: true,
                enable_utp: Some(true),
                utp_on_demand: true,
                ..Default::default()
            }),
            socket_factory: factory.clone(),
            ..crate::test_support::session_options()
        },
    )
    .await?;
    assert_eq!(factory.utp_binds.load(Ordering::Relaxed), 0);
    assert!(!session.uses_utp());
    let peer = crate::test_support::loopback_udp().await;
    let mut connect = Box::pin(session.connector.connect(peer.bind_addr(), Transports::Utp));
    let mut datagram = [0u8; 1500];
    let (len, _) = tokio::select! {
        received = peer.recv_from(&mut datagram) => received?,
        connected = &mut connect => panic!("the dial ended before its SYN: {:?}", connected.err()),
    };
    assert!(len >= 20);
    assert_eq!(datagram[0] >> 4, 4, "a uTP SYN");
    assert_eq!(factory.utp_binds.load(Ordering::Relaxed), 1);
    assert!(session.uses_utp());
    assert_eq!(factory.tcp_connects.load(Ordering::Relaxed), 0);
    drop(connect);
    session.stop().await;
    Ok(())
}

/// A magnet of a seeded torrent fetched over `mode` from that one seed and
/// downloaded in full; returns the downloading session.
async fn magnet_downloaded_over(name: &str, mode: ListenerMode) -> anyhow::Result<Arc<Session>> {
    use anyhow::Context as _;
    let t = crate::tests::embedder_util::TestTorrent::new(name, 64 * 1024, 16 * 1024).await?;
    let listen = |mode| ListenerOptions {
        mode,
        listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
        ..Default::default()
    };
    let seeder = Session::new_with_opts(
        t.dir.path().into(),
        SessionOptions {
            listen: Some(listen(mode)),
            ..crate::tests::embedder_util::isolated_session_opts(false)
        },
    )
    .await?;
    seeder
        .add_torrent(
            crate::AddTorrent::from_bytes(t.torrent.clone()),
            Some(crate::AddTorrentOptions {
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
    let seed = seeder.listen_addr().context("seeder is not listening")?;

    let utp = matches!(mode, ListenerMode::UtpOnly);
    let out = TempDir::new()?;
    let client = Session::new_with_opts(
        out.path().into(),
        SessionOptions {
            listen: utp.then(|| listen(ListenerMode::UtpOnly)),
            connect: Some(ConnectionOptions {
                enable_tcp: !utp,
                ..Default::default()
            }),
            ..crate::tests::embedder_util::isolated_session_opts(false)
        },
    )
    .await?;
    let parsed = crate::core::torrent_metainfo::torrent_from_bytes(&t.torrent)?;
    let magnet = crate::core::magnet::Magnet::from_id20(
        parsed.info_hashes.v1.context("a v1 torrent")?,
        Vec::new(),
        None,
    )
    .to_string();
    client
        .add_torrent(
            crate::AddTorrent::Url((&magnet).into()),
            Some(crate::AddTorrentOptions {
                initial_peers: Some(vec![seed]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?
        .wait_until_completed()
        .await?;
    seeder.stop().await;
    drop(out);
    Ok(client)
}

// A magnet's connection to its one seed over uTP is made by the metadata
// fetch, runs on a uTP thread from its handshake on, and is taken up by the
// torrent there once the metadata is in: counted once where it first ran,
// and once more as carried over onto a uTP thread.
#[tokio::test(flavor = "multi_thread")]
async fn a_magnets_kept_utp_connection_runs_on_a_utp_thread_through_its_fetch_and_after()
-> anyhow::Result<()> {
    let client = magnet_downloaded_over("kept_utp_on_its_thread", ListenerMode::UtpOnly).await?;
    let [_, outgoing, _] = client.on_utp_threads();
    assert!(
        outgoing > 0,
        "the fetch's connection ran off the uTP threads"
    );
    assert!(
        client.resumed_on_utp_threads() > 0,
        "the torrent took the fetch's connection up off the uTP threads"
    );
    client.stop().await;
    Ok(())
}

/// The keepalives a magnet's session writes, over `mode`, to the one seed
/// whose connection its fetch kept while the torrent's check is held, off
/// the uTP threads and on one, once one has been written.
async fn kept_keepalives_over(name: &str, mode: ListenerMode) -> anyhow::Result<[usize; 2]> {
    use anyhow::Context as _;
    let t = crate::tests::embedder_util::TestTorrent::new(name, 64 * 1024, 16 * 1024).await?;
    let listen = |mode| ListenerOptions {
        mode,
        listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
        ..Default::default()
    };
    let seeder = Session::new_with_opts(
        t.dir.path().into(),
        SessionOptions {
            listen: Some(listen(mode)),
            ..crate::tests::embedder_util::isolated_session_opts(false)
        },
    )
    .await?;
    seeder
        .add_torrent(
            crate::AddTorrent::from_bytes(t.torrent.clone()),
            Some(crate::AddTorrentOptions {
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
    let seed = seeder.listen_addr().context("seeder is not listening")?;
    // The count is the process's, by address: an earlier session at the
    // seeder's address, in this process, may have counted some already.
    let before =
        crate::peer_info_reader::keepalives_by_thread(crate::peer_handle::PeerHandle::from(seed));

    let utp = matches!(mode, ListenerMode::UtpOnly);
    let out = TempDir::new()?;
    let client = Session::new_with_opts(
        out.path().into(),
        SessionOptions {
            listen: utp.then(|| listen(ListenerMode::UtpOnly)),
            connect: Some(ConnectionOptions {
                enable_tcp: !utp,
                // A keepalive is written soon after the connection is kept.
                peer_opts: Some(crate::peer_connection::PeerConnectionOptions {
                    keep_alive_interval: Some(std::time::Duration::from_millis(10)),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..crate::tests::embedder_util::isolated_session_opts(false)
        },
    )
    .await?;
    // Every turn of the client's checks held, so the torrent's check waits
    // and the fetch's connection stays kept.
    let checks = client.concurrent_initialize_semaphore.clone();
    let all = u32::try_from(checks.available_permits())?;
    let held = checks.acquire_many_owned(all).await?;
    let parsed = crate::core::torrent_metainfo::torrent_from_bytes(&t.torrent)?;
    let magnet = crate::core::magnet::Magnet::from_id20(
        parsed.info_hashes.v1.context("a v1 torrent")?,
        Vec::new(),
        None,
    )
    .to_string();
    let handle = client
        .add_torrent(
            crate::AddTorrent::Url((&magnet).into()),
            Some(crate::AddTorrentOptions {
                initial_peers: Some(vec![seed]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    anyhow::ensure!(handle.shared.fetch_connections.is_keeping());
    let written = loop {
        let now = crate::peer_info_reader::keepalives_by_thread(
            crate::peer_handle::PeerHandle::from(seed),
        );
        let written = [now[0] - before[0], now[1] - before[1]];
        if written.iter().sum::<usize>() > 0 {
            break written;
        }
        tokio::task::yield_now().await;
    };
    drop(held);
    drop(handle);
    client.stop().await;
    seeder.stop().await;
    Ok(written)
}

// A uTP connection the fetch kept is written its keepalives on its uTP
// thread while the torrent checks, and a TCP one's off the uTP threads.
#[tokio::test(flavor = "multi_thread")]
async fn a_kept_connections_keepalives_are_written_on_its_streams_thread() -> anyhow::Result<()> {
    let [off, on] = kept_keepalives_over("kept_keepalive_utp", ListenerMode::UtpOnly).await?;
    assert_eq!(
        off, 0,
        "a uTP connection's keepalive was written off its uTP thread"
    );
    assert!(on > 0);
    let [off, on] = kept_keepalives_over("kept_keepalive_tcp", ListenerMode::TcpOnly).await?;
    assert!(off > 0);
    assert_eq!(
        on, 0,
        "a TCP connection's keepalive was written on a uTP thread"
    );
    Ok(())
}

// Over TCP nothing of the fetch's connection runs on a uTP thread.
#[tokio::test(flavor = "multi_thread")]
async fn a_magnets_kept_tcp_connection_runs_off_the_utp_threads() -> anyhow::Result<()> {
    let client = magnet_downloaded_over("kept_tcp_off_utp", ListenerMode::TcpOnly).await?;
    assert_eq!(client.on_utp_threads(), [0; 3]);
    assert_eq!(client.resumed_on_utp_threads(), 0);
    client.stop().await;
    Ok(())
}
