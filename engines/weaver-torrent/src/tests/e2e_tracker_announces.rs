// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::{
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use anyhow::Context;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

use crate::{
    AddTorrent, AddTorrentOptions, AnnounceOk, BF, CreateTorrentOptions, FilePriority,
    ListenerMode, ListenerOptions, Session, SessionOptions, TrackerAnnounce, create_torrent,
    spawn_utils::BlockingSpawner,
    storage::StorageFactory,
    tests::{
        embedder_util::{MemoryStorageFactory, TestTorrent, isolated_session_opts},
        test_util::{create_default_random_dir_with_torrents, setup_test_logging},
    },
};

/// Tiers of trackers the operator named: the test trackers listen on
/// loopback.
pub(super) fn named<S: AsRef<str>>(tiers: Vec<Vec<S>>) -> Vec<Vec<crate::tracker::Tracker>> {
    tiers
        .iter()
        .map(|tier| {
            tier.iter()
                .map(|u| crate::tracker::Tracker::operator(url::Url::parse(u.as_ref()).unwrap()))
                .collect()
        })
        .collect()
}

/// The next HTTP request to the tracker, unanswered, and its `event`.
async fn read_announce(listener: &TcpListener) -> anyhow::Result<(TcpStream, Option<String>)> {
    let (conn, query) = read_announce_query(listener).await?;
    let event = param(&query, "event").map(str::to_owned);
    Ok((conn, event))
}

/// One parameter of an announce's query string.
pub(crate) fn param<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    query
        .split('&')
        .find_map(|kv| kv.strip_prefix(key)?.strip_prefix('='))
}

/// The next HTTP request to the tracker, unanswered, and its query string.
pub(crate) async fn read_announce_query(
    listener: &TcpListener,
) -> anyhow::Result<(TcpStream, String)> {
    let (mut conn, _) = listener.accept().await?;
    let query = read_query(&mut conn).await?;
    Ok((conn, query))
}

/// The next announce a tracker that serves until its listener fails hears:
/// a connection that closes, or sends no announce, before its query is read
/// is passed over. Only an error accepting a connection ends it.
pub(crate) async fn next_announce(listener: &TcpListener) -> std::io::Result<(TcpStream, String)> {
    loop {
        let (mut conn, _) = listener.accept().await?;
        if let Ok(query) = read_query(&mut conn).await {
            return Ok((conn, query));
        }
    }
}

/// The query string of the HTTP request `conn` sends.
async fn read_query(conn: &mut TcpStream) -> anyhow::Result<String> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 1024];
    while !buf.array_windows::<4>().any(|w| w == b"\r\n\r\n") {
        let n = conn.read(&mut chunk).await?;
        anyhow::ensure!(n > 0, "connection closed before the request was read");
        buf.extend_from_slice(&chunk[..n]);
    }
    let request = String::from_utf8(buf)?;
    let path = request.split(' ').nth(1).context("no request path")?;
    Ok(path.split_once('?').context("no query")?.1.to_owned())
}

pub(crate) async fn respond(conn: TcpStream, body: &str) -> anyhow::Result<()> {
    respond_bytes(conn, body.as_bytes()).await
}

pub(crate) async fn respond_bytes(mut conn: TcpStream, body: &[u8]) -> anyhow::Result<()> {
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    conn.write_all(head.as_bytes()).await?;
    conn.write_all(body).await?;
    Ok(())
}

/// A tracker answer listing one IPv4 peer, compact (BEP 23).
pub(crate) fn answer_with_peer(peer: SocketAddr) -> anyhow::Result<Vec<u8>> {
    let SocketAddr::V4(peer) = peer else {
        anyhow::bail!("{peer} is not IPv4");
    };
    let mut body = b"d8:intervali1800e5:peers6:".to_vec();
    body.extend_from_slice(&peer.ip().octets());
    body.extend_from_slice(&peer.port().to_be_bytes());
    body.push(b'e');
    Ok(body)
}

pub(crate) fn tracker_session_opts() -> anyhow::Result<SessionOptions> {
    Ok(SessionOptions {
        disable_trackers: false,
        http_client: Some(crate::test_support::loopback()),
        ..isolated_session_opts(false)
    })
}

/// A bound no test reaches.
const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// [`tracker_session_opts`] with no real-time bound on an announce's
/// answer: one a test holds unanswered stays out, neither given up by its
/// receive nor its completion timeout, until the test answers or drops it.
fn held_answer_session_opts() -> anyhow::Result<SessionOptions> {
    Ok(SessionOptions {
        tracker_receive_timeout: Some(DAY),
        tracker_completion_timeout: Some(DAY),
        ..tracker_session_opts()?
    })
}

/// [`held_answer_session_opts`] with no real-time bound on a `stopped`
/// announce either: a session's stop, and its `stopped` announces going
/// idle, then mean its trackers answered every `stopped` it sent, so a
/// tracker that notes each announce before it answers has noted them all.
/// A `stopped` a test holds unanswered is not given up while the test
/// works, so the presence that waits for it is not let go early.
fn answered_stop_session_opts() -> anyhow::Result<SessionOptions> {
    Ok(SessionOptions {
        tracker_stopped_timeout: Some(DAY),
        ..held_answer_session_opts()?
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn test_resumed_torrent_announces_only_this_runs_bytes() -> anyhow::Result<()> {
    setup_test_logging();
    const PIECE_LENGTH: u32 = 1024;
    const PIECES: usize = 10;
    const HAVE: usize = 4;
    let t = TestTorrent::new(
        "test_resumed_announces",
        PIECES * PIECE_LENGTH as usize,
        PIECE_LENGTH,
    )
    .await?;
    let (_seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);

    // Resumed with the first 40 % verified and every file selected.
    let mut have = BF::from_boxed_slice(vec![0u8; PIECES.div_ceil(8)].into_boxed_slice());
    for p in 0..HAVE {
        have.set(p, true);
    }
    let out = TempDir::with_prefix("test_resumed_announces_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url]),
                checkpoint: Some(crate::Checkpoint::pieces(have)),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;

    let missing = ((PIECES - HAVE) * PIECE_LENGTH as usize).to_string();
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "downloaded"), Some("0"));
    assert_eq!(param(&query, "uploaded"), Some("0"));
    assert_eq!(param(&query, "left"), Some(missing.as_str()));
    // The tracker hands out the seeder: only now can anything be fetched.
    respond_bytes(conn, &answer_with_peer(seeder_addr)?).await?;

    // Finishing during the run sends `completed` at once.
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    assert_eq!(param(&query, "downloaded"), Some(missing.as_str()));
    assert_eq!(param(&query, "left"), Some("0"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    // Its answer is taken in: a tracker still waiting is owed no `stopped`.
    announce_ended(&handle, |l| l.result.is_ok()).await?;

    // The run's counters, as it ended, go out with `stopped`.
    session.pause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "downloaded"), Some(missing.as_str()));
    assert_eq!(param(&query, "left"), Some("0"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

/// The `port` of the `started` announce a session makes for a new torrent.
async fn started_port(opts: SessionOptions) -> anyhow::Result<(String, Option<u16>)> {
    started_port_after(opts, |_| {}).await
}

/// The `port` of the `started` announce a session makes for a new torrent
/// added after `before` has run on the session.
pub(crate) async fn started_port_after(
    opts: SessionOptions,
    before: impl FnOnce(&Session),
) -> anyhow::Result<(String, Option<u16>)> {
    started_port_at(opts, Ipv4Addr::LOCALHOST.into(), before).await
}

/// [`started_port_after`], with the tracker listening on `tracker_ip`.
pub(crate) async fn started_port_at(
    opts: SessionOptions,
    tracker_ip: std::net::IpAddr,
    before: impl FnOnce(&Session),
) -> anyhow::Result<(String, Option<u16>)> {
    let t = TestTorrent::new("test_announced_port", 2048, 1024).await?;
    let tracker = TcpListener::bind((tracker_ip, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix("test_announced_port_out")?;
    let session = Session::new_with_opts(out.path().into(), opts).await?;
    before(&session);
    session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    let port = param(&query, "port").context("no port")?.to_owned();
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok((port, session.listen_addr().map(|a| a.port())))
}

#[tokio::test(flavor = "multi_thread")]
async fn test_announced_port_is_the_one_the_session_listens_on() -> anyhow::Result<()> {
    setup_test_logging();

    // No listener: port 1, as libtorrent announces it, never port 0, which
    // a tracker may refuse.
    let (port, listening) = started_port(tracker_session_opts()?).await?;
    assert_eq!(listening, None);
    assert_eq!(port, "1");

    // A listener: its port.
    let (port, listening) = started_port(SessionOptions {
        listen: Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: (Ipv4Addr::UNSPECIFIED, 0).into(),
            ..Default::default()
        }),
        ..tracker_session_opts()?
    })
    .await?;
    let listening = listening.context("the session listens")?;
    assert_eq!(port, listening.to_string());
    Ok(())
}

/// A transport that forwards a port to the session's peer listener, and
/// tells the listener so with the reports it was made with; every other
/// listener and dial is a plain loopback socket. With an address, the peer
/// listener shows that address as its own, as one on an interface the
/// session announces from does; it still listens on loopback.
struct Forwarding(
    std::sync::Mutex<Option<crate::upnp::PortMapReceiver>>,
    Option<std::net::IpAddr>,
);

struct ForwardedListener {
    listener: TcpListener,
    reports: std::sync::Mutex<Option<crate::upnp::PortMapReceiver>>,
    shown: Option<std::net::IpAddr>,
}

impl crate::network::StreamListener for ForwardedListener {
    fn local_addr(&self) -> SocketAddr {
        let local = self.listener.local_addr().unwrap();
        self.shown
            .map_or(local, |ip| SocketAddr::new(ip, local.port()))
    }

    fn accept<'a>(
        &'a self,
    ) -> crate::network::BoxFuture<
        'a,
        std::io::Result<(
            SocketAddr,
            crate::network::BoxAsyncReadVectored,
            crate::network::BoxAsyncWrite,
        )>,
    > {
        Box::pin(async move {
            let (stream, peer) = self.listener.accept().await?;
            let (read, write) = stream.into_split();
            Ok((
                peer,
                Box::new(read) as crate::network::BoxAsyncReadVectored,
                Box::new(write) as crate::network::BoxAsyncWrite,
            ))
        })
    }

    fn port_mappings(&self) -> Option<crate::upnp::PortMapReceiver> {
        self.reports.lock().unwrap().take()
    }
}

impl Forwarding {
    fn listener(
        reports: Option<crate::upnp::PortMapReceiver>,
        addr: SocketAddr,
        shown: Option<std::net::IpAddr>,
    ) -> crate::network::BoxFuture<'static, std::io::Result<Box<dyn crate::network::StreamListener>>>
    {
        Box::pin(async move {
            let listener =
                TcpListener::bind(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), addr.port())).await?;
            Ok(Box::new(ForwardedListener {
                listener,
                reports: std::sync::Mutex::new(reports),
                shown,
            }) as Box<dyn crate::network::StreamListener>)
        })
    }
}

impl crate::network::SocketFactory for Forwarding {
    fn i2p(&self) -> Option<std::sync::Arc<dyn crate::network::I2pLeg>> {
        None
    }

    fn connect_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> crate::network::BoxFuture<
        'a,
        std::io::Result<(
            crate::network::BoxAsyncReadVectored,
            crate::network::BoxAsyncWrite,
        )>,
    > {
        Box::pin(async move { crate::test_support::tcp(addr).await })
    }

    fn listen_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> crate::network::BoxFuture<'a, std::io::Result<Box<dyn crate::network::StreamListener>>>
    {
        Self::listener(None, addr, None)
    }

    fn listen_peers_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> crate::network::BoxFuture<'a, std::io::Result<Box<dyn crate::network::StreamListener>>>
    {
        Self::listener(self.0.lock().unwrap().take(), addr, self.1)
    }

    fn bind_udp<'a>(
        &'a self,
        _addr: SocketAddr,
    ) -> crate::network::BoxFuture<
        'a,
        std::io::Result<std::sync::Arc<dyn crate::network::DatagramSocket>>,
    > {
        Box::pin(async {
            let socket = crate::test_support::loopback_udp().await;
            Ok(socket)
        })
    }
}

/// A session whose peer listener's transport forwards a port takes it as
/// it takes one its own NAT-PMP mapper got: peers are told it in the
/// extended handshake, but trackers are told the announce port set in the
/// options (libtorrent `session_impl::queue_tracker_request`,
/// session_impl.cpp:1279-1281). When the transport stops forwarding,
/// peers are told the listen port again.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_set_announce_port_is_told_over_a_port_the_transport_forwards() -> anyhow::Result<()>
{
    use crate::upnp::{PortMapped, PortmapProtocol, PortmapTransport, Unmapped};
    use weaver_tunnel::pipe::PortMapFault;
    setup_test_logging();
    const FORWARDED: u16 = 50002;
    const CONFIGURED: u16 = 6881;
    let (reports, received) = tokio::sync::mpsc::unbounded_channel();
    let (forward, mut forwarded) = tokio::sync::mpsc::unbounded_channel();
    reports.send(PortMapped {
        transport: PortmapTransport::NatPmp,
        protocol: PortmapProtocol::Tcp,
        local_port: FORWARDED,
        external_port: Some(FORWARDED),
        external_ip: None,
        error: None,
    })?;
    let opts = SessionOptions {
        listen: Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: (Ipv4Addr::UNSPECIFIED, 0).into(),
            announce_port: Some(CONFIGURED),
            ..Default::default()
        }),
        socket_factory: std::sync::Arc::new(Forwarding(
            std::sync::Mutex::new(Some(received)),
            None,
        )),
        port_map_events: Some(forward),
        ..tracker_session_opts()?
    };
    let t = TestTorrent::new("test_forwarded_port", 2048, 1024).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix("test_forwarded_port_out")?;
    let session = Session::new_with_opts(out.path().into(), opts).await?;
    let report = forwarded.recv().await.context("no forwarded port")?;
    assert_eq!(report.external_port, Some(FORWARDED));
    assert_eq!(session.external_port_of(false, false), Some(FORWARDED));
    assert_eq!(session.announce_port(), Some(CONFIGURED));
    session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "port"), Some(CONFIGURED.to_string().as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    let listening = session.listen_addr().map(|a| a.port());
    assert_ne!(listening, Some(FORWARDED));

    // A report that the transport stopped forwarding hands peers the
    // listen port back.
    reports.send(PortMapped {
        transport: PortmapTransport::NatPmp,
        protocol: PortmapProtocol::Tcp,
        local_port: 0,
        external_port: None,
        external_ip: None,
        error: Some(Unmapped::Tunnel(PortMapFault::NoAnswer)),
    })?;
    let report = forwarded.recv().await.context("no failure report")?;
    assert_eq!(report.external_port, None);
    assert_eq!(session.external_port_of(false, false), listening);
    assert_eq!(session.announce_port(), Some(CONFIGURED));
    Ok(())
}

/// A mapper report that keeps the port it reported and carries an error,
/// as a tunnel's NAT-PMP keeper sends while the gateway's lease stands
/// through a failed renewal, leaves the port trackers are told as it is
/// and brings no early announce. The next announce goes out on a port that
/// does change, and carries it.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_failed_renewal_that_keeps_its_port_brings_no_early_announce() -> anyhow::Result<()>
{
    use crate::upnp::{PortMapped, PortmapProtocol, PortmapTransport, Unmapped};
    use weaver_tunnel::pipe::PortMapFault;
    setup_test_logging();
    const FORWARDED: u16 = 50002;
    const MOVED: u16 = 50003;
    let report = |port: u16, error: Option<Unmapped>| PortMapped {
        transport: PortmapTransport::NatPmp,
        protocol: PortmapProtocol::Tcp,
        local_port: port,
        external_port: Some(port),
        external_ip: Some(Ipv4Addr::new(198, 51, 100, 7).into()),
        error,
    };
    let (reports, received) = tokio::sync::mpsc::unbounded_channel();
    let (forward, mut forwarded) = tokio::sync::mpsc::unbounded_channel();
    reports.send(report(FORWARDED, None))?;
    let opts = SessionOptions {
        listen: Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: (Ipv4Addr::UNSPECIFIED, 0).into(),
            ..Default::default()
        }),
        // A listener on every interface announces its port.
        socket_factory: std::sync::Arc::new(Forwarding(
            std::sync::Mutex::new(Some(received)),
            Some(Ipv4Addr::UNSPECIFIED.into()),
        )),
        port_map_events: Some(forward),
        ..tracker_session_opts()?
    };
    let t = TestTorrent::new("test_failed_renewal_port", 2048, 1024).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix("test_failed_renewal_port_out")?;
    let session = Session::new_with_opts(out.path().into(), opts).await?;
    forwarded.recv().await.context("no forwarded port")?;
    assert_eq!(session.announce_port(), Some(FORWARDED));
    session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "port"), Some(FORWARDED.to_string().as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;

    // The failed renewal is heard: the told port does not move, so the
    // announce loop, which wakes on a change of it, is not woken.
    let mut told = session.announce_port_changes();
    told.borrow_and_update();
    reports.send(report(
        FORWARDED,
        Some(Unmapped::Tunnel(PortMapFault::NoAnswer)),
    ))?;
    let heard = forwarded.recv().await.context("no failure report")?;
    assert_eq!(heard.external_port, Some(FORWARDED));
    assert!(heard.error.is_some());
    assert!(!told.has_changed()?, "the told port did not change");
    assert_eq!(session.announce_port(), Some(FORWARDED));

    // A port that does move brings the next announce, before the 1800 s
    // interval: it is the first since `started`, and carries the new port.
    reports.send(report(MOVED, None))?;
    forwarded.recv().await.context("no moved port")?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), None);
    assert_eq!(param(&query, "port"), Some(MOVED.to_string().as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

/// The query of the `started` announce a session makes for a public
/// torrent.
async fn started_query(opts: SessionOptions) -> anyhow::Result<String> {
    let t = TestTorrent::new("test_announce_addresses", 2048, 1024).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix("test_announce_addresses_out")?;
    let session = Session::new_with_opts(out.path().into(), opts).await?;
    session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                tracker_tiers: Some(named(vec![vec![url]])),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(query)
}

fn assert_names_no_address(query: &str) {
    for key in ["ip", "ipv4", "ipv6"] {
        assert_eq!(param(query, key), None, "{key} in {query}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_an_announce_names_no_address_on_a_session_listening_on_every_interface()
-> anyhow::Result<()> {
    setup_test_logging();
    let query = started_query(SessionOptions {
        listen: Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: (Ipv4Addr::UNSPECIFIED, 0).into(),
            ..Default::default()
        }),
        ..tracker_session_opts()?
    })
    .await?;
    assert_names_no_address(&query);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_an_announce_names_no_address_on_a_socket_factory_bound_to_a_source()
-> anyhow::Result<()> {
    setup_test_logging();
    let factory = std::sync::Arc::new(super::e2e_socket_factory::CountingFactory::default());
    let query = started_query(SessionOptions {
        listen: Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            ..Default::default()
        }),
        socket_factory: factory,
        ..tracker_session_opts()?
    })
    .await?;
    assert_names_no_address(&query);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_partial_selection_announces_what_the_whole_torrent_lacks() -> anyhow::Result<()> {
    setup_test_logging();
    const PIECE_LENGTH: u32 = 1024;
    let dir = create_default_random_dir_with_torrents(3, 4 * PIECE_LENGTH as usize, Some("sel"));
    let torrent = create_torrent(
        crate::SourceReads::AtOnce,
        dir.path(),
        CreateTorrentOptions {
            format: crate::TorrentFormat::V1,
            piece_length: Some(PIECE_LENGTH),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?
    .torrent_bytes();
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);

    let out = TempDir::with_prefix("test_partial_selection_announces_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let _handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url]),
                only_files: Some(vec![1]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;

    // One of three piece-aligned files selected: `left` is still every byte
    // of the torrent, as libtorrent's `torrent::bytes_left` counts it, so
    // finishing the selection never reads as a seed.
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "downloaded"), Some("0"));
    assert_eq!(
        param(&query, "left"),
        Some((3 * 4 * PIECE_LENGTH).to_string().as_str())
    );
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

// libtorrent `torrent::finished` calls `completed` only `if (is_seed())`,
// and `torrent::files_checked` presets `m_complete_sent` only for a torrent added as
// a seed: a run that began short of a seed with nothing wanted still
// completes once it has every piece.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_run_that_began_with_nothing_wanted_completes_once_it_is_a_seed()
-> anyhow::Result<()> {
    setup_test_logging();
    const PIECE_LENGTH: u32 = 1024;
    const LENGTH: usize = 8 * PIECE_LENGTH as usize;
    let t = TestTorrent::new("test_nothing_wanted_completes", LENGTH, PIECE_LENGTH).await?;
    let (_seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);

    let out = TempDir::with_prefix("test_nothing_wanted_completes_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url]),
                file_priorities: Some(vec![FilePriority::Ignored]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;

    // Nothing wanted: the selection is finished as the run begins, the
    // torrent lacks every piece.
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "left"), Some(LENGTH.to_string().as_str()));
    respond_bytes(conn, &answer_with_peer(seeder_addr)?).await?;

    // Wanted now: the torrent becomes a seed and announces `completed` at
    // once, the interval far off.
    handle.set_file_priorities(&[(0, FilePriority::Normal)])?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    assert_eq!(param(&query, "left"), Some("0"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    // Its answer is taken in: a tracker still waiting is owed no `stopped`.
    announce_ended(&handle, |l| l.result.is_ok()).await?;

    // Once: the next announce is the run's `stopped`.
    session.pause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "left"), Some("0"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

// A torrent added as a seed never sends `completed` (libtorrent
// `torrent::files_checked`: "we just added this torrent as a seed").
#[tokio::test(flavor = "multi_thread")]
async fn test_a_torrent_added_as_a_seed_never_completes() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_added_as_seed", 4096, 1024).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);

    let session = Session::new_with_opts(t.dir.path().into(), tracker_session_opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(t.dir.path().to_str().context("utf-8 path")?.to_owned()),
                overwrite: true,
                trackers: Some(vec![url]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;

    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "left"), Some("0"));
    let status = handle.tracker_status().context("a live run has a table")?;
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    // The tracker took `started`, so it is owed `stopped`.
    status.subscribe().wait_for(|a| a[0].last.is_some()).await?;

    // The next announce is the run's `stopped`: no `completed` came between.
    session.pause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "left"), Some("0"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

// Super-seeding changes no announce: libtorrent's tracker requests do not
// read it. A seed added to super-seed announces as one added without it,
// and turning it off and on again sends no announce: the next is `stopped`.
#[tokio::test(flavor = "multi_thread")]
async fn test_super_seeding_changes_no_announce() -> anyhow::Result<()> {
    setup_test_logging();
    let plain = TestTorrent::new("test_announce_not_super_seeding", 4096, 1024).await?;
    let super_seed = TestTorrent::new("test_announce_super_seeding", 4096, 1024).await?;
    let session = Session::new_with_opts(plain.dir.path().into(), tracker_session_opts()?).await?;

    // The query of a torrent's announce, without what names the torrent
    // and its identity.
    fn shape(query: &str) -> Vec<&str> {
        query
            .split('&')
            .filter(|kv| {
                !["info_hash=", "peer_id=", "key="]
                    .iter()
                    .any(|name| kv.starts_with(name))
            })
            .collect()
    }

    let mut started = Vec::new();
    let mut handles = Vec::new();
    for (t, super_seeding) in [(&plain, false), (&super_seed, true)] {
        let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let url = format!("http://{}/announce", tracker.local_addr()?);
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(t.torrent.clone()),
                Some(AddTorrentOptions {
                    output_folder: Some(t.dir.path().to_str().context("utf-8 path")?.to_owned()),
                    overwrite: true,
                    trackers: Some(vec![url]),
                    super_seeding,
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("expected a handle")?;
        let (conn, query) = read_announce_query(&tracker).await?;
        assert_eq!(param(&query, "event"), Some("started"));
        let status = handle.tracker_status().context("a live run has a table")?;
        respond(conn, "d8:intervali1800e5:peers0:e").await?;
        status.subscribe().wait_for(|a| a[0].last.is_some()).await?;
        started.push(query);
        handles.push((handle, tracker));
    }
    assert_eq!(shape(&started[1]), shape(&started[0]));

    let (handle, tracker) = &handles[1];
    assert!(handle.super_seeding());
    handle.set_super_seeding(false);
    handle.set_super_seeding(true);
    session.pause(handle).await?;
    let (conn, query) = read_announce_query(tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "left"), Some("0"));
    assert_eq!(param(&query, "uploaded"), Some("0"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

// A run that finishes its selection short of a seed sends no `completed`
// (libtorrent `torrent::finished` without `is_seed`).
#[tokio::test(flavor = "multi_thread")]
async fn test_a_finished_selection_short_of_a_seed_never_completes() -> anyhow::Result<()> {
    setup_test_logging();
    const PIECE_LENGTH: u32 = 1024;
    const FILE: usize = 4 * PIECE_LENGTH as usize;
    let dir = create_default_random_dir_with_torrents(2, FILE, Some("short_of_seed"));
    let torrent = create_torrent(
        crate::SourceReads::AtOnce,
        dir.path(),
        CreateTorrentOptions {
            format: crate::TorrentFormat::V1,
            piece_length: Some(PIECE_LENGTH),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?
    .torrent_bytes();
    let t = TestTorrent {
        dir,
        torrent,
        content: Vec::new(),
    };
    let (_seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);

    let out = TempDir::with_prefix("test_short_of_seed_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url]),
                file_priorities: Some(vec![FilePriority::Normal, FilePriority::Ignored]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;

    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "left"), Some((2 * FILE).to_string().as_str()));
    respond_bytes(conn, &answer_with_peer(seeder_addr)?).await?;
    handle.wait_until_completed().await?;

    // The selection finished, one file still lacked: the next announce is
    // the run's `stopped`, no `completed` before it.
    session.pause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "left"), Some(FILE.to_string().as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_tracker_announces_follow_the_live_run() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_tracker_announces", 4096, 1024).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);

    let out = TempDir::with_prefix("test_tracker_announces_out")?;
    let session = Session::new_with_opts(
        out.path().into(),
        SessionOptions {
            disable_trackers: false,
            http_client: Some(crate::test_support::loopback()),
            ..isolated_session_opts(false)
        },
    )
    .await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url.clone()]),
                paused: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    handle.wait_until_initialized().await?;
    // Never run: no tracker task, no table.
    assert_eq!(handle.tracker_announces(), Vec::new());

    // First live run: the tracker is listed, then announced to.
    session.unpause(&handle).await?;
    let first = handle.tracker_status().context("a live run has a table")?;
    let listed = first.announces();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].url, url);
    assert_eq!(listed[0].last, None);

    let (conn, event) = read_announce(&tracker).await?;
    assert_eq!(event.as_deref(), Some("started"));
    assert!(handle.tracker_announces()[0].in_flight);
    assert_eq!(session.external_ips(), Vec::<std::net::IpAddr>::new());
    // The answer names our address, 88.89.90.91 (`XYZ[`), compact.
    respond(
        conn,
        "d8:completei3e11:external ip4:XYZ[10:incompletei5e8:intervali1800e5:peers0:e",
    )
    .await?;
    first.subscribe().wait_for(|a| a[0].last.is_some()).await?;
    // The tracker's vote, cast before the row took the answer.
    assert_eq!(
        session.external_ips(),
        [std::net::IpAddr::from(Ipv4Addr::new(88, 89, 90, 91))]
    );
    let answered = handle.tracker_announces();
    assert!(answered[0].next_announce.is_some());
    assert!(!answered[0].in_flight);
    assert_eq!(
        answered[0].last.as_ref().context("answered")?.result,
        Ok(AnnounceOk {
            interval: Duration::from_secs(1800),
            // Named by none, libtorrent's parse_tracker_response default.
            min_interval: Duration::from_secs(30),
            seeders: Some(3),
            leechers: Some(5),
            downloaded: None,
            peers: Vec::new(),
            warning: None,
        })
    );

    // Paused: the task ends and sends `stopped`, whose answer is the row's
    // last outcome; no announce is due while paused.
    session.pause(&handle).await?;
    let (conn, event) = read_announce(&tracker).await?;
    assert_eq!(event.as_deref(), Some("stopped"));
    assert_eq!(handle.tracker_announces()[0].next_announce, None);
    respond(conn, "d8:completei7e8:intervali1800e5:peers0:e").await?;
    first
        .subscribe()
        .wait_for(|a| {
            !a[0].in_flight
                && a[0]
                    .last
                    .as_ref()
                    .is_some_and(|l| l.result.as_ref().is_ok_and(|ok| ok.seeders == Some(7)))
        })
        .await?;
    let answered = handle.tracker_announces();
    assert_eq!(answered[0].next_announce, None);
    assert_eq!(answered[0].fails, 0);

    // Second live run: a new table for the new task, each row keeping the
    // last answer until this run has one.
    session.unpause(&handle).await?;
    let second = handle.tracker_status().context("a live run has a table")?;
    let (_conn, event) = read_announce(&tracker).await?;
    assert_eq!(event.as_deref(), Some("started"));
    assert_eq!(
        handle.tracker_announces(),
        vec![TrackerAnnounce {
            url: url.clone(),
            in_flight: true,
            last: answered[0].last.clone(),
            ..Default::default()
        }]
    );
    assert_eq!(first.announces(), answered);

    // Paused mid-announce: nothing stays in flight, and the last answer
    // stands.
    session.pause(&handle).await?;
    second.subscribe().wait_for(|a| !a[0].in_flight).await?;
    assert_eq!(
        handle.tracker_announces(),
        vec![TrackerAnnounce {
            url,
            last: answered[0].last.clone(),
            ..Default::default()
        }]
    );
    Ok(())
}

// A resumed torrent's tracker reads as it last answered, the `stopped`
// answer of the pause, while `started` is on its way, and takes the
// `started` answer once it lands.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_resumed_tracker_keeps_its_last_answer_until_started_answers() -> anyhow::Result<()>
{
    setup_test_logging();
    let t = TestTorrent::new("test_resumed_tracker_row", 4096, 1024).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix("test_resumed_tracker_row_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url.clone()]),
                paused: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    handle.wait_until_initialized().await?;
    let seeders = |a: &TrackerAnnounce, n: u32| {
        a.last
            .as_ref()
            .is_some_and(|l| l.result.as_ref().is_ok_and(|ok| ok.seeders == Some(n)))
    };

    session.unpause(&handle).await?;
    let first = handle.tracker_status().context("a live run has a table")?;
    let (conn, event) = read_announce(&tracker).await?;
    assert_eq!(event.as_deref(), Some("started"));
    respond(conn, "d8:completei3e8:intervali1800e5:peers0:e").await?;
    first.subscribe().wait_for(|a| seeders(&a[0], 3)).await?;

    // Paused: `stopped` is answered, and the row reads that answer.
    session.pause(&handle).await?;
    let (conn, event) = read_announce(&tracker).await?;
    assert_eq!(event.as_deref(), Some("stopped"));
    respond(conn, "d8:completei7e8:intervali1800e5:peers0:e").await?;
    first
        .subscribe()
        .wait_for(|a| !a[0].in_flight && seeders(&a[0], 7))
        .await?;
    let stopped = handle.tracker_announces()[0].last.clone();

    // Resumed: while `started` waits for its answer, the row is updating
    // and still reads the `stopped` answer.
    session.unpause(&handle).await?;
    let second = handle.tracker_status().context("a live run has a table")?;
    let (conn, event) = read_announce(&tracker).await?;
    assert_eq!(event.as_deref(), Some("started"));
    let row = second
        .subscribe()
        .wait_for(|a| a[0].in_flight)
        .await?
        .clone();
    assert_eq!(row[0].last, stopped);

    // The `started` answer replaces it.
    respond(conn, "d8:completei9e8:intervali1800e5:peers0:e").await?;
    second
        .subscribe()
        .wait_for(|a| !a[0].in_flight && seeders(&a[0], 9))
        .await?;

    session.pause(&handle).await?;
    let (conn, event) = read_announce(&tracker).await?;
    assert_eq!(event.as_deref(), Some("stopped"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

/// A magnet for `torrent`'s hashes, naming nothing else.
pub(super) fn magnet_of(torrent: &[u8]) -> anyhow::Result<String> {
    let hashes = crate::core::torrent_metainfo::torrent_from_bytes(torrent)?.info_hashes;
    Ok(crate::core::magnet::Magnet::of(hashes, None, Vec::new()).to_string())
}

/// This client under a peer id of `byte` alone, which an announce's query
/// names as is.
fn identity_of(byte: u8) -> crate::Identity {
    crate::Identity {
        peer_id: crate::core::hash_id::Id20::new([byte; 20]),
        ..Default::default()
    }
}

/// Adds `magnet` under `identity`, its metadata hook answering `after`,
/// with the tracker's `started` answered with `peer`, which serves the
/// metadata. Returns the torrent and the fetch's announce table.
async fn add_magnet(
    session: &std::sync::Arc<Session>,
    tracker: &TcpListener,
    url: &str,
    magnet: String,
    identity: crate::Identity,
    peer: SocketAddr,
    after: crate::AfterMetadata,
) -> anyhow::Result<(
    crate::torrent_state::ManagedTorrentHandle,
    crate::TrackerStatus,
)> {
    let peer_id = String::from_utf8(identity.peer_id.0.to_vec())?;
    let (table_tx, table_rx) = tokio::sync::oneshot::channel();
    let add = session.add_torrent(
        AddTorrent::from_url(magnet),
        Some(AddTorrentOptions {
            tracker_tiers: Some(named(vec![vec![url]])),
            identity: Some(identity),
            metadata_fetch: Some(table_tx),
            metadata_hook: Some(crate::test_support::answering_hook(after)),
            ..Default::default()
        }),
    );
    let tracker = async {
        let (conn, query) = read_announce_query(tracker).await?;
        assert_eq!(param(&query, "event"), Some("started"));
        assert_eq!(param(&query, "peer_id"), Some(peer_id.as_str()));
        respond_bytes(conn, &answer_with_peer(peer)?).await
    };
    let (added, answered) = tokio::join!(add, tracker);
    answered?;
    let handle = added?.into_handle().context("expected a handle")?;
    Ok((handle, table_rx.await?.trackers.context("trackers are on")?))
}

/// What a magnet's add goes on with in a test: its data in memory.
fn in_memory_after() -> crate::AfterMetadata {
    crate::AfterMetadata {
        storage_factory: Some(MemoryStorageFactory::default().clone_box()),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnets_fetch_and_its_run_are_one_torrent_to_its_tracker() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_magnet_handover", 4096, 1024).await?;
    let (_seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix("test_magnet_handover_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;

    let fetched_as = identity_of(b'f');
    let peer_id = String::from_utf8(fetched_as.peer_id.0.to_vec())?;
    let (handle, table) = add_magnet(
        &session,
        &tracker,
        &url,
        magnet_of(&t.torrent)?,
        fetched_as,
        seeder_addr,
        in_memory_after(),
    )
    .await?;
    handle.wait_until_completed().await?;

    // No second `started` and no `stopped` came before this: the run's
    // first announce is `completed`, from the fetch's task.
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    assert_eq!(param(&query, "peer_id"), Some(peer_id.as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    table
        .subscribe()
        .wait_for(|a| !a[0].in_flight && a[0].last.is_some())
        .await?;
    // One table, the fetch's, read through the run.
    let run_table = handle.tracker_status().context("the run's table")?;
    assert!(run_table.subscribe().same_channel(&table.subscribe()));

    // Paused: one `stopped`, under the same peer id.
    session.pause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "peer_id"), Some(peer_id.as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnet_paused_once_its_metadata_is_fetched_sends_stopped_once() -> anyhow::Result<()>
{
    setup_test_logging();
    let t = TestTorrent::new("test_magnet_paused_handover", 4096, 1024).await?;
    let (_seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix("test_magnet_paused_handover_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;

    let fetched_as = identity_of(b'p');
    let peer_id = String::from_utf8(fetched_as.peer_id.0.to_vec())?;
    // Its hook holds it: no run takes the fetch's task over, and the add
    // lets go of it, which stops the torrent at its tracker.
    let (handle, _table) = add_magnet(
        &session,
        &tracker,
        &url,
        magnet_of(&t.torrent)?,
        fetched_as,
        seeder_addr,
        crate::AfterMetadata {
            paused: true,
            ..in_memory_after()
        },
    )
    .await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "peer_id"), Some(peer_id.as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;

    // Its first run is a new presence: `started`, under the torrent's one
    // peer id.
    handle.wait_until_initialized().await?;
    session.unpause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "peer_id"), Some(peer_id.as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

// A magnet's metadata hook that fails ends the add, and the torrent's one
// presence at its tracker with it: one `stopped`.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnet_whose_metadata_hook_fails_sends_stopped_once() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_magnet_hook_fails", 4096, 1024).await?;
    let (_seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix("test_magnet_hook_fails_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;

    let (hook, learned, answer) = crate::test_support::gated_hook();
    let add = tokio::spawn({
        let session = session.clone();
        let magnet = magnet_of(&t.torrent)?;
        let url = url.clone();
        async move {
            session
                .add_torrent(
                    AddTorrent::from_url(magnet),
                    Some(AddTorrentOptions {
                        tracker_tiers: Some(named(vec![vec![url]])),
                        identity: Some(identity_of(b'h')),
                        metadata_hook: Some(hook),
                        ..Default::default()
                    }),
                )
                .await
                .map(|_| ())
        }
    });
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    let key = param(&query, "key").context("no key")?.to_owned();
    respond_bytes(conn, &answer_with_peer(seeder_addr)?).await?;
    let learned = learned.await?;
    assert_eq!(
        learned.info_hashes,
        crate::core::torrent_metainfo::torrent_from_bytes(&t.torrent)?.info_hashes
    );
    let _ = answer.send(Err(anyhow::anyhow!("refused")));
    assert!(add.await?.is_err());
    assert!(session.db.read().fetching_count() == 0);
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "peer_id"), Some("h".repeat(20).as_str()));
    assert_eq!(param(&query, "key"), Some(key.as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

/// What ends a magnet's run while it checks its files.
#[derive(Clone, Copy)]
enum WhileChecking {
    Remove,
    Pause,
}

// A magnet removed or paused while it checks its files ends its one
// presence at its tracker at once: one `stopped`, to the tracker that
// answered `started`, under the same peer id and key, while the check still
// runs (libtorrent `torrent::abort` calls `stop_announcing`,
// src/torrent.cpp:5022, v2.0.15; `torrent::do_pause` too, :9921). The check ending
// afterwards sends nothing more.
async fn stopped_while_checking(name: &str, end: WhileChecking) -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new(name, 4096, 1024).await?;
    let (_seeder, seeder_addr) = t.seed().await?;
    let (url, mut heard, tracker) = forwarding_tracker().await?;
    let out = TempDir::with_prefix(format!("{name}_out"))?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let storage = super::e2e_peers::GatedStorageFactory::default();
    storage.gate.hold();

    let add = session.add_torrent(
        AddTorrent::from_url(magnet_of(&t.torrent)?),
        Some(AddTorrentOptions {
            storage_factory: Some(storage.clone_box()),
            tracker_tiers: Some(named(vec![vec![url]])),
            identity: Some(identity_of(b'v')),
            ..Default::default()
        }),
    );
    let tracker_side = async {
        let (conn, query) = heard.recv().await.context("the tracker stopped")?;
        assert_eq!(param(&query, "event"), Some("started"));
        let key = param(&query, "key").context("no key")?.to_owned();
        respond_bytes(conn, &answer_with_peer(seeder_addr)?).await?;
        anyhow::Ok(key)
    };
    let (added, key) = tokio::join!(add, tracker_side);
    let key = key?;
    let handle = added?.into_handle().context("expected a handle")?;
    storage.gate.reached.notified().await;
    anyhow::ensure!(
        handle.with_state(|s| matches!(s, crate::ManagedTorrentState::Initializing(_)))
    );

    match end {
        WhileChecking::Remove => {
            session
                .delete(crate::api::TorrentIdOrHash::Id(handle.id()), false)
                .await?
        }
        WhileChecking::Pause => session.pause(&handle).await?,
    }
    // `stopped` comes while the check is still held at its read.
    let (conn, query) = heard.recv().await.context("the tracker stopped")?;
    assert!(storage.gate.is_held());
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "peer_id"), Some("v".repeat(20).as_str()));
    assert_eq!(param(&query, "key"), Some(key.as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;

    // The check goes on to its end; nothing more reaches the tracker, up to
    // the session's own stop and the `stopped` announces it waits on.
    storage.gate.open();
    heard_nothing_after_stop(&session, &mut heard).await;
    tracker.abort();
    Ok(())
}

/// What a [`forwarding_tracker`] hears: each announce's connection, to
/// answer, and its query.
type Forwarded = tokio::sync::mpsc::UnboundedReceiver<(TcpStream, String)>;

/// A tracker on loopback that hands each announce on, unanswered, in order:
/// its URL, what it hears, and its task.
async fn forwarding_tracker() -> anyhow::Result<(String, Forwarded, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", listener.local_addr()?);
    let (heard_tx, heard) = tokio::sync::mpsc::unbounded_channel();
    let tracker = tokio::spawn(async move {
        while let Ok(announce) = next_announce(&listener).await {
            if heard_tx.send(announce).is_err() {
                return;
            }
        }
    });
    Ok((url, heard, tracker))
}

/// The answer a test gives the `started` a run sends after a full check,
/// marked by its seeder count.
const STARTED_AGAIN: &str = "d8:completei5e8:intervali1800e5:peers0:e";

/// Waits for `handle`'s run to have read [`STARTED_AGAIN`]: a `started`
/// counts as answered, for its `stopped`, once its answer is read.
async fn started_again_answered(
    handle: &crate::torrent_state::ManagedTorrentHandle,
) -> anyhow::Result<()> {
    handle
        .tracker_status()
        .context("a live run has a table")?
        .subscribe()
        .wait_for(|a| {
            a[0].last
                .as_ref()
                .is_some_and(|l| l.result.as_ref().is_ok_and(|ok| ok.seeders == Some(5)))
        })
        .await?;
    Ok(())
}

/// The next announce a [`forwarding_tracker`] heard.
async fn next_heard(heard: &mut Forwarded) -> anyhow::Result<(TcpStream, String)> {
    heard.recv().await.context("the tracker stopped")
}

/// Stops `session`, its `stopped` announces sent, and asserts the tracker
/// heard nothing it has not handed on.
async fn heard_nothing_after_stop(session: &Session, heard: &mut Forwarded) {
    session.stop().await;
    session.stopped_announces().wait_idle().await;
    assert!(
        matches!(
            heard.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ),
        "the tracker heard more"
    );
}

/// A magnet added running to `session`, its files in `output_folder` when
/// given, else in the session's, announcing to `url` under peer id `byte`s;
/// the tracker's answer to the fetch's `started` names `peer`, which serves
/// the metadata. Returns the handle, once the add is done, and the key.
async fn magnet_answered(
    session: &std::sync::Arc<Session>,
    torrent: &[u8],
    output_folder: Option<&std::path::Path>,
    url: &str,
    byte: u8,
    heard: &mut Forwarded,
    peer: SocketAddr,
) -> anyhow::Result<(crate::torrent_state::ManagedTorrentHandle, String)> {
    let add = session.add_torrent(
        AddTorrent::from_url(magnet_of(torrent)?),
        Some(AddTorrentOptions {
            output_folder: output_folder.map(|dir| dir.to_string_lossy().into_owned()),
            overwrite: output_folder.is_some(),
            tracker_tiers: Some(named(vec![vec![url.to_owned()]])),
            identity: Some(identity_of(byte)),
            ..Default::default()
        }),
    );
    let tracker_side = async {
        let (conn, query) = next_heard(heard).await?;
        assert_eq!(param(&query, "event"), Some("started"));
        let key = param(&query, "key").context("no key")?.to_owned();
        respond_bytes(conn, &answer_with_peer(peer)?).await?;
        anyhow::Ok(key)
    };
    let (added, key) = tokio::join!(add, tracker_side);
    let key = key?;
    let handle = added?.into_handle().context("expected a handle")?;
    Ok((handle, key))
}

// libtorrent checks a magnet's files in full once its metadata arrives
// when any of them is on disk and no resume data vouches for them
// (`do_check_fastresume`, src/mmap_disk_io.cpp:1240-1248;
// `torrent::on_resume_data_checked`, src/torrent.cpp:2367-2375, v2.0.15).
// It stops announcing first (:2369): `stopped` to the tracker that
// answered `started`. Once checked it starts again (`files_checked`,
// :8884): `started`, its counters cleared (`start_announcing`,
// :10351-10353), under the same peer id and key. A check that finds it
// complete sends no `completed` (`files_checked`, :8807-8820). The
// `started` waits for the `stopped`'s answer (see
// `TrackerComms::refresh_holds`).
#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnet_whose_files_are_on_disk_stops_and_starts_again_around_its_check()
-> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_magnet_files_on_disk", 4096, 1024).await?;
    let (_seeder, seeder_addr) = t.seed().await?;
    let (url, mut heard, tracker) = forwarding_tracker().await?;
    let out = TempDir::with_prefix("test_magnet_files_on_disk_out")?;
    let session = Session::new_with_opts(out.path().into(), answered_stop_session_opts()?).await?;

    let (handle, key) = magnet_answered(
        &session,
        &t.torrent,
        Some(t.dir.path()),
        &url,
        b'f',
        &mut heard,
        seeder_addr,
    )
    .await?;
    let (conn, query) = next_heard(&mut heard).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "peer_id"), Some("f".repeat(20).as_str()));
    assert_eq!(param(&query, "key"), Some(key.as_str()));
    // The run after the check waits, unannounced, for that answer.
    held_unannounced(&session, &mut heard).await?;
    respond(conn, "d8:intervali1800e5:peers0:e").await?;

    let (conn, query) = next_heard(&mut heard).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "peer_id"), Some("f".repeat(20).as_str()));
    assert_eq!(param(&query, "key"), Some(key.as_str()));
    assert_eq!(param(&query, "uploaded"), Some("0"));
    assert_eq!(param(&query, "downloaded"), Some("0"));
    assert_eq!(param(&query, "left"), Some("0"));
    respond(conn, STARTED_AGAIN).await?;
    let live = live_run(&handle).await;
    anyhow::ensure!(live.is_finished(), "the check did not find it complete");
    started_again_answered(&handle).await?;

    // Paused, it stops: no `completed` came between.
    session.pause(&handle).await?;
    let (conn, query) = next_heard(&mut heard).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    heard_nothing_after_stop(&session, &mut heard).await;
    tracker.abort();
    Ok(())
}

/// One identity under a fixed peer id of `byte`s and a fixed key, as a
/// torrent removed and added again keeps it.
fn fixed_identity(byte: u8) -> crate::Identity {
    crate::Identity {
        tracker_key: 0x5eed,
        ..identity_of(byte)
    }
}

/// `t`, complete in memory, added running to `session`, announcing to
/// `url` under `identity`; its `started` heard, answered and taken in.
async fn seed_answered(
    session: &std::sync::Arc<Session>,
    t: &TestTorrent,
    url: &str,
    identity: crate::Identity,
    heard: &mut Forwarded,
) -> anyhow::Result<crate::torrent_state::ManagedTorrentHandle> {
    let add = session.add_torrent(
        AddTorrent::from_bytes(t.torrent.clone()),
        Some(AddTorrentOptions {
            storage_factory: Some(
                MemoryStorageFactory::holding(vec![t.content.clone()]).clone_box(),
            ),
            tracker_tiers: Some(named(vec![vec![url.to_owned()]])),
            identity: Some(identity),
            ..Default::default()
        }),
    );
    let tracker_side = async {
        let (conn, query) = next_heard(heard).await?;
        assert_eq!(param(&query, "event"), Some("started"));
        respond(conn, "d8:intervali1800e5:peers0:e").await?;
        anyhow::Ok(())
    };
    let (added, answered) = tokio::join!(add, tracker_side);
    answered?;
    let handle = added?.into_handle().context("expected a handle")?;
    handle
        .tracker_status()
        .context("a live run has a table")?
        .subscribe()
        .wait_for(|a| !a[0].in_flight && a[0].last.is_some())
        .await?;
    Ok(handle)
}

/// The tracker hears `stopped` under peer id `byte`s and holds its answer;
/// the next presence waits for it, unannounced, and once it is answered
/// sends `started` at once, under the same peer id, counted from zero.
async fn started_waits_for_the_stopped(
    session: &Session,
    heard: &mut Forwarded,
    byte: u8,
) -> anyhow::Result<()> {
    let (conn, query) = next_heard(heard).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "peer_id"), Some(byte_id(byte).as_str()));
    let key = param(&query, "key").context("no key")?.to_owned();
    held_unannounced(session, heard).await?;
    respond(conn, "d8:intervali1800e5:peers0:e").await?;

    let (conn, query) = next_heard(heard).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "peer_id"), Some(byte_id(byte).as_str()));
    assert_eq!(param(&query, "key"), Some(key.as_str()));
    assert_eq!(param(&query, "uploaded"), Some("0"));
    assert_eq!(param(&query, "downloaded"), Some("0"));
    assert_eq!(param(&query, "left"), Some("0"));
    respond(conn, STARTED_AGAIN).await?;
    Ok(())
}

/// The next presence waits, unannounced, for the `stopped` the tracker
/// holds the answer to: an announce the tracker hears first fails the test
/// with its event.
async fn held_unannounced(session: &Session, heard: &mut Forwarded) -> anyhow::Result<()> {
    tokio::select! {
        biased;
        () = session.stopped_announces().until(|s| s.waiting_runs() == 1) => {}
        next = next_heard(heard) => {
            let (_, query) = next?;
            anyhow::bail!(
                "the tracker heard {:?} before the stopped was answered",
                param(&query, "event")
            );
        }
    }
    assert!(heard.try_recv().is_err(), "the tracker heard more");
    Ok(())
}

/// The peer id of `byte`s as an announce's query names it.
fn byte_id(byte: u8) -> String {
    char::from(byte).to_string().repeat(20)
}

/// Pauses `handle`, answers its `stopped`, and stops `session`: the
/// tracker heard nothing more.
async fn paused_and_quiet(
    session: &Session,
    handle: &crate::torrent_state::ManagedTorrentHandle,
    heard: &mut Forwarded,
) -> anyhow::Result<()> {
    started_again_answered(handle).await?;
    session.pause(handle).await?;
    let (conn, query) = next_heard(heard).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    heard_nothing_after_stop(session, heard).await;
    Ok(())
}

// Paused and at once resumed, a torrent's next presence sends `started`
// only once the tracker has answered the `stopped` of the one before it.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_resume_right_after_a_pause_waits_for_the_stopped() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_resume_waits_for_stopped", 4096, 1024).await?;
    let (url, mut heard, tracker) = forwarding_tracker().await?;
    let out = TempDir::with_prefix("test_resume_waits_for_stopped_out")?;
    let session = Session::new_with_opts(out.path().into(), answered_stop_session_opts()?).await?;
    let handle = seed_answered(&session, &t, &url, fixed_identity(b'a'), &mut heard).await?;

    session.pause(&handle).await?;
    session.unpause(&handle).await?;
    started_waits_for_the_stopped(&session, &mut heard, b'a').await?;
    paused_and_quiet(&session, &handle, &mut heard).await?;
    tracker.abort();
    Ok(())
}

// A recheck's next presence sends `started` only once the tracker has
// answered the `stopped` of the one the recheck ended.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_recheck_waits_for_the_stopped_before_it_starts_again() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_recheck_waits_for_stopped", 4096, 1024).await?;
    let (url, mut heard, tracker) = forwarding_tracker().await?;
    let out = TempDir::with_prefix("test_recheck_waits_for_stopped_out")?;
    let session = Session::new_with_opts(out.path().into(), answered_stop_session_opts()?).await?;
    let handle = seed_answered(&session, &t, &url, fixed_identity(b'c'), &mut heard).await?;

    session.force_recheck(&handle).await?;
    started_waits_for_the_stopped(&session, &mut heard, b'c').await?;
    paused_and_quiet(&session, &handle, &mut heard).await?;
    tracker.abort();
    Ok(())
}

// Removed and added again under the same identity, a torrent is the same
// peer to its tracker: the new torrent sends `started` only once the
// tracker has answered the removed one's `stopped`. libtorrent does not
// order this; Weaver does, by the operator's ruling of 2026-12-17.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_torrent_added_again_waits_for_the_stopped_of_its_removal() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_readd_waits_for_stopped", 4096, 1024).await?;
    let (url, mut heard, tracker) = forwarding_tracker().await?;
    let out = TempDir::with_prefix("test_readd_waits_for_stopped_out")?;
    let session = Session::new_with_opts(out.path().into(), answered_stop_session_opts()?).await?;
    let handle = seed_answered(&session, &t, &url, fixed_identity(b'e'), &mut heard).await?;

    session
        .delete(crate::api::TorrentIdOrHash::Id(handle.id()), false)
        .await?;
    let again = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(
                    MemoryStorageFactory::holding(vec![t.content.clone()]).clone_box(),
                ),
                tracker_tiers: Some(named(vec![vec![url.clone()]])),
                identity: Some(fixed_identity(b'e')),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    started_waits_for_the_stopped(&session, &mut heard, b'e').await?;
    paused_and_quiet(&session, &again, &mut heard).await?;
    tracker.abort();
    Ok(())
}

// A torrent resumed once its session has begun to stop stays paused: the
// stop has paused its torrents and waits on their trackers' `stopped`, so
// its tracker hears no `started` from a session going away.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_torrent_resumed_as_its_session_stops_stays_paused() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_resume_while_stopping", 4096, 1024).await?;
    let (url, mut heard, tracker) = forwarding_tracker().await?;
    let out = TempDir::with_prefix("test_resume_while_stopping_out")?;
    let session = Session::new_with_opts(out.path().into(), answered_stop_session_opts()?).await?;
    let handle = seed_answered(&session, &t, &url, fixed_identity(b'r'), &mut heard).await?;
    session.pause(&handle).await?;
    let (conn, query) = next_heard(&mut heard).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    session.stop().await;

    assert!(session.unpause(&handle).await.is_err());
    assert!(handle.is_paused());
    session.stopped_announces().wait_idle().await;
    heard_nothing_after_stop(&session, &mut heard).await;
    tracker.abort();
    Ok(())
}

// Added again under another identity, a fresh peer id and key, a torrent is
// another peer to its tracker: its `started` does not wait for the removed
// one's `stopped`.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_torrent_added_again_as_another_peer_does_not_wait() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_readd_other_peer", 4096, 1024).await?;
    let (url, mut heard, tracker) = forwarding_tracker().await?;
    let out = TempDir::with_prefix("test_readd_other_peer_out")?;
    let session = Session::new_with_opts(out.path().into(), answered_stop_session_opts()?).await?;
    let handle = seed_answered(&session, &t, &url, fixed_identity(b'g'), &mut heard).await?;

    session
        .delete(crate::api::TorrentIdOrHash::Id(handle.id()), false)
        .await?;
    let (held, query) = next_heard(&mut heard).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    let other = crate::Identity {
        tracker_key: 0x5eee,
        ..identity_of(b'h')
    };
    let again = seed_answered(&session, &t, &url, other, &mut heard).await?;
    assert_eq!(session.stopped_announces().waiting_runs(), 0);
    respond(held, "d8:intervali1800e5:peers0:e").await?;
    session.pause(&again).await?;
    let (conn, query) = next_heard(&mut heard).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "peer_id"), Some(byte_id(b'h').as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    heard_nothing_after_stop(&session, &mut heard).await;
    tracker.abort();
    Ok(())
}

// A magnet none of whose files is on disk is not checked in full: libtorrent
// goes on to `files_checked` (src/torrent.cpp:2376-2379, v2.0.15), where
// `start_announcing` returns while it announces (:10330). Its trackers
// hear one presence: `started`, then `stopped` once it is paused. Its peer
// serves the metadata and holds every piece back, so the download cannot
// complete before the pause.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnet_with_nothing_on_disk_keeps_one_presence_through_its_check()
-> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_magnet_nothing_on_disk", 4096, 1024).await?;
    let (serving, seeder_addr, _delivered) = serve_metadata_then_hold(&t.torrent, 4).await?;
    let (url, mut heard, tracker) = forwarding_tracker().await?;
    let out = TempDir::with_prefix("test_magnet_nothing_on_disk_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;

    let (handle, key) = magnet_answered(
        &session,
        &t.torrent,
        None,
        &url,
        b'n',
        &mut heard,
        seeder_addr,
    )
    .await?;
    live_run(&handle).await;
    session.pause(&handle).await?;
    let (conn, query) = next_heard(&mut heard).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "peer_id"), Some("n".repeat(20).as_str()));
    assert_eq!(param(&query, "key"), Some(key.as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    heard_nothing_after_stop(&session, &mut heard).await;
    serving.abort();
    tracker.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnet_removed_while_its_files_are_checked_sends_stopped_once() -> anyhow::Result<()>
{
    stopped_while_checking("test_magnet_removed_checking", WhileChecking::Remove).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnet_paused_while_its_files_are_checked_sends_stopped_once() -> anyhow::Result<()>
{
    stopped_while_checking("test_magnet_paused_checking", WhileChecking::Pause).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnet_removed_while_its_metadata_is_fetched_sends_stopped_once()
-> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_magnet_removed_fetch", 4096, 1024).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix("test_magnet_removed_fetch_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;

    let (table_tx, table_rx) = tokio::sync::oneshot::channel();
    let fetch = tokio::spawn({
        let session = session.clone();
        let magnet = magnet_of(&t.torrent)?;
        let url = url.clone();
        async move {
            session
                .add_torrent(
                    AddTorrent::from_url(magnet),
                    Some(AddTorrentOptions {
                        list_only: true,
                        tracker_tiers: Some(named(vec![vec![url]])),
                        identity: Some(identity_of(b'x')),
                        metadata_fetch: Some(table_tx),
                        ..Default::default()
                    }),
                )
                .await
                .map(|_| ())
        }
    });
    // The tracker knows no peer: the metadata never comes.
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    // The tracker took `started`: it is owed `stopped`.
    let table = table_rx.await?.trackers.context("trackers are on")?;
    table
        .subscribe()
        .wait_for(|a| !a[0].in_flight && a[0].last.is_some())
        .await?;

    // Removed while fetching: the fetch is dropped, and with it the
    // torrent's one presence at its tracker.
    fetch.abort();
    assert!(fetch.await.is_err_and(|e| e.is_cancelled()));
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "peer_id"), Some("x".repeat(20).as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

/// The options of a magnet add that announces to `url` under `byte`'s peer
/// id, its data in memory.
fn magnet_opts(url: &str, byte: u8) -> AddTorrentOptions {
    AddTorrentOptions {
        tracker_tiers: Some(named(vec![vec![url]])),
        identity: Some(identity_of(byte)),
        metadata_hook: Some(crate::test_support::answering_hook(in_memory_after())),
        ..Default::default()
    }
}

// libtorrent `session_impl::add_torrent_impl` finds a torrent the session
// has by its info hash and answers with it before any torrent or announce
// of the add exists (src/session_impl.cpp:5104-5114, v2.0.15): a magnet for
// a torrent the session runs says nothing to a tracker, and the running
// torrent goes on under its own peer id and key.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnet_for_a_running_torrent_announces_nothing() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_magnet_of_running", 4096, 1024).await?;
    let (_seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix("test_magnet_of_running_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;

    let (handle, table) = add_magnet(
        &session,
        &tracker,
        &url,
        magnet_of(&t.torrent)?,
        identity_of(b'r'),
        seeder_addr,
        in_memory_after(),
    )
    .await?;
    handle.wait_until_completed().await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    let key = param(&query, "key").context("no key")?.to_owned();
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    table
        .subscribe()
        .wait_for(|a| !a[0].in_flight && a[0].last.is_some())
        .await?;

    // Added again, under another peer id: answered with the running one.
    let again = session
        .add_torrent(
            AddTorrent::from_url(magnet_of(&t.torrent)?),
            Some(magnet_opts(&url, b'd')),
        )
        .await?;
    assert!(
        matches!(&again, crate::AddTorrentResponse::AlreadyManaged(id, _) if *id == handle.id())
    );
    assert_eq!(session.db.read().fetching_count(), 0);

    // The tracker's next announce is the running torrent's own.
    session.pause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "peer_id"), Some("r".repeat(20).as_str()));
    assert_eq!(param(&query, "key"), Some(key.as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

// Two adds of one magnet at once: the first to claim its ids is the add
// (libtorrent `session_impl::add_torrent_impl`, src/session_impl.cpp:5104-5114,
// v2.0.15); the other is refused, or answered with the torrent, before it
// announces. The tracker hears one `started` and no `stopped`.
#[tokio::test(flavor = "multi_thread")]
async fn test_two_adds_of_one_magnet_at_once_start_it_once() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_magnet_added_twice", 4096, 1024).await?;
    let (_seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix("test_magnet_added_twice_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;

    let magnet = magnet_of(&t.torrent)?;
    let first = session.add_torrent(
        AddTorrent::from_url(magnet.clone()),
        Some(magnet_opts(&url, b'c')),
    );
    let second = session.add_torrent(AddTorrent::from_url(magnet), Some(magnet_opts(&url, b'c')));
    let tracker_side = async {
        let (conn, query) = read_announce_query(&tracker).await?;
        assert_eq!(param(&query, "event"), Some("started"));
        respond_bytes(conn, &answer_with_peer(seeder_addr)?).await
    };
    let (first, second, answered) = tokio::join!(first, second, tracker_side);
    answered?;
    let mut added = Vec::new();
    let mut other = Vec::new();
    for result in [first, second] {
        match result {
            Ok(crate::AddTorrentResponse::Added(id, handle)) => added.push((id, handle)),
            other_result => other.push(other_result),
        }
    }
    assert_eq!(added.len(), 1);
    let (id, handle) = added.pop().context("one add")?;
    match other.pop().context("the other add")? {
        Err(_) => {}
        Ok(crate::AddTorrentResponse::AlreadyManaged(other_id, _)) => assert_eq!(other_id, id),
        Ok(_) => anyhow::bail!("the other add was neither refused nor answered with the torrent"),
    }

    // No second `started` and no `stopped` came before this: the run's
    // first announce is `completed`.
    handle.wait_until_completed().await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    assert_eq!(param(&query, "peer_id"), Some("c".repeat(20).as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

/// A tracker on `listener` that hands on each announce's query before it
/// answers it, `started` with `started` and the rest with no peers: once
/// a session's announces are answered, every one is on the channel.
fn noting_tracker(
    listener: TcpListener,
    started: Vec<u8>,
) -> tokio::sync::mpsc::UnboundedReceiver<String> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((conn, query)) = next_announce(&listener).await {
            let body = match param(&query, "event") {
                Some("started") => started.clone(),
                _ => ANSWER.as_bytes().to_vec(),
            };
            if tx.send(query).is_err() {
                return;
            }
            // An announce dropped before its answer leaves the others theirs.
            let _ = respond_bytes(conn, &body).await;
        }
    });
    rx
}

/// Stops `session`, its `stopped` announces answered, and returns what
/// `heard` holds. `session` has [`answered_stop_session_opts`]: idle, its
/// `stopped` announces were each answered, not timed out, so a
/// [`noting_tracker`] handed each on before it answered.
async fn all_heard_once_stopped(
    session: &Session,
    heard: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
) -> Vec<String> {
    session.stop().await;
    session.stopped_announces().wait_idle().await;
    let mut queries = Vec::new();
    while let Ok(query) = heard.try_recv() {
        queries.push(query);
    }
    queries
}

/// The events of the announces in `queries` made under peer id `byte`s,
/// and under `info_hash` when given, in order.
fn events_of(queries: &[String], byte: u8, info_hash: Option<&str>) -> Vec<String> {
    let peer_id = char::from(byte).to_string().repeat(20);
    queries
        .iter()
        .filter(|query| param(query, "peer_id") == Some(peer_id.as_str()))
        .filter(|query| info_hash.is_none_or(|hash| param(query, "info_hash") == Some(hash)))
        .map(|query| param(query, "event").unwrap_or("").to_owned())
        .collect()
}

/// A hybrid torrent's hashes and info dict.
fn hybrid_info() -> anyhow::Result<(crate::core::hash_id::InfoHashes, Vec<u8>)> {
    use crate::core::v2_test_torrent::{TestTorrent, payload};
    let mut t = TestTorrent::new(
        vec![("a", payload(40000, 1)), ("b", payload(9000, 2))],
        16384,
    );
    t.hybrid = true;
    let bytes = t.torrent_bytes();
    let parsed = crate::core::torrent_metainfo::torrent_from_bytes(&bytes)?;
    anyhow::ensure!(
        parsed.info_hashes.v1.is_some() && parsed.info_hashes.v2.is_some(),
        "not a hybrid"
    );
    Ok((parsed.info_hashes, parsed.info.raw_bytes.as_ref().to_vec()))
}

/// The hybrid's v1 hash alone, and its v2 hash alone.
fn halves(
    hashes: crate::core::hash_id::InfoHashes,
) -> (
    crate::core::hash_id::InfoHashes,
    crate::core::hash_id::InfoHashes,
) {
    (
        crate::core::hash_id::InfoHashes {
            v1: hashes.v1,
            v2: None,
        },
        crate::core::hash_id::InfoHashes {
            v1: None,
            v2: hashes.v2,
        },
    )
}

fn link_of(hashes: crate::core::hash_id::InfoHashes) -> String {
    crate::core::magnet::Magnet::of(hashes, None, Vec::new()).to_string()
}

/// A peer that serves `info`'s metadata to every connection under the
/// hash it greets with, and tells each such hash on the channel it returns.
/// A connection greeting with a hash of `held` says it has the metadata
/// only once its gate is open.
async fn hybrid_peer(
    info: Vec<u8>,
    held: Vec<(
        crate::core::hash_id::Id20,
        tokio::sync::watch::Receiver<bool>,
    )>,
) -> anyhow::Result<(
    SocketAddr,
    tokio::sync::mpsc::UnboundedReceiver<crate::core::hash_id::Id20>,
)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let (greeted_tx, greeted) = tokio::sync::mpsc::unbounded_channel();
    let info = std::sync::Arc::new(info);
    tokio::spawn(async move {
        while let Ok((mut conn, _)) = listener.accept().await {
            let (info, greeted_tx) = (info.clone(), greeted_tx.clone());
            let gate = held.clone();
            tokio::spawn(async move {
                let mut theirs = [0u8; 68];
                conn.read_exact(&mut theirs).await?;
                let hash = crate::core::hash_id::Id20::new(*theirs[28..48].as_array().unwrap());
                answer_handshake(&mut conn, hash).await?;
                let _ = greeted_tx.send(hash);
                if let Some((_, mut open)) = gate.into_iter().find(|(held, _)| *held == hash) {
                    open.wait_for(|open| *open).await?;
                }
                serve_metadata_after_handshake(conn, &info).await
            });
        }
    });
    Ok((addr, greeted))
}

type SpawnedAdd = tokio::task::JoinHandle<anyhow::Result<crate::AddTorrentResponse>>;

/// Adds `link` to `session` on a task of its own, announcing to `url`
/// under `byte`'s peer id, its hook `hook`. Returns the task and the
/// fetch's announce table.
async fn spawn_magnet_add(
    session: &std::sync::Arc<Session>,
    link: String,
    url: &str,
    byte: u8,
    hook: crate::MetadataHook,
) -> anyhow::Result<(SpawnedAdd, crate::TrackerStatus)> {
    let (table_tx, table_rx) = tokio::sync::oneshot::channel();
    let add = tokio::spawn({
        let session = session.clone();
        let opts = AddTorrentOptions {
            tracker_tiers: Some(named(vec![vec![url]])),
            identity: Some(identity_of(byte)),
            metadata_fetch: Some(table_tx),
            metadata_hook: Some(hook),
            ..Default::default()
        };
        async move {
            session
                .add_torrent(AddTorrent::from_url(link), Some(opts))
                .await
        }
    });
    let table = table_rx.await?.trackers.context("trackers are on")?;
    Ok((add, table))
}

/// Once the fetch's `started` was answered: it is owed `stopped`.
async fn fetch_answered(table: &crate::TrackerStatus) -> anyhow::Result<()> {
    table
        .subscribe()
        .wait_for(|a| !a[0].in_flight && a[0].last.is_some())
        .await?;
    Ok(())
}

/// A hook that tells what the fetch learned of an add the session ended
/// for it, then answers with the data in memory.
fn noting_hook() -> (
    crate::MetadataHook,
    tokio::sync::oneshot::Receiver<Option<crate::core::hash_id::InfoHashes>>,
) {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let hook: crate::MetadataHook = Box::new(move |learned| {
        Box::pin(async move {
            let _ = tx.send(learned.ended_add);
            Ok(in_memory_after())
        })
    });
    (hook, rx)
}

fn is_duplicate(result: &anyhow::Result<crate::AddTorrentResponse>) -> bool {
    result
        .as_ref()
        .err()
        .and_then(|e| e.downcast_ref::<crate::AddEnded>())
        == Some(&crate::AddEnded::Duplicate)
}

/// A hybrid added at once by its v1 hash (peer id `a`s) and by its v2
/// hash (`b`s), the metadata reaching the v2 add first when `v2_first`.
/// Under the operator's ruling of 2026-12-15 the add that named the v1
/// hash ends, as a duplicate, with one `stopped` to its tracker; the one
/// that named the v2 hash goes on with one presence: under its v2 hash its
/// tracker hears `started` once and, on pause, `stopped`, both under its
/// own peer id and key. Its run announces under the v1 hash too, as one
/// more hash of the torrent, as a hybrid named by one hash does.
async fn hybrid_added_by_each_hash(name: &str, v2_first: bool) -> anyhow::Result<()> {
    let mut live = hybrid_v2_add_live(name, v2_first, noting_tracker).await?;
    live.session.pause(&live.handle).await?;

    let queries = all_heard_once_stopped(&live.session, &mut live.heard).await;
    assert_eq!(events_of(&queries, b'a', None), ["started", "stopped"]);
    let b_peer = "b".repeat(20);
    let first = queries
        .iter()
        .find(|query| param(query, "peer_id") == Some(b_peer.as_str()))
        .context("the v2 add announced")?;
    let under_v2 = param(first, "info_hash").context("an info hash")?;
    assert_eq!(
        events_of(&queries, b'b', Some(under_v2)),
        ["started", "stopped"],
        "{queries:?}"
    );
    let key = param(first, "key").context("a key")?;
    for query in queries
        .iter()
        .filter(|query| param(query, "peer_id") == Some(b_peer.as_str()))
    {
        assert_eq!(param(query, "key"), Some(key), "{query}");
    }
    Ok(())
}

/// The v2 add of [`hybrid_added_by_each_hash`], live, and what its
/// tracker heard.
struct HybridLive {
    session: std::sync::Arc<Session>,
    handle: crate::torrent_state::ManagedTorrentHandle,
    heard: tokio::sync::mpsc::UnboundedReceiver<String>,
    _gates: (
        tokio::sync::watch::Sender<bool>,
        tokio::sync::watch::Sender<bool>,
    ),
    _out: TempDir,
}

/// [`hybrid_added_by_each_hash`] up to the v2 add's run going live, its
/// tracker served by `serve` from its listener and the answer it gives a
/// `started`.
async fn hybrid_v2_add_live(
    name: &str,
    v2_first: bool,
    serve: impl FnOnce(TcpListener, Vec<u8>) -> tokio::sync::mpsc::UnboundedReceiver<String>,
) -> anyhow::Result<HybridLive> {
    setup_test_logging();
    let (hashes, info) = hybrid_info()?;
    let (v1_only, v2_only) = halves(hashes);
    let v1 = hashes.v1.context("v1")?;
    let v2 = hashes.v2.context("v2")?.truncate_for_dht();
    let (open_v1, v1_gate) = tokio::sync::watch::channel(false);
    let (open_v2, v2_gate) = tokio::sync::watch::channel(false);
    let (peer, mut greeted) = hybrid_peer(info, vec![(v1, v1_gate), (v2, v2_gate)]).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let heard = serve(tracker, answer_with_peer(peer)?);
    let out = TempDir::with_prefix(format!("{name}_out"))?;
    let session = Session::new_with_opts(out.path().into(), answered_stop_session_opts()?).await?;

    let (v1_hook, _) = noting_hook();
    let (by_v1, v1_table) =
        spawn_magnet_add(&session, link_of(v1_only), &url, b'a', v1_hook).await?;
    let (v2_hook, v2_ended) = noting_hook();
    let (by_v2, v2_table) =
        spawn_magnet_add(&session, link_of(v2_only), &url, b'b', v2_hook).await?;
    fetch_answered(&v1_table).await?;
    fetch_answered(&v2_table).await?;
    // Each fetch has greeted the peer, which holds the metadata back.
    let mut seen = std::collections::HashSet::new();
    while !(seen.contains(&v1) && seen.contains(&v2)) {
        seen.insert(greeted.recv().await.context("the peer stopped")?);
    }

    if v2_first {
        open_v2.send_replace(true);
        let ended = by_v1.await?;
        assert!(is_duplicate(&ended), "{:?}", ended.err());
    } else {
        open_v1.send_replace(true);
        let ended = by_v1.await?;
        assert!(is_duplicate(&ended), "{:?}", ended.err());
        open_v2.send_replace(true);
    }
    let handle = by_v2.await??.into_handle().context("the v2 add goes on")?;
    assert_eq!(v2_ended.await?, Some(v1_only));
    assert_eq!(session.db.read().fetching_count(), 0);
    for hash in [v1, v2] {
        let found = session.get(crate::api::TorrentIdOrHash::Hash(hash));
        assert_eq!(found.map(|t| t.id()), Some(handle.id()));
    }
    handle.wait_until_initialized().await?;
    Ok(HybridLive {
        session,
        handle,
        heard,
        _gates: (open_v1, open_v2),
        _out: out,
    })
}

/// A tracker on `listener` that hands on each announce's query, then
/// answers it as [`noting_tracker`] does, except an announce `hold` picks:
/// that one it keeps unanswered, its connection open.
fn holding_tracker(
    listener: TcpListener,
    started: Vec<u8>,
    mut hold: impl FnMut(&str) -> bool + Send + 'static,
) -> tokio::sync::mpsc::UnboundedReceiver<String> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((conn, query)) = next_announce(&listener).await {
            let body = match param(&query, "event") {
                Some("started") => started.clone(),
                _ => ANSWER.as_bytes().to_vec(),
            };
            let holds = hold(&query);
            if tx.send(query).is_err() {
                return;
            }
            if holds {
                held.push(conn);
            } else {
                let _ = respond_bytes(conn, &body).await;
            }
        }
    });
    rx
}

// The v2 add of a hybrid added by each hash goes live, and its run's
// `started` under the v1 hash waits for its answer as the torrent is paused
// and the session stops. The v2 hash, whose `started` the fetch had answered,
// hears `stopped`. The v1 hash answered no `started`, so it is owed none: the
// shutdown drops its announce in flight and it hears nothing more
// (`TrackerList::stop`, `TrackerComms::send_stopped`).
#[tokio::test(flavor = "multi_thread")]
async fn test_a_hybrids_run_paused_with_its_v1_started_unanswered_stops_only_its_v2_hash()
-> anyhow::Result<()> {
    let b_peer = "b".repeat(20);
    let hold = {
        let b_peer = b_peer.clone();
        let mut fetched_under = None::<String>;
        move |query: &str| {
            if param(query, "peer_id") != Some(b_peer.as_str()) {
                return false;
            }
            let hash = param(query, "info_hash").map(str::to_owned);
            match &fetched_under {
                None => {
                    fetched_under = hash;
                    false
                }
                Some(fetched) => {
                    hash.as_ref() != Some(fetched) && param(query, "event") == Some("started")
                }
            }
        }
    };
    let mut live = hybrid_v2_add_live("test_hybrid_v1_started_held", true, |listener, started| {
        holding_tracker(listener, started, hold)
    })
    .await?;

    // The run's `started` under the v1 hash has reached the tracker, which
    // holds it.
    let mut queries = Vec::new();
    let under_v2 = loop {
        let query = live.heard.recv().await.context("the tracker stopped")?;
        queries.push(query.clone());
        if param(&query, "peer_id") != Some(b_peer.as_str()) {
            continue;
        }
        let firsts: Vec<&String> = queries
            .iter()
            .filter(|q| param(q, "peer_id") == Some(b_peer.as_str()))
            .collect();
        if firsts.len() == 2 {
            assert_eq!(param(&query, "event"), Some("started"), "{queries:?}");
            break param(firsts[0], "info_hash")
                .context("an info hash")?
                .to_owned();
        }
    };
    live.session.pause(&live.handle).await?;

    queries.extend(all_heard_once_stopped(&live.session, &mut live.heard).await);
    assert_eq!(events_of(&queries, b'a', None), ["started", "stopped"]);
    assert_eq!(
        events_of(&queries, b'b', Some(&under_v2)),
        ["started", "stopped"],
        "{queries:?}"
    );
    let under_v1: Vec<&String> = queries
        .iter()
        .filter(|q| {
            param(q, "peer_id") == Some(b_peer.as_str())
                && param(q, "info_hash") != Some(under_v2.as_str())
        })
        .collect();
    assert_eq!(under_v1.len(), 1, "{queries:?}");
    assert_eq!(param(under_v1[0], "event"), Some("started"));
    Ok(())
}

// A tracker test fixture passes over a connection that closes before its
// announce, and hears the next announce.
#[tokio::test]
async fn test_a_noting_tracker_hears_an_announce_after_a_connection_that_sent_none()
-> anyhow::Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let mut heard = noting_tracker(listener, ANSWER.as_bytes().to_vec());

    drop(crate::test_support::tcp(addr).await?);
    let (mut read, mut write) = crate::test_support::tcp(addr).await?;
    write
        .write_all(b"GET /announce?info_hash=x&event=stopped HTTP/1.1\r\n\r\n")
        .await?;
    let mut answer = Vec::new();
    read.read_to_end(&mut answer).await?;
    assert!(answer.starts_with(b"HTTP/1.1 200 OK"));
    let query = heard.recv().await.context("the tracker stopped")?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_hybrid_added_by_each_hash_goes_on_as_the_v2_add_when_its_metadata_comes_first()
-> anyhow::Result<()> {
    hybrid_added_by_each_hash("test_hybrid_v2_first", true).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_hybrid_added_by_each_hash_goes_on_as_the_v2_add_when_the_v1_metadata_comes_first()
-> anyhow::Result<()> {
    hybrid_added_by_each_hash("test_hybrid_v1_first", false).await
}

// A magnet naming one hash of a hybrid claims the other once its metadata
// gives it, before the torrent goes on: while its hook runs, an add by the
// other hash finds it, and is refused before it announces; live, the
// torrent answers to both.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnet_naming_one_hash_of_a_hybrid_goes_live_answering_to_both()
-> anyhow::Result<()> {
    setup_test_logging();
    let (hashes, info) = hybrid_info()?;
    let (v1_only, v2_only) = halves(hashes);
    let v1 = hashes.v1.context("v1")?;
    let v2 = hashes.v2.context("v2")?.truncate_for_dht();
    let (peer, _greeted) = hybrid_peer(info, Vec::new()).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let mut heard = noting_tracker(tracker, answer_with_peer(peer)?);
    let out = TempDir::with_prefix("test_hybrid_one_hash_out")?;
    let session = Session::new_with_opts(out.path().into(), answered_stop_session_opts()?).await?;

    let (hook, learned, answer) = crate::test_support::gated_hook();
    let (add, _table) = spawn_magnet_add(&session, link_of(v2_only), &url, b'b', hook).await?;
    let learned = learned.await?;
    assert_eq!(learned.ended_add, None);
    assert!(session.db.read().is_claimed(v1));
    let other = session
        .add_torrent(
            AddTorrent::from_url(link_of(v1_only)),
            Some(magnet_opts(&url, b'c')),
        )
        .await;
    assert!(is_duplicate(&other), "{:?}", other.err());
    let same = session
        .add_torrent(
            AddTorrent::from_url(link_of(v2_only)),
            Some(magnet_opts(&url, b'c')),
        )
        .await;
    let refused = same.err().context("a second add by the v2 hash went on")?;
    assert_eq!(
        refused.downcast_ref::<crate::AddEnded>(),
        Some(&crate::AddEnded::Taken),
        "{refused:?}"
    );

    let _ = answer.send(Ok(in_memory_after()));
    let handle = add.await??.into_handle().context("expected a handle")?;
    for hash in [v1, v2] {
        let found = session.get(crate::api::TorrentIdOrHash::Hash(hash));
        assert_eq!(found.map(|t| t.id()), Some(handle.id()));
    }
    let queries = all_heard_once_stopped(&session, &mut heard).await;
    assert!(events_of(&queries, b'c', None).is_empty(), "{queries:?}");
    Ok(())
}

// A hybrid added by each hash on one session, the v1 add's metadata in before
// the v2 add reaches its claim: the v1 add holds both hashes as the v2 add
// asks for its own, then ends in its hook, as the embedder ends the add that
// did not name the v2 hash. The v2 add goes on, answering to both, and the
// v1 add announced under the hash it named alone.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_hybrids_v2_add_goes_on_when_the_v1_add_held_its_hash_first() -> anyhow::Result<()> {
    setup_test_logging();
    let (hashes, info) = hybrid_info()?;
    let (v1_only, v2_only) = halves(hashes);
    let v1 = hashes.v1.context("v1")?;
    let v2 = hashes.v2.context("v2")?.truncate_for_dht();
    let (peer, _greeted) = hybrid_peer(info, Vec::new()).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let mut heard = noting_tracker(tracker, answer_with_peer(peer)?);
    let out = TempDir::with_prefix("test_hybrid_v2_claims_late")?;
    let session = Session::new_with_opts(out.path().into(), answered_stop_session_opts()?).await?;

    let (hook, learned, answer) = crate::test_support::gated_hook();
    let (by_v1, _table) = spawn_magnet_add(&session, link_of(v1_only), &url, b'a', hook).await?;
    let learned = learned.await?;
    assert_eq!(learned.ended_add, None);
    assert!(session.db.read().is_claimed(v2));

    // An add asks for its claim in its first poll.
    let mut by_v2 = Box::pin(session.add_torrent(
        AddTorrent::from_url(link_of(v2_only)),
        Some(magnet_opts(&url, b'b')),
    ));
    let asked = futures::poll!(by_v2.as_mut());
    let _ = answer.send(Err(crate::AddEnded::Duplicate.into()));
    let ended = by_v1.await?;
    assert!(is_duplicate(&ended), "{:?}", ended.err());

    let added = match asked {
        std::task::Poll::Ready(added) => added,
        std::task::Poll::Pending => by_v2.await,
    };
    let handle = added
        .context("the v2 add was lost")?
        .into_handle()
        .context("expected a handle")?;
    for hash in [v1, v2] {
        let found = session.get(crate::api::TorrentIdOrHash::Hash(hash));
        assert_eq!(found.map(|t| t.id()), Some(handle.id()));
    }
    handle.wait_until_initialized().await?;
    let queries = all_heard_once_stopped(&session, &mut heard).await;
    let a_peer = "a".repeat(20);
    let under: std::collections::HashSet<_> = queries
        .iter()
        .filter(|q| param(q, "peer_id") == Some(a_peer.as_str()))
        .map(|q| param(q, "info_hash"))
        .collect();
    assert_eq!(under.len(), 1, "{queries:?}");
    Ok(())
}

/// Where the session ends a magnet's add, or the add's future is dropped.
#[derive(Clone, Copy)]
enum AddCut {
    EndedFetching,
    EndedInHook,
    DroppedFetching,
    DroppedInHook,
}

// An add the session ends, or whose future is dropped, while its metadata
// is fetched or while its hook runs, leaves no claim: a new add of the
// magnet is taken at once. Its tracker, which answered its `started`,
// hears one `stopped`.
async fn cut_add(name: &str, cut: AddCut) -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new(name, 4096, 1024).await?;
    let v1 = info_hash_of(&t.torrent)?;
    let in_hook = matches!(cut, AddCut::EndedInHook | AddCut::DroppedInHook);
    let started = if in_hook {
        let (_server, peer) = serve_metadata(&t.torrent).await?;
        answer_with_peer(peer)?
    } else {
        // No peer: the metadata never comes.
        ANSWER.as_bytes().to_vec()
    };
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let mut heard = noting_tracker(tracker, started);
    let out = TempDir::with_prefix(format!("{name}_out"))?;
    let session = Session::new_with_opts(out.path().into(), answered_stop_session_opts()?).await?;

    let (hook, learned, _answer) = crate::test_support::gated_hook();
    let (add, table) = spawn_magnet_add(&session, magnet_of(&t.torrent)?, &url, b'x', hook).await?;
    fetch_answered(&table).await?;
    if in_hook {
        learned.await?;
    }
    assert!(session.db.read().is_claimed(v1));
    match cut {
        AddCut::EndedFetching | AddCut::EndedInHook => {
            // The hashes its magnet named.
            let named = crate::core::torrent_metainfo::torrent_from_bytes(&t.torrent)?.info_hashes;
            assert!(session.end_add(named, crate::AddEnded::Duplicate));
            let ended = add.await?;
            assert!(is_duplicate(&ended), "{:?}", ended.err());
        }
        AddCut::DroppedFetching | AddCut::DroppedInHook => {
            add.abort();
            assert!(add.await.is_err_and(|e| e.is_cancelled()));
        }
    }
    assert!(!session.db.read().is_claimed(v1));
    assert_eq!(session.db.read().fetching_count(), 0);

    // Added again, it is taken at once: it announces.
    let (again, again_table) = spawn_magnet_add(
        &session,
        magnet_of(&t.torrent)?,
        &url,
        b'y',
        crate::test_support::answering_hook(in_memory_after()),
    )
    .await?;
    fetch_answered(&again_table).await?;
    again.abort();
    let _ = again.await;

    let queries = all_heard_once_stopped(&session, &mut heard).await;
    assert_eq!(
        events_of(&queries, b'x', None),
        ["started", "stopped"],
        "{queries:?}"
    );
    assert_eq!(events_of(&queries, b'y', None)[0], "started");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnet_add_ended_while_fetching_leaves_no_claim_and_stops_once()
-> anyhow::Result<()> {
    cut_add("test_add_ended_fetching", AddCut::EndedFetching).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnet_add_ended_in_its_hook_leaves_no_claim_and_stops_once() -> anyhow::Result<()>
{
    cut_add("test_add_ended_in_hook", AddCut::EndedInHook).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnet_add_dropped_while_fetching_leaves_no_claim_and_stops_once()
-> anyhow::Result<()> {
    cut_add("test_add_dropped_fetching", AddCut::DroppedFetching).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnet_add_dropped_in_its_hook_leaves_no_claim_and_stops_once() -> anyhow::Result<()>
{
    cut_add("test_add_dropped_in_hook", AddCut::DroppedInHook).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_magnets_run_starts_from_the_peers_its_fetchs_tracker_gave() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_magnet_handover_peers", 4096, 1024).await?;
    let (_seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix("test_magnet_handover_peers_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;

    let fetched_as = identity_of(b'g');
    let peer_id = String::from_utf8(fetched_as.peer_id.0.to_vec())?;
    // No initial peers and no DHT: the seeder is known to the run only as
    // the peer the tracker gave the fetch, and the tracker is not asked
    // again before the run completes.
    let (handle, _table) = add_magnet(
        &session,
        &tracker,
        &url,
        magnet_of(&t.torrent)?,
        fetched_as,
        seeder_addr,
        in_memory_after(),
    )
    .await?;
    handle.wait_until_completed().await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    assert_eq!(param(&query, "peer_id"), Some(peer_id.as_str()));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    Ok(())
}

/// A session that announces to trackers and runs a DHT whose one bootstrap
/// node is `node`, a loopback socket the test holds: whatever the DHT sends
/// lands there and nowhere else.
fn discovery_session_opts<S: crate::network::DatagramSocket + ?Sized>(
    node: &std::sync::Arc<S>,
) -> anyhow::Result<SessionOptions> {
    Ok(SessionOptions {
        dht: Some(crate::DhtSessionConfig {
            bootstrap_addrs: Some(vec![node.bind_addr().to_string()]),
            port: None,
            persistence: None,
        }),
        ipv4_only: true,
        ..tracker_session_opts()?
    })
}

/// The DHT's next get_peers for `info_hash` to `node`, answering nothing
/// else. Returns the request's transaction id and where it came from.
async fn next_get_peers<S: crate::network::DatagramSocket + ?Sized>(
    node: &std::sync::Arc<S>,
    info_hash: crate::core::hash_id::Id20,
) -> anyhow::Result<(crate::bencode::ByteBufOwned, SocketAddr)> {
    use crate::dht::bprotocol::{MessageKind, deserialize_message};
    let mut buf = [0u8; 2048];
    loop {
        let (len, from) = node.recv_from(&mut buf).await?;
        let Ok(message) = deserialize_message::<crate::bencode::ByteBufOwned>(&buf[..len]) else {
            continue;
        };
        if let MessageKind::GetPeersRequest(request) = message.kind
            && request.info_hash == info_hash
        {
            return Ok((message.transaction_id, from));
        }
    }
}

/// Whether `session`'s DHT sent `node` a get_peers for `info_hash` before
/// it answered a ping `node` sends it now. The DHT answers a ping from the
/// queue its queries leave by, on the socket they leave from, so every
/// query it had queued by the time it read the ping arrives ahead of the
/// answer.
async fn asked_for_peers_by_now<S: crate::network::DatagramSocket + ?Sized>(
    session: &Session,
    node: &std::sync::Arc<S>,
    info_hash: crate::core::hash_id::Id20,
) -> anyhow::Result<bool> {
    use crate::dht::bprotocol::MessageKind;
    heard_by_now(session, node, |kind| {
        matches!(kind, MessageKind::GetPeersRequest(request) if request.info_hash == info_hash)
    })
    .await
}

/// Whether `session`'s DHT sent `node` an announce_peer for `info_hash`
/// before it answered a ping `node` sends it now, as
/// [`asked_for_peers_by_now`].
async fn announced_by_now<S: crate::network::DatagramSocket + ?Sized>(
    session: &Session,
    node: &std::sync::Arc<S>,
    info_hash: crate::core::hash_id::Id20,
) -> anyhow::Result<bool> {
    use crate::dht::bprotocol::MessageKind;
    heard_by_now(session, node, |kind| {
        matches!(kind, MessageKind::AnnouncePeer(announce) if announce.info_hash == info_hash)
    })
    .await
}

/// Whether `session`'s DHT sent `node` a message `heard` holds of before it
/// answered a ping `node` sends it now (see [`asked_for_peers_by_now`]).
async fn heard_by_now<S: crate::network::DatagramSocket + ?Sized>(
    session: &Session,
    node: &std::sync::Arc<S>,
    heard: impl Fn(&crate::dht::bprotocol::MessageKind<crate::bencode::ByteBufOwned>) -> bool,
) -> anyhow::Result<bool> {
    use crate::bencode::ByteBufOwned;
    use crate::dht::bprotocol::{MessageKind, PingRequest, deserialize_message, serialize_message};
    let mut dht = session.get_dht().context("no DHT")?.listen_addr();
    if dht.ip().is_unspecified() {
        dht.set_ip(Ipv4Addr::LOCALHOST.into());
    }
    let ping_id: ByteBufOwned = b"pz".as_slice().into();
    let mut ping = Vec::new();
    serialize_message(
        &mut ping,
        ping_id.clone(),
        None,
        None,
        MessageKind::PingRequest(PingRequest {
            id: crate::core::hash_id::Id20::new([0x44; 20]),
        }),
    )?;
    node.send_to(&ping, dht).await?;
    let mut seen = false;
    let mut buf = [0u8; 2048];
    loop {
        let (len, _) = node.recv_from(&mut buf).await?;
        let Ok(message) = deserialize_message::<ByteBufOwned>(&buf[..len]) else {
            continue;
        };
        match message.kind {
            MessageKind::Response(_) if message.transaction_id == ping_id => return Ok(seen),
            kind => seen |= heard(&kind),
        }
    }
}

/// Starts fetching `magnet`'s metadata as a list-only add announcing to
/// `tiers`, looking on neither the DHT nor local discovery when
/// `no_discovery`. Returns the
/// fetch, running, and its view.
async fn start_fetch(
    session: &std::sync::Arc<Session>,
    magnet: String,
    tiers: Vec<Vec<String>>,
    no_discovery: bool,
) -> anyhow::Result<(
    tokio::task::JoinHandle<anyhow::Result<crate::AddTorrentResponse>>,
    crate::MetadataFetch,
)> {
    start_fetch_with(session, magnet, tiers, no_discovery, None).await
}

/// [`start_fetch`], as an add that goes on to build the torrent under
/// `hook` when one is given.
async fn start_fetch_with(
    session: &std::sync::Arc<Session>,
    magnet: String,
    tiers: Vec<Vec<String>>,
    no_discovery: bool,
    hook: Option<crate::MetadataHook>,
) -> anyhow::Result<(
    tokio::task::JoinHandle<anyhow::Result<crate::AddTorrentResponse>>,
    crate::MetadataFetch,
)> {
    let (fetch_tx, fetch_rx) = tokio::sync::oneshot::channel();
    let fetch = tokio::spawn({
        let session = session.clone();
        async move {
            session
                .add_torrent(
                    AddTorrent::from_url(magnet),
                    Some(AddTorrentOptions {
                        list_only: hook.is_none(),
                        tracker_tiers: Some(named(tiers)),
                        disable_dht: no_discovery,
                        disable_lsd: no_discovery,
                        metadata_fetch: Some(fetch_tx),
                        metadata_hook: hook,
                        ..Default::default()
                    }),
                )
                .await
        }
    });
    Ok((fetch, fetch_rx.await?))
}

fn info_hash_of(torrent: &[u8]) -> anyhow::Result<crate::core::hash_id::Id20> {
    crate::core::torrent_metainfo::torrent_from_bytes(torrent)?
        .info_hashes
        .v1
        .context("a v1 torrent")
}

const REFUSED: &str = "d14:failure reason7:refusede";

#[tokio::test(flavor = "multi_thread")]
async fn test_a_fetch_whose_tracker_names_a_peer_never_asks_the_dht() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_fetch_tracker_peer", 4096, 1024).await?;
    let (_seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_fetch_tracker_peer_out")?;
    let session = Session::new_with_opts(out.path().into(), discovery_session_opts(&node)?).await?;

    let (fetch, view) =
        start_fetch(&session, magnet_of(&t.torrent)?, vec![vec![url]], false).await?;
    assert_eq!(*view.phase.borrow(), crate::FetchPhase::Trackers);
    let (conn, _) = read_announce_query(&tracker).await?;
    respond_bytes(conn, &answer_with_peer(seeder_addr)?).await?;
    let crate::AddTorrentResponse::ListOnly(_) = fetch.await?? else {
        anyhow::bail!("a list-only add lists");
    };

    // The tracker named the peer that served the metadata: the fetch never
    // went on to the DHT.
    assert_eq!(*view.phase.borrow(), crate::FetchPhase::Trackers);
    assert!(!asked_for_peers_by_now(&session, &node, info_hash_of(&t.torrent)?).await?);
    session.cancellation_token().cancel();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_fetch_whose_tracker_fails_goes_on_to_the_dht() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_fetch_tracker_fails", 4096, 1024).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let node = crate::test_support::loopback_udp().await;
    let out = TempDir::with_prefix("test_fetch_tracker_fails_out")?;
    let session = Session::new_with_opts(out.path().into(), discovery_session_opts(&node)?).await?;

    let (fetch, mut view) =
        start_fetch(&session, magnet_of(&t.torrent)?, vec![vec![url]], false).await?;
    let (conn, _) = read_announce_query(&tracker).await?;
    respond(conn, REFUSED).await?;
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
        .await?;
    assert_eq!(view.phase.borrow().to_string(), "trackers, DHT, LSD");
    next_get_peers(&node, info_hash_of(&t.torrent)?).await?;
    fetch.abort();
    session.cancellation_token().cancel();
    Ok(())
}

/// Accepts the next connection to `peer` and reads its handshake; the
/// connection is left waiting for the answer.
async fn accept_handshake(peer: &TcpListener) -> anyhow::Result<TcpStream> {
    let (mut conn, _) = peer.accept().await?;
    let mut theirs = [0u8; 68];
    conn.read_exact(&mut theirs).await?;
    Ok(conn)
}

/// The next connection to `peer` once its handshake is read, or `None` for
/// one that ends first, as a dial from a run just deleted does. Only the
/// listener failing is an error.
async fn next_handshake(peer: &TcpListener) -> anyhow::Result<Option<TcpStream>> {
    let (mut conn, _) = peer.accept().await?;
    let mut theirs = [0u8; 68];
    Ok(conn.read_exact(&mut theirs).await.ok().map(|_| conn))
}

/// Answers a handshake for `info_hash` with no extension bit set: the peer
/// cannot serve metadata.
async fn answer_without_extensions(
    mut conn: TcpStream,
    info_hash: crate::core::hash_id::Id20,
) -> anyhow::Result<TcpStream> {
    let mut ours = crate::peer_protocol::Handshake::new(
        info_hash,
        crate::core::hash_id::Id20::new([0x55; 20]),
    );
    ours.reserved = 0;
    let mut out = [0u8; 68];
    let len = ours.serialize_unchecked_len(&mut out);
    conn.write_all(&out[..len]).await?;
    Ok(conn)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_fetch_whose_tracker_names_only_a_peer_without_extensions_goes_on_to_the_dht()
-> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_fetch_tracker_peer_unable", 4096, 1024).await?;
    let info_hash = info_hash_of(&t.torrent)?;
    let peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let peer_addr = peer.local_addr()?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_fetch_tracker_peer_unable_out")?;
    let session = Session::new_with_opts(out.path().into(), discovery_session_opts(&node)?).await?;

    let (fetch, mut view) =
        start_fetch(&session, magnet_of(&t.torrent)?, vec![vec![url]], false).await?;
    let (conn, _) = read_announce_query(&tracker).await?;
    respond_bytes(conn, &answer_with_peer(peer_addr)?).await?;

    // The tracker named the peer, which is being asked: the fetch stays on
    // its trackers.
    let conn = accept_handshake(&peer).await?;
    assert_eq!(*view.phase.borrow(), crate::FetchPhase::Trackers);
    assert!(!asked_for_peers_by_now(&session, &node, info_hash).await?);

    // The peer speaks no extension protocol and closes: the fetch found it
    // unable, the trackers named no peer that may serve the metadata, and
    // the fetch goes on to the DHT.
    drop(answer_without_extensions(conn, info_hash).await?);
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
        .await?;
    next_get_peers(&node, info_hash).await?;
    fetch.abort();
    session.cancellation_token().cancel();
    Ok(())
}

/// Answers a handshake for `info_hash` offering the extension protocol,
/// then sends an extended handshake that names no ut_metadata: the peer
/// cannot serve metadata.
async fn answer_without_ut_metadata(
    conn: TcpStream,
    info_hash: crate::core::hash_id::Id20,
) -> anyhow::Result<TcpStream> {
    let mut ours = crate::peer_protocol::extended::handshake::ExtendedHandshake::new();
    ours.m.ut_metadata = None;
    answer_with_extended(conn, info_hash, ours).await
}

/// Answers a handshake for `info_hash` offering the extension protocol,
/// then sends `extended` as its extended handshake.
async fn answer_with_extended(
    mut conn: TcpStream,
    info_hash: crate::core::hash_id::Id20,
    extended: crate::peer_protocol::extended::handshake::ExtendedHandshake<
        crate::buffers::ByteBuf<'static>,
    >,
) -> anyhow::Result<TcpStream> {
    use crate::peer_protocol::{
        Handshake, Message,
        extended::{ExtendedMessage, PeerExtendedMessageIds},
    };
    let mut out = vec![0u8; 4096];
    let len = Handshake::new(info_hash, crate::core::hash_id::Id20::new([0x55; 20]))
        .serialize_unchecked_len(&mut out);
    conn.write_all(&out[..len]).await?;
    let len = Message::Extended(ExtendedMessage::Handshake(extended))
        .serialize(&mut out, &PeerExtendedMessageIds::my)?;
    conn.write_all(&out[..len]).await?;
    Ok(conn)
}

/// Whether `conn` is still open: what it holds to read is read, and no end
/// follows.
fn still_open(conn: &TcpStream) -> bool {
    let mut buf = [0u8; 4096];
    loop {
        match conn.try_read(&mut buf) {
            Ok(0) => return false,
            Ok(_) => {}
            Err(e) => return e.kind() == std::io::ErrorKind::WouldBlock,
        }
    }
}

// The peer the tracker named speaks no extension protocol and stays
// connected: the fetch finds it unable at its handshake, and goes on to the
// DHT with the connection open.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_fetch_whose_tracker_names_only_a_connected_peer_without_extensions_goes_on_to_the_dht()
-> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_fetch_tracker_peer_held_unable", 4096, 1024).await?;
    let info_hash = info_hash_of(&t.torrent)?;
    let peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let peer_addr = peer.local_addr()?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_fetch_tracker_peer_held_unable_out")?;
    let session = Session::new_with_opts(out.path().into(), discovery_session_opts(&node)?).await?;

    let (fetch, mut view) =
        start_fetch(&session, magnet_of(&t.torrent)?, vec![vec![url]], false).await?;
    let (conn, _) = read_announce_query(&tracker).await?;
    respond_bytes(conn, &answer_with_peer(peer_addr)?).await?;
    let conn = accept_handshake(&peer).await?;
    assert_eq!(*view.phase.borrow(), crate::FetchPhase::Trackers);

    let held = answer_without_extensions(conn, info_hash).await?;
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
        .await?;
    next_get_peers(&node, info_hash).await?;
    assert!(still_open(&held));
    fetch.abort();
    session.cancellation_token().cancel();
    Ok(())
}

// The peer the tracker named offers the extension protocol but names no
// ut_metadata, and stays connected: the fetch finds it unable at its
// extended handshake, and goes on to the DHT with the connection open.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_fetch_whose_tracker_names_only_a_peer_without_ut_metadata_goes_on_to_the_dht()
-> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_fetch_tracker_peer_no_ut", 4096, 1024).await?;
    let info_hash = info_hash_of(&t.torrent)?;
    let peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let peer_addr = peer.local_addr()?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_fetch_tracker_peer_no_ut_out")?;
    let session = Session::new_with_opts(out.path().into(), discovery_session_opts(&node)?).await?;

    let (fetch, mut view) =
        start_fetch(&session, magnet_of(&t.torrent)?, vec![vec![url]], false).await?;
    let (conn, _) = read_announce_query(&tracker).await?;
    respond_bytes(conn, &answer_with_peer(peer_addr)?).await?;
    let conn = accept_handshake(&peer).await?;
    assert_eq!(*view.phase.borrow(), crate::FetchPhase::Trackers);

    let held = answer_without_ut_metadata(conn, info_hash).await?;
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
        .await?;
    next_get_peers(&node, info_hash).await?;
    assert!(still_open(&held));
    fetch.abort();
    session.cancellation_token().cancel();
    Ok(())
}

// The peer the tracker named offers ut_metadata and is asked for a piece:
// the fetch stays on its trackers while it is connected, and goes on to
// the DHT only once its connection ends.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_fetch_whose_tracker_names_a_peer_offering_ut_metadata_stays_on_its_trackers()
-> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_fetch_tracker_peer_offers", 4096, 1024).await?;
    let info_hash = info_hash_of(&t.torrent)?;
    let parsed = crate::core::torrent_metainfo::torrent_from_bytes(&t.torrent)?;
    let size = u32::try_from(parsed.info.raw_bytes.as_ref().len())?;
    let peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let peer_addr = peer.local_addr()?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_fetch_tracker_peer_offers_out")?;
    let session = Session::new_with_opts(out.path().into(), discovery_session_opts(&node)?).await?;

    let (fetch, mut view) =
        start_fetch(&session, magnet_of(&t.torrent)?, vec![vec![url]], false).await?;
    let (conn, _) = read_announce_query(&tracker).await?;
    respond_bytes(conn, &answer_with_peer(peer_addr)?).await?;
    let conn = accept_handshake(&peer).await?;
    let mut offers = crate::peer_protocol::extended::handshake::ExtendedHandshake::new();
    offers.metadata_size = Some(size);
    let mut conn = answer_with_extended(conn, info_hash, offers).await?;

    // Its extended handshake was read: the fetch asks it for a piece, and
    // is still on its trackers.
    loop {
        use crate::peer_protocol::{
            Message,
            extended::{ExtendedMessage, ut_metadata::UtMetadata},
        };
        let frame = conn.read_u32().await?;
        let mut message = frame.to_be_bytes().to_vec();
        message.resize(4 + frame as usize, 0);
        conn.read_exact(&mut message[4..]).await?;
        if let Ok((Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(_))), _)) =
            Message::deserialize(&message, &[], None)
        {
            break;
        }
    }
    assert_eq!(*view.phase.borrow(), crate::FetchPhase::Trackers);
    assert!(!asked_for_peers_by_now(&session, &node, info_hash).await?);

    // It closes: no peer the tracker named may serve the metadata now.
    drop(conn);
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
        .await?;
    next_get_peers(&node, info_hash).await?;
    fetch.abort();
    session.cancellation_token().cancel();
    Ok(())
}

// The peer the tracker named names ut_metadata and no metadata_size, and
// rejects the request it is sent: it is fetching the metadata itself. The
// DHT is asked nothing before the reject, and is asked once the reject is
// read; the connection stays open.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_fetch_whose_tracker_names_only_a_peer_that_rejects_without_a_size_goes_on_to_the_dht()
-> anyhow::Result<()> {
    use crate::peer_protocol::{
        Message,
        extended::{ExtendedMessage, PeerExtendedMessageIds, ut_metadata::UtMetadata},
    };
    setup_test_logging();
    let t = TestTorrent::new("test_fetch_tracker_peer_rejects", 4096, 1024).await?;
    let info_hash = info_hash_of(&t.torrent)?;
    let peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let peer_addr = peer.local_addr()?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_fetch_tracker_peer_rejects_out")?;
    let session = Session::new_with_opts(out.path().into(), discovery_session_opts(&node)?).await?;

    let (fetch, mut view) =
        start_fetch(&session, magnet_of(&t.torrent)?, vec![vec![url]], false).await?;
    let (conn, _) = read_announce_query(&tracker).await?;
    respond_bytes(conn, &answer_with_peer(peer_addr)?).await?;
    let conn = accept_handshake(&peer).await?;
    let no_size = crate::peer_protocol::extended::handshake::ExtendedHandshake::new();
    assert!(no_size.metadata_size.is_none());
    let mut conn = answer_with_extended(conn, info_hash, no_size).await?;

    // Asked for the first piece, and still on its trackers.
    let piece = loop {
        let frame = conn.read_u32().await?;
        let mut message = frame.to_be_bytes().to_vec();
        message.resize(4 + frame as usize, 0);
        conn.read_exact(&mut message[4..]).await?;
        if let Ok((Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(piece))), _)) =
            Message::deserialize(&message, &[], None)
        {
            break piece;
        }
    };
    assert_eq!(*view.phase.borrow(), crate::FetchPhase::Trackers);
    assert!(!asked_for_peers_by_now(&session, &node, info_hash).await?);

    let mut out = vec![0u8; 256];
    let len = Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Reject(piece)))
        .serialize(&mut out, &PeerExtendedMessageIds::my)?;
    conn.write_all(&out[..len]).await?;
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
        .await?;
    next_get_peers(&node, info_hash).await?;
    assert!(still_open(&conn));
    fetch.abort();
    session.cancellation_token().cancel();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_fetch_without_discovery_whose_tracker_fails_waits() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_fetch_tracker_fails_waits", 4096, 1024).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_fetch_tracker_fails_waits_out")?;
    let session = Session::new_with_opts(out.path().into(), discovery_session_opts(&node)?).await?;

    let (fetch, mut view) =
        start_fetch(&session, magnet_of(&t.torrent)?, vec![vec![url]], true).await?;
    let (conn, _) = read_announce_query(&tracker).await?;
    respond(conn, REFUSED).await?;
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Waiting)
        .await?;
    assert_eq!(view.phase.borrow().to_string(), "no peers from trackers");
    assert!(!asked_for_peers_by_now(&session, &node, info_hash_of(&t.torrent)?).await?);
    fetch.abort();
    session.cancellation_token().cancel();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_fetch_with_no_tracker_and_no_discovery_waits() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_fetch_no_tracker_waits", 4096, 1024).await?;
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_fetch_no_tracker_waits_out")?;
    let session = Session::new_with_opts(out.path().into(), discovery_session_opts(&node)?).await?;

    // Added rather than refused: it waits, and says why.
    let (fetch, view) = start_fetch(&session, magnet_of(&t.torrent)?, Vec::new(), true).await?;
    assert_eq!(*view.phase.borrow(), crate::FetchPhase::Waiting);
    assert_eq!(view.phase.borrow().to_string(), "no peers from trackers");
    assert!(!fetch.is_finished());
    assert!(!asked_for_peers_by_now(&session, &node, info_hash_of(&t.torrent)?).await?);
    fetch.abort();
    session.cancellation_token().cancel();
    Ok(())
}

// The phase follows the announce table: a fetch with no discovery to go on
// to waits once its tracker fails, and goes back to its trackers when a
// later announce names a peer. It asks the DHT nothing throughout.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_waiting_fetch_goes_back_to_its_trackers_when_an_announce_names_a_peer()
-> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_fetch_waiting_then_named", 4096, 1024).await?;
    let info_hash = info_hash_of(&t.torrent)?;
    let peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let peer_addr = peer.local_addr()?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_fetch_waiting_then_named_out")?;
    let session = Session::new_with_opts(out.path().into(), discovery_session_opts(&node)?).await?;

    let (fetch, mut view) =
        start_fetch(&session, magnet_of(&t.torrent)?, vec![vec![url]], true).await?;
    let (conn, _) = read_announce_query(&tracker).await?;
    respond(conn, REFUSED).await?;
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Waiting)
        .await?;

    // The next announce, brought forward, names a peer: the fetch is back
    // on its trackers, and asks the peer.
    let trackers = view.trackers.clone().context("the fetch announces")?;
    assert!(trackers.reannounce(Duration::ZERO, None, true));
    let (conn, _) = read_announce_query(&tracker).await?;
    respond_bytes(conn, &answer_with_peer(peer_addr)?).await?;
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Trackers)
        .await?;
    let _asked = accept_handshake(&peer).await?;
    assert_eq!(*view.phase.borrow(), crate::FetchPhase::Trackers);
    assert!(!asked_for_peers_by_now(&session, &node, info_hash).await?);
    fetch.abort();
    session.cancellation_token().cancel();
    Ok(())
}

/// `torrent` marked private (BEP 27): its info dictionary, the last key of
/// the metainfo, ends with `pieces`, which `private` sorts after.
pub(crate) fn made_private(torrent: &[u8]) -> anyhow::Result<bytes::Bytes> {
    let body = torrent
        .strip_suffix(b"ee")
        .context("the info dictionary closes the metainfo")?;
    let private = [body, b"7:privatei1eee".as_slice()].concat();
    let parsed = crate::core::torrent_metainfo::torrent_from_bytes(&private)?;
    anyhow::ensure!(parsed.info.data.private, "not private");
    Ok(private.into())
}

/// A peer that serves `torrent`'s metadata to the first peer that connects,
/// private or not, and does nothing else. Returns its task and its address.
pub(super) async fn serve_metadata(
    torrent: &[u8],
) -> anyhow::Result<(tokio::task::JoinHandle<anyhow::Result<()>>, SocketAddr)> {
    let parsed = crate::core::torrent_metainfo::torrent_from_bytes(torrent)?;
    let info_hash = parsed.info_hashes.v1.context("a v1 torrent")?;
    let info = parsed.info.raw_bytes.as_ref().to_vec();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(async move {
        let (conn, _) = listener.accept().await?;
        serve_metadata_over(conn, info_hash, &info).await
    });
    Ok((task, addr))
}

/// Serves the metadata `info` over `conn`, from its handshake on, until the
/// connection ends.
async fn serve_metadata_over(
    mut conn: TcpStream,
    info_hash: crate::core::hash_id::Id20,
    info: &[u8],
) -> anyhow::Result<()> {
    let mut theirs = [0u8; 68];
    conn.read_exact(&mut theirs).await?;
    answer_handshake(&mut conn, info_hash).await?;
    serve_metadata_after_handshake(conn, info).await
}

/// Answers a peer's handshake for `info_hash`.
async fn answer_handshake(
    conn: &mut TcpStream,
    info_hash: crate::core::hash_id::Id20,
) -> anyhow::Result<()> {
    let mut out = [0u8; 68];
    let len = crate::peer_protocol::Handshake::new(
        info_hash,
        crate::core::hash_id::Id20::new([0x55; 20]),
    )
    .serialize_unchecked_len(&mut out);
    conn.write_all(&out[..len]).await?;
    Ok(())
}

/// Serves the metadata `info` over `conn`, its handshakes done, until the
/// connection ends.
async fn serve_metadata_after_handshake(mut conn: TcpStream, info: &[u8]) -> anyhow::Result<()> {
    use crate::buffers::ByteBuf;
    use crate::peer_protocol::{
        Message,
        extended::{
            ExtendedMessage, PeerExtendedMessageIds,
            handshake::ExtendedHandshake,
            ut_metadata::{UtMetadata, UtMetadataData},
        },
    };
    let size = u32::try_from(info.len())?;
    let mut out = vec![0u8; 64 * 1024];
    let mut ours = ExtendedHandshake::new();
    ours.metadata_size = Some(size);
    let len = Message::Extended(ExtendedMessage::Handshake(ours))
        .serialize(&mut out, &PeerExtendedMessageIds::my)?;
    conn.write_all(&out[..len]).await?;
    loop {
        let Ok(frame) = conn.read_u32().await else {
            return Ok(());
        };
        let mut message = frame.to_be_bytes().to_vec();
        message.resize(4 + frame as usize, 0);
        if conn.read_exact(&mut message[4..]).await.is_err() {
            return Ok(());
        }
        if let Ok((Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(piece))), _)) =
            Message::deserialize(&message, &[], None)
        {
            let data = UtMetadataData::from_bytes(piece, size, ByteBuf(info));
            let len = Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Data(data)))
                .serialize(&mut out, &PeerExtendedMessageIds::my)?;
            if conn.write_all(&out[..len]).await.is_err() {
                return Ok(());
            }
        }
    }
}

/// A peer that serves `torrent`'s metadata, then, once `send` comes, sends
/// `block` as piece 0 at offset 0, unasked, over the same connection.
/// Returns its task and its address.
async fn serve_metadata_then_a_block(
    torrent: &[u8],
    block: Vec<u8>,
    send: tokio::sync::oneshot::Receiver<()>,
) -> anyhow::Result<(tokio::task::JoinHandle<anyhow::Result<()>>, SocketAddr)> {
    use crate::buffers::ByteBuf;
    use crate::peer_protocol::{
        Handshake, Message, Piece,
        extended::{
            ExtendedMessage, PeerExtendedMessageIds,
            handshake::ExtendedHandshake,
            ut_metadata::{UtMetadata, UtMetadataData},
        },
    };
    let parsed = crate::core::torrent_metainfo::torrent_from_bytes(torrent)?;
    let info_hash = parsed.info_hashes.v1.context("a v1 torrent")?;
    let info = parsed.info.raw_bytes.as_ref().to_vec();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(async move {
        let (mut conn, _) = listener.accept().await?;
        let size = u32::try_from(info.len())?;
        let mut theirs = [0u8; 68];
        conn.read_exact(&mut theirs).await?;
        let mut out = vec![0u8; 64 * 1024];
        let len = Handshake::new(info_hash, crate::core::hash_id::Id20::new([0x56; 20]))
            .serialize_unchecked_len(&mut out);
        conn.write_all(&out[..len]).await?;
        let mut ours = ExtendedHandshake::new();
        ours.metadata_size = Some(size);
        let len = Message::Extended(ExtendedMessage::Handshake(ours))
            .serialize(&mut out, &PeerExtendedMessageIds::my)?;
        conn.write_all(&out[..len]).await?;
        // The metadata is one piece: served once asked for.
        loop {
            let frame = conn.read_u32().await?;
            let mut message = frame.to_be_bytes().to_vec();
            message.resize(4 + frame as usize, 0);
            conn.read_exact(&mut message[4..]).await?;
            if let Ok((
                Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(piece))),
                _,
            )) = Message::deserialize(&message, &[], None)
            {
                let data = UtMetadataData::from_bytes(piece, size, ByteBuf(&info));
                let len = Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Data(data)))
                    .serialize(&mut out, &PeerExtendedMessageIds::my)?;
                conn.write_all(&out[..len]).await?;
                break;
            }
        }
        send.await?;
        let len = Message::Piece(Piece::from_data(0, 0, &block))
            .serialize(&mut out, &PeerExtendedMessageIds::my)?;
        conn.write_all(&out[..len]).await?;
        // What the torrent sends from now is read and let be.
        let mut sink = vec![0u8; 64 * 1024];
        while conn.read(&mut sink).await? > 0 {}
        Ok(())
    });
    Ok((task, addr))
}

// libtorrent reads a checking torrent's connections
// (`peer_connection::can_read`), and counts a block no request asked for as
// payload received (`bt_peer_connection::on_piece` into `received_bytes`,
// src/bt_peer_connection.cpp:1097) and as redundant, at its whole length
// (`peer_connection::incoming_piece`: `add_redundant_bytes(p.length,
// waste_reason::piece_unknown)`, src/peer_connection.cpp:2904-2930,
// v2.0.15). A magnet's announces carry on through a first check that is not
// a full one (`torrent::start_announcing` returns while announcing,
// src/torrent.cpp:10330): the block counts in the first announce after the
// torrent goes live, and nowhere in `downloaded`.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_block_a_kept_peer_sends_while_the_magnet_checks_is_announced_redundant()
-> anyhow::Result<()> {
    block_while_checking("test_kept_block", false).await
}

// A full check stops the presence first (`torrent::on_resume_data_checked`,
// src/torrent.cpp:2367-2375, v2.0.15), and the one started after it clears
// the stats (`torrent::start_announcing`, :10351-10353): the block counts in
// the torrent's totals, and in no announce.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_block_a_kept_peer_sends_while_the_magnet_checks_in_full_is_announced_nowhere()
-> anyhow::Result<()> {
    block_while_checking("test_kept_block_full", true).await
}

/// A magnet whose kept connection sends a block no request asked for while
/// it checks, in full when `files_present`.
async fn block_while_checking(name: &str, files_present: bool) -> anyhow::Result<()> {
    setup_test_logging();
    const BLOCK: usize = 16384;
    let t = TestTorrent::new(
        name,
        4 * BLOCK,
        u32::try_from(BLOCK).expect("a block length fits a u32"),
    )
    .await?;
    let (send_block, block_sent) = tokio::sync::oneshot::channel();
    let (peer, peer_addr) =
        serve_metadata_then_a_block(&t.torrent, t.content[..BLOCK].to_vec(), block_sent).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix(name)?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let mut storage = super::e2e_peers::GatedStorageFactory::default();
    storage.files_present = files_present;
    storage.gate.hold();

    let add = session.add_torrent(
        AddTorrent::from_url(magnet_of(&t.torrent)?),
        Some(AddTorrentOptions {
            storage_factory: Some(storage.clone_box()),
            tracker_tiers: Some(named(vec![vec![url]])),
            identity: Some(identity_of(b'k')),
            ..Default::default()
        }),
    );
    let tracker_side = async {
        let (conn, query) = read_announce_query(&tracker).await?;
        assert_eq!(param(&query, "event"), Some("started"));
        respond_bytes(conn, &answer_with_peer(peer_addr)?).await
    };
    let (added, answered) = tokio::join!(add, tracker_side);
    answered?;
    let handle = added?.into_handle().context("expected a handle")?;

    // The check waits at the gate, the fetch's connection held.
    storage.gate.reached.notified().await;
    anyhow::ensure!(
        handle.with_state(|s| matches!(s, crate::ManagedTorrentState::Initializing(_)))
    );
    assert_eq!(handle.shared.fetch_connections.len(), 1);
    if files_present {
        let (conn, query) = read_announce_query(&tracker).await?;
        assert_eq!(param(&query, "event"), Some("stopped"));
        respond(conn, "d8:intervali1800e5:peers0:e").await?;
    }
    send_block
        .send(())
        .map_err(|()| anyhow::anyhow!("the peer stopped"))?;
    // Counted as it is read, while the torrent checks.
    while handle.totals().redundant_bytes == 0 {
        tokio::task::yield_now().await;
    }
    let totals = handle.totals();
    assert_eq!(totals.redundant_bytes, BLOCK as u64);
    assert_eq!(totals.fetched_bytes, BLOCK as u64);
    assert_eq!(totals.announced_downloaded(), 0);
    assert!(storage.gate.is_held());

    storage.gate.open();
    handle.wait_until_initialized().await?;
    anyhow::ensure!(handle.live().is_some(), "not live after the check");
    if files_present {
        let (conn, query) = read_announce_query(&tracker).await?;
        assert_eq!(param(&query, "event"), Some("started"));
        assert_eq!(param(&query, "peer_id"), Some("k".repeat(20).as_str()));
        assert_eq!(param(&query, "redundant"), Some("0"));
        assert_eq!(param(&query, "downloaded"), Some("0"));
        respond(conn, STARTED_AGAIN).await?;
        started_again_answered(&handle).await?;
    }
    session.pause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "peer_id"), Some("k".repeat(20).as_str()));
    let redundant = if files_present { "0" } else { "16384" };
    assert_eq!(param(&query, "redundant"), Some(redundant));
    assert_eq!(param(&query, "downloaded"), Some("0"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    // Counted once: the run that took the connection did not count it
    // again.
    assert_eq!(handle.totals().redundant_bytes, BLOCK as u64);
    peer.abort();
    Ok(())
}

/// A peer that serves `torrent`'s metadata over its first connection, as
/// [`serve_metadata`] does, then takes the next one, the torrent's own once
/// its metadata is known, answers its handshake and hands it over, open.
/// Returns its task and its address.
async fn serve_metadata_then_hand_over(
    torrent: &[u8],
) -> anyhow::Result<(
    tokio::task::JoinHandle<anyhow::Result<TcpStream>>,
    SocketAddr,
)> {
    let parsed = crate::core::torrent_metainfo::torrent_from_bytes(torrent)?;
    let info_hash = parsed.info_hashes.v1.context("a v1 torrent")?;
    let info = parsed.info.raw_bytes.as_ref().to_vec();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(async move {
        let (conn, _) = listener.accept().await?;
        serve_metadata_over(conn, info_hash, &info).await?;
        let conn = accept_handshake(&listener).await?;
        let mut conn = answer_without_extensions(conn, info_hash).await?;
        conn.flush().await?;
        Ok(conn)
    });
    Ok((task, addr))
}

/// Seeds `content`, in pieces of `piece_length`, over `conn`, whose
/// handshake is done: says it has every piece, unchokes, and answers each
/// request, until the connection ends.
async fn seed_over(mut conn: TcpStream, content: Vec<u8>, piece_length: u32) -> anyhow::Result<()> {
    use crate::buffers::ByteBuf;
    use crate::peer_protocol::{Message, Piece, extended::PeerExtendedMessageIds};
    let pieces = content.len().div_ceil(piece_length as usize);
    let mut have = vec![0u8; pieces.div_ceil(8)];
    for piece in 0..pieces {
        have[piece / 8] |= 0x80 >> (piece % 8);
    }
    let mut out = vec![0u8; 64 * 1024];
    for message in [Message::Bitfield(ByteBuf(&have)), Message::Unchoke] {
        let len = message.serialize(&mut out, &PeerExtendedMessageIds::my)?;
        conn.write_all(&out[..len]).await?;
    }
    loop {
        let Ok(frame) = conn.read_u32().await else {
            return Ok(());
        };
        let mut message = frame.to_be_bytes().to_vec();
        message.resize(4 + frame as usize, 0);
        if conn.read_exact(&mut message[4..]).await.is_err() {
            return Ok(());
        }
        if let Ok((Message::Request(request), _)) = Message::deserialize(&message, &[], None) {
            let start = request.index as usize * piece_length as usize + request.begin as usize;
            let block = &content[start..start + request.length as usize];
            let len = Message::Piece(Piece::from_data(request.index, request.begin, block))
                .serialize(&mut out, &PeerExtendedMessageIds::my)?;
            if conn.write_all(&out[..len]).await.is_err() {
                return Ok(());
            }
        }
    }
}

/// Whether the peer at `addr` is on the run's peer list.
fn listed(live: &crate::torrent_state::TorrentStateLive, addr: SocketAddr) -> bool {
    use crate::torrent_state::peer::stats::snapshot::{PeerStatsFilter, PeerStatsFilterState};
    live.per_peer_stats_snapshot(PeerStatsFilter {
        state: PeerStatsFilterState::All,
    })
    .peers
    .contains_key(&addr.to_string())
}

/// The peers the run has dropped because no tracker or the operator named
/// them.
fn untracked_dropped(live: &crate::torrent_state::TorrentStateLive) -> u32 {
    live.stats_snapshot().peer_stats.untracked_dropped
}

/// Waits until the drop counter `count` reads more than `watermark`, read
/// before the action that drops. The count is a plain counter with nothing
/// to wake on, so this yields between reads.
async fn untracked_dropped_past(count: impl Fn() -> u32, watermark: u32) {
    while count() <= watermark {
        tokio::task::yield_now().await;
    }
}

/// The torrent's run, once it has one.
pub(super) async fn live_run(
    handle: &crate::torrent_state::ManagedTorrentHandle,
) -> std::sync::Arc<crate::torrent_state::TorrentStateLive> {
    loop {
        let changed = handle.next_state_change();
        if let Some(live) = handle.live() {
            return live;
        }
        changed.await;
    }
}

/// The DHT, asked by `node`'s next get_peers for `info_hash`, names `peers`.
async fn dht_names<S: crate::network::DatagramSocket + ?Sized>(
    node: &std::sync::Arc<S>,
    info_hash: crate::core::hash_id::Id20,
    peers: &[SocketAddr],
) -> anyhow::Result<()> {
    use crate::dht::bprotocol::{MessageKind, Response, serialize_message};
    let (transaction_id, dht) = next_get_peers(node, info_hash).await?;
    let mut answer = Vec::new();
    serialize_message(
        &mut answer,
        transaction_id,
        None,
        None,
        MessageKind::Response(Response {
            id: crate::core::hash_id::Id20::new([0x33; 20]),
            values: Some(peers.iter().map(|&peer| peer.into()).collect()),
            token: Some(b"t".as_slice().into()),
            ..Default::default()
        }),
    )?;
    node.send_to(&answer, dht).await?;
    Ok(())
}

/// `node` answers the DHT's next get_peers for `info_hash` with a token and
/// nothing else: no peers and no nodes, so a search that asked only `node`
/// ends on the answer.
async fn dht_gives_token<S: crate::network::DatagramSocket + ?Sized>(
    node: &std::sync::Arc<S>,
    info_hash: crate::core::hash_id::Id20,
) -> anyhow::Result<()> {
    use crate::dht::bprotocol::{MessageKind, Response, serialize_message};
    let (transaction_id, dht) = next_get_peers(node, info_hash).await?;
    let mut answer = Vec::new();
    serialize_message(
        &mut answer,
        transaction_id,
        None,
        None,
        MessageKind::Response(Response {
            id: crate::core::hash_id::Id20::new([0x33; 20]),
            token: Some(b"t".as_slice().into()),
            ..Default::default()
        }),
    )?;
    node.send_to(&answer, dht).await?;
    Ok(())
}

/// Waits until `ends` shows `done` of the searches for `info_hash`.
async fn searches_until(
    ends: &mut tokio::sync::watch::Receiver<
        std::collections::HashMap<crate::core::hash_id::Id20, crate::dht::SearchEnds>,
    >,
    info_hash: crate::core::hash_id::Id20,
    done: impl Fn(&crate::dht::SearchEnds) -> bool,
) -> anyhow::Result<()> {
    ends.wait_for(|ends| ends.get(&info_hash).is_some_and(&done))
        .await?;
    Ok(())
}

/// Adds `magnet` to `session`, running, announcing to `url`. Returns the add
/// and the view of its metadata fetch.
async fn add_running_magnet(
    session: &std::sync::Arc<Session>,
    magnet: String,
    url: &str,
) -> anyhow::Result<(
    tokio::task::JoinHandle<anyhow::Result<crate::AddTorrentResponse>>,
    crate::MetadataFetch,
)> {
    let (fetch_tx, fetch_rx) = tokio::sync::oneshot::channel();
    let add = tokio::spawn({
        let session = session.clone();
        let url = url.to_owned();
        async move {
            session
                .add_torrent(
                    AddTorrent::from_url(magnet),
                    Some(AddTorrentOptions {
                        storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                        tracker_tiers: Some(named(vec![vec![url]])),
                        metadata_fetch: Some(fetch_tx),
                        ..Default::default()
                    }),
                )
                .await
        }
    });
    Ok((add, fetch_rx.await?))
}

/// Whether the torrent's announce table holds an accepted announce.
fn tracker_answered(handle: &crate::torrent_state::ManagedTorrentHandle) -> bool {
    handle
        .tracker_status()
        .is_some_and(|status| crate::session::a_tracker_answered(&status.announces()))
}

/// Waits until `done` holds of the torrent's announce table.
async fn table_until(
    handle: &crate::torrent_state::ManagedTorrentHandle,
    done: impl Fn(&[TrackerAnnounce]) -> bool,
) -> anyhow::Result<()> {
    let mut table = handle.tracker_status().context("no trackers")?.subscribe();
    table.wait_for(|rows| done(rows)).await?;
    Ok(())
}

/// The scene each private-magnet test starts from: a torrent, its tracker,
/// a DHT node the test answers for, and a session announcing to both.
struct MagnetScene {
    t: TestTorrent,
    info_hash: crate::core::hash_id::Id20,
    tracker: TcpListener,
    url: String,
    node: std::sync::Arc<crate::network::KernelUdp>,
    session: std::sync::Arc<Session>,
    _out: TempDir,
}

impl MagnetScene {
    async fn new(name: &str, private: bool) -> anyhow::Result<Self> {
        let mut t = TestTorrent::new(name, 4096, 1024).await?;
        if private {
            t.torrent = made_private(&t.torrent)?;
        }
        let info_hash = info_hash_of(&t.torrent)?;
        let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let url = format!("http://{}/announce", tracker.local_addr()?);
        let node = crate::test_support::loopback_kernel_udp();
        let out = TempDir::with_prefix(format!("{name}_out"))?;
        let session =
            Session::new_with_opts(out.path().into(), discovery_session_opts(&node)?).await?;
        Ok(Self {
            t,
            info_hash,
            tracker,
            url,
            node,
            session,
            _out: out,
        })
    }

    /// Adds the magnet, running. Its first announce is refused, and the
    /// DHT names `peers`; the add ends once one of them served the
    /// metadata.
    async fn add_found_on_the_dht(
        &self,
        peers: &[SocketAddr],
    ) -> anyhow::Result<crate::torrent_state::ManagedTorrentHandle> {
        let (add, mut view) =
            add_running_magnet(&self.session, magnet_of(&self.t.torrent)?, &self.url).await?;
        let (conn, _) = read_announce_query(&self.tracker).await?;
        respond(conn, REFUSED).await?;
        view.phase
            .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
            .await?;
        dht_names(&self.node, self.info_hash, peers).await?;
        add.await??.into_handle().context("expected a handle")
    }

    /// The tracker's answer to the torrent's next announce, brought forward
    /// now, names `peer`.
    async fn tracker_names(
        &self,
        handle: &crate::torrent_state::ManagedTorrentHandle,
        peer: SocketAddr,
    ) -> anyhow::Result<()> {
        handle.force_reannounce(Duration::ZERO, None, true);
        let (conn, _) = read_announce_query(&self.tracker).await?;
        respond_bytes(conn, &answer_with_peer(peer)?).await?;
        table_until(handle, crate::session::a_tracker_answered).await
    }
}

// A private magnet whose tracker failed found its metadata on a peer the
// DHT named; the run connects to that peer again. Once the tracker answers,
// the peer's connection is closed and it leaves the list, while the peer
// the tracker named stays.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_private_magnets_dht_peer_leaves_once_its_tracker_answers() -> anyhow::Result<()> {
    setup_test_logging();
    let scene = MagnetScene::new("test_private_dht_peer_leaves", true).await?;
    let (from_dht, dht_peer) = serve_metadata_then_hand_over(&scene.t.torrent).await?;
    let tracker_peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let tracker_peer = tracker_peer.local_addr()?;

    let handle = scene.add_found_on_the_dht(&[dht_peer]).await?;
    assert!(handle.is_private());
    // No tracker has answered: the run connects to the DHT's peer again.
    let mut conn = from_dht.await??;
    let live = live_run(&handle).await;
    assert!(!tracker_answered(&handle));
    assert!(listed(&live, dht_peer));

    scene.tracker_names(&handle, tracker_peer).await?;

    // The DHT's peer sees its connection closed, and leaves the list.
    let mut rest = Vec::new();
    let _ = conn.read_to_end(&mut rest).await;
    while listed(&live, dht_peer) {
        tokio::task::yield_now().await;
    }
    // The peer the tracker named joins the list, and stays on it.
    while !listed(&live, tracker_peer) {
        tokio::task::yield_now().await;
    }
    assert!(!listed(&live, dht_peer));
    scene.session.cancellation_token().cancel();
    Ok(())
}

// A private magnet whose tracker never answers keeps the peer the DHT
// named, and downloads from it.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_private_magnet_whose_tracker_never_answers_downloads_from_its_dht_peer()
-> anyhow::Result<()> {
    setup_test_logging();
    let scene = MagnetScene::new("test_private_dead_tracker", true).await?;
    let (from_dht, dht_peer) = serve_metadata_then_hand_over(&scene.t.torrent).await?;

    let handle = scene.add_found_on_the_dht(&[dht_peer]).await?;
    assert!(handle.is_private());
    let conn = from_dht.await??;
    let seeding = tokio::spawn(seed_over(conn, scene.t.content.clone(), 1024));
    let live = live_run(&handle).await;
    live.wait_until_completed().await;

    assert!(!tracker_answered(&handle));
    assert!(listed(&live, dht_peer));
    seeding.abort();
    scene.session.cancellation_token().cancel();
    Ok(())
}

// A private magnet whose tracker answered before the metadata came, naming
// a peer that could not serve it, found the metadata on a peer the DHT
// named. The run starts without that peer, and with the tracker's.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_private_magnet_answered_before_its_metadata_drops_its_dht_peer_at_once()
-> anyhow::Result<()> {
    setup_test_logging();
    let scene = MagnetScene::new("test_private_answered_first", true).await?;
    let (server, dht_peer) = serve_metadata(&scene.t.torrent).await?;
    let tracker_peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let tracker_peer_addr = tracker_peer.local_addr()?;

    let (add, mut view) =
        add_running_magnet(&scene.session, magnet_of(&scene.t.torrent)?, &scene.url).await?;
    // The tracker answers, naming a peer that cannot serve the metadata: it
    // speaks no extension protocol, and closes.
    let (conn, _) = read_announce_query(&scene.tracker).await?;
    respond_bytes(conn, &answer_with_peer(tracker_peer_addr)?).await?;
    let conn = accept_handshake(&tracker_peer).await?;
    drop(answer_without_extensions(conn, scene.info_hash).await?);
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
        .await?;
    dht_names(&scene.node, scene.info_hash, &[dht_peer]).await?;
    let handle = add.await??.into_handle().context("expected a handle")?;

    let live = live_run(&handle).await;
    assert!(!listed(&live, dht_peer));
    assert!(listed(&live, tracker_peer_addr));
    server.abort();
    scene.session.cancellation_token().cancel();
    Ok(())
}

// As above, the tracker's peer staying connected: the fetch found it unable
// at its handshake and went on to the DHT, and the run starts with it and
// without the DHT's peer.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_private_magnet_answered_by_a_connected_unable_peer_drops_its_dht_peer_at_once()
-> anyhow::Result<()> {
    setup_test_logging();
    let scene = MagnetScene::new("test_private_answered_held", true).await?;
    let (server, dht_peer) = serve_metadata(&scene.t.torrent).await?;
    let tracker_peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let tracker_peer_addr = tracker_peer.local_addr()?;

    let (add, mut view) =
        add_running_magnet(&scene.session, magnet_of(&scene.t.torrent)?, &scene.url).await?;
    let (conn, _) = read_announce_query(&scene.tracker).await?;
    respond_bytes(conn, &answer_with_peer(tracker_peer_addr)?).await?;
    let conn = accept_handshake(&tracker_peer).await?;
    let _held = answer_without_extensions(conn, scene.info_hash).await?;
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
        .await?;
    dht_names(&scene.node, scene.info_hash, &[dht_peer]).await?;
    let handle = add.await??.into_handle().context("expected a handle")?;

    let live = live_run(&handle).await;
    assert!(!listed(&live, dht_peer));
    assert!(listed(&live, tracker_peer_addr));
    server.abort();
    scene.session.cancellation_token().cancel();
    Ok(())
}

// A public magnet keeps the peer the DHT named after its tracker answers.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_public_magnets_dht_peer_stays_once_its_tracker_answers() -> anyhow::Result<()> {
    setup_test_logging();
    let scene = MagnetScene::new("test_public_dht_peer_stays", false).await?;
    // The fetch's connection to it goes on with the run, open.
    let (_server, dht_peer) = serve_metadata(&scene.t.torrent).await?;
    let tracker_peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let tracker_peer = tracker_peer.local_addr()?;

    let handle = scene.add_found_on_the_dht(&[dht_peer]).await?;
    assert!(!handle.is_private());
    let live = live_run(&handle).await;
    scene.tracker_names(&handle, tracker_peer).await?;

    while !listed(&live, tracker_peer) {
        tokio::task::yield_now().await;
    }
    assert!(listed(&live, dht_peer));
    scene.session.cancellation_token().cancel();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_private_torrent_found_on_the_dht_takes_peers_from_its_trackers_alone()
-> anyhow::Result<()> {
    use crate::dht::bprotocol::{MessageKind, Response, serialize_message};
    setup_test_logging();
    let mut t = TestTorrent::new("test_fetch_private_after_dht", 4096, 1024).await?;
    t.torrent = made_private(&t.torrent)?;
    let info_hash = info_hash_of(&t.torrent)?;
    let (server, seeder_addr) = serve_metadata(&t.torrent).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let node = crate::test_support::loopback_udp().await;
    let out = TempDir::with_prefix("test_fetch_private_after_dht_out")?;
    let session = Session::new_with_opts(out.path().into(), discovery_session_opts(&node)?).await?;

    // A running add: its fetch is the start of the torrent's run.
    let (fetch_tx, fetch_rx) = tokio::sync::oneshot::channel();
    let add = tokio::spawn({
        let session = session.clone();
        let magnet = magnet_of(&t.torrent)?;
        let url = url.clone();
        async move {
            session
                .add_torrent(
                    AddTorrent::from_url(magnet),
                    Some(AddTorrentOptions {
                        storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                        tracker_tiers: Some(named(vec![vec![url]])),
                        metadata_fetch: Some(fetch_tx),
                        ..Default::default()
                    }),
                )
                .await
        }
    });
    let mut view: crate::MetadataFetch = fetch_rx.await?;
    let (conn, _) = read_announce_query(&tracker).await?;
    respond(conn, REFUSED).await?;
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
        .await?;

    // The DHT names the seeder, which serves the metadata: private.
    let (transaction_id, dht) = next_get_peers(&node, info_hash).await?;
    let mut answer = Vec::new();
    serialize_message(
        &mut answer,
        transaction_id,
        None,
        None,
        MessageKind::Response(Response {
            id: crate::core::hash_id::Id20::new([0x33; 20]),
            values: Some(vec![seeder_addr.into()]),
            token: Some(b"t".as_slice().into()),
            ..Default::default()
        }),
    )?;
    node.send_to(&answer, dht).await?;
    let handle = add.await??.into_handle().context("expected a handle")?;

    // From its metadata on, it takes peers from its trackers alone.
    assert!(handle.is_private());
    server.abort();
    session.cancellation_token().cancel();
    Ok(())
}

/// A session running the DHT, bootstrapped from `node`, and local discovery
/// over a socket that records what it sends.
async fn dht_and_lsd_session(
    out: &TempDir,
    node: &std::sync::Arc<crate::network::KernelUdp>,
) -> anyhow::Result<std::sync::Arc<Session>> {
    let (session, _sent) = dht_and_lsd_session_on(out, node, None).await?;
    Ok(session)
}

/// [`dht_and_lsd_session`] on `listen`, with what local discovery sends.
async fn dht_and_lsd_session_on(
    out: &TempDir,
    node: &std::sync::Arc<crate::network::KernelUdp>,
    listen: Option<ListenerOptions>,
) -> anyhow::Result<(
    std::sync::Arc<Session>,
    tokio::sync::mpsc::UnboundedReceiver<String>,
)> {
    let (sent_tx, sent) = tokio::sync::mpsc::unbounded_channel();
    let session = Session::new_with_opts(
        out.path().into(),
        SessionOptions {
            disable_local_service_discovery: false,
            lsd_socket: Some(Box::new(crate::lsd::RecordingSocket(sent_tx))),
            listen,
            ..discovery_session_opts(node)?
        },
    )
    .await?;
    anyhow::ensure!(session.get_dht().is_some() && session.lsd.is_some());
    Ok((session, sent))
}

/// Local discovery's next announce of `info_hash`, passing over others.
async fn next_lsd_announce(
    sent: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
    info_hash: crate::core::hash_id::Id20,
) -> anyhow::Result<()> {
    let line = format!("Infohash: {}\r", info_hash.as_string());
    loop {
        let announce = sent.recv().await.context("local discovery stopped")?;
        if announce.contains(&line) {
            return Ok(());
        }
    }
}

/// Whether local discovery announced `info_hash` before its next announce
/// of `marker`.
async fn lsd_announced_before(
    sent: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
    info_hash: crate::core::hash_id::Id20,
    marker: crate::core::hash_id::Id20,
) -> anyhow::Result<bool> {
    let line = |hash: crate::core::hash_id::Id20| format!("Infohash: {}\r", hash.as_string());
    let (ours, theirs) = (line(info_hash), line(marker));
    let mut announced = false;
    loop {
        let announce = sent.recv().await.context("local discovery stopped")?;
        announced |= announce.contains(&ours);
        if announce.contains(&theirs) {
            return Ok(announced);
        }
    }
}

/// Where the session's peer finders were asked to look for `info_hash`, in
/// the order they handed out their streams.
fn looked(
    session: &Session,
    info_hash: crate::core::hash_id::Id20,
) -> Vec<crate::type_aliases::PeerSourceFlag> {
    session
        .handed_out
        .lock()
        .unwrap()
        .iter()
        .filter(|(asked, _)| *asked == info_hash)
        .map(|(_, source)| *source)
        .collect()
}

/// Adds `torrent` running, announcing to `url`, and returns once it is
/// live: its peers are looked for from then.
async fn add_running(
    session: &std::sync::Arc<Session>,
    torrent: bytes::Bytes,
    url: &str,
) -> anyhow::Result<crate::torrent_state::ManagedTorrentHandle> {
    add_running_as(session, torrent, url, false).await
}

/// The same, taken as complete on the word of the add when `seed_mode`.
async fn add_running_as(
    session: &std::sync::Arc<Session>,
    torrent: bytes::Bytes,
    url: &str,
    seed_mode: bool,
) -> anyhow::Result<crate::torrent_state::ManagedTorrentHandle> {
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                tracker_tiers: Some(named(vec![vec![url]])),
                seed_mode,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    live_run(&handle).await;
    Ok(handle)
}

// libtorrent `torrent::should_announce_dht` and `torrent::lsd_announce`: a
// private torrent added on a session running the DHT and local discovery
// is handed neither, sends the DHT no get_peers and registers nothing with
// local discovery; it asks its trackers alone. A public one, on the same
// session, is handed both.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_private_torrent_asks_neither_the_dht_nor_local_discovery() -> anyhow::Result<()> {
    use crate::type_aliases::PeerSourceFlag::{Dht, Lsd, Tracker};
    setup_test_logging();
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_private_no_dht_lsd_out")?;
    // Local discovery announces only a port peers can reach. A loopback
    // listener tells none unless an announce port is set (listen.rs), so
    // the session sets one.
    let (session, mut sent) = dht_and_lsd_session_on(
        &out,
        &node,
        Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            announce_port: Some(6881),
            ..Default::default()
        }),
    )
    .await?;
    let lsd = session.lsd.clone().context("no LSD")?;

    let mut private = TestTorrent::new("test_private_no_dht_lsd", 4096, 1024).await?;
    private.torrent = made_private(&private.torrent)?;
    let private_hash = info_hash_of(&private.torrent)?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let handle = add_running(&session, private.torrent.clone(), &url).await?;
    assert!(handle.is_private());
    // Its peers are looked for as it goes live: on its trackers alone.
    assert_eq!(looked(&session, private_hash), [Tracker]);
    // Its first announce: its peer search runs, and has asked the DHT and
    // local discovery nothing.
    let (conn, _) = read_announce_query(&tracker).await?;
    respond(conn, REFUSED).await?;
    assert!(!asked_for_peers_by_now(&session, &node, private_hash).await?);
    assert!(!lsd.registered(private_hash));

    // A public torrent on the same session is handed the DHT and local
    // discovery, and asks the DHT.
    let public = TestTorrent::new("test_public_dht_lsd", 4096, 1024).await?;
    let public_hash = info_hash_of(&public.torrent)?;
    let public_tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let public_url = format!("http://{}/announce", public_tracker.local_addr()?);
    let _public = add_running(&session, public.torrent.clone(), &public_url).await?;
    assert_eq!(looked(&session, public_hash), [Tracker, Dht, Lsd]);
    next_get_peers(&node, public_hash).await?;
    next_lsd_announce(&mut sent, public_hash).await?;
    assert!(lsd.registered(public_hash));

    assert_eq!(looked(&session, private_hash), [Tracker]);
    assert!(!lsd.registered(private_hash));
    session.cancellation_token().cancel();
    Ok(())
}

// The same for torrents added as complete, whose pieces are checked as they
// are asked for: the private one asks its trackers alone, and the public one
// is handed all three.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_private_torrent_added_as_a_seed_asks_neither_the_dht_nor_local_discovery()
-> anyhow::Result<()> {
    use crate::type_aliases::PeerSourceFlag::{Dht, Lsd, Tracker};
    setup_test_logging();
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_private_seed_no_dht_lsd_out")?;
    // The announce port set, or local discovery has none to announce.
    let (session, mut sent) = dht_and_lsd_session_on(
        &out,
        &node,
        Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            announce_port: Some(6881),
            ..Default::default()
        }),
    )
    .await?;
    let lsd = session.lsd.clone().context("no LSD")?;

    let mut private = TestTorrent::new("test_private_seed_no_dht_lsd", 4096, 1024).await?;
    private.torrent = made_private(&private.torrent)?;
    let private_hash = info_hash_of(&private.torrent)?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let handle = add_running_as(&session, private.torrent.clone(), &url, true).await?;
    assert!(handle.is_private());
    assert!(handle.seed_mode());
    assert_eq!(looked(&session, private_hash), [Tracker]);
    let (conn, _) = read_announce_query(&tracker).await?;
    respond(conn, REFUSED).await?;
    assert!(!asked_for_peers_by_now(&session, &node, private_hash).await?);
    assert!(!lsd.registered(private_hash));

    let public = TestTorrent::new("test_public_seed_dht_lsd", 4096, 1024).await?;
    let public_hash = info_hash_of(&public.torrent)?;
    let public_tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let public_url = format!("http://{}/announce", public_tracker.local_addr()?);
    let _public = add_running_as(&session, public.torrent.clone(), &public_url, true).await?;
    assert_eq!(looked(&session, public_hash), [Tracker, Dht, Lsd]);
    next_get_peers(&node, public_hash).await?;
    next_lsd_announce(&mut sent, public_hash).await?;
    assert!(lsd.registered(public_hash));

    assert_eq!(looked(&session, private_hash), [Tracker]);
    assert!(!lsd.registered(private_hash));
    session.cancellation_token().cancel();
    Ok(())
}

// A private magnet whose tracker names the peer that serves its metadata:
// neither its metadata fetch nor its run, once the metadata says it is
// private, is handed the DHT or local discovery, the DHT is sent no
// get_peers for it and local discovery registers nothing.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_private_magnets_tracker_fetch_and_its_run_ask_neither_the_dht_nor_local_discovery()
-> anyhow::Result<()> {
    use crate::type_aliases::PeerSourceFlag::Tracker;
    setup_test_logging();
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_private_magnet_no_dht_lsd_out")?;
    let session = dht_and_lsd_session(&out, &node).await?;
    let lsd = session.lsd.clone().context("no LSD")?;
    let mut t = TestTorrent::new("test_private_magnet_no_dht_lsd", 4096, 1024).await?;
    t.torrent = made_private(&t.torrent)?;
    let info_hash = info_hash_of(&t.torrent)?;
    let (server, seeder) = serve_metadata(&t.torrent).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);

    let (add, view) = add_running_magnet(&session, magnet_of(&t.torrent)?, &url).await?;
    let (conn, _) = read_announce_query(&tracker).await?;
    respond_bytes(conn, &answer_with_peer(seeder)?).await?;
    let handle = add.await??.into_handle().context("expected a handle")?;

    // The fetch asked its trackers, whose answer named the peer that served
    // the metadata, so it never went on to the DHT and local discovery.
    // The metadata says private; the run is handed its trackers alone.
    assert!(handle.is_private());
    assert_eq!(*view.phase.borrow(), crate::FetchPhase::Trackers);
    live_run(&handle).await;
    assert_eq!(looked(&session, info_hash), [Tracker, Tracker]);
    // Its next announce, once it runs: the run's search runs, and has asked
    // the DHT and local discovery nothing.
    handle.force_reannounce(Duration::ZERO, None, true);
    let (conn, _) = read_announce_query(&tracker).await?;
    respond(conn, REFUSED).await?;
    assert!(!asked_for_peers_by_now(&session, &node, info_hash).await?);
    assert!(!lsd.registered(info_hash));
    server.abort();
    session.cancellation_token().cancel();
    Ok(())
}

// A public magnet's fetch that goes on to discovery listens on local
// discovery and announces nothing there while its metadata is fetched: a
// running torrent registered after it announces first.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_fetch_on_discovery_announces_nothing_on_local_discovery() -> anyhow::Result<()> {
    setup_test_logging();
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_fetch_no_lsd_announce_out")?;
    // A port to tell, so the running torrent announces.
    let (session, mut sent) = dht_and_lsd_session_on(
        &out,
        &node,
        Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            announce_port: Some(6881),
            ..Default::default()
        }),
    )
    .await?;
    let lsd = session.lsd.clone().context("no LSD")?;
    let t = TestTorrent::new("test_fetch_no_lsd_announce", 4096, 1024).await?;
    let info_hash = info_hash_of(&t.torrent)?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);

    let (add, mut view) = add_running_magnet(&session, magnet_of(&t.torrent)?, &url).await?;
    let (conn, _) = read_announce_query(&tracker).await?;
    respond(conn, REFUSED).await?;
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
        .await?;
    // It asks the DHT, and listens on local discovery: each source starts
    // as the fetch's peer stream first polls it, in no set order.
    next_get_peers(&node, info_hash).await?;
    lsd.wait_registered(info_hash).await;

    // A running torrent registers after it and announces: an announce of
    // the fetch would have gone first.
    let marker = TestTorrent::new("test_fetch_no_lsd_announce_marker", 4096, 1024).await?;
    let marker_hash = info_hash_of(&marker.torrent)?;
    let marker_tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let marker_url = format!("http://{}/announce", marker_tracker.local_addr()?);
    let _marker = add_running(&session, marker.torrent.clone(), &marker_url).await?;
    assert!(!lsd_announced_before(&mut sent, info_hash, marker_hash).await?);
    assert_eq!(*view.phase.borrow(), crate::FetchPhase::Discovery);
    assert!(!add.is_finished());
    add.abort();
    session.cancellation_token().cancel();
    Ok(())
}

// A public magnet's fetch on discovery asks the DHT and announces itself to
// no node: the node that answered its lookup with a token is sent no
// announce_peer once the search has ended. A running torrent on the same
// session, answered the same way, is announced.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_fetch_on_discovery_announces_nothing_on_the_dht() -> anyhow::Result<()> {
    setup_test_logging();
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_fetch_no_dht_announce_out")?;
    // A port to tell, so a running torrent announces it.
    let (session, _sent) = dht_and_lsd_session_on(
        &out,
        &node,
        Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            announce_port: Some(6881),
            ..Default::default()
        }),
    )
    .await?;
    let mut ends = session.get_dht().context("no DHT")?.search_ends();
    let t = TestTorrent::new("test_fetch_no_dht_announce", 4096, 1024).await?;
    let info_hash = info_hash_of(&t.torrent)?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);

    let (add, mut view) = add_running_magnet(&session, magnet_of(&t.torrent)?, &url).await?;
    let (conn, _) = read_announce_query(&tracker).await?;
    respond(conn, REFUSED).await?;
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
        .await?;
    dht_gives_token(&node, info_hash).await?;
    // The search's walk has ended, and with it whatever it sends as it ends.
    searches_until(&mut ends, info_hash, |ends| ends.walks >= 1).await?;
    assert!(!announced_by_now(&session, &node, info_hash).await?);
    assert!(!add.is_finished());

    // A running torrent's search, given a token the same way, announces.
    let running = TestTorrent::new("test_fetch_no_dht_announce_running", 4096, 1024).await?;
    let running_hash = info_hash_of(&running.torrent)?;
    let running_tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let running_url = format!("http://{}/announce", running_tracker.local_addr()?);
    let _running = add_running(&session, running.torrent.clone(), &running_url).await?;
    dht_gives_token(&node, running_hash).await?;
    searches_until(&mut ends, running_hash, |ends| ends.walks >= 1).await?;
    assert!(announced_by_now(&session, &node, running_hash).await?);
    assert!(!announced_by_now(&session, &node, info_hash).await?);
    add.abort();
    session.cancellation_token().cancel();
    Ok(())
}

// A private magnet's fetch that went on to the DHT finds its metadata on a
// peer a node named. The metadata says private: the fetch's search has
// ended, and the DHT asks the node nothing more for it.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_private_magnets_dht_search_ends_once_its_metadata_lands() -> anyhow::Result<()> {
    setup_test_logging();
    let scene = MagnetScene::new("test_private_dht_search_ends", true).await?;
    let mut ends = scene.session.get_dht().context("no DHT")?.search_ends();
    let (server, seeder) = serve_metadata(&scene.t.torrent).await?;

    let handle = scene.add_found_on_the_dht(&[seeder]).await?;
    assert!(handle.is_private());
    // The fetch searched once per family; both searches have stopped.
    searches_until(&mut ends, scene.info_hash, |ends| ends.stopped == 2).await?;
    // A query the search sent before it stopped may still be on its way:
    // the first ping passes it. Nothing is sent after the second.
    asked_for_peers_by_now(&scene.session, &scene.node, scene.info_hash).await?;
    live_run(&handle).await;
    assert!(!asked_for_peers_by_now(&scene.session, &scene.node, scene.info_hash).await?);
    assert_eq!(ends.borrow()[&scene.info_hash].stopped, 2);
    server.abort();
    scene.session.cancellation_token().cancel();
    Ok(())
}

// An announce tells the tracker the encryption the torrent's connections
// are made under: on a session that allows it, a torrent that takes the
// session's policy, or allows or prefers it, says `supportcrypto`, one that
// requires it says
// `requirecrypto` too, and one that never encrypts says neither.
#[tokio::test(flavor = "multi_thread")]
async fn test_an_announce_says_the_encryption_the_torrent_connects_under() -> anyhow::Result<()> {
    use crate::{EncryptionPolicy, PeerConnectionOptions};
    setup_test_logging();
    let out = TempDir::with_prefix("test_announce_crypto_out")?;
    let session = Session::new_with_opts(
        out.path().into(),
        SessionOptions {
            encryption: EncryptionPolicy::Allow,
            ..tracker_session_opts()?
        },
    )
    .await?;
    for (name, policy, support, require) in [
        ("announce_crypto_session", None, Some("1"), None),
        (
            "announce_crypto_allow",
            Some(EncryptionPolicy::Allow),
            Some("1"),
            None,
        ),
        (
            "announce_crypto_prefer",
            Some(EncryptionPolicy::Prefer),
            Some("1"),
            None,
        ),
        (
            "announce_crypto_require",
            Some(EncryptionPolicy::Require),
            Some("1"),
            Some("1"),
        ),
        (
            "announce_crypto_disabled",
            Some(EncryptionPolicy::Disabled),
            None,
            None,
        ),
    ] {
        let t = TestTorrent::new(name, 4096, 1024).await?;
        let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let url = format!("http://{}/announce", tracker.local_addr()?);
        session
            .add_torrent(
                AddTorrent::from_bytes(t.torrent.clone()),
                Some(AddTorrentOptions {
                    storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                    trackers: Some(vec![url]),
                    peer_opts: Some(PeerConnectionOptions {
                        encryption: policy,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            )
            .await?;
        let (conn, query) = read_announce_query(&tracker).await?;
        assert_eq!(param(&query, "event"), Some("started"), "{name}");
        assert_eq!(param(&query, "supportcrypto"), support, "{name}");
        assert_eq!(param(&query, "requirecrypto"), require, "{name}");
        respond(conn, "d8:intervali1800e5:peers0:e").await?;
    }
    session.cancellation_token().cancel();
    Ok(())
}

// The `tracker id` a tracker gave is the torrent's to send back for as long
// as its identity is kept: the `started` of a resumed run carries it, and so
// does the `started` of the torrent added to another session under the same
// identity, as a session reopening adds it.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_tracker_id_outlives_the_run_and_the_session() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_tracker_id_kept", 4096, 1024).await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let add = || {
        Some(AddTorrentOptions {
            storage_factory: Some(MemoryStorageFactory::default().clone_box()),
            trackers: Some(vec![url.clone()]),
            paused: true,
            ..Default::default()
        })
    };
    let out = TempDir::with_prefix("test_tracker_id_kept_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let handle = session
        .add_torrent(AddTorrent::from_bytes(t.torrent.clone()), add())
        .await?
        .into_handle()
        .context("expected a handle")?;
    handle.wait_until_initialized().await?;

    session.unpause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "trackerid"), None);
    respond(conn, "d8:intervali1800e5:peers0:10:tracker id3:t-1e").await?;
    let status = handle.tracker_status().context("a live run has a table")?;
    status.subscribe().wait_for(|a| a[0].last.is_some()).await?;

    session.pause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "trackerid"), Some("t-1"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    status.subscribe().wait_for(|a| !a[0].in_flight).await?;

    // A resumed run: a new tracker task.
    session.unpause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "trackerid"), Some("t-1"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    let status = handle.tracker_status().context("a live run has a table")?;
    status
        .subscribe()
        .wait_for(|a| a[0].last.is_some() && !a[0].in_flight)
        .await?;
    let identity = handle.shared().identity();
    session.pause(&handle).await?;
    let (conn, _) = read_announce_query(&tracker).await?;
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    status.subscribe().wait_for(|a| !a[0].in_flight).await?;

    // Another session, the torrent added under the identity it had.
    let out2 = TempDir::with_prefix("test_tracker_id_kept_out2")?;
    let reopened = Session::new_with_opts(out2.path().into(), tracker_session_opts()?).await?;
    let again = reopened
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                identity: Some(identity),
                paused: false,
                ..add().unwrap()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "trackerid"), Some("t-1"));
    respond(conn, "d8:intervali1800e5:peers0:e").await?;
    let status = again.tracker_status().context("a live run has a table")?;
    status.subscribe().wait_for(|a| a[0].last.is_some()).await?;
    Ok(())
}

/// A torrent added with 4 of its 10 pieces, its tracker and a seeder, run up
/// to its `completed` announce, which is handed back unanswered.
struct Completing {
    t: TestTorrent,
    _seeder: std::sync::Arc<Session>,
    tracker: TcpListener,
    url: String,
    session: std::sync::Arc<Session>,
    handle: crate::torrent_state::ManagedTorrentHandle,
    completed: TcpStream,
}

async fn run_to_completed(name: &str, out: &TempDir) -> anyhow::Result<Completing> {
    const PIECE_LENGTH: u32 = 1024;
    const PIECES: usize = 10;
    let t = TestTorrent::new(name, PIECES * PIECE_LENGTH as usize, PIECE_LENGTH).await?;
    let (seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let mut have = BF::from_boxed_slice(vec![0u8; PIECES.div_ceil(8)].into_boxed_slice());
    for p in 0..4 {
        have.set(p, true);
    }
    let session = Session::new_with_opts(out.path().into(), held_answer_session_opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url.clone()]),
                checkpoint: Some(crate::Checkpoint::pieces(have)),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    respond_bytes(conn, &answer_with_peer(seeder_addr)?).await?;
    let (completed, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    Ok(Completing {
        t,
        _seeder: seeder,
        tracker,
        url,
        session,
        handle,
        completed,
    })
}

/// Waits until the announce table of `handle`'s run says its tracker's last
/// announce ended and `done` holds of it.
async fn announce_ended(
    handle: &crate::torrent_state::ManagedTorrentHandle,
    done: impl Fn(&crate::LastAnnounce) -> bool,
) -> anyhow::Result<()> {
    handle
        .tracker_status()
        .context("a live run has a table")?
        .subscribe()
        .wait_for(|a| !a[0].in_flight && a[0].last.as_ref().is_some_and(&done))
        .await?;
    Ok(())
}

const ANSWER: &str = "d8:intervali1800e5:peers0:e";

// libtorrent keeps `m_complete_sent` across a pause and sets it only when a
// tracker answers `completed` (torrent.cpp:3604-3613, v2.0.15); a regular
// announce carries `completed` while `!m_complete_sent && is_seed()`
// (torrent.cpp:3323-3330). A `completed` the tracker refused before a pause
// goes after the resumed run's `started`.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_completed_refused_before_a_pause_goes_after_the_resumed_started()
-> anyhow::Result<()> {
    setup_test_logging();
    let out = TempDir::with_prefix("test_completed_refused_out")?;
    let c = run_to_completed("test_completed_refused", &out).await?;
    respond(c.completed, REFUSED).await?;
    announce_ended(&c.handle, |l| l.result.is_err()).await?;

    c.session.pause(&c.handle).await?;
    let (conn, query) = read_announce_query(&c.tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    respond(conn, ANSWER).await?;

    c.session.unpause(&c.handle).await?;
    let (conn, query) = read_announce_query(&c.tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "left"), Some("0"));
    respond(conn, ANSWER).await?;
    announce_ended(&c.handle, |l| l.result.is_ok()).await?;
    c.handle.force_reannounce(Duration::ZERO, None, true);
    let (conn, query) = read_announce_query(&c.tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    respond(conn, ANSWER).await?;
    Ok(())
}

// libtorrent `torrent::stop_announcing` walks the trackers through
// `announce_infohash::can_announce`, which passes over one whose announce
// still waits for its answer (announce_entry.cpp:123-134, torrent.cpp:3308,
// v2.0.15): a pause while `completed` is unanswered sends that tracker no
// `stopped`, and the `completed` it never answered goes after the resumed
// run's `started`.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_pause_while_completed_waits_sends_no_stopped_and_owes_completed()
-> anyhow::Result<()> {
    setup_test_logging();
    let out = TempDir::with_prefix("test_completed_unanswered_out")?;
    let c = run_to_completed("test_completed_unanswered", &out).await?;

    // The tracker never answers it.
    c.session.pause(&c.handle).await?;
    c.session.unpause(&c.handle).await?;
    let (conn, query) = read_announce_query(&c.tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    respond(conn, ANSWER).await?;
    drop(c.completed);
    announce_ended(&c.handle, |l| l.result.is_ok()).await?;
    c.handle.force_reannounce(Duration::ZERO, None, true);
    let (conn, query) = read_announce_query(&c.tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    respond(conn, ANSWER).await?;
    Ok(())
}

// Once a tracker answered `completed`, no later run sends another
// (libtorrent `m_complete_sent`, torrent.cpp:3604-3613, v2.0.15).
#[tokio::test(flavor = "multi_thread")]
async fn test_a_completed_answered_before_a_pause_is_not_sent_again() -> anyhow::Result<()> {
    setup_test_logging();
    let out = TempDir::with_prefix("test_completed_answered_out")?;
    let c = run_to_completed("test_completed_answered", &out).await?;
    respond(c.completed, ANSWER).await?;
    announce_ended(&c.handle, |l| l.result.is_ok()).await?;

    c.session.pause(&c.handle).await?;
    let (conn, query) = read_announce_query(&c.tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    respond(conn, ANSWER).await?;

    c.session.unpause(&c.handle).await?;
    let (conn, query) = read_announce_query(&c.tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    respond(conn, ANSWER).await?;
    announce_ended(&c.handle, |l| l.result.is_ok()).await?;
    c.handle.force_reannounce(Duration::ZERO, None, true);
    let (conn, query) = read_announce_query(&c.tracker).await?;
    assert_eq!(param(&query, "event"), None);
    respond(conn, ANSWER).await?;
    Ok(())
}

/// A torrent that became a seed while an announce to one of its two
/// trackers was out, neither yet told `completed`.
struct SeedWhileWaiting {
    t: TestTorrent,
    _seeder: std::sync::Arc<Session>,
    session: std::sync::Arc<Session>,
    handle: crate::torrent_state::ManagedTorrentHandle,
    /// The tracker that waits, its URL, and the announce it has not answered.
    tracker: TcpListener,
    url: url::Url,
    waiting: TcpStream,
    /// The other tracker, and its `completed`, not answered: hearing it is
    /// how a test knows the run took in that the torrent is a seed.
    other: TcpListener,
    completed: TcpStream,
}

async fn run_to_seed_while_waiting(name: &str, out: &TempDir) -> anyhow::Result<SeedWhileWaiting> {
    const PIECE_LENGTH: u32 = 1024;
    let t = TestTorrent::new(name, 10 * PIECE_LENGTH as usize, PIECE_LENGTH).await?;
    let (seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let other = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = |l: &TcpListener| -> anyhow::Result<String> {
        Ok(format!("http://{}/announce", l.local_addr()?))
    };
    let (tracker_url, other_url) = (url(&tracker)?, url(&other)?);
    let session = Session::new_with_opts(out.path().into(), held_answer_session_opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                tracker_tiers: Some(named(vec![vec![&tracker_url], vec![&other_url]])),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    for listener in [&tracker, &other] {
        let (conn, query) = read_announce_query(listener).await?;
        assert_eq!(param(&query, "event"), Some("started"));
        respond(conn, ANSWER).await?;
    }
    handle
        .tracker_status()
        .context("a live run has a table")?
        .subscribe()
        .wait_for(|rows| rows.iter().all(|row| !row.in_flight && row.last.is_some()))
        .await?;
    let tracker_url = url::Url::parse(&tracker_url)?;
    handle.force_reannounce(Duration::ZERO, Some(&tracker_url), true);
    let (waiting, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), None);

    handle
        .live()
        .context("not live")?
        .add_peer(seeder_addr, crate::type_aliases::PeerSourceFlag::Tracker);
    let (completed, query) = read_announce_query(&other).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    Ok(SeedWhileWaiting {
        t,
        _seeder: seeder,
        session,
        handle,
        tracker,
        url: tracker_url,
        waiting,
        other,
        completed,
    })
}

// Ruled by the operator, 2026-12-22: a tracker whose announce was out as the
// torrent became a seed hears `completed` straight after it answers. This
// departs from libtorrent 2.1.2, which leaves it an interval away
// (tracker_list.cpp:181, torrent.cpp:3892). The interval here is 1,800 s, and
// nothing forces the announce. It is sent once.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_tracker_answering_after_the_torrent_completed_hears_completed_at_once()
-> anyhow::Result<()> {
    setup_test_logging();
    let out = TempDir::with_prefix("test_completed_after_answer_out")?;
    let s = run_to_seed_while_waiting("test_completed_after_answer", &out).await?;
    respond(s.waiting, ANSWER).await?;
    let (conn, query) = read_announce_query(&s.tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    assert_eq!(param(&query, "left"), Some("0"));
    respond(conn, ANSWER).await?;
    respond(s.completed, ANSWER).await?;
    s.handle
        .tracker_status()
        .context("a live run has a table")?
        .subscribe()
        .wait_for(|rows| rows.iter().all(|row| !row.in_flight))
        .await?;

    // The next each tracker hears is the pause's `stopped`: no second
    // `completed` went before it.
    s.session.pause(&s.handle).await?;
    for listener in [&s.tracker, &s.other] {
        let (conn, query) = read_announce_query(listener).await?;
        assert_eq!(param(&query, "event"), Some("stopped"));
        respond(conn, ANSWER).await?;
    }
    Ok(())
}

// The announce that was out as the torrent became a seed is refused: the
// tracker is left to its backoff, and still owed the `completed`, which goes
// after the `started` of a run resumed from a pause and of one on the session
// a route move takes the torrent to.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_tracker_refusing_after_the_torrent_completed_is_left_to_its_backoff()
-> anyhow::Result<()> {
    setup_test_logging();
    let out = TempDir::with_prefix("test_completed_after_refusal_out")?;
    let s = run_to_seed_while_waiting("test_completed_after_refusal", &out).await?;
    let refused = std::time::SystemTime::now();
    respond(s.waiting, REFUSED).await?;
    respond(s.completed, REFUSED).await?;
    let status = s
        .handle
        .tracker_status()
        .context("a live run has a table")?;
    let mut rows = status.subscribe();
    let rows = rows
        .wait_for(|rows| {
            rows.iter()
                .all(|row| !row.in_flight && row.last.as_ref().is_some_and(|l| l.result.is_err()))
        })
        .await?
        .clone();
    // A refusal that names no interval holds the retry off for 1,800 s.
    for row in rows {
        assert_eq!(row.fails, 1);
        let next = row.next_announce.context("a failed tracker is retried")?;
        assert!(next > refused + Duration::from_secs(1000), "{next:?}");
    }

    s.session.pause(&s.handle).await?;
    for listener in [&s.tracker, &s.other] {
        let (conn, query) = read_announce_query(listener).await?;
        assert_eq!(param(&query, "event"), Some("stopped"));
        respond(conn, ANSWER).await?;
    }
    s.session.unpause(&s.handle).await?;
    let (conn, query) = read_announce_query(&s.tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    respond(conn, ANSWER).await?;
    announce_ended(&s.handle, |l| l.result.is_ok()).await?;
    s.handle
        .force_reannounce(Duration::ZERO, Some(&s.url), true);
    let (conn, query) = read_announce_query(&s.tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    respond(conn, REFUSED).await?;
    announce_ended(&s.handle, |l| l.result.is_err()).await?;

    let identity = s.handle.shared().identity();
    s.session
        .delete(crate::api::TorrentIdOrHash::Id(s.handle.id()), false)
        .await?;
    let (conn, query) = read_announce_query(&s.tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    respond(conn, ANSWER).await?;
    let session = Session::new_with_opts(s.t.dir.path().into(), tracker_session_opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(s.t.torrent.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(s.t.dir.path().to_str().context("utf-8 path")?.to_owned()),
                overwrite: true,
                trackers: Some(vec![s.url.to_string()]),
                identity: Some(identity),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    let (conn, query) = read_announce_query(&s.tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    respond(conn, ANSWER).await?;
    announce_ended(&handle, |l| l.result.is_ok()).await?;
    handle.force_reannounce(Duration::ZERO, None, true);
    let (conn, query) = read_announce_query(&s.tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    respond(conn, ANSWER).await?;
    Ok(())
}

// A torrent taken from one session and added to another under the same
// identity, as a category or route move does, still owes the `completed` no
// tracker accepted; one added under a new identity, as after a restart, is
// taken to have sent it (libtorrent `torrent::files_checked`,
// torrent.cpp:8807-8820, v2.0.15, with no `m_complete_sent` in resume data).
#[tokio::test(flavor = "multi_thread")]
async fn test_a_completed_owed_goes_with_the_torrent_to_another_session() -> anyhow::Result<()> {
    setup_test_logging();
    let out = TempDir::with_prefix("test_completed_moved_out")?;
    let c = run_to_completed("test_completed_moved", &out).await?;
    respond(c.completed, REFUSED).await?;
    announce_ended(&c.handle, |l| l.result.is_err()).await?;
    let identity = c.handle.shared().identity();
    c.session
        .delete(crate::api::TorrentIdOrHash::Id(c.handle.id()), false)
        .await?;
    let (conn, query) = read_announce_query(&c.tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    respond(conn, ANSWER).await?;

    let add = |identity: Option<crate::Identity>| -> anyhow::Result<AddTorrentOptions> {
        Ok(AddTorrentOptions {
            output_folder: Some(c.t.dir.path().to_str().context("utf-8 path")?.to_owned()),
            overwrite: true,
            trackers: Some(vec![c.url.clone()]),
            identity,
            ..Default::default()
        })
    };
    for (identity, owed) in [(Some(identity), true), (None, false)] {
        let session =
            Session::new_with_opts(c.t.dir.path().into(), tracker_session_opts()?).await?;
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(c.t.torrent.clone()),
                Some(add(identity)?),
            )
            .await?
            .into_handle()
            .context("expected a handle")?;
        let (conn, query) = read_announce_query(&c.tracker).await?;
        assert_eq!(param(&query, "event"), Some("started"));
        assert_eq!(param(&query, "left"), Some("0"));
        respond(conn, ANSWER).await?;
        announce_ended(&handle, |l| l.result.is_ok()).await?;
        handle.force_reannounce(Duration::ZERO, None, true);
        let (conn, query) = read_announce_query(&c.tracker).await?;
        assert_eq!(
            param(&query, "event"),
            owed.then_some("completed"),
            "owed: {owed}"
        );
        respond(conn, ANSWER).await?;
        announce_ended(&handle, |l| l.result.is_ok()).await?;
        session
            .delete(crate::api::TorrentIdOrHash::Id(handle.id()), false)
            .await?;
        let (conn, query) = read_announce_query(&c.tracker).await?;
        assert_eq!(param(&query, "event"), Some("stopped"));
        respond(conn, ANSWER).await?;
    }
    Ok(())
}

// libtorrent `torrent::start_announcing` clears `m_stat` and the failed and
// redundant bytes (torrent.cpp:10343-10353, v2.0.15): a resumed run's
// `started` reports nothing moved, and its later announces count from it.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_resumed_run_announces_from_its_own_start() -> anyhow::Result<()> {
    setup_test_logging();
    const PIECE_LENGTH: u32 = 1024;
    const FILE: usize = 4 * PIECE_LENGTH as usize;
    let dir = create_default_random_dir_with_torrents(2, FILE, Some("own_start"));
    let torrent = create_torrent(
        crate::SourceReads::AtOnce,
        dir.path(),
        CreateTorrentOptions {
            format: crate::TorrentFormat::V1,
            piece_length: Some(PIECE_LENGTH),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?
    .torrent_bytes();
    let t = TestTorrent {
        dir,
        torrent,
        content: Vec::new(),
    };
    let (_seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);

    let out = TempDir::with_prefix("test_own_start_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url]),
                file_priorities: Some(vec![FilePriority::Normal, FilePriority::Ignored]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    let file = FILE.to_string();

    // Run 1 fetches the first file and stops having reported it.
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "downloaded"), Some("0"));
    respond_bytes(conn, &answer_with_peer(seeder_addr)?).await?;
    handle.wait_until_completed().await?;
    session.pause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "downloaded"), Some(file.as_str()));
    respond(conn, ANSWER).await?;

    // Run 2 starts from nothing moved. The seeder its answer names is up
    // first, so the `started` is answered as soon as it is read.
    let (_second_seeder, second_addr) = t.seed().await?;
    session.unpause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "downloaded"), Some("0"));
    assert_eq!(param(&query, "uploaded"), Some("0"));
    assert_eq!(param(&query, "corrupt"), Some("0"));
    assert_eq!(param(&query, "left"), Some(file.as_str()));
    // The tracker's answer is taken in before the second file is wanted. The
    // first seeder is dialled again the moment it is, and a torrent that
    // becomes a seed while its `started` waits for an answer sends
    // `completed` at the interval that answer sets, as libtorrent does
    // (`announce_infohash::can_announce` holds an announce to
    // `next_announce`, seed or not).
    respond_bytes(conn, &answer_with_peer(second_addr)?).await?;
    announce_ended(&handle, |l| l.result.is_ok()).await?;
    handle.set_file_priorities(&[(1, FilePriority::Normal)])?;

    // Its second file is all it reports fetching.
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    assert_eq!(param(&query, "downloaded"), Some(file.as_str()));
    assert_eq!(param(&query, "left"), Some("0"));
    respond(conn, ANSWER).await?;
    announce_ended(&handle, |l| l.result.is_ok()).await?;
    session.pause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "downloaded"), Some(file.as_str()));
    respond(conn, ANSWER).await?;
    Ok(())
}

// A route move is not a start. The session the torrent leaves sends no
// `stopped`, and the session it joins goes on: a tracker that answered
// `started` hears a plain announce whose counters run on from the last run's
// start. Here run 1 fetched one file and a pause ended it; run 2 fetched the
// second. The announce after the move reports run 2's file, not both (the
// totals since the add) and not nothing (a new start).
#[tokio::test(flavor = "multi_thread")]
async fn test_a_moved_torrent_announces_on_from_where_it_stood() -> anyhow::Result<()> {
    setup_test_logging();
    const PIECE_LENGTH: u32 = 1024;
    const FILE: usize = 4 * PIECE_LENGTH as usize;
    let dir = create_default_random_dir_with_torrents(2, FILE, Some("moved_on"));
    let torrent = create_torrent(
        crate::SourceReads::AtOnce,
        dir.path(),
        CreateTorrentOptions {
            format: crate::TorrentFormat::V1,
            piece_length: Some(PIECE_LENGTH),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?
    .torrent_bytes();
    let t = TestTorrent {
        dir,
        torrent,
        content: Vec::new(),
    };
    let (_seeder, seeder_addr) = t.seed().await?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let out = TempDir::with_prefix("test_moved_on_out")?;
    let output_folder = out.path().to_str().context("utf-8 path")?.to_owned();
    let add = |identity: Option<crate::Identity>,
               totals: crate::TorrentTotals,
               file_priorities: Vec<FilePriority>| AddTorrentOptions {
        output_folder: Some(output_folder.clone()),
        overwrite: true,
        trackers: Some(vec![url.clone()]),
        file_priorities: Some(file_priorities),
        identity,
        totals,
        ..Default::default()
    };
    let file = FILE.to_string();

    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(add(
                None,
                Default::default(),
                vec![FilePriority::Normal, FilePriority::Ignored],
            )),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;

    // Run 1 fetches the first file; a pause ends it.
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    respond_bytes(conn, &answer_with_peer(seeder_addr)?).await?;
    handle.wait_until_completed().await?;
    session.pause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "downloaded"), Some(file.as_str()));
    respond(conn, ANSWER).await?;

    // Run 2 starts from nothing and fetches the second file. The seeder its
    // answer names is up first, so the `started` is answered as soon as it
    // is read.
    let (_second_seeder, second_addr) = t.seed().await?;
    session.unpause(&handle).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "downloaded"), Some("0"));
    respond_bytes(conn, &answer_with_peer(second_addr)?).await?;
    // The second file is wanted once `started` is answered: a run that
    // becomes a seed while its `started` is out owes `completed` at the
    // interval that answer sets, not at once.
    announce_ended(&handle, |l| l.result.is_ok()).await?;
    handle.set_file_priorities(&[(1, FilePriority::Normal)])?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("completed"));
    assert_eq!(param(&query, "downloaded"), Some(file.as_str()));
    respond(conn, ANSWER).await?;
    announce_ended(&handle, |l| l.result.is_ok()).await?;

    // The move: out of this session, its tracker task ended and whatever
    // `stopped` it would send sent or timed out, then into another.
    let identity = handle.shared().identity();
    let totals = handle.totals();
    assert_eq!(totals.downloaded_bytes, 2 * FILE as u64);
    handle.hand_over(identity.announcing.leaving());
    session
        .delete(crate::api::TorrentIdOrHash::Id(handle.id()), false)
        .await?;
    session.stopped_announces().wait_idle().await;

    let next = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let moved = next
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(add(
                Some(identity),
                totals,
                vec![FilePriority::Normal, FilePriority::Normal],
            )),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    // The tracker's interval goes on too, so what comes first is asked for.
    moved.force_reannounce(Duration::ZERO, None, true);
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), None);
    assert_eq!(param(&query, "downloaded"), Some(file.as_str()));
    assert_eq!(param(&query, "uploaded"), Some("0"));
    respond(conn, ANSWER).await?;
    announce_ended(&moved, |l| l.result.is_ok()).await?;

    // A pause in the new session is a stop as any is, counted on.
    next.pause(&moved).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("stopped"));
    assert_eq!(param(&query, "downloaded"), Some(file.as_str()));
    respond(conn, ANSWER).await?;

    // And the start after it counts from nothing again.
    next.unpause(&moved).await?;
    let (conn, query) = read_announce_query(&tracker).await?;
    assert_eq!(param(&query, "event"), Some("started"));
    assert_eq!(param(&query, "downloaded"), Some("0"));
    respond(conn, ANSWER).await?;
    Ok(())
}

/// The name of a tracker on both loopbacks.
const DUAL_STACK: &str = "dual.invalid";

/// One tracker URL, with a separate ephemeral listener for each family.
struct DualStackClients {
    v4: SocketAddr,
    v6: SocketAddr,
    kept: std::sync::Mutex<
        std::collections::HashMap<(SocketAddr, crate::core::net::ClientShape), reqwest::Client>,
    >,
}

impl crate::core::net::HttpClients for DualStackClients {
    fn i2p(&self) -> Option<std::sync::Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }

    fn client(
        &self,
        target: Option<crate::core::net::HttpTarget<'_>>,
        shape: &crate::core::net::ClientShape,
    ) -> anyhow::Result<reqwest::Client> {
        let target = target.context("the tracker must have a target")?;
        anyhow::ensure!(target.host == DUAL_STACK && target.port == self.v4.port());
        let addr = match target.addrs {
            [ip] if *ip == self.v4.ip() => self.v4,
            [ip] if *ip == self.v6.ip() => self.v6,
            _ => anyhow::bail!("expected exactly one tracker loopback address"),
        };
        let key = (addr, shape.clone());
        let mut kept = self.kept.lock().unwrap();
        if let Some(client) = kept.get(&key) {
            return Ok(client.clone());
        }
        let builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
        let client = weaver_tunnel::test_support::http_client::pinned_client_at(
            shape.apply(builder)?,
            target.host,
            target.port,
            addr,
        )?;
        kept.insert(key, client.clone());
        Ok(client)
    }

    fn egress(&self, to: SocketAddr) -> crate::core::net::Egress {
        crate::test_support::loopback_egress(to)
    }
}

/// Resolves [`DUAL_STACK`] to 127.0.0.1 and ::1, and no other name.
struct DualStack;

impl crate::core::net::Resolver for DualStack {
    fn resolve<'a>(
        &'a self,
        host: &'a str,
        port: u16,
    ) -> crate::core::net::BoxFuture<'a, std::io::Result<crate::core::net::Resolved>> {
        let found = (host == DUAL_STACK).then(|| {
            vec![
                SocketAddr::from((Ipv4Addr::LOCALHOST, port)),
                SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, port)),
            ]
        });
        Box::pin(async move {
            found
                .map(crate::core::net::Resolved::Addresses)
                .ok_or_else(|| std::io::ErrorKind::NotFound.into())
        })
    }
}

/// One family of a dual-stack tracker: every announce it hears is handed
/// on, in the order heard, before it is answered, so an announce whose
/// answer came is always listed. It refuses `started` when `refuse_started`,
/// and accepts everything else.
fn hear(
    listener: TcpListener,
    refuse_started: bool,
) -> (
    tokio::task::JoinHandle<anyhow::Result<()>>,
    tokio::sync::mpsc::UnboundedReceiver<String>,
) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let serve = tokio::spawn(async move {
        loop {
            let (conn, query) = next_announce(&listener).await?;
            let started = param(&query, "event") == Some("started");
            tx.send(query)?;
            let body = if started && refuse_started {
                REFUSED
            } else {
                ANSWER
            };
            // An announce dropped before its answer leaves the others theirs.
            let _ = respond(conn, body).await;
        }
    });
    (serve, rx)
}

/// The event of the next announce `heard` lists.
async fn next_event(
    heard: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
) -> anyhow::Result<Option<String>> {
    let query = heard.recv().await.context("the tracker stopped hearing")?;
    Ok(param(&query, "event").map(str::to_owned))
}

/// Whether `heard` lists no announce it has not handed on.
fn heard_nothing_more(heard: &mut tokio::sync::mpsc::UnboundedReceiver<String>) -> bool {
    matches!(
        heard.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    )
}

// A tracker hears each family's announces as a peer of its own, and
// libtorrent keeps `start_sent` per endpoint (torrent.cpp:3323-3331,
// 3605-3606, v2.0.15): a family whose `started` was refused is sent
// `started` again, and no `stopped` (torrent.cpp:3279-3282), while the
// family that accepted one goes on with plain announces and its `stopped`.
// A route move carries each family's state across.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_family_whose_started_was_refused_is_sent_started_again_and_no_stopped()
-> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_family_started", 2048, 1024).await?;
    let v6 = TcpListener::bind((std::net::Ipv6Addr::LOCALHOST, 0)).await?;
    let v4 = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let clients = std::sync::Arc::new(DualStackClients {
        v4: v4.local_addr()?,
        v6: v6.local_addr()?,
        kept: Default::default(),
    });
    let url = format!("http://{DUAL_STACK}:{}/announce", clients.v4.port());
    let (serve4, mut heard4) = hear(v4, false);
    let (serve6, mut heard6) = hear(v6, true);
    let opts = || -> anyhow::Result<SessionOptions> {
        Ok(SessionOptions {
            resolver: Some(std::sync::Arc::new(DualStack)),
            http_client: Some(clients.clone()),
            ..tracker_session_opts()?
        })
    };
    let out = TempDir::with_prefix("test_family_started_out")?;
    let output_folder = out.path().to_str().context("utf-8 path")?.to_owned();
    let add = |identity: Option<crate::Identity>, totals: crate::TorrentTotals| AddTorrentOptions {
        output_folder: Some(output_folder.clone()),
        overwrite: true,
        trackers: Some(vec![url.clone()]),
        identity,
        totals,
        ..Default::default()
    };

    let session = Session::new_with_opts(out.path().into(), opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(add(None, Default::default())),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;

    // Both families hear `started`; IPv4 accepts it, IPv6 refuses it.
    assert_eq!(next_event(&mut heard4).await?.as_deref(), Some("started"));
    assert_eq!(next_event(&mut heard6).await?.as_deref(), Some("started"));
    announce_ended(&handle, |l| l.result.is_ok()).await?;

    // The next announce is plain over IPv4 and `started` again over IPv6.
    handle.force_reannounce(Duration::ZERO, None, true);
    assert_eq!(next_event(&mut heard4).await?, None);
    assert_eq!(next_event(&mut heard6).await?.as_deref(), Some("started"));
    announce_ended(&handle, |l| l.result.is_ok()).await?;

    // The move sends neither family `stopped`.
    let identity = handle.shared().identity();
    let totals = handle.totals();
    handle.hand_over(identity.announcing.leaving());
    session
        .delete(crate::api::TorrentIdOrHash::Id(handle.id()), false)
        .await?;
    session.stopped_announces().wait_idle().await;
    assert!(heard_nothing_more(&mut heard4));
    assert!(heard_nothing_more(&mut heard6));

    // The session it joins goes on: plain over IPv4, `started` over IPv6.
    let next = Session::new_with_opts(out.path().into(), opts()?).await?;
    let moved = next
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(add(Some(identity), totals)),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    moved.force_reannounce(Duration::ZERO, None, true);
    assert_eq!(next_event(&mut heard4).await?, None);
    assert_eq!(next_event(&mut heard6).await?.as_deref(), Some("started"));
    announce_ended(&moved, |l| l.result.is_ok()).await?;

    // A pause sends `stopped` over IPv4 alone.
    next.pause(&moved).await?;
    assert_eq!(next_event(&mut heard4).await?.as_deref(), Some("stopped"));
    next.stopped_announces().wait_idle().await;
    assert!(heard_nothing_more(&mut heard6));
    serve4.abort();
    serve6.abort();
    Ok(())
}

/// A peer that serves `torrent`'s metadata over its first connection, as
/// [`serve_metadata`] does, then holds every connection after it as
/// [`hold_over`] does, until aborted. Returns its task, its address and
/// the receiver its delivered connections are told on.
async fn serve_metadata_then_hold(
    torrent: &[u8],
    pieces: usize,
) -> anyhow::Result<(
    tokio::task::JoinHandle<anyhow::Result<()>>,
    SocketAddr,
    tokio::sync::mpsc::UnboundedReceiver<SocketAddr>,
)> {
    let parsed = crate::core::torrent_metainfo::torrent_from_bytes(torrent)?;
    let info_hash = parsed.info_hashes.v1.context("a v1 torrent")?;
    let info = parsed.info.raw_bytes.as_ref().to_vec();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let (delivered_tx, delivered) = tokio::sync::mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        let (conn, _) = listener.accept().await?;
        serve_metadata_over(conn, info_hash, &info).await?;
        hold_over(listener, info_hash, pieces, delivered_tx).await
    });
    Ok((task, addr, delivered))
}

/// A peer of `info_hash` that holds every connection to it as
/// [`hold_over`] does, until aborted, telling `delivered`. Returns its task
/// and its address.
async fn holding_peer(
    info_hash: crate::core::hash_id::Id20,
    pieces: usize,
    delivered: tokio::sync::mpsc::UnboundedSender<SocketAddr>,
) -> anyhow::Result<(tokio::task::JoinHandle<anyhow::Result<()>>, SocketAddr)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    Ok((
        tokio::spawn(hold_over(listener, info_hash, pieces, delivered)),
        addr,
    ))
}

/// Answers the handshake of every connection to `listener`, says it has
/// every one of its `pieces`, and holds each open. Each connection whose
/// torrent said it is interested, which it does only once it took that
/// bitfield as the connection's first message, is told on `delivered` by
/// the listener's address.
async fn hold_over(
    listener: TcpListener,
    info_hash: crate::core::hash_id::Id20,
    pieces: usize,
    delivered: tokio::sync::mpsc::UnboundedSender<SocketAddr>,
) -> anyhow::Result<()> {
    use crate::buffers::ByteBuf;
    use crate::peer_protocol::{Message, extended::PeerExtendedMessageIds};
    let addr = listener.local_addr()?;
    let mut have = vec![0u8; pieces.div_ceil(8)];
    for piece in 0..pieces {
        have[piece / 8] |= 0x80 >> (piece % 8);
    }
    let mut out = vec![0u8; 1024];
    let len = Message::Bitfield(ByteBuf(&have)).serialize(&mut out, &PeerExtendedMessageIds::my)?;
    let bitfield = out[..len].to_vec();
    // A peer id of its own, so peers held side by side are not taken for
    // one.
    let mut peer_id = [0x55; 20];
    peer_id[18..].copy_from_slice(&addr.port().to_be_bytes());
    let mut handshake =
        crate::peer_protocol::Handshake::new(info_hash, crate::core::hash_id::Id20::new(peer_id));
    handshake.reserved = 0;
    let len = handshake.serialize_unchecked_len(&mut out);
    let handshake = out[..len].to_vec();
    let mut held = Vec::new();
    loop {
        let Some(mut conn) = next_handshake(&listener).await? else {
            continue;
        };
        if conn.write_all(&handshake).await.is_err() || conn.write_all(&bitfield).await.is_err() {
            continue;
        }
        if interested(&mut conn).await {
            let _ = delivered.send(addr);
            held.push(conn);
        }
    }
}

/// Reads `conn` until the other side says it is interested; false if the
/// connection ends first.
async fn interested(conn: &mut TcpStream) -> bool {
    use crate::peer_protocol::Message;
    loop {
        let Ok(frame) = conn.read_u32().await else {
            return false;
        };
        let mut message = frame.to_be_bytes().to_vec();
        message.resize(4 + frame as usize, 0);
        if conn.read_exact(&mut message[4..]).await.is_err() {
            return false;
        }
        if let Ok((Message::Interested, _)) = Message::deserialize(&message, &[], None) {
            return true;
        }
    }
}

/// The next announce to `tracker` made under `identity`'s tracker key that
/// is no `stopped` one, unanswered; each other one before it is refused.
/// An announce of an earlier fetch or run, under the session's own
/// identity, may wait unread on the tracker: a retry its refused announce
/// was owed falls due while the test goes on. Its client may have let it
/// go, so its refusal may find nobody to read it.
async fn next_running_announce(
    tracker: &TcpListener,
    identity: &crate::Identity,
) -> anyhow::Result<TcpStream> {
    let key = identity.tracker_key;
    let ours = [format!("{key}"), format!("{key:08X}")];
    loop {
        let (conn, query) = read_announce_query(tracker).await?;
        let running = param(&query, "event") != Some("stopped");
        if running && param(&query, "key").is_some_and(|key| ours.iter().any(|ours| ours == key)) {
            return Ok(conn);
        }
        let _ = respond(conn, REFUSED).await;
    }
}

// A private magnet whose tracker failed found its metadata on a peer the
// DHT named, and keeps that peer while no tracker has answered: a save
// marks it as found on the DHT. Restarted from that save, the torrent
// keeps it while its tracker still does not answer, and saves it again
// marked; once the tracker answers, it leaves, as it would have without
// the restart, and the peer the tracker named stays.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_restarted_private_magnet_keeps_its_dht_peer_until_its_tracker_answers()
-> anyhow::Result<()> {
    use crate::type_aliases::PeerSourceFlag::{Dht, Tracker};
    setup_test_logging();
    let scene = MagnetScene::new("test_private_restart_dht_peer", true).await?;
    let (serving, dht_peer, mut delivered) = serve_metadata_then_hold(&scene.t.torrent, 4).await?;
    let tracker_peer_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let tracker_peer = tracker_peer_listener.local_addr()?;

    let handle = scene.add_found_on_the_dht(&[dht_peer]).await?;
    assert!(handle.is_private());
    // The fetch asked the DHT after its tracker failed; the run, private,
    // is handed its trackers alone as it goes live.
    let live = live_run(&handle).await;
    assert_eq!(
        looked(&scene.session, scene.info_hash),
        [Tracker, Dht, Tracker]
    );
    // The run's connection to the DHT's peer delivered a message.
    delivered.recv().await.context("the DHT's peer stopped")?;
    assert!(!tracker_answered(&handle));
    assert!(listed(&live, dht_peer));
    let saved = handle.resume_peers().context("no saved peers")?;
    assert!(saved.peers.contains(&dht_peer));
    assert_eq!(saved.found, [dht_peer]);

    // Restarted from the save, under the identity a new process draws.
    scene
        .session
        .delete(crate::api::TorrentIdOrHash::Id(handle.id()), false)
        .await?;
    let identity = scene.session.identity().same_client();
    let restarted = scene
        .session
        .add_torrent(
            AddTorrent::from_bytes(scene.t.torrent.clone()),
            Some(AddTorrentOptions {
                identity: Some(identity.clone()),
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                tracker_tiers: Some(named(vec![vec![scene.url.clone()]])),
                initial_peers: Some(saved.peers.clone()),
                found_peers: saved.found.clone(),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    let live = live_run(&restarted).await;

    // Its tracker refuses, and its new connection to the DHT's peer
    // delivers a message: the peer stays, and a save holds it marked.
    respond(
        next_running_announce(&scene.tracker, &identity).await?,
        REFUSED,
    )
    .await?;
    table_until(&restarted, |rows| rows.iter().any(|row| row.fails > 0)).await?;
    delivered.recv().await.context("the DHT's peer stopped")?;
    assert!(!tracker_answered(&restarted));
    assert!(listed(&live, dht_peer));
    let saved = restarted.resume_peers().context("no saved peers")?;
    assert!(saved.peers.contains(&dht_peer));
    assert_eq!(saved.found, [dht_peer]);

    // Its tracker answers, naming another peer: the DHT's leaves, counted
    // as it goes, and the tracker's joins and stays.
    let dropped = untracked_dropped(&live);
    restarted.force_reannounce(Duration::ZERO, None, true);
    respond_bytes(
        next_running_announce(&scene.tracker, &identity).await?,
        &answer_with_peer(tracker_peer)?,
    )
    .await?;
    untracked_dropped_past(|| untracked_dropped(&live), dropped).await;
    assert_eq!(untracked_dropped(&live), dropped + 1);
    let _dialed = tracker_peer_listener.accept().await?;
    assert!(!listed(&live, dht_peer));
    assert!(listed(&live, tracker_peer));
    assert!(
        !restarted
            .resume_peers()
            .context("no saved peers")?
            .peers
            .contains(&dht_peer)
    );
    serving.abort();
    scene.session.cancellation_token().cancel();
    Ok(())
}

/// A TLS server identity for `127.0.0.1`, and the CA a client trusts it
/// under.
fn loopback_tls() -> anyhow::Result<(tokio_rustls::TlsAcceptor, reqwest::Certificate)> {
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer,
        KeyPair, KeyUsagePurpose,
    };
    use tokio_rustls::rustls;
    const DAY: Duration = Duration::from_secs(24 * 60 * 60);
    let now = rcgen::date_time_ymd(1970, 1, 1)
        + std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
    let mut ca = CertificateParams::new(Vec::<String>::new())?;
    ca.distinguished_name
        .push(DnType::CommonName, "wss test ca");
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    (ca.not_before, ca.not_after) = (now - DAY, now + 30 * DAY);
    let ca_key = KeyPair::generate()?;
    let ca_cert = ca.self_signed(&ca_key)?;
    let issuer = Issuer::new(ca, ca_key);
    let mut leaf = CertificateParams::new(vec!["127.0.0.1".to_owned()])?;
    leaf.distinguished_name
        .push(DnType::CommonName, "wss test tracker");
    leaf.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    leaf.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    (leaf.not_before, leaf.not_after) = (now - DAY, now + 30 * DAY);
    let leaf_key = KeyPair::generate()?;
    let leaf_cert = leaf.signed_by(&leaf_key, &issuer)?;
    let config = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()?
    .with_no_client_auth()
    .with_single_cert(
        vec![leaf_cert.der().clone()],
        rustls_pki_types::PrivatePkcs8KeyDer::from(leaf_key.serialize_der()).into(),
    )?;
    Ok((
        tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config)),
        reqwest::Certificate::from_der(ca_cert.der())?,
    ))
}

/// The next WebSocket connection to `listener`, over TLS under `acceptor`,
/// upgraded.
async fn accept_wss(
    listener: &TcpListener,
    acceptor: &tokio_rustls::TlsAcceptor,
) -> anyhow::Result<tokio_tungstenite::WebSocketStream<tokio_rustls::server::TlsStream<TcpStream>>>
{
    use aws_lc_rs::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
    use base64::{Engine, engine::general_purpose::STANDARD};
    let (conn, _) = listener.accept().await?;
    let mut tls = acceptor.accept(conn).await?;
    let mut request = Vec::new();
    let mut chunk = [0u8; 1024];
    while !request.array_windows::<4>().any(|w| w == b"\r\n\r\n") {
        let n = tls.read(&mut chunk).await?;
        anyhow::ensure!(n > 0, "closed before the upgrade request was read");
        request.extend_from_slice(&chunk[..n]);
    }
    let request = String::from_utf8(request)?;
    let nonce = request
        .lines()
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.eq_ignore_ascii_case("sec-websocket-key"))
        .context("no WebSocket key")?
        .1
        .trim();
    let accept = STANDARD.encode(digest(
        &SHA1_FOR_LEGACY_USE_ONLY,
        format!("{nonce}258EAFA5-E914-47DA-95CA-C5AB0DC85B11").as_bytes(),
    ));
    tls.write_all(
        format!(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        )
        .as_bytes(),
    )
    .await?;
    Ok(tokio_tungstenite::WebSocketStream::from_raw_socket(
        tls,
        tokio_tungstenite::tungstenite::protocol::Role::Server,
        None,
    )
    .await)
}

// A private torrent restarted from a save that held a peer only the DHT
// named, whose one tracker is a WebSocket tracker over TLS: the peer is
// owed, so it stays on the list and is dialled while the tracker has not
// answered, and leaves once the tracker accepts an announce.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_restarted_private_torrent_keeps_its_dht_peer_until_its_wss_tracker_answers()
-> anyhow::Result<()> {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    setup_test_logging();
    let (acceptor, ca) = loopback_tls()?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("wss://{}/announce", tracker.local_addr()?);
    let dht_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let dht_peer = dht_listener.local_addr()?;
    let mut t = TestTorrent::new("test_private_restart_wss", 4096, 1024).await?;
    t.torrent = made_private(&t.torrent)?;
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_private_restart_wss_out")?;
    let session = Session::new_with_opts(
        out.path().into(),
        SessionOptions {
            webrtc: true,
            stun_server: String::new(),
            http_client: Some(std::sync::Arc::new(crate::test_support::Loopback::with(
                move || {
                    reqwest::Client::builder()
                        .no_proxy()
                        .tls_certs_only([ca.clone()])
                },
            ))),
            ..discovery_session_opts(&node)?
        },
    )
    .await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                tracker_tiers: Some(named(vec![vec![url]])),
                initial_peers: Some(vec![dht_peer]),
                found_peers: vec![dht_peer],
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    assert!(handle.is_private());
    let live = live_run(&handle).await;

    // The tracker has the started announce and has not answered: the
    // DHT's peer is dialled and stays.
    let mut socket = accept_wss(&tracker, &acceptor).await?;
    let start: weaver_json::Value =
        weaver_json::from_str(socket.next().await.context("no announce")??.to_text()?)?;
    assert_eq!(start["event"], "started");
    // The DHT's peer answers the handshake, so its connection is live, not
    // waiting out the handshake bound.
    let (mut dialled, _) = dht_listener.accept().await?;
    let mut theirs = [0u8; 68];
    dialled.read_exact(&mut theirs).await?;
    let info_hash = crate::core::torrent_metainfo::torrent_from_bytes(&t.torrent)?
        .info_hashes
        .v1
        .context("a v1 torrent")?;
    answer_handshake(&mut dialled, info_hash).await?;
    assert!(!tracker_answered(&handle));
    assert!(listed(&live, dht_peer));
    assert_eq!(
        handle.resume_peers().context("no saved peers")?.found,
        [dht_peer]
    );

    // The tracker accepts the announce: the DHT's peer leaves, counted as
    // it goes.
    let dropped = untracked_dropped(&live);
    let reply = weaver_json::json!({
        "action": "announce", "info_hash": start["info_hash"], "interval": 1800
    });
    socket.send(Message::Text(reply.to_string().into())).await?;
    table_until(&handle, crate::session::a_tracker_answered).await?;
    untracked_dropped_past(|| untracked_dropped(&live), dropped).await;
    while listed(&live, dht_peer) {
        tokio::task::yield_now().await;
    }
    // Its connection closes: the peer reads to the end of the stream.
    let mut rest = Vec::new();
    let _ = dialled.read_to_end(&mut rest).await;
    assert!(
        !handle
            .resume_peers()
            .context("no saved peers")?
            .peers
            .contains(&dht_peer)
    );
    session.cancellation_token().cancel();
    Ok(())
}

/// A WebSocket tracker on `listener`, on every connection it takes, that
/// hands on each announce it hears, in the order each socket carries them,
/// and accepts each one.
fn noting_ws_tracker(
    listener: TcpListener,
) -> tokio::sync::mpsc::UnboundedReceiver<weaver_json::Value> {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let mut socket = crate::tracker::ws_handshake(&listener).await;
            let tx = tx.clone();
            tokio::spawn(async move {
                while let Some(Ok(packet)) = socket.next().await {
                    let Ok(text) = packet.to_text() else { continue };
                    let Ok(announce) = weaver_json::from_str::<weaver_json::Value>(text) else {
                        continue;
                    };
                    let reply = weaver_json::json!({
                        "action": "announce", "info_hash": announce["info_hash"],
                        "interval": 1800
                    });
                    if tx.send(announce).is_err() {
                        return;
                    }
                    let _ = socket.send(Message::Text(reply.to_string().into())).await;
                }
            });
        }
    });
    rx
}

/// The next announce a [`noting_ws_tracker`] heard.
async fn next_ws(
    heard: &mut tokio::sync::mpsc::UnboundedReceiver<weaver_json::Value>,
) -> anyhow::Result<weaver_json::Value> {
    heard.recv().await.context("the WebSocket tracker stopped")
}

/// A session that speaks to WebSocket trackers: WebRTC on, no STUN, and a
/// UDP socket for it from the DHT, which asks only `node`.
fn ws_session_opts<S: crate::network::DatagramSocket + ?Sized>(
    node: &std::sync::Arc<S>,
) -> anyhow::Result<SessionOptions> {
    Ok(SessionOptions {
        webrtc: true,
        stun_server: String::new(),
        ..discovery_session_opts(node)?
    })
}

// On a WebSocket tracker, as on any other, a run's counters start at zero:
// the `started` after a pause and resume reports nothing uploaded or
// downloaded, after the `stopped` before it reported the run's bytes.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_websocket_trackers_started_after_a_pause_reports_zero() -> anyhow::Result<()> {
    setup_test_logging();
    const SIZE: usize = 4096;
    let t = TestTorrent::new("test_ws_started_after_pause", SIZE, 1024).await?;
    let (_seeder, seeder_addr) = t.seed().await?;
    let http = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let http_url = format!("http://{}/announce", http.local_addr()?);
    let _http_heard = noting_tracker(http, answer_with_peer(seeder_addr)?);
    let ws = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let ws_url = format!("ws://{}/announce", ws.local_addr()?);
    let mut heard = noting_ws_tracker(ws);
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_ws_started_after_pause_out")?;
    let session = Session::new_with_opts(out.path().into(), ws_session_opts(&node)?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                tracker_tiers: Some(named(vec![vec![http_url], vec![ws_url]])),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;

    let started = next_ws(&mut heard).await?;
    assert_eq!(started["event"], "started");
    handle.wait_until_completed().await?;
    // Both trackers took `started`, so both are owed `stopped`.
    table_until(&handle, |rows| {
        rows.iter()
            .all(|r| !r.in_flight && r.last.as_ref().is_some_and(|l| l.result.is_ok()))
    })
    .await?;

    // The `stopped` reports the run's bytes, after any `completed`.
    session.pause(&handle).await?;
    let stopped = loop {
        let announce = next_ws(&mut heard).await?;
        if announce["event"] == "stopped" {
            break announce;
        }
        assert_eq!(announce["event"], "completed");
    };
    assert_eq!(stopped["downloaded"], SIZE);
    session.unpause(&handle).await?;
    let again = next_ws(&mut heard).await?;
    assert_eq!(again["event"], "started");
    assert_eq!(
        (&again["uploaded"], &again["downloaded"]),
        (&0.into(), &0.into())
    );
    assert_eq!(again["left"], 0);
    session.cancellation_token().cancel();
    Ok(())
}

// A torrent added complete is a seed from its first run: its WebSocket
// tracker hears `started` and then `stopped`, and never `completed`.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_torrent_added_as_a_seed_never_completes_on_a_websocket_tracker()
-> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_ws_added_as_seed", 4096, 1024).await?;
    let ws = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let ws_url = format!("ws://{}/announce", ws.local_addr()?);
    let mut heard = noting_ws_tracker(ws);
    let node = crate::test_support::loopback_kernel_udp();
    let session = Session::new_with_opts(t.dir.path().into(), ws_session_opts(&node)?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(t.dir.path().to_str().context("utf-8 path")?.to_owned()),
                overwrite: true,
                tracker_tiers: Some(named(vec![vec![ws_url]])),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;

    let started = next_ws(&mut heard).await?;
    assert_eq!(started["event"], "started");
    assert_eq!(started["left"], 0);
    // The tracker took `started`, so it is owed `stopped`.
    announce_ended(&handle, |l| l.result.is_ok()).await?;
    session.pause(&handle).await?;
    let stopped = next_ws(&mut heard).await?;
    assert_eq!(stopped["event"], "stopped");
    assert_eq!(stopped["left"], 0);
    session.cancellation_token().cancel();
    Ok(())
}

// A session-level WebSocket tracker is not a private torrent's: the
// private torrent announces only to its own tracker, while a public torrent
// on the same session announces to the session's WebSocket tracker.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_private_torrent_never_announces_to_a_session_websocket_tracker()
-> anyhow::Result<()> {
    setup_test_logging();
    let mut private = TestTorrent::new("test_ws_session_private", 4096, 1024).await?;
    private.torrent = made_private(&private.torrent)?;
    let public = TestTorrent::new("test_ws_session_public", 4096, 1024).await?;
    let http = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let http_url = format!("http://{}/announce", http.local_addr()?);
    let mut http_heard = noting_tracker(http, ANSWER.as_bytes().to_vec());
    let ws = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let ws_url = url::Url::parse(&format!("ws://{}/announce", ws.local_addr()?))?;
    let mut heard = noting_ws_tracker(ws);
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_ws_session_private_out")?;
    let session = Session::new_with_opts(
        out.path().into(),
        SessionOptions {
            trackers: [ws_url.clone()].into(),
            ..ws_session_opts(&node)?
        },
    )
    .await?;
    let add = |torrent: &TestTorrent, tracker_tiers: Option<Vec<Vec<crate::tracker::Tracker>>>| {
        session.add_torrent(
            AddTorrent::from_bytes(torrent.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                tracker_tiers,
                ..Default::default()
            }),
        )
    };
    let private_handle = add(&private, Some(named(vec![vec![http_url]])))
        .await?
        .into_handle()
        .context("expected a handle")?;
    assert!(private_handle.is_private());
    // The private torrent's run announces to its own tracker, and lists no
    // other.
    let query = http_heard.recv().await.context("the tracker stopped")?;
    assert_eq!(param(&query, "event"), Some("started"));
    announce_ended(&private_handle, |l| l.result.is_ok()).await?;
    let rows = private_handle.tracker_announces();
    assert!(rows.iter().all(|row| !row.is_websocket()), "{rows:?}");

    // The public torrent announces to the session's WebSocket tracker.
    let public_handle = add(&public, None)
        .await?
        .into_handle()
        .context("expected a handle")?;
    let started = next_ws(&mut heard).await?;
    assert_eq!(started["event"], "started");
    let public_hash = started["info_hash"].clone();
    announce_ended(&public_handle, |l| l.result.is_ok()).await?;

    // Everything the WebSocket tracker heard, up to the public torrent's
    // `stopped`, was the public torrent's.
    session.pause(&public_handle).await?;
    loop {
        let announce = next_ws(&mut heard).await?;
        assert_eq!(announce["info_hash"], public_hash);
        if announce["event"] == "stopped" {
            break;
        }
    }
    session.pause(&private_handle).await?;
    session.stop().await;
    session.stopped_announces().wait_idle().await;
    assert!(heard.try_recv().is_err());
    Ok(())
}

/// `t`, complete in memory, added running to `session` under peer id
/// `byte`s, announcing to the WebSocket tracker on `listener`. Returns the
/// handle and the socket its accepted `started` came on.
async fn ws_seed_started(
    session: &std::sync::Arc<Session>,
    t: &TestTorrent,
    listener: &TcpListener,
    byte: u8,
) -> anyhow::Result<(
    crate::torrent_state::ManagedTorrentHandle,
    tokio_tungstenite::WebSocketStream<TcpStream>,
)> {
    use futures::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    let url = format!("ws://{}/announce", listener.local_addr()?);
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(
                    MemoryStorageFactory::holding(vec![t.content.clone()]).clone_box(),
                ),
                tracker_tiers: Some(named(vec![vec![url]])),
                identity: Some(fixed_identity(byte)),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    let mut socket = crate::tracker::ws_handshake(listener).await;
    let started = crate::tracker::ws_message(&mut socket).await;
    anyhow::ensure!(started["event"] == "started", "{started}");
    let reply = weaver_json::json!({
        "action": "announce", "info_hash": started["info_hash"], "interval": 1800
    });
    socket.send(Message::Text(reply.to_string().into())).await?;
    announce_ended(&handle, |l| l.result.is_ok()).await?;
    Ok((handle, socket))
}

/// The tracker closes `socket`, and the socket that held `handle`'s
/// registration on `url` has ended, its rows rescheduled.
async fn ws_socket_lost(
    handle: &crate::torrent_state::ManagedTorrentHandle,
    url: &str,
    mut socket: tokio_tungstenite::WebSocketStream<TcpStream>,
) -> anyhow::Result<()> {
    use futures::StreamExt;
    let closed = handle
        .tracker_status()
        .context("no trackers")?
        .ws_socket_closed(handle.info_hash(), &url.parse()?)
        .context("no WebSocket holds the registration")?;
    socket.close(None).await?;
    while socket.next().await.is_some() {}
    closed.cancelled().await;
    Ok(())
}

/// Whether a connection is waiting on `listener`.
fn dialled(listener: &TcpListener) -> bool {
    futures::FutureExt::now_or_never(listener.accept()).is_some()
}

// A WebSocket tracker drops a registration with its socket. A torrent
// paused after its tracker closed the socket that took its `started` owes
// it no `stopped`: nothing is dialled and nothing sent, and the resumed run
// sends `started` on a new socket.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_stop_after_the_websocket_closed_dials_nothing() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_ws_stop_after_close", 4096, 1024).await?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_ws_stop_after_close_out")?;
    let session = Session::new_with_opts(out.path().into(), ws_session_opts(&node)?).await?;
    let (handle, socket) = ws_seed_started(&session, &t, &listener, b'w').await?;
    ws_socket_lost(
        &handle,
        &format!("ws://{}/announce", listener.local_addr()?),
        socket,
    )
    .await?;

    session.pause(&handle).await?;
    session.stopped_announces().wait_idle().await;
    assert!(!dialled(&listener), "the stop dialled the tracker");
    assert_eq!(session.stopped_announces().outstanding(), 0);

    session.unpause(&handle).await?;
    let mut socket = crate::tracker::ws_handshake(&listener).await;
    let started = crate::tracker::ws_message(&mut socket).await;
    assert_eq!(started["event"], "started");
    session.cancellation_token().cancel();
    Ok(())
}

// The same torrent removed and added again, after its tracker closed the
// socket that took its `started`: the removal owes no `stopped`, so the new
// torrent's `started` is not held, and is the first thing the tracker hears.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_readd_after_the_websocket_closed_is_not_held() -> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_ws_readd_after_close", 4096, 1024).await?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_ws_readd_after_close_out")?;
    let session = Session::new_with_opts(out.path().into(), ws_session_opts(&node)?).await?;
    let (handle, socket) = ws_seed_started(&session, &t, &listener, b'x').await?;
    ws_socket_lost(
        &handle,
        &format!("ws://{}/announce", listener.local_addr()?),
        socket,
    )
    .await?;

    session
        .delete(crate::api::TorrentIdOrHash::Id(handle.id()), false)
        .await?;
    let (_again, _socket) = ws_seed_started(&session, &t, &listener, b'x').await?;
    session.cancellation_token().cancel();
    Ok(())
}

// A private magnet's fetch, whose tracker refused, found its metadata on a
// peer the DHT named: the peers its metadata hook is given to save hold
// that peer marked as found elsewhere. A run added from what was saved, as
// after a restart before the torrent was built, dials that peer,
// and keeps it while no tracker answers; once one answers, it leaves, and
// the peer the tracker named stays.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_private_fetchs_dht_peer_is_saved_found_and_leaves_its_run_once_a_tracker_answers()
-> anyhow::Result<()> {
    setup_test_logging();
    let scene = MagnetScene::new("test_private_fetch_saved_dht_peer", true).await?;
    let (serving, dht_peer, mut delivered) = serve_metadata_then_hold(&scene.t.torrent, 4).await?;
    let tracker_peer_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let tracker_peer = tracker_peer_listener.local_addr()?;

    let (hook, learned, answer) = crate::test_support::gated_hook();
    let (fetch, mut view) = start_fetch_with(
        &scene.session,
        magnet_of(&scene.t.torrent)?,
        vec![vec![scene.url.clone()]],
        false,
        Some(hook),
    )
    .await?;
    let (conn, _) = read_announce_query(&scene.tracker).await?;
    respond(conn, REFUSED).await?;
    view.phase
        .wait_for(|phase| *phase == crate::FetchPhase::Discovery)
        .await?;
    dht_names(&scene.node, scene.info_hash, &[dht_peer]).await?;
    let learned = learned.await?;
    assert_eq!(learned.peers.peers, [dht_peer]);
    assert_eq!(learned.peers.found, [dht_peer]);
    let saved = learned.peers.clone();
    // Not built: the fetch's connection closes.
    drop(answer);
    assert!(fetch.await?.is_err());

    // Added under the identity a new process draws.
    let identity = scene.session.identity().same_client();
    let handle = scene
        .session
        .add_torrent(
            AddTorrent::from_bytes(scene.t.torrent.clone()),
            Some(AddTorrentOptions {
                identity: Some(identity.clone()),
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                tracker_tiers: Some(named(vec![vec![scene.url.clone()]])),
                initial_peers: Some(saved.peers.clone()),
                found_peers: saved.found.clone(),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    assert!(handle.is_private());
    let live = live_run(&handle).await;

    // Its tracker refuses, and its connection to the DHT's peer delivers a
    // message: the peer stays.
    respond(
        next_running_announce(&scene.tracker, &identity).await?,
        REFUSED,
    )
    .await?;
    table_until(&handle, |rows| rows.iter().any(|row| row.fails > 0)).await?;
    delivered.recv().await.context("the DHT's peer stopped")?;
    assert!(!tracker_answered(&handle));
    assert!(listed(&live, dht_peer));

    // Its tracker answers, naming another peer: the DHT's leaves, and the
    // tracker's joins and stays.
    let dropped = untracked_dropped(&live);
    handle.force_reannounce(Duration::ZERO, None, true);
    respond_bytes(
        next_running_announce(&scene.tracker, &identity).await?,
        &answer_with_peer(tracker_peer)?,
    )
    .await?;
    untracked_dropped_past(|| untracked_dropped(&live), dropped).await;
    assert_eq!(untracked_dropped(&live), dropped + 1);
    let _dialed = tracker_peer_listener.accept().await?;
    assert!(!listed(&live, dht_peer));
    assert!(listed(&live, tracker_peer));
    let saved = handle.resume_peers().context("no saved peers")?;
    assert!(!saved.peers.contains(&dht_peer));
    assert!(saved.found.is_empty());
    serving.abort();
    scene.session.cancellation_token().cancel();
    Ok(())
}

/// A peer of `info_hash` that, on every connection to it, says it speaks
/// peer exchange, names `names` in a PEX message, says it has every one of
/// its `pieces` and holds the connection open. Each extended handshake the
/// torrent sends it is told on `advertised`, as whether it names ut_pex;
/// each connection whose torrent said it is interested is told on
/// `delivered` by the listener's address. Returns its task and its
/// address.
async fn pex_peer(
    info_hash: crate::core::hash_id::Id20,
    pieces: usize,
    names: SocketAddr,
    delivered: tokio::sync::mpsc::UnboundedSender<SocketAddr>,
    advertised: tokio::sync::mpsc::UnboundedSender<bool>,
) -> anyhow::Result<(tokio::task::JoinHandle<anyhow::Result<()>>, SocketAddr)> {
    use crate::buffers::ByteBuf;
    use crate::peer_protocol::Message;
    use crate::peer_protocol::extended::{
        ExtendedMessage, PeerExtendedMessageIds,
        handshake::ExtendedHandshake,
        ut_pex::{PexPeerInfo, UtPex},
    };
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let mut have = vec![0u8; pieces.div_ceil(8)];
    for piece in 0..pieces {
        have[piece / 8] |= 0x80 >> (piece % 8);
    }
    let mut out = vec![0u8; 1024];
    let mut hello = Vec::new();
    // The handshake, extended messaging alone.
    let mut handshake = crate::peer_protocol::Handshake::new(
        info_hash,
        crate::core::hash_id::Id20::new([0x66; 20]),
    );
    handshake.reserved = 1 << 20;
    let len = handshake.serialize_unchecked_len(&mut out);
    hello.extend_from_slice(&out[..len]);
    // Its extended handshake: it speaks ut_pex.
    let mut ours = ExtendedHandshake::new();
    ours.m = PeerExtendedMessageIds {
        ut_pex: Some(1),
        ..Default::default()
    };
    let len = Message::Extended(ExtendedMessage::Handshake(ours))
        .serialize(&mut out, &PeerExtendedMessageIds::my)?;
    hello.extend_from_slice(&out[..len]);
    let len = Message::Bitfield(ByteBuf(&have)).serialize(&mut out, &PeerExtendedMessageIds::my)?;
    hello.extend_from_slice(&out[..len]);
    // Its PEX message, under the id the torrent gives ut_pex.
    let named = UtPex::from_peers(
        std::iter::once(PexPeerInfo {
            flags: 0,
            addr: names,
        }),
        std::iter::empty(),
    );
    let len = Message::Extended(ExtendedMessage::UtPex(named.as_borrowed()))
        .serialize(&mut out, &PeerExtendedMessageIds::my)?;
    hello.extend_from_slice(&out[..len]);
    let task = tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            let Some(mut conn) = next_handshake(&listener).await? else {
                continue;
            };
            if conn.write_all(&hello).await.is_err() {
                continue;
            }
            // The torrent's extended handshake, then its interest.
            let mut told = false;
            while let Ok(frame) = conn.read_u32().await {
                let mut message = frame.to_be_bytes().to_vec();
                message.resize(4 + frame as usize, 0);
                if conn.read_exact(&mut message[4..]).await.is_err() {
                    break;
                }
                match Message::deserialize(&message, &[], None) {
                    Ok((Message::Extended(ExtendedMessage::Handshake(theirs)), _)) if !told => {
                        told = true;
                        let _ = advertised.send(theirs.m.ut_pex.is_some());
                    }
                    Ok((Message::Interested, _)) => {
                        let _ = delivered.send(addr);
                        held.push(conn);
                        break;
                    }
                    _ => {}
                }
            }
        }
    });
    Ok((task, addr))
}

/// The next `count` peers `delivered` names, sorted.
async fn next_delivered(
    delivered: &mut tokio::sync::mpsc::UnboundedReceiver<SocketAddr>,
    count: usize,
) -> anyhow::Result<Vec<SocketAddr>> {
    let mut reached = Vec::with_capacity(count);
    for _ in 0..count {
        reached.push(delivered.recv().await.context("a peer stopped")?);
    }
    reached.sort();
    Ok(reached)
}

// libtorrent `torrent_flags::disable_dht`, `disable_lsd` and `disable_pex`
// (`torrent::should_announce_dht`, `torrent::lsd_announce`, ut_pex.cpp:108,
// 270, 457, 503): each turns off its own source, and all three together
// leave a public torrent public. A public torrent ran with every source
// on: its tracker named a peer that speaks PEX, which named a second, and
// the DHT named a third; a save marks the DHT's and the PEX's as found off
// tracker. A tracker rule then turns all three switches off, which re-adds
// it from that save: every peer stays, connected and saved, none is
// dropped, the DHT and local discovery are not handed out again, and the
// torrent advertises no PEX to the peer that speaks it. A restart from
// that save under the same rule keeps them all again.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_public_torrent_a_rule_turns_every_discovery_off_keeps_its_peers()
-> anyhow::Result<()> {
    use crate::type_aliases::PeerSourceFlag::{Dht, Lsd, ResumeData, Tracker};
    setup_test_logging();
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_rule_all_off_out")?;
    let (lsd_tx, _lsd_sent) = tokio::sync::mpsc::unbounded_channel();
    // Every peer here is on 127.0.0.1: the run holds a connection to each.
    let session = Session::new_with_opts(
        out.path().into(),
        SessionOptions {
            allow_multiple_connections_per_ip: true,
            disable_local_service_discovery: false,
            lsd_socket: Some(Box::new(crate::lsd::RecordingSocket(lsd_tx))),
            ..discovery_session_opts(&node)?
        },
    )
    .await?;
    anyhow::ensure!(session.get_dht().is_some() && session.lsd.is_some());
    let t = TestTorrent::new("test_rule_all_off", 4096, 1024).await?;
    let info_hash = info_hash_of(&t.torrent)?;
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let (delivered_tx, mut delivered) = tokio::sync::mpsc::unbounded_channel();
    let (advertised_tx, mut advertised) = tokio::sync::mpsc::unbounded_channel();
    let (pex_serving, pex_found) = holding_peer(info_hash, 4, delivered_tx.clone()).await?;
    let (dht_serving, dht_found) = holding_peer(info_hash, 4, delivered_tx.clone()).await?;
    let (tracker_serving, tracker_peer) =
        pex_peer(info_hash, 4, pex_found, delivered_tx, advertised_tx).await?;
    let mut all = vec![tracker_peer, pex_found, dht_found];
    all.sort();
    let mut found = vec![pex_found, dht_found];
    found.sort();
    let sorted_found = |saved: &crate::torrent_state::live::peers::ResumePeers| {
        let mut found = saved.found.clone();
        found.sort();
        found
    };

    // It runs public, every source on: its tracker names the PEX peer,
    // which names one more, and the DHT names a third. Its connection to
    // each delivers a message.
    let handle = add_running(&session, t.torrent.clone(), &url).await?;
    assert!(!handle.is_private());
    assert!(handle.speaks_pex());
    assert_eq!(looked(&session, info_hash), [Tracker, Dht, Lsd]);
    let (conn, _) = read_announce_query(&tracker).await?;
    respond_bytes(conn, &answer_with_peer(tracker_peer)?).await?;
    assert!(advertised.recv().await.context("the PEX peer stopped")?);
    dht_names(&node, info_hash, &[dht_found]).await?;
    assert_eq!(next_delivered(&mut delivered, 3).await?, all);
    let saved = handle.resume_peers().context("no saved peers")?;
    assert_eq!(sorted_found(&saved), found);
    for peer in &all {
        assert!(saved.peers.contains(peer));
    }

    // The rule takes effect as the server applies it: the torrent leaves
    // the session and is re-added from its save, the DHT, local discovery
    // and PEX each turned off.
    session
        .delete(crate::api::TorrentIdOrHash::Id(handle.id()), false)
        .await?;
    let readd = |saved: crate::torrent_state::live::peers::ResumePeers| {
        let session = session.clone();
        let torrent = t.torrent.clone();
        let url = url.clone();
        async move {
            session
                .add_torrent(
                    AddTorrent::from_bytes(torrent),
                    Some(AddTorrentOptions {
                        storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                        tracker_tiers: Some(named(vec![vec![url]])),
                        disable_dht: true,
                        disable_lsd: true,
                        disable_pex: true,
                        initial_peers: Some(saved.peers),
                        found_peers: saved.found,
                        ..Default::default()
                    }),
                )
                .await?
                .into_handle()
                .context("expected a handle")
        }
    };
    let dropped = session.stats_snapshot().peers.untracked_dropped;
    let ruled = readd(saved).await?;
    assert!(!ruled.is_private());
    assert!(!ruled.speaks_pex());
    let live = live_run(&ruled).await;
    // Its run connects to each of the three again: none was dropped, and
    // it advertises no PEX to the peer that speaks it. Neither the DHT nor
    // local discovery is handed out again.
    assert!(!advertised.recv().await.context("the PEX peer stopped")?);
    assert_eq!(next_delivered(&mut delivered, 3).await?, all);
    for peer in &all {
        assert!(listed(&live, *peer));
    }
    assert_eq!(untracked_dropped(&live), 0);
    assert_eq!(session.stats_snapshot().peers.untracked_dropped, dropped);
    assert_eq!(
        looked(&session, info_hash),
        [Tracker, Dht, Lsd, Tracker, ResumeData]
    );
    let saved = ruled.resume_peers().context("no saved peers")?;
    assert_eq!(sorted_found(&saved), found);
    for peer in &all {
        assert!(saved.peers.contains(peer));
    }

    // Restarted from that save, under the same rule, it keeps them all.
    session
        .delete(crate::api::TorrentIdOrHash::Id(ruled.id()), false)
        .await?;
    let restarted = readd(saved).await?;
    let live = live_run(&restarted).await;
    assert!(!advertised.recv().await.context("the PEX peer stopped")?);
    assert_eq!(next_delivered(&mut delivered, 3).await?, all);
    for peer in &all {
        assert!(listed(&live, *peer));
    }
    assert_eq!(untracked_dropped(&live), 0);
    assert_eq!(session.stats_snapshot().peers.untracked_dropped, dropped);
    assert_eq!(
        looked(&session, info_hash),
        [Tracker, Dht, Lsd, Tracker, ResumeData, Tracker, ResumeData]
    );
    assert_eq!(
        sorted_found(&restarted.resume_peers().context("no saved peers")?),
        found
    );
    tracker_serving.abort();
    pex_serving.abort();
    dht_serving.abort();
    session.cancellation_token().cancel();
    Ok(())
}

/// One announce a tracker of [`recording_tracker`] heard.
struct Heard {
    query: String,
    // The gate was held as it came: the torrent was checking its files.
    during_check: bool,
}

impl Heard {
    fn event(&self) -> Option<&str> {
        param(&self.query, "event")
    }

    fn param(&self, key: &str) -> Option<&str> {
        param(&self.query, key)
    }
}

/// A tracker on loopback that answers every announce with no peers, its
/// URL, and what it heard, in order.
async fn recording_tracker(
    gate: &std::sync::Arc<super::e2e_peers::Gate>,
) -> anyhow::Result<(
    String,
    tokio::sync::mpsc::UnboundedReceiver<Heard>,
    tokio::task::JoinHandle<()>,
)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", listener.local_addr()?);
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let gate = gate.clone();
    let serving = tokio::spawn(async move {
        while let Ok((conn, query)) = next_announce(&listener).await {
            let during_check = gate.is_held();
            if tx
                .send(Heard {
                    query,
                    during_check,
                })
                .is_err()
            {
                return;
            }
            let _ = respond(conn, ANSWER).await;
        }
    });
    Ok((url, rx, serving))
}

async fn heard(at: &mut tokio::sync::mpsc::UnboundedReceiver<Heard>) -> anyhow::Result<Heard> {
    at.recv().await.context("the tracker stopped")
}

/// Returns once every tracker of the run answered what it was sent: each
/// is owed `stopped`.
async fn all_answered(handle: &crate::torrent_state::ManagedTorrentHandle) -> anyhow::Result<()> {
    handle
        .tracker_status()
        .context("a live run has a table")?
        .subscribe()
        .wait_for(|rows| rows.iter().all(|row| !row.in_flight && row.last.is_some()))
        .await?;
    Ok(())
}

/// Holds the gate, rechecks the torrent, and returns once the check waits
/// at the gate: whatever is done then is done while it checks.
async fn checking(
    session: &std::sync::Arc<Session>,
    handle: &crate::torrent_state::ManagedTorrentHandle,
    gate: &super::e2e_peers::Gate,
) -> anyhow::Result<()> {
    use futures::FutureExt;
    all_answered(handle).await?;
    // A read of the add's check left word that it passed: not this one's.
    let _ = gate.reached.notified().now_or_never();
    gate.hold();
    session.force_recheck(handle).await?;
    gate.reached.notified().await;
    anyhow::ensure!(
        handle.with_state(|s| matches!(s, crate::ManagedTorrentState::Initializing(_)))
    );
    Ok(())
}

/// Opens the gate, and returns once the check is over.
async fn checked(
    handle: &crate::torrent_state::ManagedTorrentHandle,
    gate: &super::e2e_peers::Gate,
) -> anyhow::Result<()> {
    gate.open();
    handle.wait_until_initialized().await?;
    anyhow::ensure!(handle.live().is_some(), "not live after the check");
    Ok(())
}

/// The torrent's own peer id and tracker key, the same in every announce.
fn one_identity<'a>(heard: impl IntoIterator<Item = &'a Heard>) -> (String, String) {
    let mut seen = std::collections::BTreeSet::new();
    for h in heard {
        seen.insert((
            h.param("peer_id").unwrap_or_default().to_owned(),
            h.param("key").unwrap_or_default().to_owned(),
        ));
    }
    assert_eq!(seen.len(), 1, "{seen:?}");
    seen.into_iter().next().unwrap()
}

// libtorrent `torrent::add_tracker` while the torrent checks its files
// edits the one list `torrent::start_announcing` announces to as the check
// ends: each tracker is reset and sent `started` (torrent.cpp:6039-6057,
// :8884, :10346, :3326, v2.0.15), and nothing while it checks, which
// `force_recheck` began with `stop_announcing` (:2407). The counters of
// that `started` are the new start's (:10353): none. A tracker added once
// the run is live is sent `started` once, as well.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_tracker_added_while_the_torrent_checks_is_started_once_the_check_ends()
-> anyhow::Result<()> {
    setup_test_logging();
    const LEN: usize = 4096;
    let t = TestTorrent::new("test_added_while_checking", LEN, 1024).await?;
    let (_seed, seed) = t.seed().await?;
    let storage = super::e2e_peers::GatedStorageFactory::default();
    let (a, mut at_a, serving_a) = recording_tracker(&storage.gate).await?;
    let (b, mut at_b, serving_b) = recording_tracker(&storage.gate).await?;
    let (d, mut at_d, serving_d) = recording_tracker(&storage.gate).await?;
    let out = TempDir::with_prefix("test_added_while_checking_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(storage.clone_box()),
                tracker_tiers: Some(named(vec![vec![&a]])),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    let mut all = Vec::new();

    // The first run fetches the torrent whole from the seed, named once
    // the tracker answered `started`: a torrent that completes while its
    // `started` is out owes `completed` at the next interval (libtorrent
    // `torrent::completed` skips a tracker that is updating, and the answer
    // sets `next_announce` to the interval: torrent.cpp:8739-8745,
    // :3607-3616, v2.0.15).
    let started = heard(&mut at_a).await?;
    assert_eq!(started.event(), Some("started"));
    all_answered(&handle).await?;
    handle
        .live()
        .context("not live")?
        .add_peer(seed, crate::type_aliases::PeerSourceFlag::Tracker);
    handle.wait_until_completed().await?;
    let completed = heard(&mut at_a).await?;
    assert_eq!(completed.event(), Some("completed"));
    assert_eq!(
        completed.param("downloaded"),
        Some(LEN.to_string().as_str())
    );
    all.extend([started, completed]);

    // The recheck ends the run: `stopped`, its counters as it ended.
    checking(&session, &handle, &storage.gate).await?;
    let stopped = heard(&mut at_a).await?;
    assert_eq!(stopped.event(), Some("stopped"));
    assert_eq!(stopped.param("downloaded"), Some(LEN.to_string().as_str()));
    all.push(stopped);
    handle.add_trackers(named(vec![vec![&b]]));
    checked(&handle, &storage.gate).await?;

    // Once checked, every tracker is sent `started`, the one added during
    // the check too, which heard nothing while it ran: counting from this
    // start, and nothing left.
    for at in [&mut at_a, &mut at_b] {
        let started = heard(at).await?;
        assert_eq!(started.event(), Some("started"));
        assert!(!started.during_check);
        assert_eq!(started.param("uploaded"), Some("0"));
        assert_eq!(started.param("downloaded"), Some("0"));
        assert_eq!(started.param("left"), Some("0"));
        all.push(started);
    }
    assert_eq!(
        handle
            .tracker_announces()
            .iter()
            .map(|row| row.url.as_str())
            .collect::<Vec<_>>(),
        [a.as_str(), b.as_str()]
    );

    // One added once the run is live is sent `started` once as well.
    handle.add_trackers(named(vec![vec![&d]]));
    let started = heard(&mut at_d).await?;
    assert_eq!(started.event(), Some("started"));
    all.push(started);

    // Paused, each is sent `stopped` next: no `started` twice, and no
    // `completed` from a run that began a seed.
    all_answered(&handle).await?;
    session.pause(&handle).await?;
    for at in [&mut at_a, &mut at_b, &mut at_d] {
        let stopped = heard(at).await?;
        assert_eq!(stopped.event(), Some("stopped"));
        all.push(stopped);
    }
    assert!(at_a.try_recv().is_err() && at_b.try_recv().is_err() && at_d.try_recv().is_err());
    one_identity(&all);
    serving_a.abort();
    serving_b.abort();
    serving_d.abort();
    session.cancellation_token().cancel();
    Ok(())
}

// libtorrent `torrent::replace_trackers` while the torrent checks leaves
// the list `start_announcing` walks without the tracker removed
// (torrent.cpp:5985-6004, :10346, v2.0.15): it is sent nothing after the
// check.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_tracker_removed_while_the_torrent_checks_is_sent_nothing_after()
-> anyhow::Result<()> {
    setup_test_logging();
    let t = TestTorrent::new("test_removed_while_checking", 4096, 1024).await?;
    let storage = super::e2e_peers::GatedStorageFactory::default();
    let (a, mut at_a, serving_a) = recording_tracker(&storage.gate).await?;
    let (c, mut at_c, serving_c) = recording_tracker(&storage.gate).await?;
    let out = TempDir::with_prefix("test_removed_while_checking_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(storage.clone_box()),
                tracker_tiers: Some(named(vec![vec![&a], vec![&c]])),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    let mut all = Vec::new();
    for at in [&mut at_a, &mut at_c] {
        let started = heard(at).await?;
        assert_eq!(started.event(), Some("started"));
        all.push(started);
    }

    checking(&session, &handle, &storage.gate).await?;
    for at in [&mut at_a, &mut at_c] {
        let stopped = heard(at).await?;
        assert_eq!(stopped.event(), Some("stopped"));
        all.push(stopped);
    }
    handle.remove_trackers(&[url::Url::parse(&a)?]);
    checked(&handle, &storage.gate).await?;

    // The one kept is sent `started`; the run lists it alone.
    let started = heard(&mut at_c).await?;
    assert_eq!(started.event(), Some("started"));
    assert!(!started.during_check);
    all.push(started);
    assert_eq!(
        handle
            .tracker_announces()
            .iter()
            .map(|row| row.url.as_str())
            .collect::<Vec<_>>(),
        [c.as_str()]
    );

    // To its end, the run sends the removed one nothing.
    all_answered(&handle).await?;
    session.pause(&handle).await?;
    let stopped = heard(&mut at_c).await?;
    assert_eq!(stopped.event(), Some("stopped"));
    all.push(stopped);
    assert!(at_a.try_recv().is_err());
    one_identity(&all);
    serving_a.abort();
    serving_c.abort();
    session.cancellation_token().cancel();
    Ok(())
}

// The edit of a private torrent's trackers while it checks is kept as a
// public one's is, and its new run looks for peers on its trackers alone:
// neither the DHT nor local discovery (libtorrent
// `torrent::should_announce_dht`, `torrent::lsd_announce`).
#[tokio::test(flavor = "multi_thread")]
async fn test_a_private_torrents_tracker_added_while_it_checks_is_its_only_peer_source()
-> anyhow::Result<()> {
    use crate::type_aliases::PeerSourceFlag::Tracker;
    setup_test_logging();
    let node = crate::test_support::loopback_kernel_udp();
    let out = TempDir::with_prefix("test_private_added_while_checking_out")?;
    // Local discovery tells only a port peers can reach: one is set
    // (`test_a_private_torrent_asks_neither_the_dht_nor_local_discovery`).
    let (session, _sent) = dht_and_lsd_session_on(
        &out,
        &node,
        Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            announce_port: Some(6881),
            ..Default::default()
        }),
    )
    .await?;
    let lsd = session.lsd.clone().context("no LSD")?;

    let mut t = TestTorrent::new("test_private_added_while_checking", 4096, 1024).await?;
    t.torrent = made_private(&t.torrent)?;
    let hash = info_hash_of(&t.torrent)?;
    let storage = super::e2e_peers::GatedStorageFactory::default();
    let (a, mut at_a, serving_a) = recording_tracker(&storage.gate).await?;
    let (b, mut at_b, serving_b) = recording_tracker(&storage.gate).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(storage.clone_box()),
                tracker_tiers: Some(named(vec![vec![&a]])),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    assert!(handle.is_private());
    let mut all = vec![heard(&mut at_a).await?];
    assert_eq!(all[0].event(), Some("started"));

    checking(&session, &handle, &storage.gate).await?;
    let stopped = heard(&mut at_a).await?;
    assert_eq!(stopped.event(), Some("stopped"));
    all.push(stopped);
    handle.add_trackers(named(vec![vec![&b]]));
    checked(&handle, &storage.gate).await?;

    for at in [&mut at_a, &mut at_b] {
        let started = heard(at).await?;
        assert_eq!(started.event(), Some("started"));
        assert!(!started.during_check);
        assert_eq!(started.param("uploaded"), Some("0"));
        assert_eq!(started.param("downloaded"), Some("0"));
        assert_eq!(started.param("left"), Some("4096"));
        all.push(started);
    }
    // Both runs looked on their trackers alone, and asked the DHT and
    // local discovery nothing.
    assert_eq!(looked(&session, hash), [Tracker, Tracker]);
    assert!(!asked_for_peers_by_now(&session, &node, hash).await?);
    assert!(!lsd.registered(hash));
    one_identity(&all);
    serving_a.abort();
    serving_b.abort();
    session.cancellation_token().cancel();
    Ok(())
}

/// A torrent of two files, the first ending 12345 bytes into a piece and
/// the second 4464 bytes into one, its bytes and what a tracker hears of
/// a download of it.
struct Padded {
    torrent: Vec<u8>,
    files: Vec<(String, Vec<u8>)>,
    // Every byte of the torrent, padding with it: `left` before any.
    total: u64,
    // What a leecher's `downloaded` counts once it has every piece.
    downloaded: u64,
}

const PADDED_PIECE_LEN: usize = 65536;
const PADDED_PIECE: u64 = PADDED_PIECE_LEN as u64;

impl Padded {
    fn files() -> Vec<(&'static str, Vec<u8>)> {
        use crate::core::v2_test_torrent::payload;
        vec![
            ("a", payload(3 * PADDED_PIECE_LEN + 12345, 7)),
            ("b", payload(PADDED_PIECE_LEN + 4464, 8)),
        ]
    }

    /// The pad bytes of a piece's last block: a peer is asked for the
    /// whole block a file ends in, padding with it, and for no block of
    /// padding alone (libtorrent `piece_picker::add_download_piece`).
    fn mixed(pad: u64) -> u64 {
        pad % u64::from(crate::core::constants::CHUNK_SIZE)
    }

    fn pad(len: u64) -> u64 {
        len.next_multiple_of(PADDED_PIECE) - len
    }

    /// v2 alone: no v1 hashes, so the block a file ends in is asked for
    /// up to the file's end, and `downloaded` is the payload alone
    /// (libtorrent `torrent_info::piece_size_for_req`). Every file is
    /// padded to the next piece, the last too (libtorrent
    /// `file_storage::add_file`).
    fn v2() -> Self {
        let t = crate::core::v2_test_torrent::TestTorrent::new(Self::files(), PADDED_PIECE);
        let a = t.files[0].1.len() as u64;
        let b = t.files[1].1.len() as u64;
        Self {
            torrent: t.torrent_bytes(),
            total: a + Self::pad(a) + b + Self::pad(b),
            downloaded: a + b,
            files: t.files,
        }
    }

    /// A hybrid, every file padded to the next piece: each block a file
    /// ends in is asked for whole.
    fn hybrid() -> Self {
        let mut t = crate::core::v2_test_torrent::TestTorrent::new(Self::files(), PADDED_PIECE);
        t.hybrid = true;
        let a = t.files[0].1.len() as u64;
        let b = t.files[1].1.len() as u64;
        Self {
            torrent: t.torrent_bytes(),
            total: a + Self::pad(a) + b + Self::pad(b),
            downloaded: a + b + Self::mixed(Self::pad(a)) + Self::mixed(Self::pad(b)),
            files: t.files,
        }
    }

    /// v1 with a BEP 47 pad file after the first file.
    fn v1() -> Self {
        Self::v1_padded(Self::pad(Self::files()[0].1.len() as u64))
    }

    /// v1 with a BEP 47 pad file of `pad` bytes after the first file,
    /// ending on a piece boundary.
    fn v1_padded(pad: u64) -> Self {
        use crate::core::v2_test_torrent::bstr;
        let files: Vec<(String, Vec<u8>)> = Self::files()
            .into_iter()
            .map(|(name, data)| (name.to_owned(), data))
            .collect();
        let a = files[0].1.len() as u64;
        let b = files[1].1.len() as u64;
        let mut laid = files[0].1.clone();
        laid.resize(usize::try_from(a + pad).expect("fits"), 0);
        assert!(laid.len().is_multiple_of(PADDED_PIECE_LEN));
        laid.extend_from_slice(&files[1].1);
        let pieces: Vec<u8> = laid
            .chunks(PADDED_PIECE_LEN)
            .flat_map(|piece| {
                use crate::sha1w::{ISha1, Sha1};
                let mut h = Sha1::new();
                h.update(piece);
                h.finish()
            })
            .collect();
        let mut info = b"d5:filesl".to_vec();
        info.extend_from_slice(format!("d6:lengthi{a}e4:pathl1:aee").as_bytes());
        info.extend_from_slice(format!("d4:attr1:p6:lengthi{pad}e4:pathl4:.pad").as_bytes());
        info.extend(bstr(pad.to_string().as_bytes()));
        info.extend_from_slice(b"ee");
        info.extend_from_slice(format!("d6:lengthi{b}e4:pathl1:bee").as_bytes());
        info.extend_from_slice(b"e4:name4:test12:piece length");
        info.extend_from_slice(format!("i{PADDED_PIECE}e6:pieces").as_bytes());
        info.extend(bstr(&pieces));
        info.extend_from_slice(b"e");
        let mut torrent = b"d4:info".to_vec();
        torrent.extend_from_slice(&info);
        torrent.extend_from_slice(b"e");
        Self {
            torrent,
            total: laid.len() as u64,
            downloaded: a + b + Self::mixed(pad),
            files,
        }
    }
}

/// A tracker on `listener` that answers every announce at once, the
/// `started` ones with `started`, the rest with no peers, and hands on
/// each announce's query as it came.
pub(crate) fn answering_tracker(
    listener: TcpListener,
    started: Vec<u8>,
) -> tokio::sync::mpsc::UnboundedReceiver<String> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((conn, query)) = next_announce(&listener).await {
            let body = match param(&query, "event") {
                Some("started") => started.as_slice(),
                _ => ANSWER.as_bytes(),
            };
            // An announce dropped before its answer is passed over, and
            // leaves the others theirs.
            if respond_bytes(conn, body).await.is_err() {
                continue;
            }
            if tx.send(query).is_err() {
                return;
            }
        }
    });
    rx
}

/// The announces `heard` until every one of `hashes` info hashes was
/// announced under with `until` holding of the announce. A hybrid is
/// announced under each of its hashes on its own.
async fn heard_until(
    heard: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
    hashes: usize,
    mut until: impl FnMut(&str) -> bool,
) -> anyhow::Result<Vec<String>> {
    let mut queries = Vec::new();
    let mut under = std::collections::HashSet::new();
    while under.len() < hashes {
        let query = heard.recv().await.context("the tracker stopped")?;
        if until(&query) {
            under.insert(param(&query, "info_hash").map(str::to_owned));
        }
        queries.push(query);
    }
    Ok(queries)
}

/// A leecher of `t` and a seeder of it, each announcing to a tracker of
/// its own under `hashes` info hashes: what the leecher announces once it
/// has every piece, and the seeder's `stopped`, say what moved, padding
/// asked for and no more.
async fn padded_download_announces(name: &str, t: Padded, hashes: usize) -> anyhow::Result<()> {
    setup_test_logging();
    let downloaded = t.downloaded.to_string();
    let total = t.total.to_string();
    let event = |query: &str| param(query, "event").map(str::to_owned);

    // The seeder holds the files on disk, checks them, and announces.
    let seed_dir = TempDir::with_prefix(format!("{name}_seed"))?;
    for (file, data) in &t.files {
        std::fs::write(seed_dir.path().join(file), data)?;
    }
    let seed_tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let seed_url = format!("http://{}/announce", seed_tracker.local_addr()?);
    let mut seed_heard = answering_tracker(seed_tracker, ANSWER.as_bytes().to_vec());
    let seeder = Session::new_with_opts(
        seed_dir.path().into(),
        SessionOptions {
            disable_trackers: false,
            http_client: Some(crate::test_support::loopback()),
            ..isolated_session_opts(true)
        },
    )
    .await?;
    let seed = seeder
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(seed_dir.path().to_str().context("utf-8 path")?.to_owned()),
                overwrite: true,
                trackers: Some(vec![seed_url]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;
    seed.wait_until_completed().await?;
    let seeder_addr = seeder.listen_addr().context("seeder is not listening")?;

    // The leecher has nothing, and asks for every piece. Its tracker names
    // no peer: the seeder is handed to it once every hash's `started` is
    // answered and taken in, so the torrent becomes a seed with no answer
    // to a `started` still to take in, which would put that hash's next
    // announce off to the tracker's interval.
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let mut heard = answering_tracker(tracker, ANSWER.as_bytes().to_vec());
    let out = TempDir::with_prefix(format!("{name}_out"))?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;

    // Each hash says `started` first, with nothing downloaded; once the
    // torrent is a seed each is due again, and `completed` goes out with
    // the first (libtorrent `tracker_list::completed`, `m_complete_sent`).
    let mut started = std::collections::HashSet::new();
    let mut queries = Vec::new();
    while started.len() < hashes {
        let query = heard.recv().await.context("the tracker stopped")?;
        if event(&query).as_deref() == Some("started") {
            started.insert(param(&query, "info_hash").map(str::to_owned));
        }
        queries.push(query);
    }
    // Each answer was written before its announce was handed on here, and
    // the announce is in flight until its answer is taken in.
    let status = handle.tracker_status().context("a live run has a table")?;
    let mut changes = status.subscribe();
    while !status.none_in_flight() {
        changes.changed().await?;
    }
    live_run(&handle)
        .await
        .add_peer(seeder_addr, crate::type_aliases::PeerSourceFlag::Tracker);
    queries.extend(
        heard_until(&mut heard, hashes, |query| {
            let hash = param(query, "info_hash").map(str::to_owned);
            event(query).as_deref() != Some("started") && started.contains(&hash)
        })
        .await?,
    );
    let mut completed = 0;
    for query in &queries {
        match event(query).as_deref() {
            Some("started") => {
                assert_eq!(param(query, "downloaded"), Some("0"), "{query}");
                assert_eq!(param(query, "left"), Some(total.as_str()), "{query}");
            }
            other => {
                completed += usize::from(other == Some("completed"));
                assert!(matches!(other, None | Some("completed")), "{query}");
                assert_eq!(
                    param(query, "downloaded"),
                    Some(downloaded.as_str()),
                    "{query}"
                );
                assert_eq!(param(query, "left"), Some("0"), "{query}");
            }
        }
    }
    assert!(completed >= 1, "{queries:?}");
    // Every answer to those is taken in under each hash, so none is owed
    // `completed` and each is owed `stopped`. Each answer taken in changes
    // the table.
    let status = handle.tracker_status().context("a live run has a table")?;
    let mut changes = status.subscribe();
    while !status.none_in_flight() {
        changes.changed().await?;
    }

    session.pause(&handle).await?;
    let stopped = |query: &str| param(query, "event") == Some("stopped");
    for query in heard_until(&mut heard, hashes, stopped).await? {
        assert!(stopped(&query), "{query}");
        assert_eq!(
            param(&query, "downloaded"),
            Some(downloaded.as_str()),
            "{query}"
        );
        assert_eq!(param(&query, "left"), Some("0"), "{query}");
    }

    // What the seeder sent is what the leecher took, once each of its
    // hashes has had `started` answered.
    let status = seed.tracker_status().context("a live run has a table")?;
    let mut changes = status.subscribe();
    while !status.none_in_flight() {
        changes.changed().await?;
    }
    seeder.pause(&seed).await?;
    let sent: Vec<String> = heard_until(&mut seed_heard, hashes, stopped)
        .await?
        .into_iter()
        .filter(|query| stopped(query))
        .collect();
    assert_eq!(sent.len(), hashes, "{sent:?}");
    for query in &sent {
        assert_eq!(
            param(query, "uploaded"),
            Some(downloaded.as_str()),
            "{query}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_v2_download_announces_its_payload_alone() -> anyhow::Result<()> {
    padded_download_announces("padded_v2_announces", Padded::v2(), 1).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_hybrid_download_announces_the_padding_of_the_blocks_files_end_in()
-> anyhow::Result<()> {
    padded_download_announces("padded_hybrid_announces", Padded::hybrid(), 2).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_v1_download_with_pad_files_announces_no_block_of_padding_alone()
-> anyhow::Result<()> {
    padded_download_announces("padded_v1_announces", Padded::v1(), 1).await
}

/// A seeder double over `conn`, whose handshake is done: says it has every
/// piece of `content`, unchokes, and answers each request. Hands on the
/// first bitfield, have-all or have-none the torrent sends it before its
/// first request, or `None` when it sends none first.
async fn seed_noting_their_bitfield(
    mut conn: TcpStream,
    content: Vec<u8>,
    piece_length: u32,
    told: tokio::sync::oneshot::Sender<Option<Vec<u8>>>,
) -> anyhow::Result<()> {
    use crate::buffers::ByteBuf;
    use crate::peer_protocol::{Message, Piece, extended::PeerExtendedMessageIds};
    let pieces = content.len().div_ceil(piece_length as usize);
    let mut have = vec![0u8; pieces.div_ceil(8)];
    for piece in 0..pieces {
        have[piece / 8] |= 0x80 >> (piece % 8);
    }
    let mut out = vec![0u8; 64 * 1024];
    for message in [Message::Bitfield(ByteBuf(&have)), Message::Unchoke] {
        let len = message.serialize(&mut out, &PeerExtendedMessageIds::my)?;
        conn.write_all(&out[..len]).await?;
    }
    let mut told = Some(told);
    loop {
        let Ok(frame) = conn.read_u32().await else {
            return Ok(());
        };
        let mut message = frame.to_be_bytes().to_vec();
        message.resize(4 + frame as usize, 0);
        if conn.read_exact(&mut message[4..]).await.is_err() {
            return Ok(());
        }
        let Ok((message, _)) = Message::deserialize(&message, &[], None) else {
            continue;
        };
        let theirs = match &message {
            Message::Bitfield(bits) => Some(Some(bits.as_ref().to_vec())),
            Message::HaveAll => Some(Some(have.clone())),
            Message::HaveNone => Some(Some(vec![0u8; have.len()])),
            Message::Request(_) => Some(None),
            _ => None,
        };
        if let Some(theirs) = theirs
            && let Some(told) = told.take()
        {
            let _ = told.send(theirs);
        }
        if let Message::Request(request) = message {
            let start = request.index as usize * piece_length as usize + request.begin as usize;
            let block = &content[start..start + request.length as usize];
            let len = Message::Piece(Piece::from_data(request.index, request.begin, block))
                .serialize(&mut out, &PeerExtendedMessageIds::my)?;
            if conn.write_all(&out[..len]).await.is_err() {
                return Ok(());
            }
        }
    }
}

// A pad file a piece long and more leaves a piece of padding alone, which
// no peer is asked for. Started from a checkpoint that lacks it, the
// torrent has it all the same (libtorrent `piece_picker::set_pad_bytes`):
// a peer is told of it, `left` never counts it, and once the payload is in
// the torrent is a seed and says `completed` with nothing left.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_piece_of_padding_alone_is_had_from_a_checkpoint_that_lacks_it() -> anyhow::Result<()>
{
    setup_test_logging();
    // a: pieces 0 to 3, padding: the rest of 3 and all of 4, b: 5 and 6.
    let a = Padded::files()[0].1.len() as u64;
    let t = Padded::v1_padded(Padded::pad(a) + PADDED_PIECE);
    let pieces = usize::try_from(t.total.div_ceil(PADDED_PIECE)).expect("seven pieces");
    assert_eq!(pieces, 7);
    let total = usize::try_from(t.total).expect("the torrent fits in memory");
    let mut content = t.files[0].1.clone();
    content.resize(total - t.files[1].1.len(), 0);
    content.extend_from_slice(&t.files[1].1);
    let info_hash = info_hash_of(&t.torrent)?;

    // The seeder double: the torrent dials it once the tracker names it.
    let peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let peer_addr = peer.local_addr()?;
    let (told, bitfield) = tokio::sync::oneshot::channel();
    let seeding = tokio::spawn(async move {
        let conn = accept_handshake(&peer).await?;
        let mut conn = answer_without_extensions(conn, info_hash).await?;
        conn.flush().await?;
        let piece_length = u32::try_from(PADDED_PIECE_LEN).expect("a piece length fits a u32");
        seed_noting_their_bitfield(conn, content, piece_length, told).await
    });

    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let mut heard = answering_tracker(tracker, answer_with_peer(peer_addr)?);
    let out = TempDir::with_prefix("pad_piece_checkpoint_out")?;
    let session = Session::new_with_opts(out.path().into(), tracker_session_opts()?).await?;
    let none = BF::from_boxed_slice(vec![0u8; pieces.div_ceil(8)].into_boxed_slice());
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(t.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                trackers: Some(vec![url]),
                checkpoint: Some(crate::Checkpoint::pieces(none)),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("expected a handle")?;

    // `started` counts every piece but the one of padding alone.
    let event = |query: &str| param(query, "event").map(str::to_owned);
    let started = heard.recv().await.context("the tracker stopped")?;
    assert_eq!(event(&started).as_deref(), Some("started"), "{started}");
    let left = (t.total - PADDED_PIECE).to_string();
    assert_eq!(param(&started, "left"), Some(left.as_str()), "{started}");

    // The peer it connects to is told it has that piece, and only it.
    let theirs = bitfield.await.context("the seeder double ended")?;
    let mut only_padding = vec![0u8; pieces.div_ceil(8)];
    only_padding[0] = 0x80 >> 4;
    assert_eq!(theirs, Some(only_padding));

    // Once the payload is in, `completed` goes out with nothing left.
    let queries = heard_until(&mut heard, 1, |query| {
        event(query).as_deref() == Some("completed")
    })
    .await?;
    let completed = queries.last().context("no announce")?;
    assert_eq!(param(completed, "left"), Some("0"), "{completed}");
    handle.wait_until_seed().await?;
    session.pause(&handle).await?;
    seeding.abort();
    Ok(())
}
