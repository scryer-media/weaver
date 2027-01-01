// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Exercise the session's actual WebRTC listener and data channels. Only
//! the tracker relay and the network below the socket factory are simulated.

use std::{
    collections::{HashMap, HashSet},
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    task::{Context, Poll},
};

use parking_lot::Mutex;
use tempfile::TempDir;
use tokio::sync::{Notify, mpsc};
use weaver_webrtc::{dtls::Identity, sdp::Description};

use crate::{
    AddTorrent, AddTorrentOptions, EncryptionPolicy, ListenerMode, ListenerOptions, Session,
    SessionOptions,
    core::{hash_id::Id20, peer_id::rtc_peer_id},
    network::{
        BoxAsyncReadVectored, BoxAsyncWrite, BoxFuture, DatagramSocket, SocketFactory,
        StreamListener,
    },
    peer_handle::{Candidate, Network, TrackerPeerId},
    storage::StorageFactory,
    tests::embedder_util::{MemoryStorageFactory, TestTorrent, isolated_session_opts},
    torrent_state::ManagedTorrentHandle,
    webtorrent::Remote,
};

mod acceptance;
mod admission;
mod bridge;
mod routed;

type Packet = (Vec<u8>, SocketAddr);

// The channels a session opened, as offerer and as answerer.
fn channels_opened(metrics: &[(&str, u64)]) -> u64 {
    metrics
        .iter()
        .filter(|(key, _)| ["channels_opened_offerer", "channels_opened_answerer"].contains(key))
        .map(|(_, n)| n)
        .sum()
}

// The packets a session dropped, for any cause.
fn packets_dropped(session: &Session) -> u64 {
    use crate::session_stats::webrtc::WebRtcFamily;
    session
        .webrtc_snapshot()
        .into_iter()
        .filter(|(metric, _)| matches!(metric.descriptor().1, WebRtcFamily::PacketDrop(_)))
        .map(|(_, n)| n)
        .sum()
}

struct Binding {
    tx: mpsc::Sender<Packet>,
    // Behind a port-restricted NAT, only a destination already contacted
    // through this binding may send a packet back.
    contacts: Option<HashSet<SocketAddr>>,
}

struct Wire {
    ports: Mutex<HashMap<SocketAddr, Binding>>,
    observation: Option<mpsc::Sender<(SocketAddr, u8)>>,
    block_first_check: std::sync::atomic::AtomicBool,
    fail_next_bind: std::sync::atomic::AtomicBool,
    // The receive buffer asked for at each address bound with one.
    buffered: Mutex<HashMap<SocketAddr, usize>>,
    gate_bind: std::sync::atomic::AtomicBool,
    hold_when_open: std::sync::OnceLock<std::sync::Weak<Session>>,
    alerts: Mutex<HashSet<SocketAddr>>,
    sent: Mutex<HashSet<(SocketAddr, u8)>>,
    filtered: Mutex<HashSet<(SocketAddr, SocketAddr)>>,
    tcp_seed: Option<SocketAddr>,
    noise: Option<acceptance::Noise>,
    echo: Option<acceptance::Echo>,
    // Hold encrypted application data for the first pair of ports until
    // the second answer is issued. ICE and DTLS still run independently.
    hold: std::sync::OnceLock<SocketAddr>,
    held: Notify,
    release: tokio::sync::Semaphore,
}

struct Route {
    local: IpAddr,
    public: IpAddr,
    mapping: Option<bool>,
    wire: Arc<Wire>,
}

struct Socket {
    bound: SocketAddr,
    outside: SocketAddr,
    wire: Arc<Wire>,
    rx: tokio::sync::Mutex<mpsc::Receiver<Packet>>,
}

impl SocketFactory for Route {
    fn connect_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
        assert_eq!(Some(addr), self.wire.tcp_seed, "unexpected TCP peer");
        assert!(addr.ip().is_loopback());
        assert_eq!(self.local, IpAddr::from([11, 0, 0, 1]));
        Box::pin(crate::test_support::tcp(addr))
    }

    fn listen_tcp<'a>(
        &'a self,
        _: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
        panic!("UDP-only fixture")
    }

    fn source_toward(&self, target: SocketAddr) -> Option<io::Result<IpAddr>> {
        Some(if target.is_ipv4() {
            Ok(self.local)
        } else {
            Err(io::ErrorKind::NetworkUnreachable.into())
        })
    }

    fn bind_udp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(async move {
            assert!(addr.ip().is_unspecified() || addr.ip() == self.local);
            if self
                .wire
                .fail_next_bind
                .swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                return Err(io::ErrorKind::AddrInUse.into());
            }
            if self
                .wire
                .gate_bind
                .swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                self.wire.release.acquire().await.unwrap().forget();
            }
            let mut ports = self.wire.ports.lock();
            let port = if addr.port() == 0 {
                10000 + u16::try_from(ports.len()).unwrap()
            } else {
                addr.port()
            };
            let (outside_port, strict) = match self.mapping {
                Some(strict) if port == 6881 => (acceptance::MAPPED_PORT, strict),
                Some(strict) => (port, strict),
                None => (port, self.local != self.public),
            };
            let outside = SocketAddr::new(self.public, outside_port);
            if ports.contains_key(&outside) {
                return Err(io::ErrorKind::AddrInUse.into());
            }
            let (tx, rx) = mpsc::channel(512);
            ports.insert(
                outside,
                Binding {
                    tx,
                    contacts: strict.then(HashSet::new),
                },
            );
            Ok(Arc::new(Socket {
                bound: SocketAddr::new(self.local, port),
                outside,
                wire: self.wire.clone(),
                rx: tokio::sync::Mutex::new(rx),
            }) as Arc<dyn DatagramSocket>)
        })
    }

    fn bind_buffered_udp<'a>(
        &'a self,
        addr: SocketAddr,
        receive_buffer: usize,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(async move {
            let socket = self.bind_udp(addr).await?;
            let bound = socket.bind_addr();
            self.wire.buffered.lock().insert(bound, receive_buffer);
            Ok(socket)
        })
    }

    fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
        None
    }
}

impl Socket {
    fn send(&self, buf: &[u8], to: SocketAddr) -> io::Result<usize> {
        // Only STUN and DTLS may cross the shared uTP listener in this test.
        assert!(
            matches!(buf.first(), Some(20..=26))
                || buf.get(4..8) == Some(&[0x21, 0x12, 0xa4, 0x42][..])
        );
        let mut ports = self.wire.ports.lock();
        self.wire.sent.lock().insert((self.outside, buf[0]));
        if let Some(events) = &self.wire.observation {
            events.try_send((self.outside, buf[0])).unwrap();
        }
        if buf[0] == 21 {
            self.wire.alerts.lock().insert(self.outside);
        }
        if let Some(contacts) = &mut ports.get_mut(&self.outside).unwrap().contacts {
            contacts.insert(to);
        }
        let peer = ports
            .get(&to)
            .expect("only a simulated route may be contacted");
        if peer
            .contacts
            .as_ref()
            .is_some_and(|sent| !sent.contains(&self.outside))
        {
            self.wire.filtered.lock().insert((self.outside, to));
            return Ok(buf.len());
        }
        if let Some(noise) = &self.wire.noise {
            noise.insert(&peer.tx, self.outside, to, buf);
        }
        if let Some(echo) = &self.wire.echo
            && let Some(sender) = ports.get(&self.outside)
        {
            echo.answer(&sender.tx, self.outside, to, buf);
            echo.count(self.outside);
        }
        // A receiver can already be closed while its peer is stopping.
        if let Err(mpsc::error::TrySendError::Full(_)) =
            peer.tx.try_send((buf.to_vec(), self.outside))
        {
            // A transient full receive queue models UDP backpressure.
            // The driver can recover the dropped datagram through SCTP.
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(buf.len())
    }
}

impl Socket {
    // Whether the socket has no room for `buf`: once, for the first check.
    fn blocks(&self, buf: &[u8]) -> bool {
        buf.starts_with(&[0, 1])
            && self
                .wire
                .block_first_check
                .swap(false, std::sync::atomic::Ordering::Relaxed)
    }
}

impl DatagramSocket for Socket {
    fn bind_addr(&self) -> SocketAddr {
        self.bound
    }

    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, io::Result<(usize, SocketAddr)>> {
        Box::pin(async move {
            let (bytes, from) = self
                .rx
                .lock()
                .await
                .recv()
                .await
                .ok_or(io::ErrorKind::BrokenPipe)?;
            if bytes.as_slice() == [23] {
                self.wire.held.notify_one();
            }
            if bytes.len() > buf.len() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            if self.wire.hold.get() == Some(&self.outside)
                && bytes.first() == Some(&23)
                && self.wire.hold_when_open.get().is_none_or(|s| {
                    s.upgrade()
                        .is_some_and(|s| s.webrtc_metrics().contains(&("connections_open", 1)))
                })
            {
                self.wire.held.notify_one();
                let _permit = self.wire.release.acquire().await.unwrap();
            }
            let len = bytes.len().min(buf.len());
            buf[..len].copy_from_slice(&bytes[..len]);
            Ok((len, from))
        })
    }

    fn send_to<'a>(&'a self, buf: &'a [u8], to: SocketAddr) -> BoxFuture<'a, io::Result<usize>> {
        if self.blocks(buf) {
            return Box::pin(std::future::pending());
        }
        Box::pin(async move { self.send(buf, to) })
    }

    fn poll_send_to(
        &self,
        _: &mut Context<'_>,
        buf: &[u8],
        to: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(self.send(buf, to))
    }

    // A kernel socket takes sixteen datagrams in one call.
    fn send_many_most(&self) -> usize {
        if self.wire.echo.is_some() { 16 } else { 1 }
    }

    fn try_send_many(&self, bytes: &[u8], parts: &[(usize, SocketAddr)]) -> io::Result<usize> {
        if self.blocks(bytes) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        if let Some(echo) = &self.wire.echo {
            echo.withdraw(self.outside, bytes, parts);
        }
        let mut rest = bytes;
        for (sent, &(len, to)) in parts.iter().enumerate() {
            let (datagram, after) = rest.split_at(len);
            rest = after;
            if let Err(error) = self.send(datagram, to) {
                return if sent == 0 { Err(error) } else { Ok(sent) };
            }
        }
        Ok(parts.len())
    }
}

enum Mode {
    Shared,
    BehindNat,
    Mapped { strict: bool },
    Dedicated,
}

async fn session(dir: &TempDir, wire: &Arc<Wire>, id: u8, mode: Mode) -> Arc<Session> {
    let public = IpAddr::from([11, 0, 0, id]);
    let utp = !matches!(mode, Mode::Dedicated);
    let mapping = match mode {
        Mode::Mapped { strict } => Some(strict),
        _ => None,
    };
    let mapped = mapping.map(|_| acceptance::MAPPED_PORT);
    let local = if mapped.is_some() || matches!(mode, Mode::BehindNat) {
        IpAddr::from([10, 0, 0, id])
    } else {
        public
    };
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            webrtc: true,
            stun_server: String::new(),
            socket_factory: Arc::new(Route {
                local,
                public,
                mapping,
                wire: wire.clone(),
            }),
            identity: Some(crate::Identity {
                peer_id: Id20::new([id; 20]),
                ..Default::default()
            }),
            encryption: EncryptionPolicy::Require,
            disable_pex: wire.tcp_seed.is_some(),
            ipv4_only: true,
            connect: Some(crate::ConnectionOptions {
                enable_utp: Some(utp),
                ..Default::default()
            }),
            listen: utp.then_some(ListenerOptions {
                mode: ListenerMode::UtpOnly,
                listen_addr: SocketAddr::new(local, 6881),
                announce_port: mapped,
                ipv4_only: true,
                ..Default::default()
            }),
            ..isolated_session_opts(false)
        },
    )
    .await
    .unwrap();
    if mapped.is_some() {
        session.external_ips.cast_vote(
            public,
            crate::session::external_ip::Voter::Router,
            tokio::time::Instant::now(),
        );
    }
    session
}

async fn add(
    session: &Arc<Session>,
    torrent: &TestTorrent,
    storage: &MemoryStorageFactory,
) -> ManagedTorrentHandle {
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(storage.clone_box()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await.unwrap();
    assert!(handle.networks().holds(Network::Rtc));
    handle
}

struct Transfer {
    seed: ManagedTorrentHandle,
    download: ManagedTorrentHandle,
    storage: MemoryStorageFactory,
    expected: Vec<u8>,
}

impl Transfer {
    async fn new(name: &str, from: &Arc<Session>, to: &Arc<Session>) -> Self {
        Self::sized(name, 128 * 1024 + 119, from, to).await
    }

    async fn sized(name: &str, len: usize, from: &Arc<Session>, to: &Arc<Session>) -> Self {
        let torrent = TestTorrent::new(name, len, 16 * 1024).await.unwrap();
        let held = MemoryStorageFactory::holding(vec![torrent.content.clone()]);
        let seed = add(from, &torrent, &held).await;
        seed.wait_until_completed().await.unwrap();
        let storage = MemoryStorageFactory::default();
        let download = add(to, &torrent, &storage).await;
        Self {
            seed,
            download,
            storage,
            expected: torrent.content,
        }
    }

    async fn verify(&self) {
        self.download.wait_until_completed().await.unwrap();
        assert_eq!(self.storage.log.file_contents(0), self.expected);
        for handle in [&self.seed, &self.download] {
            assert!(handle.resume_peers().unwrap().peers.is_empty());
        }
    }
}

/// Relay SDP as a tracker would. No link or peer address is injected into a session.
async fn exchange(
    offerer: &Session,
    answerer: &Session,
    hash: Id20,
    nat: bool,
    blocked: Option<SocketAddr>,
) -> Option<SocketAddr> {
    let candidates = relay(offerer, answerer, hash, nat, blocked, None).await?;
    Some(candidates[0])
}

// An answer from a private extra socket can have no public candidate.
// Keep this distinct from a peer declining the offer entirely.
async fn relay(
    offerer: &Session,
    answerer: &Session,
    hash: Id20,
    nat: bool,
    blocked: Option<SocketAddr>,
    announced: Option<Id20>,
) -> Option<Vec<SocketAddr>> {
    let a = offerer.rtc.as_ref().unwrap();
    let b = answerer.rtc.as_ref().unwrap();
    // The id the offerer announces. Its handshake sends its own id.
    let left = announced.unwrap_or_else(|| rtc_peer_id(offerer.identity().peer_id));
    let right = rtc_peer_id(answerer.identity().peer_id);
    let tracker = "wss://tracker.invalid".parse().unwrap();
    a.prepare(hash, left).await.unwrap();
    b.prepare(hash, right).await.unwrap();
    let offer = a.offers(hash, &tracker, 1).unwrap().pop().unwrap();
    let description = Description::parse(&offer.description.encode(), false).unwrap();
    if nat {
        assert!(description.candidates.is_empty());
    } else if let Some(listener) = offerer.listen_addr() {
        let advertised = match listener.ip() {
            IpAddr::V4(ip) if ip.is_private() => {
                SocketAddr::new(offerer.external_ips()[0], acceptance::MAPPED_PORT)
            }
            _ => listener,
        };
        assert_eq!(description.candidates[0].address, advertised);
    } else {
        assert_eq!(description.candidates.len(), 1);
    }
    let mut answer = b
        .receive_offer(
            hash,
            &tracker,
            Remote {
                peer: left,
                id: offer.id,
                description,
            },
        )
        .await?;
    let addresses: Vec<_> = answer.candidates.iter().map(|c| c.address).collect();
    if let Some(address) = blocked {
        for ip in [Ipv4Addr::LOCALHOST, Ipv4Addr::new(10, 0, 0, 7)] {
            answer.candidates.push(weaver_webrtc::sdp::Candidate {
                address: (ip, 6881).into(),
                priority: 2_147_483_647,
            });
        }
        answer.candidates.insert(
            0,
            weaver_webrtc::sdp::Candidate {
                address,
                priority: 2_147_483_647,
            },
        );
    }
    let description = Description::parse(&answer.encode(), true).unwrap();
    if let Some(blocked) = blocked {
        let candidates: Vec<_> = description
            .candidates
            .iter()
            .map(|candidate| candidate.address)
            .collect();
        assert_eq!(candidates, [blocked, addresses[0]]);
    }
    if let Some(listener) = answerer.listen_addr() {
        match listener.ip() {
            IpAddr::V4(ip) if ip.is_private() => {
                assert!(
                    addresses
                        .iter()
                        .all(|addr| addr.ip() == answerer.external_ips()[0])
                );
            }
            ip => assert_eq!(addresses[0].ip(), ip),
        }
    }
    assert!(a.answered(
        hash,
        &tracker,
        Remote {
            peer: right,
            id: offer.id,
            description,
        }
    ));
    Some(addresses)
}

impl Wire {
    fn new(hold: Option<SocketAddr>) -> Arc<Self> {
        Arc::new(Self {
            ports: Mutex::default(),
            observation: None,
            block_first_check: Default::default(),
            fail_next_bind: Default::default(),
            buffered: Default::default(),
            gate_bind: Default::default(),
            hold_when_open: Default::default(),
            alerts: Default::default(),
            sent: Default::default(),
            filtered: Default::default(),
            tcp_seed: None,
            noise: None,
            echo: None,
            hold: hold.map(Into::into).unwrap_or_default(),
            held: Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        })
    }
}

#[tokio::test]
async fn full_bridge_queue_is_transient_datagram_backpressure() {
    let wire = Wire::new(None);
    let local = IpAddr::from([11, 0, 0, 1]);
    let route = Route {
        local,
        public: local,
        mapping: None,
        wire: wire.clone(),
    };
    let socket = route.bind_udp(SocketAddr::new(local, 6881)).await.unwrap();
    let remote = SocketAddr::from(([11, 0, 0, 2], 6881));
    let (tx, mut rx) = mpsc::channel(1);
    wire.ports
        .lock()
        .insert(remote, Binding { tx, contacts: None });
    let send = || socket.send_to(&[23], remote);
    assert_eq!(send().await.unwrap(), 1);
    assert_eq!(send().await.unwrap_err().kind(), io::ErrorKind::WouldBlock);
    assert_eq!(rx.recv().await.unwrap().0, [23]);
    assert_eq!(send().await.unwrap(), 1);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "measure driver wakeups across real consent exchanges"]
async fn idle_driver_unparks() {
    // The optional parent samples just this test process. Acknowledge both
    // boundaries so neither startup nor teardown can enter the interval.
    async fn boundary(marker: &'static str) {
        if std::env::var_os("RTC_IDLE_SAMPLE").is_some() {
            tokio::task::spawn_blocking(move || {
                eprintln!("{marker}");
                let mut ack = String::new();
                std::io::stdin().read_line(&mut ack).unwrap();
                assert_eq!(ack.trim(), marker);
            })
            .await
            .unwrap();
        }
    }

    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let (events, mut rx) = mpsc::channel(512);
    let mut wire = Wire::new(None);
    Arc::get_mut(&mut wire).unwrap().observation = Some(events);
    let tcp = std::env::var("RTC_IDLE_SAMPLE").as_deref() == Ok("tcp");
    let open = async |dir: &TempDir, id| {
        if !tcp {
            return session(dir, &wire, id, Mode::Shared).await;
        }
        Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                webrtc: true,
                stun_server: String::new(),
                encryption: EncryptionPolicy::Require,
                identity: Some(crate::Identity {
                    peer_id: Id20::new([id; 20]),
                    ..Default::default()
                }),
                connect: Some(crate::ConnectionOptions {
                    enable_utp: Some(false),
                    ..Default::default()
                }),
                ..isolated_session_opts(true)
            },
        )
        .await
        .unwrap()
    };
    let a = open(&left, 1).await;
    let b = open(&right, 2).await;
    // Two downloaders with nothing to trade keep the channel idle.
    let torrent = TestTorrent::new("idle", 65536, 16384).await.unwrap();
    let one = add(&a, &torrent, &MemoryStorageFactory::default()).await;
    let two = add(&b, &torrent, &MemoryStorageFactory::default()).await;
    let samples = || a.rate_tick.samples() + b.rate_tick.samples();
    if tcp {
        let addr = b.listen_addr().unwrap();
        assert!(addr.ip().is_loopback());
        one.live()
            .unwrap()
            .add_peer(addr, crate::PeerSourceFlag::Tracker);
        let connected = || {
            [&one, &two].iter().all(|h| {
                h.peers()
                    .iter()
                    .any(|peer| peer.connection == crate::ConnectionKind::Tcp)
            })
        };
        while !connected() {
            tokio::task::yield_now().await;
        }
        boundary("RTC_IDLE_TCP").await;
        let before = samples();
        boundary("RTC_IDLE_TCP_END").await;
        assert!(connected());
        eprintln!("TCP peer rate samples {}", samples() - before);
        a.stop().await;
        b.stop().await;
        return;
    }
    if std::env::var("RTC_IDLE_SAMPLE").as_deref() == Ok("control") {
        // Same sessions, torrent and listeners, without an RTC exchange.
        boundary("RTC_IDLE_CONTROL").await;
        assert!(wire.sent.lock().is_empty());
        a.stop().await;
        b.stop().await;
        return;
    }
    exchange(&a, &b, one.info_hash(), false, None)
        .await
        .unwrap();
    let sample = || {
        [&a, &b].map(|s| {
            let metrics: HashMap<_, _> = s.webrtc_metrics().into_iter().collect();
            assert_eq!(metrics["connections_open"], 1);
            metrics["driver_unparks"]
        })
    };
    let mut start = None;
    let mut responses = [0; 2];
    let mut application = 0;
    while start.is_none() || responses.iter().any(|&n| n < 4) {
        let (from, kind) = rx.recv().await.unwrap();
        assert_ne!(kind, 21, "connection closed while idle");
        match kind {
            1 => responses[usize::from(from.ip() == b.listen_addr().unwrap().ip())] += 1,
            23 if start.is_some() => application += 1,
            _ => {}
        }
        // Initial ICE checks can be repeated while the channel is opening.
        // Begin at a response only after both endpoints report Open.
        if start.is_none()
            && kind == 1
            && [&a, &b]
                .iter()
                .all(|session| session.webrtc_metrics().contains(&("connections_open", 1)))
        {
            boundary("RTC_IDLE_START").await;
            start = Some((std::time::Instant::now(), sample(), samples()));
            responses = [0; 2];
        }
    }
    let (at, before, ticks) = start.unwrap();
    let after = sample();
    let elapsed = at.elapsed();
    eprintln!("RTC peer rate samples {}", samples() - ticks);
    boundary("RTC_IDLE_END").await;
    let unparks = [after[0] - before[0], after[1] - before[1]];
    eprintln!(
        "idle {elapsed:?}, STUN responses {responses:?}, application packets {application}, runtime unparks {unparks:?}"
    );
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ordinary_pause_sends_a_close_alert_but_route_revocation_sends_nothing() {
    for revoke in [false, true] {
        let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let addr = ([11, 0, 0, 2], 6881).into();
        let wire = Wire::new(Some(addr));
        let a = session(&left, &wire, 1, Mode::Shared).await;
        let b = session(&right, &wire, 2, Mode::Shared).await;
        wire.hold_when_open.set(Arc::downgrade(&b)).unwrap();
        let transfer = Transfer::new("ending", &a, &b).await;
        let hash = transfer.seed.info_hash();
        exchange(&a, &b, hash, false, None).await.unwrap();
        wire.held.notified().await;
        let endpoint = b.rtc.as_ref().unwrap();
        if revoke {
            endpoint.end(hash);
        } else {
            transfer.download.pause().unwrap();
        }
        wire.release.add_permits(1);
        loop {
            let m = b.webrtc_metrics();
            if m.iter().any(|(k, n)| k.starts_with("ended_") && *n > 0) {
                assert!(
                    if revoke {
                        m.contains(&("ended_revoked", 1))
                    } else {
                        m.contains(&("ended_shutdown", 1)) || m.contains(&("ended_peer_closed", 1))
                    },
                    "{m:?}"
                );
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(wire.alerts.lock().contains(&addr), !revoke);
        a.stop().await;
        b.stop().await;
    }
}

// libtorrent announces one peer id and sends another in each handshake
// (`torrent::create_peer_connection`), then drops a second channel from
// an address it holds (`peer_list::add_rtc_peer`).
#[tokio::test(flavor = "multi_thread")]
async fn no_setup_starts_with_a_peer_that_holds_a_channel_under_its_announced_id() {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let wire = Wire::new(Some(([11, 0, 0, 2], 6881).into()));
    let a = session(&left, &wire, 1, Mode::Shared).await;
    let b = session(&right, &wire, 2, Mode::Shared).await;
    wire.hold_when_open.set(Arc::downgrade(&b)).unwrap();
    let transfer = Transfer::new("announced", &a, &b).await;
    let hash = transfer.seed.info_hash();
    let announced = Id20::new([7; 20]);
    let endpoint = b.rtc.as_ref().unwrap();
    endpoint
        .prepare(hash, rtc_peer_id(b.identity().peer_id))
        .await
        .unwrap();
    assert!(endpoint.permits(hash, announced));
    relay(&a, &b, hash, false, None, Some(announced))
        .await
        .unwrap();
    wire.held.notified().await;
    // No handshake of the torrent sent this id, and the channel holds it.
    assert!(b.rtc_permits(hash, Candidate::Rtc(TrackerPeerId(announced))));
    assert!(!endpoint.permits(hash, announced));
    assert!(endpoint.permits(hash, Id20::new([8; 20])));
    a.stop().await;
    wire.release.add_permits(1);
    while !endpoint.permits(hash, announced) {
        tokio::task::yield_now().await;
    }
    b.stop().await;
}

fn as_offer(offer: &crate::webtorrent::LocalOffer, peer: Id20) -> Remote {
    Remote {
        peer,
        id: offer.id,
        description: Description::parse(&offer.description.encode(), false).unwrap(),
    }
}

// The offerer never sees the answer, so the first setup cannot open.
#[tokio::test(flavor = "multi_thread")]
async fn no_second_setup_starts_with_a_peer_whose_setup_is_running() {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let wire = Wire::new(None);
    let a = session(&left, &wire, 1, Mode::Shared).await;
    let b = session(&right, &wire, 2, Mode::Shared).await;
    let transfer = Transfer::new("running", &a, &b).await;
    let hash = transfer.seed.info_hash();
    let announced = Id20::new([7; 20]);
    let tracker = "wss://tracker.invalid".parse().unwrap();
    let (offerer, endpoint) = (a.rtc.as_ref().unwrap(), b.rtc.as_ref().unwrap());
    offerer
        .prepare(hash, rtc_peer_id(a.identity().peer_id))
        .await
        .unwrap();
    endpoint
        .prepare(hash, rtc_peer_id(b.identity().peer_id))
        .await
        .unwrap();
    let offers = offerer.offers(hash, &tracker, 2).unwrap();
    assert_eq!(offers.len(), 2);
    assert!(
        endpoint
            .receive_offer(hash, &tracker, as_offer(&offers[0], announced))
            .await
            .is_some()
    );
    assert_eq!(
        endpoint.refusal(hash, announced),
        Some(crate::webtorrent::Refusal::Engaged)
    );
    assert!(!endpoint.permits(hash, announced));
    assert!(endpoint.permits(hash, Id20::new([8; 20])));
    assert!(
        endpoint
            .receive_offer(hash, &tracker, as_offer(&offers[1], announced))
            .await
            .is_none()
    );
    let metrics: HashMap<_, _> = b.webrtc_metrics().into_iter().collect();
    assert_eq!(metrics["setups_started"], 1);
    assert_eq!(metrics["setup_peer_limit"], 1);
    assert_eq!(metrics["ended_setup_timeout"], 0);
    a.stop().await;
    b.stop().await;
}

// The far end is a route driver no listener reads, so its channel opens and
// never greets. Finishing its torrent closes that channel in order.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_closes_an_open_channel_before_the_handshake_gets_no_new_setup() {
    use crate::{rtc::RtcEndpoint, webtorrent::Refusal};
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let wire = Wire::new(None);
    let a = session(&left, &wire, 1, Mode::Dedicated).await;
    let b = session(&right, &wire, 2, Mode::Dedicated).await;
    let transfer = Transfer::new("early", &a, &b).await;
    let hash = transfer.seed.info_hash();
    let announced = Id20::new([7; 20]);
    let tracker = "wss://tracker.invalid".parse().unwrap();
    let local = IpAddr::from([11, 0, 0, 1]);
    let remote = crate::webtorrent::Endpoint::new(
        Arc::new(Route {
            local,
            public: local,
            mapping: None,
            wire: wire.clone(),
        }),
        None,
        String::new(),
        None,
    );
    remote.attach(&a);
    remote.watch_udp(tokio::sync::watch::channel(crate::tracker::ToldPorts::both(None)).1);
    remote
        .prepare(hash, rtc_peer_id(a.identity().peer_id))
        .await
        .unwrap();
    let endpoint = b.rtc.as_ref().unwrap();
    let ours = rtc_peer_id(b.identity().peer_id);
    endpoint.prepare(hash, ours).await.unwrap();
    let offer = remote.offers(hash, &tracker, 1).unwrap().pop().unwrap();
    let answer = endpoint
        .receive_offer(hash, &tracker, as_offer(&offer, announced))
        .await
        .unwrap();
    assert!(remote.answered(
        hash,
        &tracker,
        Remote {
            peer: ours,
            id: offer.id,
            description: Description::parse(&answer.encode(), true).unwrap(),
        }
    ));
    let opened = |metrics: Vec<(&str, u64)>| channels_opened(&metrics) == 1;
    let remote_metrics = || {
        remote
            .metrics()
            .into_iter()
            .map(|(k, n)| (k.name(), n))
            .collect::<Vec<_>>()
    };
    while !opened(b.webrtc_metrics()) || !opened(remote_metrics()) {
        tokio::task::yield_now().await;
    }
    remote.finish(hash);
    while endpoint.refusal(hash, announced) == Some(Refusal::Engaged) {
        tokio::task::yield_now().await;
    }
    assert_eq!(endpoint.refusal(hash, announced), Some(Refusal::Failed));
    assert!(!endpoint.permits(hash, announced));
    assert!(endpoint.permits(hash, Id20::new([8; 20])));
    let offerer = a.rtc.as_ref().unwrap();
    offerer
        .prepare(hash, rtc_peer_id(a.identity().peer_id))
        .await
        .unwrap();
    let again = offerer.offers(hash, &tracker, 1).unwrap().pop().unwrap();
    assert!(
        endpoint
            .receive_offer(hash, &tracker, as_offer(&again, announced))
            .await
            .is_none()
    );
    let metrics: HashMap<_, _> = b.webrtc_metrics().into_iter().collect();
    assert_eq!(metrics["setups_started"], 1);
    assert_eq!(metrics["setup_peer_failed"], 1);
    a.stop().await;
    b.stop().await;
}

// The far end revokes its offer before it is answered, so it never answers
// a check. The setup ends by the silent setup rule after 10 seconds.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_whose_setup_heard_nothing_gets_no_new_setup() {
    use crate::{rtc::RtcEndpoint, webtorrent::Refusal};
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let wire = Wire::new(None);
    let a = session(&left, &wire, 1, Mode::Dedicated).await;
    let b = session(&right, &wire, 2, Mode::Dedicated).await;
    let transfer = Transfer::new("silent", &a, &b).await;
    let hash = transfer.seed.info_hash();
    let (silent, stopped) = (Id20::new([7; 20]), Id20::new([9; 20]));
    let tracker = "wss://tracker.invalid".parse().unwrap();
    let local = IpAddr::from([11, 0, 0, 1]);
    let endpoint = crate::webtorrent::Endpoint::new(
        Arc::new(Route {
            local,
            public: local,
            mapping: None,
            wire: wire.clone(),
        }),
        None,
        String::new(),
        None,
    );
    endpoint.attach(&a);
    endpoint.watch_udp(tokio::sync::watch::channel(crate::tracker::ToldPorts::both(None)).1);
    endpoint
        .prepare(hash, rtc_peer_id(a.identity().peer_id))
        .await
        .unwrap();
    let far = b.rtc.as_ref().unwrap();
    let far_id = rtc_peer_id(b.identity().peer_id);
    // An offer whose sender has forgotten it.
    let forgotten = || async {
        far.prepare(hash, far_id).await.unwrap();
        let offer = far.offers(hash, &tracker, 1).unwrap().pop().unwrap();
        far.end(hash);
        offer
    };
    let offer = forgotten().await;
    assert!(
        endpoint
            .receive_offer(hash, &tracker, as_offer(&offer, silent))
            .await
            .is_some()
    );
    while endpoint.refusal(hash, silent) == Some(Refusal::Engaged) {
        tokio::task::yield_now().await;
    }
    assert_eq!(endpoint.refusal(hash, silent), Some(Refusal::Failed));
    assert!(!endpoint.permits(hash, silent));
    let again = forgotten().await;
    assert!(
        endpoint
            .receive_offer(hash, &tracker, as_offer(&again, silent))
            .await
            .is_none()
    );
    let metrics: HashMap<_, _> = endpoint
        .metrics()
        .into_iter()
        .map(|(k, n)| (k.name(), n))
        .collect();
    assert_eq!(metrics["setups_started"], 1);
    assert_eq!(metrics["setup_peer_failed"], 1);

    // A setup this side ends is not held against the peer.
    let offer = forgotten().await;
    assert!(
        endpoint
            .receive_offer(hash, &tracker, as_offer(&offer, stopped))
            .await
            .is_some()
    );
    let memory = endpoint.memory(hash).unwrap();
    assert_eq!(memory(stopped), Some(Refusal::Engaged));
    endpoint.finish(hash);
    while memory(stopped) == Some(Refusal::Engaged) {
        tokio::task::yield_now().await;
    }
    assert_eq!(memory(stopped), None);
    assert_eq!(memory(silent), Some(Refusal::Failed));
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_closes_after_the_handshake_is_not_skipped() {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let wire = Wire::new(None);
    let a = session(&left, &wire, 1, Mode::Shared).await;
    let b = session(&right, &wire, 2, Mode::Shared).await;
    // Two downloaders with nothing to trade keep the channel open.
    let torrent = TestTorrent::new("checked", 65536, 16384).await.unwrap();
    let one = add(&a, &torrent, &MemoryStorageFactory::default()).await;
    let two = add(&b, &torrent, &MemoryStorageFactory::default()).await;
    let hash = one.info_hash();
    let announced = Id20::new([7; 20]);
    let endpoint = b.rtc.as_ref().unwrap();
    relay(&a, &b, hash, false, None, Some(announced))
        .await
        .unwrap();
    while !two
        .peers()
        .iter()
        .any(|peer| peer.connection == crate::ConnectionKind::Rtc)
    {
        tokio::task::yield_now().await;
    }
    one.pause().unwrap();
    while endpoint.refusal(hash, announced) == Some(crate::webtorrent::Refusal::Engaged) {
        tokio::task::yield_now().await;
    }
    assert_eq!(endpoint.refusal(hash, announced), None);
    assert!(endpoint.permits(hash, announced));
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_torrents_on_one_route_pair_use_distinct_dtls_paths() {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let shared = ([11, 0, 0, 2], 6881).into();
    let wire = Wire::new(Some(shared));
    let a = session(&left, &wire, 1, Mode::Shared).await;
    let b = session(&right, &wire, 2, Mode::Shared).await;
    let first = Transfer::new("forward", &a, &b).await;
    let second = Transfer::new("reverse", &b, &a).await;
    assert_eq!(
        exchange(&a, &b, first.seed.info_hash(), false, None).await,
        Some(shared)
    );
    wire.held.notified().await;
    let other = exchange(&a, &b, second.seed.info_hash(), false, None)
        .await
        .unwrap();
    assert_ne!(other.port(), shared.port());
    wire.release.add_permits(1);
    tokio::join!(first.verify(), second.verify());
    a.stop().await;
    b.stop().await;
}

#[tokio::test]
async fn lifecycle_pause_revokes_a_preparation_queued_behind_another_bind() {
    let dir = TempDir::new().unwrap();
    let wire = Wire::new(None);
    let session = session(&dir, &wire, 1, Mode::Dedicated).await;
    let first = TestTorrent::new("binding", 32768, 16384).await.unwrap();
    let second = TestTorrent::new("queued", 65536, 16384).await.unwrap();
    let first = add(&session, &first, &MemoryStorageFactory::default()).await;
    let second = add(&session, &second, &MemoryStorageFactory::default()).await;
    let endpoint = session.rtc.as_ref().unwrap();
    let id = rtc_peer_id(session.identity().peer_id);
    wire.gate_bind
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let mut binding = endpoint.prepare(first.info_hash(), id);
    assert!(futures::poll!(&mut binding).is_pending());
    let mut queued = endpoint.prepare(second.info_hash(), id);
    assert!(futures::poll!(&mut queued).is_pending());
    session.pause(&second).await.unwrap();
    wire.release.add_permits(1);
    binding.await.unwrap();
    assert_eq!(queued.await, Err(crate::rtc::Unavailable::Moved));
    endpoint.finish(first.info_hash());
    assert!(endpoint.capacity().is_none());
    session.stop().await;
}

#[tokio::test]
async fn lifecycle_one_datagram_error_keeps_the_reader_and_its_offers() {
    let dir = TempDir::new().unwrap();
    let wire = Wire::new(None);
    let session = session(&dir, &wire, 1, Mode::Dedicated).await;
    let torrent = TestTorrent::new("recover", 32768, 16384).await.unwrap();
    let handle = add(&session, &torrent, &MemoryStorageFactory::default()).await;
    let hash = handle.info_hash();
    let endpoint = session.rtc.as_ref().unwrap();
    let tracker = "wss://tracker.invalid".parse().unwrap();
    endpoint
        .prepare(hash, rtc_peer_id(session.identity().peer_id))
        .await
        .unwrap();
    let offer = endpoint.offers(hash, &tracker, 1).unwrap().pop().unwrap();
    let addr = offer.description.candidates[0].address;
    let tx = wire.ports.lock()[&addr].tx.clone();
    tx.try_send((vec![0; 1600], addr)).unwrap();
    tx.try_send((vec![23], addr)).unwrap();
    tokio::select! {
        _ = wire.held.notified() => {}
        _ = tx.closed() => panic!("one datagram ended the route"),
    }
    assert!(endpoint.capacity().is_some());
    assert!(
        endpoint
            .signalling()
            .take(hash, &tracker, offer.id)
            .is_some()
    );
    session.stop().await;
}

#[tokio::test]
async fn the_dedicated_socket_takes_only_stun_and_dtls() {
    let dir = TempDir::new().unwrap();
    let wire = Wire::new(None);
    let session = session(&dir, &wire, 1, Mode::Dedicated).await;
    let torrent = TestTorrent::new("classify", 32768, 16384).await.unwrap();
    let handle = add(&session, &torrent, &MemoryStorageFactory::default()).await;
    let hash = handle.info_hash();
    let endpoint = session.rtc.as_ref().unwrap();
    let tracker = "wss://tracker.invalid".parse().unwrap();
    endpoint
        .prepare(hash, rtc_peer_id(session.identity().peer_id))
        .await
        .unwrap();
    let offer = endpoint.offers(hash, &tracker, 1).unwrap().pop().unwrap();
    let addr = offer.description.candidates[0].address;
    // The socket's reader stops at encrypted data.
    wire.hold.set(addr).unwrap();
    let tx = wire.ports.lock()[&addr].tx.clone();
    let mut stun = vec![0, 1, 0, 0, 0x21, 0x12, 0xa4, 0x42];
    stun.extend([7; 12]);
    let mut no_cookie = stun.clone();
    no_cookie[4..8].fill(0);
    let mut wrong_length = stun.clone();
    wrong_length[3] = 4;
    for packet in [no_cookie, wrong_length, vec![1; 20], stun] {
        tx.try_send((packet, addr)).unwrap();
    }
    // The reader takes datagrams in order. It has classified all four
    // when it stops at the marker, before classifying that.
    tx.try_send((vec![23, 0], addr)).unwrap();
    wire.held.notified().await;
    let metrics: HashMap<_, _> = session.webrtc_metrics().into_iter().collect();
    assert_eq!(metrics["datagrams_received"], 1);
    wire.release.add_permits(1);
    session.stop().await;
}

#[tokio::test]
async fn lifecycle_shared_dht_reader_loss_revokes_udp_readiness() {
    use crate::rtc::RtcEndpoint;
    let dir = TempDir::new().unwrap();
    let wire = Wire::new(None);
    let session = session(&dir, &wire, 1, Mode::Dedicated).await;
    let torrent = TestTorrent::new("shared", 32768, 16384).await.unwrap();
    let handle = add(&session, &torrent, &MemoryStorageFactory::default()).await;
    let hash = handle.info_hash();
    let id = rtc_peer_id(session.identity().peer_id);
    let addr: SocketAddr = "11.0.0.1:6881".parse().unwrap();
    let factory = Arc::new(Route {
        local: addr.ip(),
        public: addr.ip(),
        mapping: None,
        wire: wire.clone(),
    });
    let (shared, reader) =
        crate::webtorrent::Shared::over_dht(factory.bind_udp(addr).await.unwrap());
    let endpoint = crate::webtorrent::Endpoint::new(factory, Some(shared), String::new(), None);
    endpoint.attach(&session);
    endpoint.watch_udp(tokio::sync::watch::channel(crate::tracker::ToldPorts::both(None)).1);
    endpoint.prepare(hash, id).await.unwrap();
    assert!(endpoint.capacity().is_some());
    assert!(wire.ports.lock().remove(&addr).is_some());
    assert_eq!(
        reader.recv_from(&mut [0; 16]).await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    assert!(endpoint.capacity().is_none());
    assert_eq!(
        endpoint.prepare(hash, id).await,
        Err(crate::rtc::Unavailable::NoUdp)
    );
    session.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lost_datagram_socket_revokes_offers_before_rebinding() {
    let dir = TempDir::new().unwrap();
    let wire = Wire::new(None);
    let session = session(&dir, &wire, 1, Mode::Dedicated).await;
    let torrent = TestTorrent::new("rebind", 32768, 16384).await.unwrap();
    let handle = add(&session, &torrent, &MemoryStorageFactory::default()).await;
    let hash = handle.info_hash();
    let endpoint = session.rtc.as_ref().unwrap();
    let tracker = "wss://tracker.invalid".parse().unwrap();
    endpoint
        .prepare(hash, rtc_peer_id(session.identity().peer_id))
        .await
        .unwrap();
    let old = endpoint.offers(hash, &tracker, 1).unwrap().pop().unwrap();
    let addr = old.description.candidates[0].address;
    assert!(wire.ports.lock().remove(&addr).is_some());
    while endpoint.capacity().is_some() {
        tokio::task::yield_now().await;
    }
    endpoint
        .prepare(hash, rtc_peer_id(session.identity().peer_id))
        .await
        .unwrap();
    assert!(endpoint.signalling().take(hash, &tracker, old.id).is_none());
    assert_eq!(endpoint.offers(hash, &tracker, 1).unwrap().len(), 1);
    session.stop().await;
}

#[tokio::test]
async fn a_transient_bind_failure_has_one_retry_for_the_route() {
    use std::time::Duration;

    let dir = TempDir::new().unwrap();
    let wire = Wire::new(None);
    let session = session(&dir, &wire, 1, Mode::Dedicated).await;
    let first = TestTorrent::new("first", 32768, 16384).await.unwrap();
    let second = TestTorrent::new("second", 65536, 16384).await.unwrap();
    let first = add(&session, &first, &MemoryStorageFactory::default()).await;
    let second = add(&session, &second, &MemoryStorageFactory::default()).await;
    let endpoint = session.rtc.as_ref().unwrap();
    let id = rtc_peer_id(session.identity().peer_id);
    tokio::time::pause();
    wire.fail_next_bind
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        endpoint.prepare(first.info_hash(), id).await,
        Err(crate::rtc::Unavailable::NoUdp)
    );
    let mut early = endpoint.wait_for_udp();
    assert!(futures::poll!(&mut early).is_pending());
    tokio::time::advance(Duration::from_secs(15)).await;
    // Another torrent cannot start a bind while this route is backing off.
    assert_eq!(
        endpoint.prepare(second.info_hash(), id).await,
        Err(crate::rtc::Unavailable::NoUdp)
    );
    let mut late = endpoint.wait_for_udp();
    assert!(futures::poll!(&mut late).is_pending());
    tokio::time::advance(Duration::from_secs(15)).await;
    early.await;
    assert!(futures::poll!(&mut late).is_ready());
    endpoint.prepare(second.info_hash(), id).await.unwrap();
    endpoint.prepare(first.info_hash(), id).await.unwrap();
    assert!(endpoint.capacity().is_some());
    session.stop().await;
}

// With no uTP socket to share, WebRTC runs on the DHT's: only then does the
// DHT's socket hold the peers' receive windows.
#[tokio::test(flavor = "multi_thread")]
async fn the_dht_socket_webrtc_shares_is_bound_with_its_receive_buffer() {
    let local = IpAddr::from([11, 0, 0, 1]);
    for webrtc in [true, false] {
        let dir = TempDir::new().unwrap();
        let wire = Wire::new(None);
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                webrtc,
                stun_server: String::new(),
                socket_factory: Arc::new(Route {
                    local,
                    public: local,
                    mapping: None,
                    wire: wire.clone(),
                }),
                dht: Some(crate::DhtSessionConfig {
                    bootstrap_addrs: Some(Vec::new()),
                    port: Some(6900),
                    persistence: None,
                }),
                ipv4_only: true,
                ..isolated_session_opts(false)
            },
        )
        .await
        .unwrap();
        let dht = SocketAddr::new(local, 6900);
        assert!(wire.ports.lock().contains_key(&dht));
        let limit = crate::connection_slots::DEFAULT_CONNECTIONS_LIMIT;
        let asked = webrtc.then_some((dht, limit << 20));
        assert_eq!(*wire.buffered.lock(), asked.into_iter().collect());
        session.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sessions_without_utp_transfer_on_their_own_routed_sockets() {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let wire = Wire::new(None);
    let a = session(&left, &wire, 1, Mode::Dedicated).await;
    let b = session(&right, &wire, 2, Mode::Dedicated).await;
    let transfer = Transfer::new("dedicated", &b, &a).await;
    for session in [&a, &b] {
        assert!(!session.uses_utp());
        assert_eq!(session.listen_addr(), None);
    }
    let before: HashSet<_> = wire.ports.lock().keys().copied().collect();
    let reached = exchange(&a, &b, transfer.seed.info_hash(), false, None)
        .await
        .unwrap();
    transfer.verify().await;
    for session in [&a, &b] {
        let metrics: HashMap<_, _> = session.webrtc_metrics().into_iter().collect();
        for name in [
            "setups_started",
            "datagrams_received",
            "datagrams_sent",
            "udp_bytes_received",
            "udp_bytes_sent",
            "udp_sockets",
            "stream_bytes_received",
            "stream_bytes_sent",
        ] {
            assert!(metrics.get(name).is_some_and(|n| *n > 0), "{name}");
        }
        assert_eq!(metrics["setups_started"], 1);
        assert_eq!(
            metrics["channels_opened_offerer"] + metrics["channels_opened_answerer"],
            1
        );
        let pools = session.webrtc_pools();
        assert!(
            pools
                .iter()
                .any(|pool| pool.name == "receive" && pool.limit > 0)
        );
        assert!(pools.iter().all(|pool| pool.used <= pool.limit));
    }
    let after: HashSet<_> = wire.ports.lock().keys().copied().collect();
    let added: HashSet<_> = after.difference(&before).copied().collect();
    assert_eq!(added.len(), 2);
    // Each asked for room for a full receive window from every connection.
    let window = 1 << 20;
    let limit = crate::connection_slots::DEFAULT_CONNECTIONS_LIMIT;
    assert_eq!(
        *wire.buffered.lock(),
        added.iter().map(|addr| (*addr, limit * window)).collect()
    );
    assert!(added.contains(&reached));
    assert_eq!(reached.ip(), IpAddr::from([11, 0, 0, 2]));
    assert!(
        added
            .iter()
            .any(|addr| addr.ip() == IpAddr::from([11, 0, 0, 1]))
    );
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_shared_socket_and_four_extras_decline_a_sixth_identical_peer_address() {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    // All six offers have the same source address. Hold application data
    // there so no transfer can finish and free a socket during negotiation.
    let wire = Wire::new(Some(([11, 0, 0, 1], 6881).into()));
    let a = session(&left, &wire, 1, Mode::Shared).await;
    let b = session(&right, &wire, 2, Mode::Shared).await;
    let mut transfers = Vec::new();
    for n in 0..6 {
        transfers.push(Transfer::new(&format!("pair_{n}"), &a, &b).await);
    }
    let bindings = wire.ports.lock().len();
    let mut paths = HashSet::new();
    for transfer in &transfers[..5] {
        let path = exchange(&a, &b, transfer.seed.info_hash(), false, None)
            .await
            .unwrap();
        assert!(paths.insert(path));
    }
    assert!(paths.contains(&b.listen_addr().unwrap()));
    assert_eq!(
        exchange(&a, &b, transfers[5].seed.info_hash(), false, None).await,
        None
    );
    assert_eq!(wire.ports.lock().len(), bindings + 4);
    let metrics: HashMap<_, _> = b.webrtc_metrics().into_iter().collect();
    assert_eq!(metrics["address_route"], 5);
    assert_eq!(metrics["ended_port_unavailable"], 1);
    wire.release.add_permits(1);
    futures::future::join_all(transfers[..5].iter().map(Transfer::verify)).await;
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn peer_reflexive_offer_behind_nat_skips_the_blocked_first_candidate() {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let wire = Wire::new(None);
    wire.block_first_check
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let a = session(&left, &wire, 1, Mode::BehindNat).await;
    let b = session(&right, &wire, 2, Mode::Shared).await;
    let transfer = Transfer::new("nat", &b, &a).await;
    let denied = Ipv4Addr::new(11, 0, 0, 3);
    let blocked = SocketAddr::from((denied, 6881));
    a.set_ip_filter(crate::IpFilter {
        blocked: Arc::new(crate::IpRanges::new(
            std::iter::once(denied..Ipv4Addr::new(11, 0, 0, 4)),
            [],
        )),
        no_privileged_ports: true,
        trackers: true,
    });
    let reached = exchange(&a, &b, transfer.seed.info_hash(), true, Some(blocked))
        .await
        .unwrap();
    transfer.verify().await;
    assert!(packets_dropped(&a) >= 1);
    // The NAT records even unsuccessful attempts. The forbidden address
    // never receives a check, even though it had highest priority.
    let outside = SocketAddr::from(([11, 0, 0, 1], 6881));
    // STUN and application data leave through the same socket, without
    // a per-packet traffic class override.
    for kind in [0, 23] {
        assert!(wire.sent.lock().contains(&(outside, kind)));
    }
    assert_eq!(
        wire.ports.lock()[&outside].contacts,
        Some(HashSet::from([reached]))
    );
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn answering_first_and_offering_later_use_one_torrent_identity() {
    let dir = TempDir::new().unwrap();
    let session = session(&dir, &Wire::new(None), 1, Mode::Shared).await;
    let torrent = TestTorrent::new("identity", 32768, 16384).await.unwrap();
    let handle = add(&session, &torrent, &MemoryStorageFactory::default()).await;
    let hash = handle.info_hash();
    let endpoint = session.rtc.as_ref().unwrap();
    let tracker = "wss://tracker.invalid".parse().unwrap();
    endpoint
        .prepare(hash, rtc_peer_id(session.identity().peer_id))
        .await
        .unwrap();
    // The first announce had no room for local offers.
    let incoming = Remote {
        peer: Id20::new([2; 20]),
        id: Id20::new([3; 20]),
        description: Description::local([4; 24], [5; 32], None, &[]),
    };
    let answer = endpoint
        .receive_offer(hash, &tracker, incoming)
        .await
        .unwrap();
    let offer = endpoint.offers(hash, &tracker, 1).unwrap().pop().unwrap();
    assert_eq!(answer.fingerprint, offer.description.fingerprint);
    session.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn setup_limit_is_per_torrent_and_removal_revokes_outstanding_offers() {
    let dir = TempDir::new().unwrap();
    let session = session(&dir, &Wire::new(None), 1, Mode::Shared).await;
    let add_one = async |name: &str| {
        let torrent = TestTorrent::new(name, 32768, 16384).await.unwrap();
        add(&session, &torrent, &MemoryStorageFactory::default()).await
    };
    let mut hybrid =
        crate::core::v2_test_torrent::TestTorrent::new(vec![("full", vec![1; 32768])], 16384);
    hybrid.hybrid = true;
    let first = session
        .add_torrent(
            AddTorrent::from_bytes(hybrid.torrent_bytes()),
            Some(AddTorrentOptions {
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    first.wait_until_initialized().await.unwrap();
    let other = add_one("available").await;
    let endpoint = session.rtc.as_ref().unwrap();
    let local = rtc_peer_id(session.identity().peer_id);
    let hash = first.info_hash();
    let alternate = first.info_hashes().ids20().find(|h| *h != hash).unwrap();
    let tracker = "wss://tracker.invalid".parse().unwrap();
    endpoint.prepare(hash, local).await.unwrap();
    endpoint.prepare(other.info_hash(), local).await.unwrap();
    endpoint.prepare(alternate, local).await.unwrap();
    let offers = endpoint.offers(hash, &tracker, 11).unwrap();
    assert_eq!(offers.len(), 10);
    assert!(endpoint.offers(alternate, &tracker, 11).unwrap().is_empty());
    assert!(endpoint.offers(hash, &tracker, 11).unwrap().is_empty());

    // Each remote withholds its first check. These answers count as
    // setups independently of the unanswered offers in the other direction.
    let incoming = |id: u8| Remote {
        peer: Id20::new([id; 20]),
        id: Id20::new([id; 20]),
        description: Description::local([id; 24], [id; 32], None, &[]),
    };
    for id in 2..12 {
        let alias = if id == 2 { alternate } else { hash };
        let answer = endpoint
            .receive_offer(alias, &tracker, incoming(id))
            .await
            .unwrap();
        assert_eq!(answer.fingerprint, offers[0].description.fingerprint);
    }
    assert!(!endpoint.permits(hash, incoming(12).peer));
    assert!(!endpoint.permits(alternate, incoming(12).peer));
    assert!(
        endpoint
            .receive_offer(alternate, &tracker, incoming(12))
            .await
            .is_none()
    );
    assert!(
        endpoint
            .receive_offer(hash, &tracker, incoming(12))
            .await
            .is_none()
    );
    let independent = endpoint
        .receive_offer(other.info_hash(), &tracker, incoming(12))
        .await
        .unwrap();
    assert_ne!(independent.fingerprint, offers[0].description.fingerprint);

    session.delete(first.id().into(), false).await.unwrap();
    assert!(
        endpoint
            .signalling()
            .take(hash, &tracker, offers[0].id)
            .is_none()
    );
    assert!(
        endpoint
            .receive_offer(hash, &tracker, incoming(13))
            .await
            .is_none()
    );
    assert_eq!(
        endpoint.prepare(hash, local).await,
        Err(super::Unavailable::Moved)
    );
    assert!(endpoint.ready().is_ok());
    endpoint.end(other.info_hash());
    assert_eq!(endpoint.capacity(), None);

    // A fresh registration of a live torrent owns a fresh setup budget.
    endpoint.prepare(other.info_hash(), local).await.unwrap();
    assert_eq!(
        endpoint
            .offers(other.info_hash(), &tracker, 10)
            .unwrap()
            .len(),
        10
    );
    session.stop().await;
}
