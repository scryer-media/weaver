// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Both ends run the WebRTC driver. The exit forwards to one loopback
//! listener. Translate its addresses at the test socket boundary so ICE
//! still sees routable candidates and never needs an exception.

use super::*;
use crate::network::{Resolved, Resolver};
use std::{
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    time::Duration,
};
use weaver_tunnel::{
    endpoint::DatagramSocket as TunnelSocket,
    pipe::{self, Dialer, Naming, Resolution, Revocable},
    test_support::{
        TEST_PEER_ADDRESS, WireGuardTestPeer, WireGuardTestPeerOptions, loopback,
        proxy::ProxyServerDouble,
    },
    transport::{TransportKind, TransportProxy},
};

mod migration;
#[cfg(any(target_os = "macos", target_os = "linux"))]
mod traffic;

const NAME: &str = "origin.tunnel.test";
const CLIENT: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(
    Ipv4Addr::new(11, 0, 0, 1),
    5001,
));
const PEER: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(
    Ipv4Addr::new(11, 0, 0, 2),
    6881,
));
const STUN: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(TEST_PEER_ADDRESS, 3478));

#[tokio::test(flavor = "multi_thread")]
async fn wireguard_dns_and_datagrams_stay_inside_the_tunnel() {
    let listener = crate::test_support::loopback_udp().await;
    let peer = WireGuardTestPeer::start_with(WireGuardTestPeerOptions {
        udp_forward: Some((STUN.port(), listener.bind_addr())),
        ..Default::default()
    })
    .await;
    let budget = Duration::from_secs(30);
    let inner = Arc::new(loopback::egress(1, budget));
    let provider = Arc::new(
        weaver_tunnel::WireGuardTunnelProvider::new(
            peer.client_spec("1"),
            Arc::new(weaver_tunnel::NoopTunnelObserver),
        )
        .with_udp_factory(inner.clone()),
    );
    let hop = pipe::SessionHop {
        sockets: Default::default(),
        capacity: pipe::SessionCapacity::new(Arc::new(tokio::sync::Semaphore::new(1))),
        activity: Default::default(),
        id: 1,
        provider: provider.clone(),
        inner,
        transport: None,
        path: pipe::DialPath {
            egress: 1,
            ..Default::default()
        },
        endpoint: None,
        timeout: budget,
        naming: Naming::proxy_servers(
            vec![weaver_tunnel::dns::DnsServer::plain(
                TEST_PEER_ADDRESS.into(),
            )],
            weaver_tunnel::dns::Trust::AsSent,
        ),
        tunnel_dns: Vec::new(),
        resolver: Some(provider),
        forwarding: pipe::PortForwarding::None,
        failure: Default::default(),
    };
    transfer(Arc::new(hop), listener, STUN, None).await;
    assert!(peer.dns_queries().iter().any(|q| q == NAME));
    let log = peer.udp_forwarded();
    assert_eq!(log.len(), 1);
    let (source, seen) = log.iter().next().unwrap();
    assert_eq!(
        source.ip(),
        IpAddr::V4(weaver_tunnel::test_support::TEST_CLIENT_ADDRESS)
    );
    assert!(seen.datagrams > 512);
}

#[tokio::test(flavor = "multi_thread")]
async fn socks5_udp_associate_hides_the_host_and_leaves_names_at_the_exit() {
    let listener = crate::test_support::loopback_udp().await;
    let target = listener.bind_addr();
    let proxy = ProxyServerDouble::start_udp(None, false).await;
    transfer(socks(&proxy), listener, target, Some(&proxy)).await;
}

fn socks(proxy: &ProxyServerDouble) -> Arc<dyn Dialer> {
    let budget = Duration::from_secs(30);
    let hop = pipe::TransportHop::new(
        1,
        TransportProxy {
            kind: TransportKind::Socks5,
            host: proxy.addr.ip().to_string(),
            port: proxy.addr.port(),
            username: None,
            password: None,
        },
        Arc::new(loopback::egress(1, budget)),
        budget,
        Naming::Proxy,
        Arc::new(pipe::NamesSlot::new(pipe::Names::new(
            pipe::DnsChoice::System,
            None,
        ))),
        Default::default(),
    );
    Arc::new(hop)
}

async fn transfer(
    hop: Arc<dyn Dialer>,
    listener: Arc<dyn DatagramSocket>,
    target: SocketAddr,
    proxy: Option<&ProxyServerDouble>,
) {
    assert!(target == STUN || target.ip().is_loopback());
    let leg = Arc::new(Revocable::new(Arc::new(pipe::Fallback::new(vec![hop]))));
    let carrier = leg.clone().datagrams().unwrap();
    let socket = carrier.bind(([0, 0, 0, 0], 0).into()).await.unwrap();
    let names = Arc::new(Names(leg.clone(), Notify::new(), target == STUN));
    let outside = Arc::new(Outside {
        listener,
        relay: Mutex::new(None),
        bytes: Default::default(),
    });
    let left = TempDir::new().unwrap();
    let right = TempDir::new().unwrap();
    let a = endpoint(
        &left,
        Arc::new(Inside(socket.clone(), target)),
        Some(names.clone()),
        1,
    )
    .await;
    let b = endpoint(&right, outside.clone(), None, 2).await;
    let torrent = TestTorrent::new("through-exit", 1024 * 1024 + 119, 16384)
        .await
        .unwrap();
    let seed = add(
        &a,
        &torrent,
        &MemoryStorageFactory::holding(vec![torrent.content.clone()]),
    )
    .await;
    seed.wait_until_completed().await.unwrap();
    let storage = MemoryStorageFactory::default();
    let download = add(&b, &torrent, &storage).await;
    let hash = seed.info_hash();
    let rtc = a.rtc.as_ref().unwrap();
    b.rtc
        .as_ref()
        .unwrap()
        .prepare(hash, rtc_peer_id(download.shared().peer_id))
        .await
        .unwrap();
    rtc.prepare(hash, rtc_peer_id(seed.shared().peer_id))
        .await
        .unwrap();
    names.1.notified().await;
    if target == STUN {
        while !a.webrtc_metrics().contains(&("address_stun", 1)) {
            tokio::task::yield_now().await;
        }
    }
    let tracker = "wss://check.invalid".parse().unwrap();
    let outstanding = rtc.offers(hash, &tracker, 1).unwrap().pop().unwrap();
    let candidates: Vec<_> = outstanding
        .description
        .candidates
        .iter()
        .map(|c| c.address)
        .collect();
    assert_eq!(
        candidates,
        if target == STUN { vec![CLIENT] } else { vec![] }
    );
    assert_eq!(
        exchange(&a, &b, hash, target != STUN, None).await,
        Some(PEER)
    );
    download.wait_until_completed().await.unwrap();
    assert_eq!(storage.log.file_contents(0), torrent.content);
    assert!(outside.bytes.load(Relaxed) >= torrent.content.len());
    if let Some(proxy) = proxy {
        assert_eq!(
            outside.relay.lock().unwrap(),
            proxy.relay_outbound().expect("active SOCKS5 relay")
        );
    }
    leg.revoke();
    while rtc.capacity().is_some() {
        tokio::task::yield_now().await;
    }
    assert!(
        a.webrtc_metrics()
            .iter()
            .all(|(k, n)| !k.starts_with("address_") || *n == 0)
    );
    assert!(
        rtc.signalling()
            .take(hash, &tracker, outstanding.id)
            .is_none()
    );
    assert!(socket.send_to(b"revoked", target).await.is_err());
    assert!(carrier.bind(([0, 0, 0, 0], 0).into()).await.is_err());
    assert!(leg.resolve(NAME).await.is_err());
    a.stop().await;
    b.stop().await;
}

async fn endpoint(
    dir: &TempDir,
    io: Arc<dyn DatagramSocket>,
    resolver: Option<Arc<dyn Resolver>>,
    id: u8,
) -> Arc<Session> {
    endpoint_with_options(dir, io, resolver, id, isolated_session_opts(false)).await
}

async fn endpoint_with_options(
    dir: &TempDir,
    io: Arc<dyn DatagramSocket>,
    resolver: Option<Arc<dyn Resolver>>,
    id: u8,
    options: SessionOptions,
) -> Arc<Session> {
    let direct = resolver.is_none().then(|| io.bind_addr().ip());
    let factory = Arc::new(Factory(Mutex::new(None), direct));
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            webrtc: true,
            stun_server: if resolver.is_some() {
                format!("{NAME}:3478")
            } else {
                String::new()
            },
            resolver,
            socket_factory: factory.clone(),
            identity: Some(crate::Identity {
                peer_id: Id20::new([id; 20]),
                ..Default::default()
            }),
            connect: Some(crate::ConnectionOptions {
                enable_utp: Some(false),
                ..Default::default()
            }),
            ipv4_only: true,
            ..options
        },
    )
    .await
    .unwrap();
    *factory.0.lock() = Some(io);
    session
}

struct Factory(Mutex<Option<Arc<dyn DatagramSocket>>>, Option<IpAddr>);
impl SocketFactory for Factory {
    fn connect_tcp<'a>(
        &'a self,
        _: SocketAddr,
    ) -> BoxFuture<'a, io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
        panic!("UDP-only route")
    }
    fn listen_tcp<'a>(
        &'a self,
        _: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
        panic!("UDP-only route")
    }
    fn bind_udp<'a>(&'a self, _: SocketAddr) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(async {
            // Session startup binds a separate UDP tracker socket even
            // with trackers disabled. It must never read the RTC port.
            let rtc = self.0.lock().clone();
            Ok(match rtc {
                Some(socket) => socket,
                None => crate::test_support::loopback_udp().await,
            })
        })
    }
    fn source_toward(&self, to: SocketAddr) -> Option<io::Result<IpAddr>> {
        self.1.filter(|ip| ip.is_ipv4() == to.is_ipv4()).map(Ok)
    }
    fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
        None
    }
}

fn shared<'a, T>(f: impl Future<Output = T> + Send + 'a) -> BoxFuture<'a, T> {
    let mut task = Mutex::new(Box::pin(f));
    Box::pin(std::future::poll_fn(move |cx| {
        task.get_mut().as_mut().poll(cx)
    }))
}

struct Names(Arc<Revocable>, Notify, bool);
impl Resolver for Names {
    fn resolve<'a>(&'a self, host: &'a str, port: u16) -> BoxFuture<'a, io::Result<Resolved>> {
        shared(async move {
            assert_eq!((host, port), (NAME, 3478));
            let resolution = self.0.resolve(host).await.unwrap();
            let found = match resolution {
                Resolution::Unresolved => {
                    assert!(!self.2);
                    Resolved::AtExit
                }
                Resolution::Addresses(ips) => {
                    assert!(self.2);
                    assert_eq!(ips, [STUN.ip()]);
                    Resolved::Addresses(vec![STUN])
                }
            };
            self.1.notify_one();
            Ok(found)
        })
    }
}

struct Inside(Arc<dyn TunnelSocket>, SocketAddr);
impl DatagramSocket for Inside {
    // Even a globally routable host address cannot be an exit candidate.
    fn bind_addr(&self) -> SocketAddr {
        ([11, 0, 0, 9], 7001).into()
    }
    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, io::Result<(usize, SocketAddr)>> {
        shared(async move {
            let (n, from) = self.0.recv_from(buf).await?;
            assert_eq!(from, self.1);
            Ok((
                n,
                if buf[..n].starts_with(&[1, 1, 0, 12]) {
                    STUN
                } else {
                    PEER
                },
            ))
        })
    }
    fn send_to<'a>(&'a self, buf: &'a [u8], to: SocketAddr) -> BoxFuture<'a, io::Result<usize>> {
        shared(async move {
            assert!(to == PEER || (to == STUN && self.1 == STUN));
            self.0.send_to(buf, self.1).await?;
            Ok(buf.len())
        })
    }
    fn poll_send_to(
        &self,
        _: &mut Context<'_>,
        _: &[u8],
        _: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        unreachable!()
    }
    fn link_mtu(&self) -> Option<u16> {
        self.0.link_mtu()
    }
}

struct Outside {
    listener: Arc<dyn DatagramSocket>,
    relay: Mutex<Option<SocketAddr>>,
    bytes: AtomicUsize,
}

impl DatagramSocket for Outside {
    fn bind_addr(&self) -> SocketAddr {
        PEER
    }
    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, io::Result<(usize, SocketAddr)>> {
        Box::pin(async move {
            loop {
                let (n, relay) = self.listener.recv_from(buf).await?;
                assert!(relay.ip().is_loopback());
                assert_eq!(*self.relay.lock().get_or_insert(relay), relay);
                if n == 20 && buf[..4] == [0, 1, 0, 0] {
                    let mut reply = buf[..20].to_vec();
                    reply[..4].copy_from_slice(&[1, 1, 0, 12]);
                    reply.extend([0, 1, 0, 8, 0, 1, 0x13, 0x89, 11, 0, 0, 1]);
                    self.listener.send_to(&reply, relay).await?;
                    continue;
                }
                if buf[0] == 23 {
                    self.bytes.fetch_add(n, Relaxed);
                }
                return Ok((n, CLIENT));
            }
        })
    }
    fn send_to<'a>(&'a self, buf: &'a [u8], to: SocketAddr) -> BoxFuture<'a, io::Result<usize>> {
        Box::pin(async move {
            assert_eq!(to, CLIENT);
            let relay = *self.relay.lock();
            if let Some(relay) = relay {
                self.listener.send_to(buf, relay).await?;
            }
            Ok(buf.len())
        })
    }
    fn poll_send_to(
        &self,
        _: &mut Context<'_>,
        _: &[u8],
        _: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        unreachable!()
    }
}
