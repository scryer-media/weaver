// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The test dials its own loopback fixtures.

use std::{collections::HashMap, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use weaver_nntp::{BlockingNntpConnection, ServerConfig, commands::Command};
use weaver_tunnel::{
    NoopTunnelObserver, SshTunnelProvider, TunnelProvider, TunnelStream, WireGuardTunnelProvider,
    bridge::Bridge,
    test_support::{
        SshServerDouble, SshServerOptions, TEST_PEER_ADDRESS, WireGuardTestPeer,
        WireGuardTestPeerOptions, http3::Http3ServerDouble, proxy::ProxyServerDouble, spec_for,
    },
    transport::{TransportKind, TransportProxy},
};

// An HTTP CONNECT or SOCKS5 proxy fixture on loopback, reached at its
// address and asked for each destination.
struct LoopbackProxy {
    proxy: TransportProxy,
    at: SocketAddr,
}
#[async_trait::async_trait]
impl TunnelProvider for LoopbackProxy {
    fn kind(&self) -> Option<weaver_tunnel::metrics::TunnelKind> {
        Some(self.proxy.kind.tunnel_kind())
    }
    async fn dial(
        &self,
        host: &str,
        port: u16,
    ) -> Result<Box<dyn TunnelStream>, weaver_tunnel::TunnelError> {
        let mut stream = weaver_tunnel::test_support::loopback::connect(self.at)
            .await
            .map_err(|error| weaver_tunnel::HopFault::Above(error.into()).engine())?;
        self.proxy.negotiate(&mut stream, host, port).await?;
        Ok(Box::new(stream))
    }
    fn describe(&self) -> String {
        format!("loopback proxy {}", self.at)
    }
}

struct BridgeDialer(Arc<weaver_tunnel::bridge::Bridge>);
#[async_trait::async_trait]
impl weaver_tunnel::pipe::Dialer for BridgeDialer {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }
    async fn dial(
        &self,
        target: &weaver_tunnel::pipe::Target,
    ) -> Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
        let (stream, outcome) = self
            .0
            .dial(&target.host, target.port)
            .await
            .map_err(weaver_tunnel::pipe::DialError::Egress)?;
        Ok(weaver_tunnel::pipe::Dialed {
            stream: weaver_tunnel::pipe::DialedStream::Tunnel(Box::new(stream)),
            outcome,
            path: Default::default(),
            peer: None,
            source: None,
            setup: None,
            read_mark: None,
        })
    }
    fn budget(&self) -> Duration {
        self.0.connect_timeout
    }
    fn describe(&self) -> String {
        "fixture bridge".into()
    }
}
fn bridge_dialer(
    bridge: Arc<weaver_tunnel::bridge::Bridge>,
) -> Arc<weaver_nntp::route_dialer::RouteDialer> {
    Arc::new(weaver_nntp::route_dialer::RouteDialer {
        inner: Arc::new(BridgeDialer(bridge)),
        plan: None,
        egress_controls: Arc::new(weaver_nntp::transfer::ServerTransferRegistry::with_scope(
            weaver_nntp::transfer::TransferScope::Egress,
        )),
        runtime: tokio::runtime::Handle::current(),
        server: 0,
        direction: Default::default(),
    })
}

struct Origin {
    addr: SocketAddr,
    ca: PathBuf,
    task: tokio::task::JoinHandle<()>,
    stalled: Arc<tokio::sync::Notify>,
}
impl Drop for Origin {
    fn drop(&mut self) {
        self.task.abort();
        let _ = std::fs::remove_file(&self.ca);
    }
}
impl Origin {
    async fn start(implicit: bool) -> Self {
        let cert = rcgen::generate_simple_self_signed(vec!["provider.invalid".into()]).unwrap();
        let config = tokio_rustls::rustls::ServerConfig::builder_with_provider(Arc::new(
            tokio_rustls::rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.cert.der().clone()],
            tokio_rustls::rustls::pki_types::PrivatePkcs8KeyDer::from(
                cert.signing_key.serialize_der(),
            )
            .into(),
        )
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ca = std::env::temp_dir().join(format!(
            "weaver-proxy-ca-{}-{}.pem",
            std::process::id(),
            addr.port()
        ));
        std::fs::write(&ca, cert.cert.pem()).unwrap();
        let body_attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut complete = b"222 1 <retry@fixture>\r\n".to_vec();
        weaver_yenc::encode(b"complete", &mut complete, 128, "fixture.bin").unwrap();
        complete.extend_from_slice(b".\r\n");
        let complete = Arc::new(complete);
        let stalled = Arc::new(tokio::sync::Notify::new());
        let stalled_for_task = stalled.clone();
        let task = tokio::spawn(async move {
            let mut tasks = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((stream,_)) = accepted else { break; }; let acceptor = acceptor.clone();
                        let body_attempts = body_attempts.clone();
                        let complete = complete.clone();
                        let stalled = stalled_for_task.clone();
                        tasks.spawn(async move {
                            let stream: Box<dyn TunnelStream> = Box::new(stream);
                            let mut stream: Box<dyn TunnelStream> = if implicit { match acceptor.accept(stream).await { Ok(tls) => Box::new(tls), Err(_) => return } } else { stream };
                            if stream.write_all(b"200 fixture ready\r\n").await.is_err() { return; }
                            loop {
                                let mut line = Vec::new();
                                while line.len() < 1024 {
                                    let Ok(byte) = stream.read_u8().await else { return; }; line.push(byte); if byte == b'\n' { break; }
                                }
                                let line = String::from_utf8_lossy(&line);
                                let response: &[u8] = if line.starts_with("AUTHINFO USER") { b"381 password required\r\n" }
                                    else if line.starts_with("AUTHINFO PASS") { b"281 authenticated\r\n" }
                                    else if line.starts_with("CAPABILITIES") { b"101 capabilities\r\nVERSION 2\r\nPIPELINING\r\n.\r\n" }
                                    else if line.starts_with("DATE") { b"111 20260907120000\r\n" }
                                    else if line.starts_with("BODY <retry@fixture>") {
                                        if body_attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                                            let _ = stream.write_all(b"222 1 <retry@fixture>\r\n=ybegin line=128 size=8 name=fixture.bin\r\n").await;
                                            return;
                                        }
                                        complete.as_slice()
                                    }
                                    else if line.starts_with("BODY <stall@fixture>") {
                                        stalled.notify_one();
                                        std::future::pending::<()>().await;
                                        return;
                                    }
                                    else if line.starts_with("BODY") { b"430 missing article\r\n" }
                                    else if line.starts_with("QUIT") { let _=stream.write_all(b"205 goodbye\r\n").await; return; }
                                    else if line.starts_with("STARTTLS") {
                                        if stream.write_all(b"382 begin TLS\r\n").await.is_err() { return; }
                                        stream = match acceptor.accept(stream).await { Ok(tls) => Box::new(tls), Err(_) => return }; continue;
                                    } else { b"500 unsupported\r\n" };
                                if stream.write_all(response).await.is_err() { return; }
                            }
                        });
                    }
                    _ = tasks.join_next(), if !tasks.is_empty() => {}
                }
            }
        });
        Self {
            addr,
            ca,
            task,
            stalled,
        }
    }
}

enum Fixture {
    Standard(ProxyServerDouble),
    Http3(Http3ServerDouble),
    Ssh(SshServerDouble),
    WireGuard(WireGuardTestPeer),
}
async fn profile(kind: u8, destination: SocketAddr) -> (Fixture, Arc<dyn TunnelProvider>) {
    let observer = Arc::new(NoopTunnelObserver);
    let mapping = HashMap::from([
        (("provider.invalid".into(), destination.port()), destination),
        (("wrong.invalid".into(), destination.port()), destination),
    ]);
    match kind {
        0 | 1 => {
            let kind = if kind == 0 {
                TransportKind::HttpConnect
            } else {
                TransportKind::Socks5
            };
            let proxy =
                ProxyServerDouble::start(kind, Some(("user".into(), "password".into())), mapping)
                    .await;
            let provider = LoopbackProxy {
                proxy: TransportProxy {
                    kind,
                    host: proxy.addr.ip().to_string(),
                    port: proxy.addr.port(),
                    username: Some("user".into()),
                    password: Some("password".into()),
                },
                at: proxy.addr,
            };
            (Fixture::Standard(proxy), Arc::new(provider))
        }
        2 => {
            let proxy =
                SshServerDouble::start_with_destinations(SshServerOptions::default(), mapping)
                    .await;
            let spec = spec_for("nntp-test", &proxy.host(), proxy.port());
            (
                Fixture::Ssh(proxy),
                Arc::new(SshTunnelProvider::new(spec, observer)),
            )
        }
        4 => {
            let proxy = Http3ServerDouble::start(mapping).await;
            let provider = proxy.provider();
            (Fixture::Http3(proxy), provider)
        }
        3 => {
            let proxy = WireGuardTestPeer::start_for_downloads(
                WireGuardTestPeerOptions {
                    http_port: destination.port(),
                    names: HashMap::from([
                        ("provider.invalid".into(), vec![TEST_PEER_ADDRESS.into()]),
                        ("wrong.invalid".into(), vec![TEST_PEER_ADDRESS.into()]),
                    ]),
                    ..Default::default()
                },
                Some(destination),
                std::time::Duration::ZERO,
                true,
            )
            .await;
            let spec = proxy.client_spec("nntp-test");
            (
                Fixture::WireGuard(proxy),
                Arc::new(WireGuardTunnelProvider::new(spec, observer)),
            )
        }
        _ => panic!("unknown fixture kind"),
    }
}

async fn exercise(kind: u8, implicit: bool, starttls: bool) {
    let origin = Origin::start(implicit).await;
    let (fixture, provider) = profile(kind, origin.addr).await;
    let bridge = Bridge::start(
        &tokio::runtime::Handle::current(),
        provider.clone(),
        Duration::from_secs(5),
        ("fixture".into(), "bridge-secret".into()),
    )
    .unwrap();
    let config = ServerConfig {
        host: "provider.invalid".into(),
        port: origin.addr.port(),
        tls: implicit,
        starttls,
        username: Some("nntp-user".into()),
        password: Some("nntp-pass".into()),
        tls_ca_cert: Some(origin.ca.clone()),
        connect_timeout: Duration::from_secs(5),
        ..ServerConfig::new(bridge_dialer(bridge.clone()))
    };
    let blocking_config = config.clone();
    tokio::task::spawn_blocking(move || {
        let mut client = BlockingNntpConnection::connect(&blocking_config).unwrap();
        assert_eq!(
            client.remote_ip(),
            None,
            "the bridge is not the provider's IP"
        );
        assert_eq!(client.send_command(&Command::Date).unwrap().code.raw(), 111);
        assert!(client.stream_yenc_article("missing@fixture").is_err());
        client.quit().unwrap();
        // The server drops the first answer part-way: that connection's fetch
        // fails, and the partial body never becomes an article. The retry, on
        // a fresh connection, gets the whole one.
        let mut first = BlockingNntpConnection::connect(&blocking_config).unwrap();
        assert!(first.stream_yenc_article("retry@fixture").is_err());
        let mut retry = BlockingNntpConnection::connect(&blocking_config).unwrap();
        let recovered = retry.stream_yenc_article("retry@fixture").unwrap();
        assert_eq!(
            recovered.chunks.concat(),
            b"complete",
            "article retry must discard the partial first response"
        );
        retry.quit().unwrap();
    })
    .await
    .unwrap();
    if implicit {
        let mut wrong = config.clone();
        wrong.host = "wrong.invalid".into();
        let wrong_config = wrong.clone();
        assert!(
            tokio::task::spawn_blocking(move || {
                BlockingNntpConnection::connect(&wrong_config).is_err()
            })
            .await
            .unwrap(),
            "hostname checks use the original destination"
        );
        let certificate = weaver_nntp::tls::inspect_tls_name_mismatch_certificate_via(
            &wrong.host,
            wrong.port,
            Some(&origin.ca),
            &wrong.dialer,
        )
        .await
        .unwrap();
        assert!(
            certificate.is_some(),
            "certificate inspection follows the proxy"
        );
    }
    match &fixture {
        Fixture::Standard(proxy) => assert!(
            proxy
                .targets
                .lock()
                .unwrap()
                .iter()
                .any(|(host, _)| host == "provider.invalid")
        ),
        Fixture::Http3(proxy) => assert!(
            proxy
                .targets
                .lock()
                .unwrap()
                .iter()
                .any(|(host, _)| host == "provider.invalid")
        ),
        Fixture::Ssh(proxy) => assert!(
            proxy
                .forwarded_targets()
                .iter()
                .any(|(host, _)| host == "provider.invalid")
        ),
        Fixture::WireGuard(proxy) => assert!(
            proxy
                .dns_queries()
                .iter()
                .any(|host| host == "provider.invalid")
        ),
    }
    bridge.revoke().await;
    provider.shutdown().await;
    assert!(
        tokio::task::spawn_blocking(move || BlockingNntpConnection::connect(&config).is_err())
            .await
            .unwrap()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_connect_plain_tls_and_starttls() {
    for (tls, starttls) in [(false, false), (true, false), (false, true)] {
        exercise(0, tls, starttls).await;
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http3_plain_tls_and_starttls() {
    for (tls, starttls) in [(false, false), (true, false), (false, true)] {
        exercise(4, tls, starttls).await;
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn socks5_plain_tls_and_starttls() {
    for (tls, starttls) in [(false, false), (true, false), (false, true)] {
        exercise(1, tls, starttls).await;
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ssh_plain_tls_and_starttls() {
    for (tls, starttls) in [(false, false), (true, false), (false, true)] {
        exercise(2, tls, starttls).await;
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wireguard_plain_tls_and_starttls() {
    for (tls, starttls) in [(false, false), (true, false), (false, true)] {
        exercise(3, tls, starttls).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_routed_tls_read_obeys_timeout_and_revocation() {
    for (kind, revoke) in [(3, false), (3, true), (4, false), (4, true)] {
        let origin = Origin::start(true).await;
        let (_fixture, provider) = profile(kind, origin.addr).await;
        let bridge = Bridge::start(
            &tokio::runtime::Handle::current(),
            provider.clone(),
            Duration::from_secs(5),
            ("fixture".into(), "secret".into()),
        )
        .unwrap();
        let config = ServerConfig {
            host: "provider.invalid".into(),
            port: origin.addr.port(),
            tls: true,
            tls_ca_cert: Some(origin.ca.clone()),
            connect_timeout: Duration::from_secs(5),
            command_timeout: Duration::from_secs(if revoke { 30 } else { 1 }),
            ..ServerConfig::new(bridge_dialer(bridge.clone()))
        };
        let started = std::time::Instant::now();
        let mut client = tokio::task::spawn_blocking(move || {
            let mut client = BlockingNntpConnection::connect(&config).unwrap();
            client.send_command(&Command::Body(weaver_nntp::ArticleId::MessageId(
                "stall@fixture".into(),
            )))
        });
        // Either the server decrypts the request and deliberately sends no
        // reply, or the client ends first: its read may time out, or its
        // close may end the routed stream, before the server reads the
        // request. Waiting only for the server would wait forever then.
        let ended = tokio::select! {
            () = origin.stalled.notified() => None,
            ended = &mut client => Some(ended.unwrap()),
        };
        if revoke {
            assert!(
                ended.is_none(),
                "the client ended before the server held its request: {ended:?}"
            );
            bridge.revoke().await;
        }
        let result = match ended {
            Some(result) => result,
            None => client.await.unwrap(),
        };
        assert!(result.is_err());
        if !revoke {
            assert!(started.elapsed() >= Duration::from_millis(500));
        }
        bridge.revoke().await;
        provider.shutdown().await;
    }
}

// An opt-in local transport measurement; wall-clock rates are informational.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "local throughput measurement"]
async fn local_route_throughput() {
    const BYTES: usize = 16 * 1024 * 1024;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let sender = tokio::spawn(async move {
        let mut children = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                incoming = listener.accept() => {
                    let (mut socket, _) = incoming.unwrap();
                    children.spawn(async move {
                        let chunk = [0x5a; 65536];
                        for _ in 0..BYTES / chunk.len() { socket.write_all(&chunk).await.unwrap(); }
                        socket.shutdown().await.unwrap();
                    });
                }
                _ = children.join_next(), if !children.is_empty() => {}
            }
        }
    });
    async fn consume(stream: &mut dyn TunnelStream) -> f64 {
        let start = std::time::Instant::now();
        let mut count = 0;
        let mut buffer = [0; 65536];
        loop {
            let size = stream.read(&mut buffer).await.unwrap();
            if size == 0 {
                break;
            }
            assert!(buffer[..size].iter().all(|b| *b == 0x5a));
            count += size;
        }
        assert_eq!(count, BYTES);
        BYTES as f64 / 1048576.0 / start.elapsed().as_secs_f64()
    }
    for registered in [false, true] {
        let registry = weaver_nntp::revocation::SocketRegistry::default();
        let mut rates = Vec::new();
        for _ in 0..3 {
            let mut stream = weaver_tunnel::test_support::loopback::connect(addr)
                .await
                .unwrap();
            let _registration =
                registered.then(|| registry.track(socket2::SockRef::from(&stream)).unwrap());
            rates.push(consume(&mut stream).await);
        }
        rates.sort_by(f64::total_cmp);
        println!(
            "direct registered={registered}: {:.1} MiB/s median, verified {BYTES} bytes per sample",
            rates[1]
        );
    }
    for kind in 0..5 {
        let (_fixture, provider) = profile(kind, addr).await;
        let bridge = Bridge::start(
            &tokio::runtime::Handle::current(),
            provider.clone(),
            Duration::from_secs(10),
            ("fixture".into(), "bridge-secret".into()),
        )
        .unwrap();
        let mut rates = Vec::new();
        for _ in 0..3 {
            let mut stream = weaver_tunnel::test_support::loopback::connect(bridge.addr().unwrap())
                .await
                .unwrap();
            weaver_tunnel::transport::socks_connect(
                &mut stream,
                "provider.invalid",
                addr.port(),
                Some(bridge.credentials()),
            )
            .await
            .unwrap();
            rates.push(consume(&mut stream).await);
        }
        rates.sort_by(f64::total_cmp);
        println!(
            "{}: {:.1} MiB/s median, verified {BYTES} bytes per sample",
            [
                "HTTP CONNECT",
                "SOCKS5",
                "SSH",
                "WireGuard",
                "HTTP/3 CONNECT"
            ][kind as usize],
            rates[1]
        );
        bridge.revoke().await;
        provider.shutdown().await;
    }
    sender.abort();
    let _ = sender.await;
}
