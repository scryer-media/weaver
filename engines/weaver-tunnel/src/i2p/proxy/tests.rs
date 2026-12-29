// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::VecDeque;

use parking_lot::Mutex;
use tokio::io::DuplexStream;

use super::*;
use crate::TunnelProvider;
use crate::i2p::fixture::SamBridgeDouble;
use crate::i2p::session::{Caller, Fault, FirstBytes, NameFault};
use crate::i2p::{I2pLeg, I2pSessionOptions, I2pTunnelProvider, Peer, SamBridge};

const BROWSER: &str = "127.0.0.1:50000";
const GET: &str = "GET http://site.i2p/ HTTP/1.1\r\nHost: site.i2p\r\nConnection: close\r\n\r\n";
const PAGE: &str = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\npage";

// Answers every request alike, and records the credentials of each.
struct Admits {
    says: Admission,
    given: Mutex<Vec<Option<HeaderValue>>>,
}

impl Gate for Admits {
    fn admit(&self, _: SocketAddr, credentials: Option<&HeaderValue>) -> Admission {
        self.given.lock().push(credentials.cloned());
        self.says.clone()
    }
}

// Opens the streams it was given in turn, and records each site asked for.
#[derive(Default)]
struct Given {
    streams: Mutex<VecDeque<Result<DuplexStream, Unopened>>>,
    asked: Mutex<Vec<(String, u16)>>,
}

#[async_trait]
impl Sites for Given {
    async fn open(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, Unopened> {
        self.asked.lock().push((host.to_owned(), port));
        let stream = self.streams.lock().pop_front();
        stream
            .expect("a site the test gave no stream")
            .map(|stream| Box::new(stream) as Box<dyn TunnelStream>)
    }
}

struct Bench {
    proxy: Arc<Proxy>,
    gate: Arc<Admits>,
    sites: Arc<Given>,
}

fn reach(sites: Arc<dyn Sites>) -> Reach {
    Reach::new(sites, Slots::default())
}

fn bench(says: Admission) -> Bench {
    let gate = Arc::new(Admits {
        says,
        given: Mutex::default(),
    });
    let sites = Arc::new(Given::default());
    Bench {
        proxy: Proxy::new(gate.clone(), reach(sites.clone())),
        gate,
        sites,
    }
}

impl Bench {
    // The far end of the next site's stream.
    fn site(&self) -> DuplexStream {
        let (near, far) = tokio::io::duplex(64 * 1024);
        self.sites.streams.lock().push_back(Ok(near));
        far
    }

    fn browser(&self) -> DuplexStream {
        let (near, far) = tokio::io::duplex(64 * 1024);
        tokio::spawn(self.proxy.clone().carry_on(near, BROWSER.parse().unwrap()));
        far
    }

    // Everything the proxy answers `request` with.
    async fn asks(&self, request: &str) -> String {
        let mut browser = self.browser();
        browser.write_all(request.as_bytes()).await.unwrap();
        all(&mut browser).await
    }
}

async fn all<S: AsyncRead + Unpin>(stream: &mut S) -> String {
    let mut read = Vec::new();
    stream.read_to_end(&mut read).await.unwrap();
    String::from_utf8(read).unwrap()
}

async fn head<S: AsyncRead + Unpin>(stream: &mut S) -> String {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await.unwrap());
    }
    String::from_utf8(head).unwrap()
}

// What a site is sent, once it has answered with `answer`.
async fn answers(mut site: DuplexStream, answer: &str) -> String {
    let head = head(&mut site).await;
    site.write_all(answer.as_bytes()).await.unwrap();
    head
}

fn status(answer: &str) -> &str {
    answer
        .strip_prefix("HTTP/1.1 ")
        .and_then(|rest| rest.get(..3))
        .unwrap_or_else(|| panic!("no status in {answer:?}"))
}

#[tokio::test]
async fn whatever_is_no_plain_request_for_an_i2p_site_is_refused_with_nothing_opened() {
    let bench = bench(Admission::Granted);
    for (request, said) in [
        ("CONNECT site.i2p:443", Refusal::Connect),
        ("CONNECT example.com:443", Refusal::Connect),
        ("GET /", Refusal::NotProxied),
        ("OPTIONS *", Refusal::NotProxied),
        ("GET https://site.i2p/", Refusal::Scheme),
        ("GET ftp://site.i2p/", Refusal::Scheme),
        ("GET http://example.com/", Refusal::OffI2p),
        ("GET http://127.0.0.1/", Refusal::OffI2p),
        ("GET http://[::1]/", Refusal::OffI2p),
        ("GET http://localhost/", Refusal::OffI2p),
        ("GET http://site.i2p.example.com/", Refusal::OffI2p),
        ("CONNECT weaver-i2p-check.invalid:80", Refusal::Connect),
        ("GET https://weaver-i2p-check.invalid/", Refusal::Scheme),
        ("POST http://weaver-i2p-check.invalid/", Refusal::OffI2p),
        ("GET http://a.weaver-i2p-check.invalid/", Refusal::OffI2p),
    ] {
        // The host a header names has no say.
        let answer = bench
            .asks(&format!(
                "{request} HTTP/1.1\r\nHost: site.i2p\r\nConnection: close\r\n\r\n"
            ))
            .await;
        assert_eq!(status(&answer), "403", "{request}: {answer}");
        assert!(answer.ends_with(said.text()), "{request}: {answer}");
    }
    assert!(bench.sites.asked.lock().is_empty());
}

#[tokio::test]
async fn a_request_without_access_is_answered_before_it_is_looked_at() {
    let json = Bytes::from_static(b"{}");
    for (says, code) in [
        (Admission::LoginNeeded, "407"),
        (Admission::TooManyFailures, "429"),
        (Admission::OtherDevicesOff(json), "403"),
    ] {
        let bench = bench(says.clone());
        for request in [
            GET,
            "GET http://weaver-i2p-check.invalid/ HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n",
            "CONNECT a:1 HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n",
        ] {
            let answer = bench.asks(request).await;
            assert_eq!(status(&answer), code, "{answer}");
            assert_eq!(
                answer.contains("proxy-authenticate: Basic realm=\"Weaver I2P\"\r\n"),
                says == Admission::LoginNeeded,
                "{answer}"
            );
            assert_eq!(answer.ends_with("\r\n\r\n{}"), code == "403", "{answer}");
        }
        assert!(bench.sites.asked.lock().is_empty());
    }
}

#[tokio::test]
async fn the_check_host_is_answered_by_the_proxy_with_nothing_opened() {
    let bench = bench(Admission::Granted);
    for (request, preflight) in [
        ("GET http://weaver-i2p-check.invalid/", false),
        ("GET http://Weaver-I2P-Check.invalid/any?path", false),
        ("HEAD http://weaver-i2p-check.invalid/", false),
        ("OPTIONS http://weaver-i2p-check.invalid/", true),
    ] {
        let answer = bench
            .asks(&format!(
                "{request} HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n"
            ))
            .await;
        assert_eq!(status(&answer), "204", "{request}: {answer}");
        for header in [
            "access-control-allow-origin: *\r\n",
            "access-control-allow-private-network: true\r\n",
            "cache-control: no-store\r\n",
        ] {
            assert!(answer.contains(header), "{request}: {answer}");
        }
        assert_eq!(
            answer.contains("access-control-allow-methods: GET, HEAD\r\n"),
            preflight,
            "{request}: {answer}"
        );
        assert!(answer.ends_with("\r\n\r\n"), "{request}: {answer}");
    }
    assert!(bench.sites.asked.lock().is_empty());
}

// Grants this host, and any other that gives a login.
struct ByPeer;

impl Gate for ByPeer {
    fn admit(&self, peer: SocketAddr, credentials: Option<&HeaderValue>) -> Admission {
        if peer.ip().is_loopback() || credentials.is_some() {
            Admission::Granted
        } else {
            Admission::LoginNeeded
        }
    }
}

#[tokio::test]
async fn the_check_host_is_answered_to_whom_the_gate_grants_alone() {
    let sites = Arc::new(Given::default());
    let proxy = Proxy::new(Arc::new(ByPeer), reach(sites.clone()));
    for (peer, login, code) in [
        (BROWSER, "", "204"),
        ("192.0.2.7:50000", "", "407"),
        (
            "192.0.2.7:50000",
            "Proxy-Authorization: Basic eDp5\r\n",
            "204",
        ),
    ] {
        let (near, mut browser) = tokio::io::duplex(64 * 1024);
        tokio::spawn(proxy.clone().carry_on(near, peer.parse().unwrap()));
        let request = format!(
            "GET http://weaver-i2p-check.invalid/ HTTP/1.1\r\nHost: a\r\n{login}\
             Connection: close\r\n\r\n"
        );
        browser.write_all(request.as_bytes()).await.unwrap();
        let answer = all(&mut browser).await;
        assert_eq!(status(&answer), code, "{peer} {login}: {answer}");
        assert_eq!(
            answer.contains("access-control-allow-origin"),
            code == "204",
            "{answer}"
        );
    }
    assert!(sites.asked.lock().is_empty());
}

#[tokio::test]
async fn what_tells_of_the_browser_is_taken_off_a_request() {
    let bench = bench(Admission::Granted);
    let site = bench.site();
    let request = "GET http://Site.I2P:80/a?b=c HTTP/1.1\r\nHost: other.i2p\r\n\
        Proxy-Authorization: Basic eDp5\r\nProxy-Connection: keep-alive\r\nProxy-Other: 1\r\n\
        Via: 1.1 home\r\nFrom: me@example.com\r\nForwarded: for=192.0.2.1\r\n\
        X-Forwarded-For: 192.0.2.1\r\nX-Forwarded-Any: 1\r\n\
        Referer: http://site.i2p/before\r\nUser-Agent: Browser/1\r\n\
        Keep-Alive: 5\r\nTE: trailers\r\nUpgrade: h2c\r\nX-Hop: 1\r\n\
        Cookie: a=b\r\nAccept: text/html\r\nConnection: close, X-Hop\r\n\r\n";
    let answer = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nSet-Cookie: c=d\r\n\
        Via: 1.1 site\r\nKeep-Alive: 5\r\nProxy-Authenticate: Basic\r\nX-Theirs: 1\r\n\
        Connection: X-Theirs\r\n\r\npage";
    let (told, sent) = tokio::join!(bench.asks(request), answers(site, answer));
    let mut lines: Vec<_> = sent.trim_end().split("\r\n").collect();
    assert_eq!(lines.remove(0), "GET /a?b=c HTTP/1.1");
    lines.sort_unstable();
    assert_eq!(
        lines,
        [
            "Accept: text/html",
            "Connection: close",
            "Cookie: a=b",
            "Host: site.i2p",
            "Referer: http://site.i2p/before",
            "User-Agent: MYOB/6.66 (AN/ON)",
        ]
    );
    assert_eq!(*bench.sites.asked.lock(), [("site.i2p".to_owned(), 80)]);
    assert_eq!(
        bench.gate.given.lock()[0],
        Some(HeaderValue::from_static("Basic eDp5"))
    );
    assert_eq!(status(&told), "200");
    assert!(told.ends_with("\r\n\r\npage"), "{told}");
    assert!(told.contains("set-cookie: c=d\r\n") && told.contains("via: 1.1 site\r\n"));
    for gone in ["keep-alive", "proxy-authenticate", "x-theirs"] {
        assert!(!told.to_ascii_lowercase().contains(gone), "{gone}: {told}");
    }
}

#[tokio::test]
async fn a_referer_goes_to_its_own_site_alone() {
    let bench = bench(Admission::Granted);
    for (referer, kept) in [
        ("Referer: http://SITE.i2p:8080/x\r\n", true),
        ("Referer: http://site.i2p/x\r\n", false),
        ("Referer: https://site.i2p:8080/x\r\n", false),
        ("Referer: http://other.i2p:8080/x\r\n", false),
        ("Referer: nonsense\r\n", false),
        (
            "Referer: http://site.i2p:8080/x\r\nReferer: http://site.i2p:8080/y\r\n",
            false,
        ),
    ] {
        let site = bench.site();
        let request = format!(
            "GET http://site.i2p:8080/ HTTP/1.1\r\nHost: a\r\n{referer}Connection: close\r\n\r\n"
        );
        let (_, sent) = tokio::join!(bench.asks(&request), answers(site, PAGE));
        assert_eq!(sent.contains("Referer: "), kept, "{referer}: {sent}");
        assert!(sent.contains("Host: site.i2p:8080\r\n"), "{sent}");
    }
}

// Neither body is held: each piece reaches the other side while the one
// after it is not written yet.
#[tokio::test]
async fn bodies_pass_as_they_come_and_a_connection_serves_the_next_request() {
    let bench = bench(Admission::Granted);
    let mut site = bench.site();
    let mut browser = bench.browser();
    let post = "POST http://site.i2p/up HTTP/1.1\r\nHost: a\r\nContent-Length: 6\r\n\r\nabc";
    browser.write_all(post.as_bytes()).await.unwrap();
    assert!(head(&mut site).await.starts_with("POST /up HTTP/1.1\r\n"));
    let mut piece = [0; 3];
    site.read_exact(&mut piece).await.unwrap();
    assert_eq!(&piece, b"abc");
    browser.write_all(b"def").await.unwrap();
    site.read_exact(&mut piece).await.unwrap();
    assert_eq!(&piece, b"def");
    site.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nuvw")
        .await
        .unwrap();
    head(&mut browser).await;
    browser.read_exact(&mut piece).await.unwrap();
    assert_eq!(&piece, b"uvw");
    site.write_all(b"xyz").await.unwrap();
    browser.read_exact(&mut piece).await.unwrap();
    assert_eq!(&piece, b"xyz");

    let next = bench.site();
    browser.write_all(GET.as_bytes()).await.unwrap();
    let (told, _) = tokio::join!(all(&mut browser), answers(next, PAGE));
    assert!(told.ends_with("page"), "{told}");
}

#[tokio::test(start_paused = true)]
async fn a_site_without_an_answer_is_told_apart_by_its_cause() {
    let bench = bench(Admission::Granted);
    let refuse = |unopened| bench.sites.streams.lock().push_back(Err(unopened));
    refuse(Unopened::NoRoute);
    let answer = bench.asks(GET).await;
    assert_eq!(status(&answer), "503");
    refuse(Unopened::Dial(DialError::I2p(Fault::Name(
        NameFault::Unknown,
    ))));
    let answer = bench.asks(GET).await;
    assert_eq!(status(&answer), "502");
    assert!(answer.ends_with(Refusal::UnknownName.text()), "{answer}");

    // Its stream closes, or what comes is no HTTP.
    drop(bench.site());
    assert_eq!(status(&bench.asks(GET).await), "502");
    let site = bench.site();
    let (answer, _) = tokio::join!(bench.asks(GET), answers(site, "SSH-2.0-x\r\n\r\n"));
    assert!(answer.ends_with(Refusal::BadAnswer.text()), "{answer}");

    // It takes the request and says nothing.
    let _silent = bench.site();
    let answer = bench.asks(GET).await;
    assert_eq!(status(&answer), "504");
}

#[tokio::test(start_paused = true)]
async fn a_request_is_bounded_in_size_and_in_time() {
    let bench = bench(Admission::Granted);
    let long = format!(
        "GET http://site.i2p/ HTTP/1.1\r\nX: {}\r\n\r\n",
        "a".repeat(HEAD_CAP)
    );
    let answer = bench.asks(&long).await;
    assert!(answer.starts_with("HTTP/1.1 4"), "{answer}");
    let many: String = (0..=HEADERS).map(|n| format!("X-{n}: 1\r\n")).collect();
    let answer = bench
        .asks(&format!("GET http://site.i2p/ HTTP/1.1\r\n{many}\r\n"))
        .await;
    assert!(answer.starts_with("HTTP/1.1 4"), "{answer}");

    let started = tokio::time::Instant::now();
    bench.asks("GET http://site.i2p/ HTTP/1.1\r\nHost:").await;
    assert_eq!(started.elapsed().as_secs(), HEAD_TIMEOUT.as_secs());
    assert!(bench.sites.asked.lock().is_empty());
}

#[tokio::test]
async fn past_the_most_connections_a_browser_is_told_so() {
    let bench = bench(Admission::Granted);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = listener.local_addr().unwrap();
    let shutdown = Arc::new(Notify::new());
    let serving = tokio::spawn(bench.proxy.clone().serve(listener, shutdown.clone()));
    let mut held = Vec::new();
    for _ in 0..CONNECTIONS {
        held.push(TcpStream::connect(at).await.unwrap());
    }
    let mut late = TcpStream::connect(at).await.unwrap();
    late.write_all(GET.as_bytes()).await.unwrap();
    let answer = all(&mut late).await;
    assert_eq!(status(&answer), "503");
    assert!(answer.ends_with(Refusal::Full.text()), "{answer}");

    // Stopping it ends every connection.
    shutdown.notify_one();
    serving.await.unwrap();
    for mut browser in held {
        assert!(matches!(browser.read(&mut [0]).await, Ok(0) | Err(_)));
    }
}

struct OverSam(I2pTunnelProvider);

#[async_trait]
impl Sites for OverSam {
    async fn open(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, Unopened> {
        let opened = I2pLeg::open(
            &self.0,
            Peer::Name(host),
            port,
            Caller::SHARED,
            FirstBytes::NONE,
        )
        .await;
        opened
            .map(|dialed| dialed.stream.into_tunnel())
            .map_err(Unopened::Dial)
    }
}

#[tokio::test]
async fn a_page_is_fetched_from_a_site_through_the_router() {
    let bridge = SamBridgeDouble::new();
    let session = || {
        I2pTunnelProvider::new(
            SamBridge {
                host: "bridge.invalid".into(),
                port: 7656,
            },
            I2pSessionOptions::default(),
            bridge.transport(),
        )
    };
    let site = session();
    site.prepare().await.unwrap();
    let destination = site.local_destination().unwrap();
    bridge.add_name("site.i2p", destination.clone());
    let listening = site.listen().await.unwrap();
    bridge
        .wait_for(|state| state.waiting_accepts(destination.hash()) == 1)
        .await;
    let route = session();
    route.prepare().await.unwrap();

    let gate = bench(Admission::Granted).gate;
    let proxy = Proxy::new(gate, reach(Arc::new(OverSam(route))));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut browser = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let shutdown = Arc::new(Notify::new());
    let serving = tokio::spawn(proxy.serve(listener, shutdown.clone()));
    browser.write_all(GET.as_bytes()).await.unwrap();
    let mut stream = listening.accept().await.unwrap().stream.into_tunnel();
    assert!(head(&mut stream).await.starts_with("GET / HTTP/1.1\r\n"));
    stream.write_all(PAGE.as_bytes()).await.unwrap();
    let answer = all(&mut browser).await;
    assert!(answer.ends_with("\r\n\r\npage"), "{answer}");
    shutdown.notify_one();
    serving.await.unwrap();
}
