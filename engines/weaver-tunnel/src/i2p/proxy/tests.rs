// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::VecDeque;

use parking_lot::{Mutex, ReentrantMutex, ReentrantMutexGuard};
use tokio::io::DuplexStream;
use tokio::time::{Instant, advance};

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

// What the proxy counts is counted for the whole process, so one test at a
// time has a proxy: a count read by a test is of its own requests, however
// the tests are run.
static ALONE: ReentrantMutex<()> = ReentrantMutex::new(());

// Held by a test for as long as it has a proxy.
struct Alone(#[expect(dead_code)] ReentrantMutexGuard<'static, ()>);

fn alone() -> Alone {
    Alone(ALONE.lock())
}

struct Bench {
    proxy: Arc<Proxy>,
    gate: Arc<Admits>,
    sites: Arc<Given>,
    _alone: Alone,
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
        _alone: alone(),
        proxy: Proxy::new(gate.clone(), reach(sites.clone())),
        gate,
        sites,
    }
}

impl Bench {
    // The far end of the next site's stream.
    fn site(&self) -> DuplexStream {
        self.site_with_room(64 * 1024)
    }

    // One that holds `room` bytes unread each way.
    fn site_with_room(&self, room: usize) -> DuplexStream {
        let (near, far) = tokio::io::duplex(room);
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
async fn whatever_is_no_request_for_an_i2p_site_is_refused_with_nothing_opened() {
    let bench = bench(Admission::Granted);
    for (request, said) in [
        ("CONNECT example.com:443", Refusal::OffI2p),
        ("CONNECT 127.0.0.1:443", Refusal::OffI2p),
        ("CONNECT [::1]:443", Refusal::OffI2p),
        ("CONNECT site.i2p.example.com:443", Refusal::OffI2p),
        ("GET /", Refusal::NotProxied),
        ("OPTIONS *", Refusal::NotProxied),
        ("GET https://site.i2p/", Refusal::Scheme),
        ("GET ftp://site.i2p/", Refusal::Scheme),
        ("GET http://example.com/", Refusal::OffI2p),
        ("GET http://127.0.0.1/", Refusal::OffI2p),
        ("GET http://[::1]/", Refusal::OffI2p),
        ("GET http://localhost/", Refusal::OffI2p),
        ("GET http://site.i2p.example.com/", Refusal::OffI2p),
        ("CONNECT weaver-i2p-check.invalid:80", Refusal::OffI2p),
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
async fn a_connect_whose_target_is_no_host_and_port_is_refused_with_nothing_opened() {
    let bench = bench(Admission::Granted);
    for target in [
        "site.i2p",
        "site.i2p:",
        "site.i2p:0",
        "site.i2p:65536",
        "site.i2p:https",
        ":443",
        "a@site.i2p:443",
        "/",
        "*",
        "http://site.i2p:443/",
    ] {
        let answer = bench
            .asks(&format!(
                "CONNECT {target} HTTP/1.1\r\nHost: site.i2p:443\r\nConnection: close\r\n\r\n"
            ))
            .await;
        assert_eq!(status(&answer), "400", "{target}: {answer}");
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
            "CONNECT site.i2p:443 HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n",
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
    let _alone = alone();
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
            "Connection: keep-alive",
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

const CONNECT: &str = "CONNECT Site.I2P.:443 HTTP/1.1\r\nHost: site.i2p:443\r\n\r\n";

// What `to` is sent reaches `from` as it is.
async fn passes(
    to: &mut (impl AsyncWrite + Unpin),
    from: &mut (impl AsyncRead + Unpin),
    bytes: &[u8],
) {
    to.write_all(bytes).await.unwrap();
    let mut read = vec![0; bytes.len()];
    from.read_exact(&mut read).await.unwrap();
    assert_eq!(read, bytes);
}

// The answer to a `CONNECT` that was granted: no body, and none announced.
async fn granted(browser: &mut (impl AsyncRead + Unpin)) {
    let answer = head(browser).await.to_ascii_lowercase();
    assert_eq!(&answer[..12], "http/1.1 200", "{answer}");
    assert!(!answer.contains("content-length") && !answer.contains("transfer-encoding"));
}

#[tokio::test]
async fn a_connect_to_a_site_passes_bytes_both_ways_unread() {
    let bench = bench(Admission::Granted);
    let mut site = bench.site();
    let mut browser = bench.browser();
    // Bytes that come with the request's head are the site's too, and one that
    // reads as a request is not taken for one.
    let early = "GET http://other.i2p/ HTTP/1.1\r\nVia: 1.1 home\r\n\r\n";
    browser
        .write_all(format!("{CONNECT}{early}").as_bytes())
        .await
        .unwrap();
    granted(&mut browser).await;
    let mut read = vec![0; early.len()];
    site.read_exact(&mut read).await.unwrap();
    assert_eq!(read, early.as_bytes());
    assert_eq!(*bench.sites.asked.lock(), [("site.i2p".to_owned(), 443)]);

    let every: Vec<u8> = (0..=255).collect();
    for _ in 0..3 {
        passes(&mut site, &mut browser, &every).await;
        passes(&mut browser, &mut site, &every).await;
    }
    assert_eq!(bench.sites.asked.lock().len(), 1);
}

#[tokio::test]
async fn a_tunnel_ends_with_either_side_which_has_every_byte_first() {
    let bench = bench(Admission::Granted);
    for site_ends in [true, false] {
        let site = bench.site();
        let mut browser = bench.browser();
        browser.write_all(CONNECT.as_bytes()).await.unwrap();
        granted(&mut browser).await;
        let (mut ends, mut other) = if site_ends {
            (site, browser)
        } else {
            (browser, site)
        };
        ends.write_all(b"last").await.unwrap();
        ends.shutdown().await.unwrap();
        assert_eq!(all(&mut other).await, "last");
        // And the side that ended is let go of, though the other says nothing.
        assert_eq!(all(&mut ends).await, "");
    }
}

#[tokio::test]
async fn a_connect_is_granted_to_whom_the_gate_grants_alone() {
    let sites = Arc::new(Given::default());
    let _alone = alone();
    let proxy = Proxy::new(Arc::new(ByPeer), reach(sites.clone()));
    let login = "Proxy-Authorization: Basic eDp5\r\n";
    for (peer, login, granted_to) in [
        ("192.0.2.7:50000", "", false),
        ("192.0.2.7:50000", login, true),
        (BROWSER, "", true),
    ] {
        let (near, mut site) = tokio::io::duplex(1024);
        if granted_to {
            sites.streams.lock().push_back(Ok(near));
        }
        let before = sites.asked.lock().len();
        let (near, mut browser) = tokio::io::duplex(1024);
        tokio::spawn(proxy.clone().carry_on(near, peer.parse().unwrap()));
        let request = format!("CONNECT site.i2p:443 HTTP/1.1\r\nHost: a\r\n{login}\r\n");
        browser.write_all(request.as_bytes()).await.unwrap();
        if granted_to {
            granted(&mut browser).await;
            passes(&mut browser, &mut site, b"hello").await;
        } else {
            assert_eq!(status(&head(&mut browser).await), "407");
        }
        assert_eq!(sites.asked.lock().len() - before, usize::from(granted_to));
    }
}

#[tokio::test(start_paused = true)]
async fn a_tunnel_ends_once_no_byte_moves_either_way() {
    let bench = bench(Admission::Granted);
    let mut site = bench.site();
    let mut browser = bench.browser();
    browser.write_all(CONNECT.as_bytes()).await.unwrap();
    granted(&mut browser).await;
    // A byte one way alone keeps it, past the bound of the silent way.
    for _ in 0..3 {
        advance(IDLE_TIMEOUT * 3 / 4).await;
        passes(&mut browser, &mut site, b"a").await;
    }
    for _ in 0..3 {
        advance(IDLE_TIMEOUT * 3 / 4).await;
        passes(&mut site, &mut browser, b"b").await;
    }
    let still = tokio::time::Instant::now();
    assert_eq!(all(&mut browser).await, "");
    assert_eq!(still.elapsed().as_secs(), IDLE_TIMEOUT.as_secs());
    assert_eq!(all(&mut site).await, "");
}

#[tokio::test]
async fn a_tunnel_has_its_slot_until_it_ends_and_ends_with_the_proxy() {
    let bench = bench(Admission::Granted);
    let slots = bench.proxy.slots().clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = listener.local_addr().unwrap();
    let shutdown = Arc::new(Notify::new());
    let serving = tokio::spawn(bench.proxy.clone().serve(listener, shutdown.clone()));
    let mut tunnels = Vec::new();
    for _ in 0..2 {
        let mut site = bench.site();
        let mut browser = crate::test_support::loopback::connect(at).await.unwrap();
        browser.write_all(CONNECT.as_bytes()).await.unwrap();
        granted(&mut browser).await;
        passes(&mut browser, &mut site, b"hello").await;
        tunnels.push((browser, site));
    }
    assert_eq!(slots.available_permits(), CONNECTIONS - 2);

    // The slot of one that ends is free again: every slot but the other's can
    // be had.
    let (browser, mut site) = tunnels.remove(0);
    drop(browser);
    assert_eq!(all(&mut site).await, "");
    let rest = u32::try_from(CONNECTIONS - 1).unwrap();
    let freed = slots.acquire_many(rest).await.unwrap();
    assert_eq!(slots.available_permits(), 0);
    drop(freed);

    shutdown.notify_one();
    serving.await.unwrap();
    assert_eq!(slots.available_permits(), CONNECTIONS);
    let (mut browser, mut site) = tunnels.remove(0);
    assert!(matches!(browser.read(&mut [0]).await, Ok(0) | Err(_)));
    assert_eq!(all(&mut site).await, "");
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
        held.push(crate::test_support::loopback::connect(at).await.unwrap());
    }
    let mut late = crate::test_support::loopback::connect(at).await.unwrap();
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

// What a site is sent, answered with `answer`. The site stays.
async fn serves(site: &mut DuplexStream, answer: &str) -> String {
    let head = head(site).await;
    site.write_all(answer.as_bytes()).await.unwrap();
    head
}

fn get(host: &str) -> String {
    format!("GET http://{host}/ HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n")
}

impl Bench {
    fn opened(&self) -> usize {
        self.sites.asked.lock().len()
    }

    // The hosts of the streams that wait, that longest unused first.
    fn waiting(&self) -> Vec<String> {
        let places = self.proxy.reach.idle.places();
        places.into_iter().map(|place| place.host).collect()
    }

    // The streams of requests to `hosts` that were all asked before the first
    // was answered, each answered in turn.
    async fn at_once(&self, hosts: &[String]) -> Vec<DuplexStream> {
        let mut asked = Vec::new();
        for host in hosts {
            let (mut site, mut browser) = (self.site(), self.browser());
            browser.write_all(get(host).as_bytes()).await.unwrap();
            head(&mut site).await;
            asked.push((site, browser));
        }
        let mut sites = Vec::new();
        for (mut site, mut browser) in asked {
            site.write_all(PAGE.as_bytes()).await.unwrap();
            assert!(all(&mut browser).await.ends_with("page"));
            sites.push(site);
        }
        sites
    }
}

#[tokio::test(start_paused = true)]
async fn a_stream_read_to_the_end_of_its_answer_carries_the_sites_next_request() {
    for (request, answer) in [
        ("GET", PAGE),
        (
            "GET",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\npage\r\n0\r\n\r\n",
        ),
        ("GET", "HTTP/1.1 304 Not Modified\r\n\r\n"),
        ("GET", "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"),
        ("HEAD", "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n"),
        ("HEAD", "HTTP/1.1 200 OK\r\n\r\n"),
    ] {
        let bench = bench(Admission::Granted);
        let mut site = bench.site();
        let request = get("site.i2p").replace("GET", request);
        for _ in 0..2 {
            let (told, sent) = tokio::join!(bench.asks(&request), serves(&mut site, answer));
            assert_eq!(status(&told), status(answer), "{answer}");
            assert!(sent.contains("Connection: keep-alive\r\n"), "{sent}");
            assert_eq!(bench.waiting(), ["site.i2p"], "{answer}");
        }
        assert_eq!(bench.opened(), 1, "{answer}");
        // One that waits takes no browser's room.
        assert_eq!(bench.proxy.slots().available_permits(), CONNECTIONS);
        // Another port is another site.
        let mut other = bench.site();
        let request = get("site.i2p:8080");
        tokio::join!(bench.asks(&request), serves(&mut other, PAGE));
        assert_eq!(bench.opened(), 2);
    }
}

#[tokio::test]
async fn a_stream_that_may_not_carry_another_request_is_closed() {
    let upload = "Host: a\r\nConnection: close\r\nContent-Length: 2\r\n\r\nup";
    for (request, sent, answer) in [
        (
            get("site.i2p"),
            "",
            "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: x, Close\r\n\r\npage",
        ),
        (
            get("site.i2p"),
            "",
            "HTTP/1.0 200 OK\r\nContent-Length: 4\r\n\r\npage",
        ),
        // More than the answer came.
        (
            get("site.i2p"),
            "",
            "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\npagemore",
        ),
        (
            format!("POST http://site.i2p/ HTTP/1.1\r\n{upload}"),
            "up",
            PAGE,
        ),
        (
            format!("GET http://site.i2p/ HTTP/1.1\r\n{upload}"),
            "up",
            PAGE,
        ),
        (get("site.i2p").replace("GET", "OPTIONS"), "", PAGE),
    ] {
        let bench = bench(Admission::Granted);
        let mut site = bench.site();
        let (told, _) = tokio::join!(bench.asks(&request), serves(&mut site, answer));
        assert!(told.ends_with("page"), "{request}{answer}: {told}");
        assert_eq!(all(&mut site).await, sent, "{request}{answer}");
        assert!(bench.waiting().is_empty(), "{request}{answer}");
    }

    // And a request with a body leaves one that waits where it is.
    let bench = bench(Admission::Granted);
    let (mut waits, mut fresh) = (bench.site(), bench.site());
    tokio::join!(bench.asks(GET), serves(&mut waits, PAGE));
    let post = format!("POST http://site.i2p/ HTTP/1.1\r\n{upload}");
    let (told, _) = tokio::join!(bench.asks(&post), serves(&mut fresh, PAGE));
    assert_eq!(status(&told), "200");
    assert_eq!((bench.opened(), bench.waiting().len()), (2, 1));
}

#[tokio::test]
async fn an_answer_that_ends_with_its_stream_is_passed_on_whole() {
    let bench = bench(Admission::Granted);
    let site = bench.site();
    let answer = "HTTP/1.1 200 OK\r\n\r\npage";
    let (told, _) = tokio::join!(bench.asks(GET), answers(site, answer));
    assert!(told.contains("page"), "{told}");
    assert!(bench.waiting().is_empty());
}

#[tokio::test]
async fn an_answer_left_unread_closes_its_stream() {
    let bench = bench(Admission::Granted);
    let (mut site, mut browser) = (bench.site(), bench.browser());
    browser.write_all(GET.as_bytes()).await.unwrap();
    serves(&mut site, "HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nuvw").await;
    head(&mut browser).await;
    browser.read_exact(&mut [0; 3]).await.unwrap();
    drop(browser);
    assert_eq!(all(&mut site).await, "");
    assert!(bench.waiting().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_request_on_a_stream_found_dead_is_asked_once_more_on_a_fresh_one() {
    // The stream dies before the request, or once the site has it.
    for site_reads in [false, true] {
        // And the fresh one answers, or dies as well.
        for answered in [true, false] {
            let bench = bench(Admission::Granted);
            let (mut dies, mut fresh) = (bench.site(), bench.site());
            tokio::join!(bench.asks(GET), serves(&mut dies, PAGE));
            let site = async {
                if site_reads {
                    head(&mut dies).await;
                }
                drop(dies);
                let asked = head(&mut fresh).await;
                if answered {
                    fresh.write_all(PAGE.as_bytes()).await.unwrap();
                }
                (asked, answered.then_some(fresh))
            };
            let (told, (asked, _fresh)) = tokio::join!(bench.asks(GET), site);
            assert!(asked.starts_with("GET / HTTP/1.1\r\n"), "{asked}");
            assert_eq!(status(&told), if answered { "200" } else { "502" });
            assert_eq!(told.matches("HTTP/1.1").count(), 1, "{told}");
            assert_eq!(bench.opened(), 2);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_request_whose_answer_began_is_not_asked_again() {
    let bench = bench(Admission::Granted);
    let mut site = bench.site();
    tokio::join!(bench.asks(GET), serves(&mut site, PAGE));
    let (told, _) = tokio::join!(bench.asks(GET), answers(site, "H"));
    assert_eq!(status(&told), "502");
    assert_eq!(bench.opened(), 1);
}

#[test]
fn a_streams_first_byte_limit_is_a_multiple_of_the_last_one_within_bounds() {
    let ms = Duration::from_millis;
    for (took, limit) in [
        (Some(Duration::ZERO), FIRST_BYTE_LEAST),
        (Some(ms(750)), FIRST_BYTE_LEAST),
        (Some(ms(751)), ms(3004)),
        (Some(ms(2000)), ms(8000)),
        (Some(ms(7499)), ms(29_996)),
        (Some(ms(7500)), FIRST_BYTE_MOST),
        (Some(ms(7501)), FIRST_BYTE_MOST),
        (Some(Duration::MAX), FIRST_BYTE_MOST),
        (None, FIRST_BYTE_MOST),
    ] {
        assert_eq!(first_byte_limit(took), limit, "{took:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_stream_used_again_is_given_up_once_silent_past_its_own_limit() {
    let secs = Duration::from_secs;
    for (answers, limit) in [
        (vec![Duration::ZERO], FIRST_BYTE_LEAST),
        (vec![secs(2)], secs(8)),
        // The latest answer is the one that counts.
        (vec![secs(2), secs(7)], secs(28)),
        (vec![secs(40)], FIRST_BYTE_MOST),
    ] {
        let bench = bench(Admission::Granted);
        let (mut silent, mut fresh) = (bench.site(), bench.site());
        for &took in &answers {
            tokio::join!(bench.asks(GET), async {
                head(&mut silent).await;
                advance(took).await;
                silent.write_all(PAGE.as_bytes()).await.unwrap();
            });
        }
        assert_eq!(bench.opened(), 1);

        let asked = Instant::now();
        let (told, (), after) = tokio::join!(
            bench.asks(GET),
            async {
                head(&mut silent).await;
                // Its stream is closed, with nothing more sent on it.
                assert_eq!(all(&mut silent).await, "");
            },
            async {
                let sent = head(&mut fresh).await;
                assert!(sent.starts_with("GET / HTTP/1.1\r\n"), "{sent}");
                let after = asked.elapsed();
                fresh.write_all(PAGE.as_bytes()).await.unwrap();
                after
            }
        );
        assert_eq!(after.as_secs(), limit.as_secs(), "{answers:?}");
        assert_eq!(status(&told), "200");
        assert_eq!(told.matches("HTTP/1.1").count(), 1, "{told}");
        assert_eq!((bench.opened(), bench.waiting().len()), (2, 1));
    }
}

#[tokio::test(start_paused = true)]
async fn an_answer_that_began_in_time_may_come_slowly() {
    let bench = bench(Admission::Granted);
    // Two bytes are taken off the test only once the first was read.
    let mut site = bench.site_with_room(1);
    let took = Duration::from_secs(2);
    let limit = first_byte_limit(Some(took));
    tokio::join!(bench.asks(GET), async {
        head(&mut site).await;
        advance(took).await;
        site.write_all(PAGE.as_bytes()).await.unwrap();
    });
    let (told, ()) = tokio::join!(bench.asks(GET), async {
        head(&mut site).await;
        advance(limit - Duration::from_millis(1)).await;
        for bytes in PAGE.as_bytes().chunks(2) {
            site.write_all(bytes).await.unwrap();
            advance(limit).await;
        }
    });
    assert_eq!(status(&told), "200");
    assert!(told.ends_with("page"), "{told}");
    assert_eq!(told.matches("HTTP/1.1").count(), 1, "{told}");
    assert_eq!((bench.opened(), bench.waiting().len()), (1, 1));
}

#[tokio::test(start_paused = true)]
async fn a_fresh_stream_may_be_silent_past_the_limit_of_one_used_again() {
    let bench = bench(Admission::Granted);
    let mut site = bench.site();
    let (told, ()) = tokio::join!(bench.asks(GET), async {
        head(&mut site).await;
        advance(FIRST_BYTE_MOST * 2).await;
        site.write_all(PAGE.as_bytes()).await.unwrap();
    });
    assert!(told.ends_with("page"), "{told}");
    assert_eq!(bench.opened(), 1);
}

#[tokio::test(start_paused = true)]
async fn the_stream_longest_unused_gives_way_to_a_site_that_has_its_most() {
    let bench = bench(Admission::Granted);
    let hosts = vec!["site.i2p".to_owned(); idle::MOST_OF_A_SITE + 1];
    let mut sites = bench.at_once(&hosts).await;
    assert_eq!(bench.waiting().len(), idle::MOST_OF_A_SITE);
    assert_eq!(all(&mut sites[0]).await, "");
    // The one used last is used next.
    let last = sites.last_mut().unwrap();
    let (told, _) = tokio::join!(bench.asks(GET), serves(last, PAGE));
    assert!(told.ends_with("page"), "{told}");
    assert_eq!(bench.opened(), hosts.len());
}

#[tokio::test(start_paused = true)]
async fn the_stream_longest_unused_gives_way_once_the_most_wait() {
    let bench = bench(Admission::Granted);
    let hosts: Vec<_> = (0..=idle::MOST).map(|n| format!("site{n}.i2p")).collect();
    let mut sites = bench.at_once(&hosts).await;
    assert_eq!(bench.waiting(), hosts[1..]);
    assert_eq!(all(&mut sites[0]).await, "");

    // One that is used again is no longer the longest unused.
    let request = get(&hosts[1]);
    tokio::join!(bench.asks(&request), serves(&mut sites[1], PAGE));
    assert_eq!(bench.opened(), hosts.len());
    let _new = bench.at_once(&["new.i2p".to_owned()]).await;
    let mut wait = hosts[3..].to_vec();
    wait.extend([hosts[1].clone(), "new.i2p".to_owned()]);
    assert_eq!(bench.waiting(), wait);
    assert_eq!(all(&mut sites[2]).await, "");
}

#[tokio::test(start_paused = true)]
async fn a_stream_is_closed_once_it_has_waited_its_time() {
    let bench = bench(Admission::Granted);
    let mut site = bench.site();
    tokio::join!(bench.asks(GET), serves(&mut site, PAGE));
    advance(idle::IDLE_FOR * 3 / 4).await;
    // Each use gives it its time anew.
    tokio::join!(bench.asks(GET), serves(&mut site, PAGE));
    advance(idle::IDLE_FOR * 3 / 4).await;
    assert_eq!(bench.waiting().len(), 1);
    advance(idle::IDLE_FOR / 4).await;
    let mut fresh = bench.site();
    tokio::join!(bench.asks(GET), serves(&mut fresh, PAGE));
    assert_eq!(bench.opened(), 2);
    assert_eq!(all(&mut site).await, "");

    // With no request to find it.
    let waits = Instant::now();
    assert_eq!(all(&mut fresh).await, "");
    assert_eq!(waits.elapsed().as_secs(), idle::IDLE_FOR.as_secs());
    assert!(bench.waiting().is_empty());
}

#[tokio::test(start_paused = true)]
async fn all_that_browse_share_the_streams_that_wait_until_the_last_is_gone() {
    let sites = Arc::new(Given::default());
    let slots = Slots::default();
    let (near, mut site) = tokio::io::duplex(1024);
    sites.streams.lock().push_back(Ok(near));
    let kept = Reach::new(sites.clone(), slots.clone());
    for _ in 0..2 {
        let reach = Reach::new(sites.clone(), slots.clone());
        let mut request = Request::new(NoBody);
        *request.uri_mut() = Uri::from_static("http://site.i2p/");
        let (answer, _) = tokio::join!(reach.fetch(request), serves(&mut site, PAGE));
        let mut body = answer.unwrap().into_body();
        drop(reach);
        let mut page = Vec::new();
        while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
        {
            page.extend_from_slice(&frame.unwrap().into_data().unwrap());
        }
        assert_eq!(page, b"page");
    }
    assert_eq!(sites.asked.lock().len(), 1);
    drop(kept);
    assert_eq!(all(&mut site).await, "");
}

#[tokio::test(start_paused = true)]
async fn streams_opened_and_used_again_are_counted() {
    // First, so the counts are of this test's requests alone.
    let bench = bench(Admission::Granted);
    let counts = || {
        let now = metrics::browsing_snapshot();
        let of = |stream| now.streams.iter().find(|(of, _)| *of == stream).unwrap().1;
        let requests = now.requests[BrowsingRequest::Http as usize].1;
        (
            of(BrowsingStream::Opened),
            of(BrowsingStream::Reused),
            of(BrowsingStream::Silent),
            requests,
        )
    };
    let start = counts();
    let since = || {
        let now = counts();
        (
            now.0 - start.0,
            now.1 - start.1,
            now.2 - start.2,
            now.3 - start.3,
        )
    };
    let mut site = bench.site();
    tokio::join!(bench.asks(GET), serves(&mut site, PAGE));
    assert_eq!(since(), (1, 0, 0, 1));
    tokio::join!(bench.asks(GET), serves(&mut site, PAGE));
    assert_eq!(since(), (1, 1, 0, 2));
    // One found dead was used again, and one is opened in its place.
    let mut fresh = bench.site();
    tokio::join!(bench.asks(GET), serves(&mut fresh, PAGE), async {
        head(&mut site).await;
        drop(site);
    });
    assert_eq!(since(), (2, 2, 0, 3));
    // So is one that stays silent, and it is counted as that too.
    let mut last = bench.site();
    tokio::join!(bench.asks(GET), serves(&mut last, PAGE), head(&mut fresh));
    assert_eq!(since(), (3, 3, 1, 4));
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
    let _alone = alone();
    let proxy = Proxy::new(gate, reach(Arc::new(OverSam(route))));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut browser = crate::test_support::loopback::connect(listener.local_addr().unwrap())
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
