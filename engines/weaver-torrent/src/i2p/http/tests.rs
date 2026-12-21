// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use hyper::header::{self, HeaderMap, HeaderValue};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::watch;
use url::Url;
use weaver_tunnel::TunnelError;
use weaver_tunnel::i2p::session::{Caller, Capabilities, Fault, NameFault, Refusal, Unreached};
use weaver_tunnel::i2p::{B32Host, I2pLeg, Peer, SessionState};
use weaver_tunnel::pipe::{DialError, Dialed, DialedStream, InboundListener};

use super::{Answer, HttpFault, Redirected, get};
use crate::core::net::{ClientShape, HttpClients, HttpTarget, NoI2p};

/// A route's I2P leg whose every stream opens at one loopback listener.
/// It records each host it was asked for, by name, or by the `.b32.i2p`
/// name of the hash it was handed, with the port; it is the only thing
/// that reaches the listener.
/// The hosts a test leg was asked for: name, port, and the addresses given.
pub(crate) type Asked = Arc<Mutex<Vec<(String, u16, Vec<IpAddr>)>>>;

pub(crate) struct Hosted {
    at: SocketAddr,
    /// The hosts asked for, with their ports, and no address.
    pub(crate) asked: Asked,
    state: watch::Sender<SessionState>,
    /// What each open answers while it is set.
    pub(crate) refuse: Mutex<Option<Fault>>,
    /// While it holds, an open waits before its stream opens.
    pub(crate) hold: watch::Sender<bool>,
    /// The opens asked of it.
    pub(crate) opens: watch::Sender<usize>,
    /// Whom each open was for, in order.
    pub(crate) callers: Arc<Mutex<Vec<Caller>>>,
}

impl Hosted {
    pub(crate) fn at(at: SocketAddr) -> Self {
        Self {
            at,
            asked: Arc::default(),
            state: watch::Sender::new(SessionState::Down),
            refuse: Mutex::new(None),
            hold: watch::Sender::new(false),
            opens: watch::Sender::new(0),
            callers: Arc::default(),
        }
    }

    fn hosts(&self) -> Vec<String> {
        self.asked
            .lock()
            .iter()
            .map(|(host, ..)| host.clone())
            .collect()
    }
}

#[async_trait::async_trait]
impl I2pLeg for Hosted {
    fn session_state(&self) -> watch::Receiver<SessionState> {
        self.state.subscribe()
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }

    async fn open(
        &self,
        peer: Peer<'_>,
        port: u16,
        caller: Caller,
        _: weaver_tunnel::i2p::session::FirstBytes<'_>,
    ) -> Result<Dialed, DialError> {
        let host = match peer {
            Peer::Hash(hash) => hash.b32_host(),
            Peer::Destination(destination) => destination.hash().b32_host(),
            Peer::Name(name) => name.to_owned(),
        };
        self.asked.lock().push((host, port, Vec::new()));
        self.callers.lock().push(caller);
        self.opens.send_modify(|opens| *opens += 1);
        let mut hold = self.hold.subscribe();
        hold.wait_for(|held| !*held).await.unwrap();
        if let Some(fault) = *self.refuse.lock() {
            return Err(DialError::I2p(fault));
        }
        let socket = weaver_tunnel::test_support::loopback::connect(self.at)
            .await
            .expect("the test's host listens");
        Ok(Dialed {
            stream: DialedStream::Socket(socket),
            outcome: Arc::default(),
            path: Default::default(),
            peer: None,
            source: None,
            setup: None,
            read_mark: None,
        })
    }

    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        panic!("nothing listens on the test's leg")
    }
    async fn bind_datagrams(
        &self,
        _port: u16,
        _takes: weaver_tunnel::i2p::session::DatagramKinds,
    ) -> Result<Box<dyn weaver_tunnel::i2p::I2pDatagrams>, weaver_tunnel::pipe::DialError> {
        Err(weaver_tunnel::i2p::unsupported_datagrams())
    }
}

/// A route that exits on I2P through `leg`, and builds no client.
struct OnI2p(Arc<Hosted>);

impl HttpClients for OnI2p {
    fn client(
        &self,
        _: Option<HttpTarget<'_>>,
        _: &ClientShape,
    ) -> anyhow::Result<reqwest::Client> {
        panic!("a route on I2P builds no client")
    }

    fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
        Some(Arc::clone(&self.0) as Arc<dyn I2pLeg>)
    }
}

async fn listener() -> tokio::net::TcpListener {
    tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap()
}

// The heads of the next `answers.len()` requests at `listener`, each
// answered with its bytes in turn.
fn heads(
    listener: tokio::net::TcpListener,
    answers: Vec<Vec<u8>>,
) -> tokio::task::JoinHandle<Vec<String>> {
    tokio::spawn(async move {
        let mut heads = Vec::new();
        for answer in answers {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                let mut byte = [0u8; 1];
                socket.read_exact(&mut byte).await.unwrap();
                head.push(byte[0]);
            }
            socket.write_all(&answer).await.unwrap();
            socket.shutdown().await.unwrap();
            heads.push(String::from_utf8(head).unwrap());
        }
        heads
    })
}

fn ok(body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

async fn body(mut reply: super::I2pReply) -> Result<Vec<u8>, HttpFault> {
    let mut read = Vec::new();
    while let Some(chunk) = reply.chunk().await? {
        read.extend_from_slice(&chunk);
    }
    Ok(read)
}

fn user_agent() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::USER_AGENT,
        HeaderValue::from_static("Weaver/0.18.0"),
    );
    headers
}

// The request goes out as the route's client writes one: the caller's
// headers in their order, then `accept`, the encodings it reads and `host`,
// names in lower case, then `connection: close`; a `.b32.i2p` host is
// opened at its hash, any other `.i2p` host by its name, at the URL's
// port, or 80 when it names none.
#[tokio::test]
async fn a_get_on_i2p_is_written_as_the_routes_client_writes_it() {
    let listener = listener().await;
    let leg = Hosted::at(listener.local_addr().unwrap());
    let read = heads(listener, vec![ok("named"), ok("hashed")]);
    let url = Url::parse("http://tracker.i2p/announce?a=1&b=%20").unwrap();
    let reply = get(&leg, &url, user_agent(), false, None, Caller::SHARED)
        .await
        .unwrap();
    assert_eq!(reply.status, 200);
    assert_eq!(body(reply).await.unwrap(), b"named");
    let hash = weaver_tunnel::i2p::DestHash::new([9; 32]);
    let b32 = hash.b32_host();
    let url = Url::parse(&format!("http://{b32}:8080/x")).unwrap();
    let reply = get(&leg, &url, user_agent(), false, None, Caller::SHARED)
        .await
        .unwrap();
    assert_eq!(body(reply).await.unwrap(), b"hashed");
    let heads = read.await.unwrap();
    assert_eq!(
        heads[0],
        "GET /announce?a=1&b=%20 HTTP/1.1\r\nuser-agent: Weaver/0.18.0\r\naccept: */*\r\n\
         accept-encoding: zstd,gzip,deflate,br\r\nhost: tracker.i2p\r\n\
         connection: close\r\n\r\n"
    );
    assert_eq!(
        heads[1],
        format!(
            "GET /x HTTP/1.1\r\nuser-agent: Weaver/0.18.0\r\naccept: */*\r\n\
             accept-encoding: zstd,gzip,deflate,br\r\nhost: {b32}:8080\r\n\
             connection: close\r\n\r\n"
        )
    );
    assert_eq!(
        *leg.asked.lock(),
        [("tracker.i2p".to_owned(), 80, vec![]), (b32, 8080, vec![])]
    );
}

// Headers the caller sets stay as set, in its order, and title case writes
// each name capitalised; a range asks for no encoding, and a `Connection`
// the caller sets is the one sent.
#[tokio::test]
async fn the_callers_headers_keep_their_order_and_case() {
    let listener = listener().await;
    let leg = Hosted::at(listener.local_addr().unwrap());
    let read = heads(listener, vec![ok(""), ok("")]);
    let url = Url::parse("http://tracker.i2p/a").unwrap();
    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, HeaderValue::from_static("tracker.i2p"));
    headers.insert(
        header::USER_AGENT,
        HeaderValue::from_static("qBittorrent/5.1.2"),
    );
    headers.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
    headers.insert(header::CONNECTION, HeaderValue::from_static("close"));
    get(&leg, &url, headers, true, None, Caller::SHARED)
        .await
        .unwrap();
    let mut ranged = user_agent();
    ranged.insert(header::RANGE, HeaderValue::from_static("bytes=0-9"));
    get(&leg, &url, ranged, false, None, Caller::SHARED)
        .await
        .unwrap();
    let heads = read.await.unwrap();
    assert_eq!(
        heads[0],
        "GET /a HTTP/1.1\r\nHost: tracker.i2p\r\nUser-Agent: qBittorrent/5.1.2\r\n\
         Accept-Encoding: gzip\r\nConnection: close\r\nAccept: */*\r\n\r\n"
    );
    assert_eq!(
        heads[1],
        "GET /a HTTP/1.1\r\nuser-agent: Weaver/0.18.0\r\nrange: bytes=0-9\r\naccept: */*\r\n\
         host: tracker.i2p\r\nconnection: close\r\n\r\n"
    );
}

// An answer in an encoding the client asked for is read decoded; one the
// caller asked for itself is passed on as it came.
#[tokio::test]
async fn an_answer_in_an_asked_encoding_is_read_decoded() {
    let plain = b"d8:intervali1800e5:peers0:e".repeat(20);
    let mut gzipped = Vec::new();
    async_compression::tokio::bufread::GzipEncoder::new(&plain[..])
        .read_to_end(&mut gzipped)
        .await
        .unwrap();
    let answer = [
        format!(
            "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
            gzipped.len()
        )
        .into_bytes(),
        gzipped.clone(),
    ]
    .concat();
    let listener = listener().await;
    let leg = Hosted::at(listener.local_addr().unwrap());
    let read = heads(listener, vec![answer.clone(), answer]);
    let url = Url::parse("http://tracker.i2p/a").unwrap();
    let reply = get(&leg, &url, user_agent(), false, None, Caller::SHARED)
        .await
        .unwrap();
    assert!(reply.headers.get(header::CONTENT_ENCODING).is_none());
    assert_eq!(body(reply).await.unwrap(), plain);
    let mut own = user_agent();
    own.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
    let reply = get(&leg, &url, own, false, None, Caller::SHARED)
        .await
        .unwrap();
    assert_eq!(body(reply).await.unwrap(), gzipped);
    read.await.unwrap();
}

// A decoded body is read through one buffer it takes at its first read and
// keeps to its end; each chunk is only the bytes that read gave.
#[tokio::test]
async fn a_decoded_body_reads_through_one_buffer() {
    let plain: Vec<u8> = (0..4 * super::READ)
        .map(|at| u8::try_from(at % 251).unwrap())
        .collect();
    let mut gzipped = Vec::new();
    async_compression::tokio::bufread::GzipEncoder::new(&plain[..])
        .read_to_end(&mut gzipped)
        .await
        .unwrap();
    let answer = [
        format!(
            "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
            gzipped.len()
        )
        .into_bytes(),
        gzipped,
    ]
    .concat();
    let listener = listener().await;
    let leg = Hosted::at(listener.local_addr().unwrap());
    let read = heads(listener, vec![answer]);
    let url = Url::parse("http://tracker.i2p/a").unwrap();
    let mut reply = get(&leg, &url, user_agent(), false, None, Caller::SHARED)
        .await
        .unwrap();
    let held = |reply: &super::I2pReply| match &reply.body {
        super::Bodied::Decoded { buf, .. } => (buf.as_ptr(), buf.capacity()),
        super::Bodied::Plain(_) => panic!("the body is decoded"),
    };
    assert_eq!(held(&reply).1, 0);
    let mut decoded = Vec::new();
    let mut first = None;
    while let Some(chunk) = reply.chunk().await.unwrap() {
        assert!(chunk.len() <= super::READ);
        decoded.extend_from_slice(&chunk);
        let now = held(&reply);
        assert_eq!(now.1, super::READ);
        assert_eq!(*first.get_or_insert(now), now);
    }
    assert_eq!(decoded, plain);
    read.await.unwrap();
}

// A decoded body keeps its fault's kind: a stream that ends before its
// length fails as the same answer the body read plain fails with, and
// bytes not in the named encoding are refused as such.
#[tokio::test]
async fn a_decoded_bodys_fault_keeps_its_kind() {
    let plain = b"d8:intervali1800e5:peers0:e".repeat(20);
    let mut gzipped = Vec::new();
    async_compression::tokio::bufread::GzipEncoder::new(&plain[..])
        .read_to_end(&mut gzipped)
        .await
        .unwrap();
    let short = [
        format!(
            "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
            gzipped.len() + 10
        )
        .into_bytes(),
        gzipped[..gzipped.len() / 2].to_vec(),
    ]
    .concat();
    let garbled =
        b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 9\r\n\r\nnot gzip!".to_vec();
    let listener = listener().await;
    let leg = Hosted::at(listener.local_addr().unwrap());
    let read = heads(listener, vec![short.clone(), short, garbled]);
    let url = Url::parse("http://tracker.i2p/a").unwrap();
    // Asked for by the caller, the encoding is passed on as it came.
    let mut own = user_agent();
    own.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
    let reply = get(&leg, &url, own, false, None, Caller::SHARED)
        .await
        .unwrap();
    let Err(HttpFault::Answer(as_came)) = body(reply).await else {
        panic!("a short body fails");
    };
    assert_ne!(as_came, Answer::Encoding);
    let reply = get(&leg, &url, user_agent(), false, None, Caller::SHARED)
        .await
        .unwrap();
    let Err(HttpFault::Answer(decoded)) = body(reply).await else {
        panic!("a short body fails");
    };
    assert_eq!(decoded, as_came);
    let reply = get(&leg, &url, user_agent(), false, None, Caller::SHARED)
        .await
        .unwrap();
    assert!(matches!(
        body(reply).await,
        Err(HttpFault::Answer(Answer::Encoding))
    ));
    read.await.unwrap();
}

// An answer whose head passes the cap is refused before it is parsed
// whole, and one that is not HTTP is refused as such.
#[tokio::test]
async fn an_answer_past_the_head_cap_or_not_http_is_refused() {
    let long = format!(
        "HTTP/1.1 200 OK\r\nX-Long: {}\r\n\r\n",
        "a".repeat(super::HEAD_CAP)
    );
    let many = format!(
        "HTTP/1.1 200 OK\r\n{}\r\n",
        (0..=super::HEADERS)
            .map(|n| format!("X-{n}: 1\r\n"))
            .collect::<String>()
    );
    for (answer, refused) in [
        (long, Answer::Head),
        (many, Answer::Head),
        ("SSH-2.0-not-http\r\n\r\n".to_owned(), Answer::Head),
    ] {
        let listener = listener().await;
        let leg = Hosted::at(listener.local_addr().unwrap());
        let _read = heads(listener, vec![answer.into_bytes()]);
        let url = Url::parse("http://tracker.i2p/a").unwrap();
        let error = get(&leg, &url, user_agent(), false, None, Caller::SHARED)
            .await
            .err()
            .unwrap();
        assert!(
            matches!(error, HttpFault::Answer(answer) if answer == refused),
            "{error:?}"
        );
    }
}

// Only plain HTTP to a host on I2P is carried: nothing is opened for
// `https`, another scheme or a host off I2P.
#[tokio::test]
async fn only_plain_http_to_an_i2p_host_is_carried() {
    let leg = Hosted::at((std::net::Ipv4Addr::LOCALHOST, 9).into());
    for (url, refused) in [
        ("https://tracker.i2p/a", "Https"),
        ("ftp://tracker.i2p/a", "Scheme"),
        ("http://tracker.example/a", "OffI2p"),
        ("http://192.0.2.1/a", "OffI2p"),
    ] {
        let error = get(
            &leg,
            &Url::parse(url).unwrap(),
            user_agent(),
            false,
            None,
            Caller::SHARED,
        )
        .await
        .err()
        .unwrap();
        let named = match error {
            HttpFault::Https => "Https",
            HttpFault::Scheme => "Scheme",
            HttpFault::OffI2p => "OffI2p",
            other => panic!("{url}: {other:?}"),
        };
        assert_eq!(named, refused, "{url}");
    }
    assert!(leg.asked.lock().is_empty());
}

// The router's answer to an open is carried typed, as the cause.
#[tokio::test]
async fn the_routers_refusal_is_carried_typed() {
    let leg = Hosted::at((std::net::Ipv4Addr::LOCALHOST, 9).into());
    for fault in [
        Fault::Unreached(Unreached::NotFound),
        Fault::Unreached(Unreached::Refused(Refusal::Expired)),
        Fault::Unreached(Unreached::Unanswered),
        Fault::Name(NameFault::Unknown),
    ] {
        *leg.refuse.lock() = Some(fault);
        let url = Url::parse("http://tracker.i2p/a").unwrap();
        let error = get(&leg, &url, user_agent(), false, None, Caller::SHARED)
            .await
            .err()
            .unwrap();
        assert_eq!(error.router(), Some(fault), "{error:?}");
    }
}

// A fetch on a route that exits on I2P follows a redirect on I2P, and
// refuses one off it, a host off I2P, and an `.i2p` host on a route with
// no I2P, without building a client.
#[tokio::test]
async fn a_fetch_on_i2p_stays_on_i2p() {
    let listener = listener().await;
    let leg = Arc::new(Hosted::at(listener.local_addr().unwrap()));
    let moved = |to: &str| {
        format!("HTTP/1.1 302 Found\r\nLocation: {to}\r\nContent-Length: 0\r\n\r\n").into_bytes()
    };
    let read = heads(
        listener,
        vec![
            moved("/there?x=1"),
            ok("file"),
            moved("http://example.com/"),
        ],
    );
    let clients = OnI2p(Arc::clone(&leg));
    let mut reply = crate::reply::fetch(&clients, &Url::parse("http://files.i2p/here").unwrap())
        .await
        .unwrap();
    assert_eq!(reply.status(), 200);
    assert_eq!(reply.chunk().await.unwrap().as_deref(), Some(&b"file"[..]));
    let error = crate::reply::fetch(&clients, &Url::parse("http://files.i2p/off").unwrap())
        .await
        .err()
        .unwrap();
    assert!(
        matches!(
            error.downcast_ref::<HttpFault>(),
            Some(HttpFault::Redirect(Redirected::OffI2p))
        ),
        "{error:#}"
    );
    let heads = read.await.unwrap();
    assert!(
        heads[1].starts_with("GET /there?x=1 HTTP/1.1\r\n"),
        "{}",
        heads[1]
    );
    assert_eq!(leg.hosts(), ["files.i2p", "files.i2p", "files.i2p"]);

    let error = crate::reply::fetch(&clients, &Url::parse("http://example.com/").unwrap())
        .await
        .err()
        .unwrap();
    assert!(
        matches!(error.downcast_ref::<HttpFault>(), Some(HttpFault::OffI2p)),
        "{error:#}"
    );
    let error = crate::reply::fetch(
        &*crate::test_support::loopback(),
        &Url::parse("http://files.i2p/").unwrap(),
    )
    .await
    .err()
    .unwrap();
    assert!(error.is::<NoI2p>(), "{error:#}");
    assert_eq!(leg.asked.lock().len(), 3);
}
