// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use hyper::header::{self, HeaderMap, HeaderValue};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::hosted::Hosted;
use super::{Answer, HttpFault, Progress, Reply, Scheme, Target};
use crate::i2p::session::{Caller, Fault, NameFault, Refusal, Unreached};
use crate::i2p::{B32Host, I2pLeg};

// A URL of these tests: this crate has no URL parser, and is handed the
// parts of one its caller parsed.
struct Url(hyper::Uri);

impl Url {
    fn parse(url: &str) -> Result<Self, HttpFault> {
        url.parse().map(Self).map_err(|_| HttpFault::Request)
    }
}

async fn get(
    leg: &dyn I2pLeg,
    url: &Url,
    headers: HeaderMap,
    title_case: bool,
    progress: Option<&Progress>,
    caller: Caller,
) -> Result<Reply, HttpFault> {
    let target = Target {
        scheme: Scheme::of(url.0.scheme_str().unwrap()),
        host: url.0.host(),
        port: url.0.port_u16(),
        path: url.0.path(),
        query: url.0.query(),
    };
    super::get(leg, target, headers, title_case, progress, caller).await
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

async fn body(mut reply: Reply) -> Result<Vec<u8>, HttpFault> {
    let mut read = Vec::new();
    while let Some(chunk) = reply.body.chunk().await.map_err(HttpFault::Answer)? {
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
    let hash = crate::i2p::DestHash::new([9; 32]);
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
