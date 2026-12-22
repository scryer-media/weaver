// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

use http::header::{self, HeaderMap, HeaderValue};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use url::Url;
use weaver_tunnel::i2p::I2pLeg;
use weaver_tunnel::i2p::http::hosted::Hosted;
use weaver_tunnel::i2p::http::{Answer, HttpFault, Redirected};
use weaver_tunnel::i2p::session::Caller;

use super::get;
use crate::core::net::{ClientShape, HttpClients, HttpTarget, NoI2p};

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
