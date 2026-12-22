// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::ingest::busy_host::{BusyHost, Host};
use crate::torrents::identity::IDENTITY;

async fn read_request(stream: &mut tokio::net::TcpStream) -> String {
    let mut request = Vec::new();
    let mut buf = [0_u8; 1024];
    loop {
        let read = stream.read(&mut buf).await.unwrap();
        if read == 0 {
            break;
        }
        request.extend_from_slice(&buf[..read]);
        if request
            .array_windows::<4>()
            .any(|window| window == b"\r\n\r\n")
        {
            break;
        }
    }
    String::from_utf8_lossy_owned(request)
}

#[tokio::test]
async fn the_cookie_goes_with_the_request_and_the_body_comes_back() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let body = b"d4:infod4:name1:aee";
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = read_request(&mut stream).await;
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/x-bittorrent\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(body).await.unwrap();
        request
    });
    let url = reqwest::Url::parse(&format!("http://{addr}/a.torrent?passkey=k")).unwrap();

    let bytes = fetch_torrent_url(
        &crate::proxies::direct_runtime(),
        TorrentScope::Default,
        &url,
        Some("uid=1; pass=2"),
        IDENTITY,
    )
    .await
    .unwrap();

    assert_eq!(bytes, body);
    let request = server.await.unwrap().to_ascii_lowercase();
    assert!(request.starts_with("get /a.torrent?passkey=k http/1.1"));
    assert!(request.contains("cookie: uid=1; pass=2"), "{request}");
    assert!(
        request.contains(&format!(
            "user-agent: {}",
            IDENTITY.user_agent().to_ascii_lowercase()
        )),
        "{request}"
    );
}

#[test]
fn the_cookie_goes_to_the_host_named_and_never_down_to_http() {
    let url = |url: &str| reqwest::Url::parse(url).unwrap();
    let first = url("https://site.invalid/a.torrent");
    for (current, sent) in [
        ("https://site.invalid/b.torrent", true),
        ("https://site.invalid:8443/b.torrent", true),
        ("http://site.invalid/b.torrent", false),
        ("http://site.invalid:8080/b.torrent", false),
        ("https://other.invalid/b.torrent", false),
        ("https://cdn.site.invalid/b.torrent", false),
    ] {
        assert_eq!(sends_cookie(&first, &url(current)), sent, "{current}");
    }
    // A fetch that began over http may go up to https.
    let first = url("http://site.invalid/a.torrent");
    for (current, sent) in [
        ("http://site.invalid:8080/b.torrent", true),
        ("https://site.invalid/b.torrent", true),
        ("http://other.invalid/b.torrent", false),
    ] {
        assert_eq!(sends_cookie(&first, &url(current)), sent, "{current}");
    }
}

// A redirect to the same host on another port carries the cookie on.
#[tokio::test]
async fn the_cookie_follows_a_redirect_to_another_port_of_the_host() {
    let first = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url =
        reqwest::Url::parse(&format!("http://{}/a.torrent", first.local_addr().unwrap())).unwrap();
    let next = format!("http://{}/b.torrent", second.local_addr().unwrap());
    let body = b"d4:infod4:name1:aee";
    let redirect = tokio::spawn(async move {
        let (mut stream, _) = first.accept().await.unwrap();
        let request = read_request(&mut stream).await;
        let head = format!(
            "HTTP/1.1 302 Found\r\nLocation: {next}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        request
    });
    let answer = tokio::spawn(async move {
        let (mut stream, _) = second.accept().await.unwrap();
        let request = read_request(&mut stream).await;
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(body).await.unwrap();
        request
    });

    let bytes = fetch_torrent_url(
        &crate::proxies::direct_runtime(),
        TorrentScope::Default,
        &url,
        Some("uid=1; pass=2"),
        IDENTITY,
    )
    .await
    .unwrap();

    assert_eq!(bytes, body);
    for request in [redirect.await.unwrap(), answer.await.unwrap()] {
        let request = request.to_ascii_lowercase();
        assert!(request.contains("cookie: uid=1; pass=2"), "{request}");
    }
}

#[tokio::test]
async fn a_private_destination_is_refused_before_connecting() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = reqwest::Url::parse(&format!(
        "http://{}/a.torrent",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let runtime = crate::proxies::direct_runtime();
    runtime.set_allow_private_network(false);

    let error = fetch_torrent_url(&runtime, TorrentScope::Default, &url, None, IDENTITY)
        .await
        .unwrap_err();

    assert!(error.to_string().contains("not allowed"), "{error}");
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

// A refusal says who asks to be left alone, and for how long: an hour when
// it says only that too much was asked, and never longer than a day.
#[tokio::test]
async fn a_refusal_says_for_how_long_its_host_is_busy() {
    for (status, after, secs) in [
        (429, Some("120"), Some(120)),
        (429, None, Some(3_600)),
        (429, Some("not a time"), Some(3_600)),
        (503, Some("9999999"), Some(86_400)),
        (503, None, None),
        (404, None, None),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/a.torrent", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            read_request(&mut stream).await;
            let after = after.map_or(String::new(), |after| format!("Retry-After: {after}\r\n"));
            let head = format!(
                "HTTP/1.1 {status} No\r\n{after}Content-Length: 0\r\nConnection: close\r\n\r\n"
            );
            stream.write_all(head.as_bytes()).await.unwrap();
        });
        let error = fetch_torrent_url(
            &crate::proxies::direct_runtime(),
            TorrentScope::Default,
            &reqwest::Url::parse(&url).unwrap(),
            None,
            IDENTITY,
        )
        .await
        .unwrap_err();
        server.await.unwrap();
        let status = reqwest::StatusCode::from_u16(status).unwrap();
        let refused = TorrentFetchError::Status {
            status,
            busy: secs.map(|secs| BusyHost {
                host: Host::of(&reqwest::Url::parse(&url).unwrap()).unwrap(),
                secs,
            }),
        };
        assert_eq!(error, refused);
        assert_eq!(error.to_string(), format!("HTTP {status}"));
    }
}

#[tokio::test]
async fn a_body_past_the_cap_is_refused() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let limit = weaver_torrent::MAX_TORRENT_FILE_BYTES;
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        read_request(&mut stream).await;
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            limit + 1
        );
        stream.write_all(head.as_bytes()).await.unwrap();
    });
    let url = reqwest::Url::parse(&format!("http://{addr}/big.torrent")).unwrap();

    let error = fetch_torrent_url(
        &crate::proxies::direct_runtime(),
        TorrentScope::Default,
        &url,
        None,
        IDENTITY,
    )
    .await
    .unwrap_err();

    server.await.unwrap();
    assert!(matches!(error, TorrentFetchError::TooLarge(_)), "{error}");
    assert!(error.to_string().contains("exceeds"), "{error}");
}
