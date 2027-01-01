// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// CAPABILITIES and HEAD replies are read whole within one command timeout and
// within a small size, whatever the server goes on sending.

use super::*;
use crate::codec::SMALL_REPLY_LENGTH;
use crate::response_fault::ResponseFault;

// How a server answers CAPABILITIES and HEAD.
#[derive(Clone, Copy)]
enum SmallReply {
    Ordinary,
    // The status line, then lines until the client hangs up.
    Endless,
    // The status line, then a block a little over the limit, and its end.
    TooLong,
}

// The article every BODY is answered with.
const BODY_LEN: usize = 2 * SMALL_REPLY_LENGTH;

// A plain server that greets one connection and answers it until the client
// hangs up.
fn spawn_server(reply: SmallReply) -> (ServerConfig, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"200 ready\r\n").unwrap();
        let mut lines = std::io::BufReader::new(socket.try_clone().unwrap()).lines();
        while let Some(Ok(command)) = lines.next() {
            let answered = if command == "CAPABILITIES" {
                send_block(&mut socket, "101 list follows", "READER\r\nPOST\r\n", reply)
            } else if command.starts_with("HEAD ") {
                send_block(&mut socket, "221 0 headers follow", "Subject: a\r\n", reply)
            } else if command.starts_with("BODY ") {
                let mut body = b"222 0 body follows\r\n".to_vec();
                body.extend_from_slice(&yenc_body(&vec![b'a'; BODY_LEN]));
                body.extend_from_slice(b".\r\n");
                socket.write_all(&body)
            } else {
                socket.write_all(b"430 no such article\r\n")
            };
            if answered.is_err() {
                break;
            }
        }
    });
    (probe_config(port), handle)
}

fn send_block(
    socket: &mut std::net::TcpStream,
    status: &str,
    block: &str,
    reply: SmallReply,
) -> io::Result<()> {
    socket.write_all(format!("{status}\r\n").as_bytes())?;
    match reply {
        SmallReply::Ordinary => socket.write_all(format!("{block}.\r\n").as_bytes()),
        SmallReply::Endless => loop {
            socket.write_all(b"X-LINE\r\n")?;
        },
        SmallReply::TooLong => {
            let long = "X-LINE\r\n".repeat(SMALL_REPLY_LENGTH / 8 + 1);
            socket.write_all(format!("{long}.\r\n").as_bytes())
        }
    }
}

// The two requests whose replies are bounded.
const REQUESTS: [fn(&mut BlockingNntpConnection) -> Result<()>; 2] = [
    |conn| conn.fetch_capabilities(),
    |conn| {
        conn.probe_exists(&["<held@silver.horizon>".to_string()])
            .map(drop)
    },
];

// The reply never stops arriving, so no single read ever waits: only the
// time the whole reply has can end it.
#[test]
fn a_reply_that_never_ends_is_given_up_at_the_command_timeout() {
    for request in REQUESTS {
        let (config, server) = spawn_server(SmallReply::Endless);
        crate::server_caps::forget(&config.host, config.port);
        let mut conn = BlockingNntpConnection::connect(&config).unwrap();
        conn.reply_clock = TransferClock::EACH_READING;

        let error = request(&mut conn).unwrap_err();

        assert!(matches!(error, NntpError::SoftTimeout(_)), "{error:?}");
        assert!(conn.poisoned);
        drop(conn);
        server.join().unwrap();
    }
}

#[test]
fn a_reply_over_the_small_limit_is_refused() {
    for request in REQUESTS {
        let (config, server) = spawn_server(SmallReply::TooLong);
        crate::server_caps::forget(&config.host, config.port);
        let mut conn = BlockingNntpConnection::connect(&config).unwrap();

        let error = request(&mut conn).unwrap_err();

        assert!(
            matches!(
                error,
                NntpError::MalformedResponse(ResponseFault::BlockTooLarge)
            ),
            "{error:?}"
        );
        assert!(conn.poisoned);
        drop(conn);
        server.join().unwrap();
    }
}

// Ordinary replies pass, and the article after them on the same connection is
// not held to their limit.
#[test]
fn ordinary_replies_pass_and_a_large_article_after_them_does() {
    let (config, server) = spawn_server(SmallReply::Ordinary);
    crate::server_caps::forget(&config.host, config.port);
    let mut conn = BlockingNntpConnection::connect(&config).unwrap();

    conn.fetch_capabilities().unwrap();
    assert!(conn.capabilities.supports_post());
    assert_eq!(
        conn.probe_exists(&["<held@silver.horizon>".to_string()])
            .unwrap(),
        vec![true]
    );
    let article = conn.stream_yenc_article("<held@silver.horizon>").unwrap();
    assert_eq!(article.to_data(), vec![b'a'; BODY_LEN]);
    assert!(!conn.poisoned);

    drop(conn);
    server.join().unwrap();
}
