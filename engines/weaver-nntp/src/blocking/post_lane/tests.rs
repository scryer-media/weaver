// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread::JoinHandle;

use super::super::time_left;
use super::*;
use crate::connection::PipeliningCapability;
use crate::fused_yenc::FusedArticleBody;
use crate::post_article::{PostHeaders, PostPart, build_article};
use crate::transfer::{QuotaRejection, ServerTransferSnapshot, StableServerId, TransferScope};
use weaver_yenc::CrcVerification;

const LISTS_POST: &[u8] = b"101 Capability list:\r\nVERSION 2\r\nREADER\r\nPOST\r\n.\r\n";
const LISTS_NO_POST: &[u8] = b"101 Capability list:\r\nVERSION 2\r\nREADER\r\n.\r\n";

// One scripted exchange after the greeting. A CAPABILITIES line is answered
// with the server's listing wherever it comes, and is not a step.
enum Step {
    // Read a command line that starts with the text, then write the reply.
    Answer(&'static str, &'static [u8]),
    // Read an article to its terminator, keep it, then write the reply.
    TakeArticle(&'static [u8]),
    // Read an article to its terminator, keep it, then hang up.
    TakeArticleThenHangUp,
    // Read this many bytes of an article, then hang up.
    HangUpMidArticle(usize),
    // Read this many bytes of an article, write the reply, then hang up.
    AnswerMidArticleThenHangUp(usize, &'static [u8]),
    // Read a command line that starts with the text, then hang up.
    HangUpAfter(&'static str),
    // Answer a BODY with the body of the last article kept.
    ServeKeptBody,
}

// What the server read.
#[derive(Default)]
struct Seen {
    // Every command line, CAPABILITIES included.
    commands: Vec<String>,
    // Each article as read, without its terminator.
    articles: Vec<Vec<u8>>,
    // Every byte read after the last step, until the client went away.
    after_steps: Vec<u8>,
}

// A news server on loopback that greets one connection with 200 and runs
// `steps`. After the steps it answers QUIT and reads until the client goes
// away.
fn spawn_server(listing: &'static [u8], steps: Vec<Step>) -> (ServerConfig, JoinHandle<Seen>) {
    spawn_server_greeting(b"200 posting allowed\r\n", listing, steps)
}

fn spawn_server_greeting(
    greeting: &'static [u8],
    listing: &'static [u8],
    steps: Vec<Step>,
) -> (ServerConfig, JoinHandle<Seen>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(greeting).unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        let mut seen = Seen::default();
        for step in steps {
            match step {
                Step::Answer(command, reply) => {
                    read_command(&mut reader, &mut socket, listing, &mut seen, command);
                    socket.write_all(reply).unwrap();
                }
                Step::TakeArticle(reply) => {
                    seen.articles.push(read_article(&mut reader));
                    socket.write_all(reply).unwrap();
                }
                Step::TakeArticleThenHangUp => {
                    seen.articles.push(read_article(&mut reader));
                    return seen;
                }
                Step::HangUpMidArticle(bytes) => {
                    let mut part = vec![0; bytes];
                    reader.read_exact(&mut part).unwrap();
                    seen.articles.push(part);
                    return seen;
                }
                Step::AnswerMidArticleThenHangUp(bytes, reply) => {
                    let mut part = vec![0; bytes];
                    reader.read_exact(&mut part).unwrap();
                    seen.articles.push(part);
                    socket.write_all(reply).unwrap();
                    return seen;
                }
                Step::HangUpAfter(command) => {
                    read_command(&mut reader, &mut socket, listing, &mut seen, command);
                    return seen;
                }
                Step::ServeKeptBody => {
                    let line = read_command(&mut reader, &mut socket, listing, &mut seen, "BODY ");
                    let id = line.trim_start_matches("BODY ").to_string();
                    let article = seen.articles.last().unwrap();
                    let body_at = article.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                    socket
                        .write_all(format!("222 0 {id} body follows\r\n").as_bytes())
                        .unwrap();
                    socket.write_all(&article[body_at..]).unwrap();
                    socket.write_all(b".\r\n").unwrap();
                }
            }
        }
        loop {
            let mut line = Vec::new();
            match reader.read_until(b'\n', &mut line) {
                Ok(0) | Err(_) => return seen,
                Ok(_) => {}
            }
            seen.after_steps.extend_from_slice(&line);
            if line.eq_ignore_ascii_case(b"QUIT\r\n") {
                let _ = socket.write_all(b"205 closing\r\n");
            }
        }
    });
    let config = ServerConfig {
        host: "127.0.0.1".into(),
        port,
        tls: false,
        pipelining: PipeliningCapability::Known(false),
        connect_timeout: Duration::from_secs(5),
        command_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    server_caps::forget(&config.host, config.port);
    (config, handle)
}

// Read the next command line, answering any CAPABILITIES on the way.
fn read_command(
    reader: &mut BufReader<TcpStream>,
    socket: &mut TcpStream,
    listing: &[u8],
    seen: &mut Seen,
    expected: &str,
) -> String {
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let line = line.trim_end_matches(['\r', '\n']).to_string();
        seen.commands.push(line.clone());
        if line.eq_ignore_ascii_case("CAPABILITIES") {
            socket.write_all(listing).unwrap();
            continue;
        }
        assert!(
            line.starts_with(expected),
            "expected {expected:?}, read {line:?}"
        );
        return line;
    }
}

fn read_article(reader: &mut BufReader<TcpStream>) -> Vec<u8> {
    let mut article = Vec::new();
    loop {
        let start = article.len();
        let read = reader.read_until(b'\n', &mut article).unwrap();
        assert_ne!(read, 0, "the article ended without its terminator");
        if &article[start..] == b".\r\n" {
            article.truncate(start);
            return article;
        }
    }
}

// `raw` as the last of two parts, the first part `FIRST_PART_BYTES` long,
// carrying `file_crc32`.
fn last_part_article(message_id: &str, raw: &[u8], file_crc32: u32) -> (Vec<u8>, u32) {
    const FIRST_PART_BYTES: u64 = 750_000;
    let newsgroups = vec!["alt.binaries.test".to_string()];
    let headers = PostHeaders {
        from: "Poster <poster@example.invalid>",
        newsgroups: &newsgroups,
        subject: "[1/1] - \"file.bin\" yEnc (2/2)",
        message_id,
        date_unix: 1_796_670_000,
    };
    let part = PostPart {
        name: "file.bin",
        file_size: FIRST_PART_BYTES + raw.len() as u64,
        part: 2,
        total_parts: 2,
        begin: FIRST_PART_BYTES,
        line_length: 128,
        file_crc32: Some(file_crc32),
    };
    let mut out = Vec::new();
    let built = build_article(&headers, &part, raw, &mut out).unwrap();
    (out, built.pcrc32)
}

fn small_article() -> Vec<u8> {
    let newsgroups = vec!["alt.binaries.test".to_string()];
    let headers = PostHeaders {
        from: "Poster <poster@example.invalid>",
        newsgroups: &newsgroups,
        subject: "[1/1] - \"small.bin\" yEnc (1/1)",
        message_id: "small@example.invalid",
        date_unix: 1_796_670_000,
    };
    let raw = b"a small part";
    let part = PostPart {
        name: "small.bin",
        file_size: raw.len() as u64,
        part: 1,
        total_parts: 1,
        begin: 0,
        line_length: 128,
        file_crc32: None,
    };
    let mut out = Vec::new();
    build_article(&headers, &part, raw, &mut out).unwrap();
    out
}

// An article far larger than both sockets' buffers, so its write is still
// under way when the server goes.
fn huge_article() -> Vec<u8> {
    let mut huge = Vec::with_capacity(64 << 20);
    while huge.len() < 64 << 20 {
        huge.extend_from_slice(&[b'a'; 126]);
        huge.extend_from_slice(b"\r\n");
    }
    huge
}

fn finish(lane: BlockingPostLane, server: JoinHandle<Seen>) -> Seen {
    lane.quit();
    server.join().unwrap()
}

#[test]
fn a_posted_article_reads_back_whole() {
    let raw: Vec<u8> = (0..300_000u32).map(|i| (i * 31 + i / 7) as u8).collect();
    // The last part of a file: it carries the whole file's CRC32 too.
    let (built, pcrc32) = last_part_article("<round.trip@example.invalid>", &raw, 0x1234_5678);
    let (config, server) = spawn_server(
        LISTS_NO_POST,
        vec![
            Step::Answer("POST", b"340 send article\r\n"),
            Step::TakeArticle(b"240 article posted\r\n"),
            Step::ServeKeptBody,
        ],
    );

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    assert!(lane.greeting_allows_posting());
    // A listing without POST is advisory; the server's 340 settles it.
    assert_eq!(lane.posting(), Posting::NotAdvertised);
    lane.post(&built).unwrap();
    assert_eq!(lane.posting(), Posting::Accepted);
    assert!(lane.is_healthy());

    let fetched = lane
        .conn
        .stream_yenc_article("<round.trip@example.invalid>")
        .unwrap();
    let FusedArticleBody::Yenc(result) = &fetched.body else {
        panic!("the article came back as uuencode");
    };
    assert_eq!(result.part_crc, pcrc32);
    assert_eq!(result.expected_part_crc, Some(pcrc32));
    assert_eq!(result.expected_file_crc, Some(0x1234_5678));
    assert_ne!(pcrc32, 0x1234_5678);
    assert_eq!(result.crc_status, CrcVerification::Verified);
    assert_eq!(fetched.into_data(), raw);

    let seen = finish(lane, server);
    assert_eq!(seen.articles, vec![built]);
    assert_eq!(
        seen.commands,
        ["CAPABILITIES", "POST", "BODY <round.trip@example.invalid>"]
    );
    assert_eq!(seen.after_steps, b"QUIT\r\n");
    server_caps::forget(&config.host, config.port);
}

// A server that answers POST with 440 reads no byte of the article: the next
// thing it reads is QUIT.
#[test]
fn no_article_byte_is_sent_before_the_340() {
    let (config, server) = spawn_server(
        LISTS_POST,
        vec![Step::Answer("POST", b"440 posting not permitted\r\n")],
    );

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    assert_eq!(lane.posting(), Posting::Advertised);
    let failure = lane.post(&small_article()).unwrap_err();
    assert_eq!(failure.point, PostPoint::BeforeArticle);
    assert!(matches!(failure.error, NntpError::PostingNotPermitted));
    assert_eq!(
        failure.verdict(),
        PostVerdict {
            disposition: PostDisposition::ServerRefusesPosting,
            keep_connection: true,
        }
    );
    assert!(lane.is_healthy());
    // The answer to POST overrides the listing.
    assert_eq!(lane.posting(), Posting::Refused);

    let seen = finish(lane, server);
    assert!(seen.articles.is_empty());
    assert_eq!(seen.after_steps, b"QUIT\r\n");
    server_caps::forget(&config.host, config.port);
}

#[test]
fn a_server_without_post_refuses_posting() {
    let (config, server) = spawn_server(
        LISTS_NO_POST,
        vec![Step::Answer("POST", b"500 command not recognized\r\n")],
    );

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    let failure = lane.post(&small_article()).unwrap_err();
    assert_eq!(failure.point, PostPoint::BeforeArticle);
    assert!(matches!(failure.error, NntpError::CommandNotRecognized));
    assert_eq!(
        failure.verdict().disposition,
        PostDisposition::ServerRefusesPosting
    );
    assert!(lane.is_healthy());
    assert_eq!(lane.posting(), Posting::Refused);

    let seen = finish(lane, server);
    assert_eq!(seen.after_steps, b"QUIT\r\n");
    server_caps::forget(&config.host, config.port);
}

// A 441 keeps its text and the connection, at either reply, and the lane
// posts again on the same connection.
#[test]
fn a_rejected_article_keeps_its_text_and_the_connection() {
    let (config, server) = spawn_server(
        LISTS_POST,
        vec![
            Step::Answer("POST", b"441 Posting failed: group closed\r\n"),
            Step::Answer("POST", b"340 send article\r\n"),
            Step::TakeArticle(b"441 437 Duplicate Message-ID\r\n"),
            Step::Answer("POST", b"340 send article\r\n"),
            Step::TakeArticle(b"240 article posted\r\n"),
        ],
    );
    let built = small_article();

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    let failure = lane.post(&built).unwrap_err();
    assert_eq!(failure.point, PostPoint::BeforeArticle);
    assert!(matches!(
        &failure.error,
        NntpError::PostingFailed { message } if message == "Posting failed: group closed"
    ));
    assert_eq!(
        failure.verdict(),
        PostVerdict {
            disposition: PostDisposition::Rejected,
            keep_connection: true,
        }
    );

    let failure = lane.post(&built).unwrap_err();
    assert_eq!(failure.point, PostPoint::AwaitingReply);
    assert!(matches!(
        &failure.error,
        NntpError::PostingFailed { message } if message == "437 Duplicate Message-ID"
    ));
    assert_eq!(failure.verdict().disposition, PostDisposition::Rejected);
    assert!(lane.is_healthy());

    lane.post(&built).unwrap();
    let seen = finish(lane, server);
    assert_eq!(seen.articles, vec![built.clone(), built]);
    assert_eq!(seen.after_steps, b"QUIT\r\n");
    server_caps::forget(&config.host, config.port);
}

// Every dropped connection is gone for good: the next post fails before the
// article without a byte on the wire, and the lane closes without QUIT.
fn assert_dropped(lane: &mut BlockingPostLane) {
    assert!(!lane.is_healthy());
    let again = lane.post(&small_article()).unwrap_err();
    assert_eq!(again.point, PostPoint::BeforeArticle);
}

#[test]
fn tls_required_is_the_server_configuration() {
    let (config, server) = spawn_server(
        LISTS_POST,
        vec![Step::Answer("POST", b"483 encryption required\r\n")],
    );

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    let failure = lane.post(&small_article()).unwrap_err();
    assert!(matches!(failure.error, NntpError::TlsRequired));
    assert_eq!(
        failure.verdict(),
        PostVerdict {
            disposition: PostDisposition::ServerConfiguration,
            keep_connection: false,
        }
    );
    assert_dropped(&mut lane);
    assert!(matches!(
        lane.post(&small_article()).unwrap_err().error,
        NntpError::TlsRequired
    ));

    let seen = finish(lane, server);
    assert!(seen.after_steps.is_empty());
    server_caps::forget(&config.host, config.port);
}

// Every reply to POST that drops the connection, at the first reply and at
// the reply to the article. The listing stays as it was: only 340, 440 and a
// 500 to POST say anything about posting.
#[test]
fn every_dropping_reply_drops_the_connection() {
    use PostDisposition::*;
    const ROWS: &[(&[u8], &str, PostDisposition, PostDisposition)] = &[
        (
            b"400 service going down\r\n",
            "ServiceUnavailable",
            ResendSameId,
            CheckBeforeResend,
        ),
        (
            b"480 authentication required\r\n",
            "AuthenticationRequired",
            ResendSameId,
            CheckBeforeResend,
        ),
        (
            b"481 authentication failed\r\n",
            "AuthenticationFailed",
            WaitForCredentials,
            WaitForCredentials,
        ),
        (
            b"482 authentication rejected\r\n",
            "AuthenticationRejected",
            WaitForCredentials,
            WaitForCredentials,
        ),
        (
            b"483 encryption required\r\n",
            "TlsRequired",
            ServerConfiguration,
            ServerConfiguration,
        ),
        (
            b"502 service unavailable\r\n",
            "ServiceUnavailable",
            ResendSameId,
            CheckBeforeResend,
        ),
        (
            b"400 too many connections\r\n",
            "TooManyConnections",
            WaitForConnectionRoom,
            WaitForConnectionRoom,
        ),
        (
            b"502 Too Many Connections\r\n",
            "TooManyConnections",
            WaitForConnectionRoom,
            WaitForConnectionRoom,
        ),
        (
            b"299 something else\r\n",
            "UnexpectedResponse",
            CheckBeforeResend,
            CheckBeforeResend,
        ),
    ];
    for &(reply, class, before, awaiting) in ROWS {
        for (steps, point, disposition) in [
            (
                vec![Step::Answer("POST", reply)],
                PostPoint::BeforeArticle,
                before,
            ),
            (
                vec![
                    Step::Answer("POST", b"340 send article\r\n"),
                    Step::TakeArticle(reply),
                ],
                PostPoint::AwaitingReply,
                awaiting,
            ),
        ] {
            let context = format!("{} at {point:?}", String::from_utf8_lossy(reply).trim_end());
            let (config, server) = spawn_server(LISTS_POST, steps);
            let mut lane = BlockingPostLane::connect(&config).unwrap();
            let failure = lane.post(&small_article()).unwrap_err();
            assert_eq!(failure.point, point, "{context}");
            assert_eq!(name(&failure.error), class, "{context}");
            assert_eq!(
                failure.verdict(),
                PostVerdict {
                    disposition,
                    keep_connection: false,
                },
                "{context}"
            );
            assert_eq!(
                lane.posting(),
                if point == PostPoint::BeforeArticle {
                    Posting::Advertised
                } else {
                    Posting::Accepted
                },
                "{context}"
            );
            assert_dropped(&mut lane);
            let seen = finish(lane, server);
            assert!(seen.after_steps.is_empty(), "{context}");
            server_caps::forget(&config.host, config.port);
        }
    }
}

// B with a reply: the server answers 400 part way through the article and
// hangs up. The write fails first, so the article never went out whole.
#[test]
fn a_reply_while_sending_resends_under_the_same_id() {
    let (config, server) = spawn_server(
        LISTS_POST,
        vec![
            Step::Answer("POST", b"340 send article\r\n"),
            Step::AnswerMidArticleThenHangUp(4096, b"400 service going down\r\n"),
        ],
    );
    let huge = huge_article();

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    let failure = lane.post(&huge).unwrap_err();
    assert_eq!(failure.point, PostPoint::Sending, "{:?}", failure.error);
    assert_eq!(
        failure.verdict(),
        PostVerdict {
            disposition: PostDisposition::ResendSameId,
            keep_connection: false,
        }
    );
    assert_eq!(lane.posting(), Posting::Accepted);
    assert_dropped(&mut lane);

    let seen = finish(lane, server);
    assert_eq!(seen.articles, vec![huge[..4096].to_vec()]);
    server_caps::forget(&config.host, config.port);
}

// A reply the lane cannot place means the server may hold the article,
// before the article as after it.
#[test]
fn an_unexpected_reply_checks_before_resending() {
    for (steps, point) in [
        (
            vec![Step::Answer("POST", b"299 something else\r\n")],
            PostPoint::BeforeArticle,
        ),
        (
            vec![
                Step::Answer("POST", b"340 send article\r\n"),
                Step::TakeArticle(b"340 send article\r\n"),
            ],
            PostPoint::AwaitingReply,
        ),
    ] {
        let (config, server) = spawn_server(LISTS_POST, steps);
        let mut lane = BlockingPostLane::connect(&config).unwrap();
        let failure = lane.post(&small_article()).unwrap_err();
        assert_eq!(failure.point, point);
        assert!(matches!(
            failure.error,
            NntpError::UnexpectedResponse { .. }
        ));
        assert_eq!(
            failure.verdict(),
            PostVerdict {
                disposition: PostDisposition::CheckBeforeResend,
                keep_connection: false,
            }
        );
        assert_dropped(&mut lane);
        let seen = finish(lane, server);
        assert!(seen.after_steps.is_empty());
        server_caps::forget(&config.host, config.port);
    }
}

// A: the server hangs up after reading POST. Nothing was sent.
#[test]
fn a_hang_up_before_the_340_resends_under_the_same_id() {
    let (config, server) = spawn_server(LISTS_POST, vec![Step::HangUpAfter("POST")]);

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    let failure = lane.post(&small_article()).unwrap_err();
    assert_eq!(failure.point, PostPoint::BeforeArticle);
    assert!(
        crate::blocking::is_connection_error(&failure.error),
        "{:?}",
        failure.error
    );
    assert_eq!(
        failure.verdict(),
        PostVerdict {
            disposition: PostDisposition::ResendSameId,
            keep_connection: false,
        }
    );
    assert_dropped(&mut lane);

    let seen = finish(lane, server);
    assert!(seen.articles.is_empty());
    server_caps::forget(&config.host, config.port);
}

// B: the server hangs up while the article is still being written. The
// article is far larger than both sockets' buffers, so the write is still
// under way when the server goes.
#[test]
fn a_hang_up_while_sending_resends_under_the_same_id() {
    let (config, server) = spawn_server(
        LISTS_POST,
        vec![
            Step::Answer("POST", b"340 send article\r\n"),
            Step::HangUpMidArticle(4096),
        ],
    );
    let huge = huge_article();

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    let failure = lane.post(&huge).unwrap_err();
    assert_eq!(failure.point, PostPoint::Sending, "{:?}", failure.error);
    assert_eq!(
        failure.verdict(),
        PostVerdict {
            disposition: PostDisposition::ResendSameId,
            keep_connection: false,
        }
    );
    assert_dropped(&mut lane);

    let seen = finish(lane, server);
    assert_eq!(seen.articles, vec![huge[..4096].to_vec()]);
    server_caps::forget(&config.host, config.port);
}

// C: the server read the whole article and hung up before replying. It may
// hold the article.
#[test]
fn a_hang_up_awaiting_the_reply_checks_before_resending() {
    let (config, server) = spawn_server(
        LISTS_POST,
        vec![
            Step::Answer("POST", b"340 send article\r\n"),
            Step::TakeArticleThenHangUp,
        ],
    );
    let built = small_article();

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    let failure = lane.post(&built).unwrap_err();
    assert_eq!(failure.point, PostPoint::AwaitingReply);
    assert!(
        crate::blocking::is_connection_error(&failure.error),
        "{:?}",
        failure.error
    );
    assert_eq!(
        failure.verdict(),
        PostVerdict {
            disposition: PostDisposition::CheckBeforeResend,
            keep_connection: false,
        }
    );
    assert_dropped(&mut lane);

    let seen = finish(lane, server);
    assert_eq!(seen.articles, vec![built]);
    server_caps::forget(&config.host, config.port);
}

// A 201 greeting is recorded and decides nothing: the server's 340 does.
#[test]
fn a_201_greeting_is_only_recorded() {
    let (config, server) = spawn_server_greeting(
        b"201 no posting\r\n",
        LISTS_POST,
        vec![
            Step::Answer("POST", b"340 send article\r\n"),
            Step::TakeArticle(b"240 article posted\r\n"),
        ],
    );

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    assert!(!lane.greeting_allows_posting());
    lane.post(&small_article()).unwrap();
    assert_eq!(lane.posting(), Posting::Accepted);
    finish(lane, server);
    server_caps::forget(&config.host, config.port);
}

// A server already known stays known: the lane asks no CAPABILITIES.
#[test]
fn a_known_server_is_not_asked_again() {
    let (config, server) = spawn_server(
        LISTS_POST,
        vec![
            Step::Answer("POST", b"340 send article\r\n"),
            Step::TakeArticle(b"240 article posted\r\n"),
        ],
    );
    server_caps::note_posting_accepted(&config.host, config.port);

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    lane.post(&small_article()).unwrap();
    let seen = finish(lane, server);
    assert_eq!(seen.commands, ["POST"]);
    server_caps::forget(&config.host, config.port);
}

// A listing asked at setup is used, not asked for again.
#[test]
fn a_listing_from_setup_is_used() {
    let (mut config, server) = spawn_server(
        LISTS_POST,
        vec![
            Step::Answer("POST", b"340 send article\r\n"),
            Step::TakeArticle(b"240 article posted\r\n"),
        ],
    );
    config.pipelining = PipeliningCapability::Probe;

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    assert_eq!(lane.posting(), Posting::Advertised);
    lane.post(&small_article()).unwrap();
    let seen = finish(lane, server);
    assert_eq!(seen.commands, ["CAPABILITIES", "POST"]);
    server_caps::forget(&config.host, config.port);
}

#[test]
fn the_write_budget_scales_with_size_above_the_floor() {
    assert_eq!(write_budget(0), MIN_TIMEOUT);
    assert_eq!(write_budget(1024), MIN_TIMEOUT);
    let floor = POST_WRITE_FLOOR_BYTES_PER_SEC as usize;
    assert_eq!(write_budget(floor * 10), Duration::from_secs(10));
    assert_eq!(
        write_budget(floor * 10 + floor / 2),
        Duration::from_millis(10_500)
    );
}

#[test]
fn one_deadline_covers_the_article_and_its_terminator() {
    let start = Instant::now();
    let floor = POST_WRITE_FLOOR_BYTES_PER_SEC as usize;
    // The terminator's three bytes count toward the same budget.
    assert_eq!(
        article_deadline(start, floor * 10 - 3),
        start + Duration::from_secs(10)
    );
    assert_eq!(
        article_deadline(start, floor * 10),
        start + write_budget(floor * 10 + 3)
    );
    assert_eq!(article_deadline(start, 0), start + MIN_TIMEOUT);
}

#[test]
fn the_time_left_shrinks_to_none_at_the_deadline() {
    let start = Instant::now();
    let deadline = start + Duration::from_secs(10);
    assert_eq!(time_left(deadline, start), Some(Duration::from_secs(10)));
    assert_eq!(
        time_left(deadline, start + Duration::from_millis(9_999)),
        Some(Duration::from_millis(1))
    );
    // A zero wait would mean "no timeout" to a socket, so none is left.
    assert_eq!(time_left(deadline, deadline), None);
    assert_eq!(time_left(deadline, deadline + Duration::from_secs(1)), None);
}

// Every error class, so the table below covers every variant.
fn every_error() -> Vec<NntpError> {
    let snapshot = ServerTransferSnapshot {
        stable_server_id: StableServerId(1),
        rate_bytes_per_sec: 0,
        lifetime_body_bytes: 0,
        quota_enabled: true,
        quota_limit_bytes: 1,
        quota_used_bytes: 1,
        quota_reserved_bytes: 0,
        quota_remaining_bytes: 0,
        quota_blocked: true,
        quota_generation: 0,
        capacity_revision: 0,
        retry_at: None,
        throttle_wait: Duration::ZERO,
    };
    let rejection = || {
        Box::new(QuotaRejection {
            scope: TransferScope::default(),
            stable_server_id: StableServerId(1),
            requested_body_bytes: 1,
            capacity_revision: 0,
            registry_capacity_revision: 0,
            retry_at: None,
            snapshot: Box::new(snapshot),
        })
    };
    let errors = vec![
        NntpError::Route(Arc::new(weaver_tunnel::pipe::DialError::Skipped(
            "route down".into(),
        ))),
        NntpError::Io(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
        NntpError::Tls(tokio_rustls::rustls::Error::HandshakeNotComplete),
        NntpError::Timeout,
        NntpError::ConnectionClosed,
        NntpError::UnexpectedResponse {
            code: crate::types::StatusCode::new(299),
            message: "odd".into(),
        },
        NntpError::MalformedResponse("bad".into()),
        NntpError::ServerDisconnectedMidBody,
        NntpError::TruncatedMultilineBody,
        NntpError::MalformedMultilineTerminator,
        NntpError::ServerRecovering,
        NntpError::SessionExpired,
        NntpError::AuthenticationRequired,
        NntpError::AuthenticationFailed,
        NntpError::AuthenticationRejected,
        NntpError::NoSuchArticle {
            message_id: "<a@b>".into(),
        },
        NntpError::ArticleNotFound,
        NntpError::NoSuchGroup,
        NntpError::NoGroupSelected,
        NntpError::NoArticleWithNumber,
        NntpError::ServiceUnavailable,
        NntpError::CommandNotRecognized,
        NntpError::TooManyConnections,
        NntpError::AccessDenied,
        NntpError::ServerOverLimit { until_epoch_ms: 1 },
        NntpError::TlsRequired,
        NntpError::PostingNotPermitted,
        NntpError::PostingFailed {
            message: "no".into(),
        },
        NntpError::PoolExhausted,
        NntpError::PoolShutdown,
        NntpError::Stopped,
        NntpError::SoftTimeout(1),
        NntpError::AcquireTimeout(1),
        NntpError::QuotaBlocked(rejection()),
        NntpError::BodyNotRequestedDueToQuota {
            preceding_rejection: rejection(),
            requested_body_bytes: 1,
        },
    ];
    let mut named: Vec<&str> = errors.iter().map(name).collect();
    named.sort_unstable();
    named.dedup();
    assert_eq!(named.len(), errors.len(), "an error class is listed twice");
    errors
}

// Adding an error class fails to compile here until the table names it.
fn name(error: &NntpError) -> &'static str {
    match error {
        NntpError::Route(_) => "Route",
        NntpError::Io(_) => "Io",
        NntpError::Tls(_) => "Tls",
        NntpError::Timeout => "Timeout",
        NntpError::ConnectionClosed => "ConnectionClosed",
        NntpError::UnexpectedResponse { .. } => "UnexpectedResponse",
        NntpError::MalformedResponse(_) => "MalformedResponse",
        NntpError::ServerDisconnectedMidBody => "ServerDisconnectedMidBody",
        NntpError::TruncatedMultilineBody => "TruncatedMultilineBody",
        NntpError::MalformedMultilineTerminator => "MalformedMultilineTerminator",
        NntpError::ServerRecovering => "ServerRecovering",
        NntpError::SessionExpired => "SessionExpired",
        NntpError::AuthenticationRequired => "AuthenticationRequired",
        NntpError::AuthenticationFailed => "AuthenticationFailed",
        NntpError::AuthenticationRejected => "AuthenticationRejected",
        NntpError::NoSuchArticle { .. } => "NoSuchArticle",
        NntpError::ArticleNotFound => "ArticleNotFound",
        NntpError::NoSuchGroup => "NoSuchGroup",
        NntpError::NoGroupSelected => "NoGroupSelected",
        NntpError::NoArticleWithNumber => "NoArticleWithNumber",
        NntpError::ServiceUnavailable => "ServiceUnavailable",
        NntpError::CommandNotRecognized => "CommandNotRecognized",
        NntpError::TooManyConnections => "TooManyConnections",
        NntpError::AccessDenied => "AccessDenied",
        NntpError::ServerOverLimit { .. } => "ServerOverLimit",
        NntpError::TlsRequired => "TlsRequired",
        NntpError::PostingNotPermitted => "PostingNotPermitted",
        NntpError::PostingFailed { .. } => "PostingFailed",
        NntpError::PoolExhausted => "PoolExhausted",
        NntpError::PoolShutdown => "PoolShutdown",
        NntpError::Stopped => "Stopped",
        NntpError::SoftTimeout(_) => "SoftTimeout",
        NntpError::AcquireTimeout(_) => "AcquireTimeout",
        NntpError::QuotaBlocked(_) => "QuotaBlocked",
        NntpError::BodyNotRequestedDueToQuota { .. } => "BodyNotRequestedDueToQuota",
    }
}

// The verdict table, written out per class and point.
#[test]
fn every_error_at_every_point_has_its_verdict() {
    use PostDisposition::*;
    use PostPoint::*;
    let by_point = |before, sending, awaiting| {
        move |point| match point {
            BeforeArticle => before,
            Sending => sending,
            AwaitingReply => awaiting,
        }
    };
    let drop_by_point = by_point(
        (ResendSameId, false),
        (ResendSameId, false),
        (CheckBeforeResend, false),
    );
    for point in [BeforeArticle, Sending, AwaitingReply] {
        for error in every_error() {
            let expected = match name(&error) {
                "PostingNotPermitted" | "CommandNotRecognized" => by_point(
                    (ServerRefusesPosting, true),
                    (ResendSameId, false),
                    (CheckBeforeResend, false),
                )(point),
                "PostingFailed" => {
                    by_point((Rejected, true), (ResendSameId, false), (Rejected, true))(point)
                }
                "TlsRequired" => (ServerConfiguration, false),
                "AuthenticationFailed" | "AuthenticationRejected" | "AccessDenied" => {
                    (WaitForCredentials, false)
                }
                "TooManyConnections" | "ServerOverLimit" => (WaitForConnectionRoom, false),
                "UnexpectedResponse" | "MalformedResponse" => (CheckBeforeResend, false),
                _ => drop_by_point(point),
            };
            let class = name(&error);
            let verdict = post_verdict(&PostFailure { point, error });
            assert_eq!(
                (verdict.disposition, verdict.keep_connection),
                expected,
                "{class} at {point:?}"
            );
        }
    }
}
