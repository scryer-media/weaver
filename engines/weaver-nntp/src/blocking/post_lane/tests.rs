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
use crate::post_article::{PostHeaders, PostPart, build_article, write_head, write_tail};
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

// What the server that hangs up part way through an article reads of it.
const PART: [u8; 4096] = [b'a'; 4096];

// Post an article that never ends to a server that hangs up part way
// through it: sent until a write fails, as one must once the server is
// gone, however much the sockets and the system take before then.
fn post_until_hung_up(lane: &mut BlockingPostLane) -> PostFailure {
    let mut article = lane.begin_post(64 << 20).unwrap();
    loop {
        if let Err(failure) = article.write(&PART) {
            return failure;
        }
    }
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
            route_lost: false,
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
            route_lost: false,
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

// A server that repeats the login in its replies: what is kept of a refused
// article, of a check's miss and of a reply that cannot be read carries
// neither the name nor the password.
#[test]
fn a_kept_reply_does_not_carry_the_lanes_login() {
    let (mut config, server) = spawn_server(
        LISTS_POST,
        vec![
            Step::Answer("AUTHINFO USER", b"381 password\r\n"),
            Step::Answer("AUTHINFO PASS", b"281 welcome\r\n"),
            Step::Answer("POST", b"441 bob (s3cret) is over quota\r\n"),
            Step::Answer("STAT", b"430 not for bob\r\n"),
            Step::Answer("HEAD", b"430 not for bob\r\n"),
            Step::Answer("POST", b"340 send article\r\n"),
            Step::TakeArticle(b"436x s3cret bob\r\n"),
        ],
    );
    config.username = Some("bob".into());
    config.password = Some("s3cret".into());
    let built = small_article();

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    let failure = lane.post(&built).unwrap_err();
    let refused = "*** (***) is over quota";
    assert_eq!(failure.reply, Some((441, refused.to_string())));
    assert!(
        matches!(&failure.error, NntpError::PostingFailed { message } if message == refused),
        "{:?}",
        failure.error
    );

    let (found, misses) = lane.check_posted_misses(&["a@test".to_string()]).unwrap();
    assert_eq!(found, vec![false]);
    assert_eq!(misses, vec![Some((430, "not for ***".to_string()))]);

    let failure = lane.post(&built).unwrap_err();
    assert!(matches!(failure.error, NntpError::MalformedResponse(_)));
    let text = failure.error.to_string();
    assert!(text.contains("436x *** ***"), "{text}");
    finish(lane, server);
    server_caps::forget(&config.host, config.port);
}

// The same of a greeting that turns the connection away.
#[test]
fn a_kept_greeting_refusal_does_not_carry_the_login() {
    let (mut config, server) =
        spawn_server_greeting(b"502 no more sessions for bob\r\n", LISTS_POST, vec![]);
    config.username = Some("bob".into());
    config.password = Some("s3cret".into());

    let (result, refusal) =
        crate::blocking::with_setup_refusal(|| BlockingPostLane::connect(&config));
    assert!(result.is_err());
    let refusal = refusal.expect("the greeting is kept");
    assert!(!refusal.login);
    assert_eq!(
        (refusal.code, refusal.text.as_str()),
        (502, "no more sessions for ***")
    );
    server.join().unwrap();
    server_caps::forget(&config.host, config.port);
}

// A 437 to the article is a refusal of it, as a 441 is: the connection is
// kept, and the reply's code and text come with the failure. A 436 is not a
// refusal: the article is checked for before it goes again.
#[test]
fn a_437_to_the_article_is_a_refusal_and_a_436_is_not() {
    let (config, server) = spawn_server(
        LISTS_POST,
        vec![
            Step::Answer("POST", b"340 send article\r\n"),
            Step::TakeArticle(b"437 article rejected\r\n"),
            Step::Answer("POST", b"340 send article\r\n"),
            Step::TakeArticle(b"240 article posted\r\n"),
        ],
    );
    let built = small_article();

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    let failure = lane.post(&built).unwrap_err();
    assert_eq!(failure.point, PostPoint::AwaitingReply);
    assert_eq!(failure.reply, Some((437, "article rejected".to_string())));
    assert_eq!(
        failure.verdict(),
        PostVerdict {
            disposition: PostDisposition::Rejected,
            keep_connection: true,
            route_lost: false,
        }
    );
    assert!(lane.is_healthy());
    lane.post(&built).unwrap();
    let seen = finish(lane, server);
    assert_eq!(seen.articles, vec![built.clone(), built]);
    server_caps::forget(&config.host, config.port);

    let answer = |code| {
        PostFailure::new(
            PostPoint::AwaitingReply,
            NntpError::unexpected(crate::types::StatusCode::new(code), "transfer"),
        )
        .verdict()
        .disposition
    };
    assert_eq!(answer(436), PostDisposition::CheckBeforeResend);
    assert_eq!(answer(437), PostDisposition::Rejected);
    let before = PostFailure::new(
        PostPoint::BeforeArticle,
        NntpError::unexpected(crate::types::StatusCode::new(437), "rejected"),
    );
    assert_eq!(
        before.verdict().disposition,
        PostDisposition::CheckBeforeResend
    );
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
            route_lost: false,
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
                    route_lost: false,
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

// B with a reply: the server answers part way through the article and hangs
// up. The write fails first, so the article never went out whole: it goes
// again under its id whatever the server said, and a refusal is kept as the
// reason. Anything else the server sent is not one.
#[test]
fn a_reply_while_sending_resends_under_the_same_id() {
    for (sent, kept) in [
        (
            &b"400 service going down\r\n"[..],
            Some((400, "service going down")),
        ),
        (b"441 Posting failed\r\n", Some((441, "Posting failed"))),
        (
            b"502 too many connections\r\n",
            Some((502, "too many connections")),
        ),
        (b"240 article posted\r\n", None),
        (b"441 no line end", None),
        (b"not a reply\r\n", None),
        (b"", None),
    ] {
        let context = String::from_utf8_lossy(sent).into_owned();
        let (config, server) = spawn_server(
            LISTS_POST,
            vec![
                Step::Answer("POST", b"340 send article\r\n"),
                Step::AnswerMidArticleThenHangUp(4096, sent),
            ],
        );
        let mut lane = BlockingPostLane::connect(&config).unwrap();
        let failure = post_until_hung_up(&mut lane);
        assert_eq!(failure.point, PostPoint::Sending, "{:?}", failure.error);
        // Windows may discard the refusal with the connection.
        if cfg!(not(windows)) || failure.reply.is_some() {
            assert_eq!(
                failure.reply,
                kept.map(|(code, text)| (code, text.to_string())),
                "{context}"
            );
        }
        assert_eq!(
            failure.verdict(),
            PostVerdict {
                disposition: PostDisposition::ResendSameId,
                keep_connection: false,
                route_lost: false,
            },
            "{context}"
        );
        assert_eq!(lane.posting(), Posting::Accepted);
        assert_dropped(&mut lane);

        let seen = finish(lane, server);
        assert_eq!(seen.articles, vec![PART.to_vec()]);
        server_caps::forget(&config.host, config.port);
    }
}

// A connection dropped while the article was sent, on a lane whose route
// reported the stream aborted under it, is the route's loss, not the
// server's: the article goes again under its id either way. The same drop
// on a lane whose route stands is the server's. An answer the server gave
// on a lost route is still the server's.
#[test]
fn a_drop_on_a_lost_route_is_booked_as_route_loss() {
    for lost in [true, false] {
        let (config, server) = spawn_server(
            LISTS_POST,
            vec![
                Step::Answer("POST", b"340 send article\r\n"),
                Step::AnswerMidArticleThenHangUp(4096, b"400 service going down\r\n"),
            ],
        );
        let mut lane = BlockingPostLane::connect(&config).unwrap();
        let route = Arc::new(weaver_tunnel::bridge::ConnectionOutcome::default());
        if lost {
            route.route_lost();
        }
        lane.conn.route_outcome = Some(route);
        let failure = post_until_hung_up(&mut lane);
        assert_eq!(failure.point, PostPoint::Sending, "{:?}", failure.error);
        assert_eq!(failure.route_lost, lost);
        assert_eq!(
            failure.verdict(),
            PostVerdict {
                disposition: PostDisposition::ResendSameId,
                keep_connection: false,
                route_lost: lost,
            }
        );
        assert_dropped(&mut lane);
        drop(finish(lane, server));
        server_caps::forget(&config.host, config.port);
    }
    let mut answered = PostFailure::new(
        PostPoint::Sending,
        NntpError::PostingFailed {
            message: "441 refused".into(),
        },
    );
    answered.route_lost = true;
    assert!(!answered.verdict().route_lost, "the server's answer");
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
                route_lost: false,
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
            route_lost: false,
        }
    );
    assert_dropped(&mut lane);

    let seen = finish(lane, server);
    assert!(seen.articles.is_empty());
    server_caps::forget(&config.host, config.port);
}

// B: the server hangs up while the article is still being written.
#[test]
fn a_hang_up_while_sending_resends_under_the_same_id() {
    let (config, server) = spawn_server(
        LISTS_POST,
        vec![
            Step::Answer("POST", b"340 send article\r\n"),
            Step::HangUpMidArticle(4096),
        ],
    );

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    let failure = post_until_hung_up(&mut lane);
    assert_eq!(failure.point, PostPoint::Sending, "{:?}", failure.error);
    assert_eq!(
        failure.verdict(),
        PostVerdict {
            disposition: PostDisposition::ResendSameId,
            keep_connection: false,
            route_lost: false,
        }
    );
    assert_dropped(&mut lane);

    let seen = finish(lane, server);
    assert_eq!(seen.articles, vec![PART.to_vec()]);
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
            route_lost: false,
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
            weaver_tunnel::Skip::RouteChanged,
        ))),
        NntpError::from(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
        NntpError::Tls(tokio_rustls::rustls::Error::HandshakeNotComplete),
        NntpError::Timeout,
        NntpError::ConnectionClosed,
        NntpError::UnexpectedResponse {
            code: crate::types::StatusCode::new(299),
            message: "odd".into(),
        },
        NntpError::MalformedResponse(crate::ResponseFault::NoBodyLine),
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
        NntpError::GreetingAccessDenied,
        NntpError::ServerOverLimit { until_epoch_ms: 1 },
        NntpError::TlsRequired,
        NntpError::PostingNotPermitted,
        NntpError::PostingFailed {
            message: "no".into(),
        },
        NntpError::PoolExhausted,
        NntpError::PoolShutdown,
        NntpError::Stopped,
        NntpError::SoftTimeout {
            reading: crate::SoftRead::ArticleBody,
            seconds: 1,
        },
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
        NntpError::GreetingAccessDenied => "GreetingAccessDenied",
        NntpError::ServerOverLimit { .. } => "ServerOverLimit",
        NntpError::TlsRequired => "TlsRequired",
        NntpError::PostingNotPermitted => "PostingNotPermitted",
        NntpError::PostingFailed { .. } => "PostingFailed",
        NntpError::PoolExhausted => "PoolExhausted",
        NntpError::PoolShutdown => "PoolShutdown",
        NntpError::Stopped => "Stopped",
        NntpError::SoftTimeout { .. } => "SoftTimeout",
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
                "AuthenticationFailed"
                | "AuthenticationRejected"
                | "AccessDenied"
                | "GreetingAccessDenied" => (WaitForCredentials, false),
                "TooManyConnections" | "ServerOverLimit" => (WaitForConnectionRoom, false),
                "UnexpectedResponse" | "MalformedResponse" => (CheckBeforeResend, false),
                _ => drop_by_point(point),
            };
            let class = name(&error);
            let verdict = post_verdict(&PostFailure::new(point, error));
            assert_eq!(
                (verdict.disposition, verdict.keep_connection),
                expected,
                "{class} at {point:?}"
            );
        }
    }
}

// Posting lanes leased from the pool.

use crate::client::{BlockingBodyLaneAcquireError, NntpClient};
use crate::health::ServerState;
use crate::pool_fixtures::*;
use crate::route_dialer::{AddressPlanned, RouteDialer};
use std::sync::atomic::{AtomicUsize, Ordering};

// A news server on loopback that serves `connections` connections, each on
// a thread of its own: it greets with 200, answers CAPABILITIES with a
// listing that names POST, MODE READER with 200, QUIT with 205, and POST
// with `offer`. After a 340 offer it reads the article and answers
// `reply`. STAT names an article held when its id holds "held" and is
// 430 otherwise; HEAD is 221 for every id. Anything else is answered 500.
// What each connection read comes
// back in the order the connections were accepted.
fn spawn_pool_server(
    connections: usize,
    offer: &'static [u8],
    reply: &'static [u8],
) -> (u16, JoinHandle<Vec<Seen>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    server_caps::forget("127.0.0.1", port);
    let handle = std::thread::spawn(move || {
        let served: Vec<JoinHandle<Seen>> = (0..connections)
            .map(|_| {
                let (socket, _) = listener.accept().unwrap();
                std::thread::spawn(move || serve_pool_connection(socket, offer, reply))
            })
            .collect();
        served
            .into_iter()
            .map(|served| served.join().unwrap())
            .collect()
    });
    (port, handle)
}

fn serve_pool_connection(mut socket: TcpStream, offer: &[u8], reply: &[u8]) -> Seen {
    socket.write_all(b"200 posting allowed\r\n").unwrap();
    let mut reader = BufReader::new(socket.try_clone().unwrap());
    let mut seen = Seen::default();
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => return seen,
            Ok(_) => {}
        }
        let line = line.trim_end_matches(['\r', '\n']).to_string();
        seen.commands.push(line.clone());
        let upper = line.to_ascii_uppercase();
        let answer: &[u8] = if upper == "CAPABILITIES" {
            LISTS_POST
        } else if upper.starts_with("MODE READER") {
            b"200 reader\r\n"
        } else if upper == "QUIT" {
            let _ = socket.write_all(b"205 closing\r\n");
            return seen;
        } else if upper == "POST" {
            if socket.write_all(offer).is_err() {
                return seen;
            }
            if !offer.starts_with(b"340") {
                continue;
            }
            seen.articles.push(read_article(&mut reader));
            reply
        } else if let Some(id) = line.strip_prefix("STAT ") {
            // Held when its id says so, named in the 223.
            let stat = if id.contains("held") {
                format!("223 0 {id}\r\n")
            } else {
                "430 no such article\r\n".to_string()
            };
            if socket.write_all(stat.as_bytes()).is_err() {
                return seen;
            }
            continue;
        } else if let Some(id) = line.strip_prefix("HEAD ") {
            let head = format!("221 0 {id}\r\nMessage-ID: {id}\r\n.\r\n");
            if socket.write_all(head.as_bytes()).is_err() {
                return seen;
            }
            continue;
        } else {
            b"500 command not recognized\r\n"
        };
        if socket.write_all(answer).is_err() {
            return seen;
        }
    }
}

// A route that counts its dials and passes each to the loopback leg.
struct CountedRoute {
    leg: Arc<AddressPlanned>,
    dials: AtomicUsize,
}

#[async_trait::async_trait]
impl weaver_tunnel::pipe::Dialer for CountedRoute {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        Arc::clone(&self.leg).i2p()
    }
    async fn dial(
        &self,
        target: &weaver_tunnel::pipe::Target,
    ) -> std::result::Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
        self.dials.fetch_add(1, Ordering::SeqCst);
        self.leg.dial(target).await
    }
    async fn resolve(
        &self,
        host: &str,
    ) -> std::result::Result<weaver_tunnel::pipe::Resolution, weaver_tunnel::pipe::DialError> {
        self.leg.resolve(host).await
    }
    fn budget(&self) -> Duration {
        self.leg.budget()
    }
    fn describe(&self) -> String {
        format!("counted {}", self.leg.describe())
    }
}

impl CountedRoute {
    fn dials(&self) -> usize {
        self.dials.load(Ordering::SeqCst)
    }
}

// A route of its own for server 1, and the counter behind it.
fn counted_route(runtime: &tokio::runtime::Runtime) -> (Arc<RouteDialer>, Arc<CountedRoute>) {
    let counted = Arc::new(CountedRoute {
        leg: AddressPlanned::loopback_for_tests("counted route", UNREACHED),
        dials: AtomicUsize::new(0),
    });
    let dialer = Arc::new(RouteDialer {
        inner: counted.clone(),
        plan: None,
        egress_controls: Arc::new(crate::transfer::ServerTransferRegistry::new()),
        runtime: runtime.handle().clone(),
        server: 1,
        direction: Default::default(),
    });
    (dialer, counted)
}

// A route that refuses every dial, as a closed port does.
struct RefusingRoute;

#[async_trait::async_trait]
impl weaver_tunnel::pipe::Dialer for RefusingRoute {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }
    async fn dial(
        &self,
        _: &weaver_tunnel::pipe::Target,
    ) -> std::result::Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
        Err(weaver_tunnel::pipe::DialError::Refused(
            std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
        ))
    }
    fn budget(&self) -> Duration {
        UNREACHED
    }
    fn describe(&self) -> String {
        "refusing route fixture".into()
    }
}

fn acquire_post(
    client: &NntpClient,
) -> std::result::Result<BlockingPostLane, BlockingBodyLaneAcquireError> {
    let mut route_demand = Vec::new();
    client.acquire_blocking_post_lane(ServerId(0), &mut route_demand)
}

fn acquire_body(
    client: &NntpClient,
) -> std::result::Result<crate::blocking::BlockingBodyLane, BlockingBodyLaneAcquireError> {
    client.try_acquire_blocking_body_lane(&[], crate::ServerSet::EMPTY)
}

// The server is untouched: healthy, nothing failed, no hold on a new
// connection, no quarantine, not over its limit, every permit free.
fn assert_server_untouched(client: &NntpClient) {
    let pool = client.pool();
    let health = pool.health().blocking_lock();
    assert_eq!(health.server(0).failure_count, 0);
    assert!(matches!(health.server(0).state(), ServerState::Healthy));
    drop(health);
    assert!(pool.connection_hold(0, true).is_none());
    assert!(!pool.recovery_snapshot(0).quarantined);
    assert!(!pool.is_over_limit(ServerId(0)));
    let (free, configured) = pool.server_load(0);
    assert_eq!(free, configured);
}

// A posting lane holds one of the server's connection permits for its life,
// as a BODY lane does: with one permit, either lane keeps the other out
// until it is dropped.
#[test]
fn a_posting_lane_and_a_body_lane_share_the_server_permits() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(3, b"340 send it\r\n", b"240 ok\r\n");
    let (download, _) = counted_route(&runtime);
    let client = pool_client(port, 1, download, None);

    let post = acquire_post(&client).expect("the free permit opens a posting lane");
    assert_eq!(post.server_id(), ServerId(0));
    assert_eq!(client.pool().server_load(0), (0, 1));
    let refused = refused_with(acquire_body(&client), "the posting lane holds the permit");
    assert!(
        matches!(refused, BlockingBodyLaneAcquireError::LocalCapacity),
        "{refused:?}"
    );
    drop(post);
    let body = acquire_body(&client).expect("the dropped posting lane gave the permit back");

    let refused = refused_with(acquire_post(&client), "the BODY lane holds the permit");
    assert!(
        matches!(refused, BlockingBodyLaneAcquireError::LocalCapacity),
        "{refused:?}"
    );
    drop(body);
    let post = acquire_post(&client).expect("the dropped BODY lane gave the permit back");
    drop(post);
    drop(client);
    assert_eq!(server.join().unwrap().len(), 3);
}

// The server counts the posting lanes holding its permits: one more for
// each lane opened, one less for each dropped. A BODY lane holding a permit
// is not counted.
#[test]
fn the_server_counts_the_posting_lanes_holding_its_permits() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(3, b"340 send it\r\n", b"240 ok\r\n");
    let (download, _) = counted_route(&runtime);
    let client = pool_client(port, 3, download, None);
    let pool = client.pool();
    assert_eq!(pool.post_lanes_held(ServerId(0)), 0);
    assert_eq!(pool.post_lanes_held(ServerId(7)), 0, "an unknown server");

    let first = acquire_post(&client).unwrap();
    assert_eq!(pool.post_lanes_held(ServerId(0)), 1);
    let second = acquire_post(&client).unwrap();
    assert_eq!(pool.post_lanes_held(ServerId(0)), 2);
    let body = acquire_body(&client).unwrap();
    assert_eq!(pool.server_load(0), (0, 3));
    assert_eq!(
        pool.post_lanes_held(ServerId(0)),
        2,
        "a BODY lane is not one"
    );

    drop(first);
    assert_eq!(pool.post_lanes_held(ServerId(0)), 1);
    drop((second, body));
    assert_eq!(pool.post_lanes_held(ServerId(0)), 0);
    drop(client);
    assert_eq!(server.join().unwrap().len(), 3);
}

// A posting dial that fails gives back its count with its permit, and so
// does a lane dropped by a panic on the thread holding it.
#[test]
fn a_failed_dial_or_a_panic_gives_the_posting_count_back() {
    let runtime = runtime();
    let (port, server) = spawn_hang_up_server(1);
    let (download, _) = counted_route(&runtime);
    let client = pool_client(port, 1, download, None);
    refused_with(acquire_post(&client), "a dropped dial opens no lane");
    server.join().unwrap();
    assert_eq!(client.pool().post_lanes_held(ServerId(0)), 0);
    assert_eq!(client.pool().server_load(0), (1, 1));

    let (port, server) = spawn_pool_server(1, b"340 send it\r\n", b"240 ok\r\n");
    let (download, _) = counted_route(&runtime);
    let client = pool_client(port, 1, download, None);
    let lane = acquire_post(&client).unwrap();
    assert_eq!(client.pool().post_lanes_held(ServerId(0)), 1);
    let panicked = std::thread::scope(|scope| {
        scope
            .spawn(move || {
                let _lane = lane;
                panic!("the posting worker panics holding its lane");
            })
            .join()
    });
    assert!(panicked.is_err());
    assert_eq!(client.pool().post_lanes_held(ServerId(0)), 0);
    assert_eq!(client.pool().server_load(0), (1, 1));
    drop(client);
    assert_eq!(server.join().unwrap().len(), 1);
}

// With a posting route set, the posting lane is dialled on it and the BODY
// lane on the download route. Each route counts the dials it was handed.
#[test]
fn a_posting_lane_dials_the_posting_route() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(2, b"340 send it\r\n", b"240 ok\r\n");
    let (download, download_dials) = counted_route(&runtime);
    let (post_route, post_dials) = counted_route(&runtime);
    let client = pool_client(port, 2, download, Some(post_route));

    let post = acquire_post(&client).unwrap();
    assert_eq!((post_dials.dials(), download_dials.dials()), (1, 0));
    let body = acquire_body(&client).unwrap();
    assert_eq!((post_dials.dials(), download_dials.dials()), (1, 1));
    drop((post, body));
    drop(client);
    assert_eq!(server.join().unwrap().len(), 2);
}

// A server that may not be posted to refuses every posting lane before any
// route is dialled, and its BODY lanes still dial.
#[test]
fn a_server_not_allowed_posting_refuses_a_lane_without_a_dial() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(1, b"340 send it\r\n", b"240 ok\r\n");
    let (download, download_dials) = counted_route(&runtime);
    let client = pool_client_posting_not_allowed(port, download);

    let refused = acquire_post(&client).err().expect("posting is not allowed");
    assert!(matches!(
        refused,
        BlockingBodyLaneAcquireError::Other(NntpError::PostingNotPermitted)
    ));
    assert_eq!(download_dials.dials(), 0);
    let body = acquire_body(&client).unwrap();
    assert_eq!(download_dials.dials(), 1);
    drop(body);
    drop(client);
    assert_eq!(server.join().unwrap().len(), 1);
}

// With no posting route, the posting lane is dialled on the download route.
#[test]
fn a_posting_lane_without_a_posting_route_dials_the_download_route() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(1, b"340 send it\r\n", b"240 ok\r\n");
    let (download, download_dials) = counted_route(&runtime);
    let client = pool_client(port, 1, download, None);

    let post = acquire_post(&client).unwrap();
    assert_eq!(download_dials.dials(), 1);
    drop(post);
    drop(client);
    assert_eq!(server.join().unwrap().len(), 1);
}

// What a refused dial left on the server, for comparing two dials.
fn refusal_record(
    client: &NntpClient,
    error: &BlockingBodyLaneAcquireError,
) -> (&'static str, u64, bool, bool, bool, bool, bool) {
    let pool = client.pool();
    let mut health = pool.health().blocking_lock();
    let failures = health.server(0).failure_count;
    let available = health.is_available(0);
    drop(health);
    (
        error.kind(),
        failures,
        available,
        matches!(
            pool.connection_hold(0, true),
            Some(crate::recovery::ConnectionHold::Until(_))
        ),
        pool.recovery_snapshot(0).quarantined,
        pool.is_over_limit(ServerId(0)),
        pool.server_load(0).0 == pool.server_load(0).1,
    )
}

// A server that accepts `connections` connections and hangs up on each
// before its greeting.
fn spawn_hang_up_server(connections: usize) -> (u16, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        for _ in 0..connections {
            drop(listener.accept().unwrap());
        }
    });
    (port, handle)
}

// On a server with one route, a server that hangs up on the dial is
// recorded against it the same way on the posting path as on the BODY path:
// the same refusal class, a failure in its health, the reconnect hold, and
// the same recovery state.
#[test]
fn a_dropped_posting_dial_is_recorded_as_a_body_dial_is() {
    let runtime = runtime();
    let (port, server) = spawn_hang_up_server(2);
    let (download, download_dials) = counted_route(&runtime);
    let posting = pool_client(port, 1, download, None);
    let post_error = refused_with(acquire_post(&posting), "a dropped dial opens no lane");
    assert_eq!(download_dials.dials(), 1);
    let (download, _) = counted_route(&runtime);
    let body = pool_client(port, 1, download, None);
    let body_error = refused_with(acquire_body(&body), "a dropped dial opens no lane");
    server.join().unwrap();

    let post_record = refusal_record(&posting, &post_error);
    assert_eq!(post_record, refusal_record(&body, &body_error));
    assert_eq!(post_record.0, "other", "{post_error:?}");
    assert_eq!(post_record.1, 1, "the hang-up counts against the server");
    assert!(post_record.3, "the hang-up holds the next dial back");
}

// On a server with one route, a route that refuses the dial is recorded
// the same way on the posting path as on the BODY path, and as a route
// probe records it: the same refusal class, and the refusal, which is
// evidence, is a path failure of the route, booked against the server and
// holding its next dial back.
#[test]
fn a_refused_posting_dial_is_recorded_as_a_body_dial_is() {
    let runtime = runtime();
    let refusing = || {
        Arc::new(RouteDialer {
            inner: Arc::new(RefusingRoute),
            plan: None,
            egress_controls: Arc::new(crate::transfer::ServerTransferRegistry::new()),
            runtime: runtime.handle().clone(),
            server: 1,
            direction: Default::default(),
        })
    };

    let posting = pool_client(119, 1, refusing(), None);
    let post_error = refused_with(acquire_post(&posting), "a refused dial opens no lane");
    let body = pool_client(119, 1, refusing(), None);
    let body_error = refused_with(acquire_body(&body), "a refused dial opens no lane");

    assert!(
        matches!(
            &post_error,
            BlockingBodyLaneAcquireError::Other(NntpError::Route(_))
        ),
        "{post_error:?}"
    );
    let post_record = refusal_record(&posting, &post_error);
    assert_eq!(post_record, refusal_record(&body, &body_error));
    assert_eq!(
        post_record,
        ("other", 1, true, true, false, false, true),
        "{post_error:?}"
    );
}

// How a loopback server meets each connection, in the order they come.
#[derive(Clone, Copy)]
enum Meet {
    // Hang up before the greeting.
    HangUp,
    // Serve it as `spawn_pool_server` does, taking every POST.
    Serve,
    // Greet it, then refuse its login with 481.
    RefuseLogin,
    // Greet it with 502, naming no connection limit, and hang up.
    Greet502,
}

fn spawn_meeting_server(meetings: Vec<Meet>) -> (u16, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    server_caps::forget("127.0.0.1", port);
    let handle = std::thread::spawn(move || {
        let mut served = Vec::new();
        for meet in meetings {
            let (mut socket, _) = listener.accept().unwrap();
            match meet {
                Meet::HangUp => drop(socket),
                Meet::Greet502 => {
                    let _ = socket.write_all(b"502 access denied\r\n");
                }
                Meet::Serve => served.push(std::thread::spawn(move || {
                    serve_pool_connection(socket, b"340 send it\r\n", b"240 ok\r\n");
                })),
                Meet::RefuseLogin => {
                    socket.write_all(b"200 posting allowed\r\n").unwrap();
                    let mut reader = BufReader::new(socket.try_clone().unwrap());
                    loop {
                        let mut line = String::new();
                        match reader.read_line(&mut line) {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {}
                        }
                        let upper = line.trim_end().to_ascii_uppercase();
                        let answer: &[u8] = if upper == "CAPABILITIES" {
                            LISTS_POST
                        } else if upper.starts_with("AUTHINFO") {
                            b"481 authentication failed\r\n"
                        } else if upper == "QUIT" {
                            let _ = socket.write_all(b"205 closing\r\n");
                            break;
                        } else {
                            b"500 command not recognized\r\n"
                        };
                        if socket.write_all(answer).is_err() {
                            break;
                        }
                    }
                }
            }
        }
        for serving in served {
            serving.join().unwrap();
        }
    });
    (port, handle)
}

// A client of one plain server on `port`, posting through `post` when one
// is given, logging in when `login`. Its reconnect delay outlasts the test,
// so a hold seen is never one that lapsed on a slow runner.
fn held_client(
    port: u16,
    download: Arc<RouteDialer>,
    post: Option<Arc<RouteDialer>>,
    login: bool,
) -> NntpClient {
    let (username, password) = login
        .then(|| ("user".to_string(), "secret".to_string()))
        .unzip();
    NntpClient::from_pool(Arc::new(crate::pool::NntpPool::new(
        crate::pool::PoolConfig {
            servers: vec![crate::pool::ServerPoolConfig {
                server: ServerConfig {
                    host: "127.0.0.1".into(),
                    port,
                    tls: false,
                    username,
                    password,
                    pipelining: PipeliningCapability::Known(false),
                    connect_timeout: UNREACHED,
                    command_timeout: UNREACHED,
                    ..ServerConfig::new(download)
                },
                max_connections: 2,
                post_dialer: post,
                ..crate::pool::ServerPoolConfig::default()
            }],
            max_idle_age: Duration::from_secs(30),
            reconnect_delay: UNREACHED,
            ..crate::pool::PoolConfig::default()
        },
    )))
}

// A posting route of its own that the server hangs up on holds that
// route's next dial, and leaves the server to downloads: its health is
// untouched, download dispatch sees no hold, and a BODY lane on the same
// server opens at once.
#[test]
fn a_posting_route_hang_up_leaves_a_download_dial_admitted() {
    let runtime = runtime();
    let (port, server) = spawn_meeting_server(vec![Meet::HangUp, Meet::Serve]);
    let (download, download_dials) = counted_route(&runtime);
    let (post_route, post_dials) = counted_route(&runtime);
    let client = held_client(port, download, Some(post_route), false);

    refused_with(acquire_post(&client), "a dropped dial opens no lane");
    assert_eq!((post_dials.dials(), download_dials.dials()), (1, 0));
    assert_server_untouched(&client);

    let body = acquire_body(&client).expect("the download route was not held");
    assert_eq!((post_dials.dials(), download_dials.dials()), (1, 1));
    refused_with(acquire_post(&client), "the posting route is held");
    assert_eq!(post_dials.dials(), 1, "the held route was not dialled");
    drop(body);
    drop(client);
    server.join().unwrap();
}

// A download route that the server hangs up on is booked as before, and a
// posting route of its own still opens a lane at once.
#[test]
fn a_download_route_hang_up_leaves_a_posting_dial_admitted() {
    let runtime = runtime();
    let (port, server) = spawn_meeting_server(vec![Meet::HangUp, Meet::Serve]);
    let (download, download_dials) = counted_route(&runtime);
    let (post_route, post_dials) = counted_route(&runtime);
    let client = held_client(port, download, Some(post_route), false);

    let body_error = refused_with(acquire_body(&client), "a dropped dial opens no lane");
    assert_eq!((post_dials.dials(), download_dials.dials()), (0, 1));
    let record = refusal_record(&client, &body_error);
    assert_eq!(record.1, 1, "the hang-up counts against the server");
    assert!(record.3, "download dispatch holds the next dial back");

    let post = acquire_post(&client).expect("the posting route was not held");
    assert_eq!((post_dials.dials(), download_dials.dials()), (1, 1));
    refused_with(acquire_body(&client), "the download route is held");
    assert_eq!(download_dials.dials(), 1, "the held route was not dialled");
    drop(post);
    drop(client);
    server.join().unwrap();
}

// A server quarantined by its download route's path failures alone still
// takes posts on a posting route of its own: the posting lane dials that
// route and posts, and is never the quarantine's probe, before the deadline
// or after it. A download lane is refused, and the post's success leaves
// the server quarantined.
#[test]
fn a_download_path_quarantine_leaves_an_own_posting_lane_posting() {
    let runtime = runtime();
    let (port, server) = spawn_meeting_server(vec![Meet::Serve, Meet::Serve]);
    let (download, download_dials) = counted_route(&runtime);
    let (post_route, post_dials) = counted_route(&runtime);
    let client = held_client(port, download, Some(post_route), false);
    let pool = client.pool();
    while !pool.recovery_snapshot(0).quarantined {
        pool.health().blocking_lock().record_failure_from(
            0,
            false,
            crate::health::FailureSource::Path,
        );
    }

    refused_with(acquire_body(&client), "the download route is quarantined");
    for deadline_reached in [false, true] {
        if deadline_reached {
            pool.expire_quarantine_for_test(0);
        }
        let mut post = acquire_post(&client).expect("the posting route is admitted");
        assert_eq!(pool.recovery_snapshot(0).probe_id, None, "no probe is out");
        let (article, _) = last_part_article("<own-route@example.invalid>", b"payload", 1);
        post.post(&article).expect("the server takes the article");
        post.quit();
        assert!(
            pool.requires_recovery(0),
            "the post does not end the quarantine"
        );
    }
    assert_eq!((post_dials.dials(), download_dials.dials()), (2, 0));
    drop(client);
    server.join().unwrap();
}

// A refused login is the provider's answer: on either route it holds both
// routes' next dials, and leaves the server as the same refusal does on a
// server with one route.
#[test]
fn a_login_refusal_on_either_route_holds_both() {
    use crate::pool::RouteRole;
    for refused_on in [RouteRole::Post, RouteRole::Download] {
        let runtime = runtime();
        let acquire = |client: &NntpClient, role| match role {
            RouteRole::Post => acquire_post(client).map(drop),
            RouteRole::Download => acquire_body(client).map(drop),
        };

        let (port, server) = spawn_meeting_server(vec![Meet::RefuseLogin]);
        let (download, download_dials) = counted_route(&runtime);
        let (post_route, post_dials) = counted_route(&runtime);
        let client = held_client(port, download, Some(post_route), true);
        let error = refused_with(
            acquire(&client, refused_on),
            "a refused login opens no lane",
        );
        server.join().unwrap();
        let dials = (post_dials.dials(), download_dials.dials());
        assert_eq!(dials.0 + dials.1, 1, "{refused_on:?}");
        for role in [RouteRole::Post, RouteRole::Download] {
            refused_with(acquire(&client, role), "the refusal holds both routes");
        }
        assert_eq!(
            (post_dials.dials(), download_dials.dials()),
            dials,
            "{refused_on:?}: neither route was dialled again"
        );

        let (port, server) = spawn_meeting_server(vec![Meet::RefuseLogin]);
        let (download, _) = counted_route(&runtime);
        let single = held_client(port, download, None, true);
        let single_error = refused_with(
            acquire(&single, refused_on),
            "a refused login opens no lane",
        );
        server.join().unwrap();
        assert_eq!(
            refusal_record(&client, &error),
            refusal_record(&single, &single_error),
            "{refused_on:?}"
        );
    }
}

// A 502 greeting that names no connection limit refuses a download dial's
// login, as before: the server is quarantined and waits out its refused
// login. On a posting dial it is a failed dial: no login wait, no
// quarantine, and the next posting dial is made at once and opens a lane.
#[test]
fn a_502_greeting_refuses_a_download_login_and_fails_a_posting_dial() {
    let runtime = runtime();
    let (port, server) = spawn_meeting_server(vec![Meet::Greet502]);
    let (download, _) = counted_route(&runtime);
    let body = pool_client(port, 1, download, None);
    let body_error = refused_with(acquire_body(&body), "a 502 greeting opens no lane");
    server.join().unwrap();
    assert!(
        matches!(
            &body_error,
            BlockingBodyLaneAcquireError::CredentialsRefused {
                error: NntpError::GreetingAccessDenied,
                ..
            }
        ),
        "{body_error:?}"
    );
    assert_eq!(
        body.pool().login_refusal_waits(),
        crate::ServerSet::from([0])
    );
    assert!(body.pool().recovery_snapshot(0).quarantined);

    let (port, server) = spawn_meeting_server(vec![Meet::Greet502, Meet::Serve]);
    let (download, dials) = counted_route(&runtime);
    let posting = pool_client(port, 1, download, None);
    let post_error = refused_with(acquire_post(&posting), "a 502 greeting opens no lane");
    assert!(
        matches!(
            &post_error,
            BlockingBodyLaneAcquireError::Other(NntpError::GreetingAccessDenied)
        ),
        "{post_error:?}"
    );
    assert!(posting.pool().login_refusal_waits().is_empty());
    assert!(!posting.pool().recovery_snapshot(0).quarantined);
    let lane = acquire_post(&posting).expect("the next posting dial opens a lane");
    assert_eq!(dials.dials(), 2);
    drop(lane);
    server.join().unwrap();
}

// A server that refuses a POST (440, or 500 where POST is unknown) has
// answered about posting, not failed: the server stays fully available,
// and a BODY lane opens on the permit the posting lane gave back.
#[test]
fn a_refused_post_leaves_the_server_available() {
    for (offer, expected) in [
        (&b"440 posting not permitted\r\n"[..], "PostingNotPermitted"),
        (
            &b"500 command not recognized\r\n"[..],
            "CommandNotRecognized",
        ),
    ] {
        let runtime = runtime();
        let (port, server) = spawn_pool_server(2, offer, b"240 ok\r\n");
        let (download, _) = counted_route(&runtime);
        let client = pool_client(port, 1, download, None);

        let mut post = acquire_post(&client).unwrap();
        let (article, _) = last_part_article("<refused@example.invalid>", b"payload", 1);
        let failure = post
            .post(&article)
            .expect_err("the server refuses the POST");
        assert_eq!(name(&failure.error), expected);
        assert_eq!(failure.point, PostPoint::BeforeArticle);
        drop(post);
        assert_server_untouched(&client);

        let body = acquire_body(&client).expect("the server takes a BODY lane");
        drop(body);
        assert_server_untouched(&client);
        drop(client);
        let seen = server.join().unwrap();
        assert!(seen[0].articles.is_empty());
    }
}

// A posting lane from the pool sends a built article byte for byte.
#[test]
fn a_leased_posting_lane_sends_the_article_byte_for_byte() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(1, b"340 send it\r\n", b"240 article posted\r\n");
    let (download, _) = counted_route(&runtime);
    let client = pool_client(port, 1, download, None);

    let mut post = acquire_post(&client).unwrap();
    let raw: Vec<u8> = (0..=255u8).cycle().take(4096).collect();
    let (article, _) = last_part_article("<leased@example.invalid>", &raw, 0x1234_5678);
    post.post(&article).expect("the server takes the article");
    post.quit();
    drop(client);
    let seen = server.join().unwrap();
    assert_eq!(seen[0].articles, vec![article]);
    assert_ended_with_quit(&seen[0]);
}

fn assert_ended_with_quit(seen: &Seen) {
    assert_eq!(seen.commands.last().map(String::as_str), Some("QUIT"));
}

// The refusal of an acquire that must not open a lane.
fn refused_with<T>(
    acquired: std::result::Result<T, BlockingBodyLaneAcquireError>,
    why: &str,
) -> BlockingBodyLaneAcquireError {
    match acquired {
        Ok(_) => panic!("{why}"),
        Err(error) => error,
    }
}

// A 240 that begins with `<id>` names the id the server filed the article
// under; anything else names none.
#[test]
fn a_240_names_the_server_message_id_only_in_leading_brackets() {
    let cases: [(&'static [u8], Option<&str>); 5] = [
        (b"240 article posted\r\n", None),
        (
            b"240 <small@example.invalid> article posted\r\n",
            Some("small@example.invalid"),
        ),
        (
            b"240 <other@news.example> ok\r\n",
            Some("other@news.example"),
        ),
        (b"240 <id@host>junk after it\r\n", Some("id@host")),
        (b"240 <unterminated@host\r\n", None),
    ];
    for (reply, expected) in cases {
        let (config, server) = spawn_server(
            LISTS_POST,
            vec![
                Step::Answer("POST", b"340 send article\r\n"),
                Step::TakeArticle(reply),
            ],
        );
        let mut lane = BlockingPostLane::connect(&config).unwrap();
        let posted = lane.post(&small_article()).unwrap();
        assert_eq!(
            posted.server_message_id.as_deref(),
            expected,
            "{:?}",
            String::from_utf8_lossy(reply)
        );
        finish(lane, server);
        server_caps::forget(&config.host, config.port);
    }
}

// Run `check_posted` for one id against a server answering `steps`, and
// return the verdict and the commands the server read.
fn check_one(steps: Vec<Step>) -> (Vec<bool>, Vec<String>) {
    let (config, server) = spawn_server(LISTS_POST, steps);
    let mut lane = BlockingPostLane::connect(&config).unwrap();
    let verdicts = lane
        .check_posted(&["<mine@example.invalid>".to_string()])
        .unwrap();
    let seen = finish(lane, server);
    server_caps::forget(&config.host, config.port);
    (verdicts, seen.commands)
}

const HEAD_221: &[u8] = b"221 0 <mine@example.invalid>\r\nSubject: s\r\n.\r\n";

// A bare 223 proves nothing to a poster: HEAD decides.
#[test]
fn a_bare_223_is_settled_by_head() {
    let (verdicts, commands) = check_one(vec![
        Step::Answer("STAT <mine@example.invalid>", b"223\r\n"),
        Step::Answer("HEAD <mine@example.invalid>", HEAD_221),
    ]);
    assert_eq!(verdicts, [true]);
    assert!(commands.iter().any(|line| line.starts_with("HEAD ")));

    let (verdicts, _) = check_one(vec![
        Step::Answer("STAT <mine@example.invalid>", b"223\r\n"),
        Step::Answer("HEAD <mine@example.invalid>", b"430 no such article\r\n"),
    ]);
    assert_eq!(verdicts, [false]);
}

// A 223 naming the article is proof, and no HEAD is asked.
#[test]
fn a_223_naming_the_article_is_found_without_head() {
    let (verdicts, commands) = check_one(vec![Step::Answer(
        "STAT <mine@example.invalid>",
        b"223 0 <mine@example.invalid> article exists\r\n",
    )]);
    assert_eq!(verdicts, [true]);
    assert!(!commands.iter().any(|line| line.starts_with("HEAD ")));
}

// A 223 naming another article is a miss, which HEAD decides.
#[test]
fn a_223_naming_another_article_is_settled_by_head() {
    for (head, expected) in [(HEAD_221, true), (&b"430 no such article\r\n"[..], false)] {
        let (verdicts, commands) = check_one(vec![
            Step::Answer(
                "STAT <mine@example.invalid>",
                b"223 0 <someone-else@example.invalid>\r\n",
            ),
            Step::Answer("HEAD <mine@example.invalid>", head),
        ]);
        assert_eq!(verdicts, [expected]);
        assert!(commands.iter().any(|line| line.starts_with("HEAD ")));
    }
}

// With no HEAD to ask, a bare 223 stays a miss.
#[test]
fn a_bare_223_without_head_is_missing() {
    let (verdicts, _) = check_one(vec![
        Step::Answer("STAT <mine@example.invalid>", b"223\r\n"),
        Step::Answer(
            "HEAD <mine@example.invalid>",
            b"500 command not recognized\r\n",
        ),
    ]);
    assert_eq!(verdicts, [false]);
}

// A posting lane that is its server's recovery probe ends the recovery
// when a check is answered with a 223 naming the article, or with a 221.
#[test]
fn a_named_223_or_a_221_answers_the_recovery_probe() {
    for id in ["<held@example.invalid>", "<late@example.invalid>"] {
        let runtime = runtime();
        let (port, server) = spawn_pool_server(1, b"340 send it\r\n", b"240 ok\r\n");
        let (download, _) = counted_route(&runtime);
        let client = pool_client(port, 1, download, None);
        let pool = client.pool();
        pool.quarantine_for_transport_for_test(0);
        pool.expire_quarantine_for_test(0);

        let mut lane = acquire_post(&client).expect("the lapsed quarantine admits its probe");
        assert!(pool.requires_recovery(0), "the probe has not answered yet");
        assert_eq!(lane.check_posted(&[id.to_string()]).unwrap(), [true]);
        assert!(!pool.requires_recovery(0), "{id} answered the probe");
        lane.quit();
        drop(client);
        let seen = server.join().unwrap();
        let heads = seen[0]
            .commands
            .iter()
            .filter(|line| line.starts_with("HEAD "))
            .count();
        assert_eq!(heads, usize::from(id.contains("late")));
    }
}

// A posting route of its own.

use crate::pool::RouteRole;
use weaver_tunnel::pipe::{NntpDirection, SocketClass};

// The sockets a server's route for `role` holds or is dialling.
fn route_sockets_held(client: &NntpClient, role: RouteRole) -> usize {
    let snapshot = client.pool().route_socket_snapshot(0, role);
    snapshot.physical + snapshot.dialing
}

// Each route is up or down on its own: a posting route with no leg taking
// connections refuses a posting lane while BODY lanes open on the download
// route, and a download route with none refuses BODY lanes while posting
// lanes open on the posting route. The route that is down is never dialled.
#[test]
fn each_route_is_up_or_down_on_its_own() {
    for post_down in [true, false] {
        let runtime = runtime();
        let (port, server) = spawn_pool_server(1, b"340 send it\r\n", b"240 ok\r\n");
        let (up, down) = (vec![2], vec![0]);
        let (download, download_route) =
            scripted_route(&runtime, if post_down { up.clone() } else { down.clone() });
        let (post, post_route) = scripted_route(&runtime, if post_down { down } else { up });
        let client = pool_client(port, 2, download, Some(post));

        let pool = client.pool();
        assert_eq!(pool.route_available_for(0, RouteRole::Post), !post_down);
        assert_eq!(pool.route_available_for(0, RouteRole::Download), post_down);
        if post_down {
            let refused = refused_with(acquire_post(&client), "the posting route is down");
            assert!(
                matches!(refused, BlockingBodyLaneAcquireError::NoEligibleServer),
                "{refused:?}"
            );
            drop(acquire_body(&client).expect("the download route is up"));
        } else {
            let refused = refused_with(acquire_body(&client), "the download route is down");
            assert!(
                matches!(refused, BlockingBodyLaneAcquireError::NoEligibleServer),
                "{refused:?}"
            );
            drop(acquire_post(&client).expect("the posting route is up"));
        }
        assert_eq!(
            (post_route.dials(), download_route.dials()),
            (usize::from(!post_down), usize::from(post_down))
        );
        drop(client);
        assert_eq!(server.join().unwrap().len(), 1);
    }
}

// A full posting route refuses a posting lane with the posting route's
// demand and slot: its tunnel presses, the download route's does not, and
// the lane that joins the posting route's line is let go when the posting
// route rings with room. The line never asks the download route for room,
// and a ring of the download route's slot is not one it hears.
#[test]
fn a_full_posting_route_presses_and_waits_on_its_own_room() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(2, b"340 send it\r\n", b"240 ok\r\n");
    let (download, download_route) = scripted_route(&runtime, vec![1]);
    let (post, post_route) = scripted_route(&runtime, vec![1]);
    post_route.full.store(true, Ordering::SeqCst);
    let client = pool_client(port, 2, download, Some(post));
    let pool = client.pool();

    let mut route_demand = Vec::new();
    let error = match client.acquire_blocking_post_lane(ServerId(0), &mut route_demand) {
        Err(BlockingBodyLaneAcquireError::RouteCapacity(error)) => error,
        other => panic!("a full posting route refuses for room: {:?}", other.err()),
    };
    assert_eq!(route_demand.len(), 1, "the posting route's demand is kept");
    assert!(post_route.tunnel.pressing(SocketClass::Nntp));
    assert!(!download_route.tunnel.pressing(SocketClass::Nntp));
    let slots = error
        .route_room_slots()
        .expect("the refusal names its slot");
    assert_eq!(slots.len(), 1);
    assert!(Arc::ptr_eq(&slots[0], &post_route.freed));
    assert!(!Arc::ptr_eq(&slots[0], &download_route.freed));

    let post_waiting = pool.route_line_waiting(ServerId(0), RouteRole::Post);
    let download_waiting = pool.route_line_waiting(ServerId(0), RouteRole::Download);
    let turn = pool
        .join_route_line(ServerId(0), RouteRole::Post, &error, false)
        .expect("the refusal names a slot that rings");
    drop(error);
    assert_eq!(*post_waiting.borrow(), 1);
    assert_eq!(*download_waiting.borrow(), 0);

    download_route.freed.notify_waiters();
    post_route.full.store(false, Ordering::SeqCst);
    post_route.freed.notify_waiters();
    assert_eq!(turn.wait_blocking(std::future::pending::<()>()), Ok(true));
    assert_eq!(
        download_route.rooms(),
        0,
        "the posting route's line never asks the download route"
    );
    assert!(post_route.rooms() >= 1);
    drop(turn);

    drop(route_demand);
    assert!(!post_route.tunnel.pressing(SocketClass::Nntp));
    let lane = acquire_post(&client).expect("the posting route has room again");
    let body = acquire_body(&client).expect("the download route kept its room");
    assert_eq!((post_route.dials(), download_route.dials()), (2, 1));
    drop((lane, body));
    drop(client);
    assert_eq!(server.join().unwrap().len(), 2);
}

// A server with no posting route has one route state, read by both roles.
// One with a posting route has two, the posting one dialling uploads.
#[test]
fn without_a_posting_route_both_roles_read_one_route_state() {
    let runtime = runtime();
    let (download, _) = counted_route(&runtime);
    let client = pool_client(119, 1, download, None);
    let pool = client.pool();
    let (downloads, posts) = (
        pool.route(0, RouteRole::Download),
        pool.route(0, RouteRole::Post),
    );
    assert!(std::ptr::eq(downloads, posts));
    assert!(Arc::ptr_eq(&downloads.dialer, &posts.dialer));
    assert!(Arc::ptr_eq(&downloads.line, &posts.line));
    assert!(Arc::ptr_eq(&downloads.sockets, &posts.sockets));
    // Posting connections still dial as uploads, on the same route.
    let posting = pool
        .blocking_post_connect_config(ServerId(0))
        .unwrap()
        .dialer;
    assert_eq!(posting.direction, NntpDirection::Upload);
    assert!(Arc::ptr_eq(&posting.inner, &downloads.dialer.inner));
    assert_eq!(downloads.dialer.direction, NntpDirection::Download);

    let (download, _) = counted_route(&runtime);
    let (post, _) = counted_route(&runtime);
    let client = pool_client(119, 1, download, Some(post));
    let pool = client.pool();
    let (downloads, posts) = (
        pool.route(0, RouteRole::Download),
        pool.route(0, RouteRole::Post),
    );
    assert!(!Arc::ptr_eq(&downloads.dialer, &posts.dialer));
    assert!(!Arc::ptr_eq(&downloads.line, &posts.line));
    assert!(!Arc::ptr_eq(&downloads.sockets, &posts.sockets));
    assert_eq!(downloads.dialer.direction, NntpDirection::Download);
    assert_eq!(posts.dialer.direction, NntpDirection::Upload);
}

// A server with no posting route dials its posting connections as uploads
// and its BODY connections as downloads, on the one route: one line and
// one set of sockets for both.
#[test]
fn without_a_posting_route_posting_sockets_are_uploads() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(2, b"340 send it\r\n", b"240 ok\r\n");
    let (download, route) = scripted_route(&runtime, vec![2]);
    let client = pool_client(port, 2, download, None);

    let post = acquire_post(&client).expect("the route has room for a posting lane");
    assert_eq!(route.directions(), [NntpDirection::Upload]);
    let body = acquire_body(&client).expect("the route has room for a BODY lane");
    assert_eq!(
        route.directions(),
        [NntpDirection::Upload, NntpDirection::Download]
    );
    assert_eq!(route.dials(), 2);
    let pool = client.pool();
    let (downloads, posts) = (
        pool.route(0, RouteRole::Download),
        pool.route(0, RouteRole::Post),
    );
    assert!(Arc::ptr_eq(&downloads.line, &posts.line));
    assert!(Arc::ptr_eq(&downloads.sockets, &posts.sockets));
    assert_eq!(route_sockets_held(&client, RouteRole::Download), 2);
    drop((post, body));
    drop(client);
    assert_eq!(server.join().unwrap().len(), 2);
}

// A posting socket takes one of the posting route's leg slots, not the
// download route's: with one posting slot, a second posting lane is
// refused for local capacity while a BODY lane still opens on the download
// route's legs. The posting route is asked for upload sockets only.
#[test]
fn a_posting_socket_takes_a_posting_leg_slot() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(2, b"340 send it\r\n", b"240 ok\r\n");
    let (download, download_route) = scripted_route(&runtime, vec![2]);
    let (post, post_route) = scripted_route(&runtime, vec![1]);
    let client = pool_client(port, 3, download, Some(post));
    let pool = client.pool();
    assert_eq!(pool.route_socket_snapshot(0, RouteRole::Post).limit, 1);
    assert_eq!(pool.route_socket_snapshot(0, RouteRole::Download).limit, 2);

    let lane = acquire_post(&client).expect("the posting route has a slot");
    assert_eq!(
        (
            route_sockets_held(&client, RouteRole::Post),
            route_sockets_held(&client, RouteRole::Download)
        ),
        (1, 0)
    );
    let refused = refused_with(
        acquire_post(&client),
        "the posting route's one slot is taken",
    );
    assert!(
        matches!(refused, BlockingBodyLaneAcquireError::LocalCapacity),
        "{refused:?}"
    );
    assert_eq!(post_route.dials(), 1);

    let body = acquire_body(&client).expect("the download route's slots are its own");
    assert_eq!(
        (
            route_sockets_held(&client, RouteRole::Post),
            route_sockets_held(&client, RouteRole::Download)
        ),
        (1, 1)
    );
    assert!(
        post_route
            .directions()
            .iter()
            .all(|direction| *direction == NntpDirection::Upload)
    );
    assert!(
        download_route
            .directions()
            .iter()
            .all(|direction| *direction == NntpDirection::Download)
    );
    drop((lane, body));
    drop(client);
    assert_eq!(server.join().unwrap().len(), 2);
}

// A posting lane that is its server's recovery probe ends the recovery on
// the server's first answer to POST: a 340, a 440 or 500 refusing it, or a
// 441 turning the article down.
#[test]
fn a_posting_probe_leaves_recovery_on_its_post_answer() {
    let cases: [(&'static [u8], &'static [u8]); 4] = [
        (b"340 send it\r\n", b"240 ok\r\n"),
        (b"340 send it\r\n", b"441 posting failed\r\n"),
        (b"440 posting not permitted\r\n", b"240 ok\r\n"),
        (b"500 command not recognized\r\n", b"240 ok\r\n"),
    ];
    for (offer, reply) in cases {
        let runtime = runtime();
        let (port, server) = spawn_pool_server(1, offer, reply);
        let (download, _) = counted_route(&runtime);
        let client = pool_client(port, 1, download, None);
        let pool = client.pool();
        pool.quarantine_for_transport_for_test(0);
        pool.expire_quarantine_for_test(0);

        let mut lane = acquire_post(&client).expect("the lapsed quarantine admits its probe");
        assert!(pool.requires_recovery(0), "the probe has not answered yet");
        let (article, _) = last_part_article("<probe@example.invalid>", b"payload", 1);
        let _ = lane.post(&article);
        assert!(
            !pool.requires_recovery(0),
            "{} answered the probe",
            String::from_utf8_lossy(offer)
        );
        lane.quit();
        drop(client);
        server.join().unwrap();
    }
}

// An article sent in pieces as it is encoded reaches the server as the
// article `build_article` builds.
#[test]
fn an_article_sent_as_it_is_encoded_arrives_as_built() {
    let raw: Vec<u8> = (0..300_000u32).map(|i| (i * 31 + i / 7) as u8).collect();
    let (built, pcrc32) = last_part_article("<pieces@example.invalid>", &raw, 0x1234_5678);
    let (config, server) = spawn_server(
        LISTS_POST,
        vec![
            Step::Answer("POST", b"340 send article\r\n"),
            Step::TakeArticle(b"240 <server@example.invalid> article posted\r\n"),
        ],
    );
    let newsgroups = vec!["alt.binaries.test".to_string()];
    let headers = PostHeaders {
        from: "Poster <poster@example.invalid>",
        newsgroups: &newsgroups,
        subject: "[1/1] - \"file.bin\" yEnc (2/2)",
        message_id: "<pieces@example.invalid>",
        date_unix: 1_796_670_000,
    };
    let part = PostPart {
        name: "file.bin",
        file_size: 750_000 + raw.len() as u64,
        part: 2,
        total_parts: 2,
        begin: 750_000,
        line_length: 128,
        file_crc32: Some(0x1234_5678),
    };

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    let mut in_flight = lane.begin_post(raw.len() as u64).unwrap();
    let mut out = Vec::new();
    write_head(&headers, &part, raw.len() as u64, &mut out).unwrap();
    in_flight.write(&out).unwrap();
    let mut encoder = weaver_yenc::BodyEncoder::new(part.line_length).unwrap();
    for piece in raw.chunks(65_536) {
        out.clear();
        encoder.encode(piece, &mut out).unwrap();
        in_flight.write(&out).unwrap();
    }
    out.clear();
    encoder.finish(&mut out).unwrap();
    write_tail(&part, pcrc32, raw.len() as u64, Some(0x1234_5678), &mut out).unwrap();
    in_flight.write(&out).unwrap();
    let posted = in_flight.finish().unwrap();
    assert_eq!(
        posted.server_message_id.as_deref(),
        Some("server@example.invalid")
    );
    assert!(lane.is_healthy());

    let seen = finish(lane, server);
    assert!(seen.articles == vec![built]);
    assert_eq!(seen.after_steps, b"QUIT\r\n");
    server_caps::forget(&config.host, config.port);
}

// An article left without its end leaves the server inside it: the lane is
// lost, and the next offer fails before anything is sent.
#[test]
fn an_article_dropped_unfinished_loses_the_lane() {
    let (config, server) = spawn_server(
        LISTS_POST,
        vec![
            Step::Answer("POST", b"340 send article\r\n"),
            Step::HangUpMidArticle(5),
        ],
    );

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    let mut in_flight = lane.begin_post(1000).unwrap();
    in_flight.write(b"From:").unwrap();
    drop(in_flight);
    assert!(!lane.is_healthy());
    let Err(failure) = lane.begin_post(1000) else {
        panic!("a lost lane offered an article");
    };
    assert_eq!(failure.point, PostPoint::BeforeArticle);

    let seen = finish(lane, server);
    assert_eq!(seen.articles, vec![b"From:".to_vec()]);
    assert_eq!(seen.commands, ["CAPABILITIES", "POST"]);
    server_caps::forget(&config.host, config.port);
}

// The deadline set when the article is offered covers the most bytes its raw
// part can encode to, at the shortest line a posted article may have.
#[test]
fn the_offered_deadline_covers_the_largest_encoding() {
    let raw = 750_000u64;
    let bound = encoded_upper_bound(raw);
    assert!(
        bound >= weaver_yenc::encode_max_len(raw as usize, crate::post_article::MIN_LINE_LENGTH)
    );
    assert!(bound >= weaver_yenc::encode_max_len(raw as usize, 128));
    let start = Instant::now();
    assert!(article_deadline(start, bound) >= article_deadline(start, raw as usize * 2));
}

// Each article start and end a lane reports to its egress's upload policy.
#[derive(Default)]
struct ArticlesSeen(std::sync::Mutex<Vec<bool>>);

impl crate::upload::UploadPolicy for ArticlesSeen {
    fn admit(
        &self,
        _egress: u32,
    ) -> std::result::Result<crate::upload::UploadGrant, crate::upload::UploadHold> {
        Ok(crate::upload::UploadGrant::default())
    }

    fn charge(&self, _egress: u32, _bytes: u64) {}

    fn lane(&self, _egress: u32, _opened: bool) {}

    fn article(&self, _egress: u32, started: bool) {
        self.0.lock().unwrap().push(started);
    }

    fn changes(&self) -> crate::upload::UploadChange {
        Box::pin(std::future::pending())
    }
}

// An article starts once the server offers to take it, and ends when it is
// finished or dropped unfinished: once each.
#[test]
fn an_article_is_counted_from_the_offer_to_its_end() {
    let (config, server) = spawn_server(
        LISTS_POST,
        vec![
            Step::Answer("POST", b"340 send article\r\n"),
            Step::TakeArticle(b"240 <a@example.invalid> article posted\r\n"),
            Step::Answer("POST", b"340 send article\r\n"),
            Step::HangUpMidArticle(5),
        ],
    );
    let seen = Arc::new(ArticlesSeen::default());
    config
        .dialer
        .egress_controls
        .set_upload_policy(seen.clone());

    let mut lane = BlockingPostLane::connect(&config).unwrap();
    assert!(seen.0.lock().unwrap().is_empty());
    let mut in_flight = lane.begin_post(1000).unwrap();
    assert_eq!(*seen.0.lock().unwrap(), [true]);
    in_flight.write(b"Subject: a\r\n\r\nbody\r\n").unwrap();
    in_flight.finish().unwrap();
    assert_eq!(*seen.0.lock().unwrap(), [true, false]);

    let mut in_flight = lane.begin_post(1000).unwrap();
    in_flight.write(b"From:").unwrap();
    drop(in_flight);
    assert_eq!(*seen.0.lock().unwrap(), [true, false, true, false]);

    let _ = finish(lane, server);
    server_caps::forget(&config.host, config.port);
}

// A BODY lane gone idle as an owned download lane does: its recall hands
// back its socket id and drops the lane, permit and all. The ids recalled
// are kept.
struct IdleDownloadLane {
    owned: Arc<std::sync::Mutex<Option<crate::blocking::BlockingBodyLane>>>,
    recalled: Arc<std::sync::Mutex<Vec<u64>>>,
}

impl IdleDownloadLane {
    fn held(&self) -> bool {
        self.owned.lock().unwrap().is_some()
    }

    fn recalled(&self) -> Vec<u64> {
        self.recalled.lock().unwrap().clone()
    }
}

fn idle_download_lane(lane: crate::blocking::BlockingBodyLane) -> IdleDownloadLane {
    let owned = Arc::new(std::sync::Mutex::new(None));
    let recalled = Arc::new(std::sync::Mutex::new(Vec::new()));
    let hook = {
        let owned = Arc::clone(&owned);
        let recalled = Arc::clone(&recalled);
        Arc::new(move |id| {
            recalled.lock().unwrap().push(id);
            drop(owned.lock().unwrap().take());
        })
    };
    // A waiting post recalls the lane as it registers, so the recall may
    // run before the lane is parked: a lane already recalled is dropped.
    lane.mark_idle(hook);
    let mut parked = owned.lock().unwrap();
    if recalled.lock().unwrap().is_empty() {
        *parked = Some(lane);
    } else {
        drop(lane);
    }
    drop(parked);
    IdleDownloadLane { owned, recalled }
}

// An idle download lane holds the server's one permit. A posting lane that
// finds none asks it to close through the recall its owner registered, on
// the download route although the posting lane has a route of its own,
// and the permit it gives back opens the posting lane at once. The next
// download lease opens a fresh connection, as after an idle release.
#[test]
fn a_posting_lane_recalls_an_idle_download_lane_for_its_permit() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(3, b"340 send it\r\n", b"240 ok\r\n");
    let (download, download_dials) = counted_route(&runtime);
    let (post_route, post_dials) = counted_route(&runtime);
    let client = pool_client(port, 1, download, Some(post_route));
    let pool = client.pool();

    let body = acquire_body(&client).unwrap();
    let first = body.socket_id();
    let idle = idle_download_lane(body);
    let refused = refused_with(acquire_post(&client), "the idle lane holds the permit");
    assert!(
        matches!(refused, BlockingBodyLaneAcquireError::LocalCapacity),
        "{refused:?}"
    );
    assert!(pool.recall_idle_download_lane(ServerId(0)));
    assert_eq!(idle.recalled(), vec![first]);
    assert!(!idle.held());
    let post = acquire_post(&client).expect("the recalled lane's permit opens a posting lane");
    assert_eq!((post_dials.dials(), download_dials.dials()), (1, 1));
    assert!(
        !pool.recall_idle_download_lane(ServerId(0)),
        "no idle download lane is left to ask"
    );
    drop(post);

    let body = acquire_body(&client).expect("a download lease after the recall opens a lane");
    assert_ne!(body.socket_id(), first);
    assert_eq!(download_dials.dials(), 2);
    drop(body);
    drop(client);
    assert_eq!(server.join().unwrap().len(), 3);
}

// A download lane with work in flight is never recalled. A posting lane
// waits for its permit; the wait ends on the permit's return, and the
// posting lane opens.
#[test]
fn a_busy_download_lane_is_waited_for_never_recalled() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(2, b"340 send it\r\n", b"240 ok\r\n");
    let (download, _) = counted_route(&runtime);
    let client = pool_client(port, 1, download, None);
    let pool = client.pool();

    let body = acquire_body(&client).unwrap();
    body.mark_active();
    let refused = refused_with(acquire_post(&client), "the busy lane holds the permit");
    assert!(
        matches!(refused, BlockingBodyLaneAcquireError::LocalCapacity),
        "{refused:?}"
    );
    assert!(!pool.recall_idle_download_lane(ServerId(0)));
    assert!(
        !pool.wait_permit_returned(&[ServerId(0)], std::future::ready(())),
        "a stop ends the wait"
    );
    assert_eq!(
        pool.socket_budget_snapshot(0).post_waiters,
        0,
        "a stop ends the count"
    );
    std::thread::scope(|scope| {
        let waiting =
            scope.spawn(|| pool.wait_permit_returned(&[ServerId(0)], std::future::pending::<()>()));
        drop(body);
        assert!(waiting.join().unwrap(), "the permit came back");
    });
    let post = acquire_post(&client).expect("the returned permit opens a posting lane");
    drop(post);
    drop(client);
    assert_eq!(server.join().unwrap().len(), 2);
}

// With a permit free, no idle download lane is asked to close.
#[test]
fn a_free_permit_recalls_no_idle_download_lane() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(1, b"340 send it\r\n", b"240 ok\r\n");
    let (download, _) = counted_route(&runtime);
    let client = pool_client(port, 2, download, None);

    let idle = idle_download_lane(acquire_body(&client).unwrap());
    assert!(!client.pool().recall_idle_download_lane(ServerId(0)));
    assert!(idle.recalled().is_empty());
    drop(idle.owned.lock().unwrap().take());
    drop(client);
    assert_eq!(server.join().unwrap().len(), 1);
}

// Wait until `count` posts wait for a permit of the server: the budget
// publishes each change, so nothing here depends on time.
fn wait_post_waiters(runtime: &tokio::runtime::Runtime, client: &NntpClient, count: usize) {
    let sockets = &client.pool().route(0, RouteRole::Download).sockets;
    let mut changed = sockets.subscribe();
    runtime.block_on(async {
        while sockets.snapshot().post_waiters != count {
            changed.changed().await.unwrap();
        }
    });
}

// A post waits while the one permit is held by a download lane with work in
// flight. When that lane goes idle, it is recalled for the waiting post as
// it registers its recall, with no idle release to wait out, and the post
// opens on the permit it gives back.
#[test]
fn a_waiting_post_recalls_a_download_lane_as_it_goes_idle() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(2, b"340 send it\r\n", b"240 ok\r\n");
    let (download, _) = counted_route(&runtime);
    let client = pool_client(port, 1, download, None);
    let pool = client.pool();

    let body = acquire_body(&client).unwrap();
    body.mark_active();
    let first = body.socket_id();
    refused_with(acquire_post(&client), "the busy lane holds the permit");
    std::thread::scope(|scope| {
        let waiting =
            scope.spawn(|| pool.wait_permit_returned(&[ServerId(0)], std::future::pending::<()>()));
        wait_post_waiters(&runtime, &client, 1);
        let idle = idle_download_lane(body);
        assert_eq!(idle.recalled(), vec![first]);
        assert!(!idle.held());
        assert!(
            waiting.join().unwrap(),
            "the recalled lane's permit came back"
        );
    });
    wait_post_waiters(&runtime, &client, 0);
    let post = acquire_post(&client).expect("the returned permit opens a posting lane");
    drop(post);
    drop(client);
    assert_eq!(server.join().unwrap().len(), 2);
}

// The lane goes idle after the post found no permit but before its wait
// began. The wait recalls it as it begins, so the post is not left waiting.
// With no post waiting, the idle lane keeps its connection.
#[test]
fn a_lane_idle_before_the_wait_begins_is_recalled_as_it_begins() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(2, b"340 send it\r\n", b"240 ok\r\n");
    let (download, download_dials) = counted_route(&runtime);
    let client = pool_client(port, 1, download, None);
    let pool = client.pool();

    let body = acquire_body(&client).unwrap();
    body.mark_active();
    let first = body.socket_id();
    let refused = refused_with(acquire_post(&client), "the busy lane holds the permit");
    assert!(
        matches!(refused, BlockingBodyLaneAcquireError::LocalCapacity),
        "{refused:?}"
    );
    assert!(!pool.recall_idle_download_lane(ServerId(0)));
    let idle = idle_download_lane(body);
    assert!(idle.recalled().is_empty(), "no post waits yet");
    assert!(idle.held());
    assert!(pool.wait_permit_returned(&[ServerId(0)], std::future::pending::<()>()));
    assert_eq!(idle.recalled(), vec![first]);
    assert!(!idle.held());
    assert_eq!(pool.socket_budget_snapshot(0).post_waiters, 0);
    let post = acquire_post(&client).expect("the returned permit opens a posting lane");
    assert_eq!(download_dials.dials(), 2);
    drop(post);
    drop(client);
    assert_eq!(server.join().unwrap().len(), 2);
}

// Two posts wait while both permits are held by busy download lanes. One
// lane going idle is recalled once: one post opens on its permit, the other
// waits on, and the lane still busy is not taken. Its permit, when it comes
// back, opens the second post.
#[test]
fn one_idle_lane_serves_one_of_two_waiting_posts() {
    let runtime = runtime();
    let (port, server) = spawn_pool_server(4, b"340 send it\r\n", b"240 ok\r\n");
    let (download, _) = counted_route(&runtime);
    let client = pool_client(port, 2, download, None);
    let pool = client.pool();

    let first = acquire_body(&client).unwrap();
    first.mark_active();
    let second = acquire_body(&client).unwrap();
    second.mark_active();
    let first_id = first.socket_id();
    // A post as the posting worker runs it: lease, or wait for a permit and
    // try again; a pick the other post contended is asked again at once.
    let post = || loop {
        match acquire_post(&client) {
            Ok(lane) => return lane,
            Err(BlockingBodyLaneAcquireError::LocalCapacity) => {
                assert!(pool.wait_permit_returned(&[ServerId(0)], std::future::pending::<()>()));
            }
            Err(BlockingBodyLaneAcquireError::SelectionContended) => {}
            Err(error) => panic!("{error:?}"),
        }
    };
    let (opened, opened_rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let posts = [0, 1].map(|_| {
            let opened = opened.clone();
            scope.spawn(move || {
                let lane = post();
                opened.send(()).unwrap();
                lane
            })
        });
        wait_post_waiters(&runtime, &client, 2);
        let idle = idle_download_lane(first);
        opened_rx.recv().unwrap();
        // The post left waiting counts again after any retry it made.
        wait_post_waiters(&runtime, &client, 1);
        assert_eq!(idle.recalled(), vec![first_id]);
        assert!(opened_rx.try_recv().is_err(), "one post still waits");
        drop(second);
        opened_rx.recv().unwrap();
        for post in posts {
            drop(post.join().unwrap());
        }
    });
    drop(client);
    assert_eq!(server.join().unwrap().len(), 4);
}
