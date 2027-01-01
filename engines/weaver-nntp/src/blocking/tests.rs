// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::collections::HashMap;
use std::io::BufRead;
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
#[cfg(not(rustls_tls))]
use std::sync::{MutexGuard, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig as RustlsServerConfig;
use tokio_rustls::rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

mod buffer_cap;
mod group_discovery;
mod idle;
mod login_refusal;
mod small_replies;
mod socket_use;

enum TestArticle {
    Body(Vec<u8>),
    // Only the s2n socket-slice test, which is not built under `rustls_tls`.
    #[cfg(not(rustls_tls))]
    DelayedInitial {
        data: Vec<u8>,
        delay: Duration,
    },
    // Never answers the BODY: only the client's own budget ends the read.
    Silent,
    Truncated {
        data: Vec<u8>,
        wait_for_next_request: bool,
    },
}

#[cfg(not(rustls_tls))]
fn s2n_test_guard() -> MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(())).lock().unwrap()
}

#[cfg(not(rustls_tls))]
fn assert_s2n_socket_timeout_slice(conn: &BlockingNntpConnection) {
    let BlockingTransport::S2n(stream) = &conn.transport else {
        panic!("expected blocking S2N transport");
    };
    assert_eq!(
        stream.tcp.tcp().unwrap().read_timeout().unwrap(),
        Some(S2N_BLOCKING_IO_SLICE)
    );
    assert_eq!(
        stream.tcp.tcp().unwrap().write_timeout().unwrap(),
        Some(S2N_BLOCKING_IO_SLICE)
    );
}

fn yenc_body(data: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    weaver_yenc::encode(data, &mut body, 128, "owned.bin").unwrap();
    body
}

// Nanosecond timestamps alone collide when TLS tests start in parallel;
// the serial keeps each fixture's CA file unique within the process.
fn unique_ca_path(label: &str) -> std::path::PathBuf {
    static CA_SERIAL: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let serial = CA_SERIAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "weaver-{label}-{}-{serial}-{nonce}.pem",
        std::process::id()
    ))
}

// Whether a fixture server's failed write means only that the client had
// already closed its end.
fn client_hung_up(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::UnexpectedEof
    )
}

fn spawn_tls_nntp_server(
    articles: Vec<(&'static str, TestArticle)>,
) -> (
    ServerConfig,
    std::thread::JoinHandle<()>,
    std::path::PathBuf,
) {
    spawn_tls_nntp_server_with_upgrade(articles, false)
}

// The same fixture reached the other way round: the greeting arrives in
// plaintext, the client asks for `STARTTLS`, and the handshake runs on the
// socket that already carried the greeting.
fn spawn_starttls_nntp_server(
    articles: Vec<(&'static str, TestArticle)>,
) -> (
    ServerConfig,
    std::thread::JoinHandle<()>,
    std::path::PathBuf,
) {
    spawn_tls_nntp_server_with_upgrade(articles, true)
}

fn spawn_tls_nntp_server_with_upgrade(
    articles: Vec<(&'static str, TestArticle)>,
    starttls: bool,
) -> (
    ServerConfig,
    std::thread::JoinHandle<()>,
    std::path::PathBuf,
) {
    let certified_key = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .expect("generate test cert");
    let cert_der = certified_key.cert.der().clone();
    let cert_pem = certified_key.cert.pem();
    let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
        certified_key.signing_key.serialize_der(),
    ));

    let server_provider = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider();
    let server_config = RustlsServerConfig::builder_with_provider(Arc::new(server_provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der)
        .expect("server TLS config");

    let ca_path = unique_ca_path("blocking-tls-ca");
    std::fs::write(&ca_path, cert_pem).expect("write blocking TLS CA PEM");

    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();

    let articles = articles
        .into_iter()
        .map(|(id, article)| (id.to_string(), article))
        .collect::<HashMap<_, _>>();
    let handle = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let (socket, _) = listener.accept().await.unwrap();
            let acceptor = TlsAcceptor::from(Arc::new(server_config));
            let mut stream = if starttls {
                let mut plain = BufReader::new(socket);
                plain
                    .get_mut()
                    .write_all(b"200 test server ready\r\n")
                    .await
                    .unwrap();
                plain.get_mut().flush().await.unwrap();
                let mut request = String::new();
                plain.read_line(&mut request).await.unwrap();
                assert_eq!(
                    request.trim_end_matches(['\r', '\n']).to_ascii_uppercase(),
                    "STARTTLS",
                    "the upgrade must be the first command on the plaintext socket"
                );
                plain
                    .get_mut()
                    .write_all(b"382 continue with TLS negotiation\r\n")
                    .await
                    .unwrap();
                plain.get_mut().flush().await.unwrap();
                // No second greeting: the session resumes where it left off,
                // encrypted.
                BufReader::new(acceptor.accept(plain.into_inner()).await.unwrap())
            } else {
                let tls = acceptor.accept(socket).await.unwrap();
                let mut stream = BufReader::new(tls);
                stream
                    .get_mut()
                    .write_all(b"200 test server ready\r\n")
                    .await
                    .unwrap();
                stream.get_mut().flush().await.unwrap();
                stream
            };

            // The client ends most sessions by dropping its connection, and may do
            // so while a response is still being written: a test that abandons a
            // read, or never reads what it asked for, closes first by design. A
            // write that finds the client gone ends the session like a read that
            // does; any other write failure is the fixture's own and fails the test.
            let served: io::Result<()> = async {
                let mut line = String::new();
                let mut close_after_next_request = false;
                loop {
                    line.clear();
                    let Ok(read) = stream.read_line(&mut line).await else {
                        break;
                    };
                    if read == 0 {
                        break;
                    }
                    if close_after_next_request {
                        break;
                    }
                    let command = line.trim_end_matches(['\r', '\n']);
                    if command.eq_ignore_ascii_case("CAPABILITIES") {
                        stream
                            .get_mut()
                            .write_all(
                                b"101 Capability list:\r\nVERSION 2\r\nREADER\r\nPIPELINING\r\n.\r\n",
                            )
                            .await?;
                    } else if command.to_ascii_uppercase().starts_with("GROUP ") {
                        stream
                            .get_mut()
                            .write_all(b"211 1 1 1 alt.test\r\n")
                            .await?;
                    } else if let Some(id) = command.strip_prefix("BODY ") {
                        match articles.get(id.trim()) {
                            Some(TestArticle::Body(data)) => {
                                stream
                                    .get_mut()
                                    .write_all(
                                        format!("222 0 {} body follows\r\n", id.trim()).as_bytes(),
                                    )
                                    .await?;
                                stream.get_mut().write_all(&yenc_body(data)).await?;
                                stream.get_mut().write_all(b".\r\n").await?;
                            }
                            #[cfg(not(rustls_tls))]
                            Some(TestArticle::DelayedInitial { data, delay }) => {
                                tokio::time::sleep(*delay).await;
                                if stream
                                    .get_mut()
                                    .write_all(
                                        format!("222 0 {} body follows\r\n", id.trim()).as_bytes(),
                                    )
                                    .await
                                    .is_err()
                                    || stream.get_mut().write_all(&yenc_body(data)).await.is_err()
                                    || stream.get_mut().write_all(b".\r\n").await.is_err()
                                {
                                    return Ok(());
                                }
                            }
                            Some(TestArticle::Silent) => {}
                            Some(TestArticle::Truncated {
                                data,
                                wait_for_next_request,
                            }) => {
                                stream
                                    .get_mut()
                                    .write_all(
                                        format!("222 0 {} body follows\r\n", id.trim()).as_bytes(),
                                    )
                                    .await?;
                                stream.get_mut().write_all(&yenc_body(data)).await?;
                                stream.get_mut().flush().await?;
                                if *wait_for_next_request {
                                    close_after_next_request = true;
                                } else {
                                    break;
                                }
                            }
                            None => {
                                stream
                                    .get_mut()
                                    .write_all(b"430 no such article\r\n")
                                    .await?;
                            }
                        }
                    } else if command.eq_ignore_ascii_case("QUIT") {
                        stream
                            .get_mut()
                            .write_all(b"205 closing\r\n")
                            .await?;
                        stream.get_mut().flush().await?;
                        break;
                    } else {
                        stream
                            .get_mut()
                            .write_all(b"500 command not recognized\r\n")
                            .await?;
                    }
                    stream.get_mut().flush().await?;
                }
                Ok(())
            }
            .await;
            if let Err(error) = served {
                assert!(
                    client_hung_up(&error),
                    "test NNTP server failed to write: {error}"
                );
            }
        });
    });

    let config = ServerConfig {
        dialer: crate::route_dialer::RouteDialer::direct_for_tests(),
        host: "localhost".to_string(),
        port,
        tls: !starttls,
        starttls,
        username: None,
        password: None,
        connect_timeout: Duration::from_secs(5),
        command_timeout: Duration::from_secs(5),
        buffer_profile: NntpBufferProfile::default(),
        tls_ca_cert: Some(ca_path.clone()),
        tls_name_mismatch_certificate_der: None,
        pipelining: crate::connection::PipeliningCapability::Probe,
        pipelining_depth: None,
        tls_cipher_preference: TlsCipherPreference::Auto,
    };
    (config, handle, ca_path)
}

#[cfg(not(rustls_tls))]
// Forwards the session until the first large TLS record, sends half of it,
// and then holds the connection open until the client closes it: only the
// client's own budget can end its read of that record.
fn spawn_partial_tls_record_proxy(upstream_port: u16) -> (u16, std::thread::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        let (mut downstream, _) = listener.accept().unwrap();
        let mut upstream = weaver_tunnel::test_support::loopback::connect_blocking((
            [127, 0, 0, 1],
            upstream_port,
        ))
        .unwrap();
        let mut request_reader = downstream.try_clone().unwrap();
        let mut request_writer = upstream.try_clone().unwrap();
        let request_forwarder = std::thread::spawn(move || {
            let _ = io::copy(&mut request_reader, &mut request_writer);
        });

        let mut fragmented = false;
        loop {
            let mut header = [0u8; 5];
            if upstream.read_exact(&mut header).is_err() {
                break;
            }
            let record_len = usize::from(u16::from_be_bytes([header[3], header[4]]));
            let mut payload = vec![0u8; record_len];
            if upstream.read_exact(&mut payload).is_err() {
                break;
            }

            if header[0] == 0x17 && record_len >= 8 * 1024 {
                downstream.write_all(&header).unwrap();
                downstream.write_all(&payload[..record_len / 2]).unwrap();
                downstream.flush().unwrap();
                fragmented = true;
                break;
            }

            downstream.write_all(&header).unwrap();
            downstream.write_all(&payload).unwrap();
            downstream.flush().unwrap();
        }

        if fragmented {
            // The forwarder ends when the client closes its side.
            let _ = request_forwarder.join();
            let _ = downstream.shutdown(std::net::Shutdown::Both);
            let _ = upstream.shutdown(std::net::Shutdown::Both);
        } else {
            let _ = downstream.shutdown(std::net::Shutdown::Both);
            let _ = upstream.shutdown(std::net::Shutdown::Both);
            let _ = request_forwarder.join();
        }
        assert!(
            fragmented,
            "proxy never observed a large TLS application record"
        );
    });
    (port, handle)
}

fn test_transfer_control(
    stable_id: u32,
    limit_bytes: u64,
) -> Arc<crate::transfer::ServerTransferControl> {
    crate::transfer::ServerTransferRegistry::new().configure(
        StableServerId(stable_id),
        crate::transfer::ServerTransferConfig {
            closed: false,
            rate_bytes_per_sec: 0,
            quota: Some(crate::transfer::QuotaRuntimeConfig {
                limit_bytes,
                generation: 1,
                retry_at: None,
            }),
        },
    )
}

fn connect_with_backend(config: &ServerConfig, backend: NntpTlsBackend) -> BlockingNntpConnection {
    BlockingNntpConnection::connect_with_backend(config, Some(backend), None).unwrap()
}

// A plain server that answers each AUTHINFO line as it arrives, then
// answers nothing until every pipelined line has arrived — so a client
// that pipelined AUTHINFO, or serialized the rest of the setup, fails.
fn spawn_blocking_pipelined_setup_server(
    auth: Vec<(&'static str, &'static [u8])>,
    expected: Vec<&'static str>,
    responses: &'static [u8],
) -> (u16, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"200 ready\r\n").unwrap();
        let mut reader = std::io::BufReader::new(socket.try_clone().unwrap());
        for (prefix, response) in auth {
            let mut line = String::new();
            let read = reader.read_line(&mut line);
            assert!(matches!(read, Ok(n) if n > 0), "expected {prefix:?}");
            assert!(
                line.starts_with(prefix),
                "expected {prefix:?} but received {line:?}"
            );
            socket.write_all(response).unwrap();
        }
        let mut lines = Vec::new();
        while lines.len() < expected.len() {
            let mut line = String::new();
            let read = reader.read_line(&mut line);
            assert!(
                matches!(read, Ok(n) if n > 0),
                "client did not pipeline the setup commands; received {lines:?}"
            );
            lines.push(line);
        }
        for (line, prefix) in lines.iter().zip(&expected) {
            assert!(
                line.starts_with(prefix),
                "expected {prefix:?} but received {line:?}"
            );
        }
        socket.write_all(responses).unwrap();
        let mut quit = String::new();
        let _ = reader.read_line(&mut quit);
    });
    (port, handle)
}

// A bound no fake server's answer meets: the fake servers here answer, or
// close, and a test whose claim is a timeout sets its own.
const UNREACHED_TIMEOUT: Duration = Duration::from_secs(3600);

fn blocking_pipelined_setup_config(port: u16) -> ServerConfig {
    ServerConfig {
        host: "127.0.0.1".into(),
        port,
        tls: false,
        username: Some("user".into()),
        password: Some("pass".into()),
        pipelining: crate::connection::PipeliningCapability::Known(true),
        connect_timeout: UNREACHED_TIMEOUT,
        command_timeout: UNREACHED_TIMEOUT,
        ..Default::default()
    }
}

// A plain server that answers probe commands from a fixed spool, recording
// every command line it received so a test can assert what was asked.
//
// `stat_reply` and `head_reply` stand in for the status line a server sends
// for an article it does not hold, so a test can make either command look
// unimplemented.
fn spawn_blocking_probe_server(
    held: &'static [&'static str],
    stat_reply: &'static [u8],
    head_reply: &'static [u8],
) -> (u16, Arc<Mutex<Vec<String>>>, std::thread::JoinHandle<()>) {
    spawn_probe_server_asking_login(held, stat_reply, head_reply, ProbeLogin::NotAsked)
}

// When the probe server answers STAT and HEAD with 480.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ProbeLogin {
    // Never.
    NotAsked,
    // Until a login is taken.
    UntilLoggedIn,
    // Always, the login taken or not.
    Always,
}

fn spawn_probe_server_asking_login(
    held: &'static [&'static str],
    stat_reply: &'static [u8],
    head_reply: &'static [u8],
    login: ProbeLogin,
) -> (u16, Arc<Mutex<Vec<String>>>, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorder = Arc::clone(&seen);
    let handle = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"200 ready\r\n").unwrap();
        let mut reader = std::io::BufReader::new(socket.try_clone().unwrap());
        let mut logged_in = false;
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
            let command = line.trim_end_matches(['\r', '\n']).to_string();
            recorder.lock().unwrap().push(command.clone());
            let upper = command.to_ascii_uppercase();
            let asks_login = match login {
                ProbeLogin::NotAsked => false,
                ProbeLogin::UntilLoggedIn => !logged_in,
                ProbeLogin::Always => true,
            };
            let response: Vec<u8> = if upper.starts_with("AUTHINFO USER") {
                b"381 password\r\n".to_vec()
            } else if upper.starts_with("AUTHINFO PASS") {
                logged_in = true;
                b"281 authenticated\r\n".to_vec()
            } else if asks_login && (upper.starts_with("STAT ") || upper.starts_with("HEAD ")) {
                b"480 authentication required\r\n".to_vec()
            } else if let Some(id) = upper.strip_prefix("STAT ") {
                if held.contains(&id.trim()) {
                    format!("223 0 {} article exists\r\n", id.trim()).into_bytes()
                } else {
                    stat_reply.to_vec()
                }
            } else if let Some(id) = upper.strip_prefix("HEAD ") {
                if held.contains(&id.trim()) {
                    format!(
                        "221 0 {} headers follow\r\nSubject: probe\r\n.\r\n",
                        id.trim()
                    )
                    .into_bytes()
                } else {
                    head_reply.to_vec()
                }
            } else if let Some(group) = upper.strip_prefix("GROUP ") {
                if matches!(group.trim(), "ALT.TEST" | "ALT.OTHER") {
                    format!("211 1 1 1 {}\r\n", group.trim().to_ascii_lowercase()).into_bytes()
                } else {
                    b"411 no such newsgroup\r\n".to_vec()
                }
            } else if upper.starts_with("QUIT") {
                let _ = socket.write_all(b"205 closing\r\n");
                break;
            } else {
                b"500 command not recognized\r\n".to_vec()
            };
            if socket.write_all(&response).is_err() {
                break;
            }
        }
    });
    (port, seen, handle)
}

fn group_lines(seen: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|line| line.to_ascii_uppercase().starts_with("GROUP "))
        .cloned()
        .collect()
}

fn probe_server_lane(config: &ServerConfig, groups: &[&str]) -> BlockingBodyLane {
    let groups: Vec<String> = groups.iter().map(|group| (*group).to_string()).collect();
    BlockingBodyLane::connect(
        ServerId(0),
        StableServerId(9001),
        None,
        config,
        &groups,
        Duration::from_secs(30),
        crate::pool::BlockingConnectionPermit::for_tests(),
    )
    .expect("lane connects to the probe server")
}

// On a server that has never demanded a selected group, moving a lane to
// another job's newsgroups sends nothing: BODY by message-id needs no group.
#[test]
fn adopting_groups_on_an_ordinary_server_sends_nothing() {
    let (port, seen, handle) =
        spawn_blocking_probe_server(&[], b"430 no such article\r\n", b"430 no such article\r\n");
    let config = probe_config(port);
    crate::server_caps::forget(&config.host, config.port);

    let mut lane = probe_server_lane(&config, &["alt.test"]);
    lane.adopt_groups(&["alt.other".to_string()]).unwrap();
    lane.adopt_groups(&[]).unwrap();
    lane.park();
    handle.join().unwrap();

    assert!(
        group_lines(&seen).is_empty(),
        "no GROUP should have gone out; saw {:?}",
        seen.lock().unwrap()
    );
}

// On a server that insists on a selected group, the lane walks the next
// job's candidates on the socket it already holds, the same way a fresh
// connect would, and skips the round trip when the group is unchanged.
#[test]
fn adopting_groups_on_a_group_requiring_server_selects_them_in_place() {
    let (port, seen, handle) =
        spawn_blocking_probe_server(&[], b"430 no such article\r\n", b"430 no such article\r\n");
    let config = probe_config(port);
    crate::server_caps::forget(&config.host, config.port);
    crate::server_caps::note_group_required(&config.host, config.port);

    let mut lane = probe_server_lane(&config, &["alt.test"]);
    assert_eq!(group_lines(&seen), vec!["GROUP alt.test".to_string()]);

    lane.adopt_groups(&["alt.missing".to_string(), "alt.other".to_string()])
        .unwrap();
    assert_eq!(
        group_lines(&seen),
        vec![
            "GROUP alt.test".to_string(),
            "GROUP alt.missing".to_string(),
            "GROUP alt.other".to_string(),
        ],
        "a 411 candidate is skipped and the next one selected"
    );

    // Already selected: nothing goes out, even when the selected group is
    // not the first candidate.
    lane.adopt_groups(&["alt.other".to_string()]).unwrap();
    lane.adopt_groups(&["alt.missing".to_string(), "alt.other".to_string()])
        .unwrap();
    assert_eq!(group_lines(&seen).len(), 3);

    // No candidate the server holds: the lane says so rather than pretending.
    let error = lane.adopt_groups(&["alt.missing".to_string()]).unwrap_err();
    assert!(matches!(error, NntpError::NoSuchGroup), "{error:?}");

    lane.park();
    handle.join().unwrap();
    crate::server_caps::forget(&config.host, config.port);
}

fn probe_config(port: u16) -> ServerConfig {
    let mut config = blocking_pipelined_setup_config(port);
    config.username = None;
    config.password = None;
    config
}

// The probe asks STAT for the whole batch and HEAD only for what STAT could
// not find, because a provider's STAT index can lag its spool.
#[test]
fn a_probe_batch_heads_only_the_articles_stat_missed() {
    const HELD: &[&str] = &["<HELD@SILVER.HORIZON>"];
    let (port, seen, handle) =
        spawn_blocking_probe_server(HELD, b"430 no such article\r\n", b"430 no such article\r\n");
    let config = probe_config(port);
    crate::server_caps::forget(&config.host, config.port);

    let mut conn = BlockingNntpConnection::connect(&config).unwrap();
    let verdicts = conn
        .probe_exists(&[
            "<held@silver.horizon>".to_string(),
            "<gone@silver.horizon>".to_string(),
        ])
        .unwrap();
    drop(conn);
    handle.join().unwrap();

    assert_eq!(verdicts, vec![true, false]);
    let seen = seen.lock().unwrap().clone();
    let heads: Vec<&String> = seen
        .iter()
        .filter(|line| line.to_ascii_uppercase().starts_with("HEAD "))
        .collect();
    assert_eq!(
        heads.len(),
        1,
        "only the STAT miss is worth a HEAD; saw {seen:?}"
    );
    assert!(heads[0].contains("gone@silver.horizon"));
}

// The download side takes any 223 as found, a bare one included, and asks
// no HEAD for it.
#[test]
fn a_bare_223_counts_as_found_for_the_download_probe() {
    let (port, seen, handle) =
        spawn_blocking_probe_server(&[], b"223\r\n", b"430 no such article\r\n");
    let config = probe_config(port);
    crate::server_caps::forget(&config.host, config.port);

    let mut conn = BlockingNntpConnection::connect(&config).unwrap();
    let verdicts = conn
        .probe_exists(&["<bare@silver.horizon>".to_string()])
        .unwrap();
    drop(conn);
    handle.join().unwrap();
    crate::server_caps::forget(&config.host, config.port);

    assert_eq!(verdicts, vec![true]);
    assert!(
        seen.lock()
            .unwrap()
            .iter()
            .all(|line| !line.to_ascii_uppercase().starts_with("HEAD ")),
        "a 223 is final on the download side"
    );
}

// A 500 to STAT means the server does not implement it. The batch is settled
// with HEAD instead, the fact is remembered, and the connection is untouched.
#[test]
fn a_server_without_stat_is_probed_with_head_and_stays_healthy() {
    const HELD: &[&str] = &["<HELD@SILVER.HORIZON>"];
    let (port, seen, handle) = spawn_blocking_probe_server(
        HELD,
        b"500 command not recognized\r\n",
        b"430 no such article\r\n",
    );
    let config = probe_config(port);
    crate::server_caps::forget(&config.host, config.port);

    let mut conn = BlockingNntpConnection::connect(&config).unwrap();
    let verdicts = conn
        .probe_exists(&[
            "<held@silver.horizon>".to_string(),
            "<gone@silver.horizon>".to_string(),
        ])
        .unwrap();
    assert_eq!(verdicts, vec![true, false]);
    assert!(!conn.poisoned, "a missing command is not a broken socket");
    assert!(!crate::server_caps::supports_stat(
        &config.host,
        config.port
    ));

    // The next batch skips STAT entirely.
    let seen_before = seen.lock().unwrap().len();
    let again = conn
        .probe_exists(&["<held@silver.horizon>".to_string()])
        .unwrap();
    drop(conn);
    handle.join().unwrap();

    assert_eq!(again, vec![true]);
    let asked: Vec<String> = seen.lock().unwrap()[seen_before..].to_vec();
    assert!(
        asked
            .iter()
            .all(|line| !line.to_ascii_uppercase().starts_with("STAT ")),
        "a retired command must not be sent again; saw {asked:?}"
    );
    crate::server_caps::forget(&config.host, config.port);
}

// Where HEAD is the missing command, STAT's verdict is the final one: the
// batch settles rather than reporting itself unanswerable.
#[test]
fn a_server_without_head_settles_on_the_stat_verdict() {
    const HELD: &[&str] = &["<HELD@SILVER.HORIZON>"];
    let (port, _seen, handle) = spawn_blocking_probe_server(
        HELD,
        b"430 no such article\r\n",
        b"500 command not recognized\r\n",
    );
    let config = probe_config(port);
    crate::server_caps::forget(&config.host, config.port);

    let mut conn = BlockingNntpConnection::connect(&config).unwrap();
    let verdicts = conn
        .probe_exists(&[
            "<held@silver.horizon>".to_string(),
            "<gone@silver.horizon>".to_string(),
        ])
        .unwrap();
    drop(conn);
    handle.join().unwrap();

    assert_eq!(verdicts, vec![true, false]);
    assert!(!crate::server_caps::supports_head(
        &config.host,
        config.port
    ));
    crate::server_caps::forget(&config.host, config.port);
}

// 451 to STAT and HEAD is the article missing, as 430 is: the batch settles
// with a verdict for every id instead of reporting itself unanswerable.
#[test]
fn a_451_to_the_probe_is_a_missing_article() {
    const HELD: &[&str] = &["<HELD@SILVER.HORIZON>"];
    let (port, _seen, handle) = spawn_blocking_probe_server(
        HELD,
        b"451 article not found\r\n",
        b"451 article not found\r\n",
    );
    let config = probe_config(port);
    crate::server_caps::forget(&config.host, config.port);

    let mut lane = probe_server_lane(&config, &[]);
    let result = lane.probe_exists(&[
        "<held@silver.horizon>".to_string(),
        "<gone@silver.horizon>".to_string(),
    ]);
    assert!(!result.inconclusive, "a 451 is an answer");
    assert_eq!(result.exists, vec![true, false]);
    assert!(lane.is_healthy());
    lane.park();
    handle.join().unwrap();
    crate::server_caps::forget(&config.host, config.port);
}

// A 480 to STAT asks for a login, as at a BODY: every reply of the batch is
// read, the connection logs in once on the same socket, and only the ids the
// 480s answered are asked again.
#[test]
fn a_480_to_the_probe_logs_in_and_asks_again() {
    const HELD: &[&str] = &["<HELD@SILVER.HORIZON>"];
    let (port, seen, handle) = spawn_probe_server_asking_login(
        HELD,
        b"430 no such article\r\n",
        b"430 no such article\r\n",
        ProbeLogin::UntilLoggedIn,
    );
    let config = probe_config(port);
    crate::server_caps::forget(&config.host, config.port);

    let mut lane = probe_server_lane(&config, &[]);
    let result = lane.probe_exists(&[
        "<held@silver.horizon>".to_string(),
        "<gone@silver.horizon>".to_string(),
    ]);
    assert!(!result.inconclusive, "the login settled the batch");
    assert_eq!(result.exists, vec![true, false]);
    assert!(lane.is_healthy());
    lane.park();
    handle.join().unwrap();

    let seen = seen.lock().unwrap().clone();
    let stats = positions(&seen, "STAT");
    let users = positions(&seen, "AUTHINFO USER");
    let passes = positions(&seen, "AUTHINFO PASS");
    assert_eq!(users.len(), 1, "one login; saw {seen:?}");
    assert_eq!(seen[users[0]], "AUTHINFO USER ", "the empty login");
    assert_eq!(stats.len(), 4, "each id asked twice; saw {seen:?}");
    assert!(
        stats[1] < users[0] && passes[0] < stats[2],
        "the login goes out after the batch and before it is asked again; saw {seen:?}"
    );
    crate::server_caps::forget(&config.host, config.port);
}

// A 480 to the probe asked again after the login it asked for is the server
// refusing the account: the batch is inconclusive and nothing is booked
// missing.
#[test]
fn a_480_to_the_probe_after_its_login_is_a_refusal() {
    let (port, seen, handle) = spawn_probe_server_asking_login(
        &[],
        b"430 no such article\r\n",
        b"430 no such article\r\n",
        ProbeLogin::Always,
    );
    let config = probe_config(port);
    crate::server_caps::forget(&config.host, config.port);

    let mut conn = BlockingNntpConnection::connect(&config).unwrap();
    let error = conn
        .probe_exists(&["<gone@silver.horizon>".to_string()])
        .unwrap_err();
    assert!(
        matches!(error, NntpError::AuthenticationRequired),
        "{error:?}"
    );
    drop(conn);
    handle.join().unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(
        positions(&seen, "AUTHINFO PASS").len(),
        1,
        "one login, none after; saw {seen:?}"
    );
    crate::server_caps::forget(&config.host, config.port);
}

// A server that has proven it needs a selected group gets the GROUP in the
// same write, after the serial AUTHINFO exchange. Nothing else joins it —
// MODE READER is never sent to anyone.
#[test]
fn blocking_known_pipelining_servers_authenticate_then_get_the_group_in_one_write() {
    let (port, handle) = spawn_blocking_pipelined_setup_server(
        vec![
            ("AUTHINFO USER user", b"381 password\r\n"),
            ("AUTHINFO PASS pass", b"281 welcome\r\n"),
        ],
        vec!["GROUP alt.test"],
        b"211 1 1 1 alt.test\r\n",
    );
    crate::server_caps::note_group_required("127.0.0.1", port);

    let mut conn = BlockingNntpConnection::connect_for_group(
        &blocking_pipelined_setup_config(port),
        Some("alt.test"),
    )
    .unwrap();

    assert_eq!(conn.current_group(), Some("alt.test"));
    // The lane's own selection short-circuits on the pipelined group.
    conn.select_group("alt.test").unwrap();
    drop(conn);
    handle.join().unwrap();
    crate::server_caps::forget("127.0.0.1", port);
}

// Session setup is authentication and nothing else, so the first line after
// the last AUTHINFO answer is the caller's own command.
#[test]
fn blocking_unproven_server_gets_no_mode_reader_and_no_group() {
    let (port, handle) = spawn_blocking_pipelined_setup_server(
        vec![
            ("AUTHINFO USER user", b"381 password\r\n"),
            ("AUTHINFO PASS pass", b"281 welcome\r\n"),
        ],
        vec!["BODY <first@example.com>"],
        b"430 no article\r\n",
    );

    let mut conn = BlockingNntpConnection::connect_for_group(
        &blocking_pipelined_setup_config(port),
        Some("alt.test"),
    )
    .unwrap();

    assert_eq!(conn.current_group(), None);
    // The scripted server asserts the command it receives, so a 430 here
    // is the proof that BODY was the next line on the wire.
    let response = conn
        .send_command(&Command::Body(ArticleId::MessageId(
            "<first@example.com>".to_string(),
        )))
        .unwrap();
    assert_eq!(response.code.raw(), 430);
    drop(conn);
    handle.join().unwrap();
    crate::server_caps::forget("127.0.0.1", port);
}

// A 500 to BODY is the server refusing that command and nothing more: the
// connection stays usable and no future connection changes its behaviour.
#[test]
fn blocking_500_after_setup_leaves_the_connection_alone() {
    let (port, handle) = spawn_blocking_pipelined_setup_server(
        vec![
            ("AUTHINFO USER user", b"381 password\r\n"),
            ("AUTHINFO PASS pass", b"281 welcome\r\n"),
        ],
        vec!["BODY <first@example.com>"],
        b"500 unknown command\r\n",
    );

    let mut conn =
        BlockingNntpConnection::connect_for_group(&blocking_pipelined_setup_config(port), None)
            .unwrap();

    let response = conn
        .send_command(&Command::Body(ArticleId::MessageId(
            "<first@example.com>".to_string(),
        )))
        .unwrap();
    assert_eq!(response.code.raw(), 500);
    assert!(!conn.poisoned, "a refused command is not a broken socket");
    assert!(
        !conn.needs_group_prologue(),
        "a refused BODY says nothing about groups"
    );
    drop(conn);
    handle.join().unwrap();
    crate::server_caps::forget("127.0.0.1", port);
}

// A 412 for a message-id fetch is the server insisting on a selected
// group, which RFC 3977 does not require of it.
#[test]
fn blocking_412_after_setup_records_the_group_requirement() {
    let (port, handle) = spawn_blocking_pipelined_setup_server(
        vec![
            ("AUTHINFO USER user", b"381 password\r\n"),
            ("AUTHINFO PASS pass", b"281 welcome\r\n"),
        ],
        vec!["BODY <first@example.com>"],
        b"412 no newsgroup selected\r\n",
    );

    let mut conn = BlockingNntpConnection::connect_for_group(
        &blocking_pipelined_setup_config(port),
        Some("alt.test"),
    )
    .unwrap();
    assert!(!conn.needs_group_prologue());

    let response = conn
        .send_command(&Command::Body(ArticleId::MessageId(
            "<first@example.com>".to_string(),
        )))
        .unwrap();
    let error = NntpError::from_status(response.code, &response.message);
    assert!(matches!(error, NntpError::NoGroupSelected));
    assert!(is_transient(&error), "discovery must allow a grouped retry");

    assert!(
        conn.needs_group_prologue(),
        "the 412 should have been recorded against the server"
    );
    assert!(conn.poisoned);
    drop(conn);
    handle.join().unwrap();
    crate::server_caps::forget("127.0.0.1", port);
}

#[test]
fn blocking_pipelined_setup_maps_a_rejected_password() {
    let (port, handle) = spawn_blocking_pipelined_setup_server(
        vec![
            ("AUTHINFO USER user", b"381 password\r\n"),
            ("AUTHINFO PASS pass", b"481 bad password\r\n"),
        ],
        vec![],
        b"",
    );

    let result = BlockingNntpConnection::connect(&blocking_pipelined_setup_config(port));

    let Err(error) = result else {
        panic!("expected a rejected password");
    };
    assert!(
        matches!(error, NntpError::AuthenticationFailed),
        "{error:?}"
    );
    handle.join().unwrap();
}

// On a server known to pipeline, whose setup would send a GROUP after the
// login, a refused AUTHINFO keeps the server's own reply line with the login
// hidden in it, and nothing
// after the refused line is sent.
#[test]
fn a_refused_login_in_pipelined_setup_keeps_the_servers_reply() {
    for (auth, code, text) in [
        (
            vec![
                ("AUTHINFO USER user", &b"381 password\r\n"[..]),
                (
                    "AUTHINFO PASS pass",
                    &b"481 Authentication failed for user\r\n"[..],
                ),
            ],
            481,
            "Authentication failed for ***",
        ),
        (
            vec![(
                "AUTHINFO USER user",
                &b"502 Access denied, no posting\r\n"[..],
            )],
            502,
            "Access denied, no posting",
        ),
    ] {
        let (port, handle) = spawn_blocking_pipelined_setup_server(auth, vec![], b"");
        crate::server_caps::note_group_required("127.0.0.1", port);

        let (result, refusal) = crate::blocking::with_setup_refusal(|| {
            BlockingNntpConnection::connect_for_group(
                &blocking_pipelined_setup_config(port),
                Some("alt.test"),
            )
        });

        assert!(result.is_err(), "{code}: the login is refused");
        assert_eq!(
            refusal,
            Some(crate::blocking::SetupRefusal {
                login: true,
                code,
                text: text.to_owned(),
            })
        );
        handle.join().unwrap();
        crate::server_caps::forget("127.0.0.1", port);
    }
}

fn tls_lane_reads_single_body_response(backend: NntpTlsBackend) {
    let (config, handle, ca_path) = spawn_tls_nntp_server(vec![(
        "<solo@test>",
        TestArticle::Body(b"single article body".to_vec()),
    )]);
    let mut conn = connect_with_backend(&config, backend);
    conn.select_group("alt.test").unwrap();

    let article = conn.stream_yenc_article("<solo@test>").unwrap();

    assert_eq!(article.into_data(), b"single article body");
    conn.quit().unwrap();
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

// E12: the blocking article reader had no chunk callback at all, so every
// caller buffered the whole article and `output_callback_cpu` was
// permanently zero. Decoded batches must now reach the callback as they
// are produced, in order, and concatenate to the buffered article.
fn tls_lane_delivers_decoded_batches_to_chunk_callback(backend: NntpTlsBackend) {
    // Past two fixed 512 KiB targets; the part declares its length, so it
    // arrives as one batch of that length.
    let original: Vec<u8> = (0..(2 * 512 * 1024 + 123))
        .map(|i| (i % 251) as u8)
        .collect();
    let (config, handle, ca_path) = spawn_tls_nntp_server(vec![(
        "<batched@test>",
        TestArticle::Body(original.clone()),
    )]);
    let mut conn = connect_with_backend(&config, backend);
    conn.select_group("alt.test").unwrap();

    let mut delivered: Vec<Vec<u8>> = Vec::new();
    let article = conn
        .stream_yenc_article_with_chunks("<batched@test>", |chunk| {
            delivered.push(chunk.to_vec());
            Ok(())
        })
        .unwrap();

    assert_eq!(delivered.len(), 1, "batch lengths {:?}", {
        delivered.iter().map(Vec::len).collect::<Vec<_>>()
    });
    assert_eq!(delivered[0].len(), original.len());

    let streamed: Vec<u8> = delivered.concat();
    assert_eq!(streamed, original);
    assert_eq!(streamed, article.to_data());
    assert_eq!(article.stats.output_batches as usize, delivered.len());

    conn.quit().unwrap();
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

fn tls_lane_reads_pipelined_body_responses(backend: NntpTlsBackend) {
    let sequential_data = vec![0x11; 512];
    let first_data = vec![0x22; 512];
    let second_data = vec![0x33; 512];
    let reset_data = vec![0x44; 512];
    let (config, handle, ca_path) = spawn_tls_nntp_server(vec![
        (
            "<sequential@test>",
            TestArticle::Body(sequential_data.clone()),
        ),
        ("<one@test>", TestArticle::Body(first_data.clone())),
        ("<two@test>", TestArticle::Body(second_data.clone())),
        ("<reset@test>", TestArticle::Body(reset_data.clone())),
    ]);
    let checkpoint_plan = CheckpointPlan::from_sizes([
        std::num::NonZeroU64::new(64).unwrap(),
        std::num::NonZeroU64::new(96).unwrap(),
    ])
    .plan;
    let mut conn = connect_with_backend(&config, backend);
    conn.select_group("alt.test").unwrap();
    conn.set_checkpoint_plan(checkpoint_plan.clone());

    let sequential = conn.stream_yenc_article("<sequential@test>").unwrap();
    let sequential_result = sequential.body.yenc().unwrap();
    assert_eq!(sequential_result.checkpoint_plan, checkpoint_plan);
    assert!(sequential_result.segments.len() > 1);
    assert_eq!(sequential.into_data(), sequential_data);

    conn.write_body_request("<one@test>").unwrap();
    conn.write_body_request("<two@test>").unwrap();
    conn.flush_commands().unwrap();

    let first = conn.stream_next_yenc_article().unwrap();
    let second = conn.stream_next_yenc_article().unwrap();

    let first_result = first.body.yenc().unwrap();
    assert_eq!(first_result.checkpoint_plan, checkpoint_plan);
    assert!(first_result.segments.len() > 1);
    assert_eq!(first.into_data(), first_data);
    let second_result = second.body.yenc().unwrap();
    assert_eq!(second_result.checkpoint_plan, checkpoint_plan);
    assert!(second_result.segments.len() > 1);
    assert_eq!(second.into_data(), second_data);

    conn.set_checkpoint_plan(CheckpointPlan::None);
    conn.write_body_request("<reset@test>").unwrap();
    conn.flush_commands().unwrap();
    let reset = conn.stream_next_yenc_article().unwrap();
    let reset_result = reset.body.yenc().unwrap();
    assert_eq!(reset_result.checkpoint_plan, CheckpointPlan::None);
    assert_eq!(reset_result.segments.len(), 1);
    assert_eq!(reset.into_data(), reset_data);

    assert!(conn.stats().tls_recv_calls > 0);
    assert!(conn.stats().tls_send_calls > 0);
    conn.quit().unwrap();
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

fn tls_lane_reads_large_pipelined_body_responses(backend: NntpTlsBackend) {
    let (config, handle, ca_path) = spawn_tls_nntp_server(vec![
        ("<one@test>", TestArticle::Body(vec![b'a'; 128 * 1024])),
        ("<two@test>", TestArticle::Body(vec![b'b'; 128 * 1024])),
    ]);
    let mut conn = connect_with_backend(&config, backend);
    conn.select_group("alt.test").unwrap();
    conn.write_body_request("<one@test>").unwrap();
    conn.write_body_request("<two@test>").unwrap();
    conn.flush_commands().unwrap();

    let first = conn.stream_next_yenc_article().unwrap();
    let second = conn.stream_next_yenc_article().unwrap();

    assert_eq!(first.to_data(), vec![b'a'; 128 * 1024]);
    assert_eq!(second.to_data(), vec![b'b'; 128 * 1024]);
    conn.quit().unwrap();
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

fn tls_lane_reports_missing_article(backend: NntpTlsBackend) {
    let (config, handle, ca_path) = spawn_tls_nntp_server(Vec::new());
    let mut conn = connect_with_backend(&config, backend);
    conn.select_group("alt.test").unwrap();

    let error = conn.stream_yenc_article("<missing@test>").unwrap_err();

    assert!(matches!(
        error,
        FusedYencError::Nntp(NntpError::NoSuchArticle { .. })
            | FusedYencError::Nntp(NntpError::ArticleNotFound)
    ));
    conn.quit().unwrap();
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

fn tls_pipeline_failure_drains_permits_before_any_reuse(backend: NntpTlsBackend) {
    let (config, handle, ca_path) = spawn_tls_nntp_server(vec![(
        "<first@test>",
        TestArticle::Truncated {
            data: b"partial".to_vec(),
            wait_for_next_request: true,
        },
    )]);
    let mut conn = connect_with_backend(&config, backend);
    let control = test_transfer_control(90, 1_000);
    conn.set_transfer_control(Some(control.clone()));
    conn.write_body_request_with_estimate("<first@test>", 400)
        .unwrap();
    conn.write_body_request_with_estimate("<second@test>", 400)
        .unwrap();
    assert_eq!(conn.body_accounting.len(), 2);
    assert_eq!(control.snapshot().quota_reserved_bytes, 800);
    conn.flush_commands().unwrap();

    let error = conn.stream_next_yenc_article().unwrap_err();
    assert!(matches!(
        error,
        FusedYencError::Nntp(NntpError::ServerDisconnectedMidBody)
            | FusedYencError::Nntp(NntpError::Io(_))
            | FusedYencError::Nntp(NntpError::ConnectionClosed)
            | FusedYencError::Nntp(NntpError::TruncatedMultilineBody)
            | FusedYencError::Yenc(_)
    ));
    assert!(conn.poisoned);
    assert!(conn.body_accounting.is_empty());
    assert_eq!(control.snapshot().quota_reserved_bytes, 0);

    // Exercise the same queue as a hypothetical reuse guard: after the
    // failure drain, a fresh reservation must be the only queued permit.
    conn.reserve_body(200).unwrap();
    assert_eq!(conn.body_accounting.len(), 1);
    assert_eq!(control.snapshot().quota_reserved_bytes, 200);
    conn.abort_all_bodies();
    assert_eq!(control.snapshot().quota_reserved_bytes, 0);

    drop(conn);
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

// A TLS server answers 441 part way through an article and hangs up: the
// send fails, and the refusal behind it is still read. Windows may discard
// it with the connection.
#[cfg(not(windows))]
fn tls_lane_keeps_a_refusal_behind_a_broken_send(backend: NntpTlsBackend) {
    let certified_key = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
        certified_key.signing_key.serialize_der(),
    ));
    let provider = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider();
    let server_config = RustlsServerConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certified_key.cert.der().clone()], key)
        .unwrap();
    let ca_path = unique_ca_path("blocking-refusal-ca");
    std::fs::write(&ca_path, certified_key.cert.pem()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        let session = tokio_rustls::rustls::ServerConnection::new(Arc::new(server_config)).unwrap();
        let mut tls =
            std::io::BufReader::new(tokio_rustls::rustls::StreamOwned::new(session, socket));
        tls.get_mut().write_all(b"200 posting allowed\r\n").unwrap();
        loop {
            let mut line = String::new();
            tls.read_line(&mut line).unwrap();
            if line.starts_with("POST") {
                break;
            }
            tls.get_mut().write_all(b"500 what\r\n").unwrap();
        }
        tls.get_mut().write_all(b"340 send article\r\n").unwrap();
        io::Read::read_exact(&mut tls, &mut [0; 4096]).unwrap();
        tls.get_mut().write_all(b"441 Posting failed\r\n").unwrap();
    });
    let config = ServerConfig {
        host: "localhost".into(),
        port,
        tls: true,
        tls_ca_cert: Some(ca_path.clone()),
        ..ServerConfig::default()
    };

    let mut conn = connect_with_backend(&config, backend);
    assert_eq!(conn.send_command(&Command::Post).unwrap().code.raw(), 340);
    let article = vec![b'a'; 64 << 20];
    let deadline = Instant::now() + conn.command_timeout;
    conn.write_bytes_before(&article, deadline).unwrap_err();
    server.join().unwrap();
    assert_eq!(
        conn.refusal_waiting(),
        Some((441, "Posting failed".to_string()))
    );
    drop(conn);
    let _ = std::fs::remove_file(ca_path);
}

fn tls_lane_reports_truncated_response(backend: NntpTlsBackend) {
    let (config, handle, ca_path) = spawn_tls_nntp_server(vec![(
        "<truncated@test>",
        TestArticle::Truncated {
            data: b"incomplete article".to_vec(),
            wait_for_next_request: false,
        },
    )]);
    let mut conn = connect_with_backend(&config, backend);
    conn.select_group("alt.test").unwrap();

    let error = conn.stream_yenc_article("<truncated@test>").unwrap_err();

    assert!(matches!(
        error,
        FusedYencError::Nntp(NntpError::ConnectionClosed)
            | FusedYencError::Nntp(NntpError::Io(_))
            | FusedYencError::Nntp(NntpError::TruncatedMultilineBody)
            | FusedYencError::Yenc(_)
    ));
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

fn assert_blocking_known_pipelining_skips_capabilities_probe(supports_pipelining: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"200 ready\r\n").unwrap();
        socket.flush().unwrap();

        // No credentials and a known capability answer: setup has nothing
        // to say, so the server must see no command at all.
        let mut reader = std::io::BufReader::new(socket.try_clone().unwrap());
        socket
            .set_read_timeout(Some(Duration::from_millis(250)))
            .unwrap();
        let mut trailing = String::new();
        match reader.read_line(&mut trailing) {
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
                ) => {}
            Ok(0) => {}
            Ok(_) => panic!("known capability mode sent an unexpected command: {trailing:?}"),
            Err(error) => panic!("unexpected read error: {error}"),
        }
    });

    let config = ServerConfig {
        host: "127.0.0.1".into(),
        port,
        tls: false,
        connect_timeout: UNREACHED_TIMEOUT,
        command_timeout: UNREACHED_TIMEOUT,
        pipelining: crate::connection::PipeliningCapability::Known(supports_pipelining),
        ..Default::default()
    };
    let conn = BlockingNntpConnection::connect(&config).unwrap();
    assert_eq!(
        conn.capabilities().supports_pipelining(),
        supports_pipelining
    );
    drop(conn);
    server.join().unwrap();
}

#[test]
fn blocking_known_pipelining_skips_capabilities_probe() {
    assert_blocking_known_pipelining_skips_capabilities_probe(true);
}

#[test]
fn blocking_known_non_pipelining_skips_capabilities_probe() {
    assert_blocking_known_pipelining_skips_capabilities_probe(false);
}

fn starttls_lane_reads_a_body_after_the_upgrade(backend: NntpTlsBackend) {
    let (config, handle, ca_path) = spawn_starttls_nntp_server(vec![(
        "<upgraded@test>",
        TestArticle::Body(b"body carried after the in-band upgrade".to_vec()),
    )]);
    assert!(!config.tls, "the dial itself is plaintext");
    let mut conn = connect_with_backend(&config, backend);
    conn.select_group("alt.test").unwrap();

    let article = conn.stream_yenc_article("<upgraded@test>").unwrap();

    assert_eq!(
        article.into_data(),
        b"body carried after the in-band upgrade"
    );
    conn.quit().unwrap();
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

// A STARTTLS server is lane-served like any other: the greeting arrives in
// plaintext, the upgrade runs in band, and the rest of the session — group
// selection and BODY included — is encrypted on the same socket.
#[test]
fn blocking_starttls_rustls_reads_a_body_after_the_upgrade() {
    starttls_lane_reads_a_body_after_the_upgrade(NntpTlsBackend::ManualRustls);
}

#[cfg(not(rustls_tls))]
#[test]
fn blocking_starttls_s2n_reads_a_body_after_the_upgrade() {
    let _guard = s2n_test_guard();
    starttls_lane_reads_a_body_after_the_upgrade(NntpTlsBackend::S2n);
}

// The server test reads the suite the handshake settled on and how long the
// setup's CAPABILITIES took to answer, off the connection downloads use.
fn tls_connection_reports_its_cipher_suite_and_capabilities_round_trip(backend: NntpTlsBackend) {
    let (config, handle, ca_path) = spawn_tls_nntp_server(Vec::new());
    let mut conn = connect_with_backend(&config, backend);

    let suite = conn
        .negotiated_cipher_suite()
        .expect("a TLS connection names its suite");
    assert!(
        suite.contains("GCM") || suite.contains("CHACHA20"),
        "{suite}"
    );
    assert!(conn.capabilities_round_trip().is_some());
    assert!(conn.capabilities().supports_pipelining());

    conn.quit().unwrap();
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

#[test]
fn blocking_rustls_reports_its_cipher_suite_and_capabilities_round_trip() {
    tls_connection_reports_its_cipher_suite_and_capabilities_round_trip(
        NntpTlsBackend::ManualRustls,
    );
}

#[cfg(not(rustls_tls))]
#[test]
fn blocking_s2n_reports_its_cipher_suite_and_capabilities_round_trip() {
    let _guard = s2n_test_guard();
    tls_connection_reports_its_cipher_suite_and_capabilities_round_trip(NntpTlsBackend::S2n);
}

// A known capability skips CAPABILITIES, so there is no round trip to report,
// and a plaintext connection has no suite.
#[test]
fn blocking_connection_without_a_capabilities_exchange_reports_no_round_trip() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"200 test server ready\r\n").unwrap();
        let mut reader = std::io::BufReader::new(socket.try_clone().unwrap());
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert_eq!(line.trim_end(), "QUIT");
        socket.write_all(b"205 closing\r\n").unwrap();
    });
    let config = ServerConfig {
        host: "127.0.0.1".into(),
        port,
        tls: false,
        pipelining: crate::connection::PipeliningCapability::Known(true),
        ..ServerConfig::default()
    };
    let mut conn = BlockingNntpConnection::connect(&config).unwrap();

    assert_eq!(conn.capabilities_round_trip(), None);
    assert_eq!(conn.negotiated_cipher_suite(), None);

    conn.quit().unwrap();
    handle.join().unwrap();
}

// A server that refuses the upgrade must fail the connect rather than carry
// on in plaintext: the credentials and the article both come after this
// point, and the config asked for them to be encrypted.
#[test]
fn blocking_starttls_refusal_fails_the_connect() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"200 test server ready\r\n").unwrap();
        socket.flush().unwrap();
        let mut reader = std::io::BufReader::new(socket.try_clone().unwrap());
        let mut request = String::new();
        reader.read_line(&mut request).unwrap();
        assert_eq!(request.trim_end_matches(['\r', '\n']), "STARTTLS");
        socket
            .write_all(b"580 can not initiate TLS now\r\n")
            .unwrap();
        socket.flush().unwrap();
    });

    let config = ServerConfig {
        host: "127.0.0.1".to_string(),
        port,
        tls: false,
        starttls: true,
        connect_timeout: Duration::from_secs(5),
        command_timeout: Duration::from_secs(5),
        ..ServerConfig::default()
    };
    let Err(error) = BlockingNntpConnection::connect_with_backend(
        &config,
        Some(NntpTlsBackend::ManualRustls),
        None,
    ) else {
        panic!("a refused upgrade must not yield a usable connection");
    };

    assert!(
        matches!(
            error,
            NntpError::UnexpectedResponse { code, .. } if code.raw() == 580
        ),
        "{error:?}"
    );
    handle.join().unwrap();
}

// A write far past rustls's 64 KiB plaintext queue goes out whole, in
// pieces, on the manual rustls stream. Each line is a command the server
// does not know, so one 500 per line proves every line arrived intact and
// in order, and the GROUP after them proves the session is still in step.
#[test]
fn blocking_rustls_writes_past_the_plaintext_queue() {
    const LINE: usize = 1024;
    const LINES: usize = 1229; // 1.2 MiB
    let (config, handle, ca_path) = spawn_tls_nntp_server(Vec::new());
    let mut conn = connect_with_backend(&config, NntpTlsBackend::ManualRustls);
    assert!(matches!(conn.transport, BlockingTransport::Rustls(_)));

    let mut payload = Vec::with_capacity(LINE * LINES);
    for index in 0..LINES {
        let start = payload.len();
        payload.extend_from_slice(format!("XUNKNOWN {index} ").as_bytes());
        payload.resize(start + LINE - 2, b'a' + (index % 26) as u8);
        payload.extend_from_slice(b"\r\n");
    }
    assert!(payload.len() >= 1200 * 1024);
    let sends_before = conn.stats().tls_send_calls;
    conn.write_bytes_with_timeout(&payload, Duration::from_secs(5))
        .unwrap();
    conn.flush_commands().unwrap();
    assert!(conn.stats().tls_send_calls - sends_before > 1);

    for index in 0..LINES {
        let response = conn.read_response().unwrap();
        assert_eq!(response.code.raw(), 500, "line {index}");
    }
    conn.select_group("alt.test").unwrap();
    conn.quit().unwrap();
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

#[test]
fn blocking_rustls_reads_single_body_response() {
    tls_lane_reads_single_body_response(NntpTlsBackend::ManualRustls);
}

#[test]
fn blocking_rustls_reads_pipelined_body_responses() {
    tls_lane_reads_pipelined_body_responses(NntpTlsBackend::ManualRustls);
}

#[test]
fn blocking_rustls_delivers_decoded_batches_to_chunk_callback() {
    tls_lane_delivers_decoded_batches_to_chunk_callback(NntpTlsBackend::ManualRustls);
}

#[test]
fn blocking_rustls_reads_large_pipelined_body_responses() {
    tls_lane_reads_large_pipelined_body_responses(NntpTlsBackend::ManualRustls);
}

#[test]
fn blocking_rustls_reports_missing_article() {
    tls_lane_reports_missing_article(NntpTlsBackend::ManualRustls);
}

#[test]
fn blocking_rustls_reports_truncated_response() {
    tls_lane_reports_truncated_response(NntpTlsBackend::ManualRustls);
}

#[test]
fn blocking_rustls_delayed_initial_consumes_active_budget() {
    let (config, handle, ca_path) =
        spawn_tls_nntp_server(vec![("<delayed@test>", TestArticle::Silent)]);
    let mut conn = connect_with_backend(&config, NntpTlsBackend::ManualRustls);
    conn.select_group("alt.test").unwrap();
    let mut budget = ActiveTransferBudget::new(Duration::from_millis(75));

    let error = conn
        .stream_yenc_article_with_active_budget("<delayed@test>", 0, &mut budget)
        .unwrap_err();

    assert!(matches!(
        error,
        FusedYencError::Nntp(NntpError::SoftTimeout { .. })
    ));
    assert!(conn.poisoned);
    drop(conn);
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

// The budget and the rate wait read one clock that moves only across rate
// waits: the waits add up to far more than the budget, and the I/O between
// them counts for nothing, so only the rate wait could spend the budget.
#[test]
fn blocking_rustls_rate_wait_is_excluded_from_active_budget() {
    const BODY_LEN: usize = 2_000;
    const ACTIVE_BUDGET: Duration = Duration::from_secs(60);
    let clock = crate::transfer::TransferClock::WAITS_ONLY;

    let (config, handle, ca_path) = spawn_tls_nntp_server(vec![(
        "<rate-wait@test>",
        TestArticle::Body(vec![b'A'; BODY_LEN]),
    )]);
    let mut conn = connect_with_backend(&config, NntpTlsBackend::ManualRustls);
    let control = crate::transfer::ServerTransferRegistry::with_clock(clock).configure(
        StableServerId(104),
        crate::transfer::ServerTransferConfig {
            closed: false,
            rate_bytes_per_sec: 1,
            quota: None,
        },
    );
    conn.set_transfer_control(Some(control));
    conn.select_group("alt.test").unwrap();
    let mut budget = ActiveTransferBudget::with_clock(clock, ACTIVE_BUDGET);

    let article = conn
        .stream_yenc_article_with_active_budget("<rate-wait@test>", 0, &mut budget)
        .expect("deliberate rate wait must not exhaust the active budget");

    assert!(
        article.stats.throttle_wait > ACTIVE_BUDGET,
        "test must force a throttle wait longer than the active budget: {:?}",
        article.stats.throttle_wait
    );
    assert_eq!(article.into_data(), vec![b'A'; BODY_LEN]);
    conn.quit().unwrap();
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

#[cfg(not(windows))]
#[test]
fn blocking_rustls_keeps_a_refusal_behind_a_broken_send() {
    tls_lane_keeps_a_refusal_behind_a_broken_send(NntpTlsBackend::ManualRustls);
}

#[cfg(not(any(rustls_tls, windows)))]
#[test]
fn blocking_s2n_keeps_a_refusal_behind_a_broken_send() {
    let _guard = s2n_test_guard();
    tls_lane_keeps_a_refusal_behind_a_broken_send(NntpTlsBackend::S2n);
}

#[test]
fn blocking_rustls_pipeline_failure_drains_transfer_permits() {
    tls_pipeline_failure_drains_permits_before_any_reuse(NntpTlsBackend::ManualRustls);
}

#[cfg(not(rustls_tls))]
#[test]
fn blocking_s2n_fd_reads_single_body_response() {
    let _guard = s2n_test_guard();
    tls_lane_reads_single_body_response(NntpTlsBackend::S2n);
}

#[cfg(not(rustls_tls))]
#[test]
fn blocking_s2n_fd_reads_pipelined_body_responses() {
    let _guard = s2n_test_guard();
    tls_lane_reads_pipelined_body_responses(NntpTlsBackend::S2n);
}

#[cfg(not(rustls_tls))]
#[test]
fn blocking_s2n_delivers_decoded_batches_to_chunk_callback() {
    let _guard = s2n_test_guard();
    tls_lane_delivers_decoded_batches_to_chunk_callback(NntpTlsBackend::S2n);
}

#[cfg(not(rustls_tls))]
#[test]
fn blocking_s2n_reads_large_pipelined_body_responses() {
    let _guard = s2n_test_guard();
    tls_lane_reads_large_pipelined_body_responses(NntpTlsBackend::S2n);
}

#[cfg(not(rustls_tls))]
#[test]
fn blocking_s2n_fd_reports_missing_article() {
    let _guard = s2n_test_guard();
    tls_lane_reports_missing_article(NntpTlsBackend::S2n);
}

#[cfg(not(rustls_tls))]
#[test]
fn blocking_s2n_fd_reports_truncated_response() {
    let _guard = s2n_test_guard();
    tls_lane_reports_truncated_response(NntpTlsBackend::S2n);
}

#[cfg(not(rustls_tls))]
#[test]
fn blocking_s2n_delayed_initial_consumes_active_budget() {
    let _guard = s2n_test_guard();
    let (config, handle, ca_path) =
        spawn_tls_nntp_server(vec![("<delayed@test>", TestArticle::Silent)]);
    let mut conn = connect_with_backend(&config, NntpTlsBackend::S2n);
    conn.select_group("alt.test").unwrap();
    let mut budget = ActiveTransferBudget::new(Duration::from_millis(75));

    let error = conn
        .stream_yenc_article_with_active_budget("<delayed@test>", 0, &mut budget)
        .unwrap_err();

    assert!(matches!(
        error,
        FusedYencError::Nntp(NntpError::SoftTimeout { .. })
    ));
    assert!(conn.poisoned);
    drop(conn);
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

#[cfg(not(rustls_tls))]
#[test]
fn blocking_s2n_retries_socket_slices_within_active_budget() {
    let _guard = s2n_test_guard();
    let (config, handle, ca_path) = spawn_tls_nntp_server(vec![(
        "<within-budget@test>",
        TestArticle::DelayedInitial {
            data: vec![b'A'; 128],
            delay: Duration::from_millis(250),
        },
    )]);
    let mut conn = connect_with_backend(&config, NntpTlsBackend::S2n);
    conn.select_group("alt.test").unwrap();
    assert_s2n_socket_timeout_slice(&conn);
    // The delay outlasts a socket slice, so at least one slice times out; the
    // budget itself is never the limit here.
    let mut budget = ActiveTransferBudget::new(Duration::from_secs(3600));

    let article = conn
        .stream_yenc_article_with_active_budget("<within-budget@test>", 0, &mut budget)
        .expect("socket timeout slices must retry while active budget remains");

    assert_eq!(article.into_data(), vec![b'A'; 128]);
    assert_s2n_socket_timeout_slice(&conn);
    conn.quit().unwrap();
    assert_s2n_socket_timeout_slice(&conn);
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

#[cfg(not(rustls_tls))]
#[test]
fn blocking_s2n_partial_tls_record_respects_active_budget() {
    let _guard = s2n_test_guard();
    let (mut config, server_handle, ca_path) = spawn_tls_nntp_server(vec![(
        "<partial-record@test>",
        TestArticle::Body(vec![b'A'; 256 * 1024]),
    )]);
    let (proxy_port, proxy_handle) = spawn_partial_tls_record_proxy(config.port);
    config.port = proxy_port;

    let mut conn = connect_with_backend(&config, NntpTlsBackend::S2n);
    conn.select_group("alt.test").unwrap();
    let mut budget = ActiveTransferBudget::new(Duration::from_millis(150));
    // The proxy never completes the record, so returning at all is the proof
    // that the budget bounds a partial record.
    let result =
        conn.stream_yenc_article_with_active_budget("<partial-record@test>", 0, &mut budget);

    drop(conn);
    proxy_handle.join().unwrap();
    let _ = server_handle.join();
    let _ = std::fs::remove_file(ca_path);

    let error = result.expect_err("an incomplete TLS record must not produce an article");
    assert!(matches!(
        error,
        FusedYencError::Nntp(NntpError::SoftTimeout { .. })
    ));
}

const TLS_DRAIN_RECORD_BYTES: usize = 16 * 1024;
const TLS_DRAIN_RECORDS: usize = 8;

fn spawn_raw_tls_drain_server() -> (u16, std::thread::JoinHandle<()>, std::path::PathBuf) {
    let certified_key = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .expect("generate test cert");
    let cert_der = certified_key.cert.der().clone();
    let cert_pem = certified_key.cert.pem();
    let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
        certified_key.signing_key.serialize_der(),
    ));

    let server_provider = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider();
    let server_config = RustlsServerConfig::builder_with_provider(Arc::new(server_provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der)
        .expect("server TLS config");

    let ca_path = unique_ca_path("blocking-rustls-drain-ca");
    std::fs::write(&ca_path, cert_pem).expect("write drain CA PEM");

    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();

    let handle = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let (socket, _) = listener.accept().await.unwrap();
            let acceptor = TlsAcceptor::from(Arc::new(server_config));
            let mut tls = acceptor.accept(socket).await.unwrap();
            let record = vec![0x5Au8; TLS_DRAIN_RECORD_BYTES];
            for _ in 0..TLS_DRAIN_RECORDS {
                tls.write_all(&record).await.unwrap();
                tls.flush().await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        });
    });

    (port, handle, ca_path)
}

#[test]
#[ignore = "diagnostic read-shape probe; run explicitly with --ignored --nocapture"]
fn rustls_blocking_drain_probe() {
    let (port, handle, ca_path) = spawn_raw_tls_drain_server();
    let tcp =
        weaver_tunnel::test_support::loopback::connect_blocking(([127, 0, 0, 1], port)).unwrap();
    let mut stream = BlockingManualTlsStream::connect(
        tcp,
        "localhost",
        Some(&ca_path),
        None,
        TlsCipherPreference::Auto,
        Duration::from_secs(5),
    )
    .expect("blocking rustls connect");

    let payload = TLS_DRAIN_RECORD_BYTES * TLS_DRAIN_RECORDS;
    let mut read_buf = BytesMut::with_capacity(payload);
    let mut total = 0usize;
    let mut aggregate = TransportReadStats::default();
    while total < payload {
        let (n, stats) = stream
            .read_into_buf(&mut read_buf, payload, Duration::from_secs(5))
            .expect("blocking rustls read");
        assert_ne!(n, 0, "TLS stream closed before probe payload");
        total += n;
        aggregate.add(stats);
    }

    handle.join().unwrap();
    let _ = std::fs::remove_file(&ca_path);
    let bytes_per_socket_read = (total as u64)
        .checked_div(aggregate.try_read_calls)
        .unwrap_or(0);
    println!(
        "rustls_blocking_drain_probe total_bytes={total} records={TLS_DRAIN_RECORDS} socket_reads={} tls_record_reads={} bytes_per_socket_read={bytes_per_socket_read}",
        aggregate.try_read_calls, aggregate.tls_read_calls
    );
    assert_eq!(total, payload);
    assert!(
        aggregate.try_read_calls < TLS_DRAIN_RECORDS as u64,
        "buffered manual rustls should consume multiple TLS records per socket read"
    );
}

#[test]
fn blocking_decoder_reads_single_body_response() {
    let mut decoder = FusedYencArticleDecoder::from_body_response(
        parse_response("222 0 <one@test> body follows").unwrap(),
    )
    .unwrap();
    let mut input = BytesMut::new();
    input.extend_from_slice(&yenc_body(b"hello owned lane"));
    input.extend_from_slice(b".\r\n");
    let article = decoder
        .decode_available(&mut input)
        .unwrap()
        .expect("complete article");
    assert_eq!(article.into_data(), b"hello owned lane");
    assert!(input.is_empty());
}

#[test]
fn blocking_decoder_preserves_pipelined_leftover() {
    let mut decoder = FusedYencArticleDecoder::from_body_response(
        parse_response("222 0 <one@test> body follows").unwrap(),
    )
    .unwrap();
    let mut input = BytesMut::new();
    input.extend_from_slice(&yenc_body(b"first"));
    input.extend_from_slice(b".\r\n222 0 <two@test> body follows\r\n");
    let article = decoder
        .decode_available(&mut input)
        .unwrap()
        .expect("complete article");
    assert_eq!(article.into_data(), b"first");
    assert!(std::str::from_utf8(&input).unwrap().starts_with("222 "));
}

// A lane bound to the test server, with its own permit.
fn test_body_lane(config: &ServerConfig) -> BlockingBodyLane {
    BlockingBodyLane::connect(
        ServerId(0),
        StableServerId(9001),
        None,
        config,
        &["alt.test".to_string()],
        Duration::from_secs(30),
        crate::pool::BlockingConnectionPermit::for_tests(),
    )
    .expect("test lane connects")
}

fn ring_payload(trace: &DecodedBodyTrace) -> Vec<u8> {
    trace
        .result
        .as_ref()
        .expect("the test server answers every article")
        .decoded
        .iter()
        .flat_map(|chunk| chunk.iter().copied())
        .collect()
}

#[test]
fn ring_reports_body_activity_before_completion_and_switches_lease_counters() {
    let payloads = [vec![0x31; 512], vec![0x52; 512]];
    let bodies = payloads.each_ref().map(|payload| yenc_body(payload));
    let body_lengths = bodies.each_ref().map(|body| body.len() as u64);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = blocking_pipelined_setup_config(listener.local_addr().unwrap().port());
    let (release, releases) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"200 ready\r\n").unwrap();
        let mut reader = std::io::BufReader::new(socket.try_clone().unwrap());
        let mut next_body = 0;
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap() == 0 {
                break;
            }
            if line.starts_with("AUTHINFO USER") {
                socket.write_all(b"381 password\r\n").unwrap();
            } else if line.starts_with("AUTHINFO PASS") {
                socket.write_all(b"281 authenticated\r\n").unwrap();
            } else if line.starts_with("GROUP ") {
                socket.write_all(b"211 1 1 1 alt.test\r\n").unwrap();
            } else if line.starts_with("BODY ") {
                let body = &bodies[next_body];
                next_body += 1;
                socket.write_all(b"222 0 body follows\r\n").unwrap();
                let middle = body.len() / 2;
                socket.write_all(&body[..middle]).unwrap();
                // The test observes the actual reader's counter while this
                // response cannot finish, then permits its remaining bytes.
                releases.recv().unwrap();
                socket.write_all(&body[middle..]).unwrap();
                socket.write_all(b".\r\n").unwrap();
            } else if line.starts_with("QUIT") {
                socket.write_all(b"205 closing\r\n").unwrap();
                break;
            } else {
                panic!("unexpected test command: {line}");
            }
        }
        assert_eq!(next_body, 2);
    });
    let activity: [Arc<AtomicU64>; 2] = std::array::from_fn(|_| Arc::default());
    let leased_activity = activity.clone();
    let (completed, completions) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let mut lane = test_body_lane(&config);
        for id in ["<first-lease@test>", "<second-lease@test>"] {
            assert!(matches!(
                lane.ring_issue(id, 512, 2),
                RingIssueOutcome::Issued
            ));
        }
        for counter in leased_activity {
            lane.set_body_activity(counter);
            let (trace, _) = lane.ring_read_next().unwrap();
            completed.send(ring_payload(&trace)).unwrap();
        }
        lane.park();
    });
    for index in 0..2 {
        while activity[index].load(Ordering::Relaxed) == 0 {
            std::thread::yield_now();
        }
        assert!(matches!(
            completions.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        if index == 0 {
            assert_eq!(activity[1].load(Ordering::Relaxed), 0);
        } else {
            assert_eq!(activity[0].load(Ordering::Relaxed), body_lengths[0]);
        }
        release.send(()).unwrap();
        assert_eq!(completions.recv().unwrap(), payloads[index]);
        assert_eq!(activity[index].load(Ordering::Relaxed), body_lengths[index]);
    }
    worker.join().unwrap();
    server.join().unwrap();
}

// Responses come back in issue order, and the judging window closes once per
// depth so a caller that never lets the ring drain still gets the same rung
// verdicts the batch API produced per batch.
#[test]
fn ring_reads_responses_in_issue_order_and_closes_a_window_per_depth() {
    let payloads = [
        vec![0x11; 512],
        vec![0x22; 512],
        vec![0x33; 512],
        vec![0x44; 512],
    ];
    let (config, handle, ca_path) = spawn_tls_nntp_server(vec![
        ("<one@test>", TestArticle::Body(payloads[0].clone())),
        ("<two@test>", TestArticle::Body(payloads[1].clone())),
        ("<three@test>", TestArticle::Body(payloads[2].clone())),
        ("<four@test>", TestArticle::Body(payloads[3].clone())),
    ]);
    let mut lane = test_body_lane(&config);

    assert!(
        lane.ring_read_next().is_none(),
        "an empty ring owes nothing"
    );
    for id in ["<one@test>", "<two@test>", "<three@test>", "<four@test>"] {
        assert!(matches!(
            lane.ring_issue(id, 512, 4),
            RingIssueOutcome::Issued
        ));
    }
    assert_eq!(lane.ring_outstanding(), 4);

    let mut completions = Vec::new();
    for (index, expected) in payloads.iter().enumerate() {
        let (trace, meta) = lane.ring_read_next().expect("a response is owed");
        assert_eq!(
            &ring_payload(&trace),
            expected,
            "response {index} must be the {index}th request's article"
        );
        assert_eq!(lane.ring_outstanding(), 3 - index);
        assert!(meta.batch_clean);
        assert!(!meta.connection_discarded);
        completions.push((meta.batch_complete, meta.batch_response_count));
    }

    assert_eq!(
        completions,
        vec![(false, 0), (false, 0), (false, 0), (true, 4)]
    );
    lane.park();
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

// The point of the ring: a request goes out while responses are still
// arriving, so the pipe never empties at a batch boundary. Under the batch
// API the last response of a batch was read before the next batch's first
// command was written, costing a round trip every time.
#[test]
fn ring_never_drains_between_batches() {
    let payloads = [
        vec![0x51; 256],
        vec![0x52; 256],
        vec![0x53; 256],
        vec![0x54; 256],
    ];
    let (config, handle, ca_path) = spawn_tls_nntp_server(vec![
        ("<a@test>", TestArticle::Body(payloads[0].clone())),
        ("<b@test>", TestArticle::Body(payloads[1].clone())),
        ("<c@test>", TestArticle::Body(payloads[2].clone())),
        ("<d@test>", TestArticle::Body(payloads[3].clone())),
    ]);
    let mut lane = test_body_lane(&config);
    let ids = ["<a@test>", "<b@test>", "<c@test>", "<d@test>"];

    // Fill one pipe of depth 2, then top it back up after every response.
    for id in &ids[..2] {
        assert!(matches!(
            lane.ring_issue(id, 256, 2),
            RingIssueOutcome::Issued
        ));
    }
    let mut read = 0usize;
    let mut window_closes = 0usize;
    for id in &ids[2..] {
        let (trace, meta) = lane.ring_read_next().expect("a response is owed");
        assert_eq!(&ring_payload(&trace), &payloads[read]);
        read += 1;
        if meta.batch_complete {
            window_closes += 1;
        }
        assert_eq!(
            lane.ring_outstanding(),
            1,
            "one request stays on the wire while its predecessor is decoded"
        );
        assert!(matches!(
            lane.ring_issue(id, 256, 2),
            RingIssueOutcome::Issued
        ));
        assert_eq!(lane.ring_outstanding(), 2);
    }
    while let Some((trace, meta)) = lane.ring_read_next() {
        assert_eq!(&ring_payload(&trace), &payloads[read]);
        read += 1;
        if meta.batch_complete {
            window_closes += 1;
        }
    }

    assert_eq!(read, 4);
    assert_eq!(
        window_closes, 2,
        "four responses at depth two are two rung windows"
    );
    lane.park();
    handle.join().unwrap();
    let _ = std::fs::remove_file(ca_path);
}

// Abandoning the ring must poison the connection: the responses to the
// commands that were dropped are still in the socket, so it can never go back
// to the pool.
#[test]
fn ring_abandon_reports_the_dropped_requests_and_poisons_the_lane() {
    let (config, handle, ca_path) = spawn_tls_nntp_server(vec![
        ("<x@test>", TestArticle::Body(vec![0x61; 128])),
        ("<y@test>", TestArticle::Body(vec![0x62; 128])),
    ]);
    let mut lane = test_body_lane(&config);
    for id in ["<x@test>", "<y@test>"] {
        assert!(matches!(
            lane.ring_issue(id, 128, 2),
            RingIssueOutcome::Issued
        ));
    }

    assert_eq!(lane.ring_abandon(), 2);
    assert!(lane.ring_is_closed());
    assert_eq!(lane.ring_outstanding(), 0);
    assert!(matches!(
        lane.ring_issue("<x@test>", 128, 2),
        RingIssueOutcome::Failed(_)
    ));

    lane.park();
    drop(handle);
    let _ = std::fs::remove_file(ca_path);
}

#[test]
fn tcp_peer_closed_sees_a_server_side_close_on_an_idle_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let client = weaver_tunnel::test_support::loopback::connect_blocking(addr).unwrap();
    let (server, _) = listener.accept().unwrap();

    assert!(
        !tcp_peer_closed(&client),
        "an open idle socket is not closed"
    );
    // A terminal response followed by FIN does not hide the EOF.
    {
        use std::io::Write;
        (&server).write_all(b"400 idle timeout\r\n").unwrap();
    }
    // A blocking peek returns once the bytes have arrived.
    let mut probe = [0u8; 1];
    assert_eq!(client.peek(&mut probe).unwrap(), 1);
    assert!(tcp_peer_closed(&client));
    assert_eq!(client.peek(&mut probe).unwrap(), 1);

    drop(server);
    // No drain is needed to detect an unusable idle session.
    while !tcp_peer_closed(&client) {
        std::thread::yield_now();
    }
    let mut sink = [0u8; 64];
    assert!((&client).read(&mut sink).unwrap() > 0);
    // The probe leaves the socket in blocking mode for the lane's own reads.
    let mut byte = [0u8; 1];
    assert_eq!((&client).read(&mut byte).unwrap(), 0);
}

// A server that authenticates, serves the first BODY it is asked for, and
// answers every later one with 480 — a session that expired part-way through
// a pipelined batch. Records the command lines it saw.
fn spawn_session_expiry_server(
    body: Vec<u8>,
) -> (u16, Arc<Mutex<Vec<String>>>, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorder = Arc::clone(&seen);
    let handle = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        // No read timeout: the server serves until the client closes the
        // socket, which the test does before joining this thread.
        socket.write_all(b"200 ready\r\n").unwrap();
        let mut reader = std::io::BufReader::new(socket.try_clone().unwrap());
        let mut bodies_served = 0usize;
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
            let command = line.trim_end_matches(['\r', '\n']).to_string();
            recorder.lock().unwrap().push(command.clone());
            let upper = command.to_ascii_uppercase();
            let response: Vec<u8> = if upper.starts_with("AUTHINFO USER") {
                b"381 password\r\n".to_vec()
            } else if upper.starts_with("AUTHINFO PASS") {
                b"281 authenticated\r\n".to_vec()
            } else if upper.starts_with("BODY") {
                bodies_served += 1;
                if bodies_served == 1 {
                    let mut reply = b"222 0 body follows\r\n".to_vec();
                    reply.extend_from_slice(&body);
                    reply.extend_from_slice(b".\r\n");
                    reply
                } else {
                    b"480 authentication required\r\n".to_vec()
                }
            } else if upper.starts_with("QUIT") {
                let _ = socket.write_all(b"205 closing\r\n");
                break;
            } else {
                b"500 command not recognized\r\n".to_vec()
            };
            if socket.write_all(&response).is_err() {
                break;
            }
        }
    });
    (port, seen, handle)
}

// A 480 arriving in the middle of a pipelined batch means the session
// expired, not that the credentials are wrong: the same credentials were
// accepted when this connection was set up, and are about to be accepted
// again by the next one. Booking it as an auth failure disabled the server
// for the whole auth backoff and unlocked the backfill tier behind it, over
// a session that a redial fixes.
#[test]
fn a_480_mid_batch_is_a_session_expiry_not_an_auth_failure() {
    let (port, seen, handle) = spawn_session_expiry_server(yenc_body(&[0x55; 256]));
    let config = blocking_pipelined_setup_config(port);
    crate::server_caps::forget(&config.host, config.port);

    let mut conn = BlockingNntpConnection::connect(&config).unwrap();
    conn.authenticate("user", "pass").unwrap();
    conn.write_body_request("<first@silver.horizon>").unwrap();
    conn.write_body_request("<second@silver.horizon>").unwrap();
    conn.flush_commands().unwrap();

    let first = conn.stream_next_yenc_article().unwrap();
    assert_eq!(first.to_data(), vec![0x55; 256]);

    let error = conn.stream_next_yenc_article().unwrap_err();
    assert!(
        matches!(error, FusedYencError::Nntp(NntpError::SessionExpired)),
        "a mid-batch 480 is a session expiry, got {error:?}"
    );
    // The 480 is one line, so the socket is still framed: it is kept, and
    // waits to log in again once the batch's remaining replies are read.
    assert!(
        !conn.poisoned,
        "a framed 480 keeps the socket for an in-place re-auth"
    );
    assert!(conn.reauth_pending());

    drop(conn);
    handle.join().unwrap();
    let seen = seen.lock().unwrap().clone();
    assert!(
        seen.iter()
            .any(|line| line.to_ascii_uppercase().starts_with("AUTHINFO PASS")),
        "the connection authenticated before the batch; saw {seen:?}"
    );
}

// What the scripted re-auth server answers to its next BODY.
enum Scripted {
    // 222 and this payload, yEnc-encoded.
    Body(Vec<u8>),
    // 480: the session expired.
    Expire,
    // 430: the article is not here.
    Missing,
    // Close the server's sending side. The rest of the client's commands are
    // still read (and recorded) until it hangs up, so the close is a FIN and
    // never a reset.
    Close,
}

// A server that answers its BODY commands from `script`, in order, and its
// AUTHINFO PASS commands from `pass_replies`, in order. Records every
// command line it saw.
fn spawn_reauth_server(
    script: Vec<Scripted>,
    pass_replies: Vec<&'static [u8]>,
) -> (u16, Arc<Mutex<Vec<String>>>, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorder = Arc::clone(&seen);
    let handle = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"200 ready\r\n").unwrap();
        let mut reader = std::io::BufReader::new(socket.try_clone().unwrap());
        let mut script = script.into_iter();
        let mut pass_replies = pass_replies.into_iter();
        let mut closed = false;
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
            let command = line.trim_end_matches(['\r', '\n']).to_string();
            recorder.lock().unwrap().push(command.clone());
            if closed {
                continue;
            }
            let upper = command.to_ascii_uppercase();
            let response: Vec<u8> = if upper.starts_with("AUTHINFO USER") {
                b"381 password\r\n".to_vec()
            } else if upper.starts_with("AUTHINFO PASS") {
                pass_replies
                    .next()
                    .expect("the test scripted every AUTHINFO PASS")
                    .to_vec()
            } else if upper.starts_with("BODY") {
                match script.next().expect("the test scripted every BODY") {
                    Scripted::Body(payload) => {
                        let mut reply = b"222 0 body follows\r\n".to_vec();
                        reply.extend_from_slice(&yenc_body(&payload));
                        reply.extend_from_slice(b".\r\n");
                        reply
                    }
                    Scripted::Expire => b"480 authentication required\r\n".to_vec(),
                    Scripted::Missing => b"430 no such article\r\n".to_vec(),
                    Scripted::Close => {
                        socket.shutdown(std::net::Shutdown::Write).unwrap();
                        closed = true;
                        continue;
                    }
                }
            } else if upper.starts_with("QUIT") {
                let _ = socket.write_all(b"205 closing\r\n");
                break;
            } else {
                b"500 command not recognized\r\n".to_vec()
            };
            if socket.write_all(&response).is_err() {
                break;
            }
        }
    });
    (port, seen, handle)
}

fn reauth_config(port: u16) -> ServerConfig {
    let config = blocking_pipelined_setup_config(port);
    crate::server_caps::forget(&config.host, config.port);
    config
}

fn issue_all(lane: &mut BlockingBodyLane, ids: &[&str]) {
    for id in ids {
        assert!(matches!(
            lane.ring_issue(id, 256, ids.len()),
            RingIssueOutcome::Issued
        ));
    }
}

fn is_session_expired(trace: &DecodedBodyTrace) -> bool {
    matches!(
        trace.result,
        Err(DecodedBodyError::Nntp(NntpError::SessionExpired))
    )
}

// Positions of the commands starting with `prefix`, in the order seen.
fn positions(seen: &[String], prefix: &str) -> Vec<usize> {
    seen.iter()
        .enumerate()
        .filter(|(_, line)| line.to_ascii_uppercase().starts_with(prefix))
        .map(|(index, _)| index)
        .collect()
}

// A session that expires part-way through a pipelined batch is re-logged in
// on the same socket once the replies queued behind the 480 have been read,
// and the next BODY goes out on it.
#[test]
fn an_expired_session_drains_its_ring_then_reauthenticates_in_place() {
    let (port, seen, handle) = spawn_reauth_server(
        vec![
            Scripted::Body(vec![0x11; 256]),
            Scripted::Expire,
            Scripted::Expire,
            Scripted::Expire,
            Scripted::Body(vec![0x55; 256]),
        ],
        vec![b"281 ok\r\n", b"281 ok\r\n"],
    );
    let mut lane = test_body_lane(&reauth_config(port));
    issue_all(&mut lane, &["<1@t>", "<2@t>", "<3@t>", "<4@t>"]);

    let (first, _) = lane.ring_read_next().unwrap();
    assert_eq!(ring_payload(&first), vec![0x11; 256]);
    for index in 2..=4 {
        let (trace, meta) = lane.ring_read_next().unwrap();
        assert!(
            is_session_expired(&trace),
            "article {index} was not answered: {:?}",
            trace.result
        );
        assert!(!meta.connection_discarded);
        // Nothing goes out behind the 480 until the ring is dry and the
        // session has logged in again, which happens on the last read.
        assert_eq!(lane.holds_new_requests(), index < 4);
    }
    assert!(lane.is_healthy(), "the connection is not poisoned");
    assert!(!lane.ring_is_closed());

    issue_all(&mut lane, &["<5@t>"]);
    let (fifth, meta) = lane.ring_read_next().unwrap();
    assert_eq!(ring_payload(&fifth), vec![0x55; 256]);
    assert!(!meta.connection_discarded);

    lane.park();
    handle.join().unwrap();
    let seen = seen.lock().unwrap().clone();
    let passes = positions(&seen, "AUTHINFO PASS");
    let bodies = positions(&seen, "BODY");
    assert_eq!(
        passes.len(),
        2,
        "one login at setup, one in place; saw {seen:?}"
    );
    assert!(
        bodies[3] < passes[1] && passes[1] < bodies[4],
        "the re-auth goes out after the last queued BODY and before the next; saw {seen:?}"
    );
}

// The server need not answer every queued command with 480: a body and a
// 430 behind the 480 are read and delivered as usual, and the re-auth waits
// for them.
#[test]
fn a_drain_behind_a_480_delivers_bodies_and_books_missing_articles() {
    let (port, seen, handle) = spawn_reauth_server(
        vec![
            Scripted::Body(vec![0x21; 256]),
            Scripted::Expire,
            Scripted::Body(vec![0x23; 256]),
            Scripted::Missing,
            Scripted::Body(vec![0x25; 256]),
        ],
        vec![b"281 ok\r\n", b"281 ok\r\n"],
    );
    let mut lane = test_body_lane(&reauth_config(port));
    issue_all(&mut lane, &["<1@t>", "<2@t>", "<3@t>", "<4@t>"]);

    let (first, _) = lane.ring_read_next().unwrap();
    assert_eq!(ring_payload(&first), vec![0x21; 256]);
    let (second, _) = lane.ring_read_next().unwrap();
    assert!(is_session_expired(&second));
    let (third, _) = lane.ring_read_next().unwrap();
    assert_eq!(ring_payload(&third), vec![0x23; 256]);
    let (fourth, meta) = lane.ring_read_next().unwrap();
    assert!(
        matches!(
            fourth.attempts[0].outcome,
            crate::client::FetchAttemptOutcome::NotFound
        ),
        "the 430 is booked not-found: {:?}",
        fourth.result
    );
    assert!(meta.batch_clean, "a 480 and a 430 are whole replies");
    assert!(!meta.connection_discarded);
    assert!(!lane.holds_new_requests());
    assert!(lane.is_healthy());

    issue_all(&mut lane, &["<5@t>"]);
    let (fifth, _) = lane.ring_read_next().unwrap();
    assert_eq!(ring_payload(&fifth), vec![0x25; 256]);

    lane.park();
    handle.join().unwrap();
    let seen = seen.lock().unwrap().clone();
    let passes = positions(&seen, "AUTHINFO PASS");
    let bodies = positions(&seen, "BODY");
    assert_eq!(passes.len(), 2, "saw {seen:?}");
    assert!(
        bodies[3] < passes[1] && passes[1] < bodies[4],
        "saw {seen:?}"
    );
}

// A socket that goes away while replies are still queued behind a 480 is
// lost exactly as any other mid-batch drop.
#[test]
fn a_drop_mid_drain_poisons_the_connection() {
    let (port, seen, handle) = spawn_reauth_server(
        vec![
            Scripted::Body(vec![0x31; 256]),
            Scripted::Expire,
            Scripted::Close,
        ],
        vec![b"281 ok\r\n"],
    );
    let mut lane = test_body_lane(&reauth_config(port));
    issue_all(&mut lane, &["<1@t>", "<2@t>", "<3@t>", "<4@t>"]);

    let (first, _) = lane.ring_read_next().unwrap();
    assert_eq!(ring_payload(&first), vec![0x31; 256]);
    let (second, _) = lane.ring_read_next().unwrap();
    assert!(is_session_expired(&second));
    let (third, meta) = lane.ring_read_next().unwrap();
    assert!(
        matches!(
            third.result,
            Err(DecodedBodyError::Nntp(NntpError::ConnectionClosed))
        ),
        "got {:?}",
        third.result
    );
    assert!(meta.connection_discarded);
    assert_eq!(meta.unresolved_count, 1);
    assert!(!lane.is_healthy());
    assert!(lane.ring_is_closed());
    let (fourth, _) = lane.ring_read_next().unwrap();
    assert!(matches!(
        fourth.result,
        Err(DecodedBodyError::Nntp(NntpError::ConnectionClosed))
    ));

    lane.park();
    handle.join().unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(
        positions(&seen, "AUTHINFO PASS").len(),
        1,
        "nothing logs in on a socket that is gone; saw {seen:?}"
    );
}

fn is_connection_closed(trace: &DecodedBodyTrace) -> bool {
    matches!(
        trace.result,
        Err(DecodedBodyError::Nntp(NntpError::ConnectionClosed))
    )
}

// A connection the server drops while the lane sits idle between leases, as
// on an idle timeout or a restart, takes the next lease's requests down
// unanswered. The ring says the server never answered on it with a later
// request on the wire, so the fault proves nothing about pipelining, even on
// a connection whose previous run pipelined cleanly.
#[test]
fn a_connection_dropped_between_runs_reports_no_pipelined_answer() {
    let (port, _, handle) = spawn_reauth_server(
        vec![
            Scripted::Body(vec![0x61; 256]),
            Scripted::Body(vec![0x62; 256]),
            Scripted::Close,
        ],
        vec![b"281 ok\r\n"],
    );
    let mut lane = test_body_lane(&reauth_config(port));

    // The first run pipelines two requests cleanly.
    issue_all(&mut lane, &["<1@t>", "<2@t>"]);
    let (first, meta) = lane.ring_read_next().unwrap();
    assert_eq!(ring_payload(&first), vec![0x61; 256]);
    assert!(meta.answered_pipelined, "answered with <2@t> on the wire");
    let (second, meta) = lane.ring_read_next().unwrap();
    assert_eq!(ring_payload(&second), vec![0x62; 256]);
    assert!(meta.batch_complete && meta.batch_clean);
    assert!(meta.answered_pipelined, "the run pipelined");
    assert_eq!(lane.ring_outstanding(), 0);

    // The next run's first request finds the connection gone.
    issue_all(&mut lane, &["<3@t>", "<4@t>", "<5@t>"]);
    let (third, meta) = lane.ring_read_next().unwrap();
    assert!(is_connection_closed(&third), "got {:?}", third.result);
    assert!(meta.batch_complete && meta.connection_discarded);
    assert_eq!(meta.unresolved_count, 2);
    assert!(
        !meta.answered_pipelined,
        "nothing was answered on this run, so the drop is no pipelining fault"
    );
    assert!(lane.ring_is_closed());

    lane.park();
    handle.join().unwrap();
}

// A server that answers a request with later ones on the wire and then drops
// the connection failed mid-pipeline. The ring says so on the fault.
#[test]
fn a_drop_after_a_pipelined_answer_reports_the_pipelined_answer() {
    let (port, _, handle) = spawn_reauth_server(
        vec![Scripted::Body(vec![0x71; 256]), Scripted::Close],
        vec![b"281 ok\r\n"],
    );
    let mut lane = test_body_lane(&reauth_config(port));
    issue_all(&mut lane, &["<1@t>", "<2@t>", "<3@t>"]);

    let (first, _) = lane.ring_read_next().unwrap();
    assert_eq!(ring_payload(&first), vec![0x71; 256]);
    let (second, meta) = lane.ring_read_next().unwrap();
    assert!(is_connection_closed(&second), "got {:?}", second.result);
    assert!(meta.batch_complete && meta.connection_discarded);
    assert_eq!(meta.unresolved_count, 1);
    assert!(meta.answered_pipelined);

    lane.park();
    handle.join().unwrap();
}

// A server that refuses the in-place login poisons the connection. The lane
// says so through its window, the article the 480 asked the login for takes
// the refusal, told as a refused login, and the refusal is classified
// exactly as a dial's login reply is.
#[test]
fn a_refused_reauth_poisons_the_connection() {
    const REFUSAL: &[u8] = b"481 authentication failed\r\n";

    let (port, _, handle) = spawn_reauth_server(
        vec![Scripted::Body(vec![0x41; 256]), Scripted::Expire],
        vec![b"281 ok\r\n", REFUSAL],
    );
    let mut lane = test_body_lane(&reauth_config(port));
    issue_all(&mut lane, &["<1@t>", "<2@t>"]);
    let (first, _) = lane.ring_read_next().unwrap();
    assert_eq!(ring_payload(&first), vec![0x41; 256]);
    let (second, meta) = lane.ring_read_next().unwrap();
    assert!(
        matches!(
            second.result,
            Err(DecodedBodyError::Nntp(NntpError::AuthenticationFailed))
        ),
        "got {:?}",
        second.result
    );
    assert_eq!(
        second.attempts[0].outcome,
        crate::client::FetchAttemptOutcome::AuthenticationFailure
    );
    assert!(meta.connection_discarded);
    assert!(!lane.is_healthy());
    assert!(lane.ring_is_closed());
    lane.park();
    handle.join().unwrap();

    let (port, _, handle) = spawn_reauth_server(
        vec![Scripted::Body(vec![0x42; 256]), Scripted::Expire],
        vec![b"281 ok\r\n", REFUSAL],
    );
    let mut conn = BlockingNntpConnection::connect(&reauth_config(port)).unwrap();
    conn.write_body_request("<1@t>").unwrap();
    conn.write_body_request("<2@t>").unwrap();
    conn.flush_commands().unwrap();
    conn.stream_next_yenc_article().unwrap();
    assert!(matches!(
        conn.stream_next_yenc_article().unwrap_err(),
        FusedYencError::Nntp(NntpError::SessionExpired)
    ));
    let error = conn.reauthenticate_expired_session(None).unwrap_err();
    let dial =
        NntpError::from_login_status(crate::types::StatusCode::new(481), "authentication failed");
    assert_eq!(
        std::mem::discriminant(&error),
        std::mem::discriminant(&dial),
        "got {error:?}, a dial books {dial:?}"
    );
    assert!(conn.poisoned);
    drop(conn);
    handle.join().unwrap();
}

// With no account configured the dial sends no login, and a 480 at a BODY
// is the server asking for one. It is asked as for an expired session: once
// the replies queued behind the 480 are read, the lane logs in on the same
// socket with an empty name and password, and the server that takes them
// serves the next BODY. The article the 480 answered spends no try.
#[test]
fn a_480_on_an_anonymous_connection_is_the_server_asking_for_a_login() {
    let (port, seen, handle) = spawn_reauth_server(
        vec![
            Scripted::Body(vec![0x51; 256]),
            Scripted::Expire,
            Scripted::Body(vec![0x53; 256]),
            Scripted::Body(vec![0x54; 256]),
        ],
        vec![b"281 ok\r\n"],
    );
    let mut config = reauth_config(port);
    config.username = None;
    config.password = None;
    let mut lane = test_body_lane(&config);
    issue_all(&mut lane, &["<1@t>", "<2@t>", "<3@t>"]);

    let (first, _) = lane.ring_read_next().unwrap();
    assert_eq!(ring_payload(&first), vec![0x51; 256]);
    let (second, meta) = lane.ring_read_next().unwrap();
    assert!(is_session_expired(&second), "got {:?}", second.result);
    assert!(!meta.connection_discarded);
    assert!(lane.holds_new_requests());
    let (third, meta) = lane.ring_read_next().unwrap();
    assert_eq!(ring_payload(&third), vec![0x53; 256]);
    assert!(!meta.connection_discarded);
    assert!(!lane.holds_new_requests(), "logged in on the last read");
    assert!(lane.is_healthy());

    issue_all(&mut lane, &["<4@t>"]);
    let (fourth, _) = lane.ring_read_next().unwrap();
    assert_eq!(ring_payload(&fourth), vec![0x54; 256]);

    lane.park();
    handle.join().unwrap();
    let seen = seen.lock().unwrap().clone();
    let bodies = positions(&seen, "BODY");
    let users = positions(&seen, "AUTHINFO USER");
    let passes = positions(&seen, "AUTHINFO PASS");
    assert_eq!(
        users.len(),
        1,
        "no login at the dial, one in place; saw {seen:?}"
    );
    assert_eq!(seen[users[0]], "AUTHINFO USER ", "an empty name");
    assert_eq!(seen[passes[0]], "AUTHINFO PASS ", "an empty password");
    assert!(
        bodies[2] < users[0] && passes[0] < bodies[3],
        "the login goes out after the last queued BODY and before the next; saw {seen:?}"
    );
}

// The credentialed session the server expires asks for a login, takes it,
// and answers the very next BODY with 480 again. That is the server refusing
// the account it took, not another request to log in: the lane logs in once,
// and the article takes the refusal.
#[test]
fn a_480_right_after_the_login_it_asked_for_is_a_refusal() {
    let (port, seen, handle) = spawn_reauth_server(
        vec![Scripted::Expire, Scripted::Expire],
        vec![b"281 ok\r\n", b"281 ok\r\n"],
    );
    let mut lane = test_body_lane(&reauth_config(port));
    issue_all(&mut lane, &["<1@t>"]);
    let (first, _) = lane.ring_read_next().unwrap();
    assert!(is_session_expired(&first), "got {:?}", first.result);
    assert!(lane.is_healthy(), "the login was taken");

    issue_all(&mut lane, &["<1@t>"]);
    let (again, meta) = lane.ring_read_next().unwrap();
    assert!(
        matches!(
            again.result,
            Err(DecodedBodyError::Nntp(NntpError::AuthenticationRequired))
        ),
        "got {:?}",
        again.result
    );
    assert_eq!(
        again.attempts[0].outcome,
        crate::client::FetchAttemptOutcome::AuthenticationFailure
    );
    assert!(meta.connection_discarded);
    assert!(!lane.holds_new_requests());

    lane.park();
    handle.join().unwrap();
    let seen = seen.lock().unwrap().clone();
    assert_eq!(
        positions(&seen, "AUTHINFO PASS").len(),
        2,
        "one login at the dial, one in place, none after; saw {seen:?}"
    );
}

#[test]
fn routed_socket_preserves_implicit_tls_and_starttls_body_delivery() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    for upgrade in [false, true] {
        let (mut config, server, ca) = spawn_tls_nntp_server_with_upgrade(
            vec![(
                "<routed@test>",
                TestArticle::Body(b"routed encrypted body".to_vec()),
            )],
            upgrade,
        );
        let planned = crate::route_dialer::AddressPlanned::loopback_for_tests(
            "fixture",
            config.connect_timeout,
        );
        config.dialer = std::sync::Arc::new(crate::route_dialer::RouteDialer {
            plan: Some(planned.plan.clone()),
            inner: planned,
            egress_controls: std::sync::Arc::new(crate::transfer::ServerTransferRegistry::new()),
            runtime: runtime.handle().clone(),
            server: 1,
            direction: Default::default(),
        });
        let mut connection = connect_with_backend(&config, NntpTlsBackend::ManualRustls);
        connection.select_group("alt.test").unwrap();
        assert_eq!(
            connection
                .stream_yenc_article("<routed@test>")
                .unwrap()
                .into_data(),
            b"routed encrypted body"
        );
        connection.quit().unwrap();
        server.join().unwrap();
        std::fs::remove_file(ca).unwrap();
    }
}

// A lane whose route went away under it reports its failed article as a
// lost route, not a transport failure of the server; the same drop on a
// lane whose route stands is the server's.
#[test]
fn a_lane_whose_route_went_away_reports_a_lost_route() {
    for lost in [true, false] {
        let (port, _, handle) = spawn_reauth_server(vec![Scripted::Close], vec![b"281 ok\r\n"]);
        let mut lane = test_body_lane(&reauth_config(port));
        let route = Arc::new(weaver_tunnel::bridge::ConnectionOutcome::default());
        if lost {
            route.route_lost();
        }
        lane.conn.route_outcome = Some(route);
        issue_all(&mut lane, &["<1@t>"]);
        let (trace, _) = lane.ring_read_next().unwrap();
        assert!(trace.result.is_err());
        assert_eq!(
            trace.attempts[0].outcome,
            if lost {
                FetchAttemptOutcome::RouteLost
            } else {
                FetchAttemptOutcome::TransientFailure
            }
        );
        lane.park();
        handle.join().unwrap();
    }
}

// An error handed to every request it fails keeps its kind, its words and
// the OS error it holds.
#[test]
fn a_cloned_io_error_is_the_one_that_was_met() {
    let met = NntpError::from(std::io::Error::from_raw_os_error(2));
    let told = clone_nntp_error(&met);
    assert_eq!(told.to_string(), met.to_string());
    let (NntpError::Io(met), NntpError::Io(told)) = (met, told) else {
        panic!("both are transport errors");
    };
    assert!(Arc::ptr_eq(&met, &told));
    assert_eq!(told.raw_os_error(), Some(2));
}
