// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

// A rustls error as the connection's setup reports it: inside an I/O error.
fn handshake(error: tokio_rustls::rustls::Error) -> ConnectionFault {
    weaver_nntp::NntpError::from(std::io::Error::other(error)).into()
}

#[test]
fn a_name_mismatch_explains_the_operator_next_step() {
    let words = "We could not verify that this certificate belongs to the hostname you entered. Check the hostname with your provider, or review the presented certificate if one is available.";
    for mismatch in [
        tokio_rustls::rustls::CertificateError::NotValidForName,
        tokio_rustls::rustls::CertificateError::NotValidForNameContext {
            expected: "configured.example".try_into().unwrap(),
            presented: vec!["other.example".into()],
        },
    ] {
        let fault = handshake(tokio_rustls::rustls::Error::InvalidCertificate(
            mismatch.clone(),
        ));
        assert_eq!(fault, ConnectionFault::NameUnverified);
        assert_eq!(fault.to_string(), words);
        let fault = ConnectionFault::from(weaver_nntp::NntpError::from(
            weaver_nntp::TlsFault::Session(tokio_rustls::rustls::Error::InvalidCertificate(
                mismatch,
            )),
        ));
        assert_eq!(fault, ConnectionFault::NameUnverified);
    }
}

#[test]
fn plaintext_on_a_tls_port_explains_the_operator_next_step() {
    let fault = handshake(tokio_rustls::rustls::Error::InvalidMessage(
        tokio_rustls::rustls::InvalidMessage::InvalidContentType,
    ));
    assert_eq!(fault, ConnectionFault::NotTls);
    assert_eq!(
        fault.to_string(),
        "The configured port doesn't seem to accept TLS. Try another port or check your server's connection guidance."
    );
}

// A certificate a proxy on the way presented is the proxy's: the failure names
// the hop, and does not speak of the hostname entered for the server.
#[test]
fn a_proxys_certificate_failure_names_the_proxy_and_not_the_server() {
    use weaver_tunnel::{TunnelError, pipe::DialError};

    let mismatch = || {
        tokio_rustls::rustls::Error::InvalidCertificate(
            tokio_rustls::rustls::CertificateError::NotValidForName,
        )
    };
    for (dial, words) in [
        (
            DialError::Hop {
                proxy: 7,
                source: TunnelError::Http3Tls {
                    host: "proxy.example".into(),
                    port: 443,
                },
            },
            "route: proxy 7: HTTP/3 proxy TLS authentication failed for proxy.example:443"
                .to_owned(),
        ),
        (
            DialError::Egress(std::io::Error::other(mismatch())),
            format!("route: egress connection failed: {}", mismatch()),
        ),
    ] {
        let fault = ConnectionFault::from(weaver_nntp::NntpError::Route(std::sync::Arc::new(dial)));
        assert!(matches!(fault, ConnectionFault::Setup(_)), "{fault:?}");
        assert_eq!(fault.to_string(), words);
    }
}

// Any other failure is told in its own words, and a text that only reads
// like a TLS fault is not one.
#[test]
fn any_other_failure_is_told_in_its_own_words() {
    for text in [
        "connection refused",
        "certificate not valid for name configured.example",
    ] {
        let error = weaver_nntp::NntpError::from(std::io::Error::other(text));
        let words = error.to_string();
        assert_eq!(ConnectionFault::from(error).to_string(), words);
    }
    assert_eq!(
        ConnectionFault::NoAnswer(std::time::Duration::from_secs(10)).to_string(),
        "no answer within 10 seconds"
    );
}

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;

fn test_server(port: u16, tls: bool, login: Option<(&str, &str)>) -> ServerConfig {
    ServerConfig {
        id: 1,
        host: "127.0.0.1".into(),
        port,
        tls,
        username: login.map(|(user, _)| user.to_string()),
        password: login.map(|(_, pass)| pass.to_string()),
        connections: 1,
        active: true,
        supports_pipelining: false,
        pipelining_depth: None,
        priority: 0,
        backfill: false,
        retention_days: 0,
        max_download_speed: 0,
        download_quota: crate::servers::ServerDownloadQuotaConfig::default(),
        tls_ca_cert: None,
        tls_name_mismatch_certificate_der: None,
        posting_allowed: false,
    }
}

// A plaintext server that greets, answers each command line with
// `reply(line)`, and ends the session after QUIT or a reply ending in
// a close. Returns the port and every command line it read.
fn spawn_plain_server(
    reply: fn(&str) -> &'static str,
) -> (u16, std::thread::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"200 test server ready\r\n").unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        let mut seen = Vec::new();
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                break;
            }
            let command = line.trim_end().to_string();
            let answer = reply(&command);
            seen.push(command);
            if socket.write_all(answer.as_bytes()).is_err() || answer.starts_with("205") {
                break;
            }
            if answer.starts_with("481") {
                break;
            }
        }
        seen
    });
    (port, handle)
}

#[tokio::test]
async fn the_server_test_reports_capabilities_and_distance_on_a_plain_server() {
    let (port, server) = spawn_plain_server(|command| match command {
        "CAPABILITIES" => "101 Capability list:\r\nVERSION 2\r\nREADER\r\nPIPELINING\r\n.\r\n",
        "QUIT" => "205 closing\r\n",
        _ => "500 command not recognized\r\n",
    });
    let result = probe_server_connection(
        &test_server(port, false, None),
        weaver_nntp::route_dialer::RouteDialer::direct_for_tests(),
    )
    .await;

    assert!(result.success(), "{}", result.message());
    assert_eq!(result.message(), "Connected successfully");
    assert!(result.latency_ms.is_some());
    assert!(result.first_byte_latency_ms.is_some());
    assert!(result.first_byte_latency_band.is_some());
    assert!(result.supports_pipelining);
    assert_eq!(result.tls_cipher_suite, None);
    assert_eq!(result.tls_honors_client_cipher_order, None);
    assert_eq!(result.adoptable_tls_name_mismatch_certificate_der, None);
    assert_eq!(server.join().unwrap(), ["CAPABILITIES", "QUIT"]);
}

// A route that hands over its connection once the server has greeted it, so
// the greeting is never waited for.
struct Greeted {
    route: std::sync::Arc<dyn weaver_tunnel::pipe::Dialer>,
    greeted: std::sync::Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl weaver_tunnel::pipe::Dialer for Greeted {
    fn i2p(self: std::sync::Arc<Self>) -> Option<std::sync::Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }
    async fn dial(
        &self,
        target: &weaver_tunnel::pipe::Target,
    ) -> Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
        let dialed = self.route.dial(target).await?;
        self.greeted.notified().await;
        Ok(dialed)
    }
    fn budget(&self) -> std::time::Duration {
        self.route.budget()
    }
    fn describe(&self) -> String {
        self.route.describe()
    }
}

// The server starts its capability listing and sends nothing more.
#[tokio::test]
async fn the_server_test_says_the_capability_listing_timed_out() {
    use weaver_nntp::plan_timing::{PlanTiming, install};
    use weaver_nntp::{NntpError, SoftRead, route_dialer::RouteDialer};

    // Only how long the silence lasts hangs on this.
    let _ = install(PlanTiming {
        command_timeout: std::time::Duration::from_secs(1),
        ..PlanTiming::PRODUCTION
    });
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let greeted = std::sync::Arc::new(tokio::sync::Notify::new());
    let greeting = greeted.clone();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"200 test server ready\r\n").unwrap();
        greeting.notify_one();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        let mut command = String::new();
        reader.read_line(&mut command).unwrap();
        socket.write_all(b"101 Capability list:\r\n").unwrap();
        // Hold the socket, silent, until the client hangs up.
        let _ = std::io::copy(&mut reader, &mut std::io::sink());
        command
    });
    let direct = RouteDialer::direct_for_tests();
    let dialer = std::sync::Arc::new(RouteDialer {
        inner: std::sync::Arc::new(Greeted {
            route: direct.inner.clone(),
            greeted,
        }),
        plan: direct.plan.clone(),
        egress_controls: direct.egress_controls.clone(),
        runtime: direct.runtime.clone(),
        server: direct.server,
        direction: direct.direction,
    });

    let result = probe_server_connection(&test_server(port, false, None), dialer).await;

    assert!(
        matches!(
            &result.fault,
            Some(ConnectionFault::Setup(error)) if matches!(
                &**error,
                NntpError::SoftTimeout { reading: SoftRead::CapabilityListing, .. }
            )
        ),
        "{}",
        result.message()
    );
    assert!(
        result
            .message()
            .starts_with("timed out reading the server's capability listing ("),
        "{}",
        result.message()
    );
    assert_eq!(server.join().unwrap(), "CAPABILITIES\r\n");
}

#[tokio::test]
async fn the_server_test_reports_a_refused_login() {
    let (port, server) = spawn_plain_server(|command| {
        if command.starts_with("AUTHINFO USER ") {
            "381 password required\r\n"
        } else if command.starts_with("AUTHINFO PASS ") {
            "481 Authentication failed\r\n"
        } else {
            "500 command not recognized\r\n"
        }
    });
    let result = probe_server_connection(
        &test_server(port, false, Some(("reader", "wrong"))),
        weaver_nntp::route_dialer::RouteDialer::direct_for_tests(),
    )
    .await;

    assert!(!result.success());
    assert_eq!(result.message(), "authentication failed (481)");
    assert_eq!(result.latency_ms, None);
    assert!(!result.supports_pipelining);
    assert_eq!(
        server.join().unwrap(),
        ["AUTHINFO USER reader", "AUTHINFO PASS wrong"]
    );
}

#[tokio::test]
async fn the_server_test_reports_a_refused_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let result = probe_server_connection(
        &test_server(port, false, None),
        weaver_nntp::route_dialer::RouteDialer::direct_for_tests(),
    )
    .await;

    assert!(!result.success());
    assert!(
        result.message().starts_with("route: "),
        "{}",
        result.message()
    );
    assert_eq!(result.latency_ms, None);
}

// A TLS test against a port that answers in plaintext names the port, not
// the handshake. The failed test also looks for a presented certificate,
// which dials again, so the server answers every connection the same way.
#[tokio::test]
async fn the_server_test_explains_a_port_that_does_not_speak_tls() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let Ok(mut socket) = socket else { break };
            let _ = socket.write_all(b"200 test server ready\r\n");
            // Hold the socket until the client hangs up, so the greeting
            // is read rather than lost to a reset.
            let _ = std::io::copy(&mut socket, &mut std::io::sink());
        }
    });

    let result = probe_server_connection(
        &test_server(port, true, None),
        weaver_nntp::route_dialer::RouteDialer::direct_for_tests(),
    )
    .await;

    assert!(!result.success());
    assert_eq!(
        result.message(),
        "The configured port doesn't seem to accept TLS. Try another port or check your server's connection guidance."
    );
    assert_eq!(result.tls_cipher_suite, None);
    assert_eq!(result.adoptable_tls_name_mismatch_certificate_der, None);
}
